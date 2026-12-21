use super::errors::datafusion_error_to_tonic_status;
use crate::worker::FlightSendMetrics;
use arrow_flight::FlightData;
use arrow_flight::error::FlightError;
use bytes::Bytes;
use datafusion::common::runtime::SpawnedTask;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use futures::{Stream, StreamExt};
use prost::Message;
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;
use tokio_stream::wrappers::ReceiverStream;

/// Consumes all the provided streams in parallel sending their produced messages to a single
/// queue in random order. The resulting queue is returned as a stream.
///
/// Encoded messages require admission before enqueueing and retain their charge through
/// yielded Bytes clones and slices. Encoder workspace and tonic output buffers have
/// separate lifetimes. Dropping the consumer cancels blocked producers.
///
/// `metrics` counts the bytes of the messages queued for the consumer, and the time
/// messages waited for admission and for room in the queue. The producers stop when
/// its senders are told to, once the task's query ends; a message queued by then was
/// counted.
pub(crate) fn spawn_select_all<T>(
    inner: Vec<T>,
    pool: Arc<dyn MemoryPool>,
    queue_size: usize,
    metrics: FlightSendMetrics,
) -> impl Stream<Item = Result<FlightData, FlightError>>
where
    T: Stream<Item = Result<FlightData, FlightError>> + Send + Unpin + 'static,
{
    let memory = Arc::new(FlightMemory {
        reservation: Mutex::new(MemoryConsumer::new("NetworkBoundary").register(&pool)),
        released: Notify::new(),
    });

    let mut tasks = Vec::with_capacity(inner.len());
    let mut in_rxs = Vec::with_capacity(inner.len());
    for mut t in inner {
        let (in_tx, in_rx) = tokio::sync::mpsc::channel(queue_size);
        in_rxs.push(ReceiverStream::new(in_rx));
        let memory = Arc::clone(&memory);
        let metrics = metrics.clone();
        // Running from now on, so a producer stopped before it first runs is waited for.
        let running = metrics.senders.start();

        tasks.push(SpawnedTask::spawn(async move {
            let _running = running;
            loop {
                // Capture the closed() event as soon as possible. We don't want to do
                // extra work if we know nobody is going to listen to it.
                let msg = tokio::select! {
                    biased;
                    _ = metrics.senders.stopped() => return,
                    _ = in_tx.closed() => return,
                    msg = t.next() => msg
                };
                let Some(msg) = msg else { return };

                let msg = match msg {
                    Ok(data) => {
                        let charge = loop {
                            // Register before admission, so the final backing drop
                            // cannot race the decision to wait for space.
                            let released = memory.released.notified();
                            tokio::pin!(released);
                            released.as_mut().enable();
                            match memory.reserve(data.encoded_len()) {
                                Ok(Some(charge)) => break Ok(charge),
                                Ok(None) => {
                                    let _waiting = metrics.send_wait.timer();
                                    tokio::select! {
                                        biased;
                                        _ = metrics.senders.stopped() => return,
                                        _ = in_tx.closed() => return,
                                        _ = released => {}
                                    }
                                }
                                Err(error) => break Err(error),
                            }
                        };
                        charge.map(|charge| retain(data, charge))
                    }
                    Err(error) => Err(error),
                };
                let failed = msg.is_err();
                let bytes = msg.as_ref().map_or(0, |data| data.encoded_len());
                let sent = {
                    let _waiting = metrics.send_wait.timer();
                    tokio::select! {
                        biased;
                        _ = metrics.senders.stopped() => return,
                        sent = in_tx.send(msg) => sent,
                    }
                };
                if sent.is_err() || failed {
                    return;
                };
                metrics.bytes_sent.add_bytes(bytes);
            }
        }))
    }

    futures::stream::select_all(in_rxs).inspect(move |_| {
        // keep the tasks alive as long as the stream lives
        let _ = &tasks;
    })
}

struct FlightMemory {
    reservation: Mutex<MemoryReservation>,
    released: Notify,
}

impl FlightMemory {
    fn reserve(self: &Arc<Self>, bytes: usize) -> Result<Option<Arc<FlightCharge>>, FlightError> {
        // Admission and final release share this short lock. An empty reservation
        // after a refusal really means there is no queued/yielded backing to wait
        // for; a concurrent last drop cannot produce a spurious refusal.
        let reservation = self.reservation.lock().unwrap_or_else(|e| e.into_inner());
        match reservation.try_grow(bytes) {
            Ok(()) => Ok(Some(Arc::new(FlightCharge {
                memory: Arc::clone(self),
                bytes,
            }))),
            Err(_) if reservation.size() != 0 => Ok(None),
            Err(error) => Err(FlightError::Tonic(Box::new(
                datafusion_error_to_tonic_status(error),
            ))),
        }
    }
}

struct FlightCharge {
    memory: Arc<FlightMemory>,
    bytes: usize,
}

impl Drop for FlightCharge {
    fn drop(&mut self) {
        self.memory
            .reservation
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .shrink(self.bytes);
        self.memory.released.notify_waiters();
    }
}

struct ChargedBytes {
    bytes: Bytes,
    _charge: Arc<FlightCharge>,
}

impl AsRef<[u8]> for ChargedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

fn retain(mut data: FlightData, charge: Arc<FlightCharge>) -> FlightData {
    let wrap = |bytes| {
        Bytes::from_owner(ChargedBytes {
            bytes,
            _charge: Arc::clone(&charge),
        })
    };
    data.data_header = wrap(std::mem::take(&mut data.data_header));
    data.data_body = wrap(std::mem::take(&mut data.data_body));
    data.app_metadata = wrap(std::mem::take(&mut data.app_metadata));
    if let Some(descriptor) = &mut data.flight_descriptor {
        descriptor.cmd = wrap(std::mem::take(&mut descriptor.cmd));
    }
    data
}

#[cfg(test)]
mod tests {
    use super::spawn_select_all;
    use crate::protocol::grpc::errors::map_flight_to_datafusion_error;
    use crate::worker::FlightSendMetrics;
    use arrow_flight::FlightData;
    use arrow_flight::error::FlightError;
    use bytes::Bytes;
    use datafusion::common::DataFusionError;
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
    use prost::Message;
    use std::error::Error;
    use std::sync::Arc;
    use tokio_stream::StreamExt;

    #[tokio::test]
    async fn oversized_flight_message_is_refused() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(128));
        let mut stream = spawn_select_all(
            vec![futures::stream::iter([Ok::<_, FlightError>(FlightData {
                data_body: Bytes::from(vec![7; 1024]),
                ..Default::default()
            })])],
            Arc::clone(&pool),
            1,
            Default::default(),
        );
        let result = stream.next().await.unwrap();
        let error = result.expect_err("Flight sender admitted a message above its memory limit");
        assert!(matches!(
            map_flight_to_datafusion_error(error),
            DataFusionError::ResourcesExhausted(_)
        ));
        drop(stream);
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn yielded_flight_data_keeps_its_memory_charge() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(4096));
        let mut stream = spawn_select_all(
            vec![futures::stream::iter([Ok::<_, FlightError>(FlightData {
                data_body: Bytes::from(vec![7; 1024]),
                ..Default::default()
            })])],
            Arc::clone(&pool),
            1,
            Default::default(),
        );
        let data = stream.next().await.unwrap().unwrap();
        let retained = data.data_body.slice(1..2);
        drop(data);
        drop(stream);
        assert_eq!(retained.as_ref(), &[7]);
        assert!(
            pool.reserved() >= 1024,
            "live Flight backing lost its sender memory charge"
        );
        drop(retained);
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn memory_reservation() -> Result<(), Box<dyn Error>> {
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let total = (1..=5)
            .map(|size| message(size).encoded_len())
            .sum::<usize>();
        let mut stream = spawn_select_all(
            vec![
                futures::stream::iter(vec![Ok(message(1)), Ok(message(2)), Ok(message(3))]),
                futures::stream::iter(vec![Ok(message(4)), Ok(message(5))]),
            ],
            Arc::clone(&pool),
            5,
            Default::default(),
        );
        wait_reserved(&pool, total).await;
        let mut consumed = 0;
        for _ in 0..3 {
            let data = stream.next().await.unwrap()?;
            assert_eq!(pool.reserved(), total - consumed);
            consumed += data.encoded_len();
            drop(data);
        }
        assert_eq!(pool.reserved(), total - consumed);
        drop(stream);
        wait_reserved(&pool, 0).await;
        Ok(())
    }

    #[tokio::test]
    async fn memory_reservation_backpressure() -> Result<(), Box<dyn Error>> {
        // One message fits. Both producers must share that allowance and wait
        // for the consumer's backing before admitting another message.
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(2048));
        let mut stream = spawn_select_all(
            (0..2)
                .map(|_| futures::stream::iter((0..3).map(|_| Ok(message(1024)))))
                .collect(),
            Arc::clone(&pool),
            1,
            Default::default(),
        );
        let mut received = 0;
        while let Some(data) =
            tokio::time::timeout(std::time::Duration::from_secs(5), stream.next())
                .await
                .expect("sender backpressure must make progress")
        {
            let data = data?;
            assert_eq!(data.data_body.as_ref(), &[7; 1024]);
            assert!((1024..=2048).contains(&pool.reserved()));
            received += 1;
            drop(data);
        }
        assert_eq!(received, 6);
        drop(stream);
        wait_reserved(&pool, 0).await;
        Ok(())
    }

    #[tokio::test]
    async fn disconnect_stops_a_producer_waiting_for_retained_backing() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(2048));
        let (stopped, observed) = tokio::sync::oneshot::channel();
        let notice = DropNotice(Some(stopped));
        let source = futures::stream::iter((0..3).map(move |_| {
            let _ = &notice;
            Ok(message(1024))
        }));
        let mut stream = spawn_select_all(vec![source], Arc::clone(&pool), 1, Default::default());
        let first = stream.next().await.unwrap().unwrap();
        let retained = first.data_body.slice(1..2);
        drop(first);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(30), stream.next())
                .await
                .is_err(),
            "the next message must wait for the client's retained backing"
        );
        drop(stream);
        tokio::time::timeout(std::time::Duration::from_secs(5), observed)
            .await
            .expect("disconnect must stop the blocked producer")
            .unwrap();
        assert_eq!(retained.as_ref(), &[7]);
        assert_eq!(pool.reserved(), message(1024).encoded_len());
        drop(retained);
        assert_eq!(pool.reserved(), 0);
    }

    /// Every message the consumer receives counts as sent, and a producer that
    /// waits for memory or for room in the queue counts the wait.
    #[tokio::test]
    async fn sent_bytes_and_send_waits_are_counted() -> Result<(), Box<dyn Error>> {
        // One message fits: each waits until the consumer drops the previous one.
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(2048));
        let metrics = FlightSendMetrics::default();
        let mut stream = spawn_select_all(
            vec![futures::stream::iter((0..3).map(|_| Ok(message(1024))))],
            Arc::clone(&pool),
            1,
            metrics.clone(),
        );
        let hold = std::time::Duration::from_millis(20);
        let mut delivered = 0;
        while let Some(data) = stream.next().await {
            let data = data?;
            delivered += data.encoded_len();
            tokio::time::sleep(hold).await;
            drop(data);
        }
        assert_eq!(delivered, 3 * message(1024).encoded_len());
        assert_eq!(metrics.bytes_sent.value(), delivered);
        assert!(
            metrics.send_wait.value() >= hold.as_nanos() as usize,
            "{} ns waited",
            metrics.send_wait.value()
        );
        Ok(())
    }

    struct DropNotice(Option<tokio::sync::oneshot::Sender<()>>);

    impl Drop for DropNotice {
        fn drop(&mut self) {
            let _ = self.0.take().unwrap().send(());
        }
    }

    fn message(bytes: usize) -> FlightData {
        FlightData {
            data_body: Bytes::from(vec![7; bytes]),
            ..Default::default()
        }
    }

    async fn wait_reserved(pool: &Arc<dyn MemoryPool>, expected: usize) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while pool.reserved() != expected {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("sender queue did not release or admit its expected memory");
    }
}
