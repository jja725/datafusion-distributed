use super::channel_resolver::BoxCloneSyncChannel;
use super::errors::{datafusion_error_to_tonic_status, map_status_to_datafusion_error};
use super::flight_decoder::{FlightDecoder, uncompressed_len};
use super::generated::worker as pb;
use super::metrics_proto::metrics_set_proto_to_df;
use crate::common::{on_drop_stream, serialize_uuid};
use crate::grpc::generated::worker::FlightAppMetadata;
use crate::{
    BytesMetricExt, CoordinatorToWorkerMsg, DistributedConfig, ExecuteTaskRequest,
    FirstLatencyMetric, GetWorkerInfoRequest, GetWorkerInfoResponse, LatencyMetricExt, LoadInfo,
    MaxLatencyMetric, MinLatencyMetric, P50LatencyMetric, P95LatencyMetric, ProducerHeadSpec,
    SetPlanRequest, TaskKey, TaskMetrics, WorkUnitBatch, WorkUnitFeedDeclaration, WorkUnitMsg,
    WorkerChannel, WorkerToCoordinatorMsg,
};
use arrow_flight::FlightData;
use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use datafusion::common::instant::Instant;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::physical_expr_common::metrics::{Count, MetricBuilder, MetricValue, Time};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use futures::stream::BoxStream;
use futures::{FutureExt, Stream, StreamExt, TryStreamExt};
use http::{Extensions, HeaderMap};
use pin_project::{pin_project, pinned_drop};
use prost::Message;
use std::borrow::Cow;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Notify;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio_util::sync::CancellationToken;
use tonic::metadata::MetadataMap;
use tonic::{Request, Status};

#[async_trait]
impl WorkerChannel for pb::worker_service_client::WorkerServiceClient<BoxCloneSyncChannel> {
    async fn coordinator_channel(
        &mut self,
        headers: HeaderMap,
        c2w_stream: BoxStream<'static, CoordinatorToWorkerMsg>,
    ) -> Result<BoxStream<'static, Result<WorkerToCoordinatorMsg>>> {
        let input_stream = c2w_stream.map(encode_coordinator_to_worker_msg);

        let output_stream = self
            .coordinator_channel(Request::from_parts(
                MetadataMap::from_headers(headers),
                Extensions::default(),
                input_stream,
            ))
            .boxed()
            .await
            .map_err(map_status_to_datafusion_error)?
            .into_inner()
            .map_err(map_status_to_datafusion_error)
            .map(|msg| decode_worker_to_coordinator_msg(msg?))
            .boxed();

        Ok(output_stream)
    }

    async fn execute_task(
        &mut self,
        headers: HeaderMap,
        request: ExecuteTaskRequest,
        metrics: ExecutionPlanMetricsSet,
        ctx: &Arc<TaskContext>,
    ) -> Result<Vec<BoxStream<'static, Result<RecordBatch>>>> {
        let d_cfg = DistributedConfig::from_session_config(ctx.session_config())?;
        let buffer_budget_bytes = d_cfg.worker_connection_buffer_budget_bytes;

        // This reservation controls queued encoded messages. Decoded backing has
        // its own fallible admission and stays charged through Arrow clones and
        // slices, independently of this queue's progress/backpressure gate.
        let memory_reservation =
            Arc::new(MemoryConsumer::new("WorkerConnection").register(ctx.memory_pool()));

        // Track the maximum memory used to buffer recieved messages.
        let mut curr_max_mem = 0;
        let max_mem_used = MetricBuilder::new(&metrics).global_gauge("max_mem_used");
        // Track the total encoded size of all recieved messages.
        let bytes_transferred = MetricBuilder::new(&metrics).bytes_counter("bytes_transferred");
        // The same messages' size without body compression.
        let bytes_uncompressed = MetricBuilder::new(&metrics).bytes_counter("bytes_uncompressed");
        let msg_count = MetricBuilder::new(&metrics).global_counter("msg_count");
        // Time spent decoding received messages, decompressing them included.
        let decode_time = named_time(&metrics, "decode_time");
        // Time from requesting the task's partitions to their first message (or
        // their end), time waiting for each later message, and time the
        // connection paused because its budget was full.
        let receive_start_time = named_time(&metrics, "receive_start_time");
        let receive_wait_time = named_time(&metrics, "receive_wait_time");
        let receive_paused_time = named_time(&metrics, "receive_paused_time");
        // Track end-to-end network latency distribution for messages that actually arrive.
        let mut latency_metrics = NetworkLatencyMetrics::new(&metrics);
        // Track the total CPU time spent in polling messages over the network + decoding them.
        let elapsed_compute = Time::new();
        let elapsed_compute_clone = elapsed_compute.clone();
        MetricBuilder::new(&metrics).build(MetricValue::ElapsedCompute(elapsed_compute.clone()));

        let target_partition_range = request.target_partition_start..request.target_partition_end;
        let request = pb::ExecuteTaskRequest {
            task_key: Some(encode_task_key(request.task_key)),
            target_partition_start: request.target_partition_start as u64,
            target_partition_end: request.target_partition_end as u64,
            producer_head: Some(encode_producer_head_spec(request.producer_head_spec)),
        };
        let metadata = MetadataMap::from_headers(headers);

        // The senders and receivers are unbounded queues used for multiplexing the record
        // batches sent through the single gRPC stream into one stream per partition. They
        // are unbounded to avoid head-of-line blocking: a single bounded queue could block
        // the demux task and starve all sibling partitions even though they have capacity,
        // which deadlocks queries with cross-partition dependencies.
        // Total memory is bounded globally below via `mem_available_notify`.
        let mut per_partition_tx = Vec::with_capacity(target_partition_range.len());
        let mut per_partition_rx = Vec::with_capacity(target_partition_range.len());
        for _partition in target_partition_range.clone() {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<WorkerMsg>();
            per_partition_tx.push(tx);
            per_partition_rx.push(rx);
        }

        let mem_available_notify = Arc::new(Notify::new());
        let mem_available_notify_for_task = Arc::clone(&mem_available_notify);

        // What the gate below needs to tell a stuck connection from a slow one.
        let progress = Arc::new(GateProgress::default());
        let progress_for_task = Arc::clone(&progress);

        let first_poll_notify = Arc::new(Notify::new());
        let first_poll_notify_for_task = Arc::clone(&first_poll_notify);

        // Cancellation token allows us to stop the background task promptly when all partition
        // streams are dropped (e.g., when the query is cancelled).
        let cancel_token = CancellationToken::new();
        let cancel = cancel_token.clone();

        let mut self_clone = self.clone();
        let request_for_task = request.clone();
        let metadata_for_task = metadata.clone();

        // This task will pull data from all the partitions in `target_partition_range`, and will
        // fan them out to the appropriate `per_partition_rx` based on the "partition" declared
        // in each individual record batch flight metadata.
        let task = SpawnedTask::spawn(async move {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    // If all SendableRecordBatchStreams canceled before any poll, we need to
                    // anyway trigger the task execution and cancel it immediately so that the
                    // cancellation is propagated also in the remote worker. Otherwise, it might
                    // hang forever waiting for someone to execute it.
                    let _ = self_clone.execute_task(Request::from_parts(
                        metadata_for_task,
                        Extensions::default(),
                        request_for_task,
                    )).await;
                    return
                },
                _ = first_poll_notify_for_task.notified() => {}
            }

            let request = Request::from_parts(
                metadata_for_task,
                Extensions::default(),
                request_for_task,
            );
            // Records when dropped: at the first message, the end of the
            // stream or an early return.
            let mut starting = Some(receive_start_time.timer());
            let mut interleaved_stream = match self_clone.execute_task(request).await {
                Ok(v) => v.into_inner(),
                Err(err) => return fanout(&per_partition_tx, err),
            };

            let mut gate = ConnectionGate::default();
            loop {
                // Backpressure gate. Per-partition channels are unbounded, so we cap
                // total in-flight buffered bytes here by pausing the gRPC pull when
                // consumers haven't drained enough. This propagates flow control all
                // the way back to the worker. Abandoned queues must release their bytes
                // and wake this gate so they cannot strand active sibling partitions.
                // We always allow a message through when reservation == 0 to avoid
                // livelock if a single message is larger than the budget. A partition
                // waiting on a stuck connection reads past the budget; see
                // `ConnectionGate`.
                let within_budget = loop {
                    let next = gate.next(
                        memory_reservation.size(),
                        buffer_budget_bytes,
                        progress_for_task.waiting.load(Ordering::Acquire),
                        progress_for_task.released.load(Ordering::Acquire),
                        Instant::now(),
                    );
                    let stuck_at = match next {
                        GateDecision::Read { within_budget } => break within_budget,
                        GateDecision::Wait { stuck_at } => stuck_at,
                    };
                    let deadline =
                        tokio::time::Instant::from_std(stuck_at.unwrap_or_else(Instant::now));
                    let _paused = receive_paused_time.timer();
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return,
                        _ = mem_available_notify_for_task.notified() => {}
                        _ = tokio::time::sleep_until(deadline), if stuck_at.is_some() => {}
                    }
                };

                // Check for cancellation while waiting for the next message.
                let waiting = starting.is_none().then(|| receive_wait_time.timer());
                let flight_data = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return,
                    msg = interleaved_stream.next() => {
                        match msg {
                            Some(Ok(v)) => v,
                            Some(Err(err)) => return fanout(&per_partition_tx, err),
                            None => return, // Stream exhausted
                        }
                    }
                };
                drop(starting.take());
                drop(waiting);

                // Earliest time at which the msg was received.
                let msg_received_time = SystemTime::now();

                let flight_metadata = match FlightAppMetadata::decode(flight_data.app_metadata.as_ref()) {
                    Ok(v) => v,
                    Err(err) => {
                        return fanout(&per_partition_tx, Status::internal(err.to_string()));
                    }
                };

                // Update the running latency tracker.
                let sent_time = UNIX_EPOCH + Duration::from_nanos(flight_metadata.created_timestamp_unix_nanos);
                if flight_metadata.created_timestamp_unix_nanos > 0
                    && let Ok(delta) = msg_received_time.duration_since(sent_time) {
                    latency_metrics.add_duration(delta);
                }

                let partition = flight_metadata.partition as usize;
                // the `per_partition_tx` variable is using a normal `Vec` for storing the
                // channel transmitters, so we need to subtract the `target_partition_range.start`
                // to the `partition` in order to offset it to the appropriate index.
                let Some(sender_i) = partition.checked_sub(target_partition_range.start) else {
                    let msg = format!(
                        "Received partition {partition} in Flight metadata, but available partitions are {target_partition_range:?}"
                    );
                    return fanout(&per_partition_tx, Status::internal(msg));
                };

                let Some(o_tx) = per_partition_tx.get(sender_i) else {
                    let msg = format!(
                        "Received partition {partition} in Flight metadata, but available partitions are {target_partition_range:?}"
                    );
                    return fanout(&per_partition_tx, Status::internal(msg));
                };

                let size = flight_data.encoded_len();
                msg_count.add(1);
                bytes_transferred.add_bytes(size);
                bytes_uncompressed.add_bytes(uncompressed_len(&flight_data));
                // Abandoned receivers need no allocation. Refuse a live receiver's
                // message if either its query or node memory pool is exhausted.
                if o_tx.is_closed() {
                    continue;
                }
                if let Err(error) = memory_reservation.try_grow(size) {
                    if o_tx.is_closed() {
                        continue;
                    }
                    return fanout(&per_partition_tx, datafusion_error_to_tonic_status(error));
                }

                // Update memory related metrics.
                let curr_mem = memory_reservation.size();
                if curr_mem > curr_max_mem {
                    curr_max_mem = curr_mem;
                    max_mem_used.set(curr_max_mem);
                }

                let reservation = FlightReservation {
                    reservation: Arc::clone(&memory_reservation),
                    size,
                    notify: Arc::clone(&mem_available_notify_for_task),
                    progress: Arc::clone(&progress_for_task),
                    within_budget,
                };
                if o_tx.send(Ok((flight_data, reservation))).is_err() {
                    // The receiver for this partition was dropped (e.g. a hash join partition
                    // completed early without consuming its probe side). Don't exit: other
                    // partitions multiplexed over the same gRPC stream still need their data.
                    // The rejected message releases its reservation when dropped.
                    continue;
                };
            }
        }.with_elapsed_compute(elapsed_compute));

        let task = Arc::new(task);
        let not_consumed_streams = Arc::new(AtomicUsize::new(per_partition_rx.len()));

        let mut result = Vec::with_capacity(per_partition_rx.len());
        for partition_receiver in per_partition_rx {
            let task = Arc::clone(&task);
            let cancel_token = cancel_token.clone();

            let first_poll_notify = Arc::clone(&first_poll_notify);
            let receiver = PartitionReceiver {
                receiver: partition_receiver,
                progress: Arc::clone(&progress),
                notify: Arc::clone(&mem_available_notify),
                waiting: false,
            };
            let stream = async move {
                first_poll_notify.notify_one();
                receiver
            }
            .flatten_stream();

            let decoder = FlightDecoder::new(Arc::clone(ctx.memory_pool()));
            let stream = futures::stream::try_unfold(
                (stream.boxed(), decoder, task, decode_time.clone()),
                |(mut stream, mut decoder, task, decode_time)| async move {
                    while let Some(message) = stream.next().await {
                        let (data, reservation) =
                            message.map_err(map_status_to_datafusion_error)?;
                        let batch = {
                            let _decoding = decode_time.timer();
                            decoder.decode(data)?
                        };
                        // Decoding holds the queue charge until all reads of the
                        // encoded payload finish. Returned buffers own a separate
                        // charge, so retaining results cannot block the queue gate.
                        drop(reservation);
                        if let Some(batch) = batch {
                            return Ok(Some((batch, (stream, decoder, task, decode_time))));
                        }
                    }
                    Ok(None)
                },
            );
            let stream = stream.with_elapsed_compute(elapsed_compute_clone.clone());

            // When the stream is dropped, cancel the background task to ensure prompt cleanup.
            let not_consumed_streams = Arc::clone(&not_consumed_streams);
            result.push(
                on_drop_stream(stream, move || {
                    let remaining_streams = not_consumed_streams.fetch_sub(1, Ordering::SeqCst) - 1;
                    if remaining_streams == 0 {
                        cancel_token.cancel();
                    }
                })
                .boxed(),
            );
        }

        Ok(result)
    }

    async fn get_worker_info(
        &mut self,
        _request: GetWorkerInfoRequest,
    ) -> Result<GetWorkerInfoResponse> {
        let response = self
            .get_worker_info(pb::GetWorkerInfoRequest {})
            .await
            .map_err(map_status_to_datafusion_error)?
            .into_inner();
        Ok(GetWorkerInfoResponse {
            version: response.version,
        })
    }
}

type WorkerMsg = Result<(FlightData, FlightReservation), Status>;

/// A time metric of `metrics` named `name`, not specific to a partition.
fn named_time(metrics: &ExecutionPlanMetricsSet, name: &'static str) -> Time {
    let time = Time::new();
    MetricBuilder::new(metrics).build(MetricValue::Time {
        name: Cow::Borrowed(name),
        time: time.clone(),
    });
    time
}

/// How long a connection may stay stuck before a partition waiting on it reads
/// past its budget (see [ConnectionGate]).
const STUCK_AFTER: Duration = Duration::from_millis(50);

/// Decides when the reader of one connection pulls its next message.
///
/// Per-partition queues are unbounded so that one partition's backlog cannot
/// block its siblings; the budget pauses the shared stream instead. A consumer
/// that reads its partitions in a data-dependent order (a sort-preserving merge,
/// a sort-merge join) can wait for one partition while every queued byte belongs
/// to partitions it does not read yet. The message it needs is behind them in
/// the stream, so a paused stream would wait forever.
///
/// A full budget is therefore stuck when no message admitted within the budget
/// has been released for [STUCK_AFTER]. While it is stuck and some live
/// partition reader waits with nothing queued for it, the reader pulls past the
/// budget. Releasing a message pulled that way is not progress: a merge that
/// consumes only those still leaves the budget full of messages it does not
/// read. Every message is still admitted against the task's memory pool, so a
/// consumer that never catches up fails with the pool's typed resource error
/// instead of waiting without end, while a slow consumer that keeps draining
/// its queue keeps the budget. DataFusion's own repartition channels go further
/// and keep sending whenever any live channel is empty.
#[derive(Debug, Default)]
struct ConnectionGate {
    /// When the budget was found full, with how many budgeted messages had been
    /// released by then.
    full_since: Option<(Instant, u64)>,
}

#[derive(Debug, PartialEq)]
enum GateDecision {
    /// Pull the next message; `within_budget` is false when it is pulled past
    /// the budget of a stuck connection.
    Read { within_budget: bool },
    /// Wait for a release or a newly waiting partition, or until `stuck_at`.
    Wait { stuck_at: Option<Instant> },
}

impl ConnectionGate {
    /// `queued` bytes are reserved for messages not yet consumed, `waiting`
    /// partition readers wait with nothing queued for them, and `released`
    /// counts the budgeted messages released so far.
    fn next(
        &mut self,
        queued: usize,
        budget: usize,
        waiting: usize,
        released: u64,
        now: Instant,
    ) -> GateDecision {
        if queued == 0 || queued < budget {
            self.full_since = None;
            return GateDecision::Read {
                within_budget: true,
            };
        }
        let since = match self.full_since {
            Some((since, at)) if at == released => since,
            _ => {
                self.full_since = Some((now, released));
                now
            }
        };
        if waiting == 0 {
            return GateDecision::Wait { stuck_at: None };
        }
        let stuck_at = since + STUCK_AFTER;
        if now >= stuck_at {
            GateDecision::Read {
                within_budget: false,
            }
        } else {
            GateDecision::Wait {
                stuck_at: Some(stuck_at),
            }
        }
    }
}

/// What one connection's gate knows of its partition readers.
#[derive(Default)]
struct GateProgress {
    /// Live partition readers that were polled with nothing queued for them
    /// and have not received a message since.
    waiting: AtomicUsize,
    /// Messages admitted within the budget and released since (consumed,
    /// dropped with their receiver, or refused).
    released: AtomicU64,
}

/// Release queued bytes on consumption, receiver cancellation, or a failed send.
/// Waking the shared reader is necessary even when no consumer polls this partition again.
struct FlightReservation {
    reservation: Arc<MemoryReservation>,
    size: usize,
    notify: Arc<Notify>,
    progress: Arc<GateProgress>,
    /// Whether the message was admitted within the connection's budget.
    within_budget: bool,
}

impl Drop for FlightReservation {
    fn drop(&mut self) {
        self.reservation.shrink(self.size);
        if self.within_budget {
            self.progress.released.fetch_add(1, Ordering::AcqRel);
        }
        self.notify.notify_one();
    }
}

/// One partition's queue of a connection. It counts itself among the
/// connection's waiting readers while it is polled with nothing queued, and
/// wakes the connection's gate when it starts waiting.
struct PartitionReceiver {
    receiver: UnboundedReceiver<WorkerMsg>,
    progress: Arc<GateProgress>,
    notify: Arc<Notify>,
    waiting: bool,
}

impl Stream for PartitionReceiver {
    type Item = WorkerMsg;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<WorkerMsg>> {
        let this = &mut *self;
        match this.receiver.poll_recv(cx) {
            Poll::Pending => {
                if !this.waiting {
                    this.waiting = true;
                    this.progress.waiting.fetch_add(1, Ordering::AcqRel);
                    this.notify.notify_one();
                }
                Poll::Pending
            }
            ready => {
                if this.waiting {
                    this.waiting = false;
                    this.progress.waiting.fetch_sub(1, Ordering::AcqRel);
                }
                ready
            }
        }
    }
}

impl Drop for PartitionReceiver {
    fn drop(&mut self) {
        if self.waiting {
            self.progress.waiting.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

struct NetworkLatencyMetrics {
    metrics: ExecutionPlanMetricsSet,
    values: Option<NetworkLatencyMetricValues>,
}

impl NetworkLatencyMetrics {
    fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        Self {
            metrics: metrics.clone(),
            values: None,
        }
    }

    fn add_duration(&mut self, duration: Duration) {
        self.values
            .get_or_insert_with(|| NetworkLatencyMetricValues::new(&self.metrics))
            .add_duration(duration);
    }
}

struct NetworkLatencyMetricValues {
    min_latency: MinLatencyMetric,
    max_latency: MaxLatencyMetric,
    p50_latency: P50LatencyMetric,
    p95_latency: P95LatencyMetric,
    first_latency: FirstLatencyMetric,
    sum_latency: Time,
    latency_count: Count,
}

impl NetworkLatencyMetricValues {
    fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        let min_latency = MetricBuilder::new(metrics).min_latency("network_latency_min");
        let max_latency = MetricBuilder::new(metrics).max_latency("network_latency_max");
        let p50_latency = MetricBuilder::new(metrics).p50_latency("network_latency_p50");
        let p95_latency = MetricBuilder::new(metrics).p95_latency("network_latency_p95");
        let first_latency = MetricBuilder::new(metrics).first_latency("network_latency_first");
        let sum_latency = Time::new();
        MetricBuilder::new(metrics).build(MetricValue::Time {
            name: Cow::Borrowed("network_latency_sum"),
            time: sum_latency.clone(),
        });
        let latency_count = MetricBuilder::new(metrics).counter("network_latency_count", 0);

        Self {
            min_latency,
            max_latency,
            p50_latency,
            p95_latency,
            first_latency,
            sum_latency,
            latency_count,
        }
    }

    fn add_duration(&self, duration: Duration) {
        self.min_latency.add_duration(duration);
        self.max_latency.add_duration(duration);
        self.p50_latency.add_duration(duration);
        self.p95_latency.add_duration(duration);
        self.first_latency.add_duration(duration);
        self.sum_latency.add_duration(duration);
        self.latency_count.add(1);
    }
}

pub(super) fn encode_producer_head_spec(
    head: ProducerHeadSpec,
) -> pb::execute_task_request::ProducerHead {
    match head {
        ProducerHeadSpec::None => pb::execute_task_request::ProducerHead::None(pb::NoneHead {}),
        ProducerHeadSpec::BroadcastExec { output_partitions } => {
            pb::execute_task_request::ProducerHead::Broadcast(pb::BroadcastExecHead {
                output_partitions: output_partitions as u64,
            })
        }
        ProducerHeadSpec::RepartitionExec { partitioning } => {
            pb::execute_task_request::ProducerHead::Repartition(pb::RepartitionExecHead {
                partitioning,
            })
        }
    }
}

fn encode_coordinator_to_worker_msg(msg: CoordinatorToWorkerMsg) -> pb::CoordinatorToWorkerMsg {
    pb::CoordinatorToWorkerMsg {
        inner: Some(match msg {
            CoordinatorToWorkerMsg::SetPlanRequest(request) => {
                pb::coordinator_to_worker_msg::Inner::SetPlanRequest(encode_set_plan_request(
                    request,
                ))
            }
            CoordinatorToWorkerMsg::WorkUnitBatch(batch) => {
                pb::coordinator_to_worker_msg::Inner::WorkUnitBatch(encode_work_unit_batch(batch))
            }
            CoordinatorToWorkerMsg::WorkUnitEos => {
                pb::coordinator_to_worker_msg::Inner::WorkUnitEos(true)
            }
        }),
    }
}

fn encode_set_plan_request(request: SetPlanRequest) -> pb::SetPlanRequest {
    pb::SetPlanRequest {
        task_key: Some(encode_task_key(request.task_key)),
        task_count: request.task_count as u64,
        plan_proto: request.plan_proto,
        work_unit_feed_declarations: request
            .work_unit_feed_declarations
            .into_iter()
            .map(encode_work_unit_feed_declaration)
            .collect(),
        target_worker_url: request.target_worker_url.to_string(),
        query_start_time_ns: request.query_start_time_ns as u64,
    }
}

fn encode_work_unit_batch(batch: WorkUnitBatch) -> pb::WorkUnitBatch {
    pb::WorkUnitBatch {
        batch: batch.batch.into_iter().map(encode_work_unit).collect(),
    }
}

fn encode_work_unit(work_unit: WorkUnitMsg) -> pb::WorkUnit {
    pb::WorkUnit {
        id: serialize_uuid(&work_unit.id),
        partition: work_unit.partition as u64,
        body: work_unit.body,
        created_timestamp_unix_nanos: work_unit.created_timestamp_unix_nanos as u64,
        sent_timestamp_unix_nanos: work_unit.sent_timestamp_unix_nanos as u64,
        received_timestamp_unix_nanos: work_unit.received_timestamp_unix_nanos as u64,
        processed_timestamp_unix_nanos: work_unit.processed_timestamp_unix_nanos as u64,
    }
}

fn encode_work_unit_feed_declaration(
    declaration: WorkUnitFeedDeclaration,
) -> pb::set_plan_request::WorkUnitFeedDeclaration {
    pb::set_plan_request::WorkUnitFeedDeclaration {
        id: serialize_uuid(&declaration.id),
        partitions: declaration.partitions as u64,
    }
}

fn encode_task_key(task_key: TaskKey) -> pb::TaskKey {
    pb::TaskKey {
        query_id: serialize_uuid(&task_key.query_id),
        stage_id: task_key.stage_id as u64,
        task_number: task_key.task_number as u64,
    }
}

fn decode_worker_to_coordinator_msg(
    msg: pb::WorkerToCoordinatorMsg,
) -> Result<WorkerToCoordinatorMsg> {
    Ok(
        match msg
            .inner
            .ok_or_else(|| missing("WorkerToCoordinatorMsg.inner"))?
        {
            pb::worker_to_coordinator_msg::Inner::TaskMetrics(task_metrics) => {
                WorkerToCoordinatorMsg::TaskMetrics(decode_task_metrics(task_metrics)?)
            }
            pb::worker_to_coordinator_msg::Inner::LoadInfo(load_info) => {
                WorkerToCoordinatorMsg::LoadInfo(decode_load_info(load_info))
            }
            pb::worker_to_coordinator_msg::Inner::LoadInfoEos(_) => {
                WorkerToCoordinatorMsg::LoadInfoEos
            }
        },
    )
}

fn decode_task_metrics(task_metrics: pb::TaskMetrics) -> Result<TaskMetrics> {
    Ok(TaskMetrics {
        pre_order_plan_metrics: task_metrics
            .pre_order_plan_metrics
            .into_iter()
            .map(|metrics_set| metrics_set_proto_to_df(&metrics_set))
            .collect::<Result<_>>()?,
        task_metrics: metrics_set_proto_to_df(
            &task_metrics
                .task_metrics
                .ok_or_else(|| missing("task_metrics"))?,
        )?,
    })
}

fn decode_load_info(load_info: pb::LoadInfo) -> LoadInfo {
    LoadInfo {
        partition: load_info.partition as usize,
        rows_ready: load_info.rows_ready as usize,
        per_column_bytes_ready: load_info
            .per_column_bytes_ready
            .into_iter()
            .map(|bytes| bytes as usize)
            .collect(),
        per_column_ndv_percentage: load_info.per_column_ndv_percentage,
        per_column_null_percentage: load_info.per_column_null_percentage,
        rows_pulled_from_leaf: load_info.rows_pulled_from_leaf as usize,
        reached_eos: load_info.reached_eos,
    }
}

fn missing(field: &'static str) -> DataFusionError {
    DataFusionError::Internal(format!("Missing field '{field}'"))
}

fn fanout(o_txs: &[UnboundedSender<WorkerMsg>], err: Status) {
    for o_tx in o_txs {
        let _ = o_tx.send(Err(err.clone()));
    }
}

/// Creates a [`WorkerServiceClient`] with high default message size limits.
///
/// This is a convenience function that wraps [`WorkerServiceClient::new`] and configures
/// it with `max_decoding_message_size(usize::MAX)` and `max_encoding_message_size(usize::MAX)`
/// to avoid message size limitations for internal communication.
///
/// Users implementing custom [`ChannelResolver`]s should use this function in their
/// `get_worker_client_for_url` implementations to ensure consistent behavior with built-in
/// implementations.
///
/// # Example
///
/// ```rust
/// # use datafusion::common::DataFusionError;
/// # use datafusion::error::Result;
/// # use tonic::transport::Channel;
/// # use url::Url;
/// # use datafusion_distributed::{ChannelResolver, WorkerChannel, grpc};
///
/// struct MyResolver;
///
/// #[async_trait::async_trait]
/// impl ChannelResolver for MyResolver {
///     async fn get_worker_client_for_url(&self, url: &Url) -> Result<Box<dyn WorkerChannel>> {
///         let channel = Channel::from_shared(url.to_string())
///             .map_err(|err| DataFusionError::External(Box::new(err)))?
///             .connect()
///             .await
///             .map_err(|err| DataFusionError::External(Box::new(err)))?;
///         Ok(grpc::create_worker_client(grpc::BoxCloneSyncChannel::new(channel)))
///     }
/// }
/// ```
///
/// To set other limits, build the [`WorkerServiceClient`] yourself. [`WorkerChannel`] is
/// implemented for `WorkerServiceClient<BoxCloneSyncChannel>`, so create it with `new` or
/// `with_origin`:
///
/// ```rust
/// # use datafusion::error::Result;
/// # use url::Url;
/// # use datafusion_distributed::{ChannelResolver, WorkerChannel, grpc};
///
/// struct CappedResolver {
///     inner: grpc::DefaultChannelResolver,
/// }
///
/// #[async_trait::async_trait]
/// impl ChannelResolver for CappedResolver {
///     async fn get_worker_client_for_url(&self, url: &Url) -> Result<Box<dyn WorkerChannel>> {
///         let channel = self.inner.get_channel(url).await?;
///         let client =
///             grpc::WorkerServiceClient::new(channel).max_decoding_message_size(64 * 1024 * 1024);
///         Ok(Box::new(client))
///     }
/// }
/// ```
///
/// [`WorkerServiceClient`]: super::WorkerServiceClient
pub fn create_worker_client(channel: BoxCloneSyncChannel) -> Box<dyn WorkerChannel> {
    Box::new(
        pb::worker_service_client::WorkerServiceClient::new(channel)
            .max_decoding_message_size(usize::MAX)
            .max_encoding_message_size(usize::MAX),
    )
}

trait ElapsedComputeFutureExt: Future + Sized {
    fn with_elapsed_compute(self, elapsed_compute: Time) -> ElapsedComputeFuture<Self>;
}

pub(super) trait ElapsedComputeStreamExt: Stream + Sized {
    fn with_elapsed_compute(self, elapsed_compute: Time) -> ElapsedComputeStream<Self>;
}

impl<O, F: Future<Output = O>> ElapsedComputeFutureExt for F {
    fn with_elapsed_compute(self, elapsed_compute: Time) -> ElapsedComputeFuture<Self> {
        ElapsedComputeFuture {
            inner: self,
            curr: Duration::default(),
            elapsed_compute,
        }
    }
}

impl<O, S: Stream<Item = O>> ElapsedComputeStreamExt for S {
    fn with_elapsed_compute(self, elapsed_compute: Time) -> ElapsedComputeStream<Self> {
        ElapsedComputeStream {
            inner: self,
            curr: Duration::default(),
            elapsed_compute,
        }
    }
}

#[pin_project(PinnedDrop)]
pub(super) struct ElapsedComputeStream<T> {
    #[pin]
    inner: T,
    curr: Duration,
    elapsed_compute: Time,
}

/// Drop implementation that ensures that any accumulated time is properly dumped to the metric
/// in case the stream gets dropped before completion.
#[pinned_drop]
impl<T> PinnedDrop for ElapsedComputeStream<T> {
    fn drop(self: Pin<&mut Self>) {
        if self.curr > Duration::default() {
            let self_projected = self.project();
            self_projected
                .elapsed_compute
                .add_duration(*self_projected.curr);
        }
    }
}

impl<O, F: Stream<Item = O>> Stream for ElapsedComputeStream<F> {
    type Item = O;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let self_projected = self.project();
        let start = Instant::now();
        let result = self_projected.inner.poll_next(cx);
        *self_projected.curr += start.elapsed();
        if result.is_ready() {
            self_projected
                .elapsed_compute
                .add_duration(*self_projected.curr);
            *self_projected.curr = Duration::default();
        }
        result
    }
}

#[pin_project(PinnedDrop)]
struct ElapsedComputeFuture<T> {
    #[pin]
    inner: T,
    curr: Duration,
    elapsed_compute: Time,
}

/// Drop implementation that ensures that any accumulated time is properly dumped to the metric
/// in case the future gets dropped before completion.
#[pinned_drop]
impl<T> PinnedDrop for ElapsedComputeFuture<T> {
    fn drop(self: Pin<&mut Self>) {
        if self.curr > Duration::default() {
            let self_projected = self.project();
            self_projected
                .elapsed_compute
                .add_duration(*self_projected.curr);
        }
    }
}

impl<O, F: Future<Output = O>> Future for ElapsedComputeFuture<F> {
    type Output = O;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let self_projected = self.project();
        let start = Instant::now();
        let result = self_projected.inner.poll(cx);
        *self_projected.curr += start.elapsed();
        if result.is_ready() {
            self_projected
                .elapsed_compute
                .add_duration(*self_projected.curr);
            *self_projected.curr = Duration::default();
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
    use futures::StreamExt;
    use futures::stream::unfold;

    const PAST_BUDGET: GateDecision = GateDecision::Read {
        within_budget: false,
    };
    const WITHIN_BUDGET: GateDecision = GateDecision::Read {
        within_budget: true,
    };

    #[test]
    fn a_full_connection_waits_while_no_partition_waits() {
        let mut gate = ConnectionGate::default();
        let start = Instant::now();
        assert_eq!(gate.next(0, 0, 0, 0, start), WITHIN_BUDGET);
        assert_eq!(gate.next(7, 8, 0, 0, start), WITHIN_BUDGET);
        for elapsed in [Duration::ZERO, STUCK_AFTER, STUCK_AFTER * 10] {
            assert_eq!(
                gate.next(8, 8, 0, 0, start + elapsed),
                GateDecision::Wait { stuck_at: None }
            );
        }
    }

    #[test]
    fn a_waiting_partition_reads_past_a_stuck_budget() {
        let mut gate = ConnectionGate::default();
        let start = Instant::now();
        let stuck_at = start + STUCK_AFTER;
        let wait = GateDecision::Wait {
            stuck_at: Some(stuck_at),
        };
        assert_eq!(gate.next(8, 8, 1, 0, start), wait);
        assert_eq!(gate.next(8, 8, 1, 0, start + STUCK_AFTER / 2), wait);
        assert_eq!(gate.next(8, 8, 1, 0, stuck_at), PAST_BUDGET);
        assert_eq!(gate.next(64, 8, 1, 0, stuck_at), PAST_BUDGET);
        // Once nothing waits the budget holds again, but consuming only what
        // was read past it leaves the connection stuck for the next wait.
        assert_eq!(
            gate.next(64, 8, 0, 0, stuck_at),
            GateDecision::Wait { stuck_at: None }
        );
        assert_eq!(gate.next(32, 8, 1, 0, stuck_at + STUCK_AFTER), PAST_BUDGET);
    }

    #[test]
    fn releasing_budgeted_messages_restarts_the_wait() {
        let mut gate = ConnectionGate::default();
        let start = Instant::now();
        assert_eq!(
            gate.next(8, 8, 1, 0, start),
            GateDecision::Wait {
                stuck_at: Some(start + STUCK_AFTER)
            }
        );
        let released_at = start + STUCK_AFTER * 3 / 4;
        let restarted = GateDecision::Wait {
            stuck_at: Some(released_at + STUCK_AFTER),
        };
        assert_eq!(gate.next(9, 8, 1, 1, released_at), restarted);
        assert_eq!(gate.next(9, 8, 1, 1, start + STUCK_AFTER), restarted);
        // Draining below the budget reads within it and forgets the stall.
        assert_eq!(gate.next(7, 8, 1, 1, start + STUCK_AFTER), WITHIN_BUDGET);
        let full_again = start + STUCK_AFTER * 2;
        assert_eq!(
            gate.next(8, 8, 1, 1, full_again),
            GateDecision::Wait {
                stuck_at: Some(full_again + STUCK_AFTER)
            }
        );
    }

    #[tokio::test]
    async fn partition_readers_report_waits_and_budgeted_releases() {
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let queued = Arc::new(MemoryConsumer::new("test").register(&pool));
        let progress = Arc::new(GateProgress::default());
        let notify = Arc::new(Notify::new());
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let mut receiver = PartitionReceiver {
            receiver: rx,
            progress: Arc::clone(&progress),
            notify: Arc::clone(&notify),
            waiting: false,
        };
        let waiting = || progress.waiting.load(Ordering::Acquire);
        let released = || progress.released.load(Ordering::Acquire);

        assert!(receiver.next().now_or_never().is_none());
        assert_eq!(waiting(), 1);
        assert!(
            notify.notified().now_or_never().is_some(),
            "a reader that starts waiting wakes the gate"
        );
        assert!(receiver.next().now_or_never().is_none());
        assert_eq!(waiting(), 1, "a reader waits once until it receives");

        for within_budget in [false, true] {
            queued.grow(16);
            let reservation = FlightReservation {
                reservation: Arc::clone(&queued),
                size: 16,
                notify: Arc::clone(&notify),
                progress: Arc::clone(&progress),
                within_budget,
            };
            tx.send(Ok((FlightData::default(), reservation))).unwrap();
        }
        let (_, past_budget) = receiver.next().await.unwrap().unwrap();
        assert_eq!(waiting(), 0);
        drop(past_budget);
        assert_eq!((queued.size(), released()), (16, 0));
        let (_, budgeted) = receiver.next().await.unwrap().unwrap();
        drop(budgeted);
        assert_eq!((queued.size(), released()), (0, 1));

        assert!(receiver.next().now_or_never().is_none());
        assert_eq!(waiting(), 1);
        drop(receiver);
        assert_eq!(waiting(), 0, "a dropped reader no longer waits");
        drop(tx);
    }

    #[tokio::test]
    async fn elapsed_compute_future() {
        async fn cheap() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }

        async fn expensive() {
            let mut _count = 0f64;
            for i in 0..100000 {
                tokio::task::yield_now().await;
                _count /= i as f64
            }
        }

        let cheap_time = Time::new();
        cheap().with_elapsed_compute(cheap_time.clone()).await;
        println!("cheap future: {}", cheap_time.value());

        let expensive_time = Time::new();
        expensive()
            .with_elapsed_compute(expensive_time.clone())
            .await;
        println!("expensive future: {}", expensive_time.value());

        assert!(expensive_time.value() > cheap_time.value());
    }

    #[tokio::test]
    async fn elapsed_compute_stream() {
        fn cheap() -> impl Stream<Item = i64> {
            unfold(0i64, |state| async move {
                if state < 10 {
                    tokio::time::sleep(Duration::from_micros(10)).await;
                    Some((state, state + 1))
                } else {
                    None
                }
            })
        }

        fn expensive() -> impl Stream<Item = i64> {
            unfold(0i64, |state| async move {
                if state < 10 {
                    // Simulate expensive computation
                    let mut _count = 0f64;
                    for i in 1..100000 {
                        _count += (i as f64).sqrt();
                    }
                    tokio::task::yield_now().await;
                    Some((state, state + 1))
                } else {
                    None
                }
            })
        }

        let cheap_time = Time::new();
        cheap()
            .with_elapsed_compute(cheap_time.clone())
            .collect::<Vec<_>>()
            .await;
        println!("cheap future: {}", cheap_time.value());

        let expensive_time = Time::new();
        expensive()
            .with_elapsed_compute(expensive_time.clone())
            .collect::<Vec<_>>()
            .await;
        println!("expensive future: {}", expensive_time.value());

        assert!(expensive_time.value() > cheap_time.value());
    }
}
