use crate::common::TreeNodeExt;
use crate::events::{WorkerPlanRewriteEvent, WorkerPlanRewriteHandlers};
use crate::execution_plans::SamplerExec;
use crate::work_unit_feed::{RemoteWorkUnitFeedRegistry, set_work_unit_received_time};
use crate::worker::LocalWorkerContext;
use crate::worker::task_data::{FlightSendMetrics, TaskDataMetrics};
use crate::{
    CoordinatorToWorkerMsg, DistributedCodec, DistributedConfig, DistributedExt,
    DistributedTaskContext, TaskData, TaskMetrics, Worker, WorkerQueryContext,
    WorkerToCoordinatorMsg,
};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result, exec_datafusion_err, internal_err};
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionConfig;
use datafusion_proto::physical_plan::AsExecutionPlan;
use datafusion_proto::protobuf::PhysicalPlanNode;
use futures::stream::{BoxStream, FuturesUnordered};
use futures::{FutureExt, StreamExt, TryStreamExt};
use http::HeaderMap;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::sync::oneshot::Sender;

impl Worker {
    pub async fn coordinator_channel(
        &self,
        headers: HeaderMap,
        mut stream: BoxStream<'static, Result<CoordinatorToWorkerMsg>>,
    ) -> Result<BoxStream<'static, Result<WorkerToCoordinatorMsg>>> {
        // The first message must be a SetPlanRequest.
        let Some(msg) = stream.try_next().await? else {
            return internal_err!("Empty Coordinator stream");
        };

        let CoordinatorToWorkerMsg::SetPlanRequest(request) = msg else {
            return internal_err!("First Coordinator message must be SetPlanRequest");
        };

        let key = request.task_key;

        let entry = self
            .task_data_entries
            .get_with(key, async { Default::default() })
            .await;

        let mut remote_work_unit_feed_registry = RemoteWorkUnitFeedRegistry::default();
        for decl in request.work_unit_feed_declarations {
            remote_work_unit_feed_registry.add(decl.id, decl.partitions);
        }

        let (metrics_tx, metrics_rx) = oneshot::channel();
        let mut load_info_rxs = vec![];

        let task_data = || async {
            // What sending the task's partitions costs, readable from its session while it runs.
            let flight = FlightSendMetrics::default();
            let mut cfg = SessionConfig::default()
                .with_extension(Arc::new(remote_work_unit_feed_registry.receivers))
                .with_extension(Arc::new(DistributedTaskContext {
                    task_index: request.task_key.task_number,
                    task_count: request.task_count,
                }))
                .with_extension(Arc::new(LocalWorkerContext {
                    task_data_entries: Arc::clone(&self.task_data_entries),
                    self_url: request.target_worker_url,
                }))
                .with_extension(Arc::new(flight.clone()))
                .with_distributed_option_extension_from_headers::<DistributedConfig>(&headers)?;

            let d_cfg = DistributedConfig::from_config_options(cfg.options())?;
            let shuffle_batch_size = d_cfg.shuffle_batch_size;
            let collect_metrics = d_cfg.collect_metrics;
            if shuffle_batch_size != 0 {
                cfg = cfg.with_batch_size(shuffle_batch_size);
            }

            let session_state = self
                .session_builder
                .build_session_state(WorkerQueryContext {
                    builder: SessionStateBuilder::new()
                        .with_default_features()
                        .with_config(cfg)
                        .with_runtime_env(Arc::clone(&self.runtime)),
                    headers,
                })
                .await?;

            let codec = DistributedCodec::new_combined_with_user(session_state.config());
            let task_ctx = session_state.task_ctx();
            let proto_node = PhysicalPlanNode::try_decode(request.plan_proto.as_ref())?;
            let ev = WorkerPlanRewriteEvent {
                plan: proto_node.try_into_physical_plan(&task_ctx, &codec)?,
                session_config: session_state.config(),
            };
            let plan = WorkerPlanRewriteHandlers::handle(ev)?.plan;
            load_info_rxs =
                SamplerExec::kick_off_first_sampler(Arc::clone(&plan), Arc::clone(&task_ctx))?;

            // Initialize partition count to the number of partitions in the stage
            Ok::<_, DataFusionError>(TaskData {
                base_plan: plan,
                final_plan: Arc::new(OnceLock::new()),
                task_ctx,
                metrics_tx: match collect_metrics {
                    true => Arc::new(std::sync::Mutex::new(Some(metrics_tx))),
                    false => Arc::new(std::sync::Mutex::new(None)),
                },
                task_data_metrics: Arc::new(TaskDataMetrics::new(
                    request.query_start_time_ns,
                    flight,
                )),
            })
        };

        let task_data_result = task_data().await.map_err(Arc::new);

        entry
            .write(task_data_result.clone())
            .map_err(|e| exec_datafusion_err!("{e}"))?;

        let task_data = task_data_result.map_err(DataFusionError::Shared)?;

        // Continue reading remaining messages (work unit feed data) in the background.
        let mut work_unit_senders = Some(remote_work_unit_feed_registry.senders);
        let task_data_entries = Arc::clone(&self.task_data_entries);

        // This tokio task takes ownership of the `oneshot::Sender<pb::TaskMetrics>` that keeps
        // alive the worker->coordinator stream. as soon as this task ends, the runtime metrics
        // are send back and the worker->coordinator stream ends. The flow is the following:
        // 1. The query ends normally, as all Arrow RecordBatches are already streamed.
        // 2. In DistributedExec::execute(), the end query guard is dropped.
        // 3. In StageCoordinator::send_plan_task(), `end_stream_notifier` fires and the
        //    coordinator->worker channel is gracefully ended.
        // 4. The coordinator->worker channel EOS is received by this same function, ending the
        //    loop inside this `tokio::spawn` below.
        // 5. The task's partition senders stop, the metrics are sent back in the
        //    worker->coordinator channel, and then that channel is closed.
        #[allow(clippy::disallowed_methods)]
        tokio::spawn(async move {
            let mut stream = stream.map_ok(set_work_unit_received_time);
            // Whether the coordinator ended the channel, as it does once the query ends,
            // rather than the channel failing.
            let query_ended = loop {
                let msg = match stream.next().await {
                    Some(Ok(msg)) => msg,
                    Some(Err(_)) => break false,
                    None => break true,
                };
                match msg {
                    CoordinatorToWorkerMsg::SetPlanRequest(_) => {
                        // SetPlanRequest should be the first already polled message in the stream,
                        // if some reached here it means that something is wrong.
                        continue;
                    }
                    CoordinatorToWorkerMsg::WorkUnitBatch(work_unit_batch) => {
                        let Some(work_unit_senders) = work_unit_senders.as_mut() else {
                            continue;
                        };
                        for wu in work_unit_batch.batch {
                            let id = wu.id;
                            let partition = wu.partition;
                            let Some(tx) = work_unit_senders.get(&(wu.id, partition)) else {
                                continue;
                            };
                            if tx.send(Ok(wu)).is_err() {
                                // Channel closed, this sender needs to be dropped, as none will ever
                                // be listening on the other side.
                                work_unit_senders.remove(&(id, partition));
                                continue;
                            }
                        }
                    }
                    CoordinatorToWorkerMsg::WorkUnitEos => {
                        // No further work unit message will be received here, so drop all the
                        // sender sides so that receiver sides see an EOS upon draining the
                        // remaining messages.
                        //
                        // The [WorkUnitEos] message just applies work units, and it's not a global
                        // EOS signal for the coordinator->worker stream, as there might be more
                        // messages of different nature in that stream.
                        let _ = work_unit_senders.take();
                    }
                }
            };

            // Nothing reads the task's partitions once its query has ended. Stop sending them
            // before reporting the task's metrics, so the bytes it reports sent cover every
            // message a consumer received, also one that stopped reading early (above a
            // satisfied LIMIT, say) but still counts what arrives until it is dropped.
            if query_ended {
                let senders = &task_data.task_data_metrics.flight.senders;
                senders.stop(SENDERS_STOP_TIMEOUT).await;
            }
            let metrics_tx = task_data.metrics_tx.lock().unwrap().take();
            if let Some(Ok(plan)) = task_data.final_plan.get() {
                let d_ctx = DistributedTaskContext {
                    task_index: key.task_number,
                    task_count: request.task_count,
                };
                let task_data_metrics = &task_data.task_data_metrics;
                task_data_metrics.mark_execution_finished();
                if let Some(metrics_tx) = metrics_tx {
                    send_metrics_via_channel(metrics_tx, plan, d_ctx, task_data_metrics);
                }
            }
            // A terminal error releases cached resources even if the slot remains cached.
            // Empty means setup is pending: readers would wait and writers could refill it.
            // Match this setup so an older channel cannot finalize its replacement.
            if entry.seal_with_value_if(
                |current| {
                    current.as_ref().is_ok_and(|current| {
                        // Each setup creates a fresh final_plan Arc; its TaskData clones share it.
                        Arc::ptr_eq(&current.final_plan, &task_data.final_plan)
                    })
                },
                Err(Arc::new(exec_datafusion_err!(
                    "Coordinator channel closed for task {key:?}"
                ))),
            ) {
                task_data_entries.invalidate(&key).await;
            }
        });

        let load_info_stream = FuturesUnordered::from_iter(load_info_rxs)
            .filter_map(async |load_info_or_channel_dropped| {
                // This error can only happen if the LoadInfo sender was dropped, which is fine.
                let load_info = load_info_or_channel_dropped.ok()?;
                Some(WorkerToCoordinatorMsg::LoadInfo(load_info))
            })
            .chain(futures::stream::once(async move {
                WorkerToCoordinatorMsg::LoadInfoEos
            }));

        // Stream back metrics when the coordinator channel reaches EOS. At that point the
        // coordinator has closed the query-scoped request stream, so any remaining task state can
        // be finalized even if some partition streams were not dropped through the normal path.
        let metrics_stream = metrics_rx.into_stream();
        let metrics_stream = metrics_stream.filter_map(async |task_metrics_or_channel_dropped| {
            let task_metrics = task_metrics_or_channel_dropped.ok()?;
            Some(WorkerToCoordinatorMsg::TaskMetrics(task_metrics))
        });

        Ok(futures::stream::select(load_info_stream, metrics_stream)
            .map(Ok)
            .boxed())
    }
}

/// How long a worker waits for the senders of a task whose query ended to stop before it
/// reports the task's metrics anyway.
const SENDERS_STOP_TIMEOUT: Duration = Duration::from_secs(1);

/// Collects metrics from the plan in pre-order traversal order and sends them via the
/// coordinator channel oneshot.
fn send_metrics_via_channel(
    metrics_tx: Sender<TaskMetrics>,
    plan: &Arc<dyn ExecutionPlan>,
    dt_ctx: DistributedTaskContext,
    task_data_metrics: &Arc<TaskDataMetrics>,
) {
    let mut pre_order_plan_metrics = vec![];
    let _ = plan.apply_with_dt_ctx(dt_ctx, |node, _| {
        pre_order_plan_metrics.push(node.metrics().unwrap_or_default());
        Ok(TreeNodeRecursion::Continue)
    });

    // Ignore send errors — the coordinator channel may have been dropped (e.g. query cancelled).
    let _ = metrics_tx.send(TaskMetrics {
        pre_order_plan_metrics,
        task_metrics: task_data_metrics.to_metrics_set(),
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::grpc::spawn_select_all;
    use crate::worker::task_data::BYTES_SENT_METRIC;
    use crate::{SetPlanRequest, TaskKey};
    use arrow_flight::FlightData;
    use arrow_flight::error::FlightError;
    use datafusion::arrow::datatypes::Schema;
    use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
    use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
    use datafusion_proto::bytes::physical_plan_to_bytes;
    use prost::Message;
    use std::time::Duration;
    use tokio::sync::mpsc::channel;
    use tokio_stream::wrappers::ReceiverStream;
    use url::Url;
    use uuid::Uuid;

    #[tokio::test]
    async fn coordinator_eos_releases_unexecuted_task() -> Result<()> {
        let worker = Worker::default();
        let key = TaskKey {
            query_id: Uuid::nil(),
            stage_id: 0,
            task_number: 0,
        };
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(PlaceholderRowExec::new(Arc::new(Schema::empty())));
        let request = SetPlanRequest {
            task_key: key,
            task_count: 1,
            plan_proto: physical_plan_to_bytes(plan)?.to_vec(),
            work_unit_feed_declarations: vec![],
            target_worker_url: Url::parse("http://worker.test").unwrap(),
            query_start_time_ns: 0,
        };
        let (control, incoming) = channel(1);
        control
            .send(Ok(CoordinatorToWorkerMsg::SetPlanRequest(request)))
            .await
            .unwrap();
        let response = worker
            .coordinator_channel(HeaderMap::new(), ReceiverStream::new(incoming).boxed())
            .await?;
        let task = worker
            .task_data_entries
            .get(&key)
            .await
            .unwrap()
            .read(Duration::from_secs(5))
            .await
            .unwrap()
            .unwrap();
        let context = Arc::downgrade(&task.task_ctx);
        drop(task);
        drop(control);

        // Observe destruction without polling the cache or running its maintenance.
        tokio::time::timeout(Duration::from_secs(5), async {
            response.try_for_each(|_| async { Ok(()) }).await?;
            while context.strong_count() != 0 {
                tokio::task::yield_now().await;
            }
            Ok(())
        })
        .await
        .expect("completed task retained its context without cache maintenance")
    }

    /// Once its coordinator ends the query, a task stops sending its partitions before it
    /// reports its metrics, so they count every message a consumer of the task receives, also
    /// one that stopped reading before the end, as a consumer above a satisfied LIMIT does.
    #[tokio::test]
    async fn a_finished_query_stops_sending_before_its_task_reports_metrics() -> Result<()> {
        let worker = Worker::default();
        let key = TaskKey {
            query_id: Uuid::nil(),
            stage_id: 0,
            task_number: 0,
        };
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(PlaceholderRowExec::new(Arc::new(Schema::empty())));
        let request = SetPlanRequest {
            task_key: key,
            task_count: 1,
            plan_proto: physical_plan_to_bytes(plan)?.to_vec(),
            work_unit_feed_declarations: vec![],
            target_worker_url: Url::parse("http://worker.test").unwrap(),
            query_start_time_ns: 0,
        };
        let (control, incoming) = channel(1);
        control
            .send(Ok(CoordinatorToWorkerMsg::SetPlanRequest(request)))
            .await
            .unwrap();
        let mut response = worker
            .coordinator_channel(HeaderMap::new(), ReceiverStream::new(incoming).boxed())
            .await?;
        let task = worker
            .task_data_entries
            .get(&key)
            .await
            .unwrap()
            .read(Duration::from_secs(5))
            .await
            .unwrap()
            .unwrap();
        // A task reports metrics once it has executed.
        let _ = task.final_plan.set(Ok(Arc::clone(&task.base_plan)));

        // A partition that never ends, of which its consumer reads one message.
        let message = FlightData {
            data_body: vec![7u8; 100].into(),
            ..Default::default()
        };
        let partition =
            futures::stream::repeat_with(move || Ok::<_, FlightError>(message.clone())).boxed();
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let mut partitions = spawn_select_all(
            vec![partition],
            pool,
            1,
            task.task_data_metrics.flight.clone(),
        );
        let mut received = partitions.next().await.unwrap().unwrap().encoded_len();
        drop(task);

        // The coordinator ends the query; the worker reports the task's metrics.
        drop(control);
        let reported = loop {
            match response.next().await {
                Some(Ok(WorkerToCoordinatorMsg::TaskMetrics(metrics))) => break metrics,
                Some(Ok(_)) => continue,
                _ => panic!("the coordinator channel ended without the task's metrics"),
            }
        };
        let sent = reported
            .task_metrics
            .iter()
            .find(|metric| metric.value().name() == BYTES_SENT_METRIC)
            .map(|metric| metric.value().as_usize())
            .expect("the task reports the bytes it sent");

        // What its consumer still finds queued ends, and was counted as sent.
        let drained = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(message) = partitions.next().await {
                received += message.unwrap().encoded_len();
            }
        })
        .await;
        assert!(
            drained.is_ok(),
            "the task kept sending after it reported {sent} bytes sent: {received} received"
        );
        assert_eq!(received, sent);
        Ok(())
    }
}
