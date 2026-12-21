use crate::common::OnceLockResult;
use crate::common::now_ns;
use crate::distributed_planner::ProducerHead;
use crate::protocol::ProducerHeadSpec;
use crate::{BytesCounterMetric, MaxLatencyMetric, TaskMetrics};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::metrics::{Metric, MetricValue, MetricsSet, Time};
use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::{Notify, oneshot};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
/// TaskData stores state for a single task being executed by this Endpoint. It may be shared
/// by concurrent requests for the same task which execute separate partitions.
pub struct TaskData {
    /// Task context suitable for execute different partitions from the same task.
    pub(crate) task_ctx: Arc<TaskContext>,
    pub(crate) base_plan: Arc<dyn ExecutionPlan>,
    pub(crate) final_plan: Arc<OnceLockResult<Arc<dyn ExecutionPlan>>>,
    /// Sender half of the metrics channel. `impl_coordinator_channel` takes this (via
    /// `Option::take`) when the coordinator channel reaches EOS, sending the collected metrics
    /// back to the coordinator through the `CoordinatorChannel` side channel.
    pub(super) metrics_tx: Arc<std::sync::Mutex<Option<oneshot::Sender<TaskMetrics>>>>,
    /// Metrics related to the execution of a task within a stage. This metrics, instead of being
    /// associated to a specific node, they are global to the task, like the time at which the plan
    /// was fed by the coordinator to the worker.
    pub(super) task_data_metrics: Arc<TaskDataMetrics>,
}

pub(crate) const PLAN_ADDED_AT_METRIC: &str = "plan_added_at";
pub(crate) const PLAN_EXECUTED_AT_METRIC: &str = "plan_executed_at";
pub(crate) const PLAN_FINISHED_AT_METRIC: &str = "plan_finished_at";
pub(crate) const BYTES_SENT_METRIC: &str = "bytes_sent";
pub(crate) const ENCODE_TIME_METRIC: &str = "encode_time";
pub(crate) const SEND_WAIT_TIME_METRIC: &str = "send_wait_time";

/// What sending a task's partitions over Arrow Flight cost, over every request
/// for them. Clones share the same counters.
///
/// A worker task's session config carries them as an extension, so code that
/// sees the task's session, such as a
/// [`crate::WorkerPlanRewriteHandler`], can read them while the task runs:
/// `session_config.get_extension::<FlightSendMetrics>()`. The task reports the
/// same counters to the coordinator when it ends.
#[derive(Debug, Default, Clone)]
pub struct FlightSendMetrics {
    /// Encoded bytes of the messages handed to the network.
    pub(crate) bytes_sent: BytesCounterMetric,
    /// Time spent producing encoded messages, including the time the task's
    /// plan took to produce the batches in them.
    pub(crate) encode_total: Time,
    /// The part of `encode_total` that the task's plan took.
    pub(crate) encode_input: Time,
    /// Time encoded messages waited for memory before they were queued, and
    /// for room in the queue.
    pub(crate) send_wait: Time,
    /// The tasks sending the partitions, which stop once the task's query ends.
    pub(crate) senders: FlightSenders,
}

impl FlightSendMetrics {
    /// Encoded bytes of the messages handed to the network so far.
    pub fn bytes_sent(&self) -> usize {
        self.bytes_sent.value()
    }

    /// Nanoseconds spent encoding messages so far, without the time the
    /// task's plan took to produce the batches in them.
    pub fn encode_time_nanos(&self) -> usize {
        // Polling an encoder also polls the plan for the batches it encodes.
        self.encode_total
            .value()
            .saturating_sub(self.encode_input.value())
    }

    /// Nanoseconds encoded messages waited so far for memory before they were
    /// queued, and for room in the queue.
    pub fn send_wait_time_nanos(&self) -> usize {
        self.send_wait.value()
    }
}

/// The tasks that send a worker task's partitions over Arrow Flight, for every
/// request for them. Once the task's query ends they stop, and the task reports
/// its metrics after they have, so that what they counted as sent covers every
/// message a consumer of the task received, also a consumer that stopped
/// reading before the end. Clones share the same senders.
#[derive(Debug, Default, Clone)]
pub(crate) struct FlightSenders(Arc<FlightSendersState>);

#[derive(Debug, Default)]
struct FlightSendersState {
    stop: CancellationToken,
    running: AtomicUsize,
    idle: Notify,
}

/// A sender of [`FlightSenders`] that has not finished; dropping it marks it
/// finished.
pub(crate) struct RunningSender(Arc<FlightSendersState>);

impl FlightSenders {
    /// Counts a sender as running until the returned guard is dropped.
    pub(crate) fn start(&self) -> RunningSender {
        self.0.running.fetch_add(1, Ordering::SeqCst);
        RunningSender(Arc::clone(&self.0))
    }

    /// Completes once the senders must stop.
    pub(crate) async fn stopped(&self) {
        self.0.stop.cancelled().await
    }

    /// Tells every sender to stop, also one that starts later, and waits up to
    /// `timeout` for the running ones to finish.
    pub(crate) async fn stop(&self, timeout: Duration) {
        self.0.stop.cancel();
        let finished = async {
            loop {
                let idle = self.0.idle.notified();
                tokio::pin!(idle);
                // Registered before the count is read, so the last sender's wake-up
                // cannot be missed.
                idle.as_mut().enable();
                if self.0.running.load(Ordering::SeqCst) == 0 {
                    return;
                }
                idle.await;
            }
        };
        // A sender still running past the timeout may send what the metrics miss.
        let _ = tokio::time::timeout(timeout, finished).await;
    }
}

impl Drop for RunningSender {
    fn drop(&mut self) {
        if self.0.running.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.0.idle.notify_waiters();
        }
    }
}

#[derive(Debug)]
pub(crate) struct TaskDataMetrics {
    pub(super) query_start_time_ns: usize,
    /// When the plan was set by the coordinator.
    pub(super) plan_added_at: MaxLatencyMetric,
    /// When the plan execution was triggered by the parent worker.
    pub(super) plan_executed_at: MaxLatencyMetric,
    /// When the execution stream finished.
    pub(super) plan_finished_at: MaxLatencyMetric,
    /// Sending the task's partitions over Arrow Flight. Partitions that a
    /// consumer on the same worker reads directly do not count.
    pub(crate) flight: FlightSendMetrics,
}

impl TaskDataMetrics {
    /// The task's metrics, counting what sending its partitions costs in
    /// `flight`.
    pub(super) fn new(query_start_time_ns: usize, flight: FlightSendMetrics) -> Self {
        let plan_added_at = MaxLatencyMetric::default();
        plan_added_at.add_duration(Duration::from_nanos(
            now_ns::<u64>().saturating_sub(query_start_time_ns as u64),
        ));
        Self {
            query_start_time_ns,
            plan_added_at,
            plan_finished_at: MaxLatencyMetric::default(),
            plan_executed_at: MaxLatencyMetric::default(),
            flight,
        }
    }

    pub(super) fn mark_execution_started_once(&self) {
        if self.plan_executed_at.value() == 0 {
            self.plan_executed_at.add_duration(Duration::from_nanos(
                now_ns::<u64>().saturating_sub(self.query_start_time_ns as u64),
            ))
        }
    }

    pub(super) fn mark_execution_finished(&self) {
        self.plan_finished_at.add_duration(Duration::from_nanos(
            now_ns::<u64>().saturating_sub(self.query_start_time_ns as u64),
        ))
    }

    pub(super) fn to_metrics_set(&self) -> MetricsSet {
        let mut metrics_set = MetricsSet::new();
        metrics_set.push(max_latency_metric(
            PLAN_ADDED_AT_METRIC,
            &self.plan_added_at,
        ));
        metrics_set.push(max_latency_metric(
            PLAN_EXECUTED_AT_METRIC,
            &self.plan_executed_at,
        ));
        metrics_set.push(max_latency_metric(
            PLAN_FINISHED_AT_METRIC,
            &self.plan_finished_at,
        ));
        let flight = &self.flight;
        metrics_set.push(BytesCounterMetric::new_metric(
            BYTES_SENT_METRIC,
            flight.bytes_sent(),
        ));
        metrics_set.push(time_metric(ENCODE_TIME_METRIC, flight.encode_time_nanos()));
        metrics_set.push(time_metric(
            SEND_WAIT_TIME_METRIC,
            flight.send_wait_time_nanos(),
        ));

        metrics_set
    }
}

fn time_metric(name: &'static str, nanos: usize) -> Arc<Metric> {
    let time = Time::new();
    time.add_duration(Duration::from_nanos(nanos as u64));
    Arc::new(Metric::new(
        MetricValue::Time {
            name: Cow::Borrowed(name),
            time,
        },
        None,
    ))
}

fn max_latency_metric(name: &'static str, value: &MaxLatencyMetric) -> Arc<Metric> {
    Arc::new(Metric::new(
        MetricValue::Custom {
            name: Cow::Borrowed(name),
            value: Arc::new(MaxLatencyMetric::from_nanos(value.value())),
        },
        None,
    ))
}

impl TaskData {
    pub(crate) fn plan(
        &self,
        producer_head_spec: &ProducerHeadSpec,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let result = self.final_plan.get_or_init(|| {
            let producer_head = ProducerHead::from_spec(
                producer_head_spec,
                self.base_plan.schema(),
                &self.task_ctx,
            )?;

            Ok(producer_head.insert(Arc::clone(&self.base_plan))?)
        });
        match result {
            Ok(plan) => Ok(Arc::clone(plan)),
            Err(err) => Err(DataFusionError::Shared(Arc::clone(err))),
        }
    }
}
