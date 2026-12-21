#[cfg(all(feature = "integration", test))]
mod tests {
    use datafusion::catalog::memory::DataSourceExec;
    use datafusion::common::assert_not_contains;
    use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
    use datafusion::common::{Result, assert_contains};
    use datafusion::execution::SessionState;
    use datafusion::physical_plan::display::DisplayableExecutionPlan;
    use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
    use datafusion::physical_plan::{ExecutionPlan, execute_stream};
    use datafusion::prelude::SessionContext;
    use datafusion_distributed::test_utils::localhost::start_localhost_context;
    use datafusion_distributed::test_utils::parquet::register_parquet_tables;
    use datafusion_distributed::test_utils::test_work_unit_feed::{
        RowGeneratorExec, TestWorkUnitFeedExecCodec, TestWorkUnitFeedFunction,
        row_generator_desired_task_count_handler, row_generator_scale_up_leaf_node_handler,
    };
    use datafusion_distributed::{
        DefaultSessionBuilder, DistributedExec, DistributedExt, DistributedLeafExec,
        DistributedMetricsFormat, FlightSendMetrics, NetworkCoalesceExec, NetworkShuffleExec,
        WorkerPlanRewriteEvent, WorkerPlanRewriteEventResponse, WorkerQueryContext,
        display_plan_ascii, rewrite_distributed_plan_with_metrics,
    };
    use futures::TryStreamExt;
    use std::sync::{Arc, Mutex};
    use test_case::test_case;

    #[test_case(DistributedMetricsFormat::Aggregated ; "aggregated_metrics")]
    #[test_case(DistributedMetricsFormat::PerTask ; "per_task_metrics")]
    #[tokio::test]
    async fn test_metrics_collection_in_aggregation(
        format: DistributedMetricsFormat,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (d_ctx, _guard, _) = start_localhost_context(3, DefaultSessionBuilder).await;

        let query =
            r#"SELECT count(*), "RainToday" FROM weather GROUP BY "RainToday" ORDER BY count(*)"#;

        let s_ctx = SessionContext::default();
        let (s_physical, mut d_physical) = execute(&s_ctx, &d_ctx, query).await?;
        d_physical = rewrite_with_metrics(d_physical.clone(), format).await;
        println!("{}", display_plan_ascii(s_physical.as_ref(), true));
        println!("{}", display_plan_ascii(d_physical.as_ref(), true));

        assert_metrics_equal::<DataSourceExec, DistributedLeafExec>(
            ["output_rows", "output_bytes"],
            &s_physical,
            &d_physical,
            0,
        );

        Ok(())
    }

    /// A stage headed by a partial reduce runs on its workers with the shape the coordinator
    /// planned, so each operator's metrics land on that operator and not on the one below it.
    #[test_case(DistributedMetricsFormat::Aggregated ; "aggregated_metrics")]
    #[test_case(DistributedMetricsFormat::PerTask ; "per_task_metrics")]
    #[tokio::test]
    async fn test_metrics_collection_in_partial_reduce(
        format: DistributedMetricsFormat,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mut d_ctx, _guard, _) = start_localhost_context(3, DefaultSessionBuilder).await;
        d_ctx.set_distributed_partial_reduce(true)?;

        let query =
            r#"SELECT count(*), "RainToday" FROM weather GROUP BY "RainToday" ORDER BY count(*)"#;

        let s_ctx = SessionContext::default();
        let (s_physical, mut d_physical) = execute(&s_ctx, &d_ctx, query).await?;
        d_physical = rewrite_with_metrics(d_physical.clone(), format).await;
        println!("{}", display_plan_ascii(s_physical.as_ref(), true));
        println!("{}", display_plan_ascii(d_physical.as_ref(), true));
        assert_contains!(
            display_plan_ascii(d_physical.as_ref(), false),
            "mode=PartialReduce"
        );

        assert_metrics_equal::<DataSourceExec, DistributedLeafExec>(
            ["output_rows", "output_bytes"],
            &s_physical,
            &d_physical,
            0,
        );

        Ok(())
    }

    #[test_case(DistributedMetricsFormat::Aggregated ; "aggregated_metrics")]
    #[test_case(DistributedMetricsFormat::PerTask ; "per_task_metrics")]
    #[tokio::test]
    async fn test_metrics_collection_in_join(
        format: DistributedMetricsFormat,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (d_ctx, _guard, _) = start_localhost_context(3, DefaultSessionBuilder).await;

        let query = r#"
        WITH a AS (
            SELECT
                AVG("MinTemp") as "MinTemp",
                "RainTomorrow"
            FROM weather
            WHERE "RainToday" = 'Yes'
            GROUP BY "RainTomorrow"
        ), b AS (
            SELECT
                AVG("MaxTemp") as "MaxTemp",
                "RainTomorrow"
            FROM weather
            WHERE "RainToday" = 'No'
            GROUP BY "RainTomorrow"
        )
        SELECT
            a."MinTemp",
            b."MaxTemp"
        FROM a
        LEFT JOIN b
        ON a."RainTomorrow" = b."RainTomorrow"
        "#;

        let s_ctx = SessionContext::default();
        let (s_physical, mut d_physical) = execute(&s_ctx, &d_ctx, query).await?;
        d_physical = rewrite_with_metrics(d_physical.clone(), format).await;
        println!("{}", display_plan_ascii(s_physical.as_ref(), true));
        println!("{}", display_plan_ascii(d_physical.as_ref(), true));

        for data_source_index in 0..2 {
            assert_metrics_equal::<DataSourceExec, DistributedLeafExec>(
                ["output_rows", "output_bytes"],
                &s_physical,
                &d_physical,
                data_source_index,
            );
        }

        Ok(())
    }

    #[test_case(DistributedMetricsFormat::Aggregated ; "aggregated_metrics")]
    #[test_case(DistributedMetricsFormat::PerTask ; "per_task_metrics")]
    #[tokio::test]
    async fn test_metrics_collection_in_union(
        format: DistributedMetricsFormat,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (d_ctx, _guard, _) = start_localhost_context(3, DefaultSessionBuilder).await;

        let query = r#"
        SELECT "MinTemp", "RainToday" FROM weather WHERE "MinTemp" > 10.0
        UNION ALL
        SELECT "MaxTemp", "RainToday" FROM weather WHERE "MaxTemp" < 30.0
        UNION ALL
        SELECT "Temp9am", "RainToday" FROM weather WHERE "Temp9am" > 15.0
        UNION ALL
        SELECT "Temp3pm", "RainToday" FROM weather WHERE "Temp3pm" < 25.0
        UNION ALL
        SELECT "Rainfall", "RainToday" FROM weather WHERE "Rainfall" > 5.0
        "#;

        let s_ctx = SessionContext::default();
        let (s_physical, mut d_physical) = execute(&s_ctx, &d_ctx, query).await?;

        d_physical = rewrite_with_metrics(d_physical.clone(), format).await;
        println!("{}", display_plan_ascii(s_physical.as_ref(), true));
        println!("{}", display_plan_ascii(d_physical.as_ref(), true));

        for data_source_index in 0..5 {
            assert_metrics_equal::<DataSourceExec, DistributedLeafExec>(
                ["output_rows", "output_bytes"],
                &s_physical,
                &d_physical,
                data_source_index,
            );
        }
        Ok(())
    }

    #[test_case(DistributedMetricsFormat::Aggregated ; "aggregated_metrics")]
    #[test_case(DistributedMetricsFormat::PerTask ; "per_task_metrics")]
    #[tokio::test]
    async fn test_metric_collection_network_boundaries(
        format: DistributedMetricsFormat,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (d_ctx, _guard, _) = start_localhost_context(3, DefaultSessionBuilder).await;

        let query =
            r#"SELECT count(*), "RainToday" FROM weather GROUP BY "RainToday" ORDER BY count(*)"#;

        let s_ctx = SessionContext::default();
        let (s_physical, mut d_physical) = execute(&s_ctx, &d_ctx, query).await?;
        d_physical = rewrite_with_metrics(d_physical.clone(), format).await;
        println!("{}", display_plan_ascii(s_physical.as_ref(), true));
        println!("{}", display_plan_ascii(d_physical.as_ref(), true));

        let value = node_metrics::<NetworkCoalesceExec>(&d_physical, "bytes_transferred", 1);
        assert!(value > 100);
        let value = node_metrics::<NetworkCoalesceExec>(&d_physical, "max_mem_used", 1);
        assert!(value > 100);
        let value = node_metrics::<NetworkCoalesceExec>(&d_physical, "elapsed_compute", 1);
        assert!(value > 100);
        let value = node_metrics::<NetworkCoalesceExec>(&d_physical, "network_latency_min", 1);
        assert!(value > 0);
        let value = node_metrics::<NetworkCoalesceExec>(&d_physical, "network_latency_max", 1);
        assert!(value > 0);
        let value = node_metrics::<NetworkCoalesceExec>(&d_physical, "network_latency_p50", 1);
        assert!(value > 0);
        let value = node_metrics::<NetworkCoalesceExec>(&d_physical, "network_latency_first", 1);
        assert!(value > 0);
        let value = node_metrics::<NetworkCoalesceExec>(&d_physical, "network_latency_sum", 1);
        assert!(value > 0);
        let value = node_metrics::<NetworkCoalesceExec>(&d_physical, "network_latency_count", 1);
        assert!(value > 0);

        let value = node_metrics::<NetworkShuffleExec>(&d_physical, "bytes_transferred", 1);
        assert!(value > 100);
        let value = node_metrics::<NetworkShuffleExec>(&d_physical, "max_mem_used", 1);
        assert!(value > 100);
        let value = node_metrics::<NetworkShuffleExec>(&d_physical, "elapsed_compute", 1);
        assert!(value > 100);
        let value = node_metrics::<NetworkShuffleExec>(&d_physical, "network_latency_min", 1);
        assert!(value > 0);
        let value = node_metrics::<NetworkShuffleExec>(&d_physical, "network_latency_max", 1);
        assert!(value > 0);
        let value = node_metrics::<NetworkCoalesceExec>(&d_physical, "network_latency_p50", 1);
        assert!(value > 0);
        let value = node_metrics::<NetworkShuffleExec>(&d_physical, "network_latency_first", 1);
        assert!(value > 0);
        let value = node_metrics::<NetworkShuffleExec>(&d_physical, "network_latency_sum", 1);
        assert!(value > 0);
        let value = node_metrics::<NetworkShuffleExec>(&d_physical, "network_latency_count", 1);
        assert!(value > 0);

        // What receiving cost: the received bytes without compression, decoding,
        // and the waits for the first and every later message. Pauses for a
        // full budget are reported even when there were none.
        for name in [
            "bytes_uncompressed",
            "decode_time",
            "receive_start_time",
            "receive_wait_time",
        ] {
            node_metrics::<NetworkCoalesceExec>(&d_physical, name, 1);
            node_metrics::<NetworkShuffleExec>(&d_physical, name, 1);
        }
        for name in ["bytes_uncompressed", "receive_paused_time"] {
            assert!(
                has_metric::<NetworkCoalesceExec>(&d_physical, name)
                    && has_metric::<NetworkShuffleExec>(&d_physical, name),
                "{name} is missing"
            );
        }
        // Compression only shrinks what is sent.
        assert!(
            node_metrics::<NetworkShuffleExec>(&d_physical, "bytes_uncompressed", 1)
                >= node_metrics::<NetworkShuffleExec>(&d_physical, "bytes_transferred", 1) / 2
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_stage_level_metric_collection() -> Result<(), Box<dyn std::error::Error>> {
        let format = DistributedMetricsFormat::PerTask;
        let (d_ctx, _guard, _) = start_localhost_context(3, DefaultSessionBuilder).await;

        let query =
            r#"SELECT count(*), "RainToday" FROM weather GROUP BY "RainToday" ORDER BY count(*)"#;

        let s_ctx = SessionContext::default();
        let (_, mut d_physical) = execute(&s_ctx, &d_ctx, query).await?;
        d_physical = rewrite_with_metrics(d_physical.clone(), format).await;

        let display = display_plan_ascii(d_physical.as_ref(), true);
        assert_not_contains!(&display, "metrics=[]");
        assert_contains!(&display, "plan_added_at");
        assert_contains!(&display, "plan_executed_at");
        assert_contains!(&display, "plan_finished_at");
        assert_contains!(&display, "bytes_sent");
        assert_contains!(&display, "encode_time");
        assert_contains!(&display, "send_wait_time");

        Ok(())
    }

    /// Every task reports what sending its partitions over Arrow Flight cost, and the
    /// coordinator lists those metrics by task.
    #[tokio::test]
    async fn test_task_level_flight_metrics() -> Result<(), Box<dyn std::error::Error>> {
        let (d_ctx, _guard, _) = start_localhost_context(3, DefaultSessionBuilder).await;

        let query =
            r#"SELECT count(*), "RainToday" FROM weather GROUP BY "RainToday" ORDER BY count(*)"#;

        let s_ctx = SessionContext::default();
        let (_, d_physical) = execute(&s_ctx, &d_ctx, query).await?;
        let exec = d_physical
            .downcast_ref::<DistributedExec>()
            .expect("a distributed plan");
        exec.wait_for_metrics().await;
        let tasks = exec.task_metrics();
        assert!(!tasks.is_empty());
        let total = |name: &str| {
            let mut sum = 0;
            for (key, metrics) in &tasks {
                let values: Vec<usize> = metrics
                    .iter()
                    .filter(|metric| metric.value().name() == name)
                    .map(|metric| metric.value().as_usize())
                    .collect();
                assert_eq!(values.len(), 1, "{key:?}: {name}");
                sum += values[0];
            }
            sum
        };
        assert!(total("bytes_sent") > 100);
        assert!(total("encode_time") > 0);
        total("send_wait_time");
        let keys: Vec<_> = tasks
            .iter()
            .map(|(key, _)| (key.stage_id, key.task_number))
            .collect();
        let mut sorted = keys.clone();
        sorted.sort();
        assert_eq!(keys, sorted);

        Ok(())
    }

    /// A worker task's session carries the counters of what sending its partitions costs,
    /// which hold at least what the task reports when it ends.
    #[tokio::test]
    async fn test_task_flight_metrics_in_the_worker_session()
    -> Result<(), Box<dyn std::error::Error>> {
        let (d_ctx, _guard, _) =
            start_localhost_context(3, build_state_keeping_flight_metrics).await;

        let query =
            r#"SELECT count(*), "RainToday" FROM weather GROUP BY "RainToday" ORDER BY count(*)"#;
        let (_, d_physical) = execute(&SessionContext::default(), &d_ctx, query).await?;
        let exec = d_physical
            .downcast_ref::<DistributedExec>()
            .expect("a distributed plan");
        exec.wait_for_metrics().await;
        let tasks = exec.task_metrics();
        let reported = |name: &str| -> usize {
            tasks
                .iter()
                .flat_map(|(_, metrics)| metrics.iter())
                .filter(|metric| metric.value().name() == name)
                .map(|metric| metric.value().as_usize())
                .sum()
        };
        let kept = KEPT_FLIGHT_METRICS.lock().unwrap().clone();
        let kept_sum = |value: fn(&FlightSendMetrics) -> usize| -> usize {
            kept.iter().map(|flight| value(flight.as_ref())).sum()
        };

        assert_eq!(kept.len(), tasks.len());
        assert!(kept_sum(FlightSendMetrics::bytes_sent) > 100);
        assert!(kept_sum(FlightSendMetrics::bytes_sent) >= reported("bytes_sent"));
        assert!(kept_sum(FlightSendMetrics::encode_time_nanos) >= reported("encode_time"));
        assert!(kept_sum(FlightSendMetrics::send_wait_time_nanos) >= reported("send_wait_time"));

        Ok(())
    }

    #[tokio::test]
    async fn test_metric_collection_display_all_have_metrics()
    -> Result<(), Box<dyn std::error::Error>> {
        let format = DistributedMetricsFormat::PerTask;
        let (d_ctx, _guard, _) = start_localhost_context(3, DefaultSessionBuilder).await;

        let query =
            r#"SELECT count(*), "RainToday" FROM weather GROUP BY "RainToday" ORDER BY count(*)"#;

        let s_ctx = SessionContext::default();
        let (_, mut d_physical) = execute(&s_ctx, &d_ctx, query).await?;
        d_physical = rewrite_with_metrics(d_physical.clone(), format).await;

        let display =
            DisplayableExecutionPlan::with_metrics(d_physical.children().swap_remove(0).as_ref())
                .indent(true)
                .to_string();
        assert_not_contains!(display, "metrics=[]");

        let display = display_plan_ascii(d_physical.as_ref(), true);
        assert_not_contains!(display, "metrics=[]");

        Ok(())
    }

    /// Ensures the per-task metrics of a `DistributedLeafExec` render next to each task variant
    /// when using `PerTask`, while the `Aggregated` format keeps a single metrics block on the
    /// header line.
    ///
    /// This guards against the regression where the per-task metrics were sourced from the
    /// un-rewritten `leaf.metrics()` (always empty) instead of the wrapping `MetricsWrapperExec`,
    /// which collapsed all metrics onto the header line regardless of format.
    #[test_case(DistributedMetricsFormat::Aggregated ; "aggregated_metrics")]
    #[test_case(DistributedMetricsFormat::PerTask ; "per_task_metrics")]
    #[tokio::test]
    async fn test_distributed_leaf_metrics_display(
        format: DistributedMetricsFormat,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (d_ctx, _guard, _) = start_localhost_context(3, DefaultSessionBuilder).await;

        let query =
            r#"SELECT count(*), "RainToday" FROM weather GROUP BY "RainToday" ORDER BY count(*)"#;

        let s_ctx = SessionContext::default();
        let (_, mut d_physical) = execute(&s_ctx, &d_ctx, query).await?;
        d_physical = rewrite_with_metrics(d_physical.clone(), format).await;

        let display = display_plan_ascii(d_physical.as_ref(), true);
        println!("{display}");

        let header = display
            .lines()
            .find(|l| l.contains("DistributedLeafExec:"))
            .expect("expected a DistributedLeafExec in the distributed plan");

        // Collect the per-task variant lines (eg. `t0: DataSourceExec: ...`).
        let mut variants = vec![];
        while let Some(line) = display
            .lines()
            .find(|l| l.contains(format!("t{}: DataSourceExec", variants.len()).as_str()))
        {
            variants.push(line);
        }
        assert!(
            variants.len() > 1,
            "expected the leaf to be split across multiple tasks, got {}",
            variants.len()
        );

        match format {
            DistributedMetricsFormat::PerTask => {
                // Metrics belong next to each variant, not aggregated on the header line.
                assert_not_contains!(header, "metrics=");
                for (task, line) in variants.iter().enumerate() {
                    assert_contains!(*line, format!("metrics=[output_rows={{{task}:"));
                }
            }
            DistributedMetricsFormat::Aggregated => {
                // A single aggregated metrics block lives on the header; variants stay bare.
                assert_contains!(header, "metrics=[output_rows=");
                for line in &variants {
                    assert_not_contains!(*line, "metrics=");
                }
            }
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_metrics_collection_in_work_unit_feed_exec()
    -> Result<(), Box<dyn std::error::Error>> {
        async fn build_state(ctx: WorkerQueryContext) -> Result<SessionState> {
            Ok(ctx
                .builder
                .with_distributed_user_codec(TestWorkUnitFeedExecCodec)
                .build())
        }

        let (mut ctx, _guard, _) = start_localhost_context(3, build_state).await;
        ctx.set_distributed_work_unit_feed(|p: &RowGeneratorExec| Some(&p.feed));
        ctx.set_distributed_user_codec(TestWorkUnitFeedExecCodec);
        ctx.set_distributed_desired_task_count_handler(row_generator_desired_task_count_handler);
        ctx.set_distributed_scale_up_leaf_node_handler(row_generator_scale_up_leaf_node_handler);
        ctx.register_udtf("test_work_unit", Arc::new(TestWorkUnitFeedFunction));

        // Two tasks × two partitions × comma-separated row counts. Total work units sent:
        // 2 (t0/p0) + 1 (t0/p1) + 1 (t1/p0) + 2 (t1/p1) = 6.
        let df = ctx
            .sql("SELECT * FROM test_work_unit('t', 2, 'rows(3),rows(4)', 'rows(1)', 'rows(1)', 'rows(2),rows(5)')")
            .await?;
        let plan = df.create_physical_plan().await?;
        execute_stream(plan.clone(), ctx.task_ctx())?
            .try_collect::<Vec<_>>()
            .await?;

        let plan =
            rewrite_distributed_plan_with_metrics(plan, DistributedMetricsFormat::PerTask).await?;

        let work_units_sent = node_metrics::<RowGeneratorExec>(&plan, "work_units_sent", 0);
        assert_eq!(work_units_sent, 6);

        Ok(())
    }

    #[tokio::test]
    async fn test_metrics_collection_dynamic() -> Result<(), Box<dyn std::error::Error>> {
        let (mut d_ctx, _guard, _) = start_localhost_context(3, DefaultSessionBuilder).await;
        d_ctx.set_distributed_dynamic_task_count(true)?;

        let query =
            r#"SELECT count(*), "RainToday" FROM weather GROUP BY "RainToday" ORDER BY count(*)"#;

        let s_ctx = SessionContext::default();
        let (s_physical, mut d_physical) = execute(&s_ctx, &d_ctx, query).await?;
        d_physical = rewrite_with_metrics(d_physical, DistributedMetricsFormat::Aggregated).await;
        println!("{}", display_plan_ascii(s_physical.as_ref(), true));
        println!("{}", display_plan_ascii(d_physical.as_ref(), true));

        assert_metrics_equal::<DataSourceExec, DistributedLeafExec>(
            ["output_rows", "output_bytes"],
            &s_physical,
            &d_physical,
            0,
        );

        assert_metrics_equal::<SortPreservingMergeExec, SortPreservingMergeExec>(
            ["output_rows", "output_bytes"],
            &s_physical,
            &d_physical,
            0,
        );

        Ok(())
    }

    /// Looks for an [ExecutionPlan] that matches the provided type parameter `T1` in
    /// the left node and `T2` in the right node and compares its metrics.
    /// There might be more than one, so `index` determines which one is compared.
    ///
    /// If the two root nodes contain a child T with different metrics, the assertion fails.
    fn assert_metrics_equal<T1: ExecutionPlan + 'static, T2: ExecutionPlan + 'static>(
        names: impl IntoIterator<Item = &'static str>,
        one: &Arc<dyn ExecutionPlan>,
        other: &Arc<dyn ExecutionPlan>,
        index: usize,
    ) {
        for name in names.into_iter() {
            let one_metric = node_metrics::<T1>(one, name, index);
            let other_metric = node_metrics::<T2>(other, name, index);
            assert_eq!(one_metric, other_metric);
        }
    }

    /// Waits for all worker metrics to arrive then rewrites the plan with them.
    async fn rewrite_with_metrics(
        plan: Arc<dyn ExecutionPlan>,
        format: DistributedMetricsFormat,
    ) -> Arc<dyn ExecutionPlan> {
        rewrite_distributed_plan_with_metrics(plan, format)
            .await
            .unwrap()
    }

    async fn execute(
        s_ctx: &SessionContext,
        d_ctx: &SessionContext,
        query: &str,
    ) -> Result<(Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>), Box<dyn std::error::Error>> {
        register_parquet_tables(s_ctx).await?;
        register_parquet_tables(d_ctx).await?;

        let s_df = s_ctx.sql(query).await?;
        let s_physical = s_df.create_physical_plan().await?;
        execute_stream(s_physical.clone(), s_ctx.task_ctx())?
            .try_collect::<Vec<_>>()
            .await?;

        let d_df = d_ctx.sql(query).await?;
        let d_physical = d_df.create_physical_plan().await?;
        execute_stream(d_physical.clone(), d_ctx.task_ctx())?
            .try_collect::<Vec<_>>()
            .await?;

        Ok((s_physical, d_physical))
    }

    /// Whether some node of type `T` reports a metric named `metric_name`, of any value.
    fn has_metric<T: ExecutionPlan + 'static>(
        plan: &Arc<dyn ExecutionPlan>,
        metric_name: &str,
    ) -> bool {
        let mut found = false;
        plan.apply(|plan| {
            if plan.name() == T::static_name()
                && let Some(metrics) = plan.metrics()
            {
                found |= metrics
                    .iter()
                    .any(|metric| metric.value().name() == metric_name);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        found
    }

    fn node_metrics<T: ExecutionPlan + 'static>(
        plan: &Arc<dyn ExecutionPlan>,
        metric_name: &str,
        mut index: usize,
    ) -> usize {
        let mut metrics = None;
        plan.clone()
            .transform_down(|plan| {
                if plan.name() == T::static_name() {
                    metrics = plan.metrics();
                    if index == 0 {
                        return Ok(Transformed::new(plan, false, TreeNodeRecursion::Stop));
                    }
                    index -= 1;
                }
                Ok(Transformed::no(plan))
            })
            .unwrap();
        let metrics = metrics
            .unwrap_or_else(|| panic!("Could not find metrics for plan {}", T::static_name()));
        let summed = metrics
            .iter()
            .filter(|v| v.value().name().starts_with(metric_name))
            .map(|v| v.value().as_usize())
            .sum();
        assert!(
            summed > 0,
            "Sum of metric values is 0. Either the metric {metric_name} is not present or the test is too trivial"
        );
        summed
    }

    /// Every [`FlightSendMetrics`] the workers of
    /// `test_task_flight_metrics_in_the_worker_session` found in a task's session.
    static KEPT_FLIGHT_METRICS: Mutex<Vec<Arc<FlightSendMetrics>>> = Mutex::new(Vec::new());

    /// A worker session whose plan rewrite handler keeps each task's [`FlightSendMetrics`].
    async fn build_state_keeping_flight_metrics(ctx: WorkerQueryContext) -> Result<SessionState> {
        Ok(ctx
            .builder
            .with_distributed_worker_plan_rewrite_handler(|event: WorkerPlanRewriteEvent<'_>| {
                if let Some(flight) = event.session_config.get_extension::<FlightSendMetrics>() {
                    KEPT_FLIGHT_METRICS.lock().unwrap().push(flight);
                }
                Ok(WorkerPlanRewriteEventResponse::new(event.plan))
            })
            .build())
    }
}
