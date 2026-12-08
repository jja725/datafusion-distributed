#[cfg(all(feature = "integration", test))]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use arrow::array::{Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::error::Result;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::physical_plan::execute_stream;
    use datafusion_distributed::test_utils::in_memory_channel_resolver::start_configured_in_memory_context;
    use datafusion_distributed::test_utils::session_context::register_temp_parquet_table;
    use datafusion_distributed::{DefaultSessionBuilder, DistributedExt, display_plan_ascii};
    use futures::{StreamExt, TryStreamExt};
    use test_case::test_case;

    #[test_case(true, true; "completed_with_metrics")]
    #[test_case(false, true; "completed_without_metrics")]
    #[test_case(true, false; "dropped_with_metrics")]
    #[test_case(false, false; "dropped_without_metrics")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn worker_releases_join_memory(collect_metrics: bool, finish: bool) -> Result<()> {
        // Four concurrent sorts each reserve 10 MiB by default. Allow the
        // query to finish before checking release; this is not an OOM test.
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024));
        let runtime = Arc::new(
            RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::clone(&pool))
                .build()?,
        );
        let mut ctx = start_configured_in_memory_context(4, DefaultSessionBuilder, move |worker| {
            worker.with_runtime_env(Arc::clone(&runtime))
        })
        .await;
        ctx.set_distributed_metrics_collection(collect_metrics)?;
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from_iter_values(
                (0..4096).map(|i| i % 257),
            ))],
        )?;
        let file = register_temp_parquet_table("input", schema, vec![batch], &ctx).await?;
        let sql = if finish {
            "SELECT a.k, count(*) FROM input a JOIN input b ON a.k = b.k \
             WHERE a.k < 8 GROUP BY a.k ORDER BY a.k"
        } else {
            "SELECT a.k, b.k FROM input a JOIN input b ON a.k = b.k"
        };
        let plan = ctx.sql(sql).await?.create_physical_plan().await?;
        let rendered = display_plan_ascii(plan.as_ref(), false);
        assert!(rendered.contains("HashJoinExec"), "{rendered}");
        assert!(rendered.contains("Network"), "{rendered}");
        let mut stream = execute_stream(plan, ctx.task_ctx())?;
        if finish {
            let batches = stream.by_ref().try_collect::<Vec<_>>().await?;
            let mut rows = vec![];
            for batch in batches {
                let keys = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let counts = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                rows.extend((0..batch.num_rows()).map(|i| (keys.value(i), counts.value(i))));
            }
            assert_eq!(rows, (0..8).map(|k| (k, 256)).collect::<Vec<_>>());
        } else {
            assert!(stream.try_next().await?.is_some());
        }
        drop(stream);

        // Keep the worker alive and observe its pool directly. Querying the
        // task-count test helper also runs cache maintenance and hides retention.
        let released = tokio::time::timeout(Duration::from_secs(5), async {
            while pool.reserved() != 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        tokio::fs::remove_file(file).await?;
        assert!(
            released.is_ok(),
            "idle worker retained {} operator bytes",
            pool.reserved()
        );
        Ok(())
    }
}
