#[cfg(all(feature = "integration", test))]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use arrow::array::{Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::error::Result;
    use datafusion::physical_plan::collect;
    use datafusion_distributed::test_utils::in_memory_channel_resolver::start_configured_in_memory_context;
    use datafusion_distributed::test_utils::session_context::register_temp_parquet_table;
    use datafusion_distributed::{DefaultSessionBuilder, DistributedExt, display_plan_ascii};

    /// A sort-preserving merge reads the partitions of each connection in key
    /// order. Under a one-byte connection budget the batch it needs next is
    /// usually queued behind a batch of a partition it does not read yet, so the
    /// connection has to deliver it past the budget instead of pausing forever.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn ordered_merge_completes_under_a_one_byte_connection_budget() -> Result<()> {
        let mut ctx =
            start_configured_in_memory_context(2, DefaultSessionBuilder, |worker| worker).await;
        ctx.set_distributed_worker_connection_buffer_budget_bytes(1)?;
        // Small worker batches give every merged partition many messages.
        ctx.set_distributed_shuffle_batch_size(4)?;
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from_iter_values(
                (0..4096).map(|i| i % 512),
            ))],
        )?;
        let _file = register_temp_parquet_table("input", schema, vec![batch], &ctx).await?;
        let plan = ctx
            .sql("SELECT k, count(*) FROM input GROUP BY k ORDER BY k")
            .await?
            .create_physical_plan()
            .await?;
        let rendered = display_plan_ascii(plan.as_ref(), false);
        println!("{rendered}");
        assert!(
            rendered.contains("SortPreservingMergeExec")
                && rendered.contains("NetworkCoalesceExec"),
            "{rendered}"
        );

        let batches = tokio::time::timeout(Duration::from_secs(60), collect(plan, ctx.task_ctx()))
            .await
            .expect("the ordered merge stopped making progress")?;
        let mut rows = vec![];
        for batch in &batches {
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
        assert_eq!(rows, (0..512).map(|k| (k, 8)).collect::<Vec<_>>());
        Ok(())
    }
}
