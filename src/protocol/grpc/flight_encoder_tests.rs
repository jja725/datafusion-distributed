use super::build_flight_data_stream;
use crate::worker::FlightSendMetrics;
use arrow_flight::decode::FlightRecordBatchStream;
use datafusion::arrow::array::{Array, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::ipc::CompressionType;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::{FutureExt, StreamExt};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::Arc;

// Count allocation requests only on the current thread, inside one synchronous
// encoder poll. Other parallel tests and input construction are not measured.
thread_local! {
    static ALLOCATED: Cell<Option<usize>> = const { Cell::new(None) };
}

#[global_allocator]
static ALLOCATOR: MeasuredSystem = MeasuredSystem;

struct MeasuredSystem;

fn record(size: usize) {
    let _ = ALLOCATED.try_with(|allocated| {
        if let Some(total) = allocated.get() {
            allocated.set(Some(total.saturating_add(size)));
        }
    });
}

// SAFETY: Every operation delegates to the same System allocator with its
// original pointer/layout. The counter neither owns nor dereferences memory.
unsafe impl GlobalAlloc for MeasuredSystem {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        record(new_size);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

fn allocations<T>(body: impl FnOnce() -> T) -> (T, usize) {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            ALLOCATED.set(None);
        }
    }
    assert!(ALLOCATED.get().is_none());
    ALLOCATED.set(Some(0));
    let _reset = Reset;
    let value = body();
    (value, ALLOCATED.get().unwrap())
}

#[test]
fn first_flight_chunk_does_not_encode_the_complete_input_batch() {
    const ROWS: usize = 1 << 20;
    const TARGET: usize = 64 * 1024;
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from_iter_values(0..ROWS as i64))],
    )
    .unwrap();
    let input = RecordBatchStreamAdapter::new(schema, futures::stream::iter([Ok(batch)]));
    let mut encoded =
        build_flight_data_stream(Box::pin(input), None, TARGET, &Default::default()).unwrap();
    let schema = encoded.next().now_or_never().unwrap().unwrap().unwrap();
    let (first, allocated) =
        allocations(|| encoded.next().now_or_never().unwrap().unwrap().unwrap());
    eprintln!(
        "Flight first chunk: input_bytes={}, target={TARGET}, allocated={allocated}",
        ROWS * 8
    );

    // Validate the entire stream as well: chunking must preserve all values
    // and their order, including the final chunk and EOF.
    let stream = futures::stream::iter([Ok(schema), Ok(first)]).chain(encoded);
    let mut decoded = FlightRecordBatchStream::new_from_flight_data(stream);
    let mut expected = 0_i64;
    futures::executor::block_on(async {
        while let Some(batch) = decoded.next().await {
            let batch = batch.unwrap();
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(ids.null_count(), 0);
            for value in ids.values() {
                assert_eq!(*value, expected);
                expected += 1;
            }
        }
    });
    assert_eq!(expected, ROWS as i64);
    // A broad allowance for IPC metadata/reallocation, far below the 8 MiB
    // input. This measures allocation requests, not total process RSS.
    assert!(
        allocated < 8 * TARGET,
        "encoded the full input before yielding: {allocated} bytes"
    );
}

/// Polling the encoder counts as encoding, except the time its input takes to
/// produce the batches.
#[test]
fn encode_time_excludes_the_time_the_input_takes() {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from_iter_values(0..1 << 16))],
    )
    .unwrap();
    let pause = std::time::Duration::from_millis(30);
    let slow = futures::stream::iter([Ok(batch)]).map(move |batch| {
        std::thread::sleep(pause);
        batch
    });
    let input = RecordBatchStreamAdapter::new(schema, slow);
    let metrics = FlightSendMetrics::default();
    let encoded = build_flight_data_stream(
        Box::pin(input),
        Some(CompressionType::ZSTD),
        usize::MAX,
        &metrics,
    )
    .unwrap();
    let messages = futures::executor::block_on(encoded.collect::<Vec<_>>());
    assert!(messages.iter().all(Result::is_ok));
    let (total, input) = (metrics.encode_total.value(), metrics.encode_input.value());
    assert!(
        input >= pause.as_nanos() as usize,
        "{input} ns in the input"
    );
    assert!(
        total > input,
        "{total} ns encoding, {input} ns in the input"
    );
}
