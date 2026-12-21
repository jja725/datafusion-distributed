# DFD 3.0.0 transport compatibility fixes

This branch keeps the DataFusion 54 / Arrow 58 dependency baseline at
`518f25b3ec54324c404ab7483366ca49c1b596d4` (DFD 3.0.0). It is a compatibility
backport for Lance Context; it is not an upstream release or a dependency upgrade.

The changes are:

- The queued Flight-message reservation and cancellable lazy receiver slots from
  upstream [#778](https://github.com/datafusion-contrib/datafusion-distributed/commit/32c33a7f76835c80dfc9f6fe9afc8bec6569dc8e),
  authored by alexanderbianchi. The slot change is adapted to 3.0.0's existing
  `OnceLock` groups. Closing a receiver releases queued bytes and wakes the shared
  reader even if its consumer was never polled.
- The public `grpc::WorkerServiceClient` export and documentation from upstream
  [#849](https://github.com/datafusion-contrib/datafusion-distributed/commit/fe4549a5301b3f3ba494725c95f20a4cde3b6382),
  authored by geoHeil. This lets embedders configure finite encoding/decoding
  limits; the existing `create_worker_client` defaults are unchanged.
- Fallible receive-queue admission using `MemoryReservation::try_grow`. A live
  receiver cannot bypass its task context's memory pool. Exhaustion terminates
  the stream with the original typed DataFusion resource error. Abandoned
  receivers are skipped.

- Honor the existing `Worker::with_max_message_size` setting in the Flight
  encoder. The previous encoder unconditionally selected `usize::MAX`, so
  splittable batches could fail a finite transport cap. The default remains
  unlimited. This setting is an approximate chunk target; indivisible rows and
  dictionaries are still subject to the separate transport limits.
- Admit decoded Flight buffers before calling Arrow IPC readers and retain
  their memory reservation until the last Arrow buffer owner is released.
  Compressed output sizes and dictionary concatenation have a separate working
  allowance. LZ4 expansion is validated before Arrow's growable decoder runs.
  Existing dictionary values keep their original reservation through later
  batches, replacement and delta updates. Clones, slices and nested/null buffers
  preserve their backing's reservation after the stream ends or is cancelled.

No task wire fields, plan codecs, dependency versions or default connection
budget change. Decoding adds a direct dependency edge to the already resolved
`lz4_flex` 0.13.1. Encoded receive-queue reservations remain alive through decode
and release separately from decoded backing so retained results do not hold the
queue's progress gate. A connection budget remains a soft flow-control threshold;
the task memory pool supplies the admission limit. Codec workspace, schema and
transport metadata, HTTP/2 buffers and total process RSS are not fully accounted
for by these reservations.

The Lance Context integration exercises the actual TCP/gRPC path in
`crates/lance-context-query/tests/worker_lifecycle/network_memory.rs`:
node/query admission refusal, abandoned queued and lazy receivers, a live
backpressure control with complete rows, and finite client message limits.
The lazy cleanup regressions fail on the queue-only prototype and pass with
both portions of #778. Run the integration against this exact revision:

```sh
cargo test -p lance-context-query --test worker_lifecycle
```

`worker_lifecycle/flight_chunks.rs` also checks complete ordered rows with
uncompressed, LZ4 and Zstd output under a 4 KiB chunk target / 8 KiB server cap,
plus explicit indivisible-value failure and subsequent worker reuse. The three
chunking cases fail against parent `95b2e41f11b8223501064c79483d4701310be911`.

`worker_lifecycle/flight_decode.rs` and `flight_decode_frames.rs` exercise decoded
admission, compressed/uncompressed backing ownership, dictionary replacement and
deltas, nested arrays, cancellation and malformed IPC messages through the
public gRPC client. The initial compression-budget and surviving-slice cases
fail against `c5a313651fc9a9daa893d7449172637fb6055001`. The lazy-receiver cases
check both that live results retain their charge and that dropping results
releases memory while the execution plan remains alive.

These regressions are functional validation, not a throughput or separate-node
benchmark. Use a compatible upstream release only after verifying that it
includes the required fixes and preserves the resolved dependency graph.

Sender admission uses the producing task's memory pool for encoded Flight
messages. Exhaustion waits only while earlier queued or yielded messages can
release space; a message that still cannot fit fails with the typed resource
error. Charges remain attached to the message's byte buffers through clones and
slices, and dropping the consumer stops producers waiting for that backing.
Admission and final release share a short lock to avoid missing the last release.

The sender changes no dependency versions, features or edges. Its reservation
covers the encoded message size after encoding, not the encoder's working
allocations, unused buffer capacity or Tonic/HTTP2 output storage.
`worker_lifecycle/flight_send.rs` verifies query and node budget refusal over TCP,
resource cleanup and a subsequent small task. Both cases and the helper's
oversized-message and surviving-slice regressions fail against the original
sender at `8b11b660d947cf0026ea03ae0b666954229fa841`.

Standalone Clippy also checks this repository's collection rules. Decoder
tracking sets/maps use DataFusion's collection types; only the dictionary map
required by Arrow IPC retains its standard-library type. The empty-input
sampler explicitly drops its reporter after setting EOS, preserving its
existing drop-based notification while avoiding an unused-assignment warning.

Flight encoding applies Arrow's approximate chunk sizing lazily, supplying one
zero-copy slice at a time. This allows downstream backpressure between slices
without queuing all encoded chunks of an input batch. Dictionary/view garbage
collection, row order, compression and the independent transport cap retain
their existing behavior. The input batch remains alive while its slices are
being consumed.

The first-chunk regression validates all 1,048,576 sequential Int64 values through
EOF and counts allocation requests during the first data poll with a 64 KiB
chunk target. It excludes input construction and other threads. This check is
not a peak-RSS measurement or a complete bound on dictionary compaction, IPC or
compression workspace, unused capacity or transport allocations.

A waiting partition reads past a stuck connection budget. A consumer that reads
its partitions in a data-dependent order, such as a sort-preserving merge, can
wait for one partition while the connection's budget is full of messages for
partitions it does not read yet. The message it needs is behind them in the
shared stream, so the gate paused that stream forever. The gate now treats a
full budget as stuck when no message admitted within the budget has been
released for 50 ms; while it is stuck and some live partition reader waits with
nothing queued for it, the reader pulls past the budget. Releasing a message
pulled that way is not progress, so a merge that drains one partition at a time
is not delayed per message. Every message is still admitted against the task's
memory pool, a connection whose readers do not wait still pauses at the budget,
and a consumer that keeps draining its queue keeps it. DataFusion's own
repartition channels go further and keep sending while any live channel is
empty.

`tests/connection_budget_progress.rs` runs a distributed `GROUP BY ... ORDER BY`
whose merge reads two partitions per connection, under a one-byte budget with
four-row worker batches. It hangs until its 60 s timeout against
`0885279beabebce3cecc6bcc0d93fbf17362a3ae` and completes with this change.
Unit tests in `protocol/grpc/worker_client.rs` cover the gate's decisions,
reader waits and which releases count as progress. The Lance Context
integration covers ordered limits, joins waiting for build inputs and the
lazy-partition contract over TCP/gRPC (`tests/pool_progress`,
`tests/worker_lifecycle/network_memory.rs`). No task wire fields, plan codecs,
dependency versions or default budgets change.

Exchange metrics for codec comparisons. Each network boundary also reports, for
the messages it received: `bytes_uncompressed` (their size with every compressed
body buffer counted at its decoded length; a buffer Arrow stored uncompressed
counts without its 8-byte prefix), `decode_time` (decoding, decompression
included), `receive_start_time` (from requesting a task's partitions to their
first message or end), `receive_wait_time` (waiting for each later message) and
`receive_paused_time` (pauses for a full connection budget). Each task reports,
with its other task-level metrics, what sending its partitions over Arrow Flight
cost over every request for them: `bytes_sent` (encoded messages queued for the
network), `encode_time` (polling the Flight encoders minus the time the task's
plan took to produce their batches: dictionary and view compaction, chunking,
IPC encoding and compression) and `send_wait_time` (waiting for sender memory
admission and for room in the stream's queue). Partitions that a consumer on the
same worker reads directly report none of these. `DistributedExec::task_metrics`
lists the task-level metrics the coordinator received, by task.

Times are sums over the connections and partition streams of a boundary or
task, not wall time. Measuring a message adds one IPC header parse on the
receiver and a few clock reads on both sides. Unit tests cover the uncompressed
size of plain, LZ4, Zstandard, raw-stored and dictionary messages, sender byte
and wait counts, encode time without the input's time and the task listing;
`tests/metrics_collection.rs` checks every new metric over localhost workers.
No task wire fields, plan codecs, dependency versions or defaults change; the
new metrics travel in the existing metric messages.

A stage headed by a partial reduce runs on its workers as planned. With
`partial_reduce` on, the planner puts an `AggregateExec` in `PartialReduce` mode
above a stage's hash `RepartitionExec` head. A worker inserting the head its
consumer asks for (`ProducerHead::insert`) replaced only a `RepartitionExec` or
`BroadcastExec` at the top, so it wrapped the partial reduce in a second
repartition: rows were hashed twice, and the coordinator, which maps the
metrics a worker reports onto its own plan by position, showed each operator of
the stage with the metrics of the one above it. A repartition head now replaces
the repartition below a partial reduce. Upstream main (`a2d8f8c3`, 2026-12-20)
still inserts heads the same way. `tests/metrics_collection.rs`
(`test_metrics_collection_in_partial_reduce`) runs a distributed `GROUP BY` with
partial reduce and compares its scan's metrics with a single-node run's; it
fails without this change. No planning, wire fields, plan codecs or defaults
change; partial reduce stays off by default.

A task stops sending its partitions once its query ends, before it reports its
metrics. The coordinator ends a task's channel once the query's head stage has
ended, and the worker reported the task's metrics right away, while the task's
partition senders could still be sending to a consumer that had stopped reading
early, as one above a satisfied `LIMIT` does. That consumer counted what still
arrived until it was dropped, so the exchange metrics above could show a
boundary receiving more bytes than its input stage's tasks reported sending.
Now, when the coordinator ends the channel (not when the channel fails), the
worker tells the task's senders to stop, waits up to a second for them to
finish, and then reports the metrics, so the `bytes_sent` it reports covers
every message a consumer received; partitions nobody reads any more also stop
being produced. `worker/impl_coordinator_channel.rs`
(`a_finished_query_stops_sending_before_its_task_reports_metrics`) reads one
message of an endless partition, ends the query and compares what the consumer
then receives with the bytes the task reported sent; it fails without this
change. No wire fields, plan codecs, dependencies or defaults change.
