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

No task wire fields, plan codecs, dependency versions or default connection
budget change. Reservations cover encoded messages in receive queues, ending
when a message is decoded or discarded. They do not account for decoded Arrow
arrays, HTTP/2 buffers or total process RSS. A connection budget remains a soft
flow-control threshold; the task memory pool supplies the admission limit.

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

These regressions are functional validation, not a throughput or separate-node
benchmark. Use a compatible upstream release only after verifying that it
includes the required fixes and preserves the resolved dependency graph.
