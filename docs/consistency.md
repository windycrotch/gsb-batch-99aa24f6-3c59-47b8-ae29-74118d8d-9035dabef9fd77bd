# Crash-consistent user-key window join

This document describes the reliability rework of the two-topic Kafka
(user-key, time-window) join and how the three things the operations team
asked for are now kept in one lifecycle:

1. **consumer offset commit**
2. **join-state persistence**
3. **downstream publication**

The offline acceptance harness (`cmd/acceptance`, `scripts/verify.sh` and the
`pkg/join` tests) proves every guarantee **without a Kafka cluster**. The
production Kafka adapters live in `pkg/kafka` and `pkg/transport/kafka`.

## Symptoms and root causes in the original code

| Reported symptom | Root cause |
|---|---|
| After restart, some already-connected user pairs never emit again | Offset recovery read the *old Badger offset key* on rebalance, while join rows/edges were persisted through fire-and-forget goroutines with mismatched key formats (`edge:<binary>` vs `edge:<eid>:<L|R>:<hex>`); the offset persister wrote every 10 s independently of state durability. The DuckDB file was deleted on every start, so the SQL re-join had no history. |
| Same partition occasionally emits duplicates | The in-memory dedup only kept the highest offset per `topic:partition` and was empty after restart; the buffer de-duplicated by `dedupe:<topic>-<part>-<offset>` but its map was reset on every flush; `ProcessBufferToDuckDB` re-ran the full `SELECT … JOIN` over accumulated DuckDB rows on every flush, re-publishing every historical match. |
| Last batch lost on shutdown; health still alive | `main` had no signal handling and blocked on `select{}`; consumers read with `ReadMessage(-1)` and could not be interrupted; the buffer flush loop ran forever; producer/state/DuckDB were never closed; there was no HTTP health endpoint (the Docker `HEALTHCHECK` only ran `pgrep engine`). |

## New architecture

```
Kafka topics                pkg/join (transport-independent core)             downstream
user_events  ──┐
               ├─► kafkatransport.Source ─► join.Runner ─► Runtime ─► Joiner ─► Result ─► join.Sink ─► kafkatransport.Sink ─► user_enriched
user_profiles ─┘        (per topic)          │  ProcessBatch
                                             ├─ Joiner.Apply  (sharded, lock-free-ish hot path)
                                             ├─ WAL commit frame (fsync): checkpoints + entries + outputs
                                             ├─ Sink.Publish (idempotent by Result.ID)
                                             └─ WAL ack frame
                                             │
                                             └─ on restart: WAL replay rebuilds Joiner + checkpoints + pending outbox
```

### The commit protocol (per ordered batch)

`Runtime.ProcessBatch` is the single consistency boundary:

1. Events are applied to the sharded `Joiner` in order. Each input coordinate
   `(topic, partition, offset)` is accepted **at most once** via an exact
   coordinate set (rebuilt from the WAL on recovery). Duplicate delivery of the
   same coordinate is a no-op and cannot create a second result.
2. One **commit frame** is appended to a framed, CRC-checked write-ahead log
   and `fsync`'d. The frame atomically records:
   - the per-`topic/partition` **last durable offset** (the checkpoint used to
     seek the consumer on rebalance),
   - the join entries inserted (side, join key, coordinate, event time,
     payload),
   - the produced results in pending-delivery state.
3. Results are published through the `Sink`. Each result has a deterministic
   id

   ```
   rj:<clauseID>:<leftTopic>/<leftPart>/<leftOffset>::<rightTopic>/<rightPart>/<rightOffset>
   ```

   so replay and duplicate delivery converge on the same identity. The bundled
   `MemorySink` de-duplicates by id and counts attempts; the Kafka sink writes
   the merged record keyed by the pipeline `output.key` (`user_id`).
4. An **ack frame** records the delivered result ids. The source offset is
   committed to Kafka / the local broker only after `ProcessBatch` returns
   nil (the Runner calls `Source.Commit`).

On restart the WAL is replayed: join state and checkpoints are rebuilt and
every output without an ack is re-published (`Runtime.FlushPending`). A torn
final frame from `SIGKILL` is detected by length/CRC and ignored; its batch is
simply reprocessed from the checkpoint. Because state, checkpoint and output
ledger are in the same durable frame, there is no window where the offset is
ahead of the join state.

This gives **at-least-once delivery with deterministic, idempotent result
identity**; together with exact-coordinate input dedup it satisfies the
acceptance requirement that duplicate input delivery never produces duplicate
outputs and that no committed join key is permanently lost.

### Time window

The sample pipeline uses `window: 2h`; matching requires
`|event_time(left) - event_time(right)| <= window`. A zero window disables
filtering; a zero timestamp on either side does not exclude the pair. The
emission rule (`require: [user_id, plan]`) is evaluated on the merged pair.

## Shutdown and health contract

`cmd/engine/main.go` installs handlers for `SIGINT`/`SIGTERM` and runs the
ordered sequence:

1. **Immediately** set the process health state to draining — the HTTP
   `/healthz` and `/readyz` endpoints return `503` (the readiness/liveness
   probe used by orchestrators flips within milliseconds).
2. Cancel the root context so source reads stop (Kafka polls use a 100 ms
   timeout) and Runner loops exit after their in-flight batch.
3. `Runner.Drain` waits for the run loop, flushes the pending outbox with a
   bounded timeout and closes the consumer.
4. Close the runtime, the Kafka producer (flushes), the Badger state and the
   DuckDB handle; close the HTTP server.
5. A 5-second watchdog calls `os.Exit(1)` if teardown ever exceeds the
   budget; the normal path logs `signal->exit` duration and exits well under
   it (the lifecycle test measures ~0.5 ms for the in-process sequence).

Health endpoint: `HEALTH_ADDR` (default `:8080`), paths `/healthz` and
`/readyz`. `200 {"status":"healthy"}` while running; `503` while starting or
draining.

Recovery latency is asserted by
`TestRestartReproducesResultsForPersistedKeysWithin30s`: reopening the WAL and
processing one new event for a key whose profile was persisted before the
"kill" reproduces the result in ~0.1–0.26 s locally (budget 30 s).

## Running the acceptance checks (no Kafka)

```bash
# Full offline verification: build, vet, race tests, short suite,
# scripted self-test and the 50k benchmark.
bash scripts/verify.sh

# Individual pieces:
go test -race -count=1 ./pkg/join/...
go test -count=1 ./...                       # includes state/engine full suites
go run ./cmd/acceptance selftest             # 5 scenario checks, exit code
go run ./cmd/acceptance bench                # 50k events, P95/P99 + memory ratio
go run ./cmd/acceptance lifecycle            # health server + signal-style stop
```

`cmd/acceptance selftest` covers:

- two-topic join in both arrival orders with deterministic ids;
- duplicate coordinate delivery → zero extra outputs;
- **hard-kill restart**: half of each topic processed, Runtime dropped
  without `Close`, reopened on the same WAL directory with a shared
  downstream sink, committed coordinates re-delivered, tails processed →
  every expected pair appears exactly once with exactly one publish attempt
  per result (804/804 in the scripted 400-user dataset);
- a persisted key re-emitting after recovery inside 30 s;
- the drain/health sequence under a 500-output load (503 immediate, stop < 5 s).

`cmd/acceptance bench` generates the required shape — one partition, 50,000
`user_events`, 10,000 users × 5 events, ~50% of users with a profile
(≈25k matches) — and writes `artifacts/acceptance-bench.json`.

Measured on the evaluation Windows host (Go 1.27, MinGW GCC, QPC sampling for
the per-event clock because this machine's Go `time.Since` quantization in
tight loops was observed to stall; raw `QueryPerformanceCounter` is smooth):

| Metric | Budget | Measured |
|---|---|---|
| Event processing P95 | ≤ 2 ms | ≈ 0.005 ms (5 µs) |
| Event processing P99 | ≤ 5 ms | ≈ 0.010 ms (10 µs) |
| Max per-event Apply | — | ≈ 0.17–1.1 ms (scheduler/GC tail) |
| Heap delta vs faithful naive baseline | ≤ +20 % | ratio ≈ 1.08 |
| Full protocol throughput (WAL fsync + sink + ack, batches of 256) | — | ≈ 40k events/s |

The hot path is the sharded `Joiner.Apply` (no disk/network/logging per
event); durability is batched by `Runtime.ProcessBatch` and the WAL fsync is
amortized across the batch.

## Running against real Kafka

```bash
# configs/local.yaml points at localhost:9092 / JSON; override as needed:
CONFIG_PATH=configs/local.yaml HEALTH_ADDR=:8080 go run ./cmd/engine
```

- Each input topic gets its own consumer with group
  `<pipeline>-<topic>` and the WAL checkpoint resolver is installed on the
  consumer, so partition assignment seeks to `last durable offset + 1` (the
  legacy Badger offset lookup remains as a fallback).
- The producer uses `RequiredAcks=all` and the context-aware batch publish;
  shutdown bounds publish time with the 5 s budget and the outbox retries any
  unacknowledged result after restart.
- Avro/Schema Registry and the DuckDB schema bootstrap paths are unchanged
  (`kafka.useAvro: true`).

## Windows build note

`github.com/confluentinc/confluent-kafka-go v1.9.3-RC3` vendors a prebuilt
`librdkafka_windows.a` that references the MSVCRT-style import slots
`__imp__vsnprintf` / `__imp__vsnprintf_s`. A UCRT-based MinGW toolchain
(WinLibs UCRT) otherwise fails at link time. `pkg/kafka/crt_compat_windows.go`
provides those two slots as local forwarding symbols (build-tagged
`windows && cgo`), so plain `go build ./...` and `go test ./...` work on this
host without a global `CGO_LDFLAGS="-lmsvcrt-os"` (which would interpose
CRT allocation symbols and corrupt DuckDB-linked test binaries).
