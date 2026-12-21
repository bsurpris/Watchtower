# Phase 1 plan: telemetry agent and ingest

## Decisions that differ from the spec

- **Module path** is `watchtower`, the repo's real path, not `example.com/telemetry`.
- **Generated code** is checked in next to the `.proto` (`proto/telemetry/v1/`), like the
  existing protos, instead of a separate `gen/` tree. `make proto` stays one command.
- **Old stubs are replaced.** `cmd/agent`, `cmd/ingest` and `cmd/loadgen` were health-check
  skeletons. New ports: ingest gRPC `:9100`, agent HTTP `127.0.0.1:9101`, ingest HTTP `:9102`.
  The compose file is updated. In Phase 1 ingest no longer talks to Kafka.
- **buf lint:** the spec's `service Ingest` breaks the `SERVICE_SUFFIX` rule. That one rule is
  ignored for this file so the wire name stays `/telemetry.v1.Ingest/Write`.
- **Extra small packages**, each there so something can be tested or shared:
  `internal/clock` (injected time), `internal/ratelog` (rate-limited logging),
  `internal/grpczstd` (the shared zstd compressor), `internal/testutil` (`Eventually`, metric
  sums, goleak options), `internal/loadgen` (shared by `cmd/loadgen` and the tests),
  `internal/agent` (wiring, so tests can run an in-process agent), `internal/agent/item`
  and `internal/agent/metrics`, `internal/integration` (the integration tests).
- `internal/ratelimit` from the earlier skeleton is untouched and unused by Phase 1.

## Key interfaces

- `queue.Queue`: `Push` (never blocks, drops oldest), `Pop(ctx)`, `Close`, `Drain`.
  A disk spill (M6) slots in behind this.
- `sink.Sink`: `Produce(ctx, tenant, req) error`, nil only once durably accepted.
- `collect.Collector`: `Collect(ctx) ([]item.Point, error)`.
- `clock.Clock`: `Now`, `After`, `NewTicker`; `clock.Fake` for tests.
- `sender.Classify(err) Decision`: the one table-driven retry decision.

## Build order

M1 proto and skeleton, M2 ingest, M3 agent pipeline, M4 inputs, M5 shutdown, integration
tests, loadgen, demo, README, M6 spill only if everything else is done.

## Assumptions and spec gaps

1. "Accepted" means an item reached the batcher's input channel. Not counted anywhere, and
   listed in the README: UDP packets lost in the kernel buffer, log lines written while the
   agent is down, and anything in memory when the process is killed or gets a second signal.
2. Server order is request checks, rate limit, dedup, per-item validation, produce. A
   duplicate still costs tokens. Tokens are refunded if the sink fails, so a tenant is not
   charged for our outage.
3. The sender's in-flight batch is outside the queue. It is retried until it succeeds, is
   dropped for a counted reason, or shutdown cancels it (counted as `shutdown`).
4. StatsD names and tag keys are rewritten to the Prometheus character set (`.` becomes `_`),
   and bare tags get the value `true`. Otherwise ingest would reject them. Gauges are
   emitted only when updated in the interval but remember their last value for `+N`/`-N`.
   A cap on distinct StatsD series protects memory; anything over it is counted.
5. Invalid UTF-8 in log lines is replaced by the agent, because protobuf refuses to encode
   it and one bad line would otherwise fail the whole batch.
6. Burst must be at least `max_items_per_request`, so a visible throttling demo or test
   needs a small `max_items_per_request` as well as a small burst.
7. `tenants.yaml` is a map from key SHA-256 to `{id, samples_per_sec, burst}`.
8. The spec gives no ingest gRPC port or the `--disk-exclude-fstypes` flag; both are added.
