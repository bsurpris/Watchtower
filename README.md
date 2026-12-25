# Watchtower

A basic observability platform. One Go module, one binary per service.

Phase 1 (the telemetry agent, the ingestion service and a load generator) is described
in [Phase 1: agent and ingest](#phase-1-agent-and-ingest). Phase 2 has begun with the
[Kafka pipeline](#phase-2a-the-kafka-pipeline) from ingest through `worker` to `storaged`, and
the [metric storage engine](#phase-2b-metric-storage) in it. Logs are not stored yet, and
`query` and `alerter` are still skeletons.

## Layout

| Path | Contents |
| --- | --- |
| `cmd/` | `agent`, `ingest`, `loadgen`, `worker`, `storaged`, and the skeletons `query`, `alerter` |
| `proto/` | `.proto` files and the Go code generated from them |
| `internal/agent/` | The agent: `collect`, `statsd`, `logtail`, `batcher`, `queue`, `sender`, plus `item`, `metrics` and the wiring in `agent.go` |
| `internal/ingest/` | Ingest: `auth`, `ratelimit`, `validate`, `dedup`, `sink`, `server` |
| `internal/worker/` | Kafka consumer that writes to `storaged` |
| `internal/storaged/` | The gRPC service around the storage engine |
| `internal/integration/` | End-to-end tests: a real ingest and real agents on loopback, and the whole pipeline with an in-process Kafka and a real `storaged` process |
| `internal/` | also `backoff`, `clock`, `ratelog`, `grpczstd`, `loadgen`, `testutil`, and from the first skeleton `ratelimit`, `kafka`, `querylang`, `cache`, `alerts`, `service` |
| `pkg/tsdb/` | Metric storage engine: a pure library with no networking |
| `configs/` | `tenants.yaml` for ingest |
| `scripts/` | `demo.sh` |
| `deploy/` | `Dockerfile`, `compose/`, `k8s/` |
| `bench/` | Benchmarks |

## Requirements

Go 1.26+ and Docker with Compose. `buf` and `protoc-gen-go` run through Go at
pinned versions, so there is nothing else to install.

## Commands

```sh
make build        # binaries in bin/
make test         # vet and tests with the race detector
make test-repeat  # the same, three times over (-count=3): the flakiness check
make lint         # gofmt, vet and buf lint
make demo         # ingest, two agents, load and three kinds of trouble (about 70 s)
make proto        # regenerate protobuf code
make proto-lint
make up           # build and start the stack
make logs
make down         # stop; data volumes are kept
```

## Ports

All bound to `127.0.0.1` on the host. `/metrics` is served by every service.

| Service | Port |
| --- | --- |
| agent | 9101 HTTP (`/metrics`, `/healthz`, `POST /v1/statsd`), 8125 UDP (StatsD) |
| ingest | 9100 gRPC, 9102 HTTP (`/metrics`, and with `--dev` and the memory sink `/debug/sink`) |
| worker | 8083 |
| storaged | 8084, plus 9084 for the gRPC API |
| query | 8085 |
| alerter | 8086 |
| Redpanda (Kafka API) | 19092 |
| TimescaleDB | 5432 (override with `POSTGRES_PORT`) |

`make demo` uses 19100 to 19135 instead, so it can run beside `make up`.

# Phase 1: agent and ingest

```
 host metrics ─┐
 StatsD (UDP,  ├─> input ─> batcher ─> queue ─> sender ──gRPC Write──> ingest ─> sink
 HTTP POST)    │   channel  (seals    (bounded,  (retry,              (auth, rate limit,
 log files ────┘            batches)   drop-oldest) backoff)           validate, dedup)
```

One invariant ties it together:

> Every sample or log line the agent accepts is either delivered to the sink or counted in
> a `dropped` metric with a reason. Nothing is lost silently.

"Accepts" has a precise meaning, given under [Delivery semantics](#delivery-semantics).

## Quick start

```sh
make build

# 1. Start ingest with the demo tenants. --dev adds gRPC reflection and /debug/sink.
bin/ingest --dev --tenants=configs/tenants.yaml

# 2. In another terminal: an agent for the "acme" tenant (the demo key is public).
echo -n acme-demo-key > /tmp/acme.key
bin/agent --api-key-file=/tmp/acme.key --tenant-id=acme --static-labels=env=dev

# 3. Send some StatsD, tail a file, or just watch the host metrics.
echo 'checkout.orders:1|c|#region:eu' | nc -u -w1 127.0.0.1 8125
curl -s localhost:9101/metrics | grep '^agent_'
curl -s localhost:9102/metrics | grep '^ingest_'
```

Started like this, ingest holds batches in memory and loses them when it exits; with
`--sink=kafka` it writes them to Kafka (see [Phase 2a](#phase-2a-the-kafka-pipeline)). See
what it has accepted with `curl localhost:9102/metrics | grep accepted`. To make a key for
`tenants.yaml`:

```sh
echo -n 'my-secret-key' | bin/ingest hash-key
```

Stop either binary with SIGINT or SIGTERM. The agent then flushes what it holds, tries to
deliver it for up to `--shutdown-timeout`, and exits 0. A second signal exits at once
(status 1) and whatever was in memory is lost.

## What the agent collects

| Input | What it produces |
| --- | --- |
| Host collector (every `--host-interval`) | `host_cpu_utilization_ratio{cpu}`, `host_memory_{total,available,used}_bytes`, `host_memory_used_ratio`, `host_disk_{used,free}_bytes{mountpoint}`, `host_disk_used_ratio{mountpoint}`. The first CPU reading is discarded (it has no previous sample). Pseudo filesystems (`tmpfs`, `proc`, `overlay`, and more) are skipped. |
| StatsD, UDP and `POST /v1/statsd` | Counters (`c`, scaled by sample rate `@r`), gauges (`g`, including `+N`/`-N`), timers and histograms (`ms`, `h`, emitted as `_count`, `_sum`, `_min`, `_max`). Aggregated over `--statsd-flush-interval`. DogStatsD tags `#k:v` become labels. A packet may hold many lines. |
| Log files (`--log-files`) | One `LogLine` per line, labelled `source=<path>`. Follows rotation by rename and by copytruncate. |

Every item carries `host=<hostname>` and the `--static-labels`. A static `host` label
replaces the hostname. StatsD names and tag keys are rewritten to the Prometheus character
set (`.` becomes `_`), and a bare tag gets the value `true`.

`POST /v1/statsd` answers 204 (accepted, or an empty body), 400 (nothing parsed), 405,
413 (over 1 MiB) or 503 (shutting down). It is unauthenticated; the default bind address
is loopback for that reason.

## Agent configuration

Every flag has an `AGENT_*` environment variable: the flag name in capitals with `-`
as `_` (`--ingest-addr` is `AGENT_INGEST_ADDR`). A flag on the command line beats the
environment, which beats the default. List flags (`--log-files`) take a comma-separated
value or repeat.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--ingest-addr` | `localhost:9100` | Ingest gRPC address |
| `--api-key-file` | | File holding the API key. Or set `AGENT_API_KEY`. The file wins if both are set. The key is never logged |
| `--tenant-id` | | Advisory `tenant_id` sent with each batch. Ingest takes the tenant from the key, and a mismatch is `PermissionDenied` |
| `--static-labels` | | `k=v,k2=v2` added to everything. Names must match `[a-zA-Z_][a-zA-Z0-9_]*`, values must be non-empty |
| `--host-interval` | `10s` | Host metrics interval |
| `--disk-exclude-fstypes` | pseudo filesystems | Filesystem types to skip (replaces the default list) |
| `--statsd-udp-addr` | `127.0.0.1:8125` | StatsD UDP listener; empty disables it |
| `--statsd-flush-interval` | `10s` | StatsD aggregation interval |
| `--statsd-max-series` | `10000` | Distinct StatsD series held at once. Over the cap, new series are dropped and counted |
| `--http-addr` | `127.0.0.1:9101` | `/metrics`, `/healthz` and `POST /v1/statsd` |
| `--log-files` | | Files to tail |
| `--log-max-line-bytes` | `65536` | Longer lines are cut, labelled `truncated="true"`. Keep it at or below ingest's 64 KiB limit |
| `--log-poll` | `false` | Poll for changes instead of using file-system events |
| `--batch-max-items` | `5000` | Seal a batch at this many samples plus log lines |
| `--batch-max-bytes` | `1048576` | Seal a batch at about this many encoded bytes |
| `--batch-flush-interval` | `1s` | Seal a non-empty batch at least this often |
| `--compression` | `zstd` | `gzip`, `zstd` or `none` |
| `--send-timeout` | `5s` | Timeout of one send attempt (not of the whole retry loop) |
| `--send-workers` | `1` | Concurrent senders. Keep it at 1: with more, batches can arrive out of order (see [Delivery semantics](#delivery-semantics)) |
| `--backoff-base` | `100ms` | First retry delay ceiling. Delays are random in `[0, min(cap, base*2^attempt))` |
| `--backoff-cap` | `30s` | Longest retry delay. Also the cap of the gRPC channel's own reconnect backoff |
| `--queue-max-batches` | `256` | Queue bound, in batches. When full, the oldest batch is dropped |
| `--queue-max-bytes` | `67108864` | Queue bound, in bytes |
| `--spill-dir` | | Directory for the disk spill, see [Disk spill](#disk-spill). Empty disables it |
| `--spill-max-bytes` | `1073741824` | Size cap of the spill directory. To stay under it the oldest spilled batches are dropped and counted |
| `--shutdown-timeout` | `10s` | How long to keep sending after a stop signal |
| `--tls-ca` / `--insecure` | `--insecure=true` | A hook: `--tls-ca` or `--insecure=false` turns on TLS in the client. Ingest has no TLS in Phase 1 |
| `--log-level` | `info` | `debug`, `info`, `warn` or `error` |

Logs are JSON (`log/slog`). Log lines that could repeat once per batch (retries, drops,
collector failures) are rate-limited, and the counters carry the exact numbers.

## Ingest configuration

| Flag | Default | Meaning |
| --- | --- | --- |
| `--grpc-addr` | `:9100` | gRPC listen address |
| `--http-addr` | `:9102` | `/metrics`, and with `--dev` `/debug/sink` |
| `--tenants` | `configs/tenants.yaml` | Tenants file, see below |
| `--dev` | `false` | gRPC reflection, and `/debug/sink` fault injection with the memory sink |
| `--sink` | `memory` | Where accepted batches go: `memory` (lost on exit) or `kafka` |
| `--kafka-brokers` | `localhost:19092` | Comma-separated, with `--sink=kafka` |
| `--kafka-partitions` | `12` | Partitions of the `metrics` and `logs` topics, if ingest has to create them |
| `--log-level` | `info` | |
| `--max-recv-msg-size` | `8388608` | Largest request, in bytes after decompression |
| `--max-series-per-request` | `5000` | |
| `--max-items-per-request` | `10000` | Samples plus log lines. Every tenant's `burst` must be at least this |
| `--max-past` / `--max-future` | `1h` / `10m` | Accepted timestamp window, relative to now |
| `--dedup-ttl` / `--dedup-cap` | `10m` / `100000` | How long, and how many, `batch_id`s are remembered |
| `--rate-idle-ttl` / `--rate-evict-every` | `10m` / `1m` | An idle tenant's rate-limit bucket is dropped after this long |
| `--keepalive-min` | `20s` | Shortest client keepalive ping interval ingest tolerates |
| `--shutdown-timeout` | `15s` | How long in-flight requests may take on shutdown |

`ingest hash-key [KEY]` prints the SHA-256 hex of a key (from the argument, or stdin).

### tenants.yaml

```yaml
tenants:
  <sha256 hex of the API key>:
    id: acme               # the tenant's name; unique
    samples_per_sec: 100000 # sustained rate, in items (samples plus log lines)
    burst: 200000          # bucket size; at least --max-items-per-request
```

The file holds only hashes. The demo keys in `configs/tenants.yaml` (`acme-demo-key`,
`tiny-demo-key`) are public and for local use.

### `/debug/sink` (with `--dev`, memory sink only)

`POST /debug/sink?down=true|false&latency=200ms&error_rate=0.1` makes the in-memory sink
fail, slow down or fail at random, so you can watch the agent recover. Only the parameters
present change. It is POST-only because a GET that changes state is too easy to trigger by
accident.

## The protocol

One RPC, `telemetry.v1.Ingest/Write` ([proto](proto/telemetry/v1/ingest.proto)). A request
holds a `batch_id` (a UUIDv7 made once when the batch is sealed, and reused on every
retry), series of samples, and log lines. The API key goes in `authorization: Bearer <key>`
metadata. gzip and zstd request compression are both understood.

What ingest does with a request, in this order:

1. **Auth.** Unknown or missing key: `Unauthenticated`. A `tenant_id` that does not match
   the key's tenant: `PermissionDenied`.
2. **Request limits.** Too many series or items, a bad `batch_id`: `InvalidArgument`.
3. **Rate limit**, per tenant, in items. A request bigger than the tenant's burst:
   `InvalidArgument`. Over the rate: `ResourceExhausted` with `RetryInfo` saying when to
   come back. One tenant's limit never affects another.
4. **Dedup.** A `batch_id` seen in the last `--dedup-ttl`: success with `duplicate=true`,
   nothing produced.
5. **Per-item validation.** Invalid items are dropped and counted, the rest go on. The
   response has `rejected_samples` and `rejected_logs`. Reasons: `missing_name`,
   `bad_name`, `too_many_labels`, `bad_label_name`, `label_name_too_long`,
   `empty_label_value`, `label_value_too_long`, `invalid_utf8`, `line_too_long`,
   `timestamp_too_old`, `timestamp_too_new`.
6. **Produce** to the sink. Only after the sink confirms does ingest answer OK. If the sink
   fails the answer is `Unavailable` (or `DeadlineExceeded`), and the tenant's rate-limit
   tokens are refunded, so an outage on our side is not charged to the tenant.

How the agent reacts to each answer:

| gRPC code | Agent action |
| --- | --- |
| OK | Delivered. Items ingest rejected are counted in `agent_rejected_items_total` |
| `Unavailable`, `DeadlineExceeded` | Retry with backoff. No retry limit: the head batch is retried while the queue fills and drops the oldest |
| `ResourceExhausted` with `RetryInfo` | Retry after `max(backoff, retry_delay)` |
| `ResourceExhausted` without `RetryInfo` | Drop, `reason="too_large"` (gRPC uses this code for its own size errors; retrying would loop) |
| `InvalidArgument` | Drop, `reason="invalid"` |
| `Unauthenticated`, `PermissionDenied` | Drop, `reason="auth"`, logged at error level |
| anything else | Drop, `reason=<lowercase code>` |

## Metrics

Agent (`:9101/metrics`):

| Metric | Labels |
| --- | --- |
| `agent_items_collected_total` | `kind`, `source` (`host`, `statsd`, `logtail`) |
| `agent_batches_sent_total` | |
| `agent_sent_items_total` | `kind`. Items in acknowledged batches, including any ingest rejected |
| `agent_send_attempts_total` | `code` |
| `agent_send_duration_seconds` | histogram |
| `agent_retries_total` | `code` |
| `agent_queue_batches`, `agent_queue_bytes` | gauges, memory queue only |
| `agent_spill_batches`, `agent_spill_bytes` | gauges, what is on disk |
| `agent_spilled_batches_total` | `reason`: `overflow`, `shutdown` |
| `agent_replayed_batches_total` | |
| `agent_dropped_batches_total` | `reason`: `queue_full`, `shutdown`, `spill_full`, `spill_corrupt`, `too_large`, `invalid`, `auth`, ... |
| `agent_dropped_items_total` | `kind`, `reason` |
| `agent_rejected_items_total` | `kind` |
| `agent_statsd_parse_errors_total` | |
| `agent_statsd_dropped_total` | `reason` (`cardinality`) |
| `agent_log_lines_read_total` | `source` |
| `agent_log_lines_truncated_total` | `source` |

Ingest (`:9102/metrics`): `ingest_requests_total{tenant,code}`, `ingest_request_duration_seconds`,
`ingest_request_bytes`, `ingest_accepted_items_total{tenant,kind}`,
`ingest_rejected_items_total{tenant,kind,reason}`, `ingest_throttled_requests_total{tenant}`,
`ingest_throttled_items_total{tenant}`, `ingest_dedup_hits_total{tenant}`,
`ingest_produce_duration_seconds`, `ingest_produce_errors_total`. Both binaries also export
the Go runtime and process metrics. Ingest serves the standard gRPC health service; the
agent serves `/healthz` (503 while shutting down).

## Disk spill

With `--spill-dir`, the queue has a disk behind it, so an outage longer than the memory
queue does not mean losing data:

* **Overflow.** When the memory queue is full, the batch it would drop goes to disk
  instead (`agent_spilled_batches_total{reason="overflow"}`).
* **Shutdown.** Batches still unsent when `--shutdown-timeout` runs out, including the one
  that was in flight, are written to disk instead of being counted as `shutdown` drops.
* **Replay.** Batches leave oldest first: everything on disk before anything in memory, on
  startup and after an outage alike, so new data waits behind the backlog. After a shutdown
  signal the sender carries on in that order until `--shutdown-timeout`, and what is left
  stays on disk for the next run.
* **Format.** One file per batch, named `<age>.batch` (when the batch was queued, in
  nanoseconds, always higher than any before it): a 24-byte header (magic, the
  sample and log counts, the payload length and two CRC-32C checksums) followed by the
  `WriteRequest` as protobuf. Files are written under a `.tmp` name, synced, and renamed,
  with mode 0600 in a 0700 directory. The `batch_id` is preserved, so ingest's dedup still
  applies to a replayed batch.
* **Size cap.** `--spill-max-bytes` bounds the directory. To stay under it the oldest files
  are deleted and counted (`reason="spill_full"`), the same policy as the memory queue. A
  file that fails its checks is counted as `spill_corrupt`, with its item counts when its
  header is intact.

Writing a batch to disk happens on the batcher's goroutine (a few milliseconds with the
sync), so an overflow briefly slows collection down instead of dropping data. The sender
waits for that write too, so that no newer batch slips ahead of the one being written.

## Delivery semantics

**At-least-once from agent to ingest, with a best-effort dedup in between.** A batch is
retried until ingest says OK, so a lost response means the batch is sent again, under the
same `batch_id`. Ingest remembers recent ids and answers `duplicate=true` without producing
again. That memory is per ingest process and bounded, so a restart of ingest, a retry after
more than `--dedup-ttl`, or a produce that was only partly acknowledged, can produce data
twice. The consumer must tolerate that.

**Order.** With `--send-workers 1` (the default) an agent sends its batches oldest first,
one at a time, so each series arrives in time order. Storage that drops samples no newer
than what it has, as `storaged` does, relies on this. A retry can repeat an earlier batch,
which is a duplicate and not new data. With more send workers the order is lost, and there
is none between two agents writing the same series.

**The accounting.** An item is *accepted* the moment an input puts it into the agent's
input channel, and `agent_items_collected_total` counts it then. From there it has exactly
one outcome:

* delivered: ingest answered OK for its batch (`agent_sent_items_total`; if ingest then
  rejected it as invalid, also `agent_rejected_items_total`), or
* dropped, counted in `agent_dropped_items_total{reason}`:
  * `queue_full`: the queue hit `--queue-max-batches` or `--queue-max-bytes`. The *oldest*
    batch goes first, because for monitoring data fresh matters more than old. (With a
    spill directory it goes to disk instead, and is not dropped.)
  * `shutdown`: still unsent when `--shutdown-timeout` ran out, or an input was holding it
    as the agent stopped. (With a spill directory, batches go to disk instead.)
  * `spill_full`, `spill_corrupt`: see [Disk spill](#disk-spill).
  * `too_large`, `invalid`, `auth`, or a gRPC code: ingest refused the batch for good.

Items waiting on disk are neither delivered nor dropped yet: they are counted when they
are replayed and sent, which may be by the next run of the agent.

The integration tests check this exactly: *delivered + dropped == produced*, from the
agent's metrics and the sink's own count of distinct batches. At any moment a few items
are also "in flight" (in the batcher, the queue, or an unanswered call), which is why the
equation holds once the agent is idle or stopped.

**Where data can still be lost, and how you would know:**

| Where | Counted? |
| --- | --- |
| StatsD UDP datagrams the kernel drops when the socket buffer is full, or that never arrive | No. UDP gives no signal. The agent asks for a 4 MiB receive buffer |
| StatsD lines that do not parse | Yes, `agent_statsd_parse_errors_total` |
| New StatsD series over `--statsd-max-series` | Yes, `agent_statsd_dropped_total{reason="cardinality"}` |
| Log lines written while the agent is down, or in a file that is rotated away before the agent reads it | No. The tailer starts at the end of an existing file and offsets are not saved |
| Everything in memory when the process is killed (SIGKILL, crash, OOM, or a second signal). Also a batch that was being sent when that happened, even if it was read back from the spill | No. The spill only takes what the agent hands over while it can still run |
| A batch ingest accepted but whose answer was lost, if the agent stops before the retry | Counted as dropped (`shutdown`) although the sink has it. The sink holds *at least* what the agent counts as delivered |
| Items ingest rejects as invalid | Yes, `agent_rejected_items_total` and `ingest_rejected_items_total` |

**Shutdown, in order.** On the first SIGINT or SIGTERM: stop the collectors, the StatsD
listener (with one last flush) and the log tailer; seal the partial batch; let the sender
drain the queue until `--shutdown-timeout`; count whatever is left as `reason="shutdown"`
and log the total; stop the HTTP server (so `/metrics` can be read to the end); exit 0.
Ingest does the mirror image: health goes `NOT_SERVING`, in-flight requests finish their
produce, and the rest are cut off after `--shutdown-timeout`.

## Limitations

* **The spill is not a write-ahead log.** Batches reach the disk only when memory overflows
  or at a graceful shutdown. A crash still loses what was in memory. A spilled batch is
  deleted from disk when it is taken to be sent, not when it is acknowledged.
* **A backlog delays new data.** Batches leave oldest first, so after an outage the newest
  metrics arrive last, and while the agent produces faster than it can send, every batch
  goes through the disk.
* **Log offsets are not persisted.** A restarted agent reads each file from its current
  end. Lines written in between are not collected.
* **The tailer buffers a whole line in memory** before it can be cut (a property of
  `nxadm/tail`), so one multi-gigabyte line without a newline costs that much memory.
* **Rate-limit state is in memory.** Evicting an idle tenant's bucket (or restarting
  ingest) resets it to full, which gives that tenant one fresh burst.
* **Dedup is best-effort and single-instance.** See Delivery semantics.
* **StatsD over UDP** can lose data silently. Use `POST /v1/statsd` where that matters:
  it answers 503 rather than dropping.
* **One ingest address, no TLS.** `--tls-ca` and `--insecure=false` are hooks. Ingest
  serves plaintext gRPC, and `/v1/statsd` and `/metrics` are unauthenticated.
* **The default sink is in memory.** With `--sink=memory` a restart of ingest loses what
  it held. Use `--sink=kafka` to keep it.
* **Old backlog is refused.** Ingest rejects samples older than `--max-past` (1h), so after
  an outage longer than that, the oldest of an agent's backlog is counted as
  `timestamp_too_old` and not stored. Raise the flag to take it.
* **Metrics for a tenant label** on ingest are unbounded in the tenant count.

## Demo

```sh
make demo
```

Starts ingest and two agents (one for `acme`, one for the low-limit tenant `tiny`), drives
StatsD load at both with `loadgen`, and prints each agent's and ingest's counters every
three seconds while it: shows `tiny` being throttled and `acme` not; kills ingest and
restarts it; flips the sink to down and back; and stops both agents, showing what each
could not send. About 70 seconds. Logs are in `bin/demo/`.

`loadgen` has two modes: `--mode=statsd` sends UDP packets to an agent, and `--mode=direct`
acts as an agent itself and calls `Write` with a given key, rate and batch size:

```sh
bin/loadgen --mode=direct --ingest-addr=localhost:9100 --api-key-file=/tmp/tiny.key \
  --rate=2000 --batch-size=100 --duration=30s
```

`docker compose --profile load up` runs it against the compose agent.

## Tests

```sh
make test-repeat     # go vet, then go test -race -count=3 ./...
```

Unit tests cover each package. `internal/integration` runs a real ingest server on a
loopback port with real agents against it:

1. happy path: every batch arrives exactly once
2. ingest killed mid-stream and restarted on the same address: retries back off with
   growing gaps, and everything produced during the outage is delivered
3. an outage longer than the queue: drops are counted, and delivered + dropped == produced
   (and with `--spill-dir`: nothing is dropped, the overflow is replayed, oldest first)
4. sink down and up: the agent never sees OK for a batch the sink does not hold
5. throttling isolation between two tenants
6. duplicate `batch_id`
7. shutdown flush, and what is left at the shutdown deadline (which a spill directory keeps
   for the next run, and the next run delivers)
8. gzip and zstd end to end, measured on the wire

Tests use `Eventually` rather than sleeps, injected clocks and random sources, and `goleak`.
The Kafka tests run against franz-go's in-process broker (`kfake`), so they need no Docker.

# The rest of the platform

## Configuration of the other services

| Variable | Used by | Default |
| --- | --- | --- |
| `HTTP_ADDR` | `worker`, `storaged`, `query`, `alerter` | its port from the table above |
| `KAFKA_BROKERS` | `worker` | `localhost:19092` |
| `KAFKA_TOPIC` | `worker` | `metrics` |
| `KAFKA_GROUP` | `worker` | `watchtower-worker` |
| `KAFKA_PARTITIONS` | `worker` | `12`, used only to create a missing topic |
| `STORAGED_ADDR` | `worker` | `localhost:9084` |
| `GRPC_ADDR` | `storaged` | `127.0.0.1:9084` |
| `DATA_DIR` | `storaged` | `data/storaged`; in compose `/var/lib/watchtower`, the `storaged-data` volume |
| `RETENTION_DAYS` | `storaged` | `15`; `0` keeps metrics for ever. Compose passes it on from the shell |

# Phase 2a: the Kafka pipeline

```
 ingest ──produce, acks=all──> Kafka ──consumer group──> worker ──gRPC Write──> storaged
 (--sink=kafka)          metrics, logs topics      (commit after the ack)
```

`make up` runs it all. To run the services outside compose, with only the broker in Docker:

```sh
docker compose -f deploy/compose/docker-compose.yml up -d redpanda
bin/storaged
bin/worker
bin/ingest --sink=kafka --tenants=configs/tenants.yaml
```

**Topics.** `metrics` and `logs`, 12 partitions each. Ingest and the worker create them if
they are missing. A topic that already has another partition count is left as it is, with
a warning.

**Records.** One record per series, holding a `metrics.v1.MetricBatch`: the authenticated
tenant, the metric name, the other labels sorted, and that series' samples in time order.
Log lines with one label set share a record, a `telemetry.v1.WriteRequest`. The batch's id
is in the `batch_id` header.

**Partition key.** A hash of the tenant and the series' labels. A series therefore stays on
one partition, where its samples keep their order, and one busy tenant is spread over all
of them. Changing the partition count moves series to other partitions, and samples still
waiting on the old one can then be overtaken.

**Ingest** answers OK only once every record of a batch is acknowledged by all in-sync
replicas. If Kafka cannot be reached the agent gets `Unavailable` or `DeadlineExceeded` and
retries. Records already sent to the broker may still be written later, so the retry can
duplicate them.

**Worker.** It reads a batch of records, writes them to `storaged` (one call per tenant for
each megabyte or so of a partition), and commits offsets only after `storaged` has
acknowledged. Auto-commit is off. A failed write is retried with backoff for as long as it
takes. When the group rebalances, what has been acknowledged is committed before the
partitions move; a worker that is in the middle of a poll, or stuck retrying against a
`storaged` that is down, stops at the next write and reads the rest again later. A worker
that dies without leaving the group keeps its partitions until the broker's session timeout
(45s) runs out, so after a crash their data waits that long.

**What that guarantees.** Delivery from Kafka to `storaged` is at least once: a crash or a
rebalance repeats records and does not skip them. Every worker writes a partition in offset
order, starting at or before the committed offset, so a sample behind the newest stored one
of its series has been stored already. That is what lets `storaged` drop it.

Metrics on `:8083/metrics`: `worker_batches_written_total`, `worker_samples_written_total`,
`worker_write_retries_total`, `worker_records_dropped_total{reason}` (`decode`, `rejected`),
`worker_rebalance_rewinds_total`, `worker_commit_errors_total`.

**Not there yet.**

* Nothing consumes `logs` (2c). Lines wait there for as long as the topic's retention keeps
  them.
* Kafka connections are plaintext and unauthenticated.
* The broker here is a single node, so "all in-sync replicas" is one copy.

# Phase 2b: metric storage

`storaged` keeps metrics on disk with the engine in `pkg/tsdb`: a write-ahead log, compressed
chunks in memory for the current two hours, and immutable segment files for everything older.

```
 Write ─> drop repeats ─> WAL, fsync ─> head: a chunk per series ──2 h window over──> segment
                              │                    │                                     │
                              └── then: OK         └──────────── Select merges ──────────┘
```

## What an acknowledgement means

When `Write` answers OK, every sample in it is on disk: written to the log and fsynced (on macOS
with `F_FULLFSYNC`). It survives `storaged` being killed and the machine losing power, as far as
the disk honours a flush. There is no setting to relax this, because the worker commits its
Kafka offsets on the strength of it. Writes that arrive during an fsync share the next one.

Some samples are not stored, and are counted in `storaged_samples_dropped_total`:

| `reason` | Meaning |
| --- | --- |
| `not_newer` | Not newer than the last sample of its series. Normally a repeat, since delivery is at least once. Also a sample that comes late: a series only moves forward in time |
| `too_old` | Older than the retention |
| `too_new` | More than 24 hours ahead of `storaged`'s clock. It would block its series until then |
| `invalid_series` | No metric name, a label without a name or value, or a label twice. Ingest refuses all of these already |

A bad series or sample is skipped and the rest of the batch is stored. `InvalidArgument` is
only for a write with no batch or no tenant. Any other error means "send it again", which is
always safe.

If the disk is full, writes fail with `Unavailable` and go on once there is room; queries keep
working. If an fsync fails, nobody knows what is on disk, so `storaged` exits with an error, and
compose starts it again. See the next section for what happens then.

## Startup

The log may end with a write that was never fsynced: `storaged` was killed just before the fsync,
or the fsync failed. That write was not acknowledged, so the worker sends it again. But it can
often still be read, from the operating system's cache, although a power cut would take it away.
`storaged` must not answer "already have it" on that basis. So before it opens its port, it

1. syncs the directories it uses, so that files created or renamed just before a crash stay;
2. reads the segments' indexes and replays the log;
3. cuts an incomplete write off the end of the log, writes the last complete one again, over
   itself, and fsyncs it. After a failed fsync, another one alone can report success for data
   that never reached the disk;
4. deletes the log files that segments have replaced.

After a failed fsync, then, the restart either finds the write and makes it durable, or does not
find it and stores it when it is sent again. Everything acknowledged earlier had been fsynced
already.

If the disk still refuses, `storaged` does not start: it logs the error (`make the end of the log
durable: …` for step 3) and exits, and tries again each time it is restarted. Nothing is
acknowledged and no logged sample is deleted meanwhile, and the data waits in Kafka. If that does
not end, look at the disk.

## Reading

`storage.v1.StorageService/Select` ([proto](proto/storage/v1/storage.proto)) takes a tenant, label
matchers and a time range in milliseconds, both ends included. It streams the series that have
every one of the labels. The metric name is the label `__name__`; no matchers means all series
of the tenant.

```sh
go run github.com/bufbuild/buf/cmd/buf@v1.72.0 curl --schema proto --protocol grpc --http2-prior-knowledge \
  -d '{"tenant_id":"acme","matchers":[{"name":"__name__","value":"host_memory_used_ratio"}],"start_ms":0,"end_ms":9999999999999}' \
  http://localhost:9084/storage.v1.StorageService/Select
```

Like the rest of `storaged`, it trusts its caller about the tenant. Keep the port private.

## Files

```
DATA_DIR/metrics/
  LOCK                    held while a process uses the directory
  wal/00000001.wal        write-ahead log, a new file at 64 MiB and when a window closes
  segments/00000001.seg   one closed window
```

Integers are little endian. Checksums are CRC-32C.

**Log file.** A header (magic, version, two random numbers, checksum), then records. A record is a
marker (the first random number), a length, a checksum (which starts from the second), and one
group of writes: definitions of the series the file has not mentioned yet, and samples.

**Segment file.**

| Part | Contents |
| --- | --- |
| header | magic, version, minT, maxT |
| chunks | per series: sample count, compressed samples, checksum |
| series | tenant and labels of every series, zstd |
| index | per series: ID, offset, length, minT, maxT |
| footer | offsets of the series and the index, checksum of everything but the chunks, magic |

**Chunk.** Gorilla compression: the change in the interval between timestamps in 1, 9, 15, 24 or 68
bits, and the XOR of each value with the one before. A constant series with a steady interval
takes 0.3 bytes a sample. With a few milliseconds of jitter and random values from 0 to 99 it
takes 3.5, against 16 uncompressed.

**Series ID.** FNV-1a 64 of the tenant and the sorted labels. Series are always compared by their
labels, so two that hash alike are kept apart.

## Life of a window

A window covers two hours, aligned to the epoch. It becomes a segment five minutes after it has ended
and has had no more writes, or after being open for four hours if late samples keep trickling in.
Late samples for a window that is a segment already get a second segment. The segment is
written under a temporary name, synced, renamed, and read back, and only then are the log files
nobody else needs deleted. A crash at any point in between leaves some samples in both places,
and the replay at startup skips those. If the crash came right after the renaming, startup first
makes the new name durable, and only then deletes the log files.

A segment is deleted once its newest sample is older than `RETENTION_DAYS`, by the machine's
clock. So data lives up to two hours longer than that.

## When files are damaged

Nothing that fails its checksum is returned as data.

| Damage | What happens |
| --- | --- |
| Incomplete end of the newest log file | Expected after a crash: it was never acknowledged. It is cut off and startup goes on |
| Elsewhere in the log | That record is skipped, and later samples of series it defined. The rest is replayed. The file ends up as `.wal.corrupt` instead of being deleted. `storaged_corrupt_total{kind="wal_record"}` |
| Header, series, index or footer of a segment | At startup the file is renamed to `.seg.corrupt` and skipped. `kind="segment"`. **Queries then miss its samples without an error** |
| A chunk in a segment | Found by the query that reads it, which fails with `DataLoss`. `kind="chunk"` |
| A version this program does not know | `storaged` does not start, and leaves the file alone |
| The disk reports an error while startup reads or syncs | `storaged` does not start, since the files may be fine. See [Startup](#startup) |

All but the first are logged at error level. `.corrupt` files are never deleted by `storaged`.

## Metrics

On `:8084/metrics`: `storaged_samples_received_total`, `storaged_samples_stored_total`,
`storaged_samples_dropped_total{reason}`, `storaged_corrupt_total{kind}`,
`storaged_maintenance_errors_total`, and the gauges `storaged_series`, `storaged_head_blocks`,
`storaged_head_samples`, `storaged_segments`, `storaged_segment_bytes`, `storaged_wal_files`,
`storaged_wal_bytes`.

## Limits

* **One node, one copy.** Losing the disk loses the metrics. Kafka still has what its topic's
  retention has kept, but the worker's group has to be reset by hand to read it again.
* **Late samples are lost** (counted as `not_newer`) if their series has newer ones already. Two agents
  sending the same series lose some of each other's.
* **Damage to the very last log record** looks the same as an interrupted write, so it is cut off
  with a warning although it may have been acknowledged.
* **No compaction.** There are at least 12 segments a day, more after late data.
* **Every segment's index is in memory**, about 40 bytes per series and segment, besides the labels
  of all series. A series is forgotten when its last segment is deleted.
* **Matchers compare for equality only.** No regular expressions, no negation.
* **Retention goes by the clock.** A clock that jumps far ahead deletes data.
* **Startup reads the whole log** before the port opens: the samples of the last two hours or so,
  more if late ones keep an old window open. The worker retries until then.
* On systems other than Linux and macOS the data directory is not locked.

## Tests

`go test ./pkg/tsdb` covers, besides the ordinary cases: a log cut off at every byte, and every
single byte of a log and a segment damaged in turn. Crashes are tested on a simulated disk that
keeps what a killed process leaves (all it wrote) apart from what a power cut leaves (what was
synced, and after a failed fsync not even that):

* a kill before every disk operation, a second kill before every operation of the restart, the
  last write sent again, then a power cut;
* every write and sync failing in turn, once and twice in a row, then a power cut;
* random writes, kills, restarts, repeats and power cuts, compared with a plain map.

`cmd/storaged` kills the real program in the middle of writes, and the pipeline test does the same
under a running worker. The fuzz tests run one at a time:

```sh
go test ./pkg/tsdb -run '^$' -fuzz '^FuzzChunkRoundTrip$' -fuzztime 2m
```
