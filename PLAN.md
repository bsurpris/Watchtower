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
- `collect.Collector`: `Collect(ctx) ([]item.Item, error)`. A partial result may come with an error.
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
9. Extra agent flags beyond the spec's list: `--disk-exclude-fstypes`, `--statsd-max-series`,
   `--send-workers` (the spec asks for it to be configurable), `--log-max-line-bytes`,
   `--log-poll` and `--log-level`. Extra ingest flags are listed in the README.
10. Log tailing starts at the end of an existing file and at the start of one that appears
    later. Offsets are not persisted, as the spec already says. Lines are cut at 64 KiB
    (ingest's limit) and labelled `truncated="true"`, never dropped.
11. A second signal exits with status 1, since the spec only says "immediately".
12. Every item an input hands over is either accepted or counted as a `shutdown` drop. An
    input that is refused one item keeps going, so the rest of a collection or a StatsD
    flush is counted too, instead of vanishing after the first refusal.
13. The throttling integration test sends the fast tenant at 50,000 samples/s, half its
    limit, rather than literally flat out. A tenant that exceeds its own limit is throttled
    by definition, and on a fast machine a closed loop would. The slow tenant is unpaced.
14. `--spill-dir` was rejected as "not available" between M5 and M6, rather than accepted
    and ignored, so nobody would believe data was being spilled. M6 replaces that.
15. gopsutil pulls in a few indirect modules (`go-ole`, `wmi`, `purego`, `plan9stats` and
    others). They come only through the allowed dependency and are not imported directly.
16. In compose the agent listens on all interfaces inside its container so published ports
    work; on the host they are bound to 127.0.0.1. `make demo` uses ports 19100 to 19135 so
    it can run beside `make up`.
17. The agent's gRPC client sends keepalive pings every 30 s (ingest's minimum is 20 s), and
    its reconnect backoff follows `--backoff-base` and `--backoff-cap`. With gRPC's own
    defaults a restarted ingest could go unnoticed for up to two minutes.
18. M6, the disk spill, is a second tier behind `queue.Queue` (`queue.Spilled`), so nothing
    else in the agent changed except where it is built. Decisions: one file per batch with a
    header that carries the item counts, so even a rotted batch is counted item for item; the
    oldest file is deleted to stay under `--spill-max-bytes` (added flag). A spilled batch is
    deleted when taken, not when acknowledged, which matches what a crash does to a batch in
    flight from memory.
19. Batches leave the agent oldest first, the disk before memory, including during the
    shutdown drain. M6 first sent memory first (fresh data ahead of the backlog), but Phase 2
    storage drops `ts <= lastTs` per series, which would have thrown the whole backlog away.
    This replaces M6's "replay whenever the memory queue drains": replay does not wait for
    that. The cost is that new data waits behind a backlog. `--send-workers` above 1 also
    reorders; the agent warns about it rather than refusing it.

# Phase 2a: Kafka pipeline

Agent → ingest → Kafka → worker → storaged. Storage itself is 2b and logs storage is 2c, so in
2a storaged still only counts what it receives: its acknowledgement does not mean "on disk".

- Topics `metrics` and `logs`, 12 partitions by default. Ingest and worker create them if
  missing. A topic with another partition count is left alone with a warning, since changing
  the count moves series between partitions and breaks their order.
- One record per series. The value is `metrics.v1.MetricBatch`, the existing worker to
  storaged contract (`__name__` becomes `metric`, the other labels are sorted). A log record
  is a `telemetry.v1.WriteRequest` holding lines with one label set. The tenant is always the
  authenticated one. The `batch_id` travels as a header.
- Key: FNV-1a 64 over the tenant and the sorted labels, length-prefixed so different series
  cannot encode alike. franz-go's murmur2 key partitioner picks the partition.
- Ingest answers OK only once every record is acked by all in-sync replicas. Records are not
  tied to the request's context, because franz-go fails a whole partition buffer on the first
  record's context. `Produce` itself waits no longer than the delivery timeout: the timeout on
  a record only covers records not yet sent, and one that was sent and never answered stays
  buffered until the broker is back. A full buffer (records or bytes) refuses at once.
- `--sink=memory` stays the default, so the Phase 1 demo and `/debug/sink` still work.
  Compose uses `--sink=kafka`.
- The worker moves to `internal/worker` so the pipeline test can run it. Per poll, per
  partition: decode a window of records, one `Write` per tenant, mark, then commit.
  Rebalances are blocked while a poll is processed. The revoked callback commits anything
  still pending. If a rebalance is waiting, the worker stops at the next write boundary (at
  once if storaged is failing), commits what was acked and rewinds the rest.
- Why nothing is lost: every worker writes a partition in offset order, starting at or before
  the committed offset, and the commit only advances past acknowledged records. So a sample
  is only ever behind one already stored if it has been stored itself.
- The worker drops a whole write (up to about 1 MiB of one tenant's records) when storaged
  answers `InvalidArgument`, so storaged must not use it for a single bad series (see 2b).

# Phase 2b: metric storage engine

`pkg/tsdb` is the engine, a library with no networking and no imports from `internal/`.
`internal/storaged` wraps it in gRPC, so that the pipeline test can run it, and `cmd/storaged`
is only settings. No new dependencies.

**Order of a write.** Check and drop, append to the WAL, fsync, apply to memory, acknowledge.
Memory changes only after the fsync. A repeat is therefore only ever dropped because of data
that is already durable, and a failed write leaves nothing behind that would make its retry look
like a repeat. Queries never see a sample that a crash could still take away. Startup has to
restore this rule before it relies on what it reads (below).

- **Identity.** A series ID is FNV-1a 64 over the tenant and the sorted labels (the name as
  `__name__`), each length-prefixed. A lookup compares the full labels, so a collision is
  noticed: the newcomer takes the next free ID. IDs join the parts of one file and are keys in
  memory. Across files series are matched by their labels, never by ID.
- **Index.** One per tenant: `label=value` to a sorted list of IDs. Matchers are equality only
  and are answered by intersection. A query reads one tenant's index, so it cannot reach
  another tenant's series.
- **WAL.** Files of about 64 MiB. A record holds one group commit (the writes that queued up
  while the previous fsync ran) and has a length and a CRC-32C. The CRC is seeded with a random
  number from the file's header, so bytes inside a label can never pass for a record. Each file
  defines the series it uses, labels included, so files can be read and deleted independently.
- **fsync before every acknowledgement**, with no option to relax it: the worker commits Kafka
  offsets on the strength of it. A failed write is cut off the file and can be retried. After a
  failed fsync the state of the file is unknown, so the engine refuses writes for good and
  `storaged` exits, to be restarted and recover from disk.
- **Startup makes durable what it relies on.** The process before may have been killed between a
  write and its fsync, or have exited because the fsync failed. What it wrote can then be read,
  from the page cache, and still be gone after a power cut. Calling a resent sample a repeat of
  it, or deleting log files because of it, would lose acknowledged data. So `Open`:
  1. syncs the directories down to `wal/` and `segments/`, which may be just as new;
  2. syncs `segments/` before the replay can delete a log file. A segment's contents are synced
     before it gets its name, so only the name can be missing;
  3. writes the last intact record of the newest log file over itself and syncs the file. An
     fsync alone would not do: after a failed one, Linux takes the pages for written, and the
     next fsync succeeds without them. Writing the bytes again makes them count as unwritten.

  If any of this fails, `Open` fails, having deleted no log file with samples in it.
  - One record is enough. Each is synced before the next is written, and each file before the
    next is created. A process that dies during startup has created no file, so however many
    quick restarts there are, only the last record of the newest file can be in doubt.
  - In place, not as a new file with a rename: the bytes are the same, so the file says the same
    wherever the rewrite is interrupted. On ext4 and XFS it also needs no space, so a full disk
    does not keep the engine from starting.
  - An error from a directory above ours is ignored if it says that we may not read it, or that
    it is on a read-only disk or one that cannot sync directories. Any other error counts.
  - Syncing a directory again after a failure is taken to be enough. Its entries are in the file
    system's journal, and ext4 and XFS stop accepting writes when that cannot be written.
- **Damage in the WAL.** Only the last record of the newest file is ever unsynced. Damage with no
  valid record after it is a torn write, never acknowledged: it is cut off. Damage with valid
  records after it is corruption: it is skipped, counted and logged, the rest is kept, and the
  file is set aside instead of deleted.
- **Head.** A block per 2-hour window, one Gorilla chunk per series in it. Several windows can
  be open at once, because partitions catch up at different speeds. A window closes when it is
  over and has had no writes for 5 minutes (or has been open for two block lengths). A late
  sample for a closed window opens a new block for it, and later a second segment.
- **Chunk.** Timestamps are delta-of-delta in buckets of 0, 7, 12, 20 and 64 bits, sized for
  milliseconds: jitter of up to 64 ms costs 9 bits. Values are XOR with window reuse.
- **`ts <= lastTs`** is dropped per series and counted. `lastTs` is not stored: on startup it is
  the newest of the series' samples in segments and WAL.
- **Segment.** The spec's layout plus a section with each series' tenant and labels, so that a
  segment needs no other file. Every chunk has its own CRC, checked on each read. The footer CRC
  covers everything else. Written as `.tmp`, synced, renamed, directory synced. If any of that
  fails, the file is removed and the window is written again later.
- **Closing a window** is: segment published, then the WAL files that only served flushed
  windows deleted. Replay drops `ts <= lastTs` like any write, so a WAL file that outlives its
  segment adds nothing. That needs a series' samples in segments to be older than the ones only
  in the WAL, so **windows are flushed strictly oldest first**.
- **Reads** take the overlapping segments and head blocks as one snapshot, then go through the
  series one at a time. A corrupt chunk fails the query: partial data is never passed off as
  complete.
- **Corrupt segment at startup:** renamed to `.corrupt`, counted, logged, and startup goes on.
  An I/O error or an unknown version stops startup instead, since the file may be fine.
- **Retention** deletes a segment once its newest sample is past it. Samples that old are
  refused (`too_old`), so forgetting such a series' `lastTs` cannot let repeats back in.
- **Too far ahead** (over 24 h) is refused too. One such sample would block its series until
  then and pin the WAL.
- **`storaged` answers `InvalidArgument` only for a missing batch or tenant**, where nothing can
  be saved. A bad series is skipped and counted, so the worker does not need to split.
- **`Select` streams**, since a few thousand series already pass gRPC's 4 MiB limit.
- Not done: compaction, mmap, matchers other than equality. The indexes of all segments are held
  in memory.
