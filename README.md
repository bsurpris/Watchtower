# Watchtower

A basic observability platform. One Go module, one binary per service.

## Layout

| Path | Contents |
| --- | --- |
| `cmd/` | `agent`, `ingest`, `worker`, `storaged`, `query`, `alerter`, `loadgen` |
| `proto/` | `.proto` files and the Go code generated from them |
| `pkg/tsdb/` | Storage engine: a pure library with no networking |
| `internal/` | `ratelimit`, `kafka`, `querylang`, `cache`, `alerts`, `service` (shared startup) |
| `deploy/` | `Dockerfile`, `compose/`, `k8s/` |
| `bench/` | Benchmarks |

## Requirements

Go 1.26+ and Docker with Compose. `buf` and `protoc-gen-go` run through Go at
pinned versions, so there is nothing else to install.

## Commands

```sh
make build        # binaries in bin/
make test         # vet and tests with the race detector
make proto        # regenerate protobuf code
make proto-lint
make up           # build and start the stack
make logs
make down         # stop; data volumes are kept
```

## Ports

All bound to `127.0.0.1`. Every service serves `/healthz` and `/metrics`.

| Service | Port |
| --- | --- |
| agent | 8081 |
| ingest | 8082 |
| worker | 8083 |
| storaged | 8084, plus 9084 for the gRPC API |
| query | 8085 |
| alerter | 8086 |
| loadgen (`--profile load`) | 8087 |
| Redpanda (Kafka API) | 19092 |
| TimescaleDB | 5432 (override with `POSTGRES_PORT`) |

## Configuration

| Variable | Used by | Default |
| --- | --- | --- |
| `HTTP_ADDR` | every service | its port from the table above |
| `KAFKA_BROKERS` | `ingest`, `worker` | `localhost:19092` |
| `KAFKA_TOPIC` | `worker` | `metrics` |
| `KAFKA_GROUP` | `worker` | `watchtower-worker` |
| `STORAGED_ADDR` | `worker` | `localhost:9084` |
| `GRPC_ADDR` | `storaged` | `127.0.0.1:9084` |

## Data path

`worker` reads records from Kafka, decodes each as a `MetricBatch`, and sends it
to `storaged` with the `StorageService.Write` gRPC call ([proto/storage/v1](proto/storage/v1/storage.proto)).
Offsets are committed only after `storaged` accepts the data, so delivery is
at-least-once. `storaged` accepts batches but does not store them yet, because
`pkg/tsdb` has no storage engine, and nothing produces records into the topic yet.
