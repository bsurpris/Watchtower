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
| storaged | 8084 |
| query | 8085 |
| alerter | 8086 |
| loadgen (`--profile load`) | 8087 |
| Redpanda (Kafka API) | 19092 |
| TimescaleDB | 5432 (override with `POSTGRES_PORT`) |

Set `HTTP_ADDR` to change a service's listen address and `KAFKA_BROKERS` to point
`ingest` or `worker` at another broker (default `localhost:19092`).
