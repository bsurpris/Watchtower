# Pinned tool version; run through "go run" so nothing is installed globally.
BUF     ?= go run github.com/bufbuild/buf/cmd/buf@v1.72.0
COMPOSE := docker compose -f deploy/compose/docker-compose.yml

.PHONY: build test test-repeat lint demo proto proto-lint up down logs

build:
	go build -o bin/ ./cmd/...

test:
	go vet ./...
	go test -race ./...

# The Phase 1 bar: three runs with the race detector, to catch flaky tests.
test-repeat:
	go vet ./...
	go test -race -count=3 ./...

# Formatting, vet and the proto lint rules.
lint: proto-lint
	@test -z "$$(gofmt -l .)" || { echo "gofmt needed on:"; gofmt -l .; exit 1; }
	go vet ./...

# Ingest, two agents, load, and three kinds of trouble. See scripts/demo.sh.
demo: build
	./scripts/demo.sh

proto:
	$(BUF) generate

proto-lint:
	$(BUF) lint

up:
	$(COMPOSE) up --build -d

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f
