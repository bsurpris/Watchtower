# Pinned tool version; run through "go run" so nothing is installed globally.
BUF     ?= go run github.com/bufbuild/buf/cmd/buf@v1.72.0
COMPOSE := docker compose -f deploy/compose/docker-compose.yml

.PHONY: build test proto proto-lint up down logs

build:
	go build -o bin/ ./cmd/...

test:
	go vet ./...
	go test -race ./...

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
