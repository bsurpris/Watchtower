# Builds any one service: --build-arg SERVICE=ingest. Context is the repo root.
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
ARG SERVICE
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    test -n "$SERVICE" && \
    CGO_ENABLED=0 go build -trimpath -o /out/app "./cmd/$SERVICE" && \
    mkdir /out/data

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/app /app
# Owned by the nonroot user so a volume mounted here is writable.
COPY --from=build --chown=65532:65532 /out/data /var/lib/watchtower
ENTRYPOINT ["/app"]
