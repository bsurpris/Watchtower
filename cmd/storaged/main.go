// Command storaged serves the pkg/tsdb storage engine over the network.
package main

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"watchtower/internal/service"
	"watchtower/internal/storaged"
	"watchtower/pkg/tsdb"
)

// maxRetentionDays keeps the retention within what a time.Duration can hold.
const maxRetentionDays = 36500

func main() {
	service.Main("storaged", ":8084", run)
}

func run(ctx context.Context, env service.Env) error {
	days, err := strconv.Atoi(service.Getenv("RETENTION_DAYS", "15"))
	if err != nil || days < 0 || days > maxRetentionDays {
		return fmt.Errorf("RETENTION_DAYS must be a whole number from 0 (keep for ever) to %d", maxRetentionDays)
	}
	return storaged.Run(ctx, env, storaged.Config{
		// Loopback by default so a local run does not expose an open write endpoint.
		// The compose file sets GRPC_ADDR so other containers can reach it.
		GRPCAddr: service.Getenv("GRPC_ADDR", "127.0.0.1:9084"),
		DataDir:  service.Getenv("DATA_DIR", "data/storaged"),
		Engine:   tsdb.Options{Retention: time.Duration(days) * 24 * time.Hour},
	})
}
