// Command ingest accepts metric batches and produces them to Kafka.
package main

import (
	"context"

	"watchtower/internal/kafka"
	"watchtower/internal/service"
)

func main() {
	service.Main("ingest", ":8082", run)
}

func run(ctx context.Context, env service.Env) error {
	client, err := kafka.Connect(ctx, env.Log, service.Getenv("KAFKA_BROKERS", "localhost:19092"))
	if err != nil {
		return err
	}
	defer client.Close()

	<-ctx.Done()
	return nil
}
