// Command worker consumes metric batches from Kafka and writes them to storage.
package main

import (
	"context"

	"watchtower/internal/kafka"
	"watchtower/internal/service"
)

func main() {
	service.Main("worker", ":8083", run)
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
