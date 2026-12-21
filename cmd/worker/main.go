// Command worker consumes metric batches from Kafka and writes them to storaged.
package main

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"watchtower/internal/kafka"
	"watchtower/internal/service"
	storagev1 "watchtower/proto/storage/v1"
)

func main() {
	service.Main("worker", ":8083", run)
}

func run(ctx context.Context, env service.Env) error {
	// Plaintext is fine inside the compose network; use TLS between machines.
	// NewClient does not connect until the first call, so the worker can start
	// before storaged is up.
	conn, err := grpc.NewClient(
		service.Getenv("STORAGED_ADDR", "localhost:9084"),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return err
	}
	defer conn.Close()

	kc, err := kafka.Connect(ctx, env.Log, service.Getenv("KAFKA_BROKERS", "localhost:19092"),
		kgo.ConsumerGroup(service.Getenv("KAFKA_GROUP", "watchtower-worker")),
		kgo.ConsumeTopics(service.Getenv("KAFKA_TOPIC", "metrics")),
		kgo.DisableAutoCommit(),    // offsets are committed by hand, after storaged confirms
		kgo.BlockRebalanceOnPoll(), // partitions stay put while a poll is being processed
	)
	if err != nil {
		return err
	}
	defer kc.Close()

	w := newWorker(env.Log, env.Registry, storagev1.NewStorageServiceClient(conn))
	return w.consume(ctx, kc)
}
