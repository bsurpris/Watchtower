// Command worker consumes metric batches from Kafka and writes them to storaged.
package main

import (
	"context"
	"fmt"
	"strconv"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"watchtower/internal/kafka"
	"watchtower/internal/service"
	"watchtower/internal/worker"
	storagev1 "watchtower/proto/storage/v1"
)

func main() {
	service.Main("worker", ":8083", run)
}

func run(ctx context.Context, env service.Env) error {
	partitions, err := strconv.ParseInt(service.Getenv("KAFKA_PARTITIONS", strconv.Itoa(kafka.DefaultPartitions)), 10, 32)
	if err != nil || partitions < 1 {
		return fmt.Errorf("KAFKA_PARTITIONS must be a positive number")
	}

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

	w := worker.New(env.Log, env.Registry, storagev1.NewStorageServiceClient(conn))
	topic := service.Getenv("KAFKA_TOPIC", kafka.MetricsTopic)
	kc, err := kafka.Connect(ctx, env.Log, service.Getenv("KAFKA_BROKERS", "localhost:19092"),
		w.Options(service.Getenv("KAFKA_GROUP", "watchtower-worker"), topic)...)
	if err != nil {
		return err
	}
	defer kc.Close()

	if err := kafka.EnsureTopicsRetrying(ctx, env.Log, kc, int32(partitions), topic, kafka.LogsTopic); err != nil {
		return err
	}
	return w.Run(ctx, kc)
}
