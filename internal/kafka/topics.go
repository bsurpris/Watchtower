package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The topics of the pipeline, and how many partitions they get by default.
const (
	MetricsTopic      = "metrics"
	LogsTopic         = "logs"
	DefaultPartitions = 12
)

// EnsureTopics creates each topic that does not exist, with the given number of
// partitions and the broker's default replication factor.
//
// A topic that already exists with another number of partitions is left alone,
// with a warning: changing the count moves series to other partitions, and the
// pipeline depends on a series staying on one.
func EnsureTopics(ctx context.Context, log *slog.Logger, client *kgo.Client, partitions int32, topics ...string) error {
	adm := kadm.NewClient(client) // shares the client, so there is nothing to close
	created, err := adm.CreateTopics(ctx, partitions, -1, nil, topics...)
	if err != nil {
		return fmt.Errorf("create topics: %w", err)
	}
	for _, t := range created.Sorted() {
		switch {
		case t.Err == nil:
			log.Info("created topic", "topic", t.Topic, "partitions", partitions)
		case !errors.Is(t.Err, kerr.TopicAlreadyExists):
			return fmt.Errorf("create topic %s: %w", t.Topic, t.Err)
		}
	}

	existing, err := adm.ListTopics(ctx, topics...)
	if err != nil {
		return fmt.Errorf("list topics: %w", err)
	}
	for _, t := range existing.Sorted() {
		if t.Err == nil && len(t.Partitions) != int(partitions) {
			log.Warn("topic has a different partition count, leaving it as it is",
				"topic", t.Topic, "partitions", len(t.Partitions), "wanted", partitions)
		}
	}
	return nil
}

// EnsureTopicsRetrying calls EnsureTopics until it succeeds or ctx ends, so a
// service can start before the broker does.
func EnsureTopicsRetrying(ctx context.Context, log *slog.Logger, client *kgo.Client, partitions int32, topics ...string) error {
	for {
		attempt, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := EnsureTopics(attempt, log, client, partitions, topics...)
		cancel()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		log.Warn("cannot set up topics yet, retrying", "err", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}
