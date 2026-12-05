// Package kafka wraps franz-go with the settings Watchtower services share. It works
// with any broker that speaks the Kafka protocol; local development uses Redpanda.
package kafka

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Connect creates a client for the comma-separated broker list and blocks until
// the cluster answers or ctx is cancelled. The caller must Close the client.
func Connect(ctx context.Context, log *slog.Logger, brokers string, opts ...kgo.Opt) (*kgo.Client, error) {
	opts = append([]kgo.Opt{kgo.SeedBrokers(strings.Split(brokers, ",")...)}, opts...)
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}

	for {
		pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := client.Ping(pingCtx)
		cancel()
		if err == nil {
			log.Info("connected to kafka", "brokers", brokers)
			return client, nil
		}
		if ctx.Err() == nil {
			log.Warn("kafka not reachable, retrying", "brokers", brokers, "err", err)
		}

		select {
		case <-ctx.Done():
			client.Close()
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}
}
