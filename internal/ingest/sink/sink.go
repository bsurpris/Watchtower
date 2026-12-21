// Package sink is where ingest hands validated batches over for durable storage.
package sink

import (
	"context"

	telemetryv1 "watchtower/proto/telemetry/v1"
)

// Sink accepts batches for durable storage.
//
// Produce returns nil only once the batch is durably accepted. The ingest
// handler acknowledges the client only after that, so a batch the client was
// told about is never lost by ingest.
//
// Phase 2 puts a Kafka producer with acks=all behind this interface. Two design
// points for that phase:
//
//   - Partition key. Keying by tenant keeps one tenant's data in one partition,
//     which is simple but lets one big tenant overload a partition. Keying by
//     tenant plus a hash of the series labels spreads load while keeping each
//     series in order. Pick one before the worker and storage rely on it.
//   - Ordering. Kafka orders records only within a partition, and a retried batch
//     can land after a later one. Consumers must not assume time order across
//     batches.
//
// Implementations must honour ctx cancellation.
type Sink interface {
	Produce(ctx context.Context, tenantID string, req *telemetryv1.WriteRequest) error
}
