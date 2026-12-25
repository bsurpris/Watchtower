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
//   - Ordering. With one send worker (the default) an agent sends its batches
//     oldest first and one at a time, so each series reaches Produce in time
//     order, and storage may drop what is no newer than what it has. The
//     producer must keep that order within a partition. A retry can repeat an
//     earlier batch. More send workers, or two agents writing the same series,
//     break the order.
//
// Implementations must honour ctx cancellation.
type Sink interface {
	Produce(ctx context.Context, tenantID string, req *telemetryv1.WriteRequest) error
}
