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
// There are two: MemorySink, for development and tests, and Kafka.
//
// Order matters downstream: storage may drop a sample that is no newer than the
// last one it has for the series. With one send worker (the default) an agent
// sends its batches oldest first and one at a time, so each series reaches
// Produce in time order, and Kafka keeps that order by putting a series on one
// partition. A retry can repeat an earlier batch. More send workers, or two
// agents writing the same series, break the order.
//
// Implementations must honour ctx cancellation.
type Sink interface {
	Produce(ctx context.Context, tenantID string, req *telemetryv1.WriteRequest) error
}
