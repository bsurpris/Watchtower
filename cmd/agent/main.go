// Command agent collects telemetry on a host and ships it to ingest.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	telemetryv1 "watchtower/proto/telemetry/v1"
)

func main() {
	addr := flag.String("ingest-addr", "localhost:9100", "ingest gRPC address")
	flag.Parse()

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+os.Getenv("AGENT_API_KEY"))
	resp, err := telemetryv1.NewIngestClient(conn).Write(ctx, &telemetryv1.WriteRequest{
		BatchId: "hard-coded-batch",
		Series: []*telemetryv1.Series{{
			Labels:  map[string]string{"__name__": "agent_up"},
			Samples: []*telemetryv1.Sample{{TsMs: time.Now().UnixMilli(), Value: 1}},
		}},
	})
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("sent one batch: accepted %d samples", resp.GetAcceptedSamples())
}
