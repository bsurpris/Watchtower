// Command ingest accepts telemetry batches over gRPC and hands them to a sink.
package main

import (
	"flag"
	"log"
	"net"

	"google.golang.org/grpc"

	"watchtower/internal/ingest/server"
	"watchtower/internal/ingest/sink"
	telemetryv1 "watchtower/proto/telemetry/v1"
)

func main() {
	addr := flag.String("grpc-addr", ":9100", "gRPC listen address")
	flag.Parse()

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	srv := grpc.NewServer()
	telemetryv1.RegisterIngestServer(srv, server.NewService(sink.NewMemory(sink.MemoryOptions{})))
	log.Printf("ingest listening on %s", lis.Addr())
	log.Fatal(srv.Serve(lis))
}
