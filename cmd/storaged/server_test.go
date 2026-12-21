package main

import (
	"context"
	"net"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	metricsv1 "watchtower/proto/metrics/v1"
	storagev1 "watchtower/proto/storage/v1"
)

// startServer runs the real gRPC server on a loopback port and returns a client.
func startServer(t *testing.T) (storagev1.StorageServiceClient, *server) {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := newServer(prometheus.NewRegistry())
	srv := grpc.NewServer()
	storagev1.RegisterStorageServiceServer(srv, s)
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	return storagev1.NewStorageServiceClient(conn), s
}

func TestWriteCountsSamples(t *testing.T) {
	client, s := startServer(t)

	batch := &metricsv1.MetricBatch{
		TenantId: "acme",
		Series: []*metricsv1.TimeSeries{
			{Metric: "cpu", Samples: []*metricsv1.Sample{{Value: 1}, {Value: 2}}},
			{Metric: "mem", Samples: []*metricsv1.Sample{{Value: 3}}},
		},
	}
	if _, err := client.Write(context.Background(), &storagev1.WriteRequest{Batch: batch}); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(s.samples); got != 3 {
		t.Errorf("samples counted = %v, want 3", got)
	}
}

func TestWriteRejectsMissingBatch(t *testing.T) {
	client, _ := startServer(t)

	_, err := client.Write(context.Background(), &storagev1.WriteRequest{})
	if got := status.Code(err); got != codes.InvalidArgument {
		t.Errorf("code = %v, want InvalidArgument", got)
	}
}
