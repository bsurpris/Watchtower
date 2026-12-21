package server

import (
	"context"
	"net"
	"testing"
	"time"

	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"watchtower/internal/ingest/sink"
	"watchtower/internal/testutil"
	telemetryv1 "watchtower/proto/telemetry/v1"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m, testutil.LeakOptions()...) }

func startService(t *testing.T, s sink.Sink) telemetryv1.IngestClient {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	telemetryv1.RegisterIngestServer(srv, NewService(s))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return telemetryv1.NewIngestClient(conn)
}

func batch(id string) *telemetryv1.WriteRequest {
	return &telemetryv1.WriteRequest{
		TenantId: "acme",
		BatchId:  id,
		Series: []*telemetryv1.Series{{
			Labels:  map[string]string{"__name__": "up"},
			Samples: []*telemetryv1.Sample{{TsMs: time.Now().UnixMilli(), Value: 1}},
		}},
	}
}

func TestWriteIsAckedAfterSinkConfirms(t *testing.T) {
	ms := sink.NewMemory(sink.MemoryOptions{})
	client := startService(t, ms)

	resp, err := client.Write(context.Background(), batch("b1"))
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetAcceptedSamples() != 1 {
		t.Errorf("accepted = %d", resp.GetAcceptedSamples())
	}
	if got := ms.Total().Batches; got != 1 {
		t.Errorf("sink batches = %d", got)
	}
}

func TestSinkFailureIsUnavailableAndNeverAcked(t *testing.T) {
	ms := sink.NewMemory(sink.MemoryOptions{})
	ms.SetDown(true)
	client := startService(t, ms)

	_, err := client.Write(context.Background(), batch("b1"))
	if got := status.Code(err); got != codes.Unavailable {
		t.Fatalf("code = %v, want Unavailable", got)
	}
	if ms.Total().Batches != 0 {
		t.Error("sink holds a batch the client was not acked for")
	}
}
