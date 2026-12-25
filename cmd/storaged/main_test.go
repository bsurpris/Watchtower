package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	metricsv1 "watchtower/proto/metrics/v1"
	storagev1 "watchtower/proto/storage/v1"
)

// The test binary runs the real program when it is started with this variable set,
// so that a test can kill it.
const runMain = "STORAGED_TEST_RUN_MAIN"

func TestMain(m *testing.M) {
	if os.Getenv(runMain) != "" {
		main()
		return
	}
	os.Exit(m.Run())
}

// startProcess runs storaged in a process of its own.
func startProcess(t *testing.T, addr, dir string) *exec.Cmd {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), runMain+"=1", "GRPC_ADDR="+addr, "HTTP_ADDR=127.0.0.1:0", "DATA_DIR="+dir)
	if testing.Verbose() {
		cmd.Stderr = os.Stderr
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	return cmd
}

// Whatever storaged acknowledged before a SIGKILL is there after a restart, once.
func TestAcknowledgedSamplesSurviveKill(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr, dir := ln.Addr().String(), t.TempDir()
	_ = ln.Close()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := storagev1.NewStorageServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	const writers = 6
	start := time.Now().UnixMilli()
	var next [writers]int64 // the first value of each writer that was not acknowledged
	for round := range 4 {
		cmd := startProcess(t, addr, dir)
		ready := make(chan struct{}, writers)
		var wg sync.WaitGroup
		for w := range writers {
			wg.Go(func() {
				// Sends the value it is at until it is acknowledged, as the worker does.
				for sent := 0; ; sent++ {
					i := next[w]
					_, err := client.Write(ctx, &storagev1.WriteRequest{Batch: &metricsv1.MetricBatch{TenantId: "acme",
						Series: []*metricsv1.TimeSeries{{Metric: fmt.Sprint("w", w), Samples: []*metricsv1.Sample{{TimestampMs: start + i, Value: float64(i)}}}}}},
						grpc.WaitForReady(sent == 0))
					if err != nil {
						if sent == 0 {
							t.Errorf("round %d: %v", round, err)
							ready <- struct{}{}
						}
						return
					}
					next[w]++
					if sent == 20 {
						ready <- struct{}{}
					}
				}
			})
		}
		for range writers {
			<-ready
		}
		if err := cmd.Process.Kill(); err != nil { // in the middle of their writes
			t.Fatal(err)
		}
		_ = cmd.Wait()
		wg.Wait()
	}

	cmd := startProcess(t, addr, dir)
	stream, err := client.Select(ctx, &storagev1.SelectRequest{TenantId: "acme", EndMs: math.MaxInt64}, grpc.WaitForReady(true))
	if err != nil {
		t.Fatal(err)
	}
	got := map[string][]float64{}
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range msg.GetSeries() {
			for _, smp := range s.GetSamples() {
				got[s.GetMetric()] = append(got[s.GetMetric()], smp.GetValue())
			}
		}
	}
	total := int64(0)
	for w, acked := range next {
		total += acked
		values := got[fmt.Sprint("w", w)]
		// One more may be there: written, but killed before the answer.
		if n := int64(len(values)); n != acked && n != acked+1 {
			t.Errorf("writer %d: %d samples, %d acknowledged", w, n, acked)
		}
		for i, v := range values {
			if v != float64(i) {
				t.Fatalf("writer %d: sample %d has value %v", w, i, v)
			}
		}
	}
	t.Logf("%d samples acknowledged over 4 kills", total)

	// And it stops cleanly when asked to.
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Errorf("after SIGTERM: %v", err)
	}
}

func TestBadRetention(t *testing.T) {
	for _, v := range []string{"-1", "x", "1.5", "99999999"} {
		cmd := exec.Command(os.Args[0])
		cmd.Env = append(os.Environ(), runMain+"=1", "HTTP_ADDR=127.0.0.1:0", "GRPC_ADDR=127.0.0.1:0", "DATA_DIR="+t.TempDir(), "RETENTION_DAYS="+v)
		if err := cmd.Run(); err == nil {
			t.Errorf("RETENTION_DAYS=%s was accepted", v)
		}
	}
}
