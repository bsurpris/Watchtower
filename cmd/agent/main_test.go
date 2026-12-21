package main

import (
	"bytes"
	"context"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"

	"watchtower/internal/testutil"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m, testutil.LeakOptions()...) }

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}
func (l *lockedBuffer) String() string { l.mu.Lock(); defer l.mu.Unlock(); return l.b.String() }

func TestFirstSignalStopsGracefullySecondExitsAtOnce(t *testing.T) {
	sigs := make(chan os.Signal, 2)
	stopped := make(chan struct{})
	exited := make(chan int, 1)
	out := &lockedBuffer{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		forceOnSecondSignal(sigs, func() { close(stopped) }, func(code int) { exited <- code }, out)
	}()

	sigs <- os.Interrupt
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the first signal did not start the shutdown")
	}
	select {
	case code := <-exited:
		t.Fatalf("exited with %d after only one signal", code)
	default:
	}

	sigs <- os.Interrupt
	select {
	case code := <-exited:
		if code == 0 {
			t.Error("a forced exit should not report success")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the second signal did not exit")
	}
	<-done
	if !strings.Contains(out.String(), "second signal") {
		t.Errorf("no explanation printed: %q", out.String())
	}
}

func TestRunRefusesBadFlagsBeforeStartingAnything(t *testing.T) {
	out := &lockedBuffer{}
	err := run(context.Background(), []string{"--compression=bogus"}, func(k string) string {
		if k == "AGENT_API_KEY" {
			return "k"
		}
		return ""
	}, out)
	if err == nil || !strings.Contains(err.Error(), "compression") {
		t.Errorf("err = %v", err)
	}
}

func TestRunStartsStopsAndNeverLogsTheKey(t *testing.T) {
	const secret = "super-secret-key-value"
	out := &lockedBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, []string{
			"--http-addr=127.0.0.1:0", "--statsd-udp-addr=", "--ingest-addr=127.0.0.1:1",
			"--host-interval=1h", "--shutdown-timeout=2s", "--backoff-cap=50ms", "--backoff-base=10ms",
		}, func(k string) string {
			if k == "AGENT_API_KEY" {
				return secret
			}
			return ""
		}, out)
	}()

	testutil.Eventually(t, 10*time.Second, func() bool { return strings.Contains(out.String(), "agent starting") }, "the agent should start")
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("a clean stop must return nil: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the agent did not stop")
	}
	if strings.Contains(out.String(), secret) {
		t.Error("the API key appeared in the logs")
	}
	if !strings.Contains(out.String(), `"service":"agent"`) || !strings.Contains(out.String(), "agent stopped") {
		t.Errorf("logs: %s", out.String())
	}
}
