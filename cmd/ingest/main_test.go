package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"

	"watchtower/internal/ingest/auth"
	"watchtower/internal/testutil"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m, testutil.LeakOptions()...) }

func TestHashKey(t *testing.T) {
	want := auth.HashKey("secret")

	var out bytes.Buffer
	if err := hashKey([]string{"secret"}, nil, &out); err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(out.String()) != want {
		t.Errorf("from argument: %q", out.String())
	}

	out.Reset()
	if err := hashKey(nil, strings.NewReader("secret\n"), &out); err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(out.String()) != want {
		t.Errorf("from stdin: %q", out.String())
	}

	for _, args := range [][]string{{"a", "b"}, {""}} {
		if err := hashKey(args, strings.NewReader(""), &out); err == nil {
			t.Errorf("hashKey(%q) should fail", args)
		}
	}
}

func writeTenants(t *testing.T, burst int) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "tenants.yaml")
	data := fmt.Sprintf("tenants:\n  %s:\n    id: acme\n    samples_per_sec: 100\n    burst: %d\n", auth.HashKey("k"), burst)
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// lockedBuffer is a bytes.Buffer that the server can write while the test reads.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// The shipped tenants file must load with ingest's default limits, and its
// documented demo keys must map to the tenants the README and demo refer to.
func TestShippedTenantsFile(t *testing.T) {
	store, err := auth.Load("../../configs/tenants.yaml", 10000)
	if err != nil {
		t.Fatal(err)
	}
	for key, id := range map[string]string{"acme-demo-key": "acme", "tiny-demo-key": "tiny"} {
		tenant, ok := store.Lookup(key)
		if !ok || tenant.ID != id {
			t.Errorf("key %q -> %+v, %v; want tenant %q", key, tenant, ok, id)
		}
	}
}

func TestRunStartsAndStopsOnCancel(t *testing.T) {
	path := writeTenants(t, 20000)
	ctx, cancel := context.WithCancel(context.Background())
	logs := &lockedBuffer{}
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, []string{"--tenants", path, "--grpc-addr", "127.0.0.1:0", "--http-addr", "127.0.0.1:0"}, logs)
	}()

	testutil.Eventually(t, 5*time.Second, func() bool { return strings.Contains(logs.String(), "ingest started") }, "ingest should log that it started")
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("run = %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run did not return after cancel")
	}
}

func TestRunRejectsBadConfig(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"missing tenants file", []string{"--tenants", "/nonexistent/tenants.yaml"}, "no such file"},
		{"burst below max items", []string{"--tenants", writeTenants(t, 10)}, "below max_items_per_request"},
		{"bad log level", []string{"--tenants", writeTenants(t, 20000), "--log-level", "loud"}, "log-level"},
		{"unknown flag", []string{"--nope"}, "nope"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := run(context.Background(), append(tt.args, "--grpc-addr", "127.0.0.1:0", "--http-addr", "127.0.0.1:0"), &bytes.Buffer{})
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("err = %v, want it to contain %q", err, tt.want)
			}
		})
	}
}
