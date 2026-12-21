package main

import (
	"bytes"
	"context"
	"net"
	"strings"
	"sync"
	"testing"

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

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func noEnv(string) string { return "" }

func TestRunRefusesBadArguments(t *testing.T) {
	cases := map[string][]string{
		"unknown mode":         {"--mode=sideways"},
		"direct without a key": {"--mode=direct"},
		"missing key file":     {"--mode=direct", "--api-key-file=/does/not/exist"},
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			if err := run(context.Background(), args, noEnv, &lockedBuffer{}); err == nil {
				t.Error("expected an error")
			}
		})
	}
}

func TestStatsdModeRunsForItsDurationAndReports(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	out := &lockedBuffer{}
	err = run(context.Background(), []string{
		"--mode=statsd", "--statsd-addr=" + pc.LocalAddr().String(), "--rate=500",
		"--duration=700ms", "--report-interval=200ms", "--name=test",
	}, noEnv, out)
	if err != nil {
		t.Fatal(err)
	}
	logs := out.String()
	for _, want := range []string{`"msg":"load started"`, `"msg":"progress"`, `"msg":"load finished"`, `"name":"test"`} {
		if !strings.Contains(logs, want) {
			t.Errorf("log lacks %s:\n%s", want, logs)
		}
	}
}
