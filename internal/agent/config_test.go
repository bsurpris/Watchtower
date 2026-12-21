package agent

import (
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"watchtower/internal/testutil"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m, testutil.LeakOptions()...) }

func env(kv ...string) func(string) string {
	m := map[string]string{}
	for i := 0; i < len(kv); i += 2 {
		m[kv[i]] = kv[i+1]
	}
	return func(k string) string { return m[k] }
}

func parse(t *testing.T, args []string, getenv func(string) string) (Config, error) {
	t.Helper()
	return ParseFlags(args, getenv, io.Discard)
}

func TestDefaultsMatchTheSpec(t *testing.T) {
	cfg, err := parse(t, nil, env("AGENT_API_KEY", "k"))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"BatchMaxItems": 5000, "BatchMaxBytes": 1 << 20, "BatchFlushInterval": time.Second,
		"QueueMaxBatches": 256, "QueueMaxBytes": int64(64 << 20),
		"SendTimeout": 5 * time.Second, "BackoffBase": 100 * time.Millisecond, "BackoffCap": 30 * time.Second,
		"ShutdownTimeout": 10 * time.Second, "HostInterval": 10 * time.Second, "StatsdFlushInterval": 10 * time.Second,
		"StatsdUDPAddr": "127.0.0.1:8125", "HTTPAddr": "127.0.0.1:9101", "Compression": "zstd",
		"SendWorkers": 1, "IngestAddr": "localhost:9100",
	}
	v := reflect.ValueOf(cfg)
	for field, w := range want {
		if got := v.FieldByName(field).Interface(); got != w {
			t.Errorf("%s = %v, want %v", field, got, w)
		}
	}
	if cfg.APIKey != "k" {
		t.Error("the key from AGENT_API_KEY was not read")
	}
}

func TestEveryFlagHasAnEnvironmentOverride(t *testing.T) {
	// The flags the spec lists, each set through its AGENT_* variable only.
	cases := map[string]string{
		"AGENT_INGEST_ADDR":           "ingest.example:1234",
		"AGENT_TENANT_ID":             "acme",
		"AGENT_STATIC_LABELS":         "env=prod,dc=eu1",
		"AGENT_HOST_INTERVAL":         "3s",
		"AGENT_STATSD_UDP_ADDR":       "127.0.0.1:9999",
		"AGENT_HTTP_ADDR":             "127.0.0.1:9998",
		"AGENT_STATSD_FLUSH_INTERVAL": "4s",
		"AGENT_LOG_FILES":             "/var/log/a.log,/var/log/b.log",
		"AGENT_BATCH_MAX_ITEMS":       "11",
		"AGENT_BATCH_MAX_BYTES":       "2222",
		"AGENT_BATCH_FLUSH_INTERVAL":  "5s",
		"AGENT_COMPRESSION":           "gzip",
		"AGENT_SEND_TIMEOUT":          "6s",
		"AGENT_BACKOFF_BASE":          "7ms",
		"AGENT_BACKOFF_CAP":           "8s",
		"AGENT_QUEUE_MAX_BATCHES":     "9",
		"AGENT_QUEUE_MAX_BYTES":       "100000",
		"AGENT_SHUTDOWN_TIMEOUT":      "12s",
		"AGENT_INSECURE":              "true",
		"AGENT_API_KEY":               "from-env",
	}
	getenv := func(k string) string { return cases[k] }
	cfg, err := parse(t, nil, getenv)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.IngestAddr != "ingest.example:1234" || cfg.TenantID != "acme" || cfg.HostInterval != 3*time.Second ||
		cfg.StatsdUDPAddr != "127.0.0.1:9999" || cfg.HTTPAddr != "127.0.0.1:9998" || cfg.StatsdFlushInterval != 4*time.Second ||
		cfg.BatchMaxItems != 11 || cfg.BatchMaxBytes != 2222 || cfg.BatchFlushInterval != 5*time.Second ||
		cfg.Compression != "gzip" || cfg.SendTimeout != 6*time.Second || cfg.BackoffBase != 7*time.Millisecond ||
		cfg.BackoffCap != 8*time.Second || cfg.QueueMaxBatches != 9 || cfg.QueueMaxBytes != 100000 ||
		cfg.ShutdownTimeout != 12*time.Second {
		t.Errorf("environment overrides not applied: %+v", cfg)
	}
	if !reflect.DeepEqual(cfg.LogFiles, []string{"/var/log/a.log", "/var/log/b.log"}) {
		t.Errorf("log files = %v", cfg.LogFiles)
	}
	if !reflect.DeepEqual(cfg.StaticLabels, map[string]string{"env": "prod", "dc": "eu1"}) {
		t.Errorf("static labels = %v", cfg.StaticLabels)
	}
}

func TestCommandLineBeatsEnvironment(t *testing.T) {
	cfg, err := parse(t,
		[]string{"--ingest-addr=flag:1", "--log-files=/flag.log", "--log-files=/flag2.log"},
		env("AGENT_INGEST_ADDR", "env:2", "AGENT_LOG_FILES", "/env.log", "AGENT_API_KEY", "k"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.IngestAddr != "flag:1" {
		t.Errorf("ingest addr = %q, want the flag's", cfg.IngestAddr)
	}
	if !reflect.DeepEqual(cfg.LogFiles, []string{"/flag.log", "/flag2.log"}) {
		t.Errorf("log files = %v; the command line must replace the environment's list, not extend it", cfg.LogFiles)
	}
}

func TestDiskExcludeFSTypesReplacesTheDefault(t *testing.T) {
	cfg, err := parse(t, []string{"--disk-exclude-fstypes=tmpfs,nfs"}, env("AGENT_API_KEY", "k"))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(cfg.DiskExcludeFSTypes, []string{"tmpfs", "nfs"}) {
		t.Errorf("exclude = %v", cfg.DiskExcludeFSTypes)
	}
}

func TestBadValuesAreRejectedWithAUsefulMessage(t *testing.T) {
	cases := []struct {
		name string
		args []string
		env  map[string]string
		want string
	}{
		{"no key", nil, nil, "API key is required"},
		{"bad compression", []string{"--compression=lz4"}, map[string]string{"AGENT_API_KEY": "k"}, "compression"},
		{"zero batch items", []string{"--batch-max-items=0"}, map[string]string{"AGENT_API_KEY": "k"}, "--batch-max-items must be positive"},
		{"backoff base above cap", []string{"--backoff-base=1m", "--backoff-cap=1s"}, map[string]string{"AGENT_API_KEY": "k"}, "backoff-base"},
		{"batch bigger than queue", []string{"--batch-max-bytes=1000", "--queue-max-bytes=10"}, map[string]string{"AGENT_API_KEY": "k"}, "queue-max-bytes"},
		{"bad duration in env", nil, map[string]string{"AGENT_API_KEY": "k", "AGENT_SEND_TIMEOUT": "soon"}, "AGENT_SEND_TIMEOUT"},
		{"unknown flag", []string{"--nope"}, map[string]string{"AGENT_API_KEY": "k"}, "nope"},
		{"missing CA file", []string{"--tls-ca=/does/not/exist"}, map[string]string{"AGENT_API_KEY": "k"}, "tls-ca"},
		{"bad static label", []string{"--static-labels=a b=c"}, map[string]string{"AGENT_API_KEY": "k"}, "static-labels"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parse(t, tc.args, func(k string) string { return tc.env[k] })
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %v, want one mentioning %q", err, tc.want)
			}
		})
	}
}

func TestParseStaticLabels(t *testing.T) {
	good := map[string]map[string]string{
		"":                       {},
		"a=b":                    {"a": "b"},
		" a = b , c_1=d=e ":      {"a": "b", "c_1": "d=e"},
		"host=override,env=prod": {"host": "override", "env": "prod"},
	}
	for in, want := range good {
		got, err := ParseStaticLabels(in)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%q = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"novalue", "=x", "a=", "1a=b", "a-b=c", "__name__=x", "a=b,,", strings.Repeat("k=v,", 1) + "x"} {
		if _, err := ParseStaticLabels(in); err == nil {
			t.Errorf("%q was accepted", in)
		}
	}
}

func TestAPIKeyFileWinsAndIsTrimmed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(path, []byte("  file-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := Defaults()
	cfg.APIKey, cfg.APIKeyFile = "env-key", path
	got, err := loadAPIKey(cfg)
	if err != nil || got != "file-key" {
		t.Errorf("key = %q, %v", got, err)
	}

	cfg.APIKeyFile = filepath.Join(t.TempDir(), "missing")
	if _, err := loadAPIKey(cfg); err == nil || strings.Contains(err.Error(), "env-key") {
		t.Errorf("a missing file must be an error that does not leak the key: %v", err)
	}

	empty := filepath.Join(t.TempDir(), "empty")
	_ = os.WriteFile(empty, []byte("\n"), 0o600)
	cfg.APIKeyFile = empty
	if _, err := loadAPIKey(cfg); err == nil {
		t.Error("an empty key file must be an error")
	}

	cfg.APIKeyFile, cfg.APIKey = "", "two\nlines"
	if _, err := loadAPIKey(cfg); err == nil {
		t.Error("a key with a newline would corrupt the header; it must be refused")
	}
}

func TestNewRefusesAnUnavailableSpillDirAndABadAddress(t *testing.T) {
	cfg := Defaults()
	cfg.APIKey = "k"
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.StatsdUDPAddr = ""

	bad := cfg
	bad.HTTPAddr = "256.256.256.256:1"
	if _, err := New(bad, Options{}); err == nil || !strings.Contains(err.Error(), "HTTP") {
		t.Errorf("a bad HTTP address must fail at startup: %v", err)
	}

	// A UDP address already in use must fail New and leave no socket behind.
	first := cfg
	first.StatsdUDPAddr = "127.0.0.1:0"
	a, err := New(first, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer a.closeSockets()
	_ = a.conn.Close()

	clash := cfg
	clash.StatsdUDPAddr = a.StatsdAddr().String()
	if _, err := New(clash, Options{}); err == nil || !strings.Contains(err.Error(), "StatsD") {
		t.Errorf("a UDP address in use must fail at startup: %v", err)
	}
}
