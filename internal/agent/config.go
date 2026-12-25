// Package agent wires the collectors, batcher, queue and sender into one agent
// and runs its shutdown sequence.
package agent

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"time"

	"watchtower/internal/agent/collect"
	"watchtower/internal/agent/sender"
)

// Config is the agent's configuration. Every field has a command-line flag, and
// every flag has an AGENT_* environment override (see EnvName). A flag given on
// the command line wins over the environment, which wins over the default.
//
// Never log a Config as a whole: it holds the API key.
type Config struct {
	IngestAddr string
	APIKeyFile string
	// APIKey is the key itself. It comes from the AGENT_API_KEY environment
	// variable, or from APIKeyFile when New reads it.
	APIKey       string
	TenantID     string // advisory: ingest takes the tenant from the key
	StaticLabels map[string]string

	HostInterval       time.Duration
	DiskExcludeFSTypes []string

	StatsdUDPAddr       string // empty disables UDP
	StatsdFlushInterval time.Duration
	StatsdMaxSeries     int

	HTTPAddr        string
	LogFiles        []string
	LogMaxLineBytes int  // longer lines are cut and labelled truncated="true"
	LogPoll         bool // poll for changes instead of using inotify/kqueue

	BatchMaxItems      int
	BatchMaxBytes      int
	BatchFlushInterval time.Duration

	Compression string
	SendTimeout time.Duration
	SendWorkers int
	BackoffBase time.Duration
	BackoffCap  time.Duration

	QueueMaxBatches int
	QueueMaxBytes   int64
	SpillDir        string
	SpillMaxBytes   int64 // size cap of the spill directory

	ShutdownTimeout time.Duration

	TLSCA    string
	Insecure bool

	LogLevel string
}

// Defaults returns the default configuration.
func Defaults() Config {
	return Config{
		IngestAddr:          "localhost:9100",
		HostInterval:        10 * time.Second,
		DiskExcludeFSTypes:  collect.DefaultExcludeFSTypes,
		StatsdUDPAddr:       "127.0.0.1:8125",
		StatsdFlushInterval: 10 * time.Second,
		StatsdMaxSeries:     10000,
		HTTPAddr:            "127.0.0.1:9101",
		LogMaxLineBytes:     64 << 10,
		BatchMaxItems:       5000,
		BatchMaxBytes:       1 << 20,
		BatchFlushInterval:  time.Second,
		Compression:         sender.CompressionZstd,
		SendTimeout:         5 * time.Second,
		SendWorkers:         1,
		BackoffBase:         100 * time.Millisecond,
		BackoffCap:          30 * time.Second,
		QueueMaxBatches:     256,
		QueueMaxBytes:       64 << 20,
		SpillMaxBytes:       1 << 30,
		ShutdownTimeout:     10 * time.Second,
		Insecure:            true,
		LogLevel:            "info",
	}
}

// EnvName is the environment variable that overrides a flag: --ingest-addr is
// AGENT_INGEST_ADDR.
func EnvName(flagName string) string {
	return "AGENT_" + strings.ToUpper(strings.ReplaceAll(flagName, "-", "_"))
}

// listFlag is a string-slice flag: repeatable, and each use may be comma-separated.
type listFlag struct{ dst *[]string }

func (l listFlag) String() string {
	if l.dst == nil {
		return ""
	}
	return strings.Join(*l.dst, ",")
}

func (l listFlag) Set(s string) error {
	for _, part := range strings.Split(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			*l.dst = append(*l.dst, part)
		}
	}
	return nil
}

// replacingListFlag is a list flag whose first Set replaces the default instead
// of appending to it, for flags whose default list is not empty.
type replacingListFlag struct {
	dst  *[]string
	used bool
}

func (l *replacingListFlag) String() string {
	if l.dst == nil {
		return ""
	}
	return strings.Join(*l.dst, ",")
}

func (l *replacingListFlag) Set(s string) error {
	if !l.used {
		*l.dst = nil
		l.used = true
	}
	return listFlag{l.dst}.Set(s)
}

// ParseFlags builds a Config from command-line arguments and the environment.
// getenv is os.Getenv in production. Usage and flag errors go to errOut.
func ParseFlags(args []string, getenv func(string) string, errOut io.Writer) (Config, error) {
	cfg := Defaults()
	fs := flag.NewFlagSet("agent", flag.ContinueOnError)
	fs.SetOutput(errOut)

	var staticLabels string
	fs.StringVar(&cfg.IngestAddr, "ingest-addr", cfg.IngestAddr, "ingest gRPC address")
	fs.StringVar(&cfg.APIKeyFile, "api-key-file", "", "file holding the API key (or set AGENT_API_KEY)")
	fs.StringVar(&cfg.TenantID, "tenant-id", "", "tenant id sent with each batch; advisory, ingest uses the API key's tenant")
	fs.StringVar(&staticLabels, "static-labels", "", "labels added to everything, as k=v,k2=v2 (a `host` label here replaces the hostname)")
	fs.DurationVar(&cfg.HostInterval, "host-interval", cfg.HostInterval, "how often to collect host metrics")
	fs.Var(&replacingListFlag{dst: &cfg.DiskExcludeFSTypes}, "disk-exclude-fstypes", "filesystem types to skip in disk metrics, comma-separated (replaces the default list)")
	fs.StringVar(&cfg.StatsdUDPAddr, "statsd-udp-addr", cfg.StatsdUDPAddr, "UDP address for StatsD; empty disables it")
	fs.DurationVar(&cfg.StatsdFlushInterval, "statsd-flush-interval", cfg.StatsdFlushInterval, "StatsD aggregation interval")
	fs.IntVar(&cfg.StatsdMaxSeries, "statsd-max-series", cfg.StatsdMaxSeries, "most distinct StatsD series held at once")
	fs.StringVar(&cfg.HTTPAddr, "http-addr", cfg.HTTPAddr, "HTTP address for /metrics, /healthz and POST /v1/statsd")
	fs.Var(listFlag{dst: &cfg.LogFiles}, "log-files", "log files to tail; repeatable or comma-separated")
	fs.IntVar(&cfg.LogMaxLineBytes, "log-max-line-bytes", cfg.LogMaxLineBytes, "longest log line kept; longer lines are cut and labelled truncated=\"true\"")
	fs.BoolVar(&cfg.LogPoll, "log-poll", cfg.LogPoll, "poll log files for changes instead of using file-system events (for NFS and some container mounts)")
	fs.IntVar(&cfg.BatchMaxItems, "batch-max-items", cfg.BatchMaxItems, "seal a batch at this many samples plus log lines")
	fs.IntVar(&cfg.BatchMaxBytes, "batch-max-bytes", cfg.BatchMaxBytes, "seal a batch at about this many encoded bytes")
	fs.DurationVar(&cfg.BatchFlushInterval, "batch-flush-interval", cfg.BatchFlushInterval, "seal a non-empty batch at least this often")
	fs.StringVar(&cfg.Compression, "compression", cfg.Compression, "gzip, zstd or none")
	fs.DurationVar(&cfg.SendTimeout, "send-timeout", cfg.SendTimeout, "timeout of one send attempt")
	fs.IntVar(&cfg.SendWorkers, "send-workers", cfg.SendWorkers, "concurrent senders; keep at 1, since more can deliver batches out of order")
	fs.DurationVar(&cfg.BackoffBase, "backoff-base", cfg.BackoffBase, "first retry delay ceiling")
	fs.DurationVar(&cfg.BackoffCap, "backoff-cap", cfg.BackoffCap, "longest retry delay")
	fs.IntVar(&cfg.QueueMaxBatches, "queue-max-batches", cfg.QueueMaxBatches, "batches the queue holds before dropping the oldest")
	fs.Int64Var(&cfg.QueueMaxBytes, "queue-max-bytes", cfg.QueueMaxBytes, "bytes the queue holds before dropping the oldest")
	fs.StringVar(&cfg.SpillDir, "spill-dir", "", "directory where batches go instead of being dropped when the queue overflows or they are unsent at shutdown, and are replayed from; empty disables spill")
	fs.Int64Var(&cfg.SpillMaxBytes, "spill-max-bytes", cfg.SpillMaxBytes, "size cap of the spill directory; the oldest batches are dropped to stay under it")
	fs.DurationVar(&cfg.ShutdownTimeout, "shutdown-timeout", cfg.ShutdownTimeout, "how long to keep sending after a stop signal")
	fs.StringVar(&cfg.TLSCA, "tls-ca", "", "CA bundle to verify ingest with; enables TLS (ingest has no TLS in Phase 1, this is a hook)")
	fs.BoolVar(&cfg.Insecure, "insecure", cfg.Insecure, "use plaintext gRPC; set false for TLS with the system roots")
	fs.StringVar(&cfg.LogLevel, "log-level", cfg.LogLevel, "debug, info, warn or error")

	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}

	// A flag given on the command line wins. For every flag it left alone, an
	// environment variable, if set, replaces the default. Doing it in this order
	// also means a list flag from the command line replaces the environment's
	// list instead of adding to it.
	given := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { given[f.Name] = true })
	var envErr error
	fs.VisitAll(func(f *flag.Flag) {
		if given[f.Name] {
			return
		}
		if v := getenv(EnvName(f.Name)); v != "" {
			if err := fs.Set(f.Name, v); err != nil && envErr == nil {
				envErr = fmt.Errorf("%s=%q: %w", EnvName(f.Name), v, err)
			}
		}
	})
	if envErr != nil {
		return Config{}, envErr
	}
	cfg.APIKey = strings.TrimSpace(getenv("AGENT_API_KEY"))

	labels, err := ParseStaticLabels(staticLabels)
	if err != nil {
		return Config{}, fmt.Errorf("--static-labels: %w", err)
	}
	cfg.StaticLabels = labels

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

var labelNameRE = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// ParseStaticLabels reads "k=v,k2=v2". Names and values must be acceptable to
// ingest, so that one bad label does not get every series rejected.
func ParseStaticLabels(s string) (map[string]string, error) {
	labels := map[string]string{}
	if strings.TrimSpace(s) == "" {
		return labels, nil
	}
	for _, pair := range strings.Split(s, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(pair), "=")
		k, v = strings.TrimSpace(k), strings.TrimSpace(v)
		switch {
		case !ok:
			return nil, fmt.Errorf("%q is not k=v", pair)
		case !labelNameRE.MatchString(k):
			return nil, fmt.Errorf("label name %q must match [a-zA-Z_][a-zA-Z0-9_]*", k)
		case k == "__name__":
			return nil, errors.New("__name__ is reserved")
		case v == "":
			return nil, fmt.Errorf("label %q has an empty value, which ingest rejects", k)
		case len(v) > 1024 || len(k) > 128:
			return nil, fmt.Errorf("label %q is too long", k)
		}
		labels[k] = v
	}
	if len(labels) > 20 {
		return nil, fmt.Errorf("%d static labels; ingest allows 30 labels per series in total", len(labels))
	}
	return labels, nil
}

// Validate checks that the settings make sense together.
func (c Config) Validate() error {
	positive := []struct {
		name string
		ok   bool
	}{
		{"--host-interval", c.HostInterval > 0},
		{"--log-max-line-bytes", c.LogMaxLineBytes > 0},
		{"--statsd-flush-interval", c.StatsdFlushInterval > 0},
		{"--statsd-max-series", c.StatsdMaxSeries > 0},
		{"--batch-max-items", c.BatchMaxItems > 0},
		{"--batch-max-bytes", c.BatchMaxBytes > 0},
		{"--batch-flush-interval", c.BatchFlushInterval > 0},
		{"--send-timeout", c.SendTimeout > 0},
		{"--send-workers", c.SendWorkers > 0},
		{"--backoff-base", c.BackoffBase > 0},
		{"--backoff-cap", c.BackoffCap > 0},
		{"--queue-max-batches", c.QueueMaxBatches > 0},
		{"--queue-max-bytes", c.QueueMaxBytes > 0},
		{"--shutdown-timeout", c.ShutdownTimeout > 0},
	}
	for _, p := range positive {
		if !p.ok {
			return fmt.Errorf("%s must be positive", p.name)
		}
	}
	if c.BackoffBase > c.BackoffCap {
		return fmt.Errorf("--backoff-base (%v) must not exceed --backoff-cap (%v)", c.BackoffBase, c.BackoffCap)
	}
	if c.SpillDir != "" && c.SpillMaxBytes <= 0 {
		return errors.New("--spill-max-bytes must be positive")
	}
	if int64(c.BatchMaxBytes) > c.QueueMaxBytes {
		return fmt.Errorf("--batch-max-bytes (%d) exceeds --queue-max-bytes (%d), so no batch would ever fit in the queue", c.BatchMaxBytes, c.QueueMaxBytes)
	}
	if _, err := sender.CallOptions(c.Compression); err != nil {
		return fmt.Errorf("--compression: %w", err)
	}
	if c.IngestAddr == "" {
		return errors.New("--ingest-addr is required")
	}
	if c.HTTPAddr == "" {
		return errors.New("--http-addr is required")
	}
	if c.TLSCA != "" {
		if _, err := os.Stat(c.TLSCA); err != nil {
			return fmt.Errorf("--tls-ca: %w", err)
		}
	}
	if c.APIKeyFile == "" && c.APIKey == "" {
		return errors.New("an API key is required: set --api-key-file or AGENT_API_KEY")
	}
	return nil
}
