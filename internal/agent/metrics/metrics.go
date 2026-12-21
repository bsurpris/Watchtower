// Package metrics holds the agent's Prometheus metrics, so the pipeline stages
// can share them without importing each other.
package metrics

import "github.com/prometheus/client_golang/prometheus"

// Metrics is every metric the agent exports.
type Metrics struct {
	ItemsCollected    *prometheus.CounterVec // kind, source: accepted into the pipeline
	BatchesSent       prometheus.Counter
	SentItems         *prometheus.CounterVec // kind: items in batches ingest acknowledged
	SendAttempts      *prometheus.CounterVec // code
	SendDuration      prometheus.Histogram
	Retries           *prometheus.CounterVec // code
	QueueBatches      prometheus.Gauge
	QueueBytes        prometheus.Gauge
	DroppedBatches    *prometheus.CounterVec // reason
	DroppedItems      *prometheus.CounterVec // kind, reason
	RejectedItems     *prometheus.CounterVec // kind: dropped by ingest's validation
	StatsdParseErrors prometheus.Counter
	StatsdDropped     *prometheus.CounterVec // reason
	LogLinesRead      *prometheus.CounterVec // source
	LogLinesTruncated *prometheus.CounterVec // source

	// Disk spill (only moves when --spill-dir is set).
	SpillBatches    prometheus.Gauge
	SpillBytes      prometheus.Gauge
	SpilledBatches  *prometheus.CounterVec // reason: overflow, shutdown
	ReplayedBatches prometheus.Counter
}

// Item kinds, as used in the kind label.
const (
	KindSample = "sample"
	KindLog    = "log"
)

// New creates the metrics and registers them with reg.
func New(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		ItemsCollected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "agent_items_collected_total", Help: "Samples and log lines accepted into the pipeline.",
		}, []string{"kind", "source"}),
		BatchesSent: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "agent_batches_sent_total", Help: "Batches ingest acknowledged.",
		}),
		SentItems: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "agent_sent_items_total", Help: "Items in batches ingest acknowledged, including any it rejected.",
		}, []string{"kind"}),
		SendAttempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "agent_send_attempts_total", Help: "Write calls by gRPC code.",
		}, []string{"code"}),
		SendDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "agent_send_duration_seconds", Help: "Duration of one Write attempt.",
			Buckets: prometheus.DefBuckets,
		}),
		Retries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "agent_retries_total", Help: "Retries by the gRPC code that caused them.",
		}, []string{"code"}),
		QueueBatches: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "agent_queue_batches", Help: "Batches waiting in the queue.",
		}),
		QueueBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "agent_queue_bytes", Help: "Encoded size of the batches waiting in the queue.",
		}),
		DroppedBatches: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "agent_dropped_batches_total", Help: "Batches the agent gave up on, by reason.",
		}, []string{"reason"}),
		DroppedItems: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "agent_dropped_items_total", Help: "Items the agent gave up on, by kind and reason.",
		}, []string{"kind", "reason"}),
		RejectedItems: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "agent_rejected_items_total", Help: "Items ingest dropped in validation.",
		}, []string{"kind"}),
		StatsdParseErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "agent_statsd_parse_errors_total", Help: "StatsD lines that could not be parsed.",
		}),
		StatsdDropped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "agent_statsd_dropped_total", Help: "StatsD metrics dropped before aggregation, by reason.",
		}, []string{"reason"}),
		LogLinesRead: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "agent_log_lines_read_total", Help: "Lines read from tailed files.",
		}, []string{"source"}),
		LogLinesTruncated: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "agent_log_lines_truncated_total", Help: "Log lines cut to the maximum line length.",
		}, []string{"source"}),
		SpillBatches: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "agent_spill_batches", Help: "Batches waiting on disk in the spill directory.",
		}),
		SpillBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "agent_spill_bytes", Help: "Size of the batches waiting on disk.",
		}),
		SpilledBatches: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "agent_spilled_batches_total", Help: "Batches written to disk instead of being dropped, by reason.",
		}, []string{"reason"}),
		ReplayedBatches: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "agent_replayed_batches_total", Help: "Batches read back from disk to be sent.",
		}),
	}
	reg.MustRegister(m.ItemsCollected, m.BatchesSent, m.SentItems, m.SendAttempts, m.SendDuration,
		m.Retries, m.QueueBatches, m.QueueBytes, m.DroppedBatches, m.DroppedItems, m.RejectedItems,
		m.StatsdParseErrors, m.StatsdDropped, m.LogLinesRead, m.LogLinesTruncated,
		m.SpillBatches, m.SpillBytes, m.SpilledBatches, m.ReplayedBatches)
	return m
}

// DropBatch counts one batch, and the items in it, as given up on.
func (m *Metrics) DropBatch(reason string, samples, logs int) {
	m.DroppedBatches.WithLabelValues(reason).Inc()
	m.DroppedItems.WithLabelValues(KindSample, reason).Add(float64(samples))
	m.DroppedItems.WithLabelValues(KindLog, reason).Add(float64(logs))
}
