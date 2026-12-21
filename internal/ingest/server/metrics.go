package server

import "github.com/prometheus/client_golang/prometheus"

// metrics are ingest's own Prometheus metrics. A tenant label is affordable at
// this scale; revisit it if the tenant count grows into the thousands.
type metrics struct {
	requests        *prometheus.CounterVec
	duration        prometheus.Histogram
	requestBytes    prometheus.Histogram
	accepted        *prometheus.CounterVec
	rejected        *prometheus.CounterVec
	throttledReqs   *prometheus.CounterVec
	throttledItems  *prometheus.CounterVec
	dedupHits       *prometheus.CounterVec
	produceDuration prometheus.Histogram
	produceErrors   prometheus.Counter
}

func newMetrics(reg prometheus.Registerer) *metrics {
	m := &metrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ingest_requests_total", Help: "Write requests by tenant and gRPC code.",
		}, []string{"tenant", "code"}),
		duration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "ingest_request_duration_seconds", Help: "Write request duration.",
			Buckets: prometheus.DefBuckets,
		}),
		requestBytes: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "ingest_request_bytes", Help: "Size of Write requests after decompression.",
			Buckets: prometheus.ExponentialBuckets(256, 4, 10),
		}),
		accepted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ingest_accepted_items_total", Help: "Items accepted and acknowledged.",
		}, []string{"tenant", "kind"}),
		rejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ingest_rejected_items_total", Help: "Items dropped by validation.",
		}, []string{"tenant", "kind", "reason"}),
		throttledReqs: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ingest_throttled_requests_total", Help: "Requests refused by the tenant rate limit.",
		}, []string{"tenant"}),
		throttledItems: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ingest_throttled_items_total", Help: "Items in requests refused by the tenant rate limit.",
		}, []string{"tenant"}),
		dedupHits: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ingest_dedup_hits_total", Help: "Batches skipped because their batch_id was seen recently.",
		}, []string{"tenant"}),
		produceDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "ingest_produce_duration_seconds", Help: "Time spent in the sink.",
			Buckets: prometheus.DefBuckets,
		}),
		produceErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ingest_produce_errors_total", Help: "Sink failures.",
		}),
	}
	reg.MustRegister(m.requests, m.duration, m.requestBytes, m.accepted, m.rejected,
		m.throttledReqs, m.throttledItems, m.dedupHits, m.produceDuration, m.produceErrors)
	return m
}
