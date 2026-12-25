package storaged

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"watchtower/internal/clock"
	"watchtower/internal/ratelog"
	"watchtower/pkg/tsdb"
	metricsv1 "watchtower/proto/metrics/v1"
	storagev1 "watchtower/proto/storage/v1"
)

// A response message is sent once it holds about this much, well under the 4 MiB a
// gRPC client accepts by default.
const (
	maxMessageBytes = 1 << 20
	sampleBytes     = 24 // at most, encoded
)

// engine is the part of tsdb.DB the server uses.
type engine interface {
	Append(ctx context.Context, tenant string, series []tsdb.Series) (tsdb.Appended, error)
	Select(ctx context.Context, tenant string, labels []tsdb.Label, start, end int64, fn func(tsdb.Series) error) error
	Stats() tsdb.Stats
}

type server struct {
	storagev1.UnimplementedStorageServiceServer
	db       engine
	log      *slog.Logger
	rl       *ratelog.Limiter
	received prometheus.Counter

	// failed gets the error after which the engine takes no more writes.
	failed   chan error
	failOnce sync.Once
}

func newServer(db engine, log *slog.Logger, reg prometheus.Registerer) *server {
	s := &server{
		db:  db,
		log: log,
		rl:  ratelog.New(clock.Real{}, 10*time.Second),
		received: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "storaged_samples_received_total",
			Help: "Samples received through Write, repeats and failed writes included.",
		}),
		failed: make(chan error, 1),
	}
	reg.MustRegister(s.received, statsCollector{db})
	return s
}

// Write stores a batch. A series or sample that can never be stored is skipped and
// counted, because the worker drops the whole write when it is refused.
func (s *server) Write(ctx context.Context, req *storagev1.WriteRequest) (*storagev1.WriteResponse, error) {
	batch := req.GetBatch()
	if batch == nil {
		return nil, status.Error(codes.InvalidArgument, "batch is required")
	}
	if batch.GetTenantId() == "" {
		return nil, status.Error(codes.InvalidArgument, "tenant_id is required")
	}

	series := make([]tsdb.Series, len(batch.GetSeries()))
	n := 0
	for i, in := range batch.GetSeries() {
		series[i] = fromProto(in)
		n += len(series[i].Samples)
	}
	s.received.Add(float64(n))

	res, err := s.db.Append(ctx, batch.GetTenantId(), series)
	if err != nil {
		if errors.Is(err, tsdb.ErrFailed) {
			s.failOnce.Do(func() { s.failed <- err })
		}
		if s.rl.Allow("write") {
			s.log.Error("write failed", "tenant", batch.GetTenantId(), "err", err)
		}
		return nil, statusOf(err, codes.Unavailable)
	}
	if lost := res.Invalid + res.TooOld + res.TooNew; lost > 0 && s.rl.Allow("refused") {
		s.log.Warn("skipped samples that can never be stored", "tenant", batch.GetTenantId(),
			"invalid_series", res.Invalid, "too_old", res.TooOld, "too_new", res.TooNew, "first_invalid", res.InvalidErr)
	}
	return &storagev1.WriteResponse{}, nil
}

// Select streams what the engine finds, one series at a time.
func (s *server) Select(req *storagev1.SelectRequest, stream grpc.ServerStreamingServer[storagev1.SelectResponse]) error {
	if req.GetTenantId() == "" {
		return status.Error(codes.InvalidArgument, "tenant_id is required")
	}
	if req.GetStartMs() > req.GetEndMs() {
		return status.Error(codes.InvalidArgument, "start_ms is after end_ms")
	}
	labels := make([]tsdb.Label, len(req.GetMatchers()))
	for i, m := range req.GetMatchers() {
		if m.GetName() == "" || m.GetValue() == "" {
			return status.Error(codes.InvalidArgument, "a matcher needs a name and a value")
		}
		labels[i] = tsdb.Label{Name: m.GetName(), Value: m.GetValue()}
	}

	msg, size := &storagev1.SelectResponse{}, 0
	flush := func() error {
		if len(msg.Series) == 0 {
			return nil
		}
		err := stream.Send(msg)
		msg, size = &storagev1.SelectResponse{}, 0
		return err
	}
	err := s.db.Select(stream.Context(), req.GetTenantId(), labels, req.GetStartMs(), req.GetEndMs(), func(sr tsdb.Series) error {
		labelBytes := 0
		for _, l := range sr.Labels {
			labelBytes += len(l.Name) + len(l.Value) + 8
		}
		for samples := sr.Samples; len(samples) > 0; {
			room := (maxMessageBytes - size - labelBytes) / sampleBytes
			if room <= 0 && len(msg.Series) > 0 {
				if err := flush(); err != nil {
					return err
				}
				continue
			}
			n := min(max(room, 1), len(samples))
			msg.Series = append(msg.Series, toProto(sr.Labels, samples[:n]))
			size += labelBytes + n*sampleBytes
			samples = samples[n:]
		}
		return nil
	})
	if err == nil {
		err = flush()
	}
	if err == nil {
		return nil
	}
	if stream.Context().Err() == nil && s.rl.Allow("select") {
		s.log.Error("select failed", "tenant", req.GetTenantId(), "err", err)
	}
	return statusOf(err, codes.Internal)
}

// statusOf turns an error of the engine or the stream into a gRPC status.
func statusOf(err error, other codes.Code) error {
	if _, ok := status.FromError(err); ok {
		return err
	}
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	case errors.Is(err, tsdb.ErrClosed):
		other = codes.Unavailable
	case errors.Is(err, tsdb.ErrCorrupt):
		other = codes.DataLoss
	}
	return status.Error(other, err.Error())
}

func fromProto(in *metricsv1.TimeSeries) tsdb.Series {
	out := tsdb.Series{
		Labels:  make([]tsdb.Label, 0, len(in.GetLabels())+1),
		Samples: make([]tsdb.Sample, len(in.GetSamples())),
	}
	// "__name__" sorts before anything in lower case, so this is usually in order.
	out.Labels = append(out.Labels, tsdb.Label{Name: tsdb.MetricName, Value: in.GetMetric()})
	for _, l := range in.GetLabels() {
		out.Labels = append(out.Labels, tsdb.Label{Name: l.GetName(), Value: l.GetValue()})
	}
	for i, smp := range in.GetSamples() {
		out.Samples[i] = tsdb.Sample{T: smp.GetTimestampMs(), V: smp.GetValue()}
	}
	return out
}

func toProto(labels []tsdb.Label, samples []tsdb.Sample) *metricsv1.TimeSeries {
	out := &metricsv1.TimeSeries{Samples: make([]*metricsv1.Sample, len(samples))}
	for _, l := range labels {
		if l.Name == tsdb.MetricName {
			out.Metric = l.Value
		} else {
			out.Labels = append(out.Labels, &metricsv1.Label{Name: l.Name, Value: l.Value})
		}
	}
	values := make([]metricsv1.Sample, len(samples)) // one allocation for all of them
	for i, smp := range samples {
		values[i].TimestampMs, values[i].Value = smp.T, smp.V
		out.Samples[i] = &values[i]
	}
	return out
}

// statsCollector exports the engine's numbers, read once per scrape.
type statsCollector struct{ db engine }

func desc(name, help string, labels ...string) *prometheus.Desc {
	return prometheus.NewDesc("storaged_"+name, help, labels, nil)
}

var (
	descStored  = desc("samples_stored_total", "Samples written to disk.")
	descDropped = desc("samples_dropped_total", "Samples not stored. not_newer: no newer than the series' last one, "+
		"normally a repeat. too_old: past the retention. too_new: too far ahead of the clock. invalid_series: bad labels.", "reason")
	descCorrupt = desc("corrupt_total", "Damage found. wal_record: a stretch of log skipped at startup. "+
		"segment: a file set aside at startup. chunk: a query that hit a bad chunk.", "kind")
	descMaintenance  = desc("maintenance_errors_total", "Failed attempts to write a segment or delete a file.")
	descSeries       = desc("series", "Series known.")
	descHeadBlocks   = desc("head_blocks", "Windows held in memory.")
	descHeadSamples  = desc("head_samples", "Samples held in memory.")
	descSegments     = desc("segments", "Segment files.")
	descSegmentBytes = desc("segment_bytes", "Size of the segment files.")
	descWALFiles     = desc("wal_files", "Write-ahead log files.")
	descWALBytes     = desc("wal_bytes", "Size of the write-ahead log.")
)

func (c statsCollector) Describe(ch chan<- *prometheus.Desc) { prometheus.DescribeByCollect(c, ch) }

func (c statsCollector) Collect(ch chan<- prometheus.Metric) {
	st := c.db.Stats()
	counter := func(d *prometheus.Desc, v int64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, float64(v), labels...)
	}
	gauge := func(d *prometheus.Desc, v int64) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, float64(v))
	}
	counter(descStored, st.Stored)
	counter(descDropped, st.NotNewer, "not_newer")
	counter(descDropped, st.TooOld, "too_old")
	counter(descDropped, st.TooNew, "too_new")
	counter(descDropped, st.Invalid, "invalid_series")
	counter(descCorrupt, st.CorruptWALRecords, "wal_record")
	counter(descCorrupt, st.CorruptSegments, "segment")
	counter(descCorrupt, st.CorruptChunks, "chunk")
	counter(descMaintenance, st.MaintenanceErrors)
	gauge(descSeries, int64(st.Series))
	gauge(descHeadBlocks, int64(st.HeadBlocks))
	gauge(descHeadSamples, int64(st.HeadSamples))
	gauge(descSegments, int64(st.Segments))
	gauge(descSegmentBytes, st.SegmentBytes)
	gauge(descWALFiles, int64(st.WALFiles))
	gauge(descWALBytes, st.WALBytes)
}
