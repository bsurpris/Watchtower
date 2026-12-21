package collect

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"

	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/disk"
	"github.com/shirou/gopsutil/v4/mem"

	"watchtower/internal/agent/item"
	"watchtower/internal/clock"
)

// DefaultExcludeFSTypes are pseudo and virtual filesystems that say nothing
// about how full the host's storage is.
var DefaultExcludeFSTypes = []string{
	"tmpfs", "devtmpfs", "devfs", "overlay", "squashfs", "proc", "sysfs", "cgroup", "cgroup2",
	"autofs", "nsfs", "debugfs", "tracefs", "securityfs", "pstore", "bpf", "configfs", "fusectl",
	"mqueue", "hugetlbfs", "binfmt_misc", "ramfs", "efivarfs", "selinuxfs", "rpc_pipefs", "nfsd",
	"devpts", "fuse.lxcfs",
}

// Source is the system calls the host collector needs, behind an interface so
// tests can supply numbers instead of reading the machine they run on.
type Source interface {
	// CPUPercent returns utilization, 0 to 100, since the previous call: overall
	// and per core. The first call has no previous reading to compare with.
	CPUPercent(ctx context.Context) (total float64, perCore []float64, err error)
	Memory(ctx context.Context) (*mem.VirtualMemoryStat, error)
	Partitions(ctx context.Context) ([]disk.PartitionStat, error)
	DiskUsage(ctx context.Context, mountpoint string) (*disk.UsageStat, error)
}

// SystemSource reads the real machine through gopsutil.
type SystemSource struct{}

func (SystemSource) CPUPercent(ctx context.Context) (float64, []float64, error) {
	// An interval of 0 means "the change since the last call", which never blocks.
	total, err := cpu.PercentWithContext(ctx, 0, false)
	if err != nil {
		return 0, nil, err
	}
	perCore, err := cpu.PercentWithContext(ctx, 0, true)
	if err != nil {
		return 0, nil, err
	}
	if len(total) == 0 {
		return 0, nil, errors.New("no cpu reading")
	}
	return total[0], perCore, nil
}

func (SystemSource) Memory(ctx context.Context) (*mem.VirtualMemoryStat, error) {
	return mem.VirtualMemoryWithContext(ctx)
}

func (SystemSource) Partitions(ctx context.Context) ([]disk.PartitionStat, error) {
	return disk.PartitionsWithContext(ctx, false)
}

func (SystemSource) DiskUsage(ctx context.Context, mountpoint string) (*disk.UsageStat, error) {
	return disk.UsageWithContext(ctx, mountpoint)
}

// HostConfig configures the host collector.
type HostConfig struct {
	Source Source // default SystemSource
	Clock  clock.Clock
	// Labels go on every point: normally host=<hostname> plus the static labels.
	Labels map[string]string
	// ExcludeFSTypes are filesystem types to skip. Default DefaultExcludeFSTypes.
	ExcludeFSTypes []string
}

// Host collects CPU, memory and disk metrics for the machine the agent runs on.
type Host struct {
	src     Source
	clock   clock.Clock
	labels  map[string]string
	exclude map[string]bool
	primed  bool // set once the first CPU reading, which is discarded, has been taken
}

func NewHost(cfg HostConfig) *Host {
	if cfg.Source == nil {
		cfg.Source = SystemSource{}
	}
	if cfg.Clock == nil {
		cfg.Clock = clock.Real{}
	}
	if cfg.ExcludeFSTypes == nil {
		cfg.ExcludeFSTypes = DefaultExcludeFSTypes
	}
	h := &Host{src: cfg.Source, clock: cfg.Clock, labels: cfg.Labels, exclude: make(map[string]bool)}
	for _, t := range cfg.ExcludeFSTypes {
		h.exclude[t] = true
	}
	return h
}

func (h *Host) Name() string { return "host" }

// Collect gathers CPU, memory and disk. A failure in one part is reported but
// does not stop the others.
func (h *Host) Collect(ctx context.Context) ([]item.Item, error) {
	ts := h.clock.Now().UnixMilli()
	var items []item.Item
	var errs []error

	if got, err := h.cpu(ctx, ts); err != nil {
		errs = append(errs, fmt.Errorf("cpu: %w", err))
	} else {
		items = append(items, got...)
	}
	if got, err := h.memory(ctx, ts); err != nil {
		errs = append(errs, fmt.Errorf("memory: %w", err))
	} else {
		items = append(items, got...)
	}
	got, err := h.disks(ctx, ts)
	items = append(items, got...) // whatever mounts could be read
	if err != nil {
		errs = append(errs, fmt.Errorf("disk: %w", err))
	}
	return items, errors.Join(errs...)
}

// point builds one sample with its own label map: base labels, then the
// metric-specific ones, then the name.
func (h *Host) point(name string, ts int64, value float64, extra map[string]string) item.Item {
	labels := make(map[string]string, len(h.labels)+len(extra)+1)
	maps.Copy(labels, extra)
	maps.Copy(labels, h.labels)
	labels["__name__"] = name
	return item.Sample(labels, ts, value)
}

func (h *Host) cpu(ctx context.Context, ts int64) ([]item.Item, error) {
	total, perCore, err := h.src.CPUPercent(ctx)
	if err != nil {
		return nil, err
	}
	if !h.primed {
		// With nothing to compare against, the first reading is the average since
		// boot or process start, not the current load. Drop it.
		h.primed = true
		return nil, nil
	}
	items := []item.Item{h.point("host_cpu_utilization_ratio", ts, total/100, map[string]string{"cpu": "total"})}
	for i, p := range perCore {
		items = append(items, h.point("host_cpu_utilization_ratio", ts, p/100, map[string]string{"cpu": strconv.Itoa(i)}))
	}
	return items, nil
}

func (h *Host) memory(ctx context.Context, ts int64) ([]item.Item, error) {
	m, err := h.src.Memory(ctx)
	if err != nil {
		return nil, err
	}
	ratio := 0.0
	if m.Total > 0 {
		ratio = float64(m.Used) / float64(m.Total)
	}
	return []item.Item{
		h.point("host_memory_total_bytes", ts, float64(m.Total), nil),
		h.point("host_memory_available_bytes", ts, float64(m.Available), nil),
		h.point("host_memory_used_bytes", ts, float64(m.Used), nil),
		h.point("host_memory_used_ratio", ts, ratio, nil),
	}, nil
}

func (h *Host) disks(ctx context.Context, ts int64) ([]item.Item, error) {
	parts, err := h.src.Partitions(ctx)
	if err != nil {
		return nil, err
	}
	var items []item.Item
	var errs []error
	seen := make(map[string]bool)
	for _, p := range parts {
		if h.exclude[strings.ToLower(p.Fstype)] || seen[p.Mountpoint] {
			continue
		}
		seen[p.Mountpoint] = true

		u, err := h.src.DiskUsage(ctx, p.Mountpoint)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", p.Mountpoint, err))
			continue
		}
		if u == nil || u.Total == 0 {
			continue // an empty filesystem has no meaningful ratio
		}
		labels := map[string]string{"mountpoint": p.Mountpoint}
		items = append(items,
			h.point("host_disk_used_bytes", ts, float64(u.Used), labels),
			h.point("host_disk_free_bytes", ts, float64(u.Free), labels),
			h.point("host_disk_used_ratio", ts, u.UsedPercent/100, labels),
		)
	}
	return items, errors.Join(errs...)
}
