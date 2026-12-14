package observability

import (
	"fmt"
	"io"
	"net/http"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// Registry is a zero-dependency, concurrency-safe Prometheus text exposition registry.
type Registry struct {
	mu         sync.RWMutex
	counters   map[string]*CounterVec
	gauges     map[string]*GaugeVec
	histograms map[string]*HistogramVec
	order      []metricEntry
}

type metricEntry struct {
	kind string
	name string
}

// NewRegistry returns an initialized metrics registry.
func NewRegistry() *Registry {
	return &Registry{
		counters:   make(map[string]*CounterVec),
		gauges:     make(map[string]*GaugeVec),
		histograms: make(map[string]*HistogramVec),
	}
}

// Counter registers and returns a CounterVec.
func (r *Registry) Counter(name, help string, labelNames ...string) *CounterVec {
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.counters[name]; ok {
		return existing
	}
	c := &CounterVec{
		name:       name,
		help:       help,
		labelNames: labelNames,
		values:     make(map[string]*atomic.Int64),
	}
	r.counters[name] = c
	r.order = append(r.order, metricEntry{kind: "counter", name: name})
	return c
}

// Gauge registers and returns a GaugeVec.
func (r *Registry) Gauge(name, help string, labelNames ...string) *GaugeVec {
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.gauges[name]; ok {
		return existing
	}
	g := &GaugeVec{
		name:       name,
		help:       help,
		labelNames: labelNames,
		values:     make(map[string]*atomic.Int64),
	}
	r.gauges[name] = g
	r.order = append(r.order, metricEntry{kind: "gauge", name: name})
	return g
}

// Histogram registers and returns a HistogramVec with the provided buckets (in seconds).
func (r *Registry) Histogram(name, help string, buckets []float64, labelNames ...string) *HistogramVec {
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.histograms[name]; ok {
		return existing
	}
	b := make([]float64, len(buckets))
	copy(b, buckets)
	sort.Float64s(b)
	h := &HistogramVec{
		name:       name,
		help:       help,
		buckets:    b,
		labelNames: labelNames,
		series:     make(map[string]*histSeries),
	}
	r.histograms[name] = h
	r.order = append(r.order, metricEntry{kind: "histogram", name: name})
	return h
}

// Handler returns an http.Handler serving OpenMetrics / Prometheus text format on /metrics.
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = r.WriteTo(w)
	})
}

// WriteTo writes all registered metrics and Go runtime stats in Prometheus exposition format.
func (r *Registry) WriteTo(w io.Writer) (int64, error) {
	var sb strings.Builder

	// Runtime process metrics (helps demonstrate Go's tiny memory footprint).
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	sb.WriteString("# HELP go_goroutines Number of goroutines that currently exist.\n")
	sb.WriteString("# TYPE go_goroutines gauge\n")
	fmt.Fprintf(&sb, "go_goroutines %d\n", runtime.NumGoroutine())
	sb.WriteString("# HELP go_memstats_alloc_bytes Number of bytes allocated and still in use.\n")
	sb.WriteString("# TYPE go_memstats_alloc_bytes gauge\n")
	fmt.Fprintf(&sb, "go_memstats_alloc_bytes %d\n", ms.Alloc)
	sb.WriteString("# HELP go_memstats_sys_bytes Number of bytes obtained from system.\n")
	sb.WriteString("# TYPE go_memstats_sys_bytes gauge\n")
	fmt.Fprintf(&sb, "go_memstats_sys_bytes %d\n", ms.Sys)

	r.mu.RLock()
	entries := make([]metricEntry, len(r.order))
	copy(entries, r.order)
	r.mu.RUnlock()

	for _, e := range entries {
		switch e.kind {
		case "counter":
			r.counters[e.name].write(&sb)
		case "gauge":
			r.gauges[e.name].write(&sb)
		case "histogram":
			r.histograms[e.name].write(&sb)
		}
	}

	n, err := io.WriteString(w, sb.String())
	return int64(n), err
}

// CounterVec tracks monotonically increasing integer counters keyed by label values.
type CounterVec struct {
	name       string
	help       string
	labelNames []string
	mu         sync.RWMutex
	values     map[string]*atomic.Int64
}

// Inc increments the counter for the given label values by 1.
func (c *CounterVec) Inc(labels ...string) {
	c.Add(1, labels...)
}

// Add adds delta to the counter for the given label values.
func (c *CounterVec) Add(delta int64, labels ...string) {
	key := formatLabels(c.labelNames, labels)
	c.mu.RLock()
	ctr, ok := c.values[key]
	c.mu.RUnlock()
	if !ok {
		c.mu.Lock()
		ctr, ok = c.values[key]
		if !ok {
			ctr = &atomic.Int64{}
			c.values[key] = ctr
		}
		c.mu.Unlock()
	}
	ctr.Add(delta)
}

func (c *CounterVec) write(sb *strings.Builder) {
	fmt.Fprintf(sb, "# HELP %s %s\n# TYPE %s counter\n", c.name, c.help, c.name)
	c.mu.RLock()
	keys := make([]string, 0, len(c.values))
	for k := range c.values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(sb, "%s%s %d\n", c.name, k, c.values[k].Load())
	}
	c.mu.RUnlock()
}

// GaugeVec tracks integer gauges that can move up and down.
type GaugeVec struct {
	name       string
	help       string
	labelNames []string
	mu         sync.RWMutex
	values     map[string]*atomic.Int64
}

func (g *GaugeVec) getOrCreate(labels ...string) *atomic.Int64 {
	key := formatLabels(g.labelNames, labels)
	g.mu.RLock()
	val, ok := g.values[key]
	g.mu.RUnlock()
	if !ok {
		g.mu.Lock()
		val, ok = g.values[key]
		if !ok {
			val = &atomic.Int64{}
			g.values[key] = val
		}
		g.mu.Unlock()
	}
	return val
}

// Set sets the gauge value.
func (g *GaugeVec) Set(v int64, labels ...string) { g.getOrCreate(labels...).Store(v) }

// Inc increments the gauge by 1.
func (g *GaugeVec) Inc(labels ...string) { g.getOrCreate(labels...).Add(1) }

// Dec decrements the gauge by 1.
func (g *GaugeVec) Dec(labels ...string) { g.getOrCreate(labels...).Add(-1) }

func (g *GaugeVec) write(sb *strings.Builder) {
	fmt.Fprintf(sb, "# HELP %s %s\n# TYPE %s gauge\n", g.name, g.help, g.name)
	g.mu.RLock()
	keys := make([]string, 0, len(g.values))
	for k := range g.values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(sb, "%s%s %d\n", g.name, k, g.values[k].Load())
	}
	g.mu.RUnlock()
}

// HistogramVec tracks floating-point observations across cumulative buckets.
type HistogramVec struct {
	name       string
	help       string
	buckets    []float64
	labelNames []string
	mu         sync.RWMutex
	series     map[string]*histSeries
}

type histSeries struct {
	mu     sync.Mutex
	counts []uint64
	sum    float64
	total  uint64
}

// Observe records an observation v under the provided labels.
func (h *HistogramVec) Observe(v float64, labels ...string) {
	key := formatLabels(h.labelNames, labels)
	h.mu.RLock()
	s, ok := h.series[key]
	h.mu.RUnlock()
	if !ok {
		h.mu.Lock()
		s, ok = h.series[key]
		if !ok {
			s = &histSeries{counts: make([]uint64, len(h.buckets))}
			h.series[key] = s
		}
		h.mu.Unlock()
	}
	s.mu.Lock()
	for i, bound := range h.buckets {
		if v <= bound {
			s.counts[i]++
		}
	}
	s.sum += v
	s.total++
	s.mu.Unlock()
}

func (h *HistogramVec) write(sb *strings.Builder) {
	fmt.Fprintf(sb, "# HELP %s %s\n# TYPE %s histogram\n", h.name, h.help, h.name)
	h.mu.RLock()
	keys := make([]string, 0, len(h.series))
	for k := range h.series {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		s := h.series[k]
		s.mu.Lock()
		inner := strings.TrimSuffix(strings.TrimPrefix(k, "{"), "}")
		for i, bound := range h.buckets {
			le := strconv.FormatFloat(bound, 'g', -1, 64)
			if inner == "" {
				fmt.Fprintf(sb, "%s_bucket{le=\"%s\"} %d\n", h.name, le, s.counts[i])
			} else {
				fmt.Fprintf(sb, "%s_bucket{%s,le=\"%s\"} %d\n", h.name, inner, le, s.counts[i])
			}
		}
		if inner == "" {
			fmt.Fprintf(sb, "%s_bucket{le=\"+Inf\"} %d\n", h.name, s.total)
		} else {
			fmt.Fprintf(sb, "%s_bucket{%s,le=\"+Inf\"} %d\n", h.name, inner, s.total)
		}
		fmt.Fprintf(sb, "%s_sum%s %.6f\n", h.name, k, s.sum)
		fmt.Fprintf(sb, "%s_count%s %d\n", h.name, k, s.total)
		s.mu.Unlock()
	}
	h.mu.RUnlock()
}

func formatLabels(names, values []string) string {
	if len(names) == 0 {
		return ""
	}
	var sb strings.Builder
	sb.WriteByte('{')
	for i, name := range names {
		if i > 0 {
			sb.WriteByte(',')
		}
		val := ""
		if i < len(values) {
			val = values[i]
		}
		sb.WriteString(name)
		sb.WriteString(`="`)
		sb.WriteString(escapeLabelValue(val))
		sb.WriteByte('"')
	}
	sb.WriteByte('}')
	return sb.String()
}

func escapeLabelValue(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	s = strings.ReplaceAll(s, "\n", `\n`)
	return s
}
