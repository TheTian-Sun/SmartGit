package metrics

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultLatencyBuckets defines default Prometheus histogram boundaries (in seconds).
var DefaultLatencyBuckets = []float64{
	0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
}

// Histogram is a race-free atomic latency histogram.
type Histogram struct {
	bounds  []float64
	buckets []atomic.Uint64
	count   atomic.Uint64
	sumNs   atomic.Int64
}

// NewHistogram constructs a Histogram with the given ascending upper bounds in seconds.
func NewHistogram(bounds []float64) *Histogram {
	cp := make([]float64, len(bounds))
	copy(cp, bounds)
	sort.Float64s(cp)
	return &Histogram{
		bounds:  cp,
		buckets: make([]atomic.Uint64, len(cp)),
	}
}

// Observe records a duration sample.
func (h *Histogram) Observe(d time.Duration) {
	if d < 0 {
		d = 0
	}
	secs := d.Seconds()
	for i, b := range h.bounds {
		if secs <= b {
			h.buckets[i].Add(1)
		}
	}
	h.count.Add(1)
	h.sumNs.Add(int64(d))
}

// Count returns the total number of observed samples.
func (h *Histogram) Count() uint64 {
	return h.count.Load()
}

// SumSeconds returns the total sum of observed durations in seconds.
func (h *Histogram) SumSeconds() float64 {
	return float64(h.sumNs.Load()) / float64(time.Second)
}

// LaneCounters holds atomic QoS counters for a single traffic lane.
type LaneCounters struct {
	Bytes      atomic.Int64
	Throttles  atomic.Int64
	Rejections atomic.Int64
}

// LaneSnapshot is a point-in-time copy of a lane's counters.
type LaneSnapshot struct {
	Bytes      int64
	Throttles  int64
	Rejections int64
}

// Snapshot is a point-in-time copy of all scalar metrics in a Registry.
type Snapshot struct {
	OriginBytes             int64
	L2EgressBytes           int64
	P2PBytes                int64
	L1CASHits               int64
	L1CASMisses             int64
	L1CASHitRatio           float64
	L2CacheHits             int64
	L2CacheMisses           int64
	L2CacheHitRatio         float64
	SingleflightLeaders     int64
	SingleflightFollowers   int64
	SingleflightCoalesce    float64
	QoSLanes                map[string]LaneSnapshot
}

// Registry is a lightweight, lock-minimal atomic metrics registry exposing
// Prometheus text exposition format via http.Handler.
type Registry struct {
	originBytes   atomic.Int64
	l2EgressBytes atomic.Int64
	p2pBytes      atomic.Int64

	l1CASHits     atomic.Int64
	l1CASMisses   atomic.Int64
	l2CacheHits   atomic.Int64
	l2CacheMisses atomic.Int64

	sfLeaders   atomic.Int64
	sfFollowers atomic.Int64

	laneMu sync.RWMutex
	lanes  map[string]*LaneCounters

	histMu sync.RWMutex
	hists  map[string]*Histogram
	bounds []float64
}

// NewRegistry creates a new isolated Registry pre-populated with P0, P1, and P2 QoS lanes.
func NewRegistry() *Registry {
	return NewRegistryWithBuckets(DefaultLatencyBuckets)
}

// NewRegistryWithBuckets creates a new Registry using custom histogram latency buckets (seconds).
func NewRegistryWithBuckets(buckets []float64) *Registry {
	if len(buckets) == 0 {
		buckets = DefaultLatencyBuckets
	}
	r := &Registry{
		lanes: map[string]*LaneCounters{
			"P0": {},
			"P1": {},
			"P2": {},
		},
		hists:  make(map[string]*Histogram),
		bounds: append([]float64(nil), buckets...),
	}
	return r
}

// Transfer byte counters.
func (r *Registry) AddOriginBytes(n int64)   { r.originBytes.Add(n) }
func (r *Registry) OriginBytes() int64       { return r.originBytes.Load() }
func (r *Registry) AddL2EgressBytes(n int64) { r.l2EgressBytes.Add(n) }
func (r *Registry) L2EgressBytes() int64     { return r.l2EgressBytes.Load() }
func (r *Registry) AddP2PBytes(n int64)      { r.p2pBytes.Add(n) }
func (r *Registry) P2PBytes() int64          { return r.p2pBytes.Load() }

// L1 CAS cache metrics.
func (r *Registry) IncL1CASHit()          { r.l1CASHits.Add(1) }
func (r *Registry) AddL1CASHits(n int64)  { r.l1CASHits.Add(n) }
func (r *Registry) L1CASHits() int64      { return r.l1CASHits.Load() }
func (r *Registry) IncL1CASMiss()         { r.l1CASMisses.Add(1) }
func (r *Registry) AddL1CASMisses(n int64) { r.l1CASMisses.Add(n) }
func (r *Registry) L1CASMisses() int64    { return r.l1CASMisses.Load() }

func (r *Registry) L1CASHitRatio() float64 {
	hits := r.l1CASHits.Load()
	total := hits + r.l1CASMisses.Load()
	if total == 0 {
		return 0
	}
	return float64(hits) / float64(total)
}

// L2 cache metrics.
func (r *Registry) IncL2CacheHit()          { r.l2CacheHits.Add(1) }
func (r *Registry) AddL2CacheHits(n int64)  { r.l2CacheHits.Add(n) }
func (r *Registry) L2CacheHits() int64      { return r.l2CacheHits.Load() }
func (r *Registry) IncL2CacheMiss()         { r.l2CacheMisses.Add(1) }
func (r *Registry) AddL2CacheMisses(n int64) { r.l2CacheMisses.Add(n) }
func (r *Registry) L2CacheMisses() int64    { return r.l2CacheMisses.Load() }

func (r *Registry) L2CacheHitRatio() float64 {
	hits := r.l2CacheHits.Load()
	total := hits + r.l2CacheMisses.Load()
	if total == 0 {
		return 0
	}
	return float64(hits) / float64(total)
}

// Singleflight coalescing metrics.
func (r *Registry) IncSingleflightLeader()           { r.sfLeaders.Add(1) }
func (r *Registry) AddSingleflightLeaders(n int64)   { r.sfLeaders.Add(n) }
func (r *Registry) SingleflightLeaders() int64       { return r.sfLeaders.Load() }
func (r *Registry) IncSingleflightFollower()         { r.sfFollowers.Add(1) }
func (r *Registry) AddSingleflightFollowers(n int64) { r.sfFollowers.Add(n) }
func (r *Registry) SingleflightFollowers() int64     { return r.sfFollowers.Load() }

// SingleflightCoalesceRatio returns total requests per leader ((leaders + followers) / leaders).
func (r *Registry) SingleflightCoalesceRatio() float64 {
	leaders := r.sfLeaders.Load()
	if leaders == 0 {
		return 0
	}
	return float64(leaders+r.sfFollowers.Load()) / float64(leaders)
}

func (r *Registry) getOrCreateLane(lane string) *LaneCounters {
	r.laneMu.RLock()
	lc, ok := r.lanes[lane]
	r.laneMu.RUnlock()
	if ok {
		return lc
	}
	r.laneMu.Lock()
	defer r.laneMu.Unlock()
	if lc, ok = r.lanes[lane]; ok {
		return lc
	}
	lc = &LaneCounters{}
	r.lanes[lane] = lc
	return lc
}

// QoS lane metrics.
func (r *Registry) AddQoSLaneBytes(lane string, n int64) {
	r.getOrCreateLane(lane).Bytes.Add(n)
}

func (r *Registry) IncQoSLaneThrottle(lane string) {
	r.getOrCreateLane(lane).Throttles.Add(1)
}

func (r *Registry) AddQoSLaneThrottles(lane string, n int64) {
	r.getOrCreateLane(lane).Throttles.Add(n)
}

func (r *Registry) IncQoSLaneRejection(lane string) {
	r.getOrCreateLane(lane).Rejections.Add(1)
}

func (r *Registry) AddQoSLaneRejections(lane string, n int64) {
	r.getOrCreateLane(lane).Rejections.Add(n)
}

func (r *Registry) getOrCreateHistogram(op string) *Histogram {
	r.histMu.RLock()
	h, ok := r.hists[op]
	r.histMu.RUnlock()
	if ok {
		return h
	}
	r.histMu.Lock()
	defer r.histMu.Unlock()
	if h, ok = r.hists[op]; ok {
		return h
	}
	h = NewHistogram(r.bounds)
	r.hists[op] = h
	return h
}

// ObserveLatency records a latency observation under the given operation label.
func (r *Registry) ObserveLatency(op string, d time.Duration) {
	r.getOrCreateHistogram(op).Observe(d)
}

// Snapshot returns a consistent-enough point-in-time snapshot of scalar metrics.
func (r *Registry) Snapshot() Snapshot {
	snap := Snapshot{
		OriginBytes:           r.OriginBytes(),
		L2EgressBytes:         r.L2EgressBytes(),
		P2PBytes:              r.P2PBytes(),
		L1CASHits:             r.L1CASHits(),
		L1CASMisses:           r.L1CASMisses(),
		L1CASHitRatio:         r.L1CASHitRatio(),
		L2CacheHits:           r.L2CacheHits(),
		L2CacheMisses:         r.L2CacheMisses(),
		L2CacheHitRatio:       r.L2CacheHitRatio(),
		SingleflightLeaders:   r.SingleflightLeaders(),
		SingleflightFollowers: r.SingleflightFollowers(),
		SingleflightCoalesce:  r.SingleflightCoalesceRatio(),
		QoSLanes:              make(map[string]LaneSnapshot),
	}

	r.laneMu.RLock()
	for name, lc := range r.lanes {
		snap.QoSLanes[name] = LaneSnapshot{
			Bytes:      lc.Bytes.Load(),
			Throttles:  lc.Throttles.Load(),
			Rejections: lc.Rejections.Load(),
		}
	}
	r.laneMu.RUnlock()

	return snap
}

// Handler returns r as an http.Handler serving Prometheus text format.
func (r *Registry) Handler() http.Handler {
	return r
}

// ServeHTTP writes Prometheus text exposition metrics to w.
func (r *Registry) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_ = r.WritePrometheus(w)
}

// FormatPrometheus renders all metrics in Prometheus text exposition format.
func (r *Registry) FormatPrometheus() string {
	var buf bytes.Buffer
	_ = r.WritePrometheus(&buf)
	return buf.String()
}

// WritePrometheus writes all metrics in Prometheus text exposition format to w.
func (r *Registry) WritePrometheus(w io.Writer) error {
	var b strings.Builder

	fmt.Fprintf(&b, "# HELP smartgit_origin_bytes_total Total bytes fetched from Git origin.\n")
	fmt.Fprintf(&b, "# TYPE smartgit_origin_bytes_total counter\n")
	fmt.Fprintf(&b, "smartgit_origin_bytes_total %d\n", r.OriginBytes())

	fmt.Fprintf(&b, "# HELP smartgit_l2_egress_bytes_total Total bytes served by L2 Edge.\n")
	fmt.Fprintf(&b, "# TYPE smartgit_l2_egress_bytes_total counter\n")
	fmt.Fprintf(&b, "smartgit_l2_egress_bytes_total %d\n", r.L2EgressBytes())

	fmt.Fprintf(&b, "# HELP smartgit_p2p_bytes_total Total bytes transferred via P2P.\n")
	fmt.Fprintf(&b, "# TYPE smartgit_p2p_bytes_total counter\n")
	fmt.Fprintf(&b, "smartgit_p2p_bytes_total %d\n", r.P2PBytes())

	fmt.Fprintf(&b, "# HELP smartgit_l1_cas_hits_total Total L1 CAS cache hits.\n")
	fmt.Fprintf(&b, "# TYPE smartgit_l1_cas_hits_total counter\n")
	fmt.Fprintf(&b, "smartgit_l1_cas_hits_total %d\n", r.L1CASHits())

	fmt.Fprintf(&b, "# HELP smartgit_l1_cas_misses_total Total L1 CAS cache misses.\n")
	fmt.Fprintf(&b, "# TYPE smartgit_l1_cas_misses_total counter\n")
	fmt.Fprintf(&b, "smartgit_l1_cas_misses_total %d\n", r.L1CASMisses())

	fmt.Fprintf(&b, "# HELP smartgit_l1_cas_hit_ratio L1 CAS cache hit ratio.\n")
	fmt.Fprintf(&b, "# TYPE smartgit_l1_cas_hit_ratio gauge\n")
	fmt.Fprintf(&b, "smartgit_l1_cas_hit_ratio %s\n", formatFloat(r.L1CASHitRatio()))

	fmt.Fprintf(&b, "# HELP smartgit_l2_cache_hits_total Total L2 cache hits.\n")
	fmt.Fprintf(&b, "# TYPE smartgit_l2_cache_hits_total counter\n")
	fmt.Fprintf(&b, "smartgit_l2_cache_hits_total %d\n", r.L2CacheHits())

	fmt.Fprintf(&b, "# HELP smartgit_l2_cache_misses_total Total L2 cache misses.\n")
	fmt.Fprintf(&b, "# TYPE smartgit_l2_cache_misses_total counter\n")
	fmt.Fprintf(&b, "smartgit_l2_cache_misses_total %d\n", r.L2CacheMisses())

	fmt.Fprintf(&b, "# HELP smartgit_l2_cache_hit_ratio L2 cache hit ratio.\n")
	fmt.Fprintf(&b, "# TYPE smartgit_l2_cache_hit_ratio gauge\n")
	fmt.Fprintf(&b, "smartgit_l2_cache_hit_ratio %s\n", formatFloat(r.L2CacheHitRatio()))

	fmt.Fprintf(&b, "# HELP smartgit_singleflight_leaders_total Total singleflight leader executions.\n")
	fmt.Fprintf(&b, "# TYPE smartgit_singleflight_leaders_total counter\n")
	fmt.Fprintf(&b, "smartgit_singleflight_leaders_total %d\n", r.SingleflightLeaders())

	fmt.Fprintf(&b, "# HELP smartgit_singleflight_followers_total Total singleflight follower coalesced requests.\n")
	fmt.Fprintf(&b, "# TYPE smartgit_singleflight_followers_total counter\n")
	fmt.Fprintf(&b, "smartgit_singleflight_followers_total %d\n", r.SingleflightFollowers())

	fmt.Fprintf(&b, "# HELP smartgit_singleflight_coalesce_ratio Total singleflight requests per leader.\n")
	fmt.Fprintf(&b, "# TYPE smartgit_singleflight_coalesce_ratio gauge\n")
	fmt.Fprintf(&b, "smartgit_singleflight_coalesce_ratio %s\n", formatFloat(r.SingleflightCoalesceRatio()))

	// Snapshot lane map keys in sorted order.
	r.laneMu.RLock()
	laneNames := make([]string, 0, len(r.lanes))
	lanePtrs := make(map[string]*LaneCounters, len(r.lanes))
	for name, lc := range r.lanes {
		laneNames = append(laneNames, name)
		lanePtrs[name] = lc
	}
	r.laneMu.RUnlock()
	sort.Strings(laneNames)

	fmt.Fprintf(&b, "# HELP smartgit_qos_lane_bytes_total Total bytes transmitted per QoS lane.\n")
	fmt.Fprintf(&b, "# TYPE smartgit_qos_lane_bytes_total counter\n")
	for _, name := range laneNames {
		fmt.Fprintf(&b, "smartgit_qos_lane_bytes_total{lane=%q} %d\n", name, lanePtrs[name].Bytes.Load())
	}

	fmt.Fprintf(&b, "# HELP smartgit_qos_lane_throttles_total Total bandwidth throttle waits per QoS lane.\n")
	fmt.Fprintf(&b, "# TYPE smartgit_qos_lane_throttles_total counter\n")
	for _, name := range laneNames {
		fmt.Fprintf(&b, "smartgit_qos_lane_throttles_total{lane=%q} %d\n", name, lanePtrs[name].Throttles.Load())
	}

	fmt.Fprintf(&b, "# HELP smartgit_qos_lane_rejections_total Total overload rejections per QoS lane.\n")
	fmt.Fprintf(&b, "# TYPE smartgit_qos_lane_rejections_total counter\n")
	for _, name := range laneNames {
		fmt.Fprintf(&b, "smartgit_qos_lane_rejections_total{lane=%q} %d\n", name, lanePtrs[name].Rejections.Load())
	}

	// Snapshot histograms in sorted order.
	r.histMu.RLock()
	opNames := make([]string, 0, len(r.hists))
	histPtrs := make(map[string]*Histogram, len(r.hists))
	for op, h := range r.hists {
		opNames = append(opNames, op)
		histPtrs[op] = h
	}
	r.histMu.RUnlock()
	sort.Strings(opNames)

	if len(opNames) > 0 {
		fmt.Fprintf(&b, "# HELP smartgit_request_duration_seconds Request latency histogram in seconds.\n")
		fmt.Fprintf(&b, "# TYPE smartgit_request_duration_seconds histogram\n")
		for _, op := range opNames {
			h := histPtrs[op]
			for i, bound := range h.bounds {
				fmt.Fprintf(&b, "smartgit_request_duration_seconds_bucket{op=%q,le=%q} %d\n",
					op, formatFloat(bound), h.buckets[i].Load())
			}
			totalCount := h.Count()
			fmt.Fprintf(&b, "smartgit_request_duration_seconds_bucket{op=%q,le=\"+Inf\"} %d\n", op, totalCount)
			fmt.Fprintf(&b, "smartgit_request_duration_seconds_sum{op=%q} %s\n", op, formatFloat(h.SumSeconds()))
			fmt.Fprintf(&b, "smartgit_request_duration_seconds_count{op=%q} %d\n", op, totalCount)
		}
	}

	_, err := io.WriteString(w, b.String())
	return err
}

func formatFloat(v float64) string {
	return strconv.FormatFloat(v, 'g', -1, 64)
}
