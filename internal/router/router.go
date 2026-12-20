package router

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

// ErrNoHealthyNodes is returned when Route is called with zero registered healthy Edge nodes.
var ErrNoHealthyNodes = errors.New("router: no healthy L2 edge nodes available")

// Tier classifies a repository's routing tier.
type Tier int

const (
	// TierCold routes a repository deterministically via consistent hashing to ColdReplicas (default 2) Edge nodes.
	TierCold Tier = iota
	// TierHot spreads a hot repository evenly across ALL healthy Edge nodes.
	TierHot
)

// String returns the human-readable tier name.
func (t Tier) String() string {
	switch t {
	case TierHot:
		return "Tier-0 Hot"
	case TierCold:
		return "Tier-1 Cold"
	default:
		return fmt.Sprintf("Tier(%d)", int(t))
	}
}

// Config configures a TieredRouter.
type Config struct {
	// Window is the total sliding window duration for traffic statistics. Defaults to 60s.
	Window time.Duration

	// Buckets is the number of time sub-buckets in the sliding window. Defaults to 12.
	Buckets int

	// HotTopK caps the maximum number of repositories promoted to TierHot.
	// If <= 0 and HotShareThreshold <= 0, defaults to HotTopK=3 and HotShareThreshold=0.10.
	// If HotTopK > 0 and HotShareThreshold > 0, repos must meet HotShareThreshold and are capped at TopK.
	// If HotTopK > 0 and HotShareThreshold <= 0, the top K active repos are promoted.
	// If HotTopK <= 0 and HotShareThreshold > 0, all repos meeting HotShareThreshold are promoted.
	HotTopK int

	// HotShareThreshold is the minimum fraction of sliding-window traffic (0.0..1.0)
	// required to promote a repository to TierHot.
	HotShareThreshold float64

	// HotMinRequests is the minimum total requests in the window before hotspot promotion activates.
	// Defaults to 10.
	HotMinRequests int64

	// ColdReplicas is the number of consistent-hash replica Edge nodes per cold repo. Defaults to 2.
	ColdReplicas int

	// VirtualNodes is the number of virtual ring positions per physical Edge node. Defaults to 150.
	VirtualNodes int

	// AutoEvaluateEvery triggers automatic hotspot re-evaluation every N RecordAccess calls.
	// Defaults to 64. Set to -1 to disable automatic evaluation (use EvaluateHotRepos manually).
	AutoEvaluateEvery int64

	// Now optionally overrides time.Now for deterministic tests.
	Now func() time.Time
}

type ringEntry struct {
	hash uint64
	node string
}

type bucket struct {
	slot int64
	reqs int64
	byt  int64
}

type repoWindow struct {
	buckets []bucket
}

func (rw *repoWindow) add(slot int64, nBuckets int, byt int64) {
	idx := int(slot % int64(nBuckets))
	if idx < 0 {
		idx += nBuckets
	}
	b := &rw.buckets[idx]
	if b.slot != slot {
		b.slot = slot
		b.reqs = 0
		b.byt = 0
	}
	b.reqs++
	if byt > 0 {
		b.byt += byt
	}
}

func (rw *repoWindow) sum(currentSlot int64, nBuckets int) (reqs int64, byt int64) {
	minSlot := currentSlot - int64(nBuckets) + 1
	for i := range rw.buckets {
		b := &rw.buckets[i]
		if b.slot >= minSlot && b.slot <= currentSlot {
			reqs += b.reqs
			byt += b.byt
		}
	}
	return reqs, byt
}

// TieredRouter routes repository requests across healthy L2 Edge nodes using a two-tier strategy:
// - TierHot repos are balanced evenly across all healthy Edge nodes.
// - TierCold repos are mapped deterministically via consistent hashing to 2 replica Edge nodes.
type TieredRouter struct {
	cfg        Config
	bucketDur  time.Duration
	now        func() time.Time

	mu            sync.RWMutex
	nodeSet       map[string]struct{}
	nodes         []string // sorted list of healthy nodes
	ring          []ringEntry
	inflight      map[string]int64
	traffic       map[string]*repoWindow
	hotSet        map[string]struct{}
	rrCounter     map[string]uint64
	accessCounter int64
}

// NewTieredRouter creates a new TieredRouter with defaults applied.
func NewTieredRouter(cfg Config) *TieredRouter {
	if cfg.Window <= 0 {
		cfg.Window = 60 * time.Second
	}
	if cfg.Buckets <= 0 {
		cfg.Buckets = 12
	}
	if cfg.HotTopK <= 0 && cfg.HotShareThreshold <= 0 {
		cfg.HotTopK = 3
		cfg.HotShareThreshold = 0.10
	}
	if cfg.HotMinRequests <= 0 {
		cfg.HotMinRequests = 10
	}
	if cfg.ColdReplicas <= 0 {
		cfg.ColdReplicas = 2
	}
	if cfg.VirtualNodes <= 0 {
		cfg.VirtualNodes = 150
	}
	if cfg.AutoEvaluateEvery == 0 {
		cfg.AutoEvaluateEvery = 64
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	bucketDur := cfg.Window / time.Duration(cfg.Buckets)
	if bucketDur <= 0 {
		bucketDur = time.Second
	}

	return &TieredRouter{
		cfg:       cfg,
		bucketDur: bucketDur,
		now:       nowFn,
		nodeSet:   make(map[string]struct{}),
		inflight:  make(map[string]int64),
		traffic:   make(map[string]*repoWindow),
		hotSet:    make(map[string]struct{}),
		rrCounter: make(map[string]uint64),
	}
}

// AddNode registers a healthy L2 Edge node and rebuilds the consistent hash ring.
func (r *TieredRouter) AddNode(node string) {
	if node == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.nodeSet[node]; exists {
		return
	}
	r.nodeSet[node] = struct{}{}
	r.rebuildRingLocked()
}

// RemoveNode gracefully removes an Edge node and rebuilds the consistent hash ring.
// Hot repos redistribute evenly across remaining nodes; cold repos only remap keys
// that previously mapped to the removed node.
func (r *TieredRouter) RemoveNode(node string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.nodeSet[node]; !exists {
		return
	}
	delete(r.nodeSet, node)
	delete(r.inflight, node)
	r.rebuildRingLocked()
}

// Nodes returns a sorted snapshot of currently healthy L2 Edge nodes.
func (r *TieredRouter) Nodes() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, len(r.nodes))
	copy(out, r.nodes)
	return out
}

func (r *TieredRouter) rebuildRingLocked() {
	r.nodes = r.nodes[:0]
	for n := range r.nodeSet {
		r.nodes = append(r.nodes, n)
	}
	sort.Strings(r.nodes)

	r.ring = make([]ringEntry, 0, len(r.nodes)*r.cfg.VirtualNodes)
	for _, n := range r.nodes {
		for i := 0; i < r.cfg.VirtualNodes; i++ {
			h := hashKey(fmt.Sprintf("%s#%d", n, i))
			r.ring = append(r.ring, ringEntry{hash: h, node: n})
		}
	}
	sort.Slice(r.ring, func(i, j int) bool {
		if r.ring[i].hash == r.ring[j].hash {
			return r.ring[i].node < r.ring[j].node
		}
		return r.ring[i].hash < r.ring[j].hash
	})
}

func hashKey(key string) uint64 {
	sum := sha256.Sum256([]byte(key))
	return binary.BigEndian.Uint64(sum[:8])
}

func (r *TieredRouter) currentSlot() int64 {
	return r.now().UnixNano() / int64(r.bucketDur)
}

// RecordAccess records a repository access (request + optional bytes transferred) in the sliding window.
func (r *TieredRouter) RecordAccess(repo string, bytes int64) {
	if repo == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	slot := r.currentSlot()
	rw, ok := r.traffic[repo]
	if !ok {
		rw = &repoWindow{buckets: make([]bucket, r.cfg.Buckets)}
		r.traffic[repo] = rw
	}
	rw.add(slot, r.cfg.Buckets, bytes)

	r.accessCounter++
	if r.cfg.AutoEvaluateEvery > 0 && r.accessCounter%r.cfg.AutoEvaluateEvery == 0 {
		r.evaluateLocked(slot)
	}
}

// EvaluateHotRepos recomputes the TierHot repository set from the current sliding window,
// promoting hotspots and demoting inactive repositories back to TierCold.
// Returns the sorted list of repositories currently in TierHot.
func (r *TieredRouter) EvaluateHotRepos() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.evaluateLocked(r.currentSlot())
}

type repoScore struct {
	repo  string
	reqs  int64
	byt   int64
	share float64
}

func (r *TieredRouter) evaluateLocked(slot int64) []string {
	var totalReqs int64
	var totalBytes int64
	scores := make([]repoScore, 0, len(r.traffic))

	for repo, rw := range r.traffic {
		reqs, byt := rw.sum(slot, r.cfg.Buckets)
		if reqs == 0 && byt == 0 {
			delete(r.traffic, repo)
			continue
		}
		totalReqs += reqs
		totalBytes += byt
		scores = append(scores, repoScore{repo: repo, reqs: reqs, byt: byt})
	}

	newHot := make(map[string]struct{})
	if totalReqs >= r.cfg.HotMinRequests && len(scores) > 0 {
		for i := range scores {
			reqShare := float64(scores[i].reqs) / float64(totalReqs)
			if totalBytes > 0 {
				byteShare := float64(scores[i].byt) / float64(totalBytes)
				scores[i].share = 0.5*reqShare + 0.5*byteShare
			} else {
				scores[i].share = reqShare
			}
		}

		sort.Slice(scores, func(i, j int) bool {
			if scores[i].share == scores[j].share {
				return scores[i].repo < scores[j].repo
			}
			return scores[i].share > scores[j].share
		})

		for _, s := range scores {
			if r.cfg.HotShareThreshold > 0 && s.share < r.cfg.HotShareThreshold {
				break
			}
			if r.cfg.HotTopK > 0 && len(newHot) >= r.cfg.HotTopK {
				break
			}
			newHot[s.repo] = struct{}{}
		}
	}

	r.hotSet = newHot
	out := make([]string, 0, len(newHot))
	for repo := range newHot {
		out = append(out, repo)
	}
	sort.Strings(out)
	return out
}

// TierOf returns the current routing tier of repo.
func (r *TieredRouter) TierOf(repo string) Tier {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if _, ok := r.hotSet[repo]; ok {
		return TierHot
	}
	return TierCold
}

// HotRepos returns a sorted list of repositories currently classified as TierHot.
func (r *TieredRouter) HotRepos() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.hotSet))
	for repo := range r.hotSet {
		out = append(out, repo)
	}
	sort.Strings(out)
	return out
}

// Replicas returns the candidate Edge nodes for repo along with its current tier.
// For TierHot, all healthy Edge nodes are returned.
// For TierCold, up to ColdReplicas (default 2) consistent-hash replica nodes are returned.
func (r *TieredRouter) Replicas(repo string) ([]string, Tier, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.nodes) == 0 {
		return nil, TierCold, ErrNoHealthyNodes
	}
	if _, isHot := r.hotSet[repo]; isHot {
		out := make([]string, len(r.nodes))
		copy(out, r.nodes)
		return out, TierHot, nil
	}
	return r.coldReplicasLocked(repo), TierCold, nil
}

func (r *TieredRouter) coldReplicasLocked(repo string) []string {
	want := r.cfg.ColdReplicas
	if want > len(r.nodes) {
		want = len(r.nodes)
	}
	if want == 0 || len(r.ring) == 0 {
		return nil
	}

	h := hashKey(repo)
	idx := sort.Search(len(r.ring), func(i int) bool {
		return r.ring[i].hash >= h
	})
	if idx == len(r.ring) {
		idx = 0
	}

	replicas := make([]string, 0, want)
	seen := make(map[string]struct{}, want)
	ringLen := len(r.ring)
	for i := 0; i < ringLen && len(replicas) < want; i++ {
		n := r.ring[(idx+i)%ringLen].node
		if _, ok := seen[n]; ok {
			continue
		}
		seen[n] = struct{}{}
		replicas = append(replicas, n)
	}
	return replicas
}

// Route selects a healthy L2 Edge node for repo and returns the selected node and repo's tier.
// - TierHot: round-robin / least-inflight balanced evenly across ALL healthy Edge nodes.
// - TierCold: balanced across the repo's deterministic consistent-hash replica Edge nodes (default 2).
func (r *TieredRouter) Route(repo string) (string, Tier, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.routeLocked(repo)
}

// AcquireRoute selects an Edge node for repo and increments its inflight counter for least-inflight balancing.
// Callers must invoke the returned release function when the request finishes.
func (r *TieredRouter) AcquireRoute(repo string) (string, Tier, func(), error) {
	r.mu.Lock()
	node, tier, err := r.routeLocked(repo)
	if err != nil {
		r.mu.Unlock()
		return "", TierCold, nil, err
	}
	r.inflight[node]++
	r.mu.Unlock()

	var once sync.Once
	release := func() {
		once.Do(func() {
			r.mu.Lock()
			if r.inflight[node] > 0 {
				r.inflight[node]--
			}
			r.mu.Unlock()
		})
	}
	return node, tier, release, nil
}

func (r *TieredRouter) routeLocked(repo string) (string, Tier, error) {
	if len(r.nodes) == 0 {
		return "", TierCold, ErrNoHealthyNodes
	}

	var candidates []string
	tier := TierCold
	if _, isHot := r.hotSet[repo]; isHot {
		tier = TierHot
		candidates = r.nodes
	} else {
		candidates = r.coldReplicasLocked(repo)
	}

	start := r.rrCounter[repo]
	r.rrCounter[repo] = start + 1

	// Pick candidate with minimum inflight, breaking ties by round-robin offset.
	n := len(candidates)
	bestNode := candidates[int(start%uint64(n))]
	bestLoad := r.inflight[bestNode]
	for i := 1; i < n; i++ {
		cand := candidates[int((start+uint64(i))%uint64(n))]
		load := r.inflight[cand]
		if load < bestLoad {
			bestLoad = load
			bestNode = cand
		}
	}
	return bestNode, tier, nil
}
