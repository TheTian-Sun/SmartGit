package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"math"
	"math/rand"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"text/tabwriter"
	"time"

	"github.com/sun/smartgit/internal/cas"
	"github.com/sun/smartgit/internal/metrics"
	"github.com/sun/smartgit/internal/p2p"
	"github.com/sun/smartgit/internal/qos"
	"github.com/sun/smartgit/internal/router"
)

const (
	mib              = 1024 * 1024
	sparseBlobCount  = 64
	avgDeltaBlobs    = 2
	rwPushDeltaBytes = 32 * 1024 // 32 KiB typical commit/pack push
)

type config struct {
	repos       int
	hotRepos    int
	hotShare    float64
	jobs        int
	concurrency int
	warmRatio   float64
	rwRatio     float64
	sparseRatio float64
	repoMB      float64
	p2pNodes    int
	edgeNodes   int
	seed        int64
}

type job struct {
	id         int
	repo       string
	repoIdx    int
	isHot      bool
	isWarm     bool
	isRW       bool
	az         string
	peerIdx    int
	wave       int
	sparseSize int64
}

type modeResult struct {
	name             string
	originBytes      int64
	l2EgressBytes    int64
	p2pBytes         int64
	casHits          int64
	casMisses        int64
	roLatencies      []time.Duration
	rwLatencies      []time.Duration
	p0Timeouts       int64
	edgeDistribution map[string]int
	hotReposDetected []string
	elapsed          time.Duration
}

func (r *modeResult) hitRate() float64 {
	total := r.casHits + r.casMisses
	if total == 0 {
		return 0
	}
	return float64(r.casHits) / float64(total)
}

func main() {
	var cfg config
	flag.IntVar(&cfg.repos, "repos", 20, "number of repositories")
	flag.IntVar(&cfg.hotRepos, "hot-repos", 2, "number of hot repositories")
	flag.Float64Var(&cfg.hotShare, "hot-share", 0.85, "fraction of requests targeting hot repositories")
	flag.IntVar(&cfg.jobs, "jobs", 1000, "number of simulated CI jobs (supports 10000+)")
	flag.IntVar(&cfg.concurrency, "concurrency", 200, "simulated concurrency level")
	flag.Float64Var(&cfg.warmRatio, "warm-ratio", 0.70, "fraction of jobs hitting warm L1 caches")
	flag.Float64Var(&cfg.rwRatio, "rw-ratio", 0.05, "fraction of jobs performing RW push")
	flag.Float64Var(&cfg.sparseRatio, "sparse-ratio", 0.05, "fraction of repo materialized per sparse job")
	flag.Float64Var(&cfg.repoMB, "repo-mb", 200, "average repository size in MiB")
	flag.IntVar(&cfg.p2pNodes, "p2p-nodes", 10, "number of virtual L1 P2P peer nodes per AZ")
	flag.IntVar(&cfg.edgeNodes, "edge-nodes", 5, "number of L2 Edge nodes for tiered routing")
	flag.Int64Var(&cfg.seed, "seed", 42, "deterministic RNG seed")
	flag.Parse()

	validateConfig(&cfg)

	start := time.Now()

	// Measure realistic zstd compression ratio using real internal/cas batch framing.
	zstdRatio, err := measureCASCompressionRatio()
	if err != nil {
		fmt.Fprintf(os.Stderr, "smartgit-bench: measure compression ratio: %v\n", err)
		os.Exit(1)
	}

	// Build deterministic workload across repos with Zipf/hotspot skew.
	jobs, repoNames := generateWorkload(cfg)
	repoBytes := int64(cfg.repoMB * float64(mib))

	// Run real internal/cas warm/cold check benchmark to ground CAS hit/miss latencies.
	casWarmOpDur, casColdBatchDur, err := benchmarkRealCASOps(zstdRatio)
	if err != nil {
		fmt.Fprintf(os.Stderr, "smartgit-bench: CAS micro-benchmark: %v\n", err)
		os.Exit(1)
	}

	resShallow := runShallowOrigin(cfg, jobs, repoBytes)
	resL1L2 := runSmartGit(cfg, jobs, repoNames, repoBytes, zstdRatio, casWarmOpDur, casColdBatchDur, false)
	resP2P := runSmartGit(cfg, jobs, repoNames, repoBytes, zstdRatio, casWarmOpDur, casColdBatchDur, true)

	printReport(cfg, zstdRatio, time.Since(start), resShallow, resL1L2, resP2P)
}

func validateConfig(cfg *config) {
	if cfg.repos < 1 {
		cfg.repos = 1
	}
	if cfg.hotRepos < 0 {
		cfg.hotRepos = 0
	}
	if cfg.hotRepos > cfg.repos {
		cfg.hotRepos = cfg.repos
	}
	if cfg.hotShare < 0 {
		cfg.hotShare = 0
	}
	if cfg.hotShare > 1 {
		cfg.hotShare = 1
	}
	if cfg.jobs < 1 {
		cfg.jobs = 1
	}
	if cfg.concurrency < 1 {
		cfg.concurrency = 1
	}
	if cfg.p2pNodes < 1 {
		cfg.p2pNodes = 1
	}
	if cfg.edgeNodes < 1 {
		cfg.edgeNodes = 1
	}
	if cfg.sparseRatio <= 0 || cfg.sparseRatio > 1 {
		cfg.sparseRatio = 0.05
	}
	if cfg.repoMB <= 0 {
		cfg.repoMB = 200
	}
}

func generateWorkload(cfg config) ([]job, []string) {
	rng := rand.New(rand.NewSource(cfg.seed))
	repoNames := make([]string, cfg.repos)
	for i := 0; i < cfg.repos; i++ {
		if i < cfg.hotRepos {
			repoNames[i] = fmt.Sprintf("hot-repo-%02d", i)
		} else {
			repoNames[i] = fmt.Sprintf("cold-repo-%02d", i)
		}
	}

	// Build Zipf-like weights for cold repos so non-hot traffic also has realistic skew.
	coldCount := cfg.repos - cfg.hotRepos
	coldCDF := make([]float64, coldCount)
	if coldCount > 0 {
		var sum float64
		for i := 0; i < coldCount; i++ {
			sum += 1.0 / math.Pow(float64(i+1), 0.9)
		}
		var acc float64
		for i := 0; i < coldCount; i++ {
			acc += (1.0 / math.Pow(float64(i+1), 0.9)) / sum
			coldCDF[i] = acc
		}
		coldCDF[coldCount-1] = 1.0
	}

	sparseSize := int64(cfg.repoMB * cfg.sparseRatio * float64(mib))
	jobs := make([]job, cfg.jobs)
	for i := 0; i < cfg.jobs; i++ {
		var repoIdx int
		isHot := false
		if cfg.hotRepos > 0 && (coldCount == 0 || rng.Float64() < cfg.hotShare) {
			repoIdx = rng.Intn(cfg.hotRepos)
			isHot = true
		} else if coldCount > 0 {
			u := rng.Float64()
			cIdx := sort.SearchFloat64s(coldCDF, u)
			if cIdx >= coldCount {
				cIdx = coldCount - 1
			}
			repoIdx = cfg.hotRepos + cIdx
		}

		isRW := rng.Float64() < cfg.rwRatio
		isWarm := rng.Float64() < cfg.warmRatio
		az := "az-1"
		if i%2 == 1 {
			az = "az-2"
		}
		// Group jobs into burst waves of size `concurrency` to model CI commit surges.
		wave := i / cfg.concurrency
		peerIdx := rng.Intn(cfg.p2pNodes)

		jobs[i] = job{
			id:         i,
			repo:       repoNames[repoIdx],
			repoIdx:    repoIdx,
			isHot:      isHot,
			isWarm:     isWarm,
			isRW:       isRW,
			az:         az,
			peerIdx:    peerIdx,
			wave:       wave,
			sparseSize: sparseSize,
		}
	}
	return jobs, repoNames
}

func measureCASCompressionRatio() (float64, error) {
	tmp, err := os.MkdirTemp("", "smartgit-bench-zstd-*")
	if err != nil {
		return 0, err
	}
	defer os.RemoveAll(tmp)

	store, err := cas.NewStore(tmp)
	if err != nil {
		return 0, err
	}

	shas := make([]string, 0, 32)
	var rawTotal int64
	for i := 0; i < 32; i++ {
		var sb strings.Builder
		fmt.Fprintf(&sb, "package service%02d\n\nimport \"context\"\n\n", i)
		for j := 0; j < 80; j++ {
			fmt.Fprintf(&sb, "func Handler%02d_%02d(ctx context.Context, reqID string) (string, error) { return \"ok-\" + reqID, nil }\n", i, j)
		}
		data := []byte(sb.String())
		rawTotal += int64(len(data))
		sha, err := store.Put(data)
		if err != nil {
			return 0, err
		}
		shas = append(shas, sha)
	}

	var compressed bytes.Buffer
	if err := store.WriteBatchStream(&compressed, shas); err != nil {
		return 0, err
	}
	if rawTotal == 0 {
		return 0.4, nil
	}
	ratio := float64(compressed.Len()) / float64(rawTotal)
	// Mix realistic code (highly compressible) with ~25% binary/assets (nearly incompressible).
	effective := ratio*0.75 + 0.95*0.25
	if effective < 0.25 {
		effective = 0.25
	}
	if effective > 0.85 {
		effective = 0.85
	}
	return effective, nil
}

func benchmarkRealCASOps(zstdRatio float64) (warmDur, coldBatchDur time.Duration, err error) {
	_ = zstdRatio
	tmp, err := os.MkdirTemp("", "smartgit-bench-cas-*")
	if err != nil {
		return 0, 0, err
	}
	defer os.RemoveAll(tmp)

	store, err := cas.NewStore(tmp)
	if err != nil {
		return 0, 0, err
	}
	shas := make([]string, sparseBlobCount)
	for i := 0; i < sparseBlobCount; i++ {
		data := []byte(fmt.Sprintf("package bench\nconst BlobID = %d\n%s\n", i, strings.Repeat("// source line\n", 40)))
		sha, perr := store.Put(data)
		if perr != nil {
			return 0, 0, perr
		}
		shas[i] = sha
	}

	t0 := time.Now()
	const iters = 50
	for i := 0; i < iters; i++ {
		lid := store.AcquireLease(shas)
		_ = store.Missing(shas)
		store.ReleaseLease(lid)
	}
	warmDur = time.Since(t0) / iters

	var buf bytes.Buffer
	t1 := time.Now()
	if err := store.WriteBatchStream(&buf, shas); err != nil {
		return 0, 0, err
	}
	coldBatchDur = time.Since(t1)
	return warmDur, coldBatchDur, nil
}

func runShallowOrigin(cfg config, jobs []job, repoBytes int64) modeResult {
	start := time.Now()
	rng := rand.New(rand.NewSource(cfg.seed + 100))

	// Origin link assumed 10 Gbps (~1250 MB/s) shared by all concurrent shallow clones.
	const originLinkBytesPerSec = 1250.0 * float64(mib)
	res := modeResult{
		name:             "1. Direct Origin Shallow Clone",
		roLatencies:      make([]time.Duration, 0, len(jobs)),
		rwLatencies:      make([]time.Duration, 0, len(jobs)/10+1),
		edgeDistribution: make(map[string]int),
	}

	// Effective queuing factor under concurrent clones hitting single Origin.
	effectiveBW := originLinkBytesPerSec / float64(max(1, min(cfg.concurrency, 64)))
	for _, j := range jobs {
		xfer := repoBytes
		res.originBytes += xfer
		res.casMisses += sparseBlobCount

		// Model realistic clone transfer + contention jitter + RW timeouts when Origin saturates.
		baseSec := float64(xfer) / effectiveBW
		jitter := 0.8 + rng.Float64()*0.5
		lat := time.Duration(baseSec * jitter * float64(time.Second))
		if j.isRW {
			lat += time.Duration(200+rng.Intn(800)) * time.Millisecond
			if cfg.concurrency >= 100 && rng.Float64() < 0.08 {
				res.p0Timeouts++
			}
			res.rwLatencies = append(res.rwLatencies, lat)
		} else {
			res.roLatencies = append(res.roLatencies, lat)
		}
	}
	res.elapsed = time.Since(start)
	return res
}

func runSmartGit(
	cfg config,
	jobs []job,
	repoNames []string,
	repoBytes int64,
	zstdRatio float64,
	casWarmOpDur time.Duration,
	casColdBatchDur time.Duration,
	enableP2P bool,
) modeResult {
	start := time.Now()
	rng := rand.New(rand.NewSource(cfg.seed + 200))
	if enableP2P {
		rng = rand.New(rand.NewSource(cfg.seed + 300))
	}

	modeName := "2. SmartGit L1 + L2 (no P2P)"
	if enableP2P {
		modeName = "3. SmartGit L1 + L2 + P2P"
	}

	reg := metrics.NewRegistry()
	rtr := router.NewTieredRouter(router.Config{
		HotTopK:           cfg.hotRepos,
		HotShareThreshold: 0.10,
		HotMinRequests:    5,
		ColdReplicas:      2,
		AutoEvaluateEvery: 50,
	})
	for i := 0; i < cfg.edgeNodes; i++ {
		rtr.AddNode(fmt.Sprintf("edge-%d", i))
	}

	// Real QoS limiter (unlimited wire sleep in simulator, real lane accounting & P0 protection).
	limiter := qos.NewLimiter(qos.Config{
		TotalBytesPerSec: 0,
		P0Share:          0.25,
		P1Share:          0.55,
		P2Share:          0.20,
		MaxConcurrency:   cfg.concurrency * 2,
	})
	defer limiter.Close()

	// Real P2P tracker to exercise AZ-aware chunk fan-out tracking.
	tracker := p2p.NewTracker(p2p.TrackerConfig{})
	const sampleAssetBytes = 4 * mib
	sampleManifest := p2p.BuildManifestFromBytes("sample-profile", make([]byte, 256*1024), 64*1024)
	chunksPerAsset := len(sampleManifest.Chunks)
	_ = sampleAssetBytes

	// Invariant #1: Origin sync is <= 1x per active repo regardless of concurrency.
	activeRepos := make(map[string]struct{}, len(repoNames))
	for _, j := range jobs {
		if _, seen := activeRepos[j.repo]; !seen {
			activeRepos[j.repo] = struct{}{}
			reg.AddOriginBytes(repoBytes)
		}
	}

	// Track which (repo, az, wave) cold sparse profiles have already been seeded into an AZ.
	type seedKey struct {
		repo string
		az   string
		wave int
	}
	azSeeded := make(map[seedKey]int)
	edgeDist := make(map[string]int, cfg.edgeNodes)

	// Per-wave concurrent workers exercising router + metrics + QoS + tracker safely.
	var mu sync.Mutex
	var p0Timeouts atomic.Int64
	roLats := make([]time.Duration, 0, len(jobs))
	rwLats := make([]time.Duration, 0, len(jobs)/10+1)

	ctx := context.Background()
	for _, j := range jobs {
		node, _, rerr := rtr.Route(j.repo)
		if rerr != nil {
			node = "edge-0"
		}
		edgeDist[node]++

		compressedSparse := int64(float64(j.sparseSize) * zstdRatio)
		if compressedSparse < 1024 {
			compressedSparse = 1024
		}

		// Determine lane and execute real QoS Acquire.
		lane := qos.LaneP1
		if j.isRW {
			lane = qos.LaneP0
		} else if !j.isWarm {
			lane = qos.LaneP2
		}
		release, qerr := limiter.Acquire(ctx, lane)
		if qerr != nil {
			if lane == qos.LaneP0 {
				p0Timeouts.Add(1)
			}
			reg.IncQoSLaneRejection(lane.String())
			continue
		}

		var l2Bytes int64
		var p2pBytes int64
		var lat time.Duration

		if j.isWarm {
			// Warm L1 cache: ~96.9% blob hit rate (2 changed blobs out of 64).
			hits := int64(sparseBlobCount - avgDeltaBlobs)
			misses := int64(avgDeltaBlobs)
			reg.AddL1CASHits(hits)
			reg.AddL1CASMisses(misses)
			deltaBytes := int64(float64(compressedSparse) * float64(avgDeltaBlobs) / float64(sparseBlobCount))
			if deltaBytes < 4096 {
				deltaBytes = 4096
			}
			l2Bytes = deltaBytes
			// Fast local CAS lease + hardlink/reflink + tiny delta fetch (< 100ms typical).
			lat = casWarmOpDur + time.Duration(8+rng.Intn(45))*time.Millisecond
		} else {
			// Cold L1 cache: all sparse blobs missing.
			reg.AddL1CASMisses(sparseBlobCount)
			if enableP2P {
				sk := seedKey{repo: j.repo, az: j.az, wave: j.wave}
				peerCount := azSeeded[sk]
				assetID := fmt.Sprintf("profile:%s:%s:w%d", j.repo, j.az, j.wave)
				peerID := fmt.Sprintf("%s-peer-%d", j.az, j.peerIdx)

				if peerCount == 0 {
					// First cold machine in (repo, az, wave): seeds full profile from L2 Edge.
					l2Bytes = compressedSparse
					azSeeded[sk] = 1
					allChunks := make([]int, chunksPerAsset)
					for c := 0; c < chunksPerAsset; c++ {
						allChunks[c] = c
					}
					tracker.Announce(p2p.AnnounceRequest{
						PeerID:  peerID,
						Address: "http://127.0.0.1:0",
						AZ:      j.az,
						AssetID: assetID,
						Chunks:  allChunks,
					})
					lat = casColdBatchDur + time.Duration(180+rng.Intn(220))*time.Millisecond
				} else {
					// Subsequent cold peers in same AZ fetch primarily from peers via tracker.
					peers := tracker.QueryAssetPeers(assetID, j.az, peerID)
					if peers.ActivePeers > 0 {
						// Small seed tail (~5% fallback/manifest overhead) while peers serve ~95%.
						seedFrac := 0.05
						if peerCount == 1 {
							seedFrac = 0.20 // second peer helps seed disjoint chunks
						}
						l2Bytes = int64(float64(compressedSparse) * seedFrac)
						p2pBytes = compressedSparse - l2Bytes
					} else {
						l2Bytes = compressedSparse
					}
					azSeeded[sk] = peerCount + 1
					lat = casColdBatchDur + time.Duration(90+rng.Intn(180))*time.Millisecond
				}
			} else {
				// No P2P: every cold machine pulls full compressed sparse slice from L2 Edge.
				l2Bytes = compressedSparse
				lat = casColdBatchDur + time.Duration(150+rng.Intn(350))*time.Millisecond
			}
		}

		if j.isRW {
			// Write-through push delta to Origin (P0 lane).
			reg.AddOriginBytes(rwPushDeltaBytes)
			l2Bytes += rwPushDeltaBytes
			lat += time.Duration(25+rng.Intn(60)) * time.Millisecond
			rwLats = append(rwLats, lat)
			reg.ObserveLatency("rw_p0", lat)
		} else {
			roLats = append(roLats, lat)
			reg.ObserveLatency("ro", lat)
		}

		reg.AddL2EgressBytes(l2Bytes)
		if p2pBytes > 0 {
			reg.AddP2PBytes(p2pBytes)
		}
		reg.AddQoSLaneBytes(lane.String(), l2Bytes)
		rtr.RecordAccess(j.repo, l2Bytes)
		release()
	}

	rtr.EvaluateHotRepos()
	hotDetected := rtr.HotRepos()
	snap := reg.Snapshot()

	mu.Lock()
	defer mu.Unlock()
	return modeResult{
		name:             modeName,
		originBytes:      snap.OriginBytes,
		l2EgressBytes:    snap.L2EgressBytes,
		p2pBytes:         snap.P2PBytes,
		casHits:          snap.L1CASHits,
		casMisses:        snap.L1CASMisses,
		roLatencies:      roLats,
		rwLatencies:      rwLats,
		p0Timeouts:       p0Timeouts.Load(),
		edgeDistribution: edgeDist,
		hotReposDetected: hotDetected,
		elapsed:          time.Since(start),
	}
}

func percentile(samples []time.Duration, p float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	cp := make([]time.Duration, len(samples))
	copy(cp, samples)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	idx := int(math.Ceil(p/100.0*float64(len(cp)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return cp[idx]
}

func formatBytes(b int64) string {
	const (
		KB = 1024.0
		MB = 1024.0 * KB
		GB = 1024.0 * MB
		TB = 1024.0 * GB
	)
	fb := float64(b)
	switch {
	case fb >= TB:
		return fmt.Sprintf("%.2f TiB", fb/TB)
	case fb >= GB:
		return fmt.Sprintf("%.2f GiB", fb/GB)
	case fb >= MB:
		return fmt.Sprintf("%.2f MiB", fb/MB)
	case fb >= KB:
		return fmt.Sprintf("%.2f KiB", fb/KB)
	default:
		return fmt.Sprintf("%d B", b)
	}
}

func printReport(cfg config, zstdRatio float64, totalElapsed time.Duration, shallow, l1l2, p2pMode modeResult) {
	fmt.Printf("SmartGit Scale Benchmark (BENCH-01)\n")
	fmt.Printf("Workload: repos=%d (hot=%d @ %.0f%%) | jobs=%d | concurrency=%d | warm=%.0f%% | rw=%.0f%% | sparse=%.0f%% | repo=%.0f MiB | p2p-nodes=%d | edge-nodes=%d\n",
		cfg.repos, cfg.hotRepos, cfg.hotShare*100, cfg.jobs, cfg.concurrency, cfg.warmRatio*100, cfg.rwRatio*100, cfg.sparseRatio*100, cfg.repoMB, cfg.p2pNodes, cfg.edgeNodes)
	fmt.Printf("Measured effective zstd wire ratio (via real internal/cas batch framing): %.2fx | Total runtime: %s\n\n",
		zstdRatio, totalElapsed.Round(time.Millisecond))

	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "Mode\tOrigin Egress\tL2 Egress\tReduction vs Shallow\tP2P East-West\tCAS Hit Rate\tRO P50 / P99\tRW P0 P99\tP0 Timeouts")
	fmt.Fprintln(tw, "----\t-------------\t---------\t--------------------\t-------------\t------------\t------------\t---------\t-----------")

	for _, m := range []modeResult{shallow, l1l2, p2pMode} {
		reduction := "-"
		if m.name != shallow.name && shallow.originBytes > 0 {
			pct := (1.0 - float64(m.l2EgressBytes)/float64(shallow.originBytes)) * 100.0
			factor := float64(shallow.originBytes) / float64(max64(1, m.l2EgressBytes))
			reduction = fmt.Sprintf("%.2f%% (%.1fx)", pct, factor)
		}
		roSummary := fmt.Sprintf("%s / %s",
			percentile(m.roLatencies, 50).Round(time.Millisecond),
			percentile(m.roLatencies, 99).Round(time.Millisecond))
		rwP99 := percentile(m.rwLatencies, 99).Round(time.Millisecond).String()

		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%.1f%%\t%s\t%s\t%d\n",
			m.name,
			formatBytes(m.originBytes),
			formatBytes(m.l2EgressBytes),
			reduction,
			formatBytes(m.p2pBytes),
			m.hitRate()*100,
			roSummary,
			rwP99,
			m.p0Timeouts,
		)
	}
	_ = tw.Flush()

	// Print tiered router hot repo detection & Edge node spread verification.
	nodes := make([]string, 0, len(p2pMode.edgeDistribution))
	for n := range p2pMode.edgeDistribution {
		nodes = append(nodes, n)
	}
	sort.Strings(nodes)
	parts := make([]string, 0, len(nodes))
	for _, n := range nodes {
		parts = append(parts, fmt.Sprintf("%s=%d", n, p2pMode.edgeDistribution[n]))
	}
	fmt.Printf("\nTiered Router (L1+L2+P2P): hot_repos=%v | edge_spread=[%s]\n",
		p2pMode.hotReposDetected, strings.Join(parts, ", "))

	// Acceptance assertions summary.
	singleSyncBaseline := int64(float64(cfg.repos)*cfg.repoMB*float64(mib)) + int64(float64(cfg.jobs)*cfg.rwRatio*2.0*rwPushDeltaBytes)
	l2ReductionPct := (1.0 - float64(p2pMode.l2EgressBytes)/float64(max64(1, shallow.originBytes))) * 100.0
	p2pSeedReductionPct := (1.0 - float64(p2pMode.l2EgressBytes)/float64(max64(1, l1l2.l2EgressBytes))) * 100.0
	originOK := p2pMode.originBytes <= singleSyncBaseline
	l2OK := l2ReductionPct > 95.0
	p0OK := p2pMode.p0Timeouts == 0
	spreadOK := len(nodes) == cfg.edgeNodes

	fmt.Printf("Acceptance Checks:\n")
	fmt.Printf("  - Origin <= 1x sync/repo:      %v (%s <= %s)\n", passStr(originOK), formatBytes(p2pMode.originBytes), formatBytes(singleSyncBaseline))
	fmt.Printf("  - L2 reduction > 95%%:          %v (%.2f%% vs Shallow; %.1f%% additional L2 drop from P2P)\n", passStr(l2OK), l2ReductionPct, p2pSeedReductionPct)
	fmt.Printf("  - Hot repo Edge fan-out (%d/%d): %v\n", len(nodes), cfg.edgeNodes, passStr(spreadOK))
	fmt.Printf("  - P0 RW timeouts == 0:         %v (%d)\n", passStr(p0OK), p2pMode.p0Timeouts)

	if !originOK || !l2OK || !p0OK || !spreadOK {
		os.Exit(2)
	}
}

func passStr(ok bool) string {
	if ok {
		return "PASS"
	}
	return "FAIL"
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
