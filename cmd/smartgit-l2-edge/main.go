package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/sun/smartgit/internal/l2edge"
	"github.com/sun/smartgit/internal/l2sync"
	"github.com/sun/smartgit/internal/metrics"
	"github.com/sun/smartgit/internal/p2p"
	"github.com/sun/smartgit/internal/qos"
	"github.com/sun/smartgit/internal/router"
)

func main() {
	var (
		listen          = flag.String("listen", "127.0.0.1:8080", "HTTP/2 cleartext (h2c) + HTTP/1.1 listen address")
		dataDir         = flag.String("data-dir", "./data/l2-edge", "Data directory for mirrors, CAS, singleflight, and profiles")
		reposFlag       = flag.String("repos", "", "Comma-separated repo mappings: name=originURL,name2=originURL2")
		syncInterval    = flag.Duration("sync-interval", 5*time.Second, "Background Origin sync interval (0 to disable)")
		refCacheTTL     = flag.Duration("ref-cache-ttl", 1500*time.Millisecond, "In-memory ref lookup cache TTL")
		bandwidthBps    = flag.Int64("bandwidth-bps", 0, "Global QoS egress bandwidth cap in bytes/sec (0 for unlimited)")
		maxConcurrency  = flag.Int("max-concurrency", 0, "Max concurrent requests before P2 overload shedding (0 to disable)")
		chunkSize       = flag.Int64("chunk-size", p2p.DefaultChunkSize, "P2P chunk size in bytes for Sparse Profile archives")
		sfMaxBytes      = flag.Int64("sf-max-bytes", 2<<30, "Singleflight disk cache max bytes")
		edgeNodes       = flag.String("edge-nodes", "", "Comma-separated L2 edge node IDs for TieredRouter")
		nodeID          = flag.String("node-id", "edge-1", "This L2 edge node ID")
		bundleURI       = flag.String("bundle-uri", "", "Optional base URL advertised in Protocol v2 bundle-uri responses")
		gitBin          = flag.String("git-bin", "git", "Path to git binary")
	)
	flag.Parse()

	reg := metrics.NewRegistry()
	syncMgr, err := l2sync.NewManager(l2sync.Config{
		DataDir:     *dataDir,
		RefCacheTTL: *refCacheTTL,
		Metrics:     reg,
		GitBinary:   *gitBin,
	})
	if err != nil {
		log.Fatalf("init l2sync manager: %v", err)
	}
	if err := registerRepos(syncMgr, *reposFlag); err != nil {
		log.Fatalf("register repos: %v", err)
	}

	limiter := qos.NewLimiter(qos.Config{
		TotalBytesPerSec: *bandwidthBps,
		MaxConcurrency:   *maxConcurrency,
	})
	defer limiter.Close()

	rt := router.NewTieredRouter(router.Config{})
	for _, n := range strings.Split(*edgeNodes, ",") {
		if n = strings.TrimSpace(n); n != "" {
			rt.AddNode(n)
		}
	}
	if len(rt.Nodes()) == 0 && *nodeID != "" {
		rt.AddNode(*nodeID)
	}

	edgeSrv, err := l2edge.NewServer(l2edge.Config{
		Sync:                 syncMgr,
		DataDir:              *dataDir,
		QoS:                  limiter,
		Metrics:              reg,
		Router:               rt,
		ChunkSize:            *chunkSize,
		SingleflightMaxBytes: *sfMaxBytes,
		GitBinary:            *gitBin,
		NodeID:               *nodeID,
		BundleURI:            *bundleURI,
	})
	if err != nil {
		log.Fatalf("init l2edge server: %v", err)
	}
	defer edgeSrv.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *syncInterval > 0 {
		syncMgr.StartPeriodicSync(ctx, *syncInterval)
	}

	httpSrv := edgeSrv.NewHTTPServer(*listen)
	go func() {
		log.Printf("smartgit-l2-edge listening on %s (data-dir=%s repos=%v nodes=%v)", *listen, *dataDir, syncMgr.Repos(), rt.Nodes())
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server error: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)
}

func registerRepos(mgr *l2sync.Manager, raw string) error {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		parts := strings.SplitN(entry, "=", 2)
		if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
			return fmt.Errorf("invalid --repos entry %q (expected name=url)", entry)
		}
		name := strings.TrimSpace(parts[0])
		origin := strings.TrimSpace(parts[1])
		if err := mgr.RegisterRepo(name, origin); err != nil {
			return fmt.Errorf("register %s (%s): %w", name, origin, err)
		}
	}
	return nil
}
