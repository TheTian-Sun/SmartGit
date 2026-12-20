package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/sun/smartgit/internal/l2sync"
	"github.com/sun/smartgit/internal/metrics"
)

func main() {
	var (
		listen       = flag.String("listen", "127.0.0.1:8081", "HTTP listen address for sync admin/metrics API")
		dataDir      = flag.String("data-dir", "./data/l2-sync", "Data directory for bare git mirrors")
		reposFlag    = flag.String("repos", "", "Comma-separated repo mappings: name=originURL,name2=originURL2")
		syncInterval = flag.Duration("sync-interval", 5*time.Second, "Background Origin sync interval (0 to disable)")
		refCacheTTL  = flag.Duration("ref-cache-ttl", 1500*time.Millisecond, "In-memory ref lookup cache TTL")
		gitBin       = flag.String("git-bin", "git", "Path to git binary")
	)
	flag.Parse()

	reg := metrics.NewRegistry()
	mgr, err := l2sync.NewManager(l2sync.Config{
		DataDir:     *dataDir,
		RefCacheTTL: *refCacheTTL,
		Metrics:     reg,
		GitBinary:   *gitBin,
	})
	if err != nil {
		log.Fatalf("init l2sync manager: %v", err)
	}

	if err := registerRepos(mgr, *reposFlag); err != nil {
		log.Fatalf("register repos: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *syncInterval > 0 {
		mgr.StartPeriodicSync(ctx, *syncInterval)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.Handle("/metrics", reg.Handler())
	mux.HandleFunc("/v1/sync/repos", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"repos": mgr.Repos()})
	})
	mux.HandleFunc("/v1/sync/trigger/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		repo := strings.TrimPrefix(r.URL.Path, "/v1/sync/trigger/")
		if err := mgr.SyncRepo(r.Context(), repo); err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"synced"}`))
	})

	srv := &http.Server{
		Addr:    *listen,
		Handler: mux,
	}

	go func() {
		log.Printf("smartgit-l2-sync listening on %s (data-dir=%s repos=%v)", *listen, *dataDir, mgr.Repos())
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server error: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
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
