package l2edge

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sun/smartgit/internal/cas"
	"github.com/sun/smartgit/internal/gitproto"
	"github.com/sun/smartgit/internal/l2sync"
	"github.com/sun/smartgit/internal/metrics"
	"github.com/sun/smartgit/internal/p2p"
	"github.com/sun/smartgit/internal/qos"
	"github.com/sun/smartgit/internal/router"
	"github.com/sun/smartgit/internal/singleflight"
	"github.com/sun/smartgit/internal/sparse"
)

const (
	defaultMaxBatchSHAs        = 500
	defaultMaxBatchBytes       = int64(32 << 20) // 32 MiB
	defaultSingleflightMaxByte = int64(2 << 30)  // 2 GiB
)

// Config configures an L2 Edge HTTP/2 server.
type Config struct {
	// Sync is the multi-repo bare-mirror manager (required).
	Sync *l2sync.Manager
	// DataDir stores CAS blobs, singleflight cache, and generated profile archives
	// when explicit stores are not injected.
	DataDir string
	// CAS optionally provides a pre-built CAS store.
	CAS *cas.Store
	// Singleflight optionally provides a pre-built streaming singleflight group.
	Singleflight *singleflight.StreamGroup
	// QoS optionally provides a 3-lane bandwidth limiter and circuit breaker.
	QoS *qos.Limiter
	// Metrics optionally provides a Prometheus metrics registry.
	Metrics *metrics.Registry
	// Router optionally provides a hot/cold tiered router.
	Router *router.TieredRouter
	// Tracker optionally provides an AZ-aware P2P tracker.
	Tracker *p2p.Tracker
	// Seed optionally provides a P2P seed server for profile archives.
	Seed *p2p.SeedServer
	// ChunkSize configures P2P chunking for sparse profile archives. Defaults to p2p.DefaultChunkSize.
	ChunkSize int64
	// MaxBatchSHAs limits /blobs/batch SHA count. Defaults to 500.
	MaxBatchSHAs int
	// MaxBatchBytes limits /blobs/batch total uncompressed blob bytes. Defaults to 32 MiB.
	MaxBatchBytes int64
	// SingleflightMaxBytes caps disk cache size when creating a default StreamGroup. Defaults to 2 GiB.
	SingleflightMaxBytes int64
	// GitBinary optionally overrides the git binary path. Defaults to "git".
	GitBinary string
	// NodeID optionally registers this Edge node ID into Router if Router has no nodes.
	NodeID string
	// BundleURI optionally specifies a base URL advertised in Protocol v2 bundle-uri responses.
	BundleURI string
}

type profileEntry struct {
	assetID  string
	filePath string
	manifest *p2p.ChunkManifest
	modTime  time.Time
}

type sseClient struct {
	repo string
	ch   chan l2sync.RefEvent
}

// Server implements all L2 Edge HTTP/2 APIs defined in SPEC Section 2.1.
type Server struct {
	cfg         Config
	sync        *l2sync.Manager
	cas         *cas.Store
	sf          *singleflight.StreamGroup
	qos         *qos.Limiter
	metrics     *metrics.Registry
	router      *router.TieredRouter
	tracker     *p2p.Tracker
	seed        *p2p.SeedServer
	p2pMux      *http.ServeMux
	profilesDir string
	gitBin      string
	ownQoS      bool

	profMu   sync.RWMutex
	profiles map[string]*profileEntry // assetID -> profileEntry

	sseMu      sync.RWMutex
	sseClients map[*sseClient]struct{}

	closed atomic.Bool
}

// NewServer constructs a fully wired L2 Edge Server.
func NewServer(cfg Config) (*Server, error) {
	if cfg.Sync == nil {
		return nil, errors.New("l2edge: Sync manager must not be nil")
	}
	if cfg.ChunkSize <= 0 {
		cfg.ChunkSize = p2p.DefaultChunkSize
	}
	if cfg.MaxBatchSHAs <= 0 {
		cfg.MaxBatchSHAs = defaultMaxBatchSHAs
	}
	if cfg.MaxBatchBytes <= 0 {
		cfg.MaxBatchBytes = defaultMaxBatchBytes
	}
	if cfg.SingleflightMaxBytes <= 0 {
		cfg.SingleflightMaxBytes = defaultSingleflightMaxByte
	}
	gitBin := strings.TrimSpace(cfg.GitBinary)
	if gitBin == "" {
		gitBin = "git"
	}

	var absData string
	if cfg.DataDir != "" {
		var err error
		absData, err = filepath.Abs(cfg.DataDir)
		if err != nil {
			return nil, fmt.Errorf("l2edge: resolve DataDir: %w", err)
		}
	}

	casStore := cfg.CAS
	if casStore == nil {
		if absData == "" {
			return nil, errors.New("l2edge: either DataDir or CAS must be provided")
		}
		var err error
		casStore, err = cas.NewStore(filepath.Join(absData, "cas"))
		if err != nil {
			return nil, fmt.Errorf("l2edge: create CAS store: %w", err)
		}
	}

	sfGroup := cfg.Singleflight
	if sfGroup == nil {
		if absData == "" {
			return nil, errors.New("l2edge: either DataDir or Singleflight must be provided")
		}
		var err error
		sfGroup, err = singleflight.NewStreamGroup(filepath.Join(absData, "sf"), cfg.SingleflightMaxBytes)
		if err != nil {
			return nil, fmt.Errorf("l2edge: create singleflight group: %w", err)
		}
	}

	var profilesDir string
	if absData != "" {
		profilesDir = filepath.Join(absData, "profiles")
	} else {
		profilesDir = filepath.Join(casStore.Root(), "..", "profiles")
	}
	if err := os.MkdirAll(profilesDir, 0o755); err != nil {
		return nil, fmt.Errorf("l2edge: mkdir profiles: %w", err)
	}

	limiter := cfg.QoS
	ownQoS := false
	if limiter == nil {
		limiter = qos.NewLimiter(qos.Config{})
		ownQoS = true
	}
	reg := cfg.Metrics
	if reg == nil {
		reg = metrics.NewRegistry()
	}
	rt := cfg.Router
	if rt == nil {
		rt = router.NewTieredRouter(router.Config{})
	}
	if cfg.NodeID != "" && len(rt.Nodes()) == 0 {
		rt.AddNode(cfg.NodeID)
	}
	tracker := cfg.Tracker
	if tracker == nil {
		tracker = p2p.NewTracker(p2p.TrackerConfig{})
	}
	seed := cfg.Seed
	if seed == nil {
		seed = p2p.NewSeedServer()
	}

	p2pMux := http.NewServeMux()
	tracker.RegisterRoutes(p2pMux)
	seed.RegisterRoutes(p2pMux)

	s := &Server{
		cfg:         cfg,
		sync:        cfg.Sync,
		cas:         casStore,
		sf:          sfGroup,
		qos:         limiter,
		metrics:     reg,
		router:      rt,
		tracker:     tracker,
		seed:        seed,
		p2pMux:      p2pMux,
		profilesDir: profilesDir,
		gitBin:      gitBin,
		ownQoS:      ownQoS,
		profiles:    make(map[string]*profileEntry),
		sseClients:  make(map[*sseClient]struct{}),
	}

	// Automatically fan out ref updates from l2sync to SSE subscribers.
	cfg.Sync.OnRefUpdate(s.BroadcastRefEvent)
	return s, nil
}

// Accessors for E2E wiring and inspection.
func (s *Server) Sync() *l2sync.Manager              { return s.sync }
func (s *Server) CAS() *cas.Store                    { return s.cas }
func (s *Server) Singleflight() *singleflight.StreamGroup { return s.sf }
func (s *Server) QoS() *qos.Limiter                  { return s.qos }
func (s *Server) Metrics() *metrics.Registry         { return s.metrics }
func (s *Server) Router() *router.TieredRouter       { return s.router }
func (s *Server) Tracker() *p2p.Tracker              { return s.tracker }
func (s *Server) Seed() *p2p.SeedServer              { return s.seed }
func (s *Server) Handler() http.Handler              { return s }

// Close releases resources owned by Server.
func (s *Server) Close() {
	if s.closed.Swap(true) {
		return
	}
	if s.ownQoS {
		s.qos.Close()
	}
	s.sseMu.Lock()
	for c := range s.sseClients {
		close(c.ch)
		delete(s.sseClients, c)
	}
	s.sseMu.Unlock()
}

// BroadcastRefEvent sends a ref update event to all active SSE subscribers.
func (s *Server) BroadcastRefEvent(ev l2sync.RefEvent) {
	if s.closed.Load() {
		return
	}
	if ev.Time.IsZero() {
		ev.Time = time.Now().UTC()
	}
	s.sseMu.RLock()
	for c := range s.sseClients {
		if c.repo != "" && c.repo != ev.Repo {
			continue
		}
		select {
		case c.ch <- ev:
		default:
			// Drop for slow consumer to prevent blocking write-through push path.
		}
	}
	s.sseMu.RUnlock()
}

// ListenAndServe starts an HTTP/1.1 + HTTP/2 cleartext (h2c) server on addr.
func (s *Server) ListenAndServe(addr string) error {
	var protos http.Protocols
	protos.SetHTTP1(true)
	protos.SetUnencryptedHTTP2(true)
	srv := &http.Server{
		Addr:      addr,
		Handler:   s,
		Protocols: &protos,
	}
	return srv.ListenAndServe()
}

// NewHTTPServer returns a configured *http.Server supporting HTTP/1.1 and cleartext HTTP/2 (h2c).
func (s *Server) NewHTTPServer(addr string) *http.Server {
	var protos http.Protocols
	protos.SetHTTP1(true)
	protos.SetUnencryptedHTTP2(true)
	return &http.Server{
		Addr:      addr,
		Handler:   s,
		Protocols: &protos,
	}
}

// ServeHTTP dispatches all L2 Edge endpoints with the No-Double-Compression guard active.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Never apply HTTP gzip/deflate compression on responses (SPEC Invariant 6).
	w.Header().Del("Content-Encoding")

	p := r.URL.Path

	switch p {
	case "/healthz":
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
		return
	case "/metrics":
		s.metrics.Handler().ServeHTTP(w, r)
		return
	case "/v1/router/status":
		s.handleRouterStatus(w, r)
		return
	case "/v1/events/refs":
		s.handleRefEvents(w, r)
		return
	case "/v1/p2p/announce", "/v1/p2p/peers":
		s.p2pMux.ServeHTTP(w, r)
		return
	case "/v1/p2p/chunk", "/v1/p2p/asset":
		s.handleP2PSeedBinary(w, r)
		return
	case "/v1/p2p/manifest":
		s.p2pMux.ServeHTTP(w, r)
		return
	}

	if strings.HasPrefix(p, "/v1/repos/") {
		s.dispatchRepoAPI(w, r, strings.TrimPrefix(p, "/v1/repos/"))
		return
	}

	// Standard Git Smart HTTP: /{repo}.git/{info/refs,git-upload-pack,git-receive-pack}
	if repo, action, ok := parseGitSmartHTTPPath(p); ok {
		switch action {
		case "info/refs":
			s.handleInfoRefs(w, r, repo)
		case "git-upload-pack":
			s.handleUploadPack(w, r, repo)
		case "git-receive-pack":
			s.handleReceivePack(w, r, repo)
		default:
			http.NotFound(w, r)
		}
		return
	}

	http.NotFound(w, r)
}

func parseGitSmartHTTPPath(p string) (repo, action string, ok bool) {
	trimmed := strings.TrimPrefix(p, "/")
	if trimmed == "" || strings.HasPrefix(trimmed, "v1/") {
		return "", "", false
	}
	parts := strings.SplitN(trimmed, "/", 2)
	if len(parts) != 2 {
		return "", "", false
	}
	if !strings.HasSuffix(parts[0], ".git") {
		return "", "", false
	}
	repo = strings.TrimSuffix(parts[0], ".git")
	if repo == "" {
		return "", "", false
	}
	return repo, parts[1], true
}

func (s *Server) dispatchRepoAPI(w http.ResponseWriter, r *http.Request, rest string) {
	// rest = "{repo}/{subpath...}"
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 {
		http.NotFound(w, r)
		return
	}
	repo := strings.TrimSuffix(rest[:slash], ".git")
	sub := rest[slash+1:]

	switch {
	case strings.HasPrefix(sub, "trees/"):
		sha := strings.TrimPrefix(sub, "trees/")
		s.handleTreeManifest(w, r, repo, sha)
	case sub == "blobs/batch":
		s.handleBlobsBatch(w, r, repo)
	case strings.HasPrefix(sub, "profiles/"):
		s.handleProfile(w, r, repo, strings.TrimPrefix(sub, "profiles/"))
	case strings.HasPrefix(sub, "refs/"):
		ref := strings.TrimPrefix(sub, "refs/")
		s.handleRefLookup(w, r, repo, ref)
	default:
		http.NotFound(w, r)
	}
}

func (s *Server) handleRouterStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	repos := s.sync.Repos()
	tiers := make(map[string]string, len(repos))
	for _, repo := range repos {
		tiers[repo] = s.router.TierOf(repo).String()
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"nodes":      s.router.Nodes(),
		"hot_repos":  s.router.HotRepos(),
		"repo_tiers": tiers,
	})
}

func (s *Server) handleRefEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	release, err := s.qos.Acquire(r.Context(), qos.LaneP0)
	if err != nil {
		s.writeQoSError(w, qos.LaneP0, err)
		return
	}
	defer release()

	repoFilter := strings.TrimSuffix(strings.TrimSpace(r.URL.Query().Get("repo")), ".git")
	client := &sseClient{
		repo: repoFilter,
		ch:   make(chan l2sync.RefEvent, 64),
	}
	s.sseMu.Lock()
	s.sseClients[client] = struct{}{}
	s.sseMu.Unlock()
	defer func() {
		s.sseMu.Lock()
		delete(s.sseClients, client)
		s.sseMu.Unlock()
	}()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.Header().Set("X-SmartGit-QoS-Lane", qos.LaneP0.String())
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, ": connected\n\n")
	flusher.Flush()

	for {
		select {
		case <-r.Context().Done():
			return
		case ev, open := <-client.ch:
			if !open {
				return
			}
			b, err := json.Marshal(ev)
			if err != nil {
				continue
			}
			if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func (s *Server) handleP2PSeedBinary(w http.ResponseWriter, r *http.Request) {
	cw := &noCompressCountingWriter{
		ResponseWriter: w,
		onWrite: func(n int64) {
			s.metrics.AddL2EgressBytes(n)
			s.metrics.AddQoSLaneBytes(qos.LaneP2.String(), n)
		},
	}
	s.p2pMux.ServeHTTP(cw, r)
}

func (s *Server) handleRefLookup(w http.ResponseWriter, r *http.Request, repo, ref string) {
	start := time.Now()
	defer func() { s.metrics.ObserveLatency("refs", time.Since(start)) }()

	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	release, err := s.qos.Acquire(r.Context(), qos.LaneP0)
	if err != nil {
		s.writeQoSError(w, qos.LaneP0, err)
		return
	}
	defer release()

	sha, err := s.sync.ResolveRef(r.Context(), repo, ref)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, l2sync.ErrRepoNotFound) || errors.Is(err, l2sync.ErrRefNotFound) {
			status = http.StatusNotFound
		}
		http.Error(w, err.Error(), status)
		return
	}

	payload, _ := json.Marshal(map[string]string{
		"repo":       repo,
		"ref":        ref,
		"sha":        sha,
		"commit_sha": sha,
	})
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-SmartGit-QoS-Lane", qos.LaneP0.String())
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(payload)
	s.metrics.AddL2EgressBytes(int64(len(payload)))
	s.metrics.AddQoSLaneBytes(qos.LaneP0.String(), int64(len(payload)))
	s.router.RecordAccess(repo, int64(len(payload)))
}

func (s *Server) handleTreeManifest(w http.ResponseWriter, r *http.Request, repo, sha string) {
	start := time.Now()
	defer func() { s.metrics.ObserveLatency("trees", time.Since(start)) }()

	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	release, err := s.qos.Acquire(r.Context(), qos.LaneP0)
	if err != nil {
		s.writeQoSError(w, qos.LaneP0, err)
		return
	}
	defer release()

	paths := parsePathsQuery(r)
	manifest, err := s.sync.TreeManifest(r.Context(), repo, sha, paths)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, l2sync.ErrRepoNotFound) || errors.Is(err, l2sync.ErrRefNotFound) {
			status = http.StatusNotFound
		}
		http.Error(w, err.Error(), status)
		return
	}

	payload, err := json.Marshal(manifest)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	w.Header().Set("X-SmartGit-QoS-Lane", qos.LaneP0.String())
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(payload)
	s.metrics.AddL2EgressBytes(int64(len(payload)))
	s.metrics.AddQoSLaneBytes(qos.LaneP0.String(), int64(len(payload)))
	s.router.RecordAccess(repo, int64(len(payload)))
}

type batchBlobsRequest struct {
	SHAs []string `json:"shas"`
}

func (s *Server) handleBlobsBatch(w http.ResponseWriter, r *http.Request, repo string) {
	start := time.Now()
	defer func() { s.metrics.ObserveLatency("blobs_batch", time.Since(start)) }()

	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	release, err := s.qos.Acquire(r.Context(), qos.LaneP1)
	if err != nil {
		s.writeQoSError(w, qos.LaneP1, err)
		return
	}
	defer release()

	if !s.sync.HasRepo(repo) {
		http.Error(w, "repository not found", http.StatusNotFound)
		return
	}

	var req batchBlobsRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 4<<20)).Decode(&req); err != nil {
		http.Error(w, "invalid json: "+err.Error(), http.StatusBadRequest)
		return
	}
	if len(req.SHAs) > s.cfg.MaxBatchSHAs {
		http.Error(w, fmt.Sprintf("batch size %d exceeds limit %d", len(req.SHAs), s.cfg.MaxBatchSHAs), http.StatusBadRequest)
		return
	}
	if len(req.SHAs) == 0 {
		w.Header().Set("Content-Type", "application/zstd")
		w.Header().Del("Content-Encoding")
		w.Header().Set("X-SmartGit-QoS-Lane", qos.LaneP1.String())
		_ = cas.WriteBatchStream(w, nil)
		return
	}

	missingBefore := len(s.cas.Missing(req.SHAs))
	hits := len(req.SHAs) - missingBefore
	if hits > 0 {
		s.metrics.AddL2CacheHits(int64(hits))
	}
	if missingBefore > 0 {
		s.metrics.AddL2CacheMisses(int64(missingBefore))
	}

	if err := s.sync.EnsureBlobsInCAS(r.Context(), repo, s.cas, req.SHAs); err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, cas.ErrNotFound) {
			status = http.StatusNotFound
		} else if errors.Is(err, cas.ErrInvalidSHA) {
			status = http.StatusBadRequest
		}
		http.Error(w, err.Error(), status)
		return
	}

	var totalRaw int64
	for _, sha := range req.SHAs {
		info, err := s.cas.Stat(sha)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		totalRaw += info.Size
	}
	if s.cfg.MaxBatchBytes > 0 && totalRaw > s.cfg.MaxBatchBytes {
		http.Error(w, fmt.Sprintf("batch payload %d bytes exceeds limit %d bytes", totalRaw, s.cfg.MaxBatchBytes), http.StatusRequestEntityTooLarge)
		return
	}

	var egress atomic.Int64
	cw := &noCompressCountingWriter{
		ResponseWriter: w,
		onWrite: func(n int64) {
			egress.Add(n)
			s.metrics.AddL2EgressBytes(n)
			s.metrics.AddQoSLaneBytes(qos.LaneP1.String(), n)
		},
	}
	w.Header().Set("Content-Type", "application/zstd")
	w.Header().Del("Content-Encoding")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-SmartGit-QoS-Lane", qos.LaneP1.String())
	w.WriteHeader(http.StatusOK)

	tw := s.qos.WrapWriter(r.Context(), qos.LaneP1, cw)
	_ = s.cas.WriteBatchStream(tw, req.SHAs)
	s.router.RecordAccess(repo, egress.Load())
}

func (s *Server) handleProfile(w http.ResponseWriter, r *http.Request, repo, rest string) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	parts := strings.Split(rest, "/")
	if len(parts) < 2 || len(parts) > 3 {
		http.NotFound(w, r)
		return
	}
	sha := parts[0]
	profileHash := parts[1]
	wantManifest := false
	if len(parts) == 3 {
		if parts[2] != "manifest" {
			http.NotFound(w, r)
			return
		}
		wantManifest = true
	}

	lane := qos.LaneP2
	if wantManifest {
		lane = qos.LaneP0
	}
	start := time.Now()
	defer func() {
		op := "profile"
		if wantManifest {
			op = "profile_manifest"
		}
		s.metrics.ObserveLatency(op, time.Since(start))
	}()

	release, err := s.qos.Acquire(r.Context(), lane)
	if err != nil {
		s.writeQoSError(w, lane, err)
		return
	}
	defer release()

	commitSHA, err := s.sync.ResolveRef(r.Context(), repo, sha)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, l2sync.ErrRepoNotFound) || errors.Is(err, l2sync.ErrRefNotFound) {
			status = http.StatusNotFound
		}
		http.Error(w, err.Error(), status)
		return
	}

	paths := parsePathsQuery(r)
	if len(paths) > 0 {
		computed := sparse.ProfileHash(paths)
		if profileHash == "" || profileHash == "auto" {
			profileHash = computed
		} else if profileHash != computed {
			http.Error(w, fmt.Sprintf("profile_hash mismatch: got %s, expected %s", profileHash, computed), http.StatusBadRequest)
			return
		}
	}

	entry, err := s.ensureProfile(r.Context(), repo, commitSHA, profileHash, paths)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, l2sync.ErrRepoNotFound) || errors.Is(err, l2sync.ErrRefNotFound) {
			status = http.StatusNotFound
		}
		http.Error(w, err.Error(), status)
		return
	}

	if wantManifest {
		payload, _ := json.Marshal(entry.manifest)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		w.Header().Set("X-SmartGit-QoS-Lane", qos.LaneP0.String())
		w.Header().Set("X-SmartGit-Asset-ID", entry.assetID)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
		s.metrics.AddL2EgressBytes(int64(len(payload)))
		s.metrics.AddQoSLaneBytes(qos.LaneP0.String(), int64(len(payload)))
		s.router.RecordAccess(repo, int64(len(payload)))
		return
	}

	f, err := os.Open(entry.filePath)
	if err != nil {
		http.Error(w, "profile archive missing", http.StatusNotFound)
		return
	}
	defer f.Close()

	var egress atomic.Int64
	cw := &noCompressCountingWriter{
		ResponseWriter: w,
		onWrite: func(n int64) {
			egress.Add(n)
			s.metrics.AddL2EgressBytes(n)
			s.metrics.AddQoSLaneBytes(qos.LaneP2.String(), n)
		},
	}
	qw := &qosResponseWriter{
		ResponseWriter: cw,
		writer:         s.qos.WrapWriter(r.Context(), qos.LaneP2, cw),
	}

	w.Header().Set("Content-Type", "application/zstd")
	w.Header().Del("Content-Encoding")
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	w.Header().Set("X-SmartGit-QoS-Lane", qos.LaneP2.String())
	w.Header().Set("X-SmartGit-Asset-ID", entry.assetID)

	http.ServeContent(qw, r, entry.assetID+".sgsa", entry.modTime, f)
	s.router.RecordAccess(repo, egress.Load())
}

func (s *Server) ensureProfile(ctx context.Context, repo, commitSHA, profileHash string, paths []string) (*profileEntry, error) {
	assetID := fmt.Sprintf("%s-%s-%s", repo, commitSHA, profileHash)

	s.profMu.RLock()
	if e, ok := s.profiles[assetID]; ok {
		if _, err := os.Stat(e.filePath); err == nil {
			s.profMu.RUnlock()
			s.metrics.IncL2CacheHit()
			return e, nil
		}
	}
	s.profMu.RUnlock()

	keySum := sha256.Sum256([]byte(assetID))
	profilePath := filepath.Join(s.profilesDir, hex.EncodeToString(keySum[:])+".sgsa")

	// Check if already materialized on disk (e.g. from previous process run).
	if info, err := os.Stat(profilePath); err == nil {
		manifest, merr := p2p.BuildManifest(assetID, profilePath, s.cfg.ChunkSize)
		if merr == nil {
			e := &profileEntry{
				assetID:  assetID,
				filePath: profilePath,
				manifest: manifest,
				modTime:  info.ModTime(),
			}
			s.seed.RegisterAsset(manifest, profilePath)
			s.profMu.Lock()
			s.profiles[assetID] = e
			s.profMu.Unlock()
			s.metrics.IncL2CacheHit()
			return e, nil
		}
	}

	if len(paths) == 0 {
		return nil, fmt.Errorf("%w: profile %s not cached and no paths query supplied", os.ErrNotExist, assetID)
	}

	sfKey := "profile:" + assetID
	rc, res, err := s.sf.Open(ctx, sfKey, func(pctx context.Context, pw io.Writer) error {
		return s.sync.BuildProfileArchive(pctx, repo, commitSHA, paths, pw)
	})
	if err != nil {
		return nil, err
	}
	if res.CacheHit {
		s.metrics.IncL2CacheHit()
	} else if res.Shared {
		s.metrics.IncSingleflightFollower()
	} else {
		s.metrics.IncL2CacheMiss()
		s.metrics.IncSingleflightLeader()
	}

	// Copy the singleflight stream into a stable profile file on disk if not yet present.
	tmpFile, err := os.CreateTemp(s.profilesDir, "prof-*.tmp")
	if err != nil {
		_ = rc.Close()
		return nil, err
	}
	tmpPath := tmpFile.Name()
	_, copyErr := io.Copy(tmpFile, rc)
	closeErr := tmpFile.Close()
	_ = rc.Close()
	if copyErr != nil || closeErr != nil {
		_ = os.Remove(tmpPath)
		if copyErr != nil {
			return nil, copyErr
		}
		return nil, closeErr
	}

	s.profMu.Lock()
	if existing, ok := s.profiles[assetID]; ok {
		if _, err := os.Stat(existing.filePath); err == nil {
			s.profMu.Unlock()
			_ = os.Remove(tmpPath)
			return existing, nil
		}
	}
	if err := os.Rename(tmpPath, profilePath); err != nil {
		s.profMu.Unlock()
		_ = os.Remove(tmpPath)
		return nil, err
	}
	info, err := os.Stat(profilePath)
	if err != nil {
		s.profMu.Unlock()
		return nil, err
	}
	manifest, err := p2p.BuildManifest(assetID, profilePath, s.cfg.ChunkSize)
	if err != nil {
		s.profMu.Unlock()
		return nil, err
	}
	e := &profileEntry{
		assetID:  assetID,
		filePath: profilePath,
		manifest: manifest,
		modTime:  info.ModTime(),
	}
	s.seed.RegisterAsset(manifest, profilePath)
	s.profiles[assetID] = e
	s.profMu.Unlock()
	return e, nil
}

func (s *Server) handleInfoRefs(w http.ResponseWriter, r *http.Request, repo string) {
	start := time.Now()
	defer func() { s.metrics.ObserveLatency("info_refs", time.Since(start)) }()

	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	release, err := s.qos.Acquire(r.Context(), qos.LaneP0)
	if err != nil {
		s.writeQoSError(w, qos.LaneP0, err)
		return
	}
	defer release()

	service := r.URL.Query().Get("service")
	gitProto := r.Header.Get("Git-Protocol")

	switch service {
	case "git-receive-pack":
		status, ct, body, err := s.sync.ForwardInfoRefs(r.Context(), repo, service, gitProto)
		if err != nil {
			statusCode := http.StatusBadGateway
			if errors.Is(err, l2sync.ErrRepoNotFound) {
				statusCode = http.StatusNotFound
			}
			http.Error(w, err.Error(), statusCode)
			return
		}
		if ct != "" {
			w.Header().Set("Content-Type", ct)
		}
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("X-SmartGit-QoS-Lane", qos.LaneP0.String())
		w.WriteHeader(status)
		_, _ = w.Write(body)
		s.metrics.AddL2EgressBytes(int64(len(body)))
		s.metrics.AddQoSLaneBytes(qos.LaneP0.String(), int64(len(body)))
		s.router.RecordAccess(repo, int64(len(body)))
		return

	case "git-upload-pack", "":
		mirrorDir, err := s.sync.MirrorDir(repo)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		cmd := exec.CommandContext(r.Context(), s.gitBin, "upload-pack", "--stateless-rpc", "--advertise-refs", mirrorDir)
		if gitProto != "" {
			cmd.Env = append(os.Environ(), "GIT_PROTOCOL="+gitProto)
		}
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			http.Error(w, fmt.Sprintf("git upload-pack advertise-refs: %v: %s", err, strings.TrimSpace(stderr.String())), http.StatusInternalServerError)
			return
		}

		ad := gitproto.InjectBundleURICapability(stdout.Bytes())

		var resp bytes.Buffer
		if service == "git-upload-pack" {
			header, _ := gitproto.EncodePktLineString("# service=git-upload-pack\n")
			resp.Write(header)
			resp.Write(gitproto.EncodeFlush())
		}
		resp.Write(ad)

		w.Header().Set("Content-Type", "application/x-git-upload-pack-advertisement")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("X-SmartGit-QoS-Lane", qos.LaneP0.String())
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(resp.Bytes())
		s.metrics.AddL2EgressBytes(int64(resp.Len()))
		s.metrics.AddQoSLaneBytes(qos.LaneP0.String(), int64(resp.Len()))
		s.router.RecordAccess(repo, int64(resp.Len()))
		return

	default:
		http.Error(w, "unsupported service: "+service, http.StatusForbidden)
	}
}

func (s *Server) handleUploadPack(w http.ResponseWriter, r *http.Request, repo string) {
	start := time.Now()
	defer func() { s.metrics.ObserveLatency("upload_pack", time.Since(start)) }()

	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	mirrorDir, err := s.sync.MirrorDir(repo)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	rawBody, err := readPossiblyGzippedBody(r)
	if err != nil {
		http.Error(w, "read request body: "+err.Error(), http.StatusBadRequest)
		return
	}

	gitProto := r.Header.Get("Git-Protocol")
	var v2req *gitproto.V2Request
	if strings.Contains(gitProto, "version=2") {
		if parsed, perr := gitproto.ParseV2Request(rawBody); perr == nil {
			v2req = parsed
		}
	}

	laneStr := gitproto.ClassifyLane("git-upload-pack", v2req)
	lane := parseQoSLane(laneStr)

	release, err := s.qos.Acquire(r.Context(), lane)
	if err != nil {
		s.writeQoSError(w, lane, err)
		return
	}
	defer release()

	// Handle Protocol v2 bundle-uri command directly on P0.
	if v2req != nil && v2req.Command == "bundle-uri" {
		var buf bytes.Buffer
		if s.cfg.BundleURI != "" {
			base := strings.TrimRight(s.cfg.BundleURI, "/")
			_ = gitproto.WritePktLine(&buf, []byte("bundle.version=1\n"))
			_ = gitproto.WritePktLine(&buf, []byte("bundle.mode=any\n"))
			_ = gitproto.WritePktLine(&buf, []byte(fmt.Sprintf("bundle.smartgit.uri=%s/%s.bundle\n", base, repo)))
		}
		_ = gitproto.WriteFlush(&buf)
		w.Header().Set("Content-Type", "application/x-git-upload-pack-result")
		w.Header().Del("Content-Encoding")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("X-SmartGit-QoS-Lane", lane.String())
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(buf.Bytes())
		s.metrics.AddL2EgressBytes(int64(buf.Len()))
		s.metrics.AddQoSLaneBytes(lane.String(), int64(buf.Len()))
		return
	}

	var egress atomic.Int64
	var started atomic.Bool
	startHeaders := func() {
		if started.CompareAndSwap(false, true) {
			w.Header().Set("Content-Type", "application/x-git-upload-pack-result")
			w.Header().Del("Content-Encoding")
			w.Header().Set("Cache-Control", "no-cache")
			w.Header().Set("X-SmartGit-QoS-Lane", lane.String())
			w.WriteHeader(http.StatusOK)
		}
	}
	cw := &lazyCountingWriter{
		ResponseWriter: w,
		beforeFirst:    startHeaders,
		onWrite: func(n int64) {
			egress.Add(n)
			s.metrics.AddL2EgressBytes(n)
			s.metrics.AddQoSLaneBytes(lane.String(), n)
		},
	}

	tw := s.qos.WrapWriter(r.Context(), lane, cw)

	// Coalesce deterministic Protocol v2 fetch requests via file-backed Singleflight.
	coalesce := v2req != nil &&
		v2req.Command == "fetch" &&
		len(v2req.Wants) > 0 &&
		(v2req.Done || len(v2req.Haves) == 0)

	if coalesce {
		sfKey := fmt.Sprintf("upload-pack:%s:%s:%s", repo, gitProto, v2req.CacheKeyForRepo(repo))
		res, sfErr := s.sf.DoStream(r.Context(), sfKey, tw, func(pctx context.Context, pw io.Writer) error {
			return s.runUploadPack(pctx, mirrorDir, gitProto, rawBody, pw)
		})
		if sfErr != nil {
			log.Printf("l2edge: upload-pack %s failed: %v", repo, sfErr)
			if !started.Load() {
				http.Error(w, sfErr.Error(), http.StatusInternalServerError)
			}
			s.router.RecordAccess(repo, egress.Load())
			return
		}
		if res.CacheHit {
			s.metrics.IncL2CacheHit()
		} else if res.Shared {
			s.metrics.IncSingleflightFollower()
		} else {
			s.metrics.IncL2CacheMiss()
			s.metrics.IncSingleflightLeader()
		}
		startHeaders()
		s.router.RecordAccess(repo, egress.Load())
		return
	}

	if runErr := s.runUploadPack(r.Context(), mirrorDir, gitProto, rawBody, tw); runErr != nil {
		log.Printf("l2edge: upload-pack %s failed: %v", repo, runErr)
		if !started.Load() {
			http.Error(w, runErr.Error(), http.StatusInternalServerError)
		}
		s.router.RecordAccess(repo, egress.Load())
		return
	}
	startHeaders()
	s.router.RecordAccess(repo, egress.Load())
}

func (s *Server) runUploadPack(ctx context.Context, mirrorDir, gitProto string, reqBody []byte, dst io.Writer) error {
	cmd := exec.CommandContext(ctx, s.gitBin, "upload-pack", "--stateless-rpc", mirrorDir)
	if gitProto != "" {
		cmd.Env = append(os.Environ(), "GIT_PROTOCOL="+gitProto)
	}
	cmd.Stdin = bytes.NewReader(reqBody)
	cmd.Stdout = dst
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("git upload-pack: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

func (s *Server) handleReceivePack(w http.ResponseWriter, r *http.Request, repo string) {
	start := time.Now()
	defer func() { s.metrics.ObserveLatency("receive_pack", time.Since(start)) }()

	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	release, err := s.qos.Acquire(r.Context(), qos.LaneP0)
	if err != nil {
		s.writeQoSError(w, qos.LaneP0, err)
		return
	}
	defer release()

	pushHeaders := r.Header.Clone()
	if r.ContentLength >= 0 && pushHeaders.Get("Content-Length") == "" {
		pushHeaders.Set("Content-Length", fmt.Sprintf("%d", r.ContentLength))
	}

	status, ct, body, err := s.sync.WriteThroughPush(
		r.Context(),
		repo,
		r.Body,
		r.Header.Get("Content-Type"),
		r.URL.RawQuery,
		pushHeaders,
	)
	if err != nil {
		// If origin actually responded before post-push sync failed, return error clearly.
		if status == 0 {
			status = http.StatusBadGateway
			if errors.Is(err, l2sync.ErrRepoNotFound) {
				status = http.StatusNotFound
			}
			http.Error(w, err.Error(), status)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	if ct != "" {
		w.Header().Set("Content-Type", ct)
	}
	w.Header().Del("Content-Encoding")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-SmartGit-QoS-Lane", qos.LaneP0.String())
	w.WriteHeader(status)
	_, _ = w.Write(body)
	s.metrics.AddL2EgressBytes(int64(len(body)))
	s.metrics.AddQoSLaneBytes(qos.LaneP0.String(), int64(len(body)))
	s.router.RecordAccess(repo, int64(len(body)))
}

func (s *Server) writeQoSError(w http.ResponseWriter, lane qos.Lane, err error) {
	if oe, ok := qos.IsOverload(err); ok {
		s.metrics.IncQoSLaneRejection(lane.String())
		oe.WriteHTTP(w)
		return
	}
	http.Error(w, err.Error(), http.StatusServiceUnavailable)
}

func parseQoSLane(s string) qos.Lane {
	switch s {
	case gitproto.LaneP0:
		return qos.LaneP0
	case gitproto.LaneP1:
		return qos.LaneP1
	default:
		return qos.LaneP2
	}
}

func parsePathsQuery(r *http.Request) []string {
	rawVals := r.URL.Query()["paths"]
	if len(rawVals) == 0 {
		return nil
	}
	var out []string
	for _, v := range rawVals {
		for _, part := range strings.Split(v, ",") {
			if p := strings.TrimSpace(part); p != "" {
				out = append(out, p)
			}
		}
	}
	return out
}

func readPossiblyGzippedBody(r *http.Request) ([]byte, error) {
	if strings.EqualFold(r.Header.Get("Content-Encoding"), "gzip") {
		gr, err := gzip.NewReader(r.Body)
		if err != nil {
			return nil, err
		}
		defer gr.Close()
		return io.ReadAll(gr)
	}
	return io.ReadAll(r.Body)
}

type noCompressCountingWriter struct {
	http.ResponseWriter
	onWrite func(n int64)
}

func (w *noCompressCountingWriter) WriteHeader(code int) {
	w.Header().Del("Content-Encoding")
	w.ResponseWriter.WriteHeader(code)
}

func (w *noCompressCountingWriter) Write(p []byte) (int, error) {
	w.Header().Del("Content-Encoding")
	n, err := w.ResponseWriter.Write(p)
	if n > 0 && w.onWrite != nil {
		w.onWrite(int64(n))
	}
	return n, err
}

func (w *noCompressCountingWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

type lazyCountingWriter struct {
	http.ResponseWriter
	beforeFirst func()
	onWrite     func(n int64)
}

func (w *lazyCountingWriter) WriteHeader(code int) {
	w.Header().Del("Content-Encoding")
	w.ResponseWriter.WriteHeader(code)
}

func (w *lazyCountingWriter) Write(p []byte) (int, error) {
	if len(p) > 0 && w.beforeFirst != nil {
		w.beforeFirst()
	}
	w.Header().Del("Content-Encoding")
	n, err := w.ResponseWriter.Write(p)
	if n > 0 && w.onWrite != nil {
		w.onWrite(int64(n))
	}
	return n, err
}

func (w *lazyCountingWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

type qosResponseWriter struct {
	http.ResponseWriter
	writer io.Writer
}

func (w *qosResponseWriter) WriteHeader(code int) {
	w.Header().Del("Content-Encoding")
	w.ResponseWriter.WriteHeader(code)
}

func (w *qosResponseWriter) Write(p []byte) (int, error) {
	return w.writer.Write(p)
}

func (w *qosResponseWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}
