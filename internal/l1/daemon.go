package l1

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/sun/smartgit/internal/cas"
	"github.com/sun/smartgit/internal/metrics"
	"github.com/sun/smartgit/internal/p2p"
	"github.com/sun/smartgit/internal/singleflight"
)

const (
	// DefaultP2PThresholdBytes is the default missing-bytes threshold above which
	// Materialize prefers P2P Sparse Profile downloads over batched blob fetches.
	DefaultP2PThresholdBytes int64 = 4 * 1024 * 1024
	// DefaultMaxBatchSHAs caps SHAs per POST /v1/repos/{repo}/blobs/batch request.
	DefaultMaxBatchSHAs = 500
	// DefaultSingleflightCacheBytes caps L1's local streaming singleflight cache (256 MiB).
	DefaultSingleflightCacheBytes int64 = 256 * 1024 * 1024
)

// Config configures an L1 SmartGit Daemon.
type Config struct {
	ListenAddr        string
	L2URL             string
	CacheDir          string
	AZ                string
	P2PThresholdBytes int64
	StaticHTTPProxy   string
	PeerID            string
	AdvertiseURL      string
	HTTPClient        *http.Client
	MaxCASBytes       int64
	EnableSSE         bool
}

// StatusResponse is returned by GET /v1/l1/status.
type StatusResponse struct {
	Addr          string  `json:"addr"`
	URL           string  `json:"url"`
	L2URL         string  `json:"l2_url"`
	AZ            string  `json:"az"`
	PeerID        string  `json:"peer_id"`
	CASBlobCount  int     `json:"cas_blob_count"`
	CASTotalBytes int64   `json:"cas_total_bytes"`
	L1CASHits     int64   `json:"l1_cas_hits"`
	L1CASMisses   int64   `json:"l1_cas_misses"`
	L1CASHitRatio float64 `json:"l1_cas_hit_ratio"`
	P2PBytes      int64   `json:"p2p_bytes"`
	CachedRefs    int     `json:"cached_refs"`
}

type refEvent struct {
	Repo string `json:"repo"`
	Ref  string `json:"ref"`
	SHA  string `json:"sha"`
}

// Daemon hosts the L1 local CAS cache, P2P PeerServer, transparent Git Smart HTTP proxy,
// SSE ref invalidation listener, metrics endpoint, and control API.
type Daemon struct {
	cfg         Config
	cas         *cas.Store
	metrics     *metrics.Registry
	peerServer  *p2p.PeerServer
	sfGroup     *singleflight.StreamGroup
	httpClient  *http.Client
	profilesDir string
	mux         *http.ServeMux

	mu        sync.RWMutex
	listener  net.Listener
	server    *http.Server
	boundAddr string
	sseCancel context.CancelFunc
	sseWG     sync.WaitGroup
	started   bool
	closed    bool

	refMu    sync.RWMutex
	refCache map[string]string // "repo\x00ref" -> commit SHA
}

// NewDaemon initializes a new L1 Daemon with persistent CAS and singleflight disk caches under cfg.CacheDir.
func NewDaemon(cfg Config) (*Daemon, error) {
	if strings.TrimSpace(cfg.CacheDir) == "" {
		return nil, errors.New("l1: CacheDir must not be empty")
	}
	absCache, err := filepath.Abs(cfg.CacheDir)
	if err != nil {
		return nil, fmt.Errorf("l1: resolve CacheDir: %w", err)
	}
	cfg.CacheDir = absCache
	cfg.L2URL = strings.TrimRight(strings.TrimSpace(cfg.L2URL), "/")
	cfg.AdvertiseURL = strings.TrimRight(strings.TrimSpace(cfg.AdvertiseURL), "/")
	if strings.TrimSpace(cfg.ListenAddr) == "" {
		cfg.ListenAddr = "127.0.0.1:0"
	}
	if strings.TrimSpace(cfg.AZ) == "" {
		cfg.AZ = "default"
	}
	if cfg.P2PThresholdBytes <= 0 {
		cfg.P2PThresholdBytes = DefaultP2PThresholdBytes
	}
	if strings.TrimSpace(cfg.PeerID) == "" {
		cfg.PeerID = generatePeerID()
	}

	casStore, err := cas.NewStore(filepath.Join(cfg.CacheDir, "cas"))
	if err != nil {
		return nil, fmt.Errorf("l1: open CAS store: %w", err)
	}

	sfGroup, err := singleflight.NewStreamGroup(filepath.Join(cfg.CacheDir, "singleflight"), DefaultSingleflightCacheBytes)
	if err != nil {
		return nil, fmt.Errorf("l1: open singleflight cache: %w", err)
	}

	profilesDir := filepath.Join(cfg.CacheDir, "profiles")
	if err := os.MkdirAll(profilesDir, 0o755); err != nil {
		return nil, fmt.Errorf("l1: mkdir profiles: %w", err)
	}

	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{
			Transport: &http.Transport{
				DisableCompression:  true, // Invariant #6: never silently gzip/gunzip
				MaxIdleConns:        256,
				MaxIdleConnsPerHost: 64,
				IdleConnTimeout:     60 * time.Second,
			},
		}
	}

	d := &Daemon{
		cfg:         cfg,
		cas:         casStore,
		metrics:     metrics.NewRegistry(),
		peerServer:  p2p.NewPeerServer(),
		sfGroup:     sfGroup,
		httpClient:  client,
		profilesDir: profilesDir,
		mux:         http.NewServeMux(),
		refCache:    make(map[string]string),
	}
	d.registerRoutes()
	return d, nil
}

func (d *Daemon) registerRoutes() {
	d.mux.Handle("/metrics", d.metrics.Handler())
	d.mux.HandleFunc("/v1/l1/status", d.handleStatus)
	d.mux.HandleFunc("/v1/l1/materialize", d.handleMaterialize)
	d.mux.HandleFunc("/v1/l1/gc", d.handleGC)
	d.peerServer.RegisterRoutes(d.mux)
	d.mux.HandleFunc("/", d.handleGitProxy)
}

// Start binds the HTTP server and begins serving requests (and optional SSE ref invalidation).
func (d *Daemon) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	d.mu.Lock()
	if d.started {
		d.mu.Unlock()
		return nil
	}
	ln, err := net.Listen("tcp", d.cfg.ListenAddr)
	if err != nil {
		d.mu.Unlock()
		return fmt.Errorf("l1: listen %s: %w", d.cfg.ListenAddr, err)
	}

	srv := &http.Server{
		Handler:           d.mux,
		ReadHeaderTimeout: 15 * time.Second,
	}
	d.listener = ln
	d.server = srv
	d.boundAddr = ln.Addr().String()
	d.started = true

	if d.cfg.EnableSSE && d.cfg.L2URL != "" {
		sseCtx, cancel := context.WithCancel(context.Background())
		d.sseCancel = cancel
		d.sseWG.Add(1)
		go func() {
			defer d.sseWG.Done()
			d.runSSELoop(sseCtx)
		}()
	}
	d.mu.Unlock()

	go func() {
		_ = srv.Serve(ln)
	}()

	// Shut down cleanly if the caller's context is canceled later.
	if ctx.Done() != nil {
		go func() {
			select {
			case <-ctx.Done():
				_ = d.Close()
			case <-d.closedChHelper(srv):
			}
		}()
	}

	return nil
}

func (d *Daemon) closedChHelper(srv *http.Server) <-chan struct{} {
	ch := make(chan struct{})
	go func() {
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for range ticker.C {
			d.mu.RLock()
			done := d.closed || d.server != srv
			d.mu.RUnlock()
			if done {
				close(ch)
				return
			}
		}
	}()
	return ch
}

// Close gracefully stops the HTTP server and SSE listener.
func (d *Daemon) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	cancel := d.sseCancel
	srv := d.server
	d.mu.Unlock()

	if cancel != nil {
		cancel()
	}

	var err error
	if srv != nil {
		ctx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		err = srv.Shutdown(ctx)
		shutdownCancel()
	}
	d.sseWG.Wait()
	return err
}

// Addr returns the bound TCP address (host:port) when started, or empty string otherwise.
func (d *Daemon) Addr() string {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.boundAddr
}

// URL returns the base HTTP URL (e.g. "http://127.0.0.1:12345") when started, or empty string otherwise.
func (d *Daemon) URL() string {
	addr := d.Addr()
	if addr == "" {
		return ""
	}
	return "http://" + addr
}

// CAS returns the daemon's local persistent CAS store.
func (d *Daemon) CAS() *cas.Store { return d.cas }

// Metrics returns the daemon's metrics registry.
func (d *Daemon) Metrics() *metrics.Registry { return d.metrics }

// PeerServer returns the daemon's P2P chunk server.
func (d *Daemon) PeerServer() *p2p.PeerServer { return d.peerServer }

// Handler returns the daemon's HTTP handler.
func (d *Daemon) Handler() http.Handler { return d.mux }

// GC evicts unleased LRU blobs from the local CAS down to maxBytes.
func (d *Daemon) GC(maxBytes int64) (cas.EvictStats, error) {
	return d.cas.EvictToLimit(maxBytes)
}

// Status returns a snapshot of the daemon's operational state and cache statistics.
func (d *Daemon) Status() StatusResponse {
	d.refMu.RLock()
	cachedRefs := len(d.refCache)
	d.refMu.RUnlock()

	return StatusResponse{
		Addr:          d.Addr(),
		URL:           d.URL(),
		L2URL:         d.cfg.L2URL,
		AZ:            d.cfg.AZ,
		PeerID:        d.cfg.PeerID,
		CASBlobCount:  d.cas.BlobCount(),
		CASTotalBytes: d.cas.TotalSize(),
		L1CASHits:     d.metrics.L1CASHits(),
		L1CASMisses:   d.metrics.L1CASMisses(),
		L1CASHitRatio: d.metrics.L1CASHitRatio(),
		P2PBytes:      d.metrics.P2PBytes(),
		CachedRefs:    cachedRefs,
	}
}

// CachedRef returns the last SSE-observed or fetched commit SHA for (repo, ref), if cached.
func (d *Daemon) CachedRef(repo, ref string) (string, bool) {
	d.refMu.RLock()
	defer d.refMu.RUnlock()
	sha, ok := d.refCache[repo+"\x00"+ref]
	return sha, ok
}

func (d *Daemon) setCachedRef(repo, ref, sha string) {
	if repo == "" || ref == "" {
		return
	}
	d.refMu.Lock()
	defer d.refMu.Unlock()
	key := repo + "\x00" + ref
	if sha == "" {
		delete(d.refCache, key)
	} else {
		d.refCache[key] = strings.ToLower(strings.TrimSpace(sha))
	}
}

func (d *Daemon) invalidateRepoRefs(repo string) {
	if repo == "" {
		return
	}
	prefix := repo + "\x00"
	d.refMu.Lock()
	defer d.refMu.Unlock()
	for k := range d.refCache {
		if strings.HasPrefix(k, prefix) {
			delete(d.refCache, k)
		}
	}
}

func (d *Daemon) advertiseURL() string {
	if d.cfg.AdvertiseURL != "" {
		return d.cfg.AdvertiseURL
	}
	return d.URL()
}

func (d *Daemon) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	writeJSON(w, http.StatusOK, d.Status())
}

func (d *Daemon) handleMaterialize(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req MaterializeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: " + err.Error()})
		return
	}
	res, err := d.Materialize(r.Context(), req)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (d *Daemon) handleGC(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		MaxBytes *int64 `json:"max_bytes"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil && !errors.Is(err, context.Canceled) {
		// Allow empty body to fall back to configured MaxCASBytes.
	}
	limit := d.cfg.MaxCASBytes
	if body.MaxBytes != nil {
		limit = *body.MaxBytes
	}
	stats, err := d.GC(limit)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, stats)
}

func (d *Daemon) runSSELoop(ctx context.Context) {
	sseClient := &http.Client{
		Transport: &http.Transport{
			DisableCompression: true,
		},
	}
	backoff := 50 * time.Millisecond
	const maxBackoff = 2 * time.Second

	for {
		if ctx.Err() != nil {
			return
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, d.cfg.L2URL+"/v1/events/refs", nil)
		if err != nil {
			return
		}
		req.Header.Set("Accept", "text/event-stream")
		req.Header.Set("Accept-Encoding", "identity")

		resp, err := sseClient.Do(req)
		if err == nil && resp.StatusCode == http.StatusOK {
			backoff = 50 * time.Millisecond
			d.consumeSSEStream(resp)
			_ = resp.Body.Close()
		} else if resp != nil {
			_ = resp.Body.Close()
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}
}

func (d *Daemon) consumeSSEStream(resp *http.Response) {
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 16*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if payload == "" {
			continue
		}
		var ev refEvent
		if err := json.Unmarshal([]byte(payload), &ev); err != nil {
			continue
		}
		if ev.Repo != "" && ev.Ref != "" {
			d.setCachedRef(ev.Repo, ev.Ref, ev.SHA)
		}
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func generatePeerID() string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return "l1-" + hex.EncodeToString(b[:])
}
