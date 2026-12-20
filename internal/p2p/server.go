package p2p

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

type registeredAsset struct {
	manifest *ChunkManifest
	filePath string
	hasChunk func(idx int) bool
}

// PeerServer serves verified local chunks over HTTP at GET /v1/p2p/chunk?asset_id=...&chunk=...
// with HTTP Range support and egress byte accounting.
type PeerServer struct {
	mu           sync.RWMutex
	assets       map[string]*registeredAsset
	bytesServed  atomic.Int64
	chunksServed atomic.Int64
}

// NewPeerServer creates a new PeerServer.
func NewPeerServer() *PeerServer {
	return &PeerServer{
		assets: make(map[string]*registeredAsset),
	}
}

// RegisterFile registers a complete local file for chunk serving.
func (s *PeerServer) RegisterFile(manifest *ChunkManifest, filePath string) {
	if manifest == nil || manifest.AssetID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.assets[manifest.AssetID] = &registeredAsset{
		manifest: manifest,
		filePath: filePath,
	}
}

// RegisterPartial registers an in-progress .part file whose verified chunks can be served immediately.
func (s *PeerServer) RegisterPartial(manifest *ChunkManifest, partPath string, hasChunk func(idx int) bool) {
	if manifest == nil || manifest.AssetID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.assets[manifest.AssetID] = &registeredAsset{
		manifest: manifest,
		filePath: partPath,
		hasChunk: hasChunk,
	}
}

// Unregister removes an asset from serving.
func (s *PeerServer) Unregister(assetID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.assets, assetID)
}

// BytesServed returns the total payload bytes served by this server.
func (s *PeerServer) BytesServed() int64 {
	return s.bytesServed.Load()
}

// ChunksServed returns the total chunk requests fulfilled by this server.
func (s *PeerServer) ChunksServed() int64 {
	return s.chunksServed.Load()
}

// ResetStats zeroes the served byte and chunk counters.
func (s *PeerServer) ResetStats() {
	s.bytesServed.Store(0)
	s.chunksServed.Store(0)
}

// RegisterRoutes mounts PeerServer routes on mux.
func (s *PeerServer) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/v1/p2p/chunk", s.handleChunk)
}

// ServeHTTP implements http.Handler.
func (s *PeerServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/v1/p2p/chunk" {
		s.handleChunk(w, r)
		return
	}
	http.NotFound(w, r)
}

func (s *PeerServer) getAsset(assetID string) *registeredAsset {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.assets[assetID]
}

func (s *PeerServer) handleChunk(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	q := r.URL.Query()
	assetID := q.Get("asset_id")
	chunkStr := q.Get("chunk")
	if assetID == "" || chunkStr == "" {
		http.Error(w, "asset_id and chunk are required", http.StatusBadRequest)
		return
	}
	chunkIdx, err := strconv.Atoi(chunkStr)
	if err != nil || chunkIdx < 0 {
		http.Error(w, "invalid chunk index", http.StatusBadRequest)
		return
	}

	asset := s.getAsset(assetID)
	if asset == nil || chunkIdx >= len(asset.manifest.Chunks) {
		http.NotFound(w, r)
		return
	}
	if asset.hasChunk != nil && !asset.hasChunk(chunkIdx) {
		http.NotFound(w, r)
		return
	}

	chunk := asset.manifest.Chunks[chunkIdx]
	start, end, isRange, err := parseRangeHeader(r.Header.Get("Range"), chunk.Size)
	if err != nil {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", chunk.Size))
		http.Error(w, "invalid range", http.StatusRequestedRangeNotSatisfiable)
		return
	}

	length := end - start + 1
	if chunk.Size == 0 {
		length = 0
	}

	f, err := os.Open(asset.filePath)
	if err != nil && strings.HasSuffix(asset.filePath, ".part") {
		f, err = os.Open(strings.TrimSuffix(asset.filePath, ".part"))
	}
	if err != nil {
		http.NotFound(w, r)
		return
	}
	defer f.Close()

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("X-Chunk-SHA256", chunk.SHA256)
	w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
	if isRange {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, chunk.Size))
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.WriteHeader(http.StatusOK)
	}

	if r.Method == http.MethodHead || length == 0 {
		return
	}

	sr := io.NewSectionReader(f, chunk.Offset+start, length)
	n, err := io.Copy(w, sr)
	if n > 0 {
		s.bytesServed.Add(n)
	}
	if err == nil {
		s.chunksServed.Add(1)
	}
}

// parseRangeHeader parses a single HTTP byte range ("bytes=start-end", "bytes=start-", "bytes=-suffix").
func parseRangeHeader(hdr string, totalSize int64) (start, end int64, isRange bool, err error) {
	if hdr == "" {
		if totalSize == 0 {
			return 0, 0, false, nil
		}
		return 0, totalSize - 1, false, nil
	}
	if !strings.HasPrefix(hdr, "bytes=") {
		return 0, 0, false, fmt.Errorf("unsupported range unit")
	}
	spec := strings.TrimSpace(strings.TrimPrefix(hdr, "bytes="))
	if strings.Contains(spec, ",") {
		return 0, 0, false, fmt.Errorf("multi-range not supported")
	}
	parts := strings.SplitN(spec, "-", 2)
	if len(parts) != 2 || totalSize <= 0 {
		return 0, 0, false, fmt.Errorf("invalid range")
	}

	if parts[0] == "" {
		suffix, serr := strconv.ParseInt(parts[1], 10, 64)
		if serr != nil || suffix <= 0 {
			return 0, 0, false, fmt.Errorf("invalid suffix range")
		}
		if suffix > totalSize {
			suffix = totalSize
		}
		return totalSize - suffix, totalSize - 1, true, nil
	}

	s, serr := strconv.ParseInt(parts[0], 10, 64)
	if serr != nil || s < 0 || s >= totalSize {
		return 0, 0, false, fmt.Errorf("invalid range start")
	}
	if parts[1] == "" {
		return s, totalSize - 1, true, nil
	}
	e, eerr := strconv.ParseInt(parts[1], 10, 64)
	if eerr != nil || e < s {
		return 0, 0, false, fmt.Errorf("invalid range end")
	}
	if e >= totalSize {
		e = totalSize - 1
	}
	return s, e, true, nil
}

// SeedServer represents an L2 Edge P2P seed server serving chunks, manifests, and full assets
// with exact egress byte counting.
type SeedServer struct {
	*PeerServer
}

// NewSeedServer constructs a new L2 SeedServer.
func NewSeedServer() *SeedServer {
	return &SeedServer{
		PeerServer: NewPeerServer(),
	}
}

// RegisterAsset registers an asset file and its manifest on the SeedServer.
func (s *SeedServer) RegisterAsset(manifest *ChunkManifest, filePath string) {
	s.PeerServer.RegisterFile(manifest, filePath)
}

// RegisterRoutes mounts SeedServer endpoints on mux.
func (s *SeedServer) RegisterRoutes(mux *http.ServeMux) {
	s.PeerServer.RegisterRoutes(mux)
	mux.HandleFunc("/v1/p2p/manifest", s.handleManifest)
	mux.HandleFunc("/v1/p2p/asset", s.handleAsset)
}

// ServeHTTP implements http.Handler.
func (s *SeedServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/v1/p2p/chunk":
		s.handleChunk(w, r)
	case "/v1/p2p/manifest":
		s.handleManifest(w, r)
	case "/v1/p2p/asset":
		s.handleAsset(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (s *SeedServer) handleManifest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	assetID := r.URL.Query().Get("asset_id")
	asset := s.getAsset(assetID)
	if asset == nil {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(asset.manifest)
}

func (s *SeedServer) handleAsset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	assetID := r.URL.Query().Get("asset_id")
	asset := s.getAsset(assetID)
	if asset == nil {
		http.NotFound(w, r)
		return
	}
	start, end, isRange, err := parseRangeHeader(r.Header.Get("Range"), asset.manifest.TotalSize)
	if err != nil {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", asset.manifest.TotalSize))
		http.Error(w, "invalid range", http.StatusRequestedRangeNotSatisfiable)
		return
	}
	length := end - start + 1
	if asset.manifest.TotalSize == 0 {
		length = 0
	}

	f, err := os.Open(asset.filePath)
	if err != nil && strings.HasSuffix(asset.filePath, ".part") {
		f, err = os.Open(strings.TrimSuffix(asset.filePath, ".part"))
	}
	if err != nil {
		http.NotFound(w, r)
		return
	}
	defer f.Close()

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
	if isRange {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, asset.manifest.TotalSize))
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.WriteHeader(http.StatusOK)
	}
	if r.Method == http.MethodHead || length == 0 {
		return
	}
	sr := io.NewSectionReader(f, start, length)
	n, _ := io.Copy(w, sr)
	if n > 0 {
		s.bytesServed.Add(n)
	}
}
