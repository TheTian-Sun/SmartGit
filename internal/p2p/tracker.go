package p2p

import (
	"encoding/json"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// PeerInfo identifies a peer holding one or more chunks of an asset.
type PeerInfo struct {
	PeerID  string `json:"peer_id"`
	Address string `json:"address"`
	AZ      string `json:"az"`
	SameAZ  bool   `json:"same_az"`
}

// AnnounceRequest is sent by a peer to POST /v1/p2p/announce to advertise chunks it holds.
type AnnounceRequest struct {
	PeerID  string `json:"peer_id"`
	Address string `json:"address"`
	AZ      string `json:"az"`
	AssetID string `json:"asset_id"`
	Chunks  []int  `json:"chunks"`
}

// PeersResponse is returned by GET /v1/p2p/peers?asset_id=...&chunk=...&az=...
type PeersResponse struct {
	AssetID     string     `json:"asset_id"`
	Chunk       int        `json:"chunk"`
	ActivePeers int        `json:"active_peers"`
	Peers       []PeerInfo `json:"peers"`
}

// AssetPeersResponse is returned by GET /v1/p2p/peers?asset_id=...&az=... (without chunk param).
type AssetPeersResponse struct {
	AssetID     string             `json:"asset_id"`
	ActivePeers int                `json:"active_peers"`
	ChunkPeers  map[int][]PeerInfo `json:"chunk_peers"`
}

// TrackerConfig configures a P2P Tracker.
type TrackerConfig struct {
	// PeerTTL expires peers that have not announced within this duration. Defaults to 5 minutes.
	PeerTTL time.Duration
	// Now optionally overrides time.Now for tests.
	Now func() time.Time
}

type peerRecord struct {
	peerID   string
	address  string
	az       string
	lastSeen time.Time
	chunks   map[int]struct{}
}

// Tracker tracks which peers hold which asset chunks and serves AZ-aware peer discovery.
type Tracker struct {
	cfg TrackerConfig
	now func() time.Time

	mu     sync.RWMutex
	assets map[string]map[string]*peerRecord // assetID -> peerID -> record
}

// NewTracker constructs a new AZ-aware P2P Tracker.
func NewTracker(cfg TrackerConfig) *Tracker {
	if cfg.PeerTTL <= 0 {
		cfg.PeerTTL = 5 * time.Minute
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Tracker{
		cfg:    cfg,
		now:    nowFn,
		assets: make(map[string]map[string]*peerRecord),
	}
}

// RegisterRoutes mounts the Tracker HTTP endpoints on mux.
func (t *Tracker) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/v1/p2p/announce", t.handleAnnounce)
	mux.HandleFunc("/v1/p2p/peers", t.handlePeers)
}

// ServeHTTP implements http.Handler.
func (t *Tracker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/v1/p2p/announce":
		t.handleAnnounce(w, r)
	case "/v1/p2p/peers":
		t.handlePeers(w, r)
	default:
		http.NotFound(w, r)
	}
}

// Announce registers or updates a peer's available chunks for an asset.
func (t *Tracker) Announce(req AnnounceRequest) {
	if req.AssetID == "" || req.PeerID == "" {
		return
	}
	now := t.now()
	t.mu.Lock()
	defer t.mu.Unlock()

	peers, ok := t.assets[req.AssetID]
	if !ok {
		peers = make(map[string]*peerRecord)
		t.assets[req.AssetID] = peers
	}
	rec, ok := peers[req.PeerID]
	if !ok {
		rec = &peerRecord{
			peerID: req.PeerID,
			chunks: make(map[int]struct{}),
		}
		peers[req.PeerID] = rec
	}
	if req.Address != "" {
		rec.address = strings.TrimRight(req.Address, "/")
	}
	if req.AZ != "" {
		rec.az = req.AZ
	}
	rec.lastSeen = now
	for _, idx := range req.Chunks {
		if idx >= 0 {
			rec.chunks[idx] = struct{}{}
		}
	}
}

// RemovePeer removes a peer from all assets in the tracker.
func (t *Tracker) RemovePeer(peerID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, peers := range t.assets {
		delete(peers, peerID)
	}
}

// QueryChunkPeers returns healthy peers holding (assetID, chunk), strictly ordered with same-AZ peers first.
func (t *Tracker) QueryChunkPeers(assetID string, chunk int, az string, excludePeer string) ([]PeerInfo, int) {
	now := t.now()
	t.mu.RLock()
	defer t.mu.RUnlock()

	peers := t.assets[assetID]
	if len(peers) == 0 {
		return nil, 0
	}

	var sameAZ []PeerInfo
	var crossAZ []PeerInfo
	activeCount := 0

	for _, rec := range peers {
		if now.Sub(rec.lastSeen) > t.cfg.PeerTTL {
			continue
		}
		activeCount++
		if rec.peerID == excludePeer || rec.address == "" {
			continue
		}
		if _, has := rec.chunks[chunk]; !has {
			continue
		}
		isSame := az != "" && rec.az == az
		info := PeerInfo{
			PeerID:  rec.peerID,
			Address: rec.address,
			AZ:      rec.az,
			SameAZ:  isSame,
		}
		if isSame {
			sameAZ = append(sameAZ, info)
		} else {
			crossAZ = append(crossAZ, info)
		}
	}

	shufflePeers(sameAZ)
	shufflePeers(crossAZ)
	result := make([]PeerInfo, 0, len(sameAZ)+len(crossAZ))
	result = append(result, sameAZ...)
	result = append(result, crossAZ...)
	return result, activeCount
}

// QueryAssetPeers returns a map of chunk index -> peers (same-AZ first) for all chunks known for assetID.
func (t *Tracker) QueryAssetPeers(assetID string, az string, excludePeer string) AssetPeersResponse {
	now := t.now()
	t.mu.RLock()
	defer t.mu.RUnlock()

	resp := AssetPeersResponse{
		AssetID:    assetID,
		ChunkPeers: make(map[int][]PeerInfo),
	}
	peers := t.assets[assetID]
	if len(peers) == 0 {
		return resp
	}

	sameMap := make(map[int][]PeerInfo)
	crossMap := make(map[int][]PeerInfo)

	for _, rec := range peers {
		if now.Sub(rec.lastSeen) > t.cfg.PeerTTL {
			continue
		}
		resp.ActivePeers++
		if rec.peerID == excludePeer || rec.address == "" {
			continue
		}
		isSame := az != "" && rec.az == az
		info := PeerInfo{
			PeerID:  rec.peerID,
			Address: rec.address,
			AZ:      rec.az,
			SameAZ:  isSame,
		}
		for idx := range rec.chunks {
			if isSame {
				sameMap[idx] = append(sameMap[idx], info)
			} else {
				crossMap[idx] = append(crossMap[idx], info)
			}
		}
	}

	seenChunks := make(map[int]struct{}, len(sameMap)+len(crossMap))
	for idx := range sameMap {
		seenChunks[idx] = struct{}{}
	}
	for idx := range crossMap {
		seenChunks[idx] = struct{}{}
	}
	for idx := range seenChunks {
		s := sameMap[idx]
		c := crossMap[idx]
		shufflePeers(s)
		shufflePeers(c)
		combined := make([]PeerInfo, 0, len(s)+len(c))
		combined = append(combined, s...)
		combined = append(combined, c...)
		resp.ChunkPeers[idx] = combined
	}

	return resp
}

func shufflePeers(peers []PeerInfo) {
	if len(peers) <= 1 {
		return
	}
	rand.Shuffle(len(peers), func(i, j int) {
		peers[i], peers[j] = peers[j], peers[i]
	})
}

func (t *Tracker) handleAnnounce(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req AnnounceRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json: "+err.Error(), http.StatusBadRequest)
		return
	}
	if req.AssetID == "" || req.PeerID == "" {
		http.Error(w, "asset_id and peer_id are required", http.StatusBadRequest)
		return
	}
	t.Announce(req)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

func (t *Tracker) handlePeers(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	q := r.URL.Query()
	assetID := q.Get("asset_id")
	chunkStr := q.Get("chunk")
	az := q.Get("az")
	exclude := q.Get("exclude_peer")

	// Also support SPEC format chunk_id=<asset_id>:<chunk_index> when asset_id/chunk are omitted.
	if cid := q.Get("chunk_id"); cid != "" && assetID == "" {
		if sep := strings.LastIndexByte(cid, ':'); sep > 0 {
			assetID = cid[:sep]
			chunkStr = cid[sep+1:]
		}
	}

	if assetID == "" {
		http.Error(w, "asset_id is required", http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if chunkStr == "" {
		resp := t.QueryAssetPeers(assetID, az, exclude)
		_ = json.NewEncoder(w).Encode(resp)
		return
	}

	chunkIdx, err := strconv.Atoi(chunkStr)
	if err != nil || chunkIdx < 0 {
		http.Error(w, "invalid chunk index", http.StatusBadRequest)
		return
	}
	peers, active := t.QueryChunkPeers(assetID, chunkIdx, az, exclude)
	if peers == nil {
		peers = []PeerInfo{}
	}
	resp := PeersResponse{
		AssetID:     assetID,
		Chunk:       chunkIdx,
		ActivePeers: active,
		Peers:       peers,
	}
	_ = json.NewEncoder(w).Encode(resp)
}
