package p2p

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// DownloaderConfig configures a P2P chunked Downloader.
type DownloaderConfig struct {
	// PeerID uniquely identifies this peer to the Tracker.
	PeerID string
	// AZ is this peer's availability zone (used for same-AZ peer preference).
	AZ string
	// TrackerURL is the base URL of the P2P Tracker (optional; if empty, downloads directly from SeedURL).
	TrackerURL string
	// SeedURL is the base URL of the L2 SeedServer used as cold-start and fallback source.
	SeedURL string
	// AdvertiseURL is this peer's own HTTP PeerServer base URL announced to Tracker after downloading chunks.
	AdvertiseURL string
	// PeerServer is an optional local PeerServer; when set, Downloader immediately exposes verified
	// chunks from the in-progress .part file and switches to destPath upon completion.
	PeerServer *PeerServer
	// StaticHTTPProxy optionally routes HTTP seed/fallback downloads through an external proxy (Dragonfly/CDN).
	StaticHTTPProxy string
	// Concurrency is the number of parallel chunk download workers. Defaults to 4.
	Concurrency int
	// MaxSeedConcurrency limits simultaneous L2 Seed fetches per downloader.
	// Defaults to 1 when TrackerURL is configured (maximizing P2P swarming) or Concurrency otherwise.
	MaxSeedConcurrency int
	// RequestTimeout is the per-chunk HTTP request timeout. Defaults to 15s.
	RequestTimeout time.Duration
	// HTTPClient optionally overrides the HTTP client used for peer/tracker requests.
	HTTPClient *http.Client
	// SeedHTTPClient optionally overrides the HTTP client used for seed requests.
	SeedHTTPClient *http.Client
}

// DownloadResult summarizes a completed Download execution.
type DownloadResult struct {
	DestPath         string
	TotalChunks      int
	ResumedChunks    int
	PeerChunks       int
	SeedChunks       int
	BytesFromPeers   int64
	BytesFromSeed    int64
	BlacklistedPeers []string
}

type partMetadata struct {
	AssetID     string `json:"asset_id"`
	TotalSHA256 string `json:"total_sha256"`
	TotalSize   int64  `json:"total_size"`
	ChunkSize   int64  `json:"chunk_size"`
	Completed   []int  `json:"completed"`
}

// Downloader fetches chunked assets using AZ-aware Rarest-First P2P swarming,
// SHA-256 verification, peer blacklisting, resumable .part persistence, and L2 Seed / Proxy fallback.
type Downloader struct {
	cfg        DownloaderConfig
	peerClient *http.Client
	seedClient *http.Client
}

// NewDownloader constructs a Downloader from cfg.
func NewDownloader(cfg DownloaderConfig) (*Downloader, error) {
	cfg.TrackerURL = strings.TrimRight(cfg.TrackerURL, "/")
	cfg.SeedURL = strings.TrimRight(cfg.SeedURL, "/")
	cfg.AdvertiseURL = strings.TrimRight(cfg.AdvertiseURL, "/")

	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 4
	}
	if cfg.MaxSeedConcurrency <= 0 {
		if cfg.TrackerURL != "" {
			cfg.MaxSeedConcurrency = 1
		} else {
			cfg.MaxSeedConcurrency = cfg.Concurrency
		}
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 15 * time.Second
	}

	peerClient := cfg.HTTPClient
	if peerClient == nil {
		peerClient = &http.Client{
			Timeout: cfg.RequestTimeout,
			Transport: &http.Transport{
				MaxIdleConns:        128,
				MaxIdleConnsPerHost: 32,
				IdleConnTimeout:     30 * time.Second,
			},
		}
	}

	seedClient := cfg.SeedHTTPClient
	if seedClient == nil {
		tr := &http.Transport{
			MaxIdleConns:        64,
			MaxIdleConnsPerHost: 16,
			IdleConnTimeout:     30 * time.Second,
		}
		if cfg.StaticHTTPProxy != "" {
			proxyURL, err := url.Parse(cfg.StaticHTTPProxy)
			if err != nil {
				return nil, fmt.Errorf("p2p: invalid StaticHTTPProxy %q: %w", cfg.StaticHTTPProxy, err)
			}
			tr.Proxy = http.ProxyURL(proxyURL)
		}
		seedClient = &http.Client{
			Timeout:   cfg.RequestTimeout,
			Transport: tr,
		}
	}

	return &Downloader{
		cfg:        cfg,
		peerClient: peerClient,
		seedClient: seedClient,
	}, nil
}

// Download fetches all chunks described by manifest into destPath with resumable .part persistence.
func (d *Downloader) Download(ctx context.Context, manifest *ChunkManifest, destPath string) (*DownloadResult, error) {
	if manifest == nil {
		return nil, errors.New("p2p: manifest is nil")
	}
	if destPath == "" {
		return nil, errors.New("p2p: destPath is empty")
	}
	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return nil, fmt.Errorf("p2p: mkdir %s: %w", filepath.Dir(destPath), err)
	}

	// Fast-path empty file.
	if manifest.TotalSize == 0 || len(manifest.Chunks) == 0 {
		if err := os.WriteFile(destPath, nil, 0o644); err != nil {
			return nil, err
		}
		if d.cfg.PeerServer != nil {
			d.cfg.PeerServer.RegisterFile(manifest, destPath)
		}
		return &DownloadResult{DestPath: destPath}, nil
	}

	partPath := destPath + ".part"
	metaPath := destPath + ".part.meta"

	partFile, err := os.OpenFile(partPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("p2p: open part file %s: %w", partPath, err)
	}

	numChunks := len(manifest.Chunks)
	completed := make([]bool, numChunks)
	inFlight := make([]bool, numChunks)
	resumedCount := 0

	// Attempt to resume verified chunks from existing .part + .part.meta.
	if meta, err := loadPartMetadata(metaPath); err == nil &&
		meta.AssetID == manifest.AssetID &&
		meta.TotalSHA256 == manifest.TotalSHA256 &&
		meta.TotalSize == manifest.TotalSize &&
		meta.ChunkSize == manifest.ChunkSize {
		if fi, serr := partFile.Stat(); serr == nil && fi.Size() >= manifest.TotalSize {
			buf := make([]byte, manifest.ChunkSize)
			for _, idx := range meta.Completed {
				if idx < 0 || idx >= numChunks || completed[idx] {
					continue
				}
				ch := manifest.Chunks[idx]
				if _, rerr := partFile.ReadAt(buf[:ch.Size], ch.Offset); rerr == nil && VerifyChunk(buf[:ch.Size], ch.SHA256) {
					completed[idx] = true
					resumedCount++
				}
			}
		}
	}

	// Ensure backing .part file is sized to TotalSize.
	if err := partFile.Truncate(manifest.TotalSize); err != nil {
		partFile.Close()
		return nil, fmt.Errorf("p2p: truncate part file: %w", err)
	}

	var mu sync.Mutex
	completedCount := resumedCount
	peerChunks := 0
	seedChunks := 0
	var bytesFromPeers int64
	var bytesFromSeed int64
	blacklisted := make(map[string]bool)

	hasChunk := func(idx int) bool {
		mu.Lock()
		defer mu.Unlock()
		return idx >= 0 && idx < numChunks && completed[idx]
	}

	if d.cfg.PeerServer != nil {
		d.cfg.PeerServer.RegisterPartial(manifest, partPath, hasChunk)
	}

	// Register this peer with Tracker (and announce any resumed chunks right away).
	if d.cfg.TrackerURL != "" && d.cfg.PeerID != "" {
		var initialChunks []int
		for i, ok := range completed {
			if ok {
				initialChunks = append(initialChunks, i)
			}
		}
		_ = d.announce(ctx, manifest.AssetID, initialChunks)
	}

	// Cached tracker snapshot to avoid hammering Tracker on every microsecond while keeping freshness high.
	var trackerMu sync.Mutex
	var lastSnap AssetPeersResponse
	var lastSnapAt time.Time
	const snapTTL = 25 * time.Millisecond

	getTrackerSnapshot := func(force bool) AssetPeersResponse {
		if d.cfg.TrackerURL == "" {
			return AssetPeersResponse{}
		}
		trackerMu.Lock()
		defer trackerMu.Unlock()
		if !force && time.Since(lastSnapAt) < snapTTL && lastSnap.AssetID == manifest.AssetID {
			return lastSnap
		}
		snap, qerr := d.queryAssetPeers(ctx, manifest.AssetID)
		if qerr == nil {
			lastSnap = snap
			lastSnapAt = time.Now()
		}
		return lastSnap
	}

	saveProgressLocked := func() {
		doneList := make([]int, 0, completedCount)
		for i, ok := range completed {
			if ok {
				doneList = append(doneList, i)
			}
		}
		_ = writePartMetadata(metaPath, partMetadata{
			AssetID:     manifest.AssetID,
			TotalSHA256: manifest.TotalSHA256,
			TotalSize:   manifest.TotalSize,
			ChunkSize:   manifest.ChunkSize,
			Completed:   doneList,
		})
	}

	// Seed semaphore limits how many chunks this downloader pulls from Seed simultaneously.
	seedSem := make(chan struct{}, d.cfg.MaxSeedConcurrency)

	// Worker pool: Rarest-First + Peer-First + AZ-aware chunk scheduler.
	downloadCtx, cancelDownload := context.WithCancel(ctx)
	defer cancelDownload()

	var firstErr error
	var errOnce sync.Once
	setFatalErr := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			cancelDownload()
		})
	}

	var wg sync.WaitGroup
	workers := d.cfg.Concurrency
	if workers > numChunks {
		workers = numChunks
	}
	if workers < 1 {
		workers = 1
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if downloadCtx.Err() != nil {
					return
				}

				// Check if everything is completed.
				mu.Lock()
				if completedCount >= numChunks {
					mu.Unlock()
					return
				}
				mu.Unlock()

				snap := getTrackerSnapshot(false)

				// Pick a chunk using Rarest-First among chunks that have at least one healthy peer.
				chunkIdx, peers, fromPeer, allBusy := d.pickNextChunk(
					&mu, completed, inFlight, blacklisted, snap, numChunks,
				)
				if allBusy {
					select {
					case <-downloadCtx.Done():
						return
					case <-time.After(5 * time.Millisecond):
						continue
					}
				}
				if chunkIdx < 0 {
					return
				}

				if fromPeer {
					data, ok := d.tryPeersForChunk(downloadCtx, manifest, chunkIdx, peers, &mu, blacklisted)
					if ok {
						ch := manifest.Chunks[chunkIdx]
						if _, werr := partFile.WriteAt(data, ch.Offset); werr != nil {
							mu.Lock()
							inFlight[chunkIdx] = false
							mu.Unlock()
							setFatalErr(fmt.Errorf("p2p: write chunk %d: %w", chunkIdx, werr))
							return
						}
						mu.Lock()
						inFlight[chunkIdx] = false
						if !completed[chunkIdx] {
							completed[chunkIdx] = true
							completedCount++
							peerChunks++
							bytesFromPeers += int64(len(data))
							saveProgressLocked()
						}
						mu.Unlock()

						if d.cfg.TrackerURL != "" && d.cfg.AdvertiseURL != "" {
							_ = d.announce(downloadCtx, manifest.AssetID, []int{chunkIdx})
						}
						continue
					}

					// All tried peers failed or returned corrupt data; release inFlight and retry (may fall back to seed).
					mu.Lock()
					inFlight[chunkIdx] = false
					mu.Unlock()
					// Force tracker refresh in case healthy peers exist or seed fallback is needed.
					getTrackerSnapshot(true)
					continue
				}

				// No remaining chunk has any healthy peer -> Seed fallback path.
				// Release the tentatively picked chunk before acquiring seed slot & staggering,
				// so if another peer announces a chunk while we wait, we immediately switch to P2P!
				mu.Lock()
				inFlight[chunkIdx] = false
				mu.Unlock()

				if d.cfg.SeedURL == "" {
					// No seed configured; wait briefly for peers to appear.
					select {
					case <-downloadCtx.Done():
						return
					case <-time.After(15 * time.Millisecond):
						getTrackerSnapshot(true)
						continue
					}
				}

				// Try to acquire this downloader's seed slot.
				select {
				case seedSem <- struct{}{}:
				case <-downloadCtx.Done():
					return
				case <-time.After(10 * time.Millisecond):
					// Another worker in this downloader is already seeding; loop back and check for P2P chunks.
					continue
				}

				// Cold-start anti-thundering-herd stagger when multiple peers are active on the swarm.
				if d.cfg.TrackerURL != "" && snap.ActivePeers > 1 {
					stagger := time.Duration(4+rand.IntN(28)) * time.Millisecond
					select {
					case <-downloadCtx.Done():
						<-seedSem
						return
					case <-time.After(stagger):
					}
					// Re-check Tracker after stagger: if P2P chunks are now available, skip Seed!
					fresh := getTrackerSnapshot(true)
					if hasAvailablePeerChunk(&mu, completed, inFlight, blacklisted, fresh, numChunks) {
						<-seedSem
						continue
					}
					snap = fresh
				}

				// Pick an unseeded chunk randomly so concurrent peers seed disjoint chunks.
				seedIdx := pickRandomSeedChunk(&mu, completed, inFlight, blacklisted, snap, numChunks)
				if seedIdx < 0 {
					<-seedSem
					continue
				}

				data, serr := d.fetchChunkFromURL(downloadCtx, d.seedClient, d.cfg.SeedURL, manifest.AssetID, manifest.Chunks[seedIdx])
				<-seedSem

				if serr != nil {
					mu.Lock()
					inFlight[seedIdx] = false
					mu.Unlock()
					if downloadCtx.Err() != nil {
						return
					}
					setFatalErr(fmt.Errorf("p2p: seed fetch chunk %d failed: %w", seedIdx, serr))
					return
				}

				ch := manifest.Chunks[seedIdx]
				if _, werr := partFile.WriteAt(data, ch.Offset); werr != nil {
					mu.Lock()
					inFlight[seedIdx] = false
					mu.Unlock()
					setFatalErr(fmt.Errorf("p2p: write seed chunk %d: %w", seedIdx, werr))
					return
				}

				mu.Lock()
				inFlight[seedIdx] = false
				if !completed[seedIdx] {
					completed[seedIdx] = true
					completedCount++
					seedChunks++
					bytesFromSeed += int64(len(data))
					saveProgressLocked()
				}
				mu.Unlock()

				if d.cfg.TrackerURL != "" && d.cfg.AdvertiseURL != "" {
					_ = d.announce(downloadCtx, manifest.AssetID, []int{seedIdx})
				}
			}
		}()
	}

	wg.Wait()

	// Persist final progress before closing partFile in case of cancellation/error.
	mu.Lock()
	saveProgressLocked()
	doneAll := completedCount == numChunks
	blList := make([]string, 0, len(blacklisted))
	for pid := range blacklisted {
		blList = append(blList, pid)
	}
	sort.Strings(blList)
	res := &DownloadResult{
		DestPath:         destPath,
		TotalChunks:      numChunks,
		ResumedChunks:    resumedCount,
		PeerChunks:       peerChunks,
		SeedChunks:       seedChunks,
		BytesFromPeers:   bytesFromPeers,
		BytesFromSeed:    bytesFromSeed,
		BlacklistedPeers: blList,
	}
	mu.Unlock()

	if err := partFile.Sync(); err != nil && firstErr == nil && ctx.Err() == nil {
		firstErr = err
	}
	if err := partFile.Close(); err != nil && firstErr == nil && ctx.Err() == nil {
		firstErr = err
	}

	if firstErr != nil {
		return res, firstErr
	}
	if err := ctx.Err(); err != nil {
		return res, err
	}
	if !doneAll {
		return res, fmt.Errorf("p2p: incomplete download (%d/%d chunks)", completedCount, numChunks)
	}

	// Whole-file integrity verification before atomic promotion.
	gotSHA, err := FileSHA256(partPath)
	if err != nil {
		return res, fmt.Errorf("p2p: verify total sha256: %w", err)
	}
	if gotSHA != manifest.TotalSHA256 {
		return res, fmt.Errorf("p2p: total sha256 mismatch: got %s want %s", gotSHA, manifest.TotalSHA256)
	}

	if err := os.Rename(partPath, destPath); err != nil {
		return res, fmt.Errorf("p2p: atomic rename to %s: %w", destPath, err)
	}
	_ = os.Remove(metaPath)

	if d.cfg.PeerServer != nil {
		d.cfg.PeerServer.RegisterFile(manifest, destPath)
	}
	return res, nil
}

func filterHealthyPeers(peers []PeerInfo, blacklisted map[string]bool) []PeerInfo {
	if len(peers) == 0 {
		return nil
	}
	out := make([]PeerInfo, 0, len(peers))
	for _, p := range peers {
		if blacklisted[p.PeerID] {
			continue
		}
		out = append(out, p)
	}
	return out
}

func hasAvailablePeerChunk(
	mu *sync.Mutex,
	completed []bool,
	inFlight []bool,
	blacklisted map[string]bool,
	snap AssetPeersResponse,
	numChunks int,
) bool {
	mu.Lock()
	defer mu.Unlock()
	for i := 0; i < numChunks; i++ {
		if completed[i] || inFlight[i] {
			continue
		}
		if len(filterHealthyPeers(snap.ChunkPeers[i], blacklisted)) > 0 {
			return true
		}
	}
	return false
}

// pickNextChunk selects the rarest remaining chunk that has healthy peers (breaking ties randomly).
// If no remaining chunk has peers, returns (someRemainingIdx, nil, false, false).
// If all remaining chunks are currently inFlight by sibling workers, returns (-1, nil, false, true).
func (d *Downloader) pickNextChunk(
	mu *sync.Mutex,
	completed []bool,
	inFlight []bool,
	blacklisted map[string]bool,
	snap AssetPeersResponse,
	numChunks int,
) (chunkIdx int, peers []PeerInfo, fromPeer bool, allBusy bool) {
	mu.Lock()
	defer mu.Unlock()

	bestRarity := int(^uint(0) >> 1) // max int
	var bestPeerCandidates []int
	bestPeersMap := make(map[int][]PeerInfo)
	var unseededCandidates []int
	anyRemaining := false

	for i := 0; i < numChunks; i++ {
		if completed[i] {
			continue
		}
		anyRemaining = true
		if inFlight[i] {
			continue
		}
		healthy := filterHealthyPeers(snap.ChunkPeers[i], blacklisted)
		if len(healthy) > 0 {
			// Prefer rarest chunks (fewest peers holding it); break ties randomly.
			rarity := len(healthy)
			if rarity < bestRarity {
				bestRarity = rarity
				bestPeerCandidates = bestPeerCandidates[:0]
				bestPeerCandidates = append(bestPeerCandidates, i)
				bestPeersMap[i] = healthy
			} else if rarity == bestRarity {
				bestPeerCandidates = append(bestPeerCandidates, i)
				bestPeersMap[i] = healthy
			}
		} else {
			unseededCandidates = append(unseededCandidates, i)
		}
	}

	if !anyRemaining {
		return -1, nil, false, false
	}
	if len(bestPeerCandidates) > 0 {
		chosen := bestPeerCandidates[rand.IntN(len(bestPeerCandidates))]
		inFlight[chosen] = true
		return chosen, bestPeersMap[chosen], true, false
	}
	if len(unseededCandidates) > 0 {
		chosen := unseededCandidates[rand.IntN(len(unseededCandidates))]
		inFlight[chosen] = true
		return chosen, nil, false, false
	}
	return -1, nil, false, true
}

func pickRandomSeedChunk(
	mu *sync.Mutex,
	completed []bool,
	inFlight []bool,
	blacklisted map[string]bool,
	snap AssetPeersResponse,
	numChunks int,
) int {
	mu.Lock()
	defer mu.Unlock()

	var unseeded []int
	var fallback []int
	for i := 0; i < numChunks; i++ {
		if completed[i] || inFlight[i] {
			continue
		}
		if len(filterHealthyPeers(snap.ChunkPeers[i], blacklisted)) == 0 {
			unseeded = append(unseeded, i)
		} else {
			fallback = append(fallback, i)
		}
	}
	candidates := unseeded
	if len(candidates) == 0 {
		candidates = fallback
	}
	if len(candidates) == 0 {
		return -1
	}
	chosen := candidates[rand.IntN(len(candidates))]
	inFlight[chosen] = true
	return chosen
}

func (d *Downloader) tryPeersForChunk(
	ctx context.Context,
	manifest *ChunkManifest,
	chunkIdx int,
	peers []PeerInfo,
	mu *sync.Mutex,
	blacklisted map[string]bool,
) ([]byte, bool) {
	ch := manifest.Chunks[chunkIdx]
	// Peers are already ordered same-AZ first by Tracker.
	for _, p := range peers {
		if ctx.Err() != nil {
			return nil, false
		}
		mu.Lock()
		isBL := blacklisted[p.PeerID]
		mu.Unlock()
		if isBL {
			continue
		}

		data, err := d.fetchChunkFromURL(ctx, d.peerClient, p.Address, manifest.AssetID, ch)
		if err == nil {
			return data, true
		}

		// Corrupt chunk or failing peer -> blacklist this peer so future chunks avoid it.
		if ctx.Err() == nil {
			mu.Lock()
			blacklisted[p.PeerID] = true
			mu.Unlock()
		}
	}
	return nil, false
}

func (d *Downloader) fetchChunkFromURL(
	ctx context.Context,
	client *http.Client,
	baseURL string,
	assetID string,
	chunk ChunkInfo,
) ([]byte, error) {
	u := fmt.Sprintf("%s/v1/p2p/chunk?asset_id=%s&chunk=%d",
		strings.TrimRight(baseURL, "/"), url.QueryEscape(assetID), chunk.Index)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		return nil, fmt.Errorf("unexpected HTTP status %d", resp.StatusCode)
	}

	data, err := io.ReadAll(io.LimitReader(resp.Body, chunk.Size+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != chunk.Size {
		return nil, fmt.Errorf("short/oversized chunk %d: got %d bytes, want %d", chunk.Index, len(data), chunk.Size)
	}
	if !VerifyChunk(data, chunk.SHA256) {
		return nil, fmt.Errorf("chunk %d sha256 mismatch", chunk.Index)
	}
	return data, nil
}

func (d *Downloader) announce(ctx context.Context, assetID string, chunks []int) error {
	if d.cfg.TrackerURL == "" || d.cfg.PeerID == "" {
		return nil
	}
	payload := AnnounceRequest{
		PeerID:  d.cfg.PeerID,
		Address: d.cfg.AdvertiseURL,
		AZ:      d.cfg.AZ,
		AssetID: assetID,
		Chunks:  chunks,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.cfg.TrackerURL+"/v1/p2p/announce", bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := d.peerClient.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("tracker announce status %d", resp.StatusCode)
	}
	return nil
}

func (d *Downloader) queryAssetPeers(ctx context.Context, assetID string) (AssetPeersResponse, error) {
	u := fmt.Sprintf("%s/v1/p2p/peers?asset_id=%s&az=%s&exclude_peer=%s",
		d.cfg.TrackerURL,
		url.QueryEscape(assetID),
		url.QueryEscape(d.cfg.AZ),
		url.QueryEscape(d.cfg.PeerID),
	)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return AssetPeersResponse{}, err
	}
	resp, err := d.peerClient.Do(req)
	if err != nil {
		return AssetPeersResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return AssetPeersResponse{}, fmt.Errorf("tracker peers status %d", resp.StatusCode)
	}
	var out AssetPeersResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return AssetPeersResponse{}, err
	}
	return out, nil
}

// QueryChunkPeers queries the Tracker for peers holding a single chunk (same-AZ first).
func (d *Downloader) QueryChunkPeers(ctx context.Context, assetID string, chunk int) (*PeersResponse, error) {
	u := fmt.Sprintf("%s/v1/p2p/peers?asset_id=%s&chunk=%s&az=%s&exclude_peer=%s",
		d.cfg.TrackerURL,
		url.QueryEscape(assetID),
		strconv.Itoa(chunk),
		url.QueryEscape(d.cfg.AZ),
		url.QueryEscape(d.cfg.PeerID),
	)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := d.peerClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("tracker peers status %d", resp.StatusCode)
	}
	var out PeersResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return &out, nil
}

func loadPartMetadata(path string) (*partMetadata, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m partMetadata
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

func writePartMetadata(path string, meta partMetadata) error {
	raw, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	tmp := fmt.Sprintf("%s.tmp.%d", path, rand.Uint64())
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}
