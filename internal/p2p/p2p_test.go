package p2p

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func createTestAssetFile(t *testing.T, dir string, name string, size int) string {
	t.Helper()
	data := make([]byte, size)
	if _, err := rand.Read(data); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, data, 0o644); err != nil {
		t.Fatalf("write test file: %v", err)
	}
	return p
}

// TC-P2P-01: 1 L2 Seed (16 MB file split into 256 KB x 64 chunks) + 20 concurrent cold-start L1 peers in same AZ.
// Assert:
// - All 20 peers complete download with 100% matching whole-file SHA-256.
// - L2 Seed total egress bytes <= 3 * 16 MB (48 MB), far below 20 * 16 MB = 320 MB.
func TestTC_P2P_01_ColdStartSwarmSeedConvergence(t *testing.T) {
	const (
		fileSize  = 16 * 1024 * 1024 // 16 MB
		chunkSize = 256 * 1024       // 256 KB -> 64 chunks
		numPeers  = 20
	)

	tmpDir := t.TempDir()
	seedFile := createTestAssetFile(t, tmpDir, "seed.bin", fileSize)

	manifest, err := BuildManifest("profile-16mb", seedFile, chunkSize)
	if err != nil {
		t.Fatalf("BuildManifest failed: %v", err)
	}
	if len(manifest.Chunks) != 64 {
		t.Fatalf("expected 64 chunks, got %d", len(manifest.Chunks))
	}

	tracker := NewTracker(TrackerConfig{})
	trackerSrv := httptest.NewServer(tracker)
	defer trackerSrv.Close()

	seed := NewSeedServer()
	seed.RegisterAsset(manifest, seedFile)
	seedSrv := httptest.NewServer(seed)
	defer seedSrv.Close()

	// Spin up 20 independent L1 peers with their own PeerServers.
	peerServers := make([]*PeerServer, numPeers)
	peerHTTPs := make([]*httptest.Server, numPeers)
	downloaders := make([]*Downloader, numPeers)
	destPaths := make([]string, numPeers)

	for i := 0; i < numPeers; i++ {
		ps := NewPeerServer()
		hs := httptest.NewServer(ps)
		peerServers[i] = ps
		peerHTTPs[i] = hs
		defer hs.Close()

		dl, err := NewDownloader(DownloaderConfig{
			PeerID:       fmt.Sprintf("peer-%02d", i),
			AZ:           "az-1",
			TrackerURL:   trackerSrv.URL,
			SeedURL:      seedSrv.URL,
			AdvertiseURL: hs.URL,
			PeerServer:   ps,
			Concurrency:  4,
		})
		if err != nil {
			t.Fatalf("NewDownloader(%d): %v", i, err)
		}
		downloaders[i] = dl
		destPaths[i] = filepath.Join(tmpDir, fmt.Sprintf("peer-%02d.bin", i))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Launch all 20 cold-start peers simultaneously.
	startBarrier := make(chan struct{})
	results := make([]*DownloadResult, numPeers)
	errs := make([]error, numPeers)
	var wg sync.WaitGroup
	for i := 0; i < numPeers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startBarrier
			res, derr := downloaders[idx].Download(ctx, manifest, destPaths[idx])
			results[idx] = res
			errs[idx] = derr
		}(i)
	}

	start := time.Now()
	close(startBarrier)
	wg.Wait()
	elapsed := time.Since(start)

	var totalPeerBytes int64
	for i := 0; i < numPeers; i++ {
		if errs[i] != nil {
			t.Fatalf("peer-%02d download failed: %v", i, errs[i])
		}
		gotSHA, err := FileSHA256(destPaths[i])
		if err != nil {
			t.Fatalf("peer-%02d FileSHA256 failed: %v", i, err)
		}
		if gotSHA != manifest.TotalSHA256 {
			t.Fatalf("peer-%02d SHA mismatch: got %s want %s", i, gotSHA, manifest.TotalSHA256)
		}
		totalPeerBytes += results[i].BytesFromPeers
	}

	seedEgress := seed.BytesServed()
	maxAllowed := int64(3 * fileSize)
	ratio := float64(seedEgress) / float64(fileSize)

	t.Logf("TC-P2P-01: 20 peers downloaded 16MB in %v | Seed egress=%.2f MB (%.2fx of 16MB, limit <= 3.00x) | Peer-to-peer bytes=%.2f MB",
		elapsed,
		float64(seedEgress)/(1024*1024),
		ratio,
		float64(totalPeerBytes)/(1024*1024),
	)

	if seedEgress > maxAllowed {
		t.Fatalf("TC-P2P-01 failed: L2 Seed egress %d bytes (%.2fx) exceeded 3x limit %d bytes",
			seedEgress, ratio, maxAllowed)
	}
	if totalPeerBytes == 0 {
		t.Fatalf("TC-P2P-01 failed: expected significant peer-to-peer transfer, got 0 bytes")
	}
}

// TC-P2P-02: AZ affinity scheduling — register peers in az-1 and az-2;
// Tracker returns same-AZ (az-1) peers strictly before cross-AZ (az-2) peers,
// and an az-1 Downloader downloads exclusively from same-AZ peers without cross-AZ traffic.
func TestTC_P2P_02_AZAffinityScheduling(t *testing.T) {
	const (
		fileSize  = 1 * 1024 * 1024 // 1 MB
		chunkSize = 64 * 1024       // 64 KB -> 16 chunks
	)

	tmpDir := t.TempDir()
	assetFile := createTestAssetFile(t, tmpDir, "az-asset.bin", fileSize)
	manifest, err := BuildManifest("az-asset", assetFile, chunkSize)
	if err != nil {
		t.Fatalf("BuildManifest: %v", err)
	}

	tracker := NewTracker(TrackerConfig{})
	trackerSrv := httptest.NewServer(tracker)
	defer trackerSrv.Close()

	allChunks := make([]int, len(manifest.Chunks))
	for i := range allChunks {
		allChunks[i] = i
	}

	// Register 2 peers in az-1 and 2 peers in az-2.
	az1Peers := make([]*PeerServer, 2)
	az2Peers := make([]*PeerServer, 2)
	for i := 0; i < 2; i++ {
		ps1 := NewPeerServer()
		ps1.RegisterFile(manifest, assetFile)
		s1 := httptest.NewServer(ps1)
		defer s1.Close()
		az1Peers[i] = ps1
		tracker.Announce(AnnounceRequest{
			PeerID:  fmt.Sprintf("az1-peer-%d", i),
			Address: s1.URL,
			AZ:      "az-1",
			AssetID: manifest.AssetID,
			Chunks:  allChunks,
		})

		ps2 := NewPeerServer()
		ps2.RegisterFile(manifest, assetFile)
		s2 := httptest.NewServer(ps2)
		defer s2.Close()
		az2Peers[i] = ps2
		tracker.Announce(AnnounceRequest{
			PeerID:  fmt.Sprintf("az2-peer-%d", i),
			Address: s2.URL,
			AZ:      "az-2",
			AssetID: manifest.AssetID,
			Chunks:  allChunks,
		})
	}

	// 1. Verify Tracker HTTP GET /v1/p2p/peers returns same-AZ peers strictly before cross-AZ peers.
	resp, err := http.Get(fmt.Sprintf("%s/v1/p2p/peers?asset_id=%s&chunk=0&az=az-1", trackerSrv.URL, manifest.AssetID))
	if err != nil {
		t.Fatalf("GET /v1/p2p/peers failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", resp.StatusCode)
	}
	var peersResp PeersResponse
	if err := json.NewDecoder(resp.Body).Decode(&peersResp); err != nil {
		t.Fatalf("decode PeersResponse: %v", err)
	}
	if len(peersResp.Peers) != 4 {
		t.Fatalf("expected 4 peers, got %d", len(peersResp.Peers))
	}
	for i := 0; i < 2; i++ {
		if peersResp.Peers[i].AZ != "az-1" || !peersResp.Peers[i].SameAZ {
			t.Fatalf("peer[%d] should be same-AZ (az-1), got %+v", i, peersResp.Peers[i])
		}
	}
	for i := 2; i < 4; i++ {
		if peersResp.Peers[i].AZ != "az-2" || peersResp.Peers[i].SameAZ {
			t.Fatalf("peer[%d] should be cross-AZ (az-2), got %+v", i, peersResp.Peers[i])
		}
	}

	// 2. Verify az-1 Downloader downloads exclusively from az-1 peers (0 bytes from az-2 peers).
	dl, err := NewDownloader(DownloaderConfig{
		PeerID:      "az1-newcomer",
		AZ:          "az-1",
		TrackerURL:  trackerSrv.URL,
		Concurrency: 4,
	})
	if err != nil {
		t.Fatalf("NewDownloader: %v", err)
	}
	dest := filepath.Join(tmpDir, "az1-out.bin")
	res, err := dl.Download(context.Background(), manifest, dest)
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	if res.PeerChunks != len(manifest.Chunks) {
		t.Fatalf("expected all %d chunks from peers, got %d", len(manifest.Chunks), res.PeerChunks)
	}
	az1Bytes := az1Peers[0].BytesServed() + az1Peers[1].BytesServed()
	az2Bytes := az2Peers[0].BytesServed() + az2Peers[1].BytesServed()
	if az1Bytes != fileSize {
		t.Fatalf("expected %d bytes from az-1 peers, got %d", fileSize, az1Bytes)
	}
	if az2Bytes != 0 {
		t.Fatalf("expected 0 cross-AZ bytes from az-2 peers, got %d", az2Bytes)
	}
}

// TC-P2P-03: Corrupt/disconnecting peer fault tolerance + peer blacklisting + resumable .part persistence.
func TestTC_P2P_03_CorruptPeerBlacklistAndResume(t *testing.T) {
	const (
		fileSize  = 1 * 1024 * 1024 // 1 MB
		chunkSize = 64 * 1024       // 64 KB -> 16 chunks
	)

	tmpDir := t.TempDir()
	assetFile := createTestAssetFile(t, tmpDir, "resilient.bin", fileSize)
	manifest, err := BuildManifest("resilient-asset", assetFile, chunkSize)
	if err != nil {
		t.Fatalf("BuildManifest: %v", err)
	}

	tracker := NewTracker(TrackerConfig{})
	trackerSrv := httptest.NewServer(tracker)
	defer trackerSrv.Close()

	seed := NewSeedServer()
	seed.RegisterAsset(manifest, assetFile)
	seedSrv := httptest.NewServer(seed)
	defer seedSrv.Close()

	// Malicious peer 1: tampers with bytes (corrupt SHA-256).
	var corruptHits atomic.Int64
	corruptSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		corruptHits.Add(1)
		w.WriteHeader(http.StatusOK)
		bad := bytes.Repeat([]byte{0xDE, 0xAD}, chunkSize/2)
		_, _ = w.Write(bad)
	}))
	defer corruptSrv.Close()

	// Flaky peer 2: disconnects mid-chunk (truncated body).
	var flakyHits atomic.Int64
	flakySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flakyHits.Add(1)
		hj, ok := w.(http.Hijacker)
		if !ok {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		conn, buf, err := hj.Hijack()
		if err != nil {
			return
		}
		_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Length: 65536\r\n\r\npartial-garbage")
		_ = buf.Flush()
		_ = conn.Close()
	}))
	defer flakySrv.Close()

	// Healthy peer 3 (in cross-AZ so az-1 downloader tries the bad az-1 peers FIRST, blacklists them, then switches!).
	healthyPeer := NewPeerServer()
	healthyPeer.RegisterFile(manifest, assetFile)
	healthySrv := httptest.NewServer(healthyPeer)
	defer healthySrv.Close()

	allChunks := make([]int, len(manifest.Chunks))
	for i := range allChunks {
		allChunks[i] = i
	}
	tracker.Announce(AnnounceRequest{
		PeerID: "corrupt-peer", Address: corruptSrv.URL, AZ: "az-1", AssetID: manifest.AssetID, Chunks: allChunks,
	})
	tracker.Announce(AnnounceRequest{
		PeerID: "flaky-peer", Address: flakySrv.URL, AZ: "az-1", AssetID: manifest.AssetID, Chunks: allChunks,
	})
	tracker.Announce(AnnounceRequest{
		PeerID: "healthy-peer", Address: healthySrv.URL, AZ: "az-2", AssetID: manifest.AssetID, Chunks: allChunks,
	})

	// Part A: Download with corrupt & flaky az-1 peers -> must blacklist them and succeed via healthy peer / seed.
	dl, err := NewDownloader(DownloaderConfig{
		PeerID:      "victim-peer",
		AZ:          "az-1",
		TrackerURL:  trackerSrv.URL,
		SeedURL:     seedSrv.URL,
		Concurrency: 2,
	})
	if err != nil {
		t.Fatalf("NewDownloader: %v", err)
	}
	destA := filepath.Join(tmpDir, "recovered.bin")
	resA, err := dl.Download(context.Background(), manifest, destA)
	if err != nil {
		t.Fatalf("Download with corrupt/flaky peers failed: %v", err)
	}
	gotSHA, err := FileSHA256(destA)
	if err != nil || gotSHA != manifest.TotalSHA256 {
		t.Fatalf("recovered file SHA mismatch: got=%s want=%s err=%v", gotSHA, manifest.TotalSHA256, err)
	}
	if len(resA.BlacklistedPeers) < 2 {
		t.Fatalf("expected corrupt-peer and flaky-peer to be blacklisted, got %v", resA.BlacklistedPeers)
	}
	t.Logf("TC-P2P-03 Part A: blacklisted=%v corruptHits=%d flakyHits=%d healthyBytes=%d",
		resA.BlacklistedPeers, corruptHits.Load(), flakyHits.Load(), healthyPeer.BytesServed())

	// Part B: Resumable .part persistence — pre-populate first 8 chunks into .part & .part.meta,
	// verify Downloader resumes and NEVER re-downloads those 8 already-verified chunks!
	seed.ResetStats()
	destB := filepath.Join(tmpDir, "resumed.bin")
	partB := destB + ".part"
	metaB := destB + ".part.meta"

	origBytes, err := os.ReadFile(assetFile)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	partial := make([]byte, fileSize)
	// Copy exact bytes for chunks 0..7, leave chunks 8..15 zeroed.
	copy(partial[:8*chunkSize], origBytes[:8*chunkSize])
	if err := os.WriteFile(partB, partial, 0o644); err != nil {
		t.Fatalf("write part file: %v", err)
	}
	if err := writePartMetadata(metaB, partMetadata{
		AssetID:     manifest.AssetID,
		TotalSHA256: manifest.TotalSHA256,
		TotalSize:   manifest.TotalSize,
		ChunkSize:   manifest.ChunkSize,
		Completed:   []int{0, 1, 2, 3, 4, 5, 6, 7},
	}); err != nil {
		t.Fatalf("write part meta: %v", err)
	}

	dlResume, err := NewDownloader(DownloaderConfig{
		PeerID:      "resumer",
		AZ:          "az-1",
		SeedURL:     seedSrv.URL,
		Concurrency: 4,
	})
	if err != nil {
		t.Fatalf("NewDownloader resume: %v", err)
	}
	resB, err := dlResume.Download(context.Background(), manifest, destB)
	if err != nil {
		t.Fatalf("resumed Download failed: %v", err)
	}
	if resB.ResumedChunks != 8 {
		t.Fatalf("expected 8 resumed chunks, got %d", resB.ResumedChunks)
	}
	if resB.SeedChunks != 8 {
		t.Fatalf("expected only 8 remaining chunks downloaded from seed, got %d", resB.SeedChunks)
	}
	if seed.BytesServed() != int64(8*chunkSize) {
		t.Fatalf("expected seed to serve exactly %d bytes (remaining 8 chunks), got %d",
			8*chunkSize, seed.BytesServed())
	}
	gotSHAB, err := FileSHA256(destB)
	if err != nil || gotSHAB != manifest.TotalSHA256 {
		t.Fatalf("resumed file SHA mismatch: got=%s want=%s err=%v", gotSHAB, manifest.TotalSHA256, err)
	}
	if _, err := os.Stat(metaB); !os.IsNotExist(err) {
		t.Fatalf("expected .part.meta to be cleaned up after completion")
	}
}

func TestRangeSupportAndStaticHTTPProxy(t *testing.T) {
	tmpDir := t.TempDir()
	assetFile := createTestAssetFile(t, tmpDir, "proxy.bin", 256*1024)
	manifest, err := BuildManifest("proxy-asset", assetFile, 64*1024)
	if err != nil {
		t.Fatalf("BuildManifest: %v", err)
	}

	seed := NewSeedServer()
	seed.RegisterAsset(manifest, assetFile)
	seedSrv := httptest.NewServer(seed)
	defer seedSrv.Close()

	// 1. Verify HTTP Range on /v1/p2p/chunk.
	req, _ := http.NewRequest(http.MethodGet, fmt.Sprintf("%s/v1/p2p/chunk?asset_id=%s&chunk=0", seedSrv.URL, manifest.AssetID), nil)
	req.Header.Set("Range", "bytes=100-199")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Range GET failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent || len(body) != 100 {
		t.Fatalf("expected 206 Partial Content with 100 bytes, got status=%d len=%d", resp.StatusCode, len(body))
	}

	// 2. Verify StaticHTTPProxy (Dragonfly/CDN compatibility) routes seed downloads through the configured proxy.
	var proxyHits atomic.Int64
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		outReq, err := http.NewRequestWithContext(r.Context(), r.Method, r.URL.String(), nil)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		outResp, err := http.DefaultClient.Do(outReq)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer outResp.Body.Close()
		for k, vals := range outResp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.Header().Set("Content-Length", strconv.FormatInt(outResp.ContentLength, 10))
		w.WriteHeader(outResp.StatusCode)
		_, _ = io.Copy(w, outResp.Body)
	}))
	defer proxySrv.Close()

	dl, err := NewDownloader(DownloaderConfig{
		PeerID:          "proxy-peer",
		SeedURL:         seedSrv.URL,
		StaticHTTPProxy: proxySrv.URL,
		Concurrency:     2,
	})
	if err != nil {
		t.Fatalf("NewDownloader with StaticHTTPProxy: %v", err)
	}
	dest := filepath.Join(tmpDir, "via-proxy.bin")
	if _, err := dl.Download(context.Background(), manifest, dest); err != nil {
		t.Fatalf("Download via StaticHTTPProxy failed: %v", err)
	}
	if proxyHits.Load() != int64(len(manifest.Chunks)) {
		t.Fatalf("expected %d requests via StaticHTTPProxy, got %d", len(manifest.Chunks), proxyHits.Load())
	}
	gotSHA, _ := FileSHA256(dest)
	if gotSHA != manifest.TotalSHA256 {
		t.Fatalf("proxy downloaded file SHA mismatch")
	}
}
