package l1

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sun/smartgit/internal/cas"
	"github.com/sun/smartgit/internal/gitproto"
	"github.com/sun/smartgit/internal/p2p"
	"github.com/sun/smartgit/internal/sparse"
)

type mockL2Server struct {
	mu          sync.RWMutex
	originRoot  string
	bareDir     string
	workDir     string
	refs        map[string]string
	commits     map[string][]sparse.TreeEntry
	blobs       map[string][]byte
	profiles    map[string]string // assetID -> filePath
	manifests   map[string]*p2p.ChunkManifest
	seedServer  *p2p.SeedServer
	tracker     *p2p.Tracker
	sseClients  map[chan refEvent]struct{}
	gitBackend  http.Handler
	server      *httptest.Server
	uploadHits  atomic.Int64
	batchHits   atomic.Int64
	rangeHeader atomic.Value
	acceptEnc   atomic.Value
}

func newMockL2(t *testing.T) *mockL2Server {
	t.Helper()

	originRoot := t.TempDir()
	bareDir := filepath.Join(originRoot, "demo.git")
	workDir := filepath.Join(t.TempDir(), "work")

	run := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=SmartGit",
			"GIT_AUTHOR_EMAIL=ci@smartgit.local",
			"GIT_COMMITTER_NAME=SmartGit",
			"GIT_COMMITTER_EMAIL=ci@smartgit.local",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}

	run(originRoot, "init", "--bare", bareDir)
	run(bareDir, "config", "http.receivepack", "true")
	run(bareDir, "config", "http.uploadpack", "true")
	run(bareDir, "config", "uploadpack.allowAnySHA1InWant", "true")
	run(bareDir, "config", "uploadpack.allowReachableSHA1InWant", "true")
	run(bareDir, "config", "uploadpack.allowFilter", "true")
	run(bareDir, "config", "uploadpack.allowTipSHA1InWant", "true")

	if err := os.MkdirAll(workDir, 0o755); err != nil {
		t.Fatal(err)
	}
	run(workDir, "init", "-b", "main")

	gitExecPath := run(workDir, "--exec-path")
	cgiHandler := &cgi.Handler{
		Path: filepath.Join(gitExecPath, "git-http-backend"),
		Env: []string{
			"GIT_PROJECT_ROOT=" + originRoot,
			"GIT_HTTP_EXPORT_ALL=1",
		},
	}

	m := &mockL2Server{
		originRoot: originRoot,
		bareDir:    bareDir,
		workDir:    workDir,
		refs:       make(map[string]string),
		commits:    make(map[string][]sparse.TreeEntry),
		blobs:      make(map[string][]byte),
		profiles:   make(map[string]string),
		manifests:  make(map[string]*p2p.ChunkManifest),
		seedServer: p2p.NewSeedServer(),
		tracker:    p2p.NewTracker(p2p.TrackerConfig{}),
		sseClients: make(map[chan refEvent]struct{}),
		gitBackend: cgiHandler,
	}

	mux := http.NewServeMux()
	m.seedServer.RegisterRoutes(mux)
	m.tracker.RegisterRoutes(mux)
	mux.HandleFunc("/v1/events/refs", m.handleSSE)
	mux.HandleFunc("/", m.route)

	m.server = httptest.NewServer(mux)
	t.Cleanup(m.server.Close)
	return m
}

func (m *mockL2Server) commitFiles(t *testing.T, msg string, files map[string][]byte) string {
	t.Helper()
	run := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=SmartGit",
			"GIT_AUTHOR_EMAIL=ci@smartgit.local",
			"GIT_COMMITTER_NAME=SmartGit",
			"GIT_COMMITTER_EMAIL=ci@smartgit.local",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}

	for rel, content := range files {
		full := filepath.Join(m.workDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, content, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	run(m.workDir, "add", ".")
	run(m.workDir, "commit", "-m", msg)
	sha := run(m.workDir, "rev-parse", "HEAD")
	if _, err := os.Stat(filepath.Join(m.workDir, ".git/config")); err == nil {
		// Ensure origin remote exists once.
		out, _ := exec.Command("git", "-C", m.workDir, "remote").Output()
		if !strings.Contains(string(out), "origin") {
			run(m.workDir, "remote", "add", "origin", m.bareDir)
		}
	}
	run(m.workDir, "push", "origin", "main")

	// Collect full tree entries via git ls-tree.
	lsOut := run(m.workDir, "ls-tree", "-r", "-l", sha)
	var entries []sparse.TreeEntry
	m.mu.Lock()
	for _, line := range strings.Split(lsOut, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		tabParts := strings.SplitN(line, "\t", 2)
		fields := strings.Fields(tabParts[0])
		if len(fields) < 4 || len(tabParts) < 2 {
			continue
		}
		mode, blobSHA := fields[0], fields[2]
		size, _ := strconv.ParseInt(fields[3], 10, 64)
		relPath := tabParts[1]
		data, err := os.ReadFile(filepath.Join(m.workDir, filepath.FromSlash(relPath)))
		if err != nil {
			m.mu.Unlock()
			t.Fatal(err)
		}
		m.blobs[blobSHA] = data
		entries = append(entries, sparse.TreeEntry{
			Path:    relPath,
			Mode:    mode,
			BlobSHA: blobSHA,
			Size:    size,
		})
	}
	m.commits[sha] = entries
	m.refs["demo\x00main"] = sha
	m.refs["demo\x00HEAD"] = sha
	m.mu.Unlock()

	m.publishSSE(refEvent{Repo: "demo", Ref: "main", SHA: sha})
	return sha
}

func (m *mockL2Server) buildProfileAsset(t *testing.T, repo, sha string, paths []string, chunkSize int64) (string, *p2p.ChunkManifest, string) {
	t.Helper()
	norm := sparse.NormalizePaths(paths)
	ph := sparse.ProfileHash(norm)

	m.mu.RLock()
	entries := sparse.MatchPaths(m.commits[sha], norm)
	files := make([]sparse.ArchiveFile, 0, len(entries))
	for _, e := range entries {
		files = append(files, sparse.ArchiveFile{
			Path:    e.Path,
			Mode:    0o644,
			BlobSHA: e.BlobSHA,
			Data:    m.blobs[e.BlobSHA],
		})
	}
	m.mu.RUnlock()

	archivePath := filepath.Join(t.TempDir(), fmt.Sprintf("%s-%s.sgsa", sha, ph))
	f, err := os.Create(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := sparse.PackArchive(f, files); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	assetID := fmt.Sprintf("profile:%s:%s:%s", repo, sha, ph)
	cm, err := p2p.BuildManifest(assetID, archivePath, chunkSize)
	if err != nil {
		t.Fatal(err)
	}
	m.seedServer.RegisterAsset(cm, archivePath)

	key := fmt.Sprintf("%s/%s/%s", repo, sha, ph)
	m.mu.Lock()
	m.profiles[key] = archivePath
	m.manifests[key] = cm
	m.mu.Unlock()
	return ph, cm, archivePath
}

func (m *mockL2Server) publishSSE(ev refEvent) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for ch := range m.sseClients {
		select {
		case ch <- ev:
		default:
		}
	}
}

func (m *mockL2Server) handleSSE(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "no flusher", http.StatusInternalServerError)
		return
	}
	ch := make(chan refEvent, 16)
	m.mu.Lock()
	m.sseClients[ch] = struct{}{}
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		delete(m.sseClients, ch)
		m.mu.Unlock()
	}()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	flusher.Flush()

	for {
		select {
		case <-r.Context().Done():
			return
		case ev := <-ch:
			raw, _ := json.Marshal(ev)
			fmt.Fprintf(w, "data: %s\n\n", raw)
			flusher.Flush()
		}
	}
}

func (m *mockL2Server) route(w http.ResponseWriter, r *http.Request) {
	p := r.URL.Path
	// Git Smart HTTP endpoints.
	if strings.Contains(p, ".git/") {
		m.acceptEnc.Store(r.Header.Get("Accept-Encoding"))
		if strings.HasSuffix(p, "/git-upload-pack") {
			m.uploadHits.Add(1)
		}
		m.gitBackend.ServeHTTP(w, r)
		return
	}

	if !strings.HasPrefix(p, "/v1/repos/") {
		http.NotFound(w, r)
		return
	}
	rest := strings.TrimPrefix(p, "/v1/repos/")
	parts := strings.Split(rest, "/")
	if len(parts) < 3 {
		http.NotFound(w, r)
		return
	}
	repo := parts[0]

	switch parts[1] {
	case "refs":
		ref := strings.Join(parts[2:], "/")
		m.mu.RLock()
		sha, ok := m.refs[repo+"\x00"+ref]
		m.mu.RUnlock()
		if !ok {
			http.NotFound(w, r)
			return
		}
		writeJSON(w, http.StatusOK, refResponse{Repo: repo, Ref: ref, SHA: sha})

	case "trees":
		sha := parts[2]
		m.mu.RLock()
		all, ok := m.commits[sha]
		m.mu.RUnlock()
		if !ok {
			http.NotFound(w, r)
			return
		}
		var paths []string
		if raw := r.URL.Query().Get("paths"); raw != "" {
			paths = sparse.NormalizePaths(strings.Split(raw, ","))
		}
		entries := all
		if len(paths) > 0 {
			entries = sparse.MatchPaths(all, paths)
		}
		writeJSON(w, http.StatusOK, sparse.TreeManifest{
			Repo:        repo,
			CommitSHA:   sha,
			ProfileHash: sparse.ProfileHash(paths),
			Entries:     entries,
		})

	case "blobs":
		if parts[2] != "batch" || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		m.batchHits.Add(1)
		var req batchRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		m.mu.RLock()
		batch := make([]cas.BlobData, 0, len(req.SHAs))
		for _, sha := range req.SHAs {
			if data, ok := m.blobs[sha]; ok {
				batch = append(batch, cas.BlobData{SHA: sha, Data: data})
			}
		}
		m.mu.RUnlock()
		w.Header().Set("Content-Type", "application/zstd")
		w.WriteHeader(http.StatusOK)
		_ = cas.WriteBatchStream(w, batch)

	case "profiles":
		if len(parts) < 4 {
			http.NotFound(w, r)
			return
		}
		sha, ph := parts[2], parts[3]
		key := fmt.Sprintf("%s/%s/%s", repo, sha, ph)
		if len(parts) == 5 && parts[4] == "manifest" {
			m.mu.RLock()
			cm, ok := m.manifests[key]
			m.mu.RUnlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			writeJSON(w, http.StatusOK, cm)
			return
		}
		m.mu.RLock()
		filePath, ok := m.profiles[key]
		m.mu.RUnlock()
		if !ok {
			http.NotFound(w, r)
			return
		}
		m.rangeHeader.Store(r.Header.Get("Range"))
		f, err := os.Open(filePath)
		if err != nil {
			http.NotFound(w, r)
			return
		}
		defer f.Close()
		fi, err := f.Stat()
		if err != nil {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Type", "application/zstd")
		http.ServeContent(w, r, "profile.sgsa", fi.ModTime(), f)

	default:
		http.NotFound(w, r)
	}
}

func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestL1ColdAndHotMaterializeWithGitAndPromisorFallback(t *testing.T) {
	l2 := newMockL2(t)

	// Build a repo with 40 files in mod-a + common, plus mod-b outside sparse checkout.
	files := map[string][]byte{
		"mod-b/readme.txt": []byte("outside sparse file fetched lazily\n"),
		"Makefile":         []byte("all:\n\t@echo ok\n"),
	}
	for i := 0; i < 20; i++ {
		files[fmt.Sprintf("mod-a/f%02d.go", i)] = []byte(fmt.Sprintf("package moda\nconst V%d = %d\n", i, i))
		files[fmt.Sprintf("common/c%02d.go", i)] = []byte(fmt.Sprintf("package common\nconst C%d = %d\n", i, i))
	}
	sha1 := l2.commitFiles(t, "c1", files)

	d, err := NewDaemon(Config{
		ListenAddr: "127.0.0.1:0",
		L2URL:      l2.server.URL,
		CacheDir:   t.TempDir(),
		AZ:         "az-1",
		EnableSSE:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := d.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	paths := []string{"mod-a", "common", "Makefile"}
	ws1 := filepath.Join(t.TempDir(), "job1")
	res1, err := d.Materialize(ctx, MaterializeRequest{
		Repo:     "demo",
		Ref:      "main",
		Paths:    paths,
		DestDir:  ws1,
		ReadOnly: true,
	})
	if err != nil {
		t.Fatalf("cold Materialize failed: %v", err)
	}
	if res1.CommitSHA != sha1 {
		t.Fatalf("commit SHA mismatch: got %s want %s", res1.CommitSHA, sha1)
	}
	if res1.CASHits != 0 || res1.CASMisses != 41 {
		t.Fatalf("expected cold miss=41 hits=0, got hits=%d misses=%d", res1.CASHits, res1.CASMisses)
	}

	// Verify real git commands in ws1.
	if got := runGit(t, ws1, "rev-parse", "HEAD"); got != sha1 {
		t.Fatalf("rev-parse HEAD = %s, want %s", got, sha1)
	}
	if got := runGit(t, ws1, "status", "--short"); got != "" {
		t.Fatalf("expected clean status, got %q", got)
	}

	// On-demand checkout of outside-sparse file via L1 proxy promisor remote.
	runGit(t, ws1, "checkout", "HEAD", "--", "mod-b/readme.txt")
	gotModB, err := os.ReadFile(filepath.Join(ws1, "mod-b/readme.txt"))
	if err != nil || string(gotModB) != "outside sparse file fetched lazily\n" {
		t.Fatalf("promisor checkout failed: err=%v content=%q", err, gotModB)
	}

	// Commit modifying only 2 files in mod-a.
	sha2 := l2.commitFiles(t, "c2", map[string][]byte{
		"mod-a/f00.go": []byte("package moda\nconst V0 = 999\n"),
		"mod-a/f01.go": []byte("package moda\nconst V1 = 888\n"),
	})

	ws2 := filepath.Join(t.TempDir(), "job2")
	res2, err := d.Materialize(ctx, MaterializeRequest{
		Repo:     "demo",
		Ref:      "main",
		Paths:    paths,
		DestDir:  ws2,
		ReadOnly: true,
	})
	if err != nil {
		t.Fatalf("hot Materialize failed: %v", err)
	}
	if res2.CommitSHA != sha2 {
		t.Fatalf("hot commit SHA mismatch: got %s want %s", res2.CommitSHA, sha2)
	}
	hitRatio := float64(res2.CASHits) / float64(res2.CASHits+res2.CASMisses)
	if hitRatio < 0.95 {
		t.Fatalf("expected hot L1 CAS hit ratio >= 0.95, got %.4f (hits=%d misses=%d)", hitRatio, res2.CASHits, res2.CASMisses)
	}
	if res2.CASMisses != 2 {
		t.Fatalf("expected exactly 2 misses, got %d", res2.CASMisses)
	}
	if got := runGit(t, ws2, "status", "--short"); got != "" {
		t.Fatalf("expected clean status on ws2, got %q", got)
	}

	// Verify /v1/l1/status and /metrics expose real values.
	statusResp, err := http.Get(d.URL() + "/v1/l1/status")
	if err != nil {
		t.Fatal(err)
	}
	defer statusResp.Body.Close()
	var st StatusResponse
	if err := json.NewDecoder(statusResp.Body).Decode(&st); err != nil {
		t.Fatal(err)
	}
	if st.L1CASHits != int64(res2.CASHits) {
		t.Fatalf("status hits mismatch: %d vs %d", st.L1CASHits, res2.CASHits)
	}
	metricsResp, err := http.Get(d.URL() + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer metricsResp.Body.Close()
	mBody, _ := io.ReadAll(metricsResp.Body)
	if !strings.Contains(string(mBody), "smartgit_l1_cas_hits_total") {
		t.Fatalf("expected smartgit_l1_cas_hits_total in /metrics output")
	}

	// Wait briefly and verify SSE ref cache updated to sha2.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if sha, ok := d.CachedRef("demo", "main"); ok && sha == sha2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if sha, ok := d.CachedRef("demo", "main"); !ok || sha != sha2 {
		t.Fatalf("expected SSE ref cache demo/main=%s, got ok=%v sha=%s", sha2, ok, sha)
	}
}

func TestL1P2PProfileDownloadAndPeerServing(t *testing.T) {
	l2 := newMockL2(t)

	bigData := bytes.Repeat([]byte("SMARTGIT-P2P-BLOCK-0123456789ABCDEF"), 4000) // ~140 KB (incompressible-ish)
	for i := range bigData {
		bigData[i] ^= byte((i * 31) % 251)
	}
	sha := l2.commitFiles(t, "big", map[string][]byte{
		"assets/data.bin": bigData,
	})
	paths := []string{"assets"}
	l2.buildProfileAsset(t, "demo", sha, paths, 16*1024)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	d1, err := NewDaemon(Config{
		ListenAddr:        "127.0.0.1:0",
		L2URL:             l2.server.URL,
		CacheDir:          t.TempDir(),
		AZ:                "az-1",
		P2PThresholdBytes: 1024,
		PeerID:            "peer-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := d1.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer d1.Close()

	// Peer 1 seeds from L2 and registers chunks on its PeerServer + Tracker.
	ws1 := filepath.Join(t.TempDir(), "ws1")
	res1, err := d1.Materialize(ctx, MaterializeRequest{
		Repo:     "demo",
		Ref:      sha,
		Paths:    paths,
		DestDir:  ws1,
		ReadOnly: true,
		ForceP2P: true,
	})
	if err != nil {
		t.Fatalf("d1 P2P materialize failed: %v", err)
	}
	if !res1.UsedP2P {
		t.Fatal("expected d1 UsedP2P=true")
	}

	// Peer 2 in the same AZ must pull chunks from Peer 1's PeerServer!
	d2, err := NewDaemon(Config{
		ListenAddr:        "127.0.0.1:0",
		L2URL:             l2.server.URL,
		CacheDir:          t.TempDir(),
		AZ:                "az-1",
		P2PThresholdBytes: 1024,
		PeerID:            "peer-2",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := d2.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer d2.Close()

	ws2 := filepath.Join(t.TempDir(), "ws2")
	res2, err := d2.Materialize(ctx, MaterializeRequest{
		Repo:     "demo",
		Ref:      sha,
		Paths:    paths,
		DestDir:  ws2,
		ReadOnly: true,
		ForceP2P: true,
	})
	if err != nil {
		t.Fatalf("d2 P2P materialize failed: %v", err)
	}
	if !res2.UsedP2P || res2.P2PBytes == 0 {
		t.Fatalf("expected d2 to download via peer-1 P2P, got UsedP2P=%v P2PBytes=%d NetworkBytes=%d",
			res2.UsedP2P, res2.P2PBytes, res2.NetworkBytes)
	}
	if d1.PeerServer().BytesServed() == 0 {
		t.Fatal("expected d1 PeerServer to serve bytes to d2")
	}
	got, err := os.ReadFile(filepath.Join(ws2, "assets/data.bin"))
	if err != nil || !bytes.Equal(got, bigData) {
		t.Fatalf("d2 materialized data mismatch: err=%v len=%d", err, len(got))
	}
}

func TestDownloadProfileWithResume(t *testing.T) {
	l2 := newMockL2(t)
	payload := bytes.Repeat([]byte("RESUME-TEST-PAYLOAD-"), 8000)
	for i := range payload {
		payload[i] ^= byte(i % 199)
	}
	sha := l2.commitFiles(t, "resume", map[string][]byte{
		"bundle/blob.bin": payload,
	})
	ph, _, srcArchive := l2.buildProfileAsset(t, "demo", sha, []string{"bundle"}, 16*1024)
	fullBytes, err := os.ReadFile(srcArchive)
	if err != nil {
		t.Fatal(err)
	}
	half := len(fullBytes) / 2

	d, err := NewDaemon(Config{
		ListenAddr: "127.0.0.1:0",
		L2URL:      l2.server.URL,
		CacheDir:   t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}

	dest := filepath.Join(t.TempDir(), "profile.sgsa")
	// Simulate an interrupted download leaving the first 50% in .part.
	if err := os.WriteFile(dest+".part", fullBytes[:half], 0o644); err != nil {
		t.Fatal(err)
	}

	downloaded, resumed, err := d.DownloadProfileWithResume(context.Background(), "demo", sha, ph, []string{"bundle"}, dest)
	if err != nil {
		t.Fatalf("DownloadProfileWithResume failed: %v", err)
	}
	if resumed != int64(half) {
		t.Fatalf("expected resumed=%d, got %d", half, resumed)
	}
	if downloaded != int64(len(fullBytes)-half) {
		t.Fatalf("expected downloaded=%d, got %d", len(fullBytes)-half, downloaded)
	}
	if wantRange := fmt.Sprintf("bytes=%d-", half); l2.rangeHeader.Load() != wantRange {
		t.Fatalf("expected Range header %q, got %v", wantRange, l2.rangeHeader.Load())
	}

	got, err := os.ReadFile(dest)
	if err != nil || !bytes.Equal(got, fullBytes) {
		t.Fatalf("resumed file mismatch: err=%v len=%d want=%d", err, len(got), len(fullBytes))
	}
}

func TestL1LeaseSafetyUnderConcurrentGC(t *testing.T) {
	l2 := newMockL2(t)
	files := make(map[string][]byte)
	for i := 0; i < 30; i++ {
		files[fmt.Sprintf("pkg/file%02d.txt", i)] = bytes.Repeat([]byte{byte('a' + i%26)}, 4096)
	}
	sha := l2.commitFiles(t, "gc-test", files)

	d, err := NewDaemon(Config{
		ListenAddr: "127.0.0.1:0",
		L2URL:      l2.server.URL,
		CacheDir:   t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := d.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	// Continuously hammer low-watermark GC while 12 concurrent Materialize calls run.
	stopGC := make(chan struct{})
	var gcWG sync.WaitGroup
	gcWG.Add(1)
	go func() {
		defer gcWG.Done()
		for {
			select {
			case <-stopGC:
				return
			default:
				_, _ = d.GC(0)
			}
		}
	}()

	var wg sync.WaitGroup
	errCh := make(chan error, 12)
	for i := 0; i < 12; i++ {
		wg.Add(1)
		dest := filepath.Join(t.TempDir(), fmt.Sprintf("ws-%d", i))
		go func(dst string) {
			defer wg.Done()
			_, merr := d.Materialize(ctx, MaterializeRequest{
				Repo:     "demo",
				Ref:      sha,
				Paths:    []string{"pkg"},
				DestDir:  dst,
				ReadOnly: true,
			})
			if merr != nil {
				errCh <- merr
				return
			}
			for rel, want := range files {
				got, rerr := os.ReadFile(filepath.Join(dst, filepath.FromSlash(rel)))
				if rerr != nil || !bytes.Equal(got, want) {
					errCh <- fmt.Errorf("verify %s failed: err=%v", rel, rerr)
					return
				}
			}
		}(dest)
	}

	wg.Wait()
	close(stopGC)
	gcWG.Wait()
	close(errCh)

	for err := range errCh {
		t.Errorf("concurrent GC safety error: %v", err)
	}
}

func TestL1GitProxySingleflightAndNoDoubleCompression(t *testing.T) {
	var upstreamCalls atomic.Int64
	var seenAcceptEnc atomic.Value
	payload := bytes.Repeat([]byte("PACKDATA-"), 2000)

	startGate := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenAcceptEnc.Store(r.Header.Get("Accept-Encoding"))
		if strings.HasSuffix(r.URL.Path, "/git-upload-pack") {
			upstreamCalls.Add(1)
			<-startGate
			w.Header().Set("Content-Type", "application/x-git-upload-pack-result")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/git-receive-pack") {
			w.Header().Set("Content-Type", "application/x-git-receive-pack-result")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("000eunpack ok\n0000"))
			return
		}
		http.NotFound(w, r)
	}))
	defer upstream.Close()

	d, err := NewDaemon(Config{
		ListenAddr: "127.0.0.1:0",
		L2URL:      upstream.URL,
		CacheDir:   t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := d.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	// Seed a cached ref and verify receive-pack invalidates it.
	d.setCachedRef("demo", "main", strings.Repeat("1", 40))

	// Build a valid Protocol v2 fetch body.
	wantSHA := strings.Repeat("a", 40)
	pkts := []gitproto.Packet{
		{Type: gitproto.PktData, Data: []byte("command=fetch\n")},
		{Type: gitproto.PktDelim},
		{Type: gitproto.PktData, Data: []byte("want " + wantSHA + "\n")},
		{Type: gitproto.PktData, Data: []byte("done\n")},
		{Type: gitproto.PktFlush},
	}
	reqBody, err := gitproto.EncodePackets(pkts)
	if err != nil {
		t.Fatal(err)
	}

	const n = 5
	var wg sync.WaitGroup
	errCh := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, _ := http.NewRequest(http.MethodPost, d.URL()+"/demo.git/git-upload-pack", bytes.NewReader(reqBody))
			req.Header.Set("Git-Protocol", "version=2")
			req.Header.Set("Content-Type", "application/x-git-upload-pack-request")
			req.Header.Set("Accept-Encoding", "gzip, deflate")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				errCh <- err
				return
			}
			defer resp.Body.Close()
			if ce := resp.Header.Get("Content-Encoding"); ce == "gzip" {
				errCh <- fmt.Errorf("unexpected Content-Encoding: gzip")
				return
			}
			got, _ := io.ReadAll(resp.Body)
			if !bytes.Equal(got, payload) {
				errCh <- fmt.Errorf("payload mismatch: got %d want %d", len(got), len(payload))
			}
		}()
	}

	// Give all 5 followers a moment to join the singleflight before releasing upstream.
	time.Sleep(80 * time.Millisecond)
	close(startGate)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if upstreamCalls.Load() != 1 {
		t.Fatalf("expected singleflight to coalesce %d fetches into 1 upstream call, got %d", n, upstreamCalls.Load())
	}
	if seenAcceptEnc.Load() != "identity" {
		t.Fatalf("expected upstream Accept-Encoding=identity, got %v", seenAcceptEnc.Load())
	}

	// Verify git-receive-pack invalidates cached refs.
	rResp, err := http.Post(d.URL()+"/demo.git/git-receive-pack", "application/x-git-receive-pack-request", bytes.NewReader([]byte("0000")))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, rResp.Body)
	rResp.Body.Close()
	if _, ok := d.CachedRef("demo", "main"); ok {
		t.Fatal("expected demo/main ref cache to be invalidated after successful git-receive-pack")
	}
}

func TestL1GitProxyGzipRequestSingleflightAndFallback(t *testing.T) {
	gzipBytes := func(data []byte) []byte {
		var buf bytes.Buffer
		gw := gzip.NewWriter(&buf)
		if _, err := gw.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := gw.Close(); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}

	var fetchCalls atomic.Int64
	var lsRefsCE atomic.Value
	var lsRefsBody atomic.Value
	var fetchCE atomic.Value
	var fetchBody atomic.Value
	packPayload := bytes.Repeat([]byte("GZIP-PACK-"), 500)
	startGate := make(chan struct{})

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		ce := r.Header.Get("Content-Encoding")
		if strings.Contains(string(body), "command=fetch") {
			fetchCalls.Add(1)
			fetchCE.Store(ce)
			fetchBody.Store(body)
			<-startGate
			w.Header().Set("Content-Type", "application/x-git-upload-pack-result")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(packPayload)
			return
		}
		lsRefsCE.Store(ce)
		lsRefsBody.Store(body)
		w.Header().Set("Content-Type", "application/x-git-upload-pack-result")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("0000"))
	}))
	defer upstream.Close()

	d, err := NewDaemon(Config{
		ListenAddr: "127.0.0.1:0",
		L2URL:      upstream.URL,
		CacheDir:   t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := d.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	// 1. Two concurrent gzipped Protocol v2 fetch requests + one plain fetch must coalesce into 1 upstream call.
	wantSHA := strings.Repeat("b", 40)
	plainFetch, err := gitproto.EncodePackets([]gitproto.Packet{
		{Type: gitproto.PktData, Data: []byte("command=fetch\n")},
		{Type: gitproto.PktDelim},
		{Type: gitproto.PktData, Data: []byte("want " + wantSHA + "\n")},
		{Type: gitproto.PktData, Data: []byte("done\n")},
		{Type: gitproto.PktFlush},
	})
	if err != nil {
		t.Fatal(err)
	}
	gzFetch := gzipBytes(plainFetch)

	var wg sync.WaitGroup
	errCh := make(chan error, 3)
	for i := 0; i < 3; i++ {
		wg.Add(1)
		useGzip := i < 2
		go func(gz bool) {
			defer wg.Done()
			payload := plainFetch
			if gz {
				payload = gzFetch
			}
			req, _ := http.NewRequest(http.MethodPost, d.URL()+"/demo.git/git-upload-pack", bytes.NewReader(payload))
			req.Header.Set("Git-Protocol", "version=2")
			req.Header.Set("Content-Type", "application/x-git-upload-pack-request")
			if gz {
				req.Header.Set("Content-Encoding", "gzip")
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				errCh <- err
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				errCh <- fmt.Errorf("unexpected status %d", resp.StatusCode)
				return
			}
			if resp.Header.Get("Content-Encoding") != "" {
				errCh <- fmt.Errorf("unexpected response Content-Encoding: %q", resp.Header.Get("Content-Encoding"))
				return
			}
			got, _ := io.ReadAll(resp.Body)
			if !bytes.Equal(got, packPayload) {
				errCh <- fmt.Errorf("payload mismatch: got %d want %d", len(got), len(packPayload))
			}
		}(useGzip)
	}

	time.Sleep(80 * time.Millisecond)
	close(startGate)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if fetchCalls.Load() != 1 {
		t.Fatalf("expected 3 fetches (2 gzip + 1 plain) to coalesce into 1 upstream call, got %d", fetchCalls.Load())
	}
	if fetchCE.Load() != "" {
		t.Fatalf("expected decoded singleflight fetch to omit Content-Encoding, got %v", fetchCE.Load())
	}
	if gotBody, _ := fetchBody.Load().([]byte); !bytes.Equal(gotBody, plainFetch) {
		t.Fatalf("expected upstream to receive decoded fetch body")
	}

	// 2. Non-coalesced gzipped ls-refs request must preserve Content-Encoding: gzip and raw gzip body.
	plainLsRefs, err := gitproto.EncodePackets([]gitproto.Packet{
		{Type: gitproto.PktData, Data: []byte("command=ls-refs\n")},
		{Type: gitproto.PktDelim},
		{Type: gitproto.PktData, Data: []byte("peel\n")},
		{Type: gitproto.PktFlush},
	})
	if err != nil {
		t.Fatal(err)
	}
	gzLsRefs := gzipBytes(plainLsRefs)
	req, _ := http.NewRequest(http.MethodPost, d.URL()+"/demo.git/git-upload-pack", bytes.NewReader(gzLsRefs))
	req.Header.Set("Git-Protocol", "version=2")
	req.Header.Set("Content-Type", "application/x-git-upload-pack-request")
	req.Header.Set("Content-Encoding", "gzip")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on gzipped ls-refs, got %d", resp.StatusCode)
	}
	if lsRefsCE.Load() != "gzip" {
		t.Fatalf("expected upstream ls-refs Content-Encoding=gzip, got %v", lsRefsCE.Load())
	}
	if gotBody, _ := lsRefsBody.Load().([]byte); !bytes.Equal(gotBody, gzLsRefs) {
		t.Fatalf("expected upstream ls-refs to receive intact gzipped body")
	}
}
