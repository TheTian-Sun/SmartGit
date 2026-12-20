package l2edge

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sun/smartgit/internal/cas"
	"github.com/sun/smartgit/internal/gitproto"
	"github.com/sun/smartgit/internal/l2sync"
	"github.com/sun/smartgit/internal/p2p"
	"github.com/sun/smartgit/internal/qos"
	"github.com/sun/smartgit/internal/sparse"
)

func runCmd(t *testing.T, dir, name string, args ...string) string {
	t.Helper()
	cmd := exec.Command(name, args...)
	if dir != "" {
		cmd.Dir = dir
	}
	var out, errBuf bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		t.Fatalf("cmd %s %v failed: %v\nstderr: %s", name, args, err, errBuf.String())
	}
	return strings.TrimSpace(out.String())
}

func writeTestFile(t *testing.T, path string, data []byte, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, mode); err != nil {
		t.Fatal(err)
	}
}

type testEnv struct {
	originSrv *httptest.Server
	edgeSrv   *httptest.Server
	edge      *Server
	syncMgr   *l2sync.Manager
	workDir   string
	bareDir   string
	commit1   string
}

func setupTestEnv(t *testing.T, qosCfg qos.Config) *testEnv {
	t.Helper()
	backend := "/usr/lib/git-core/git-http-backend"
	if _, err := os.Stat(backend); err != nil {
		t.Skipf("git-http-backend not available: %v", err)
	}

	root := t.TempDir()
	bareDir := filepath.Join(root, "demo.git")
	workDir := filepath.Join(t.TempDir(), "work")

	runCmd(t, "", "git", "init", "--bare", "-b", "main", bareDir)
	runCmd(t, bareDir, "git", "config", "http.receivepack", "true")
	runCmd(t, bareDir, "git", "config", "uploadpack.allowFilter", "true")
	runCmd(t, bareDir, "git", "config", "uploadpack.allowAnySHA1InWant", "true")

	runCmd(t, "", "git", "clone", bareDir, workDir)
	runCmd(t, workDir, "git", "checkout", "-b", "main")
	runCmd(t, workDir, "git", "config", "user.name", "Edge Tester")
	runCmd(t, workDir, "git", "config", "user.email", "edge@example.com")

	writeTestFile(t, filepath.Join(workDir, "Makefile"), []byte("build:\n\t@echo build\n"), 0o644)
	writeTestFile(t, filepath.Join(workDir, "mod-a/app.go"), []byte(strings.Repeat("package moda\n// data line\n", 100)), 0o644)
	writeTestFile(t, filepath.Join(workDir, "mod-b/other.txt"), []byte("not in sparse profile\n"), 0o644)
	runCmd(t, workDir, "git", "add", "-A")
	runCmd(t, workDir, "git", "commit", "-m", "initial")
	runCmd(t, workDir, "git", "push", "-u", "origin", "main")
	commit1 := runCmd(t, workDir, "git", "rev-parse", "HEAD")

	originSrv := httptest.NewServer(&cgi.Handler{
		Path: backend,
		Env: []string{
			"GIT_PROJECT_ROOT=" + root,
			"GIT_HTTP_EXPORT_ALL=1",
		},
	})
	t.Cleanup(originSrv.Close)

	dataDir := t.TempDir()
	syncMgr, err := l2sync.NewManager(l2sync.Config{DataDir: dataDir})
	if err != nil {
		t.Fatal(err)
	}
	if err := syncMgr.RegisterRepo("demo", originSrv.URL+"/demo.git"); err != nil {
		t.Fatal(err)
	}

	limiter := qos.NewLimiter(qosCfg)
	t.Cleanup(limiter.Close)

	edge, err := NewServer(Config{
		Sync:      syncMgr,
		DataDir:   dataDir,
		QoS:       limiter,
		ChunkSize: 256, // small chunk size to test multi-chunk manifests
		NodeID:    "edge-test-1",
		BundleURI: "http://bundles.local",
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(edge.Close)

	edgeSrv := httptest.NewServer(edge)
	t.Cleanup(edgeSrv.Close)

	return &testEnv{
		originSrv: originSrv,
		edgeSrv:   edgeSrv,
		edge:      edge,
		syncMgr:   syncMgr,
		workDir:   workDir,
		bareDir:   bareDir,
		commit1:   commit1,
	}
}

func TestTreesBlobsBatchAndProfileRange(t *testing.T) {
	env := setupTestEnv(t, qos.Config{})

	// 1. Tree manifest endpoint (P0 + immutable Cache-Control).
	resp, err := http.Get(env.edgeSrv.URL + "/v1/repos/demo/trees/" + env.commit1 + "?paths=mod-a,Makefile")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("trees status %d: %s", resp.StatusCode, b)
	}
	if cc := resp.Header.Get("Cache-Control"); !strings.Contains(cc, "immutable") {
		t.Fatalf("expected immutable Cache-Control, got %q", cc)
	}
	if lane := resp.Header.Get("X-SmartGit-QoS-Lane"); lane != "P0" {
		t.Fatalf("expected P0 lane, got %q", lane)
	}
	var manifest sparse.TreeManifest
	if err := json.NewDecoder(resp.Body).Decode(&manifest); err != nil {
		t.Fatal(err)
	}
	if len(manifest.Entries) != 2 {
		t.Fatalf("expected 2 entries, got %d: %+v", len(manifest.Entries), manifest.Entries)
	}

	// 2. Batch blobs endpoint (P1, application/zstd, NO gzip double compression).
	var shas []string
	for _, e := range manifest.Entries {
		shas = append(shas, e.BlobSHA)
	}
	bodyBytes, _ := json.Marshal(map[string][]string{"shas": shas})
	req, _ := http.NewRequest(http.MethodPost, env.edgeSrv.URL+"/v1/repos/demo/blobs/batch", bytes.NewReader(bodyBytes))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept-Encoding", "gzip")
	bResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer bResp.Body.Close()
	if bResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(bResp.Body)
		t.Fatalf("blobs/batch status %d: %s", bResp.StatusCode, b)
	}
	if ce := bResp.Header.Get("Content-Encoding"); ce != "" {
		t.Fatalf("No-Double-Compression violated: Content-Encoding=%q", ce)
	}
	if ct := bResp.Header.Get("Content-Type"); ct != "application/zstd" {
		t.Fatalf("expected application/zstd, got %q", ct)
	}
	if lane := bResp.Header.Get("X-SmartGit-QoS-Lane"); lane != "P1" {
		t.Fatalf("expected P1 lane, got %q", lane)
	}
	clientCAS, err := cas.NewStore(filepath.Join(t.TempDir(), "client-cas"))
	if err != nil {
		t.Fatal(err)
	}
	n, err := clientCAS.ImportBatchStream(bResp.Body)
	if err != nil || n != len(shas) {
		t.Fatalf("ImportBatchStream got (%d, %v), want (%d, nil)", n, err, len(shas))
	}

	// Reject batch > 500 SHAs.
	tooMany := make([]string, 501)
	for i := range tooMany {
		tooMany[i] = shas[0]
	}
	badBody, _ := json.Marshal(map[string][]string{"shas": tooMany})
	badResp, err := http.Post(env.edgeSrv.URL+"/v1/repos/demo/blobs/batch", "application/json", bytes.NewReader(badBody))
	if err != nil {
		t.Fatal(err)
	}
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for >500 SHAs, got %d", badResp.StatusCode)
	}

	// 3. Profile archive (P2, Accept-Ranges, HTTP Range 206, NO gzip, P2P manifest).
	profURL := env.edgeSrv.URL + "/v1/repos/demo/profiles/" + env.commit1 + "/" + manifest.ProfileHash + "?paths=mod-a,Makefile"
	pReq, _ := http.NewRequest(http.MethodGet, profURL, nil)
	pReq.Header.Set("Accept-Encoding", "gzip")
	pResp, err := http.DefaultClient.Do(pReq)
	if err != nil {
		t.Fatal(err)
	}
	fullArchive, _ := io.ReadAll(pResp.Body)
	pResp.Body.Close()
	if pResp.StatusCode != http.StatusOK {
		t.Fatalf("profile status %d: %s", pResp.StatusCode, fullArchive)
	}
	if ce := pResp.Header.Get("Content-Encoding"); ce != "" {
		t.Fatalf("profile No-Double-Compression violated: Content-Encoding=%q", ce)
	}
	if ar := pResp.Header.Get("Accept-Ranges"); ar != "bytes" {
		t.Fatalf("expected Accept-Ranges: bytes, got %q", ar)
	}
	if _, err := sparse.UnpackArchive(bytes.NewReader(fullArchive), t.TempDir()); err != nil {
		t.Fatalf("profile UnpackArchive failed: %v", err)
	}

	// HTTP Range resume check.
	rReq, _ := http.NewRequest(http.MethodGet, profURL, nil)
	rReq.Header.Set("Range", "bytes=10-49")
	rResp, err := http.DefaultClient.Do(rReq)
	if err != nil {
		t.Fatal(err)
	}
	part, _ := io.ReadAll(rResp.Body)
	rResp.Body.Close()
	if rResp.StatusCode != http.StatusPartialContent {
		t.Fatalf("expected 206 Partial Content, got %d", rResp.StatusCode)
	}
	if !bytes.Equal(part, fullArchive[10:50]) {
		t.Fatalf("range bytes mismatch: got %d bytes", len(part))
	}

	// P2P manifest & chunk serving.
	mResp, err := http.Get(env.edgeSrv.URL + "/v1/repos/demo/profiles/" + env.commit1 + "/" + manifest.ProfileHash + "/manifest")
	if err != nil {
		t.Fatal(err)
	}
	defer mResp.Body.Close()
	if mResp.StatusCode != http.StatusOK {
		t.Fatalf("manifest status %d", mResp.StatusCode)
	}
	var chunkManifest p2p.ChunkManifest
	if err := json.NewDecoder(mResp.Body).Decode(&chunkManifest); err != nil {
		t.Fatal(err)
	}
	if len(chunkManifest.Chunks) == 0 || chunkManifest.TotalSize != int64(len(fullArchive)) {
		t.Fatalf("unexpected chunk manifest: %+v", chunkManifest)
	}
	cResp, err := http.Get(env.edgeSrv.URL + "/v1/p2p/chunk?asset_id=" + chunkManifest.AssetID + "&chunk=0")
	if err != nil {
		t.Fatal(err)
	}
	chunk0, _ := io.ReadAll(cResp.Body)
	cResp.Body.Close()
	if cResp.StatusCode != http.StatusOK || !p2p.VerifyChunk(chunk0, chunkManifest.Chunks[0].SHA256) {
		t.Fatalf("chunk 0 fetch/verify failed: status=%d len=%d", cResp.StatusCode, len(chunk0))
	}
}

func TestSmartHTTPV2BundleURIClonePushAndSSE(t *testing.T) {
	env := setupTestEnv(t, qos.Config{})

	// 1. Verify /info/refs injects bundle-uri for Protocol v2.
	infoReq, _ := http.NewRequest(http.MethodGet, env.edgeSrv.URL+"/demo.git/info/refs?service=git-upload-pack", nil)
	infoReq.Header.Set("Git-Protocol", "version=2")
	infoReq.Header.Set("Accept-Encoding", "gzip")
	infoResp, err := http.DefaultClient.Do(infoReq)
	if err != nil {
		t.Fatal(err)
	}
	infoBody, _ := io.ReadAll(infoResp.Body)
	infoResp.Body.Close()
	if infoResp.StatusCode != http.StatusOK {
		t.Fatalf("info/refs status %d: %s", infoResp.StatusCode, infoBody)
	}
	if !strings.Contains(string(infoBody), "bundle-uri\n") {
		t.Fatalf("expected bundle-uri capability in advertisement:\n%q", string(infoBody))
	}

	// Verify command=bundle-uri returns valid v2 pkt-line response.
	var bundleReqBuf bytes.Buffer
	_ = gitproto.WritePktLine(&bundleReqBuf, []byte("command=bundle-uri\n"))
	_ = gitproto.WriteFlush(&bundleReqBuf)
	bReq, _ := http.NewRequest(http.MethodPost, env.edgeSrv.URL+"/demo.git/git-upload-pack", &bundleReqBuf)
	bReq.Header.Set("Git-Protocol", "version=2")
	bResp, err := http.DefaultClient.Do(bReq)
	if err != nil {
		t.Fatal(err)
	}
	bBody, _ := io.ReadAll(bResp.Body)
	bResp.Body.Close()
	if bResp.StatusCode != http.StatusOK || !strings.Contains(string(bBody), "bundle.smartgit.uri=") {
		t.Fatalf("unexpected bundle-uri response: status=%d body=%q", bResp.StatusCode, string(bBody))
	}

	// 2. Real git partial clone via L2 Edge.
	cloneDir := filepath.Join(t.TempDir(), "clone")
	runCmd(t, "", "git", "-c", "protocol.version=2", "clone", "--filter=blob:none", env.edgeSrv.URL+"/demo.git", cloneDir)
	clonedSHA := runCmd(t, cloneDir, "git", "rev-parse", "HEAD")
	if clonedSHA != env.commit1 {
		t.Fatalf("cloned SHA = %s, want %s", clonedSHA, env.commit1)
	}

	// 3. Direct Protocol v2 fetch coalescing & cache hit test.
	var fetchBuf bytes.Buffer
	_ = gitproto.WritePktLine(&fetchBuf, []byte("command=fetch\n"))
	_ = gitproto.WritePktLine(&fetchBuf, []byte("agent=git/2.43.0\n"))
	_ = gitproto.WriteDelim(&fetchBuf)
	_ = gitproto.WritePktLine(&fetchBuf, []byte("want "+env.commit1+"\n"))
	_ = gitproto.WritePktLine(&fetchBuf, []byte("done\n"))
	_ = gitproto.WriteFlush(&fetchBuf)
	fetchBytes := fetchBuf.Bytes()

	for i := 0; i < 2; i++ {
		fReq, _ := http.NewRequest(http.MethodPost, env.edgeSrv.URL+"/demo.git/git-upload-pack", bytes.NewReader(fetchBytes))
		fReq.Header.Set("Git-Protocol", "version=2")
		fReq.Header.Set("Accept-Encoding", "gzip")
		fResp, err := http.DefaultClient.Do(fReq)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, fResp.Body)
		fResp.Body.Close()
		if fResp.StatusCode != http.StatusOK {
			t.Fatalf("fetch #%d status %d", i, fResp.StatusCode)
		}
		if ce := fResp.Header.Get("Content-Encoding"); ce != "" {
			t.Fatalf("upload-pack No-Double-Compression violated: %q", ce)
		}
		if lane := fResp.Header.Get("X-SmartGit-QoS-Lane"); lane != "P2" {
			t.Fatalf("expected P2 lane for full fetch without have, got %q", lane)
		}
	}
	if env.edge.Metrics().L2CacheHits() < 1 {
		t.Fatalf("expected >=1 L2 singleflight cache hit on repeated fetch, got %d", env.edge.Metrics().L2CacheHits())
	}

	// 4. Subscribe to SSE /v1/events/refs, push a commit through L2 Edge, verify RYOW + SSE.
	sseCtx, sseCancel := context.WithCancel(context.Background())
	defer sseCancel()
	sseReq, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, env.edgeSrv.URL+"/v1/events/refs?repo=demo", nil)
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatal(err)
	}
	defer sseResp.Body.Close()

	eventCh := make(chan l2sync.RefEvent, 4)
	go func() {
		sc := bufio.NewScanner(sseResp.Body)
		for sc.Scan() {
			line := sc.Text()
			if strings.HasPrefix(line, "data: ") {
				var ev l2sync.RefEvent
				if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err == nil {
					eventCh <- ev
				}
			}
		}
	}()

	// Give SSE subscription a moment to register.
	time.Sleep(50 * time.Millisecond)

	// Push new branch commit through L2 Edge.
	runCmd(t, env.workDir, "git", "checkout", "-b", "ci/auto-fix")
	writeTestFile(t, filepath.Join(env.workDir, "mod-a/fix.txt"), []byte("fixed\n"), 0o644)
	runCmd(t, env.workDir, "git", "add", "-A")
	runCmd(t, env.workDir, "git", "commit", "-m", "auto fix")
	fixSHA := runCmd(t, env.workDir, "git", "rev-parse", "HEAD")
	runCmd(t, env.workDir, "git", "push", env.edgeSrv.URL+"/demo.git", "ci/auto-fix")

	// Verify RYOW on /v1/repos/demo/refs/ci/auto-fix (slash in branch name!).
	refResp, err := http.Get(env.edgeSrv.URL + "/v1/repos/demo/refs/ci/auto-fix")
	if err != nil {
		t.Fatal(err)
	}
	defer refResp.Body.Close()
	if refResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(refResp.Body)
		t.Fatalf("refs lookup status %d: %s", refResp.StatusCode, b)
	}
	var refJSON map[string]string
	if err := json.NewDecoder(refResp.Body).Decode(&refJSON); err != nil {
		t.Fatal(err)
	}
	if refJSON["sha"] != fixSHA {
		t.Fatalf("RYOW ref lookup = %s, want %s", refJSON["sha"], fixSHA)
	}

	select {
	case ev := <-eventCh:
		if ev.Repo != "demo" || ev.Ref != "refs/heads/ci/auto-fix" || ev.SHA != fixSHA {
			t.Fatalf("unexpected SSE event: %+v", ev)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for SSE ref update event")
	}
}

func TestQoSP2OverloadSheddingAndOpsEndpoints(t *testing.T) {
	env := setupTestEnv(t, qos.Config{
		MaxConcurrency: 1,
		MinRetryAfter:  100 * time.Millisecond,
		MaxRetryAfter:  500 * time.Millisecond,
	})

	// Occupy the single concurrency slot so P2 sheds with 503 + Retry-After.
	release, err := env.edge.QoS().Acquire(context.Background(), qos.LaneP1)
	if err != nil {
		t.Fatal(err)
	}
	defer release()

	pResp, err := http.Get(env.edgeSrv.URL + "/v1/repos/demo/profiles/" + env.commit1 + "/auto?paths=Makefile")
	if err != nil {
		t.Fatal(err)
	}
	pResp.Body.Close()
	if pResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for overloaded P2, got %d", pResp.StatusCode)
	}
	if pResp.Header.Get("Retry-After") == "" {
		t.Fatal("expected Retry-After header on 503 response")
	}

	// P0 refs endpoint MUST still succeed!
	rResp, err := http.Get(env.edgeSrv.URL + "/v1/repos/demo/refs/main")
	if err != nil {
		t.Fatal(err)
	}
	rResp.Body.Close()
	if rResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for P0 refs during P2 overload, got %d", rResp.StatusCode)
	}

	// Metrics endpoint.
	mResp, err := http.Get(env.edgeSrv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	mBody, _ := io.ReadAll(mResp.Body)
	mResp.Body.Close()
	if mResp.StatusCode != http.StatusOK || !strings.Contains(string(mBody), "smartgit_qos_lane_rejections_total") {
		t.Fatalf("unexpected /metrics response: status=%d", mResp.StatusCode)
	}

	// Router status endpoint.
	rtResp, err := http.Get(env.edgeSrv.URL + "/v1/router/status")
	if err != nil {
		t.Fatal(err)
	}
	rtResp.Body.Close()
	if rtResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for /v1/router/status, got %d", rtResp.StatusCode)
	}

	// P2P announce & peers endpoints.
	ann := `{"peer_id":"p1","address":"http://127.0.0.1:9001","az":"az-1","asset_id":"demo-asset","chunks":[0]}`
	aResp, err := http.Post(env.edgeSrv.URL+"/v1/p2p/announce", "application/json", strings.NewReader(ann))
	if err != nil {
		t.Fatal(err)
	}
	aResp.Body.Close()
	if aResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for /v1/p2p/announce, got %d", aResp.StatusCode)
	}
	peersResp, err := http.Get(env.edgeSrv.URL + "/v1/p2p/peers?chunk_id=demo-asset:0&az=az-1")
	if err != nil {
		t.Fatal(err)
	}
	defer peersResp.Body.Close()
	if peersResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for /v1/p2p/peers, got %d", peersResp.StatusCode)
	}
	var pr p2p.PeersResponse
	if err := json.NewDecoder(peersResp.Body).Decode(&pr); err != nil {
		t.Fatal(err)
	}
	if len(pr.Peers) != 1 || pr.Peers[0].PeerID != "p1" || !pr.Peers[0].SameAZ {
		t.Fatalf("unexpected peers response: %+v", pr)
	}
}

func TestUploadPackErrorDoesNotReturnSilent200(t *testing.T) {
	env := setupTestEnv(t, qos.Config{})

	// Send garbage bytes claiming version=2 (without Content-Encoding: gzip).
	req, _ := http.NewRequest(http.MethodPost, env.edgeSrv.URL+"/demo.git/git-upload-pack", strings.NewReader("not-a-valid-pktline"))
	req.Header.Set("Git-Protocol", "version=2")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("expected HTTP 500 on git upload-pack failure, got %d (body=%q)", resp.StatusCode, string(body))
	}
	if len(body) == 0 {
		t.Fatal("expected error message body on HTTP 500 response")
	}
}
