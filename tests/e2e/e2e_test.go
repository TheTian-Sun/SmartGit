//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sun/smartgit/internal/gitproto"
	"github.com/sun/smartgit/internal/l1"
	"github.com/sun/smartgit/internal/l2edge"
	"github.com/sun/smartgit/internal/l2sync"
	"github.com/sun/smartgit/internal/metrics"
	"github.com/sun/smartgit/internal/qos"
	"github.com/sun/smartgit/internal/sparse"
)

const (
	testRepoName   = "monorepo"
	gitHTTPBackend = "/usr/lib/git-core/git-http-backend"
)

type e2eCluster struct {
	t          *testing.T
	originRoot string
	bareDir    string
	seedWork   string
	originSrv  *httptest.Server
	syncMgr    *l2sync.Manager
	edge       *l2edge.Server
	edgeSrv    *httptest.Server
	metrics    *metrics.Registry
	initialSHA string
	modACommon map[string][]byte
	expected   map[string][]byte
}

type clusterOptions struct {
	qosCfg    qos.Config
	chunkSize int64
}

func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	return runGitWithEnv(t, dir, nil, args...)
}

func runGitWithEnv(t *testing.T, dir string, extraEnv []string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=SmartGit E2E",
		"GIT_AUTHOR_EMAIL=e2e@smartgit.local",
		"GIT_COMMITTER_NAME=SmartGit E2E",
		"GIT_COMMITTER_EMAIL=e2e@smartgit.local",
		"GIT_TERMINAL_PROMPT=0",
	)
	if len(extraEnv) > 0 {
		cmd.Env = append(cmd.Env, extraEnv...)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("git %v (dir=%s) failed: %v\nstdout: %s\nstderr: %s", args, dir, err, stdout.String(), stderr.String())
	}
	return strings.TrimSpace(stdout.String())
}

func writeFile(t *testing.T, path string, data []byte, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, data, mode); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func pseudoRandomBytes(seed int64, n int) []byte {
	rng := rand.New(rand.NewSource(seed))
	buf := make([]byte, n)
	rng.Read(buf)
	return buf
}

func setupCluster(t *testing.T, opts clusterOptions) *e2eCluster {
	t.Helper()
	if _, err := os.Stat(gitHTTPBackend); err != nil {
		t.Skipf("git-http-backend not available at %s: %v", gitHTTPBackend, err)
	}

	originRoot := t.TempDir()
	bareDir := filepath.Join(originRoot, testRepoName+".git")
	seedWork := filepath.Join(t.TempDir(), "seed-work")

	runGit(t, originRoot, "init", "--bare", "-b", "main", bareDir)
	runGit(t, bareDir, "config", "http.receivepack", "true")
	runGit(t, bareDir, "config", "http.uploadpack", "true")
	runGit(t, bareDir, "config", "uploadpack.allowFilter", "true")
	runGit(t, bareDir, "config", "uploadpack.allowAnySHA1InWant", "true")
	runGit(t, bareDir, "config", "uploadpack.allowReachableSHA1InWant", "true")
	runGit(t, bareDir, "config", "uploadpack.allowTipSHA1InWant", "true")

	// Start real git-http-backend CGI Origin server.
	// Spool chunked bodies (ContentLength < 0) so CGI git-http-backend never rejects >1MB pushes with HTTP 400.
	cgiHandler := &cgi.Handler{
		Path: gitHTTPBackend,
		Env: []string{
			"GIT_PROJECT_ROOT=" + originRoot,
			"GIT_HTTP_EXPORT_ALL=1",
		},
	}
	originSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body != nil && r.ContentLength < 0 {
			body, err := io.ReadAll(r.Body)
			_ = r.Body.Close()
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			r.ContentLength = int64(len(body))
			r.TransferEncoding = nil
		}
		cgiHandler.ServeHTTP(w, r)
	}))
	t.Cleanup(originSrv.Close)

	// Populate realistic multi-module monorepo with multiple commits.
	if err := os.MkdirAll(seedWork, 0o755); err != nil {
		t.Fatalf("mkdir seedWork: %v", err)
	}
	runGit(t, seedWork, "init", "-b", "main")
	runGit(t, seedWork, "config", "user.name", "SmartGit E2E")
	runGit(t, seedWork, "config", "user.email", "e2e@smartgit.local")
	runGit(t, seedWork, "remote", "add", "origin", originSrv.URL+"/"+testRepoName+".git")

	expected := make(map[string][]byte)
	modACommon := make(map[string][]byte)

	// Commit 1: base common + mod-b + mod-c + heavy binary-like assets.
	for i := 0; i < 15; i++ {
		rel := fmt.Sprintf("common/lib_%02d.go", i)
		content := []byte(fmt.Sprintf("package common\n\n// Shared utility %02d\nfunc Helper%02d() string { return %q }\n%s\n",
			i, i, fmt.Sprintf("common-v1-%02d", i), strings.Repeat("// padding line for realistic blob size\n", 16)))
		writeFile(t, filepath.Join(seedWork, rel), content, 0o644)
		expected[rel] = content
		modACommon[rel] = content
	}

	modBReadme := []byte("mod-b README: on-demand fallback verification file\nversion=1\n")
	writeFile(t, filepath.Join(seedWork, "mod-b/readme.txt"), modBReadme, 0o644)
	expected["mod-b/readme.txt"] = modBReadme
	for i := 0; i < 8; i++ {
		rel := fmt.Sprintf("mod-b/service_%02d.go", i)
		content := []byte(fmt.Sprintf("package modb\nfunc B%02d() int { return %d }\n", i, i))
		writeFile(t, filepath.Join(seedWork, rel), content, 0o644)
		expected[rel] = content
	}
	modBBin := pseudoRandomBytes(1001, 512*1024)
	writeFile(t, filepath.Join(seedWork, "mod-b/assets/model.bin"), modBBin, 0o644)
	expected["mod-b/assets/model.bin"] = modBBin

	for i := 0; i < 8; i++ {
		rel := fmt.Sprintf("mod-c/worker_%02d.go", i)
		content := []byte(fmt.Sprintf("package modc\nfunc C%02d() int { return %d }\n", i, i))
		writeFile(t, filepath.Join(seedWork, rel), content, 0o644)
		expected[rel] = content
	}
	modCBin := pseudoRandomBytes(2002, 512*1024)
	writeFile(t, filepath.Join(seedWork, "mod-c/assets/data.bin"), modCBin, 0o644)
	expected["mod-c/assets/data.bin"] = modCBin

	// Heavy incompressible blobs for QoS P2 storm & Range resume tests (2 MiB total).
	for i := 0; i < 2; i++ {
		rel := fmt.Sprintf("heavy/bundle_%02d.bin", i)
		content := pseudoRandomBytes(int64(9000+i), 1024*1024)
		writeFile(t, filepath.Join(seedWork, rel), content, 0o644)
		expected[rel] = content
	}

	runGit(t, seedWork, "add", ".")
	runGit(t, seedWork, "commit", "-m", "chore: initial common, mod-b, mod-c, and heavy assets")

	// Commit 2: add mod-a with 35 unique files (total mod-a + common = 50 unique files).
	// Changing 2 files in mod-a yields 48/50 = 96.0% CAS hit rate (>= 95%).
	for i := 0; i < 34; i++ {
		rel := fmt.Sprintf("mod-a/file_%02d.go", i)
		content := []byte(fmt.Sprintf("package moda\n\n// Module A source %02d\nfunc Func%02d() string { return %q }\n%s\n",
			i, i, fmt.Sprintf("moda-v1-%02d", i), strings.Repeat("// business logic comment line\n", 24)))
		writeFile(t, filepath.Join(seedWork, rel), content, 0o644)
		expected[rel] = content
		modACommon[rel] = content
	}
	appGo := []byte("package moda\n\nconst AppVersion = \"1.0.0\"\n\nfunc Run() string { return AppVersion }\n")
	writeFile(t, filepath.Join(seedWork, "mod-a/app.go"), appGo, 0o644)
	expected["mod-a/app.go"] = appGo
	modACommon["mod-a/app.go"] = appGo

	runGit(t, seedWork, "add", ".")
	runGit(t, seedWork, "commit", "-m", "feat(mod-a): add 35 module files")
	initialSHA := runGit(t, seedWork, "rev-parse", "HEAD")

	// Push both commits to the real HTTP Origin.
	runGit(t, seedWork, "push", "-u", "origin", "main")

	reg := metrics.NewRegistry()
	syncMgr, err := l2sync.NewManager(l2sync.Config{
		DataDir:     t.TempDir(),
		RefCacheTTL: 1500 * time.Millisecond,
		Metrics:     reg,
	})
	if err != nil {
		t.Fatalf("l2sync.NewManager: %v", err)
	}
	if err := syncMgr.RegisterRepo(testRepoName, originSrv.URL+"/"+testRepoName+".git"); err != nil {
		t.Fatalf("RegisterRepo: %v", err)
	}
	if err := syncMgr.SyncRepo(context.Background(), testRepoName); err != nil {
		t.Fatalf("SyncRepo: %v", err)
	}

	var limiter *qos.Limiter
	if opts.qosCfg.TotalBytesPerSec > 0 || opts.qosCfg.MaxConcurrency > 0 {
		limiter = qos.NewLimiter(opts.qosCfg)
		t.Cleanup(limiter.Close)
	}

	chunkSize := opts.chunkSize
	if chunkSize <= 0 {
		chunkSize = 64 * 1024
	}
	edge, err := l2edge.NewServer(l2edge.Config{
		Sync:      syncMgr,
		DataDir:   t.TempDir(),
		QoS:       limiter,
		Metrics:   reg,
		ChunkSize: chunkSize,
		NodeID:    "edge-1",
	})
	if err != nil {
		t.Fatalf("l2edge.NewServer: %v", err)
	}
	t.Cleanup(func() { edge.Close() })

	edgeSrv := httptest.NewServer(edge.Handler())
	t.Cleanup(edgeSrv.Close)

	return &e2eCluster{
		t:          t,
		originRoot: originRoot,
		bareDir:    bareDir,
		seedWork:   seedWork,
		originSrv:  originSrv,
		syncMgr:    syncMgr,
		edge:       edge,
		edgeSrv:    edgeSrv,
		metrics:    reg,
		initialSHA: initialSHA,
		modACommon: modACommon,
		expected:   expected,
	}
}

func (c *e2eCluster) startL1(name, az, l2URL string, maxCASBytes int64) *l1.Daemon {
	c.t.Helper()
	d, err := l1.NewDaemon(l1.Config{
		ListenAddr:  "127.0.0.1:0",
		L2URL:       l2URL,
		CacheDir:    c.t.TempDir(),
		AZ:          az,
		PeerID:      name,
		MaxCASBytes: maxCASBytes,
		EnableSSE:   true,
	})
	if err != nil {
		c.t.Fatalf("l1.NewDaemon(%s): %v", name, err)
	}
	if err := d.Start(context.Background()); err != nil {
		c.t.Fatalf("l1.Start(%s): %v", name, err)
	}
	c.t.Cleanup(func() { _ = d.Close() })
	return d
}

func listWorkspaceFiles(t *testing.T, root string) []string {
	t.Helper()
	var files []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, rerr := filepath.Rel(root, path)
		if rerr != nil {
			return rerr
		}
		if rel == "." {
			return nil
		}
		if d.IsDir() {
			if rel == ".git" {
				return filepath.SkipDir
			}
			return nil
		}
		files = append(files, filepath.ToSlash(rel))
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	sort.Strings(files)
	return files
}

func assertFilesMatch(t *testing.T, destDir string, expected map[string][]byte) {
	t.Helper()
	gotFiles := listWorkspaceFiles(t, destDir)
	wantFiles := make([]string, 0, len(expected))
	for rel := range expected {
		wantFiles = append(wantFiles, rel)
	}
	sort.Strings(wantFiles)

	if len(gotFiles) != len(wantFiles) {
		t.Fatalf("workspace file count mismatch: got %d, want %d\ngot: %v\nwant: %v",
			len(gotFiles), len(wantFiles), gotFiles, wantFiles)
	}
	for i := range wantFiles {
		if gotFiles[i] != wantFiles[i] {
			t.Fatalf("file list mismatch at %d: got %q, want %q", i, gotFiles[i], wantFiles[i])
		}
		got, err := os.ReadFile(filepath.Join(destDir, filepath.FromSlash(gotFiles[i])))
		if err != nil {
			t.Fatalf("read %s: %v", gotFiles[i], err)
		}
		if !bytes.Equal(got, expected[wantFiles[i]]) {
			t.Fatalf("content mismatch for %s: got sha256=%s len=%d, want sha256=%s len=%d",
				gotFiles[i], sha256Hex(got), len(got), sha256Hex(expected[wantFiles[i]]), len(expected[wantFiles[i]]))
		}
	}
}

// E2E-01: Read-only CI materialize cold + warm cross-job reuse (CAS hit rate >= 95%).
func TestE2E01_ReadOnlyMaterializeColdAndWarm(t *testing.T) {
	c := setupCluster(t, clusterOptions{})
	l1A := c.startL1("node-a", "az-1", c.edgeSrv.URL, 0)
	ctx := context.Background()

	// 1. Cold materialize on mod-a,common.
	coldDir := filepath.Join(t.TempDir(), "job-cold")
	coldRes, err := l1A.Materialize(ctx, l1.MaterializeRequest{
		Repo:     testRepoName,
		Ref:      "main",
		Paths:    []string{"mod-a", "common"},
		DestDir:  coldDir,
		ReadOnly: true,
	})
	if err != nil {
		t.Fatalf("cold Materialize failed: %v", err)
	}
	if coldRes.CommitSHA != c.initialSHA {
		t.Fatalf("cold CommitSHA = %s, want %s", coldRes.CommitSHA, c.initialSHA)
	}
	if coldRes.CASHits != 0 || coldRes.CASMisses != len(c.modACommon) {
		t.Fatalf("unexpected cold CAS stats: hits=%d misses=%d want_misses=%d",
			coldRes.CASHits, coldRes.CASMisses, len(c.modACommon))
	}
	assertFilesMatch(t, coldDir, c.modACommon)

	// Verify exact content matches `git show` from Origin.
	gitShowApp := runGit(t, c.bareDir, "show", c.initialSHA+":mod-a/app.go")
	diskApp, err := os.ReadFile(filepath.Join(coldDir, "mod-a/app.go"))
	if err != nil {
		t.Fatalf("read cold mod-a/app.go: %v", err)
	}
	if strings.TrimSpace(string(diskApp)) != gitShowApp {
		t.Fatalf("mod-a/app.go mismatch vs git show")
	}

	// Verify lightweight .git works cleanly.
	headSHA := runGit(t, coldDir, "rev-parse", "HEAD")
	if headSHA != c.initialSHA {
		t.Fatalf("cold git rev-parse HEAD = %s, want %s", headSHA, c.initialSHA)
	}
	statusOut := runGit(t, coldDir, "status", "--short")
	if statusOut != "" {
		t.Fatalf("expected clean cold worktree, got status:\n%s", statusOut)
	}

	// 2. Push a new commit changing ONLY 2 files in mod-a.
	changed0 := []byte("package moda\n\n// Updated file 00 in commit 2\nfunc Func00() string { return \"moda-v2-00\" }\n")
	changed1 := []byte("package moda\n\n// Updated file 01 in commit 2\nfunc Func01() string { return \"moda-v2-01\" }\n")
	writeFile(t, filepath.Join(c.seedWork, "mod-a/file_00.go"), changed0, 0o644)
	writeFile(t, filepath.Join(c.seedWork, "mod-a/file_01.go"), changed1, 0o644)
	runGit(t, c.seedWork, "add", "mod-a/file_00.go", "mod-a/file_01.go")
	runGit(t, c.seedWork, "commit", "-m", "fix(mod-a): update 2 files")
	commit2 := runGit(t, c.seedWork, "rev-parse", "HEAD")
	runGit(t, c.seedWork, "push", "origin", "main")

	if err := c.syncMgr.SyncRepo(ctx, testRepoName); err != nil {
		t.Fatalf("SyncRepo after commit2: %v", err)
	}

	expectedV2 := make(map[string][]byte, len(c.modACommon))
	for k, v := range c.modACommon {
		expectedV2[k] = v
	}
	expectedV2["mod-a/file_00.go"] = changed0
	expectedV2["mod-a/file_01.go"] = changed1

	// 3. Warm materialize on the same L1 node.
	warmDir := filepath.Join(t.TempDir(), "job-warm")
	warmRes, err := l1A.Materialize(ctx, l1.MaterializeRequest{
		Repo:     testRepoName,
		Ref:      commit2,
		Paths:    []string{"mod-a", "common"},
		DestDir:  warmDir,
		ReadOnly: true,
	})
	if err != nil {
		t.Fatalf("warm Materialize failed: %v", err)
	}
	assertFilesMatch(t, warmDir, expectedV2)

	if gotHead := runGit(t, warmDir, "rev-parse", "HEAD"); gotHead != commit2 {
		t.Fatalf("warm git rev-parse HEAD = %s, want %s", gotHead, commit2)
	}
	if statusOut := runGit(t, warmDir, "status", "--short"); statusOut != "" {
		t.Fatalf("expected clean warm worktree, got status:\n%s", statusOut)
	}

	hitRate := float64(warmRes.CASHits) / float64(warmRes.CASHits+warmRes.CASMisses)
	if hitRate < 0.95 {
		t.Fatalf("warm CAS hit rate = %.4f (%d/%d), want >= 0.95",
			hitRate, warmRes.CASHits, warmRes.CASHits+warmRes.CASMisses)
	}
	if warmRes.CASMisses != 2 {
		t.Fatalf("warm CASMisses = %d, want 2", warmRes.CASMisses)
	}
	maxExpectedWire := int64(len(changed0)+len(changed1))*2 + 2048
	if warmRes.NetworkBytes > maxExpectedWire || warmRes.NetworkBytes >= coldRes.NetworkBytes/4 {
		t.Fatalf("warm NetworkBytes too large: warm=%d cold=%d maxExpected=%d",
			warmRes.NetworkBytes, coldRes.NetworkBytes, maxExpectedWire)
	}
	t.Logf("E2E-01 passed: cold=%d bytes (%d misses), warm=%d bytes (%d hits / %d misses = %.2f%% hit rate)",
		coldRes.NetworkBytes, coldRes.CASMisses, warmRes.NetworkBytes, warmRes.CASHits, warmRes.CASMisses, hitRate*100)
}

// E2E-02: Transparent on-demand fallback fetch of an outside-sparse file via local L1 promisor.
func TestE2E02_ReadOnlyMaterializeOnDemandFallback(t *testing.T) {
	c := setupCluster(t, clusterOptions{})
	l1A := c.startL1("node-a", "az-1", c.edgeSrv.URL, 0)

	destDir := filepath.Join(t.TempDir(), "job-sparse")
	_, err := l1A.Materialize(context.Background(), l1.MaterializeRequest{
		Repo:     testRepoName,
		Ref:      c.initialSHA,
		Paths:    []string{"mod-a", "common"},
		DestDir:  destDir,
		ReadOnly: true,
	})
	if err != nil {
		t.Fatalf("Materialize failed: %v", err)
	}

	target := filepath.Join(destDir, "mod-b/readme.txt")
	if _, err := os.Stat(target); !os.IsNotExist(err) {
		t.Fatalf("expected mod-b/readme.txt to be absent initially, err=%v", err)
	}

	// Transparently fetch outside-sparse blob via L1 promisor remote.
	runGit(t, destDir, "checkout", "HEAD", "--", "mod-b/readme.txt")

	got, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("read fetched mod-b/readme.txt: %v", err)
	}
	want := c.expected["mod-b/readme.txt"]
	if !bytes.Equal(got, want) {
		t.Fatalf("mod-b/readme.txt content mismatch: got %q, want %q", string(got), string(want))
	}
	t.Logf("E2E-02 passed: transparently fetched mod-b/readme.txt (%d bytes) via L1 promisor", len(got))
}

// E2E-03: Standard git CLI transparent proxy RW branch switch, write-through push, and RYOW (< 2s).
func TestE2E03_TransparentGitProxyRWBranchSwitchPushRYOW(t *testing.T) {
	c := setupCluster(t, clusterOptions{})
	l1A := c.startL1("node-a", "az-1", c.edgeSrv.URL, 0)
	l1B := c.startL1("node-b", "az-2", c.edgeSrv.URL, 0)

	originRepoURL := c.originSrv.URL + "/" + testRepoName + ".git"
	insteadOfKeyA := fmt.Sprintf("url.%s/.insteadOf", l1A.URL())
	insteadOfKeyB := fmt.Sprintf("url.%s/.insteadOf", l1B.URL())
	originPrefix := c.originSrv.URL + "/"

	// Machine A clones via L1 transparent proxy with blob:none + sparse.
	workA := filepath.Join(t.TempDir(), "machine-a")
	runGit(t, "", "-c", insteadOfKeyA+"="+originPrefix,
		"clone", "--filter=blob:none", "--sparse", originRepoURL, workA)
	runGit(t, workA, "config", "user.name", "Machine A")
	runGit(t, workA, "config", "user.email", "a@smartgit.local")
	runGit(t, workA, "config", insteadOfKeyA, originPrefix)

	runGit(t, workA, "sparse-checkout", "set", "mod-a")
	runGit(t, workA, "checkout", "-b", "ci/auto-fix")

	updatedApp := fmt.Sprintf("package moda\n\nconst AppVersion = \"1.0.1-autofix-%d\"\n\nfunc Run() string { return AppVersion }\n", time.Now().UnixNano())
	writeFile(t, filepath.Join(workA, "mod-a/app.go"), []byte(updatedApp), 0o644)
	runGit(t, workA, "add", "mod-a/app.go")
	runGit(t, workA, "commit", "-m", "ci: auto-fix mod-a")
	pushedSHA := runGit(t, workA, "rev-parse", "HEAD")

	runGit(t, workA, "push", "origin", "ci/auto-fix")

	// Verify real Origin received ci/auto-fix.
	originRefSHA := runGit(t, c.bareDir, "rev-parse", "refs/heads/ci/auto-fix")
	if originRefSHA != pushedSHA {
		t.Fatalf("Origin ci/auto-fix SHA = %s, want %s", originRefSHA, pushedSHA)
	}

	// Machine B (1): immediately read via Materialize (< 2s strong RYOW).
	matStart := time.Now()
	workBMat := filepath.Join(t.TempDir(), "machine-b-materialize")
	matRes, err := l1B.Materialize(context.Background(), l1.MaterializeRequest{
		Repo:     testRepoName,
		Ref:      "ci/auto-fix",
		Paths:    []string{"mod-a"},
		DestDir:  workBMat,
		ReadOnly: true,
	})
	matElapsed := time.Since(matStart)
	if err != nil {
		t.Fatalf("Machine B Materialize(ci/auto-fix) failed: %v", err)
	}
	if matRes.CommitSHA != pushedSHA {
		t.Fatalf("Machine B Materialize CommitSHA = %s, want %s", matRes.CommitSHA, pushedSHA)
	}
	if matElapsed >= 2*time.Second {
		t.Fatalf("Machine B Materialize RYOW latency too high: %v (want < 2s)", matElapsed)
	}
	gotMatApp, err := os.ReadFile(filepath.Join(workBMat, "mod-a/app.go"))
	if err != nil {
		t.Fatalf("read Machine B materialized mod-a/app.go: %v", err)
	}
	if string(gotMatApp) != updatedApp {
		t.Fatalf("Machine B materialized content mismatch: got %q, want %q", string(gotMatApp), updatedApp)
	}

	// Machine B (2): immediately read via standard `git fetch` through l1B (< 2s strong RYOW).
	workBFetch := filepath.Join(t.TempDir(), "machine-b-fetch")
	runGit(t, "", "init", "-b", "main", workBFetch)
	runGit(t, workBFetch, "remote", "add", "origin", originRepoURL)
	runGit(t, workBFetch, "config", insteadOfKeyB, originPrefix)

	fetchStart := time.Now()
	runGit(t, workBFetch, "fetch", "--filter=blob:none", "origin", "ci/auto-fix")
	fetchElapsed := time.Since(fetchStart)
	if fetchElapsed >= 2*time.Second {
		t.Fatalf("Machine B git fetch RYOW latency too high: %v (want < 2s)", fetchElapsed)
	}
	fetchedSHA := runGit(t, workBFetch, "rev-parse", "FETCH_HEAD")
	if fetchedSHA != pushedSHA {
		t.Fatalf("Machine B FETCH_HEAD = %s, want %s", fetchedSHA, pushedSHA)
	}
	gotFetchApp := runGit(t, workBFetch, "show", pushedSHA+":mod-a/app.go")
	if strings.TrimSpace(gotFetchApp) != strings.TrimSpace(updatedApp) {
		t.Fatalf("Machine B git show content mismatch: got %q, want %q", gotFetchApp, updatedApp)
	}

	t.Logf("E2E-03 passed: pushed %s; Machine B RYOW materialize=%v, git fetch=%v", pushedSHA[:8], matElapsed, fetchElapsed)
}

// E2E-04: RW isolation — P0 git push and refs queries succeed with low latency under 30x P2 storm.
func TestE2E04_RWIsolationP0UnderP2Storm(t *testing.T) {
	c := setupCluster(t, clusterOptions{
		qosCfg: qos.Config{
			TotalBytesPerSec: 10 * 1024 * 1024, // 10 MB/s total
			P0Share:          0.25,
			P1Share:          0.55,
			P2Share:          0.20,
			MaxConcurrency:   10, // force P2 shedding under 30 concurrent bulk requests
			TickInterval:     10 * time.Millisecond,
			MinRetryAfter:    100 * time.Millisecond,
			MaxRetryAfter:    500 * time.Millisecond,
		},
	})
	l1RW := c.startL1("node-rw", "az-1", c.edgeSrv.URL, 0)

	// Prepare a valid RW clone before starting the P2 storm.
	originRepoURL := c.originSrv.URL + "/" + testRepoName + ".git"
	insteadOfKey := fmt.Sprintf("url.%s/.insteadOf", l1RW.URL())
	originPrefix := c.originSrv.URL + "/"
	rwWork := filepath.Join(t.TempDir(), "rw-work")
	runGit(t, "", "-c", insteadOfKey+"="+originPrefix,
		"clone", "--filter=blob:none", "--sparse", originRepoURL, rwWork)
	runGit(t, rwWork, "config", "user.name", "RW User")
	runGit(t, rwWork, "config", "user.email", "rw@smartgit.local")
	runGit(t, rwWork, "config", insteadOfKey, originPrefix)
	runGit(t, rwWork, "sparse-checkout", "set", "mod-a")
	runGit(t, rwWork, "checkout", "-b", "ci/p0-under-storm")
	writeFile(t, filepath.Join(rwWork, "mod-a/app.go"), []byte("package moda\nconst P0 = true\n"), 0o644)
	runGit(t, rwWork, "add", "mod-a/app.go")
	runGit(t, rwWork, "commit", "-m", "ci: p0 push during p2 storm")
	p0SHA := runGit(t, rwWork, "rev-parse", "HEAD")

	// Pre-build the heavy profile once so the storm measures QoS bandwidth + shedding cleanly.
	heavyPaths := []string{"heavy"}
	heavyHash := sparse.ProfileHash(heavyPaths)
	heavyURL := fmt.Sprintf("%s/v1/repos/%s/profiles/%s/%s?paths=heavy",
		c.edgeSrv.URL, testRepoName, c.initialSHA, heavyHash)
	warmResp, err := http.Get(heavyURL)
	if err != nil {
		t.Fatalf("warm heavy profile: %v", err)
	}
	_, _ = io.Copy(io.Discard, warmResp.Body)
	_ = warmResp.Body.Close()

	// Fire 30 concurrent P2 bulk profile requests to saturate P2.
	stormClient := &http.Client{
		Timeout:   30 * time.Second,
		Transport: &http.Transport{DisableCompression: true, MaxIdleConnsPerHost: 64},
	}
	var p2OK, p2Shed, p2Err atomic.Int64
	var p2WG sync.WaitGroup
	stormStarted := make(chan struct{})
	var startedOnce sync.Once
	for i := 0; i < 30; i++ {
		p2WG.Add(1)
		go func() {
			defer p2WG.Done()
			startedOnce.Do(func() { close(stormStarted) })
			req, rerr := http.NewRequest(http.MethodGet, heavyURL, nil)
			if rerr != nil {
				p2Err.Add(1)
				return
			}
			req.Header.Set("Accept-Encoding", "identity")
			resp, derr := stormClient.Do(req)
			if derr != nil {
				p2Err.Add(1)
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode == http.StatusServiceUnavailable {
				if resp.Header.Get("Retry-After") == "" {
					p2Err.Add(1)
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				p2Shed.Add(1)
				return
			}
			if resp.StatusCode != http.StatusOK {
				p2Err.Add(1)
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			p2OK.Add(1)
		}()
	}

	<-stormStarted
	time.Sleep(30 * time.Millisecond)

	// Concurrently issue P0 ref queries and a real P0 git push.
	p0Client := &http.Client{
		Timeout:   3 * time.Second,
		Transport: &http.Transport{DisableCompression: true},
	}
	refURL := fmt.Sprintf("%s/v1/repos/%s/refs/main", c.edgeSrv.URL, testRepoName)
	var maxRefLatency time.Duration
	for i := 0; i < 10; i++ {
		start := time.Now()
		resp, rerr := p0Client.Get(refURL)
		lat := time.Since(start)
		if rerr != nil {
			t.Fatalf("P0 ref query %d failed under storm: %v", i, rerr)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("P0 ref query %d returned HTTP %d: %s", i, resp.StatusCode, string(body))
		}
		if lat > maxRefLatency {
			maxRefLatency = lat
		}
	}

	pushCtx, pushCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer pushCancel()
	pushStart := time.Now()
	pushCmd := exec.CommandContext(pushCtx, "git", "push", "origin", "ci/p0-under-storm")
	pushCmd.Dir = rwWork
	pushOut, pushErr := pushCmd.CombinedOutput()
	pushLatency := time.Since(pushStart)
	if pushErr != nil {
		t.Fatalf("P0 git push failed under P2 storm: %v\n%s", pushErr, string(pushOut))
	}

	p2WG.Wait()

	if originGot := runGit(t, c.bareDir, "rev-parse", "refs/heads/ci/p0-under-storm"); originGot != p0SHA {
		t.Fatalf("Origin ci/p0-under-storm = %s, want %s", originGot, p0SHA)
	}
	if maxRefLatency > 1*time.Second {
		t.Fatalf("P0 max ref latency too high under storm: %v", maxRefLatency)
	}
	if p2Shed.Load() == 0 {
		t.Logf("warning: expected P2 shedding under concurrency=30/limit=10 (ok=%d shed=%d err=%d)",
			p2OK.Load(), p2Shed.Load(), p2Err.Load())
	}
	qosStats := c.edge.QoS().Stats()
	t.Logf("E2E-04 passed: P0 maxRefLat=%v pushLat=%v | P2 ok=%d shed=%d err=%d | QoS P0_rej=%d P2_rej=%d",
		maxRefLatency, pushLatency, p2OK.Load(), p2Shed.Load(), p2Err.Load(),
		qosStats.Rejected[qos.LaneP0], qosStats.Rejected[qos.LaneP2])
	if qosStats.Rejected[qos.LaneP0] != 0 {
		t.Fatalf("P0 must never be rejected, got %d rejections", qosStats.Rejected[qos.LaneP0])
	}
}

// E2E-05: No gzip double compression & HTTP Range resume after mid-transfer drop at 50%.
func TestE2E05_NoGzipDoubleCompressionAndRangeResume(t *testing.T) {
	c := setupCluster(t, clusterOptions{})
	ctx := context.Background()

	client := &http.Client{
		Transport: &http.Transport{DisableCompression: true},
	}

	assertNoGzip := func(label string, resp *http.Response) {
		t.Helper()
		enc := strings.ToLower(resp.Header.Get("Content-Encoding"))
		if strings.Contains(enc, "gzip") || strings.Contains(enc, "deflate") {
			t.Fatalf("%s returned forbidden Content-Encoding=%q", label, resp.Header.Get("Content-Encoding"))
		}
	}

	// Part A: Verify Accept-Encoding: gzip never produces gzip/deflate Content-Encoding.
	manifest, err := c.syncMgr.TreeManifest(ctx, testRepoName, c.initialSHA, []string{"mod-a"})
	if err != nil {
		t.Fatalf("TreeManifest: %v", err)
	}
	shas := []string{manifest.Entries[0].BlobSHA, manifest.Entries[1].BlobSHA}
	batchBody, _ := json.Marshal(map[string][]string{"shas": shas})
	req, _ := http.NewRequest(http.MethodPost, fmt.Sprintf("%s/v1/repos/%s/blobs/batch", c.edgeSrv.URL, testRepoName), bytes.NewReader(batchBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept-Encoding", "gzip")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("blobs/batch: %v", err)
	}
	assertNoGzip("POST /blobs/batch", resp)
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("blobs/batch HTTP %d", resp.StatusCode)
	}

	heavyPaths := []string{"heavy"}
	heavyHash := sparse.ProfileHash(heavyPaths)
	profileURL := fmt.Sprintf("%s/v1/repos/%s/profiles/%s/%s?paths=heavy",
		c.edgeSrv.URL, testRepoName, c.initialSHA, heavyHash)
	req, _ = http.NewRequest(http.MethodGet, profileURL, nil)
	req.Header.Set("Accept-Encoding", "gzip")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("GET profile: %v", err)
	}
	assertNoGzip("GET /profiles", resp)
	refProfileBytes, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read reference profile: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET profile HTTP %d", resp.StatusCode)
	}
	wantSHA256 := sha256Hex(refProfileBytes)

	req, _ = http.NewRequest(http.MethodGet, fmt.Sprintf("%s/%s.git/info/refs?service=git-upload-pack", c.edgeSrv.URL, testRepoName), nil)
	req.Header.Set("Accept-Encoding", "gzip")
	req.Header.Set("Git-Protocol", "version=2")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("GET info/refs: %v", err)
	}
	assertNoGzip("GET /info/refs", resp)
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET info/refs HTTP %d", resp.StatusCode)
	}

	var v2Buf bytes.Buffer
	_ = gitproto.WritePktLine(&v2Buf, []byte("command=ls-refs\n"))
	_ = gitproto.WriteDelim(&v2Buf)
	_ = gitproto.WritePktLine(&v2Buf, []byte("peel\n"))
	_ = gitproto.WritePktLine(&v2Buf, []byte("ref-prefix refs/heads/\n"))
	_ = gitproto.WriteFlush(&v2Buf)
	req, _ = http.NewRequest(http.MethodPost, fmt.Sprintf("%s/%s.git/git-upload-pack", c.edgeSrv.URL, testRepoName), bytes.NewReader(v2Buf.Bytes()))
	req.Header.Set("Content-Type", "application/x-git-upload-pack-request")
	req.Header.Set("Accept-Encoding", "gzip")
	req.Header.Set("Git-Protocol", "version=2")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("POST git-upload-pack: %v", err)
	}
	assertNoGzip("POST /git-upload-pack", resp)
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST git-upload-pack HTTP %d", resp.StatusCode)
	}

	// Part B: Simulate mid-transfer drop at 50% on a Range-capable proxy wrapping L2 Edge.
	halfSize := int64(len(refProfileBytes) / 2)
	var reqCount atomic.Int32
	var secondRangeHeader atomic.Value
	var secondStatus atomic.Int32
	var secondBytesServed atomic.Int64

	dropProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		isProfile := strings.Contains(r.URL.Path, "/profiles/")
		if !isProfile {
			// Forward non-profile requests (e.g. L1 SSE /v1/events/refs) transparently.
			fwdReq, _ := http.NewRequestWithContext(r.Context(), r.Method, c.edgeSrv.URL+r.URL.RequestURI(), nil)
			fwdResp, ferr := client.Do(fwdReq)
			if ferr != nil {
				http.Error(w, ferr.Error(), http.StatusBadGateway)
				return
			}
			defer fwdResp.Body.Close()
			for k, vv := range fwdResp.Header {
				for _, v := range vv {
					w.Header().Add(k, v)
				}
			}
			w.WriteHeader(fwdResp.StatusCode)
			_, _ = io.Copy(w, fwdResp.Body)
			return
		}

		n := reqCount.Add(1)
		rangeHdr := r.Header.Get("Range")
		if n == 1 && rangeHdr == "" {
			hj, ok := w.(http.Hijacker)
			if !ok {
				http.Error(w, "hijack unsupported", http.StatusInternalServerError)
				return
			}
			conn, rw, herr := hj.Hijack()
			if herr != nil {
				return
			}
			_, _ = fmt.Fprintf(rw,
				"HTTP/1.1 200 OK\r\nContent-Type: application/zstd\r\nAccept-Ranges: bytes\r\nContent-Length: %d\r\nConnection: close\r\n\r\n",
				len(refProfileBytes))
			_, _ = rw.Write(refProfileBytes[:halfSize])
			_ = rw.Flush()
			_ = conn.Close()
			return
		}

		// Second request: forward Range to real L2 Edge and record status/bytes.
		secondRangeHeader.Store(rangeHdr)
		fwdReq, _ := http.NewRequestWithContext(r.Context(), r.Method, c.edgeSrv.URL+r.URL.RequestURI(), nil)
		if rangeHdr != "" {
			fwdReq.Header.Set("Range", rangeHdr)
		}
		fwdReq.Header.Set("Accept-Encoding", "identity")
		fwdResp, ferr := client.Do(fwdReq)
		if ferr != nil {
			http.Error(w, ferr.Error(), http.StatusBadGateway)
			return
		}
		defer fwdResp.Body.Close()
		secondStatus.Store(int32(fwdResp.StatusCode))
		for k, vv := range fwdResp.Header {
			for _, v := range vv {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(fwdResp.StatusCode)
		written, _ := io.Copy(w, fwdResp.Body)
		secondBytesServed.Store(written)
	}))

	l1Resume := c.startL1("node-resume", "az-1", dropProxy.URL, 0)
	t.Cleanup(func() {
		_ = l1Resume.Close()
		dropProxy.Close()
	})
	destProfile := filepath.Join(t.TempDir(), "heavy.sgsa")

	// First attempt drops at 50%.
	dl1, _, err1 := l1Resume.DownloadProfileWithResume(ctx, testRepoName, c.initialSHA, heavyHash, heavyPaths, destProfile)
	if err1 == nil {
		t.Fatalf("expected first DownloadProfileWithResume to fail on simulated drop")
	}
	if dl1 != halfSize {
		t.Fatalf("first download bytes = %d, want %d", dl1, halfSize)
	}

	// Second attempt resumes from offset 50%.
	dl2, resumed, err2 := l1Resume.DownloadProfileWithResume(ctx, testRepoName, c.initialSHA, heavyHash, heavyPaths, destProfile)
	if err2 != nil {
		t.Fatalf("second DownloadProfileWithResume failed: %v", err2)
	}
	wantRange := "bytes=" + strconv.FormatInt(halfSize, 10) + "-"
	gotRange, _ := secondRangeHeader.Load().(string)
	if gotRange != wantRange {
		t.Fatalf("second request Range header = %q, want %q", gotRange, wantRange)
	}
	if secondStatus.Load() != http.StatusPartialContent {
		t.Fatalf("second request status = %d, want 206 Partial Content", secondStatus.Load())
	}
	wantRemaining := int64(len(refProfileBytes)) - halfSize
	if dl2 != wantRemaining || resumed != halfSize || secondBytesServed.Load() != wantRemaining {
		t.Fatalf("resume byte mismatch: dl2=%d resumed=%d served=%d wantRemaining=%d",
			dl2, resumed, secondBytesServed.Load(), wantRemaining)
	}

	gotBytes, err := os.ReadFile(destProfile)
	if err != nil {
		t.Fatalf("read resumed profile: %v", err)
	}
	if gotSHA := sha256Hex(gotBytes); gotSHA != wantSHA256 {
		t.Fatalf("resumed profile SHA-256 = %s, want %s", gotSHA, wantSHA256)
	}
	t.Logf("E2E-05 passed: no gzip double-compression; resumed from %d/%d bytes (remaining=%d), SHA-256=%s",
		halfSize, len(refProfileBytes), wantRemaining, wantSHA256[:16])
}

// E2E-06: 20 concurrent materialize + verify jobs under aggressive low-watermark LRU GC.
func TestE2E06_ConcurrentGCLockedByLeases(t *testing.T) {
	c := setupCluster(t, clusterOptions{})
	l1A := c.startL1("node-gc", "az-1", c.edgeSrv.URL, 1024)

	gcStop := make(chan struct{})
	var gcRuns atomic.Int64
	var gcEvicted atomic.Int64
	var gcWG sync.WaitGroup
	gcWG.Add(1)
	go func() {
		defer gcWG.Done()
		ticker := time.NewTicker(3 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-gcStop:
				return
			case <-ticker.C:
				stats, err := l1A.GC(1024) // ultra-low watermark forcing aggressive eviction
				if err == nil {
					gcRuns.Add(1)
					gcEvicted.Add(int64(stats.EvictedCount))
				}
			}
		}
	}()

	pathSets := [][]string{
		{"mod-a", "common"},
		{"mod-b", "common"},
		{"mod-c", "common"},
		{"mod-a", "mod-b"},
	}

	expectedForPaths := func(paths []string) map[string][]byte {
		norm := sparse.NormalizePaths(paths)
		out := make(map[string][]byte)
		for rel, data := range c.expected {
			if sparse.MatchPath(rel, norm) {
				out[rel] = data
			}
		}
		return out
	}

	const numJobs = 20
	errCh := make(chan error, numJobs)
	var wg sync.WaitGroup
	for i := 0; i < numJobs; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			paths := pathSets[idx%len(pathSets)]
			dest := filepath.Join(t.TempDir(), fmt.Sprintf("job-%02d", idx))
			_, err := l1A.Materialize(context.Background(), l1.MaterializeRequest{
				Repo:     testRepoName,
				Ref:      c.initialSHA,
				Paths:    paths,
				DestDir:  dest,
				ReadOnly: true,
			})
			if err != nil {
				errCh <- fmt.Errorf("job %d Materialize: %w", idx, err)
				return
			}
			wantMap := expectedForPaths(paths)
			for rel, want := range wantMap {
				got, rerr := os.ReadFile(filepath.Join(dest, filepath.FromSlash(rel)))
				if rerr != nil {
					errCh <- fmt.Errorf("job %d read %s: %w", idx, rel, rerr)
					return
				}
				if sha256Hex(got) != sha256Hex(want) {
					errCh <- fmt.Errorf("job %d SHA-256 mismatch for %s", idx, rel)
					return
				}
			}
		}(i)
	}

	wg.Wait()
	close(gcStop)
	gcWG.Wait()
	close(errCh)

	var errs []error
	for e := range errCh {
		errs = append(errs, e)
	}
	if len(errs) > 0 {
		t.Fatalf("E2E-06 saw %d errors under concurrent GC; first: %v", len(errs), errs[0])
	}
	if gcRuns.Load() == 0 {
		t.Fatalf("expected GC goroutine to execute at least once")
	}

	// After all leases are released, GC should be able to reclaim down cleanly.
	afterStats, err := l1A.GC(1024)
	if err != nil {
		t.Fatalf("final GC failed: %v", err)
	}
	t.Logf("E2E-06 passed: %d/%d jobs succeeded with 0 errors; gcRuns=%d evictedDuringJobs=%d finalEvicted=%d finalRemaining=%d",
		numJobs, numJobs, gcRuns.Load(), gcEvicted.Load(), afterStats.EvictedCount, afterStats.RemainingCount)
}
