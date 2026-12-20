package l2sync

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sun/smartgit/internal/cas"
	"github.com/sun/smartgit/internal/metrics"
	"github.com/sun/smartgit/internal/sparse"
)

func runCmd(t *testing.T, dir string, name string, args ...string) string {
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

func setupOriginBareRepo(t *testing.T) (bareDir string, workDir string, commit1 string) {
	t.Helper()
	tmp := t.TempDir()
	bareDir = filepath.Join(tmp, "demo.git")
	workDir = filepath.Join(tmp, "work")

	runCmd(t, "", "git", "init", "--bare", "-b", "main", bareDir)
	runCmd(t, bareDir, "git", "config", "http.receivepack", "true")
	runCmd(t, bareDir, "git", "config", "uploadpack.allowFilter", "true")
	runCmd(t, bareDir, "git", "config", "uploadpack.allowAnySHA1InWant", "true")

	runCmd(t, "", "git", "clone", bareDir, workDir)
	runCmd(t, workDir, "git", "checkout", "-b", "main")
	runCmd(t, workDir, "git", "config", "user.name", "Test User")
	runCmd(t, workDir, "git", "config", "user.email", "test@example.com")

	writeFile(t, filepath.Join(workDir, "Makefile"), []byte("all:\n\techo ok\n"), 0o644)
	writeFile(t, filepath.Join(workDir, "services/pay/main.go"), []byte("package pay\nfunc Pay() string { return \"v1\" }\n"), 0o644)
	writeFile(t, filepath.Join(workDir, "services/pay/run.sh"), []byte("#!/bin/sh\necho pay\n"), 0o755)
	writeFile(t, filepath.Join(workDir, "services/pay/empty.txt"), nil, 0o644)
	writeFile(t, filepath.Join(workDir, "services/payment-v2/main.go"), []byte("package payv2\n"), 0o644)
	writeFile(t, filepath.Join(workDir, "libs/common/util.go"), []byte("package common\n"), 0o644)
	writeFile(t, filepath.Join(workDir, "docs/hello world.txt"), []byte("spaces in path\n"), 0o644)

	runCmd(t, workDir, "git", "add", "-A")
	runCmd(t, workDir, "git", "commit", "-m", "initial commit")
	runCmd(t, workDir, "git", "push", "-u", "origin", "main")
	commit1 = runCmd(t, workDir, "git", "rev-parse", "HEAD")
	return bareDir, workDir, commit1
}

func writeFile(t *testing.T, path string, data []byte, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

func startGitHTTPBackend(t *testing.T, projectRoot string) *httptest.Server {
	t.Helper()
	backend := "/usr/lib/git-core/git-http-backend"
	if _, err := os.Stat(backend); err != nil {
		t.Skipf("git-http-backend not available at %s: %v", backend, err)
	}
	handler := &cgi.Handler{
		Path: backend,
		Env: []string{
			"GIT_PROJECT_ROOT=" + projectRoot,
			"GIT_HTTP_EXPORT_ALL=1",
		},
	}
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv
}

func TestRegisterSyncResolveAndCallbacks(t *testing.T) {
	bareDir, workDir, commit1 := setupOriginBareRepo(t)
	reg := metrics.NewRegistry()
	mgr, err := NewManager(Config{
		DataDir:     t.TempDir(),
		RefCacheTTL: 2 * time.Second,
		Metrics:     reg,
	})
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var events []RefEvent
	mgr.OnRefUpdate(func(ev RefEvent) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	})

	if err := mgr.RegisterRepo("demo", bareDir); err != nil {
		t.Fatal(err)
	}
	if !mgr.HasRepo("demo") {
		t.Fatal("expected demo repo to be registered")
	}

	mirrorDir, err := mgr.MirrorDir("demo")
	if err != nil {
		t.Fatal(err)
	}
	// Verify required read-only promisor git configs on bare mirror.
	for _, tc := range [][2]string{
		{"uploadpack.allowFilter", "true"},
		{"uploadpack.allowAnySHA1InWant", "true"},
		{"uploadpack.allowReachableSHA1InWant", "true"},
		{"http.receivepack", "false"},
	} {
		got := runCmd(t, mirrorDir, "git", "config", "--get", tc[0])
		if got != tc[1] {
			t.Fatalf("config %s = %q, want %q", tc[0], got, tc[1])
		}
	}

	ctx := context.Background()
	sha, err := mgr.ResolveRef(ctx, "demo", "main")
	if err != nil {
		t.Fatal(err)
	}
	if sha != commit1 {
		t.Fatalf("ResolveRef(main) = %s, want %s", sha, commit1)
	}
	// Direct SHA passthrough.
	if got, err := mgr.ResolveRef(ctx, "demo", strings.ToUpper(commit1)); err != nil || got != commit1 {
		t.Fatalf("ResolveRef(SHA) = (%s, %v), want (%s, nil)", got, err, commit1)
	}

	// Push commit2 to origin and trigger concurrent SyncRepo calls.
	writeFile(t, filepath.Join(workDir, "services/pay/main.go"), []byte("package pay\nfunc Pay() string { return \"v2\" }\n"), 0o644)
	runCmd(t, workDir, "git", "add", "-A")
	runCmd(t, workDir, "git", "commit", "-m", "second commit")
	runCmd(t, workDir, "git", "push", "origin", "main")
	commit2 := runCmd(t, workDir, "git", "rev-parse", "HEAD")

	// Before sync, ref cache still holds commit1.
	if got, err := mgr.ResolveRef(ctx, "demo", "main"); err != nil || got != commit1 {
		t.Fatalf("expected cached ref %s before sync, got (%s, %v)", commit1, got, err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- mgr.SyncRepo(ctx, "demo")
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		if e != nil {
			t.Fatalf("concurrent SyncRepo error: %v", e)
		}
	}

	// After sync, ref cache is invalidated and returns commit2 immediately.
	if got, err := mgr.ResolveRef(ctx, "demo", "main"); err != nil || got != commit2 {
		t.Fatalf("ResolveRef(main) after sync = (%s, %v), want %s", got, err, commit2)
	}

	mu.Lock()
	foundMain := false
	for _, ev := range events {
		if ev.Repo == "demo" && ev.Ref == "refs/heads/main" && ev.SHA == commit2 {
			foundMain = true
		}
	}
	mu.Unlock()
	if !foundMain {
		t.Fatalf("expected OnRefUpdate event for refs/heads/main -> %s, got %+v", commit2, events)
	}
	if reg.OriginBytes() <= 0 {
		t.Fatalf("expected positive origin bytes metric, got %d", reg.OriginBytes())
	}
}

func TestTreeManifestBlobsCASAndProfileArchive(t *testing.T) {
	bareDir, _, commit1 := setupOriginBareRepo(t)
	mgr, err := NewManager(Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.RegisterRepo("demo", bareDir); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	paths := []string{"services/pay", "Makefile", "docs"}
	manifest, err := mgr.TreeManifest(ctx, "demo", commit1, paths)
	if err != nil {
		t.Fatal(err)
	}
	if manifest.ProfileHash != sparse.ProfileHash(paths) {
		t.Fatalf("profile hash mismatch: %s vs %s", manifest.ProfileHash, sparse.ProfileHash(paths))
	}

	gotPaths := make(map[string]sparse.TreeEntry)
	for _, e := range manifest.Entries {
		gotPaths[e.Path] = e
	}
	for _, want := range []string{"Makefile", "services/pay/main.go", "services/pay/run.sh", "services/pay/empty.txt", "docs/hello world.txt"} {
		if _, ok := gotPaths[want]; !ok {
			t.Fatalf("missing expected entry %q in manifest: %+v", want, manifest.Entries)
		}
	}
	for _, forbidden := range []string{"services/payment-v2/main.go", "libs/common/util.go"} {
		if _, ok := gotPaths[forbidden]; ok {
			t.Fatalf("unexpected entry %q matched cone filter", forbidden)
		}
	}

	// EnsureBlobsInCAS hydrates all matched blobs (including empty 0-byte blob).
	store, err := cas.NewStore(filepath.Join(t.TempDir(), "cas"))
	if err != nil {
		t.Fatal(err)
	}
	var shas []string
	for _, e := range manifest.Entries {
		shas = append(shas, e.BlobSHA)
	}
	if err := mgr.EnsureBlobsInCAS(ctx, "demo", store, shas); err != nil {
		t.Fatal(err)
	}
	for _, sha := range shas {
		if !store.Has(sha) {
			t.Fatalf("CAS missing hydrated blob %s", sha)
		}
	}

	// Missing SHA returns cas.ErrNotFound.
	if _, err := mgr.ReadBlobs(ctx, "demo", []string{strings.Repeat("0", 40)}); !errors.Is(err, cas.ErrNotFound) {
		t.Fatalf("expected cas.ErrNotFound for missing blob, got %v", err)
	}

	// BuildProfileArchive packs valid zstd Sparse Profile Archive preserving mode 0755 & spaces.
	var archiveBuf bytes.Buffer
	if err := mgr.BuildProfileArchive(ctx, "demo", commit1, paths, &archiveBuf); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(t.TempDir(), "unpack")
	files, err := sparse.UnpackArchive(&archiveBuf, dest)
	if err != nil {
		t.Fatalf("UnpackArchive failed: %v", err)
	}
	if len(files) != len(manifest.Entries) {
		t.Fatalf("unpacked %d files, want %d", len(files), len(manifest.Entries))
	}
	info, err := os.Stat(filepath.Join(dest, "services/pay/run.sh"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o755 {
		t.Fatalf("run.sh mode = %o, want 0755", info.Mode().Perm())
	}
	docBytes, err := os.ReadFile(filepath.Join(dest, "docs/hello world.txt"))
	if err != nil || string(docBytes) != "spaces in path\n" {
		t.Fatalf("unexpected docs/hello world.txt: %q err=%v", docBytes, err)
	}
}

func TestWriteThroughPushRYOW(t *testing.T) {
	bareDir, workDir, _ := setupOriginBareRepo(t)
	projectRoot := filepath.Dir(bareDir)
	originSrv := startGitHTTPBackend(t, projectRoot)
	originURL := originSrv.URL + "/demo.git"

	mgr, err := NewManager(Config{
		DataDir:     t.TempDir(),
		RefCacheTTL: 30 * time.Second, // long TTL proves active invalidation on write-through
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.RegisterRepo("demo", originURL); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	// Prime ref cache.
	_, err = mgr.ResolveRef(ctx, "demo", "main")
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var gotEvents []RefEvent
	mgr.OnRefUpdate(func(ev RefEvent) {
		mu.Lock()
		gotEvents = append(gotEvents, ev)
		mu.Unlock()
	})

	// Expose a minimal proxy to invoke WriteThroughPush from real `git push`.
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/info/refs"):
			st, ct, body, err := mgr.ForwardInfoRefs(r.Context(), "demo", r.URL.Query().Get("service"), r.Header.Get("Git-Protocol"))
			if err != nil {
				http.Error(w, err.Error(), 502)
				return
			}
			w.Header().Set("Content-Type", ct)
			w.WriteHeader(st)
			_, _ = w.Write(body)
		case strings.HasSuffix(r.URL.Path, "/git-receive-pack"):
			st, ct, body, err := mgr.WriteThroughPush(r.Context(), "demo", r.Body, r.Header.Get("Content-Type"), r.URL.RawQuery, r.Header)
			if err != nil {
				http.Error(w, err.Error(), 502)
				return
			}
			w.Header().Set("Content-Type", ct)
			w.WriteHeader(st)
			_, _ = w.Write(body)
		default:
			http.NotFound(w, r)
		}
	}))
	defer proxy.Close()

	// Create a new commit and push via WriteThroughPush proxy.
	writeFile(t, filepath.Join(workDir, "services/pay/ryow.txt"), []byte("ryow-ok\n"), 0o644)
	runCmd(t, workDir, "git", "add", "-A")
	runCmd(t, workDir, "git", "commit", "-m", "ryow commit")
	pushedSHA := runCmd(t, workDir, "git", "rev-parse", "HEAD")
	runCmd(t, workDir, "git", "push", proxy.URL+"/demo.git", "main:refs/heads/main")

	// Immediately readable despite 30s ref cache TTL!
	gotSHA, err := mgr.ResolveRef(ctx, "demo", "main")
	if err != nil {
		t.Fatal(err)
	}
	if gotSHA != pushedSHA {
		t.Fatalf("RYOW failed: ResolveRef(main) = %s, want %s", gotSHA, pushedSHA)
	}

	mu.Lock()
	defer mu.Unlock()
	matched := false
	for _, ev := range gotEvents {
		if ev.Ref == "refs/heads/main" && ev.SHA == pushedSHA {
			matched = true
		}
	}
	if !matched {
		t.Fatalf("expected ref update event for %s, got %+v", pushedSHA, gotEvents)
	}
}
