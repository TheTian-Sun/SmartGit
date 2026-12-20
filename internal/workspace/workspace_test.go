package workspace

import (
	"bytes"
	"context"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/sun/smartgit/internal/cas"
	"github.com/sun/smartgit/internal/sparse"
)

type testRepo struct {
	originRoot string
	bareDir    string
	commitSHA  string
	files      map[string][]byte
	execFiles  map[string]bool
	server     *httptest.Server
	uploadHits atomic.Int64
}

func setupTestGitServer(t *testing.T) *testRepo {
	t.Helper()

	originRoot := t.TempDir()
	bareDir := filepath.Join(originRoot, "demo.git")
	workDir := filepath.Join(t.TempDir(), "work")

	mustRunGit := func(dir string, args ...string) string {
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

	mustRunGit(originRoot, "init", "--bare", bareDir)
	mustRunGit(bareDir, "config", "http.receivepack", "true")
	mustRunGit(bareDir, "config", "http.uploadpack", "true")
	mustRunGit(bareDir, "config", "uploadpack.allowAnySHA1InWant", "true")
	mustRunGit(bareDir, "config", "uploadpack.allowReachableSHA1InWant", "true")
	mustRunGit(bareDir, "config", "uploadpack.allowFilter", "true")
	mustRunGit(bareDir, "config", "uploadpack.allowTipSHA1InWant", "true")

	if err := os.MkdirAll(workDir, 0o755); err != nil {
		t.Fatal(err)
	}
	mustRunGit(workDir, "init", "-b", "main")

	files := map[string][]byte{
		"services/pay/app.go":           []byte("package pay\n\nfunc Charge() int { return 42 }\n"),
		"services/pay/run.sh":           []byte("#!/bin/sh\necho ok\n"),
		"services/payment-v2/ignore.go": []byte("package paymentv2\n\n// should not be materialized\n"),
		"mod-b/readme.txt":              []byte("hello from mod-b outside sparse checkout\n"),
		"Makefile":                      []byte("all:\n\t@echo build\n"),
	}
	execFiles := map[string]bool{
		"services/pay/run.sh": true,
	}

	for rel, content := range files {
		full := filepath.Join(workDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		perm := os.FileMode(0o644)
		if execFiles[rel] {
			perm = 0o755
		}
		if err := os.WriteFile(full, content, perm); err != nil {
			t.Fatal(err)
		}
	}

	mustRunGit(workDir, "add", ".")
	mustRunGit(workDir, "commit", "-m", "initial commit")
	commitSHA := mustRunGit(workDir, "rev-parse", "HEAD")
	mustRunGit(workDir, "remote", "add", "origin", bareDir)
	mustRunGit(workDir, "push", "origin", "main")

	gitExecPath := mustRunGit(workDir, "--exec-path")
	httpBackend := filepath.Join(gitExecPath, "git-http-backend")
	if _, err := os.Stat(httpBackend); err != nil {
		t.Fatalf("git-http-backend not found at %s: %v", httpBackend, err)
	}

	tr := &testRepo{
		originRoot: originRoot,
		bareDir:    bareDir,
		commitSHA:  commitSHA,
		files:      files,
		execFiles:  execFiles,
	}

	cgiHandler := &cgi.Handler{
		Path: httpBackend,
		Env: []string{
			"GIT_PROJECT_ROOT=" + originRoot,
			"GIT_HTTP_EXPORT_ALL=1",
		},
	}

	tr.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/git-upload-pack") {
			tr.uploadHits.Add(1)
		}
		cgiHandler.ServeHTTP(w, r)
	}))
	t.Cleanup(tr.server.Close)
	return tr
}

func runGitCmd(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("git %v in %s failed: %v\nstdout: %s\nstderr: %s", args, dir, err, stdout.String(), stderr.String())
	}
	return strings.TrimSpace(stdout.String())
}

func TestMaterializeReadOnlyGitIntegrationAndPromisorCheckout(t *testing.T) {
	repo := setupTestGitServer(t)

	store, err := cas.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	paths := []string{"services/pay", "Makefile"}
	var allEntries []sparse.TreeEntry
	for rel, content := range repo.files {
		sha, err := store.Put(content)
		if err != nil {
			t.Fatal(err)
		}
		mode := "100644"
		if repo.execFiles[rel] {
			mode = "100755"
		}
		allEntries = append(allEntries, sparse.TreeEntry{
			Path:    rel,
			Mode:    mode,
			BlobSHA: sha,
			Size:    int64(len(content)),
		})
	}
	sparseEntries := sparse.MatchPaths(allEntries, paths)
	if len(sparseEntries) != 3 {
		t.Fatalf("expected 3 sparse entries, got %d: %+v", len(sparseEntries), sparseEntries)
	}

	destDir := filepath.Join(t.TempDir(), "ws")
	res, err := Materialize(context.Background(), MaterializeParams{
		DestDir:    destDir,
		Repo:       "demo",
		CommitSHA:  repo.commitSHA,
		Paths:      paths,
		Entries:    sparseEntries,
		CAS:        store,
		L1ProxyURL: repo.server.URL,
		ReadOnly:   true,
	})
	if err != nil {
		t.Fatalf("Materialize failed: %v", err)
	}
	if !res.GitInitialized {
		t.Fatal("expected GitInitialized=true")
	}
	if res.FilesWritten != 3 {
		t.Fatalf("expected 3 files written, got %d", res.FilesWritten)
	}

	// Verify exact materialized file set and read-only permissions.
	for _, rel := range []string{"services/pay/app.go", "services/pay/run.sh", "Makefile"} {
		full := filepath.Join(destDir, filepath.FromSlash(rel))
		got, err := os.ReadFile(full)
		if err != nil {
			t.Fatalf("expected %s to exist: %v", rel, err)
		}
		if !bytes.Equal(got, repo.files[rel]) {
			t.Fatalf("content mismatch for %s", rel)
		}
		fi, err := os.Stat(full)
		if err != nil {
			t.Fatal(err)
		}
		wantPerm := os.FileMode(0o444)
		if repo.execFiles[rel] {
			wantPerm = 0o555
		}
		if fi.Mode().Perm() != wantPerm {
			t.Fatalf("perm mismatch for %s: got %o want %o", rel, fi.Mode().Perm(), wantPerm)
		}
	}

	// Outside-sparse files MUST NOT exist yet.
	for _, rel := range []string{"services/payment-v2/ignore.go", "mod-b/readme.txt"} {
		if _, err := os.Stat(filepath.Join(destDir, filepath.FromSlash(rel))); !os.IsNotExist(err) {
			t.Fatalf("expected %s to be absent before checkout", rel)
		}
	}

	// 1. git rev-parse HEAD must return exact CommitSHA.
	headSHA := runGitCmd(t, destDir, "rev-parse", "HEAD")
	if headSHA != repo.commitSHA {
		t.Fatalf("git rev-parse HEAD = %s, want %s", headSHA, repo.commitSHA)
	}

	// 2. git status --short must be completely empty (clean working tree).
	status := runGitCmd(t, destDir, "status", "--short")
	if status != "" {
		t.Fatalf("expected clean git status --short, got:\n%s", status)
	}

	// git diff must be empty and git log -n 1 must return the commit.
	if diff := runGitCmd(t, destDir, "diff"); diff != "" {
		t.Fatalf("expected empty git diff, got:\n%s", diff)
	}
	if logSHA := runGitCmd(t, destDir, "log", "-n", "1", "--format=%H"); logSHA != repo.commitSHA {
		t.Fatalf("git log -n 1 = %s, want %s", logSHA, repo.commitSHA)
	}

	// Verify mod-b/readme.txt blob was NOT fetched into local .git/objects yet.
	modBBlobSHA := cas.ComputeHash(cas.HashModeGitSHA1, repo.files["mod-b/readme.txt"])
	catCmd := exec.Command("git", "cat-file", "-t", modBBlobSHA)
	catCmd.Dir = destDir
	catCmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "GIT_NO_LAZY_FETCH=1")
	if out, err := catCmd.CombinedOutput(); err == nil {
		t.Fatalf("expected outside-sparse blob %s NOT to be present locally, got: %s", modBBlobSHA, out)
	}

	// 3. git checkout HEAD -- mod-b/readme.txt must transparently fetch via promisor remote!
	hitsBefore := repo.uploadHits.Load()
	runGitCmd(t, destDir, "checkout", "HEAD", "--", "mod-b/readme.txt")
	if repo.uploadHits.Load() <= hitsBefore {
		t.Fatalf("expected promisor git-upload-pack fetch during checkout, hits stayed at %d", hitsBefore)
	}

	gotModB, err := os.ReadFile(filepath.Join(destDir, "mod-b/readme.txt"))
	if err != nil {
		t.Fatalf("expected mod-b/readme.txt after checkout: %v", err)
	}
	if !bytes.Equal(gotModB, repo.files["mod-b/readme.txt"]) {
		t.Fatalf("mod-b/readme.txt content mismatch: got %q want %q", gotModB, repo.files["mod-b/readme.txt"])
	}

	// Working tree must remain clean after on-demand checkout.
	if status := runGitCmd(t, destDir, "status", "--short"); status != "" {
		t.Fatalf("expected clean git status after checkout, got:\n%s", status)
	}
}

func TestMaterializeReadWriteIsolationAndKeepLease(t *testing.T) {
	store, err := cas.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	orig := []byte("immutable content in CAS\n")
	sha, err := store.Put(orig)
	if err != nil {
		t.Fatal(err)
	}

	destDir := filepath.Join(t.TempDir(), "rw-ws")
	commitSHA := strings.Repeat("a", 40)
	res, err := Materialize(context.Background(), MaterializeParams{
		DestDir:   destDir,
		Repo:      "demo",
		CommitSHA: commitSHA,
		Paths:     []string{"file.txt"},
		Entries: []sparse.TreeEntry{
			{Path: "file.txt", Mode: "100644", BlobSHA: sha, Size: int64(len(orig))},
		},
		CAS:       store,
		ReadOnly:  false,
		KeepLease: true,
	})
	if err != nil {
		t.Fatalf("Materialize failed: %v", err)
	}
	if res.LeaseID == "" {
		t.Fatal("expected non-empty LeaseID when KeepLease=true")
	}

	// EvictToLimit(0) must NOT evict the leased blob.
	if _, err := store.EvictToLimit(0); err != nil {
		t.Fatal(err)
	}
	if !store.Has(sha) {
		t.Fatal("leased blob was unexpectedly evicted")
	}

	// Modifying writable materialized file must NOT corrupt CAS.
	target := filepath.Join(destDir, "file.txt")
	if err := os.WriteFile(target, []byte("modified locally"), 0o644); err != nil {
		t.Fatalf("expected writable file in rw mode: %v", err)
	}
	casData, err := store.Get(sha)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(casData, orig) {
		t.Fatalf("CAS corrupted: got %q want %q", casData, orig)
	}

	// Offline skeleton still answers `git rev-parse HEAD`.
	if head := runGitCmd(t, destDir, "rev-parse", "HEAD"); head != commitSHA {
		t.Fatalf("offline git rev-parse HEAD = %s, want %s", head, commitSHA)
	}

	// After releasing lease, EvictToLimit(0) cleans it up.
	store.ReleaseLease(res.LeaseID)
	if _, err := store.EvictToLimit(0); err != nil {
		t.Fatal(err)
	}
	if store.Has(sha) {
		t.Fatal("expected blob to be evicted after lease release")
	}
}

func TestMaterializeRejectsPathTraversal(t *testing.T) {
	store, err := cas.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sha, err := store.Put([]byte("bad"))
	if err != nil {
		t.Fatal(err)
	}
	_, err = Materialize(context.Background(), MaterializeParams{
		DestDir: t.TempDir(),
		Entries: []sparse.TreeEntry{
			{Path: "../escape.txt", Mode: "100644", BlobSHA: sha, Size: 3},
		},
		CAS:         store,
		SkipGitInit: true,
	})
	if err == nil {
		t.Fatal("expected error for path traversal")
	}
}
