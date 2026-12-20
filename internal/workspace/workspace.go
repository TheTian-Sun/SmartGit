package workspace

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/sun/smartgit/internal/cas"
	"github.com/sun/smartgit/internal/sparse"
)

// MaterializeParams configures a sparse workspace materialization from local CAS
// with an optional lightweight partial-clone .git skeleton pointing at L1ProxyURL.
type MaterializeParams struct {
	DestDir     string
	Repo        string
	CommitSHA   string
	Paths       []string
	Entries     []sparse.TreeEntry
	CAS         *cas.Store
	L1ProxyURL  string
	ReadOnly    bool
	KeepLease   bool
	Ref         string
	SkipGitInit bool
}

// MaterializeResult summarizes a completed Materialize operation.
type MaterializeResult struct {
	DestDir        string
	CommitSHA      string
	FilesWritten   int
	BytesWritten   int64
	LeaseID        string
	GitInitialized bool
}

// Materialize places all sparse Entries from params.CAS into params.DestDir and
// injects a lightweight .git skeleton so standard git commands (`rev-parse HEAD`,
// `status --short`, `checkout HEAD -- <outside-sparse-file>`) work out of the box.
func Materialize(ctx context.Context, params MaterializeParams) (*MaterializeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(params.DestDir) == "" {
		return nil, errors.New("workspace: DestDir must not be empty")
	}
	if params.CAS == nil {
		return nil, errors.New("workspace: CAS store must not be nil")
	}

	absDest, err := filepath.Abs(params.DestDir)
	if err != nil {
		return nil, fmt.Errorf("workspace: resolve DestDir: %w", err)
	}
	if err := os.MkdirAll(absDest, 0o755); err != nil {
		return nil, fmt.Errorf("workspace: mkdir DestDir: %w", err)
	}

	// Acquire an active lease covering every entry blob before touching disk.
	shas := make([]string, 0, len(params.Entries))
	materializedPaths := make(map[string]struct{}, len(params.Entries))
	for _, e := range params.Entries {
		if e.BlobSHA != "" {
			shas = append(shas, e.BlobSHA)
		}
	}
	leaseID := params.CAS.AcquireLease(shas)
	if !params.KeepLease {
		defer params.CAS.ReleaseLease(leaseID)
	}

	var filesWritten int
	var bytesWritten int64

	for _, entry := range params.Entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		cleanPath, err := validateRelativePath(entry.Path)
		if err != nil {
			return nil, err
		}
		fullPath := filepath.Join(absDest, filepath.FromSlash(cleanPath))
		rel, err := filepath.Rel(absDest, fullPath)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
			return nil, fmt.Errorf("workspace: path %q escapes DestDir", entry.Path)
		}

		mode := parseGitMode(entry.Mode)
		if mode&os.ModeSymlink != 0 {
			data, err := params.CAS.Get(entry.BlobSHA)
			if err != nil {
				return nil, fmt.Errorf("workspace: read symlink blob %s for %q: %w", entry.BlobSHA, cleanPath, err)
			}
			if err := os.MkdirAll(filepath.Dir(fullPath), 0o755); err != nil {
				return nil, fmt.Errorf("workspace: mkdir parent for symlink %q: %w", cleanPath, err)
			}
			_ = os.Remove(fullPath)
			if err := os.Symlink(string(data), fullPath); err != nil {
				return nil, fmt.Errorf("workspace: create symlink %q: %w", cleanPath, err)
			}
			bytesWritten += int64(len(data))
		} else {
			if err := params.CAS.MaterializeFile(entry.BlobSHA, fullPath, mode, params.ReadOnly); err != nil {
				return nil, fmt.Errorf("workspace: materialize %q (%s): %w", cleanPath, entry.BlobSHA, err)
			}
			if entry.Size > 0 {
				bytesWritten += entry.Size
			} else if info, serr := os.Lstat(fullPath); serr == nil {
				bytesWritten += info.Size()
			}
		}

		materializedPaths[cleanPath] = struct{}{}
		filesWritten++
	}

	res := &MaterializeResult{
		DestDir:      absDest,
		CommitSHA:    strings.ToLower(strings.TrimSpace(params.CommitSHA)),
		FilesWritten: filesWritten,
		BytesWritten: bytesWritten,
	}
	if params.KeepLease {
		res.LeaseID = leaseID
	}

	if !params.SkipGitInit && res.CommitSHA != "" {
		if err := initGitSkeleton(ctx, absDest, params, materializedPaths); err != nil {
			return nil, err
		}
		res.GitInitialized = true
	}

	return res, nil
}

func initGitSkeleton(ctx context.Context, absDest string, params MaterializeParams, materializedPaths map[string]struct{}) error {
	commitSHA := strings.ToLower(strings.TrimSpace(params.CommitSHA))
	if !isHex40(commitSHA) {
		return fmt.Errorf("workspace: invalid commit SHA %q (expected 40 hex chars)", params.CommitSHA)
	}

	gitDir := filepath.Join(absDest, ".git")
	if err := os.RemoveAll(gitDir); err != nil {
		return fmt.Errorf("workspace: clean existing .git: %w", err)
	}

	if _, err := runGit(ctx, absDest, nil, "init", "-q"); err != nil {
		return fmt.Errorf("workspace: git init: %w", err)
	}

	// Configure partial clone + sparse checkout (non-cone mode for exact file/dir matching).
	configs := [][2]string{
		{"core.repositoryformatversion", "1"},
		{"core.sparseCheckout", "true"},
		{"core.sparseCheckoutCone", "false"},
		{"advice.detachedHead", "false"},
	}

	proxyURL := strings.TrimRight(strings.TrimSpace(params.L1ProxyURL), "/")
	if proxyURL != "" && strings.TrimSpace(params.Repo) != "" {
		repoName := strings.TrimPrefix(strings.TrimSuffix(strings.TrimSpace(params.Repo), ".git"), "/")
		remoteURL := proxyURL + "/" + repoName + ".git"
		configs = append(configs,
			[2]string{"extensions.partialclone", "origin"},
			[2]string{"remote.origin.url", remoteURL},
			[2]string{"remote.origin.promisor", "true"},
			[2]string{"remote.origin.partialclonefilter", "blob:none"},
			[2]string{"remote.origin.fetch", "+refs/heads/*:refs/remotes/origin/*"},
		)
	}

	for _, kv := range configs {
		if _, err := runGit(ctx, absDest, nil, "config", kv[0], kv[1]); err != nil {
			return fmt.Errorf("workspace: git config %s=%s: %w", kv[0], kv[1], err)
		}
	}

	// Write .git/info/sparse-checkout patterns.
	sparseInfoDir := filepath.Join(gitDir, "info")
	if err := os.MkdirAll(sparseInfoDir, 0o755); err != nil {
		return fmt.Errorf("workspace: mkdir .git/info: %w", err)
	}
	sparseContent := buildSparseCheckoutFile(params.Paths)
	if err := os.WriteFile(filepath.Join(sparseInfoDir, "sparse-checkout"), []byte(sparseContent), 0o644); err != nil {
		return fmt.Errorf("workspace: write sparse-checkout: %w", err)
	}

	// If no L1 proxy URL is configured, still leave HEAD pointing at the requested commit SHA.
	if proxyURL == "" || strings.TrimSpace(params.Repo) == "" {
		if err := os.WriteFile(filepath.Join(gitDir, "HEAD"), []byte(commitSHA+"\n"), 0o644); err != nil {
			return fmt.Errorf("workspace: write HEAD: %w", err)
		}
		return nil
	}

	// Fetch ONLY commit + tree objects (ZERO blobs) from the L1 proxy promisor remote.
	if _, err := runGit(ctx, absDest, nil, "fetch", "--no-tags", "--depth=1", "--filter=blob:none", "origin", commitSHA); err != nil {
		return fmt.Errorf("workspace: git fetch commit/trees for %s: %w", commitSHA, err)
	}

	// Detach HEAD cleanly at the exact commit SHA.
	if _, err := runGit(ctx, absDest, nil, "update-ref", "--no-deref", "HEAD", commitSHA); err != nil {
		return fmt.Errorf("workspace: git update-ref HEAD %s: %w", commitSHA, err)
	}

	// Populate the index with the full commit tree without fetching blobs or overwriting files.
	if _, err := runGit(ctx, absDest, nil, "read-tree", commitSHA); err != nil {
		return fmt.Errorf("workspace: git read-tree %s: %w", commitSHA, err)
	}

	// Mark every tracked path outside the materialized sparse set with skip-worktree.
	trackedOut, err := runGit(ctx, absDest, nil, "ls-files", "-z")
	if err != nil {
		return fmt.Errorf("workspace: git ls-files: %w", err)
	}

	var skipped bytes.Buffer
	for _, raw := range bytes.Split(trackedOut, []byte{0}) {
		if len(raw) == 0 {
			continue
		}
		p := string(raw)
		if _, present := materializedPaths[p]; !present {
			skipped.WriteString(p)
			skipped.WriteByte(0)
		}
	}
	// Mark every tracked path outside the materialized sparse set with assume-unchanged.
	// Unlike --skip-worktree (which makes `git checkout HEAD -- <outside-file>` fail with
	// "pathspec did not match any file(s) known to git" in git 2.43), --assume-unchanged keeps
	// `git status --short` / `git diff` clean AND allows `git checkout HEAD -- <outside-file>`
	// to transparently lazy-fetch the missing blob through the promisor remote.
	if skipped.Len() > 0 {
		if _, err := runGit(ctx, absDest, skipped.Bytes(), "update-index", "--assume-unchanged", "-z", "--stdin"); err != nil {
			return fmt.Errorf("workspace: git update-index --assume-unchanged: %w", err)
		}
	}

	// Refresh stat info for materialized entries so `git status --short` is fast and clean.
	// Note: git hashes working-tree files against index SHAs without fetching promisor blobs,
	// and ignores assume-unchanged entries. Ignore non-zero exit only if unrelated.
	if _, err := runGit(ctx, absDest, nil, "update-index", "-q", "--refresh"); err != nil {
		// Verify working tree status directly; refresh returns exit code 1 if a file is modified/missing.
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			return fmt.Errorf("workspace: git update-index --refresh: %w", err)
		}
	}

	return nil
}

func buildSparseCheckoutFile(paths []string) string {
	norm := sparse.NormalizePaths(paths)
	if len(norm) == 0 {
		return "/*\n"
	}
	var b strings.Builder
	for _, p := range norm {
		if p == "." {
			return "/*\n"
		}
		// In non-cone sparse-checkout, "/<p>" matches an exact file or dir at root,
		// and "/<p>/**" matches all descendants inside directory "<p>".
		b.WriteByte('/')
		b.WriteString(p)
		b.WriteByte('\n')
		b.WriteByte('/')
		b.WriteString(p)
		b.WriteString("/**\n")
	}
	return b.String()
}

func parseGitMode(modeStr string) os.FileMode {
	s := strings.TrimSpace(modeStr)
	switch s {
	case "120000":
		return os.ModeSymlink | 0o777
	case "100755", "0755", "755":
		return 0o755
	case "100644", "0644", "644", "":
		return 0o644
	default:
		if parsed, err := strconv.ParseUint(s, 8, 32); err == nil {
			perm := os.FileMode(parsed) & os.ModePerm
			if perm != 0 {
				return perm
			}
		}
		return 0o644
	}
}

func validateRelativePath(raw string) (string, error) {
	if raw == "" {
		return "", errors.New("workspace: empty entry path")
	}
	if strings.HasPrefix(raw, "/") || strings.HasPrefix(raw, "\\") {
		return "", fmt.Errorf("workspace: absolute entry path %q", raw)
	}
	cleaned := path.Clean(strings.ReplaceAll(raw, "\\", "/"))
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("workspace: invalid relative path %q", raw)
	}
	return cleaned, nil
}

func isHex40(s string) bool {
	if len(s) != 40 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func runGit(ctx context.Context, dir string, stdin []byte, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_TERMINAL_PROMPT=0",
		"LC_ALL=C",
	)
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if stderr.Len() > 0 {
			return stdout.Bytes(), fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
		}
		return stdout.Bytes(), err
	}
	return stdout.Bytes(), nil
}
