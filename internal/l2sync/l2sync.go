package l2sync

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sun/smartgit/internal/cas"
	"github.com/sun/smartgit/internal/metrics"
	"github.com/sun/smartgit/internal/sparse"
)

var (
	// ErrRepoNotFound is returned when an operation references an unregistered repository.
	ErrRepoNotFound = errors.New("l2sync: repository not found")
	// ErrInvalidRepoName is returned for empty or unsafe repository names.
	ErrInvalidRepoName = errors.New("l2sync: invalid repository name")
	// ErrRefNotFound is returned when a ref cannot be resolved in the bare mirror.
	ErrRefNotFound = errors.New("l2sync: ref not found")
	// ErrOriginUnsupported is returned when an HTTP-only operation targets a non-HTTP origin.
	ErrOriginUnsupported = errors.New("l2sync: operation requires HTTP origin URL")
)

const defaultRefCacheTTL = 1500 * time.Millisecond

// RefEvent describes a ref creation, update, or deletion observed on a repository.
type RefEvent struct {
	Repo string    `json:"repo"`
	Ref  string    `json:"ref"`
	SHA  string    `json:"sha"`
	Time time.Time `json:"time"`
}

// Config configures a multi-repo bare-mirror sync Manager.
type Config struct {
	// DataDir is the root directory where bare mirrors are stored under <DataDir>/mirrors/<repo>.git.
	DataDir string
	// RefCacheTTL is the short in-memory TTL for resolved branch/tag names. Defaults to 1.5s.
	RefCacheTTL time.Duration
	// Metrics optionally records origin bytes transferred.
	Metrics *metrics.Registry
	// HTTPClient optionally overrides the HTTP client used for Origin Smart HTTP forwarding.
	HTTPClient *http.Client
	// GitBinary optionally overrides the git executable path. Defaults to "git".
	GitBinary string
}

type refCacheEntry struct {
	sha       string
	expiresAt time.Time
}

type syncFlight struct {
	done chan struct{}
	err  error
}

type repoState struct {
	name      string
	originURL string
	mirrorDir string
	isHTTP    bool

	mu        sync.Mutex
	refCache  map[string]refCacheEntry
	syncing   *syncFlight
	syncGen   uint64
	dirBytes  int64
	treeCache map[string][]sparse.TreeEntry // commitSHA -> full parsed tree entries
}

// Manager maintains bare Git mirrors for multiple repositories with single-stream
// Origin synchronization, cached tree manifests, batched cat-file blob reads,
// and write-through HTTP push forwarding.
type Manager struct {
	cfg        Config
	mirrorsDir string
	gitBin     string
	httpClient *http.Client

	mu        sync.RWMutex
	repos     map[string]*repoState
	callbacks []func(RefEvent)
}

// NewManager creates a new l2sync Manager rooted at cfg.DataDir.
func NewManager(cfg Config) (*Manager, error) {
	if strings.TrimSpace(cfg.DataDir) == "" {
		return nil, errors.New("l2sync: DataDir must not be empty")
	}
	absDir, err := filepath.Abs(cfg.DataDir)
	if err != nil {
		return nil, fmt.Errorf("l2sync: resolve DataDir: %w", err)
	}
	cfg.DataDir = absDir
	if cfg.RefCacheTTL <= 0 {
		cfg.RefCacheTTL = defaultRefCacheTTL
	}
	gitBin := strings.TrimSpace(cfg.GitBinary)
	if gitBin == "" {
		gitBin = "git"
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{
			Timeout: 10 * time.Minute,
		}
	}
	mirrorsDir := filepath.Join(absDir, "mirrors")
	if err := os.MkdirAll(mirrorsDir, 0o755); err != nil {
		return nil, fmt.Errorf("l2sync: mkdir mirrors: %w", err)
	}
	return &Manager{
		cfg:        cfg,
		mirrorsDir: mirrorsDir,
		gitBin:     gitBin,
		httpClient: httpClient,
		repos:      make(map[string]*repoState),
	}, nil
}

// OnRefUpdate registers a callback invoked whenever refs change via write-through push or sync.
func (m *Manager) OnRefUpdate(fn func(RefEvent)) {
	if fn == nil {
		return
	}
	m.mu.Lock()
	m.callbacks = append(m.callbacks, fn)
	m.mu.Unlock()
}

func (m *Manager) emitRefEvents(events []RefEvent) {
	if len(events) == 0 {
		return
	}
	m.mu.RLock()
	cbs := make([]func(RefEvent), len(m.callbacks))
	copy(cbs, m.callbacks)
	m.mu.RUnlock()
	for _, ev := range events {
		for _, cb := range cbs {
			cb(ev)
		}
	}
}

func validateRepoName(name string) (string, error) {
	name = strings.TrimSpace(name)
	name = strings.TrimSuffix(name, ".git")
	if name == "" || name == "." || name == ".." {
		return "", fmt.Errorf("%w: %q", ErrInvalidRepoName, name)
	}
	if strings.ContainsAny(name, `/\`) || strings.Contains(name, "..") {
		return "", fmt.Errorf("%w: %q", ErrInvalidRepoName, name)
	}
	return name, nil
}

func normalizeOriginURL(raw string) (normalized string, isHTTP bool, err error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", false, errors.New("l2sync: originURL must not be empty")
	}
	if strings.HasPrefix(raw, "http://") || strings.HasPrefix(raw, "https://") {
		return strings.TrimRight(raw, "/"), true, nil
	}
	if strings.HasPrefix(raw, "file://") {
		return raw, false, nil
	}
	// Treat plain filesystem path as local bare repo.
	absPath, err := filepath.Abs(raw)
	if err != nil {
		return "", false, fmt.Errorf("l2sync: resolve origin path %q: %w", raw, err)
	}
	return absPath, false, nil
}

// RegisterRepo clones (if missing) or opens a bare mirror for name pointing at originURL,
// and configures read-only partial-clone friendly git settings on the mirror.
func (m *Manager) RegisterRepo(name, originURL string) error {
	cleanName, err := validateRepoName(name)
	if err != nil {
		return err
	}
	normOrigin, isHTTP, err := normalizeOriginURL(originURL)
	if err != nil {
		return err
	}

	mirrorDir := filepath.Join(m.mirrorsDir, cleanName+".git")
	headPath := filepath.Join(mirrorDir, "HEAD")

	if _, err := os.Stat(headPath); errors.Is(err, os.ErrNotExist) {
		_ = os.RemoveAll(mirrorDir)
		cloneOrigin := normOrigin
		if !isHTTP && !strings.HasPrefix(normOrigin, "file://") {
			cloneOrigin = "file://" + normOrigin
		}
		if err := m.runGit(context.Background(), "", "clone", "--bare", cloneOrigin, mirrorDir); err != nil {
			_ = os.RemoveAll(mirrorDir)
			return fmt.Errorf("l2sync: clone bare mirror for %s: %w", cleanName, err)
		}
		// Ensure fetch refspec fetches all heads and tags consistently.
		_ = m.runGit(context.Background(), mirrorDir, "config", "remote.origin.fetch", "+refs/heads/*:refs/heads/*")
		initialBytes := dirSize(mirrorDir)
		if m.cfg.Metrics != nil && initialBytes > 0 {
			m.cfg.Metrics.AddOriginBytes(initialBytes)
		}
	} else if err != nil {
		return fmt.Errorf("l2sync: stat mirror %s: %w", mirrorDir, err)
	} else {
		// Existing mirror: ensure origin remote URL matches.
		cloneOrigin := normOrigin
		if !isHTTP && !strings.HasPrefix(normOrigin, "file://") {
			cloneOrigin = "file://" + normOrigin
		}
		if err := m.runGit(context.Background(), mirrorDir, "remote", "set-url", "origin", cloneOrigin); err != nil {
			_ = m.runGit(context.Background(), mirrorDir, "remote", "add", "origin", cloneOrigin)
		}
	}

	// Configure bare mirror for read-only partial clones and promisor fetches.
	settings := [][2]string{
		{"uploadpack.allowFilter", "true"},
		{"uploadpack.allowAnySHA1InWant", "true"},
		{"uploadpack.allowReachableSHA1InWant", "true"},
		{"uploadpack.allowRefInWant", "true"},
		{"http.receivepack", "false"},
	}
	for _, kv := range settings {
		if err := m.runGit(context.Background(), mirrorDir, "config", kv[0], kv[1]); err != nil {
			return fmt.Errorf("l2sync: config %s=%s for %s: %w", kv[0], kv[1], cleanName, err)
		}
	}

	// Best-effort commit-graph / MIDX optimization on registration.
	_ = m.runGit(context.Background(), mirrorDir, "commit-graph", "write", "--reachable")
	_ = m.runGit(context.Background(), mirrorDir, "multi-pack-index", "write")

	state := &repoState{
		name:      cleanName,
		originURL: normOrigin,
		mirrorDir: mirrorDir,
		isHTTP:    isHTTP,
		refCache:  make(map[string]refCacheEntry),
		dirBytes:  dirSize(mirrorDir),
		treeCache: make(map[string][]sparse.TreeEntry),
	}

	m.mu.Lock()
	m.repos[cleanName] = state
	m.mu.Unlock()
	return nil
}

func (m *Manager) getRepo(repo string) (*repoState, error) {
	clean := strings.TrimSuffix(strings.TrimSpace(repo), ".git")
	m.mu.RLock()
	st, ok := m.repos[clean]
	m.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrRepoNotFound, repo)
	}
	return st, nil
}

// HasRepo reports whether repo is registered.
func (m *Manager) HasRepo(repo string) bool {
	_, err := m.getRepo(repo)
	return err == nil
}

// Repos returns the sorted list of registered repository names.
func (m *Manager) Repos() []string {
	m.mu.RLock()
	out := make([]string, 0, len(m.repos))
	for name := range m.repos {
		out = append(out, name)
	}
	m.mu.RUnlock()
	sort.Strings(out)
	return out
}

// MirrorDir returns the filesystem path of repo's bare mirror.
func (m *Manager) MirrorDir(repo string) (string, error) {
	st, err := m.getRepo(repo)
	if err != nil {
		return "", err
	}
	return st.mirrorDir, nil
}

// OriginURL returns the normalized Origin URL registered for repo.
func (m *Manager) OriginURL(repo string) (string, error) {
	st, err := m.getRepo(repo)
	if err != nil {
		return "", err
	}
	return st.originURL, nil
}

// SyncRepo performs a single-flight incremental fetch from Origin into the local bare mirror.
// Concurrent calls for the same repository coalesce onto a single Origin fetch.
func (m *Manager) SyncRepo(ctx context.Context, repo string) error {
	st, err := m.getRepo(repo)
	if err != nil {
		return err
	}
	return m.syncState(ctx, st, false)
}

// syncStateFresh guarantees a fetch begins AFTER this call starts (used by WriteThroughPush
// for strict Read-Your-Own-Writes even when a prior background sync is already in flight).
func (m *Manager) syncStateFresh(ctx context.Context, st *repoState) error {
	return m.syncState(ctx, st, true)
}

func (m *Manager) syncState(ctx context.Context, st *repoState, requireNew bool) error {
	for {
		st.mu.Lock()
		if st.syncing != nil {
			f := st.syncing
			st.mu.Unlock()
			select {
			case <-f.done:
				if !requireNew {
					return f.err
				}
				// Previous flight may have started before our push; loop to start a fresh fetch.
				requireNew = false
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		f := &syncFlight{done: make(chan struct{})}
		st.syncing = f
		prevBytes := st.dirBytes
		st.mu.Unlock()

		events, newBytes, err := m.doSync(ctx, st, prevBytes)

		st.mu.Lock()
		if err == nil {
			st.dirBytes = newBytes
			st.syncGen++
			clear(st.refCache)
		}
		st.syncing = nil
		f.err = err
		close(f.done)
		st.mu.Unlock()

		if err == nil && len(events) > 0 {
			m.emitRefEvents(events)
		}
		return err
	}
}

func (m *Manager) doSync(ctx context.Context, st *repoState, prevBytes int64) ([]RefEvent, int64, error) {
	beforeRefs := m.listRefs(ctx, st.mirrorDir)

	err := m.runGit(ctx, st.mirrorDir,
		"fetch", "--prune", "origin",
		"+refs/heads/*:refs/heads/*",
		"+refs/tags/*:refs/tags/*",
	)
	if err != nil {
		return nil, prevBytes, fmt.Errorf("l2sync: fetch %s: %w", st.name, err)
	}

	// Best-effort index optimizations.
	_ = m.runGit(ctx, st.mirrorDir, "commit-graph", "write", "--reachable")
	_ = m.runGit(ctx, st.mirrorDir, "multi-pack-index", "write")

	newBytes := dirSize(st.mirrorDir)
	if m.cfg.Metrics != nil && newBytes > prevBytes {
		m.cfg.Metrics.AddOriginBytes(newBytes - prevBytes)
	}

	afterRefs := m.listRefs(ctx, st.mirrorDir)
	now := time.Now().UTC()
	var events []RefEvent
	for ref, sha := range afterRefs {
		if oldSHA, ok := beforeRefs[ref]; !ok || oldSHA != sha {
			events = append(events, RefEvent{
				Repo: st.name,
				Ref:  ref,
				SHA:  sha,
				Time: now,
			})
		}
	}
	for ref := range beforeRefs {
		if _, ok := afterRefs[ref]; !ok {
			events = append(events, RefEvent{
				Repo: st.name,
				Ref:  ref,
				SHA:  "",
				Time: now,
			})
		}
	}
	sort.Slice(events, func(i, j int) bool {
		return events[i].Ref < events[j].Ref
	})
	return events, newBytes, nil
}

func (m *Manager) listRefs(ctx context.Context, mirrorDir string) map[string]string {
	out, err := m.runGitOutput(ctx, mirrorDir, "for-each-ref", "--format=%(refname) %(objectname)", "refs/heads", "refs/tags")
	if err != nil {
		return nil
	}
	refs := make(map[string]string)
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, " ", 2)
		if len(parts) == 2 {
			refs[parts[0]] = parts[1]
		}
	}
	return refs
}

// InvalidateRefCache clears the short-TTL ref cache for repo.
func (m *Manager) InvalidateRefCache(repo string) {
	st, err := m.getRepo(repo)
	if err != nil {
		return
	}
	st.mu.Lock()
	clear(st.refCache)
	st.mu.Unlock()
}

// ResolveRef resolves a commit SHA, branch name, tag name, or HEAD to a canonical commit SHA.
func (m *Manager) ResolveRef(ctx context.Context, repo, ref string) (string, error) {
	st, err := m.getRepo(repo)
	if err != nil {
		return "", err
	}
	ref = strings.TrimSpace(ref)
	if ref == "" {
		ref = "HEAD"
	}
	if strings.HasPrefix(ref, "-") {
		return "", fmt.Errorf("%w: invalid ref %q", ErrRefNotFound, ref)
	}
	if isHexObjectID(ref) {
		return strings.ToLower(ref), nil
	}

	now := time.Now()
	st.mu.Lock()
	if entry, ok := st.refCache[ref]; ok && now.Before(entry.expiresAt) {
		st.mu.Unlock()
		return entry.sha, nil
	}
	st.mu.Unlock()

	candidates := []string{ref + "^{commit}", ref}
	if !strings.HasPrefix(ref, "refs/") && ref != "HEAD" {
		candidates = []string{
			"refs/heads/" + ref + "^{commit}",
			"refs/tags/" + ref + "^{commit}",
			ref + "^{commit}",
			ref,
		}
	}

	var sha string
	for _, cand := range candidates {
		out, err := m.runGitOutput(ctx, st.mirrorDir, "rev-parse", "--verify", "--quiet", cand)
		if err == nil {
			s := strings.TrimSpace(string(out))
			if isHexObjectID(s) {
				sha = strings.ToLower(s)
				break
			}
		}
	}
	if sha == "" {
		return "", fmt.Errorf("%w: %s:%s", ErrRefNotFound, st.name, ref)
	}

	st.mu.Lock()
	st.refCache[ref] = refCacheEntry{
		sha:       sha,
		expiresAt: time.Now().Add(m.cfg.RefCacheTTL),
	}
	st.mu.Unlock()
	return sha, nil
}

// TreeManifest returns the sparse-filtered tree manifest for (repo, sha).
// The full tree listing for each immutable (repo, commitSHA) is fetched once via
// `git ls-tree -r -l -z` and cached in memory forever.
// If paths is empty, all entries in the tree are returned with profile hash of ["."].
func (m *Manager) TreeManifest(ctx context.Context, repo, sha string, paths []string) (sparse.TreeManifest, error) {
	st, err := m.getRepo(repo)
	if err != nil {
		return sparse.TreeManifest{}, err
	}
	commitSHA, err := m.ResolveRef(ctx, st.name, sha)
	if err != nil {
		return sparse.TreeManifest{}, err
	}

	entries, err := m.loadFullTree(ctx, st, commitSHA)
	if err != nil {
		return sparse.TreeManifest{}, err
	}

	effectivePaths := paths
	if len(sparse.NormalizePaths(paths)) == 0 {
		effectivePaths = []string{"."}
	}
	matched := sparse.MatchPaths(entries, effectivePaths)
	return sparse.TreeManifest{
		Repo:        st.name,
		CommitSHA:   commitSHA,
		ProfileHash: sparse.ProfileHash(effectivePaths),
		Entries:     matched,
	}, nil
}

func (m *Manager) loadFullTree(ctx context.Context, st *repoState, commitSHA string) ([]sparse.TreeEntry, error) {
	st.mu.Lock()
	if cached, ok := st.treeCache[commitSHA]; ok {
		st.mu.Unlock()
		return cached, nil
	}
	st.mu.Unlock()

	out, err := m.runGitOutput(ctx, st.mirrorDir, "ls-tree", "-r", "-l", "-z", commitSHA)
	if err != nil {
		return nil, fmt.Errorf("l2sync: ls-tree %s:%s: %w", st.name, commitSHA, err)
	}

	entries := parseLsTreeZ(out)

	st.mu.Lock()
	st.treeCache[commitSHA] = entries
	st.mu.Unlock()
	return entries, nil
}

func parseLsTreeZ(data []byte) []sparse.TreeEntry {
	if len(data) == 0 {
		return []sparse.TreeEntry{}
	}
	records := bytes.Split(data, []byte{0})
	entries := make([]sparse.TreeEntry, 0, len(records))
	for _, rec := range records {
		if len(rec) == 0 {
			continue
		}
		tabIdx := bytes.IndexByte(rec, '\t')
		if tabIdx <= 0 {
			continue
		}
		meta := strings.Fields(string(rec[:tabIdx]))
		if len(meta) < 4 {
			continue
		}
		mode, objType, objSHA, sizeStr := meta[0], meta[1], meta[2], meta[3]
		if objType != "blob" {
			continue
		}
		var size int64
		if sizeStr != "-" {
			if n, err := strconv.ParseInt(sizeStr, 10, 64); err == nil {
				size = n
			}
		}
		entries = append(entries, sparse.TreeEntry{
			Path:    string(rec[tabIdx+1:]),
			Mode:    mode,
			BlobSHA: strings.ToLower(objSHA),
			Size:    size,
		})
	}
	return entries
}

// ReadBlobs reads multiple blobs from repo's bare mirror using a single
// `git cat-file --batch` subprocess.
func (m *Manager) ReadBlobs(ctx context.Context, repo string, shas []string) ([]cas.BlobData, error) {
	st, err := m.getRepo(repo)
	if err != nil {
		return nil, err
	}
	if len(shas) == 0 {
		return nil, nil
	}

	cmd := exec.CommandContext(ctx, m.gitBin, "-C", st.mirrorDir, "cat-file", "--batch")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("l2sync: cat-file stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("l2sync: cat-file stdout pipe: %w", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("l2sync: start cat-file: %w", err)
	}

	// Write requested SHAs concurrently so large stdout payloads never deadlock on pipe buffer.
	writeErrCh := make(chan error, 1)
	go func() {
		bw := bufio.NewWriter(stdin)
		for _, raw := range shas {
			sha := strings.ToLower(strings.TrimSpace(raw))
			if !isHexObjectID(sha) {
				_ = stdin.Close()
				writeErrCh <- fmt.Errorf("%w: invalid sha %q", cas.ErrInvalidSHA, raw)
				return
			}
			if _, err := bw.WriteString(sha + "\n"); err != nil {
				_ = stdin.Close()
				writeErrCh <- err
				return
			}
		}
		if err := bw.Flush(); err != nil {
			_ = stdin.Close()
			writeErrCh <- err
			return
		}
		writeErrCh <- stdin.Close()
	}()

	br := bufio.NewReaderSize(stdout, 64*1024)
	results := make([]cas.BlobData, 0, len(shas))
	var readErr error

	for i, raw := range shas {
		header, err := br.ReadString('\n')
		if err != nil {
			readErr = fmt.Errorf("l2sync: cat-file read header %d (%s): %w", i, raw, err)
			break
		}
		header = strings.TrimSuffix(header, "\n")
		parts := strings.Split(header, " ")
		if len(parts) == 2 && parts[1] == "missing" {
			readErr = fmt.Errorf("%w: %s in %s", cas.ErrNotFound, parts[0], st.name)
			break
		}
		if len(parts) != 3 {
			readErr = fmt.Errorf("l2sync: unexpected cat-file header %q", header)
			break
		}
		oid, objType, sizeStr := strings.ToLower(parts[0]), parts[1], parts[2]
		if objType != "blob" {
			readErr = fmt.Errorf("l2sync: object %s in %s is %s, expected blob", oid, st.name, objType)
			break
		}
		size, err := strconv.ParseInt(sizeStr, 10, 64)
		if err != nil || size < 0 {
			readErr = fmt.Errorf("l2sync: invalid cat-file size %q for %s", sizeStr, oid)
			break
		}
		buf := make([]byte, size)
		if size > 0 {
			if _, err := io.ReadFull(br, buf); err != nil {
				readErr = fmt.Errorf("l2sync: cat-file read body for %s: %w", oid, err)
				break
			}
		}
		// Consume terminating newline emitted by git cat-file --batch.
		nl, err := br.ReadByte()
		if err != nil || nl != '\n' {
			readErr = fmt.Errorf("l2sync: cat-file missing trailing newline for %s", oid)
			break
		}
		results = append(results, cas.BlobData{
			SHA:  oid,
			Data: buf,
		})
	}

	if readErr != nil {
		// Kill/wait cleanly if reading stopped early.
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		<-writeErrCh
		return nil, readErr
	}

	writeErr := <-writeErrCh
	waitErr := cmd.Wait()
	if writeErr != nil {
		return nil, fmt.Errorf("l2sync: cat-file write: %w", writeErr)
	}
	if waitErr != nil {
		return nil, fmt.Errorf("l2sync: cat-file exit: %w (%s)", waitErr, strings.TrimSpace(stderr.String()))
	}
	return results, nil
}

// EnsureBlobsInCAS hydrates any missing SHAs from repo's bare mirror into store
// using a single batched `git cat-file --batch` call.
func (m *Manager) EnsureBlobsInCAS(ctx context.Context, repo string, store *cas.Store, shas []string) error {
	if store == nil {
		return errors.New("l2sync: CAS store must not be nil")
	}
	missing := store.Missing(shas)
	if len(missing) == 0 {
		return nil
	}
	blobs, err := m.ReadBlobs(ctx, repo, missing)
	if err != nil {
		return err
	}
	for _, b := range blobs {
		if err := store.PutVerified(b.SHA, b.Data); err != nil {
			return fmt.Errorf("l2sync: store blob %s: %w", b.SHA, err)
		}
	}
	return nil
}

// BuildProfileArchive builds a zstd-compressed Sparse Profile Archive for (repo, sha, paths)
// using a single batched `git cat-file --batch` lookup and writes it to w.
func (m *Manager) BuildProfileArchive(ctx context.Context, repo, sha string, paths []string, w io.Writer) error {
	manifest, err := m.TreeManifest(ctx, repo, sha, paths)
	if err != nil {
		return err
	}

	uniqueSet := make(map[string]struct{}, len(manifest.Entries))
	uniqueSHAs := make([]string, 0, len(manifest.Entries))
	for _, e := range manifest.Entries {
		if _, ok := uniqueSet[e.BlobSHA]; ok {
			continue
		}
		uniqueSet[e.BlobSHA] = struct{}{}
		uniqueSHAs = append(uniqueSHAs, e.BlobSHA)
	}

	blobMap := make(map[string][]byte, len(uniqueSHAs))
	if len(uniqueSHAs) > 0 {
		blobs, err := m.ReadBlobs(ctx, repo, uniqueSHAs)
		if err != nil {
			return err
		}
		for _, b := range blobs {
			blobMap[b.SHA] = b.Data
		}
	}

	files := make([]sparse.ArchiveFile, 0, len(manifest.Entries))
	for _, e := range manifest.Entries {
		mode := os.FileMode(0o644)
		if e.Mode == "100755" {
			mode = 0o755
		}
		files = append(files, sparse.ArchiveFile{
			Path:    e.Path,
			Mode:    mode,
			BlobSHA: e.BlobSHA,
			Data:    blobMap[e.BlobSHA],
		})
	}
	return sparse.PackArchive(w, files)
}

// ForwardInfoRefs proxies a Smart HTTP info/refs request directly to the Origin HTTP server.
func (m *Manager) ForwardInfoRefs(ctx context.Context, repo, service, gitProtocol string) (int, string, []byte, error) {
	st, err := m.getRepo(repo)
	if err != nil {
		return 0, "", nil, err
	}
	if !st.isHTTP {
		return 0, "", nil, fmt.Errorf("%w: %s (%s)", ErrOriginUnsupported, st.name, st.originURL)
	}

	u := st.originURL + "/info/refs"
	if service != "" {
		u += "?service=" + url.QueryEscape(service)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return 0, "", nil, err
	}
	if gitProtocol != "" {
		req.Header.Set("Git-Protocol", gitProtocol)
	}
	req.Header.Set("Accept-Encoding", "identity")

	resp, err := m.httpClient.Do(req)
	if err != nil {
		return 0, "", nil, fmt.Errorf("l2sync: forward info/refs to origin: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, "", nil, fmt.Errorf("l2sync: read origin info/refs body: %w", err)
	}
	return resp.StatusCode, resp.Header.Get("Content-Type"), body, nil
}

// WriteThroughPush forwards a `git-receive-pack` POST directly to Origin.
// On 2xx response, it performs a fresh SyncRepo before returning so that the local bare mirror,
// ref cache, and SSE subscribers immediately reflect the pushed commits (strict RYOW).
func (m *Manager) WriteThroughPush(
	ctx context.Context,
	repo string,
	reqBody io.Reader,
	contentType string,
	query string,
	headers http.Header,
) (statusCode int, respContentType string, respBody []byte, err error) {
	st, err := m.getRepo(repo)
	if err != nil {
		return 0, "", nil, err
	}
	if !st.isHTTP {
		return 0, "", nil, fmt.Errorf("%w: %s (%s)", ErrOriginUnsupported, st.name, st.originURL)
	}

	u := st.originURL + "/git-receive-pack"
	if query != "" {
		u += "?" + query
	}
	var bodyReader io.Reader = reqBody
	var contentLen int64 = -1
	if clStr := headers.Get("Content-Length"); clStr != "" {
		if n, parseErr := strconv.ParseInt(clStr, 10, 64); parseErr == nil && n >= 0 {
			contentLen = n
		}
	}
	// Many Smart HTTP CGI backends (including git-http-backend) reject chunked POSTs without
	// an explicit Content-Length. If Content-Length is missing, spool to a temp file so we can
	// supply an exact length without buffering large pushes in memory.
	if contentLen < 0 && reqBody != nil {
		tmp, tmpErr := os.CreateTemp("", "smartgit-push-*.tmp")
		if tmpErr != nil {
			return 0, "", nil, fmt.Errorf("l2sync: create push spool file: %w", tmpErr)
		}
		defer os.Remove(tmp.Name())
		defer tmp.Close()
		n, copyErr := io.Copy(tmp, reqBody)
		if copyErr != nil {
			return 0, "", nil, fmt.Errorf("l2sync: spool push body: %w", copyErr)
		}
		if _, seekErr := tmp.Seek(0, io.SeekStart); seekErr != nil {
			return 0, "", nil, fmt.Errorf("l2sync: seek push spool: %w", seekErr)
		}
		bodyReader = tmp
		contentLen = n
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bodyReader)
	if err != nil {
		return 0, "", nil, err
	}
	if contentLen >= 0 {
		req.ContentLength = contentLen
	}
	if contentType == "" {
		contentType = "application/x-git-receive-pack-request"
	}
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Accept-Encoding", "identity")
	for _, hdr := range []string{"Git-Protocol", "Authorization", "User-Agent", "Content-Encoding"} {
		if v := headers.Get(hdr); v != "" {
			req.Header.Set(hdr, v)
		}
	}

	resp, err := m.httpClient.Do(req)
	if err != nil {
		return 0, "", nil, fmt.Errorf("l2sync: write-through push %s: %w", st.name, err)
	}
	defer resp.Body.Close()

	respBody, err = io.ReadAll(resp.Body)
	if err != nil {
		return 0, "", nil, fmt.Errorf("l2sync: read receive-pack response: %w", err)
	}
	statusCode = resp.StatusCode
	respContentType = resp.Header.Get("Content-Type")

	if statusCode >= 200 && statusCode < 300 {
		// Force a fresh mirror sync strictly AFTER the push succeeded at Origin.
		if syncErr := m.syncStateFresh(ctx, st); syncErr != nil {
			return statusCode, respContentType, respBody, fmt.Errorf("l2sync: post-push sync %s: %w", st.name, syncErr)
		}
	}
	return statusCode, respContentType, respBody, nil
}

// StartPeriodicSync periodically syncs all registered repos until ctx is cancelled.
func (m *Manager) StartPeriodicSync(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				for _, repo := range m.Repos() {
					_ = m.SyncRepo(ctx, repo)
				}
			}
		}
	}()
}

func (m *Manager) runGit(ctx context.Context, dir string, args ...string) error {
	_, err := m.runGitOutput(ctx, dir, args...)
	return err
}

func (m *Manager) runGitOutput(ctx context.Context, dir string, args ...string) ([]byte, error) {
	fullArgs := args
	if dir != "" {
		fullArgs = append([]string{"-C", dir}, args...)
	}
	cmd := exec.CommandContext(ctx, m.gitBin, fullArgs...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return stdout.Bytes(), nil
}

func isHexObjectID(s string) bool {
	if len(s) != 40 && len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

func dirSize(root string) int64 {
	var total int64
	_ = filepath.WalkDir(root, func(_ string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, err := d.Info(); err == nil {
			total += info.Size()
		}
		return nil
	})
	return total
}
