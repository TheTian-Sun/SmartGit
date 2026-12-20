package cas

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const blobFilePerm os.FileMode = 0444

// Options configures a CAS Store.
type Options struct {
	HashMode HashMode
}

// BlobInfo describes a blob currently stored in the CAS.
type BlobInfo struct {
	SHA        string
	Size       int64
	Path       string
	LastAccess time.Time
}

// EvictStats summarizes the result of an EvictToLimit invocation.
type EvictStats struct {
	EvictedCount   int
	EvictedBytes   int64
	PinnedCount    int
	RemainingCount int
	RemainingBytes int64
}

type blobMeta struct {
	sha        string
	size       int64
	lastSeq    int64
	lastAccess time.Time
}

// Store is a thread-safe, persistent local Content-Addressable Blob Store.
// Blobs are stored under <root>/blobs/<sha[:2]>/<sha> with strict 0444 permissions.
type Store struct {
	root     string
	blobsDir string
	tmpDir   string
	hashMode HashMode

	mu         sync.RWMutex
	blobs      map[string]*blobMeta
	totalBytes int64
	seq        int64

	// Lease tracking: leaseID -> set of SHAs, and sha -> active lease count.
	leases   map[string][]string
	pinned   map[string]int
	leaseSeq atomic.Uint64
}

// NewStore opens or creates a persistent CAS Store at root using HashModeGitSHA1.
func NewStore(root string) (*Store, error) {
	return NewStoreWithOptions(root, Options{HashMode: HashModeGitSHA1})
}

// NewStoreWithOptions opens or creates a persistent CAS Store at root with opts.
func NewStoreWithOptions(root string, opts Options) (*Store, error) {
	if strings.TrimSpace(root) == "" {
		return nil, errors.New("cas: root directory must not be empty")
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Errorf("cas: resolve root: %w", err)
	}
	blobsDir := filepath.Join(absRoot, "blobs")
	tmpDir := filepath.Join(absRoot, "tmp")

	if err := os.MkdirAll(blobsDir, 0755); err != nil {
		return nil, fmt.Errorf("cas: mkdir blobs: %w", err)
	}
	if err := os.MkdirAll(tmpDir, 0755); err != nil {
		return nil, fmt.Errorf("cas: mkdir tmp: %w", err)
	}

	s := &Store{
		root:     absRoot,
		blobsDir: blobsDir,
		tmpDir:   tmpDir,
		hashMode: opts.HashMode,
		blobs:    make(map[string]*blobMeta),
		leases:   make(map[string][]string),
		pinned:   make(map[string]int),
	}

	// Clean any leftover temp files from prior crashes.
	if entries, err := os.ReadDir(tmpDir); err == nil {
		for _, e := range entries {
			_ = os.RemoveAll(filepath.Join(tmpDir, e.Name()))
		}
	}

	if err := s.scanExisting(); err != nil {
		return nil, err
	}
	return s, nil
}

// Root returns the absolute root path of the store.
func (s *Store) Root() string { return s.root }

// HashMode returns the HashMode configured for this store.
func (s *Store) HashMode() HashMode { return s.hashMode }

func (s *Store) scanExisting() error {
	type found struct {
		sha     string
		size    int64
		modTime time.Time
	}
	var items []found
	wantLen := s.hashMode.ExpectedHexLen()

	err := filepath.WalkDir(s.blobsDir, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		name := d.Name()
		if len(name) != wantLen || !isLowerHex(name) {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		items = append(items, found{
			sha:     name,
			size:    info.Size(),
			modTime: info.ModTime(),
		})
		return nil
	})
	if err != nil {
		return fmt.Errorf("cas: scan existing blobs: %w", err)
	}

	sort.Slice(items, func(i, j int) bool {
		if !items[i].modTime.Equal(items[j].modTime) {
			return items[i].modTime.Before(items[j].modTime)
		}
		return items[i].sha < items[j].sha
	})

	for _, it := range items {
		s.seq++
		s.blobs[it.sha] = &blobMeta{
			sha:        it.sha,
			size:       it.size,
			lastSeq:    s.seq,
			lastAccess: it.modTime,
		}
		s.totalBytes += it.size
	}
	return nil
}

func (s *Store) blobPathUnsafe(sha string) string {
	return filepath.Join(s.blobsDir, sha[:2], sha)
}

// BlobPath validates sha and returns its canonical path inside the CAS.
func (s *Store) BlobPath(sha string) (string, error) {
	norm, err := ValidateSHA(s.hashMode, sha)
	if err != nil {
		return "", err
	}
	return s.blobPathUnsafe(norm), nil
}

// Put hashes data using the store's HashMode, persists it atomically with 0444 permissions,
// and returns the computed hex digest.
func (s *Store) Put(data []byte) (string, error) {
	sha := ComputeHash(s.hashMode, data)
	if err := s.putAtomic(sha, data); err != nil {
		return "", err
	}
	return sha, nil
}

// PutVerified verifies that data hashes to expectedSHA before persisting it atomically
// with 0444 permissions. On hash mismatch, ErrHashMismatch is returned and no temp files remain.
func (s *Store) PutVerified(expectedSHA string, data []byte) error {
	norm, err := ValidateSHA(s.hashMode, expectedSHA)
	if err != nil {
		return err
	}
	actual := ComputeHash(s.hashMode, data)
	if actual != norm {
		return fmt.Errorf("%w: expected %s, got %s", ErrHashMismatch, norm, actual)
	}
	return s.putAtomic(norm, data)
}

// PutVerifiedReader streams content from r into a temporary file while verifying its digest
// against expectedSHA. On mismatch or I/O error, the temporary file is removed.
func (s *Store) PutVerifiedReader(expectedSHA string, r io.Reader) error {
	norm, err := ValidateSHA(s.hashMode, expectedSHA)
	if err != nil {
		return err
	}
	if s.HashMode() == HashModeGitSHA1 {
		// Git blob header requires knowing the exact content length upfront.
		data, err := io.ReadAll(r)
		if err != nil {
			return fmt.Errorf("cas: read blob: %w", err)
		}
		return s.PutVerified(norm, data)
	}

	tmpFile, err := os.CreateTemp(s.tmpDir, "blob-*.tmp")
	if err != nil {
		return fmt.Errorf("cas: create temp: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	h := newRawHasher(s.hashMode)
	n, err := io.Copy(io.MultiWriter(tmpFile, h), r)
	if closeErr := tmpFile.Close(); err == nil && closeErr != nil {
		err = closeErr
	}
	if err != nil {
		return fmt.Errorf("cas: write temp blob: %w", err)
	}

	actual := fmt.Sprintf("%x", h.Sum(nil))
	if actual != norm {
		return fmt.Errorf("%w: expected %s, got %s", ErrHashMismatch, norm, actual)
	}

	if err := os.Chmod(tmpPath, blobFilePerm); err != nil {
		return fmt.Errorf("cas: chmod temp blob: %w", err)
	}

	if err := s.commitTempFile(norm, tmpPath, n); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func (s *Store) putAtomic(sha string, data []byte) error {
	// Fast path: if already present, touch LRU and return immediately.
	s.mu.Lock()
	if meta, ok := s.blobs[sha]; ok {
		if _, err := os.Stat(s.blobPathUnsafe(sha)); err == nil {
			s.touchLocked(meta)
			s.mu.Unlock()
			return nil
		}
		// File vanished externally; clean metadata and re-store.
		s.totalBytes -= meta.size
		delete(s.blobs, sha)
	}
	s.mu.Unlock()

	tmpFile, err := os.CreateTemp(s.tmpDir, "blob-*.tmp")
	if err != nil {
		return fmt.Errorf("cas: create temp: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if len(data) > 0 {
		if _, err := tmpFile.Write(data); err != nil {
			_ = tmpFile.Close()
			return fmt.Errorf("cas: write temp blob: %w", err)
		}
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("cas: close temp blob: %w", err)
	}
	if err := os.Chmod(tmpPath, blobFilePerm); err != nil {
		return fmt.Errorf("cas: chmod temp blob: %w", err)
	}

	if err := s.commitTempFile(sha, tmpPath, int64(len(data))); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func (s *Store) commitTempFile(sha, tmpPath string, size int64) error {
	finalPath := s.blobPathUnsafe(sha)
	shardDir := filepath.Dir(finalPath)
	if err := os.MkdirAll(shardDir, 0755); err != nil {
		return fmt.Errorf("cas: mkdir shard: %w", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// Prefer atomic hardlink + remove temp so an existing identical inode
	// (which may already be hardlinked into read-only workspaces) is preserved.
	if err := os.Link(tmpPath, finalPath); err != nil {
		if errors.Is(err, os.ErrExist) {
			_ = os.Remove(tmpPath)
		} else {
			// Fallback to atomic rename if filesystem does not support hardlinks.
			if renameErr := os.Rename(tmpPath, finalPath); renameErr != nil {
				return fmt.Errorf("cas: commit blob: %w", renameErr)
			}
		}
	} else {
		_ = os.Remove(tmpPath)
	}

	if meta, ok := s.blobs[sha]; ok {
		s.totalBytes -= meta.size
		meta.size = size
		s.totalBytes += size
		s.touchLocked(meta)
	} else {
		s.seq++
		s.blobs[sha] = &blobMeta{
			sha:        sha,
			size:       size,
			lastSeq:    s.seq,
			lastAccess: time.Now(),
		}
		s.totalBytes += size
	}
	return nil
}

func (s *Store) touchLocked(meta *blobMeta) {
	s.seq++
	meta.lastSeq = s.seq
	meta.lastAccess = time.Now()
}

// Has reports whether sha is present in the store.
func (s *Store) Has(sha string) bool {
	norm, err := ValidateSHA(s.hashMode, sha)
	if err != nil {
		return false
	}
	s.mu.RLock()
	_, ok := s.blobs[norm]
	s.mu.RUnlock()
	if !ok {
		return false
	}
	_, err = os.Stat(s.blobPathUnsafe(norm))
	return err == nil
}

// Missing filters shas and returns the unique SHAs not currently present in the store,
// preserving first-seen order.
func (s *Store) Missing(shas []string) []string {
	seen := make(map[string]struct{}, len(shas))
	var missing []string
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, raw := range shas {
		norm, err := ValidateSHA(s.hashMode, raw)
		if err != nil {
			continue
		}
		if _, dup := seen[norm]; dup {
			continue
		}
		seen[norm] = struct{}{}
		if _, ok := s.blobs[norm]; !ok {
			missing = append(missing, norm)
		}
	}
	return missing
}

// Get reads the full content of sha from the store and updates its LRU access order.
func (s *Store) Get(sha string) ([]byte, error) {
	norm, err := ValidateSHA(s.hashMode, sha)
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	meta, ok := s.blobs[norm]
	if !ok {
		s.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrNotFound, norm)
	}
	s.touchLocked(meta)
	path := s.blobPathUnsafe(norm)
	data, err := os.ReadFile(path)
	s.mu.Unlock()

	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", ErrNotFound, norm)
		}
		return nil, fmt.Errorf("cas: read blob %s: %w", norm, err)
	}
	return data, nil
}

// Open opens a read-only file handle to the blob and updates its LRU access order.
func (s *Store) Open(sha string) (*os.File, error) {
	norm, err := ValidateSHA(s.hashMode, sha)
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	meta, ok := s.blobs[norm]
	if !ok {
		s.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrNotFound, norm)
	}
	s.touchLocked(meta)
	f, err := os.Open(s.blobPathUnsafe(norm))
	s.mu.Unlock()

	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", ErrNotFound, norm)
		}
		return nil, fmt.Errorf("cas: open blob %s: %w", norm, err)
	}
	return f, nil
}

// Stat returns metadata for a stored blob without modifying its LRU position.
func (s *Store) Stat(sha string) (BlobInfo, error) {
	norm, err := ValidateSHA(s.hashMode, sha)
	if err != nil {
		return BlobInfo{}, err
	}
	s.mu.RLock()
	meta, ok := s.blobs[norm]
	if !ok {
		s.mu.RUnlock()
		return BlobInfo{}, fmt.Errorf("%w: %s", ErrNotFound, norm)
	}
	info := BlobInfo{
		SHA:        meta.sha,
		Size:       meta.size,
		Path:       s.blobPathUnsafe(norm),
		LastAccess: meta.lastAccess,
	}
	s.mu.RUnlock()
	return info, nil
}

// TotalSize returns the total size in bytes of all tracked blobs in the store.
func (s *Store) TotalSize() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.totalBytes
}

// BlobCount returns the number of blobs currently stored.
func (s *Store) BlobCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.blobs)
}

// AcquireLease pins the specified SHAs against LRU eviction until ReleaseLease is called.
// It intentionally does not alter LRU access recency so leased blobs retain their true age
// once released.
func (s *Store) AcquireLease(shas []string) string {
	id := "lease-" + strconv.FormatUint(s.leaseSeq.Add(1), 10)
	unique := make([]string, 0, len(shas))
	seen := make(map[string]struct{}, len(shas))
	for _, raw := range shas {
		norm, err := ValidateSHA(s.hashMode, raw)
		if err != nil {
			continue
		}
		if _, dup := seen[norm]; dup {
			continue
		}
		seen[norm] = struct{}{}
		unique = append(unique, norm)
	}

	s.mu.Lock()
	s.leases[id] = unique
	for _, sha := range unique {
		s.pinned[sha]++
	}
	s.mu.Unlock()
	return id
}

// ReleaseLease releases a previously acquired lease. Calling ReleaseLease multiple times
// or with an unknown leaseID is a safe no-op.
func (s *Store) ReleaseLease(leaseID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	shas, ok := s.leases[leaseID]
	if !ok {
		return
	}
	delete(s.leases, leaseID)
	for _, sha := range shas {
		if c := s.pinned[sha]; c <= 1 {
			delete(s.pinned, sha)
		} else {
			s.pinned[sha] = c - 1
		}
	}
}

// EvictToLimit evicts the least-recently-used unleased blobs until total store size
// is <= maxBytes (or no unleased blobs remain). Blobs held by an active lease are
// never evicted.
func (s *Store) EvictToLimit(maxBytes int64) (EvictStats, error) {
	if maxBytes < 0 {
		maxBytes = 0
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	stats := EvictStats{
		PinnedCount:    len(s.pinned),
		RemainingCount: len(s.blobs),
		RemainingBytes: s.totalBytes,
	}
	if s.totalBytes <= maxBytes {
		return stats, nil
	}

	candidates := make([]*blobMeta, 0, len(s.blobs))
	for sha, meta := range s.blobs {
		if s.pinned[sha] > 0 {
			continue
		}
		candidates = append(candidates, meta)
	}

	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].lastSeq != candidates[j].lastSeq {
			return candidates[i].lastSeq < candidates[j].lastSeq
		}
		return candidates[i].sha < candidates[j].sha
	})

	var firstErr error
	for _, meta := range candidates {
		if s.totalBytes <= maxBytes {
			break
		}
		path := s.blobPathUnsafe(meta.sha)
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			// Attempt chmod fallback on platforms requiring write permission to unlink.
			_ = os.Chmod(path, 0644)
			if retryErr := os.Remove(path); retryErr != nil && !errors.Is(retryErr, os.ErrNotExist) {
				if firstErr == nil {
					firstErr = fmt.Errorf("cas: remove blob %s: %w", meta.sha, retryErr)
				}
				continue
			}
		}
		delete(s.blobs, meta.sha)
		s.totalBytes -= meta.size
		stats.EvictedCount++
		stats.EvictedBytes += meta.size
	}

	stats.RemainingCount = len(s.blobs)
	stats.RemainingBytes = s.totalBytes
	return stats, firstErr
}
