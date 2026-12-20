package singleflight

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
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

// ProducerFunc streams bytes for a key into w.
type ProducerFunc func(ctx context.Context, w io.Writer) error

// Result describes how a StreamGroup request was satisfied.
type Result struct {
	BytesWritten int64
	CacheHit     bool
	Shared       bool
}

// Stats reports observability counters for a StreamGroup.
type Stats struct {
	CacheHits       int64
	LeaderFlights   int64
	SharedFollowers int64
	CachedEntries   int
	CachedBytes     int64
	Inflight        int
}

type cacheEntry struct {
	keyHash    string
	path       string
	size       int64
	lastSeq    int64
	lastAccess time.Time
}

type flight struct {
	key       string
	keyHash   string
	tmpPath   string
	finalPath string

	ctx    context.Context
	cancel context.CancelFunc

	mu         sync.Mutex
	cond       *sync.Cond
	written    int64
	done       bool
	err        error
	promoted   bool
	cancelled  bool
	file       *os.File
	readers    int
	fileClosed bool
}

func (f *flight) releaseReaderLocked() {
	f.readers--
	if f.readers == 0 {
		if !f.done && !f.cancelled {
			f.cancelled = true
			f.cancel()
		}
		if f.done && !f.fileClosed {
			_ = f.file.Close()
			f.fileClosed = true
		}
	}
}

// StreamGroup implements a file-backed Leader-Follower Tee Broadcast Singleflight Cache.
//
// Concurrent requests for the same key share a single Producer execution writing to a
// backing temp file in cacheDir. Followers stream concurrently from offset 0 in O(1)
// memory as chunks arrive via sync.Cond broadcasts, without waiting for the Producer to
// finish. On success, the file is atomically promoted into a persistent LRU disk cache.
// On error, the error is broadcast to all followers, the temp file is removed, and
// subsequent calls for the same key retry cleanly.
type StreamGroup struct {
	cacheDir   string
	entriesDir string
	tmpDir     string
	maxBytes   int64

	mu         sync.Mutex
	flights    map[string]*flight
	cache      map[string]*cacheEntry // keyed by keyHash
	totalBytes int64
	seq        int64

	flightSeq atomic.Uint64

	cacheHits       atomic.Int64
	leaderFlights   atomic.Int64
	sharedFollowers atomic.Int64
}

// NewStreamGroup initializes a StreamGroup backed by cacheDir with an LRU disk limit of maxBytes.
// If maxBytes <= 0, the disk cache has no size cap.
func NewStreamGroup(cacheDir string, maxBytes int64) (*StreamGroup, error) {
	if strings.TrimSpace(cacheDir) == "" {
		return nil, errors.New("singleflight: cacheDir must not be empty")
	}
	absDir, err := filepath.Abs(cacheDir)
	if err != nil {
		return nil, fmt.Errorf("singleflight: resolve cacheDir: %w", err)
	}
	entriesDir := filepath.Join(absDir, "entries")
	tmpDir := filepath.Join(absDir, "tmp")

	if err := os.MkdirAll(entriesDir, 0755); err != nil {
		return nil, fmt.Errorf("singleflight: mkdir entries: %w", err)
	}
	if err := os.MkdirAll(tmpDir, 0755); err != nil {
		return nil, fmt.Errorf("singleflight: mkdir tmp: %w", err)
	}

	// Clean stale temp files from prior runs.
	if items, err := os.ReadDir(tmpDir); err == nil {
		for _, it := range items {
			_ = os.RemoveAll(filepath.Join(tmpDir, it.Name()))
		}
	}

	g := &StreamGroup{
		cacheDir:   absDir,
		entriesDir: entriesDir,
		tmpDir:     tmpDir,
		maxBytes:   maxBytes,
		flights:    make(map[string]*flight),
		cache:      make(map[string]*cacheEntry),
	}

	if err := g.scanExistingCache(); err != nil {
		return nil, err
	}
	return g, nil
}

func (g *StreamGroup) scanExistingCache() error {
	dirEntries, err := os.ReadDir(g.entriesDir)
	if err != nil {
		return fmt.Errorf("singleflight: scan entries: %w", err)
	}
	type item struct {
		keyHash string
		path    string
		size    int64
		modTime time.Time
	}
	var items []item
	for _, de := range dirEntries {
		if de.IsDir() {
			continue
		}
		info, err := de.Info()
		if err != nil {
			continue
		}
		items = append(items, item{
			keyHash: de.Name(),
			path:    filepath.Join(g.entriesDir, de.Name()),
			size:    info.Size(),
			modTime: info.ModTime(),
		})
	}
	sort.Slice(items, func(i, j int) bool {
		if !items[i].modTime.Equal(items[j].modTime) {
			return items[i].modTime.Before(items[j].modTime)
		}
		return items[i].keyHash < items[j].keyHash
	})

	for _, it := range items {
		g.seq++
		g.cache[it.keyHash] = &cacheEntry{
			keyHash:    it.keyHash,
			path:       it.path,
			size:       it.size,
			lastSeq:    g.seq,
			lastAccess: it.modTime,
		}
		g.totalBytes += it.size
	}
	g.evictLRULocked("")
	return nil
}

func hashKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

// Open returns a streaming io.ReadCloser for key.
//
// If key is in the persistent disk cache, it opens the cached file immediately (CacheHit=true).
// If another caller is currently producing key, Open attaches as a Follower (Shared=true) and
// streams from offset 0 concurrently while the Producer is still writing.
// Otherwise, Open starts a single Producer goroutine writing to a temp file and returns a
// reader for it (Shared=false, CacheHit=false).
func (g *StreamGroup) Open(ctx context.Context, key string, producer ProducerFunc) (io.ReadCloser, Result, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, Result{}, err
	}
	if producer == nil {
		return nil, Result{}, errors.New("singleflight: producer must not be nil")
	}

	kh := hashKey(key)

	g.mu.Lock()

	// 1. Check persistent disk cache first.
	if entry, ok := g.cache[kh]; ok {
		file, err := os.Open(entry.path)
		if err == nil {
			g.seq++
			entry.lastSeq = g.seq
			entry.lastAccess = time.Now()
			g.mu.Unlock()
			g.cacheHits.Add(1)
			return &ctxFileReader{ctx: ctx, f: file}, Result{CacheHit: true}, nil
		}
		// Entry file was removed externally; purge stale metadata.
		g.totalBytes -= entry.size
		delete(g.cache, kh)
	}

	// 2. Check for an active in-flight producer.
	if f, ok := g.flights[key]; ok {
		f.mu.Lock()
		if !f.done && !f.cancelled {
			f.readers++
			f.mu.Unlock()
			g.mu.Unlock()
			g.sharedFollowers.Add(1)
			return newFlightReader(ctx, f), Result{Shared: true}, nil
		}
		f.mu.Unlock()
	}

	// 3. Start a new flight as Leader.
	fid := g.flightSeq.Add(1)
	tmpPath := filepath.Join(g.tmpDir, kh+"-"+strconv.FormatUint(fid, 10)+".tmp")
	finalPath := filepath.Join(g.entriesDir, kh)

	file, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		g.mu.Unlock()
		return nil, Result{}, fmt.Errorf("singleflight: create backing temp file: %w", err)
	}

	flightCtx, cancel := context.WithCancel(context.Background())
	f := &flight{
		key:       key,
		keyHash:   kh,
		tmpPath:   tmpPath,
		finalPath: finalPath,
		ctx:       flightCtx,
		cancel:    cancel,
		file:      file,
		readers:   1, // owned by the returned leader flightReader
	}
	f.cond = sync.NewCond(&f.mu)
	g.flights[key] = f
	g.mu.Unlock()

	g.leaderFlights.Add(1)
	go g.runProducer(f, producer)

	return newFlightReader(ctx, f), Result{}, nil
}

// DoStream streams key directly into dst using an O(1) 32 KB copy buffer.
func (g *StreamGroup) DoStream(ctx context.Context, key string, dst io.Writer, producer ProducerFunc) (Result, error) {
	rc, res, err := g.Open(ctx, key, producer)
	if err != nil {
		return res, err
	}
	defer rc.Close()

	buf := make([]byte, 32*1024)
	n, copyErr := io.CopyBuffer(dst, rc, buf)
	res.BytesWritten = n
	return res, copyErr
}

// Has reports whether key currently exists in the persistent disk cache.
func (g *StreamGroup) Has(key string) bool {
	kh := hashKey(key)
	g.mu.Lock()
	entry, ok := g.cache[kh]
	g.mu.Unlock()
	if !ok {
		return false
	}
	_, err := os.Stat(entry.path)
	return err == nil
}

// Invalidate removes key from the persistent disk cache if present.
func (g *StreamGroup) Invalidate(key string) error {
	kh := hashKey(key)
	g.mu.Lock()
	entry, ok := g.cache[kh]
	if ok {
		delete(g.cache, kh)
		g.totalBytes -= entry.size
	}
	g.mu.Unlock()
	if !ok {
		return nil
	}
	if err := os.Remove(entry.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// Stats returns a point-in-time snapshot of StreamGroup metrics.
func (g *StreamGroup) Stats() Stats {
	g.mu.Lock()
	cachedEntries := len(g.cache)
	cachedBytes := g.totalBytes
	inflight := len(g.flights)
	g.mu.Unlock()
	return Stats{
		CacheHits:       g.cacheHits.Load(),
		LeaderFlights:   g.leaderFlights.Load(),
		SharedFollowers: g.sharedFollowers.Load(),
		CachedEntries:   cachedEntries,
		CachedBytes:     cachedBytes,
		Inflight:        inflight,
	}
}

type producerWriter struct {
	f      *flight
	offset int64
}

func (pw *producerWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	n, err := pw.f.file.WriteAt(p, pw.offset)
	if n > 0 {
		pw.offset += int64(n)
		pw.f.mu.Lock()
		pw.f.written = pw.offset
		pw.f.cond.Broadcast()
		pw.f.mu.Unlock()
	}
	return n, err
}

func (g *StreamGroup) runProducer(f *flight, producer ProducerFunc) {
	pw := &producerWriter{f: f}
	var prodErr error
	func() {
		defer func() {
			if rec := recover(); rec != nil {
				prodErr = fmt.Errorf("singleflight: producer panic: %v", rec)
			}
		}()
		prodErr = producer(f.ctx, pw)
	}()

	if prodErr == nil && f.ctx.Err() != nil {
		prodErr = f.ctx.Err()
	}

	if prodErr != nil {
		g.failFlight(f, prodErr)
		return
	}

	// Atomically promote temp file into persistent cache directory.
	if err := os.Rename(f.tmpPath, f.finalPath); err != nil {
		g.failFlight(f, fmt.Errorf("singleflight: promote cache file: %w", err))
		return
	}

	// Update cache index and remove active flight BEFORE broadcasting EOF so the
	// very next caller after any follower finishes immediately hits the disk cache.
	g.mu.Lock()
	g.recordCacheEntryLocked(f.keyHash, f.finalPath, pw.offset)
	if g.flights[f.key] == f {
		delete(g.flights, f.key)
	}
	g.mu.Unlock()

	f.mu.Lock()
	f.promoted = true
	f.done = true
	if f.readers == 0 && !f.fileClosed {
		_ = f.file.Close()
		f.fileClosed = true
	}
	f.cond.Broadcast()
	f.mu.Unlock()
}

func (g *StreamGroup) failFlight(f *flight, err error) {
	// Remove backing temp file and clear active flight BEFORE broadcasting error
	// so callers observing the error see a clean temp dir and can immediately retry.
	_ = os.Remove(f.tmpPath)

	g.mu.Lock()
	if g.flights[f.key] == f {
		delete(g.flights, f.key)
	}
	g.mu.Unlock()

	f.mu.Lock()
	f.err = err
	f.done = true
	if f.readers == 0 && !f.fileClosed {
		_ = f.file.Close()
		f.fileClosed = true
	}
	f.cond.Broadcast()
	f.mu.Unlock()
}

func (g *StreamGroup) recordCacheEntryLocked(keyHash, path string, size int64) {
	if old, ok := g.cache[keyHash]; ok {
		g.totalBytes -= old.size
	}
	// If single item exceeds configured maxBytes, evict it from disk cache rather than
	// violating maxBytes (active followers continue reading via their open file inode).
	if g.maxBytes > 0 && size > g.maxBytes {
		delete(g.cache, keyHash)
		_ = os.Remove(path)
		return
	}

	g.seq++
	g.cache[keyHash] = &cacheEntry{
		keyHash:    keyHash,
		path:       path,
		size:       size,
		lastSeq:    g.seq,
		lastAccess: time.Now(),
	}
	g.totalBytes += size
	g.evictLRULocked(keyHash)
}

func (g *StreamGroup) evictLRULocked(protectKeyHash string) {
	if g.maxBytes <= 0 || g.totalBytes <= g.maxBytes {
		return
	}
	candidates := make([]*cacheEntry, 0, len(g.cache))
	for kh, e := range g.cache {
		if kh == protectKeyHash {
			continue
		}
		candidates = append(candidates, e)
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].lastSeq != candidates[j].lastSeq {
			return candidates[i].lastSeq < candidates[j].lastSeq
		}
		return candidates[i].keyHash < candidates[j].keyHash
	})

	for _, e := range candidates {
		if g.totalBytes <= g.maxBytes {
			break
		}
		_ = os.Remove(e.path)
		delete(g.cache, e.keyHash)
		g.totalBytes -= e.size
	}
}

type flightReader struct {
	ctx        context.Context
	flight     *flight
	offset     int64
	closed     bool
	stopCancel func() bool
}

func newFlightReader(ctx context.Context, f *flight) *flightReader {
	r := &flightReader{
		ctx:    ctx,
		flight: f,
	}
	if ctx.Done() != nil {
		r.stopCancel = context.AfterFunc(ctx, func() {
			f.mu.Lock()
			f.cond.Broadcast()
			f.mu.Unlock()
		})
	}
	return r
}

func (r *flightReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	f := r.flight

	f.mu.Lock()
	for {
		if r.closed {
			f.mu.Unlock()
			return 0, io.ErrClosedPipe
		}
		if err := r.ctx.Err(); err != nil {
			f.mu.Unlock()
			return 0, err
		}
		if f.err != nil {
			err := f.err
			f.mu.Unlock()
			return 0, err
		}
		if r.offset < f.written {
			avail := f.written - r.offset
			toRead := int64(len(p))
			if toRead > avail {
				toRead = avail
			}
			// Pin f.file while performing ReadAt outside f.mu.
			f.readers++
			offset := r.offset
			f.mu.Unlock()

			n, err := f.file.ReadAt(p[:toRead], offset)

			f.mu.Lock()
			f.releaseReaderLocked()
			f.mu.Unlock()

			if n > 0 {
				r.offset += int64(n)
				return n, nil
			}
			if err != nil {
				return 0, err
			}
			f.mu.Lock()
			continue
		}
		if f.done {
			f.mu.Unlock()
			return 0, io.EOF
		}
		f.cond.Wait()
	}
}

func (r *flightReader) Close() error {
	if r.stopCancel != nil {
		r.stopCancel()
	}
	f := r.flight
	f.mu.Lock()
	if r.closed {
		f.mu.Unlock()
		return nil
	}
	r.closed = true
	f.releaseReaderLocked()
	f.cond.Broadcast()
	f.mu.Unlock()
	return nil
}

type ctxFileReader struct {
	ctx context.Context
	f   *os.File
}

func (c *ctxFileReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.f.Read(p)
}

func (c *ctxFileReader) Close() error {
	return c.f.Close()
}
