package singleflight

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func assertTmpDirEmpty(t *testing.T, cacheDir string) {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(cacheDir, "tmp"))
	if err != nil {
		t.Fatalf("ReadDir tmp: %v", err)
	}
	if len(entries) != 0 {
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("expected empty tmp dir, found: %v", names)
	}
}

// TC-SF-01 & TC-SF-02:
// 100 concurrent followers request the same key while producer slowly generates 8 MB
// (512 KB every 50 ms):
// - Producer runs exactly 1 time.
// - Followers receive their first chunk BEFORE producer finishes (proving streaming, not buffering).
// - All 100 followers read 8 MB with 100% identical SHA-256.
// - 101st request hits persistent disk cache directly, producer count remains 1.
func TestSingleflight_TC_SF_01_and_02_ConcurrentBroadcastAndCacheHit(t *testing.T) {
	cacheDir := t.TempDir()
	sg, err := NewStreamGroup(cacheDir, 64<<20)
	if err != nil {
		t.Fatalf("NewStreamGroup: %v", err)
	}

	const (
		numFollowers = 100
		chunkSize    = 512 << 10 // 512 KB
		numChunks    = 16        // 16 * 512 KB = 8 MB
		totalSize    = chunkSize * numChunks
		chunkDelay   = 50 * time.Millisecond
		key          = "repo/hot/fetch-pack-v2-8mb"
	)

	// Precompute deterministic 8 MB payload and expected SHA-256.
	chunks := make([][]byte, numChunks)
	expectedHasher := sha256.New()
	for i := 0; i < numChunks; i++ {
		c := make([]byte, chunkSize)
		for j := range c {
			c[j] = byte((i*31 + j*17) & 0xff)
		}
		chunks[i] = c
		expectedHasher.Write(c)
	}
	expectedSHA := hex.EncodeToString(expectedHasher.Sum(nil))

	var producerCalls atomic.Int32
	var producerDoneAt atomic.Int64 // unix nanos when producer finishes last write
	var earlyReaders atomic.Int32   // followers that received data BEFORE producer finished

	producer := func(ctx context.Context, w io.Writer) error {
		producerCalls.Add(1)
		for i := 0; i < numChunks; i++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			if _, err := w.Write(chunks[i]); err != nil {
				return err
			}
			if i < numChunks-1 {
				time.Sleep(chunkDelay)
			}
		}
		producerDoneAt.Store(time.Now().UnixNano())
		return nil
	}

	startGate := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, numFollowers)

	for i := 0; i < numFollowers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-startGate

			rc, _, err := sg.Open(context.Background(), key, producer)
			if err != nil {
				errs <- fmt.Errorf("follower %d Open: %w", id, err)
				return
			}
			defer rc.Close()

			h := sha256.New()
			buf := make([]byte, 32*1024)
			var total int64
			firstChunkRecorded := false

			for {
				n, readErr := rc.Read(buf)
				if n > 0 {
					if !firstChunkRecorded {
						firstChunkRecorded = true
						// If producerDoneAt is still 0 (producer has not finished yet!),
						// this follower demonstrably started receiving data while producer was still running.
						if producerDoneAt.Load() == 0 {
							earlyReaders.Add(1)
						}
					}
					h.Write(buf[:n])
					total += int64(n)
				}
				if readErr == io.EOF {
					break
				}
				if readErr != nil {
					errs <- fmt.Errorf("follower %d Read: %w", id, readErr)
					return
				}
			}

			if total != totalSize {
				errs <- fmt.Errorf("follower %d got %d bytes, want %d", id, total, totalSize)
				return
			}
			gotSHA := hex.EncodeToString(h.Sum(nil))
			if gotSHA != expectedSHA {
				errs <- fmt.Errorf("follower %d sha=%s, want %s", id, gotSHA, expectedSHA)
				return
			}
		}(i)
	}

	close(startGate)
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Fatal(err)
	}

	if calls := producerCalls.Load(); calls != 1 {
		t.Fatalf("producer executed %d times, want 1", calls)
	}
	if early := earlyReaders.Load(); early == 0 {
		t.Fatalf("expected followers to receive data before producer finished, got 0 early readers")
	} else {
		t.Logf("TC-SF-01: %d/%d followers received first chunk before producer completed", early, numFollowers)
	}
	assertTmpDirEmpty(t, cacheDir)

	// TC-SF-02: 101st request hits persistent disk cache directly without invoking producer.
	var out bytes.Buffer
	res, err := sg.DoStream(context.Background(), key, &out, producer)
	if err != nil {
		t.Fatalf("101st DoStream: %v", err)
	}
	if !res.CacheHit {
		t.Fatalf("101st request expected CacheHit=true, got false")
	}
	if res.BytesWritten != totalSize {
		t.Fatalf("101st request BytesWritten=%d, want %d", res.BytesWritten, totalSize)
	}
	if calls := producerCalls.Load(); calls != 1 {
		t.Fatalf("producer calls after 101st request = %d, want 1", calls)
	}
	sum101 := sha256.Sum256(out.Bytes())
	if hex.EncodeToString(sum101[:]) != expectedSHA {
		t.Fatalf("101st request SHA-256 mismatch")
	}

	// Verify persistence across StreamGroup restart on the same cacheDir.
	sg2, err := NewStreamGroup(cacheDir, 64<<20)
	if err != nil {
		t.Fatalf("NewStreamGroup reopen: %v", err)
	}
	var out2 bytes.Buffer
	res2, err := sg2.DoStream(context.Background(), key, &out2, producer)
	if err != nil {
		t.Fatalf("reopened DoStream: %v", err)
	}
	if !res2.CacheHit || producerCalls.Load() != 1 {
		t.Fatalf("expected reopened StreamGroup cache hit without producer call; hit=%v calls=%d",
			res2.CacheHit, producerCalls.Load())
	}
}

// TC-SF-03: Producer fails mid-stream -> all waiting followers receive error without deadlock,
// temp file is cleaned up, and the next request retries and succeeds.
func TestSingleflight_TC_SF_03_ErrorPropagationAndRetryRecovery(t *testing.T) {
	cacheDir := t.TempDir()
	sg, err := NewStreamGroup(cacheDir, 16<<20)
	if err != nil {
		t.Fatalf("NewStreamGroup: %v", err)
	}

	const key = "repo/flaky/pack"
	errBoom := errors.New("upstream I/O reset")
	var attempt atomic.Int32
	goodPayload := bytes.Repeat([]byte("recovered-pack-data-"), 4096)

	producer := func(ctx context.Context, w io.Writer) error {
		cur := attempt.Add(1)
		if cur == 1 {
			// Write halfway, pause briefly so followers attach and read partial data, then fail.
			if _, err := w.Write(bytes.Repeat([]byte("partial"), 1024)); err != nil {
				return err
			}
			time.Sleep(80 * time.Millisecond)
			return errBoom
		}
		_, err := w.Write(goodPayload)
		return err
	}

	const numFollowers = 32
	startGate := make(chan struct{})
	var wg sync.WaitGroup
	gotErrs := make(chan error, numFollowers)

	for i := 0; i < numFollowers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startGate
			_, err := sg.DoStream(context.Background(), key, io.Discard, producer)
			gotErrs <- err
		}()
	}

	close(startGate)

	doneCh := make(chan struct{})
	go func() {
		wg.Wait()
		close(doneCh)
	}()

	select {
	case <-doneCh:
	case <-time.After(5 * time.Second):
		t.Fatal("deadlock/hang: followers did not unblock after producer failure")
	}
	close(gotErrs)

	for err := range gotErrs {
		if !errors.Is(err, errBoom) {
			t.Fatalf("expected errBoom from failed flight, got %v", err)
		}
	}

	// Temp file MUST be cleaned up and key must NOT be cached.
	assertTmpDirEmpty(t, cacheDir)
	if sg.Has(key) {
		t.Fatalf("failed flight must not populate cache")
	}

	// Retry must trigger producer attempt #2 and succeed.
	var retryOut bytes.Buffer
	res, err := sg.DoStream(context.Background(), key, &retryOut, producer)
	if err != nil {
		t.Fatalf("retry DoStream failed: %v", err)
	}
	if res.CacheHit {
		t.Fatalf("retry should invoke producer, not hit cache")
	}
	if !bytes.Equal(retryOut.Bytes(), goodPayload) {
		t.Fatalf("retry payload mismatch")
	}
	if attempt.Load() != 2 {
		t.Fatalf("expected 2 total producer attempts, got %d", attempt.Load())
	}
	assertTmpDirEmpty(t, cacheDir)
}

func TestSingleflight_LRUDiskEviction(t *testing.T) {
	cacheDir := t.TempDir()
	// Allow only 2 MB in persistent disk cache.
	sg, err := NewStreamGroup(cacheDir, 2<<20)
	if err != nil {
		t.Fatalf("NewStreamGroup: %v", err)
	}

	blob := make([]byte, 1<<20) // 1 MB each
	for i := 0; i < 3; i++ {
		key := fmt.Sprintf("key-%d", i)
		_, err := sg.DoStream(context.Background(), key, io.Discard, func(ctx context.Context, w io.Writer) error {
			_, err := w.Write(blob)
			return err
		})
		if err != nil {
			t.Fatalf("DoStream %s: %v", key, err)
		}
	}

	if sg.Has("key-0") {
		t.Fatalf("expected oldest key-0 to be evicted by LRU")
	}
	if !sg.Has("key-1") || !sg.Has("key-2") {
		t.Fatalf("expected key-1 and key-2 to remain cached")
	}
	stats := sg.Stats()
	if stats.CachedBytes > 2<<20 {
		t.Fatalf("CachedBytes=%d exceeds maxBytes 2MB", stats.CachedBytes)
	}
}

func TestSingleflight_FollowerContextCancelDoesNotKillOtherFollowers(t *testing.T) {
	cacheDir := t.TempDir()
	sg, err := NewStreamGroup(cacheDir, 8<<20)
	if err != nil {
		t.Fatalf("NewStreamGroup: %v", err)
	}

	const key = "shared-cancel-key"
	payload := bytes.Repeat([]byte("keep-alive-stream-"), 1024)

	bothAttached := make(chan struct{})
	var producerRuns atomic.Int32
	producer := func(ctx context.Context, w io.Writer) error {
		producerRuns.Add(1)
		if _, err := w.Write(payload[:100]); err != nil {
			return err
		}
		<-bothAttached
		time.Sleep(40 * time.Millisecond)
		if err := ctx.Err(); err != nil {
			return err
		}
		_, err := w.Write(payload[100:])
		return err
	}

	ctx1, cancel1 := context.WithCancel(context.Background())
	rc1, _, err := sg.Open(ctx1, key, producer)
	if err != nil {
		t.Fatalf("Open 1: %v", err)
	}
	rc2, res2, err := sg.Open(context.Background(), key, producer)
	if err != nil {
		t.Fatalf("Open 2: %v", err)
	}
	if !res2.Shared {
		t.Fatalf("expected second caller to share flight")
	}

	// Cancel and close caller 1 before producer completes.
	cancel1()
	_ = rc1.Close()
	close(bothAttached)

	got2, err := io.ReadAll(rc2)
	_ = rc2.Close()
	if err != nil {
		t.Fatalf("follower 2 should succeed despite follower 1 cancelling, got: %v", err)
	}
	if !bytes.Equal(got2, payload) {
		t.Fatalf("follower 2 payload mismatch")
	}
	if producerRuns.Load() != 1 {
		t.Fatalf("expected 1 producer run, got %d", producerRuns.Load())
	}
}
