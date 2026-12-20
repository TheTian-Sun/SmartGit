package qos

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const mb = 1024 * 1024

// TC-QOS-01: P2 saturating bandwidth -> P0 reclaims guaranteed 25% (>= 4.5 MB/s out of 20 MB/s)
// and single 100 KB P0 request finishes in < 100ms without starvation.
func TestTC_QOS_01_P0PreemptionUnderP2Saturation(t *testing.T) {
	limiter := NewLimiter(Config{
		TotalBytesPerSec: 20 * mb,
		P0Share:          0.25, // 5 MB/s guaranteed
		P1Share:          0.55,
		P2Share:          0.20,
	})
	defer limiter.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start 10 heavy P2 streams saturating bandwidth.
	var p2Bytes atomic.Int64
	var p2WG sync.WaitGroup
	payload := make([]byte, 64*1024)
	for i := 0; i < 10; i++ {
		p2WG.Add(1)
		go func() {
			defer p2WG.Done()
			w := limiter.WrapWriter(ctx, LaneP2, io.Discard)
			for {
				n, err := w.Write(payload)
				if n > 0 {
					p2Bytes.Add(int64(n))
				}
				if err != nil {
					return
				}
			}
		}()
	}

	// Let P2 streams fully saturate the limiter first.
	time.Sleep(150 * time.Millisecond)

	// Measure single 100 KB P0 request latency while P2 is saturating.
	reqPayload := make([]byte, 100*1024)
	for attempt := 0; attempt < 5; attempt++ {
		start := time.Now()
		w := limiter.WrapWriter(ctx, LaneP0, io.Discard)
		if _, err := w.Write(reqPayload); err != nil {
			t.Fatalf("P0 100KB request %d failed: %v", attempt, err)
		}
		elapsed := time.Since(start)
		if elapsed >= 100*time.Millisecond {
			t.Fatalf("TC-QOS-01 failed: 100KB P0 request %d took %v (want < 100ms)", attempt, elapsed)
		}
	}

	// Now measure sustained P0 throughput while 10 P2 streams continue hammering.
	const measureWindow = 800 * time.Millisecond
	p0Ctx, p0Cancel := context.WithTimeout(ctx, measureWindow)
	defer p0Cancel()

	start := time.Now()
	var p0Bytes int64
	w := limiter.WrapWriter(p0Ctx, LaneP0, io.Discard)
	for {
		n, err := w.Write(payload)
		p0Bytes += int64(n)
		if err != nil {
			break
		}
	}
	elapsed := time.Since(start)
	p0RateMBs := float64(p0Bytes) / float64(mb) / elapsed.Seconds()

	cancel()
	p2WG.Wait()

	t.Logf("TC-QOS-01: P0 throughput=%.2f MB/s over %v (P2 total=%.2f MB)",
		p0RateMBs, elapsed, float64(p2Bytes.Load())/float64(mb))

	if p0RateMBs < 4.5 {
		t.Fatalf("TC-QOS-01 failed: P0 throughput %.2f MB/s < 4.5 MB/s guaranteed floor", p0RateMBs)
	}
}

// TC-QOS-02: Idle bandwidth borrowing — when P0 and P2 are idle, P1 borrows idle capacity
// and achieves > 16 MB/s under a 20 MB/s global cap (exceeding its 55% = 11 MB/s static share).
func TestTC_QOS_02_IdleBandwidthBorrowing(t *testing.T) {
	limiter := NewLimiter(Config{
		TotalBytesPerSec: 20 * mb,
		P0Share:          0.25,
		P1Share:          0.55,
		P2Share:          0.20,
	})
	defer limiter.Close()

	const measureWindow = 800 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), measureWindow)
	defer cancel()

	// Warmup briefly so P0/P2 guaranteed buckets are full and overflowing into borrowPool.
	time.Sleep(30 * time.Millisecond)

	start := time.Now()
	var p1Bytes atomic.Int64
	var wg sync.WaitGroup
	payload := make([]byte, 64*1024)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := limiter.WrapWriter(ctx, LaneP1, io.Discard)
			for {
				n, err := w.Write(payload)
				p1Bytes.Add(int64(n))
				if err != nil {
					return
				}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	rateMBs := float64(p1Bytes.Load()) / float64(mb) / elapsed.Seconds()

	t.Logf("TC-QOS-02: P1 idle-borrowing throughput=%.2f MB/s over %v", rateMBs, elapsed)

	if rateMBs <= 16.0 {
		t.Fatalf("TC-QOS-02 failed: P1 throughput %.2f MB/s <= 16 MB/s (expected idle borrowing)", rateMBs)
	}
	// Verify global cap is respected (allowing small burst margin).
	if rateMBs > 22.5 {
		t.Fatalf("TC-QOS-02 failed: P1 throughput %.2f MB/s exceeded 20 MB/s global cap", rateMBs)
	}
}

// TC-QOS-03: Overload circuit breaker — when concurrency exceeds threshold,
// LaneP2 is rejected with *OverloadError (HTTP 503 + jittered Retry-After), while LaneP0 is admitted.
func TestTC_QOS_03_OverloadCircuitBreakerAndJitter(t *testing.T) {
	limiter := NewLimiter(Config{
		TotalBytesPerSec: 20 * mb,
		MaxConcurrency:   5,
		MinRetryAfter:    500 * time.Millisecond,
		MaxRetryAfter:    5 * time.Second,
	})
	defer limiter.Close()

	ctx := context.Background()

	// Saturate concurrency to MaxConcurrency=5 with P2 requests.
	releases := make([]func(), 0, 5)
	for i := 0; i < 5; i++ {
		rel, err := limiter.Acquire(ctx, LaneP2)
		if err != nil {
			t.Fatalf("initial P2 acquire %d failed unexpectedly: %v", i, err)
		}
		releases = append(releases, rel)
	}

	// Additional P2 requests must be rejected with OverloadError and jittered RetryAfter.
	retryDurations := make(map[time.Duration]struct{})
	for i := 0; i < 20; i++ {
		rel, err := limiter.Acquire(ctx, LaneP2)
		if err == nil {
			rel()
			t.Fatalf("expected P2 overload rejection at attempt %d, got nil error", i)
		}
		oe, ok := IsOverload(err)
		if !ok {
			t.Fatalf("expected *OverloadError, got %T: %v", err, err)
		}
		if oe.Lane != LaneP2 {
			t.Fatalf("expected LaneP2, got %v", oe.Lane)
		}
		if oe.RetryAfter < 500*time.Millisecond || oe.RetryAfter > 5*time.Second {
			t.Fatalf("RetryAfter out of range: %v", oe.RetryAfter)
		}
		retryDurations[oe.RetryAfter] = struct{}{}

		// Verify HTTP 503 + Retry-After header helper.
		rec := httptest.NewRecorder()
		oe.WriteHTTP(rec)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected HTTP 503, got %d", rec.Code)
		}
		raHeader := rec.Header().Get("Retry-After")
		sec, convErr := strconv.Atoi(raHeader)
		if convErr != nil || sec < 1 || sec > 5 {
			t.Fatalf("invalid Retry-After header %q (err=%v)", raHeader, convErr)
		}
	}

	if len(retryDurations) < 5 {
		t.Fatalf("expected jittered RetryAfter durations across 20 rejections, got only %d distinct values", len(retryDurations))
	}

	// Meanwhile, LaneP0 requests MUST still be admitted even when overloaded.
	for i := 0; i < 5; i++ {
		rel, err := limiter.Acquire(ctx, LaneP0)
		if err != nil {
			t.Fatalf("P0 request %d should be admitted during overload, got: %v", i, err)
		}
		releases = append(releases, rel)
	}

	stats := limiter.Stats()
	if stats.Rejected[LaneP2] != 20 {
		t.Fatalf("expected 20 rejected P2 requests, got %d", stats.Rejected[LaneP2])
	}
	if stats.Admitted[LaneP0] != 5 {
		t.Fatalf("expected 5 admitted P0 requests, got %d", stats.Admitted[LaneP0])
	}

	// Release all and confirm P2 is admitted again.
	for _, rel := range releases {
		rel()
	}
	rel, err := limiter.Acquire(ctx, LaneP2)
	if err != nil {
		t.Fatalf("P2 should be admitted after overload clears, got: %v", err)
	}
	rel()
}

func TestWrapReaderAndCancellation(t *testing.T) {
	limiter := NewLimiter(Config{
		TotalBytesPerSec: 10 * mb,
	})
	defer limiter.Close()

	src := bytes.Repeat([]byte("smartgit"), 16*1024) // 128 KB
	r := limiter.WrapReader(context.Background(), LaneP1, bytes.NewReader(src))
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("WrapReader failed: %v", err)
	}
	if !bytes.Equal(got, src) {
		t.Fatalf("WrapReader data mismatch: got %d bytes, want %d", len(got), len(src))
	}

	// Cancelled context returns immediately.
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := limiter.WaitN(cctx, LaneP2, 1024); err == nil {
		t.Fatalf("expected error on cancelled context")
	}
}
