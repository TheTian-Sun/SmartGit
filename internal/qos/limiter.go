package qos

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// Lane represents a QoS traffic priority lane.
type Lane int

const (
	// LaneP0 is the highest-priority guaranteed lane (metadata, ls-refs, git push).
	LaneP0 Lane = iota
	// LaneP1 is the interactive lane (incremental fetches, batch blob pulls).
	LaneP1
	// LaneP2 is the bulk background lane (full clones, large profile downloads).
	LaneP2

	numLanes = 3
)

// String returns the human-readable lane identifier.
func (l Lane) String() string {
	switch l {
	case LaneP0:
		return "P0"
	case LaneP1:
		return "P1"
	case LaneP2:
		return "P2"
	default:
		return fmt.Sprintf("Lane(%d)", int(l))
	}
}

func (l Lane) valid() bool {
	return l >= LaneP0 && l < numLanes
}

// OverloadError is returned when the circuit breaker sheds load (e.g. LaneP2 during overload).
type OverloadError struct {
	Lane       Lane
	Active     int
	Limit      int
	RetryAfter time.Duration
}

// Error implements the error interface.
func (e *OverloadError) Error() string {
	return fmt.Sprintf("qos overload: lane %s rejected (active=%d limit=%d retry_after=%s)",
		e.Lane, e.Active, e.Limit, e.RetryAfter)
}

// RetryAfterSeconds returns the integer Retry-After value in seconds (>= 1) for HTTP 503 responses.
func (e *OverloadError) RetryAfterSeconds() int {
	sec := int(math.Ceil(e.RetryAfter.Seconds()))
	if sec < 1 {
		sec = 1
	}
	return sec
}

// WriteHTTP writes a 503 Service Unavailable response with a jittered Retry-After header.
func (e *OverloadError) WriteHTTP(w http.ResponseWriter) {
	w.Header().Set("Retry-After", strconv.Itoa(e.RetryAfterSeconds()))
	w.Header().Set("X-SmartGit-QoS-Lane", e.Lane.String())
	http.Error(w, e.Error(), http.StatusServiceUnavailable)
}

// IsOverload extracts an *OverloadError from err if present.
func IsOverload(err error) (*OverloadError, bool) {
	var oe *OverloadError
	if errors.As(err, &oe) {
		return oe, true
	}
	return nil, false
}

// Config configures a 3-lane hierarchical bandwidth Limiter and overload circuit breaker.
type Config struct {
	// TotalBytesPerSec is the global bandwidth cap in bytes/sec across all lanes.
	// If <= 0, bandwidth limiting is disabled (unlimited).
	TotalBytesPerSec int64

	// Lane bandwidth shares. When all three are <= 0, defaults to P0=0.25, P1=0.55, P2=0.20.
	// Shares are normalized if their sum differs from 1.0.
	P0Share float64
	P1Share float64
	P2Share float64

	// MaxConcurrency is the total active request threshold above which LaneP2 requests
	// are rejected with OverloadError (HTTP 503). LaneP0 is never rejected.
	// If <= 0, concurrency circuit breaking is disabled.
	MaxConcurrency int

	// MaxP1Concurrency optionally sheds LaneP1 when total active concurrency reaches this limit.
	// If <= 0, LaneP1 is not shed by concurrency limits.
	MaxP1Concurrency int

	// TickInterval is the maximum scheduler wakeup interval when waiters are queued.
	// Defaults to 5ms so P0 reclaims bandwidth quickly.
	TickInterval time.Duration

	// MinRetryAfter and MaxRetryAfter bound the full-jitter RetryAfter duration on OverloadError.
	// Defaults to 500ms..5s.
	MinRetryAfter time.Duration
	MaxRetryAfter time.Duration
}

// Stats holds an atomic snapshot of Limiter telemetry.
type Stats struct {
	Admitted    [numLanes]int64
	Rejected    [numLanes]int64
	Bytes       [numLanes]int64
	Active      [numLanes]int64
	ActiveTotal int64
}

type waiter struct {
	lane      Lane
	need      float64
	ready     chan struct{}
	granted   bool
	cancelled bool
}

// Limiter implements a 3-lane Hierarchical Token Bucket (HTB) bandwidth shaper
// with idle bandwidth borrowing, strict P0 preemption, and concurrency overload shedding.
type Limiter struct {
	cfg Config

	mu sync.Mutex

	rate       [numLanes]float64
	cap        [numLanes]float64
	guaranteed [numLanes]float64
	sliceSize  [numLanes]int

	borrowPool float64
	borrowCap  float64

	lastRefill time.Time
	waiters    [numLanes][]*waiter
	timer      *time.Timer
	closed     bool

	active      [numLanes]int64
	activeTotal int64
	admitted    [numLanes]int64
	rejected    [numLanes]int64
	bytes       [numLanes]int64
}

// NewLimiter constructs a Limiter with defaults applied.
func NewLimiter(cfg Config) *Limiter {
	if cfg.P0Share <= 0 && cfg.P1Share <= 0 && cfg.P2Share <= 0 {
		cfg.P0Share = 0.25
		cfg.P1Share = 0.55
		cfg.P2Share = 0.20
	}
	sum := cfg.P0Share + cfg.P1Share + cfg.P2Share
	if sum <= 0 {
		cfg.P0Share, cfg.P1Share, cfg.P2Share = 0.25, 0.55, 0.20
		sum = 1.0
	}
	cfg.P0Share /= sum
	cfg.P1Share /= sum
	cfg.P2Share /= sum

	if cfg.TickInterval <= 0 {
		cfg.TickInterval = 5 * time.Millisecond
	}
	if cfg.MinRetryAfter <= 0 {
		cfg.MinRetryAfter = 500 * time.Millisecond
	}
	if cfg.MaxRetryAfter <= cfg.MinRetryAfter {
		cfg.MaxRetryAfter = max(5*time.Second, cfg.MinRetryAfter*4)
	}

	l := &Limiter{
		cfg:        cfg,
		lastRefill: time.Now(),
	}

	if cfg.TotalBytesPerSec > 0 {
		shares := [numLanes]float64{cfg.P0Share, cfg.P1Share, cfg.P2Share}
		total := float64(cfg.TotalBytesPerSec)

		// Keep per-lane burst small (~20ms) so P2 cannot hoard bandwidth
		// and P0 reclaims its guaranteed share within a single scheduling slice.
		const burstWindow = 0.02
		for i := 0; i < numLanes; i++ {
			l.rate[i] = total * shares[i]
			c := l.rate[i] * burstWindow
			minCap := 16 * 1024.0
			if l.rate[i] < minCap {
				minCap = max(4096.0, l.rate[i]*0.25)
			}
			if c < minCap {
				c = minCap
			}
			l.cap[i] = c
			// Start with guaranteed buckets pre-filled so initial P0 bursts have zero latency.
			l.guaranteed[i] = c

			// Slice size must stay <= cap[i] so a waiter can always be satisfied from its own guaranteed bucket.
			s := int(c / 2)
			if s > 32*1024 {
				s = 32 * 1024
			}
			if s < 1024 {
				s = max(256, int(c))
			}
			l.sliceSize[i] = s
		}

		bc := total * 0.015
		if bc < 16*1024 {
			bc = 16 * 1024
		}
		l.borrowCap = bc
		l.borrowPool = 0
	} else {
		for i := 0; i < numLanes; i++ {
			l.sliceSize[i] = 64 * 1024
		}
	}

	return l
}

// Close stops any internal wakeup timer and unblocks waiting callers.
func (l *Limiter) Close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return
	}
	l.closed = true
	if l.timer != nil {
		l.timer.Stop()
		l.timer = nil
	}
	for lane := 0; lane < numLanes; lane++ {
		for _, w := range l.waiters[lane] {
			if !w.granted && !w.cancelled {
				w.cancelled = true
				close(w.ready)
			}
		}
		l.waiters[lane] = nil
	}
}

// Acquire performs concurrency admission control and overload circuit breaking for the given lane.
// LaneP0 is always admitted. LaneP2 is rejected with *OverloadError when active concurrency >= MaxConcurrency.
// Callers MUST invoke the returned release function when the request completes.
func (l *Limiter) Acquire(ctx context.Context, lane Lane) (func(), error) {
	if !lane.valid() {
		return nil, fmt.Errorf("qos: invalid lane %v", lane)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	l.mu.Lock()
	if l.cfg.MaxConcurrency > 0 && lane == LaneP2 && int(l.activeTotal) >= l.cfg.MaxConcurrency {
		active := int(l.activeTotal)
		l.rejected[lane]++
		l.mu.Unlock()
		return nil, &OverloadError{
			Lane:       lane,
			Active:     active,
			Limit:      l.cfg.MaxConcurrency,
			RetryAfter: l.jitteredRetryAfter(),
		}
	}
	if l.cfg.MaxP1Concurrency > 0 && lane == LaneP1 && int(l.activeTotal) >= l.cfg.MaxP1Concurrency {
		active := int(l.activeTotal)
		l.rejected[lane]++
		l.mu.Unlock()
		return nil, &OverloadError{
			Lane:       lane,
			Active:     active,
			Limit:      l.cfg.MaxP1Concurrency,
			RetryAfter: l.jitteredRetryAfter(),
		}
	}

	l.active[lane]++
	l.activeTotal++
	l.admitted[lane]++
	l.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			l.active[lane]--
			l.activeTotal--
			l.mu.Unlock()
		})
	}, nil
}

// WaitN blocks until n bytes of bandwidth are granted to lane or ctx is cancelled.
func (l *Limiter) WaitN(ctx context.Context, lane Lane, n int) error {
	if !lane.valid() {
		return fmt.Errorf("qos: invalid lane %v", lane)
	}
	if n <= 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if l.cfg.TotalBytesPerSec <= 0 {
		l.mu.Lock()
		l.bytes[lane] += int64(n)
		l.mu.Unlock()
		return nil
	}

	remaining := n
	slice := l.sliceSize[lane]
	for remaining > 0 {
		chunk := remaining
		if chunk > slice {
			chunk = slice
		}
		if err := l.waitSlice(ctx, lane, chunk); err != nil {
			return err
		}
		remaining -= chunk
	}
	return nil
}

func (l *Limiter) waitSlice(ctx context.Context, lane Lane, n int) error {
	need := float64(n)

	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return context.Canceled
	}
	l.refillLocked(time.Now())

	// Fast path: if no earlier waiters in this lane and tokens are available right now.
	if len(l.waiters[lane]) == 0 {
		if l.guaranteed[lane] >= need {
			l.guaranteed[lane] -= need
			l.bytes[lane] += int64(n)
			l.mu.Unlock()
			return nil
		}
		// Borrow from borrowPool only if no higher-priority lane currently has waiters.
		if !l.higherPriorityWaitingLocked(lane) && l.guaranteed[lane]+l.borrowPool >= need {
			fromG := min(l.guaranteed[lane], need)
			l.guaranteed[lane] -= fromG
			l.borrowPool -= (need - fromG)
			l.bytes[lane] += int64(n)
			l.mu.Unlock()
			return nil
		}
	}

	w := &waiter{
		lane:  lane,
		need:  need,
		ready: make(chan struct{}),
	}
	l.waiters[lane] = append(l.waiters[lane], w)
	l.dispatchLocked()
	if w.granted {
		l.bytes[lane] += int64(n)
		l.mu.Unlock()
		return nil
	}
	l.scheduleTimerLocked()
	l.mu.Unlock()

	select {
	case <-w.ready:
		l.mu.Lock()
		granted := w.granted
		if granted {
			l.bytes[lane] += int64(n)
		}
		l.mu.Unlock()
		if granted {
			return nil
		}
		return context.Canceled
	case <-ctx.Done():
		l.mu.Lock()
		if w.granted {
			// Return unused tokens to lane's guaranteed bucket so they aren't lost.
			l.guaranteed[lane] = min(l.cap[lane], l.guaranteed[lane]+w.need)
			l.dispatchLocked()
		} else {
			w.cancelled = true
			l.compactWaitersLocked(lane)
		}
		l.mu.Unlock()
		return ctx.Err()
	}
}

func (l *Limiter) higherPriorityWaitingLocked(lane Lane) bool {
	for p := LaneP0; p < lane; p++ {
		if len(l.waiters[p]) > 0 {
			return true
		}
	}
	return false
}

func (l *Limiter) refillLocked(now time.Time) {
	if !now.After(l.lastRefill) {
		return
	}
	dt := now.Sub(l.lastRefill).Seconds()
	l.lastRefill = now
	if dt <= 0 {
		return
	}
	// Cap single refill delta to prevent huge idle spikes after long inactivity.
	if dt > 0.25 {
		dt = 0.25
	}

	var overflow float64
	for i := 0; i < numLanes; i++ {
		l.guaranteed[i] += l.rate[i] * dt
		if l.guaranteed[i] > l.cap[i] {
			overflow += l.guaranteed[i] - l.cap[i]
			l.guaranteed[i] = l.cap[i]
		}
	}
	if overflow > 0 {
		l.borrowPool += overflow
		if l.borrowPool > l.borrowCap {
			l.borrowPool = l.borrowCap
		}
	}
}

func (l *Limiter) dispatchLocked() {
	// Pass 1: satisfy each lane from its own guaranteed bucket first (strict isolation).
	for lane := LaneP0; lane < numLanes; lane++ {
		for len(l.waiters[lane]) > 0 {
			w := l.waiters[lane][0]
			if w.cancelled {
				l.waiters[lane] = l.waiters[lane][1:]
				continue
			}
			if l.guaranteed[lane] >= w.need {
				l.guaranteed[lane] -= w.need
				l.waiters[lane] = l.waiters[lane][1:]
				w.granted = true
				close(w.ready)
				continue
			}
			break
		}
	}

	// Pass 2: distribute idle borrowPool in strict priority order (P0 -> P1 -> P2).
	for lane := LaneP0; lane < numLanes; lane++ {
		for len(l.waiters[lane]) > 0 {
			w := l.waiters[lane][0]
			if w.cancelled {
				l.waiters[lane] = l.waiters[lane][1:]
				continue
			}
			if l.guaranteed[lane]+l.borrowPool >= w.need {
				fromG := min(l.guaranteed[lane], w.need)
				l.guaranteed[lane] -= fromG
				l.borrowPool -= (w.need - fromG)
				l.waiters[lane] = l.waiters[lane][1:]
				w.granted = true
				close(w.ready)
				continue
			}
			break
		}
	}
}

func (l *Limiter) compactWaitersLocked(lane Lane) {
	q := l.waiters[lane]
	n := 0
	for _, w := range q {
		if !w.cancelled && !w.granted {
			q[n] = w
			n++
		}
	}
	for i := n; i < len(q); i++ {
		q[i] = nil
	}
	l.waiters[lane] = q[:n]
}

func (l *Limiter) hasWaitersLocked() bool {
	for lane := 0; lane < numLanes; lane++ {
		if len(l.waiters[lane]) > 0 {
			return true
		}
	}
	return false
}

func (l *Limiter) scheduleTimerLocked() {
	if l.closed || !l.hasWaitersLocked() {
		return
	}
	// Compute shortest estimated wait among all head waiters, capped at TickInterval.
	minWait := l.cfg.TickInterval
	totalRate := float64(l.cfg.TotalBytesPerSec)
	for lane := LaneP0; lane < numLanes; lane++ {
		if len(l.waiters[lane]) == 0 {
			continue
		}
		w := l.waiters[lane][0]
		deficit := w.need - (l.guaranteed[lane] + l.borrowPool)
		if deficit <= 0 {
			minWait = time.Millisecond
			break
		}
		// Estimate refill using totalRate as an upper bound so we wake promptly when idle lanes overflow.
		est := time.Duration((deficit / totalRate) * float64(time.Second))
		if est < time.Millisecond {
			est = time.Millisecond
		}
		if est < minWait {
			minWait = est
		}
	}

	if l.timer != nil {
		l.timer.Stop()
	}
	l.timer = time.AfterFunc(minWait, l.onTimer)
}

func (l *Limiter) onTimer() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return
	}
	l.timer = nil
	l.refillLocked(time.Now())
	l.dispatchLocked()
	l.scheduleTimerLocked()
}

func (l *Limiter) jitteredRetryAfter() time.Duration {
	span := l.cfg.MaxRetryAfter - l.cfg.MinRetryAfter
	if span <= 0 {
		return l.cfg.MinRetryAfter
	}
	return l.cfg.MinRetryAfter + time.Duration(rand.Int64N(int64(span)+1))
}

// Stats returns a point-in-time snapshot of limiter counters.
func (l *Limiter) Stats() Stats {
	l.mu.Lock()
	defer l.mu.Unlock()
	return Stats{
		Admitted:    l.admitted,
		Rejected:    l.rejected,
		Bytes:       l.bytes,
		Active:      l.active,
		ActiveTotal: l.activeTotal,
	}
}

// WrapWriter wraps w so every write is bandwidth-shaped under the specified lane.
// Large writes are sliced automatically so P0 traffic can preempt mid-stream with low latency.
func (l *Limiter) WrapWriter(ctx context.Context, lane Lane, w io.Writer) io.Writer {
	return &throttledWriter{
		ctx:     ctx,
		limiter: l,
		lane:    lane,
		w:       w,
	}
}

type throttledWriter struct {
	ctx     context.Context
	limiter *Limiter
	lane    Lane
	w       io.Writer
}

func (tw *throttledWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	slice := tw.limiter.sliceSize[tw.lane]
	if slice <= 0 {
		slice = 32 * 1024
	}
	written := 0
	for written < len(p) {
		end := written + slice
		if end > len(p) {
			end = len(p)
		}
		chunk := p[written:end]
		if err := tw.limiter.WaitN(tw.ctx, tw.lane, len(chunk)); err != nil {
			return written, err
		}
		n, err := tw.w.Write(chunk)
		written += n
		if err != nil {
			return written, err
		}
	}
	return written, nil
}

// WrapReader wraps r so every read is bandwidth-shaped under the specified lane.
func (l *Limiter) WrapReader(ctx context.Context, lane Lane, r io.Reader) io.Reader {
	return &throttledReader{
		ctx:     ctx,
		limiter: l,
		lane:    lane,
		r:       r,
	}
}

type throttledReader struct {
	ctx     context.Context
	limiter *Limiter
	lane    Lane
	r       io.Reader
}

func (tr *throttledReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	slice := tr.limiter.sliceSize[tr.lane]
	if slice > 0 && len(p) > slice {
		p = p[:slice]
	}
	n, err := tr.r.Read(p)
	if n > 0 {
		if werr := tr.limiter.WaitN(tr.ctx, tr.lane, n); werr != nil {
			return n, werr
		}
	}
	return n, err
}
