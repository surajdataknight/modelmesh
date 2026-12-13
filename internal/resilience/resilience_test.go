package resilience

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *fakeClock { return &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)} }
func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func TestBreakerLifecycle(t *testing.T) {
	clk := newClock()
	var transitions []string
	b := NewBreaker(3, 10*time.Second, 1, clk.Now, func(from, to State) {
		transitions = append(transitions, from.String()+"->"+to.String())
	})

	// Two failures and a success keep it closed (consecutive count resets).
	for _, r := range []Result{Failure, Failure, Success, Failure, Failure} {
		tk, ok := b.Allow()
		if !ok {
			t.Fatal("closed breaker must allow")
		}
		b.Done(tk, r)
	}
	if b.State() != Closed {
		t.Fatalf("state = %v, want closed", b.State())
	}
	// Ignore results never trip it.
	for i := 0; i < 10; i++ {
		run(t, b, Ignore)
	}
	// Third consecutive failure trips it.
	run(t, b, Failure)
	if b.State() != Open {
		t.Fatalf("state = %v, want open", b.State())
	}
	if allow(b) {
		t.Fatal("open breaker must reject")
	}

	// After the cool-off exactly one probe is admitted.
	clk.Advance(10 * time.Second)
	probe, ok := b.Allow()
	if !ok {
		t.Fatal("expected half-open probe")
	}
	if allow(b) {
		t.Fatal("only one concurrent probe allowed")
	}
	b.Done(probe, Failure) // probe fails -> open again
	if b.State() != Open || allow(b) {
		t.Fatal("failed probe must reopen")
	}

	clk.Advance(10 * time.Second)
	if probe, ok = b.Allow(); !ok {
		t.Fatal("expected second probe")
	}
	b.Done(probe, Success)
	if b.State() != Closed {
		t.Fatal("successful probe must close")
	}
	run(t, b, Success)

	want := []string{"closed->open", "open->half_open", "half_open->open", "open->half_open", "half_open->closed"}
	if len(transitions) != len(want) {
		t.Fatalf("transitions = %v, want %v", transitions, want)
	}
	for i := range want {
		if transitions[i] != want[i] {
			t.Fatalf("transitions = %v, want %v", transitions, want)
		}
	}
}

func TestBreakerIgnoredProbeReleasesSlot(t *testing.T) {
	clk := newClock()
	b := NewBreaker(1, time.Second, 1, clk.Now, nil)
	run(t, b, Failure)
	clk.Advance(time.Second)
	probe, ok := b.Allow()
	if !ok {
		t.Fatal("expected probe")
	}
	b.Done(probe, Ignore) // e.g. provider saturated, attempt never sent
	if !allow(b) {
		t.Fatal("ignored probe must free the probe slot")
	}
}

func TestBreakerLateFailure(t *testing.T) {
	clk := newClock()
	b := NewBreaker(2, time.Second, 1, clk.Now, nil)
	var streams [3]Ticket
	for i := range streams {
		streams[i], _ = b.Allow()
		b.Done(streams[i], Success) // stream started
	}
	b.Fail(streams[0]) // ...and broke later
	if b.State() != Closed {
		t.Fatal("one late failure must not trip a threshold-2 breaker")
	}
	b.Fail(streams[1])
	if b.State() != Open {
		t.Fatal("two consecutive failures must trip it")
	}
	b.Fail(streams[2]) // late failures while open are ignored
	clk.Advance(time.Second)
	if !allow(b) {
		t.Fatal("expected half-open probe")
	}
}

// A result from an attempt admitted before the breaker last changed state
// must not decide a half-open breaker: it may not close it, reopen it, or
// free a probe slot.
func TestBreakerIgnoresStaleResultsWhileHalfOpen(t *testing.T) {
	// Each setup leaves the breaker (threshold 1, two probes) half-open with
	// both probes running, and returns them with an older attempt that is
	// still running too.
	setups := []struct {
		name  string
		setup func(t *testing.T, b *Breaker, clk *fakeClock) (old Ticket, probes []Ticket)
	}{
		{"admitted while closed", func(t *testing.T, b *Breaker, clk *fakeClock) (Ticket, []Ticket) {
			old, _ := b.Allow()
			run(t, b, Failure) // trips
			clk.Advance(time.Second)
			return old, takeProbes(t, b, 2)
		}},
		{"probe from an earlier half-open round", func(t *testing.T, b *Breaker, clk *fakeClock) (Ticket, []Ticket) {
			run(t, b, Failure)
			clk.Advance(time.Second)
			first := takeProbes(t, b, 2)
			b.Done(first[1], Failure) // reopens while first[0] is still running
			clk.Advance(time.Second)
			return first[0], takeProbes(t, b, 2)
		}},
	}
	results := []struct {
		name string
		r    Result
	}{{"success", Success}, {"failure", Failure}, {"ignore", Ignore}}

	for _, s := range setups {
		for _, res := range results {
			t.Run(s.name+"/"+res.name, func(t *testing.T) {
				clk := newClock()
				b := NewBreaker(1, time.Second, 2, clk.Now, nil)
				old, probes := s.setup(t, b, clk)
				b.Done(old, res.r)
				if b.State() != HalfOpen {
					t.Fatalf("state = %v, want half_open", b.State())
				}
				if allow(b) {
					t.Fatal("third probe admitted with two allowed")
				}
				b.Done(probes[0], Success)
				if b.State() != Closed {
					t.Fatalf("state = %v after a probe succeeded, want closed", b.State())
				}
			})
		}
	}
}

// A result from an attempt admitted before the breaker opened must not count
// in the closed round that follows its recovery.
func TestBreakerIgnoresStaleResultsAfterRecovery(t *testing.T) {
	// recovered returns a breaker (threshold 2) that opened and closed again
	// while old, admitted before it opened, was still running. If started,
	// old was already counted as a success, like a stream that has begun.
	recovered := func(t *testing.T, started bool) (b *Breaker, old Ticket) {
		clk := newClock()
		b = NewBreaker(2, time.Second, 1, clk.Now, nil)
		old, _ = b.Allow()
		if started {
			b.Done(old, Success)
		}
		run(t, b, Failure)
		run(t, b, Failure) // trips
		clk.Advance(time.Second)
		run(t, b, Success) // probe closes it
		if b.State() != Closed {
			t.Fatalf("state = %v, want closed", b.State())
		}
		return b, old
	}

	t.Run("failure", func(t *testing.T) {
		b, old := recovered(t, false)
		run(t, b, Failure)
		b.Done(old, Failure)
		if b.State() != Closed {
			t.Fatal("old failure counted toward tripping the recovered breaker")
		}
	})
	t.Run("late failure", func(t *testing.T) {
		b, old := recovered(t, true)
		run(t, b, Failure)
		b.Fail(old)
		if b.State() != Closed {
			t.Fatal("old stream's late failure counted toward tripping the recovered breaker")
		}
	})
	t.Run("success", func(t *testing.T) {
		b, old := recovered(t, false)
		run(t, b, Failure)
		b.Done(old, Success)
		run(t, b, Failure)
		if b.State() != Open {
			t.Fatal("old success reset the failure count of the recovered breaker")
		}
	})
}

// Many attempts admitted while closed finish at the same time, while the
// only half-open probe is still running and other goroutines keep asking
// for another one. Only the probe may decide the breaker.
func TestBreakerConcurrentStaleResults(t *testing.T) {
	clk := newClock()
	b := NewBreaker(1, time.Second, 1, clk.Now, nil)
	old := make([]Ticket, 300)
	for i := range old {
		old[i], _ = b.Allow()
	}
	run(t, b, Failure) // trips
	clk.Advance(time.Second)
	probe, ok := b.Allow()
	if !ok {
		t.Fatal("expected half-open probe")
	}

	results := []Result{Success, Failure, Ignore}
	var extra atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i, tk := range old {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			b.Done(tk, results[i%len(results)])
		}()
	}
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 100; j++ {
				if allow(b) {
					extra.Add(1)
				}
			}
		}()
	}
	close(start)
	wg.Wait()

	if n := extra.Load(); n > 0 {
		t.Fatalf("%d attempts admitted while the only probe was running", n)
	}
	if b.State() != HalfOpen {
		t.Fatalf("state = %v, want half_open", b.State())
	}
	b.Done(probe, Success)
	if b.State() != Closed {
		t.Fatalf("state = %v after the probe succeeded, want closed", b.State())
	}
}

// run admits one attempt and finishes it with r.
func run(t *testing.T, b *Breaker, r Result) {
	t.Helper()
	tk, ok := b.Allow()
	if !ok {
		t.Fatal("attempt not allowed")
	}
	b.Done(tk, r)
}

// allow reports whether b admits an attempt; the attempt is never finished.
func allow(b *Breaker) bool {
	_, ok := b.Allow()
	return ok
}

// takeProbes admits n probes into a breaker whose cool-off has passed.
func takeProbes(t *testing.T, b *Breaker, n int) []Ticket {
	t.Helper()
	probes := make([]Ticket, n)
	for i := range probes {
		tk, ok := b.Allow()
		if !ok || b.State() != HalfOpen {
			t.Fatalf("probe %d not admitted (state %v)", i+1, b.State())
		}
		probes[i] = tk
	}
	return probes
}

func TestRetryBudget(t *testing.T) {
	clk := newClock()
	b := NewRetryBudget(0.2, 0, clk.Now) // no time floor
	start := b.Tokens()
	for i := 0; i < int(start); i++ {
		if !b.TryWithdraw() {
			t.Fatalf("withdraw %d failed with initial balance %v", i, start)
		}
	}
	if b.TryWithdraw() {
		t.Fatal("budget should be exhausted")
	}
	// 10 requests at 20% earn 2 retries.
	for i := 0; i < 10; i++ {
		b.Deposit()
	}
	if !b.TryWithdraw() || !b.TryWithdraw() || b.TryWithdraw() {
		t.Fatal("expected exactly two retries after ten deposits")
	}

	// The time floor refills slowly even without traffic.
	b2 := NewRetryBudget(0, 2, clk.Now)
	for b2.TryWithdraw() {
	}
	clk.Advance(time.Second)
	if !b2.TryWithdraw() || !b2.TryWithdraw() || b2.TryWithdraw() {
		t.Fatal("expected two retries after one second at 2/s")
	}
}

func TestBackoffBounds(t *testing.T) {
	base, max := 100*time.Millisecond, time.Second
	for n := 1; n <= 8; n++ {
		ceiling := base << (n - 1)
		if ceiling > max {
			ceiling = max
		}
		for i := 0; i < 200; i++ {
			d := Backoff(n, base, max)
			if d < 0 || d > ceiling {
				t.Fatalf("Backoff(%d) = %v outside [0, %v]", n, d, ceiling)
			}
		}
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		in   string
		want time.Duration
		ok   bool
	}{
		{"", 0, false},
		{"3", 3 * time.Second, true},
		{"0.5", 500 * time.Millisecond, true},
		{"-1", 0, false},
		{"Thu, 01 Jan 2026 00:00:10 GMT", 10 * time.Second, true},
		{"soon", 0, false},
	}
	for _, c := range cases {
		got, ok := ParseRetryAfter(c.in, now)
		if got != c.want || ok != c.ok {
			t.Errorf("ParseRetryAfter(%q) = %v, %v; want %v, %v", c.in, got, ok, c.want, c.ok)
		}
	}
}

func TestCooldown(t *testing.T) {
	clk := newClock()
	c := NewCooldown(clk.Now)
	if r := c.Remaining(); r != 0 {
		t.Fatalf("new cooldown: Remaining = %v, want 0", r)
	}
	c.Start(5 * time.Second)
	clk.Advance(2 * time.Second)
	if r := c.Remaining(); r != 3*time.Second {
		t.Fatalf("after 2s of 5s: Remaining = %v, want 3s", r)
	}
	c.Start(time.Second) // shorter: the running one is kept
	if r := c.Remaining(); r != 3*time.Second {
		t.Fatalf("a shorter Start changed it: Remaining = %v, want 3s", r)
	}
	c.Start(10 * time.Second) // longer: replaces it
	if r := c.Remaining(); r != 10*time.Second {
		t.Fatalf("a longer Start: Remaining = %v, want 10s", r)
	}
	clk.Advance(10 * time.Second)
	if r := c.Remaining(); r != 0 {
		t.Fatalf("after it ended: Remaining = %v, want 0", r)
	}
}

func TestSemaphore(t *testing.T) {
	s := NewSemaphore(1)
	if !s.TryAcquire() || s.TryAcquire() {
		t.Fatal("capacity 1 violated")
	}
	if s.Acquire(context.Background(), 0) {
		t.Fatal("zero wait must not block or succeed when full")
	}
	start := time.Now()
	if s.Acquire(context.Background(), 20*time.Millisecond) {
		t.Fatal("should time out")
	}
	if time.Since(start) < 20*time.Millisecond {
		t.Fatal("returned before maxWait")
	}
	go func() { time.Sleep(10 * time.Millisecond); s.Release() }()
	if !s.Acquire(context.Background(), time.Second) {
		t.Fatal("should acquire after release")
	}
	if s.InUse() != 1 || s.Cap() != 1 {
		t.Fatalf("InUse=%d Cap=%d", s.InUse(), s.Cap())
	}
}

func TestTokenBucket(t *testing.T) {
	clk := newClock()
	b := NewTokenBucket(2, 2, clk.Now)
	if ok, _ := b.Allow(); !ok {
		t.Fatal("first")
	}
	if ok, _ := b.Allow(); !ok {
		t.Fatal("second")
	}
	ok, wait := b.Allow()
	if ok || wait != 500*time.Millisecond {
		t.Fatalf("third: ok=%v wait=%v", ok, wait)
	}
	clk.Advance(500 * time.Millisecond)
	if ok, _ := b.Allow(); !ok {
		t.Fatal("refill")
	}
}
