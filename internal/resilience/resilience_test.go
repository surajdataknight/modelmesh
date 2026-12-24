package resilience

import (
	"context"
	"strings"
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
		streams[i] = startStream(t, b)
	}
	b.StreamEnded(streams[0], Failure)
	if b.State() != Closed {
		t.Fatal("one late failure must not trip a threshold-2 breaker")
	}
	b.StreamEnded(streams[1], Failure)
	if b.State() != Open {
		t.Fatal("two consecutive failures must trip it")
	}
	b.StreamEnded(streams[2], Failure) // late failures while open are ignored
	clk.Advance(time.Second)
	if !allow(b) {
		t.Fatal("expected half-open probe")
	}
}

// A threshold-3 breaker opens when three streams that started one after
// another all broke. In events, "1+" starts stream 1, "1x" breaks it, "1."
// finishes it, "1-" is its client leaving, and "ok" is a plain answer.
func TestBreakerBrokenStreams(t *testing.T) {
	cases := []struct {
		name, events string
		want         State
	}{
		{"two broke", "1+ 1x 2+ 2x", Closed},
		{"three broke", "1+ 1x 2+ 2x 3+ 3x", Open},
		{"plain answers between them", "1+ 1x ok 2+ 2x ok 3+ 3x", Open},
		{"a clean stream restarts the count", "1+ 1x 2+ 2x 3+ 3. 4+ 4x 5+ 5x", Closed},
		{"three broke after a clean one", "1+ 1x 2+ 2. 3+ 3x 4+ 4x 5+ 5x", Open},
		{"a client that leaves does not count", "1+ 1x 2+ 2- 3+ 3x", Closed},
		{"nor does it restart the count", "1+ 1x 2+ 2- 3+ 3x 4+ 4x", Open},
		{"side by side, all broke", "1+ 2+ 3+ 3x 1x 2x", Open},
		{"side by side, the broken ones end first", "1+ 2+ 3+ 4+ 5+ 6+ 1x 3x 4x 6x 2. 5.", Closed},
		{"side by side, one long stream does not hide the rest", "1+ 2+ 3+ 4+ 5+ 6+ 2x 3x 4x 5x 6x", Open},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			b := NewBreaker(3, time.Second, 1, newClock().Now, nil)
			streams := map[byte]Ticket{}
			for _, ev := range strings.Fields(c.events) {
				if ev == "ok" {
					run(t, b, Success)
					continue
				}
				switch id := ev[0]; ev[1] {
				case '+':
					streams[id] = startStream(t, b)
				case 'x':
					b.StreamEnded(streams[id], Failure)
				case '.':
					b.StreamEnded(streams[id], Success)
				case '-':
					b.StreamEnded(streams[id], Ignore)
				}
			}
			if b.State() != c.want {
				t.Fatalf("state = %v, want %v", b.State(), c.want)
			}
		})
	}
}

// A probe's stream closes the breaker when it starts. If it then breaks, the
// provider has not recovered; if not, the count starts afresh.
func TestBreakerProbeStream(t *testing.T) {
	for _, c := range []struct {
		name string
		end  Result
		want State
	}{{"broke", Failure, Open}, {"finished", Success, Closed}, {"client left", Ignore, Closed}} {
		t.Run(c.name, func(t *testing.T) {
			clk := newClock()
			b := NewBreaker(3, time.Second, 1, clk.Now, nil)
			for range 3 {
				b.StreamEnded(startStream(t, b), Failure)
			}
			clk.Advance(time.Second)
			probe := startStream(t, b)
			if b.State() != Closed {
				t.Fatalf("state = %v after the probe's stream started, want closed", b.State())
			}
			for range 2 {
				b.StreamEnded(startStream(t, b), Failure)
			}
			if b.State() != Closed {
				t.Fatalf("state = %v after two other streams broke, want closed", b.State())
			}
			b.StreamEnded(probe, c.end)
			if b.State() != c.want {
				t.Fatalf("state = %v, want %v", b.State(), c.want)
			}
		})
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
	// while old, admitted before it opened, was still running, and so were two
	// streams.
	recovered := func(t *testing.T) (b *Breaker, old Ticket, streams [2]Ticket) {
		clk := newClock()
		b = NewBreaker(2, time.Second, 1, clk.Now, nil)
		old, _ = b.Allow()
		for i := range streams {
			streams[i] = startStream(t, b)
		}
		run(t, b, Failure)
		run(t, b, Failure) // trips
		clk.Advance(time.Second)
		run(t, b, Success) // probe closes it
		if b.State() != Closed {
			t.Fatalf("state = %v, want closed", b.State())
		}
		return b, old, streams
	}

	t.Run("failure", func(t *testing.T) {
		b, old, _ := recovered(t)
		run(t, b, Failure)
		b.Done(old, Failure)
		if b.State() != Closed {
			t.Fatal("old failure counted toward tripping the recovered breaker")
		}
	})
	t.Run("broken streams", func(t *testing.T) {
		b, _, streams := recovered(t)
		for _, tk := range streams {
			b.StreamEnded(tk, Failure)
		}
		if b.State() != Closed {
			t.Fatal("old streams that broke tripped the recovered breaker")
		}
	})
	t.Run("a broken stream before it opened, one after", func(t *testing.T) {
		clk := newClock()
		b := NewBreaker(2, time.Second, 1, clk.Now, nil)
		b.StreamEnded(startStream(t, b), Failure)
		run(t, b, Failure)
		run(t, b, Failure) // trips
		clk.Advance(time.Second)
		run(t, b, Success) // probe closes it
		b.StreamEnded(startStream(t, b), Failure)
		if b.State() != Closed {
			t.Fatal("a stream that broke before the breaker opened counted after its recovery")
		}
	})
	t.Run("success", func(t *testing.T) {
		b, old, _ := recovered(t)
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

// startStream admits one attempt and starts its stream.
func startStream(t *testing.T, b *Breaker) Ticket {
	t.Helper()
	tk, ok := b.Allow()
	if !ok {
		t.Fatal("stream not allowed")
	}
	return b.StreamStarted(tk)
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
