// Package resilience contains the gateway's reliability primitives. Every
// time-dependent type takes an injectable clock so tests are deterministic
// without sleeping.
package resilience

import (
	"sync"
	"time"
)

// State is a circuit breaker state.
type State int

// Breaker states. Values double as the metric gauge value.
const (
	Closed   State = 0
	HalfOpen State = 1
	Open     State = 2
)

func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case HalfOpen:
		return "half_open"
	default:
		return "open"
	}
}

// Result classifies an attempt for the breaker.
type Result int

// Attempt results. Ignore is for outcomes that say nothing about provider
// health (client cancelled, client error, 429 handled by cooldown).
const (
	Success Result = iota
	Failure
	Ignore
)

// Breaker is a consecutive-failure circuit breaker with a bounded number of
// concurrent half-open probes. Consecutive failures (rather than a rolling
// error rate) keep the behavior easy to reason about and test.
//
// A stream is recorded twice: as a success when it starts, and again when it
// ends. The breaker also opens when threshold streams that started one after
// another have all broken, whatever other attempts did in between.
type Breaker struct {
	mu        sync.Mutex
	now       func() time.Time
	threshold int
	openFor   time.Duration
	maxProbes int

	state    State
	gen      uint64 // round number, bumped on every state change
	failures int
	group    *streamGroup // the group the next stream joins; nil starts a new one
	openedAt time.Time
	probes   int

	onChange func(from, to State)
}

// Ticket identifies the round in which Allow admitted an attempt. A round
// runs from one state change to the next. Once a stream has started, its
// ticket also holds its group.
type Ticket struct {
	gen   uint64
	group *streamGroup
}

// streamGroup is threshold streams that started one after another; the breaker
// opens when all of them have broken. They are grouped as they start, not as
// they end: a broken stream ends sooner than a clean one, so in the order they
// end, a provider that breaks one long stream in ten looks dead.
type streamGroup struct {
	room   int // streams that may still join
	intact int // streams that have not broken, those still to join included
}

// NewBreaker returns a closed breaker. The optional onChange callback runs
// after each state transition, outside the breaker's lock.
func NewBreaker(threshold int, openFor time.Duration, maxProbes int, now func() time.Time, onChange func(from, to State)) *Breaker {
	if now == nil {
		now = time.Now
	}
	return &Breaker{threshold: threshold, openFor: openFor, maxProbes: maxProbes, now: now, onChange: onChange}
}

// Allow reports whether an attempt may proceed. Every allowed attempt must
// be followed by exactly one Done or StreamStarted call with the returned
// ticket.
func (b *Breaker) Allow() (Ticket, bool) {
	b.mu.Lock()
	defer b.unlock(b.state)
	allowed := false
	switch b.state {
	case Closed:
		allowed = true
	case Open:
		if b.now().Sub(b.openedAt) >= b.openFor {
			b.setState(HalfOpen)
			b.probes = 1
			allowed = true
		}
	case HalfOpen:
		if b.probes < b.maxProbes {
			b.probes++
			allowed = true
		}
	}
	return Ticket{gen: b.gen}, allowed
}

// Done records the result of an allowed attempt. The result is dropped if
// the breaker has changed state since the attempt was admitted: an attempt
// that started before the breaker opened must not close or reopen it, or
// free a half-open probe slot it never took.
func (b *Breaker) Done(t Ticket, r Result) {
	b.mu.Lock()
	defer b.unlock(b.state)
	b.done(t, r)
}

func (b *Breaker) done(t Ticket, r Result) {
	if t.gen != b.gen {
		return
	}
	switch b.state {
	case Closed:
		switch r {
		case Success:
			b.failures = 0
		case Failure:
			b.failures++
			if b.failures >= b.threshold {
				b.trip()
			}
		}
	case HalfOpen:
		b.probes--
		switch r {
		case Success:
			b.setState(Closed)
			b.failures = 0
			b.probes = 0
		case Failure:
			b.trip()
		}
	}
}

// StreamStarted records that an allowed attempt has begun a valid stream. It
// replaces Done with Success for that attempt, and must be followed by
// StreamEnded with the ticket it returns.
func (b *Breaker) StreamStarted(t Ticket) Ticket {
	b.mu.Lock()
	defer b.unlock(b.state)
	if t.gen != b.gen {
		return t
	}
	probe := b.state == HalfOpen
	b.done(t, Success)
	if probe {
		// This probe has just closed the breaker. Alone in its group, it
		// opens it again if its stream breaks.
		return Ticket{gen: b.gen, group: &streamGroup{intact: 1}}
	}
	if b.group == nil || b.group.room == 0 {
		b.group = &streamGroup{room: b.threshold, intact: b.threshold}
	}
	b.group.room--
	t.group = b.group
	return t
}

// StreamEnded records how a started stream ended: Success if the provider
// finished it, Failure if it broke, Ignore if it was cut short for another
// reason. Like Done, it drops the result of a stream from an earlier round.
func (b *Breaker) StreamEnded(t Ticket, r Result) {
	b.mu.Lock()
	defer b.unlock(b.state)
	g := t.group
	if g == nil || t.gen != b.gen {
		return
	}
	switch r {
	case Success:
		if g == b.group {
			b.group = nil // it can no longer open the breaker
		}
	case Failure:
		g.intact--
		if g.intact == 0 {
			b.trip()
		}
	case Ignore:
		if g == b.group {
			g.room++ // the next stream takes its place
		}
	}
}

// State returns the current state without side effects. An open breaker
// whose cool-off has elapsed still reports Open until the next Allow.
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// setState changes the state and starts a new round, so tickets from the
// previous one no longer count.
func (b *Breaker) setState(s State) {
	b.state = s
	b.gen++
}

func (b *Breaker) trip() {
	b.setState(Open)
	b.openedAt = b.now()
	b.failures = 0
	b.group = nil
	b.probes = 0
}

// unlock releases the lock, then reports a change from the state it was
// taken in. Deferred, its argument is read while the lock is held.
func (b *Breaker) unlock(from State) {
	to := b.state
	b.mu.Unlock()
	if from != to && b.onChange != nil {
		b.onChange(from, to)
	}
}
