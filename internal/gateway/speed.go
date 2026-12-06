package gateway

import (
	"math"
	"sync"
	"time"
)

// Attempt kinds. Streams are measured by the time to the first event,
// plain answers by the time per output token: the two differ too much to
// share one number.
const (
	kindStream = 0
	kindPlain  = 1
)

const (
	// halfLife is how fast old readings lose weight: a reading 10 s older
	// than the newest counts half as much.
	halfLife = 10 * time.Second
	// idleHalfLife fades the number of a target that gets no traffic, so a
	// target that was slow once is tried again later.
	idleHalfLife = 20 * time.Second
	// A target is silent when a stream to it has waited longer than
	// max(silentFloor, silentFactor x its usual first-event time).
	silentFloor  = 5 * time.Second
	silentFactor = 10
	// defaultAnswerTokens stands in for a model's answer length until it
	// has answered once.
	defaultAnswerTokens = 256
	// answerWindow: after the first answers, each new one weighs 1/50.
	answerWindow = 50
)

// speed is what the gateway learns about one target (provider and model).
// Every route that uses the same target shares it.
type speed struct {
	mu       sync.Mutex
	num      [2]number     // by kind
	pending  [2][]*pending // attempts waiting for a first event or answer, in send order
	inflight int           // attempts in progress, both kinds
	lastBack time.Time     // last first event or plain answer
	usual    ewma          // first-event times of answered streams only
}

// pending is one attempt in progress.
type pending struct {
	sent time.Time
	kind int
	k    float64 // attempts already in flight to the target when it was sent
	done bool    // answered, failed, or ended
}

// number is a time-decayed average of readings plus a fitted extra wait
// per attempt in flight.
type number struct {
	has  bool
	val  float64 // average reading
	kval float64 // average attempts in flight when those were sent
	last time.Time
	// decayed sums over (k, y) for the least-squares slope of y on k
	n, sk, skk, sy, sky float64
}

type ewma struct {
	has  bool
	val  float64
	last time.Time
}

// fade is the weight left after d when weight halves every h.
func fade(d, h time.Duration) float64 {
	if d <= 0 {
		return 1
	}
	return math.Exp2(-d.Seconds() / h.Seconds())
}

func (e *ewma) add(now time.Time, y float64) {
	if !e.has {
		e.has, e.val = true, y
	} else {
		e.val += (1 - fade(now.Sub(e.last), halfLife)) * (y - e.val)
	}
	e.last = now
}

func (x *number) add(now time.Time, y, k float64) {
	if !x.has {
		x.has, x.val, x.kval = true, y, k
	} else {
		d := fade(now.Sub(x.last), halfLife)
		x.val += (1 - d) * (y - x.val)
		x.kval += (1 - d) * (k - x.kval)
		x.n, x.sk, x.skk, x.sy, x.sky = x.n*d, x.sk*d, x.skk*d, x.sy*d, x.sky*d
	}
	x.last = now
	x.n++
	x.sk += k
	x.skk += k * k
	x.sy += y
	x.sky += k * y
}

// slope is the extra wait per attempt in flight, never negative; 0 until
// the readings were taken at different loads.
func (x *number) slope() float64 {
	if x.n <= 0 {
		return 0
	}
	v := x.skk - x.sk*x.sk/x.n
	if v <= 1e-9*x.n {
		return 0
	}
	return max(0, (x.sky-x.sk*x.sy/x.n)/v)
}

func kindOf(stream bool) int {
	if stream {
		return kindStream
	}
	return kindPlain
}

// begin records an attempt sent at now.
func (s *speed) begin(kind int, now time.Time) *pending {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := &pending{sent: now, kind: kind, k: float64(s.inflight)}
	s.inflight++
	s.pending[kind] = append(s.pending[kind], p)
	return p
}

// answered records the first event of a stream or a whole plain answer;
// y is the time to the first event, or the time per output token.
func (s *speed) answered(p *pending, now time.Time, y float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p.done = true
	if now.After(s.lastBack) {
		s.lastBack = now
	}
	s.num[p.kind].add(now, y, p.k)
	if p.kind == kindStream {
		s.usual.add(now, y)
	}
}

// end closes an attempt. A timeout counts as a reading of the time waited;
// any other failure leaves the numbers to the breaker. answerTokens turns
// a plain timeout into a time per token.
func (s *speed) end(p *pending, now time.Time, timedOut bool, answerTokens float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inflight--
	if !p.done {
		p.done = true
		if timedOut {
			y := now.Sub(p.sent).Seconds()
			if p.kind == kindPlain {
				y /= answerTokens
			}
			s.num[p.kind].add(now, y, p.k)
		}
	}
	// drop closed attempts from the front here too: a model without a goal
	// never asks for the state, and the list would grow with every request.
	s.oldest(p.kind)
}

// oldest returns the oldest attempt of kind still waiting. Caller holds mu.
func (s *speed) oldest(kind int) *pending {
	q := s.pending[kind]
	for len(q) > 0 && q[0].done {
		q[0] = nil
		q = q[1:]
	}
	s.pending[kind] = q
	if len(q) == 0 {
		return nil
	}
	return q[0]
}

// state returns the expected wait for a new attempt of kind (in seconds, or
// seconds per token for plain answers) and whether the target is silent.
//
// Expected wait = number + fitted extra wait per attempt in flight x (in
// flight now - in flight usual for its readings), halved for every 20 s
// without a reading, and never below how overdue the oldest waiting attempt
// is. A target never measured has 0, so it gets tried.
//
// Silent: a stream to the target has waited longer than max(5 s, 10 x its
// usual first-event time) and nothing came back from the target since that
// stream was sent, or since its last answer if that is later.
func (s *speed) state(kind int, now time.Time, answerTokens float64) (wait float64, silent bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	x := &s.num[kind]
	if x.has {
		wait = max(0, x.val+x.slope()*(float64(s.inflight)-x.kval)) * fade(now.Sub(x.last), idleHalfLife)
	}
	if p := s.oldest(kind); p != nil {
		age := now.Sub(p.sent).Seconds()
		if kind == kindPlain {
			age /= answerTokens
		}
		wait = max(wait, age-x.val)
	}
	if s.usual.has {
		if p := s.oldest(kindStream); p != nil {
			from := p.sent
			if s.lastBack.After(from) {
				from = s.lastBack
			}
			limit := max(silentFloor, time.Duration(silentFactor*s.usual.val*float64(time.Second)))
			silent = now.Sub(from) > limit
		}
	}
	return wait, silent
}

// answerLen is the learned answer length of one model alias, in output
// tokens: the mean of the first answers, then each new one weighs 1/50.
// An alias and its goal names share one.
type answerLen struct {
	mu sync.Mutex
	v  float64
	n  int
}

func (a *answerLen) get() float64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.n == 0 {
		return defaultAnswerTokens
	}
	return max(a.v, 1)
}

func (a *answerLen) add(tokens int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.n = min(a.n+1, answerWindow)
	a.v += (float64(tokens) - a.v) / float64(a.n)
}
