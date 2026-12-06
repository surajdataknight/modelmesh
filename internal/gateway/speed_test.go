package gateway

import (
	"math"
	"testing"
	"time"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func at(d time.Duration) time.Time { return t0.Add(d) }

func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

// answer sends one attempt of kind at sent and records its answer y at got.
func answer(s *speed, kind int, sent, got time.Duration, y float64) {
	p := s.begin(kind, at(sent))
	s.answered(p, at(got), y)
	s.end(p, at(got), false, defaultAnswerTokens)
}

func TestSpeedAverageHalvesItsWeightEvery10s(t *testing.T) {
	var s speed
	answer(&s, kindStream, 0, 0, 1)
	answer(&s, kindStream, 10*time.Second, 10*time.Second, 3)
	// the old reading is 10 s older: both now weigh the same
	if w, _ := s.state(kindStream, at(10*time.Second), 1); !near(w, 2) {
		t.Fatalf("wait = %v, want 2", w)
	}
	// no reading for 20 s: the number halves (a quiet target is tried again)
	if w, _ := s.state(kindStream, at(30*time.Second), 1); !near(w, 1) {
		t.Fatalf("wait after 20 s idle = %v, want 1", w)
	}
}

func TestSpeedLearnsExtraWaitPerAttemptInFlight(t *testing.T) {
	var s speed
	// readings at 0 and 2 attempts in flight, 1 s and 3 s: 1 s extra per attempt
	answer(&s, kindStream, 0, 0, 1)
	held := []*pending{s.begin(kindPlain, at(0)), s.begin(kindPlain, at(0))}
	answer(&s, kindStream, 0, 0, 3)
	if b := s.num[kindStream].slope(); !near(b, 1) {
		t.Fatalf("slope = %v, want 1", b)
	}
	// average reading 2 s at an average of 1 in flight; 2 in flight now -> 3 s
	if w, _ := s.state(kindStream, at(0), 1); !near(w, 3) {
		t.Fatalf("wait = %v, want 3", w)
	}
	for _, p := range held {
		s.end(p, at(0), false, 1)
	}
	if w, _ := s.state(kindStream, at(0), 1); !near(w, 1) {
		t.Fatalf("wait with nothing in flight = %v, want 1", w)
	}
}

func TestSpeedOverdueAttemptRaisesTheWait(t *testing.T) {
	var s speed
	answer(&s, kindStream, 0, 0, 0.5)
	s.begin(kindStream, at(time.Second)) // no answer yet
	if w, _ := s.state(kindStream, at(1500*time.Millisecond), 1); !near(w, 0.5*math.Exp2(-1.5/20)) {
		t.Fatalf("wait = %v, want 0.5 faded for 1.5 s (not overdue yet)", w)
	}
	// 8 s waiting against a usual 0.5 s: never below 8 - 0.5
	if w, _ := s.state(kindStream, at(9*time.Second), 1); !near(w, 7.5) {
		t.Fatalf("wait = %v, want 7.5", w)
	}
	// a plain attempt is measured per output token
	var p speed
	p.begin(kindPlain, at(0))
	if w, _ := p.state(kindPlain, at(10*time.Second), 100); !near(w, 0.1) {
		t.Fatalf("plain wait = %v, want 0.1 s per token", w)
	}
}

func TestSpeedListOfOpenAttemptsStaysShort(t *testing.T) {
	// no state() calls, as for a model without a goal
	var s speed
	for i := range 1000 {
		answer(&s, i%2, 0, time.Millisecond, 0.001)
	}
	if n := len(s.pending[kindStream]) + len(s.pending[kindPlain]); n != 0 {
		t.Fatalf("%d closed attempts kept, want 0", n)
	}
	// an attempt still waiting holds the ones behind it until it ends
	hung := s.begin(kindStream, at(0))
	for range 100 {
		answer(&s, kindStream, 0, time.Millisecond, 0.001)
	}
	if n := len(s.pending[kindStream]); n != 101 {
		t.Fatalf("%d attempts kept behind a waiting one, want 101", n)
	}
	s.end(hung, at(time.Minute), false, 1)
	if n := len(s.pending[kindStream]); n != 0 || s.inflight != 0 {
		t.Fatalf("after the waiting attempt ended: %d kept, %d in flight; want 0, 0", n, s.inflight)
	}
}

func TestSpeedTimeoutCountsAsTheTimeWaited(t *testing.T) {
	var s speed
	p := s.begin(kindStream, at(0))
	s.end(p, at(30*time.Second), true, 1)
	if w, _ := s.state(kindStream, at(30*time.Second), 1); !near(w, 30) {
		t.Fatalf("wait = %v, want 30", w)
	}
	if s.usual.has {
		t.Fatal("a timeout must not feed the usual first-event time")
	}
	// a fast error leaves no reading
	var e speed
	e.end(e.begin(kindStream, at(0)), at(time.Second), false, 1)
	if e.num[kindStream].has || e.inflight != 0 {
		t.Fatalf("failed attempt left a reading or an attempt in flight: %+v", e.num[kindStream])
	}
	// a plain timeout is turned into a time per token with the answer length
	var pl speed
	pl.end(pl.begin(kindPlain, at(0)), at(120*time.Second), true, 240)
	if w, _ := pl.state(kindPlain, at(120*time.Second), 240); !near(w, 0.5) {
		t.Fatalf("plain wait = %v, want 0.5", w)
	}
}

func TestSpeedSilence(t *testing.T) {
	var s speed
	// nothing known about the target: never silent
	s.begin(kindStream, at(0))
	if _, silent := s.state(kindStream, at(time.Minute), 1); silent {
		t.Fatal("silent before any answer")
	}

	s = speed{}
	answer(&s, kindStream, 0, 100*time.Millisecond, 0.1) // usual 0.1 s, so the 5 s floor applies
	s.begin(kindStream, at(time.Second))
	if _, silent := s.state(kindStream, at(5900*time.Millisecond), 1); silent {
		t.Fatal("silent after 4.9 s")
	}
	if _, silent := s.state(kindStream, at(6100*time.Millisecond), 1); !silent {
		t.Fatal("not silent after 5.1 s")
	}
	// a plain answer from the same target is something coming back
	answer(&s, kindPlain, 6*time.Second, 6200*time.Millisecond, 0.01)
	if _, silent := s.state(kindStream, at(6300*time.Millisecond), 1); silent {
		t.Fatal("still silent after an answer came back")
	}
	if _, silent := s.state(kindStream, at(11300*time.Millisecond), 1); !silent {
		t.Fatal("not silent 5.1 s after the last answer")
	}

	// the limit is 10 x the usual first-event time when that is over 0.5 s
	s = speed{}
	answer(&s, kindStream, 0, 2*time.Second, 2)
	s.begin(kindStream, at(2*time.Second))
	if _, silent := s.state(kindStream, at(21*time.Second), 1); silent {
		t.Fatal("silent after 19 s with a usual 2 s (limit 20 s)")
	}
	if _, silent := s.state(kindStream, at(23*time.Second), 1); !silent {
		t.Fatal("not silent after 21 s with a usual 2 s")
	}
}

func TestAnswerLength(t *testing.T) {
	var a answerLen
	if a.get() != defaultAnswerTokens {
		t.Fatalf("default = %v", a.get())
	}
	a.add(100)
	a.add(300)
	if a.get() != 200 {
		t.Fatalf("mean of the first two = %v, want 200", a.get())
	}
	for range 100 {
		a.add(1000)
	}
	before := a.get()
	a.add(0)
	if got := a.get(); !near(got, before-before/answerWindow) {
		t.Fatalf("after the window a new answer weighs 1/50: %v -> %v", before, got)
	}
}
