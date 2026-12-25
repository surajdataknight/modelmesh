package gateway

import (
	"bytes"
	"context"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/surajdataknight/modelmesh/internal/api"
	"github.com/surajdataknight/modelmesh/internal/resilience"
)

// Where an attempt stands in a race between two targets.
const (
	raceNone int32 = iota // no other attempt runs beside it: its first event will do
	raceOn                // another may start: it has to begin the answer itself
	raceLost              // the other one answered first
)

// racer is what an attempt needs when a second one may run beside it. Its
// zero value is an attempt on its own.
type racer struct {
	race   atomic.Int32 // raceNone, raceOn or raceLost
	held   [][]byte     // events after the first, read during the race and not sent yet
	detach func() bool  // unties the attempt from the client's request
	end    context.CancelCauseFunc
	unlink func() bool // unties it from the gateway's shutdown again
}

// result is the end of one attempt's open.
type result struct {
	a *attemptState
	f *failure // nil: a can be sent to the client
}

// race makes one attempt, and one more beside it when the first has not begun
// its answer after hedge_after. The first to begin wins and gives the client
// the whole answer; nothing of the other is sent. sent is false when nothing
// has been sent to the client; failed then holds what failed, in order.
//
// A stream begins with its first text or tool call, not with its first event:
// many models send an empty event at once and the text much later. Events that
// come before that are held back until the race is decided.
func (g *Gateway) race(w http.ResponseWriter, rc *http.ResponseController, wk *walk, a *attemptState) (failed []result, sent bool) {
	results := make(chan result, 2) // room for both: a loser never blocks on it
	ask := func(a *attemptState) {
		a.untie(wk.ctx)
		go func() { results <- result{a, g.open(a)} }()
	}
	ask(a)
	timer := time.NewTimer(wk.st.route.hedge)
	defer timer.Stop()
	var second *attemptState
	for {
		select {
		case <-timer.C:
			if second = g.second(wk, a); second != nil {
				ask(second)
			} else {
				a.race.Store(raceNone)
			}
		case r := <-results:
			other := second
			if r.a == second {
				other = a
			}
			if other != nil && len(failed) > 0 {
				other = nil // it has failed before
			}
			if r.f == nil {
				if other != nil {
					g.lose(other, other == a)
					go func() { g.settle(<-results) }()
				}
				defer g.close(r.a)
				g.send(w, rc, r.a)
				return nil, true
			}
			g.close(r.a)
			failed = append(failed, r)
			if other == nil {
				return failed, false
			}
			other.race.Store(raceNone)
		}
	}
}

// second picks the target to ask beside a slow one: the next that this request
// has not asked yet and that can take a request now. nil if there is none, or
// if the attempts or the retry budget do not allow it: each second target
// spends one token, so that hedging cannot double the load on slow providers.
func (g *Gateway) second(wk *walk, slow *attemptState) *attemptState {
	st := wk.st
	if st.attempts >= g.cfg.Retry.MaxAttempts || wk.ctx.Err() != nil {
		return nil
	}
	moves := len(st.moves)
	wk.passOver(slow.i, moveSlow)
	for i, t := range wk.targets {
		if wk.places[i].spent || wasTried(wk.tried, t) {
			continue
		}
		tk, _, skip := g.take(t)
		if skip != "" {
			wk.passOver(i, skipMove(t, skip))
			continue
		}
		if !g.budget.TryWithdraw() {
			g.giveBack(t, tk)
			g.m.budgetExhausted.Inc()
			break
		}
		st.hedges++
		g.m.hedges.With(st.route.name).Inc()
		return wk.newAttempt(i, tk)
	}
	st.moves = st.moves[:moves] // the slow one goes on alone: no move after all
	return nil
}

// lose ends an attempt that another one beat. The one asked first was slow, and
// is left to run until its whole plain answer, or until a stream shows that it
// works (see hold): only that tells a slow model from one that never answers,
// and a breaker that is told nothing would never open for the second kind. Its
// own timeouts still apply.
// The one asked second has done nothing wrong and is cancelled.
func (g *Gateway) lose(a *attemptState, first bool) {
	a.race.Store(raceLost)
	a.detach() // the client's request may end first now
	if first {
		a.unlink = context.AfterFunc(g.unseen, func() { a.end(errShutdown) })
		return
	}
	a.cancel(errNotNeeded)
}

// settle closes an attempt that lost. open has recorded a failure already.
func (g *Gateway) settle(r result) {
	if r.f == nil {
		g.m.attempts.With(r.a.t.p.Name, kindUnused.result).Inc()
		r.a.t.br.Done(r.a.tk, resilience.Success)
	}
	g.close(r.a)
}

// untie gives a its own context, which ends with the client's request until
// detach is called.
func (a *attemptState) untie(ctx context.Context) {
	a.race.Store(raceOn)
	a.ctx, a.end = context.WithCancelCause(context.WithoutCancel(ctx))
	a.actx, a.cancel = context.WithCancelCause(a.ctx)
	a.detach = context.AfterFunc(ctx, func() { a.end(context.Cause(ctx)) })
}

// hold reads a stream on until the answer itself begins, keeping the events
// that come before it, at most max_event_bytes of them. It stops early once no
// other attempt can win any more. One that has lost needs one more event: a
// model may send an empty event at once and then hang.
func (g *Gateway) hold(a *attemptState) *failure {
	info := a.info
	if info.HasContent || info.HasTool {
		return nil
	}
	a.data = bytes.Clone(a.data) // the reader reuses its buffer
	for size := len(a.data); a.race.Load() != raceNone && size <= g.cfg.Limits.MaxEventBytes; {
		a.wd.kick()
		ev, err := a.rd.Next()
		a.wd.stop()
		if err != nil {
			return g.preCommitStreamFailure(a, err)
		}
		a.held = append(a.held, bytes.Clone(ev))
		size += len(ev)
		if string(ev) == "[DONE]" {
			return nil // an answer without text
		}
		info = api.InspectChunk(ev)
		switch {
		case !info.Valid:
			return newFailure(kindMalformed, "upstream sent an invalid stream event")
		case info.ErrorBody:
			return newFailure(kindErrorEvent, "upstream reported an error before its answer")
		case info.HasContent || info.HasTool || a.race.Load() == raceLost:
			return nil
		}
	}
	return nil
}

// next returns the stream's next event: one held back during a race, else the
// next from the provider. The idle window covers only waits on the provider:
// time spent writing to a slow client must not count against it.
func (a *attemptState) next() ([]byte, error) {
	if len(a.held) > 0 {
		ev := a.held[0]
		a.held = a.held[1:]
		return ev, nil
	}
	a.wd.kick()
	ev, err := a.rd.Next()
	a.wd.stop()
	return ev, err
}

// nextIsHere reports whether next will not block on the network.
func (a *attemptState) nextIsHere() bool { return len(a.held) > 0 || a.rd.EventBuffered() }
