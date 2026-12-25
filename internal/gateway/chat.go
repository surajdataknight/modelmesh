package gateway

import (
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/surajdataknight/modelmesh/internal/api"
	"github.com/surajdataknight/modelmesh/internal/config"
	"github.com/surajdataknight/modelmesh/internal/provider"
	"github.com/surajdataknight/modelmesh/internal/resilience"
)

// Outcomes recorded in modelmesh_requests_total and the access log.
const (
	outSuccess        = "success"
	outBadRequest     = "bad_request"
	outModelNotFound  = "model_not_found"
	outRateLimited    = "rate_limited"
	outOverloaded     = "overloaded"
	outUpstreamClient = "upstream_client_error"
	outUpstreamError  = "upstream_error"
	outUpstreamLimit  = "upstream_rate_limited"
	outTimeout        = "timeout"
	outInterrupted    = "interrupted"
	outClientClosed   = "client_closed"
	outSlowClient     = "slow_client"
	outShutdown       = "shutdown"
)

// reqState accumulates what happened to one request for logs and metrics.
type reqState struct {
	id            string
	key           *apiKey
	start         time.Time
	route         *route
	req           *api.ChatRequest
	attempts      int
	retries       int
	failovers     int
	hedges        int // second targets asked beside a slow one, at most 1
	moves         []move
	provider      *provider.Provider
	upstreamModel string
	price         config.Price // of the target that answered
	committed     bool
	ttfb          time.Duration
	usage         *api.Usage
	answerBytes   int // answer text, for the estimate when there is no usage
	outcome       string
	status        int
	errCode       string
}

// commit records the target whose answer goes to the client.
func (st *reqState) commit(t target) {
	st.committed, st.provider, st.upstreamModel, st.price = true, t.p, t.model, t.price
}

// move is a target that was passed over, and why.
type move struct {
	i      int // its place in the request's list
	model  string
	reason string
}

func (g *Gateway) handleChat(w http.ResponseWriter, r *http.Request) {
	g.active.Add(1)
	defer g.active.Done()
	st := &reqState{id: requestID(r.Context()), start: g.now()}
	st.key, _ = r.Context().Value(ctxAPIKey).(*apiKey)
	defer g.finish(st)

	if b := st.key.bucket; b != nil {
		if ok, wait := b.Allow(); !ok {
			g.m.shed.With("key_rate_limit").Inc()
			w.Header().Set("Retry-After", retryAfterHeader(wait))
			g.fail(w, st, http.StatusTooManyRequests, api.TypeRateLimit, "rate_limit_exceeded", outRateLimited,
				"rate limit exceeded for this API key")
			return
		}
	}

	rc := http.NewResponseController(w)
	if !g.admit.Acquire(r.Context(), g.cfg.Limits.AdmissionWait.D()) {
		g.m.shed.With("concurrency").Inc()
		g.armClientWrite(rc)
		w.Header().Set("Retry-After", "1")
		g.fail(w, st, http.StatusServiceUnavailable, api.TypeOverloaded, "gateway_overloaded", outOverloaded,
			"gateway is at its concurrency limit; retry later")
		return
	}
	defer g.admit.Release()
	g.m.inflight.Add(1)
	defer g.m.inflight.Add(-1)

	_ = rc.SetReadDeadline(g.now().Add(g.cfg.Timeouts.BodyRead.D()))
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, g.cfg.Limits.MaxBodyBytes))
	g.armClientWrite(rc)
	if err != nil {
		// The read deadline stays set: net/http drains the unread body
		// after this handler returns, and would otherwise wait on the client.
		var tooLarge *http.MaxBytesError
		switch {
		case errors.As(err, &tooLarge):
			g.fail(w, st, http.StatusRequestEntityTooLarge, api.TypeInvalidRequest, "request_too_large", outBadRequest,
				"request body exceeds "+strconv.FormatInt(g.cfg.Limits.MaxBodyBytes, 10)+" bytes")
		case errors.Is(err, os.ErrDeadlineExceeded):
			// Close the connection: otherwise net/http would try to discard
			// the unread body before sending this response, waiting on the
			// same slow client.
			w.Header().Set("Connection", "close")
			g.fail(w, st, http.StatusRequestTimeout, api.TypeInvalidRequest, "body_read_timeout", outBadRequest,
				"timed out reading request body")
		default:
			// Broken framing, or a client that went away. Answer either way:
			// returning without writing would send an empty 200.
			outcome := outBadRequest
			if r.Context().Err() != nil {
				outcome = outClientClosed
			}
			w.Header().Set("Connection", "close")
			g.fail(w, st, http.StatusBadRequest, api.TypeInvalidRequest, "invalid_request", outcome,
				"could not read request body")
		}
		return
	}
	_ = rc.SetReadDeadline(time.Time{})

	req, rerr := api.ParseChatRequest(body)
	if rerr != nil {
		st.status, st.errCode, st.outcome = http.StatusBadRequest, "invalid_request", outBadRequest
		writeError(w, http.StatusBadRequest, api.TypeInvalidRequest, "invalid_request", rerr.Param, rerr.Message)
		return
	}
	st.req = req
	rt, ok := g.routes[req.Model]
	if !ok {
		g.fail(w, st, http.StatusNotFound, api.TypeNotFound, "model_not_found", outModelNotFound,
			"model "+strconv.Quote(req.Model)+" is not configured")
		return
	}
	st.route = rt
	g.budget.Deposit()

	ctx, cancel := context.WithTimeoutCause(r.Context(), g.cfg.Timeouts.Request.D(), errRequestTimeout)
	defer cancel()
	g.route(ctx, w, rc, st)
}

// walk is one request's way through its targets.
type walk struct {
	ctx     context.Context // the client's request
	st      *reqState
	targets []target
	tried   []target // targets asked, in order
	round   int      // rounds begun over the whole list, from 1
	places  []place  // one for each target
}

// place is what a walk knows about one target.
type place struct {
	spent bool // not to be asked again
	asked int  // the last round that asked it
}

// newAttempt records and prepares an attempt on target i, admitted by take.
func (wk *walk) newAttempt(i int, tk resilience.Ticket) *attemptState {
	t := wk.targets[i]
	wk.tried = append(wk.tried, t)
	wk.places[i].asked = wk.round
	wk.st.attempts++
	return &attemptState{st: wk.st, i: i, t: t, tk: tk, ctx: wk.ctx, moves: len(wk.st.moves)}
}

// passOver notes why target i does not answer; the first reason stays.
func (wk *walk) passOver(i int, reason string) {
	for _, m := range wk.st.moves {
		if m.i == i {
			return
		}
	}
	wk.st.moves = append(wk.st.moves, move{i, wk.targets[i].model, reason})
}

// skipMove is the reason for a move past a target that take has skipped.
func skipMove(t target, skip string) string {
	switch {
	case skip == "breaker_open":
		return moveResting
	case skip == "saturated":
		return moveBusy
	case t.daily.Remaining() > 0:
		return moveUsedUp
	}
	return moveFull
}

// take admits one attempt to a target: it takes a breaker ticket and one of
// the provider's slots. If the target cannot be asked now, skip says why, and
// wait how long a cooldown still lasts.
func (g *Gateway) take(t target) (tk resilience.Ticket, wait time.Duration, skip string) {
	if wait = t.cd.Remaining(); wait > 0 {
		skip = "cooldown"
	} else if tk, ok := t.br.Allow(); !ok {
		skip = "breaker_open"
	} else if !t.p.Sem.TryAcquire() {
		t.br.Done(tk, resilience.Ignore)
		skip = "saturated"
	} else {
		return tk, 0, ""
	}
	g.m.skips.With(t.p.Name, skip).Inc()
	return tk, wait, skip
}

// giveBack undoes take for an attempt that is not made after all.
func (g *Gateway) giveBack(t target, tk resilience.Ticket) {
	t.p.Sem.Release()
	t.br.Done(tk, resilience.Ignore)
}

// route walks the target list until an attempt commits a response or the
// request runs out of attempts, budget, or time. Rules:
//   - a target is skipped (no attempt) while in 429 cooldown, while its
//     breaker is open, or while its concurrency limit is full;
//   - moving to a target (provider and model) not yet tried (failover)
//     happens immediately and does not spend retry budget, even when it is
//     another model on a provider already tried;
//   - re-trying a target already tried for this request spends one
//     retry-budget token and waits a full-jitter backoff;
//   - a target that answered 401, 402, 403 or 404 is not tried again for
//     this request: the same call would get the same answer;
//   - with hedge_after, a target that is slow gets one more beside it, once
//     per request (see race);
//   - nothing is retried once a byte has been sent to the client.
func (g *Gateway) route(ctx context.Context, w http.ResponseWriter, rc *http.ResponseController, st *reqState) {
	var last *failure
	var minCooldown time.Duration
	skippedCooldown, skippedOther := 0, 0
	maxAttempts := g.cfg.Retry.MaxAttempts
	targets := g.order(st)
	wk := &walk{ctx: ctx, st: st, targets: targets, places: make([]place, len(targets))}

	for st.attempts < maxAttempts {
		progressed := false
		wk.round++
		for i, t := range targets {
			if st.attempts >= maxAttempts {
				break
			}
			if ctx.Err() != nil {
				g.writeFailure(w, rc, st, g.contextFailure(ctx, ctx))
				return
			}
			if pl := wk.places[i]; pl.spent || pl.asked == wk.round {
				continue // the second case: asked beside a slow one
			}
			tk, wait, skip := g.take(t)
			if skip != "" {
				wk.passOver(i, skipMove(t, skip))
			}
			if skip == "cooldown" {
				skippedCooldown++
				if minCooldown == 0 || wait < minCooldown {
					minCooldown = wait
				}
				continue
			}
			if skip != "" {
				skippedOther++
				continue
			}
			if st.attempts > 0 {
				if wasTried(wk.tried, t) {
					// A retry against a target that already failed this
					// request: this is what multiplies load on a struggling
					// provider, so it is paid for from the retry budget and
					// delayed by a jittered backoff.
					if !g.budget.TryWithdraw() {
						g.giveBack(t, tk)
						g.m.budgetExhausted.Inc()
						g.writeFailure(w, rc, st, last)
						return
					}
					st.retries++
					g.m.retries.With(st.route.name).Inc()
					if !sleepCtx(ctx, resilience.Backoff(st.retries, g.cfg.Retry.BaseBackoff.D(), g.cfg.Retry.MaxBackoff.D())) {
						g.giveBack(t, tk)
						g.writeFailure(w, rc, st, g.contextFailure(ctx, ctx))
						return
					}
				} else {
					// Failover to a target not yet tried: immediate and not
					// budgeted. It does not repeat the call that failed, and
					// its amplification is bounded by the target list and
					// max_attempts.
					st.failovers++
					g.m.failovers.With(st.route.name).Inc()
				}
			}
			progressed = true
			a := wk.newAttempt(i, tk)
			if st.route.hedge > 0 && st.hedges == 0 {
				failed, sent := g.race(w, rc, wk, a)
				if sent {
					return
				}
				last = wk.failed(failed...)
			} else {
				f := g.attempt(w, rc, a)
				if f == nil {
					return
				}
				last = wk.failed(result{a, f})
			}
			if last.next == endRequest {
				g.writeFailure(w, rc, st, last)
				return
			}
		}
		if !progressed {
			break
		}
	}

	if last == nil {
		// No attempt was possible at all.
		if skippedCooldown > 0 && skippedOther == 0 {
			last = newFailure(kindAllCoolingDown, "all providers for this model are rate limited; retry later")
			last.retryAfter = minCooldown
		} else {
			last = newFailure(kindNoTarget, "no provider for this model is currently available (circuit open or at capacity)")
			last.retryAfter = time.Second
		}
	}
	if last.outcome == outUpstreamLimit {
		last = limitFailure(last, targets)
	}
	g.writeFailure(w, rc, st, last)
}

// failed notes the targets not to ask again and returns the failure that
// decides what comes next: the last one, unless one of them ends the request.
func (wk *walk) failed(rs ...result) *failure {
	last := rs[len(rs)-1].f
	for _, r := range rs {
		wk.passOver(r.a.i, r.f.move)
		switch r.f.next {
		case endRequest:
			return r.f
		case tryElsewhere:
			wk.places[r.a.i].spent = true
		}
	}
	return last
}

// sendPlain gives a whole non-streaming answer to the client.
func (g *Gateway) sendPlain(w http.ResponseWriter, rc *http.ResponseController, a *attemptState) {
	st, t, data := a.st, a.t, a.data
	g.m.attempts.With(t.p.Name, "success").Inc()
	t.br.Done(a.tk, resilience.Success)
	st.commit(t)
	g.account(st, a.info)

	if g.cfg.HideUpstream {
		data = api.SetModel(data, st.req.Model)
	}
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", strconv.Itoa(len(data)))
	g.setRoutingHeaders(h, a)
	g.armClientWrite(rc)
	w.WriteHeader(http.StatusOK)
	st.ttfb = g.now().Sub(st.start)
	if _, err := w.Write(data); err != nil {
		st.outcome = writeOutcome(err)
		return
	}
	st.status, st.outcome = http.StatusOK, outSuccess
}

// armClientWrite re-arms the write deadline before a non-streaming response:
// the one armed at request start may have passed while waiting for an
// admission slot, reading the request body or waiting on the upstream.
func (g *Gateway) armClientWrite(rc *http.ResponseController) {
	_ = rc.SetWriteDeadline(g.now().Add(g.cfg.Timeouts.ClientWrite.D()))
}

// setRoutingHeaders names the target that answers, and those passed over
// before it was asked: what came later did not lead to it.
func (g *Gateway) setRoutingHeaders(h http.Header, a *attemptState) {
	st := a.st
	if !g.cfg.HideUpstream {
		h.Set("X-ModelMesh-Provider", st.provider.Name)
		h.Set("X-ModelMesh-Upstream-Model", st.upstreamModel)
		var moves []string
		for _, m := range st.moves[:a.moves] {
			if m.i != a.i { // it may have failed once and answered when asked again
				moves = append(moves, m.model+"|"+m.reason)
			}
		}
		if len(moves) > 0 {
			h.Set("X-ModelMesh-Moves", strings.Join(moves, ", "))
		}
	}
	h.Set("X-ModelMesh-Attempts", strconv.Itoa(st.attempts))
}

// fail writes an error response for failures that happen before routing.
func (g *Gateway) fail(w http.ResponseWriter, st *reqState, status int, typ, code, outcome, msg string) {
	st.status, st.errCode, st.outcome = status, code, outcome
	writeError(w, status, typ, code, "", msg)
}

func writeOutcome(err error) string {
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return outSlowClient
	}
	return outClientClosed
}

func retryAfterHeader(d time.Duration) string {
	return strconv.Itoa(int(math.Ceil(max(d.Seconds(), 1))))
}

// wasTried reports whether the same model on the same provider is in tried.
func wasTried(tried []target, t target) bool {
	for _, x := range tried {
		if x.p == t.p && x.model == t.model {
			return true
		}
	}
	return false
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
