package gateway

import (
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"os"
	"strconv"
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

// attemptState is one attempt: the request sent to one target, and what
// reading its answer needs.
type attemptState struct {
	ctx    context.Context         // the client's request
	actx   context.Context         // this attempt; its own timeouts end it too
	cancel context.CancelCauseFunc // ends actx
	w      http.ResponseWriter
	rc     *http.ResponseController
	st     *reqState
	t      target
	tk     resilience.Ticket // this attempt's breaker ticket
	pd     *pending          // this attempt in the target's speed reading
	wd     *watchdog         // first-token and idle timeouts, streams only
	resp   *http.Response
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
//   - nothing is retried once a byte has been sent to the client.
func (g *Gateway) route(ctx context.Context, w http.ResponseWriter, rc *http.ResponseController, st *reqState) {
	var last *failure
	var tried []target
	var minCooldown time.Duration
	skippedCooldown, skippedOther := 0, 0
	maxAttempts := g.cfg.Retry.MaxAttempts
	targets := g.order(st)
	spent := make([]bool, len(targets)) // targets not to try again

	for st.attempts < maxAttempts {
		progressed := false
		for i, t := range targets {
			if st.attempts >= maxAttempts {
				break
			}
			if ctx.Err() != nil {
				g.writeFailure(w, rc, st, g.contextFailure(ctx, ctx))
				return
			}
			if spent[i] {
				continue
			}
			p := t.p
			if rem := t.cd.Remaining(); rem > 0 {
				g.m.skips.With(p.Name, "cooldown").Inc()
				skippedCooldown++
				if minCooldown == 0 || rem < minCooldown {
					minCooldown = rem
				}
				continue
			}
			tk, ok := t.br.Allow()
			if !ok {
				g.m.skips.With(p.Name, "breaker_open").Inc()
				skippedOther++
				continue
			}
			if !p.Sem.TryAcquire() {
				t.br.Done(tk, resilience.Ignore)
				g.m.skips.With(p.Name, "saturated").Inc()
				skippedOther++
				continue
			}
			if st.attempts > 0 {
				if wasTried(tried, t) {
					// A retry against a target that already failed this
					// request: this is what multiplies load on a struggling
					// provider, so it is paid for from the retry budget and
					// delayed by a jittered backoff.
					if !g.budget.TryWithdraw() {
						p.Sem.Release()
						t.br.Done(tk, resilience.Ignore)
						g.m.budgetExhausted.Inc()
						g.writeFailure(w, rc, st, last)
						return
					}
					st.retries++
					g.m.retries.With(st.route.name).Inc()
					if !sleepCtx(ctx, resilience.Backoff(st.retries, g.cfg.Retry.BaseBackoff.D(), g.cfg.Retry.MaxBackoff.D())) {
						p.Sem.Release()
						t.br.Done(tk, resilience.Ignore)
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
			tried = append(tried, t)
			st.attempts++
			done, f := g.attempt(ctx, w, rc, st, t, tk)
			p.Sem.Release()
			if done {
				return
			}
			last = f
			progressed = true
			switch f.next {
			case endRequest:
				g.writeFailure(w, rc, st, f)
				return
			case tryElsewhere:
				spent[i] = true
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

// attempt performs one upstream call. It returns done=true when a response
// (success, or a terminal error) has been written to the client; otherwise
// it returns the failure, which the caller may retry.
func (g *Gateway) attempt(ctx context.Context, w http.ResponseWriter, rc *http.ResponseController, st *reqState, t target, tk resilience.Ticket) (done bool, f *failure) {
	body, err := st.req.UpstreamBody(t.model, t.params)
	if err != nil {
		t.br.Done(tk, resilience.Ignore)
		return false, newFailure(kindInternal, "failed to encode upstream request")
	}

	a := &attemptState{ctx: ctx, w: w, rc: rc, st: st, t: t, tk: tk}
	a.actx, a.cancel = context.WithCancelCause(ctx)
	defer a.cancel(nil)
	if st.req.Stream {
		a.wd = startWatchdog(t.firstToken, t.idle, a.cancel)
		defer a.wd.stop()
	} else {
		var stop context.CancelFunc
		a.actx, stop = context.WithTimeoutCause(a.actx, t.attempt, errAttemptTimeout)
		defer stop()
	}

	a.pd = t.s.begin(kindOf(st.req.Stream), g.now())
	defer func() {
		timedOut := f != nil && (f.result == kindFirstToken.result || f.result == kindAttemptTimeout.result)
		t.s.end(a.pd, g.now(), timedOut, st.route.answer.get())
	}()
	resp, err := t.p.Do(a.actx, body, st.req.Stream, st.id)
	if err != nil {
		f := g.contextFailure(ctx, a.actx)
		if f == nil {
			f = newFailure(kindConnError, "could not reach upstream provider")
			g.log.Debug("upstream transport error", "request_id", st.id, "provider", t.p.Name, "err", err)
		}
		return g.attemptFailed(a, f)
	}
	a.resp = resp
	defer func() {
		// Cancel before closing: closing a body that is still streaming must
		// abort it, not try to drain it.
		a.cancel(nil)
		resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		f := g.statusFailure(a)
		drain(resp.Body, a.cancel) // so a 429 or 5xx does not cost a new connection
		return g.attemptFailed(a, f)
	}
	if st.req.Stream {
		return g.stream(a)
	}
	return g.complete(a)
}

// complete handles a non-streaming 2xx response. The body is read fully and
// validated before anything is written, so a broken upstream response can
// still be retried.
func (g *Gateway) complete(a *attemptState) (bool, *failure) {
	st, t, p, w, pd := a.st, a.t, a.t.p, a.w, a.pd
	limit := g.cfg.Limits.MaxResponseBytes
	data, err := io.ReadAll(io.LimitReader(a.resp.Body, limit+1))
	if err != nil {
		f := g.contextFailure(a.ctx, a.actx)
		if f == nil {
			f = newFailure(kindInterrupted, "upstream response was cut off")
		}
		return g.attemptFailed(a, f)
	}
	if int64(len(data)) > limit {
		return g.attemptFailed(a, newFailure(kindTooLarge, "upstream response exceeds max_response_bytes"))
	}
	// A success status is not enough: the body gets the same check as a
	// stream's first event.
	info := api.InspectChunk(data)
	switch {
	case !info.Valid:
		return g.attemptFailed(a, newFailure(kindMalformed, "upstream response is not a valid, non-empty JSON object"))
	case info.ErrorBody:
		return g.attemptFailed(a, newFailure(kindErrorBody, "upstream returned an error with a success status"))
	}

	g.m.attempts.With(p.Name, "success").Inc()
	t.br.Done(a.tk, resilience.Success)
	now := g.now()
	g.m.upstreamTTFT.With(p.Name).Observe(now.Sub(pd.sent).Seconds())
	st.committed, st.provider, st.upstreamModel, st.price = true, p, t.model, t.price
	st.usage = info.Usage
	st.answerBytes = info.TextBytes
	tokens := api.EstimateTokens(info.TextBytes)
	if st.usage != nil && st.usage.CompletionTokens > 0 {
		tokens = st.usage.CompletionTokens
	}
	t.s.answered(pd, now, now.Sub(pd.sent).Seconds()/float64(max(tokens, 1)))

	if g.cfg.HideUpstream {
		data = api.SetModel(data, st.req.Model)
	}
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", strconv.Itoa(len(data)))
	g.setRoutingHeaders(h, st)
	g.armClientWrite(a.rc)
	w.WriteHeader(http.StatusOK)
	st.ttfb = g.now().Sub(st.start)
	if _, err := w.Write(data); err != nil {
		st.outcome = writeOutcome(err)
		return true, nil
	}
	st.status, st.outcome = http.StatusOK, outSuccess
	return true, nil
}

// armClientWrite re-arms the write deadline before a non-streaming response:
// the one armed at request start may have passed while waiting for an
// admission slot, reading the request body or waiting on the upstream.
func (g *Gateway) armClientWrite(rc *http.ResponseController) {
	_ = rc.SetWriteDeadline(g.now().Add(g.cfg.Timeouts.ClientWrite.D()))
}

func (g *Gateway) setRoutingHeaders(h http.Header, st *reqState) {
	if !g.cfg.HideUpstream {
		h.Set("X-ModelMesh-Provider", st.provider.Name)
		h.Set("X-ModelMesh-Upstream-Model", st.upstreamModel)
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
