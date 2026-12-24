package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/surajdataknight/modelmesh/internal/api"
	"github.com/surajdataknight/modelmesh/internal/resilience"
)

// nextStep is what routing does after a failed attempt.
type nextStep int

const (
	endRequest   nextStep = iota // answer the client with this failure
	tryAgain                     // try another attempt, this target included
	tryElsewhere                 // try other targets only: this one would fail the same way
)

// failKind is one way an attempt or a request can fail.
type failKind struct {
	result  string            // attempt result in modelmesh_upstream_attempts_total
	next    nextStep          // what routing does next
	breaker resilience.Result // what the target's circuit breaker counts
	status  int               // the client's HTTP status, error type and code
	errType string
	code    string
	outcome string // the request outcome in modelmesh_requests_total and the log
}

// The failure kinds, one per line: result, next step, breaker, then the
// client's status, error type and code, and the request outcome.
var (
	// No attempt was made, or none is left.
	kindAllCoolingDown = failKind{"", endRequest, resilience.Ignore, http.StatusTooManyRequests, api.TypeRateLimit, "upstream_rate_limited", outUpstreamLimit}
	kindNoTarget       = failKind{"", endRequest, resilience.Ignore, http.StatusServiceUnavailable, api.TypeOverloaded, "no_available_provider", outOverloaded}
	kindBudgetSpent    = failKind{"", endRequest, resilience.Ignore, http.StatusBadGateway, api.TypeUpstream, "upstream_error", outUpstreamError}
	kindInternal       = failKind{"internal", endRequest, resilience.Ignore, http.StatusInternalServerError, api.TypeServer, "internal_error", outUpstreamError}

	// The upstream could not be reached or answered with an error status.
	kindConnError   = failKind{"conn_error", tryAgain, resilience.Failure, http.StatusBadGateway, api.TypeUpstream, "upstream_unreachable", outUpstreamError}
	kindRateLimited = failKind{"rate_limited", tryAgain, resilience.Ignore, http.StatusTooManyRequests, api.TypeRateLimit, "upstream_rate_limited", outUpstreamLimit}
	kindHTTPError   = failKind{"", tryAgain, resilience.Failure, http.StatusBadGateway, api.TypeUpstream, "upstream_error", outUpstreamError} // result: error_<status>
	kindAuthError   = failKind{"auth_error", tryElsewhere, resilience.Failure, http.StatusBadGateway, api.TypeUpstream, "upstream_auth_failed", outUpstreamError}
	kindNotFound    = failKind{"not_found", tryElsewhere, resilience.Failure, http.StatusBadGateway, api.TypeUpstream, "upstream_model_not_found", outUpstreamError}
	kindClientError = failKind{"client_error", endRequest, resilience.Ignore, 0, api.TypeInvalidRequest, "upstream_rejected_request", outUpstreamClient} // status: the upstream's
	kindOddStatus   = failKind{"unexpected_status", tryAgain, resilience.Failure, http.StatusBadGateway, api.TypeUpstream, "upstream_error", outUpstreamError}

	// A success status with a broken answer.
	kindInterrupted = failKind{"interrupted", tryAgain, resilience.Failure, http.StatusBadGateway, api.TypeUpstream, "upstream_interrupted", outUpstreamError}
	kindTooLarge    = failKind{"too_large", endRequest, resilience.Ignore, http.StatusBadGateway, api.TypeUpstream, "upstream_response_too_large", outUpstreamError}
	kindMalformed   = failKind{"malformed", tryAgain, resilience.Failure, http.StatusBadGateway, api.TypeUpstream, "upstream_malformed_response", outUpstreamError}
	kindErrorBody   = failKind{"error_body", tryAgain, resilience.Failure, http.StatusBadGateway, api.TypeUpstream, "upstream_error", outUpstreamError}
	kindErrorEvent  = failKind{"error_event", tryAgain, resilience.Failure, http.StatusBadGateway, api.TypeUpstream, "upstream_error", outUpstreamError}

	// A timeout, or the request ended.
	kindFirstToken     = failKind{"first_token_timeout", tryAgain, resilience.Failure, http.StatusGatewayTimeout, api.TypeTimeout, "upstream_timeout", outTimeout}
	kindIdle           = failKind{"idle_timeout", tryAgain, resilience.Failure, http.StatusGatewayTimeout, api.TypeTimeout, "upstream_stalled", outTimeout}
	kindAttemptTimeout = failKind{"attempt_timeout", tryAgain, resilience.Failure, http.StatusGatewayTimeout, api.TypeTimeout, "upstream_timeout", outTimeout}
	kindShutdown       = failKind{"shutdown", endRequest, resilience.Ignore, http.StatusServiceUnavailable, api.TypeOverloaded, "gateway_shutdown", outShutdown}
	kindRequestTimeout = failKind{"request_timeout", endRequest, resilience.Ignore, http.StatusGatewayTimeout, api.TypeTimeout, "request_timeout", outTimeout}
	kindClientClosed   = failKind{"client_closed", endRequest, resilience.Ignore, 0, "", "", outClientClosed}
)

// failure describes why an attempt (or the request) did not succeed.
type failure struct {
	failKind
	msg        string
	retryAfter time.Duration
	passBody   []byte // upstream 4xx body forwarded verbatim
	passType   string
}

func newFailure(k failKind, msg string) *failure { return &failure{failKind: k, msg: msg} }

// attemptFailed records a failed attempt in metrics and on the breaker.
func (g *Gateway) attemptFailed(a *attemptState, f *failure) (bool, *failure) {
	g.m.attempts.With(a.t.p.Name, f.result).Inc()
	a.t.br.Done(a.tk, f.breaker)
	return false, f
}

// statusFailure classifies a non-2xx upstream response. A 429 cools down
// only this target: rate limits are often per model, so the provider's
// other models are still tried.
func (g *Gateway) statusFailure(t target, resp *http.Response) *failure {
	p, code := t.p, resp.StatusCode
	switch {
	case code == http.StatusTooManyRequests:
		d, ok := resilience.ParseRetryAfter(resp.Header.Get("Retry-After"), g.now())
		if !ok || d <= 0 {
			d = g.cfg.Retry.DefaultCooldown.D()
		}
		d = min(d, g.cfg.Retry.MaxCooldown.D())
		t.cd.Start(d)
		f := newFailure(kindRateLimited, "upstream provider rate limited the request")
		f.retryAfter = d
		return f
	case code == http.StatusRequestTimeout || code >= 500:
		f := newFailure(kindHTTPError, "upstream provider returned HTTP "+strconv.Itoa(code))
		f.result = "error_" + strconv.Itoa(code)
		return f
	case code == http.StatusUnauthorized || code == http.StatusForbidden:
		g.log.Error("upstream rejected provider credentials", "provider", p.Name, "status", code)
		return newFailure(kindAuthError, "upstream provider rejected the gateway's credentials")
	case code == http.StatusPaymentRequired:
		// The operator's bill, not the client's mistake: handled like a
		// rejected key, but the log names the real cause.
		g.log.Error("upstream provider account or key is out of credit", "provider", p.Name, "status", code)
		return newFailure(kindAuthError, "upstream provider refused the gateway's account")
	case code == http.StatusNotFound:
		return newFailure(kindNotFound, "upstream provider does not serve the configured model")
	case code >= 400:
		// The request itself is invalid for the provider: retrying elsewhere
		// would fail the same way, so forward the provider's error verbatim
		// (with hide_upstream, the gateway's own error with its status).
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		ct := resp.Header.Get("Content-Type")
		if !json.Valid(b) || g.cfg.HideUpstream {
			b, ct = nil, ""
		}
		f := newFailure(kindClientError, "upstream provider rejected the request")
		f.status, f.passBody, f.passType = code, b, ct
		return f
	default:
		return newFailure(kindOddStatus, "unexpected upstream status "+strconv.Itoa(code))
	}
}

// contextFailure explains a cancelled context, or returns nil if neither
// ctx (request) nor actx (attempt) is done.
func (g *Gateway) contextFailure(ctx, actx context.Context) *failure {
	if ctx.Err() != nil {
		switch cause := context.Cause(ctx); {
		case errors.Is(cause, errShutdown):
			return newFailure(kindShutdown, "gateway is shutting down")
		case errors.Is(cause, errRequestTimeout):
			return newFailure(kindRequestTimeout, "request deadline exceeded")
		default:
			return newFailure(kindClientClosed, "")
		}
	}
	if actx.Err() == nil {
		return nil
	}
	switch cause := context.Cause(actx); {
	case errors.Is(cause, errFirstTokenTimeout):
		return newFailure(kindFirstToken, "upstream did not start streaming within the first-token timeout")
	case errors.Is(cause, errIdleTimeout):
		return newFailure(kindIdle, "upstream stream stalled")
	case errors.Is(cause, errAttemptTimeout):
		return newFailure(kindAttemptTimeout, "upstream did not respond within the attempt timeout")
	}
	return nil
}

// writeFailure writes the final pre-commit error response.
func (g *Gateway) writeFailure(w http.ResponseWriter, rc *http.ResponseController, st *reqState, f *failure) {
	if f == nil {
		f = newFailure(kindBudgetSpent, "upstream request failed and the retry budget is exhausted")
	}
	st.outcome, st.errCode = f.outcome, f.code
	if f.outcome == outClientClosed {
		return // nobody is listening
	}
	st.status = f.status
	g.armClientWrite(rc)
	if f.retryAfter > 0 {
		w.Header().Set("Retry-After", retryAfterHeader(f.retryAfter))
	}
	if f.passBody != nil {
		w.Header().Set("Content-Type", f.passType)
		w.WriteHeader(f.status)
		_, _ = w.Write(f.passBody)
		return
	}
	writeError(w, f.status, f.errType, f.code, "", f.msg)
}
