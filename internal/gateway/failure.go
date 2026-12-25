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
	move    string // why the target was passed over, if another one is asked
}

// Reasons in the X-ModelMesh-Moves header.
const (
	moveBusy    = "busy"    // not reachable, answered with a server error, or no free slot
	moveSlow    = "slow"    // no answer in time (also a 504), or slower than hedge_after
	moveFull    = "full"    // over a rate limit that is not a daily one
	moveUsedUp  = "used up" // over a daily limit, or out of credit
	moveResting = "resting" // its circuit breaker is open
	moveFailed  = "failed"  // refused the gateway's key, lacks the model, or sent a broken answer
)

// The failure kinds, one per line: result, next step, breaker, then the
// client's status, error type and code, the request outcome, and the reason
// for a move.
var (
	// No attempt was made, or none is left.
	kindAllCoolingDown = failKind{"", endRequest, resilience.Ignore, http.StatusTooManyRequests, api.TypeRateLimit, "upstream_rate_limited", outUpstreamLimit, ""}
	kindQuotaUsedUp    = failKind{"", endRequest, resilience.Ignore, http.StatusTooManyRequests, api.TypeRateLimit, "insufficient_quota", outUpstreamLimit, ""}
	kindNoTarget       = failKind{"", endRequest, resilience.Ignore, http.StatusServiceUnavailable, api.TypeOverloaded, "no_available_provider", outOverloaded, ""}
	kindBudgetSpent    = failKind{"", endRequest, resilience.Ignore, http.StatusBadGateway, api.TypeUpstream, "upstream_error", outUpstreamError, ""}
	kindInternal       = failKind{"internal", endRequest, resilience.Ignore, http.StatusInternalServerError, api.TypeServer, "internal_error", outUpstreamError, ""}

	// The upstream could not be reached or answered with an error status.
	kindConnError   = failKind{"conn_error", tryAgain, resilience.Failure, http.StatusBadGateway, api.TypeUpstream, "upstream_unreachable", outUpstreamError, moveBusy}
	kindRateLimited = failKind{"rate_limited", tryAgain, resilience.Ignore, http.StatusTooManyRequests, api.TypeRateLimit, "upstream_rate_limited", outUpstreamLimit, moveFull}
	kindHTTPError   = failKind{"", tryAgain, resilience.Failure, http.StatusBadGateway, api.TypeUpstream, "upstream_error", outUpstreamError, moveBusy} // result: error_<status>
	kindAuthError   = failKind{"auth_error", tryElsewhere, resilience.Failure, http.StatusBadGateway, api.TypeUpstream, "upstream_auth_failed", outUpstreamError, moveFailed}
	kindNotFound    = failKind{"not_found", tryElsewhere, resilience.Failure, http.StatusBadGateway, api.TypeUpstream, "upstream_model_not_found", outUpstreamError, moveFailed}
	kindClientError = failKind{"client_error", endRequest, resilience.Ignore, 0, api.TypeInvalidRequest, "upstream_rejected_request", outUpstreamClient, ""} // status: the upstream's
	kindOddStatus   = failKind{"unexpected_status", tryAgain, resilience.Failure, http.StatusBadGateway, api.TypeUpstream, "upstream_error", outUpstreamError, moveFailed}

	// A success status with a broken answer.
	kindInterrupted = failKind{"interrupted", tryAgain, resilience.Failure, http.StatusBadGateway, api.TypeUpstream, "upstream_interrupted", outUpstreamError, moveBusy}
	kindTooLarge    = failKind{"too_large", endRequest, resilience.Ignore, http.StatusBadGateway, api.TypeUpstream, "upstream_response_too_large", outUpstreamError, ""}
	kindMalformed   = failKind{"malformed", tryAgain, resilience.Failure, http.StatusBadGateway, api.TypeUpstream, "upstream_malformed_response", outUpstreamError, moveFailed}
	kindErrorBody   = failKind{"error_body", tryAgain, resilience.Failure, http.StatusBadGateway, api.TypeUpstream, "upstream_error", outUpstreamError, moveBusy}
	kindErrorEvent  = failKind{"error_event", tryAgain, resilience.Failure, http.StatusBadGateway, api.TypeUpstream, "upstream_error", outUpstreamError, moveBusy}

	// A timeout, or the request ended.
	kindFirstToken     = failKind{"first_token_timeout", tryAgain, resilience.Failure, http.StatusGatewayTimeout, api.TypeTimeout, "upstream_timeout", outTimeout, moveSlow}
	kindIdle           = failKind{"idle_timeout", tryAgain, resilience.Failure, http.StatusGatewayTimeout, api.TypeTimeout, "upstream_stalled", outTimeout, moveSlow}
	kindAttemptTimeout = failKind{"attempt_timeout", tryAgain, resilience.Failure, http.StatusGatewayTimeout, api.TypeTimeout, "upstream_timeout", outTimeout, moveSlow}
	kindShutdown       = failKind{"shutdown", endRequest, resilience.Ignore, http.StatusServiceUnavailable, api.TypeOverloaded, "gateway_shutdown", outShutdown, ""}
	kindRequestTimeout = failKind{"request_timeout", endRequest, resilience.Ignore, http.StatusGatewayTimeout, api.TypeTimeout, "request_timeout", outTimeout, ""}
	kindClientClosed   = failKind{"client_closed", endRequest, resilience.Ignore, 0, "", "", outClientClosed, ""}

	// Another target answered first, so this attempt was cancelled.
	kindUnused = failKind{"unused", endRequest, resilience.Ignore, 0, "", "", "", ""}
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

// statusFailure classifies a non-2xx upstream response.
func (g *Gateway) statusFailure(a *attemptState) *failure {
	p, resp, code := a.t.p, a.resp, a.resp.StatusCode
	switch {
	case code == http.StatusTooManyRequests:
		return g.rateLimited(a)
	case code == http.StatusRequestTimeout || code >= 500:
		f := newFailure(kindHTTPError, "upstream provider returned HTTP "+strconv.Itoa(code))
		f.result = "error_" + strconv.Itoa(code)
		if code == http.StatusGatewayTimeout {
			f.move = moveSlow
		}
		return f
	case code == http.StatusUnauthorized || code == http.StatusForbidden:
		g.log.Error("upstream rejected provider credentials", "provider", p.Name, "status", code)
		return newFailure(kindAuthError, "upstream provider rejected the gateway's credentials")
	case code == http.StatusPaymentRequired:
		// The operator's bill, not the client's mistake: handled like a
		// rejected key, but the log names the real cause.
		g.log.Error("upstream provider account or key is out of credit", "provider", p.Name, "status", code)
		f := newFailure(kindAuthError, "upstream provider refused the gateway's account")
		f.move = moveUsedUp
		return f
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
	case errors.Is(cause, errNotNeeded):
		return newFailure(kindUnused, "")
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
