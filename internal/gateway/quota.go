package gateway

import (
	"encoding/json"
	"io"
	"strings"
	"time"

	"github.com/surajdataknight/modelmesh/internal/resilience"
)

const (
	// maxDailyCooldown caps the wait after a daily limit: a day later the
	// quota is new.
	maxDailyCooldown = 24 * time.Hour
	// limitBodyTimeout bounds reading the body of a 429, so that a provider
	// that stalls in the middle of it does not hold up the failover.
	limitBodyTimeout = time.Second
)

// limitError is what the body of a 429 may say about the limit that was hit.
type limitError struct {
	Error struct {
		Message string `json:"message"`
		Code    any    `json:"code"` // a number from Google
		Details []struct {
			Violations []struct {
				QuotaID string `json:"quotaId"`
			} `json:"violations"`
			RetryDelay string `json:"retryDelay"`
		} `json:"details"`
	} `json:"error"`
}

// readLimit reports whether the body of a 429 says that a daily quota (or
// the account's credit) is used up, and the wait it asks for, 0 if none.
//
// Google names each limit that was hit in a quotaId, and its message can be
// the same for all of them ("You exceeded your current quota"), so the message
// counts only when there is no quotaId.
func readLimit(body []byte) (daily bool, wait time.Duration) {
	// Fields of an unexpected type are left empty: a body that names no
	// limit is a plain rate limit.
	var errs []limitError // Google's OpenAI-compatible address sends a list
	_ = json.Unmarshal(body, &errs)
	if errs == nil {
		errs = make([]limitError, 1)
		_ = json.Unmarshal(body, &errs[0])
	}
	for _, le := range errs {
		e, named := le.Error, false
		for _, d := range e.Details {
			for _, v := range d.Violations {
				named = named || v.QuotaID != ""
				daily = daily || strings.Contains(v.QuotaID, "PerDay")
			}
			if w, err := time.ParseDuration(d.RetryDelay); err == nil {
				wait = max(wait, w)
			}
		}
		if !named && (e.Code == "insufficient_quota" || strings.Contains(strings.ToLower(e.Message), "per day")) {
			daily = true
		}
	}
	return daily, wait
}

// rateLimited starts the cooldown of a target that answered 429, for the
// time the provider asks for. Only this target cools down: rate limits are
// often per model, so the provider's other models are still tried.
func (g *Gateway) rateLimited(a *attemptState) *failure {
	stop := time.AfterFunc(limitBodyTimeout, func() { a.cancel(nil) })
	body, _ := io.ReadAll(io.LimitReader(a.resp.Body, 64<<10))
	stop.Stop()
	daily, inBody := readLimit(body)

	d, _ := resilience.ParseRetryAfter(a.resp.Header.Get("Retry-After"), g.now())
	if d <= 0 {
		d = inBody
	}
	retry := g.cfg.Retry
	if daily {
		if d <= 0 {
			d = retry.DailyCooldown.D()
		}
		d = min(d, maxDailyCooldown)
		a.t.daily.Start(d) // before cd: a request that sees cd sees it too
	} else {
		if d <= 0 {
			d = retry.DefaultCooldown.D()
		}
		d = min(d, retry.MaxCooldown.D())
	}
	a.t.cd.Start(d)
	f := newFailure(kindRateLimited, "upstream provider rate limited the request")
	if daily {
		f.move = moveUsedUp
	}
	f.retryAfter = min(d, retry.MaxCooldown.D())
	return f
}

// limitFailure completes a 429 for the client. When every target is cooling
// down, the wait is that of the first one to come back, and the error says so
// if all of them have used up their daily quota. Otherwise f stays as it is:
// a target that is not cooling down may answer the next request.
func limitFailure(f *failure, targets []target) *failure {
	var wait time.Duration
	allDaily := true
	for _, t := range targets {
		rem := t.cd.Remaining()
		if rem <= 0 {
			return f
		}
		if wait == 0 || rem < wait {
			wait = rem
		}
		allDaily = allDaily && t.daily.Remaining() > 0
	}
	if allDaily {
		f = newFailure(kindQuotaUsedUp, "every provider for this model has used up its daily quota")
	}
	f.retryAfter = wait
	return f
}
