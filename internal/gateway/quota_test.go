package gateway

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/surajdataknight/modelmesh/internal/config"
	"github.com/surajdataknight/modelmesh/internal/mock"
)

// upstream429 is a provider that refuses every request with the same 429.
type upstream429 struct {
	name       string
	retryAfter string // the Retry-After header, "" for none
	body       string
}

const (
	perDay    = "GenerateRequestsPerDayPerProjectPerModel-FreeTier"
	perMinute = "GenerateRequestsPerMinutePerProjectPerModel-FreeTier"
)

// google429 is a refusal from Google's OpenAI-compatible address, without
// the list around it. The message is the same for every limit: only quotaId
// tells them apart.
func google429(retryDelay string, quotaIDs ...string) string {
	var details []string
	if len(quotaIDs) > 0 {
		var v []string
		for _, id := range quotaIDs {
			v = append(v, `{"quotaMetric":"generativelanguage.googleapis.com/generate_content_free_tier_requests","quotaId":"`+id+`"}`)
		}
		details = append(details, `{"@type":"type.googleapis.com/google.rpc.QuotaFailure","violations":[`+strings.Join(v, ",")+`]}`)
	}
	details = append(details, `{"@type":"type.googleapis.com/google.rpc.Help","links":[{"description":"Learn more","url":"https://ai.google.dev/gemini-api/docs/rate-limits"}]}`)
	if retryDelay != "" {
		details = append(details, `{"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"`+retryDelay+`"}`)
	}
	return `{"error":{"code":429,"message":"You exceeded your current quota, please check your plan and billing details.",` +
		`"status":"RESOURCE_EXHAUSTED","details":[` + strings.Join(details, ",") + `]}}`
}

func groq429(window string) string {
	return `{"error":{"message":"Rate limit reached for model ` + "`m`" + ` on ` + window +
		`: Limit 200000, Used 199500, Requested 900. Please try again in 7m12.5s.","type":"tokens","code":"rate_limit_exceeded"}}`
}

const (
	google429Bare = `[{"error":{"code":429,"message":"Resource has been exhausted (e.g. check quota).","status":"RESOURCE_EXHAUSTED"}}]`
	openAIQuota   = `{"error":{"message":"You exceeded your current quota, please check your plan and billing details.",` +
		`"type":"insufficient_quota","param":null,"code":"insufficient_quota"}}`
)

// newLimitedHarness adds the given providers to the harness, and the model
// "limited" that targets them in order, then every mock of specs. It returns
// the number of requests each provider got.
func newLimitedHarness(t *testing.T, ups []upstream429, specs []mockSpec, mutate func(*config.Config)) (*harness, []*atomic.Int64) {
	t.Helper()
	hits := make([]*atomic.Int64, len(ups))
	h := newHarness(t, append([]mockSpec{healthy("ok")}, specs...), func(c *config.Config) {
		c.Retry.DefaultCooldown = config.Duration(5 * time.Second)
		m := config.Model{Name: "limited"}
		for i, u := range ups {
			n := new(atomic.Int64)
			hits[i] = n
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				n.Add(1)
				if u.retryAfter != "" {
					w.Header().Set("Retry-After", u.retryAfter)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = io.WriteString(w, u.body)
			}))
			t.Cleanup(s.Close)
			c.Providers = append(c.Providers, config.Provider{Name: u.name, BaseURL: s.URL + "/v1", MaxConcurrent: 4})
			m.Targets = append(m.Targets, config.Target{Provider: u.name, Model: "x"})
		}
		for _, s := range specs {
			m.Targets = append(m.Targets, config.Target{Provider: s.name, Model: "mock-small"})
		}
		c.Models = append(c.Models, m)
		if mutate != nil {
			mutate(c)
		}
	})
	return h, hits
}

// check429 sends one request to the model "limited" and checks the 429 that
// comes back: its code, and a Retry-After of wait, less the time the test
// took so far.
func check429(t *testing.T, h *harness, what string, stream bool, code string, wait time.Duration) {
	t.Helper()
	resp := h.post(context.Background(), chatBody("limited", stream, ""))
	got, _ := strconv.Atoi(resp.Header.Get("Retry-After"))
	e := decodeError(t, resp)
	if resp.StatusCode != http.StatusTooManyRequests || e.Code != code {
		t.Errorf("%s: status %d, code %q; want 429 %s", what, resp.StatusCode, e.Code, code)
	}
	if want := int(wait.Seconds()); got > want || got < want-3 {
		t.Errorf("%s: Retry-After = %d, want %d", what, got, want)
	}
}

func TestQuotaIn429Body(t *testing.T) {
	const usedUp, limited = "insufficient_quota", "upstream_rate_limited"
	cases := []struct {
		name       string
		retryAfter string
		body       string
		code       string
		wait       time.Duration
	}{
		{"google day", "", "[" + google429("37851s", perDay) + "]", usedUp, 37851 * time.Second},
		{"google day, not in a list", "", google429("37851s", perDay), usedUp, 37851 * time.Second},
		{"google day without a wait", "", "[" + google429("", perDay) + "]", usedUp, time.Hour},
		{"google minute", "", "[" + google429("20.5s", perMinute) + "]", limited, 21 * time.Second},
		{"google minute, wait over max_cooldown", "", "[" + google429("600s", perMinute) + "]", limited, time.Minute},
		{"google minute, message naming the day", "", strings.Replace(google429("20s", perMinute), "current quota", "15 requests per minute (500 per day)", 1),
			limited, 20 * time.Second},
		{"google day and minute", "", "[" + google429("58s", perMinute, perDay) + "]", usedUp, 58 * time.Second},
		{"google naming no limit", "", google429Bare, limited, 5 * time.Second},
		{"groq day", "433", groq429("tokens per day (TPD)"), usedUp, 433 * time.Second},
		{"groq day without a wait", "", groq429("requests per day (RPD)"), usedUp, time.Hour},
		{"groq minute", "7", groq429("tokens per minute (TPM)"), limited, 7 * time.Second},
		{"openai quota", "", openAIQuota, usedUp, time.Hour},
		{"day over 24 hours", "200000", groq429("tokens per day (TPD)"), usedUp, 24 * time.Hour},
		{"header before body", "30", "[" + google429("37851s", perDay) + "]", usedUp, 30 * time.Second},
		{"unusable wait in the body", "", google429("soon", perDay), usedUp, time.Hour},
		{"no limit named, over max_cooldown", "600", `{"error":{"message":"slow down"}}`, limited, time.Minute},
		{"not json", "9", "<html>Too Many Requests</html>", limited, 9 * time.Second},
		{"other json", "9", `{"error":"too many requests","details":{"a":1}}`, limited, 9 * time.Second},
		{"empty body", "", "", limited, 5 * time.Second},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h, hits := newLimitedHarness(t, []upstream429{{"a", c.retryAfter, c.body}}, nil, nil)
			check429(t, h, "refused", false, c.code, c.wait)
			check429(t, h, "skipped", true, c.code, c.wait)
			if n := hits[0].Load(); n != 1 {
				t.Errorf("provider reached %d times, want 1: it must be skipped while it cools down", n)
			}
		})
	}
}

func TestQuotaAcrossTargets(t *testing.T) {
	day := upstream429{"day", "", "[" + google429("37851s", perDay) + "]"}
	hour := upstream429{"hour", "", openAIQuota}
	minute := upstream429{"minute", "", "[" + google429("20s", perMinute) + "]"}
	for _, c := range []struct {
		name string
		ups  []upstream429
		code string
		wait time.Duration
	}{
		{"all used up", []upstream429{day, hour}, "insufficient_quota", time.Hour},
		{"minute last", []upstream429{day, minute}, "upstream_rate_limited", 20 * time.Second},
		{"day last", []upstream429{minute, day}, "upstream_rate_limited", 20 * time.Second},
	} {
		t.Run(c.name, func(t *testing.T) {
			h, hits := newLimitedHarness(t, c.ups, nil, nil)
			check429(t, h, "refused", true, c.code, c.wait)
			check429(t, h, "skipped", false, c.code, c.wait)
			if a, b := hits[0].Load(), hits[1].Load(); a != 1 || b != 1 {
				t.Errorf("providers reached %d and %d times, want once each", a, b)
			}
		})
	}
}

func TestDailyCooldownSetting(t *testing.T) {
	h, _ := newLimitedHarness(t, []upstream429{{"a", "", openAIQuota}}, nil, func(c *config.Config) {
		c.Retry.DailyCooldown = config.Duration(2 * time.Hour)
	})
	check429(t, h, "refused", false, "insufficient_quota", 2*time.Hour)
}

func TestUsedUpModelIsSkippedByFailover(t *testing.T) {
	h, hits := newLimitedHarness(t, []upstream429{{"day", "", "[" + google429("37851s", perDay) + "]"}}, []mockSpec{healthy("b")},
		func(c *config.Config) { c.Retry.MaxCooldown = config.Duration(5 * time.Second) })
	for i, attempts := range []string{"2", "1", "1"} {
		resp := h.post(context.Background(), chatBody("limited", false, ""))
		p, n := resp.Header.Get("X-ModelMesh-Provider"), resp.Header.Get("X-ModelMesh-Attempts")
		if discard(resp) != http.StatusOK || p != "b" || n != attempts {
			t.Fatalf("request %d: status %d, provider %q, attempts %q; want 200 from b in %s", i, resp.StatusCode, p, n, attempts)
		}
	}
	if n := hits[0].Load(); n != 1 {
		t.Fatalf("the used up model was reached %d times, want 1", n)
	}
	for _, ms := range h.gw.perModel {
		if ms.provider == "day" && ms.cd.Remaining() < 37800*time.Second {
			t.Fatalf("cooldown = %v, want the provider's 37851s and not max_cooldown", ms.cd.Remaining())
		}
	}
}

// A target that failed in another way may work again at any moment, so the
// client must not be told that the quota is used up, or to wait for hours.
func TestUsedUpModelBesideAFailingOne(t *testing.T) {
	fails := mockSpec{"bad", func(p *mock.Profile) { p.ErrorRate = 1 }}
	h, _ := newLimitedHarness(t, []upstream429{{"day", "", "[" + google429("37851s", perDay) + "]"}}, []mockSpec{fails},
		func(c *config.Config) {
			c.Retry.MaxAttempts = 2
			c.Breaker.FailureThreshold = 3
			last := &c.Models[len(c.Models)-1]
			last.Targets[0], last.Targets[1] = last.Targets[1], last.Targets[0]
		})
	check429(t, h, "failing one first", false, "upstream_rate_limited", time.Minute)

	// the used up one is skipped now: the other's failure decides
	resp := h.post(context.Background(), chatBody("limited", false, ""))
	if e := decodeError(t, resp); resp.StatusCode != http.StatusBadGateway || e.Code != "upstream_error" {
		t.Errorf("status %d, code %q; want 502 upstream_error", resp.StatusCode, e.Code)
	}
	resp = h.post(context.Background(), chatBody("limited", false, ""))
	if e := decodeError(t, resp); resp.StatusCode != http.StatusServiceUnavailable || e.Code != "no_available_provider" {
		t.Errorf("with its breaker open: status %d, code %q; want 503 no_available_provider", resp.StatusCode, e.Code)
	}
}

// A provider that sends the headers of a 429 and then stalls must not hold
// up the failover, and its Retry-After still counts.
func TestStalled429BodyFailsOver(t *testing.T) {
	stop := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "7")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"error":{"message":"tokens per`)
		w.(http.Flusher).Flush()
		select {
		case <-stop:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(up.Close)
	t.Cleanup(func() { close(stop) })
	h := newHarness(t, []mockSpec{healthy("b")}, func(c *config.Config) {
		c.Timeouts.Attempt = config.Duration(30 * time.Second)
		c.Timeouts.Request = config.Duration(time.Minute)
		c.Providers = append(c.Providers, config.Provider{Name: "u", BaseURL: up.URL + "/v1", MaxConcurrent: 4})
		c.Models = append(c.Models, config.Model{Name: "stalls",
			Targets: []config.Target{{Provider: "u", Model: "x"}, {Provider: "b", Model: "mock-small"}}})
	})
	start := time.Now()
	resp := h.post(context.Background(), chatBody("stalls", false, ""))
	if p := resp.Header.Get("X-ModelMesh-Provider"); discard(resp) != http.StatusOK || p != "b" {
		t.Fatalf("status %d, provider %q; want 200 from b", resp.StatusCode, p)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("failover took %v", d)
	}
	for _, ms := range h.gw.perModel {
		if ms.provider == "u" && (ms.cd.Remaining() <= time.Second || ms.cd.Remaining() > 7*time.Second) {
			t.Fatalf("cooldown = %v, want the header's 7s", ms.cd.Remaining())
		}
	}
}
