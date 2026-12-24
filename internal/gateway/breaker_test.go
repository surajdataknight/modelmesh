package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/surajdataknight/modelmesh/internal/config"
	"github.com/surajdataknight/modelmesh/internal/metrics"
	"github.com/surajdataknight/modelmesh/internal/mock"
)

// newTwoModelHarness starts one provider "p" serving two models, "a" and
// "b", each from its own mock (picked by the model in the request body),
// and a gateway with the aliases "ma" (p/a), "mb" (p/b) and "ab" (p/a, then
// p/b).
func newTwoModelHarness(t *testing.T, setA func(*mock.Profile), log *slog.Logger) *harness {
	t.Helper()
	mocks := map[string]*mock.Server{}
	for name, set := range map[string]func(*mock.Profile){"a": setA, "b": nil} {
		p := mock.DefaultProfile()
		p.TTFT = 0
		p.OutputTokens = 8
		if set != nil {
			set(&p)
		}
		ms, err := mock.New(p)
		if err != nil {
			t.Fatal(err)
		}
		mocks[name] = ms
	}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req struct {
			Model string `json:"model"`
		}
		_ = json.Unmarshal(body, &req)
		r.Body = io.NopCloser(bytes.NewReader(body))
		ms, ok := mocks[req.Model]
		if !ok {
			http.Error(w, "unknown model", http.StatusNotFound)
			return
		}
		ms.ServeHTTP(w, r)
	}))
	t.Cleanup(up.Close)

	cfg := testConfig()
	cfg.Providers = []config.Provider{{Name: "p", BaseURL: up.URL + "/v1", MaxConcurrent: 64}}
	cfg.Models = []config.Model{
		{Name: "ma", Targets: []config.Target{{Provider: "p", Model: "a"}}},
		{Name: "mb", Targets: []config.Target{{Provider: "p", Model: "b"}}},
		{Name: "ab", Targets: []config.Target{{Provider: "p", Model: "a"}, {Provider: "p", Model: "b"}}},
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("test config invalid: %v", err)
	}
	gw, err := New(cfg, log, metrics.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, cfg: cfg, gw: gw, mocks: mocks}
	h.ts = httptest.NewServer(gw.Handler())
	h.client = &http.Client{Transport: &http.Transport{DisableCompression: true}}
	t.Cleanup(func() {
		h.client.CloseIdleConnections()
		h.ts.Close()
		gw.CloseIdleConnections()
	})
	return h
}

func hang(p *mock.Profile) { p.HangRate = 1 }

// discard reads and closes a response, returning its status.
func discard(resp *http.Response) int {
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode
}

func TestHungModelLeavesOtherModelsAvailable(t *testing.T) {
	h := newTwoModelHarness(t, hang, nil)
	ctx := context.Background()
	// 3 attempts, then 2: five first-token timeouts open the breaker of p/a.
	discard(h.post(ctx, chatBody("ma", true, "")))
	discard(h.post(ctx, chatBody("ma", true, "")))
	if n := h.mockRequests("a"); n != 5 {
		t.Fatalf("model a reached %d times, want 5", n)
	}
	resp := h.post(ctx, chatBody("ma", true, ""))
	if e := decodeError(t, resp); resp.StatusCode != http.StatusServiceUnavailable || e.Code != "no_available_provider" {
		t.Fatalf("model a with an open breaker: status %d, code %q", resp.StatusCode, e.Code)
	}
	if n := h.mockRequests("a"); n != 5 {
		t.Fatalf("an open breaker must stop attempts to model a; it was reached %d times", n)
	}

	resp = h.post(ctx, chatBody("mb", true, ""))
	if resp.StatusCode != http.StatusOK {
		e := decodeError(t, resp)
		t.Fatalf("model b on the same provider: status %d, code %q; a hung model a must not shut it out", resp.StatusCode, e.Code)
	}
	if r := readStream(resp); !r.done || r.content == 0 {
		t.Fatalf("model b stream = %+v", r)
	}
}

func TestOtherModelSuccessesDoNotHideHungModel(t *testing.T) {
	h := newTwoModelHarness(t, hang, nil)
	ctx := context.Background()
	for range 4 {
		discard(h.post(ctx, chatBody("ma", true, "")))
		for range 3 {
			if r := readStream(h.post(ctx, chatBody("mb", true, ""))); !r.done {
				t.Fatalf("model b stream = %+v", r)
			}
		}
	}
	// Model b's answers must not reset model a's failure count: its breaker
	// opens after 5 failures, so later requests to a are not sent.
	if n := h.mockRequests("a"); n != 5 {
		t.Fatalf("hung model a reached %d times, want 5", n)
	}
}

// setCut makes a mock break every stream (1) or none (0) from now on.
func (h *harness) setCut(name string, rate float64) {
	h.t.Helper()
	p := h.mocks[name].Profile()
	p.CutRate = rate
	if err := h.mocks[name].SetProfile(p); err != nil {
		h.t.Fatal(err)
	}
}

func TestBrokenStreamsOpenBreaker(t *testing.T) {
	h := newHarness(t, []mockSpec{healthy("a"), healthy("b")},
		func(c *config.Config) { c.Breaker.OpenDuration = config.Duration(300 * time.Millisecond) })
	send := func() (string, streamResult) {
		resp := h.post(context.Background(), chatBody("m", true, ""))
		return resp.Header.Get("X-ModelMesh-Provider"), readStream(resp)
	}
	state := func(want string) func() bool {
		return func() bool { return h.breaker("a", "mock-small") == want }
	}

	if from, r := send(); from != "a" || !r.done {
		t.Fatalf("stream from %q = %+v; want a clean one from a", from, r)
	}
	eventually(t, "clean stream recorded", func() bool { return h.gw.m.inflight.Value() == 0 })

	// Now every stream of a starts well and then breaks: the fifth is the last.
	h.setCut("a", 1)
	for i := range 5 {
		if from, r := send(); from != "a" || r.done || r.errEv == nil {
			t.Fatalf("stream %d from %q = %+v; want a broken one from a", i+1, from, r)
		}
	}
	eventually(t, "breaker open after 5 broken streams", state("open"))
	if from, r := send(); from != "b" || !r.done {
		t.Fatalf("stream from %q = %+v; want a clean one from b", from, r)
	}

	// The probe's stream breaks too: one is enough to open it again.
	time.Sleep(350 * time.Millisecond)
	if from, r := send(); from != "a" || r.done {
		t.Fatalf("probe from %q = %+v; want a broken stream from a", from, r)
	}
	eventually(t, "breaker open again after the probe's stream broke", state("open"))

	h.setCut("a", 0)
	time.Sleep(350 * time.Millisecond)
	for range 2 {
		if from, r := send(); from != "a" || !r.done {
			t.Fatalf("after recovery: stream from %q = %+v; want a clean one from a", from, r)
		}
	}
	if !state("closed")() {
		t.Fatal("breaker still open after a clean stream")
	}
}

func TestSomeBrokenStreamsLeaveBreakerClosed(t *testing.T) {
	// 12 streams run side by side and every other one breaks half-way, so all
	// 6 broken ones end before the first clean one does. That is a provider
	// with half its streams intact, not a dead one.
	h := newHarness(t, []mockSpec{{"a", func(p *mock.Profile) { p.TokensPerSecond = 20 }}}, nil)
	var streams []*http.Response
	for i := range 12 {
		h.setCut("a", float64(i%2))
		streams = append(streams, h.post(context.Background(), chatBody("a-only", true, "")))
	}
	clean := 0
	for _, resp := range streams {
		if readStream(resp).done {
			clean++
		}
	}
	if clean != 6 {
		t.Fatalf("%d of 12 streams were clean, want 6", clean)
	}
	eventually(t, "all streams recorded", func() bool { return h.gw.m.inflight.Value() == 0 })
	if n := h.gw.m.breakerTransitions.With("a", "mock-small", "open").Value(); n != 0 {
		t.Fatalf("breaker opened %v times, want 0", n)
	}
}

func TestSecondModelOnSameProviderIsFailover(t *testing.T) {
	h := newTwoModelHarness(t, func(p *mock.Profile) { p.ErrorRate = 1 }, nil)
	full := h.gw.budget.Tokens()
	for i, stream := range []bool{false, true} {
		resp := h.post(context.Background(), chatBody("ab", stream, ""))
		model, attempts := resp.Header.Get("X-ModelMesh-Upstream-Model"), resp.Header.Get("X-ModelMesh-Attempts")
		if discard(resp) != http.StatusOK || model != "b" || attempts != "2" {
			t.Fatalf("stream=%v: status %d, model %q, attempts %q; want 200 from b after one attempt on a",
				stream, resp.StatusCode, model, attempts)
		}
		if n := h.mockRequests("a"); n != uint64(i+1) {
			t.Fatalf("stream=%v: model a reached %d times, want %d", stream, n, i+1)
		}
	}
	// Model b is a different target, so moving to it is a failover: no
	// retry, no backoff and no retry budget, even on the same provider.
	if r, f := h.gw.m.retries.With("ab").Value(), h.gw.m.failovers.With("ab").Value(); r != 0 || f != 2 {
		t.Fatalf("retries = %v, failovers = %v; want 0 and 2", r, f)
	}
	if got := h.gw.budget.Tokens(); got < full-0.5 {
		t.Fatalf("retry budget went from %.2f to %.2f; a failover must not spend it", full, got)
	}
}

func TestRateLimitedModelLeavesOtherModelsAvailable(t *testing.T) {
	h := newTwoModelHarness(t, func(p *mock.Profile) {
		p.RateLimitRate = 1
		p.RetryAfter = config.Duration(5 * time.Second)
	}, nil)
	ctx := context.Background()
	for i := range 2 {
		resp := h.post(ctx, chatBody("ma", false, ""))
		if e := decodeError(t, resp); resp.StatusCode != http.StatusTooManyRequests || e.Code != "upstream_rate_limited" {
			t.Fatalf("model a, request %d: status %d, code %q; want 429 upstream_rate_limited", i, resp.StatusCode, e.Code)
		}
	}
	if n := h.mockRequests("a"); n != 1 {
		t.Fatalf("model a reached %d times, want 1: it must be skipped while it cools down", n)
	}

	// Model a's 429 must not cool down model b on the same provider.
	for _, stream := range []bool{false, true} {
		resp := h.post(ctx, chatBody("mb", stream, ""))
		if resp.StatusCode != http.StatusOK {
			e := decodeError(t, resp)
			t.Fatalf("model b, stream=%v: status %d, code %q; model a's rate limit must not shut it out",
				stream, resp.StatusCode, e.Code)
		}
		discard(resp)
	}
	resp := h.post(ctx, chatBody("ab", false, ""))
	model, attempts := resp.Header.Get("X-ModelMesh-Upstream-Model"), resp.Header.Get("X-ModelMesh-Attempts")
	if discard(resp) != http.StatusOK || model != "b" || attempts != "1" {
		t.Fatalf("alias ab: status %d, model %q, attempts %q; want 200 from b in 1 attempt (a skipped)",
			resp.StatusCode, model, attempts)
	}
	if n := h.mockRequests("a"); n != 1 {
		t.Fatalf("model a reached %d times, want 1", n)
	}

	rec := httptest.NewRecorder()
	h.gw.AdminHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/providers", nil))
	var status struct {
		Providers []struct {
			Cooldowns map[string]float64 `json:"cooldown_seconds"`
		} `json:"providers"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &status); err != nil {
		t.Fatalf("/admin/providers: %v\n%s", err, rec.Body.String())
	}
	if len(status.Providers) != 1 {
		t.Fatalf("/admin/providers = %s", rec.Body.String())
	}
	if cd := status.Providers[0].Cooldowns; len(cd) != 2 || cd["a"] <= 0 || cd["a"] > 5 || cd["b"] != 0 {
		t.Fatalf("cooldown_seconds = %v; want a in (0, 5] and b 0", cd)
	}
}

// lockedBuffer is a log destination that is safe to read while the gateway
// writes to it.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestBreakerStateShownPerModel(t *testing.T) {
	var logs lockedBuffer
	h := newTwoModelHarness(t, hang, slog.New(slog.NewJSONHandler(&logs, nil)))
	ctx := context.Background()
	discard(h.post(ctx, chatBody("ma", true, "")))
	discard(h.post(ctx, chatBody("ma", true, "")))
	readStream(h.post(ctx, chatBody("mb", true, "")))

	admin := func(path string) string {
		rec := httptest.NewRecorder()
		h.gw.AdminHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec.Body.String()
	}
	var status struct {
		Providers []struct {
			Name     string            `json:"name"`
			Breakers map[string]string `json:"breakers"`
		} `json:"providers"`
	}
	if err := json.Unmarshal([]byte(admin("/admin/providers")), &status); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"a": "open", "b": "closed"}
	if len(status.Providers) != 1 || !maps.Equal(status.Providers[0].Breakers, want) {
		t.Fatalf("/admin/providers = %+v, want breakers %v", status.Providers, want)
	}

	m := admin("/metrics")
	for _, line := range []string{
		`modelmesh_breaker_state{provider="p",model="a"} 2`,
		`modelmesh_breaker_state{provider="p",model="b"} 0`,
		`modelmesh_breaker_transitions_total{provider="p",model="a",to="open"} 1`,
	} {
		if !strings.Contains(m, line+"\n") {
			t.Errorf("metrics lack %s", line)
		}
	}
	if strings.Contains(m, `modelmesh_breaker_transitions_total{provider="p",model="b"`) {
		t.Error("model b's breaker must not have changed state")
	}

	if l := `"msg":"circuit breaker transition","provider":"p","model":"a","from":"closed","to":"open"`; !strings.Contains(logs.String(), l) {
		t.Errorf("log lacks %s", l)
	}
}
