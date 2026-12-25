package gateway

// X-ModelMesh-Moves names the models passed over for an answer, and why.

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/surajdataknight/modelmesh/internal/config"
	"github.com/surajdataknight/modelmesh/internal/resilience"
)

const movesHeader = "X-ModelMesh-Moves"

func respond(status int, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

func wait(d time.Duration, then http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body) // or net/http does not see the client leave
		select {
		case <-time.After(d):
			then(w, r)
		case <-r.Context().Done():
		}
	}
}

var fine = respond(http.StatusOK, `{"choices":[{"message":{"role":"assistant","content":"hi"}}]}`)

// newMovesHarness makes the model "m" with one target per handler: model "m1"
// on provider "p1", and so on.
func newMovesHarness(t *testing.T, mutate func(*config.Config), ups ...http.HandlerFunc) *harness {
	t.Helper()
	return newHarness(t, nil, func(c *config.Config) {
		c.Timeouts.Attempt = config.Duration(200 * time.Millisecond)
		c.Providers, c.Models = nil, []config.Model{{Name: "m"}}
		for i, u := range ups {
			s := httptest.NewServer(u)
			t.Cleanup(s.Close)
			n := string(rune('1' + i))
			c.Providers = append(c.Providers, config.Provider{Name: "p" + n, BaseURL: s.URL + "/v1", MaxConcurrent: 1})
			c.Models[0].Targets = append(c.Models[0].Targets, config.Target{Provider: "p" + n, Model: "m" + n})
		}
		if mutate != nil {
			mutate(c)
		}
	})
}

// checkMoves sends one request and checks who answered and the moves.
func checkMoves(t *testing.T, h *harness, model, moves string) {
	t.Helper()
	resp := h.post(context.Background(), chatBody("m", false, ""))
	got, present := resp.Header.Get(movesHeader), len(resp.Header.Values(movesHeader)) > 0
	if discard(resp) != http.StatusOK || resp.Header.Get("X-ModelMesh-Upstream-Model") != model {
		t.Fatalf("status %d from %q, want 200 from %s", resp.StatusCode, resp.Header.Get("X-ModelMesh-Upstream-Model"), model)
	}
	if got != moves || present != (moves != "") {
		t.Fatalf("%s = %q (present: %v), want %q", movesHeader, got, present, moves)
	}
}

func TestMoveReasons(t *testing.T) {
	first := func(h *harness) target { return h.gw.routes["m"].targets[0] }
	hedge := func(c *config.Config) { c.Models[0].HedgeAfter = config.Duration(30 * time.Millisecond) }
	for _, c := range []struct {
		name   string
		up     http.HandlerFunc // the first target; the second one answers
		mutate func(*config.Config)
		before func(*harness)
		want   string
	}{
		{"server error", respond(503, "{}"), nil, nil, "busy"},
		{"no connection", fine, func(c *config.Config) { c.Providers[0].BaseURL = "http://127.0.0.1:1/v1" }, nil, "busy"},
		{"cut off", func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }, nil, nil, "busy"},
		{"error with a success status", respond(200, `{"error":{"message":"overloaded"}}`), nil, nil, "busy"},
		{"no free slot", fine, nil, func(h *harness) { first(h).p.Sem.TryAcquire() }, "busy"},
		{"timeout", wait(time.Minute, fine), nil, nil, "slow"},
		{"timeout at the provider", respond(504, "{}"), nil, nil, "slow"},
		{"slower than hedge_after", wait(150*time.Millisecond, fine), hedge, nil, "slow"},
		{"failed after hedge_after", wait(100*time.Millisecond, respond(503, "{}")), hedge, nil, "slow"},
		{"minute limit", respond(429, groq429("tokens per minute (TPM)")), nil, nil, "full"},
		{"cooling down", fine, nil, func(h *harness) { first(h).cd.Start(time.Minute) }, "full"},
		{"daily limit", respond(429, groq429("tokens per day (TPD)")), nil, nil, "used up"},
		{"out of credit, 429", respond(429, `{"error":{"message":"no credit","code":"insufficient_quota"}}`), nil, nil, "used up"},
		{"out of credit, 402", respond(402, "{}"), nil, nil, "used up"},
		{"used up before", fine, nil, func(h *harness) { first(h).daily.Start(time.Hour); first(h).cd.Start(time.Hour) }, "used up"},
		{"breaker open", fine, func(c *config.Config) { c.Breaker.FailureThreshold = 1 }, func(h *harness) {
			tk, _ := first(h).br.Allow()
			first(h).br.Done(tk, resilience.Failure)
		}, "resting"},
		{"refused key", respond(401, "{}"), nil, nil, "failed"},
		{"unknown model", respond(404, "{}"), nil, nil, "failed"},
		{"broken answer", respond(200, "{"), nil, nil, "failed"},
		{"redirect", respond(302, ""), nil, nil, "failed"},
	} {
		t.Run(c.name, func(t *testing.T) {
			second := fine
			if c.name == "failed after hedge_after" {
				second = wait(120*time.Millisecond, fine) // still busy with it when the first fails
			}
			h := newMovesHarness(t, c.mutate, c.up, second)
			if c.before != nil {
				c.before(h)
			}
			checkMoves(t, h, "m2", "m1|"+c.want)
		})
	}
}

func TestMovesListEveryModelPassedOver(t *testing.T) {
	t.Run("in order", func(t *testing.T) {
		h := newMovesHarness(t, nil, fine, respond(503, "{}"), respond(401, "{}"), fine)
		h.gw.routes["m"].targets[0].cd.Start(time.Minute)
		checkMoves(t, h, "m4", "m1|full, m2|busy, m3|failed")
	})
	t.Run("none", func(t *testing.T) {
		checkMoves(t, newMovesHarness(t, nil, fine, fine), "m1", "")
	})
	t.Run("a second target that is not asked beside a slow one", func(t *testing.T) {
		h := newMovesHarness(t, func(c *config.Config) { c.Models[0].HedgeAfter = config.Duration(30 * time.Millisecond) },
			wait(150*time.Millisecond, fine), fine, fine)
		h.gw.routes["m"].targets[1].cd.Start(time.Minute)
		checkMoves(t, h, "m3", "m1|slow, m2|full")
	})
	t.Run("the first wins the race", func(t *testing.T) {
		h := newMovesHarness(t, func(c *config.Config) { c.Models[0].HedgeAfter = config.Duration(30 * time.Millisecond) },
			wait(100*time.Millisecond, fine), respond(503, "{}"))
		checkMoves(t, h, "m1", "")
	})
	t.Run("the first wins, and the second was not the next in line", func(t *testing.T) {
		h := newMovesHarness(t, func(c *config.Config) { c.Models[0].HedgeAfter = config.Duration(30 * time.Millisecond) },
			wait(100*time.Millisecond, fine), fine, wait(time.Minute, fine))
		h.gw.routes["m"].targets[1].cd.Start(time.Minute)
		checkMoves(t, h, "m1", "")
	})
	t.Run("a model that fails twice, in two ways", func(t *testing.T) {
		var n1, n2 atomic.Int64
		h := newMovesHarness(t, func(c *config.Config) { c.Retry.MaxAttempts = 4 },
			func(w http.ResponseWriter, r *http.Request) {
				if n1.Add(1) == 1 {
					respond(503, "{}")(w, r)
					return
				}
				respond(401, "{}")(w, r)
			},
			func(w http.ResponseWriter, r *http.Request) {
				if n2.Add(1) == 1 {
					respond(503, "{}")(w, r)
					return
				}
				fine(w, r)
			})
		checkMoves(t, h, "m2", "m1|busy")
		if n1.Load() != 2 {
			t.Errorf("m1 asked %d times, want 2", n1.Load())
		}
	})
	t.Run("slow, but nobody to ask beside it", func(t *testing.T) {
		h := newMovesHarness(t, func(c *config.Config) { c.Models[0].HedgeAfter = config.Duration(20 * time.Millisecond) },
			wait(100*time.Millisecond, respond(503, "{}")), fine)
		cd := h.gw.routes["m"].targets[1].cd
		cd.Start(60 * time.Millisecond) // over by the time the first one fails
		checkMoves(t, h, "m2", "m1|busy")
	})
	t.Run("a retry that works", func(t *testing.T) {
		// m1 fails once and answers when it is asked again: only m2 was passed over
		var n atomic.Int64
		h := newMovesHarness(t, nil, func(w http.ResponseWriter, r *http.Request) {
			if n.Add(1) == 1 {
				respond(503, "{}")(w, r)
				return
			}
			fine(w, r)
		}, respond(503, "{}"))
		checkMoves(t, h, "m1", "m2|busy")
	})
}

func TestMovesAreNotSentWithoutAnAnswerOrWhenHidden(t *testing.T) {
	h := newMovesHarness(t, nil, respond(503, "{}"), respond(503, "{}"))
	resp := h.post(context.Background(), chatBody("m", false, ""))
	if discard(resp) != http.StatusBadGateway || len(resp.Header.Values(movesHeader)) != 0 {
		t.Errorf("status %d, %s = %q; want 502 without it", resp.StatusCode, movesHeader, resp.Header.Get(movesHeader))
	}
	h = newMovesHarness(t, func(c *config.Config) { c.HideUpstream = true }, respond(503, "{}"), fine)
	resp = h.post(context.Background(), chatBody("m", false, ""))
	if discard(resp) != http.StatusOK || len(resp.Header.Values(movesHeader)) != 0 || resp.Header.Get("X-ModelMesh-Attempts") != "2" {
		t.Errorf("hide_upstream: status %d after %s attempts, %s = %q; want 200 after 2, without it",
			resp.StatusCode, resp.Header.Get("X-ModelMesh-Attempts"), movesHeader, resp.Header.Get(movesHeader))
	}
}

func TestMovesOnAStream(t *testing.T) {
	a, b := says("a", 300*time.Millisecond), says("b", 0)
	h := newHedgeHarness(t, "30ms", []*scripted{a, b}, nil)
	resp := h.post(context.Background(), chatBody("h", true, ""))
	if got := resp.Header.Get(movesHeader); discard(resp) != http.StatusOK || got != "x|slow" {
		t.Fatalf("status %d, %s = %q; want x|slow", resp.StatusCode, movesHeader, got)
	}
}
