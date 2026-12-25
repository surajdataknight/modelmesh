package gateway

// Hedging: with "hedge_after", a target that is slow to begin its answer gets
// one more beside it, and the client gets the whole answer of the first to
// begin.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/surajdataknight/modelmesh/internal/config"
	"github.com/surajdataknight/modelmesh/internal/resilience"
)

// step is one thing a scripted provider does: wait, then send an event.
type step struct {
	wait time.Duration
	send string // "" sends nothing
}

const never = time.Hour

func roleEvent(id string) string {
	return `{"id":"` + id + `","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}`
}

func thinkEvent(id, text string) string {
	return `{"id":"` + id + `","choices":[{"index":0,"delta":{"reasoning_content":"` + text + `"},"finish_reason":null}]}`
}

func textEvent(id, text string) string {
	return `{"id":"` + id + `","choices":[{"index":0,"delta":{"content":"` + text + `"},"finish_reason":null}]}`
}

func stopEvent(id string) string {
	return `{"id":"` + id + `","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`
}

// scripted is a provider that plays the same steps for every request. A plain
// answer comes after all the waits together. status, if set, is answered
// after the first wait instead.
type scripted struct {
	name   string
	status int
	steps  []step

	hits, cancelled, finished atomic.Int64
}

// says is a provider that begins its answer after wait.
func says(name string, wait time.Duration) *scripted {
	return &scripted{name: name, steps: []step{{wait, roleEvent(name)}, {0, textEvent(name, "one")}, {0, textEvent(name, "two")}, {0, stopEvent(name)}}}
}

// fails is a provider that answers status after wait.
func fails(name string, wait time.Duration, status int) *scripted {
	return &scripted{name: name, status: status, steps: []step{{wait, ""}}}
}

func (s *scripted) events() []string {
	var out []string
	for _, st := range s.steps {
		if st.send != "" {
			out = append(out, st.send)
		}
	}
	return out
}

func (s *scripted) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.hits.Add(1)
	var req struct{ Stream bool }
	_ = json.NewDecoder(r.Body).Decode(&req)
	pause := func(d time.Duration) bool {
		select {
		case <-time.After(d):
			return true
		case <-r.Context().Done():
			s.cancelled.Add(1)
			return false
		}
	}
	if s.status != 0 {
		if pause(s.steps[0].wait) {
			writeError(w, s.status, "server_error", "scripted", "", "scripted failure")
		}
		return
	}
	if !req.Stream {
		for _, st := range s.steps {
			if !pause(st.wait) {
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"`+s.name+`","choices":[{"message":{"role":"assistant","content":"one two"}}]}`)
		s.finished.Add(1)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	_ = http.NewResponseController(w).Flush()
	for _, st := range s.steps {
		if st.wait > 0 && !pause(st.wait) {
			return
		}
		if st.send != "" {
			_, _ = io.WriteString(w, "data: "+st.send+"\n\n")
			_ = http.NewResponseController(w).Flush()
		}
	}
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
	s.finished.Add(1)
}

// newHedgeHarness makes the model "h", which targets the given providers in
// order and asks a second one after hedgeAfter.
func newHedgeHarness(t *testing.T, hedgeAfter string, ups []*scripted, mutate func(*config.Config)) *harness {
	t.Helper()
	return newHarness(t, nil, func(c *config.Config) {
		c.Timeouts.FirstToken = config.Duration(5 * time.Second)
		c.Timeouts.Idle = config.Duration(5 * time.Second)
		c.Timeouts.Attempt = config.Duration(5 * time.Second)
		var m config.Model
		if err := json.Unmarshal([]byte(`{"name": "h", "hedge_after": "`+hedgeAfter+`"}`), &m); err != nil {
			t.Fatal(err)
		}
		c.Providers, c.Models = nil, nil
		for _, u := range ups {
			s := httptest.NewServer(u)
			t.Cleanup(s.Close)
			c.Providers = append(c.Providers, config.Provider{Name: u.name, BaseURL: s.URL + "/v1", MaxConcurrent: 64})
			m.Targets = append(m.Targets, config.Target{Provider: u.name, Model: "x"})
		}
		c.Models = []config.Model{m}
		if mutate != nil {
			mutate(c)
		}
	})
}

// hedged is what a client got for one request to "h".
type hedged struct {
	status   int
	provider string
	attempts string
	code     string // error code
	events   string // of a stream, one per line
	done     bool
	took     time.Duration // until the whole answer was there
}

func (h *harness) ask(stream bool) hedged {
	h.t.Helper()
	start := time.Now()
	resp := h.post(context.Background(), chatBody("h", stream, ""))
	r := hedged{status: resp.StatusCode, provider: resp.Header.Get("X-ModelMesh-Provider"), attempts: resp.Header.Get("X-ModelMesh-Attempts")}
	switch {
	case resp.StatusCode != http.StatusOK:
		r.code = decodeError(h.t, resp).Code
	case stream:
		s := readStream(resp)
		r.events, r.done = strings.Join(s.events, "\n"), s.done
	default:
		discard(resp)
	}
	r.took = time.Since(start)
	return r
}

// results is how many attempts on a provider ended with result.
func (h *harness) results(provider, result string) float64 {
	return h.gw.m.attempts.With(provider, result).Value()
}

func bothKinds(t *testing.T, f func(t *testing.T, stream bool)) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream=%v", stream), func(t *testing.T) { f(t, stream) })
	}
}

func TestHedgeAnswersFromTheFasterTarget(t *testing.T) {
	bothKinds(t, func(t *testing.T, stream bool) {
		a, b := says("a", 800*time.Millisecond), says("b", 0)
		h := newHedgeHarness(t, "50ms", []*scripted{a, b}, nil)
		r := h.ask(stream)
		if r.status != http.StatusOK || r.provider != "b" || r.attempts != "2" || r.took > 600*time.Millisecond {
			t.Fatalf("got %+v; want b's answer after 2 attempts, before a would have answered", r)
		}
		if stream && (r.events != strings.Join(b.events(), "\n") || !r.done) {
			t.Fatalf("the client got\n%s\nwant the whole of b's stream and nothing of a's", r.events)
		}
		// a was only slow: it is left to answer, which its breaker counts as a success
		eventually(t, "a's answer, unseen", func() bool { return h.results("a", "unused") == 1 })
		if a.cancelled.Load() != 0 && !stream {
			t.Error("a was cancelled before its answer")
		}
		if s := h.breaker("a", "x"); s != "closed" {
			t.Errorf("a's breaker is %s", s)
		}
	})
}

func TestNoHedgeForAFastTarget(t *testing.T) {
	bothKinds(t, func(t *testing.T, stream bool) {
		a, b := says("a", 0), says("b", 0)
		h := newHedgeHarness(t, "500ms", []*scripted{a, b}, nil)
		for range 5 {
			if r := h.ask(stream); r.status != http.StatusOK || r.provider != "a" || r.attempts != "1" {
				t.Fatalf("got %+v; want a's answer after 1 attempt", r)
			}
		}
		if n := b.hits.Load(); n != 0 {
			t.Fatalf("b was asked %d times", n)
		}
	})
}

// An empty first event, or thoughts, are not an answer yet: a model that sends
// one at once and its text much later is slow all the same.
func TestHedgeWaitsForTextNotTheFirstEvent(t *testing.T) {
	a := &scripted{name: "a", steps: []step{{0, roleEvent("a")}, {20 * time.Millisecond, thinkEvent("a", "hm")}, {800 * time.Millisecond, textEvent("a", "late")}}}
	b := says("b", 0)
	h := newHedgeHarness(t, "100ms", []*scripted{a, b}, nil)
	r := h.ask(true)
	if r.provider != "b" || r.took > 600*time.Millisecond || r.events != strings.Join(b.events(), "\n") || !r.done {
		t.Fatalf("got %+v; want b's stream alone, before a's text", r)
	}
	// a goes on, unseen, until its next event shows that it still works
	if n := h.results("a", "unused"); n != 0 {
		t.Errorf("a was counted before it sent anything more")
	}
	eventually(t, "a's next event, unseen", func() bool { return h.results("a", "unused") == 1 })
}

// Events held back while a race may start reach the client in order.
func TestHeldEventsAreNotLost(t *testing.T) {
	a := &scripted{name: "a", steps: []step{{0, roleEvent("a")}, {10 * time.Millisecond, thinkEvent("a", "1")},
		{10 * time.Millisecond, thinkEvent("a", "2")}, {60 * time.Millisecond, textEvent("a", "one")}, {0, textEvent("a", "two")}, {0, stopEvent("a")}}}
	want := strings.Join(a.events(), "\n")
	t.Run("a begins before hedge_after", func(t *testing.T) {
		h := newHedgeHarness(t, "3s", []*scripted{a, says("b", 0)}, nil)
		if r := h.ask(true); r.provider != "a" || r.events != want || !r.done || r.attempts != "1" {
			t.Fatalf("got %+v; want the whole of a's stream:\n%s", r, want)
		}
	})
	t.Run("a wins the race", func(t *testing.T) {
		b := says("b", never)
		h := newHedgeHarness(t, "30ms", []*scripted{a, b}, nil)
		if r := h.ask(true); r.provider != "a" || r.events != want || !r.done || r.attempts != "2" {
			t.Fatalf("got %+v; want the whole of a's stream:\n%s", r, want)
		}
		// b has done nothing wrong: cancelled at once, and not counted
		eventually(t, "b cancelled", func() bool { return b.cancelled.Load() == 1 && h.results("b", "unused") == 1 })
	})
	t.Run("nobody to race", func(t *testing.T) {
		slow := &scripted{name: "a", steps: []step{{0, roleEvent("a")}, {150 * time.Millisecond, thinkEvent("a", "1")}, {never, textEvent("a", "x")}}}
		h := newHedgeHarness(t, "50ms", []*scripted{slow, says("b", 0)}, func(c *config.Config) { c.Retry.MaxAttempts = 1 })
		resp := h.post(context.Background(), chatBody("h", true, ""))
		defer resp.Body.Close()
		buf := make([]byte, 4096)
		n, err := io.ReadAtLeast(resp.Body, buf, len(roleEvent("a"))+len(thinkEvent("a", "1")))
		if err != nil || !strings.Contains(string(buf[:n]), "reasoning_content") {
			t.Fatalf("got %q, err %v; want the events so far, without waiting for text", buf[:n], err)
		}
	})
	t.Run("an answer without text", func(t *testing.T) {
		empty := &scripted{name: "a", steps: []step{{0, roleEvent("a")}, {0, stopEvent("a")}}}
		h := newHedgeHarness(t, "3s", []*scripted{empty, says("b", 0)}, nil)
		if r := h.ask(true); r.provider != "a" || r.events != strings.Join(empty.events(), "\n") || !r.done || r.took > 2*time.Second {
			t.Fatalf("got %+v; want a's empty answer", r)
		}
	})
}

func TestToolCallBeginsAnAnswer(t *testing.T) {
	a := &scripted{name: "a", steps: []step{{0, toolChunks[0]}, {200 * time.Millisecond, toolChunks[1]}, {0, toolChunks[2]}, {0, toolChunks[3]}}}
	b := says("b", 0)
	h := newHedgeHarness(t, "50ms", []*scripted{a, b}, nil)
	if r := h.ask(true); r.provider != "a" || r.events != strings.Join(toolChunks, "\n") || b.hits.Load() != 0 {
		t.Fatalf("got %+v, b asked %d times; want a's tool call and b left alone", r, b.hits.Load())
	}
}

func TestHedgeWithAFailingTarget(t *testing.T) {
	bothKinds(t, func(t *testing.T, stream bool) {
		t.Run("second fails", func(t *testing.T) {
			a, b, c := says("a", 200*time.Millisecond), fails("b", 0, 503), says("c", 0)
			h := newHedgeHarness(t, "50ms", []*scripted{a, b, c}, nil)
			r := h.ask(stream)
			if r.status != http.StatusOK || r.provider != "a" || r.attempts != "2" || c.hits.Load() != 0 {
				t.Fatalf("got %+v, c asked %d times; want a's answer, and one extra target at most", r, c.hits.Load())
			}
		})
		t.Run("second refuses the request", func(t *testing.T) {
			h := newHedgeHarness(t, "50ms", []*scripted{says("a", 200*time.Millisecond), fails("b", 0, 400)}, nil)
			if r := h.ask(stream); r.status != http.StatusOK || r.provider != "a" {
				t.Fatalf("got %+v; want a's answer although b would not take the request", r)
			}
		})
		t.Run("first fails", func(t *testing.T) {
			h := newHedgeHarness(t, "50ms", []*scripted{fails("a", 100*time.Millisecond, 503), says("b", 300*time.Millisecond), says("c", 0)}, nil)
			if r := h.ask(stream); r.status != http.StatusOK || r.provider != "b" || r.attempts != "2" {
				t.Fatalf("got %+v; want b's answer: it was already on its way", r)
			}
		})
		t.Run("both fail, a third answers", func(t *testing.T) {
			a, b, c := fails("a", 150*time.Millisecond, 503), fails("b", 0, 503), says("c", 0)
			h := newHedgeHarness(t, "50ms", []*scripted{a, b, c}, nil)
			r := h.ask(stream)
			if r.status != http.StatusOK || r.provider != "c" || r.attempts != "3" || a.hits.Load() != 1 || b.hits.Load() != 1 {
				t.Fatalf("got %+v, a and b asked %d and %d times; want c's answer after one try of each", r, a.hits.Load(), b.hits.Load())
			}
		})
		t.Run("one extra target per request", func(t *testing.T) {
			d := says("d", 0)
			h := newHedgeHarness(t, "50ms", []*scripted{fails("a", 150*time.Millisecond, 503), fails("b", 0, 503), says("c", 200*time.Millisecond), d},
				func(c *config.Config) { c.Retry.MaxAttempts = 4 })
			if r := h.ask(stream); r.provider != "c" || r.attempts != "3" || d.hits.Load() != 0 {
				t.Fatalf("got %+v, d asked %d times; want c's answer with nobody beside it", r, d.hits.Load())
			}
		})
		t.Run("both fail, attempts used up", func(t *testing.T) {
			h := newHedgeHarness(t, "50ms", []*scripted{fails("a", 150*time.Millisecond, 503), fails("b", 0, 503), says("c", 0)},
				func(c *config.Config) { c.Retry.MaxAttempts = 2 })
			if r := h.ask(stream); r.status != http.StatusBadGateway || r.code != "upstream_error" {
				t.Fatalf("got %+v; want 502 upstream_error: a second target counts as an attempt", r)
			}
		})
		t.Run("both fail, one refused the request", func(t *testing.T) {
			h := newHedgeHarness(t, "50ms", []*scripted{fails("a", 150*time.Millisecond, 503), fails("b", 0, 400), says("c", 0)}, nil)
			if r := h.ask(stream); r.status != http.StatusBadRequest {
				t.Fatalf("got %+v; want the 400, which is never retried", r)
			}
		})
	})
	t.Run("the first stalls before its text", func(t *testing.T) {
		a := &scripted{name: "a", steps: []step{{0, roleEvent("a")}, {never, ""}}}
		h := newHedgeHarness(t, "50ms", []*scripted{a, fails("b", 0, 503), says("c", 0)},
			func(c *config.Config) { c.Timeouts.Idle = config.Duration(200 * time.Millisecond) })
		if r := h.ask(true); r.provider != "c" || r.attempts != "3" {
			t.Fatalf("got %+v; want c's answer: nothing of a's had been sent", r)
		}
	})
}

func TestHedgeSkipsTargetsThatCannotAnswer(t *testing.T) {
	a, b, c := says("a", 600*time.Millisecond), says("b", 0), says("c", 0)
	h := newHedgeHarness(t, "50ms", []*scripted{a, b, c}, nil)
	h.gw.routes["h"].targets[1].cd.Start(time.Minute)
	if r := h.ask(false); r.provider != "c" || r.attempts != "2" || b.hits.Load() != 0 {
		t.Fatalf("got %+v, b asked %d times; want c, because b is cooling down", r, b.hits.Load())
	}
	h.gw.routes["h"].targets[2].cd.Start(time.Minute)
	if r := h.ask(false); r.provider != "a" || r.attempts != "1" {
		t.Fatalf("got %+v; want a's own answer: there is nobody else", r)
	}
}

func TestHedgesSpendTheRetryBudget(t *testing.T) {
	a, b := says("a", 60*time.Millisecond), says("b", 0)
	h := newHedgeHarness(t, "5ms", []*scripted{a, b}, func(c *config.Config) {
		c.Retry.BudgetRatio, c.Retry.BudgetMinPerSecond = 0, 0 // leaves the 10 tokens it starts with
	})
	for i := range 13 {
		want := "b"
		if i >= 10 {
			want = "a"
		}
		if r := h.ask(false); r.status != http.StatusOK || r.provider != want {
			t.Fatalf("request %d: got %+v; want %s's answer", i, r, want)
		}
	}
	if n := b.hits.Load(); n != 10 {
		t.Fatalf("b asked %d times, want 10", n)
	}
	eventually(t, "every slot of b to be free", func() bool { return h.gw.providers[1].Sem.InUse() == 0 })
	rec := httptest.NewRecorder()
	h.gw.AdminHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, want := range []string{`modelmesh_hedges_total{model="h"} 10`, `modelmesh_retry_budget_exhausted_total 3`} {
		if !strings.Contains(rec.Body.String(), want) {
			t.Errorf("/metrics lacks %s", want)
		}
	}
}

// A model that never answers loses every race. Its breaker must open all the
// same, and that of a model that is only slow must not.
func TestHungTargetStillOpensItsBreaker(t *testing.T) {
	bothKinds(t, func(t *testing.T, stream bool) {
		short := func(c *config.Config) {
			c.Breaker.FailureThreshold = 3
			c.Breaker.OpenDuration = config.Duration(time.Minute)
			c.Timeouts.FirstToken = config.Duration(250 * time.Millisecond)
			c.Timeouts.Attempt = config.Duration(250 * time.Millisecond)
		}
		hung := says("a", never)
		h := newHedgeHarness(t, "20ms", []*scripted{hung, says("b", 0)}, short)
		for range 3 {
			if r := h.ask(stream); r.provider != "b" || r.took > 200*time.Millisecond {
				t.Fatalf("got %+v; want b's answer without waiting for a's timeout", r)
			}
		}
		eventually(t, "the hung target's breaker to open", func() bool { return h.breaker("a", "x") == "open" })
		if r := h.ask(stream); r.provider != "b" || r.attempts != "1" || hung.hits.Load() != 3 {
			t.Fatalf("got %+v, a asked %d times; want b alone now", r, hung.hits.Load())
		}

		slow := says("a", 80*time.Millisecond)
		h = newHedgeHarness(t, "20ms", []*scripted{slow, says("b", 0)}, short)
		for range 8 {
			if r := h.ask(stream); r.provider != "b" {
				t.Fatalf("got %+v; want b's answer", r)
			}
		}
		eventually(t, "every slow answer", func() bool { return h.results("a", "unused") == 8 })
		if s := h.breaker("a", "x"); s != "closed" {
			t.Fatalf("the breaker of a slow but working target is %s", s)
		}
	})
}

// An answer that comes too late for its client still shows that the target
// works: it ends a row of failures.
// An empty first event does not show that a model works: it may hang after it.
func TestTargetThatHangsAfterItsFirstEventOpensItsBreaker(t *testing.T) {
	const idle = 200 * time.Millisecond
	run := func(steps ...step) (*harness, *scripted) {
		a := &scripted{name: "a", steps: steps}
		return newHedgeHarness(t, "30ms", []*scripted{a, says("b", 0)}, func(c *config.Config) {
			c.Breaker.FailureThreshold = 3
			c.Breaker.OpenDuration = config.Duration(time.Minute)
			c.Timeouts.Idle = config.Duration(idle)
		}), a
	}
	for _, c := range []struct {
		name   string
		steps  []step
		result string
	}{
		{"empty event, then nothing", []step{{0, roleEvent("a")}, {never, ""}}, "idle_timeout"},
		{"empty event after it has lost, then nothing", []step{{80 * time.Millisecond, roleEvent("a")}, {never, ""}}, "idle_timeout"},
		{"empty event, then an error", []step{{0, roleEvent("a")}, {80 * time.Millisecond, `{"error":{"message":"overloaded"}}`}, {never, ""}}, "error_event"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h, a := run(c.steps...)
			for range 3 {
				if r := h.ask(true); r.provider != "b" || !r.done {
					t.Fatalf("got %+v; want b's answer", r)
				}
			}
			eventually(t, "a's breaker to open", func() bool { return h.breaker("a", "x") == "open" })
			if n := h.results("a", c.result); n != 3 {
				t.Errorf("%v attempts on a ended with %s, want 3", n, c.result)
			}
			if r := h.ask(true); r.provider != "b" || r.attempts != "1" || a.hits.Load() != 3 {
				t.Fatalf("got %+v, a asked %d times; want b alone now", r, a.hits.Load())
			}
		})
	}
	for _, c := range []struct {
		name  string
		steps []step
	}{
		{"slow, but it writes", []step{{0, roleEvent("a")}, {100 * time.Millisecond, textEvent("a", "x")}, {never, ""}}},
		{"slow, but it thinks", []step{{0, roleEvent("a")}, {100 * time.Millisecond, thinkEvent("a", "x")}, {never, ""}}},
		{"text as its first event, after it has lost", []step{{100 * time.Millisecond, textEvent("a", "x")}, {never, ""}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h, _ := run(c.steps...)
			for range 4 {
				if r := h.ask(true); r.provider != "b" {
					t.Fatalf("got %+v; want b's answer", r)
				}
			}
			eventually(t, "every slow answer", func() bool { return h.results("a", "unused") == 4 })
			if s := h.breaker("a", "x"); s != "closed" {
				t.Fatalf("the breaker of a slow but working target is %s", s)
			}
		})
	}
}

func TestUnusedAnswerCountsOnTheBreaker(t *testing.T) {
	bothKinds(t, func(t *testing.T, stream bool) {
		h := newHedgeHarness(t, "20ms", []*scripted{says("a", 80*time.Millisecond), says("b", 0)},
			func(c *config.Config) { c.Breaker.FailureThreshold = 3 })
		br := h.gw.routes["h"].targets[0].br
		fail := func() {
			tk, _ := br.Allow()
			br.Done(tk, resilience.Failure)
		}
		fail()
		fail()
		if r := h.ask(stream); r.provider != "b" {
			t.Fatalf("got %+v; want b's answer", r)
		}
		eventually(t, "a's answer, unseen", func() bool { return h.results("a", "unused") == 1 })
		fail()
		if s := h.breaker("a", "x"); s != "closed" {
			t.Fatalf("a's breaker is %s: the answer in between was not counted", s)
		}
	})
}

func TestClientGoneDuringARace(t *testing.T) {
	bothKinds(t, func(t *testing.T, stream bool) {
		a, b := says("a", never), says("b", never)
		h := newHedgeHarness(t, "30ms", []*scripted{a, b}, nil)
		ctx, leave := context.WithCancel(context.Background())
		go func() {
			eventually(t, "both asked", func() bool { return a.hits.Load() == 1 && b.hits.Load() == 1 })
			leave()
		}()
		if resp, err := h.postErr(ctx, chatBody("h", stream, "")); err == nil {
			resp.Body.Close()
			t.Fatal("got an answer from providers that never answer")
		}
		eventually(t, "both cancelled", func() bool { return a.cancelled.Load() == 1 && b.cancelled.Load() == 1 })
		eventually(t, "the outcome", func() bool { return h.requests("h", outClientClosed) == 1 })
		for _, p := range []string{"a", "b"} {
			if n := h.results(p, "client_closed"); n != 1 {
				t.Errorf("%s: %v attempts ended with the client, want 1", p, n)
			}
		}
	})
}

func TestRequestDeadlineDuringARace(t *testing.T) {
	h := newHedgeHarness(t, "20ms", []*scripted{says("a", never), says("b", never)},
		func(c *config.Config) { c.Timeouts.Request = config.Duration(150 * time.Millisecond) })
	if r := h.ask(true); r.status != http.StatusGatewayTimeout || r.code != "request_timeout" {
		t.Fatalf("got %+v; want 504 request_timeout", r)
	}
}

// The slow target goes on after the client has its answer, but not after
// shutdown has begun.
func TestShutdownEndsUnseenAttempts(t *testing.T) {
	a := says("a", never)
	h := newHedgeHarness(t, "20ms", []*scripted{a, says("b", 0)}, nil)
	if r := h.ask(false); r.provider != "b" {
		t.Fatalf("got %+v", r)
	}
	time.Sleep(50 * time.Millisecond)
	if a.cancelled.Load() != 0 || h.gw.providers[0].Sem.InUse() != 1 {
		t.Fatal("the slow target was cut off with the client's request")
	}
	if err := NewServer(h.gw).Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the unseen attempt to end", func() bool { return a.cancelled.Load() == 1 && h.gw.providers[0].Sem.InUse() == 0 })
	if s := h.results("a", "shutdown"); s != 1 {
		t.Errorf("a's attempt: %v ended by shutdown, want 1", s)
	}
}

func TestNoGoroutineLeaksAcrossRaces(t *testing.T) {
	ups := []*scripted{says("a", 40*time.Millisecond), says("b", 30*time.Millisecond)}
	h := newHedgeHarness(t, "10ms", ups, func(c *config.Config) { c.Retry.BudgetMinPerSecond = 1000 })
	round := func() {
		done := make(chan struct{})
		for i := range 40 {
			go func() {
				defer func() { done <- struct{}{} }()
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration(5+i*2)*time.Millisecond)
				defer cancel()
				if resp, err := h.postErr(ctx, chatBody("h", i%2 == 0, "")); err == nil {
					discard(resp)
				}
			}()
		}
		for range 40 {
			<-done
		}
	}
	settled := func() int {
		n := 0
		eventually(t, "the attempts to end", func() bool {
			h.client.CloseIdleConnections()
			h.gw.CloseIdleConnections()
			busy := h.gw.providers[0].Sem.InUse() + h.gw.providers[1].Sem.InUse()
			n = runtime.NumGoroutine()
			return busy == 0
		})
		time.Sleep(100 * time.Millisecond)
		h.client.CloseIdleConnections()
		h.gw.CloseIdleConnections()
		time.Sleep(50 * time.Millisecond)
		n = runtime.NumGoroutine()
		return n
	}
	round()
	before := settled()
	for range 5 {
		round()
	}
	if after := settled(); after > before+3 {
		t.Fatalf("goroutines %d -> %d after 200 races", before, after)
	}
}
