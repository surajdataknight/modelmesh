package gateway

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/surajdataknight/modelmesh/internal/api"
	"github.com/surajdataknight/modelmesh/internal/config"
	"github.com/surajdataknight/modelmesh/internal/mock"
)

func ptr[T any](v T) *T { return &v }

// model returns the config of the alias called name.
func model(cfg *config.Config, name string) *config.Model {
	for i := range cfg.Models {
		if cfg.Models[i].Name == name {
			return &cfg.Models[i]
		}
	}
	panic("no model " + name)
}

// send posts n requests one after another and counts which provider answered.
func (h *harness) send(n int, modelName string, stream bool) map[string]int {
	h.t.Helper()
	got := map[string]int{}
	for range n {
		resp := h.post(context.Background(), chatBody(modelName, stream, ""))
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			h.t.Fatalf("status %d", resp.StatusCode)
		}
		got[resp.Header.Get("X-ModelMesh-Provider")]++
	}
	return got
}

func TestGoalFastestMovesTrafficToTheFasterTarget(t *testing.T) {
	slow := mockSpec{"slow", func(p *mock.Profile) { p.TTFT = config.Duration(60 * time.Millisecond) }}
	h := newHarness(t, []mockSpec{slow, healthy("quick")}, func(c *config.Config) {
		model(c, "m").Goal = config.GoalFastest
		c.Models = append(c.Models, config.Model{Name: "listed", Targets: model(c, "m").Targets})
	})
	for _, stream := range []bool{true, false} {
		got := h.send(10, "m", stream)
		// the first request finds both unmeasured and keeps list order; then
		// the measured slow target loses to the untried or faster one
		if got["slow"] > 1 || got["quick"] < 9 {
			t.Fatalf("stream=%v: fastest sent %v", stream, got)
		}
	}
	// the same targets without a goal keep today's order
	if got := h.send(5, "listed", true); got["slow"] != 5 {
		t.Fatalf("no goal sent %v, want all to the first target", got)
	}
}

func TestGoalCheapestUsesTheTargetsOwnPrice(t *testing.T) {
	h := newHarness(t, []mockSpec{healthy("dear"), healthy("cheap")}, func(c *config.Config) {
		m := model(c, "m")
		m.Goal = config.GoalCheapest
		m.Targets[0].PricePer1KPrompt, m.Targets[0].PricePer1KCompletion = ptr(2.0), ptr(8.0)
		m.Targets[1].PricePer1KPrompt, m.Targets[1].PricePer1KCompletion = ptr(0.1), ptr(0.4)
	})
	if got := h.send(5, "m", true); got["cheap"] != 5 {
		t.Fatalf("cheapest sent %v", got)
	}
	if c := h.gw.m.cost.With("m", "cheap").Value(); c <= 0 {
		t.Fatalf("estimated cost not taken from the target's own price: %v", c)
	}
}

func TestGoalBestUsesQuality(t *testing.T) {
	h := newHarness(t, []mockSpec{healthy("small"), healthy("large")}, func(c *config.Config) {
		m := model(c, "m")
		m.Goal = config.GoalBest
		m.Targets[0].Quality, m.Targets[1].Quality = ptr(1), ptr(5)
	})
	if got := h.send(5, "m", false); got["large"] != 5 {
		t.Fatalf("best sent %v", got)
	}
}

func TestRequestGoalsAddModelNames(t *testing.T) {
	slow := mockSpec{"slow", func(p *mock.Profile) { p.TTFT = config.Duration(60 * time.Millisecond) }}
	h := newHarness(t, []mockSpec{slow, healthy("quick")}, func(c *config.Config) {
		model(c, "m").RequestGoals = []string{config.GoalFastest}
	})

	req, _ := http.NewRequest(http.MethodGet, h.ts.URL+"/v1/models", nil)
	req.Header.Set("Authorization", "Bearer "+testKey)
	resp, err := h.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var list struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&list)
	resp.Body.Close()
	var ids []string
	for _, d := range list.Data {
		ids = append(ids, d.ID)
	}
	if !strings.Contains(strings.Join(ids, " "), "m m:fastest") {
		t.Fatalf("/v1/models = %v, want m followed by m:fastest", ids)
	}

	if got := h.send(5, "m", true); got["slow"] != 5 {
		t.Fatalf("plain name sent %v, want list order", got)
	}
	if got := h.send(5, "m:fastest", true); got["quick"] < 4 {
		t.Fatalf("m:fastest sent %v", got)
	}
	if n := h.requests("m", "success"); n != 10 {
		t.Fatalf("metrics count %v requests under the alias, want 10 (goal names count as the alias)", n)
	}
	resp = h.post(context.Background(), chatBody("m:best", true, ""))
	if e := decodeError(t, resp); resp.StatusCode != http.StatusNotFound || e.Code != "model_not_found" {
		t.Fatalf("an unlisted goal answered %d %+v, want 404", resp.StatusCode, e)
	}
}

func TestSilentTargetIsTriedLastUntilItsStreamEnds(t *testing.T) {
	h := newHarness(t, []mockSpec{healthy("top"), healthy("low")}, func(c *config.Config) {
		c.Timeouts.FirstToken = config.Duration(30 * time.Second)
		m := model(c, "m")
		m.Goal = config.GoalBest
		m.Targets[0].Quality, m.Targets[1].Quality = ptr(2), ptr(1)
	})
	var skew atomic.Int64 // moves the gateway's clock forward without waiting
	h.gw.now = func() time.Time { return time.Now().Add(time.Duration(skew.Load())) }

	if got := h.send(1, "m", true); got["top"] != 1 {
		t.Fatalf("best sent %v", got) // top answers once: its usual first-event time is known
	}
	hung := h.mocks["top"].Profile()
	hung.HangRate = 1
	if err := h.mocks["top"].SetProfile(hung); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if resp, err := h.postErr(ctx, chatBody("m", true, "")); err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}()
	eventually(t, "the second stream to reach top", func() bool { return h.mockRequests("top") == 2 })

	skew.Store(int64(6 * time.Second)) // the hung stream has now waited over 5 s with nothing back
	if got := h.send(1, "m", true); got["low"] != 1 {
		t.Fatalf("while top is silent best sent %v, want low", got)
	}
	healthyAgain := hung
	healthyAgain.HangRate = 0
	if err := h.mocks["top"].SetProfile(healthyAgain); err != nil {
		t.Fatal(err)
	}
	cancel() // the silent stream ends: top goes back to its place
	<-done
	eventually(t, "the hung attempt to end", func() bool {
		_, silent := h.gw.routes["m"].targets[0].s.state(kindStream, h.gw.now(), 1)
		return !silent
	})
	if got := h.send(1, "m", true); got["top"] != 1 {
		t.Fatalf("after the silent stream ended best sent %v, want top", got)
	}
}

func TestOrder(t *testing.T) {
	now := time.Now()
	g := &Gateway{now: func() time.Time { return now }}
	mk := func(name string, price config.Price, quality int) target {
		return target{model: name, s: &speed{}, price: price, quality: quality}
	}
	names := func(ts []target) string {
		var out []string
		for _, t := range ts {
			out = append(out, t.model)
		}
		return strings.Join(out, " ")
	}
	st := func(rt *route, stream bool, prompt int) *reqState {
		return &reqState{route: rt, req: &api.ChatRequest{Stream: stream, PromptTokens: prompt}}
	}

	// cheapest prices each request: cheap input wins a short prompt, cheap
	// output a long one; an unknown price goes after every known one
	a := mk("in-cheap", config.Price{Prompt: 1, Completion: 0.1, Known: true}, 0)
	b := mk("out-cheap", config.Price{Prompt: 0.1, Completion: 1, Known: true}, 0)
	u := mk("unknown", config.Price{}, 0)
	rt := &route{goal: config.GoalCheapest, targets: []target{u, b, a}, answer: &answerLen{}}
	if got := names(g.order(st(rt, true, 100))); got != "in-cheap out-cheap unknown" {
		t.Fatalf("short prompt: %s", got)
	}
	if got := names(g.order(st(rt, true, 10000))); got != "out-cheap in-cheap unknown" {
		t.Fatalf("long prompt: %s", got)
	}

	// best: quality first, then expected wait; a silent target goes last
	hi1, hi2, lo := mk("hi-1", config.Price{}, 2), mk("hi-2", config.Price{}, 2), mk("lo", config.Price{}, 1)
	before := now.Add(-10 * time.Second)
	hi1.s.answered(hi1.s.begin(kindStream, before), before, 0.9)
	hi2.s.answered(hi2.s.begin(kindStream, before), before, 0.3)
	rt = &route{goal: config.GoalBest, targets: []target{lo, hi1, hi2}, answer: &answerLen{}}
	if got := names(g.order(st(rt, true, 100))); got != "hi-2 hi-1 lo" {
		t.Fatalf("best: %s", got)
	}
	hi2.s.begin(kindStream, now.Add(-6*time.Second)) // waiting 6 s, nothing back since
	if got := names(g.order(st(rt, false, 100))); got != "hi-1 lo hi-2" {
		t.Fatalf("best with hi-2 silent: %s", got)
	}

	// no goal: list order, whatever is measured
	rt = &route{targets: []target{lo, hi1, hi2}, answer: &answerLen{}}
	if got := names(g.order(st(rt, true, 100))); got != "lo hi-1 hi-2" {
		t.Fatalf("no goal: %s", got)
	}
}
