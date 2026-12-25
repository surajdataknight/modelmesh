package gateway

// A target's "params" are request fields for that target alone: another
// target of the same model never gets them, also after a failover.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/surajdataknight/modelmesh/internal/config"
)

// targetJSON reads a target as it is written in the config file.
func targetJSON(t *testing.T, raw string) config.Target {
	t.Helper()
	var tg config.Target
	if err := json.Unmarshal([]byte(raw), &tg); err != nil {
		t.Fatal(err)
	}
	return tg
}

// checkFields compares fields of a request body a provider got; a want of ""
// means that the field must be absent.
func checkFields(t *testing.T, who string, got map[string]json.RawMessage, want map[string]string) {
	t.Helper()
	for field, w := range want {
		if w == "" {
			if v, ok := got[field]; ok {
				t.Errorf("%s got %s = %s, want no such field", who, field, v)
			}
			continue
		}
		if !sameJSON(t, got[field], w) {
			t.Errorf("%s got %s = %s, want %s", who, field, got[field], w)
		}
	}
}

func TestEachTargetGetsItsOwnParams(t *testing.T) {
	var atDown atomic.Pointer[map[string]json.RawMessage]
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]json.RawMessage
		_ = json.NewDecoder(r.Body).Decode(&body)
		atDown.Store(&body)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer down.Close()
	up := newToolUpstream(t)
	h := newHarness(t, nil, func(c *config.Config) {
		c.Providers = []config.Provider{
			{Name: "down", BaseURL: down.URL + "/v1", MaxConcurrent: 4},
			{Name: "up", BaseURL: up.URL + "/v1", MaxConcurrent: 4},
		}
		c.Models = []config.Model{{Name: "m", Targets: []config.Target{
			targetJSON(t, `{"provider": "down", "model": "x", "params": {"max_tokens": 8192, "reasoning": {"effort": "low"}}}`),
			targetJSON(t, `{"provider": "up", "model": "y", "params": {"temperature": 0.5}}`),
		}}}
	})
	for _, stream := range []bool{false, true} {
		resp := h.post(context.Background(), chatBody("m", stream, `"top_p":0.9`))
		if n := resp.Header.Get("X-ModelMesh-Attempts"); discard(resp) != http.StatusOK || n != "2" {
			t.Fatalf("stream=%v: status %d after %s attempts, want 200 after 2", stream, resp.StatusCode, n)
		}
		what := "stream=" + strconv.FormatBool(stream) + ": "
		checkFields(t, what+"the first target", *atDown.Load(), map[string]string{
			"model": `"x"`, "top_p": "0.9", "max_tokens": "8192", "reasoning": `{"effort":"low"}`, "temperature": ""})
		checkFields(t, what+"the second target", *up.last.Load(), map[string]string{
			"model": `"y"`, "top_p": "0.9", "max_tokens": "", "reasoning": "", "temperature": "0.5"})
	}
	checkFields(t, "the second target", *up.last.Load(), map[string]string{
		"stream": "true", "stream_options": `{"include_usage":true}`})
}

func TestClientFieldWinsOverParams(t *testing.T) {
	up := newToolUpstream(t)
	h := newHarness(t, nil, func(c *config.Config) {
		c.Providers = []config.Provider{{Name: "up", BaseURL: up.URL + "/v1", MaxConcurrent: 4}}
		c.Models = []config.Model{{Name: "m", Targets: []config.Target{
			targetJSON(t, `{"provider": "up", "model": "x", "params": {"max_tokens": 8192, "seed": 7, "reasoning": {"effort": "low", "exclude": true}}}`),
		}}}
	})
	discard(h.post(context.Background(), chatBody("m", false, `"max_tokens":50,"reasoning":{"effort":"high"}`)))
	checkFields(t, "the provider", *up.last.Load(), map[string]string{
		"max_tokens": "50", "reasoning": `{"effort":"high"}`, "seed": "7"})

	// the client's fields are gone again on the next request
	discard(h.post(context.Background(), chatBody("m", false, `"seed":null`)))
	checkFields(t, "the provider", *up.last.Load(), map[string]string{
		"max_tokens": "8192", "reasoning": `{"effort":"low","exclude":true}`, "seed": "null"})
}

// max_tokens and max_completion_tokens are two names of one setting, and a
// provider may refuse a request with both.
func TestClientTokenLimitWinsUnderEitherName(t *testing.T) {
	names := []string{"max_tokens", "max_completion_tokens"}
	for i, inConfig := range names {
		other := names[1-i]
		up := newToolUpstream(t)
		h := newHarness(t, nil, func(c *config.Config) {
			c.Providers = []config.Provider{{Name: "up", BaseURL: up.URL + "/v1", MaxConcurrent: 4}}
			c.Models = []config.Model{{Name: "m", Targets: []config.Target{
				targetJSON(t, `{"provider": "up", "model": "x", "params": {"`+inConfig+`": 8192, "seed": 7}}`),
			}}}
		})
		for _, c := range []struct{ sent, config, client string }{
			{`"` + other + `":50`, "", "50"},
			{`"` + other + `":null`, "", "null"},
			{`"top_p":0.9`, "8192", ""},
		} {
			discard(h.post(context.Background(), chatBody("m", false, c.sent)))
			checkFields(t, "for "+c.sent+" the provider", *up.last.Load(), map[string]string{
				inConfig: c.config, other: c.client, "seed": "7"})
		}
	}
}
