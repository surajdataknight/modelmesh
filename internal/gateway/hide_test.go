package gateway

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/surajdataknight/modelmesh/internal/api"
	"github.com/surajdataknight/modelmesh/internal/config"
	"github.com/surajdataknight/modelmesh/internal/mock"
)

// modelOf returns the top-level "model" of a JSON answer or chunk.
func modelOf(t *testing.T, p []byte) string {
	t.Helper()
	var v struct {
		Model *string `json:"model"`
	}
	if err := json.Unmarshal(p, &v); err != nil {
		t.Fatalf("%s: %v", p, err)
	}
	if v.Model == nil {
		return "(none)"
	}
	return *v.Model
}

func checkRoutingHeaders(t *testing.T, what string, resp *http.Response, provider, upstream string) {
	t.Helper()
	if got := resp.Header.Get("X-ModelMesh-Provider"); got != provider {
		t.Errorf("%s: X-ModelMesh-Provider = %q, want %q", what, got, provider)
	}
	if got := resp.Header.Get("X-ModelMesh-Upstream-Model"); got != upstream {
		t.Errorf("%s: X-ModelMesh-Upstream-Model = %q, want %q", what, got, upstream)
	}
	if got := resp.Header.Get("X-ModelMesh-Attempts"); got != "1" {
		t.Errorf("%s: X-ModelMesh-Attempts = %q, want 1", what, got)
	}
}

func TestHideUpstream(t *testing.T) {
	for _, hide := range []bool{false, true} {
		t.Run("hide_upstream="+strconv.FormatBool(hide), func(t *testing.T) {
			up := newErrorEventUpstream(t)
			rejects := func(p *mock.Profile) { p.ErrorRate = 1; p.ErrorStatus = 422 }
			h := newHarness(t, []mockSpec{healthy("a"), {"bad", rejects}}, func(c *config.Config) {
				c.HideUpstream = hide
				c.Providers = append(c.Providers, config.Provider{Name: "u", BaseURL: up.URL + "/v1", MaxConcurrent: 4})
				c.Models = append(c.Models, config.Model{Name: "e", Targets: []config.Target{{Provider: "u", Model: "x"}}})
			})
			ctx := context.Background()
			provider, upstream, model := "a", "mock-small", "mock-small"
			if hide {
				provider, upstream, model = "", "", "a-only" // the name the client asked for
			}

			resp := h.post(ctx, chatBody("a-only", false, ""))
			body, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil || resp.ContentLength != int64(len(body)) {
				t.Fatalf("plain: read %d bytes of %d: %v", len(body), resp.ContentLength, err)
			}
			checkRoutingHeaders(t, "plain", resp, provider, upstream)
			if got := modelOf(t, body); got != model {
				t.Errorf("plain: model = %q, want %q", got, model)
			}
			if info := api.InspectChunk(body); !info.HasContent || info.Usage == nil {
				t.Errorf("plain: answer lost its content or usage: %s", body)
			}

			resp = h.post(ctx, chatBody("a-only", true, `"stream_options":{"include_usage":true}`))
			checkRoutingHeaders(t, "stream", resp, provider, upstream)
			r := readStream(resp)
			if !r.done || r.content == 0 || r.usage == nil {
				t.Fatalf("stream: %+v", r)
			}
			for _, ev := range r.events {
				if got := modelOf(t, []byte(ev)); got != model {
					t.Errorf("stream: model = %q, want %q in %s", got, model, ev)
				}
			}

			// the provider rejects the request: its status either way
			resp = h.post(ctx, chatBody("bad-only", false, ""))
			e := decodeError(t, resp)
			msg := "mock injected failure"
			if hide {
				msg = "upstream provider rejected the request"
			}
			if resp.StatusCode != 422 || e.Message != msg {
				t.Errorf("4xx: status %d, error %+v; want 422 and message %q", resp.StatusCode, e, msg)
			}

			// the provider sends an error event mid-stream
			r = readStream(h.post(ctx, chatBody("e", true, "")))
			if r.done || len(r.events) != 2 || r.errEv == nil {
				t.Fatalf("error event: %+v", r)
			}
			chunkModel := "real-model"
			if hide {
				chunkModel = "e"
			}
			if got := modelOf(t, []byte(r.events[0])); got != chunkModel {
				t.Errorf("error event: chunk model = %q, want %q", got, chunkModel)
			}
			if hide {
				if strings.Contains(r.events[1], "req_123") || r.errEv.Code != "upstream_error_event" {
					t.Errorf("error event: the provider's event reached the client: %s", r.events[1])
				}
			} else if r.events[1] != providerError {
				t.Errorf("error event: got %s, want the provider's event as is", r.events[1])
			}
		})
	}
}
