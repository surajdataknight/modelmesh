package gateway

// Tool calls pass through the gateway: tools, tool_choice and tool messages
// reach the provider as the client sent them, and the provider's tool calls
// come back unchanged, streamed or not, after a failover too.

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/surajdataknight/modelmesh/internal/config"
)

const toolsJSON = `[{"type":"function","function":{"name":"get_weather","description":"Current weather in a city",` +
	`"parameters":{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}}}]`

const toolAnswer = `{"id":"chatcmpl-t1","object":"chat.completion","created":1741569952,"model":"x","choices":[{"index":0,` +
	`"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_1","type":"function",` +
	`"function":{"name":"get_weather","arguments":"{\"city\":\"Paris\"}"}}]},"finish_reason":"tool_calls"}],` +
	`"usage":{"prompt_tokens":60,"completion_tokens":17,"total_tokens":77}}`

// toolChunks is the same call streamed: the name first, then the arguments
// in pieces, then the finish reason.
var toolChunks = []string{
	`{"id":"chatcmpl-t1","object":"chat.completion.chunk","created":1741569952,"model":"x","choices":[{"index":0,"delta":{"role":"assistant","content":null,"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"get_weather","arguments":""}}]},"finish_reason":null}]}`,
	`{"id":"chatcmpl-t1","object":"chat.completion.chunk","created":1741569952,"model":"x","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"city\":"}}]},"finish_reason":null}]}`,
	`{"id":"chatcmpl-t1","object":"chat.completion.chunk","created":1741569952,"model":"x","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"Paris\"}"}}]},"finish_reason":null}]}`,
	`{"id":"chatcmpl-t1","object":"chat.completion.chunk","created":1741569952,"model":"x","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`,
}

const toolUsageChunk = `{"id":"chatcmpl-t1","object":"chat.completion.chunk","created":1741569952,"model":"x","choices":[],` +
	`"usage":{"prompt_tokens":60,"completion_tokens":17,"total_tokens":77}}`

// toolUpstream answers like an OpenAI-style provider asked to call
// get_weather, and keeps the last request body it got.
type toolUpstream struct {
	*httptest.Server
	last atomic.Pointer[map[string]json.RawMessage]
}

func newToolUpstream(t *testing.T) *toolUpstream {
	u := &toolUpstream{}
	u.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]json.RawMessage
		_ = json.NewDecoder(r.Body).Decode(&body)
		u.last.Store(&body)
		if string(body["stream"]) != "true" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, toolAnswer)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for _, c := range append(toolChunks, toolUsageChunk) {
			_, _ = io.WriteString(w, "data: "+c+"\n\n")
		}
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	t.Cleanup(u.Close)
	return u
}

// sameJSON reports whether got holds the same JSON value as want.
func sameJSON(t *testing.T, got []byte, want string) bool {
	t.Helper()
	if len(got) == 0 {
		return false
	}
	var x, y any
	if err := json.Unmarshal(got, &x); err != nil {
		t.Fatalf("%s: %v", got, err)
	}
	if err := json.Unmarshal([]byte(want), &y); err != nil {
		t.Fatalf("%s: %v", want, err)
	}
	return reflect.DeepEqual(x, y)
}

// streamedArguments joins the argument pieces of tool call 0.
func streamedArguments(t *testing.T, events []string) string {
	t.Helper()
	var args strings.Builder
	for _, ev := range events {
		var c struct {
			Choices []struct {
				Delta struct {
					ToolCalls []struct {
						Function struct{ Arguments string }
					} `json:"tool_calls"`
				}
			}
		}
		if err := json.Unmarshal([]byte(ev), &c); err != nil {
			t.Fatalf("%s: %v", ev, err)
		}
		for _, ch := range c.Choices {
			for _, tc := range ch.Delta.ToolCalls {
				args.WriteString(tc.Function.Arguments)
			}
		}
	}
	return args.String()
}

func TestToolCallPlainPassesThrough(t *testing.T) {
	up := newToolUpstream(t)
	h := newHarness(t, nil, func(c *config.Config) {
		c.Providers = []config.Provider{{Name: "u", BaseURL: up.URL + "/v1", MaxConcurrent: 4}}
		c.Models = []config.Model{{Name: "m", Targets: []config.Target{{Provider: "u", Model: "x"}}}}
	})
	// the first turn asks for the tool; the second sends its result back
	turns := []string{
		`[{"role":"user","content":"Weather in Paris?"}]`,
		`[{"role":"user","content":"Weather in Paris?"},` +
			`{"role":"assistant","content":null,"tool_calls":[{"id":"call_1","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"Paris\"}"}}]},` +
			`{"role":"tool","tool_call_id":"call_1","content":"18 C, sunny"}]`,
	}
	for i, msgs := range turns {
		resp := h.post(context.Background(),
			`{"model":"m","messages":`+msgs+`,"tools":`+toolsJSON+`,"tool_choice":"auto","parallel_tool_calls":false}`)
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || string(body) != toolAnswer {
			t.Fatalf("turn %d: status %d, body %s; want the provider's tool call unchanged", i+1, resp.StatusCode, body)
		}
		got := *up.last.Load()
		for field, want := range map[string]string{"messages": msgs, "tools": toolsJSON, "tool_choice": `"auto"`,
			"parallel_tool_calls": "false"} {
			if !sameJSON(t, got[field], want) {
				t.Errorf("turn %d: the provider got %s = %s, want %s", i+1, field, got[field], want)
			}
		}
	}
	eventually(t, "reported usage", func() bool {
		return h.gw.m.tokens.With("m", "u", "completion", "reported").Value() == 2*17
	})
}

func TestToolCallStreamPassesThrough(t *testing.T) {
	up := newToolUpstream(t)
	h := newHarness(t, nil, func(c *config.Config) {
		c.Providers = []config.Provider{{Name: "u", BaseURL: up.URL + "/v1", MaxConcurrent: 4}}
		c.Models = []config.Model{{Name: "m", Targets: []config.Target{{Provider: "u", Model: "x"}}}}
	})
	r := readStream(h.post(context.Background(),
		`{"model":"m","messages":[{"role":"user","content":"Weather in Paris?"}],"stream":true,"tools":`+toolsJSON+`}`))
	// the usage chunk the gateway asked for is not the client's
	if r.err != nil || !r.done || r.usage != nil || r.errEv != nil {
		t.Fatalf("stream = %+v", r)
	}
	if got, want := strings.Join(r.events, "\n"), strings.Join(toolChunks, "\n"); got != want {
		t.Fatalf("the client got\n%s\nwant the provider's chunks unchanged\n%s", got, want)
	}
	if args := streamedArguments(t, r.events); args != `{"city":"Paris"}` {
		t.Fatalf("arguments joined from the chunks = %q", args)
	}
	if got := (*up.last.Load())["tools"]; !sameJSON(t, got, toolsJSON) {
		t.Fatalf("the provider got tools = %s", got)
	}
	eventually(t, "reported usage", func() bool {
		return h.gw.m.tokens.With("m", "u", "completion", "reported").Value() == 17
	})
}

func TestToolCallFailsOverBeforeTheFirstByte(t *testing.T) {
	var downHits atomic.Int64
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		downHits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer down.Close()
	up := newToolUpstream(t)
	h := newHarness(t, nil, func(c *config.Config) {
		c.Providers = []config.Provider{
			{Name: "down", BaseURL: down.URL + "/v1", MaxConcurrent: 4},
			{Name: "u", BaseURL: up.URL + "/v1", MaxConcurrent: 4},
		}
		c.Models = []config.Model{{Name: "m", Targets: []config.Target{{Provider: "down", Model: "x"}, {Provider: "u", Model: "x"}}}}
	})
	for i, stream := range []bool{false, true} {
		resp := h.post(context.Background(), `{"model":"m","messages":[{"role":"user","content":"Weather in Paris?"}],`+
			`"tools":`+toolsJSON+`,"stream":`+strconv.FormatBool(stream)+`}`)
		if p, n := resp.Header.Get("X-ModelMesh-Provider"), resp.Header.Get("X-ModelMesh-Attempts"); p != "u" || n != "2" {
			t.Fatalf("stream=%v: answered by %q after %s attempts, want u after 2", stream, p, n)
		}
		if stream {
			r := readStream(resp)
			if !r.done || strings.Join(r.events, "\n") != strings.Join(toolChunks, "\n") {
				t.Fatalf("stream after failover = %+v", r)
			}
		} else {
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if string(body) != toolAnswer {
				t.Fatalf("plain answer after failover = %s", body)
			}
		}
		if got := (*up.last.Load())["tools"]; !sameJSON(t, got, toolsJSON) {
			t.Fatalf("stream=%v: the second provider got tools = %s", stream, got)
		}
		if n := downHits.Load(); n != int64(i+1) {
			t.Fatalf("stream=%v: the first provider got %d requests, want %d", stream, n, i+1)
		}
	}
}
