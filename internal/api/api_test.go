package api

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestParseChatRequestValid(t *testing.T) {
	req, err := ParseChatRequest([]byte(`{
		"model": "fast",
		"messages": [{"role": "user", "content": "hi"}],
		"stream": true,
		"stream_options": {"include_usage": true},
		"temperature": 0.2,
		"x_vendor_field": {"keep": "me"}
	}`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if req.Model != "fast" || !req.Stream || !req.IncludeUsage {
		t.Fatalf("parsed = %+v", req)
	}
}

func TestParseChatRequestInvalid(t *testing.T) {
	cases := map[string]string{
		`[]`:                                       "",
		`{"messages":[{"role":"user"}]}`:           "model",
		`{"model":"","messages":[{"role":"u"}]}`:   "model",
		`{"model":"m"}`:                            "messages",
		`{"model":"m","messages":[]}`:              "messages",
		`{"model":"m","messages":[{"content":1}]}`: "messages[0].role",
		`{"model":"m","messages":[{"role":"u"}],"stream":"yes"}`:                          "stream",
		`{"model":"m","messages":[{"role":"u"}],"stream_options":{"include_usage":true}}`: "stream_options",
		`not json`: "",
	}
	for body, param := range cases {
		_, err := ParseChatRequest([]byte(body))
		if err == nil {
			t.Errorf("%s: expected error", body)
			continue
		}
		if err.Param != param {
			t.Errorf("%s: param = %q, want %q", body, err.Param, param)
		}
	}
}

func TestUpstreamBodyRewritesModelAndPreservesUnknownFields(t *testing.T) {
	req, rerr := ParseChatRequest([]byte(`{"model":"fast","messages":[{"role":"user","content":"hi"}],"stream":true,"stream_options":{"foo":1},"x_vendor_field":{"keep":"me"}}`))
	if rerr != nil {
		t.Fatal(rerr)
	}
	body, err := req.UpstreamBody("llama3.2:1b", nil)
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatal(err)
	}
	if out["model"] != "llama3.2:1b" {
		t.Errorf("model = %v", out["model"])
	}
	so := out["stream_options"].(map[string]any)
	if so["include_usage"] != true || so["foo"] != float64(1) {
		t.Errorf("stream_options = %v", so)
	}
	if out["x_vendor_field"].(map[string]any)["keep"] != "me" {
		t.Errorf("unknown field not preserved: %v", out)
	}
	if req.IncludeUsage {
		t.Error("client did not ask for usage")
	}
}

func TestUpstreamBodyNonStreamHasNoStreamOptions(t *testing.T) {
	req, _ := ParseChatRequest([]byte(`{"model":"fast","messages":[{"role":"user","content":"hi"}]}`))
	body, err := req.UpstreamBody("up", nil)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(body), "stream_options") {
		t.Fatalf("unexpected stream_options in %s", body)
	}
}

func TestInspectChunk(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want ChunkInfo
	}{
		{"content", `{"choices":[{"index":0,"delta":{"content":" hi"},"finish_reason":null}],"usage":null}`,
			ChunkInfo{Valid: true, HasContent: true, TextBytes: 3}},
		{"escaped content", `{"choices":[{"delta":{"content":"\u0928\u092e a\n\"\ud83d\ude80"}}]}`,
			ChunkInfo{Valid: true, HasContent: true, TextBytes: 3 + 3 + 1 + 1 + 1 + 1 + 4}},
		{"two choices", `{"choices":[{"index":0,"delta":{"content":"a"}},{"index":1,"delta":{"content":"bc"}}]}`,
			ChunkInfo{Valid: true, HasContent: true, TextBytes: 3}},
		{"tool call arguments", `{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"city\":"}}]}}]}`,
			ChunkInfo{Valid: true, TextBytes: 8}},
		{"plain tool call", `{"choices":[{"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_1","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"Paris\"}"}}]}}]}`,
			ChunkInfo{Valid: true, TextBytes: 16}},
		{"role only", `{"choices":[{"delta":{"role":"assistant","content":""}}]}`,
			ChunkInfo{Valid: true}},
		{"usage only", `{"choices":[],"usage":{"prompt_tokens":3,"completion_tokens":5,"total_tokens":8}}`,
			ChunkInfo{Valid: true, UsageOnly: true, Usage: &Usage{3, 5, 8}}},
		{"usage with choices", `{"choices":[{"delta":{}}],"usage": {"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`,
			ChunkInfo{Valid: true, Usage: &Usage{1, 1, 2}}},
		{"error", `{"error":{"message":"overloaded","type":"server_error"}}`,
			ChunkInfo{Valid: true, ErrorBody: true}},
		{"content mentions usage", `{"choices":[{"delta":{"content":"\"usage\": {x}"}}]}`,
			ChunkInfo{Valid: true, HasContent: true, TextBytes: 12}},
		{"error string", `{"error":"overloaded"}`, ChunkInfo{Valid: true, ErrorBody: true}},
		{"error null", `{"error":null,"choices":[{"delta":{"content":"x"}}]}`,
			ChunkInfo{Valid: true, HasContent: true, TextBytes: 1}},
		{"null", `null`, ChunkInfo{}},
		{"string", `"hi"`, ChunkInfo{}},
		{"array", `[{"choices":[]}]`, ChunkInfo{}},
		{"empty object", `{}`, ChunkInfo{}},
		{"empty object with spaces", ` { } `, ChunkInfo{}},
		{"empty choices with provider fields", `{"choices":[],"prompt_filter_results":[{"prompt_index":0}]}`,
			ChunkInfo{Valid: true}},
		{"choice without delta", `{"choices":[{"index":0,"finish_reason":null,"content_filter_results":{}}]}`,
			ChunkInfo{Valid: true}},
		{"usage without choices", `{"usage":{"prompt_tokens":1,"completion_tokens":2,"total_tokens":3}}`,
			ChunkInfo{Valid: true, UsageOnly: true, Usage: &Usage{1, 2, 3}}},
		{"finish only", `{"choices":[{"finish_reason":"stop"}]}`, ChunkInfo{Valid: true}},
		{"tool call", `{"choices":[{"delta":{"tool_calls":[{"index":0}]}}]}`, ChunkInfo{Valid: true}},
		{"malformed", `{"choices":[{"delta":`, ChunkInfo{}},
		{"plain completion", `{"choices":[{"message":{"role":"assistant","content":"hi"}}],"usage":{"prompt_tokens":2,"completion_tokens":4,"total_tokens":6}}`,
			ChunkInfo{Valid: true, HasContent: true, TextBytes: 2, Usage: &Usage{2, 4, 6}}},
	}
	for _, c := range cases {
		got := InspectChunk([]byte(c.in))
		if got.Valid != c.want.Valid || got.HasContent != c.want.HasContent || got.TextBytes != c.want.TextBytes ||
			got.UsageOnly != c.want.UsageOnly || got.ErrorBody != c.want.ErrorBody ||
			(got.Usage == nil) != (c.want.Usage == nil) || (got.Usage != nil && *got.Usage != *c.want.Usage) {
			t.Errorf("%s: got %+v, want %+v", c.name, got, c.want)
		}
	}
}

func TestSetModel(t *testing.T) {
	cases := []struct{ name, in, want string }{
		{"top level", `{"id":"c1", "model":"real", "choices":[{"delta":{"content":"a<b & c"}}]}`,
			`{"choices":[{"delta":{"content":"a<b & c"}}],"id":"c1","model":"fast"}`},
		{"no model", `{"id":"c1","choices":[]}`, `{"id":"c1","choices":[]}`},
		{"nested model only", `{"x":{"model":"real"}}`, `{"x":{"model":"real"}}`},
		{"array", `[{"model":"real"}]`, `[{"model":"real"}]`},
		{"not json", `{"model":`, `{"model":`},
	}
	for _, c := range cases {
		if got := string(SetModel([]byte(c.in), "fast")); got != c.want {
			t.Errorf("%s: got %s, want %s", c.name, got, c.want)
		}
	}
}

func TestPromptTokens(t *testing.T) {
	// text bytes / 4 rounded up, plus 3 per message and 3 for the reply
	const tools = `[{"type":"function","function":{"name":"get_weather","parameters":{"type":"object"}}}]`
	cases := []struct {
		name, body string
		want       int
	}{
		{"one message", `{"model":"m","messages":[{"role":"user","content":"hello"}]}`, 2 + 3 + 3},
		{"name", `{"model":"m","messages":[{"role":"user","name":"ana","content":"hi"}]}`, 2 + 3 + 3},
		// 6 Devanagari letters of 3 bytes, a space and a 4-byte emoji: 23 bytes
		{"UTF-8", `{"model":"m","messages":[{"role":"user","content":"नमस्ते 🚀"}]}`, 6 + 3 + 3},
		{"escaped", `{"model":"m","messages":[{"role":"user","content":"\u0928\u092e\u0938\u094d\u0924\u0947 \ud83d\ude80"}]}`,
			6 + 3 + 3},
		{"parts: only text counts", `{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"What is this?"},` +
			`{"type":"image_url","image_url":{"url":"data:image/png;base64,iVBORw0KGgo="}},` +
			`{"type":"input_audio","input_audio":{"data":"UklGRg==","format":"wav"}}]}]}`, 4 + 3 + 3},
		{"tool calls and tools", `{"model":"m","messages":[` +
			`{"role":"system","content":"Be brief."},` +
			`{"role":"user","content":"Weather in Paris?"},` +
			`{"role":"assistant","content":null,"tool_calls":[{"id":"call_1","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"Paris\"}"}}]},` +
			`{"role":"tool","tool_call_id":"call_1","content":"18 C, sunny"}],"tools":` + tools + `}`,
			(9+17+11+16+11+len(tools)+3)/4 + 4*3 + 3},
		{"odd shapes count what they can", `{"model":"m","messages":[{"role":"user","content":42},` +
			`{"role":"user","content":[1,2]},{"role":"assistant","tool_calls":"x"},` +
			`{"role":"user","content":"hello"}],"tools":null}`, 2 + 4*3 + 3},
	}
	for _, c := range cases {
		req, err := ParseChatRequest([]byte(c.body))
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if req.PromptTokens != c.want {
			t.Errorf("%s: %d tokens, want %d", c.name, req.PromptTokens, c.want)
		}
	}
}

const benchChunk = `{"id":"chatcmpl-123","object":"chat.completion.chunk","created":1700000000,"model":"mock-small","choices":[{"index":0,"delta":{"content":" lorem"},"finish_reason":null}]}`

func BenchmarkInspectChunk(b *testing.B) {
	p := []byte(benchChunk)
	b.ReportAllocs()
	for b.Loop() {
		_ = InspectChunk(p)
	}
}

func TestUpstreamBodyModelNameIsValidJSON(t *testing.T) {
	req, rerr := ParseChatRequest([]byte(`{"model":"a","messages":[{"role":"user","content":"x"}]}`))
	if rerr != nil {
		t.Fatal(rerr)
	}
	for _, name := range []string{"plain", `quote"and\slash`, "bell\a", "ctrl\x01", "tag\U000E0001"} {
		body, err := req.UpstreamBody(name, nil)
		if err != nil {
			t.Fatalf("%q: %v", name, err)
		}
		var got struct {
			Model string `json:"model"`
		}
		if err := json.Unmarshal(body, &got); err != nil || got.Model != name {
			t.Fatalf("%q: got %q, err %v", name, got.Model, err)
		}
	}
}
