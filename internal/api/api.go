// Package api holds the OpenAI Chat Completions wire types that ModelMesh
// understands. The gateway treats this dialect as its lingua franca: it
// validates and rewrites only the fields it needs and forwards every other
// field verbatim.
package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
)

// Error types used in error bodies (OpenAI-style "type" field).
const (
	TypeInvalidRequest = "invalid_request_error"
	TypeAuthentication = "authentication_error"
	TypeRateLimit      = "rate_limit_error"
	TypeNotFound       = "not_found_error"
	TypeOverloaded     = "overloaded_error"
	TypeUpstream       = "upstream_error"
	TypeTimeout        = "timeout_error"
	TypeServer         = "server_error"
)

// ErrorBody is the OpenAI-compatible error envelope.
type ErrorBody struct {
	Error ErrorDetail `json:"error"`
}

// ErrorDetail describes one error.
type ErrorDetail struct {
	Message string  `json:"message"`
	Type    string  `json:"type"`
	Param   *string `json:"param"`
	Code    string  `json:"code"`
}

// Usage is the OpenAI token usage object.
type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

// ChatRequest is a validated chat completion request. Only the fields the
// gateway acts on are decoded; the rest stay as raw JSON and are forwarded
// unchanged.
type ChatRequest struct {
	Model        string
	Stream       bool
	IncludeUsage bool // the client asked for stream_options.include_usage
	PromptTokens int  // estimated from the request's text, see promptTokens
	raw          map[string]json.RawMessage
}

// RequestError is a client-side validation failure.
type RequestError struct {
	Param   string
	Message string
}

func (e *RequestError) Error() string { return e.Message }

func badRequest(param, format string, args ...any) *RequestError {
	return &RequestError{Param: param, Message: fmt.Sprintf(format, args...)}
}

// ParseChatRequest validates the parts of the request the gateway relies on.
// It deliberately does not validate message content: that is the provider's
// job, and the gateway must not drift from providers' evolving schemas.
func ParseChatRequest(body []byte) (*ChatRequest, *RequestError) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil || raw == nil {
		return nil, badRequest("", "request body must be a JSON object")
	}
	req := &ChatRequest{raw: raw}

	m, ok := raw["model"]
	if !ok || json.Unmarshal(m, &req.Model) != nil || req.Model == "" {
		return nil, badRequest("model", "model is required and must be a non-empty string")
	}

	msgs, ok := raw["messages"]
	if !ok {
		return nil, badRequest("messages", "messages is required")
	}
	var list []map[string]json.RawMessage
	if err := json.Unmarshal(msgs, &list); err != nil || len(list) == 0 {
		return nil, badRequest("messages", "messages must be a non-empty array of objects")
	}
	for i, msg := range list {
		var role string
		if r, ok := msg["role"]; !ok || json.Unmarshal(r, &role) != nil || role == "" {
			return nil, badRequest(fmt.Sprintf("messages[%d].role", i), "messages[%d].role must be a non-empty string", i)
		}
	}

	if s, ok := raw["stream"]; ok && string(s) != "null" {
		if err := json.Unmarshal(s, &req.Stream); err != nil {
			return nil, badRequest("stream", "stream must be a boolean")
		}
	}
	if so, ok := raw["stream_options"]; ok && string(so) != "null" {
		var opts struct {
			IncludeUsage *bool `json:"include_usage"`
		}
		if err := json.Unmarshal(so, &opts); err != nil {
			return nil, badRequest("stream_options", "stream_options must be an object")
		}
		if !req.Stream {
			return nil, badRequest("stream_options", "stream_options is only allowed when stream is true")
		}
		req.IncludeUsage = opts.IncludeUsage != nil && *opts.IncludeUsage
	}
	req.PromptTokens = promptTokens(list, raw["tools"])
	return req, nil
}

// promptTokens estimates the prompt in tokens from the text a provider
// counts: each message's text, name and tool calls, and the tool
// definitions, plus 3 tokens per message and 3 for the reply (role and
// framing). Images, audio and files add nothing: their data is not text,
// and providers count them by size or length, not by bytes.
func promptTokens(msgs []map[string]json.RawMessage, tools json.RawMessage) int {
	n := 0
	for _, m := range msgs {
		n += contentLen(m["content"]) + textLen(m["name"])
		if tc := m["tool_calls"]; len(tc) > 0 && tc[0] == '[' {
			var calls []struct {
				Function struct {
					Name      json.RawMessage `json:"name"`
					Arguments json.RawMessage `json:"arguments"`
				} `json:"function"`
			}
			if json.Unmarshal(tc, &calls) == nil {
				for _, c := range calls {
					n += textLen(c.Function.Name) + textLen(c.Function.Arguments)
				}
			}
		}
	}
	if len(tools) > 0 && string(tools) != "null" {
		n += len(tools)
	}
	return EstimateTokens(n) + 3*len(msgs) + 3
}

// contentLen is the text length in bytes of a message's content: a string,
// or an array of parts of which only "text" parts hold text.
func contentLen(c json.RawMessage) int {
	if len(c) == 0 || c[0] != '[' {
		return textLen(c)
	}
	var parts []struct {
		Type string          `json:"type"`
		Text json.RawMessage `json:"text"`
	}
	if json.Unmarshal(c, &parts) != nil {
		return 0
	}
	n := 0
	for _, p := range parts {
		if p.Type == "text" {
			n += textLen(p.Text)
		}
	}
	return n
}

// UpstreamBody renders the request for one upstream target: the model alias
// is replaced with the upstream model name and, for streams, usage reporting
// is always requested so the gateway can account tokens even when the client
// did not ask for them (the extra chunk is filtered out before the client
// sees it). params are the target's own fields: each one is added unless the
// client sent that setting.
func (r *ChatRequest) UpstreamBody(upstreamModel string, params map[string]json.RawMessage) ([]byte, error) {
	out := make(map[string]json.RawMessage, len(r.raw)+len(params)+1)
	for k, v := range params {
		if _, sent := r.raw[otherName[k]]; !sent {
			out[k] = v
		}
	}
	for k, v := range r.raw {
		out[k] = v
	}
	model, err := json.Marshal(upstreamModel)
	if err != nil {
		return nil, err
	}
	out["model"] = model
	if r.Stream {
		opts := map[string]json.RawMessage{}
		if so, ok := r.raw["stream_options"]; ok && string(so) != "null" {
			if err := json.Unmarshal(so, &opts); err != nil {
				return nil, err
			}
		}
		opts["include_usage"] = json.RawMessage("true")
		b, err := json.Marshal(opts)
		if err != nil {
			return nil, err
		}
		out["stream_options"] = b
	}
	return json.Marshal(out)
}

// otherName holds the settings that have two names. Providers may refuse a
// request that has both.
var otherName = map[string]string{
	"max_tokens":            "max_completion_tokens",
	"max_completion_tokens": "max_tokens",
}

// ChunkInfo is what the gateway learns from one streamed chunk.
type ChunkInfo struct {
	Valid      bool   // payload is a valid, non-empty JSON object
	HasContent bool   // carries a non-empty content string
	HasTool    bool   // carries a tool call, or a part of one
	TextBytes  int    // answer text in bytes: "content" strings, else tool-call "arguments"
	UsageOnly  bool   // the final usage chunk with no choices
	Usage      *Usage // non-nil when the chunk reports usage
	ErrorBody  bool   // the provider sent an error in-band
}

// InspectChunk extracts accounting and error information from one OpenAI
// stream chunk or a non-streaming completion body. Any non-empty JSON
// object is accepted, because providers add their own chunks (empty
// choices, choices without a delta, usage without choices) that clients
// expect to receive. A field of an unexpected type is skipped: json.Unmarshal
// reports it only after decoding the rest.
func InspectChunk(p []byte) ChunkInfo {
	t := bytes.TrimSpace(p)
	if len(t) == 0 || t[0] != '{' || string(bytes.TrimSpace(t[1:])) == "}" {
		return ChunkInfo{} // not an object, or an empty one
	}
	var c struct {
		Choices []struct {
			Delta   message `json:"delta"`   // a stream chunk
			Message message `json:"message"` // a plain answer
		} `json:"choices"`
		Usage *Usage          `json:"usage"`
		Error json.RawMessage `json:"error"`
	}
	var typeErr *json.UnmarshalTypeError
	if err := json.Unmarshal(p, &c); err != nil && !errors.As(err, &typeErr) {
		return ChunkInfo{} // not valid JSON
	}
	info := ChunkInfo{Valid: true, Usage: c.Usage}
	args := 0
	for _, ch := range c.Choices {
		for _, m := range []message{ch.Delta, ch.Message} {
			info.TextBytes += len(m.Content)
			info.HasTool = info.HasTool || len(m.ToolCalls) > 0
			for _, tc := range m.ToolCalls {
				args += len(tc.Function.Arguments)
			}
		}
	}
	info.HasContent = info.TextBytes > 0
	if !info.HasContent {
		info.TextBytes = args // tool-call chunks carry arguments instead of content
	}
	info.UsageOnly = c.Usage != nil && len(c.Choices) == 0
	info.ErrorBody = len(c.Error) > 0 && (c.Error[0] == '{' || c.Error[0] == '"')
	return info
}

// message is the part of a choice the gateway reads.
type message struct {
	Content   string `json:"content"`
	ToolCalls []struct {
		Function struct {
			Arguments string `json:"arguments"`
		} `json:"function"`
	} `json:"tool_calls"`
}

// textLen is the length in bytes of the text a JSON string stands for, with
// escapes decoded; anything other than a string counts 0.
func textLen(raw json.RawMessage) int {
	var s string
	if json.Unmarshal(raw, &s) != nil {
		return 0
	}
	return len(s)
}

// SetModel returns the JSON object p with its top-level "model" set to
// model. The object is re-encoded: the same values, keys sorted, spaces
// dropped. p comes back unchanged if it is not an object or has no "model".
func SetModel(p []byte, model string) []byte {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(p, &m); err != nil || m["model"] == nil {
		return p
	}
	v, err := json.Marshal(model)
	if err != nil {
		return p
	}
	m["model"] = v
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(m); err != nil {
		return p
	}
	return bytes.TrimSuffix(b.Bytes(), []byte("\n"))
}

// EstimateTokens turns a length of text in bytes into tokens, at about 4
// bytes per token. It is a deliberately rough fallback, used when the
// provider reports no usage and to price a request before it is sent.
// Metrics label it "estimated" so it is never confused with
// provider-reported numbers.
func EstimateTokens(nBytes int) int {
	if nBytes <= 0 {
		return 0
	}
	return (nBytes + 3) / 4
}
