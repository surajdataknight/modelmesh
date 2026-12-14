// Package api holds the OpenAI Chat Completions wire types that ModelMesh
// understands. The gateway treats this dialect as its lingua franca: it
// validates and rewrites only the fields it needs and forwards every other
// field verbatim.
package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"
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
// sees it).
func (r *ChatRequest) UpstreamBody(upstreamModel string) ([]byte, error) {
	out := make(map[string]json.RawMessage, len(r.raw)+1)
	for k, v := range r.raw {
		out[k] = v
	}
	out["model"] = json.RawMessage(strconv.Quote(upstreamModel))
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

// ChunkInfo is what the gateway learns from one streamed chunk.
type ChunkInfo struct {
	Valid      bool   // payload is a valid, non-empty JSON object
	HasContent bool   // carries a non-empty content string
	TextBytes  int    // answer text in bytes: "content" strings, else tool-call "arguments"
	UsageOnly  bool   // the final usage chunk with no choices
	Usage      *Usage // non-nil when the chunk reports usage
	ErrorBody  bool   // the provider sent an error in-band
}

var (
	keyUsage     = []byte(`"usage"`)
	keyError     = []byte(`"error"`)
	keyContent   = []byte(`"content"`)
	keyArguments = []byte(`"arguments"`)
)

// InspectChunk extracts accounting and error information from one OpenAI
// stream chunk or a non-streaming completion body. Any valid, non-empty JSON
// object is accepted, because providers add their own chunks (empty choices,
// choices without a delta, usage without choices) that clients expect to
// receive. The fast path
// (ordinary content chunk) performs a validity scan plus a few byte
// searches and does not decode the JSON.
func InspectChunk(p []byte) ChunkInfo {
	info := ChunkInfo{Valid: isNonEmptyObject(p) && json.Valid(p)}
	if !info.Valid {
		return info
	}
	info.TextBytes = stringValuesLen(p, keyContent)
	info.HasContent = info.TextBytes > 0
	if !info.HasContent {
		// Tool-call arguments come in chunks without content; looking for
		// them only there keeps content chunks, the common case, fast.
		info.TextBytes = stringValuesLen(p, keyArguments)
	}
	hasUsage := valueStartsWith(p, keyUsage, '{')
	hasError := valueStartsWith(p, keyError, '{', '"')
	if !hasUsage && !hasError {
		return info
	}
	var c struct {
		Choices []json.RawMessage `json:"choices"`
		Usage   *Usage            `json:"usage"`
		Error   json.RawMessage   `json:"error"`
	}
	if json.Unmarshal(p, &c) != nil {
		info.Valid = false
		return info
	}
	info.Usage = c.Usage
	info.UsageOnly = c.Usage != nil && len(c.Choices) == 0
	info.ErrorBody = len(c.Error) > 0 && string(c.Error) != "null"
	return info
}

// isNonEmptyObject reports whether p starts like a JSON object with at least
// one member. json.Valid checks the rest.
func isNonEmptyObject(p []byte) bool {
	i := skipWS(p, 0)
	if i >= len(p) || p[i] != '{' {
		return false
	}
	i = skipWS(p, i+1)
	return i < len(p) && p[i] != '}'
}

// valueStartsWith reports whether some occurrence of key is followed by ':'
// and a value whose first byte is one of first. It is a heuristic
// pre-filter; a positive result is always confirmed by a real decode.
func valueStartsWith(p, key []byte, first ...byte) bool {
	for {
		i := bytes.Index(p, key)
		if i < 0 {
			return false
		}
		p = p[i+len(key):]
		j := skipWS(p, 0)
		if j < len(p) && p[j] == ':' {
			j = skipWS(p, j+1)
			if j < len(p) && bytes.IndexByte(first, p[j]) >= 0 {
				return true
			}
		}
	}
}

// stringValuesLen adds up the text length of every string value of key in
// p, without decoding the JSON.
func stringValuesLen(p, key []byte) int {
	n := 0
	for {
		i := bytes.Index(p, key)
		if i < 0 {
			return n
		}
		p = p[i+len(key):]
		j := skipWS(p, 0)
		if j < len(p) && p[j] == ':' {
			j = skipWS(p, j+1)
			if j < len(p) && p[j] == '"' {
				if end := stringEnd(p, j); end > 0 {
					n += textLen(p[j:end])
					p = p[end:]
				}
			}
		}
	}
}

// stringEnd returns the index just past the JSON string that starts at
// p[i], or -1 if it does not end.
func stringEnd(p []byte, i int) int {
	for i++; i < len(p); i++ {
		switch p[i] {
		case '\\':
			i++
		case '"':
			return i + 1
		}
	}
	return -1
}

// textLen returns the length in bytes of the text a JSON string literal
// (quotes included) stands for, with escapes decoded: \u0928 is the 3
// bytes of its UTF-8 form, so the length does not depend on how the
// sender escaped the text. Anything other than a string counts 0.
func textLen(lit []byte) int {
	if len(lit) < 2 || lit[0] != '"' {
		return 0
	}
	n := 0
	for i := 1; i < len(lit)-1; i++ {
		if lit[i] != '\\' {
			n++
			continue
		}
		i++
		r, ok := rune(0), false
		if lit[i] == 'u' && i+4 < len(lit) {
			r, ok = hex4(lit[i+1 : i+5])
		}
		switch {
		case !ok:
			n++ // \n, \", \\ and the like
		case utf16.IsSurrogate(r):
			n += 2 // half of a pair that stands for one 4-byte character
			i += 4
		default:
			n += utf8.RuneLen(r)
			i += 4
		}
	}
	return n
}

func hex4(b []byte) (rune, bool) {
	var r rune
	for _, c := range b {
		switch {
		case '0' <= c && c <= '9':
			c -= '0'
		case 'a' <= c && c <= 'f':
			c -= 'a' - 10
		case 'A' <= c && c <= 'F':
			c -= 'A' - 10
		default:
			return 0, false
		}
		r = r<<4 | rune(c)
	}
	return r, true
}

func skipWS(p []byte, i int) int {
	for i < len(p) && (p[i] == ' ' || p[i] == '\t' || p[i] == '\n' || p[i] == '\r') {
		i++
	}
	return i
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
