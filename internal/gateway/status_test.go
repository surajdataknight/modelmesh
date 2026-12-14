package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/surajdataknight/modelmesh/internal/mock"
)

func adminGet(h *harness, path string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.gw.AdminHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

func TestRequestsListShowsFailover(t *testing.T) {
	h := newHarness(t, []mockSpec{{"a", func(p *mock.Profile) { p.ErrorRate = 1 }}, healthy("b")}, nil)
	resp := h.post(context.Background(), `{"model":"m","messages":[{"role":"user","content":"secret-prompt-text"}]}`)
	var answer struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	err := json.NewDecoder(resp.Body).Decode(&answer)
	resp.Body.Close()
	if err != nil || resp.StatusCode != 200 || len(answer.Choices) != 1 || answer.Choices[0].Message.Content == "" {
		t.Fatalf("status=%d err=%v answer=%+v", resp.StatusCode, err, answer)
	}

	rec := adminGet(h, "/admin/requests")
	body := rec.Body.String()
	var out struct {
		Models   []map[string]any `json:"models"`
		Answers  json.RawMessage  `json:"answers"`
		Requests []requestRecord  `json:"requests"`
	}
	if err := json.Unmarshal([]byte(body), &out); err != nil {
		t.Fatalf("%v\n%s", err, body)
	}
	if got := string(out.Answers); got != `[{"provider":"a","count":0},{"provider":"b","count":1}]` {
		t.Fatalf("answers = %s", got)
	}
	counts := map[string]string{}
	for _, m := range out.Models {
		b, _ := json.Marshal(m)
		counts[m["model"].(string)] = string(b)
	}
	if len(counts) != 3 ||
		counts["m"] != `{"failovers":1,"model":"m","requests":1,"retries":0,"successes":1}` ||
		counts["a-only"] != `{"failovers":0,"model":"a-only","requests":0,"retries":0,"successes":0}` {
		t.Fatalf("models = %v", counts)
	}
	if len(out.Requests) != 1 {
		t.Fatalf("requests = %+v", out.Requests)
	}
	r := out.Requests[0]
	if r.Model != "m" || r.Outcome != "success" || r.Status != 200 || r.Provider != "b" ||
		r.UpstreamModel != "mock-small" || r.Attempts != 2 || r.Failovers != 1 || r.Retries != 0 ||
		r.CompletionTokens != 8 || r.ErrorCode != "" || r.ID != resp.Header.Get("X-Request-Id") {
		t.Fatalf("request = %+v", r)
	}
	for _, text := range []string{"secret-prompt-text", answer.Choices[0].Message.Content} {
		if strings.Contains(body, text) {
			t.Fatalf("/admin/requests holds request or answer text %q:\n%s", text, body)
		}
	}
}

func TestRequestsListKeepsNewest(t *testing.T) {
	var r recentRequests
	if got := r.newestFirst(); got == nil || len(got) != 0 {
		t.Fatalf("empty list = %#v, want [] (JSON [] not null)", got)
	}
	for i := range recentMax + 10 {
		r.add(requestRecord{ID: strconv.Itoa(i)})
	}
	got := r.newestFirst()
	if len(got) != recentMax || got[0].ID != strconv.Itoa(recentMax+9) || got[recentMax-1].ID != "10" {
		t.Fatalf("len=%d first=%s last=%s", len(got), got[0].ID, got[len(got)-1].ID)
	}
}

func TestStatusPageOnAdminOnly(t *testing.T) {
	h := newHarness(t, []mockSpec{healthy("a")}, nil)
	for path, want := range map[string]string{
		"/":          "<title>ModelMesh status</title>",
		"/status.js": "// @ts-check",
	} {
		rec := adminGet(h, path)
		if rec.Code != 200 || !strings.Contains(rec.Body.String(), want) {
			t.Errorf("admin %s: %d, body lacks %q", path, rec.Code, want)
		}
	}
	if rec := adminGet(h, "/jsconfig.json"); rec.Code != http.StatusNotFound {
		t.Errorf("admin /jsconfig.json: %d, want 404", rec.Code)
	}
	resp, err := h.client.Get(h.ts.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("public /: %d, want 404", resp.StatusCode)
	}
}
