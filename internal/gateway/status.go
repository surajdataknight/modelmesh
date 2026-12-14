package gateway

import (
	"embed"
	"net/http"
	"sync"
	"time"
)

// statusPage is the page the admin listener serves at /.
//
//go:embed ui/index.html ui/status.js
var statusPage embed.FS

// recentMax is how many finished requests GET /admin/requests lists.
const recentMax = 50

// requestRecord is one finished request. It never holds prompt or answer
// text.
type requestRecord struct {
	Time             time.Time `json:"time"`
	ID               string    `json:"id"`
	Model            string    `json:"model"`
	Stream           bool      `json:"stream"`
	Outcome          string    `json:"outcome"`
	Status           int       `json:"status"`
	Provider         string    `json:"provider"`
	UpstreamModel    string    `json:"upstream_model"`
	Attempts         int       `json:"attempts"`
	Retries          int       `json:"retries"`
	Failovers        int       `json:"failovers"`
	TTFBMs           float64   `json:"ttfb_ms"`
	DurationMs       float64   `json:"duration_ms"`
	PromptTokens     int       `json:"prompt_tokens"`
	CompletionTokens int       `json:"completion_tokens"`
	CostUSD          float64   `json:"cost_usd"`
	ErrorCode        string    `json:"error_code"`
}

// recentRequests keeps the last recentMax finished requests, oldest first.
type recentRequests struct {
	mu   sync.Mutex
	list []requestRecord
}

func (r *recentRequests) add(rec requestRecord) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.list = append(r.list, rec)
	if len(r.list) > recentMax {
		r.list = r.list[len(r.list)-recentMax:]
	}
}

func (r *recentRequests) newestFirst() []requestRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]requestRecord, len(r.list))
	for i, rec := range r.list {
		out[len(out)-1-i] = rec
	}
	return out
}

// handleRequests serves the request counts of each configured model and the
// answers of each configured provider since start, read from the metric
// counters, and the last finished requests.
func (g *Gateway) handleRequests(w http.ResponseWriter, _ *http.Request) {
	type counts struct {
		Model     string `json:"model"`
		Requests  int    `json:"requests"`
		Successes int    `json:"successes"`
		Retries   int    `json:"retries"`
		Failovers int    `json:"failovers"`
	}
	models := make([]*counts, 0, len(g.cfg.Models))
	byName := map[string]*counts{}
	for _, mc := range g.cfg.Models {
		c := &counts{Model: mc.Name}
		models = append(models, c)
		byName[mc.Name] = c
	}
	g.m.requests.Each(func(v float64, labels ...string) {
		if c := byName[labels[0]]; c != nil {
			c.Requests += int(v)
			if labels[1] == outSuccess {
				c.Successes += int(v)
			}
		}
	})
	g.m.retries.Each(func(v float64, labels ...string) {
		if c := byName[labels[0]]; c != nil {
			c.Retries += int(v)
		}
	})
	g.m.failovers.Each(func(v float64, labels ...string) {
		if c := byName[labels[0]]; c != nil {
			c.Failovers += int(v)
		}
	})

	type answers struct {
		Provider string `json:"provider"`
		Count    int    `json:"count"`
	}
	answered := make([]*answers, 0, len(g.cfg.Providers))
	byProvider := map[string]*answers{}
	for _, pc := range g.cfg.Providers {
		a := &answers{Provider: pc.Name}
		answered = append(answered, a)
		byProvider[pc.Name] = a
	}
	g.m.attempts.Each(func(v float64, labels ...string) {
		if a := byProvider[labels[0]]; a != nil && labels[1] == "success" {
			a.Count += int(v)
		}
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"models": models, "answers": answered, "requests": g.recent.newestFirst(),
	})
}
