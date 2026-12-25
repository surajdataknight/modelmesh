package gateway

import (
	"context"
	"log/slog"
	"math"
	"time"

	"github.com/surajdataknight/modelmesh/internal/api"
)

// finish emits the access log line and request metrics, and keeps the
// request for the status page.
func (g *Gateway) finish(st *reqState) {
	elapsed := g.now().Sub(st.start)
	model := "unknown"
	if st.route != nil {
		model = st.route.name
	}
	if st.outcome == "" {
		st.outcome = outUpstreamError
	}
	stream := "false"
	if st.req != nil && st.req.Stream {
		stream = "true"
	}
	g.m.requests.With(model, st.outcome).Inc()
	g.m.duration.With(model, stream).Observe(elapsed.Seconds())
	if st.committed {
		g.m.ttft.With(model).Observe(st.ttfb.Seconds())
	}

	var prompt, completion int
	var cost float64
	source := "none"
	if st.provider != nil {
		if st.usage != nil {
			prompt, completion, source = st.usage.PromptTokens, st.usage.CompletionTokens, "reported"
		} else {
			prompt, completion, source = st.req.PromptTokens, api.EstimateTokens(st.answerBytes), "estimated"
		}
		pn := st.provider.Name
		g.m.tokens.With(model, pn, "prompt", source).Add(float64(prompt))
		g.m.tokens.With(model, pn, "completion", source).Add(float64(completion))
		cost = (float64(prompt)*st.price.Prompt + float64(completion)*st.price.Completion) / 1000
		if cost > 0 {
			g.m.cost.With(model, pn).Add(cost)
		}
		if st.outcome == outSuccess {
			st.route.answer.add(completion)
		}
	}

	rec := requestRecord{Time: st.start.Add(elapsed), ID: st.id, Model: model, Stream: stream == "true",
		Outcome: st.outcome, Status: st.status, Attempts: st.attempts, Retries: st.retries,
		Failovers: st.failovers, DurationMs: ms(elapsed), ErrorCode: st.errCode}
	if st.provider != nil {
		rec.Provider, rec.UpstreamModel, rec.TTFBMs = st.provider.Name, st.upstreamModel, ms(st.ttfb)
		rec.PromptTokens, rec.CompletionTokens, rec.CostUSD = prompt, completion, cost
	}
	g.recent.add(rec)

	if !g.log.Enabled(context.Background(), slog.LevelInfo) {
		return
	}
	attrs := []slog.Attr{
		slog.String("request_id", st.id),
		slog.String("model", model),
		slog.Bool("stream", stream == "true"),
		slog.String("outcome", st.outcome),
		slog.Int("status", st.status),
		slog.Int("attempts", st.attempts),
		slog.Float64("duration_ms", ms(elapsed)),
	}
	if st.key != nil {
		attrs = append(attrs, slog.String("key", st.key.name))
	}
	if st.route != nil && st.route.goal != "" {
		attrs = append(attrs, slog.String("goal", st.route.goal))
	}
	if st.provider != nil {
		attrs = append(attrs, slog.String("provider", st.provider.Name), slog.String("upstream_model", st.upstreamModel),
			slog.Float64("ttfb_ms", ms(st.ttfb)), slog.Int("prompt_tokens", prompt),
			slog.Int("completion_tokens", completion), slog.String("usage_source", source))
	}
	if st.retries > 0 || st.failovers > 0 {
		attrs = append(attrs, slog.Int("retries", st.retries), slog.Int("failovers", st.failovers))
	}
	if st.hedges > 0 {
		attrs = append(attrs, slog.Int("hedges", st.hedges))
	}
	if st.errCode != "" {
		attrs = append(attrs, slog.String("error_code", st.errCode))
	}
	g.log.LogAttrs(context.Background(), slog.LevelInfo, "request", attrs...)
}

func ms(d time.Duration) float64 { return math.Round(float64(d.Microseconds())) / 1000 }
