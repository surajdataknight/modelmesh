package gateway

import (
	"context"
	"errors"
	"io"
	"mime"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/surajdataknight/modelmesh/internal/api"
	"github.com/surajdataknight/modelmesh/internal/resilience"
	"github.com/surajdataknight/modelmesh/internal/sse"
)

var doneEvent = []byte("data: [DONE]\n\n")

// readerPool recycles SSE readers (and their read buffers) across streams;
// profiling showed the per-stream buffer was the largest single allocation
// in the gateway path.
var readerPool = sync.Pool{New: func() any { return sse.NewReader(nil, 0) }}

// drainTimeout bounds how long the gateway waits for the end of an upstream
// response (after [DONE], or after an error status) to reuse the connection.
const drainTimeout = 100 * time.Millisecond

// stream handles a 2xx streaming response.
//
// Before the first event arrives nothing has been sent to the client, so
// any failure is returned to route() and may be retried elsewhere. The
// first valid event is the commit point: headers and that event are
// written and flushed, and from then on failures are reported in-band as an
// SSE error event followed by closing the stream — never retried, because
// the client already holds part of an answer.
//
// One goroutine (the handler's) owns both the upstream body and the
// ResponseWriter. Reads and writes alternate synchronously, so a slow client
// slows reading from the provider through TCP flow control, and memory per
// stream stays bounded by one event.
func (g *Gateway) stream(a *attemptState) (bool, *failure) {
	st, t, p, w, pd, wd := a.st, a.t, a.t.p, a.w, a.pd, a.wd
	if mt, _, _ := mime.ParseMediaType(a.resp.Header.Get("Content-Type")); mt != "text/event-stream" {
		return g.attemptFailed(a, newFailure(kindMalformed, "upstream did not return an event stream"))
	}

	rd := readerPool.Get().(*sse.Reader)
	rd.Reset(a.resp.Body, g.cfg.Limits.MaxEventBytes)
	defer func() {
		rd.Reset(nil, 0) // drop the reference to the body before pooling
		readerPool.Put(rd)
	}()
	first, err := rd.Next()
	if err != nil {
		return g.attemptFailed(a, g.preCommitStreamFailure(a, err))
	}
	info := api.InspectChunk(first)
	switch {
	case string(first) == "[DONE]" || !info.Valid:
		return g.attemptFailed(a, newFailure(kindMalformed, "upstream sent an invalid first stream event"))
	case info.ErrorBody:
		return g.attemptFailed(a, newFailure(kindErrorEvent, "upstream reported an error before streaming"))
	}

	// ---- commit point ----
	// The provider has started a valid response: count it as healthy now,
	// not when the stream ends. Recording successes only at stream end while
	// failures are recorded instantly makes a consecutive-failure breaker
	// trip on a modestly flaky provider (found by the faults benchmark).
	// How the stream ends is recorded on its own, by StreamEnded below.
	a.tk = t.br.StreamStarted(a.tk)
	// The idle window covers only waits on the provider: time spent writing to
	// a slow client must not count against it.
	wd.commit()
	now := g.now()
	g.m.upstreamTTFT.With(p.Name).Observe(now.Sub(pd.sent).Seconds())
	t.s.answered(pd, now, now.Sub(pd.sent).Seconds())
	st.committed, st.provider, st.upstreamModel, st.price = true, p, t.model, t.price
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("X-Accel-Buffering", "no")
	g.setRoutingHeaders(h, st)
	w.WriteHeader(http.StatusOK)
	g.m.streams.Add(1)
	defer g.m.streams.Add(-1)

	cw := &clientWriter{w: w, rc: a.rc, window: g.cfg.Timeouts.ClientWrite.D()}
	result, outcome := resilience.Success, outSuccess
	ev, evInfo := first, info
	for {
		g.account(st, evInfo)
		if !(evInfo.UsageOnly && !st.req.IncludeUsage) {
			if g.cfg.HideUpstream {
				ev = api.SetModel(ev, st.req.Model)
			}
			if err := cw.event(ev); err != nil {
				result, outcome = resilience.Ignore, writeOutcome(err)
				break
			}
		}
		if st.ttfb == 0 || !rd.EventBuffered() {
			// Coalesce flushes: when another complete upstream event is
			// already buffered, write it first and flush once.
			if err := cw.flush(); err != nil {
				result, outcome = resilience.Ignore, writeOutcome(err)
				break
			}
			if st.ttfb == 0 {
				st.ttfb = g.now().Sub(st.start)
			}
		}

		wd.kick()
		ev, err = rd.Next()
		wd.stop()
		if err != nil {
			result, outcome = g.postCommitFailure(a, cw, err)
			break
		}
		if string(ev) == "[DONE]" {
			// The provider finished its answer, whether or not this write works.
			if err := cw.raw(doneEvent); err != nil {
				outcome = writeOutcome(err)
			}
			// Read the (tiny) rest of the body, normally just the chunked
			// terminator, so the upstream connection returns to the pool
			// instead of being closed. Bounded in size and time: an upstream
			// that keeps the response open after [DONE] loses its connection.
			drain(a.resp.Body, a.cancel)
			break
		}
		evInfo = api.InspectChunk(ev)
		if !evInfo.Valid {
			cw.errorEvent(api.TypeUpstream, "upstream_malformed_response", "upstream sent an invalid stream event")
			result, outcome = resilience.Failure, outInterrupted
			st.errCode = "upstream_malformed_response"
			break
		}
		if evInfo.ErrorBody {
			// Forward the provider's own error event, then end the stream.
			if g.cfg.HideUpstream {
				cw.errorEvent(api.TypeUpstream, "upstream_error_event", "upstream reported an error during the stream")
			} else {
				_ = cw.event(ev)
				_ = cw.flush()
			}
			result, outcome = resilience.Failure, outInterrupted
			st.errCode = "upstream_error_event"
			break
		}
	}

	resultLabel := "success"
	if outcome != outSuccess {
		resultLabel = "stream_" + outcome
	}
	g.m.attempts.With(p.Name, resultLabel).Inc()
	t.br.StreamEnded(a.tk, result)
	st.status, st.outcome = http.StatusOK, outcome
	return true, nil
}

// drain reads the small rest of an upstream response so that its connection
// can be reused, giving up (and dropping the connection) after drainTimeout.
func drain(body io.Reader, cancel context.CancelCauseFunc) {
	stop := time.AfterFunc(drainTimeout, func() { cancel(nil) })
	defer stop.Stop()
	_, _ = io.CopyN(io.Discard, body, 4<<10)
}

func (g *Gateway) account(st *reqState, info api.ChunkInfo) {
	st.answerBytes += info.TextBytes
	if info.Usage != nil {
		st.usage = info.Usage
	}
}

// preCommitStreamFailure classifies a failure to read the first event.
func (g *Gateway) preCommitStreamFailure(a *attemptState, err error) *failure {
	if f := g.contextFailure(a.ctx, a.actx); f != nil {
		return f
	}
	if errors.Is(err, sse.ErrEventTooLarge) {
		return newFailure(kindMalformed, "upstream stream event exceeds max_event_bytes")
	}
	return newFailure(kindInterrupted, "upstream closed the stream before sending any event")
}

// postCommitFailure reports a mid-stream failure in-band and classifies it.
func (g *Gateway) postCommitFailure(a *attemptState, cw *clientWriter, err error) (resilience.Result, string) {
	st := a.st
	if f := g.contextFailure(a.ctx, a.actx); f != nil {
		switch f.outcome {
		case outClientClosed:
			return resilience.Ignore, outClientClosed
		case outShutdown, outTimeout:
			if f.result == "request_timeout" || f.outcome == outShutdown {
				cw.errorEvent(f.errType, f.code, f.msg)
				st.errCode = f.code
				return resilience.Ignore, f.outcome
			}
			cw.errorEvent(f.errType, f.code, f.msg) // idle timeout: provider stalled
			st.errCode = f.code
			return resilience.Failure, outInterrupted
		}
	}
	code, msg := "upstream_interrupted", "upstream stream ended unexpectedly"
	switch {
	case errors.Is(err, sse.ErrEventTooLarge):
		code, msg = "upstream_malformed_response", "upstream stream event exceeds max_event_bytes"
	case errors.Is(err, io.EOF):
		msg = "upstream closed the stream without [DONE]"
	}
	cw.errorEvent(api.TypeUpstream, code, msg)
	st.errCode = code
	return resilience.Failure, outInterrupted
}

// clientWriter writes SSE to the client with a rolling per-write deadline
// so a client that stops reading cannot pin a goroutine and an upstream
// connection forever. The deadline is re-armed lazily to avoid resetting a
// timer on every event.
type clientWriter struct {
	w       http.ResponseWriter
	rc      *http.ResponseController
	window  time.Duration
	lastArm time.Time
}

func (c *clientWriter) arm() {
	now := time.Now()
	if now.Sub(c.lastArm) > c.window/4 {
		_ = c.rc.SetWriteDeadline(now.Add(c.window))
		c.lastArm = now
	}
}

func (c *clientWriter) event(payload []byte) error {
	c.arm()
	return sse.WriteEvent(c.w, payload)
}

func (c *clientWriter) raw(b []byte) error {
	c.arm()
	if _, err := c.w.Write(b); err != nil {
		return err
	}
	return c.rc.Flush()
}

func (c *clientWriter) flush() error {
	c.arm()
	return c.rc.Flush()
}

// errorEvent sends the in-band error used after the commit point. The
// stream then ends without [DONE], which OpenAI SDKs treat as incomplete.
func (c *clientWriter) errorEvent(typ, code, msg string) {
	b, _ := marshalError(typ, code, msg)
	_ = c.event(b)
	_ = c.flush()
}

// watchdog enforces the first-token and idle timeouts for one streaming
// attempt: a timer runs for the first-token window, and after that for the
// idle window while the gateway waits for the next event. When it fires, it
// cancels the attempt with the timeout that ran out as the cause.
type watchdog struct {
	timer   *time.Timer
	idle    time.Duration
	started atomic.Bool // an event came; the idle window applies
}

func startWatchdog(first, idle time.Duration, cancel context.CancelCauseFunc) *watchdog {
	w := &watchdog{idle: idle}
	w.timer = time.AfterFunc(first, func() {
		if w.started.Load() {
			cancel(errIdleTimeout)
		} else {
			cancel(errFirstTokenTimeout)
		}
	})
	return w
}

// commit ends the first-token window: the first event has arrived.
func (w *watchdog) commit() {
	w.started.Store(true)
	w.timer.Stop()
}

// kick starts an idle window, just before a wait for the next event.
func (w *watchdog) kick() { w.timer.Reset(w.idle) }

func (w *watchdog) stop() { w.timer.Stop() }
