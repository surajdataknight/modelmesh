package gateway

import (
	"context"
	"io"
	"mime"
	"net/http"

	"github.com/surajdataknight/modelmesh/internal/api"
	"github.com/surajdataknight/modelmesh/internal/resilience"
	"github.com/surajdataknight/modelmesh/internal/sse"
)

// attemptState is one attempt: the request sent to one target and the
// answer that came back. open asks the target and touches nothing of the
// client's; send gives the answer to the client; close frees the rest.
type attemptState struct {
	racer
	st       *reqState
	i        int // the target's place in the request's list
	moves    int // how many targets had been passed over when this one was asked
	t        target
	tk       resilience.Ticket       // this attempt's breaker ticket
	ctx      context.Context         // the client's request
	actx     context.Context         // this attempt; its own timeouts end it too
	cancel   context.CancelCauseFunc // ends actx
	stop     context.CancelFunc      // frees the attempt timeout, plain requests only
	wd       *watchdog               // first-token and idle timeouts, streams only
	pd       *pending                // this attempt in the target's speed reading
	timedOut bool                    // no answer came in time
	resp     *http.Response
	rd       *sse.Reader   // reads the rest of a stream
	data     []byte        // a stream's first event, or the whole plain answer
	info     api.ChunkInfo // what data holds
}

// attempt performs one upstream call and gives the answer to the client. It
// returns nil once something has been sent to the client, however that ended;
// otherwise it returns the failure, which the caller may retry.
func (g *Gateway) attempt(w http.ResponseWriter, rc *http.ResponseController, a *attemptState) *failure {
	a.actx, a.cancel = context.WithCancelCause(a.ctx)
	defer g.close(a)
	if f := g.open(a); f != nil {
		return f
	}
	g.send(w, rc, a)
	return nil
}

// send gives an opened attempt's answer to the client.
func (g *Gateway) send(w http.ResponseWriter, rc *http.ResponseController, a *attemptState) {
	if a.st.req.Stream {
		g.sendStream(w, rc, a)
	} else {
		g.sendPlain(w, rc, a)
	}
}

// open sends the request to the target and reads the answer up to where it
// can be given to the client: the first event of a stream (in a race, the
// first text), or a whole plain answer. Nothing is sent to the client, so any failure may be retried
// elsewhere; it is recorded here, in metrics and on the breaker.
func (g *Gateway) open(a *attemptState) *failure {
	stream, t := a.st.req.Stream, a.t
	body, err := a.st.req.UpstreamBody(t.model, t.params)
	if err != nil {
		t.br.Done(a.tk, resilience.Ignore)
		return newFailure(kindInternal, "failed to encode upstream request")
	}
	if stream {
		a.wd = startWatchdog(t.firstToken, t.idle, a.cancel)
	} else {
		a.actx, a.stop = context.WithTimeoutCause(a.actx, t.attempt, errAttemptTimeout)
	}
	a.pd = t.s.begin(kindOf(stream), g.now())
	f := g.ask(a, body)
	if f != nil {
		g.m.attempts.With(t.p.Name, f.result).Inc()
		t.br.Done(a.tk, f.breaker)
		a.timedOut = f.result == kindFirstToken.result || f.result == kindAttemptTimeout.result
	}
	return f
}

// close ends the attempt and frees what it holds, the provider's slot last.
func (g *Gateway) close(a *attemptState) {
	if a.rd != nil {
		a.rd.Reset(nil, 0) // drop the reference to the body before pooling
		readerPool.Put(a.rd)
	}
	// Cancel before closing: closing a body that is still streaming must
	// abort it, not try to drain it.
	a.cancel(nil)
	if a.resp != nil {
		a.resp.Body.Close()
	}
	if a.pd != nil {
		a.t.s.end(a.pd, g.now(), a.timedOut, a.st.route.answer.get())
	}
	if a.wd != nil {
		a.wd.stop()
	}
	if a.stop != nil {
		a.stop()
	}
	if a.end != nil {
		a.detach()
		a.end(nil)
	}
	if a.unlink != nil {
		a.unlink()
	}
	a.t.p.Sem.Release()
}

// ask sends the request and reads the start of the answer.
func (g *Gateway) ask(a *attemptState, body []byte) *failure {
	p := a.t.p
	resp, err := p.Do(a.actx, body, a.st.req.Stream, a.st.id)
	if err != nil {
		f := g.contextFailure(a.ctx, a.actx)
		if f == nil {
			f = newFailure(kindConnError, "could not reach upstream provider")
			g.log.Debug("upstream transport error", "request_id", a.st.id, "provider", p.Name, "err", err)
		}
		return f
	}
	a.resp = resp
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		f := g.statusFailure(a)
		drain(resp.Body, a.cancel) // so a 429 or 5xx does not cost a new connection
		return f
	}
	if a.st.req.Stream {
		return g.readFirstEvent(a)
	}
	return g.readPlain(a)
}

// readPlain reads a whole non-streaming answer and validates it, so a broken
// one can still be retried.
func (g *Gateway) readPlain(a *attemptState) *failure {
	limit := g.cfg.Limits.MaxResponseBytes
	data, err := io.ReadAll(io.LimitReader(a.resp.Body, limit+1))
	if err != nil {
		f := g.contextFailure(a.ctx, a.actx)
		if f == nil {
			f = newFailure(kindInterrupted, "upstream response was cut off")
		}
		return f
	}
	if int64(len(data)) > limit {
		return newFailure(kindTooLarge, "upstream response exceeds max_response_bytes")
	}
	// A success status is not enough: the body gets the same check as a
	// stream's first event.
	info := api.InspectChunk(data)
	switch {
	case !info.Valid:
		return newFailure(kindMalformed, "upstream response is not a valid, non-empty JSON object")
	case info.ErrorBody:
		return newFailure(kindErrorBody, "upstream returned an error with a success status")
	}
	a.data, a.info = data, info

	tokens := api.EstimateTokens(info.TextBytes)
	if info.Usage != nil && info.Usage.CompletionTokens > 0 {
		tokens = info.Usage.CompletionTokens
	}
	g.answered(a, max(tokens, 1))
	return nil
}

// readFirstEvent reads a stream up to its first valid event.
func (g *Gateway) readFirstEvent(a *attemptState) *failure {
	if mt, _, _ := mime.ParseMediaType(a.resp.Header.Get("Content-Type")); mt != "text/event-stream" {
		return newFailure(kindMalformed, "upstream did not return an event stream")
	}
	a.rd = readerPool.Get().(*sse.Reader)
	a.rd.Reset(a.resp.Body, g.cfg.Limits.MaxEventBytes)
	first, err := a.rd.Next()
	if err != nil {
		return g.preCommitStreamFailure(a, err)
	}
	info := api.InspectChunk(first)
	switch {
	case string(first) == "[DONE]" || !info.Valid:
		return newFailure(kindMalformed, "upstream sent an invalid first stream event")
	case info.ErrorBody:
		return newFailure(kindErrorEvent, "upstream reported an error before streaming")
	}
	a.data, a.info = first, info
	a.wd.commit()
	g.answered(a, 1)
	a.began.Store(true)
	if a.race.Load() == raceOn {
		return g.hold(a)
	}
	return nil
}

// answered records how long the target took to answer: until now, divided by
// the answer's length in tokens for a plain answer.
func (g *Gateway) answered(a *attemptState, tokens int) {
	now := g.now()
	took := now.Sub(a.pd.sent).Seconds()
	g.m.upstreamTTFT.With(a.t.p.Name).Observe(took)
	a.t.s.answered(a.pd, now, took/float64(tokens))
}
