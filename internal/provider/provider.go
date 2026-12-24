// Package provider holds one upstream OpenAI-compatible endpoint together
// with the state the gateway keeps about it: its HTTP transport and its
// concurrency limit. State kept per model (circuit breaker, rate-limit
// cooldown) lives in the gateway.
//
// There is a single concrete type rather than an interface: every MVP
// upstream speaks the OpenAI dialect. A second dialect adapter will
// introduce an interface when it exists, not before.
package provider

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/surajdataknight/modelmesh/internal/config"
	"github.com/surajdataknight/modelmesh/internal/resilience"
)

// Provider is one upstream endpoint. It is safe for concurrent use.
type Provider struct {
	Name string
	Sem  *resilience.Semaphore

	chatURL   string
	authz     string
	client    *http.Client
	transport *http.Transport
}

// New builds a provider with its own connection pool.
//
// Transport choices:
//   - one Transport per provider, so a slow or failing provider cannot
//     exhaust connections that other providers need;
//   - only HTTP/1.1 is spoken. Over HTTP/2 many requests share one connection,
//     and net/http keeps using it when it dies without a word, so a healthy
//     provider can stay out of reach until TCP gives up, after some 15 minutes;
//   - TCP keep-alive closes a dead idle connection within 30 seconds. After a
//     busy spell there can be hundreds, and requests would try them in turn;
//   - MaxIdleConnsPerHost equals the provider's concurrency limit (the
//     standard library default of 2 forces constant reconnects under load);
//   - compression disabled, because transparent gzip buffers SSE and adds
//     CPU for no benefit on token streams;
//   - redirects are never followed, so credentials cannot leak to another
//     host and a compromised upstream cannot steer requests elsewhere;
//   - response deadlines come from per-attempt contexts, not from
//     Transport.ResponseHeaderTimeout, so streaming and non-streaming
//     requests can use different budgets.
func New(cfg config.Provider) *Provider {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	tr := &http.Transport{
		Protocols: protocols,
		Proxy:     http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout: 5 * time.Second,
			KeepAliveConfig: net.KeepAliveConfig{
				Enable:   true,
				Idle:     15 * time.Second,
				Interval: 5 * time.Second,
				Count:    3,
			},
		}).DialContext,
		MaxIdleConnsPerHost:    cfg.MaxConcurrent,
		IdleConnTimeout:        90 * time.Second,
		TLSHandshakeTimeout:    5 * time.Second,
		ExpectContinueTimeout:  time.Second,
		DisableCompression:     true,
		MaxResponseHeaderBytes: 64 << 10,
	}
	p := &Provider{
		Name:      cfg.Name,
		Sem:       resilience.NewSemaphore(cfg.MaxConcurrent),
		chatURL:   strings.TrimRight(cfg.BaseURL, "/") + "/chat/completions",
		transport: tr,
		client:    &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}
	if cfg.APIKey != "" {
		p.authz = "Bearer " + cfg.APIKey
	}
	return p
}

// Do sends one chat completion request. The caller owns the response body.
func (p *Provider) Do(ctx context.Context, body []byte, stream bool, requestID string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.chatURL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	h := req.Header
	h.Set("Content-Type", "application/json")
	if stream {
		h.Set("Accept", "text/event-stream")
	} else {
		h.Set("Accept", "application/json")
	}
	if p.authz != "" {
		h.Set("Authorization", p.authz)
	}
	if requestID != "" {
		h.Set("X-Request-Id", requestID)
	}
	h.Set("User-Agent", "modelmesh")
	return p.client.Do(req)
}

// CloseIdleConnections releases pooled connections (used at shutdown).
func (p *Provider) CloseIdleConnections() { p.transport.CloseIdleConnections() }
