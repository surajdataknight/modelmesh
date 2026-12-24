package gateway

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/surajdataknight/modelmesh/internal/config"
	"github.com/surajdataknight/modelmesh/internal/mock"
	"github.com/surajdataknight/modelmesh/internal/sse"
)

// writeTestCert writes a throwaway certificate for 127.0.0.1.
func writeTestCert(t *testing.T) config.TLS {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "localhost"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	kb, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	out := config.TLS{CertFile: filepath.Join(dir, "cert.pem"), KeyFile: filepath.Join(dir, "key.pem")}
	for path, block := range map[string]*pem.Block{
		out.CertFile: {Type: "CERTIFICATE", Bytes: der},
		out.KeyFile:  {Type: "EC PRIVATE KEY", Bytes: kb},
	} {
		if err := os.WriteFile(path, pem.EncodeToMemory(block), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

// A TLS client that offers HTTP/2 must not have its answer cut off when the
// provider takes longer than client_write.
func TestTLSAnswersOutliveClientWrite(t *testing.T) {
	late := func(p *mock.Profile) { p.TTFT = config.Duration(800 * time.Millisecond) }
	gappy := func(p *mock.Profile) { p.TokensPerSecond = 2; p.OutputTokens = 3 }
	for _, c := range []struct {
		name   string
		stream bool
		set    func(*mock.Profile)
	}{
		{"late plain answer", false, late},
		{"late first token", true, late},
		{"gaps between tokens", true, gappy},
	} {
		t.Run(c.name, func(t *testing.T) {
			certs := writeTestCert(t)
			h := newHarness(t, []mockSpec{{"a", c.set}}, func(cfg *config.Config) {
				cfg.TLS = certs
				cfg.Timeouts.FirstToken = config.Duration(5 * time.Second)
				cfg.Timeouts.Idle = config.Duration(5 * time.Second)
			})
			srv, url, done := startServer(t, h)
			defer func() { _ = srv.Shutdown(context.Background()); <-done }()
			tr := &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, ForceAttemptHTTP2: true}
			defer tr.CloseIdleConnections()
			req, err := http.NewRequest(http.MethodPost, strings.Replace(url, "http://", "https://", 1)+"/v1/chat/completions",
				strings.NewReader(chatBody("a-only", c.stream, "")))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer "+testKey)
			resp, err := (&http.Client{Transport: tr, Timeout: 8 * time.Second}).Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil || resp.StatusCode != http.StatusOK {
				t.Fatalf("%s status %d, err %v", resp.Proto, resp.StatusCode, err)
			}
			if c.stream && !strings.Contains(string(body), "[DONE]") {
				t.Fatalf("stream ended without [DONE]: %s", body)
			}
		})
	}
}

// A client that promises a body and never sends it must not hold its
// connection, whichever handler answers without reading the body.
func TestUnreadBodyDoesNotHoldConnection(t *testing.T) {
	h := newHarness(t, []mockSpec{healthy("a")}, func(c *config.Config) {
		c.Timeouts.BodyRead = config.Duration(200 * time.Millisecond)
		c.Limits.PerKeyRPS, c.Limits.PerKeyBurst = 0.001, 1
	})
	srv, url, done := startServer(t, h)
	defer func() { _ = srv.Shutdown(context.Background()); <-done }()
	addr := strings.TrimPrefix(url, "http://")

	first, err := http.NewRequest(http.MethodPost, url+"/v1/chat/completions", strings.NewReader(chatBody("m", false, "")))
	if err != nil {
		t.Fatal(err)
	}
	first.Header.Set("Authorization", "Bearer "+testKey)
	resp, err := h.client.Do(first) // uses up the key's one token
	if err != nil {
		t.Fatal(err)
	}
	discard(resp)

	auth := "Authorization: Bearer " + testKey + "\r\n"
	for _, c := range []struct{ name, line, header string }{
		{"missing key", "POST /v1/chat/completions", ""},
		{"wrong key", "POST /v1/chat/completions", "Authorization: Bearer nope\r\n"},
		{"unknown path", "POST /nope", ""},
		{"rate limited", "POST /v1/chat/completions", auth},
		{"model list", "GET /v1/models", auth},
	} {
		t.Run(c.name, func(t *testing.T) {
			conn, err := net.Dial("tcp", addr)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			fmt.Fprintf(conn, "%s HTTP/1.1\r\nHost: x\r\n%sContent-Length: 1000\r\n\r\n", c.line, c.header)
			_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
			if _, err := io.ReadAll(conn); err != nil {
				t.Fatalf("the server still holds the connection: %v", err)
			}
		})
	}
}

// body_read must not end a request whose body has been read, also when the
// wait for an admission slot outlasts it.
func TestAnswersOutliveBodyRead(t *testing.T) {
	h := newHarness(t, []mockSpec{{"a", func(p *mock.Profile) { p.TokensPerSecond = 10; p.OutputTokens = 6 }}},
		func(c *config.Config) {
			c.Timeouts.BodyRead = config.Duration(150 * time.Millisecond)
			c.Limits.MaxConcurrentRequests = 1
			c.Limits.AdmissionWait = config.Duration(3 * time.Second)
		})
	srv, url, done := startServer(t, h)
	defer func() { _ = srv.Shutdown(context.Background()); <-done }()
	h.ts.URL = url
	first := h.post(context.Background(), chatBody("a-only", true, ""))
	second := make(chan int, 1)
	go func() {
		resp, err := h.postErr(context.Background(), chatBody("a-only", false, ""))
		if err != nil {
			second <- 0
			return
		}
		second <- discard(resp)
	}()
	if r := readStream(first); !r.done {
		t.Fatalf("stream cut short: %+v", r)
	}
	if status := <-second; status != http.StatusOK {
		t.Fatalf("queued request: status %d", status)
	}
}

func TestBrokenRequestBodyGets400(t *testing.T) {
	h := newHarness(t, []mockSpec{healthy("a")}, nil)
	conn, err := net.Dial("tcp", h.ts.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	fmt.Fprintf(conn, "POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer %s\r\n"+
		"Transfer-Encoding: chunked\r\n\r\nzz\r\n", testKey)
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	if e := decodeError(t, resp); resp.StatusCode != http.StatusBadRequest || e.Code != "invalid_request" {
		t.Fatalf("status=%d err=%+v", resp.StatusCode, e)
	}
}

// A heartbeat that arrives with an event must not hold the event back until
// the next one.
func TestHeartbeatDoesNotDelayEvent(t *testing.T) {
	for name, tail := range map[string]string{"comment": ": keep-alive\n\n", "named event": "event: ping\n\n"} {
		t.Run(name, func(t *testing.T) {
			chunk := func(s string) string { return `data: {"choices":[{"delta":{"content":"` + s + `"}}]}` + "\n\n" }
			release := make(chan struct{})
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				rc := http.NewResponseController(w)
				_, _ = io.WriteString(w, chunk("one"))
				_ = rc.Flush()
				time.Sleep(50 * time.Millisecond)
				_, _ = io.WriteString(w, chunk("two")+tail) // one write
				_ = rc.Flush()
				<-release
				_, _ = io.WriteString(w, "data: [DONE]\n\n")
			}))
			defer up.Close()
			h := newHarness(t, []mockSpec{healthy("a")}, func(c *config.Config) {
				c.Providers[0].BaseURL = up.URL + "/v1"
				c.Timeouts.Idle = config.Duration(2 * time.Second)
			})
			resp := h.post(context.Background(), chatBody("a-only", true, ""))
			defer resp.Body.Close()
			got := make(chan struct{})
			go func() {
				rd := sse.NewReader(resp.Body, 1<<20)
				for {
					ev, err := rd.Next()
					if err != nil {
						return
					}
					if strings.Contains(string(ev), "two") {
						close(got)
						return
					}
				}
			}()
			select {
			case <-got:
			case <-time.After(time.Second):
				t.Error("the second event was held back")
			}
			close(release)
		})
	}
}

// Time spent writing to a slow client is not the provider being idle.
func TestSlowReaderIsNotAnIdleProvider(t *testing.T) {
	h := newHarness(t, []mockSpec{{"a", func(p *mock.Profile) { p.OutputTokens = 80_000 }}}, func(c *config.Config) {
		c.Timeouts.Idle = config.Duration(500 * time.Millisecond)
		c.Timeouts.ClientWrite = config.Duration(5 * time.Second)
		c.Timeouts.Request = config.Duration(time.Minute)
		c.Breaker.FailureThreshold = 1
	})
	resp := h.post(context.Background(), chatBody("a-only", true, ""))
	time.Sleep(1500 * time.Millisecond) // socket buffers fill and a write blocks
	r := readStream(resp)
	if !r.done || r.errEv != nil {
		t.Fatalf("done=%v errEv=%+v err=%v", r.done, r.errEv, r.err)
	}
	if s := h.breaker("a", "mock-small"); s != "closed" {
		t.Fatalf("breaker = %s", s)
	}
}

func TestConnectionReusedAfterErrorStatus(t *testing.T) {
	for name, set := range map[string]func(*mock.Profile){
		"429": func(p *mock.Profile) { p.RateLimitRate, p.RetryAfter = 1, config.Duration(time.Millisecond) },
		"503": func(p *mock.Profile) { p.ErrorRate = 1 },
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, []mockSpec{{"a", set}}, func(c *config.Config) {
				c.Retry.MaxAttempts = 1
				c.Retry.DefaultCooldown = config.Duration(time.Millisecond)
				c.Breaker.FailureThreshold = 1000
			})
			for range 10 {
				discard(h.post(context.Background(), chatBody("a-only", false, "")))
				time.Sleep(10 * time.Millisecond) // let the cooldown end
			}
			if n, c := h.mockRequests("a"), h.conns["a"].Load(); n != 10 || c != 1 {
				t.Fatalf("%d requests used %d connections, want 10 over 1", n, c)
			}
		})
	}
}
