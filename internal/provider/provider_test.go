package provider

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/surajdataknight/modelmesh/internal/config"
)

// silentProxy forwards TCP connections to addr. After silence, the
// connections already open stay open but carry nothing, as when a firewall
// forgets them; new ones work.
type silentProxy struct {
	net.Listener
	addr string

	mu     sync.Mutex
	silent chan struct{} // closed to silence the connections that hold it
	conns  []net.Conn
}

func newSilentProxy(t *testing.T, addr string) *silentProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &silentProxy{Listener: ln, addr: addr, silent: make(chan struct{})}
	go p.serve()
	t.Cleanup(func() {
		_ = ln.Close()
		p.mu.Lock()
		defer p.mu.Unlock()
		for _, c := range p.conns {
			_ = c.Close()
		}
	})
	return p
}

func (p *silentProxy) serve() {
	for {
		in, err := p.Accept()
		if err != nil {
			return
		}
		out, err := net.Dial("tcp", p.addr)
		if err != nil {
			_ = in.Close()
			continue
		}
		p.mu.Lock()
		p.conns = append(p.conns, in, out)
		silent := p.silent
		p.mu.Unlock()
		go forward(out, in, silent)
		go forward(in, out, silent)
	}
}

func forward(dst, src net.Conn, silent <-chan struct{}) {
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		select {
		case <-silent:
			_, _ = io.Copy(io.Discard, src) // swallow the bytes, never close
			return
		default:
		}
		if _, werr := dst.Write(buf[:n]); err != nil || werr != nil {
			_ = dst.Close()
			return
		}
	}
}

func (p *silentProxy) silence() {
	p.mu.Lock()
	defer p.mu.Unlock()
	close(p.silent)
	p.silent = make(chan struct{})
}

// A connection to an HTTPS provider that dies without a word may fail the
// requests that are on it, but not the ones that come after them.
func TestSilentConnectionDoesNotBlockProvider(t *testing.T) {
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = io.WriteString(w, "{}")
	}))
	ts.EnableHTTP2 = true // as hosted providers do
	ts.StartTLS()
	defer ts.Close()
	proxy := newSilentProxy(t, ts.Listener.Addr().String())

	p := New(config.Provider{Name: "a", BaseURL: "https://" + proxy.Addr().String() + "/v1", MaxConcurrent: 4})
	defer p.CloseIdleConnections()
	roots := x509.NewCertPool()
	roots.AddCert(ts.Certificate())
	p.transport.TLSClientConfig = &tls.Config{RootCAs: roots}

	send := func(timeout time.Duration) error {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		resp, err := p.Do(ctx, []byte("{}"), false, "")
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		_, err = io.Copy(io.Discard, resp.Body)
		return err
	}
	if err := send(5 * time.Second); err != nil {
		t.Fatalf("before the fault: %v", err)
	}
	proxy.silence()
	if err := send(300 * time.Millisecond); err == nil {
		t.Fatal("the request on the silent connection was answered: the test did not silence it")
	}
	for i := range 3 {
		if err := send(5 * time.Second); err != nil {
			t.Fatalf("request %d after the silent connection failed: %v", i+1, err)
		}
	}
}
