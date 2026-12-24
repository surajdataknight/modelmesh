package provider

import (
	"context"
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/surajdataknight/modelmesh/internal/config"
)

// Idle connections that died must be found within 30 seconds. The kernel does
// that, so the test reads back what it was told: a proxy cannot stand in for a
// dead host, because its own kernel answers the probes.
func TestKeepAliveFindsDeadConnections(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	p := New(config.Provider{Name: "a", BaseURL: "https://" + ln.Addr().String(), MaxConcurrent: 1})
	conn, err := p.transport.DialContext(context.Background(), "tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	raw, err := conn.(*net.TCPConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	get := func(level, opt int) (v int) {
		t.Helper()
		var optErr error
		if err := raw.Control(func(fd uintptr) { v, optErr = syscall.GetsockoptInt(int(fd), level, opt) }); err != nil {
			t.Fatal(err)
		}
		if optErr != nil {
			t.Fatal(optErr)
		}
		return v
	}
	if get(syscall.SOL_SOCKET, syscall.SO_KEEPALIVE) == 0 {
		t.Fatal("keep-alive is off")
	}
	idle := get(syscall.IPPROTO_TCP, syscall.TCP_KEEPIDLE)
	interval := get(syscall.IPPROTO_TCP, syscall.TCP_KEEPINTVL)
	count := get(syscall.IPPROTO_TCP, syscall.TCP_KEEPCNT)
	if found := time.Duration(idle+interval*count) * time.Second; found > 30*time.Second {
		t.Fatalf("a dead connection is found after %v (idle %ds, then %d probes %ds apart), want 30s at most", found, idle, count, interval)
	}
}
