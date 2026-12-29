package server

import (
	"bufio"
	"errors"
	"net"
	"strings"
	"testing"
	"time"
)

func startLifetimeServer(t *testing.T, srv *Server) net.Addr {
	t.Helper()
	go func() { _ = srv.Listen("127.0.0.1:0") }()
	t.Cleanup(func() { _ = srv.Close() })

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if addr := srv.Addr(); addr != nil {
			return addr
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("server failed to bind")
	return nil
}

func dialLifetime(t *testing.T, addr net.Addr) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := net.Dial("tcp", addr.String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn, bufio.NewReader(conn)
}

func lifetimeReadLine(t *testing.T, conn net.Conn, r *bufio.Reader, timeout time.Duration) string {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	line, err := r.ReadString('\n')
	if err != nil {
		t.Fatalf("read line: %v", err)
	}
	return strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
}

func lifetimePing(t *testing.T, conn net.Conn, r *bufio.Reader) {
	t.Helper()
	if _, err := conn.Write([]byte("*1\r\n$4\r\nPING\r\n")); err != nil {
		t.Fatalf("write PING: %v", err)
	}
	if got := lifetimeReadLine(t, conn, r, 3*time.Second); got != "+PONG" {
		t.Fatalf("PING reply = %q, want +PONG", got)
	}
}

func TestMaxClientsRejectsExcessAndKeepsActive(t *testing.T) {
	srv := NewServer()
	srv.SetMaxClients(1)
	addr := startLifetimeServer(t, srv)

	active, activeReader := dialLifetime(t, addr)
	lifetimePing(t, active, activeReader)

	excess, excessReader := dialLifetime(t, addr)
	if got := lifetimeReadLine(t, excess, excessReader, 3*time.Second); got != "-ERR max number of clients reached" {
		t.Fatalf("excess reply = %q, want max clients error", got)
	}
	if err := excess.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	if _, err := excessReader.ReadString('\n'); err == nil {
		t.Fatal("excess connection stayed open after rejection")
	}

	lifetimePing(t, active, activeReader)

	_ = active.Close()
	deadline := time.Now().Add(3 * time.Second)
	admitted := false
	for time.Now().Before(deadline) && !admitted {
		conn, err := net.Dial("tcp", addr.String())
		if err != nil {
			continue
		}
		r := bufio.NewReader(conn)
		_, _ = conn.Write([]byte("*1\r\n$4\r\nPING\r\n"))
		_ = conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		line, rerr := r.ReadString('\n')
		_ = conn.Close()
		if rerr == nil && strings.TrimSpace(line) == "+PONG" {
			admitted = true
		}
	}
	if !admitted {
		t.Fatal("client slot was not released after the active client disconnected")
	}
}

func TestPartialFrameDeadlineClosesStalledClientButNotIdle(t *testing.T) {
	srv := NewServer()
	srv.SetPartialFrameTimeout(100 * time.Millisecond)
	addr := startLifetimeServer(t, srv)

	idle, idleReader := dialLifetime(t, addr)
	stalled, stalledReader := dialLifetime(t, addr)
	if _, err := stalled.Write([]byte("*2\r\n$4\r\nPI")); err != nil {
		t.Fatalf("write partial frame: %v", err)
	}

	if got := lifetimeReadLine(t, stalled, stalledReader, 3*time.Second); !strings.HasPrefix(got, "-ERR ") {
		t.Fatalf("stalled reply = %q, want an error reply", got)
	}
	if err := stalled.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	if _, err := stalledReader.ReadString('\n'); err == nil {
		t.Fatal("stalled connection stayed open after the partial-frame deadline")
	}

	time.Sleep(200 * time.Millisecond)
	lifetimePing(t, idle, idleReader)
}

func TestBlockingCommandOutlivesPartialFrameTimeout(t *testing.T) {
	srv := NewServer()
	srv.SetPartialFrameTimeout(50 * time.Millisecond)
	addr := startLifetimeServer(t, srv)

	blocker, blockerReader := dialLifetime(t, addr)
	if _, err := blocker.Write([]byte("*3\r\n$5\r\nBLPOP\r\n$4\r\nbkey\r\n$1\r\n5\r\n")); err != nil {
		t.Fatalf("write BLPOP: %v", err)
	}

	if err := blocker.SetReadDeadline(time.Now().Add(300 * time.Millisecond)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	if _, err := blockerReader.ReadString('\n'); err == nil {
		t.Fatalf("BLPOP replied before any push")
	} else {
		var netErr net.Error
		if !errors.As(err, &netErr) || !netErr.Timeout() {
			t.Fatalf("BLPOP connection ended while parked, read err = %v", err)
		}
	}

	pusher, pusherReader := dialLifetime(t, addr)
	if _, err := pusher.Write([]byte("*3\r\n$5\r\nLPUSH\r\n$4\r\nbkey\r\n$4\r\nelem\r\n")); err != nil {
		t.Fatalf("write LPUSH: %v", err)
	}
	if got := lifetimeReadLine(t, pusher, pusherReader, 3*time.Second); got != ":1" {
		t.Fatalf("LPUSH reply = %q, want :1", got)
	}

	if got := lifetimeReadLine(t, blocker, blockerReader, 3*time.Second); got != "*2" {
		t.Fatalf("BLPOP reply head = %q, want *2", got)
	}
	if got := lifetimeReadLine(t, blocker, blockerReader, 3*time.Second); got != "$4" {
		t.Fatalf("BLPOP key length = %q, want $4", got)
	}
	if got := lifetimeReadLine(t, blocker, blockerReader, 3*time.Second); got != "bkey" {
		t.Fatalf("BLPOP key = %q, want bkey", got)
	}
	if got := lifetimeReadLine(t, blocker, blockerReader, 3*time.Second); got != "$4" {
		t.Fatalf("BLPOP value length = %q, want $4", got)
	}
	if got := lifetimeReadLine(t, blocker, blockerReader, 3*time.Second); got != "elem" {
		t.Fatalf("BLPOP value = %q, want elem", got)
	}

	lifetimePing(t, blocker, blockerReader)
}

func TestCloseReleasesConnectedClients(t *testing.T) {
	srv := NewServer()
	addr := startLifetimeServer(t, srv)

	conn, reader := dialLifetime(t, addr)
	lifetimePing(t, conn, reader)

	if err := srv.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	if _, err := reader.ReadString('\n'); err == nil {
		t.Fatal("read after Close succeeded, want EOF")
	}
	if _, err := net.Dial("tcp", addr.String()); err == nil {
		t.Fatal("dial after Close succeeded")
	}
}

func waitForListWaiter(t *testing.T, srv *Server, key string, want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if srv.DB.ListWaiterCount(key) == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("list waiter count for %q = %d, want %d", key, srv.DB.ListWaiterCount(key), want)
}

func waitForAdmittedPing(t *testing.T, addr net.Addr) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.Dial("tcp", addr.String())
		if err != nil {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		r := bufio.NewReader(conn)
		_, _ = conn.Write([]byte("*1\r\n$4\r\nPING\r\n"))
		_ = conn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		line, rerr := r.ReadString('\n')
		_ = conn.Close()
		if rerr == nil && strings.TrimSpace(line) == "+PONG" {
			return
		}
	}
	t.Fatal("client slot was not released for a new client")
}

func TestBLPOPZeroDisconnectReleasesAdmissionSlot(t *testing.T) {
	srv := NewServer()
	srv.SetMaxClients(1)
	addr := startLifetimeServer(t, srv)

	blocker, _ := dialLifetime(t, addr)
	if _, err := blocker.Write([]byte("*3\r\n$5\r\nBLPOP\r\n$7\r\ngonekey\r\n$1\r\n0\r\n")); err != nil {
		t.Fatalf("write BLPOP: %v", err)
	}
	waitForListWaiter(t, srv, "gonekey", 1)

	_ = blocker.Close()
	waitForListWaiter(t, srv, "gonekey", 0)
	waitForAdmittedPing(t, addr)
}

func TestXREADBlockZeroDisconnectReleasesAdmissionSlot(t *testing.T) {
	srv := NewServer()
	srv.SetMaxClients(1)
	addr := startLifetimeServer(t, srv)

	blocker, _ := dialLifetime(t, addr)
	if _, err := blocker.Write([]byte("*6\r\n$5\r\nXREAD\r\n$5\r\nBLOCK\r\n$1\r\n0\r\n$7\r\nSTREAMS\r\n$4\r\nxkey\r\n$1\r\n0\r\n")); err != nil {
		t.Fatalf("write XREAD: %v", err)
	}
	time.Sleep(250 * time.Millisecond)

	_ = blocker.Close()
	waitForAdmittedPing(t, addr)
}

func TestPipelinedPingAfterBLPOPZeroWake(t *testing.T) {
	srv := NewServer()
	addr := startLifetimeServer(t, srv)

	blocker, blockerReader := dialLifetime(t, addr)
	pipelined := "*3\r\n$5\r\nBLPOP\r\n$4\r\npkey\r\n$1\r\n0\r\n" + "*1\r\n$4\r\nPING\r\n"
	if _, err := blocker.Write([]byte(pipelined)); err != nil {
		t.Fatalf("write pipelined BLPOP+PING: %v", err)
	}
	waitForListWaiter(t, srv, "pkey", 1)

	if err := blocker.SetReadDeadline(time.Now().Add(200 * time.Millisecond)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	if _, err := blockerReader.ReadString('\n'); err == nil {
		t.Fatal("BLPOP replied before any push")
	} else {
		var netErr net.Error
		if !errors.As(err, &netErr) || !netErr.Timeout() {
			t.Fatalf("BLPOP connection ended while parked, read err = %v", err)
		}
	}

	pusher, pusherReader := dialLifetime(t, addr)
	if _, err := pusher.Write([]byte("*3\r\n$5\r\nLPUSH\r\n$4\r\npkey\r\n$4\r\nelem\r\n")); err != nil {
		t.Fatalf("write LPUSH: %v", err)
	}
	if got := lifetimeReadLine(t, pusher, pusherReader, 3*time.Second); got != ":1" {
		t.Fatalf("LPUSH reply = %q, want :1", got)
	}

	if got := lifetimeReadLine(t, blocker, blockerReader, 3*time.Second); got != "*2" {
		t.Fatalf("BLPOP reply head = %q, want *2", got)
	}
	if got := lifetimeReadLine(t, blocker, blockerReader, 3*time.Second); got != "$4" {
		t.Fatalf("BLPOP key length = %q, want $4", got)
	}
	if got := lifetimeReadLine(t, blocker, blockerReader, 3*time.Second); got != "pkey" {
		t.Fatalf("BLPOP key = %q, want pkey", got)
	}
	if got := lifetimeReadLine(t, blocker, blockerReader, 3*time.Second); got != "$4" {
		t.Fatalf("BLPOP value length = %q, want $4", got)
	}
	if got := lifetimeReadLine(t, blocker, blockerReader, 3*time.Second); got != "elem" {
		t.Fatalf("BLPOP value = %q, want elem", got)
	}
	if got := lifetimeReadLine(t, blocker, blockerReader, 3*time.Second); got != "+PONG" {
		t.Fatalf("pipelined PING reply = %q, want +PONG", got)
	}

	lifetimePing(t, blocker, blockerReader)
}
