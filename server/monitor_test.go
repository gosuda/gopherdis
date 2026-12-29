package server

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"
)

func monitorTestStartServer(t *testing.T) (*Server, string) {
	t.Helper()
	srv := NewServer()
	go func() { _ = srv.Listen("127.0.0.1:0") }()
	t.Cleanup(func() { _ = srv.Close() })
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if addr := srv.Addr(); addr != nil {
			return srv, addr.String()
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("server failed to bind")
	return nil, ""
}

func monitorTestDial(t *testing.T, addr string) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	return conn, bufio.NewReader(conn)
}

func monitorTestSend(t *testing.T, conn net.Conn, raw string) {
	t.Helper()
	if _, err := conn.Write([]byte(raw)); err != nil {
		t.Fatalf("write %q: %v", raw, err)
	}
}

func monitorTestReadFrame(t *testing.T, reader *bufio.Reader) (byte, string) {
	t.Helper()
	line, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read frame: %v", err)
	}
	line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	if line == "" {
		t.Fatal("empty frame")
	}
	kind := line[0]
	payload := line[1:]
	if kind == '$' {
		n, err := strconv.Atoi(payload)
		if err != nil {
			t.Fatalf("bad bulk length %q: %v", line, err)
		}
		if n < 0 {
			return kind, ""
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(reader, buf); err != nil {
			t.Fatalf("read bulk body: %v", err)
		}
		return kind, string(buf[:n])
	}
	return kind, payload
}

func monitorTestWaitUnregistered(t *testing.T, srv *Server, clientID int64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srv.metrics.MonitorSubFor(clientID) == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("monitor for client %d still registered", clientID)
}

func TestMonitorStreamsRedactedEventsAndTeardown(t *testing.T) {
	srv, addr := monitorTestStartServer(t)

	monitorConn, monitorReader := monitorTestDial(t, addr)
	monitorTestSend(t, monitorConn, "*1\r\n$7\r\nMONITOR\r\n")
	kind, payload := monitorTestReadFrame(t, monitorReader)
	if kind != '+' || payload != "OK" {
		t.Fatalf("MONITOR reply kind %c payload %q, want +OK first", kind, payload)
	}

	workConn, workReader := monitorTestDial(t, addr)
	monitorTestSend(t, workConn, "*3\r\n$3\r\nSET\r\n$16\r\nmonitorsecretkey\r\n$18\r\nmonitorsecretvalue\r\n")
	kind, payload = monitorTestReadFrame(t, workReader)
	if kind != '+' || payload != "OK" {
		t.Fatalf("SET reply kind %c payload %q, want +OK", kind, payload)
	}

	kind, payload = monitorTestReadFrame(t, monitorReader)
	if kind != '$' {
		t.Fatalf("monitor event kind %c payload %q, want bulk string after +OK", kind, payload)
	}
	if !strings.Contains(payload, " set") || !strings.Contains(payload, "[2]") {
		t.Fatalf("monitor event %q, want command name set and client id [2]", payload)
	}
	if strings.Contains(payload, "monitorsecretkey") || strings.Contains(payload, "monitorsecretvalue") || strings.Contains(payload, "127.0.0.1") {
		t.Fatalf("monitor event leaked sensitive content: %q", payload)
	}

	monitorTestSend(t, monitorConn, "*1\r\n$4\r\nPING\r\n")
	seenPong := false
	seenPingEvent := false
	for range 2 {
		kind, payload = monitorTestReadFrame(t, monitorReader)
		if kind == '+' && payload == "PONG" {
			seenPong = true
		}
		if kind == '$' && strings.Contains(payload, " ping") && strings.Contains(payload, "[1]") {
			seenPingEvent = true
		}
	}
	if !seenPong || !seenPingEvent {
		t.Fatalf("monitor connection demultiplexing failed: pong=%v pingEvent=%v", seenPong, seenPingEvent)
	}

	monitorTestSend(t, monitorConn, "*1\r\n$5\r\nRESET\r\n")
	kind, payload = monitorTestReadFrame(t, monitorReader)
	if kind != '+' || payload != "RESET" {
		t.Fatalf("RESET reply kind %c payload %q, want +RESET", kind, payload)
	}
	monitorTestWaitUnregistered(t, srv, 1)

	monitorTestSend(t, workConn, "*2\r\n$4\r\nAUTH\r\n$21\r\nmonitorsecretpassword\r\n")
	kind, payload = monitorTestReadFrame(t, workReader)
	monitorTestSend(t, workConn, "*3\r\n$3\r\nSET\r\n$9\r\notherkey1\r\n$11\r\nothervalue1\r\n")
	kind, payload = monitorTestReadFrame(t, workReader)
	if kind != '+' || payload != "OK" {
		t.Fatalf("SET after reset reply kind %c payload %q, want +OK", kind, payload)
	}
	if err := monitorConn.SetDeadline(time.Now().Add(400 * time.Millisecond)); err != nil {
		t.Fatalf("set short deadline: %v", err)
	}
	if _, err := monitorReader.ReadString('\n'); err == nil {
		t.Fatal("monitor received an event after RESET or for AUTH")
	}
	if err := monitorConn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatalf("restore deadline: %v", err)
	}

	monitorTestSend(t, monitorConn, "*1\r\n$7\r\nMONITOR\r\n")
	kind, payload = monitorTestReadFrame(t, monitorReader)
	if kind != '+' || payload != "OK" {
		t.Fatalf("second MONITOR reply kind %c payload %q, want +OK", kind, payload)
	}
	monitorTestSend(t, workConn, "*1\r\n$4\r\nPING\r\n")
	kind, payload = monitorTestReadFrame(t, workReader)
	if kind != '+' || payload != "PONG" {
		t.Fatalf("worker PING reply kind %c payload %q, want +PONG", kind, payload)
	}
	kind, payload = monitorTestReadFrame(t, monitorReader)
	if kind != '$' || !strings.Contains(payload, " ping") || !strings.Contains(payload, "[2]") {
		t.Fatalf("monitor event after re-register kind %c payload %q, want ping from client 2", kind, payload)
	}

	monitorTestSend(t, monitorConn, "*1\r\n$4\r\nQUIT\r\n")
	kind, payload = monitorTestReadFrame(t, monitorReader)
	if kind != '+' || payload != "OK" {
		t.Fatalf("QUIT reply kind %c payload %q, want +OK", kind, payload)
	}
	monitorTestWaitUnregistered(t, srv, 1)

	monitorTestSend(t, workConn, "*1\r\n$4\r\nPING\r\n")
	kind, payload = monitorTestReadFrame(t, workReader)
	if kind != '+' || payload != "PONG" {
		t.Fatalf("worker PING after monitor quit kind %c payload %q, want +PONG", kind, payload)
	}
}

func TestMonitorShutdownUnregistersAndCloses(t *testing.T) {
	srv, addr := monitorTestStartServer(t)

	monitorConn, monitorReader := monitorTestDial(t, addr)
	monitorTestSend(t, monitorConn, "*1\r\n$7\r\nMONITOR\r\n")
	kind, payload := monitorTestReadFrame(t, monitorReader)
	if kind != '+' || payload != "OK" {
		t.Fatalf("MONITOR reply kind %c payload %q, want +OK", kind, payload)
	}

	workConn, workReader := monitorTestDial(t, addr)
	monitorTestSend(t, workConn, "*1\r\n$4\r\nPING\r\n")
	kind, payload = monitorTestReadFrame(t, workReader)
	if kind != '+' || payload != "PONG" {
		t.Fatalf("worker PING reply kind %c payload %q, want +PONG", kind, payload)
	}

	kind, payload = monitorTestReadFrame(t, monitorReader)
	if kind != '$' || !strings.Contains(payload, " ping") || !strings.Contains(payload, "[2]") {
		t.Fatalf("monitor ping event kind %c payload %q, want ping from client 2", kind, payload)
	}

	_ = srv.Close()
	monitorTestWaitUnregistered(t, srv, 1)
	if _, err := monitorReader.ReadString('\n'); err == nil {
		t.Fatal("monitor connection still open after shutdown")
	}
}

func monitorTestCommand(parts ...string) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "*%d\r\n", len(parts))
	for _, part := range parts {
		fmt.Fprintf(&sb, "$%d\r\n%s\r\n", len(part), part)
	}
	return sb.String()
}

func monitorTestReadValue(t *testing.T, reader *bufio.Reader) (byte, string) {
	t.Helper()
	kind, payload := monitorTestReadFrame(t, reader)
	if kind != '*' && kind != '%' && kind != '>' {
		return kind, payload
	}
	n, err := strconv.Atoi(payload)
	if err != nil {
		t.Fatalf("bad aggregate length %q: %v", payload, err)
	}
	if n < 0 {
		return kind, payload
	}
	if kind == '%' {
		n *= 2
	}
	parts := make([]string, 0, n)
	for i := 0; i < n; i++ {
		_, part := monitorTestReadValue(t, reader)
		parts = append(parts, part)
	}
	return kind, strings.Join(parts, "|")
}

func monitorTestDrainAvailable(t *testing.T, conn net.Conn, reader *bufio.Reader) {
	t.Helper()
	if err := conn.SetDeadline(time.Now().Add(250 * time.Millisecond)); err != nil {
		t.Fatalf("set drain deadline: %v", err)
	}
	for {
		if _, err := reader.ReadString('\n'); err != nil {
			break
		}
	}
	if err := conn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatalf("restore deadline: %v", err)
	}
}

func TestResetClearsMultiWatchSubscriptionAndProtocolOverLoopback(t *testing.T) {
	_, addr := monitorTestStartServer(t)

	monitorConn, monitorReader := monitorTestDial(t, addr)
	monitorTestSend(t, monitorConn, monitorTestCommand("MONITOR"))
	kind, payload := monitorTestReadFrame(t, monitorReader)
	if kind != '+' || payload != "OK" {
		t.Fatalf("MONITOR reply kind %c payload %q, want +OK", kind, payload)
	}

	workConn, workReader := monitorTestDial(t, addr)
	helperConn, helperReader := monitorTestDial(t, addr)

	expectOK := func(conn net.Conn, reader *bufio.Reader, raw, stage string) {
		t.Helper()
		monitorTestSend(t, conn, raw)
		kind, payload := monitorTestReadFrame(t, reader)
		if kind != '+' || payload != "OK" {
			t.Fatalf("%s reply kind %c payload %q, want +OK", stage, kind, payload)
		}
	}
	expectBulk := func(conn net.Conn, reader *bufio.Reader, raw, stage, want string) {
		t.Helper()
		monitorTestSend(t, conn, raw)
		kind, payload := monitorTestReadFrame(t, reader)
		if kind != '$' || payload != want {
			t.Fatalf("%s reply kind %c payload %q, want bulk %q", stage, kind, payload, want)
		}
	}

	expectOK(workConn, workReader, monitorTestCommand("SET", "watchkey", "v1"), "SET watchkey")
	monitorTestDrainAvailable(t, monitorConn, monitorReader)
	expectOK(workConn, workReader, monitorTestCommand("WATCH", "watchkey"), "WATCH")
	expectOK(workConn, workReader, monitorTestCommand("MULTI"), "MULTI")
	monitorTestSend(t, workConn, monitorTestCommand("SET", "queuedkey", "queuedval"))
	kind, payload = monitorTestReadFrame(t, workReader)
	if kind != '+' || payload != "QUEUED" {
		t.Fatalf("SET in MULTI reply kind %c payload %q, want +QUEUED", kind, payload)
	}

	expectReset := func(stage string) {
		t.Helper()
		monitorTestSend(t, workConn, monitorTestCommand("RESET"))
		kind, payload := monitorTestReadFrame(t, workReader)
		if kind != '+' || payload != "RESET" {
			t.Fatalf("%s reply kind %c payload %q, want +RESET", stage, kind, payload)
		}
	}
	expectReset("RESET in MULTI")
	expectBulk(workConn, workReader, monitorTestCommand("GET", "queuedkey"), "GET queuedkey after RESET", "")

	expectOK(helperConn, helperReader, monitorTestCommand("SET", "watchkey", "v2"), "helper SET watchkey")
	expectOK(workConn, workReader, monitorTestCommand("MULTI"), "MULTI after RESET")
	monitorTestSend(t, workConn, monitorTestCommand("SET", "afterkey", "afterval"))
	kind, payload = monitorTestReadFrame(t, workReader)
	if kind != '+' || payload != "QUEUED" {
		t.Fatalf("SET in second MULTI reply kind %c payload %q, want +QUEUED", kind, payload)
	}
	monitorTestSend(t, workConn, monitorTestCommand("EXEC"))
	kind, payload = monitorTestReadValue(t, workReader)
	if kind != '*' || payload == "-1" || !strings.Contains(payload, "OK") {
		t.Fatalf("EXEC after RESET and watched-key change kind %c payload %q, want successful array", kind, payload)
	}
	expectBulk(workConn, workReader, monitorTestCommand("GET", "afterkey"), "GET afterkey", "afterval")

	expectOK(workConn, workReader, monitorTestCommand("MULTI"), "MULTI for arity phase")
	monitorTestSend(t, workConn, monitorTestCommand("RESET", "extra"))
	kind, payload = monitorTestReadFrame(t, workReader)
	if kind != '-' || !strings.Contains(payload, "wrong number of arguments") {
		t.Fatalf("RESET with extra arg kind %c payload %q, want wrong-args error", kind, payload)
	}
	monitorTestSend(t, workConn, monitorTestCommand("SET", "aritykey", "arityval"))
	kind, payload = monitorTestReadFrame(t, workReader)
	if kind != '+' || payload != "QUEUED" {
		t.Fatalf("SET after malformed RESET kind %c payload %q, want +QUEUED (still in MULTI)", kind, payload)
	}
	expectReset("RESET after arity phase")
	expectBulk(workConn, workReader, monitorTestCommand("GET", "aritykey"), "GET aritykey after RESET", "")

	monitorTestSend(t, workConn, monitorTestCommand("SUBSCRIBE", "news"))
	kind, payload = monitorTestReadValue(t, workReader)
	if kind != '*' || payload != "subscribe|news|1" {
		t.Fatalf("SUBSCRIBE reply kind %c payload %q, want subscribe|news|1", kind, payload)
	}
	monitorTestSend(t, helperConn, monitorTestCommand("PUBLISH", "news", "hello1"))
	kind, payload = monitorTestReadFrame(t, helperReader)
	if kind != ':' || payload != "1" {
		t.Fatalf("PUBLISH hello1 kind %c payload %q, want :1", kind, payload)
	}
	kind, payload = monitorTestReadValue(t, workReader)
	if kind != '*' || payload != "message|news|hello1" {
		t.Fatalf("published message kind %c payload %q, want message|news|hello1", kind, payload)
	}
	monitorTestSend(t, workConn, monitorTestCommand("SET", "blockedkey", "v"))
	kind, payload = monitorTestReadFrame(t, workReader)
	if kind != '-' || !strings.Contains(payload, "only (P)SUBSCRIBE") {
		t.Fatalf("SET while subscribed kind %c payload %q, want subscribe-only error", kind, payload)
	}
	expectReset("RESET while subscribed")
	expectOK(workConn, workReader, monitorTestCommand("SET", "normalkey", "normalval"), "SET after RESET")
	monitorTestSend(t, helperConn, monitorTestCommand("PUBLISH", "news", "hello2"))
	kind, payload = monitorTestReadFrame(t, helperReader)
	if kind != ':' || payload != "0" {
		t.Fatalf("PUBLISH hello2 after RESET kind %c payload %q, want :0 (no subscribers)", kind, payload)
	}

	monitorTestSend(t, workConn, monitorTestCommand("HELLO", "3"))
	kind, payload = monitorTestReadValue(t, workReader)
	if kind != '%' || !strings.Contains(payload, "gopherdis") {
		t.Fatalf("HELLO 3 kind %c payload %q, want RESP3 map", kind, payload)
	}
	monitorTestSend(t, workConn, monitorTestCommand("SUBSCRIBE", "protochan"))
	kind, payload = monitorTestReadValue(t, workReader)
	if kind != '>' || payload != "subscribe|protochan|1" {
		t.Fatalf("RESP3 SUBSCRIBE kind %c payload %q, want push subscribe|protochan|1", kind, payload)
	}
	expectReset("RESET after HELLO 3")
	monitorTestSend(t, workConn, monitorTestCommand("SUBSCRIBE", "protochan"))
	kind, payload = monitorTestReadValue(t, workReader)
	if kind != '*' || payload != "subscribe|protochan|1" {
		t.Fatalf("SUBSCRIBE after RESET kind %c payload %q, want RESP2 array subscribe|protochan|1", kind, payload)
	}
	monitorTestSend(t, workConn, monitorTestCommand("UNSUBSCRIBE", "protochan"))
	kind, payload = monitorTestReadValue(t, workReader)
	if kind != '*' || payload != "unsubscribe|protochan|0" {
		t.Fatalf("UNSUBSCRIBE reply kind %c payload %q, want unsubscribe|protochan|0", kind, payload)
	}
	monitorTestSend(t, workConn, monitorTestCommand("PING"))
	kind, payload = monitorTestReadFrame(t, workReader)
	if kind != '+' || payload != "PONG" {
		t.Fatalf("PING after RESET kind %c payload %q, want +PONG", kind, payload)
	}

	monitorTestSend(t, helperConn, monitorTestCommand("PING"))
	kind, payload = monitorTestReadFrame(t, helperReader)
	if kind != '+' || payload != "PONG" {
		t.Fatalf("helper PING kind %c payload %q, want +PONG", kind, payload)
	}
	seenHelperPing := false
	for range 64 {
		kind, payload = monitorTestReadFrame(t, monitorReader)
		if kind == '$' && strings.Contains(payload, " ping") && strings.Contains(payload, "[3]") {
			seenHelperPing = true
			break
		}
	}
	if !seenHelperPing {
		t.Fatalf("monitor did not deliver helper ping event after all RESETs")
	}
}
