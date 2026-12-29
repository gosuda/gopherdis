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

	"github.com/gosuda/beaver/pure"
	"github.com/gosuda/gopherdis/parser"
)

func waitTestListen(t *testing.T, srv *Server) string {
	t.Helper()
	go func() {
		_ = srv.Listen("127.0.0.1:0")
	}()
	deadline := time.Now().Add(2 * time.Second)
	for {
		if addr := srv.Addr(); addr != nil {
			return addr.String()
		}
		if time.Now().After(deadline) {
			t.Fatalf("server failed to bind")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func waitTestWrite(t *testing.T, conn net.Conn, args ...string) {
	t.Helper()
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(arg), arg)
	}
	_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Write([]byte(b.String())); err != nil {
		t.Fatalf("write %v: %v", args, err)
	}
}

func waitTestLine(t *testing.T, reader *bufio.Reader, conn net.Conn) string {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	line, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read reply: %v", err)
	}
	return strings.TrimSpace(line)
}

func waitTestDial(t *testing.T, addr string) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	return conn, bufio.NewReader(conn)
}

func waitTestSerialize(argv [][]byte) []byte {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(argv))
	for _, arg := range argv {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(arg), arg)
	}
	return []byte(b.String())
}

func TestWaitReturnsAfterRealReplicaClientACKs(t *testing.T) {
	master := NewServer()
	addr := waitTestListen(t, master)
	defer master.Close()

	replica := NewServer()
	defer replica.Close()

	_, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("split master addr: %v", err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("master port: %v", err)
	}
	replica.ReplicaOf("127.0.0.1", port)

	client, reader := waitTestDial(t, addr)
	defer client.Close()

	waitTestWrite(t, client, "SET", "waitkey", "v1")
	if got := waitTestLine(t, reader, client); got != "+OK" {
		t.Fatalf("SET = %q, want +OK", got)
	}
	waitTestWrite(t, client, "WAIT", "1", "5000")
	if got := waitTestLine(t, reader, client); got != ":1" {
		t.Fatalf("WAIT = %q, want :1", got)
	}
	waitTestWrite(t, client, "WAIT", "0", "0")
	if got := waitTestLine(t, reader, client); got != ":1" {
		t.Fatalf("nonblocking WAIT after acknowledgement = %q, want :1", got)
	}
	obj, ok := replica.DB.Get("waitkey")
	if !ok || obj == nil || string(obj.Bytes()) != "v1" {
		t.Fatalf("replica did not apply write before ACK, ok=%v obj=%v", ok, obj)
	}
}

func TestWaitDistinctOffsetsAndHalfClosedReplicaDisconnect(t *testing.T) {
	master := NewServer()
	addr := waitTestListen(t, master)
	defer master.Close()

	fake, fakeReader := waitTestDial(t, addr)
	defer fake.Close()

	waitTestWrite(t, fake, "PING")
	if got := waitTestLine(t, fakeReader, fake); got != "+PONG" {
		t.Fatalf("replica PING = %q, want +PONG", got)
	}
	waitTestWrite(t, fake, "REPLCONF", "listening-port", "6390")
	if got := waitTestLine(t, fakeReader, fake); got != "+OK" {
		t.Fatalf("REPLCONF listening-port = %q, want +OK", got)
	}
	waitTestWrite(t, fake, "REPLCONF", "capa", "psync2")
	if got := waitTestLine(t, fakeReader, fake); got != "+OK" {
		t.Fatalf("REPLCONF capa = %q, want +OK", got)
	}
	waitTestWrite(t, fake, "PSYNC", "?", "-1")
	header := waitTestLine(t, fakeReader, fake)
	fields := strings.Fields(header)
	if len(fields) != 3 || fields[0] != "+FULLRESYNC" {
		t.Fatalf("PSYNC header = %q, want +FULLRESYNC", header)
	}
	snapshotOffset, err := strconv.ParseInt(fields[2], 10, 64)
	if err != nil {
		t.Fatalf("snapshot offset: %v", err)
	}
	lenLine := waitTestLine(t, fakeReader, fake)
	if !strings.HasPrefix(lenLine, "$") {
		t.Fatalf("RDB length line = %q, want $ length", lenLine)
	}
	rdbLen, err := strconv.ParseInt(strings.TrimPrefix(lenLine, "$"), 10, 64)
	if err != nil {
		t.Fatalf("RDB length: %v", err)
	}
	_ = fake.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(fakeReader, make([]byte, rdbLen)); err != nil {
		t.Fatalf("read RDB payload: %v", err)
	}

	arenaPool := pure.NewPool(4096)
	arena := arenaPool.Get()
	defer arenaPool.Put(arena)
	readStreamCmd := func(want string) int64 {
		t.Helper()
		for {
			arena.Reset()
			_ = fake.SetReadDeadline(time.Now().Add(5 * time.Second))
			argv, err := parser.ParseRequest(fakeReader, arena)
			if err != nil {
				t.Fatalf("read streamed command: %v", err)
			}
			if len(argv) == 0 {
				continue
			}
			if strings.EqualFold(string(argv[0]), "SELECT") {
				continue
			}
			if len(argv) >= 2 && string(argv[1]) == want {
				return int64(len(waitTestSerialize(argv)))
			}
		}
	}

	clientA, readerA := waitTestDial(t, addr)
	defer clientA.Close()
	clientB, readerB := waitTestDial(t, addr)
	defer clientB.Close()

	waitTestWrite(t, clientA, "SET", "akey", "aval")
	if got := waitTestLine(t, readerA, clientA); got != "+OK" {
		t.Fatalf("SET akey = %q, want +OK", got)
	}
	offsetA := snapshotOffset + readStreamCmd("akey")
	waitTestWrite(t, fake, "REPLCONF", "ACK", strconv.FormatInt(offsetA, 10))

	waitTestWrite(t, clientA, "WAIT", "1", "1000")
	if got := waitTestLine(t, readerA, clientA); got != ":1" {
		t.Fatalf("WAIT from A = %q, want :1", got)
	}

	waitTestWrite(t, clientB, "SET", "bkey", "bvalue-longer")
	if got := waitTestLine(t, readerB, clientB); got != "+OK" {
		t.Fatalf("SET bkey = %q, want +OK", got)
	}
	_ = readStreamCmd("bkey")

	waitTestWrite(t, clientB, "WAIT", "1", "200")
	if got := waitTestLine(t, readerB, clientB); got != ":0" {
		t.Fatalf("WAIT from B without ACK = %q, want :0", got)
	}
	waitTestWrite(t, clientA, "WAIT", "1", "1000")
	if got := waitTestLine(t, readerA, clientA); got != ":1" {
		t.Fatalf("WAIT from A after B write = %q, want :1", got)
	}

	tcpFake, ok := fake.(*net.TCPConn)
	if !ok {
		t.Fatalf("fake replica conn is %T, want *net.TCPConn", fake)
	}
	if err := tcpFake.CloseWrite(); err != nil {
		t.Fatalf("half-close replica: %v", err)
	}
	_ = fake.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.Copy(io.Discard, fakeReader); err != nil {
		t.Fatalf("read master close after half-close: %v", err)
	}

	waitTestWrite(t, clientA, "SET", "ckey", "cval")
	if got := waitTestLine(t, readerA, clientA); got != "+OK" {
		t.Fatalf("SET ckey = %q, want +OK", got)
	}
	waitTestWrite(t, clientA, "WAIT", "1", "200")
	if got := waitTestLine(t, readerA, clientA); got != ":0" {
		t.Fatalf("WAIT after replica disconnect = %q, want :0", got)
	}
}

func TestServerCloseReleasesBlockedWait(t *testing.T) {
	master := NewServer()
	addr := waitTestListen(t, master)
	defer master.Close()

	client, reader := waitTestDial(t, addr)
	defer client.Close()

	waitTestWrite(t, client, "SET", "k", "v")
	if got := waitTestLine(t, reader, client); got != "+OK" {
		t.Fatalf("SET = %q, want +OK", got)
	}
	waitTestWrite(t, client, "WAIT", "1", "0")

	closed := make(chan struct{})
	go func() {
		_ = master.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatalf("server Close did not return while WAIT blocked")
	}

	_ = client.SetReadDeadline(time.Now().Add(5 * time.Second))
	for {
		if _, err := reader.ReadString('\n'); err != nil {
			if nerr, ok := err.(net.Error); ok && nerr.Timeout() {
				t.Fatalf("read from client after Close timed out waiting for EOF: %v", err)
			}
			break
		}
	}
}
