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

type respValue struct {
	kind byte
	str  string
	num  int64
	arr  []respValue
	null bool
}

func startCountersServer(t *testing.T) (*Server, net.Addr) {
	t.Helper()
	srv := NewServer()
	go func() {
		_ = srv.Listen("127.0.0.1:0")
	}()
	t.Cleanup(func() { _ = srv.Close() })

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if addr := srv.Addr(); addr != nil {
			return srv, addr
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("server failed to bind")
	return nil, nil
}

func dialCounters(t *testing.T, addr net.Addr) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := net.Dial("tcp", addr.String())
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	return conn, bufio.NewReader(conn)
}

func readRESPLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r"), nil
}

func readRESP(r *bufio.Reader) (respValue, error) {
	line, err := readRESPLine(r)
	if err != nil {
		return respValue{}, err
	}
	if line == "" {
		return respValue{}, fmt.Errorf("empty RESP line")
	}
	switch line[0] {
	case '+':
		return respValue{kind: '+', str: line[1:]}, nil
	case ':':
		n, err := strconv.ParseInt(line[1:], 10, 64)
		if err != nil {
			return respValue{}, err
		}
		return respValue{kind: ':', num: n}, nil
	case '$':
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			return respValue{}, err
		}
		if n < 0 {
			return respValue{kind: '$', null: true}, nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return respValue{}, err
		}
		return respValue{kind: '$', str: string(buf[:n])}, nil
	case '*':
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			return respValue{}, err
		}
		if n < 0 {
			return respValue{kind: '*', null: true}, nil
		}
		arr := make([]respValue, 0, n)
		for range n {
			v, err := readRESP(r)
			if err != nil {
				return respValue{}, err
			}
			arr = append(arr, v)
		}
		return respValue{kind: '*', arr: arr}, nil
	default:
		return respValue{}, fmt.Errorf("unexpected RESP line %q", line)
	}
}

func sendCommand(t *testing.T, conn net.Conn, r *bufio.Reader, args ...string) respValue {
	t.Helper()
	var sb strings.Builder
	fmt.Fprintf(&sb, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&sb, "$%d\r\n%s\r\n", len(arg), arg)
	}
	if _, err := conn.Write([]byte(sb.String())); err != nil {
		t.Fatalf("write %v: %v", args, err)
	}
	v, err := readRESP(r)
	if err != nil {
		t.Fatalf("read reply to %v: %v", args, err)
	}
	return v
}

func infoFields(t *testing.T, conn net.Conn, r *bufio.Reader) map[string]string {
	t.Helper()
	v := sendCommand(t, conn, r, "INFO")
	if v.kind != '$' || v.null {
		t.Fatalf("expected bulk INFO reply, got %+v", v)
	}
	fields := make(map[string]string)
	for line := range strings.SplitSeq(strings.ReplaceAll(v.str, "\r\n", "\n"), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, val, ok := strings.Cut(line, ":")
		if ok {
			fields[k] = val
		}
	}
	return fields
}

func infoInt(t *testing.T, fields map[string]string, key string) int64 {
	t.Helper()
	raw, ok := fields[key]
	if !ok {
		t.Fatalf("INFO field %q missing from %v", key, fields)
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		t.Fatalf("INFO field %q value %q: %v", key, raw, err)
	}
	return n
}

func waitForInfo(t *testing.T, conn net.Conn, r *bufio.Reader, key string, want int64) map[string]string {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		fields := infoFields(t, conn, r)
		if infoInt(t, fields, key) == want {
			return fields
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for INFO %s=%d, last fields %v", key, want, fields)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func clientListByAddr(t *testing.T, conn net.Conn, r *bufio.Reader) map[string]string {
	t.Helper()
	v := sendCommand(t, conn, r, "CLIENT", "LIST")
	if v.kind != '$' || v.null {
		t.Fatalf("expected bulk CLIENT LIST reply, got %+v", v)
	}
	byAddr := make(map[string]string)
	for line := range strings.SplitSeq(strings.TrimSpace(v.str), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		fields := make(map[string]string)
		for _, part := range strings.Fields(line) {
			k, val, ok := strings.Cut(part, "=")
			if ok {
				fields[k] = val
			}
		}
		if addr, ok := fields["addr"]; ok {
			byAddr[addr] = fields["id"]
		}
	}
	return byAddr
}

func TestServerMetricsCountsClientsAndCommandsOverTCP(t *testing.T) {
	_, addr := startCountersServer(t)

	observer, observerReader := dialCounters(t, addr)
	first := infoFields(t, observer, observerReader)
	if got := infoInt(t, first, "connected_clients"); got != 1 {
		t.Fatalf("connected_clients with one attached client = %d, want 1", got)
	}
	if got := infoInt(t, first, "total_connections_received"); got != 1 {
		t.Fatalf("total_connections_received with one attached client = %d, want 1", got)
	}
	observerAddr := observer.LocalAddr().String()

	for range 3 {
		v := sendCommand(t, observer, observerReader, "PING")
		if v.str != "PONG" {
			t.Fatalf("PING reply = %+v, want PONG", v)
		}
	}
	second := infoFields(t, observer, observerReader)
	if delta := infoInt(t, second, "total_commands_processed") - infoInt(t, first, "total_commands_processed"); delta != 4 {
		t.Fatalf("total_commands_processed delta for 3 PINGs plus the observing INFO = %d, want 4", delta)
	}

	secondConn, secondReader := dialCounters(t, addr)
	secondAddr := secondConn.LocalAddr().String()
	withSecond := waitForInfo(t, observer, observerReader, "connected_clients", 2)
	if got := infoInt(t, withSecond, "total_connections_received"); got != 2 {
		t.Fatalf("total_connections_received after second connect = %d, want 2", got)
	}

	clients := clientListByAddr(t, observer, observerReader)
	observerID, ok := clients[observerAddr]
	if !ok {
		t.Fatalf("CLIENT LIST missing observer addr %s in %v", observerAddr, clients)
	}
	secondID, ok := clients[secondAddr]
	if !ok {
		t.Fatalf("CLIENT LIST missing second client addr %s in %v", secondAddr, clients)
	}
	if observerID == secondID {
		t.Fatalf("CLIENT LIST reports identical id %s for two clients", observerID)
	}
	idReply := sendCommand(t, secondConn, secondReader, "CLIENT", "ID")
	parsed, err := strconv.ParseInt(secondID, 10, 64)
	if err != nil {
		t.Fatalf("CLIENT LIST id %q for second client: %v", secondID, err)
	}
	if idReply.num != parsed {
		t.Fatalf("CLIENT ID = %d, CLIENT LIST id for its addr = %d", idReply.num, parsed)
	}

	_ = secondConn.Close()
	afterClose := waitForInfo(t, observer, observerReader, "connected_clients", 1)
	if got := infoInt(t, afterClose, "total_connections_received"); got != 2 {
		t.Fatalf("total_connections_received after disconnect = %d, want 2", got)
	}
	clients = clientListByAddr(t, observer, observerReader)
	if _, present := clients[secondAddr]; present {
		t.Fatalf("CLIENT LIST still contains disconnected client %s", secondAddr)
	}
}

func TestServerMetricsAreIndependentAcrossServers(t *testing.T) {
	_, addrA := startCountersServer(t)
	_, addrB := startCountersServer(t)

	connA, readerA := dialCounters(t, addrA)
	connB, readerB := dialCounters(t, addrB)

	beforeB := infoFields(t, connB, readerB)

	for range 3 {
		sendCommand(t, connA, readerA, "PING")
	}
	extraA, _ := dialCounters(t, addrA)
	_ = extraA
	infoA := waitForInfo(t, connA, readerA, "connected_clients", 2)

	afterB := infoFields(t, connB, readerB)
	if delta := infoInt(t, afterB, "total_commands_processed") - infoInt(t, beforeB, "total_commands_processed"); delta != 1 {
		t.Fatalf("server B total_commands_processed delta while only its own INFO ran = %d, want 1", delta)
	}
	if got := infoInt(t, afterB, "connected_clients"); got != 1 {
		t.Fatalf("server B connected_clients = %d, want 1", got)
	}
	if got := infoInt(t, infoA, "connected_clients"); got != 2 {
		t.Fatalf("server A connected_clients = %d, want 2", got)
	}
	afterACommands := infoInt(t, infoA, "total_commands_processed")
	if delta := afterACommands - infoInt(t, afterB, "total_commands_processed"); delta <= 0 {
		t.Fatalf("server A total_commands_processed (%d) must exceed server B (%d)", afterACommands, infoInt(t, afterB, "total_commands_processed"))
	}
}

func slowlogArgs(reply respValue) ([]string, string) {
	var flat strings.Builder
	var argValues []string
	for _, entry := range reply.arr {
		for _, part := range entry.arr {
			if part.kind == '*' {
				for _, arg := range part.arr {
					argValues = append(argValues, arg.str)
					flat.WriteString(arg.str)
					flat.WriteByte('\n')
				}
				continue
			}
			flat.WriteString(part.str)
			flat.WriteByte('\n')
		}
	}
	return argValues, flat.String()
}

func TestServerSlowlogThresholdAndRedactionOverTCP(t *testing.T) {
	_, addrA := startCountersServer(t)
	_, addrB := startCountersServer(t)

	connA, readerA := dialCounters(t, addrA)
	connB, readerB := dialCounters(t, addrB)

	sendCommand(t, connA, readerA, "CONFIG", "SET", "slowlog-log-slower-than", "0")
	sendCommand(t, connB, readerB, "CONFIG", "SET", "slowlog-log-slower-than", "3600000000")

	configGetReply := sendCommand(t, connB, readerB, "CONFIG", "GET", "slowlog-log-slower-than")
	if configGetReply.kind != '*' || len(configGetReply.arr) < 2 {
		t.Fatalf("CONFIG GET slowlog-log-slower-than reply = %+v, want array with value at element 1", configGetReply)
	}
	if configGetReply.arr[1].str != "3600000000" {
		t.Fatalf("CONFIG GET slowlog-log-slower-than reply element 1 = %q, want %q (full reply %+v)", configGetReply.arr[1].str, "3600000000", configGetReply)
	}

	sendCommand(t, connA, readerA, "SET", "sentinelkey", "sentinelvalue")
	sendCommand(t, connA, readerA, "CLIENT", "SETNAME", "sentinelclientname")

	getReply := sendCommand(t, connA, readerA, "SLOWLOG", "GET")
	if getReply.kind != '*' {
		t.Fatalf("SLOWLOG GET reply kind = %q, want array", getReply.kind)
	}
	argValues, flat := slowlogArgs(getReply)
	for _, sentinel := range []string{"sentinelkey", "sentinelvalue", "sentinelclientname"} {
		if strings.Contains(flat, sentinel) {
			t.Fatalf("SLOWLOG GET retained %q in args %v", sentinel, argValues)
		}
	}
	foundSet := false
	for _, arg := range argValues {
		if arg == "set" {
			foundSet = true
		}
	}
	if !foundSet {
		t.Fatalf("SLOWLOG GET args %v do not contain recorded command name set", argValues)
	}

	listReply := sendCommand(t, connA, readerA, "CLIENT", "LIST")
	if strings.Contains(listReply.str, "sentinelclientname") {
		t.Fatalf("CLIENT LIST retained client name argument %q", listReply.str)
	}
	if !strings.Contains(listReply.str, "addr="+connA.LocalAddr().String()) {
		t.Fatalf("CLIENT LIST missing actual addr %s in %q", connA.LocalAddr().String(), listReply.str)
	}

	len1 := sendCommand(t, connA, readerA, "SLOWLOG", "LEN")
	len2 := sendCommand(t, connA, readerA, "SLOWLOG", "LEN")
	if len2.num != len1.num+1 {
		t.Fatalf("SLOWLOG LEN delta at threshold 0 = %d (len1=%d), want exactly the previous SLOWLOG LEN recorded", len2.num-len1.num, len1.num)
	}

	sendCommand(t, connB, readerB, "PING")
	lenB := sendCommand(t, connB, readerB, "SLOWLOG", "LEN")
	if lenB.num != 0 {
		t.Fatalf("server B SLOWLOG LEN = %d, want 0 at its high threshold", lenB.num)
	}

	sendCommand(t, connA, readerA, "CONFIG", "SET", "slowlog-log-slower-than", "3600000000")
	lenBefore := sendCommand(t, connA, readerA, "SLOWLOG", "LEN")
	sendCommand(t, connA, readerA, "PING")
	sendCommand(t, connA, readerA, "PING")
	lenAfter := sendCommand(t, connA, readerA, "SLOWLOG", "LEN")
	if lenAfter.num != lenBefore.num {
		t.Fatalf("SLOWLOG LEN grew from %d to %d after threshold was raised, want unchanged", lenBefore.num, lenAfter.num)
	}
}
