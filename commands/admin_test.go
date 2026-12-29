package commands

import (
	"strconv"
	"strings"
	"testing"

	"github.com/gosuda/gopherdis/db"
	"github.com/gosuda/gopherdis/object"
)

func TestAdminCommands(t *testing.T) {
	database := db.NewShardedDB()
	ctx := &Context{
		DB: database,
	}

	// 1. HELLO 2
	res := DefaultTable.Execute(ctx, [][]byte{[]byte("HELLO"), []byte("2")})
	if !strings.HasPrefix(string(res), "*14\r\n") || !strings.Contains(string(res), "gopherdis") {
		t.Fatalf("expected RESP2 HELLO array, got %q", res)
	}

	// 2. HELLO 3
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("HELLO"), []byte("3")})
	if !strings.HasPrefix(string(res), "%7\r\n") || !strings.Contains(string(res), "proto\r\n:3\r\n") {
		t.Fatalf("expected RESP3 HELLO map, got %q", res)
	}

	// 3. TIME
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("TIME")})
	if !strings.HasPrefix(string(res), "*2\r\n") {
		t.Fatalf("expected 2-element array from TIME, got %q", res)
	}

	// 4. DBSIZE
	database.Set("k1", object.CreateStringObject("v1"))
	database.Set("k2", object.CreateStringObject("v2"))
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("DBSIZE")})
	if string(res) != ":2\r\n" {
		t.Fatalf("expected :2 from DBSIZE, got %q", res)
	}

	// 5. CLIENT LIST
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("CLIENT"), []byte("LIST")})
	if string(res) != "$0\r\n\r\n" {
		t.Fatalf("expected empty client list bulk string, got %q", res)
	}

	// 6. SLOWLOG GET
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("SLOWLOG"), []byte("GET")})
	if string(res) != "*0\r\n" {
		t.Fatalf("expected empty slowlog array, got %q", res)
	}

	// 7. CONFIG GET & SET
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("CONFIG"), []byte("SET"), []byte("maxmemory"), []byte("1048576")})
	if string(res) != "+OK\r\n" {
		t.Fatalf("expected +OK on CONFIG SET, got %q", res)
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("CONFIG"), []byte("GET"), []byte("maxmemory")})
	if !strings.Contains(string(res), "1048576") {
		t.Fatalf("expected 1048576 from CONFIG GET, got %q", res)
	}

	// 8. INFO
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("INFO")})
	if !strings.Contains(string(res), "# Server") || !strings.Contains(string(res), "redis_version:7.2.0") {
		t.Fatalf("expected INFO output, got %q", res)
	}

	// 9. COMMAND & COMMAND COUNT
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("COMMAND"), []byte("COUNT")})
	if !strings.HasPrefix(string(res), ":") {
		t.Fatalf("expected integer count from COMMAND COUNT, got %q", res)
	}

	// 10. FLUSHDB
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("FLUSHDB")})
	if string(res) != "+OK\r\n" {
		t.Fatalf("expected +OK from FLUSHDB, got %q", res)
	}
	if database.Len() != 0 {
		t.Fatalf("expected 0 keys after FLUSHDB, got %d", database.Len())
	}
}

func TestInfoClientListAndIDReflectRegisteredClient(t *testing.T) {
	metrics := NewServerMetrics()
	metrics.RegisterClient("198.51.100.7:12345")
	database := db.NewShardedDB()
	ctx := &Context{
		DB:       database,
		Metrics:  metrics,
		ClientID: 1,
	}

	res := DefaultTable.Execute(ctx, [][]byte{[]byte("CLIENT"), []byte("LIST")})
	if !strings.Contains(string(res), "id=1 addr=198.51.100.7:12345") {
		t.Fatalf("expected client list to contain registered client, got %q", res)
	}
	if strings.Contains(string(res), "127.0.0.1:0") {
		t.Fatalf("expected client list not to contain synthesized client, got %q", res)
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("CLIENT"), []byte("ID")})
	if string(res) != ":1\r\n" {
		t.Fatalf("expected :1 from CLIENT ID, got %q", res)
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("INFO")})
	firstInfo := string(res)
	if got := infoField(t, firstInfo, "connected_clients"); got != 1 {
		t.Fatalf("expected connected_clients:1, got %d in %q", got, res)
	}
	if got := infoField(t, firstInfo, "total_connections_received"); got != 1 {
		t.Fatalf("expected total_connections_received:1, got %d in %q", got, res)
	}
	firstCommands := infoField(t, firstInfo, "total_commands_processed")

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("INFO")})
	secondInfo := string(res)
	if got := infoField(t, secondInfo, "connected_clients"); got != 1 {
		t.Fatalf("expected connected_clients:1, got %d in %q", got, res)
	}
	if got := infoField(t, secondInfo, "total_connections_received"); got != 1 {
		t.Fatalf("expected total_connections_received:1, got %d in %q", got, res)
	}
	secondCommands := infoField(t, secondInfo, "total_commands_processed")
	if secondCommands-firstCommands != 1 {
		t.Fatalf("expected total_commands_processed to increase by exactly 1, got %d -> %d", firstCommands, secondCommands)
	}

	metrics.UnregisterClient(1)

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("CLIENT"), []byte("LIST")})
	if string(res) != "$0\r\n\r\n" {
		t.Fatalf("expected empty client list after unregister, got %q", res)
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("INFO")})
	if got := infoField(t, string(res), "connected_clients"); got != 0 {
		t.Fatalf("expected connected_clients:0 after unregister, got %d in %q", got, res)
	}
}

func TestSlowlogThresholdAndRedaction(t *testing.T) {
	metrics := NewServerMetrics()
	database := db.NewShardedDB()
	ctx := &Context{
		DB:      database,
		Metrics: metrics,
	}

	res := DefaultTable.Execute(ctx, [][]byte{[]byte("CONFIG"), []byte("SET"), []byte("slowlog-log-slower-than"), []byte("0")})
	if string(res) != "+OK\r\n" {
		t.Fatalf("expected +OK on CONFIG SET, got %q", res)
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("SET"), []byte("sentinelkey"), []byte("sentinelvalue")})
	if string(res) != "+OK\r\n" {
		t.Fatalf("expected +OK on SET, got %q", res)
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("SLOWLOG"), []byte("GET")})
	if strings.Contains(string(res), "sentinelkey") || strings.Contains(string(res), "sentinelvalue") {
		t.Fatalf("expected slowlog to redact SET arguments, got %q", res)
	}
	if !strings.Contains(strings.ToLower(string(res)), "$3\r\nset\r\n") {
		t.Fatalf("expected slowlog to contain bulk arg set, got %q", res)
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("SLOWLOG"), []byte("GET"), []byte("-1")})
	if !strings.Contains(strings.ToLower(string(res)), "$3\r\nset\r\n") {
		t.Fatalf("expected slowlog GET -1 to still contain bulk arg set, got %q", res)
	}

	slowlogLen := func() int {
		r := DefaultTable.Execute(ctx, [][]byte{[]byte("SLOWLOG"), []byte("LEN")})
		s := strings.TrimPrefix(strings.TrimSpace(string(r)), ":")
		n, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil {
			t.Fatalf("expected integer reply from SLOWLOG LEN, got %q: %v", r, err)
		}
		return n
	}

	len1 := slowlogLen()
	len2 := slowlogLen()
	if len2-len1 != 1 {
		t.Fatalf("expected consecutive SLOWLOG LENs to differ by exactly 1, got %d -> %d", len1, len2)
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("CONFIG"), []byte("SET"), []byte("slowlog-log-slower-than"), []byte("3600000000")})
	if string(res) != "+OK\r\n" {
		t.Fatalf("expected +OK on CONFIG SET, got %q", res)
	}

	lenBefore := slowlogLen()
	_ = DefaultTable.Execute(ctx, [][]byte{[]byte("PING")})
	lenAfter := slowlogLen()
	if lenAfter != lenBefore {
		t.Fatalf("expected SLOWLOG LEN to be unchanged after PING, got %d -> %d", lenBefore, lenAfter)
	}
}

func infoField(t *testing.T, info, key string) int {
	t.Helper()
	prefix := key + ":"
	normalized := strings.ReplaceAll(info, "\r\n", "\n")
	for _, line := range strings.Split(normalized, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, prefix) {
			valueStr := strings.TrimSpace(strings.TrimPrefix(line, prefix))
			value, err := strconv.Atoi(valueStr)
			if err != nil {
				t.Fatalf("expected integer value for INFO field %q, got %q: %v", key, valueStr, err)
			}
			return value
		}
	}
	t.Fatalf("INFO field %q not found in %q", key, info)
	return 0
}
