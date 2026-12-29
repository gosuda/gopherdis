package server

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gosuda/gopherdis/commands"
)

// TestEnableRDBRoundTrip verifies the full RDB startup persistence lifecycle:
// EnableRDB on a non-existent path succeeds, SAVE writes the snapshot, and a
// new server calling EnableRDB restores all data types and TTLs.
func TestEnableRDBRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dump.rdb")

	first := NewServer()
	if err := first.EnableRDB(path); err != nil {
		t.Fatalf("EnableRDB on fresh path: %v", err)
	}

	ctx := &commands.Context{DB: first.DB, RDB: first.RDB}
	run := func(srv *Server, c *commands.Context, args ...string) string {
		t.Helper()
		argv := make([][]byte, len(args))
		for i, a := range args {
			argv[i] = []byte(a)
		}
		return string(srv.Commands.Execute(c, argv))
	}

	if got := run(first, ctx, "SET", "plain", "hello"); got != "+OK\r\n" {
		t.Fatalf("SET plain = %q", got)
	}
	if got := run(first, ctx, "SET", "with_ttl", "ephemeral", "PX", "60000"); got != "+OK\r\n" {
		t.Fatalf("SET with_ttl = %q", got)
	}
	if got := run(first, ctx, "SET", "soon_expired", "gone", "PX", "15"); got != "+OK\r\n" {
		t.Fatalf("SET soon_expired = %q", got)
	}
	if got := run(first, ctx, "HSET", "myhash", "f1", "v1", "f2", "v2"); got != ":2\r\n" {
		t.Fatalf("HSET myhash = %q", got)
	}
	if got := run(first, ctx, "RPUSH", "mylist", "a", "b", "c"); got != ":3\r\n" {
		t.Fatalf("RPUSH mylist = %q", got)
	}
	if got := run(first, ctx, "SADD", "myset", "x", "y"); got != ":2\r\n" {
		t.Fatalf("SADD myset = %q", got)
	}
	if got := run(first, ctx, "ZADD", "myzset", "42", "alice"); got != ":1\r\n" {
		t.Fatalf("ZADD myzset = %q", got)
	}

	// Wait for soon_expired to expire before SAVE so it is not persisted.
	time.Sleep(30 * time.Millisecond)

	if got := run(first, ctx, "SAVE"); got != "+OK\r\n" {
		t.Fatalf("SAVE = %q, want +OK", got)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("first.Close: %v", err)
	}

	// Boot a brand-new server and load the saved RDB file via EnableRDB.
	second := NewServer()
	if err := second.EnableRDB(path); err != nil {
		t.Fatalf("second.EnableRDB: %v", err)
	}
	defer second.Close()

	ctx2 := &commands.Context{DB: second.DB, RDB: second.RDB}

	if got := run(second, ctx2, "GET", "plain"); got != "$5\r\nhello\r\n" {
		t.Errorf("GET plain after reload = %q", got)
	}
	if got := run(second, ctx2, "GET", "with_ttl"); got != "$9\r\nephemeral\r\n" {
		t.Errorf("GET with_ttl after reload = %q", got)
	}
	if got := run(second, ctx2, "GET", "soon_expired"); got != "$-1\r\n" {
		t.Errorf("GET soon_expired after reload = %q, want nil bulk", got)
	}

	// Verify TTL was preserved and is within a sensible bound.
	pttlReply := run(second, ctx2, "PTTL", "with_ttl")
	if !strings.HasPrefix(pttlReply, ":") {
		t.Fatalf("PTTL with_ttl = %q, want integer reply", pttlReply)
	}
	pttl, err := strconv.ParseInt(strings.TrimSuffix(strings.TrimPrefix(pttlReply, ":"), "\r\n"), 10, 64)
	if err != nil {
		t.Fatalf("parse PTTL %q: %v", pttlReply, err)
	}
	if pttl <= 0 || pttl > 60000 {
		t.Errorf("PTTL with_ttl = %d, want in (0, 60000]", pttl)
	}

	if got := run(second, ctx2, "HGET", "myhash", "f2"); got != "$2\r\nv2\r\n" {
		t.Errorf("HGET myhash f2 after reload = %q", got)
	}
	if got := run(second, ctx2, "LLEN", "mylist"); got != ":3\r\n" {
		t.Errorf("LLEN mylist after reload = %q", got)
	}
	if got := run(second, ctx2, "SCARD", "myset"); got != ":2\r\n" {
		t.Errorf("SCARD myset after reload = %q", got)
	}
	if got := run(second, ctx2, "ZSCORE", "myzset", "alice"); got != "$2\r\n42\r\n" {
		t.Errorf("ZSCORE myzset alice after reload = %q", got)
	}
}

func TestEnableRDBCorruptedFileReturnsError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "corrupt.rdb")
	if err := os.WriteFile(path, []byte("not-a-valid-rdb-file"), 0644); err != nil {
		t.Fatalf("write corrupt file: %v", err)
	}

	srv := NewServer()
	defer srv.Close()

	if err := srv.EnableRDB(path); err == nil {
		t.Fatalf("expected error loading corrupted RDB file, got nil")
	}
}
