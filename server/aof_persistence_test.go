package server

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/gosuda/gopherdis/aof"
	"github.com/gosuda/gopherdis/commands"
	"github.com/gosuda/gopherdis/object"
)

// TestEnableAOFRoundTrip covers the persistence path end to end: a server with
// AOF enabled must replay its file into a fresh instance with the values intact.
//
// The fixtures are the shapes that actually break naive serialization: a sorted
// set whose member is a JSON blob containing spaces and quotes, a hash with
// multi-byte field values, and a plain string.
func TestEnableAOFRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")

	member := `{"name":"평석의 달인","stage":5}`

	first := NewServer()
	if err := first.EnableAOF(path, aof.FsyncAlways); err != nil {
		t.Fatalf("EnableAOF: %v", err)
	}
	ctx := &commands.Context{DB: first.DB, AOF: first.AOF}

	run := func(args ...string) []byte {
		argv := make([][]byte, len(args))
		for i, a := range args {
			argv[i] = []byte(a)
		}
		return first.Commands.Execute(ctx, argv)
	}

	run("ZADD", "ranking:global", "57847", member)
	run("HSET", "account:평석의 달인", "passwordHash", "deadbeef", "name", "평석의 달인")
	run("SET", "plain", "hello")
	run("RPUSH", "mylist", "a", "b")
	run("SADD", "myset", "x", "y")

	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	second := NewServer()
	if err := second.EnableAOF(path, aof.FsyncAlways); err != nil {
		t.Fatalf("EnableAOF on reload: %v", err)
	}
	defer second.Close()

	if got := second.DB.Len(); got != 5 {
		t.Fatalf("reloaded key count = %d, want 5", got)
	}

	obj, ok := second.DB.Get("plain")
	if !ok || string(obj.Bytes()) != "hello" {
		t.Errorf("plain string did not survive: ok=%v obj=%v", ok, obj)
	}

	ctx2 := &commands.Context{DB: second.DB}
	reply := func(args ...string) string {
		argv := make([][]byte, len(args))
		for i, a := range args {
			argv[i] = []byte(a)
		}
		return string(second.Commands.Execute(ctx2, argv))
	}

	if got := reply("ZSCORE", "ranking:global", member); got != "$5\r\n57847\r\n" {
		t.Errorf("ZSCORE after reload = %q", got)
	}
	if got := reply("HGET", "account:평석의 달인", "passwordHash"); got != "$8\r\ndeadbeef\r\n" {
		t.Errorf("HGET after reload = %q", got)
	}
	if got := reply("LLEN", "mylist"); got != ":2\r\n" {
		t.Errorf("LLEN after reload = %q", got)
	}
	if got := reply("SCARD", "myset"); got != ":2\r\n" {
		t.Errorf("SCARD after reload = %q", got)
	}

	if o, ok := second.DB.Get("myset"); ok && o.Type != object.OBJ_SET {
		t.Errorf("myset reloaded with type %v", o.Type)
	}
}

func TestEnableAOFRewritePreservesStreamOnReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")

	first := NewServer()
	if err := first.EnableAOF(path, aof.FsyncAlways); err != nil {
		t.Fatalf("EnableAOF: %v", err)
	}
	ctx := &commands.Context{DB: first.DB, AOF: first.AOF}

	run := func(args ...string) []byte {
		argv := make([][]byte, len(args))
		for i, a := range args {
			argv[i] = []byte(a)
		}
		reply := first.Commands.Execute(ctx, argv)
		if len(reply) == 0 || reply[0] == '-' {
			t.Fatalf("setup %q: %q", args, reply)
		}
		return reply
	}

	run("XADD", "s", "1000-0", "f", "v")
	run("XADD", "s", "1000-1", "f", "v")
	run("XADD", "s", "1000-2", "f", "v")
	run("XDEL", "s", "1000-1")
	run("XGROUP", "CREATE", "s", "g1", "0-0")
	run("XREADGROUP", "GROUP", "g1", "alice", "COUNT", "1", "STREAMS", "s", ">")
	run("XSETID", "s", "2000-0", "ENTRIESADDED", "10", "MAXDELETEDID", "1500-0")
	run("XADD", "drained", "1000-0", "f", "v")
	run("XTRIM", "drained", "MAXLEN", "0")

	if err := first.aof.Rewrite(first.DB); err != nil {
		t.Fatalf("Rewrite: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	second := NewServer()
	if err := second.EnableAOF(path, aof.FsyncAlways); err != nil {
		t.Fatalf("EnableAOF on reload: %v", err)
	}
	defer second.Close()

	ctx2 := &commands.Context{DB: second.DB, AOF: second.AOF}
	reply := func(args ...string) string {
		argv := make([][]byte, len(args))
		for i, a := range args {
			argv[i] = []byte(a)
		}
		return string(second.Commands.Execute(ctx2, argv))
	}

	if got := reply("EXISTS", "drained"); got != ":1\r\n" {
		t.Errorf("EXISTS drained after rewrite = %q, want %q", got, ":1\r\n")
	}
	if got := reply("XLEN", "s"); got != ":2\r\n" {
		t.Errorf("XLEN s after rewrite = %q, want %q", got, ":2\r\n")
	}

	info := reply("XINFO", "STREAM", "s")
	if !strings.Contains(info, "entries-added") || !strings.Contains(info, ":10") {
		t.Errorf("XINFO STREAM s after rewrite missing entries-added :10: %q", info)
	}
	if !strings.Contains(info, "max-deleted") || !strings.Contains(info, "1500-0") {
		t.Errorf("XINFO STREAM s after rewrite missing max-deleted 1500-0: %q", info)
	}

	pending := reply("XPENDING", "s", "g1", "-", "+", "10")
	if !strings.Contains(pending, "alice") || !strings.Contains(pending, "1000-0") {
		t.Errorf("XPENDING s g1 after rewrite = %q, want alice/1000-0", pending)
	}

	if got := reply("XADD", "drained", "1000-0", "f", "v"); !strings.HasPrefix(got, "-") {
		t.Errorf("XADD drained 1000-0 after rewrite = %q, want error", got)
	}
	if got := reply("XADD", "drained", "1000-1", "f", "v"); strings.HasPrefix(got, "-") || !strings.Contains(got, "1000-1") {
		t.Errorf("XADD drained 1000-1 after rewrite = %q, want success", got)
	}
}
