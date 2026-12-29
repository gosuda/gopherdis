package commands

import (
	"strings"
	"testing"

	"github.com/gosuda/gopherdis/db"
	"github.com/gosuda/gopherdis/scripting"
)

func TestScriptCommands(t *testing.T) {
	database := db.NewShardedDB()
	eng := scripting.NewEngine()
	ctx := &Context{
		DB:        database,
		Scripting: eng,
	}

	// 1. EVAL with multiple keys and args
	res := DefaultTable.Execute(ctx, [][]byte{
		[]byte("EVAL"),
		[]byte("return {KEYS[1], KEYS[2], ARGV[1], ARGV[2]}"),
		[]byte("2"),
		[]byte("k1"), []byte("k2"),
		[]byte("a1"), []byte("a2"),
	})
	if string(res) != "*4\r\n$2\r\nk1\r\n$2\r\nk2\r\n$2\r\na1\r\n$2\r\na2\r\n" {
		t.Fatalf("EVAL table return mismatch: %q", res)
	}

	// 2. EVAL with redis.call SET
	res = DefaultTable.Execute(ctx, [][]byte{
		[]byte("EVAL"),
		[]byte("return redis.call('SET', KEYS[1], ARGV[1])"),
		[]byte("1"),
		[]byte("lua_key"),
		[]byte("lua_val"),
	})
	if string(res) != "+OK\r\n" {
		t.Fatalf("expected +OK on redis.call SET, got %q", res)
	}

	// 3. Verify key was set in DB
	val, ok := database.Get("lua_key")
	if !ok || val.String() != "lua_val" {
		t.Fatalf("key was not set in DB by Lua: %v", val)
	}

	// 4. SCRIPT LOAD
	scriptGet := "return redis.call('GET', KEYS[1])"
	res = DefaultTable.Execute(ctx, [][]byte{
		[]byte("SCRIPT"), []byte("LOAD"), []byte(scriptGet),
	})
	if !strings.HasPrefix(string(res), "$40\r\n") {
		t.Fatalf("expected 40-char SHA1 from SCRIPT LOAD, got %q", res)
	}
	sha1Str := strings.TrimSpace(strings.Split(string(res), "\r\n")[1])

	// 5. SCRIPT EXISTS
	res = DefaultTable.Execute(ctx, [][]byte{
		[]byte("SCRIPT"), []byte("EXISTS"), []byte(sha1Str),
	})
	if string(res) != "*1\r\n:1\r\n" {
		t.Fatalf("expected [1] from SCRIPT EXISTS, got %q", res)
	}

	// 6. EVALSHA
	res = DefaultTable.Execute(ctx, [][]byte{
		[]byte("EVALSHA"), []byte(sha1Str), []byte("1"), []byte("lua_key"),
	})
	if string(res) != "$7\r\nlua_val\r\n" {
		t.Fatalf("expected lua_val from EVALSHA, got %q", res)
	}

	// 7. SCRIPT FLUSH and verify NOSCRIPT error
	res = DefaultTable.Execute(ctx, [][]byte{
		[]byte("SCRIPT"), []byte("FLUSH"),
	})
	if string(res) != "+OK\r\n" {
		t.Fatalf("expected +OK on SCRIPT FLUSH, got %q", res)
	}

	res = DefaultTable.Execute(ctx, [][]byte{
		[]byte("EVALSHA"), []byte(sha1Str), []byte("1"), []byte("lua_key"),
	})
	if !strings.HasPrefix(string(res), "-NOSCRIPT") {
		t.Fatalf("expected -NOSCRIPT error after SCRIPT FLUSH, got %q", res)
	}
}

type mockScriptAOF struct {
	cmds [][]string
}

func (m *mockScriptAOF) Feed(argv [][]byte) error {
	row := make([]string, len(argv))
	for i, a := range argv {
		row[i] = string(a)
	}
	m.cmds = append(m.cmds, row)
	return nil
}

type mockScriptRepl struct {
	cmds [][]string
}

func (m *mockScriptRepl) FeedCommand(argv [][]byte) {
	row := make([]string, len(argv))
	for i, a := range argv {
		row[i] = string(a)
	}
	m.cmds = append(m.cmds, row)
}

func (m *mockScriptRepl) ReplicaOf(host string, port int) {}
func (m *mockScriptRepl) Role() string                    { return "master" }

func TestScriptCallVsPCallErrors(t *testing.T) {
	database := db.NewShardedDB()
	eng := scripting.NewEngine()
	defer eng.Close()
	ctx := &Context{
		DB:        database,
		Scripting: eng,
	}

	DefaultTable.Execute(ctx, [][]byte{[]byte("SET"), []byte("s"), []byte("hello")})

	// redis.call should abort the script with a single-line RESP error.
	res := DefaultTable.Execute(ctx, [][]byte{
		[]byte("EVAL"),
		[]byte(`redis.call("LPUSH", KEYS[1], "a"); redis.call("SET", "after", "1"); return "ok"`),
		[]byte("1"),
		[]byte("s"),
	})
	if !strings.HasPrefix(string(res), "-ERR") || !strings.Contains(string(res), "WRONGTYPE") {
		t.Fatalf("expected -ERR ... WRONGTYPE reply, got %q", res)
	}
	body := strings.TrimSuffix(string(res), "\r\n")
	if strings.ContainsAny(body, "\r\n") {
		t.Fatalf("RESP error reply contains embedded newline: %q", res)
	}
	if _, ok := database.Get("after"); ok {
		t.Fatal("expected redis.call error to abort script before SET")
	}

	// redis.pcall should catch the error and return {err = ...}.
	res = DefaultTable.Execute(ctx, [][]byte{
		[]byte("EVAL"),
		[]byte(`local r = redis.pcall("LPUSH", KEYS[1], "a"); redis.call("SET", "after", "1"); return r.err`),
		[]byte("1"),
		[]byte("s"),
	})
	if !strings.Contains(string(res), "WRONGTYPE") {
		t.Fatalf("expected WRONGTYPE bulk string from redis.pcall, got %q", res)
	}
	if val, ok := database.Get("after"); !ok || val.String() != "1" {
		t.Fatalf("expected key 'after' to be set after redis.pcall, got ok=%v val=%v", ok, val)
	}
}

func TestScriptNoDuplicatePropagation(t *testing.T) {
	database := db.NewShardedDB()
	eng := scripting.NewEngine()
	defer eng.Close()

	aof := &mockScriptAOF{}
	repl := &mockScriptRepl{}
	ctx := &Context{
		DB:          database,
		Scripting:   eng,
		AOF:         aof,
		Replication: repl,
	}

	script := `redis.call("SET", KEYS[1], ARGV[1]); redis.call("INCR", KEYS[2]); return "done"`

	// 1. EVAL should propagate only the inner SET and INCR, never EVAL itself.
	res := DefaultTable.Execute(ctx, [][]byte{
		[]byte("EVAL"), []byte(script), []byte("2"), []byte("k1"), []byte("cnt"), []byte("v1"),
	})
	if string(res) != "$4\r\ndone\r\n" {
		t.Fatalf("unexpected EVAL reply: %q", res)
	}

	assertCmds := func(label string, got [][]string, want [][]string) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s: got %d commands %v, want %d %v", label, len(got), got, len(want), want)
		}
		for i := range want {
			if strings.Join(got[i], " ") != strings.Join(want[i], " ") {
				t.Fatalf("%s[%d]: got %v, want %v", label, i, got[i], want[i])
			}
		}
	}

	wantEval := [][]string{
		{"SET", "k1", "v1"},
		{"INCR", "cnt"},
	}
	assertCmds("EVAL AOF", aof.cmds, wantEval)
	assertCmds("EVAL Repl", repl.cmds, wantEval)

	// 2. EVALSHA should likewise propagate only inner writes, never EVALSHA itself.
	aof.cmds = nil
	repl.cmds = nil
	loadRes := DefaultTable.Execute(ctx, [][]byte{[]byte("SCRIPT"), []byte("LOAD"), []byte(script)})
	sha := strings.TrimSpace(strings.Split(string(loadRes), "\r\n")[1])

	res = DefaultTable.Execute(ctx, [][]byte{
		[]byte("EVALSHA"), []byte(sha), []byte("2"), []byte("k1"), []byte("cnt"), []byte("v2"),
	})
	if string(res) != "$4\r\ndone\r\n" {
		t.Fatalf("unexpected EVALSHA reply: %q", res)
	}
	wantEvalSHA := [][]string{
		{"SET", "k1", "v2"},
		{"INCR", "cnt"},
	}
	assertCmds("EVALSHA AOF", aof.cmds, wantEvalSHA)
	assertCmds("EVALSHA Repl", repl.cmds, wantEvalSHA)

	// 3. Script whose last inner command uses ctx.Propagate (e.g. SPOP -> DEL on last member)
	// must not propagate that effect a second time when EVAL returns.
	DefaultTable.Execute(ctx, [][]byte{[]byte("SADD"), []byte("myset"), []byte("m1")})
	aof.cmds = nil
	repl.cmds = nil

	res = DefaultTable.Execute(ctx, [][]byte{
		[]byte("EVAL"), []byte(`return redis.call("SPOP", KEYS[1])`), []byte("1"), []byte("myset"),
	})
	if string(res) != "$2\r\nm1\r\n" {
		t.Fatalf("unexpected SPOP EVAL reply: %q", res)
	}
	wantSpop := [][]string{
		{"DEL", "myset"},
	}
	assertCmds("SPOP EVAL AOF", aof.cmds, wantSpop)
	assertCmds("SPOP EVAL Repl", repl.cmds, wantSpop)
}
