package commands

import (
	"bytes"
	"fmt"
	"hash/fnv"
	"testing"
	"time"

	"github.com/gosuda/gopherdis/db"
)

func sameStripePair(t *testing.T) (string, string) {
	t.Helper()
	seen := make(map[uint32]string)
	for i := 0; i < 100000; i++ {
		key := fmt.Sprintf("stripe-%d", i)
		h := fnv.New32a()
		_, _ = h.Write([]byte(key))
		stripe := h.Sum32() % db.NumKeyLocks
		if prev, ok := seen[stripe]; ok && prev != key {
			return prev, key
		}
		seen[stripe] = key
	}
	t.Fatal("no colliding stripe pair found")
	return "", ""
}

func executeWithDeadline(t *testing.T, ctx *Context, argv [][]byte) []byte {
	t.Helper()
	done := make(chan []byte, 1)
	go func() {
		done <- DefaultTable.Execute(ctx, argv)
	}()
	select {
	case reply := <-done:
		return reply
	case <-time.After(5 * time.Second):
		t.Fatalf("command %q did not complete within deadline (deadlock)", argv[0])
		return nil
	}
}

func TestSameStripeTwoKeyCommandsComplete(t *testing.T) {
	src, dst := sameStripePair(t)
	if src == dst {
		t.Fatalf("stripe pair must be different keys, got %q twice", src)
	}
	for _, tc := range []struct {
		name    string
		prepare [][]byte
		run     [][]byte
		verify  func(t *testing.T, ctx *Context, reply []byte)
	}{
		{
			name:    "lmove",
			prepare: [][]byte{[]byte("RPUSH"), []byte(src), []byte("x")},
			run:     [][]byte{[]byte("LMOVE"), []byte(src), []byte(dst), []byte("LEFT"), []byte("LEFT")},
			verify: func(t *testing.T, ctx *Context, reply []byte) {
				if string(reply) != "$1\r\nx\r\n" {
					t.Fatalf("LMOVE reply = %q, want moved element", reply)
				}
				if got := DefaultTable.Execute(ctx, [][]byte{[]byte("LRANGE"), []byte(dst), []byte("0"), []byte("-1")}); string(got) != "*1\r\n$1\r\nx\r\n" {
					t.Fatalf("destination list = %q, want [x]", got)
				}
				if got := DefaultTable.Execute(ctx, [][]byte{[]byte("LLEN"), []byte(src)}); string(got) != ":0\r\n" {
					t.Fatalf("source length = %q, want 0", got)
				}
			},
		},
		{
			name:    "smove",
			prepare: [][]byte{[]byte("SADD"), []byte(src), []byte("m")},
			run:     [][]byte{[]byte("SMOVE"), []byte(src), []byte(dst), []byte("m")},
			verify: func(t *testing.T, ctx *Context, reply []byte) {
				if string(reply) != ":1\r\n" {
					t.Fatalf("SMOVE reply = %q, want :1", reply)
				}
				if got := DefaultTable.Execute(ctx, [][]byte{[]byte("SISMEMBER"), []byte(dst), []byte("m")}); string(got) != ":1\r\n" {
					t.Fatalf("destination membership = %q, want :1", got)
				}
			},
		},
		{
			name:    "rename",
			prepare: [][]byte{[]byte("SET"), []byte(src), []byte("v")},
			run:     [][]byte{[]byte("RENAME"), []byte(src), []byte(dst)},
			verify: func(t *testing.T, ctx *Context, reply []byte) {
				if string(reply) != "+OK\r\n" {
					t.Fatalf("RENAME reply = %q, want +OK", reply)
				}
				if got := DefaultTable.Execute(ctx, [][]byte{[]byte("GET"), []byte(dst)}); string(got) != "$1\r\nv\r\n" {
					t.Fatalf("destination value = %q, want v", got)
				}
				if got := DefaultTable.Execute(ctx, [][]byte{[]byte("GET"), []byte(src)}); string(got) != "$-1\r\n" {
					t.Fatalf("source value = %q, want missing", got)
				}
			},
		},
		{
			name:    "copy",
			prepare: [][]byte{[]byte("SET"), []byte(src), []byte("v")},
			run:     [][]byte{[]byte("COPY"), []byte(src), []byte(dst)},
			verify: func(t *testing.T, ctx *Context, reply []byte) {
				if string(reply) != ":1\r\n" {
					t.Fatalf("COPY reply = %q, want :1", reply)
				}
				if got := DefaultTable.Execute(ctx, [][]byte{[]byte("GET"), []byte(dst)}); string(got) != "$1\r\nv\r\n" {
					t.Fatalf("destination value = %q, want v", got)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.NewShardedDB()
			ctx := &Context{DB: database}
			DefaultTable.Execute(ctx, tc.prepare)
			reply := executeWithDeadline(t, ctx, tc.run)
			tc.verify(t, ctx, reply)
		})
	}
}

func TestSameKeyTwoKeyCommandsPreserved(t *testing.T) {
	database := db.NewShardedDB()
	ctx := &Context{DB: database}

	DefaultTable.Execute(ctx, [][]byte{[]byte("RPUSH"), []byte("list"), []byte("a"), []byte("b"), []byte("c")})
	if reply := executeWithDeadline(t, ctx, [][]byte{[]byte("LMOVE"), []byte("list"), []byte("list"), []byte("LEFT"), []byte("RIGHT")}); string(reply) != "$1\r\na\r\n" {
		t.Fatalf("same-key LMOVE reply = %q, want a", reply)
	}
	if got := DefaultTable.Execute(ctx, [][]byte{[]byte("LRANGE"), []byte("list"), []byte("0"), []byte("-1")}); string(got) != "*3\r\n$1\r\nb\r\n$1\r\nc\r\n$1\r\na\r\n" {
		t.Fatalf("same-key LMOVE result = %q, want [b c a]", got)
	}

	DefaultTable.Execute(ctx, [][]byte{[]byte("SADD"), []byte("set"), []byte("m"), []byte("n")})
	if reply := executeWithDeadline(t, ctx, [][]byte{[]byte("SMOVE"), []byte("set"), []byte("set"), []byte("m")}); string(reply) != ":1\r\n" {
		t.Fatalf("same-key SMOVE reply = %q, want :1", reply)
	}
	if got := DefaultTable.Execute(ctx, [][]byte{[]byte("SISMEMBER"), []byte("set"), []byte("m")}); string(got) != ":1\r\n" {
		t.Fatalf("same-key SMOVE membership = %q, want :1", got)
	}
	if got := DefaultTable.Execute(ctx, [][]byte{[]byte("SCARD"), []byte("set")}); string(got) != ":2\r\n" {
		t.Fatalf("same-key SMOVE cardinality = %q, want :2", got)
	}

	if reply := executeWithDeadline(t, ctx, [][]byte{[]byte("RENAME"), []byte("list"), []byte("list")}); string(reply) != "+OK\r\n" {
		t.Fatalf("same-key RENAME reply = %q, want +OK", reply)
	}
	if reply := executeWithDeadline(t, ctx, [][]byte{[]byte("RENAMENX"), []byte("list"), []byte("list")}); string(reply) != ":0\r\n" {
		t.Fatalf("same-key RENAMENX reply = %q, want :0", reply)
	}
	if reply := executeWithDeadline(t, ctx, [][]byte{[]byte("RENAME"), []byte("missing"), []byte("missing")}); !bytes.HasPrefix(reply, []byte("-")) || !bytes.Contains(reply, []byte("no such key")) {
		t.Fatalf("same-key RENAME missing reply = %q, want no such key error", reply)
	}
	if reply := executeWithDeadline(t, ctx, [][]byte{[]byte("COPY"), []byte("list"), []byte("list")}); !bytes.HasPrefix(reply, []byte("-")) || !bytes.Contains(reply, []byte("same")) {
		t.Fatalf("same-key COPY reply = %q, want same-object error", reply)
	}
}

func TestOpposedTwoKeyCommandsComplete(t *testing.T) {
	for _, op := range []struct{ add, move, count string }{
		{"RPUSH", "LMOVE", "LLEN"},
		{"SADD", "SMOVE", "SCARD"},
	} {
		t.Run(op.move, func(t *testing.T) {
			database := db.NewShardedDB()
			setup := &Context{DB: database}
			for _, key := range []string{"left", "right"} {
				args := [][]byte{[]byte(op.add), []byte(key)}
				for i := range 20 {
					args = append(args, []byte(fmt.Sprintf("%s-%d", key, i)))
				}
				if reply := DefaultTable.Execute(setup, args); string(reply) != ":20\r\n" {
					t.Fatalf("setup %s: %q", key, reply)
				}
			}
			done := make(chan error, 2)
			go moveBackAndForth(database, op.move, [2]string{"left", "right"}, done)
			go moveBackAndForth(database, op.move, [2]string{"right", "left"}, done)
			for range 2 {
				select {
				case err := <-done:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("opposite directions blocked each other")
				}
			}
			for _, key := range []string{"left", "right"} {
				if got := DefaultTable.Execute(setup, [][]byte{[]byte(op.count), []byte(key)}); string(got) != ":20\r\n" {
					t.Fatalf("%s did not conserve the elements of %s: %q", op.move, key, got)
				}
			}
		})
	}
}

func moveBackAndForth(database *db.ShardedDB, op string, keys [2]string, done chan<- error) {
	ctx := &Context{DB: database}
	for i := range 100 {
		tail := [][]byte{[]byte("LEFT"), []byte("RIGHT")}
		if op == "SMOVE" {
			tail = [][]byte{[]byte(fmt.Sprintf("%s-%d", keys[0], i%20))}
		}
		for j := range keys {
			argv := append([][]byte{[]byte(op), []byte(keys[j]), []byte(keys[1-j])}, tail...)
			reply := DefaultTable.Execute(ctx, argv)
			if len(reply) == 0 || reply[0] == '-' || op == "SMOVE" && string(reply) != ":1\r\n" {
				done <- fmt.Errorf("%s: unexpected reply %q", op, reply)
				return
			}
		}
	}
	done <- nil
}

func TestWatchedDestinationMutationsAbortExec(t *testing.T) {
	for _, tc := range []struct {
		name    string
		prepare [][][]byte
		mutate  [][]byte
		want    []byte
	}{
		{
			name: "lmove into existing list",
			prepare: [][][]byte{
				{[]byte("RPUSH"), []byte("src"), []byte("x")},
				{[]byte("RPUSH"), []byte("dst"), []byte("d0")},
			},
			mutate: [][]byte{[]byte("LMOVE"), []byte("src"), []byte("dst"), []byte("RIGHT"), []byte("RIGHT")},
			want:   []byte("*-1\r\n"),
		},
		{
			name: "smove into existing set",
			prepare: [][][]byte{
				{[]byte("SADD"), []byte("src"), []byte("m")},
				{[]byte("SADD"), []byte("dst"), []byte("d0")},
			},
			mutate: [][]byte{[]byte("SMOVE"), []byte("src"), []byte("dst"), []byte("m")},
			want:   []byte("*-1\r\n"),
		},
		{
			name: "smove missing member is not a mutation",
			prepare: [][][]byte{
				{[]byte("SADD"), []byte("src"), []byte("other")},
				{[]byte("SADD"), []byte("dst"), []byte("d0")},
			},
			mutate: [][]byte{[]byte("SMOVE"), []byte("src"), []byte("dst"), []byte("absent")},
			want:   nil,
		},
		{
			name: "smove member already in destination is not a mutation",
			prepare: [][][]byte{
				{[]byte("SADD"), []byte("src"), []byte("m")},
				{[]byte("SADD"), []byte("dst"), []byte("m")},
			},
			mutate: [][]byte{[]byte("SMOVE"), []byte("src"), []byte("dst"), []byte("m")},
			want:   nil,
		},
		{
			name: "lmove missing source is not a mutation",
			prepare: [][][]byte{
				{[]byte("RPUSH"), []byte("dst"), []byte("d0")},
			},
			mutate: [][]byte{[]byte("LMOVE"), []byte("src"), []byte("dst"), []byte("RIGHT"), []byte("RIGHT")},
			want:   nil,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.NewShardedDB()
			watcher := &Context{DB: database, Tx: NewTxState()}
			other := &Context{DB: database}
			for _, cmd := range tc.prepare {
				DefaultTable.Execute(other, cmd)
			}
			DefaultTable.Execute(watcher, [][]byte{[]byte("WATCH"), []byte("dst")})
			DefaultTable.Execute(other, tc.mutate)
			DefaultTable.Execute(watcher, [][]byte{[]byte("MULTI")})
			DefaultTable.Execute(watcher, [][]byte{[]byte("GET"), []byte("dst")})
			res := DefaultTable.Execute(watcher, [][]byte{[]byte("EXEC")})
			if tc.want != nil {
				if !bytes.Equal(res, tc.want) {
					t.Fatalf("EXEC should abort after %s, got %q", tc.name, res)
				}
			} else if bytes.Equal(res, []byte("*-1\r\n")) {
				t.Fatalf("EXEC should commit after no-op %s, got %q", tc.name, res)
			}
		})
	}
}

func TestEvictionAbortsExec(t *testing.T) {
	database := db.NewShardedDB()
	database.SetEvictionPolicy(db.AllKeysRandom)
	watcher := &Context{DB: database, Tx: NewTxState()}
	other := &Context{DB: database}

	DefaultTable.Execute(other, [][]byte{[]byte("SET"), []byte("victim"), []byte("v")})
	DefaultTable.Execute(watcher, [][]byte{[]byte("WATCH"), []byte("victim")})

	database.SetMaxMemory(1)
	evicted := false
	for range 50 {
		DefaultTable.Execute(other, [][]byte{[]byte("SET"), []byte("trigger"), []byte("x")})
		if got := DefaultTable.Execute(other, [][]byte{[]byte("EXISTS"), []byte("victim")}); string(got) == ":0\r\n" {
			evicted = true
			break
		}
	}
	if !evicted {
		t.Fatal("watched key was not evicted under memory pressure")
	}

	DefaultTable.Execute(watcher, [][]byte{[]byte("MULTI")})
	DefaultTable.Execute(watcher, [][]byte{[]byte("GET"), []byte("victim")})
	if res := DefaultTable.Execute(watcher, [][]byte{[]byte("EXEC")}); !bytes.Equal(res, []byte("*-1\r\n")) {
		t.Fatalf("EXEC should abort after eviction of watched key, got %q", res)
	}
}
