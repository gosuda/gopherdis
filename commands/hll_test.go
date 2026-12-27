package commands

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gosuda/gopherdis/db"
	"github.com/gosuda/gopherdis/object"
)

func TestHLLCommands(t *testing.T) {
	database := db.NewShardedDB()
	ctx := &Context{DB: database}

	res := DefaultTable.Execute(ctx, [][]byte{[]byte("PFADD"), []byte("hll1"), []byte("a"), []byte("b"), []byte("c")})
	if string(res) != ":1\r\n" {
		t.Fatalf("expected :1 on first pfadd, got %q", res)
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("PFADD"), []byte("hll1"), []byte("a"), []byte("b"), []byte("c")})
	if string(res) != ":0\r\n" {
		t.Fatalf("expected :0 on duplicate pfadd, got %q", res)
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("PFCOUNT"), []byte("hll1")})
	if string(res) != ":3\r\n" {
		t.Fatalf("expected :3 on pfcount, got %q", res)
	}

	for i := range 1000 {
		DefaultTable.Execute(ctx, [][]byte{[]byte("PFADD"), []byte("hll2"), []byte(fmt.Sprintf("item_%d", i))})
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("PFCOUNT"), []byte("hll2")})
	if !strings.HasPrefix(string(res), ":") {
		t.Fatalf("expected integer reply, got %q", res)
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("PFCOUNT"), []byte("hll1"), []byte("hll2")})
	if !strings.HasPrefix(string(res), ":") {
		t.Fatalf("expected integer reply from multi pfcount, got %q", res)
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("PFMERGE"), []byte("hll_dest"), []byte("hll1"), []byte("hll2")})
	if string(res) != "+OK\r\n" {
		t.Fatalf("expected +OK on pfmerge, got %q", res)
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("PFCOUNT"), []byte("hll_dest")})
	if !strings.HasPrefix(string(res), ":") {
		t.Fatalf("expected integer reply on merged hll, got %q", res)
	}
}

func hllRetainedView(t *testing.T, database *db.ShardedDB, key string) []byte {
	t.Helper()
	obj, ok := database.Get(key)
	if !ok || obj == nil {
		t.Fatalf("expected key %q to exist", key)
	}
	return obj.Bytes()
}

func hllPaddedStoredValue(t *testing.T, database *db.ShardedDB, key string) []byte {
	t.Helper()
	raw := hllRetainedView(t, database, key)
	padded := make([]byte, len(raw)+2)
	copy(padded, raw)
	if err := database.Set(key, object.CreateRawStringObject(padded)); err != nil {
		t.Fatalf("expected padded value to store: %v", err)
	}
	return hllRetainedView(t, database, key)
}

func hllCountReply(t *testing.T, res []byte) int {
	t.Helper()
	n, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(string(res), ":")))
	if err != nil {
		t.Fatalf("expected integer reply, got %q (%v)", res, err)
	}
	return n
}

func TestPFAddDoesNotMutateRetainedValue(t *testing.T) {
	database := db.NewShardedDB()
	ctx := &Context{DB: database}

	DefaultTable.Execute(ctx, [][]byte{[]byte("PFADD"), []byte("h"), []byte("a"), []byte("b"), []byte("c")})
	retained := hllRetainedView(t, database, "h")
	snapshot := bytes.Clone(retained)
	if !database.SetExpire("h", 10*time.Second) {
		t.Fatalf("expected SetExpire to apply")
	}

	res := DefaultTable.Execute(ctx, [][]byte{[]byte("PFADD"), []byte("h"), []byte("d")})
	if string(res) != ":1\r\n" {
		t.Fatalf("expected :1 on pfadd of new element, got %q", res)
	}
	if !bytes.Equal(retained, snapshot) {
		t.Fatalf("retained value mutated by PFADD")
	}
	if got := hllCountReply(t, DefaultTable.Execute(ctx, [][]byte{[]byte("PFCOUNT"), []byte("h")})); got != 4 {
		t.Fatalf("expected pfcount 4 after PFADD, got %d", got)
	}
	if _, code := database.TTL("h"); code != 0 {
		t.Fatalf("expected TTL preserved after PFADD, got code %d", code)
	}
}

func TestPFCountOnPaddedStoredValueDoesNotMutateRetainedValue(t *testing.T) {
	database := db.NewShardedDB()
	ctx := &Context{DB: database}

	DefaultTable.Execute(ctx, [][]byte{[]byte("PFADD"), []byte("h1"), []byte("x"), []byte("y")})
	DefaultTable.Execute(ctx, [][]byte{[]byte("PFADD"), []byte("h2"), []byte("z")})
	retained1 := hllPaddedStoredValue(t, database, "h1")
	retained2 := hllPaddedStoredValue(t, database, "h2")
	snapshot1 := bytes.Clone(retained1)
	snapshot2 := bytes.Clone(retained2)

	if got := hllCountReply(t, DefaultTable.Execute(ctx, [][]byte{[]byte("PFCOUNT"), []byte("h1")})); got != 2 {
		t.Fatalf("expected pfcount 2, got %d", got)
	}
	if !bytes.Equal(retained1, snapshot1) {
		t.Fatalf("retained value mutated by single-key PFCOUNT")
	}

	if got := hllCountReply(t, DefaultTable.Execute(ctx, [][]byte{[]byte("PFCOUNT"), []byte("h1"), []byte("h2")})); got != 3 {
		t.Fatalf("expected multi-key pfcount 3, got %d", got)
	}
	if !bytes.Equal(retained1, snapshot1) || !bytes.Equal(retained2, snapshot2) {
		t.Fatalf("retained values mutated by multi-key PFCOUNT")
	}
}

func TestPFAddOnPaddedStoredValueDoesNotMutateRetainedValueAndPersists(t *testing.T) {
	database := db.NewShardedDB()
	ctx := &Context{DB: database}

	DefaultTable.Execute(ctx, [][]byte{[]byte("PFADD"), []byte("h"), []byte("x"), []byte("y")})
	retained := hllPaddedStoredValue(t, database, "h")
	snapshot := bytes.Clone(retained)

	argv := [][]byte{[]byte("PFADD"), []byte("h")}
	for i := range 20 {
		argv = append(argv, []byte(fmt.Sprintf("new_%d", i)))
	}
	res := DefaultTable.Execute(ctx, argv)
	if string(res) != ":1\r\n" {
		t.Fatalf("expected :1 on pfadd of new elements, got %q", res)
	}
	if !bytes.Equal(retained, snapshot) {
		t.Fatalf("retained value mutated by PFADD on padded stored value")
	}
	if got := hllCountReply(t, DefaultTable.Execute(ctx, [][]byte{[]byte("PFCOUNT"), []byte("h")})); got <= 2 {
		t.Fatalf("expected pfcount above 2 after PFADD persisted, got %d", got)
	}
}

func TestPFAddOnShortStoredValuePersistsUpdate(t *testing.T) {
	database := db.NewShardedDB()
	ctx := &Context{DB: database}

	DefaultTable.Execute(ctx, [][]byte{[]byte("SET"), []byte("bad"), []byte("short")})
	res := DefaultTable.Execute(ctx, [][]byte{[]byte("PFADD"), []byte("bad"), []byte("elem1")})
	if string(res) != ":1\r\n" {
		t.Fatalf("expected :1 on pfadd over short stored value, got %q", res)
	}
	if got := hllCountReply(t, DefaultTable.Execute(ctx, [][]byte{[]byte("PFCOUNT"), []byte("bad")})); got != 1 {
		t.Fatalf("expected pfcount 1 after PFADD over short stored value persisted, got %d", got)
	}
}
