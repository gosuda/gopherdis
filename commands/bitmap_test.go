package commands

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/gosuda/gopherdis/db"
)

func TestBitmapCommands(t *testing.T) {
	database := db.NewShardedDB()
	ctx := &Context{DB: database}

	res := DefaultTable.Execute(ctx, [][]byte{[]byte("SETBIT"), []byte("bm"), []byte("7"), []byte("1")})
	if string(res) != ":0\r\n" {
		t.Fatalf("expected :0 on first setbit, got %q", res)
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("GETBIT"), []byte("bm"), []byte("7")})
	if string(res) != ":1\r\n" {
		t.Fatalf("expected :1, got %q", res)
	}
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("GETBIT"), []byte("bm"), []byte("6")})
	if string(res) != ":0\r\n" {
		t.Fatalf("expected :0, got %q", res)
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("SETBIT"), []byte("bm"), []byte("0"), []byte("1")})
	if string(res) != ":0\r\n" {
		t.Fatalf("expected :0, got %q", res)
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("BITCOUNT"), []byte("bm")})
	if string(res) != ":2\r\n" {
		t.Fatalf("expected :2, got %q", res)
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("BITPOS"), []byte("bm"), []byte("1")})
	if string(res) != ":0\r\n" {
		t.Fatalf("expected :0, got %q", res)
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("BITOP"), []byte("NOT"), []byte("bm_not"), []byte("bm")})
	if string(res) != ":1\r\n" {
		t.Fatalf("expected :1 length from BITOP, got %q", res)
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("BITCOUNT"), []byte("bm_not")})
	if string(res) != ":6\r\n" {
		t.Fatalf("expected :6 for bm_not, got %q", res)
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("GET"), []byte("bm")})
	if !strings.Contains(string(res), "$1\r\n") {
		t.Fatalf("expected raw 1-byte bulk string, got %q", res)
	}
}

func bitmapRetainedView(t *testing.T, database *db.ShardedDB, key string) []byte {
	t.Helper()
	obj, ok := database.Get(key)
	if !ok || obj == nil {
		t.Fatalf("expected key %q to exist", key)
	}
	return obj.Bytes()
}

func TestSetBitSameLengthWriteDoesNotMutateRetainedValue(t *testing.T) {
	database := db.NewShardedDB()
	ctx := &Context{DB: database}

	DefaultTable.Execute(ctx, [][]byte{[]byte("SETBIT"), []byte("bm"), []byte("7"), []byte("1")})
	retained := bitmapRetainedView(t, database, "bm")
	if !database.SetExpire("bm", 10*time.Second) {
		t.Fatalf("expected SetExpire to apply")
	}

	res := DefaultTable.Execute(ctx, [][]byte{[]byte("SETBIT"), []byte("bm"), []byte("7"), []byte("0")})
	if string(res) != ":1\r\n" {
		t.Fatalf("expected :1 old bit, got %q", res)
	}
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("SETBIT"), []byte("bm"), []byte("6"), []byte("1")})
	if string(res) != ":0\r\n" {
		t.Fatalf("expected :0 old bit, got %q", res)
	}

	if !bytes.Equal(retained, []byte{0x01}) {
		t.Fatalf("retained value mutated by same-length SETBIT: got %v, want [1]", retained)
	}
	if got := bitmapRetainedView(t, database, "bm"); !bytes.Equal(got, []byte{0x02}) {
		t.Fatalf("expected new value [2], got %v", got)
	}
	if _, code := database.TTL("bm"); code != 0 {
		t.Fatalf("expected TTL preserved after SETBIT, got code %d", code)
	}
}

func TestSetBitGrowthWriteDoesNotMutateRetainedValue(t *testing.T) {
	database := db.NewShardedDB()
	ctx := &Context{DB: database}

	DefaultTable.Execute(ctx, [][]byte{[]byte("SETBIT"), []byte("bm"), []byte("0"), []byte("1")})
	retained := bitmapRetainedView(t, database, "bm")
	retainedFull := retained[:cap(retained)]
	retainedFullSnapshot := make([]byte, len(retainedFull))
	copy(retainedFullSnapshot, retainedFull)

	res := DefaultTable.Execute(ctx, [][]byte{[]byte("SETBIT"), []byte("bm"), []byte("15"), []byte("1")})
	if string(res) != ":0\r\n" {
		t.Fatalf("expected :0 old bit, got %q", res)
	}

	if !bytes.Equal(retained, []byte{0x80}) {
		t.Fatalf("retained value mutated by growing SETBIT: got %v, want [128]", retained)
	}
	if !bytes.Equal(retainedFull, retainedFullSnapshot) {
		t.Fatalf("retained full-capacity view mutated by growing SETBIT: got %v, want %v", retainedFull, retainedFullSnapshot)
	}
	if got := bitmapRetainedView(t, database, "bm"); !bytes.Equal(got, []byte{0x80, 0x01}) {
		t.Fatalf("expected new value [128 1], got %v", got)
	}
}

func TestBitopMultiSourceDoesNotMutateRetainedValues(t *testing.T) {
	database := db.NewShardedDB()
	ctx := &Context{DB: database}

	for _, argv := range [][][]byte{
		{[]byte("SETBIT"), []byte("ka"), []byte("0"), []byte("1")},
		{[]byte("SETBIT"), []byte("ka"), []byte("7"), []byte("1")},
		{[]byte("SETBIT"), []byte("kb"), []byte("1"), []byte("1")},
		{[]byte("SETBIT"), []byte("kb"), []byte("7"), []byte("1")},
	} {
		DefaultTable.Execute(ctx, argv)
	}
	retainedA := bitmapRetainedView(t, database, "ka")
	retainedB := bitmapRetainedView(t, database, "kb")

	res := DefaultTable.Execute(ctx, [][]byte{[]byte("BITOP"), []byte("AND"), []byte("dest"), []byte("ka"), []byte("kb")})
	if string(res) != ":1\r\n" {
		t.Fatalf("expected :1 from BITOP AND, got %q", res)
	}
	if got := bitmapRetainedView(t, database, "dest"); !bytes.Equal(got, []byte{0x01}) {
		t.Fatalf("expected BITOP AND dest [1], got %v", got)
	}
	if !bytes.Equal(retainedA, []byte{0x81}) || !bytes.Equal(retainedB, []byte{0x41}) {
		t.Fatalf("retained sources mutated by BITOP: ka=%v kb=%v", retainedA, retainedB)
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("BITOP"), []byte("OR"), []byte("ka"), []byte("ka"), []byte("kb")})
	if string(res) != ":1\r\n" {
		t.Fatalf("expected :1 from BITOP OR with dest as source, got %q", res)
	}
	if got := bitmapRetainedView(t, database, "ka"); !bytes.Equal(got, []byte{0xc1}) {
		t.Fatalf("expected BITOP OR dest-as-source [193], got %v", got)
	}
	if !bytes.Equal(retainedA, []byte{0x81}) || !bytes.Equal(retainedB, []byte{0x41}) {
		t.Fatalf("retained sources mutated by dest-as-source BITOP: ka=%v kb=%v", retainedA, retainedB)
	}
}
