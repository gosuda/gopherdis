package commands

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/gosuda/gopherdis/datastruct/intset"
	"github.com/gosuda/gopherdis/datastruct/listpack"
	"github.com/gosuda/gopherdis/object"
)

func encSnapTTL(t *testing.T, ctx *Context, key string) {
	t.Helper()
	got := run(t, ctx, "TTL", key)
	n, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(got, ":")))
	if err != nil || n <= 0 || n > 1000 {
		t.Fatalf("TTL %s = %q, want a live TTL carried over from EXPIRE 1000", key, got)
	}
}

func encSnapHash(t *testing.T, ctx *Context, key string, obj *object.Robj) map[string]string {
	t.Helper()
	v, errReply := newHashView(ctx, key, obj)
	if errReply != nil {
		t.Fatalf("snapshot is not a hash: %s", errReply)
	}
	out := map[string]string{}
	v.ForEach(func(f string, val []byte) {
		out[f] = string(val)
	})
	if v.Len() != len(out) {
		t.Fatalf("snapshot hash Len = %d, fields = %v", v.Len(), out)
	}
	return out
}

func TestEncodingSnapshotHashSurvivesMutationAndPromotion(t *testing.T) {
	ctx := newCtx()
	if got := run(t, ctx, "HSET", "h", "f1", "v1", "f2", "v2"); got != ":2\r\n" {
		t.Fatalf("HSET = %q, want :2", got)
	}
	if got := run(t, ctx, "EXPIRE", "h", "1000"); got != ":1\r\n" {
		t.Fatalf("EXPIRE = %q, want :1", got)
	}
	oldObj, ok := ctx.DB.Get("h")
	if !ok || oldObj.Encoding != object.OBJ_ENCODING_LISTPACK {
		t.Fatalf("captured object = %v, want a listpack hash", oldObj)
	}

	if got := run(t, ctx, "HSET", "h", "f1", "w1"); got != ":0\r\n" {
		t.Fatalf("same-length HSET replace = %q, want :0", got)
	}
	if got := run(t, ctx, "HSET", "h", "f3", "v3"); got != ":1\r\n" {
		t.Fatalf("HSET new field = %q, want :1", got)
	}
	if got := run(t, ctx, "HDEL", "h", "f2"); got != ":1\r\n" {
		t.Fatalf("HDEL = %q, want :1", got)
	}
	if got := run(t, ctx, "HGET", "h", "f1"); got != "$2\r\nw1\r\n" {
		t.Fatalf("current HGET f1 = %q, want w1", got)
	}

	assertSnapshot := func() {
		if oldObj.Encoding != object.OBJ_ENCODING_LISTPACK {
			t.Fatalf("old object encoding changed to %v", oldObj.Encoding)
		}
		if _, isLP := oldObj.Ptr.(*listpack.Listpack); !isLP {
			t.Fatalf("old object payload changed to %T", oldObj.Ptr)
		}
		got := encSnapHash(t, ctx, "h", oldObj)
		want := map[string]string{"f1": "v1", "f2": "v2"}
		if len(got) != len(want) || got["f1"] != want["f1"] || got["f2"] != want["f2"] {
			t.Fatalf("snapshot hash = %v, want %v", got, want)
		}
	}
	assertSnapshot()

	big := strings.Repeat("x", 100)
	if got := run(t, ctx, "HSET", "h", "big", big); got != ":1\r\n" {
		t.Fatalf("promoting HSET = %q, want :1", got)
	}
	if got := run(t, ctx, "OBJECT", "ENCODING", "h"); !strings.Contains(got, "hashtable") {
		t.Fatalf("promoted encoding = %q, want hashtable", got)
	}
	if got := run(t, ctx, "HLEN", "h"); got != ":3\r\n" {
		t.Fatalf("HLEN after promotion = %q, want :3", got)
	}
	if got := run(t, ctx, "HGET", "h", "big"); !strings.Contains(got, big) {
		t.Fatalf("promoted value lost: %q", got)
	}
	encSnapTTL(t, ctx, "h")
	assertSnapshot()
}

func TestEncodingSnapshotListSurvivesMutationAndPromotion(t *testing.T) {
	ctx := newCtx()
	if got := run(t, ctx, "RPUSH", "l", "a", "b", "c"); got != ":3\r\n" {
		t.Fatalf("RPUSH = %q, want :3", got)
	}
	if got := run(t, ctx, "EXPIRE", "l", "1000"); got != ":1\r\n" {
		t.Fatalf("EXPIRE = %q, want :1", got)
	}
	oldObj, ok := ctx.DB.Get("l")
	if !ok || oldObj.Encoding != object.OBJ_ENCODING_LISTPACK {
		t.Fatalf("captured object = %v, want a listpack list", oldObj)
	}

	if got := run(t, ctx, "LPUSH", "l", "z"); got != ":4\r\n" {
		t.Fatalf("LPUSH = %q, want :4", got)
	}
	if got := run(t, ctx, "RPUSH", "l", "d"); got != ":5\r\n" {
		t.Fatalf("RPUSH = %q, want :5", got)
	}
	if got := run(t, ctx, "LSET", "l", "1", "A"); got != "+OK\r\n" {
		t.Fatalf("same-length LSET = %q, want +OK", got)
	}
	if got := run(t, ctx, "LPOP", "l"); got != "$1\r\nz\r\n" {
		t.Fatalf("LPOP = %q, want z", got)
	}
	if got := run(t, ctx, "RPOP", "l"); got != "$1\r\nd\r\n" {
		t.Fatalf("RPOP = %q, want d", got)
	}
	if got := run(t, ctx, "LRANGE", "l", "0", "-1"); !strings.Contains(got, "A\r\n$1\r\nb\r\n$1\r\nc") {
		t.Fatalf("current LRANGE = %q, want A b c", got)
	}

	assertSnapshot := func() {
		if oldObj.Encoding != object.OBJ_ENCODING_LISTPACK {
			t.Fatalf("old object encoding changed to %v", oldObj.Encoding)
		}
		if _, isLP := oldObj.Ptr.(*listpack.Listpack); !isLP {
			t.Fatalf("old object payload changed to %T", oldObj.Ptr)
		}
		v, errReply := newListView(ctx, "l", oldObj)
		if errReply != nil {
			t.Fatalf("snapshot is not a list: %s", errReply)
		}
		all := v.All()
		want := []string{"a", "b", "c"}
		if len(all) != len(want) {
			t.Fatalf("snapshot list = %q, want %v", all, want)
		}
		for i := range want {
			if string(all[i]) != want[i] {
				t.Fatalf("snapshot list = %q, want %v", all, want)
			}
		}
	}
	assertSnapshot()

	big := strings.Repeat("x", 100)
	if got := run(t, ctx, "RPUSH", "l", big); got != ":4\r\n" {
		t.Fatalf("promoting RPUSH = %q, want :4", got)
	}
	if got := run(t, ctx, "OBJECT", "ENCODING", "l"); !strings.Contains(got, "quicklist") {
		t.Fatalf("promoted encoding = %q, want quicklist", got)
	}
	if got := run(t, ctx, "LINDEX", "l", "3"); !strings.Contains(got, big) {
		t.Fatalf("promoted element lost: %q", got)
	}
	encSnapTTL(t, ctx, "l")
	assertSnapshot()
}

func TestEncodingSnapshotSetSurvivesMutationAcrossEncodings(t *testing.T) {
	ctx := newCtx()
	if got := run(t, ctx, "SADD", "s", "1", "2", "3"); got != ":3\r\n" {
		t.Fatalf("SADD = %q, want :3", got)
	}
	if got := run(t, ctx, "EXPIRE", "s", "1000"); got != ":1\r\n" {
		t.Fatalf("EXPIRE = %q, want :1", got)
	}
	oldInt, ok := ctx.DB.Get("s")
	if !ok || oldInt.Encoding != object.OBJ_ENCODING_INTSET {
		t.Fatalf("captured object = %v, want an intset set", oldInt)
	}

	if got := run(t, ctx, "SADD", "s", "4"); got != ":1\r\n" {
		t.Fatalf("SADD intset member = %q, want :1", got)
	}
	if got := run(t, ctx, "SREM", "s", "1"); got != ":1\r\n" {
		t.Fatalf("SREM intset member = %q, want :1", got)
	}
	if got := run(t, ctx, "SCARD", "s"); got != ":3\r\n" {
		t.Fatalf("current SCARD = %q, want :3", got)
	}

	assertIntSnapshot := func() {
		if oldInt.Encoding != object.OBJ_ENCODING_INTSET {
			t.Fatalf("old intset encoding changed to %v", oldInt.Encoding)
		}
		if _, isIS := oldInt.Ptr.(*intset.IntSet); !isIS {
			t.Fatalf("old intset payload changed to %T", oldInt.Ptr)
		}
		v, errReply := newSetView(ctx, "s", oldInt)
		if errReply != nil {
			t.Fatalf("snapshot is not a set: %s", errReply)
		}
		members := v.Members()
		slices.Sort(members)
		if strings.Join(members, ",") != "1,2,3" {
			t.Fatalf("intset snapshot = %v, want [1 2 3]", members)
		}
	}
	assertIntSnapshot()

	if got := run(t, ctx, "SADD", "s", "abc"); got != ":1\r\n" {
		t.Fatalf("SADD converting member = %q, want :1", got)
	}
	if got := run(t, ctx, "OBJECT", "ENCODING", "s"); !strings.Contains(got, "listpack") {
		t.Fatalf("converted encoding = %q, want listpack", got)
	}
	oldLP, ok := ctx.DB.Get("s")
	if !ok || oldLP.Encoding != object.OBJ_ENCODING_LISTPACK {
		t.Fatalf("captured listpack object = %v", oldLP)
	}
	if got := run(t, ctx, "SADD", "s", "def"); got != ":1\r\n" {
		t.Fatalf("SADD listpack member = %q, want :1", got)
	}
	if got := run(t, ctx, "SREM", "s", "2"); got != ":1\r\n" {
		t.Fatalf("SREM listpack member = %q, want :1", got)
	}

	assertLPSnapshot := func() {
		if oldLP.Encoding != object.OBJ_ENCODING_LISTPACK {
			t.Fatalf("old listpack encoding changed to %v", oldLP.Encoding)
		}
		v, errReply := newSetView(ctx, "s", oldLP)
		if errReply != nil {
			t.Fatalf("snapshot is not a set: %s", errReply)
		}
		members := v.Members()
		slices.Sort(members)
		if strings.Join(members, ",") != "2,3,4,abc" {
			t.Fatalf("listpack snapshot = %v, want [2 3 4 abc]", members)
		}
	}
	assertLPSnapshot()
	assertIntSnapshot()

	if got := run(t, ctx, "SADD", "s", strings.Repeat("x", 100)); got != ":1\r\n" {
		t.Fatalf("promoting SADD = %q, want :1", got)
	}
	if got := run(t, ctx, "OBJECT", "ENCODING", "s"); !strings.Contains(got, "hashtable") {
		t.Fatalf("promoted encoding = %q, want hashtable", got)
	}
	if got := run(t, ctx, "SCARD", "s"); got != ":5\r\n" {
		t.Fatalf("SCARD after promotion = %q, want :5", got)
	}
	encSnapTTL(t, ctx, "s")
	assertLPSnapshot()
	assertIntSnapshot()
}

func TestEncodingSnapshotZSetSurvivesMutationAndPromotion(t *testing.T) {
	ctx := newCtx()
	if got := run(t, ctx, "ZADD", "z", "1", "a", "2", "b"); got != ":2\r\n" {
		t.Fatalf("ZADD = %q, want :2", got)
	}
	if got := run(t, ctx, "EXPIRE", "z", "1000"); got != ":1\r\n" {
		t.Fatalf("EXPIRE = %q, want :1", got)
	}
	oldObj, ok := ctx.DB.Get("z")
	if !ok || oldObj.Encoding != object.OBJ_ENCODING_LISTPACK {
		t.Fatalf("captured object = %v, want a listpack zset", oldObj)
	}

	if got := run(t, ctx, "ZADD", "z", "3", "c"); got != ":1\r\n" {
		t.Fatalf("ZADD new member = %q, want :1", got)
	}
	run(t, ctx, "ZADD", "z", "9", "a")
	if got := run(t, ctx, "ZREM", "z", "b"); got != ":1\r\n" {
		t.Fatalf("ZREM = %q, want :1", got)
	}
	if got := run(t, ctx, "ZSCORE", "z", "a"); !strings.Contains(got, "9") {
		t.Fatalf("current ZSCORE a = %q, want 9", got)
	}
	if got := run(t, ctx, "ZSCORE", "z", "b"); !strings.Contains(got, "$-1") {
		t.Fatalf("current ZSCORE b = %q, want missing", got)
	}
	if got := run(t, ctx, "ZRANGE", "z", "0", "-1"); !strings.Contains(got, "c\r\n$1\r\na") {
		t.Fatalf("current ZRANGE = %q, want c a", got)
	}

	assertSnapshot := func() {
		if oldObj.Encoding != object.OBJ_ENCODING_LISTPACK {
			t.Fatalf("old object encoding changed to %v", oldObj.Encoding)
		}
		if _, isLP := oldObj.Ptr.(*listpack.Listpack); !isLP {
			t.Fatalf("old object payload changed to %T", oldObj.Ptr)
		}
		v, errReply := newZsetView(ctx, "z", oldObj)
		if errReply != nil {
			t.Fatalf("snapshot is not a zset: %s", errReply)
		}
		if v.Len() != 2 {
			t.Fatalf("snapshot zset Len = %d, want 2", v.Len())
		}
		if score, found := v.Score("a"); !found || score != 1 {
			t.Fatalf("snapshot ZSCORE a = %v, %v, want 1, true", score, found)
		}
		if score, found := v.Score("b"); !found || score != 2 {
			t.Fatalf("snapshot ZSCORE b = %v, %v, want 2, true", score, found)
		}
		if _, found := v.Score("c"); found {
			t.Fatalf("snapshot zset gained member c from a later write")
		}
	}
	assertSnapshot()

	if got := run(t, ctx, "ZADD", "z", "5", strings.Repeat("x", 100)); got != ":1\r\n" {
		t.Fatalf("promoting ZADD = %q, want :1", got)
	}
	if got := run(t, ctx, "OBJECT", "ENCODING", "z"); !strings.Contains(got, "skiplist") {
		t.Fatalf("promoted encoding = %q, want skiplist", got)
	}
	encSnapTTL(t, ctx, "z")
	assertSnapshot()
}

func TestLegacyHashAndSetReadsDoNotTransitionStorage(t *testing.T) {
	ctx := newCtx()

	legacyHash := &object.Robj{
		Type:     object.OBJ_HASH,
		Encoding: object.OBJ_ENCODING_HT,
		Ptr:      map[string][]byte{"f": []byte("v")},
	}
	if err := ctx.DB.Set("lh", legacyHash); err != nil {
		t.Fatalf("seed legacy hash: %v", err)
	}
	if got := run(t, ctx, "HGET", "lh", "f"); got != "$1\r\nv\r\n" {
		t.Fatalf("legacy HGET = %q, want v", got)
	}
	if got := run(t, ctx, "HLEN", "lh"); got != ":1\r\n" {
		t.Fatalf("legacy HLEN = %q, want :1", got)
	}
	stored, ok := ctx.DB.Get("lh")
	if !ok || stored != legacyHash {
		t.Fatalf("a read replaced the stored legacy hash object")
	}
	if m, isMap := legacyHash.Ptr.(map[string][]byte); !isMap || len(m) != 1 || string(m["f"]) != "v" {
		t.Fatalf("legacy hash payload changed on read: %T %v", legacyHash.Ptr, legacyHash.Ptr)
	}
	if got := run(t, ctx, "HSET", "lh", "g", "w"); got != ":1\r\n" {
		t.Fatalf("legacy HSET = %q, want :1", got)
	}
	if got := run(t, ctx, "HGET", "lh", "f"); got != "$1\r\nv\r\n" {
		t.Fatalf("legacy hash lost f after write: %q", got)
	}
	if got := run(t, ctx, "HGET", "lh", "g"); got != "$1\r\nw\r\n" {
		t.Fatalf("legacy HSET did not land: %q", got)
	}
	if m, isMap := legacyHash.Ptr.(map[string][]byte); !isMap || len(m) != 1 {
		t.Fatalf("write mutated the old legacy hash object: %T %v", legacyHash.Ptr, legacyHash.Ptr)
	}

	legacySet := &object.Robj{
		Type:     object.OBJ_SET,
		Encoding: object.OBJ_ENCODING_HT,
		Ptr:      map[string]struct{}{"m": {}},
	}
	if err := ctx.DB.Set("ls", legacySet); err != nil {
		t.Fatalf("seed legacy set: %v", err)
	}
	if got := run(t, ctx, "SISMEMBER", "ls", "m"); got != ":1\r\n" {
		t.Fatalf("legacy SISMEMBER = %q, want :1", got)
	}
	if got := run(t, ctx, "SCARD", "ls"); got != ":1\r\n" {
		t.Fatalf("legacy SCARD = %q, want :1", got)
	}
	stored, ok = ctx.DB.Get("ls")
	if !ok || stored != legacySet {
		t.Fatalf("a read replaced the stored legacy set object")
	}
	if m, isMap := legacySet.Ptr.(map[string]struct{}); !isMap || len(m) != 1 {
		t.Fatalf("legacy set payload changed on read: %T %v", legacySet.Ptr, legacySet.Ptr)
	}
	if got := run(t, ctx, "SADD", "ls", "n"); got != ":1\r\n" {
		t.Fatalf("legacy SADD = %q, want :1", got)
	}
	if got := run(t, ctx, "SISMEMBER", "ls", "m"); got != ":1\r\n" {
		t.Fatalf("legacy set lost m after write: %q", got)
	}
	if got := run(t, ctx, "SISMEMBER", "ls", "n"); got != ":1\r\n" {
		t.Fatalf("legacy SADD did not land: %q", got)
	}
	if m, isMap := legacySet.Ptr.(map[string]struct{}); !isMap || len(m) != 1 {
		t.Fatalf("write mutated the old legacy set object: %T %v", legacySet.Ptr, legacySet.Ptr)
	}
}

func TestCompactEncodingsSurviveConcurrentReadersAndWriters(t *testing.T) {
	ctx := newCtx()
	database := ctx.DB
	run(t, ctx, "HSET", "h", "f", "aaaa")

	exec := func(args ...string) string {
		argv := make([][]byte, len(args))
		for i, a := range args {
			argv[i] = []byte(a)
		}
		return string(DefaultTable.Execute(&Context{DB: database}, argv))
	}

	const rounds = 200
	errs := make(chan string, 64)
	report := func(format string, args ...any) {
		select {
		case errs <- fmt.Sprintf(format, args...):
		default:
		}
	}

	var wg sync.WaitGroup
	writer := func(fn func()) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range rounds {
				fn()
			}
		}()
	}
	writer(func() {
		for _, v := range []string{"aaaa", "bbbb"} {
			if got := exec("HSET", "h", "f", v); got != ":0\r\n" && got != ":1\r\n" {
				report("HSET h = %q", got)
			}
		}
	})
	writer(func() {
		exec("RPUSH", "l", "x")
		exec("LPOP", "l")
	})
	writer(func() {
		exec("SADD", "s", "m1")
		exec("SREM", "s", "m1")
	})
	writer(func() {
		exec("ZADD", "z", "1", "m")
		exec("ZREM", "z", "m")
	})

	reader := func(fn func()) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range rounds * 2 {
				fn()
			}
		}()
	}
	reader(func() {
		got := exec("HGET", "h", "f")
		if got != "$4\r\naaaa\r\n" && got != "$4\r\nbbbb\r\n" {
			report("concurrent HGET = %q, want aaaa or bbbb", got)
		}
	})
	reader(func() {
		got := exec("LINDEX", "l", "0")
		if got != "$-1\r\n" && got != "$1\r\nx\r\n" {
			report("concurrent LINDEX = %q, want missing or x", got)
		}
	})
	reader(func() {
		got := exec("SISMEMBER", "s", "m1")
		if got != ":0\r\n" && got != ":1\r\n" {
			report("concurrent SISMEMBER = %q, want 0 or 1", got)
		}
	})
	reader(func() {
		got := exec("ZSCORE", "z", "m")
		if got != "$-1\r\n" && !strings.Contains(got, "1") {
			report("concurrent ZSCORE = %q, want missing or 1", got)
		}
	})
	wg.Wait()
	close(errs)
	for msg := range errs {
		t.Error(msg)
	}
}
