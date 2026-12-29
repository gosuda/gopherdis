package commands

import (
	"bytes"
	"strconv"
	"strings"
	"testing"

	"github.com/gosuda/gopherdis/db"
)

func exec(t *testing.T, ctx *Context, args ...string) []byte {
	t.Helper()
	argv := make([][]byte, len(args))
	for i, a := range args {
		argv[i] = []byte(a)
	}
	return DefaultTable.Execute(ctx, argv)
}

// TestObjectEncodingMatchesRedis covers the encodings the official
// unit/type/incr suite asserts on.
func TestObjectEncodingMatchesRedis(t *testing.T) {
	ctx := &Context{DB: db.NewShardedDB()}

	for _, tc := range []struct {
		value string
		want  string
	}{
		{"1", "int"},
		{"-9223372036854775808", "int"},
		{"012", "embstr"},                 // leading zero does not round-trip as an int
		{"+1", "embstr"},                  // nor does an explicit plus
		{" 1", "embstr"},                  // nor does surrounding space
		{"9223372036854775808", "embstr"}, // one past int64 max
		{"hello", "embstr"},
		{"0123456789012345678901234567890123456789012345", "raw"}, // 46 chars
	} {
		exec(t, ctx, "SET", "k", tc.value)
		got := exec(t, ctx, "OBJECT", "ENCODING", "k")
		if !bytes.Contains(got, []byte(tc.want)) {
			t.Errorf("SET %q then OBJECT ENCODING: want %s, got %q", tc.value, tc.want, got)
		}
	}

	// INCR must move a value to int encoding, and the value must survive.
	exec(t, ctx, "SET", "n", "1")
	exec(t, ctx, "INCR", "n")
	if got := exec(t, ctx, "OBJECT", "ENCODING", "n"); !bytes.Contains(got, []byte("int")) {
		t.Errorf("after INCR want int encoding, got %q", got)
	}
	if got := exec(t, ctx, "GET", "n"); !bytes.Contains(got, []byte("2")) {
		t.Errorf("after INCR want 2, got %q", got)
	}

	if got := exec(t, ctx, "OBJECT", "REFCOUNT", "n"); !bytes.Equal(got, []byte(":1\r\n")) {
		t.Errorf("OBJECT REFCOUNT: want :1, got %q", got)
	}
	if got := exec(t, ctx, "OBJECT", "ENCODING", "missing"); !bytes.HasPrefix(got, []byte("-ERR no such key")) {
		t.Errorf("OBJECT on a missing key: want no such key, got %q", got)
	}
}

func TestIncrbyfloat(t *testing.T) {
	ctx := &Context{DB: db.NewShardedDB()}

	if got := exec(t, ctx, "INCRBYFLOAT", "f", "10.5"); !bytes.Contains(got, []byte("10.5")) {
		t.Fatalf("want 10.5, got %q", got)
	}
	if got := exec(t, ctx, "INCRBYFLOAT", "f", "0.1"); !bytes.Contains(got, []byte("10.6")) {
		t.Fatalf("want 10.6, got %q", got)
	}
	// Redis renders the result without an exponent and without trailing zeros.
	exec(t, ctx, "SET", "e", "3.0")
	if got := exec(t, ctx, "INCRBYFLOAT", "e", "1.000000000000000005"); !bytes.Contains(got, []byte("4")) {
		t.Fatalf("want 4, got %q", got)
	}
	// An infinite increment is parsed, then rejected on the result.
	exec(t, ctx, "SET", "i", "10.5")
	if got := exec(t, ctx, "INCRBYFLOAT", "i", "+inf"); !bytes.Contains(got, []byte("would produce")) {
		t.Fatalf("want a 'would produce NaN or Infinity' error, got %q", got)
	}
	exec(t, ctx, "SET", "s", " 11")
	if got := exec(t, ctx, "INCRBYFLOAT", "s", "1"); !bytes.Contains(got, []byte("not a valid float")) {
		t.Fatalf("a value with spaces must be rejected, got %q", got)
	}
	exec(t, ctx, "RPUSH", "l", "x")
	if got := exec(t, ctx, "INCRBYFLOAT", "l", "1"); !bytes.HasPrefix(got, []byte("-WRONGTYPE")) {
		t.Fatalf("want WRONGTYPE, got %q", got)
	}
}

func TestSetrangeGetrange(t *testing.T) {
	ctx := &Context{DB: db.NewShardedDB()}

	// An empty value against a missing key must not create the key.
	if got := exec(t, ctx, "SETRANGE", "nope", "0", ""); !bytes.Equal(got, []byte(":0\r\n")) {
		t.Fatalf("want :0, got %q", got)
	}
	if n := ctx.DB.Len(); n != 0 {
		t.Fatalf("SETRANGE with an empty value created a key: DBSIZE=%d", n)
	}

	// Writing past the end zero-pads.
	if got := exec(t, ctx, "SETRANGE", "k", "5", "hello"); !bytes.Equal(got, []byte(":10\r\n")) {
		t.Fatalf("want :10, got %q", got)
	}
	if got := exec(t, ctx, "GET", "k"); !bytes.Contains(got, []byte("\x00\x00\x00\x00\x00hello")) {
		t.Fatalf("want zero padding, got %q", got)
	}
	if got := exec(t, ctx, "SETRANGE", "k", "-1", "x"); !bytes.Contains(got, []byte("offset is out of range")) {
		t.Fatalf("want an offset error, got %q", got)
	}

	exec(t, ctx, "SET", "g", "This is a string")
	for _, tc := range []struct{ start, end, want string }{
		{"0", "3", "This"},
		{"-3", "-1", "ing"},
		{"0", "-1", "This is a string"},
		{"10", "100", "string"},
	} {
		got := exec(t, ctx, "GETRANGE", "g", tc.start, tc.end)
		if !bytes.Contains(got, []byte(tc.want)) {
			t.Errorf("GETRANGE g %s %s: want %q, got %q", tc.start, tc.end, tc.want, got)
		}
	}
	if got := exec(t, ctx, "GETRANGE", "missing", "0", "-1"); !bytes.Equal(got, []byte("$0\r\n\r\n")) {
		t.Errorf("GETRANGE on a missing key: want an empty bulk, got %q", got)
	}
}

func TestFunctionStub(t *testing.T) {
	ctx := &Context{DB: db.NewShardedDB()}

	// The official suite calls FUNCTION FLUSH during bootstrap.
	if got := exec(t, ctx, "FUNCTION", "FLUSH"); !bytes.Equal(got, []byte("+OK\r\n")) {
		t.Fatalf("FUNCTION FLUSH: want +OK, got %q", got)
	}
	if got := exec(t, ctx, "FUNCTION", "LIST"); !bytes.Equal(got, []byte("*0\r\n")) {
		t.Fatalf("FUNCTION LIST: want an empty array, got %q", got)
	}
	if got := exec(t, ctx, "FUNCTION", "LOAD", "x"); !bytes.HasPrefix(got, []byte("-ERR ")) {
		t.Fatalf("FUNCTION LOAD must report that it is unsupported, got %q", got)
	}
}

func parseIntReply(t *testing.T, reply []byte) int64 {
	t.Helper()
	s := string(reply)
	if !strings.HasPrefix(s, ":") || !strings.HasSuffix(s, "\r\n") {
		t.Fatalf("expected integer reply, got %q", s)
	}
	v, err := strconv.ParseInt(s[1:len(s)-2], 10, 64)
	if err != nil {
		t.Fatalf("invalid integer reply %q: %v", s, err)
	}
	return v
}

func TestCompatWrongTypeArityAndEdgeCases(t *testing.T) {
	ctx := &Context{DB: db.NewShardedDB()}

	// Seed keys of every type.
	exec(t, ctx, "SET", "k_str", "hello")
	exec(t, ctx, "HSET", "k_hash", "f", "v")
	exec(t, ctx, "RPUSH", "k_list", "a")
	exec(t, ctx, "SADD", "k_set", "m")
	exec(t, ctx, "ZADD", "k_zset", "1", "m")
	exec(t, ctx, "XADD", "k_stream", "1-0", "f", "v")

	// WRONGTYPE matrix
	wrongTypeCmds := [][]string{
		{"HSET", "k_str", "f", "v"},
		{"HGET", "k_str", "f"},
		{"LPUSH", "k_str", "a"},
		{"LPUSHX", "k_str", "a"},
		{"SADD", "k_str", "m"},
		{"SINTER", "k_str", "k_set"},
		{"ZADD", "k_str", "1", "m"},
		{"ZRANGEBYSCORE", "k_str", "-inf", "+inf"},
		{"XADD", "k_str", "1-0", "f", "v"},
		{"XLEN", "k_str"},
		{"GET", "k_hash"},
		{"GET", "k_list"},
		{"GET", "k_set"},
		{"GET", "k_zset"},
		{"GET", "k_stream"},
	}
	for _, cmd := range wrongTypeCmds {
		if got := exec(t, ctx, cmd...); !bytes.HasPrefix(got, []byte("-WRONGTYPE")) {
			t.Errorf("%v: want WRONGTYPE, got %q", cmd, got)
		}
	}

	// Wrong arity
	arityCmds := [][]string{
		{"GET"},
		{"SET", "only_key"},
		{"HGET", "k_hash"},
		{"ZADD", "k_zset"},
		{"LPUSH", "k_list"},
		{"XADD", "k_stream", "1-0"},
	}
	for _, cmd := range arityCmds {
		if got := exec(t, ctx, cmd...); !bytes.Contains(got, []byte("wrong number of arguments")) {
			t.Errorf("%v: want wrong number of arguments error, got %q", cmd, got)
		}
	}

	// Out-of-range offsets & negative indices
	if got := exec(t, ctx, "SETRANGE", "k_str", "-1", "x"); !bytes.Contains(got, []byte("offset is out of range")) {
		t.Errorf("SETRANGE negative offset: got %q", got)
	}
	if got := exec(t, ctx, "GETRANGE", "k_str", "100", "200"); !bytes.Equal(got, []byte("$0\r\n\r\n")) {
		t.Errorf("GETRANGE past end: want empty bulk, got %q", got)
	}
	if got := exec(t, ctx, "GETRANGE", "k_str", "3", "1"); !bytes.Equal(got, []byte("$0\r\n\r\n")) {
		t.Errorf("GETRANGE inverted range: want empty bulk, got %q", got)
	}
	if got := exec(t, ctx, "LSET", "missing_list", "0", "x"); !bytes.Contains(got, []byte("no such key")) {
		t.Errorf("LSET missing key: got %q", got)
	}
	if got := exec(t, ctx, "LSET", "k_list", "5", "x"); !bytes.Contains(got, []byte("index out of range")) {
		t.Errorf("LSET out of range positive: got %q", got)
	}
	if got := exec(t, ctx, "LSET", "k_list", "-5", "x"); !bytes.Contains(got, []byte("index out of range")) {
		t.Errorf("LSET out of range negative: got %q", got)
	}
	if got := exec(t, ctx, "LINDEX", "k_list", "99"); !bytes.Equal(got, []byte("$-1\r\n")) {
		t.Errorf("LINDEX out of range: want nil bulk, got %q", got)
	}
	if got := exec(t, ctx, "LRANGE", "k_list", "5", "2"); !bytes.Equal(got, []byte("*0\r\n")) {
		t.Errorf("LRANGE inverted: want empty array, got %q", got)
	}

	// Empty collections auto-deletion
	exec(t, ctx, "HDEL", "k_hash", "f")
	if got := exec(t, ctx, "EXISTS", "k_hash"); !bytes.Equal(got, []byte(":0\r\n")) {
		t.Errorf("empty hash not auto-deleted: EXISTS=%q", got)
	}
	exec(t, ctx, "LPOP", "k_list")
	if got := exec(t, ctx, "EXISTS", "k_list"); !bytes.Equal(got, []byte(":0\r\n")) {
		t.Errorf("empty list not auto-deleted: EXISTS=%q", got)
	}
	exec(t, ctx, "SREM", "k_set", "m")
	if got := exec(t, ctx, "EXISTS", "k_set"); !bytes.Equal(got, []byte(":0\r\n")) {
		t.Errorf("empty set not auto-deleted: EXISTS=%q", got)
	}
	exec(t, ctx, "ZREM", "k_zset", "m")
	if got := exec(t, ctx, "EXISTS", "k_zset"); !bytes.Equal(got, []byte(":0\r\n")) {
		t.Errorf("empty zset not auto-deleted: EXISTS=%q", got)
	}
}

func TestCompatHashListSetZSetOps(t *testing.T) {
	ctx := &Context{DB: db.NewShardedDB()}

	// Hash: HINCRBYFLOAT, HKEYS, HVALS, HGETALL
	exec(t, ctx, "HSET", "h1", "score", "10")
	if got := exec(t, ctx, "HINCRBYFLOAT", "h1", "score", "2.5"); !bytes.Equal(got, []byte("$4\r\n12.5\r\n")) {
		t.Fatalf("HINCRBYFLOAT: want 12.5, got %q", got)
	}
	if got := exec(t, ctx, "HINCRBYFLOAT", "h1", "score", "-0.5"); !bytes.Equal(got, []byte("$2\r\n12\r\n")) {
		t.Fatalf("HINCRBYFLOAT negative: want 12, got %q", got)
	}
	exec(t, ctx, "HSET", "h1", "bad", "not_a_float")
	if got := exec(t, ctx, "HINCRBYFLOAT", "h1", "bad", "1"); !bytes.Contains(got, []byte("hash value is not a float")) {
		t.Fatalf("HINCRBYFLOAT invalid: got %q", got)
	}
	exec(t, ctx, "HDEL", "h1", "bad")
	if got := exec(t, ctx, "HKEYS", "h1"); !bytes.Equal(got, []byte("*1\r\n$5\r\nscore\r\n")) {
		t.Fatalf("HKEYS: got %q", got)
	}
	if got := exec(t, ctx, "HVALS", "h1"); !bytes.Equal(got, []byte("*1\r\n$2\r\n12\r\n")) {
		t.Fatalf("HVALS: got %q", got)
	}
	if got := exec(t, ctx, "HGETALL", "h1"); !bytes.Equal(got, []byte("*2\r\n$5\r\nscore\r\n$2\r\n12\r\n")) {
		t.Fatalf("HGETALL: got %q", got)
	}
	if got := exec(t, ctx, "HGETALL", "missing_h"); !bytes.Equal(got, []byte("*0\r\n")) {
		t.Fatalf("HGETALL missing: got %q", got)
	}

	// List: LPUSHX, RPUSHX, LSET, LREM
	if got := exec(t, ctx, "LPUSHX", "missing_l", "a"); !bytes.Equal(got, []byte(":0\r\n")) {
		t.Fatalf("LPUSHX missing: want :0, got %q", got)
	}
	if got := exec(t, ctx, "RPUSHX", "missing_l", "a"); !bytes.Equal(got, []byte(":0\r\n")) {
		t.Fatalf("RPUSHX missing: want :0, got %q", got)
	}
	exec(t, ctx, "RPUSH", "l1", "a", "b", "a", "c", "a")
	if got := exec(t, ctx, "LPUSHX", "l1", "head"); !bytes.Equal(got, []byte(":6\r\n")) {
		t.Fatalf("LPUSHX existing: want :6, got %q", got)
	}
	if got := exec(t, ctx, "RPUSHX", "l1", "tail"); !bytes.Equal(got, []byte(":7\r\n")) {
		t.Fatalf("RPUSHX existing: want :7, got %q", got)
	}
	if got := exec(t, ctx, "LSET", "l1", "-1", "TAIL"); !bytes.Equal(got, []byte("+OK\r\n")) {
		t.Fatalf("LSET -1: got %q", got)
	}
	if got := exec(t, ctx, "LREM", "l1", "1", "a"); !bytes.Equal(got, []byte(":1\r\n")) {
		t.Fatalf("LREM 1 a: got %q", got)
	}
	if got := exec(t, ctx, "LREM", "l1", "-1", "a"); !bytes.Equal(got, []byte(":1\r\n")) {
		t.Fatalf("LREM -1 a: got %q", got)
	}
	if got := exec(t, ctx, "LRANGE", "l1", "0", "-1"); !bytes.Equal(got, []byte("*5\r\n$4\r\nhead\r\n$1\r\nb\r\n$1\r\na\r\n$1\r\nc\r\n$4\r\nTAIL\r\n")) {
		t.Fatalf("LRANGE after LREM: got %q", got)
	}
	// Removing all elements via LREM auto-deletes the key.
	exec(t, ctx, "RPUSH", "l_empty", "x", "x")
	if got := exec(t, ctx, "LREM", "l_empty", "0", "x"); !bytes.Equal(got, []byte(":2\r\n")) {
		t.Fatalf("LREM 0 x: got %q", got)
	}
	if got := exec(t, ctx, "EXISTS", "l_empty"); !bytes.Equal(got, []byte(":0\r\n")) {
		t.Fatalf("LREM emptying list did not delete key: %q", got)
	}

	// Set: SINTER, SUNION, SDIFF
	exec(t, ctx, "SADD", "s1", "a", "b")
	exec(t, ctx, "SADD", "s2", "b", "c")
	if got := exec(t, ctx, "SINTER", "s1", "s2"); !bytes.Equal(got, []byte("*1\r\n$1\r\nb\r\n")) {
		t.Fatalf("SINTER: got %q", got)
	}
	if got := exec(t, ctx, "SDIFF", "s1", "s2"); !bytes.Equal(got, []byte("*1\r\n$1\r\na\r\n")) {
		t.Fatalf("SDIFF s1 s2: got %q", got)
	}
	if got := exec(t, ctx, "SDIFF", "s2", "s1"); !bytes.Equal(got, []byte("*1\r\n$1\r\nc\r\n")) {
		t.Fatalf("SDIFF s2 s1: got %q", got)
	}
	if got := exec(t, ctx, "SINTER", "s1", "missing_set"); !bytes.Equal(got, []byte("*0\r\n")) {
		t.Fatalf("SINTER with missing set: got %q", got)
	}
	exec(t, ctx, "SADD", "s3", "x")
	exec(t, ctx, "SADD", "s4", "x")
	if got := exec(t, ctx, "SUNION", "s3", "s4"); !bytes.Equal(got, []byte("*1\r\n$1\r\nx\r\n")) {
		t.Fatalf("SUNION: got %q", got)
	}

	// ZSet: ZRANGEBYSCORE, ZPOPMIN, ZPOPMAX, ZREMRANGEBYRANK
	exec(t, ctx, "ZADD", "z1", "10", "a", "20", "b", "30", "c", "40", "d", "50", "e")
	if got := exec(t, ctx, "ZRANGEBYSCORE", "z1", "(10", "(40"); !bytes.Equal(got, []byte("*2\r\n$1\r\nb\r\n$1\r\nc\r\n")) {
		t.Fatalf("ZRANGEBYSCORE exclusive: got %q", got)
	}
	if got := exec(t, ctx, "ZRANGEBYSCORE", "z1", "-inf", "+inf", "LIMIT", "1", "2"); !bytes.Equal(got, []byte("*2\r\n$1\r\nb\r\n$1\r\nc\r\n")) {
		t.Fatalf("ZRANGEBYSCORE LIMIT: got %q", got)
	}
	if got := exec(t, ctx, "ZRANGEBYSCORE", "z1", "20", "30", "WITHSCORES"); !bytes.Equal(got, []byte("*4\r\n$1\r\nb\r\n$2\r\n20\r\n$1\r\nc\r\n$2\r\n30\r\n")) {
		t.Fatalf("ZRANGEBYSCORE WITHSCORES: got %q", got)
	}
	if got := exec(t, ctx, "ZPOPMIN", "z1"); !bytes.Equal(got, []byte("*2\r\n$1\r\na\r\n$2\r\n10\r\n")) {
		t.Fatalf("ZPOPMIN: got %q", got)
	}
	if got := exec(t, ctx, "ZPOPMAX", "z1"); !bytes.Equal(got, []byte("*2\r\n$1\r\ne\r\n$2\r\n50\r\n")) {
		t.Fatalf("ZPOPMAX: got %q", got)
	}
	if got := exec(t, ctx, "ZREMRANGEBYRANK", "z1", "0", "0"); !bytes.Equal(got, []byte(":1\r\n")) {
		t.Fatalf("ZREMRANGEBYRANK: got %q", got)
	}
	// Remaining: c(30), d(40). Pop both -> auto-deleted.
	if got := exec(t, ctx, "ZPOPMIN", "z1", "5"); !bytes.Equal(got, []byte("*4\r\n$1\r\nc\r\n$2\r\n30\r\n$1\r\nd\r\n$2\r\n40\r\n")) {
		t.Fatalf("ZPOPMIN count: got %q", got)
	}
	if got := exec(t, ctx, "EXISTS", "z1"); !bytes.Equal(got, []byte(":0\r\n")) {
		t.Fatalf("empty zset after ZPOPMIN not auto-deleted: %q", got)
	}
}

func TestCompatStreams(t *testing.T) {
	ctx := &Context{DB: db.NewShardedDB()}

	if got := exec(t, ctx, "XADD", "s", "1-0", "f1", "v1", "f2", "v2"); !bytes.Equal(got, []byte("$3\r\n1-0\r\n")) {
		t.Fatalf("XADD 1-0: got %q", got)
	}
	exec(t, ctx, "XADD", "s", "2-0", "f1", "v3")
	exec(t, ctx, "XADD", "s", "3-0", "f1", "v4")

	if got := exec(t, ctx, "XLEN", "s"); !bytes.Equal(got, []byte(":3\r\n")) {
		t.Fatalf("XLEN: want :3, got %q", got)
	}
	if got := exec(t, ctx, "XRANGE", "s", "1-0", "2-0"); !bytes.Contains(got, []byte("1-0")) || !bytes.Contains(got, []byte("2-0")) || bytes.Contains(got, []byte("3-0")) {
		t.Fatalf("XRANGE 1-0 2-0: unexpected %q", got)
	}
	if got := exec(t, ctx, "XREVRANGE", "s", "+", "-", "COUNT", "1"); !bytes.Contains(got, []byte("3-0")) || bytes.Contains(got, []byte("2-0")) {
		t.Fatalf("XREVRANGE COUNT 1: unexpected %q", got)
	}
	if got := exec(t, ctx, "XDEL", "s", "2-0"); !bytes.Equal(got, []byte(":1\r\n")) {
		t.Fatalf("XDEL: want :1, got %q", got)
	}
	exec(t, ctx, "XADD", "s", "4-0", "f1", "v5")
	if got := exec(t, ctx, "XTRIM", "s", "MAXLEN", "2"); !bytes.Equal(got, []byte(":1\r\n")) {
		t.Fatalf("XTRIM MAXLEN 2: want :1, got %q", got)
	}
	if got := exec(t, ctx, "XLEN", "s"); !bytes.Equal(got, []byte(":2\r\n")) {
		t.Fatalf("XLEN after XTRIM: want :2, got %q", got)
	}

	// Consumer group lifecycle: XGROUP CREATE -> XREADGROUP -> XPENDING -> XACK -> XPENDING
	if got := exec(t, ctx, "XGROUP", "CREATE", "s", "g1", "0"); !bytes.Equal(got, []byte("+OK\r\n")) {
		t.Fatalf("XGROUP CREATE: got %q", got)
	}
	readResp := exec(t, ctx, "XREADGROUP", "GROUP", "g1", "c1", "COUNT", "2", "STREAMS", "s", ">")
	if !bytes.Contains(readResp, []byte("3-0")) || !bytes.Contains(readResp, []byte("4-0")) {
		t.Fatalf("XREADGROUP: expected 3-0 and 4-0, got %q", readResp)
	}
	pendingBefore := exec(t, ctx, "XPENDING", "s", "g1", "-", "+", "10")
	if !bytes.Contains(pendingBefore, []byte("3-0")) || !bytes.Contains(pendingBefore, []byte("4-0")) {
		t.Fatalf("XPENDING before ACK: expected 3-0 and 4-0, got %q", pendingBefore)
	}
	if got := exec(t, ctx, "XACK", "s", "g1", "3-0", "4-0"); !bytes.Equal(got, []byte(":2\r\n")) {
		t.Fatalf("XACK: want :2, got %q", got)
	}
	if got := exec(t, ctx, "XPENDING", "s", "g1", "-", "+", "10"); !bytes.Equal(got, []byte("*0\r\n")) {
		t.Fatalf("XPENDING after ACK: want *0, got %q", got)
	}
}

func TestCompatTransactionsWatchAndDiscard(t *testing.T) {
	sharedDB := db.NewShardedDB()
	ctx1 := &Context{DB: sharedDB}
	ctx2 := &Context{DB: sharedDB}

	// DISCARD without MULTI errors.
	if got := exec(t, ctx1, "DISCARD"); !bytes.Contains(got, []byte("DISCARD without MULTI")) {
		t.Fatalf("DISCARD without MULTI: got %q", got)
	}

	// DISCARD drops queued writes.
	exec(t, ctx1, "SET", "k", "orig")
	exec(t, ctx1, "MULTI")
	exec(t, ctx1, "SET", "k", "discarded")
	if got := exec(t, ctx1, "DISCARD"); !bytes.Equal(got, []byte("+OK\r\n")) {
		t.Fatalf("DISCARD: got %q", got)
	}
	if got := exec(t, ctx1, "GET", "k"); !bytes.Equal(got, []byte("$4\r\norig\r\n")) {
		t.Fatalf("after DISCARD want orig, got %q", got)
	}

	// Clean WATCH + MULTI + EXEC succeeds.
	if got := exec(t, ctx1, "WATCH", "k"); !bytes.Equal(got, []byte("+OK\r\n")) {
		t.Fatalf("WATCH: got %q", got)
	}
	exec(t, ctx1, "MULTI")
	exec(t, ctx1, "SET", "k", "clean_tx")
	if got := exec(t, ctx1, "EXEC"); !bytes.Equal(got, []byte("*1\r\n+OK\r\n")) {
		t.Fatalf("clean WATCH EXEC: got %q", got)
	}
	if got := exec(t, ctx1, "GET", "k"); !bytes.Equal(got, []byte("$8\r\nclean_tx\r\n")) {
		t.Fatalf("after clean EXEC want clean_tx, got %q", got)
	}

	// WATCH conflict from another client aborts EXEC with nil array (*-1\r\n).
	exec(t, ctx1, "WATCH", "k")
	exec(t, ctx2, "SET", "k", "concurrent_write")
	exec(t, ctx1, "MULTI")
	exec(t, ctx1, "SET", "k", "lost_tx")
	if got := exec(t, ctx1, "EXEC"); !bytes.Equal(got, []byte("*-1\r\n")) {
		t.Fatalf("WATCH conflict EXEC: want *-1\\r\\n, got %q", got)
	}
	if got := exec(t, ctx1, "GET", "k"); !bytes.Equal(got, []byte("$16\r\nconcurrent_write\r\n")) {
		t.Fatalf("after WATCH conflict want concurrent_write, got %q", got)
	}

	// UNWATCH clears watch so concurrent write does not abort EXEC.
	exec(t, ctx1, "WATCH", "k")
	exec(t, ctx2, "SET", "k", "other_write")
	exec(t, ctx1, "UNWATCH")
	exec(t, ctx1, "MULTI")
	exec(t, ctx1, "SET", "k", "after_unwatch")
	if got := exec(t, ctx1, "EXEC"); !bytes.Equal(got, []byte("*1\r\n+OK\r\n")) {
		t.Fatalf("EXEC after UNWATCH: got %q", got)
	}
}

func TestCompatExpirationAndSetOptions(t *testing.T) {
	ctx := &Context{DB: db.NewShardedDB()}

	// Missing key
	if got := exec(t, ctx, "TTL", "missing"); !bytes.Equal(got, []byte(":-2\r\n")) {
		t.Fatalf("TTL missing: want :-2, got %q", got)
	}
	if got := exec(t, ctx, "PTTL", "missing"); !bytes.Equal(got, []byte(":-2\r\n")) {
		t.Fatalf("PTTL missing: want :-2, got %q", got)
	}
	if got := exec(t, ctx, "PERSIST", "missing"); !bytes.Equal(got, []byte(":0\r\n")) {
		t.Fatalf("PERSIST missing: want :0, got %q", got)
	}
	if got := exec(t, ctx, "EXPIRE", "missing", "60"); !bytes.Equal(got, []byte(":0\r\n")) {
		t.Fatalf("EXPIRE missing: want :0, got %q", got)
	}

	// Persistent key -> EXPIRE -> TTL/PTTL -> PERSIST -> PEXPIRE
	exec(t, ctx, "SET", "ek", "v1")
	if got := exec(t, ctx, "TTL", "ek"); !bytes.Equal(got, []byte(":-1\r\n")) {
		t.Fatalf("TTL persistent: want :-1, got %q", got)
	}
	if got := exec(t, ctx, "PERSIST", "ek"); !bytes.Equal(got, []byte(":0\r\n")) {
		t.Fatalf("PERSIST already persistent: want :0, got %q", got)
	}
	if got := exec(t, ctx, "EXPIRE", "ek", "100"); !bytes.Equal(got, []byte(":1\r\n")) {
		t.Fatalf("EXPIRE: want :1, got %q", got)
	}
	if ttl := parseIntReply(t, exec(t, ctx, "TTL", "ek")); ttl <= 0 || ttl > 100 {
		t.Fatalf("TTL after EXPIRE 100: got %d", ttl)
	}
	if pttl := parseIntReply(t, exec(t, ctx, "PTTL", "ek")); pttl <= 0 || pttl > 100000 {
		t.Fatalf("PTTL after EXPIRE 100: got %d", pttl)
	}
	if got := exec(t, ctx, "PERSIST", "ek"); !bytes.Equal(got, []byte(":1\r\n")) {
		t.Fatalf("PERSIST expiring key: want :1, got %q", got)
	}
	if got := exec(t, ctx, "TTL", "ek"); !bytes.Equal(got, []byte(":-1\r\n")) {
		t.Fatalf("TTL after PERSIST: want :-1, got %q", got)
	}
	if got := exec(t, ctx, "PEXPIRE", "ek", "50000"); !bytes.Equal(got, []byte(":1\r\n")) {
		t.Fatalf("PEXPIRE: want :1, got %q", got)
	}

	// SET KEEPTTL preserves expiry; plain SET clears it.
	if got := exec(t, ctx, "SET", "ek", "v2", "KEEPTTL"); !bytes.Equal(got, []byte("+OK\r\n")) {
		t.Fatalf("SET KEEPTTL: got %q", got)
	}
	if ttl := parseIntReply(t, exec(t, ctx, "TTL", "ek")); ttl <= 0 || ttl > 50 {
		t.Fatalf("TTL after SET KEEPTTL: got %d", ttl)
	}
	exec(t, ctx, "SET", "ek", "v3")
	if got := exec(t, ctx, "TTL", "ek"); !bytes.Equal(got, []byte(":-1\r\n")) {
		t.Fatalf("TTL after plain SET: want :-1, got %q", got)
	}

	// SET NX / XX / EX / PX
	if got := exec(t, ctx, "SET", "nxk", "first", "NX"); !bytes.Equal(got, []byte("+OK\r\n")) {
		t.Fatalf("SET NX new: got %q", got)
	}
	if got := exec(t, ctx, "SET", "nxk", "second", "NX"); !bytes.Equal(got, []byte("$-1\r\n")) {
		t.Fatalf("SET NX existing: want nil bulk, got %q", got)
	}
	if got := exec(t, ctx, "SET", "xx_missing", "v", "XX"); !bytes.Equal(got, []byte("$-1\r\n")) {
		t.Fatalf("SET XX missing: want nil bulk, got %q", got)
	}
	if got := exec(t, ctx, "SET", "nxk", "updated", "XX"); !bytes.Equal(got, []byte("+OK\r\n")) {
		t.Fatalf("SET XX existing: got %q", got)
	}
	if got := exec(t, ctx, "SET", "exk", "v", "EX", "120"); !bytes.Equal(got, []byte("+OK\r\n")) {
		t.Fatalf("SET EX: got %q", got)
	}
	if ttl := parseIntReply(t, exec(t, ctx, "TTL", "exk")); ttl <= 0 || ttl > 120 {
		t.Fatalf("TTL after SET EX 120: got %d", ttl)
	}
	if got := exec(t, ctx, "SET", "pxk", "v", "PX", "120000"); !bytes.Equal(got, []byte("+OK\r\n")) {
		t.Fatalf("SET PX: got %q", got)
	}
	if pttl := parseIntReply(t, exec(t, ctx, "PTTL", "pxk")); pttl <= 0 || pttl > 120000 {
		t.Fatalf("PTTL after SET PX 120000: got %d", pttl)
	}
	if got := exec(t, ctx, "SET", "bad_ex", "v", "EX", "0"); !bytes.Contains(got, []byte("invalid expire time")) {
		t.Fatalf("SET EX 0: want invalid expire time error, got %q", got)
	}
}
