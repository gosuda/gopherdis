package commands

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gosuda/gopherdis/db"
)

func runStreamPendingCmd(ctx *Context, args ...string) string {
	argv := make([][]byte, len(args))
	for i, arg := range args {
		argv[i] = []byte(arg)
	}
	return string(DefaultTable.Execute(ctx, argv))
}

func seedPendingStream(t *testing.T, ctx *Context, key string, n int) []string {
	t.Helper()
	ids := make([]string, 0, n)
	for i := range n {
		id := fmt.Sprintf("1000-%d", i)
		res := runStreamPendingCmd(ctx, "XADD", key, id, "f", fmt.Sprintf("v%d", i))
		if res != fmt.Sprintf("$6\r\n%s\r\n", id) {
			t.Fatalf("XADD %s %s = %q", key, id, res)
		}
		ids = append(ids, id)
	}
	if res := runStreamPendingCmd(ctx, "XGROUP", "CREATE", key, "g", "0-0"); res != "+OK\r\n" {
		t.Fatalf("XGROUP CREATE = %q, want +OK", res)
	}
	res := runStreamPendingCmd(ctx, "XREADGROUP", "GROUP", "g", "alice", "COUNT", fmt.Sprint(n), "STREAMS", key, ">")
	for _, id := range ids {
		if !strings.Contains(res, id) {
			t.Fatalf("XREADGROUP reply %q missing %s", res, id)
		}
	}
	return ids
}

func TestCopyStreamPreservesHistoryAndPendingOwnership(t *testing.T) {
	ctx := &Context{DB: db.NewShardedDB()}
	ids := seedPendingStream(t, ctx, "source", 3)

	if res := runStreamPendingCmd(ctx, "XDEL", "source", ids[2]); res != ":1\r\n" {
		t.Fatalf("XDEL source %s = %q, want :1", ids[2], res)
	}

	info := runStreamPendingCmd(ctx, "XINFO", "STREAM", "source", "FULL")
	if !strings.Contains(info, ids[2]) {
		t.Fatalf("XINFO STREAM source FULL = %q, want containing deleted high-water %s", info, ids[2])
	}

	if res := runStreamPendingCmd(ctx, "COPY", "source", "copy"); res != ":1\r\n" {
		t.Fatalf("COPY source copy = %q, want :1", res)
	}
	if copied := runStreamPendingCmd(ctx, "XINFO", "STREAM", "copy", "FULL"); copied != info {
		t.Fatalf("XINFO STREAM copy FULL = %q, want exactly pre-copy source info %q", copied, info)
	}

	if res := runStreamPendingCmd(ctx, "XACK", "copy", "g", ids[0]); res != ":1\r\n" {
		t.Fatalf("XACK copy g %s = %q, want :1", ids[0], res)
	}
	if res := runStreamPendingCmd(ctx, "XACK", "source", "g", ids[0]); res != ":1\r\n" {
		t.Fatalf("XACK source g %s = %q, want :1", ids[0], res)
	}

	if res := runStreamPendingCmd(ctx, "DEL", "source"); res != ":1\r\n" {
		t.Fatalf("DEL source = %q, want :1", res)
	}
	if res := runStreamPendingCmd(ctx, "XACK", "copy", "g", ids[2]); res != ":1\r\n" {
		t.Fatalf("XACK copy g %s = %q, want :1", ids[2], res)
	}
}

func TestXAUTOCLAIMTransfersPendingExactReply(t *testing.T) {
	ctx := &Context{DB: db.NewShardedDB()}
	seedPendingStream(t, ctx, "s", 2)

	gated := runStreamPendingCmd(ctx, "XAUTOCLAIM", "s", "g", "bob", "60000", "0-0")
	if gated != "*3\r\n$3\r\n0-0\r\n*0\r\n*0\r\n" {
		t.Fatalf("XAUTOCLAIM with unmet min-idle = %q, want empty claim at end of PEL", gated)
	}

	res := runStreamPendingCmd(ctx, "XAUTOCLAIM", "s", "g", "bob", "0", "0-0")
	want := "*3\r\n$3\r\n0-0\r\n" +
		"*2\r\n" +
		"*2\r\n$6\r\n1000-0\r\n*2\r\n$1\r\nf\r\n$2\r\nv0\r\n" +
		"*2\r\n$6\r\n1000-1\r\n*2\r\n$1\r\nf\r\n$2\r\nv1\r\n" +
		"*0\r\n"
	if res != want {
		t.Fatalf("XAUTOCLAIM = %q, want %q", res, want)
	}

	pending := runStreamPendingCmd(ctx, "XPENDING", "s", "g", "-", "+", "10")
	if !strings.Contains(pending, "$3\r\nbob\r\n") {
		t.Fatalf("XPENDING after XAUTOCLAIM = %q, want owner bob", pending)
	}
	if !strings.Contains(pending, ":2\r\n") {
		t.Fatalf("XPENDING after XAUTOCLAIM = %q, want delivery count 2", pending)
	}
}

func TestXAUTOCLAIMJustIDCountAndCursor(t *testing.T) {
	ctx := &Context{DB: db.NewShardedDB()}
	seedPendingStream(t, ctx, "s", 3)

	res := runStreamPendingCmd(ctx, "XAUTOCLAIM", "s", "g", "bob", "0", "0-0", "COUNT", "2", "JUSTID")
	want := "*3\r\n$6\r\n1000-2\r\n*2\r\n$6\r\n1000-0\r\n$6\r\n1000-1\r\n*0\r\n"
	if res != want {
		t.Fatalf("XAUTOCLAIM JUSTID COUNT 2 = %q, want %q", res, want)
	}

	res = runStreamPendingCmd(ctx, "XAUTOCLAIM", "s", "g", "bob", "0", "1000-2", "JUSTID")
	want = "*3\r\n$3\r\n0-0\r\n*1\r\n$6\r\n1000-2\r\n*0\r\n"
	if res != want {
		t.Fatalf("XAUTOCLAIM resume = %q, want %q", res, want)
	}

	pending := runStreamPendingCmd(ctx, "XPENDING", "s", "g", "-", "+", "10")
	if !strings.Contains(pending, "$3\r\nbob\r\n") {
		t.Fatalf("XPENDING after XAUTOCLAIM JUSTID = %q, want owner bob", pending)
	}
	if strings.Contains(pending, ":2\r\n") {
		t.Fatalf("XPENDING after XAUTOCLAIM JUSTID = %q, want no delivery count 2", pending)
	}
}

func TestXAUTOCLAIMReportsAndPurgesDeletedPending(t *testing.T) {
	ctx := &Context{DB: db.NewShardedDB()}
	seedPendingStream(t, ctx, "s", 3)

	if res := runStreamPendingCmd(ctx, "XDEL", "s", "1000-1"); res != ":1\r\n" {
		t.Fatalf("XDEL = %q, want :1", res)
	}

	res := runStreamPendingCmd(ctx, "XAUTOCLAIM", "s", "g", "bob", "0", "0-0")
	want := "*3\r\n$3\r\n0-0\r\n" +
		"*2\r\n" +
		"*2\r\n$6\r\n1000-0\r\n*2\r\n$1\r\nf\r\n$2\r\nv0\r\n" +
		"*2\r\n$6\r\n1000-2\r\n*2\r\n$1\r\nf\r\n$2\r\nv2\r\n" +
		"*1\r\n$6\r\n1000-1\r\n"
	if res != want {
		t.Fatalf("XAUTOCLAIM with deleted pending = %q, want %q", res, want)
	}

	pending := runStreamPendingCmd(ctx, "XPENDING", "s", "g", "-", "+", "10")
	if strings.Contains(pending, "1000-1") {
		t.Fatalf("XPENDING after purge = %q, want deleted id gone", pending)
	}
}

func TestXAUTOCLAIMRejectsInvalidArgsWithoutClaiming(t *testing.T) {
	ctx := &Context{DB: db.NewShardedDB()}
	seedPendingStream(t, ctx, "s", 1)

	cases := []struct {
		name string
		args []string
		want string
	}{
		{"non-integer min-idle", []string{"XAUTOCLAIM", "s", "g", "bob", "soon", "0-0"}, ""},
		{"bad start", []string{"XAUTOCLAIM", "s", "g", "bob", "0", "whenever"}, ""},
		{"auto start", []string{"XAUTOCLAIM", "s", "g", "bob", "0", "*"}, ""},
		{"negative count", []string{"XAUTOCLAIM", "s", "g", "bob", "0", "0-0", "COUNT", "-1"}, "COUNT must be positive"},
		{"zero count", []string{"XAUTOCLAIM", "s", "g", "bob", "0", "0-0", "COUNT", "0"}, "COUNT must be positive"},
		{"count missing value", []string{"XAUTOCLAIM", "s", "g", "bob", "0", "0-0", "COUNT"}, "syntax error"},
		{"unknown option", []string{"XAUTOCLAIM", "s", "g", "bob", "0", "0-0", "FORCE"}, "syntax error"},
		{"missing group", []string{"XAUTOCLAIM", "s", "nogroup", "bob", "0", "0-0"}, "NOGROUP"},
		{"exclusive max start", []string{"XAUTOCLAIM", "s", "g", "bob", "0", "(18446744073709551615-18446744073709551615"}, "invalid start ID for the interval"},
	}
	for _, tc := range cases {
		res := runStreamPendingCmd(ctx, tc.args...)
		if !strings.HasPrefix(res, "-") {
			t.Fatalf("%s: XAUTOCLAIM %v = %q, want error", tc.name, tc.args, res)
		}
		if tc.want != "" && !strings.Contains(res, tc.want) {
			t.Fatalf("%s: XAUTOCLAIM %v = %q, want containing %q", tc.name, tc.args, res, tc.want)
		}
	}

	if res := runStreamPendingCmd(ctx, "XAUTOCLAIM", "nokey", "g", "bob", "0", "0-0"); !strings.HasPrefix(res, "-NOGROUP") {
		t.Fatalf("XAUTOCLAIM missing key = %q, want NOGROUP error", res)
	}

	pending := runStreamPendingCmd(ctx, "XPENDING", "s", "g", "-", "+", "10")
	if !strings.Contains(pending, "alice") {
		t.Fatalf("XPENDING after rejected claims = %q, want entry still owned by alice", pending)
	}
	if res := runStreamPendingCmd(ctx, "XAUTOCLAIM", "s", "g", "bob", "0", "0-0", "JUSTID"); !strings.Contains(res, "1000-0") {
		t.Fatalf("XAUTOCLAIM after rejected claims = %q, want 1000-0 claimed", res)
	}
}

func TestXAUTOCLAIMNegativeMinIdleAndRepeatedOptions(t *testing.T) {
	ctx := &Context{DB: db.NewShardedDB()}
	seedPendingStream(t, ctx, "s", 3)

	res := runStreamPendingCmd(ctx, "XAUTOCLAIM", "s", "g", "bob", "-60000", "0-0", "COUNT", "1", "JUSTID", "COUNT", "2", "JUSTID")
	want := "*3\r\n$6\r\n1000-2\r\n*2\r\n$6\r\n1000-0\r\n$6\r\n1000-1\r\n*0\r\n"
	if res != want {
		t.Fatalf("XAUTOCLAIM negative min-idle repeated options = %q, want %q", res, want)
	}

	pending := runStreamPendingCmd(ctx, "XPENDING", "s", "g", "-", "+", "10")
	if !strings.Contains(pending, "bob") {
		t.Fatalf("XPENDING after XAUTOCLAIM = %q, want owner bob", pending)
	}
	if strings.Contains(pending, ":2\r\n") {
		t.Fatalf("XPENDING after XAUTOCLAIM = %q, want no delivery count 2", pending)
	}

	res = runStreamPendingCmd(ctx, "XAUTOCLAIM", "s", "g", "bob", "0", "1000-2", "COUNT", "2", "COUNT", "1", "JUSTID")
	want = "*3\r\n$3\r\n0-0\r\n*1\r\n$6\r\n1000-2\r\n*0\r\n"
	if res != want {
		t.Fatalf("XAUTOCLAIM repeated COUNT resume = %q, want %q", res, want)
	}
}

func TestXAUTOCLAIMExclusiveStartAndDeletedBeforeIdleCountsAgainstCount(t *testing.T) {
	ctx := &Context{DB: db.NewShardedDB()}
	seedPendingStream(t, ctx, "s", 3)

	if res := runStreamPendingCmd(ctx, "XDEL", "s", "1000-0"); res != ":1\r\n" {
		t.Fatalf("XDEL = %q, want :1", res)
	}

	res := runStreamPendingCmd(ctx, "XAUTOCLAIM", "s", "g", "bob", "60000", "0-0", "COUNT", "1")
	want := "*3\r\n$6\r\n1000-1\r\n*0\r\n*1\r\n$6\r\n1000-0\r\n"
	if res != want {
		t.Fatalf("XAUTOCLAIM deleted counts against COUNT = %q, want %q", res, want)
	}

	pending := runStreamPendingCmd(ctx, "XPENDING", "s", "g", "-", "+", "10")
	if strings.Contains(pending, "1000-0") {
		t.Fatalf("XPENDING after XAUTOCLAIM = %q, want deleted id 1000-0 gone", pending)
	}
	if !strings.Contains(pending, "1000-1") {
		t.Fatalf("XPENDING after XAUTOCLAIM = %q, want 1000-1 still pending", pending)
	}

	res = runStreamPendingCmd(ctx, "XAUTOCLAIM", "s", "g", "bob", "0", "(1000-1", "JUSTID")
	want = "*3\r\n$3\r\n0-0\r\n*1\r\n$6\r\n1000-2\r\n*0\r\n"
	if res != want {
		t.Fatalf("XAUTOCLAIM exclusive start = %q, want %q", res, want)
	}
}

func TestXREADBlockReturnsOnContextDone(t *testing.T) {
	done := make(chan struct{})
	close(done)
	ctx := &Context{DB: db.NewShardedDB(), Done: done}

	resCh := make(chan string, 1)
	go func() {
		resCh <- runStreamPendingCmd(ctx, "XREAD", "BLOCK", "0", "STREAMS", "s", "0-0")
	}()

	select {
	case res := <-resCh:
		if res != "*-1\r\n" {
			t.Fatalf("XREAD BLOCK on done context = %q, want %q", res, "*-1\r\n")
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("XREAD BLOCK did not return on context done")
	}
}

func TestXSETIDOnEmptyStreamRespectsHighWater(t *testing.T) {
	ctx := &Context{DB: db.NewShardedDB()}
	if res := runStreamPendingCmd(ctx, "XADD", "s", "1000-5", "f", "v"); res != "$6\r\n1000-5\r\n" {
		t.Fatalf("XADD = %q", res)
	}
	if res := runStreamPendingCmd(ctx, "XDEL", "s", "1000-5"); res != ":1\r\n" {
		t.Fatalf("XDEL = %q, want :1", res)
	}
	if res := runStreamPendingCmd(ctx, "XLEN", "s"); res != ":0\r\n" {
		t.Fatalf("XLEN = %q, want :0", res)
	}

	if res := runStreamPendingCmd(ctx, "XSETID", "s", "1000-4"); !strings.HasPrefix(res, "-") {
		t.Fatalf("XSETID below high water = %q, want error", res)
	}
	if res := runStreamPendingCmd(ctx, "XSETID", "s", "2000-0"); res != "+OK\r\n" {
		t.Fatalf("XSETID empty stream = %q, want +OK", res)
	}
	info := runStreamPendingCmd(ctx, "XINFO", "STREAM", "s")
	if !strings.Contains(info, "last-generated-id\r\n$6\r\n2000-0\r\n") {
		t.Fatalf("XINFO STREAM = %q, want last-generated-id 2000-0", info)
	}
	if res := runStreamPendingCmd(ctx, "XSETID", "s", "1500-0", "MAXDELETEDID", "0-0"); res != "+OK\r\n" {
		t.Fatalf("XSETID empty stream with MAXDELETEDID 0-0 = %q, want +OK", res)
	}
	info = runStreamPendingCmd(ctx, "XINFO", "STREAM", "s")
	if !strings.Contains(info, "last-generated-id\r\n$6\r\n1500-0\r\n") {
		t.Fatalf("XINFO STREAM = %q, want last-generated-id 1500-0", info)
	}
	if !strings.Contains(info, "max-deleted-entry-id\r\n$6\r\n1000-5\r\n") {
		t.Fatalf("XINFO STREAM = %q, want max-deleted-entry-id 1000-5", info)
	}
	if res := runStreamPendingCmd(ctx, "XADD", "s", "1500-0", "f", "v"); !strings.HasPrefix(res, "-") {
		t.Fatalf("XADD at XSETID high water = %q, want error", res)
	}
	if res := runStreamPendingCmd(ctx, "XADD", "s", "1500-1", "f", "v2"); res != "$6\r\n1500-1\r\n" {
		t.Fatalf("XADD above XSETID high water = %q, want $6 1500-1", res)
	}
	if res := runStreamPendingCmd(ctx, "XSETID", "s", "1500-0"); !strings.HasPrefix(res, "-") {
		t.Fatalf("XSETID below last live entry = %q, want error", res)
	}
	info = runStreamPendingCmd(ctx, "XINFO", "STREAM", "s")
	if !strings.Contains(info, "last-generated-id\r\n$6\r\n1500-1\r\n") {
		t.Fatalf("XINFO STREAM after rejected XSETID = %q, want last-generated-id 1500-1", info)
	}
}

func TestXSETIDMissingKeyRejectedWithoutCreating(t *testing.T) {
	ctx := &Context{DB: db.NewShardedDB()}

	res := runStreamPendingCmd(ctx, "XSETID", "fresh", "5000-0", "ENTRIESADDED", "7", "MAXDELETEDID", "4000-0")
	if !strings.HasPrefix(res, "-") {
		t.Fatalf("XSETID missing key = %q, want error", res)
	}
	if !strings.Contains(res, "no such key") {
		t.Fatalf("XSETID missing key = %q, want containing %q", res, "no such key")
	}
	if res := runStreamPendingCmd(ctx, "EXISTS", "fresh"); res != ":0\r\n" {
		t.Fatalf("EXISTS fresh = %q, want :0", res)
	}
	info := runStreamPendingCmd(ctx, "XINFO", "STREAM", "fresh")
	if strings.Contains(info, "5000-0") {
		t.Fatalf("XINFO STREAM fresh = %q, want not containing %q", info, "5000-0")
	}
}

func TestXSETIDRejectsInvalidArgsWithoutMovingLastID(t *testing.T) {
	ctx := &Context{DB: db.NewShardedDB()}
	runStreamPendingCmd(ctx, "XADD", "s", "1000-0", "f", "v0")
	runStreamPendingCmd(ctx, "XADD", "s", "1000-1", "f", "v1")
	if res := runStreamPendingCmd(ctx, "SET", "str", "x"); res != "+OK\r\n" {
		t.Fatalf("SET = %q, want +OK", res)
	}

	cases := []struct {
		name string
		args []string
		want string
	}{
		{"below high water", []string{"XSETID", "s", "1000-0"}, "XSETID"},
		{"bad id", []string{"XSETID", "s", "whenever"}, ""},
		{"auto id", []string{"XSETID", "s", "*"}, ""},
		{"entries-added below length", []string{"XSETID", "s", "3000-0", "ENTRIESADDED", "1"}, ""},
		{"negative entries-added", []string{"XSETID", "s", "3000-0", "ENTRIESADDED", "-1"}, ""},
		{"max-deleted beyond id", []string{"XSETID", "s", "3000-0", "MAXDELETEDID", "4000-0"}, ""},
		{"entries-added missing value", []string{"XSETID", "s", "3000-0", "ENTRIESADDED"}, "syntax error"},
		{"unknown option", []string{"XSETID", "s", "3000-0", "BOGUS", "1"}, "syntax error"},
		{"wrongtype", []string{"XSETID", "str", "3000-0"}, "WRONGTYPE"},
	}
	for _, tc := range cases {
		res := runStreamPendingCmd(ctx, tc.args...)
		if !strings.HasPrefix(res, "-") {
			t.Fatalf("%s: XSETID %v = %q, want error", tc.name, tc.args, res)
		}
		if tc.want != "" && !strings.Contains(res, tc.want) {
			t.Fatalf("%s: XSETID %v = %q, want containing %q", tc.name, tc.args, res, tc.want)
		}
	}

	info := runStreamPendingCmd(ctx, "XINFO", "STREAM", "s")
	if !strings.Contains(info, "last-generated-id\r\n$6\r\n1000-1\r\n") {
		t.Fatalf("XINFO STREAM after rejected XSETID = %q, want last-generated-id 1000-1", info)
	}
}
