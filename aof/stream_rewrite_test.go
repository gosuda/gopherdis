package aof

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gosuda/gopherdis/commands"
	"github.com/gosuda/gopherdis/datastruct/stream"
	"github.com/gosuda/gopherdis/db"
	"github.com/gosuda/gopherdis/object"
)

func runStreamRewriteCmd(t *testing.T, ctx *commands.Context, args ...string) string {
	t.Helper()
	argv := make([][]byte, len(args))
	for i, a := range args {
		argv[i] = []byte(a)
	}
	return string(commands.DefaultTable.Execute(ctx, argv))
}

func TestRewritePreservesStreamGroupsCountersPendingAndTTL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rewrite.aof")

	engine, err := OpenAOF(path, FsyncAlways)
	if err != nil {
		t.Fatalf("OpenAOF: %v", err)
	}
	defer engine.Close()

	srcDB := db.NewShardedDB()
	ctx := &commands.Context{DB: srcDB}
	runStreamRewriteCmd(t, ctx, "XADD", "s", "1000-0", "f", "v0")
	runStreamRewriteCmd(t, ctx, "XADD", "s", "1000-1", "f", "v1")
	runStreamRewriteCmd(t, ctx, "XADD", "s", "1000-2", "f", "v2")
	runStreamRewriteCmd(t, ctx, "XDEL", "s", "1000-1")
	runStreamRewriteCmd(t, ctx, "XGROUP", "CREATE", "s", "g1", "0-0")
	read := runStreamRewriteCmd(t, ctx, "XREADGROUP", "GROUP", "g1", "alice", "COUNT", "1", "STREAMS", "s", ">")
	if !strings.Contains(read, "1000-0") {
		t.Fatalf("XREADGROUP setup = %q, want 1000-0", read)
	}
	if got := runStreamRewriteCmd(t, ctx, "XSETID", "s", "2000-0", "ENTRIESADDED", "10", "MAXDELETEDID", "1500-0"); got != "+OK\r\n" {
		t.Fatalf("XSETID setup = %q", got)
	}
	runStreamRewriteCmd(t, ctx, "XADD", "drained", "1000-0", "f", "gone")
	runStreamRewriteCmd(t, ctx, "XADD", "drained", "1000-1", "f", "gone")
	runStreamRewriteCmd(t, ctx, "XTRIM", "drained", "MAXLEN", "0")

	expireAt := time.Now().Add(2 * time.Minute).UnixMilli()
	srcDB.SetExpireAt("s", expireAt)
	if _, gotExpire, ok := srcDB.GetWithTTL("s"); !ok || gotExpire != expireAt {
		t.Fatalf("source TTL = (%d, %v), want (%d, true)", gotExpire, ok, expireAt)
	}

	if err := engine.Rewrite(srcDB); err != nil {
		t.Fatalf("Rewrite: %v", err)
	}

	freshDB := db.NewShardedDB()
	if err := engine.Load(freshDB); err != nil {
		t.Fatalf("Load after rewrite: %v", err)
	}

	val, ok := freshDB.Get("s")
	if !ok || val == nil || val.Type != object.OBJ_STREAM {
		t.Fatalf("rewritten stream s missing or wrong type: ok=%v val=%v", ok, val)
	}
	restored, isStream := val.Ptr.(*stream.Stream)
	if !isStream {
		t.Fatalf("rewritten s payload = %T, want *stream.Stream", val.Ptr)
	}
	if restored.Len() != 2 {
		t.Fatalf("restored s Len = %d, want 2", restored.Len())
	}
	if got := restored.EntriesAdded(); got != 10 {
		t.Fatalf("restored s EntriesAdded = %d, want 10", got)
	}
	if got, want := restored.MaxDeletedID(), (stream.StreamID{Ms: 1500, Seq: 0}); got != want {
		t.Fatalf("restored s MaxDeletedID = %s, want %s", got, want)
	}
	if got, want := restored.LastID(), (stream.StreamID{Ms: 2000, Seq: 0}); got != want {
		t.Fatalf("restored s LastID = %s, want %s", got, want)
	}
	if _, gotExpire, ok := freshDB.GetWithTTL("s"); !ok || gotExpire != expireAt {
		t.Fatalf("restored s TTL = (%d, %v), want (%d, true)", gotExpire, ok, expireAt)
	}
	pending := restored.Pending("g1", stream.ZeroID, stream.MaxID, 100, "")
	if len(pending) != 1 || pending[0].ID != (stream.StreamID{Ms: 1000, Seq: 0}) || pending[0].ConsumerName != "alice" {
		t.Fatalf("restored s Pending(g1) = %+v, want 1000-0 owned by alice", pending)
	}
	groups := restored.Groups()
	if len(groups) != 1 || groups[0].Name != "g1" || groups[0].LastDeliveredID != (stream.StreamID{Ms: 1000, Seq: 0}) {
		t.Fatalf("restored s Groups = %+v, want g1 cursor 1000-0", groups)
	}

	drainedVal, ok := freshDB.Get("drained")
	if !ok || drainedVal == nil || drainedVal.Type != object.OBJ_STREAM {
		t.Fatalf("rewritten drained stream missing or wrong type: ok=%v val=%v", ok, drainedVal)
	}
	drained, isStream := drainedVal.Ptr.(*stream.Stream)
	if !isStream {
		t.Fatalf("rewritten drained payload = %T, want *stream.Stream", drainedVal.Ptr)
	}
	if drained.Len() != 0 || drained.LastID() != (stream.StreamID{Ms: 1000, Seq: 1}) {
		t.Fatalf("restored drained Len=%d LastID=%s, want 0/1000-1", drained.Len(), drained.LastID())
	}
	if got := drained.EntriesAdded(); got != 2 {
		t.Fatalf("restored drained EntriesAdded = %d, want 2", got)
	}
	if got, want := drained.MaxDeletedID(), (stream.StreamID{Ms: 1000, Seq: 1}); got != want {
		t.Fatalf("restored drained MaxDeletedID = %s, want %s", got, want)
	}

	freshCtx := &commands.Context{DB: freshDB}
	if got := runStreamRewriteCmd(t, freshCtx, "XADD", "drained", "1000-1", "f", "v"); !strings.HasPrefix(got, "-") {
		t.Fatalf("XADD drained 1000-1 after rewrite = %q, want an error", got)
	}
	if got := runStreamRewriteCmd(t, freshCtx, "XADD", "drained", "1000-2", "f", "v"); strings.HasPrefix(got, "-") || !strings.Contains(got, "1000-2") {
		t.Fatalf("XADD drained 1000-2 after rewrite = %q, want success", got)
	}
	if got := runStreamRewriteCmd(t, freshCtx, "XACK", "s", "g1", "1000-0"); got != ":1\r\n" {
		t.Fatalf("XACK s g1 1000-0 after rewrite = %q, want :1", got)
	}
}
