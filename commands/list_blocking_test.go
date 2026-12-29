package commands

import (
	"bytes"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gosuda/gopherdis/db"
)

type blockingPopFeeder struct {
	mu  sync.Mutex
	fed []string
}

func (f *blockingPopFeeder) Feed(argv [][]byte) error {
	parts := make([]string, len(argv))
	for i, a := range argv {
		parts[i] = string(bytes.Clone(a))
	}
	f.mu.Lock()
	f.fed = append(f.fed, strings.Join(parts, " "))
	f.mu.Unlock()
	return nil
}

func (f *blockingPopFeeder) snapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.fed)
}

func (f *blockingPopFeeder) reset() {
	f.mu.Lock()
	f.fed = nil
	f.mu.Unlock()
}

type gatedBlockingPopFeeder struct {
	mu              sync.Mutex
	fed             [][][]byte
	producerEntered chan struct{}
	popEntered      chan struct{}
	release         chan struct{}
	producerOnce    sync.Once
	popOnce         sync.Once
	releaseOnce     sync.Once
}

func newGatedBlockingPopFeeder() *gatedBlockingPopFeeder {
	return &gatedBlockingPopFeeder{
		producerEntered: make(chan struct{}),
		popEntered:      make(chan struct{}),
		release:         make(chan struct{}),
	}
}

func (f *gatedBlockingPopFeeder) Feed(argv [][]byte) error {
	if len(argv) > 0 && strings.EqualFold(string(argv[0]), "RPUSH") {
		f.producerOnce.Do(func() {
			close(f.producerEntered)
		})
		<-f.release
	} else if len(argv) > 0 && strings.EqualFold(string(argv[0]), "LPOP") {
		f.popOnce.Do(func() {
			close(f.popEntered)
		})
	}
	clone := make([][]byte, len(argv))
	for i, a := range argv {
		clone[i] = bytes.Clone(a)
	}
	f.mu.Lock()
	f.fed = append(f.fed, clone)
	f.mu.Unlock()
	return nil
}

func (f *gatedBlockingPopFeeder) releaseProducer() {
	f.releaseOnce.Do(func() {
		close(f.release)
	})
}

func (f *gatedBlockingPopFeeder) argvSnapshot() [][][]byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.fed)
}

func blockingPopArgv(args ...string) [][]byte {
	argv := make([][]byte, len(args))
	for i, a := range args {
		argv[i] = []byte(a)
	}
	return argv
}

func expectPopReply(t *testing.T, reply []byte, key, val string) {
	t.Helper()
	want := Array([][]byte{BulkString([]byte(key)), BulkString([]byte(val))})
	if !bytes.Equal(reply, want) {
		t.Fatalf("reply = %q, want %q", reply, want)
	}
}

func TestBLPopPopsFirstNonemptyListInCallerOrder(t *testing.T) {
	ctx := newCtx()
	run(t, ctx, "RPUSH", "k1", "a", "b")
	run(t, ctx, "RPUSH", "k2", "c")

	reply := DefaultTable.Execute(ctx, blockingPopArgv("BLPOP", "k1", "k2", "1"))
	expectPopReply(t, reply, "k1", "a")

	reply = DefaultTable.Execute(ctx, blockingPopArgv("BLPOP", "k2", "k1", "1"))
	expectPopReply(t, reply, "k2", "c")

	reply = DefaultTable.Execute(ctx, blockingPopArgv("BLPOP", "k2", "k1", "1"))
	expectPopReply(t, reply, "k1", "b")

	if got := run(t, ctx, "EXISTS", "k1", "k2"); got != ":0\r\n" {
		t.Fatalf("emptied lists should be deleted, EXISTS = %q", got)
	}
}

func TestBRPopPopsFromRight(t *testing.T) {
	ctx := newCtx()
	run(t, ctx, "RPUSH", "k", "a", "b", "c")

	reply := DefaultTable.Execute(ctx, blockingPopArgv("BRPOP", "k", "1"))
	expectPopReply(t, reply, "k", "c")

	reply = DefaultTable.Execute(ctx, blockingPopArgv("BRPOP", "k", "1"))
	expectPopReply(t, reply, "k", "b")
}

func TestBLPopWrongTypeInCallerOrder(t *testing.T) {
	ctx := newCtx()
	run(t, ctx, "SET", "bad", "v")
	run(t, ctx, "RPUSH", "good", "x")

	reply := DefaultTable.Execute(ctx, blockingPopArgv("BLPOP", "bad", "good", "1"))
	if !strings.HasPrefix(string(reply), "-WRONGTYPE") {
		t.Fatalf("wrong-type first key reply = %q, want WRONGTYPE", reply)
	}

	reply = DefaultTable.Execute(ctx, blockingPopArgv("BLPOP", "good", "bad", "1"))
	expectPopReply(t, reply, "good", "x")

	reply = DefaultTable.Execute(ctx, blockingPopArgv("BLPOP", "missing", "bad", "1"))
	if !strings.HasPrefix(string(reply), "-WRONGTYPE") {
		t.Fatalf("wrong-type second key reply = %q, want WRONGTYPE", reply)
	}
}

func TestBLPopFiniteFractionalTimeoutReturnsNullWithoutPropagation(t *testing.T) {
	feeder := &blockingPopFeeder{}
	ctx := newCtx()
	ctx.AOF = feeder

	start := time.Now()
	reply := DefaultTable.Execute(ctx, blockingPopArgv("BLPOP", "missing", "0.05"))
	elapsed := time.Since(start)
	if string(reply) != "*-1\r\n" {
		t.Fatalf("timeout reply = %q, want null array", reply)
	}
	if elapsed < 40*time.Millisecond || elapsed > 2*time.Second {
		t.Fatalf("timeout elapsed = %v, want about 50ms", elapsed)
	}
	if fed := feeder.snapshot(); len(fed) != 0 {
		t.Fatalf("timeout propagated %v, want nothing", fed)
	}
	if ctx.DB.Exists("missing") {
		t.Fatal("timeout created the key")
	}
}

func TestBLPopInvalidTimeoutDoesNotPop(t *testing.T) {
	ctx := newCtx()
	run(t, ctx, "RPUSH", "k", "v")

	reply := DefaultTable.Execute(ctx, blockingPopArgv("BLPOP", "k", "notanumber"))
	if !strings.HasPrefix(string(reply), "-ERR") || !strings.Contains(string(reply), "not a float") {
		t.Fatalf("non-float timeout reply = %q", reply)
	}
	reply = DefaultTable.Execute(ctx, blockingPopArgv("BLPOP", "k", "-1"))
	if !strings.HasPrefix(string(reply), "-ERR") {
		t.Fatalf("negative timeout reply = %q, want error", reply)
	}
	for _, timeout := range []string{"NaN", "+Inf", "-Inf", "1e300", "9223372036854775808"} {
		reply = DefaultTable.Execute(ctx, blockingPopArgv("BLPOP", "k", timeout))
		if !strings.HasPrefix(string(reply), "-ERR") {
			t.Fatalf("invalid timeout %q reply = %q, want error", timeout, reply)
		}
	}
	if got := run(t, ctx, "LLEN", "k"); got != ":1\r\n" {
		t.Fatalf("invalid timeout popped an element, LLEN = %q", got)
	}
}

func TestBLPopZeroTimeoutWaitsForProducerAndReleasesLocks(t *testing.T) {
	database := db.NewShardedDB()
	feeder := &blockingPopFeeder{}
	waiterCtx := &Context{DB: database, AOF: feeder}

	done := make(chan []byte, 1)
	go func() {
		done <- DefaultTable.Execute(waiterCtx, blockingPopArgv("BLPOP", "k1", "k2", "0"))
	}()
	time.Sleep(50 * time.Millisecond)

	txDone := make(chan struct{})
	go func() {
		database.BeginTx()
		database.EndTx()
		close(txDone)
	}()
	select {
	case <-txDone:
	case <-time.After(2 * time.Second):
		t.Fatal("BLPOP held the operation lock while waiting")
	}

	producerCtx := &Context{DB: database, AOF: feeder}
	producerDone := make(chan []byte, 1)
	go func() {
		producerDone <- DefaultTable.Execute(producerCtx, blockingPopArgv("RPUSH", "k2", "from-k2"))
	}()
	select {
	case reply := <-producerDone:
		if string(reply) != ":1\r\n" {
			t.Fatalf("producer reply = %q, want :1", reply)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("producer blocked while BLPOP was waiting")
	}

	select {
	case reply := <-done:
		expectPopReply(t, reply, "k2", "from-k2")
	case <-time.After(2 * time.Second):
		t.Fatal("BLPOP did not wake for the producer")
	}
}

func TestBLPopCannotPublishBeforeProducerFeedCompletes(t *testing.T) {
	database := db.NewShardedDB()
	feeder := newGatedBlockingPopFeeder()
	waiterCtx := &Context{DB: database, AOF: feeder}

	done := make(chan []byte, 1)
	go func() {
		done <- DefaultTable.Execute(waiterCtx, blockingPopArgv("BLPOP", "k", "0"))
	}()
	for spins := 0; spins < 10000000 && database.ListWaiterCount("k") == 0; spins++ {
		runtime.Gosched()
	}
	if database.ListWaiterCount("k") == 0 {
		t.Fatal("BLPOP did not register a waiter for k")
	}

	producerCtx := &Context{DB: database, AOF: feeder}
	producerDone := make(chan []byte, 1)
	go func() {
		producerDone <- DefaultTable.Execute(producerCtx, blockingPopArgv("RPUSH", "k", "v"))
	}()

	select {
	case <-feeder.producerEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("producer did not enter AOF Feed for RPUSH")
	}

	for spins := 0; spins < 1000000; spins++ {
		select {
		case <-feeder.popEntered:
			feeder.releaseProducer()
			t.Fatal("BLPOP published LPOP before producer Feed completed")
		default:
			runtime.Gosched()
		}
	}
	select {
	case <-feeder.popEntered:
		feeder.releaseProducer()
		t.Fatal("BLPOP published LPOP before producer Feed completed")
	default:
	}

	feeder.releaseProducer()

	select {
	case reply := <-producerDone:
		if string(reply) != ":1\r\n" {
			t.Fatalf("producer reply = %q, want %q", reply, ":1\r\n")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("producer did not complete after release")
	}

	select {
	case reply := <-done:
		expectPopReply(t, reply, "k", "v")
	case <-time.After(2 * time.Second):
		t.Fatal("BLPOP did not wake for the producer")
	}

	fed := feeder.argvSnapshot()
	got := make([][]string, len(fed))
	for i, argv := range fed {
		got[i] = make([]string, len(argv))
		for j, a := range argv {
			got[i][j] = string(a)
		}
	}
	want := [][]string{{"RPUSH", "k", "v"}, {"LPOP", "k"}}
	if len(got) != len(want) {
		t.Fatalf("propagated order = %v, want %v", got, want)
	}
	for i := range want {
		if len(got[i]) != len(want[i]) {
			t.Fatalf("propagated order = %v, want %v", got, want)
		}
		for j := range want[i] {
			if got[i][j] != want[i][j] {
				t.Fatalf("propagated order = %v, want %v", got, want)
			}
		}
	}

	replayDB := db.NewShardedDB()
	replayCtx := &Context{DB: replayDB}
	for _, argv := range fed {
		replayArgv := make([][]byte, len(argv))
		for i, a := range argv {
			replayArgv[i] = bytes.Clone(a)
		}
		DefaultTable.Execute(replayCtx, replayArgv)
	}
	if database.Exists("k") {
		t.Fatal("original DB still has k after BLPOP popped its only element")
	}
	if replayDB.Exists("k") {
		t.Fatal("replay DB has k after replaying propagated argv in order")
	}
}

func TestBRPopWaitsForProducerAndPopsRightmost(t *testing.T) {
	database := db.NewShardedDB()
	done := make(chan []byte, 1)
	go func() {
		done <- DefaultTable.Execute(&Context{DB: database}, blockingPopArgv("BRPOP", "k", "5"))
	}()
	time.Sleep(50 * time.Millisecond)

	producer := &Context{DB: database}
	DefaultTable.Execute(producer, blockingPopArgv("RPUSH", "k", "a", "b"))

	select {
	case reply := <-done:
		expectPopReply(t, reply, "k", "b")
	case <-time.After(2 * time.Second):
		t.Fatal("BRPOP did not wake for the producer")
	}
}

func TestBLPopWakesWhenListRenamedOntoWaitedKey(t *testing.T) {
	database := db.NewShardedDB()
	producer := &Context{DB: database}
	DefaultTable.Execute(producer, blockingPopArgv("RPUSH", "src", "via-rename"))

	database.LockKey("dst")
	done := make(chan []byte, 1)
	go func() {
		done <- DefaultTable.Execute(&Context{DB: database}, blockingPopArgv("BLPOP", "dst", "5"))
	}()
	for spins := 0; spins < 10000000 && database.ListWaiterCount("dst") == 0; spins++ {
		runtime.Gosched()
	}
	if database.ListWaiterCount("dst") == 0 {
		database.UnlockKey("dst")
		t.Fatal("BLPOP did not register a waiter for dst")
	}

	txAcquired := make(chan struct{})
	go func() {
		database.BeginTx()
		close(txAcquired)
	}()
	database.UnlockKey("dst")
	<-txAcquired
	database.EndTx()

	DefaultTable.Execute(producer, blockingPopArgv("RENAME", "src", "dst"))

	select {
	case reply := <-done:
		expectPopReply(t, reply, "dst", "via-rename")
	case <-time.After(2 * time.Second):
		t.Fatal("BLPOP did not wake for rename onto waited key")
	}
}

func TestBLPopCancellationViaDoneReturnsNullWithoutPropagation(t *testing.T) {
	database := db.NewShardedDB()
	feeder := &blockingPopFeeder{}
	cancelled := make(chan struct{})
	ctx := &Context{DB: database, AOF: feeder, Done: cancelled}

	done := make(chan []byte, 1)
	go func() {
		done <- DefaultTable.Execute(ctx, blockingPopArgv("BLPOP", "k", "0"))
	}()
	time.Sleep(50 * time.Millisecond)
	close(cancelled)

	select {
	case reply := <-done:
		if string(reply) != "*-1\r\n" {
			t.Fatalf("cancelled reply = %q, want null array", reply)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("BLPOP did not return after Done closed")
	}
	if fed := feeder.snapshot(); len(fed) != 0 {
		t.Fatalf("cancelled pop propagated %v, want nothing", fed)
	}

	producer := &Context{DB: database}
	DefaultTable.Execute(producer, blockingPopArgv("RPUSH", "k", "still-here"))
	reply := DefaultTable.Execute(producer, blockingPopArgv("BLPOP", "k", "1"))
	expectPopReply(t, reply, "k", "still-here")
}

func TestBLPopPropagatesExactlyOneLPOPForSelectedKey(t *testing.T) {
	feeder := &blockingPopFeeder{}
	ctx := newCtx()
	ctx.AOF = feeder
	run(t, ctx, "RPUSH", "k2", "v2")
	feeder.reset()

	reply := DefaultTable.Execute(ctx, blockingPopArgv("BLPOP", "k1", "k2", "1"))
	expectPopReply(t, reply, "k2", "v2")
	if fed := feeder.snapshot(); len(fed) != 1 || fed[0] != "LPOP k2" {
		t.Fatalf("propagated = %v, want [LPOP k2]", fed)
	}

	run(t, ctx, "RPUSH", "k2", "v3")
	feeder.reset()
	reply = DefaultTable.Execute(ctx, blockingPopArgv("BRPOP", "k1", "k2", "1"))
	expectPopReply(t, reply, "k2", "v3")
	if fed := feeder.snapshot(); len(fed) != 1 || fed[0] != "RPOP k2" {
		t.Fatalf("propagated = %v, want [RPOP k2]", fed)
	}
}

func TestBLPopPopBumpsSelectedKeyVersionForWatch(t *testing.T) {
	database := db.NewShardedDB()
	watchCtx := &Context{DB: database, Tx: NewTxState()}
	popCtx := &Context{DB: database}

	run(t, popCtx, "RPUSH", "k2", "v", "spare")
	run(t, watchCtx, "WATCH", "k2")

	reply := DefaultTable.Execute(popCtx, blockingPopArgv("BLPOP", "k1", "k2", "1"))
	expectPopReply(t, reply, "k2", "v")
	if got := run(t, popCtx, "LLEN", "k2"); got != ":1\r\n" {
		t.Fatalf("LLEN k2 after pop = %q, want :1", got)
	}

	run(t, watchCtx, "MULTI")
	run(t, watchCtx, "SET", "x", "y")
	if got := run(t, watchCtx, "EXEC"); got != "*-1\r\n" {
		t.Fatalf("EXEC after selected-key pop = %q, want aborted null array", got)
	}
}

func TestBLPopTimeoutDoesNotInvalidateWatchOnFirstKey(t *testing.T) {
	database := db.NewShardedDB()
	watchCtx := &Context{DB: database, Tx: NewTxState()}
	popCtx := &Context{DB: database}

	run(t, watchCtx, "WATCH", "k1")

	reply := DefaultTable.Execute(popCtx, blockingPopArgv("BLPOP", "k1", "k2", "0.05"))
	if string(reply) != "*-1\r\n" {
		t.Fatalf("timeout reply = %q, want null array", reply)
	}

	run(t, watchCtx, "MULTI")
	run(t, watchCtx, "SET", "x", "y")
	if got := run(t, watchCtx, "EXEC"); got != "*1\r\n+OK\r\n" {
		t.Fatalf("EXEC after timeout = %q, want *1 +OK", got)
	}
}

func TestBLPopFromSecondKeyDoesNotInvalidateWatchOnFirstKey(t *testing.T) {
	database := db.NewShardedDB()
	watchCtx := &Context{DB: database, Tx: NewTxState()}
	popCtx := &Context{DB: database}

	run(t, popCtx, "RPUSH", "k2", "v", "spare")
	run(t, watchCtx, "WATCH", "k1")

	reply := DefaultTable.Execute(popCtx, blockingPopArgv("BLPOP", "k1", "k2", "1"))
	expectPopReply(t, reply, "k2", "v")

	run(t, watchCtx, "MULTI")
	run(t, watchCtx, "SET", "x", "y")
	if got := run(t, watchCtx, "EXEC"); got != "*1\r\n+OK\r\n" {
		t.Fatalf("EXEC after pop from second key = %q, want *1 +OK", got)
	}
}

func TestBLPopInsideExecDoesNotBlockOnEmptyList(t *testing.T) {
	feeder := &blockingPopFeeder{}
	database := db.NewShardedDB()
	ctx := &Context{DB: database, Tx: NewTxState(), AOF: feeder}

	run(t, ctx, "MULTI")
	if got := run(t, ctx, "BLPOP", "missing", "5"); got != "+QUEUED\r\n" {
		t.Fatalf("queued BLPOP = %q, want QUEUED", got)
	}

	reply := executeWithDeadline(t, ctx, blockingPopArgv("EXEC"))
	if !strings.Contains(string(reply), "*-1\r\n") {
		t.Fatalf("EXEC reply = %q, want nested null array", reply)
	}
	if fed := feeder.snapshot(); len(fed) != 0 {
		t.Fatalf("empty BLPOP in EXEC propagated %v, want nothing", fed)
	}
	if database.Exists("missing") {
		t.Fatal("empty BLPOP in EXEC created the key")
	}
}

func TestBLPopInsideExecPopsNonemptyList(t *testing.T) {
	feeder := &blockingPopFeeder{}
	database := db.NewShardedDB()
	ctx := &Context{DB: database, Tx: NewTxState(), AOF: feeder}

	run(t, ctx, "RPUSH", "k", "v")
	feeder.reset()
	run(t, ctx, "MULTI")
	run(t, ctx, "BLPOP", "k", "5")

	reply := executeWithDeadline(t, ctx, blockingPopArgv("EXEC"))
	expectExecPopReply(t, reply, "k", "v")
	if fed := feeder.snapshot(); len(fed) != 1 || fed[0] != "LPOP k" {
		t.Fatalf("propagated = %v, want [LPOP k]", fed)
	}
}

func expectExecPopReply(t *testing.T, reply []byte, key, val string) {
	t.Helper()
	want := Array([][]byte{Array([][]byte{BulkString([]byte(key)), BulkString([]byte(val))})})
	if !bytes.Equal(reply, want) {
		t.Fatalf("EXEC reply = %q, want %q", reply, want)
	}
}
