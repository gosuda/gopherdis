package commands

import (
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gosuda/gopherdis/db"
)

type waitCall struct {
	target  int64
	num     int
	timeout time.Duration
	done    <-chan struct{}
}

type fakeReplication struct {
	mu            sync.Mutex
	offset        int64
	ackCount      int
	calls         []waitCall
	countTargets  []int64
	block         bool
	release       chan struct{}
	entered       chan struct{}
	enteredOnce   sync.Once
	waitWasCalled bool
}

func (f *fakeReplication) FeedCommand(argv [][]byte) {
	f.FeedCommandWithOffset(argv)
}

func (f *fakeReplication) FeedCommandWithOffset(argv [][]byte) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.offset += 100
	return f.offset
}

func (f *fakeReplication) ReplicaOf(host string, port int) {}

func (f *fakeReplication) Role() string { return "master" }

func (f *fakeReplication) ReplicaACKCount(targetOffset int64) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.countTargets = append(f.countTargets, targetOffset)
	return f.ackCount
}

func (f *fakeReplication) WaitForReplicas(targetOffset int64, numReplicas int, timeout time.Duration, done <-chan struct{}) int {
	f.mu.Lock()
	f.calls = append(f.calls, waitCall{target: targetOffset, num: numReplicas, timeout: timeout, done: done})
	f.waitWasCalled = true
	entered := f.entered
	release := f.release
	block := f.block
	satisfied := f.ackCount >= numReplicas
	count := f.ackCount
	f.mu.Unlock()

	if entered != nil {
		f.enteredOnce.Do(func() { close(entered) })
	}
	if block {
		<-release
		return count
	}
	if satisfied {
		return count
	}
	var timeoutCh <-chan time.Time
	if timeout > 0 {
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		timeoutCh = timer.C
	}
	select {
	case <-done:
		return count
	case <-timeoutCh:
		return count
	}
}

func (f *fakeReplication) snapshotCalls() []waitCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

func (f *fakeReplication) snapshotCountTargets() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.countTargets)
}

func waitTestCtx(database *db.ShardedDB, repl *fakeReplication) *Context {
	return &Context{DB: database, Replication: repl, Tx: NewTxState()}
}

func TestWaitUsesOffsetFromThisClientsOwnWrites(t *testing.T) {
	database := db.NewShardedDB()
	fake := &fakeReplication{ackCount: 1}
	ctxA := waitTestCtx(database, fake)
	ctxB := waitTestCtx(database, fake)

	DefaultTable.Execute(ctxA, [][]byte{[]byte("SET"), []byte("a"), []byte("1")})
	DefaultTable.Execute(ctxB, [][]byte{[]byte("SET"), []byte("b"), []byte("1")})
	DefaultTable.Execute(ctxB, [][]byte{[]byte("SET"), []byte("b"), []byte("2")})

	if ctxA.replOffset != 100 {
		t.Fatalf("client A offset = %d, want 100", ctxA.replOffset)
	}
	if ctxB.replOffset != 300 {
		t.Fatalf("client B offset = %d, want 300", ctxB.replOffset)
	}

	reply := DefaultTable.Execute(ctxA, [][]byte{[]byte("WAIT"), []byte("1"), []byte("1000")})
	if string(reply) != ":1\r\n" {
		t.Fatalf("WAIT from A = %q, want :1", reply)
	}
	reply = DefaultTable.Execute(ctxB, [][]byte{[]byte("WAIT"), []byte("1"), []byte("1000")})
	if string(reply) != ":1\r\n" {
		t.Fatalf("WAIT from B = %q, want :1", reply)
	}

	calls := fake.snapshotCalls()
	if len(calls) != 2 {
		t.Fatalf("wait calls = %d, want 2", len(calls))
	}
	if calls[0].target != 100 {
		t.Fatalf("WAIT from A target = %d, want its own offset 100", calls[0].target)
	}
	if calls[1].target != 300 {
		t.Fatalf("WAIT from B target = %d, want its own offset 300", calls[1].target)
	}
	if calls[0].timeout != time.Second || calls[1].timeout != time.Second {
		t.Fatalf("wait timeouts = %v, %v, want 1s each", calls[0].timeout, calls[1].timeout)
	}
}

func TestWaitWithNoWritesUsesOffsetZeroAndPassesDone(t *testing.T) {
	database := db.NewShardedDB()
	fake := &fakeReplication{ackCount: 0}
	done := make(chan struct{})
	close(done)
	ctx := waitTestCtx(database, fake)
	ctx.Done = done

	reply := DefaultTable.Execute(ctx, [][]byte{[]byte("WAIT"), []byte("1"), []byte("0")})
	if string(reply) != ":0\r\n" {
		t.Fatalf("WAIT = %q, want :0", reply)
	}
	calls := fake.snapshotCalls()
	if len(calls) != 1 {
		t.Fatalf("wait calls = %d, want 1", len(calls))
	}
	if calls[0].target != 0 {
		t.Fatalf("wait target = %d, want 0 for client with no writes", calls[0].target)
	}
	if calls[0].done == nil {
		t.Fatalf("wait done channel = nil, want ctx.Done")
	}
	select {
	case <-calls[0].done:
	default:
		t.Fatalf("wait done channel is not ctx.Done")
	}
}

func TestWaitTimeoutAndZeroReplicas(t *testing.T) {
	database := db.NewShardedDB()
	fake := &fakeReplication{ackCount: 0}
	ctx := waitTestCtx(database, fake)

	reply := DefaultTable.Execute(ctx, [][]byte{[]byte("WAIT"), []byte("1"), []byte("40")})
	if string(reply) != ":0\r\n" {
		t.Fatalf("timed out WAIT = %q, want :0", reply)
	}
	calls := fake.snapshotCalls()
	if len(calls) != 1 || calls[0].timeout != 40*time.Millisecond {
		t.Fatalf("wait calls = %+v, want one call with 40ms timeout", calls)
	}

	reply = DefaultTable.Execute(ctx, [][]byte{[]byte("WAIT"), []byte("0"), []byte("1000")})
	if string(reply) != ":0\r\n" {
		t.Fatalf("WAIT 0 = %q, want :0", reply)
	}
	if got := len(fake.snapshotCalls()); got != 1 {
		t.Fatalf("wait calls after WAIT 0 = %d, want 1 (no new wait)", got)
	}

	ctxNoRepl := &Context{DB: database, Tx: NewTxState()}
	reply = DefaultTable.Execute(ctxNoRepl, [][]byte{[]byte("WAIT"), []byte("1"), []byte("1000")})
	if string(reply) != ":0\r\n" {
		t.Fatalf("WAIT without replication = %q, want :0", reply)
	}
}

func TestWaitRejectsInvalidArguments(t *testing.T) {
	database := db.NewShardedDB()
	fake := &fakeReplication{ackCount: 1}
	ctx := waitTestCtx(database, fake)

	cases := [][]string{
		{"WAIT", "-1", "100"},
		{"WAIT", "1", "-1"},
		{"WAIT", "x", "100"},
		{"WAIT", "1", "x"},
	}
	for _, tc := range cases {
		argv := make([][]byte, len(tc))
		for i, s := range tc {
			argv[i] = []byte(s)
		}
		reply := DefaultTable.Execute(ctx, argv)
		if !strings.HasPrefix(string(reply), "-ERR ") {
			t.Fatalf("WAIT %v = %q, want error", tc, reply)
		}
	}
	if got := len(fake.snapshotCalls()); got != 0 {
		t.Fatalf("wait calls after invalid args = %d, want 0", got)
	}
}

func TestWaitInsideTransactionIsNonBlocking(t *testing.T) {
	database := db.NewShardedDB()
	fake := &fakeReplication{ackCount: 1, block: true, release: make(chan struct{})}
	defer close(fake.release)
	ctx := waitTestCtx(database, fake)

	DefaultTable.Execute(ctx, [][]byte{[]byte("SET"), []byte("k"), []byte("v")})
	reply := DefaultTable.Execute(ctx, [][]byte{[]byte("MULTI")})
	if string(reply) != "+OK\r\n" {
		t.Fatalf("MULTI = %q, want +OK", reply)
	}
	reply = DefaultTable.Execute(ctx, [][]byte{[]byte("WAIT"), []byte("1"), []byte("1000")})
	if string(reply) != "+QUEUED\r\n" {
		t.Fatalf("queued WAIT = %q, want +QUEUED", reply)
	}
	reply = DefaultTable.Execute(ctx, [][]byte{[]byte("EXEC")})
	if !strings.Contains(string(reply), ":1\r\n") {
		t.Fatalf("EXEC with WAIT = %q, want element :1", reply)
	}
	fake.mu.Lock()
	waitCalled := fake.waitWasCalled
	fake.mu.Unlock()
	if waitCalled {
		t.Fatalf("WAIT inside EXEC called blocking wait")
	}
	targets := fake.snapshotCountTargets()
	if len(targets) != 1 || targets[0] != 100 {
		t.Fatalf("ACK count targets = %v, want [100]", targets)
	}
}

func TestWaitOutsideTransactionDoesNotHoldDBOpLock(t *testing.T) {
	database := db.NewShardedDB()
	fake := &fakeReplication{ackCount: 0, block: true, release: make(chan struct{}), entered: make(chan struct{})}
	ctxWait := waitTestCtx(database, fake)

	waitResult := make(chan string, 1)
	go func() {
		reply := DefaultTable.Execute(ctxWait, [][]byte{[]byte("WAIT"), []byte("1"), []byte("0")})
		waitResult <- string(reply)
	}()
	select {
	case <-fake.entered:
	case <-time.After(2 * time.Second):
		close(fake.release)
		t.Fatalf("WAIT did not reach blocking wait")
	}

	ctxExec := waitTestCtx(database, fake)
	DefaultTable.Execute(ctxExec, [][]byte{[]byte("MULTI")})
	DefaultTable.Execute(ctxExec, [][]byte{[]byte("SET"), []byte("other"), []byte("v")})
	execResult := make(chan string, 1)
	go func() {
		reply := DefaultTable.Execute(ctxExec, [][]byte{[]byte("EXEC")})
		execResult <- string(reply)
	}()
	select {
	case reply := <-execResult:
		if !strings.Contains(reply, "+OK") {
			t.Fatalf("EXEC while WAIT blocked = %q, want +OK element", reply)
		}
	case <-time.After(2 * time.Second):
		close(fake.release)
		<-execResult
		t.Fatalf("EXEC blocked behind WAIT")
	}

	close(fake.release)
	select {
	case reply := <-waitResult:
		if reply != ":0\r\n" {
			t.Fatalf("blocked WAIT = %q, want :0", reply)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("WAIT did not return after release")
	}
}
