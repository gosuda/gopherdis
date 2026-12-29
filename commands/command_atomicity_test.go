package commands

import (
	"bytes"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gosuda/gopherdis/db"
)

func atomicityArgv(args ...string) [][]byte {
	argv := make([][]byte, len(args))
	for i, arg := range args {
		argv[i] = []byte(arg)
	}
	return argv
}

func atomicityCmd(ctx *Context, args ...string) []byte {
	return DefaultTable.Execute(ctx, atomicityArgv(args...))
}

func parseAtomicityMGET(reply []byte) ([][]byte, bool) {
	if len(reply) < 4 || reply[0] != '*' {
		return nil, false
	}
	rest := reply[1:]
	end := bytes.Index(rest, []byte("\r\n"))
	if end < 0 {
		return nil, false
	}
	count, err := strconv.Atoi(string(rest[:end]))
	if err != nil || count < 0 {
		return nil, false
	}
	rest = rest[end+2:]
	elements := make([][]byte, 0, count)
	for range count {
		if len(rest) < 4 || rest[0] != '$' {
			return nil, false
		}
		end = bytes.Index(rest, []byte("\r\n"))
		if end < 0 {
			return nil, false
		}
		size, err := strconv.Atoi(string(rest[1:end]))
		if err != nil || size < -1 {
			return nil, false
		}
		rest = rest[end+2:]
		if size == -1 {
			elements = append(elements, nil)
			continue
		}
		if len(rest) < size+2 {
			return nil, false
		}
		value := make([]byte, size)
		copy(value, rest[:size])
		elements = append(elements, value)
		rest = rest[size+2:]
	}
	return elements, true
}

func atomicityRunBounded(t *testing.T, fn func() []byte) []byte {
	t.Helper()
	done := make(chan []byte, 1)
	go func() { done <- fn() }()
	select {
	case reply := <-done:
		return reply
	case <-time.After(5 * time.Second):
		t.Fatal("command did not complete within 5s; transaction lock reacquired or deadlocked")
		return nil
	}
}

func TestMultiKeyMSETAndDELAreAtomicToConcurrentMGET(t *testing.T) {
	database := db.NewShardedDB()

	const keyCount = 24
	const generations = 120

	keys := make([]string, keyCount)
	mgetArgs := make([]string, 0, keyCount+1)
	mgetArgs = append(mgetArgs, "MGET")
	for i := range keyCount {
		keys[i] = fmt.Sprintf("atomicity-key-%d", i)
		mgetArgs = append(mgetArgs, keys[i])
	}
	mgetArgv := atomicityArgv(mgetArgs...)

	start := make(chan struct{})
	torn := make(chan string, 1)
	writerDone := atomic.Bool{}

	reportTorn := func(msg string) {
		select {
		case torn <- msg:
		default:
		}
	}

	var readerWG sync.WaitGroup
	readerWG.Add(1)
	go func() {
		defer readerWG.Done()
		ctx := &Context{DB: database}
		<-start
		for {
			elements, ok := parseAtomicityMGET(DefaultTable.Execute(ctx, mgetArgv))
			if !ok || len(elements) != keyCount {
				reportTorn("unparseable MGET reply")
				return
			}
			for i := 1; i < keyCount; i++ {
				if (elements[i] == nil) != (elements[0] == nil) ||
					(elements[i] != nil && !bytes.Equal(elements[i], elements[0])) {
					reportTorn(fmt.Sprintf("torn snapshot: key %s=%q differs from key %s=%q", keys[i], elements[i], keys[0], elements[0]))
					return
				}
			}
			if writerDone.Load() {
				return
			}
		}
	}()

	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		defer writerDone.Store(true)
		ctx := &Context{DB: database}
		<-start
		for generation := 1; generation <= generations; generation++ {
			value := strconv.Itoa(generation)
			msetArgs := make([]string, 0, 1+2*keyCount)
			msetArgs = append(msetArgs, "MSET")
			for _, key := range keys {
				msetArgs = append(msetArgs, key, value)
			}
			if reply := atomicityCmd(ctx, msetArgs...); len(reply) == 0 || reply[0] == '-' {
				t.Errorf("MSET generation %d failed: %q", generation, reply)
				return
			}
			if reply := atomicityCmd(ctx, append([]string{"DEL"}, keys...)...); len(reply) == 0 || reply[0] == '-' {
				t.Errorf("DEL generation %d failed: %q", generation, reply)
				return
			}
		}
	}()

	close(start)
	writerWG.Wait()
	writerDone.Store(true)
	readerWG.Wait()

	select {
	case msg := <-torn:
		t.Fatal(msg)
	default:
	}

	elements, ok := parseAtomicityMGET(atomicityCmd(&Context{DB: database}, mgetArgs...))
	if !ok || len(elements) != keyCount {
		t.Fatalf("final MGET reply not parseable: %v", elements)
	}
	for i, value := range elements {
		if value != nil {
			t.Fatalf("final DEL left key %s=%q", keys[i], value)
		}
	}
}

func TestAtomicMultiKeyVariantsTakeExclusiveTransactionLock(t *testing.T) {
	cases := []struct {
		name string
		argv []string
		seed bool
	}{
		{"mset", []string{"MSET", "at-mk1", "v1", "at-mk2", "v2"}, false},
		{"msetnx", []string{"MSETNX", "at-mk1", "v1", "at-mk2", "v2"}, false},
		{"msetex", []string{"MSETEX", "2", "at-mk1", "v1", "at-mk2", "v2"}, false},
		{"del", []string{"DEL", "at-mk1", "at-mk2"}, true},
		{"unlink", []string{"UNLINK", "at-mk1", "at-mk2"}, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			database := db.NewShardedDB()
			ctx := &Context{DB: database}
			if tc.seed {
				atomicityCmd(ctx, "SET", "at-mk1", "old1")
				atomicityCmd(ctx, "SET", "at-mk2", "old2")
			}

			database.BeginOp()
			done := make(chan []byte, 1)
			go func() { done <- DefaultTable.Execute(&Context{DB: database}, atomicityArgv(tc.argv...)) }()

			var reply []byte
			completedWhileShared := false
			select {
			case reply = <-done:
				completedWhileShared = true
			case <-time.After(150 * time.Millisecond):
			}
			database.EndOp()
			if !completedWhileShared {
				select {
				case reply = <-done:
				case <-time.After(5 * time.Second):
					t.Fatal("multi-key command did not complete after shared lock released")
				}
			}
			if completedWhileShared {
				t.Fatalf("multi-key %s completed while a shared operation held the transaction lock; %q", tc.name, reply)
			}
			if len(reply) == 0 || reply[0] == '-' {
				t.Fatalf("multi-key %s failed after acquiring exclusive lock: %q", tc.name, reply)
			}
		})
	}
}

func TestSingleKeyCommandsKeepSharedTransactionLock(t *testing.T) {
	cases := []struct {
		name string
		argv []string
		seed bool
	}{
		{"mget-one-key", []string{"MGET", "at-sk"}, true},
		{"get", []string{"GET", "at-sk"}, true},
		{"mset-one-pair", []string{"MSET", "at-sk", "solo"}, false},
		{"msetnx-one-pair", []string{"MSETNX", "at-sk2", "solo"}, false},
		{"msetex-one-pair", []string{"MSETEX", "1", "at-sk3", "solo"}, false},
		{"del-one-key", []string{"DEL", "at-sk"}, true},
		{"unlink-one-key", []string{"UNLINK", "at-sk"}, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			database := db.NewShardedDB()
			if tc.seed {
				atomicityCmd(&Context{DB: database}, "SET", "at-sk", "seed")
			}

			database.BeginOp()
			reply := atomicityRunBounded(t, func() []byte {
				return DefaultTable.Execute(&Context{DB: database}, atomicityArgv(tc.argv...))
			})
			database.EndOp()

			if len(reply) == 0 || reply[0] == '-' {
				t.Fatalf("single-key %s failed under shared lock: %q", tc.name, reply)
			}
		})
	}
}

func TestExecMultiKeyCommandsDoNotReacquireTransactionLock(t *testing.T) {
	database := db.NewShardedDB()
	ctx := &Context{DB: database, Tx: NewTxState()}

	if reply := atomicityCmd(ctx, "MULTI"); string(reply) != "+OK\r\n" {
		t.Fatalf("MULTI reply %q", reply)
	}
	for _, queued := range [][]string{
		{"MSET", "at-exec-a", "1", "at-exec-b", "2"},
		{"MGET", "at-exec-a", "at-exec-b"},
		{"DEL", "at-exec-a", "at-exec-b"},
		{"MSET", "at-exec-a", "x", "at-exec-b", "y"},
	} {
		if reply := atomicityCmd(ctx, queued...); string(reply) != "+QUEUED\r\n" {
			t.Fatalf("queue %v reply %q", queued, reply)
		}
	}

	reply := atomicityRunBounded(t, func() []byte {
		return atomicityCmd(ctx, "EXEC")
	})
	if !bytes.HasPrefix(reply, []byte("*4\r\n")) {
		t.Fatalf("EXEC reply %q", reply)
	}
	if !bytes.Contains(reply, []byte(":2\r\n")) {
		t.Fatalf("EXEC reply missing DEL count 2: %q", reply)
	}

	if got := atomicityCmd(ctx, "GET", "at-exec-a"); string(got) != "$1\r\nx\r\n" {
		t.Fatalf("EXEC MSET first key lost: %q", got)
	}
	if got := atomicityCmd(ctx, "GET", "at-exec-b"); string(got) != "$1\r\ny\r\n" {
		t.Fatalf("EXEC MSET second key lost: %q", got)
	}
}
