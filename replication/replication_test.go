package replication

import (
	"bytes"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/gosuda/gopherdis/db"
	"github.com/gosuda/gopherdis/object"
	"github.com/gosuda/gopherdis/rdb"
)

func TestReplication_BacklogRingBuffer(t *testing.T) {
	bl := NewBacklog(100) // 100 bytes capacity

	// 1. Initial write
	bl.Feed([]byte("hello"))
	first, last := bl.Offsets()
	if first != 0 || last != 5 {
		t.Fatalf("expected offsets 0, 5, got %d, %d", first, last)
	}

	if !bl.CanPartialSync(0) {
		t.Fatalf("expected offset 0 to be valid")
	}

	data := bl.ReadFromOffset(0)
	if string(data) != "hello" {
		t.Fatalf("expected 'hello', got %q", string(data))
	}

	// 2. Overflow ring buffer (write 150 bytes)
	chunk := bytes.Repeat([]byte("A"), 150)
	bl.Feed(chunk)

	first, last = bl.Offsets()
	if last != 155 || first != 55 {
		t.Fatalf("expected offsets 55, 155 after wrap, got %d, %d", first, last)
	}

	if bl.CanPartialSync(10) {
		t.Fatalf("offset 10 should have been evicted")
	}

	if !bl.CanPartialSync(60) {
		t.Fatalf("offset 60 should be in buffer")
	}

	readData := bl.ReadFromOffset(100)
	if len(readData) != 55 {
		t.Fatalf("expected 55 bytes, got %d", len(readData))
	}
}

func applyWrite(database *db.ShardedDB, m *Manager, key, value string, argv [][]byte) {
	database.BeginOp()
	_ = database.Set(key, object.CreateStringObject(value))
	m.FeedCommand(argv)
	database.EndOp()
}
func drainSession(session *ReplicaSession) [][]byte {
	var msgs [][]byte
	for {
		select {
		case msg := <-session.MsgCh:
			msgs = append(msgs, msg)
		default:
			return msgs
		}
	}
}
func snapshotStringValue(t *testing.T, payload []byte, key string) string {
	t.Helper()
	idx := bytes.Index(payload, []byte("\r\n"))
	if idx < 0 {
		t.Fatalf("snapshot payload missing CRLF: %q", payload)
	}
	fresh := db.NewShardedDB()
	if err := rdb.NewDecoder(bytes.NewReader(payload[idx+2:])).Load(fresh); err != nil {
		t.Fatalf("snapshot load failed: %v", err)
	}
	obj, _ := fresh.Get(key)
	if obj == nil {
		t.Fatalf("key %q not found in snapshot", key)
	}
	return string(obj.Bytes())
}
func fullResyncOffset(t *testing.T, header []byte) int64 {
	t.Helper()
	fields := strings.Fields(string(header))
	if len(fields) == 0 {
		t.Fatalf("fullResync header missing offset: %q", header)
	}
	offset, err := strconv.ParseInt(fields[len(fields)-1], 10, 64)
	if err != nil {
		t.Fatalf("parse fullResync offset %q: %v", fields[len(fields)-1], err)
	}
	return offset
}

func TestBacklogWrapAndOversizeExactBytes(t *testing.T) {
	bl := NewBacklog(10)
	bl.Feed([]byte("0123456789ABCDE"))
	first, last := bl.Offsets()
	if first != 5 || last != 15 {
		t.Fatalf("expected offsets 5, 15, got %d, %d", first, last)
	}
	if bl.CanPartialSync(4) {
		t.Fatalf("offset 4 should have been evicted")
	}
	if !bl.CanPartialSync(5) {
		t.Fatalf("offset 5 should be in buffer")
	}
	if data := bl.ReadFromOffset(5); string(data) != "56789ABCDE" {
		t.Fatalf("expected '56789ABCDE' from offset 5, got %q", string(data))
	}
	if data := bl.ReadFromOffset(15); len(data) != 0 {
		t.Fatalf("expected empty from offset 15, got %q", string(data))
	}

	bl8 := NewBacklog(8)
	bl8.Feed([]byte("abcd"))
	bl8.Feed([]byte("efghij"))
	first, last = bl8.Offsets()
	if first != 2 || last != 10 {
		t.Fatalf("expected offsets 2, 10, got %d, %d", first, last)
	}
	if data := bl8.ReadFromOffset(2); string(data) != "cdefghij" {
		t.Fatalf("expected 'cdefghij' from offset 2, got %q", string(data))
	}
	if data := bl8.ReadFromOffset(9); string(data) != "j" {
		t.Fatalf("expected 'j' from offset 9, got %q", string(data))
	}
}

func TestPSyncFullSnapshotThenQueuedIncrement(t *testing.T) {
	database := db.NewShardedDB()
	m := NewManager(database)
	applyWrite(database, m, "counter", "41", [][]byte{[]byte("SET"), []byte("counter"), []byte("41")})
	_, _, _, _, offset1 := m.MasterInfo()
	session, header, payload, err := m.HandlePSync("unknown", -1)
	if err != nil {
		t.Fatalf("HandlePSync failed: %v", err)
	}
	if session == nil {
		t.Fatalf("expected non-nil replica session")
	}
	defer m.UnregisterReplica(session)
	if got := fullResyncOffset(t, header); got != offset1 {
		t.Fatalf("expected fullResync offset %d, got %d", offset1, got)
	}
	if got := snapshotStringValue(t, payload, "counter"); got != "41" {
		t.Fatalf("expected snapshot counter %q, got %q", "41", got)
	}
	if msgs := drainSession(session); len(msgs) != 1 || string(msgs[0]) != "*2\r\n$6\r\nSELECT\r\n$1\r\n0\r\n" {
		t.Fatalf("expected only SELECT preamble after full resync, got %q", msgs)
	}
	applyWrite(database, m, "counter", "42", [][]byte{[]byte("INCR"), []byte("counter")})
	if msgs := drainSession(session); len(msgs) != 1 || string(msgs[0]) != "*2\r\n$4\r\nINCR\r\n$7\r\ncounter\r\n" {
		t.Fatalf("expected only INCR response after full resync, got %q", msgs)
	}
}

func TestPSyncBoundaryWriteInSnapshotXorQueue(t *testing.T) {
	for i := 0; i < 24; i++ {
		database := db.NewShardedDB()
		m := NewManager(database)
		applyWrite(database, m, "counter", "seed-41", [][]byte{[]byte("SET"), []byte("counter"), []byte("seed-41")})
		_, _, _, _, seedOffset := m.MasterInfo()
		incrementBytes := []byte("*2\r\n$4\r\nINCR\r\n$7\r\ncounter\r\n")
		start := make(chan struct{})
		var wg sync.WaitGroup
		var session *ReplicaSession
		var header, payload []byte
		var err error
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			applyWrite(database, m, "counter", "boundary-42", [][]byte{[]byte("INCR"), []byte("counter")})
		}()
		go func() {
			defer wg.Done()
			<-start
			session, header, payload, err = m.HandlePSync("", -1)
		}()
		close(start)
		wg.Wait()
		if err != nil {
			t.Fatalf("iteration %d: HandlePSync failed: %v", i, err)
		}
		if session == nil {
			t.Fatalf("iteration %d: expected non-nil replica session", i)
		}
		value := snapshotStringValue(t, payload, "counter")
		msgs := drainSession(session)
		if len(msgs) == 0 {
			t.Fatalf("iteration %d: expected SELECT preamble, got no messages (value=%q)", i, value)
		}
		if string(msgs[0]) != "*2\r\n$6\r\nSELECT\r\n$1\r\n0\r\n" {
			t.Fatalf("iteration %d: expected SELECT preamble, got %q", i, msgs[0])
		}
		if value == "boundary-42" {
			if got := fullResyncOffset(t, header); got != seedOffset+int64(len(incrementBytes)) {
				t.Fatalf("iteration %d: boundary write in snapshot: expected header offset %d, got %d", i, seedOffset+int64(len(incrementBytes)), got)
			}
			if len(msgs) != 1 {
				t.Fatalf("iteration %d: boundary write in snapshot: expected only SELECT preamble, got %q", i, msgs)
			}
		} else if value == "seed-41" {
			if got := fullResyncOffset(t, header); got != seedOffset {
				t.Fatalf("iteration %d: boundary write queued: expected header offset %d, got %d", i, seedOffset, got)
			}
			if len(msgs) != 2 {
				t.Fatalf("iteration %d: boundary write queued: expected SELECT preamble and INCR, got %q", i, msgs)
			}
			if !bytes.Equal(msgs[1], incrementBytes) {
				t.Fatalf("iteration %d: boundary write queued: expected INCR %q, got %q", i, incrementBytes, msgs[1])
			}
		} else {
			t.Fatalf("iteration %d: unexpected snapshot counter %q", i, value)
		}
		m.UnregisterReplica(session)
	}
}

func TestPSyncPartialSyncExactDiff(t *testing.T) {
	database := db.NewShardedDB()
	m := NewManager(database)
	applyWrite(database, m, "counter", "41", [][]byte{[]byte("SET"), []byte("counter"), []byte("41")})
	_, _, _, _, offset1 := m.MasterInfo()
	applyWrite(database, m, "counter", "42", [][]byte{[]byte("INCR"), []byte("counter")})
	_, _, _, replID, _ := m.MasterInfo()
	session, header, diff, err := m.HandlePSync(replID, offset1)
	if err != nil {
		t.Fatalf("HandlePSync failed: %v", err)
	}
	if session == nil {
		t.Fatalf("expected non-nil replica session")
	}
	defer m.UnregisterReplica(session)
	if got, want := string(header), "+CONTINUE "+replID+"\r\n"; got != want {
		t.Fatalf("expected header %q, got %q", want, got)
	}
	if got, want := string(diff), "*2\r\n$4\r\nINCR\r\n$7\r\ncounter\r\n"; got != want {
		t.Fatalf("expected diff %q, got %q", want, got)
	}
	if msgs := drainSession(session); len(msgs) != 1 || string(msgs[0]) != "*2\r\n$6\r\nSELECT\r\n$1\r\n0\r\n" {
		t.Fatalf("expected only SELECT preamble after partial resync, got %q", msgs)
	}
	_, _, _, _, offset2 := m.MasterInfo()
	session2, header2, payload2, err := m.HandlePSync(replID, offset2+100)
	if err != nil {
		t.Fatalf("HandlePSync with out-of-range offset failed: %v", err)
	}
	if session2 == nil {
		t.Fatalf("expected non-nil replica session for full resync")
	}
	defer m.UnregisterReplica(session2)
	if got := fullResyncOffset(t, header2); got != offset2 {
		t.Fatalf("expected fullResync offset %d, got %d", offset2, got)
	}
	if got := snapshotStringValue(t, payload2, "counter"); got != "42" {
		t.Fatalf("expected snapshot counter %q, got %q", "42", got)
	}
}

func TestOverflowedReplicaDisconnectedOthersUnaffected(t *testing.T) {
	m := NewManager(db.NewShardedDB())
	slow := m.RegisterReplica()
	fast := m.RegisterReplica()
	if slow == nil || fast == nil {
		t.Fatalf("expected non-nil replica sessions, got slow=%v fast=%v", slow, fast)
	}
	fastCount := 0
	for i := 0; i < 1100; i++ {
		m.FeedCommand([][]byte{[]byte("INCR"), []byte("counter")})
		fastCount += len(drainSession(fast))
	}
	if fastCount != 1101 {
		t.Fatalf("expected fast replica to receive 1101 messages, got %d", fastCount)
	}
	select {
	case <-slow.Done:
	default:
		t.Fatalf("expected overflowed slow replica Done channel to be closed")
	}
	select {
	case <-fast.Done:
		t.Fatalf("expected fast replica Done channel to remain open")
	default:
	}
	var slowMsgs [][]byte
slowDrain:
	for {
		select {
		case msg, ok := <-slow.MsgCh:
			if !ok {
				break slowDrain
			}
			slowMsgs = append(slowMsgs, msg)
		default:
			break slowDrain
		}
	}
	if len(slowMsgs) != 1024 {
		t.Fatalf("expected slow replica to have 1024 buffered messages, got %d", len(slowMsgs))
	}
	m.mu.RLock()
	_, slowPresent := m.replicas[slow.ID]
	_, fastPresent := m.replicas[fast.ID]
	m.mu.RUnlock()
	if slowPresent {
		t.Fatalf("expected overflowed slow replica to be removed from replicas map")
	}
	if !fastPresent {
		t.Fatalf("expected fast replica to remain in replicas map")
	}
	m.UnregisterReplica(slow)
	m.UnregisterReplica(fast)
}

func TestPSyncFullSyncWithoutDatabaseErrors(t *testing.T) {
	m := NewManager(nil)
	session, _, _, err := m.HandlePSync("", -1)
	if err == nil {
		t.Fatalf("expected HandlePSync without database to return error")
	}
	if session != nil {
		t.Fatalf("expected nil replica session without database, got %v", session)
	}
	m.mu.RLock()
	n := len(m.replicas)
	m.mu.RUnlock()
	if n != 0 {
		t.Fatalf("expected replicas map to be empty without database, got %d replicas", n)
	}
}
