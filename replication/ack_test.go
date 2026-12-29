package replication

import (
	"testing"
	"time"

	"github.com/gosuda/gopherdis/db"
)

func TestFeedCommandWithOffsetReturnsOffsetInSameStep(t *testing.T) {
	m := NewManager(db.NewShardedDB())

	setBytes := "*3\r\n$3\r\nSET\r\n$7\r\ncounter\r\n$2\r\n41\r\n"
	incrBytes := "*2\r\n$4\r\nINCR\r\n$7\r\ncounter\r\n"

	if got := m.FeedCommandWithOffset(nil); got != 0 {
		t.Fatalf("empty feed offset = %d, want 0", got)
	}
	if got, want := m.FeedCommandWithOffset([][]byte{[]byte("SET"), []byte("counter"), []byte("41")}), int64(len(setBytes)); got != want {
		t.Fatalf("first feed offset = %d, want %d", got, want)
	}
	if got, want := m.FeedCommandWithOffset([][]byte{[]byte("INCR"), []byte("counter")}), int64(len(setBytes)+len(incrBytes)); got != want {
		t.Fatalf("second feed offset = %d, want %d", got, want)
	}
	if got := m.FeedCommandWithOffset(nil); got != int64(len(setBytes)+len(incrBytes)) {
		t.Fatalf("empty feed after writes offset = %d, want unchanged %d", got, len(setBytes)+len(incrBytes))
	}
	if _, _, _, _, offset := m.MasterInfo(); offset != int64(len(setBytes)+len(incrBytes)) {
		t.Fatalf("master offset = %d, want %d", offset, len(setBytes)+len(incrBytes))
	}
}

func TestReplicaACKBoundToSessionWithDistinctOffsets(t *testing.T) {
	m := NewManager(db.NewShardedDB())
	first := m.RegisterReplica()
	second := m.RegisterReplica()
	if first == nil || second == nil {
		t.Fatalf("expected sessions, got first=%v second=%v", first, second)
	}
	defer m.UnregisterReplica(first)

	offset1 := m.FeedCommandWithOffset([][]byte{[]byte("SET"), []byte("counter"), []byte("41")})
	offset2 := m.FeedCommandWithOffset([][]byte{[]byte("INCR"), []byte("counter")})
	if offset2 <= offset1 {
		t.Fatalf("expected distinct offsets, got %d and %d", offset1, offset2)
	}

	if !m.RecordReplicaACK(first, offset1) {
		t.Fatalf("expected ACK from registered session to be recorded")
	}
	if got := m.ReplicaACKCount(offset1); got != 1 {
		t.Fatalf("ACK count at offset1 = %d, want 1", got)
	}
	if got := m.ReplicaACKCount(offset2); got != 0 {
		t.Fatalf("ACK count at offset2 = %d, want 0", got)
	}

	if !m.RecordReplicaACK(second, offset1) {
		t.Fatalf("expected ACK from second registered session to be recorded")
	}
	if got := m.ReplicaACKCount(offset2); got != 0 {
		t.Fatalf("ACK count at offset2 after low ACK = %d, want 0", got)
	}

	m.RecordReplicaACK(first, 0)
	if got := m.ReplicaACKCount(offset1); got != 2 {
		t.Fatalf("ACK count at offset1 after stale low ACK = %d, want 2", got)
	}

	if !m.RecordReplicaACK(second, offset2) {
		t.Fatalf("expected second session ACK at offset2 to be recorded")
	}
	if got := m.ReplicaACKCount(offset2); got != 1 {
		t.Fatalf("ACK count at offset2 = %d, want 1", got)
	}

	m.UnregisterReplica(second)
	if got := m.ReplicaACKCount(offset1); got != 1 {
		t.Fatalf("ACK count at offset1 after disconnect = %d, want 1", got)
	}
	if got := m.ReplicaACKCount(offset2); got != 0 {
		t.Fatalf("ACK count at offset2 after disconnect = %d, want 0", got)
	}
	if m.RecordReplicaACK(second, offset2) {
		t.Fatalf("expected ACK from unregistered session to be rejected")
	}
	if got := m.ReplicaACKCount(offset2); got != 0 {
		t.Fatalf("ACK count at offset2 after stale ACK = %d, want 0", got)
	}

	ghost := &ReplicaSession{ID: 9999, MsgCh: make(chan []byte, 1), Done: make(chan struct{})}
	if m.RecordReplicaACK(ghost, offset2) {
		t.Fatalf("expected ACK from never-registered session to be rejected")
	}
	if m.RecordReplicaACK(nil, offset1) {
		t.Fatalf("expected ACK from nil session to be rejected")
	}
	if m.RecordReplicaACK(first, -1) {
		t.Fatalf("expected negative ACK to be rejected")
	}
	if got := m.ReplicaACKCount(offset2); got != 0 {
		t.Fatalf("ACK count at offset2 after rejected ACKs = %d, want 0", got)
	}
}

func TestWaitForReplicasReturnsWhenACKArrives(t *testing.T) {
	m := NewManager(db.NewShardedDB())
	session := m.RegisterReplica()
	if session == nil {
		t.Fatalf("expected session")
	}
	defer m.UnregisterReplica(session)
	target := m.FeedCommandWithOffset([][]byte{[]byte("SET"), []byte("k"), []byte("v")})

	result := make(chan int, 1)
	go func() {
		result <- m.WaitForReplicas(target, 1, 0, nil)
	}()
	if !m.RecordReplicaACK(session, target) {
		t.Fatalf("expected ACK to be recorded")
	}
	select {
	case got := <-result:
		if got != 1 {
			t.Fatalf("wait result = %d, want 1", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("wait did not return after ACK")
	}
}

func TestWaitForReplicasTimeoutReturnsCurrentCount(t *testing.T) {
	m := NewManager(db.NewShardedDB())
	first := m.RegisterReplica()
	second := m.RegisterReplica()
	defer m.UnregisterReplica(first)
	defer m.UnregisterReplica(second)
	target := m.FeedCommandWithOffset([][]byte{[]byte("SET"), []byte("k"), []byte("v")})
	m.RecordReplicaACK(first, target)

	if got := m.ReplicaACKCount(target); got != 1 {
		t.Fatalf("ACK count = %d, want 1", got)
	}
	if got := m.WaitForReplicas(target, 2, 50*time.Millisecond, nil); got != 1 {
		t.Fatalf("timeout wait result = %d, want 1", got)
	}
	if got := m.WaitForReplicas(target, 1, 0, nil); got != 1 {
		t.Fatalf("already-satisfied wait result = %d, want 1", got)
	}
}

func TestWaitForReplicasCancellationReturnsCurrentCount(t *testing.T) {
	m := NewManager(db.NewShardedDB())
	first := m.RegisterReplica()
	defer m.UnregisterReplica(first)
	target := m.FeedCommandWithOffset([][]byte{[]byte("SET"), []byte("k"), []byte("v")})

	done := make(chan struct{})
	close(done)
	if got := m.WaitForReplicas(target, 1, 0, done); got != 0 {
		t.Fatalf("cancelled wait result = %d, want 0", got)
	}
	m.RecordReplicaACK(first, target)
	if got := m.WaitForReplicas(target, 2, 0, done); got != 1 {
		t.Fatalf("cancelled wait with one ACK result = %d, want 1", got)
	}
}

func TestWaitForReplicasZeroTargetRequiresRecordedACK(t *testing.T) {
	m := NewManager(db.NewShardedDB())
	session := m.RegisterReplica()
	defer m.UnregisterReplica(session)

	if got := m.ReplicaACKCount(0); got != 0 {
		t.Fatalf("ACK count at 0 without ACK = %d, want 0", got)
	}
	if got := m.WaitForReplicas(0, 1, 30*time.Millisecond, nil); got != 0 {
		t.Fatalf("wait at 0 without ACK = %d, want 0", got)
	}
	if !m.RecordReplicaACK(session, 0) {
		t.Fatalf("expected ACK 0 to be recorded")
	}
	if got := m.ReplicaACKCount(0); got != 1 {
		t.Fatalf("ACK count at 0 after ACK = %d, want 1", got)
	}
	if got := m.WaitForReplicas(0, 1, 0, nil); got != 1 {
		t.Fatalf("wait at 0 after ACK = %d, want 1", got)
	}
}

func TestStreamOffsetExcludesOutOfBandCommands(t *testing.T) {
	if !isSelectPreamble([][]byte{[]byte("SELECT"), []byte("0")}) {
		t.Fatalf("expected SELECT preamble to be excluded from stream offset")
	}
	if !isMasterPingOrGetAck([][]byte{[]byte("PING")}) {
		t.Fatalf("expected PING to be excluded from stream offset")
	}
	if !isMasterPingOrGetAck([][]byte{[]byte("REPLCONF"), []byte("GETACK")}) {
		t.Fatalf("expected REPLCONF GETACK to be excluded from stream offset")
	}
	if isMasterPingOrGetAck([][]byte{[]byte("SET"), []byte("k"), []byte("v")}) {
		t.Fatalf("expected SET to contribute to stream offset")
	}
}

func TestManagerCloseReleasesWaitForReplicas(t *testing.T) {
	m := NewManager(db.NewShardedDB())
	session := m.RegisterReplica()
	target := m.FeedCommandWithOffset([][]byte{[]byte("SET"), []byte("k"), []byte("v")})

	result := make(chan int, 1)
	go func() {
		result <- m.WaitForReplicas(target, 1, 0, nil)
	}()
	m.Close()
	select {
	case got := <-result:
		if got != 0 {
			t.Fatalf("wait released by Close = %d, want 0", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("wait did not return after Close")
	}
	if m.RecordReplicaACK(session, target) {
		t.Fatalf("expected ACK after Close to be rejected")
	}
	if got := m.RegisterReplica(); got != nil {
		t.Fatalf("expected RegisterReplica after Close to return nil, got %v", got)
	}
	if _, _, _, err := m.HandlePSync("", -1); err == nil {
		t.Fatalf("expected HandlePSync after Close to error")
	}
	m.Close()
}
