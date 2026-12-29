package replication

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/gosuda/gopherdis/db"
	"github.com/gosuda/gopherdis/rdb"
)

type Role int

const (
	RoleMaster Role = iota
	RoleReplica
)

// ReplicaSession tracks an individual connected replica listening to master's stream.
type ReplicaSession struct {
	ID    uint64
	MsgCh chan []byte

	// Done is closed when the master gives up on this replica, either because it
	// fell too far behind or because it was unregistered. The connection goroutine
	// selects on it so a dead replica cannot leak a goroutine forever.
	Done chan struct{}

	ackOffset int64
	closeOnce sync.Once
}

// close releases the session. Safe to call repeatedly and from several goroutines.
func (r *ReplicaSession) close() {
	r.closeOnce.Do(func() { close(r.Done) })
}

// Manager manages master and replica synchronization lifecycle.
type Manager struct {
	mu               sync.RWMutex
	role             Role
	masterHost       string
	masterPort       int
	masterReplID     string
	masterReplOffset int64
	backlog          *Backlog
	replicas         map[uint64]*ReplicaSession
	nextReplicaID    uint64
	db               *db.ShardedDB
	cancelSync       context.CancelFunc
	ackChanged       chan struct{}
	closed           bool
}

// NewManager creates a new ReplicationManager for the server.
func NewManager(database *db.ShardedDB) *Manager {
	replID := generateRandomHex(20) // 40 hex chars
	return &Manager{
		role:             RoleMaster,
		masterReplID:     replID,
		masterReplOffset: 0,
		backlog:          NewBacklog(1024 * 1024),
		replicas:         make(map[uint64]*ReplicaSession),
		db:               database,
		ackChanged:       make(chan struct{}),
	}
}

func generateRandomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// Role returns the current replication role.
func (m *Manager) Role() Role {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.role
}

// MasterInfo returns master host, port, and master repl ID.
func (m *Manager) MasterInfo() (Role, string, int, string, int64) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.role, m.masterHost, m.masterPort, m.masterReplID, m.masterReplOffset
}

// FeedCommand serializes a write command and feeds it to backlog and connected replicas.
func (m *Manager) FeedCommand(argv [][]byte) {
	m.FeedCommandWithOffset(argv)
}

// FeedCommandWithOffset serializes a write command and feeds it to backlog and connected replicas.
// It returns the master replication offset after this command.
func (m *Manager) FeedCommandWithOffset(argv [][]byte) int64 {
	if len(argv) == 0 {
		m.mu.RLock()
		defer m.mu.RUnlock()
		return m.masterReplOffset
	}

	// Format as RESP Array
	var buf bytes.Buffer
	buf.WriteString(fmt.Sprintf("*%d\r\n", len(argv)))
	for _, arg := range argv {
		buf.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(arg), arg))
	}
	data := buf.Bytes()

	m.mu.Lock()
	m.backlog.Feed(data)
	m.masterReplOffset += int64(len(data))
	offset := m.masterReplOffset

	// Fan out to active replicas. A replica whose queue is full has fallen behind:
	// dropping the write and carrying on leaves it silently diverged from the
	// master forever, so disconnect it instead and let it come back for a full
	// resync.
	var stalled []*ReplicaSession
	for _, r := range m.replicas {
		select {
		case r.MsgCh <- data:
		default:
			stalled = append(stalled, r)
		}
	}
	for _, r := range stalled {
		delete(m.replicas, r.ID)
	}
	if len(stalled) > 0 {
		m.notifyAckLocked()
	}
	m.mu.Unlock()

	for _, r := range stalled {
		r.close()
	}
	return offset
}

// selectPreamble is the SELECT every replication stream opens with. A replica
// applies the stream against whatever database it last selected, so the stream
// has to state which one it targets before the first write.
var selectPreamble = []byte("*2\r\n$6\r\nSELECT\r\n$1\r\n0\r\n")

// newSessionLocked allocates a replica session. Caller must hold m.mu.
func (m *Manager) newSessionLocked() *ReplicaSession {
	if m.closed {
		return nil
	}
	id := atomic.AddUint64(&m.nextReplicaID, 1)
	session := &ReplicaSession{
		ID:        id,
		MsgCh:     make(chan []byte, 1024),
		Done:      make(chan struct{}),
		ackOffset: -1,
	}
	// Seeded rather than sent on the first write, so a replica that connects and
	// receives nothing still knows which database the stream belongs to.
	session.MsgCh <- selectPreamble
	m.replicas[id] = session
	m.notifyAckLocked()
	return session
}

// RegisterReplica registers a replica connection to receive live streamed writes.
func (m *Manager) RegisterReplica() *ReplicaSession {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.newSessionLocked()
}

// UnregisterReplica removes a disconnected replica.
func (m *Manager) UnregisterReplica(session *ReplicaSession) {
	if session == nil {
		return
	}
	m.mu.Lock()
	delete(m.replicas, session.ID)
	m.notifyAckLocked()
	m.mu.Unlock()
	session.close()
}

func (m *Manager) tryPartialSync(replID string, offset int64) (*ReplicaSession, []byte, []byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed || replID == "" || replID != m.masterReplID || !m.backlog.CanPartialSync(offset) {
		return nil, nil, nil, false
	}
	session := m.newSessionLocked()
	if session == nil {
		return nil, nil, nil, false
	}
	diff := m.backlog.ReadFromOffset(offset)
	resp := fmt.Sprintf("+CONTINUE %s\r\n", m.masterReplID)
	return session, []byte(resp), diff, true
}

func (m *Manager) HandlePSync(replID string, offset int64) (*ReplicaSession, []byte, []byte, error) {
	m.mu.RLock()
	closed := m.closed
	m.mu.RUnlock()
	if closed {
		return nil, nil, nil, fmt.Errorf("replication: manager is closed")
	}
	if session, resp, diff, ok := m.tryPartialSync(replID, offset); ok {
		return session, resp, diff, nil
	}

	if m.db == nil {
		return nil, nil, nil, fmt.Errorf("replication: cannot full resync without a database")
	}
	m.db.BeginTx()
	defer m.db.EndTx()

	if session, resp, diff, ok := m.tryPartialSync(replID, offset); ok {
		return session, resp, diff, nil
	}

	m.mu.Lock()
	session := m.newSessionLocked()
	if session == nil {
		m.mu.Unlock()
		return nil, nil, nil, fmt.Errorf("replication: manager is closed")
	}
	capturedReplID := m.masterReplID
	capturedOffset := m.masterReplOffset
	m.mu.Unlock()

	var rdbBuf bytes.Buffer
	enc := rdb.NewEncoder(&rdbBuf)
	if err := enc.WriteHeader(); err != nil {
		m.UnregisterReplica(session)
		return nil, nil, nil, err
	}
	if err := enc.WriteStandardAuxFields(); err != nil {
		m.UnregisterReplica(session)
		return nil, nil, nil, err
	}
	if err := enc.WriteSelectDB(0); err != nil {
		m.UnregisterReplica(session)
		return nil, nil, nil, err
	}
	if err := m.db.ForEachShardSnapshot(func(entries []db.DBEntry) error {
		for _, entry := range entries {
			if err := enc.WriteEntry(entry); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		m.UnregisterReplica(session)
		return nil, nil, nil, err
	}
	if err := enc.WriteFooter(); err != nil {
		m.UnregisterReplica(session)
		return nil, nil, nil, err
	}

	rdbBytes := rdbBuf.Bytes()
	header := fmt.Sprintf("+FULLRESYNC %s %d\r\n", capturedReplID, capturedOffset)

	var payload bytes.Buffer
	payload.WriteString(fmt.Sprintf("$%d\r\n", len(rdbBytes)))
	payload.Write(rdbBytes)

	return session, []byte(header), payload.Bytes(), nil
}

// SetMasterInfo updates master replication coordinates when becoming a replica.
func (m *Manager) SetMasterInfo(replID string, offset int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if replID != "" {
		m.masterReplID = replID
	}
	m.masterReplOffset = offset
}
