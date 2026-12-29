package replication

import "time"

func (m *Manager) notifyAckLocked() {
	if m.ackChanged == nil {
		m.ackChanged = make(chan struct{})
		return
	}
	close(m.ackChanged)
	m.ackChanged = make(chan struct{})
}

func (m *Manager) countReplicaACKsLocked(targetOffset int64) int {
	count := 0
	for _, session := range m.replicas {
		if session.ackOffset >= 0 && session.ackOffset >= targetOffset {
			count++
		}
	}
	return count
}

func (m *Manager) RecordReplicaACK(session *ReplicaSession, offset int64) bool {
	if session == nil || offset < 0 {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return false
	}
	registered, ok := m.replicas[session.ID]
	if !ok || registered != session {
		return false
	}
	if offset > session.ackOffset {
		session.ackOffset = offset
		m.notifyAckLocked()
	}
	return true
}

func (m *Manager) ReplicaACKCount(targetOffset int64) int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.countReplicaACKsLocked(targetOffset)
}

func (m *Manager) WaitForReplicas(targetOffset int64, numReplicas int, timeout time.Duration, done <-chan struct{}) int {
	if numReplicas <= 0 {
		return 0
	}
	var timeoutCh <-chan time.Time
	if timeout > 0 {
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		timeoutCh = timer.C
	}
	for {
		m.mu.Lock()
		if m.ackChanged == nil {
			m.ackChanged = make(chan struct{})
		}
		changed := m.ackChanged
		count := m.countReplicaACKsLocked(targetOffset)
		closed := m.closed
		m.mu.Unlock()

		if count >= numReplicas || closed || timeout < 0 {
			return count
		}
		select {
		case <-changed:
		case <-done:
			return m.ReplicaACKCount(targetOffset)
		case <-timeoutCh:
			return m.ReplicaACKCount(targetOffset)
		}
	}
}

func (m *Manager) Close() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	sessions := make([]*ReplicaSession, 0, len(m.replicas))
	for id, session := range m.replicas {
		sessions = append(sessions, session)
		delete(m.replicas, id)
	}
	cancel := m.cancelSync
	m.cancelSync = nil
	m.notifyAckLocked()
	m.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	for _, session := range sessions {
		session.close()
	}
}
