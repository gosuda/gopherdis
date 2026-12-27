package commands

import (
	"cmp"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const defaultSlowlogThresholdUs = 10000
const defaultSlowlogMaxLen = 128

type SlowlogEntry struct {
	ID         int64
	Timestamp  int64
	Duration   int64
	Args       []string
	ClientIP   string
	ClientName string
}

type ClientSnapshot struct {
	ID          int64
	Addr        string
	AgeSeconds  int64
	IdleSeconds int64
	Cmd         string
	SubCount    int
	MultiQueued int
	Proto       int
}

type clientState struct {
	addr        string
	connectedAt time.Time
	lastSeen    time.Time
	cmd         string
	subs        int
	multiQueued int
	proto       int
}

type ServerMetrics struct {
	startedAt           time.Time
	connectionsReceived atomic.Int64
	commandsProcessed   atomic.Int64
	nextClientID        atomic.Int64
	listenerPort        atomic.Int64
	slowlogThresholdUs  atomic.Int64
	slowlogMaxLen       atomic.Int64
	slowlogIDSeq        atomic.Int64

	clientsMu sync.RWMutex
	clients   map[int64]*clientState

	slowlogMu sync.RWMutex
	slowlog   []SlowlogEntry

	monitorsMu sync.RWMutex
	monitors   map[int64]*MonitorSub
}

func NewServerMetrics() *ServerMetrics {
	m := &ServerMetrics{
		startedAt: time.Now(),
		clients:   make(map[int64]*clientState),
		slowlog:   make([]SlowlogEntry, 0, defaultSlowlogMaxLen),
		monitors:  make(map[int64]*MonitorSub),
	}
	m.slowlogThresholdUs.Store(defaultSlowlogThresholdUs)
	m.slowlogMaxLen.Store(defaultSlowlogMaxLen)
	return m
}

var legacySlowlog = NewServerMetrics()

func RecordSlowlog(durationUs int64, argv [][]byte, clientIP, clientName string) {
	legacySlowlog.recordSlowlog(durationUs, redactedCommandName(argv), clientIP)
}

func redactedCommandName(argv [][]byte) string {
	if len(argv) == 0 {
		return ""
	}
	name := toLowerASCII(string(argv[0]))
	if len(name) == 0 || len(name) > 64 {
		return ""
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			continue
		}
		return ""
	}
	return name
}

func (m *ServerMetrics) StartedAt() time.Time {
	return m.startedAt
}

func (m *ServerMetrics) SetPort(port int) {
	m.listenerPort.Store(int64(port))
}

func (m *ServerMetrics) Port() int64 {
	return m.listenerPort.Load()
}

func (m *ServerMetrics) ConnectionsReceived() int64 {
	return m.connectionsReceived.Load()
}

func (m *ServerMetrics) CommandsProcessed() int64 {
	return m.commandsProcessed.Load()
}

func (m *ServerMetrics) RegisterClient(addr string) int64 {
	id := m.nextClientID.Add(1)
	now := time.Now()
	m.clientsMu.Lock()
	defer m.clientsMu.Unlock()
	if m.clients == nil {
		m.clients = make(map[int64]*clientState)
	}
	m.clients[id] = &clientState{
		addr:        addr,
		connectedAt: now,
		lastSeen:    now,
		multiQueued: -1,
	}
	m.connectionsReceived.Add(1)
	return id
}

func (m *ServerMetrics) UnregisterClient(id int64) {
	if id == 0 {
		return
	}
	m.clientsMu.Lock()
	delete(m.clients, id)
	m.clientsMu.Unlock()
	m.UnregisterMonitor(id)
}

func (m *ServerMetrics) SetClientSubCount(id int64, subs int) {
	if id == 0 {
		return
	}
	m.clientsMu.Lock()
	defer m.clientsMu.Unlock()
	if state, ok := m.clients[id]; ok {
		state.subs = subs
	}
}

func (m *ServerMetrics) ResetClientSession(id int64) {
	if id == 0 {
		return
	}
	m.clientsMu.Lock()
	defer m.clientsMu.Unlock()
	if state, ok := m.clients[id]; ok {
		state.proto = 0
		state.subs = 0
		state.multiQueued = -1
		state.cmd = ""
	}
}

func (m *ServerMetrics) ConnectedClients() int64 {
	m.clientsMu.RLock()
	defer m.clientsMu.RUnlock()
	return int64(len(m.clients))
}

func (m *ServerMetrics) Clients() []ClientSnapshot {
	now := time.Now()
	m.clientsMu.RLock()
	snapshots := make([]ClientSnapshot, 0, len(m.clients))
	for id, state := range m.clients {
		snapshots = append(snapshots, ClientSnapshot{
			ID:          id,
			Addr:        state.addr,
			AgeSeconds:  int64(now.Sub(state.connectedAt).Seconds()),
			IdleSeconds: int64(now.Sub(state.lastSeen).Seconds()),
			Cmd:         state.cmd,
			SubCount:    state.subs,
			MultiQueued: state.multiQueued,
			Proto:       state.proto,
		})
	}
	m.clientsMu.RUnlock()
	slices.SortFunc(snapshots, func(a, b ClientSnapshot) int {
		return cmp.Compare(a.ID, b.ID)
	})
	return snapshots
}

func (m *ServerMetrics) beginCommand(clientID int64, cmdName string, proto int, multiQueued int) {
	m.commandsProcessed.Add(1)
	if clientID != 0 {
		m.clientsMu.Lock()
		if state, ok := m.clients[clientID]; ok {
			state.cmd = cmdName
			state.proto = proto
			state.multiQueued = multiQueued
			state.lastSeen = time.Now()
		}
		m.clientsMu.Unlock()
	}
	m.publishMonitor(clientID, cmdName)
}

func (m *ServerMetrics) SetSlowlogThresholdUs(thresholdUs int64) {
	m.slowlogThresholdUs.Store(thresholdUs)
}

func (m *ServerMetrics) SlowlogThresholdUs() int64 {
	return m.slowlogThresholdUs.Load()
}

func (m *ServerMetrics) SlowlogMaxLen() int64 {
	return m.slowlogMaxLen.Load()
}

func (m *ServerMetrics) SetSlowlogMaxLen(maxLen int64) {
	if maxLen < 0 {
		maxLen = 0
	}
	m.slowlogMaxLen.Store(maxLen)
	m.slowlogMu.Lock()
	defer m.slowlogMu.Unlock()
	if int64(len(m.slowlog)) > maxLen {
		m.slowlog = append(m.slowlog[:0], m.slowlog[int64(len(m.slowlog))-maxLen:]...)
	}
}

func (m *ServerMetrics) recordSlowlog(durationUs int64, cmdName, clientAddr string) {
	thresholdUs := m.slowlogThresholdUs.Load()
	if thresholdUs < 0 || durationUs < thresholdUs {
		return
	}
	maxLen := m.slowlogMaxLen.Load()
	if maxLen <= 0 {
		return
	}
	if cmdName == "" {
		return
	}
	entry := SlowlogEntry{
		ID:         m.slowlogIDSeq.Add(1),
		Timestamp:  time.Now().Unix(),
		Duration:   durationUs,
		Args:       []string{cmdName},
		ClientIP:   clientAddr,
		ClientName: "",
	}
	m.slowlogMu.Lock()
	defer m.slowlogMu.Unlock()
	for int64(len(m.slowlog)) >= maxLen {
		copy(m.slowlog, m.slowlog[1:])
		m.slowlog = m.slowlog[:len(m.slowlog)-1]
	}
	m.slowlog = append(m.slowlog, entry)
}

func (m *ServerMetrics) slowlogEntriesSnapshot() []SlowlogEntry {
	m.slowlogMu.RLock()
	defer m.slowlogMu.RUnlock()
	entries := make([]SlowlogEntry, len(m.slowlog))
	copy(entries, m.slowlog)
	return entries
}

func (m *ServerMetrics) SlowlogLen() int64 {
	m.slowlogMu.RLock()
	defer m.slowlogMu.RUnlock()
	return int64(len(m.slowlog))
}

func (m *ServerMetrics) ResetSlowlog() {
	m.slowlogMu.Lock()
	defer m.slowlogMu.Unlock()
	m.slowlog = make([]SlowlogEntry, 0, defaultSlowlogMaxLen)
}

const monitorQueueSize = 128

type MonitorSub struct {
	Events   <-chan []byte
	ch       chan []byte
	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
	doneOnce sync.Once
	slow     atomic.Bool
	mu       sync.Mutex
	onSlow   func()
}

func (s *MonitorSub) StopChan() <-chan struct{} {
	if s == nil {
		return nil
	}
	return s.stop
}

func (s *MonitorSub) Done() <-chan struct{} {
	if s == nil {
		return nil
	}
	return s.done
}

func (s *MonitorSub) Slow() bool {
	if s == nil {
		return false
	}
	return s.slow.Load()
}

func (s *MonitorSub) Stopped() bool {
	if s == nil {
		return false
	}
	select {
	case <-s.stop:
		return true
	default:
		return false
	}
}

func (s *MonitorSub) Close() {
	if s == nil {
		return
	}
	s.stopMonitor()
}

func (s *MonitorSub) SetOnSlow(fn func()) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.onSlow = fn
	slow := s.slow.Load()
	if slow {
		s.onSlow = nil
	}
	s.mu.Unlock()
	if slow && fn != nil {
		fn()
	}
}

func (s *MonitorSub) MarkWriterDone() {
	if s == nil {
		return
	}
	s.doneOnce.Do(func() {
		if s.done != nil {
			close(s.done)
		}
	})
}

func (s *MonitorSub) stopMonitor() {
	if s == nil {
		return
	}
	s.stopOnce.Do(func() {
		if s.stop != nil {
			close(s.stop)
		}
	})
}

func monitorRecordable(cmdName string) bool {
	switch toLowerASCII(cmdName) {
	case "", "auth", "acl", "hello", "monitor", "quit", "reset":
		return false
	default:
		return true
	}
}

func (m *ServerMetrics) registerMonitor(id int64) *MonitorSub {
	if m == nil {
		return nil
	}
	ch := make(chan []byte, monitorQueueSize)
	sub := &MonitorSub{
		Events: ch,
		ch:     ch,
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
	}
	m.monitorsMu.Lock()
	if m.monitors == nil {
		m.monitors = make(map[int64]*MonitorSub)
	}
	old := m.monitors[id]
	m.monitors[id] = sub
	m.monitorsMu.Unlock()
	if old != nil && old != sub {
		old.stopMonitor()
	}
	return sub
}

func (m *ServerMetrics) MonitorSubFor(id int64) *MonitorSub {
	if m == nil {
		return nil
	}
	m.monitorsMu.RLock()
	defer m.monitorsMu.RUnlock()
	return m.monitors[id]
}

func (m *ServerMetrics) UnregisterMonitor(id int64) {
	m.removeMonitor(id, nil, false)
}

func (m *ServerMetrics) removeMonitor(id int64, expected *MonitorSub, slow bool) {
	if m == nil {
		return
	}
	m.monitorsMu.Lock()
	sub := m.monitors[id]
	if sub == nil || !(expected == nil || sub == expected) {
		m.monitorsMu.Unlock()
		return
	}
	delete(m.monitors, id)
	m.monitorsMu.Unlock()
	if slow {
		sub.slow.Store(true)
		sub.mu.Lock()
		cb := sub.onSlow
		sub.onSlow = nil
		sub.mu.Unlock()
		sub.stopMonitor()
		if cb != nil {
			cb()
		}
		return
	}
	sub.stopMonitor()
}

func (m *ServerMetrics) CloseAllMonitors() {
	if m == nil {
		return
	}
	m.monitorsMu.Lock()
	subs := make([]*MonitorSub, 0, len(m.monitors))
	for id, sub := range m.monitors {
		subs = append(subs, sub)
		delete(m.monitors, id)
	}
	m.monitorsMu.Unlock()
	for _, sub := range subs {
		sub.stopMonitor()
	}
}

func (m *ServerMetrics) publishMonitor(clientID int64, cmdName string) {
	if m == nil {
		return
	}
	m.monitorsMu.RLock()
	if len(m.monitors) == 0 {
		m.monitorsMu.RUnlock()
		return
	}
	validated := redactedCommandName([][]byte{[]byte(cmdName)})
	if validated == "" || !monitorRecordable(validated) {
		m.monitorsMu.RUnlock()
		return
	}
	now := time.Now()
	line := BulkString([]byte(fmt.Sprintf("%d.%06d [%d] %s", now.Unix(), now.Nanosecond()/1000, clientID, validated)))
	var overflow []struct {
		id  int64
		sub *MonitorSub
	}
	for id, sub := range m.monitors {
		if sub == nil {
			continue
		}
		select {
		case sub.ch <- line:
		default:
			overflow = append(overflow, struct {
				id  int64
				sub *MonitorSub
			}{id, sub})
		}
	}
	m.monitorsMu.RUnlock()
	for _, o := range overflow {
		m.removeMonitor(o.id, o.sub, true)
	}
}
