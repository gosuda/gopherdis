package server

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gosuda/beaver/pure"
	"github.com/gosuda/gopherdis/acl"
	"github.com/gosuda/gopherdis/aof"
	"github.com/gosuda/gopherdis/cluster"
	"github.com/gosuda/gopherdis/commands"
	"github.com/gosuda/gopherdis/db"
	"github.com/gosuda/gopherdis/parser"
	"github.com/gosuda/gopherdis/pubsub"
	"github.com/gosuda/gopherdis/rdb"
	"github.com/gosuda/gopherdis/replication"
	"github.com/gosuda/gopherdis/scripting"
)

// Server is a Redis-compatible in-memory TCP server.
type Server struct {
	DB                  *db.ShardedDB
	Commands            *commands.Table
	AOF                 commands.AOFFeeder
	RDB                 commands.RDBManager
	PubSub              *pubsub.ShardedHub
	Replication         *replication.Manager
	ACL                 *acl.Manager
	Scripting           *scripting.Engine
	Cluster             *cluster.ClusterManager
	listener            net.Listener
	arenaPool           *pure.Pool
	metrics             *commands.ServerMetrics
	aof                 *aof.AOF // concrete handle for shutdown; AOF above is the feeder
	mu                  sync.Mutex
	closed              bool
	conns               map[net.Conn]*connTrack
	maxClients          int
	partialFrameTimeout time.Duration
}

type connTrack struct {
	done chan struct{}
	once sync.Once
}

type connAdmission int

const (
	admissionClosed connAdmission = iota
	admissionFull
	admissionOK
)

func (t *connTrack) stop() {
	t.once.Do(func() {
		close(t.done)
	})
}

// NewServer initializes a new Server with a ShardedDB, default command table, and Beaver Arena pool.
// EnableAOF opens an append-only file at path, replays whatever is already in
// it into the database, and wires it up so every accepted write is appended.
//
// It must be called before Listen. Replay happens on the calling goroutine, so
// the server does not start serving from an empty keyspace while the AOF is
// still loading.
func (s *Server) EnableAOF(path string, policy aof.FsyncPolicy) error {
	a, err := aof.OpenAOF(path, policy)
	if err != nil {
		return fmt.Errorf("open aof %s: %w", path, err)
	}
	if err := a.Load(s.DB); err != nil {
		a.Close()
		return fmt.Errorf("replay aof %s: %w", path, err)
	}
	s.aof = a
	s.AOF = a
	s.wireExpiryPropagation()
	return nil
}

// EnableRDB configures the RDB persistence manager at path and loads any existing
// RDB snapshot into the database. If the file does not exist yet, Load is a
// no-op and subsequent SAVE/BGSAVE commands will write to path.
//
// It must be called before Listen. Loading happens on the calling goroutine, so
// the server does not start serving from an empty keyspace while the RDB file
// is still loading.
func (s *Server) EnableRDB(path string) error {
	mgr := rdb.NewManager(path)
	if err := mgr.Load(s.DB); err != nil {
		return fmt.Errorf("load rdb %s: %w", path, err)
	}
	s.SetRDB(mgr)
	return nil
}

// wireExpiryPropagation makes an expired key reach the AOF and any replicas as
// an explicit DEL.
//
// A replica never expires keys on its own; it waits to be told, so without this
// a key dropped on the master lives on everywhere else until that replica is
// promoted and starts answering with data the master had already discarded.
func (s *Server) wireExpiryPropagation() {
	s.DB.SetExpiredCallback(func(key string) {
		argv := [][]byte{[]byte("DEL"), []byte(key)}
		if s.AOF != nil {
			_ = s.AOF.Feed(argv)
		}
		if s.Replication != nil {
			s.Replication.FeedCommand(argv)
		}
	})
}

func NewServer() *Server {
	database := db.NewShardedDB()
	srv := &Server{
		DB:          database,
		Commands:    commands.DefaultTable,
		PubSub:      pubsub.NewShardedHub(),
		Replication: replication.NewManager(database),
		ACL:         acl.NewManager(),
		Scripting:   scripting.NewEngine(),
		Cluster:     cluster.NewClusterManager("node_local", "127.0.0.1:6379"),
		arenaPool:   pure.NewPool(4096),
		metrics:     commands.NewServerMetrics(),
		// SAVE and BGSAVE write a snapshot on request, the way Redis does even
		// with no save points configured. Nothing is loaded from it at startup
		// and nothing is written on a timer; startup loading is opt-in through
		// EnableRDB and/or EnableAOF.
		RDB:                 rdb.NewManager(defaultRDBFilename),
		maxClients:          DefaultMaxClients,
		partialFrameTimeout: DefaultPartialFrameTimeout,
	}
	srv.wireExpiryPropagation()
	return srv
}

// defaultRDBFilename matches Redis' default, relative to the working directory.
const defaultRDBFilename = "dump.rdb"

const (
	DefaultMaxClients          = 10000
	DefaultPartialFrameTimeout = 60 * time.Second
	rejectWriteTimeout         = 5 * time.Second
)

func (s *Server) GetDB() *db.ShardedDB {
	return s.DB
}

func (s *Server) ExecuteReplicaCommand(argv [][]byte) {
	ctx := &commands.Context{
		DB: s.DB,
	}
	s.Commands.Execute(ctx, argv)
}

func (s *Server) FeedCommand(argv [][]byte) {
	if s.Replication != nil {
		s.Replication.FeedCommand(argv)
	}
}

func (s *Server) FeedCommandWithOffset(argv [][]byte) int64 {
	if s.Replication != nil {
		return s.Replication.FeedCommandWithOffset(argv)
	}
	return 0
}

func (s *Server) ReplicaACKCount(targetOffset int64) int {
	if s.Replication != nil {
		return s.Replication.ReplicaACKCount(targetOffset)
	}
	return 0
}

func (s *Server) WaitForReplicas(targetOffset int64, numReplicas int, timeout time.Duration, done <-chan struct{}) int {
	if s.Replication != nil {
		return s.Replication.WaitForReplicas(targetOffset, numReplicas, timeout, done)
	}
	return 0
}

func (s *Server) ReplicaOf(host string, port int) {
	if strings.ToLower(host) == "no" {
		s.Replication.StopReplication()
		return
	}
	s.Replication.StartReplicationClient(context.Background(), host, port, 6379, s)
}

func (s *Server) Role() string {
	if s.Replication != nil && s.Replication.Role() == replication.RoleReplica {
		return "slave"
	}
	return "master"
}

// SetAOF configures the AOF persistence engine for the server.
func (s *Server) SetAOF(aof commands.AOFFeeder) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.AOF = aof
}

// SetRDB configures the RDB persistence engine for the server.
func (s *Server) SetRDB(rdb commands.RDBManager) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.RDB = rdb
}

// SetMaxClients configures the maximum number of simultaneous clients.
// Values <= 0 restore DefaultMaxClients at admission.
func (s *Server) SetMaxClients(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.maxClients = n
}

// SetPartialFrameTimeout configures the timeout for partial frames.
// Zero restores the default, and a negative value disables the bound.
func (s *Server) SetPartialFrameTimeout(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.partialFrameTimeout = d
}

// Listen starts listening on the given TCP address and serves incoming connections.
func (s *Server) Listen(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.listener = ln
	s.mu.Unlock()

	if tcpAddr, ok := ln.Addr().(*net.TCPAddr); ok && s.metrics != nil {
		s.metrics.SetPort(tcpAddr.Port)
	}

	s.DB.StartCron(100 * time.Millisecond)

	for {
		conn, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed {
				return nil
			}
			continue
		}
		go s.handleConnection(conn)
	}
}

// Addr returns the listener's network address if active.
func (s *Server) Addr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener != nil {
		return s.listener.Addr()
	}
	return nil
}

// Close gracefully stops the listener and background tasks.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	listener := s.listener
	aofHandle := s.aof
	conns := make([]net.Conn, 0, len(s.conns))
	tracks := make([]*connTrack, 0, len(s.conns))
	for conn, track := range s.conns {
		conns = append(conns, conn)
		tracks = append(tracks, track)
	}
	s.mu.Unlock()
	if s.metrics != nil {
		s.metrics.CloseAllMonitors()
	}

	for _, conn := range conns {
		conn.Close()
	}
	if s.Replication != nil {
		s.Replication.Close()
	}
	for _, track := range tracks {
		track.stop()
	}
	s.DB.StopCron()
	if aofHandle != nil {
		_ = aofHandle.Close()
	}
	if listener != nil {
		return listener.Close()
	}
	return nil
}

func (s *Server) admitConn(conn net.Conn) (*connTrack, connAdmission) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, admissionClosed
	}
	if s.conns == nil {
		s.conns = make(map[net.Conn]*connTrack)
	}
	limit := s.maxClients
	if limit <= 0 {
		limit = DefaultMaxClients
	}
	if len(s.conns) >= limit {
		return nil, admissionFull
	}
	track := &connTrack{done: make(chan struct{})}
	s.conns[conn] = track
	return track, admissionOK
}

func (s *Server) untrackConn(conn net.Conn, track *connTrack) {
	s.mu.Lock()
	delete(s.conns, conn)
	s.mu.Unlock()
	if track != nil {
		track.stop()
	}
}

func (s *Server) frameReadTimeout() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.partialFrameTimeout > 0 {
		return s.partialFrameTimeout
	}
	if s.partialFrameTimeout < 0 {
		return 0
	}
	return DefaultPartialFrameTimeout
}

func (s *Server) parseNextRequest(conn net.Conn, reader *bufio.Reader, arena *pure.Arena) ([][]byte, error) {
	if _, err := reader.Peek(1); err != nil {
		return nil, err
	}
	if timeout := s.frameReadTimeout(); timeout > 0 {
		_ = conn.SetReadDeadline(time.Now().Add(timeout))
		defer conn.SetReadDeadline(time.Time{})
	}
	return parser.ParseRequest(reader, arena)
}

// handleConnection handles an individual client TCP connection lifecycle.
func (s *Server) handleConnection(conn net.Conn) {
	defer conn.Close()
	track, admission := s.admitConn(conn)
	switch admission {
	case admissionClosed:
		return
	case admissionFull:
		_ = conn.SetWriteDeadline(time.Now().Add(rejectWriteTimeout))
		_, _ = io.WriteString(conn, "-ERR max number of clients reached\r\n")
		return
	}
	defer s.untrackConn(conn, track)

	if tcpConn, ok := conn.(*net.TCPConn); ok {
		_ = tcpConn.SetNoDelay(true)
		_ = tcpConn.SetReadBuffer(65536)
		_ = tcpConn.SetWriteBuffer(65536)
	}

	clientAddr := ""
	if conn.RemoteAddr() != nil {
		clientAddr = conn.RemoteAddr().String()
	}
	var clientID int64
	if s.metrics != nil {
		clientID = s.metrics.RegisterClient(clientAddr)
		defer s.metrics.UnregisterClient(clientID)
		defer s.metrics.UnregisterMonitor(clientID)
	}

	reader := bufio.NewReaderSize(conn, 4096)
	writer := bufio.NewWriterSize(conn, 4096)

	arena := s.arenaPool.Get()
	defer s.arenaPool.Put(arena)

	sub := pubsub.NewSubscriber(s.PubSub.NextSubscriberID())
	defer func() {
		s.PubSub.UnsubscribeAll(sub)
		sub.Close()
	}()

	cmdCtx := &commands.Context{
		DB:          s.DB,
		AOF:         s.AOF,
		Tx:          commands.NewTxState(),
		RDB:         s.RDB,
		PubSub:      s.PubSub,
		Sub:         sub,
		Replication: s,
		ACL:         s.ACL,
		User:        s.ACL.GetUser("default"),
		Scripting:   s.Scripting,
		Cluster:     s.Cluster,
		Metrics:     s.metrics,
		ClientID:    clientID,
		ClientAddr:  clientAddr,
		Done:        track.done,
	}

	var writeMu sync.Mutex
	doneCh := track.done

	var pubsubOnce sync.Once
	var monitorSub *commands.MonitorSub
	ensurePubSubWriter := func() {
		go func() {
			for {
				select {
				case <-doneCh:
					return
				case msg, ok := <-sub.MsgCh:
					if !ok {
						return
					}
					writeMu.Lock()
					_, _ = writer.Write(msg)
					_ = writer.Flush()
					writeMu.Unlock()
				}
			}
		}()
	}

	for {
		arena.Reset()

		argv, err := s.parseNextRequest(conn, reader, arena)
		if err != nil {
			if err == io.EOF || errorsIsClosed(err) {
				return
			}
			writeMu.Lock()
			writeError(writer, fmt.Sprintf("ERR %v", err))
			writer.Flush()
			writeMu.Unlock()
			return
		}

		if len(argv) == 0 {
			continue
		}

		if monitorSub != nil && (strings.EqualFold(string(argv[0]), "sync") || strings.EqualFold(string(argv[0]), "psync")) {
			writeMu.Lock()
			writeError(writer, "ERR MONITOR connection cannot start replication")
			writer.Flush()
			writeMu.Unlock()
			continue
		}

		// SYNC is the pre-2.8 replication handshake, and the official test suite
		// uses it to observe the command stream: unlike PSYNC it sends the RDB
		// payload with no +FULLRESYNC header, then streams writes.
		if strings.ToLower(string(argv[0])) == "sync" && s.Replication != nil {
			session, _, payload, err := s.Replication.HandlePSync("", -1)
			defer s.Replication.UnregisterReplica(session)
			if err != nil {
				writeMu.Lock()
				writeError(writer, err.Error())
				writer.Flush()
				writeMu.Unlock()
				return
			}

			writeMu.Lock()
			writer.Write(payload)
			writer.Flush()
			writeMu.Unlock()

			s.streamReplicaConn(conn, reader, writer, session)
			return
		}

		// Handle PSYNC replication command from replica
		if strings.ToLower(string(argv[0])) == "psync" && s.Replication != nil {
			replID := ""
			offset := int64(-1)
			if len(argv) >= 2 {
				replID = string(argv[1])
			}
			if len(argv) >= 3 {
				offset, _ = strconv.ParseInt(string(argv[2]), 10, 64)
			}
			// HandlePSync registers the replica itself, inside the same critical
			// section as the snapshot, so nothing can be both snapshotted and queued.
			session, header, payload, err := s.Replication.HandlePSync(replID, offset)
			defer s.Replication.UnregisterReplica(session)
			if err != nil {
				writeMu.Lock()
				writeError(writer, err.Error())
				writer.Flush()
				writeMu.Unlock()
				return
			}

			writeMu.Lock()
			writer.Write(header)
			writer.Write(payload)
			writer.Flush()
			writeMu.Unlock()

			s.streamReplicaConn(conn, reader, writer, session)
			return
		}

		cmdName := strings.ToLower(string(argv[0]))
		if cmdName == "subscribe" || cmdName == "psubscribe" || cmdName == "ssubscribe" {
			pubsubOnce.Do(ensurePubSubWriter)
		}

		// When subscribed, only PubSub control commands and ping/quit/reset are permitted
		if sub.HasSubscriptions() {
			switch cmdName {
			case "subscribe", "unsubscribe", "psubscribe", "punsubscribe", "ping", "quit", "reset":
				// Permitted
			default:
				writeMu.Lock()
				writeError(writer, "ERR only (P)SUBSCRIBE / (P)UNSUBSCRIBE / PING / QUIT are allowed in this context")
				writer.Flush()
				writeMu.Unlock()
				continue
			}
		}

		var readWatch *blockingReadWatch
		if blockingCommandMayPark(argv, cmdCtx.Tx != nil && cmdCtx.Tx.InMulti) {
			readWatch = startBlockingReadWatch(reader, track)
		}
		reply := s.Commands.Execute(cmdCtx, argv)
		if readWatch != nil {
			readWatch.finish(conn)
		}
		if cmdName == "reset" && monitorSub != nil && monitorSub.Stopped() {
			<-monitorSub.Done()
			monitorSub = nil
		}
		if s.metrics != nil {
			s.metrics.SetClientSubCount(clientID, sub.SubCount())
		}

		writeMu.Lock()
		if _, err := writer.Write(reply); err != nil {
			writeMu.Unlock()
			return
		}
		if err := writer.Flush(); err != nil {
			writeMu.Unlock()
			return
		}
		writeMu.Unlock()

		if s.metrics != nil {
			if monitorSub != nil {
				select {
				case <-monitorSub.Done():
					monitorSub = nil
				default:
				}
			}
			if monitorSub == nil {
				if next := s.metrics.MonitorSubFor(clientID); next != nil && !next.Stopped() {
					monitorSub = next
					next.SetOnSlow(func() { conn.Close() })
					go s.writeMonitorEvents(conn, writer, &writeMu, next, doneCh)
				}
			}
		}

		// QUIT is the one command whose contract is that the server hangs up
		// after replying, so the handler cannot implement it on its own.
		if cmdName == "quit" {
			return
		}
	}
}

func (s *Server) writeMonitorEvents(conn net.Conn, writer *bufio.Writer, writeMu *sync.Mutex, sub *commands.MonitorSub, doneCh <-chan struct{}) {
	defer sub.MarkWriterDone()
	defer func() {
		if sub.Slow() {
			conn.Close()
		}
	}()
	for {
		select {
		case <-sub.StopChan():
			return
		case <-doneCh:
			sub.Close()
			return
		default:
		}
		select {
		case <-sub.StopChan():
			return
		case <-doneCh:
			sub.Close()
			return
		case msg := <-sub.Events:
			writeMu.Lock()
			if sub.Stopped() {
				writeMu.Unlock()
				return
			}
			_, werr := writer.Write(msg)
			if werr == nil {
				werr = writer.Flush()
			}
			writeMu.Unlock()
			if werr != nil {
				conn.Close()
				return
			}
		}
	}
}

func (s *Server) streamReplicaConn(conn net.Conn, reader *bufio.Reader, writer *bufio.Writer, session *replication.ReplicaSession) {
	ackDone := make(chan struct{})
	go s.readReplicaACKs(reader, session, ackDone)
	for {
		select {
		case msg := <-session.MsgCh:
			_, werr := writer.Write(msg)
			if werr == nil {
				werr = writer.Flush()
			}
			if werr != nil {
				conn.Close()
				<-ackDone
				return
			}
		case <-session.Done:
			conn.Close()
			<-ackDone
			return
		case <-ackDone:
			return
		}
	}
}

func (s *Server) readReplicaACKs(reader *bufio.Reader, session *replication.ReplicaSession, done chan<- struct{}) {
	defer close(done)
	arena := s.arenaPool.Get()
	defer s.arenaPool.Put(arena)
	for {
		arena.Reset()
		argv, err := parser.ParseRequest(reader, arena)
		if err != nil {
			return
		}
		if len(argv) >= 3 && strings.EqualFold(string(argv[0]), "REPLCONF") && strings.EqualFold(string(argv[1]), "ACK") {
			if offset, perr := strconv.ParseInt(string(argv[2]), 10, 64); perr == nil {
				s.Replication.RecordReplicaACK(session, offset)
			}
		}
	}
}

func writeError(w *bufio.Writer, msg string) {
	w.WriteString("-" + msg + "\r\n")
}

func errorsIsClosed(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "use of closed network connection")
}
