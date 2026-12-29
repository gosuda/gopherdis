package commands

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/gosuda/gopherdis/acl"
	"github.com/gosuda/gopherdis/cluster"
	"github.com/gosuda/gopherdis/db"
	"github.com/gosuda/gopherdis/pubsub"
	"github.com/gosuda/gopherdis/scripting"
)

// CommandFlags specifies behavior attributes of commands.
type CommandFlags int

const (
	FlagWrite    CommandFlags = 1 << iota // Modifies dataset
	FlagReadOnly                          // Read-only operation
	FlagAdmin                             // Administrative command
	FlagFast                              // O(1) or fast latency command
)

// AOFFeeder abstracts the append-only file feeding mechanism.
type AOFFeeder interface {
	Feed(argv [][]byte) error
}

// RDBManager abstracts the RDB snapshot manager.
type RDBManager interface {
	Save(targetDB *db.ShardedDB) error
	BGSave(targetDB *db.ShardedDB, onComplete func(err error)) error
}

// PubSubHub abstracts the pubsub broker.
type PubSubHub interface {
	Subscribe(sub *pubsub.Subscriber, channel string) int
	Unsubscribe(sub *pubsub.Subscriber, channel string) int
	PSubscribe(sub *pubsub.Subscriber, pattern string) int
	PUnsubscribe(sub *pubsub.Subscriber, pattern string) int
	UnsubscribeAll(sub *pubsub.Subscriber)
	Publish(channel string, message []byte) int
	PubSubChannels(pattern string) []string
	PubSubNumSub(channels []string) map[string]int
	PubSubNumPat() int
}

// ReplicationFeeder abstracts master-replica write feeding and replica management.
type ReplicationFeeder interface {
	FeedCommand(argv [][]byte)
	ReplicaOf(host string, port int)
	Role() string
}

// replicationOffsetFeeder is implemented by replication feeders that can
// report the offset assigned to a fed command.
type replicationOffsetFeeder interface {
	FeedCommandWithOffset(argv [][]byte) int64
}

// replicationWaiter is implemented by replication feeders that can report
// replica acknowledgements and wait for them.
type replicationWaiter interface {
	ReplicaACKCount(targetOffset int64) int
	WaitForReplicas(targetOffset int64, numReplicas int, timeout time.Duration, done <-chan struct{}) int
}

// Context encapsulates execution context passed to command handlers.
type Context struct {
	DB            *db.ShardedDB
	AOF           AOFFeeder
	Tx            *TxState
	RDB           RDBManager
	PubSub        PubSubHub
	Sub           *pubsub.Subscriber
	Replication   ReplicationFeeder
	ACL           *acl.Manager
	User          *acl.User
	Scripting     *scripting.Engine
	Cluster       *cluster.ClusterManager
	InTxExecution bool
	Metrics       *ServerMetrics
	ClientID      int64
	ClientAddr    string
	Done          <-chan struct{}

	// Proto is the RESP version this connection negotiated with HELLO. It is 2
	// unless the client asked for 3, and it decides which of the reply shapes
	// below a command emits.
	Proto int

	// propagate lets a handler replace what reaches the AOF and replicas.
	// A non-deterministic command cannot be replayed as itself: SPOP would pop
	// different members on a replica, so it propagates the effect it had.
	propagate    [][]byte
	propagateSet bool
	replOffset   int64
}

// Propagate replaces what this command sends to the AOF and to replicas.
// Passing nil propagates nothing.
func (c *Context) Propagate(argv [][]byte) {
	if c == nil {
		return
	}
	c.propagate = argv
	c.propagateSet = true
}

// resp3 reports whether this connection negotiated RESP3.
func (c *Context) resp3() bool { return c != nil && c.Proto == 3 }

// CommandHandler is the signature for command execution functions.
type CommandHandler func(ctx *Context, argv [][]byte) []byte

// Command represents a Redis command specification.
type Command struct {
	Name    string         // Command name in lowercase
	Handler CommandHandler // Execution function
	Arity   int            // > 0 exact count, < 0 at least -Arity count (e.g. -2 = >= 2)
	Flags   CommandFlags   // Attribute flags
}

// Table maps command names to their command definitions.
type Table struct {
	cmds map[string]*Command
}

// NewTable creates an empty command table.
func NewTable() *Table {
	return &Table{
		cmds: make(map[string]*Command),
	}
}

// Register adds a command definition to the table.
func (t *Table) Register(cmd *Command) {
	name := strings.ToLower(cmd.Name)
	cmd.Name = name
	t.cmds[name] = cmd
}

// Lookup finds a command by name (case-insensitive).
func (t *Table) Lookup(name string) *Command {
	if c, ok := t.cmds[name]; ok {
		// Already lowercase, which is the common case for a well-behaved client.
		return c
	}
	return t.cmds[toLowerASCII(name)]
}

// toLowerASCII lowercases a command name without allocating when it is already
// lowercase, which strings.ToLower cannot promise for the miss path.
func toLowerASCII(s string) string {
	hasUpper := false
	for i := 0; i < len(s); i++ {
		if s[i] >= 'A' && s[i] <= 'Z' {
			hasUpper = true
			break
		}
	}
	if !hasUpper {
		return s
	}
	var buf [32]byte
	var b []byte
	if len(s) <= len(buf) {
		b = buf[:len(s)]
	} else {
		b = make([]byte, len(s))
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		b[i] = c
	}
	return string(b)
}

// Count returns the number of registered commands.
func (t *Table) Count() int {
	return len(t.cmds)
}

// AllNames returns a slice of all registered command names.
func (t *Table) AllNames() []string {
	names := make([]string, 0, len(t.cmds))
	for name := range t.cmds {
		names = append(names, name)
	}
	return names
}

// Execute validates arguments, queues if in MULTI mode, executes the requested command, and automatically feeds AOF on writes.
func (t *Table) Execute(ctx *Context, argv [][]byte) []byte {
	if len(argv) == 0 {
		return Error("empty command")
	}

	name := string(argv[0])
	cmd := t.Lookup(name)
	if cmd == nil {
		if ctx != nil && ctx.Tx != nil && ctx.Tx.InMulti {
			ctx.Tx.DirtyCAS = true
		}
		return Error(fmt.Sprintf("unknown command '%s'", name))
	}

	argc := len(argv)
	if cmd.Arity > 0 && argc != cmd.Arity {
		if ctx != nil && ctx.Tx != nil && ctx.Tx.InMulti {
			ctx.Tx.DirtyCAS = true
		}
		return Error(fmt.Sprintf("wrong number of arguments for '%s' command", cmd.Name))
	}
	if cmd.Arity < 0 && argc < -cmd.Arity {
		if ctx != nil && ctx.Tx != nil && ctx.Tx.InMulti {
			ctx.Tx.DirtyCAS = true
		}
		return Error(fmt.Sprintf("wrong number of arguments for '%s' command", cmd.Name))
	}

	// ACL Permission Check
	if ctx != nil && ctx.User != nil {
		var cat uint64 = 0
		if cmd.Flags&FlagReadOnly != 0 {
			cat |= acl.CatRead
		}
		if cmd.Flags&FlagWrite != 0 {
			cat |= acl.CatWrite
		}
		if cmd.Flags&FlagAdmin != 0 {
			cat |= acl.CatAdmin
		}
		if cmd.Flags&FlagFast != 0 {
			cat |= acl.CatFast
		}
		cmdLower := cmd.Name // Register lowercases it
		if cmdLower != "auth" && !ctx.User.CanExecute(cmdLower, cat) {
			if ctx.Tx != nil && ctx.Tx.InMulti {
				ctx.Tx.DirtyCAS = true
			}
			return []byte(fmt.Sprintf("-NOPERM this user has no permissions to run the '%s' command\r\n", cmd.Name))
		}
		if rejected := aclCheckOperands(ctx.User, cmd.Name, argv[1:]); rejected != nil {
			if ctx.Tx != nil && ctx.Tx.InMulti {
				ctx.Tx.DirtyCAS = true
			}
			return rejected
		}
	}

	if ctx != nil && ctx.Cluster != nil {
		if rejected := clusterRoute(ctx.Cluster, cmd.Name, argv[1:]); rejected != nil {
			if ctx.Tx != nil && ctx.Tx.InMulti {
				ctx.Tx.DirtyCAS = true
			}
			return rejected
		}
	}

	// If transaction is active, queue non-transaction control commands
	if ctx != nil && ctx.Tx != nil && ctx.Tx.InMulti {
		lower := cmd.Name // Register lowercases it
		if lower != "exec" && lower != "discard" && lower != "multi" && lower != "watch" && lower != "reset" {
			clonedArgv := make([][]byte, len(argv))
			for i, arg := range argv {
				clonedArgv[i] = bytes.Clone(arg)
			}
			ctx.Tx.QueuedCmds = append(ctx.Tx.QueuedCmds, clonedArgv)
			return Queued()
		}
	}

	// Acquire operation lock on DB for transaction isolation (unless inside an active EXEC/EVAL transaction)
	if ctx != nil && ctx.DB != nil && !ctx.InTxExecution {
		cmdLower := cmd.Name // Register lowercases it
		if cmdLower != "exec" && cmdLower != "eval" && cmdLower != "evalsha" && cmdLower != "wait" {
			if atomicMultiKeyWrite(cmdLower, argv) {
				ctx.DB.BeginTx()
				defer ctx.DB.EndTx()
			} else {
				ctx.DB.BeginOp()
				defer ctx.DB.EndOp()
			}
		}
	}

	if ctx != nil {
		ctx.propagate, ctx.propagateSet = nil, false
	}

	startedAt := time.Now()
	if ctx != nil && ctx.Metrics != nil {
		ctx.Metrics.beginCommand(ctx.ClientID, cmd.Name, ctx.Proto, multiQueuedCount(ctx))
	}

	reply := cmd.Handler(ctx, argv)

	if cmd.Flags&FlagWrite != 0 && ctx != nil && len(reply) > 0 && reply[0] != '-' {
		ctx.publishWrite(cmd.Name, argv, reply)
	}

	if ctx != nil && ctx.Metrics != nil {
		ctx.Metrics.recordSlowlog(time.Since(startedAt).Microseconds(), cmd.Name, ctx.ClientAddr)
	}

	return reply
}

func (c *Context) publishWrite(name string, argv [][]byte, reply []byte) {
	effect := argv
	if c.propagateSet {
		effect = c.propagate
	}
	if len(effect) == 0 {
		return
	}
	if c.DB != nil && len(effect) >= 2 {
		c.DB.Touch(string(effect[1]))
	}
	if c.AOF == nil && c.Replication == nil {
		return
	}
	if !c.propagateSet {
		effect = normalizeForPropagation(name, argv, reply)
	}
	if effect == nil {
		return
	}
	if c.AOF != nil {
		c.AOF.Feed(effect)
	}
	if feeder, ok := c.Replication.(replicationOffsetFeeder); ok {
		c.replOffset = max(c.replOffset, feeder.FeedCommandWithOffset(effect))
	} else if c.Replication != nil {
		c.Replication.FeedCommand(effect)
	}
}

func multiQueuedCount(ctx *Context) int {
	if ctx == nil || ctx.Tx == nil || !ctx.Tx.InMulti {
		return -1
	}
	return len(ctx.Tx.QueuedCmds)
}

func atomicMultiKeyWrite(name string, argv [][]byte) bool {
	switch name {
	case "mset", "msetnx":
		return len(argv) >= 5
	case "del", "unlink":
		return len(argv) > 2
	case "msetex":
		if len(argv) < 2 {
			return false
		}
		numkeys, err := strconv.Atoi(string(argv[1]))
		if err != nil {
			return false
		}
		return numkeys > 1
	case "blpop", "brpop":
		return true
	}
	return false
}

func aclCheckOperands(user *acl.User, cmdName string, args [][]byte) []byte {
	span := commandKeys(cmdName, args)
	step := span.step
	if step < 1 {
		step = 1
	}
	for i := 0; i < len(span.keys); i += step {
		if !user.CanAccessKey(string(span.keys[i])) {
			return []byte("-NOPERM this user has no permissions to access one of the keys used as arguments\r\n")
		}
	}
	for _, dest := range span.extra {
		if !user.CanAccessKey(string(dest)) {
			return []byte("-NOPERM this user has no permissions to access one of the keys used as arguments\r\n")
		}
	}
	for _, channel := range channelOperands(cmdName, args) {
		if !user.CanAccessChannel(string(channel)) {
			return []byte("-NOPERM this user has no permissions to access one of the channels used as arguments\r\n")
		}
	}
	return nil
}

func channelOperands(cmdName string, args [][]byte) [][]byte {
	switch cmdName {
	case "publish":
		if len(args) == 0 {
			return nil
		}
		return args[:1]
	case "subscribe", "psubscribe":
		return args
	}
	return nil
}

func Queued() []byte {
	return []byte("+QUEUED\r\n")
}

// Global default table containing all standard commands.
var DefaultTable = NewTable()

// Helper functions for formatting RESP responses

func OK() []byte {
	return []byte("+OK\r\n")
}

func PONG() []byte {
	return []byte("+PONG\r\n")
}

func SimpleString(s string) []byte {
	return []byte("+" + s + "\r\n")
}

// errorCodes are the RESP error prefixes a caller may already have baked into the
// message it passes to Error. Without this check they would come back out as
// "-ERR WRONGTYPE ..." or "-ERR ERR ...", neither of which a client can classify.
var errorCodes = map[string]struct{}{
	"ERR": {}, "WRONGTYPE": {}, "NOSCRIPT": {}, "NOPERM": {}, "NOAUTH": {},
	"NOGROUP": {}, "BUSYGROUP": {}, "BUSYKEY": {}, "EXECABORT": {}, "LOADING": {},
	"MASTERDOWN": {}, "MISCONF": {}, "NOREPLICAS": {}, "OOM": {}, "READONLY": {},
	"CROSSSLOT": {}, "MOVED": {}, "ASK": {}, "TRYAGAIN": {}, "CLUSTERDOWN": {},
	"NOTBUSY": {}, "UNBLOCKED": {}, "BUSY": {}, "NOPROTO": {}, "WRONGPASS": {},
	"NOMASTERLINK": {}, "NOTFOUND": {}, "INPROG": {},
}

// hasErrorCode reports whether msg already starts with one of errorCodes.
func hasErrorCode(msg string) bool {
	i := strings.IndexByte(msg, ' ')
	if i <= 0 {
		i = len(msg)
	}
	_, ok := errorCodes[msg[:i]]
	return ok
}

func Error(msg string) []byte {
	if hasErrorCode(msg) {
		return []byte("-" + msg + "\r\n")
	}
	return []byte("-ERR " + msg + "\r\n")
}

func Integer(n int64) []byte {
	return []byte(fmt.Sprintf(":%d\r\n", n))
}

func NullBulkString() []byte {
	return []byte("$-1\r\n")
}

func BulkString(data []byte) []byte {
	var buf bytes.Buffer
	buf.WriteString(fmt.Sprintf("$%d\r\n", len(data)))
	buf.Write(data)
	buf.WriteString("\r\n")
	return buf.Bytes()
}

func Array(elements [][]byte) []byte {
	var buf bytes.Buffer
	buf.WriteString(fmt.Sprintf("*%d\r\n", len(elements)))
	for _, el := range elements {
		buf.Write(el)
	}
	return buf.Bytes()
}
