package commands

import (
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gosuda/gopherdis/acl"
	"github.com/gosuda/gopherdis/db"
	"github.com/gosuda/gopherdis/pubsub"
)

func monitorTestArgv(parts ...string) [][]byte {
	argv := make([][]byte, len(parts))
	for i, part := range parts {
		argv[i] = []byte(part)
	}
	return argv
}

func monitorTestNextEvent(t *testing.T, sub *MonitorSub) string {
	t.Helper()
	select {
	case event := <-sub.Events:
		return string(event)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for monitor event")
		return ""
	}
}

func monitorTestAssertNoEvent(t *testing.T, sub *MonitorSub) {
	t.Helper()
	select {
	case event := <-sub.Events:
		t.Fatalf("unexpected monitor event %q", event)
	default:
	}
}

func TestMonitorRequiresConnectionContext(t *testing.T) {
	metrics := NewServerMetrics()
	database := db.NewShardedDB()
	done := make(chan struct{})

	cases := []*Context{
		{DB: database, ClientID: 1, Done: done},
		{DB: database, Metrics: metrics, ClientID: 1},
		{DB: database, Metrics: metrics, Done: done},
	}
	for i, ctx := range cases {
		reply := DefaultTable.Execute(ctx, monitorTestArgv("MONITOR"))
		if len(reply) == 0 || reply[0] != '-' {
			t.Fatalf("case %d: MONITOR without connection support reply %q, want error", i, reply)
		}
	}
	if sub := metrics.MonitorSubFor(1); sub != nil {
		t.Fatalf("MONITOR without connection support registered subscription %+v", sub)
	}
}

func TestMonitorPublishesOnlyCommandNameTimestampAndClientID(t *testing.T) {
	metrics := NewServerMetrics()
	database := db.NewShardedDB()
	monitorCtx := &Context{DB: database, Metrics: metrics, ClientID: 41, Done: make(chan struct{})}

	reply := DefaultTable.Execute(monitorCtx, monitorTestArgv("MONITOR"))
	if string(reply) != "+OK\r\n" {
		t.Fatalf("MONITOR reply %q, want +OK", reply)
	}
	reply = DefaultTable.Execute(monitorCtx, monitorTestArgv("MONITOR"))
	if len(reply) == 0 || reply[0] != '-' {
		t.Fatalf("second MONITOR reply %q, want error", reply)
	}

	sub := metrics.MonitorSubFor(41)
	if sub == nil {
		t.Fatal("MONITOR did not register a subscription")
	}
	defer sub.Close()

	other := &Context{DB: database, Metrics: metrics, ClientID: 7}
	DefaultTable.Execute(other, monitorTestArgv("SET", "monitorsecretkey", "monitorsecretvalue"))
	DefaultTable.Execute(other, monitorTestArgv("AUTH", "monitorsecretpassword"))
	DefaultTable.Execute(other, monitorTestArgv("PING"))

	timePattern := regexp.MustCompile(`^[0-9]+\.[0-9]{6}$`)
	for _, want := range []string{"set", "ping"} {
		event := monitorTestNextEvent(t, sub)
		header, payload, ok := strings.Cut(event, "\r\n")
		if !(ok && strings.HasSuffix(payload, "\r\n") && header == "$"+strconv.Itoa(len(payload)-2)) {
			t.Fatalf("invalid monitor bulk frame %q", event)
		}
		stamp, rest, ok := strings.Cut(strings.TrimSuffix(payload, "\r\n"), " ")
		if !(ok && rest == "[7] "+want && timePattern.MatchString(stamp)) {
			t.Fatalf("monitor must publish only a timestamp, client 7 and %s; got %q", want, event)
		}
	}
	monitorTestAssertNoEvent(t, sub)

	metrics.UnregisterMonitor(41)
	if !sub.Stopped() {
		t.Fatal("subscription not stopped after unregister")
	}
	DefaultTable.Execute(other, monitorTestArgv("PING"))
	monitorTestAssertNoEvent(t, sub)
}

func TestMonitorOverflowDropsSlowReader(t *testing.T) {
	metrics := NewServerMetrics()
	database := db.NewShardedDB()
	monitorCtx := &Context{DB: database, Metrics: metrics, ClientID: 41, Done: make(chan struct{})}

	reply := DefaultTable.Execute(monitorCtx, monitorTestArgv("MONITOR"))
	if string(reply) != "+OK\r\n" {
		t.Fatalf("MONITOR reply %q, want +OK", reply)
	}
	sub := metrics.MonitorSubFor(41)
	if sub == nil {
		t.Fatal("MONITOR did not register a subscription")
	}

	other := &Context{DB: database, Metrics: metrics, ClientID: 7}
	for i := 0; i < 200; i++ {
		DefaultTable.Execute(other, monitorTestArgv("PING"))
	}

	if !sub.Slow() {
		t.Fatal("subscription not marked slow after overflow")
	}
	if !sub.Stopped() {
		t.Fatal("subscription not stopped after overflow")
	}
	if got := metrics.MonitorSubFor(41); got != nil {
		t.Fatalf("overflowing subscription still registered: %+v", got)
	}

	reply = DefaultTable.Execute(monitorCtx, monitorTestArgv("MONITOR"))
	if string(reply) != "+OK\r\n" {
		t.Fatalf("re-MONITOR reply %q, want +OK", reply)
	}
	fresh := metrics.MonitorSubFor(41)
	if fresh == nil {
		t.Fatal("re-MONITOR did not register a fresh subscription")
	}
	defer fresh.Close()
	if fresh == sub {
		t.Fatal("re-MONITOR returned the old overflowed subscription")
	}
	if fresh.Stopped() {
		t.Fatal("fresh subscription stopped after re-MONITOR")
	}

	DefaultTable.Execute(other, monitorTestArgv("PING"))
	event := monitorTestNextEvent(t, fresh)
	if !strings.Contains(event, "[7]") || !strings.Contains(event, " ping") {
		t.Fatalf("fresh monitor event %q, want ping from client 7", event)
	}
}

func TestResetCommandClearsWatchMonitorUserAndProtocol(t *testing.T) {
	metrics := NewServerMetrics()
	clientID := metrics.RegisterClient("127.0.0.1:19001")
	database := db.NewShardedDB()
	aclMgr := acl.NewManager()
	privileged := acl.NewUser("alice", false)
	privileged.Enabled = true
	privileged.AllCommands = true
	privileged.KeyPatterns = []string{"resetwatchkey"}

	hub := pubsub.NewShardedHub()
	sub := pubsub.NewSubscriber(991)
	sub.SetProto(3)
	hub.Subscribe(sub, "resetnews")

	ctx := &Context{
		DB: database, Metrics: metrics, ClientID: clientID, Done: make(chan struct{}),
		Tx: NewTxState(), ACL: aclMgr, User: privileged, Proto: 3, PubSub: hub, Sub: sub,
	}

	if reply := DefaultTable.Execute(ctx, monitorTestArgv("MONITOR")); string(reply) != "+OK\r\n" {
		t.Fatalf("MONITOR reply %q, want +OK", reply)
	}
	monitorSub := metrics.MonitorSubFor(clientID)
	if monitorSub == nil {
		t.Fatal("MONITOR did not register a subscription")
	}
	if reply := DefaultTable.Execute(ctx, monitorTestArgv("WATCH", "resetwatchkey")); string(reply) != "+OK\r\n" {
		t.Fatalf("WATCH reply %q, want +OK", reply)
	}
	if reply := DefaultTable.Execute(ctx, monitorTestArgv("SET", "resetwatchkey", "v1")); string(reply) != "+OK\r\n" {
		t.Fatalf("SET reply %q, want +OK", reply)
	}
	_ = monitorTestNextEvent(t, monitorSub)
	_ = monitorTestNextEvent(t, monitorSub)

	if reply := DefaultTable.Execute(ctx, monitorTestArgv("RESET")); string(reply) != "+RESET\r\n" {
		t.Fatalf("RESET reply %q, want +RESET", reply)
	}
	if got := metrics.MonitorSubFor(clientID); got != nil {
		t.Fatalf("monitor still registered after RESET: %+v", got)
	}
	if !monitorSub.Stopped() {
		t.Fatal("monitor subscription not stopped after RESET")
	}
	if ctx.Tx.InMulti || len(ctx.Tx.QueuedCmds) != 0 || len(ctx.Tx.Watched) != 0 {
		t.Fatalf("transaction state not cleared after RESET: %+v", ctx.Tx)
	}
	if ctx.User != aclMgr.GetUser("default") {
		t.Fatalf("user after RESET = %+v, want default user", ctx.User)
	}
	if ctx.Proto != 2 || sub.Proto() != 2 {
		t.Fatalf("protocol after RESET = %d/%d, want 2/2", ctx.Proto, sub.Proto())
	}
	if sub.HasSubscriptions() {
		t.Fatal("subscriptions not cleared after RESET")
	}
	if reply := DefaultTable.Execute(ctx, monitorTestArgv("PING")); string(reply) != "+PONG\r\n" {
		t.Fatalf("PING after RESET reply %q, want +PONG", reply)
	}

	other := &Context{DB: database, Metrics: metrics, ClientID: 4242}
	DefaultTable.Execute(other, monitorTestArgv("SET", "resetwatchkey", "v2"))
	monitorTestAssertNoEvent(t, monitorSub)
	DefaultTable.Execute(other, monitorTestArgv("PING"))
	monitorTestAssertNoEvent(t, monitorSub)

	if reply := DefaultTable.Execute(ctx, monitorTestArgv("MULTI")); string(reply) != "+OK\r\n" {
		t.Fatalf("MULTI reply %q, want +OK", reply)
	}
	if reply := DefaultTable.Execute(ctx, monitorTestArgv("SET", "resetotherkey", "x")); string(reply) != "+QUEUED\r\n" {
		t.Fatalf("SET in MULTI reply %q, want +QUEUED", reply)
	}
	reply := DefaultTable.Execute(ctx, monitorTestArgv("EXEC"))
	if string(reply) == "*-1\r\n" || !strings.Contains(string(reply), "+OK") {
		t.Fatalf("EXEC after RESET and watched-key change reply %q, want successful array", reply)
	}

	if reply := DefaultTable.Execute(ctx, monitorTestArgv("MONITOR")); string(reply) != "+OK\r\n" {
		t.Fatalf("re-MONITOR reply %q, want +OK", reply)
	}
	fresh := metrics.MonitorSubFor(clientID)
	if fresh == nil || fresh == monitorSub {
		t.Fatalf("re-MONITOR subscription = %p, want fresh subscription", fresh)
	}
	defer fresh.Close()
	DefaultTable.Execute(other, monitorTestArgv("PING"))
	event := monitorTestNextEvent(t, fresh)
	if !strings.Contains(event, "[4242]") || !strings.Contains(event, " ping") {
		t.Fatalf("monitor event after re-register %q, want ping from client 4242", event)
	}
}

func TestResetDeniedOrMalformedLeavesConnectionStateIntact(t *testing.T) {
	metrics := NewServerMetrics()
	clientID := metrics.RegisterClient("127.0.0.1:19002")
	database := db.NewShardedDB()
	aclMgr := acl.NewManager()
	defaultUser := aclMgr.GetUser("default")
	restricted := acl.NewUser("bob", false)
	restricted.Enabled = true

	ctx := &Context{
		DB: database, Metrics: metrics, ClientID: clientID, Done: make(chan struct{}),
		Tx: NewTxState(), ACL: aclMgr, User: defaultUser, Proto: 3,
	}
	if reply := DefaultTable.Execute(ctx, monitorTestArgv("MONITOR")); string(reply) != "+OK\r\n" {
		t.Fatalf("MONITOR reply %q, want +OK", reply)
	}
	monitorSub := metrics.MonitorSubFor(clientID)
	if monitorSub == nil {
		t.Fatal("MONITOR did not register a subscription")
	}
	defer monitorSub.Close()
	if reply := DefaultTable.Execute(ctx, monitorTestArgv("WATCH", "resetdeniedkey")); string(reply) != "+OK\r\n" {
		t.Fatalf("WATCH reply %q, want +OK", reply)
	}
	_ = monitorTestNextEvent(t, monitorSub)

	assertIntact := func(stage string) {
		t.Helper()
		if metrics.MonitorSubFor(clientID) != monitorSub || monitorSub.Stopped() {
			t.Fatalf("%s: monitor not intact after rejected RESET", stage)
		}
		if len(ctx.Tx.Watched) != 1 {
			t.Fatalf("%s: watched keys = %d, want 1", stage, len(ctx.Tx.Watched))
		}
	}

	reply := DefaultTable.Execute(ctx, monitorTestArgv("RESET", "extra"))
	if len(reply) == 0 || reply[0] != '-' {
		t.Fatalf("RESET with extra arg reply %q, want error", reply)
	}
	assertIntact("malformed RESET")
	if ctx.Proto != 3 {
		t.Fatalf("protocol after malformed RESET = %d, want 3", ctx.Proto)
	}

	ctx.User = restricted
	reply = DefaultTable.Execute(ctx, monitorTestArgv("RESET"))
	if !strings.HasPrefix(string(reply), "-NOPERM") {
		t.Fatalf("RESET by restricted user reply %q, want NOPERM", reply)
	}
	assertIntact("denied RESET")
	if ctx.User != restricted || ctx.Proto != 3 {
		t.Fatalf("user/proto changed after denied RESET: user=%+v proto=%d", ctx.User, ctx.Proto)
	}

	ctx.User = defaultUser
	if reply := DefaultTable.Execute(ctx, monitorTestArgv("RESET")); string(reply) != "+RESET\r\n" {
		t.Fatalf("RESET reply %q, want +RESET", reply)
	}
	if metrics.MonitorSubFor(clientID) != nil || !monitorSub.Stopped() {
		t.Fatal("monitor not cleared after successful RESET")
	}
	if len(ctx.Tx.Watched) != 0 {
		t.Fatalf("watched keys after RESET = %d, want 0", len(ctx.Tx.Watched))
	}
}
