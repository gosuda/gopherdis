package commands

import (
	"strings"
	"testing"

	"github.com/gosuda/gopherdis/acl"
	"github.com/gosuda/gopherdis/db"
	"github.com/gosuda/gopherdis/pubsub"
)

func TestACLCommands(t *testing.T) {
	database := db.NewShardedDB()
	aclMgr := acl.NewManager()
	ctx := &Context{
		DB:   database,
		ACL:  aclMgr,
		User: aclMgr.GetUser("default"),
	}

	// 1. ACL WHOAMI -> default
	res := DefaultTable.Execute(ctx, [][]byte{[]byte("ACL"), []byte("WHOAMI")})
	if string(res) != "$7\r\ndefault\r\n" {
		t.Fatalf("expected default from WHOAMI, got %q", res)
	}

	// 2. ACL SETUSER alice on >secret123 ~k +@read +set -del +acl
	res = DefaultTable.Execute(ctx, [][]byte{
		[]byte("ACL"), []byte("SETUSER"), []byte("alice"),
		[]byte("on"), []byte(">secret123"), []byte("+@read"), []byte("+set"), []byte("~k"), []byte("-del"), []byte("+acl"),
	})
	if string(res) != "+OK\r\n" {
		t.Fatalf("expected +OK on ACL SETUSER, got %q", res)
	}

	// 3. AUTH alice wrongpass -> WRONGPASS error
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("AUTH"), []byte("alice"), []byte("wrongpass")})
	if !strings.HasPrefix(string(res), "-WRONGPASS") {
		t.Fatalf("expected WRONGPASS error, got %q", res)
	}

	// 4. AUTH alice secret123 -> +OK
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("AUTH"), []byte("alice"), []byte("secret123")})
	if string(res) != "+OK\r\n" {
		t.Fatalf("expected +OK on correct AUTH, got %q", res)
	}

	// 5. ACL WHOAMI -> alice
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("ACL"), []byte("WHOAMI")})
	if string(res) != "$5\r\nalice\r\n" {
		t.Fatalf("expected alice from WHOAMI, got %q", res)
	}

	// 6. SET other v -> denied by ~k key restriction -> -NOPERM
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("SET"), []byte("other"), []byte("v")})
	if !strings.HasPrefix(string(res), "-NOPERM") {
		t.Fatalf("expected -NOPERM on SET other for alice, got %q", res)
	}

	// 7. SET k v -> allowed (+set)
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("SET"), []byte("k"), []byte("v")})
	if string(res) != "+OK\r\n" {
		t.Fatalf("expected +OK on SET for alice, got %q", res)
	}

	// 8. GET k -> allowed (+@read)
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("GET"), []byte("k")})
	if string(res) != "$1\r\nv\r\n" {
		t.Fatalf("expected $1\\r\\nv\\r\\n on GET, got %q", res)
	}

	// 9. DEL k -> denied (-del) -> -NOPERM
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("DEL"), []byte("k")})
	if !strings.HasPrefix(string(res), "-NOPERM") {
		t.Fatalf("expected -NOPERM on DEL for alice, got %q", res)
	}
}

func aclKeyArgv(parts ...string) [][]byte {
	argv := make([][]byte, len(parts))
	for i, p := range parts {
		argv[i] = []byte(p)
	}
	return argv
}

func aclKeyExec(ctx *Context, parts ...string) string {
	return string(DefaultTable.Execute(ctx, aclKeyArgv(parts...)))
}

func aclKeyScopedUser(t *testing.T) *acl.User {
	t.Helper()
	u := acl.NewUser("scoped", false)
	for _, rule := range []string{"on", "~cached:*", "&news:*", "+@all"} {
		if err := u.ApplyRule(rule); err != nil {
			t.Fatalf("ApplyRule(%q): %v", rule, err)
		}
	}
	return u
}

func aclKeyContexts(t *testing.T) (database *db.ShardedDB, defaultCtx, scopedCtx *Context) {
	t.Helper()
	database = db.NewShardedDB()
	mgr := acl.NewManager()
	defaultCtx = &Context{DB: database, ACL: mgr, User: mgr.GetUser("default")}
	scopedCtx = &Context{DB: database, ACL: mgr, User: aclKeyScopedUser(t)}
	return database, defaultCtx, scopedCtx
}

func TestACLKeyDispatchEnforcement(t *testing.T) {
	_, defaultCtx, scopedCtx := aclKeyContexts(t)
	if got := aclKeyExec(scopedCtx, "SET", "cached:a", "1"); got != "+OK\r\n" {
		t.Fatalf("SET permitted key = %q, want +OK", got)
	}
	if got := aclKeyExec(scopedCtx, "SET", "secret:a", "1"); !strings.HasPrefix(got, "-NOPERM") || !strings.Contains(got, "keys used as arguments") {
		t.Fatalf("SET denied key = %q, want key NOPERM", got)
	}
	if got := aclKeyExec(defaultCtx, "GET", "secret:a"); got != "$-1\r\n" {
		t.Fatalf("denied SET wrote secret:a, GET = %q", got)
	}
	if got := aclKeyExec(scopedCtx, "MSET", "cached:b", "2", "secret:b", "3"); !strings.HasPrefix(got, "-NOPERM") {
		t.Fatalf("MSET with denied second key = %q, want NOPERM", got)
	}
	if got := aclKeyExec(defaultCtx, "GET", "cached:b"); got != "$-1\r\n" {
		t.Fatalf("MSET partially wrote cached:b, GET = %q", got)
	}
	if got := aclKeyExec(scopedCtx, "MSET", "cached:b", "secret:b"); got != "+OK\r\n" {
		t.Fatalf("MSET value that looks like a denied key = %q, want +OK", got)
	}
	if got := aclKeyExec(defaultCtx, "GET", "cached:b"); got != "$8\r\nsecret:b\r\n" {
		t.Fatalf("MSET value = %q, want secret:b", got)
	}
	if got := aclKeyExec(scopedCtx, "DEL", "cached:a", "secret:a"); !strings.HasPrefix(got, "-NOPERM") {
		t.Fatalf("DEL with denied key = %q, want NOPERM", got)
	}
	if got := aclKeyExec(defaultCtx, "GET", "cached:a"); got != "$1\r\n1\r\n" {
		t.Fatalf("partial DEL removed cached:a, GET = %q", got)
	}
	if got := aclKeyExec(defaultCtx, "SET", "cached:src", "v"); got != "+OK\r\n" {
		t.Fatalf("setup SET cached:src = %q", got)
	}
	for _, argv := range []struct {
		name  string
		parts []string
	}{
		{"RENAME denied destination", []string{"RENAME", "cached:src", "secret:dst"}},
		{"COPY denied destination", []string{"COPY", "cached:src", "secret:dst"}},
		{"BITOP denied destination", []string{"BITOP", "AND", "secret:dst", "cached:src"}},
		{"ZINTERSTORE denied destination", []string{"ZINTERSTORE", "secret:dst", "1", "cached:zset"}},
	} {
		if got := aclKeyExec(scopedCtx, argv.parts...); !strings.HasPrefix(got, "-NOPERM") {
			t.Fatalf("%s = %q, want NOPERM", argv.name, got)
		}
	}
	if got := aclKeyExec(defaultCtx, "RPUSH", "cached:list", "a"); got == "" || strings.HasPrefix(got, "-") {
		t.Fatalf("setup RPUSH cached:list = %q", got)
	}
	if got := aclKeyExec(scopedCtx, "SORT", "cached:list", "STORE", "secret:dst"); !strings.HasPrefix(got, "-NOPERM") {
		t.Fatalf("SORT STORE denied destination = %q, want NOPERM", got)
	}
	if got := aclKeyExec(defaultCtx, "GET", "cached:src"); got != "$1\r\nv\r\n" {
		t.Fatalf("denied destination commands changed cached:src, GET = %q", got)
	}
	if got := aclKeyExec(defaultCtx, "GET", "secret:dst"); got != "$-1\r\n" {
		t.Fatalf("denied destination commands wrote secret:dst, GET = %q", got)
	}
	if got := aclKeyExec(scopedCtx, "GET", "secret:a"); !strings.HasPrefix(got, "-NOPERM") {
		t.Fatalf("GET denied key = %q, want NOPERM", got)
	}
}

func TestACLChannelDispatchEnforcement(t *testing.T) {
	database := db.NewShardedDB()
	mgr := acl.NewManager()
	scoped := aclKeyScopedUser(t)
	hub := pubsub.NewShardedHub()
	listener := pubsub.NewSubscriber(hub.NextSubscriberID())
	hub.Subscribe(listener, "news:tech")
	hub.Subscribe(listener, "secret:chan")
	newPubCtx := func(sub *pubsub.Subscriber) *Context {
		return &Context{DB: database, ACL: mgr, User: scoped, PubSub: hub, Sub: sub}
	}
	if got := aclKeyExec(newPubCtx(pubsub.NewSubscriber(hub.NextSubscriberID())), "PUBLISH", "news:tech", "hello"); got != ":1\r\n" {
		t.Fatalf("PUBLISH permitted channel = %q, want :1", got)
	}
	select {
	case msg := <-listener.MsgCh:
		if !strings.Contains(string(msg), "hello") {
			t.Fatalf("listener received %q, want hello", msg)
		}
	default:
		t.Fatal("listener did not receive permitted publish")
	}
	if got := aclKeyExec(newPubCtx(pubsub.NewSubscriber(hub.NextSubscriberID())), "PUBLISH", "secret:chan", "hello"); !strings.HasPrefix(got, "-NOPERM") || !strings.Contains(got, "channels used as arguments") {
		t.Fatalf("PUBLISH denied channel = %q, want channel NOPERM", got)
	}
	select {
	case msg := <-listener.MsgCh:
		t.Fatalf("denied publish was delivered: %q", msg)
	default:
	}
	subCtx := newPubCtx(pubsub.NewSubscriber(hub.NextSubscriberID()))
	if got := aclKeyExec(subCtx, "SUBSCRIBE", "news:alerts", "sports:tech"); !strings.HasPrefix(got, "-NOPERM") {
		t.Fatalf("SUBSCRIBE with denied channel = %q, want NOPERM", got)
	}
	if n := subCtx.Sub.SubCount(); n != 0 {
		t.Fatalf("partial SUBSCRIBE registered %d subscriptions, want 0", n)
	}
	if got := aclKeyExec(subCtx, "SUBSCRIBE", "news:alerts"); !strings.Contains(got, "subscribe") {
		t.Fatalf("SUBSCRIBE permitted channel = %q, want subscribe reply", got)
	}
	patCtx := newPubCtx(pubsub.NewSubscriber(hub.NextSubscriberID()))
	if got := aclKeyExec(patCtx, "PSUBSCRIBE", "news:*"); !strings.Contains(got, "psubscribe") {
		t.Fatalf("PSUBSCRIBE permitted pattern = %q, want psubscribe reply", got)
	}
	for _, pattern := range []string{"*", "sports:*"} {
		if got := aclKeyExec(patCtx, "PSUBSCRIBE", pattern); !strings.HasPrefix(got, "-NOPERM") {
			t.Fatalf("PSUBSCRIBE %q = %q, want NOPERM", pattern, got)
		}
	}
}

func TestACLWildcardListsRespectPatterns(t *testing.T) {
	_, defaultCtx, scopedCtx := aclKeyContexts(t)
	for _, kv := range [][2]string{{"cached:a", "1"}, {"secret:a", "1"}, {"cached:b", "1"}} {
		if got := aclKeyExec(defaultCtx, "SET", kv[0], kv[1]); got != "+OK\r\n" {
			t.Fatalf("setup SET %s = %q", kv[0], got)
		}
	}
	got := aclKeyExec(scopedCtx, "KEYS", "*")
	if !strings.Contains(got, "cached:a") || !strings.Contains(got, "cached:b") || strings.Contains(got, "secret:a") {
		t.Fatalf("scoped KEYS * = %q, want only cached keys", got)
	}
	got = aclKeyExec(scopedCtx, "SCAN", "0", "MATCH", "*", "COUNT", "100")
	if !strings.Contains(got, "cached:a") || strings.Contains(got, "secret:a") {
		t.Fatalf("scoped SCAN = %q, want only cached keys", got)
	}
	got = aclKeyExec(scopedCtx, "RANDOMKEY")
	if !strings.Contains(got, "cached:") || strings.Contains(got, "secret:") {
		t.Fatalf("scoped RANDOMKEY = %q, want a cached key", got)
	}
	hub := pubsub.NewShardedHub()
	listener := pubsub.NewSubscriber(hub.NextSubscriberID())
	hub.Subscribe(listener, "news:tech")
	hub.Subscribe(listener, "secret:chan")
	scopedCtx.PubSub = hub
	scopedCtx.Sub = pubsub.NewSubscriber(hub.NextSubscriberID())
	got = aclKeyExec(scopedCtx, "PUBSUB", "CHANNELS", "*")
	if !strings.Contains(got, "news:tech") || strings.Contains(got, "secret:chan") {
		t.Fatalf("scoped PUBSUB CHANNELS = %q, want only news:tech", got)
	}
	got = aclKeyExec(scopedCtx, "PUBSUB", "NUMSUB", "news:tech", "secret:chan")
	if !strings.Contains(got, "news:tech") || strings.Contains(got, "secret:chan") {
		t.Fatalf("scoped PUBSUB NUMSUB = %q, want only news:tech", got)
	}
}

func TestACLTransactionKeyDenial(t *testing.T) {
	_, defaultCtx, scopedCtx := aclKeyContexts(t)
	scopedCtx.Tx = NewTxState()
	if got := aclKeyExec(scopedCtx, "MULTI"); got != "+OK\r\n" {
		t.Fatalf("MULTI = %q, want +OK", got)
	}
	if got := aclKeyExec(scopedCtx, "SET", "cached:tx", "1"); got != "+QUEUED\r\n" {
		t.Fatalf("queued permitted SET = %q, want +QUEUED", got)
	}
	if got := aclKeyExec(scopedCtx, "SET", "secret:tx", "2"); !strings.HasPrefix(got, "-NOPERM") {
		t.Fatalf("queued denied SET = %q, want NOPERM", got)
	}
	if got := aclKeyExec(scopedCtx, "EXEC"); !strings.HasPrefix(got, "-EXECABORT") {
		t.Fatalf("EXEC after denied queue = %q, want EXECABORT", got)
	}
	if got := aclKeyExec(defaultCtx, "GET", "cached:tx"); got != "$-1\r\n" {
		t.Fatalf("aborted transaction wrote cached:tx, GET = %q", got)
	}
	if got := aclKeyExec(scopedCtx, "MULTI"); got != "+OK\r\n" {
		t.Fatalf("second MULTI = %q, want +OK", got)
	}
	if got := aclKeyExec(scopedCtx, "SET", "cached:tx2", "1"); got != "+QUEUED\r\n" {
		t.Fatalf("queued permitted SET in second MULTI = %q, want +QUEUED", got)
	}
	if got := aclKeyExec(scopedCtx, "EXEC"); !strings.Contains(got, "+OK") {
		t.Fatalf("EXEC permitted transaction = %q, want +OK element", got)
	}
	if got := aclKeyExec(defaultCtx, "GET", "cached:tx2"); got != "$1\r\n1\r\n" {
		t.Fatalf("permitted transaction did not write cached:tx2, GET = %q", got)
	}
	noSet := acl.NewUser("noset", false)
	for _, rule := range []string{"on", "~cached:*", "+get", "+multi", "+exec"} {
		if err := noSet.ApplyRule(rule); err != nil {
			t.Fatalf("ApplyRule(%q): %v", rule, err)
		}
	}
	cmdCtx := &Context{DB: defaultCtx.DB, ACL: defaultCtx.ACL, User: noSet, Tx: NewTxState()}
	if got := aclKeyExec(cmdCtx, "MULTI"); got != "+OK\r\n" {
		t.Fatalf("MULTI for command-denied user = %q, want +OK", got)
	}
	if got := aclKeyExec(cmdCtx, "GET", "cached:tx2"); got != "+QUEUED\r\n" {
		t.Fatalf("queued permitted GET = %q, want +QUEUED", got)
	}
	if got := aclKeyExec(cmdCtx, "SET", "cached:tx2", "9"); !strings.HasPrefix(got, "-NOPERM") {
		t.Fatalf("queued command denied by CanExecute = %q, want NOPERM", got)
	}
	if got := aclKeyExec(cmdCtx, "EXEC"); !strings.HasPrefix(got, "-EXECABORT") {
		t.Fatalf("EXEC after command-denied queue = %q, want EXECABORT", got)
	}
	if got := aclKeyExec(defaultCtx, "GET", "cached:tx2"); got != "$1\r\n1\r\n" {
		t.Fatalf("aborted command-denied transaction changed cached:tx2, GET = %q", got)
	}
}

func TestACLScriptKeyEnforcement(t *testing.T) {
	_, defaultCtx, scopedCtx := aclKeyContexts(t)
	script := "redis.call('SET', KEYS[2], 'pwned'); return redis.call('SET', KEYS[1], 'x')"
	got := aclKeyExec(scopedCtx, "EVAL", script, "2", "secret:eval", "cached:side")
	if !strings.HasPrefix(got, "-NOPERM") {
		t.Fatalf("EVAL with denied declared key = %q, want NOPERM", got)
	}
	if got := aclKeyExec(defaultCtx, "GET", "cached:side"); got != "$-1\r\n" {
		t.Fatalf("denied EVAL ran its script and wrote cached:side, GET = %q", got)
	}
	if got := aclKeyExec(defaultCtx, "GET", "secret:eval"); got != "$-1\r\n" {
		t.Fatalf("denied EVAL wrote secret:eval, GET = %q", got)
	}
	inner := "return redis.call('SET', 'secret:inner', 'x')"
	got = aclKeyExec(scopedCtx, "EVAL", inner, "0")
	if len(got) == 0 || got[0] != '-' {
		t.Fatalf("EVAL with denied inner key = %q, want error reply", got)
	}
	if got := aclKeyExec(defaultCtx, "GET", "secret:inner"); got != "$-1\r\n" {
		t.Fatalf("script wrote denied inner key secret:inner, GET = %q", got)
	}
	got = aclKeyExec(scopedCtx, "EVAL", "return redis.call('SET', KEYS[1], ARGV[1])", "1", "cached:eval", "hello")
	if got != "+OK\r\n" {
		t.Fatalf("permitted EVAL = %q, want +OK", got)
	}
	if got := aclKeyExec(defaultCtx, "GET", "cached:eval"); got != "$5\r\nhello\r\n" {
		t.Fatalf("permitted EVAL did not write cached:eval, GET = %q", got)
	}
}

func TestACLDefaultUserAndMalformedArity(t *testing.T) {
	_, defaultCtx, scopedCtx := aclKeyContexts(t)
	if got := aclKeyExec(defaultCtx, "SET", "secret:default", "1"); got != "+OK\r\n" {
		t.Fatalf("default user SET any key = %q, want +OK", got)
	}
	if got := aclKeyExec(scopedCtx, "GET"); got != "-ERR wrong number of arguments for 'get' command\r\n" {
		t.Fatalf("scoped GET with no key = %q, want arity error", got)
	}
	if got := aclKeyExec(scopedCtx, "SET", "cached:onlykey"); got != "-ERR wrong number of arguments for 'set' command\r\n" {
		t.Fatalf("scoped SET missing value = %q, want arity error", got)
	}
	if got := aclKeyExec(defaultCtx, "GET", "cached:onlykey"); got != "$-1\r\n" {
		t.Fatalf("arity-denied SET wrote cached:onlykey, GET = %q", got)
	}
	if got := aclKeyExec(scopedCtx, "PING", "secret:message"); strings.HasPrefix(got, "-NOPERM") || !strings.Contains(got, "secret:message") {
		t.Fatalf("PING message must not be treated as a key, reply = %q", got)
	}
	if got := aclKeyExec(scopedCtx, "SELECT", "0"); got != "+OK\r\n" {
		t.Fatalf("SELECT index must not be treated as a key, reply = %q", got)
	}
	if got := aclKeyExec(scopedCtx, "QUIT"); got != "+OK\r\n" {
		t.Fatalf("QUIT with no arguments = %q, want +OK", got)
	}
}

func TestCommandKeysZeroArgsAndKeyless(t *testing.T) {
	zeroCases := []struct {
		name string
		args [][]byte
	}{
		{"get", nil},
		{"set", nil},
		{"blpop", nil},
		{"bitop", nil},
		{"eval", nil},
		{"object", nil},
		{"sort", nil},
		{"monitor", nil},
		{"quit", nil},
		{"randomkey", nil},
		{"ping", aclKeyArgv("secret:message")},
		{"swapdb", aclKeyArgv("0", "1")},
		{"subscribe", aclKeyArgv("secret:chan")},
	}
	for _, tc := range zeroCases {
		if span := commandKeys(tc.name, tc.args); len(span.keys) != 0 || len(span.extra) != 0 {
			t.Fatalf("commandKeys(%q, %q) = %+v, want empty span", tc.name, tc.args, span)
		}
	}
	span := commandKeys("mset", aclKeyArgv("cached:a", "secret:value", "cached:b", "2"))
	if span.step != 2 || len(span.keys) != 4 {
		t.Fatalf("MSET span = %+v, want 4 operands with step 2", span)
	}
	span = commandKeys("eval", aclKeyArgv("return 1", "1", "cached:eval", "secret:arg"))
	if len(span.keys) != 1 || string(span.keys[0]) != "cached:eval" {
		t.Fatalf("EVAL span keys = %q, want only cached:eval", span.keys)
	}
	span = commandKeys("zinterstore", aclKeyArgv("secret:dst", "1", "cached:zset"))
	if len(span.extra) != 1 || string(span.extra[0]) != "secret:dst" || len(span.keys) != 1 || string(span.keys[0]) != "cached:zset" {
		t.Fatalf("ZINTERSTORE span = %+v, want secret:dst extra and cached:zset key", span)
	}
	span = commandKeys("sort", aclKeyArgv("cached:list", "STORE", "secret:dst"))
	if len(span.extra) != 1 || string(span.extra[0]) != "secret:dst" {
		t.Fatalf("SORT span extra = %q, want secret:dst", span.extra)
	}
}
