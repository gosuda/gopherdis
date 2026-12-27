package commands

import (
	"strings"
	"testing"

	"github.com/gosuda/gopherdis/cluster"
	"github.com/gosuda/gopherdis/db"
)

func TestClusterCommands(t *testing.T) {
	database := db.NewShardedDB()
	cm := cluster.NewClusterManager("node_self", "127.0.0.1:7000")
	ctx := &Context{
		DB:      database,
		Cluster: cm,
	}

	// 1. CLUSTER KEYSLOT
	res := DefaultTable.Execute(ctx, [][]byte{[]byte("CLUSTER"), []byte("KEYSLOT"), []byte("{user}:data")})
	if !strings.HasPrefix(string(res), ":") {
		t.Fatalf("expected integer reply from CLUSTER KEYSLOT, got %q", res)
	}

	// 2. CLUSTER INFO
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("CLUSTER"), []byte("INFO")})
	if !strings.Contains(string(res), "cluster_state:ok") {
		t.Fatalf("expected cluster_state:ok in CLUSTER INFO, got %q", res)
	}

	// 3. CLUSTER MEET
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("CLUSTER"), []byte("MEET"), []byte("127.0.0.1"), []byte("7001")})
	if string(res) != "+OK\r\n" {
		t.Fatalf("expected +OK on CLUSTER MEET, got %q", res)
	}

	// 4. CLUSTER NODES
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("CLUSTER"), []byte("NODES")})
	if !strings.Contains(string(res), "node_self") || !strings.Contains(string(res), "node_127.0.0.1_7001") {
		t.Fatalf("expected both nodes in CLUSTER NODES, got %q", res)
	}

	// 5. Test -MOVED redirection when cluster enabled
	cm.SetClusterEnabled(true)
	cm.AddNode("node_remote", "127.0.0.1:7002", cluster.RoleMaster, "")
	// Assign slots 0..5000 to remote node
	cm.AssignSlotRange("node_remote", 0, 5000)

	// Key that hashes into slot < 5000
	// Let's find a key that hashes to slot < 5000
	var remoteKey string
	var remoteSlot uint16
	for i := 0; i < 100; i++ {
		k := string([]byte{byte('a' + i)})
		s := cluster.KeySlot(k)
		if s <= 5000 {
			remoteKey = k
			remoteSlot = s
			break
		}
	}

	res = DefaultTable.Execute(ctx, [][]byte{[]byte("SET"), []byte(remoteKey), []byte("val")})
	expectedMoved := strings.TrimSpace(string(res))
	if !strings.HasPrefix(expectedMoved, "-MOVED") || !strings.Contains(expectedMoved, "127.0.0.1:7002") {
		t.Fatalf("expected -MOVED redirection for remote key (slot %d), got %q", remoteSlot, res)
	}
}

func TestClusterChecksEverySelectedKeyBeforeWriting(t *testing.T) {
	ctx := newCtx()
	cm := cluster.NewClusterManager("local", "127.0.0.1:7000")
	ctx.Cluster = cm

	if got := run(t, ctx, "MSET", "{a}left", "before", "{b}right", "kept"); got != "+OK\r\n" {
		t.Fatal(got)
	}

	cm.SetClusterEnabled(true)
	cm.AddNode("remote", "127.0.0.1:7001", cluster.RoleMaster, "")
	remote := cluster.KeySlot("{b}right")
	cm.AssignSlotRange("remote", remote, remote)

	for _, args := range [][]string{
		{"MGET", "{a}left", "{b}right"},
		{"MGET", "{b}right", "{a}left"},
		{"MSET", "{a}left", "bad", "{b}right", "change"},
		{"MSETEX", "2", "{a}left", "one", "{b}right", "two"},
		{"DEL", "{a}left", "{b}right"},
		{"RENAME", "{a}left", "{b}right"},
		{"EVAL", "return 1", "2", "{a}left", "{b}right"},
		{"XREAD", "STREAMS", "{a}left", "{b}right", "0", "0"},
		{"ZUNIONSTORE", "{a}left", "1", "{b}right"},
		{"SORT", "{a}left", "STORE", "{b}right"},
	} {
		if got := run(t, ctx, args...); !strings.HasPrefix(got, "-CROSSSLOT ") {
			t.Errorf("%v = %q, want CROSSSLOT", args, got)
		}
	}

	if got := run(t, ctx, "MGET", "{b}right", "{b}other"); !strings.HasPrefix(got, "-MOVED ") || !strings.Contains(got, "127.0.0.1:7001") {
		t.Fatalf("same remote slot = %q", got)
	}
	if got := run(t, ctx, "GET", "{a}left"); got != "$6\r\nbefore\r\n" {
		t.Fatalf("rejected writes changed local value: %q", got)
	}
	if got := run(t, ctx, "MSET", "{a}left", "{b}value", "{a}other", "different"); got != "+OK\r\n" {
		t.Fatalf("non-key values must not select slots: %q", got)
	}

	cm.SetClusterEnabled(false)
	if got := run(t, ctx, "GET", "{b}right"); got != "$4\r\nkept\r\n" {
		t.Fatalf("rejected writes changed remote value: %q", got)
	}
}
