package db

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gosuda/gopherdis/object"
)

func TestForEachShardSnapshot(t *testing.T) {
	db := NewShardedDB()

	// Insert items across shards
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("key:%d", i)
		val := object.CreateStringObject(fmt.Sprintf("val:%d", i))
		_ = db.Set(key, val)
	}

	// Insert an expired item
	_ = db.SetWithExpire("expired_key", object.CreateStringObject("temp"), 1*time.Millisecond)
	time.Sleep(5 * time.Millisecond)

	var collected []DBEntry
	err := db.ForEachShardSnapshot(func(entries []DBEntry) error {
		collected = append(collected, entries...)
		return nil
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(collected) != 100 {
		t.Fatalf("expected 100 active entries, got %d", len(collected))
	}

	for _, entry := range collected {
		if entry.Key == "expired_key" {
			t.Fatalf("expired key was included in snapshot")
		}
	}
}

// findCrossShardKeys returns two keys guaranteed to hash to distinct shards.
func findCrossShardKeys(t *testing.T, d *ShardedDB) (string, string) {
	t.Helper()
	k1 := "tx:key:a"
	s1 := d.GetShardIdx(k1)
	for i := 0; i < 1000; i++ {
		k2 := fmt.Sprintf("tx:key:b:%d", i)
		if d.GetShardIdx(k2) != s1 {
			return k1, k2
		}
	}
	t.Fatal("failed to find two keys in different shards")
	return "", ""
}

// TestForEachShardSnapshotTx_MultiShardConsistency proves that a multi-shard
// transaction invariant (two keys in different shards always updated together
// under BeginTx/EndTx, as in MULTI/EXEC or MSET) is never observed torn by
// ForEachShardSnapshotTx, and that callbacks run completely outside all locks.
func TestForEachShardSnapshotTx_MultiShardConsistency(t *testing.T) {
	d := NewShardedDB()
	k1, k2 := findCrossShardKeys(t, d)

	// Initialize both keys to generation 0.
	d.BeginTx()
	_ = d.Set(k1, object.CreateStringObject("gen:0"))
	_ = d.Set(k2, object.CreateStringObject("gen:0"))
	d.EndTx()

	var stop atomic.Bool
	var wg sync.WaitGroup

	// Writer goroutines continuously update k1 and k2 together to the same value.
	var gen atomic.Int64
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				g := gen.Add(1)
				val := fmt.Sprintf("gen:%d", g)
				d.BeginTx()
				_ = d.Set(k1, object.CreateStringObject(val))
				_ = d.Set(k2, object.CreateStringObject(val))
				d.EndTx()
			}
		}()
	}

	// Snapshot reader verifies k1 and k2 always match in every snapshot.
	for iter := 0; iter < 500; iter++ {
		var v1, v2 string
		var seen1, seen2 bool
		err := d.ForEachShardSnapshotTx(func(entries []DBEntry) error {
			for _, e := range entries {
				switch e.Key {
				case k1:
					v1 = e.Val.String()
					seen1 = true
				case k2:
					v2 = e.Val.String()
					seen2 = true
				}
			}
			return nil
		})
		if err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("ForEachShardSnapshotTx error: %v", err)
		}
		if !seen1 || !seen2 || v1 != v2 {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("torn cross-shard snapshot on iter %d: %s=(%v,%q) %s=(%v,%q)",
				iter, k1, seen1, v1, k2, seen2, v2)
		}
	}

	stop.Store(true)
	wg.Wait()

	// Verify callback runs completely outside any lock (writers are not blocked).
	inCallback := make(chan struct{})
	releaseCallback := make(chan struct{})
	snapDone := make(chan error, 1)
	go func() {
		once := false
		snapDone <- d.ForEachShardSnapshotTx(func(entries []DBEntry) error {
			if !once {
				once = true
				close(inCallback)
				<-releaseCallback
			}
			return nil
		})
	}()

	<-inCallback
	writeDone := make(chan struct{})
	go func() {
		d.BeginTx()
		_ = d.Set(k1, object.CreateStringObject("after"))
		_ = d.Set(k2, object.CreateStringObject("after"))
		d.EndTx()
		close(writeDone)
	}()

	select {
	case <-writeDone:
	case <-time.After(2 * time.Second):
		close(releaseCallback)
		t.Fatal("writer blocked while snapshot callback was executing")
	}
	close(releaseCallback)
	if err := <-snapDone; err != nil {
		t.Fatalf("ForEachShardSnapshotTx failed: %v", err)
	}
}

// TestForEachShardSnapshot_CallerHoldsTxOrOp verifies that ForEachShardSnapshot
// never deadlocks when the caller already holds BeginOp (SAVE / DEBUG RELOAD)
// or BeginTx (AOF rewrite / replication full resync), and preserves cross-shard
// consistency under BeginOp against concurrent BeginTx writers.
func TestForEachShardSnapshot_CallerHoldsTxOrOp(t *testing.T) {
	d := NewShardedDB()
	k1, k2 := findCrossShardKeys(t, d)

	d.BeginTx()
	_ = d.Set(k1, object.CreateStringObject("v:0"))
	_ = d.Set(k2, object.CreateStringObject("v:0"))
	// Must not deadlock when caller already holds BeginTx.
	var count int
	if err := d.ForEachShardSnapshot(func(entries []DBEntry) error {
		count += len(entries)
		return nil
	}); err != nil {
		d.EndTx()
		t.Fatalf("ForEachShardSnapshot under BeginTx failed: %v", err)
	}
	d.EndTx()
	if count != 2 {
		t.Fatalf("expected 2 entries under BeginTx, got %d", count)
	}

	// Under BeginOp, concurrent BeginTx writers must never produce a torn snapshot.
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 1; !stop.Load(); i++ {
			v := fmt.Sprintf("v:%d", i)
			d.BeginTx()
			_ = d.Set(k1, object.CreateStringObject(v))
			_ = d.Set(k2, object.CreateStringObject(v))
			d.EndTx()
		}
	}()

	for iter := 0; iter < 300; iter++ {
		var v1, v2 string
		d.BeginOp()
		err := d.ForEachShardSnapshot(func(entries []DBEntry) error {
			for _, e := range entries {
				if e.Key == k1 {
					v1 = e.Val.String()
				} else if e.Key == k2 {
					v2 = e.Val.String()
				}
			}
			return nil
		})
		d.EndOp()
		if err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("ForEachShardSnapshot under BeginOp failed: %v", err)
		}
		if v1 != v2 || v1 == "" {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("torn snapshot under BeginOp on iter %d: %s=%q %s=%q", iter, k1, v1, k2, v2)
		}
	}

	stop.Store(true)
	wg.Wait()
}
