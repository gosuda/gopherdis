package db

import (
	"time"

	"github.com/gosuda/gopherdis/object"
)

// DBEntry represents a single key-value snapshot entry along with its expiration timestamp.
type DBEntry struct {
	Key      string
	Val      *object.Robj
	ExpireAt int64 // Expiration timestamp in Unix milliseconds (0 = no expiry)
}

// captureShardSnapshots captures shallow copies of all active (non-expired)
// entries across all shards at a single point in time by acquiring RLock on
// every shard in strict ascending index order (0..NumShards-1) and releasing
// them in reverse order.
func (db *ShardedDB) captureShardSnapshots() [NumShards][]DBEntry {
	now := time.Now().UnixMilli()
	var snapshots [NumShards][]DBEntry

	for i := 0; i < NumShards; i++ {
		db.shards[i].RLock()
	}
	for i := 0; i < NumShards; i++ {
		s := &db.shards[i]
		if len(s.entries) == 0 {
			continue
		}
		entries := make([]DBEntry, 0, len(s.entries))
		for k, v := range s.entries {
			if s.isExpired(k, now) {
				continue
			}
			entries = append(entries, DBEntry{
				Key:      k,
				Val:      v,
				ExpireAt: s.expires[k],
			})
		}
		if len(entries) > 0 {
			snapshots[i] = entries
		}
	}
	for i := NumShards - 1; i >= 0; i-- {
		db.shards[i].RUnlock()
	}

	return snapshots
}

// ForEachShardSnapshot captures a point-in-time shallow-copy snapshot of all
// active (non-expired) entries across all 64 shards simultaneously, releases
// all shard locks, and then invokes fn for each non-empty shard outside any
// lock so disk I/O or serialization never blocks writers.
//
// This method does not acquire txMu and is safe to call when the caller already
// holds BeginOp or BeginTx (such as SAVE, DEBUG RELOAD, AOF rewrite, and
// replication full resync). Callers that do not hold BeginOp/BeginTx and need
// isolation from concurrent multi-key transactions (BeginTx) should call
// ForEachShardSnapshotTx instead.
func (db *ShardedDB) ForEachShardSnapshot(fn func(entries []DBEntry) error) error {
	snapshots := db.captureShardSnapshots()
	for i := 0; i < NumShards; i++ {
		if len(snapshots[i]) > 0 {
			if err := fn(snapshots[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

// ForEachShardSnapshotTx captures a transaction-consistent point-in-time
// shallow-copy snapshot of all 64 shards under BeginTx() (respecting the
// txMu -> shard lock hierarchy), releases all locks before returning to
// callbacks, and then invokes fn for each non-empty shard completely outside
// any lock so disk I/O never blocks writers.
//
// Callers must NOT already hold BeginOp or BeginTx when calling this method.
func (db *ShardedDB) ForEachShardSnapshotTx(fn func(entries []DBEntry) error) error {
	db.BeginTx()
	snapshots := db.captureShardSnapshots()
	db.EndTx()

	for i := 0; i < NumShards; i++ {
		if len(snapshots[i]) > 0 {
			if err := fn(snapshots[i]); err != nil {
				return err
			}
		}
	}
	return nil
}
