package db

import "sync"

func (db *ShardedDB) RegisterListWaiter(keys ...string) (<-chan struct{}, func()) {
	wake := make(chan struct{}, 1)
	db.listWaitMu.Lock()
	if db.listWaiters == nil {
		db.listWaiters = make(map[string]map[chan struct{}]struct{})
	}
	for _, key := range keys {
		set := db.listWaiters[key]
		if set == nil {
			set = make(map[chan struct{}]struct{})
			db.listWaiters[key] = set
		}
		set[wake] = struct{}{}
	}
	db.listWaitMu.Unlock()

	unregister := sync.OnceFunc(func() {
		db.listWaitMu.Lock()
		defer db.listWaitMu.Unlock()
		for _, key := range keys {
			set := db.listWaiters[key]
			delete(set, wake)
			if len(set) == 0 {
				delete(db.listWaiters, key)
			}
		}
	})
	return wake, unregister
}

func (db *ShardedDB) ListWaiterCount(key string) int {
	db.listWaitMu.Lock()
	defer db.listWaitMu.Unlock()
	return len(db.listWaiters[key])
}

func (db *ShardedDB) NotifyListKey(key string) {
	db.listWaitMu.Lock()
	defer db.listWaitMu.Unlock()
	for wake := range db.listWaiters[key] {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
}
