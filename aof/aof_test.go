package aof

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gosuda/gopherdis/commands"
	"github.com/gosuda/gopherdis/db"
	"github.com/gosuda/gopherdis/object"
)

func TestAOF_FeedAndLoad(t *testing.T) {
	tempDir := t.TempDir()
	aofPath := filepath.Join(tempDir, "test.aof")

	aofEngine, err := OpenAOF(aofPath, FsyncAlways)
	if err != nil {
		t.Fatalf("OpenAOF failed: %v", err)
	}

	// Feed commands
	_ = aofEngine.Feed([][]byte{[]byte("SET"), []byte("foo"), []byte("bar")})
	_ = aofEngine.Feed([][]byte{[]byte("LPUSH"), []byte("mylist"), []byte("v1"), []byte("v2")})
	_ = aofEngine.Feed([][]byte{[]byte("HSET"), []byte("myhash"), []byte("f1"), []byte("v1")})
	_ = aofEngine.Feed([][]byte{[]byte("SADD"), []byte("myset"), []byte("m1"), []byte("m2")})
	_ = aofEngine.Feed([][]byte{[]byte("ZADD"), []byte("myzset"), []byte("10.5"), []byte("zm1")})

	_ = aofEngine.Close()

	// Load into fresh DB
	newDB := db.NewShardedDB()
	aofReader, err := OpenAOF(aofPath, FsyncNo)
	if err != nil {
		t.Fatalf("OpenAOF for load failed: %v", err)
	}
	defer aofReader.Close()

	if err := aofReader.Load(newDB); err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	// Validate loaded state
	val, ok := newDB.Get("foo")
	if !ok || val.String() != "bar" {
		t.Fatalf("expected foo=bar, got %v", val)
	}

	val, ok = newDB.Get("mylist")
	if !ok || val.Type != object.OBJ_LIST {
		t.Fatalf("expected mylist list object")
	}

	val, ok = newDB.Get("myhash")
	if !ok || val.Type != object.OBJ_HASH {
		t.Fatalf("expected myhash hash object")
	}

	val, ok = newDB.Get("myset")
	if !ok || val.Type != object.OBJ_SET {
		t.Fatalf("expected myset set object")
	}

	val, ok = newDB.Get("myzset")
	if !ok || val.Type != object.OBJ_ZSET {
		t.Fatalf("expected myzset zset object")
	}
}

func TestAOF_Rewrite(t *testing.T) {
	tempDir := t.TempDir()
	aofPath := filepath.Join(tempDir, "rewrite.aof")

	aofEngine, err := OpenAOF(aofPath, FsyncEverySec)
	if err != nil {
		t.Fatalf("OpenAOF failed: %v", err)
	}
	defer aofEngine.Close()

	memDB := db.NewShardedDB()

	// Populate DB with 500 keys
	for i := 0; i < 500; i++ {
		key := fmt.Sprintf("k:%d", i)
		val := object.CreateStringObject(fmt.Sprintf("v:%d", i))
		_ = memDB.Set(key, val)
	}

	// Add key with TTL
	_ = memDB.SetWithExpire("exp_key", object.CreateStringObject("exp_val"), 10*time.Second)

	// Perform rewrite
	if err := aofEngine.Rewrite(memDB); err != nil {
		t.Fatalf("Rewrite failed: %v", err)
	}

	if aofEngine.CurrentSize() == 0 {
		t.Fatalf("AOF file size is 0 after rewrite")
	}

	// Load rewritten AOF into a clean DB
	freshDB := db.NewShardedDB()
	if err := aofEngine.Load(freshDB); err != nil {
		t.Fatalf("Load after rewrite failed: %v", err)
	}

	for i := 0; i < 500; i++ {
		key := fmt.Sprintf("k:%d", i)
		val, ok := freshDB.Get(key)
		if !ok || val.String() != fmt.Sprintf("v:%d", i) {
			t.Fatalf("key %s missing or mismatch after rewrite load", key)
		}
	}

	val, ok := freshDB.Get("exp_key")
	if !ok || val.String() != "exp_val" {
		t.Fatalf("exp_key missing after rewrite load")
	}

	ttl, code := freshDB.TTL("exp_key")
	if code != 0 || ttl <= 0 {
		t.Fatalf("expected valid TTL for exp_key, got code %d, ttl %v", code, ttl)
	}
}

func TestDoubleBuffer_ConcurrentAndOverflow(t *testing.T) {
	tempDir := t.TempDir()
	filePath := filepath.Join(tempDir, "double_buf.bin")

	file, err := os.OpenFile(filePath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		t.Fatalf("failed to open file: %v", err)
	}
	defer file.Close()

	// Small buffer of 512 bytes to frequently force buffer overflow swaps
	dbuf := NewDoubleBuffer(file, 512)
	defer dbuf.Close()

	const numGoroutines = 30
	const numWritesPerGoroutine = 50
	msg := []byte("*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\nb\r\n")

	var wg sync.WaitGroup
	wg.Add(numGoroutines)

	for i := 0; i < numGoroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < numWritesPerGoroutine; j++ {
				_, err := dbuf.Write(msg)
				if err != nil {
					t.Errorf("write error: %v", err)
				}
			}
		}()
	}

	wg.Wait()
	_ = dbuf.Flush()

	info, err := file.Stat()
	if err != nil {
		t.Fatalf("file stat error: %v", err)
	}

	expectedBytes := int64(numGoroutines * numWritesPerGoroutine * len(msg))
	if info.Size() != expectedBytes {
		t.Fatalf("expected file size %d bytes, got %d bytes", expectedBytes, info.Size())
	}
}

func TestAOF_CorruptedOrTruncatedLoad(t *testing.T) {
	tempDir := t.TempDir()
	aofPath := filepath.Join(tempDir, "corrupted.aof")

	// Write valid command followed by half-written/truncated command
	content := []byte("*3\r\n$3\r\nSET\r\n$5\r\nvalid\r\n$3\r\n123\r\n*3\r\n$3\r\nSET\r\n$7\r\ntruncat")
	if err := os.WriteFile(aofPath, content, 0644); err != nil {
		t.Fatalf("failed to write corrupted file: %v", err)
	}

	aofEngine, err := OpenAOF(aofPath, FsyncNo)
	if err != nil {
		t.Fatalf("failed to open aof: %v", err)
	}
	defer aofEngine.Close()

	targetDB := db.NewShardedDB()
	// Load should safely handle unexpected EOF without crashing
	_ = aofEngine.Load(targetDB)

	val, ok := targetDB.Get("valid")
	if !ok || val.String() != "123" {
		t.Fatalf("expected valid key to be loaded before truncation, got %v", val)
	}
}

func incrViaCommand(ctx *commands.Context) bool {
	reply := commands.DefaultTable.Execute(ctx, [][]byte{[]byte("INCR"), []byte("counter")})
	return len(reply) > 0 && reply[0] != '-'
}

func TestRewriteExactlyOnceDuringConcurrentIncr(t *testing.T) {
	tempDir := t.TempDir()
	aofPath := filepath.Join(tempDir, "rewrite_concurrent.aof")

	aofEngine, err := OpenAOF(aofPath, FsyncNo)
	if err != nil {
		t.Fatalf("OpenAOF failed: %v", err)
	}

	memDB := db.NewShardedDB()
	const seed int64 = 100
	_ = memDB.Set("counter", object.CreateStringObject(strconv.FormatInt(seed, 10)))
	if err := aofEngine.Feed([][]byte{[]byte("SET"), []byte("counter"), []byte(strconv.FormatInt(seed, 10))}); err != nil {
		t.Fatalf("Feed seed failed: %v", err)
	}

	const numWriters = 8
	const incrsPerWriter = 250
	var successful atomic.Int64
	var wg sync.WaitGroup
	wg.Add(numWriters)
	for i := 0; i < numWriters; i++ {
		go func() {
			defer wg.Done()
			ctx := &commands.Context{DB: memDB, AOF: aofEngine}
			for j := 0; j < incrsPerWriter; j++ {
				if incrViaCommand(ctx) {
					successful.Add(1)
				}
			}
		}()
	}

	var rewriteWg sync.WaitGroup
	rewriteWg.Add(1)
	go func() {
		defer rewriteWg.Done()
		_ = aofEngine.Rewrite(memDB)
	}()

	for i := 0; i < 3; i++ {
		_ = aofEngine.Rewrite(memDB)
	}
	rewriteWg.Wait()
	wg.Wait()

	if err := aofEngine.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	freshDB := db.NewShardedDB()
	aofReader, err := OpenAOF(aofPath, FsyncNo)
	if err != nil {
		t.Fatalf("OpenAOF for load failed: %v", err)
	}
	defer aofReader.Close()

	if err := aofReader.Load(freshDB); err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	val, ok := freshDB.Get("counter")
	if !ok {
		t.Fatalf("counter missing after replay")
	}
	got, err := strconv.ParseInt(val.String(), 10, 64)
	if err != nil {
		t.Fatalf("counter value %q is not an integer: %v", val.String(), err)
	}
	want := seed + successful.Load()
	if got != want {
		t.Fatalf("counter after replay = %d, want %d (seed %d + successful %d)", got, want, seed, successful.Load())
	}
}

func TestFailedRewritePreservesPreviousLog(t *testing.T) {
	tempDir := t.TempDir()
	aofPath := filepath.Join(tempDir, "failed_rewrite.aof")

	aofEngine, err := OpenAOF(aofPath, FsyncNo)
	if err != nil {
		t.Fatalf("OpenAOF failed: %v", err)
	}

	memDB := db.NewShardedDB()
	const seed int64 = 50
	_ = memDB.Set("counter", object.CreateStringObject(strconv.FormatInt(seed, 10)))
	if err := aofEngine.Feed([][]byte{[]byte("SET"), []byte("counter"), []byte(strconv.FormatInt(seed, 10))}); err != nil {
		t.Fatalf("Feed seed failed: %v", err)
	}

	ctx := &commands.Context{DB: memDB, AOF: aofEngine}
	var successful int64
	for i := 0; i < 20; i++ {
		if !incrViaCommand(ctx) {
			t.Fatalf("INCR before failed rewrite failed at iteration %d", i)
		}
		successful++
	}

	if err := os.Mkdir(aofPath+".temp", 0755); err != nil {
		t.Fatalf("failed to create temp dir to force rewrite failure: %v", err)
	}
	defer os.RemoveAll(aofPath + ".temp")

	if err := aofEngine.Rewrite(memDB); err == nil {
		t.Fatalf("expected Rewrite to fail when temp path is a directory")
	}

	for i := 0; i < 30; i++ {
		if !incrViaCommand(ctx) {
			t.Fatalf("INCR after failed rewrite failed at iteration %d", i)
		}
		successful++
	}

	if err := aofEngine.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	freshDB := db.NewShardedDB()
	aofReader, err := OpenAOF(aofPath, FsyncNo)
	if err != nil {
		t.Fatalf("OpenAOF for load failed: %v", err)
	}
	defer aofReader.Close()

	if err := aofReader.Load(freshDB); err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	val, ok := freshDB.Get("counter")
	if !ok {
		t.Fatalf("counter missing after replay")
	}
	got, err := strconv.ParseInt(val.String(), 10, 64)
	if err != nil {
		t.Fatalf("counter value %q is not an integer: %v", val.String(), err)
	}
	want := seed + successful
	if got != want {
		t.Fatalf("counter after replay = %d, want %d (seed %d + successful %d)", got, want, seed, successful)
	}
}

func TestConcurrentCloseFlushSyncAndFeed(t *testing.T) {
	tempDir := t.TempDir()
	aofPath := filepath.Join(tempDir, "concurrent_close.aof")

	aofEngine, err := OpenAOF(aofPath, FsyncEverySec)
	if err != nil {
		t.Fatalf("OpenAOF failed: %v", err)
	}

	const seed int64 = 10
	if err := aofEngine.Feed([][]byte{[]byte("SET"), []byte("counter"), []byte(strconv.FormatInt(seed, 10))}); err != nil {
		t.Fatalf("Feed seed failed: %v", err)
	}

	var successful atomic.Int64
	var wg sync.WaitGroup

	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = aofEngine.Close()
		}()
	}

	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				aofEngine.Flush()
			}
		}()
	}

	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				aofEngine.Sync()
			}
		}()
	}

	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if err := aofEngine.Feed([][]byte{[]byte("INCR"), []byte("counter")}); err == nil {
					successful.Add(1)
				}
			}
		}()
	}

	wg.Wait()

	for i := 0; i < 3; i++ {
		if err := aofEngine.Close(); err != nil {
			t.Fatalf("repeated Close should return nil, got %v", err)
		}
	}

	if err := aofEngine.Feed([][]byte{[]byte("INCR"), []byte("counter")}); err == nil {
		t.Fatalf("expected Feed after Close to fail")
	}

	freshDB := db.NewShardedDB()
	aofReader, err := OpenAOF(aofPath, FsyncNo)
	if err != nil {
		t.Fatalf("OpenAOF for load failed: %v", err)
	}
	defer aofReader.Close()

	if err := aofReader.Load(freshDB); err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	val, ok := freshDB.Get("counter")
	if !ok {
		t.Fatalf("counter missing after replay")
	}
	got, err := strconv.ParseInt(val.String(), 10, 64)
	if err != nil {
		t.Fatalf("counter value %q is not an integer: %v", val.String(), err)
	}
	want := seed + successful.Load()
	if got != want {
		t.Fatalf("counter after replay = %d, want %d (seed %d + successful %d)", got, want, seed, successful.Load())
	}
}
