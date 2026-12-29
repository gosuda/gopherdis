package rdb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc64"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/gosuda/gopherdis/datastruct/listpack"
	"github.com/gosuda/gopherdis/datastruct/quicklist"
	"github.com/gosuda/gopherdis/datastruct/set"
	"github.com/gosuda/gopherdis/datastruct/skiplist"
	"github.com/gosuda/gopherdis/db"
	"github.com/gosuda/gopherdis/object"
)

func TestRDB_RoundtripAllDataTypes(t *testing.T) {
	tempDir := t.TempDir()
	rdbPath := filepath.Join(tempDir, "dump.rdb")

	originDB := db.NewShardedDB()

	// 1. String
	_ = originDB.Set("str_key", object.CreateStringObject("hello world"))

	// 1b. Large Compressible String (triggers LZF compression in RDB)
	largeString := "Redis RDB LZF compression verification string with repetition: Redis RDB LZF compression verification string!"
	_ = originDB.Set("lzf_str_key", object.CreateStringObject(largeString))

	// 2. String with TTL
	_ = originDB.SetWithExpire("str_exp", object.CreateStringObject("exp_val"), 10*time.Second)

	// 3. List
	ql := quicklist.NewQuicklist()
	ql.RPush([]byte("item1"))
	ql.RPush([]byte("item2"))
	ql.RPush([]byte("item3"))
	_ = originDB.Set("list_key", object.CreateObject(object.OBJ_LIST, ql))

	// 4. Set (stored the way the SADD command handler stores it)
	sset := set.New()
	sset.Add("alpha", "beta", "gamma")
	_ = originDB.Set("set_key", object.CreateObject(object.OBJ_SET, sset))

	// 5. Hash
	hmap := map[string][]byte{
		"field1": []byte("val1"),
		"field2": []byte("val2"),
	}
	_ = originDB.Set("hash_key", object.CreateObject(object.OBJ_HASH, hmap))

	// 6. ZSet
	zs := skiplist.NewZSet()
	zs.Add("alice", 10.5)
	zs.Add("bob", 20.0)
	_ = originDB.Set("zset_key", object.CreateObject(object.OBJ_ZSET, zs))

	// Save to RDB
	mgr := NewManager(rdbPath)
	if err := mgr.Save(originDB); err != nil {
		t.Fatalf("Save failed: %v", err)
	}

	// Load into fresh DB
	restoredDB := db.NewShardedDB()
	if err := mgr.Load(restoredDB); err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	// Verify String
	val, ok := restoredDB.Get("str_key")
	if !ok || val.String() != "hello world" {
		t.Fatalf("string mismatch: %v", val)
	}

	// Verify LZF Compressed String
	val, ok = restoredDB.Get("lzf_str_key")
	if !ok || val.String() != largeString {
		t.Fatalf("lzf string mismatch: got %v", val)
	}

	// Verify String TTL
	val, ok = restoredDB.Get("str_exp")
	if !ok || val.String() != "exp_val" {
		t.Fatalf("str_exp missing")
	}
	ttl, code := restoredDB.TTL("str_exp")
	if code != 0 || ttl <= 0 {
		t.Fatalf("expected positive ttl for str_exp, got code %d, ttl %v", code, ttl)
	}

	// Verify List
	val, ok = restoredDB.Get("list_key")
	if !ok || val.Type != object.OBJ_LIST {
		t.Fatalf("list missing or wrong type")
	}
	// A three element list is small, so it comes back in the compact encoding
	// rather than as a quicklist: a value has to report the same OBJECT
	// ENCODING it would have had if it had been built by RPUSH.
	restoredLP, ok := val.Ptr.(*listpack.Listpack)
	if !ok {
		t.Fatalf("expected a listpack-encoded list, got %T", val.Ptr)
	}
	if restoredLP.Len() != 3 {
		t.Fatalf("expected list len 3, got %d", restoredLP.Len())
	}
	if val.Encoding != object.OBJ_ENCODING_LISTPACK {
		t.Errorf("list encoding = %v, want listpack", val.EncodingName())
	}

	// Verify Set
	val, ok = restoredDB.Get("set_key")
	if !ok || val.Type != object.OBJ_SET {
		t.Fatalf("set missing or wrong type")
	}
	// Three short non-integer members land in the listpack encoding.
	restoredSet, ok := val.Ptr.(*listpack.Listpack)
	if !ok {
		t.Fatalf("expected the set to decode as a listpack, got %T", val.Ptr)
	}
	if restoredSet.Len() != 3 {
		t.Fatalf("expected set len 3, got %d", restoredSet.Len())
	}
	members := map[string]bool{}
	for _, m := range restoredSet.All() {
		members[string(m)] = true
	}
	if !members["alpha"] || !members["gamma"] {
		t.Fatalf("restored set lost members: %v", members)
	}

	// Verify Hash
	val, ok = restoredDB.Get("hash_key")
	if !ok || val.Type != object.OBJ_HASH {
		t.Fatalf("hash missing or wrong type")
	}
	restoredHash, ok := val.Ptr.(*listpack.Listpack)
	if !ok {
		t.Fatalf("expected the hash to decode as a listpack, got %T", val.Ptr)
	}
	fields := restoredHash.All()
	found := false
	for i := 0; i+1 < len(fields); i += 2 {
		if string(fields[i]) == "field1" && string(fields[i+1]) == "val1" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected hash field1=val1")
	}

	// Verify ZSet
	val, ok = restoredDB.Get("zset_key")
	if !ok || val.Type != object.OBJ_ZSET {
		t.Fatalf("zset missing or wrong type")
	}
	restoredZS, isLP := val.Ptr.(*listpack.Listpack)
	if !isLP {
		t.Fatalf("expected the sorted set to decode as a listpack, got %T", val.Ptr)
	}
	zmembers := restoredZS.All()
	var score float64
	ok = false
	for i := 0; i+1 < len(zmembers); i += 2 {
		if string(zmembers[i]) == "bob" {
			f, err := strconv.ParseFloat(string(zmembers[i+1]), 64)
			if err != nil {
				t.Fatalf("bob's score did not round trip as a number: %q", zmembers[i+1])
			}
			score, ok = f, true
		}
	}
	if !ok || score != 20.0 {
		t.Fatalf("expected bob score 20.0, got %v", score)
	}
}

func TestRDB_BGSave(t *testing.T) {
	tempDir := t.TempDir()
	rdbPath := filepath.Join(tempDir, "bgsave.rdb")

	originDB := db.NewShardedDB()
	for i := 0; i < 500; i++ {
		_ = originDB.Set(fmt.Sprintf("k:%d", i), object.CreateStringObject(fmt.Sprintf("v:%d", i)))
	}

	mgr := NewManager(rdbPath)
	doneCh := make(chan error, 1)

	err := mgr.BGSave(originDB, func(err error) {
		doneCh <- err
	})
	if err != nil {
		t.Fatalf("BGSave failed: %v", err)
	}

	select {
	case err := <-doneCh:
		if err != nil {
			t.Fatalf("BGSave completion returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("BGSave timed out")
	}

	// Verify file is readable
	freshDB := db.NewShardedDB()
	if err := mgr.Load(freshDB); err != nil {
		t.Fatalf("Load after BGSave failed: %v", err)
	}

	for i := 0; i < 500; i++ {
		k := fmt.Sprintf("k:%d", i)
		v, ok := freshDB.Get(k)
		if !ok || v.String() != fmt.Sprintf("v:%d", i) {
			t.Fatalf("mismatch on key %s", k)
		}
	}
}

func TestRedisChecksumAcrossChunks(t *testing.T) {
	p := []byte("123456789")
	const want = 0xe9c6d914c4b8d9ca
	for split := range len(p) + 1 {
		got := CRC64(CRC64(0, p[:split]), p[split:])
		if got != want {
			t.Errorf("split %d: CRC64 = %016x, want Redis check value %016x", split, got, uint64(want))
		}
	}
}

func TestSnapshotChecksumCompatibility(t *testing.T) {
	body := []byte("REDIS0009\x00\x01k\x01v\xff")
	legacy := ^crc64.Update(^uint64(0), crc64.MakeTable(0xad93d23594c935a9), body)
	for _, sum := range []uint64{legacy, CRC64(0, body), 0} {
		raw := binary.LittleEndian.AppendUint64(body, sum)
		target := db.NewShardedDB()
		if err := NewDecoder(bytes.NewReader(raw)).Load(target); err != nil {
			t.Fatalf("load checksum %x: %v", sum, err)
		}
		if obj, ok := target.Get("k"); !ok || obj.String() != "v" {
			t.Fatalf("lost stored value with checksum %x", sum)
		}
	}
	raw := binary.LittleEndian.AppendUint64(body, legacy^1)
	if err := NewDecoder(bytes.NewReader(raw)).Load(db.NewShardedDB()); !errors.Is(err, ErrChecksumMismatch) {
		t.Errorf("wrong checksum: %v", err)
	}
	for n := len(body) - 1; n < len(raw); n++ {
		if err := NewDecoder(bytes.NewReader(raw[:n])).Load(db.NewShardedDB()); err == nil {
			t.Errorf("accepted snapshot missing %d bytes", len(raw)-n)
		}
	}
}
