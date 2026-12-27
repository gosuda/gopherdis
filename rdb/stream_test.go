package rdb

import (
	"bytes"
	"encoding/binary"
	"path/filepath"
	"testing"
	"time"

	"github.com/gosuda/gopherdis/datastruct/stream"
	"github.com/gosuda/gopherdis/db"
	"github.com/gosuda/gopherdis/object"
)

func mustAddRaw(t *testing.T, st *stream.Stream, id stream.StreamID, pairs ...[]byte) {
	t.Helper()
	if _, err := st.AddRaw(id, pairs, 0, false); err != nil {
		t.Fatalf("AddRaw(%s) failed: %v", id, err)
	}
}

func assertStreamEntries(t *testing.T, st *stream.Stream, want []stream.StreamEntry) {
	t.Helper()
	got := st.Range(stream.ZeroID, stream.MaxID, 0, false)
	if len(got) != len(want) {
		t.Fatalf("stream entry count = %d, want %d (got %v)", len(got), len(want), got)
	}
	for i := range want {
		if got[i].ID != want[i].ID {
			t.Fatalf("entry %d ID = %s, want %s", i, got[i].ID, want[i].ID)
		}
		if len(got[i].Fields) != len(want[i].Fields) {
			t.Fatalf("entry %d fields = %v, want %v", i, got[i].Fields, want[i].Fields)
		}
		for j := range want[i].Fields {
			if got[i].Fields[j] != want[i].Fields[j] {
				t.Fatalf("entry %d field %d = %q, want %q", i, j, got[i].Fields[j], want[i].Fields[j])
			}
			if !bytes.Equal(got[i].Values[j], want[i].Values[j]) {
				t.Fatalf("entry %d value %d = %q, want %q", i, j, got[i].Values[j], want[i].Values[j])
			}
		}
	}
}

func TestStreamRDBRoundTripPreservesEntriesTTLAndAppendContinuity(t *testing.T) {
	id1 := stream.StreamID{Ms: 1700000000000, Seq: 0}
	id2 := stream.StreamID{Ms: 1700000000000, Seq: 1}
	id3 := stream.StreamID{Ms: 1700000000001, Seq: 0}
	drainedID := stream.StreamID{Ms: 1700000000002, Seq: 0}

	st := stream.NewStream()
	mustAddRaw(t, st, id1, []byte("f1"), []byte("v1"), []byte("f2"), []byte(""))
	mustAddRaw(t, st, id2, []byte("f2"), []byte("second"), []byte("f1"), []byte("reordered"))
	mustAddRaw(t, st, id3, []byte("only"), []byte("x"))

	drained := stream.NewStream()
	mustAddRaw(t, drained, drainedID, []byte("gone"), []byte("entry"))
	if n := drained.Delete([]stream.StreamID{drainedID}); n != 1 {
		t.Fatalf("drained Delete removed %d entries, want 1", n)
	}

	originDB := db.NewShardedDB()
	_ = originDB.SetWithExpire("stream_key", object.CreateObject(object.OBJ_STREAM, st), 10*time.Second)
	_ = originDB.Set("empty_stream", object.CreateObject(object.OBJ_STREAM, stream.NewStream()))
	_ = originDB.Set("drained_stream", object.CreateObject(object.OBJ_STREAM, drained))
	_ = originDB.Set("string_key", object.CreateStringObject("hello"))
	_ = originDB.Set("list_key", object.NewListFrom([][]byte{[]byte("item1"), []byte("item2")}))

	mgr := NewManager(filepath.Join(t.TempDir(), "dump.rdb"))
	if err := mgr.Save(originDB); err != nil {
		t.Fatalf("Save failed: %v", err)
	}
	restoredDB := db.NewShardedDB()
	if err := mgr.Load(restoredDB); err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	val, ok := restoredDB.Get("stream_key")
	if !ok || val.Type != object.OBJ_STREAM {
		t.Fatalf("stream_key missing or wrong type: %v", val)
	}
	restored, isStream := val.Ptr.(*stream.Stream)
	if !isStream {
		t.Fatalf("stream_key payload = %T, want *stream.Stream", val.Ptr)
	}
	assertStreamEntries(t, restored, []stream.StreamEntry{
		{ID: id1, Fields: []string{"f1", "f2"}, Values: [][]byte{[]byte("v1"), {}}},
		{ID: id2, Fields: []string{"f2", "f1"}, Values: [][]byte{[]byte("second"), []byte("reordered")}},
		{ID: id3, Fields: []string{"only"}, Values: [][]byte{[]byte("x")}},
	})
	if restored.Len() != 3 {
		t.Fatalf("restored Len = %d, want 3", restored.Len())
	}
	if restored.LastID() != id3 {
		t.Fatalf("restored LastID = %s, want %s", restored.LastID(), id3)
	}
	ttl, code := restoredDB.TTL("stream_key")
	if code != 0 || ttl <= 0 {
		t.Fatalf("stream_key TTL = (%v, %d), want positive TTL with code 0", ttl, code)
	}
	if _, err := restored.AddRaw(id3, [][]byte{[]byte("f"), []byte("v")}, 0, false); err == nil {
		t.Fatalf("AddRaw with last ID succeeded after restore, want monotonic rejection")
	}
	nextID := stream.StreamID{Ms: id3.Ms, Seq: id3.Seq + 1}
	mustAddRaw(t, restored, nextID, []byte("after"), []byte("load"))
	if restored.Len() != 4 || restored.LastID() != nextID {
		t.Fatalf("append after restore: Len=%d LastID=%s, want 4/%s", restored.Len(), restored.LastID(), nextID)
	}

	val, ok = restoredDB.Get("empty_stream")
	if !ok || val.Type != object.OBJ_STREAM {
		t.Fatalf("empty_stream missing or wrong type: %v", val)
	}
	if es, isStream := val.Ptr.(*stream.Stream); !isStream || es.Len() != 0 {
		t.Fatalf("empty_stream payload = %T len check failed", val.Ptr)
	}

	val, ok = restoredDB.Get("drained_stream")
	if !ok || val.Type != object.OBJ_STREAM {
		t.Fatalf("drained_stream missing or wrong type: %v", val)
	}
	drainedRestored, isStream := val.Ptr.(*stream.Stream)
	if !isStream {
		t.Fatalf("drained_stream payload = %T, want *stream.Stream", val.Ptr)
	}
	if drainedRestored.Len() != 0 || drainedRestored.LastID() != drainedID {
		t.Fatalf("drained_stream Len=%d LastID=%s, want 0/%s", drainedRestored.Len(), drainedRestored.LastID(), drainedID)
	}
	if got := drainedRestored.Range(stream.ZeroID, stream.MaxID, 0, false); len(got) != 0 {
		t.Fatalf("drained_stream Range = %v, want empty", got)
	}
	if _, err := drainedRestored.AddRaw(drainedID, [][]byte{[]byte("f"), []byte("v")}, 0, false); err == nil {
		t.Fatalf("AddRaw(drainedID) succeeded after restore, want monotonic rejection")
	}
	if _, err := drainedRestored.AddRaw(id1, [][]byte{[]byte("f"), []byte("v")}, 0, false); err == nil {
		t.Fatalf("AddRaw(id1) succeeded after restore, want monotonic rejection")
	}
	greaterID := stream.StreamID{Ms: drainedID.Ms + 1, Seq: drainedID.Seq}
	mustAddRaw(t, drainedRestored, greaterID, []byte("f"), []byte("v"))
	if drainedRestored.Len() != 1 || drainedRestored.LastID() != greaterID {
		t.Fatalf("drained append after restore: Len=%d LastID=%s, want 1/%s", drainedRestored.Len(), drainedRestored.LastID(), greaterID)
	}

	val, ok = restoredDB.Get("string_key")
	if !ok || val.String() != "hello" {
		t.Fatalf("string_key mismatch: %v", val)
	}
	val, ok = restoredDB.Get("list_key")
	if !ok || val.Type != object.OBJ_LIST {
		t.Fatalf("list_key missing or wrong type: %v", val)
	}
}

func TestStreamRDBUsesStandardListpackTypeAndLayout(t *testing.T) {
	id := stream.StreamID{Ms: 1700000000000, Seq: 0}
	st := stream.NewStream()
	mustAddRaw(t, st, id, []byte("f"), []byte("v"))

	var buf bytes.Buffer
	enc := NewEncoder(&buf)
	if err := enc.WriteHeader(); err != nil {
		t.Fatalf("WriteHeader failed: %v", err)
	}
	entry := db.DBEntry{Key: "s", Val: object.CreateObject(object.OBJ_STREAM, st)}
	if err := enc.WriteEntry(entry); err != nil {
		t.Fatalf("WriteEntry failed: %v", err)
	}
	if err := enc.WriteFooter(); err != nil {
		t.Fatalf("WriteFooter failed: %v", err)
	}

	dec := NewDecoder(bytes.NewReader(buf.Bytes()))
	ver, err := dec.ReadHeader()
	if err != nil {
		t.Fatalf("ReadHeader failed: %v", err)
	}
	if ver != RDBVersion {
		t.Fatalf("RDB version = %d, want %d", ver, RDBVersion)
	}
	valType, err := dec.readByte()
	if err != nil {
		t.Fatalf("readByte failed: %v", err)
	}
	if valType != TypeStreamListpacks {
		t.Fatalf("value type = %d, want TypeStreamListpacks (%d)", valType, TypeStreamListpacks)
	}
	key, err := dec.ReadString()
	if err != nil {
		t.Fatalf("ReadString(key) failed: %v", err)
	}
	if string(key) != "s" {
		t.Fatalf("key = %q, want %q", key, "s")
	}
	nodeCount, isEncoded, _, err := dec.ReadLen()
	if err != nil || isEncoded || nodeCount != 1 {
		t.Fatalf("node count = (%d, encoded=%v, %v), want (1, false, nil)", nodeCount, isEncoded, err)
	}
	nodeKey, err := dec.ReadString()
	if err != nil {
		t.Fatalf("ReadString(node key) failed: %v", err)
	}
	if len(nodeKey) != 16 {
		t.Fatalf("node key length = %d, want 16", len(nodeKey))
	}
	if ms, seq := binary.BigEndian.Uint64(nodeKey[:8]), binary.BigEndian.Uint64(nodeKey[8:]); ms != id.Ms || seq != id.Seq {
		t.Fatalf("node key ID = (%d, %d), want (%d, %d)", ms, seq, id.Ms, id.Seq)
	}
	blob, err := dec.ReadString()
	if err != nil {
		t.Fatalf("ReadString(listpack) failed: %v", err)
	}
	wantBlob := []byte{
		29, 0, 0, 0,
		10, 0,
		0x01, 0x01,
		0x00, 0x01,
		0x01, 0x01,
		0x81, 'f', 0x02,
		0x00, 0x01,
		0x02, 0x01,
		0x00, 0x01,
		0x00, 0x01,
		0x81, 'v', 0x02,
		0x04, 0x01,
		0xFF,
	}
	if !bytes.Equal(blob, wantBlob) {
		t.Fatalf("listpack blob = %v, want %v", blob, wantBlob)
	}
	visibleLen, _, _, err := dec.ReadLen()
	if err != nil {
		t.Fatalf("ReadLen(visible len) failed: %v", err)
	}
	if visibleLen != 1 {
		t.Fatalf("visible len = %d, want 1", visibleLen)
	}
	lastMs, _, _, err := dec.ReadLen()
	if err != nil {
		t.Fatalf("ReadLen(last ms) failed: %v", err)
	}
	lastSeq, _, _, err := dec.ReadLen()
	if err != nil {
		t.Fatalf("ReadLen(last seq) failed: %v", err)
	}
	if lastMs != id.Ms || lastSeq != id.Seq {
		t.Fatalf("last ID = (%d, %d), want (%d, %d)", lastMs, lastSeq, id.Ms, id.Seq)
	}
	groupCount, _, _, err := dec.ReadLen()
	if err != nil {
		t.Fatalf("ReadLen(group count) failed: %v", err)
	}
	if groupCount != 0 {
		t.Fatalf("group count = %d, want 0", groupCount)
	}
}

func TestStreamRDBRoundTripPreservesGroupCursorAndConsumers(t *testing.T) {
	id1 := stream.StreamID{Ms: 1700000000000, Seq: 0}
	id2 := stream.StreamID{Ms: 1700000000000, Seq: 1}
	id3 := stream.StreamID{Ms: 1700000000000, Seq: 2}
	id4 := stream.StreamID{Ms: 1700000000000, Seq: 3}

	st := stream.NewStream()
	mustAddRaw(t, st, id1, []byte("f"), []byte("one"))
	mustAddRaw(t, st, id2, []byte("f"), []byte("two"))
	mustAddRaw(t, st, id3, []byte("f"), []byte("three"))
	if err := st.CreateGroup("g1", stream.ZeroID); err != nil {
		t.Fatalf("CreateGroup failed: %v", err)
	}
	delivered, err := st.ReadGroup("g1", "c1", stream.ZeroID, true, 2, false)
	if err != nil || len(delivered) != 2 || delivered[0].ID != id1 || delivered[1].ID != id2 {
		t.Fatalf("ReadGroup c1 setup delivered = (%v, %v), want first two entries", delivered, err)
	}
	delivered, err = st.ReadGroup("g1", "c2", stream.ZeroID, true, 1, false)
	if err != nil || len(delivered) != 1 || delivered[0].ID != id3 {
		t.Fatalf("ReadGroup c2 setup delivered = (%v, %v), want third entry", delivered, err)
	}
	claimed := st.Claim("g1", "c2", 0, []stream.StreamID{id1})
	if len(claimed) != 1 || claimed[0].ID != id1 {
		t.Fatalf("Claim(id1 -> c2) = (%v), want entry %s", claimed, id1)
	}

	roundTrip := func(t *testing.T, srcDB *db.ShardedDB) *stream.Stream {
		t.Helper()
		mgr := NewManager(filepath.Join(t.TempDir(), "dump.rdb"))
		if err := mgr.Save(srcDB); err != nil {
			t.Fatalf("Save failed: %v", err)
		}
		restoredDB := db.NewShardedDB()
		if err := mgr.Load(restoredDB); err != nil {
			t.Fatalf("Load failed: %v", err)
		}
		val, ok := restoredDB.Get("stream_key")
		if !ok || val.Type != object.OBJ_STREAM {
			t.Fatalf("stream_key missing or wrong type: %v", val)
		}
		restoredStream, isStream := val.Ptr.(*stream.Stream)
		if !isStream {
			t.Fatalf("stream_key payload = %T, want *stream.Stream", val.Ptr)
		}
		return restoredStream
	}

	originDB := db.NewShardedDB()
	_ = originDB.Set("stream_key", object.CreateObject(object.OBJ_STREAM, st))

	var restored *stream.Stream
	assertPending := func(want []stream.PendingReportEntry) {
		t.Helper()
		got := restored.Pending("g1", stream.ZeroID, stream.MaxID, 100, "")
		if len(got) != len(want) {
			t.Fatalf("Pending = %+v, want %+v", got, want)
		}
		for i := range want {
			if got[i].ID != want[i].ID || got[i].ConsumerName != want[i].ConsumerName || got[i].DeliveryCount != want[i].DeliveryCount {
				t.Fatalf("Pending[%d] = %+v, want %+v (all got %+v)", i, got[i], want[i], got)
			}
		}
	}

	restored = roundTrip(t, originDB)

	groups := restored.Groups()
	if len(groups) != 1 || groups[0].Name != "g1" || groups[0].LastDeliveredID != id3 {
		t.Fatalf("restored groups = %+v, want g1 with cursor %s", groups, id3)
	}
	consumers, found := restored.Consumers("g1")
	if !found || len(consumers) != 2 {
		t.Fatalf("restored consumers = (%v, %v), want c1 and c2", consumers, found)
	}
	consumerNames := make(map[string]bool, len(consumers))
	for _, c := range consumers {
		consumerNames[c.Name] = true
	}
	if !consumerNames["c1"] || !consumerNames["c2"] {
		t.Fatalf("restored consumers = %v, want c1 and c2", consumers)
	}
	assertPending([]stream.PendingReportEntry{
		{ID: id1, ConsumerName: "c2", DeliveryCount: 2},
		{ID: id2, ConsumerName: "c1", DeliveryCount: 1},
		{ID: id3, ConsumerName: "c2", DeliveryCount: 1},
	})

	if n := restored.Ack("g1", []stream.StreamID{id2}); n != 1 {
		t.Fatalf("Ack(id2) = %d, want 1", n)
	}

	claimed = restored.Claim("g1", "c3", 0, []stream.StreamID{id1})
	if len(claimed) != 1 || claimed[0].ID != id1 {
		t.Fatalf("Claim(id1 -> c3) = (%v), want entry %s", claimed, id1)
	}

	mustAddRaw(t, restored, id4, []byte("f"), []byte("four"))

	delivered, err = restored.ReadGroup("g1", "c9", stream.ZeroID, true, 1, false)
	if err != nil || len(delivered) != 1 || delivered[0].ID != id4 {
		t.Fatalf("ReadGroup(c9) after restore = (%v, %v), want only %s", delivered, err, id4)
	}

	restoredDB := db.NewShardedDB()
	_ = restoredDB.Set("stream_key", object.CreateObject(object.OBJ_STREAM, restored))
	restored = roundTrip(t, restoredDB)

	assertPending([]stream.PendingReportEntry{
		{ID: id1, ConsumerName: "c3", DeliveryCount: 3},
		{ID: id3, ConsumerName: "c2", DeliveryCount: 1},
		{ID: id4, ConsumerName: "c9", DeliveryCount: 1},
	})

	if n := restored.Ack("g1", []stream.StreamID{id1}); n != 1 {
		t.Fatalf("Ack(id1) = %d, want 1", n)
	}
}

func TestStreamRDBEncodeFailsOnUnfaithfulPayload(t *testing.T) {
	originDB := db.NewShardedDB()
	_ = originDB.Set("bad_stream", object.CreateObject(object.OBJ_STREAM, "not-a-stream"))

	mgr := NewManager(filepath.Join(t.TempDir(), "dump.rdb"))
	if err := mgr.Save(originDB); err == nil {
		t.Fatalf("Save succeeded for non-stream payload, want error instead of silently dropping the key")
	}
}

func TestStreamRDBDecodeRejectsShortNodeKey(t *testing.T) {
	var buf bytes.Buffer
	enc := NewEncoder(&buf)
	if err := enc.WriteHeader(); err != nil {
		t.Fatalf("WriteHeader failed: %v", err)
	}
	if err := enc.writeByte(TypeStreamListpacks); err != nil {
		t.Fatalf("writeByte failed: %v", err)
	}
	if err := enc.WriteString([]byte("s")); err != nil {
		t.Fatalf("WriteString(key) failed: %v", err)
	}
	if err := enc.WriteLen(1); err != nil {
		t.Fatalf("WriteLen failed: %v", err)
	}
	if err := enc.WriteString([]byte{1, 2, 3}); err != nil {
		t.Fatalf("WriteString(node key) failed: %v", err)
	}
	if err := enc.WriteString([]byte{0xFF}); err != nil {
		t.Fatalf("WriteString(blob) failed: %v", err)
	}
	if err := enc.WriteLen(0); err != nil {
		t.Fatalf("WriteLen(visible length) failed: %v", err)
	}
	if err := enc.WriteLen(0); err != nil {
		t.Fatalf("WriteLen(last ms) failed: %v", err)
	}
	if err := enc.WriteLen(0); err != nil {
		t.Fatalf("WriteLen(last seq) failed: %v", err)
	}
	if err := enc.WriteLen(0); err != nil {
		t.Fatalf("WriteLen(group count) failed: %v", err)
	}
	if err := enc.WriteFooter(); err != nil {
		t.Fatalf("WriteFooter failed: %v", err)
	}

	dec := NewDecoder(bytes.NewReader(buf.Bytes()))
	if err := dec.Load(db.NewShardedDB()); err == nil {
		t.Fatalf("Load succeeded with 3-byte stream node key, want corruption error")
	}
}

func TestStreamRDBLayoutRawGroupPEL(t *testing.T) {
	id1 := stream.StreamID{Ms: 1700000000000, Seq: 0}

	// wantNodeKey is encodeStreamNodeKey(id1) normalized to []byte.
	wantNodeKey := func() []byte {
		switch v := interface{}(encodeStreamNodeKey(id1)).(type) {
		case []byte:
			return v
		case [16]byte:
			return v[:]
		case string:
			return []byte(v)
		default:
			t.Fatalf("encodeStreamNodeKey(id1) = %T, want raw 16-byte key", v)
			return nil
		}
	}()
	if len(wantNodeKey) != 16 {
		t.Fatalf("encodeStreamNodeKey(id1) length = %d, want 16", len(wantNodeKey))
	}

	// Restore the snapshot {entry id1 f/v, Length 1, LastID id1,
	// group g1 LastDelivered id1,
	// Pending [{id1, c1, 1700000000123, 2}],
	// Consumers [{c1, 1700000000456, [id1]}]} by manually encoding
	// it as an RDB stream value and loading it back. The normal
	// stream operations cannot set delivery/seen times, so this
	// gives the exact snapshot to re-encode below.
	wantBlob := []byte{
		29, 0, 0, 0,
		10, 0,
		0x01, 0x01,
		0x00, 0x01,
		0x01, 0x01,
		0x81, 'f', 0x02,
		0x00, 0x01,
		0x02, 0x01,
		0x00, 0x01,
		0x00, 0x01,
		0x81, 'v', 0x02,
		0x04, 0x01,
		0xFF,
	}
	var snapBuf bytes.Buffer
	snapEnc := NewEncoder(&snapBuf)
	if err := snapEnc.WriteHeader(); err != nil {
		t.Fatalf("snapshot WriteHeader failed: %v", err)
	}
	if err := snapEnc.writeByte(TypeStreamListpacks); err != nil {
		t.Fatalf("snapshot writeByte (type) failed: %v", err)
	}
	if err := snapEnc.WriteString([]byte("s")); err != nil {
		t.Fatalf("snapshot WriteString(key) failed: %v", err)
	}
	if err := snapEnc.WriteLen(1); err != nil {
		t.Fatalf("snapshot WriteLen(node count) failed: %v", err)
	}
	if err := snapEnc.WriteString(wantNodeKey); err != nil {
		t.Fatalf("snapshot WriteString(node key) failed: %v", err)
	}
	if err := snapEnc.WriteString(wantBlob); err != nil {
		t.Fatalf("snapshot WriteString(blob) failed: %v", err)
	}
	if err := snapEnc.WriteLen(1); err != nil {
		t.Fatalf("snapshot WriteLen(visible length) failed: %v", err)
	}
	if err := snapEnc.WriteLen(id1.Ms); err != nil {
		t.Fatalf("snapshot WriteLen(last ms) failed: %v", err)
	}
	if err := snapEnc.WriteLen(id1.Seq); err != nil {
		t.Fatalf("snapshot WriteLen(last seq) failed: %v", err)
	}
	if err := snapEnc.WriteLen(1); err != nil {
		t.Fatalf("snapshot WriteLen(group count) failed: %v", err)
	}
	if err := snapEnc.WriteString([]byte("g1")); err != nil {
		t.Fatalf("snapshot WriteString(group name) failed: %v", err)
	}
	if err := snapEnc.WriteLen(id1.Ms); err != nil {
		t.Fatalf("snapshot WriteLen(group last ms) failed: %v", err)
	}
	if err := snapEnc.WriteLen(id1.Seq); err != nil {
		t.Fatalf("snapshot WriteLen(group last seq) failed: %v", err)
	}
	if err := snapEnc.WriteLen(1); err != nil {
		t.Fatalf("snapshot WriteLen(PEL count) failed: %v", err)
	}
	if err := snapEnc.writeRaw(wantNodeKey); err != nil {
		t.Fatalf("snapshot writeRaw(PEL ID) failed: %v", err)
	}
	var timeBuf [8]byte
	binary.LittleEndian.PutUint64(timeBuf[:], 1700000000123)
	if err := snapEnc.writeRaw(timeBuf[:]); err != nil {
		t.Fatalf("snapshot writeRaw(delivery time) failed: %v", err)
	}
	if err := snapEnc.WriteLen(2); err != nil {
		t.Fatalf("snapshot WriteLen(delivery count) failed: %v", err)
	}
	if err := snapEnc.WriteLen(1); err != nil {
		t.Fatalf("snapshot WriteLen(consumer count) failed: %v", err)
	}
	if err := snapEnc.WriteString([]byte("c1")); err != nil {
		t.Fatalf("snapshot WriteString(consumer name) failed: %v", err)
	}
	binary.LittleEndian.PutUint64(timeBuf[:], 1700000000456)
	if err := snapEnc.writeRaw(timeBuf[:]); err != nil {
		t.Fatalf("snapshot writeRaw(seen time) failed: %v", err)
	}
	if err := snapEnc.WriteLen(1); err != nil {
		t.Fatalf("snapshot WriteLen(consumer PEL count) failed: %v", err)
	}
	if err := snapEnc.writeRaw(wantNodeKey); err != nil {
		t.Fatalf("snapshot writeRaw(consumer PEL ID) failed: %v", err)
	}
	if err := snapEnc.WriteFooter(); err != nil {
		t.Fatalf("snapshot WriteFooter failed: %v", err)
	}

	snapDec := NewDecoder(bytes.NewReader(snapBuf.Bytes()))
	restoredDB := db.NewShardedDB()
	if err := snapDec.Load(restoredDB); err != nil {
		t.Fatalf("Load(snapshot) failed: %v", err)
	}
	val, ok := restoredDB.Get("s")
	if !ok || val.Type != object.OBJ_STREAM {
		t.Fatalf("restored snapshot key missing or wrong type: %v", val)
	}
	restored, isStream := val.Ptr.(*stream.Stream)
	if !isStream {
		t.Fatalf("restored snapshot payload = %T, want *stream.Stream", val.Ptr)
	}
	if restored.Len() != 1 || restored.LastID() != id1 {
		t.Fatalf("restored snapshot Len=%d LastID=%s, want 1/%s", restored.Len(), restored.LastID(), id1)
	}
	groups := restored.Groups()
	if len(groups) != 1 || groups[0].Name != "g1" || groups[0].LastDeliveredID != id1 {
		t.Fatalf("restored snapshot groups = %+v, want g1 with cursor %s", groups, id1)
	}

	// Encode one entry.
	var buf bytes.Buffer
	enc := NewEncoder(&buf)
	if err := enc.WriteHeader(); err != nil {
		t.Fatalf("WriteHeader failed: %v", err)
	}
	entry := db.DBEntry{Key: "s", Val: object.CreateObject(object.OBJ_STREAM, restored)}
	if err := enc.WriteEntry(entry); err != nil {
		t.Fatalf("WriteEntry(snapshot) failed: %v", err)
	}
	if err := enc.WriteFooter(); err != nil {
		t.Fatalf("WriteFooter failed: %v", err)
	}

	// Manually parse the encoded entry.
	dec := NewDecoder(bytes.NewReader(buf.Bytes()))
	ver, err := dec.ReadHeader()
	if err != nil {
		t.Fatalf("ReadHeader failed: %v", err)
	}
	if ver != RDBVersion {
		t.Fatalf("RDB version = %d, want %d", ver, RDBVersion)
	}
	valType, err := dec.readByte()
	if err != nil {
		t.Fatalf("readByte (type) failed: %v", err)
	}
	if valType != 15 {
		t.Fatalf("value type = %d, want TypeStreamListpacks (15)", valType)
	}
	key, err := dec.ReadString()
	if err != nil {
		t.Fatalf("ReadString(key) failed: %v", err)
	}
	if string(key) != "s" {
		t.Fatalf("key = %q, want %q", key, "s")
	}
	nodeCount, _, _, err := dec.ReadLen()
	if err != nil {
		t.Fatalf("ReadLen(node count) failed: %v", err)
	}
	if nodeCount != 1 {
		t.Fatalf("node count = %d, want 1", nodeCount)
	}
	nodeKey, err := dec.ReadString()
	if err != nil {
		t.Fatalf("ReadString(node key) failed: %v", err)
	}
	if len(nodeKey) != 16 || !bytes.Equal(nodeKey, wantNodeKey) {
		t.Fatalf("node key = %v (len %d), want raw16 encodeStreamNodeKey(id1) = %v (len 16)", nodeKey, len(nodeKey), wantNodeKey)
	}
	blob, err := dec.ReadString()
	if err != nil {
		t.Fatalf("ReadString(blob) failed: %v", err)
	}
	if len(blob) == 0 {
		t.Fatalf("blob length = 0, want non-empty listpack blob")
	}
	visibleLen, _, _, err := dec.ReadLen()
	if err != nil {
		t.Fatalf("ReadLen(visible len) failed: %v", err)
	}
	if visibleLen != 1 {
		t.Fatalf("visible len = %d, want 1", visibleLen)
	}
	lastMs, _, _, err := dec.ReadLen()
	if err != nil {
		t.Fatalf("ReadLen(last ms) failed: %v", err)
	}
	lastSeq, _, _, err := dec.ReadLen()
	if err != nil {
		t.Fatalf("ReadLen(last seq) failed: %v", err)
	}
	if lastMs != id1.Ms || lastSeq != id1.Seq {
		t.Fatalf("last ID = (%d, %d), want (%d, %d)", lastMs, lastSeq, id1.Ms, id1.Seq)
	}
	groupCount, _, _, err := dec.ReadLen()
	if err != nil {
		t.Fatalf("ReadLen(group count) failed: %v", err)
	}
	if groupCount != 1 {
		t.Fatalf("group count = %d, want 1", groupCount)
	}
	groupName, err := dec.ReadString()
	if err != nil {
		t.Fatalf("ReadString(group name) failed: %v", err)
	}
	if string(groupName) != "g1" {
		t.Fatalf("group name = %q, want %q", groupName, "g1")
	}
	groupLastMs, _, _, err := dec.ReadLen()
	if err != nil {
		t.Fatalf("ReadLen(group last ms) failed: %v", err)
	}
	groupLastSeq, _, _, err := dec.ReadLen()
	if err != nil {
		t.Fatalf("ReadLen(group last seq) failed: %v", err)
	}
	if groupLastMs != id1.Ms || groupLastSeq != id1.Seq {
		t.Fatalf("group last ID = (%d, %d), want (%d, %d)", groupLastMs, groupLastSeq, id1.Ms, id1.Seq)
	}
	pelCount, _, _, err := dec.ReadLen()
	if err != nil {
		t.Fatalf("ReadLen(PEL count) failed: %v", err)
	}
	if pelCount != 1 {
		t.Fatalf("PEL count = %d, want 1", pelCount)
	}
	var pelID [16]byte
	if err := dec.readFull(pelID[:]); err != nil {
		t.Fatalf("readFull(PEL ID) failed: %v", err)
	}
	if !bytes.Equal(pelID[:], wantNodeKey) {
		t.Fatalf("PEL ID = %v, want raw16 encodeStreamNodeKey(id1) = %v (len 16)", pelID[:], wantNodeKey)
	}
	deliveryTime, err := dec.readStreamTimeMs()
	if err != nil {
		t.Fatalf("readStreamTimeMs(delivery time) failed: %v", err)
	}
	if deliveryTime != 1700000000123 {
		t.Fatalf("delivery time = %d, want 1700000000123", deliveryTime)
	}
	deliveryCount, _, _, err := dec.ReadLen()
	if err != nil {
		t.Fatalf("ReadLen(delivery count) failed: %v", err)
	}
	if deliveryCount != 2 {
		t.Fatalf("delivery count = %d, want 2", deliveryCount)
	}
	consumerCount, _, _, err := dec.ReadLen()
	if err != nil {
		t.Fatalf("ReadLen(consumer count) failed: %v", err)
	}
	if consumerCount != 1 {
		t.Fatalf("consumer count = %d, want 1", consumerCount)
	}
	consumerName, err := dec.ReadString()
	if err != nil {
		t.Fatalf("ReadString(consumer name) failed: %v", err)
	}
	if string(consumerName) != "c1" {
		t.Fatalf("consumer name = %q, want %q", consumerName, "c1")
	}
	seenTime, err := dec.readStreamTimeMs()
	if err != nil {
		t.Fatalf("readStreamTimeMs(seen time) failed: %v", err)
	}
	if seenTime != 1700000000456 {
		t.Fatalf("seen time = %d, want 1700000000456", seenTime)
	}
	consumerPelCount, _, _, err := dec.ReadLen()
	if err != nil {
		t.Fatalf("ReadLen(consumer PEL count) failed: %v", err)
	}
	if consumerPelCount != 1 {
		t.Fatalf("consumer PEL count = %d, want 1", consumerPelCount)
	}
	var consumerPelID [16]byte
	if err := dec.readFull(consumerPelID[:]); err != nil {
		t.Fatalf("readFull(consumer PEL ID) failed: %v", err)
	}
	if !bytes.Equal(consumerPelID[:], wantNodeKey) {
		t.Fatalf("consumer PEL ID = %v, want raw16 encodeStreamNodeKey(id1) = %v (len 16)", consumerPelID[:], wantNodeKey)
	}
	finalByte, err := dec.readByte()
	if err != nil {
		t.Fatalf("readByte(final byte) failed: %v", err)
	}
	if finalByte != 0xFF {
		t.Fatalf("final byte = %d (0x%02x), want OpcodeEOF (0xFF)", finalByte, finalByte)
	}
}

func streamValueType(t *testing.T, st *stream.Stream) byte {
	t.Helper()
	var buf bytes.Buffer
	enc := NewEncoder(&buf)
	if err := enc.WriteHeader(); err != nil {
		t.Fatalf("WriteHeader failed: %v", err)
	}
	entry := db.DBEntry{Key: "s", Val: object.CreateObject(object.OBJ_STREAM, st)}
	if err := enc.WriteEntry(entry); err != nil {
		t.Fatalf("WriteEntry failed: %v", err)
	}
	if err := enc.WriteFooter(); err != nil {
		t.Fatalf("WriteFooter failed: %v", err)
	}
	dec := NewDecoder(bytes.NewReader(buf.Bytes()))
	if _, err := dec.ReadHeader(); err != nil {
		t.Fatalf("ReadHeader failed: %v", err)
	}
	valType, err := dec.readByte()
	if err != nil {
		t.Fatalf("readByte failed: %v", err)
	}
	return valType
}

// mustRoundTripSingleStream saves st as the only key in a fresh DB,
// loads the RDB into a fresh DB, and returns the restored stream.
func mustRoundTripSingleStream(t *testing.T, st *stream.Stream) *stream.Stream {
	t.Helper()
	originDB := db.NewShardedDB()
	_ = originDB.Set("s", object.CreateObject(object.OBJ_STREAM, st))
	mgr := NewManager(filepath.Join(t.TempDir(), "dump.rdb"))
	if err := mgr.Save(originDB); err != nil {
		t.Fatalf("Save failed: %v", err)
	}
	restoredDB := db.NewShardedDB()
	if err := mgr.Load(restoredDB); err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	val, ok := restoredDB.Get("s")
	if !ok || val.Type != object.OBJ_STREAM {
		t.Fatalf("restored stream missing or wrong type: %v", val)
	}
	restored, isStream := val.Ptr.(*stream.Stream)
	if !isStream {
		t.Fatalf("restored stream payload = %T, want *stream.Stream", val.Ptr)
	}
	return restored
}

func TestStreamRDBValueTypeAcrossEmptyDrainedAndGroupedStreams(t *testing.T) {
	id1 := stream.StreamID{Ms: 1700000000000, Seq: 0}
	id2 := stream.StreamID{Ms: 1700000000000, Seq: 1}
	id3 := stream.StreamID{Ms: 1700000000001, Seq: 0}

	// Empty stream: no nodes, but still the standard stream type
	// and a zero LastID that allows the next append.
	empty := stream.NewStream()
	if got := streamValueType(t, empty); got != TypeStreamListpacks {
		t.Fatalf("empty stream value type = %d, want TypeStreamListpacks (%d)", got, TypeStreamListpacks)
	}
	restoredEmpty := mustRoundTripSingleStream(t, empty)
	if restoredEmpty.Len() != 0 || restoredEmpty.LastID() != stream.ZeroID {
		t.Fatalf("restored empty stream Len=%d LastID=%s, want 0/%s", restoredEmpty.Len(), restoredEmpty.LastID(), stream.ZeroID)
	}
	mustAddRaw(t, restoredEmpty, id1, []byte("f"), []byte("v"))
	if restoredEmpty.Len() != 1 || restoredEmpty.LastID() != id1 {
		t.Fatalf("empty stream append after restore: Len=%d LastID=%s, want 1/%s", restoredEmpty.Len(), restoredEmpty.LastID(), id1)
	}

	// Drained stream: no visible entries, but LastID is preserved
	// by the trailing length/last-ID fields rather than by a node.
	drained := stream.NewStream()
	mustAddRaw(t, drained, id2, []byte("gone"), []byte("entry"))
	if n := drained.Delete([]stream.StreamID{id2}); n != 1 {
		t.Fatalf("drained Delete removed %d entries, want 1", n)
	}
	if got := streamValueType(t, drained); got != TypeStreamListpacks {
		t.Fatalf("drained stream value type = %d, want TypeStreamListpacks (%d)", got, TypeStreamListpacks)
	}
	restoredDrained := mustRoundTripSingleStream(t, drained)
	if restoredDrained.Len() != 0 || restoredDrained.LastID() != id2 {
		t.Fatalf("restored drained stream Len=%d LastID=%s, want 0/%s", restoredDrained.Len(), restoredDrained.LastID(), id2)
	}
	if got := restoredDrained.Range(stream.ZeroID, stream.MaxID, 0, false); len(got) != 0 {
		t.Fatalf("restored drained stream Range = %v, want empty", got)
	}
	if _, err := restoredDrained.AddRaw(id2, [][]byte{[]byte("f"), []byte("v")}, 0, false); err == nil {
		t.Fatalf("AddRaw(drained LastID) succeeded after restore, want monotonic rejection")
	}
	mustAddRaw(t, restoredDrained, id3, []byte("f"), []byte("v"))

	// Non-empty stream with binary-safe values and a deleted middle
	// entry: visible length must count only surviving entries.
	st := stream.NewStream()
	mustAddRaw(t, st, id1, []byte("bin"), []byte{0x00, 0x01, 0xff, 'x'})
	mustAddRaw(t, st, id2, []byte("gone"), []byte("entry"))
	mustAddRaw(t, st, id3, []byte("only"), []byte("x"))
	if n := st.Delete([]stream.StreamID{id2}); n != 1 {
		t.Fatalf("middle Delete removed %d entries, want 1", n)
	}
	if got := streamValueType(t, st); got != TypeStreamListpacks {
		t.Fatalf("non-empty stream value type = %d, want TypeStreamListpacks (%d)", got, TypeStreamListpacks)
	}
	restored := mustRoundTripSingleStream(t, st)
	assertStreamEntries(t, restored, []stream.StreamEntry{
		{ID: id1, Fields: []string{"bin"}, Values: [][]byte{{0x00, 0x01, 0xff, 'x'}}},
		{ID: id3, Fields: []string{"only"}, Values: [][]byte{[]byte("x")}},
	})
	if restored.Len() != 2 || restored.LastID() != id3 {
		t.Fatalf("restored stream Len=%d LastID=%s, want 2/%s", restored.Len(), restored.LastID(), id3)
	}

	// Grouped stream: an active group with a consumer and pending
	// entry, plus an idle group with neither, must still use the
	// same value type and restore both groups.
	grouped := stream.NewStream()
	mustAddRaw(t, grouped, id1, []byte("f"), []byte("one"))
	mustAddRaw(t, grouped, id2, []byte("f"), []byte("two"))
	if err := grouped.CreateGroup("g1", stream.ZeroID); err != nil {
		t.Fatalf("CreateGroup(g1) failed: %v", err)
	}
	if err := grouped.CreateGroup("g2", id2); err != nil {
		t.Fatalf("CreateGroup(g2) failed: %v", err)
	}
	delivered, err := grouped.ReadGroup("g1", "c1", stream.ZeroID, true, 1, false)
	if err != nil || len(delivered) != 1 || delivered[0].ID != id1 {
		t.Fatalf("ReadGroup(g1, c1) setup delivered = (%v, %v), want entry %s", delivered, err, id1)
	}
	if got := streamValueType(t, grouped); got != TypeStreamListpacks {
		t.Fatalf("grouped stream value type = %d, want TypeStreamListpacks (%d)", got, TypeStreamListpacks)
	}
	restoredGrouped := mustRoundTripSingleStream(t, grouped)
	if got := streamValueType(t, restoredGrouped); got != TypeStreamListpacks {
		t.Fatalf("restored grouped stream value type = %d, want TypeStreamListpacks (%d)", got, TypeStreamListpacks)
	}
	assertStreamEntries(t, restoredGrouped, []stream.StreamEntry{
		{ID: id1, Fields: []string{"f"}, Values: [][]byte{[]byte("one")}},
		{ID: id2, Fields: []string{"f"}, Values: [][]byte{[]byte("two")}},
	})
	groupCursors := make(map[string]stream.StreamID)
	for _, g := range restoredGrouped.Groups() {
		groupCursors[g.Name] = g.LastDeliveredID
	}
	if len(groupCursors) != 2 || groupCursors["g1"] != id1 || groupCursors["g2"] != id2 {
		t.Fatalf("restored grouped stream cursors = %v, want g1=%s g2=%s", groupCursors, id1, id2)
	}
	consumers, found := restoredGrouped.Consumers("g1")
	if !found || len(consumers) != 1 || consumers[0].Name != "c1" {
		t.Fatalf("restored g1 consumers = (%v, %v), want only c1", consumers, found)
	}
	pending := restoredGrouped.Pending("g1", stream.ZeroID, stream.MaxID, 100, "")
	if len(pending) != 1 || pending[0].ID != id1 || pending[0].ConsumerName != "c1" || pending[0].DeliveryCount != 1 {
		t.Fatalf("restored g1 Pending = %+v, want id1/c1 delivery count 1", pending)
	}
	pending = restoredGrouped.Pending("g2", stream.ZeroID, stream.MaxID, 100, "")
	if len(pending) != 0 {
		t.Fatalf("restored g2 Pending = %+v, want empty", pending)
	}

	// Append and group delivery continue from the restored state:
	// g1's cursor is id1, so the next delivery is id2, not the
	// already-pending id1.
	mustAddRaw(t, restoredGrouped, id3, []byte("f"), []byte("three"))
	delivered, err = restoredGrouped.ReadGroup("g1", "c2", stream.ZeroID, true, 1, false)
	if err != nil || len(delivered) != 1 || delivered[0].ID != id2 {
		t.Fatalf("ReadGroup(g1, c2) after restore = (%v, %v), want entry %s", delivered, err, id2)
	}
}

func TestStreamRDBPreservesTrimmedCountersAndUsesListpacks2(t *testing.T) {
	id0 := stream.StreamID{Ms: 1000, Seq: 0}
	id1 := stream.StreamID{Ms: 1000, Seq: 1}
	id2 := stream.StreamID{Ms: 1000, Seq: 2}
	id3 := stream.StreamID{Ms: 1000, Seq: 3}
	maxDeletedID := stream.StreamID{Ms: 1500, Seq: 0}
	lastID := stream.StreamID{Ms: 2000, Seq: 0}

	st := stream.NewStream()
	mustAddRaw(t, st, id0, []byte("f"), []byte("zero"))
	mustAddRaw(t, st, id1, []byte("f"), []byte("one"))
	mustAddRaw(t, st, id2, []byte("f"), []byte("two"))
	mustAddRaw(t, st, id3, []byte("f"), []byte("three"))

	if n := st.Delete([]stream.StreamID{id1}); n != 1 {
		t.Fatalf("Delete(1000-1) removed %d entries, want 1", n)
	}
	st.Trim(2, false)
	st.SetLastID(lastID, stream.LastIDUpdate{
		EntriesAdded:    9,
		HasEntriesAdded: true,
		MaxDeletedID:    maxDeletedID,
		HasMaxDeletedID: true,
	})

	if got := streamValueType(t, st); got != 19 {
		t.Fatalf("trimmed stream value type = %d, want 19 (TypeStreamListpacks2)", got)
	}

	restored := mustRoundTripSingleStream(t, st)
	if got := restored.EntriesAdded(); got != 9 {
		t.Fatalf("restored EntriesAdded = %d, want 9", got)
	}
	if got := restored.MaxDeletedID(); got != maxDeletedID {
		t.Fatalf("restored MaxDeletedID = %s, want %s", got, maxDeletedID)
	}
	if restored.LastID() != lastID {
		t.Fatalf("restored LastID = %s, want %s", restored.LastID(), lastID)
	}
	if restored.Len() != 2 {
		t.Fatalf("restored Len = %d, want 2", restored.Len())
	}
	if got := streamValueType(t, restored); got != 19 {
		t.Fatalf("restored trimmed stream value type = %d, want 19 (TypeStreamListpacks2)", got)
	}
	if _, err := restored.AddRaw(lastID, [][]byte{[]byte("f"), []byte("v")}, 0, false); err == nil {
		t.Fatalf("AddRaw(2000-0) succeeded after restore, want monotonic rejection")
	}
	mustAddRaw(t, restored, stream.StreamID{Ms: 2000, Seq: 1}, []byte("f"), []byte("after"))
	if got := restored.EntriesAdded(); got != 10 {
		t.Fatalf("EntriesAdded after AddRaw(2000-1) = %d, want 10", got)
	}
}

func TestStreamRDBPreservesZeroCounterWithRetainedTombstone(t *testing.T) {
	id := stream.StreamID{Ms: 42, Seq: 1}

	st := stream.NewStream()
	mustAddRaw(t, st, id, []byte("f"), []byte("v"))
	if n := st.Delete([]stream.StreamID{id}); n != 1 {
		t.Fatalf("Delete(%s) removed %d entries, want 1", id, n)
	}
	if err := st.SetLastID(id, stream.LastIDUpdate{HasEntriesAdded: true, EntriesAdded: 0}); err != nil {
		t.Fatalf("SetLastID(%s, HasEntriesAdded=true, EntriesAdded=0) failed: %v", id, err)
	}

	restored := mustRoundTripSingleStream(t, st)
	if got := restored.EntriesAdded(); got != 0 {
		t.Fatalf("restored EntriesAdded = %d, want 0", got)
	}
	if restored.Len() != 0 {
		t.Fatalf("restored Len = %d, want 0", restored.Len())
	}
	if restored.LastID() != id {
		t.Fatalf("restored LastID = %s, want %s", restored.LastID(), id)
	}
	if got := restored.MaxDeletedID(); got != id {
		t.Fatalf("restored MaxDeletedID = %s, want %s", got, id)
	}

	nextID := stream.StreamID{Ms: id.Ms, Seq: id.Seq + 1}
	mustAddRaw(t, restored, nextID, []byte("f"), []byte("v"))
	if got := restored.EntriesAdded(); got != 1 {
		t.Fatalf("EntriesAdded after AddRaw(%s) = %d, want 1", nextID, got)
	}
}

func TestStreamRDBDrainedByTrimKeepsHighWaterAndCounters(t *testing.T) {
	id0 := stream.StreamID{Ms: 1000, Seq: 0}
	id1 := stream.StreamID{Ms: 1000, Seq: 1}
	id2 := stream.StreamID{Ms: 1000, Seq: 2}

	st := stream.NewStream()
	mustAddRaw(t, st, id0, []byte("f"), []byte("zero"))
	mustAddRaw(t, st, id1, []byte("f"), []byte("one"))
	st.Trim(0, false)

	if got := streamValueType(t, st); got != 19 {
		t.Fatalf("trimmed-to-empty stream value type = %d, want 19 (TypeStreamListpacks2)", got)
	}

	restored := mustRoundTripSingleStream(t, st)
	if restored.Len() != 0 {
		t.Fatalf("restored Len = %d, want 0", restored.Len())
	}
	if restored.LastID() != id1 {
		t.Fatalf("restored LastID = %s, want %s", restored.LastID(), id1)
	}
	if got := restored.EntriesAdded(); got != 2 {
		t.Fatalf("restored EntriesAdded = %d, want 2", got)
	}
	if got := restored.MaxDeletedID(); got != id1 {
		t.Fatalf("restored MaxDeletedID = %s, want %s", got, id1)
	}
	if got := restored.Range(stream.ZeroID, stream.MaxID, 0, false); len(got) != 0 {
		t.Fatalf("restored Range = %v, want empty", got)
	}
	if _, err := restored.AddRaw(id1, [][]byte{[]byte("f"), []byte("v")}, 0, false); err == nil {
		t.Fatalf("AddRaw(1000-1) succeeded after restore, want monotonic rejection")
	}
	mustAddRaw(t, restored, id2, []byte("f"), []byte("after"))
	if got := restored.EntriesAdded(); got != 3 {
		t.Fatalf("EntriesAdded after AddRaw(1000-2) = %d, want 3", got)
	}
}

func TestStreamRDBLegacyListpacks15DecodesAndReencodesAs15(t *testing.T) {
	id0 := stream.StreamID{Ms: 1000, Seq: 0}
	id1 := stream.StreamID{Ms: 1000, Seq: 1}

	blob := []byte{
		29, 0, 0, 0,
		10, 0,
		0x01, 0x01,
		0x00, 0x01,
		0x01, 0x01,
		0x81, 'f', 0x02,
		0x00, 0x01,
		0x02, 0x01,
		0x00, 0x01,
		0x00, 0x01,
		0x81, 'v', 0x02,
		0x04, 0x01,
		0xFF,
	}

	var buf bytes.Buffer
	enc := NewEncoder(&buf)
	if err := enc.WriteHeader(); err != nil {
		t.Fatalf("WriteHeader failed: %v", err)
	}
	if err := enc.writeByte(TypeStreamListpacks); err != nil {
		t.Fatalf("writeByte failed: %v", err)
	}
	if err := enc.WriteString([]byte("s")); err != nil {
		t.Fatalf("WriteString(key) failed: %v", err)
	}
	if err := enc.WriteLen(2); err != nil {
		t.Fatalf("WriteLen(node count) failed: %v", err)
	}
	for _, id := range []stream.StreamID{id0, id1} {
		if err := enc.WriteString(encodeStreamNodeKey(id)); err != nil {
			t.Fatalf("WriteString(node key) failed: %v", err)
		}
		if err := enc.WriteString(blob); err != nil {
			t.Fatalf("WriteString(blob) failed: %v", err)
		}
	}
	if err := enc.WriteLen(2); err != nil {
		t.Fatalf("WriteLen(visible length) failed: %v", err)
	}
	if err := enc.WriteLen(1000); err != nil {
		t.Fatalf("WriteLen(last ms) failed: %v", err)
	}
	if err := enc.WriteLen(1); err != nil {
		t.Fatalf("WriteLen(last seq) failed: %v", err)
	}
	if err := enc.WriteLen(0); err != nil {
		t.Fatalf("WriteLen(group count) failed: %v", err)
	}
	if err := enc.WriteFooter(); err != nil {
		t.Fatalf("WriteFooter failed: %v", err)
	}

	dec := NewDecoder(bytes.NewReader(buf.Bytes()))
	restoredDB := db.NewShardedDB()
	if err := dec.Load(restoredDB); err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	val, ok := restoredDB.Get("s")
	if !ok || val.Type != object.OBJ_STREAM {
		t.Fatalf("restored stream missing or wrong type: %v", val)
	}
	restored, isStream := val.Ptr.(*stream.Stream)
	if !isStream {
		t.Fatalf("restored stream payload = %T, want *stream.Stream", val.Ptr)
	}
	if restored.Len() != 2 {
		t.Fatalf("restored Len = %d, want 2", restored.Len())
	}
	if got := restored.EntriesAdded(); got != 2 {
		t.Fatalf("restored EntriesAdded = %d, want 2", got)
	}
	if got := restored.MaxDeletedID(); got != stream.ZeroID {
		t.Fatalf("restored MaxDeletedID = %s, want %s", got, stream.ZeroID)
	}
	if restored.LastID() != id1 {
		t.Fatalf("restored LastID = %s, want %s", restored.LastID(), id1)
	}
	if got := streamValueType(t, restored); got != 15 {
		t.Fatalf("restored stream value type = %d, want 15 (TypeStreamListpacks)", got)
	}
}

func TestStreamRDBListpacks2LayoutDecodesCountersGroupsAndPEL(t *testing.T) {
	id := stream.StreamID{Ms: 1000, Seq: 1}
	lastID := stream.StreamID{Ms: 2000, Seq: 0}
	maxDeletedID := stream.StreamID{Ms: 900, Seq: 0}

	blob := []byte{
		29, 0, 0, 0,
		10, 0,
		0x01, 0x01,
		0x00, 0x01,
		0x01, 0x01,
		0x81, 'f', 0x02,
		0x00, 0x01,
		0x02, 0x01,
		0x00, 0x01,
		0x00, 0x01,
		0x81, 'v', 0x02,
		0x04, 0x01,
		0xFF,
	}

	var buf bytes.Buffer
	enc := NewEncoder(&buf)
	if err := enc.WriteHeader(); err != nil {
		t.Fatalf("WriteHeader failed: %v", err)
	}
	if err := enc.writeByte(TypeStreamListpacks2); err != nil {
		t.Fatalf("writeByte(TypeStreamListpacks2) failed: %v", err)
	}
	if err := enc.WriteString([]byte("s")); err != nil {
		t.Fatalf("WriteString(key) failed: %v", err)
	}
	if err := enc.WriteLen(1); err != nil {
		t.Fatalf("WriteLen(node count) failed: %v", err)
	}
	if err := enc.WriteString(encodeStreamNodeKey(id)); err != nil {
		t.Fatalf("WriteString(node key) failed: %v", err)
	}
	if err := enc.WriteString(blob); err != nil {
		t.Fatalf("WriteString(blob) failed: %v", err)
	}
	// Redis 19 trailer, in order: length, last ID, first ID,
	// max-deleted ID, entries-added, then groups.
	if err := enc.WriteLen(1); err != nil {
		t.Fatalf("WriteLen(length) failed: %v", err)
	}
	if err := enc.WriteLen(lastID.Ms); err != nil {
		t.Fatalf("WriteLen(last-id ms) failed: %v", err)
	}
	if err := enc.WriteLen(lastID.Seq); err != nil {
		t.Fatalf("WriteLen(last-id seq) failed: %v", err)
	}
	if err := enc.WriteLen(id.Ms); err != nil {
		t.Fatalf("WriteLen(first-id ms) failed: %v", err)
	}
	if err := enc.WriteLen(id.Seq); err != nil {
		t.Fatalf("WriteLen(first-id seq) failed: %v", err)
	}
	if err := enc.WriteLen(maxDeletedID.Ms); err != nil {
		t.Fatalf("WriteLen(max-deleted-id ms) failed: %v", err)
	}
	if err := enc.WriteLen(maxDeletedID.Seq); err != nil {
		t.Fatalf("WriteLen(max-deleted-id seq) failed: %v", err)
	}
	if err := enc.WriteLen(7); err != nil {
		t.Fatalf("WriteLen(entries-added) failed: %v", err)
	}
	if err := enc.WriteLen(1); err != nil {
		t.Fatalf("WriteLen(group count) failed: %v", err)
	}
	if err := enc.WriteString([]byte("g1")); err != nil {
		t.Fatalf("WriteString(group name) failed: %v", err)
	}
	if err := enc.WriteLen(id.Ms); err != nil {
		t.Fatalf("WriteLen(group last-delivered ms) failed: %v", err)
	}
	if err := enc.WriteLen(id.Seq); err != nil {
		t.Fatalf("WriteLen(group last-delivered seq) failed: %v", err)
	}
	if err := enc.WriteLen(3); err != nil {
		t.Fatalf("WriteLen(entries-read) failed: %v", err)
	}
	if err := enc.WriteLen(1); err != nil {
		t.Fatalf("WriteLen(PEL count) failed: %v", err)
	}
	if err := enc.writeRaw(encodeStreamNodeKey(id)); err != nil {
		t.Fatalf("writeRaw(PEL ID) failed: %v", err)
	}
	var timeBuf [8]byte
	binary.LittleEndian.PutUint64(timeBuf[:], 1700000000123)
	if err := enc.writeRaw(timeBuf[:]); err != nil {
		t.Fatalf("writeRaw(delivery time) failed: %v", err)
	}
	if err := enc.WriteLen(2); err != nil {
		t.Fatalf("WriteLen(delivery count) failed: %v", err)
	}
	if err := enc.WriteLen(1); err != nil {
		t.Fatalf("WriteLen(consumer count) failed: %v", err)
	}
	if err := enc.WriteString([]byte("c1")); err != nil {
		t.Fatalf("WriteString(consumer name) failed: %v", err)
	}
	binary.LittleEndian.PutUint64(timeBuf[:], 1700000000456)
	if err := enc.writeRaw(timeBuf[:]); err != nil {
		t.Fatalf("writeRaw(seen time) failed: %v", err)
	}
	if err := enc.WriteLen(1); err != nil {
		t.Fatalf("WriteLen(consumer PEL count) failed: %v", err)
	}
	if err := enc.writeRaw(encodeStreamNodeKey(id)); err != nil {
		t.Fatalf("writeRaw(consumer PEL ID) failed: %v", err)
	}
	if err := enc.WriteFooter(); err != nil {
		t.Fatalf("WriteFooter failed: %v", err)
	}

	dec := NewDecoder(bytes.NewReader(buf.Bytes()))
	restoredDB := db.NewShardedDB()
	if err := dec.Load(restoredDB); err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	val, ok := restoredDB.Get("s")
	if !ok || val.Type != object.OBJ_STREAM {
		t.Fatalf("restored stream missing or wrong type: %v", val)
	}
	restored, isStream := val.Ptr.(*stream.Stream)
	if !isStream {
		t.Fatalf("restored stream payload = %T, want *stream.Stream", val.Ptr)
	}
	if got := restored.EntriesAdded(); got != 7 {
		t.Fatalf("restored EntriesAdded = %d, want 7", got)
	}
	if got := restored.MaxDeletedID(); got != maxDeletedID {
		t.Fatalf("restored MaxDeletedID = %s, want %s", got, maxDeletedID)
	}
	if restored.LastID() != lastID {
		t.Fatalf("restored LastID = %s, want %s", restored.LastID(), lastID)
	}
	if restored.Len() != 1 {
		t.Fatalf("restored Len = %d, want 1", restored.Len())
	}
	groups := restored.Groups()
	if len(groups) != 1 || groups[0].Name != "g1" || groups[0].LastDeliveredID != id {
		t.Fatalf("restored Groups = %+v, want g1 with cursor %s", groups, id)
	}
	pending := restored.Pending("g1", stream.ZeroID, stream.MaxID, 100, "")
	if len(pending) != 1 || pending[0].ID != id || pending[0].ConsumerName != "c1" || pending[0].DeliveryCount != 2 {
		t.Fatalf("restored Pending(g1) = %+v, want one entry %s for c1 with delivery count 2", pending, id)
	}
	if got := streamValueType(t, restored); got != 19 {
		t.Fatalf("restored stream value type = %d, want 19 (TypeStreamListpacks2)", got)
	}
}
