package stream

import (
	"bytes"
	"slices"
	"testing"
)

func validRestoreSnapshot() Snapshot {
	id1 := StreamID{Ms: 1700000000000, Seq: 0}
	id2 := StreamID{Ms: 1700000000000, Seq: 1}
	id3 := StreamID{Ms: 1700000000001, Seq: 0}
	return Snapshot{
		Entries: []EntrySnapshot{
			{ID: id1, Fields: []string{"f"}, Values: [][]byte{[]byte("one")}},
			{ID: id2, Fields: []string{"f"}, Values: [][]byte{[]byte("two")}, Deleted: true},
			{ID: id3, Fields: []string{"g"}, Values: [][]byte{[]byte("three")}},
		},
		Length: 2,
		LastID: id3,
		Groups: []GroupSnapshot{
			{
				Name:            "g1",
				LastDeliveredID: id1,
				Pending: []PendingSnapshot{
					{ID: id1, ConsumerName: "c1", DeliveryTimeMs: 1700000000123, DeliveryCount: 3},
				},
				Consumers: []ConsumerSnapshot{
					{Name: "c1", SeenTimeMs: 1700000000456, PendingIDs: []StreamID{id1}},
					{Name: "c2", SeenTimeMs: 1700000000789},
				},
			},
		},
	}
}

func TestStream_RestoreSnapshotPreservesEntriesGroupsAndSharedPending(t *testing.T) {
	snap := validRestoreSnapshot()
	id1 := snap.Entries[0].ID
	id2 := snap.Entries[1].ID
	id3 := snap.Entries[2].ID

	restored := NewStream()
	if err := restored.RestoreSnapshot(snap); err != nil {
		t.Fatalf("RestoreSnapshot failed: %v", err)
	}

	entries := restored.Range(ZeroID, MaxID, 0, false)
	if len(entries) != 2 || entries[0].ID != id1 || entries[1].ID != id3 {
		t.Fatalf("restored visible entries = %v, want %s and %s", entries, id1, id3)
	}
	if restored.Len() != 2 || restored.LastID() != id3 {
		t.Fatalf("restored Len/LastID = %d/%s, want 2/%s", restored.Len(), restored.LastID(), id3)
	}
	if _, err := restored.AddRaw(id3, [][]byte{[]byte("f"), []byte("x")}, 0, false); err == nil {
		t.Fatalf("AddRaw with last ID succeeded after restore")
	}
	if _, err := restored.AddRaw(id2, [][]byte{[]byte("f"), []byte("x")}, 0, false); err == nil {
		t.Fatalf("AddRaw with deleted ID succeeded after restore")
	}

	cg := restored.cgroups["g1"]
	if cg == nil || cg.LastDeliveredID != id1 {
		t.Fatalf("restored group = %+v, want g1 cursor %s", cg, id1)
	}
	nack, ok := cg.Pel[id1]
	if !ok || nack.ConsumerName != "c1" || nack.DeliveryTime != 1700000000123 || nack.DeliveryCount != 3 {
		t.Fatalf("restored group pending = %+v, want c1 at 1700000000123 count 3", nack)
	}
	if cg.Consumers["c1"].Pel[id1] != nack {
		t.Fatalf("consumer PEL does not share the group pending record")
	}
	if cg.Consumers["c1"].ActiveTime != 1700000000456 {
		t.Fatalf("c1 seen time = %d, want 1700000000456", cg.Consumers["c1"].ActiveTime)
	}
	if cg.Consumers["c2"] == nil || cg.Consumers["c2"].ActiveTime != 1700000000789 || len(cg.Consumers["c2"].Pel) != 0 {
		t.Fatalf("idle consumer c2 not preserved exactly: %+v", cg.Consumers["c2"])
	}

	if acked := restored.Ack("g1", []StreamID{id1}); acked != 1 {
		t.Fatalf("Ack after restore acked %d, want 1", acked)
	}
	if _, ok := cg.Pel[id1]; ok {
		t.Fatalf("group PEL still holds acked entry")
	}
	if _, ok := cg.Consumers["c1"].Pel[id1]; ok {
		t.Fatalf("consumer PEL still holds acked entry")
	}
}

func TestStream_RestoreSnapshotClaimTransfersSharedPending(t *testing.T) {
	snap := validRestoreSnapshot()
	id1 := snap.Entries[0].ID

	restored := NewStream()
	if err := restored.RestoreSnapshot(snap); err != nil {
		t.Fatalf("RestoreSnapshot failed: %v", err)
	}

	claimed := restored.Claim("g1", "c2", 0, []StreamID{id1})
	if len(claimed) != 1 || claimed[0].ID != id1 {
		t.Fatalf("Claim after restore = %v, want entry %s", claimed, id1)
	}
	cg := restored.cgroups["g1"]
	nack := cg.Pel[id1]
	if nack == nil || nack.ConsumerName != "c2" || nack.DeliveryCount != 4 {
		t.Fatalf("claimed pending = %+v, want c2 count 4", nack)
	}
	if cg.Consumers["c2"].Pel[id1] != nack {
		t.Fatalf("claiming consumer PEL does not share the group pending record")
	}
	if _, ok := cg.Consumers["c1"].Pel[id1]; ok {
		t.Fatalf("previous consumer PEL still holds claimed entry")
	}
	if acked := restored.Ack("g1", []StreamID{id1}); acked != 1 {
		t.Fatalf("Ack after claim acked %d, want 1", acked)
	}
	if _, ok := cg.Consumers["c2"].Pel[id1]; ok {
		t.Fatalf("claiming consumer PEL still holds acked entry")
	}
}

func TestStream_RestoreSnapshotRejectsInconsistentSnapshots(t *testing.T) {
	id1 := StreamID{Ms: 1700000000000, Seq: 0}
	id3 := StreamID{Ms: 1700000000001, Seq: 0}
	unknown := StreamID{Ms: 1700000000009, Seq: 0}

	cases := []struct {
		name   string
		mutate func(*Snapshot)
	}{
		{"length mismatch", func(s *Snapshot) { s.Length = 3 }},
		{"non-increasing entry", func(s *Snapshot) { s.Entries[2].ID = id1 }},
		{"last ID before last entry", func(s *Snapshot) { s.LastID = id1 }},
		{"field value mismatch", func(s *Snapshot) { s.Entries[0].Values = nil }},
		{"negative delivery count", func(s *Snapshot) { s.Groups[0].Pending[0].DeliveryCount = -1 }},
		{"pending unknown consumer", func(s *Snapshot) { s.Groups[0].Pending[0].ConsumerName = "ghost" }},
		{"pending not listed by owner", func(s *Snapshot) { s.Groups[0].Consumers[0].PendingIDs = nil }},
		{"pending listed by wrong consumer", func(s *Snapshot) {
			s.Groups[0].Consumers[0].PendingIDs = nil
			s.Groups[0].Consumers[1].PendingIDs = []StreamID{id1}
		}},
		{"consumer lists unknown pending", func(s *Snapshot) {
			s.Groups[0].Consumers[0].PendingIDs = []StreamID{unknown}
		}},
		{"duplicate group", func(s *Snapshot) {
			s.Groups = append(s.Groups, s.Groups[0])
		}},
	}
	_ = id3

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			snap := validRestoreSnapshot()
			tc.mutate(&snap)
			target := NewStream()
			if err := target.RestoreSnapshot(snap); err == nil {
				t.Fatalf("RestoreSnapshot succeeded for %s, want error", tc.name)
			}
			if target.Len() != 0 || target.LastID() != ZeroID || len(target.Groups()) != 0 {
				t.Fatalf("target mutated after rejected restore: len=%d last=%s groups=%v", target.Len(), target.LastID(), target.Groups())
			}
			if entries := target.Range(ZeroID, MaxID, 0, false); len(entries) != 0 {
				t.Fatalf("target holds entries after rejected restore: %v", entries)
			}
		})
	}
}

func TestStream_RestoreSnapshotRejectsNonEmptyTarget(t *testing.T) {
	s := NewStream()
	id := StreamID{Ms: 1700000000000, Seq: 0}
	if _, err := s.AddRaw(id, [][]byte{[]byte("f"), []byte("orig")}, 0, false); err != nil {
		t.Fatalf("AddRaw failed: %v", err)
	}
	if err := s.RestoreSnapshot(validRestoreSnapshot()); err == nil {
		t.Fatalf("RestoreSnapshot into non-empty stream succeeded")
	}
	entries := s.Range(ZeroID, MaxID, 0, false)
	if len(entries) != 1 || entries[0].ID != id || !bytes.Equal(entries[0].Values[0], []byte("orig")) {
		t.Fatalf("stream changed after rejected restore: %v", entries)
	}
}

func TestStream_SnapshotIsPointInTimeCopy(t *testing.T) {
	s := NewStream()
	id1 := StreamID{Ms: 1700000000000, Seq: 0}
	if _, err := s.AddRaw(id1, [][]byte{[]byte("f"), []byte("one")}, 0, false); err != nil {
		t.Fatalf("AddRaw failed: %v", err)
	}
	if err := s.CreateGroup("g1", ZeroID); err != nil {
		t.Fatalf("CreateGroup failed: %v", err)
	}
	if _, err := s.ReadGroup("g1", "c1", ZeroID, true, 1, false); err != nil {
		t.Fatalf("ReadGroup failed: %v", err)
	}
	nack := s.cgroups["g1"].Pel[id1]
	nack.DeliveryTime = 1700000000123
	nack.DeliveryCount = 5
	s.cgroups["g1"].Consumers["c1"].ActiveTime = 1700000000456

	snap := s.Snapshot()
	if snap.Length != 1 || snap.LastID != id1 || len(snap.Entries) != 1 {
		t.Fatalf("snapshot head = len %d last %s entries %d, want 1/%s/1", snap.Length, snap.LastID, len(snap.Entries), id1)
	}
	if len(snap.Groups) != 1 || len(snap.Groups[0].Pending) != 1 {
		t.Fatalf("snapshot groups = %+v, want one pending", snap.Groups)
	}
	pending := snap.Groups[0].Pending[0]
	if pending.ID != id1 || pending.ConsumerName != "c1" || pending.DeliveryTimeMs != 1700000000123 || pending.DeliveryCount != 5 {
		t.Fatalf("snapshot pending = %+v, want id1 c1 at 1700000000123 count 5", pending)
	}
	if !slices.Equal(snap.Groups[0].Consumers[0].PendingIDs, []StreamID{id1}) {
		t.Fatalf("snapshot consumer pending = %v, want [%s]", snap.Groups[0].Consumers[0].PendingIDs, id1)
	}

	snap.Entries[0].Values[0][0] = 'X'
	orig := s.Range(ZeroID, MaxID, 0, false)
	if len(orig) != 1 || !bytes.Equal(orig[0].Values[0], []byte("one")) {
		t.Fatalf("mutating snapshot changed stream entry: %v", orig)
	}

	if acked := s.Ack("g1", []StreamID{id1}); acked != 1 {
		t.Fatalf("Ack acked %d, want 1", acked)
	}
	id2 := StreamID{Ms: 1700000000000, Seq: 1}
	if _, err := s.AddRaw(id2, [][]byte{[]byte("f"), []byte("two")}, 0, false); err != nil {
		t.Fatalf("AddRaw second failed: %v", err)
	}
	if snap.Length != 1 || len(snap.Entries) != 1 || len(snap.Groups[0].Pending) != 1 {
		t.Fatalf("snapshot changed after later stream mutation: len=%d entries=%d pending=%d",
			snap.Length, len(snap.Entries), len(snap.Groups[0].Pending))
	}
}

func TestStream_RestoreSnapshotDrainedStreamRejectsIDReuse(t *testing.T) {
	drainedID := StreamID{Ms: 1700000000002, Seq: 7}

	cases := []struct {
		name string
		snap Snapshot
	}{
		{
			"deleted entry retained",
			Snapshot{
				Entries: []EntrySnapshot{
					{ID: drainedID, Fields: []string{"f"}, Values: [][]byte{[]byte("gone")}, Deleted: true},
				},
				Length: 0,
				LastID: drainedID,
			},
		},
		{
			"no entries with last ID",
			Snapshot{Length: 0, LastID: drainedID},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			restored := NewStream()
			if err := restored.RestoreSnapshot(tc.snap); err != nil {
				t.Fatalf("RestoreSnapshot failed: %v", err)
			}
			if restored.Len() != 0 || restored.LastID() != drainedID {
				t.Fatalf("drained Len/LastID = %d/%s, want 0/%s", restored.Len(), restored.LastID(), drainedID)
			}
			if entries := restored.Range(ZeroID, MaxID, 0, false); len(entries) != 0 {
				t.Fatalf("drained stream shows hidden entries: %v", entries)
			}
			reused := []StreamID{
				drainedID,
				{Ms: drainedID.Ms, Seq: drainedID.Seq - 1},
				{Ms: drainedID.Ms - 1, Seq: 0},
			}
			for _, id := range reused {
				if _, err := restored.AddRaw(id, [][]byte{[]byte("f"), []byte("x")}, 0, false); err == nil {
					t.Fatalf("AddRaw with drained or earlier ID %s succeeded", id)
				}
			}
			next := StreamID{Ms: drainedID.Ms, Seq: drainedID.Seq + 1}
			if _, err := restored.AddRaw(next, [][]byte{[]byte("f"), []byte("x")}, 0, false); err != nil {
				t.Fatalf("AddRaw with greater ID %s failed: %v", next, err)
			}
			if restored.Len() != 1 || restored.LastID() != next {
				t.Fatalf("append after drained restore: len=%d last=%s, want 1/%s", restored.Len(), restored.LastID(), next)
			}
		})
	}
}
