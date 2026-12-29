package stream

import (
	"testing"
	"time"
)

func pendingStreamWithIDs(t *testing.T, n int) (*Stream, []StreamID) {
	t.Helper()
	s := NewStream()
	ids := make([]StreamID, 0, n)
	for i := range n {
		id := StreamID{Ms: 1000, Seq: uint64(i)}
		if _, err := s.Add(id, []string{"f"}, [][]byte{[]byte("v")}, 0, false); err != nil {
			t.Fatalf("Add %s: %v", id, err)
		}
		ids = append(ids, id)
	}
	if err := s.CreateGroup("g", ZeroID); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	return s, ids
}

func agePending(s *Stream, group string, ids []StreamID, ageMs int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cg := s.cgroups[group]
	deliveryTime := time.Now().UnixMilli() - ageMs
	for _, id := range ids {
		cg.Pel[id].DeliveryTime = deliveryTime
	}
}

func TestAutoClaimTransfersIdlePendingAndIncrementsDelivery(t *testing.T) {
	s, ids := pendingStreamWithIDs(t, 3)
	if _, err := s.ReadGroup("g", "alice", ZeroID, true, 0, false); err != nil {
		t.Fatalf("ReadGroup: %v", err)
	}

	result, ok := s.AutoClaim("g", "bob", 0, ZeroID, 100)
	if !ok {
		t.Fatalf("AutoClaim reported missing group")
	}
	if result.NextID != ZeroID {
		t.Fatalf("NextID = %s, want %s at end of PEL", result.NextID, ZeroID)
	}
	if len(result.Deleted) != 0 {
		t.Fatalf("Deleted = %v, want none", result.Deleted)
	}
	if len(result.Claimed) != len(ids) {
		t.Fatalf("Claimed = %v, want %d entries", result.Claimed, len(ids))
	}
	for i, id := range ids {
		if result.Claimed[i].ID != id {
			t.Fatalf("Claimed[%d] = %s, want %s", i, result.Claimed[i].ID, id)
		}
	}

	pending := s.Pending("g", ZeroID, MaxID, 10, "")
	if len(pending) != 3 {
		t.Fatalf("Pending = %v, want 3 entries still pending", pending)
	}
	for _, entry := range pending {
		if entry.ConsumerName != "bob" {
			t.Fatalf("pending %s owner = %q, want bob", entry.ID, entry.ConsumerName)
		}
		if entry.DeliveryCount != 2 {
			t.Fatalf("pending %s delivery count = %d, want 2", entry.ID, entry.DeliveryCount)
		}
	}
}

func TestAutoClaimRespectsMinIdleAndCursorPaging(t *testing.T) {
	s, ids := pendingStreamWithIDs(t, 4)
	if _, err := s.ReadGroup("g", "alice", ZeroID, true, 0, false); err != nil {
		t.Fatalf("ReadGroup: %v", err)
	}
	agePending(s, "g", []StreamID{ids[0], ids[2]}, 120000)

	first, ok := s.AutoClaim("g", "bob", 60000, ZeroID, 1)
	if !ok || len(first.Claimed) != 1 || first.Claimed[0].ID != ids[0] {
		t.Fatalf("first AutoClaim = %+v ok=%v, want only %s", first, ok, ids[0])
	}
	if first.NextID != ids[1] {
		t.Fatalf("first NextID = %s, want next unscanned PEL id %s", first.NextID, ids[1])
	}

	second, ok := s.AutoClaim("g", "bob", 60000, first.NextID, 1)
	if !ok || len(second.Claimed) != 1 || second.Claimed[0].ID != ids[2] {
		t.Fatalf("second AutoClaim = %+v ok=%v, want only %s", second, ok, ids[2])
	}
	if second.NextID != ids[3] {
		t.Fatalf("second NextID = %s, want next unscanned PEL id %s", second.NextID, ids[3])
	}

	third, ok := s.AutoClaim("g", "bob", 60000, second.NextID, 1)
	if !ok || len(third.Claimed) != 0 {
		t.Fatalf("third AutoClaim = %+v ok=%v, want no fresh entries claimed", third, ok)
	}
	if third.NextID != ZeroID {
		t.Fatalf("third NextID = %s, want %s at end of PEL", third.NextID, ZeroID)
	}

	pending := s.Pending("g", ZeroID, MaxID, 10, "alice")
	if len(pending) != 2 || pending[0].ID != ids[1] || pending[1].ID != ids[3] {
		t.Fatalf("alice Pending = %v, want fresh entries %s and %s", pending, ids[1], ids[3])
	}
}

func TestAutoClaimPurgesDeletedEntriesFromPEL(t *testing.T) {
	s, ids := pendingStreamWithIDs(t, 3)
	if _, err := s.ReadGroup("g", "alice", ZeroID, true, 0, false); err != nil {
		t.Fatalf("ReadGroup: %v", err)
	}
	if deleted := s.Delete([]StreamID{ids[1]}); deleted != 1 {
		t.Fatalf("Delete = %d, want 1", deleted)
	}
	agePending(s, "g", ids, 120000)

	result, ok := s.AutoClaim("g", "bob", 60000, ZeroID, 100)
	if !ok {
		t.Fatalf("AutoClaim reported missing group")
	}
	if len(result.Claimed) != 2 || result.Claimed[0].ID != ids[0] || result.Claimed[1].ID != ids[2] {
		t.Fatalf("Claimed = %v, want %s and %s", result.Claimed, ids[0], ids[2])
	}
	if len(result.Deleted) != 1 || result.Deleted[0] != ids[1] {
		t.Fatalf("Deleted = %v, want [%s]", result.Deleted, ids[1])
	}

	pending := s.Pending("g", ZeroID, MaxID, 10, "")
	if len(pending) != 2 {
		t.Fatalf("Pending after purge = %v, want 2 entries", pending)
	}

	again, ok := s.AutoClaim("g", "bob", 60000, ZeroID, 100)
	if !ok || len(again.Claimed) != 0 || len(again.Deleted) != 0 {
		t.Fatalf("second AutoClaim = %+v ok=%v, want no claims or deletions", again, ok)
	}
}

func TestAutoClaimUnknownGroupReturnsNotFound(t *testing.T) {
	s, _ := pendingStreamWithIDs(t, 1)
	if _, ok := s.AutoClaim("missing", "bob", 0, ZeroID, 100); ok {
		t.Fatalf("AutoClaim reported found for missing group")
	}
}

func TestSetLastIDRespectsHighWaterAndCounters(t *testing.T) {
	s := NewStream()
	high := StreamID{Ms: 1000, Seq: 0}
	if err := s.SetLastID(high, LastIDUpdate{}); err != nil {
		t.Fatalf("SetLastID on empty stream: %v", err)
	}
	if err := s.SetLastID(high, LastIDUpdate{}); err != nil {
		t.Fatalf("SetLastID to current high water: %v", err)
	}
	lower := StreamID{Ms: 999, Seq: 9}
	if err := s.SetLastID(lower, LastIDUpdate{}); err != nil {
		t.Fatalf("SetLastID lowering artificial last ID on empty stream: %v", err)
	}
	if s.LastID() != lower {
		t.Fatalf("LastID = %s after lowering artificial XSETID, want %s", s.LastID(), lower)
	}
	if err := s.SetLastID(high, LastIDUpdate{}); err != nil {
		t.Fatalf("SetLastID raising artificial last ID back: %v", err)
	}
	if s.LastID() != high {
		t.Fatalf("LastID = %s after raising artificial XSETID, want %s", s.LastID(), high)
	}

	other := NewStream()
	otherFirst := StreamID{Ms: 2000, Seq: 0}
	otherSecond := StreamID{Ms: 2000, Seq: 1}
	for _, id := range []StreamID{otherFirst, otherSecond} {
		if _, err := other.Add(id, []string{"f"}, [][]byte{[]byte("v")}, 0, false); err != nil {
			t.Fatalf("Add %s on separate stream: %v", id, err)
		}
	}
	if deleted := other.Delete([]StreamID{otherSecond}); deleted != 1 {
		t.Fatalf("Delete on separate stream = %d, want 1", deleted)
	}
	if err := other.SetLastID(otherFirst, LastIDUpdate{}); err == nil {
		t.Fatalf("SetLastID below max deleted ID on separate stream succeeded")
	}
	if err := other.SetLastID(otherSecond, LastIDUpdate{}); err != nil {
		t.Fatalf("SetLastID to max deleted ID on separate stream: %v", err)
	}
	if other.LastID() != otherSecond {
		t.Fatalf("separate stream LastID = %s after SetLastID to max deleted ID, want %s", other.LastID(), otherSecond)
	}

	var ids []StreamID
	for i := 0; i < 3; i++ {
		id := StreamID{Ms: 1000, Seq: uint64(i + 1)}
		if _, err := s.Add(id, []string{"f"}, [][]byte{[]byte("v")}, 0, false); err != nil {
			t.Fatalf("Add %s: %v", id, err)
		}
		ids = append(ids, id)
	}
	if got := s.EntriesAdded(); got != 3 {
		t.Fatalf("EntriesAdded = %d after 3 adds, want 3", got)
	}
	if deleted := s.Delete([]StreamID{ids[1]}); deleted != 1 {
		t.Fatalf("Delete = %d, want 1", deleted)
	}
	if got := s.EntriesAdded(); got != 3 {
		t.Fatalf("EntriesAdded = %d after delete, want 3", got)
	}
	if got := s.MaxDeletedID(); got != ids[1] {
		t.Fatalf("MaxDeletedID = %s after delete, want %s", got, ids[1])
	}

	belowLastLive := StreamID{Ms: 1000, Seq: 2}
	if err := s.SetLastID(belowLastLive, LastIDUpdate{}); err == nil {
		t.Fatalf("SetLastID below last live entry %s succeeded", ids[2])
	}
	tooFew := StreamID{Ms: 2000, Seq: 0}
	if err := s.SetLastID(tooFew, LastIDUpdate{EntriesAdded: 1, HasEntriesAdded: true}); err == nil {
		t.Fatalf("SetLastID with entries-added below stream length succeeded")
	}
	olderDeleted := StreamID{Ms: 900, Seq: 0}
	if err := s.SetLastID(tooFew, LastIDUpdate{MaxDeletedID: olderDeleted, HasMaxDeletedID: true}); err == nil {
		t.Fatalf("SetLastID with regressed max-deleted-id succeeded")
	}
	futureDeleted := StreamID{Ms: 3000, Seq: 0}
	if err := s.SetLastID(tooFew, LastIDUpdate{MaxDeletedID: futureDeleted, HasMaxDeletedID: true}); err == nil {
		t.Fatalf("SetLastID with max-deleted-id beyond new last ID succeeded")
	}
	if s.LastID() != ids[2] || s.EntriesAdded() != 3 || s.MaxDeletedID() != ids[1] {
		t.Fatalf("rejected XSETID changed state: last=%s added=%d maxDeleted=%s",
			s.LastID(), s.EntriesAdded(), s.MaxDeletedID())
	}

	if err := s.SetLastID(tooFew, LastIDUpdate{EntriesAdded: 10, HasEntriesAdded: true, MaxDeletedID: ids[2], HasMaxDeletedID: true}); err != nil {
		t.Fatalf("SetLastID with counters: %v", err)
	}
	if s.LastID() != tooFew || s.EntriesAdded() != 10 || s.MaxDeletedID() != ids[2] {
		t.Fatalf("state after XSETID: last=%s added=%d maxDeleted=%s, want %s 10 %s",
			s.LastID(), s.EntriesAdded(), s.MaxDeletedID(), tooFew, ids[2])
	}

	lowered := StreamID{Ms: 1500, Seq: 0}
	if err := s.SetLastID(lowered, LastIDUpdate{MaxDeletedID: ZeroID, HasMaxDeletedID: true}); err != nil {
		t.Fatalf("SetLastID lowering artificial last ID with zero max-deleted-id: %v", err)
	}
	if s.LastID() != lowered || s.EntriesAdded() != 10 || s.MaxDeletedID() != ids[2] {
		t.Fatalf("state after lowering artificial XSETID: last=%s added=%d maxDeleted=%s, want %s 10 %s",
			s.LastID(), s.EntriesAdded(), s.MaxDeletedID(), lowered, ids[2])
	}
}

func TestAutoClaimJustIDTransfersWithoutIncrementingDeliveryCount(t *testing.T) {
	s, ids := pendingStreamWithIDs(t, 2)
	if _, err := s.ReadGroup("g", "alice", ZeroID, true, 0, false); err != nil {
		t.Fatalf("ReadGroup: %v", err)
	}

	result, ok := s.AutoClaimJustID("g", "bob", 0, ZeroID, 100)
	if !ok {
		t.Fatalf("AutoClaimJustID reported missing group")
	}
	if len(result.Claimed) != 2 {
		t.Fatalf("Claimed = %v, want 2 entries %v", result.Claimed, ids)
	}
	if len(result.Deleted) != 0 {
		t.Fatalf("Deleted = %v, want none", result.Deleted)
	}
	if result.NextID != ZeroID {
		t.Fatalf("NextID = %s, want %s at end of PEL", result.NextID, ZeroID)
	}

	pending := s.Pending("g", ZeroID, MaxID, 10, "")
	if len(pending) != 2 || pending[0].ID != ids[0] || pending[1].ID != ids[1] {
		t.Fatalf("Pending after JUSTID = %v, want %v", pending, ids)
	}
	for _, entry := range pending {
		if entry.ConsumerName != "bob" {
			t.Fatalf("pending %s owner = %q, want bob", entry.ID, entry.ConsumerName)
		}
		if entry.DeliveryCount != 1 {
			t.Fatalf("pending %s delivery count = %d, want 1 after JUSTID", entry.ID, entry.DeliveryCount)
		}
	}

	claimed, ok := s.AutoClaim("g", "carol", 0, ZeroID, 100)
	if !ok {
		t.Fatalf("AutoClaim reported missing group")
	}
	if len(claimed.Claimed) != 2 || claimed.Claimed[0].ID != ids[0] || claimed.Claimed[1].ID != ids[1] {
		t.Fatalf("Claimed = %v, want %v", claimed.Claimed, ids)
	}

	pending = s.Pending("g", ZeroID, MaxID, 10, "")
	if len(pending) != 2 {
		t.Fatalf("Pending after AutoClaim = %v, want 2 entries", pending)
	}
	for _, entry := range pending {
		if entry.ConsumerName != "carol" {
			t.Fatalf("pending %s owner = %q, want carol", entry.ID, entry.ConsumerName)
		}
		if entry.DeliveryCount != 2 {
			t.Fatalf("pending %s delivery count = %d, want 2 after normal AutoClaim", entry.ID, entry.DeliveryCount)
		}
	}
}

func TestAutoClaimPurgesFreshDeletedBeforeIdleAndCountsAgainstCount(t *testing.T) {
	s, ids := pendingStreamWithIDs(t, 3)
	if _, err := s.ReadGroup("g", "alice", ZeroID, true, 0, false); err != nil {
		t.Fatalf("ReadGroup: %v", err)
	}
	if deleted := s.Delete([]StreamID{ids[0]}); deleted != 1 {
		t.Fatalf("Delete = %d, want 1", deleted)
	}
	agePending(s, "g", []StreamID{ids[1]}, 120000)

	result, ok := s.AutoClaim("g", "bob", 60000, ZeroID, 1)
	if !ok {
		t.Fatalf("AutoClaim reported missing group")
	}
	if len(result.Claimed) != 0 {
		t.Fatalf("Claimed = %v, want none", result.Claimed)
	}
	if len(result.Deleted) != 1 || result.Deleted[0] != ids[0] {
		t.Fatalf("Deleted = %v, want [%s]", result.Deleted, ids[0])
	}
	if result.NextID != ids[1] {
		t.Fatalf("NextID = %s, want next unscanned PEL id %s", result.NextID, ids[1])
	}

	s.mu.Lock()
	_, pelContainsDeleted := s.cgroups["g"].Pel[ids[0]]
	s.mu.Unlock()
	if pelContainsDeleted {
		t.Fatalf("PEL still contains deleted entry %s after AutoClaim purge", ids[0])
	}

	pending := s.Pending("g", ZeroID, MaxID, 10, "alice")
	if len(pending) != 2 || pending[0].ID != ids[1] || pending[1].ID != ids[2] {
		t.Fatalf("alice Pending = %v, want %s and %s", pending, ids[1], ids[2])
	}

	second, ok := s.AutoClaim("g", "bob", 60000, result.NextID, 100)
	if !ok {
		t.Fatalf("second AutoClaim reported missing group")
	}
	if len(second.Claimed) != 1 || second.Claimed[0].ID != ids[1] {
		t.Fatalf("second AutoClaim Claimed = %v, want [%s]", second.Claimed, ids[1])
	}
	if len(second.Deleted) != 0 {
		t.Fatalf("second AutoClaim Deleted = %v, want none", second.Deleted)
	}
	if second.NextID != ZeroID {
		t.Fatalf("second AutoClaim NextID = %s, want %s at end of PEL", second.NextID, ZeroID)
	}
}

func TestAutoClaimExclusiveStartSkipsBoundID(t *testing.T) {
	s, ids := pendingStreamWithIDs(t, 3)
	if _, err := s.ReadGroup("g", "alice", ZeroID, true, 0, false); err != nil {
		t.Fatalf("ReadGroup: %v", err)
	}

	result, ok := s.AutoClaimExclusive("g", "bob", 0, ids[0], 100)
	if !ok {
		t.Fatalf("AutoClaimExclusive reported missing group")
	}
	if len(result.Claimed) != 2 || result.Claimed[0].ID != ids[1] || result.Claimed[1].ID != ids[2] {
		t.Fatalf("Claimed = %v, want %s and %s", result.Claimed, ids[1], ids[2])
	}
	if len(result.Deleted) != 0 {
		t.Fatalf("Deleted = %v, want none", result.Deleted)
	}
	if result.NextID != ZeroID {
		t.Fatalf("NextID = %s, want %s at end of PEL", result.NextID, ZeroID)
	}

	pending := s.Pending("g", ZeroID, MaxID, 10, "alice")
	if len(pending) != 1 || pending[0].ID != ids[0] {
		t.Fatalf("alice Pending = %v, want only %s", pending, ids[0])
	}
}

func TestAutoClaimNegativeMinIdleTreatedAsZero(t *testing.T) {
	s, ids := pendingStreamWithIDs(t, 2)
	if _, err := s.ReadGroup("g", "alice", ZeroID, true, 0, false); err != nil {
		t.Fatalf("ReadGroup: %v", err)
	}

	result, ok := s.AutoClaim("g", "bob", -60000, ZeroID, 100)
	if !ok {
		t.Fatalf("AutoClaim reported missing group")
	}
	if len(result.Claimed) != len(ids) {
		t.Fatalf("Claimed = %v, want %d entries %v", result.Claimed, len(ids), ids)
	}
	for i, id := range ids {
		if result.Claimed[i].ID != id {
			t.Fatalf("Claimed[%d] = %s, want %s", i, result.Claimed[i].ID, id)
		}
	}
	if result.NextID != ZeroID {
		t.Fatalf("NextID = %s, want %s at end of PEL", result.NextID, ZeroID)
	}
	if len(result.Deleted) != 0 {
		t.Fatalf("Deleted = %v, want none", result.Deleted)
	}

	pending := s.Pending("g", ZeroID, MaxID, 10, "")
	if len(pending) != 2 {
		t.Fatalf("Pending = %v, want 2 entries still pending", pending)
	}
	for _, entry := range pending {
		if entry.ConsumerName != "bob" {
			t.Fatalf("pending %s owner = %q, want bob", entry.ID, entry.ConsumerName)
		}
		if entry.DeliveryCount != 2 {
			t.Fatalf("pending %s delivery count = %d, want 2", entry.ID, entry.DeliveryCount)
		}
	}
}

func TestAutoClaimScanLimitStopsAfterTenTimesCount(t *testing.T) {
	s, ids := pendingStreamWithIDs(t, 25)
	if _, err := s.ReadGroup("g", "alice", ZeroID, true, 0, false); err != nil {
		t.Fatalf("ReadGroup: %v", err)
	}
	agePending(s, "g", ids[15:], 120000)

	first, ok := s.AutoClaim("g", "bob", 60000, ZeroID, 1)
	if !ok {
		t.Fatalf("AutoClaim reported missing group")
	}
	if len(first.Claimed) != 0 {
		t.Fatalf("first AutoClaim Claimed = %v, want none within scan limit", first.Claimed)
	}
	if len(first.Deleted) != 0 {
		t.Fatalf("first AutoClaim Deleted = %v, want none", first.Deleted)
	}
	if first.NextID != ids[10] {
		t.Fatalf("first NextID = %s, want 11th PEL entry %s", first.NextID, ids[10])
	}

	second, ok := s.AutoClaim("g", "bob", 60000, first.NextID, 100)
	if !ok {
		t.Fatalf("AutoClaim reported missing group")
	}
	if len(second.Claimed) != 10 {
		t.Fatalf("second AutoClaim Claimed = %v, want 10 aged entries %v", second.Claimed, ids[15:])
	}
	for i, id := range ids[15:] {
		if second.Claimed[i].ID != id {
			t.Fatalf("second Claimed[%d] = %s, want %s", i, second.Claimed[i].ID, id)
		}
	}
	if second.NextID != ZeroID {
		t.Fatalf("second NextID = %s, want %s at end of PEL", second.NextID, ZeroID)
	}
	if len(second.Deleted) != 0 {
		t.Fatalf("second AutoClaim Deleted = %v, want none", second.Deleted)
	}
}
