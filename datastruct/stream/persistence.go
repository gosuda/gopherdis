package stream

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
)

var ErrInvalidSnapshot = errors.New("stream: invalid snapshot")

type EntrySnapshot struct {
	ID      StreamID
	Fields  []string
	Values  [][]byte
	Deleted bool
}

type PendingSnapshot struct {
	ID             StreamID
	ConsumerName   string
	DeliveryTimeMs int64
	DeliveryCount  int
}

type ConsumerSnapshot struct {
	Name       string
	SeenTimeMs int64
	PendingIDs []StreamID
}

type GroupSnapshot struct {
	Name            string
	LastDeliveredID StreamID
	Pending         []PendingSnapshot
	Consumers       []ConsumerSnapshot
}

type Snapshot struct {
	Entries      []EntrySnapshot
	Length       int64
	LastID       StreamID
	Groups       []GroupSnapshot
	EntriesAdded int64
	MaxDeletedID StreamID
}

func (s *Stream) Snapshot() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()

	snap := Snapshot{Length: s.length, LastID: s.lastID, EntriesAdded: s.entriesAdded, MaxDeletedID: s.maxDeletedID}
	for chunk := s.head; chunk != nil; chunk = chunk.next {
		for _, rec := range chunk.entries {
			entry := s.unpackEntry(rec)
			snap.Entries = append(snap.Entries, EntrySnapshot{
				ID:      entry.ID,
				Fields:  entry.Fields,
				Values:  entry.Values,
				Deleted: rec.Deleted,
			})
		}
	}

	groupNames := make([]string, 0, len(s.cgroups))
	for name := range s.cgroups {
		groupNames = append(groupNames, name)
	}
	slices.Sort(groupNames)
	for _, name := range groupNames {
		snap.Groups = append(snap.Groups, snapshotGroup(s.cgroups[name]))
	}
	return snap
}

func snapshotGroup(cg *ConsumerGroup) GroupSnapshot {
	group := GroupSnapshot{Name: cg.Name, LastDeliveredID: cg.LastDeliveredID}

	pendingIDs := sortedPendingIDs(cg.Pel)
	for _, id := range pendingIDs {
		nack := cg.Pel[id]
		group.Pending = append(group.Pending, PendingSnapshot{
			ID:             id,
			ConsumerName:   nack.ConsumerName,
			DeliveryTimeMs: nack.DeliveryTime,
			DeliveryCount:  nack.DeliveryCount,
		})
	}

	consumerNames := make([]string, 0, len(cg.Consumers))
	for name := range cg.Consumers {
		consumerNames = append(consumerNames, name)
	}
	slices.Sort(consumerNames)
	for _, name := range consumerNames {
		consumer := cg.Consumers[name]
		group.Consumers = append(group.Consumers, ConsumerSnapshot{
			Name:       name,
			SeenTimeMs: consumer.ActiveTime,
			PendingIDs: sortedPendingIDs(consumer.Pel),
		})
	}
	return group
}

func sortedPendingIDs(pel map[StreamID]*NackEntry) []StreamID {
	ids := make([]StreamID, 0, len(pel))
	for id := range pel {
		ids = append(ids, id)
	}
	slices.SortFunc(ids, func(a, b StreamID) int {
		if c := cmp.Compare(a.Ms, b.Ms); c != 0 {
			return c
		}
		return cmp.Compare(a.Seq, b.Seq)
	})
	return ids
}

func (s *Stream) RestoreSnapshot(snap Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.isPristineLocked() {
		return fmt.Errorf("%w: stream is not empty", ErrInvalidSnapshot)
	}
	if err := validateSnapshot(snap); err != nil {
		return err
	}

	restored := NewStream()
	for _, entry := range snap.Entries {
		if err := restored.appendRestoredEntry(entry); err != nil {
			return err
		}
	}
	restored.length = snap.Length
	restored.lastID = snap.LastID
	restored.entriesAdded = snap.EntriesAdded
	if snap.EntriesAdded == 0 && snap.Length > 0 {
		restored.entriesAdded = int64(len(snap.Entries))
	}
	if snap.MaxDeletedID == ZeroID {
		for _, entry := range snap.Entries {
			if entry.Deleted && entry.ID.Compare(restored.maxDeletedID) > 0 {
				restored.maxDeletedID = entry.ID
			}
		}
	} else {
		restored.maxDeletedID = snap.MaxDeletedID
	}
	if len(snap.Entries) > 0 {
		restored.firstID = snap.Entries[0].ID
	}
	for _, group := range snap.Groups {
		restored.cgroups[group.Name] = restoreGroup(group)
	}

	s.head = restored.head
	s.tail = restored.tail
	s.length = restored.length
	s.lastID = restored.lastID
	s.firstID = restored.firstID
	s.entriesAdded = restored.entriesAdded
	s.maxDeletedID = restored.maxDeletedID
	s.fields = restored.fields
	s.fieldMap = restored.fieldMap
	s.cgroups = restored.cgroups
	return nil
}

func (s *Stream) isPristineLocked() bool {
	return s.head == nil && s.tail == nil && s.length == 0 && s.lastID == ZeroID &&
		len(s.fields) == 0 && len(s.cgroups) == 0
}

func (s *Stream) appendRestoredEntry(entry EntrySnapshot) error {
	fieldIDs := make([]uint16, len(entry.Fields))
	for i, name := range entry.Fields {
		fieldIDs[i] = s.internField(name)
	}

	if s.tail == nil {
		chunk := NewChunk()
		s.head = chunk
		s.tail = chunk
		s.firstID = entry.ID
	}

	ok, err := s.tail.Append(entry.ID, fieldIDs, entry.Values)
	if err != nil {
		return fmt.Errorf("%w: entry %s: %v", ErrInvalidSnapshot, entry.ID, err)
	}
	if !ok {
		newChunk := NewChunk()
		s.tail.next = newChunk
		newChunk.prev = s.tail
		s.tail = newChunk
		ok, err = s.tail.Append(entry.ID, fieldIDs, entry.Values)
		if err != nil {
			return fmt.Errorf("%w: entry %s: %v", ErrInvalidSnapshot, entry.ID, err)
		}
		if !ok {
			return fmt.Errorf("%w: entry %s does not fit a chunk", ErrInvalidSnapshot, entry.ID)
		}
	}

	if entry.Deleted {
		rec := &s.tail.entries[len(s.tail.entries)-1]
		rec.Deleted = true
		s.tail.deletedCount++
	}
	return nil
}

func restoreGroup(group GroupSnapshot) *ConsumerGroup {
	cg := NewConsumerGroup(group.Name, group.LastDeliveredID)
	for _, consumer := range group.Consumers {
		cg.Consumers[consumer.Name] = &Consumer{
			Name:       consumer.Name,
			ActiveTime: consumer.SeenTimeMs,
			Pel:        make(map[StreamID]*NackEntry),
		}
	}
	for _, pending := range group.Pending {
		nack := &NackEntry{
			ID:            pending.ID,
			ConsumerName:  pending.ConsumerName,
			DeliveryTime:  pending.DeliveryTimeMs,
			DeliveryCount: pending.DeliveryCount,
		}
		cg.Pel[pending.ID] = nack
		cg.Consumers[pending.ConsumerName].Pel[pending.ID] = nack
	}
	return cg
}

func validateSnapshot(snap Snapshot) error {
	if snap.Length < 0 {
		return fmt.Errorf("%w: length %d", ErrInvalidSnapshot, snap.Length)
	}
	if snap.EntriesAdded < 0 {
		return fmt.Errorf("%w: entries added %d", ErrInvalidSnapshot, snap.EntriesAdded)
	}
	if snap.EntriesAdded != 0 && snap.EntriesAdded < snap.Length {
		return fmt.Errorf("%w: entries added %d is less than length %d", ErrInvalidSnapshot, snap.EntriesAdded, snap.Length)
	}
	visible, err := validateSnapshotEntries(snap.Entries)
	if err != nil {
		return err
	}
	if visible != snap.Length {
		return fmt.Errorf("%w: length %d counts %d visible entries", ErrInvalidSnapshot, snap.Length, visible)
	}
	if len(snap.Entries) > 0 && snap.LastID.Compare(snap.Entries[len(snap.Entries)-1].ID) < 0 {
		return fmt.Errorf("%w: last ID %s precedes last entry %s", ErrInvalidSnapshot, snap.LastID, snap.Entries[len(snap.Entries)-1].ID)
	}

	seenGroups := make(map[string]struct{}, len(snap.Groups))
	for _, group := range snap.Groups {
		if _, dup := seenGroups[group.Name]; dup {
			return fmt.Errorf("%w: duplicate group %q", ErrInvalidSnapshot, group.Name)
		}
		seenGroups[group.Name] = struct{}{}
		if err := validateSnapshotGroup(group); err != nil {
			return err
		}
	}
	return nil
}

func validateSnapshotEntries(entries []EntrySnapshot) (int64, error) {
	var visible int64
	for i, entry := range entries {
		if len(entry.Fields) != len(entry.Values) {
			return 0, fmt.Errorf("%w: entry %s has %d fields and %d values", ErrInvalidSnapshot, entry.ID, len(entry.Fields), len(entry.Values))
		}
		if i > 0 && entry.ID.Compare(entries[i-1].ID) <= 0 {
			return 0, fmt.Errorf("%w: entry %s does not follow %s", ErrInvalidSnapshot, entry.ID, entries[i-1].ID)
		}
		if !entry.Deleted {
			visible++
		}
	}
	return visible, nil
}

func validateSnapshotGroup(group GroupSnapshot) error {
	consumerIDs, err := snapshotConsumerIDs(group)
	if err != nil {
		return err
	}

	pendingByID := make(map[StreamID]PendingSnapshot, len(group.Pending))
	for _, pending := range group.Pending {
		if err := validateSnapshotPending(group.Name, pending, consumerIDs, pendingByID); err != nil {
			return err
		}
		pendingByID[pending.ID] = pending
	}

	for _, consumer := range group.Consumers {
		for _, id := range consumer.PendingIDs {
			pending, ok := pendingByID[id]
			if !ok {
				return fmt.Errorf("%w: group %q consumer %q lists unknown pending %s", ErrInvalidSnapshot, group.Name, consumer.Name, id)
			}
			if pending.ConsumerName != consumer.Name {
				return fmt.Errorf("%w: group %q pending %s owned by %q but listed by %q", ErrInvalidSnapshot, group.Name, id, pending.ConsumerName, consumer.Name)
			}
		}
	}
	return nil
}

func snapshotConsumerIDs(group GroupSnapshot) (map[string]map[StreamID]struct{}, error) {
	consumerIDs := make(map[string]map[StreamID]struct{}, len(group.Consumers))
	for _, consumer := range group.Consumers {
		if _, dup := consumerIDs[consumer.Name]; dup {
			return nil, fmt.Errorf("%w: group %q duplicate consumer %q", ErrInvalidSnapshot, group.Name, consumer.Name)
		}
		ids := make(map[StreamID]struct{}, len(consumer.PendingIDs))
		for _, id := range consumer.PendingIDs {
			if _, dup := ids[id]; dup {
				return nil, fmt.Errorf("%w: group %q consumer %q duplicate pending %s", ErrInvalidSnapshot, group.Name, consumer.Name, id)
			}
			ids[id] = struct{}{}
		}
		consumerIDs[consumer.Name] = ids
	}
	return consumerIDs, nil
}

func validateSnapshotPending(groupName string, pending PendingSnapshot, consumerIDs map[string]map[StreamID]struct{}, pendingByID map[StreamID]PendingSnapshot) error {
	if _, dup := pendingByID[pending.ID]; dup {
		return fmt.Errorf("%w: group %q duplicate pending %s", ErrInvalidSnapshot, groupName, pending.ID)
	}
	if pending.DeliveryCount < 0 {
		return fmt.Errorf("%w: group %q pending %s delivery count %d", ErrInvalidSnapshot, groupName, pending.ID, pending.DeliveryCount)
	}
	ownerIDs, ok := consumerIDs[pending.ConsumerName]
	if !ok {
		return fmt.Errorf("%w: group %q pending %s references unknown consumer %q", ErrInvalidSnapshot, groupName, pending.ID, pending.ConsumerName)
	}
	if _, listed := ownerIDs[pending.ID]; !listed {
		return fmt.Errorf("%w: group %q pending %s not listed by consumer %q", ErrInvalidSnapshot, groupName, pending.ID, pending.ConsumerName)
	}
	return nil
}
