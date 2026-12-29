package stream

import (
	"slices"
	"time"
)

type AutoClaimResult struct {
	NextID  StreamID
	Claimed []StreamEntry
	Deleted []StreamID
}

type autoClaimOptions struct {
	minIdleMs int64
	start     StreamID
	exclusive bool
	count     int64
	justID    bool
}

func (s *Stream) AutoClaim(groupName, consumerName string, minIdleMs int64, start StreamID, count int64) (AutoClaimResult, bool) {
	return s.autoClaim(groupName, consumerName, autoClaimOptions{minIdleMs: minIdleMs, start: start, count: count})
}

func (s *Stream) AutoClaimJustID(groupName, consumerName string, minIdleMs int64, start StreamID, count int64) (AutoClaimResult, bool) {
	return s.autoClaim(groupName, consumerName, autoClaimOptions{minIdleMs: minIdleMs, start: start, count: count, justID: true})
}

func (s *Stream) AutoClaimExclusive(groupName, consumerName string, minIdleMs int64, start StreamID, count int64) (AutoClaimResult, bool) {
	return s.autoClaim(groupName, consumerName, autoClaimOptions{minIdleMs: minIdleMs, start: start, exclusive: true, count: count})
}

func (s *Stream) AutoClaimJustIDExclusive(groupName, consumerName string, minIdleMs int64, start StreamID, count int64) (AutoClaimResult, bool) {
	return s.autoClaim(groupName, consumerName, autoClaimOptions{minIdleMs: minIdleMs, start: start, exclusive: true, count: count, justID: true})
}

func (s *Stream) autoClaim(groupName, consumerName string, opts autoClaimOptions) (AutoClaimResult, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	cg, exists := s.cgroups[groupName]
	if !exists {
		return AutoClaimResult{}, false
	}
	if opts.minIdleMs < 0 {
		opts.minIdleMs = 0
	}
	cg.GetOrCreateConsumer(consumerName)

	candidates := pendingCandidates(cg.Pel, opts.start, opts.exclusive)
	scanLimit := pendingScanLimit(len(candidates), opts.count)

	now := time.Now().UnixMilli()
	result := AutoClaimResult{}
	var settled int64
	nextIndex := int(scanLimit)
	for i := range int(scanLimit) {
		id := candidates[i]
		nack, pending := cg.Pel[id]
		if !pending {
			continue
		}
		if rec, live := s.findLiveRecordLocked(id); !live {
			cg.Ack(id)
			result.Deleted = append(result.Deleted, id)
			settled++
		} else if now-nack.DeliveryTime >= opts.minIdleMs {
			result.Claimed = append(result.Claimed, s.claimLivePendingLocked(cg, consumerName, id, rec, nack, opts))
			settled++
		}
		if opts.count > 0 && settled >= opts.count {
			nextIndex = i + 1
			break
		}
	}
	if nextIndex < len(candidates) {
		result.NextID = candidates[nextIndex]
	}
	return result, true
}

func pendingCandidates(pel map[StreamID]*NackEntry, start StreamID, exclusive bool) []StreamID {
	pendingIDs := sortedPendingIDs(pel)
	candidates := make([]StreamID, 0, len(pendingIDs))
	for _, id := range pendingIDs {
		if exclusive {
			if id.Compare(start) > 0 {
				candidates = append(candidates, id)
			}
		} else if id.Compare(start) >= 0 {
			candidates = append(candidates, id)
		}
	}
	return candidates
}

func pendingScanLimit(candidateCount int, count int64) int64 {
	scanLimit := int64(candidateCount)
	if count > 0 && count <= scanLimit/10 {
		scanLimit = count * 10
	}
	return scanLimit
}

func (s *Stream) claimLivePendingLocked(cg *ConsumerGroup, consumerName string, id StreamID, rec *EntryRecord, nack *NackEntry, opts autoClaimOptions) StreamEntry {
	previousCount := nack.DeliveryCount
	entry := s.unpackEntry(*rec)
	cg.AddPending(consumerName, id)
	if opts.justID {
		nack.DeliveryCount = previousCount
	}
	return entry
}

func (s *Stream) findLiveRecordLocked(id StreamID) (*EntryRecord, bool) {
	for chunk := s.head; chunk != nil; chunk = chunk.next {
		n := len(chunk.entries)
		if n == 0 {
			continue
		}
		if chunk.entries[n-1].ID.Compare(id) < 0 {
			continue
		}
		index, found := slices.BinarySearchFunc(chunk.entries, id, func(rec EntryRecord, target StreamID) int {
			return rec.ID.Compare(target)
		})
		if !found || chunk.entries[index].Deleted {
			return nil, false
		}
		return &chunk.entries[index], true
	}
	return nil, false
}
