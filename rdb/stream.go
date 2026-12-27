package rdb

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"strconv"

	"github.com/gosuda/gopherdis/datastruct/stream"
	"github.com/gosuda/gopherdis/object"
)

const (
	streamItemFlagDeleted    = 1
	streamItemFlagSameFields = 2
)

type preparedStream struct {
	nodeKeys     [][]byte
	blobs        [][]byte
	length       uint64
	lastID       stream.StreamID
	firstID      stream.StreamID
	entriesAdded int64
	maxDeletedID stream.StreamID
	extended     bool
	groups       []stream.GroupSnapshot
}

func prepareStreamPayload(st *stream.Stream) (*preparedStream, error) {
	snap := st.Snapshot()
	prepared := &preparedStream{length: uint64(snap.Length), lastID: snap.LastID, groups: snap.Groups}
	derivedMaxDeletedID := stream.ZeroID
	var visible int64
	for _, entry := range snap.Entries {
		if len(entry.Fields) != len(entry.Values) {
			return nil, fmt.Errorf("rdb: stream entry %s has %d fields and %d values", entry.ID, len(entry.Fields), len(entry.Values))
		}
		blob, err := buildStreamListpack(entry)
		if err != nil {
			return nil, err
		}
		prepared.nodeKeys = append(prepared.nodeKeys, encodeStreamNodeKey(entry.ID))
		prepared.blobs = append(prepared.blobs, blob)
		if entry.Deleted {
			if entry.ID.Compare(derivedMaxDeletedID) > 0 {
				derivedMaxDeletedID = entry.ID
			}
			continue
		}
		if visible == 0 {
			prepared.firstID = entry.ID
		}
		visible++
	}
	if visible != snap.Length {
		return nil, fmt.Errorf("rdb: stream has %d visible entries but length %d", visible, snap.Length)
	}
	prepared.entriesAdded = snap.EntriesAdded
	prepared.maxDeletedID = snap.MaxDeletedID
	prepared.extended = snap.EntriesAdded != int64(len(snap.Entries)) || snap.MaxDeletedID != derivedMaxDeletedID
	return prepared, nil
}

func writePreparedStream(enc *Encoder, prepared *preparedStream) error {
	if err := enc.WriteLen(uint64(len(prepared.blobs))); err != nil {
		return err
	}
	for i := range prepared.blobs {
		if err := enc.WriteString(prepared.nodeKeys[i]); err != nil {
			return err
		}
		if err := enc.WriteString(prepared.blobs[i]); err != nil {
			return err
		}
	}
	if err := enc.WriteLen(prepared.length); err != nil {
		return err
	}
	if err := enc.WriteLen(prepared.lastID.Ms); err != nil {
		return err
	}
	if err := enc.WriteLen(prepared.lastID.Seq); err != nil {
		return err
	}
	if prepared.extended {
		if err := enc.WriteLen(prepared.firstID.Ms); err != nil {
			return err
		}
		if err := enc.WriteLen(prepared.firstID.Seq); err != nil {
			return err
		}
		if err := enc.WriteLen(prepared.maxDeletedID.Ms); err != nil {
			return err
		}
		if err := enc.WriteLen(prepared.maxDeletedID.Seq); err != nil {
			return err
		}
		if err := enc.WriteLen(uint64(prepared.entriesAdded)); err != nil {
			return err
		}
	}
	if err := enc.WriteLen(uint64(len(prepared.groups))); err != nil {
		return err
	}
	for _, group := range prepared.groups {
		if err := writeStreamGroup(enc, group, prepared.extended); err != nil {
			return err
		}
	}
	return nil
}

func writeStreamGroup(enc *Encoder, group stream.GroupSnapshot, extended bool) error {
	if err := enc.WriteString([]byte(group.Name)); err != nil {
		return err
	}
	if err := enc.WriteLen(group.LastDeliveredID.Ms); err != nil {
		return err
	}
	if err := enc.WriteLen(group.LastDeliveredID.Seq); err != nil {
		return err
	}
	if extended {
		if err := enc.WriteLen(math.MaxUint64); err != nil {
			return err
		}
	}
	if err := enc.WriteLen(uint64(len(group.Pending))); err != nil {
		return err
	}
	for _, pel := range group.Pending {
		if err := enc.writeRaw(encodeStreamNodeKey(pel.ID)); err != nil {
			return err
		}
		if err := writeStreamTimeMs(enc, pel.DeliveryTimeMs); err != nil {
			return err
		}
		if err := enc.WriteLen(uint64(pel.DeliveryCount)); err != nil {
			return err
		}
	}
	if err := enc.WriteLen(uint64(len(group.Consumers))); err != nil {
		return err
	}
	for _, consumer := range group.Consumers {
		if err := enc.WriteString([]byte(consumer.Name)); err != nil {
			return err
		}
		if err := writeStreamTimeMs(enc, consumer.SeenTimeMs); err != nil {
			return err
		}
		if err := enc.WriteLen(uint64(len(consumer.PendingIDs))); err != nil {
			return err
		}
		for _, id := range consumer.PendingIDs {
			if err := enc.writeRaw(encodeStreamNodeKey(id)); err != nil {
				return err
			}
		}
	}
	return nil
}

func writeStreamTimeMs(enc *Encoder, ms int64) error {
	var timeBuf [8]byte
	binary.LittleEndian.PutUint64(timeBuf[:], uint64(ms))
	return enc.writeRaw(timeBuf[:])
}

func encodeStreamNodeKey(id stream.StreamID) []byte {
	key := make([]byte, 16)
	binary.BigEndian.PutUint64(key[:8], id.Ms)
	binary.BigEndian.PutUint64(key[8:], id.Seq)
	return key
}

func decodeStreamNodeKey(key []byte) (stream.StreamID, error) {
	if len(key) != 16 {
		return stream.ZeroID, fmt.Errorf("%w: stream node key length %d", ErrCorruptedRDB, len(key))
	}
	return stream.StreamID{Ms: binary.BigEndian.Uint64(key[:8]), Seq: binary.BigEndian.Uint64(key[8:])}, nil
}

func (dec *Decoder) readStreamLen() (uint64, error) {
	length, isEncoded, _, err := dec.ReadLen()
	if err != nil {
		return 0, err
	}
	if isEncoded {
		return 0, ErrCorruptedRDB
	}
	return length, nil
}

func (dec *Decoder) readStreamTimeMs() (int64, error) {
	var buf [8]byte
	if err := dec.readFull(buf[:]); err != nil {
		return 0, err
	}
	return int64(binary.LittleEndian.Uint64(buf[:])), nil
}

func (dec *Decoder) readStreamObject(extended bool) (*object.Robj, error) {
	nodeCount, err := dec.readStreamLen()
	if err != nil {
		return nil, err
	}

	var entries []stream.EntrySnapshot
	for range nodeCount {
		nodeKey, err := dec.ReadString()
		if err != nil {
			return nil, err
		}
		masterID, err := decodeStreamNodeKey(nodeKey)
		if err != nil {
			return nil, err
		}
		blob, err := dec.ReadString()
		if err != nil {
			return nil, err
		}
		parsedEntries, err := parseStreamListpack(blob, masterID)
		if err != nil {
			return nil, err
		}
		for _, entry := range parsedEntries {
			entries = append(entries, stream.EntrySnapshot{ID: entry.ID, Fields: entry.Fields, Values: entry.Values, Deleted: entry.Deleted})
		}
	}

	visibleLen, err := dec.readStreamLen()
	if err != nil {
		return nil, err
	}
	if visibleLen > math.MaxInt64 {
		return nil, fmt.Errorf("%w: stream visible length %d exceeds maximum int64", ErrCorruptedRDB, visibleLen)
	}

	var maxDeletedID stream.StreamID
	entriesAdded := int64(len(entries))
	lastMs, err := dec.readStreamLen()
	if err != nil {
		return nil, err
	}
	lastSeq, err := dec.readStreamLen()
	if err != nil {
		return nil, err
	}
	lastID := stream.StreamID{Ms: lastMs, Seq: lastSeq}

	if extended {
		if _, err := dec.readStreamLen(); err != nil {
			return nil, err
		}
		if _, err := dec.readStreamLen(); err != nil {
			return nil, err
		}
		if maxDeletedID.Ms, err = dec.readStreamLen(); err != nil {
			return nil, err
		}
		if maxDeletedID.Seq, err = dec.readStreamLen(); err != nil {
			return nil, err
		}
		entriesAddedRaw, err := dec.readStreamLen()
		if err != nil {
			return nil, err
		}
		if entriesAddedRaw > math.MaxInt64 {
			return nil, fmt.Errorf("%w: stream entries added %d exceeds maximum int64", ErrCorruptedRDB, entriesAddedRaw)
		}
		if entriesAddedRaw < visibleLen {
			return nil, fmt.Errorf("%w: stream entries added %d below visible length %d", ErrCorruptedRDB, entriesAddedRaw, visibleLen)
		}
		entriesAdded = int64(entriesAddedRaw)
	}

	groups, err := dec.readStreamGroups(extended)
	if err != nil {
		return nil, err
	}
	st := stream.NewStream()
	snap := stream.Snapshot{Entries: entries, Length: int64(visibleLen), LastID: lastID, Groups: groups, EntriesAdded: entriesAdded, MaxDeletedID: maxDeletedID}
	if err := st.RestoreSnapshot(snap); err != nil {
		return nil, fmt.Errorf("%w: stream snapshot: %v", ErrCorruptedRDB, err)
	}

	return &object.Robj{Type: object.OBJ_STREAM, Encoding: object.OBJ_ENCODING_STREAM, Ptr: st}, nil
}

func (dec *Decoder) readStreamGroups(extended bool) ([]stream.GroupSnapshot, error) {
	groupCount, err := dec.readStreamLen()
	if err != nil {
		return nil, err
	}
	groups := make([]stream.GroupSnapshot, 0, min(groupCount, 1024))
	for range groupCount {
		group, err := dec.readStreamGroup(extended)
		if err != nil {
			return nil, err
		}
		groups = append(groups, group)
	}
	return groups, nil
}

func (dec *Decoder) readStreamGroup(extended bool) (stream.GroupSnapshot, error) {
	nameBytes, err := dec.ReadString()
	if err != nil {
		return stream.GroupSnapshot{}, err
	}
	group := stream.GroupSnapshot{Name: string(nameBytes)}
	if group.LastDeliveredID.Ms, err = dec.readStreamLen(); err != nil {
		return stream.GroupSnapshot{}, err
	}
	if group.LastDeliveredID.Seq, err = dec.readStreamLen(); err != nil {
		return stream.GroupSnapshot{}, err
	}
	if extended {
		if _, err := dec.readStreamLen(); err != nil {
			return stream.GroupSnapshot{}, err
		}
	}

	pelCount, err := dec.readStreamLen()
	if err != nil {
		return stream.GroupSnapshot{}, err
	}
	for range pelCount {
		var idBytes [16]byte
		if err := dec.readFull(idBytes[:]); err != nil {
			return stream.GroupSnapshot{}, err
		}
		id, err := decodeStreamNodeKey(idBytes[:])
		if err != nil {
			return stream.GroupSnapshot{}, err
		}
		deliveryTimeMs, err := dec.readStreamTimeMs()
		if err != nil {
			return stream.GroupSnapshot{}, err
		}
		deliveryCount, err := dec.readStreamLen()
		if err != nil {
			return stream.GroupSnapshot{}, err
		}
		if deliveryCount > math.MaxInt {
			return stream.GroupSnapshot{}, fmt.Errorf("%w: stream delivery count %d exceeds maximum int", ErrCorruptedRDB, deliveryCount)
		}
		group.Pending = append(group.Pending, stream.PendingSnapshot{ID: id, DeliveryTimeMs: deliveryTimeMs, DeliveryCount: int(deliveryCount)})
	}

	consumerCount, err := dec.readStreamLen()
	if err != nil {
		return stream.GroupSnapshot{}, err
	}
	for range consumerCount {
		consumer, err := dec.readStreamConsumer()
		if err != nil {
			return stream.GroupSnapshot{}, err
		}
		group.Consumers = append(group.Consumers, consumer)
	}
	pendingIndex := make(map[stream.StreamID]int, len(group.Pending))
	for i := range group.Pending {
		pendingIndex[group.Pending[i].ID] = i
	}
	ownerByID := make(map[stream.StreamID]string, len(group.Pending))
	for _, consumer := range group.Consumers {
		for _, id := range consumer.PendingIDs {
			if _, ok := pendingIndex[id]; !ok {
				return stream.GroupSnapshot{}, ErrCorruptedRDB
			}
			if _, owned := ownerByID[id]; owned {
				return stream.GroupSnapshot{}, ErrCorruptedRDB
			}
			ownerByID[id] = consumer.Name
		}
	}
	for i := range group.Pending {
		id := group.Pending[i].ID
		owner, ok := ownerByID[id]
		if !ok {
			return stream.GroupSnapshot{}, ErrCorruptedRDB
		}
		group.Pending[i].ConsumerName = owner
	}
	return group, nil
}

func (dec *Decoder) readStreamConsumer() (stream.ConsumerSnapshot, error) {
	nameBytes, err := dec.ReadString()
	if err != nil {
		return stream.ConsumerSnapshot{}, err
	}
	seenTimeMs, err := dec.readStreamTimeMs()
	if err != nil {
		return stream.ConsumerSnapshot{}, err
	}
	consumer := stream.ConsumerSnapshot{Name: string(nameBytes), SeenTimeMs: seenTimeMs}
	pelCount, err := dec.readStreamLen()
	if err != nil {
		return stream.ConsumerSnapshot{}, err
	}
	for range pelCount {
		var idBytes [16]byte
		if err := dec.readFull(idBytes[:]); err != nil {
			return stream.ConsumerSnapshot{}, err
		}
		id, err := decodeStreamNodeKey(idBytes[:])
		if err != nil {
			return stream.ConsumerSnapshot{}, err
		}
		consumer.PendingIDs = append(consumer.PendingIDs, id)
	}
	return consumer, nil
}

type lpEntry struct {
	data   []byte
	intVal int64
	isInt  bool
}

type lpBuilder struct {
	buf []byte
	n   int
}

func newLpBuilder() *lpBuilder {
	return &lpBuilder{buf: make([]byte, 6)}
}

func lpBacklenSize(length int) int {
	switch {
	case length <= 127:
		return 1
	case length < 16384:
		return 2
	case length < 2097152:
		return 3
	case length < 268435456:
		return 4
	default:
		return 5
	}
}

func lpEncodeBacklen(length int) []byte {
	out := make([]byte, lpBacklenSize(length))
	switch len(out) {
	case 1:
		out[0] = byte(length)
	case 2:
		out[0] = byte(length >> 7)
		out[1] = byte(length&127) | 0x80
	case 3:
		out[0] = byte(length >> 14)
		out[1] = byte((length>>7)&127) | 0x80
		out[2] = byte(length&127) | 0x80
	case 4:
		out[0] = byte(length >> 21)
		out[1] = byte((length>>14)&127) | 0x80
		out[2] = byte((length>>7)&127) | 0x80
		out[3] = byte(length&127) | 0x80
	default:
		out[0] = byte(length >> 28)
		out[1] = byte((length>>21)&127) | 0x80
		out[2] = byte((length>>14)&127) | 0x80
		out[3] = byte((length>>7)&127) | 0x80
		out[4] = byte(length&127) | 0x80
	}
	return out
}

func (b *lpBuilder) appendEncoded(enc []byte) {
	b.buf = append(b.buf, enc...)
	b.buf = append(b.buf, lpEncodeBacklen(len(enc))...)
	b.n++
}

func (b *lpBuilder) appendString(data []byte) {
	switch {
	case len(data) <= 63:
		enc := make([]byte, 0, len(data)+1)
		enc = append(enc, byte(0x80|len(data)))
		enc = append(enc, data...)
		b.appendEncoded(enc)
	case len(data) <= 4095:
		enc := make([]byte, 0, len(data)+2)
		enc = append(enc, byte(0xE0|((len(data)>>8)&0x0F)), byte(len(data)))
		enc = append(enc, data...)
		b.appendEncoded(enc)
	default:
		enc := make([]byte, 0, len(data)+5)
		var lenBuf [4]byte
		binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(data)))
		enc = append(enc, 0xF1)
		enc = append(enc, lenBuf[:]...)
		enc = append(enc, data...)
		b.appendEncoded(enc)
	}
}

func (b *lpBuilder) appendInteger(v int64) {
	switch {
	case v >= 0 && v <= 127:
		b.appendEncoded([]byte{byte(v)})
	case v >= -4096 && v <= 4095:
		b.appendEncoded([]byte{byte(0xC0 | ((v >> 8) & 0x1F)), byte(v)})
	case v >= -32768 && v <= 32767:
		var buf [3]byte
		buf[0] = 0xF2
		binary.LittleEndian.PutUint16(buf[1:], uint16(v))
		b.appendEncoded(buf[:])
	case v >= -8388608 && v <= 8388607:
		enc := []byte{0xF3, byte(v), byte(v >> 8), byte(v >> 16)}
		b.appendEncoded(enc)
	case v >= -2147483648 && v <= 2147483647:
		var buf [5]byte
		buf[0] = 0xF4
		binary.LittleEndian.PutUint32(buf[1:], uint32(v))
		b.appendEncoded(buf[:])
	default:
		b.appendString([]byte(strconv.FormatInt(v, 10)))
	}
}

func (b *lpBuilder) finish() []byte {
	total := len(b.buf) + 1
	binary.LittleEndian.PutUint32(b.buf[:4], uint32(total))
	numElements := b.n
	if numElements >= 65535 {
		numElements = 65535
	}
	binary.LittleEndian.PutUint16(b.buf[4:6], uint16(numElements))
	return append(b.buf, 0xFF)
}

func buildStreamListpack(entry stream.EntrySnapshot) ([]byte, error) {
	builder := newLpBuilder()
	validCount := int64(1)
	deletedCount := int64(0)
	flags := int64(streamItemFlagSameFields)
	if entry.Deleted {
		validCount = 0
		deletedCount = 1
		flags |= streamItemFlagDeleted
	}
	builder.appendInteger(validCount)
	builder.appendInteger(deletedCount)
	builder.appendInteger(int64(len(entry.Fields)))
	for _, field := range entry.Fields {
		builder.appendString([]byte(field))
	}
	builder.appendInteger(0)
	builder.appendInteger(flags)
	builder.appendInteger(0)
	builder.appendInteger(0)
	for _, value := range entry.Values {
		builder.appendString(value)
	}
	builder.appendInteger(int64(3 + len(entry.Values)))
	return builder.finish(), nil
}

func decodeLpEntry(blob []byte) (lpEntry, int, error) {
	if len(blob) == 0 {
		return lpEntry{}, 0, ErrCorruptedRDB
	}
	var (
		entry  lpEntry
		encLen int
	)
	switch {
	case blob[0]&0x80 == 0:
		entry.intVal = int64(blob[0] & 0x7F)
		entry.isInt = true
		entry.data = []byte(strconv.FormatInt(entry.intVal, 10))
		encLen = 1
	case blob[0]&0xC0 == 0x80:
		length := int(blob[0] & 0x3F)
		encLen = 1 + length
		if len(blob) < encLen {
			return lpEntry{}, 0, ErrCorruptedRDB
		}
		entry.data = blob[1:encLen]
	case blob[0]&0xE0 == 0xC0:
		if len(blob) < 2 {
			return lpEntry{}, 0, ErrCorruptedRDB
		}
		value := int(blob[0]&0x1F)<<8 | int(blob[1])
		if value >= 4096 {
			value -= 8192
		}
		entry.intVal = int64(value)
		entry.isInt = true
		entry.data = []byte(strconv.FormatInt(entry.intVal, 10))
		encLen = 2
	case blob[0]&0xF0 == 0xE0:
		if len(blob) < 2 {
			return lpEntry{}, 0, ErrCorruptedRDB
		}
		length := int(blob[0]&0x0F)<<8 | int(blob[1])
		encLen = 2 + length
		if len(blob) < encLen {
			return lpEntry{}, 0, ErrCorruptedRDB
		}
		entry.data = blob[2:encLen]
	case blob[0] == 0xF1:
		if len(blob) < 5 {
			return lpEntry{}, 0, ErrCorruptedRDB
		}
		length := binary.LittleEndian.Uint32(blob[1:5])
		if uint64(len(blob)) < 5+uint64(length) {
			return lpEntry{}, 0, ErrCorruptedRDB
		}
		encLen = 5 + int(length)
		entry.data = blob[5:encLen]
	case blob[0] == 0xF2:
		if len(blob) < 3 {
			return lpEntry{}, 0, ErrCorruptedRDB
		}
		entry.intVal = int64(int16(binary.LittleEndian.Uint16(blob[1:3])))
		entry.isInt = true
		entry.data = []byte(strconv.FormatInt(entry.intVal, 10))
		encLen = 3
	case blob[0] == 0xF3:
		if len(blob) < 4 {
			return lpEntry{}, 0, ErrCorruptedRDB
		}
		value := int32(blob[1]) | int32(blob[2])<<8 | int32(blob[3])<<16
		if value&0x800000 != 0 {
			value -= 1 << 24
		}
		entry.intVal = int64(value)
		entry.isInt = true
		entry.data = []byte(strconv.FormatInt(entry.intVal, 10))
		encLen = 4
	case blob[0] == 0xF4:
		if len(blob) < 5 {
			return lpEntry{}, 0, ErrCorruptedRDB
		}
		entry.intVal = int64(int32(binary.LittleEndian.Uint32(blob[1:5])))
		entry.isInt = true
		entry.data = []byte(strconv.FormatInt(entry.intVal, 10))
		encLen = 5
	default:
		return lpEntry{}, 0, ErrCorruptedRDB
	}

	backlenSize := lpBacklenSize(encLen)
	if len(blob) < encLen+backlenSize {
		return lpEntry{}, 0, ErrCorruptedRDB
	}
	if !bytes.Equal(blob[encLen:encLen+backlenSize], lpEncodeBacklen(encLen)) {
		return lpEntry{}, 0, ErrCorruptedRDB
	}
	return entry, encLen + backlenSize, nil
}

func parseListpack(blob []byte) ([]lpEntry, error) {
	if len(blob) < 7 {
		return nil, ErrCorruptedRDB
	}
	if int64(binary.LittleEndian.Uint32(blob[:4])) != int64(len(blob)) {
		return nil, ErrCorruptedRDB
	}
	declaredElements := int(binary.LittleEndian.Uint16(blob[4:6]))
	entries := make([]lpEntry, 0)
	pos := 6
	for {
		if pos >= len(blob) {
			return nil, ErrCorruptedRDB
		}
		if blob[pos] == 0xFF {
			if pos != len(blob)-1 {
				return nil, ErrCorruptedRDB
			}
			break
		}
		entry, size, err := decodeLpEntry(blob[pos:])
		if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
		pos += size
	}
	if declaredElements != 65535 && declaredElements != len(entries) {
		return nil, ErrCorruptedRDB
	}
	return entries, nil
}

type parsedStreamEntry struct {
	ID      stream.StreamID
	Fields  []string
	Values  [][]byte
	Deleted bool
}

func lpEntryInt(entry lpEntry) (int64, error) {
	if entry.isInt {
		return entry.intVal, nil
	}
	value, err := strconv.ParseInt(string(entry.data), 10, 64)
	if err != nil {
		return 0, ErrCorruptedRDB
	}
	return value, nil
}

func addStreamIDDiff(master uint64, diff int64) (uint64, error) {
	if diff >= 0 {
		delta := uint64(diff)
		if delta > ^uint64(0)-master {
			return 0, ErrCorruptedRDB
		}
		return master + delta, nil
	}
	delta := uint64(-(diff + 1)) + 1
	if delta > master {
		return 0, ErrCorruptedRDB
	}
	return master - delta, nil
}

func parseStreamListpack(blob []byte, masterID stream.StreamID) ([]parsedStreamEntry, error) {
	lpEntries, err := parseListpack(blob)
	if err != nil {
		return nil, err
	}
	idx := 0
	nextInt := func() (int64, error) {
		if idx >= len(lpEntries) {
			return 0, ErrCorruptedRDB
		}
		value, err := lpEntryInt(lpEntries[idx])
		if err != nil {
			return 0, err
		}
		idx++
		return value, nil
	}
	nextData := func() ([]byte, error) {
		if idx >= len(lpEntries) {
			return nil, ErrCorruptedRDB
		}
		data := lpEntries[idx].data
		idx++
		return data, nil
	}

	count, err := nextInt()
	if err != nil {
		return nil, err
	}
	deleted, err := nextInt()
	if err != nil {
		return nil, err
	}
	numMasterFields, err := nextInt()
	if err != nil {
		return nil, err
	}
	if count < 0 || deleted < 0 || numMasterFields < 0 {
		return nil, ErrCorruptedRDB
	}
	if numMasterFields > int64(len(lpEntries)-idx) {
		return nil, ErrCorruptedRDB
	}
	masterFields := make([]string, 0, int(numMasterFields))
	for i := int64(0); i < numMasterFields; i++ {
		data, err := nextData()
		if err != nil {
			return nil, err
		}
		masterFields = append(masterFields, string(data))
	}
	terminator, err := nextInt()
	if err != nil {
		return nil, err
	}
	if terminator != 0 {
		return nil, ErrCorruptedRDB
	}

	entries := make([]parsedStreamEntry, 0)
	for idx < len(lpEntries) {
		flags, err := nextInt()
		if err != nil {
			return nil, err
		}
		if flags < 0 || flags&^int64(streamItemFlagDeleted|streamItemFlagSameFields) != 0 {
			return nil, ErrCorruptedRDB
		}
		msDiff, err := nextInt()
		if err != nil {
			return nil, err
		}
		seqDiff, err := nextInt()
		if err != nil {
			return nil, err
		}
		ms, err := addStreamIDDiff(masterID.Ms, msDiff)
		if err != nil {
			return nil, err
		}
		seq, err := addStreamIDDiff(masterID.Seq, seqDiff)
		if err != nil {
			return nil, err
		}

		var fields []string
		var values [][]byte
		if flags&streamItemFlagSameFields != 0 {
			fields = append(fields, masterFields...)
			for range masterFields {
				data, err := nextData()
				if err != nil {
					return nil, err
				}
				values = append(values, data)
			}
		} else {
			numFields, err := nextInt()
			if err != nil {
				return nil, err
			}
			if numFields < 0 || numFields > int64((len(lpEntries)-idx)/2) {
				return nil, ErrCorruptedRDB
			}
			for i := int64(0); i < numFields; i++ {
				field, err := nextData()
				if err != nil {
					return nil, err
				}
				value, err := nextData()
				if err != nil {
					return nil, err
				}
				fields = append(fields, string(field))
				values = append(values, value)
			}
		}

		if _, err := nextInt(); err != nil {
			return nil, err
		}

		isDeleted := flags&streamItemFlagDeleted != 0
		entries = append(entries, parsedStreamEntry{
			ID:      stream.StreamID{Ms: ms, Seq: seq},
			Fields:  fields,
			Values:  values,
			Deleted: isDeleted,
		})
	}
	var visibleCount, deletedCount int64
	for _, entry := range entries {
		if entry.Deleted {
			deletedCount++
		} else {
			visibleCount++
		}
	}
	if visibleCount != count || deletedCount != deleted {
		return nil, ErrCorruptedRDB
	}
	return entries, nil
}
