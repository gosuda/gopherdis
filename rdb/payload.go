package rdb

import (
	"bytes"
	"encoding/binary"

	"github.com/gosuda/gopherdis/db"
)

const DumpFooterLen = 10

const DumpVersion uint16 = 1

func SerializeDumpPayload(entry db.DBEntry) ([]byte, error) {
	var body bytes.Buffer
	enc := NewEncoder(&body)
	if err := enc.WriteHeader(); err != nil {
		return nil, err
	}
	if err := enc.WriteEntry(entry); err != nil {
		return nil, err
	}
	if err := enc.WriteFooter(); err != nil {
		return nil, err
	}
	payload := body.Bytes()
	out := make([]byte, 0, len(payload)+DumpFooterLen)
	out = append(out, payload...)
	out = binary.LittleEndian.AppendUint16(out, DumpVersion)
	out = binary.LittleEndian.AppendUint64(out, CRC64(0, out))
	return out, nil
}

func SplitDumpPayload(payload []byte) ([]byte, bool) {
	if len(payload) < DumpFooterLen {
		return nil, false
	}
	verOff := len(payload) - DumpFooterLen
	version := binary.LittleEndian.Uint16(payload[verOff : verOff+2])
	want := binary.LittleEndian.Uint64(payload[verOff+2:])
	if version != DumpVersion || !ValidDumpChecksum(payload[:verOff+2], want) {
		return nil, false
	}
	return payload[:verOff], true
}
