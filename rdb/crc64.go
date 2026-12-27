package rdb

import (
	"hash/crc64"
	"math/bits"
)

const jonesPolynomial = 0xad93d23594c935a9

var (
	redisCRC  = crc64.MakeTable(bits.Reverse64(jonesPolynomial))
	legacyCRC = crc64.MakeTable(jonesPolynomial)
)

func updateCRC(crc uint64, table *crc64.Table, p []byte) uint64 {
	for _, b := range p {
		crc = table[byte(crc)^b] ^ (crc >> 8)
	}
	return crc
}

// CRC64 continues the Redis checksum, starting at zero for a new stream.
func CRC64(crc uint64, p []byte) uint64 {
	return updateCRC(crc, redisCRC, p)
}

// ValidDumpChecksum accepts both Redis and previously persisted Gopherdis dumps.
func ValidDumpChecksum(payload []byte, want uint64) bool {
	return CRC64(0, payload) == want || updateCRC(0, legacyCRC, payload) == want
}
