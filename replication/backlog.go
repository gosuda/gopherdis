package replication

import (
	"sync"
)

// Backlog is a fixed-size circular ring buffer holding recent raw RESP command bytes.
type Backlog struct {
	mu          sync.RWMutex
	buf         []byte
	size        int64
	firstOffset int64 // Global offset of the oldest byte currently in buffer
	lastOffset  int64 // Global offset of the newest byte currently in buffer
	head        int64 // Write pointer in circular buffer
}

// NewBacklog creates a new circular backlog buffer with specified capacity in bytes.
func NewBacklog(capacity int64) *Backlog {
	if capacity <= 0 {
		capacity = 1024 * 1024 // Default 1MB
	}
	return &Backlog{
		buf:         make([]byte, capacity),
		size:        capacity,
		firstOffset: 0,
		lastOffset:  0,
		head:        0,
	}
}

// Feed writes data into the circular ring buffer and advances offsets.
func (b *Backlog) Feed(data []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()

	n := int64(len(data))
	if n == 0 {
		return
	}

	b.lastOffset += n
	if n > b.size {
		data = data[n-b.size:]
		n = b.size
	}

	if remaining := b.size - b.head; remaining >= n {
		copy(b.buf[b.head:b.head+n], data[:n])
	} else {
		copy(b.buf[b.head:], data[:remaining])
		copy(b.buf[:n-remaining], data[remaining:n])
	}
	b.head = (b.head + n) % b.size

	if b.lastOffset-b.firstOffset > b.size {
		b.firstOffset = b.lastOffset - b.size
	}
}

// CanPartialSync checks if the requested offset falls within the valid range in the backlog.
func (b *Backlog) CanPartialSync(offset int64) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.lastOffset > 0 && offset >= b.firstOffset && offset <= b.lastOffset
}

// ReadFromOffset returns the continuous slice of backlog bytes starting from requested offset to lastOffset.
func (b *Backlog) ReadFromOffset(offset int64) []byte {
	b.mu.RLock()
	defer b.mu.RUnlock()

	if offset < b.firstOffset || offset > b.lastOffset {
		return nil
	}

	bytesToRead := b.lastOffset - offset
	if bytesToRead <= 0 {
		return []byte{}
	}

	result := make([]byte, bytesToRead)
	// Calculate starting index in circular buffer
	// Distance from lastOffset is (lastOffset - offset)
	// Current write head is b.head (points to lastOffset position)
	startIdx := (b.head - bytesToRead) % b.size
	if startIdx < 0 {
		startIdx += b.size
	}

	if startIdx+bytesToRead <= b.size {
		copy(result, b.buf[startIdx:startIdx+bytesToRead])
	} else {
		first := b.size - startIdx
		copy(result[:first], b.buf[startIdx:])
		copy(result[first:], b.buf[:bytesToRead-first])
	}

	return result
}

// Offsets returns current first and last global offsets.
func (b *Backlog) Offsets() (int64, int64) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.firstOffset, b.lastOffset
}
