package server

import (
	"bufio"
	"errors"
	"math"
	"net"
	"strconv"
	"strings"
	"time"
)

type blockingReadWatch struct {
	done chan struct{}
}

func blockingCommandMayPark(argv [][]byte, inMulti bool) bool {
	if inMulti || len(argv) == 0 {
		return false
	}
	switch strings.ToLower(string(argv[0])) {
	case "blpop", "brpop":
		if len(argv) < 3 {
			return false
		}
		timeout, err := strconv.ParseFloat(string(argv[len(argv)-1]), 64)
		return err == nil && timeout == 0 && !math.IsNaN(timeout) && !math.IsInf(timeout, 0)
	case "xread", "xreadgroup":
		return streamBlockMayPark(argv)
	}
	return false
}

func streamBlockMayPark(argv [][]byte) bool {
	mayPark := false
	for i := 1; i < len(argv); {
		switch strings.ToUpper(string(argv[i])) {
		case "STREAMS":
			return mayPark
		case "BLOCK":
			if i+1 >= len(argv) {
				return false
			}
			ms, err := strconv.ParseInt(string(argv[i+1]), 10, 64)
			if err != nil {
				return false
			}
			mayPark = ms == 0
			i += 2
		case "COUNT":
			if i+1 >= len(argv) {
				return false
			}
			i += 2
		case "GROUP":
			if i+2 >= len(argv) {
				return false
			}
			i += 3
		case "NOACK":
			i++
		default:
			return false
		}
	}
	return false
}

func startBlockingReadWatch(reader *bufio.Reader, track *connTrack) *blockingReadWatch {
	watch := &blockingReadWatch{done: make(chan struct{})}
	go func() {
		defer close(watch.done)
		want := reader.Buffered() + 1
		for want <= reader.Size() {
			if _, err := reader.Peek(want); err != nil {
				if errors.Is(err, bufio.ErrBufferFull) {
					return
				}
				var netErr net.Error
				if errors.As(err, &netErr) && netErr.Timeout() {
					return
				}
				if track != nil {
					track.stop()
				}
				return
			}
			want++
		}
	}()
	return watch
}

func (w *blockingReadWatch) finish(conn net.Conn) {
	_ = conn.SetReadDeadline(time.Now())
	<-w.done
	_ = conn.SetReadDeadline(time.Time{})
}
