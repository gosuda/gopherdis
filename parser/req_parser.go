package parser

import (
	"bufio"
	"errors"
	"io"
	"strconv"

	"github.com/gosuda/beaver/pure"
)

var (
	ErrInvalidMultiBulkLength = errors.New("protocol error: invalid multibulk length")
	ErrInvalidBulkLength      = errors.New("protocol error: invalid bulk length")
	ErrUnexpectedEOF          = errors.New("protocol error: unexpected EOF")
	ErrInvalidInlineCommand   = errors.New("protocol error: invalid inline command")
)

const (
	// MaxMultiBulkLength caps the argument count of a single command, and
	// MaxBulkLength caps one argument's size (Redis' proto-max-bulk-len).
	// Without them "*2000000000\r\n" or "$9999999999\r\n" makes the server
	// allocate whatever an unauthenticated client asks it to.
	MaxMultiBulkLength = 1024 * 1024
	MaxBulkLength      = 512 * 1024 * 1024

	// maxPrealloc bounds the up-front argv capacity so a large but legal argc
	// still cannot be used to force one huge allocation before any data arrives.
	maxPrealloc = 1024
)

// ParseRequest parses an incoming client command from a bufio.Reader.
// If arena is provided, byte slices are copied to the arena to minimize GC pressure.
func ParseRequest(r *bufio.Reader, a *pure.Arena) ([][]byte, error) {
	firstByte, err := r.Peek(1)
	if err != nil {
		return nil, err
	}

	if firstByte[0] == '*' {
		// Multi-bulk RESP format (e.g. *3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$3\r\nval\r\n)
		return parseMultiBulkRequest(r, a)
	}

	// Inline command format (e.g. PING\r\n or GET foo\r\n)
	return parseInlineRequest(r, a)
}

func parseMultiBulkRequest(r *bufio.Reader, a *pure.Arena) ([][]byte, error) {
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}
	if len(line) < 2 || line[0] != '*' {
		return nil, ErrInvalidMultiBulkLength
	}

	argc, err := strconv.ParseInt(string(line[1:]), 10, 64)
	if err != nil || argc <= 0 || argc > MaxMultiBulkLength {
		return nil, ErrInvalidMultiBulkLength
	}

	prealloc := argc
	if prealloc > maxPrealloc {
		prealloc = maxPrealloc
	}
	argv := make([][]byte, 0, prealloc)

	for i := int64(0); i < argc; i++ {
		bLine, err := readLine(r)
		if err != nil {
			return nil, err
		}
		if len(bLine) < 2 || bLine[0] != '$' {
			return nil, ErrInvalidBulkLength
		}

		bulkLen, err := strconv.ParseInt(string(bLine[1:]), 10, 64)
		if err != nil || bulkLen < 0 || bulkLen > MaxBulkLength {
			return nil, ErrInvalidBulkLength
		}

		buf := make([]byte, bulkLen+2) // bulk data + \r\n
		if _, err := io.ReadFull(r, buf); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return nil, ErrUnexpectedEOF
			}
			return nil, err
		}
		// The trailing CRLF has to be verified: accepting a frame without it leaves
		// the connection's byte stream desynchronised for every later command.
		if buf[bulkLen] != '\r' || buf[bulkLen+1] != '\n' {
			return nil, ErrInvalidBulkLength
		}

		arg := buf[:bulkLen]
		if a != nil {
			allocBuf, err := a.Alloc(len(arg))
			if err == nil {
				copy(allocBuf, arg)
				arg = allocBuf
			}
		}
		argv = append(argv, arg)
	}

	return argv, nil
}

func parseInlineRequest(r *bufio.Reader, a *pure.Arena) ([][]byte, error) {
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}

	var argv [][]byte
	i := 0
	for i < len(line) {
		for i < len(line) && inlineSpace(line[i]) {
			i++
		}
		if i >= len(line) {
			break
		}
		start := i
		w := i
		inDouble := false
		inSingle := false
		for i < len(line) {
			c := line[i]
			if inDouble {
				if c == '\\' {
					if i+1 >= len(line) {
						return nil, ErrInvalidInlineCommand
					}
					if line[i+1] == 'x' && i+3 < len(line) {
						hi, okHi := hexValue(line[i+2])
						lo, okLo := hexValue(line[i+3])
						if okHi && okLo {
							line[w] = hi<<4 | lo
							w++
							i += 4
							continue
						}
					}
					line[w] = doubleQuoteEscape(line[i+1])
					w++
					i += 2
					continue
				}
				if c == '"' {
					if i+1 < len(line) && !inlineSpace(line[i+1]) {
						return nil, ErrInvalidInlineCommand
					}
					inDouble = false
					i++
					continue
				}
				line[w] = c
				w++
				i++
			} else if inSingle {
				if c == '\\' && i+1 < len(line) && line[i+1] == '\'' {
					line[w] = '\''
					w++
					i += 2
					continue
				}
				if c == '\'' {
					if i+1 < len(line) && !inlineSpace(line[i+1]) {
						return nil, ErrInvalidInlineCommand
					}
					inSingle = false
					i++
					continue
				}
				line[w] = c
				w++
				i++
			} else if inlineSpace(c) {
				break
			} else if c == '"' {
				inDouble = true
				i++
			} else if c == '\'' {
				inSingle = true
				i++
			} else {
				line[w] = c
				w++
				i++
			}
		}
		if inDouble || inSingle {
			return nil, ErrInvalidInlineCommand
		}
		arg := line[start:w]
		if a != nil && len(arg) > 0 {
			allocBuf, err := a.Alloc(len(arg))
			if err == nil {
				copy(allocBuf, arg)
				arg = allocBuf
			}
		}
		argv = append(argv, arg)
	}
	return argv, nil
}

func inlineSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\v' || b == '\f' || b == '\r'
}

func hexValue(b byte) (byte, bool) {
	switch {
	case b >= '0' && b <= '9':
		return b - '0', true
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10, true
	case b >= 'A' && b <= 'F':
		return b - 'A' + 10, true
	default:
		return 0, false
	}
}

func doubleQuoteEscape(b byte) byte {
	switch b {
	case 'n':
		return '\n'
	case 'r':
		return '\r'
	case 't':
		return '\t'
	case 'b':
		return '\b'
	case 'a':
		return '\a'
	default:
		return b
	}
}

// readLine reads until CRLF and strips \r\n.
func readLine(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	n := len(line)
	if n >= 2 && line[n-2] == '\r' {
		return line[:n-2], nil
	}
	if n >= 1 && line[n-1] == '\n' {
		return line[:n-1], nil
	}
	return line, nil
}
