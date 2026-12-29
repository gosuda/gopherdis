package parser

import (
	"bufio"
	"bytes"
	"errors"
	"strconv"
	"testing"

	"github.com/gosuda/beaver/pure"
)

func encodeMultiBulk(args []string) []byte {
	var buf bytes.Buffer
	buf.WriteByte('*')
	buf.WriteString(strconv.Itoa(len(args)))
	buf.WriteString("\r\n")
	for _, arg := range args {
		buf.WriteByte('$')
		buf.WriteString(strconv.Itoa(len(arg)))
		buf.WriteString("\r\n")
		buf.WriteString(arg)
		buf.WriteString("\r\n")
	}
	return buf.Bytes()
}

func argvStrings(argv [][]byte) []string {
	out := make([]string, len(argv))
	for i, a := range argv {
		out[i] = string(a)
	}
	return out
}

func TestParseMultiBulkRequest(t *testing.T) {
	raw := []byte("*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n")
	br := bufio.NewReader(bytes.NewReader(raw))
	arena := pure.New(1024)
	defer arena.Close()

	argv, err := ParseRequest(br, arena)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(argv) != 3 {
		t.Fatalf("expected 3 arguments, got %d", len(argv))
	}
	if string(argv[0]) != "SET" || string(argv[1]) != "foo" || string(argv[2]) != "bar" {
		t.Fatalf("argument mismatch: %q, %q, %q", argv[0], argv[1], argv[2])
	}
}

func TestParseInlineRequest(t *testing.T) {
	raw := []byte("PING hello\r\n")
	br := bufio.NewReader(bytes.NewReader(raw))
	arena := pure.New(1024)
	defer arena.Close()

	argv, err := ParseRequest(br, arena)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(argv) != 2 {
		t.Fatalf("expected 2 arguments, got %d", len(argv))
	}
	if string(argv[0]) != "PING" || string(argv[1]) != "hello" {
		t.Fatalf("argument mismatch: %q, %q", argv[0], argv[1])
	}
}

func TestParseRequest_Errors(t *testing.T) {
	// 1. Invalid multibulk length
	raw1 := []byte("*-5\r\n")
	_, err := ParseRequest(bufio.NewReader(bytes.NewReader(raw1)), nil)
	if err != ErrInvalidMultiBulkLength {
		t.Fatalf("expected ErrInvalidMultiBulkLength, got %v", err)
	}

	// 2. Invalid bulk length prefix
	raw2 := []byte("*1\r\n!3\r\nFOO\r\n")
	_, err = ParseRequest(bufio.NewReader(bytes.NewReader(raw2)), nil)
	if err != ErrInvalidBulkLength {
		t.Fatalf("expected ErrInvalidBulkLength, got %v", err)
	}

	// 3. Unexpected EOF in bulk payload
	raw3 := []byte("*1\r\n$10\r\n123")
	_, err = ParseRequest(bufio.NewReader(bytes.NewReader(raw3)), nil)
	if err != ErrUnexpectedEOF {
		t.Fatalf("expected ErrUnexpectedEOF, got %v", err)
	}
}

type bulkErrorReader struct {
	data []byte
	err  error
	off  int
}

func (r *bulkErrorReader) Read(p []byte) (int, error) {
	if r.off < len(r.data) {
		n := copy(p, r.data[r.off:])
		r.off += n
		return n, nil
	}
	return 0, r.err
}

func TestParseRequestPreservesBulkReadError(t *testing.T) {
	sentinel := errors.New("bulk read sentinel")
	reader := &bulkErrorReader{
		data: []byte("*1\r\n$3\r\nab"),
		err:  sentinel,
	}
	_, err := ParseRequest(bufio.NewReader(reader), nil)
	if !errors.Is(err, sentinel) {
		t.Fatalf("expected errors.Is(err, sentinel), got %v", err)
	}
}

func TestParseInlineRequest_EquivalentToMultiBulk(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  []string
	}{
		{name: "multiple_spaces_and_tabs", input: "SET  \t foo\t\tbar\r\n", want: []string{"SET", "foo", "bar"}},
		{name: "double_quoted_space", input: "SET foo \"hello world\"\r\n", want: []string{"SET", "foo", "hello world"}},
		{name: "single_quoted_space", input: "SET foo 'hello world'\r\n", want: []string{"SET", "foo", "hello world"}},
		{name: "empty_double_quoted_value", input: "SET foo \"\"\r\n", want: []string{"SET", "foo", ""}},
		{name: "empty_single_quoted_value", input: "SET foo ''\r\n", want: []string{"SET", "foo", ""}},
		{name: "prefix_before_double_quotes", input: "SET foo pre\"hello world\"\r\n", want: []string{"SET", "foo", "prehello world"}},
		{name: "prefix_before_single_quotes", input: "SET foo pre'hello world'\r\n", want: []string{"SET", "foo", "prehello world"}},
		{name: "double_quoted_escapes_and_hex", input: `SET foo "a\tb\nc\rd\be\af\"g\\h\x41i\x6a"` + "\r\n", want: []string{"SET", "foo", "a\tb\nc\rd\be\af\"g\\hAij"}},
		{name: "incomplete_hex_escape", input: `SET foo "a\x4zb"` + "\r\n", want: []string{"SET", "foo", "ax4zb"}},
		{name: "unknown_double_quote_escape", input: `SET foo "a\qb"` + "\r\n", want: []string{"SET", "foo", "aqb"}},
		{name: "escaped_single_quote", input: `SET foo 'it\'s ok'` + "\r\n", want: []string{"SET", "foo", "it's ok"}},
		{name: "backslash_literal_in_single_quotes", input: `SET foo 'a\b'` + "\r\n", want: []string{"SET", "foo", `a\b`}},
		{name: "backslash_literal_unquoted", input: `SET foo a\b` + "\r\n", want: []string{"SET", "foo", `a\b`}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			arena := pure.New(1024)
			defer arena.Close()
			argv, err := ParseRequest(bufio.NewReader(bytes.NewReader([]byte(tc.input))), arena)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			got := argvStrings(argv)
			if len(got) != len(tc.want) {
				t.Fatalf("expected %q, got %q", tc.want, got)
			}
			for i := range tc.want {
				if got[i] != tc.want[i] {
					t.Fatalf("expected %q, got %q", tc.want, got)
				}
			}
			argv2, err := ParseRequest(bufio.NewReader(bytes.NewReader(encodeMultiBulk(tc.want))), nil)
			if err != nil {
				t.Fatalf("unexpected multibulk error: %v", err)
			}
			got2 := argvStrings(argv2)
			if len(got2) != len(tc.want) {
				t.Fatalf("multibulk: expected %q, got %q", tc.want, got2)
			}
			for i := range tc.want {
				if got2[i] != tc.want[i] {
					t.Fatalf("multibulk: expected %q, got %q", tc.want, got2)
				}
			}
		})
	}
}

func TestParseInlineRequest_NextRequestRetainsOwnData(t *testing.T) {
	cases := []struct {
		name     string
		useArena bool
	}{
		{name: "with_arena", useArena: true},
		{name: "without_arena", useArena: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := []byte("SET greeting \"hello world\" \"\"\r\nSET other plain\r\n")
			br := bufio.NewReader(bytes.NewReader(raw))
			var parse func() ([][]byte, error)
			if tc.useArena {
				arena := pure.New(1024)
				defer arena.Close()
				parse = func() ([][]byte, error) { return ParseRequest(br, arena) }
			} else {
				parse = func() ([][]byte, error) { return ParseRequest(br, nil) }
			}
			first, err := parse()
			if err != nil {
				t.Fatalf("unexpected first error: %v", err)
			}
			second, err := parse()
			if err != nil {
				t.Fatalf("unexpected second error: %v", err)
			}
			wantSecond := []string{"SET", "other", "plain"}
			gotSecond := argvStrings(second)
			if len(gotSecond) != len(wantSecond) {
				t.Fatalf("second: expected %q, got %q", wantSecond, gotSecond)
			}
			for i := range wantSecond {
				if gotSecond[i] != wantSecond[i] {
					t.Fatalf("second: expected %q, got %q", wantSecond, gotSecond)
				}
			}
			wantFirst := []string{"SET", "greeting", "hello world", ""}
			gotFirst := argvStrings(first)
			if len(gotFirst) != len(wantFirst) {
				t.Fatalf("first: expected %q, got %q", wantFirst, gotFirst)
			}
			for i := range wantFirst {
				if gotFirst[i] != wantFirst[i] {
					t.Fatalf("first: expected %q, got %q", wantFirst, gotFirst)
				}
			}
		})
	}
}

func TestParseInlineRequest_InvalidQuotes(t *testing.T) {
	cases := []struct {
		name  string
		input string
	}{
		{name: "unterminated_double_quote", input: "SET foo \"hello\r\n"},
		{name: "unterminated_single_quote", input: "SET foo 'hello\r\n"},
		{name: "double_quote_followed_by_letter", input: "SET foo \"hello\"world\r\n"},
		{name: "single_quote_followed_by_letter", input: "SET foo 'hello'world\r\n"},
		{name: "backslash_at_end_of_double_quotes", input: "SET foo \"hello\\\r\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			argv, err := ParseRequest(bufio.NewReader(bytes.NewReader([]byte(tc.input))), nil)
			if err != ErrInvalidInlineCommand {
				t.Fatalf("expected ErrInvalidInlineCommand, got %v", err)
			}
			if argv != nil {
				t.Fatalf("expected nil argv, got %q", argvStrings(argv))
			}
		})
	}
}

func TestFindCR_And_CRLF(t *testing.T) {
	cases := []struct {
		input        string
		expectedCR   int
		expectedCRLF int
	}{
		{"", -1, -1},
		{"abc", -1, -1},
		{"\r", 0, -1},
		{"\r\n", 0, 0},
		{"hello\r\nworld", 5, 5},
		{"prefix_\r_not_lf\r\n", 7, 15},
	}

	for _, c := range cases {
		b := []byte(c.input)
		cr := FindCR(b)
		if cr != c.expectedCR {
			t.Errorf("FindCR(%q) = %d, expected %d", c.input, cr, c.expectedCR)
		}
		crlf := FindCRLF(b)
		if crlf != c.expectedCRLF {
			t.Errorf("FindCRLF(%q) = %d, expected %d", c.input, crlf, c.expectedCRLF)
		}
	}
}
