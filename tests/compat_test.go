package tests

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"net"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gosuda/gopherdis/server"
)

func sendCommand(conn net.Conn, r *bufio.Reader, args ...string) (string, error) {
	var buf bytes.Buffer
	buf.WriteString(fmt.Sprintf("*%d\r\n", len(args)))
	for _, a := range args {
		buf.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(a), a))
	}
	if _, err := conn.Write(buf.Bytes()); err != nil {
		return "", err
	}
	return readRESP(r)
}

func readRESP(r *bufio.Reader) (string, error) {
	prefix, err := r.ReadByte()
	if err != nil {
		return "", err
	}

	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}

	switch prefix {
	case '+', '-', ':', ',', '#', '_':
		return string(prefix) + line, nil
	case '$', '!', '=':
		length, _ := strconv.Atoi(strings.TrimSpace(line))
		if length == -1 {
			return string(prefix) + line, nil
		}
		data := make([]byte, length+2)
		if _, err := io.ReadFull(r, data); err != nil {
			return "", err
		}
		return string(prefix) + line + string(data), nil
	case '*', '%', '~':
		count, _ := strconv.Atoi(strings.TrimSpace(line))
		if count == -1 {
			return string(prefix) + line, nil
		}
		if prefix == '%' {
			count *= 2
		}
		res := string(prefix) + line
		for i := 0; i < count; i++ {
			elem, err := readRESP(r)
			if err != nil {
				return "", err
			}
			res += elem
		}
		return res, nil
	default:
		return string(prefix) + line, nil
	}
}

func parseRESPInt(resp string) (int64, bool) {
	if !strings.HasPrefix(resp, ":") || !strings.HasSuffix(resp, "\r\n") {
		return 0, false
	}
	v, err := strconv.ParseInt(resp[1:len(resp)-2], 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

// xpendingMatches compares extended XPENDING replies while allowing minor
// idle-time millisecond differences between C Redis and Gopherdis.
func xpendingMatches(cResp, nResp string) bool {
	if cResp == nResp {
		return true
	}
	// Each entry in extended XPENDING is:
	// *4\r\n$<len>\r\n<id>\r\n$<len>\r\n<consumer>\r\n:<idleMs>\r\n:<deliveries>\r\n
	// Normalize the 3rd element (idle ms) to :0\r\n for comparison.
	normalize := func(s string) string {
		lines := strings.Split(s, "\r\n")
		out := make([]string, len(lines))
		copy(out, lines)
		for i := 0; i < len(out); i++ {
			// Pattern inside *4 entry: out[i] == "*4", id bulk (i+1,i+2), consumer bulk (i+3,i+4), idle int (i+5)
			if out[i] == "*4" && i+5 < len(out) && strings.HasPrefix(out[i+5], ":") {
				out[i+5] = ":0"
			}
		}
		return strings.Join(out, "\r\n")
	}
	return normalize(cResp) == normalize(nResp)
}

func TestFullCompatibilitySuite(t *testing.T) {
	// 1. Start C Redis on 16379
	cRedisCmd := exec.Command("redis-server", "--port", "16379", "--save", "", "--appendonly", "no", "--protected-mode", "no")
	if err := cRedisCmd.Start(); err != nil {
		t.Skipf("skipping C Redis test: redis-server not runnable: %v", err)
	}
	defer func() {
		_ = cRedisCmd.Process.Kill()
		_ = cRedisCmd.Wait()
	}()

	// 2. Start Nedis on 16380
	gopherdisServer := server.NewServer()
	go func() {
		_ = gopherdisServer.Listen("127.0.0.1:16380")
	}()
	defer gopherdisServer.Close()

	time.Sleep(200 * time.Millisecond)

	cConn, err := net.Dial("tcp", "127.0.0.1:16379")
	if err != nil {
		t.Fatalf("failed to connect to C Redis: %v", err)
	}
	defer cConn.Close()
	cReader := bufio.NewReader(cConn)

	nConn, err := net.Dial("tcp", "127.0.0.1:16380")
	if err != nil {
		t.Fatalf("failed to connect to Nedis: %v", err)
	}
	defer nConn.Close()
	nReader := bufio.NewReader(nConn)

	// Flush both DBs
	_, _ = sendCommand(cConn, cReader, "FLUSHALL")
	_, _ = sendCommand(nConn, nReader, "FLUSHALL")

	// Comprehensive test scenarios across all 10 categories
	scenarios := []struct {
		category string
		commands [][]string
	}{
		{
			category: "1. String & Basic Key Ops",
			commands: [][]string{
				{"PING"},
				{"PING", "custom_msg"},
				{"SET", "str_k1", "hello"},
				{"GET", "str_k1"},
				{"APPEND", "str_k1", "_world"},
				{"GET", "str_k1"},
				{"STRLEN", "str_k1"},
				{"SET", "num_k", "10"},
				{"INCR", "num_k"},
				{"INCRBY", "num_k", "25"},
				{"DECR", "num_k"},
				{"MSET", "m1", "v1", "m2", "v2", "m3", "v3"},
				{"MGET", "m1", "m2", "nonexistent", "m3"},
				{"EXISTS", "str_k1", "m1", "nonexistent"},
				{"TYPE", "str_k1"},
				{"DEL", "m1", "m2"},
				{"EXISTS", "m1"},
			},
		},
		{
			category: "2. Hash Operations",
			commands: [][]string{
				{"HSET", "user:1", "name", "alice", "age", "30", "role", "admin"},
				{"HGET", "user:1", "name"},
				{"HMGET", "user:1", "name", "role", "invalid_field"},
				{"HEXISTS", "user:1", "age"},
				{"HEXISTS", "user:1", "gender"},
				{"HLEN", "user:1"},
				{"HINCRBY", "user:1", "age", "1"},
				{"HGET", "user:1", "age"},
				{"HDEL", "user:1", "role"},
				{"HLEN", "user:1"},
				{"TYPE", "user:1"},
			},
		},
		{
			category: "3. List Operations",
			commands: [][]string{
				{"RPUSH", "mylist", "a", "b", "c"},
				{"LPUSH", "mylist", "first"},
				{"LLEN", "mylist"},
				{"LRANGE", "mylist", "0", "-1"},
				{"LINDEX", "mylist", "0"},
				{"LINDEX", "mylist", "-1"},
				{"LPOP", "mylist"},
				{"RPOP", "mylist"},
				{"LRANGE", "mylist", "0", "-1"},
				{"TYPE", "mylist"},
			},
		},
		{
			category: "4. Set Operations",
			commands: [][]string{
				{"SADD", "set_a", "m1", "m2", "m3"},
				{"SCARD", "set_a"},
				{"SISMEMBER", "set_a", "m2"},
				{"SISMEMBER", "set_a", "m_unknown"},
				{"SREM", "set_a", "m1"},
				{"SCARD", "set_a"},
				{"TYPE", "set_a"},
			},
		},
		{
			category: "5. Sorted Set (ZSet) Operations",
			commands: [][]string{
				{"ZADD", "leaderboard", "100", "p1", "200", "p2", "150", "p3"},
				{"ZCARD", "leaderboard"},
				{"ZSCORE", "leaderboard", "p2"},
				{"ZRANK", "leaderboard", "p1"},
				{"ZRANK", "leaderboard", "p3"},
				{"ZRANK", "leaderboard", "p2"},
				{"ZREVRANK", "leaderboard", "p2"},
				{"ZRANGE", "leaderboard", "0", "-1"},
				{"ZREVRANGE", "leaderboard", "0", "-1"},
				{"ZCOUNT", "leaderboard", "120", "220"},
				{"ZINCRBY", "leaderboard", "100", "p1"},
				{"ZSCORE", "leaderboard", "p1"},
				{"ZREM", "leaderboard", "p3"},
				{"ZCARD", "leaderboard"},
				{"TYPE", "leaderboard"},
			},
		},
		{
			category: "6. Bitmaps & HyperLogLog",
			commands: [][]string{
				{"SETBIT", "bm_active", "0", "1"},
				{"SETBIT", "bm_active", "7", "1"},
				{"SETBIT", "bm_active", "63", "1"},
				{"GETBIT", "bm_active", "0"},
				{"GETBIT", "bm_active", "1"},
				{"GETBIT", "bm_active", "63"},
				{"BITCOUNT", "bm_active"},
				{"BITPOS", "bm_active", "1"},
				{"PFADD", "unique_visitors", "ip1", "ip2", "ip3", "ip1"},
				{"PFCOUNT", "unique_visitors"},
			},
		},
		{
			category: "7. Geospatial",
			commands: [][]string{
				{"GEOADD", "Sicily", "13.361389", "38.115556", "Palermo", "15.087269", "37.502669", "Catania"},
				{"GEODIST", "Sicily", "Palermo", "Catania", "km"},
				{"GEOHASH", "Sicily", "Palermo", "Catania"},
			},
		},
		{
			category: "8. Transactions & Lua Scripting",
			commands: [][]string{
				{"MULTI"},
				{"SET", "tx_key", "tx_val"},
				{"GET", "tx_key"},
				{"EXEC"},
				{"SET", "tx_disc", "orig"},
				{"MULTI"},
				{"SET", "tx_disc", "changed"},
				{"DISCARD"},
				{"GET", "tx_disc"},
				{"SET", "tx_clean", "1"},
				{"WATCH", "tx_clean"},
				{"MULTI"},
				{"INCR", "tx_clean"},
				{"EXEC"},
				{"GET", "tx_clean"},
				{"SET", "tx_unw", "1"},
				{"WATCH", "tx_unw"},
				{"UNWATCH"},
				{"SET", "tx_unw", "10"},
				{"MULTI"},
				{"INCR", "tx_unw"},
				{"EXEC"},
				{"GET", "tx_unw"},
				{"EVAL", "return {KEYS[1], ARGV[1]}", "1", "k_test", "arg_test"},
				{"EVAL", "return redis.call('SET', KEYS[1], ARGV[1])", "1", "lua_set_k", "lua_set_v"},
				{"GET", "lua_set_k"},
			},
		},
		{
			category: "9. Error & Edge Cases",
			commands: [][]string{
				// WRONGTYPE errors
				{"SET", "wt_str", "val"},
				{"HSET", "wt_str", "f", "v"},
				{"LPUSH", "wt_str", "a"},
				{"SADD", "wt_str", "m"},
				{"ZADD", "wt_str", "1", "m"},
				{"HSET", "wt_hash", "f", "v"},
				{"GET", "wt_hash"},
				{"RPUSH", "wt_list", "a"},
				{"GET", "wt_list"},
				{"SADD", "wt_set", "m"},
				{"GET", "wt_set"},
				{"ZADD", "wt_zset", "1", "m"},
				{"GET", "wt_zset"},
				// Wrong arity errors
				{"GET"},
				{"SET", "only_key"},
				{"HGET", "wt_hash"},
				{"ZADD", "wt_zset"},
				// Out-of-range offsets & negative indices
				{"SETRANGE", "wt_str", "-1", "x"},
				{"GETRANGE", "wt_str", "100", "200"},
				{"GETRANGE", "wt_str", "-2", "-1"},
				{"LSET", "no_such_list", "0", "x"},
				{"LSET", "wt_list", "99", "x"},
				{"LSET", "wt_list", "-99", "x"},
				{"LINDEX", "wt_list", "99"},
				{"LRANGE", "wt_list", "-100", "100"},
				{"LRANGE", "wt_list", "5", "2"},
				// Empty collections auto-deletion
				{"HSET", "empty_h", "f", "v"},
				{"HDEL", "empty_h", "f"},
				{"EXISTS", "empty_h"},
				{"TYPE", "empty_h"},
				{"RPUSH", "empty_l", "a"},
				{"LPOP", "empty_l"},
				{"EXISTS", "empty_l"},
				{"SADD", "empty_s", "m"},
				{"SREM", "empty_s", "m"},
				{"EXISTS", "empty_s"},
				{"ZADD", "empty_z", "1", "m"},
				{"ZREM", "empty_z", "m"},
				{"EXISTS", "empty_z"},
			},
		},
		{
			category: "10. Deeper Hash, List, Set & ZSet Ops",
			commands: [][]string{
				// Hash: HINCRBYFLOAT, HKEYS, HVALS, HGETALL (single-field for deterministic order)
				{"HSET", "dh", "score", "10"},
				{"HINCRBYFLOAT", "dh", "score", "2.5"},
				{"HKEYS", "dh"},
				{"HVALS", "dh"},
				{"HGETALL", "dh"},
				{"HDEL", "dh", "score"},
				{"HKEYS", "dh"},
				{"HVALS", "dh"},
				{"HGETALL", "dh"},
				// List: LPUSHX, RPUSHX, LSET, LREM
				{"LPUSHX", "dl_missing", "x"},
				{"RPUSHX", "dl_missing", "x"},
				{"RPUSH", "dl", "a", "b", "a", "c", "a"},
				{"LPUSHX", "dl", "head"},
				{"RPUSHX", "dl", "tail"},
				{"LSET", "dl", "1", "A"},
				{"LSET", "dl", "-1", "TAIL"},
				{"LRANGE", "dl", "0", "-1"},
				{"LREM", "dl", "1", "a"},
				{"LRANGE", "dl", "0", "-1"},
				{"LREM", "dl", "-1", "a"},
				{"LRANGE", "dl", "0", "-1"},
				{"LREM", "dl", "0", "missing"},
				{"LLEN", "dl"},
				// Set: SINTER, SUNION, SDIFF (0- or 1-element results for deterministic order)
				{"SADD", "ds1", "a", "b"},
				{"SADD", "ds2", "b", "c"},
				{"SINTER", "ds1", "ds2"},
				{"SDIFF", "ds1", "ds2"},
				{"SDIFF", "ds2", "ds1"},
				{"SADD", "ds3", "x"},
				{"SADD", "ds4", "x"},
				{"SUNION", "ds3", "ds4"},
				{"SINTER", "ds1", "ds3"},
				// ZSet: ZRANGEBYSCORE, ZPOPMIN/MAX, ZREMRANGEBYRANK
				{"ZADD", "dz", "10", "a", "20", "b", "30", "c", "40", "d", "50", "e"},
				{"ZRANGEBYSCORE", "dz", "15", "45"},
				{"ZRANGEBYSCORE", "dz", "(10", "(40"},
				{"ZRANGEBYSCORE", "dz", "-inf", "+inf", "LIMIT", "1", "2"},
				{"ZRANGEBYSCORE", "dz", "20", "40", "WITHSCORES"},
				{"ZPOPMIN", "dz"},
				{"ZPOPMAX", "dz"},
				{"ZRANGE", "dz", "0", "-1"},
				{"ZREMRANGEBYRANK", "dz", "0", "0"},
				{"ZRANGE", "dz", "0", "-1"},
				{"ZPOPMIN", "dz", "5"},
				{"EXISTS", "dz"},
			},
		},
		{
			category: "11. Streams",
			commands: [][]string{
				{"XADD", "mystream", "1-0", "f1", "v1", "f2", "v2"},
				{"XADD", "mystream", "2-0", "f1", "v3"},
				{"XADD", "mystream", "3-0", "f1", "v4"},
				{"XLEN", "mystream"},
				{"XRANGE", "mystream", "-", "+"},
				{"XRANGE", "mystream", "1-0", "2-0"},
				{"XREVRANGE", "mystream", "+", "-", "COUNT", "2"},
				{"XDEL", "mystream", "2-0"},
				{"XLEN", "mystream"},
				{"XADD", "mystream", "4-0", "f1", "v5"},
				{"XTRIM", "mystream", "MAXLEN", "2"},
				{"XLEN", "mystream"},
				{"XRANGE", "mystream", "-", "+"},
				{"XGROUP", "CREATE", "mystream", "mygroup", "0"},
				{"XREADGROUP", "GROUP", "mygroup", "c1", "COUNT", "2", "STREAMS", "mystream", ">"},
				{"XPENDING", "mystream", "mygroup", "-", "+", "10"},
				{"XACK", "mystream", "mygroup", "3-0"},
				{"XPENDING", "mystream", "mygroup", "-", "+", "10"},
				{"XACK", "mystream", "mygroup", "4-0"},
				{"XPENDING", "mystream", "mygroup", "-", "+", "10"},
			},
		},
		{
			category: "12. Expiration & SET Options",
			commands: [][]string{
				{"TTL", "exp_missing"},
				{"PTTL", "exp_missing"},
				{"PERSIST", "exp_missing"},
				{"EXPIRE", "exp_missing", "60"},
				{"PEXPIRE", "exp_missing", "60000"},
				{"SET", "exp_k", "v1"},
				{"TTL", "exp_k"},
				{"PTTL", "exp_k"},
				{"PERSIST", "exp_k"},
				{"EXPIRE", "exp_k", "100"},
				{"TTL", "exp_k"},
				{"PTTL", "exp_k"},
				{"PERSIST", "exp_k"},
				{"TTL", "exp_k"},
				{"PTTL", "exp_k"},
				{"PEXPIRE", "exp_k", "50000"},
				{"PTTL", "exp_k"},
				{"SET", "exp_k", "v2", "KEEPTTL"},
				{"GET", "exp_k"},
				{"TTL", "exp_k"},
				{"SET", "exp_k", "v3"},
				{"TTL", "exp_k"},
				{"SET", "set_nx_k", "first", "NX"},
				{"SET", "set_nx_k", "second", "NX"},
				{"GET", "set_nx_k"},
				{"SET", "set_xx_missing", "val", "XX"},
				{"SET", "set_nx_k", "updated", "XX"},
				{"GET", "set_nx_k"},
				{"SET", "set_ex_k", "val", "EX", "120"},
				{"TTL", "set_ex_k"},
				{"SET", "set_px_k", "val", "PX", "120000"},
				{"PTTL", "set_px_k"},
			},
		},
		{
			category: "13. Admin & Utility Ops",
			commands: [][]string{
				{"DBSIZE"},
				{"HELLO", "2"},
				{"HELLO", "3"},
			},
		},
	}

	totalPassed := 0
	totalCases := 0

	// Dedicated two-connection WATCH conflict test (runs in RESP2 before HELLO 3).
	t.Run("WATCH Conflict Across Connections", func(t *testing.T) {
		cConn2, err := net.Dial("tcp", "127.0.0.1:16379")
		if err != nil {
			t.Fatalf("failed to connect 2nd client to C Redis: %v", err)
		}
		defer cConn2.Close()
		cReader2 := bufio.NewReader(cConn2)

		nConn2, err := net.Dial("tcp", "127.0.0.1:16380")
		if err != nil {
			t.Fatalf("failed to connect 2nd client to Nedis: %v", err)
		}
		defer nConn2.Close()
		nReader2 := bufio.NewReader(nConn2)

		steps := []struct {
			client int // 1 or 2
			cmd    []string
		}{
			{1, []string{"SET", "watch_conflict_k", "v0"}},
			{1, []string{"WATCH", "watch_conflict_k"}},
			{2, []string{"SET", "watch_conflict_k", "v1_other"}},
			{1, []string{"MULTI"}},
			{1, []string{"SET", "watch_conflict_k", "v2_tx"}},
			{1, []string{"EXEC"}},
			{1, []string{"GET", "watch_conflict_k"}},
		}

		for _, step := range steps {
			totalCases++
			var cResp, nResp string
			if step.client == 1 {
				cResp, err = sendCommand(cConn, cReader, step.cmd...)
				if err != nil {
					t.Fatalf("C Redis c1 error on %v: %v", step.cmd, err)
				}
				nResp, err = sendCommand(nConn, nReader, step.cmd...)
				if err != nil {
					t.Fatalf("Nedis c1 error on %v: %v", step.cmd, err)
				}
			} else {
				cResp, err = sendCommand(cConn2, cReader2, step.cmd...)
				if err != nil {
					t.Fatalf("C Redis c2 error on %v: %v", step.cmd, err)
				}
				nResp, err = sendCommand(nConn2, nReader2, step.cmd...)
				if err != nil {
					t.Fatalf("Nedis c2 error on %v: %v", step.cmd, err)
				}
			}
			if cResp != nResp {
				t.Errorf("WATCH conflict mismatch on client %d cmd %v:\n  C Redis: %q\n  Nedis:   %q", step.client, step.cmd, cResp, nResp)
			} else {
				totalPassed++
			}
		}
	})

	for _, sc := range scenarios {
		t.Run(sc.category, func(t *testing.T) {
			for _, cmd := range sc.commands {
				totalCases++
				cResp, err := sendCommand(cConn, cReader, cmd...)
				if err != nil {
					t.Fatalf("C Redis error on %v: %v", cmd, err)
				}
				nResp, err := sendCommand(nConn, nReader, cmd...)
				if err != nil {
					t.Fatalf("Nedis error on %v: %v", cmd, err)
				}

				if cmd[0] == "HELLO" {
					// Verify both start with array/map indicator and contain role/proto
					if (cmd[1] == "2" && strings.HasPrefix(nResp, "*") && strings.Contains(nResp, "standalone")) ||
						(cmd[1] == "3" && strings.HasPrefix(nResp, "%") && strings.Contains(nResp, "proto\r\n:3")) {
						totalPassed++
						continue
					}
				}

				if cmd[0] == "TTL" || cmd[0] == "PTTL" {
					cv, cok := parseRESPInt(cResp)
					nv, nok := parseRESPInt(nResp)
					if cok && nok && cv > 0 && nv > 0 {
						tol := int64(5)
						if cmd[0] == "PTTL" {
							tol = 5000
						}
						diff := cv - nv
						if diff < 0 {
							diff = -diff
						}
						if diff <= tol {
							totalPassed++
							continue
						}
					}
				}

				if cmd[0] == "XPENDING" && xpendingMatches(cResp, nResp) {
					totalPassed++
					continue
				}

				if cResp != nResp {
					t.Errorf("Mismatch on command %v:\n  C Redis: %q\n  Nedis:   %q", cmd, cResp, nResp)
				} else {
					totalPassed++
				}
			}
		})
	}

	t.Logf("=== Compatibility Summary: %d / %d scenarios passed 100%% identically ===", totalPassed, totalCases)
}
