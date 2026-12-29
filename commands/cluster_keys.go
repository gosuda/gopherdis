package commands

import (
	"bytes"
	"fmt"
	"strconv"

	"github.com/gosuda/gopherdis/cluster"
)

type keySpan struct {
	keys  [][]byte
	step  int
	extra [][]byte
}

func clusterRoute(cm *cluster.ClusterManager, command string, args [][]byte) []byte {
	if len(args) == 0 || !cm.Enabled() {
		return nil
	}
	span := commandKeys(command, args)
	if len(span.keys) == 0 {
		return nil
	}
	local, slot, owner := cm.IsSlotLocal(string(span.keys[0]))
	if !span.sameSlot(slot) {
		return Error("CROSSSLOT Keys in request don't hash to the same slot")
	}
	if !local {
		return []byte(fmt.Sprintf("-MOVED %d %s\r\n", slot, owner))
	}
	return nil
}

func (s keySpan) sameSlot(slot uint16) bool {
	for i := s.step; i < len(s.keys); i += s.step {
		if cluster.KeySlot(string(s.keys[i])) != slot {
			return false
		}
	}
	return len(s.extra) == 0 || cluster.KeySlot(string(s.extra[0])) == slot
}

func commandKeys(command string, args [][]byte) keySpan {
	if len(args) == 0 {
		return keySpan{}
	}
	switch command {
	case "mget", "del", "exists", "unlink", "touch", "watch", "sinter", "sunion", "sdiff", "sinterstore", "sunionstore", "sdiffstore", "pfcount", "pfmerge":
		return keySpan{keys: args, step: 1}
	case "mset", "msetnx":
		return keySpan{keys: args, step: 2}
	case "rename", "renamenx", "rpoplpush", "lmove", "copy", "smove", "lcs", "zrangestore":
		return keySpan{keys: args[:min(2, len(args))], step: 1}
	case "blpop", "brpop":
		return keySpan{keys: args[:len(args)-1], step: 1}
	case "bitop":
		return keySpan{keys: args[1:], step: 1}
	case "xread", "xreadgroup":
		return streamKeys(command, args)
	case "sort":
		return sortKeys(args)
	default:
		return fixedOrCountedKeys(command, args)
	}
}

func fixedOrCountedKeys(command string, args [][]byte) keySpan {
	switch command {
	case "eval", "evalsha":
		if len(args) < 2 {
			return keySpan{}
		}
		return countedKeys(args[1:], 1)
	case "zinterstore", "zunionstore", "zdiffstore":
		if len(args) < 2 {
			return keySpan{}
		}
		span := countedKeys(args[1:], 1)
		span.extra = args[:1]
		return span
	case "sintercard", "sdiffcard", "sunioncard", "zintercard", "zinter", "zdiff", "zunion":
		return countedKeys(args, 1)
	case "msetex":
		return countedKeys(args, 2)
	case "object", "memory", "xgroup", "xinfo":
		if len(args) < 2 {
			return keySpan{}
		}
		return keySpan{keys: args[1:2], step: 1}
	case "acl", "auth", "bgsave", "client", "cluster", "command", "config", "dbsize", "debug", "discard", "echo", "exec", "flushall", "flushdb", "function", "hello", "info", "keys", "latency", "module", "monitor", "multi", "ping", "publish", "pubsub", "psubscribe", "punsubscribe", "quit", "randomkey", "replconf", "replicaof", "reset", "role", "save", "scan", "script", "select", "sentinel", "slaveof", "slowlog", "subscribe", "swapdb", "time", "unsubscribe", "unwatch", "wait":
		return keySpan{}
	default:
		return keySpan{keys: args[:1], step: 1}
	}
}

func countedKeys(args [][]byte, step int) keySpan {
	if len(args) == 0 {
		return keySpan{}
	}
	n, err := strconv.Atoi(string(args[0]))
	if err != nil || n <= 0 || n > (len(args)-1)/step {
		return keySpan{}
	}
	return keySpan{keys: args[1 : 1+n*step], step: step}
}

func streamKeys(command string, args [][]byte) keySpan {
	if command == "xreadgroup" && len(args) >= 3 {
		args = args[3:]
	}
	for i, arg := range args {
		if bytes.EqualFold(arg, []byte("STREAMS")) {
			keysAndIDs := args[i+1:]
			return keySpan{keys: keysAndIDs[:len(keysAndIDs)/2], step: 1}
		}
	}
	return keySpan{}
}

func sortKeys(args [][]byte) keySpan {
	if len(args) == 0 {
		return keySpan{}
	}
	span := keySpan{keys: args[:1], step: 1}
	for i := 1; i+1 < len(args); i++ {
		switch {
		case bytes.EqualFold(args[i], []byte("STORE")):
			span.extra = args[i+1 : i+2]
			return span
		case bytes.EqualFold(args[i], []byte("BY")), bytes.EqualFold(args[i], []byte("GET")):
			i++
		case bytes.EqualFold(args[i], []byte("LIMIT")):
			i += 2
		}
	}
	return span
}
