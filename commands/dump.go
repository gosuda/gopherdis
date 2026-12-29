package commands

import (
	"bytes"
	"strconv"
	"strings"
	"time"

	"github.com/gosuda/gopherdis/db"
	"github.com/gosuda/gopherdis/rdb"
)

func init() {
	reg := func(name string, h CommandHandler, arity int, flags CommandFlags) {
		DefaultTable.Register(&Command{Name: name, Handler: h, Arity: arity, Flags: flags})
	}
	reg("dump", dumpCommand, 2, FlagReadOnly)
	reg("restore", restoreCommand, -4, FlagWrite)
}

// dumpCommand serializes a value into a self describing, checksummed blob.
//
// The payload is the same entry encoding the RDB writer produces, so DUMP and
// the snapshot format stay in step, followed by a version and a CRC64 over
// everything before it.
func dumpCommand(ctx *Context, argv [][]byte) []byte {
	key := string(argv[1])
	obj, expireAt, ok := ctx.DB.GetWithTTL(key)
	if !ok || obj == nil {
		return NullBulkString()
	}

	payload, err := rdb.SerializeDumpPayload(db.DBEntry{Key: key, Val: obj, ExpireAt: expireAt})
	if err != nil {
		return Error("failed to serialize value")
	}
	return BulkString(payload)
}

func restoreCommand(ctx *Context, argv [][]byte) []byte {
	key := string(argv[1])
	ttlMs, err := strconv.ParseInt(string(argv[2]), 10, 64)
	if err != nil {
		return Error("value is not an integer or out of range")
	}
	if ttlMs < 0 {
		return Error("Invalid TTL value, must be >= 0")
	}
	payload := argv[3]

	replace, absTTL := false, false
	for i := 4; i < len(argv); i++ {
		switch strings.ToUpper(string(argv[i])) {
		case "REPLACE":
			replace = true
		case "ABSTTL":
			absTTL = true
		case "IDLETIME", "FREQ":
			if i+1 >= len(argv) {
				return Error("syntax error")
			}
			if _, err := strconv.ParseInt(string(argv[i+1]), 10, 64); err != nil {
				return Error("value is not an integer or out of range")
			}
			i++
		default:
			return Error("syntax error")
		}
	}

	body, ok := rdb.SplitDumpPayload(payload)
	if !ok {
		return Error("DUMP payload version or checksum are wrong")
	}

	ctx.DB.LockKey(key)
	defer ctx.DB.UnlockKey(key)

	if !replace && ctx.DB.Exists(key) {
		return Error("BUSYKEY Target key name already exists.")
	}

	// Replay into a scratch database, then move the single value across. This
	// reuses the snapshot decoder rather than carrying a second parser.
	scratch := db.NewShardedDB()
	if err := rdb.NewDecoder(bytes.NewReader(body)).Load(scratch); err != nil {
		return Error("Bad data format")
	}
	names := scratch.Keys("*")
	if len(names) != 1 {
		return Error("Bad data format")
	}
	restored, _ := scratch.Get(names[0])
	if restored == nil {
		return Error("Bad data format")
	}

	if err := ctx.DB.Set(key, restored); err != nil {
		return Error(err.Error())
	}
	if ttlMs > 0 {
		if absTTL {
			ctx.DB.SetExpireAt(key, ttlMs)
		} else {
			ctx.DB.SetExpire(key, time.Duration(ttlMs)*time.Millisecond)
		}
	}
	return OK()
}
