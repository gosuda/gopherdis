package commands

import (
	"bytes"

	"github.com/gosuda/gopherdis/datastruct/hll"
	"github.com/gosuda/gopherdis/object"
)

func init() {
	DefaultTable.Register(&Command{
		Name:    "pfadd",
		Handler: pfaddCommand,
		Arity:   -2,
		Flags:   FlagWrite | FlagFast,
	})
	DefaultTable.Register(&Command{
		Name:    "pfcount",
		Handler: pfcountCommand,
		Arity:   -2,
		Flags:   FlagReadOnly,
	})
	DefaultTable.Register(&Command{
		Name:    "pfmerge",
		Handler: pfmergeCommand,
		Arity:   -2,
		Flags:   FlagWrite,
	})
}

func hllOwned(raw []byte) *hll.HLL {
	if len(raw) >= hll.HLL_DENSE_SIZE+2 {
		return hll.FromBytes(bytes.Clone(raw))
	}
	return hll.FromBytes(raw)
}

func pfaddCommand(ctx *Context, argv [][]byte) []byte {
	key := string(argv[1])
	var h *hll.HLL

	ctx.DB.LockKey(key)
	defer ctx.DB.UnlockKey(key)

	obj, exists := ctx.DB.Get(key)
	if exists {
		if obj.Type != object.OBJ_STRING {
			return Error("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		h = hllOwned(obj.Bytes())
	} else {
		h = hll.NewHLL()
	}

	updated := false
	for i := 2; i < len(argv); i++ {
		if h.Add(argv[i]) {
			updated = true
		}
	}

	if !exists {
		_ = ctx.DB.Set(key, object.CreateObject(object.OBJ_STRING, h.Bytes()))
	} else if updated {
		_ = ctx.DB.SetKeepTTL(key, object.CreateObject(object.OBJ_STRING, h.Bytes()))
	}

	if updated {
		return Integer(1)
	}
	return Integer(0)
}

func pfcountCommand(ctx *Context, argv [][]byte) []byte {
	if len(argv) == 2 {
		key := string(argv[1])

		ctx.DB.LockKey(key)
		defer ctx.DB.UnlockKey(key)

		obj, exists := ctx.DB.Get(key)
		if !exists {
			return Integer(0)
		}
		if obj.Type != object.OBJ_STRING {
			return Error("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		h := hllOwned(obj.Bytes())
		return Integer(int64(h.Count()))
	}

	merged := hll.NewHLL()
	for i := 1; i < len(argv); i++ {
		key := string(argv[i])
		obj, exists := ctx.DB.Get(key)
		if exists {
			if obj.Type != object.OBJ_STRING {
				return Error("WRONGTYPE Operation against a key holding the wrong kind of value")
			}
			h := hll.FromBytes(obj.Bytes())
			merged.Merge(h)
		}
	}

	return Integer(int64(merged.Count()))
}

func pfmergeCommand(ctx *Context, argv [][]byte) []byte {
	destKey := string(argv[1])

	ctx.DB.LockKey(destKey)
	defer ctx.DB.UnlockKey(destKey)

	merged := hll.NewHLL()

	destObj, exists := ctx.DB.Get(destKey)
	if exists {
		if destObj.Type != object.OBJ_STRING {
			return Error("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		merged.Merge(hll.FromBytes(destObj.Bytes()))
	}

	for i := 2; i < len(argv); i++ {
		srcKey := string(argv[i])
		obj, exists := ctx.DB.Get(srcKey)
		if exists {
			if obj.Type != object.OBJ_STRING {
				return Error("WRONGTYPE Operation against a key holding the wrong kind of value")
			}
			merged.Merge(hll.FromBytes(obj.Bytes()))
		}
	}

	_ = ctx.DB.Set(destKey, object.CreateObject(object.OBJ_STRING, merged.Bytes()))
	return OK()
}
