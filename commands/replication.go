package commands

import (
	"strconv"
	"strings"
	"time"
)

func init() {
	DefaultTable.Register(&Command{
		Name:    "replicaof",
		Handler: replicaofCommand,
		Arity:   3,
		Flags:   FlagAdmin,
	})
	DefaultTable.Register(&Command{
		Name:    "slaveof",
		Handler: replicaofCommand,
		Arity:   3,
		Flags:   FlagAdmin,
	})
	DefaultTable.Register(&Command{
		Name:    "role",
		Handler: roleCommand,
		Arity:   1,
		Flags:   FlagReadOnly | FlagAdmin,
	})
	DefaultTable.Register(&Command{
		Name:    "replconf",
		Handler: replconfCommand,
		Arity:   -1,
		Flags:   FlagAdmin,
	})
	DefaultTable.Register(&Command{
		Name:    "wait",
		Handler: waitCommand,
		Arity:   3,
		Flags:   FlagReadOnly | FlagAdmin,
	})
}

func replicaofCommand(ctx *Context, argv [][]byte) []byte {
	if ctx.Replication == nil {
		return Error("replication is disabled")
	}

	host := string(argv[1])
	portStr := string(argv[2])

	if strings.ToLower(host) == "no" && strings.ToLower(portStr) == "one" {
		ctx.Replication.ReplicaOf("no", 0)
		return OK()
	}

	port, err := strconv.Atoi(portStr)
	if err != nil {
		return Error("invalid port")
	}

	ctx.Replication.ReplicaOf(host, port)
	return OK()
}

func roleCommand(ctx *Context, argv [][]byte) []byte {
	if ctx.Replication == nil {
		// Default master role
		return Array([][]byte{
			BulkString([]byte("master")),
			Integer(0),
			Array(nil),
		})
	}

	role := ctx.Replication.Role()
	return Array([][]byte{
		BulkString([]byte(role)),
		Integer(0),
		Array(nil),
	})
}

func replconfCommand(ctx *Context, argv [][]byte) []byte {
	return OK()
}

func waitCommand(ctx *Context, argv [][]byte) []byte {
	if len(argv) != 3 {
		return Error("wrong number of arguments for 'wait' command")
	}
	numReplicas, err := strconv.Atoi(string(argv[1]))
	if err != nil || numReplicas < 0 {
		return Error("value is not an integer or out of range")
	}
	timeoutMs, err := strconv.ParseInt(string(argv[2]), 10, 64)
	if err != nil || timeoutMs < 0 || timeoutMs > 1<<62/time.Millisecond.Nanoseconds() {
		return Error("value is not an integer or out of range")
	}
	if ctx == nil || ctx.Replication == nil {
		return Integer(0)
	}
	waiter, ok := ctx.Replication.(replicationWaiter)
	if !ok {
		return Integer(0)
	}
	target := ctx.replOffset
	if numReplicas == 0 || ctx.InTxExecution || (ctx.Tx != nil && ctx.Tx.InMulti) {
		return Integer(int64(waiter.ReplicaACKCount(target)))
	}
	timeout := time.Duration(timeoutMs) * time.Millisecond
	return Integer(int64(waiter.WaitForReplicas(target, numReplicas, timeout, ctx.Done)))
}
