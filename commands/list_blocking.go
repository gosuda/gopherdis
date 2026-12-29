package commands

import (
	"math"
	"strconv"
	"time"
)

func init() {
	DefaultTable.Register(&Command{
		Name:    "blpop",
		Handler: blpopCommand,
		Arity:   -3,
		Flags:   FlagWrite,
	})
	DefaultTable.Register(&Command{
		Name:    "brpop",
		Handler: brpopCommand,
		Arity:   -3,
		Flags:   FlagWrite,
	})
}

func blpopCommand(ctx *Context, argv [][]byte) []byte {
	return leftBlockingPop.command(ctx, argv)
}

func brpopCommand(ctx *Context, argv [][]byte) []byte {
	return rightBlockingPop.command(ctx, argv)
}

type blockingPop struct {
	verb string
	pop  func(*listView) ([]byte, bool)
}

var (
	leftBlockingPop  = blockingPop{verb: "LPOP", pop: (*listView).LPop}
	rightBlockingPop = blockingPop{verb: "RPOP", pop: (*listView).RPop}
)

type blockingPopResult struct {
	key      string
	val      []byte
	errReply []byte
	popped   bool
}

type blockingPopWait struct {
	ctx         *Context
	keys        []string
	wake        <-chan struct{}
	done        <-chan struct{}
	timeoutCh   <-chan time.Time
	deadline    time.Time
	hasDeadline bool
}

func parseBlockingPopTimeout(text string) (time.Duration, bool, []byte) {
	timeoutSec, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsNaN(timeoutSec) || math.IsInf(timeoutSec, 0) {
		return 0, false, Error("value is not a float or out of range")
	}
	if timeoutSec < 0 {
		return 0, false, Error("timeout is negative")
	}
	if timeoutSec == 0 {
		return 0, false, nil
	}
	if timeoutSec > float64(math.MaxInt64)/float64(time.Second) {
		return 0, false, Error("timeout is out of range")
	}
	duration := time.Duration(timeoutSec * float64(time.Second))
	if duration < 0 {
		return 0, false, Error("timeout is out of range")
	}
	return duration, true, nil
}

func (op blockingPop) try(ctx *Context, keys []string) blockingPopResult {
	for _, key := range keys {
		ql, errReply := getListView(ctx, key)
		if errReply != nil {
			return blockingPopResult{errReply: errReply}
		}
		if ql == nil {
			continue
		}
		val, found := op.pop(ql)
		if !found {
			continue
		}
		if ql.Len() == 0 {
			ctx.DB.Del(key)
		}
		return blockingPopResult{key: key, val: val, popped: true}
	}
	return blockingPopResult{}
}

func (op blockingPop) popReply(ctx *Context, result blockingPopResult) []byte {
	ctx.Propagate([][]byte{[]byte(op.verb), []byte(result.key)})
	return Array([][]byte{BulkString([]byte(result.key)), BulkString(result.val)})
}

func (op blockingPop) command(ctx *Context, argv [][]byte) []byte {
	timeout, hasDeadline, errReply := parseBlockingPopTimeout(string(argv[len(argv)-1]))
	if errReply != nil {
		ctx.Propagate(nil)
		return errReply
	}

	keys := make([]string, len(argv)-2)
	for i := range keys {
		keys[i] = string(argv[i+1])
	}

	done := ctx.Done
	select {
	case <-done:
		ctx.Propagate(nil)
		return NullArray()
	default:
	}

	if ctx.InTxExecution {
		unlockKeys := ctx.DB.LockKeys(keys...)
		result := op.try(ctx, keys)
		unlockKeys()
		if result.errReply != nil {
			ctx.Propagate(nil)
			return result.errReply
		}
		if result.popped {
			return op.popReply(ctx, result)
		}
		ctx.Propagate(nil)
		return NullArray()
	}

	wake, unregister := ctx.DB.RegisterListWaiter(keys...)
	defer unregister()

	unlockKeys := ctx.DB.LockKeys(keys...)
	result := op.try(ctx, keys)
	unlockKeys()
	if result.errReply != nil {
		ctx.Propagate(nil)
		return result.errReply
	}
	if result.popped {
		return op.popReply(ctx, result)
	}

	var timeoutCh <-chan time.Time
	var deadline time.Time
	if hasDeadline {
		deadline = time.Now().Add(timeout)
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		timeoutCh = timer.C
	}

	result = op.awaitPop(blockingPopWait{ctx: ctx, keys: keys, wake: wake, done: done, timeoutCh: timeoutCh, deadline: deadline, hasDeadline: hasDeadline})
	if result.errReply != nil {
		ctx.Propagate(nil)
		return result.errReply
	}
	if result.popped {
		return op.popReply(ctx, result)
	}
	ctx.Propagate(nil)
	return NullArray()
}

func (op blockingPop) awaitPop(wait blockingPopWait) blockingPopResult {
	wait.ctx.DB.EndTx()
	for {
		select {
		case <-wait.timeoutCh:
			wait.ctx.DB.BeginTx()
			return blockingPopResult{}
		case <-wait.done:
			wait.ctx.DB.BeginTx()
			return blockingPopResult{}
		case <-wait.wake:
		}
		select {
		case <-wait.done:
			wait.ctx.DB.BeginTx()
			return blockingPopResult{}
		default:
		}
		if wait.hasDeadline && !time.Now().Before(wait.deadline) {
			wait.ctx.DB.BeginTx()
			return blockingPopResult{}
		}

		wait.ctx.DB.BeginTx()
		unlockKeys := wait.ctx.DB.LockKeys(wait.keys...)
		result := op.try(wait.ctx, wait.keys)
		unlockKeys()
		if result.errReply != nil || result.popped {
			return result
		}
		wait.ctx.DB.EndTx()
	}
}
