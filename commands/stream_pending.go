package commands

import (
	"errors"
	"strconv"
	"strings"

	"github.com/gosuda/gopherdis/datastruct/stream"
)

func init() {
	DefaultTable.Register(&Command{
		Name:    "xautoclaim",
		Handler: xautoclaimCommand,
		Arity:   -6,
		Flags:   FlagWrite,
	})
	DefaultTable.Register(&Command{
		Name:    "xsetid",
		Handler: xsetidCommand,
		Arity:   -3,
		Flags:   FlagWrite,
	})
}

func parseStreamIDStrict(text string) (stream.StreamID, error) {
	switch text {
	case "-":
		return stream.ZeroID, nil
	case "+":
		return stream.MaxID, nil
	}
	parts := strings.Split(text, "-")
	if len(parts) > 2 {
		return stream.ZeroID, stream.ErrInvalidIDFormat
	}
	ms, err := strconv.ParseUint(parts[0], 10, 64)
	if err != nil {
		return stream.ZeroID, stream.ErrInvalidIDFormat
	}
	var seq uint64
	if len(parts) == 2 {
		seq, err = strconv.ParseUint(parts[1], 10, 64)
		if err != nil {
			return stream.ZeroID, stream.ErrInvalidIDFormat
		}
	}
	return stream.StreamID{Ms: ms, Seq: seq}, nil
}

func parseAutoClaimStart(text string) (stream.StreamID, bool, error) {
	if strings.HasPrefix(text, "(") {
		id, err := parseStreamIDStrict(text[1:])
		if err != nil {
			return id, true, err
		}
		if id == stream.MaxID {
			return stream.ZeroID, true, errors.New("invalid start ID for the interval")
		}
		return id, true, nil
	}
	id, err := parseStreamIDStrict(text)
	return id, false, err
}

func xautoclaimCommand(ctx *Context, argv [][]byte) []byte {
	key := string(argv[1])
	groupName := string(argv[2])
	consumerName := string(argv[3])
	minIdleMs, err := strconv.ParseInt(string(argv[4]), 10, 64)
	if err != nil {
		return Error("value is not an integer or out of range")
	}
	if minIdleMs < 0 {
		minIdleMs = 0
	}
	startID, exclusive, err := parseAutoClaimStart(string(argv[5]))
	if err != nil {
		return Error(err.Error())
	}

	count := int64(100)
	justID := false
	for i := 6; i < len(argv); i++ {
		switch strings.ToUpper(string(argv[i])) {
		case "COUNT":
			if i+1 >= len(argv) {
				return Error("syntax error in XAUTOCLAIM")
			}
			c, err := strconv.ParseInt(string(argv[i+1]), 10, 64)
			if err != nil {
				return Error("value is not an integer or out of range")
			}
			if c <= 0 {
				return Error("COUNT must be positive")
			}
			count = c
			i++
		case "JUSTID":
			justID = true
		default:
			return Error("syntax error in XAUTOCLAIM")
		}
	}

	ctx.DB.LockKey(key)
	defer ctx.DB.UnlockKey(key)

	s, errReply := getOrCreateStream(ctx, key, false)
	if errReply != nil {
		return errReply
	}
	if s == nil {
		return Error("NOGROUP No such consumer group '" + groupName + "' for key '" + key + "'")
	}

	claim := s.AutoClaim
	switch {
	case justID && exclusive:
		claim = s.AutoClaimJustIDExclusive
	case justID:
		claim = s.AutoClaimJustID
	case exclusive:
		claim = s.AutoClaimExclusive
	default:
		claim = s.AutoClaim
	}
	result, ok := claim(groupName, consumerName, minIdleMs, startID, count)
	if !ok {
		return Error("NOGROUP No such consumer group '" + groupName + "' for key '" + key + "'")
	}

	var claimedReply []byte
	if justID {
		claimedIDs := make([][]byte, 0, len(result.Claimed))
		for _, entry := range result.Claimed {
			claimedIDs = append(claimedIDs, BulkString([]byte(entry.ID.String())))
		}
		claimedReply = Array(claimedIDs)
	} else {
		claimedReply = formatStreamEntries(result.Claimed)
	}
	deletedIDs := make([][]byte, 0, len(result.Deleted))
	for _, id := range result.Deleted {
		deletedIDs = append(deletedIDs, BulkString([]byte(id.String())))
	}

	return Array([][]byte{
		BulkString([]byte(result.NextID.String())),
		claimedReply,
		Array(deletedIDs),
	})
}

func xsetidCommand(ctx *Context, argv [][]byte) []byte {
	key := string(argv[1])
	id, err := parseStreamIDStrict(string(argv[2]))
	if err != nil {
		return Error(err.Error())
	}

	var update stream.LastIDUpdate
	for i := 3; i < len(argv); i++ {
		switch strings.ToUpper(string(argv[i])) {
		case "ENTRIESADDED":
			if update.HasEntriesAdded || i+1 >= len(argv) {
				return Error("syntax error in XSETID")
			}
			n, err := strconv.ParseInt(string(argv[i+1]), 10, 64)
			if err != nil {
				return Error("value is not an integer or out of range")
			}
			if n < 0 {
				return Error("value is not an integer or out of range")
			}
			update.EntriesAdded = n
			update.HasEntriesAdded = true
			i++
		case "MAXDELETEDID":
			if update.HasMaxDeletedID || i+1 >= len(argv) {
				return Error("syntax error in XSETID")
			}
			maxDeletedID, err := parseStreamIDStrict(string(argv[i+1]))
			if err != nil {
				return Error(err.Error())
			}
			update.MaxDeletedID = maxDeletedID
			update.HasMaxDeletedID = true
			i++
		default:
			return Error("syntax error in XSETID")
		}
	}
	if update.HasMaxDeletedID && update.MaxDeletedID.Compare(id) > 0 {
		return Error(stream.ErrMaxDeletedBeyondID.Error())
	}

	ctx.DB.LockKey(key)
	defer ctx.DB.UnlockKey(key)

	s, errReply := getOrCreateStream(ctx, key, false)
	if errReply != nil {
		return errReply
	}
	if s == nil {
		return Error("no such key")
	}
	if err := s.SetLastID(id, update); err != nil {
		return Error(err.Error())
	}
	return OK()
}
