package commands

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gosuda/gopherdis/db"
)

func TestStreamCommands(t *testing.T) {
	database := db.NewShardedDB()
	ctx := &Context{DB: database}

	// 1. XADD mystream 1000-0 sensor_id 1 temp 25.5 -> returns $6\r\n1000-0\r\n
	res := DefaultTable.Execute(ctx, [][]byte{
		[]byte("XADD"), []byte("mystream"), []byte("1000-0"),
		[]byte("sensor_id"), []byte("1"), []byte("temp"), []byte("25.5"),
	})
	if string(res) != "$6\r\n1000-0\r\n" {
		t.Fatalf("expected $6\\r\\n1000-0\\r\\n, got %q", res)
	}

	// 2. XADD mystream 1000-1 sensor_id 2 temp 26.0
	res = DefaultTable.Execute(ctx, [][]byte{
		[]byte("XADD"), []byte("mystream"), []byte("1000-1"),
		[]byte("sensor_id"), []byte("2"), []byte("temp"), []byte("26.0"),
	})
	if string(res) != "$6\r\n1000-1\r\n" {
		t.Fatalf("expected $6\\r\\n1000-1\\r\\n, got %q", res)
	}

	// 3. XLEN mystream -> returns :2
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("XLEN"), []byte("mystream")})
	if string(res) != ":2\r\n" {
		t.Fatalf("expected :2, got %q", res)
	}

	// 4. XRANGE mystream - +
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("XRANGE"), []byte("mystream"), []byte("-"), []byte("+")})
	if !strings.HasPrefix(string(res), "*2\r\n") {
		t.Fatalf("expected *2 array from XRANGE, got %q", res)
	}

	// 5. XGROUP CREATE mystream mygroup $
	res = DefaultTable.Execute(ctx, [][]byte{
		[]byte("XGROUP"), []byte("CREATE"), []byte("mystream"), []byte("mygroup"), []byte("0"),
	})
	if string(res) != "+OK\r\n" {
		t.Fatalf("expected +OK on XGROUP CREATE, got %q", res)
	}

	// 6. XREADGROUP GROUP mygroup consumer1 COUNT 1 STREAMS mystream >
	res = DefaultTable.Execute(ctx, [][]byte{
		[]byte("XREADGROUP"), []byte("GROUP"), []byte("mygroup"), []byte("consumer1"),
		[]byte("COUNT"), []byte("1"), []byte("STREAMS"), []byte("mystream"), []byte(">"),
	})
	if !strings.Contains(string(res), "1000-0") {
		t.Fatalf("expected 1000-0 in XREADGROUP reply, got %q", res)
	}

	// 7. XACK mystream mygroup 1000-0
	res = DefaultTable.Execute(ctx, [][]byte{
		[]byte("XACK"), []byte("mystream"), []byte("mygroup"), []byte("1000-0"),
	})
	if string(res) != ":1\r\n" {
		t.Fatalf("expected :1 on XACK, got %q", res)
	}

	// 8. XDEL mystream 1000-1
	res = DefaultTable.Execute(ctx, [][]byte{
		[]byte("XDEL"), []byte("mystream"), []byte("1000-1"),
	})
	if string(res) != ":1\r\n" {
		t.Fatalf("expected :1 on XDEL, got %q", res)
	}

	// 9. XLEN mystream -> now :1
	res = DefaultTable.Execute(ctx, [][]byte{[]byte("XLEN"), []byte("mystream")})
	if string(res) != ":1\r\n" {
		t.Fatalf("expected :1 after XDEL, got %q", res)
	}
}

func TestStream_XReadBlocking(t *testing.T) {
	database := db.NewShardedDB()
	ctxA := &Context{DB: database}
	ctxB := &Context{DB: database}

	doneCh := make(chan []byte)

	// Client A blocks on XREAD with BLOCK 1000ms
	go func() {
		res := DefaultTable.Execute(ctxA, [][]byte{
			[]byte("XREAD"), []byte("BLOCK"), []byte("1000"), []byte("STREAMS"), []byte("event_stream"), []byte("0"),
		})
		doneCh <- res
	}()

	time.Sleep(20 * time.Millisecond)

	// Client B adds entry
	DefaultTable.Execute(ctxB, [][]byte{
		[]byte("XADD"), []byte("event_stream"), []byte("2000-0"), []byte("msg"), []byte("hello"),
	})

	select {
	case res := <-doneCh:
		if !strings.Contains(string(res), "2000-0") {
			t.Fatalf("expected 2000-0 in XREAD block reply, got %q", res)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("XREAD block timed out")
	}
}

func TestStream_XReadBlockWakesWhenAddRacesRegistration(t *testing.T) {
	for iter := 0; iter < 25; iter++ {
		database := db.NewShardedDB()
		DefaultTable.Execute(&Context{DB: database}, [][]byte{
			[]byte("XADD"), []byte("skey"), []byte("1000-0"), []byte("f"), []byte("v0"),
		})

		doneCh := make(chan []byte, 1)
		go func() {
			ctx := &Context{DB: database}
			doneCh <- DefaultTable.Execute(ctx, [][]byte{
				[]byte("XREAD"), []byte("BLOCK"), []byte("3000"), []byte("STREAMS"), []byte("skey"), []byte("1000-0"),
			})
		}()
		DefaultTable.Execute(&Context{DB: database}, [][]byte{
			[]byte("XADD"), []byte("skey"), []byte("1000-1"), []byte("msg"), []byte("hello"),
		})

		select {
		case res := <-doneCh:
			if !strings.Contains(string(res), "1000-1") {
				t.Fatalf("iter %d: expected 1000-1 in blocked reply, got %q", iter, res)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("iter %d: blocked XREAD lost wakeup", iter)
		}
	}
}

func TestStream_XReadBlockMissingStreamTimesOutWithoutCreatingKey(t *testing.T) {
	database := db.NewShardedDB()
	ctx := &Context{DB: database}

	res := DefaultTable.Execute(ctx, [][]byte{
		[]byte("XREAD"), []byte("BLOCK"), []byte("150"), []byte("STREAMS"), []byte("missing"), []byte("0"),
	})
	if string(res) != "*-1\r\n" {
		t.Fatalf("expected null array on BLOCK timeout, got %q", res)
	}
	if _, exists := database.Get("missing"); exists {
		t.Fatalf("blocked XREAD on a missing stream created the key")
	}

	doneCh := make(chan []byte, 1)
	go func() {
		rctx := &Context{DB: database}
		doneCh <- DefaultTable.Execute(rctx, [][]byte{
			[]byte("XREAD"), []byte("BLOCK"), []byte("2000"), []byte("STREAMS"), []byte("later"), []byte("0"),
		})
	}()
	time.Sleep(20 * time.Millisecond)
	DefaultTable.Execute(ctx, [][]byte{
		[]byte("XADD"), []byte("later"), []byte("2000-0"), []byte("msg"), []byte("hi"),
	})
	select {
	case res := <-doneCh:
		if !strings.Contains(string(res), "2000-0") {
			t.Fatalf("expected 2000-0 on missing-stream wakeup, got %q", res)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("blocked XREAD on missing stream did not wake")
	}
}

func TestStream_XReadBlockDollarIDAndCursor(t *testing.T) {
	database := db.NewShardedDB()
	ctx := &Context{DB: database}
	DefaultTable.Execute(ctx, [][]byte{
		[]byte("XADD"), []byte("skey"), []byte("1000-0"), []byte("f"), []byte("old"),
	})

	doneCh := make(chan []byte, 1)
	go func() {
		rctx := &Context{DB: database}
		doneCh <- DefaultTable.Execute(rctx, [][]byte{
			[]byte("XREAD"), []byte("BLOCK"), []byte("2000"), []byte("STREAMS"), []byte("skey"), []byte("$"),
		})
	}()
	time.Sleep(20 * time.Millisecond)
	DefaultTable.Execute(ctx, [][]byte{
		[]byte("XADD"), []byte("skey"), []byte("1000-1"), []byte("f"), []byte("new"),
	})

	select {
	case res := <-doneCh:
		if !strings.Contains(string(res), "1000-1") || strings.Contains(string(res), "1000-0") {
			t.Fatalf("expected only 1000-1 for $ cursor, got %q", res)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("blocked XREAD $ did not wake")
	}

	res := DefaultTable.Execute(ctx, [][]byte{
		[]byte("XREAD"), []byte("STREAMS"), []byte("skey"), []byte("1000-1"),
	})
	if string(res) != "*0\r\n" {
		t.Fatalf("expected empty reply after 1000-1 cursor, got %q", res)
	}

	DefaultTable.Execute(ctx, [][]byte{
		[]byte("XADD"), []byte("skey"), []byte("1000-2"), []byte("f"), []byte("third"),
	})
	res = DefaultTable.Execute(ctx, [][]byte{
		[]byte("XREAD"), []byte("STREAMS"), []byte("skey"), []byte("1000-1"),
	})
	if !strings.Contains(string(res), "1000-2") || strings.Contains(string(res), "1000-1") {
		t.Fatalf("expected only 1000-2 after cursor advance, got %q", res)
	}
}

func TestStream_XReadBlockWakesOnSecondKey(t *testing.T) {
	database := db.NewShardedDB()
	ctx := &Context{DB: database}
	DefaultTable.Execute(ctx, [][]byte{
		[]byte("XADD"), []byte("k1"), []byte("1000-0"), []byte("f"), []byte("v1"),
	})
	DefaultTable.Execute(ctx, [][]byte{
		[]byte("XADD"), []byte("k2"), []byte("1000-0"), []byte("f"), []byte("v2"),
	})

	doneCh := make(chan []byte, 1)
	go func() {
		rctx := &Context{DB: database}
		doneCh <- DefaultTable.Execute(rctx, [][]byte{
			[]byte("XREAD"), []byte("BLOCK"), []byte("2000"), []byte("STREAMS"),
			[]byte("k1"), []byte("k2"), []byte("1000-0"), []byte("1000-0"),
		})
	}()
	time.Sleep(20 * time.Millisecond)
	DefaultTable.Execute(ctx, [][]byte{
		[]byte("XADD"), []byte("k2"), []byte("1000-1"), []byte("f"), []byte("only2"),
	})

	select {
	case res := <-doneCh:
		if !strings.Contains(string(res), "only2") {
			t.Fatalf("expected wakeup from k2, got %q", res)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("blocked XREAD on second key did not wake")
	}
}

func TestStream_XGroupCreateConcurrentWithXAdd(t *testing.T) {
	for iter := 0; iter < 50; iter++ {
		database := db.NewShardedDB()
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		var createRes, addRes []byte
		go func() {
			defer wg.Done()
			<-start
			createRes = DefaultTable.Execute(&Context{DB: database}, [][]byte{
				[]byte("XGROUP"), []byte("CREATE"), []byte("ck"), []byte("grp"), []byte("0"),
			})
		}()
		go func() {
			defer wg.Done()
			<-start
			addRes = DefaultTable.Execute(&Context{DB: database}, [][]byte{
				[]byte("XADD"), []byte("ck"), []byte("1000-0"), []byte("f"), []byte("v"),
			})
		}()
		close(start)
		wg.Wait()

		if len(addRes) == 0 || addRes[0] == '-' || !strings.Contains(string(addRes), "1000-0") {
			t.Fatalf("iter %d: XADD reply = %q", iter, addRes)
		}
		if string(createRes) != "+OK\r\n" {
			t.Fatalf("iter %d: XGROUP CREATE reply = %q", iter, createRes)
		}
		ctx := &Context{DB: database}
		if res := DefaultTable.Execute(ctx, [][]byte{[]byte("XLEN"), []byte("ck")}); string(res) != ":1\r\n" {
			t.Fatalf("iter %d: expected XLEN 1, got %q", iter, res)
		}
		res := DefaultTable.Execute(ctx, [][]byte{
			[]byte("XGROUP"), []byte("CREATE"), []byte("ck"), []byte("grp"), []byte("0"),
		})
		if !strings.Contains(string(res), "BUSYGROUP") {
			t.Fatalf("iter %d: expected existing group after concurrent create, got %q", iter, res)
		}
	}
}
