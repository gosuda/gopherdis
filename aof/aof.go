package aof

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gosuda/gopherdis/commands"
	"github.com/gosuda/gopherdis/db"
	"github.com/gosuda/gopherdis/parser"
)

var (
	errAOFClosed         = errors.New("aof: closed")
	errRewriteInProgress = errors.New("aof: rewrite already in progress")
)

// FsyncPolicy defines the disk synchronization strategy.
type FsyncPolicy int

const (
	FsyncNo       FsyncPolicy = 0 // Let OS decide when to flush
	FsyncEverySec FsyncPolicy = 1 // Flush every second in background
	FsyncAlways   FsyncPolicy = 2 // Flush on every write command
)

// AOF manages append-only file persistence, double-buffering, and background rewriting.
type AOF struct {
	filePath    string
	file        *os.File
	fsyncPolicy FsyncPolicy
	currentSize atomic.Int64

	doubleBuf *DoubleBuffer

	mu          sync.Mutex
	closed      bool
	isRewriting bool
	rewriteBuf  [][]byte
	rewriteGate sync.Mutex

	cronStopCh  chan struct{}
	cronRunning bool
	cronMu      sync.Mutex
}

// OpenAOF initializes or opens an AOF file with the specified fsync policy.
func OpenAOF(filePath string, policy FsyncPolicy) (*AOF, error) {
	file, err := os.OpenFile(filePath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}

	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, err
	}

	a := &AOF{
		filePath:    filePath,
		file:        file,
		fsyncPolicy: policy,
		doubleBuf:   NewDoubleBuffer(file, DefaultBufferSize),
	}
	a.currentSize.Store(info.Size())

	if policy == FsyncEverySec {
		a.StartFsyncCron(time.Second)
	}

	return a, nil
}

// CurrentSize returns the current AOF file size in bytes.
func (a *AOF) CurrentSize() int64 {
	return a.currentSize.Load()
}

// Feed receives a write command and writes it into the lock-free double buffer.
func (a *AOF) Feed(argv [][]byte) error {
	if len(argv) == 0 {
		return nil
	}
	encoded := encodeCommand(argv)
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed || a.doubleBuf == nil {
		return errAOFClosed
	}
	n, err := a.doubleBuf.Write(encoded)
	if err != nil {
		return err
	}
	a.currentSize.Add(int64(n))
	if a.isRewriting {
		a.rewriteBuf = append(a.rewriteBuf, encoded)
	}
	if a.fsyncPolicy == FsyncAlways {
		if err := a.flushLocked(); err != nil {
			return err
		}
		if a.file != nil {
			return a.file.Sync()
		}
	}
	return nil
}

// flushLocked flushes the double buffer. Caller must hold a.mu.
func (a *AOF) flushLocked() error {
	if a.doubleBuf == nil {
		return nil
	}
	return a.doubleBuf.Flush()
}

// Flush forces swapping and flushing of the double buffer.
func (a *AOF) Flush() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return nil
	}
	return a.flushLocked()
}

// Sync forces physical disk sync (fsync).
func (a *AOF) Sync() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return nil
	}
	if err := a.flushLocked(); err != nil {
		return err
	}
	if a.file != nil {
		return a.file.Sync()
	}
	return nil
}

// StartFsyncCron starts background cron for FsyncEverySec.
func (a *AOF) StartFsyncCron(interval time.Duration) {
	if interval <= 0 {
		return
	}
	a.cronMu.Lock()
	defer a.cronMu.Unlock()

	if a.cronRunning {
		return
	}
	a.mu.Lock()
	closed := a.closed
	a.mu.Unlock()
	if closed {
		return
	}
	a.cronStopCh = make(chan struct{})
	a.cronRunning = true
	stopCh := a.cronStopCh

	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				_ = a.Sync()
			case <-stopCh:
				return
			}
		}
	}()
}

// StopFsyncCron stops background cron.
func (a *AOF) StopFsyncCron() {
	a.cronMu.Lock()
	defer a.cronMu.Unlock()

	if !a.cronRunning {
		return
	}
	close(a.cronStopCh)
	a.cronRunning = false
}

// Rewrite performs BGREWRITEAOF by taking lightweight shard snapshots (minimizing lock hold time),
// streaming data to a temporary file, merging incoming write buffers, and atomically replacing the AOF.
func (a *AOF) Rewrite(targetDB *db.ShardedDB) error {
	if !a.rewriteGate.TryLock() {
		return errRewriteInProgress
	}
	defer a.rewriteGate.Unlock()

	tempPath := a.filePath + ".temp"
	tempFile, err := os.OpenFile(tempPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	defer func() { _ = tempFile.Close(); _ = os.Remove(tempPath) }()

	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return errAOFClosed
	}
	a.mu.Unlock()

	targetDB.BeginTx()

	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		targetDB.EndTx()
		return errAOFClosed
	}
	a.isRewriting = true
	a.rewriteBuf = make([][]byte, 0, 1024)
	a.mu.Unlock()

	bufWriter := bufio.NewWriterSize(tempFile, 64*1024)

	snapErr := targetDB.ForEachShardSnapshot(func(entries []db.DBEntry) error {
		for _, entry := range entries {
			if err := writeEntryToRESP(bufWriter, entry); err != nil {
				return err
			}
		}
		return nil
	})

	targetDB.EndTx()
	if snapErr != nil {
		a.mu.Lock()
		a.isRewriting = false
		a.rewriteBuf = nil
		a.mu.Unlock()
		return snapErr
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		a.isRewriting = false
		a.rewriteBuf = nil
		return errAOFClosed
	}
	return a.finishRewriteLocked(tempPath, tempFile, bufWriter)
}

// finishRewriteLocked completes the rewrite while holding a.mu. Caller must hold a.mu.
func (a *AOF) finishRewriteLocked(tempPath string, tempFile *os.File, bufWriter *bufio.Writer) error {
	diffCmds := a.rewriteBuf
	a.rewriteBuf = nil
	a.isRewriting = false

	for _, cmdBytes := range diffCmds {
		if _, err := bufWriter.Write(cmdBytes); err != nil {
			return err
		}
	}

	if err := bufWriter.Flush(); err != nil {
		return err
	}

	if err := tempFile.Sync(); err != nil {
		return err
	}

	if err := tempFile.Close(); err != nil {
		return err
	}

	if a.doubleBuf != nil {
		if err := a.doubleBuf.Flush(); err != nil {
			return err
		}
	}

	newFile, err := os.OpenFile(tempPath, os.O_RDWR|os.O_APPEND, 0)
	if err != nil {
		return err
	}
	info, err := newFile.Stat()
	if err != nil {
		return errors.Join(err, newFile.Close())
	}
	if err := os.Rename(tempPath, a.filePath); err != nil {
		return errors.Join(err, newFile.Close())
	}
	oldBuffer, oldFile := a.doubleBuf, a.file
	a.file = newFile
	a.doubleBuf = NewDoubleBuffer(newFile, DefaultBufferSize)
	a.currentSize.Store(info.Size())
	return errors.Join(oldBuffer.Close(), oldFile.Close())
}

// Load replays commands from the AOF file into the target database.
func (a *AOF) Load(targetDB *db.ShardedDB) error {
	_ = a.Flush()

	file, err := os.Open(a.filePath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer file.Close()

	reader := bufio.NewReaderSize(file, 64*1024)
	ctx := &commands.Context{DB: targetDB}

	for {
		argv, err := parser.ParseRequest(reader, nil)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return fmt.Errorf("aof parse error: %w", err)
		}
		if len(argv) == 0 {
			continue
		}

		commands.DefaultTable.Execute(ctx, argv)
	}

	return nil
}

// Close closes the AOF file and terminates background cron jobs.
func (a *AOF) Close() error {
	a.StopFsyncCron()
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return nil
	}
	a.closed = true
	if a.doubleBuf != nil {
		_ = a.doubleBuf.Close()
	}
	var err error
	if a.file != nil {
		_ = a.file.Sync()
		err = a.file.Close()
	}
	return err
}
