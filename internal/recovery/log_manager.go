package recovery

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/Khalid6468/nebulastore/internal/common"
	"github.com/Khalid6468/nebulastore/internal/observe"
)

// Log record types.
const (
	RecInvalid byte = iota
	RecBegin
	RecCommit
	RecAbort
	RecInsert // heap insert: pageID, slot, tuple bytes
	RecDelete // heap delete: pageID, slot, old tuple bytes
	RecUpdate // heap update: pageID, slot, old bytes, new bytes
	RecCheckpoint
	RecCLR // compensation log record after undo
)

// LogRecord is one WAL entry.
type LogRecord struct {
	LSN      common.LSN
	PrevLSN  common.LSN
	TxnID    common.TxnID
	Type     byte
	PageID   common.PageID
	SlotID   uint16
	Body     []byte // type-specific payload
}

// Encode: len:u32 | lsn:u64 | prev:u64 | txn:u64 | type:u8 | page:u32 | slot:u16 | body
func (r *LogRecord) Encode() []byte {
	body := r.Body
	n := 4 + 8 + 8 + 8 + 1 + 4 + 2 + len(body)
	buf := make([]byte, n)
	binary.LittleEndian.PutUint32(buf[0:4], uint32(n-4))
	binary.LittleEndian.PutUint64(buf[4:12], uint64(r.LSN))
	binary.LittleEndian.PutUint64(buf[12:20], uint64(r.PrevLSN))
	binary.LittleEndian.PutUint64(buf[20:28], uint64(r.TxnID))
	buf[28] = r.Type
	binary.LittleEndian.PutUint32(buf[29:33], uint32(r.PageID))
	binary.LittleEndian.PutUint16(buf[33:35], r.SlotID)
	copy(buf[35:], body)
	return buf
}

func DecodeLogRecord(buf []byte) (*LogRecord, error) {
	if len(buf) < 31 {
		return nil, errors.New("recovery: short log record")
	}
	r := &LogRecord{
		LSN:     common.LSN(binary.LittleEndian.Uint64(buf[0:8])),
		PrevLSN: common.LSN(binary.LittleEndian.Uint64(buf[8:16])),
		TxnID:   common.TxnID(binary.LittleEndian.Uint64(buf[16:24])),
		Type:    buf[24],
		PageID:  common.PageID(binary.LittleEndian.Uint32(buf[25:29])),
		SlotID:  binary.LittleEndian.Uint16(buf[29:31]),
		Body:    append([]byte(nil), buf[31:]...),
	}
	return r, nil
}

// LogManager appends WAL records to a separate log file.
type LogManager struct {
	mu       sync.Mutex
	file     *os.File
	nextLSN  common.LSN
	flushed  common.LSN
	buffer   []byte
	obs      observe.Publisher

	// Group commit state (see group_commit.go).
	groupMu sync.Mutex
	waiters []flushWaiter
	window  time.Duration
}

func OpenLog(path string) (*LogManager, error) {
	return OpenLogWithObserve(path, observe.Nop{})
}

func OpenLogWithObserve(path string, obs observe.Publisher) (*LogManager, error) {
	if obs == nil {
		obs = observe.Nop{}
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	lm := &LogManager{file: f, nextLSN: 1, buffer: make([]byte, 0, 64*1024), obs: obs}
	lm.initGroupCommit()
	if err := lm.replayAssignNextLSN(); err != nil {
		_ = f.Close()
		return nil, err
	}
	return lm, nil
}

func (lm *LogManager) replayAssignNextLSN() error {
	info, err := lm.file.Stat()
	if err != nil {
		return err
	}
	if info.Size() == 0 {
		lm.nextLSN = 1
		lm.flushed = 0
		return nil
	}
	if _, err := lm.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	var maxLSN common.LSN
	for {
		var lenBuf [4]byte
		_, err := io.ReadFull(lm.file, lenBuf[:])
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			break
		}
		if err != nil {
			return err
		}
		n := binary.LittleEndian.Uint32(lenBuf[:])
		buf := make([]byte, n)
		if _, err := io.ReadFull(lm.file, buf); err != nil {
			return fmt.Errorf("recovery: truncated log: %w", err)
		}
		rec, err := DecodeLogRecord(buf)
		if err != nil {
			return err
		}
		if rec.LSN > maxLSN {
			maxLSN = rec.LSN
		}
	}
	lm.nextLSN = maxLSN + 1
	lm.flushed = maxLSN
	return nil
}

func (lm *LogManager) Append(rec *LogRecord) (common.LSN, error) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	rec.LSN = lm.nextLSN
	lm.nextLSN++
	enc := rec.Encode()
	lm.buffer = append(lm.buffer, enc...)
	lm.obs.Inc("wal_appends", 1)
	if lm.obs.Enabled(observe.KindWALAppend) {
		lm.obs.Emit(observe.Event{Kind: observe.KindWALAppend, LSN: uint64(rec.LSN), TxnID: uint64(rec.TxnID)})
	}
	return rec.LSN, nil
}

// Flush is implemented in group_commit.go (batched fsync).

func (lm *LogManager) FlushedLSN() common.LSN {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	return lm.flushed
}

func (lm *LogManager) Close() error {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	if len(lm.buffer) > 0 {
		_, _ = lm.file.Write(lm.buffer)
		lm.buffer = lm.buffer[:0]
		_ = lm.file.Sync()
	}
	return lm.file.Close()
}

// ReadAll returns all log records in order (for recovery).
func (lm *LogManager) ReadAll() ([]*LogRecord, error) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	// Flush buffer to make readable.
	if len(lm.buffer) > 0 {
		if _, err := lm.file.Write(lm.buffer); err != nil {
			return nil, err
		}
		lm.buffer = lm.buffer[:0]
	}
	if _, err := lm.file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	var out []*LogRecord
	for {
		var lenBuf [4]byte
		_, err := io.ReadFull(lm.file, lenBuf[:])
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		n := binary.LittleEndian.Uint32(lenBuf[:])
		buf := make([]byte, n)
		if _, err := io.ReadFull(lm.file, buf); err != nil {
			return nil, err
		}
		rec, err := DecodeLogRecord(buf)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, nil
}
