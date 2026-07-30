package recovery

import (
	"encoding/hex"
	"fmt"
	"io"
	"time"

	"github.com/Khalid6468/nebulastore/internal/common"
)

// WALStatus is a snapshot of LogManager runtime state.
type WALStatus struct {
	NextLSN      common.LSN
	FlushedLSN   common.LSN
	BufferBytes  int
	FlushWaiters int
	GroupWindow  time.Duration
}

// Status returns current WAL counters without mutating the log.
func (lm *LogManager) Status() WALStatus {
	lm.mu.Lock()
	st := WALStatus{
		NextLSN:     lm.nextLSN,
		FlushedLSN:  lm.flushed,
		BufferBytes: len(lm.buffer),
	}
	lm.mu.Unlock()
	lm.groupMu.Lock()
	st.FlushWaiters = len(lm.waiters)
	st.GroupWindow = lm.window
	lm.groupMu.Unlock()
	return st
}

// PeekAll returns durable + still-buffered log records without flushing.
func (lm *LogManager) PeekAll() ([]*LogRecord, error) {
	lm.mu.Lock()
	defer lm.mu.Unlock()

	pos, err := lm.file.Seek(0, io.SeekCurrent)
	if err != nil {
		return nil, err
	}
	defer func() { _, _ = lm.file.Seek(pos, io.SeekStart) }()

	if _, err := lm.file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	out, err := readRecordsFrom(lm.file)
	if err != nil {
		return nil, err
	}
	if len(lm.buffer) > 0 {
		pending, err := decodeRecordStream(lm.buffer)
		if err != nil {
			return nil, fmt.Errorf("recovery: decode WAL buffer: %w", err)
		}
		out = append(out, pending...)
	}
	return out, nil
}

func readRecordsFrom(r io.Reader) ([]*LogRecord, error) {
	var out []*LogRecord
	for {
		var lenBuf [4]byte
		_, err := io.ReadFull(r, lenBuf[:])
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return nil, err
		}
		n := binaryLE32(lenBuf[:])
		buf := make([]byte, n)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, fmt.Errorf("recovery: truncated log: %w", err)
		}
		rec, err := DecodeLogRecord(buf)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, nil
}

func decodeRecordStream(data []byte) ([]*LogRecord, error) {
	var out []*LogRecord
	off := 0
	for off+4 <= len(data) {
		n := int(binaryLE32(data[off : off+4]))
		off += 4
		if off+n > len(data) {
			return nil, fmt.Errorf("short buffered record")
		}
		rec, err := DecodeLogRecord(data[off : off+n])
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
		off += n
	}
	if off != len(data) {
		return nil, fmt.Errorf("trailing %d bytes in WAL buffer", len(data)-off)
	}
	return out, nil
}

// RecordTypeName returns a human label for a WAL record type byte.
func RecordTypeName(t byte) string {
	switch t {
	case RecInvalid:
		return "INVALID"
	case RecBegin:
		return "BEGIN"
	case RecCommit:
		return "COMMIT"
	case RecAbort:
		return "ABORT"
	case RecInsert:
		return "INSERT"
	case RecDelete:
		return "DELETE"
	case RecUpdate:
		return "UPDATE"
	case RecCheckpoint:
		return "CHECKPOINT"
	case RecCLR:
		return "CLR"
	default:
		return fmt.Sprintf("TYPE(%d)", t)
	}
}

// FormatRecord renders one log record for SHOW WAL.
func FormatRecord(r *LogRecord) string {
	s := fmt.Sprintf("type=%s txn=%d prev=%d", RecordTypeName(r.Type), r.TxnID, r.PrevLSN)
	switch r.Type {
	case RecInsert, RecDelete, RecUpdate, RecCLR:
		s += fmt.Sprintf(" page=%d slot=%d body=%dB", r.PageID, r.SlotID, len(r.Body))
		if len(r.Body) > 0 && len(r.Body) <= 24 {
			s += " hex=" + hex.EncodeToString(r.Body)
		} else if len(r.Body) > 24 {
			s += " hex=" + hex.EncodeToString(r.Body[:24]) + "…"
		}
	case RecCheckpoint:
		dpt := DecodeDPT(r.Body)
		s += fmt.Sprintf(" dpt_entries=%d", len(dpt))
	}
	return s
}

// DecodeDPT exposes checkpoint dirty-page table decoding.
func DecodeDPT(body []byte) map[common.PageID]common.LSN {
	return decodeDPT(body)
}

// FindLatestCheckpoint returns the newest CHECKPOINT record, if any.
func FindLatestCheckpoint(recs []*LogRecord) *LogRecord {
	var last *LogRecord
	for _, r := range recs {
		if r.Type == RecCheckpoint {
			last = r
		}
	}
	return last
}
