package recovery

import (
	"fmt"

	"github.com/Khalid6468/nebulastore/internal/buffer"
	"github.com/Khalid6468/nebulastore/internal/common"
	"github.com/Khalid6468/nebulastore/internal/page"
)

// ActiveTxn tracks undo chain during recovery / runtime.
type ActiveTxn struct {
	TxnID   common.TxnID
	LastLSN common.LSN
}

// Recover runs ARIES Analysis / Redo / Undo against the WAL and buffer pool.
// Page-level redo applies insert/delete/update bodies to slotted pages.
func Recover(lm *LogManager, bpm *buffer.BufferPoolManager) error {
	recs, err := lm.ReadAll()
	if err != nil {
		return err
	}

	// ANALYSIS: build dirty page table and active txns; honor checkpoint DPT.
	active := map[common.TxnID]*ActiveTxn{}
	dirty := map[common.PageID]common.LSN{}
	var redoStart common.LSN = 1
	for _, r := range recs {
		switch r.Type {
		case RecBegin:
			active[r.TxnID] = &ActiveTxn{TxnID: r.TxnID, LastLSN: r.LSN}
		case RecCommit, RecAbort:
			delete(active, r.TxnID)
		case RecCheckpoint:
			redoStart = r.LSN
			dirty = decodeDPT(r.Body)
			if len(dirty) > 0 {
				var min common.LSN
				for _, l := range dirty {
					if min == 0 || l < min {
						min = l
					}
				}
				if min != 0 {
					redoStart = min
				}
			}
		case RecInsert, RecDelete, RecUpdate, RecCLR:
			if at, ok := active[r.TxnID]; ok {
				at.LastLSN = r.LSN
			}
			if r.PageID != common.InvalidPageID {
				if _, ok := dirty[r.PageID]; !ok {
					dirty[r.PageID] = r.LSN
				}
			}
		}
	}

	// REDO: replay all page-modifying records with LSN >= redoStart (and >= pageLSN).
	for _, r := range recs {
		if r.LSN < redoStart {
			continue
		}
		switch r.Type {
		case RecInsert, RecDelete, RecUpdate, RecCLR:
			if err := redoRecord(bpm, r); err != nil {
				return fmt.Errorf("recovery redo LSN %d: %w", r.LSN, err)
			}
		}
	}

	// UNDO: walk active txns backward via PrevLSN chains.
	for _, at := range active {
		lsn := at.LastLSN
		for lsn != common.InvalidLSN {
			var rec *LogRecord
			for _, r := range recs {
				if r.LSN == lsn {
					rec = r
					break
				}
			}
			if rec == nil {
				break
			}
			if err := undoRecord(bpm, lm, rec); err != nil {
				return fmt.Errorf("recovery undo LSN %d: %w", lsn, err)
			}
			lsn = rec.PrevLSN
		}
		// Write abort
		abort := &LogRecord{TxnID: at.TxnID, Type: RecAbort}
		if _, err := lm.Append(abort); err != nil {
			return err
		}
	}
	return lm.Flush(lm.nextLSN - 1)
}

func redoRecord(bpm *buffer.BufferPoolManager, r *LogRecord) error {
	p, err := bpm.FetchPage(r.PageID)
	if err != nil {
		return err
	}
	defer bpm.UnpinPage(r.PageID, true)
	p.WLatch()
	defer p.WUnlatch()
	sp := page.NewSlottedPage(p.Data)
	pageLSN := sp.LSN()
	if pageLSN >= r.LSN {
		return nil // already applied
	}
	switch r.Type {
	case RecInsert:
		// Physical redo: restore tuple at the logged slot. Initialize the page
		// if it was allocated but never flushed (zeros on disk after crash).
		if err := sp.RedoInsert(r.SlotID, r.Body); err != nil {
			return err
		}
	case RecDelete:
		if sp.NeedsInit() {
			return nil // page never made it to disk; nothing to delete
		}
		_ = sp.Delete(r.SlotID)
	case RecUpdate:
		if sp.NeedsInit() {
			sp.InitHeap()
		}
		// Body: oldLen:u16 | old | new
		if len(r.Body) < 2 {
			return fmt.Errorf("bad update body")
		}
		oldLen := int(binaryLE16(r.Body[0:2]))
		if 2+oldLen > len(r.Body) {
			return fmt.Errorf("bad update body len")
		}
		newBytes := r.Body[2+oldLen:]
		if err := sp.Update(r.SlotID, newBytes); err != nil {
			return err
		}
	case RecCLR:
		// CLR body encodes the undo action already applied; treat like update/delete as needed.
		// v1: Body format same as the compensating op payload with type in first byte.
		if len(r.Body) == 0 {
			return nil
		}
	}
	sp.SetLSN(r.LSN)
	p.LSN = r.LSN
	p.IsDirty = true
	return nil
}

func UndoRecord(bpm *buffer.BufferPoolManager, lm *LogManager, r *LogRecord) error {
	return undoRecord(bpm, lm, r)
}

// UndoTxnFrom walks the PrevLSN chain starting at lastLSN and undoes each record.
func UndoTxnFrom(bpm *buffer.BufferPoolManager, lm *LogManager, lastLSN common.LSN) error {
	recs, err := lm.ReadAll()
	if err != nil {
		return err
	}
	byLSN := make(map[common.LSN]*LogRecord, len(recs))
	for _, r := range recs {
		byLSN[r.LSN] = r
	}
	lsn := lastLSN
	for lsn != common.InvalidLSN {
		rec := byLSN[lsn]
		if rec == nil {
			break
		}
		if err := undoRecord(bpm, lm, rec); err != nil {
			return err
		}
		lsn = rec.PrevLSN
	}
	return nil
}

func undoRecord(bpm *buffer.BufferPoolManager, lm *LogManager, r *LogRecord) error {
	switch r.Type {
	case RecBegin, RecCommit, RecAbort, RecCheckpoint, RecCLR:
		return nil
	case RecInsert:
		// Undo insert = delete
		p, err := bpm.FetchPage(r.PageID)
		if err != nil {
			return err
		}
		p.WLatch()
		sp := page.NewSlottedPage(p.Data)
		_ = sp.Delete(r.SlotID)
		clr := &LogRecord{
			PrevLSN: r.PrevLSN,
			TxnID:   r.TxnID,
			Type:    RecCLR,
			PageID:  r.PageID,
			SlotID:  r.SlotID,
			Body:    []byte{RecDelete},
		}
		lsn, err := lm.Append(clr)
		if err != nil {
			p.WUnlatch()
			_ = bpm.UnpinPage(r.PageID, false)
			return err
		}
		sp.SetLSN(lsn)
		p.LSN = lsn
		p.IsDirty = true
		p.WUnlatch()
		return bpm.UnpinPage(r.PageID, true)
	case RecDelete:
		// Undo delete = re-insert old bytes at same slot if possible
		p, err := bpm.FetchPage(r.PageID)
		if err != nil {
			return err
		}
		p.WLatch()
		sp := page.NewSlottedPage(p.Data)
		_, _ = sp.Insert(r.Body)
		clr := &LogRecord{
			PrevLSN: r.PrevLSN,
			TxnID:   r.TxnID,
			Type:    RecCLR,
			PageID:  r.PageID,
			SlotID:  r.SlotID,
			Body:    append([]byte{RecInsert}, r.Body...),
		}
		lsn, err := lm.Append(clr)
		if err != nil {
			p.WUnlatch()
			_ = bpm.UnpinPage(r.PageID, false)
			return err
		}
		sp.SetLSN(lsn)
		p.LSN = lsn
		p.IsDirty = true
		p.WUnlatch()
		return bpm.UnpinPage(r.PageID, true)
	case RecUpdate:
		oldLen := int(binaryLE16(r.Body[0:2]))
		oldBytes := r.Body[2 : 2+oldLen]
		p, err := bpm.FetchPage(r.PageID)
		if err != nil {
			return err
		}
		p.WLatch()
		sp := page.NewSlottedPage(p.Data)
		_ = sp.Update(r.SlotID, oldBytes)
		clr := &LogRecord{
			PrevLSN: r.PrevLSN,
			TxnID:   r.TxnID,
			Type:    RecCLR,
			PageID:  r.PageID,
			SlotID:  r.SlotID,
			Body:    append([]byte{RecUpdate}, oldBytes...),
		}
		lsn, err := lm.Append(clr)
		if err != nil {
			p.WUnlatch()
			_ = bpm.UnpinPage(r.PageID, false)
			return err
		}
		sp.SetLSN(lsn)
		p.LSN = lsn
		p.IsDirty = true
		p.WUnlatch()
		return bpm.UnpinPage(r.PageID, true)
	}
	return nil
}

func binaryLE16(b []byte) uint16 {
	return uint16(b[0]) | uint16(b[1])<<8
}

// EncodeDPT serializes a dirty-page table into a checkpoint body.
// Format: count:u32 | (pageID:u32, recLSN:u64)*
func EncodeDPT(dpt map[common.PageID]common.LSN) []byte {
	buf := make([]byte, 4+len(dpt)*12)
	binaryPut32(buf[0:4], uint32(len(dpt)))
	off := 4
	for pid, lsn := range dpt {
		binaryPut32(buf[off:off+4], uint32(pid))
		binaryPut64(buf[off+4:off+12], uint64(lsn))
		off += 12
	}
	return buf
}

func decodeDPT(body []byte) map[common.PageID]common.LSN {
	out := make(map[common.PageID]common.LSN)
	if len(body) < 4 {
		return out
	}
	n := binaryLE32(body[0:4])
	off := 4
	for i := uint32(0); i < n && off+12 <= len(body); i++ {
		pid := common.PageID(binaryLE32(body[off : off+4]))
		lsn := common.LSN(binaryLE64(body[off+4 : off+12]))
		out[pid] = lsn
		off += 12
	}
	return out
}

func binaryLE32(b []byte) uint32 {
	return uint32(b[0]) | uint32(b[1])<<8 | uint32(b[2])<<16 | uint32(b[3])<<24
}
func binaryLE64(b []byte) uint64 {
	return uint64(binaryLE32(b[0:4])) | uint64(binaryLE32(b[4:8]))<<32
}
func binaryPut32(b []byte, v uint32) {
	b[0] = byte(v)
	b[1] = byte(v >> 8)
	b[2] = byte(v >> 16)
	b[3] = byte(v >> 24)
}
func binaryPut64(b []byte, v uint64) {
	binaryPut32(b[0:4], uint32(v))
	binaryPut32(b[4:8], uint32(v>>32))
}

// Checkpoint writes a checkpoint record containing the dirty-page table and flushes the log.
func Checkpoint(lm *LogManager, dpt map[common.PageID]common.LSN) (common.LSN, error) {
	rec := &LogRecord{Type: RecCheckpoint, Body: EncodeDPT(dpt)}
	lsn, err := lm.Append(rec)
	if err != nil {
		return 0, err
	}
	if err := lm.Flush(lsn); err != nil {
		return 0, err
	}
	return lsn, nil
}

// InstallFlushGuard wires the WAL rule into the buffer pool.
func InstallFlushGuard(bpm *buffer.BufferPoolManager, lm *LogManager) {
	bpm.FlushGuard = func(pageLSN common.LSN) error {
		if pageLSN == common.InvalidLSN {
			return nil
		}
		return lm.Flush(pageLSN)
	}
}
