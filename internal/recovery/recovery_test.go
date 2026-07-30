package recovery

import (
	"path/filepath"
	"testing"

	"github.com/Khalid6468/nebulastore/internal/buffer"
	"github.com/Khalid6468/nebulastore/internal/common"
	"github.com/Khalid6468/nebulastore/internal/disk"
	"github.com/Khalid6468/nebulastore/internal/page"
)

// Crash after WAL commit but before dirty page flush: page is zeros on disk,
// insert must still redo by initializing the heap page.
func TestRedoUnflushedHeapPage(t *testing.T) {
	dir := t.TempDir()
	dm, err := disk.Open(filepath.Join(dir, "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer dm.Close()
	lm, err := OpenLog(filepath.Join(dir, "t.wal"))
	if err != nil {
		t.Fatal(err)
	}
	defer lm.Close()

	// Allocate a page on disk but leave it uninitialized (zeros) — simulates
	// NewPage+InitHeap held only in the buffer pool and lost on crash.
	pid, err := dm.AllocatePage()
	if err != nil {
		t.Fatal(err)
	}
	zeros := make([]byte, common.PAGE_SIZE)
	if err := dm.WritePage(pid, zeros); err != nil {
		t.Fatal(err)
	}
	_ = dm.Sync()

	body := []byte("hello-redo-tuple-bytes!!!!!!!!!!!!!")
	rec := &LogRecord{TxnID: 1, Type: RecBegin}
	if _, err := lm.Append(rec); err != nil {
		t.Fatal(err)
	}
	ins := &LogRecord{PrevLSN: 1, TxnID: 1, Type: RecInsert, PageID: pid, SlotID: 0, Body: body}
	lsn, err := lm.Append(ins)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lm.Append(&LogRecord{PrevLSN: lsn, TxnID: 1, Type: RecCommit}); err != nil {
		t.Fatal(err)
	}
	if err := lm.Flush(lsn + 1); err != nil {
		t.Fatal(err)
	}

	bpm := buffer.NewBufferPoolManager(16, dm)
	InstallFlushGuard(bpm, lm)
	if err := Recover(lm, bpm); err != nil {
		t.Fatalf("recover: %v", err)
	}

	p, err := bpm.FetchPage(pid)
	if err != nil {
		t.Fatal(err)
	}
	defer bpm.UnpinPage(pid, false)
	sp := page.NewSlottedPage(p.Data)
	got, err := sp.Get(0)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(body) {
		t.Fatalf("got %q want %q", got, body)
	}
	if sp.LSN() < lsn {
		t.Fatalf("page LSN %d, want >= %d", sp.LSN(), lsn)
	}
}
