package recovery

import (
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Khalid6468/nebulastore/internal/common"
)

func TestGroupCommitBatches(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.wal")
	lm, err := OpenLog(path)
	if err != nil {
		t.Fatal(err)
	}
	defer lm.Close()
	lm.SetGroupCommitWindow(5 * time.Millisecond)

	const n = 20
	var wg sync.WaitGroup
	var okCount int32
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rec := &LogRecord{Type: RecCommit, TxnID: 1}
			lsn, err := lm.Append(rec)
			if err != nil {
				t.Errorf("append: %v", err)
				return
			}
			if err := lm.Flush(lsn); err != nil {
				t.Errorf("flush: %v", err)
				return
			}
			atomic.AddInt32(&okCount, 1)
		}()
	}
	wg.Wait()
	if atomic.LoadInt32(&okCount) != n {
		t.Fatalf("completed=%d", okCount)
	}
	if lm.FlushedLSN() < common.LSN(n) {
		t.Fatalf("flushed=%d want >= %d", lm.FlushedLSN(), n)
	}
}
