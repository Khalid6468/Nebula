package buffer

import (
	"bytes"
	"path/filepath"
	"testing"

	"github.com/Khalid6468/nebulastore/internal/common"
	"github.com/Khalid6468/nebulastore/internal/disk"
)

func TestBufferPoolFetchUnpinFlush(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bpm.db")
	dm, err := disk.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer dm.Close()
	bpm := NewBufferPoolManager(2, dm)

	p1, err := bpm.NewPage()
	if err != nil {
		t.Fatal(err)
	}
	copy(p1.Data, bytes.Repeat([]byte{1}, common.PAGE_SIZE))
	id1 := p1.ID
	if err := bpm.UnpinPage(id1, true); err != nil {
		t.Fatal(err)
	}

	p2, err := bpm.NewPage()
	if err != nil {
		t.Fatal(err)
	}
	id2 := p2.ID
	if err := bpm.UnpinPage(id2, true); err != nil {
		t.Fatal(err)
	}

	// Force eviction of one page by allocating a third while pool size is 2.
	p3, err := bpm.NewPage()
	if err != nil {
		t.Fatal(err)
	}
	if err := bpm.UnpinPage(p3.ID, false); err != nil {
		t.Fatal(err)
	}

	got, err := bpm.FetchPage(id1)
	if err != nil {
		t.Fatal(err)
	}
	if got.Data[0] != 1 {
		t.Fatalf("expected persisted data, got %d", got.Data[0])
	}
	_ = bpm.UnpinPage(id1, false)
}

func TestCannotEvictAllPinned(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bpm.db")
	dm, err := disk.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer dm.Close()
	bpm := NewBufferPoolManager(1, dm)
	p, err := bpm.NewPage()
	if err != nil {
		t.Fatal(err)
	}
	_, err = bpm.NewPage()
	if err != ErrNoFrame {
		t.Fatalf("err = %v, want ErrNoFrame (page still pinned %d)", err, p.ID)
	}
}

func TestClockVictimSkipsPinned(t *testing.T) {
	r := NewClockReplacer(2)
	r.Pin(0)
	r.Unpin(1)
	fid, ok := r.Victim()
	if !ok || fid != 1 {
		t.Fatalf("victim = %d ok=%v, want 1", fid, ok)
	}
}
