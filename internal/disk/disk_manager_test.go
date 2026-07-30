package disk

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/Khalid6468/nebulastore/internal/common"
)

func TestAllocateWriteReadRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	dm, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer dm.Close()

	id, err := dm.AllocatePage()
	if err != nil {
		t.Fatal(err)
	}
	if id != 1 {
		t.Fatalf("first page id = %d, want 1", id)
	}
	if dm.NumPages() < 2 {
		t.Fatalf("numPages = %d, want >= 2", dm.NumPages())
	}

	write := make([]byte, common.PAGE_SIZE)
	for i := range write {
		write[i] = byte(i % 251)
	}
	if err := dm.WritePage(id, write); err != nil {
		t.Fatal(err)
	}
	read := make([]byte, common.PAGE_SIZE)
	if err := dm.ReadPage(id, read); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(write, read) {
		t.Fatal("read bytes != written bytes")
	}
}

func TestRejectInvalidPageIDAndBuffer(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	dm, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer dm.Close()

	buf := make([]byte, common.PAGE_SIZE)
	if err := dm.ReadPage(common.InvalidPageID, buf); err != ErrInvalidPageID {
		t.Fatalf("ReadPage(0) err = %v, want ErrInvalidPageID", err)
	}
	if err := dm.WritePage(common.InvalidPageID, buf); err != ErrInvalidPageID {
		t.Fatalf("WritePage(0) err = %v, want ErrInvalidPageID", err)
	}
	id, err := dm.AllocatePage()
	if err != nil {
		t.Fatal(err)
	}
	if err := dm.WritePage(id, make([]byte, 10)); err != ErrInvalidBuffer {
		t.Fatalf("short buffer err = %v, want ErrInvalidBuffer", err)
	}
}

func TestSyncReopenPreserves(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	dm, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	id, err := dm.AllocatePage()
	if err != nil {
		t.Fatal(err)
	}
	write := bytes.Repeat([]byte{0xAB}, common.PAGE_SIZE)
	if err := dm.WritePage(id, write); err != nil {
		t.Fatal(err)
	}
	if err := dm.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := dm.Close(); err != nil {
		t.Fatal(err)
	}

	dm2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer dm2.Close()
	read := make([]byte, common.PAGE_SIZE)
	if err := dm2.ReadPage(id, read); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(write, read) {
		t.Fatal("data lost across reopen")
	}
}

func TestFreeListReuse(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	dm, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer dm.Close()

	a, err := dm.AllocatePage()
	if err != nil {
		t.Fatal(err)
	}
	b, err := dm.AllocatePage()
	if err != nil {
		t.Fatal(err)
	}
	if err := dm.DeallocatePage(a); err != nil {
		t.Fatal(err)
	}
	c, err := dm.AllocatePage()
	if err != nil {
		t.Fatal(err)
	}
	if c != a {
		t.Fatalf("expected reuse of %d, got %d (b=%d)", a, c, b)
	}
}

func TestFreeListPersists(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	dm, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	a, err := dm.AllocatePage()
	if err != nil {
		t.Fatal(err)
	}
	_, err = dm.AllocatePage()
	if err != nil {
		t.Fatal(err)
	}
	if err := dm.DeallocatePage(a); err != nil {
		t.Fatal(err)
	}
	if err := dm.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := dm.Close(); err != nil {
		t.Fatal(err)
	}

	dm2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer dm2.Close()
	c, err := dm2.AllocatePage()
	if err != nil {
		t.Fatal(err)
	}
	if c != a {
		t.Fatalf("freelist not persisted: got %d want %d", c, a)
	}
}

func TestFileSizeMultiple(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bad.db")
	if err := os.WriteFile(path, []byte("nope"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(path); err == nil {
		t.Fatal("expected error for non-aligned file")
	}
}
