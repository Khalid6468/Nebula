package page

import (
	"testing"

	"github.com/Khalid6468/nebulastore/internal/common"
)

func TestCommonHeaderKinds(t *testing.T) {
	data := make([]byte, common.PAGE_SIZE)
	WriteCommonHeader(data, KindHeap)
	if !HasMagic(data) {
		t.Fatal("expected magic")
	}
	if Kind(data) != KindHeap {
		t.Fatalf("kind=%s", Kind(data))
	}
	SetLSN(data, 42)
	if LSN(data) != 42 {
		t.Fatalf("lsn=%d", LSN(data))
	}
	if err := ExpectKind(data, KindHeap); err != nil {
		t.Fatal(err)
	}
	if err := ExpectKind(data, KindBTreeLeaf); err == nil {
		t.Fatal("expected kind mismatch")
	}
}

func TestHeapRejectsBTreePage(t *testing.T) {
	data := make([]byte, common.PAGE_SIZE)
	WriteCommonHeader(data, KindBTreeLeaf)
	sp := NewSlottedPage(data)
	if _, err := sp.Insert([]byte("x")); err == nil {
		t.Fatal("expected wrong-kind error")
	}
}
