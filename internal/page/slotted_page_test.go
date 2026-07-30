package page

import (
	"bytes"
	"testing"

	"github.com/Khalid6468/nebulastore/internal/common"
)

func TestSlottedInsertGetDelete(t *testing.T) {
	data := make([]byte, common.PAGE_SIZE)
	sp := NewSlottedPage(data)
	sp.Init()
	slot, err := sp.Insert([]byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	got, err := sp.Get(slot)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, []byte("hello")) {
		t.Fatalf("got %q", got)
	}
	if err := sp.Delete(slot); err != nil {
		t.Fatal(err)
	}
	if _, err := sp.Get(slot); err != ErrSlotDeleted {
		t.Fatalf("err=%v", err)
	}
}
