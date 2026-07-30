package index

import (
	"path/filepath"
	"sync"
	"testing"

	"github.com/Khalid6468/nebulastore/internal/buffer"
	"github.com/Khalid6468/nebulastore/internal/common"
	"github.com/Khalid6468/nebulastore/internal/disk"
	"github.com/Khalid6468/nebulastore/internal/table"
)

func TestBPlusTreeInsertGetScan(t *testing.T) {
	path := filepath.Join(t.TempDir(), "idx.db")
	dm, err := disk.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer dm.Close()
	bpm := buffer.NewBufferPoolManager(64, dm)
	tree, err := NewBPlusTree(bpm, true)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50; i++ {
		key, err := EncodeKey(table.Int64Value(int64(i)))
		if err != nil {
			t.Fatal(err)
		}
		rid := common.RID{PageID: common.PageID(i + 1), SlotID: uint16(i)}
		if err := tree.Insert(key, rid); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	key, _ := EncodeKey(table.Int64Value(42))
	rids, err := tree.Get(key)
	if err != nil {
		t.Fatal(err)
	}
	if len(rids) != 1 || rids[0].SlotID != 42 {
		t.Fatalf("%+v", rids)
	}
	start, _ := EncodeKey(table.Int64Value(10))
	end, _ := EncodeKey(table.Int64Value(12))
	rangeRIDs, err := tree.ScanFrom(start, end)
	if err != nil {
		t.Fatal(err)
	}
	if len(rangeRIDs) != 3 {
		t.Fatalf("range len=%d", len(rangeRIDs))
	}
}

func TestBPlusTreeConcurrentInserts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "idx.db")
	dm, err := disk.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer dm.Close()
	bpm := buffer.NewBufferPoolManager(256, dm)
	tree, err := NewBPlusTree(bpm, true)
	if err != nil {
		t.Fatal(err)
	}
	const n = 200
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key, err := EncodeKey(table.Int64Value(int64(i)))
			if err != nil {
				errs <- err
				return
			}
			rid := common.RID{PageID: common.PageID(i + 1), SlotID: uint16(i)}
			if err := tree.Insert(key, rid); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		key, _ := EncodeKey(table.Int64Value(int64(i)))
		rids, err := tree.Get(key)
		if err != nil {
			t.Fatalf("get %d: %v", i, err)
		}
		if len(rids) != 1 || rids[0].SlotID != uint16(i) {
			t.Fatalf("get %d: %+v", i, rids)
		}
	}
}
