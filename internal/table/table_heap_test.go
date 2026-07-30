package table

import (
	"path/filepath"
	"testing"

	"github.com/Khalid6468/nebulastore/internal/buffer"
	"github.com/Khalid6468/nebulastore/internal/disk"
)

func TestTableHeapInsertScanDelete(t *testing.T) {
	path := filepath.Join(t.TempDir(), "heap.db")
	dm, err := disk.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer dm.Close()
	bpm := buffer.NewBufferPoolManager(32, dm)
	schema := &Schema{Columns: []ColumnDef{
		{Name: "id", Type: TypeInt64},
		{Name: "name", Type: TypeVarchar, Len: 64},
	}}
	th, err := NewTableHeap(bpm, schema)
	if err != nil {
		t.Fatal(err)
	}
	rid, err := th.Insert(&Tuple{Values: []Value{Int64Value(1), StringValue("a")}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = th.Insert(&Tuple{Values: []Value{Int64Value(2), StringValue("b")}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := th.Get(rid)
	if err != nil {
		t.Fatal(err)
	}
	if got.Values[0].Int64 != 1 || got.Values[1].Varchar != "a" {
		t.Fatalf("unexpected %+v", got.Values)
	}
	it := th.Iter()
	count := 0
	for {
		tup, _, err := it.Next()
		if err != nil {
			t.Fatal(err)
		}
		if tup == nil {
			break
		}
		count++
	}
	if count != 2 {
		t.Fatalf("count=%d", count)
	}
	if err := th.Delete(rid); err != nil {
		t.Fatal(err)
	}
}
