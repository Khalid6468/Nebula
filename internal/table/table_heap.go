package table

import (
	"encoding/binary"

	"github.com/Khalid6468/nebulastore/internal/buffer"
	"github.com/Khalid6468/nebulastore/internal/common"
	"github.com/Khalid6468/nebulastore/internal/page"
)

// TableHeap is an unordered collection of tuples stored in slotted pages.
// Pages form a singly linked list via a 4-byte next-PageID trailer.
type TableHeap struct {
	BPM       *buffer.BufferPoolManager
	Schema    *Schema
	FirstPage common.PageID
}

func NewTableHeap(bpm *buffer.BufferPoolManager, schema *Schema) (*TableHeap, error) {
	p, err := bpm.NewPage()
	if err != nil {
		return nil, err
	}
	initHeapPage(p.Data)
	first := p.ID
	if err := bpm.UnpinPage(first, true); err != nil {
		return nil, err
	}
	return &TableHeap{BPM: bpm, Schema: schema, FirstPage: first}, nil
}

func OpenTableHeap(bpm *buffer.BufferPoolManager, schema *Schema, first common.PageID) *TableHeap {
	return &TableHeap{BPM: bpm, Schema: schema, FirstPage: first}
}

func (th *TableHeap) Insert(tuple *Tuple) (common.RID, error) {
	data, err := tuple.Serialize(th.Schema)
	if err != nil {
		return common.RID{}, err
	}
	pageID := th.FirstPage
	for {
		p, err := th.BPM.FetchPage(pageID)
		if err != nil {
			return common.RID{}, err
		}
		p.WLatch()
		sp := page.NewSlottedPage(p.Data)
		slot, err := sp.Insert(data)
		if err == nil {
			rid := common.RID{PageID: pageID, SlotID: slot}
			tuple.RID.PageID = uint32(pageID)
			tuple.RID.SlotID = slot
			p.WUnlatch()
			_ = th.BPM.UnpinPage(pageID, true)
			return rid, nil
		}
		if err != page.ErrPageFull {
			p.WUnlatch()
			_ = th.BPM.UnpinPage(pageID, false)
			return common.RID{}, err
		}
		next := readNextPageID(p.Data)
		if next == common.InvalidPageID {
			np, err := th.BPM.NewPage()
			if err != nil {
				p.WUnlatch()
				_ = th.BPM.UnpinPage(pageID, false)
				return common.RID{}, err
			}
			initHeapPage(np.Data)
			next = np.ID
			writeNextPageID(p.Data, next)
			p.WUnlatch()
			_ = th.BPM.UnpinPage(pageID, true)

			nsp := page.NewSlottedPage(np.Data)
			slot, err := nsp.Insert(data)
			if err != nil {
				_ = th.BPM.UnpinPage(next, true)
				return common.RID{}, err
			}
			rid := common.RID{PageID: next, SlotID: slot}
			_ = th.BPM.UnpinPage(next, true)
			return rid, nil
		}
		p.WUnlatch()
		_ = th.BPM.UnpinPage(pageID, false)
		pageID = next
	}
}

func (th *TableHeap) Get(rid common.RID) (*Tuple, error) {
	p, err := th.BPM.FetchPage(rid.PageID)
	if err != nil {
		return nil, err
	}
	defer th.BPM.UnpinPage(rid.PageID, false)
	p.RLatch()
	defer p.RUnlatch()
	sp := page.NewSlottedPage(p.Data)
	raw, err := sp.Get(rid.SlotID)
	if err != nil {
		return nil, err
	}
	tup, err := DeserializeTuple(th.Schema, raw)
	if err != nil {
		return nil, err
	}
	tup.RID.PageID = uint32(rid.PageID)
	tup.RID.SlotID = rid.SlotID
	return tup, nil
}

func (th *TableHeap) Delete(rid common.RID) error {
	p, err := th.BPM.FetchPage(rid.PageID)
	if err != nil {
		return err
	}
	p.WLatch()
	sp := page.NewSlottedPage(p.Data)
	err = sp.Delete(rid.SlotID)
	p.WUnlatch()
	_ = th.BPM.UnpinPage(rid.PageID, err == nil)
	return err
}

func (th *TableHeap) Update(rid common.RID, tuple *Tuple) (common.RID, error) {
	data, err := tuple.Serialize(th.Schema)
	if err != nil {
		return common.RID{}, err
	}
	p, err := th.BPM.FetchPage(rid.PageID)
	if err != nil {
		return common.RID{}, err
	}
	p.WLatch()
	sp := page.NewSlottedPage(p.Data)
	err = sp.Update(rid.SlotID, data)
	p.WUnlatch()
	if err == nil {
		_ = th.BPM.UnpinPage(rid.PageID, true)
		return rid, nil
	}
	_ = th.BPM.UnpinPage(rid.PageID, false)
	if err != page.ErrPageFull {
		return common.RID{}, err
	}
	if err := th.Delete(rid); err != nil {
		return common.RID{}, err
	}
	return th.Insert(tuple)
}

type Iterator struct {
	th     *TableHeap
	pageID common.PageID
	slot   uint16
	done   bool
}

func (th *TableHeap) Iter() *Iterator {
	return &Iterator{th: th, pageID: th.FirstPage, slot: 0}
}

func (it *Iterator) Next() (*Tuple, common.RID, error) {
	for !it.done {
		p, err := it.th.BPM.FetchPage(it.pageID)
		if err != nil {
			return nil, common.RID{}, err
		}
		p.RLatch()
		sp := page.NewSlottedPage(p.Data)
		n := sp.NumSlots()
		for it.slot < n {
			slot := it.slot
			it.slot++
			raw, err := sp.Get(slot)
			if err == page.ErrSlotDeleted {
				continue
			}
			if err != nil {
				p.RUnlatch()
				_ = it.th.BPM.UnpinPage(it.pageID, false)
				return nil, common.RID{}, err
			}
			tup, err := DeserializeTuple(it.th.Schema, raw)
			if err != nil {
				p.RUnlatch()
				_ = it.th.BPM.UnpinPage(it.pageID, false)
				return nil, common.RID{}, err
			}
			rid := common.RID{PageID: it.pageID, SlotID: slot}
			tup.RID.PageID = uint32(rid.PageID)
			tup.RID.SlotID = rid.SlotID
			p.RUnlatch()
			_ = it.th.BPM.UnpinPage(it.pageID, false)
			return tup, rid, nil
		}
		next := readNextPageID(p.Data)
		p.RUnlatch()
		_ = it.th.BPM.UnpinPage(it.pageID, false)
		if next == common.InvalidPageID {
			it.done = true
			return nil, common.RID{}, nil
		}
		it.pageID = next
		it.slot = 0
	}
	return nil, common.RID{}, nil
}

func initHeapPage(data []byte) {
	page.NewSlottedPage(data).InitHeap()
}

func readNextPageID(data []byte) common.PageID {
	return common.PageID(binary.LittleEndian.Uint32(data[common.PAGE_SIZE-4:]))
}

func writeNextPageID(data []byte, next common.PageID) {
	binary.LittleEndian.PutUint32(data[common.PAGE_SIZE-4:], uint32(next))
}
