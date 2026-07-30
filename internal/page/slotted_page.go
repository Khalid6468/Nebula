package page

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/Khalid6468/nebulastore/internal/common"
)

// Slotted (heap) page layout (little-endian):
//
//	[ common header 16B ] | numSlots:2 | freeStart:2 | freeEnd:2 | reserved:2 = 24B
//	slots grow forward from HeaderSize; tuple bytes grow backward from freeEnd.
//	Each slot: offset:2 | length:2  (length 0xFFFF = tombstone / deleted)
//	Last 4 bytes reserved for next-PageID on heap pages.

const (
	HeaderSize = CommonHeaderSize + 8 // 24
	SlotSize   = 4
	DeletedLen = 0xFFFF

	heapNumSlotsOff  = CommonHeaderSize + 0 // 16
	heapFreeStartOff = CommonHeaderSize + 2 // 18
	heapFreeEndOff   = CommonHeaderSize + 4 // 20
)

var (
	ErrPageFull    = errors.New("page: not enough free space")
	ErrInvalidSlot = errors.New("page: invalid slot")
	ErrSlotDeleted = errors.New("page: slot deleted")
	ErrWrongKind   = errors.New("page: wrong page kind for heap operation")
)

type SlottedPage struct {
	Data []byte
}

func NewSlottedPage(data []byte) *SlottedPage {
	return &SlottedPage{Data: data}
}

// Init writes an empty heap page header (full page free, no next-page trailer reserved).
func (sp *SlottedPage) Init() {
	WriteCommonHeader(sp.Data, KindHeap)
	binary.LittleEndian.PutUint16(sp.Data[heapNumSlotsOff:heapNumSlotsOff+2], 0)
	binary.LittleEndian.PutUint16(sp.Data[heapFreeStartOff:heapFreeStartOff+2], HeaderSize)
	binary.LittleEndian.PutUint16(sp.Data[heapFreeEndOff:heapFreeEndOff+2], common.PAGE_SIZE)
	binary.LittleEndian.PutUint16(sp.Data[CommonHeaderSize+6:CommonHeaderSize+8], 0)
}

// InitHeap initializes a slotted heap page, reserving the last 4 bytes for next-PageID.
func (sp *SlottedPage) InitHeap() {
	sp.Init()
	binary.LittleEndian.PutUint16(sp.Data[heapFreeEndOff:heapFreeEndOff+2], common.PAGE_SIZE-4)
	binary.LittleEndian.PutUint32(sp.Data[common.PAGE_SIZE-4:], uint32(common.InvalidPageID))
}

// NeedsInit reports whether the page looks uninitialized for heap use.
func (sp *SlottedPage) NeedsInit() bool {
	if !HasMagic(sp.Data) {
		return true
	}
	if Kind(sp.Data) != KindHeap {
		return true
	}
	return sp.freeEnd() == 0
}

// EnsureHeap returns ErrWrongKind if this is a typed non-heap page.
func (sp *SlottedPage) EnsureHeap() error {
	if !HasMagic(sp.Data) {
		return nil // zeros / uninit — caller may InitHeap
	}
	if Kind(sp.Data) != KindHeap {
		return fmt.Errorf("%w: %s", ErrWrongKind, Kind(sp.Data))
	}
	return nil
}

// RedoInsert restores a tuple at an exact slot for WAL redo (idempotent).
func (sp *SlottedPage) RedoInsert(slot uint16, tuple []byte) error {
	need := len(tuple)
	if need > 0xFFFE {
		return fmt.Errorf("page: tuple too large")
	}
	if sp.NeedsInit() {
		sp.InitHeap()
	} else if err := sp.EnsureHeap(); err != nil {
		return err
	}
	n := sp.NumSlots()
	if slot < n {
		_, length := sp.readSlot(slot)
		if length != DeletedLen {
			return nil // already applied
		}
		if sp.FreeSpace() < need {
			return ErrPageFull
		}
		newEnd := sp.freeEnd() - uint16(need)
		copy(sp.Data[newEnd:int(newEnd)+need], tuple)
		sp.writeSlot(slot, newEnd, uint16(need))
		sp.setFreeEnd(newEnd)
		return nil
	}
	for n < slot {
		if sp.FreeSpace() < SlotSize {
			return ErrPageFull
		}
		sp.setFreeStart(sp.freeStart() + SlotSize)
		sp.writeSlot(n, 0, DeletedLen)
		n++
		sp.setNumSlots(n)
	}
	if sp.FreeSpace() < need+SlotSize {
		return ErrPageFull
	}
	sp.setFreeStart(sp.freeStart() + SlotSize)
	sp.setNumSlots(n + 1)
	newEnd := sp.freeEnd() - uint16(need)
	copy(sp.Data[newEnd:int(newEnd)+need], tuple)
	sp.writeSlot(slot, newEnd, uint16(need))
	sp.setFreeEnd(newEnd)
	return nil
}

func (sp *SlottedPage) LSN() common.LSN { return LSN(sp.Data) }

func (sp *SlottedPage) SetLSN(lsn common.LSN) { SetLSN(sp.Data, lsn) }

func (sp *SlottedPage) PageKind() PageKind { return Kind(sp.Data) }

func (sp *SlottedPage) NumSlots() uint16 {
	return binary.LittleEndian.Uint16(sp.Data[heapNumSlotsOff : heapNumSlotsOff+2])
}

func (sp *SlottedPage) freeStart() uint16 {
	return binary.LittleEndian.Uint16(sp.Data[heapFreeStartOff : heapFreeStartOff+2])
}

func (sp *SlottedPage) freeEnd() uint16 {
	return binary.LittleEndian.Uint16(sp.Data[heapFreeEndOff : heapFreeEndOff+2])
}

func (sp *SlottedPage) setNumSlots(n uint16) {
	binary.LittleEndian.PutUint16(sp.Data[heapNumSlotsOff:heapNumSlotsOff+2], n)
}

func (sp *SlottedPage) setFreeStart(v uint16) {
	binary.LittleEndian.PutUint16(sp.Data[heapFreeStartOff:heapFreeStartOff+2], v)
}

func (sp *SlottedPage) setFreeEnd(v uint16) {
	binary.LittleEndian.PutUint16(sp.Data[heapFreeEndOff:heapFreeEndOff+2], v)
}

func (sp *SlottedPage) FreeSpace() int {
	return int(sp.freeEnd()) - int(sp.freeStart())
}

func (sp *SlottedPage) slotOffset(slot uint16) int {
	return HeaderSize + int(slot)*SlotSize
}

func (sp *SlottedPage) readSlot(slot uint16) (offset, length uint16) {
	base := sp.slotOffset(slot)
	offset = binary.LittleEndian.Uint16(sp.Data[base : base+2])
	length = binary.LittleEndian.Uint16(sp.Data[base+2 : base+4])
	return
}

func (sp *SlottedPage) writeSlot(slot, offset, length uint16) {
	base := sp.slotOffset(slot)
	binary.LittleEndian.PutUint16(sp.Data[base:base+2], offset)
	binary.LittleEndian.PutUint16(sp.Data[base+2:base+4], length)
}

func (sp *SlottedPage) Insert(tuple []byte) (uint16, error) {
	if err := sp.EnsureHeap(); err != nil {
		return 0, err
	}
	need := len(tuple)
	if need > 0xFFFE {
		return 0, fmt.Errorf("page: tuple too large")
	}
	n := sp.NumSlots()
	for s := uint16(0); s < n; s++ {
		_, length := sp.readSlot(s)
		if length == DeletedLen {
			if sp.FreeSpace() < need {
				return 0, ErrPageFull
			}
			newEnd := sp.freeEnd() - uint16(need)
			copy(sp.Data[newEnd:int(newEnd)+need], tuple)
			sp.writeSlot(s, newEnd, uint16(need))
			sp.setFreeEnd(newEnd)
			return s, nil
		}
	}
	if sp.FreeSpace() < need+SlotSize {
		return 0, ErrPageFull
	}
	slot := n
	sp.setFreeStart(sp.freeStart() + SlotSize)
	sp.setNumSlots(n + 1)
	newEnd := sp.freeEnd() - uint16(need)
	copy(sp.Data[newEnd:int(newEnd)+need], tuple)
	sp.writeSlot(slot, newEnd, uint16(need))
	sp.setFreeEnd(newEnd)
	return slot, nil
}

func (sp *SlottedPage) Get(slot uint16) ([]byte, error) {
	if err := sp.EnsureHeap(); err != nil {
		return nil, err
	}
	if slot >= sp.NumSlots() {
		return nil, ErrInvalidSlot
	}
	offset, length := sp.readSlot(slot)
	if length == DeletedLen {
		return nil, ErrSlotDeleted
	}
	out := make([]byte, length)
	copy(out, sp.Data[offset:offset+length])
	return out, nil
}

func (sp *SlottedPage) Delete(slot uint16) error {
	if err := sp.EnsureHeap(); err != nil {
		return err
	}
	if slot >= sp.NumSlots() {
		return ErrInvalidSlot
	}
	_, length := sp.readSlot(slot)
	if length == DeletedLen {
		return ErrSlotDeleted
	}
	sp.writeSlot(slot, 0, DeletedLen)
	return nil
}

func (sp *SlottedPage) Update(slot uint16, tuple []byte) error {
	if err := sp.EnsureHeap(); err != nil {
		return err
	}
	if slot >= sp.NumSlots() {
		return ErrInvalidSlot
	}
	offset, length := sp.readSlot(slot)
	if length == DeletedLen {
		return ErrSlotDeleted
	}
	if len(tuple) > int(length) {
		return ErrPageFull
	}
	copy(sp.Data[offset:offset+uint16(len(tuple))], tuple)
	sp.writeSlot(slot, offset, uint16(len(tuple)))
	return nil
}
