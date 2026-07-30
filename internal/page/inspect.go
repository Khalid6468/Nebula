package page

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"

	"github.com/Khalid6468/nebulastore/internal/common"
)

// HeaderDump is a snapshot of the slotted-page header fields.
type HeaderDump struct {
	Magic     string
	Kind      string
	LSN       common.LSN
	NumSlots  uint16
	FreeStart uint16
	FreeEnd   uint16
	FreeSpace int
	NextPage  common.PageID // heap trailer; InvalidPageID if not present / uninit
	NeedsInit bool
}

// SlotDump is one slot-directory entry plus optional record preview.
type SlotDump struct {
	Slot    uint16
	Offset  uint16
	Length  uint16
	Deleted bool
	RID     string // "page:slot" when PageID is known
	Hex     string // truncated hex of live tuple bytes
	Bytes   int    // full tuple length
}

// InspectHeader reads header fields (and heap next-page trailer when layout looks valid).
func (sp *SlottedPage) InspectHeader() HeaderDump {
	h := HeaderDump{
		Magic:     "none",
		Kind:      Kind(sp.Data).String(),
		LSN:       sp.LSN(),
		NumSlots:  sp.NumSlots(),
		FreeStart: sp.freeStart(),
		FreeEnd:   sp.freeEnd(),
		FreeSpace: sp.FreeSpace(),
		NeedsInit: sp.NeedsInit(),
		NextPage:  common.InvalidPageID,
	}
	if HasMagic(sp.Data) {
		h.Magic = fmt.Sprintf("0x%08X", binary.LittleEndian.Uint32(sp.Data[0:4]))
	}
	if !h.NeedsInit && Kind(sp.Data) == KindHeap && len(sp.Data) >= common.PAGE_SIZE {
		h.NextPage = common.PageID(binary.LittleEndian.Uint32(sp.Data[common.PAGE_SIZE-4:]))
	}
	return h
}

// InspectSlots returns the slot array; pageID is used only for RID labels.
func (sp *SlottedPage) InspectSlots(pageID common.PageID, maxHex int) []SlotDump {
	if sp.NeedsInit() || Kind(sp.Data) != KindHeap {
		return nil
	}
	if maxHex <= 0 {
		maxHex = 64
	}
	n := sp.NumSlots()
	out := make([]SlotDump, 0, n)
	for s := uint16(0); s < n; s++ {
		off, length := sp.readSlot(s)
		d := SlotDump{
			Slot:    s,
			Offset:  off,
			Length:  length,
			Deleted: length == DeletedLen,
			RID:     fmt.Sprintf("(%d,%d)", pageID, s),
		}
		if !d.Deleted && int(off)+int(length) <= len(sp.Data) {
			d.Bytes = int(length)
			raw := sp.Data[off : off+length]
			if len(raw) > maxHex {
				d.Hex = hex.EncodeToString(raw[:maxHex]) + "…"
			} else {
				d.Hex = hex.EncodeToString(raw)
			}
		}
		out = append(out, d)
	}
	return out
}
