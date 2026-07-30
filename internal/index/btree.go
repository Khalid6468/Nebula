package index

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/Khalid6468/nebulastore/internal/buffer"
	"github.com/Khalid6468/nebulastore/internal/common"
	"github.com/Khalid6468/nebulastore/internal/page"
	"github.com/Khalid6468/nebulastore/internal/table"
)

// B+Tree page layout (little-endian):
//
//	[ common header 16B: magic|kind|flags|pad|lsn ]
//	numKeys:u16 | pad:u16 | parent:u32 | nextLeaf:u32 | leftmost:u32  = 32B total header
//
// Leaf entry: keyLen:u16 | key | pageID:u32 | slot:u16
// Internal entry: keyLen:u16 | key | child:u32
// Kind is page.KindBTreeLeaf or page.KindBTreeInternal (replaces old isLeaf byte).

const headerSize = page.CommonHeaderSize + 16 // 32

const (
	btNumKeysOff   = page.CommonHeaderSize + 0  // 16
	btParentOff    = page.CommonHeaderSize + 4  // 20
	btNextLeafOff  = page.CommonHeaderSize + 8  // 24
	btLeftmostOff  = page.CommonHeaderSize + 12 // 28
)

var (
	ErrKeyNotFound  = errors.New("index: key not found")
	ErrDuplicateKey = errors.New("index: duplicate key")
)

// EncodeKey serializes a Value into a comparable byte key.
func EncodeKey(v table.Value) ([]byte, error) {
	if v.Null {
		return []byte{0}, nil
	}
	switch v.Type {
	case table.TypeInt64:
		buf := make([]byte, 1+8)
		buf[0] = 1
		binary.BigEndian.PutUint64(buf[1:], uint64(v.Int64)^0x8000000000000000)
		return buf, nil
	case table.TypeBool:
		if v.Bool {
			return []byte{2, 1}, nil
		}
		return []byte{2, 0}, nil
	case table.TypeVarchar:
		buf := make([]byte, 1+len(v.Varchar))
		buf[0] = 3
		copy(buf[1:], v.Varchar)
		return buf, nil
	default:
		return nil, fmt.Errorf("index: unsupported key type")
	}
}

func setParentOnPage(bpm *buffer.BufferPoolManager, pageID, parent common.PageID) error {
	p, err := bpm.FetchPage(pageID)
	if err != nil {
		return err
	}
	p.WLatch()
	setParent(p.Data, parent)
	p.WUnlatch()
	return bpm.UnpinPage(pageID, true)
}

func fixParents(bpm *buffer.BufferPoolManager, data []byte, parent common.PageID) {
	for _, c := range internalChildren(data) {
		_ = setParentOnPage(bpm, c, parent)
	}
}

type leafEntry struct {
	key []byte
	rid common.RID
}

func isLeaf(data []byte) bool {
	return page.Kind(data) == page.KindBTreeLeaf
}

func getNumKeys(data []byte) uint16 {
	return binary.LittleEndian.Uint16(data[btNumKeysOff : btNumKeysOff+2])
}
func setNumKeys(data []byte, n uint16) {
	binary.LittleEndian.PutUint16(data[btNumKeysOff:btNumKeysOff+2], n)
}
func getParent(data []byte) common.PageID {
	return common.PageID(binary.LittleEndian.Uint32(data[btParentOff : btParentOff+4]))
}
func setParent(data []byte, p common.PageID) {
	binary.LittleEndian.PutUint32(data[btParentOff:btParentOff+4], uint32(p))
}
func getNextLeaf(data []byte) common.PageID {
	return common.PageID(binary.LittleEndian.Uint32(data[btNextLeafOff : btNextLeafOff+4]))
}
func setNextLeaf(data []byte, p common.PageID) {
	binary.LittleEndian.PutUint32(data[btNextLeafOff:btNextLeafOff+4], uint32(p))
}

func initLeaf(data []byte, parent common.PageID) {
	for i := range data {
		data[i] = 0
	}
	page.WriteCommonHeader(data, page.KindBTreeLeaf)
	setParent(data, parent)
	setNextLeaf(data, common.InvalidPageID)
	setLeftmostChild(data, common.InvalidPageID)
}

func initInternal(data []byte, parent, leftmost common.PageID) {
	for i := range data {
		data[i] = 0
	}
	page.WriteCommonHeader(data, page.KindBTreeInternal)
	setParent(data, parent)
	setNextLeaf(data, common.InvalidPageID)
	setLeftmostChild(data, leftmost)
}

func getLeftmostChild(data []byte) common.PageID {
	return common.PageID(binary.LittleEndian.Uint32(data[btLeftmostOff : btLeftmostOff+4]))
}
func setLeftmostChild(data []byte, c common.PageID) {
	binary.LittleEndian.PutUint32(data[btLeftmostOff:btLeftmostOff+4], uint32(c))
}

func leafPayloadStart() int { return headerSize }

func leafEntries(data []byte) []leafEntry {
	n := int(getNumKeys(data))
	off := leafPayloadStart()
	out := make([]leafEntry, 0, n)
	for i := 0; i < n; i++ {
		klen := int(binary.LittleEndian.Uint16(data[off : off+2]))
		off += 2
		key := append([]byte(nil), data[off:off+klen]...)
		off += klen
		pid := common.PageID(binary.LittleEndian.Uint32(data[off : off+4]))
		off += 4
		slot := binary.LittleEndian.Uint16(data[off : off+2])
		off += 2
		out = append(out, leafEntry{key: key, rid: common.RID{PageID: pid, SlotID: slot}})
	}
	return out
}

func writeLeafEntries(data []byte, entries []leafEntry) {
	off := leafPayloadStart()
	for _, e := range entries {
		binary.LittleEndian.PutUint16(data[off:off+2], uint16(len(e.key)))
		off += 2
		copy(data[off:], e.key)
		off += len(e.key)
		binary.LittleEndian.PutUint32(data[off:off+4], uint32(e.rid.PageID))
		off += 4
		binary.LittleEndian.PutUint16(data[off:off+2], e.rid.SlotID)
		off += 2
	}
	setNumKeys(data, uint16(len(entries)))
}

func leafUsed(data []byte) int {
	used := leafPayloadStart()
	for _, e := range leafEntries(data) {
		used += 2 + len(e.key) + 4 + 2
	}
	return used
}

func leafCanInsert(data []byte, key []byte) bool {
	need := 2 + len(key) + 4 + 2
	return leafUsed(data)+need <= common.PAGE_SIZE
}

func leafFind(data []byte, key []byte) (common.RID, int, bool) {
	entries := leafEntries(data)
	for i, e := range entries {
		if bytes.Equal(e.key, key) {
			return e.rid, i, true
		}
	}
	return common.RID{}, -1, false
}

func leafCollect(data []byte, key []byte) []common.RID {
	var out []common.RID
	for _, e := range leafEntries(data) {
		if bytes.Equal(e.key, key) {
			out = append(out, e.rid)
		}
	}
	return out
}

func leafInsert(data []byte, key []byte, rid common.RID) {
	entries := leafEntries(data)
	entries = append(entries, leafEntry{key: key, rid: rid})
	for i := len(entries) - 1; i > 0; i-- {
		if bytes.Compare(entries[i-1].key, entries[i].key) <= 0 {
			break
		}
		entries[i-1], entries[i] = entries[i], entries[i-1]
	}
	writeLeafEntries(data, entries)
}

func leafSplit(left, right []byte, key []byte, rid common.RID) []byte {
	entries := leafEntries(left)
	entries = append(entries, leafEntry{key: append([]byte(nil), key...), rid: rid})
	for i := len(entries) - 1; i > 0; i-- {
		if bytes.Compare(entries[i-1].key, entries[i].key) <= 0 {
			break
		}
		entries[i-1], entries[i] = entries[i], entries[i-1]
	}
	mid := len(entries) / 2
	writeLeafEntries(left, entries[:mid])
	writeLeafEntries(right, entries[mid:])
	return append([]byte(nil), entries[mid].key...)
}

type internalEntry struct {
	key   []byte
	child common.PageID
}

func internalEntries(data []byte) []internalEntry {
	n := int(getNumKeys(data))
	off := headerSize
	out := make([]internalEntry, 0, n)
	for i := 0; i < n; i++ {
		klen := int(binary.LittleEndian.Uint16(data[off : off+2]))
		off += 2
		key := append([]byte(nil), data[off:off+klen]...)
		off += klen
		child := common.PageID(binary.LittleEndian.Uint32(data[off : off+4]))
		off += 4
		out = append(out, internalEntry{key: key, child: child})
	}
	return out
}

func writeInternalEntries(data []byte, leftmost common.PageID, entries []internalEntry) {
	setLeftmostChild(data, leftmost)
	off := headerSize
	for _, e := range entries {
		binary.LittleEndian.PutUint16(data[off:off+2], uint16(len(e.key)))
		off += 2
		copy(data[off:], e.key)
		off += len(e.key)
		binary.LittleEndian.PutUint32(data[off:off+4], uint32(e.child))
		off += 4
	}
	setNumKeys(data, uint16(len(entries)))
}

func internalUsed(data []byte) int {
	used := headerSize
	for _, e := range internalEntries(data) {
		used += 2 + len(e.key) + 4
	}
	return used
}

func internalCanInsert(data []byte, key []byte) bool {
	return internalUsed(data)+2+len(key)+4 <= common.PAGE_SIZE
}

func internalInsert(data []byte, key []byte, child common.PageID) {
	entries := internalEntries(data)
	entries = append(entries, internalEntry{key: append([]byte(nil), key...), child: child})
	for i := len(entries) - 1; i > 0; i-- {
		if bytes.Compare(entries[i-1].key, entries[i].key) <= 0 {
			break
		}
		entries[i-1], entries[i] = entries[i], entries[i-1]
	}
	writeInternalEntries(data, getLeftmostChild(data), entries)
}

func internalFindChild(data []byte, key []byte) common.PageID {
	entries := internalEntries(data)
	child := getLeftmostChild(data)
	for _, e := range entries {
		if bytes.Compare(key, e.key) < 0 {
			return child
		}
		child = e.child
	}
	return child
}

func internalChildren(data []byte) []common.PageID {
	out := []common.PageID{getLeftmostChild(data)}
	for _, e := range internalEntries(data) {
		out = append(out, e.child)
	}
	return out
}

func internalSplit(left, right []byte, key []byte, child common.PageID) []byte {
	entries := internalEntries(left)
	entries = append(entries, internalEntry{key: append([]byte(nil), key...), child: child})
	for i := len(entries) - 1; i > 0; i-- {
		if bytes.Compare(entries[i-1].key, entries[i].key) <= 0 {
			break
		}
		entries[i-1], entries[i] = entries[i], entries[i-1]
	}
	mid := len(entries) / 2
	up := append([]byte(nil), entries[mid].key...)
	leftmost := getLeftmostChild(left)
	writeInternalEntries(left, leftmost, entries[:mid])
	writeInternalEntries(right, entries[mid].child, entries[mid+1:])
	return up
}
