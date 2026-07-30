package page

import (
	"encoding/binary"
	"fmt"

	"github.com/Khalid6468/nebulastore/internal/common"
)

// Common page header (little-endian), shared by heap and B+Tree pages:
//
//	magic:u32 | kind:u8 | flags:u8 | reserved:u16 | page_lsn:u64  = 16 bytes
//
// Page 0 (freelist / bootstrap) is not a typed Nebula page and may lack this magic.

const (
	CommonHeaderSize = 16
	Magic            = uint32(0x4E425047) // "NBPG"
)

// PageKind identifies the on-page format after the common header.
type PageKind uint8

const (
	KindUnknown PageKind = iota
	KindHeap
	KindBTreeLeaf
	KindBTreeInternal
)

func (k PageKind) String() string {
	switch k {
	case KindHeap:
		return "HEAP"
	case KindBTreeLeaf:
		return "BTREE_LEAF"
	case KindBTreeInternal:
		return "BTREE_INTERNAL"
	default:
		return fmt.Sprintf("UNKNOWN(%d)", k)
	}
}

// HasMagic reports whether data begins with the Nebula page magic.
func HasMagic(data []byte) bool {
	if len(data) < 4 {
		return false
	}
	return binary.LittleEndian.Uint32(data[0:4]) == Magic
}

// Kind returns the page kind (Unknown if magic missing).
func Kind(data []byte) PageKind {
	if !HasMagic(data) || len(data) < 5 {
		return KindUnknown
	}
	return PageKind(data[4])
}

// SetKind writes the kind byte (does not set magic).
func SetKind(data []byte, kind PageKind) {
	if len(data) < 5 {
		return
	}
	data[4] = byte(kind)
}

// LSN reads the common page LSN.
func LSN(data []byte) common.LSN {
	if len(data) < CommonHeaderSize {
		return 0
	}
	return common.LSN(binary.LittleEndian.Uint64(data[8:16]))
}

// SetLSN writes the common page LSN.
func SetLSN(data []byte, lsn common.LSN) {
	if len(data) < CommonHeaderSize {
		return
	}
	binary.LittleEndian.PutUint64(data[8:16], uint64(lsn))
}

// WriteCommonHeader stamps magic + kind + zero LSN/flags on a page.
func WriteCommonHeader(data []byte, kind PageKind) {
	if len(data) < CommonHeaderSize {
		return
	}
	binary.LittleEndian.PutUint32(data[0:4], Magic)
	data[4] = byte(kind)
	data[5] = 0 // flags
	binary.LittleEndian.PutUint16(data[6:8], 0)
	binary.LittleEndian.PutUint64(data[8:16], 0)
}

// ExpectKind returns an error if the page is not the expected kind.
func ExpectKind(data []byte, want PageKind) error {
	if !HasMagic(data) {
		return fmt.Errorf("page: missing Nebula magic (got kind %s)", Kind(data))
	}
	got := Kind(data)
	if got != want {
		return fmt.Errorf("page: expected kind %s, got %s", want, got)
	}
	return nil
}
