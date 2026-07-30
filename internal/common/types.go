// Common package contains the fundamental types used across the NebulaStore
package common

// PageID uniquely identifies a page on disk. The disk manager maps a PageID
// to a byte offset in the database file: offset = PageID * PAGE_SIZE.
// PageID 0 is reserved as InvalidPageID — no real page has this ID.
//
// 32-bit PageID caps the addressable space at 2^32 * PAGE_SIZE = 16TB per
// database file. This matches PostgreSQL, MySQL InnoDB, and SQLite. The benefit
// is smaller B-Tree internal node pointers and smaller RIDs in leaf nodes,
// increasing fanout and reducing tree height. If multi-file support is added
// later (one file per table), the per-database limit grows beyond 16TB.
type PageID uint32

// FrameID identifies a slot in the buffer pool's in-memory frame array.
// FrameIDs are internal to the buffer pool. Nothing outside the buffer pool
// package should ever store or reason about a FrameID.
type FrameID uint32

// LSN is a Log Sequence Number. The WAL log manager assigns a unique,
// monotonically increasing LSN to every log record it writes. LSN is the
// logical clock of the database — it establishes the ordering of all
// modifications across the entire system.
//
// Every page in the buffer pool carries a pageLSN: the LSN of the most recent
// log record that modified it. The WAL rule: a page may not be written to disk
// unless the log has been flushed up to at least that page's pageLSN.
//
// LSN 0 is reserved as InvalidLSN — meaning "this page has never been modified"
// or "there is no associated log record".
type LSN uint64

// TxnID uniquely identifies a transaction. Assigned by the transaction manager
// in strictly increasing order. TxnID 0 is reserved as InvalidTxnID.
type TxnID uint64

// RID (Record ID) is the stable physical address of a record inside a heap file.
// It is a (PageID, SlotID) pair pointing to a specific slot in a specific page.
//
// RIDs are stored in B-Tree leaf nodes as pointers to actual rows. When an index
// scan finds a matching key, it retrieves the RID and passes it to the heap file
// to fetch the full record.
//
// RIDs can become stale if a record is deleted and re-inserted (it gets a new
// slot), but they are stable across updates that do not move the record.
type RID struct {
	PageID PageID
	SlotID uint16
}

// PAGE_SIZE is the fundamental unit of I/O in NebulaStore. Every page on disk
// and every frame in the buffer pool is exactly PAGE_SIZE bytes. This value
// matches the default OS memory page size, which ensures that a single database
// page read/write maps to a single OS page fault and a single disk sector
// (assuming 4KB sector alignment).
//
// All components that allocate or interpret pages must use this constant.
// Never hardcode 4096 anywhere else in the codebase.
const PAGE_SIZE = 4096

// Sentinel values — used as "null" or "not set" for each ID type.
// Prefer these named constants over bare 0 comparisons throughout the codebase.
const (
	InvalidPageID PageID = 0
	InvalidLSN    LSN    = 0
	InvalidTxnID  TxnID  = 0
)
