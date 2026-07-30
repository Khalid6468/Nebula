package observe

import (
	"fmt"
	"strings"
	"time"
)

// Level controls which events are recorded in the trace ring.
type Level int

const (
	LevelOff Level = iota
	LevelLogical
	LevelStorage
	LevelAll
)

func ParseLevel(s string) (Level, error) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "OFF", "0", "":
		return LevelOff, nil
	case "LOGICAL", "1":
		return LevelLogical, nil
	case "STORAGE", "2":
		return LevelStorage, nil
	case "ALL", "3":
		return LevelAll, nil
	default:
		return LevelOff, fmt.Errorf("observe: unknown trace level %q", s)
	}
}

func (l Level) String() string {
	switch l {
	case LevelOff:
		return "OFF"
	case LevelLogical:
		return "LOGICAL"
	case LevelStorage:
		return "STORAGE"
	case LevelAll:
		return "ALL"
	default:
		return "OFF"
	}
}

// Kind identifies an event type.
type Kind string

const (
	// Logical / query
	KindQueryParse Kind = "query.parse"
	KindQueryBind  Kind = "query.bind"
	KindQueryPlan  Kind = "query.plan"
	KindExecInit   Kind = "exec.op_init"
	KindExecNext   Kind = "exec.op_next"
	KindExecClose  Kind = "exec.op_close"
	KindExplain    Kind = "query.explain"

	// Storage
	KindDiskRead  Kind = "disk.read"
	KindDiskWrite Kind = "disk.write"
	KindDiskSync  Kind = "disk.sync"
	KindDiskAlloc Kind = "disk.alloc"

	KindBPMFetchHit  Kind = "bpm.fetch_hit"
	KindBPMFetchMiss Kind = "bpm.fetch_miss"
	KindBPMNew       Kind = "bpm.new"
	KindBPMUnpin     Kind = "bpm.unpin"
	KindBPMEvict     Kind = "bpm.evict"
	KindBPMFlush     Kind = "bpm.flush"

	KindBTreeCrab  Kind = "btree.crab_step"
	KindBTreeSplit Kind = "btree.split"
	KindBTreeRoot  Kind = "btree.root_change"

	// WAL / txn / locks
	KindWALAppend       Kind = "wal.append"
	KindWALFlush        Kind = "wal.flush"
	KindWALGroupCommit  Kind = "wal.group_commit"
	KindTxnBegin        Kind = "txn.begin"
	KindTxnCommit       Kind = "txn.commit"
	KindTxnAbort        Kind = "txn.abort"
	KindLockWait        Kind = "lock.wait"
	KindLockGrant       Kind = "lock.grant"
	KindLockTimeout     Kind = "lock.timeout"
	KindLockDeadlock    Kind = "lock.deadlock"
	KindLatchAcquire    Kind = "latch.acquire"
	KindLatchRelease    Kind = "latch.release"
)

// MinLevel returns the minimum session level required to emit this kind.
func (k Kind) MinLevel() Level {
	switch k {
	case KindQueryParse, KindQueryBind, KindQueryPlan, KindExecInit, KindExecNext, KindExecClose, KindExplain,
		KindTxnBegin, KindTxnCommit, KindTxnAbort:
		return LevelLogical
	case KindDiskRead, KindDiskWrite, KindDiskSync, KindDiskAlloc,
		KindBPMFetchHit, KindBPMFetchMiss, KindBPMNew, KindBPMUnpin, KindBPMEvict, KindBPMFlush,
		KindBTreeCrab, KindBTreeSplit, KindBTreeRoot:
		return LevelStorage
	default:
		return LevelAll
	}
}

// Event is one structured observability record.
type Event struct {
	Ts     time.Time
	DB     string
	TxnID  uint64
	StmtID uint64
	Kind   Kind
	// Common optional fields
	PageID    uint32
	LSN       uint64
	FrameID   uint32
	Cohort    int
	Duration  time.Duration
	Message   string
	Hit       bool
	Dirty     bool
	WriteLatch bool
	Op        string
	Rows      int64
}

// FormatLine renders a human-readable trace line.
func (e Event) FormatLine() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s stmt=%d txn=%d %s", e.Ts.Format("15:04:05.000"), e.StmtID, e.TxnID, e.Kind)
	if e.DB != "" {
		fmt.Fprintf(&b, " db=%s", e.DB)
	}
	if e.PageID != 0 {
		fmt.Fprintf(&b, " page=%d", e.PageID)
	}
	if e.FrameID != 0 || e.Kind == KindBPMEvict {
		fmt.Fprintf(&b, " frame=%d", e.FrameID)
	}
	if e.LSN != 0 {
		fmt.Fprintf(&b, " lsn=%d", e.LSN)
	}
	if e.Cohort != 0 {
		fmt.Fprintf(&b, " cohort=%d", e.Cohort)
	}
	if e.Duration != 0 {
		fmt.Fprintf(&b, " dur=%s", e.Duration)
	}
	if e.Op != "" {
		fmt.Fprintf(&b, " op=%s", e.Op)
	}
	if e.Rows != 0 {
		fmt.Fprintf(&b, " rows=%d", e.Rows)
	}
	if e.Hit {
		b.WriteString(" hit")
	}
	if e.Dirty {
		b.WriteString(" dirty")
	}
	if e.WriteLatch {
		b.WriteString(" W")
	}
	if e.Message != "" {
		fmt.Fprintf(&b, " %s", e.Message)
	}
	return b.String()
}
