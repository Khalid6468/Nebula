package txn

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Khalid6468/nebulastore/internal/buffer"
	"github.com/Khalid6468/nebulastore/internal/common"
	"github.com/Khalid6468/nebulastore/internal/observe"
	"github.com/Khalid6468/nebulastore/internal/recovery"
)

var (
	ErrDeadlock   = errors.New("txn: deadlock detected")
	ErrAborted    = errors.New("txn: transaction aborted")
	ErrLockTimeout = errors.New("txn: lock wait timeout")
)

type LockMode int

const (
	LockShared LockMode = iota
	LockExclusive
)

type lockKey struct {
	table string
	page  common.PageID
	slot  uint16
}

type lockReq struct {
	txn  common.TxnID
	mode LockMode
}

// LockManager implements strict 2PL with wait-for-graph deadlock detection.
type LockManager struct {
	mu       sync.Mutex
	granted  map[lockKey][]lockReq
	waiting  map[lockKey][]chan grantMsg
	waitFor  map[common.TxnID]map[common.TxnID]struct{} // edge: waiter -> holder
	txnLocks map[common.TxnID]map[lockKey]LockMode
	timeout  time.Duration
	obs      observe.Publisher
}

type grantMsg struct {
	err error
}

func NewLockManager() *LockManager {
	return NewLockManagerWithObserve(observe.Nop{})
}

func NewLockManagerWithObserve(obs observe.Publisher) *LockManager {
	if obs == nil {
		obs = observe.Nop{}
	}
	return &LockManager{
		granted:  make(map[lockKey][]lockReq),
		waiting:  make(map[lockKey][]chan grantMsg),
		waitFor:  make(map[common.TxnID]map[common.TxnID]struct{}),
		txnLocks: make(map[common.TxnID]map[lockKey]LockMode),
		timeout:  3 * time.Second,
		obs:      obs,
	}
}

// relationLockSlot marks a relation-level lock (not a row).
const relationLockSlot uint16 = 0xFFFF

// LockRelation acquires a table-level shared/exclusive lock.
func (lm *LockManager) LockRelation(txnID common.TxnID, relation string, mode LockMode) error {
	return lm.Lock(txnID, relation, common.RID{PageID: common.InvalidPageID, SlotID: relationLockSlot}, mode)
}

func (lm *LockManager) Lock(txnID common.TxnID, table string, rid common.RID, mode LockMode) error {
	key := lockKey{table: table, page: rid.PageID, slot: rid.SlotID}
	for {
		lm.mu.Lock()
		if lm.canGrant(key, txnID, mode) {
			lm.grant(key, txnID, mode)
			lm.mu.Unlock()
			lm.obs.Inc("lock_grants", 1)
			if lm.obs.Enabled(observe.KindLockGrant) {
				lm.obs.Emit(observe.Event{
					Kind:   observe.KindLockGrant,
					TxnID:  uint64(txnID),
					PageID: uint32(rid.PageID),
					Op:     table,
					Message: lockModeName(mode),
				})
			}
			return nil
		}
		holders := lm.holders(key, txnID)
		if lm.wouldDeadlock(txnID, holders) {
			lm.mu.Unlock()
			lm.obs.Inc("lock_deadlocks", 1)
			if lm.obs.Enabled(observe.KindLockDeadlock) {
				lm.obs.Emit(observe.Event{Kind: observe.KindLockDeadlock, TxnID: uint64(txnID), Op: table, PageID: uint32(rid.PageID)})
			}
			return ErrDeadlock
		}
		ch := make(chan grantMsg, 1)
		lm.waiting[key] = append(lm.waiting[key], ch)
		if lm.waitFor[txnID] == nil {
			lm.waitFor[txnID] = make(map[common.TxnID]struct{})
		}
		for _, h := range holders {
			lm.waitFor[txnID][h] = struct{}{}
		}
		lm.mu.Unlock()

		lm.obs.Inc("lock_waits", 1)
		if lm.obs.Enabled(observe.KindLockWait) {
			lm.obs.Emit(observe.Event{Kind: observe.KindLockWait, TxnID: uint64(txnID), Op: table, PageID: uint32(rid.PageID), Message: lockModeName(mode)})
		}

		select {
		case msg := <-ch:
			if msg.err != nil {
				return msg.err
			}
			// loop to try grant again
		case <-time.After(lm.timeout):
			lm.mu.Lock()
			lm.removeWaiter(key, ch)
			delete(lm.waitFor, txnID)
			lm.mu.Unlock()
			lm.obs.Inc("lock_timeouts", 1)
			if lm.obs.Enabled(observe.KindLockTimeout) {
				lm.obs.Emit(observe.Event{Kind: observe.KindLockTimeout, TxnID: uint64(txnID), Op: table, PageID: uint32(rid.PageID)})
			}
			return ErrLockTimeout
		}
	}
}

func lockModeName(mode LockMode) string {
	if mode == LockExclusive {
		return "X"
	}
	return "S"
}

func (lm *LockManager) UnlockAll(txnID common.TxnID) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	keys := lm.txnLocks[txnID]
	delete(lm.txnLocks, txnID)
	delete(lm.waitFor, txnID)
	for key := range keys {
		reqs := lm.granted[key]
		filtered := reqs[:0]
		for _, r := range reqs {
			if r.txn != txnID {
				filtered = append(filtered, r)
			}
		}
		if len(filtered) == 0 {
			delete(lm.granted, key)
		} else {
			lm.granted[key] = filtered
		}
		lm.wake(key)
	}
}

func (lm *LockManager) canGrant(key lockKey, txnID common.TxnID, mode LockMode) bool {
	reqs := lm.granted[key]
	if len(reqs) == 0 {
		return true
	}
	// Upgrade / already hold
	for _, r := range reqs {
		if r.txn == txnID {
			if mode == LockShared || r.mode == LockExclusive {
				return true
			}
			// want X, hold S: only if sole holder
			return len(reqs) == 1
		}
	}
	if mode == LockShared {
		for _, r := range reqs {
			if r.mode == LockExclusive {
				return false
			}
		}
		return true
	}
	return false
}

func (lm *LockManager) grant(key lockKey, txnID common.TxnID, mode LockMode) {
	reqs := lm.granted[key]
	for i, r := range reqs {
		if r.txn == txnID {
			if mode == LockExclusive {
				reqs[i].mode = LockExclusive
			}
			lm.granted[key] = reqs
			goto track
		}
	}
	lm.granted[key] = append(reqs, lockReq{txn: txnID, mode: mode})
track:
	if lm.txnLocks[txnID] == nil {
		lm.txnLocks[txnID] = make(map[lockKey]LockMode)
	}
	cur := lm.txnLocks[txnID][key]
	if mode == LockExclusive || cur == LockExclusive {
		lm.txnLocks[txnID][key] = LockExclusive
	} else {
		lm.txnLocks[txnID][key] = LockShared
	}
	delete(lm.waitFor, txnID)
}

func (lm *LockManager) holders(key lockKey, except common.TxnID) []common.TxnID {
	var out []common.TxnID
	for _, r := range lm.granted[key] {
		if r.txn != except {
			out = append(out, r.txn)
		}
	}
	return out
}

func (lm *LockManager) wouldDeadlock(waiter common.TxnID, holders []common.TxnID) bool {
	// Cycle if any holder already waits (transitively) for waiter.
	for _, h := range holders {
		if reaches(lm.waitFor, h, waiter, map[common.TxnID]bool{h: true}) {
			return true
		}
	}
	return false
}

func reaches(g map[common.TxnID]map[common.TxnID]struct{}, start, target common.TxnID, seen map[common.TxnID]bool) bool {
	for next := range g[start] {
		if next == target {
			return true
		}
		if seen[next] {
			continue
		}
		seen[next] = true
		if reaches(g, next, target, seen) {
			return true
		}
	}
	return false
}

func (lm *LockManager) wake(key lockKey) {
	waiters := lm.waiting[key]
	if len(waiters) == 0 {
		return
	}
	// wake all; they re-check canGrant
	for _, ch := range waiters {
		select {
		case ch <- grantMsg{}:
		default:
		}
	}
	delete(lm.waiting, key)
}

func (lm *LockManager) removeWaiter(key lockKey, ch chan grantMsg) {
	ws := lm.waiting[key]
	out := ws[:0]
	for _, w := range ws {
		if w != ch {
			out = append(out, w)
		}
	}
	if len(out) == 0 {
		delete(lm.waiting, key)
	} else {
		lm.waiting[key] = out
	}
}

// Transaction is a running txn context.
type Transaction struct {
	ID      common.TxnID
	PrevLSN common.LSN
	Aborted bool
}

// TransactionManager assigns IDs, logs begin/commit/abort, releases locks.
type TransactionManager struct {
	mu     sync.Mutex
	nextID common.TxnID
	log    *recovery.LogManager
	locks  *LockManager
	bpm    *buffer.BufferPoolManager
	obs    observe.Publisher
	active map[common.TxnID]*Transaction
}

func NewTransactionManager(log *recovery.LogManager, locks *LockManager, bpm *buffer.BufferPoolManager) *TransactionManager {
	return NewTransactionManagerWithObserve(log, locks, bpm, observe.Nop{})
}

func NewTransactionManagerWithObserve(log *recovery.LogManager, locks *LockManager, bpm *buffer.BufferPoolManager, obs observe.Publisher) *TransactionManager {
	if obs == nil {
		obs = observe.Nop{}
	}
	return &TransactionManager{
		nextID: 1,
		log:    log,
		locks:  locks,
		bpm:    bpm,
		obs:    obs,
		active: make(map[common.TxnID]*Transaction),
	}
}

func (tm *TransactionManager) Begin() (*Transaction, error) {
	tm.mu.Lock()
	id := tm.nextID
	tm.nextID++
	tx := &Transaction{ID: id}
	tm.active[id] = tx
	tm.mu.Unlock()

	rec := &recovery.LogRecord{TxnID: id, Type: recovery.RecBegin}
	lsn, err := tm.log.Append(rec)
	if err != nil {
		return nil, err
	}
	tx.PrevLSN = lsn
	tm.obs.Inc("txn_begins", 1)
	if tm.obs.Enabled(observe.KindTxnBegin) {
		tm.obs.Emit(observe.Event{Kind: observe.KindTxnBegin, TxnID: uint64(id), LSN: uint64(lsn)})
	}
	return tx, nil
}

func (tm *TransactionManager) Commit(tx *Transaction) error {
	if tx.Aborted {
		return ErrAborted
	}
	rec := &recovery.LogRecord{PrevLSN: tx.PrevLSN, TxnID: tx.ID, Type: recovery.RecCommit}
	lsn, err := tm.log.Append(rec)
	if err != nil {
		return err
	}
	tx.PrevLSN = lsn
	if err := tm.log.Flush(lsn); err != nil {
		return err
	}
	tm.locks.UnlockAll(tx.ID)
	tm.mu.Lock()
	delete(tm.active, tx.ID)
	tm.mu.Unlock()
	tm.obs.Inc("txn_commits", 1)
	if tm.obs.Enabled(observe.KindTxnCommit) {
		tm.obs.Emit(observe.Event{Kind: observe.KindTxnCommit, TxnID: uint64(tx.ID), LSN: uint64(lsn)})
	}
	return nil
}

func (tm *TransactionManager) Abort(tx *Transaction) error {
	tx.Aborted = true
	// Runtime undo: walk WAL undo chain before recording Abort.
	if err := recovery.UndoTxnFrom(tm.bpm, tm.log, tx.PrevLSN); err != nil {
		return fmt.Errorf("txn abort undo: %w", err)
	}
	rec := &recovery.LogRecord{PrevLSN: tx.PrevLSN, TxnID: tx.ID, Type: recovery.RecAbort}
	lsn, err := tm.log.Append(rec)
	if err != nil {
		return err
	}
	tx.PrevLSN = lsn
	_ = tm.log.Flush(lsn)
	tm.locks.UnlockAll(tx.ID)
	tm.mu.Lock()
	delete(tm.active, tx.ID)
	tm.mu.Unlock()
	tm.obs.Inc("txn_aborts", 1)
	if tm.obs.Enabled(observe.KindTxnAbort) {
		tm.obs.Emit(observe.Event{Kind: observe.KindTxnAbort, TxnID: uint64(tx.ID), LSN: uint64(lsn)})
	}
	return nil
}

func (tm *TransactionManager) LogInsert(tx *Transaction, pageID common.PageID, slot uint16, tuple []byte) (common.LSN, error) {
	rec := &recovery.LogRecord{
		PrevLSN: tx.PrevLSN,
		TxnID:   tx.ID,
		Type:    recovery.RecInsert,
		PageID:  pageID,
		SlotID:  slot,
		Body:    append([]byte(nil), tuple...),
	}
	lsn, err := tm.log.Append(rec)
	if err != nil {
		return 0, err
	}
	tx.PrevLSN = lsn
	return lsn, nil
}

func (tm *TransactionManager) LogDelete(tx *Transaction, pageID common.PageID, slot uint16, old []byte) (common.LSN, error) {
	rec := &recovery.LogRecord{
		PrevLSN: tx.PrevLSN,
		TxnID:   tx.ID,
		Type:    recovery.RecDelete,
		PageID:  pageID,
		SlotID:  slot,
		Body:    append([]byte(nil), old...),
	}
	lsn, err := tm.log.Append(rec)
	if err != nil {
		return 0, err
	}
	tx.PrevLSN = lsn
	return lsn, nil
}

func (tm *TransactionManager) LogUpdate(tx *Transaction, pageID common.PageID, slot uint16, body []byte) (common.LSN, error) {
	rec := &recovery.LogRecord{
		PrevLSN: tx.PrevLSN,
		TxnID:   tx.ID,
		Type:    recovery.RecUpdate,
		PageID:  pageID,
		SlotID:  slot,
		Body:    append([]byte(nil), body...),
	}
	lsn, err := tm.log.Append(rec)
	if err != nil {
		return 0, err
	}
	tx.PrevLSN = lsn
	return lsn, nil
}

func (tm *TransactionManager) Locks() *LockManager { return tm.locks }

func (tm *TransactionManager) String() string {
	return fmt.Sprintf("TxnManager(next=%d)", tm.nextID)
}

// TxnSnapshot is one active transaction for introspection.
type TxnSnapshot struct {
	ID      common.TxnID
	PrevLSN common.LSN
	Aborted bool
}

// SnapshotActive returns a copy of the active transaction table.
func (tm *TransactionManager) SnapshotActive() []TxnSnapshot {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	out := make([]TxnSnapshot, 0, len(tm.active))
	for _, tx := range tm.active {
		out = append(out, TxnSnapshot{ID: tx.ID, PrevLSN: tx.PrevLSN, Aborted: tx.Aborted})
	}
	return out
}

// LockSnapshot is one granted lock or a waiting queue summary.
type LockSnapshot struct {
	Table    string
	PageID   common.PageID
	SlotID   uint16
	Mode     string
	State    string // granted | waiting
	TxnID    common.TxnID
	Waiters  int
	Relation bool
}

// SnapshotLocks returns granted locks and waiting-queue summaries.
func (lm *LockManager) SnapshotLocks() []LockSnapshot {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	var out []LockSnapshot
	for key, reqs := range lm.granted {
		for _, r := range reqs {
			out = append(out, LockSnapshot{
				Table:    key.table,
				PageID:   key.page,
				SlotID:   key.slot,
				Mode:     lockModeName(r.mode),
				State:    "granted",
				TxnID:    r.txn,
				Relation: key.slot == relationLockSlot,
			})
		}
	}
	for key, waiters := range lm.waiting {
		if len(waiters) == 0 {
			continue
		}
		out = append(out, LockSnapshot{
			Table:    key.table,
			PageID:   key.page,
			SlotID:   key.slot,
			Mode:     "*",
			State:    "waiting",
			Waiters:  len(waiters),
			Relation: key.slot == relationLockSlot,
		})
	}
	return out
}


