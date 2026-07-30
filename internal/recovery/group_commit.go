package recovery

import (
	"time"

	"github.com/Khalid6468/nebulastore/internal/common"
	"github.com/Khalid6468/nebulastore/internal/observe"
)

// Group commit batches many Flush waiters into one fsync.
//
// Protocol:
//  1. Waiter enqueues (wantLSN, doneCh).
//  2. First waiter becomes leader, sleeps GroupCommitWindow to gather peers,
//     then performs a single write+fsync through max(wantLSN), wakes everyone.
//  3. Followers block on doneCh.
//
// If flushedLSN already covers wantLSN, return immediately.

type flushWaiter struct {
	want common.LSN
	done chan error
}

// GroupCommitWindow is how long the leader waits to batch commits.
// Override in tests via SetGroupCommitWindow.
var defaultGroupCommitWindow = time.Millisecond

func (lm *LogManager) initGroupCommit() {
	lm.window = defaultGroupCommitWindow
}

// SetGroupCommitWindow configures batching delay (0 = no delay, still batches concurrent waiters).
func (lm *LogManager) SetGroupCommitWindow(d time.Duration) {
	lm.groupMu.Lock()
	lm.window = d
	lm.groupMu.Unlock()
}

// Flush ensures the log is durable through at least upTo (group-committed).
func (lm *LogManager) Flush(upTo common.LSN) error {
	if upTo == common.InvalidLSN {
		upTo = 1
	}

	lm.mu.Lock()
	if lm.flushed >= upTo && len(lm.buffer) == 0 {
		lm.mu.Unlock()
		return nil
	}
	lm.mu.Unlock()

	lm.groupMu.Lock()
	// Fast path under group lock + log lock
	lm.mu.Lock()
	if lm.flushed >= upTo && len(lm.buffer) == 0 {
		lm.mu.Unlock()
		lm.groupMu.Unlock()
		return nil
	}
	lm.mu.Unlock()

	w := flushWaiter{want: upTo, done: make(chan error, 1)}
	lm.waiters = append(lm.waiters, w)
	leader := len(lm.waiters) == 1
	window := lm.window
	lm.groupMu.Unlock()

	if leader {
		if window > 0 {
			time.Sleep(window)
		}
		return lm.leaderFlush()
	}
	return <-w.done
}

func (lm *LogManager) leaderFlush() error {
	lm.groupMu.Lock()
	waiters := lm.waiters
	lm.waiters = nil
	var maxLSN common.LSN
	for _, w := range waiters {
		if w.want > maxLSN {
			maxLSN = w.want
		}
	}
	cohort := len(waiters)
	lm.groupMu.Unlock()

	start := time.Now()
	err := lm.doFlush(maxLSN)
	dur := time.Since(start)

	lm.obs.Inc("wal_group_commits", 1)
	lm.obs.Inc("wal_group_cohort", int64(cohort))
	if lm.obs.Enabled(observe.KindWALGroupCommit) {
		lm.obs.Emit(observe.Event{
			Kind:     observe.KindWALGroupCommit,
			LSN:      uint64(maxLSN),
			Cohort:   cohort,
			Duration: dur,
		})
	}

	lm.groupMu.Lock()
	// If more waiters arrived during doFlush, a new leader will handle them.
	lm.groupMu.Unlock()

	for _, w := range waiters {
		// Only signal success if their LSN is covered, else they should re-wait —
		// with single batch maxLSN covers all in this cohort.
		select {
		case w.done <- err:
		default:
		}
	}
	// Leader is also a waiter (first). Return same error.
	return err
}

func (lm *LogManager) doFlush(upTo common.LSN) error {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	if len(lm.buffer) > 0 {
		if _, err := lm.file.Write(lm.buffer); err != nil {
			return err
		}
		lm.buffer = lm.buffer[:0]
	}
	if err := lm.file.Sync(); err != nil {
		return err
	}
	if upTo > lm.flushed {
		lm.flushed = upTo
	}
	// Also advance flushed to cover everything written; nextLSN-1 is last assigned.
	if lm.nextLSN > 1 && lm.nextLSN-1 > lm.flushed {
		lm.flushed = lm.nextLSN - 1
	}
	lm.obs.Inc("wal_flushes", 1)
	if lm.obs.Enabled(observe.KindWALFlush) {
		lm.obs.Emit(observe.Event{Kind: observe.KindWALFlush, LSN: uint64(lm.flushed)})
	}
	return nil
}
