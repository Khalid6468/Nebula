package execution

import (
	"github.com/Khalid6468/nebulastore/internal/common"
	"github.com/Khalid6468/nebulastore/internal/table"
)

// Executor is the Volcano (iterator) interface.
type Executor interface {
	Init() error
	Next() (*table.Tuple, error)
	Close() error
}

// SeqScanExecutor scans a table heap.
type SeqScanExecutor struct {
	Heap   *table.TableHeap
	Filter func(*table.Tuple) (bool, error)
	it     *table.Iterator
}

func (e *SeqScanExecutor) Init() error {
	e.it = e.Heap.Iter()
	return nil
}

func (e *SeqScanExecutor) Next() (*table.Tuple, error) {
	for {
		tup, _, err := e.it.Next()
		if err != nil {
			return nil, err
		}
		if tup == nil {
			return nil, nil
		}
		if e.Filter != nil {
			ok, err := e.Filter(tup)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
		}
		return tup, nil
	}
}

func (e *SeqScanExecutor) Close() error { return nil }

// IndexScanExecutor yields tuples for a list of RIDs (from B+Tree).
type IndexScanExecutor struct {
	Heap *table.TableHeap
	RIDs []common.RID
	i    int
}

func (e *IndexScanExecutor) Init() error { e.i = 0; return nil }

func (e *IndexScanExecutor) Next() (*table.Tuple, error) {
	if e.i >= len(e.RIDs) {
		return nil, nil
	}
	rid := e.RIDs[e.i]
	e.i++
	return e.Heap.Get(rid)
}

func (e *IndexScanExecutor) Close() error { return nil }

// ProjectionExecutor projects columns by index.
type ProjectionExecutor struct {
	Child   Executor
	Indices []int
}

func (e *ProjectionExecutor) Init() error { return e.Child.Init() }

func (e *ProjectionExecutor) Next() (*table.Tuple, error) {
	tup, err := e.Child.Next()
	if err != nil || tup == nil {
		return tup, err
	}
	out := make([]table.Value, len(e.Indices))
	for i, idx := range e.Indices {
		out[i] = tup.Values[idx]
	}
	return &table.Tuple{Values: out}, nil
}

func (e *ProjectionExecutor) Close() error { return e.Child.Close() }

// LimitExecutor stops after N rows.
type LimitExecutor struct {
	Child Executor
	Limit int
	seen  int
}

func (e *LimitExecutor) Init() error { e.seen = 0; return e.Child.Init() }

func (e *LimitExecutor) Next() (*table.Tuple, error) {
	if e.seen >= e.Limit {
		return nil, nil
	}
	tup, err := e.Child.Next()
	if tup != nil {
		e.seen++
	}
	return tup, err
}

func (e *LimitExecutor) Close() error { return e.Child.Close() }

// NestedLoopJoinExecutor is a simple nested-loop join.
type NestedLoopJoinExecutor struct {
	Left     Executor
	Right    Executor
	Pred     func(l, r *table.Tuple) bool
	leftTup  *table.Tuple
	rightInit bool
}

func (e *NestedLoopJoinExecutor) Init() error {
	if err := e.Left.Init(); err != nil {
		return err
	}
	e.leftTup = nil
	e.rightInit = false
	return nil
}

func (e *NestedLoopJoinExecutor) Next() (*table.Tuple, error) {
	for {
		if e.leftTup == nil {
			lt, err := e.Left.Next()
			if err != nil || lt == nil {
				return lt, err
			}
			e.leftTup = lt
			if err := e.Right.Init(); err != nil {
				return nil, err
			}
			e.rightInit = true
		}
		rt, err := e.Right.Next()
		if err != nil {
			return nil, err
		}
		if rt == nil {
			e.leftTup = nil
			continue
		}
		if e.Pred != nil && !e.Pred(e.leftTup, rt) {
			continue
		}
		vals := append(append([]table.Value{}, e.leftTup.Values...), rt.Values...)
		return &table.Tuple{Values: vals}, nil
	}
}

func (e *NestedLoopJoinExecutor) Close() error {
	_ = e.Left.Close()
	return e.Right.Close()
}
