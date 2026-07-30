package engine

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/Khalid6468/nebulastore/internal/observe"
	"github.com/Khalid6468/nebulastore/internal/parser"
	"github.com/Khalid6468/nebulastore/internal/planner"
	"github.com/Khalid6468/nebulastore/internal/table"
)

func (db *DB) execSet(n *parser.SetStmt) (*Result, error) {
	name := strings.ToLower(n.Name)
	switch name {
	case "trace_level", "trace":
		lvl, err := observe.ParseLevel(n.Value)
		if err != nil {
			return nil, err
		}
		db.Obs.SetLevel(lvl)
		return &Result{Message: fmt.Sprintf("SET trace_level = %s", lvl)}, nil
	default:
		return nil, fmt.Errorf("unknown setting %q (supported: trace_level)", n.Name)
	}
}

func (db *DB) execShowTrace(n *parser.ShowTraceStmt) (*Result, error) {
	if n.Clear {
		db.Obs.ClearTrace()
		return &Result{Message: "TRACE cleared"}, nil
	}
	evs := db.Obs.Trace()
	res := &Result{
		Columns: []string{"event"},
		Message: fmt.Sprintf("%d events (level=%s)", len(evs), db.Obs.Level()),
	}
	for _, e := range evs {
		res.Rows = append(res.Rows, []table.Value{table.StringValue(e.FormatLine())})
	}
	return res, nil
}

func (db *DB) execShowStats() (*Result, error) {
	snap := db.Obs.SnapshotCounters()
	keys := make([]string, 0, len(snap))
	for k := range snap {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	res := &Result{
		Columns: []string{"name", "value"},
		Message: fmt.Sprintf("%d counters", len(keys)),
	}
	for _, k := range keys {
		res.Rows = append(res.Rows, []table.Value{
			table.StringValue(k),
			table.Int64Value(snap[k]),
		})
	}
	return res, nil
}

func (db *DB) execExplain(n *parser.ExplainStmt) (*Result, error) {
	bound, err := db.Binder.Bind(n.Stmt)
	if err != nil {
		return nil, err
	}
	plan, err := planner.PlanBound(bound)
	if err != nil {
		return nil, err
	}
	planText := planner.FormatPlan(plan)
	if db.Obs.Enabled(observe.KindExplain) {
		db.Obs.Emit(observe.Event{Kind: observe.KindExplain, Op: planText, Message: fmt.Sprintf("analyze=%v", n.Analyze)})
	}

	if !n.Analyze {
		return &Result{
			Columns: []string{"QUERY PLAN"},
			Rows:    [][]table.Value{{table.StringValue(planText)}},
			Message: "EXPLAIN",
		}, nil
	}

	before := db.Obs.SnapshotCounters()
	start := time.Now()
	res, err := db.execute(plan)
	elapsed := time.Since(start)
	if err != nil {
		return nil, err
	}
	after := db.Obs.SnapshotCounters()

	out := &Result{
		Columns: []string{"QUERY PLAN"},
		Message: "EXPLAIN ANALYZE",
	}
	out.Rows = append(out.Rows, []table.Value{table.StringValue(planText)})
	out.Rows = append(out.Rows, []table.Value{table.StringValue(fmt.Sprintf("Execution Time: %s", elapsed))})
	if res != nil {
		out.Rows = append(out.Rows, []table.Value{table.StringValue(fmt.Sprintf("Rows: %d", len(res.Rows)))})
		if res.Message != "" {
			out.Rows = append(out.Rows, []table.Value{table.StringValue("Result: " + res.Message)})
		}
	}
	interesting := []string{
		"bpm_hits", "bpm_misses", "bpm_news", "bpm_evicts", "bpm_flushes",
		"disk_reads", "disk_writes", "disk_syncs",
		"wal_appends", "wal_flushes", "wal_group_commits",
		"lock_waits", "lock_grants", "btree_crab_steps", "btree_splits",
	}
	for _, name := range interesting {
		delta := after[name] - before[name]
		if delta == 0 {
			continue
		}
		out.Rows = append(out.Rows, []table.Value{
			table.StringValue(fmt.Sprintf("  %s: +%d", name, delta)),
		})
	}
	return out, nil
}
