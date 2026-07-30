package planner

import (
	"fmt"
	"strings"
)

// FormatPlan returns a human-readable physical plan tree.
func FormatPlan(p *Plan) string {
	if p == nil {
		return "<nil plan>"
	}
	var b strings.Builder
	switch p.Kind {
	case PlanSeqScan:
		fmt.Fprintf(&b, "SeqScan(%s)", tableName(p))
		if p.Where != nil {
			b.WriteString(" Filter")
		}
		if len(p.Projection) > 0 {
			fmt.Fprintf(&b, " Project[%v]", p.Projection)
		}
	case PlanIndexScan:
		idx := "?"
		if p.Index != nil {
			idx = p.Index.Name
		}
		fmt.Fprintf(&b, "IndexScan(%s USING %s)", tableName(p), idx)
		if len(p.Projection) > 0 {
			fmt.Fprintf(&b, " Project[%v]", p.Projection)
		}
	case PlanInsert:
		fmt.Fprintf(&b, "Insert(%s)", tableName(p))
	case PlanUpdate:
		fmt.Fprintf(&b, "Update(%s)", tableName(p))
	case PlanDelete:
		fmt.Fprintf(&b, "Delete(%s)", tableName(p))
	case PlanCreateTable:
		b.WriteString("CreateTable")
	case PlanDropTable:
		fmt.Fprintf(&b, "DropTable(%s)", tableName(p))
	case PlanCreateIndex:
		b.WriteString("CreateIndex")
	case PlanBegin:
		b.WriteString("Begin")
	case PlanCommit:
		b.WriteString("Commit")
	case PlanAbort:
		b.WriteString("Abort")
	case PlanShowTables:
		b.WriteString("ShowTables")
	case PlanShowIndexes:
		b.WriteString("ShowIndexes")
	case PlanShowDatabases:
		b.WriteString("ShowDatabases")
	default:
		fmt.Fprintf(&b, "Plan(%d)", int(p.Kind))
	}
	return b.String()
}

func tableName(p *Plan) string {
	if p.Table != nil {
		return p.Table.Name
	}
	return "?"
}

// KindName returns a short operator name for tracing.
func KindName(k PlanKind) string {
	switch k {
	case PlanSeqScan:
		return "seq_scan"
	case PlanIndexScan:
		return "index_scan"
	case PlanInsert:
		return "insert"
	case PlanUpdate:
		return "update"
	case PlanDelete:
		return "delete"
	default:
		return fmt.Sprintf("plan_%d", int(k))
	}
}
