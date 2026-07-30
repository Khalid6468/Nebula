package planner

import (
	"fmt"

	"github.com/Khalid6468/nebulastore/internal/binder"
	"github.com/Khalid6468/nebulastore/internal/catalog"
	"github.com/Khalid6468/nebulastore/internal/parser"
)

type PlanKind int

const (
	PlanBegin PlanKind = iota
	PlanCommit
	PlanAbort
	PlanCreateTable
	PlanDropTable
	PlanCreateIndex
	PlanInsert
	PlanSeqScan
	PlanIndexScan
	PlanUpdate
	PlanDelete
	PlanCreateDatabase
	PlanDropDatabase
	PlanUseDatabase
	PlanShowDatabases
	PlanShowTables
	PlanShowIndexes
)

// Plan is a physical plan produced from a bound query tree.
type Plan struct {
	Kind       PlanKind
	Bound      binder.BoundStatement
	Table      *catalog.TableInfo
	Index      *catalog.IndexInfo
	Projection []int
	Where      binder.BoundExpr
}

// PlanBound chooses physical operators from a bound query tree.
func PlanBound(stmt binder.BoundStatement) (*Plan, error) {
	switch s := stmt.(type) {
	case *binder.BoundBegin:
		return &Plan{Kind: PlanBegin, Bound: stmt}, nil
	case *binder.BoundCommit:
		return &Plan{Kind: PlanCommit, Bound: stmt}, nil
	case *binder.BoundAbort:
		return &Plan{Kind: PlanAbort, Bound: stmt}, nil
	case *binder.BoundCreateTable:
		return &Plan{Kind: PlanCreateTable, Bound: stmt}, nil
	case *binder.BoundDropTable:
		return &Plan{Kind: PlanDropTable, Bound: stmt, Table: s.Table}, nil
	case *binder.BoundCreateIndex:
		return &Plan{Kind: PlanCreateIndex, Bound: stmt, Table: s.Table}, nil
	case *binder.BoundInsert:
		return &Plan{Kind: PlanInsert, Bound: stmt, Table: s.Table}, nil
	case *binder.BoundSelect:
		p := &Plan{Kind: PlanSeqScan, Bound: stmt, Table: s.Table, Projection: s.Projection, Where: s.Where}
		if idx := findEqualityIndex(s); idx != nil {
			p.Kind = PlanIndexScan
			p.Index = idx
		}
		return p, nil
	case *binder.BoundUpdate:
		return &Plan{Kind: PlanUpdate, Bound: stmt, Table: s.Table, Where: s.Where}, nil
	case *binder.BoundDelete:
		return &Plan{Kind: PlanDelete, Bound: stmt, Table: s.Table, Where: s.Where}, nil
	case *binder.BoundCreateDatabase:
		return &Plan{Kind: PlanCreateDatabase, Bound: stmt}, nil
	case *binder.BoundDropDatabase:
		return &Plan{Kind: PlanDropDatabase, Bound: stmt}, nil
	case *binder.BoundUseDatabase:
		return &Plan{Kind: PlanUseDatabase, Bound: stmt}, nil
	case *binder.BoundShowDatabases:
		return &Plan{Kind: PlanShowDatabases, Bound: stmt}, nil
	case *binder.BoundShowTables:
		return &Plan{Kind: PlanShowTables, Bound: stmt}, nil
	case *binder.BoundShowIndexes:
		return &Plan{Kind: PlanShowIndexes, Bound: stmt, Table: s.Table}, nil
	default:
		return nil, fmt.Errorf("planner: unsupported bound statement %T", stmt)
	}
}

func findEqualityIndex(s *binder.BoundSelect) *catalog.IndexInfo {
	bin, ok := s.Where.(*binder.BoundBinary)
	if !ok || bin.Op != parser.OpEq {
		return nil
	}
	var col *binder.BoundColumn
	switch {
	case isColLit(bin.Left, bin.Right):
		col = bin.Left.(*binder.BoundColumn)
	case isColLit(bin.Right, bin.Left):
		col = bin.Right.(*binder.BoundColumn)
	default:
		return nil
	}
	for i := range s.Table.Indexes {
		idx := &s.Table.Indexes[i]
		ci, ok := s.Table.Schema.ColumnIndex(idx.Column)
		if ok && ci == col.Index {
			return idx
		}
	}
	return nil
}

func isColLit(a, b binder.BoundExpr) bool {
	_, c := a.(*binder.BoundColumn)
	_, l := b.(*binder.BoundLiteral)
	return c && l
}
