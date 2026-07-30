package parser

import (
	"fmt"

	"github.com/Khalid6468/nebulastore/internal/table"
)

// Node is the root of the SQL AST (query tree).
type Node interface {
	node()
}

// Statement nodes.
type (
	BeginStmt  struct{}
	CommitStmt struct{}
	AbortStmt  struct{}

	CreateTableStmt struct {
		Name    string
		Columns []ColumnDef
	}
	ColumnDef struct {
		Name string
		Type table.TypeID
		Len  uint16
	}

	DropTableStmt struct {
		Name string
	}

	CreateIndexStmt struct {
		Name   string
		Table  string
		Column string
		Unique bool
	}

	CreateDatabaseStmt struct {
		Name string
	}
	DropDatabaseStmt struct {
		Name string
	}
	UseDatabaseStmt struct {
		Name string
	}
	ShowDatabasesStmt struct{}
	ShowTablesStmt    struct {
		IncludeSystem bool
	}
	ShowIndexesStmt struct {
		Table string // empty = all indexes in current DB
	}
	ShowTraceStmt struct {
		Clear bool
	}
	ShowStatsStmt struct{}

	ShowBufferPoolStmt struct{}
	ShowPageTableStmt  struct{}
	ShowTransactionsStmt struct{}
	ShowLocksStmt      struct{}
	ShowPageStmt       struct {
		PageID uint32
		Slot   *uint16 // optional: dump one slot/record only
	}
	ShowBTreeStmt struct {
		Name   string
		PageID *uint32 // optional: dump one index page only
	}
	ShowWALStmt struct {
		StatusOnly bool
		Limit      int // 0 = all
	}
	ShowCheckpointStmt struct{}

	SetStmt struct {
		Name  string
		Value string
	}

	ExplainStmt struct {
		Analyze bool
		Stmt    Node
	}

	InsertStmt struct {
		Table   string
		Columns []string // optional column list; empty = all columns in order
		Values  []Expr
	}

	SelectStmt struct {
		Targets []SelectTarget // empty / nil means *
		From    string
		Where   Expr
	}
	SelectTarget struct {
		Expr  Expr
		Alias string
	}

	UpdateStmt struct {
		Table string
		Sets  []Assignment
		Where Expr
	}
	Assignment struct {
		Column string
		Value  Expr
	}

	DeleteStmt struct {
		Table string
		Where Expr
	}
)

func (*BeginStmt) node()       {}
func (*CommitStmt) node()      {}
func (*AbortStmt) node()       {}
func (*CreateTableStmt) node() {}
func (*DropTableStmt) node()   {}
func (*CreateIndexStmt) node()    {}
func (*CreateDatabaseStmt) node() {}
func (*DropDatabaseStmt) node()   {}
func (*UseDatabaseStmt) node()    {}
func (*ShowDatabasesStmt) node()  {}
func (*ShowTablesStmt) node()     {}
func (*ShowIndexesStmt) node()    {}
func (*ShowTraceStmt) node()         {}
func (*ShowStatsStmt) node()         {}
func (*ShowBufferPoolStmt) node()    {}
func (*ShowPageTableStmt) node()     {}
func (*ShowTransactionsStmt) node()  {}
func (*ShowLocksStmt) node()         {}
func (*ShowPageStmt) node()          {}
func (*ShowBTreeStmt) node()         {}
func (*ShowWALStmt) node()           {}
func (*ShowCheckpointStmt) node()    {}
func (*SetStmt) node()               {}
func (*ExplainStmt) node()           {}
func (*InsertStmt) node()            {}
func (*SelectStmt) node()      {}
func (*UpdateStmt) node()      {}
func (*DeleteStmt) node()      {}

// Expr nodes in the query tree.
type Expr interface {
	expr()
}

type (
	ColumnRef struct {
		Table string // optional qualifier
		Name  string
	}
	Literal struct {
		Type  table.TypeID // inferred from token form; binder may cast
		Int64 int64
		Bool  bool
		Str   string
		Null  bool
		Raw   string // original text for flexible casting
	}
	BinaryExpr struct {
		Op    BinOp
		Left  Expr
		Right Expr
	}
	CastExpr struct {
		Expr Expr
		Type table.TypeID
		Len  uint16
	}
)

func (*ColumnRef) expr()  {}
func (*Literal) expr()    {}
func (*BinaryExpr) expr() {}
func (*CastExpr) expr()   {}

type BinOp int

const (
	OpEq BinOp = iota
	OpNe
	OpLt
	OpLe
	OpGt
	OpGe
	OpAnd
	OpOr
)

func (op BinOp) String() string {
	switch op {
	case OpEq:
		return "="
	case OpNe:
		return "<>"
	case OpLt:
		return "<"
	case OpLe:
		return "<="
	case OpGt:
		return ">"
	case OpGe:
		return ">="
	case OpAnd:
		return "AND"
	case OpOr:
		return "OR"
	default:
		return "?"
	}
}

// Parse builds a query tree from SQL text.
func Parse(sql string) (Node, error) {
	p := newParser(sql)
	return p.parseStmt()
}

func ParseType(name string, lenHint int) (table.TypeID, uint16, error) {
	switch name {
	case "INT", "INTEGER", "BIGINT":
		return table.TypeInt64, 0, nil
	case "BOOL", "BOOLEAN":
		return table.TypeBool, 0, nil
	case "VARCHAR", "TEXT", "STRING":
		l := uint16(255)
		if lenHint > 0 {
			l = uint16(lenHint)
		}
		return table.TypeVarchar, l, nil
	default:
		return table.TypeInvalid, 0, fmt.Errorf("unknown type %q", name)
	}
}
