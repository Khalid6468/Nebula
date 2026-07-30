package binder

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/Khalid6468/nebulastore/internal/catalog"
	"github.com/Khalid6468/nebulastore/internal/parser"
	"github.com/Khalid6468/nebulastore/internal/table"
)

// BoundStatement is a type-checked, name-resolved query tree ready for planning.
type BoundStatement interface {
	bound()
}

type (
	BoundBegin  struct{}
	BoundCommit struct{}
	BoundAbort  struct{}

	BoundCreateTable struct {
		Name   string
		Schema table.Schema
	}
	BoundDropTable struct {
		Table *catalog.TableInfo
	}
	BoundCreateIndex struct {
		Name     string
		Table    *catalog.TableInfo
		Column   string
		ColIndex int
		Unique   bool
	}
	BoundInsert struct {
		Table  *catalog.TableInfo
		Values []table.Value // already cast to column types
	}
	BoundSelect struct {
		Table      *catalog.TableInfo
		Projection []int // column indices; nil = all
		Where      BoundExpr
	}
	BoundUpdate struct {
		Table    *catalog.TableInfo
		ColIndex int
		Value    table.Value
		Where    BoundExpr
	}
	BoundDelete struct {
		Table *catalog.TableInfo
		Where BoundExpr
	}

	BoundCreateDatabase struct{ Name string }
	BoundDropDatabase   struct{ Name string }
	BoundUseDatabase    struct{ Name string }
	BoundShowDatabases  struct{}
	BoundShowTables     struct{ IncludeSystem bool }
	BoundShowIndexes    struct {
		Table *catalog.TableInfo // nil = all
	}
)

func (*BoundBegin) bound()          {}
func (*BoundCommit) bound()         {}
func (*BoundAbort) bound()          {}
func (*BoundCreateTable) bound()    {}
func (*BoundDropTable) bound()      {}
func (*BoundCreateIndex) bound()    {}
func (*BoundInsert) bound()         {}
func (*BoundSelect) bound()         {}
func (*BoundUpdate) bound()         {}
func (*BoundDelete) bound()         {}
func (*BoundCreateDatabase) bound() {}
func (*BoundDropDatabase) bound()   {}
func (*BoundUseDatabase) bound()    {}
func (*BoundShowDatabases) bound()  {}
func (*BoundShowTables) bound()     {}
func (*BoundShowIndexes) bound()    {}

// BoundExpr is a resolved expression with a known result type.
type BoundExpr interface {
	Type() table.TypeID
	Eval(tup *table.Tuple) (table.Value, error)
}

type (
	BoundColumn struct {
		Index int
		Typ   table.TypeID
	}
	BoundLiteral struct {
		Val table.Value
	}
	BoundBinary struct {
		Op          parser.BinOp
		Left, Right BoundExpr
		Typ         table.TypeID
	}
	BoundCast struct {
		Child BoundExpr
		Typ   table.TypeID
	}
)

func (e *BoundColumn) Type() table.TypeID  { return e.Typ }
func (e *BoundLiteral) Type() table.TypeID { return e.Val.Type }
func (e *BoundBinary) Type() table.TypeID  { return e.Typ }
func (e *BoundCast) Type() table.TypeID    { return e.Typ }

func (e *BoundColumn) Eval(tup *table.Tuple) (table.Value, error) {
	return tup.Values[e.Index], nil
}
func (e *BoundLiteral) Eval(tup *table.Tuple) (table.Value, error) {
	return e.Val, nil
}
func (e *BoundCast) Eval(tup *table.Tuple) (table.Value, error) {
	v, err := e.Child.Eval(tup)
	if err != nil {
		return table.Value{}, err
	}
	return castValue(v, e.Typ)
}
func (e *BoundBinary) Eval(tup *table.Tuple) (table.Value, error) {
	l, err := e.Left.Eval(tup)
	if err != nil {
		return table.Value{}, err
	}
	r, err := e.Right.Eval(tup)
	if err != nil {
		return table.Value{}, err
	}
	if e.Op == parser.OpAnd || e.Op == parser.OpOr {
		lb, rb := truthy(l), truthy(r)
		if e.Op == parser.OpAnd {
			return table.BoolValue(lb && rb), nil
		}
		return table.BoolValue(lb || rb), nil
	}
	cmp := l.Compare(r)
	var ok bool
	switch e.Op {
	case parser.OpEq:
		ok = cmp == 0
	case parser.OpNe:
		ok = cmp != 0
	case parser.OpLt:
		ok = cmp < 0
	case parser.OpLe:
		ok = cmp <= 0
	case parser.OpGt:
		ok = cmp > 0
	case parser.OpGe:
		ok = cmp >= 0
	}
	return table.BoolValue(ok), nil
}

func truthy(v table.Value) bool {
	if v.Null {
		return false
	}
	if v.Type == table.TypeBool {
		return v.Bool
	}
	return true
}

// Binder resolves names against the catalog and inserts implicit casts.
type Binder struct {
	Cat *catalog.Catalog
}

func New(cat *catalog.Catalog) *Binder {
	return &Binder{Cat: cat}
}

func (b *Binder) Bind(node parser.Node) (BoundStatement, error) {
	switch n := node.(type) {
	case *parser.BeginStmt:
		return &BoundBegin{}, nil
	case *parser.CommitStmt:
		return &BoundCommit{}, nil
	case *parser.AbortStmt:
		return &BoundAbort{}, nil
	case *parser.CreateTableStmt:
		schema := table.Schema{}
		for _, c := range n.Columns {
			schema.Columns = append(schema.Columns, table.ColumnDef{Name: c.Name, Type: c.Type, Len: c.Len})
		}
		if _, ok := b.Cat.GetTable(n.Name); ok {
			return nil, fmt.Errorf("binder: table %q already exists", n.Name)
		}
		if strings.HasPrefix(strings.ToLower(n.Name), "nebula_") {
			return nil, fmt.Errorf("binder: reserved catalog prefix nebula_")
		}
		return &BoundCreateTable{Name: n.Name, Schema: schema}, nil
	case *parser.DropTableStmt:
		t, ok := b.Cat.GetTable(n.Name)
		if !ok {
			return nil, fmt.Errorf("binder: table %q not found", n.Name)
		}
		if t.Kind == catalog.RelKindSystem {
			return nil, fmt.Errorf("binder: cannot drop system catalog table %q", n.Name)
		}
		return &BoundDropTable{Table: t}, nil
	case *parser.CreateDatabaseStmt:
		return &BoundCreateDatabase{Name: n.Name}, nil
	case *parser.DropDatabaseStmt:
		return &BoundDropDatabase{Name: n.Name}, nil
	case *parser.UseDatabaseStmt:
		return &BoundUseDatabase{Name: n.Name}, nil
	case *parser.ShowDatabasesStmt:
		return &BoundShowDatabases{}, nil
	case *parser.ShowTablesStmt:
		return &BoundShowTables{IncludeSystem: n.IncludeSystem}, nil
	case *parser.ShowIndexesStmt:
		var t *catalog.TableInfo
		if n.Table != "" {
			var ok bool
			t, ok = b.Cat.GetTable(n.Table)
			if !ok {
				return nil, fmt.Errorf("binder: table %q not found", n.Table)
			}
		}
		return &BoundShowIndexes{Table: t}, nil
	case *parser.CreateIndexStmt:
		t, ok := b.Cat.GetTable(n.Table)
		if !ok {
			return nil, fmt.Errorf("binder: table %q not found", n.Table)
		}
		idx, ok := t.Schema.ColumnIndex(n.Column)
		if !ok {
			return nil, fmt.Errorf("binder: column %q not found in %q", n.Column, n.Table)
		}
		if _, ok := b.Cat.GetIndex(n.Name); ok {
			return nil, fmt.Errorf("binder: index %q already exists", n.Name)
		}
		return &BoundCreateIndex{Name: n.Name, Table: t, Column: n.Column, ColIndex: idx, Unique: n.Unique}, nil
	case *parser.InsertStmt:
		t, ok := b.Cat.GetTable(n.Table)
		if !ok {
			return nil, fmt.Errorf("binder: table %q not found", n.Table)
		}
		if t.Kind == catalog.RelKindSystem {
			return nil, fmt.Errorf("binder: cannot modify system catalog table %q", t.Name)
		}
		ncols := t.Schema.NumColumns()
		vals := make([]table.Value, ncols)
		for i := range vals {
			vals[i] = table.Value{Type: t.Schema.Columns[i].Type, Null: true}
		}
		if len(n.Columns) == 0 {
			if len(n.Values) != ncols {
				return nil, fmt.Errorf("binder: expected %d values, got %d", ncols, len(n.Values))
			}
			for i, ex := range n.Values {
				v, err := b.evalConst(ex, t.Schema.Columns[i].Type)
				if err != nil {
					return nil, fmt.Errorf("binder: column %s: %w", t.Schema.Columns[i].Name, err)
				}
				vals[i] = v
			}
		} else {
			if len(n.Columns) != len(n.Values) {
				return nil, fmt.Errorf("binder: column list has %d names but %d values", len(n.Columns), len(n.Values))
			}
			seen := map[string]bool{}
			for i, name := range n.Columns {
				idx, ok := t.Schema.ColumnIndex(name)
				if !ok {
					return nil, fmt.Errorf("binder: column %q not found", name)
				}
				key := strings.ToLower(name)
				if seen[key] {
					return nil, fmt.Errorf("binder: duplicate column %q in INSERT list", name)
				}
				seen[key] = true
				v, err := b.evalConst(n.Values[i], t.Schema.Columns[idx].Type)
				if err != nil {
					return nil, fmt.Errorf("binder: column %s: %w", name, err)
				}
				vals[idx] = v
			}
		}
		return &BoundInsert{Table: t, Values: vals}, nil
	case *parser.SelectStmt:
		t, ok := b.Cat.GetTable(n.From)
		if !ok {
			return nil, fmt.Errorf("binder: table %q not found", n.From)
		}
		// SELECT from nebula_* (system catalogs) is allowed — read-only metadata.
		var proj []int
		if len(n.Targets) > 0 {
			for _, tg := range n.Targets {
				cr, ok := tg.Expr.(*parser.ColumnRef)
				if !ok {
					return nil, fmt.Errorf("binder: only column projections supported")
				}
				idx, ok := t.Schema.ColumnIndex(cr.Name)
				if !ok {
					return nil, fmt.Errorf("binder: column %q not found", cr.Name)
				}
				proj = append(proj, idx)
			}
		}
		var where BoundExpr
		if n.Where != nil {
			var err error
			where, err = b.bindExpr(n.Where, t)
			if err != nil {
				return nil, err
			}
			if where.Type() != table.TypeBool {
				return nil, fmt.Errorf("binder: WHERE must be boolean")
			}
		}
		return &BoundSelect{Table: t, Projection: proj, Where: where}, nil
	case *parser.UpdateStmt:
		t, ok := b.Cat.GetTable(n.Table)
		if !ok {
			return nil, fmt.Errorf("binder: table %q not found", n.Table)
		}
		if t.Kind == catalog.RelKindSystem {
			return nil, fmt.Errorf("binder: cannot modify system catalog table %q", n.Table)
		}
		if len(n.Sets) != 1 {
			return nil, fmt.Errorf("binder: single assignment only for now")
		}
		as := n.Sets[0]
		idx, ok := t.Schema.ColumnIndex(as.Column)
		if !ok {
			return nil, fmt.Errorf("binder: column %q not found", as.Column)
		}
		val, err := b.evalConst(as.Value, t.Schema.Columns[idx].Type)
		if err != nil {
			return nil, err
		}
		var where BoundExpr
		if n.Where != nil {
			where, err = b.bindExpr(n.Where, t)
			if err != nil {
				return nil, err
			}
		}
		return &BoundUpdate{Table: t, ColIndex: idx, Value: val, Where: where}, nil
	case *parser.DeleteStmt:
		t, ok := b.Cat.GetTable(n.Table)
		if !ok {
			return nil, fmt.Errorf("binder: table %q not found", n.Table)
		}
		if t.Kind == catalog.RelKindSystem {
			return nil, fmt.Errorf("binder: cannot modify system catalog table %q", n.Table)
		}
		var where BoundExpr
		var err error
		if n.Where != nil {
			where, err = b.bindExpr(n.Where, t)
			if err != nil {
				return nil, err
			}
		}
		return &BoundDelete{Table: t, Where: where}, nil
	default:
		return nil, fmt.Errorf("binder: unsupported node %T", node)
	}
}

func (b *Binder) bindExpr(ex parser.Expr, t *catalog.TableInfo) (BoundExpr, error) {
	switch e := ex.(type) {
	case *parser.ColumnRef:
		idx, ok := t.Schema.ColumnIndex(e.Name)
		if !ok {
			return nil, fmt.Errorf("binder: column %q not found", e.Name)
		}
		return &BoundColumn{Index: idx, Typ: t.Schema.Columns[idx].Type}, nil
	case *parser.Literal:
		v, err := literalToValue(e, table.TypeInvalid)
		if err != nil {
			return nil, err
		}
		return &BoundLiteral{Val: v}, nil
	case *parser.BinaryExpr:
		left, err := b.bindExpr(e.Left, t)
		if err != nil {
			return nil, err
		}
		right, err := b.bindExpr(e.Right, t)
		if err != nil {
			return nil, err
		}
		left, right, err = coerceBinary(left, right, e.Op)
		if err != nil {
			return nil, err
		}
		return &BoundBinary{Op: e.Op, Left: left, Right: right, Typ: table.TypeBool}, nil
	case *parser.CastExpr:
		child, err := b.bindExpr(e.Expr, t)
		if err != nil {
			return nil, err
		}
		return &BoundCast{Child: child, Typ: e.Type}, nil
	default:
		return nil, fmt.Errorf("binder: unsupported expr %T", ex)
	}
}

func coerceBinary(left, right BoundExpr, op parser.BinOp) (BoundExpr, BoundExpr, error) {
	if op == parser.OpAnd || op == parser.OpOr {
		return left, right, nil
	}
	lt, rt := left.Type(), right.Type()
	if lt == rt {
		return left, right, nil
	}
	// Implicit cast literal side to column type when possible.
	if lit, ok := right.(*BoundLiteral); ok {
		v, err := castValue(lit.Val, lt)
		if err != nil {
			return nil, nil, err
		}
		return left, &BoundLiteral{Val: v}, nil
	}
	if lit, ok := left.(*BoundLiteral); ok {
		v, err := castValue(lit.Val, rt)
		if err != nil {
			return nil, nil, err
		}
		return &BoundLiteral{Val: v}, right, nil
	}
	return nil, nil, fmt.Errorf("binder: cannot compare %v and %v", lt, rt)
}

func (b *Binder) evalConst(ex parser.Expr, want table.TypeID) (table.Value, error) {
	lit, ok := ex.(*parser.Literal)
	if !ok {
		return table.Value{}, fmt.Errorf("expected constant")
	}
	return literalToValue(lit, want)
}

func literalToValue(lit *parser.Literal, want table.TypeID) (table.Value, error) {
	if lit.Null {
		if want == table.TypeInvalid {
			return table.NullValue(table.TypeInt64), nil
		}
		return table.NullValue(want), nil
	}
	v := table.Value{Type: lit.Type, Int64: lit.Int64, Bool: lit.Bool, Varchar: lit.Str}
	if want == table.TypeInvalid || want == lit.Type {
		return v, nil
	}
	return castValue(v, want)
}

func castValue(v table.Value, want table.TypeID) (table.Value, error) {
	if v.Null {
		return table.NullValue(want), nil
	}
	if v.Type == want {
		return v, nil
	}
	switch want {
	case table.TypeInt64:
		switch v.Type {
		case table.TypeVarchar:
			n, err := strconv.ParseInt(v.Varchar, 10, 64)
			if err != nil {
				return table.Value{}, fmt.Errorf("cannot cast %q to INT", v.Varchar)
			}
			return table.Int64Value(n), nil
		case table.TypeBool:
			if v.Bool {
				return table.Int64Value(1), nil
			}
			return table.Int64Value(0), nil
		}
	case table.TypeBool:
		switch v.Type {
		case table.TypeVarchar:
			switch strings.ToLower(v.Varchar) {
			case "true", "t", "1":
				return table.BoolValue(true), nil
			case "false", "f", "0":
				return table.BoolValue(false), nil
			}
		case table.TypeInt64:
			return table.BoolValue(v.Int64 != 0), nil
		}
	case table.TypeVarchar:
		return table.StringValue(v.String()), nil
	}
	return table.Value{}, fmt.Errorf("cannot cast %v to %v", v.Type, want)
}
