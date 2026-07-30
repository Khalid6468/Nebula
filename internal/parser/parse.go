package parser

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"

	"github.com/Khalid6468/nebulastore/internal/table"
)

type parser struct {
	toks []string
	i    int
}

func newParser(sql string) *parser {
	sql = strings.TrimSpace(sql)
	sql = strings.TrimSuffix(sql, ";")
	return &parser{toks: tokenize(sql)}
}

func (p *parser) peek() string {
	if p.i >= len(p.toks) {
		return ""
	}
	return p.toks[p.i]
}

func (p *parser) next() string {
	if p.i >= len(p.toks) {
		return ""
	}
	t := p.toks[p.i]
	p.i++
	return t
}

func (p *parser) expect(want string) error {
	got := p.next()
	if !strings.EqualFold(got, want) {
		return fmt.Errorf("parser: expected %q, got %q", want, got)
	}
	return nil
}

func (p *parser) parseStmt() (Node, error) {
	if len(p.toks) == 0 {
		return nil, fmt.Errorf("parser: empty statement")
	}
	switch strings.ToUpper(p.peek()) {
	case "BEGIN":
		p.next()
		return &BeginStmt{}, nil
	case "COMMIT":
		p.next()
		return &CommitStmt{}, nil
	case "ABORT", "ROLLBACK":
		p.next()
		return &AbortStmt{}, nil
	case "CREATE":
		return p.parseCreate()
	case "DROP":
		return p.parseDrop()
	case "USE":
		p.next()
		name := p.next()
		if name == "" {
			return nil, fmt.Errorf("parser: USE needs database name")
		}
		return &UseDatabaseStmt{Name: name}, nil
	case "SHOW":
		return p.parseShow()
	case "SET":
		return p.parseSet()
	case "EXPLAIN":
		return p.parseExplain()
	case "INSERT":
		return p.parseInsert()
	case "SELECT":
		return p.parseSelect()
	case "UPDATE":
		return p.parseUpdate()
	case "DELETE":
		return p.parseDelete()
	default:
		return nil, fmt.Errorf("parser: unknown statement %q", p.peek())
	}
}

func (p *parser) parseCreate() (Node, error) {
	_ = p.next() // CREATE
	unique := false
	if strings.EqualFold(p.peek(), "UNIQUE") {
		unique = true
		p.next()
	}
	switch strings.ToUpper(p.peek()) {
	case "DATABASE":
		p.next()
		name := p.next()
		if name == "" {
			return nil, fmt.Errorf("parser: missing database name")
		}
		return &CreateDatabaseStmt{Name: name}, nil
	case "TABLE":
		p.next()
		name := p.next()
		if name == "" {
			return nil, fmt.Errorf("parser: missing table name")
		}
		if err := p.expect("("); err != nil {
			return nil, err
		}
		var cols []ColumnDef
		for {
			if p.peek() == ")" {
				p.next()
				break
			}
			colName := p.next()
			typeTok := strings.ToUpper(p.next())
			lenHint := 0
			if strings.HasPrefix(typeTok, "VARCHAR") {
				if i := strings.Index(typeTok, "("); i >= 0 {
					r := strings.Index(typeTok, ")")
					lenHint, _ = strconv.Atoi(typeTok[i+1 : r])
					typeTok = "VARCHAR"
				} else if p.peek() == "(" {
					p.next()
					lenHint, _ = strconv.Atoi(p.next())
					_ = p.expect(")")
				}
			}
			ty, l, err := ParseType(typeTok, lenHint)
			if err != nil {
				return nil, err
			}
			cols = append(cols, ColumnDef{Name: colName, Type: ty, Len: l})
			if p.peek() == "," {
				p.next()
				continue
			}
			if p.peek() == ")" {
				p.next()
				break
			}
			return nil, fmt.Errorf("parser: bad column list near %q", p.peek())
		}
		return &CreateTableStmt{Name: name, Columns: cols}, nil
	case "INDEX":
		p.next()
		idxName := p.next()
		if err := p.expect("ON"); err != nil {
			return nil, err
		}
		tableName := p.next()
		var col string
		if p.peek() == "(" {
			p.next()
			col = p.next()
			if err := p.expect(")"); err != nil {
				return nil, err
			}
		} else {
			col = strings.Trim(p.next(), "()")
		}
		return &CreateIndexStmt{Name: idxName, Table: tableName, Column: col, Unique: unique}, nil
	default:
		return nil, fmt.Errorf("parser: unsupported CREATE")
	}
}

func (p *parser) parseDrop() (Node, error) {
	_ = p.next()
	switch strings.ToUpper(p.peek()) {
	case "DATABASE":
		p.next()
		return &DropDatabaseStmt{Name: p.next()}, nil
	case "TABLE":
		p.next()
		return &DropTableStmt{Name: p.next()}, nil
	default:
		return nil, fmt.Errorf("parser: unsupported DROP")
	}
}

func (p *parser) parseShow() (Node, error) {
	_ = p.next() // SHOW
	switch strings.ToUpper(p.peek()) {
	case "DATABASES":
		p.next()
		return &ShowDatabasesStmt{}, nil
	case "TABLES":
		p.next()
		inc := false
		if strings.EqualFold(p.peek(), "ALL") {
			p.next()
			inc = true
		}
		return &ShowTablesStmt{IncludeSystem: inc}, nil
	case "INDEXES", "INDEX":
		p.next()
		table := ""
		if strings.EqualFold(p.peek(), "FROM") || strings.EqualFold(p.peek(), "ON") {
			p.next()
			table = p.next()
		}
		return &ShowIndexesStmt{Table: table}, nil
	case "TRACE":
		p.next()
		clear := false
		if strings.EqualFold(p.peek(), "CLEAR") {
			p.next()
			clear = true
		}
		return &ShowTraceStmt{Clear: clear}, nil
	case "STATS":
		p.next()
		return &ShowStatsStmt{}, nil
	case "BUFFER":
		p.next()
		if err := p.expect("POOL"); err != nil {
			return nil, fmt.Errorf("parser: SHOW BUFFER POOL")
		}
		return &ShowBufferPoolStmt{}, nil
	case "PAGE":
		p.next()
		if strings.EqualFold(p.peek(), "TABLE") {
			p.next()
			return &ShowPageTableStmt{}, nil
		}
		idTok := p.next()
		if idTok == "" {
			return nil, fmt.Errorf("parser: SHOW PAGE needs page id or TABLE")
		}
		id, err := strconv.ParseUint(idTok, 10, 32)
		if err != nil {
			return nil, fmt.Errorf("parser: bad page id %q", idTok)
		}
		stmt := &ShowPageStmt{PageID: uint32(id)}
		if strings.EqualFold(p.peek(), "SLOT") {
			p.next()
			slotTok := p.next()
			slot, err := strconv.ParseUint(slotTok, 10, 16)
			if err != nil {
				return nil, fmt.Errorf("parser: bad slot id %q", slotTok)
			}
			s := uint16(slot)
			stmt.Slot = &s
		}
		return stmt, nil
	case "TRANSACTIONS", "TXNS", "TRANSACTION":
		p.next()
		return &ShowTransactionsStmt{}, nil
	case "LOCKS", "LOCK":
		p.next()
		return &ShowLocksStmt{}, nil
	case "BTREE":
		p.next()
		name := p.next()
		if name == "" {
			return nil, fmt.Errorf("parser: SHOW BTREE needs index name")
		}
		stmt := &ShowBTreeStmt{Name: name}
		if strings.EqualFold(p.peek(), "PAGE") {
			p.next()
			idTok := p.next()
			id, err := strconv.ParseUint(idTok, 10, 32)
			if err != nil {
				return nil, fmt.Errorf("parser: bad btree page id %q", idTok)
			}
			u := uint32(id)
			stmt.PageID = &u
		}
		return stmt, nil
	case "WAL":
		p.next()
		stmt := &ShowWALStmt{}
		if strings.EqualFold(p.peek(), "STATUS") {
			p.next()
			stmt.StatusOnly = true
			return stmt, nil
		}
		if strings.EqualFold(p.peek(), "LIMIT") {
			p.next()
			nTok := p.next()
			n, err := strconv.Atoi(nTok)
			if err != nil || n < 0 {
				return nil, fmt.Errorf("parser: bad WAL LIMIT %q", nTok)
			}
			stmt.Limit = n
		}
		return stmt, nil
	case "CHECKPOINT":
		p.next()
		return &ShowCheckpointStmt{}, nil
	default:
		return nil, fmt.Errorf("parser: unsupported SHOW %q", p.peek())
	}
}

func (p *parser) parseSet() (Node, error) {
	_ = p.next() // SET
	name := p.next()
	if name == "" {
		return nil, fmt.Errorf("parser: SET needs variable name")
	}
	if p.peek() == "=" {
		p.next()
	}
	value := p.next()
	if value == "" {
		return nil, fmt.Errorf("parser: SET needs value")
	}
	return &SetStmt{Name: name, Value: value}, nil
}

func (p *parser) parseExplain() (Node, error) {
	_ = p.next() // EXPLAIN
	analyze := false
	if strings.EqualFold(p.peek(), "ANALYZE") {
		p.next()
		analyze = true
	}
	inner, err := p.parseStmt()
	if err != nil {
		return nil, err
	}
	switch inner.(type) {
	case *ExplainStmt, *SetStmt, *ShowTraceStmt, *ShowStatsStmt:
		return nil, fmt.Errorf("parser: cannot EXPLAIN this statement")
	}
	return &ExplainStmt{Analyze: analyze, Stmt: inner}, nil
}

func (p *parser) parseInsert() (Node, error) {
	_ = p.next()
	if err := p.expect("INTO"); err != nil {
		return nil, err
	}
	tableName := p.next()
	if tableName == "" {
		return nil, fmt.Errorf("parser: INSERT needs table name")
	}
	var columns []string
	// Optional column list: INSERT INTO t (a, b) VALUES (...)
	if p.peek() == "(" {
		p.next()
		for {
			col := p.next()
			if col == "" {
				return nil, fmt.Errorf("parser: expected column name in INSERT column list")
			}
			columns = append(columns, col)
			if p.peek() == "," {
				p.next()
				continue
			}
			break
		}
		if err := p.expect(")"); err != nil {
			return nil, err
		}
	}
	if err := p.expect("VALUES"); err != nil {
		return nil, err
	}
	if err := p.expect("("); err != nil {
		return nil, err
	}
	var vals []Expr
	for {
		ex, err := p.parseLiteral()
		if err != nil {
			return nil, err
		}
		vals = append(vals, ex)
		if p.peek() == "," {
			p.next()
			continue
		}
		break
	}
	if err := p.expect(")"); err != nil {
		return nil, err
	}
	return &InsertStmt{Table: tableName, Columns: columns, Values: vals}, nil
}

func (p *parser) parseSelect() (Node, error) {
	_ = p.next()
	var targets []SelectTarget
	if p.peek() == "*" {
		p.next()
	} else {
		for {
			name := p.next()
			targets = append(targets, SelectTarget{Expr: &ColumnRef{Name: name}})
			if p.peek() == "," {
				p.next()
				continue
			}
			break
		}
	}
	if err := p.expect("FROM"); err != nil {
		return nil, err
	}
	from := p.next()
	var where Expr
	if strings.EqualFold(p.peek(), "WHERE") {
		p.next()
		var err error
		where, err = p.parseExpr()
		if err != nil {
			return nil, err
		}
	}
	return &SelectStmt{Targets: targets, From: from, Where: where}, nil
}

func (p *parser) parseUpdate() (Node, error) {
	_ = p.next()
	tableName := p.next()
	if err := p.expect("SET"); err != nil {
		return nil, err
	}
	col := p.next()
	if p.peek() == "=" {
		p.next()
	}
	val, err := p.parseLiteral()
	if err != nil {
		return nil, err
	}
	stmt := &UpdateStmt{Table: tableName, Sets: []Assignment{{Column: col, Value: val}}}
	if strings.EqualFold(p.peek(), "WHERE") {
		p.next()
		stmt.Where, err = p.parseExpr()
		if err != nil {
			return nil, err
		}
	}
	return stmt, nil
}

func (p *parser) parseDelete() (Node, error) {
	_ = p.next()
	if err := p.expect("FROM"); err != nil {
		return nil, err
	}
	stmt := &DeleteStmt{Table: p.next()}
	if strings.EqualFold(p.peek(), "WHERE") {
		p.next()
		var err error
		stmt.Where, err = p.parseExpr()
		if err != nil {
			return nil, err
		}
	}
	return stmt, nil
}

func (p *parser) parseExpr() (Expr, error) {
	left, err := p.parseCompare()
	if err != nil {
		return nil, err
	}
	for strings.EqualFold(p.peek(), "AND") || strings.EqualFold(p.peek(), "OR") {
		opTok := strings.ToUpper(p.next())
		right, err := p.parseCompare()
		if err != nil {
			return nil, err
		}
		op := OpAnd
		if opTok == "OR" {
			op = OpOr
		}
		left = &BinaryExpr{Op: op, Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseCompare() (Expr, error) {
	left, err := p.parseOperand()
	if err != nil {
		return nil, err
	}
	opTok := p.peek()
	var op BinOp
	switch opTok {
	case "=":
		op = OpEq
	case "<>":
		op = OpNe
	case "<":
		op = OpLt
	case "<=":
		op = OpLe
	case ">":
		op = OpGt
	case ">=":
		op = OpGe
	default:
		return left, nil
	}
	p.next()
	right, err := p.parseOperand()
	if err != nil {
		return nil, err
	}
	return &BinaryExpr{Op: op, Left: left, Right: right}, nil
}

func (p *parser) parseOperand() (Expr, error) {
	tok := p.peek()
	if tok == "" {
		return nil, fmt.Errorf("parser: unexpected end of expression")
	}
	// literal?
	if isLiteralToken(tok) {
		return p.parseLiteral()
	}
	// column
	p.next()
	return &ColumnRef{Name: tok}, nil
}

func (p *parser) parseLiteral() (Expr, error) {
	tok := p.next()
	if tok == "" {
		return nil, fmt.Errorf("parser: expected literal")
	}
	up := strings.ToUpper(tok)
	if up == "NULL" {
		return &Literal{Null: true, Raw: tok}, nil
	}
	if up == "TRUE" || up == "FALSE" {
		return &Literal{Type: table.TypeBool, Bool: up == "TRUE", Raw: tok}, nil
	}
	if (tok[0] == '\'' && tok[len(tok)-1] == '\'') || (tok[0] == '"' && tok[len(tok)-1] == '"') {
		return &Literal{Type: table.TypeVarchar, Str: tok[1 : len(tok)-1], Raw: tok}, nil
	}
	if n, err := strconv.ParseInt(tok, 10, 64); err == nil {
		return &Literal{Type: table.TypeInt64, Int64: n, Raw: tok}, nil
	}
	// bare word treated as string raw for binder casting
	return &Literal{Type: table.TypeVarchar, Str: tok, Raw: tok}, nil
}

func isLiteralToken(tok string) bool {
	up := strings.ToUpper(tok)
	if up == "NULL" || up == "TRUE" || up == "FALSE" {
		return true
	}
	if len(tok) >= 2 && ((tok[0] == '\'' && tok[len(tok)-1] == '\'') || (tok[0] == '"' && tok[len(tok)-1] == '"')) {
		return true
	}
	if _, err := strconv.ParseInt(tok, 10, 64); err == nil {
		return true
	}
	return false
}

func tokenize(s string) []string {
	var toks []string
	var b strings.Builder
	inQuote := rune(0)
	flush := func() {
		if b.Len() > 0 {
			toks = append(toks, b.String())
			b.Reset()
		}
	}
	for _, r := range s {
		if inQuote != 0 {
			b.WriteRune(r)
			if r == inQuote {
				flush()
				inQuote = 0
			}
			continue
		}
		if r == '\'' || r == '"' {
			flush()
			inQuote = r
			b.WriteRune(r)
			continue
		}
		if unicode.IsSpace(r) {
			flush()
			continue
		}
		if strings.ContainsRune("(),=<>*", r) {
			flush()
			toks = append(toks, string(r))
			continue
		}
		b.WriteRune(r)
	}
	flush()
	var out []string
	for i := 0; i < len(toks); i++ {
		if i+1 < len(toks) {
			two := toks[i] + toks[i+1]
			if two == ">=" || two == "<=" || two == "<>" {
				out = append(out, two)
				i++
				continue
			}
		}
		out = append(out, toks[i])
	}
	return out
}
