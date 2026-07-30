package parser

import "testing"

func TestParseCreateInsertSelectTree(t *testing.T) {
	node, err := Parse(`CREATE TABLE users (id INT, name VARCHAR(32));`)
	if err != nil {
		t.Fatal(err)
	}
	ct, ok := node.(*CreateTableStmt)
	if !ok || ct.Name != "users" || len(ct.Columns) != 2 {
		t.Fatalf("%T %+v", node, node)
	}
	node, err = Parse(`INSERT INTO users VALUES (1, 'alice');`)
	if err != nil {
		t.Fatal(err)
	}
	ins := node.(*InsertStmt)
	if len(ins.Values) != 2 || len(ins.Columns) != 0 {
		t.Fatalf("%+v", ins)
	}
	node, err = Parse(`INSERT INTO users (id, name) VALUES (1, 'alice');`)
	if err != nil {
		t.Fatal(err)
	}
	ins = node.(*InsertStmt)
	if len(ins.Columns) != 2 || ins.Columns[0] != "id" || ins.Columns[1] != "name" || len(ins.Values) != 2 {
		t.Fatalf("%+v", ins)
	}
	node, err = Parse(`SELECT * FROM users WHERE id = 1;`)
	if err != nil {
		t.Fatal(err)
	}
	sel := node.(*SelectStmt)
	bin, ok := sel.Where.(*BinaryExpr)
	if !ok || bin.Op != OpEq {
		t.Fatalf("%+v", sel.Where)
	}
}

func TestParseObservability(t *testing.T) {
	node, err := Parse(`SET trace_level = STORAGE`)
	if err != nil {
		t.Fatal(err)
	}
	set := node.(*SetStmt)
	if set.Name != "trace_level" || set.Value != "STORAGE" {
		t.Fatalf("%+v", set)
	}
	node, err = Parse(`SHOW TRACE CLEAR`)
	if err != nil {
		t.Fatal(err)
	}
	if !node.(*ShowTraceStmt).Clear {
		t.Fatal("expected CLEAR")
	}
	node, err = Parse(`SHOW STATS`)
	if err != nil {
		t.Fatal(err)
	}
	_ = node.(*ShowStatsStmt)
	node, err = Parse(`EXPLAIN ANALYZE SELECT id FROM t`)
	if err != nil {
		t.Fatal(err)
	}
	ex := node.(*ExplainStmt)
	if !ex.Analyze {
		t.Fatal("expected ANALYZE")
	}
	if _, ok := ex.Stmt.(*SelectStmt); !ok {
		t.Fatalf("%T", ex.Stmt)
	}
	node, err = Parse(`SHOW BUFFER POOL`)
	if err != nil {
		t.Fatal(err)
	}
	_ = node.(*ShowBufferPoolStmt)
	node, err = Parse(`SHOW PAGE TABLE`)
	if err != nil {
		t.Fatal(err)
	}
	_ = node.(*ShowPageTableStmt)
	node, err = Parse(`SHOW PAGE 4 SLOT 0`)
	if err != nil {
		t.Fatal(err)
	}
	pg := node.(*ShowPageStmt)
	if pg.PageID != 4 || pg.Slot == nil || *pg.Slot != 0 {
		t.Fatalf("%+v", pg)
	}
	node, err = Parse(`SHOW TRANSACTIONS`)
	if err != nil {
		t.Fatal(err)
	}
	_ = node.(*ShowTransactionsStmt)
	node, err = Parse(`SHOW LOCKS`)
	if err != nil {
		t.Fatal(err)
	}
	_ = node.(*ShowLocksStmt)
	node, err = Parse(`SHOW BTREE idx_t_id`)
	if err != nil {
		t.Fatal(err)
	}
	bt := node.(*ShowBTreeStmt)
	if bt.Name != "idx_t_id" || bt.PageID != nil {
		t.Fatalf("%+v", bt)
	}
	node, err = Parse(`SHOW BTREE idx_t_id PAGE 7`)
	if err != nil {
		t.Fatal(err)
	}
	bt = node.(*ShowBTreeStmt)
	if bt.PageID == nil || *bt.PageID != 7 {
		t.Fatalf("%+v", bt)
	}
	node, err = Parse(`SHOW WAL STATUS`)
	if err != nil {
		t.Fatal(err)
	}
	if !node.(*ShowWALStmt).StatusOnly {
		t.Fatal("expected STATUS")
	}
	node, err = Parse(`SHOW WAL LIMIT 10`)
	if err != nil {
		t.Fatal(err)
	}
	if node.(*ShowWALStmt).Limit != 10 {
		t.Fatalf("%+v", node)
	}
	node, err = Parse(`SHOW CHECKPOINT`)
	if err != nil {
		t.Fatal(err)
	}
	_ = node.(*ShowCheckpointStmt)
}


