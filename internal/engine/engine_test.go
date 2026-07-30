package engine_test

import (
	"path/filepath"
	"testing"

	"github.com/Khalid6468/nebulastore/internal/engine"
)

func TestSQLSmoke(t *testing.T) {
	dir := t.TempDir()
	db, err := engine.Open(dir, 64)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	mustExec(t, db, `CREATE TABLE users (id INT, name VARCHAR(64));`)
	mustExec(t, db, `INSERT INTO users VALUES (1, 'alice');`)
	mustExec(t, db, `INSERT INTO users VALUES (2, 'bob');`)
	mustExec(t, db, `CREATE INDEX users_id ON users (id);`)
	res, err := db.Exec(`SELECT * FROM users WHERE id = 2;`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || res.Rows[0][1].Varchar != "bob" {
		t.Fatalf("unexpected rows: %+v", res.Rows)
	}
	mustExec(t, db, `UPDATE users SET name = 'bobby' WHERE id = 2;`)
	res, err = db.Exec(`SELECT name FROM users WHERE id = 2;`)
	if err != nil {
		t.Fatal(err)
	}
	if res.Rows[0][0].Varchar != "bobby" {
		t.Fatalf("got %v", res.Rows[0][0])
	}
	mustExec(t, db, `DELETE FROM users WHERE id = 1;`)
	res, err = db.Exec(`SELECT * FROM users;`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("rows=%d", len(res.Rows))
	}
}

func TestTxnBeginCommit(t *testing.T) {
	dir := t.TempDir()
	db, err := engine.Open(dir, 32)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mustExec(t, db, `CREATE TABLE t (id INT);`)
	mustExec(t, db, `BEGIN;`)
	mustExec(t, db, `INSERT INTO t VALUES (7);`)
	mustExec(t, db, `COMMIT;`)
	res, err := db.Exec(`SELECT * FROM t;`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || res.Rows[0][0].Int64 != 7 {
		t.Fatalf("%+v", res.Rows)
	}
}

func TestReopenPersistsCatalogAndData(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	db, err := engine.Open(dir, 32)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE t (id INT, v VARCHAR(8));`)
	mustExec(t, db, `INSERT INTO t VALUES (1, 'x');`)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := engine.Open(dir, 32)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	res, err := db2.Exec(`SELECT * FROM t;`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("rows=%d", len(res.Rows))
	}
}

func TestAbortUndoesInsert(t *testing.T) {
	dir := t.TempDir()
	db, err := engine.Open(dir, 32)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mustExec(t, db, `CREATE TABLE t (id INT);`)
	mustExec(t, db, `BEGIN;`)
	mustExec(t, db, `INSERT INTO t VALUES (9);`)
	mustExec(t, db, `ABORT;`)
	res, err := db.Exec(`SELECT * FROM t;`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 0 {
		t.Fatalf("expected abort to undo insert, got %+v", res.Rows)
	}
}

func mustExec(t *testing.T, db *engine.DB, sql string) {
	t.Helper()
	if _, err := db.Exec(sql); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}
