package engine_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/Khalid6468/nebulastore/internal/engine"
)

func TestIntrospectBufferAndPage(t *testing.T) {
	dir := t.TempDir()
	db, err := engine.Open(dir, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, err := db.Exec("CREATE TABLE t (id INT, name VARCHAR(16))"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO t VALUES (1, 'alice')"); err != nil {
		t.Fatal(err)
	}

	bp, err := db.Exec("SHOW BUFFER POOL")
	if err != nil {
		t.Fatal(err)
	}
	if len(bp.Rows) != 16 {
		t.Fatalf("expected 16 frames, got %d", len(bp.Rows))
	}
	if !strings.Contains(bp.Message, "pool_size=16") {
		t.Fatalf("message=%q", bp.Message)
	}

	pt, err := db.Exec("SHOW PAGE TABLE")
	if err != nil {
		t.Fatal(err)
	}
	if len(pt.Rows) == 0 {
		t.Fatal("expected buffered pages after insert")
	}

	// Find a non-header user/catalog page from page table and dump it.
	var pageID int64
	for _, row := range pt.Rows {
		pageID = row[0].Int64
		if pageID >= 1 {
			break
		}
	}
	pg, err := db.Exec(fmt.Sprintf("SHOW PAGE %d", pageID))
	if err != nil {
		t.Fatal(err)
	}
	joined := joinCol(pg, 0)
	if !strings.Contains(joined, "header") {
		t.Fatalf("missing header section:\n%s", dumpRows(pg))
	}
	if !strings.Contains(joined, "slot") && !strings.Contains(dumpRows(pg), "needs_init") {
		// empty page possible for some ids; at least header must exist
		t.Fatalf("unexpected page dump:\n%s", dumpRows(pg))
	}

	// Dump first live slot if present.
	for _, row := range pg.Rows {
		if row[0].String() == "slot" {
			rid := row[1].String() // "(page,slot)" or key
			if strings.HasPrefix(rid, "(") {
				// SHOW PAGE n SLOT m
				inside := strings.Trim(rid, "()")
				parts := strings.Split(inside, ",")
				if len(parts) == 2 {
					slotSQL := "SHOW PAGE " + parts[0] + " SLOT " + parts[1]
					one, err := db.Exec(slotSQL)
					if err != nil {
						t.Fatal(err)
					}
					if len(one.Rows) == 0 {
						t.Fatal("empty slot dump")
					}
				}
			}
			break
		}
	}

	tx, err := db.Exec("BEGIN")
	if err != nil {
		t.Fatal(err)
	}
	_ = tx
	txns, err := db.Exec("SHOW TRANSACTIONS")
	if err != nil {
		t.Fatal(err)
	}
	if len(txns.Rows) == 0 {
		t.Fatal("expected active txn")
	}
	locks, err := db.Exec("SHOW LOCKS")
	if err != nil {
		t.Fatal(err)
	}
	_ = locks
	if _, err := db.Exec("ABORT"); err != nil {
		t.Fatal(err)
	}
}

func TestShowBTree(t *testing.T) {
	dir := t.TempDir()
	db, err := engine.Open(dir, 32)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	must := func(sql string) {
		t.Helper()
		if _, err := db.Exec(sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	must("CREATE TABLE t (id INT, name VARCHAR(16))")
	must("INSERT INTO t VALUES (1, 'a')")
	must("INSERT INTO t VALUES (2, 'b')")
	must("INSERT INTO t VALUES (3, 'c')")
	must("CREATE INDEX idx_t_id ON t (id)")

	res, err := db.Exec("SHOW BTREE idx_t_id")
	if err != nil {
		t.Fatal(err)
	}
	dump := dumpRows(res)
	if !strings.Contains(dump, "meta") || !strings.Contains(dump, "LEAF") {
		t.Fatalf("expected btree dump with LEAF:\n%s", dump)
	}
	if !strings.Contains(dump, "key=1") || !strings.Contains(dump, "rid=") {
		t.Fatalf("expected key→rid entries:\n%s", dump)
	}
	if !strings.Contains(res.Message, "height=") {
		t.Fatalf("message=%q", res.Message)
	}

	// Extract root page from dump and inspect single node.
	var root string
	for _, row := range res.Rows {
		if row[0].String() == "meta" && row[1].String() == "root_page" {
			root = row[2].String()
			break
		}
	}
	if root == "" {
		t.Fatal("missing root_page")
	}
	one, err := db.Exec("SHOW BTREE idx_t_id PAGE " + root)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(dumpRows(one), "node") {
		t.Fatalf("expected single node dump:\n%s", dumpRows(one))
	}
}

func TestShowWALAndCheckpoint(t *testing.T) {
	dir := t.TempDir()
	db, err := engine.Open(dir, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, err := db.Exec("CREATE TABLE t (id INT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO t VALUES (1)"); err != nil {
		t.Fatal(err)
	}

	st, err := db.Exec("SHOW WAL STATUS")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(dumpRows(st), "next_lsn") {
		t.Fatalf("%s", dumpRows(st))
	}

	wal, err := db.Exec("SHOW WAL LIMIT 5")
	if err != nil {
		t.Fatal(err)
	}
	dump := dumpRows(wal)
	if !strings.Contains(dump, "record") {
		t.Fatalf("expected WAL records:\n%s", dump)
	}

	ck, err := db.Exec("SHOW CHECKPOINT")
	if err != nil {
		t.Fatal(err)
	}
	ckDump := dumpRows(ck)
	// Open runs recovery which may write abort/checkpoint; at least wal section present.
	if !strings.Contains(ckDump, "wal") {
		t.Fatalf("%s", ckDump)
	}
}

func joinCol(res *engine.Result, col int) string {
	var b strings.Builder
	for _, row := range res.Rows {
		b.WriteString(row[col].String())
		b.WriteByte('\n')
	}
	return b.String()
}

func dumpRows(res *engine.Result) string {
	var b strings.Builder
	for _, row := range res.Rows {
		for i, v := range row {
			if i > 0 {
				b.WriteString(" | ")
			}
			b.WriteString(v.String())
		}
		b.WriteByte('\n')
	}
	return b.String()
}
