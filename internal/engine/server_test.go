package engine_test

import (
	"testing"

	"github.com/Khalid6468/nebulastore/internal/engine"
)

func TestMultiDatabaseAndCatalogSQL(t *testing.T) {
	root := t.TempDir()
	srv, err := engine.OpenServer(root, 64)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	mustSrv(t, srv, `CREATE DATABASE appdb;`)
	res, err := srv.Exec(`SHOW DATABASES;`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) < 2 {
		t.Fatalf("expected >=2 databases, got %+v", res.Rows)
	}

	mustSrv(t, srv, `USE appdb;`)
	if srv.CurrentName != "appdb" {
		t.Fatalf("current=%s", srv.CurrentName)
	}
	mustSrv(t, srv, `CREATE TABLE users (id INT, name VARCHAR(32));`)
	mustSrv(t, srv, `INSERT INTO users VALUES (1, 'a');`)
	mustSrv(t, srv, `CREATE INDEX users_id ON users (id);`)

	res, err = srv.Exec(`SHOW TABLES;`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || res.Rows[0][0].Varchar != "users" {
		t.Fatalf("SHOW TABLES: %+v", res.Rows)
	}

	res, err = srv.Exec(`SHOW TABLES ALL;`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) < 4 { // users + 3 system
		t.Fatalf("SHOW TABLES ALL rows=%d", len(res.Rows))
	}

	res, err = srv.Exec(`SELECT name, kind FROM nebula_class WHERE name = 'users';`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || res.Rows[0][0].Varchar != "users" {
		t.Fatalf("catalog select: %+v", res.Rows)
	}

	res, err = srv.Exec(`SHOW INDEXES FROM users;`)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("indexes: %+v", res.Rows)
	}

	// Cannot mutate system catalogs.
	if _, err := srv.Exec(`INSERT INTO nebula_class VALUES (999, 'x', 1, 0);`); err == nil {
		t.Fatal("expected error mutating system catalog")
	}

	mustSrv(t, srv, `USE defaultdb;`)
	mustSrv(t, srv, `DROP DATABASE appdb;`)
}

func mustSrv(t *testing.T, srv *engine.Server, sql string) {
	t.Helper()
	if _, err := srv.Exec(sql); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}
