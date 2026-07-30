package engine_test

import (
	"strings"
	"testing"

	"github.com/Khalid6468/nebulastore/internal/engine"
	"github.com/Khalid6468/nebulastore/internal/observe"
)

func TestTraceStorageInsertSelect(t *testing.T) {
	dir := t.TempDir()
	db, err := engine.Open(dir, 32)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, err := db.Exec("SET trace_level = STORAGE"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("SHOW TRACE CLEAR"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE TABLE t (id INT, name VARCHAR(32))"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("SHOW TRACE CLEAR"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO t VALUES (1, 'a')"); err != nil {
		t.Fatal(err)
	}

	res, err := db.Exec("SHOW TRACE")
	if err != nil {
		t.Fatal(err)
	}
	kinds := collectKinds(res)
	for _, want := range []string{
		string(observe.KindBPMFetchHit), // may or may not — require miss or new instead
	} {
		_ = want
	}
	// After INSERT under STORAGE we expect page allocation / pin activity.
	requiredAny := []string{
		string(observe.KindBPMNew),
		string(observe.KindBPMFetchMiss),
		string(observe.KindBPMFetchHit),
		string(observe.KindDiskAlloc),
		string(observe.KindDiskRead),
		string(observe.KindDiskWrite),
	}
	if !hasAny(kinds, requiredAny) {
		t.Fatalf("expected storage events after INSERT, got kinds=%v\ntrace:\n%s", kinds, dumpTrace(res))
	}
	if !hasAny(kinds, []string{string(observe.KindBPMUnpin), string(observe.KindBPMNew)}) {
		t.Fatalf("expected unpin or new after INSERT, got %v", kinds)
	}

	if _, err := db.Exec("SHOW TRACE CLEAR"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("SELECT id, name FROM t"); err != nil {
		t.Fatal(err)
	}
	res, err = db.Exec("SHOW TRACE")
	if err != nil {
		t.Fatal(err)
	}
	kinds = collectKinds(res)
	if !hasAny(kinds, []string{string(observe.KindBPMFetchHit), string(observe.KindBPMFetchMiss)}) {
		t.Fatalf("expected bpm fetch on SELECT, got %v\n%s", kinds, dumpTrace(res))
	}

	stats, err := db.Exec("SHOW STATS")
	if err != nil {
		t.Fatal(err)
	}
	if len(stats.Rows) == 0 {
		t.Fatal("expected counters in SHOW STATS")
	}
}

func TestExplainAndAnalyze(t *testing.T) {
	dir := t.TempDir()
	db, err := engine.Open(dir, 32)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, err := db.Exec("CREATE TABLE t (id INT, name VARCHAR(32))"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO t VALUES (1, 'a')"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE INDEX idx_t_id ON t (id)"); err != nil {
		t.Fatal(err)
	}

	res, err := db.Exec("EXPLAIN SELECT name FROM t WHERE id = 1")
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) == 0 {
		t.Fatal("empty EXPLAIN")
	}
	plan := res.Rows[0][0].String()
	if !strings.Contains(plan, "IndexScan") && !strings.Contains(plan, "SeqScan") {
		t.Fatalf("unexpected plan %q", plan)
	}

	res, err = db.Exec("EXPLAIN ANALYZE SELECT name FROM t WHERE id = 1")
	if err != nil {
		t.Fatal(err)
	}
	joined := dumpTrace(res)
	if !strings.Contains(joined, "Execution Time:") {
		t.Fatalf("missing timing in ANALYZE:\n%s", joined)
	}
	if !strings.Contains(joined, "Rows:") {
		t.Fatalf("missing rows in ANALYZE:\n%s", joined)
	}
}

func TestTraceLevelOffNoRing(t *testing.T) {
	dir := t.TempDir()
	db, err := engine.Open(dir, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("SET trace_level = OFF"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("SHOW TRACE CLEAR"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE TABLE t (id INT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO t VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	res, err := db.Exec("SHOW TRACE")
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 0 {
		t.Fatalf("expected empty trace at OFF, got %d events", len(res.Rows))
	}
	// Counters still accumulate.
	stats, err := db.Exec("SHOW STATS")
	if err != nil {
		t.Fatal(err)
	}
	if len(stats.Rows) == 0 {
		t.Fatal("counters should still be present at OFF")
	}
}

func collectKinds(res *engine.Result) []string {
	var kinds []string
	for _, row := range res.Rows {
		line := row[0].String()
		// Format: "15:04:05.000 stmt=N txn=N kind ..."
		parts := strings.Fields(line)
		if len(parts) >= 4 {
			kinds = append(kinds, parts[3])
		}
	}
	return kinds
}

func hasAny(have []string, want []string) bool {
	set := map[string]bool{}
	for _, h := range have {
		set[h] = true
	}
	for _, w := range want {
		if set[w] {
			return true
		}
	}
	return false
}

func dumpTrace(res *engine.Result) string {
	var b strings.Builder
	for _, row := range res.Rows {
		b.WriteString(row[0].String())
		b.WriteByte('\n')
	}
	return b.String()
}
