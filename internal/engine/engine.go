package engine

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/Khalid6468/nebulastore/internal/binder"
	"github.com/Khalid6468/nebulastore/internal/buffer"
	"github.com/Khalid6468/nebulastore/internal/catalog"
	"github.com/Khalid6468/nebulastore/internal/common"
	"github.com/Khalid6468/nebulastore/internal/disk"
	"github.com/Khalid6468/nebulastore/internal/index"
	"github.com/Khalid6468/nebulastore/internal/observe"
	"github.com/Khalid6468/nebulastore/internal/parser"
	"github.com/Khalid6468/nebulastore/internal/planner"
	"github.com/Khalid6468/nebulastore/internal/recovery"
	"github.com/Khalid6468/nebulastore/internal/table"
	"github.com/Khalid6468/nebulastore/internal/txn"
)

// Result is the outcome of executing a statement.
type Result struct {
	Message string
	Columns []string
	Rows    [][]table.Value
}

// DB is the top-level NebulaStore database instance.
type DB struct {
	Dir    string
	Disk   *disk.DiskManager
	BPM    *buffer.BufferPoolManager
	Log    *recovery.LogManager
	Cat    *catalog.Catalog
	Txns   *txn.TransactionManager
	Locks  *txn.LockManager
	Binder *binder.Binder
	Obs    *observe.Session
	active *txn.Transaction
}

func Open(dir string, poolSize int) (*DB, error) {
	return OpenWithObserve(dir, poolSize, observe.NewSession())
}

func OpenWithObserve(dir string, poolSize int, obs *observe.Session) (*DB, error) {
	if obs == nil {
		obs = observe.NewSession()
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	dm, err := disk.OpenWithObserve(filepath.Join(dir, "nebulastore.db"), obs)
	if err != nil {
		return nil, err
	}
	lm, err := recovery.OpenLogWithObserve(filepath.Join(dir, "nebulastore.wal"), obs)
	if err != nil {
		_ = dm.Close()
		return nil, err
	}
	bpm := buffer.NewBufferPoolManagerWithObserve(poolSize, dm, obs)
	recovery.InstallFlushGuard(bpm, lm)
	if err := recovery.Recover(lm, bpm); err != nil {
		_ = lm.Close()
		_ = dm.Close()
		return nil, fmt.Errorf("recovery: %w", err)
	}
	locks := txn.NewLockManagerWithObserve(obs)
	cat, err := catalog.Open(bpm, locks)
	if err != nil {
		_ = lm.Close()
		_ = dm.Close()
		return nil, err
	}
	tm := txn.NewTransactionManagerWithObserve(lm, locks, bpm, obs)
	return &DB{
		Dir:    dir,
		Disk:   dm,
		BPM:    bpm,
		Log:    lm,
		Cat:    cat,
		Txns:   tm,
		Locks:  locks,
		Binder: binder.New(cat),
		Obs:    obs,
	}, nil
}

func (db *DB) Close() error {
	_ = db.Checkpoint()
	_ = db.BPM.FlushAll()
	_ = db.Log.Close()
	return db.Disk.Close()
}

// Checkpoint writes a DPT checkpoint record.
func (db *DB) Checkpoint() error {
	dpt := map[common.PageID]common.LSN{}
	// Approximate DPT from currently buffered dirty pages via flush-all prep:
	// For production we'd track DPT in the buffer pool; here we flush then record empty DPT + current LSN.
	_ = db.BPM.FlushAll()
	_, err := recovery.Checkpoint(db.Log, dpt)
	return err
}

func (db *DB) Exec(sql string) (*Result, error) {
	tree, err := parser.Parse(sql)
	if err != nil {
		return nil, err
	}
	return db.ExecTree(tree)
}

// ExecTree runs an already-parsed statement against this database.
func (db *DB) ExecTree(tree parser.Node) (*Result, error) {
	db.Obs.BeginStmt()
	if db.active != nil {
		db.Obs.SetTxn(uint64(db.active.ID))
	}

	switch n := tree.(type) {
	case *parser.SetStmt:
		return db.execSet(n)
	case *parser.ShowTraceStmt:
		return db.execShowTrace(n)
	case *parser.ShowStatsStmt:
		return db.execShowStats()
	case *parser.ShowBufferPoolStmt:
		return db.execShowBufferPool()
	case *parser.ShowPageTableStmt:
		return db.execShowPageTable()
	case *parser.ShowTransactionsStmt:
		return db.execShowTransactions()
	case *parser.ShowLocksStmt:
		return db.execShowLocks()
	case *parser.ShowPageStmt:
		return db.execShowPage(n)
	case *parser.ShowBTreeStmt:
		return db.execShowBTree(n)
	case *parser.ShowWALStmt:
		return db.execShowWAL(n)
	case *parser.ShowCheckpointStmt:
		return db.execShowCheckpoint()
	case *parser.ExplainStmt:
		return db.execExplain(n)
	}

	if db.Obs.Enabled(observe.KindQueryParse) {
		db.Obs.Emit(observe.Event{Kind: observe.KindQueryParse})
	}

	bound, err := db.Binder.Bind(tree)
	if err != nil {
		return nil, err
	}
	if db.Obs.Enabled(observe.KindQueryBind) {
		db.Obs.Emit(observe.Event{Kind: observe.KindQueryBind})
	}

	plan, err := planner.PlanBound(bound)
	if err != nil {
		return nil, err
	}
	if db.Obs.Enabled(observe.KindQueryPlan) {
		db.Obs.Emit(observe.Event{Kind: observe.KindQueryPlan, Op: planner.FormatPlan(plan)})
	}

	if db.Obs.Enabled(observe.KindExecInit) {
		db.Obs.Emit(observe.Event{Kind: observe.KindExecInit, Op: planner.KindName(plan.Kind)})
	}
	res, err := db.execute(plan)
	if err == nil && db.Obs.Enabled(observe.KindExecClose) {
		rows := int64(0)
		if res != nil {
			rows = int64(len(res.Rows))
		}
		db.Obs.Emit(observe.Event{Kind: observe.KindExecClose, Op: planner.KindName(plan.Kind), Rows: rows})
	}
	if db.active != nil {
		db.Obs.SetTxn(uint64(db.active.ID))
	} else {
		db.Obs.SetTxn(0)
	}
	return res, err
}

func (db *DB) execute(plan *planner.Plan) (*Result, error) {
	switch plan.Kind {
	case planner.PlanBegin:
		if db.active != nil {
			return nil, fmt.Errorf("transaction already active")
		}
		tx, err := db.Txns.Begin()
		if err != nil {
			return nil, err
		}
		db.active = tx
		return &Result{Message: fmt.Sprintf("BEGIN %d", tx.ID)}, nil
	case planner.PlanCommit:
		if db.active == nil {
			return nil, fmt.Errorf("no active transaction")
		}
		if err := db.Txns.Commit(db.active); err != nil {
			return nil, err
		}
		db.active = nil
		return &Result{Message: "COMMIT"}, nil
	case planner.PlanAbort:
		if db.active == nil {
			return nil, fmt.Errorf("no active transaction")
		}
		if err := db.Txns.Abort(db.active); err != nil {
			return nil, err
		}
		db.active = nil
		return &Result{Message: "ABORT"}, nil
	case planner.PlanCreateDatabase, planner.PlanDropDatabase, planner.PlanUseDatabase, planner.PlanShowDatabases:
		return nil, fmt.Errorf("database-level command requires OpenServer / Server.Exec")
	case planner.PlanShowTables:
		b := plan.Bound.(*binder.BoundShowTables)
		var tables []*catalog.TableInfo
		if b.IncludeSystem {
			tables = db.Cat.ListAllTables()
		} else {
			tables = db.Cat.ListTables()
		}
		res := &Result{Columns: []string{"name", "kind", "oid"}, Message: fmt.Sprintf("%d rows", len(tables))}
		for _, t := range tables {
			kind := "user"
			if t.Kind == catalog.RelKindSystem {
				kind = "system"
			}
			res.Rows = append(res.Rows, []table.Value{
				table.StringValue(t.Name),
				table.StringValue(kind),
				table.Int64Value(int64(t.OID)),
			})
		}
		return res, nil
	case planner.PlanShowIndexes:
		b := plan.Bound.(*binder.BoundShowIndexes)
		var oid uint32
		if b.Table != nil {
			oid = b.Table.OID
		}
		idxs := db.Cat.ListIndexes(oid)
		res := &Result{Columns: []string{"name", "table_oid", "column", "root_page", "unique"}, Message: fmt.Sprintf("%d rows", len(idxs))}
		for _, idx := range idxs {
			res.Rows = append(res.Rows, []table.Value{
				table.StringValue(idx.Name),
				table.Int64Value(int64(idx.TableOID)),
				table.StringValue(idx.Column),
				table.Int64Value(int64(idx.RootPage)),
				table.BoolValue(idx.Unique),
			})
		}
		return res, nil
	case planner.PlanCreateTable:
		return db.execCreateTable(plan.Bound.(*binder.BoundCreateTable))
	case planner.PlanDropTable:
		return db.execDropTable(plan.Bound.(*binder.BoundDropTable))
	case planner.PlanCreateIndex:
		return db.execCreateIndex(plan.Bound.(*binder.BoundCreateIndex))
	case planner.PlanInsert:
		return db.execInsert(plan.Bound.(*binder.BoundInsert))
	case planner.PlanSeqScan, planner.PlanIndexScan:
		return db.execSelect(plan)
	case planner.PlanUpdate:
		return db.execUpdate(plan.Bound.(*binder.BoundUpdate))
	case planner.PlanDelete:
		return db.execDelete(plan.Bound.(*binder.BoundDelete))
	default:
		return nil, fmt.Errorf("engine: unknown plan kind %d", plan.Kind)
	}
}

func (db *DB) ensureTxn() (*txn.Transaction, bool, error) {
	if db.active != nil {
		return db.active, false, nil
	}
	tx, err := db.Txns.Begin()
	if err != nil {
		return nil, false, err
	}
	return tx, true, nil
}

func (db *DB) finishAuto(tx *txn.Transaction, auto bool, err error) error {
	if !auto {
		return err
	}
	if err != nil {
		_ = db.Txns.Abort(tx)
		return err
	}
	return db.Txns.Commit(tx)
}

func (db *DB) logInsert(tx *txn.Transaction) func(common.PageID, uint16, []byte) (common.LSN, error) {
	return func(pageID common.PageID, slot uint16, data []byte) (common.LSN, error) {
		return db.Txns.LogInsert(tx, pageID, slot, data)
	}
}
func (db *DB) logDelete(tx *txn.Transaction) func(common.PageID, uint16, []byte) (common.LSN, error) {
	return func(pageID common.PageID, slot uint16, data []byte) (common.LSN, error) {
		return db.Txns.LogDelete(tx, pageID, slot, data)
	}
}
func (db *DB) logUpdate(tx *txn.Transaction) func(common.PageID, uint16, []byte) (common.LSN, error) {
	return func(pageID common.PageID, slot uint16, body []byte) (common.LSN, error) {
		return db.Txns.LogUpdate(tx, pageID, slot, body)
	}
}

func (db *DB) execCreateTable(b *binder.BoundCreateTable) (*Result, error) {
	tx, auto, err := db.ensureTxn()
	if err != nil {
		return nil, err
	}
	if err := db.Cat.LockCatalogExclusive(tx.ID); err != nil {
		return nil, db.finishAuto(tx, auto, err)
	}
	th, err := table.NewTableHeap(db.BPM, &b.Schema)
	if err != nil {
		return nil, db.finishAuto(tx, auto, err)
	}
	if _, err := db.Cat.CreateTable(tx.ID, b.Name, b.Schema, th.FirstPage, db.logInsert(tx)); err != nil {
		return nil, db.finishAuto(tx, auto, err)
	}
	if err := db.finishAuto(tx, auto, nil); err != nil {
		return nil, err
	}
	return &Result{Message: fmt.Sprintf("CREATE TABLE %s", b.Name)}, nil
}

func (db *DB) execDropTable(b *binder.BoundDropTable) (*Result, error) {
	tx, auto, err := db.ensureTxn()
	if err != nil {
		return nil, err
	}
	if err := db.Cat.LockCatalogExclusive(tx.ID); err != nil {
		return nil, db.finishAuto(tx, auto, err)
	}
	if err := db.Cat.DropTable(b.Table.Name, db.logDelete(tx)); err != nil {
		return nil, db.finishAuto(tx, auto, err)
	}
	if err := db.finishAuto(tx, auto, nil); err != nil {
		return nil, err
	}
	return &Result{Message: fmt.Sprintf("DROP TABLE %s", b.Table.Name)}, nil
}

func (db *DB) execCreateIndex(b *binder.BoundCreateIndex) (*Result, error) {
	tx, auto, err := db.ensureTxn()
	if err != nil {
		return nil, err
	}
	if err := db.Cat.LockCatalogExclusive(tx.ID); err != nil {
		return nil, db.finishAuto(tx, auto, err)
	}
	tree, err := index.NewBPlusTree(db.BPM, b.Unique)
	if err != nil {
		return nil, db.finishAuto(tx, auto, err)
	}
	th := table.OpenTableHeap(db.BPM, &b.Table.Schema, b.Table.FirstPage)
	it := th.Iter()
	for {
		tup, rid, err := it.Next()
		if err != nil {
			return nil, db.finishAuto(tx, auto, err)
		}
		if tup == nil {
			break
		}
		key, err := index.EncodeKey(tup.Values[b.ColIndex])
		if err != nil {
			return nil, db.finishAuto(tx, auto, err)
		}
		if err := tree.Insert(key, rid); err != nil {
			return nil, db.finishAuto(tx, auto, err)
		}
	}
	idx, err := db.Cat.CreateIndex(b.Name, b.Table.Name, b.Column, tree.Root, b.Unique, db.logInsert(tx))
	if err != nil {
		return nil, db.finishAuto(tx, auto, err)
	}
	if tree.Root != idx.RootPage {
		if err := db.Cat.UpdateIndexRoot(b.Name, tree.Root, db.logUpdate(tx)); err != nil {
			return nil, db.finishAuto(tx, auto, err)
		}
	}
	if err := db.finishAuto(tx, auto, nil); err != nil {
		return nil, err
	}
	return &Result{Message: fmt.Sprintf("CREATE INDEX %s", b.Name)}, nil
}

func (db *DB) execInsert(b *binder.BoundInsert) (*Result, error) {
	tx, auto, err := db.ensureTxn()
	if err != nil {
		return nil, err
	}
	if err := db.Locks.LockRelation(tx.ID, b.Table.Name, txn.LockExclusive); err != nil {
		return nil, db.finishAuto(tx, auto, err)
	}
	tup := &table.Tuple{Values: b.Values}
	th := table.OpenTableHeap(db.BPM, &b.Table.Schema, b.Table.FirstPage)
	data, err := tup.Serialize(&b.Table.Schema)
	if err != nil {
		return nil, db.finishAuto(tx, auto, err)
	}
	rid, err := th.Insert(tup)
	if err != nil {
		return nil, db.finishAuto(tx, auto, err)
	}
	lsn, err := db.Txns.LogInsert(tx, rid.PageID, rid.SlotID, data)
	if err != nil {
		return nil, db.finishAuto(tx, auto, err)
	}
	if err := touchPageLSN(db.BPM, rid.PageID, lsn); err != nil {
		return nil, db.finishAuto(tx, auto, err)
	}
	if err := db.Locks.Lock(tx.ID, b.Table.Name, rid, txn.LockExclusive); err != nil {
		return nil, db.finishAuto(tx, auto, err)
	}
	for i := range b.Table.Indexes {
		if err := db.indexInsert(&b.Table.Indexes[i], &b.Table.Schema, tup, rid, tx); err != nil {
			return nil, db.finishAuto(tx, auto, err)
		}
	}
	if err := db.finishAuto(tx, auto, nil); err != nil {
		return nil, err
	}
	return &Result{Message: fmt.Sprintf("INSERT 1 (page=%d slot=%d)", rid.PageID, rid.SlotID)}, nil
}

func (db *DB) execSelect(plan *planner.Plan) (*Result, error) {
	b := plan.Bound.(*binder.BoundSelect)
	tx, auto, err := db.ensureTxn()
	if err != nil {
		return nil, err
	}
	if err := db.Locks.LockRelation(tx.ID, b.Table.Name, txn.LockShared); err != nil {
		return nil, db.finishAuto(tx, auto, err)
	}
	res := &Result{}
	if len(b.Projection) == 0 {
		for _, c := range b.Table.Schema.Columns {
			res.Columns = append(res.Columns, c.Name)
		}
	} else {
		for _, i := range b.Projection {
			res.Columns = append(res.Columns, b.Table.Schema.Columns[i].Name)
		}
	}

	th := table.OpenTableHeap(db.BPM, &b.Table.Schema, b.Table.FirstPage)
	var rows [][]table.Value

	if plan.Kind == planner.PlanIndexScan && plan.Index != nil {
		rows, err = db.indexSelect(tx, b, plan.Index)
	} else {
		rows, err = db.seqSelect(tx, b, th)
	}
	if err != nil {
		return nil, db.finishAuto(tx, auto, err)
	}
	res.Rows = rows
	if err := db.finishAuto(tx, auto, nil); err != nil {
		return nil, err
	}
	res.Message = fmt.Sprintf("%d rows", len(res.Rows))
	return res, nil
}

func (db *DB) seqSelect(tx *txn.Transaction, b *binder.BoundSelect, th *table.TableHeap) ([][]table.Value, error) {
	var rows [][]table.Value
	it := th.Iter()
	for {
		tup, rid, err := it.Next()
		if err != nil {
			return nil, err
		}
		if tup == nil {
			break
		}
		if err := db.Locks.Lock(tx.ID, b.Table.Name, rid, txn.LockShared); err != nil {
			return nil, err
		}
		if b.Where != nil {
			v, err := b.Where.Eval(tup)
			if err != nil {
				return nil, err
			}
			if !v.Bool {
				continue
			}
		}
		rows = append(rows, project(tup, b.Projection))
	}
	return rows, nil
}

func (db *DB) indexSelect(tx *txn.Transaction, b *binder.BoundSelect, idx *catalog.IndexInfo) ([][]table.Value, error) {
	bin := b.Where.(*binder.BoundBinary)
	var lit *binder.BoundLiteral
	var col *binder.BoundColumn
	if c, ok := bin.Left.(*binder.BoundColumn); ok {
		col = c
		lit = bin.Right.(*binder.BoundLiteral)
	} else {
		col = bin.Right.(*binder.BoundColumn)
		lit = bin.Left.(*binder.BoundLiteral)
	}
	_ = col
	key, err := index.EncodeKey(lit.Val)
	if err != nil {
		return nil, err
	}
	tree := index.OpenBPlusTree(db.BPM, idx.RootPage, idx.Unique)
	rids, err := tree.Get(key)
	if err == index.ErrKeyNotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	th := table.OpenTableHeap(db.BPM, &b.Table.Schema, b.Table.FirstPage)
	var rows [][]table.Value
	for _, rid := range rids {
		if err := db.Locks.Lock(tx.ID, b.Table.Name, rid, txn.LockShared); err != nil {
			return nil, err
		}
		tup, err := th.Get(rid)
		if err != nil {
			return nil, err
		}
		rows = append(rows, project(tup, b.Projection))
	}
	return rows, nil
}

func (db *DB) execUpdate(b *binder.BoundUpdate) (*Result, error) {
	tx, auto, err := db.ensureTxn()
	if err != nil {
		return nil, err
	}
	if err := db.Locks.LockRelation(tx.ID, b.Table.Name, txn.LockExclusive); err != nil {
		return nil, db.finishAuto(tx, auto, err)
	}
	th := table.OpenTableHeap(db.BPM, &b.Table.Schema, b.Table.FirstPage)
	type item struct {
		rid common.RID
		tup *table.Tuple
	}
	var items []item
	it := th.Iter()
	for {
		tup, rid, err := it.Next()
		if err != nil {
			return nil, db.finishAuto(tx, auto, err)
		}
		if tup == nil {
			break
		}
		if b.Where != nil {
			v, err := b.Where.Eval(tup)
			if err != nil {
				return nil, db.finishAuto(tx, auto, err)
			}
			if !v.Bool {
				continue
			}
		}
		items = append(items, item{rid, tup})
	}
	n := 0
	for _, it := range items {
		if err := db.Locks.Lock(tx.ID, b.Table.Name, it.rid, txn.LockExclusive); err != nil {
			return nil, db.finishAuto(tx, auto, err)
		}
		old := cloneTuple(it.tup)
		oldBytes, _ := old.Serialize(&b.Table.Schema)
		newTup := cloneTuple(it.tup)
		newTup.Values[b.ColIndex] = b.Value
		newBytes, err := newTup.Serialize(&b.Table.Schema)
		if err != nil {
			return nil, db.finishAuto(tx, auto, err)
		}
		body := make([]byte, 2+len(oldBytes)+len(newBytes))
		body[0] = byte(len(oldBytes))
		body[1] = byte(len(oldBytes) >> 8)
		copy(body[2:], oldBytes)
		copy(body[2+len(oldBytes):], newBytes)
		lsn, err := db.Txns.LogUpdate(tx, it.rid.PageID, it.rid.SlotID, body)
		if err != nil {
			return nil, db.finishAuto(tx, auto, err)
		}
		newRID, err := th.Update(it.rid, newTup)
		if err != nil {
			return nil, db.finishAuto(tx, auto, err)
		}
		_ = touchPageLSN(db.BPM, newRID.PageID, lsn)
		if err := db.indexUpdate(b.Table, old, it.rid, newTup, newRID, tx); err != nil {
			return nil, db.finishAuto(tx, auto, err)
		}
		n++
	}
	if err := db.finishAuto(tx, auto, nil); err != nil {
		return nil, err
	}
	return &Result{Message: fmt.Sprintf("UPDATE %d", n)}, nil
}

func (db *DB) execDelete(b *binder.BoundDelete) (*Result, error) {
	tx, auto, err := db.ensureTxn()
	if err != nil {
		return nil, err
	}
	if err := db.Locks.LockRelation(tx.ID, b.Table.Name, txn.LockExclusive); err != nil {
		return nil, db.finishAuto(tx, auto, err)
	}
	th := table.OpenTableHeap(db.BPM, &b.Table.Schema, b.Table.FirstPage)
	type item struct {
		rid common.RID
		tup *table.Tuple
		raw []byte
	}
	var items []item
	it := th.Iter()
	for {
		tup, rid, err := it.Next()
		if err != nil {
			return nil, db.finishAuto(tx, auto, err)
		}
		if tup == nil {
			break
		}
		if b.Where != nil {
			v, err := b.Where.Eval(tup)
			if err != nil {
				return nil, db.finishAuto(tx, auto, err)
			}
			if !v.Bool {
				continue
			}
		}
		raw, _ := tup.Serialize(&b.Table.Schema)
		items = append(items, item{rid, tup, raw})
	}
	for _, it := range items {
		if err := db.Locks.Lock(tx.ID, b.Table.Name, it.rid, txn.LockExclusive); err != nil {
			return nil, db.finishAuto(tx, auto, err)
		}
		lsn, err := db.Txns.LogDelete(tx, it.rid.PageID, it.rid.SlotID, it.raw)
		if err != nil {
			return nil, db.finishAuto(tx, auto, err)
		}
		if err := db.indexDelete(b.Table, it.tup, it.rid, tx); err != nil {
			return nil, db.finishAuto(tx, auto, err)
		}
		if err := th.Delete(it.rid); err != nil {
			return nil, db.finishAuto(tx, auto, err)
		}
		_ = touchPageLSN(db.BPM, it.rid.PageID, lsn)
	}
	if err := db.finishAuto(tx, auto, nil); err != nil {
		return nil, err
	}
	return &Result{Message: fmt.Sprintf("DELETE %d", len(items))}, nil
}

func (db *DB) indexInsert(idx *catalog.IndexInfo, schema *table.Schema, tup *table.Tuple, rid common.RID, tx *txn.Transaction) error {
	colIdx, ok := schema.ColumnIndex(idx.Column)
	if !ok {
		return fmt.Errorf("index column missing")
	}
	key, err := index.EncodeKey(tup.Values[colIdx])
	if err != nil {
		return err
	}
	tree := index.OpenBPlusTree(db.BPM, idx.RootPage, idx.Unique)
	if err := tree.Insert(key, rid); err != nil {
		return err
	}
	if tree.Root != idx.RootPage {
		return db.Cat.UpdateIndexRoot(idx.Name, tree.Root, db.logUpdate(tx))
	}
	return nil
}

func (db *DB) indexDelete(info *catalog.TableInfo, tup *table.Tuple, rid common.RID, tx *txn.Transaction) error {
	for i := range info.Indexes {
		idx := &info.Indexes[i]
		colIdx, _ := info.Schema.ColumnIndex(idx.Column)
		key, err := index.EncodeKey(tup.Values[colIdx])
		if err != nil {
			return err
		}
		tree := index.OpenBPlusTree(db.BPM, idx.RootPage, idx.Unique)
		if err := tree.Delete(key, rid); err != nil && err != index.ErrKeyNotFound {
			return err
		}
	}
	_ = tx
	return nil
}

func (db *DB) indexUpdate(info *catalog.TableInfo, old *table.Tuple, oldRID common.RID, newTup *table.Tuple, newRID common.RID, tx *txn.Transaction) error {
	if err := db.indexDelete(info, old, oldRID, tx); err != nil {
		return err
	}
	for i := range info.Indexes {
		if err := db.indexInsert(&info.Indexes[i], &info.Schema, newTup, newRID, tx); err != nil {
			return err
		}
	}
	return nil
}

func touchPageLSN(bpm *buffer.BufferPoolManager, pageID common.PageID, lsn common.LSN) error {
	p, err := bpm.FetchPage(pageID)
	if err != nil {
		return err
	}
	p.WLatch()
	p.LSN = lsn
	p.IsDirty = true
	p.WUnlatch()
	return bpm.UnpinPage(pageID, true)
}

func project(tup *table.Tuple, cols []int) []table.Value {
	if len(cols) == 0 {
		out := make([]table.Value, len(tup.Values))
		copy(out, tup.Values)
		return out
	}
	out := make([]table.Value, len(cols))
	for i, idx := range cols {
		out[i] = tup.Values[idx]
	}
	return out
}

func cloneTuple(t *table.Tuple) *table.Tuple {
	vals := make([]table.Value, len(t.Values))
	copy(vals, t.Values)
	return &table.Tuple{Values: vals, RID: t.RID}
}
