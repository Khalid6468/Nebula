package catalog

import (
	"encoding/binary"
	"fmt"
	"sync"

	"github.com/Khalid6468/nebulastore/internal/buffer"
	"github.com/Khalid6468/nebulastore/internal/common"
	"github.com/Khalid6468/nebulastore/internal/page"
	"github.com/Khalid6468/nebulastore/internal/table"
	"github.com/Khalid6468/nebulastore/internal/txn"
)

// Bootstrap lives in page 0 after the freelist region (offset 2048).
const (
	bootstrapOffset = 2048
	bootstrapMagic  = 0x4E424354 // "NBCT"
)

// Catalog is an in-memory cache over WAL-protected system heaps.
// Mutations go through heap inserts/deletes (logged by the caller / CatalogTxn).
type Catalog struct {
	mu       sync.RWMutex
	bpm      *buffer.BufferPoolManager
	locks    *txn.LockManager
	nextOID  uint32
	classPg  common.PageID
	attrPg   common.PageID
	indexPg  common.PageID
	tables   map[string]*TableInfo
	byOID    map[uint32]*TableInfo
	indexes  map[string]*IndexInfo
}

// Open loads or bootstraps system catalogs from the database file.
func Open(bpm *buffer.BufferPoolManager, locks *txn.LockManager) (*Catalog, error) {
	c := &Catalog{
		bpm:     bpm,
		locks:   locks,
		tables:  make(map[string]*TableInfo),
		byOID:   make(map[uint32]*TableInfo),
		indexes: make(map[string]*IndexInfo),
	}
	ok, err := c.readBootstrap()
	if err != nil {
		return nil, err
	}
	if !ok {
		if err := c.bootstrap(); err != nil {
			return nil, err
		}
	}
	if err := c.reloadCache(); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Catalog) readBootstrap() (bool, error) {
	return c.peekBootstrap()
}

func (c *Catalog) peekBootstrap() (bool, error) {
	// Allocate nothing — read page 0 bytes from disk by temporarily using WriteAt path.
	// DiskManager doesn't export Read of page 0 to callers easily; add MetaRead.
	dm := c.bpm.Disk()
	data := make([]byte, common.PAGE_SIZE)
	if err := dm.ReadHeaderPage(data); err != nil {
		return false, err
	}
	off := bootstrapOffset
	magic := binary.LittleEndian.Uint32(data[off : off+4])
	if magic != bootstrapMagic {
		return false, nil
	}
	c.classPg = common.PageID(binary.LittleEndian.Uint32(data[off+4 : off+8]))
	c.attrPg = common.PageID(binary.LittleEndian.Uint32(data[off+8 : off+12]))
	c.indexPg = common.PageID(binary.LittleEndian.Uint32(data[off+12 : off+16]))
	c.nextOID = binary.LittleEndian.Uint32(data[off+16 : off+20])
	return true, nil
}

func (c *Catalog) writeBootstrap() error {
	dm := c.bpm.Disk()
	data := make([]byte, common.PAGE_SIZE)
	if err := dm.ReadHeaderPage(data); err != nil {
		return err
	}
	off := bootstrapOffset
	binary.LittleEndian.PutUint32(data[off:off+4], bootstrapMagic)
	binary.LittleEndian.PutUint32(data[off+4:off+8], uint32(c.classPg))
	binary.LittleEndian.PutUint32(data[off+8:off+12], uint32(c.attrPg))
	binary.LittleEndian.PutUint32(data[off+12:off+16], uint32(c.indexPg))
	binary.LittleEndian.PutUint32(data[off+16:off+20], c.nextOID)
	if err := dm.WriteHeaderPage(data); err != nil {
		return err
	}
	return dm.Sync()
}

func (c *Catalog) bootstrap() error {
	classHeap, err := table.NewTableHeap(c.bpm, ptrSchema(ClassSchema()))
	if err != nil {
		return err
	}
	attrHeap, err := table.NewTableHeap(c.bpm, ptrSchema(AttributeSchema()))
	if err != nil {
		return err
	}
	indexHeap, err := table.NewTableHeap(c.bpm, ptrSchema(IndexSchema()))
	if err != nil {
		return err
	}
	c.classPg = classHeap.FirstPage
	c.attrPg = attrHeap.FirstPage
	c.indexPg = indexHeap.FirstPage
	c.nextOID = FirstUserOID

	// Seed system relation rows (unlogged bootstrap — durable via page flush + bootstrap header).
	if err := insertRaw(classHeap, &table.Tuple{Values: []table.Value{
		table.Int64Value(int64(OIDClass)), table.StringValue(ClassRelName),
		table.Int64Value(int64(c.classPg)), table.Int64Value(RelKindSystem),
	}}); err != nil {
		return err
	}
	if err := insertRaw(classHeap, &table.Tuple{Values: []table.Value{
		table.Int64Value(int64(OIDAttribute)), table.StringValue(AttrRelName),
		table.Int64Value(int64(c.attrPg)), table.Int64Value(RelKindSystem),
	}}); err != nil {
		return err
	}
	if err := insertRaw(classHeap, &table.Tuple{Values: []table.Value{
		table.Int64Value(int64(OIDIndex)), table.StringValue(IndexRelName),
		table.Int64Value(int64(c.indexPg)), table.Int64Value(RelKindSystem),
	}}); err != nil {
		return err
	}
	seedAttrs := func(tableOID uint32, schema table.Schema) error {
		for i, col := range schema.Columns {
			if err := insertRaw(attrHeap, &table.Tuple{Values: []table.Value{
				table.Int64Value(int64(tableOID)),
				table.Int64Value(int64(i)),
				table.StringValue(col.Name),
				table.Int64Value(int64(col.Type)),
				table.Int64Value(int64(col.Len)),
			}}); err != nil {
				return err
			}
		}
		return nil
	}
	if err := seedAttrs(OIDClass, ClassSchema()); err != nil {
		return err
	}
	if err := seedAttrs(OIDAttribute, AttributeSchema()); err != nil {
		return err
	}
	if err := seedAttrs(OIDIndex, IndexSchema()); err != nil {
		return err
	}
	if err := c.bpm.FlushAll(); err != nil {
		return err
	}
	return c.writeBootstrap()
}

func ptrSchema(s table.Schema) *table.Schema { return &s }

func insertRaw(th *table.TableHeap, tup *table.Tuple) error {
	_, err := th.Insert(tup)
	return err
}

func (c *Catalog) classHeap() *table.TableHeap {
	s := ClassSchema()
	return table.OpenTableHeap(c.bpm, &s, c.classPg)
}
func (c *Catalog) attrHeap() *table.TableHeap {
	s := AttributeSchema()
	return table.OpenTableHeap(c.bpm, &s, c.attrPg)
}
func (c *Catalog) indexHeap() *table.TableHeap {
	s := IndexSchema()
	return table.OpenTableHeap(c.bpm, &s, c.indexPg)
}

func (c *Catalog) reloadCache() error {
	c.tables = make(map[string]*TableInfo)
	c.byOID = make(map[uint32]*TableInfo)
	c.indexes = make(map[string]*IndexInfo)

	it := c.classHeap().Iter()
	for {
		tup, _, err := it.Next()
		if err != nil {
			return err
		}
		if tup == nil {
			break
		}
		info := &TableInfo{
			OID:       uint32(tup.Values[0].Int64),
			Name:      tup.Values[1].Varchar,
			FirstPage: common.PageID(tup.Values[2].Int64),
			Kind:      tup.Values[3].Int64,
		}
		c.tables[info.Name] = info
		c.byOID[info.OID] = info
	}

	// Attributes
	attrs := map[uint32][]table.ColumnDef{}
	ait := c.attrHeap().Iter()
	for {
		tup, _, err := ait.Next()
		if err != nil {
			return err
		}
		if tup == nil {
			break
		}
		toid := uint32(tup.Values[0].Int64)
		attnum := int(tup.Values[1].Int64)
		col := table.ColumnDef{
			Name: tup.Values[2].Varchar,
			Type: table.TypeID(tup.Values[3].Int64),
			Len:  uint16(tup.Values[4].Int64),
		}
		for len(attrs[toid]) <= attnum {
			attrs[toid] = append(attrs[toid], table.ColumnDef{})
		}
		attrs[toid][attnum] = col
	}
	for oid, cols := range attrs {
		if t, ok := c.byOID[oid]; ok {
			t.Schema = table.Schema{Columns: cols}
		}
	}

	// Indexes
	iit := c.indexHeap().Iter()
	for {
		tup, _, err := iit.Next()
		if err != nil {
			return err
		}
		if tup == nil {
			break
		}
		idx := IndexInfo{
			OID:      uint32(tup.Values[0].Int64),
			Name:     tup.Values[1].Varchar,
			TableOID: uint32(tup.Values[2].Int64),
			Column:   tup.Values[3].Varchar,
			RootPage: common.PageID(tup.Values[4].Int64),
			Unique:   tup.Values[5].Bool,
		}
		c.indexes[idx.Name] = &idx
		if t, ok := c.byOID[idx.TableOID]; ok {
			t.Indexes = append(t.Indexes, idx)
		}
	}
	return nil
}

// LockCatalogShared acquires shared locks on all system catalog relations.
func (c *Catalog) LockCatalogShared(txnID common.TxnID) error {
	for _, name := range []string{ClassRelName, AttrRelName, IndexRelName} {
		if err := c.locks.LockRelation(txnID, name, txn.LockShared); err != nil {
			return err
		}
	}
	return nil
}

// LockCatalogExclusive acquires exclusive locks on all system catalog relations.
func (c *Catalog) LockCatalogExclusive(txnID common.TxnID) error {
	for _, name := range []string{ClassRelName, AttrRelName, IndexRelName} {
		if err := c.locks.LockRelation(txnID, name, txn.LockExclusive); err != nil {
			return err
		}
	}
	return nil
}

func (c *Catalog) GetTable(name string) (*TableInfo, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, ok := c.tables[name]
	return t, ok
}

func (c *Catalog) GetTableByOID(oid uint32) (*TableInfo, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, ok := c.byOID[oid]
	return t, ok
}

func (c *Catalog) GetIndex(name string) (*IndexInfo, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	i, ok := c.indexes[name]
	return i, ok
}

func (c *Catalog) ListTables() []*TableInfo {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]*TableInfo, 0, len(c.tables))
	for _, t := range c.tables {
		if t.Kind == RelKindUser {
			out = append(out, t)
		}
	}
	return out
}

// ListAllTables returns user and system relations.
func (c *Catalog) ListAllTables() []*TableInfo {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]*TableInfo, 0, len(c.tables))
	for _, t := range c.tables {
		out = append(out, t)
	}
	return out
}

// ListIndexes returns all indexes, optionally filtered by table.
func (c *Catalog) ListIndexes(tableOID uint32) []*IndexInfo {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var out []*IndexInfo
	for _, idx := range c.indexes {
		if tableOID == 0 || idx.TableOID == tableOID {
			cp := *idx
			out = append(out, &cp)
		}
	}
	return out
}

func (c *Catalog) AllocOID() uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	oid := c.nextOID
	c.nextOID++
	_ = c.writeBootstrap()
	return oid
}

// CreateTable persists a user table into system catalogs (caller holds X catalog locks + txn).
func (c *Catalog) CreateTable(txnID common.TxnID, name string, schema table.Schema, firstPage common.PageID, logInsert func(page common.PageID, slot uint16, data []byte) (common.LSN, error)) (*TableInfo, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.tables[name]; ok {
		return nil, fmt.Errorf("catalog: table %q already exists", name)
	}
	oid := c.nextOID
	c.nextOID++

	ch := c.classHeap()
	classTup := &table.Tuple{Values: []table.Value{
		table.Int64Value(int64(oid)), table.StringValue(name),
		table.Int64Value(int64(firstPage)), table.Int64Value(RelKindUser),
	}}
	if err := c.loggedInsert(ch, classTup, logInsert); err != nil {
		return nil, err
	}
	ah := c.attrHeap()
	for i, col := range schema.Columns {
		at := &table.Tuple{Values: []table.Value{
			table.Int64Value(int64(oid)), table.Int64Value(int64(i)),
			table.StringValue(col.Name), table.Int64Value(int64(col.Type)),
			table.Int64Value(int64(col.Len)),
		}}
		if err := c.loggedInsert(ah, at, logInsert); err != nil {
			return nil, err
		}
	}
	if err := c.writeBootstrap(); err != nil {
		return nil, err
	}
	info := &TableInfo{OID: oid, Name: name, Schema: schema, FirstPage: firstPage, Kind: RelKindUser}
	c.tables[name] = info
	c.byOID[oid] = info
	_ = txnID
	return info, nil
}

func (c *Catalog) loggedInsert(th *table.TableHeap, tup *table.Tuple, logInsert func(common.PageID, uint16, []byte) (common.LSN, error)) error {
	data, err := tup.Serialize(th.Schema)
	if err != nil {
		return err
	}
	rid, err := th.Insert(tup)
	if err != nil {
		return err
	}
	lsn, err := logInsert(rid.PageID, rid.SlotID, data)
	if err != nil {
		return err
	}
	return touchLSN(c.bpm, rid.PageID, lsn)
}

func touchLSN(bpm *buffer.BufferPoolManager, pageID common.PageID, lsn common.LSN) error {
	p, err := bpm.FetchPage(pageID)
	if err != nil {
		return err
	}
	p.WLatch()
	sp := page.NewSlottedPage(p.Data)
	sp.SetLSN(lsn)
	p.LSN = lsn
	p.IsDirty = true
	p.WUnlatch()
	return bpm.UnpinPage(pageID, true)
}

// DropTable removes catalog entries for a user table.
func (c *Catalog) DropTable(name string, logDelete func(page common.PageID, slot uint16, old []byte) (common.LSN, error)) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	info, ok := c.tables[name]
	if !ok {
		return fmt.Errorf("catalog: table %q not found", name)
	}
	if info.Kind == RelKindSystem {
		return fmt.Errorf("catalog: cannot drop system table %q", name)
	}
	// Delete class row
	if err := c.deleteMatching(c.classHeap(), func(t *table.Tuple) bool {
		return uint32(t.Values[0].Int64) == info.OID
	}, logDelete); err != nil {
		return err
	}
	if err := c.deleteMatching(c.attrHeap(), func(t *table.Tuple) bool {
		return uint32(t.Values[0].Int64) == info.OID
	}, logDelete); err != nil {
		return err
	}
	if err := c.deleteMatching(c.indexHeap(), func(t *table.Tuple) bool {
		return uint32(t.Values[2].Int64) == info.OID
	}, logDelete); err != nil {
		return err
	}
	for _, idx := range info.Indexes {
		delete(c.indexes, idx.Name)
	}
	delete(c.tables, name)
	delete(c.byOID, info.OID)
	return nil
}

func (c *Catalog) deleteMatching(th *table.TableHeap, pred func(*table.Tuple) bool, logDelete func(common.PageID, uint16, []byte) (common.LSN, error)) error {
	it := th.Iter()
	type pair struct {
		rid common.RID
		raw []byte
	}
	var doomed []pair
	for {
		tup, rid, err := it.Next()
		if err != nil {
			return err
		}
		if tup == nil {
			break
		}
		if pred(tup) {
			raw, _ := tup.Serialize(th.Schema)
			doomed = append(doomed, pair{rid, raw})
		}
	}
	for _, d := range doomed {
		lsn, err := logDelete(d.rid.PageID, d.rid.SlotID, d.raw)
		if err != nil {
			return err
		}
		if err := th.Delete(d.rid); err != nil {
			return err
		}
		if err := touchLSN(c.bpm, d.rid.PageID, lsn); err != nil {
			return err
		}
	}
	return nil
}

// CreateIndex persists index metadata.
func (c *Catalog) CreateIndex(name, tableName, column string, root common.PageID, unique bool, logInsert func(common.PageID, uint16, []byte) (common.LSN, error)) (*IndexInfo, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.indexes[name]; ok {
		return nil, fmt.Errorf("catalog: index %q already exists", name)
	}
	tbl, ok := c.tables[tableName]
	if !ok {
		return nil, fmt.Errorf("catalog: table %q not found", tableName)
	}
	if _, ok := tbl.Schema.ColumnIndex(column); !ok {
		return nil, fmt.Errorf("catalog: column %q not in table %q", column, tableName)
	}
	oid := c.nextOID
	c.nextOID++
	ih := c.indexHeap()
	tup := &table.Tuple{Values: []table.Value{
		table.Int64Value(int64(oid)), table.StringValue(name),
		table.Int64Value(int64(tbl.OID)), table.StringValue(column),
		table.Int64Value(int64(root)), table.BoolValue(unique),
	}}
	if err := c.loggedInsert(ih, tup, logInsert); err != nil {
		return nil, err
	}
	if err := c.writeBootstrap(); err != nil {
		return nil, err
	}
	idx := IndexInfo{OID: oid, Name: name, TableOID: tbl.OID, Column: column, RootPage: root, Unique: unique}
	c.indexes[name] = &idx
	tbl.Indexes = append(tbl.Indexes, idx)
	return &idx, nil
}

// UpdateIndexRoot updates root page after a B+Tree root split (WAL-logged update).
func (c *Catalog) UpdateIndexRoot(name string, root common.PageID, logUpdate func(page common.PageID, slot uint16, body []byte) (common.LSN, error)) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	idx, ok := c.indexes[name]
	if !ok {
		return fmt.Errorf("catalog: index %q not found", name)
	}
	ih := c.indexHeap()
	it := ih.Iter()
	for {
		tup, rid, err := it.Next()
		if err != nil {
			return err
		}
		if tup == nil {
			return fmt.Errorf("catalog: index row missing")
		}
		if tup.Values[1].Varchar != name {
			continue
		}
		oldBytes, _ := tup.Serialize(ih.Schema)
		tup.Values[4] = table.Int64Value(int64(root))
		newBytes, err := tup.Serialize(ih.Schema)
		if err != nil {
			return err
		}
		body := make([]byte, 2+len(oldBytes)+len(newBytes))
		body[0] = byte(len(oldBytes))
		body[1] = byte(len(oldBytes) >> 8)
		copy(body[2:], oldBytes)
		copy(body[2+len(oldBytes):], newBytes)
		lsn, err := logUpdate(rid.PageID, rid.SlotID, body)
		if err != nil {
			return err
		}
		if _, err := ih.Update(rid, tup); err != nil {
			return err
		}
		idx.RootPage = root
		if t, ok := c.byOID[idx.TableOID]; ok {
			for i := range t.Indexes {
				if t.Indexes[i].Name == name {
					t.Indexes[i].RootPage = root
				}
			}
		}
		return touchLSN(c.bpm, rid.PageID, lsn)
	}
}

// Refresh reloads cache from heaps (e.g. after recovery).
func (c *Catalog) Refresh() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	ok, err := c.peekBootstrap()
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("catalog: missing bootstrap after recovery")
	}
	return c.reloadCache()
}
