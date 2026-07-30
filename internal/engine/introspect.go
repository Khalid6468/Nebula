package engine

import (
	"fmt"
	"sort"

	"github.com/Khalid6468/nebulastore/internal/common"
	"github.com/Khalid6468/nebulastore/internal/index"
	"github.com/Khalid6468/nebulastore/internal/page"
	"github.com/Khalid6468/nebulastore/internal/parser"
	"github.com/Khalid6468/nebulastore/internal/recovery"
	"github.com/Khalid6468/nebulastore/internal/table"
)

func (db *DB) execShowBufferPool() (*Result, error) {
	poolSize, freeCount, hand, frames := db.BPM.SnapshotFrames()
	res := &Result{
		Columns: []string{"frame_id", "page_id", "pin_count", "dirty", "lsn", "free", "clock_in", "clock_pin", "clock_ref"},
		Message: fmt.Sprintf("pool_size=%d free_frames=%d clock_hand=%d", poolSize, freeCount, hand),
	}
	for _, f := range frames {
		pid := int64(f.PageID)
		if f.Free {
			pid = -1
		}
		res.Rows = append(res.Rows, []table.Value{
			table.Int64Value(int64(f.FrameID)),
			table.Int64Value(pid),
			table.Int64Value(int64(f.PinCount)),
			table.BoolValue(f.Dirty),
			table.Int64Value(int64(f.LSN)),
			table.BoolValue(f.Free),
			table.BoolValue(f.ClockIn),
			table.BoolValue(f.ClockPin),
			table.BoolValue(f.ClockRef),
		})
	}
	return res, nil
}

func (db *DB) execShowPageTable() (*Result, error) {
	entries := db.BPM.SnapshotPageTable()
	sort.Slice(entries, func(i, j int) bool { return entries[i].PageID < entries[j].PageID })
	res := &Result{
		Columns: []string{"page_id", "frame_id"},
		Message: fmt.Sprintf("%d buffered pages", len(entries)),
	}
	for _, e := range entries {
		res.Rows = append(res.Rows, []table.Value{
			table.Int64Value(int64(e.PageID)),
			table.Int64Value(int64(e.FrameID)),
		})
	}
	return res, nil
}

func (db *DB) execShowTransactions() (*Result, error) {
	snaps := db.Txns.SnapshotActive()
	sort.Slice(snaps, func(i, j int) bool { return snaps[i].ID < snaps[j].ID })
	res := &Result{
		Columns: []string{"txn_id", "prev_lsn", "aborted", "session"},
		Message: fmt.Sprintf("%d active transactions", len(snaps)),
	}
	var sessionID common.TxnID
	if db.active != nil {
		sessionID = db.active.ID
	}
	for _, s := range snaps {
		res.Rows = append(res.Rows, []table.Value{
			table.Int64Value(int64(s.ID)),
			table.Int64Value(int64(s.PrevLSN)),
			table.BoolValue(s.Aborted),
			table.BoolValue(s.ID == sessionID),
		})
	}
	return res, nil
}

func (db *DB) execShowLocks() (*Result, error) {
	snaps := db.Locks.SnapshotLocks()
	sort.Slice(snaps, func(i, j int) bool {
		if snaps[i].Table != snaps[j].Table {
			return snaps[i].Table < snaps[j].Table
		}
		if snaps[i].PageID != snaps[j].PageID {
			return snaps[i].PageID < snaps[j].PageID
		}
		return snaps[i].SlotID < snaps[j].SlotID
	})
	res := &Result{
		Columns: []string{"table", "page_id", "slot_id", "rid", "mode", "state", "txn_id", "waiters", "relation"},
		Message: fmt.Sprintf("%d lock rows", len(snaps)),
	}
	for _, s := range snaps {
		rid := ""
		if s.Relation {
			rid = "RELATION"
		} else if s.State == "granted" {
			rid = fmt.Sprintf("(%d,%d)", s.PageID, s.SlotID)
		}
		pid := int64(s.PageID)
		if s.PageID == common.InvalidPageID {
			pid = -1
		}
		slot := int64(s.SlotID)
		if s.Relation {
			slot = -1
		}
		res.Rows = append(res.Rows, []table.Value{
			table.StringValue(s.Table),
			table.Int64Value(pid),
			table.Int64Value(slot),
			table.StringValue(rid),
			table.StringValue(s.Mode),
			table.StringValue(s.State),
			table.Int64Value(int64(s.TxnID)),
			table.Int64Value(int64(s.Waiters)),
			table.BoolValue(s.Relation),
		})
	}
	return res, nil
}

func (db *DB) execShowPage(n *parser.ShowPageStmt) (*Result, error) {
	pageID := common.PageID(n.PageID)
	if pageID == common.InvalidPageID {
		return nil, fmt.Errorf("invalid page id 0 (reserved header)")
	}
	if uint32(pageID) >= db.Disk.NumPages() {
		return nil, fmt.Errorf("page %d out of range (num_pages=%d)", pageID, db.Disk.NumPages())
	}

	data, meta, inBuf := db.BPM.PeekPageData(pageID)
	source := "buffer"
	if !inBuf {
		source = "disk"
		data = make([]byte, common.PAGE_SIZE)
		if err := db.Disk.ReadPage(pageID, data); err != nil {
			return nil, err
		}
	}

	sp := page.NewSlottedPage(data)
	hdr := sp.InspectHeader()
	res := &Result{
		Columns: []string{"section", "key", "value"},
		Message: fmt.Sprintf("page %d source=%s", pageID, source),
	}
	add := func(section, key, value string) {
		res.Rows = append(res.Rows, []table.Value{
			table.StringValue(section),
			table.StringValue(key),
			table.StringValue(value),
		})
	}

	add("meta", "page_id", fmt.Sprintf("%d", pageID))
	add("meta", "source", source)
	if inBuf {
		add("meta", "frame_id", fmt.Sprintf("%d", meta.FrameID))
		add("meta", "pin_count", fmt.Sprintf("%d", meta.PinCount))
		add("meta", "dirty", fmt.Sprintf("%v", meta.Dirty))
		add("meta", "frame_lsn", fmt.Sprintf("%d", meta.LSN))
	}
	add("header", "magic", hdr.Magic)
	add("header", "kind", hdr.Kind)
	add("header", "page_lsn", fmt.Sprintf("%d", hdr.LSN))
	add("header", "num_slots", fmt.Sprintf("%d", hdr.NumSlots))
	add("header", "free_start", fmt.Sprintf("%d", hdr.FreeStart))
	add("header", "free_end", fmt.Sprintf("%d", hdr.FreeEnd))
	add("header", "free_space", fmt.Sprintf("%d", hdr.FreeSpace))
	add("header", "needs_init", fmt.Sprintf("%v", hdr.NeedsInit))
	if hdr.Kind != "HEAP" && hdr.Magic != "none" {
		add("header", "note", "not a heap page — use SHOW BTREE … PAGE n for index pages")
	}
	if hdr.NextPage == common.InvalidPageID {
		add("header", "next_page", "none")
	} else {
		add("header", "next_page", fmt.Sprintf("%d", hdr.NextPage))
	}

	slots := sp.InspectSlots(pageID, 48)
	if n.Slot != nil {
		found := false
		for _, s := range slots {
			if s.Slot == *n.Slot {
				found = true
				add("slot", "rid", s.RID)
				add("slot", "slot_id", fmt.Sprintf("%d", s.Slot))
				add("slot", "offset", fmt.Sprintf("%d", s.Offset))
				if s.Deleted {
					add("slot", "length", "DELETED")
					add("record", "status", "tombstone")
				} else {
					add("slot", "length", fmt.Sprintf("%d", s.Length))
					add("record", "bytes", fmt.Sprintf("%d", s.Bytes))
					add("record", "hex", s.Hex)
				}
				break
			}
		}
		if !found {
			return nil, fmt.Errorf("slot %d not present on page %d (num_slots=%d)", *n.Slot, pageID, hdr.NumSlots)
		}
		return res, nil
	}

	for _, s := range slots {
		if s.Deleted {
			add("slot", s.RID, fmt.Sprintf("offset=%d DELETED", s.Offset))
		} else {
			add("slot", s.RID, fmt.Sprintf("offset=%d length=%d", s.Offset, s.Length))
			add("record", s.RID, s.Hex)
		}
	}
	return res, nil
}

func (db *DB) execShowBTree(n *parser.ShowBTreeStmt) (*Result, error) {
	idx, ok := db.Cat.GetIndex(n.Name)
	if !ok {
		return nil, fmt.Errorf("index %q not found", n.Name)
	}

	addRow := func(res *Result, section, key, value string) {
		res.Rows = append(res.Rows, []table.Value{
			table.StringValue(section),
			table.StringValue(key),
			table.StringValue(value),
		})
	}

	if n.PageID != nil {
		pid := common.PageID(*n.PageID)
		data, _, inBuf := db.BPM.PeekPageData(pid)
		source := "buffer"
		if !inBuf {
			source = "disk"
			data = make([]byte, common.PAGE_SIZE)
			if err := db.Disk.ReadPage(pid, data); err != nil {
				return nil, err
			}
		}
		nd := index.InspectNode(pid, data, 0)
		res := &Result{
			Columns: []string{"section", "key", "value"},
			Message: fmt.Sprintf("btree %s page %d source=%s", idx.Name, pid, source),
		}
		addRow(res, "meta", "index", idx.Name)
		addRow(res, "meta", "root_page", fmt.Sprintf("%d", idx.RootPage))
		addRow(res, "meta", "source", source)
		formatBTreeNode(addRow, res, nd)
		return res, nil
	}

	dump, err := index.InspectTree(db.BPM, idx.RootPage, idx.Unique)
	if err != nil {
		return nil, err
	}
	res := &Result{
		Columns: []string{"section", "key", "value"},
		Message: fmt.Sprintf("btree %s height=%d nodes=%d root=%d", idx.Name, dump.Height, len(dump.Nodes), dump.Root),
	}
	addRow(res, "meta", "index", idx.Name)
	addRow(res, "meta", "table_oid", fmt.Sprintf("%d", idx.TableOID))
	addRow(res, "meta", "column", idx.Column)
	addRow(res, "meta", "unique", fmt.Sprintf("%v", idx.Unique))
	addRow(res, "meta", "root_page", fmt.Sprintf("%d", dump.Root))
	addRow(res, "meta", "height", fmt.Sprintf("%d", dump.Height))
	addRow(res, "meta", "nodes", fmt.Sprintf("%d", len(dump.Nodes)))
	for _, nd := range dump.Nodes {
		formatBTreeNode(addRow, res, nd)
	}
	return res, nil
}

func formatBTreeNode(add func(*Result, string, string, string), res *Result, nd index.NodeDump) {
	kind := "BTREE_INTERNAL"
	if nd.Leaf {
		kind = "BTREE_LEAF"
	}
	summary := fmt.Sprintf("%s depth=%d level=%d keys=%d parent=%s",
		kind, nd.Depth, nd.Level, nd.NumKeys, pageOrNone(nd.Parent))
	if nd.Leaf {
		summary += fmt.Sprintf(" next=%s", pageOrNone(nd.NextLeaf))
	} else {
		summary += fmt.Sprintf(" leftmost=%s", pageOrNone(nd.Leftmost))
	}
	add(res, "node", fmt.Sprintf("page=%d", nd.PageID), summary)

	if !nd.Leaf {
		add(res, "child", fmt.Sprintf("page=%d", nd.PageID), fmt.Sprintf("leftmost → page %d", nd.Leftmost))
	}
	for _, e := range nd.Entries {
		if nd.Leaf {
			add(res, "entry", fmt.Sprintf("page=%d[%d]", nd.PageID, e.Pos),
				fmt.Sprintf("key=%s → rid=(%d,%d)", e.KeyPretty, e.RIDPage, e.RIDSlot))
		} else {
			add(res, "entry", fmt.Sprintf("page=%d[%d]", nd.PageID, e.Pos),
				fmt.Sprintf("key=%s → child page %d", e.KeyPretty, e.Child))
		}
	}
}

func pageOrNone(id common.PageID) string {
	if id == common.InvalidPageID {
		return "none"
	}
	return fmt.Sprintf("%d", id)
}

func (db *DB) execShowWAL(n *parser.ShowWALStmt) (*Result, error) {
	st := db.Log.Status()
	res := &Result{Columns: []string{"section", "key", "value"}}
	put := func(section, key, value string) {
		res.Rows = append(res.Rows, []table.Value{
			table.StringValue(section),
			table.StringValue(key),
			table.StringValue(value),
		})
	}
	put("status", "next_lsn", fmt.Sprintf("%d", st.NextLSN))
	put("status", "flushed_lsn", fmt.Sprintf("%d", st.FlushedLSN))
	put("status", "buffer_bytes", fmt.Sprintf("%d", st.BufferBytes))
	put("status", "flush_waiters", fmt.Sprintf("%d", st.FlushWaiters))
	put("status", "group_window", st.GroupWindow.String())
	if n.StatusOnly {
		res.Message = fmt.Sprintf("wal status next=%d flushed=%d", st.NextLSN, st.FlushedLSN)
		return res, nil
	}

	recs, err := db.Log.PeekAll()
	if err != nil {
		return nil, err
	}
	start := 0
	if n.Limit > 0 && len(recs) > n.Limit {
		start = len(recs) - n.Limit
	}
	shown := recs[start:]
	res.Message = fmt.Sprintf("wal records=%d showing=%d (from lsn offset %d)", len(recs), len(shown), start)
	put("meta", "total_records", fmt.Sprintf("%d", len(recs)))
	put("meta", "showing", fmt.Sprintf("%d", len(shown)))
	for _, r := range shown {
		put("record", fmt.Sprintf("lsn=%d", r.LSN), recovery.FormatRecord(r))
	}
	return res, nil
}

func (db *DB) execShowCheckpoint() (*Result, error) {
	res := &Result{Columns: []string{"section", "key", "value"}}
	put := func(section, key, value string) {
		res.Rows = append(res.Rows, []table.Value{
			table.StringValue(section),
			table.StringValue(key),
			table.StringValue(value),
		})
	}

	recs, err := db.Log.PeekAll()
	if err != nil {
		return nil, err
	}
	st := db.Log.Status()
	put("wal", "next_lsn", fmt.Sprintf("%d", st.NextLSN))
	put("wal", "flushed_lsn", fmt.Sprintf("%d", st.FlushedLSN))

	ck := recovery.FindLatestCheckpoint(recs)
	if ck == nil {
		put("checkpoint", "present", "false")
		res.Message = "no checkpoint record in WAL"
	} else {
		put("checkpoint", "present", "true")
		put("checkpoint", "lsn", fmt.Sprintf("%d", ck.LSN))
		put("checkpoint", "prev_lsn", fmt.Sprintf("%d", ck.PrevLSN))
		dpt := recovery.DecodeDPT(ck.Body)
		put("checkpoint", "dpt_entries", fmt.Sprintf("%d", len(dpt)))
		// Stable order for DPT rows.
		type kv struct {
			pid common.PageID
			lsn common.LSN
		}
		var entries []kv
		for pid, lsn := range dpt {
			entries = append(entries, kv{pid, lsn})
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].pid < entries[j].pid })
		for _, e := range entries {
			put("dpt", fmt.Sprintf("page=%d", e.pid), fmt.Sprintf("rec_lsn=%d", e.lsn))
		}
		res.Message = fmt.Sprintf("checkpoint lsn=%d dpt=%d live_dirty=%d", ck.LSN, len(dpt), len(db.BPM.SnapshotDirtyPages()))
	}

	live := db.BPM.SnapshotDirtyPages()
	put("live_dpt", "dirty_pages", fmt.Sprintf("%d", len(live)))
	type kv struct {
		pid common.PageID
		lsn common.LSN
	}
	var liveEntries []kv
	for pid, lsn := range live {
		liveEntries = append(liveEntries, kv{pid, lsn})
	}
	sort.Slice(liveEntries, func(i, j int) bool { return liveEntries[i].pid < liveEntries[j].pid })
	for _, e := range liveEntries {
		put("live_dpt", fmt.Sprintf("page=%d", e.pid), fmt.Sprintf("page_lsn=%d", e.lsn))
	}
	return res, nil
}
