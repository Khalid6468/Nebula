package buffer

import (
	"errors"
	"fmt"
	"sync"

	"github.com/Khalid6468/nebulastore/internal/common"
	"github.com/Khalid6468/nebulastore/internal/disk"
	"github.com/Khalid6468/nebulastore/internal/observe"
)

var (
	ErrNoFrame       = errors.New("buffer: no frame available for eviction")
	ErrPageNotInPool = errors.New("buffer: page not in buffer pool")
)

// Page is an in-memory frame holding one disk page.
type Page struct {
	ID       common.PageID
	Data     []byte
	PinCount int32
	IsDirty  bool
	LSN      common.LSN
	mu       sync.RWMutex
}

func (p *Page) WLatch()   { p.mu.Lock() }
func (p *Page) WUnlatch() { p.mu.Unlock() }
func (p *Page) RLatch()   { p.mu.RLock() }
func (p *Page) RUnlatch() { p.mu.RUnlock() }

// BufferPoolManager caches pages in fixed frames.
type BufferPoolManager struct {
	mu        sync.Mutex
	poolSize  int
	pages     []*Page
	pageTable map[common.PageID]common.FrameID
	freeList  []common.FrameID
	replacer  *ClockReplacer
	disk      *disk.DiskManager
	obs       observe.Publisher
	// Optional flush guard for WAL rule (set later by recovery layer).
	FlushGuard func(pageLSN common.LSN) error
}

func NewBufferPoolManager(poolSize int, dm *disk.DiskManager) *BufferPoolManager {
	return NewBufferPoolManagerWithObserve(poolSize, dm, observe.Nop{})
}

func NewBufferPoolManagerWithObserve(poolSize int, dm *disk.DiskManager, obs observe.Publisher) *BufferPoolManager {
	if obs == nil {
		obs = observe.Nop{}
	}
	pages := make([]*Page, poolSize)
	free := make([]common.FrameID, poolSize)
	for i := 0; i < poolSize; i++ {
		pages[i] = &Page{
			ID:   common.InvalidPageID,
			Data: make([]byte, common.PAGE_SIZE),
		}
		free[i] = common.FrameID(i)
	}
	return &BufferPoolManager{
		poolSize:  poolSize,
		pages:     pages,
		pageTable: make(map[common.PageID]common.FrameID),
		freeList:  free,
		replacer:  NewClockReplacer(poolSize),
		disk:      dm,
		obs:       obs,
	}
}

// Publisher returns the observability sink (for index/txn layers).
func (bpm *BufferPoolManager) Publisher() observe.Publisher {
	if bpm.obs == nil {
		return observe.Nop{}
	}
	return bpm.obs
}

func (bpm *BufferPoolManager) FetchPage(pageID common.PageID) (*Page, error) {
	bpm.mu.Lock()
	defer bpm.mu.Unlock()
	if pageID == common.InvalidPageID {
		return nil, disk.ErrInvalidPageID
	}
	if fid, ok := bpm.pageTable[pageID]; ok {
		page := bpm.pages[fid]
		page.PinCount++
		bpm.replacer.Pin(fid)
		bpm.obs.Inc("bpm_hits", 1)
		if bpm.obs.Enabled(observe.KindBPMFetchHit) {
			bpm.obs.Emit(observe.Event{Kind: observe.KindBPMFetchHit, PageID: uint32(pageID), FrameID: uint32(fid), Hit: true})
		}
		return page, nil
	}
	fid, err := bpm.getVictimFrame()
	if err != nil {
		return nil, err
	}
	page := bpm.pages[fid]
	if err := bpm.evictIfNeeded(fid, page); err != nil {
		return nil, err
	}
	if err := bpm.disk.ReadPage(pageID, page.Data); err != nil {
		return nil, err
	}
	page.ID = pageID
	page.PinCount = 1
	page.IsDirty = false
	page.LSN = common.InvalidLSN
	bpm.pageTable[pageID] = fid
	bpm.replacer.Pin(fid)
	bpm.obs.Inc("bpm_misses", 1)
	if bpm.obs.Enabled(observe.KindBPMFetchMiss) {
		bpm.obs.Emit(observe.Event{Kind: observe.KindBPMFetchMiss, PageID: uint32(pageID), FrameID: uint32(fid)})
	}
	return page, nil
}

func (bpm *BufferPoolManager) NewPage() (*Page, error) {
	bpm.mu.Lock()
	defer bpm.mu.Unlock()
	fid, err := bpm.getVictimFrame()
	if err != nil {
		return nil, err
	}
	page := bpm.pages[fid]
	if err := bpm.evictIfNeeded(fid, page); err != nil {
		return nil, err
	}
	pageID, err := bpm.disk.AllocatePage()
	if err != nil {
		return nil, err
	}
	for i := range page.Data {
		page.Data[i] = 0
	}
	page.ID = pageID
	page.PinCount = 1
	page.IsDirty = true
	page.LSN = common.InvalidLSN
	bpm.pageTable[pageID] = fid
	bpm.replacer.Pin(fid)
	bpm.obs.Inc("bpm_news", 1)
	if bpm.obs.Enabled(observe.KindBPMNew) {
		bpm.obs.Emit(observe.Event{Kind: observe.KindBPMNew, PageID: uint32(pageID), FrameID: uint32(fid)})
	}
	return page, nil
}

func (bpm *BufferPoolManager) UnpinPage(pageID common.PageID, isDirty bool) error {
	bpm.mu.Lock()
	defer bpm.mu.Unlock()
	fid, ok := bpm.pageTable[pageID]
	if !ok {
		return ErrPageNotInPool
	}
	page := bpm.pages[fid]
	if isDirty {
		page.IsDirty = true
	}
	if page.PinCount <= 0 {
		return fmt.Errorf("buffer: unpin of page %d with pin count 0", pageID)
	}
	page.PinCount--
	if page.PinCount == 0 {
		bpm.replacer.Unpin(fid)
	}
	bpm.obs.Inc("bpm_unpins", 1)
	if bpm.obs.Enabled(observe.KindBPMUnpin) {
		bpm.obs.Emit(observe.Event{Kind: observe.KindBPMUnpin, PageID: uint32(pageID), FrameID: uint32(fid), Dirty: isDirty || page.IsDirty})
	}
	return nil
}

func (bpm *BufferPoolManager) FlushPage(pageID common.PageID) error {
	bpm.mu.Lock()
	defer bpm.mu.Unlock()
	fid, ok := bpm.pageTable[pageID]
	if !ok {
		return ErrPageNotInPool
	}
	return bpm.flushFrame(fid, bpm.pages[fid])
}

func (bpm *BufferPoolManager) FlushAll() error {
	bpm.mu.Lock()
	defer bpm.mu.Unlock()
	for pageID, fid := range bpm.pageTable {
		_ = pageID
		if err := bpm.flushFrame(fid, bpm.pages[fid]); err != nil {
			return err
		}
	}
	return bpm.disk.Sync()
}

// Disk returns the underlying disk manager (for header/bootstrap I/O).
func (bpm *BufferPoolManager) Disk() *disk.DiskManager {
	return bpm.disk
}

func (bpm *BufferPoolManager) DeletePage(pageID common.PageID) error {
	bpm.mu.Lock()
	defer bpm.mu.Unlock()
	fid, ok := bpm.pageTable[pageID]
	if ok {
		page := bpm.pages[fid]
		if page.PinCount > 0 {
			return fmt.Errorf("buffer: cannot delete pinned page %d", pageID)
		}
		delete(bpm.pageTable, pageID)
		page.ID = common.InvalidPageID
		page.IsDirty = false
		page.PinCount = 0
		bpm.freeList = append(bpm.freeList, fid)
	}
	return bpm.disk.DeallocatePage(pageID)
}

func (bpm *BufferPoolManager) getVictimFrame() (common.FrameID, error) {
	if len(bpm.freeList) > 0 {
		fid := bpm.freeList[len(bpm.freeList)-1]
		bpm.freeList = bpm.freeList[:len(bpm.freeList)-1]
		return fid, nil
	}
	fid, ok := bpm.replacer.Victim()
	if !ok {
		return 0, ErrNoFrame
	}
	return fid, nil
}

func (bpm *BufferPoolManager) evictIfNeeded(fid common.FrameID, page *Page) error {
	if page.ID == common.InvalidPageID {
		return nil
	}
	evicted := page.ID
	dirty := page.IsDirty
	if page.IsDirty {
		if err := bpm.flushFrame(fid, page); err != nil {
			return err
		}
	}
	delete(bpm.pageTable, page.ID)
	page.ID = common.InvalidPageID
	page.PinCount = 0
	page.IsDirty = false
	bpm.obs.Inc("bpm_evicts", 1)
	if bpm.obs.Enabled(observe.KindBPMEvict) {
		bpm.obs.Emit(observe.Event{Kind: observe.KindBPMEvict, PageID: uint32(evicted), FrameID: uint32(fid), Dirty: dirty})
	}
	return nil
}

func (bpm *BufferPoolManager) flushFrame(fid common.FrameID, page *Page) error {
	_ = fid
	if page.ID == common.InvalidPageID || !page.IsDirty {
		return nil
	}
	if bpm.FlushGuard != nil {
		if err := bpm.FlushGuard(page.LSN); err != nil {
			return err
		}
	}
	if err := bpm.disk.WritePage(page.ID, page.Data); err != nil {
		return err
	}
	page.IsDirty = false
	bpm.obs.Inc("bpm_flushes", 1)
	if bpm.obs.Enabled(observe.KindBPMFlush) {
		bpm.obs.Emit(observe.Event{Kind: observe.KindBPMFlush, PageID: uint32(page.ID), FrameID: uint32(fid)})
	}
	return nil
}

// FrameSnapshot is one buffer-pool frame for introspection.
type FrameSnapshot struct {
	FrameID  common.FrameID
	PageID   common.PageID
	PinCount int32
	Dirty    bool
	LSN      common.LSN
	Free     bool // true if frame not holding a page
	ClockIn  bool
	ClockPin bool
	ClockRef bool
}

// PageTableEntry is one page-table mapping.
type PageTableEntry struct {
	PageID  common.PageID
	FrameID common.FrameID
}

// SnapshotFrames returns a copy of every frame's metadata (+ clock bits).
func (bpm *BufferPoolManager) SnapshotFrames() (poolSize int, freeCount int, clockHand int, frames []FrameSnapshot) {
	bpm.mu.Lock()
	defer bpm.mu.Unlock()
	hand, clock := bpm.replacer.Snapshot()
	frames = make([]FrameSnapshot, bpm.poolSize)
	for i := 0; i < bpm.poolSize; i++ {
		p := bpm.pages[i]
		fs := FrameSnapshot{
			FrameID:  common.FrameID(i),
			PageID:   p.ID,
			PinCount: p.PinCount,
			Dirty:    p.IsDirty,
			LSN:      p.LSN,
			Free:     p.ID == common.InvalidPageID,
			ClockIn:  clock[i].InUse,
			ClockPin: clock[i].Pinned,
			ClockRef: clock[i].Ref,
		}
		frames[i] = fs
	}
	return bpm.poolSize, len(bpm.freeList), hand, frames
}

// SnapshotPageTable returns page_id → frame_id mappings (sorted by page id).
func (bpm *BufferPoolManager) SnapshotPageTable() []PageTableEntry {
	bpm.mu.Lock()
	defer bpm.mu.Unlock()
	out := make([]PageTableEntry, 0, len(bpm.pageTable))
	for pid, fid := range bpm.pageTable {
		out = append(out, PageTableEntry{PageID: pid, FrameID: fid})
	}
	// insertion order is random; caller may sort
	return out
}

// SnapshotDirtyPages returns page_id → page LSN for dirty buffered frames (live DPT).
func (bpm *BufferPoolManager) SnapshotDirtyPages() map[common.PageID]common.LSN {
	bpm.mu.Lock()
	defer bpm.mu.Unlock()
	out := make(map[common.PageID]common.LSN)
	for _, p := range bpm.pages {
		if p.ID != common.InvalidPageID && p.IsDirty {
			out[p.ID] = p.LSN
		}
	}
	return out
}

// PeekPageData copies a page's bytes if it is currently buffered (does not pin).
// ok=false if the page is not in the pool.
func (bpm *BufferPoolManager) PeekPageData(pageID common.PageID) (data []byte, meta FrameSnapshot, ok bool) {
	bpm.mu.Lock()
	defer bpm.mu.Unlock()
	fid, found := bpm.pageTable[pageID]
	if !found {
		return nil, FrameSnapshot{}, false
	}
	p := bpm.pages[fid]
	data = make([]byte, len(p.Data))
	copy(data, p.Data)
	meta = FrameSnapshot{
		FrameID:  fid,
		PageID:   p.ID,
		PinCount: p.PinCount,
		Dirty:    p.IsDirty,
		LSN:      p.LSN,
	}
	return data, meta, true
}

