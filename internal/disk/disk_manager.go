package disk

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/Khalid6468/nebulastore/internal/common"
	"github.com/Khalid6468/nebulastore/internal/observe"
)

var (
	ErrInvalidPageID  = errors.New("disk: invalid page id")
	ErrInvalidBuffer  = errors.New("disk: buffer must be exactly PAGE_SIZE bytes")
	ErrClosed         = errors.New("disk: manager is closed")
	ErrPageOutOfRange = errors.New("disk: page id out of range")
)

// DiskManager maps PageIDs to byte offsets in a single database file.
// WritePage does not fsync; call Sync for durability.
type DiskManager struct {
	mu       sync.Mutex
	file     *os.File
	path     string
	numPages uint32 // number of page slots in the file (includes page 0)
	nextID   common.PageID
	freeList []common.PageID
	closed   bool
	obs      observe.Publisher
}

// Open creates or opens the database file at path.
func Open(path string) (*DiskManager, error) {
	return OpenWithObserve(path, observe.Nop{})
}

func OpenWithObserve(path string, obs observe.Publisher) (*DiskManager, error) {
	if obs == nil {
		obs = observe.Nop{}
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, fmt.Errorf("disk: open %s: %w", path, err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("disk: stat: %w", err)
	}
	size := info.Size()
	if size%int64(common.PAGE_SIZE) != 0 {
		_ = f.Close()
		return nil, fmt.Errorf("disk: file size %d is not a multiple of PAGE_SIZE", size)
	}
	numPages := uint32(size / int64(common.PAGE_SIZE))
	nextID := common.PageID(1)
	if numPages > 1 {
		nextID = common.PageID(numPages)
	} else if numPages == 1 {
		nextID = 1
	}
	dm := &DiskManager{
		file:     f,
		path:     path,
		numPages: numPages,
		nextID:   nextID,
		freeList: nil,
		obs:      obs,
	}
	if err := dm.ensureHeaderSlot(); err != nil {
		_ = f.Close()
		return nil, err
	}
	if err := dm.loadFreeList(); err != nil {
		_ = f.Close()
		return nil, err
	}
	return dm, nil
}

// ensureHeaderSlot makes sure page-0 exists so PageID 1 maps to offset PAGE_SIZE.
func (dm *DiskManager) ensureHeaderSlot() error {
	if dm.numPages >= 1 {
		return nil
	}
	zeros := make([]byte, common.PAGE_SIZE)
	if _, err := dm.file.WriteAt(zeros, 0); err != nil {
		return fmt.Errorf("disk: init header slot: %w", err)
	}
	dm.numPages = 1
	dm.nextID = 1
	return dm.persistFreeListLocked()
}

const freeListMagic uint32 = 0x4E42534C // "NBSL"

// Free list occupies bytes [0, freeListRegion) of page 0.
// Bytes [freeListRegion, PAGE_SIZE) are reserved for catalog bootstrap metadata.
const freeListRegion = 2048

// Free list is stored in page 0 after an 8-byte header:
// magic(4) + count(4) + PageID(4)*count
func (dm *DiskManager) loadFreeList() error {
	if dm.numPages < 1 {
		return nil
	}
	buf := make([]byte, common.PAGE_SIZE)
	if _, err := dm.file.ReadAt(buf, 0); err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("disk: read freelist: %w", err)
	}
	magic := binary.LittleEndian.Uint32(buf[0:4])
	if magic != freeListMagic {
		return nil
	}
	count := binary.LittleEndian.Uint32(buf[4:8])
	max := (freeListRegion - 8) / 4
	if count > uint32(max) {
		return fmt.Errorf("disk: freelist count %d exceeds capacity", count)
	}
	dm.freeList = make([]common.PageID, 0, count)
	for i := uint32(0); i < count; i++ {
		off := 8 + i*4
		id := common.PageID(binary.LittleEndian.Uint32(buf[off : off+4]))
		if id == common.InvalidPageID {
			continue
		}
		dm.freeList = append(dm.freeList, id)
	}
	return nil
}

func (dm *DiskManager) persistFreeListLocked() error {
	buf := make([]byte, common.PAGE_SIZE)
	_, _ = dm.file.ReadAt(buf, 0) // preserve catalog bootstrap region
	max := (freeListRegion - 8) / 4
	if len(dm.freeList) > max {
		return fmt.Errorf("disk: freelist overflow")
	}
	binary.LittleEndian.PutUint32(buf[0:4], freeListMagic)
	binary.LittleEndian.PutUint32(buf[4:8], uint32(len(dm.freeList)))
	for i := 8; i < freeListRegion; i++ {
		buf[i] = 0
	}
	for i, id := range dm.freeList {
		off := 8 + i*4
		binary.LittleEndian.PutUint32(buf[off:off+4], uint32(id))
	}
	if _, err := dm.file.WriteAt(buf, 0); err != nil {
		return fmt.Errorf("disk: write freelist: %w", err)
	}
	return nil
}

func (dm *DiskManager) ReadPage(pageID common.PageID, data []byte) error {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	if dm.closed {
		return ErrClosed
	}
	if pageID == common.InvalidPageID {
		return ErrInvalidPageID
	}
	if len(data) != common.PAGE_SIZE {
		return ErrInvalidBuffer
	}
	if uint32(pageID) >= dm.numPages {
		return ErrPageOutOfRange
	}
	offset := int64(pageID) * int64(common.PAGE_SIZE)
	n, err := dm.file.ReadAt(data, offset)
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("disk: read page %d: %w", pageID, err)
	}
	if n != common.PAGE_SIZE {
		// Partial read: zero-fill remainder (sparse / freshly allocated).
		for i := n; i < common.PAGE_SIZE; i++ {
			data[i] = 0
		}
	}
	dm.obs.Inc("disk_reads", 1)
	if dm.obs.Enabled(observe.KindDiskRead) {
		dm.obs.Emit(observe.Event{Kind: observe.KindDiskRead, PageID: uint32(pageID)})
	}
	return nil
}

func (dm *DiskManager) WritePage(pageID common.PageID, data []byte) error {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	if dm.closed {
		return ErrClosed
	}
	if pageID == common.InvalidPageID {
		return ErrInvalidPageID
	}
	if len(data) != common.PAGE_SIZE {
		return ErrInvalidBuffer
	}
	if uint32(pageID) >= dm.numPages {
		return ErrPageOutOfRange
	}
	offset := int64(pageID) * int64(common.PAGE_SIZE)
	if _, err := dm.file.WriteAt(data, offset); err != nil {
		return fmt.Errorf("disk: write page %d: %w", pageID, err)
	}
	dm.obs.Inc("disk_writes", 1)
	if dm.obs.Enabled(observe.KindDiskWrite) {
		dm.obs.Emit(observe.Event{Kind: observe.KindDiskWrite, PageID: uint32(pageID)})
	}
	return nil
}

func (dm *DiskManager) AllocatePage() (common.PageID, error) {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	if dm.closed {
		return common.InvalidPageID, ErrClosed
	}
	if len(dm.freeList) > 0 {
		id := dm.freeList[len(dm.freeList)-1]
		dm.freeList = dm.freeList[:len(dm.freeList)-1]
		if err := dm.persistFreeListLocked(); err != nil {
			dm.freeList = append(dm.freeList, id)
			return common.InvalidPageID, err
		}
		dm.obs.Inc("disk_allocs", 1)
		if dm.obs.Enabled(observe.KindDiskAlloc) {
			dm.obs.Emit(observe.Event{Kind: observe.KindDiskAlloc, PageID: uint32(id)})
		}
		return id, nil
	}
	id := dm.nextID
	if id == common.InvalidPageID {
		id = 1
	}
	needSlots := uint32(id) + 1
	if needSlots > dm.numPages {
		zeros := make([]byte, common.PAGE_SIZE)
		for p := dm.numPages; p < needSlots; p++ {
			off := int64(p) * int64(common.PAGE_SIZE)
			if _, err := dm.file.WriteAt(zeros, off); err != nil {
				return common.InvalidPageID, fmt.Errorf("disk: grow for page %d: %w", id, err)
			}
		}
		dm.numPages = needSlots
	}
	dm.nextID = id + 1
	dm.obs.Inc("disk_allocs", 1)
	if dm.obs.Enabled(observe.KindDiskAlloc) {
		dm.obs.Emit(observe.Event{Kind: observe.KindDiskAlloc, PageID: uint32(id)})
	}
	return id, nil
}

func (dm *DiskManager) DeallocatePage(pageID common.PageID) error {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	if dm.closed {
		return ErrClosed
	}
	if pageID == common.InvalidPageID {
		return ErrInvalidPageID
	}
	if uint32(pageID) >= dm.numPages {
		return ErrPageOutOfRange
	}
	for _, id := range dm.freeList {
		if id == pageID {
			return fmt.Errorf("disk: page %d already free", pageID)
		}
	}
	dm.freeList = append(dm.freeList, pageID)
	return dm.persistFreeListLocked()
}

func (dm *DiskManager) Sync() error {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	if dm.closed {
		return ErrClosed
	}
	if err := dm.file.Sync(); err != nil {
		return fmt.Errorf("disk: sync: %w", err)
	}
	dm.obs.Inc("disk_syncs", 1)
	if dm.obs.Enabled(observe.KindDiskSync) {
		dm.obs.Emit(observe.Event{Kind: observe.KindDiskSync})
	}
	return nil
}

func (dm *DiskManager) Close() error {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	if dm.closed {
		return nil
	}
	dm.closed = true
	return dm.file.Close()
}

func (dm *DiskManager) NumPages() uint32 {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	return dm.numPages
}

func (dm *DiskManager) Path() string {
	return dm.path
}

// ReadHeaderPage reads page 0 (freelist / bootstrap header). Not a normal data page.
func (dm *DiskManager) ReadHeaderPage(data []byte) error {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	if dm.closed {
		return ErrClosed
	}
	if len(data) != common.PAGE_SIZE {
		return ErrInvalidBuffer
	}
	if dm.numPages < 1 {
		for i := range data {
			data[i] = 0
		}
		return nil
	}
	n, err := dm.file.ReadAt(data, 0)
	if err != nil && n == 0 {
		return fmt.Errorf("disk: read header: %w", err)
	}
	for i := n; i < common.PAGE_SIZE; i++ {
		data[i] = 0
	}
	return nil
}

// WriteHeaderPage writes page 0 (freelist / bootstrap header).
func (dm *DiskManager) WriteHeaderPage(data []byte) error {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	if dm.closed {
		return ErrClosed
	}
	if len(data) != common.PAGE_SIZE {
		return ErrInvalidBuffer
	}
	if dm.numPages < 1 {
		return fmt.Errorf("disk: header slot missing")
	}
	if _, err := dm.file.WriteAt(data, 0); err != nil {
		return fmt.Errorf("disk: write header: %w", err)
	}
	return nil
}
