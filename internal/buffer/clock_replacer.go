package buffer

import (
	"sync"

	"github.com/Khalid6468/nebulastore/internal/common"
)

// ClockReplacer implements the clock (second-chance) replacement policy.
type ClockReplacer struct {
	mu       sync.Mutex
	capacity int
	ref      []bool
	pinned   []bool
	hand     int
	size     int // frames currently tracked (unpinned candidates + pinned slots that exist)
	inUse    []bool
}

func NewClockReplacer(capacity int) *ClockReplacer {
	return &ClockReplacer{
		capacity: capacity,
		ref:      make([]bool, capacity),
		pinned:   make([]bool, capacity),
		inUse:    make([]bool, capacity),
	}
}

// Unpin marks a frame as eligible for eviction and sets its reference bit.
func (c *ClockReplacer) Unpin(frameID common.FrameID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	idx := int(frameID)
	if idx < 0 || idx >= c.capacity {
		return
	}
	if !c.inUse[idx] {
		c.inUse[idx] = true
		c.size++
	}
	c.pinned[idx] = false
	c.ref[idx] = true
}

// Pin removes a frame from eviction candidates.
func (c *ClockReplacer) Pin(frameID common.FrameID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	idx := int(frameID)
	if idx < 0 || idx >= c.capacity {
		return
	}
	if !c.inUse[idx] {
		c.inUse[idx] = true
		c.size++
	}
	c.pinned[idx] = true
}

// Victim selects a frame to evict. Returns false if none available.
func (c *ClockReplacer) Victim() (common.FrameID, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.size == 0 {
		return 0, false
	}
	examined := 0
	for examined < c.capacity*2 {
		idx := c.hand
		c.hand = (c.hand + 1) % c.capacity
		examined++
		if !c.inUse[idx] || c.pinned[idx] {
			continue
		}
		if c.ref[idx] {
			c.ref[idx] = false
			continue
		}
		return common.FrameID(idx), true
	}
	return 0, false
}

// Size returns how many frames are tracked.
func (c *ClockReplacer) Size() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.size
}

// FrameClockInfo is clock state for one frame.
type FrameClockInfo struct {
	InUse  bool
	Pinned bool
	Ref    bool
}

// Snapshot returns clock hand and per-frame flags (copy).
func (c *ClockReplacer) Snapshot() (hand int, frames []FrameClockInfo) {
	c.mu.Lock()
	defer c.mu.Unlock()
	frames = make([]FrameClockInfo, c.capacity)
	for i := 0; i < c.capacity; i++ {
		frames[i] = FrameClockInfo{InUse: c.inUse[i], Pinned: c.pinned[i], Ref: c.ref[i]}
	}
	return c.hand, frames
}

