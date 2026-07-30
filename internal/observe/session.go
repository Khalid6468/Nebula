package observe

import (
	"sync"
	"sync/atomic"
	"time"
)

// Publisher is the narrow interface passed into storage layers (avoids import cycles).
type Publisher interface {
	Enabled(kind Kind) bool
	Emit(ev Event)
	Inc(name string, delta int64)
}

// Nop is a no-op publisher.
type Nop struct{}

func (Nop) Enabled(Kind) bool      { return false }
func (Nop) Emit(Event)             {}
func (Nop) Inc(string, int64)      {}

// Counters holds cheap always-on aggregates.
type Counters struct {
	m sync.Map // string -> *int64
}

func (c *Counters) Inc(name string, delta int64) {
	v, _ := c.m.LoadOrStore(name, new(int64))
	atomic.AddInt64(v.(*int64), delta)
}

func (c *Counters) Get(name string) int64 {
	v, ok := c.m.Load(name)
	if !ok {
		return 0
	}
	return atomic.LoadInt64(v.(*int64))
}

func (c *Counters) Snapshot() map[string]int64 {
	out := make(map[string]int64)
	c.m.Range(func(k, v any) bool {
		out[k.(string)] = atomic.LoadInt64(v.(*int64))
		return true
	})
	return out
}

const defaultRingSize = 10000

// Session is per-connection observability state (trace level + ring + counters).
type Session struct {
	mu       sync.Mutex
	level    Level
	ring     []Event
	ringPos  int
	ringFull bool
	ringCap  int
	stmtID   uint64
	txnID    uint64
	dbName   string
	Counters Counters
}

func NewSession() *Session {
	return &Session{
		level:   LevelOff,
		ring:    make([]Event, defaultRingSize),
		ringCap: defaultRingSize,
	}
}

func (s *Session) SetDB(name string) {
	s.mu.Lock()
	s.dbName = name
	s.mu.Unlock()
}

func (s *Session) SetLevel(l Level) {
	s.mu.Lock()
	s.level = l
	s.mu.Unlock()
}

func (s *Session) Level() Level {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.level
}

func (s *Session) BeginStmt() uint64 {
	id := atomic.AddUint64(&s.stmtID, 1)
	return id
}

func (s *Session) SetTxn(id uint64) {
	atomic.StoreUint64(&s.txnID, id)
}

func (s *Session) Enabled(kind Kind) bool {
	s.mu.Lock()
	lvl := s.level
	s.mu.Unlock()
	return lvl >= kind.MinLevel()
}

func (s *Session) Emit(ev Event) {
	// Counters always updated by callers via Inc; Emit is for the ring.
	if !s.Enabled(ev.Kind) {
		return
	}
	if ev.Ts.IsZero() {
		ev.Ts = time.Now()
	}
	s.mu.Lock()
	if ev.DB == "" {
		ev.DB = s.dbName
	}
	if ev.StmtID == 0 {
		ev.StmtID = s.stmtID
	}
	if ev.TxnID == 0 {
		ev.TxnID = atomic.LoadUint64(&s.txnID)
	}
	s.ring[s.ringPos] = ev
	s.ringPos = (s.ringPos + 1) % s.ringCap
	if s.ringPos == 0 {
		s.ringFull = true
	}
	s.mu.Unlock()
}

func (s *Session) Inc(name string, delta int64) {
	s.Counters.Inc(name, delta)
}

// Trace returns a copy of events in chronological order.
func (s *Session) Trace() []Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.ringFull && s.ringPos == 0 {
		return nil
	}
	var out []Event
	if !s.ringFull {
		out = make([]Event, s.ringPos)
		copy(out, s.ring[:s.ringPos])
		return out
	}
	out = make([]Event, s.ringCap)
	copy(out, s.ring[s.ringPos:])
	copy(out[s.ringCap-s.ringPos:], s.ring[:s.ringPos])
	return out
}

func (s *Session) ClearTrace() {
	s.mu.Lock()
	s.ringPos = 0
	s.ringFull = false
	for i := range s.ring {
		s.ring[i] = Event{}
	}
	s.mu.Unlock()
}

// SnapshotCounters returns a copy of counter values.
func (s *Session) SnapshotCounters() map[string]int64 {
	return s.Counters.Snapshot()
}
