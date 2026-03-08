package storage

import (
	"sync"

	"github.com/yutiansut/alpha-market-service/pkg/model"
)

// TickRingBuffer is a per-symbol circular buffer for recent ticks.
type TickRingBuffer struct {
	mu       sync.RWMutex
	slots    []model.Tick
	capacity int
	head     int // next write position
	size     int
	dtIndex  map[int64]int // datetime → slot index
}

func NewTickRingBuffer(capacity int) *TickRingBuffer {
	return &TickRingBuffer{
		slots:    make([]model.Tick, capacity),
		capacity: capacity,
		dtIndex:  make(map[int64]int, capacity),
	}
}

func (rb *TickRingBuffer) Append(t model.Tick) {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	if rb.size == rb.capacity {
		oldest := rb.slots[(rb.head-rb.size+rb.capacity)%rb.capacity]
		delete(rb.dtIndex, oldest.Datetime)
	} else {
		rb.size++
	}

	rb.slots[rb.head] = t
	rb.dtIndex[t.Datetime] = rb.head
	rb.head = (rb.head + 1) % rb.capacity
}

// Latest returns up to n most recent ticks in chronological order.
func (rb *TickRingBuffer) Latest(n int) []model.Tick {
	rb.mu.RLock()
	defer rb.mu.RUnlock()

	if n > rb.size {
		n = rb.size
	}
	if n == 0 {
		return nil
	}

	result := make([]model.Tick, n)
	start := (rb.head - n + rb.capacity) % rb.capacity
	for i := 0; i < n; i++ {
		result[i] = rb.slots[(start+i)%rb.capacity]
	}
	return result
}

// Size returns the current number of ticks in the buffer.
func (rb *TickRingBuffer) Size() int {
	rb.mu.RLock()
	defer rb.mu.RUnlock()
	return rb.size
}

// GetByDatetime returns a tick by its datetime, if still in the buffer.
func (rb *TickRingBuffer) GetByDatetime(dt int64) (model.Tick, bool) {
	rb.mu.RLock()
	defer rb.mu.RUnlock()

	idx, ok := rb.dtIndex[dt]
	if !ok {
		return model.Tick{}, false
	}
	return rb.slots[idx], true
}

// TickRingBufferManager manages per-symbol ring buffers.
type TickRingBufferManager struct {
	mu       sync.RWMutex
	buffers  map[string]*TickRingBuffer
	capacity int
}

func NewTickRingBufferManager(capacity int) *TickRingBufferManager {
	return &TickRingBufferManager{
		buffers:  make(map[string]*TickRingBuffer),
		capacity: capacity,
	}
}

func (m *TickRingBufferManager) GetOrCreate(symbol string) *TickRingBuffer {
	m.mu.RLock()
	buf, ok := m.buffers[symbol]
	m.mu.RUnlock()
	if ok {
		return buf
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if buf, ok = m.buffers[symbol]; ok {
		return buf
	}
	buf = NewTickRingBuffer(m.capacity)
	m.buffers[symbol] = buf
	return buf
}

func (m *TickRingBufferManager) Get(symbol string) *TickRingBuffer {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.buffers[symbol]
}
