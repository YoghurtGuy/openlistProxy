package cache

import (
	"bytes"
	"container/list"
	"fmt"
	"io"
	"sync"
	"time"
)

type memChunkHandle struct {
	r    *bytes.Reader
	size int64
}

// NewBytesHandle wraps an immutable byte slice as a ChunkHandle.
func NewBytesHandle(data []byte) ChunkHandle {
	return &memChunkHandle{
		r:    bytes.NewReader(data),
		size: int64(len(data)),
	}
}

func (h *memChunkHandle) ReadAt(p []byte, off int64) (int, error) {
	return h.r.ReadAt(p, off)
}

func (h *memChunkHandle) Close() error {
	return nil
}

func (h *memChunkHandle) Size() int64 {
	return h.size
}

type memEntry struct {
	key       ChunkKey
	data      []byte
	size      int64
	expiresAt time.Time
}

// MemoryCache is a thread-safe in-memory LRU chunk store with optional TTL expiration.
type MemoryCache struct {
	mu           sync.Mutex
	lru          *list.List
	entries      map[ChunkKey]*list.Element
	maxBytes     int64
	currentBytes int64
	ttl          time.Duration
	evictions    int64

	stopCh    chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
}

// NewMemoryCache creates an in-memory LRU ChunkStore.
func NewMemoryCache(maxBytes int64, ttl, sweepInterval time.Duration) *MemoryCache {
	mc := &MemoryCache{
		lru:      list.New(),
		entries:  make(map[ChunkKey]*list.Element),
		maxBytes: maxBytes,
		ttl:      ttl,
		stopCh:   make(chan struct{}),
	}
	if ttl > 0 && sweepInterval > 0 {
		mc.wg.Add(1)
		go mc.sweepLoop(sweepInterval)
	}
	return mc
}

// MaxBytes returns the configured memory capacity limit.
func (m *MemoryCache) MaxBytes() int64 {
	return m.maxBytes
}

func (m *MemoryCache) sweepLoop(interval time.Duration) {
	defer m.wg.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-m.stopCh:
			return
		case <-ticker.C:
			m.purgeExpired(time.Now())
		}
	}
}

func (m *MemoryCache) purgeExpired(now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for el := m.lru.Back(); el != nil; {
		prev := el.Prev()
		e := el.Value.(*memEntry)
		if !e.expiresAt.IsZero() && now.After(e.expiresAt) {
			m.removeElement(el, false)
		}
		el = prev
	}
}

func (m *MemoryCache) removeElement(el *list.Element, countEviction bool) {
	e := el.Value.(*memEntry)
	m.lru.Remove(el)
	delete(m.entries, e.key)
	m.currentBytes -= e.size
	if countEviction {
		m.evictions++
	}
}

func (m *MemoryCache) Get(key ChunkKey) (ChunkHandle, bool) {
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()

	el, ok := m.entries[key]
	if !ok {
		return nil, false
	}
	e := el.Value.(*memEntry)
	if !e.expiresAt.IsZero() && now.After(e.expiresAt) {
		m.removeElement(el, false)
		return nil, false
	}
	m.lru.MoveToFront(el)
	return &memChunkHandle{
		r:    bytes.NewReader(e.data),
		size: e.size,
	}, true
}

func (m *MemoryCache) Has(key ChunkKey) bool {
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()

	el, ok := m.entries[key]
	if !ok {
		return false
	}
	e := el.Value.(*memEntry)
	if !e.expiresAt.IsZero() && now.After(e.expiresAt) {
		m.removeElement(el, false)
		return false
	}
	return true
}

func (m *MemoryCache) Put(key ChunkKey, r io.Reader, size int64) error {
	if m.maxBytes <= 0 {
		return ErrChunkTooLarge
	}
	if size > m.maxBytes {
		return ErrChunkTooLarge
	}

	var buf bytes.Buffer
	if size > 0 {
		buf.Grow(int(size))
	}
	n, err := io.Copy(&buf, io.LimitReader(r, m.maxBytes+1))
	if err != nil {
		return fmt.Errorf("read chunk for memory cache: %w", err)
	}
	if n > m.maxBytes {
		return ErrChunkTooLarge
	}
	if size >= 0 && n != size {
		return fmt.Errorf("unexpected chunk byte count: got %d, expected %d", n, size)
	}

	data := buf.Bytes()
	var exp time.Time
	if m.ttl > 0 {
		exp = time.Now().Add(m.ttl)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if oldEl, ok := m.entries[key]; ok {
		m.removeElement(oldEl, false)
	}

	e := &memEntry{
		key:       key,
		data:      data,
		size:      n,
		expiresAt: exp,
	}
	el := m.lru.PushFront(e)
	m.entries[key] = el
	m.currentBytes += n

	for m.currentBytes > m.maxBytes {
		back := m.lru.Back()
		if back == nil {
			break
		}
		m.removeElement(back, true)
	}
	return nil
}

func (m *MemoryCache) Delete(key ChunkKey) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if el, ok := m.entries[key]; ok {
		m.removeElement(el, false)
	}
	return nil
}

func (m *MemoryCache) Stats() CacheStats {
	m.mu.Lock()
	defer m.mu.Unlock()
	return CacheStats{
		Mode:      "memory",
		BytesUsed: m.currentBytes,
		MaxBytes:  m.maxBytes,
		Items:     len(m.entries),
		Evictions: m.evictions,
	}
}

func (m *MemoryCache) Close() error {
	m.closeOnce.Do(func() {
		close(m.stopCh)
	})
	m.wg.Wait()
	return nil
}
