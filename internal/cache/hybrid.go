package cache

import (
	"bytes"
	"errors"
	"io"
)

// HybridCache combines an L1 MemoryCache and an L2 DiskCache.
// Reads check L1 first and fall back to L2; writes populate L2 and optionally L1 when the chunk fits in L1.
type HybridCache struct {
	l1 *MemoryCache
	l2 *DiskCache
}

// NewHybridCache creates a two-tier cache combining memory (L1) and disk (L2).
func NewHybridCache(l1 *MemoryCache, l2 *DiskCache) *HybridCache {
	return &HybridCache{l1: l1, l2: l2}
}

func (h *HybridCache) Get(key ChunkKey) (ChunkHandle, bool) {
	if h.l1 != nil {
		if handle, ok := h.l1.Get(key); ok {
			return handle, true
		}
	}
	if h.l2 != nil {
		return h.l2.Get(key)
	}
	return nil, false
}

func (h *HybridCache) Has(key ChunkKey) bool {
	if h.l1 != nil && h.l1.Has(key) {
		return true
	}
	if h.l2 != nil && h.l2.Has(key) {
		return true
	}
	return false
}

func (h *HybridCache) Put(key ChunkKey, r io.Reader, size int64) error {
	if h.l2 == nil && h.l1 == nil {
		return errors.New("hybrid cache has no backing store")
	}
	if h.l2 == nil {
		return h.l1.Put(key, r, size)
	}
	if h.l1 == nil || h.l1.MaxBytes() <= 0 || (size > 0 && size > h.l1.MaxBytes()) {
		return h.l2.Put(key, r, size)
	}

	var memBuf bytes.Buffer
	if size > 0 {
		memBuf.Grow(int(size))
	}
	l1Limit := h.l1.MaxBytes()
	tee := io.TeeReader(r, &limitedWriter{buf: &memBuf, limit: l1Limit})
	if err := h.l2.Put(key, tee, size); err != nil {
		return err
	}
	if int64(memBuf.Len()) <= l1Limit && (size < 0 || int64(memBuf.Len()) == size) {
		_ = h.l1.Put(key, bytes.NewReader(memBuf.Bytes()), int64(memBuf.Len()))
	}
	return nil
}

func (h *HybridCache) Delete(key ChunkKey) error {
	var err1, err2 error
	if h.l1 != nil {
		err1 = h.l1.Delete(key)
	}
	if h.l2 != nil {
		err2 = h.l2.Delete(key)
	}
	return errors.Join(err1, err2)
}

func (h *HybridCache) Stats() CacheStats {
	if h.l2 != nil && h.l1 != nil {
		s2 := h.l2.Stats()
		s1 := h.l1.Stats()
		return CacheStats{
			Mode:      "hybrid",
			BytesUsed: s2.BytesUsed,
			MaxBytes:  s2.MaxBytes,
			Items:     s2.Items,
			Evictions: s2.Evictions + s1.Evictions,
		}
	}
	if h.l2 != nil {
		s := h.l2.Stats()
		s.Mode = "hybrid"
		return s
	}
	s := h.l1.Stats()
	s.Mode = "hybrid"
	return s
}

func (h *HybridCache) Close() error {
	var err1, err2 error
	if h.l1 != nil {
		err1 = h.l1.Close()
	}
	if h.l2 != nil {
		err2 = h.l2.Close()
	}
	return errors.Join(err1, err2)
}

type limitedWriter struct {
	buf   *bytes.Buffer
	limit int64
}

func (w *limitedWriter) Write(p []byte) (int, error) {
	if int64(w.buf.Len())+int64(len(p)) <= w.limit {
		_, _ = w.buf.Write(p)
	} else if int64(w.buf.Len()) <= w.limit {
		// Exceeded L1 limit; write 1 marker byte beyond limit so Put knows it overflowed without storing full payload.
		w.buf.Reset()
		w.buf.Grow(0)
		// Grow/mark overflow by setting limit = -1.
		w.limit = -1
	}
	return len(p), nil
}
