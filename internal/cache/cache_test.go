package cache

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func readHandleAll(t *testing.T, h ChunkHandle) []byte {
	t.Helper()
	buf := make([]byte, h.Size())
	n, err := io.NewSectionReader(h, 0, h.Size()).Read(buf)
	if err != nil && err != io.EOF {
		t.Fatalf("read handle: %v", err)
	}
	return buf[:n]
}

func TestMemoryCacheLRUAndTTL(t *testing.T) {
	mc := NewMemoryCache(200, 120*time.Millisecond, 25*time.Millisecond)
	defer mc.Close()

	k0 := ChunkKey{FileKey: "fileA", ChunkIndex: 0}
	k1 := ChunkKey{FileKey: "fileA", ChunkIndex: 1}
	k2 := ChunkKey{FileKey: "fileA", ChunkIndex: 2}

	if err := mc.Put(k0, bytes.NewReader(bytes.Repeat([]byte("a"), 100)), 100); err != nil {
		t.Fatalf("Put k0: %v", err)
	}
	if err := mc.Put(k1, bytes.NewReader(bytes.Repeat([]byte("b"), 100)), 100); err != nil {
		t.Fatalf("Put k1: %v", err)
	}
	// Promote k0 so k1 becomes LRU tail.
	if h, ok := mc.Get(k0); !ok {
		t.Fatal("expected k0 hit")
	} else {
		_ = h.Close()
	}

	// Put k2 -> should evict k1, keep k0.
	if err := mc.Put(k2, bytes.NewReader(bytes.Repeat([]byte("c"), 100)), 100); err != nil {
		t.Fatalf("Put k2: %v", err)
	}
	if mc.Has(k1) {
		t.Fatal("expected k1 to be evicted")
	}
	if !mc.Has(k0) || !mc.Has(k2) {
		t.Fatal("expected k0 and k2 to remain cached")
	}
	if stats := mc.Stats(); stats.Evictions != 1 || stats.BytesUsed != 200 {
		t.Fatalf("unexpected stats: %+v", stats)
	}

	// Wait for TTL expiry.
	time.Sleep(180 * time.Millisecond)
	if mc.Has(k0) || mc.Has(k2) {
		t.Fatal("expected chunks to expire after TTL")
	}
}

func TestDiskCacheLRUEvictionAndOpenHandleSafety(t *testing.T) {
	dir := t.TempDir()
	dc, err := NewDiskCache(dir, 250, time.Hour, time.Minute)
	if err != nil {
		t.Fatalf("NewDiskCache: %v", err)
	}
	defer dc.Close()

	k0 := ChunkKey{FileKey: "abcdef0123456789", ChunkIndex: 0}
	k1 := ChunkKey{FileKey: "abcdef0123456789", ChunkIndex: 1}
	k2 := ChunkKey{FileKey: "abcdef0123456789", ChunkIndex: 2}

	data0 := bytes.Repeat([]byte("0"), 100)
	data1 := bytes.Repeat([]byte("1"), 100)
	data2 := bytes.Repeat([]byte("2"), 100)

	if err := dc.Put(k0, bytes.NewReader(data0), 100); err != nil {
		t.Fatalf("Put k0: %v", err)
	}
	if err := dc.Put(k1, bytes.NewReader(data1), 100); err != nil {
		t.Fatalf("Put k1: %v", err)
	}

	// Open handle to k0 while k0 is still LRU-tail (Get moves k0 to front, so open k1 then read k0? Better: open k0, then Get k1 to make k0 the LRU tail!).
	h0, ok := dc.Get(k0)
	if !ok {
		t.Fatal("expected k0 hit")
	}
	if h1, ok := dc.Get(k1); !ok {
		t.Fatal("expected k1 hit")
	} else {
		_ = h1.Close()
	}

	// Now k0 is LRU tail, AND h0 is still open! Putting k2 (total 300 > 250) evicts k0 from index.
	if err := dc.Put(k2, bytes.NewReader(data2), 100); err != nil {
		t.Fatalf("Put k2: %v", err)
	}
	if dc.Has(k0) {
		t.Fatal("expected k0 evicted from index")
	}

	// Open handle h0 must STILL be readable cleanly!
	got0 := readHandleAll(t, h0)
	if !bytes.Equal(got0, data0) {
		t.Fatal("data corruption on open handle after eviction")
	}
	if err := h0.Close(); err != nil {
		t.Fatalf("close h0: %v", err)
	}

	// Once h0 is closed, its underlying chunk file should have been removed from disk.
	var remainingFiles int
	_ = filepath.WalkDir(filepath.Join(dir, "chunks"), func(_ string, de os.DirEntry, err error) error {
		if err == nil && !de.IsDir() {
			remainingFiles++
		}
		return nil
	})
	if remainingFiles != 2 {
		t.Fatalf("expected 2 remaining chunk files on disk after handle close, got %d", remainingFiles)
	}

	// Test startup recovery on a fresh DiskCache instance over the same directory.
	if err := dc.Close(); err != nil {
		t.Fatalf("close dc: %v", err)
	}
	dc2, err := NewDiskCache(dir, 250, time.Hour, time.Minute)
	if err != nil {
		t.Fatalf("recover NewDiskCache: %v", err)
	}
	defer dc2.Close()

	if !dc2.Has(k1) || !dc2.Has(k2) {
		t.Fatal("expected k1 and k2 to be recovered from disk")
	}
	if h2, ok := dc2.Get(k2); !ok {
		t.Fatal("expected recovered k2 Get to succeed")
	} else {
		if !bytes.Equal(readHandleAll(t, h2), data2) {
			t.Fatal("recovered k2 content mismatch")
		}
		_ = h2.Close()
	}
}

func TestHybridCacheAndConcurrency(t *testing.T) {
	dir := t.TempDir()
	l1 := NewMemoryCache(150, time.Hour, time.Minute)
	l2, err := NewDiskCache(dir, 500, time.Hour, time.Minute)
	if err != nil {
		t.Fatalf("NewDiskCache: %v", err)
	}
	hc := NewHybridCache(l1, l2)
	defer hc.Close()

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			key := ChunkKey{FileKey: "concurrentfile1234", ChunkIndex: int64(idx % 5)}
			payload := bytes.Repeat([]byte{byte('A' + idx%5)}, 80)
			if err := hc.Put(key, bytes.NewReader(payload), int64(len(payload))); err != nil {
				t.Errorf("Put %v: %v", key, err)
				return
			}
			if h, ok := hc.Get(key); ok {
				got := make([]byte, len(payload))
				_, _ = h.ReadAt(got, 0)
				_ = h.Close()
				if !bytes.Equal(got, payload) {
					t.Errorf("mismatch for %v: got %q", key, fmt.Sprintf("%x", got[:4]))
				}
			}
		}(i)
	}
	wg.Wait()
}
