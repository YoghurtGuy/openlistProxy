package cache

import (
	"container/list"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type diskEntry struct {
	key       ChunkKey
	path      string
	size      int64
	expiresAt time.Time
	refCount  int
	evicted   bool
}

type diskChunkHandle struct {
	cache     *DiskCache
	entry     *diskEntry
	file      *os.File
	size      int64
	closeOnce sync.Once
}

func (h *diskChunkHandle) ReadAt(p []byte, off int64) (int, error) {
	return h.file.ReadAt(p, off)
}

func (h *diskChunkHandle) Size() int64 {
	return h.size
}

func (h *diskChunkHandle) Close() error {
	var err error
	h.closeOnce.Do(func() {
		// Close file handle before potentially removing the underlying file (critical on Windows).
		err = h.file.Close()
		h.cache.releaseEntry(h.entry)
	})
	return err
}

// DiskCache stores chunks on local NVMe/disk with atomic writes, reference-counted handles, and LRU+TTL eviction.
type DiskCache struct {
	dir       string
	chunksDir string
	tmpDir    string
	maxBytes  int64
	ttl       time.Duration

	mu           sync.Mutex
	lru          *list.List
	entries      map[ChunkKey]*list.Element
	currentBytes int64
	evictions    int64
	nextGen      uint64

	stopCh    chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
}

// NewDiskCache initializes a DiskCache at dir, cleaning stale temp files and recovering existing chunks.
func NewDiskCache(dir string, maxBytes int64, ttl, sweepInterval time.Duration) (*DiskCache, error) {
	chunksDir := filepath.Join(dir, "chunks")
	tmpDir := filepath.Join(dir, "tmp")
	if err := os.MkdirAll(chunksDir, 0o755); err != nil {
		return nil, fmt.Errorf("create chunks dir: %w", err)
	}
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		return nil, fmt.Errorf("create tmp dir: %w", err)
	}

	dc := &DiskCache{
		dir:       dir,
		chunksDir: chunksDir,
		tmpDir:    tmpDir,
		maxBytes:  maxBytes,
		ttl:       ttl,
		lru:       list.New(),
		entries:   make(map[ChunkKey]*list.Element),
		stopCh:    make(chan struct{}),
	}

	dc.cleanTmpDir()
	if err := dc.recoverExisting(); err != nil {
		return nil, err
	}

	if ttl > 0 && sweepInterval > 0 {
		dc.wg.Add(1)
		go dc.sweepLoop(sweepInterval)
	}
	return dc, nil
}

func (d *DiskCache) cleanTmpDir() {
	entries, err := os.ReadDir(d.tmpDir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			_ = os.Remove(filepath.Join(d.tmpDir, entry.Name()))
		}
	}
}

type recoveredFile struct {
	key     ChunkKey
	path    string
	size    int64
	modTime time.Time
	gen     uint64
}

func parseChunkFilename(name string) (ChunkKey, uint64, bool) {
	if !strings.HasSuffix(name, ".chk") {
		return ChunkKey{}, 0, false
	}
	stem := strings.TrimSuffix(name, ".chk")
	parts := strings.Split(stem, "_")
	switch len(parts) {
	case 2:
		idx, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil || parts[0] == "" {
			return ChunkKey{}, 0, false
		}
		return ChunkKey{FileKey: parts[0], ChunkIndex: idx}, 0, true
	case 3:
		idx, err1 := strconv.ParseInt(parts[1], 10, 64)
		gen, err2 := strconv.ParseUint(parts[2], 10, 64)
		if err1 != nil || err2 != nil || parts[0] == "" {
			return ChunkKey{}, 0, false
		}
		return ChunkKey{FileKey: parts[0], ChunkIndex: idx}, gen, true
	default:
		return ChunkKey{}, 0, false
	}
}

func (d *DiskCache) recoverExisting() error {
	now := time.Now()
	var recovered []recoveredFile
	var stalePaths []string

	err := filepath.WalkDir(d.chunksDir, func(p string, de fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if de.IsDir() {
			return nil
		}
		key, gen, ok := parseChunkFilename(de.Name())
		if !ok {
			return nil
		}
		info, err := de.Info()
		if err != nil {
			return nil
		}
		if d.ttl > 0 && now.Sub(info.ModTime()) > d.ttl {
			stalePaths = append(stalePaths, p)
			return nil
		}
		recovered = append(recovered, recoveredFile{
			key:     key,
			path:    p,
			size:    info.Size(),
			modTime: info.ModTime(),
			gen:     gen,
		})
		return nil
	})
	if err != nil {
		return fmt.Errorf("scan existing disk cache: %w", err)
	}

	// Most recently modified first so PushBack preserves recency order.
	sort.Slice(recovered, func(i, j int) bool {
		if !recovered[i].modTime.Equal(recovered[j].modTime) {
			return recovered[i].modTime.After(recovered[j].modTime)
		}
		return recovered[i].gen > recovered[j].gen
	})

	for _, rf := range recovered {
		if rf.gen >= d.nextGen {
			d.nextGen = rf.gen + 1
		}
		if _, dup := d.entries[rf.key]; dup {
			stalePaths = append(stalePaths, rf.path)
			continue
		}
		if rf.size > d.maxBytes {
			stalePaths = append(stalePaths, rf.path)
			continue
		}
		var exp time.Time
		if d.ttl > 0 {
			exp = rf.modTime.Add(d.ttl)
		}
		entry := &diskEntry{
			key:       rf.key,
			path:      rf.path,
			size:      rf.size,
			expiresAt: exp,
		}
		el := d.lru.PushBack(entry)
		d.entries[rf.key] = el
		d.currentBytes += rf.size
	}

	for d.currentBytes > d.maxBytes {
		back := d.lru.Back()
		if back == nil {
			break
		}
		e := back.Value.(*diskEntry)
		d.lru.Remove(back)
		delete(d.entries, e.key)
		d.currentBytes -= e.size
		d.evictions++
		stalePaths = append(stalePaths, e.path)
	}

	for _, p := range stalePaths {
		_ = os.Remove(p)
	}
	return nil
}

func (d *DiskCache) sweepLoop(interval time.Duration) {
	defer d.wg.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-d.stopCh:
			return
		case <-ticker.C:
			d.purgeExpired(time.Now())
		}
	}
}

func (d *DiskCache) purgeExpired(now time.Time) {
	var toRemove []string
	d.mu.Lock()
	for el := d.lru.Back(); el != nil; {
		prev := el.Prev()
		e := el.Value.(*diskEntry)
		if !e.expiresAt.IsZero() && now.After(e.expiresAt) {
			if p := d.detachElementLocked(el, false); p != "" {
				toRemove = append(toRemove, p)
			}
		}
		el = prev
	}
	d.mu.Unlock()

	for _, p := range toRemove {
		_ = os.Remove(p)
	}
}

// detachElementLocked removes el from LRU and map. If refCount == 0, returns the file path to delete after unlocking.
func (d *DiskCache) detachElementLocked(el *list.Element, countEviction bool) string {
	e := el.Value.(*diskEntry)
	d.lru.Remove(el)
	delete(d.entries, e.key)
	d.currentBytes -= e.size
	if countEviction {
		d.evictions++
	}
	e.evicted = true
	if e.refCount == 0 {
		return e.path
	}
	return ""
}

func (d *DiskCache) releaseEntry(e *diskEntry) {
	var removePath string
	d.mu.Lock()
	e.refCount--
	if e.refCount <= 0 && e.evicted {
		removePath = e.path
	}
	d.mu.Unlock()

	if removePath != "" {
		_ = os.Remove(removePath)
	}
}

func (d *DiskCache) chunkFilePath(key ChunkKey, gen uint64) string {
	s1, s2 := "00", "00"
	if len(key.FileKey) >= 2 {
		s1 = key.FileKey[:2]
	}
	if len(key.FileKey) >= 4 {
		s2 = key.FileKey[2:4]
	}
	filename := fmt.Sprintf("%s_%d_%d.chk", key.FileKey, key.ChunkIndex, gen)
	return filepath.Join(d.chunksDir, s1, s2, filename)
}

func (d *DiskCache) Get(key ChunkKey) (ChunkHandle, bool) {
	now := time.Now()
	var removePath string

	d.mu.Lock()
	el, ok := d.entries[key]
	if !ok {
		d.mu.Unlock()
		return nil, false
	}
	e := el.Value.(*diskEntry)
	if !e.expiresAt.IsZero() && now.After(e.expiresAt) {
		removePath = d.detachElementLocked(el, false)
		d.mu.Unlock()
		if removePath != "" {
			_ = os.Remove(removePath)
		}
		return nil, false
	}
	e.refCount++
	d.lru.MoveToFront(el)
	filePath := e.path
	size := e.size
	d.mu.Unlock()

	f, err := os.Open(filePath)
	if err != nil {
		// Underlying file missing or unreadable: release refCount and evict entry if still present.
		var cleanupPath string
		d.mu.Lock()
		e.refCount--
		if curEl, exists := d.entries[key]; exists && curEl.Value.(*diskEntry) == e {
			cleanupPath = d.detachElementLocked(curEl, false)
		} else if e.evicted && e.refCount <= 0 {
			cleanupPath = e.path
		}
		d.mu.Unlock()
		if cleanupPath != "" {
			_ = os.Remove(cleanupPath)
		}
		return nil, false
	}

	return &diskChunkHandle{
		cache: d,
		entry: e,
		file:  f,
		size:  size,
	}, true
}

func (d *DiskCache) Has(key ChunkKey) bool {
	now := time.Now()
	var removePath string

	d.mu.Lock()
	el, ok := d.entries[key]
	if !ok {
		d.mu.Unlock()
		return false
	}
	e := el.Value.(*diskEntry)
	if !e.expiresAt.IsZero() && now.After(e.expiresAt) {
		removePath = d.detachElementLocked(el, false)
		d.mu.Unlock()
		if removePath != "" {
			_ = os.Remove(removePath)
		}
		return false
	}
	d.mu.Unlock()
	return true
}

func (d *DiskCache) Put(key ChunkKey, r io.Reader, size int64) error {
	if d.maxBytes <= 0 {
		return ErrChunkTooLarge
	}
	if size > d.maxBytes {
		return ErrChunkTooLarge
	}

	tmpFile, err := os.CreateTemp(d.tmpDir, "chunk-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp chunk file: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	written, copyErr := io.Copy(tmpFile, io.LimitReader(r, d.maxBytes+1))
	closeErr := tmpFile.Close()
	if copyErr != nil {
		return fmt.Errorf("write temp chunk file: %w", copyErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close temp chunk file: %w", closeErr)
	}
	if written > d.maxBytes {
		return ErrChunkTooLarge
	}
	if size >= 0 && written != size {
		return fmt.Errorf("unexpected chunk byte count: got %d, expected %d", written, size)
	}

	d.mu.Lock()
	d.nextGen++
	gen := d.nextGen
	d.mu.Unlock()

	finalPath := d.chunkFilePath(key, gen)
	if err := os.MkdirAll(filepath.Dir(finalPath), 0o755); err != nil {
		return fmt.Errorf("create chunk shard dir: %w", err)
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return fmt.Errorf("commit chunk file: %w", err)
	}
	cleanupTmp = false

	var exp time.Time
	if d.ttl > 0 {
		exp = time.Now().Add(d.ttl)
	}

	var toRemove []string
	d.mu.Lock()
	if oldEl, exists := d.entries[key]; exists {
		if p := d.detachElementLocked(oldEl, false); p != "" {
			toRemove = append(toRemove, p)
		}
	}

	entry := &diskEntry{
		key:       key,
		path:      finalPath,
		size:      written,
		expiresAt: exp,
	}
	el := d.lru.PushFront(entry)
	d.entries[key] = el
	d.currentBytes += written

	for d.currentBytes > d.maxBytes {
		back := d.lru.Back()
		if back == nil {
			break
		}
		if p := d.detachElementLocked(back, true); p != "" {
			toRemove = append(toRemove, p)
		}
	}
	d.mu.Unlock()

	for _, p := range toRemove {
		_ = os.Remove(p)
	}
	return nil
}

func (d *DiskCache) Delete(key ChunkKey) error {
	var removePath string
	d.mu.Lock()
	if el, ok := d.entries[key]; ok {
		removePath = d.detachElementLocked(el, false)
	}
	d.mu.Unlock()
	if removePath != "" {
		return os.Remove(removePath)
	}
	return nil
}

func (d *DiskCache) Stats() CacheStats {
	d.mu.Lock()
	defer d.mu.Unlock()
	return CacheStats{
		Mode:      "disk",
		BytesUsed: d.currentBytes,
		MaxBytes:  d.maxBytes,
		Items:     len(d.entries),
		Evictions: d.evictions,
	}
}

func (d *DiskCache) Close() error {
	d.closeOnce.Do(func() {
		close(d.stopCh)
	})
	d.wg.Wait()
	return nil
}
