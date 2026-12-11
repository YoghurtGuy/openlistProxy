package cache

import (
	"errors"
	"fmt"
	"io"
)

// ErrChunkTooLarge indicates a chunk exceeds the configured cache capacity.
var ErrChunkTooLarge = errors.New("chunk exceeds max cache capacity")

// ChunkKey uniquely identifies a fixed-size chunk of a logical file.
type ChunkKey struct {
	FileKey    string
	ChunkIndex int64
}

// String returns a canonical string key suitable for singleflight and logging.
func (k ChunkKey) String() string {
	return fmt.Sprintf("%s:%d", k.FileKey, k.ChunkIndex)
}

// ChunkHandle provides random-access reads over a cached chunk. Callers must call Close() when done.
type ChunkHandle interface {
	io.ReaderAt
	io.Closer
	Size() int64
}

// CacheStats describes the current occupancy and eviction state of a ChunkStore.
type CacheStats struct {
	Mode      string `json:"mode"`
	BytesUsed int64  `json:"bytes_used"`
	MaxBytes  int64  `json:"max_bytes"`
	Items     int    `json:"items"`
	Evictions int64  `json:"evictions"`
}

// ChunkStore defines the storage contract for chunk caching backends.
type ChunkStore interface {
	Get(key ChunkKey) (ChunkHandle, bool)
	Has(key ChunkKey) bool
	Put(key ChunkKey, r io.Reader, size int64) error
	Delete(key ChunkKey) error
	Stats() CacheStats
	Close() error
}
