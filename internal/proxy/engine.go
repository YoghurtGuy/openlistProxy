package proxy

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/YoghurtGuy/openlistProxy/internal/cache"
	"github.com/YoghurtGuy/openlistProxy/internal/config"
	"github.com/YoghurtGuy/openlistProxy/internal/metrics"
	"github.com/YoghurtGuy/openlistProxy/internal/openlist"
)

type chunkOutcome struct {
	meta         FileMeta
	fallbackData []byte
}

// Engine coordinates chunk caching, singleflight upstream coalescing, metadata caching, and prefetching.
type Engine struct {
	cfg       *config.Config
	chunkSize int64
	metaTTL   time.Duration

	olClient *openlist.Client
	store    cache.ChunkStore
	upstream *UpstreamClient
	prefetch *PrefetchScheduler
	metrics  *metrics.Collector
	logger   *slog.Logger

	metaMu    sync.RWMutex
	metaCache map[string]*FileMeta
	metaSF    singleflight.Group

	inFlightMu sync.Mutex
	inFlight   map[string]struct{}
	chunkSF    singleflight.Group

	baseCtx context.Context
	cancel  context.CancelFunc
}

// NewEngine constructs a chunk-caching and prefetching Engine.
func NewEngine(
	cfg *config.Config,
	olClient *openlist.Client,
	store cache.ChunkStore,
	upstream *UpstreamClient,
	m *metrics.Collector,
	logger *slog.Logger,
) *Engine {
	if logger == nil {
		logger = slog.Default()
	}
	baseCtx, cancel := context.WithCancel(context.Background())
	metaTTL := cfg.OpenList.LinkCacheTTL.Std()
	if metaTTL <= 0 {
		metaTTL = 5 * time.Minute
	}
	e := &Engine{
		cfg:       cfg,
		chunkSize: int64(cfg.Chunk.Size),
		metaTTL:   metaTTL,
		olClient:  olClient,
		store:     store,
		upstream:  upstream,
		metrics:   m,
		logger:    logger,
		metaCache: make(map[string]*FileMeta),
		inFlight:  make(map[string]struct{}),
		baseCtx:   baseCtx,
		cancel:    cancel,
	}
	e.prefetch = NewPrefetchScheduler(cfg.Chunk, store, e, m, logger)
	return e
}

// ChunkSize returns the configured fixed chunk size in bytes.
func (e *Engine) ChunkSize() int64 {
	return e.chunkSize
}

// FileKey returns a stable filesystem-safe hex digest identifying a file and chunk size.
func (e *Engine) FileKey(reqPath string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("v1:%d:%s", e.chunkSize, reqPath)))
	return hex.EncodeToString(sum[:16])
}

// QueueDepth returns the current number of queued background prefetch jobs.
func (e *Engine) QueueDepth() int {
	return e.prefetch.QueueDepth()
}

// CacheStats returns storage statistics from the underlying ChunkStore.
func (e *Engine) CacheStats() cache.CacheStats {
	return e.store.Stats()
}

// Close shuts down background prefetchers, upstream connections, and the chunk cache.
func (e *Engine) Close() error {
	e.cancel()
	e.prefetch.Close()
	e.upstream.CloseIdleConnections()
	return e.store.Close()
}

// GetCachedMeta returns cached file metadata if present and unexpired.
func (e *Engine) GetCachedMeta(reqPath string) (*FileMeta, bool) {
	now := time.Now()
	e.metaMu.RLock()
	meta, ok := e.metaCache[reqPath]
	e.metaMu.RUnlock()
	if !ok || (!meta.ExpiresAt.IsZero() && now.After(meta.ExpiresAt)) {
		return nil, false
	}
	cp := *meta
	return &cp, true
}

func (e *Engine) putCachedMeta(reqPath string, meta FileMeta) {
	if meta.TotalSize < 0 {
		return
	}
	meta.ExpiresAt = time.Now().Add(e.metaTTL)
	e.metaMu.Lock()
	e.metaCache[reqPath] = &meta
	e.metaMu.Unlock()
}

// GetFileMeta returns file metadata via memory cache or upstream probing (coalesced via singleflight).
func (e *Engine) GetFileMeta(ctx context.Context, reqPath string) (*FileMeta, error) {
	if meta, ok := e.GetCachedMeta(reqPath); ok {
		return meta, nil
	}

	ch := e.metaSF.DoChan(reqPath, func() (any, error) {
		probeCtx, cancel := context.WithTimeout(e.baseCtx, 30*time.Second)
		defer cancel()

		meta, err := e.upstream.ProbeMeta(probeCtx, e.linkResolver(reqPath))
		if err != nil {
			return nil, err
		}
		if meta.TotalSize >= 0 {
			e.putCachedMeta(reqPath, *meta)
		}
		return meta, nil
	})

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return nil, res.Err
		}
		cp := *(res.Val.(*FileMeta))
		return &cp, nil
	}
}

// FetchPrefetchChunk satisfies PrefetchFetcher using the same singleflight group as foreground requests.
func (e *Engine) FetchPrefetchChunk(ctx context.Context, reqPath string, chunkIdx int64) error {
	handle, _, _, err := e.getOrFetchChunk(ctx, reqPath, chunkIdx, false, false)
	if handle != nil {
		_ = handle.Close()
	}
	return err
}

// GetChunk returns a ChunkHandle for (reqPath, chunkIdx), fetching via singleflight on cache miss.
func (e *Engine) GetChunk(ctx context.Context, reqPath string, chunkIdx int64, triggerPrefetch bool) (cache.ChunkHandle, *FileMeta, bool, error) {
	return e.getOrFetchChunk(ctx, reqPath, chunkIdx, triggerPrefetch, true)
}

func (e *Engine) getOrFetchChunk(
	ctx context.Context,
	reqPath string,
	chunkIdx int64,
	triggerPrefetch bool,
	countCacheMetrics bool,
) (cache.ChunkHandle, *FileMeta, bool, error) {
	fileKey := e.FileKey(reqPath)
	key := cache.ChunkKey{FileKey: fileKey, ChunkIndex: chunkIdx}

	if handle, ok := e.store.Get(key); ok {
		if countCacheMetrics && e.metrics != nil {
			e.metrics.CacheHits.Add(1)
		}
		var totalSize int64 = -1
		var metaPtr *FileMeta
		if m, mOK := e.GetCachedMeta(reqPath); mOK {
			totalSize = m.TotalSize
			metaPtr = m
		}
		if countCacheMetrics {
			e.logger.Info("chunk cache hit",
				slog.String("event", "HIT"),
				slog.String("path", reqPath),
				slog.Int64("chunk", chunkIdx),
				slog.Int64("bytes", handle.Size()),
			)
		}
		if triggerPrefetch {
			e.prefetch.NotifyAccess(reqPath, fileKey, chunkIdx, totalSize)
		}
		return handle, metaPtr, true, nil
	}

	if countCacheMetrics && e.metrics != nil {
		e.metrics.CacheMisses.Add(1)
	}

	keyStr := key.String()
	e.inFlightMu.Lock()
	if _, active := e.inFlight[keyStr]; active {
		if e.metrics != nil {
			e.metrics.SingleflightCoalesced.Add(1)
		}
	} else {
		e.inFlight[keyStr] = struct{}{}
	}
	e.inFlightMu.Unlock()

	ch := e.chunkSF.DoChan(keyStr, func() (any, error) {
		defer func() {
			e.inFlightMu.Lock()
			delete(e.inFlight, keyStr)
			e.inFlightMu.Unlock()
		}()

		// Another request may have populated the cache right before DoChan entered.
		if e.store.Has(key) {
			meta, _ := e.GetCachedMeta(reqPath)
			var metaVal FileMeta
			if meta != nil {
				metaVal = *meta
			} else {
				metaVal.TotalSize = -1
			}
			return &chunkOutcome{meta: metaVal}, nil
		}

		fetchParent := ctx
		if e.cfg.Chunk.DetachOnClientCancel {
			fetchParent = e.baseCtx
		}
		var cancel context.CancelFunc
		fetchCtx := fetchParent
		if ct := e.cfg.Upstream.ChunkTimeout.Std(); ct > 0 {
			fetchCtx, cancel = context.WithTimeout(fetchParent, ct)
		} else {
			fetchCtx, cancel = context.WithCancel(fetchParent)
		}
		defer cancel()

		chunkStart := chunkIdx * e.chunkSize
		chunkEnd := chunkStart + e.chunkSize - 1
		if m, mOK := e.GetCachedMeta(reqPath); mOK && m.TotalSize > 0 {
			if chunkStart >= m.TotalSize {
				return nil, &UpstreamRangeError{TotalSize: m.TotalSize}
			}
			if chunkEnd >= m.TotalSize {
				chunkEnd = m.TotalSize - 1
			}
		}

		res, err := e.upstream.FetchChunk(fetchCtx, chunkStart, chunkEnd, e.linkResolver(reqPath))
		if err != nil {
			var rangeErr *UpstreamRangeError
			if errors.As(err, &rangeErr) && rangeErr.TotalSize >= 0 {
				e.putCachedMeta(reqPath, FileMeta{TotalSize: rangeErr.TotalSize, RangeSupported: true})
			}
			return nil, err
		}

		if res.Meta.TotalSize >= 0 {
			e.putCachedMeta(reqPath, res.Meta)
		}

		putErr := e.store.Put(key, bytes.NewReader(res.Data), int64(len(res.Data)))
		if putErr != nil {
			if !errors.Is(putErr, cache.ErrChunkTooLarge) {
				e.logger.Warn("failed to store chunk in cache",
					slog.String("path", reqPath),
					slog.Int64("chunk", chunkIdx),
					slog.Any("err", putErr),
				)
			}
			return &chunkOutcome{meta: res.Meta, fallbackData: res.Data}, nil
		}

		return &chunkOutcome{meta: res.Meta, fallbackData: res.Data}, nil
	})

	select {
	case <-ctx.Done():
		return nil, nil, false, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return nil, nil, false, res.Err
		}
		outcome := res.Val.(*chunkOutcome)
		metaCopy := outcome.meta

		handle, ok := e.store.Get(key)
		if !ok {
			// Fallback to the in-memory bytes fetched by singleflight if uncacheable or immediately evicted.
			if outcome.fallbackData != nil {
				handle = cache.NewBytesHandle(outcome.fallbackData)
			} else {
				return nil, &metaCopy, false, fmt.Errorf("chunk %s missing from cache after fetch", keyStr)
			}
		}

		if countCacheMetrics {
			e.logger.Info("chunk cache miss fetched",
				slog.String("event", "MISS"),
				slog.String("path", reqPath),
				slog.Int64("chunk", chunkIdx),
				slog.Int64("bytes", handle.Size()),
				slog.Bool("shared", res.Shared),
			)
		}

		if triggerPrefetch {
			e.prefetch.NotifyAccess(reqPath, fileKey, chunkIdx, metaCopy.TotalSize)
		}
		return handle, &metaCopy, false, nil
	}
}

func (e *Engine) linkResolver(reqPath string) LinkResolver {
	return func(ctx context.Context, forceRefresh bool) (*openlist.LinkInfo, error) {
		return e.olClient.ResolveLink(ctx, reqPath, forceRefresh)
	}
}
