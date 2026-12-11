package proxy

import (
	"context"
	"log/slog"
	"sync"

	"golang.org/x/sync/semaphore"

	"github.com/YoghurtGuy/openlistProxy/internal/cache"
	"github.com/YoghurtGuy/openlistProxy/internal/config"
	"github.com/YoghurtGuy/openlistProxy/internal/metrics"
)

// PrefetchFetcher downloads and caches a single chunk on behalf of the background prefetcher.
type PrefetchFetcher interface {
	FetchPrefetchChunk(ctx context.Context, reqPath string, chunkIdx int64) error
}

type prefetchJob struct {
	reqPath    string
	fileKey    string
	chunkIdx   int64
	generation uint64
	totalSize  int64
}

type filePrefetchState struct {
	lastChunk  int64
	hasLast    bool
	generation uint64
	sem        *semaphore.Weighted
}

// PrefetchScheduler manages sliding-window asynchronous chunk prefetching with seek tracking.
type PrefetchScheduler struct {
	windowSize         int
	globalConcurrency  int
	perFileConcurrency int
	chunkSize          int64
	store              cache.ChunkStore
	fetcher            PrefetchFetcher
	metrics            *metrics.Collector
	logger             *slog.Logger

	mu      sync.Mutex
	files   map[string]*filePrefetchState
	pending map[cache.ChunkKey]struct{}
	closed  bool

	jobs      chan prefetchJob
	baseCtx   context.Context
	cancel    context.CancelFunc
	closeOnce sync.Once
	wg        sync.WaitGroup
}

// NewPrefetchScheduler creates and starts the background prefetch worker pool.
func NewPrefetchScheduler(
	cfg config.ChunkConfig,
	store cache.ChunkStore,
	fetcher PrefetchFetcher,
	m *metrics.Collector,
	logger *slog.Logger,
) *PrefetchScheduler {
	if logger == nil {
		logger = slog.Default()
	}
	baseCtx, cancel := context.WithCancel(context.Background())
	ps := &PrefetchScheduler{
		windowSize:         cfg.PrefetchWindow,
		globalConcurrency:  cfg.PrefetchConcurrency,
		perFileConcurrency: cfg.PrefetchPerFileConcurrency,
		chunkSize:          int64(cfg.Size),
		store:              store,
		fetcher:            fetcher,
		metrics:            m,
		logger:             logger,
		files:              make(map[string]*filePrefetchState),
		pending:            make(map[cache.ChunkKey]struct{}),
		jobs:               make(chan prefetchJob, cfg.PrefetchQueueSize),
		baseCtx:            baseCtx,
		cancel:             cancel,
	}
	if ps.windowSize > 0 {
		for i := 0; i < ps.globalConcurrency; i++ {
			ps.wg.Add(1)
			go ps.worker()
		}
	}
	return ps
}

// NotifyAccess schedules prefetching for chunks [accessedChunk+1, accessedChunk+windowSize].
// It detects large seek jumps and advances the file generation so stale queued jobs are skipped.
func (p *PrefetchScheduler) NotifyAccess(reqPath, fileKey string, accessedChunk, totalSize int64) {
	if p.windowSize <= 0 {
		return
	}

	var totalChunks int64 = -1
	if totalSize > 0 {
		totalChunks = (totalSize + p.chunkSize - 1) / p.chunkSize
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	st, ok := p.files[fileKey]
	if !ok {
		st = &filePrefetchState{
			sem: semaphore.NewWeighted(int64(p.perFileConcurrency)),
		}
		p.files[fileKey] = st
	}
	if st.hasLast {
		diff := accessedChunk - st.lastChunk
		if diff < 0 {
			diff = -diff
		}
		if diff > int64(p.windowSize+1) {
			st.generation++
		}
	}
	st.lastChunk = accessedChunk
	st.hasLast = true
	gen := st.generation

	var toEnqueue []prefetchJob
	for i := 1; i <= p.windowSize; i++ {
		target := accessedChunk + int64(i)
		if totalChunks >= 0 && target >= totalChunks {
			break
		}
		key := cache.ChunkKey{FileKey: fileKey, ChunkIndex: target}
		if _, exists := p.pending[key]; exists {
			continue
		}
		if p.store.Has(key) {
			continue
		}
		p.pending[key] = struct{}{}
		toEnqueue = append(toEnqueue, prefetchJob{
			reqPath:    reqPath,
			fileKey:    fileKey,
			chunkIdx:   target,
			generation: gen,
			totalSize:  totalSize,
		})
	}
	p.mu.Unlock()

	for _, job := range toEnqueue {
		select {
		case <-p.baseCtx.Done():
			p.removePending(cache.ChunkKey{FileKey: job.fileKey, ChunkIndex: job.chunkIdx})
			return
		case p.jobs <- job:
			if p.metrics != nil {
				p.metrics.PrefetchEnqueued.Add(1)
			}
		default:
			// Never block foreground streaming when the prefetch queue is full.
			p.removePending(cache.ChunkKey{FileKey: job.fileKey, ChunkIndex: job.chunkIdx})
			if p.metrics != nil {
				p.metrics.PrefetchSkipped.Add(1)
			}
		}
	}
}

// QueueDepth returns the current number of queued prefetch jobs.
func (p *PrefetchScheduler) QueueDepth() int {
	return len(p.jobs)
}

// Close cancels active prefetch workers and waits for them to exit.
func (p *PrefetchScheduler) Close() {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		p.mu.Unlock()
		p.cancel()
	})
	p.wg.Wait()
}

func (p *PrefetchScheduler) removePending(key cache.ChunkKey) {
	p.mu.Lock()
	delete(p.pending, key)
	p.mu.Unlock()
}

func (p *PrefetchScheduler) worker() {
	defer p.wg.Done()
	for {
		select {
		case <-p.baseCtx.Done():
			return
		case job := <-p.jobs:
			p.processJob(job)
		}
	}
}

func (p *PrefetchScheduler) processJob(job prefetchJob) {
	key := cache.ChunkKey{FileKey: job.fileKey, ChunkIndex: job.chunkIdx}
	defer p.removePending(key)

	p.mu.Lock()
	st, ok := p.files[job.fileKey]
	var curGen uint64
	var sem *semaphore.Weighted
	if ok {
		curGen = st.generation
		sem = st.sem
	}
	p.mu.Unlock()

	if !ok || job.generation != curGen {
		if p.metrics != nil {
			p.metrics.PrefetchSkipped.Add(1)
		}
		p.logger.Debug("prefetch skipped stale job",
			slog.String("event", "PREFETCH"),
			slog.String("status", "SKIP_STALE"),
			slog.String("path", job.reqPath),
			slog.Int64("chunk", job.chunkIdx),
		)
		return
	}

	if p.store.Has(key) {
		if p.metrics != nil {
			p.metrics.PrefetchSkipped.Add(1)
		}
		return
	}

	if err := sem.Acquire(p.baseCtx, 1); err != nil {
		return
	}
	defer sem.Release(1)

	if p.metrics != nil {
		p.metrics.PrefetchActive.Add(1)
		defer p.metrics.PrefetchActive.Add(-1)
	}

	err := p.fetcher.FetchPrefetchChunk(p.baseCtx, job.reqPath, job.chunkIdx)
	if err != nil {
		if p.metrics != nil {
			p.metrics.PrefetchErrors.Add(1)
		}
		p.logger.Warn("prefetch chunk failed",
			slog.String("event", "PREFETCH"),
			slog.String("status", "ERROR"),
			slog.String("path", job.reqPath),
			slog.Int64("chunk", job.chunkIdx),
			slog.Any("err", err),
		)
		return
	}

	if p.metrics != nil {
		p.metrics.PrefetchCompleted.Add(1)
	}
	p.logger.Info("chunk prefetched",
		slog.String("event", "PREFETCH"),
		slog.String("status", "DONE"),
		slog.String("path", job.reqPath),
		slog.Int64("chunk", job.chunkIdx),
	)
}
