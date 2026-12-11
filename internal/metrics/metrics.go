package metrics

import (
	"sync/atomic"
	"time"

	"github.com/YoghurtGuy/openlistProxy/internal/cache"
)

// Collector tracks lightweight atomic runtime metrics for /healthz and /metrics.
type Collector struct {
	startTime time.Time

	RequestsTotal     atomic.Int64
	RequestsDirect302 atomic.Int64
	RequestsProxy     atomic.Int64
	Requests416       atomic.Int64
	RequestsErrors    atomic.Int64

	CacheHits   atomic.Int64
	CacheMisses atomic.Int64

	PrefetchEnqueued  atomic.Int64
	PrefetchCompleted atomic.Int64
	PrefetchSkipped   atomic.Int64
	PrefetchErrors    atomic.Int64
	PrefetchActive    atomic.Int64

	SingleflightCoalesced atomic.Int64

	UpstreamActiveFetches   atomic.Int64
	UpstreamRequestsTotal   atomic.Int64
	UpstreamRetriesTotal    atomic.Int64
	UpstreamBytesDownloaded atomic.Int64

	LinkCacheHits   atomic.Int64
	LinkCacheMisses atomic.Int64
}

// NewCollector creates a new metrics collector anchored at the current time.
func NewCollector() *Collector {
	return &Collector{startTime: time.Now()}
}

// Snapshot represents a point-in-time JSON-serializable view of gateway metrics.
type Snapshot struct {
	UptimeSeconds           int64   `json:"uptime_seconds"`
	RequestsTotal           int64   `json:"requests_total"`
	RequestsDirect302       int64   `json:"requests_direct_302"`
	RequestsProxy           int64   `json:"requests_proxy"`
	Requests416             int64   `json:"requests_416"`
	RequestsErrors          int64   `json:"requests_errors"`
	CacheHits               int64   `json:"cache_hits"`
	CacheMisses             int64   `json:"cache_misses"`
	CacheHitRate            float64 `json:"cache_hit_rate"`
	PrefetchEnqueued        int64   `json:"prefetch_enqueued"`
	PrefetchCompleted       int64   `json:"prefetch_completed"`
	PrefetchSkipped         int64   `json:"prefetch_skipped"`
	PrefetchErrors          int64   `json:"prefetch_errors"`
	PrefetchActive          int64   `json:"prefetch_active"`
	PrefetchQueueDepth      int     `json:"prefetch_queue_depth"`
	SingleflightCoalesced   int64   `json:"singleflight_coalesced"`
	UpstreamActiveFetches   int64   `json:"upstream_active_fetches"`
	UpstreamRequestsTotal   int64   `json:"upstream_requests_total"`
	UpstreamRetriesTotal    int64   `json:"upstream_retries_total"`
	UpstreamBytesDownloaded int64   `json:"upstream_bytes_downloaded"`
	LinkCacheHits           int64   `json:"link_cache_hits"`
	LinkCacheMisses         int64   `json:"link_cache_misses"`
	CacheMode               string  `json:"cache_mode"`
	CacheBytesUsed          int64   `json:"cache_bytes_used"`
	CacheMaxBytes           int64   `json:"cache_max_bytes"`
	CacheItems              int     `json:"cache_items"`
	CacheEvictions          int64   `json:"cache_evictions"`
}

// Snapshot captures current metric values combined with cache and prefetch queue state.
func (c *Collector) Snapshot(cs cache.CacheStats, prefetchQueueDepth int) Snapshot {
	hits := c.CacheHits.Load()
	misses := c.CacheMisses.Load()
	var hitRate float64
	if total := hits + misses; total > 0 {
		hitRate = float64(hits) / float64(total)
	}
	return Snapshot{
		UptimeSeconds:           int64(time.Since(c.startTime).Seconds()),
		RequestsTotal:           c.RequestsTotal.Load(),
		RequestsDirect302:       c.RequestsDirect302.Load(),
		RequestsProxy:           c.RequestsProxy.Load(),
		Requests416:             c.Requests416.Load(),
		RequestsErrors:          c.RequestsErrors.Load(),
		CacheHits:               hits,
		CacheMisses:             misses,
		CacheHitRate:            hitRate,
		PrefetchEnqueued:        c.PrefetchEnqueued.Load(),
		PrefetchCompleted:       c.PrefetchCompleted.Load(),
		PrefetchSkipped:         c.PrefetchSkipped.Load(),
		PrefetchErrors:          c.PrefetchErrors.Load(),
		PrefetchActive:          c.PrefetchActive.Load(),
		PrefetchQueueDepth:      prefetchQueueDepth,
		SingleflightCoalesced:   c.SingleflightCoalesced.Load(),
		UpstreamActiveFetches:   c.UpstreamActiveFetches.Load(),
		UpstreamRequestsTotal:   c.UpstreamRequestsTotal.Load(),
		UpstreamRetriesTotal:    c.UpstreamRetriesTotal.Load(),
		UpstreamBytesDownloaded: c.UpstreamBytesDownloaded.Load(),
		LinkCacheHits:           c.LinkCacheHits.Load(),
		LinkCacheMisses:         c.LinkCacheMisses.Load(),
		CacheMode:               cs.Mode,
		CacheBytesUsed:          cs.BytesUsed,
		CacheMaxBytes:           cs.MaxBytes,
		CacheItems:              cs.Items,
		CacheEvictions:          cs.Evictions,
	}
}
