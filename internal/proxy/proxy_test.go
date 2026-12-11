package proxy

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YoghurtGuy/openlistProxy/internal/cache"
	"github.com/YoghurtGuy/openlistProxy/internal/config"
	"github.com/YoghurtGuy/openlistProxy/internal/metrics"
	"github.com/YoghurtGuy/openlistProxy/internal/openlist"
)

func makeDeterministicData(size int) []byte {
	out := make([]byte, size)
	var x uint64 = 0x9e3779b97f4a7c15
	for i := 0; i < size; i++ {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		out[i] = byte(x >> 24)
	}
	return out
}

func sha256HexBytes(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

type mockUpstream struct {
	data         []byte
	chunkSize    int64
	latency      time.Duration
	requireAuth  string
	chunkHits    sync.Map // int64 -> *atomic.Int64
	totalHits    atomic.Int64
	failSequence []int // optional status codes to return before succeeding
	failIdx      atomic.Int64
}

func (m *mockUpstream) recordChunk(start int64) {
	chunkIdx := start / m.chunkSize
	val, _ := m.chunkHits.LoadOrStore(chunkIdx, &atomic.Int64{})
	val.(*atomic.Int64).Add(1)
}

func (m *mockUpstream) getChunkHits(idx int64) int64 {
	val, ok := m.chunkHits.Load(idx)
	if !ok {
		return 0
	}
	return val.(*atomic.Int64).Load()
}

func (m *mockUpstream) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.totalHits.Add(1)
		if m.latency > 0 {
			time.Sleep(m.latency)
		}
		if m.requireAuth != "" && r.Header.Get("Authorization") != m.requireAuth {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if len(m.failSequence) > 0 {
			idx := int(m.failIdx.Add(1) - 1)
			if idx < len(m.failSequence) {
				code := m.failSequence[idx]
				if code == http.StatusTooManyRequests {
					w.Header().Set("Retry-After", "0")
				}
				w.WriteHeader(code)
				return
			}
		}

		total := int64(len(m.data))
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Type", "video/x-matroska")
		w.Header().Set("ETag", `"mock-etag-1"`)

		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", strconv.FormatInt(total, 10))
			w.WriteHeader(http.StatusOK)
			return
		}

		rngHdr := r.Header.Get("Range")
		if rngHdr == "" {
			m.recordChunk(0)
			w.Header().Set("Content-Length", strconv.FormatInt(total, 10))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(m.data)
			return
		}

		br, ok, err := ParseRange(rngHdr, total)
		if err != nil {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", total))
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		if !ok {
			w.Header().Set("Content-Length", strconv.FormatInt(total, 10))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(m.data)
			return
		}

		m.recordChunk(br.Start)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", br.Start, br.End, total))
		w.Header().Set("Content-Length", strconv.FormatInt(br.Length(), 10))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(m.data[br.Start : br.End+1])
	})
}

type testEnv struct {
	proxySrv    *httptest.Server
	openlistSrv *httptest.Server
	upstreamSrv *httptest.Server
	upstream    *mockUpstream
	engine      *Engine
	metrics     *metrics.Collector
	cfg         *config.Config
}

func setupTestEnv(t *testing.T, data []byte, mutator func(cfg *config.Config), upMutator func(up *mockUpstream)) *testEnv {
	t.Helper()

	cfg := config.DefaultConfig()
	cfg.OpenList.Token = "test-openlist-token"
	cfg.OpenList.SignSecret = "test-openlist-token"
	cfg.OpenList.DisableSign = true
	cfg.OpenList.LinkCacheTTL = config.Duration(time.Minute)
	cfg.Cache.Mode = "disk"
	cfg.Cache.Dir = t.TempDir()
	cfg.Cache.MaxSize = config.ByteSize(64 * 1024 * 1024)
	cfg.Cache.TTL = config.Duration(time.Hour)
	cfg.Cache.SweepInterval = config.Duration(time.Minute)
	cfg.Chunk.Size = config.ByteSize(64 * 1024)
	cfg.Chunk.PrefetchWindow = 2
	cfg.Chunk.PrefetchConcurrency = 4
	cfg.Chunk.PrefetchPerFileConcurrency = 2
	cfg.Upstream.RetryBaseDelay = config.Duration(10 * time.Millisecond)
	cfg.Upstream.RetryMaxDelay = config.Duration(50 * time.Millisecond)

	if mutator != nil {
		mutator(cfg)
	}
	cfg.Normalize()

	up := &mockUpstream{
		data:      data,
		chunkSize: int64(cfg.Chunk.Size),
	}
	if upMutator != nil {
		upMutator(up)
	}
	upSrv := httptest.NewServer(up.handler())

	olSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/fs/link" {
			http.NotFound(w, r)
			return
		}
		var req struct {
			Path string `json:"path"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		hdr := map[string][]string{}
		if up.requireAuth != "" {
			hdr["Authorization"] = []string{up.requireAuth}
		}
		if strings.HasPrefix(req.Path, "/gd-auth/") {
			hdr["Authorization"] = []string{"Bearer gd-token"}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"code":    200,
			"message": "success",
			"data": map[string]any{
				"url":    upSrv.URL + "/blob" + req.Path,
				"header": hdr,
			},
		})
	}))

	cfg.OpenList.URL = olSrv.URL

	m := metrics.NewCollector()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	var store cache.ChunkStore
	switch cfg.Cache.Mode {
	case "memory":
		maxMem := int64(cfg.Cache.MaxMemorySize)
		if maxMem <= 0 {
			maxMem = int64(cfg.Cache.MaxSize)
		}
		store = cache.NewMemoryCache(maxMem, cfg.Cache.TTL.Std(), cfg.Cache.SweepInterval.Std())
	case "hybrid":
		l1 := cache.NewMemoryCache(int64(cfg.Cache.MaxMemorySize), cfg.Cache.TTL.Std(), cfg.Cache.SweepInterval.Std())
		l2, err := cache.NewDiskCache(cfg.Cache.Dir, int64(cfg.Cache.MaxSize), cfg.Cache.TTL.Std(), cfg.Cache.SweepInterval.Std())
		if err != nil {
			t.Fatalf("NewDiskCache: %v", err)
		}
		store = cache.NewHybridCache(l1, l2)
	default:
		dc, err := cache.NewDiskCache(cfg.Cache.Dir, int64(cfg.Cache.MaxSize), cfg.Cache.TTL.Std(), cfg.Cache.SweepInterval.Std())
		if err != nil {
			t.Fatalf("NewDiskCache: %v", err)
		}
		store = dc
	}

	olClient := openlist.NewClient(cfg.OpenList.URL, cfg.OpenList.Token, cfg.OpenList.LinkCacheTTL.Std(), cfg.OpenList.RequestTimeout.Std(), nil, m)
	router := NewRouter(cfg.Routing)
	upstream := NewUpstreamClient(cfg.Upstream, m)
	engine := NewEngine(cfg, olClient, store, upstream, m, logger)
	handler := NewHandler(cfg, olClient, router, engine, upstream, m, logger)

	proxySrv := httptest.NewServer(handler)
	t.Cleanup(func() {
		proxySrv.Close()
		_ = engine.Close()
		olSrv.Close()
		upSrv.Close()
	})

	return &testEnv{
		proxySrv:    proxySrv,
		openlistSrv: olSrv,
		upstreamSrv: upSrv,
		upstream:    up,
		engine:      engine,
		metrics:     m,
		cfg:         cfg,
	}
}

func TestRangeParsing(t *testing.T) {
	r, ok, err := ParseRange("bytes=0-1023", 4096)
	if err != nil || !ok || r.Start != 0 || r.End != 1023 {
		t.Fatalf("unexpected parse: %+v ok=%v err=%v", r, ok, err)
	}
	r, ok, err = ParseRange("bytes=3000-99999", 4096)
	if err != nil || !ok || r.Start != 3000 || r.End != 4095 {
		t.Fatalf("expected clamped end 4095: %+v ok=%v err=%v", r, ok, err)
	}
	r, ok, err = ParseRange("bytes=-500", 4096)
	if err != nil || !ok || r.Start != 3596 || r.End != 4095 {
		t.Fatalf("expected suffix 3596-4095: %+v ok=%v err=%v", r, ok, err)
	}
	r, ok, err = ParseRange("bytes=100-", 4096)
	if err != nil || !ok || r.Start != 100 || r.End != 4095 {
		t.Fatalf("expected open-ended 100-4095: %+v ok=%v err=%v", r, ok, err)
	}
	if _, _, err := ParseRange("bytes=4096-", 4096); err != ErrUnsatisfiableRange {
		t.Fatalf("expected ErrUnsatisfiableRange, got %v", err)
	}
	if _, _, err := ParseRange("bytes=-0", 4096); err != ErrUnsatisfiableRange {
		t.Fatalf("expected ErrUnsatisfiableRange for -0, got %v", err)
	}
}

func TestSingleflightCoalescing(t *testing.T) {
	data := makeDeterministicData(256 * 1024)
	env := setupTestEnv(t, data, func(cfg *config.Config) {
		cfg.Chunk.PrefetchWindow = 0 // isolate singleflight test on chunk 0
	}, func(up *mockUpstream) {
		up.latency = 120 * time.Millisecond
	})

	const workers = 16
	var wg sync.WaitGroup
	errs := make(chan error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			start := idx * 100
			end := start + 4095
			req, _ := http.NewRequest(http.MethodGet, env.proxySrv.URL+"/proxy/gd/movie.mkv", nil)
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				errs <- err
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusPartialContent {
				errs <- fmt.Errorf("expected 206, got %d", resp.StatusCode)
				return
			}
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				errs <- err
				return
			}
			if !bytes.Equal(body, data[start:end+1]) {
				errs <- fmt.Errorf("payload mismatch for worker %d", idx)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent request error: %v", err)
	}

	if hits := env.upstream.getChunkHits(0); hits != 1 {
		t.Fatalf("expected exactly 1 upstream request for chunk 0 via singleflight, got %d", hits)
	}
	if coalesced := env.metrics.SingleflightCoalesced.Load(); coalesced < workers-1 {
		t.Fatalf("expected at least %d coalesced requests, got %d", workers-1, coalesced)
	}
}

func TestSlidingWindowPrefetch(t *testing.T) {
	data := makeDeterministicData(6 * 64 * 1024) // 6 chunks
	env := setupTestEnv(t, data, func(cfg *config.Config) {
		cfg.Chunk.PrefetchWindow = 2
	}, nil)

	// Request chunk 0 -> triggers background prefetch of chunk 1 and chunk 2.
	req, _ := http.NewRequest(http.MethodGet, env.proxySrv.URL+"/proxy/gd/series.mkv", nil)
	req.Header.Set("Range", "bytes=0-1023")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET chunk 0: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent {
		t.Fatalf("expected 206, got %d", resp.StatusCode)
	}

	// Wait for background prefetch of chunks 1 & 2.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if env.metrics.PrefetchCompleted.Load() >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if got := env.metrics.PrefetchCompleted.Load(); got < 2 {
		t.Fatalf("expected >=2 prefetched chunks, got %d", got)
	}
	if hits3 := env.upstream.getChunkHits(3); hits3 != 0 {
		t.Fatalf("expected chunk 3 NOT to be prefetched for window=2, got %d", hits3)
	}

	// Verify chunks 1 and 2 are served from cache (X-Cache: HIT) without re-fetching chunks 1 or 2 from upstream.
	for _, chunkIdx := range []int64{1, 2} {
		off := chunkIdx * 64 * 1024
		r2, _ := http.NewRequest(http.MethodGet, env.proxySrv.URL+"/proxy/gd/series.mkv", nil)
		r2.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", off, off+511))
		resp2, err := http.DefaultClient.Do(r2)
		if err != nil {
			t.Fatalf("GET chunk %d: %v", chunkIdx, err)
		}
		body, _ := io.ReadAll(resp2.Body)
		_ = resp2.Body.Close()
		if resp2.Header.Get("X-Cache") != "HIT" {
			t.Fatalf("expected X-Cache HIT for prefetched chunk %d, got %q", chunkIdx, resp2.Header.Get("X-Cache"))
		}
		if !bytes.Equal(body, data[off:off+512]) {
			t.Fatalf("content mismatch for prefetched chunk %d", chunkIdx)
		}
		if hits := env.upstream.getChunkHits(chunkIdx); hits != 1 {
			t.Fatalf("expected chunk %d to have exactly 1 upstream fetch (initial prefetch), got %d", chunkIdx, hits)
		}
	}

	// Seek to chunk 4 -> should prefetch chunk 5 (and stop at EOF without chunk 6).
	seekOff := int64(4 * 64 * 1024)
	rSeek, _ := http.NewRequest(http.MethodGet, env.proxySrv.URL+"/proxy/gd/series.mkv", nil)
	rSeek.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", seekOff, seekOff+255))
	respSeek, err := http.DefaultClient.Do(rSeek)
	if err != nil {
		t.Fatalf("seek GET: %v", err)
	}
	_ = respSeek.Body.Close()

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if env.upstream.getChunkHits(5) >= 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if env.upstream.getChunkHits(5) != 1 {
		t.Fatalf("expected chunk 5 to be prefetched after seek to chunk 4, got %d", env.upstream.getChunkHits(5))
	}
}

func TestCrossChunkRangeSHA256(t *testing.T) {
	const totalLen = 5*64*1024 + 19321 // non-aligned partial tail chunk
	data := makeDeterministicData(totalLen)
	env := setupTestEnv(t, data, func(cfg *config.Config) {
		cfg.Cache.Mode = "hybrid"
		cfg.Cache.MaxMemorySize = config.ByteSize(4 * 64 * 1024)
	}, nil)

	cases := []struct {
		name      string
		rangeHdr  string
		wantStart int
		wantEnd   int
		wantCode  int
	}{
		{"cross_chunks_0_to_3", "bytes=12345-210000", 12345, 210000, http.StatusPartialContent},
		{"partial_tail_chunk", fmt.Sprintf("bytes=310000-%d", totalLen-1), 310000, totalLen - 1, http.StatusPartialContent},
		{"suffix_range", "bytes=-10000", totalLen - 10000, totalLen - 1, http.StatusPartialContent},
		{"open_ended_range", "bytes=100000-", 100000, totalLen - 1, http.StatusPartialContent},
		{"full_file_200", "", 0, totalLen - 1, http.StatusOK},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, _ := http.NewRequest(http.MethodGet, env.proxySrv.URL+"/proxy/gd/4k.mkv", nil)
			if tc.rangeHdr != "" {
				req.Header.Set("Range", tc.rangeHdr)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("request failed: %v", err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != tc.wantCode {
				t.Fatalf("expected HTTP %d, got %d", tc.wantCode, resp.StatusCode)
			}
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatalf("read body: %v", err)
			}
			expected := data[tc.wantStart : tc.wantEnd+1]
			if sha256HexBytes(body) != sha256HexBytes(expected) {
				t.Fatalf("SHA256 mismatch (got len=%d, want len=%d)", len(body), len(expected))
			}
		})
	}

	// Stitch sequential 17KB sub-range reads across entire file and verify SHA256.
	var stitched bytes.Buffer
	step := 17 * 1024
	for off := 0; off < totalLen; off += step {
		end := off + step - 1
		if end >= totalLen {
			end = totalLen - 1
		}
		req, _ := http.NewRequest(http.MethodGet, env.proxySrv.URL+"/proxy/gd/4k.mkv", nil)
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", off, end))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("subrange %d-%d: %v", off, end, err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		stitched.Write(b)
	}
	if sha256HexBytes(stitched.Bytes()) != sha256HexBytes(data) {
		t.Fatal("stitched sub-range SHA256 mismatch")
	}
}

func TestProxyLRUEvictionEndToEnd(t *testing.T) {
	data := makeDeterministicData(5 * 64 * 1024)
	env := setupTestEnv(t, data, func(cfg *config.Config) {
		cfg.Cache.MaxSize = config.ByteSize(3 * 64 * 1024)
		cfg.Chunk.PrefetchWindow = 0
	}, nil)

	for i := 0; i < 5; i++ {
		off := i * 64 * 1024
		req, _ := http.NewRequest(http.MethodGet, env.proxySrv.URL+"/proxy/onedrive/lru.mkv", nil)
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", off, off+1023))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET chunk %d: %v", i, err)
		}
		_ = resp.Body.Close()
	}

	stats := env.engine.CacheStats()
	if stats.BytesUsed > int64(3*64*1024) {
		t.Fatalf("cache bytes used %d exceeded max %d", stats.BytesUsed, 3*64*1024)
	}
	if stats.Evictions < 2 {
		t.Fatalf("expected at least 2 LRU evictions, got %d", stats.Evictions)
	}
}

func TestRange416AndHeadSupport(t *testing.T) {
	data := makeDeterministicData(2 * 64 * 1024)
	env := setupTestEnv(t, data, func(cfg *config.Config) {
		cfg.Chunk.PrefetchWindow = 2
	}, nil)

	// HEAD request should succeed without body and without triggering prefetch.
	headReq, _ := http.NewRequest(http.MethodHead, env.proxySrv.URL+"/proxy/gd/head.mkv", nil)
	headResp, err := http.DefaultClient.Do(headReq)
	if err != nil {
		t.Fatalf("HEAD failed: %v", err)
	}
	headBody, _ := io.ReadAll(headResp.Body)
	_ = headResp.Body.Close()
	if headResp.StatusCode != http.StatusOK || len(headBody) != 0 {
		t.Fatalf("unexpected HEAD response: status=%d bodyLen=%d", headResp.StatusCode, len(headBody))
	}
	if headResp.Header.Get("Content-Length") != strconv.Itoa(len(data)) {
		t.Fatalf("unexpected HEAD Content-Length: %q", headResp.Header.Get("Content-Length"))
	}
	time.Sleep(40 * time.Millisecond)
	if env.metrics.PrefetchEnqueued.Load() != 0 {
		t.Fatalf("expected HEAD not to trigger prefetch, got %d", env.metrics.PrefetchEnqueued.Load())
	}

	// Out-of-bounds Range -> 416.
	req416, _ := http.NewRequest(http.MethodGet, env.proxySrv.URL+"/proxy/gd/head.mkv", nil)
	req416.Header.Set("Range", "bytes=999999-")
	resp416, err := http.DefaultClient.Do(req416)
	if err != nil {
		t.Fatalf("416 request failed: %v", err)
	}
	_ = resp416.Body.Close()
	if resp416.StatusCode != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("expected 416, got %d", resp416.StatusCode)
	}
	if got := resp416.Header.Get("Content-Range"); got != fmt.Sprintf("bytes */%d", len(data)) {
		t.Fatalf("expected Content-Range bytes */%d, got %q", len(data), got)
	}
}

func TestClientCancelAllowsChunkCompletion(t *testing.T) {
	data := makeDeterministicData(128 * 1024)
	env := setupTestEnv(t, data, func(cfg *config.Config) {
		cfg.Chunk.DetachOnClientCancel = true
		cfg.Chunk.PrefetchWindow = 0
	}, func(up *mockUpstream) {
		up.latency = 180 * time.Millisecond
	})

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, env.proxySrv.URL+"/proxy/gd/cancel.mkv", nil)
	req.Header.Set("Range", "bytes=0-1023")
	_, err := http.DefaultClient.Do(req)
	if err == nil {
		t.Fatal("expected client request to cancel due to short timeout")
	}

	// Wait for the detached background download of chunk 0 to finish and populate cache.
	time.Sleep(280 * time.Millisecond)

	hitsBefore := env.upstream.getChunkHits(0)
	req2, _ := http.NewRequest(http.MethodGet, env.proxySrv.URL+"/proxy/gd/cancel.mkv", nil)
	req2.Header.Set("Range", "bytes=0-1023")
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("second request failed: %v", err)
	}
	body, _ := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()

	if resp2.Header.Get("X-Cache") != "HIT" {
		t.Fatalf("expected chunk 0 to be cached after client cancel, got %q", resp2.Header.Get("X-Cache"))
	}
	if !bytes.Equal(body, data[:1024]) {
		t.Fatal("cached chunk 0 content mismatch")
	}
	if env.upstream.getChunkHits(0) != hitsBefore {
		t.Fatal("expected 0 extra upstream calls after detached chunk completion")
	}
}

func TestUpstreamRetryOn429And503(t *testing.T) {
	data := makeDeterministicData(64 * 1024)
	env := setupTestEnv(t, data, func(cfg *config.Config) {
		cfg.Chunk.PrefetchWindow = 0
		cfg.Upstream.MaxRetries = 3
	}, func(up *mockUpstream) {
		up.failSequence = []int{http.StatusTooManyRequests, http.StatusServiceUnavailable}
	})

	req, _ := http.NewRequest(http.MethodGet, env.proxySrv.URL+"/proxy/gd/retry.mkv", nil)
	req.Header.Set("Range", "bytes=0-4095")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("retry request failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusPartialContent {
		t.Fatalf("expected 206 after retries, got %d", resp.StatusCode)
	}
	if !bytes.Equal(body, data[:4096]) {
		t.Fatal("body mismatch after retries")
	}
	if env.metrics.UpstreamRetriesTotal.Load() < 2 {
		t.Fatalf("expected >=2 retries recorded, got %d", env.metrics.UpstreamRetriesTotal.Load())
	}
}

func TestRoutingDirect302AndHeaderProtection(t *testing.T) {
	data := makeDeterministicData(64 * 1024)
	env := setupTestEnv(t, data, func(cfg *config.Config) {
		cfg.Routing.DefaultMode = "direct"
		cfg.Routing.ProxyDomains = nil
		cfg.Routing.ForceDirectWithHeaders = false
		cfg.Chunk.PrefetchWindow = 0
	}, nil)

	noRedirectClient := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	// 1. OneDrive-style link (no custom auth headers) + default_mode=direct -> 302 redirect.
	resp302, err := noRedirectClient.Get(env.proxySrv.URL + "/proxy/onedrive/video.mkv")
	if err != nil {
		t.Fatalf("302 request failed: %v", err)
	}
	_ = resp302.Body.Close()
	if resp302.StatusCode != http.StatusFound {
		t.Fatalf("expected 302 Found, got %d", resp302.StatusCode)
	}
	if !strings.HasPrefix(resp302.Header.Get("Location"), env.upstreamSrv.URL) {
		t.Fatalf("unexpected Location header: %q", resp302.Header.Get("Location"))
	}

	// 2. Google Drive-style link with Authorization header MUST stay in proxy mode (never 302!).
	respProxy, err := noRedirectClient.Get(env.proxySrv.URL + "/proxy/gd-auth/video.mkv")
	if err != nil {
		t.Fatalf("gd-auth request failed: %v", err)
	}
	body, _ := io.ReadAll(respProxy.Body)
	_ = respProxy.Body.Close()
	if respProxy.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK via proxy protection when headers present, got %d", respProxy.StatusCode)
	}
	if !bytes.Equal(body, data) {
		t.Fatal("gd-auth proxied content mismatch")
	}
}

func TestSignAuthAndObservabilityEndpoints(t *testing.T) {
	data := makeDeterministicData(64 * 1024)
	env := setupTestEnv(t, data, func(cfg *config.Config) {
		cfg.OpenList.DisableSign = false
		cfg.Chunk.PrefetchWindow = 0
	}, nil)

	// Missing sign -> 401.
	resp, err := http.Get(env.proxySrv.URL + "/proxy/gd/signed.mkv")
	if err != nil {
		t.Fatalf("unsigned GET failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without sign, got %d", resp.StatusCode)
	}

	// Valid sign -> 200.
	sign := openlist.GenerateSign(env.cfg.OpenList.SignSecret, "/gd/signed.mkv", 0)
	respOK, err := http.Get(env.proxySrv.URL + "/proxy/gd/signed.mkv?sign=" + sign)
	if err != nil {
		t.Fatalf("signed GET failed: %v", err)
	}
	_ = respOK.Body.Close()
	if respOK.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 with valid sign, got %d", respOK.StatusCode)
	}

	// /healthz
	hz, err := http.Get(env.proxySrv.URL + "/healthz")
	if err != nil {
		t.Fatalf("/healthz failed: %v", err)
	}
	_ = hz.Body.Close()
	if hz.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /healthz, got %d", hz.StatusCode)
	}

	// /metrics
	mt, err := http.Get(env.proxySrv.URL + "/metrics")
	if err != nil {
		t.Fatalf("/metrics failed: %v", err)
	}
	defer mt.Body.Close()
	if mt.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /metrics, got %d", mt.StatusCode)
	}
	var snap metrics.Snapshot
	if err := json.NewDecoder(mt.Body).Decode(&snap); err != nil {
		t.Fatalf("decode /metrics JSON: %v", err)
	}
	if snap.RequestsTotal < 2 {
		t.Fatalf("expected RequestsTotal >= 2, got %d", snap.RequestsTotal)
	}
}
