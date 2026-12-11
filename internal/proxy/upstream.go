package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sync/semaphore"

	"github.com/YoghurtGuy/openlistProxy/internal/config"
	"github.com/YoghurtGuy/openlistProxy/internal/metrics"
	"github.com/YoghurtGuy/openlistProxy/internal/openlist"
)

var (
	// ErrRangeNotSupported indicates the upstream ignored Range or returned an unknown total length.
	ErrRangeNotSupported = errors.New("upstream does not support byte ranges or length unknown")
)

// UpstreamRangeError indicates upstream returned 416 Range Not Satisfiable.
type UpstreamRangeError struct {
	TotalSize int64
}

func (e *UpstreamRangeError) Error() string {
	return fmt.Sprintf("upstream returned 416 range not satisfiable (total=%d)", e.TotalSize)
}

// FileMeta caches upstream object metadata discovered from HEAD or 206 responses.
type FileMeta struct {
	TotalSize      int64
	ContentType    string
	ETag           string
	LastModified   string
	RangeSupported bool
	ExpiresAt      time.Time
}

// ChunkFetchResult holds downloaded chunk bytes and discovered file metadata.
type ChunkFetchResult struct {
	Data []byte
	Meta FileMeta
}

// LinkResolver resolves and optionally force-refreshes upstream links from OpenList.
type LinkResolver func(ctx context.Context, forceRefresh bool) (*openlist.LinkInfo, error)

// UpstreamClient manages pooled HTTP/2 upstream requests, concurrency limits, and 429/5xx retries.
type UpstreamClient struct {
	cfg        config.UpstreamConfig
	httpClient *http.Client
	sem        *semaphore.Weighted
	metrics    *metrics.Collector
}

// NewUpstreamClient creates a shared HTTP/2-capable UpstreamClient.
func NewUpstreamClient(cfg config.UpstreamConfig, m *metrics.Collector) *UpstreamClient {
	dialer := &net.Dialer{
		Timeout:   cfg.DialTimeout.Std(),
		KeepAlive: 30 * time.Second,
	}
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          cfg.MaxIdleConns,
		MaxIdleConnsPerHost:   cfg.MaxIdleConnsPerHost,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   cfg.TLSHandshakeTimeout.Std(),
		ResponseHeaderTimeout: cfg.ResponseHeaderTimeout.Std(),
		ExpectContinueTimeout: 1 * time.Second,
		// Critical: prevent Go from transparently adding Accept-Encoding: gzip and altering byte offsets.
		DisableCompression: true,
	}
	client := &http.Client{
		Transport: transport,
		// Do not set a short overall client timeout; large chunks on slow links are bounded via chunk_timeout or context.
		Timeout: 0,
	}
	return &UpstreamClient{
		cfg:        cfg,
		httpClient: client,
		sem:        semaphore.NewWeighted(int64(cfg.MaxConcurrency)),
		metrics:    m,
	}
}

// HTTPClient returns the underlying shared HTTP client.
func (u *UpstreamClient) HTTPClient() *http.Client {
	return u.httpClient
}

// CloseIdleConnections releases idle pooled upstream connections.
func (u *UpstreamClient) CloseIdleConnections() {
	u.httpClient.CloseIdleConnections()
}

// ProbeMeta fetches file metadata using HEAD, falling back to GET Range: bytes=0-0 if HEAD is unsupported.
func (u *UpstreamClient) ProbeMeta(ctx context.Context, resolve LinkResolver) (*FileMeta, error) {
	if err := u.sem.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	defer u.sem.Release(1)
	if u.metrics != nil {
		u.metrics.UpstreamActiveFetches.Add(1)
		defer u.metrics.UpstreamActiveFetches.Add(-1)
	}

	link, err := resolve(ctx, false)
	if err != nil {
		return nil, err
	}

	// Attempt HEAD first.
	meta, tryRangeZero, err := u.doHeadProbe(ctx, link)
	if err == nil && !tryRangeZero {
		if meta.TotalSize <= 0 && link.ContentLength > 0 {
			meta.TotalSize = link.ContentLength
		}
		return meta, nil
	}

	// If HEAD returned 401/403, refresh link once before trying again.
	if tryRangeZero && err == nil {
		// Fall through to Range: bytes=0-0 probe.
	} else if err != nil {
		return nil, err
	}

	refreshed := false
	for attempt := 0; attempt <= u.cfg.MaxRetries; attempt++ {
		req, err := u.newRequest(ctx, http.MethodGet, link)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Range", "bytes=0-0")
		if u.metrics != nil {
			u.metrics.UpstreamRequestsTotal.Add(1)
		}
		resp, err := u.httpClient.Do(req)
		if err != nil {
			if attempt < u.cfg.MaxRetries && isRetryableError(err) {
				u.countRetry()
				if sleepErr := sleepWithContext(ctx, u.backoffDelay(attempt, nil)); sleepErr != nil {
					return nil, sleepErr
				}
				continue
			}
			return nil, err
		}

		if (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden) && !refreshed {
			drainAndClose(resp.Body, 4096)
			refreshed = true
			newLink, rErr := resolve(ctx, true)
			if rErr == nil {
				link = newLink
				continue
			}
			return nil, fmt.Errorf("upstream %d and refresh failed: %w", resp.StatusCode, rErr)
		}

		if isRetryableStatus(resp.StatusCode) && attempt < u.cfg.MaxRetries {
			delay := u.backoffDelay(attempt, resp)
			drainAndClose(resp.Body, 4096)
			u.countRetry()
			if sleepErr := sleepWithContext(ctx, delay); sleepErr != nil {
				return nil, sleepErr
			}
			continue
		}

		switch resp.StatusCode {
		case http.StatusPartialContent:
			_, _, total, ok := ParseContentRange(resp.Header.Get("Content-Range"))
			drainAndClose(resp.Body, 64)
			if !ok || total < 0 {
				total = link.ContentLength
				if total <= 0 {
					return nil, ErrRangeNotSupported
				}
			}
			return &FileMeta{
				TotalSize:      total,
				ContentType:    resp.Header.Get("Content-Type"),
				ETag:           resp.Header.Get("ETag"),
				LastModified:   resp.Header.Get("Last-Modified"),
				RangeSupported: true,
			}, nil
		case http.StatusOK:
			// Upstream ignored Range; still capture Content-Length if known.
			cl := resp.ContentLength
			if cl < 0 {
				cl = link.ContentLength
			}
			_ = resp.Body.Close()
			return &FileMeta{
				TotalSize:      cl,
				ContentType:    resp.Header.Get("Content-Type"),
				ETag:           resp.Header.Get("ETag"),
				LastModified:   resp.Header.Get("Last-Modified"),
				RangeSupported: false,
			}, nil
		case http.StatusRequestedRangeNotSatisfiable:
			// Likely a 0-byte file!
			_, _, total, ok := ParseContentRange(resp.Header.Get("Content-Range"))
			drainAndClose(resp.Body, 4096)
			if ok && total == 0 {
				return &FileMeta{
					TotalSize:      0,
					ContentType:    resp.Header.Get("Content-Type"),
					ETag:           resp.Header.Get("ETag"),
					LastModified:   resp.Header.Get("Last-Modified"),
					RangeSupported: true,
				}, nil
			}
			return nil, &UpstreamRangeError{TotalSize: total}
		default:
			drainAndClose(resp.Body, 4096)
			return nil, fmt.Errorf("upstream probe failed with HTTP %d", resp.StatusCode)
		}
	}

	return nil, errors.New("upstream probe exhausted retries")
}

func (u *UpstreamClient) doHeadProbe(ctx context.Context, link *openlist.LinkInfo) (*FileMeta, bool, error) {
	req, err := u.newRequest(ctx, http.MethodHead, link)
	if err != nil {
		return nil, false, err
	}
	if u.metrics != nil {
		u.metrics.UpstreamRequestsTotal.Add(1)
	}
	resp, err := u.httpClient.Do(req)
	if err != nil {
		return nil, true, nil
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusOK && resp.ContentLength >= 0 {
		rangeOK := !strings.EqualFold(resp.Header.Get("Accept-Ranges"), "none")
		return &FileMeta{
			TotalSize:      resp.ContentLength,
			ContentType:    resp.Header.Get("Content-Type"),
			ETag:           resp.Header.Get("ETag"),
			LastModified:   resp.Header.Get("Last-Modified"),
			RangeSupported: rangeOK,
		}, false, nil
	}
	return nil, true, nil
}

// FetchChunk downloads the byte range [chunkStart, chunkEnd] from upstream with retry and link-refresh handling.
func (u *UpstreamClient) FetchChunk(ctx context.Context, chunkStart, chunkEnd int64, resolve LinkResolver) (*ChunkFetchResult, error) {
	if err := u.sem.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	defer u.sem.Release(1)
	if u.metrics != nil {
		u.metrics.UpstreamActiveFetches.Add(1)
		defer u.metrics.UpstreamActiveFetches.Add(-1)
	}

	link, err := resolve(ctx, false)
	if err != nil {
		return nil, err
	}

	refreshed := false
	for attempt := 0; attempt <= u.cfg.MaxRetries; attempt++ {
		req, err := u.newRequest(ctx, http.MethodGet, link)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", chunkStart, chunkEnd))
		if u.metrics != nil {
			u.metrics.UpstreamRequestsTotal.Add(1)
		}

		resp, err := u.httpClient.Do(req)
		if err != nil {
			if attempt < u.cfg.MaxRetries && isRetryableError(err) {
				u.countRetry()
				if sleepErr := sleepWithContext(ctx, u.backoffDelay(attempt, nil)); sleepErr != nil {
					return nil, sleepErr
				}
				continue
			}
			return nil, fmt.Errorf("upstream fetch chunk [%d-%d]: %w", chunkStart, chunkEnd, err)
		}

		if (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden) && !refreshed {
			drainAndClose(resp.Body, 4096)
			refreshed = true
			newLink, rErr := resolve(ctx, true)
			if rErr != nil {
				return nil, fmt.Errorf("upstream %d and refresh failed: %w", resp.StatusCode, rErr)
			}
			link = newLink
			continue
		}

		if isRetryableStatus(resp.StatusCode) && attempt < u.cfg.MaxRetries {
			delay := u.backoffDelay(attempt, resp)
			drainAndClose(resp.Body, 4096)
			u.countRetry()
			if sleepErr := sleepWithContext(ctx, delay); sleepErr != nil {
				return nil, sleepErr
			}
			continue
		}

		switch resp.StatusCode {
		case http.StatusPartialContent:
			rStart, rEnd, total, ok := ParseContentRange(resp.Header.Get("Content-Range"))
			if !ok || rStart != chunkStart || rEnd < rStart {
				_ = resp.Body.Close()
				return nil, fmt.Errorf("unexpected upstream Content-Range %q for requested start %d", resp.Header.Get("Content-Range"), chunkStart)
			}
			if total < 0 && link.ContentLength > 0 {
				total = link.ContentLength
			}
			expectedLen := rEnd - rStart + 1
			maxChunkLen := chunkEnd - chunkStart + 1
			if expectedLen > maxChunkLen {
				_ = resp.Body.Close()
				return nil, fmt.Errorf("upstream returned larger range (%d) than requested (%d)", expectedLen, maxChunkLen)
			}

			data, readErr := readExactChunk(resp.Body, expectedLen)
			_ = resp.Body.Close()
			if readErr != nil {
				if attempt < u.cfg.MaxRetries && ctx.Err() == nil {
					u.countRetry()
					if sleepErr := sleepWithContext(ctx, u.backoffDelay(attempt, nil)); sleepErr != nil {
						return nil, sleepErr
					}
					continue
				}
				return nil, fmt.Errorf("read upstream chunk body: %w", readErr)
			}
			if u.metrics != nil {
				u.metrics.UpstreamBytesDownloaded.Add(int64(len(data)))
			}
			return &ChunkFetchResult{
				Data: data,
				Meta: FileMeta{
					TotalSize:      total,
					ContentType:    resp.Header.Get("Content-Type"),
					ETag:           resp.Header.Get("ETag"),
					LastModified:   resp.Header.Get("Last-Modified"),
					RangeSupported: true,
				},
			}, nil

		case http.StatusOK:
			// Some upstreams return 200 OK for small files or when ignoring Range.
			maxChunkLen := chunkEnd - chunkStart + 1
			if chunkStart == 0 && resp.ContentLength >= 0 && resp.ContentLength <= maxChunkLen {
				data, readErr := readExactChunk(resp.Body, resp.ContentLength)
				_ = resp.Body.Close()
				if readErr != nil {
					if attempt < u.cfg.MaxRetries && ctx.Err() == nil {
						u.countRetry()
						if sleepErr := sleepWithContext(ctx, u.backoffDelay(attempt, nil)); sleepErr != nil {
							return nil, sleepErr
						}
						continue
					}
					return nil, fmt.Errorf("read upstream 200 small-file body: %w", readErr)
				}
				if u.metrics != nil {
					u.metrics.UpstreamBytesDownloaded.Add(int64(len(data)))
				}
				return &ChunkFetchResult{
					Data: data,
					Meta: FileMeta{
						TotalSize:      resp.ContentLength,
						ContentType:    resp.Header.Get("Content-Type"),
						ETag:           resp.Header.Get("ETag"),
						LastModified:   resp.Header.Get("Last-Modified"),
						RangeSupported: true,
					},
				}, nil
			}
			_ = resp.Body.Close()
			return nil, ErrRangeNotSupported

		case http.StatusRequestedRangeNotSatisfiable:
			_, _, total, ok := ParseContentRange(resp.Header.Get("Content-Range"))
			drainAndClose(resp.Body, 4096)
			if !ok {
				total = link.ContentLength
			}
			return nil, &UpstreamRangeError{TotalSize: total}

		default:
			drainAndClose(resp.Body, 4096)
			return nil, fmt.Errorf("upstream returned unexpected status %d", resp.StatusCode)
		}
	}

	return nil, fmt.Errorf("upstream exhausted %d retries for chunk [%d-%d]", u.cfg.MaxRetries, chunkStart, chunkEnd)
}

// PassthroughStream transparently proxies the request directly to upstream when Range chunking is unavailable.
func (u *UpstreamClient) PassthroughStream(ctx context.Context, w http.ResponseWriter, r *http.Request, resolve LinkResolver) error {
	link, err := resolve(ctx, false)
	if err != nil {
		return err
	}
	req, err := u.newRequest(ctx, r.Method, link)
	if err != nil {
		return err
	}
	if rng := r.Header.Get("Range"); rng != "" {
		req.Header.Set("Range", rng)
	}
	if u.metrics != nil {
		u.metrics.UpstreamRequestsTotal.Add(1)
	}
	resp, err := u.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	for k, vals := range resp.Header {
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.Header().Set("X-Cache", "BYPASS")
	w.WriteHeader(resp.StatusCode)
	if r.Method == http.MethodHead {
		return nil
	}
	n, err := io.Copy(w, resp.Body)
	if u.metrics != nil && n > 0 {
		u.metrics.UpstreamBytesDownloaded.Add(n)
	}
	return err
}

func (u *UpstreamClient) newRequest(ctx context.Context, method string, link *openlist.LinkInfo) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, link.URL, nil)
	if err != nil {
		return nil, err
	}
	for k, vals := range link.Header {
		for _, v := range vals {
			req.Header.Add(k, v)
		}
	}
	if req.Header.Get("User-Agent") == "" && u.cfg.UserAgent != "" {
		req.Header.Set("User-Agent", u.cfg.UserAgent)
	}
	return req, nil
}

func (u *UpstreamClient) countRetry() {
	if u.metrics != nil {
		u.metrics.UpstreamRetriesTotal.Add(1)
	}
}

func (u *UpstreamClient) backoffDelay(attempt int, resp *http.Response) time.Duration {
	if resp != nil {
		if ra := strings.TrimSpace(resp.Header.Get("Retry-After")); ra != "" {
			if secs, err := strconv.ParseInt(ra, 10, 64); err == nil && secs >= 0 {
				d := time.Duration(secs) * time.Second
				if max := u.cfg.RetryMaxDelay.Std(); max > 0 && d > max {
					return max
				}
				return d
			}
		}
	}
	base := u.cfg.RetryBaseDelay.Std()
	if base <= 0 {
		base = 200 * time.Millisecond
	}
	maxD := u.cfg.RetryMaxDelay.Std()
	if maxD <= 0 {
		maxD = 10 * time.Second
	}
	delay := base << uint(attempt)
	if delay > maxD || delay <= 0 {
		delay = maxD
	}
	// Full jitter between 50% and 100% of delay.
	half := delay / 2
	if half <= 0 {
		return delay
	}
	return half + time.Duration(rand.Int64N(int64(half)+1))
}

func readExactChunk(r io.Reader, expected int64) ([]byte, error) {
	if expected == 0 {
		return []byte{}, nil
	}
	buf := make([]byte, expected)
	n, err := io.ReadFull(r, buf)
	if err != nil {
		return nil, fmt.Errorf("read %d/%d bytes: %w", n, expected, err)
	}
	return buf, nil
}

func isRetryableStatus(code int) bool {
	return code == http.StatusTooManyRequests ||
		code == http.StatusInternalServerError ||
		code == http.StatusBadGateway ||
		code == http.StatusServiceUnavailable ||
		code == http.StatusGatewayTimeout
}

func isRetryableError(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	return errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF)
}

func drainAndClose(body io.ReadCloser, limit int64) {
	_, _ = io.CopyN(io.Discard, body, limit)
	_ = body.Close()
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
