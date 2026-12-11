package openlist

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/YoghurtGuy/openlistProxy/internal/metrics"
)

// LinkInfo holds the resolved upstream direct URL, required headers, and metadata from OpenList /api/fs/link.
type LinkInfo struct {
	URL           string
	Header        http.Header
	ContentLength int64
	Concurrency   int
	PartSize      int
	FetchedAt     time.Time
	ExpiresAt     time.Time
}

// Clone returns a deep copy of LinkInfo so callers cannot mutate cached headers.
func (l *LinkInfo) Clone() *LinkInfo {
	if l == nil {
		return nil
	}
	var hdr http.Header
	if l.Header != nil {
		hdr = l.Header.Clone()
	}
	return &LinkInfo{
		URL:           l.URL,
		Header:        hdr,
		ContentLength: l.ContentLength,
		Concurrency:   l.Concurrency,
		PartSize:      l.PartSize,
		FetchedAt:     l.FetchedAt,
		ExpiresAt:     l.ExpiresAt,
	}
}

// flexHeader decodes OpenList's header JSON field, supporting both map[string][]string and map[string]string.
type flexHeader struct {
	Header http.Header
}

func (f *flexHeader) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		f.Header = nil
		return nil
	}
	var multi map[string][]string
	if err := json.Unmarshal(trimmed, &multi); err == nil {
		h := make(http.Header, len(multi))
		for k, vals := range multi {
			for _, v := range vals {
				h.Add(k, v)
			}
		}
		f.Header = h
		return nil
	}
	var single map[string]string
	if err := json.Unmarshal(trimmed, &single); err == nil {
		h := make(http.Header, len(single))
		for k, v := range single {
			h.Set(k, v)
		}
		f.Header = h
		return nil
	}
	return fmt.Errorf("unsupported openlist link header JSON: %s", string(trimmed))
}

type fsLinkRequest struct {
	Path string `json:"path"`
}

type fsLinkResponse struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    struct {
		URL           string     `json:"url"`
		Header        flexHeader `json:"header"`
		Concurrency   int        `json:"concurrency"`
		PartSize      int        `json:"part_size"`
		ContentLength int64      `json:"content_length"`
	} `json:"data"`
}

// Client queries OpenList's POST /api/fs/link endpoint with short-lived memory caching and singleflight coalescing.
type Client struct {
	baseURL        string
	token          string
	ttl            time.Duration
	requestTimeout time.Duration
	httpClient     *http.Client
	metrics        *metrics.Collector

	mu    sync.RWMutex
	cache map[string]*LinkInfo
	sf    singleflight.Group
}

// NewClient constructs an OpenList API client.
func NewClient(baseURL, token string, ttl, requestTimeout time.Duration, httpClient *http.Client, m *metrics.Collector) *Client {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: requestTimeout}
	}
	if requestTimeout <= 0 {
		requestTimeout = 15 * time.Second
	}
	return &Client{
		baseURL:        baseURL,
		token:          token,
		ttl:            ttl,
		requestTimeout: requestTimeout,
		httpClient:     httpClient,
		metrics:        m,
		cache:          make(map[string]*LinkInfo),
	}
}

// ResolveLink retrieves the upstream direct link for reqPath, using the short-lived cache unless forceRefresh is true.
func (c *Client) ResolveLink(ctx context.Context, reqPath string, forceRefresh bool) (*LinkInfo, error) {
	now := time.Now()
	if !forceRefresh && c.ttl > 0 {
		c.mu.RLock()
		cached, ok := c.cache[reqPath]
		c.mu.RUnlock()
		if ok && now.Before(cached.ExpiresAt) {
			if c.metrics != nil {
				c.metrics.LinkCacheHits.Add(1)
			}
			return cached.Clone(), nil
		}
	}

	if forceRefresh {
		c.Invalidate(reqPath)
	}

	ch := c.sf.DoChan(reqPath, func() (any, error) {
		if c.metrics != nil {
			c.metrics.LinkCacheMisses.Add(1)
		}
		fetchCtx, cancel := context.WithTimeout(context.Background(), c.requestTimeout)
		defer cancel()

		info, err := c.fetchLink(fetchCtx, reqPath)
		if err != nil {
			return nil, err
		}
		if c.ttl > 0 {
			c.mu.Lock()
			c.cache[reqPath] = info.Clone()
			c.mu.Unlock()
		}
		return info, nil
	})

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return nil, res.Err
		}
		return res.Val.(*LinkInfo).Clone(), nil
	}
}

// Invalidate removes a cached link entry so the next lookup refreshes from OpenList.
func (c *Client) Invalidate(reqPath string) {
	c.mu.Lock()
	delete(c.cache, reqPath)
	c.mu.Unlock()
}

// PurgeExpired removes expired entries from the in-memory link cache.
func (c *Client) PurgeExpired() int {
	now := time.Now()
	removed := 0
	c.mu.Lock()
	for k, v := range c.cache {
		if !now.Before(v.ExpiresAt) {
			delete(c.cache, k)
			removed++
		}
	}
	c.mu.Unlock()
	return removed
}

func (c *Client) fetchLink(ctx context.Context, reqPath string) (*LinkInfo, error) {
	bodyBytes, err := json.Marshal(fsLinkRequest{Path: reqPath})
	if err != nil {
		return nil, fmt.Errorf("marshal fs/link request: %w", err)
	}
	endpoint := c.baseURL + "/api/fs/link"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("build fs/link request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.token != "" {
		// OpenList compares Authorization header verbatim against its configured Token.
		req.Header.Set("Authorization", c.token)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("call openlist fs/link: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return nil, fmt.Errorf("read openlist fs/link response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("openlist fs/link HTTP %d: %s", resp.StatusCode, string(respBody))
	}

	var parsed fsLinkResponse
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		return nil, fmt.Errorf("decode openlist fs/link response: %w", err)
	}
	if parsed.Code != http.StatusOK {
		return nil, fmt.Errorf("openlist fs/link error code %d: %s", parsed.Code, parsed.Message)
	}
	if parsed.Data.URL == "" {
		return nil, fmt.Errorf("openlist fs/link returned empty url for %q", reqPath)
	}

	now := time.Now()
	return &LinkInfo{
		URL:           parsed.Data.URL,
		Header:        parsed.Data.Header.Header,
		ContentLength: parsed.Data.ContentLength,
		Concurrency:   parsed.Data.Concurrency,
		PartSize:      parsed.Data.PartSize,
		FetchedAt:     now,
		ExpiresAt:     now.Add(c.ttl),
	}, nil
}
