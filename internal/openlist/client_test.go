package openlist

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YoghurtGuy/openlistProxy/internal/metrics"
)

func TestSignVerifyAndPathCleaning(t *testing.T) {
	secret := "openlist-secret-token"
	reqPath := "/GoogleDrive/Movies/测试电影 (2025).mkv"
	now := time.Unix(1700000000, 0)

	// Non-expiring sign (expire=0)
	s0 := GenerateSign(secret, reqPath, 0)
	if err := VerifySign(secret, reqPath, s0, now); err != nil {
		t.Fatalf("expected valid expire=0 sign, got: %v", err)
	}
	// Trailing slash tolerance matching OpenList middleware
	if err := VerifySign(secret, reqPath, s0+"/", now); err != nil {
		t.Fatalf("expected trailing slash tolerance, got: %v", err)
	}

	// Future expiration
	sFuture := GenerateSign(secret, reqPath, now.Add(5*time.Minute).Unix())
	if err := VerifySign(secret, reqPath, sFuture, now); err != nil {
		t.Fatalf("expected valid future sign, got: %v", err)
	}

	// Expired
	sPast := GenerateSign(secret, reqPath, now.Add(-1*time.Second).Unix())
	if err := VerifySign(secret, reqPath, sPast, now); !errors.Is(err, ErrSignExpired) {
		t.Fatalf("expected ErrSignExpired, got: %v", err)
	}

	// Tampered path
	if err := VerifySign(secret, "/other/file.mkv", s0, now); !errors.Is(err, ErrSignInvalid) {
		t.Fatalf("expected ErrSignInvalid, got: %v", err)
	}

	// Missing
	if err := VerifySign(secret, reqPath, "", now); !errors.Is(err, ErrSignMissing) {
		t.Fatalf("expected ErrSignMissing, got: %v", err)
	}

	// Path cleaning
	cleaned, err := CleanProxyPath("/gd/Movies/Avatar.mkv")
	if err != nil || cleaned != "/gd/Movies/Avatar.mkv" {
		t.Fatalf("unexpected clean path: %q, err=%v", cleaned, err)
	}
	if _, err := CleanProxyPath("/gd/../../etc/passwd"); !errors.Is(err, ErrInvalidPath) {
		t.Fatalf("expected ErrInvalidPath for traversal, got: %v", err)
	}
	if _, err := CleanProxyPath("/"); !errors.Is(err, ErrInvalidPath) {
		t.Fatalf("expected ErrInvalidPath for root, got: %v", err)
	}
}

func TestClientResolveLinkCacheAndSingleflight(t *testing.T) {
	var calls atomic.Int32
	var useSingleValueHeader atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/fs/link" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "admin-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var req fsLinkRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		n := calls.Add(1)
		time.Sleep(40 * time.Millisecond)

		var hdr any = map[string][]string{
			"Authorization": {"Bearer gd-access-token"},
		}
		if useSingleValueHeader.Load() {
			hdr = map[string]string{
				"Authorization": "Bearer single-hdr",
			}
		}

		_ = json.NewEncoder(w).Encode(map[string]any{
			"code":    200,
			"message": "success",
			"data": map[string]any{
				"url":            "https://cdn.example.com/file?call=" + string(rune('0'+n)),
				"header":         hdr,
				"content_length": 123456,
			},
		})
	}))
	defer srv.Close()

	m := metrics.NewCollector()
	client := NewClient(srv.URL, "admin-token", 80*time.Millisecond, 5*time.Second, nil, m)

	// Concurrent calls should coalesce into 1 upstream /api/fs/link call.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			info, err := client.ResolveLink(context.Background(), "/gd/movie.mkv", false)
			if err != nil {
				t.Errorf("ResolveLink failed: %v", err)
				return
			}
			if info.Header.Get("Authorization") != "Bearer gd-access-token" {
				t.Errorf("unexpected auth header: %q", info.Header.Get("Authorization"))
			}
			if info.ContentLength != 123456 {
				t.Errorf("unexpected content_length: %d", info.ContentLength)
			}
		}()
	}
	wg.Wait()

	if got := calls.Load(); got != 1 {
		t.Fatalf("expected 1 OpenList API call via singleflight, got %d", got)
	}

	// Subsequent call within TTL hits memory cache.
	if _, err := client.ResolveLink(context.Background(), "/gd/movie.mkv", false); err != nil {
		t.Fatalf("cached ResolveLink failed: %v", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected cache hit with still 1 API call, got %d", got)
	}

	// Wait for TTL expiry and verify map[string]string header variant.
	useSingleValueHeader.Store(true)
	time.Sleep(100 * time.Millisecond)
	info, err := client.ResolveLink(context.Background(), "/gd/movie.mkv", false)
	if err != nil {
		t.Fatalf("expired ResolveLink failed: %v", err)
	}
	if info.Header.Get("Authorization") != "Bearer single-hdr" {
		t.Fatalf("expected single-value header after refresh, got %q", info.Header.Get("Authorization"))
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("expected 2 API calls after TTL expiry, got %d", got)
	}

	// Invalidate forces immediate refresh.
	client.Invalidate("/gd/movie.mkv")
	if _, err := client.ResolveLink(context.Background(), "/gd/movie.mkv", false); err != nil {
		t.Fatalf("post-invalidate ResolveLink failed: %v", err)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("expected 3 API calls after Invalidate, got %d", got)
	}
}
