package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/YoghurtGuy/openlistProxy/internal/config"
	"github.com/YoghurtGuy/openlistProxy/internal/metrics"
	"github.com/YoghurtGuy/openlistProxy/internal/openlist"
)

var copyBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 64*1024)
		return &buf
	},
}

// Handler serves /healthz, /metrics, and media proxy requests (/proxy/<path>).
type Handler struct {
	cfg      *config.Config
	olClient *openlist.Client
	router   *Router
	engine   *Engine
	upstream *UpstreamClient
	metrics  *metrics.Collector
	logger   *slog.Logger
}

// NewHandler creates the HTTP handler for MediaStreamProxy.
func NewHandler(
	cfg *config.Config,
	olClient *openlist.Client,
	router *Router,
	engine *Engine,
	upstream *UpstreamClient,
	m *metrics.Collector,
	logger *slog.Logger,
) *Handler {
	if logger == nil {
		logger = slog.Default()
	}
	return &Handler{
		cfg:      cfg,
		olClient: olClient,
		router:   router,
		engine:   engine,
		upstream: upstream,
		metrics:  m,
		logger:   logger,
	}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/healthz":
		h.handleHealthz(w, r)
		return
	case "/metrics":
		h.handleMetrics(w, r)
		return
	}

	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	rawMediaPath, ok := h.extractMediaPath(r.URL.Path)
	if !ok {
		http.NotFound(w, r)
		return
	}

	if h.metrics != nil {
		h.metrics.RequestsTotal.Add(1)
	}

	reqPath, err := openlist.CleanProxyPath(rawMediaPath)
	if err != nil {
		h.countError()
		http.Error(w, "invalid path", http.StatusBadRequest)
		return
	}

	if !h.cfg.OpenList.DisableSign {
		sign := r.URL.Query().Get("sign")
		if err := openlist.VerifySign(h.cfg.OpenList.SignSecret, reqPath, sign, time.Now()); err != nil {
			h.countError()
			http.Error(w, fmt.Sprintf("unauthorized: %v", err), http.StatusUnauthorized)
			return
		}
	}

	link, err := h.olClient.ResolveLink(r.Context(), reqPath, false)
	if err != nil {
		h.countError()
		h.logger.Error("failed to resolve openlist link",
			slog.String("path", reqPath),
			slog.Any("err", err),
		)
		http.Error(w, "upstream openlist link error", http.StatusBadGateway)
		return
	}

	mode, reason := h.router.Decide(r, reqPath, link)
	if mode == ModeDirect302 {
		if h.metrics != nil {
			h.metrics.RequestsDirect302.Add(1)
		}
		h.logger.Info("redirecting request directly to upstream",
			slog.String("event", "REDIRECT_302"),
			slog.String("path", reqPath),
			slog.String("reason", reason),
		)
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Cache-Control", "max-age=0, no-cache, no-store, must-revalidate")
		http.Redirect(w, r, link.URL, http.StatusFound)
		return
	}

	if h.metrics != nil {
		h.metrics.RequestsProxy.Add(1)
	}

	if r.Method == http.MethodHead {
		h.handleHead(w, r, reqPath)
		return
	}
	h.handleGet(w, r, reqPath)
}

func (h *Handler) extractMediaPath(urlPath string) (string, bool) {
	prefix := h.cfg.Server.ProxyPrefix
	if urlPath == prefix {
		return "", false
	}
	if strings.HasPrefix(urlPath, prefix+"/") {
		raw := strings.TrimPrefix(urlPath, prefix)
		if decoded, err := url.PathUnescape(raw); err == nil {
			return decoded, true
		}
		return raw, true
	}
	if h.cfg.Server.AllowRootProxy && strings.HasPrefix(urlPath, "/") && len(urlPath) > 1 {
		if decoded, err := url.PathUnescape(urlPath); err == nil {
			return decoded, true
		}
		return urlPath, true
	}
	return "", false
}

func (h *Handler) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	snap := h.metrics.Snapshot(h.engine.CacheStats(), h.engine.QueueDepth())
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":         "ok",
		"uptime_seconds": snap.UptimeSeconds,
	})
}

func (h *Handler) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	snap := h.metrics.Snapshot(h.engine.CacheStats(), h.engine.QueueDepth())
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(snap)
}

func (h *Handler) handleHead(w http.ResponseWriter, r *http.Request, reqPath string) {
	meta, err := h.engine.GetFileMeta(r.Context(), reqPath)
	if err != nil {
		if errors.Is(err, ErrRangeNotSupported) {
			if pErr := h.upstream.PassthroughStream(r.Context(), w, r, h.engine.linkResolver(reqPath)); pErr != nil && !errors.Is(pErr, context.Canceled) {
				h.countError()
			}
			return
		}
		h.writeFetchError(w, err)
		return
	}

	if meta.TotalSize < 0 || !meta.RangeSupported {
		if pErr := h.upstream.PassthroughStream(r.Context(), w, r, h.engine.linkResolver(reqPath)); pErr != nil && !errors.Is(pErr, context.Canceled) {
			h.countError()
		}
		return
	}

	rangeHdr := r.Header.Get("Range")
	reqRange, hasRange, rErr := ParseRange(rangeHdr, meta.TotalSize)
	if rErr != nil {
		h.handleRangeError(w, rErr, meta.TotalSize, reqPath, r)
		return
	}

	h.writeCommonHeaders(w, reqPath, meta, "MISS")
	if hasRange {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", reqRange.Start, reqRange.End, meta.TotalSize))
		w.Header().Set("Content-Length", strconv.FormatInt(reqRange.Length(), 10))
		w.WriteHeader(http.StatusPartialContent)
		return
	}
	w.Header().Set("Content-Length", strconv.FormatInt(meta.TotalSize, 10))
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) handleGet(w http.ResponseWriter, r *http.Request, reqPath string) {
	rangeHdr := r.Header.Get("Range")
	chunkSize := h.engine.ChunkSize()

	meta, metaCached := h.engine.GetCachedMeta(reqPath)
	if !metaCached {
		startHint, hasStart := ParseRangeStartHint(rangeHdr)
		if !hasStart {
			// Suffix range (e.g. bytes=-1024) needs totalSize before knowing which chunk to fetch.
			var err error
			meta, err = h.engine.GetFileMeta(r.Context(), reqPath)
			if err != nil {
				if errors.Is(err, ErrRangeNotSupported) {
					if pErr := h.upstream.PassthroughStream(r.Context(), w, r, h.engine.linkResolver(reqPath)); pErr != nil && !errors.Is(pErr, context.Canceled) {
						h.countError()
					}
					return
				}
				h.writeFetchError(w, err)
				return
			}
			metaCached = true
		} else {
			// Optimistically fetch the first needed chunk directly; its 206 Content-Range populates totalSize.
			firstChunkIdx := startHint / chunkSize
			firstHandle, fetchedMeta, firstHit, err := h.engine.GetChunk(r.Context(), reqPath, firstChunkIdx, true)
			if err != nil {
				if errors.Is(err, ErrRangeNotSupported) {
					if pErr := h.upstream.PassthroughStream(r.Context(), w, r, h.engine.linkResolver(reqPath)); pErr != nil && !errors.Is(pErr, context.Canceled) {
						h.countError()
					}
					return
				}
				h.writeFetchError(w, err)
				return
			}
			if fetchedMeta == nil || fetchedMeta.TotalSize < 0 {
				_ = firstHandle.Close()
				if pErr := h.upstream.PassthroughStream(r.Context(), w, r, h.engine.linkResolver(reqPath)); pErr != nil && !errors.Is(pErr, context.Canceled) {
					h.countError()
				}
				return
			}

			reqRange, hasRange, rErr := ParseRange(rangeHdr, fetchedMeta.TotalSize)
			if rErr != nil {
				_ = firstHandle.Close()
				h.handleRangeError(w, rErr, fetchedMeta.TotalSize, reqPath, r)
				return
			}

			if !hasRange {
				reqRange = ByteRange{Start: 0, End: fetchedMeta.TotalSize - 1}
			}

			// Guard: if optimistic hint somehow differs from parsed start, close and let standard path handle.
			if reqRange.Start/chunkSize == firstChunkIdx {
				h.streamRanges(w, r, reqPath, fetchedMeta, reqRange, hasRange, firstHandle, firstChunkIdx, firstHit)
				return
			}
			_ = firstHandle.Close()
			meta = fetchedMeta
			metaCached = true
		}
	}

	if meta.TotalSize < 0 || !meta.RangeSupported {
		if pErr := h.upstream.PassthroughStream(r.Context(), w, r, h.engine.linkResolver(reqPath)); pErr != nil && !errors.Is(pErr, context.Canceled) {
			h.countError()
		}
		return
	}

	reqRange, hasRange, rErr := ParseRange(rangeHdr, meta.TotalSize)
	if rErr != nil {
		h.handleRangeError(w, rErr, meta.TotalSize, reqPath, r)
		return
	}

	if meta.TotalSize == 0 {
		h.writeCommonHeaders(w, reqPath, meta, "HIT")
		w.Header().Set("Content-Length", "0")
		w.WriteHeader(http.StatusOK)
		return
	}

	if !hasRange {
		reqRange = ByteRange{Start: 0, End: meta.TotalSize - 1}
	}

	firstChunkIdx := reqRange.Start / chunkSize
	firstHandle, fetchedMeta, firstHit, err := h.engine.GetChunk(r.Context(), reqPath, firstChunkIdx, true)
	if err != nil {
		if errors.Is(err, ErrRangeNotSupported) {
			if pErr := h.upstream.PassthroughStream(r.Context(), w, r, h.engine.linkResolver(reqPath)); pErr != nil && !errors.Is(pErr, context.Canceled) {
				h.countError()
			}
			return
		}
		h.writeFetchError(w, err)
		return
	}
	if fetchedMeta != nil && fetchedMeta.TotalSize >= 0 {
		meta = fetchedMeta
	}

	h.streamRanges(w, r, reqPath, meta, reqRange, hasRange, firstHandle, firstChunkIdx, firstHit)
}

func (h *Handler) streamRanges(
	w http.ResponseWriter,
	r *http.Request,
	reqPath string,
	meta *FileMeta,
	reqRange ByteRange,
	isPartial bool,
	firstHandle io.ReaderAt,
	firstChunkIdx int64,
	firstHit bool,
) {
	// Ensure firstHandle is always closed even on early exit.
	firstClosed := false
	defer func() {
		if !firstClosed {
			if c, ok := firstHandle.(io.Closer); ok {
				_ = c.Close()
			}
		}
	}()

	cacheStatus := "MISS"
	if firstHit {
		cacheStatus = "HIT"
	}
	h.writeCommonHeaders(w, reqPath, meta, cacheStatus)

	if isPartial {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", reqRange.Start, reqRange.End, meta.TotalSize))
		w.Header().Set("Content-Length", strconv.FormatInt(reqRange.Length(), 10))
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.Header().Set("Content-Length", strconv.FormatInt(meta.TotalSize, 10))
		w.WriteHeader(http.StatusOK)
	}

	if meta.TotalSize == 0 || reqRange.End < reqRange.Start {
		return
	}

	chunkSize := h.engine.ChunkSize()
	lastChunkIdx := reqRange.End / chunkSize
	bufPtr := copyBufPool.Get().(*[]byte)
	defer copyBufPool.Put(bufPtr)

	for chunkIdx := firstChunkIdx; chunkIdx <= lastChunkIdx; chunkIdx++ {
		if r.Context().Err() != nil {
			return
		}

		var handle interface {
			io.ReaderAt
			io.Closer
			Size() int64
		}
		if chunkIdx == firstChunkIdx {
			// Safe type assertion since Engine.GetChunk always returns cache.ChunkHandle.
			handle = firstHandle.(interface {
				io.ReaderAt
				io.Closer
				Size() int64
			})
			firstClosed = true
		} else {
			var err error
			handle, _, _, err = h.engine.GetChunk(r.Context(), reqPath, chunkIdx, true)
			if err != nil {
				if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
					h.countError()
					h.logger.Error("stream chunk fetch failed mid-response",
						slog.String("path", reqPath),
						slog.Int64("chunk", chunkIdx),
						slog.Any("err", err),
					)
				}
				return
			}
		}

		chunkBase := chunkIdx * chunkSize
		sliceStart := int64(0)
		if reqRange.Start > chunkBase {
			sliceStart = reqRange.Start - chunkBase
		}
		chunkEndGlobal := chunkBase + handle.Size() - 1
		sliceEndGlobal := reqRange.End
		if chunkEndGlobal < sliceEndGlobal {
			sliceEndGlobal = chunkEndGlobal
		}
		sliceLen := sliceEndGlobal - (chunkBase + sliceStart) + 1
		if sliceLen <= 0 {
			_ = handle.Close()
			return
		}

		sr := io.NewSectionReader(handle, sliceStart, sliceLen)
		written, copyErr := io.CopyBuffer(w, sr, *bufPtr)
		_ = handle.Close()

		if copyErr != nil || written != sliceLen {
			return
		}
	}
}

func (h *Handler) writeCommonHeaders(w http.ResponseWriter, reqPath string, meta *FileMeta, cacheStatus string) {
	w.Header().Set("Accept-Ranges", "bytes")
	ct := ""
	if meta != nil {
		ct = meta.ContentType
	}
	if ct == "" {
		ct = mime.TypeByExtension(path.Ext(reqPath))
	}
	if ct == "" {
		ct = "application/octet-stream"
	}
	w.Header().Set("Content-Type", ct)
	if meta != nil {
		if meta.ETag != "" {
			w.Header().Set("ETag", meta.ETag)
		}
		if meta.LastModified != "" {
			w.Header().Set("Last-Modified", meta.LastModified)
		}
	}
	if cacheStatus != "" {
		w.Header().Set("X-Cache", cacheStatus)
	}
}

func (h *Handler) handleRangeError(w http.ResponseWriter, rErr error, totalSize int64, reqPath string, r *http.Request) {
	if errors.Is(rErr, ErrMultiRange) {
		if pErr := h.upstream.PassthroughStream(r.Context(), w, r, h.engine.linkResolver(reqPath)); pErr != nil && !errors.Is(pErr, context.Canceled) {
			h.countError()
		}
		return
	}
	if h.metrics != nil {
		h.metrics.Requests416.Add(1)
	}
	if totalSize >= 0 {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", totalSize))
	} else {
		w.Header().Set("Content-Range", "bytes */*")
	}
	http.Error(w, rErr.Error(), http.StatusRequestedRangeNotSatisfiable)
}

func (h *Handler) writeFetchError(w http.ResponseWriter, err error) {
	var rangeErr *UpstreamRangeError
	if errors.As(err, &rangeErr) {
		if h.metrics != nil {
			h.metrics.Requests416.Add(1)
		}
		if rangeErr.TotalSize >= 0 {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", rangeErr.TotalSize))
		} else {
			w.Header().Set("Content-Range", "bytes */*")
		}
		http.Error(w, "range not satisfiable", http.StatusRequestedRangeNotSatisfiable)
		return
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return
	}
	h.countError()
	h.logger.Error("proxy upstream error", slog.Any("err", err))
	http.Error(w, "upstream error", http.StatusBadGateway)
}

func (h *Handler) countError() {
	if h.metrics != nil {
		h.metrics.RequestsErrors.Add(1)
	}
}
