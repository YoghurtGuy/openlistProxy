package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/YoghurtGuy/openlistProxy/internal/cache"
	"github.com/YoghurtGuy/openlistProxy/internal/config"
	"github.com/YoghurtGuy/openlistProxy/internal/metrics"
	"github.com/YoghurtGuy/openlistProxy/internal/openlist"
	"github.com/YoghurtGuy/openlistProxy/internal/proxy"
)

var (
	version   = "dev"
	commit    = "none"
	buildTime = "unknown"
)

func main() {
	defaultCfg := os.Getenv("CONFIG_PATH")
	cfgPath := flag.String("config", defaultCfg, "path to YAML configuration file")
	showVersion := flag.Bool("version", false, "print build version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Printf("MediaStreamProxy %s (commit=%s, built=%s)\n", version, commit, buildTime)
		return
	}

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to load config: %v\n", err)
		os.Exit(1)
	}

	logger := initLogger(cfg.Log)
	slog.SetDefault(logger)

	if cfg.OpenList.DisableSign {
		logger.Warn("signature verification is DISABLED; only expose on trusted private networks")
	}

	m := metrics.NewCollector()
	store, err := initCacheStore(cfg.Cache)
	if err != nil {
		logger.Error("failed to initialize chunk cache", slog.Any("err", err))
		os.Exit(1)
	}

	olHTTPClient := &http.Client{
		Timeout: cfg.OpenList.RequestTimeout.Std(),
	}
	olClient := openlist.NewClient(
		cfg.OpenList.URL,
		cfg.OpenList.Token,
		cfg.OpenList.LinkCacheTTL.Std(),
		cfg.OpenList.RequestTimeout.Std(),
		olHTTPClient,
		m,
	)

	router := proxy.NewRouter(cfg.Routing)
	upstream := proxy.NewUpstreamClient(cfg.Upstream, m)
	engine := proxy.NewEngine(cfg, olClient, store, upstream, m, logger)
	handler := proxy.NewHandler(cfg, olClient, router, engine, upstream, m, logger)

	srv := &http.Server{
		Addr:              cfg.Server.ListenAddr,
		Handler:           handler,
		ReadHeaderTimeout: cfg.Server.ReadHeaderTimeout.Std(),
		IdleTimeout:       cfg.Server.IdleTimeout.Std(),
		// Keep WriteTimeout unset (0) so large media streams are never cut off mid-playback.
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("MediaStreamProxy started",
			slog.String("version", version),
			slog.String("listen", cfg.Server.ListenAddr),
			slog.String("proxy_prefix", cfg.Server.ProxyPrefix),
			slog.String("openlist_url", cfg.OpenList.URL),
			slog.String("cache_mode", cfg.Cache.Mode),
			slog.Int64("chunk_size_bytes", int64(cfg.Chunk.Size)),
			slog.Int("prefetch_window", cfg.Chunk.PrefetchWindow),
			slog.String("routing_default", cfg.Routing.DefaultMode),
		)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	select {
	case err := <-errCh:
		if err != nil {
			logger.Error("HTTP server exited with error", slog.Any("err", err))
			_ = engine.Close()
			os.Exit(1)
		}
	case <-sigCtx.Done():
		logger.Info("shutdown signal received, draining connections...")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.Server.ShutdownTimeout.Std())
		if err := srv.Shutdown(shutdownCtx); err != nil {
			logger.Warn("HTTP server shutdown error", slog.Any("err", err))
		}
		cancel()
		if err := engine.Close(); err != nil {
			logger.Warn("engine close error", slog.Any("err", err))
		}
		logger.Info("MediaStreamProxy stopped cleanly")
	}
}

func initLogger(cfg config.LogConfig) *slog.Logger {
	var level slog.Level
	switch cfg.Level {
	case "debug":
		level = slog.LevelDebug
	case "warn", "warning":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}
	opts := &slog.HandlerOptions{Level: level}
	if cfg.Format == "json" {
		return slog.New(slog.NewJSONHandler(os.Stdout, opts))
	}
	return slog.New(slog.NewTextHandler(os.Stdout, opts))
}

func initCacheStore(cfg config.CacheConfig) (cache.ChunkStore, error) {
	ttl := cfg.TTL.Std()
	sweep := cfg.SweepInterval.Std()
	switch cfg.Mode {
	case "memory":
		maxMem := int64(cfg.MaxMemorySize)
		if maxMem <= 0 {
			maxMem = int64(cfg.MaxSize)
		}
		return cache.NewMemoryCache(maxMem, ttl, sweep), nil
	case "hybrid":
		l1 := cache.NewMemoryCache(int64(cfg.MaxMemorySize), ttl, sweep)
		l2, err := cache.NewDiskCache(cfg.Dir, int64(cfg.MaxSize), ttl, sweep)
		if err != nil {
			_ = l1.Close()
			return nil, err
		}
		return cache.NewHybridCache(l1, l2), nil
	default:
		return cache.NewDiskCache(cfg.Dir, int64(cfg.MaxSize), ttl, sweep)
	}
}
