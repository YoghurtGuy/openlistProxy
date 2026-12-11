package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoadYAMLAndEnvOverrides(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")

	yamlContent := `
server:
  listen_addr: ":9090"
  proxy_prefix: "/stream/"
openlist:
  url: "http://127.0.0.1:5244/"
  token: "secret-token"
  link_cache_ttl: "3m"
routing:
  default_mode: "proxy"
cache:
  mode: "hybrid"
  dir: "` + filepath.ToSlash(filepath.Join(dir, "cache")) + `"
  max_size: "10GB"
  max_memory_size: "256MB"
  ttl: "12h"
chunk:
  size: "16MB"
  prefetch_window: 2
`
	if err := os.WriteFile(cfgPath, []byte(yamlContent), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	t.Setenv("LISTEN_ADDR", ":9191")
	t.Setenv("DISABLE_SIGN", "true")
	t.Setenv("CHUNK_SIZE", "4MB")
	t.Setenv("PREFETCH_WINDOW", "5")
	t.Setenv("MAX_CACHE_SIZE", "5GiB")

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	if cfg.Server.ListenAddr != ":9191" {
		t.Fatalf("expected ListenAddr :9191, got %q", cfg.Server.ListenAddr)
	}
	if cfg.Server.ProxyPrefix != "/stream" {
		t.Fatalf("expected normalized ProxyPrefix /stream, got %q", cfg.Server.ProxyPrefix)
	}
	if cfg.OpenList.URL != "http://127.0.0.1:5244" {
		t.Fatalf("expected trimmed OpenList URL, got %q", cfg.OpenList.URL)
	}
	if !cfg.OpenList.DisableSign {
		t.Fatalf("expected DisableSign true from env")
	}
	if cfg.OpenList.LinkCacheTTL.Std() != 3*time.Minute {
		t.Fatalf("expected 3m LinkCacheTTL, got %v", cfg.OpenList.LinkCacheTTL.Std())
	}
	if int64(cfg.Chunk.Size) != 4*1024*1024 {
		t.Fatalf("expected 4MB chunk size, got %d", cfg.Chunk.Size)
	}
	if cfg.Chunk.PrefetchWindow != 5 {
		t.Fatalf("expected prefetch_window=5, got %d", cfg.Chunk.PrefetchWindow)
	}
	if int64(cfg.Cache.MaxSize) != 5*1024*1024*1024 {
		t.Fatalf("expected 5GiB max_size, got %d", cfg.Cache.MaxSize)
	}
	if int64(cfg.Cache.MaxMemorySize) != 256*1024*1024 {
		t.Fatalf("expected 256MB max_memory_size, got %d", cfg.Cache.MaxMemorySize)
	}
}

func TestValidationErrors(t *testing.T) {
	cfg := DefaultConfig()
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error when sign_secret/token missing and disable_sign is false")
	}

	cfg.OpenList.DisableSign = true
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected valid config with disable_sign=true, got: %v", err)
	}

	cfg.Chunk.Size = 1024
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error when chunk.size < 4096")
	}

	cfg.Chunk.Size = ByteSize(8 * 1024 * 1024)
	cfg.Cache.Mode = "invalid"
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for invalid cache.mode")
	}
}
