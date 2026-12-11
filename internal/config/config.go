package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// ByteSize represents a byte quantity supporting human-readable YAML/env strings like "8MB" or "20GB".
type ByteSize int64

// UnmarshalYAML parses either an integer byte count or a human-readable size string.
func (b *ByteSize) UnmarshalYAML(value *yaml.Node) error {
	var raw int64
	if err := value.Decode(&raw); err == nil {
		*b = ByteSize(raw)
		return nil
	}
	var s string
	if err := value.Decode(&s); err != nil {
		return err
	}
	parsed, err := ParseByteSize(s)
	if err != nil {
		return err
	}
	*b = ByteSize(parsed)
	return nil
}

// ParseByteSize parses size strings such as "8MB", "20GiB", "512KB", or plain integers.
func ParseByteSize(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, errors.New("empty byte size")
	}
	upper := strings.ToUpper(s)
	type unitDef struct {
		suffix string
		mult   int64
	}
	units := []unitDef{
		{"TIB", 1024 * 1024 * 1024 * 1024},
		{"TB", 1024 * 1024 * 1024 * 1024},
		{"GIB", 1024 * 1024 * 1024},
		{"GB", 1024 * 1024 * 1024},
		{"MIB", 1024 * 1024},
		{"MB", 1024 * 1024},
		{"KIB", 1024},
		{"KB", 1024},
		{"B", 1},
	}
	for _, u := range units {
		if strings.HasSuffix(upper, u.suffix) {
			numStr := strings.TrimSpace(upper[:len(upper)-len(u.suffix)])
			val, err := strconv.ParseFloat(numStr, 64)
			if err != nil {
				return 0, fmt.Errorf("invalid byte size %q: %w", s, err)
			}
			if val < 0 {
				return 0, fmt.Errorf("byte size cannot be negative: %q", s)
			}
			return int64(val * float64(u.mult)), nil
		}
	}
	val, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid byte size %q: %w", s, err)
	}
	if val < 0 {
		return 0, fmt.Errorf("byte size cannot be negative: %q", s)
	}
	return val, nil
}

// Duration wraps time.Duration for clean YAML string unmarshaling (e.g. "4m", "24h").
type Duration time.Duration

// UnmarshalYAML parses either a Go duration string or an integer nanoseconds/seconds fallback.
func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	var s string
	if err := value.Decode(&s); err == nil {
		parsed, err := time.ParseDuration(strings.TrimSpace(s))
		if err != nil {
			return fmt.Errorf("invalid duration %q: %w", s, err)
		}
		*d = Duration(parsed)
		return nil
	}
	var raw int64
	if err := value.Decode(&raw); err != nil {
		return err
	}
	*d = Duration(time.Duration(raw))
	return nil
}

// Std converts Duration to time.Duration.
func (d Duration) Std() time.Duration {
	return time.Duration(d)
}

// Config defines the complete MediaStreamProxy configuration.
type Config struct {
	Server   ServerConfig   `yaml:"server"`
	OpenList OpenListConfig `yaml:"openlist"`
	Routing  RoutingConfig  `yaml:"routing"`
	Cache    CacheConfig    `yaml:"cache"`
	Chunk    ChunkConfig    `yaml:"chunk"`
	Upstream UpstreamConfig `yaml:"upstream"`
	Log      LogConfig      `yaml:"log"`
}

// ServerConfig configures the HTTP server listener and endpoints.
type ServerConfig struct {
	ListenAddr        string   `yaml:"listen_addr"`
	ProxyPrefix       string   `yaml:"proxy_prefix"`
	AllowRootProxy    bool     `yaml:"allow_root_proxy"`
	ReadHeaderTimeout Duration `yaml:"read_header_timeout"`
	IdleTimeout       Duration `yaml:"idle_timeout"`
	ShutdownTimeout   Duration `yaml:"shutdown_timeout"`
}

// OpenListConfig configures OpenList /api/fs/link integration and signature verification.
type OpenListConfig struct {
	URL            string   `yaml:"url"`
	Token          string   `yaml:"token"`
	SignSecret     string   `yaml:"sign_secret"`
	DisableSign    bool     `yaml:"disable_sign"`
	LinkCacheTTL   Duration `yaml:"link_cache_ttl"`
	RequestTimeout Duration `yaml:"request_timeout"`
}

// RoutingConfig determines when to issue 302 redirects vs chunked proxy streaming.
type RoutingConfig struct {
	DefaultMode            string   `yaml:"default_mode"`
	AllowQueryOverride     bool     `yaml:"allow_query_override"`
	ProxyPaths             []string `yaml:"proxy_paths"`
	DirectPaths            []string `yaml:"direct_paths"`
	ProxyDomains           []string `yaml:"proxy_domains"`
	DirectDomains          []string `yaml:"direct_domains"`
	DirectCountries        []string `yaml:"direct_countries"`
	CountryHeader          string   `yaml:"country_header"`
	ForceDirectWithHeaders bool     `yaml:"force_direct_with_headers"`
}

// CacheConfig configures memory/disk chunk storage and LRU/TTL eviction.
type CacheConfig struct {
	Mode          string   `yaml:"mode"`
	Dir           string   `yaml:"dir"`
	MaxSize       ByteSize `yaml:"max_size"`
	MaxMemorySize ByteSize `yaml:"max_memory_size"`
	TTL           Duration `yaml:"ttl"`
	SweepInterval Duration `yaml:"sweep_interval"`
}

// ChunkConfig configures fixed chunking and sliding-window prefetch behavior.
type ChunkConfig struct {
	Size                       ByteSize `yaml:"size"`
	PrefetchWindow             int      `yaml:"prefetch_window"`
	PrefetchConcurrency        int      `yaml:"prefetch_concurrency"`
	PrefetchPerFileConcurrency int      `yaml:"prefetch_per_file_concurrency"`
	PrefetchQueueSize          int      `yaml:"prefetch_queue_size"`
	DetachOnClientCancel       bool     `yaml:"detach_on_client_cancel"`
}

// UpstreamConfig configures HTTP/2 connection pooling, retries, and concurrency caps.
type UpstreamConfig struct {
	MaxConcurrency        int      `yaml:"max_concurrency"`
	MaxIdleConns          int      `yaml:"max_idle_conns"`
	MaxIdleConnsPerHost   int      `yaml:"max_idle_conns_per_host"`
	DialTimeout           Duration `yaml:"dial_timeout"`
	TLSHandshakeTimeout   Duration `yaml:"tls_handshake_timeout"`
	ResponseHeaderTimeout Duration `yaml:"response_header_timeout"`
	ChunkTimeout          Duration `yaml:"chunk_timeout"`
	MaxRetries            int      `yaml:"max_retries"`
	RetryBaseDelay        Duration `yaml:"retry_base_delay"`
	RetryMaxDelay         Duration `yaml:"retry_max_delay"`
	UserAgent             string   `yaml:"user_agent"`
}

// LogConfig configures structured slog output.
type LogConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

// DefaultConfig returns production-ready defaults tailored for Emby/OpenList + Google Drive/OneDrive.
func DefaultConfig() *Config {
	return &Config{
		Server: ServerConfig{
			ListenAddr:        ":8080",
			ProxyPrefix:       "/proxy",
			AllowRootProxy:    true,
			ReadHeaderTimeout: Duration(15 * time.Second),
			IdleTimeout:       Duration(120 * time.Second),
			ShutdownTimeout:   Duration(30 * time.Second),
		},
		OpenList: OpenListConfig{
			URL:            "http://127.0.0.1:5244",
			Token:          "",
			SignSecret:     "",
			DisableSign:    false,
			LinkCacheTTL:   Duration(4 * time.Minute),
			RequestTimeout: Duration(15 * time.Second),
		},
		Routing: RoutingConfig{
			DefaultMode:        "proxy",
			AllowQueryOverride: true,
			ProxyDomains: []string{
				"googleapis.com",
				"googleusercontent.com",
				"sharepoint.com",
				"1drv.com",
				"onedrive.com",
				"live.com",
			},
			CountryHeader:          "CF-IPCountry",
			ForceDirectWithHeaders: false,
		},
		Cache: CacheConfig{
			Mode:          "disk",
			Dir:           "/var/cache/mediaproxy",
			MaxSize:       ByteSize(20 * 1024 * 1024 * 1024),
			MaxMemorySize: ByteSize(512 * 1024 * 1024),
			TTL:           Duration(24 * time.Hour),
			SweepInterval: Duration(5 * time.Minute),
		},
		Chunk: ChunkConfig{
			Size:                       ByteSize(8 * 1024 * 1024),
			PrefetchWindow:             3,
			PrefetchConcurrency:        8,
			PrefetchPerFileConcurrency: 2,
			PrefetchQueueSize:          256,
			DetachOnClientCancel:       true,
		},
		Upstream: UpstreamConfig{
			MaxConcurrency:        32,
			MaxIdleConns:          200,
			MaxIdleConnsPerHost:   64,
			DialTimeout:           Duration(10 * time.Second),
			TLSHandshakeTimeout:   Duration(10 * time.Second),
			ResponseHeaderTimeout: Duration(30 * time.Second),
			ChunkTimeout:          Duration(5 * time.Minute),
			MaxRetries:            3,
			RetryBaseDelay:        Duration(500 * time.Millisecond),
			RetryMaxDelay:         Duration(10 * time.Second),
			UserAgent:             "MediaStreamProxy/1.0",
		},
		Log: LogConfig{
			Level:  "info",
			Format: "text",
		},
	}
}

// Load reads configuration from optional YAML file path and overlays environment variables.
func Load(path string) (*Config, error) {
	cfg := DefaultConfig()
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read config file %q: %w", path, err)
		}
		if err := yaml.Unmarshal(data, cfg); err != nil {
			return nil, fmt.Errorf("parse config file %q: %w", path, err)
		}
	}
	if err := applyEnvOverrides(cfg); err != nil {
		return nil, err
	}
	cfg.Normalize()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// Normalize applies canonical formatting and derived defaults.
func (c *Config) Normalize() {
	c.Server.ProxyPrefix = "/" + strings.Trim(c.Server.ProxyPrefix, "/")
	if c.Server.ProxyPrefix == "/" {
		c.Server.ProxyPrefix = "/proxy"
	}
	c.OpenList.URL = strings.TrimRight(strings.TrimSpace(c.OpenList.URL), "/")
	if c.OpenList.SignSecret == "" {
		c.OpenList.SignSecret = c.OpenList.Token
	}
	c.Routing.DefaultMode = strings.ToLower(strings.TrimSpace(c.Routing.DefaultMode))
	c.Cache.Mode = strings.ToLower(strings.TrimSpace(c.Cache.Mode))
	c.Log.Level = strings.ToLower(strings.TrimSpace(c.Log.Level))
	c.Log.Format = strings.ToLower(strings.TrimSpace(c.Log.Format))
}

// Validate verifies all configuration constraints.
func (c *Config) Validate() error {
	if strings.TrimSpace(c.Server.ListenAddr) == "" {
		return errors.New("server.listen_addr must not be empty")
	}
	if strings.TrimSpace(c.OpenList.URL) == "" {
		return errors.New("openlist.url must not be empty")
	}
	if !c.OpenList.DisableSign && c.OpenList.SignSecret == "" {
		return errors.New("openlist.sign_secret (or openlist.token) is required when disable_sign is false")
	}
	if c.Routing.DefaultMode != "proxy" && c.Routing.DefaultMode != "direct" {
		return fmt.Errorf("routing.default_mode must be 'proxy' or 'direct', got %q", c.Routing.DefaultMode)
	}
	switch c.Cache.Mode {
	case "disk", "memory", "hybrid":
	default:
		return fmt.Errorf("cache.mode must be 'disk', 'memory', or 'hybrid', got %q", c.Cache.Mode)
	}
	if (c.Cache.Mode == "disk" || c.Cache.Mode == "hybrid") && strings.TrimSpace(c.Cache.Dir) == "" {
		return errors.New("cache.dir must not be empty for disk or hybrid cache mode")
	}
	if (c.Cache.Mode == "disk" || c.Cache.Mode == "hybrid") && c.Cache.MaxSize <= 0 {
		return errors.New("cache.max_size must be positive for disk or hybrid cache mode")
	}
	if c.Cache.Mode == "memory" && c.Cache.MaxMemorySize <= 0 && c.Cache.MaxSize <= 0 {
		return errors.New("cache.max_memory_size or cache.max_size must be positive for memory cache mode")
	}
	if c.Chunk.Size < 4096 {
		return fmt.Errorf("chunk.size must be at least 4096 bytes, got %d", c.Chunk.Size)
	}
	if c.Chunk.PrefetchWindow < 0 {
		return errors.New("chunk.prefetch_window must be >= 0")
	}
	if c.Chunk.PrefetchConcurrency < 1 {
		return errors.New("chunk.prefetch_concurrency must be >= 1")
	}
	if c.Chunk.PrefetchPerFileConcurrency < 1 {
		return errors.New("chunk.prefetch_per_file_concurrency must be >= 1")
	}
	if c.Chunk.PrefetchQueueSize < 1 {
		return errors.New("chunk.prefetch_queue_size must be >= 1")
	}
	if c.Upstream.MaxConcurrency < 1 {
		return errors.New("upstream.max_concurrency must be >= 1")
	}
	return nil
}

func applyEnvOverrides(c *Config) error {
	if v, ok := os.LookupEnv("LISTEN_ADDR"); ok && v != "" {
		c.Server.ListenAddr = v
	}
	if v, ok := os.LookupEnv("PROXY_PREFIX"); ok && v != "" {
		c.Server.ProxyPrefix = v
	}
	if v, ok := os.LookupEnv("OPENLIST_URL"); ok && v != "" {
		c.OpenList.URL = v
	}
	if v, ok := os.LookupEnv("OPENLIST_TOKEN"); ok {
		c.OpenList.Token = v
	}
	if v, ok := os.LookupEnv("SIGN_SECRET"); ok {
		c.OpenList.SignSecret = v
	}
	if v, ok := os.LookupEnv("DISABLE_SIGN"); ok && v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return fmt.Errorf("invalid DISABLE_SIGN %q: %w", v, err)
		}
		c.OpenList.DisableSign = b
	}
	if v, ok := os.LookupEnv("LINK_CACHE_TTL"); ok && v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("invalid LINK_CACHE_TTL %q: %w", v, err)
		}
		c.OpenList.LinkCacheTTL = Duration(d)
	}
	if v, ok := os.LookupEnv("DEFAULT_ROUTING_MODE"); ok && v != "" {
		c.Routing.DefaultMode = v
	}
	if v, ok := os.LookupEnv("CACHE_MODE"); ok && v != "" {
		c.Cache.Mode = v
	}
	if v, ok := os.LookupEnv("CACHE_DIR"); ok && v != "" {
		c.Cache.Dir = v
	}
	if v, ok := os.LookupEnv("MAX_CACHE_SIZE"); ok && v != "" {
		sz, err := ParseByteSize(v)
		if err != nil {
			return fmt.Errorf("invalid MAX_CACHE_SIZE %q: %w", v, err)
		}
		c.Cache.MaxSize = ByteSize(sz)
	}
	if v, ok := os.LookupEnv("MAX_MEMORY_CACHE_SIZE"); ok && v != "" {
		sz, err := ParseByteSize(v)
		if err != nil {
			return fmt.Errorf("invalid MAX_MEMORY_CACHE_SIZE %q: %w", v, err)
		}
		c.Cache.MaxMemorySize = ByteSize(sz)
	}
	if v, ok := os.LookupEnv("CACHE_TTL"); ok && v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("invalid CACHE_TTL %q: %w", v, err)
		}
		c.Cache.TTL = Duration(d)
	}
	if v, ok := os.LookupEnv("CHUNK_SIZE"); ok && v != "" {
		sz, err := ParseByteSize(v)
		if err != nil {
			return fmt.Errorf("invalid CHUNK_SIZE %q: %w", v, err)
		}
		c.Chunk.Size = ByteSize(sz)
	}
	if v, ok := os.LookupEnv("PREFETCH_WINDOW"); ok && v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("invalid PREFETCH_WINDOW %q: %w", v, err)
		}
		c.Chunk.PrefetchWindow = n
	}
	if v, ok := os.LookupEnv("PREFETCH_CONCURRENCY"); ok && v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("invalid PREFETCH_CONCURRENCY %q: %w", v, err)
		}
		c.Chunk.PrefetchConcurrency = n
	}
	if v, ok := os.LookupEnv("PREFETCH_PER_FILE_CONCURRENCY"); ok && v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("invalid PREFETCH_PER_FILE_CONCURRENCY %q: %w", v, err)
		}
		c.Chunk.PrefetchPerFileConcurrency = n
	}
	if v, ok := os.LookupEnv("MAX_UPSTREAM_CONCURRENCY"); ok && v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("invalid MAX_UPSTREAM_CONCURRENCY %q: %w", v, err)
		}
		c.Upstream.MaxConcurrency = n
	}
	if v, ok := os.LookupEnv("LOG_LEVEL"); ok && v != "" {
		c.Log.Level = v
	}
	if v, ok := os.LookupEnv("LOG_FORMAT"); ok && v != "" {
		c.Log.Format = v
	}
	return nil
}
