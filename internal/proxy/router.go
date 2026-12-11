package proxy

import (
	"net/http"
	"net/url"
	"strings"

	"github.com/YoghurtGuy/openlistProxy/internal/config"
	"github.com/YoghurtGuy/openlistProxy/internal/openlist"
)

// RouteMode determines how MediaStreamProxy handles a media request.
type RouteMode string

const (
	ModeProxy     RouteMode = "proxy"
	ModeDirect302 RouteMode = "direct"
)

// Router selects between 302 direct redirect and local chunk-prefetch proxy.
type Router struct {
	cfg config.RoutingConfig
}

// NewRouter creates a traffic Router from RoutingConfig.
func NewRouter(cfg config.RoutingConfig) *Router {
	return &Router{cfg: cfg}
}

// Decide determines the routing mode and reason for a request.
func (rt *Router) Decide(r *http.Request, reqPath string, link *openlist.LinkInfo) (RouteMode, string) {
	// If OpenList requires custom headers (e.g. Google Drive Authorization: Bearer ...),
	// a 302 redirect would drop those headers on the client and fail with 401.
	if link != nil && len(link.Header) > 0 && !rt.cfg.ForceDirectWithHeaders {
		return ModeProxy, "upstream_requires_headers"
	}

	if rt.cfg.AllowQueryOverride {
		if m, ok := parseMode(r.URL.Query().Get("mode")); ok {
			return m, "query_override"
		}
	}

	if m, ok := parseMode(r.Header.Get("X-Proxy-Mode")); ok {
		return m, "header_override"
	}

	if rt.cfg.CountryHeader != "" && len(rt.cfg.DirectCountries) > 0 {
		country := strings.ToUpper(strings.TrimSpace(r.Header.Get(rt.cfg.CountryHeader)))
		for _, dc := range rt.cfg.DirectCountries {
			if country != "" && strings.EqualFold(country, strings.TrimSpace(dc)) {
				return ModeDirect302, "country_rule"
			}
		}
	}

	directPrefixLen := longestPrefixMatch(reqPath, rt.cfg.DirectPaths)
	proxyPrefixLen := longestPrefixMatch(reqPath, rt.cfg.ProxyPaths)
	if directPrefixLen > 0 || proxyPrefixLen > 0 {
		if directPrefixLen > proxyPrefixLen {
			return ModeDirect302, "path_rule"
		}
		return ModeProxy, "path_rule"
	}

	if link != nil && link.URL != "" {
		if parsed, err := url.Parse(link.URL); err == nil {
			host := strings.ToLower(parsed.Hostname())
			if host != "" {
				directDomLen := longestDomainMatch(host, rt.cfg.DirectDomains)
				proxyDomLen := longestDomainMatch(host, rt.cfg.ProxyDomains)
				if directDomLen > 0 || proxyDomLen > 0 {
					if directDomLen > proxyDomLen {
						return ModeDirect302, "domain_rule"
					}
					return ModeProxy, "domain_rule"
				}
			}
		}
	}

	if strings.EqualFold(rt.cfg.DefaultMode, string(ModeDirect302)) {
		return ModeDirect302, "default"
	}
	return ModeProxy, "default"
}

func parseMode(v string) (RouteMode, bool) {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "direct", "302":
		return ModeDirect302, true
	case "proxy", "slice":
		return ModeProxy, true
	default:
		return "", false
	}
}

func longestPrefixMatch(reqPath string, prefixes []string) int {
	best := 0
	for _, p := range prefixes {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if !strings.HasPrefix(p, "/") {
			p = "/" + p
		}
		if reqPath == p || strings.HasPrefix(reqPath, strings.TrimRight(p, "/")+"/") || p == "/" {
			if len(p) > best {
				best = len(p)
			}
		}
	}
	return best
}

func longestDomainMatch(host string, domains []string) int {
	best := 0
	for _, d := range domains {
		d = strings.ToLower(strings.TrimSpace(d))
		d = strings.TrimPrefix(d, ".")
		if d == "" {
			continue
		}
		if host == d || strings.HasSuffix(host, "."+d) {
			if len(d) > best {
				best = len(d)
			}
		}
	}
	return best
}
