package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/platform"
)

type trustedProxyConfig struct {
	ranges []netip.Prefix
}

type requestMetadata = platform.RequestMetadata

func parseTrustedProxies(value string) (trustedProxyConfig, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return trustedProxyConfig{}, nil
	}

	parts := strings.Split(value, ",")
	ranges := make([]netip.Prefix, 0, len(parts))
	for _, part := range parts {
		prefix, err := parseTrustedProxyRange(part)
		if err != nil {
			return trustedProxyConfig{}, err
		}
		ranges = append(ranges, prefix)
	}
	return trustedProxyConfig{ranges: ranges}, nil
}

func parseTrustedProxyRange(value string) (netip.Prefix, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return netip.Prefix{}, fmt.Errorf("trusted proxy range is empty")
	}
	if strings.Contains(value, "/") {
		prefix, err := netip.ParsePrefix(value)
		if err != nil {
			return netip.Prefix{}, fmt.Errorf("parse trusted proxy CIDR %q: %w", value, err)
		}
		return prefix.Masked(), nil
	}
	addr, err := netip.ParseAddr(value)
	if err != nil {
		return netip.Prefix{}, fmt.Errorf("parse trusted proxy IP %q: %w", value, err)
	}
	return netip.PrefixFrom(addr, addr.BitLen()), nil
}

func trustedProxyMiddleware(next http.Handler, config trustedProxyConfig) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		metadata := requestMetadataFromRequest(r, config)
		ctx := platform.WithRequestMetadata(r.Context(), metadata)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func requestMetadataFromRequest(r *http.Request, config trustedProxyConfig) requestMetadata {
	remoteIP := remoteAddressIP(r.RemoteAddr)
	metadata := requestMetadata{
		ClientIP: remoteIP,
		Scheme:   requestScheme(r),
		Host:     r.Host,
	}
	if remoteIP == "" || !config.trusts(remoteIP) {
		return metadata
	}

	metadata.TrustedProxy = true
	if forwardedIP := forwardedClientIP(r.Header.Get("X-Forwarded-For")); forwardedIP != "" {
		metadata.ClientIP = forwardedIP
	}
	if scheme := forwardedScheme(r.Header.Get("X-Forwarded-Proto")); scheme != "" {
		metadata.Scheme = scheme
	}
	if host := firstForwardedValue(r.Header.Get("X-Forwarded-Host")); host != "" {
		metadata.Host = host
	}
	return metadata
}

func requestMetadataFromContext(ctx context.Context) requestMetadata {
	return platform.RequestMetadataFromContext(ctx)
}

func (c trustedProxyConfig) trusts(value string) bool {
	addr, err := netip.ParseAddr(value)
	if err != nil {
		return false
	}
	for _, prefix := range c.ranges {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

func remoteAddressIP(value string) string {
	if value == "" {
		return ""
	}
	host, _, err := net.SplitHostPort(value)
	if err == nil {
		return host
	}
	if addr, err := netip.ParseAddr(value); err == nil {
		return addr.String()
	}
	return ""
}

func requestScheme(r *http.Request) string {
	if r.TLS != nil {
		return "https"
	}
	return "http"
}

func forwardedClientIP(value string) string {
	for _, part := range strings.Split(value, ",") {
		addr, err := netip.ParseAddr(strings.TrimSpace(part))
		if err == nil {
			return addr.String()
		}
	}
	return ""
}

func forwardedScheme(value string) string {
	value = strings.ToLower(firstForwardedValue(value))
	if value == "http" || value == "https" {
		return value
	}
	return ""
}

func firstForwardedValue(value string) string {
	parts := strings.Split(value, ",")
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			return part
		}
	}
	return ""
}
