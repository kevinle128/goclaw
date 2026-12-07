package mcp

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"

	"github.com/nextlevelbuilder/goclaw/internal/security"
)

// lookupIP resolves hostnames. Replaceable in tests.
var lookupIP = net.LookupIP

// hostAllowed reports whether host is listed in GOCLAW_MCP_ALLOWED_HOSTS
// (comma-separated, exact match, case-insensitive). In-cluster MCP services
// resolve to private ClusterIPs, so an operator must be able to opt in per
// host without opening the private ranges to every MCP URL. Read on each call
// so a changed environment applies without a code path to reload it.
func hostAllowed(host string) bool {
	for _, h := range strings.Split(os.Getenv("GOCLAW_MCP_ALLOWED_HOSTS"), ",") {
		if h = strings.TrimSpace(h); h != "" && strings.EqualFold(h, host) {
			return true
		}
	}
	return false
}

// ValidateURL applies the MCP URL policy. Local MCP servers can use loopback;
// other blocked IP ranges still use the shared address classification, unless
// the host is listed in GOCLAW_MCP_ALLOWED_HOSTS.
func ValidateURL(rawURL string) error {
	if rawURL == "" {
		return nil
	}

	u, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("URL validation failed: ssrf: parse url: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("URL validation failed: ssrf: scheme %q not allowed (only http/https)", u.Scheme)
	}
	host := u.Hostname()
	if host == "" {
		return fmt.Errorf("URL validation failed: ssrf: empty host")
	}

	ips, err := lookupIP(host)
	if err != nil {
		return fmt.Errorf("URL validation failed: ssrf: resolve %q: %w", host, err)
	}
	if len(ips) == 0 {
		return fmt.Errorf("URL validation failed: ssrf: %q resolved to no addresses", host)
	}
	if hostAllowed(host) {
		return nil
	}
	for _, ip := range ips {
		if !ip.IsLoopback() && security.IsBlocked(ip) {
			return fmt.Errorf("URL validation failed: ssrf: %q resolved to blocked IP %s", host, ip)
		}
	}
	return nil
}
