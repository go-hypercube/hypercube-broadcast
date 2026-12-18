package httpgate

import (
	"context"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"

	"github.com/go-hypercube/hypercube-broadcast/stream"
)

// CheckOrigin accepts absent Origin or canonical same-origin HTTP(S), based only
// on the actual request Host/TLS. Forwarded headers require an application policy.
func CheckOrigin(ctx context.Context, r *http.Request) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r == nil {
		return stream.ErrForbidden
	}
	values := r.Header.Values("Origin")
	if len(values) == 0 {
		return nil
	}
	if len(values) != 1 || strings.TrimSpace(values[0]) == "" {
		return stream.ErrForbidden
	}
	if strings.ContainsAny(values[0], "?#") {
		return stream.ErrForbidden
	}
	origin, err := url.Parse(strings.TrimSpace(values[0]))
	if err != nil || origin.User != nil || origin.Path != "" || origin.RawQuery != "" || origin.Fragment != "" || origin.Opaque != "" {
		return stream.ErrForbidden
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	a, ok := authority(origin.Scheme, origin.Host)
	b, valid := authority(scheme, r.Host)
	if !ok || !valid || a != b {
		return stream.ErrForbidden
	}
	return nil
}

func authority(scheme, host string) (string, bool) {
	scheme = strings.ToLower(scheme)
	if scheme != "http" && scheme != "https" || host == "" || strings.ContainsAny(host, "/@?#\\ \t\r\n") {
		return "", false
	}
	u, err := url.Parse(scheme + "://" + host)
	if err != nil || u.User != nil || u.Host != host || u.Hostname() == "" {
		return "", false
	}
	name := strings.ToLower(u.Hostname())
	if addr, err := netip.ParseAddr(name); err == nil {
		name = addr.String()
	}
	port := u.Port()
	if port == "" {
		if strings.HasSuffix(host, ":") {
			return "", false
		}
		port = "80"
		if scheme == "https" {
			port = "443"
		}
	}
	n, err := strconv.Atoi(port)
	if err != nil || n <= 0 || n > 65535 {
		return "", false
	}
	return scheme + "://" + net.JoinHostPort(name, strconv.Itoa(n)), true
}
