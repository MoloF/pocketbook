package bff

import (
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strings"
)

// forwardedFor is the header a proxy names the client of a request in.
const forwardedFor = "X-Forwarded-For"

// proxies are the trusted proxies of BFF_TRUSTED_PROXIES.
type proxies []netip.Prefix

func (p proxies) trust(addr netip.Addr) bool {
	return slices.ContainsFunc(p, func(prefix netip.Prefix) bool { return prefix.Contains(addr) })
}

// clientAddress is the address the limit of the routes without a token
// counts a request by (MEC-WEB). A connection from a proxy that is not
// trusted counts by its own address, whatever it says in X-Forwarded-For:
// a client could name another address in every request and never meet its
// limit. A connection from a trusted proxy counts by the right-most address
// of X-Forwarded-For that is not a trusted proxy too: the one the first
// trusted proxy saw, which the client cannot forge. When every address is
// trusted, or the header is missing, the connection counts by its own
// address; so does a header whose address there is not an address, which
// no trusted proxy writes.
func (p proxies) clientAddress(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	remote, err := netip.ParseAddr(host)
	if err != nil || !p.trust(remote.Unmap()) {
		return host
	}
	// A proxy may write the header more than once; together the lines are
	// one list, the earliest first.
	var hops []string
	for _, line := range r.Header.Values(forwardedFor) {
		hops = append(hops, strings.Split(line, ",")...)
	}
	for i := len(hops) - 1; i >= 0; i-- {
		addr, err := netip.ParseAddr(strings.TrimSpace(hops[i]))
		if err != nil {
			return host
		}
		if addr = addr.Unmap(); !p.trust(addr) {
			return addr.String()
		}
	}
	return host
}
