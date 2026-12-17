package httpapi

import (
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strings"
)

// forwardedFor is the header a proxy names a request's client in.
const forwardedFor = "X-Forwarded-For"

// clientAddress is the address a token-free request is counted by. A
// connection that is not from a trusted proxy counts by its own address,
// whatever it says in X-Forwarded-For: a client could name another address
// in every request and never meet its limit. A connection from a trusted
// proxy counts by the right-most address of X-Forwarded-For that is not a
// trusted proxy too: the one the first trusted proxy saw, which the client
// cannot forge. When every address is trusted, the header is missing, or an
// address there is not an address, which no trusted proxy writes, the
// connection counts by its own address.
func clientAddress(trusted []netip.Prefix, r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	remote, err := netip.ParseAddr(host)
	if err != nil || !trusts(trusted, remote.Unmap()) {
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
		if addr = addr.Unmap(); !trusts(trusted, addr) {
			return addr.String()
		}
	}
	return host
}

func trusts(trusted []netip.Prefix, addr netip.Addr) bool {
	return slices.ContainsFunc(trusted, func(prefix netip.Prefix) bool { return prefix.Contains(addr) })
}
