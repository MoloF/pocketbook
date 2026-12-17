package bff

import (
	"net/netip"
	"slices"
	"testing"
)

// A trusted proxy is an address, which stands for itself alone, or a
// network; anything else, or none at all, is refused.
func TestParseTrustedProxies(t *testing.T) {
	got, err := parseTrustedProxies([]string{"10.250.0.0/28", "127.0.0.1", "::1"})
	want := []netip.Prefix{netip.MustParsePrefix("10.250.0.0/28"), netip.MustParsePrefix("127.0.0.1/32"), netip.MustParsePrefix("::1/128")}
	if err != nil || !slices.Equal(got, want) {
		t.Errorf("parseTrustedProxies = %v, %v; want %v", got, err, want)
	}
	if _, err := parseTrustedProxies([]string{"a proxy"}); err == nil {
		t.Error("parseTrustedProxies took a value that is no address")
	}
	if _, err := parseTrustedProxies(nil); err == nil {
		t.Error("parseTrustedProxies took no proxy at all")
	}
	if got, _ := parseTrustedProxies([]string{"192.0.2.9"}); len(got) != 1 || got[0] != netip.MustParsePrefix("192.0.2.9/32") {
		t.Errorf("an address is the network %v, want itself alone", got)
	}
}
