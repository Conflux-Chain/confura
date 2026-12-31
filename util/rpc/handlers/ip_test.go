package handlers

import (
	"net/http"
	"testing"
)

func newIPRequest(remote, xff, realIP string) *http.Request {
	r := &http.Request{RemoteAddr: remote, Header: make(http.Header)}
	if len(xff) > 0 {
		r.Header.Set("X-Forwarded-For", xff)
	}
	if len(realIP) > 0 {
		r.Header.Set("X-Real-Ip", realIP)
	}
	return r
}

func TestGetIPAddressIgnoresForwardedHeadersFromUntrustedClients(t *testing.T) {
	for _, tc := range []struct{ name, remote, xff, realIP, want string }{
		{"no header", "203.0.113.7:1234", "", "", "203.0.113.7"},
		{"spoofed X-Forwarded-For", "203.0.113.7:1234", "8.8.8.8", "", "203.0.113.7"},
		{"spoofed X-Forwarded-For chain", "203.0.113.7:1234", "8.8.8.8, 1.1.1.1", "", "203.0.113.7"},
		{"spoofed X-Real-Ip", "203.0.113.7:1234", "", "8.8.8.8", "203.0.113.7"},
		{"bare IPv4 remote", "203.0.113.7", "8.8.8.8", "", "203.0.113.7"},
		{"IPv6 remote", "[2001:db8::1]:1234", "8.8.8.8", "", "2001:db8::1"},
		{"bare IPv6 remote", "2001:db8::1", "8.8.8.8", "", "2001:db8::1"},
		{"host name remote", "client.example.com:1234", "8.8.8.8", "", "client.example.com"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := GetIPAddress(newIPRequest(tc.remote, tc.xff, tc.realIP)); got != tc.want {
				t.Errorf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestGetIPAddressUsesForwardedHeadersFromTrustedProxy(t *testing.T) {
	// 10.0.0.0/8 is a trusted proxy network by default.
	for _, tc := range []struct{ name, remote, xff, realIP, want string }{
		{"X-Forwarded-For", "10.0.0.1:8080", "203.0.113.7", "", "203.0.113.7"},
		{"rightmost untrusted hop", "10.0.0.1:8080", "8.8.8.8, 203.0.113.7", "", "203.0.113.7"},
		{"skips trusted hops", "10.0.0.1:8080", "203.0.113.7, 10.0.0.2", "", "203.0.113.7"},
		{"X-Real-Ip fallback", "10.0.0.1:8080", "", "203.0.113.7", "203.0.113.7"},
		{"canonical IPv6", "10.0.0.1:8080", "2001:4860:0000:0000:0000:0000:0000:0001", "", "2001:4860::1"},
		{"forwarded with ports", "10.0.0.1:8080", "203.0.113.7:5555, 10.0.0.2:80", "", "203.0.113.7"},
		{"IPv4-mapped trusted proxy", "[::ffff:10.0.0.1]:8080", "203.0.113.7", "", "203.0.113.7"},
		{"IPv4-mapped client", "10.0.0.1:8080", "::ffff:203.0.113.7", "", "203.0.113.7"},
		{"loopback proxy", "127.0.0.1:8080", "203.0.113.7", "", "203.0.113.7"},
		{"no forwarded header", "10.0.0.1:8080", "", "", "10.0.0.1"},
		{"invalid forwarded header", "10.0.0.1:8080", "not-an-ip", "", "10.0.0.1"},
		{"trusted hops only", "10.0.0.1:8080", "127.0.0.1, 10.0.0.2", "", "10.0.0.1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := GetIPAddress(newIPRequest(tc.remote, tc.xff, tc.realIP)); got != tc.want {
				t.Errorf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestGetIPAddressMultipleForwardedHeaders(t *testing.T) {
	r := newIPRequest("10.0.0.1:8080", "", "")
	r.Header.Add("X-Forwarded-For", "8.8.8.8")
	r.Header.Add("X-Forwarded-For", "203.0.113.7")
	if got, want := GetIPAddress(r), "203.0.113.7"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestGetIPAddressConfiguredTrustedProxies(t *testing.T) {
	previous := trustedProxies
	t.Cleanup(func() { trustedProxies = previous })

	trustedProxies = mustParseTrustedProxies([]string{"198.51.100.10/32"})

	// The configured proxy is trusted.
	if got, want := GetIPAddress(newIPRequest("198.51.100.10:8080", "8.8.8.8", "")), "8.8.8.8"; got != want {
		t.Errorf("configured proxy: got %q, want %q", got, want)
	}
	// Default proxy networks are replaced by the configuration.
	if got, want := GetIPAddress(newIPRequest("10.0.0.1:8080", "8.8.8.8", "")), "10.0.0.1"; got != want {
		t.Errorf("replaced default: got %q, want %q", got, want)
	}
	// A direct client still cannot spoof its address.
	if got, want := GetIPAddress(newIPRequest("192.0.2.1:8080", "8.8.8.8", "")), "192.0.2.1"; got != want {
		t.Errorf("direct client: got %q, want %q", got, want)
	}
}

func TestParseTrustedProxies(t *testing.T) {
	proxies, err := parseTrustedProxies([]string{" 10.0.0.0/8 ", "2001:db8::/32"})
	if err != nil {
		t.Fatal(err)
	}
	if len(proxies) != 2 || proxies[0].String() != "10.0.0.0/8" || proxies[1].String() != "2001:db8::/32" {
		t.Fatalf("unexpected proxies %v", proxies)
	}
	if _, err = parseTrustedProxies([]string{"10.0.0.0/8", "not-a-cidr"}); err == nil {
		t.Fatal("expected error for invalid CIDR")
	}
}
