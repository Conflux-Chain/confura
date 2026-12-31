package handlers

import (
	"net/http"
	"net/netip"
	"testing"

	spfviper "github.com/spf13/viper"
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
		{"private remote is not a proxy by default", "10.0.0.5:8080", "203.0.113.7", "", "10.0.0.5"},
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
	// The loopback networks are trusted proxies by default.
	for _, tc := range []struct{ name, remote, xff, realIP, want string }{
		{"X-Forwarded-For", "127.0.0.1:8080", "203.0.113.7", "", "203.0.113.7"},
		{"rightmost untrusted hop", "127.0.0.1:8080", "8.8.8.8, 203.0.113.7", "", "203.0.113.7"},
		{"skips trusted hops", "127.0.0.1:8080", "203.0.113.7, 127.0.0.2", "", "203.0.113.7"},
		{"X-Real-Ip is not read by default", "127.0.0.1:8080", "", "203.0.113.7", "127.0.0.1"},
		{"canonical IPv6", "127.0.0.1:8080", "2001:4860:0000:0000:0000:0000:0000:0001", "", "2001:4860::1"},
		{"forwarded with ports", "127.0.0.1:8080", "203.0.113.7:5555, 127.0.0.2:80", "", "203.0.113.7"},
		{"IPv4-mapped trusted proxy", "[::ffff:127.0.0.1]:8080", "203.0.113.7", "", "203.0.113.7"},
		{"IPv4-mapped client", "127.0.0.1:8080", "::ffff:203.0.113.7", "", "203.0.113.7"},
		{"no forwarded header", "127.0.0.1:8080", "", "", "127.0.0.1"},
		{"invalid forwarded header", "127.0.0.1:8080", "not-an-ip", "", "127.0.0.1"},
		{"trusted hops only", "127.0.0.1:8080", "127.0.0.2, 127.0.0.3", "", "127.0.0.1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := GetIPAddress(newIPRequest(tc.remote, tc.xff, tc.realIP)); got != tc.want {
				t.Errorf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestGetIPAddressMultipleForwardedHeaders(t *testing.T) {
	r := newIPRequest("127.0.0.1:8080", "", "")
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
	if got, want := GetIPAddress(newIPRequest("127.0.0.1:8080", "8.8.8.8", "")), "127.0.0.1"; got != want {
		t.Errorf("replaced default: got %q, want %q", got, want)
	}
	// A direct client still cannot spoof its address.
	if got, want := GetIPAddress(newIPRequest("192.0.2.1:8080", "8.8.8.8", "")), "192.0.2.1"; got != want {
		t.Errorf("direct client: got %q, want %q", got, want)
	}
}

func TestGetIPAddressProxyInPrivateNetwork(t *testing.T) {
	previous := trustedProxies
	t.Cleanup(func() { trustedProxies = previous })

	// Only the proxy itself is trusted; clients sharing its private network keep
	// their own addresses from X-Forwarded-For.
	trustedProxies = mustParseTrustedProxies([]string{"10.0.0.5/32"})

	for _, tc := range []struct{ name, xff, want string }{
		{"first client", "10.1.0.1", "10.1.0.1"},
		{"second client", "10.1.0.2", "10.1.0.2"},
		{"spoofed chain", "8.8.8.8, 10.1.0.1", "10.1.0.1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := GetIPAddress(newIPRequest("10.0.0.5:8080", tc.xff, "")); got != tc.want {
				t.Errorf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestGetIPAddressXRealIPHeader(t *testing.T) {
	previousProxies, previousHeader := trustedProxies, clientIPHeader
	t.Cleanup(func() {
		trustedProxies, clientIPHeader = previousProxies, previousHeader
	})

	trustedProxies = mustParseTrustedProxies([]string{"10.0.0.5/32"})
	clientIPHeader = clientIPHeaderXRealIP

	// Only X-Real-Ip is read; a client-supplied X-Forwarded-For is ignored.
	if got, want := GetIPAddress(newIPRequest("10.0.0.5:8080", "8.8.8.8", "10.1.0.1")), "10.1.0.1"; got != want {
		t.Errorf("X-Real-Ip: got %q, want %q", got, want)
	}
	// X-Forwarded-For is not a fallback when the authoritative header is absent.
	if got, want := GetIPAddress(newIPRequest("10.0.0.5:8080", "8.8.8.8", "")), "10.0.0.5"; got != want {
		t.Errorf("without X-Real-Ip: got %q, want %q", got, want)
	}
	// A direct client cannot spoof X-Real-Ip.
	if got, want := GetIPAddress(newIPRequest("203.0.113.7:8080", "8.8.8.8", "9.9.9.9")), "203.0.113.7"; got != want {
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

func TestParseTrustedProxiesIPv4MappedPrefix(t *testing.T) {
	proxies, err := parseTrustedProxies([]string{"::ffff:192.0.2.0/120", "::ffff:0:0/96"})
	if err != nil {
		t.Fatal(err)
	}
	if len(proxies) != 2 || proxies[0].String() != "192.0.2.0/24" || proxies[1].String() != "0.0.0.0/0" {
		t.Fatalf("unexpected proxies %v", proxies)
	}

	previous := trustedProxies
	t.Cleanup(func() { trustedProxies = previous })
	trustedProxies = proxies
	if !isTrustedProxy(netip.MustParseAddr("192.0.2.1")) {
		t.Fatal("IPv4-mapped prefix did not match the IPv4 address")
	}

	if _, err = parseTrustedProxies([]string{"::ffff:192.0.2.0/80"}); err == nil {
		t.Fatal("expected error for IPv4-mapped prefix shorter than 96 bits")
	}
}

func TestInitTrustedProxiesFromViper(t *testing.T) {
	previousProxies, previousHeader := trustedProxies, clientIPHeader
	t.Cleanup(func() {
		spfviper.Reset()
		trustedProxies, clientIPHeader = previousProxies, previousHeader
	})

	// An unconfigured list keeps the defaults.
	spfviper.Reset()
	trustedProxies = mustParseTrustedProxies(defaultTrustedProxies)
	clientIPHeader = clientIPHeaderXForwardedFor
	if err := initTrustedProxiesFromViper(); err != nil {
		t.Fatal(err)
	}
	if !isTrustedProxy(netip.MustParseAddr("127.0.0.1")) || isTrustedProxy(netip.MustParseAddr("10.0.0.5")) {
		t.Fatal("unconfigured defaults were not kept")
	}
	if clientIPHeader != clientIPHeaderXForwardedFor {
		t.Fatal("unconfigured default header was not kept")
	}

	// A configured list replaces the defaults.
	spfviper.Reset()
	spfviper.Set("requestControl.trustedProxies", []string{"198.51.100.10/32"})
	spfviper.Set("requestControl.clientIPHeader", "x-real-ip")
	if err := initTrustedProxiesFromViper(); err != nil {
		t.Fatal(err)
	}
	if !isTrustedProxy(netip.MustParseAddr("198.51.100.10")) || isTrustedProxy(netip.MustParseAddr("127.0.0.1")) {
		t.Fatal("configured proxies were not applied")
	}
	if clientIPHeader != clientIPHeaderXRealIP {
		t.Fatal("configured client IP header was not applied")
	}

	// An explicitly empty list disables trusted proxies.
	spfviper.Reset()
	spfviper.Set("requestControl.trustedProxies", []string{})
	if err := initTrustedProxiesFromViper(); err != nil {
		t.Fatal(err)
	}
	if isTrustedProxy(netip.MustParseAddr("127.0.0.1")) || isTrustedProxy(netip.MustParseAddr("10.0.0.5")) {
		t.Fatal("explicit empty list did not disable trusted proxies")
	}

	// An unknown client IP header is rejected.
	spfviper.Reset()
	spfviper.Set("requestControl.clientIPHeader", "X-Client-IP")
	if err := initTrustedProxiesFromViper(); err == nil {
		t.Fatal("expected error for invalid client IP header")
	}
}
