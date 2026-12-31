package handlers

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"

	"github.com/Conflux-Chain/confura/util/viper"
	"github.com/sirupsen/logrus"
)

// defaultTrustedProxies are the proxy networks whose forwarded headers are
// trusted by default. Only the loopback networks are assumed to be proxies; a
// deployment whose proxy connects from another network must configure the
// actual proxy addresses or proxy-only subnets by
// `requestControl.trustedProxies`, because ordinary clients may share private
// networks with the proxy.
var defaultTrustedProxies = []string{
	"127.0.0.0/8",
	"::1/128",
}

var trustedProxies = mustParseTrustedProxies(defaultTrustedProxies)

const (
	clientIPHeaderXForwardedFor = "X-Forwarded-For"
	clientIPHeaderXRealIP       = "X-Real-Ip"
)

// clientIPHeader is the single header whose value is trusted when the request
// comes from a trusted proxy. Reading only one header prevents a client from
// choosing its IP through the header the proxy does not overwrite.
var clientIPHeader = clientIPHeaderXForwardedFor

// MustInitTrustedProxiesFromViper replaces the default trusted proxies with
// the CIDRs configured by `requestControl.trustedProxies`. An explicitly empty
// list disables trusted proxies, while an absent list keeps the defaults.
func MustInitTrustedProxiesFromViper() {
	if err := initTrustedProxiesFromViper(); err != nil {
		logrus.WithError(err).Fatal("Invalid trusted proxies configuration")
	}
}

func initTrustedProxiesFromViper() error {
	var conf struct {
		TrustedProxies []string
		ClientIPHeader string `default:"X-Forwarded-For"`
	}
	if err := viper.UnmarshalKey("requestControl", &conf); err != nil {
		return err
	}

	header, err := resolveClientIPHeader(conf.ClientIPHeader)
	if err != nil {
		return err
	}
	clientIPHeader = header

	if conf.TrustedProxies == nil { // not configured, keep the defaults
		return nil
	}

	proxies, err := parseTrustedProxies(conf.TrustedProxies)
	if err != nil {
		return err
	}
	trustedProxies = proxies
	return nil
}

func resolveClientIPHeader(header string) (string, error) {
	switch {
	case strings.EqualFold(header, clientIPHeaderXForwardedFor):
		return clientIPHeaderXForwardedFor, nil
	case strings.EqualFold(header, clientIPHeaderXRealIP):
		return clientIPHeaderXRealIP, nil
	default:
		return "", fmt.Errorf(
			"invalid client IP header %q: must be %q or %q",
			header, clientIPHeaderXForwardedFor, clientIPHeaderXRealIP,
		)
	}
}

func mustParseTrustedProxies(cidrs []string) []netip.Prefix {
	proxies, err := parseTrustedProxies(cidrs)
	if err != nil {
		logrus.WithError(err).Fatal("Invalid default trusted proxies")
	}
	return proxies
}

func parseTrustedProxies(cidrs []string) ([]netip.Prefix, error) {
	proxies := make([]netip.Prefix, 0, len(cidrs))
	for _, cidr := range cidrs {
		prefix, err := netip.ParsePrefix(strings.TrimSpace(cidr))
		if err != nil {
			return nil, fmt.Errorf("invalid trusted proxy CIDR %q: %w", cidr, err)
		}
		prefix, err = normalizePrefix(prefix)
		if err != nil {
			return nil, err
		}
		proxies = append(proxies, prefix.Masked())
	}
	return proxies, nil
}

// normalizePrefix converts an IPv4-mapped IPv6 prefix to its IPv4 prefix
// because addresses are unmapped before matching. A mapped prefix shorter than
// 96 bits contains addresses that cannot be represented as IPv4 prefixes.
func normalizePrefix(prefix netip.Prefix) (netip.Prefix, error) {
	if !prefix.Addr().Is4In6() {
		return prefix, nil
	}
	if prefix.Bits() < 96 {
		return netip.Prefix{}, fmt.Errorf("IPv4-mapped prefix %q must be at least 96 bits long", prefix)
	}
	return netip.PrefixFrom(prefix.Addr().Unmap(), prefix.Bits()-96), nil
}

// GetIPAddress returns the client IP address of the request.
//
// The configured client IP header is only trusted when the request is received
// from a configured proxy. For X-Forwarded-For, the rightmost address which is
// not itself a trusted proxy is returned, so that a direct client cannot spoof
// its address by a forged header.
func GetIPAddress(r *http.Request) string {
	remote, ok := remoteAddr(r)
	if !ok {
		return fallbackRemoteAddr(r)
	}
	if !isTrustedProxy(remote) {
		return remote.String()
	}

	if clientIPHeader == clientIPHeaderXRealIP {
		if addr, ok := parseForwardedIP(r.Header.Get(clientIPHeaderXRealIP)); ok {
			return addr.String()
		}
		return remote.String()
	}

	forwarded := strings.Join(r.Header.Values(clientIPHeaderXForwardedFor), ",")
	for _, value := range slices.Backward(strings.Split(forwarded, ",")) {
		addr, ok := parseForwardedIP(value)
		if !ok || isTrustedProxy(addr) {
			continue
		}
		return addr.String()
	}

	return remote.String()
}

func remoteAddr(r *http.Request) (netip.Addr, bool) {
	host := r.RemoteAddr
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return netip.Addr{}, false
	}
	return normalizeAddr(addr), true
}

// fallbackRemoteAddr keeps the previous behavior for a remote address which
// does not contain an IP address, e.g. a host name.
func fallbackRemoteAddr(r *http.Request) string {
	host := r.RemoteAddr
	if h, _, err := net.SplitHostPort(host); err == nil {
		return h
	}
	return r.RemoteAddr
}

func parseForwardedIP(value string) (netip.Addr, bool) {
	value = strings.TrimSpace(value)
	if len(value) == 0 {
		return netip.Addr{}, false
	}
	if addr, err := netip.ParseAddr(value); err == nil {
		return normalizeAddr(addr), true
	}
	if addrPort, err := netip.ParseAddrPort(value); err == nil {
		return normalizeAddr(addrPort.Addr()), true
	}
	return netip.Addr{}, false
}

func normalizeAddr(addr netip.Addr) netip.Addr {
	return addr.Unmap().WithZone("")
}

func isTrustedProxy(addr netip.Addr) bool {
	for _, prefix := range trustedProxies {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

func GetIPAddressFromContext(ctx context.Context) (string, bool) {
	val, ok := ctx.Value(CtxKeyRealIP).(string)
	return val, ok
}

func GetAccessToken(r *http.Request) string {
	if r == nil || r.URL == nil {
		return ""
	}

	// Access token can be passed in with the following two ways:
	// Appended after the root path with pattern: http://example.com/${accessToken}.
	key := strings.TrimLeft(r.URL.EscapedPath(), "/")
	if idx := strings.Index(key, "/"); idx > 0 {
		key = key[:idx]
	}

	if len(key) > 0 {
		ekey, err := url.PathUnescape(key)
		if err == nil {
			return ekey
		}
	}

	// Or attached in the HTTP header with the key of "Access-Token".
	return r.Header.Get("Access-Token")
}

func GetAccessTokenFromContext(ctx context.Context) (string, bool) {
	val, ok := ctx.Value(CtxKeyAccessToken).(string)
	return val, ok
}

func GetRequestOriginFromContext(ctx context.Context) (string, bool) {
	val, ok := ctx.Value(CtxKeyReqOrigin).(string)
	return val, ok
}

func GetUserAgentFromContext(ctx context.Context) (string, bool) {
	val, ok := ctx.Value(CtxKeyUserAgent).(string)
	return val, ok
}

func GetAuthIdFromContext(ctx context.Context) (string, bool) {
	authId, ok := ctx.Value(CtxKeyAuthId).(string)
	return authId, ok
}

func GetQueryParamsFromContext(ctx context.Context) (url.Values, bool) {
	val, ok := ctx.Value(CtxKeyQueryParams).(url.Values)
	return val, ok
}
