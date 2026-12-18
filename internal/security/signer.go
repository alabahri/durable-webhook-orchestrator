package security

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"
)

func SignPayload(secret string, body []byte, tsUnix int64) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(strconv.FormatInt(tsUnix, 10)))
	mac.Write([]byte("."))
	mac.Write(body)
	sig := hex.EncodeToString(mac.Sum(nil))
	return fmt.Sprintf("t=%d,v1=%s", tsUnix, sig)
}

func VerifySignature(secret string, body []byte, header string, now time.Time, maxAge time.Duration) bool {
	if header == "" {
		return false
	}
	var tsStr, v1Hex string
	for _, part := range strings.Split(header, ",") {
		kv := strings.SplitN(strings.TrimSpace(part), "=", 2)
		if len(kv) != 2 {
			continue
		}
		switch kv[0] {
		case "t":
			tsStr = kv[1]
		case "v1":
			v1Hex = kv[1]
		}
	}
	if tsStr == "" || v1Hex == "" {
		return false
	}
	tsSec, err := strconv.ParseInt(tsStr, 10, 64)
	if err != nil {
		return false
	}
	diff := now.Unix() - tsSec
	if diff < 0 {
		diff = -diff
	}
	if time.Duration(diff)*time.Second > maxAge {
		return false
	}

	provided, err := hex.DecodeString(v1Hex)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(tsStr))
	mac.Write([]byte("."))
	mac.Write(body)
	expected := mac.Sum(nil)

	return hmac.Equal(provided, expected)
}

func isBlockedAddr(addr netip.Addr) bool {
	addr = addr.Unmap()
	if addr.IsLoopback() || addr.IsPrivate() || addr.IsLinkLocalUnicast() ||
		addr.IsLinkLocalMulticast() || addr.IsMulticast() || addr.IsUnspecified() {
		return true
	}
	if addr.Is4() {
		// Block CGNAT 100.64.0.0/10
		cgnat := netip.MustParsePrefix("100.64.0.0/10")
		if cgnat.Contains(addr) {
			return true
		}
	}
	return false
}

func ValidateTargetURL(rawURL string, allowLoopbackForTests bool) error {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("invalid URL: %w", err)
	}
	if parsed.Scheme != "https" && parsed.Scheme != "http" {
		return fmt.Errorf("unsupported scheme %q", parsed.Scheme)
	}
	if parsed.User != nil {
		return fmt.Errorf("embedded URL credentials forbidden")
	}

	host := strings.ToLower(parsed.Hostname())
	if host == "" {
		return fmt.Errorf("missing hostname")
	}

	if allowLoopbackForTests && (host == "127.0.0.1" || host == "localhost" || host == "::1") {
		return nil
	}

	if host == "localhost" || host == "metadata" || host == "metadata.google.internal" ||
		strings.HasSuffix(host, ".local") || strings.HasSuffix(host, ".internal") ||
		strings.HasSuffix(host, ".localhost") {
		return fmt.Errorf("blocked internal hostname %q", host)
	}

	if addr, err := netip.ParseAddr(host); err == nil {
		if isBlockedAddr(addr) {
			return fmt.Errorf("blocked private or reserved IP %q", addr.String())
		}
	}
	return nil
}
