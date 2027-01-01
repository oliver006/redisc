package redisc

import (
	"net"
	"strconv"
	"strings"
)

// nodeAddress accepts the bracketed and bare IPv6 forms used by Redis.
// The caller resolves an empty host against the node that sent the reply.
func nodeAddress(host string, port int) (string, bool) {
	if port < 1 || port > 65535 {
		return "", false
	}
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
		if !strings.Contains(host, ":") {
			return "", false
		}
	}
	if host != "" && net.ParseIP(host) == nil && !validHostname(host) {
		return "", false
	}
	return net.JoinHostPort(host, strconv.Itoa(port)), true
}

func validHostname(host string) bool {
	host = strings.TrimSuffix(host, ".")
	if len(host) > 253 {
		return false
	}
	hasNonDigit := false
	for _, label := range strings.Split(host, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, ch := range label {
			switch {
			case ch >= '0' && ch <= '9':
			case ch >= 'a' && ch <= 'z', ch >= 'A' && ch <= 'Z', ch == '-', ch == '_':
				hasNonDigit = true
			default:
				return false
			}
		}
	}
	// A dotted numeric address must have passed net.ParseIP.
	return hasNonDigit
}
