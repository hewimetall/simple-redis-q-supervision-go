// Package host is the supervisor identity written into Redis member names.
package host

import (
	"os"
	"strings"
)

// Name reads HOSTNAME, then /etc/hostname, and keeps letters, digits, '.', '_' and '-'.
// Anything else becomes '-'. An empty result is "localhost".
func Name() string {
	if value, ok := os.LookupEnv("HOSTNAME"); ok {
		trimmed := strings.TrimSpace(value)
		if trimmed != "" {
			return sanitize(trimmed)
		}
	}
	raw, err := os.ReadFile("/etc/hostname")
	if err == nil {
		trimmed := sanitize(strings.TrimSpace(string(raw)))
		if trimmed != "" {
			return trimmed
		}
	}
	return "localhost"
}

func sanitize(value string) string {
	var b strings.Builder
	b.Grow(len(value))
	for _, r := range value {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '_', r == '-':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	return b.String()
}
