// Package version is the simple-redis-q release this supervisor is paired with.
//
// The Redis field `version` and `agent-worker info` compare this string with the
// wheel. Override it at build time:
//
//	-ldflags "-X github.com/hewimetall/simple-redis-q-supervision-go/internal/version.Pair=1.3.0"
package version

// Pair is the wheel version written into simple_q:supervisor:{host}.{pid}.
var Pair = "1.3.0"
