// Package config reads the parent settings from CLI flags and SIMPLE_Q_*.
// The parent does not load the Python App.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/hewimetall/simple-redis-q-supervision-go/internal/policy"
)

const (
	defaultHeartbeat = 15
	defaultMissed    = 4
	defaultSoft      = 0.80
	defaultHard      = 0.95
)

// Parent is everything the supervisor itself needs.
type Parent struct {
	RedisURL         string
	HeartbeatSecs    uint64
	MissedHeartbeats uint64
	MemorySoftRatio  float64
	MemoryHardRatio  float64
	Limits           policy.Limits
}

// Load reads REDIS_URL and the SIMPLE_Q_* values the parent enforces.
// Flag byte limits replace the environment. A bad byte limit is a
// *policy.ChildMemoryConfigError.
func Load(softFlag, hardFlag *string) (Parent, error) {
	url, ok := os.LookupEnv("REDIS_URL")
	if !ok || strings.TrimSpace(url) == "" {
		return Parent{}, fmt.Errorf("REDIS_URL is required")
	}
	heartbeat, err := readU64("SIMPLE_Q_HEARTBEAT_SECS", defaultHeartbeat, true)
	if err != nil {
		return Parent{}, err
	}
	missed, err := readU64("SIMPLE_Q_MISSED_HEARTBEATS", defaultMissed, true)
	if err != nil {
		return Parent{}, err
	}
	soft, err := readRatio("SIMPLE_Q_MEMORY_SOFT_RATIO", defaultSoft)
	if err != nil {
		return Parent{}, err
	}
	hard, err := readRatio("SIMPLE_Q_MEMORY_HARD_RATIO", defaultHard)
	if err != nil {
		return Parent{}, err
	}
	if soft >= hard {
		return Parent{}, fmt.Errorf("SIMPLE_Q_MEMORY_SOFT_RATIO must be below SIMPLE_Q_MEMORY_HARD_RATIO")
	}
	configuredSoft, err := envBytes("SIMPLE_Q_CHILD_MEMORY_SOFT")
	if err != nil {
		return Parent{}, err
	}
	configuredHard, err := envBytes("SIMPLE_Q_CHILD_MEMORY_HARD")
	if err != nil {
		return Parent{}, err
	}
	limits, err := policy.LoadLimits(configuredSoft, configuredHard, softFlag, hardFlag)
	if err != nil {
		return Parent{}, err
	}
	return Parent{
		RedisURL:         url,
		HeartbeatSecs:    heartbeat,
		MissedHeartbeats: missed,
		MemorySoftRatio:  soft,
		MemoryHardRatio:  hard,
		Limits:           limits,
	}, nil
}

// FactoryEnabled is --factory, or SIMPLE_Q_APP_FACTORY set to 1, true, yes, or on.
func FactoryEnabled(flag bool) bool {
	if flag {
		return true
	}
	value, ok := os.LookupEnv("SIMPLE_Q_APP_FACTORY")
	if !ok {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func envBytes(name string) (*uint64, error) {
	raw, ok := os.LookupEnv(name)
	if !ok {
		return nil, nil
	}
	return policy.ParseByteSizeEnv(raw, true)
}

func readU64(name string, fallback uint64, positive bool) (uint64, error) {
	raw, ok := os.LookupEnv(name)
	if !ok {
		return fallback, nil
	}
	value, err := parseU64(raw)
	if err != nil {
		return 0, fmt.Errorf("%s=%s does not parse as an integer", name, raw)
	}
	if positive && value == 0 {
		return 0, fmt.Errorf("%s must be greater than zero", name)
	}
	return value, nil
}

// parseU64 accepts the leading '+' that Rust's u64 parser accepts.
func parseU64(raw string) (uint64, error) {
	text := strings.TrimSpace(raw)
	text = strings.TrimPrefix(text, "+")
	return strconv.ParseUint(text, 10, 64)
}

func readRatio(name string, fallback float64) (float64, error) {
	raw, ok := os.LookupEnv(name)
	if !ok {
		return fallback, nil
	}
	value, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil {
		return 0, fmt.Errorf("%s=%s does not parse as a number", name, raw)
	}
	if value <= 0 || value >= 1 || value != value {
		return 0, fmt.Errorf("%s must be in (0, 1)", name)
	}
	return value, nil
}
