package config

import (
	"errors"
	"testing"

	"github.com/hewimetall/simple-redis-q-supervision-go/internal/policy"
)

func TestDefaults(t *testing.T) {
	t.Setenv("REDIS_URL", "redis://127.0.0.1:6379/0")
	cfg, err := Load(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HeartbeatSecs != 15 || cfg.MissedHeartbeats != 4 || cfg.MemorySoftRatio != 0.80 || cfg.MemoryHardRatio != 0.95 {
		t.Fatal(cfg)
	}
	if cfg.Limits.Soft != nil || cfg.Limits.Hard != nil {
		t.Fatal(cfg.Limits)
	}
}

func TestFlagWinsAndBadLimitIsMemoryConfig(t *testing.T) {
	t.Setenv("REDIS_URL", "redis://127.0.0.1:6379/0")
	t.Setenv("SIMPLE_Q_CHILD_MEMORY_SOFT", "1")
	t.Setenv("SIMPLE_Q_CHILD_MEMORY_HARD", "2")
	soft := "512K"
	hard := "1G"
	cfg, err := Load(&soft, &hard)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Limits.Soft == nil || *cfg.Limits.Soft != 512*1024 || *cfg.Limits.Hard != 1024*1024*1024 {
		t.Fatal(cfg.Limits)
	}
	bad := "0"
	_, err = Load(&bad, nil)
	var mem *policy.ChildMemoryConfigError
	if !errors.As(err, &mem) {
		t.Fatalf("got %v", err)
	}
}

func TestFactoryEnv(t *testing.T) {
	t.Setenv("SIMPLE_Q_APP_FACTORY", " YES ")
	if !FactoryEnabled(false) {
		t.Fatal("yes")
	}
	t.Setenv("SIMPLE_Q_APP_FACTORY", "false")
	if FactoryEnabled(false) {
		t.Fatal("false stays off")
	}
	if !FactoryEnabled(true) {
		t.Fatal("flag")
	}
}

func TestHeartbeatAcceptsLeadingPlus(t *testing.T) {
	t.Setenv("REDIS_URL", "redis://127.0.0.1:6379/0")
	t.Setenv("SIMPLE_Q_HEARTBEAT_SECS", "+15")
	t.Setenv("SIMPLE_Q_MISSED_HEARTBEATS", "+4")
	cfg, err := Load(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HeartbeatSecs != 15 || cfg.MissedHeartbeats != 4 {
		t.Fatal(cfg)
	}
	t.Setenv("SIMPLE_Q_HEARTBEAT_SECS", "+0")
	if _, err := Load(nil, nil); err == nil {
		t.Fatal("zero stays illegal")
	}
}

func TestRatioOrder(t *testing.T) {
	t.Setenv("REDIS_URL", "redis://127.0.0.1:6379/0")
	t.Setenv("SIMPLE_Q_MEMORY_SOFT_RATIO", "0.99")
	t.Setenv("SIMPLE_Q_MEMORY_HARD_RATIO", "0.80")
	_, err := Load(nil, nil)
	if err == nil || !contains(err.Error(), "must be below") {
		t.Fatal(err)
	}
}

func contains(s, part string) bool {
	return len(s) >= len(part) && (s == part || search(s, part))
}

func search(s, part string) bool {
	for i := 0; i+len(part) <= len(s); i++ {
		if s[i:i+len(part)] == part {
			return true
		}
	}
	return false
}
