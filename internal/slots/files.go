// Package slots clears the Prometheus multiprocess files one worker slot reuses.
package slots

import (
	"os"
	"path/filepath"
	"strings"
)

// ResetGauges removes gauge_live*_<slot>.db. Counters stay, so a recycled slot
// does not keep the previous process's live gauges.
func ResetGauges(dir string, slot uint32) (int, error) {
	return removeMatching(dir, func(name string) bool {
		return strings.HasPrefix(name, "gauge_live") && strings.HasSuffix(name, "_"+itoa(slot)+".db")
	})
}

// WipeDB removes every .db file in dir, creating dir when it is missing.
func WipeDB(dir string) (int, error) {
	if _, err := os.Stat(dir); err != nil {
		if os.IsNotExist(err) {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return 0, err
			}
			return 0, nil
		}
		return 0, err
	}
	return removeMatching(dir, func(name string) bool {
		return strings.HasSuffix(name, ".db")
	})
}

func removeMatching(dir string, match func(name string) bool) (int, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	removed := 0
	for _, entry := range entries {
		name := entry.Name()
		if !match(name) {
			continue
		}
		if err := os.Remove(filepath.Join(dir, name)); err != nil && !os.IsNotExist(err) {
			return removed, err
		}
		removed++
	}
	return removed, nil
}

func itoa(v uint32) string {
	if v == 0 {
		return "0"
	}
	var buf [10]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}
