//go:build linux

package linuxfd

import (
	"os"
	"strings"

	"github.com/hewimetall/simple-redis-q-supervision-go/internal/policy"
)

// ContainerMemory reads the three cgroup v2 files the supervisor uses:
// memory.current, memory.max, and memory.stat. Usage is current minus inactive_file.
func ContainerMemory() (usage, limit uint64, ok bool) {
	dir, ok := memoryDir()
	if !ok {
		return 0, 0, false
	}
	currentRaw, err := os.ReadFile(dir + "/memory.current")
	if err != nil {
		return 0, 0, false
	}
	current, err := parseU64(strings.TrimSpace(string(currentRaw)))
	if err != nil {
		return 0, 0, false
	}
	maxRaw, err := os.ReadFile(dir + "/memory.max")
	if err != nil {
		return 0, 0, false
	}
	limit, ok = policy.ParseMemoryMax(string(maxRaw))
	if !ok {
		return 0, 0, false
	}
	stat, err := os.ReadFile(dir + "/memory.stat")
	if err != nil {
		stat = nil
	}
	inactive, has := policy.InactiveFileBytes(string(stat))
	return policy.WorkingSet(current, inactive, has), limit, true
}

// FiniteMemoryMax is memory.max when it is a positive number.
func FiniteMemoryMax() (uint64, bool) {
	dir, ok := memoryDir()
	if !ok {
		return 0, false
	}
	raw, err := os.ReadFile(dir + "/memory.max")
	if err != nil {
		return 0, false
	}
	return policy.ParseMemoryMax(string(raw))
}

func memoryDir() (string, bool) {
	raw, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return "", false
	}
	return policy.CgroupMemoryDir(string(raw))
}

func parseU64(text string) (uint64, error) {
	var n uint64
	for _, c := range text {
		if c < '0' || c > '9' {
			return 0, os.ErrInvalid
		}
		n = n*10 + uint64(c-'0')
	}
	if text == "" {
		return 0, os.ErrInvalid
	}
	return n, nil
}
