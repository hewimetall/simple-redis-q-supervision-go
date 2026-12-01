package policy

import (
	"fmt"
	"math"
	"math/bits"
	"strconv"
	"strings"
	"unicode"
)

// Limits are the optional per-child RSS ceilings. Either side may be unset.
type Limits struct {
	Soft *uint64
	Hard *uint64
}

// ChildMemoryConfigError is a limit the supervisor will not start with.
// The process exits 3.
type ChildMemoryConfigError struct {
	message string
}

func (e *ChildMemoryConfigError) Error() string { return e.message }

func invalidLimit(raw string) error {
	return &ChildMemoryConfigError{message: fmt.Sprintf(
		"child memory limit '%s' is invalid; expected a positive integer in bytes or with suffix K, M, or G",
		raw,
	)}
}

func zeroLimit(raw string) error {
	return &ChildMemoryConfigError{message: fmt.Sprintf(
		"child memory limit '%s' is invalid; the value must be greater than zero",
		raw,
	)}
}

// ParseByteSize accepts 512K, 1500M, 1G, an optional B, and a bare byte count.
// K, M, and G are powers of 1024.
func ParseByteSize(raw string) (uint64, error) {
	value, err := parseQuantity(raw)
	if err == nil {
		return value, nil
	}
	if quantityIsZero(raw) {
		return 0, zeroLimit(raw)
	}
	return 0, invalidLimit(raw)
}

func parseQuantity(raw string) (uint64, error) {
	text := strings.TrimSpace(raw)
	if text == "" {
		return 0, invalidLimit(raw)
	}
	split := len(text)
	for i, r := range text {
		if r > unicode.MaxASCII || !unicode.IsDigit(r) {
			split = i
			break
		}
	}
	digits, suffix := text[:split], text[split:]
	if digits == "" {
		return 0, invalidLimit(raw)
	}
	suffix = strings.ToLower(strings.TrimSpace(suffix))
	var multiplier uint64
	switch suffix {
	case "", "b":
		multiplier = 1
	case "k", "kb":
		multiplier = 1024
	case "m", "mb":
		multiplier = 1024 * 1024
	case "g", "gb":
		multiplier = 1024 * 1024 * 1024
	default:
		return 0, invalidLimit(raw)
	}
	value, err := strconv.ParseUint(digits, 10, 64)
	if err != nil || value == 0 {
		return 0, invalidLimit(raw)
	}
	hi, lo := bits.Mul64(value, multiplier)
	if hi != 0 {
		return 0, invalidLimit(raw)
	}
	return lo, nil
}

func quantityIsZero(raw string) bool {
	text := strings.TrimSpace(raw)
	split := len(text)
	for i, r := range text {
		if r > unicode.MaxASCII || !unicode.IsDigit(r) {
			split = i
			break
		}
	}
	digits, suffix := text[:split], strings.ToLower(strings.TrimSpace(text[split:]))
	switch suffix {
	case "", "b", "k", "kb", "m", "mb", "g", "gb":
	default:
		return false
	}
	value, err := strconv.ParseUint(digits, 10, 64)
	return err == nil && value == 0
}

// LoadLimits lets a flag replace the value already read from the environment.
func LoadLimits(configuredSoft, configuredHard *uint64, softFlag, hardFlag *string) (Limits, error) {
	soft, err := pickLimit(softFlag, configuredSoft)
	if err != nil {
		return Limits{}, err
	}
	hard, err := pickLimit(hardFlag, configuredHard)
	if err != nil {
		return Limits{}, err
	}
	if soft != nil && hard != nil && *soft >= *hard {
		return Limits{}, &ChildMemoryConfigError{message: fmt.Sprintf(
			"child memory limits are invalid; soft limit %d is not below hard limit %d",
			*soft, *hard,
		)}
	}
	return Limits{Soft: soft, Hard: hard}, nil
}

func pickLimit(flag *string, configured *uint64) (*uint64, error) {
	if flag != nil {
		value, err := ParseByteSize(*flag)
		if err != nil {
			return nil, err
		}
		return &value, nil
	}
	return configured, nil
}

// ParseByteSizeEnv parses SIMPLE_Q_CHILD_MEMORY_*. An unset variable is unset.
func ParseByteSizeEnv(raw string, ok bool) (*uint64, error) {
	if !ok {
		return nil, nil
	}
	value, err := ParseByteSize(raw)
	if err != nil {
		return nil, err
	}
	return &value, nil
}

// QueueName is one non-empty word of lowercase ASCII letters and digits.
func QueueName(queue string) error {
	if queue == "" {
		return fmt.Errorf("queue `%s` must be a lowercase ascii word such as `default`", queue)
	}
	for i := 0; i < len(queue); i++ {
		c := queue[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') {
			return fmt.Errorf("queue `%s` must be a lowercase ascii word such as `default`", queue)
		}
	}
	return nil
}

// MemoryAction is what the container ratio asks for this second.
type MemoryAction int

const (
	MemoryNone MemoryAction = iota
	MemoryDrain
	MemoryKill
)

// ByteAction is what one child's own RSS asks for.
type ByteAction int

const (
	ByteNone ByteAction = iota
	ByteDrain
	ByteKill
)

func ByteActionOf(rss uint64, soft, hard *uint64) ByteAction {
	if hard != nil && rss >= *hard {
		return ByteKill
	}
	if soft != nil && rss >= *soft {
		return ByteDrain
	}
	return ByteNone
}

// MemoryActionOf compares usage with fractions of memory.max.
// A soft ratio at or above the hard ratio is pulled down so a drain still
// happens before the kill.
func MemoryActionOf(current, limit uint64, soft, hard float64) MemoryAction {
	if limit == 0 || current == 0 {
		return MemoryNone
	}
	if !isFinite(soft) || !isFinite(hard) || soft <= 0 || hard <= 0 || hard >= 1 {
		return MemoryNone
	}
	if soft >= hard {
		soft = hard * 0.8
	}
	hardBytes := threshold(limit, hard)
	softBytes := threshold(limit, soft)
	if hardBytes == 0 {
		return MemoryNone
	}
	if current >= hardBytes {
		return MemoryKill
	}
	if softBytes > 0 && current >= softBytes {
		return MemoryDrain
	}
	return MemoryNone
}

func threshold(limit uint64, ratio float64) uint64 {
	millis := uint64(math.Round(ratio * 1000))
	hi, lo := bits.Mul64(limit, millis)
	if hi != 0 {
		return math.MaxUint64 / 1000
	}
	return lo / 1000
}

func isFinite(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}

// ParseMemoryMax reads cgroup memory.max. "max" and empty mean no limit.
func ParseMemoryMax(raw string) (uint64, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "max" {
		return 0, false
	}
	value, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || value == 0 {
		return 0, false
	}
	return value, true
}

// CgroupMemoryDir finds the cgroup v2 mount from a /proc/self/cgroup body.
func CgroupMemoryDir(text string) (string, bool) {
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		rest, ok := strings.CutPrefix(line, "0::")
		if !ok {
			continue
		}
		rest = strings.TrimLeft(rest, "/")
		if rest == "" {
			return "/sys/fs/cgroup", true
		}
		return "/sys/fs/cgroup/" + rest, true
	}
	return "", false
}

// LargestChildToKill returns the child that owns the usage.
// The last child wins a tie. A small RSS is not the container.
func LargestChildToKill(children []ChildRSS, current uint64) (uint32, bool) {
	found := false
	var pid uint32
	var rss uint64
	for _, child := range children {
		if !found || child.RSS >= rss {
			found = true
			pid = child.PID
			rss = child.RSS
		}
	}
	if !found || !ownsUsage(rss, current) {
		return 0, false
	}
	return pid, true
}

func ownsUsage(rss, current uint64) bool {
	if rss == 0 {
		return false
	}
	if rss > math.MaxUint64/2 {
		return true
	}
	return rss*2 >= current
}

// ChildRSS is one live worker and its resident set.
type ChildRSS struct {
	PID uint32
	RSS uint64
}

// DrainCause is why a child was asked to stop taking work.
type DrainCause string

const (
	DrainMemorySoft  DrainCause = "memory_soft"
	DrainMemoryRatio DrainCause = "memory_ratio"
	DrainShutdown    DrainCause = "shutdown"
)

// KillCause is why a child was SIGKILLed.
type KillCause string

const (
	KillMemoryHard  KillCause = "memory_hard"
	KillMemoryRatio KillCause = "memory_ratio"
)

// Planned is one signal for this second.
type Planned struct {
	Kill  bool
	PID   uint32
	Drain DrainCause
	Cause KillCause
}

func DrainSignal(pid uint32, cause DrainCause) Planned {
	return Planned{PID: pid, Drain: cause}
}

func KillSignal(pid uint32, cause KillCause) Planned {
	return Planned{Kill: true, PID: pid, Cause: cause}
}

// PlanMemorySignals is the per-second memory plan.
//
// A soft signal skips a pid whose delivery digit is not zero. A hard signal
// does not read that digit. The ratio adds at most one signal.
func PlanMemorySignals(
	children []ChildRSS,
	soft, hard *uint64,
	occupied, limit *uint64,
	softRatio, hardRatio float64,
	alreadyDrained, busy []uint32,
) []Planned {
	planned := make([]Planned, 0)
	for _, child := range children {
		switch ByteActionOf(child.RSS, soft, hard) {
		case ByteKill:
			planned = append(planned, KillSignal(child.PID, KillMemoryHard))
		case ByteDrain:
			if !contains(alreadyDrained, child.PID) && !contains(busy, child.PID) {
				planned = append(planned, DrainSignal(child.PID, DrainMemorySoft))
			}
		}
	}
	if occupied == nil || limit == nil {
		return planned
	}
	switch MemoryActionOf(*occupied, *limit, softRatio, hardRatio) {
	case MemoryNone:
	case MemoryKill:
		if pid, ok := LargestChildToKill(children, *occupied); ok {
			if !killing(planned, pid) {
				planned = dropDrain(planned, pid)
				planned = append(planned, KillSignal(pid, KillMemoryRatio))
			}
		} else if pid, ok := ratioDrain(children, alreadyDrained, busy, planned); ok {
			planned = append(planned, DrainSignal(pid, DrainMemoryRatio))
		}
	case MemoryDrain:
		if pid, ok := ratioDrain(children, alreadyDrained, busy, planned); ok {
			planned = append(planned, DrainSignal(pid, DrainMemoryRatio))
		}
	}
	return planned
}

func ratioDrain(children []ChildRSS, already, busy []uint32, planned []Planned) (uint32, bool) {
	found := false
	var pid uint32
	var rss uint64
	for _, child := range children {
		if contains(already, child.PID) || contains(busy, child.PID) || killing(planned, child.PID) {
			continue
		}
		if !found || child.RSS >= rss {
			found = true
			pid = child.PID
			rss = child.RSS
		}
	}
	if !found || draining(planned, pid) {
		return 0, false
	}
	return pid, true
}

func killing(planned []Planned, pid uint32) bool {
	for _, signal := range planned {
		if signal.Kill && signal.PID == pid {
			return true
		}
	}
	return false
}

func draining(planned []Planned, pid uint32) bool {
	for _, signal := range planned {
		if !signal.Kill && signal.PID == pid {
			return true
		}
	}
	return false
}

func dropDrain(planned []Planned, pid uint32) []Planned {
	out := planned[:0]
	for _, signal := range planned {
		if !signal.Kill && signal.PID == pid {
			continue
		}
		out = append(out, signal)
	}
	return out
}

func contains(ids []uint32, pid uint32) bool {
	for _, id := range ids {
		if id == pid {
			return true
		}
	}
	return false
}

// HardBudgetExceeds reports processes*hard > memory.max.
func HardBudgetExceeds(processes uint32, hard, memoryMax uint64) bool {
	hi, lo := bits.Mul64(uint64(processes), hard)
	if hi != 0 {
		return math.MaxUint64 > memoryMax
	}
	return lo > memoryMax
}

// InactiveFileBytes reads inactive_file from a cgroup v2 memory.stat.
func InactiveFileBytes(stat string) (uint64, bool) {
	for _, line := range strings.Split(stat, "\n") {
		parts := strings.Fields(line)
		if len(parts) == 0 || parts[0] != "inactive_file" {
			continue
		}
		if len(parts) < 2 {
			return 0, false
		}
		value, err := strconv.ParseUint(parts[1], 10, 64)
		if err != nil {
			return 0, false
		}
		return value, true
	}
	return 0, false
}

// WorkingSet is memory.current minus inactive_file. Without inactive_file the
// usage is memory.current.
func WorkingSet(current uint64, inactive uint64, hasInactive bool) uint64 {
	if !hasInactive || inactive > current {
		if !hasInactive {
			return current
		}
		return 0
	}
	return current - inactive
}

// ChildMemoryProm is the text of simple_q_child_memory.prom.
func ChildMemoryProm(drains, kills uint64) string {
	return fmt.Sprintf(""+
		"# HELP simple_q_child_memory_drains_total Children drained because a memory limit was crossed.\n"+
		"# TYPE simple_q_child_memory_drains_total counter\n"+
		"simple_q_child_memory_drains_total %d\n"+
		"# HELP simple_q_child_memory_kills_total Children killed because a memory limit was crossed.\n"+
		"# TYPE simple_q_child_memory_kills_total counter\n"+
		"simple_q_child_memory_kills_total %d\n",
		drains, kills)
}

// ChildExit is how the supervisor treats one wait status.
type ChildExit int

const (
	// Recycle starts a replacement immediately.
	Recycle ChildExit = iota
	// Restart waits out the backoff, then starts a replacement.
	Restart
	// Fatal stops the supervisor. Exit code 3 is a rejected tracing config.
	Fatal
)

// ClassifyChildExit maps a wait status. A signal has a nil code.
func ClassifyChildExit(success bool, code *int32) ChildExit {
	if success {
		return Recycle
	}
	if code != nil && *code == 3 {
		return Fatal
	}
	return Restart
}

// NextBackoff doubles the pause and stops at 30s. Exit 0 resets the caller to 1s.
func NextBackoff(current int) int {
	if current <= 0 {
		return 1
	}
	next := current * 2
	if next > 30 || next < current {
		return 30
	}
	return next
}
