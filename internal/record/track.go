// Package record is the supervisor hash simple_q:supervisor:{host}.{pid}.
package record

import (
	"encoding/json"
	"fmt"
	"math"
	"math/bits"
	"strconv"
	"strings"
)

const (
	sigkill = 9

	stateRunning  = "running"
	stateDraining = "draining"
	stateExited   = "exited"
	stateKilled   = "killed"

	reasonMemorySoft  = "memory_soft"
	reasonMemoryRatio = "memory_ratio"
	reasonShutdown    = "shutdown"
	reasonMaxTasks    = "max_tasks"
	reasonMemoryHard  = "memory_hard"
	reasonPingBudget  = "ping_budget"
	reasonSigkill     = "sigkill"
	reasonCrash       = "crash"
)

// SentSignal is the signal the supervisor has sent. The zero value is none.
type SentSignal struct {
	kind  uint8
	cause string
}

const (
	kindNone uint8 = iota
	kindUsr1
	kindKill
)

// Usr1 asks the child to drain.
func Usr1(cause string) SentSignal { return SentSignal{kind: kindUsr1, cause: cause} }

// Kill is a SIGKILL the supervisor chose.
func Kill(cause string) SentSignal { return SentSignal{kind: kindKill, cause: cause} }

func (s SentSignal) isKill() bool { return s.kind == kindKill }
func (s SentSignal) isUsr1() bool { return s.kind == kindUsr1 }

// Counters are the totals on the supervisor hash.
type Counters struct {
	Recycled uint64
	Drains   uint64
	Kills    uint64
	Restarts uint64
}

// ChildTrack is one child the supervisor is watching.
type ChildTrack struct {
	Slot       uint32
	Signal     SentSignal
	ExitCode   *int32
	TermSignal *int32
	RSS        *uint64
	StartedAt  uint64
	EndedAt    *uint64
}

// Start is a child that has just been spawned.
func Start(slot uint32) ChildTrack {
	return ChildTrack{Slot: slot}
}

// ApplySignal records a signal. A second drain is ignored. Anything after Kill is ignored.
// The first soft or ratio drain counts. Shutdown does not. Kill counts a kill and a
// restart immediately, before wait.
func (c *ChildTrack) ApplySignal(signal SentSignal, counters *Counters) {
	if c.Signal.isKill() {
		return
	}
	switch signal.kind {
	case kindNone:
	case kindUsr1:
		if c.Signal.isUsr1() {
			return
		}
		if signal.cause == reasonMemorySoft || signal.cause == reasonMemoryRatio {
			counters.Drains++
		}
		c.Signal = signal
	case kindKill:
		counters.Kills++
		counters.Restarts++
		c.Signal = signal
	}
}

// ApplyExit records wait once. A second call does not move the counters.
// endedAt 0 means the next Redis TIME supplies the timestamp.
func (c *ChildTrack) ApplyExit(code, term *int32, now uint64, counters *Counters) {
	if c.EndedAt != nil {
		return
	}
	c.ExitCode = code
	c.TermSignal = term
	ended := now
	c.EndedAt = &ended
	state, _ := classify(c.Signal, c.ExitCode, c.TermSignal)
	switch state {
	case stateExited:
		counters.Recycled++
	case stateKilled:
		if !c.Signal.isKill() {
			counters.Restarts++
		}
	}
}

// Record is the row written into the supervisor hash. Pid stays 0 until the caller sets it.
func (c ChildTrack) Record() ChildRecord {
	state, reason := classify(c.Signal, c.ExitCode, c.TermSignal)
	exit := c.TermSignal
	if exit == nil {
		exit = c.ExitCode
	}
	return ChildRecord{
		Slot:      c.Slot,
		State:     state,
		Reason:    reason,
		RSS:       c.RSS,
		StartedAt: c.StartedAt,
		EndedAt:   c.EndedAt,
		Exit:      exit,
	}
}

func classify(signal SentSignal, exitCode, term *int32) (string, *string) {
	if exitCode == nil && term == nil {
		switch signal.kind {
		case kindUsr1:
			return stateDraining, strPtr(signal.cause)
		case kindKill:
			return stateKilled, strPtr(signal.cause)
		default:
			return stateRunning, nil
		}
	}
	if signal.isKill() {
		return stateKilled, strPtr(signal.cause)
	}
	if exitCode != nil && *exitCode == 2 {
		return stateKilled, strPtr(reasonPingBudget)
	}
	if term != nil && *term == sigkill {
		return stateKilled, strPtr(reasonSigkill)
	}
	if exitCode != nil && *exitCode == 0 {
		if signal.isUsr1() {
			return stateExited, strPtr(signal.cause)
		}
		return stateExited, strPtr(reasonMaxTasks)
	}
	return stateKilled, strPtr(reasonCrash)
}

func strPtr(v string) *string { return &v }

// StampClocks fills clocks that are still zero from one Redis TIME.
func StampClocks(child *ChildTrack, now uint64) {
	if child.StartedAt == 0 {
		child.StartedAt = now
	}
	if child.EndedAt != nil && *child.EndedAt == 0 {
		stamped := now
		child.EndedAt = &stamped
	}
}

// ChildRecord is the JSON stored at child:{pid}. Pid is the field suffix, not part of the JSON.
type ChildRecord struct {
	PID       uint32  `json:"-"`
	Slot      uint32  `json:"slot"`
	State     string  `json:"state"`
	Reason    *string `json:"reason,omitempty"`
	RSS       *uint64 `json:"rss,omitempty"`
	StartedAt uint64  `json:"started_at"`
	EndedAt   *uint64 `json:"ended_at,omitempty"`
	Exit      *int32  `json:"exit,omitempty"`
	TasksDone *uint64 `json:"tasks_done,omitempty"`
	MaxTasks  *uint64 `json:"max_tasks,omitempty"`
}

// JSON is the serde_json encoding of the row: struct order, no extra space.
func (c ChildRecord) JSON() (string, error) {
	raw, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

// FinishedExpired is true once now-ended_at reaches retain.
func FinishedExpired(ended *uint64, now, retain uint64) bool {
	if ended == nil || now < *ended {
		return false
	}
	return now-*ended >= retain
}

// PruneFinished drops finished rows that have been kept for retain seconds.
func PruneFinished(children []ChildRecord, now, retain uint64) []ChildRecord {
	out := children[:0]
	for _, child := range children {
		if !FinishedExpired(child.EndedAt, now, retain) {
			out = append(out, child)
		}
	}
	return out
}

// SupervisorRecord is one heartbeat body.
type SupervisorRecord struct {
	Host          string
	PID           uint32
	StartedAt     uint64
	Version       string
	Queues        []string
	Processes     uint32
	Concurrency   uint64
	MaxTasks      uint64
	ChildSoft     *uint64
	ChildHard     *uint64
	CgroupCurrent *uint64
	CgroupMax     *uint64
	Recycled      uint64
	Drains        uint64
	Kills         uint64
	Restarts      uint64
	Children      []ChildRecord
}

// Member is {host}.{pid}. The host may already contain dots.
func Member(host string, pid uint32) string {
	return fmt.Sprintf("%s.%d", host, pid)
}

// Key is the hash of one supervisor heartbeat.
func Key(member string) string {
	return "simple_q:supervisor:" + member
}

// SupervisorsKey is the sorted set of supervisor members. The score is Redis TIME.
const SupervisorsKey = "simple_q:supervisors"

const (
	childField = "child:"
	tasksField = "tasks:"
)

// Field is one hash entry.
type Field struct {
	Name  string
	Value string
}

// TTL is two heartbeat windows, and at least one second.
func TTL(heartbeat, missed uint64) uint64 {
	value := satMul(satMul(heartbeat, missed), 2)
	if value < 1 {
		return 1
	}
	return value
}

// OrphanWindow is heartbeat * missed.
func OrphanWindow(heartbeat, missed uint64) uint64 {
	return satMul(heartbeat, missed)
}

func satMul(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	if hi != 0 {
		return math.MaxUint64
	}
	return lo
}

// BuildPublish prepares the hash write. existing is the current HGETALL.
// now is the Redis TIME used for last_seen, the score, and pruning.
func BuildPublish(now uint64, heartbeat, missed uint64, record SupervisorRecord, existing map[string]string) (fields []Field, stale []string, ttl uint64, member string) {
	member = Member(record.Host, record.PID)
	ttl = TTL(heartbeat, missed)
	children := append([]ChildRecord(nil), record.Children...)
	for i := range children {
		restoreProgress(existing, &children[i], record.MaxTasks)
	}
	children = PruneFinished(children, now, ttl)
	byPID := map[uint32]ChildRecord{}
	for _, child := range children {
		byPID[child.PID] = child
	}
	fields = []Field{
		{"host", record.Host},
		{"pid", strconv.FormatUint(uint64(record.PID), 10)},
		{"started_at", strconv.FormatUint(record.StartedAt, 10)},
		{"version", record.Version},
		{"queues", strings.Join(record.Queues, ",")},
		{"processes", strconv.FormatUint(uint64(record.Processes), 10)},
		{"concurrency", strconv.FormatUint(record.Concurrency, 10)},
		{"max_tasks", strconv.FormatUint(record.MaxTasks, 10)},
		{"child_soft", optU64(record.ChildSoft)},
		{"child_hard", optU64(record.ChildHard)},
		{"last_seen", strconv.FormatUint(now, 10)},
		{"cgroup_current", optU64(record.CgroupCurrent)},
		{"cgroup_max", optU64(record.CgroupMax)},
		{"recycled", strconv.FormatUint(record.Recycled, 10)},
		{"drains", strconv.FormatUint(record.Drains, 10)},
		{"kills", strconv.FormatUint(record.Kills, 10)},
		{"restarts", strconv.FormatUint(record.Restarts, 10)},
	}
	pids := sortedPIDs(byPID)
	keep := map[string]struct{}{}
	for _, field := range fields {
		keep[field.Name] = struct{}{}
	}
	for _, pid := range pids {
		child := byPID[pid]
		encoded, err := child.JSON()
		if err != nil {
			encoded = "{}"
		}
		name := fmt.Sprintf("%s%d", childField, pid)
		fields = append(fields, Field{name, encoded})
		keep[name] = struct{}{}
	}
	names := sortedKeys(existing)
	for _, name := range names {
		if strings.HasPrefix(name, childField) {
			if _, ok := keep[name]; !ok {
				stale = append(stale, name)
			}
			continue
		}
		pidText, ok := strings.CutPrefix(name, tasksField)
		if !ok {
			continue
		}
		pid, err := strconv.ParseUint(pidText, 10, 32)
		if err != nil {
			continue
		}
		if _, ok := byPID[uint32(pid)]; !ok {
			stale = append(stale, name)
		}
	}
	return fields, stale, ttl, member
}

func restoreProgress(existing map[string]string, child *ChildRecord, supervisorMax uint64) {
	if remembered, ok := rememberedTasks(existing, child.PID); ok {
		child.TasksDone = maxU64(child.TasksDone, &remembered)
	}
	if child.MaxTasks == nil {
		var previous *uint64
		if row, ok := previousChild(existing, child.PID); ok {
			previous = row.MaxTasks
		}
		if previous != nil {
			child.MaxTasks = previous
		} else if supervisorMax > 0 {
			value := supervisorMax
			child.MaxTasks = &value
		}
	}
}

func rememberedTasks(existing map[string]string, pid uint32) (uint64, bool) {
	var side *uint64
	if text, ok := existing[fmt.Sprintf("%s%d", tasksField, pid)]; ok {
		if value, ok := parseU64Loose(text); ok {
			side = &value
		}
	}
	var prior *uint64
	if row, ok := previousChild(existing, pid); ok {
		prior = row.TasksDone
	}
	chosen := maxU64(side, prior)
	if chosen == nil {
		return 0, false
	}
	return *chosen, true
}

func previousChild(existing map[string]string, pid uint32) (ChildRecord, bool) {
	text, ok := existing[fmt.Sprintf("%s%d", childField, pid)]
	if !ok {
		return ChildRecord{}, false
	}
	var row ChildRecord
	if err := json.Unmarshal([]byte(text), &row); err != nil {
		return ChildRecord{}, false
	}
	row.PID = pid
	return row, true
}

func maxU64(left, right *uint64) *uint64 {
	switch {
	case left == nil:
		return right
	case right == nil:
		return left
	case *left >= *right:
		return left
	default:
		return right
	}
}

func optU64(value *uint64) string {
	if value == nil {
		return ""
	}
	return strconv.FormatUint(*value, 10)
}

func parseU64Loose(text string) (uint64, bool) {
	text = strings.TrimSpace(text)
	if text == "" {
		return 0, false
	}
	if value, err := strconv.ParseUint(text, 10, 64); err == nil {
		return value, true
	}
	value, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
		return 0, false
	}
	if value >= float64(math.MaxUint64) {
		return math.MaxUint64, true
	}
	return uint64(math.Round(value)), true
}

func sortedPIDs(rows map[uint32]ChildRecord) []uint32 {
	out := make([]uint32, 0, len(rows))
	for pid := range rows {
		out = append(out, pid)
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

func sortedKeys(rows map[string]string) []string {
	out := make([]string, 0, len(rows))
	for key := range rows {
		out = append(out, key)
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

// Cutoff is the exclusive score passed to ZREMRANGEBYSCORE.
func Cutoff(now, heartbeat, missed uint64) uint64 {
	window := OrphanWindow(heartbeat, missed)
	if now < window {
		return 0
	}
	return now - window
}
