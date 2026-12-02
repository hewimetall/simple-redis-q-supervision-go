package policy

import (
	"math"
	"testing"
)

func u(v uint64) *uint64 { return &v }

func i32(v int32) *int32 { return &v }

func TestClassifyChildExit(t *testing.T) {
	if ClassifyChildExit(true, i32(0)) != Recycle {
		t.Fatal("exit 0")
	}
	if ClassifyChildExit(false, i32(3)) != Fatal {
		t.Fatal("exit 3")
	}
	if ClassifyChildExit(false, i32(1)) != Restart || ClassifyChildExit(false, i32(2)) != Restart {
		t.Fatal("restart")
	}
	if ClassifyChildExit(false, nil) != Restart {
		t.Fatal("signal")
	}
}

func TestBackoffCapsAtThirty(t *testing.T) {
	got := 1
	want := []int{1, 2, 4, 8, 16, 30, 30}
	var seq []int
	for range want {
		seq = append(seq, got)
		got = NextBackoff(got)
	}
	for i, v := range want {
		if seq[i] != v {
			t.Fatalf("backoff: got %v", seq)
		}
	}
}

func TestByteSizes(t *testing.T) {
	cases := []struct {
		raw  string
		want uint64
	}{
		{"1G", 1024 * 1024 * 1024},
		{"1500M", 1500 * 1024 * 1024},
		{"512K", 512 * 1024},
		{"4096", 4096},
		{"2kb", 2048},
	}
	for _, tc := range cases {
		got, err := ParseByteSize(tc.raw)
		if err != nil || got != tc.want {
			t.Fatalf("%s: got %d %v", tc.raw, got, err)
		}
	}
	for _, raw := range []string{"0", "0M", "abc", "1.5G", "1.5"} {
		_, err := ParseByteSize(raw)
		if err == nil {
			t.Fatalf("%s parsed", raw)
		}
	}
	zero, _ := ParseByteSize("0")
	_ = zero
	if msg := mustErr(ParseByteSize("0")); !hasText(msg, "greater than zero") {
		t.Fatal(msg)
	}
	if msg := mustErr(ParseByteSize("abc")); !hasText(msg, "invalid") {
		t.Fatal(msg)
	}
	if msg := mustErr(ParseByteSize("1.5G")); !hasText(msg, "invalid") {
		t.Fatal(msg)
	}
	if _, err := LoadLimits(nil, nil, str("1G"), str("1G")); err == nil {
		t.Fatal("equal limits")
	}
	if _, err := LoadLimits(nil, nil, str("2G"), str("1G")); err == nil {
		t.Fatal("soft above hard")
	}
	if msg := mustErr(LoadLimits(nil, nil, str("2G"), str("1G"))); !hasText(msg, "not below") {
		t.Fatal(msg)
	}
	limits, err := LoadLimits(nil, nil, str("1G"), str("1500M"))
	if err != nil || *limits.Soft >= *limits.Hard {
		t.Fatal(err, limits)
	}
	softOnly, err := LoadLimits(nil, nil, str("512K"), nil)
	if err != nil || *softOnly.Soft != 512*1024 || softOnly.Hard != nil {
		t.Fatal(softOnly, err)
	}
	hardOnly, err := LoadLimits(nil, nil, nil, str("1G"))
	if err != nil || hardOnly.Soft != nil || *hardOnly.Hard != 1024*1024*1024 {
		t.Fatal(hardOnly, err)
	}
	none, err := LoadLimits(nil, nil, nil, nil)
	if err != nil || none.Soft != nil || none.Hard != nil {
		t.Fatal(none, err)
	}
	flag, err := LoadLimits(u(1), u(2), str("512K"), str("1G"))
	if err != nil || *flag.Soft != 512*1024 || *flag.Hard != 1024*1024*1024 {
		t.Fatal(flag, err)
	}
	configured, err := LoadLimits(u(512*1024), u(1024*1024*1024), nil, nil)
	if err != nil || *configured.Soft != 512*1024 || *configured.Hard != 1024*1024*1024 {
		t.Fatal(configured, err)
	}
	if _, err := LoadLimits(u(2000), u(1000), nil, nil); err == nil {
		t.Fatal("configured order")
	}
}

func TestByteAction(t *testing.T) {
	if ByteActionOf(8000, u(1500), u(8000)) != ByteKill {
		t.Fatal("kill")
	}
	if ByteActionOf(1500, u(1500), u(8000)) != ByteDrain {
		t.Fatal("drain")
	}
	if ByteActionOf(1499, u(1500), u(8000)) != ByteNone {
		t.Fatal("none")
	}
	if ByteActionOf(9000, nil, nil) != ByteNone {
		t.Fatal("unset")
	}
	if ByteActionOf(9000, u(1000), nil) != ByteDrain {
		t.Fatal("soft only")
	}
	if ByteActionOf(9000, nil, u(8000)) != ByteKill {
		t.Fatal("hard only")
	}
}

func TestMemoryThresholds(t *testing.T) {
	if MemoryActionOf(70, 100, 0.80, 0.95) != MemoryNone {
		t.Fatal("below")
	}
	if MemoryActionOf(80, 100, 0.80, 0.95) != MemoryDrain {
		t.Fatal("soft")
	}
	if MemoryActionOf(95, 100, 0.80, 0.95) != MemoryKill {
		t.Fatal("hard")
	}
	if MemoryActionOf(90, 100, 0.99, 0.90) != MemoryKill {
		t.Fatal("pulled soft still kills at hard")
	}
	if MemoryActionOf(70, 100, 0.99, 0.90) != MemoryNone {
		t.Fatal("pulled soft is 0.72")
	}
	if MemoryActionOf(10, 0, 0.80, 0.95) != MemoryNone {
		t.Fatal("unlimited")
	}
	if MemoryActionOf(10, 100, 0, 0.95) != MemoryNone {
		t.Fatal("zero soft")
	}
	if _, ok := ParseMemoryMax("max"); ok {
		t.Fatal("max")
	}
	if _, ok := ParseMemoryMax("  "); ok {
		t.Fatal("blank")
	}
	got, ok := ParseMemoryMax("1073741824")
	if !ok || got != 1073741824 {
		t.Fatal(got, ok)
	}
	dir, ok := CgroupMemoryDir("0::/kubepods/pod\n")
	if !ok || dir != "/sys/fs/cgroup/kubepods/pod" {
		t.Fatal(dir, ok)
	}
	if _, ok := CgroupMemoryDir("1:name=systemd:/\n"); ok {
		t.Fatal("v1")
	}
}

func TestLargestChild(t *testing.T) {
	children := []ChildRSS{{4, 10}, {9, 80}}
	pid, ok := LargestChildToKill(children, 100)
	if !ok || pid != 9 {
		t.Fatal(pid, ok)
	}
	if _, ok := LargestChildToKill([]ChildRSS{{4, 10}}, 100); ok {
		t.Fatal("small")
	}
	if _, ok := LargestChildToKill(nil, 100); ok {
		t.Fatal("empty")
	}
	pid, ok = LargestChildToKill([]ChildRSS{{1, 50}, {2, 50}}, 100)
	if !ok || pid != 2 {
		t.Fatalf("tie keeps the last child, got %d %v", pid, ok)
	}
}

func TestPlanWhenNoSlotIsBusy(t *testing.T) {
	children := []ChildRSS{{11, 100}, {22, 2000}, {33, 9000}}
	soft, hard := 0.80, 0.95
	over := PlanMemorySignals(children, u(1500), u(8000), nil, nil, soft, hard, nil, nil)
	assertPlan(t, over, []Planned{
		DrainSignal(22, DrainMemorySoft),
		KillSignal(33, KillMemoryHard),
	})
	first := PlanMemorySignals(children, nil, nil, u(80), u(100), soft, hard, nil, nil)
	assertPlan(t, first, []Planned{DrainSignal(33, DrainMemoryRatio)})
	second := PlanMemorySignals(children, nil, nil, u(80), u(100), soft, hard, []uint32{33}, nil)
	assertPlan(t, second, []Planned{DrainSignal(22, DrainMemoryRatio)})
	third := PlanMemorySignals(children, nil, nil, u(80), u(100), soft, hard, []uint32{33, 22}, nil)
	assertPlan(t, third, []Planned{DrainSignal(11, DrainMemoryRatio)})
	if len(PlanMemorySignals(children, nil, nil, u(80), u(100), soft, hard, []uint32{33, 22, 11}, nil)) != 0 {
		t.Fatal("everyone already drained")
	}
	owned := PlanMemorySignals([]ChildRSS{{4, 10}, {9, 80}}, nil, nil, u(100), u(100), soft, hard, nil, nil)
	assertPlan(t, owned, []Planned{KillSignal(9, KillMemoryRatio)})
	shared := PlanMemorySignals([]ChildRSS{{4, 10}, {9, 40}}, nil, nil, u(100), u(100), soft, hard, nil, nil)
	assertPlan(t, shared, []Planned{DrainSignal(9, DrainMemoryRatio)})
	if len(PlanMemorySignals([]ChildRSS{{4, 10}}, nil, nil, u(100), u(100), soft, hard, []uint32{4}, nil)) != 0 {
		t.Fatal("only child already drained")
	}
	both := []ChildRSS{{1, 60}, {2, 55}}
	assertPlan(t, PlanMemorySignals(both, nil, nil, u(100), u(100), soft, hard, nil, nil), []Planned{
		KillSignal(1, KillMemoryRatio),
	})
	assertPlan(t, PlanMemorySignals([]ChildRSS{{1, 80}, {2, 60}}, nil, u(70), u(100), u(100), soft, hard, nil, nil), []Planned{
		KillSignal(1, KillMemoryHard),
	})
	alreadySoft := PlanMemorySignals(children, u(1500), nil, u(80), u(100), soft, hard, nil, nil)
	assertPlan(t, alreadySoft, []Planned{
		DrainSignal(22, DrainMemorySoft),
		DrainSignal(33, DrainMemorySoft),
	})
}

func TestSoftSignalsSkipABusyChild(t *testing.T) {
	children := []ChildRSS{{11, 100}, {22, 2000}, {33, 9000}}
	soft, hard := 0.80, 0.95
	assertPlan(t, PlanMemorySignals(children, nil, nil, u(80), u(100), soft, hard, nil, []uint32{33}), []Planned{
		DrainSignal(22, DrainMemoryRatio),
	})
	assertPlan(t, PlanMemorySignals(children, nil, nil, u(80), u(100), soft, hard, nil, []uint32{33, 22}), []Planned{
		DrainSignal(11, DrainMemoryRatio),
	})
	if len(PlanMemorySignals(children, nil, nil, u(80), u(100), soft, hard, nil, []uint32{33, 22, 11})) != 0 {
		t.Fatal("all busy")
	}
	assertPlan(t, PlanMemorySignals(children, u(1500), nil, nil, nil, soft, hard, nil, []uint32{33}), []Planned{
		DrainSignal(22, DrainMemorySoft),
	})
	assertPlan(t, PlanMemorySignals(children, u(1500), nil, u(80), u(100), soft, hard, nil, []uint32{33}), []Planned{
		DrainSignal(22, DrainMemorySoft),
	})
	assertPlan(t, PlanMemorySignals(children, u(1500), nil, u(80), u(100), soft, hard, nil, []uint32{33, 22}), []Planned{
		DrainSignal(11, DrainMemoryRatio),
	})
	assertPlan(t, PlanMemorySignals(children, u(1500), u(8000), nil, nil, soft, hard, nil, []uint32{33}), []Planned{
		DrainSignal(22, DrainMemorySoft),
		KillSignal(33, KillMemoryHard),
	})
	assertPlan(t, PlanMemorySignals([]ChildRSS{{9, 80}}, nil, nil, u(100), u(100), soft, hard, nil, []uint32{9}), []Planned{
		KillSignal(9, KillMemoryRatio),
	})
	assertPlan(t, PlanMemorySignals([]ChildRSS{{9, 80}, {4, 30}}, nil, nil, u(100), u(100), soft, hard, nil, []uint32{9}), []Planned{
		KillSignal(9, KillMemoryRatio),
	})
	assertPlan(t, PlanMemorySignals([]ChildRSS{{9, 40}, {4, 30}}, nil, nil, u(100), u(100), soft, hard, nil, []uint32{9}), []Planned{
		DrainSignal(4, DrainMemoryRatio),
	})
}

func TestWorkingSet(t *testing.T) {
	stat := "anon 90\ninactive_file 20\nfile 40\n"
	inactive, ok := InactiveFileBytes(stat)
	if !ok || inactive != 20 {
		t.Fatal(inactive, ok)
	}
	if _, ok := InactiveFileBytes("anon 90\n"); ok {
		t.Fatal("missing inactive_file")
	}
	if WorkingSet(100, 20, true) != 80 || WorkingSet(100, 0, false) != 100 || WorkingSet(10, 40, true) != 0 {
		t.Fatal("working set")
	}
	usage := WorkingSet(100, inactive, true)
	if MemoryActionOf(usage, 100, 0.80, 0.95) != MemoryDrain {
		t.Fatal("usage after subtraction drains")
	}
	if MemoryActionOf(100, 100, 0.80, 0.95) != MemoryKill {
		t.Fatal("raw current kills")
	}
}

func TestHardBudget(t *testing.T) {
	if !HardBudgetExceeds(2, 100, 150) {
		t.Fatal("exceeds")
	}
	if HardBudgetExceeds(2, 100, 200) {
		t.Fatal("equal is not greater")
	}
	if !HardBudgetExceeds(2, 100, 199) {
		t.Fatal("199")
	}
	if HardBudgetExceeds(2, math.MaxUint64, math.MaxUint64) {
		t.Fatal("saturated product is not greater than max")
	}
}

func TestPromText(t *testing.T) {
	text := ChildMemoryProm(3, 1)
	if !hasText(text, "simple_q_child_memory_drains_total 3\n") || !hasText(text, "simple_q_child_memory_kills_total 1\n") {
		t.Fatal(text)
	}
}

func TestQueueName(t *testing.T) {
	if err := QueueName("default"); err != nil {
		t.Fatal(err)
	}
	if err := QueueName("Default"); err == nil {
		t.Fatal("uppercase")
	}
	if err := QueueName(""); err == nil {
		t.Fatal("empty")
	}
}

func assertPlan(t *testing.T, got, want []Planned) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("plan %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("plan[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func str(v string) *string { return &v }

func mustErr(v interface{}, err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func hasText(s, part string) bool {
	return len(s) >= len(part) && (s == part || len(part) == 0 || indexOf(s, part) >= 0)
}

func indexOf(s, part string) int {
	for i := 0; i+len(part) <= len(s); i++ {
		if s[i:i+len(part)] == part {
			return i
		}
	}
	return -1
}
