//go:build linux

package e2e

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestC1HeartbeatDuringDrain(t *testing.T) {
	g := requireLive(t)
	run := g.start(nil, nil)
	run.waitReady()
	g.enqueue("hold", payload(map[string]any{"token": "c1"}))
	g.waitHashField("e2e:hold:c1", "state", "started", 20*time.Second)
	if err := run.signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	saw := false
	for time.Now().Before(deadline) && run.alive() {
		fields := run.hashNow()
		for name, value := range fields {
			if strings.HasPrefix(name, "child:") && (strings.Contains(value, `"draining"`) || strings.Contains(value, `"shutdown"`)) {
				saw = true
			}
		}
		if saw && len(fields) > 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !saw {
		t.Fatalf("hash was not draining while the child was still finishing\n%s\n%v", run.log(), run.hashNow())
	}
	_, _ = g.rdb.Set(context.Background(), "e2e:release:c1", "1", 0).Result()
	info, err := run.wait(15 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if info.Code != 0 {
		t.Fatalf("code %d\n%s", info.Code, run.log())
	}
	run.gone()
	measure(t, "C1", map[string]any{"draining_visible": true, "code": info.Code})
}

func TestC2SecondSIGTERM(t *testing.T) {
	g := requireLive(t)
	run := g.start(nil, nil)
	run.waitReady()
	_ = run.signal(syscall.SIGTERM)
	time.Sleep(30 * time.Millisecond)
	_ = run.signal(syscall.SIGTERM)
	info, err := run.wait(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if info.Code != 0 {
		t.Fatalf("second SIGTERM code %d\n%s", info.Code, run.log())
	}
	measure(t, "C2", map[string]any{"code": info.Code})
}

func TestC3SIGKILLSupervisorReapsChildViaPidfd(t *testing.T) {
	g := requireLive(t)
	run := g.start(nil, nil)
	run.waitReady()
	_, raw := run.waitChild(10 * time.Second)
	child := startedChildPID(t, run.log())
	if child == 0 {
		t.Fatalf("no child pid in log\n%s\n%s", raw, run.log())
	}
	if err := run.signalPID(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	if _, err := run.wait(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && procAlive(child) {
		time.Sleep(50 * time.Millisecond)
	}
	if procAlive(child) {
		t.Fatalf("child %d still alive after the supervisor was killed", child)
	}
	measure(t, "C3", map[string]any{"child": child, "reaped": true})
}

func TestC4TwoSupervisorsOneHost(t *testing.T) {
	g := requireLive(t)
	first := g.start(nil, nil)
	secondProm := t.TempDir()
	second := g.start(nil, map[string]string{
		"PROMETHEUS_MULTIPROC_DIR": secondProm,
		"DRAMATIQ_PROM_DB":         secondProm,
		"dramatiq_prom_port":       strconv.Itoa(freePort(t)),
	})
	first.waitReady()
	second.waitReady()
	if first.pid() == second.pid() {
		t.Fatal("pids match")
	}
	a := first.waitHash(10 * time.Second)
	b := second.waitHash(10 * time.Second)
	if a["host"] != b["host"] || a["pid"] == b["pid"] {
		t.Fatalf("host/pid %s %s / %s %s", a["host"], a["pid"], b["host"], b["pid"])
	}
	ctx := context.Background()
	if _, err := g.rdb.ZScore(ctx, "simple_q:supervisors", g.member(first.host, first.pid())).Result(); err != nil {
		t.Fatal(err)
	}
	if _, err := g.rdb.ZScore(ctx, "simple_q:supervisors", g.member(second.host, second.pid())).Result(); err != nil {
		t.Fatal(err)
	}
	measure(t, "C4", map[string]any{"pids": []int{first.pid(), second.pid()}})
	first.stop(5 * time.Second)
	second.stop(5 * time.Second)
}

func TestC5StaleChildFieldsAreRemoved(t *testing.T) {
	g := requireLive(t)
	run := g.start(nil, map[string]string{"SIMPLE_Q_HEARTBEAT_SECS": "2", "SIMPLE_Q_MISSED_HEARTBEATS": "2"})
	run.waitHash(10 * time.Second)
	key := g.supervisorKey(run.host, run.pid())
	ctx := context.Background()
	if err := g.rdb.HSet(ctx, key, "child:99999", `{"slot":9,"state":"exited"}`, "tasks:99999", "1").Err(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		fields := run.hashNow()
		if _, ok := fields["child:99999"]; !ok {
			if _, ok := fields["tasks:99999"]; !ok {
				measure(t, "C5", map[string]any{"stale_removed": true})
				run.stop(5 * time.Second)
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("stale fields remained: %v", run.hashNow())
}

func TestC6RedisDownAtStart(t *testing.T) {
	g := requireLive(t)
	run := g.start(nil, map[string]string{"REDIS_URL": "redis://127.0.0.1:1", "HOSTNAME": g.host + "-down"})
	time.Sleep(3 * time.Second)
	if !run.alive() {
		t.Fatalf("supervisor exited while redis was down\n%s", run.log())
	}
	if !strings.Contains(run.log(), "heartbeat failed") {
		t.Fatalf("no redis error in the log\n%s", run.log())
	}
	measure(t, "C6", map[string]any{"stayed_up": true})
	_ = run.signal(syscall.SIGKILL)
	_, _ = run.wait(5 * time.Second)
}

func TestC7RedisLossIsX5(t *testing.T) {
	t.Log("C7 is the same redis outage as X5. The assertions live in TestX5RedisDownAndLoss.")
}

func TestC8HeartbeatTTL(t *testing.T) {
	g := requireLive(t)
	cases := []struct {
		heartbeat string
		missed    string
		ttl       time.Duration
	}{
		{heartbeat: "15", missed: "4", ttl: 120 * time.Second},
		{heartbeat: "3", missed: "2", ttl: 12 * time.Second},
	}
	for _, item := range cases {
		run := g.start(nil, map[string]string{
			"HOSTNAME":                   g.host + "-" + item.heartbeat,
			"SIMPLE_Q_HEARTBEAT_SECS":    item.heartbeat,
			"SIMPLE_Q_MISSED_HEARTBEATS": item.missed,
		})
		run.waitHash(15 * time.Second)
		got := run.ttl()
		if got < item.ttl-2*time.Second || got > item.ttl+2*time.Second {
			t.Fatalf("heartbeat %s missed %s ttl %s want %s", item.heartbeat, item.missed, got, item.ttl)
		}
		measure(t, "C8", map[string]any{"heartbeat": item.heartbeat, "missed": item.missed, "ttl_s": got.Seconds()})
		run.stop(5 * time.Second)
	}
}

func TestC9ExitCode2BacksOff(t *testing.T) {
	g := requireLive(t)
	run := g.start(nil, map[string]string{
		"AGENT_WORKER_BIN": childScript(t),
		"E2E_CHILD_MODE":   "exit2",
	})
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) && strings.Count(run.log(), "worker process started") < 2 {
		time.Sleep(100 * time.Millisecond)
	}
	if strings.Count(run.log(), "worker process started") < 2 || strings.Contains(run.log(), "failed at startup") {
		t.Fatalf("code 2 did not back off\n%s", run.log())
	}
	measure(t, "C9", map[string]any{"starts": strings.Count(run.log(), "worker process started")})
	run.stop(5 * time.Second)
}

func TestC10ExitCode3(t *testing.T) {
	g := requireLive(t)
	run := g.start(nil, map[string]string{
		"AGENT_WORKER_BIN": childScript(t),
		"E2E_CHILD_MODE":   "exit3",
	})
	info, err := run.wait(10 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if info.Code != 1 || !strings.Contains(run.log(), "tracing configuration is invalid") {
		t.Fatalf("code %d\n%s", info.Code, run.log())
	}
	measure(t, "C10", map[string]any{"code": info.Code})
}

func TestC11Exit127FirstGeneration(t *testing.T) {
	g := requireLive(t)
	run := g.start(nil, map[string]string{
		"AGENT_WORKER_BIN": childScript(t),
		"E2E_CHILD_MODE":   "exit127",
	})
	info, err := run.wait(10 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if info.Code == 0 || strings.Count(run.log(), "worker process started") != 1 || !strings.Contains(run.log(), "failed at startup") {
		t.Fatalf("code %d\n%s", info.Code, run.log())
	}
	measure(t, "C11", map[string]any{"code": info.Code, "starts": 1})
}

// TestC12StartupSIGKILLDecisionPending records the current Go behavior.
// A signal during the first 5s stops the supervisor. Rust restarts that child.
// The behavior is not changed in this branch.
func TestC12StartupSIGKILLDecisionPending(t *testing.T) {
	g := requireLive(t)
	run := g.start(nil, nil)
	deadline := time.Now().Add(5 * time.Second)
	var child int
	for time.Now().Before(deadline) && child == 0 {
		child = startedChildPID(t, run.log())
		time.Sleep(20 * time.Millisecond)
	}
	if child == 0 {
		t.Fatalf("child did not start\n%s", run.log())
	}
	if err := syscall.Kill(child, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	info, err := run.wait(10 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if info.Code == 0 || !strings.Contains(run.log(), "failed at startup") {
		t.Fatalf("decision-pending: expected the supervisor to stop, code %d\n%s", info.Code, run.log())
	}
	measure(t, "C12", map[string]any{
		"decision": "pending",
		"go":       "stops the supervisor when the first child is signaled inside 5s",
		"rust":     "restarts",
		"code":     info.Code,
		"file":     "internal/supervisor/run.go",
	})
}

func TestC13BackoffDoesNotReset(t *testing.T) {
	g := requireLive(t)
	count := filepath.Join(t.TempDir(), "count")
	run := g.start(nil, map[string]string{
		"AGENT_WORKER_BIN": childScript(t),
		"E2E_CHILD_MODE":   "backoff",
		"E2E_COUNT_FILE":   count,
	})
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) && strings.Count(run.log(), "worker process started") < 3 {
		time.Sleep(100 * time.Millisecond)
	}
	times := startTimes(run.log())
	if len(times) < 3 {
		t.Fatalf("starts %v\n%s", times, run.log())
	}
	// The first child lives ~6s, the later ones ~0.2s. The pause after each
	// exit is what doubles. A reset would make the second pause ~1s again.
	pause1 := times[1].Sub(times[0]) - 6*time.Second
	pause2 := times[2].Sub(times[1]) - 200*time.Millisecond
	if pause2 < pause1+500*time.Millisecond {
		t.Fatalf("backoff reset: pause1 %s pause2 %s starts %v", pause1, pause2, times)
	}
	measure(t, "C13", map[string]any{"pause1_s": pause1.Seconds(), "pause2_s": pause2.Seconds()})
	run.stop(5 * time.Second)
}

func TestC14ForkFailure(t *testing.T) {
	t.Skip("a single-slot spawn error needs a pids cgroup. RLIMIT_NPROC would also cap the test process. The same path is covered by internal/supervisor/run_test.go TestSpawnErrorStopsOtherSlots")
}

func TestC15GaugeResetError(t *testing.T) {
	g := requireLive(t)
	file := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	run := g.start(nil, map[string]string{
		"PROMETHEUS_MULTIPROC_DIR": file,
		"DRAMATIQ_PROM_DB":         file,
	})
	info, err := run.wait(10 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if info.Code == 0 || !strings.Contains(run.log(), "metrics directory") {
		t.Fatalf("code %d\n%s", info.Code, run.log())
	}
	measure(t, "C15", map[string]any{"code": info.Code})
}

func TestC16SoftLimitDrains(t *testing.T) {
	g := requireLive(t)
	run := g.start([]string{
		"worker", "--app", "e2eapp:create", "--factory", "--queues", "e2e",
		"--processes", "1", "--concurrency", "1", "--max-tasks-per-process", "500",
		"--child-memory-soft", "1K",
	}, nil)
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) && !strings.Contains(run.log(), "memory soft") {
		time.Sleep(100 * time.Millisecond)
	}
	if !strings.Contains(run.log(), "memory soft") {
		t.Fatalf("no soft drain\n%s", run.log())
	}
	if !strings.Contains(promText(run.prom), "simple_q_child_memory_drains_total") {
		t.Fatalf("prom file missing\n%s", promText(run.prom))
	}
	measure(t, "C16", map[string]any{"soft": true})
	run.stop(5 * time.Second)
}

func TestC17HardLimitKillsDuringStartupWindow(t *testing.T) {
	g := requireLive(t)
	run := g.start([]string{
		"worker", "--app", "e2eapp:create", "--factory", "--queues", "e2e",
		"--processes", "1", "--concurrency", "1", "--max-tasks-per-process", "500",
		"--child-memory-hard", "1K",
	}, nil)
	info, err := run.wait(15 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	text := run.log()
	if !strings.Contains(text, "memory hard") || !strings.Contains(text, "failed at startup") || info.Code == 0 {
		t.Fatalf("code %d\n%s", info.Code, text)
	}
	measure(t, "C17", map[string]any{
		"code": info.Code,
		"note": "hard SIGKILL of the first child is inside the 5s window, so the supervisor stops. See C12.",
		"file": "internal/supervisor/run.go",
	})
}

func TestC18CgroupRatio(t *testing.T) {
	g := requireLive(t)
	if _, ok := cgroupLimit(); !ok {
		t.Skip("memory.max is not a finite cgroup limit, so the ratio has nothing to cross")
	}
	run := g.start(nil, map[string]string{
		"SIMPLE_Q_MEMORY_SOFT_RATIO": "0.01",
		"SIMPLE_Q_MEMORY_HARD_RATIO": "0.02",
	})
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) && !strings.Contains(run.log(), "container memory") {
		if run.cmd.ProcessState != nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !strings.Contains(run.log(), "container memory") {
		t.Fatalf("ratio did not fire\n%s", run.log())
	}
	measure(t, "C18", map[string]any{"saw": true})
	if run.alive() {
		run.stop(5 * time.Second)
	} else if run.cmd.ProcessState == nil {
		_, _ = run.wait(5 * time.Second)
	}
}

func TestC19BusySlotSkipsSoftDrain(t *testing.T) {
	g := requireLive(t)
	run := g.start([]string{
		"worker", "--app", "e2eapp:create", "--factory", "--queues", "e2e",
		"--processes", "1", "--concurrency", "1", "--max-tasks-per-process", "500",
		"--child-memory-soft", "1K",
	}, nil)
	run.waitReady()
	g.enqueue("hold", payload(map[string]any{"token": "c19"}))
	g.waitHashField("e2e:hold:c19", "state", "started", 20*time.Second)
	time.Sleep(3 * time.Second)
	if strings.Contains(run.log(), "memory soft") {
		t.Fatalf("soft drain fired while the slot was in a task\n%s", run.log())
	}
	_, _ = g.rdb.Set(context.Background(), "e2e:release:c19", "1", 0).Result()
	g.waitHashField("e2e:hold:c19", "state", "finished", 15*time.Second)
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) && !strings.Contains(run.log(), "memory soft") {
		time.Sleep(100 * time.Millisecond)
	}
	if !strings.Contains(run.log(), "memory soft") {
		t.Fatalf("idle slot was not drained after the task\n%s", run.log())
	}
	measure(t, "C19", map[string]any{"busy_skipped": true, "idle_drained": true})
	run.stop(5 * time.Second)
}

func TestC20OutsideCgroup(t *testing.T) {
	if _, ok := cgroupLimit(); ok {
		t.Skip("this process is inside a cgroup with a finite memory.max. A supervisor outside any cgroup is not available here. The ratio path is TestC18CgroupRatio")
	}
	g := requireLive(t)
	run := g.start(nil, map[string]string{
		"SIMPLE_Q_MEMORY_SOFT_RATIO": "0.01",
		"SIMPLE_Q_MEMORY_HARD_RATIO": "0.02",
	})
	time.Sleep(3 * time.Second)
	if strings.Contains(run.log(), "container memory") {
		t.Fatalf("ratio fired without a cgroup limit\n%s", run.log())
	}
	run.stop(5 * time.Second)
}

func TestC21VenvPyvenvCfg(t *testing.T) {
	g := requireLive(t)
	elf := filepath.Join(filepath.Dir(g.worker), "agent-worker.bin")
	if _, err := os.Stat(elf); err != nil {
		t.Fatalf("agent-worker.bin next to the launcher: %v", err)
	}
	libpython := findLibpython("3.12")
	if libpython == "" {
		t.Skip("libpython3.12.so.1.0 is not in a known directory, so the fixture cannot point pyvenv.cfg at it")
	}
	root := t.TempDir()
	base := filepath.Join(root, "base")
	libDir := filepath.Join(base, "lib")
	binDir := filepath.Join(root, "venv", "bin")
	if err := os.MkdirAll(filepath.Join(base, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(libDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(libpython, filepath.Join(libDir, filepath.Base(libpython))); err != nil {
		t.Fatal(err)
	}
	// The ELF finds simple_q from the venv next to itself. The copied binary
	// needs that tree, while pyvenv.cfg home points at the libpython fixture.
	site := filepath.Join(filepath.Dir(g.worker), "..", "lib", "python3.12")
	if err := os.MkdirAll(filepath.Join(root, "venv", "lib"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(site, filepath.Join(root, "venv", "lib", "python3.12")); err != nil {
		t.Fatal(err)
	}
	cfg := "home = " + filepath.Join(base, "bin") + "\nversion = 3.12.3\n"
	if err := os.WriteFile(filepath.Join(root, "venv", "pyvenv.cfg"), []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	copyPath := filepath.Join(binDir, "agent-worker.bin")
	if err := copyFile(elf, copyPath); err != nil {
		t.Fatal(err)
	}
	run := g.start(nil, map[string]string{"AGENT_WORKER_BIN": copyPath, "HOSTNAME": g.host + "-venv"})
	run.waitReady()
	child := startedChildPID(t, run.log())
	env := procEnviron(child)
	if !strings.Contains(env, "LD_LIBRARY_PATH="+libDir) {
		t.Fatalf("child %d LD_LIBRARY_PATH does not start with %s\n%s", child, libDir, env)
	}
	measure(t, "C21", map[string]any{"child": child, "lib": libDir})
	run.stop(5 * time.Second)
}

func findLibpython(minor string) string {
	name := "libpython" + minor + ".so.1.0"
	candidates := []string{
		filepath.Join("/usr/lib", name),
		filepath.Join("/usr/lib64", name),
		filepath.Join("/usr/lib/x86_64-linux-gnu", name),
		filepath.Join("/usr/lib/aarch64-linux-gnu", name),
	}
	for _, candidate := range candidates {
		info, err := os.Stat(candidate)
		if err == nil && info.Mode().IsRegular() {
			return candidate
		}
	}
	return ""
}

func TestC22NoPyvenvCfg(t *testing.T) {
	g := requireLive(t)
	dir := t.TempDir()
	binDir := filepath.Join(dir, "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// A script at this path has no pyvenv.cfg above it. The real ELF exits
	// before /proc can be read, so the script records the environment the
	// supervisor actually passed in.
	copyPath := filepath.Join(binDir, "agent-worker.bin")
	if err := copyFile(filepath.Join(appDir(), "exit_child.sh"), copyPath); err != nil {
		t.Fatal(err)
	}
	envFile := filepath.Join(dir, "child.env")
	run := g.start(nil, map[string]string{
		"AGENT_WORKER_BIN": copyPath,
		"HOSTNAME":         g.host + "-novenv",
		"E2E_CHILD_MODE":   "env",
		"E2E_ENV_FILE":     envFile,
	})
	deadline := time.Now().Add(8 * time.Second)
	var env string
	for time.Now().Before(deadline) {
		body, err := os.ReadFile(envFile)
		if err == nil && len(strings.TrimSpace(string(body))) > 0 {
			env = string(body)
			break
		}
		if !run.alive() && run.cmd.ProcessState == nil {
			_, _ = run.wait(time.Second)
		}
		if run.cmd.ProcessState != nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if strings.TrimSpace(env) == "" {
		t.Fatalf("child environment was not captured\n%s", run.log())
	}
	venvLib := venvLibDir(filepath.Dir(g.worker))
	if venvLib != "" && strings.Contains(env, venvLib) {
		t.Fatalf("LD_LIBRARY_PATH includes %s without pyvenv.cfg\n%s", venvLib, env)
	}
	if strings.Contains(env, "LD_LIBRARY_PATH=") {
		t.Fatalf("LD_LIBRARY_PATH was set without pyvenv.cfg\n%s", env)
	}
	measure(t, "C22", map[string]any{"captured": true, "venv_lib_absent": true, "ld_library_path": false})
	if run.alive() {
		run.stop(5 * time.Second)
	} else if run.cmd.ProcessState == nil {
		_, _ = run.wait(5 * time.Second)
	}
}

func TestC23WorkerBinPointsAtSupervisor(t *testing.T) {
	g := requireLive(t)
	run := g.start(nil, map[string]string{"AGENT_WORKER_BIN": g.sup})
	info, err := run.wait(10 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if info.Code == 0 || !strings.Contains(run.log(), "points at this supervisor") {
		t.Fatalf("code %d\n%s", info.Code, run.log())
	}
	if strings.Contains(run.log(), "worker process started") {
		t.Fatalf("supervisor forked itself\n%s", run.log())
	}
	measure(t, "C23", map[string]any{"code": info.Code})
}

func TestC24Hostname(t *testing.T) {
	g := requireLive(t)
	run := g.start(nil, map[string]string{"HOSTNAME": "e2e-custom-host"})
	run.waitReady()
	fields := run.waitHash(10 * time.Second)
	if fields["host"] != "e2e-custom-host" {
		t.Fatalf("host %s", fields["host"])
	}
	snap := findSupervisor(g.info(), "e2e-custom-host")
	if snap == nil || snap["host"] != "e2e-custom-host" {
		t.Fatalf("info host %v", snap)
	}
	measure(t, "C24", map[string]any{"host": fields["host"]})
	run.stop(5 * time.Second)
}

func TestC25MaxTasksZero(t *testing.T) {
	g := requireLive(t)
	run := g.start([]string{
		"worker", "--app", "e2eapp:create", "--factory", "--queues", "e2e",
		"--processes", "1", "--concurrency", "1", "--max-tasks-per-process", "0",
	}, nil)
	info, err := run.wait(10 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if info.Code == 0 || !strings.Contains(run.log(), "max-tasks-per-process must be greater than zero") {
		t.Fatalf("code %d\n%s", info.Code, run.log())
	}
	measure(t, "C25", map[string]any{"code": info.Code})
}

// TestC26PlusHeartbeatDecisionPending records that Go accepts a leading '+',
// the same spelling Rust's integer parser accepts. Whether that spelling stays
// in the contract is still open.
func TestC26PlusHeartbeatDecisionPending(t *testing.T) {
	g := requireLive(t)
	run := g.start(nil, map[string]string{
		"SIMPLE_Q_HEARTBEAT_SECS":    "+15",
		"SIMPLE_Q_MISSED_HEARTBEATS": "4",
	})
	run.waitHash(20 * time.Second)
	got := run.ttl()
	if got < 118*time.Second || got > 122*time.Second {
		t.Fatalf("decision-pending: +15 ttl %s", got)
	}
	measure(t, "C26", map[string]any{"decision": "pending", "accepted": true, "ttl_s": got.Seconds()})
	run.stop(5 * time.Second)
}

func TestC27LoudStdout(t *testing.T) {
	g := requireLive(t)
	run := g.start(nil, nil)
	run.waitReady()
	g.enqueue("noise", payload(map[string]any{"token": "c27"}))
	g.waitValue("e2e:noise:c27", "done", 20*time.Second)
	if !run.alive() {
		t.Fatalf("supervisor exited\n%s", tail(run.log(), 2000))
	}
	measure(t, "C27", map[string]any{"done": true})
	run.stop(5 * time.Second)
}

func childScript(t *testing.T) string {
	t.Helper()
	src := filepath.Join(appDir(), "exit_child.sh")
	dst := filepath.Join(t.TempDir(), "exit_child.sh")
	if err := copyFile(src, dst); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dst, 0o755); err != nil {
		t.Fatal(err)
	}
	return dst
}

func copyFile(src, dst string) error {
	in, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	return os.WriteFile(dst, in, 0o755)
}

var startedPIDPattern = regexp.MustCompile(`worker process started.*pid=(\d+)`)

func startedChildPID(t *testing.T, text string) int {
	t.Helper()
	match := startedPIDPattern.FindStringSubmatch(text)
	if match == nil {
		return 0
	}
	pid, err := strconv.Atoi(match[1])
	if err != nil {
		t.Fatal(err)
	}
	return pid
}

var startStamp = regexp.MustCompile(`time=([0-9T:.\-+Z]+).*worker process started`)

func startTimes(text string) []time.Time {
	var out []time.Time
	for _, line := range strings.Split(text, "\n") {
		if !strings.Contains(line, "worker process started") {
			continue
		}
		match := startStamp.FindStringSubmatch(line)
		if match == nil {
			continue
		}
		parsed, err := time.Parse(time.RFC3339Nano, match[1])
		if err != nil {
			continue
		}
		out = append(out, parsed)
	}
	return out
}

func procEnviron(pid int) string {
	body, err := os.ReadFile(fmt.Sprintf("/proc/%d/environ", pid))
	if err != nil {
		return ""
	}
	return strings.ReplaceAll(string(body), "\x00", "\n")
}

func venvLibDir(binDir string) string {
	raw, err := os.ReadFile(filepath.Join(binDir, "..", "pyvenv.cfg"))
	if err != nil {
		return ""
	}
	home, version := "", ""
	for _, line := range strings.Split(string(raw), "\n") {
		key, value, ok := strings.Cut(strings.TrimSpace(line), "=")
		if !ok {
			continue
		}
		switch strings.TrimSpace(key) {
		case "home":
			home = strings.TrimSpace(value)
		case "version":
			version = strings.TrimSpace(value)
		}
	}
	parts := strings.Split(version, ".")
	if home == "" || len(parts) < 2 {
		return ""
	}
	base := filepath.Clean(filepath.Join(home, ".."))
	needle := "libpython" + parts[0] + "." + parts[1] + ".so.1.0"
	for _, dir := range []string{filepath.Join(base, "lib"), filepath.Join(base, "lib64")} {
		if _, err := os.Stat(filepath.Join(dir, needle)); err == nil {
			return dir
		}
	}
	return ""
}

func cgroupLimit() (uint64, bool) {
	raw, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return 0, false
	}
	var rel string
	for _, line := range strings.Split(string(raw), "\n") {
		parts := strings.SplitN(line, ":", 3)
		if len(parts) == 3 && parts[0] == "0" {
			rel = parts[2]
		}
	}
	if rel == "" {
		return 0, false
	}
	body, err := os.ReadFile("/sys/fs/cgroup" + rel + "/memory.max")
	if err != nil {
		return 0, false
	}
	text := strings.TrimSpace(string(body))
	if text == "" || text == "max" {
		return 0, false
	}
	value, err := strconv.ParseUint(text, 10, 64)
	if err != nil || value == 0 {
		return 0, false
	}
	return value, true
}

func tail(text string, n int) string {
	if len(text) <= n {
		return text
	}
	return text[len(text)-n:]
}
