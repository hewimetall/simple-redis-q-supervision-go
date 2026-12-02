//go:build linux

package supervisor

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/hewimetall/simple-redis-q-supervision-go/internal/policy"
	"github.com/hewimetall/simple-redis-q-supervision-go/internal/record"
)

const workerScript = `#!/bin/sh
mode=${MODE:-}
out=${OUT:-}
if [ "$1" = "metrics" ]; then
  exec sleep 30
fi
if [ "$mode" = "drain" ]; then
  trap 'printf "drained\n" >> "$out"; exit 0' USR1
fi
if [ "$mode" = "hold" ]; then
  trap 'printf "drained\n" >> "$out"; i=0; while [ "$i" -lt 40 ]; do sleep 0.1; i=$((i + 1)); done; exit 0' USR1
fi
{
  printf 'argv:%s\n' "$*"
  printf 'slot:%s\n' "${SIMPLE_Q_SLOT-}"
  printf 'slotfd:%s\n' "${SIMPLE_Q_SLOT_FD-}"
  printf 'pidfd:%s\n' "${SIMPLE_Q_PARENT_PIDFD-}"
  printf 'child:%s\n' "${AGENT_WORKER_CHILD-}"
  if [ -n "${SIMPLE_Q_SLOT_FD-}" ]; then
    printf 'slotlink:%s\n' "$(readlink "/proc/self/fd/${SIMPLE_Q_SLOT_FD}")"
  fi
  if [ -n "${SIMPLE_Q_PARENT_PIDFD-}" ]; then
    printf 'pidlink:%s\n' "$(readlink "/proc/self/fd/${SIMPLE_Q_PARENT_PIDFD}")"
  fi
} >> "$out"
case "$mode" in
fatal)
  sleep 0.2
  exit 3
  ;;
slowfatal)
  sleep 1.5
  exit 3
  ;;
recycle)
  n=0
  if [ -f "$out.count" ]; then
    n=$(cat "$out.count")
  fi
  n=$((n + 1))
  printf '%s\n' "$n" > "$out.count"
  if [ "$n" -ge 3 ]; then
    exit 3
  fi
  exit 0
  ;;
backoff)
  n=0
  if [ -f "$out.count" ]; then
    n=$(cat "$out.count")
  fi
  n=$((n + 1))
  printf '%s\n' "$n" > "$out.count"
  if [ "$n" -ge 2 ]; then
    exit 3
  fi
  sleep 0.4
  exit 1
  ;;
fastfail)
  exit 1
  ;;
hold)
  i=0
  while [ "$i" -lt 300 ]; do
    sleep 0.1
    i=$((i + 1))
  done
  exit 0
  ;;
drain)
  # dash runs a trap after the current external sleep, so the waits stay short.
  i=0
  while [ "$i" -lt 300 ]; do
    sleep 0.1
    i=$((i + 1))
  done
  exit 0
  ;;
esac
exit 1
`

func prepare(t *testing.T, mode string) (Options, string, string) {
	t.Helper()
	mini := miniredis.RunT(t)
	prom := t.TempDir()
	out := filepath.Join(t.TempDir(), "child.out")
	t.Setenv("REDIS_URL", "redis://"+mini.Addr())
	t.Setenv("DRAMATIQ_PROM_DB", prom)
	t.Setenv("HOSTNAME", "testhost")
	t.Setenv("OUT", out)
	t.Setenv("MODE", mode)
	bin := filepath.Join(t.TempDir(), "worker.sh")
	if err := os.WriteFile(bin, []byte(workerScript), 0o755); err != nil {
		t.Fatal(err)
	}
	opts := Options{
		App:         "demo:create",
		Factory:     true,
		Queues:      []string{"default"},
		Processes:   1,
		Concurrency: 1,
		MaxTasks:    500,
		// A hard ratio of 1 disables the cgroup plan. The CLI rejects it;
		// tests pass it so a full container does not signal the fixture.
		SoftRatio: 1,
		HardRatio: 1,
		RedisURL:  "redis://" + mini.Addr(),
		Heartbeat: 15,
		Missed:    4,
		WorkerBin: bin,
		Host:      "testhost",
		Version:   "1.3.0",
	}
	return opts, out, prom
}

func TestFatalExitStopsAndPublishesContract(t *testing.T) {
	opts, out, prom := prepare(t, "fatal")
	if err := os.WriteFile(filepath.Join(prom, "old.db"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(prom, "keep.txt"), []byte("y"), 0o644); err != nil {
		t.Fatal(err)
	}
	err := Run(context.Background(), opts)
	if err == nil || !strings.Contains(err.Error(), "tracing configuration is invalid") {
		t.Fatal(err)
	}
	body := readOut(t, out)
	for _, part := range []string{
		"argv:worker --child --app demo:create --factory --queues default --concurrency 1 --max-tasks-per-process 500",
		"slot:0",
		"slotfd:3",
		"pidfd:4",
		"child:1",
		"slotlink:/memfd:simple-q-slot",
		"pidlink:anon_inode:[pidfd]",
	} {
		if !strings.Contains(body, part) {
			t.Fatalf("missing %q in\n%s", part, body)
		}
	}
	if _, err := os.Stat(filepath.Join(prom, "old.db")); !os.IsNotExist(err) {
		t.Fatal("db file survived", err)
	}
	kept, err := os.ReadFile(filepath.Join(prom, "keep.txt"))
	if err != nil || string(kept) != "y" {
		t.Fatal(err, string(kept))
	}
	promText, err := os.ReadFile(filepath.Join(prom, "simple_q_child_memory.prom"))
	if err != nil || string(promText) != policy.ChildMemoryProm(0, 0) {
		t.Fatalf("%s %v", promText, err)
	}
}

func TestRedisRecordAppearsThenGoesAway(t *testing.T) {
	opts, _, _ := prepare(t, "slowfatal")
	opts.Heartbeat = 1
	mini := mustMini(t, opts.RedisURL)
	client := redis.NewClient(&redis.Options{Addr: mini, Protocol: 2})
	t.Cleanup(func() { _ = client.Close() })
	key := record.Key(record.Member("testhost", uint32(os.Getpid())))
	member := record.Member("testhost", uint32(os.Getpid()))
	done := make(chan error, 1)
	go func() { done <- Run(context.Background(), opts) }()

	deadline := time.Now().Add(5 * time.Second)
	seen := false
	for time.Now().Before(deadline) {
		got, err := client.HGetAll(context.Background(), key).Result()
		if err == nil && got["host"] == "testhost" {
			if got["version"] != "1.3.0" || got["queues"] != "default" || got["pid"] != strconv.Itoa(os.Getpid()) {
				t.Fatalf("%v", got)
			}
			seen = true
			break
		}
		select {
		case err := <-done:
			t.Fatalf("supervisor finished before the hash appeared: %v", err)
		case <-time.After(20 * time.Millisecond):
		}
	}
	if !seen {
		t.Fatal("supervisor hash was not published")
	}
	err := <-done
	if err == nil || !strings.Contains(err.Error(), "tracing configuration is invalid") {
		t.Fatal(err)
	}
	n, err := client.Exists(context.Background(), key).Result()
	if err != nil || n != 0 {
		t.Fatalf("hash remained: %d %v", n, err)
	}
	if _, err := client.ZScore(context.Background(), record.SupervisorsKey, member).Result(); err == nil {
		t.Fatal("sorted-set member remained")
	}
}

func TestRecycleThenFatal(t *testing.T) {
	opts, out, _ := prepare(t, "recycle")
	start := time.Now()
	err := Run(context.Background(), opts)
	if err == nil || !strings.Contains(err.Error(), "tracing configuration is invalid") {
		t.Fatal(err)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatal("recycle waited")
	}
	count, err := os.ReadFile(out + ".count")
	if err != nil || strings.TrimSpace(string(count)) != "3" {
		t.Fatalf("count %q %v", count, err)
	}
}

func TestBackoffBeforeRestart(t *testing.T) {
	opts, out, _ := prepare(t, "backoff")
	opts.StartupWindow = 200 * time.Millisecond
	start := time.Now()
	err := Run(context.Background(), opts)
	elapsed := time.Since(start)
	if err == nil || !strings.Contains(err.Error(), "tracing configuration is invalid") {
		t.Fatal(err)
	}
	if elapsed < 900*time.Millisecond {
		t.Fatalf("backoff was %s", elapsed)
	}
	if elapsed > 8*time.Second {
		t.Fatalf("backoff was %s", elapsed)
	}
	count, err := os.ReadFile(out + ".count")
	if err != nil || strings.TrimSpace(string(count)) != "2" {
		t.Fatalf("count %q %v", count, err)
	}
}

func TestFastFirstExitStopsSupervisor(t *testing.T) {
	opts, _, _ := prepare(t, "fastfail")
	start := time.Now()
	err := Run(context.Background(), opts)
	if err == nil || !strings.Contains(err.Error(), "worker process failed at startup") {
		t.Fatal(err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("startup failure waited %s", time.Since(start))
	}
}

func TestSpawnErrorStopsOtherSlots(t *testing.T) {
	opts, _, _ := prepare(t, "drain")
	opts.Processes = 2
	testSpawnErr = func(slot uint32) error {
		if slot == 0 {
			return errors.New("fork failed: pids.max")
		}
		return nil
	}
	t.Cleanup(func() { testSpawnErr = nil })
	start := time.Now()
	err := Run(context.Background(), opts)
	if err == nil || !strings.Contains(err.Error(), "pids.max") {
		t.Fatal(err)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatalf("supervisor stayed up for %s", time.Since(start))
	}
}

func TestDrainKeepsHeartbeatUntilChildrenExit(t *testing.T) {
	opts, out, _ := prepare(t, "hold")
	opts.Heartbeat = 1
	addr := mustMini(t, opts.RedisURL)
	client := redis.NewClient(&redis.Options{Addr: addr, Protocol: 2})
	t.Cleanup(func() { _ = client.Close() })
	key := record.Key(record.Member("testhost", uint32(os.Getpid())))
	done := make(chan error, 1)
	go func() { done <- Run(context.Background(), opts) }()
	waitFor(t, out, "argv:", done)
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(6 * time.Second)
	saw := false
	for time.Now().Before(deadline) {
		got, err := client.HGetAll(context.Background(), key).Result()
		if err == nil {
			for name, value := range got {
				if strings.HasPrefix(name, "child:") && strings.Contains(value, `"state":"draining"`) && strings.Contains(value, `"reason":"shutdown"`) {
					saw = true
					break
				}
			}
		}
		if saw {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("supervisor finished before draining:shutdown was published: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
	}
	if !saw {
		t.Fatal("draining:shutdown was not published while the child was still exiting")
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("supervisor did not stop after the child exited")
	}
	n, err := client.Exists(context.Background(), key).Result()
	if err != nil || n != 0 {
		t.Fatalf("hash remained after shutdown: %d %v", n, err)
	}
}

func TestSIGTERMDrainsChild(t *testing.T) {
	opts, out, _ := prepare(t, "drain")
	done := make(chan error, 1)
	go func() { done <- Run(context.Background(), opts) }()
	waitFor(t, out, "argv:", done)
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("supervisor did not stop")
	}
	if !strings.Contains(readOut(t, out), "drained") {
		t.Fatalf("child was not drained:\n%s", readOut(t, out))
	}
}

func TestSoftByteLimitDrains(t *testing.T) {
	opts, out, prom := prepare(t, "drain")
	soft := uint64(1)
	hard := uint64(1) << 30
	opts.Limits = policy.Limits{Soft: &soft, Hard: &hard}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, opts) }()
	waitFor(t, out, "drained", done)
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("supervisor did not stop")
	}
	text, err := os.ReadFile(filepath.Join(prom, "simple_q_child_memory.prom"))
	if err != nil || strings.Contains(string(text), "simple_q_child_memory_drains_total 0\n") {
		t.Fatalf("%s %v", text, err)
	}
}

func waitFor(t *testing.T, path, part string, done <-chan error) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		body, err := os.ReadFile(path)
		if err == nil && strings.Contains(string(body), part) {
			return
		}
		select {
		case err := <-done:
			t.Fatalf("supervisor finished while waiting for %q: %v\n%s", part, err, body)
		case <-time.After(20 * time.Millisecond):
		}
	}
	t.Fatalf("timed out waiting for %q\n%s", part, readOut(t, path))
}

func readOut(t *testing.T, path string) string {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

func mustMini(t *testing.T, redisURL string) string {
	t.Helper()
	const prefix = "redis://"
	if !strings.HasPrefix(redisURL, prefix) {
		t.Fatal(redisURL)
	}
	return strings.TrimPrefix(redisURL, prefix)
}
