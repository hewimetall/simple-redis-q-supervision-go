//go:build linux

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestX1EarlySIGTERM(t *testing.T) {
	g := requireLive(t)
	rows := make([]map[string]any, 0, 3)
	for _, delay := range []time.Duration{400 * time.Millisecond, 1500 * time.Millisecond, 2500 * time.Millisecond} {
		run := g.start(nil, map[string]string{"HOSTNAME": g.host + "-" + strconv.Itoa(int(delay.Milliseconds()))})
		time.Sleep(delay)
		info := run.stop(5 * time.Second)
		if info.Code != 0 || info.KilledAfterGrace || info.Drain > 500*time.Millisecond {
			t.Fatalf("delay %s stop code=%d killed=%v drain=%s\n%s", delay, info.Code, info.KilledAfterGrace, info.Drain, run.log())
		}
		rows = append(rows, map[string]any{"delay_s": delay.Seconds(), "drain_s": info.Drain.Seconds(), "code": info.Code})
	}
	measure(t, "X1", map[string]any{
		"stand": "results/simpleq-1.3.0/early_sigterm.json t_drain_s=0.2 code=0 for 0.4, 1.5, 2.5",
		"rows":  rows,
	})
}

func TestX2LongOnAndOff(t *testing.T) {
	g := requireLive(t)
	on := runLong(t, g, true)
	off := runLong(t, g, false)
	measure(t, "X2", map[string]any{
		"stand_on":  "results/simpleq-1.3.0/long_on.json t_drain_s=1.201 gap_s=1.4516175904083253 retries 0 then 1, deliveries 1, progress 4",
		"stand_off": "results/simpleq-1.3.0/long_off.json t_drain_s=2.001 gap starts_after=0 attempts 1, progress 4",
		"on":        on,
		"off":       off,
	})
}

func runLong(t *testing.T, g *rig, checkpoint bool) map[string]any {
	t.Helper()
	name := "off"
	if checkpoint {
		name = "on"
	}
	token := "long-" + name
	run := g.start(nil, map[string]string{
		"SIMPLE_Q_HEARTBEAT_SECS":    "15",
		"SIMPLE_Q_MISSED_HEARTBEATS": "4",
	})
	run.waitReady()
	g.enqueueArgs("steps", payload(map[string]any{"token": token, "n": 4, "step_s": 1}), []string{
		"--max-retries", "5", "--min-backoff-ms", "500", "--max-backoff-ms", "2000",
	})
	waitListLen(t, g, "e2e:steps:"+token+":attempts", 1, 20*time.Second)
	time.Sleep(2 * time.Second)
	if checkpoint {
		if err := g.rdb.Set(context.Background(), "e2e:drain:"+token, "1", 0).Err(); err != nil {
			t.Fatal(err)
		}
	}
	info := run.stop(20 * time.Second)
	var gap float64
	attempts := readJSONList(t, g, "e2e:steps:"+token+":attempts")
	if checkpoint {
		// The stand points the replacement at a new flag. Leaving the old
		// checkpoint set makes the next attempt raise again and never finish.
		if err := g.rdb.Del(context.Background(), "e2e:drain:"+token).Err(); err != nil {
			t.Fatal(err)
		}
		next := g.start(nil, map[string]string{
			"HOSTNAME":                   run.host + "-next",
			"SIMPLE_Q_HEARTBEAT_SECS":    "15",
			"SIMPLE_Q_MISSED_HEARTBEATS": "4",
		})
		next.waitReady()
		g.waitValue("e2e:steps:"+token+":done", "1", 20*time.Second)
		attempts = readJSONList(t, g, "e2e:steps:"+token+":attempts")
		if len(attempts) < 2 {
			t.Fatalf("long %s attempts %v\nfirst:\n%s\nnext:\n%s", name, attempts, run.log(), next.log())
		}
		second, _ := attempts[1]["t"].(float64)
		gap = second - float64(info.SigtermAt.UnixNano())/1e9
		if attempts[0]["retries"] != float64(0) || attempts[1]["retries"] != float64(1) {
			t.Fatalf("retries %v", attempts)
		}
		if attempts[0]["deliveries"] != float64(1) || attempts[1]["deliveries"] != float64(1) {
			t.Fatalf("deliveries %v", attempts)
		}
		next.stop(5 * time.Second)
	} else if len(attempts) != 1 {
		t.Fatalf("long off attempts %v", attempts)
	}
	progress, _ := g.rdb.Get(context.Background(), "e2e:steps:"+token+":progress").Result()
	if progress != "4" || info.Code != 0 || info.KilledAfterGrace {
		t.Fatalf("long %s progress=%s code=%d killed=%v drain=%s", name, progress, info.Code, info.KilledAfterGrace, info.Drain)
	}
	return map[string]any{"drain_s": info.Drain.Seconds(), "gap_s": gap, "progress": progress, "attempts": len(attempts), "code": info.Code}
}

func TestX3SIGKILLRedelivery(t *testing.T) {
	g := requireLive(t)
	run := g.start(nil, map[string]string{"SIMPLE_Q_HEARTBEAT_SECS": "5", "SIMPLE_Q_MISSED_HEARTBEATS": "2"})
	run.waitReady()
	g.enqueue("hold", payload(map[string]any{"token": "x3", "seconds": 30}))
	g.waitHashField("e2e:hold:x3", "state", "started", 20*time.Second)
	killAt := time.Now()
	if err := run.signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	if _, err := run.wait(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	next := g.start(nil, map[string]string{
		"HOSTNAME":                   run.host + "-next",
		"SIMPLE_Q_HEARTBEAT_SECS":    "5",
		"SIMPLE_Q_MISSED_HEARTBEATS": "2",
	})
	next.waitReady()
	deadline := time.Now().Add(40 * time.Second)
	var second map[string]string
	for time.Now().Before(deadline) {
		fields, err := g.rdb.HGetAll(context.Background(), "e2e:hold:x3").Result()
		if err == nil && fields["deliveries"] == "2" {
			second = fields
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if second["deliveries"] != "2" {
		t.Fatalf("deliveries %+v\n%s", second, next.log())
	}
	gap := time.Since(killAt).Seconds()
	if gap < 8 || gap > 20 {
		t.Fatalf("gap %v outside the 5*2 window", gap)
	}
	measure(t, "X3", map[string]any{
		"stand": "results/simpleq-1.3.0/sigkill.json gap_s=10.250003761932373 deliveries 1 then 2, heartbeat 5 missed 2",
		"gap_s": gap, "deliveries": second["deliveries"],
	})
	next.stop(5 * time.Second)
}

func TestX4FiveKills(t *testing.T) {
	g := requireLive(t)
	env := map[string]string{"SIMPLE_Q_HEARTBEAT_SECS": "5", "SIMPLE_Q_MISSED_HEARTBEATS": "2"}
	var run *running
	start := func(suffix string) {
		t.Helper()
		extra := map[string]string{}
		for k, v := range env {
			extra[k] = v
		}
		extra["HOSTNAME"] = g.host + suffix
		run = g.start(nil, extra)
		run.waitReady()
	}
	start("-0")
	g.enqueue("poison", payload(map[string]any{"token": "x4"}))
	for i := 0; i < 5; i++ {
		if !waitListLen(t, g, "e2e:poison:x4", i+1, 40*time.Second) {
			t.Fatalf("missing attempt %d\n%s", i+1, run.log())
		}
		_ = run.signal(syscall.SIGKILL)
		if _, err := run.wait(10 * time.Second); err != nil {
			t.Fatal(err)
		}
		if i == 4 {
			break
		}
		start(fmt.Sprintf("-%d", i+1))
	}
	start("-dead")
	body := g.waitValue("e2e:dead:x4", "deliveries", 30*time.Second)
	notes := readJSONList(t, g, "e2e:poison:x4")
	if len(notes) != 5 {
		t.Fatalf("attempt notes %d %s", len(notes), body)
	}
	if notes[4]["deliveries"] != float64(5) || !strings.Contains(body, `"deliveries":6`) && !strings.Contains(body, `"deliveries": 6`) {
		t.Fatalf("dead %s notes %v", body, notes)
	}
	measure(t, "X4", map[string]any{
		"stand": "results/simpleq-1.3.0/five_kills.json deliveries 1..5 then fail_reason poison deliveries=6, heartbeat 5 missed 2",
		"notes": len(notes), "dead": body,
	})
	run.stop(5 * time.Second)
}

func TestX5RedisDownAndLoss(t *testing.T) {
	g := requireLive(t)
	down := redisDown(t, g)
	loss := redisLoss(t)
	measure(t, "X5", map[string]any{
		"stand_down": "results/simpleq-1.3.0/redis_down.json down_s=5 got=6 lost=0 worker_alive=true",
		"stand_loss": "results/simpleq-1.3.0/redis_loss.json aof false lost=3; aof true got=3",
		"down":       down,
		"loss":       loss,
	})
}

func redisDown(t *testing.T, g *rig) map[string]any {
	t.Helper()
	const tasks = 6
	backend, err := redisAddr(g.url)
	if err != nil {
		t.Fatal(err)
	}
	proxy := newGate(t, backend)
	run := g.start(nil, map[string]string{"REDIS_URL": proxy.url, "HOSTNAME": g.host + "-down"})
	run.waitReady()
	// Each hold is longer than the outage, and the slot runs one at a time, so
	// the other five are still queued when the proxy closes.
	for i := 0; i < tasks; i++ {
		g.enqueue("hold", payload(map[string]any{"token": fmt.Sprintf("x5-%d", i), "seconds": 8}))
	}
	g.waitHashField("e2e:hold:x5-0", "state", "started", 20*time.Second)
	before := holdsFinished(g, "x5", tasks)
	if before >= tasks {
		t.Fatalf("all %d holds finished before the outage", tasks)
	}
	proxy.drop()
	time.Sleep(5 * time.Second)
	during := holdsFinished(g, "x5", tasks)
	if !run.alive() {
		t.Fatalf("worker died during the outage\n%s", run.log())
	}
	if during >= tasks || during > before {
		t.Fatalf("work completed while redis was unreachable: before %d during %d", before, during)
	}
	proxy.open()
	deadline := time.Now().Add(60 * time.Second)
	got := during
	for time.Now().Before(deadline) {
		got = holdsFinished(g, "x5", tasks)
		if got == tasks && run.alive() {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	lost := tasks - got
	if got != tasks || !run.alive() {
		t.Fatalf("got %d lost %d alive %v before %d during %d\n%s", got, lost, run.alive(), before, during, run.log())
	}
	run.stop(5 * time.Second)
	return map[string]any{"down_s": 5, "got": got, "lost": lost, "worker_alive": true, "unfinished_at_drop": tasks - before, "unfinished_during": tasks - during}
}

func holdsFinished(g *rig, prefix string, n int) int {
	done := 0
	for i := 0; i < n; i++ {
		state, err := g.rdb.HGet(context.Background(), fmt.Sprintf("e2e:hold:%s-%d", prefix, i), "state").Result()
		if err == nil && state == "finished" {
			done++
		}
	}
	return done
}

func redisLoss(t *testing.T) map[string]any {
	t.Helper()
	bin, err := exec.LookPath("redis-server")
	if err != nil {
		t.Skip("redis-server is not installed; the service container cannot be restarted to compare AOF")
	}
	rows := []map[string]any{}
	for _, aof := range []bool{false, true} {
		dir := t.TempDir()
		port := freePort(t)
		url := fmt.Sprintf("redis://127.0.0.1:%d/0", port)
		stop := launchRedis(t, bin, port, dir, aof)
		client := mustRedis(t, url)
		for i := 0; i < 3; i++ {
			enqueueAt(t, url, "fast", payload(map[string]any{"token": "loss", "n": i}))
		}
		if aof {
			redisCLI(t, port, "shutdown")
		} else {
			redisCLI(t, port, "shutdown", "nosave")
			_ = os.RemoveAll(filepath.Join(dir, "dump.rdb"))
			_ = os.RemoveAll(filepath.Join(dir, "appendonlydir"))
			_ = os.Remove(filepath.Join(dir, "appendonly.aof"))
		}
		time.Sleep(time.Second)
		stop = launchRedis(t, bin, port, dir, aof)
		dbsize := strings.TrimSpace(redisCLI(t, port, "dbsize"))
		run := startOn(t, url, map[string]string{"HOSTNAME": "e2e-loss-" + strconv.FormatBool(aof)})
		run.waitReady()
		deadline := time.Now().Add(20 * time.Second)
		var got int64
		for time.Now().Before(deadline) {
			got, _ = client.LLen(context.Background(), "e2e:fast:loss:done").Result()
			if got >= 3 {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		rows = append(rows, map[string]any{"aof": aof, "dbsize_before_worker": dbsize, "got": got})
		if aof && got != 3 {
			t.Fatalf("aof kept %d", got)
		}
		if !aof && got != 0 {
			t.Fatalf("no-aof resurrected %d", got)
		}
		run.stop(5 * time.Second)
		_ = stop
		redisCLI(t, port, "shutdown", "nosave")
	}
	version := strings.TrimSpace(redisVersion(bin))
	return map[string]any{"redis_server": version, "rows": rows}
}

func TestX6MemoryLimits(t *testing.T) {
	g := requireLive(t)
	soft := softMemory(t, g)
	mem := maxMemory(t, g)
	measure(t, "X6", map[string]any{
		"stand_soft": "results/simpleq-1.3.0/soft_memory.json expected 8 lost 1, log killing child reason=memory hard rss=269443072 then a new pid",
		"stand_max":  "results/simpleq-1.3.0/maxmemory.json accepted=0 errors=1",
		"soft":       soft,
		"maxmemory":  mem,
	})
}

func softMemory(t *testing.T, g *rig) map[string]any {
	t.Helper()
	args := []string{
		"worker", "--app", "e2eapp:create", "--factory", "--queues", "e2e",
		"--processes", "1", "--concurrency", "1", "--max-tasks-per-process", "500",
		"--child-memory-soft", "1K", "--child-memory-hard", "64G",
	}
	run := g.start(args, nil)
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) && !strings.Contains(run.log(), "memory soft") {
		time.Sleep(100 * time.Millisecond)
	}
	text := run.log()
	prom := promText(run.prom)
	if !strings.Contains(text, "memory soft") || !strings.Contains(prom, "simple_q_child_memory_drains_total") {
		t.Fatalf("soft limit did not drain\nprom=%s\n%s", prom, text)
	}
	run.stop(5 * time.Second)
	return map[string]any{"saw_soft": true, "prom": strings.Contains(prom, "drains_total 0\n") == false}
}

func maxMemory(t *testing.T, g *rig) map[string]any {
	t.Helper()
	ctx := context.Background()
	if err := g.rdb.ConfigSet(ctx, "maxmemory", "1000000").Err(); err != nil {
		t.Fatalf("CONFIG SET maxmemory: %v", err)
	}
	t.Cleanup(func() {
		_ = g.rdb.ConfigSet(context.Background(), "maxmemory", "0").Err()
	})
	_ = g.rdb.ConfigSet(ctx, "maxmemory-policy", "noeviction").Err()
	t.Cleanup(func() {
		_ = g.rdb.ConfigSet(context.Background(), "maxmemory-policy", "noeviction").Err()
	})
	cmd := exec.Command(g.worker, "enqueue", "--queue", g.queue, "--task", "fast", "--payload", payload(map[string]any{"token": "max", "n": 0}))
	cmd.Env = g.env(nil)
	out, err := cmd.CombinedOutput()
	accepted := 0
	errors := 0
	if err != nil {
		errors = 1
	} else {
		accepted = 1
	}
	if errors != 1 || accepted != 0 {
		t.Fatalf("accepted %d errors %d\n%s", accepted, errors, out)
	}
	return map[string]any{"accepted": accepted, "errors": errors}
}

func TestX7RecycleAndProm(t *testing.T) {
	g := requireLive(t)
	args := []string{
		"worker", "--app", "e2eapp:create", "--factory", "--queues", "e2e",
		"--processes", "1", "--concurrency", "1", "--max-tasks-per-process", "3",
	}
	run := g.start(args, nil)
	run.waitReady()
	for i := 0; i < 12; i++ {
		g.enqueue("ack", payload(map[string]any{"token": fmt.Sprintf("x7-%d", i)}))
	}
	deadline := time.Now().Add(40 * time.Second)
	for time.Now().Before(deadline) {
		done := 0
		for i := 0; i < 12; i++ {
			if _, err := g.rdb.Get(context.Background(), fmt.Sprintf("e2e:ack:x7-%d", i)).Result(); err == nil {
				done++
			}
		}
		if done == 12 && strings.Count(run.log(), "worker process recycled") >= 1 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	prom := promText(run.prom)
	httpStatus := 0
	client := http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(fmt.Sprintf("http://127.0.0.1:%d/", g.port))
	tcp := err == nil
	if resp != nil {
		httpStatus = resp.StatusCode
		_ = resp.Body.Close()
	}
	if !strings.Contains(prom, "simple_q_child_memory_drains_total") || strings.Count(run.log(), "worker process started") < 2 || httpStatus != 200 {
		t.Fatalf("prom or recycle missing tcp=%v http=%d\n%s\n%s", tcp, httpStatus, prom, run.log())
	}
	measure(t, "X7", map[string]any{
		"stand_recycle": "results/simpleq-1.3.0/recycle.json got=12 pids=5 max_tasks=3",
		"stand_prom":    "results/simpleq-1.3.0/prom.json port=9191 tcp=true http=200",
		"starts":        strings.Count(run.log(), "worker process started"),
		"tcp":           tcp,
		"http":          httpStatus,
		"port":          g.port,
	})
	run.stop(5 * time.Second)
}

func TestX8ShellAndSIGTERM(t *testing.T) {
	g := requireLive(t)
	rows := []map[string]any{}
	workerArgs := []string{
		g.sup, "worker", "--app", "e2eapp:create", "--factory", "--queues", "e2e",
		"--processes", "1", "--concurrency", "1", "--max-tasks-per-process", "500",
	}
	quoted := strings.Join(quoteArgs(workerArgs), " ")
	for _, mode := range []string{"bash", "exec"} {
		line := quoted
		if mode == "exec" {
			line = "exec " + quoted
		}
		for _, pid1 := range []bool{false, true} {
			run := g.startBin("bash", []string{"-c", line}, map[string]string{"HOSTNAME": g.host + "-" + mode + strconv.FormatBool(pid1)})
			time.Sleep(1200 * time.Millisecond)
			var info stopped
			if pid1 {
				info = stopPID(run, 6*time.Second)
			} else {
				info = run.stop(6 * time.Second)
			}
			if info.Code != 0 || info.KilledAfterGrace || info.Drain > time.Second {
				t.Fatalf("shell %s pid1 %v %+v\n%s", mode, pid1, info, run.log())
			}
			rows = append(rows, map[string]any{"shell": mode, "pid1": pid1, "drain_s": info.Drain.Seconds(), "code": info.Code})
		}
	}
	short := sigtermTask(t, g, "short", 5, 20*time.Second, false)
	infinite := sigtermTask(t, g, "infinite", 0, 6*time.Second, true)
	measure(t, "X8", map[string]any{
		"stand_shell":    "results/simpleq-1.3.0/shell_sigterm.json four rows t_drain_s=0.2 code=0",
		"stand_short":    "results/simpleq-1.3.0/sigterm_short.json t_drain_s=5.004 code=0 attempts=2",
		"stand_infinite": "results/simpleq-1.3.0/sigterm_infinite.json grace_s=6 t_drain_s=6.006 killed_after_grace=true code=-9",
		"shell":          rows,
		"short":          short,
		"infinite":       infinite,
	})
}

func sigtermTask(t *testing.T, g *rig, name string, seconds float64, grace time.Duration, wantKill bool) map[string]any {
	t.Helper()
	run := g.start(nil, map[string]string{"HOSTNAME": g.host + "-" + name})
	run.waitReady()
	body := map[string]any{"token": "sig-" + name}
	if seconds > 0 {
		body["seconds"] = seconds
	}
	g.enqueue("hold", payload(body))
	g.waitHashField("e2e:hold:sig-"+name, "state", "started", 20*time.Second)
	info := run.stop(grace)
	if wantKill {
		if !info.KilledAfterGrace || info.Signal != syscall.SIGKILL {
			t.Fatalf("infinite %+v", info)
		}
	} else if info.Code != 0 || info.KilledAfterGrace {
		t.Fatalf("short %+v\n%s", info, run.log())
	}
	return map[string]any{"drain_s": info.Drain.Seconds(), "code": info.Code, "killed": info.KilledAfterGrace}
}

func TestX9IdleAndFast(t *testing.T) {
	g := requireLive(t)
	rows := []map[string]any{}
	for _, heartbeat := range []string{"15", "5"} {
		run := g.start(nil, map[string]string{
			"HOSTNAME":                   g.host + "-idle-" + heartbeat,
			"SIMPLE_Q_HEARTBEAT_SECS":    heartbeat,
			"SIMPLE_Q_MISSED_HEARTBEATS": "4",
		})
		run.waitReady()
		sentAt := time.Now()
		_ = g.rdb.Set(context.Background(), "e2e:fast:idle-"+heartbeat+":sent", fmt.Sprint(float64(sentAt.UnixNano())/1e9), 0).Err()
		g.enqueue("fast", payload(map[string]any{"token": "idle-" + heartbeat, "n": 0}))
		if !waitListLen(t, g, "e2e:fast:idle-"+heartbeat+":done", 1, 20*time.Second) {
			t.Fatalf("idle heartbeat %s\n%s", heartbeat, run.log())
		}
		gap := time.Since(sentAt).Seconds()
		rows = append(rows, map[string]any{"heartbeat_s": heartbeat, "immediate_gap_s": gap, "got": 1})
		run.stop(5 * time.Second)
	}
	run := g.start([]string{
		"worker", "--app", "e2eapp:create", "--factory", "--queues", "e2e",
		"--processes", "2", "--concurrency", "4", "--max-tasks-per-process", "500",
	}, map[string]string{"HOSTNAME": g.host + "-fast"})
	run.waitReady()
	enqueueAt := time.Now()
	for i := 0; i < 80; i++ {
		g.enqueue("fast", payload(map[string]any{"token": "batch", "n": i}))
	}
	enqueueS := time.Since(enqueueAt).Seconds()
	sentAt := time.Now()
	if !waitListLen(t, g, "e2e:fast:batch:done", 80, 30*time.Second) {
		t.Fatalf("fast did not finish 80\n%s", run.log())
	}
	elapsed := time.Since(sentAt).Seconds()
	measure(t, "X9", map[string]any{
		"stand_idle": "results/simpleq-1.3.0/idle_gap.json heartbeat 15 immediate_gap_s=0.332; heartbeat 5 immediate_gap_s=0.326. Python worker baseline, not compared with rc7",
		"stand_fast": "results/simpleq-1.3.0/fast.json sent=80 done=80 elapsed_s=0.529 throughput_per_s=151.21 latency_ms p50=36 p99=42",
		"idle":       rows,
		"fast":       map[string]any{"done": 80, "enqueue_s": enqueueS, "after_enqueue_s": elapsed},
	})
	run.stop(5 * time.Second)
}

func TestX10AdminMatchesRecord(t *testing.T) {
	g := requireLive(t)
	run := g.start(nil, nil)
	run.waitReady()
	g.enqueue("ack", payload(map[string]any{"token": "x10"}))
	g.waitValue("e2e:ack:x10", "", 20*time.Second)
	fields := run.hashNow()
	snap := g.admin()
	sup := findSupervisor(snap, run.host)
	if sup == nil {
		t.Fatalf("admin snapshot has no %s: %v", run.host, snap)
	}
	if sup["version"] != fields["version"] || fmt.Sprint(int(sup["pid"].(float64))) != fields["pid"] || sup["host"] != fields["host"] {
		t.Fatalf("admin %v hash pid=%s version=%s", sup, fields["pid"], fields["version"])
	}
	children, _ := sup["children"].([]any)
	if len(children) == 0 || len(childPIDs(fields)) == 0 {
		t.Fatalf("admin children %v hash %v", children, childPIDs(fields))
	}
	measure(t, "X10", map[string]any{
		"stand":   "results/simpleq-1.3.0/admin-simpleq.jsonl and results/admin-simpleq.jsonl record snapshot.supervisors host,pid,version,children",
		"version": sup["version"],
		"pid":     fields["pid"],
	})
	run.stop(5 * time.Second)
}

func TestXKind(t *testing.T) {
	if _, err := exec.LookPath("kind"); err != nil {
		t.Skip("kind is not installed. resurche_for_baground_tasks results/kind/simpleq-1.3.0/kind.json records the same skip: docker and kind were not installed, and kind on 1.3.0 was not run")
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker is not installed, so kind cannot start. results/kind/simpleq-1.3.0/kind.json")
	}
	t.Skip("kind is installed, but this repo has no cluster manifest for the Go supervisor. The stand's deploy/kind targets the research images and was not run for 1.3.0")
}

func waitListLen(t *testing.T, g *rig, key string, n int, timeout time.Duration) bool {
	t.Helper()
	if timeout > waitCap {
		timeout = waitCap
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		got, err := g.rdb.LLen(context.Background(), key).Result()
		if err == nil && int(got) >= n {
			return true
		}
		time.Sleep(50 * time.Millisecond)
	}
	return false
}

func readJSONList(t *testing.T, g *rig, key string) []map[string]any {
	t.Helper()
	raw, err := g.rdb.LRange(context.Background(), key, 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	out := make([]map[string]any, 0, len(raw))
	for _, line := range raw {
		var row map[string]any
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatalf("list %s: %v %s", key, err, line)
		}
		out = append(out, row)
	}
	return out
}

func promText(dir string) string {
	body, err := os.ReadFile(filepath.Join(dir, "simple_q_child_memory.prom"))
	if err != nil {
		return ""
	}
	return string(body)
}

func quoteArgs(args []string) []string {
	out := make([]string, len(args))
	for i, arg := range args {
		out[i] = strconv.Quote(arg)
	}
	return out
}

func stopPID(run *running, grace time.Duration) stopped {
	sigtermAt := time.Now()
	_ = run.signalPID(syscall.SIGTERM)
	deadline := time.Now().Add(grace)
	for time.Now().Before(deadline) && run.alive() {
		time.Sleep(20 * time.Millisecond)
	}
	killed := false
	if run.alive() {
		killed = true
		_ = run.signalPID(syscall.SIGKILL)
	}
	info, err := run.wait(10 * time.Second)
	if err != nil {
		run.rig.t.Fatal(err)
	}
	info.SigtermAt = sigtermAt
	info.Drain = info.ExitAt.Sub(sigtermAt)
	info.KilledAfterGrace = killed
	return info
}

type gate struct {
	url     string
	backend string
	ln      net.Listener
	mu      sync.Mutex
	closed  bool
	conns   []net.Conn
	done    chan struct{}
}

func newGate(t *testing.T, backend string) *gate {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g := &gate{url: "redis://" + ln.Addr().String() + "/0", backend: backend, ln: ln, done: make(chan struct{})}
	go g.serve()
	t.Cleanup(func() {
		close(g.done)
		_ = ln.Close()
	})
	return g
}

func (g *gate) serve() {
	for {
		conn, err := g.ln.Accept()
		if err != nil {
			return
		}
		g.mu.Lock()
		down := g.closed
		g.mu.Unlock()
		if down {
			_ = conn.Close()
			continue
		}
		go g.pump(conn)
	}
}

func (g *gate) pump(front net.Conn) {
	back, err := net.DialTimeout("tcp", g.backend, 2*time.Second)
	if err != nil {
		_ = front.Close()
		return
	}
	g.mu.Lock()
	g.conns = append(g.conns, front, back)
	g.mu.Unlock()
	done := make(chan struct{}, 2)
	go func() { _, _ = copyNet(back, front); done <- struct{}{} }()
	go func() { _, _ = copyNet(front, back); done <- struct{}{} }()
	<-done
	_ = front.Close()
	_ = back.Close()
}

func copyNet(dst, src net.Conn) (int64, error) {
	buf := make([]byte, 32*1024)
	var total int64
	for {
		n, err := src.Read(buf)
		if n > 0 {
			total += int64(n)
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return total, werr
			}
		}
		if err != nil {
			return total, err
		}
	}
}

func (g *gate) drop() {
	g.mu.Lock()
	g.closed = true
	conns := g.conns
	g.conns = nil
	g.mu.Unlock()
	for _, conn := range conns {
		_ = conn.Close()
	}
}

func (g *gate) open() {
	g.mu.Lock()
	g.closed = false
	g.mu.Unlock()
}

func redisAddr(raw string) (string, error) {
	opt, err := redis.ParseURL(raw)
	if err != nil {
		return "", err
	}
	return opt.Addr, nil
}

func launchRedis(t *testing.T, bin string, port int, dir string, aof bool) func() {
	t.Helper()
	args := []string{
		"--port", strconv.Itoa(port),
		"--dir", dir,
		"--dbfilename", "dump.rdb",
		"--save", "",
		"--daemonize", "no",
		"--bind", "127.0.0.1",
		"--protected-mode", "no",
		"--logfile", filepath.Join(dir, "redis.log"),
	}
	if aof {
		args = append(args, "--appendonly", "yes")
	} else {
		args = append(args, "--appendonly", "no")
	}
	cmd := exec.Command(bin, args...)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { _ = cmd.Wait() }()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if exec.Command("redis-cli", "-p", strconv.Itoa(port), "ping").Run() == nil {
			return func() { _ = cmd.Process.Kill() }
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("redis-server did not start\n%s", readLog(filepath.Join(dir, "redis.log")))
	return func() { _ = cmd.Process.Kill() }
}

func mustRedis(t *testing.T, url string) *redis.Client {
	t.Helper()
	opt, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	opt.Protocol = 2
	client := redis.NewClient(opt)
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func enqueueAt(t *testing.T, url, task, body string) {
	t.Helper()
	worker := os.Getenv("AGENT_WORKER_BIN")
	cmd := exec.Command(worker, "enqueue", "--queue", "e2e", "--task", task, "--payload", body)
	cmd.Env = append(os.Environ(), "REDIS_URL="+url, "PYTHONPATH="+appDir())
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("enqueue: %v\n%s", err, out)
	}
}

func startOn(t *testing.T, url string, extra map[string]string) *running {
	t.Helper()
	saved := os.Getenv("REDIS_URL")
	t.Setenv("REDIS_URL", url)
	g := openLive(t, false)
	if saved != "" {
		t.Setenv("REDIS_URL", saved)
	}
	return g.start(nil, extra)
}

func redisCLI(t *testing.T, port int, args ...string) string {
	t.Helper()
	cmd := exec.Command("redis-cli", append([]string{"-p", strconv.Itoa(port)}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil && !strings.Contains(string(out), "shutdown") {
		t.Fatalf("redis-cli %v: %v %s", args, err, out)
	}
	return string(out)
}

func redisVersion(bin string) string {
	out, err := exec.Command(bin, "--version").CombinedOutput()
	if err != nil {
		return err.Error()
	}
	return string(out)
}

func readLog(path string) string {
	body, _ := os.ReadFile(path)
	return string(body)
}
