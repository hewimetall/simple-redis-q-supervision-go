//go:build linux

package e2e

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"
)

func TestS1ChildrenAppearInRedis(t *testing.T) {
	g := requireLive(t)
	run := g.start(nil, nil)
	run.waitReady()
	fields := run.waitHash(10 * time.Second)
	name, raw := run.waitChild(10 * time.Second)
	if fields["host"] != run.host || fields["pid"] != fmt.Sprint(run.pid()) || fields["version"] != "1.3.0" {
		t.Fatalf("identity host=%s pid=%s version=%s", fields["host"], fields["pid"], fields["version"])
	}
	if fields["queues"] != "e2e" || fields["processes"] != "1" {
		t.Fatalf("shape queues=%s processes=%s", fields["queues"], fields["processes"])
	}
	var child map[string]any
	if err := json.Unmarshal([]byte(raw), &child); err != nil {
		t.Fatalf("child %s: %v %s", name, err, raw)
	}
	if child["state"] != "running" || child["slot"] != float64(0) {
		t.Fatalf("child %s", raw)
	}
	score, err := g.rdb.ZScore(t.Context(), "simple_q:supervisors", g.member(run.host, run.pid())).Result()
	if err != nil || score <= 0 {
		t.Fatalf("sorted set score %v %v", score, err)
	}
	measure(t, "S1", map[string]any{"host": run.host, "child": name, "state": child["state"]})
	run.stop(5 * time.Second)
}

func TestS2EnqueueAck(t *testing.T) {
	g := requireLive(t)
	run := g.start(nil, nil)
	run.waitReady()
	id := g.enqueue("ack", payload(map[string]any{"token": "s2"}))
	got := g.waitValue("e2e:ack:s2", "", 20*time.Second)
	snap := g.info()
	done := queueDone(snap, "e2e")
	if done < 1 {
		t.Fatalf("info done=%v snap=%v marker=%s id=%s", done, snap["queues"], got, id)
	}
	measure(t, "S2", map[string]any{"id": id, "marker": got, "done": done})
	run.stop(5 * time.Second)
}

func TestS3SIGTERMDuringTask(t *testing.T) {
	g := requireLive(t)
	run := g.start(nil, map[string]string{"SIMPLE_Q_HEARTBEAT_SECS": "1", "SIMPLE_Q_MISSED_HEARTBEATS": "4"})
	run.waitReady()
	g.enqueue("hold", payload(map[string]any{"token": "s3", "seconds": 3}))
	g.waitHashField("e2e:hold:s3", "state", "started", 20*time.Second)
	draining := make(chan struct{})
	go func() {
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) && run.alive() {
			for name, value := range run.hashNow() {
				if strings.HasPrefix(name, "child:") && (strings.Contains(value, `"draining"`) || strings.Contains(value, `"shutdown"`)) {
					close(draining)
					return
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()
	info := run.stop(8 * time.Second)
	select {
	case <-draining:
	default:
		t.Fatalf("draining was not published\n%v\n%s", run.hashNow(), run.log())
	}
	if info.Code != 0 || info.KilledAfterGrace {
		t.Fatalf("stop %+v\n%s", info, run.log())
	}
	if g.waitHashField("e2e:hold:s3", "state", "finished", 5*time.Second) != "finished" {
		t.Fatal("hold did not finish")
	}
	run.gone()
	measure(t, "S3", map[string]any{"drain_s": info.Drain.Seconds(), "code": info.Code})
}

func TestS4MaxTasksRecycle(t *testing.T) {
	g := requireLive(t)
	args := []string{
		"worker", "--app", "e2eapp:create", "--factory", "--queues", "e2e",
		"--processes", "1", "--concurrency", "1", "--max-tasks-per-process", "2",
	}
	run := g.start(args, nil)
	run.waitReady()
	for i := 0; i < 4; i++ {
		g.enqueue("ack", payload(map[string]any{"token": fmt.Sprintf("s4-%d", i)}))
	}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		ready := 0
		for i := 0; i < 4; i++ {
			if _, err := g.rdb.Get(t.Context(), fmt.Sprintf("e2e:ack:s4-%d", i)).Result(); err == nil {
				ready++
			}
		}
		fields := run.hashNow()
		if ready == 4 && fields["recycled"] != "" && fields["recycled"] != "0" {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	fields := run.hashNow()
	if fields["recycled"] == "" || fields["recycled"] == "0" {
		t.Fatalf("recycled counter %q\n%s", fields["recycled"], run.log())
	}
	if strings.Count(run.log(), "worker process started") < 2 {
		t.Fatalf("slot did not start a replacement\n%s", run.log())
	}
	measure(t, "S4", map[string]any{"recycled": fields["recycled"], "starts": strings.Count(run.log(), "worker process started")})
	run.stop(5 * time.Second)
}

func TestS5BrokenImportStops(t *testing.T) {
	g := requireLive(t)
	args := []string{
		"worker", "--app", "broken_app:create", "--factory", "--queues", "e2e",
		"--processes", "1", "--concurrency", "1", "--max-tasks-per-process", "500",
	}
	run := g.start(args, nil)
	info, err := run.wait(15 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if info.Code == 0 {
		t.Fatalf("broken import exited 0\n%s", run.log())
	}
	starts := strings.Count(run.log(), "worker process started")
	if starts != 1 || !strings.Contains(run.log(), "failed at startup") {
		t.Fatalf("starts=%d log:\n%s", starts, run.log())
	}
	measure(t, "S5", map[string]any{"code": info.Code, "starts": starts})
}

func TestS6InfoFieldsMatchRustSupervisor(t *testing.T) {
	g := requireLive(t)
	goRun := g.start(nil, map[string]string{"HOSTNAME": g.host + "-go"})
	goRun.waitReady()
	g.enqueue("ack", payload(map[string]any{"token": "s6-go"}))
	g.waitValue("e2e:ack:s6-go", "", 20*time.Second)
	goSnap := findSupervisor(g.info(), goRun.host)
	goRun.stop(5 * time.Second)
	if goSnap == nil {
		t.Fatal("go supervisor missing from info")
	}

	rust := g.startBin(g.worker, nil, map[string]string{"HOSTNAME": g.host + "-rust"})
	rust.waitReady()
	g.enqueue("ack", payload(map[string]any{"token": "s6-rust"}))
	g.waitValue("e2e:ack:s6-rust", "", 20*time.Second)
	rustSnap := findSupervisor(g.info(), rust.host)
	rust.stop(5 * time.Second)
	if rustSnap == nil {
		t.Fatal("rust supervisor missing from info")
	}
	missing, extra := keyDiff(jsonKeys(rustSnap), jsonKeys(goSnap))
	goChild := firstObject(goSnap["children"])
	rustChild := firstObject(rustSnap["children"])
	childMissing, childExtra := keyDiff(jsonKeys(rustChild), jsonKeys(goChild))
	if len(missing)+len(extra)+len(childMissing)+len(childExtra) > 0 {
		t.Fatalf("info keys differ missing=%v extra=%v childMissing=%v childExtra=%v\ngo=%v\nrust=%v", missing, extra, childMissing, childExtra, goSnap, rustSnap)
	}
	measure(t, "S6", map[string]any{"supervisor_keys": len(jsonKeys(goSnap)), "child_keys": len(jsonKeys(goChild))})
}

func payload(fields map[string]any) string {
	body, err := json.Marshal(fields)
	if err != nil {
		panic(err)
	}
	return string(body)
}

func queueDone(snap map[string]any, name string) float64 {
	raw, _ := snap["queues"].([]any)
	for _, item := range raw {
		obj, _ := item.(map[string]any)
		if obj["name"] == name {
			done, _ := obj["done"].(float64)
			return done
		}
	}
	return 0
}

func firstObject(value any) map[string]any {
	items, _ := value.([]any)
	if len(items) == 0 {
		return nil
	}
	obj, _ := items[0].(map[string]any)
	return obj
}

func keyDiff(want, got []string) (missing, extra []string) {
	have := map[string]bool{}
	for _, key := range got {
		have[key] = true
	}
	need := map[string]bool{}
	for _, key := range want {
		need[key] = true
		if !have[key] {
			missing = append(missing, key)
		}
	}
	for _, key := range got {
		if !need[key] {
			extra = append(extra, key)
		}
	}
	sort.Strings(missing)
	sort.Strings(extra)
	return missing, extra
}
