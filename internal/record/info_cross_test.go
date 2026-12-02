//go:build linux

package record

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

const probeApp = `import os
from simple_q import App, Client, Config, actor

@actor(queue="default", max_retries=0)
async def demo(project_id: str) -> None:
    return None

def create():
    return App(
        client=Client(os.environ["REDIS_URL"], config=Config.from_env()),
        actors=[demo],
    )
`

// TestInfoJSONReadsTheGoRecord publishes one supervisor hash and asks the
// installed simple-q-worker binary to read it. The wheel is the same 1.3.0
// contract agent-worker info uses in production.
func TestInfoJSONReadsTheGoRecord(t *testing.T) {
	bin := workerBinary(t)
	mini := miniredis.RunT(t)
	url := "redis://" + mini.Addr()
	client := redis.NewClient(&redis.Options{Addr: mini.Addr(), Protocol: 2})
	t.Cleanup(func() { _ = client.Close() })
	ctx := context.Background()

	now, err := Seconds(ctx, client)
	if err != nil {
		t.Fatal(err)
	}
	soft := uint64(512)
	done := uint64(7)
	maxTasks := uint64(500)
	ended := now
	exitCode := int32(0)
	reason := "max_tasks"
	body := SupervisorRecord{
		Host:        "testhost",
		PID:         9,
		StartedAt:   now,
		Version:     "1.3.0",
		Queues:      []string{"default"},
		Processes:   1,
		Concurrency: 2,
		MaxTasks:    500,
		ChildSoft:   &soft,
		Recycled:    3,
		Children: []ChildRecord{
			{PID: 42, Slot: 0, State: "running", StartedAt: now, TasksDone: &done, MaxTasks: &maxTasks},
			{PID: 43, Slot: 1, State: "exited", Reason: &reason, StartedAt: now, EndedAt: &ended, Exit: &exitCode},
		},
	}
	if err := Publish(ctx, client, 15, 4, body); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "probe_app.py"), []byte(probeApp), 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(bin, "info", "--app", "probe_app:create", "--factory", "--all", "--queue", "default", "--json")
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + os.Getenv("HOME"),
		"LANG=C.UTF-8",
		"REDIS_URL=" + url,
		"PYTHONPATH=" + dir,
		"HOSTNAME=testhost",
		"SIMPLE_Q_HEARTBEAT_SECS=15",
		"SIMPLE_Q_MISSED_HEARTBEATS=4",
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("info: %v\n%s", err, out)
	}
	var snap struct {
		Supervisors []struct {
			Host        string   `json:"host"`
			PID         uint32   `json:"pid"`
			Version     string   `json:"version"`
			Queues      []string `json:"queues"`
			Processes   uint32   `json:"processes"`
			Concurrency uint64   `json:"concurrency"`
			MaxTasks    uint64   `json:"max_tasks"`
			ChildSoft   *uint64  `json:"child_soft"`
			ChildHard   *uint64  `json:"child_hard"`
			Recycled    uint64   `json:"recycled"`
			Children    []struct {
				PID       uint32  `json:"pid"`
				Slot      *uint32 `json:"slot"`
				State     string  `json:"state"`
				Reason    *string `json:"reason"`
				Exit      *int32  `json:"exit"`
				TasksDone *uint64 `json:"tasks_done"`
				MaxTasks  *uint64 `json:"max_tasks"`
			} `json:"children"`
		} `json:"supervisors"`
	}
	if err := json.Unmarshal(out, &snap); err != nil {
		t.Fatalf("json: %v\n%s", err, out)
	}
	if len(snap.Supervisors) != 1 {
		t.Fatalf("supervisors: %s", out)
	}
	sup := snap.Supervisors[0]
	if sup.Host != "testhost" || sup.PID != 9 || sup.Version != "1.3.0" {
		t.Fatalf("identity %+v", sup)
	}
	if len(sup.Queues) != 1 || sup.Queues[0] != "default" || sup.Processes != 1 || sup.Concurrency != 2 || sup.MaxTasks != 500 {
		t.Fatalf("shape %+v", sup)
	}
	if sup.ChildSoft == nil || *sup.ChildSoft != 512 || sup.ChildHard != nil || sup.Recycled != 3 {
		t.Fatalf("limits %+v", sup)
	}
	if len(sup.Children) != 2 {
		t.Fatalf("children %s", out)
	}
	byPID := map[uint32]int{}
	for i, child := range sup.Children {
		byPID[child.PID] = i
	}
	running := sup.Children[byPID[42]]
	if running.State != "running" || running.Slot == nil || *running.Slot != 0 {
		t.Fatalf("running %+v", running)
	}
	if running.TasksDone == nil || *running.TasksDone != 7 || running.MaxTasks == nil || *running.MaxTasks != 500 {
		t.Fatalf("progress %+v", running)
	}
	exited := sup.Children[byPID[43]]
	if exited.State != "exited" || exited.Reason == nil || *exited.Reason != "max_tasks" || exited.Exit == nil || *exited.Exit != 0 {
		t.Fatalf("exited %+v", exited)
	}
}

func workerBinary(t *testing.T) string {
	t.Helper()
	if bin := os.Getenv("AGENT_WORKER_BIN"); bin != "" {
		info, err := os.Stat(bin)
		if err != nil || info.IsDir() {
			t.Fatalf("AGENT_WORKER_BIN %s: %v", bin, err)
		}
		return bin
	}
	path, err := exec.LookPath("agent-worker")
	if err != nil {
		if os.Getenv("CI") == "true" {
			t.Fatal("agent-worker from simple-q-worker is not on PATH")
		}
		t.Skip("simple-q-worker is not installed")
	}
	return path
}
