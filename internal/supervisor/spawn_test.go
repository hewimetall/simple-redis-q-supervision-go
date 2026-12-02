package supervisor

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/hewimetall/simple-redis-q-supervision-go/internal/policy"
)

func TestChildCommandMatchesContract(t *testing.T) {
	t.Setenv("SIMPLE_Q_SLOT", "9")
	t.Setenv("PROMETHEUS_MULTIPROC_DIR", "/old")
	raw, err := os.ReadFile("../../testdata/contract.json")
	if err != nil {
		t.Fatal(err)
	}
	var contract struct {
		ChildArgv []string          `json:"child_argv"`
		ChildEnv  map[string]string `json:"child_env"`
	}
	if err := json.Unmarshal(raw, &contract); err != nil {
		t.Fatal(err)
	}
	slot, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = slot.Close() })
	pidfd, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pidfd.Close() })
	cmd := ChildCommand(ChildSpec{
		Bin:         "/usr/bin/agent-worker.bin",
		App:         "demo:create",
		Factory:     true,
		Queues:      []string{"default", "bulk"},
		Concurrency: 4,
		MaxTasks:    500,
		Slot:        2,
		PromDir:     "/tmp/prom",
		SlotFD:      slot,
		Pidfd:       pidfd,
	})
	if cmd.Path != "/usr/bin/agent-worker.bin" {
		t.Fatal(cmd.Path)
	}
	if stringsJoin(cmd.Args[1:]) != stringsJoin(contract.ChildArgv) {
		t.Fatalf("argv %v\nwant %v", cmd.Args[1:], contract.ChildArgv)
	}
	for key, want := range contract.ChildEnv {
		got, ok := EnvValue(cmd.Env, key)
		if !ok || got != want {
			t.Fatalf("%s=%q, want %q (parent fds were %d and %d)", key, got, want, slot.Fd(), pidfd.Fd())
		}
	}
	if _, ok := EnvValue(cmd.Env, "SIMPLE_Q_SLOT_FD"); !ok {
		t.Fatal("slot fd missing")
	}
	metrics := MetricsCommand("/usr/bin/agent-worker.bin", "/tmp/prom")
	if len(metrics.Args) != 2 || metrics.Args[1] != "metrics" {
		t.Fatal(metrics.Args)
	}
	if len(metrics.ExtraFiles) != 0 {
		t.Fatal("metrics inherits no descriptors")
	}
	if _, ok := EnvValue(metrics.Env, "SIMPLE_Q_PARENT_PIDFD"); ok {
		t.Fatal("metrics must not see the pidfd")
	}
	if _, ok := EnvValue(metrics.Env, "SIMPLE_Q_SLOT_FD"); ok {
		t.Fatal("metrics must not see the slot fd")
	}
	if n := countEnv(cmd.Env, "SIMPLE_Q_SLOT"); n != 1 {
		t.Fatalf("SIMPLE_Q_SLOT entries: %d", n)
	}
	if n := countEnv(cmd.Env, "PROMETHEUS_MULTIPROC_DIR"); n != 1 {
		t.Fatalf("prom entries: %d", n)
	}
}

func TestContractExitsAndBackoff(t *testing.T) {
	raw, err := os.ReadFile("../../testdata/contract.json")
	if err != nil {
		t.Fatal(err)
	}
	var contract struct {
		Exits []struct {
			Success bool   `json:"success"`
			Code    *int   `json:"code"`
			Action  string `json:"action"`
		} `json:"exits"`
		Backoff []int `json:"backoff_seconds"`
	}
	if err := json.Unmarshal(raw, &contract); err != nil {
		t.Fatal(err)
	}
	for _, row := range contract.Exits {
		var code *int32
		if row.Code != nil {
			value := int32(*row.Code)
			code = &value
		}
		got := policy.ClassifyChildExit(row.Success, code)
		want := map[string]policy.ChildExit{
			"recycle": policy.Recycle,
			"restart": policy.Restart,
			"fatal":   policy.Fatal,
		}[row.Action]
		if got != want {
			t.Fatalf("success=%v code=%v: got %v want %s", row.Success, row.Code, got, row.Action)
		}
	}
	current := 1
	for _, want := range contract.Backoff {
		if current != want {
			t.Fatalf("backoff %d want %d", current, want)
		}
		current = policy.NextBackoff(current)
	}
}

func TestDefaultWorkerBinRejectsThisProcess(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGENT_WORKER_BIN", self)
	if _, err := DefaultWorkerBin(); err == nil {
		t.Fatal("a worker bin equal to this process must be rejected")
	}
	t.Setenv("AGENT_WORKER_BIN", "/bin/true")
	got, err := DefaultWorkerBin()
	if err != nil || got != "/bin/true" {
		t.Fatal(got, err)
	}
}

func countEnv(env []string, key string) int {
	prefix := key + "="
	n := 0
	for _, item := range env {
		if len(item) >= len(prefix) && item[:len(prefix)] == prefix {
			n++
		}
	}
	return n
}

func stringsJoin(parts []string) string {
	out := ""
	for i, part := range parts {
		if i > 0 {
			out += "\x00"
		}
		out += part
	}
	return out
}
