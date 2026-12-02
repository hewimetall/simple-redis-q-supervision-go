package supervisor

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
)

// DefaultWorkerBin is the Rust child: AGENT_WORKER_BIN, else agent-worker.bin
// beside this executable (the wheel layout), else agent-worker on PATH.
// A path that is this process is rejected so a missing child cannot recurse.
func DefaultWorkerBin() (string, error) {
	self, err := os.Executable()
	if err != nil {
		return "", err
	}
	if resolved, err := filepath.EvalSymlinks(self); err == nil {
		self = resolved
	}
	if value := strings.TrimSpace(os.Getenv("AGENT_WORKER_BIN")); value != "" {
		if sameFile(value, self) {
			return "", errors.New("AGENT_WORKER_BIN points at this supervisor")
		}
		return value, nil
	}
	sibling := filepath.Join(filepath.Dir(self), "agent-worker.bin")
	if st, err := os.Stat(sibling); err == nil && !st.IsDir() {
		return sibling, nil
	}
	path, err := exec.LookPath("agent-worker")
	if err == nil && !sameFile(path, self) {
		return path, nil
	}
	return "", errors.New("AGENT_WORKER_BIN is required")
}

func sameFile(a, b string) bool {
	if resolved, err := filepath.EvalSymlinks(a); err == nil {
		a = resolved
	}
	ia, err := os.Stat(a)
	if err != nil {
		return false
	}
	ib, err := os.Stat(b)
	if err != nil {
		return false
	}
	return os.SameFile(ia, ib)
}

// PromDir is DRAMATIQ_PROM_DB, else PROMETHEUS_MULTIPROC_DIR, else the temp dramatiq directory.
func PromDir() string {
	if value := strings.TrimSpace(os.Getenv("DRAMATIQ_PROM_DB")); value != "" {
		return value
	}
	if value := strings.TrimSpace(os.Getenv("PROMETHEUS_MULTIPROC_DIR")); value != "" {
		return value
	}
	return os.TempDir() + "/dramatiq-prometheus"
}

// ChildSpec is one `worker --child` invocation.
type ChildSpec struct {
	Bin         string
	App         string
	Factory     bool
	Queues      []string
	Concurrency uint64
	MaxTasks    uint64
	Slot        uint32
	PromDir     string
	// SlotFD and Pidfd are inherited through ExtraFiles.
	// Their env values are the child's descriptor numbers, 3 then 4, not the parent's.
	SlotFD *os.File
	Pidfd  *os.File
}

// ChildCommand builds the argv and environment the Rust child already understands.
func ChildCommand(spec ChildSpec) *exec.Cmd {
	args := []string{"worker", "--child", "--app", spec.App}
	if spec.Factory {
		args = append(args, "--factory")
	}
	args = append(args,
		"--queues", strings.Join(spec.Queues, ","),
		"--concurrency", strconv.FormatUint(spec.Concurrency, 10),
		"--max-tasks-per-process", strconv.FormatUint(spec.MaxTasks, 10),
	)
	cmd := exec.Command(spec.Bin, args...)
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	env := os.Environ()
	env = setEnv(env, "AGENT_WORKER_CHILD", "1")
	env = setEnv(env, "SIMPLE_Q_SLOT", strconv.FormatUint(uint64(spec.Slot), 10))
	for _, key := range []string{
		"PROMETHEUS_MULTIPROC_DIR",
		"prometheus_multiproc_dir",
		"DRAMATIQ_PROM_DB",
		"dramatiq_prom_db",
	} {
		env = setEnv(env, key, spec.PromDir)
	}
	// os/exec makes ExtraFiles[i] descriptor 3+i. The Rust child maps those numbers.
	var extra []*os.File
	next := 3
	if spec.SlotFD != nil {
		extra = append(extra, spec.SlotFD)
		env = setEnv(env, "SIMPLE_Q_SLOT_FD", strconv.Itoa(next))
		next++
	}
	if spec.Pidfd != nil {
		extra = append(extra, spec.Pidfd)
		env = setEnv(env, "SIMPLE_Q_PARENT_PIDFD", strconv.Itoa(next))
	}
	cmd.ExtraFiles = extra
	cmd.Env = PythonLibraryEnv(env, spec.Bin)
	return cmd
}

// MetricsCommand starts the Rust `metrics` process. It does not inherit the memfd or the pidfd.
func MetricsCommand(bin, promDir string) *exec.Cmd {
	cmd := exec.Command(bin, "metrics")
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	env := os.Environ()
	for _, key := range []string{
		"PROMETHEUS_MULTIPROC_DIR",
		"prometheus_multiproc_dir",
		"DRAMATIQ_PROM_DB",
		"dramatiq_prom_db",
	} {
		env = setEnv(env, key, promDir)
	}
	cmd.Env = PythonLibraryEnv(env, bin)
	return cmd
}

func setEnv(env []string, key, value string) []string {
	prefix := key + "="
	for i, item := range env {
		if len(item) >= len(prefix) && item[:len(prefix)] == prefix {
			env[i] = prefix + value
			return env
		}
	}
	return append(env, prefix+value)
}

// EnvValue reads one key from a command environment.
func EnvValue(env []string, key string) (string, bool) {
	prefix := key + "="
	for _, item := range env {
		if len(item) >= len(prefix) && item[:len(prefix)] == prefix {
			return item[len(prefix):], true
		}
	}
	return "", false
}
