//go:build linux

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

const waitCap = 60 * time.Second

type rig struct {
	t      *testing.T
	url    string
	worker string
	sup    string
	rdb    *redis.Client
	appDir string
	host   string
	prom   string
	port   int
	queue  string
}

type running struct {
	rig     *rig
	cmd     *exec.Cmd
	logPath string
	logFile *os.File
	pipeW   *os.File
	started time.Time
	host    string
	prom    string
	extra   map[string]string
}

type stopped struct {
	SigtermAt        time.Time
	ExitAt           time.Time
	Drain            time.Duration
	KilledAfterGrace bool
	Code             int
	Signal           syscall.Signal
	AlreadyExited    bool
}

func requireLive(t *testing.T) *rig {
	t.Helper()
	return openLive(t, true)
}

func openLive(t *testing.T, flush bool) *rig {
	t.Helper()
	url := strings.TrimSpace(os.Getenv("REDIS_URL"))
	worker := strings.TrimSpace(os.Getenv("AGENT_WORKER_BIN"))
	if url == "" || worker == "" {
		t.Skip("REDIS_URL and AGENT_WORKER_BIN are required")
	}
	if _, err := os.Stat(worker); err != nil {
		t.Fatalf("AGENT_WORKER_BIN %s: %v", worker, err)
	}
	opt, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	opt.Protocol = 2
	client := redis.NewClient(opt)
	t.Cleanup(func() { _ = client.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("redis %s: %v", url, err)
	}
	if flush {
		requireDisposableRedis(t, client, ctx)
		if err := client.FlushDB(ctx).Err(); err != nil {
			t.Fatalf("flushdb: %v", err)
		}
	}
	prom := t.TempDir()
	port := freePort(t)
	host := "e2e-" + sanitize(t.Name())
	if len(host) > 48 {
		host = host[:48]
	}
	return &rig{
		t:      t,
		url:    url,
		worker: worker,
		sup:    supervisorBinary(t),
		rdb:    client,
		appDir: appDir(),
		host:   host,
		prom:   prom,
		port:   port,
		queue:  "e2e",
	}
}

// requireDisposableRedis refuses to wipe a database that holds keys this suite
// did not create. FLUSHDB and CONFIG SET maxmemory both hit the whole server.
// E2E_REDIS_DISPOSABLE=1 is the explicit override.
func requireDisposableRedis(t *testing.T, client *redis.Client, ctx context.Context) {
	t.Helper()
	if os.Getenv("E2E_REDIS_DISPOSABLE") == "1" {
		return
	}
	var cursor uint64
	for {
		keys, next, err := client.Scan(ctx, cursor, "*", 200).Result()
		if err != nil {
			t.Fatalf("scan before flush: %v", err)
		}
		for _, key := range keys {
			if !suiteKey(key) {
				t.Fatalf("REDIS_URL has %q, which this suite does not own. The suite runs FLUSHDB and CONFIG SET maxmemory. Point REDIS_URL at a disposable database or set E2E_REDIS_DISPOSABLE=1", key)
			}
		}
		cursor = next
		if cursor == 0 {
			return
		}
	}
}

func suiteKey(key string) bool {
	for _, prefix := range []string{"e2e:", "simple_q:", "delivery:", "core:apalis:", "lock:"} {
		if key == strings.TrimSuffix(prefix, ":") || strings.HasPrefix(key, prefix) {
			return true
		}
	}
	return false
}

func appDir() string {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return filepath.Join("testdata", "e2e")
	}
	return filepath.Join(filepath.Dir(file), "..", "testdata", "e2e")
}

func sanitize(value string) string {
	var b strings.Builder
	for _, r := range value {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	return strings.Trim(b.String(), "-")
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

var (
	supOnce sync.Once
	supPath string
	supErr  error
)

func supervisorBinary(t *testing.T) string {
	t.Helper()
	supOnce.Do(func() {
		dir, err := os.MkdirTemp("", "e2e-sup-")
		if err != nil {
			supErr = err
			return
		}
		supPath = filepath.Join(dir, "agent-worker-supervisor")
		cmd := exec.Command("go", "build", "-o", supPath, "./cmd/agent-worker-supervisor")
		cmd.Dir = moduleRoot()
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0", "GOTOOLCHAIN=go1.27.4")
		out, err := cmd.CombinedOutput()
		if err != nil {
			supErr = fmt.Errorf("build supervisor: %w\n%s", err, out)
		}
	})
	if supErr != nil {
		t.Fatal(supErr)
	}
	return supPath
}

func moduleRoot() string {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "."
	}
	return filepath.Join(filepath.Dir(file), "..")
}

func (g *rig) start(args []string, extra map[string]string) *running {
	g.t.Helper()
	return g.startBin(g.sup, args, extra)
}

func (g *rig) startBin(bin string, args []string, extra map[string]string) *running {
	g.t.Helper()
	if args == nil {
		args = []string{
			"worker",
			"--app", "e2eapp:create",
			"--factory",
			"--queues", g.queue,
			"--processes", "1",
			"--concurrency", "1",
			"--max-tasks-per-process", "500",
		}
	}
	logPath := filepath.Join(g.t.TempDir(), "supervisor.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		g.t.Fatal(err)
	}
	pipeR, pipeW, err := os.Pipe()
	if err != nil {
		g.t.Fatal(err)
	}
	cmd := exec.Command(bin, args...)
	cmd.Stdout = pipeW
	cmd.Stderr = pipeW
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Env = g.env(extra)
	if err := cmd.Start(); err != nil {
		g.t.Fatal(err)
	}
	go func() { _, _ = io.Copy(logFile, pipeR) }()
	run := &running{
		rig: g, cmd: cmd, logPath: logPath, logFile: logFile, pipeW: pipeW,
		started: time.Now(), host: envValue(cmd.Env, "HOSTNAME"), prom: envValue(cmd.Env, "PROMETHEUS_MULTIPROC_DIR"),
		extra: extra,
	}
	g.t.Cleanup(func() {
		if run.cmd.ProcessState == nil {
			_ = run.signal(syscall.SIGKILL)
			_, _ = run.wait(5 * time.Second)
		}
		_ = pipeW.Close()
		_ = logFile.Close()
	})
	return run
}

func (g *rig) env(extra map[string]string) []string {
	base := map[string]string{
		"PATH":                       os.Getenv("PATH"),
		"HOME":                       os.Getenv("HOME"),
		"LANG":                       "C.UTF-8",
		"REDIS_URL":                  g.url,
		"AGENT_WORKER_BIN":           g.worker,
		"HOSTNAME":                   g.host,
		"PYTHONPATH":                 g.appDir,
		"PROMETHEUS_MULTIPROC_DIR":   g.prom,
		"DRAMATIQ_PROM_DB":           g.prom,
		"dramatiq_prom_port":         strconv.Itoa(g.port),
		"SIMPLE_Q_HEARTBEAT_SECS":    "2",
		"SIMPLE_Q_MISSED_HEARTBEATS": "2",
	}
	for key, value := range extra {
		if value == "" {
			delete(base, key)
			continue
		}
		base[key] = value
	}
	out := make([]string, 0, len(base))
	for key, value := range base {
		out = append(out, key+"="+value)
	}
	return out
}

func envValue(env []string, key string) string {
	prefix := key + "="
	for _, item := range env {
		if strings.HasPrefix(item, prefix) {
			return strings.TrimPrefix(item, prefix)
		}
	}
	return ""
}

func (p *running) signal(sig syscall.Signal) error {
	if p.cmd.Process == nil {
		return fmt.Errorf("not started")
	}
	return syscall.Kill(-p.cmd.Process.Pid, sig)
}

func (p *running) signalPID(sig syscall.Signal) error {
	if p.cmd.Process == nil {
		return fmt.Errorf("not started")
	}
	return syscall.Kill(p.cmd.Process.Pid, sig)
}

func (p *running) pid() int {
	if p.cmd.Process == nil {
		return 0
	}
	return p.cmd.Process.Pid
}

func (p *running) log() string {
	body, err := os.ReadFile(p.logPath)
	if err != nil {
		return ""
	}
	return string(body)
}

func (p *running) alive() bool {
	if p.cmd.Process == nil || p.cmd.ProcessState != nil {
		return false
	}
	return procAlive(p.cmd.Process.Pid)
}

func (p *running) wait(timeout time.Duration) (stopped, error) {
	done := make(chan error, 1)
	go func() { done <- p.cmd.Wait() }()
	select {
	case err := <-done:
		_ = p.pipeW.Close()
		return exitOf(err, p.cmd), nil
	case <-time.After(timeout):
		return stopped{}, fmt.Errorf("still running after %s\n%s", timeout, p.log())
	}
}

func (p *running) stop(grace time.Duration) stopped {
	if !p.alive() {
		info, _ := p.wait(2 * time.Second)
		info.AlreadyExited = true
		return info
	}
	sigtermAt := time.Now()
	_ = p.signal(syscall.SIGTERM)
	deadline := time.Now().Add(grace)
	for time.Now().Before(deadline) && p.alive() {
		time.Sleep(20 * time.Millisecond)
	}
	killed := false
	if p.alive() {
		killed = true
		_ = p.signal(syscall.SIGKILL)
	}
	info, err := p.wait(10 * time.Second)
	if err != nil {
		p.rig.t.Fatal(err)
	}
	info.SigtermAt = sigtermAt
	info.Drain = info.ExitAt.Sub(sigtermAt)
	info.KilledAfterGrace = killed
	return info
}

func exitOf(err error, cmd *exec.Cmd) stopped {
	info := stopped{ExitAt: time.Now(), Code: 0}
	if cmd.ProcessState != nil {
		info.Code = cmd.ProcessState.ExitCode()
		if status, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); ok && status.Signaled() {
			info.Signal = status.Signal()
			info.Code = -int(status.Signal())
		}
	}
	if err == nil {
		return info
	}
	if exit, ok := err.(*exec.ExitError); ok {
		info.Code = exit.ExitCode()
		if status, ok := exit.Sys().(syscall.WaitStatus); ok && status.Signaled() {
			info.Signal = status.Signal()
			info.Code = -int(status.Signal())
		}
		return info
	}
	info.Code = 1
	return info
}

func (p *running) waitReady() {
	p.rig.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		text := p.log()
		if strings.Contains(text, "worker process started") && (strings.Contains(text, "Worker ") || strings.Contains(text, "running actor")) {
			return
		}
		if strings.Contains(text, "failed at startup") || strings.Contains(text, "Error:") {
			p.rig.t.Fatalf("supervisor failed before ready\n%s", text)
		}
		if !p.alive() && p.cmd.ProcessState == nil {
			_, _ = p.wait(time.Second)
		}
		if p.cmd.ProcessState != nil {
			p.rig.t.Fatalf("supervisor exited before ready\n%s", p.log())
		}
		time.Sleep(50 * time.Millisecond)
	}
	p.rig.t.Fatalf("worker was not ready\n%s", p.log())
}

func (g *rig) enqueue(task, payload string) string {
	g.t.Helper()
	return g.enqueueArgs(task, payload, nil)
}

func (g *rig) enqueueArgs(task, payload string, extra []string) string {
	g.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	args := []string{"enqueue", "--queue", g.queue, "--task", task, "--payload", payload}
	args = append(args, extra...)
	cmd := exec.CommandContext(ctx, g.worker, args...)
	cmd.Env = g.env(nil)
	out, err := cmd.CombinedOutput()
	if err != nil {
		g.t.Fatalf("enqueue %s: %v\n%s", task, err, out)
	}
	return strings.TrimSpace(string(out))
}

func (g *rig) info() map[string]any {
	g.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, g.worker, "info", "--app", "e2eapp:create", "--factory", "--all", "--queue", g.queue, "--json")
	cmd.Env = g.env(nil)
	out, err := cmd.CombinedOutput()
	if err != nil {
		g.t.Fatalf("info: %v\n%s", err, out)
	}
	var snap map[string]any
	if err := json.Unmarshal(out, &snap); err != nil {
		g.t.Fatalf("info json: %v\n%s", err, out)
	}
	return snap
}

func (g *rig) admin() map[string]any {
	g.t.Helper()
	python := filepath.Join(filepath.Dir(g.worker), "python")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, python, filepath.Join(g.appDir, "admin_dump.py"))
	env := g.env(nil)
	env = append(env, "E2E_QUEUE="+g.queue)
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err != nil {
		g.t.Fatalf("admin: %v\n%s", err, out)
	}
	var snap map[string]any
	if err := json.Unmarshal(out, &snap); err != nil {
		g.t.Fatalf("admin json: %v\n%s", err, out)
	}
	return snap
}

func (g *rig) member(host string, pid int) string {
	return host + "." + strconv.Itoa(pid)
}

func (g *rig) supervisorKey(host string, pid int) string {
	return "simple_q:supervisor:" + g.member(host, pid)
}

func (p *running) waitHash(timeout time.Duration) map[string]string {
	return p.rig.waitHash(p.host, p.pid(), timeout)
}

func (g *rig) waitHash(host string, pid int, timeout time.Duration) map[string]string {
	g.t.Helper()
	if timeout > waitCap {
		timeout = waitCap
	}
	deadline := time.Now().Add(timeout)
	key := g.supervisorKey(host, pid)
	var last map[string]string
	for time.Now().Before(deadline) {
		got, err := g.rdb.HGetAll(context.Background(), key).Result()
		if err == nil && len(got) > 0 {
			return got
		}
		last = got
		time.Sleep(50 * time.Millisecond)
	}
	g.t.Fatalf("no supervisor hash %s last=%v", key, last)
	return nil
}

func (p *running) waitChild(timeout time.Duration) (string, string) {
	return p.rig.waitChild(p.host, p.pid(), timeout)
}

func (g *rig) waitChild(host string, pid int, timeout time.Duration) (string, string) {
	g.t.Helper()
	deadline := time.Now().Add(min(timeout, waitCap))
	for time.Now().Before(deadline) {
		fields := g.hashNow(host, pid)
		for name, value := range fields {
			if strings.HasPrefix(name, "child:") {
				return name, value
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	g.t.Fatalf("no child field for %s pid %d\n%v", host, pid, g.hashNow(host, pid))
	return "", ""
}

func (p *running) hashNow() map[string]string {
	return p.rig.hashNow(p.host, p.pid())
}

func (g *rig) hashNow(host string, pid int) map[string]string {
	got, _ := g.rdb.HGetAll(context.Background(), g.supervisorKey(host, pid)).Result()
	return got
}

func (g *rig) waitValue(key, want string, timeout time.Duration) string {
	g.t.Helper()
	deadline := time.Now().Add(min(timeout, waitCap))
	var last string
	for time.Now().Before(deadline) {
		got, err := g.rdb.Get(context.Background(), key).Result()
		if err == nil && (want == "" || got == want || strings.Contains(got, want)) {
			return got
		}
		if err == nil {
			last = got
		}
		time.Sleep(50 * time.Millisecond)
	}
	g.t.Fatalf("key %s want %q last %q", key, want, last)
	return ""
}

func (g *rig) waitHashField(hash, field, want string, timeout time.Duration) string {
	g.t.Helper()
	deadline := time.Now().Add(min(timeout, waitCap))
	for time.Now().Before(deadline) {
		got, err := g.rdb.HGet(context.Background(), hash, field).Result()
		if err == nil && (want == "" || got == want || strings.Contains(got, want)) {
			return got
		}
		time.Sleep(50 * time.Millisecond)
	}
	g.t.Fatalf("hash %s field %s never became %q", hash, field, want)
	return ""
}

func (p *running) ttl() time.Duration {
	p.rig.t.Helper()
	got, err := p.rig.rdb.TTL(context.Background(), p.rig.supervisorKey(p.host, p.pid())).Result()
	if err != nil {
		p.rig.t.Fatal(err)
	}
	return got
}

func (p *running) gone() {
	p.rig.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	key := p.rig.supervisorKey(p.host, p.pid())
	for time.Now().Before(deadline) {
		n, err := p.rig.rdb.Exists(context.Background(), key).Result()
		if err == nil && n == 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	p.rig.t.Fatalf("supervisor hash %s still present: %v", key, p.hashNow())
}

func measure(t *testing.T, scenario string, fields map[string]any) {
	t.Helper()
	body, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("E2E_MEASURE %s %s", scenario, body)
	if path := os.Getenv("E2E_MEASURE_PATH"); path != "" {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err == nil {
			_, _ = fmt.Fprintf(f, "%s %s\n", scenario, body)
			_ = f.Close()
		}
	}
}

func childPIDs(fields map[string]string) []int {
	var pids []int
	for name := range fields {
		if !strings.HasPrefix(name, "child:") {
			continue
		}
		pid, err := strconv.Atoi(strings.TrimPrefix(name, "child:"))
		if err == nil {
			pids = append(pids, pid)
		}
	}
	return pids
}

func jsonKeys(value any) []string {
	obj, ok := value.(map[string]any)
	if !ok {
		return nil
	}
	keys := make([]string, 0, len(obj))
	for key := range obj {
		keys = append(keys, key)
	}
	return keys
}

func findSupervisor(snap map[string]any, host string) map[string]any {
	raw, _ := snap["supervisors"].([]any)
	for _, item := range raw {
		obj, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if obj["host"] == host {
			return obj
		}
	}
	return nil
}

func procAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	// kill(pid, 0) is true for a zombie. The supervisor has already exited;
	// the test parent just has not reaped it yet.
	body, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return false
	}
	text := string(body)
	end := strings.LastIndex(text, ")")
	if end < 0 || end+2 >= len(text) {
		return false
	}
	state := text[end+2]
	return state != 'Z' && state != 'X'
}
