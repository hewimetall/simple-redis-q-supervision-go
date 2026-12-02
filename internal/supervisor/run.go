//go:build linux

package supervisor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/errgroup"

	"github.com/hewimetall/simple-redis-q-supervision-go/internal/linuxfd"
	"github.com/hewimetall/simple-redis-q-supervision-go/internal/policy"
	"github.com/hewimetall/simple-redis-q-supervision-go/internal/record"
	"github.com/hewimetall/simple-redis-q-supervision-go/internal/slots"
	"github.com/hewimetall/simple-redis-q-supervision-go/internal/version"
)

// Run supervises worker slots. It does not take messages.
//
// The Go runtime reaps children through its own SIGCHLD handler; os/exec.Wait
// is the only wait. This process does not call signal.Notify or signal.Ignore
// on SIGCHLD. Doing either steals the status os/exec needs.
func Run(ctx context.Context, opts Options) error {
	if opts.Processes == 0 {
		return errors.New("--processes must be greater than zero")
	}
	if opts.Concurrency == 0 {
		return errors.New("--concurrency must be greater than zero")
	}
	if opts.MaxTasks == 0 {
		return errors.New("--max-tasks-per-process must be greater than zero")
	}
	for _, queue := range opts.Queues {
		if err := policy.QueueName(queue); err != nil {
			return err
		}
	}
	if opts.Version == "" {
		opts.Version = version.Pair
	}
	if opts.Host == "" {
		return errors.New("supervisor host is empty")
	}
	if opts.WorkerBin == "" {
		return errors.New("AGENT_WORKER_BIN is required")
	}

	signals := make(chan os.Signal, 1)
	notify(signals)
	defer stopNotify(signals)
	if ctx.Err() != nil || pending(signals) {
		slog.Info("stop signal received before workers started")
		return nil
	}

	pidfd, err := linuxfd.OpenSelf()
	if err != nil {
		return err
	}
	defer func() { _ = pidfd.Close() }()

	prom := PromDir()
	if err := os.MkdirAll(prom, 0o755); err != nil {
		return fmt.Errorf("failed to create the metrics directory: %w", err)
	}
	if _, err := slots.WipeDB(prom); err != nil {
		return fmt.Errorf("failed to clear the metrics directory: %w", err)
	}
	metricsFile := &memoryFile{dir: prom}
	metricsFile.rewrite()
	logLimits(opts.Limits)
	warnHardBudget(opts.Processes, opts.Limits.Hard)

	metrics := MetricsCommand(opts.WorkerBin, prom)
	if err := metrics.Start(); err != nil {
		return fmt.Errorf("failed to spawn the metrics process: %w", err)
	}
	defer stopCommand(metrics)

	digits, err := linuxfd.OpenDigits(opts.Processes)
	if err != nil {
		return err
	}
	defer func() { _ = digits.Close() }()

	if ctx.Err() != nil || pending(signals) {
		slog.Info("stop signal received before workers started")
		return nil
	}

	stop := make(chan struct{})
	var once sync.Once
	requestStop := func() { once.Do(func() { close(stop) }) }

	roster := newRoster()
	// heartDone is not the drain signal. Rust keeps publishing until every
	// slot has returned, then forgets the record. Closing this on SIGTERM
	// would hide draining:shutdown and drop the supervisor from info while
	// children are still finishing a task.
	heartDone := make(chan struct{})
	var stopHeartOnce sync.Once
	stopHeart := func() { stopHeartOnce.Do(func() { close(heartDone) }) }
	var heartStop sync.WaitGroup
	heartStop.Add(1)
	go func() {
		defer heartStop.Done()
		heartbeat(heartDone, opts, roster)
	}()
	defer func() {
		stopHeart()
		heartStop.Wait()
		retire(opts)
	}()

	live := &livePIDs{slots: map[uint32]uint32{}}
	pressure := &pressure{drained: map[uint32]struct{}{}}
	var spawnMu sync.Mutex

	var watcher sync.WaitGroup
	watcher.Add(1)
	go func() {
		defer watcher.Done()
		watchSignals(ctx, signals, stop, requestStop, live, pressure, opts, metricsFile, roster, digits)
	}()

	var group errgroup.Group
	for index := uint32(0); index < opts.Processes; index++ {
		slot := index
		group.Go(func() (err error) {
			defer func() {
				if recovered := recover(); recovered != nil {
					err = fmt.Errorf("supervisor slot panicked: %v", recovered)
				}
				if err != nil {
					slog.Error("stopping supervisor", "error", err)
					requestStop()
				}
			}()
			return superviseSlot(slotCtx{
				index:       slot,
				opts:        opts,
				prom:        prom,
				stop:        stop,
				requestStop: requestStop,
				roster:      roster,
				live:        live,
				digits:      digits,
				pidfd:       pidfd,
				spawnMu:     &spawnMu,
			})
		})
	}

	err = group.Wait()
	requestStop()
	watcher.Wait()
	return err
}

// testSpawnErr injects a fork failure for one slot. Production leaves it nil.
var testSpawnErr func(slot uint32) error

type slotCtx struct {
	index       uint32
	opts        Options
	prom        string
	stop        <-chan struct{}
	requestStop func()
	roster      *Roster
	live        *livePIDs
	digits      *linuxfd.Digits
	pidfd       *os.File
	spawnMu     *sync.Mutex
}

func superviseSlot(slot slotCtx) error {
	backoff := time.Second
	first := true
	window := slot.opts.startupWindow()
	for {
		if stopped(slot.stop) {
			return nil
		}
		if _, err := slots.ResetGauges(slot.prom, slot.index); err != nil {
			return fmt.Errorf("failed to reset slot gauges: %w", err)
		}
		slot.digits.Reset(slot.index)
		if testSpawnErr != nil {
			if err := testSpawnErr(slot.index); err != nil {
				return fmt.Errorf("failed to spawn a worker process: %w", err)
			}
		}
		cmd := ChildCommand(ChildSpec{
			Bin:         slot.opts.WorkerBin,
			App:         slot.opts.App,
			Factory:     slot.opts.Factory,
			Queues:      slot.opts.Queues,
			Concurrency: slot.opts.Concurrency,
			MaxTasks:    slot.opts.MaxTasks,
			Slot:        slot.index,
			PromDir:     slot.prom,
			SlotFD:      slot.digits.File(),
			Pidfd:       slot.pidfd,
		})
		slot.spawnMu.Lock()
		err := cmd.Start()
		slot.spawnMu.Unlock()
		if err != nil {
			return fmt.Errorf("failed to spawn a worker process: %w", err)
		}
		startedAt := time.Now()
		pid := uint32(cmd.Process.Pid)
		slog.Info("worker process started", "index", slot.index, "pid", pid)
		slot.roster.Start(slot.index, pid)
		slot.live.add(slot.index, pid)

		waitErr := make(chan error, 1)
		go func() { waitErr <- cmd.Wait() }()
		var exited error
		select {
		case <-slot.stop:
			if signalChild(pid, syscall.SIGUSR1) {
				slot.roster.Signal(pid, record.Usr1("shutdown"))
			}
			exited = <-waitErr
			code, term := exitParts(exited)
			slot.roster.Finish(pid, code, term)
			slot.live.remove(slot.index)
			return nil
		case exited = <-waitErr:
		}
		code, term := exitParts(exited)
		slot.roster.Finish(pid, code, term)
		slot.live.remove(slot.index)
		if stopped(slot.stop) {
			return nil
		}
		if exited != nil && !isExit(exited) {
			return fmt.Errorf("failed to wait for the worker process: %w", exited)
		}
		success, exitCode := waitClass(exited)
		switch policy.ClassifyChildExit(success, exitCode) {
		case policy.Recycle:
			slog.Info("worker process recycled", "index", slot.index, "pid", pid)
			first = false
			backoff = time.Second
		case policy.Fatal:
			slog.Error("tracing configuration is invalid", "index", slot.index, "pid", pid)
			slot.requestStop()
			return errors.New("tracing configuration is invalid")
		default:
			lived := time.Since(startedAt)
			if first && window > 0 && lived < window {
				slog.Error("worker process failed at startup", "index", slot.index, "pid", pid, "status", exited, "lifetime", lived)
				slot.requestStop()
				return errors.New("worker process failed at startup")
			}
			first = false
			slog.Warn("worker process exited", "index", slot.index, "pid", pid, "status", exited)
			if !sleepOrStop(slot.stop, backoff) {
				return nil
			}
			backoff = time.Duration(policy.NextBackoff(int(backoff/time.Second))) * time.Second
		}
	}
}

func watchSignals(
	ctx context.Context,
	signals <-chan os.Signal,
	stop <-chan struct{},
	requestStop func(),
	live *livePIDs,
	pressure *pressure,
	opts Options,
	metrics *memoryFile,
	roster *Roster,
	digits *linuxfd.Digits,
) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ctx.Done():
			slog.Info("stop requested; draining child processes")
			requestStop()
			return
		case sig := <-signals:
			if sig == syscall.SIGINT {
				slog.Info("SIGINT received; draining child processes")
			} else {
				slog.Info("SIGTERM received; draining child processes")
			}
			requestStop()
			return
		case <-ticker.C:
			applyPressure(live, pressure, opts, metrics, roster, digits)
		}
	}
}

type livePIDs struct {
	mu    sync.Mutex
	slots map[uint32]uint32
}

func (l *livePIDs) add(slot, pid uint32) {
	l.mu.Lock()
	l.slots[slot] = pid
	l.mu.Unlock()
}

func (l *livePIDs) remove(slot uint32) {
	l.mu.Lock()
	delete(l.slots, slot)
	l.mu.Unlock()
}

func (l *livePIDs) copy() []struct{ slot, pid uint32 } {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]struct{ slot, pid uint32 }, 0, len(l.slots))
	for slot, pid := range l.slots {
		out = append(out, struct{ slot, pid uint32 }{slot, pid})
	}
	return out
}

type pressure struct {
	drained map[uint32]struct{}
}

func applyPressure(live *livePIDs, state *pressure, opts Options, metrics *memoryFile, roster *Roster, digits *linuxfd.Digits) {
	pairs := live.copy()
	pids := make([]uint32, 0, len(pairs))
	busy := make([]uint32, 0)
	for _, pair := range pairs {
		pids = append(pids, pair.pid)
		if digits.Busy(pair.slot) {
			busy = append(busy, pair.pid)
		}
	}
	alive := map[uint32]struct{}{}
	for _, pid := range pids {
		alive[pid] = struct{}{}
	}
	for pid := range state.drained {
		if _, ok := alive[pid]; !ok {
			delete(state.drained, pid)
		}
	}
	children := make([]policy.ChildRSS, 0, len(pids))
	for _, pid := range pids {
		rss, ok := linuxfd.Resident(pid)
		if !ok {
			continue
		}
		children = append(children, policy.ChildRSS{PID: pid, RSS: rss})
		roster.SetRSS(pid, rss)
	}
	already := make([]uint32, 0, len(state.drained))
	for pid := range state.drained {
		already = append(already, pid)
	}
	var occupied, limit *uint64
	if usage, max, ok := linuxfd.ContainerMemory(); ok {
		occupied = &usage
		limit = &max
	}
	planned := policy.PlanMemorySignals(children, opts.Limits.Soft, opts.Limits.Hard, occupied, limit, opts.SoftRatio, opts.HardRatio, already, busy)
	for _, signal := range planned {
		rss := rssOf(children, signal.PID)
		if signal.Kill {
			switch signal.Cause {
			case policy.KillMemoryHard:
				slog.Error("killing child", "reason", "memory hard", "pid", signal.PID, "rss", rss)
			default:
				slog.Error("container memory crossed the hard threshold; killing the largest child",
					"pid", signal.PID, "rss", rss, "usage", deref(occupied), "limit", deref(limit))
			}
			if signalChild(signal.PID, syscall.SIGKILL) {
				metrics.kill()
				roster.Signal(signal.PID, record.Kill(string(signal.Cause)))
			}
			continue
		}
		if _, ok := state.drained[signal.PID]; ok {
			continue
		}
		switch signal.Drain {
		case policy.DrainMemorySoft:
			slog.Warn("draining child", "reason", "memory soft", "pid", signal.PID, "rss", rss)
		case policy.DrainMemoryRatio:
			usage, cap := deref(occupied), deref(limit)
			if policy.MemoryActionOf(usage, cap, opts.SoftRatio, opts.HardRatio) == policy.MemoryKill {
				slog.Warn("container memory crossed the hard threshold but no child owns it; draining the largest child",
					"pid", signal.PID, "rss", rss, "usage", usage, "limit", cap)
			} else {
				slog.Warn("container memory crossed the soft threshold; draining the largest child",
					"pid", signal.PID, "rss", rss, "usage", usage, "limit", cap)
			}
		}
		if signalChild(signal.PID, syscall.SIGUSR1) {
			state.drained[signal.PID] = struct{}{}
			metrics.drain()
			roster.Signal(signal.PID, record.Usr1(string(signal.Drain)))
		}
	}
}

func rssOf(children []policy.ChildRSS, pid uint32) uint64 {
	for _, child := range children {
		if child.PID == pid {
			return child.RSS
		}
	}
	return 0
}

func deref(value *uint64) uint64 {
	if value == nil {
		return 0
	}
	return *value
}

type memoryFile struct {
	mu     sync.Mutex
	drains uint64
	kills  uint64
	dir    string
}

func (m *memoryFile) drain() {
	m.mu.Lock()
	m.drains++
	m.mu.Unlock()
	m.rewrite()
}

func (m *memoryFile) kill() {
	m.mu.Lock()
	m.kills++
	m.mu.Unlock()
	m.rewrite()
}

func (m *memoryFile) rewrite() {
	m.mu.Lock()
	drains, kills := m.drains, m.kills
	dir := m.dir
	m.mu.Unlock()
	body := policy.ChildMemoryProm(drains, kills)
	tmp := dir + "/simple_q_child_memory.prom.tmp"
	path := dir + "/simple_q_child_memory.prom"
	if err := os.WriteFile(tmp, []byte(body), 0o644); err != nil {
		slog.Warn("failed to write simple_q_child_memory.prom", "error", err)
		return
	}
	if err := os.Rename(tmp, path); err != nil {
		slog.Warn("failed to write simple_q_child_memory.prom", "error", err)
	}
}

func heartbeat(done <-chan struct{}, opts Options, roster *Roster) {
	period := time.Duration(opts.Heartbeat) * time.Second
	if period < time.Second {
		period = time.Second
	}
	ticker := time.NewTicker(period)
	defer ticker.Stop()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-done
		cancel()
	}()
	var client *redis.Client
	defer func() {
		if client != nil {
			_ = client.Close()
		}
	}()
	var started uint64
	for {
		if stopped(done) {
			return
		}
		if client == nil {
			dialed, err := record.Dial(opts.RedisURL)
			if err != nil {
				slog.Warn("supervisor redis connect failed", "error", err)
			} else {
				client = dialed
			}
		}
		if client != nil {
			if err := publishOnce(ctx, client, opts, roster, &started); err != nil {
				if stopped(done) {
					return
				}
				slog.Warn("supervisor heartbeat failed", "error", err)
				_ = client.Close()
				client = nil
			}
		}
		select {
		case <-done:
			return
		case <-ticker.C:
		}
	}
}

func publishOnce(ctx context.Context, client *redis.Client, opts Options, roster *Roster, started *uint64) error {
	now, err := record.Seconds(ctx, client)
	if err != nil {
		return err
	}
	if *started == 0 {
		*started = now
	}
	children, counters := roster.Snapshot(now, record.TTL(opts.Heartbeat, opts.Missed))
	var current, limit *uint64
	if usage, max, ok := linuxfd.ContainerMemory(); ok {
		current = &usage
		limit = &max
	}
	body := record.SupervisorRecord{
		Host:          opts.Host,
		PID:           uint32(os.Getpid()),
		StartedAt:     *started,
		Version:       opts.Version,
		Queues:        opts.Queues,
		Processes:     opts.Processes,
		Concurrency:   opts.Concurrency,
		MaxTasks:      opts.MaxTasks,
		ChildSoft:     opts.Limits.Soft,
		ChildHard:     opts.Limits.Hard,
		CgroupCurrent: current,
		CgroupMax:     limit,
		Recycled:      counters.Recycled,
		Drains:        counters.Drains,
		Kills:         counters.Kills,
		Restarts:      counters.Restarts,
		Children:      children,
	}
	return record.Publish(ctx, client, opts.Heartbeat, opts.Missed, body)
}

func retire(opts Options) {
	client, err := record.Dial(opts.RedisURL)
	if err != nil {
		slog.Warn("failed to remove the supervisor record", "error", err)
		return
	}
	defer func() { _ = client.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := record.Forget(ctx, client, opts.Host, uint32(os.Getpid())); err != nil {
		slog.Warn("failed to remove the supervisor record", "error", err)
	}
}

func notify(ch chan<- os.Signal) {
	signal.Notify(ch, syscall.SIGTERM, syscall.SIGINT)
}

func stopNotify(ch chan<- os.Signal) {
	signal.Stop(ch)
}

func logLimits(limits policy.Limits) {
	slog.Info("effective child memory limits", "soft_bytes", limitLabel(limits.Soft), "hard_bytes", limitLabel(limits.Hard))
}

func limitLabel(value *uint64) string {
	if value == nil {
		return "unset"
	}
	return fmt.Sprintf("%d", *value)
}

func warnHardBudget(processes uint32, hard *uint64) {
	if hard == nil {
		return
	}
	memoryMax, ok := linuxfd.FiniteMemoryMax()
	if !ok {
		return
	}
	if policy.HardBudgetExceeds(processes, *hard, memoryMax) {
		slog.Warn("processes times the hard child limit is greater than cgroup memory.max",
			"processes", processes, "hard_bytes", *hard, "memory_max", memoryMax)
	}
}

func signalChild(pid uint32, signal syscall.Signal) bool {
	err := syscall.Kill(int(pid), signal)
	if err != nil {
		slog.Warn("failed to signal the worker process", "pid", pid, "signal", int(signal))
		return false
	}
	return true
}

func exitParts(err error) (code, term *int32) {
	if err == nil {
		zero := int32(0)
		return &zero, nil
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		return nil, nil
	}
	status, ok := exitErr.Sys().(syscall.WaitStatus)
	if !ok {
		value := int32(exitErr.ExitCode())
		return &value, nil
	}
	if status.Signaled() {
		value := int32(status.Signal())
		return nil, &value
	}
	value := int32(status.ExitStatus())
	return &value, nil
}

func waitClass(err error) (bool, *int32) {
	if err == nil {
		zero := int32(0)
		return true, &zero
	}
	code, term := exitParts(err)
	if term != nil {
		return false, nil
	}
	return false, code
}

func isExit(err error) bool {
	var exitErr *exec.ExitError
	return errors.As(err, &exitErr)
}

func stopped(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func pending(signals <-chan os.Signal) bool {
	select {
	case <-signals:
		return true
	default:
		return false
	}
}

func sleepOrStop(stop <-chan struct{}, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-stop:
		return false
	case <-timer.C:
		return true
	}
}

func stopCommand(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
}
