//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"syscall"

	"github.com/alecthomas/kong"

	"github.com/hewimetall/simple-redis-q-supervision-go/internal/config"
	"github.com/hewimetall/simple-redis-q-supervision-go/internal/host"
	"github.com/hewimetall/simple-redis-q-supervision-go/internal/policy"
	"github.com/hewimetall/simple-redis-q-supervision-go/internal/supervisor"
	"github.com/hewimetall/simple-redis-q-supervision-go/internal/version"
)

type cli struct {
	Version kong.VersionFlag `short:"V" name:"version" help:"Print version information."`
	Worker  workerCmd        `cmd:"" help:"Supervise worker processes."`
}

type workerCmd struct {
	App             string  `name:"app" env:"SIMPLE_Q_APP" required:"" help:"Application passed through to the child."`
	Factory         bool    `name:"factory" help:"Pass --factory through to the child."`
	Queues          string  `name:"queues" default:"default" help:"Comma-separated queue names."`
	Processes       uint32  `name:"processes" default:"1" help:"Worker processes."`
	Concurrency     uint64  `name:"concurrency" default:"1" help:"Tasks in flight in one child."`
	MaxTasks        uint64  `name:"max-tasks-per-process" default:"500" help:"Tasks a child runs before it exits."`
	ChildMemorySoft *string `name:"child-memory-soft" help:"Soft RSS limit, for example 512M."`
	ChildMemoryHard *string `name:"child-memory-hard" help:"Hard RSS limit, for example 1G."`
	Child           bool    `name:"child" hidden:"" help:"Run as a child. This binary hands that off."`
}

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, nil)))
	if len(os.Args) > 1 && passthrough(os.Args[1:]) {
		if err := execWorker(os.Args[1:]); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %s\n", err)
			os.Exit(1)
		}
		return
	}
	var command cli
	parser := kong.Must(&command,
		kong.Name("agent-worker-supervisor"),
		kong.Description("Parent supervisor. The child stays the Rust agent-worker binary."),
		kong.Vars{"version": version.Pair},
	)
	ctx, err := parser.Parse(os.Args[1:])
	parser.FatalIfErrorf(err)
	err = ctx.Run()
	var memory *policy.ChildMemoryConfigError
	if errors.As(err, &memory) {
		slog.Error(memory.Error())
		os.Exit(3)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %s\n", err)
		os.Exit(1)
	}
}

func (w *workerCmd) Run() error {
	if w.Child {
		return execWorker(os.Args[1:])
	}
	parent, err := config.Load(w.ChildMemorySoft, w.ChildMemoryHard)
	if err != nil {
		return err
	}
	bin, err := supervisor.DefaultWorkerBin()
	if err != nil {
		return err
	}
	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	return supervisor.Run(runCtx, supervisor.Options{
		App:         w.App,
		Factory:     config.FactoryEnabled(w.Factory),
		Queues:      splitQueues(w.Queues),
		Processes:   w.Processes,
		Concurrency: w.Concurrency,
		MaxTasks:    w.MaxTasks,
		Limits:      parent.Limits,
		SoftRatio:   parent.MemorySoftRatio,
		HardRatio:   parent.MemoryHardRatio,
		RedisURL:    parent.RedisURL,
		Heartbeat:   parent.HeartbeatSecs,
		Missed:      parent.MissedHeartbeats,
		WorkerBin:   bin,
		Host:        host.Name(),
		Version:     version.Pair,
	})
}

func passthrough(args []string) bool {
	for _, arg := range args {
		if arg == "--child" {
			return true
		}
	}
	if len(args) == 0 {
		return false
	}
	switch args[0] {
	case "worker", "help", "--help", "-h", "--version", "-V", "version":
		return false
	default:
		return true
	}
}

func execWorker(args []string) error {
	bin, err := supervisor.DefaultWorkerBin()
	if err != nil {
		return err
	}
	argv := append([]string{bin}, args...)
	if err := syscall.Exec(bin, argv, supervisor.PythonLibraryEnv(os.Environ(), bin)); err != nil {
		return fmt.Errorf("exec %s: %w", bin, err)
	}
	return nil
}

func splitQueues(raw string) []string {
	if raw == "" {
		return []string{""}
	}
	return strings.Split(raw, ",")
}
