package supervisor

import (
	"time"

	"github.com/hewimetall/simple-redis-q-supervision-go/internal/policy"
)

// defaultStartupWindow is how fast the first child of a slot may die
// before that death stops the supervisor. A missing libpython, a rejected
// app, and a bad SIMPLE_Q_* the parent does not parse all show up as an
// immediate non-zero exit. A child that stays up past the window, or that
// has already exited 0 once, uses the normal backoff.
const defaultStartupWindow = 5 * time.Second

// Options is the parent. The child remains the Rust agent-worker binary.
type Options struct {
	App         string
	Factory     bool
	Queues      []string
	Processes   uint32
	Concurrency uint64
	MaxTasks    uint64
	Limits      policy.Limits
	SoftRatio   float64
	HardRatio   float64
	RedisURL    string
	Heartbeat   uint64
	Missed      uint64
	WorkerBin   string
	Host        string
	Version     string
	// StartupWindow overrides defaultStartupWindow. Zero keeps the default.
	// A negative value never treats a fast exit as fatal.
	StartupWindow time.Duration
}

func (o Options) startupWindow() time.Duration {
	switch {
	case o.StartupWindow < 0:
		return 0
	case o.StartupWindow == 0:
		return defaultStartupWindow
	default:
		return o.StartupWindow
	}
}
