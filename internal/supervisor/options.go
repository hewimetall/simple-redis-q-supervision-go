package supervisor

import "github.com/hewimetall/simple-redis-q-supervision-go/internal/policy"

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
}
