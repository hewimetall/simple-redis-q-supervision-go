package supervisor

import (
	"sync"

	"github.com/hewimetall/simple-redis-q-supervision-go/internal/record"
)

// Roster is the set of children published on the supervisor heartbeat.
type Roster struct {
	mu       sync.Mutex
	children map[uint32]record.ChildTrack
	counters record.Counters
}

func newRoster() *Roster {
	return &Roster{children: map[uint32]record.ChildTrack{}}
}

func (r *Roster) Start(slot, pid uint32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.children[pid]; !ok {
		r.children[pid] = record.Start(slot)
	}
}

func (r *Roster) Signal(pid uint32, signal record.SentSignal) {
	r.mu.Lock()
	defer r.mu.Unlock()
	child, ok := r.children[pid]
	if !ok {
		return
	}
	child.ApplySignal(signal, &r.counters)
	r.children[pid] = child
}

func (r *Roster) Finish(pid uint32, code, term *int32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	child, ok := r.children[pid]
	if !ok {
		return
	}
	// ended_at 0 is filled from the next Redis TIME, so prune cannot drop the
	// row on the publish that first records the exit.
	child.ApplyExit(code, term, 0, &r.counters)
	r.children[pid] = child
}

func (r *Roster) SetRSS(pid uint32, rss uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	child, ok := r.children[pid]
	if !ok {
		return
	}
	value := rss
	child.RSS = &value
	r.children[pid] = child
}

func (r *Roster) Snapshot(now, retain uint64) ([]record.ChildRecord, record.Counters) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for pid, child := range r.children {
		record.StampClocks(&child, now)
		r.children[pid] = child
	}
	children := make([]record.ChildRecord, 0, len(r.children))
	for pid, child := range r.children {
		row := child.Record()
		row.PID = pid
		children = append(children, row)
	}
	children = record.PruneFinished(children, now, retain)
	keep := map[uint32]struct{}{}
	for _, child := range children {
		keep[child.PID] = struct{}{}
	}
	for pid := range r.children {
		if _, ok := keep[pid]; !ok {
			delete(r.children, pid)
		}
	}
	return children, r.counters
}
