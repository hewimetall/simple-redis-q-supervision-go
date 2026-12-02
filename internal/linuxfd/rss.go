//go:build linux

package linuxfd

import "github.com/prometheus/procfs"

// Resident is RSS from /proc/<pid>/stat via procfs.Stat().ResidentMemory.
func Resident(pid uint32) (uint64, bool) {
	proc, err := procfs.NewProc(int(pid))
	if err != nil {
		return 0, false
	}
	stat, err := proc.Stat()
	if err != nil {
		return 0, false
	}
	rss := stat.ResidentMemory()
	if rss < 0 {
		return 0, false
	}
	return uint64(rss), true
}
