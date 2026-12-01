//go:build linux

package linuxfd

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// OpenSelf opens one pidfd for this process. A kernel where pidfd_open fails
// does not start workers. There is no /proc or numeric-pid fallback.
func OpenSelf() (*os.File, error) {
	fd, err := unix.PidfdOpen(os.Getpid(), unix.PIDFD_NONBLOCK)
	if err != nil {
		if err != unix.EINVAL {
			return nil, pidfdErr(err)
		}
		fd, err = unix.PidfdOpen(os.Getpid(), 0)
		if err != nil {
			return nil, pidfdErr(err)
		}
		if err := unix.SetNonblock(fd, true); err != nil {
			_ = unix.Close(fd)
			return nil, pidfdErr(err)
		}
	}
	return os.NewFile(uintptr(fd), "parent-pidfd"), nil
}

func pidfdErr(err error) error {
	return fmt.Errorf("pidfd_open of this supervisor failed (%s); this kernel cannot report supervisor exit, and there is no /proc or numeric-pid fallback", err)
}
