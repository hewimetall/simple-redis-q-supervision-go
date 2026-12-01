//go:build linux

package linuxfd

import (
	"fmt"
	"os"
	"sync/atomic"
	"unsafe"

	"golang.org/x/sys/unix"
)

// Digits is one sealed memfd with an AtomicU32 per slot.
// The parent stores 0 before every spawn. A soft signal does not touch a non-zero slot.
type Digits struct {
	file *os.File
	mem  []byte
	base unsafe.Pointer
	n    uint32
}

// OpenDigits creates the anonymous page. Seals stop a child from shrinking or growing it.
// Write stays unsealed: both sides store the digit.
func OpenDigits(slots uint32) (*Digits, error) {
	page := os.Getpagesize()
	bytes := int(slots) * 4
	if bytes < 4 {
		bytes = 4
	}
	length := (bytes + page - 1) / page * page
	fd, err := unix.MemfdCreate("simple-q-slot", unix.MFD_CLOEXEC|unix.MFD_ALLOW_SEALING)
	if err != nil {
		return nil, fmt.Errorf("memfd_create failed: %w", err)
	}
	if err := unix.Ftruncate(fd, int64(length)); err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("ftruncate of the slot digit failed: %w", err)
	}
	mem, err := unix.Mmap(fd, 0, length, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	if err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("mmap of the slot digit failed: %w", err)
	}
	seals := unix.F_SEAL_SHRINK | unix.F_SEAL_GROW | unix.F_SEAL_SEAL
	if _, err := unix.FcntlInt(uintptr(fd), unix.F_ADD_SEALS, seals); err != nil {
		_ = unix.Munmap(mem)
		_ = unix.Close(fd)
		return nil, fmt.Errorf("sealing the slot digit failed: %w", err)
	}
	digits := &Digits{
		file: os.NewFile(uintptr(fd), "simple-q-slot"),
		mem:  mem,
		base: unsafe.Pointer(&mem[0]),
		n:    slots,
	}
	for slot := uint32(0); slot < slots; slot++ {
		digits.Reset(slot)
	}
	return digits, nil
}

// File is the descriptor inherited by children. os/exec gives it to the child as fd 3.
func (d *Digits) File() *os.File { return d.file }

// Reset stores 0 before the slot is spawned again, including after SIGKILL.
func (d *Digits) Reset(slot uint32) {
	if ptr, ok := d.cell(slot); ok {
		atomic.StoreUint32(ptr, 0)
	}
}

// Busy reports a non-zero delivery count. The soft signal skips that slot.
func (d *Digits) Busy(slot uint32) bool {
	ptr, ok := d.cell(slot)
	return ok && atomic.LoadUint32(ptr) != 0
}

// Store is the child side of the digit, used by tests.
func (d *Digits) Store(slot, value uint32) {
	if ptr, ok := d.cell(slot); ok {
		atomic.StoreUint32(ptr, value)
	}
}

// Close unmaps the page and closes the descriptor.
func (d *Digits) Close() error {
	if d.mem != nil {
		_ = unix.Munmap(d.mem)
		d.mem = nil
		d.base = nil
	}
	if d.file != nil {
		err := d.file.Close()
		d.file = nil
		return err
	}
	return nil
}

func (d *Digits) cell(slot uint32) (*uint32, bool) {
	if d.base == nil || slot >= d.n {
		return nil, false
	}
	ptr := (*uint32)(unsafe.Add(d.base, uintptr(slot)*4))
	if uintptr(unsafe.Pointer(ptr))%4 != 0 {
		return nil, false
	}
	return ptr, true
}
