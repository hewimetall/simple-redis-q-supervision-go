//go:build linux

package linuxfd

import (
	"fmt"
	"os"
	"testing"

	"golang.org/x/sys/unix"
)

func TestDigitsAreSealedAndBusySkipsNonZero(t *testing.T) {
	digits, err := OpenDigits(3)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = digits.Close() })
	seals, err := unix.FcntlInt(uintptr(digits.File().Fd()), unix.F_GET_SEALS, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := unix.F_SEAL_SHRINK | unix.F_SEAL_GROW | unix.F_SEAL_SEAL
	if seals&want != want {
		t.Fatalf("seals %#x", seals)
	}
	if seals&unix.F_SEAL_WRITE != 0 {
		t.Fatal("write must stay unsealed")
	}
	if digits.Busy(0) {
		t.Fatal("fresh slot is free")
	}
	digits.Store(1, 2)
	if !digits.Busy(1) || digits.Busy(0) {
		t.Fatal("busy is per slot")
	}
	digits.Reset(1)
	if digits.Busy(1) {
		t.Fatal("reset clears the digit")
	}
	if digits.Busy(9) {
		t.Fatal("out of range")
	}
}

func TestPidfdOpensSelf(t *testing.T) {
	file, err := OpenSelf()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	target, err := os.Readlink(fmt.Sprintf("/proc/self/fd/%d", file.Fd()))
	if err != nil || target != "anon_inode:[pidfd]" {
		t.Fatalf("pidfd link %q %v", target, err)
	}
}

func TestSelfRSS(t *testing.T) {
	rss, ok := Resident(uint32(os.Getpid()))
	if !ok || rss == 0 {
		t.Fatalf("rss %d %v", rss, ok)
	}
}
