//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly || illumos

package storage

import (
	"os"
	"syscall"
)

// lock fails at once if anyone else holds f. The system releases the lock when f
// is closed or the process ends.
func lock(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
}
