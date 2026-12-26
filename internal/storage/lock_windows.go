package storage

import (
	"os"
	"syscall"
	"unsafe"
)

const (
	lockFileFailImmediately = 0x1
	lockFileExclusiveLock   = 0x2
)

var procLockFileEx = syscall.NewLazyDLL("kernel32.dll").NewProc("LockFileEx")

// lock fails at once if anyone else holds f. The system releases the lock when f
// is closed or the process ends.
func lock(f *os.File) error {
	var at syscall.Overlapped // lock one byte, at offset 0
	ok, _, err := procLockFileEx.Call(f.Fd(), lockFileExclusiveLock|lockFileFailImmediately, 0, 1, 0, uintptr(unsafe.Pointer(&at)))
	if ok == 0 {
		return err
	}
	return nil
}
