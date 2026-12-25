package storage

import (
	"os"
	"syscall"
	"unsafe"
)

const (
	moveFileReplaceExisting = 0x1
	moveFileWriteThrough    = 0x8
)

var procMoveFileEx = syscall.NewLazyDLL("kernel32.dll").NewProc("MoveFileExW")

// rename is os.Rename plus MOVEFILE_WRITE_THROUGH, which "does not return until
// the file is actually moved on the disk". SyncDir can do nothing on Windows,
// so without it a power cut could bring the old file back.
func rename(oldName, newName string) error {
	if err := moveFileEx(oldName, newName, moveFileReplaceExisting|moveFileWriteThrough); err != nil {
		return &os.LinkError{Op: "rename", Old: oldName, New: newName, Err: err}
	}
	return nil
}

// moveFileEx is a variable so that a test can see the flags.
var moveFileEx = func(oldName, newName string, flags uint32) error {
	from, err := syscall.UTF16PtrFromString(oldName)
	if err != nil {
		return err
	}
	to, err := syscall.UTF16PtrFromString(newName)
	if err != nil {
		return err
	}
	ok, _, err := procMoveFileEx.Call(uintptr(unsafe.Pointer(from)), uintptr(unsafe.Pointer(to)), uintptr(flags))
	if ok == 0 {
		return err
	}
	return nil
}
