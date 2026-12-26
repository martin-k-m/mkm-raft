//go:build !windows && !linux && !darwin && !freebsd && !netbsd && !openbsd && !dragonfly && !illumos

package storage

import "os"

// lock does nothing here: the syscall package has no Flock on these systems.
// A second node on the same data directory is not refused.
func lock(f *os.File) error { return nil }
