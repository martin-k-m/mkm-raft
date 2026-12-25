//go:build !windows

package storage

import "os"

// rename is durable only after SyncDir.
func rename(oldName, newName string) error { return os.Rename(oldName, newName) }
