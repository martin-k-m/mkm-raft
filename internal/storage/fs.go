package storage

import (
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"time"
)

// File is the part of an open file that storage uses.
type File interface {
	io.Writer
	io.ReaderAt
	io.Seeker
	io.Closer
	Sync() error
	Truncate(size int64) error
	Size() (int64, error)
}

// FS is the disk underneath a Storage. Production code uses the operating
// system's (see Open). Tests substitute one that loses power partway through a
// write, which is the only way to reach the states between one durable step and
// the next on purpose.
type FS interface {
	// OpenFile takes the os.O_* flags. Files are created with mode 0600.
	OpenFile(name string, flag int) (File, error)
	// ReadFile returns an error satisfying os.IsNotExist for a missing file.
	ReadFile(name string) ([]byte, error)
	// Rename replaces newName. It is durable after SyncDir, or, where a directory
	// cannot be synced, when it returns.
	Rename(oldName, newName string) error
	// SyncDir makes the names in dir durable: files created or renamed there.
	SyncDir(dir string) error
}

type osFS struct{}

type osFile struct{ *os.File }

func (f osFile) Size() (int64, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

func (osFS) OpenFile(name string, flag int) (File, error) {
	f, err := os.OpenFile(name, flag, 0o600)
	if err != nil {
		return nil, err
	}
	return osFile{f}, nil
}

func (osFS) ReadFile(name string) ([]byte, error) { return os.ReadFile(name) }

func (osFS) Rename(oldName, newName string) error { return rename(oldName, newName) }

// SyncDir fsyncs a directory so that a file created or renamed inside it is
// durable. Windows cannot fsync a directory, so there it does nothing: rename
// asks for durability itself, and a created name has only what NTFS gives it.
// Anywhere else a failure is an error: the caller is about to rely on the name.
func (osFS) SyncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// MakeDir creates a data directory and any missing parents, durably. Without
// this a power cut could take a new data directory away with everything the
// node had fsynced inside it.
func MakeDir(dir string) error { return makeDir(dir, osFS{}.SyncDir) }

// makeDir syncs each directory's name before making anything inside it. So
// after a crash at any point only the deepest one that exists can be unsynced,
// and that is the one the next start syncs again.
func makeDir(dir string, sync func(string) error) error {
	dir = filepath.Clean(dir)
	parent := filepath.Dir(dir)
	if _, err := os.Stat(dir); os.IsNotExist(err) && parent != dir {
		if err := makeDir(parent, sync); err != nil {
			return err
		}
	}
	// Reports a dir that exists and is not a directory, and any other failure.
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	return sync(parent)
}

// timedFS remembers how long the slowest sync took. A node does nothing else
// while it syncs, so this is what separates a slow disk from a slow protocol.
type timedFS struct {
	FS
	slowest *atomic.Int64
}

func (t timedFS) OpenFile(name string, flag int) (File, error) {
	f, err := t.FS.OpenFile(name, flag)
	if err != nil {
		return nil, err
	}
	return timedFile{f, t}, nil
}

func (t timedFS) SyncDir(dir string) error {
	defer t.since(time.Now())
	return t.FS.SyncDir(dir)
}

func (t timedFS) since(start time.Time) {
	took := int64(time.Since(start))
	for old := t.slowest.Load(); took > old && !t.slowest.CompareAndSwap(old, took); old = t.slowest.Load() {
	}
}

type timedFile struct {
	File
	fs timedFS
}

func (f timedFile) Sync() error {
	defer f.fs.since(time.Now())
	return f.File.Sync()
}
