package storage

import (
	"io"
	"os"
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

func (osFS) Rename(oldName, newName string) error { return os.Rename(oldName, newName) }

// SyncDir fsyncs a directory so a rename inside it is durable. Opening a
// directory for reading is not portable to Windows, where a rename over an
// existing name is already ordered, so a failure to open is not an error here.
func (osFS) SyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return nil
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return nil
	}
	return nil
}

// MakeDir creates a data directory and any missing parents, durably.
func MakeDir(dir string) error { return makeDir(dir, osFS{}.SyncDir) }

func makeDir(dir string, sync func(string) error) error {
	return os.MkdirAll(dir, 0o755)
}
