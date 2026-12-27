package storage

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"
)

// A node acks on the strength of this returning nil, so a failure has to show.
func TestADirectoryThatCannotBeSyncedIsAnError(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows cannot fsync a directory")
	}
	if err := (osFS{}).SyncDir(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("fsync of a missing directory reported success")
	}
}

// A synced log in a directory whose own name was never synced can vanish with
// the directory.
func TestMakeDirSyncsTheParentOfEveryDirectoryItMakes(t *testing.T) {
	root := t.TempDir()
	a, b := filepath.Join(root, "a"), filepath.Join(root, "a", "b")

	var synced []string
	record := func(dir string) error { synced = append(synced, dir); return nil }
	if err := makeDir(b, record); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(b); err != nil || !info.IsDir() {
		t.Fatalf("directory not created: %v", err)
	}
	if !slices.Contains(synced, root) || !slices.Contains(synced, a) {
		t.Fatalf("synced %v, want %s and %s", synced, root, a)
	}

	// The process may have died last time after making it and before the sync.
	synced = nil
	if err := makeDir(b, record); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(synced, a) {
		t.Fatalf("an existing directory was trusted without a sync of its parent; synced %v", synced)
	}

	failed := errors.New("no fsync")
	if err := makeDir(b, func(string) error { return failed }); !errors.Is(err, failed) {
		t.Fatalf("a failed sync was reported as %v", err)
	}
}

type slowSyncFS struct{ osFS }
type slowSyncFile struct{ File }

func (f slowSyncFile) Sync() error { time.Sleep(20 * time.Millisecond); return f.File.Sync() }
func (fs slowSyncFS) OpenFile(name string, flag int) (File, error) {
	f, err := fs.osFS.OpenFile(name, flag)
	return slowSyncFile{f}, err
}

func TestSlowestSyncReportsASlowDiskOnce(t *testing.T) {
	s, err := OpenFS(slowSyncFS{}, filepath.Join(t.TempDir(), "log"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.SaveState(1, 1); err != nil {
		t.Fatal(err)
	}
	if got := s.SlowestSync(); got < 20*time.Millisecond {
		t.Fatalf("a 20 ms sync was reported as %v", got)
	}
	if got := s.SlowestSync(); got != 0 {
		t.Fatalf("nothing was synced since the last call, but it says %v", got)
	}
}

// syncedDirs remembers which directories were synced.
type syncedDirs struct {
	osFS
	dirs *[]string
}

func (s syncedDirs) SyncDir(dir string) error {
	*s.dirs = append(*s.dirs, dir)
	return s.osFS.SyncDir(dir)
}

// A new log is lost in a power cut if its name is not durable. The first disk number
// makes it durable too, but not when it has to be appended.
func TestOpenSyncsTheDirectoryOfTheLog(t *testing.T) {
	dir := t.TempDir()
	var dirs []string
	s, err := OpenFS(syncedDirs{dirs: &dirs}, filepath.Join(dir, "node-1.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if len(dirs) != 1 || dirs[0] != dir {
		t.Fatalf("directories synced: %q, want %q", dirs, dir)
	}
}
