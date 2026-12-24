package storage

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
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
