package storage

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Whether a rename survives a power cut cannot be seen from a test, so this
// checks that Windows is asked for it, and that the real call still renames.
func TestRenameIsWrittenThrough(t *testing.T) {
	var flags uint32
	real := moveFileEx
	moveFileEx = func(from, to string, f uint32) error { flags = f; return real(from, to, f) }
	defer func() { moveFileEx = real }()

	// Longer than the old 260 character limit, which os.Rename also handles.
	dir := filepath.Join(t.TempDir(), strings.Repeat("d", 150), strings.Repeat("e", 150))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	from, to := filepath.Join(dir, "log.tmp"), filepath.Join(dir, "log")
	for name, text := range map[string]string{from: "new", to: "old"} {
		if err := os.WriteFile(name, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := (osFS{}).Rename(from, to); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(to); err != nil || string(b) != "new" {
		t.Fatalf("after the rename the file holds %q, %v", b, err)
	}
	if flags&moveFileWriteThrough == 0 {
		t.Fatalf("flags %#x do not ask for a durable rename", flags)
	}
	if err := (osFS{}).Rename(from, to); !os.IsNotExist(err) {
		t.Fatalf("renaming a missing file returned %v", err)
	}
}
