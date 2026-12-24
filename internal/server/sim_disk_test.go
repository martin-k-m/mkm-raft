package server

import (
	"bytes"
	"io"
	"io/fs"
	"maps"
	"math/rand"
	"os"
	"slices"
	"strings"

	"github.com/martin-k-m/quorum/internal/storage"
)

// simDisk is one node's disk, in memory, with the one property a real disk has
// that a test cannot otherwise reach: it can lose power between any two
// operations. What survives is only what POSIX promises.
//
//   - Bytes written to a file but not fsynced may be lost, or only partly kept.
//     The file may also have grown without the bytes arriving, and read as zeros.
//   - A file created or renamed but whose directory was not fsynced may not be
//     there, or may still have its old name. Any of those changes may persist
//     without the others, except that changes to one name stay in order.
type simDisk struct {
	rng     *rand.Rand
	live    map[string]*inode // the names as the running process sees them
	durable map[string]*inode // the names a power cut would leave
	pending []nameChange      // creates and renames no directory fsync covers

	// fuse counts disk operations down to a power cut; -1 means none is due.
	fuse int
	// aim, when not -1, lights the fuse with this length the next time a
	// snapshot write starts, so cuts land inside snapshot writing and
	// installation instead of mostly in ordinary appends.
	aim int
	// cutDuring names the step the last power cut interrupted.
	cutDuring string
}

type inode struct{ data, synced []byte }

type nameChange struct {
	names []string // the names it touches
	apply func(map[string]*inode)
}

// powerCut is what a disk operation panics with when the power goes. The
// simulator recovers it; nothing after that operation runs, as on a real node.
type powerCut struct{}

func newSimDisk(rng *rand.Rand) *simDisk {
	return &simDisk{rng: rng, live: map[string]*inode{}, durable: map[string]*inode{}, fuse: -1, aim: -1}
}

func stepName(op, name string) string {
	switch {
	case strings.HasSuffix(name, ".snap.tmp"):
		return "snapshot " + op
	case strings.HasSuffix(name, ".log.tmp"):
		return "log rewrite " + op
	case strings.HasSuffix(name, ".log"):
		return "log " + op
	default:
		return op
	}
}

// step is called before every operation that changes the disk. torn, if not
// nil, is the partial effect of an operation the power cut lands in.
func (d *simDisk) step(op, name string, torn func()) {
	if d.fuse == 0 {
		d.cutDuring = stepName(op, name)
		if torn != nil {
			torn()
		}
		panic(powerCut{})
	}
	if d.fuse > 0 {
		d.fuse--
	}
}

// reboot applies what a power cut does to everything not yet fsynced.
func (d *simDisk) reboot() {
	kept := make([]bool, len(d.pending))
	for i := range kept {
		kept[i] = d.rng.Intn(2) == 0
	}
	// A change that persisted drags along the earlier ones to the same names.
	for i := len(kept) - 1; i > 0; i-- {
		for j := range i {
			if kept[i] && slices.ContainsFunc(d.pending[j].names, func(n string) bool { return slices.Contains(d.pending[i].names, n) }) {
				kept[j] = true
			}
		}
	}
	for i, c := range d.pending {
		if kept[i] {
			c.apply(d.durable)
		}
	}
	d.pending = nil
	d.live = map[string]*inode{}
	// Sorted, so that what the rng does never depends on map order.
	for _, name := range slices.Sorted(maps.Keys(d.durable)) {
		n := d.durable[name]
		if bytes.HasPrefix(n.data, n.synced) {
			keep := len(n.synced) + d.rng.Intn(len(n.data)-len(n.synced)+1)
			n.data = slices.Clone(n.data[:keep])
			if grown := keep - len(n.synced); grown > 0 && d.rng.Intn(4) == 0 {
				clear(n.data[len(n.synced)+d.rng.Intn(grown):])
			}
		} else if d.rng.Intn(2) == 0 {
			n.data = append([]byte(nil), n.synced...) // an unsynced truncate undone
		}
		n.synced = append([]byte(nil), n.data...)
		d.live[name] = n
	}
	d.fuse, d.aim = -1, -1
}

// processDied is the other way to stop: the machine stays up, so the operating
// system keeps every write and every name, synced or not. A later power cut can
// still take them.
func (d *simDisk) processDied() { d.fuse, d.aim = -1, -1 }

func (d *simDisk) OpenFile(name string, flag int) (storage.File, error) {
	if d.aim >= 0 && strings.HasSuffix(name, ".snap.tmp") {
		d.fuse, d.aim = d.aim, -1
	}
	n, ok := d.live[name]
	switch {
	case !ok && flag&os.O_CREATE == 0:
		return nil, fs.ErrNotExist
	case !ok:
		d.step("create", name, nil)
		n = &inode{}
		d.live[name] = n
		d.pending = append(d.pending, nameChange{[]string{name}, func(m map[string]*inode) { m[name] = n }})
	case flag&os.O_TRUNC != 0:
		d.step("truncate", name, nil)
		n.data = nil
	}
	return &simFile{d: d, n: n, name: name}, nil
}

func (d *simDisk) ReadFile(name string) ([]byte, error) {
	n, ok := d.live[name]
	if !ok {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
	}
	return append([]byte(nil), n.data...), nil
}

func (d *simDisk) Rename(oldName, newName string) error {
	d.step("rename", oldName, nil)
	n, ok := d.live[oldName]
	if !ok {
		return fs.ErrNotExist
	}
	delete(d.live, oldName)
	d.live[newName] = n
	d.pending = append(d.pending, nameChange{[]string{oldName, newName}, func(m map[string]*inode) { delete(m, oldName); m[newName] = n }})
	return nil
}

func (d *simDisk) SyncDir(string) error {
	d.step("directory fsync", "", nil)
	for _, c := range d.pending {
		c.apply(d.durable)
	}
	d.pending = nil
	return nil
}

type simFile struct {
	d    *simDisk
	n    *inode
	name string
	pos  int64
}

func (f *simFile) put(b []byte) {
	for int64(len(f.n.data)) < f.pos {
		f.n.data = append(f.n.data, 0)
	}
	end := f.pos + int64(len(b))
	if end < int64(len(f.n.data)) {
		b = append(append([]byte(nil), b...), f.n.data[end:]...)
	}
	f.n.data = append(f.n.data[:f.pos:f.pos], b...)
}

func (f *simFile) Write(b []byte) (int, error) {
	f.d.step("write", f.name, func() { f.put(b[:f.d.rng.Intn(len(b)+1)]) })
	f.put(b)
	f.pos += int64(len(b))
	return len(b), nil
}

func (f *simFile) Sync() error {
	f.d.step("fsync", f.name, nil)
	f.n.synced = append([]byte(nil), f.n.data...)
	return nil
}

func (f *simFile) Truncate(size int64) error {
	f.d.step("truncate", f.name, nil)
	f.n.data = f.n.data[:size:size]
	return nil
}

func (f *simFile) ReadAt(b []byte, off int64) (int, error) {
	if off >= int64(len(f.n.data)) {
		return 0, io.EOF
	}
	n := copy(b, f.n.data[off:])
	if n < len(b) {
		return n, io.EOF
	}
	return n, nil
}

func (f *simFile) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		f.pos = offset
	case io.SeekCurrent:
		f.pos += offset
	case io.SeekEnd:
		f.pos = int64(len(f.n.data)) + offset
	}
	return f.pos, nil
}

func (f *simFile) Size() (int64, error) { return int64(len(f.n.data)), nil }
func (f *simFile) Close() error         { return nil }
