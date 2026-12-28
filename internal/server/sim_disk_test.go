package server

import (
	"bytes"
	"errors"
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
//     The file may also have grown without some of the bytes arriving, and read as
//     zeros there, also with later bytes of the same write in place.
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

	// failIn counts disk operations, reads included, down to one that returns an
	// error; -1 means none is due. failed says that it happened.
	failIn int
	failed bool

	// capacity limits the bytes in all files together; 0 means there is no limit.
	capacity int
	// noDirSync makes a directory fsync do nothing and report success, which is
	// what this project does on Windows.
	noDirSync bool
	// durableRename makes a rename durable when it returns, which is what this
	// project asks of Windows. Creating a file is still not durable there.
	durableRename bool
	// ruinsSector is a drive that loses the whole sector it is writing when the
	// power goes, also the bytes in it that were there before.
	ruinsSector bool
	sector      int
}

type inode struct {
	data, synced []byte
	// lost are the byte ranges a failed fsync gave up on. The process still reads
	// them, and a later fsync reports success, but they never reach the disk.
	// Linux does this: a page that failed to write is marked clean.
	lost [][2]int
	// dirty are the byte ranges written since the last fsync, also those written
	// again with the same bytes. The drive may be writing any of them at any time.
	dirty [][2]int
}

var (
	errDisk = errors.New("input/output error")
	errFull = errors.New("no space left on device")
)

// room is how many bytes the files may still grow by.
func (d *simDisk) room() int {
	used := 0
	for _, n := range d.live {
		used += len(n.data)
	}
	return d.capacity - used
}

// broken counts down to one failing operation, and says when this is it.
func (d *simDisk) broken() bool {
	if d.failIn < 0 {
		return false
	}
	d.failIn--
	if d.failIn >= 0 {
		return false
	}
	d.failed = true
	return true
}

type nameChange struct {
	names []string // the names it touches
	apply func(map[string]*inode)
}

// powerCut is what a disk operation panics with when the power goes. The
// simulator recovers it; nothing after that operation runs, as on a real node.
type powerCut struct{}

func newSimDisk(rng *rand.Rand) *simDisk {
	return &simDisk{rng: rng, live: map[string]*inode{}, durable: map[string]*inode{}, fuse: -1, aim: -1, failIn: -1, sector: 512}
}

// copied is another disk with the files as the running process sees them. Using it
// changes neither this disk nor what the rng does next.
func (d *simDisk) copied() *simDisk {
	c := newSimDisk(rand.New(rand.NewSource(0)))
	for name, n := range d.live {
		f := &inode{data: slices.Clone(n.data), synced: slices.Clone(n.data)}
		c.live[name], c.durable[name] = f, f
	}
	return c
}

func stepName(op, name string) string {
	switch {
	case strings.HasSuffix(name, ".snap.tmp"):
		return "snapshot " + op
	case strings.HasSuffix(name, ".log.tmp"):
		return "log rewrite " + op
	case strings.HasSuffix(name, ".log"):
		return "log " + op
	case strings.Contains(name, ".log.cut-"):
		return "cut bytes " + op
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
		if len(n.lost) > 0 {
			n.data = slices.Clone(n.synced)
		} else if bytes.HasPrefix(n.data, n.synced) {
			keep := len(n.synced) + d.rng.Intn(len(n.data)-len(n.synced)+1)
			n.data = slices.Clone(n.data[:keep])
			if grown := keep - len(n.synced); grown > 0 && d.rng.Intn(4) == 0 {
				hole := n.data[len(n.synced)+d.rng.Intn(grown):]
				clear(hole[:1+d.rng.Intn(len(hole))])
			}
		} else if d.rng.Intn(2) == 0 {
			n.data = append([]byte(nil), n.synced...) // an unsynced truncate undone
		}
		n.synced, n.lost = append([]byte(nil), n.data...), nil
		d.live[name] = n
	}
	if d.ruinsSector {
		d.ruin()
	}
	d.fuse, d.aim = -1, -1
}

// ruin destroys one sector that the drive could have been writing when the power
// went. The names of files are safe: a file system keeps a journal of those.
func (d *simDisk) ruin() {
	var at []int
	var in []*inode
	for _, name := range slices.Sorted(maps.Keys(d.live)) {
		n := d.live[name]
		for _, r := range n.dirty {
			for i := r[0] / d.sector * d.sector; i < min(r[1], len(n.data)); i += d.sector {
				at, in = append(at, i), append(in, n)
			}
		}
		n.dirty = nil
	}
	if len(at) == 0 {
		return
	}
	i := d.rng.Intn(len(at))
	for b := at[i]; b < min(at[i]+d.sector, len(in[i].data)); b++ {
		in[i].data[b] ^= 0xff
	}
	in[i].synced = slices.Clone(in[i].data)
}

// processDied is the other way to stop: the machine stays up, so the operating
// system keeps every write and every name, synced or not. A later power cut can
// still take them.
func (d *simDisk) processDied() { d.fuse, d.aim = -1, -1 }

func (d *simDisk) OpenFile(name string, flag int) (storage.File, error) {
	if d.aim >= 0 && strings.HasSuffix(name, ".snap.tmp") {
		d.fuse, d.aim = d.aim, -1
	}
	if d.broken() {
		return nil, errDisk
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
		n.data, n.lost = nil, nil
	}
	return &simFile{d: d, n: n, name: name}, nil
}

func (d *simDisk) ReadFile(name string) ([]byte, error) {
	if d.broken() {
		return nil, errDisk
	}
	n, ok := d.live[name]
	if !ok {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
	}
	return append([]byte(nil), n.data...), nil
}

func (d *simDisk) Rename(oldName, newName string) error {
	d.step("rename", oldName, nil)
	if d.broken() {
		return errDisk
	}
	n, ok := d.live[oldName]
	if !ok {
		return fs.ErrNotExist
	}
	delete(d.live, oldName)
	d.live[newName] = n
	d.pending = append(d.pending, nameChange{[]string{oldName, newName}, func(m map[string]*inode) { delete(m, oldName); m[newName] = n }})
	if d.durableRename {
		// Earlier changes to the same names come first. Others may still be lost.
		d.pending = slices.DeleteFunc(d.pending, func(c nameChange) bool {
			if !slices.Contains(c.names, oldName) && !slices.Contains(c.names, newName) {
				return false
			}
			c.apply(d.durable)
			return true
		})
	}
	return nil
}

func (d *simDisk) SyncDir(string) error {
	d.step("directory fsync", "", nil)
	if d.broken() {
		return errDisk
	}
	if d.noDirSync {
		return nil
	}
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
	// Bytes written again are dirty again, so the next fsync does write them.
	var lost [][2]int
	for _, r := range f.n.lost {
		for _, part := range [][2]int{{r[0], min(r[1], int(f.pos))}, {max(r[0], int(end)), r[1]}} {
			if part[0] < part[1] {
				lost = append(lost, part)
			}
		}
	}
	f.n.lost = lost
	if len(b) > 0 {
		f.n.dirty = append(f.n.dirty, [2]int{int(f.pos), int(end)})
	}
	if end < int64(len(f.n.data)) {
		b = append(append([]byte(nil), b...), f.n.data[end:]...)
	}
	f.n.data = append(f.n.data[:f.pos:f.pos], b...)
}

func (f *simFile) Write(b []byte) (int, error) {
	f.d.step("write", f.name, func() { f.put(b[:f.d.rng.Intn(len(b)+1)]) })
	if f.d.capacity > 0 {
		if room := f.d.room() + len(f.n.data) - int(f.pos); len(b) > room {
			f.put(b[:room])
			f.pos += int64(room)
			return room, errFull
		}
	}
	if f.d.broken() { // part of it was written
		b = b[:f.d.rng.Intn(len(b)+1)]
		f.put(b)
		f.pos += int64(len(b))
		return len(b), errDisk
	}
	f.put(b)
	f.pos += int64(len(b))
	return len(b), nil
}

func (f *simFile) Sync() error {
	f.d.step("fsync", f.name, nil)
	if f.d.broken() {
		same := 0
		for same < len(f.n.synced) && same < len(f.n.data) && f.n.synced[same] == f.n.data[same] {
			same++
		}
		f.n.lost = append(f.n.lost, [2]int{same, len(f.n.data)})
		return errDisk
	}
	f.n.synced, f.n.dirty = append([]byte(nil), f.n.data...), nil
	for _, r := range f.n.lost {
		clear(f.n.synced[min(r[0], len(f.n.synced)):min(r[1], len(f.n.synced))])
	}
	return nil
}

func (f *simFile) Truncate(size int64) error {
	f.d.step("truncate", f.name, nil)
	if f.d.broken() {
		return errDisk
	}
	f.n.data = f.n.data[:size:size]
	for i, r := range f.n.lost {
		f.n.lost[i] = [2]int{min(r[0], int(size)), min(r[1], int(size))}
	}
	f.n.lost = slices.DeleteFunc(f.n.lost, func(r [2]int) bool { return r[0] == r[1] })
	return nil
}

func (f *simFile) ReadAt(b []byte, off int64) (int, error) {
	if f.d.broken() {
		return 0, errDisk
	}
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
