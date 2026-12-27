// Package storage is quorum's durable log: the reason a committed write
// survives a crash (design doc §5, §7, milestone M3). It persists exactly
// what Raft safety depends on — the current term, the vote cast in it, and
// the replicated log — to a single append-only file, fsynced before any
// caller may treat a write as durable.
//
// The record format and recovery discipline are deliberately the same shape
// as strata's write-ahead log (github.com/martin-k-m/strata,
// internal/wal.WriteAheadLog): each record is length-prefixed and CRC-checked,
// and a crash can normally only tear the *last* write because every write is synced
// before the next one starts. Recovery reads whole, checksum-valid records until
// it hits one that is short or fails its CRC. If that is in the last write, it
// truncates the file to the last good record: turning "refuses to open after a
// hard kill" into "loses at most the one write that was in flight." If a later
// write follows, the file was damaged after it was synced, and recovery refuses.
// A crash does that in one case only: the power goes during a start that writes the
// log in place, on a drive that destroys the sector it is writing (docs/BUGS.md §36).
//
// This package does not know about the Raft protocol beyond the shape of an
// entry; it has no opinion about elections or commitment. It is deliberately
// dumb: append records, replay records. That keeps it simple enough to trust,
// which is the entire point of a durability layer.
package storage

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/martin-k-m/quorum/internal/raft"
)

type recordType byte

const (
	recState    recordType = 1 // term + vote
	recEntry    recordType = 2 // one log entry, appended (pre-M7: always a normal entry)
	recTruncate recordType = 3 // drop every entry with index >= FromIndex
	// recTypedEntry is recEntry plus the entry's raft.EntryType, added in M7
	// when membership changes gave entries a kind. It is a new record type
	// rather than an extra field on recEntry so a log written before M7 still
	// replays: those records are all normal entries, which is exactly what
	// recEntry now decodes to.
	recTypedEntry recordType = 4
	// recFirstEntry is a recTypedEntry that starts a write. A write starts only
	// after everything before it was synced, so this record says that all of the
	// file above it was once safe on the disk. State, truncate and disk records
	// say the same: nothing else is written until each is synced.
	recFirstEntry recordType = 5
	// recDisk is the number of the disk a node id was first seen with.
	recDisk recordType = 6
	// recPad means nothing. It ends each write and fills the file up to a whole block.
	recPad recordType = 7
)

// blockSize is what the length of the log is always a multiple of. So a write never
// touches a block with something in it that was synced before, and a drive that
// destroys what it is writing when the power goes cannot take that along
// (docs/BUGS.md §39). It is 4096 and not 512, the smaller sector size, because file
// systems commonly write whole blocks of 4096 bytes.
const blockSize = 4096

// padding returns the record that fills a log of size bytes up to a whole block, or
// nothing if it ends with one.
func padding(size int64) []byte {
	const smallest = 9 // a record without contents
	n := blockSize - size%blockSize
	if n == blockSize {
		return nil
	}
	if n < smallest {
		n += blockSize
	}
	return frame(recPad, make([]byte, n-smallest))
}

// Storage is a durable log backed by a single file. It is not safe for
// concurrent use; callers (the future server package) are expected to
// serialize access, same as strata's WAL.
type Storage struct {
	fs      FS
	f       File
	slowest *atomic.Int64
	disks   map[uint64]uint64 // node id to disk number; never changed, only replaced
	path    string            // kept so Compact can rewrite the file and SaveSnapshot can sit beside it
	// locked keeps other processes away from the log. It is a file of its own
	// because Compact replaces the log. Nil on a caller's disk.
	locked *os.File
}

// Open opens (creating if absent) the durable log at path. Call Recover
// before making any Append call to position the file correctly and to learn
// what was already durable.
//
// It fails if the log is already open, here or in another process: Recover would
// cut off whatever the other one is in the middle of writing.
func Open(path string) (*Storage, error) {
	name := path + ".lock"
	locked, err := os.OpenFile(name, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("storage: open %s: %w", name, err)
	}
	if err := lock(locked); err != nil {
		locked.Close()
		return nil, fmt.Errorf("storage: lock %s (is another node running on this data directory?): %w", name, err)
	}
	s, err := OpenFS(osFS{}, path)
	if err != nil {
		locked.Close()
		return nil, err
	}
	s.locked = locked
	return s, nil
}

// OpenFS is Open on a caller's disk, without the lock.
func OpenFS(fsys FS, path string) (*Storage, error) {
	slowest := new(atomic.Int64)
	fsys = timedFS{fsys, slowest}
	f, err := fsys.OpenFile(path, os.O_CREATE|os.O_RDWR)
	if err != nil {
		return nil, fmt.Errorf("storage: open %s: %w", path, err)
	}
	// A new file is not durable until the directory that names it is. Without
	// this, a power cut can take the whole log with it: every fsync into the
	// file was real, and there is no longer a file.
	if err := fsys.SyncDir(filepath.Dir(path)); err != nil {
		f.Close()
		return nil, fmt.Errorf("storage: sync directory of %s: %w", path, err)
	}
	return &Storage{fs: fsys, f: f, path: path, slowest: slowest}, nil
}

// SlowestSync returns how long the slowest sync took since it was last asked.
// Unlike the rest of Storage it is safe to call from any goroutine.
func (s *Storage) SlowestSync() time.Duration { return time.Duration(s.slowest.Swap(0)) }

// Recover replays every whole, checksum-valid record in file order, drops what
// a crash left of the last write, and positions the file to append after the last
// good record. If a damaged record has a later write behind it, no crash did that,
// except a power cut during an in-place start (see recoverInPlace): Recover returns
// an error and leaves the log as it is. It returns the most
// recently persisted term and vote (the zero value of each if none was ever
// saved) and the log as of the last good record. What it drops is kept in a file
// beside the log; see keepCut. A truncate record removes
// entries from the in-progress result exactly as it did live, so the return
// value reflects the log's final state, not its full history.
func (s *Storage) Recover() (term, vote uint64, entries []raft.Entry, err error) {
	size, err := s.f.Size()
	if err != nil {
		return 0, 0, nil, fmt.Errorf("storage: stat: %w", err)
	}
	if size == 0 {
		return 0, 0, nil, nil
	}

	// Every record is written again before anyone relies on it. What is read here
	// may never have reached the disk: a process that dies leaves its writes with
	// the operating system. Syncing alone would not settle it, because after a
	// failed fsync Linux treats the bytes as written, and reports the next fsync as
	// fine. Writing them again makes it write them again.
	//
	// They go to a new file, which replaces the log once it is synced. Writing over
	// the log itself puts it at risk: a drive that loses power in the middle of a
	// write may destroy the sector it was writing, with what was there before.
	tmp := s.path + ".tmp"
	f, err := s.fs.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_RDWR)
	if err != nil {
		return s.recoverInPlace(size, err)
	}
	out := &logCopy{f: f}
	term, vote, entries, end, err := s.replay(size, out, false)
	if err != nil {
		giveBack(f)
		return 0, 0, nil, err
	}
	_, _ = out.Write(padding(out.size))
	if out.err == nil {
		out.err = f.Sync()
	}
	if out.err != nil {
		giveBack(f)
		return s.recoverInPlace(size, out.err)
	}
	if err := f.Close(); err != nil {
		return 0, 0, nil, fmt.Errorf("storage: close recovered log: %w", err)
	}
	if end < size {
		s.keepCut(end, size)
	}
	if err := s.replaceLog(tmp); err != nil {
		return 0, 0, nil, err
	}
	return term, vote, entries, nil
}

// logCopy is the new file Recover fills. It remembers the first failed write and
// ignores the ones after it, so that replay only reports trouble with the log.
type logCopy struct {
	f    File
	size int64
	err  error
}

func (c *logCopy) Write(b []byte) (int, error) {
	if c.err == nil {
		_, c.err = c.f.Write(b)
	}
	c.size += int64(len(b))
	return len(b), nil
}

// recoverInPlace is for when there is no room for a second copy of the log, or it
// cannot be written for another reason. It writes every record back over itself.
// The bytes are the same, so being cut off in the middle changes nothing, unless
// the drive destroys the sector it was writing.
func (s *Storage) recoverInPlace(size int64, why error) (term, vote uint64, entries []raft.Entry, err error) {
	log.Printf("storage: WARNING: no copy of %s could be made, so it is written over in place, and a power cut during this start could damage it: %v", s.path, why)
	if _, err := s.f.Seek(0, 0); err != nil {
		return 0, 0, nil, fmt.Errorf("storage: seek to the start of the log: %w", err)
	}
	term, vote, entries, end, err := s.replay(size, s.f, true)
	if err != nil {
		return 0, 0, nil, err
	}
	if end < size {
		s.keepCut(end, size)
		if err := s.f.Truncate(end); err != nil {
			return 0, 0, nil, fmt.Errorf("storage: truncate torn tail: %w", err)
		}
	}
	if err := s.padInPlace(end); err != nil {
		return 0, 0, nil, err
	}
	if err := s.f.Sync(); err != nil {
		return 0, 0, nil, fmt.Errorf("storage: fsync recovered log: %w", err)
	}
	return term, vote, entries, nil
}

// padInPlace fills up a log that a torn write or an older version left in the middle
// of a block. If there is no room for that either, the node starts without it.
func (s *Storage) padInPlace(end int64) error {
	pad := padding(end)
	if pad == nil {
		return nil
	}
	_, werr := s.f.Write(pad)
	if werr == nil {
		return nil
	}
	log.Printf("storage: WARNING: %s could not be filled up to a whole block, so a power cut during the next write could damage the last one: %v", s.path, werr)
	if err := s.f.Truncate(end); err != nil {
		return fmt.Errorf("storage: remove unfinished padding: %w", err)
	}
	if _, err := s.f.Seek(end, 0); err != nil {
		return fmt.Errorf("storage: seek to the end of the log: %w", err)
	}
	return nil
}

// replay reads whole, checksum-valid records up to the first that is not, writes
// them to out, and returns what they add up to and where they end. A copy leaves the
// padding out. Written in place, every record has to stay where it is.
func (s *Storage) replay(size int64, out io.Writer, inPlace bool) (term, vote uint64, entries []raft.Entry, end int64, err error) {
	fail := func(err error) (uint64, uint64, []raft.Entry, int64, error) { return 0, 0, nil, 0, err }
	var good []byte // whole records, not written to out yet
	s.disks = nil

	var pos int64
	for pos+8 <= size {
		header := make([]byte, 8)
		// Everything below size is there, so an error is the disk failing and not
		// the end of the log. Stopping here as if it were would drop the rest.
		if _, err := s.f.ReadAt(header, pos); err != nil {
			return fail(fmt.Errorf("storage: read log at offset %d: %w", pos, err))
		}
		payloadLen := int64(binary.BigEndian.Uint32(header[0:4]))
		wantCRC := binary.BigEndian.Uint32(header[4:8])
		if payloadLen <= 0 || pos+8+payloadLen > size {
			break // torn tail: the frame claims more than the file has
		}

		payload := make([]byte, payloadLen)
		if _, err := s.f.ReadAt(payload, pos+8); err != nil {
			return fail(fmt.Errorf("storage: read log at offset %d: %w", pos+8, err))
		}
		if crc32.ChecksumIEEE(payload) != wantCRC {
			break // corrupt tail, or damage further up
		}

		rec, decErr := decode(payload)
		if decErr != nil {
			// A whole, checksum-valid record that still fails to decode is a
			// bug (a version skew or a logic error), not a crash artifact —
			// unlike a torn or corrupt tail, it is not safe to silently drop.
			return fail(fmt.Errorf("storage: corrupt record at offset %d: %w", pos, decErr))
		}
		switch r := rec.(type) {
		case stateRecord:
			term, vote = r.term, r.vote
		case diskRecord:
			s.setDisk(r)
		case raft.Entry:
			entries = append(entries, r)
		case truncateRecord:
			cut := 0
			for cut < len(entries) && entries[cut].Index < r.fromIndex {
				cut++
			}
			entries = entries[:cut]
		}
		pos += 8 + payloadLen
		if _, pad := rec.(padRecord); !pad || inPlace {
			good = append(append(good, header...), payload...)
		}
		if len(good) >= 1<<20 {
			if err := flush(out, &good); err != nil {
				return fail(err)
			}
		}
	}

	if pos < size {
		if err := s.checkCut(pos, size); err != nil {
			return fail(err)
		}
	}
	if err := flush(out, &good); err != nil {
		return fail(err)
	}
	return term, vote, entries, pos, nil
}

// checkCut returns an error if the log cannot be cut at pos, where a record is
// damaged, because a write that started after that record was synced follows it.
// The entries in between were safe on the disk, and this node may have promised
// others that it holds them.
func (s *Storage) checkCut(pos, size int64) error {
	b := make([]byte, size-pos)
	if _, err := s.f.ReadAt(b, pos); err != nil {
		return fmt.Errorf("storage: read log at offset %d: %w", pos, err)
	}
	next := laterWrite(b)
	if next < 0 {
		return nil
	}
	return fmt.Errorf("storage: %s is damaged at byte %d (of %d), and a later write follows at byte %d. A crash alone should not cause this. "+
		"Starting would drop entries this node has acknowledged, so it does not start, and the log is unchanged. "+
		"Restore the file, or replace this node by one with a new id and an empty disk", s.path, pos, size, pos+int64(next))
}

// laterWrite finds the first whole record in b, after its first byte, that starts
// a write, or returns -1. The damage may have hit a length, so where the next
// record starts is not known, and every offset is tried.
func laterWrite(b []byte) int {
	for i := 1; i+8 < len(b); i++ {
		switch recordType(b[i+8]) {
		case recState, recTruncate, recFirstEntry, recDisk:
		default:
			continue
		}
		n := int64(binary.BigEndian.Uint32(b[i:]))
		if n > int64(len(b)-i-8) {
			continue
		}
		payload := b[i+8:][:n]
		if _, err := decode(payload); err == nil && crc32.ChecksumIEEE(payload) == binary.BigEndian.Uint32(b[i+4:]) {
			return i
		}
	}
	return -1
}

// keepCut saves what Recover is about to cut off to a file beside the log, and
// says so. It is part of the last write, which a crash can leave there. Damage to
// that write later on looks the same.
//
// It does not stop the start: after a crash on a full disk there is no room for
// the file. The name comes from the bytes, so a crash in here and a new start
// write the same file again, and a later cut does not replace it.
func (s *Storage) keepCut(pos, size int64) {
	name, err := s.saveCut(pos, size)
	if err != nil {
		log.Printf("storage: WARNING: %s has a damaged or unfinished record at byte %d: cut %d bytes from there to the end, which could not be saved: %v", s.path, pos, size-pos, err)
		return
	}
	log.Printf("storage: WARNING: %s has a damaged or unfinished record at byte %d: cut %d bytes from there to the end, saved in %s", s.path, pos, size-pos, name)
}

func (s *Storage) saveCut(pos, size int64) (name string, err error) {
	b := make([]byte, size-pos)
	if _, err := s.f.ReadAt(b, pos); err != nil {
		return "", err
	}
	name = fmt.Sprintf("%s.cut-%d-%08x", s.path, pos, crc32.ChecksumIEEE(b))
	f, err := s.fs.OpenFile(name, os.O_CREATE|os.O_TRUNC|os.O_WRONLY)
	if err != nil {
		return "", err
	}
	if _, err := f.Write(b); err != nil {
		giveBack(f)
		return "", err
	}
	if err := f.Sync(); err != nil {
		giveBack(f)
		return "", err
	}
	if err := f.Close(); err != nil {
		return "", err
	}
	return name, s.fs.SyncDir(filepath.Dir(s.path))
}

func flush(out io.Writer, b *[]byte) error {
	if _, err := out.Write(*b); err != nil {
		return fmt.Errorf("storage: rewrite recovered log: %w", err)
	}
	*b = (*b)[:0]
	return nil
}

// SaveState durably persists the current term and the vote cast in it. Must
// be called, and fsynced, before a vote is granted or a candidacy begun — the
// two moments Raft safety depends on this being on disk first.
func (s *Storage) SaveState(term, vote uint64) error {
	return s.appendAndSync(encodeState(term, vote))
}

// Disks returns the disk number remembered for each node id. The map is not
// changed afterwards, so it can be handed to another goroutine.
func (s *Storage) Disks() map[uint64]uint64 { return s.disks }

// SaveDisk durably remembers the number of a node's disk. This happens once for each
// node, so it can afford to write the whole log to a new file. Then a power cut costs
// nothing even on a drive that destroys more than one block (docs/BUGS.md §36).
func (s *Storage) SaveDisk(node, disk uint64) error {
	r := diskRecord{node, disk}
	size, err := s.f.Size()
	if err != nil {
		return fmt.Errorf("storage: stat: %w", err)
	}
	b := make([]byte, size)
	if size > 0 {
		if _, err := s.f.ReadAt(b, 0); err != nil {
			return fmt.Errorf("storage: read log: %w", err)
		}
	}
	if tmp, werr := s.writeNewLog(append(b, encodeDisk(r)...)); werr != nil {
		log.Printf("storage: WARNING: no copy of %s could be made, so the number of node %d's disk is appended: %v", s.path, node, werr)
		err = s.appendAndSync(encodeDisk(r))
	} else {
		err = s.replaceLog(tmp)
	}
	if err != nil {
		return err
	}
	s.setDisk(r)
	return nil
}

func (s *Storage) setDisk(r diskRecord) {
	next := map[uint64]uint64{r.node: r.disk}
	for id, d := range s.disks {
		if id != r.node {
			next[id] = d
		}
	}
	s.disks = next
}

// AppendEntries durably persists new log entries, in order, in a single
// fsynced write. Must happen before a leader counts them toward a quorum or a
// follower acks them.
func (s *Storage) AppendEntries(entries ...raft.Entry) error {
	if len(entries) == 0 {
		return nil
	}
	frames := make([]byte, 0, 64*len(entries))
	for i, e := range entries {
		if i == 0 {
			frames = append(frames, encodeFirstEntry(e)...)
			continue
		}
		frames = append(frames, encodeEntry(e)...)
	}
	return s.appendAndSync(frames)
}

// TruncateFrom durably records that every entry with index >= fromIndex is
// void — the follower side of an AppendEntries conflict, where the leader's
// log has diverged from what was previously persisted here.
func (s *Storage) TruncateFrom(fromIndex uint64) error {
	return s.appendAndSync(encodeTruncate(fromIndex))
}

func (s *Storage) appendAndSync(b []byte) error {
	size, err := s.f.Size()
	if err != nil {
		return fmt.Errorf("storage: stat: %w", err)
	}
	b = append(b, padding(size+int64(len(b)))...)
	if _, err := s.f.Write(b); err != nil {
		return fmt.Errorf("storage: write: %w", err)
	}
	if err := s.f.Sync(); err != nil {
		return fmt.Errorf("storage: fsync: %w", err)
	}
	return nil
}

// Close syncs and closes the underlying file, and then lets others open it.
func (s *Storage) Close() error {
	_ = s.f.Sync()
	err := s.f.Close()
	if s.locked != nil {
		s.locked.Close()
	}
	return err
}

// --- record encoding ---------------------------------------------------------

type stateRecord struct{ term, vote uint64 }
type truncateRecord struct{ fromIndex uint64 }
type diskRecord struct{ node, disk uint64 }
type padRecord struct{}

func frame(t recordType, payload []byte) []byte {
	body := make([]byte, 1+len(payload))
	body[0] = byte(t)
	copy(body[1:], payload)

	out := make([]byte, 8+len(body))
	binary.BigEndian.PutUint32(out[0:4], uint32(len(body)))
	binary.BigEndian.PutUint32(out[4:8], crc32.ChecksumIEEE(body))
	copy(out[8:], body)
	return out
}

func encodeState(term, vote uint64) []byte {
	p := make([]byte, 16)
	binary.BigEndian.PutUint64(p[0:8], term)
	binary.BigEndian.PutUint64(p[8:16], vote)
	return frame(recState, p)
}

func encodeDisk(r diskRecord) []byte {
	p := make([]byte, 16)
	binary.BigEndian.PutUint64(p[0:8], r.node)
	binary.BigEndian.PutUint64(p[8:16], r.disk)
	return frame(recDisk, p)
}

func encodeEntry(e raft.Entry) []byte      { return encodeEntryAs(recTypedEntry, e) }
func encodeFirstEntry(e raft.Entry) []byte { return encodeEntryAs(recFirstEntry, e) }

func encodeEntryAs(t recordType, e raft.Entry) []byte {
	p := make([]byte, 8+8+1+4+len(e.Data))
	binary.BigEndian.PutUint64(p[0:8], e.Term)
	binary.BigEndian.PutUint64(p[8:16], e.Index)
	p[16] = byte(e.Type)
	binary.BigEndian.PutUint32(p[17:21], uint32(len(e.Data)))
	copy(p[21:], e.Data)
	return frame(t, p)
}

func encodeTruncate(fromIndex uint64) []byte {
	p := make([]byte, 8)
	binary.BigEndian.PutUint64(p, fromIndex)
	return frame(recTruncate, p)
}

// decode parses one payload (the frame's body, minus length/CRC) into the
// record it represents.
func decode(payload []byte) (any, error) {
	if len(payload) < 1 {
		return nil, fmt.Errorf("empty record")
	}
	switch recordType(payload[0]) {
	case recState:
		p := payload[1:]
		if len(p) != 16 {
			return nil, fmt.Errorf("state record: want 16 bytes, got %d", len(p))
		}
		return stateRecord{
			term: binary.BigEndian.Uint64(p[0:8]),
			vote: binary.BigEndian.Uint64(p[8:16]),
		}, nil
	case recEntry:
		p := payload[1:]
		if len(p) < 20 {
			return nil, fmt.Errorf("entry record: want at least 20 bytes, got %d", len(p))
		}
		dataLen := binary.BigEndian.Uint32(p[16:20])
		if uint32(len(p)-20) != dataLen {
			return nil, fmt.Errorf("entry record: data length mismatch: header says %d, have %d", dataLen, len(p)-20)
		}
		data := append([]byte(nil), p[20:]...)
		return raft.Entry{
			Term:  binary.BigEndian.Uint64(p[0:8]),
			Index: binary.BigEndian.Uint64(p[8:16]),
			Type:  raft.EntryNormal,
			Data:  data,
		}, nil
	case recTypedEntry, recFirstEntry:
		p := payload[1:]
		if len(p) < 21 {
			return nil, fmt.Errorf("typed entry record: want at least 21 bytes, got %d", len(p))
		}
		dataLen := binary.BigEndian.Uint32(p[17:21])
		if uint32(len(p)-21) != dataLen {
			return nil, fmt.Errorf("typed entry record: data length mismatch: header says %d, have %d", dataLen, len(p)-21)
		}
		data := append([]byte(nil), p[21:]...)
		return raft.Entry{
			Term:  binary.BigEndian.Uint64(p[0:8]),
			Index: binary.BigEndian.Uint64(p[8:16]),
			Type:  raft.EntryType(p[16]),
			Data:  data,
		}, nil
	case recTruncate:
		p := payload[1:]
		if len(p) != 8 {
			return nil, fmt.Errorf("truncate record: want 8 bytes, got %d", len(p))
		}
		return truncateRecord{fromIndex: binary.BigEndian.Uint64(p)}, nil
	case recDisk:
		p := payload[1:]
		if len(p) != 16 {
			return nil, fmt.Errorf("disk record: want 16 bytes, got %d", len(p))
		}
		return diskRecord{node: binary.BigEndian.Uint64(p[0:8]), disk: binary.BigEndian.Uint64(p[8:16])}, nil
	case recPad:
		return padRecord{}, nil
	default:
		return nil, fmt.Errorf("unknown record type %d", payload[0])
	}
}
