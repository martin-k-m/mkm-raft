package storage

import (
	"path/filepath"
	"testing"

	"github.com/martin-k-m/quorum/internal/raft"
)

// BenchmarkAppend is one write with its fsync and nothing else: an entry of 100
// bytes. log-B/op is what it adds to the log. TMPDIR chooses the disk.
func BenchmarkAppend(b *testing.B) {
	s, err := Open(filepath.Join(b.TempDir(), "node.log"))
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	data := make([]byte, 100)
	b.ResetTimer()
	for i := range b.N {
		if err := s.AppendEntries(raft.Entry{Term: 1, Index: uint64(i + 1), Data: data}); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	size, err := s.f.Size()
	if err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(float64(size)/float64(b.N), "log-B/op")
}
