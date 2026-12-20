package caching

import (
	"errors"
	"os"
	"testing"

	backenddb "treedb.dev/engine/db"
)

type prefixBoundary09 struct {
	*mockDirBackend
	calls int
}

func (b *prefixBoundary09) CheckpointSparseDecision(size uint64) (map[string]string, bool, error) {
	b.calls++
	r, e := b.FragmentationReport()
	return r, false, e
}

func TestCheckpointPrefixBoundaries09(t *testing.T) {
	t.Setenv(envDisableCheckpointAutoVacuum, "0")
	failure := errors.New("preserve")
	for _, optional := range []bool{false, true} {
		for _, tc := range []struct {
			name                    string
			size                    int64
			auto, check, vac        bool
			reportErr, vacErr, want error
		}{
			{"absent", -1, false, false, false, nil, nil, nil},
			{"below", 64<<20 - 1, false, false, false, nil, nil, nil},
			{"min", 64 << 20, false, true, true, nil, nil, nil},
			{"automatic", 64 << 20, true, false, false, nil, nil, nil},
			{"equal", 72 << 20, false, true, false, nil, nil, nil},
			{"one-byte", 72<<20 + 1, false, true, true, nil, nil, nil},
			{"last", 512<<20 - 1, false, true, true, nil, nil, nil},
			{"max", 512 << 20, false, false, false, nil, nil, nil},
			{"unsupported", 80 << 20, false, true, true, nil, backenddb.ErrVacuumUnsupported, nil},
			{"caller", 80 << 20, false, true, true, nil, failure, failure},
			{"report", 80 << 20, false, true, false, failure, nil, failure},
		} {
			dir := t.TempDir()
			if tc.size >= 0 {
				f, e := os.Create(dir + "/index.db")
				if e != nil {
					t.Fatal(e)
				}
				if e = f.Truncate(tc.size); e != nil {
					t.Fatal(e)
				}
				if e = f.Close(); e != nil {
					t.Fatal(e)
				}
			}
			base := NewMockBackend()
			base.fragReport = map[string]string{"treedb.user.pages": "1", "treedb.system.pages": "1", "treedb.collection_roots.pages": "6140"}
			if tc.name == "min" {
				base.fragReport["treedb.collection_roots.pages"] = "0"
			}
			base.fragErr = tc.reportErr
			base.vacuumErr = tc.vacErr
			b := &prefixBoundary09{mockDirBackend: &mockDirBackend{MockBackend: base, dir: dir}}
			d := &DB{backend: b.mockDirBackend, indexOuterLeavesInValueLog: true}
			if optional {
				d.backend = b
			}
			for i := 0; i < 9; i++ {
				d.checkpointRuns.Store(uint64(i))
				e := d.maybeVacuumSparseIndexOnCheckpoint(tc.auto)
				want := tc.want
				if i%8 != 0 {
					want = nil
				}
				calls := 1 + i/8
				v := 0
				if tc.vac {
					v = calls
				}
				if e != want || base.vacuumCalls != v || (d.checkpointAutoVacuumLastCheckRun.Load() != 0) != tc.check {
					t.Fatal(tc.name, optional, i, e, base.vacuumCalls)
				}
			}
			t.Log(tc.name, optional, b.calls, base.vacuumCalls)
		}
	}
}
