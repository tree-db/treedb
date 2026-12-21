package caching

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	backenddb "treedb.dev/engine/db"
)

type guardBackend09 struct {
	*mockDirBackend
	real        *backenddb.DB
	calls       int
	vacuumCalls int
	vacuumErr   error
	fail        error
}

func (b *guardBackend09) CheckpointSparseDecision(size uint64) (map[string]string, bool, error) {
	b.calls++
	if b.fail != nil {
		return nil, false, b.fail
	}
	return b.real.CheckpointSparseDecision(size)
}
func (b *guardBackend09) VacuumIndexOnline(ctx context.Context) error {
	b.vacuumCalls++
	err := b.real.VacuumIndexOnline(ctx)
	b.vacuumErr = err
	return err
}

func TestPrefixGuardReclaim09(t *testing.T) {
	t.Setenv(envDisableCheckpointAutoVacuum, "0")
	dir := t.TempDir()
	opts := backenddb.Options{Dir: dir, DisableBackgroundPrune: true}
	real, err := backenddb.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	key := []byte("survivor")
	if err = real.Set(key, []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err = real.Close(); err != nil {
		t.Fatal(err)
	}
	index := filepath.Join(dir, "index.db")
	if err = os.Truncate(index, 128<<20); err != nil {
		t.Fatal(err)
	}
	real, err = backenddb.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer real.Close()
	before, err := os.Stat(index)
	if err != nil {
		t.Fatal(err)
	}
	b := &guardBackend09{mockDirBackend: &mockDirBackend{MockBackend: NewMockBackend(), dir: dir}, real: real, fail: errors.New("injected report failure")}
	d := &DB{backend: b}
	if err = d.maybeVacuumSparseIndexOnCheckpoint(false); err != b.fail {
		t.Fatal(err)
	}
	b.fail = nil
	for i := 1; i <= 8; i++ {
		d.checkpointRuns.Store(uint64(i))
		if err = d.maybeVacuumSparseIndexOnCheckpoint(false); err != nil {
			t.Fatal(err)
		}
		if b.calls != 1+i/8 {
			t.Fatal("cadence", i, b.calls)
		}
	}
	after, err := os.Stat(index)
	if err != nil {
		t.Fatal(err)
	}
	t.Log("bytes", before.Size(), after.Size(), "vacuum", d.checkpointAutoVacuumRuns.Load(), "vacuumCalls", b.vacuumCalls, "vacuumErr", b.vacuumErr)
	if b.vacuumCalls != 1 {
		t.Fatalf("expected 1 vacuum attempt, got %d", b.vacuumCalls)
	}
	if runtime.GOOS == "windows" {
		if !errors.Is(b.vacuumErr, backenddb.ErrVacuumUnsupported) || d.checkpointAutoVacuumRuns.Load() != 0 || after.Size() != before.Size() {
			t.Fatalf("unexpected windows unsupported-vacuum outcome: err=%v runs=%d before=%d after=%d", b.vacuumErr, d.checkpointAutoVacuumRuns.Load(), before.Size(), after.Size())
		}
	} else if b.vacuumErr != nil || after.Size() >= before.Size() || d.checkpointAutoVacuumRuns.Load() != 1 {
		t.Fatal("did not reclaim")
	}
	if v, e := real.Get(key); e != nil || string(v) != "one" {
		t.Fatal(v, e)
	}
}
