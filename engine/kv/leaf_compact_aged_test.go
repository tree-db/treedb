package kv

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/internal/rootpublication"
)

// Each compact writes a new leaf pack. A subsequent full overwrite makes
// the previous pack unreachable, even when ordinary leaves also retire.
func TestCompactStorageRepeatedLeafPackRetirement(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("requires stable leaf-pack publication")
	}
	dir := t.TempDir()
	opts := OptionsForSemantic(ProfileNoWALFast, dir)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	open := func() *DB {
		t.Helper()
		db, err := Open(opts)
		check(err)
		return db
	}
	for round := 0; round < 4; round++ {
		for phase := 0; phase < 3; phase++ {
			db := open()
			for k := 0; k < 12; k++ {
				check(db.SetSync([]byte{byte(k)}, makePlanDebtPayload(k, round*3+phase)))
				check(db.Checkpoint())
			}
			check(db.Close())
		}
		db := open()
		stats, err := db.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageFull})
		check(err)
		check(db.Close())
		db = open()
		for k := 0; k < 12; k++ {
			got, err := db.Get([]byte{byte(k)})
			check(err)
			if !bytes.Equal(got, makePlanDebtPayload(k, round*3+2)) {
				t.Fatalf("round %d key %d changed", round, k)
			}
		}
		check(db.Close())
		files, err := filepath.Glob(filepath.Join(dir, "leaf_vlog", "*.log"))
		check(err)
		live := 0
		for _, name := range files {
			fi, err := os.Stat(name)
			check(err)
			if fi.Size() > 0 {
				live++
			}
		}
		t.Logf("round=%d files=%d gc=%+v", round, live, stats.LeafGenerationGC)
		if live != 1 {
			t.Fatalf("round %d retained %d nonempty leaf files: %v", round, live, files)
		}
	}
}
