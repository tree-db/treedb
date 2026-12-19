package db

import (
	"bytes"
	"context"
	"errors"
	"os"
	"sync/atomic"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/rootpublication"
)

func noPackPromotion() bool { return !rootpublication.StableRelativeNamespaceSupported() }

// Snapshot the actual workload before an unsupported promotion. Verify the
// entire ordered key/value stream again after refusal, including EOF.
func packRefusalWitness(t *testing.T, d *DB) func(*DB) {
	t.Helper()
	if !noPackPromotion() {
		return nil
	}
	type row struct{ k, v string }
	var rows []row
	scan := func(db *DB, compare bool) {
		t.Helper()
		it, err := db.Iterator(nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer closeNoErr(t, it)
		i := 0
		for ; it.Valid(); it.Next() {
			r := row{string(it.Key()), string(it.Value())}
			if !compare {
				rows = append(rows, r)
			} else if i >= len(rows) || rows[i] != r {
				t.Fatalf("pack refusal changed row %d", i)
			}
			i++
		}
		if err := it.Error(); err != nil {
			t.Fatal(err)
		}
		if i == 0 || i != len(rows) {
			t.Fatalf("rows %d, expected nonempty %d", i, len(rows))
		}
	}
	scan(d, false)
	return func(db *DB) { scan(db, true) }
}
func requirePackRefusal(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) || errors.Is(err, ErrRecoveryRequired) || !bytes.Contains([]byte(err.Error()), []byte("leaf generation pack promotion")) {
		t.Fatalf("expected unsupported leaf promotion, got %v", err)
	}
}
func verifyDirectPackRefusal(t *testing.T, d *DB, verify func(*DB), stats LeafGenerationPackStats, err error) {
	t.Helper()
	requirePackRefusal(t, err)
	if len(stats.CreatedFileIDs) != 0 || stats.CopyAttempts != 0 {
		t.Fatalf("unexpected pack work: %+v", stats)
	}
	verify(d)
}
func verifyRebaseRefusal(t *testing.T, d *DB, log *rewriteWriter, encrypted bool, keys int) {
	t.Helper()
	dir := d.dir
	closed := false
	defer func() {
		if !closed {
			closeLeafGenerationPackPublicationTestDB(t, d, log)
		}
	}()
	writeLeafGenerationKeys(t, d, "sealed", keys, 'a')
	path, fid := currentLeafSegmentOrFatal(t, log)
	if err := log.rotateLeaf(); err != nil {
		t.Fatal(err)
	}
	writeLeafGenerationKeyRange(t, d, "sealed", 0, keys/2, 'b')
	writeLeafGenerationKeys(t, d, "active", 32, 'c')
	gen := findLeafGenerationByFileID(t, loadLeafGenerationManifestOrFatal(t, dir), page.ValueLogSegmentID(fid))
	before, err := os.ReadFile(path)
	if err != nil || len(before) == 0 {
		t.Fatalf("sealed source: %v", err)
	}
	verify := packRefusalWitness(t, d)
	var copied atomic.Bool
	restore := registerLeafGenerationPackCopyHook(func(leafGenerationPackCopyEvent) { copied.Store(true) })
	defer restore()
	stats, err := d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{GenerationIDs: []uint64{gen.GenerationID}, Force: true, Sync: true})
	verifyDirectPackRefusal(t, d, verify, stats, err)
	if copied.Load() {
		t.Fatal("copy began despite unsupported promotion")
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("sealed source changed: %v", err)
	}
	closed = true
	closeLeafGenerationPackPublicationTestDB(t, d, log)
	opts := leafGenerationPackPublicationTestOptions(dir)
	if encrypted {
		opts.EncryptionKeyRing = newTestEncryptionKeyRing(t, 1, 0x54)
	}
	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("reopen refused pack: %v", err)
	}
	defer closeNoErr(t, reopened)
	verify(reopened)
}
