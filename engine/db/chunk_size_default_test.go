package db

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"treedb.dev/internal/pager"
)

func TestOpen_DefaultChunkSize(t *testing.T) {
	dir := t.TempDir()

	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })

	if err := d.SetSync([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("SetSync: %v", err)
	}

	info, err := os.Stat(filepath.Join(dir, "index.db"))
	if err != nil {
		t.Fatalf("stat index.db: %v", err)
	}
	if got := info.Size(); got < defaultChunkSize || got%defaultChunkSize != 0 {
		t.Fatalf("index.db size=%d want a positive multiple of default chunk size %d", got, defaultChunkSize)
	}
}

func TestRelaxedLeafLogDefaultIndexChunk(t *testing.T) {
	base := Options{
		ChunkSize:                  defaultChunkSize,
		CommandWAL:                 true,
		Durability:                 DurabilityWALOnRelaxed,
		IndexOuterLeavesInValueLog: true,
	}
	defaultSize := int64(defaultChunkSize)
	if runtime.GOOS == "windows" {
		if granularity := pager.MappingOffsetGranularity(); granularity > 0 && defaultSize%granularity == 0 {
			defaultSize = granularity
		}
	}
	const customSize = 2 * defaultChunkSize
	for _, tc := range []struct {
		name                     string
		createChunk, reopenChunk int64
		wantCreate, wantReopen   int64
	}{
		{"default", 0, defaultChunkSize, defaultSize, defaultSize},
		{"custom", customSize, customSize, customSize, customSize},
		{"larger_existing_extent", customSize, defaultChunkSize, customSize, defaultSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := base
			opts.Dir = t.TempDir()
			checkOpen := func(name string, open func() (*DB, error), wantSize int64) {
				t.Helper()
				db, err := open()
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				got := db.chunkSize
				if err := db.Close(); err != nil {
					t.Fatalf("close after %s: %v", name, err)
				}
				if got != wantSize {
					t.Fatalf("%s chunk size = %d, want %d", name, got, wantSize)
				}
				info, err := os.Stat(filepath.Join(opts.Dir, indexFileName))
				if err != nil {
					t.Fatal(err)
				}
				if got := info.Size(); got != tc.wantCreate {
					t.Fatalf("index.db size after %s = %d, want %d", name, got, tc.wantCreate)
				}
			}
			opts.ChunkSize = tc.createChunk
			checkOpen("create", func() (*DB, error) { return Open(opts) }, tc.wantCreate)
			opts.ReadOnly, opts.ChunkSize = true, tc.reopenChunk
			checkOpen("read-only reopen", func() (*DB, error) { return Open(opts) }, tc.wantReopen)
			checkOpen("maintenance open", func() (*DB, error) { return openReadOnlyNoLock(opts) }, tc.wantReopen)
			opts.ReadOnly = false
			checkOpen("writable reopen", func() (*DB, error) { return Open(opts) }, tc.wantReopen)
		})
	}
	t.Run("primary_arena", func(t *testing.T) {
		opts := base
		opts.Dir, opts.IndexPrimaryDirectory = t.TempDir(), true
		checkChunk := func() {
			t.Helper()
			if err := resolveIndexChunkSize(&opts); err != nil {
				t.Fatal(err)
			}
			if got := opts.ChunkSize; got != defaultChunkSize {
				t.Fatalf("PRIMARY DATA chunk size = %d, want %d", got, defaultChunkSize)
			}
		}
		checkChunk()
		opts.IndexPrimaryDirectory = false
		// Presence selects PRIMARY on reopen. Chunk resolution precedes validation
		// of the arena's contents, so the entry only needs to exist for this check.
		if err := os.WriteFile(filepath.Join(opts.Dir, primaryIndexFileName), nil, 0600); err != nil {
			t.Fatal(err)
		}
		checkChunk()
	})
}
