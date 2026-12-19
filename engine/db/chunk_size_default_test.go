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
	opts := Options{
		Dir:                        t.TempDir(),
		ChunkSize:                  defaultChunkSize,
		CommandWAL:                 true,
		Durability:                 DurabilityWALOnRelaxed,
		IndexOuterLeavesInValueLog: true,
	}
	want := int64(defaultChunkSize)
	if runtime.GOOS == "windows" {
		if granularity := pager.MappingOffsetGranularity(); granularity > 0 && want%granularity == 0 {
			want = granularity
		}
	}
	for _, readOnly := range []bool{false, true, false} {
		opts.ReadOnly = readOnly
		d, err := Open(opts)
		if err != nil {
			t.Fatalf("Open(readOnly=%t): %v", readOnly, err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close(readOnly=%t): %v", readOnly, err)
		}
		info, err := os.Stat(filepath.Join(opts.Dir, "index.db"))
		if err != nil {
			t.Fatal(err)
		}
		if got := info.Size(); got != want {
			t.Fatalf("index.db size after Open(readOnly=%t) = %d, want %d", readOnly, got, want)
		}
	}
}
