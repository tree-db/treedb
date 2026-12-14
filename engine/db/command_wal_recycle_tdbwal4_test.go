package db

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/rootpublication"
)

func tdbwal4DBCountRecycleFiles(t *testing.T, walDir string) []string {
	t.Helper()
	entries, err := os.ReadDir(walDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		t.Fatalf("readdir %s: %v", walDir, err)
	}
	var out []string
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".wal-recycle-") {
			out = append(out, e.Name())
		}
	}
	return out
}

func TestCommandWALRecycleTDBWAL4_ParallelRetirementWithIdentityPinRegistry(t *testing.T) {
	if !commitlog.FixedWALCreationSupported() {
		t.Skip("fixed-container publication unsupported")
	}

	t.Run("parallel_retire_caps_pool_and_releases_identity_registry", func(t *testing.T) {
		walDir := t.TempDir()
		defer func() { _ = commitlog.DrainFixedWALRecyclePool(walDir) }()
		registry := rootpublication.NewIdentityPinRegistry()
		defer registry.Close()

		sizes := []int64{4_199_424, 4_199_424, 8 << 20, 16 << 20}
		decisions := make([]commandWALSegmentCleanupDecision, len(sizes))
		idsByPath := make(map[string]rootpublication.StableIdentity, len(sizes))
		for i, sz := range sizes {
			p := filepath.Join(walDir, commitlog.CommandSegmentName(0, uint64(i+1)))
			w, err := commitlog.NewFixedWriterWithCapacity(p, sz)
			if err != nil {
				t.Fatalf("NewFixedWriterWithCapacity(%d): %v", sz, err)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("close writer %d: %v", i, err)
			}
			f, err := os.Open(p)
			if err != nil {
				t.Fatalf("open %s: %v", p, err)
			}
			id, idErr := rootpublication.StableIdentityFromFile(f)
			info, statErr := f.Stat()
			if idErr != nil || statErr != nil {
				_ = f.Close()
				t.Fatalf("stat %s: %v %v", p, idErr, statErr)
			}
			// Simulate prior Observe + Pin + Release + Unobserve lifecycle on this inode.
			if err := registry.Observe(id); err != nil {
				_ = f.Close()
				t.Fatalf("Observe(%d): %v", i, err)
			}
			pin, err := registry.Pin(id)
			if err != nil {
				_ = f.Close()
				t.Fatalf("Pin(%d): %v", i, err)
			}
			pin.Release()
			if err := registry.Unobserve(id); err != nil {
				_ = f.Close()
				t.Fatalf("Unobserve(%d): %v", i, err)
			}
			idsByPath[p] = id
			decisions[i] = commandWALSegmentCleanupDecision{
				Path:     p,
				Size:     info.Size(),
				Covered:  true,
				file:     f,
				identity: id,
			}
		}

		got, err := removeCoveredCommandWALSegmentsWithRegistry(decisions, registry)
		if err != nil {
			t.Fatalf("removeCoveredCommandWALSegmentsWithRegistry: %v", err)
		}
		for i, d := range got {
			if !d.Removed || d.Error != "" {
				t.Fatalf("decision[%d]: removed=%v err=%q", i, d.Removed, d.Error)
			}
			if _, statErr := os.Stat(d.Path); !os.IsNotExist(statErr) {
				t.Fatalf("expected canonical segment %s gone, statErr=%v", d.Path, statErr)
			}
		}

		recycled := tdbwal4DBCountRecycleFiles(t, walDir)
		if len(recycled) != 2 {
			t.Fatalf("expected 2 recycled files (cap=2), got %d (%v)", len(recycled), recycled)
		}
		// Verify recycled inodes have ZERO stale pin/delete-lease/retired state in registry.
		var recycledBytes int64
		for _, name := range recycled {
			f, openErr := os.Open(filepath.Join(walDir, name))
			if openErr != nil {
				t.Fatalf("open recycled %s: %v", name, openErr)
			}
			id, idErr := rootpublication.StableIdentityFromFile(f)
			info, statErr := f.Stat()
			_ = f.Close()
			if idErr != nil || statErr != nil {
				t.Fatalf("stat recycled %s: %v %v", name, idErr, statErr)
			}
			recycledBytes += info.Size()
			if registry.IsRetired(id) {
				t.Fatalf("recycled inode %+v still marked retired in IdentityPinRegistry", id)
			}
			if err := registry.Observe(id); err != nil {
				t.Fatalf("re-Observe recycled inode %+v failed: %v", id, err)
			}
			pin, err := registry.Pin(id)
			if err != nil {
				t.Fatalf("re-Pin recycled inode %+v failed: %v", id, err)
			}
			pin.Release()
			if err := registry.Unobserve(id); err != nil {
				t.Fatalf("re-Unobserve recycled inode %+v failed: %v", id, err)
			}
		}
		if recycledBytes != (8<<20)+(16<<20) {
			t.Fatalf("recycledBytes=%d, want 8MiB+16MiB=%d", recycledBytes, (8<<20)+(16<<20))
		}
	})

	t.Run("dangling_observer_prevents_recycling_retired_inode", func(t *testing.T) {
		walDir := t.TempDir()
		defer func() { _ = commitlog.DrainFixedWALRecyclePool(walDir) }()
		registry := rootpublication.NewIdentityPinRegistry()
		defer registry.Close()

		p := filepath.Join(walDir, commitlog.CommandSegmentName(0, 1))
		w, err := commitlog.NewFixedWriterWithCapacity(p, 4_199_424)
		if err != nil {
			t.Fatalf("NewFixedWriterWithCapacity: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close writer: %v", err)
		}
		f, err := os.Open(p)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		id, idErr := rootpublication.StableIdentityFromFile(f)
		info, statErr := f.Stat()
		if idErr != nil || statErr != nil {
			_ = f.Close()
			t.Fatalf("stat: %v %v", idErr, statErr)
		}
		// Hold a dangling Observe so CommitDeleted keeps state.retired=true.
		if err := registry.Observe(id); err != nil {
			_ = f.Close()
			t.Fatalf("Observe: %v", err)
		}
		defer func() { _ = registry.Unobserve(id) }()

		decisions := []commandWALSegmentCleanupDecision{{
			Path:     p,
			Size:     info.Size(),
			Covered:  true,
			file:     f,
			identity: id,
		}}
		got, err := removeCoveredCommandWALSegmentsWithRegistry(decisions, registry)
		if err != nil {
			t.Fatalf("removeCoveredCommandWALSegmentsWithRegistry: %v", err)
		}
		if !got[0].Removed {
			t.Fatalf("expected Removed=true")
		}
		if recycled := tdbwal4DBCountRecycleFiles(t, walDir); len(recycled) != 0 {
			t.Fatalf("expected retired inode discarded (0 recycled files), got %v", recycled)
		}
	})
}

func TestCommandWALRecycleTDBWAL4_EndToEndReAdoptionCompactAndCloseZeroBloat(t *testing.T) {
	if !commitlog.FixedWALCreationSupported() {
		t.Skip("fixed-container publication unsupported")
	}
	if runtime.GOOS == "darwin" {
		// On macOS APFS, production DB selects apfs_stream by default rather than
		// preallocated fixed WAL containers. Still exercise orphan/close/compact
		// zero-bloat below; fixed recycle adoption is covered on Linux and in
		// commitlog tests.
	}

	dir := t.TempDir()
	walDir := WALDirPath(dir)

	// Pre-seed leftover recycle orphans before Open to verify clean orphan removal without ErrResourceOwnership.
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		t.Fatalf("mkdir wal: %v", err)
	}
	leftover := []string{
		".wal-recycle-11111111111111111111111111111111",
		".wal-recycle-22222222222222222222222222222222",
		".wal-recycle-33333333333333333333333333333333",
	}
	for _, name := range leftover {
		if err := os.WriteFile(filepath.Join(walDir, name), make([]byte, 8192), 0o600); err != nil {
			t.Fatalf("write leftover %s: %v", name, err)
		}
	}

	opts := Options{
		Dir:                dir,
		Durability:         DurabilityDurable,
		CommandWAL:         true,
		WALMaxSegmentBytes: 16 << 20,
	}
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open with leftover recycle orphans: %v", err)
	}
	if got := tdbwal4DBCountRecycleFiles(t, walDir); len(got) != 0 {
		_ = db.Close()
		t.Fatalf("expected Open to clean leftover recycle orphans, got %v", got)
	}

	// Write enough data across checkpoints/rotations to trigger fixed-WAL retirement + recycle adoption.
	val := bytes.Repeat([]byte("R"), 256)
	const rounds = 6
	const keysPerRound = 160
	for round := 0; round < rounds; round++ {
		b := db.NewBatch()
		for i := 0; i < keysPerRound; i++ {
			k := fmt.Sprintf("recycle-r%02d-k%04d", round, i)
			if err := b.Set([]byte(k), val); err != nil {
				_ = b.Close()
				_ = db.Close()
				t.Fatalf("Set: %v", err)
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			_ = db.Close()
			t.Fatalf("WriteSync round %d: %v", round, err)
		}
		_ = b.Close()
		if err := db.CheckpointAndConvergeCommandWAL(); err != nil {
			_ = db.Close()
			t.Fatalf("CheckpointAndConvergeCommandWAL round %d: %v", round, err)
		}
	}
	if runtime.GOOS == "linux" {
		// Verify that at least one active or retired WAL file in walDir used TDBWAL4
		// (i.e. recycled fixed-WAL adoption actually occurred across rotations).
		entries, err := os.ReadDir(walDir)
		if err != nil {
			_ = db.Close()
			t.Fatalf("readdir walDir: %v", err)
		}
		foundV4 := false
		for _, e := range entries {
			if e.IsDir() || !commitlog.IsCommandSegmentName(e.Name()) {
				continue
			}
			f, openErr := os.Open(filepath.Join(walDir, e.Name()))
			if openErr != nil {
				continue
			}
			var magic [8]byte
			_, _ = f.ReadAt(magic[:], 0)
			_ = f.Close()
			if string(magic[:]) == "TDBWAL\x04\x00" {
				foundV4 = true
				break
			}
		}
		if !foundV4 {
			_ = db.Close()
			t.Fatalf("expected active/rotated command WAL segment on Linux to adopt recycled TDBWAL4 container after checkpoints")
		}
	}

	// CompactStorage (both default and exhaustive) must leave 0 .wal-recycle-* files.
	if _, err := db.CompactStorage(context.Background(), CompactStorageOptions{}); err != nil {
		_ = db.Close()
		t.Fatalf("CompactStorage(default): %v", err)
	}
	if got := tdbwal4DBCountRecycleFiles(t, walDir); len(got) != 0 {
		_ = db.Close()
		t.Fatalf("expected 0 recycled files after CompactStorage(default), got %v", got)
	}

	// Write one more round and run CompactStorageExhaustive (which settles & cleans WAL).
	b := db.NewBatch()
	for i := 0; i < 64; i++ {
		k := fmt.Sprintf("post-compact-k%04d", i)
		if err := b.Set([]byte(k), val); err != nil {
			_ = b.Close()
			_ = db.Close()
			t.Fatalf("Set post-compact: %v", err)
		}
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		_ = db.Close()
		t.Fatalf("WriteSync post-compact: %v", err)
	}
	_ = b.Close()
	if _, err := db.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageExhaustive}); err != nil {
		_ = db.Close()
		t.Fatalf("CompactStorage(exhaustive): %v", err)
	}
	if got := tdbwal4DBCountRecycleFiles(t, walDir); len(got) != 0 {
		_ = db.Close()
		t.Fatalf("expected 0 recycled files after CompactStorage(exhaustive), got %v", got)
	}

	// Trigger one more rotation+cleanup before Close, then verify Close leaves 0 .wal-recycle-* files.
	b2 := db.NewBatch()
	if err := b2.Set([]byte("final-before-close"), val); err != nil {
		_ = b2.Close()
		_ = db.Close()
		t.Fatalf("Set final: %v", err)
	}
	if err := b2.WriteSync(); err != nil {
		_ = b2.Close()
		_ = db.Close()
		t.Fatalf("WriteSync final: %v", err)
	}
	_ = b2.Close()
	if err := db.CheckpointAndConvergeCommandWAL(); err != nil {
		_ = db.Close()
		t.Fatalf("CheckpointAndConvergeCommandWAL final: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := tdbwal4DBCountRecycleFiles(t, walDir); len(got) != 0 {
		t.Fatalf("expected 0 recycled files after DB.Close (0 B bloat), got %v", got)
	}

	// Reopen and verify all keys are intact.
	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	for round := 0; round < rounds; round++ {
		k := []byte(fmt.Sprintf("recycle-r%02d-k%04d", round, keysPerRound-1))
		got, err := reopened.Get(k)
		if err != nil || !bytes.Equal(got, val) {
			t.Fatalf("reopen Get(%s): err=%v len=%d", k, err, len(got))
		}
	}
	got, err := reopened.Get([]byte("final-before-close"))
	if err != nil || !bytes.Equal(got, val) {
		t.Fatalf("reopen Get(final-before-close): err=%v len=%d", err, len(got))
	}
}
