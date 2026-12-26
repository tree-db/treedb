package collections

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"testing"

	treedb "treedb.dev"
)

const (
	colStatOuterLeafBackingBytes      = "treedb.process.read_path.outer_leaf.cache.backing_bytes"
	colStatVlogGroupedRetainedBytes   = "treedb.vlog.grouped_frame_cache.retained_bytes"
	colStatCachedGroupedRetainedBytes = "treedb.cache.vlog_grouped_frame_cache.retained_bytes"
)

func colPurgeTestOptions(dir string) treedb.Options {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
	opts.IndexOuterLeavesInValueLog = true
	opts.LeafPageReadCacheEntries = 256
	opts.FlushThreshold = 64 << 20
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	opts.ValueLog.PointerThreshold = 256
	opts.ValueLog.Compression = treedb.ValueLogCompressionBlock
	opts.ValueLog.BlockCodec = treedb.ValueLogBlockSnappy
	opts.ValueLog.GroupedFrameCacheEntries = 64
	opts.ValueLog.GroupedFrameCacheMaxBytes = 16 << 20
	return opts
}

func colPurgeMustStatUint64(t *testing.T, stats map[string]string, key string) uint64 {
	t.Helper()
	raw, ok := stats[key]
	if !ok {
		t.Fatalf("missing stat key %q", key)
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		t.Fatalf("parse stat %q=%q: %v", key, raw, err)
	}
	return v
}

func colPurgeDocID(i int) []byte {
	return []byte(fmt.Sprintf("doc-%06d", i))
}

func colPurgeDocPayload(i int) []byte {
	body := strings.Repeat("compressible-collection-json-payload-", 64) // >2 KiB
	return []byte(fmt.Sprintf(`{"_id":"doc-%06d","group":"g-%02d","payload":%q}`, i, i%8, body))
}

func TestCollectionManagerPurgeReadCaches(t *testing.T) {
	var nilMgr *CollectionManager
	if nilMgr.HasRetainedReadCaches() {
		t.Fatal("nil *CollectionManager reported HasRetainedReadCaches() == true")
	}
	nilMgr.PurgeReadCaches()

	t.Run("OpenBackendWithCachedLeafLog_LegacyDB", func(t *testing.T) {
		dir := t.TempDir()
		opts := colPurgeTestOptions(dir)
		backend, cleanup, statsFn, err := treedb.OpenBackendWithCachedLeafLogStats(opts)
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLogStats: %v", err)
		}
		backendClosed := false
		defer func() {
			if !backendClosed {
				_ = cleanup()
			}
		}()

		mgr := NewCollectionManager(backend)
		mgrClosed := false
		defer func() {
			if !mgrClosed {
				_ = mgr.Close()
			}
		}()
		if mgr.db == nil || mgr.nativeJSON != nil {
			t.Fatalf("expected legacy CollectionManager (m.db != nil && m.nativeJSON == nil), got db=%v nativeJSON=%v", mgr.db != nil, mgr.nativeJSON != nil)
		}

		verifyCollectionManagerPurgeLifecycle(t, mgr, backend.Checkpoint, statsFn)

		if err := mgr.Close(); err != nil {
			t.Fatalf("mgr.Close: %v", err)
		}
		mgrClosed = true
		if mgr.HasRetainedReadCaches() {
			t.Fatal("closed CollectionManager reported HasRetainedReadCaches() == true")
		}
		mgr.PurgeReadCaches()

		if err := cleanup(); err != nil {
			t.Fatalf("cleanup: %v", err)
		}
		backendClosed = true
	})

	t.Run("Open_NativeSemanticBackend", func(t *testing.T) {
		dir := t.TempDir()
		opts := colPurgeTestOptions(dir)
		opts.MemtableMode = "cow_btree"
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		ownerClosed := false
		defer func() {
			if !ownerClosed {
				_ = owner.Close()
			}
		}()

		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		mgr := NewCollectionManager(backend)
		mgrClosed := false
		defer func() {
			if !mgrClosed {
				_ = mgr.Close()
			}
		}()
		if mgr.db != nil || mgr.nativeJSON == nil || mgr.nativeJSON.db != backend {
			t.Fatalf("expected native semantic CollectionManager (m.db == nil && m.nativeJSON != nil), got db=%v nativeJSON=%v", mgr.db != nil, mgr.nativeJSON != nil)
		}

		verifyCollectionManagerPurgeLifecycle(t, mgr, owner.Checkpoint, owner.Stats)

		if err := mgr.Close(); err != nil {
			t.Fatalf("mgr.Close: %v", err)
		}
		mgrClosed = true
		if mgr.HasRetainedReadCaches() {
			t.Fatal("closed native CollectionManager reported HasRetainedReadCaches() == true")
		}
		mgr.PurgeReadCaches()

		if err := owner.Close(); err != nil {
			t.Fatalf("owner.Close: %v", err)
		}
		ownerClosed = true
	})
}

func verifyCollectionManagerPurgeLifecycle(
	t *testing.T,
	mgr *CollectionManager,
	checkpointFn func() error,
	statsFn func() map[string]string,
) {
	t.Helper()

	meta := &CollectionMeta{
		Name: "docs",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
		Indexes: []IndexDefinition{
			{Name: "group_idx", Field: "group", ValueType: IndexValueString},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const numDocs = 200
	for i := 0; i < numDocs; i++ {
		if _, err := col.Insert(colPurgeDocID(i), colPurgeDocPayload(i)); err != nil {
			t.Fatalf("Insert(%d): %v", i, err)
		}
	}
	if err := mgr.FlushAll(); err != nil {
		t.Fatalf("FlushAll: %v", err)
	}
	if err := checkpointFn(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	warmDocs := func() {
		t.Helper()
		for pass := 0; pass < 2; pass++ {
			for i := 0; i < numDocs; i++ {
				got, err := col.Get(colPurgeDocID(i))
				if err != nil {
					t.Fatalf("col.Get(%d) pass %d: %v", i, pass, err)
				}
				if want := colPurgeDocPayload(i); !bytes.Equal(got, want) {
					t.Fatalf("col.Get(%d) pass %d mismatch", i, pass)
				}
			}
		}
	}
	warmDocs()

	if !mgr.HasRetainedReadCaches() {
		t.Fatal("expected mgr.HasRetainedReadCaches() == true after warming reads")
	}
	before := statsFn()
	for _, key := range []string{
		colStatOuterLeafBackingBytes,
		colStatVlogGroupedRetainedBytes,
		colStatCachedGroupedRetainedBytes,
	} {
		if v := colPurgeMustStatUint64(t, before, key); v == 0 {
			t.Fatalf("expected %s > 0 after warming collection reads, got 0", key)
		}
	}

	mgr.PurgeReadCaches()
	if mgr.HasRetainedReadCaches() {
		t.Fatal("expected mgr.HasRetainedReadCaches() == false after PurgeReadCaches()")
	}
	after := statsFn()
	for _, key := range []string{
		colStatOuterLeafBackingBytes,
		colStatVlogGroupedRetainedBytes,
		colStatCachedGroupedRetainedBytes,
	} {
		if got := after[key]; got != "0" {
			t.Fatalf("expected %s == \"0\" after mgr.PurgeReadCaches(), got %q", key, got)
		}
	}

	if allocs := testing.AllocsPerRun(50, func() {
		if mgr.HasRetainedReadCaches() {
			t.Fatal("expected mgr.HasRetainedReadCaches() == false when empty")
		}
		mgr.PurgeReadCaches()
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs/op on empty *CollectionManager HasRetainedReadCaches/PurgeReadCaches, got %v", allocs)
	}

	warmDocs()
	if !mgr.HasRetainedReadCaches() {
		t.Fatal("expected mgr.HasRetainedReadCaches() == true after re-warming collection reads")
	}
}
