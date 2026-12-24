package collections

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	treedb "treedb.dev"
)

func openNativeTypedBalanceFixture(t *testing.T, dir string) (*treedb.DB, *CollectionManager, *Collection) {
	t.Helper()
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.MaxWALBytes = -1
	database, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	handle, err := database.NativeSemanticBackend()
	if err != nil {
		_ = database.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	manager := NewCollectionManager(handle)
	if _, _, err := manager.CreateCollectionWithStatus(CollectionMeta{
		Name: "events",
		Options: CollectionOptions{
			ColumnStore: &ColumnStoreConfig{
				Enabled: true,
				Columns: []ColumnStoreColumn{
					{Name: "label", Path: "label", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerRowAsset},
					{Name: "vec", Path: "vec", ValueType: ColumnStoreValueFloat32Vector, VectorDims: 4, Owner: TypedStorageOwnerColumnPart},
				},
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
			},
		},
	}); err != nil {
		_ = manager.Close()
		_ = database.Close()
		t.Fatalf("CreateCollectionWithStatus(events): %v", err)
	}
	col, err := manager.OpenCollection("events")
	if err != nil {
		_ = manager.Close()
		_ = database.Close()
		t.Fatalf("OpenCollection(events): %v", err)
	}
	return database, manager, col
}

func TestCollectionSetBalanceProfile_Native(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	database, manager, col := openNativeTypedBalanceFixture(t, dir)

	// Invalid profile rejected.
	if err := col.SetBalanceProfile(ctx, CompressionBalanceProfile(255)); err == nil {
		t.Fatalf("expected error for invalid balance profile")
	}

	// Non-column native collection rejected cleanly.
	if _, _, err := manager.CreateCollectionWithStatus(CollectionMeta{
		Name:    "plain_docs",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection plain_docs: %v", err)
	}
	plainCol, err := manager.OpenCollection("plain_docs")
	if err != nil {
		t.Fatalf("OpenCollection plain_docs: %v", err)
	}
	if err := plainCol.SetBalanceProfile(ctx, CompressionBalanceReadLatency); err == nil {
		t.Fatalf("expected error for SetBalanceProfile on non-column native collection")
	}

	// Seed rows so active manifest exists.
	if _, _, err := col.InsertTypedBatchWithStats(
		[][]byte{[]byte("a"), []byte("b")},
		[][]byte{[]byte(`{"id":"a","note":"alpha"}`), []byte(`{"id":"b","note":"beta"}`)},
		[]TypedColumnBatch{
			{Name: "label", Strings: []string{"l1", "l2"}},
			{Name: "vec", Float32Vectors: [][]float32{{1, 0, 0, 0}, {0, 1, 0, 0}}},
		},
	); err != nil {
		t.Fatalf("InsertTypedBatchWithStats: %v", err)
	}
	if err := database.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Update balance profile durably on native collection.
	if err := col.SetBalanceProfile(ctx, CompressionBalanceBestCompressionBoundedSlow); err != nil {
		t.Fatalf("SetBalanceProfile(best_compression_bounded_slow): %v", err)
	}
	if got := col.Meta().Options.ColumnStore.BalanceProfile; got != CompressionBalanceBestCompressionBoundedSlow {
		t.Fatalf("col.Meta().BalanceProfile = %s, want %s", got, CompressionBalanceBestCompressionBoundedSlow)
	}
	// Repeating the same profile is a clean no-op.
	if err := col.SetBalanceProfile(ctx, CompressionBalanceBestCompressionBoundedSlow); err != nil {
		t.Fatalf("repeat SetBalanceProfile: %v", err)
	}

	// Close and reopen to confirm WAL + catalog persistence.
	if err := manager.Close(); err != nil {
		t.Fatalf("manager.Close: %v", err)
	}
	if err := database.Close(); err != nil {
		t.Fatalf("database.Close: %v", err)
	}
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.MaxWALBytes = -1
	reopened, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("reopen treedb.Open: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	handle, err := reopened.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("reopen NativeSemanticBackend: %v", err)
	}
	reMgr := NewCollectionManager(handle)
	defer func() { _ = reMgr.Close() }()
	reCol, err := reMgr.OpenCollection("events")
	if err != nil {
		t.Fatalf("reopen OpenCollection(events): %v", err)
	}
	if got := reCol.Meta().Options.ColumnStore.BalanceProfile; got != CompressionBalanceBestCompressionBoundedSlow {
		t.Fatalf("reopened BalanceProfile = %s, want %s", got, CompressionBalanceBestCompressionBoundedSlow)
	}
	// Verify rows survived intact.
	got, err := reCol.Get([]byte("a"))
	if err != nil {
		t.Fatalf("reopened Get(a): %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(got, &doc); err != nil || doc["label"] != "l1" || doc["note"] != "alpha" {
		t.Fatalf("reopened row a = %s err=%v", got, err)
	}
}

func TestNativeColumnStoreCompact_MergeInsertOnlyAndOverrides(t *testing.T) {
	ctx := context.Background()
	database, manager, col := openNativeTypedBalanceFixture(t, t.TempDir())
	defer func() {
		_ = manager.Close()
		_ = database.Close()
	}()

	// Insert two disjoint insert-only checkpoints so PhysicalMutationParts == 0
	// and there are 2 distinct data part generations.
	if _, _, err := col.InsertTypedBatchWithStats(
		[][]byte{[]byte("a"), []byte("b")},
		[][]byte{[]byte(`{"id":"a","note":"alpha"}`), []byte(`{"id":"b","note":"beta"}`)},
		[]TypedColumnBatch{
			{Name: "label", Strings: []string{"l1", "l2"}},
			{Name: "vec", Float32Vectors: [][]float32{{1, 0, 0, 0}, {0, 1, 0, 0}}},
		},
	); err != nil {
		t.Fatalf("insert batch 1: %v", err)
	}
	if err := database.Checkpoint(); err != nil {
		t.Fatalf("checkpoint 1: %v", err)
	}
	if _, _, err := col.InsertTypedBatchWithStats(
		[][]byte{[]byte("c"), []byte("d")},
		[][]byte{[]byte(`{"id":"c","note":"gamma"}`), []byte(`{"id":"d","note":"delta"}`)},
		[]TypedColumnBatch{
			{Name: "label", Strings: []string{"l3", "l4"}},
			{Name: "vec", Float32Vectors: [][]float32{{0, 0, 1, 0}, {0, 0, 0, 1}}},
		},
	); err != nil {
		t.Fatalf("insert batch 2: %v", err)
	}
	if err := database.Checkpoint(); err != nil {
		t.Fatalf("checkpoint 2: %v", err)
	}
	if cfg := col.Meta().Options.ColumnStore; cfg.PhysicalMutationParts != 0 {
		t.Fatalf("expected insert-only fixture, got PhysicalMutationParts=%d", cfg.PhysicalMutationParts)
	}

	// MergeInsertOnlyParts merges the two insert-only parts.
	stats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{MergeInsertOnlyParts: true})
	if err != nil {
		t.Fatalf("ColumnStoreCompact(MergeInsertOnlyParts): %v", err)
	}
	if !stats.Compacted || stats.NewGeneration <= stats.PreviousGeneration {
		t.Fatalf("expected multi-part insert-only compaction, got %+v", stats)
	}

	// Calling MergeInsertOnlyParts again on a single insert-only part is a clean no-op.
	noopStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{MergeInsertOnlyParts: true})
	if err != nil {
		t.Fatalf("repeat ColumnStoreCompact(MergeInsertOnlyParts): %v", err)
	}
	if noopStats.Compacted {
		t.Fatalf("expected no-op on already-merged single part, got %+v", noopStats)
	}

	// Explicit BalanceProfile override rewrites without mutating persisted meta.
	if err := col.SetBalanceProfile(ctx, CompressionBalanceReadLatency); err != nil {
		t.Fatalf("SetBalanceProfile(read_latency): %v", err)
	}
	overrideStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		BalanceProfile:         CompressionBalanceBestCompressionBoundedSlow,
		OverrideBalanceProfile: true,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact(BalanceProfile override): %v", err)
	}
	if !overrideStats.Compacted {
		t.Fatalf("expected override compaction rewrite, got %+v", overrideStats)
	}
	if got := col.Meta().Options.ColumnStore.BalanceProfile; got != CompressionBalanceReadLatency {
		t.Fatalf("override mutated persisted BalanceProfile to %s, want %s", got, CompressionBalanceReadLatency)
	}

	// Explicit OverrideBalanceProfile with Auto rewrites without mutating persisted meta.
	autoStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		BalanceProfile:         CompressionBalanceAuto,
		OverrideBalanceProfile: true,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact(OverrideBalanceProfile=true, Auto): %v", err)
	}
	if !autoStats.Compacted {
		t.Fatalf("expected explicit Auto override compaction rewrite, got %+v", autoStats)
	}
	if got := col.Meta().Options.ColumnStore.BalanceProfile; got != CompressionBalanceReadLatency {
		t.Fatalf("explicit Auto override mutated persisted BalanceProfile to %s, want %s", got, CompressionBalanceReadLatency)
	}

	// CompressionGoal override works cleanly on native.
	goalStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		CompressionGoal: CompressionGoalWriteSpeed,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact(CompressionGoalWriteSpeed): %v", err)
	}
	if !goalStats.Compacted {
		t.Fatalf("expected CompressionGoalWriteSpeed compaction rewrite, got %+v", goalStats)
	}

	// Invalid AutoCodecProfile is rejected before native dispatch.
	if _, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{AutoCodecProfile: "not-a-valid-profile"}); err == nil {
		t.Fatalf("expected error for invalid AutoCodecProfile")
	}

	// Verify conflicting overrides still fail cleanly.
	if _, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		BalanceProfile:  CompressionBalanceReadLatency,
		CompressionGoal: CompressionGoalWriteSpeed,
	}); err == nil || errors.Is(err, errCollectionDBNil) {
		t.Fatalf("expected clean conflict error, got %v", err)
	}

	// Verify all 4 rows remain readable with intact values.
	for _, tc := range []struct{ id, label, note string }{
		{"a", "l1", "alpha"},
		{"b", "l2", "beta"},
		{"c", "l3", "gamma"},
		{"d", "l4", "delta"},
	} {
		raw, err := col.Get([]byte(tc.id))
		if err != nil {
			t.Fatalf("Get(%s): %v", tc.id, err)
		}
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil || doc["label"] != tc.label || doc["note"] != tc.note {
			t.Fatalf("row %s = %s err=%v", tc.id, raw, err)
		}
	}
}
