package collections

import (
	"context"
	"testing"
)

func TestCollectionSetBalanceProfilePreservesSchemaHashAndPersistsAcrossReopen(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, mgr := ac2OpenDB(t, dir, true)

	cfg := ac2TieredAutoCodecConfig(TypedColumnTieredAutoCodec, "")
	col := ac2CreateCollection(t, mgr, "bp_meta", cfg)
	origHash := col.Meta().Options.ColumnStore.SchemaHash

	ids, docs, _ := ac2MakeMixedDocs(0, 256, 4242)
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	profiles := []CompressionBalanceProfile{
		CompressionBalanceBestCompressionBoundedSlow,
		CompressionBalanceOff,
		CompressionBalanceReadLatency,
		CompressionBalanceAuto,
	}
	for _, p := range profiles {
		if err := col.SetBalanceProfile(ctx, p); err != nil {
			t.Fatalf("SetBalanceProfile(%s): %v", p, err)
		}
		meta := col.Meta()
		if got := meta.Options.ColumnStore.BalanceProfile; got != p {
			t.Fatalf("Meta().BalanceProfile = %s, want %s", got, p)
		}
		if gotHash := meta.Options.ColumnStore.SchemaHash; gotHash != origHash {
			t.Fatalf("SchemaHash changed on SetBalanceProfile(%s): %x -> %x", p, origHash, gotHash)
		}
		// Pre-existing parts must remain readable without schema_version mismatch.
		if _, err := col.InspectTypedColumnPartMetadata(ctx); err != nil {
			t.Fatalf("InspectTypedColumnPartMetadata after SetBalanceProfile(%s): %v", p, err)
		}
	}

	// Set non-auto profile, reopen DB, verify persistence and SchemaHash stability.
	if err := col.SetBalanceProfile(ctx, CompressionBalanceBestCompressionBoundedSlow); err != nil {
		t.Fatalf("SetBalanceProfile(best_compression_bounded_slow): %v", err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}

	d2, mgr2 := ac2OpenDB(t, dir, false)
	defer func() {
		_ = mgr2.Close()
		_ = d2.Close()
	}()
	col2, err := mgr2.OpenCollection("bp_meta")
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}
	meta2 := col2.Meta()
	if got := meta2.Options.ColumnStore.BalanceProfile; got != CompressionBalanceBestCompressionBoundedSlow {
		t.Fatalf("reopened BalanceProfile = %s, want best_compression_bounded_slow", got)
	}
	if gotHash := meta2.Options.ColumnStore.SchemaHash; gotHash != origHash {
		t.Fatalf("reopened SchemaHash = %x, want %x", gotHash, origHash)
	}
	if _, err := col2.InspectTypedColumnPartMetadata(ctx); err != nil {
		t.Fatalf("InspectTypedColumnPartMetadata after reopen: %v", err)
	}
}
