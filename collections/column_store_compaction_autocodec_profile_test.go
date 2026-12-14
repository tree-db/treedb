package collections

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"treedb.dev/internal/typedcolumn"
)

func testCompactAutoCodecProfileInsertParts(t *testing.T, col *Collection, numParts, rowsPerPart int) {
	t.Helper()
	domains := []string{
		"shop-alpha.example.com",
		"shop-beta.example.com",
		"news-gamma.example.com",
		"media-delta.example.com",
		"portal-epsilon.example.com",
		"docs-zeta.example.com",
	}
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			idx := p*rowsPerPart + i
			ids[i] = []byte(fmt.Sprintf("acp-%07d", idx))
			dom := domains[(idx/16)%len(domains)]
			payload := map[string]any{
				"time_us":   int64(1736000000000000) + int64(idx)*1000,
				"minlz_val": int64((idx / 8) * 17),
				"zstd_tag":  fmt.Sprintf("https://%s/articles/category-%02d/item-%05d?utm_source=search&ref=%02d", dom, idx%12, idx%2000, idx%19),
				"entropy":   int64(idx*2654435761) ^ int64(idx<<13),
			}
			b, err := json.Marshal(payload)
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			docs[i] = b
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}
}

func testCompactAutoCodecTotalPartBytes(t *testing.T, col *Collection) int64 {
	t.Helper()
	state, closeState, err := col.loadColumnStoreCompactionState(context.Background())
	if err != nil {
		t.Fatalf("loadColumnStoreCompactionState: %v", err)
	}
	defer closeState()
	var total int64
	for _, rec := range state.records {
		if !strings.HasPrefix(string(rec.key), string(columnManifestPartRecordPrefixBytes)) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			t.Fatalf("decodeColumnManifestPartRecord: %v", err)
		}
		if part.AssetRef.Kind == ColumnAssetKindTCS1TypedColumnPart && part.AssetRef.PartID == typedColumnPartAssetPartID {
			total += part.AssetRef.Length
		}
	}
	return total
}

func TestColumnStoreCompactAutoCodecProfilePropagation(t *testing.T) {
	ctx := context.Background()

	t.Run("invalid_profile_fails_closed", func(t *testing.T) {
		dir := t.TempDir()
		d, mgr := ac2OpenDB(t, dir, true)
		defer d.Close()
		col := ac2CreateCollection(t, mgr, "acp_invalid", ac2TieredAutoCodecConfig(TypedColumnTieredAutoCodec, ""))
		testCompactAutoCodecProfileInsertParts(t, col, 2, 64)

		_, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			GlobalSortMerge:      true,
			AutoCodecProfile:     "turbo_invalid",
		})
		if err == nil || !strings.Contains(err.Error(), "invalid auto_codec_profile") {
			t.Fatalf("err=%v want invalid auto_codec_profile", err)
		}
	})

	t.Run("global_sort_merge_default_balanced_then_upgrade_density", func(t *testing.T) {
		dir := t.TempDir()
		d, mgr := ac2OpenDB(t, dir, true)
		defer d.Close()
		col := ac2CreateCollection(t, mgr, "acp_gs", ac2TieredAutoCodecConfig(TypedColumnTieredAutoCodec, ""))
		testCompactAutoCodecProfileInsertParts(t, col, 4, 2048)

		// Default empty AutoCodecProfile must preserve "balanced" behavior.
		stBal, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			GlobalSortMerge:      true,
			TargetMergedPartRows: 16384,
		})
		if err != nil {
			t.Fatalf("ColumnStoreCompact(default balanced): %v", err)
		}
		if !stBal.Compacted {
			t.Fatalf("expected initial compaction to compact")
		}
		for gen, prof := range ac2InspectPartAutoCodecProfiles(t, col) {
			if prof != typedcolumn.AutoCodecBalanced.String() {
				t.Fatalf("gen=%d profile=%q want %q", gen, prof, typedcolumn.AutoCodecBalanced.String())
			}
		}
		balancedBytes := testCompactAutoCodecTotalPartBytes(t, col)

		// Single-part upgrade to "density" via ColumnStoreCompactOptions.AutoCodecProfile.
		stDen, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			GlobalSortMerge:      true,
			TargetMergedPartRows: 16384,
			AutoCodecProfile:     "density",
		})
		if err != nil {
			t.Fatalf("ColumnStoreCompact(density): %v", err)
		}
		if !stDen.Compacted {
			t.Fatalf("expected balanced -> density upgrade to compact")
		}
		for gen, prof := range ac2InspectPartAutoCodecProfiles(t, col) {
			if prof != typedcolumn.AutoCodecDensity.String() {
				t.Fatalf("gen=%d profile=%q want %q", gen, prof, typedcolumn.AutoCodecDensity.String())
			}
		}
		densityBytes := testCompactAutoCodecTotalPartBytes(t, col)
		t.Logf("GlobalSortMerge 8192 rows: balanced=%dB vs density=%dB", balancedBytes, densityBytes)
		if densityBytes > balancedBytes {
			t.Fatalf("expected density part bytes (%d) <= balanced part bytes (%d)", densityBytes, balancedBytes)
		}

		// Idempotent re-run with "density" must not recompact.
		stIdem, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			GlobalSortMerge:      true,
			TargetMergedPartRows: 16384,
			AutoCodecProfile:     "density",
		})
		if err != nil {
			t.Fatalf("ColumnStoreCompact(density idempotent): %v", err)
		}
		if stIdem.Compacted {
			t.Fatalf("expected second density compaction to be a no-op, got Compacted=true")
		}
	})

	t.Run("window_merge_and_single_tier_auto_profile_override", func(t *testing.T) {
		dir := t.TempDir()
		d, mgr := ac2OpenDB(t, dir, true)
		defer d.Close()
		cfg := ac2TieredAutoCodecConfig(TypedColumnCompressionPolicyDefault, "")
		cfg.TypedColumnCompression = ColumnStoreTypedColumnCompressionAuto
		cfg.TypedColumnSectionCompression = ColumnStoreTypedColumnCompressionAuto
		col := ac2CreateCollection(t, mgr, "acp_win", cfg)
		testCompactAutoCodecProfileInsertParts(t, col, 3, 512)

		// Passing AutoCodecProfile="density" on a single-tier AutoCodec collection
		// (without explicitly setting TypedColumnCompression) must upgrade to density.
		st, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			TargetMergedPartRows: 4096,
			AutoCodecProfile:     " DENSITY ",
		})
		if err != nil {
			t.Fatalf("ColumnStoreCompact(window density): %v", err)
		}
		if !st.Compacted {
			t.Fatalf("expected window merge compaction to compact")
		}
		for gen, prof := range ac2InspectPartAutoCodecProfiles(t, col) {
			if prof != typedcolumn.AutoCodecDensity.String() {
				t.Fatalf("gen=%d profile=%q want %q", gen, prof, typedcolumn.AutoCodecDensity.String())
			}
		}

		// Full rewrite with Force=true and AutoCodecProfile="speed" propagates too.
		stForce, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			Force:            true,
			AutoCodecProfile: "speed",
		})
		if err != nil {
			t.Fatalf("ColumnStoreCompact(force speed): %v", err)
		}
		if !stForce.Compacted {
			t.Fatalf("expected forced compaction to compact")
		}
		for gen, prof := range ac2InspectPartAutoCodecProfiles(t, col) {
			if prof != typedcolumn.AutoCodecSpeed.String() {
				t.Fatalf("gen=%d profile=%q want %q", gen, prof, typedcolumn.AutoCodecSpeed.String())
			}
		}
	})
}
