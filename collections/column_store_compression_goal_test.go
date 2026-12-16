package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"testing"

	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/typedcolumn"
)

func TestColumnStoreConfigCompressionGoalNormalizationAndValidation(t *testing.T) {
	baseCfg := ac2TieredAutoCodecConfig(TypedColumnCompressionPolicyDefault, "")
	baseCfg.CompressionGoal = CompressionGoalBalanced

	norm, err := normalizeColumnStoreConfig("cg_events", baseCfg)
	if err != nil {
		t.Fatalf("normalizeColumnStoreConfig(Balanced): %v", err)
	}
	if norm.CompressionGoal != CompressionGoalBalanced {
		t.Fatalf("CompressionGoal=%v want Balanced", norm.CompressionGoal)
	}
	if norm.CompressionPolicy != TypedColumnTieredAutoCodec {
		t.Fatalf("CompressionPolicy=%q want %q", norm.CompressionPolicy, TypedColumnTieredAutoCodec)
	}
	if norm.TypedColumnCompression != ColumnStoreTypedColumnCompressionAuto ||
		norm.TypedColumnSectionCompression != ColumnStoreTypedColumnCompressionAuto {
		t.Fatalf("expected auto compression/section, got (%q, %q)", norm.TypedColumnCompression, norm.TypedColumnSectionCompression)
	}

	// Idempotent re-normalization.
	renorm, err := normalizeColumnStoreConfig("cg_events", norm)
	if err != nil {
		t.Fatalf("re-normalizeColumnStoreConfig: %v", err)
	}
	if !columnStoreConfigEqual(norm, renorm) {
		t.Fatal("re-normalization was not idempotent")
	}

	// GoalOff resolves to None compression/section without TieredAutoCodec.
	offCfg := ac2TieredAutoCodecConfig(TypedColumnCompressionPolicyDefault, "")
	offCfg.CompressionGoal = CompressionGoalOff
	normOff, err := normalizeColumnStoreConfig("cg_events", offCfg)
	if err != nil {
		t.Fatalf("normalizeColumnStoreConfig(Off): %v", err)
	}
	if normOff.TypedColumnCompression != ColumnStoreTypedColumnCompressionNone ||
		normOff.TypedColumnSectionCompression != ColumnStoreTypedColumnCompressionNone ||
		normOff.CompressionPolicy != TypedColumnCompressionPolicyDefault {
		t.Fatalf("GoalOff normalized=(%q, %q, policy=%q) want (none, none, empty)",
			normOff.TypedColumnCompression, normOff.TypedColumnSectionCompression, normOff.CompressionPolicy)
	}

	// Distinct CompressionGoal affects equality and SchemaHash.
	denseCfg := ac2TieredAutoCodecConfig(TypedColumnCompressionPolicyDefault, "")
	denseCfg.CompressionGoal = CompressionGoalStorageDense
	normDense, err := normalizeColumnStoreConfig("cg_events", denseCfg)
	if err != nil {
		t.Fatalf("normalizeColumnStoreConfig(StorageDense): %v", err)
	}
	if columnStoreConfigEqual(norm, normDense) {
		t.Fatal("expected different CompressionGoal to fail equality")
	}
	if norm.SchemaHash == normDense.SchemaHash {
		t.Fatalf("expected CompressionGoal to affect SchemaHash (%x == %x)", norm.SchemaHash, normDense.SchemaHash)
	}

	// JSON round-trip preserves compression_goal.
	rawJSON, err := json.Marshal(normDense)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	var decoded ColumnStoreConfig
	if err := json.Unmarshal(rawJSON, &decoded); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if decoded.CompressionGoal != CompressionGoalStorageDense {
		t.Fatalf("JSON round-trip CompressionGoal=%v want StorageDense", decoded.CompressionGoal)
	}

	// Fail closed on invalid CompressionGoal across normalize, validate, policy, and disabled config.
	badCfg := ac2TieredAutoCodecConfig(TypedColumnCompressionPolicyDefault, "")
	badCfg.CompressionGoal = CompressionGoal(99)
	if _, err := normalizeColumnStoreConfig("cg_events", badCfg); err == nil {
		t.Fatal("expected invalid CompressionGoal to fail normalizeColumnStoreConfig")
	}
	badValidate := norm.copy()
	badValidate.CompressionGoal = CompressionGoal(99)
	if err := validateColumnStoreConfig("cg_events", badValidate); err == nil {
		t.Fatal("expected invalid CompressionGoal to fail validateColumnStoreConfig")
	}
	var badOpts typedColumnAdapterOptions
	if err := applyTypedColumnProductionCompressionPolicy(badValidate, false, &badOpts); !errors.Is(err, errTypedColumnProductionLayoutUnsupported) {
		t.Fatalf("applyTypedColumnProductionCompressionPolicy err=%v want errTypedColumnProductionLayoutUnsupported", err)
	}
	if _, err := normalizeColumnStoreConfig("cg_events", &ColumnStoreConfig{CompressionGoal: CompressionGoalBalanced}); err == nil {
		t.Fatal("expected non-zero CompressionGoal with Enabled=false to fail")
	}
}

func TestColumnStoreProductionPolicyBridgesToCompressPolicy(t *testing.T) {
	// L0 ingest under CompressionGoalBalanced -> TierGen0ColumnL0.
	l0Cfg := ColumnStoreConfig{
		CompressionGoal:               CompressionGoalBalanced,
		CompressionPolicy:             TypedColumnTieredAutoCodec,
		TypedColumnCompression:        ColumnStoreTypedColumnCompressionAuto,
		TypedColumnSectionCompression: ColumnStoreTypedColumnCompressionAuto,
	}
	var l0Opts typedColumnAdapterOptions
	if err := applyTypedColumnProductionCompressionPolicy(l0Cfg, false, &l0Opts); err != nil {
		t.Fatalf("L0 policy: %v", err)
	}
	if !l0Opts.AutoCodec || !l0Opts.AutoCodecOptions.HasGoal ||
		l0Opts.AutoCodecOptions.Goal != compresspolicy.GoalBalanced ||
		l0Opts.AutoCodecOptions.Tier != compresspolicy.TierGen0ColumnL0 ||
		l0Opts.AutoCodecOptions.Profile != typedcolumn.AutoCodecSpeed {
		t.Fatalf("L0 AutoCodecOptions=%+v want (HasGoal=true, Goal=Balanced, Tier=L0, Profile=speed)", l0Opts.AutoCodecOptions)
	}

	// L1 compaction under goal-driven config routes through AutoCodec Pareto
	// evaluation (allowCompactionZSTD=false) instead of forcing blind ZSTD.
	l1Cfg := l0Cfg.copy()
	allowZSTD := applyCompactionCompressionOverridesWithGoal(&l1Cfg, ColumnStoreTypedColumnCompressionZSTD, "", CompressionGoalBalanced)
	if allowZSTD {
		t.Fatal("goal-driven compaction must not force blind ZSTD")
	}
	var l1Opts typedColumnAdapterOptions
	if err := applyTypedColumnProductionCompressionPolicy(l1Cfg, true, &l1Opts); err != nil {
		t.Fatalf("L1 policy: %v", err)
	}
	if !l1Opts.AutoCodec || !l1Opts.AutoCodecOptions.HasGoal ||
		l1Opts.AutoCodecOptions.Goal != compresspolicy.GoalBalanced ||
		l1Opts.AutoCodecOptions.Tier != compresspolicy.TierGen1ColumnL1 ||
		l1Opts.AutoCodecOptions.Profile != typedcolumn.AutoCodecBalanced {
		t.Fatalf("L1 AutoCodecOptions=%+v want (HasGoal=true, Goal=Balanced, Tier=L1, Profile=balanced)", l1Opts.AutoCodecOptions)
	}

	// GoalReadLatency L1 never allows ZSTD.
	rlCfg := l0Cfg.copy()
	applyCompactionCompressionOverridesWithGoal(&rlCfg, "", "", CompressionGoalReadLatency)
	var rlOpts typedColumnAdapterOptions
	if err := applyTypedColumnProductionCompressionPolicy(rlCfg, false, &rlOpts); err != nil {
		t.Fatalf("ReadLatency L1 policy: %v", err)
	}
	if !rlOpts.AutoCodec || rlOpts.AutoCodecOptions.Goal != compresspolicy.GoalReadLatency || rlOpts.AutoCodecOptions.Tier != compresspolicy.TierGen1ColumnL1 {
		t.Fatalf("ReadLatency L1 AutoCodecOptions=%+v", rlOpts.AutoCodecOptions)
	}
	if compresspolicy.ResolveColumnarSpec(compresspolicy.Intent{
		Goal: rlOpts.AutoCodecOptions.Goal,
		Tier: rlOpts.AutoCodecOptions.Tier,
	}, 64<<10).AllowZSTD {
		t.Fatal("ReadLatency L1 must disallow ZSTD")
	}

	// GoalOff disables compression completely even if allowCompactionZSTD=true.
	offCfg := ColumnStoreConfig{
		CompressionGoal:               CompressionGoalOff,
		TypedColumnCompression:        ColumnStoreTypedColumnCompressionNone,
		TypedColumnSectionCompression: ColumnStoreTypedColumnCompressionNone,
	}
	var offOpts typedColumnAdapterOptions
	if err := applyTypedColumnProductionCompressionPolicy(offCfg, true, &offOpts); err != nil {
		t.Fatalf("Off policy: %v", err)
	}
	if offOpts.AutoCodec || offOpts.SectionAutoCodec ||
		offOpts.DefaultCompression != typedcolumn.CompressionNone ||
		offOpts.SectionCompression != typedcolumn.CompressionNone {
		t.Fatalf("Off policy unexpectedly enabled compression: %+v", offOpts)
	}
}

func TestColumnStoreCompressionGoalEndToEndParetoAndMonotonicity(t *testing.T) {
	ctx := context.Background()

	// Build a deterministic mixed dataset with:
	//  - minlz_val: repetitive runs (MinLZ wins Pareto gate, never forced to ZSTD)
	//  - zstd_tag: rich text/URLs (ZSTD beats MinLZ by >= 12% on Balanced/Dense)
	//  - entropy: SplitMix64 incompressible int64 (stays Raw across all goals)
	const (
		numParts    = 4
		rowsPerPart = 1024
	)
	type batchData struct {
		ids  [][]byte
		docs [][]byte
	}
	batches := make([]batchData, numParts)
	for p := 0; p < numParts; p++ {
		ids, docs, _ := ac2MakeMixedDocs(p*rowsPerPart, rowsPerPart, 1105+int64(p))
		batches[p] = batchData{ids: ids, docs: docs}
	}

	inspectColumnCodecs := func(t *testing.T, col *Collection) map[string]typedcolumn.Compression {
		t.Helper()
		state, closeState, err := col.loadColumnStoreCompactionState(ctx)
		if err != nil {
			t.Fatalf("loadColumnStoreCompactionState: %v", err)
		}
		defer closeState()
		readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(
			col.db.ColumnAssetRootDir(),
			state.cfg.AssetManager.Namespace,
			ColumnAssetReadIntegrityVerify,
		)
		if err != nil {
			t.Fatalf("newColumnPhysicalAssetReadCache: %v", err)
		}
		defer func() { _ = readCache.close() }()
		codecs := make(map[string]typedcolumn.Compression)
		for _, rec := range state.records {
			part, err := decodeColumnManifestPartRecord(rec.value)
			if err != nil {
				continue
			}
			if part.AssetRef.Kind != ColumnAssetKindTCS1TypedColumnPart || part.AssetRef.PartID != typedColumnPartAssetPartID {
				continue
			}
			img, err := readTypedColumnPartImageManifestForCompaction(&readCache, part.AssetRef)
			if err != nil {
				t.Fatalf("readTypedColumnPartImageManifest: %v", err)
			}
			for _, sec := range img.Sections {
				if sec.Kind == typedcolumn.ColumnPartImageSectionColumnData {
					codecs[sec.Column] = sec.Compression
				}
			}
		}
		return codecs
	}

	goals := []CompressionGoal{
		CompressionGoalOff,
		CompressionGoalReadLatency,
		CompressionGoalWriteSpeed,
		CompressionGoalBalanced,
		CompressionGoalStorageDense,
	}
	partBytesByGoal := make(map[CompressionGoal]int64, len(goals))
	codecsByGoal := make(map[CompressionGoal]map[string]typedcolumn.Compression, len(goals))

	for _, goal := range goals {
		dir := t.TempDir()
		d, mgr := ac2OpenDB(t, dir, true)
		cfg := ac2TieredAutoCodecConfig(TypedColumnCompressionPolicyDefault, "")
		cfg.CompressionGoal = goal
		col := ac2CreateCollection(t, mgr, fmt.Sprintf("cg_%s", goal), cfg)

		for p, b := range batches {
			if _, err := col.InsertBatch(b.ids, b.docs); err != nil {
				_ = mgr.Close()
				_ = d.Close()
				t.Fatalf("goal=%s InsertBatch(%d): %v", goal, p, err)
			}
		}

		// L1 compaction.
		st, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			TargetMergedPartRows: numParts * rowsPerPart * 2,
		})
		if err != nil {
			_ = mgr.Close()
			_ = d.Close()
			t.Fatalf("goal=%s ColumnStoreCompact: %v", goal, err)
		}
		if !st.Compacted {
			_ = mgr.Close()
			_ = d.Close()
			t.Fatalf("goal=%s expected initial L1 compaction to compact", goal)
		}

		// Idempotent second compaction must be a no-op (no compaction loop).
		st2, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			TargetMergedPartRows: numParts * rowsPerPart * 2,
		})
		if err != nil {
			_ = mgr.Close()
			_ = d.Close()
			t.Fatalf("goal=%s second ColumnStoreCompact: %v", goal, err)
		}
		if st2.Compacted {
			_ = mgr.Close()
			_ = d.Close()
			t.Fatalf("goal=%s expected idempotent second compaction to be a no-op", goal)
		}

		totalBytes := testCompactAutoCodecTotalPartBytes(t, col)
		codecs := inspectColumnCodecs(t, col)
		partBytesByGoal[goal] = totalBytes
		codecsByGoal[goal] = codecs
		t.Logf("goal=%-13s L1_part_bytes=%d codecs=%v", goal, totalBytes, codecs)

		// Verify goal-specific codec invariants.
		switch goal {
		case CompressionGoalOff:
			for colName, c := range codecs {
				if c != typedcolumn.CompressionNone {
					t.Fatalf("GoalOff column %q codec=%s want none", colName, c)
				}
			}
		case CompressionGoalReadLatency:
			for colName, c := range codecs {
				if c == typedcolumn.CompressionZSTD {
					t.Fatalf("GoalReadLatency column %q unexpectedly used ZSTD", colName)
				}
			}
			if codecs["minlz_val"] != typedcolumn.CompressionMinLZ {
				t.Fatalf("GoalReadLatency minlz_val codec=%s want minlz", codecs["minlz_val"])
			}
		case CompressionGoalBalanced:
			// Pareto gate: minlz_val stays MinLZ (never forced to ZSTD!),
			// zstd_tag upgrades to ZSTD, entropy stays None.
			if codecs["minlz_val"] != typedcolumn.CompressionMinLZ {
				t.Fatalf("GoalBalanced L1 minlz_val codec=%s want minlz (Pareto gate)", codecs["minlz_val"])
			}
			if codecs["zstd_tag"] != typedcolumn.CompressionZSTD {
				t.Fatalf("GoalBalanced L1 zstd_tag codec=%s want zstd", codecs["zstd_tag"])
			}
			if codecs["entropy"] != typedcolumn.CompressionNone {
				t.Fatalf("GoalBalanced L1 entropy codec=%s want none", codecs["entropy"])
			}

			// Verify dynamic goal downgrade via ColumnStoreCompactOptions:
			// Balanced (ZSTD) -> ReadLatency (MinLZ-only), then idempotent.
			stDown, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
				MergeInsertOnlyParts: true,
				TargetMergedPartRows: numParts * rowsPerPart * 2,
				CompressionGoal:      CompressionGoalReadLatency,
			})
			if err != nil {
				t.Fatalf("Balanced->ReadLatency compact: %v", err)
			}
			if !stDown.Compacted {
				t.Fatal("expected Balanced->ReadLatency compaction to rewrite ZSTD parts to MinLZ")
			}
			downCodecs := inspectColumnCodecs(t, col)
			for colName, c := range downCodecs {
				if c == typedcolumn.CompressionZSTD {
					t.Fatalf("after ReadLatency compaction column %q still has ZSTD", colName)
				}
			}
			stDown2, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
				MergeInsertOnlyParts: true,
				TargetMergedPartRows: numParts * rowsPerPart * 2,
				CompressionGoal:      CompressionGoalReadLatency,
			})
			if err != nil {
				t.Fatalf("ReadLatency idempotent compact: %v", err)
			}
			if stDown2.Compacted {
				t.Fatal("expected second ReadLatency compaction to be a no-op")
			}
		}

		_ = mgr.Close()
		_ = d.Close()
	}

	// Verify monotonic total L1 part bytes: Off >= ReadLatency >= WriteSpeed >= Balanced >= StorageDense.
	prevBytes := int64(math.MaxInt64)
	var prevGoal CompressionGoal
	for _, goal := range goals {
		got := partBytesByGoal[goal]
		if got > prevBytes {
			t.Fatalf("non-monotonic L1 part bytes: %s (%dB) > %s (%dB)", goal, got, prevGoal, prevBytes)
		}
		prevBytes = got
		prevGoal = goal
	}
	if partBytesByGoal[CompressionGoalStorageDense] >= partBytesByGoal[CompressionGoalOff] {
		t.Fatalf("expected StorageDense (%dB) < Off (%dB)", partBytesByGoal[CompressionGoalStorageDense], partBytesByGoal[CompressionGoalOff])
	}
}
