package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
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

func TestColumnStoreCompressionGoalAuthoritativeOverInheritedAutoCodecProfile(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, mgr := ac2OpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	// Collection starts with inherited AutoCodecProfile="density".
	cfg := ac2TieredAutoCodecConfig(TypedColumnTieredAutoCodec, "density")
	col := ac2CreateCollection(t, mgr, "cg_auth_over_profile", cfg)
	for p := 0; p < 2; p++ {
		ids, docs, _ := ac2MakeMixedDocs(p*1024, 1024, 2105+int64(p))
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(%d): %v", p, err)
		}
	}

	// Conflicting compaction overrides (both CompressionGoal and AutoCodecProfile)
	// must fail closed.
	if _, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		CompressionGoal:      CompressionGoalReadLatency,
		AutoCodecProfile:     "density",
	}); err == nil {
		t.Fatal("expected conflicting CompressionGoal + AutoCodecProfile compaction options to fail closed")
	}

	// Explicit CompressionGoalReadLatency must take precedence over the
	// collection's inherited AutoCodecProfile="density" and emit zero ZSTD
	// sections across both column data and auxiliary sections.
	st, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		TargetMergedPartRows: 8192,
		CompressionGoal:      CompressionGoalReadLatency,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact(ReadLatency over density): %v", err)
	}
	if !st.Compacted {
		t.Fatal("expected ReadLatency compaction to compact")
	}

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
	for _, rec := range state.records {
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil || part.AssetRef.Kind != ColumnAssetKindTCS1TypedColumnPart || part.AssetRef.PartID != typedColumnPartAssetPartID {
			continue
		}
		img, err := readTypedColumnPartImageManifestForCompaction(&readCache, part.AssetRef)
		if err != nil {
			t.Fatalf("readTypedColumnPartImageManifest: %v", err)
		}
		if img.AutoCodecProfile != typedcolumn.AutoCodecSpeed.String() {
			t.Fatalf("expected ReadLatency part AutoCodecProfile=%q, got %q", typedcolumn.AutoCodecSpeed.String(), img.AutoCodecProfile)
		}
		for _, sec := range img.Sections {
			if sec.Compression == typedcolumn.CompressionZSTD {
				t.Fatalf("section %s/%s unexpectedly used ZSTD under ReadLatency override", sec.Kind, sec.Column)
			}
		}
	}
}

func TestColumnStoreReadLatencyRewritesSpeedTaggedZSTDAuxiliarySections(t *testing.T) {
	ctx := context.Background()

	inspectAllSections := func(t *testing.T, col *Collection) ([]string, []typedcolumn.ColumnPartImageSection) {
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
		var profiles []string
		var sections []typedcolumn.ColumnPartImageSection
		for _, rec := range state.records {
			part, err := decodeColumnManifestPartRecord(rec.value)
			if err != nil || part.AssetRef.Kind != ColumnAssetKindTCS1TypedColumnPart || part.AssetRef.PartID != typedColumnPartAssetPartID {
				continue
			}
			img, err := readTypedColumnPartImageManifestForCompaction(&readCache, part.AssetRef)
			if err != nil {
				t.Fatalf("readTypedColumnPartImageManifest: %v", err)
			}
			profiles = append(profiles, img.AutoCodecProfile)
			sections = append(sections, img.Sections...)
		}
		return profiles, sections
	}

	for _, globalSort := range []bool{false, true} {
		name := "window_merge"
		if globalSort {
			name = "global_sort_merge"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			d, mgr := ac2OpenDB(t, dir, true)
			defer func() {
				_ = mgr.Close()
				_ = d.Close()
			}()

			// Build a single "speed"-tagged part with ZSTD auxiliary sections
			// (e.g. Dictionaries / PruningMetadata) while column data is AutoCodecSpeed.
			cfg := ac2TieredAutoCodecConfig(TypedColumnCompressionPolicyDefault, "speed")
			cfg.TypedColumnCompression = ColumnStoreTypedColumnCompressionAuto
			cfg.TypedColumnSectionCompression = ColumnStoreTypedColumnCompressionZSTD
			col := ac2CreateCollection(t, mgr, "cg_aux_"+name, cfg)

			ids, docs, _ := ac2MakeMixedDocs(0, 1024, 3105)
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			profilesBefore, secsBefore := inspectAllSections(t, col)
			if len(profilesBefore) != 1 || profilesBefore[0] != typedcolumn.AutoCodecSpeed.String() {
				t.Fatalf("before profiles=%v want [speed]", profilesBefore)
			}
			auxZSTDBefore := false
			for _, sec := range secsBefore {
				if sec.Kind != typedcolumn.ColumnPartImageSectionColumnData && sec.Compression == typedcolumn.CompressionZSTD {
					auxZSTDBefore = true
				}
			}
			if !auxZSTDBefore {
				t.Fatalf("expected at least one ZSTD auxiliary section before ReadLatency compaction: %+v", secsBefore)
			}

			// Compacting with CompressionGoalReadLatency must detect the ZSTD
			// auxiliary section even on a lone "speed"-tagged part and rewrite it.
			st, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
				MergeInsertOnlyParts: true,
				GlobalSortMerge:      globalSort,
				TargetMergedPartRows: 8192,
				CompressionGoal:      CompressionGoalReadLatency,
			})
			if err != nil {
				t.Fatalf("ColumnStoreCompact(ReadLatency): %v", err)
			}
			if !st.Compacted {
				t.Fatal("expected ReadLatency compaction to rewrite speed-tagged part with ZSTD auxiliary sections")
			}

			_, secsAfter := inspectAllSections(t, col)
			for _, sec := range secsAfter {
				if sec.Compression == typedcolumn.CompressionZSTD {
					t.Fatalf("after ReadLatency compaction section %s/%s still has ZSTD", sec.Kind, sec.Column)
				}
			}

			// Second run must be an idempotent no-op.
			st2, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
				MergeInsertOnlyParts: true,
				GlobalSortMerge:      globalSort,
				TargetMergedPartRows: 8192,
				CompressionGoal:      CompressionGoalReadLatency,
			})
			if err != nil {
				t.Fatalf("second ColumnStoreCompact(ReadLatency): %v", err)
			}
			if st2.Compacted {
				t.Fatal("expected second ReadLatency compaction to be a no-op")
			}
		})
	}
}

func TestColumnStoreGlobalSortMergeCompressionGoalOffIdempotent(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, mgr := ac2OpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	cfg := ac2TieredAutoCodecConfig(TypedColumnTieredAutoCodec, "")
	col := ac2CreateCollection(t, mgr, "cg_gs_off", cfg)
	for p := 0; p < 2; p++ {
		ids, docs, _ := ac2MakeMixedDocs(p*1024, 1024, 4105+int64(p))
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(%d): %v", p, err)
		}
	}

	// First GlobalSortMerge + CompressionGoalOff collapses into 1 uncompressed part.
	st1, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		GlobalSortMerge:      true,
		TargetMergedPartRows: 8192,
		CompressionGoal:      CompressionGoalOff,
	})
	if err != nil {
		t.Fatalf("first GlobalSortMerge(GoalOff): %v", err)
	}
	if !st1.Compacted {
		t.Fatal("expected first GlobalSortMerge(GoalOff) to compact")
	}

	// Verify all sections (column data + auxiliary) are uncompressed.
	state, closeState, err := col.loadColumnStoreCompactionState(ctx)
	if err != nil {
		t.Fatalf("loadColumnStoreCompactionState: %v", err)
	}
	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(
		col.db.ColumnAssetRootDir(),
		state.cfg.AssetManager.Namespace,
		ColumnAssetReadIntegrityVerify,
	)
	if err != nil {
		closeState()
		t.Fatalf("newColumnPhysicalAssetReadCache: %v", err)
	}
	for _, rec := range state.records {
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil || part.AssetRef.Kind != ColumnAssetKindTCS1TypedColumnPart || part.AssetRef.PartID != typedColumnPartAssetPartID {
			continue
		}
		img, err := readTypedColumnPartImageManifestForCompaction(&readCache, part.AssetRef)
		if err != nil {
			_ = readCache.close()
			closeState()
			t.Fatalf("readTypedColumnPartImageManifest: %v", err)
		}
		for _, sec := range img.Sections {
			if sec.Compression != typedcolumn.CompressionNone {
				_ = readCache.close()
				closeState()
				t.Fatalf("section %s/%s compression=%s want none after GoalOff compaction", sec.Kind, sec.Column, sec.Compression)
			}
		}
	}
	_ = readCache.close()
	closeState()

	// Second GlobalSortMerge + CompressionGoalOff on the single already-raw part
	// must be an idempotent no-op.
	st2, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		GlobalSortMerge:      true,
		TargetMergedPartRows: 8192,
		CompressionGoal:      CompressionGoalOff,
	})
	if err != nil {
		t.Fatalf("second GlobalSortMerge(GoalOff): %v", err)
	}
	if st2.Compacted {
		t.Fatal("expected second GlobalSortMerge(GoalOff) on lone uncompressed part to be a no-op")
	}
}

func TestColumnStoreGoalOffRewritesNoneColumnWithZSTDAuxiliarySections(t *testing.T) {
	ctx := context.Background()

	inspectAllSections := func(t *testing.T, col *Collection) []typedcolumn.ColumnPartImageSection {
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
		var sections []typedcolumn.ColumnPartImageSection
		for _, rec := range state.records {
			part, err := decodeColumnManifestPartRecord(rec.value)
			if err != nil || part.AssetRef.Kind != ColumnAssetKindTCS1TypedColumnPart || part.AssetRef.PartID != typedColumnPartAssetPartID {
				continue
			}
			img, err := readTypedColumnPartImageManifestForCompaction(&readCache, part.AssetRef)
			if err != nil {
				t.Fatalf("readTypedColumnPartImageManifest: %v", err)
			}
			sections = append(sections, img.Sections...)
		}
		return sections
	}

	for _, globalSort := range []bool{false, true} {
		name := "window_merge"
		if globalSort {
			name = "global_sort_merge"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			d, mgr := ac2OpenDB(t, dir, true)
			defer func() {
				_ = mgr.Close()
				_ = d.Close()
			}()

			// Lone part with uncompressed columns ("none") and ZSTD auxiliary sections.
			cfg := ac2TieredAutoCodecConfig(TypedColumnCompressionPolicyDefault, "")
			cfg.TypedColumnCompression = ColumnStoreTypedColumnCompressionNone
			cfg.TypedColumnSectionCompression = ColumnStoreTypedColumnCompressionZSTD
			col := ac2CreateCollection(t, mgr, "cg_off_aux_"+name, cfg)

			ids, docs, _ := ac2MakeMixedDocs(0, 1024, 5105)
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			secsBefore := inspectAllSections(t, col)
			auxZSTDBefore := false
			for _, sec := range secsBefore {
				if sec.Kind != typedcolumn.ColumnPartImageSectionColumnData && sec.Compression == typedcolumn.CompressionZSTD {
					auxZSTDBefore = true
				}
			}
			if !auxZSTDBefore {
				t.Fatalf("expected ZSTD auxiliary section before GoalOff compaction: %+v", secsBefore)
			}

			// First compaction under CompressionGoalOff must rewrite ZSTD auxiliary
			// sections to CompressionNone even though TypedColumnCompression is already "none".
			st1, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
				MergeInsertOnlyParts: true,
				GlobalSortMerge:      globalSort,
				TargetMergedPartRows: 8192,
				CompressionGoal:      CompressionGoalOff,
			})
			if err != nil {
				t.Fatalf("first ColumnStoreCompact(GoalOff): %v", err)
			}
			if !st1.Compacted {
				t.Fatal("expected GoalOff compaction to rewrite ZSTD auxiliary sections")
			}

			secsAfter := inspectAllSections(t, col)
			for _, sec := range secsAfter {
				if sec.Compression != typedcolumn.CompressionNone {
					t.Fatalf("after GoalOff compaction section %s/%s compression=%s want none", sec.Kind, sec.Column, sec.Compression)
				}
			}

			// Second compaction must be an idempotent no-op.
			st2, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
				MergeInsertOnlyParts: true,
				GlobalSortMerge:      globalSort,
				TargetMergedPartRows: 8192,
				CompressionGoal:      CompressionGoalOff,
			})
			if err != nil {
				t.Fatalf("second ColumnStoreCompact(GoalOff): %v", err)
			}
			if st2.Compacted {
				t.Fatal("expected second GoalOff compaction to be a no-op")
			}
		})
	}
}

func TestColumnStoreConcreteMinLZWithNoneSectionCompressionIdempotent(t *testing.T) {
	ctx := context.Background()

	for _, globalSort := range []bool{false, true} {
		name := "window_merge"
		if globalSort {
			name = "global_sort_merge"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			d, mgr := ac2OpenDB(t, dir, true)
			defer func() {
				_ = mgr.Close()
				_ = d.Close()
			}()

			// Collection with uncompressed auxiliary sections ("none") and LZ4 columns,
			// compacted to concrete MinLZ column compression.
			cfg := ac2TieredAutoCodecConfig(TypedColumnCompressionPolicyDefault, "")
			cfg.TypedColumnCompression = ColumnStoreTypedColumnCompressionLZ4
			cfg.TypedColumnSectionCompression = ColumnStoreTypedColumnCompressionNone
			col := ac2CreateCollection(t, mgr, "cg_minlz_secnone_"+name, cfg)

			ids, docs, _ := ac2MakeMixedDocs(0, 1024, 6105)
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			st1, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
				MergeInsertOnlyParts:   true,
				GlobalSortMerge:        globalSort,
				TargetMergedPartRows:   8192,
				TypedColumnCompression: TypedColumnCompressionMinLZ,
			})
			if err != nil {
				t.Fatalf("first ColumnStoreCompact(minlz): %v", err)
			}
			if !st1.Compacted {
				t.Fatal("expected first MinLZ compaction to compact")
			}

			// Second compaction must be an idempotent no-op (must not mistake
			// compressed ColumnData sections for auxiliary sections).
			st2, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
				MergeInsertOnlyParts:   true,
				GlobalSortMerge:        globalSort,
				TargetMergedPartRows:   8192,
				TypedColumnCompression: TypedColumnCompressionMinLZ,
			})
			if err != nil {
				t.Fatalf("second ColumnStoreCompact(minlz): %v", err)
			}
			if st2.Compacted {
				t.Fatal("expected second MinLZ compaction with section_compression=none to be a no-op (no infinite rewrite loop)")
			}
		})
	}
}

func TestColumnStoreEffectiveGoalOffReconvergesAndHandlesAutoOverride(t *testing.T) {
	ctx := context.Background()

	inspectAllSections := func(t *testing.T, col *Collection) []typedcolumn.ColumnPartImageSection {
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
		var sections []typedcolumn.ColumnPartImageSection
		for _, rec := range state.records {
			part, err := decodeColumnManifestPartRecord(rec.value)
			if err != nil || part.AssetRef.Kind != ColumnAssetKindTCS1TypedColumnPart || part.AssetRef.PartID != typedColumnPartAssetPartID {
				continue
			}
			img, err := readTypedColumnPartImageManifestForCompaction(&readCache, part.AssetRef)
			if err != nil {
				t.Fatalf("readTypedColumnPartImageManifest: %v", err)
			}
			sections = append(sections, img.Sections...)
		}
		return sections
	}

	t.Run("inherited_goal_off_reconverges_from_compressed_part", func(t *testing.T) {
		for _, globalSort := range []bool{false, true} {
			name := "window_merge"
			if globalSort {
				name = "global_sort_merge"
			}
			t.Run(name, func(t *testing.T) {
				dir := t.TempDir()
				d, mgr := ac2OpenDB(t, dir, true)
				defer func() {
					_ = mgr.Close()
					_ = d.Close()
				}()

				cfg := ac2TieredAutoCodecConfig(TypedColumnCompressionPolicyDefault, "")
				cfg.CompressionGoal = CompressionGoalOff
				col := ac2CreateCollection(t, mgr, "cg_inherited_off_"+name, cfg)

				ids, docs, _ := ac2MakeMixedDocs(0, 1024, 7105)
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("InsertBatch: %v", err)
				}

				// Temporarily compact with Balanced to produce a compressed single part.
				stComp, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
					MergeInsertOnlyParts: true,
					GlobalSortMerge:      globalSort,
					TargetMergedPartRows: 8192,
					CompressionGoal:      CompressionGoalBalanced,
				})
				if err != nil {
					t.Fatalf("ColumnStoreCompact(Balanced): %v", err)
				}
				if !stComp.Compacted {
					t.Fatal("expected Balanced compaction to compress part")
				}

				// Default compaction (opts.CompressionGoal == CompressionGoalAuto) must
				// honor inherited state.cfg.CompressionGoal == CompressionGoalOff and
				// recompress back to CompressionNone across all sections.
				stBack, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
					MergeInsertOnlyParts: true,
					GlobalSortMerge:      globalSort,
					TargetMergedPartRows: 8192,
				})
				if err != nil {
					t.Fatalf("ColumnStoreCompact(default inherited GoalOff): %v", err)
				}
				if !stBack.Compacted {
					t.Fatal("expected default compaction to reconverge compressed part back to inherited GoalOff")
				}
				for _, sec := range inspectAllSections(t, col) {
					if sec.Compression != typedcolumn.CompressionNone {
						t.Fatalf("section %s/%s compression=%s want none after inherited GoalOff reconvergence", sec.Kind, sec.Column, sec.Compression)
					}
				}

				// Second default compaction must be an idempotent no-op.
				stIdem, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
					MergeInsertOnlyParts: true,
					GlobalSortMerge:      globalSort,
					TargetMergedPartRows: 8192,
				})
				if err != nil {
					t.Fatalf("second ColumnStoreCompact(default inherited GoalOff): %v", err)
				}
				if stIdem.Compacted {
					t.Fatal("expected second inherited GoalOff compaction to be a no-op")
				}
			})
		}
	})

	t.Run("goal_off_with_explicit_auto_column_override_converges_cleanly", func(t *testing.T) {
		for _, globalSort := range []bool{false, true} {
			name := "window_merge"
			if globalSort {
				name = "global_sort_merge"
			}
			t.Run(name, func(t *testing.T) {
				dir := t.TempDir()
				d, mgr := ac2OpenDB(t, dir, true)
				defer func() {
					_ = mgr.Close()
					_ = d.Close()
				}()

				cfg := ac2TieredAutoCodecConfig(TypedColumnTieredAutoCodec, "")
				col := ac2CreateCollection(t, mgr, "cg_off_plus_auto_"+name, cfg)

				ids, docs, _ := ac2MakeMixedDocs(0, 1024, 8105)
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("InsertBatch: %v", err)
				}

				st1, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
					MergeInsertOnlyParts:   true,
					GlobalSortMerge:        globalSort,
					TargetMergedPartRows:   8192,
					CompressionGoal:        CompressionGoalOff,
					TypedColumnCompression: ColumnStoreTypedColumnCompressionAuto,
				})
				if err != nil {
					t.Fatalf("first ColumnStoreCompact(GoalOff+Auto): %v", err)
				}
				if !st1.Compacted {
					t.Fatal("expected first GoalOff+Auto compaction to rewrite to CompressionNone")
				}
				for _, sec := range inspectAllSections(t, col) {
					if sec.Compression != typedcolumn.CompressionNone {
						t.Fatalf("section %s/%s compression=%s want none", sec.Kind, sec.Column, sec.Compression)
					}
				}

				st2, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
					MergeInsertOnlyParts:   true,
					GlobalSortMerge:        globalSort,
					TargetMergedPartRows:   8192,
					CompressionGoal:        CompressionGoalOff,
					TypedColumnCompression: ColumnStoreTypedColumnCompressionAuto,
				})
				if err != nil {
					t.Fatalf("second ColumnStoreCompact(GoalOff+Auto): %v", err)
				}
				if st2.Compacted {
					t.Fatal("expected second GoalOff+Auto compaction to be a no-op (no infinite loop)")
				}
			})
		}
	})
}

func TestColumnStoreGoalBalancedWithExplicitZSTDOverrideIdempotent(t *testing.T) {
	ctx := context.Background()

	for _, globalSort := range []bool{false, true} {
		name := "window_merge"
		if globalSort {
			name = "global_sort_merge"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			d, mgr := ac2OpenDB(t, dir, true)
			defer func() {
				_ = mgr.Close()
				_ = d.Close()
			}()

			cfg := ac2TieredAutoCodecConfig(TypedColumnCompressionPolicyDefault, "")
			cfg.CompressionGoal = CompressionGoalBalanced
			col := ac2CreateCollection(t, mgr, "cg_bal_zstd_override_"+name, cfg)

			for p := 0; p < 2; p++ {
				ids, docs, _ := ac2MakeMixedDocs(p*1024, 1024, 9105+int64(p))
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("InsertBatch(%d): %v", p, err)
				}
			}

			// Passing TypedColumnCompression="zstd" on a GoalBalanced collection
			// routes through AutoCodec Pareto evaluation and must converge in 1 pass.
			st1, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
				MergeInsertOnlyParts:   true,
				GlobalSortMerge:        globalSort,
				TargetMergedPartRows:   8192,
				TypedColumnCompression: TypedColumnCompressionZSTD,
			})
			if err != nil {
				t.Fatalf("first ColumnStoreCompact(GoalBalanced+zstd): %v", err)
			}
			if !st1.Compacted {
				t.Fatal("expected first compaction to compact")
			}

			// Second identical compaction must be an idempotent no-op (no infinite loop).
			st2, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
				MergeInsertOnlyParts:   true,
				GlobalSortMerge:        globalSort,
				TargetMergedPartRows:   8192,
				TypedColumnCompression: TypedColumnCompressionZSTD,
			})
			if err != nil {
				t.Fatalf("second ColumnStoreCompact(GoalBalanced+zstd): %v", err)
			}
			if st2.Compacted {
				t.Fatal("expected second identical GoalBalanced+zstd compaction to be a no-op")
			}
		})
	}
}

func TestColumnStoreGoalOffRewritesCompressedPrimaryIDWithIncompressibleUserCol(t *testing.T) {
	ctx := context.Background()

	inspectColumnSections := func(t *testing.T, col *Collection) map[string]typedcolumn.Compression {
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
			if err != nil || part.AssetRef.Kind != ColumnAssetKindTCS1TypedColumnPart || part.AssetRef.PartID != typedColumnPartAssetPartID {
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

	for _, globalSort := range []bool{false, true} {
		name := "window_merge"
		if globalSort {
			name = "global_sort_merge"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			d, mgr := ac2OpenDB(t, dir, true)
			defer func() {
				_ = mgr.Close()
				_ = d.Close()
			}()

			// Single incompressible user column + uncompressed auxiliary sections,
			// while sequential __treedb_primary_id is MinLZ-compressed under AutoCodec.
			cfg := &ColumnStoreConfig{
				Enabled:                       true,
				RetainedPayload:               ColumnRetainedPayloadNonColumn,
				TypedColumnCompression:        ColumnStoreTypedColumnCompressionAuto,
				TypedColumnSectionCompression: ColumnStoreTypedColumnCompressionNone,
				Columns: []ColumnStoreColumn{
					{
						Name:      "entropy",
						Path:      "entropy",
						ValueType: ColumnStoreValueInt64,
						Owner:     TypedStorageOwnerColumnPart,
					},
				},
				SortKey: []ColumnSortKey{
					{Column: "entropy"},
				},
			}
			col := ac2CreateCollection(t, mgr, "cg_off_primary_id_"+name, cfg)

			const rows = 1024
			vals := make([]int64, rows)
			x := uint64(0xdeadbeefcafebabe)
			for i := 0; i < rows; i++ {
				x += 0x9e3779b97f4a7c15
				z := x
				z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
				z = (z ^ (z >> 27)) * 0x94d049bb133111eb
				z ^= z >> 31
				vals[i] = int64(z)
			}
			// Pre-sort by the sort key so sequential primary IDs remain
			// monotonic (1..1024 -> compressible) while adjacent 64-bit
			// random sort-key deltas (~2^54) remain incompressible (none).
			slices.Sort(vals)
			ids := make([][]byte, rows)
			docs := make([][]byte, rows)
			for i, v := range vals {
				ids[i] = []byte(fmt.Sprintf("pid-%06d", i))
				docs[i] = []byte(fmt.Sprintf(`{"_id":%q,"entropy":%d}`, ids[i], v))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			before := inspectColumnSections(t, col)
			if before["entropy"] != typedcolumn.CompressionNone {
				t.Fatalf("before entropy codec=%s want none", before["entropy"])
			}
			if before[typedColumnAdapterPrimaryIDColumn] == typedcolumn.CompressionNone {
				t.Fatalf("expected compressed __treedb_primary_id before GoalOff compaction, got %v", before)
			}

			// CompressionGoalOff must detect the compressed __treedb_primary_id
			// even though the sole user column is already raw and aux sections are none.
			st1, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
				MergeInsertOnlyParts: true,
				GlobalSortMerge:      globalSort,
				TargetMergedPartRows: 8192,
				CompressionGoal:      CompressionGoalOff,
			})
			if err != nil {
				t.Fatalf("first ColumnStoreCompact(GoalOff): %v", err)
			}
			if !st1.Compacted {
				t.Fatal("expected GoalOff compaction to rewrite compressed __treedb_primary_id")
			}

			after := inspectColumnSections(t, col)
			if after[typedColumnAdapterPrimaryIDColumn] != typedcolumn.CompressionNone {
				t.Fatalf("after __treedb_primary_id codec=%s want none", after[typedColumnAdapterPrimaryIDColumn])
			}

			st2, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
				MergeInsertOnlyParts: true,
				GlobalSortMerge:      globalSort,
				TargetMergedPartRows: 8192,
				CompressionGoal:      CompressionGoalOff,
			})
			if err != nil {
				t.Fatalf("second ColumnStoreCompact(GoalOff): %v", err)
			}
			if st2.Compacted {
				t.Fatal("expected second GoalOff compaction to be a no-op")
			}
		})
	}
}
