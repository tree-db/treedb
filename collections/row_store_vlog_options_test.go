package collections

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
)

func TestRowStoreStorageOptions_ModesAndValidation(t *testing.T) {
	if err := ConfigureRowStoreStorage(nil, RowStoreCompressionDefaultLZ4, 0); err == nil {
		t.Fatal("expected error for nil options")
	}
	if err := ConfigureRowStoreStorage(&backenddb.Options{}, RowStoreCompressionDefaultLZ4, -1); err == nil {
		t.Fatal("expected error for negative targetBlockBytes")
	}
	if err := ConfigureRowStoreStorage(&backenddb.Options{}, RowStoreCompressionMode("bogus"), 0); err == nil {
		t.Fatal("expected error for unknown mode")
	}

	t.Run("explicit_legacy_default_lz4", func(t *testing.T) {
		var opts backenddb.Options
		opts.ValueLog.ForcePointers = true
		opts.ValueLog.AllowOuterLeafZSTD = true
		if err := ConfigureRowStoreStorage(&opts, RowStoreCompressionDefaultLZ4, 0); err != nil {
			t.Fatalf("ConfigureRowStoreStorage(%q): %v", RowStoreCompressionDefaultLZ4, err)
		}
		if opts.ValueLog.ForcePointers || opts.ValueLog.AllowOuterLeafZSTD {
			t.Fatalf("expected ForcePointers=false and AllowOuterLeafZSTD=false, got %+v", opts.ValueLog)
		}
		if opts.ValueLog.Compression != backenddb.ValueLogCompressionBlock || opts.ValueLog.BlockCodec != backenddb.ValueLogBlockLZ4 {
			t.Fatalf("expected block/lz4, got compression=%v codec=%v", opts.ValueLog.Compression, opts.ValueLog.BlockCodec)
		}
	})

	t.Run("empty_mode_preserves_auto_intent_and_honors_prepopulated_goal", func(t *testing.T) {
		// Strict durability with inherited Auto preserves Auto intent without
		// injecting a hidden concrete codec or dict-training ban.
		var durableOpts backenddb.Options
		durableOpts.ValueLog.ForcePointers = true
		durableOpts.ValueLog.AllowOuterLeafZSTD = true
		if err := ConfigureRowStoreStorage(&durableOpts, "", 0); err != nil {
			t.Fatalf("ConfigureRowStoreStorage(empty, durable): %v", err)
		}
		if durableOpts.ValueLog.ForcePointers || durableOpts.ValueLog.PointerThreshold != 0 {
			t.Fatalf("durable empty mode must clear ForcePointers and PointerThreshold, got %+v", durableOpts.ValueLog)
		}
		if durableOpts.ValueLog.Compression != backenddb.ValueLogCompressionAuto || durableOpts.ValueLog.BlockCodec != backenddb.ValueLogBlockAuto {
			t.Fatalf("durable empty mode got compression=%v codec=%v, want (Auto,Auto)", durableOpts.ValueLog.Compression, durableOpts.ValueLog.BlockCodec)
		}
		if durableOpts.ValueLog.DictTrain.TrainBytes < 0 {
			t.Fatalf("durable empty mode injected hidden dict ban: %d", durableOpts.ValueLog.DictTrain.TrainBytes)
		}

		// Switching from microblock-zstd to empty mode matches explicit "auto".
		var emptyAfterMicro backenddb.Options
		if err := ConfigureRowStoreStorage(&emptyAfterMicro, RowStoreCompressionMicroblockZSTD, 0); err != nil {
			t.Fatalf("ConfigureRowStoreStorage(microblock-zstd): %v", err)
		}
		autoAfterMicro := emptyAfterMicro
		if err := ConfigureRowStoreStorage(&emptyAfterMicro, "", 0); err != nil {
			t.Fatalf("ConfigureRowStoreStorage(empty after microblock): %v", err)
		}
		if err := ConfigureRowStoreStorage(&autoAfterMicro, RowStoreCompressionGoalAuto, 0); err != nil {
			t.Fatalf("ConfigureRowStoreStorage(auto after microblock): %v", err)
		}
		if emptyAfterMicro.ValueLog.ForcePointers || emptyAfterMicro.ValueLog.PointerThreshold != 0 {
			t.Fatalf("empty mode after microblock left ForcePointers/PointerThreshold set: %+v", emptyAfterMicro.ValueLog)
		}
		if !reflect.DeepEqual(emptyAfterMicro, autoAfterMicro) {
			t.Fatalf("empty mode after microblock diverged from explicit auto:\nempty=%+v\nauto =%+v", emptyAfterMicro.ValueLog, autoAfterMicro.ValueLog)
		}

		// NoFsync durability with inherited Auto also preserves Auto intent.
		noFsyncOpts := backenddb.Options{Durability: backenddb.DurabilityWALOffRelaxed}
		if err := ConfigureRowStoreStorage(&noFsyncOpts, "", 0); err != nil {
			t.Fatalf("ConfigureRowStoreStorage(empty, nofsync): %v", err)
		}
		if noFsyncOpts.ValueLog.Compression != backenddb.ValueLogCompressionAuto || noFsyncOpts.ValueLog.BlockCodec != backenddb.ValueLogBlockAuto {
			t.Fatalf("nofsync empty mode got compression=%v codec=%v, want (Auto,Auto)", noFsyncOpts.ValueLog.Compression, noFsyncOpts.ValueLog.BlockCodec)
		}

		// Pre-populated ValueLog.CompressionGoal honored on empty mode.
		rlOpts := backenddb.Options{ValueLog: backenddb.ValueLogOptions{CompressionGoal: CompressionGoalReadLatency}}
		if err := ConfigureRowStoreStorage(&rlOpts, "", 0); err != nil {
			t.Fatalf("ConfigureRowStoreStorage(empty, read_latency): %v", err)
		}
		if rlOpts.ValueLog.Compression != backenddb.ValueLogCompressionAuto || rlOpts.ValueLog.BlockCodec != backenddb.ValueLogBlockMinLZ || rlOpts.ValueLog.BlockTargetCompressedBytes != 16<<10 {
			t.Fatalf("read_latency empty mode got %+v", rlOpts.ValueLog)
		}
	})

	t.Run("semantic_goal_modes_and_helper", func(t *testing.T) {
		if err := ConfigureRowStoreStorageWithGoal(&backenddb.Options{}, CompressionGoal(99), 0); err == nil {
			t.Fatal("expected error for invalid CompressionGoal")
		}

		var offOpts backenddb.Options
		if err := ConfigureRowStoreStorage(&offOpts, RowStoreCompressionGoalOff, 0); err != nil {
			t.Fatalf("goal off: %v", err)
		}
		if offOpts.ValueLog.Compression != backenddb.ValueLogCompressionOff || offOpts.ValueLog.CompressionGoal != CompressionGoalOff {
			t.Fatalf("goal off got %+v", offOpts.ValueLog)
		}

		var rlOpts backenddb.Options
		if err := ConfigureRowStoreStorage(&rlOpts, RowStoreCompressionGoalReadLatency, 0); err != nil {
			t.Fatalf("goal read_latency: %v", err)
		}
		if rlOpts.ValueLog.Compression != backenddb.ValueLogCompressionAuto || rlOpts.ValueLog.BlockCodec != backenddb.ValueLogBlockMinLZ || rlOpts.ValueLog.AllowOuterLeafZSTD {
			t.Fatalf("goal read_latency got %+v", rlOpts.ValueLog)
		}

		var wsOpts backenddb.Options
		if err := ConfigureRowStoreStorage(&wsOpts, RowStoreCompressionGoalWriteSpeed, 0); err != nil {
			t.Fatalf("goal write_speed: %v", err)
		}
		if wsOpts.ValueLog.Compression != backenddb.ValueLogCompressionAuto || wsOpts.ValueLog.BlockCodec != backenddb.ValueLogBlockMinLZ {
			t.Fatalf("goal write_speed got %+v", wsOpts.ValueLog)
		}

		var denseOpts backenddb.Options
		if err := ConfigureRowStoreStorageWithGoal(&denseOpts, CompressionGoalStorageDense, 64<<10); err != nil {
			t.Fatalf("goal storage_dense: %v", err)
		}
		if !denseOpts.IndexOuterLeavesInValueLog || !denseOpts.ValueLog.AllowOuterLeafZSTD || denseOpts.ValueLog.Compression != backenddb.ValueLogCompressionAuto || denseOpts.ValueLog.BlockCodec != backenddb.ValueLogBlockZSTD || denseOpts.ValueLog.BlockTargetCompressedBytes != 64<<10 {
			t.Fatalf("goal storage_dense got outer=%v vlog=%+v", denseOpts.IndexOuterLeavesInValueLog, denseOpts.ValueLog)
		}
	})

	t.Run("outer_zstd", func(t *testing.T) {
		var opts backenddb.Options
		if err := ConfigureRowStoreStorage(&opts, RowStoreCompressionOuterLeafZSTD, 0); err != nil {
			t.Fatalf("ConfigureRowStoreStorage: %v", err)
		}
		if !opts.IndexOuterLeavesInValueLog || opts.ValueLog.ForcePointers || !opts.ValueLog.AllowOuterLeafZSTD {
			t.Fatalf("unexpected outer-zstd flags: outer=%v force=%v allowZSTD=%v",
				opts.IndexOuterLeavesInValueLog, opts.ValueLog.ForcePointers, opts.ValueLog.AllowOuterLeafZSTD)
		}
		if opts.ValueLog.Compression != backenddb.ValueLogCompressionBlock || opts.ValueLog.BlockCodec != backenddb.ValueLogBlockZSTD {
			t.Fatalf("expected block/zstd, got compression=%v codec=%v", opts.ValueLog.Compression, opts.ValueLog.BlockCodec)
		}
	})

	t.Run("outer_dict_zstd", func(t *testing.T) {
		var opts backenddb.Options
		if err := ConfigureRowStoreStorage(&opts, RowStoreCompressionOuterLeafDictZSTD, 0); err != nil {
			t.Fatalf("ConfigureRowStoreStorage: %v", err)
		}
		if !opts.IndexOuterLeavesInValueLog || opts.ValueLog.ForcePointers || !opts.ValueLog.AllowOuterLeafZSTD {
			t.Fatalf("unexpected outer-dict-zstd flags: outer=%v force=%v allowZSTD=%v",
				opts.IndexOuterLeavesInValueLog, opts.ValueLog.ForcePointers, opts.ValueLog.AllowOuterLeafZSTD)
		}
		if opts.ValueLog.Compression != backenddb.ValueLogCompressionDict || opts.ValueLog.BlockCodec != backenddb.ValueLogBlockZSTD {
			t.Fatalf("expected dict/zstd, got compression=%v codec=%v", opts.ValueLog.Compression, opts.ValueLog.BlockCodec)
		}
	})

	t.Run("microblock_zstd", func(t *testing.T) {
		var opts backenddb.Options
		if err := ConfigureRowStoreStorage(&opts, RowStoreCompressionMicroblockZSTD, 64<<10); err != nil {
			t.Fatalf("ConfigureRowStoreStorage: %v", err)
		}
		if !opts.ValueLog.ForcePointers || opts.ValueLog.PointerThreshold != 1 {
			t.Fatalf("expected ForcePointers=true PointerThreshold=1, got %+v", opts.ValueLog)
		}
		if opts.ValueLog.Compression != backenddb.ValueLogCompressionBlock || opts.ValueLog.BlockCodec != backenddb.ValueLogBlockZSTD {
			t.Fatalf("expected block/zstd, got compression=%v codec=%v", opts.ValueLog.Compression, opts.ValueLog.BlockCodec)
		}
		if opts.ValueLog.AutoPolicy != backenddb.ValueLogAutoSize || !opts.ValueLogIntent.CallerPolicy {
			t.Fatalf("expected AutoPolicy=AutoSize CallerPolicy=true, got policy=%v callerPolicy=%v", opts.ValueLog.AutoPolicy, opts.ValueLogIntent.CallerPolicy)
		}
		if opts.ValueLog.BlockTargetCompressedBytes != 64<<10 {
			t.Fatalf("BlockTargetCompressedBytes=%d want %d", opts.ValueLog.BlockTargetCompressedBytes, 64<<10)
		}
	})

	t.Run("microblock_dict_zstd", func(t *testing.T) {
		var opts backenddb.Options
		if err := ConfigureRowStoreStorage(&opts, RowStoreCompressionMicroblockDictZSTD, 32<<10); err != nil {
			t.Fatalf("ConfigureRowStoreStorage: %v", err)
		}
		if !opts.ValueLog.ForcePointers || opts.ValueLog.PointerThreshold != 1 {
			t.Fatalf("expected ForcePointers=true PointerThreshold=1, got %+v", opts.ValueLog)
		}
		if opts.ValueLog.Compression != backenddb.ValueLogCompressionDict || opts.ValueLog.BlockCodec != backenddb.ValueLogBlockZSTD {
			t.Fatalf("expected dict/zstd, got compression=%v codec=%v", opts.ValueLog.Compression, opts.ValueLog.BlockCodec)
		}
		if opts.ValueLog.AutoPolicy != backenddb.ValueLogAutoSize || !opts.ValueLogIntent.CallerPolicy {
			t.Fatalf("expected AutoPolicy=AutoSize CallerPolicy=true, got policy=%v callerPolicy=%v", opts.ValueLog.AutoPolicy, opts.ValueLogIntent.CallerPolicy)
		}
		if opts.ValueLog.BlockTargetCompressedBytes != 32<<10 {
			t.Fatalf("BlockTargetCompressedBytes=%d want %d", opts.ValueLog.BlockTargetCompressedBytes, 32<<10)
		}
	})

	t.Run("switch_microblock_to_outer_clears_pointer_threshold", func(t *testing.T) {
		var opts backenddb.Options
		if err := ConfigureRowStoreStorage(&opts, RowStoreCompressionMicroblockZSTD, 32<<10); err != nil {
			t.Fatalf("ConfigureRowStoreStorage(microblock-zstd): %v", err)
		}
		if !opts.ValueLog.ForcePointers || opts.ValueLog.PointerThreshold != 1 {
			t.Fatalf("expected ForcePointers=true PointerThreshold=1, got %+v", opts.ValueLog)
		}
		for _, targetMode := range []RowStoreCompressionMode{
			RowStoreCompressionOuterLeafZSTD,
			RowStoreCompressionOuterLeafDictZSTD,
			RowStoreCompressionDefaultLZ4,
		} {
			if err := ConfigureRowStoreStorage(&opts, RowStoreCompressionMicroblockZSTD, 32<<10); err != nil {
				t.Fatalf("reset microblock-zstd: %v", err)
			}
			if err := ConfigureRowStoreStorage(&opts, targetMode, 0); err != nil {
				t.Fatalf("ConfigureRowStoreStorage(%q): %v", targetMode, err)
			}
			if opts.ValueLog.ForcePointers || opts.ValueLog.PointerThreshold != 0 {
				t.Fatalf("after switch to %q: ForcePointers=%v PointerThreshold=%d want (false, 0)",
					targetMode, opts.ValueLog.ForcePointers, opts.ValueLog.PointerThreshold)
			}
			if opts.ValueLog.AutoPolicy != 0 || opts.ValueLogIntent.CallerPolicy {
				t.Fatalf("after switch to %q: AutoPolicy=%v CallerPolicy=%v want (0, false)",
					targetMode, opts.ValueLog.AutoPolicy, opts.ValueLogIntent.CallerPolicy)
			}
		}

		// Independent caller AutoPolicy/CallerPolicy is preserved on DefaultLZ4.
		callerOpts := backenddb.Options{
			ValueLog:       backenddb.ValueLogOptions{AutoPolicy: backenddb.ValueLogAutoThroughput},
			ValueLogIntent: backenddb.ValueLogIntentProvenance{CallerPolicy: true},
		}
		if err := ConfigureRowStoreStorage(&callerOpts, RowStoreCompressionDefaultLZ4, 0); err != nil {
			t.Fatalf("ConfigureRowStoreStorage(default-lz4 with caller policy): %v", err)
		}
		if callerOpts.ValueLog.AutoPolicy != backenddb.ValueLogAutoThroughput || !callerOpts.ValueLogIntent.CallerPolicy {
			t.Fatalf("DefaultLZ4 wiped caller policy: AutoPolicy=%v CallerPolicy=%v", callerOpts.ValueLog.AutoPolicy, callerOpts.ValueLogIntent.CallerPolicy)
		}
	})
}

func dirFilesSizeBytes(t *testing.T, dir string) int64 {
	t.Helper()
	var total int64
	err := filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if !info.IsDir() {
			total += info.Size()
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Walk(%q): %v", dir, err)
	}
	return total
}

func TestRowStoreStorageOptions_FormatConfigReopenAndZSTDDiskReduction(t *testing.T) {
	const numDocs = 2000
	docs := make([][]byte, numDocs)
	for i := 0; i < numDocs; i++ {
		docs[i] = []byte(fmt.Sprintf(
			`{"id":%d,"tenant":"acme-analytics","region":"us-west-2","service":"event-ingestor","status":"processed","tags":["clickstream","v2","jsonbench","rowstore"],"metrics":{"latency_ms":%d,"bytes_in":%d,"bytes_out":%d},"payload":"repetitive-structured-json-body-segment-%04d-common-schema-fields"}`,
			i, 10+(i%50), 1024+(i%256), 512+(i%128), i%32,
		))
	}

	writeAndMeasure := func(mode RowStoreCompressionMode, targetBlockBytes int) (string, int64) {
		dir := t.TempDir()
		opts := treedb.Options{
			Dir:                        dir,
			IndexOuterLeavesInValueLog: true,
			LeafPrefixCompression:      true,
			IndexColumnarLeaves:        true,
			IndexPackedValuePtr:        true,
		}
		if err := ConfigureRowStoreStorage(&opts, mode, targetBlockBytes); err != nil {
			t.Fatalf("ConfigureRowStoreStorage(%q): %v", mode, err)
		}
		db, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open(%q): %v", mode, err)
		}
		b := db.NewBatch()
		for i, doc := range docs {
			key := []byte(fmt.Sprintf("doc/%06d", i))
			if err := b.Set(key, doc); err != nil {
				_ = b.Close()
				_ = db.Close()
				t.Fatalf("Set(%d): %v", i, err)
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			_ = db.Close()
			t.Fatalf("WriteSync(%q): %v", mode, err)
		}
		if err := b.Close(); err != nil {
			_ = db.Close()
			t.Fatalf("Batch.Close(%q): %v", mode, err)
		}
		if err := db.Checkpoint(); err != nil {
			_ = db.Close()
			t.Fatalf("Checkpoint(%q): %v", mode, err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("Close(%q): %v", mode, err)
		}

		// Verify FormatConfig round-trip on reopen.
		cfgDir := dir
		if _, statErr := os.Stat(filepath.Join(dir, "maindb")); statErr == nil {
			cfgDir = filepath.Join(dir, "maindb")
		}
		cfg, ok, err := backenddb.LoadFormatConfig(cfgDir)
		if err != nil || !ok {
			t.Fatalf("LoadFormatConfig(%q): ok=%v err=%v", mode, ok, err)
		}
		var loadedOpts backenddb.Options
		cfg.ApplyToOptions(&loadedOpts)
		if mode == RowStoreCompressionOuterLeafZSTD && !loadedOpts.ValueLog.AllowOuterLeafZSTD {
			t.Fatalf("reopened FormatConfig lost AllowOuterLeafZSTD for %q", mode)
		}

		reopen, err := treedb.Open(treedb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("reopen(%q): %v", mode, err)
		}
		for _, idx := range []int{0, numDocs / 2, numDocs - 1} {
			got, err := reopen.Get([]byte(fmt.Sprintf("doc/%06d", idx)))
			if err != nil {
				_ = reopen.Close()
				t.Fatalf("Get(%q, %d): %v", mode, idx, err)
			}
			if !bytes.Equal(got, docs[idx]) {
				_ = reopen.Close()
				t.Fatalf("Get(%q, %d) mismatch", mode, idx)
			}
		}
		if err := reopen.Close(); err != nil {
			t.Fatalf("reopen.Close(%q): %v", mode, err)
		}

		vlogBytes := dirFilesSizeBytes(t, backenddb.LeafLogDirPath(cfgDir)) + dirFilesSizeBytes(t, backenddb.ValueLogDirPath(cfgDir))
		return dir, vlogBytes
	}

	_, lz4Bytes := writeAndMeasure(RowStoreCompressionDefaultLZ4, 0)
	_, outerZSTDBytes := writeAndMeasure(RowStoreCompressionOuterLeafZSTD, 0)
	_, microZSTDBytes := writeAndMeasure(RowStoreCompressionMicroblockZSTD, 32<<10)

	t.Logf("JSON doc vlog+leaf_vlog bytes: default-lz4=%d outer-zstd=%d microblock-zstd=%d", lz4Bytes, outerZSTDBytes, microZSTDBytes)
	if outerZSTDBytes == 0 || microZSTDBytes == 0 {
		t.Fatalf("expected non-zero stored bytes: outer-zstd=%d microblock-zstd=%d", outerZSTDBytes, microZSTDBytes)
	}
	if outerZSTDBytes >= lz4Bytes {
		t.Fatalf("expected outer-zstd (%d bytes) to be smaller than default-lz4 (%d bytes)", outerZSTDBytes, lz4Bytes)
	}
	if microZSTDBytes >= lz4Bytes {
		t.Fatalf("expected microblock-zstd (%d bytes) to be smaller than default-lz4 (%d bytes)", microZSTDBytes, lz4Bytes)
	}
}

func TestRowStoreStorageOptions_ExplicitPresetPersistsOverProfileDefault(t *testing.T) {
	t.Run("default_lz4_on_nowal_fast", func(t *testing.T) {
		dir := t.TempDir()
		opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
		if err := ConfigureRowStoreStorage(&opts, RowStoreCompressionDefaultLZ4, 0); err != nil {
			t.Fatalf("ConfigureRowStoreStorage: %v", err)
		}
		d, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		assertPinned := func(stage string) {
			t.Helper()
			cfg, ok, err := backenddb.LoadFormatConfig(dir)
			if err != nil || !ok {
				t.Fatalf("%s LoadFormatConfig: ok=%v err=%v", stage, ok, err)
			}
			if cfg.ValueLogCompression != "block" || cfg.ValueLogBlockCodec != "lz4" || cfg.AllowOuterLeafZSTD {
				t.Fatalf("%s format.json = (comp=%q codec=%q allowOuterLeafZSTD=%v), want (block, lz4, false)",
					stage, cfg.ValueLogCompression, cfg.ValueLogBlockCodec, cfg.AllowOuterLeafZSTD)
			}
		}
		assertPinned("initial")

		// Bare reopen and profile-seeded reopen must preserve the explicit pin.
		for _, tc := range []struct {
			stage string
			opts  treedb.Options
		}{
			{stage: "bare_reopen", opts: treedb.Options{Dir: dir}},
			{stage: "profile_reopen", opts: treedb.OptionsFor(treedb.ProfileNoWALFast, dir)},
		} {
			d, err = treedb.Open(tc.opts)
			if err != nil {
				t.Fatalf("%s Open: %v", tc.stage, err)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("%s Close: %v", tc.stage, err)
			}
			assertPinned(tc.stage)
		}
	})

	t.Run("outer_zstd_on_command_wal_durable", func(t *testing.T) {
		dir := t.TempDir()
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
		if err := ConfigureRowStoreStorage(&opts, RowStoreCompressionOuterLeafZSTD, 0); err != nil {
			t.Fatalf("ConfigureRowStoreStorage: %v", err)
		}
		d, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		cfg, ok, err := backenddb.LoadFormatConfig(dir)
		if err != nil || !ok {
			t.Fatalf("LoadFormatConfig: ok=%v err=%v", ok, err)
		}
		if cfg.ValueLogCompression != "block" || cfg.ValueLogBlockCodec != "zstd" || !cfg.AllowOuterLeafZSTD {
			t.Fatalf("format.json = (comp=%q codec=%q allowOuterLeafZSTD=%v), want (block, zstd, true)",
				cfg.ValueLogCompression, cfg.ValueLogBlockCodec, cfg.AllowOuterLeafZSTD)
		}
	})
}
