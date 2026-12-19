package db

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/engine/page"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func TestAutoIntentRoundTrip(t *testing.T) {
	// 1) format/parse unambiguous "auto" sentinel and empty/missing fallback.
	if got := formatValueLogBlockCodec(ValueLogBlockAuto); got != "auto" {
		t.Fatalf("formatValueLogBlockCodec(ValueLogBlockAuto) = %q, want %q", got, "auto")
	}
	if got, ok := parseValueLogBlockCodec("auto"); !ok || got != ValueLogBlockAuto {
		t.Fatalf("parseValueLogBlockCodec(\"auto\") = (%d, %v), want (%d, true)", got, ok, ValueLogBlockAuto)
	}
	if got, ok := parseValueLogBlockCodec(""); !ok || got != ValueLogBlockAuto {
		t.Fatalf("parseValueLogBlockCodec(\"\") = (%d, %v), want (%d, true)", got, ok, ValueLogBlockAuto)
	}

	// 2) compresspolicyIntentFromOptions never turns inherited Auto into fake explicit pins.
	autoIntent := compresspolicyIntentFromOptions(
		compresspolicy.TierGen1WarmRewrite,
		CompressionGoalAuto,
		DurabilityDurable,
		ValueLogCompressionAuto,
		ValueLogAutoBalanced,
		ValueLogBlockAuto,
		false,
		false,
	)
	if autoIntent.Override.HasMode || autoIntent.Override.HasBlockCodec || autoIntent.Override.HasAutoPolicy {
		t.Fatalf("inherited Auto turned into fake explicit pins: HasMode=%v HasBlockCodec=%v HasAutoPolicy=%v",
			autoIntent.Override.HasMode, autoIntent.Override.HasBlockCodec, autoIntent.Override.HasAutoPolicy)
	}
	if autoIntent.Override.BlockCodec != valuelog.BlockCodecNone {
		t.Fatalf("inherited Auto BlockCodec=%v, want BlockCodecNone", autoIntent.Override.BlockCodec)
	}

	// Explicit pins preserve exact Has* flags and concrete wire codecs.
	pinIntent := compresspolicyIntentFromOptions(
		compresspolicy.TierGen1WarmRewrite,
		CompressionGoalAuto,
		DurabilityDurable,
		ValueLogCompressionBlock,
		ValueLogAutoSize,
		ValueLogBlockSnappy,
		false,
		false,
	)
	if !pinIntent.Override.HasMode || pinIntent.Override.Mode != compresspolicy.ModeBlock ||
		!pinIntent.Override.HasBlockCodec || pinIntent.Override.BlockCodec != valuelog.BlockCodecSnappy ||
		!pinIntent.Override.HasAutoPolicy || pinIntent.Override.AutoPolicy != compresspolicy.AutoPolicySize {
		t.Fatalf("explicit pins lost in compresspolicyIntentFromOptions: %+v", pinIntent.Override)
	}

	// 3) ApplyIndexFormatToOptions remains strictly index-only.
	idxCfg := FormatConfig{
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		ValueLogCompression:        "off",
		ValueLogBlockCodec:         "minlz",
		ValueLogAutoPolicy:         "size",
		AllowOuterLeafZSTD:         true,
	}
	idxOpts := Options{
		ValueLog: ValueLogOptions{
			Compression: ValueLogCompressionBlock,
			BlockCodec:  ValueLogBlockSnappy,
			AutoPolicy:  ValueLogAutoThroughput,
		},
	}
	idxCfg.ApplyIndexFormatToOptions(&idxOpts)
	if idxOpts.ValueLog.Compression != ValueLogCompressionBlock ||
		idxOpts.ValueLog.BlockCodec != ValueLogBlockSnappy ||
		idxOpts.ValueLog.AutoPolicy != ValueLogAutoThroughput ||
		idxOpts.ValueLog.AllowOuterLeafZSTD {
		t.Fatalf("ApplyIndexFormatToOptions mutated ValueLog fields: %+v", idxOpts.ValueLog)
	}

	// 4) ApplyCompressionFormatToOptions merges unoverridden explicit pins, keeps
	// persisted "auto" from overwriting runtime defaults, and honors caller overrides.
	autoCfg := FormatConfig{ValueLogCompression: "auto", ValueLogBlockCodec: "auto", ValueLogAutoPolicy: "balanced"}
	runtimeOpts := Options{ValueLog: ValueLogOptions{Compression: ValueLogCompressionAuto, BlockCodec: ValueLogBlockLZ4}}
	autoCfg.ApplyCompressionFormatToOptions(&runtimeOpts, false, false, false, false)
	if runtimeOpts.ValueLog.BlockCodec != ValueLogBlockLZ4 {
		t.Fatalf("persisted auto overwrote runtime default LZ4 with %d", runtimeOpts.ValueLog.BlockCodec)
	}
	pinCfg := FormatConfig{ValueLogCompression: "block", ValueLogBlockCodec: "snappy", ValueLogAutoPolicy: "size"}
	unoverridden := Options{ValueLog: ValueLogOptions{Compression: ValueLogCompressionAuto, BlockCodec: ValueLogBlockZSTD}}
	pinCfg.ApplyCompressionFormatToOptions(&unoverridden, false, false, false, false)
	if unoverridden.ValueLog.Compression != ValueLogCompressionBlock ||
		unoverridden.ValueLog.BlockCodec != ValueLogBlockSnappy ||
		unoverridden.ValueLog.AutoPolicy != ValueLogAutoSize {
		t.Fatalf("unoverridden persisted pin not applied: %+v", unoverridden.ValueLog)
	}
	overridden := Options{ValueLog: ValueLogOptions{Compression: ValueLogCompressionAuto, BlockCodec: ValueLogBlockMinLZ}}
	pinCfg.ApplyCompressionFormatToOptions(&overridden, false, true, false, false)
	if overridden.ValueLog.BlockCodec != ValueLogBlockMinLZ {
		t.Fatalf("explicit caller override lost: got %d want MinLZ", overridden.ValueLog.BlockCodec)
	}

	// 5) LoadFormatConfig fails closed on malformed/unsupported compression fields.
	for _, tc := range []struct {
		name string
		body string
		want string
	}{
		{name: "bad_compression", body: `{"version":2,"vlog_compression":"bogus","vlog_block_codec":"auto","vlog_auto_policy":"balanced"}`, want: "unsupported vlog_compression"},
		{name: "bad_codec", body: `{"version":2,"vlog_compression":"auto","vlog_block_codec":"bogus","vlog_auto_policy":"balanced"}`, want: "unsupported vlog_block_codec"},
		{name: "bad_policy", body: `{"version":2,"vlog_compression":"auto","vlog_block_codec":"auto","vlog_auto_policy":"bogus"}`, want: "unsupported vlog_auto_policy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, formatConfigFileName), []byte(tc.body), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, _, err := LoadFormatConfig(dir); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("LoadFormatConfig err=%v, want substring %q", err, tc.want)
			}
		})
	}

	// 6) PreservePersisted prevents transient runtime overrides from clobbering format.json.
	dir := t.TempDir()
	base := formatConfigFromOptions(Options{
		ValueLog: ValueLogOptions{
			Compression: ValueLogCompressionAuto,
			BlockCodec:  ValueLogBlockAuto,
			AutoPolicy:  ValueLogAutoBalanced,
		},
	})
	if err := SaveFormatConfig(dir, base); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	transientOpts := Options{
		Dir: dir,
		ValueLog: ValueLogOptions{
			Compression: ValueLogCompressionBlock,
			BlockCodec:  ValueLogBlockMinLZ,
			AutoPolicy:  ValueLogAutoSize,
		},
		ValueLogIntent: ValueLogIntentProvenance{PreservePersisted: true},
	}
	merged, err := formatConfigFromOptionsPreservingRequiredFeatures(transientOpts)
	if err != nil {
		t.Fatalf("formatConfigFromOptionsPreservingRequiredFeatures: %v", err)
	}
	if merged.ValueLogCompression != "auto" || merged.ValueLogBlockCodec != "auto" || merged.ValueLogAutoPolicy != "balanced" {
		t.Fatalf("transient override clobbered persisted format.json: %+v", merged)
	}

	// 7) Persisted explicit pin equal to profile seed default is preserved on formatConfigFromOptions.
	t.Run("persisted_pin_matching_seed_preserved", func(t *testing.T) {
		pinDir := t.TempDir()
		pinCfg := formatConfigFromOptions(Options{
			ValueLog: ValueLogOptions{
				Compression: ValueLogCompressionBlock,
				BlockCodec:  ValueLogBlockLZ4,
				AutoPolicy:  ValueLogAutoBalanced,
			},
		})
		if err := SaveFormatConfig(pinDir, pinCfg); err != nil {
			t.Fatal(err)
		}
		seedOpts := Options{
			Dir: pinDir,
			ValueLog: ValueLogOptions{
				Compression: ValueLogCompressionAuto,
				BlockCodec:  ValueLogBlockLZ4,
				AutoPolicy:  ValueLogAutoBalanced,
			},
			ValueLogIntent: ValueLogIntentProvenance{
				HasSeeded:         true,
				SeededCompression: ValueLogCompressionAuto,
				SeededBlockCodec:  ValueLogBlockLZ4,
				SeededAutoPolicy:  ValueLogAutoBalanced,
			},
		}
		pinCfg.ApplyCompressionFormatToOptions(&seedOpts, false, false, false, false)
		if !seedOpts.ValueLogIntent.PersistedCodec || !seedOpts.ValueLogIntent.PersistedMode {
			t.Fatalf("expected persisted provenance flags set, got %+v", seedOpts.ValueLogIntent)
		}
		out := formatConfigFromOptions(seedOpts)
		if out.ValueLogCompression != "block" || out.ValueLogBlockCodec != "lz4" {
			t.Fatalf("persisted pin matching seed overwritten: got (%q, %q), want (block, lz4)", out.ValueLogCompression, out.ValueLogBlockCodec)
		}
	})

	// 8) Inherited profile codec does not become an explicit override in online rewrite policy intent.
	t.Run("inherited_profile_codec_stays_auto_in_compressPolicyIntent", func(t *testing.T) {
		inhDir := t.TempDir()
		d, err := Open(Options{
			Dir: inhDir,
			ValueLog: ValueLogOptions{
				Compression: ValueLogCompressionAuto,
				BlockCodec:  ValueLogBlockLZ4,
				AutoPolicy:  ValueLogAutoBalanced,
			},
			ValueLogIntent: ValueLogIntentProvenance{
				HasSeeded:         true,
				SeededCompression: ValueLogCompressionAuto,
				SeededBlockCodec:  ValueLogBlockLZ4,
				SeededAutoPolicy:  ValueLogAutoBalanced,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = d.Close() }()
		if !d.valueLogBlockCodecInherited {
			t.Fatal("expected valueLogBlockCodecInherited=true for unpinned profile seed")
		}
		got := d.compressPolicyIntent(compresspolicy.TierGen1WarmRewrite)
		if got.Override.HasBlockCodec || got.Override.HasMode || got.Override.HasAutoPolicy {
			t.Fatalf("inherited profile seed leaked into compressPolicyIntent overrides: %+v", got.Override)
		}
		// Compare against explicit persisted LZ4 pin: must carry HasBlockCodec=true.
		pinDir := t.TempDir()
		pd, err := Open(Options{
			Dir: pinDir,
			ValueLog: ValueLogOptions{
				Compression: ValueLogCompressionBlock,
				BlockCodec:  ValueLogBlockLZ4,
				AutoPolicy:  ValueLogAutoBalanced,
			},
			ValueLogIntent: ValueLogIntentProvenance{
				HasSeeded:         true,
				SeededCompression: ValueLogCompressionAuto,
				SeededBlockCodec:  ValueLogBlockLZ4,
				SeededAutoPolicy:  ValueLogAutoBalanced,
				PersistedMode:     true,
				PersistedCodec:    true,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = pd.Close() }()
		pinGot := pd.compressPolicyIntent(compresspolicy.TierGen1WarmRewrite)
		if !pinGot.Override.HasBlockCodec || pinGot.Override.BlockCodec != valuelog.BlockCodecLZ4 {
			t.Fatalf("persisted LZ4 pin lost in compressPolicyIntent: %+v", pinGot.Override)
		}
	})

	// 9) applyFormatConfigForMaintenance preserves explicit caller overrides over persisted pins.
	t.Run("maintenance_preserves_caller_override", func(t *testing.T) {
		mDir := t.TempDir()
		cfg := formatConfigFromOptions(Options{
			ValueLog: ValueLogOptions{
				Compression: ValueLogCompressionBlock,
				BlockCodec:  ValueLogBlockZSTD,
				AutoPolicy:  ValueLogAutoSize,
			},
		})
		if err := SaveFormatConfig(mDir, cfg); err != nil {
			t.Fatal(err)
		}
		opts := Options{
			Dir: mDir,
			ValueLog: ValueLogOptions{
				Compression: ValueLogCompressionOff,
				BlockCodec:  ValueLogBlockLZ4,
			},
			ValueLogIntent: ValueLogIntentProvenance{
				HasSeeded:         true,
				SeededCompression: ValueLogCompressionAuto,
				SeededBlockCodec:  ValueLogBlockLZ4,
				CallerMode:        true,
			},
		}
		if err := applyFormatConfigForMaintenance(&opts); err != nil {
			t.Fatal(err)
		}
		if opts.ValueLog.Compression != ValueLogCompressionOff {
			t.Fatalf("caller CompressionOff clobbered to %v", opts.ValueLog.Compression)
		}
		if opts.ValueLog.BlockCodec != ValueLogBlockZSTD || !opts.ValueLogIntent.PersistedCodec {
			t.Fatalf("unoverridden persisted codec not loaded: codec=%v persisted=%v", opts.ValueLog.BlockCodec, opts.ValueLogIntent.PersistedCodec)
		}
		// Unseeded options (e.g. ResolvedProfile already set) must also honor CallerMode=true.
		unseeded := Options{
			Dir: mDir,
			ValueLog: ValueLogOptions{
				Compression: ValueLogCompressionAuto,
			},
			ValueLogIntent: ValueLogIntentProvenance{
				HasSeeded:  false,
				CallerMode: true,
			},
		}
		if err := applyFormatConfigForMaintenance(&unseeded); err != nil {
			t.Fatal(err)
		}
		if unseeded.ValueLog.Compression != ValueLogCompressionAuto {
			t.Fatalf("unseeded CallerMode=true clobbered to %v, want Auto", unseeded.ValueLog.Compression)
		}
	})

	// 10) Explicit Block+Snappy offline rewrite converts grouped ZSTD frames to Snappy.
	t.Run("offline_rewrite_explicit_block_snappy_converts_zstd_frames", func(t *testing.T) {
		dir := t.TempDir()
		baseOpts := Options{
			Dir: dir,
			ValueLog: ValueLogOptions{
				Compression:      ValueLogCompressionBlock,
				BlockCodec:       ValueLogBlockZSTD,
				PointerThreshold: 64,
			},
		}
		d, err := Open(baseOpts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		segPath := filepath.Join(ValueLogDirPath(dir), "value-l0-000001.log")
		fileID, err := valuelog.EncodeFileID(0, 1)
		if err != nil {
			_ = d.Close()
			t.Fatal(err)
		}
		w, err := valuelog.NewWriter(segPath, fileID)
		if err != nil {
			_ = d.Close()
			t.Fatal(err)
		}
		w.SetBlockCompression(valuelog.BlockCodecZSTD, true)
		const count = 8
		keys := make([][]byte, count)
		vals := make([][]byte, count)
		recs := make([]valuelog.Record, count)
		for i := 0; i < count; i++ {
			keys[i] = []byte(fmt.Sprintf("snappy-conv-k-%04d", i))
			vals[i] = bytes.Repeat([]byte(fmt.Sprintf(`{"id":%d,"payload":"explicit_snappy_offline_conversion_"}`, i)), 32)
			recs[i] = valuelog.Record{RID: uint64(i + 1), Value: vals[i]}
		}
		ptrs, err := w.AppendFrame(0, nil, recs)
		if err != nil {
			_ = w.Close()
			_ = d.Close()
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			_ = d.Close()
			t.Fatal(err)
		}
		if err := d.valueLogManager.Refresh(); err != nil {
			_ = d.Close()
			t.Fatal(err)
		}
		b := d.NewBatch()
		pb := b.(interface {
			SetPointer(key []byte, ptr page.ValuePtr) error
		})
		for i := 0; i < count; i++ {
			if err := pb.SetPointer(keys[i], ptrs[i]); err != nil {
				_ = b.Close()
				_ = d.Close()
				t.Fatal(err)
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			_ = d.Close()
			t.Fatal(err)
		}
		_ = b.Close()
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}

		rwOpts := baseOpts
		rwOpts.ValueLog.CompressionGoal = CompressionGoalAuto
		rwOpts.ValueLog.Compression = ValueLogCompressionBlock
		rwOpts.ValueLog.BlockCodec = ValueLogBlockSnappy
		if _, err := ValueLogRewriteOffline(rwOpts); err != nil {
			t.Fatalf("ValueLogRewriteOffline(Block+Snappy): %v", err)
		}
		entries, err := os.ReadDir(ValueLogDirPath(dir))
		if err != nil {
			t.Fatal(err)
		}
		totalCompressed, totalZSTD, totalMinLZ, totalDict := 0, 0, 0, 0
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
				continue
			}
			_, _, minlzF, zstdF, dictF, compF := scanSegmentFrameStats(t, filepath.Join(ValueLogDirPath(dir), e.Name()))
			totalCompressed += compF
			totalZSTD += zstdF
			totalMinLZ += minlzF
			totalDict += dictF
		}
		if totalCompressed == 0 || totalZSTD != 0 || totalMinLZ != 0 || totalDict != 0 {
			t.Fatalf("expected ZSTD frames converted to Snappy only: compressed=%d zstd=%d minlz=%d dict=%d",
				totalCompressed, totalZSTD, totalMinLZ, totalDict)
		}
	})

	// 11) Explicit Block+Snappy offline rewrite converts dict-backed grouped frames to Snappy.
	t.Run("offline_rewrite_explicit_block_snappy_converts_dict_frames", func(t *testing.T) {
		dir := t.TempDir()
		const dictID = uint64(101)
		samples := make([][]byte, 32)
		for i := range samples {
			samples[i] = append(bytes.Repeat([]byte("offline-dict-snappy-prefix-0123456789-"), 12), []byte(fmt.Sprintf("rec-%04d-val-%06d", i, i*37))...)
		}
		dictBytes, err := zstd.BuildDict(zstd.BuildDictOptions{
			ID:       uint32(dictID),
			Contents: samples,
			History:  samples[0],
			Offsets:  [3]int{1, 4, 8},
			Level:    zstd.SpeedFastest,
		})
		if err != nil || len(dictBytes) == 0 {
			t.Fatalf("BuildDict: len=%d err=%v", len(dictBytes), err)
		}
		dictLookup := func(id uint64) ([]byte, error) {
			if id == dictID {
				return dictBytes, nil
			}
			return nil, fmt.Errorf("missing dict %d", id)
		}

		baseOpts := Options{
			Dir: dir,
			ValueLog: ValueLogOptions{
				Compression:      ValueLogCompressionBlock,
				BlockCodec:       ValueLogBlockZSTD,
				PointerThreshold: 64,
				DictLookup:       dictLookup,
			},
		}
		d, err := Open(baseOpts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		segPath := filepath.Join(ValueLogDirPath(dir), "value-l0-000001.log")
		fileID, err := valuelog.EncodeFileID(0, 1)
		if err != nil {
			_ = d.Close()
			t.Fatal(err)
		}
		w, err := valuelog.NewWriter(segPath, fileID)
		if err != nil {
			_ = d.Close()
			t.Fatal(err)
		}
		const count = 8
		keys := make([][]byte, count)
		vals := make([][]byte, count)
		recs := make([]valuelog.Record, count)
		for i := 0; i < count; i++ {
			keys[i] = []byte(fmt.Sprintf("dict-snappy-k-%04d", i))
			vals[i] = append(bytes.Repeat([]byte("offline-dict-snappy-prefix-0123456789-"), 24), []byte(fmt.Sprintf("item-%04d", i))...)
			recs[i] = valuelog.Record{RID: uint64(i + 1), Value: vals[i]}
		}
		ptrs, err := w.AppendFrame(dictID, dictBytes, recs)
		if err != nil {
			_ = w.Close()
			_ = d.Close()
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			_ = d.Close()
			t.Fatal(err)
		}
		if _, _, _, _, preDict, _ := scanSegmentFrameStats(t, segPath); preDict == 0 {
			_ = d.Close()
			t.Fatalf("expected dict-backed grouped frame before rewrite, got dict=%d", preDict)
		}
		if err := d.valueLogManager.Refresh(); err != nil {
			_ = d.Close()
			t.Fatal(err)
		}
		b := d.NewBatch()
		pb := b.(interface {
			SetPointer(key []byte, ptr page.ValuePtr) error
		})
		for i := 0; i < count; i++ {
			if err := pb.SetPointer(keys[i], ptrs[i]); err != nil {
				_ = b.Close()
				_ = d.Close()
				t.Fatal(err)
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			_ = d.Close()
			t.Fatal(err)
		}
		_ = b.Close()
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}

		rwOpts := baseOpts
		rwOpts.ValueLog.CompressionGoal = CompressionGoalAuto
		rwOpts.ValueLog.Compression = ValueLogCompressionBlock
		rwOpts.ValueLog.BlockCodec = ValueLogBlockSnappy
		rwOpts.ValueLog.DictLookup = dictLookup
		if _, err := ValueLogRewriteOffline(rwOpts); err != nil {
			t.Fatalf("ValueLogRewriteOffline(Block+Snappy): %v", err)
		}

		entries, err := os.ReadDir(ValueLogDirPath(dir))
		if err != nil {
			t.Fatal(err)
		}
		totalCompressed, totalSnappy, totalNonSnappy, totalDict := 0, 0, 0, 0
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
				continue
			}
			data, readErr := os.ReadFile(filepath.Join(ValueLogDirPath(dir), e.Name()))
			if readErr != nil {
				t.Fatal(readErr)
			}
			off := 0
			for off+valuelog.HeaderSize <= len(data) {
				valLen := int(binary.LittleEndian.Uint32(data[off+16 : off+20]))
				end := off + valuelog.HeaderSize + valLen
				if valLen <= 0 || end > len(data) {
					break
				}
				if data[off+5]&1 != 0 {
					hdr, _, _, _, decErr := valuelog.DecodeFrame(data[off+valuelog.HeaderSize : end])
					if decErr != nil {
						t.Fatalf("DecodeFrame(%s@%d): %v", e.Name(), off, decErr)
					}
					if hdr.DictID != 0 {
						totalDict++
					}
					if hdr.Flags&valuelog.FrameFlagCompressed != 0 {
						totalCompressed++
						if valuelog.BlockCodec(hdr.Reserved) == valuelog.BlockCodecSnappy {
							totalSnappy++
						} else {
							totalNonSnappy++
						}
					}
				}
				off = end
			}
		}
		if totalCompressed == 0 || totalDict != 0 || totalNonSnappy != 0 || totalSnappy != totalCompressed {
			t.Fatalf("expected dict-backed frames converted to Snappy only: compressed=%d snappy=%d non_snappy=%d dict=%d",
				totalCompressed, totalSnappy, totalNonSnappy, totalDict)
		}

		// Verify logical values remain readable without any dict lookup hook after rewrite.
		rd, err := Open(Options{Dir: dir, ReadOnly: true})
		if err != nil {
			t.Fatalf("Open(ReadOnly): %v", err)
		}
		defer rd.Close()
		for i := 0; i < count; i++ {
			got, err := rd.Get(keys[i])
			if err != nil {
				t.Fatalf("Get(%q): %v", keys[i], err)
			}
			if !bytes.Equal(got, vals[i]) {
				t.Fatalf("value mismatch at %d: got len=%d want len=%d", i, len(got), len(vals[i]))
			}
		}
	})
}
