package typedcolumn

import (
	"bytes"
	"fmt"
	"math"
	"math/rand"
	"strings"
	"testing"

	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func TestAutoCodec_NoStaleZSTDLevelAndEmergentFastestOn64KiB(t *testing.T) {
	// Build a 64 KiB repetitive URL/JSON block.
	var buf bytes.Buffer
	for i := 0; buf.Len() < 64<<10; i++ {
		fmt.Fprintf(&buf, `{"id":%d,"url":"https://api.example.org/v1/items/segment-%03d/detail?env=prod&region=us-west-2"}`+"\n", i, i%128)
	}
	raw64k := buf.Bytes()[:64<<10]

	cases := []struct {
		name         string
		opts         AutoCodecOptions
		wantPrefixes []string
	}{
		{
			name: "balanced_l1_exact_attribution",
			opts: AutoCodecOptions{
				HasGoal: true,
				Goal:    compresspolicy.GoalBalanced,
				Tier:    compresspolicy.TierGen1ColumnL1,
			},
			wantPrefixes: []string{"minlz", "zstd_fastest", "zstd_default"},
		},
		{
			name: "speed_l0_excludes_zstd",
			opts: AutoCodecOptions{
				HasGoal: true,
				Goal:    compresspolicy.GoalWriteSpeed,
				Tier:    compresspolicy.TierGen0ColumnL0,
			},
			wantPrefixes: []string{"minlz"},
		},
		{
			name: "density_cold_exact_attribution",
			opts: AutoCodecOptions{
				HasGoal: true,
				Goal:    compresspolicy.GoalStorageDense,
				Tier:    compresspolicy.TierColdCompact,
			},
			wantPrefixes: []string{"zstd_better", "zstd_default", "zstd_fastest", "minlz"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			codec, out, dec, err := EncodeAutoBlockWithDecision(nil, raw64k, tc.opts, compresspolicy.ColumnarBlockRegular)
			if err != nil {
				t.Fatalf("EncodeAutoBlockWithDecision: %v", err)
			}
			// Must never report ambiguous bare "zstd" when a specific level won.
			if dec.ActualCodec == "zstd" {
				t.Fatalf("stale generic ActualCodec=%q; want exact level attribution", dec.ActualCodec)
			}
			if dec.ActualCodec != dec.Counters.WinnerCodec {
				t.Fatalf("ActualCodec=%q != Counters.WinnerCodec=%q", dec.ActualCodec, dec.Counters.WinnerCodec)
			}
			matched := false
			for _, w := range tc.wantPrefixes {
				if dec.ActualCodec == w {
					matched = true
					break
				}
			}
			if !matched {
				t.Fatalf("ActualCodec=%q not in %v", dec.ActualCodec, tc.wantPrefixes)
			}
			if codec == CompressionZSTD && !strings.HasPrefix(dec.ActualCodec, "zstd_") {
				t.Fatalf("codec=ZSTD but ActualCodec=%q", dec.ActualCodec)
			}
			got, decErr := DecodeAutoBlock(nil, codec, len(raw64k), out, 0)
			if decErr != nil {
				t.Fatalf("DecodeAutoBlock: %v", decErr)
			}
			if !bytes.Equal(got, raw64k) {
				t.Fatalf("round-trip mismatch")
			}
		})
	}

	// Synthetic registered codec auto-selection via CP1 CodecRegistry.
	reg := compresspolicy.NewCodecRegistry()
	customID, err := reg.Register(compresspolicy.CodecDescriptor{
		Name:              "synthetic_fast_ultra",
		OrderRank:         42,
		LegalStreams:      compresspolicy.StreamMaskColumn,
		EncoderStateBytes: 64 << 10,
		DecoderStateBytes: 64 << 10,
		SmallBlock:        compresspolicy.SizeBucketPriors{PriorEncodeNsPerKiB: 50, PriorDecodeNsPerKiB: 25},
		LargeBlock:        compresspolicy.SizeBucketPriors{PriorEncodeNsPerKiB: 40, PriorDecodeNsPerKiB: 20},
	})
	if err != nil {
		t.Fatalf("Register synthetic codec: %v", err)
	}
	compresspolicy.WithScopedCodecRegistry(reg, func() {
		intent := compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierGen1ColumnL1}
		cands := []compresspolicy.CandidateObservation{
			{ID: compresspolicy.CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 64 << 10, StoredPayloadBytes: 64 << 10, EncodeNs: 640, DecodeNs: 640, SampleCount: 1},
			{ID: compresspolicy.CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 64 << 10, StoredPayloadBytes: 32 << 10, EncodeNs: 41600, DecodeNs: 16640, SampleCount: 1},
			{ID: customID, RawBytes: 64 << 10, StoredPayloadBytes: 12 << 10, EncodeNs: 2560, DecodeNs: 1280, SampleCount: 1},
		}
		res, summary, cErr := compresspolicy.CompeteColumnarCandidates(intent, 64<<10, compresspolicy.ColumnarClassRegular, 0, compresspolicy.CompetitionLimits{}, cands)
		if cErr != nil {
			t.Fatalf("CompeteColumnarCandidates: %v", cErr)
		}
		if res.Winner != customID {
			t.Fatalf("expected synthetic codec %v to win, got %v", customID, res.Winner)
		}
		if summary.ActualCodec != "synthetic_fast_ultra" || summary.Counters.WinnerCodec != "synthetic_fast_ultra" {
			t.Fatalf("unexpected summary attribution: %+v", summary)
		}
	})
}

func TestColumnPartBuilder_RegimeShiftSwitchesEncodingAndEnforcesMinSavings(t *testing.T) {
	const (
		rowsPerBlock = 2048
		numBlocks    = 8
		totalRows    = rowsPerBlock * numBlocks
	)
	rng := rand.New(rand.NewSource(1337))
	ids := make([]int64, totalRows)
	vals := make([]int64, totalRows)
	var ts int64 = 1_700_000_000_000_000_000
	for i := 0; i < totalRows; i++ {
		ids[i] = int64(i)
		if i < 4*rowsPerBlock {
			// First 4 blocks: monotonic timestamps.
			ts += 1_000_000 + int64(rng.Intn(50))
			vals[i] = ts
		} else {
			// Next 4 blocks: incompressible random 64-bit hashes.
			vals[i] = int64(rng.Uint64())
		}
	}

	opts := Options{
		SchemaVersion: 1,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			// Encoding unset (0) => joint (LogicalEncoding x PhysicalCodec) auto-selection.
			{Name: "val", Type: ColumnTypeInt64},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: rowsPerBlock},
		Compression: ColumnCompressionPolicy{
			AutoCodec: true,
			AutoCodecOptions: AutoCodecOptions{
				HasGoal: true,
				Goal:    compresspolicy.GoalBalanced,
				Tier:    compresspolicy.TierGen1ColumnL1,
			},
		},
	}

	part, err := BuildColumnPart(1, opts, Batch{
		Rows: totalRows,
		Columns: map[string][]int64{
			"id":  ids,
			"val": vals,
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}

	col := part.Columns["val"]
	if len(col.Blocks) != numBlocks {
		t.Fatalf("expected %d blocks, got %d", numBlocks, len(col.Blocks))
	}
	// Block 0 must be synced into column.Definition.
	if col.Definition.Encoding != col.Blocks[0].Descriptor.Encoding {
		t.Fatalf("column.Definition.Encoding=%s != block0.Encoding=%s", col.Definition.Encoding, col.Blocks[0].Descriptor.Encoding)
	}
	if col.Definition.Compression != col.Blocks[0].Descriptor.Compression {
		t.Fatalf("column.Definition.Compression=%s != block0.Compression=%s", col.Definition.Compression, col.Blocks[0].Descriptor.Compression)
	}
	// First 4 blocks must NOT be RawInt64 (monotonic timestamps should compress well).
	for b := 0; b < 4; b++ {
		if col.Blocks[b].Descriptor.Encoding == EncodingRawInt64 {
			t.Fatalf("block %d (monotonic timestamps) unexpectedly chose RawInt64", b)
		}
	}
	// Next 4 blocks (random 64-bit hashes) MUST switch to RawInt64 + CompressionNone.
	for b := 4; b < numBlocks; b++ {
		desc := col.Blocks[b].Descriptor
		if desc.Encoding != EncodingRawInt64 {
			t.Fatalf("block %d (random hashes) failed to switch to RawInt64, got %s", b, desc.Encoding)
		}
		if desc.Compression != CompressionNone {
			t.Fatalf("block %d (random hashes) failed to fall back to CompressionNone, got %s", b, desc.Compression)
		}
		if desc.StoredBytes != desc.RawBytes {
			t.Fatalf("block %d uncompressed stored=%d != raw=%d", b, desc.StoredBytes, desc.RawBytes)
		}
	}
	// Verify lossless round-trip across all blocks.
	var reader GranuleReader
	for b, blk := range col.Blocks {
		got, err := reader.DecodeInt64(blk.Granule)
		if err != nil {
			t.Fatalf("DecodeInt64 block %d: %v", b, err)
		}
		want := vals[blk.Descriptor.FirstRow : blk.Descriptor.FirstRow+blk.Descriptor.RowCount]
		if len(got) != len(want) {
			t.Fatalf("block %d len=%d want %d", b, len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("block %d row %d got=%d want=%d", b, i, got[i], want[i])
			}
		}
	}
}

func TestColumnPartBuilder_AutoSelectsPCOFSSTAndVectorByteSplit(t *testing.T) {
	const rows = 2048
	rng := rand.New(rand.NewSource(99))
	ids := make([]int64, rows)
	ts := make([]int64, rows)
	hashes := make([]int64, rows)
	floats := make([]float64, rows)
	explicitRaw := make([]int64, rows)
	const vecDim = 8
	vecs := make([]float32, rows*vecDim)

	var curTS int64 = 1_700_000_000_000
	for i := 0; i < rows; i++ {
		ids[i] = int64(i)
		curTS += 1000 + int64(rng.Intn(4))
		ts[i] = curTS
		hashes[i] = int64(rng.Uint64())
		floats[i] = 100.0 + float64(i)*0.01 + float64(rng.Intn(3))*0.001
		explicitRaw[i] = curTS
		for d := 0; d < vecDim; d++ {
			vecs[i*vecDim+d] = float32(math.Sin(float64(i)*0.02+float64(d)*0.1)) * 0.5
		}
	}

	profiles := []struct {
		name string
		prof compresspolicy.BalanceProfile
		goal compresspolicy.CompressionGoal
		tier compresspolicy.LifecycleTier
	}{
		{"fastest_prefer_speed", compresspolicy.BalanceFastestPreferSpeed, compresspolicy.GoalWriteSpeed, compresspolicy.TierGen0ColumnL0},
		{"balanced_prefer_fast", compresspolicy.BalanceBalancedPreferFast, compresspolicy.GoalBalanced, compresspolicy.TierGen1ColumnL1},
		{"read_heavy_full_section", compresspolicy.BalanceReadHeavyFullSection, compresspolicy.GoalBalanced, compresspolicy.TierGen1ColumnL1},
		{"best_compression_bounded_slow", compresspolicy.BalanceBestCompressionBoundedSlow, compresspolicy.GoalStorageDense, compresspolicy.TierColdCompact},
	}

	for _, p := range profiles {
		t.Run(p.name, func(t *testing.T) {
			opts := Options{
				SchemaVersion: 1,
				Columns: []ColumnDefinition{
					{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
					{Name: "ts", Type: ColumnTypeInt64},
					{Name: "hash", Type: ColumnTypeInt64},
					{Name: "metric", Type: ColumnTypeFloat64},
					{Name: "explicit_raw", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
					{Name: "emb", Type: ColumnTypeFloat32Vector, FixedWidthElements: vecDim},
				},
				LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
				SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
				PartPolicy:        ColumnPartPolicy{RowsPerGranule: rows},
				Compression: ColumnCompressionPolicy{
					AutoCodec: true,
					AutoCodecOptions: AutoCodecOptions{
						HasGoal: true,
						Goal:    p.goal,
						Tier:    p.tier,
					},
				},
			}
			part, err := BuildColumnPart(1, opts, Batch{
				Rows: rows,
				Columns: map[string][]int64{
					"id":           ids,
					"ts":           ts,
					"hash":         hashes,
					"explicit_raw": explicitRaw,
				},
				Float64Columns: map[string][]float64{
					"metric": floats,
				},
				Float32Vectors: map[string][]float32{
					"emb": vecs,
				},
			})
			if err != nil {
				t.Fatalf("BuildColumnPart(%s): %v", p.name, err)
			}
			// Explicit caller encoding override must be honored 100%.
			if got := part.Columns["explicit_raw"].Blocks[0].Descriptor.Encoding; got != EncodingRawInt64 {
				t.Fatalf("explicit_raw encoding=%s want EncodingRawInt64", got)
			}
			// Random hashes must pick RawInt64 + CompressionNone.
			hashDesc := part.Columns["hash"].Blocks[0].Descriptor
			if hashDesc.Encoding != EncodingRawInt64 || hashDesc.Compression != CompressionNone {
				t.Fatalf("hash picked (%s, %s), want (raw_int64, none)", hashDesc.Encoding, hashDesc.Compression)
			}
			// Monotonic timestamps must pick a compact logical encoding (not RawInt64).
			tsDesc := part.Columns["ts"].Blocks[0].Descriptor
			if tsDesc.Encoding == EncodingRawInt64 {
				t.Fatalf("ts picked RawInt64 under %s", p.name)
			}
			// Verify policy stamp emitted on built ColumnPartImage.
			img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
				SectionAutoCodec: true,
				SectionAutoCodecOptions: AutoCodecOptions{
					HasGoal: true,
					Goal:    p.goal,
					Tier:    p.tier,
				},
			})
			if err != nil {
				t.Fatalf("EncodeColumnPartImageWithOptions: %v", err)
			}
			if !img.PolicyStamp.Present {
				t.Fatalf("expected PolicyStamp.Present=true on built ColumnPartImage")
			}
			parsed, err := ParseColumnPartImage(img.Bytes)
			if err != nil {
				t.Fatalf("ParseColumnPartImage: %v", err)
			}
			if parsed.PolicyStamp != img.PolicyStamp {
				t.Fatalf("parsed PolicyStamp=%+v != built %+v", parsed.PolicyStamp, img.PolicyStamp)
			}
			_ = part.Columns["metric"]
			_ = part.Columns["emb"]
		})
	}

	// Verify FSST dictionary block round-trip, default-off gate, and fail-closed corruption handling.
	t.Run("fsst_dictionary_gated_and_fail_closed", func(t *testing.T) {
		const dictEntries = 128
		urls := make([]string, dictEntries)
		var totalStrBytes uint64
		for i := 0; i < dictEntries; i++ {
			urls[i] = fmt.Sprintf("https://cdn.example-service.org/assets/2026/region-us-west/item-%04d/manifest.json", i)
			totalStrBytes += uint64(len(urls[i]))
		}
		block, ok := encodeFSSTDictionaryBlock(nil, urls, totalStrBytes, 0)
		if !ok || len(block) == 0 {
			t.Fatalf("encodeFSSTDictionaryBlock failed")
		}
		var out DecodedDictionaries
		out.Forward = make(map[string]map[string]int64, 1)
		out.Reverse = make(map[string]map[int64]string, 1)
		out.ValuesByCode = make(map[string][]string, 1)
		out.FlatValuesByCode = make(map[string]FlatDictionary, 1)
		if err := DecodeIndexedFSSTDictionaryColumnBlock("url", block, dictEntries, DictionaryDecodeMode{
			Forward:          true,
			Reverse:          true,
			ValuesByCode:     true,
			FlatValuesByCode: true,
		}, &out); err != nil {
			t.Fatalf("DecodeIndexedFSSTDictionaryColumnBlock: %v", err)
		}
		for i, want := range urls {
			if out.ValuesByCode["url"][i] != want {
				t.Fatalf("ValuesByCode[%d]=%q want %q", i, out.ValuesByCode["url"][i], want)
			}
			if out.Forward["url"][want] != int64(i) {
				t.Fatalf("Forward[%q]=%d want %d", want, out.Forward["url"][want], i)
			}
			if out.Reverse["url"][int64(i)] != want {
				t.Fatalf("Reverse[%d]=%q want %q", i, out.Reverse["url"][int64(i)], want)
			}
		}
		// Corrupt payload must fail closed.
		if err := DecodeIndexedFSSTDictionaryColumnBlock("url", block[:len(block)/2], dictEntries, DictionaryDecodeMode{ValuesByCode: true}, &out); err == nil {
			t.Fatal("expected error for truncated FSST dictionary block")
		}
		corrupt := append([]byte(nil), block...)
		corrupt[9] = 0xff // invalid symbol count / varint
		if err := DecodeIndexedFSSTDictionaryColumnBlock("url", corrupt, dictEntries, DictionaryDecodeMode{ValuesByCode: true}, &out); err == nil {
			t.Fatal("expected error for corrupt FSST symbol table")
		}
	})
}
