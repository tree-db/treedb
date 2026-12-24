package typedcolumn

import (
	"bytes"
	"encoding/binary"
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
			// Verify metric (float64) encoding, compression accounting, and round-trip.
			metricBlk := part.Columns["metric"].Blocks[0]
			if metricBlk.Descriptor.Encoding != EncodingPCO && metricBlk.Descriptor.Encoding != EncodingRawFloat64 {
				t.Fatalf("metric unexpected encoding=%s", metricBlk.Descriptor.Encoding)
			}
			if metricBlk.Descriptor.Compression == CompressionNone && metricBlk.Descriptor.StoredBytes != metricBlk.Descriptor.RawBytes {
				t.Fatalf("metric uncompressed stored=%d != raw=%d", metricBlk.Descriptor.StoredBytes, metricBlk.Descriptor.RawBytes)
			}
			if metricBlk.Descriptor.Compression != CompressionNone && metricBlk.Descriptor.StoredBytes >= metricBlk.Descriptor.RawBytes {
				t.Fatalf("metric compressed stored=%d >= raw=%d", metricBlk.Descriptor.StoredBytes, metricBlk.Descriptor.RawBytes)
			}
			var gr GranuleReader
			gotMetric, err := gr.DecodeFloat64(metricBlk.Granule)
			if err != nil {
				t.Fatalf("DecodeFloat64(metric): %v", err)
			}
			if len(gotMetric) != len(floats) {
				t.Fatalf("metric len=%d want %d", len(gotMetric), len(floats))
			}
			for i := range floats {
				if math.Float64bits(gotMetric[i]) != math.Float64bits(floats[i]) {
					t.Fatalf("metric[%d]=%v want %v", i, gotMetric[i], floats[i])
				}
			}

			// Verify emb (float32 vector) encoding, compression accounting, and round-trip.
			embBlk := part.Columns["emb"].Blocks[0]
			if embBlk.Descriptor.Encoding != EncodingByteSplitFloat32Vector && embBlk.Descriptor.Encoding != EncodingRawFloat32Vector {
				t.Fatalf("emb unexpected encoding=%s", embBlk.Descriptor.Encoding)
			}
			if embBlk.Descriptor.Compression == CompressionNone && embBlk.Descriptor.StoredBytes != embBlk.Descriptor.RawBytes {
				t.Fatalf("emb uncompressed stored=%d != raw=%d", embBlk.Descriptor.StoredBytes, embBlk.Descriptor.RawBytes)
			}
			if embBlk.Descriptor.Compression != CompressionNone && embBlk.Descriptor.StoredBytes >= embBlk.Descriptor.RawBytes {
				t.Fatalf("emb compressed stored=%d >= raw=%d", embBlk.Descriptor.StoredBytes, embBlk.Descriptor.RawBytes)
			}
			gotEmb, err := gr.DecodeFloat32VectorInto(nil, embBlk.Granule, vecDim)
			if err != nil {
				t.Fatalf("DecodeFloat32VectorInto(emb): %v", err)
			}
			if len(gotEmb) != len(vecs) {
				t.Fatalf("emb len=%d want %d", len(gotEmb), len(vecs))
			}
			for i := range vecs {
				if math.Float32bits(gotEmb[i]) != math.Float32bits(vecs[i]) {
					t.Fatalf("emb[%d]=%v want %v", i, gotEmb[i], vecs[i])
				}
			}
		})
	}

	// Verify FSST dictionary block round-trip, default-off gate, end-to-end
	// BuildColumnPartImage/ParseColumnPartImage behavior, and fail-closed checks.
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

		// Expansion-ratio cap violation must fail closed.
		overExpanded := append([]byte(nil), block...)
		binary.LittleEndian.PutUint64(overExpanded[:8], FSSTDictExpandedBound(uint64(len(overExpanded)), uint64(maxDictionaryDecodedBytes))+1)
		if err := DecodeIndexedFSSTDictionaryColumnBlock("url", overExpanded, dictEntries, DictionaryDecodeMode{ValuesByCode: true}, &out); err == nil {
			t.Fatal("expected error for FSST expansion-ratio cap violation")
		}

		// Duplicate dictionary values must fail closed when Forward map is requested.
		dupURLs := append([]string(nil), urls...)
		dupURLs[1] = dupURLs[0]
		var dupTotal uint64
		for _, s := range dupURLs {
			dupTotal += uint64(len(s))
		}
		dupBlock, ok := encodeFSSTDictionaryBlock(nil, dupURLs, dupTotal, 0)
		if !ok {
			t.Fatal("encodeFSSTDictionaryBlock(dup) failed")
		}
		dupOut := DecodedDictionaries{Forward: make(map[string]map[string]int64, 1)}
		if err := DecodeIndexedFSSTDictionaryColumnBlock("url", dupBlock, dictEntries, DictionaryDecodeMode{Forward: true}, &dupOut); err == nil {
			t.Fatal("expected error for duplicate values in FSST dictionary block")
		}

		// Trailing bytes must fail closed.
		trailing := append(append([]byte(nil), block...), 0x42)
		if err := DecodeIndexedFSSTDictionaryColumnBlock("url", trailing, dictEntries, DictionaryDecodeMode{ValuesByCode: true}, &out); err == nil {
			t.Fatal("expected error for trailing bytes in FSST dictionary block")
		}

		// Per-entry budget violation (single crafted entry expanding past
		// totalStrBytes and past maxColumnPartImageStringBytes) must fail closed.
		var bigSymTbl FSSTTable
		bigSymTbl.Count = 1
		bigSymTbl.Lens[0] = 8
		copy(bigSymTbl.Symbols[0][:], "AAAAAAAA")
		bigTblBytes := bigSymTbl.MarshalBinary()

		// Case A: entry expands beyond totalStrBytes header (4 < 8).
		smallHdr := binary.LittleEndian.AppendUint64(nil, 4)
		smallHdr = binary.AppendUvarint(smallHdr, uint64(len(bigTblBytes)))
		smallHdr = append(smallHdr, bigTblBytes...)
		smallHdr = binary.AppendUvarint(smallHdr, 1)
		smallHdr = append(smallHdr, 0) // expands to 8 bytes > totalStrBytes=4
		if err := DecodeIndexedFSSTDictionaryColumnBlock("url", smallHdr, 1, DictionaryDecodeMode{ValuesByCode: true}, &out); err == nil {
			t.Fatal("expected error for FSST entry expanding beyond remaining totalStrBytes budget")
		}

		// Case B: single entry expands beyond maxColumnPartImageStringBytes.
		numSyms := maxColumnPartImageStringBytes/8 + 1
		wantBigBytes := uint64(numSyms * 8)
		bigEntry := binary.LittleEndian.AppendUint64(nil, wantBigBytes)
		bigEntry = binary.AppendUvarint(bigEntry, uint64(len(bigTblBytes)))
		bigEntry = append(bigEntry, bigTblBytes...)
		bigEntry = binary.AppendUvarint(bigEntry, uint64(numSyms))
		bigEntry = append(bigEntry, make([]byte, numSyms)...) // all code 0 -> 8 bytes each
		if err := DecodeIndexedFSSTDictionaryColumnBlock("url", bigEntry, 1, DictionaryDecodeMode{ValuesByCode: true}, &out); err == nil {
			t.Fatal("expected error for FSST entry exceeding maxColumnPartImageStringBytes")
		}

		// End-to-end BuildColumnPartImage + ParseColumnPartImage with
		// AllowFSSTDictionaries false (default) vs true.
		const e2eDictEntries = 256
		e2eDict := make(map[string]int64, e2eDictEntries)
		e2eIDs := make([]int64, e2eDictEntries)
		e2eCodes := make([]int64, e2eDictEntries)
		// Mix varied prefixes with repeated substrings so FSST compresses
		// substantially better than incremental front-coding.
		prefixes := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta"}
		for i := 0; i < e2eDictEntries; i++ {
			v := fmt.Sprintf("%s://service-%02d.internal.example.org/v2/telemetry/region-us-west-2/shard-%03d/events/%05d/payload.json",
				prefixes[i%len(prefixes)], i%17, i%29, i)
			e2eDict[v] = int64(i)
			e2eIDs[i] = int64(i)
			e2eCodes[i] = int64(i)
		}
		part, err := BuildColumnPart(1, Options{
			SchemaVersion: 1,
			SchemaMode:    ColumnSchemaFixed,
			Columns: []ColumnDefinition{
				{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
				{Name: "url", Type: ColumnTypeLowCardinalityCode, Cardinality: e2eDictEntries},
			},
			LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
			SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
			PartPolicy:        ColumnPartPolicy{RowsPerGranule: e2eDictEntries},
		}, Batch{
			Rows:    e2eDictEntries,
			Columns: map[string][]int64{"id": e2eIDs, "url": e2eCodes},
		})
		if err != nil {
			t.Fatalf("BuildColumnPart(fsst e2e): %v", err)
		}

		dictFlags := func(t *testing.T, img ColumnPartImage) uint16 {
			t.Helper()
			sec, err := img.singleSection(ColumnPartImageSectionDictionaries)
			if err != nil {
				t.Fatalf("singleSection(dictionaries): %v", err)
			}
			rawSec, err := img.dictionarySectionBytes(sec)
			if err != nil {
				t.Fatalf("dictionarySectionBytes: %v", err)
			}
			dec := columnPartImageDecoder{data: rawSec}
			magic, err := dec.u32()
			if err != nil || magic != dictionaryDenseMagic {
				t.Fatalf("unexpected dict magic=%#x err=%v", magic, err)
			}
			ver, err := dec.u16()
			if err != nil || ver != dictionaryIndexedVersion {
				t.Fatalf("unexpected dict version=%d err=%v", ver, err)
			}
			if _, err := dec.u16(); err != nil {
				t.Fatal(err)
			}
			cnt, err := dec.u32()
			if err != nil {
				t.Fatal(err)
			}
			table, err := parseIndexedDictionaryTable(rawSec, &dec, cnt)
			if err != nil {
				t.Fatalf("parseIndexedDictionaryTable: %v", err)
			}
			for _, entry := range table {
				if entry.name == "url" {
					return entry.flags
				}
			}
			t.Fatal("url dictionary entry not found")
			return 0
		}

		// Default (AllowFSSTDictionaries: false) must never emit FSST flag.
		imgDefault, err := BuildColumnPartImage(part, ColumnPartImageOptions{
			Dictionaries:              map[string]map[string]int64{"url": e2eDict},
			PerColumnDictionaryBlocks: true,
			SectionAutoCodec:          true,
			SectionAutoCodecOptions: AutoCodecOptions{
				HasGoal: true,
				Goal:    compresspolicy.GoalStorageDense,
				Tier:    compresspolicy.TierColdCompact,
			},
		})
		if err != nil {
			t.Fatalf("BuildColumnPartImage(default fsst off): %v", err)
		}
		parsedDefault, err := ParseColumnPartImage(imgDefault.Bytes)
		if err != nil {
			t.Fatalf("ParseColumnPartImage(default): %v", err)
		}
		if flags := dictFlags(t, parsedDefault); flags&DictionaryIndexedFlagFSST != 0 {
			t.Fatalf("AllowFSSTDictionaries=false emitted DictionaryIndexedFlagFSST (flags=%#x)", flags)
		}

		// Opt-in (AllowFSSTDictionaries: true) emits DictionaryIndexedFlagFSST
		// and round-trips losslessly through ParseColumnPartImage.
		imgFSST, err := BuildColumnPartImage(part, ColumnPartImageOptions{
			Dictionaries:              map[string]map[string]int64{"url": e2eDict},
			PerColumnDictionaryBlocks: true,
			AllowFSSTDictionaries:     true,
			SectionCompression:        CompressionNone,
		})
		if err != nil {
			t.Fatalf("BuildColumnPartImage(fsst on): %v", err)
		}
		parsedFSST, err := ParseColumnPartImage(imgFSST.Bytes)
		if err != nil {
			t.Fatalf("ParseColumnPartImage(fsst on): %v", err)
		}
		if flags := dictFlags(t, parsedFSST); flags != DictionaryIndexedFlagFSST {
			t.Fatalf("AllowFSSTDictionaries=true flags=%#x want DictionaryIndexedFlagFSST (%#x)", flags, DictionaryIndexedFlagFSST)
		}
		decodedFSST, err := parsedFSST.DictionariesForModes(map[string]DictionaryDecodeMode{
			"url": {Forward: true, Reverse: true, ValuesByCode: true, FlatValuesByCode: true},
		})
		if err != nil {
			t.Fatalf("DictionariesForModes(fsst on): %v", err)
		}
		if len(decodedFSST.Forward["url"]) != len(e2eDict) {
			t.Fatalf("decoded url dict len=%d want %d", len(decodedFSST.Forward["url"]), len(e2eDict))
		}
		for s, code := range e2eDict {
			if got := decodedFSST.Forward["url"][s]; got != code {
				t.Fatalf("Forward[%q]=%d want %d", s, got, code)
			}
			if got := decodedFSST.ValuesByCode["url"][code]; got != s {
				t.Fatalf("ValuesByCode[%d]=%q want %q", code, got, s)
			}
		}

		// Cold point lookups through LookupDictionarySectionValuesAtCodes must
		// handle DictionaryIndexedFlagFSST without falling through to sparse reader.
		fsstSec, err := parsedFSST.singleSection(ColumnPartImageSectionDictionaries)
		if err != nil {
			t.Fatalf("singleSection(dictionaries): %v", err)
		}
		fsstPayload := parsedFSST.Bytes[fsstSec.Offset : fsstSec.Offset+fsstSec.Length]
		for _, code := range []int64{0, int64(len(e2eDict) - 1)} {
			gotMap, err := LookupDictionarySectionValuesAtCodes(fsstSec, fsstPayload, map[string]int64{"url": code}, nil)
			if err != nil {
				t.Fatalf("LookupDictionarySectionValuesAtCodes(code=%d): %v", code, err)
			}
			want := decodedFSST.ValuesByCode["url"][code]
			if gotMap["url"] != want {
				t.Fatalf("LookupDictionarySectionValuesAtCodes(code=%d)=%q want %q", code, gotMap["url"], want)
			}
		}
		if _, err := LookupDictionarySectionValuesAtCodes(fsstSec, fsstPayload, map[string]int64{"url": int64(len(e2eDict))}, nil); err == nil || !strings.Contains(err.Error(), "outside cardinality") {
			t.Fatalf("out-of-range FSST code err=%v want outside cardinality", err)
		}

		// Query-ready budget estimator must charge FSST expanded bound + framing.
		estBytes, ok := indexedDictionarySectionUncompressedBytes(parsedFSST, fsstSec)
		if !ok {
			t.Fatalf("indexedDictionarySectionUncompressedBytes returned ok=false")
		}
		dec := columnPartImageDecoder{data: fsstPayload, offset: dictionaryIndexedHeaderBytes}
		tbl, err := parseIndexedDictionaryTable(fsstPayload, &dec, 1)
		if err != nil {
			t.Fatalf("parseIndexedDictionaryTable: %v", err)
		}
		wantMinEst := int64(dec.offset) + int64(FSSTDictExpandedBound(uint64(tbl[0].rawLen), uint64(maxDictionaryDecodedBytes))) + int64(tbl[0].entryCount)*4
		if estBytes != wantMinEst || estBytes <= int64(len(fsstPayload)) {
			t.Fatalf("indexedDictionarySectionUncompressedBytes=%d want %d (raw payload=%d)", estBytes, wantMinEst, len(fsstPayload))
		}
	})
}

func TestCompeteDictCandidateSubset_EnforcesCeilingsAndRejectsNoWinner(t *testing.T) {
	speedIntent := compresspolicy.Intent{
		Goal: compresspolicy.GoalWriteSpeed,
		Tier: compresspolicy.TierGen0ColumnL0,
	}
	const rawLen = 64 << 10
	// Single-element ZSTD candidate exceeds GoalWriteSpeed@L0 encode ceiling:
	// must NOT short-circuit and accept it.
	singleZSTD := []dictCandidateSpec{
		{rep: dictRepFrontCoded, codec: CompressionZSTD, zstdLevel: compresspolicy.ZSTDLevelDefault, storedLen: 16 << 10},
	}
	if win, ok := competeDictCandidateSubset(rawLen, singleZSTD, []int{0}, speedIntent, compresspolicy.CompetitionLimits{}); ok || win != -1 {
		t.Fatalf("single ZSTD under GoalWriteSpeed@L0: got (%d, %v), want (-1, false)", win, ok)
	}

	// Multiple ZSTD candidates all exceeding GoalWriteSpeed@L0 ceilings produce
	// WinnerIndex < 0 and must return (-1, false) rather than promoting idxMap[0].
	multiZSTD := []dictCandidateSpec{
		{rep: dictRepDense, codec: CompressionZSTD, zstdLevel: compresspolicy.ZSTDLevelDefault, storedLen: 20 << 10},
		{rep: dictRepFrontCoded, codec: CompressionZSTD, zstdLevel: compresspolicy.ZSTDLevelBetter, storedLen: 14 << 10},
	}
	if win, ok := competeDictCandidateSubset(rawLen, multiZSTD, []int{0, 1}, speedIntent, compresspolicy.CompetitionLimits{}); ok || win != -1 {
		t.Fatalf("multi ZSTD under GoalWriteSpeed@L0: got (%d, %v), want (-1, false)", win, ok)
	}

	// In selectDictionaryCandidate with ZSTDExtraSavingsRatio > 0, when ZSTD is
	// rejected (!okZ) and non-ZSTD passes (okNonZ), return bestNonZ.
	mixed := []dictCandidateSpec{
		{rep: dictRepDense, codec: CompressionMinLZ, storedLen: 32 << 10},
		{rep: dictRepFrontCoded, codec: CompressionZSTD, zstdLevel: compresspolicy.ZSTDLevelDefault, storedLen: 16 << 10},
	}
	gotIdx := selectDictionaryCandidate(rawLen, mixed, true, AutoCodecOptions{
		HasGoal:               true,
		Goal:                  compresspolicy.GoalWriteSpeed,
		Tier:                  compresspolicy.TierGen0ColumnL0,
		ZSTDExtraSavingsRatio: 0.05,
	})
	if gotIdx != 0 {
		t.Fatalf("selectDictionaryCandidate with rejected ZSTD got index %d (%+v), want 0 (MinLZ)", gotIdx, mixed[gotIdx])
	}
}

func TestAutoCodec_ZSTDExtraSavingsRatio_SingleCandidateRespectsEncodeCeiling(t *testing.T) {
	// Build a highly repetitive 64 KiB block where ZSTD compresses far better
	// than MinLZ so a single ZSTD level clears ProbeFailed checks, while still
	// exceeding GoalWriteSpeed@L0's encode ceiling.
	var buf bytes.Buffer
	for i := 0; buf.Len() < 64<<10; i++ {
		fmt.Fprintf(&buf, `{"id":%d,"url":"https://api.example.org/v1/items/segment-%03d/detail?env=prod&region=us-west-2"}`+"\n", i, i%128)
	}
	raw64k := buf.Bytes()[:64<<10]

	codec, out, dec, err := EncodeAutoBlockWithDecision(nil, raw64k, AutoCodecOptions{
		HasGoal:               true,
		Goal:                  compresspolicy.GoalWriteSpeed,
		Tier:                  compresspolicy.TierGen0ColumnL0,
		ZSTDExtraSavingsRatio: 0.01,
	}, compresspolicy.ColumnarBlockRegular)
	if err != nil {
		t.Fatalf("EncodeAutoBlockWithDecision: %v", err)
	}
	if codec == CompressionZSTD || strings.HasPrefix(dec.ActualCodec, "zstd") {
		t.Fatalf("ZSTD bypassed GoalWriteSpeed@L0 encode ceiling under ZSTDExtraSavingsRatio: codec=%s decision=%+v", codec, dec)
	}
	got, decErr := DecodeAutoBlock(nil, codec, len(raw64k), out, 0)
	if decErr != nil {
		t.Fatalf("DecodeAutoBlock: %v", decErr)
	}
	if !bytes.Equal(got, raw64k) {
		t.Fatalf("round-trip mismatch")
	}
}

func TestAutoCodec_BalanceProfilePreservedInResolveIntent(t *testing.T) {
	readHeavyOpts := AutoCodecOptions{
		HasGoal:        true,
		Goal:           compresspolicy.GoalBalanced,
		Tier:           compresspolicy.TierGen1ColumnL1,
		BalanceProfile: compresspolicy.BalanceReadHeavyFullSection,
	}
	fastOpts := AutoCodecOptions{
		HasGoal:        true,
		Goal:           compresspolicy.GoalBalanced,
		Tier:           compresspolicy.TierGen1ColumnL1,
		BalanceProfile: compresspolicy.BalanceBalancedPreferFast,
	}

	rhIntent, rhProf, rhSpec, err := resolveAutoCodecBalanceObjective(readHeavyOpts, compresspolicy.ColumnarBlockRegular)
	if err != nil {
		t.Fatalf("resolveAutoCodecBalanceObjective(read_heavy): %v", err)
	}
	fastIntent, fastProf, fastSpec, err := resolveAutoCodecBalanceObjective(fastOpts, compresspolicy.ColumnarBlockRegular)
	if err != nil {
		t.Fatalf("resolveAutoCodecBalanceObjective(balanced_prefer_fast): %v", err)
	}
	if rhIntent.BalanceProfile != compresspolicy.BalanceReadHeavyFullSection || rhProf != compresspolicy.BalanceReadHeavyFullSection {
		t.Fatalf("read_heavy BalanceProfile lost: intent=%v prof=%v", rhIntent.BalanceProfile, rhProf)
	}
	if fastIntent.BalanceProfile != compresspolicy.BalanceBalancedPreferFast || fastProf != compresspolicy.BalanceBalancedPreferFast {
		t.Fatalf("balanced_prefer_fast BalanceProfile lost: intent=%v prof=%v", fastIntent.BalanceProfile, fastProf)
	}
	if rhSpec.EncodeTimeWeight != 0.05 || fastSpec.EncodeTimeWeight != 0.35 {
		t.Fatalf("unexpected EncodeTimeWeight: read_heavy=%v balanced_prefer_fast=%v (want 0.05 vs 0.35)", rhSpec.EncodeTimeWeight, fastSpec.EncodeTimeWeight)
	}

	// Also verify HasGoal=false preserves explicit BalanceProfile.
	profileOnly := AutoCodecOptions{
		Profile:        AutoCodecBalanced,
		BalanceProfile: compresspolicy.BalanceReadHeavyFullSection,
	}
	gotIntent, err := resolveAutoCodecIntent(profileOnly)
	if err != nil {
		t.Fatalf("resolveAutoCodecIntent(profileOnly): %v", err)
	}
	if gotIntent.BalanceProfile != compresspolicy.BalanceReadHeavyFullSection {
		t.Fatalf("profileOnly BalanceProfile=%v want read_heavy_full_section", gotIntent.BalanceProfile)
	}

	// Invalid BalanceProfile fails closed.
	if _, err := resolveAutoCodecIntent(AutoCodecOptions{BalanceProfile: compresspolicy.BalanceProfile(99)}); err == nil {
		t.Fatal("expected invalid BalanceProfile to fail resolveAutoCodecIntent")
	}
	if _, err := normalizeAutoCodecOptions(AutoCodecOptions{BalanceProfile: compresspolicy.BalanceProfile(99)}); err == nil {
		t.Fatal("expected invalid BalanceProfile to fail normalizeAutoCodecOptions")
	}
}

func TestEligibleZSTDLevelsForStream_FastestSkipsDefaultLevel(t *testing.T) {
	var buf [3]compresspolicy.ZSTDLevelHint
	intent := compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierGen0ColumnL0}
	spec := compresspolicy.ResolveColumnarSpec(intent, 64<<10)
	if spec.ZSTDLevel != compresspolicy.ZSTDLevelFastest {
		t.Fatalf("expected TierGen0ColumnL0 ZSTDLevelFastest, got %v", spec.ZSTDLevel)
	}
	levels, minlzOK := eligibleZSTDLevelsForStream(&buf, intent, 64<<10, spec)
	if !minlzOK {
		t.Fatal("expected MinLZ eligible on TierGen0ColumnL0")
	}
	for _, lvl := range levels {
		if lvl == compresspolicy.ZSTDLevelDefault || lvl == compresspolicy.ZSTDLevelBetter {
			t.Fatalf("TierGen0ColumnL0 must not probe heavier ZSTD level %v (levels=%v)", lvl, levels)
		}
	}
}

func TestFSSTDecodeIntoBounded_ZeroMaxBytesWithNonEmptySrc(t *testing.T) {
	var tbl FSSTTable
	tbl.Count = 1
	tbl.Lens[0] = 1
	tbl.Symbols[0][0] = 'a'
	if _, err := tbl.DecodeIntoBounded(nil, []byte{0}, 0); err == nil {
		t.Fatal("expected error for maxBytes=0 with non-empty src")
	}
	out, err := tbl.DecodeIntoBounded(nil, nil, 0)
	if err != nil || len(out) != 0 {
		t.Fatalf("DecodeIntoBounded(nil, nil, 0) = (%v, %v), want (empty, nil)", out, err)
	}
}

func TestNewColumnPartBuilder_ReusingOptionsPreservesAutoEncoding(t *testing.T) {
	opts := Options{
		SchemaVersion:     1,
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64},
			{Name: "val", Type: ColumnTypeInt64},
		},
		Compression: ColumnCompressionPolicy{
			AutoCodec: true,
		},
	}
	b1, err := NewColumnPartBuilder(opts)
	if err != nil {
		t.Fatalf("first NewColumnPartBuilder: %v", err)
	}
	if opts.Columns[0].Encoding != 0 || opts.Columns[1].Encoding != 0 {
		t.Fatalf("normalizeOptions mutated caller opts.Columns: %+v", opts.Columns)
	}
	if !b1.autoEncodingColumns["val"] {
		t.Fatalf("expected b1 to mark val for auto encoding, got %+v", b1.autoEncodingColumns)
	}
	b2, err := NewColumnPartBuilder(opts)
	if err != nil {
		t.Fatalf("second NewColumnPartBuilder: %v", err)
	}
	if !b2.autoEncodingColumns["val"] {
		t.Fatalf("expected b2 to preserve auto encoding for val on reused opts, got %+v", b2.autoEncodingColumns)
	}
}

func TestBuildPartDictCursorFromFSSTColumnBytes(t *testing.T) {
	// Empty entries (0 bytes) must not panic on nil ValuesByCode map.
	cur0, ok, err := buildPartDictCursorFromFSSTColumnBytes(nil, 0, "url")
	if err != nil || !ok || cur0.remapLen != 0 {
		t.Fatalf("empty FSST cursor = (%+v, %v, %v), want (empty, true, nil)", cur0, ok, err)
	}

	makeValues := func(sorted bool) ([]string, uint64) {
		vals := make([]string, 64)
		var total uint64
		for i := range vals {
			idx := i
			if !sorted {
				idx = len(vals) - 1 - i
			}
			s := fmt.Sprintf("https://api.example.org/v1/resource/segment-%03d/detail?env=prod", idx)
			vals[i] = s
			total += uint64(len(s))
		}
		return vals, total
	}
	for _, tc := range []struct {
		name   string
		sorted bool
	}{
		{name: "sorted", sorted: true},
		{name: "unsorted", sorted: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vals, total := makeValues(tc.sorted)
			encoded, ok := encodeFSSTDictionaryBlock(nil, vals, total, int(total)*2)
			if !ok {
				t.Fatalf("encodeFSSTDictionaryBlock returned ok=false")
			}
			cur, ok, err := buildPartDictCursorFromFSSTColumnBytes(encoded, len(vals), "url")
			if err != nil || !ok {
				t.Fatalf("buildPartDictCursorFromFSSTColumnBytes: ok=%v err=%v", ok, err)
			}
			if cur.remapLen != len(vals) {
				t.Fatalf("remapLen=%d, want %d", cur.remapLen, len(vals))
			}
			if tc.sorted && len(cur.codes) != 0 {
				t.Fatalf("expected sorted FSST cursor to leave codes empty, got len=%d", len(cur.codes))
			}
			if !tc.sorted && len(cur.codes) != len(vals) {
				t.Fatalf("expected unsorted FSST cursor to populate codes len=%d, got %d", len(vals), len(cur.codes))
			}
			var prev string
			for i := 0; i < cur.remapLen; i++ {
				idx := i
				if len(cur.codes) > 0 {
					idx = int(cur.codes[i])
				}
				off := int(cur.offs[i])
				n := int(binary.LittleEndian.Uint32(cur.buf[off : off+4]))
				got := string(cur.buf[off+4 : off+4+n])
				if got != vals[idx] {
					t.Fatalf("entry %d = %q, want %q", idx, got, vals[idx])
				}
				if i > 0 && got <= prev {
					t.Fatalf("cursor order not strictly increasing at %d: %q <= %q", i, got, prev)
				}
				prev = got
			}
		})
	}
}
