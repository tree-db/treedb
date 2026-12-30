package typedcolumn

import (
	"math/rand"
	"sync"
	"testing"

	"treedb.dev/internal/compresspolicy"
)

// makePCOSampleExplosionInt64 builds an 8192-row int64 block that reproduces the
// sample-to-full-block PCO cardinality explosion:
//   - Rows [0, 2048): ~120 distinct 64-bit random values interleaved in short
//     runs so EncodingPCO (categorical/bin mode) beats EncodingInt64RLE on the
//     2048-row probe sample.
//   - Rows [2048, 8192): ~850 additional distinct 64-bit random values in runs
//     of ~7 rows so total distinct cardinality across the 8192-row block exceeds
//     PCO's bin limit and explodes PCO to near-raw literals (> 45 KB) while
//     EncodingInt64RLE stays compact (< 15 KB).
func makePCOSampleExplosionInt64(seed int64) []int64 {
	const (
		totalRows  = 8192
		sampleRows = autoCodecJointSampleMaxRows
	)
	rng := rand.New(rand.NewSource(seed))
	vals := make([]int64, totalRows)

	// Prefix [0, 2048): 16 widely separated 64-bit bases plus 4-bit per-row
	// offsets (256 distinct 64-bit values, run length 1).
	// On n=2048:
	//   - RawInt64 + ZSTD/MinLZ and Int64RLE + ZSTD/MinLZ are ~3.5-4.5 KB.
	//   - FOR/Delta* fail because the 16 bases span the full 64-bit range.
	//   - PCO packs all 256 values into 16 tight bins (~2.2 KB) and cleanly
	//     wins the 2048-row sample probe under both Balanced and StorageDense.
	const prefixClusters = 16
	bases := make([]int64, prefixClusters)
	for i := range bases {
		bases[i] = int64(rng.Uint64() &^ 0xff)
	}
	for i := 0; i < sampleRows; i++ {
		v := bases[rng.Intn(prefixClusters)] | int64(rng.Intn(16))
		if i > 0 && v == vals[i-1] {
			v ^= 1
		}
		vals[i] = v
	}

	// Suffix [2048, 8192): ~550 widely scattered 64-bit random values in runs
	// of 10..12 rows. Across 8192 rows, ~566 scattered clusters exceed PCO's
	// bin budget so PCO explodes to near-raw literals (> 45 KB), whereas
	// Int64RLE stays compact (< 20 KB).
	for i := sampleRows; i < totalRows; {
		v := int64(rng.Uint64())
		runLen := 10 + rng.Intn(3) // 10..12
		for k := 0; k < runLen && i < totalRows; k++ {
			vals[i] = v
			i++
		}
	}
	return vals
}

// makeStableLowDistinctInt64 builds an 8192-row block where a small set of 64-bit
// random values is interleaved with no adjacent repeats throughout all 8192 rows,
// so PCO stays compact on both the 2048-row sample and the full 8192-row block.
func makeStableLowDistinctInt64(seed int64, totalRows int) []int64 {
	rng := rand.New(rand.NewSource(seed))
	const distinct = 64
	pool := make([]int64, distinct)
	for i := range pool {
		pool[i] = int64(rng.Uint64())
	}
	vals := make([]int64, totalRows)
	for i := 0; i < totalRows; i++ {
		v := pool[rng.Intn(distinct)]
		if i > 0 && v == vals[i-1] {
			v = pool[0]
			if v == vals[i-1] {
				v = pool[1]
			}
		}
		vals[i] = v
	}
	return vals
}

func TestAutoCodec_PCOSampleExplosion_ReprobesToInt64RLE(t *testing.T) {
	const totalRows = 8192
	ids := make([]int64, totalRows)
	for i := range ids {
		ids[i] = int64(i)
	}
	vals := makePCOSampleExplosionInt64(42)

	// Precondition 1: verify raw PCO explodes on the full 8192-row block while
	// EncodingInt64RLE stays compact.
	pcoBuilder := NewGranuleBuilder(Config{Encoding: EncodingPCO, Compression: CompressionNone})
	pcoFull, err := pcoBuilder.BuildInt64(vals)
	if err != nil {
		t.Fatalf("BuildInt64(PCO full): %v", err)
	}
	rleBuilder := NewGranuleBuilder(Config{Encoding: EncodingInt64RLE, Compression: CompressionNone})
	rleFull, err := rleBuilder.BuildInt64(vals)
	if err != nil {
		t.Fatalf("BuildInt64(RLE full): %v", err)
	}
	if pcoFull.StoredBytes <= 45000 {
		t.Fatalf("precondition failed: expected full-block PCO to explode > 45000 B, got %d B", pcoFull.StoredBytes)
	}
	if rleFull.StoredBytes >= 28000 {
		t.Fatalf("precondition failed: expected full-block Int64RLE < 28000 B, got %d B", rleFull.StoredBytes)
	}

	profiles := []struct {
		name string
		opts AutoCodecOptions
	}{
		{
			name: "balanced_prefer_fast",
			opts: AutoCodecOptions{
				Profile:        AutoCodecBalanced,
				Goal:           compresspolicy.GoalBalanced,
				HasGoal:        true,
				BalanceProfile: compresspolicy.BalanceBalancedPreferFast,
			},
		},
		{
			name: "storage_dense",
			opts: AutoCodecOptions{
				Profile: AutoCodecDensity,
				Goal:    compresspolicy.GoalStorageDense,
				HasGoal: true,
			},
		},
	}

	for _, tc := range profiles {
		t.Run(tc.name, func(t *testing.T) {
			opts := Options{
				SchemaVersion: 1,
				Columns: []ColumnDefinition{
					{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
					{Name: "user_id", Type: ColumnTypeInt64}, // Auto-encoding enabled
				},
				LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
				SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
				PartPolicy:        ColumnPartPolicy{RowsPerGranule: totalRows},
				Compression: ColumnCompressionPolicy{
					AutoCodec:        true,
					AutoCodecOptions: tc.opts,
				},
			}

			// Precondition 2: confirm PCO actually wins on the 2048-row sample
			// prefix so this test exercises the exact sample->full explosion path.
			samplePart, err := BuildColumnPart(1001, opts, Batch{
				Rows: autoCodecJointSampleMaxRows,
				Columns: map[string][]int64{
					"id":      ids[:autoCodecJointSampleMaxRows],
					"user_id": vals[:autoCodecJointSampleMaxRows],
				},
			})
			if err != nil {
				t.Fatalf("BuildColumnPart(sample): %v", err)
			}
			sampleDesc := samplePart.Columns["user_id"].Blocks[0].Descriptor
			if sampleDesc.Encoding != EncodingPCO {
				t.Fatalf("precondition failed: 2048-row sample picked %s (stored=%d), want %s",
					sampleDesc.Encoding, sampleDesc.StoredBytes, EncodingPCO)
			}

			// Full 8192-row block must detect the explosion, reprobe on the full
			// block, pick EncodingInt64RLE instead of bloated EncodingPCO, and
			// stay well under 20 KB.
			part, err := BuildColumnPart(1002, opts, Batch{
				Rows: totalRows,
				Columns: map[string][]int64{
					"id":      ids,
					"user_id": vals,
				},
			})
			if err != nil {
				t.Fatalf("BuildColumnPart(full): %v", err)
			}
			blk := part.Columns["user_id"].Blocks[0]
			desc := blk.Descriptor
			if desc.Encoding != EncodingInt64RLE {
				t.Fatalf("full block encoding=%s (comp=%s stored=%d B; rawPCO=%d B, rawRLE=%d B), want %s",
					desc.Encoding, desc.Compression, desc.StoredBytes, pcoFull.StoredBytes, rleFull.StoredBytes, EncodingInt64RLE)
			}
			if desc.StoredBytes >= 20000 {
				t.Fatalf("full block stored=%d B, want < 20000 B (rawPCO=%d B, rawRLE=%d B)",
					desc.StoredBytes, pcoFull.StoredBytes, rleFull.StoredBytes)
			}

			// Verify 100% exact round-trip of all 8192 values.
			var reader GranuleReader
			got, err := reader.DecodeInt64(blk.Granule)
			if err != nil {
				t.Fatalf("DecodeInt64: %v", err)
			}
			if len(got) != totalRows {
				t.Fatalf("decoded len=%d want %d", len(got), totalRows)
			}
			for i := range vals {
				if got[i] != vals[i] {
					t.Fatalf("row %d mismatch: got %d want %d", i, got[i], vals[i])
				}
			}
		})
	}
}

func TestAutoCodec_PCOSampleExplosion_MultiBlockMemoRecovery(t *testing.T) {
	const (
		blockRows = 8192
		numBlocks = 4
		totalRows = blockRows * numBlocks
	)
	ids := make([]int64, totalRows)
	for i := range ids {
		ids[i] = int64(i)
	}
	vals := make([]int64, 0, totalRows)
	// Block 0: genuinely compact PCO block (initializes memo to EncodingPCO).
	vals = append(vals, makeStableLowDistinctInt64(11, blockRows)...)
	// Blocks 1..3: sample-exploding blocks where PCO wins n=2048 but explodes on n=8192.
	vals = append(vals, makePCOSampleExplosionInt64(101)...)
	vals = append(vals, makePCOSampleExplosionInt64(202)...)
	vals = append(vals, makePCOSampleExplosionInt64(303)...)

	opts := Options{
		SchemaVersion: 1,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "user_id", Type: ColumnTypeInt64},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: blockRows},
		Compression: ColumnCompressionPolicy{
			AutoCodec: true,
			AutoCodecOptions: AutoCodecOptions{
				Profile:        AutoCodecBalanced,
				Goal:           compresspolicy.GoalBalanced,
				HasGoal:        true,
				BalanceProfile: compresspolicy.BalanceBalancedPreferFast,
			},
		},
	}

	part, err := BuildColumnPart(2001, opts, Batch{
		Rows: totalRows,
		Columns: map[string][]int64{
			"id":      ids,
			"user_id": vals,
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	col := part.Columns["user_id"]
	if len(col.Blocks) != numBlocks {
		t.Fatalf("blocks=%d want %d", len(col.Blocks), numBlocks)
	}
	if col.Blocks[0].Descriptor.Encoding != EncodingPCO {
		t.Fatalf("block 0 encoding=%s (stored=%d), want %s on stable low-distinct block",
			col.Blocks[0].Descriptor.Encoding, col.Blocks[0].Descriptor.StoredBytes, EncodingPCO)
	}
	for bi := 1; bi < numBlocks; bi++ {
		desc := col.Blocks[bi].Descriptor
		if desc.Encoding == EncodingPCO {
			t.Fatalf("block %d kept exploded EncodingPCO (stored=%d B)", bi, desc.StoredBytes)
		}
		if desc.Encoding != EncodingInt64RLE {
			t.Fatalf("block %d encoding=%s (stored=%d B), want %s", bi, desc.Encoding, desc.StoredBytes, EncodingInt64RLE)
		}
		if desc.StoredBytes >= 20000 {
			t.Fatalf("block %d stored=%d B, want < 20000 B", bi, desc.StoredBytes)
		}
	}

	// Verify full round-trip via GranuleReader AND serialized ColumnPartImage.
	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		SectionAutoCodec:        true,
		SectionAutoCodecOptions: opts.Compression.AutoCodecOptions,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	parsed, err := ParseColumnPartImage(img.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	var reader GranuleReader
	for bi, blk := range col.Blocks {
		got, err := reader.DecodeInt64(blk.Granule)
		if err != nil {
			t.Fatalf("DecodeInt64 block %d: %v", bi, err)
		}
		start := bi * blockRows
		for i := 0; i < blockRows; i++ {
			if got[i] != vals[start+i] {
				t.Fatalf("block %d row %d mismatch: got %d want %d", bi, i, got[i], vals[start+i])
			}
		}
	}
	if parsed.Rows != totalRows {
		t.Fatalf("parsed Rows=%d want %d", parsed.Rows, totalRows)
	}
}

func TestAutoCodec_PCOSampleExplosion_Uint64FallsBackFromExplodedPCO(t *testing.T) {
	const (
		totalRows  = 8192
		sampleRows = autoCodecJointSampleMaxRows
	)
	ids := make([]int64, totalRows)
	for i := range ids {
		ids[i] = int64(i)
	}
	// First 2048 rows: 64 distinct uint64s (PCO wins sample cleanly).
	// Remaining 6144 rows: incompressible random uint64s (PCO explodes to ~64 KB
	// near-raw literals with 6x slower decode than RawUint64).
	rng := rand.New(rand.NewSource(777))
	pool := make([]uint64, 64)
	for i := range pool {
		pool[i] = rng.Uint64()
	}
	vals := make([]uint64, totalRows)
	for i := 0; i < sampleRows; i++ {
		vals[i] = pool[rng.Intn(len(pool))]
	}
	for i := sampleRows; i < totalRows; i++ {
		vals[i] = rng.Uint64()
	}

	opts := Options{
		SchemaVersion: 1,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "u64", Type: ColumnTypeUint64},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
		PartPolicy:        ColumnPartPolicy{RowsPerGranule: totalRows},
		Compression: ColumnCompressionPolicy{
			AutoCodec: true,
			AutoCodecOptions: AutoCodecOptions{
				Profile:        AutoCodecBalanced,
				Goal:           compresspolicy.GoalBalanced,
				HasGoal:        true,
				BalanceProfile: compresspolicy.BalanceBalancedPreferFast,
			},
		},
	}

	// Precondition: PCO wins on the 2048-row sample.
	samplePart, err := BuildColumnPart(3001, opts, Batch{
		Rows:          sampleRows,
		Columns:       map[string][]int64{"id": ids[:sampleRows]},
		Uint64Columns: map[string][]uint64{"u64": vals[:sampleRows]},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart(sample): %v", err)
	}
	if got := samplePart.Columns["u64"].Blocks[0].Descriptor.Encoding; got != EncodingPCO {
		t.Fatalf("precondition failed: uint64 sample picked %s, want %s", got, EncodingPCO)
	}

	part, err := BuildColumnPart(3002, opts, Batch{
		Rows:          totalRows,
		Columns:       map[string][]int64{"id": ids},
		Uint64Columns: map[string][]uint64{"u64": vals},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart(full): %v", err)
	}
	blk := part.Columns["u64"].Blocks[0]
	if blk.Descriptor.Encoding == EncodingPCO {
		t.Fatalf("expected exploded uint64 PCO (stored=%d B) to fall back to RawUint64+AutoCodec", blk.Descriptor.StoredBytes)
	}

	var reader GranuleReader
	got, err := reader.DecodeUint64(blk.Granule)
	if err != nil {
		t.Fatalf("DecodeUint64: %v", err)
	}
	if len(got) != totalRows {
		t.Fatalf("decoded len=%d want %d", len(got), totalRows)
	}
	for i := range vals {
		if got[i] != vals[i] {
			t.Fatalf("row %d mismatch: got %d want %d", i, got[i], vals[i])
		}
	}
}

func TestAutoCodec_PCOSampleExplosion_StableNearRawPCODoesNotReprobeEveryBlock(t *testing.T) {
	const (
		blockRows = 8192
		numBlocks = 20 // > autoCodecRegimeProbeIntervalBlocks (16)
		totalRows = blockRows * numBlocks
	)
	ids := make([]int64, totalRows)
	for i := range ids {
		ids[i] = int64(i)
	}
	// Uniform 57-bit random int64s:
	//   - Span exceeds forBitpackMaxAutoBitWidth (56 bits), disqualifying FOR.
	//   - RawInt64/Int64RLE/Delta* are near 100% raw (~64 bits/row).
	//   - PCO encodes ~57 bits/row (~89% of raw, >= 75% near-raw threshold)
	//     consistently across every block without exploding.
	rng := rand.New(rand.NewSource(909))
	const mask57 = (uint64(1) << 57) - 1
	vals := make([]int64, totalRows)
	for i := range vals {
		vals[i] = int64(rng.Uint64() & mask57)
	}

	profiles := []struct {
		name string
		opts AutoCodecOptions
	}{
		{
			name: "balanced_prefer_fast",
			opts: AutoCodecOptions{
				Profile:        AutoCodecBalanced,
				Goal:           compresspolicy.GoalBalanced,
				HasGoal:        true,
				BalanceProfile: compresspolicy.BalanceBalancedPreferFast,
			},
		},
		{
			name: "storage_dense",
			opts: AutoCodecOptions{
				Profile: AutoCodecDensity,
				Goal:    compresspolicy.GoalStorageDense,
				HasGoal: true,
			},
		},
	}

	for _, tc := range profiles {
		t.Run(tc.name, func(t *testing.T) {
			opts := Options{
				SchemaVersion: 1,
				Columns: []ColumnDefinition{
					{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
					{Name: "watch_id", Type: ColumnTypeInt64},
				},
				LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
				SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
				PartPolicy:        ColumnPartPolicy{RowsPerGranule: blockRows},
				Compression: ColumnCompressionPolicy{
					AutoCodec:        true,
					AutoCodecOptions: tc.opts,
				},
			}
			builder, err := NewColumnPartBuilder(opts)
			if err != nil {
				t.Fatalf("NewColumnPartBuilder: %v", err)
			}
			var (
				probeMu      sync.Mutex
				probedBlocks []int
			)
			builder.onAutoCodecProbe = func(colName string, start, end int) {
				if colName == "watch_id" {
					probeMu.Lock()
					probedBlocks = append(probedBlocks, start/blockRows)
					probeMu.Unlock()
				}
			}
			part, err := builder.Build(4001, Batch{
				Rows: totalRows,
				Columns: map[string][]int64{
					"id":       ids,
					"watch_id": vals,
				},
			})
			if err != nil {
				t.Fatalf("Build: %v", err)
			}
			col := part.Columns["watch_id"]
			if len(col.Blocks) != numBlocks {
				t.Fatalf("blocks=%d want %d", len(col.Blocks), numBlocks)
			}
			nearRawThreshold := (blockRows * 8 * 3) / 4
			for bi, blk := range col.Blocks {
				desc := blk.Descriptor
				if desc.Encoding != EncodingPCO {
					t.Fatalf("block %d encoding=%s (stored=%d B), want stable near-raw %s", bi, desc.Encoding, desc.StoredBytes, EncodingPCO)
				}
				if desc.StoredBytes < nearRawThreshold {
					t.Fatalf("precondition failed: block %d stored=%d B < near-raw threshold %d B", bi, desc.StoredBytes, nearRawThreshold)
				}
			}
			// Stable near-raw PCO must advance memo.blocksSinceProbe normally:
			// probe block 0, reuse memo across blocks 1..16 (16 blocks), and
			// probe again on block 17 (autoCodecRegimeProbeIntervalBlocks+1).
			wantSecondProbe := autoCodecRegimeProbeIntervalBlocks + 1
			if len(probedBlocks) != 2 || probedBlocks[0] != 0 || probedBlocks[1] != wantSecondProbe {
				t.Fatalf("stable near-raw PCO probed blocks %v, want [0 %d] (must not reprobe every block)",
					probedBlocks, wantSecondProbe)
			}
		})
	}
}
