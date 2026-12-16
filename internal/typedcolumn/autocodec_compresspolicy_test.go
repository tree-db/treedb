package typedcolumn

import (
	"bytes"
	"encoding/binary"
	"math"
	"sync"
	"testing"

	"github.com/tree-db/minlz"
	"treedb.dev/internal/compresspolicy"
)

func makeAutoCodecSplitMix64Block(size int, seed uint64) []byte {
	out := make([]byte, size)
	x := seed
	for off := 0; off < size; off += 8 {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z ^= z >> 31
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], z)
		copy(out[off:], tmp[:])
	}
	return out
}

// makeAutoCodecByteSplitFloat32Block generates realistic normalized float32
// embedding vectors pre-transformed through ByteSplit4 (matching
// EncodingByteSplitFloat32Vector). Exponent/sign byte planes cluster tightly
// while low mantissa planes remain high-entropy, so ByteSplit4 + AutoCodec
// cleanly distinguishes Raw, MinLZ, and ZSTD goals.
func makeAutoCodecByteSplitFloat32Block(t *testing.T, rows, dims int) []byte {
	t.Helper()
	vals := make([]float32, rows*dims)
	x := uint64(0x123456789abcdef0)
	for i := range vals {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z ^= z >> 31
		// Realistic embedding components in [-0.25, +0.25] with clustered exponents.
		u := float64(z>>11) / float64(uint64(1)<<53)
		vals[i] = float32((u - 0.5) * 0.5)
		if math.IsNaN(float64(vals[i])) {
			vals[i] = 0
		}
	}
	raw, err := encodeByteSplitFloat32Payload(nil, vals)
	if err != nil {
		t.Fatalf("encodeByteSplitFloat32Payload: %v", err)
	}
	return raw
}

func TestAutoCodecCompressionGoalBehaviorAndMonotonicity(t *testing.T) {
	logBody64k := makeAutoCodecLogBodyBlock(64 << 10)
	byteSplit64k := makeAutoCodecByteSplitFloat32Block(t, 128, 128) // 64 KiB
	incompressible64k := makeAutoCodecSplitMix64Block(64<<10, 0xfeedfacecafebeef)

	t.Run("goal_off_bypasses_all_compressors", func(t *testing.T) {
		for _, payload := range [][]byte{logBody64k, byteSplit64k, incompressible64k} {
			var st autoCodecEncodeStats
			codec, out, err := encodeAutoBlock(nil, payload, AutoCodecOptions{
				HasGoal: true,
				Goal:    compresspolicy.GoalOff,
				Tier:    compresspolicy.TierGen1ColumnL1,
			}, &st)
			if err != nil {
				t.Fatalf("GoalOff encode: %v", err)
			}
			if codec != CompressionNone || !bytes.Equal(out, payload) {
				t.Fatalf("GoalOff codec=%s len=%d want none/%d", codec, len(out), len(payload))
			}
			if st.minlzTrials != 0 || st.zstdTrials != 0 || st.zstdProbes != 0 {
				t.Fatalf("GoalOff must skip all trials, got %+v", st)
			}
		}
	})

	t.Run("goal_read_latency_minlz_only_skips_zstd", func(t *testing.T) {
		for _, tier := range []compresspolicy.LifecycleTier{
			compresspolicy.TierGen0ColumnL0,
			compresspolicy.TierGen1ColumnL1,
			compresspolicy.TierColdCompact,
		} {
			var st autoCodecEncodeStats
			codec, out, err := encodeAutoBlock(nil, logBody64k, AutoCodecOptions{
				HasGoal: true,
				Goal:    compresspolicy.GoalReadLatency,
				Tier:    tier,
			}, &st)
			if err != nil {
				t.Fatalf("GoalReadLatency/%s encode: %v", tier, err)
			}
			if codec != CompressionMinLZ {
				t.Fatalf("GoalReadLatency/%s codec=%s want minlz", tier, codec)
			}
			if st.minlzTrials != 1 || st.zstdTrials != 0 || st.zstdProbes != 0 {
				t.Fatalf("GoalReadLatency/%s must skip ZSTD trial completely, got %+v", tier, st)
			}
			decoded, err := DecodeAutoBlock(nil, codec, len(logBody64k), out, 0)
			if err != nil || !bytes.Equal(decoded, logBody64k) {
				t.Fatalf("GoalReadLatency/%s round-trip failed: err=%v", tier, err)
			}
		}
	})

	t.Run("incompressible_splitmix64_stays_raw_for_all_goals", func(t *testing.T) {
		goals := []compresspolicy.CompressionGoal{
			compresspolicy.GoalOff,
			compresspolicy.GoalReadLatency,
			compresspolicy.GoalWriteSpeed,
			compresspolicy.GoalBalanced,
			compresspolicy.GoalStorageDense,
		}
		for _, goal := range goals {
			var st autoCodecEncodeStats
			codec, out, err := encodeAutoBlock(nil, incompressible64k, AutoCodecOptions{
				HasGoal: true,
				Goal:    goal,
				Tier:    compresspolicy.TierGen1ColumnL1,
			}, &st)
			if err != nil {
				t.Fatalf("goal=%s encode: %v", goal, err)
			}
			if codec != CompressionNone || !bytes.Equal(out, incompressible64k) {
				t.Fatalf("goal=%s incompressible codec=%s len=%d want none/%d", goal, codec, len(out), len(incompressible64k))
			}
			if goal != compresspolicy.GoalStorageDense && (st.zstdTrials != 0 || st.zstdProbes != 0) {
				t.Fatalf("goal=%s incompressible should skip ZSTD completely, got %+v", goal, st)
			}
			if goal == compresspolicy.GoalStorageDense && (st.zstdProbes != 1 || st.zstdTrials != 0) {
				t.Fatalf("GoalStorageDense incompressible should fast-reject after 4KiB probe, got %+v", st)
			}
		}
	})

	t.Run("monotonic_stored_bytes_across_goals", func(t *testing.T) {
		goals := []compresspolicy.CompressionGoal{
			compresspolicy.GoalOff,
			compresspolicy.GoalReadLatency,
			compresspolicy.GoalWriteSpeed,
			compresspolicy.GoalBalanced,
			compresspolicy.GoalStorageDense,
		}
		datasets := []struct {
			name string
			raw  []byte
		}{
			{name: "json_log_64k", raw: logBody64k},
			{name: "bytesplit_float32_64k", raw: byteSplit64k},
			{name: "splitmix64_incompressible_64k", raw: incompressible64k},
		}

		for _, ds := range datasets {
			t.Run(ds.name, func(t *testing.T) {
				prevBytes := math.MaxInt
				var prevGoal compresspolicy.CompressionGoal
				sizes := make(map[compresspolicy.CompressionGoal]int, len(goals))
				codecs := make(map[compresspolicy.CompressionGoal]Compression, len(goals))
				for _, goal := range goals {
					codec, out, err := EncodeAutoBlock(nil, ds.raw, AutoCodecOptions{
						HasGoal: true,
						Goal:    goal,
					})
					if err != nil {
						t.Fatalf("EncodeAutoBlock(%s/%s): %v", ds.name, goal, err)
					}
					decoded, err := DecodeAutoBlock(nil, codec, len(ds.raw), out, 0)
					if err != nil || !bytes.Equal(decoded, ds.raw) {
						t.Fatalf("DecodeAutoBlock(%s/%s): err=%v", ds.name, goal, err)
					}
					sizes[goal] = len(out)
					codecs[goal] = codec
					if len(out) > prevBytes {
						t.Fatalf("%s non-monotonic size: %s (%dB, %s) > %s (%dB, %s)",
							ds.name, goal, len(out), codec, prevGoal, prevBytes, codecs[prevGoal])
					}
					prevBytes = len(out)
					prevGoal = goal
				}
				t.Logf("%s: off=%d(%s) read_latency=%d(%s) write_speed=%d(%s) balanced=%d(%s) dense=%d(%s)",
					ds.name,
					sizes[compresspolicy.GoalOff], codecs[compresspolicy.GoalOff],
					sizes[compresspolicy.GoalReadLatency], codecs[compresspolicy.GoalReadLatency],
					sizes[compresspolicy.GoalWriteSpeed], codecs[compresspolicy.GoalWriteSpeed],
					sizes[compresspolicy.GoalBalanced], codecs[compresspolicy.GoalBalanced],
					sizes[compresspolicy.GoalStorageDense], codecs[compresspolicy.GoalStorageDense],
				)
				if ds.name == "json_log_64k" || ds.name == "bytesplit_float32_64k" {
					if sizes[compresspolicy.GoalStorageDense] >= sizes[compresspolicy.GoalOff] {
						t.Fatalf("%s expected StorageDense (%dB) < Off (%dB)",
							ds.name, sizes[compresspolicy.GoalStorageDense], sizes[compresspolicy.GoalOff])
					}
				}
			})
		}
	})

	t.Run("invalid_goal_fails_closed", func(t *testing.T) {
		if _, _, err := EncodeAutoBlock(nil, logBody64k, AutoCodecOptions{
			HasGoal: true,
			Goal:    compresspolicy.CompressionGoal(99),
		}); err == nil {
			t.Fatal("expected error for invalid CompressionGoal")
		}
	})
}

func TestAutoCodecThreeZSTDLevelsPooledZeroAllocAndRace(t *testing.T) {
	logBody64k := makeAutoCodecLogBodyBlock(64 << 10)
	levels := []compresspolicy.ZSTDLevelHint{
		compresspolicy.ZSTDLevelFastest,
		compresspolicy.ZSTDLevelDefault,
		compresspolicy.ZSTDLevelBetter,
	}

	// Verify all three pooled ZSTD levels round-trip and allocate 0/op after warmup.
	for _, level := range levels {
		enc, err := getZstdEncoderForLevel(level)
		if err != nil {
			t.Fatalf("getZstdEncoderForLevel(%s): %v", level, err)
		}
		dst := make([]byte, 0, len(logBody64k)+1024)
		out := enc.EncodeAll(logBody64k, dst[:0])
		putZstdEncoderForLevel(level, enc)

		decoded, err := DecodeAutoBlock(nil, CompressionZSTD, len(logBody64k), out, 0)
		if err != nil || !bytes.Equal(decoded, logBody64k) {
			t.Fatalf("level=%s decode mismatch: err=%v", level, err)
		}
		if !queryReadyTestRaceEnabled {
			allocs := testing.AllocsPerRun(50, func() {
				e, err := getZstdEncoderForLevel(level)
				if err != nil {
					t.Fatalf("getZstdEncoderForLevel(%s): %v", level, err)
				}
				_ = e.EncodeAll(logBody64k, dst[:0])
				putZstdEncoderForLevel(level, e)
			})
			if allocs != 0 {
				t.Fatalf("level=%s pooled encode allocs/op=%.1f want 0", level, allocs)
			}
		}
	}

	// Verify GoalReadLatency and GoalOff steady-state 0 allocs/op.
	if !queryReadyTestRaceEnabled {
		eDst := make([]byte, 0, minlz.MaxEncodedLen(len(logBody64k)))
		for _, goal := range []compresspolicy.CompressionGoal{
			compresspolicy.GoalOff,
			compresspolicy.GoalReadLatency,
			compresspolicy.GoalWriteSpeed,
			compresspolicy.GoalBalanced,
			compresspolicy.GoalStorageDense,
		} {
			opts := AutoCodecOptions{HasGoal: true, Goal: goal, Tier: compresspolicy.TierGen1ColumnL1}
			if _, _, err := EncodeAutoBlock(eDst[:0], logBody64k, opts); err != nil {
				t.Fatalf("warm %s: %v", goal, err)
			}
			allocs := testing.AllocsPerRun(50, func() {
				if _, _, err := EncodeAutoBlock(eDst[:0], logBody64k, opts); err != nil {
					t.Fatalf("encode %s: %v", goal, err)
				}
			})
			if allocs != 0 {
				t.Fatalf("goal=%s encode allocs/op=%.1f want 0", goal, allocs)
			}
		}
	}

	// Concurrent -race safety across all 3 pooled ZSTD levels.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			dst := make([]byte, 0, len(logBody64k)+1024)
			for iter := 0; iter < 16; iter++ {
				lvl := levels[(id+iter)%len(levels)]
				enc, err := getZstdEncoderForLevel(lvl)
				if err != nil {
					errCh <- err
					return
				}
				encoded := enc.EncodeAll(logBody64k, dst[:0])
				putZstdEncoderForLevel(lvl, enc)
				dec, err := DecodeAutoBlock(nil, CompressionZSTD, len(logBody64k), encoded, 0)
				if err != nil {
					errCh <- err
					return
				}
				if !bytes.Equal(dec, logBody64k) {
					errCh <- bytes.ErrTooLarge
					return
				}
			}
		}(worker)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent 3-level ZSTD pool failed: %v", err)
		}
	}
}

func TestAutoCodecPartMultiBlockLockedZSTDLevelAndTCIMHeaderFlags(t *testing.T) {
	const (
		rowsPerGranule = 8192
		numBlocks      = 4
		totalRows      = rowsPerGranule * numBlocks
	)
	ids := make([]int64, totalRows)
	for i := 0; i < totalRows; i++ {
		ids[i] = int64(i + 1)
	}
	zstdCodes, card := ac2MakeSpeedVsBalancedCodes(totalRows)

	dicts := map[string]map[string]int64{
		"zstd_col": make(map[string]int64, card),
	}
	for c := 0; c < int(card); c++ {
		dicts["zstd_col"][string(bytes.Repeat([]byte{'a' + byte(c%26)}, 24))+string([]byte{'0' + byte(c/100), '0' + byte((c/10)%10), '0' + byte(c%10)})] = int64(c)
	}

	buildGoalImage := func(goal compresspolicy.CompressionGoal, tier compresspolicy.LifecycleTier) (*ColumnPart, ColumnPartImage) {
		autoOpts := AutoCodecOptions{
			// Leave Profile zero on purpose to verify HasGoal drives both
			// lockedZSTDLevel across blocks 1..N and TCIM v4 header flags.
			HasGoal: true,
			Goal:    goal,
			Tier:    tier,
		}
		opts := Options{
			SchemaVersion: 11,
			Columns: []ColumnDefinition{
				{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
				{Name: "zstd_col", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Cardinality: card},
			},
			LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
			SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
			PartPolicy:        ColumnPartPolicy{RowsPerGranule: rowsPerGranule},
			Compression: ColumnCompressionPolicy{
				AutoCodec:        true,
				AutoCodecOptions: autoOpts,
			},
		}
		part, err := BuildColumnPart(99, opts, Batch{
			Rows: totalRows,
			Columns: map[string][]int64{
				"id":       ids,
				"zstd_col": zstdCodes,
			},
		})
		if err != nil {
			t.Fatalf("BuildColumnPart(%s/%s): %v", goal, tier, err)
		}
		img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
			Dictionaries:            dicts,
			SectionAutoCodec:        true,
			SectionAutoCodecOptions: autoOpts,
		})
		if err != nil {
			t.Fatalf("BuildColumnPartImage(%s/%s): %v", goal, tier, err)
		}
		return part, img
	}

	cases := []struct {
		goal        compresspolicy.CompressionGoal
		tier        compresspolicy.LifecycleTier
		wantProfile string
	}{
		{compresspolicy.GoalOff, compresspolicy.TierGen1ColumnL1, ""},
		{compresspolicy.GoalReadLatency, compresspolicy.TierGen1ColumnL1, AutoCodecSpeed.String()},
		{compresspolicy.GoalWriteSpeed, compresspolicy.TierGen0ColumnL0, AutoCodecSpeed.String()},
		{compresspolicy.GoalBalanced, compresspolicy.TierGen1ColumnL1, AutoCodecBalanced.String()},
		{compresspolicy.GoalStorageDense, compresspolicy.TierGen1ColumnL1, AutoCodecDensity.String()},
	}
	partsByGoal := make(map[compresspolicy.CompressionGoal]*ColumnPart, len(cases))
	imgsByGoal := make(map[compresspolicy.CompressionGoal]ColumnPartImage, len(cases))
	for _, tc := range cases {
		part, img := buildGoalImage(tc.goal, tc.tier)
		partsByGoal[tc.goal] = part
		imgsByGoal[tc.goal] = img
		if img.AutoCodecProfile != tc.wantProfile {
			t.Fatalf("%s/%s TCIM AutoCodecProfile=%q want %q", tc.goal, tc.tier, img.AutoCodecProfile, tc.wantProfile)
		}
		parsed, err := ParseColumnPartImage(img.Bytes)
		if err != nil {
			t.Fatalf("ParseColumnPartImage(%s/%s): %v", tc.goal, tc.tier, err)
		}
		if parsed.AutoCodecProfile != tc.wantProfile {
			t.Fatalf("%s/%s parsed TCIM AutoCodecProfile=%q want %q", tc.goal, tc.tier, parsed.AutoCodecProfile, tc.wantProfile)
		}
	}

	// GoalOff must store every column and section uncompressed.
	for _, sec := range imgsByGoal[compresspolicy.GoalOff].Sections {
		if sec.Compression != CompressionNone {
			t.Fatalf("GoalOff section %s/%s compression=%s want none", sec.Kind, sec.Column, sec.Compression)
		}
	}
	// GoalReadLatency must never emit ZSTD in any column or auxiliary section.
	for _, sec := range imgsByGoal[compresspolicy.GoalReadLatency].Sections {
		if sec.Compression == CompressionZSTD {
			t.Fatalf("GoalReadLatency section %s/%s unexpectedly used ZSTD", sec.Kind, sec.Column)
		}
	}

	// Verify multi-block GoalStorageDense preserves locked ZSTD BetterCompression
	// across blocks 1..N (not falling back to SpeedDefault when Profile==0).
	balCol := partsByGoal[compresspolicy.GoalBalanced].Columns["zstd_col"]
	denCol := partsByGoal[compresspolicy.GoalStorageDense].Columns["zstd_col"]
	if len(balCol.Blocks) != numBlocks || len(denCol.Blocks) != numBlocks {
		t.Fatalf("unexpected block counts: bal=%d den=%d want %d", len(balCol.Blocks), len(denCol.Blocks), numBlocks)
	}
	if balCol.Definition.Compression != CompressionZSTD || denCol.Definition.Compression != CompressionZSTD {
		t.Fatalf("expected ZSTD on both Balanced (%s) and StorageDense (%s)", balCol.Definition.Compression, denCol.Definition.Compression)
	}
	var balTailBytes, denTailBytes int
	for bi := 1; bi < numBlocks; bi++ {
		balTailBytes += balCol.Blocks[bi].Descriptor.StoredBytes
		denTailBytes += denCol.Blocks[bi].Descriptor.StoredBytes
	}
	if denTailBytes >= balTailBytes {
		t.Fatalf("expected multi-block GoalStorageDense blocks 1..N (%dB) < GoalBalanced (%dB) using locked BetterCompression", denTailBytes, balTailBytes)
	}

	// Verify shouldUseFrontCodedDictionaryBlock respects HasGoal directly.
	if !shouldUseFrontCodedDictionaryBlock(64<<10, 10000, CompressionZSTD, 9400, CompressionZSTD, true, AutoCodecOptions{
		HasGoal: true,
		Goal:    compresspolicy.GoalStorageDense,
		Tier:    compresspolicy.TierGen1ColumnL1,
	}) {
		t.Fatal("expected GoalStorageDense to accept 6% front-coded savings")
	}
	if shouldUseFrontCodedDictionaryBlock(64<<10, 10000, CompressionZSTD, 9400, CompressionZSTD, true, AutoCodecOptions{
		HasGoal: true,
		Goal:    compresspolicy.GoalBalanced,
		Tier:    compresspolicy.TierGen1ColumnL1,
	}) {
		t.Fatal("expected GoalBalanced to reject 6% front-coded savings (< 12%)")
	}
}
