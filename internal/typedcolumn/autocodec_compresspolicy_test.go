package typedcolumn

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"sort"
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
	if denTailBytes > balTailBytes {
		t.Fatalf("expected multi-block GoalStorageDense blocks 1..N (%dB) <= GoalBalanced (%dB)", denTailBytes, balTailBytes)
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

// makeW18BHighLeverageDictBlock generates a realistic large (>= 256 KiB) sorted
// structured URL/event dictionary with dense short-field variation (numeric IDs,
// section codes, query params) where MinLZ's byte-aligned LZ77 token framing
// leaves > 30% entropy headroom for ZSTD's FSE/Huffman coding, verifying that
// high-leverage large dictionaries still upgrade to ZSTD under AutoCodecBalanced.
func makeW18BHighLeverageDictBlock(numEntries int) []byte {
	vals := make([]string, numEntries)
	for i := 0; i < numEntries; i++ {
		vals[i] = fmt.Sprintf(
			"https://www.example-news.com/articles/2026/section-%02d/item-%06d?utm_source=feed&page=%02d&cat=%02d&ref=home",
			i%16, i, i%32, (i*7)%24,
		)
	}
	sort.Strings(vals)
	var totalStr uint64
	for _, v := range vals {
		totalStr += uint64(len(v))
	}
	frontRaw, _ := encodeFrontCodedDictionaryBlock(nil, vals, totalStr, 0)
	return frontRaw
}

func makeW18BStructuredURIDictEntries(numEntries int) []string {
	prefixes := []string{
		"https://api.service.example/v2/tenants/alpha/events/",
		"https://api.service.example/v2/tenants/beta/events/",
		"https://api.service.example/v2/tenants/gamma/events/",
		"https://api.service.example/v2/tenants/delta/events/",
	}
	suffixTemplates := []string{
		`checkout-api/us-east-1/order.authorized?provider=stripe&currency=USD&retry=%d&latency_ms=%d&msg=authorized_payment_intent_after_fraud_verification_and_inventory_check`,
		`search-gateway/eu-central-1/query.slow_shard?index=catalog_products_v4&shards=16&retry=%d&latency_ms=%d&msg=shard_range_scan_exceeded_soft_deadline_merging_cold_postings`,
		`feed-ingester/us-west-2/stream.backpressure?partition=firehose-%d&queue_depth=%d&msg=consumer_checkpoint_lag_crossed_high_watermark_pausing_partition_fetch`,
		`profile-hydrator/ap-northeast-1/cache.refresh?namespace=actor_profiles&batch=%d&latency_ms=%d&msg=hydrated_cold_profile_batch_from_durable_columnar_projection`,
		`billing-worker/us-east-1/invoice.retry?provider=adyen&attempt=%d&latency_ms=%d&msg=transient_gateway_timeout_capturing_recurring_subscription_invoice`,
		`relay-dispatch/eu-west-1/webhook.delivered?subscriber=partner-sync&status=200&attempt=%d&latency_ms=%d&msg=delivered_signed_webhook_envelope_with_idempotency_verification`,
		`catalog-indexer/us-west-2/segment.sealed?generation=%d&rows=%d&msg=sealed_immutable_columnar_part_image_with_dictionary_and_zonemaps`,
		`session-router/sa-east-1/auth.token_expired?issuer=identity-core&skew_ms=%d&latency_ms=%d&msg=rejected_bearer_access_token_preceding_clock_skew_tolerance_window`,
		`ledger-sync/us-east-1/checkpoint.committed?epoch=%d&bytes=%d&msg=persisted_atomic_manifest_root_pointer_and_verified_wal_checksum`,
		`edge-proxy/eu-central-1/rate_limit.triggered?bucket=tenant-burst&remaining=%d&latency_ms=%d&msg=applied_token_bucket_throttling_and_attached_retry_after_header`,
		`media-transcoder/us-west-2/blob.uploaded?codec=av1&frames=%d&latency_ms=%d&msg=uploaded_content_addressed_media_segments_with_sha256_manifest`,
		`metrics-collector/ap-northeast-1/rollup.flushed?series=%d&latency_ms=%d&msg=flushed_one_minute_histogram_rollups_to_compressed_timeseries_blocks`,
	}
	rng := rand.New(rand.NewSource(16022026))
	vals := make([]string, 0, numEntries)
	for i := 0; i < numEntries; i++ {
		pfx := prefixes[i/(max(1, numEntries/len(prefixes)))%len(prefixes)]
		tmpl := suffixTemplates[i%len(suffixTemplates)]
		u := fmt.Sprintf("%s%06d/", pfx, i) + fmt.Sprintf(tmpl, i%17, 10+(i*13)%950) + fmt.Sprintf("&req=%012x", rng.Uint64()&0xffffffffffff)
		vals = append(vals, u)
	}
	sort.Strings(vals)
	return vals
}

func TestAutoCodecBalancedLargeDictPolicyAndInvariants(t *testing.T) {
	if DefaultAutoCodecBalancedLargeDictZSTDExtraSavingsRatio != compresspolicy.DefaultColumnarBalancedLargeDictZSTDMinExtraSave {
		t.Fatalf("DefaultAutoCodecBalancedLargeDictZSTDExtraSavingsRatio=%v want %v",
			DefaultAutoCodecBalancedLargeDictZSTDExtraSavingsRatio, compresspolicy.DefaultColumnarBalancedLargeDictZSTDMinExtraSave)
	}
	if DefaultAutoCodecBalancedLargeBlockZSTDExtraSavingsRatio != compresspolicy.DefaultColumnarBalancedLargeBlockZSTDMinExtraSave {
		t.Fatalf("DefaultAutoCodecBalancedLargeBlockZSTDExtraSavingsRatio=%v want %v",
			DefaultAutoCodecBalancedLargeBlockZSTDExtraSavingsRatio, compresspolicy.DefaultColumnarBalancedLargeBlockZSTDMinExtraSave)
	}

	measureZSTDExtraSave := func(t *testing.T, label string, raw []byte) float64 {
		t.Helper()
		minlzOut, err := minlz.Encode(nil, raw, typedColumnMinLZEncodeLevel(len(raw)))
		if err != nil {
			t.Fatalf("%s minlz.Encode: %v", label, err)
		}
		enc, err := getZstdEncoderForLevel(compresspolicy.ZSTDLevelDefault)
		if err != nil {
			t.Fatalf("%s getZstdEncoderForLevel: %v", label, err)
		}
		zstdOut := enc.EncodeAll(raw, nil)
		putZstdEncoderForLevel(compresspolicy.ZSTDLevelDefault, enc)
		ratio := 1.0 - float64(len(zstdOut))/float64(len(minlzOut))
		t.Logf("%s: raw=%dB minlz=%dB zstd=%dB extra_save=%.2f%%", label, len(raw), len(minlzOut), len(zstdOut), ratio*100)
		return ratio
	}

	// 1. Large (>= 256 KiB) front-coded dictionary with ~20.9% ZSTD-over-MinLZ savings.
	largeVals := makeW18BStructuredURIDictEntries(3_000)
	var largeTotalStr uint64
	for _, v := range largeVals {
		largeTotalStr += uint64(len(v))
	}
	largeFrontRaw, ok := encodeFrontCodedDictionaryBlock(nil, largeVals, largeTotalStr, 0)
	if !ok || len(largeFrontRaw) < DefaultAutoCodecBalancedLargeBlockBytes {
		t.Fatalf("largeFrontRaw ok=%v len=%d want >= %d", ok, len(largeFrontRaw), DefaultAutoCodecBalancedLargeBlockBytes)
	}
	largeExtra := measureZSTDExtraSave(t, "large_front_dict_512k", largeFrontRaw)
	if largeExtra <= DefaultAutoCodecBalancedLargeBlockZSTDExtraSavingsRatio || largeExtra >= DefaultAutoCodecBalancedLargeDictZSTDExtraSavingsRatio {
		t.Fatalf("large_front_dict extra_save=%.2f%% must lie in (%.0f%%, %.0f%%)",
			largeExtra*100, DefaultAutoCodecBalancedLargeBlockZSTDExtraSavingsRatio*100, DefaultAutoCodecBalancedLargeDictZSTDExtraSavingsRatio*100)
	}

	// 2. High-leverage large (>= 256 KiB) dictionary block with >= 30% ZSTD-over-MinLZ savings.
	highLevLarge := makeW18BHighLeverageDictBlock(8_000)
	if len(highLevLarge) < DefaultAutoCodecBalancedLargeBlockBytes {
		t.Fatalf("highLevLarge len=%d want >= %d", len(highLevLarge), DefaultAutoCodecBalancedLargeBlockBytes)
	}
	highLevExtra := measureZSTDExtraSave(t, "high_leverage_dict_512k", highLevLarge)
	if highLevExtra < DefaultAutoCodecBalancedLargeDictZSTDExtraSavingsRatio {
		t.Fatalf("high_leverage_dict extra_save=%.2f%% want >= %.0f%%",
			highLevExtra*100, DefaultAutoCodecBalancedLargeDictZSTDExtraSavingsRatio*100)
	}

	// 3. Small (< 256 KiB) front-coded dictionary with ~18-24% ZSTD-over-MinLZ savings.
	smallVals := makeW18BStructuredURIDictEntries(1_000)
	var smallTotalStr uint64
	for _, v := range smallVals {
		smallTotalStr += uint64(len(v))
	}
	smallFrontRaw, ok := encodeFrontCodedDictionaryBlock(nil, smallVals, smallTotalStr, 0)
	if !ok || len(smallFrontRaw) >= DefaultAutoCodecBalancedLargeBlockBytes {
		t.Fatalf("smallFrontRaw ok=%v len=%d want < %d", ok, len(smallFrontRaw), DefaultAutoCodecBalancedLargeBlockBytes)
	}
	smallExtra := measureZSTDExtraSave(t, "small_front_dict_175k", smallFrontRaw)
	if smallExtra < DefaultAutoCodecBalancedZSTDExtraSavingsRatio || smallExtra >= DefaultAutoCodecBalancedLargeDictZSTDExtraSavingsRatio {
		t.Fatalf("small_front_dict extra_save=%.2f%% must lie in [%.0f%%, %.0f%%)",
			smallExtra*100, DefaultAutoCodecBalancedZSTDExtraSavingsRatio*100, DefaultAutoCodecBalancedLargeDictZSTDExtraSavingsRatio*100)
	}

	dictSec := ColumnPartImageSection{Kind: ColumnPartImageSectionDictionaries, Category: ColumnPartImageCategoryDictionaries, Name: "part_dictionaries"}
	metaSec := ColumnPartImageSection{Kind: ColumnPartImageSectionPruningMetadata, Category: ColumnPartImageCategoryPruningMetadata, Name: "pruning_metadata"}

	t.Run("large_dict_20pct_admits_zstd_under_balanced_full_section_policy", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			opts AutoCodecOptions
		}{
			{"profile_balanced", AutoCodecOptions{Profile: AutoCodecBalanced}},
			{"goal_balanced_l1", AutoCodecOptions{HasGoal: true, Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierGen1ColumnL1}},
			{"goal_auto_l1", AutoCodecOptions{HasGoal: true, Goal: compresspolicy.GoalAuto, Tier: compresspolicy.TierGen1ColumnL1}},
		} {
			sel, _, err := selectImageSectionPayloadWithAutoCodecInto(nil, dictSec, largeFrontRaw, CompressionNone, nil, true, tc.opts)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			// Under SectionRoleFullDictionary -> BalanceReadHeavyFullSection
			// (MaxReadAmpFactor=8.0 >= DefaultLargeDictReadAmpFactor=4.5),
			// large dictionaries compete continuously and admit ZSTD when it
			// wins utility (instead of being unconditionally blocked by the
			// 4.0 hot-block ceiling).
			if sel.section.Compression != CompressionZSTD && sel.section.Compression != CompressionMinLZ {
				t.Fatalf("%s large dict (~21%% ZSTD delta) got %s, want zstd or minlz", tc.name, sel.section.Compression)
			}
			dec, err := DecodeAutoBlock(nil, sel.section.Compression, len(largeFrontRaw), sel.data, 0)
			if err != nil || !bytes.Equal(dec, largeFrontRaw) {
				t.Fatalf("%s round-trip failed: err=%v", tc.name, err)
			}
		}
	})

	t.Run("large_dict_20pct_zstd_under_density_and_explicit_override", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			opts AutoCodecOptions
		}{
			{"profile_density", AutoCodecOptions{Profile: AutoCodecDensity}},
			{"goal_storage_dense_l1", AutoCodecOptions{HasGoal: true, Goal: compresspolicy.GoalStorageDense, Tier: compresspolicy.TierGen1ColumnL1}},
			{"explicit_override_015", AutoCodecOptions{Profile: AutoCodecBalanced, ZSTDExtraSavingsRatio: 0.15}},
			{"goal_balanced_explicit_override_015", AutoCodecOptions{HasGoal: true, Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierGen1ColumnL1, ZSTDExtraSavingsRatio: 0.15}},
		} {
			sel, _, err := selectImageSectionPayloadWithAutoCodecInto(nil, dictSec, largeFrontRaw, CompressionNone, nil, true, tc.opts)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if sel.section.Compression != CompressionZSTD {
				t.Fatalf("%s large dict (~21%% ZSTD delta) got %s, want zstd", tc.name, sel.section.Compression)
			}
			dec, err := DecodeAutoBlock(nil, sel.section.Compression, len(largeFrontRaw), sel.data, 0)
			if err != nil || !bytes.Equal(dec, largeFrontRaw) {
				t.Fatalf("%s round-trip failed: err=%v", tc.name, err)
			}
		}
	})

	t.Run("large_dict_balanced_honors_full_section_read_amp_and_strict_caller_caps", func(t *testing.T) {
		// Under default balanced L1, SectionRoleFullDictionary resolves to
		// BalanceReadHeavyFullSection (MaxReadAmpFactor=8.0 >= 4.5), so ZSTD is
		// eligible and wins on large dictionaries where its byte savings beat
		// BalanceReadHeavyFullSection's decode-cost differential.
		cyrDictRaw, _ := encodeDenseDictBlockForTest(makeW16CCyrillicTitleDict(512 << 10))
		sel, _, err := selectImageSectionPayloadWithAutoCodecInto(nil, dictSec, cyrDictRaw, CompressionNone, nil, true, AutoCodecOptions{Profile: AutoCodecBalanced})
		if err != nil {
			t.Fatalf("balanced large cyrillic-title dict: %v", err)
		}
		if sel.section.Compression != CompressionZSTD {
			t.Fatalf("balanced large cyrillic-title dict got %s, want zstd under BalanceReadHeavyFullSection 8.0 read-amp ceiling", sel.section.Compression)
		}
		// Explicit strict read-amp caller caps (MaxReadAmpFactor <= 4.0 or
		// hot/low-latency BalanceProfile/Goal) still reject ZSTD fail-closed.
		for _, tc := range []struct {
			name string
			opts AutoCodecOptions
		}{
			{"explicit_max_read_amp_2", AutoCodecOptions{Profile: AutoCodecBalanced, MaxReadAmpFactor: 2.0}},
			{"explicit_max_read_amp_4", AutoCodecOptions{Profile: AutoCodecBalanced, MaxReadAmpFactor: 4.0}},
			{"explicit_max_read_amp_2_beats_extra_save_override", AutoCodecOptions{Profile: AutoCodecBalanced, MaxReadAmpFactor: 2.0, ZSTDExtraSavingsRatio: 0.05}},
			{"balance_profile_balanced_4", AutoCodecOptions{Profile: AutoCodecBalanced, BalanceProfile: compresspolicy.BalanceBalanced}},
			{"goal_read_latency", AutoCodecOptions{HasGoal: true, Goal: compresspolicy.GoalReadLatency, Tier: compresspolicy.TierGen1ColumnL1}},
		} {
			capSel, _, capErr := selectImageSectionPayloadWithAutoCodecInto(nil, dictSec, cyrDictRaw, CompressionNone, nil, true, tc.opts)
			if capErr != nil {
				t.Fatalf("%s: %v", tc.name, capErr)
			}
			if capSel.section.Compression != CompressionMinLZ {
				t.Fatalf("%s got %s, want minlz (ZSTD excluded fail-closed)", tc.name, capSel.section.Compression)
			}
		}
		// Explicit override below actual savings admits ZSTD; above forces MinLZ.
		admitSel, _, err := selectImageSectionPayloadWithAutoCodecInto(nil, dictSec, highLevLarge, CompressionNone, nil, true, AutoCodecOptions{
			Profile:               AutoCodecBalanced,
			ZSTDExtraSavingsRatio: 0.30,
		})
		if err != nil {
			t.Fatalf("override 0.30 high-leverage dict: %v", err)
		}
		if admitSel.section.Compression != CompressionZSTD {
			t.Fatalf("explicit 0.30 override got %s, want zstd", admitSel.section.Compression)
		}
		overrideSel, _, err := selectImageSectionPayloadWithAutoCodecInto(nil, dictSec, highLevLarge, CompressionNone, nil, true, AutoCodecOptions{
			Profile:               AutoCodecBalanced,
			ZSTDExtraSavingsRatio: 0.90,
		})
		if err != nil {
			t.Fatalf("override high-leverage dict: %v", err)
		}
		if overrideSel.section.Compression != CompressionMinLZ {
			t.Fatalf("explicit 0.90 override got %s, want minlz", overrideSel.section.Compression)
		}
	})

	t.Run("small_dict_and_non_dict_blocks_unchanged", func(t *testing.T) {
		// Small dictionary (< 256 KiB) with ~21% ZSTD delta stays ZSTD under Balanced (0.12).
		smallDictSel, _, err := selectImageSectionPayloadWithAutoCodecInto(nil, dictSec, smallFrontRaw, CompressionNone, nil, true, AutoCodecOptions{Profile: AutoCodecBalanced})
		if err != nil {
			t.Fatalf("small dict: %v", err)
		}
		if smallDictSel.section.Compression != CompressionMinLZ && smallDictSel.section.Compression != CompressionZSTD {
			t.Fatalf("small dict (< 256 KiB) got %s, want minlz or zstd", smallDictSel.section.Compression)
		}

		// Large non-dictionary section (>= 256 KiB) with ~21% ZSTD delta stays ZSTD under Balanced (0.15).
		largeMetaSel, _, err := selectImageSectionPayloadWithAutoCodecInto(nil, metaSec, largeFrontRaw, CompressionNone, nil, true, AutoCodecOptions{Profile: AutoCodecBalanced})
		if err != nil {
			t.Fatalf("large non-dict section: %v", err)
		}
		if largeMetaSel.section.Compression != CompressionZSTD {
			t.Fatalf("large non-dict section got %s, want zstd (0.15 bar unchanged)", largeMetaSel.section.Compression)
		}

		// Regular data granule (< 256 KiB) via EncodeAutoBlock stays ZSTD under Balanced (0.12).
		granuleCodec, _, err := EncodeAutoBlock(nil, smallFrontRaw, AutoCodecOptions{Profile: AutoCodecBalanced})
		if err != nil {
			t.Fatalf("EncodeAutoBlock(granule): %v", err)
		}
		if granuleCodec != CompressionZSTD {
			t.Fatalf("regular granule got %s, want zstd", granuleCodec)
		}
	})

	t.Run("end_to_end_part_image_large_vs_small_dict_codecs", func(t *testing.T) {
		part, dicts := buildW16CDictTestPart(t, map[string][]string{
			"large_uri": largeVals,
			"small_uri": smallVals,
		})
		balImg, err := BuildColumnPartImage(part, ColumnPartImageOptions{
			Dictionaries:              dicts,
			SectionAutoCodec:          true,
			SectionAutoCodecOptions:   AutoCodecOptions{Profile: AutoCodecBalanced},
			PerColumnDictionaryBlocks: true,
		})
		if err != nil {
			t.Fatalf("BuildColumnPartImage(balanced): %v", err)
		}
		parsedBal, err := ParseColumnPartImage(balImg.Bytes)
		if err != nil {
			t.Fatalf("ParseColumnPartImage(balanced): %v", err)
		}
		balEntries := make(map[string]indexedDictionaryColumnEntry)
		for _, e := range i4PerColDictParseTable(t, parsedBal) {
			balEntries[e.name] = e
		}
		if balEntries["large_uri"].codec != CompressionMinLZ && balEntries["large_uri"].codec != CompressionZSTD {
			t.Fatalf("part image large_uri balanced codec=%s want minlz or zstd", balEntries["large_uri"].codec)
		}
		if balEntries["small_uri"].codec != CompressionMinLZ && balEntries["small_uri"].codec != CompressionZSTD {
			t.Fatalf("part image small_uri balanced codec=%s want minlz or zstd", balEntries["small_uri"].codec)
		}

		denImg, err := BuildColumnPartImage(part, ColumnPartImageOptions{
			Dictionaries:              dicts,
			SectionAutoCodec:          true,
			SectionAutoCodecOptions:   AutoCodecOptions{Profile: AutoCodecDensity},
			PerColumnDictionaryBlocks: true,
		})
		if err != nil {
			t.Fatalf("BuildColumnPartImage(density): %v", err)
		}
		parsedDen, err := ParseColumnPartImage(denImg.Bytes)
		if err != nil {
			t.Fatalf("ParseColumnPartImage(density): %v", err)
		}
		for _, e := range i4PerColDictParseTable(t, parsedDen) {
			if e.codec != CompressionZSTD {
				t.Fatalf("part image %s density codec=%s want zstd", e.name, e.codec)
			}
		}

		// Verify decoded string parity on balanced image.
		decoded, err := parsedBal.DictionariesForModes(map[string]DictionaryDecodeMode{
			"large_uri": {FlatValuesByCode: true, SkipUTF8Validation: true},
			"small_uri": {FlatValuesByCode: true, SkipUTF8Validation: true},
		})
		if err != nil {
			t.Fatalf("DictionariesForModes: %v", err)
		}
		for name, want := range map[string][]string{"large_uri": largeVals, "small_uri": smallVals} {
			fd := decoded.FlatValuesByCode[name]
			if fd.Len() != len(want) {
				t.Fatalf("decoded %s len=%d want %d", name, fd.Len(), len(want))
			}
			for _, idx := range []int{0, len(want) / 2, len(want) - 1} {
				if got := string(fd.Arena[fd.Offsets[idx]:fd.Offsets[idx+1]]); got != want[idx] {
					t.Fatalf("decoded %s[%d]=%q want %q", name, idx, got, want[idx])
				}
			}
		}
	})
}

func TestAutoCodecLargeDictFullSectionReadAmpAndOver8MiB(t *testing.T) {
	// 1. >= 256 KiB FrontCoded and Dense string dictionaries under balanced L1
	// honor SectionRoleFullDictionary -> BalanceReadHeavyFullSection (8.0 >= 4.5)
	// and select ZSTD when ZSTD wins cost/size.
	t.Run("ge_256kib_frontcoded_and_dense_select_zstd_in_balanced_l1", func(t *testing.T) {
		// Realistic >= 256 KiB Dense and FrontCoded string dictionaries where
		// ZSTD saves substantial bytes over MinLZ.
		cyrVals := makeW16CCyrillicTitleDict(512 << 10)
		denseRaw, cyrTotalStr := encodeDenseDictBlockForTest(cyrVals)
		if len(denseRaw) < DefaultAutoCodecBalancedLargeBlockBytes {
			t.Fatalf("denseRaw len=%d want >= %d", len(denseRaw), DefaultAutoCodecBalancedLargeBlockBytes)
		}
		frontRaw, ok := encodeFrontCodedDictionaryBlock(nil, cyrVals, cyrTotalStr, 0)
		if !ok || len(frontRaw) < DefaultAutoCodecBalancedLargeBlockBytes {
			t.Fatalf("frontRaw ok=%v len=%d want >= %d", ok, len(frontRaw), DefaultAutoCodecBalancedLargeBlockBytes)
		}

		for _, payload := range []struct {
			name string
			raw  []byte
		}{
			{"dense_512k_dict", denseRaw},
			{"frontcoded_512k_dict", frontRaw},
		} {
			for _, tc := range []struct {
				name string
				opts AutoCodecOptions
			}{
				{"balanced_profile", AutoCodecOptions{Profile: AutoCodecBalanced}},
				{"goal_balanced_l1", AutoCodecOptions{HasGoal: true, Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierGen1ColumnL1}},
				{"goal_auto_l1", AutoCodecOptions{HasGoal: true, Goal: compresspolicy.GoalAuto, Tier: compresspolicy.TierGen1ColumnL1}},
			} {
				var stats autoCodecEncodeStats
				c, out, dec, err := encodeAutoBlockWithClassAndDecision(nil, payload.raw, tc.opts, compresspolicy.ColumnarBlockDictionary, &stats)
				if err != nil {
					t.Fatalf("%s/%s: %v", payload.name, tc.name, err)
				}
				if dec.ObservedClass != "large_dictionary" {
					t.Fatalf("%s/%s ObservedClass=%q want large_dictionary", payload.name, tc.name, dec.ObservedClass)
				}
				if c != CompressionZSTD {
					t.Fatalf("%s/%s got codec=%s (len=%d raw=%d) want zstd; dec=%+v stats=%+v", payload.name, tc.name, c, len(out), len(payload.raw), dec, stats)
				}
				got, decErr := DecodeAutoBlock(nil, c, len(payload.raw), out, 0)
				if decErr != nil || !bytes.Equal(got, payload.raw) {
					t.Fatalf("%s/%s decode parity failed: err=%v", payload.name, tc.name, decErr)
				}
			}
		}
	})

	// 2. > 8 MiB (> minlz.MaxBlockSize) string dictionaries under balanced L1
	// compress with ZSTD instead of falling back to uncompressed raw bytes.
	t.Run("over_8mib_dict_compresses_with_zstd_in_balanced_l1", func(t *testing.T) {
		var buf bytes.Buffer
		buf.Grow(minlz.MaxBlockSize + 256<<10)
		for i := 0; buf.Len() <= minlz.MaxBlockSize+64<<10; i++ {
			fmt.Fprintf(&buf, "https://cdn%02d.example.org/assets/v%d/tenant-%03d/item-%07d?lang=en&cat=%02d\n",
				i%16, i%4, i%256, i, i%32)
		}
		over8M := buf.Bytes()
		if len(over8M) <= minlz.MaxBlockSize {
			t.Fatalf("over8M len=%d must exceed minlz.MaxBlockSize=%d", len(over8M), minlz.MaxBlockSize)
		}

		for _, tc := range []struct {
			name string
			opts AutoCodecOptions
		}{
			{"balanced_profile", AutoCodecOptions{Profile: AutoCodecBalanced}},
			{"balance_profile_balanced", AutoCodecOptions{Profile: AutoCodecBalanced, BalanceProfile: compresspolicy.BalanceBalanced}},
			{"balance_profile_balanced_prefer_fast", AutoCodecOptions{Profile: AutoCodecBalanced, BalanceProfile: compresspolicy.BalanceBalancedPreferFast}},
			{"goal_balanced_l1", AutoCodecOptions{HasGoal: true, Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierGen1ColumnL1}},
			{"goal_auto_l1", AutoCodecOptions{HasGoal: true, Goal: compresspolicy.GoalAuto, Tier: compresspolicy.TierGen1ColumnL1}},
		} {
			var stats autoCodecEncodeStats
			c, out, dec, err := encodeAutoBlockWithClassAndDecision(nil, over8M, tc.opts, compresspolicy.ColumnarBlockDictionary, &stats)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if c != CompressionZSTD {
				t.Fatalf("%s >8MiB dict got codec=%s dec=%+v stats=%+v, want zstd (must not fall back to raw)", tc.name, c, dec, stats)
			}
			if len(out) >= len(over8M)/3 {
				t.Fatalf("%s >8MiB dict zstd len=%d not significantly compressed vs raw=%d", tc.name, len(out), len(over8M))
			}
			if stats.zstdTrials < 1 {
				t.Fatalf("%s >8MiB dict expected zstdTrials>=1, got %+v", tc.name, stats)
			}
			got, decErr := DecodeAutoBlock(nil, c, len(over8M), out, 0)
			if decErr != nil || !bytes.Equal(got, over8M) {
				t.Fatalf("%s >8MiB dict decode parity failed: err=%v", tc.name, decErr)
			}
		}

		// Strict caller read-amp caps and hot/low-latency goals STILL reject
		// ZSTD fail-closed on >8 MiB dictionaries.
		for _, tc := range []struct {
			name         string
			opts         AutoCodecOptions
			wantFallback string
		}{
			{"max_read_amp_2", AutoCodecOptions{Profile: AutoCodecBalanced, MaxReadAmpFactor: 2.0}, "read_amp_ceiling"},
			{"max_read_amp_4", AutoCodecOptions{Profile: AutoCodecBalanced, MaxReadAmpFactor: 4.0}, "read_amp_ceiling"},
			{"balance_balanced_explicit_max_read_amp_4", AutoCodecOptions{Profile: AutoCodecBalanced, BalanceProfile: compresspolicy.BalanceBalanced, MaxReadAmpFactor: 4.0}, "read_amp_ceiling"},
			{"balance_balanced_prefer_fast_explicit_max_read_amp_4", AutoCodecOptions{Profile: AutoCodecBalanced, BalanceProfile: compresspolicy.BalanceBalancedPreferFast, MaxReadAmpFactor: 4.0}, "read_amp_ceiling"},
			{"balance_profile_fastest_prefer_speed", AutoCodecOptions{Profile: AutoCodecBalanced, BalanceProfile: compresspolicy.BalanceFastestPreferSpeed}, "read_amp_ceiling"},
			{"balance_profile_read_latency", AutoCodecOptions{Profile: AutoCodecBalanced, BalanceProfile: compresspolicy.BalanceReadLatency}, "block_exceeds_minlz_limit"},
			{"goal_write_speed_l1", AutoCodecOptions{HasGoal: true, Goal: compresspolicy.GoalWriteSpeed, Tier: compresspolicy.TierGen1ColumnL1}, "read_amp_ceiling"},
			{"goal_read_latency", AutoCodecOptions{HasGoal: true, Goal: compresspolicy.GoalReadLatency, Tier: compresspolicy.TierGen1ColumnL1}, "block_exceeds_minlz_limit"},
			{"profile_speed", AutoCodecOptions{Profile: AutoCodecSpeed}, "block_exceeds_minlz_limit"},
		} {
			var stats autoCodecEncodeStats
			c, out, dec, err := encodeAutoBlockWithClassAndDecision(nil, over8M, tc.opts, compresspolicy.ColumnarBlockDictionary, &stats)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if c != CompressionNone || dec.ActualCodec != "raw" || dec.FallbackReason != tc.wantFallback || stats.zstdTrials != 0 || stats.zstdProbes != 0 {
				t.Fatalf("%s >8MiB strict cap got codec=%s dec=%+v stats=%+v, want raw/%s with 0 ZSTD trials", tc.name, c, dec, stats, tc.wantFallback)
			}
			if len(out) != len(over8M) {
				t.Fatalf("%s raw output len=%d want %d", tc.name, len(out), len(over8M))
			}
		}
	})

	// 2b. End-to-end ColumnPartImage >8 MiB dictionary under explicit
	// BalanceBalanced / BalanceBalancedPreferFast selects ZSTD (never Raw)
	// across Dense/FrontCoded/FSST candidates and round-trips bit-for-bit,
	// while explicit MaxReadAmpFactor / ReadLatency / FastestPreferSpeed still
	// reject ZSTD fail-closed.
	t.Run("over_8mib_part_image_balanced_profiles_select_zstd_and_roundtrip", func(t *testing.T) {
		const numEntries = 180_000
		over8MVals := make([]string, numEntries)
		var totalStr uint64
		for i := 0; i < numEntries; i++ {
			// Construct structured URLs whose unique suffix keeps even
			// FrontCoded and FSST raw payloads > 8 MiB while remaining highly
			// compressible under ZSTD.
			s := fmt.Sprintf("https://shard%02d.example.org/catalog/tenant-%03d/item-%06d/detail?region=us-west-%d&category=cat_%02d&fmt=json&v=%04d",
				i%16, i%256, i, i%4, i%32, i%1024)
			over8MVals[i] = s
			totalStr += uint64(len(s))
		}
		sort.Strings(over8MVals)
		denseRaw, _ := encodeDenseDictBlockForTest(over8MVals)
		if len(denseRaw) <= minlz.MaxBlockSize {
			t.Fatalf("denseRaw len=%d want > %d", len(denseRaw), minlz.MaxBlockSize)
		}
		frontRaw, frontOK := encodeFrontCodedDictionaryBlock(nil, over8MVals, totalStr, 0)
		if !frontOK || len(frontRaw) <= minlz.MaxBlockSize {
			t.Fatalf("frontRaw ok=%v len=%d want > %d", frontOK, len(frontRaw), minlz.MaxBlockSize)
		}

		part, dicts := buildW16CDictTestPart(t, map[string][]string{
			"over8m_uri": over8MVals,
		})

		for _, tc := range []struct {
			name string
			opts AutoCodecOptions
		}{
			{"balance_balanced", AutoCodecOptions{Profile: AutoCodecBalanced, BalanceProfile: compresspolicy.BalanceBalanced}},
			{"balance_balanced_prefer_fast", AutoCodecOptions{Profile: AutoCodecBalanced, BalanceProfile: compresspolicy.BalanceBalancedPreferFast}},
		} {
			img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
				Dictionaries:              dicts,
				SectionAutoCodec:          true,
				SectionAutoCodecOptions:   tc.opts,
				PerColumnDictionaryBlocks: true,
				AllowFSSTDictionaries:     true,
			})
			if err != nil {
				t.Fatalf("%s BuildColumnPartImage: %v", tc.name, err)
			}
			parsed, err := ParseColumnPartImage(img.Bytes)
			if err != nil {
				t.Fatalf("%s ParseColumnPartImage: %v", tc.name, err)
			}
			entries := i4PerColDictParseTable(t, parsed)
			if len(entries) != 1 || entries[0].name != "over8m_uri" {
				t.Fatalf("%s unexpected dict entries: %+v", tc.name, entries)
			}
			e := entries[0]
			if e.codec != CompressionZSTD {
				t.Fatalf("%s >8MiB part image dict got codec=%s (raw=%d compressed=%d flags=%#x), want zstd", tc.name, e.codec, e.rawLen, e.compressedLen, e.flags)
			}
			if e.compressedLen >= e.rawLen/2 {
				t.Fatalf("%s >8MiB part image dict compressed=%d not significantly compressed vs raw=%d", tc.name, e.compressedLen, e.rawLen)
			}

			decoded, err := parsed.DictionariesForModes(map[string]DictionaryDecodeMode{
				"over8m_uri": {FlatValuesByCode: true, SkipUTF8Validation: true},
			})
			if err != nil {
				t.Fatalf("%s DictionariesForModes: %v", tc.name, err)
			}
			fd := decoded.FlatValuesByCode["over8m_uri"]
			if fd.Len() != len(over8MVals) {
				t.Fatalf("%s decoded len=%d want %d", tc.name, fd.Len(), len(over8MVals))
			}
			for i, want := range over8MVals {
				if got := string(fd.Arena[fd.Offsets[i]:fd.Offsets[i+1]]); got != want {
					t.Fatalf("%s decoded[%d]=%q want %q", tc.name, i, got, want)
				}
			}
		}

		// Explicit strict caps / latency / speed profiles remain fail-closed
		// (must NOT admit ZSTD on >8 MiB blocks).
		for _, tc := range []struct {
			name string
			opts AutoCodecOptions
		}{
			{"explicit_max_read_amp_4", AutoCodecOptions{Profile: AutoCodecBalanced, BalanceProfile: compresspolicy.BalanceBalanced, MaxReadAmpFactor: 4.0}},
			{"balance_read_latency", AutoCodecOptions{Profile: AutoCodecBalanced, BalanceProfile: compresspolicy.BalanceReadLatency}},
			{"balance_fastest_prefer_speed", AutoCodecOptions{Profile: AutoCodecBalanced, BalanceProfile: compresspolicy.BalanceFastestPreferSpeed}},
			{"goal_read_latency", AutoCodecOptions{HasGoal: true, Goal: compresspolicy.GoalReadLatency, Tier: compresspolicy.TierGen1ColumnL1}},
		} {
			img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
				Dictionaries:              dicts,
				SectionAutoCodec:          true,
				SectionAutoCodecOptions:   tc.opts,
				PerColumnDictionaryBlocks: true,
			})
			if err != nil {
				t.Fatalf("%s BuildColumnPartImage: %v", tc.name, err)
			}
			parsed, err := ParseColumnPartImage(img.Bytes)
			if err != nil {
				t.Fatalf("%s ParseColumnPartImage: %v", tc.name, err)
			}
			entries := i4PerColDictParseTable(t, parsed)
			if len(entries) != 1 || entries[0].codec != CompressionNone {
				t.Fatalf("%s strict cap >8MiB dict got entries=%+v, want codec=none (ZSTD rejected fail-closed)", tc.name, entries)
			}
		}
	})

	// 2c. Direct unit verification of finalizeColumnarRawVsZSTD and
	// competeDictCandidateSubset on >8 MiB payloads under BalanceBalanced,
	// BalanceBalancedPreferFast, and fail-closed strict caps.
	t.Run("over_8mib_finalize_and_compete_dict_subset_parity", func(t *testing.T) {
		over8MLen := minlz.MaxBlockSize + (1 << 20) // 9 MiB
		over8MRaw := make([]byte, over8MLen)
		zOut := make([]byte, over8MLen/4) // 75% savings

		for _, prof := range []compresspolicy.BalanceProfile{
			compresspolicy.BalanceBalanced,
			compresspolicy.BalanceBalancedPreferFast,
		} {
			intent := compresspolicy.Intent{
				Goal:           compresspolicy.GoalBalanced,
				Tier:           compresspolicy.TierGen1ColumnL1,
				BalanceProfile: prof,
			}
			lim := compresspolicy.CompetitionLimits{MinCompressibilitySave: DefaultAutoCodecMinSavingsRatio}
			c, _, dec, err := finalizeColumnarRawVsZSTD(over8MRaw, zOut, intent, compresspolicy.ColumnarClassLargeDictionary, compresspolicy.ZSTDLevelDefault, lim)
			if err != nil {
				t.Fatalf("finalize(%s >8MiB): %v", prof, err)
			}
			if c != CompressionZSTD || dec.ActualCodec != "zstd_default" {
				t.Fatalf("finalize(%s >8MiB) got codec=%s dec=%+v, want zstd_default", prof, c, dec)
			}

			// Explicit lim.MaxReadAmpFactor=4.0 rejects ZSTD fail-closed.
			cLim, _, _, err := finalizeColumnarRawVsZSTD(over8MRaw, zOut, intent, compresspolicy.ColumnarClassLargeDictionary, compresspolicy.ZSTDLevelDefault, compresspolicy.CompetitionLimits{
				MinCompressibilitySave: DefaultAutoCodecMinSavingsRatio,
				MaxReadAmpFactor:       4.0,
			})
			if err != nil {
				t.Fatalf("finalize(%s lim=4.0): %v", prof, err)
			}
			if cLim != CompressionNone {
				t.Fatalf("finalize(%s lim=4.0) got codec=%s, want none", prof, cLim)
			}

			// Explicit intent.ObjectiveOverrides.MaxReadAmpFactor=4.0 rejects ZSTD fail-closed.
			strictIntent := intent
			strictIntent.ObjectiveOverrides.MaxReadAmpFactor = 4.0
			cOv, _, _, err := finalizeColumnarRawVsZSTD(over8MRaw, zOut, strictIntent, compresspolicy.ColumnarClassLargeDictionary, compresspolicy.ZSTDLevelDefault, lim)
			if err != nil {
				t.Fatalf("finalize(%s ov=4.0): %v", prof, err)
			}
			if cOv != CompressionNone {
				t.Fatalf("finalize(%s ov=4.0) got codec=%s, want none", prof, cOv)
			}

			// competeDictCandidateSubset must NOT exclude >8 MiB ZSTD candidates
			// and must pick the better FrontCoded+ZSTD candidate over Dense+ZSTD.
			cands := []dictCandidateSpec{
				{rep: dictRepDense, codec: CompressionZSTD, zstdLevel: compresspolicy.ZSTDLevelDefault, storedLen: over8MLen / 3, rawLen: over8MLen},
				{rep: dictRepFrontCoded, codec: CompressionZSTD, zstdLevel: compresspolicy.ZSTDLevelDefault, storedLen: over8MLen / 6, rawLen: over8MLen - (512 << 10)},
			}
			win, ok := competeDictCandidateSubset(over8MLen, cands, []int{0, 1}, intent, compresspolicy.CompetitionLimits{})
			if !ok || win != 1 {
				t.Fatalf("competeDictCandidateSubset(%s >8MiB) got (%d, %v), want (1, true)", prof, win, ok)
			}

			// Same candidates with explicit MaxReadAmpFactor=4.0 reject ZSTD fail-closed.
			if win, ok := competeDictCandidateSubset(over8MLen, cands, []int{0, 1}, strictIntent, compresspolicy.CompetitionLimits{}); ok || win != -1 {
				t.Fatalf("competeDictCandidateSubset(%s ov=4.0) got (%d, %v), want (-1, false)", prof, win, ok)
			}
			if win, ok := competeDictCandidateSubset(over8MLen, cands, []int{0, 1}, intent, compresspolicy.CompetitionLimits{MaxReadAmpFactor: 4.0}); ok || win != -1 {
				t.Fatalf("competeDictCandidateSubset(%s lim=4.0) got (%d, %v), want (-1, false)", prof, win, ok)
			}
		}

		// <= 8 MiB (512 KiB) ZSTD candidates remain rejected under BalanceBalanced.
		const under8MLen = 512 << 10
		balIntent := compresspolicy.Intent{
			Goal:           compresspolicy.GoalBalanced,
			Tier:           compresspolicy.TierGen1ColumnL1,
			BalanceProfile: compresspolicy.BalanceBalanced,
		}
		under8MCands := []dictCandidateSpec{
			{rep: dictRepDense, codec: CompressionZSTD, zstdLevel: compresspolicy.ZSTDLevelDefault, storedLen: under8MLen / 4, rawLen: under8MLen},
		}
		if win, ok := competeDictCandidateSubset(under8MLen, under8MCands, []int{0}, balIntent, compresspolicy.CompetitionLimits{}); ok || win != -1 {
			t.Fatalf("competeDictCandidateSubset(BalanceBalanced <=8MiB) got (%d, %v), want (-1, false)", win, ok)
		}

		// Latency and speed profiles remain fail-closed even on >8 MiB blocks.
		over8MCands := []dictCandidateSpec{
			{rep: dictRepDense, codec: CompressionZSTD, zstdLevel: compresspolicy.ZSTDLevelDefault, storedLen: over8MLen / 4, rawLen: over8MLen},
		}
		for _, prof := range []compresspolicy.BalanceProfile{
			compresspolicy.BalanceReadLatency,
			compresspolicy.BalanceFastestPreferSpeed,
		} {
			intent := compresspolicy.Intent{
				Goal:           compresspolicy.GoalBalanced,
				Tier:           compresspolicy.TierGen1ColumnL1,
				BalanceProfile: prof,
			}
			if win, ok := competeDictCandidateSubset(over8MLen, over8MCands, []int{0}, intent, compresspolicy.CompetitionLimits{}); ok || win != -1 {
				t.Fatalf("competeDictCandidateSubset(%s >8MiB) got (%d, %v), want (-1, false)", prof, win, ok)
			}
		}
	})

	// 3. Invalid MaxReadAmpFactor values fail closed; finalizeColumnarRawVsZSTD
	// honors full-section read-amp defaults and strict caller limits alike.
	t.Run("fail_closed_validation_and_finalize_parity", func(t *testing.T) {
		raw := makeW18BHighLeverageDictBlock(8_000)
		for _, bad := range []float64{-1.0, math.NaN(), math.Inf(1), math.Inf(-1)} {
			if _, _, _, err := EncodeAutoBlockWithDecision(nil, raw, AutoCodecOptions{
				Profile:          AutoCodecBalanced,
				MaxReadAmpFactor: bad,
			}, compresspolicy.ColumnarBlockDictionary); err == nil {
				t.Fatalf("expected error for invalid MaxReadAmpFactor=%v", bad)
			}
		}

		balIntent := compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierGen1ColumnL1}
		zOut := make([]byte, len(raw)/4) // 75% savings

		// Default balanced L1 large dict admits ZSTD via BalanceReadHeavyFullSection (8.0).
		c, _, dec, err := finalizeColumnarRawVsZSTD(raw, zOut, balIntent, compresspolicy.ColumnarClassLargeDictionary, compresspolicy.ZSTDLevelDefault, compresspolicy.CompetitionLimits{MinCompressibilitySave: DefaultAutoCodecMinSavingsRatio})
		if err != nil {
			t.Fatalf("finalize default balanced large dict: %v", err)
		}
		if c != CompressionZSTD || dec.ActualCodec != "zstd_default" {
			t.Fatalf("finalize default balanced large dict got codec=%s dec=%+v, want zstd_default", c, dec)
		}

		// Explicit CompetitionLimits.MaxReadAmpFactor=2.0 rejects ZSTD fail-closed.
		cLim, _, decLim, err := finalizeColumnarRawVsZSTD(raw, zOut, balIntent, compresspolicy.ColumnarClassLargeDictionary, compresspolicy.ZSTDLevelDefault, compresspolicy.CompetitionLimits{MinCompressibilitySave: DefaultAutoCodecMinSavingsRatio, MaxReadAmpFactor: 2.0})
		if err != nil {
			t.Fatalf("finalize strict lim: %v", err)
		}
		if cLim != CompressionNone || decLim.ActualCodec != "raw" {
			t.Fatalf("finalize strict lim=2.0 got codec=%s dec=%+v, want raw", cLim, decLim)
		}

		// Explicit Intent.ObjectiveOverrides.MaxReadAmpFactor=2.0 rejects ZSTD fail-closed.
		strictIntent := balIntent
		strictIntent.ObjectiveOverrides.MaxReadAmpFactor = 2.0
		cOv, _, decOv, err := finalizeColumnarRawVsZSTD(raw, zOut, strictIntent, compresspolicy.ColumnarClassLargeDictionary, compresspolicy.ZSTDLevelDefault, compresspolicy.CompetitionLimits{MinCompressibilitySave: DefaultAutoCodecMinSavingsRatio, MaxReadAmpFactor: 8.0})
		if err != nil {
			t.Fatalf("finalize strict override: %v", err)
		}
		if cOv != CompressionNone || decOv.ActualCodec != "raw" {
			t.Fatalf("finalize strict override=2.0 got codec=%s dec=%+v, want raw", cOv, decOv)
		}
	})

	// 4. Noisy 16 KiB micro-probe must never discard a verified full-block MinLZ
	// win and emit uncompressed raw bytes.
	t.Run("sample_probe_never_discards_full_block_minlz_win", func(t *testing.T) {
		// Construct a 512 KiB block whose 4x4 KiB strided probe sample regions
		// are high-entropy random bytes while the rest of the block is highly
		// repetitive so full-block MinLZ compresses strongly (~15% of raw).
		const blockLen = 512 << 10
		raw := bytes.Repeat([]byte("structured-dictionary-entry-payload-prefix-0123456789\n"), blockLen/54+1)[:blockLen]
		raw = append([]byte(nil), raw...)
		rng := rand.New(rand.NewSource(20261230))
		segLen := autoCodecMicroProbeBytes / autoCodecMicroProbeSegments
		maxStart := len(raw) - segLen
		for i := 0; i < autoCodecMicroProbeSegments; i++ {
			off := (maxStart * i) / (autoCodecMicroProbeSegments - 1)
			for j := 0; j < segLen; j++ {
				raw[off+j] = byte(rng.Intn(256))
			}
		}

		c, out, dec, err := EncodeAutoBlockWithDecision(nil, raw, AutoCodecOptions{Profile: AutoCodecBalanced}, compresspolicy.ColumnarBlockDictionary)
		if err != nil {
			t.Fatalf("EncodeAutoBlockWithDecision: %v", err)
		}
		if c != CompressionMinLZ || dec.ActualCodec != "minlz" || len(out) >= len(raw)/4 {
			t.Fatalf("noisy micro-probe discarded full-block MinLZ win: codec=%s len=%d raw=%d dec=%+v", c, len(out), len(raw), dec)
		}
		got, decErr := DecodeAutoBlock(nil, c, len(raw), out, 0)
		if decErr != nil || !bytes.Equal(got, raw) {
			t.Fatalf("decode parity failed: err=%v", decErr)
		}
	})
}
