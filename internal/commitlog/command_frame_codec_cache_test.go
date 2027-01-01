package commitlog

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sync"
	"testing"

	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func makeIncompressibleCollectionBatchForCacheTest(seed uint64, targetBytes int) []CollectionDocument {
	const docSize = 4096
	n := (targetBytes + docSize - 1) / docSize
	if n < 2 {
		n = 2
	}
	noise := splitMix64Bytes(seed, n*docSize)
	docs := make([]CollectionDocument, n)
	for i := 0; i < n; i++ {
		docs[i] = CollectionDocument{
			ID:       []byte(fmt.Sprintf("rng-%06d", i)),
			Document: noise[i*docSize : (i+1)*docSize],
		}
	}
	return docs
}

func assertDecodedDocsEqual(t *testing.T, payload []byte, collection string, want []CollectionDocument) {
	t.Helper()
	decoded, err := DecodeCollectionInsertBatchByIDPayload(payload)
	if err != nil {
		t.Fatalf("DecodeCollectionInsertBatchByIDPayload: %v", err)
	}
	if decoded.Collection != collection || len(decoded.Documents) != len(want) {
		t.Fatalf("decoded mismatch: col=%q n=%d want col=%q n=%d", decoded.Collection, len(decoded.Documents), collection, len(want))
	}
	for i := range want {
		if !bytes.Equal(decoded.Documents[i].ID, want[i].ID) || !bytes.Equal(decoded.Documents[i].Document, want[i].Document) {
			t.Fatalf("decoded doc %d mismatch", i)
		}
	}
}

func defaultStrictAutoIntent() compresspolicy.Intent {
	return compresspolicy.Intent{
		Goal:       compresspolicy.GoalBalanced,
		Tier:       compresspolicy.TierGen0CommandWAL,
		Durability: compresspolicy.DurabilityStrictFsync,
	}
}

func TestCommandWALCodecCache_SteadyStateAndReprobe(t *testing.T) {
	resetCommandWALCodecCacheForTest()
	t.Cleanup(resetCommandWALCodecCacheForTest)

	// Verify size-bucket boundaries and collision-safe fallback.
	if _, tagA := commandWALCodecCacheSlot("bucket_check", 4095); tagA == 0 {
		t.Fatalf("expected non-zero tag")
	}
	for _, tc := range []struct {
		a, b int
		same bool
	}{
		{0, 4095, true},
		{4095, 4096, false},
		{4096, 16383, true},
		{16383, 16384, false},
		{16384, 65535, true},
		{65535, 65536, false},
		{65536, 1 << 20, true},
	} {
		_, tagA := commandWALCodecCacheSlot("bucket_check", tc.a)
		_, tagB := commandWALCodecCacheSlot("bucket_check", tc.b)
		if (tagA == tagB) != tc.same {
			t.Fatalf("bucket tags for (%d, %d): tagA=%d tagB=%d wantSame=%v", tc.a, tc.b, tagA, tagB, tc.same)
		}
	}

	var testSlot commandWALCodecSlot
	testSlot.store(111, commandWALCachedMinLZ)
	if codec, shouldProbe := testSlot.lookup(222); !shouldProbe || codec != commandWALCachedNone {
		t.Fatalf("tag collision lookup: codec=%d shouldProbe=%v, want (0, true)", codec, shouldProbe)
	}
	// Collision must not disturb the occupant.
	if got := testSlot.state.Load(); got != (111<<commandWALTagShift)|commandWALCachedMinLZ {
		t.Fatalf("tag collision modified occupant: got=%#x", got)
	}
	// Tag-mismatched clear must not disturb the occupant.
	testSlot.store(222, commandWALCachedNone)
	if got := testSlot.state.Load(); got != (111<<commandWALTagShift)|commandWALCachedMinLZ {
		t.Fatalf("tag-mismatched clear modified occupant: got=%#x", got)
	}

	// Steady-state 150 batches with re-probe at stride 128.
	const collection = "items_cache_steady"
	docs := makeJSONCollectionBatchForWALTest(64 << 10)
	ordered, err := canonicalCollectionDocuments(docs)
	if err != nil {
		t.Fatal(err)
	}
	total, err := collectionInsertBatchRawLen(collection, ordered)
	if err != nil {
		t.Fatal(err)
	}
	slot, tag := commandWALCodecCacheSlot(collection, total)
	intent := defaultStrictAutoIntent()

	var (
		wantCounters compresspolicy.BoundedDecisionCounters
		dst          []byte
	)
	for i := 0; i < 150; i++ {
		var counters compresspolicy.BoundedDecisionCounters
		dst, counters, err = EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(dst[:0], collection, docs, intent)
		if err != nil {
			t.Fatalf("batch %d: %v", i, err)
		}
		assertDecodedDocsEqual(t, dst, collection, ordered)
		state := slot.state.Load()
		gotTag := (state >> commandWALTagShift) & commandWALTagMask
		gotCount := (state >> commandWALCountShift) & commandWALCountMask
		gotCodec := state & commandWALCodecMask
		if gotTag != tag {
			t.Fatalf("batch %d: slot tag=%d want %d", i, gotTag, tag)
		}
		if i == 0 {
			wantCounters = counters
			if counters.RequestedIntent != "balanced" || counters.EffectiveIntent != "wal:balanced" || counters.SkipReason != "none" || counters.HoldoffActive {
				t.Fatalf("batch 0 unexpected counters: %+v", counters)
			}
			var wantCodec uint64
			switch counters.WinnerCodec {
			case "minlz":
				wantCodec = commandWALCachedMinLZ
			case "zstd":
				wantCodec = commandWALCachedZSTD
			default:
				t.Fatalf("batch 0 expected compressed winner, got %+v", counters)
			}
			if gotCodec != wantCodec || gotCount != 0 {
				t.Fatalf("batch 0 slot state mismatch: codec=%d count=%d want codec=%d count=0", gotCodec, gotCount, wantCodec)
			}
			continue
		}

		if counters != wantCounters {
			t.Fatalf("batch %d counters=%+v want %+v", i, counters, wantCounters)
		}
		// Batches 1..127 increment count 1..127; batch 128 hits stride 128 and
		// re-probes (resetting count to 0); batches 129..149 increment 1..21.
		wantCount := uint64(i % commandWALCodecReprobeStride)
		if gotCount != wantCount {
			t.Fatalf("batch %d: slot count=%d want %d (stride=%d)", i, gotCount, wantCount, commandWALCodecReprobeStride)
		}
	}

	// Verify explicit cached ZSTD hit path matches version v4 and counters.
	slot.store(tag, commandWALCachedZSTD)
	zOut, zCounters, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, collection, docs, intent)
	if err != nil {
		t.Fatalf("cached ZSTD encode: %v", err)
	}
	if ver := binary.LittleEndian.Uint16(zOut[0:2]); ver != collectionBatchPayloadVersionZstd {
		t.Fatalf("cached ZSTD version=%d want %d", ver, collectionBatchPayloadVersionZstd)
	}
	if zCounters.RequestedIntent != "balanced" || zCounters.EffectiveIntent != "wal:balanced" || zCounters.WinnerCodec != "zstd" || zCounters.SkipReason != "none" || zCounters.HoldoffActive {
		t.Fatalf("cached ZSTD unexpected counters: %+v", zCounters)
	}
	assertDecodedDocsEqual(t, zOut, collection, ordered)
}

func TestCommandWALCodecCache_IncompressibleInvalidation(t *testing.T) {
	resetCommandWALCodecCacheForTest()
	t.Cleanup(resetCommandWALCodecCacheForTest)

	intent := defaultStrictAutoIntent()

	// Part 1: >= 256 KiB (exercises early CommandWALModeRaw incompressible exit).
	const colLarge = "items_incomp_large"
	compLarge := makeJSONCollectionBatchForWALTest(300 << 10)
	orderedComp, err := canonicalCollectionDocuments(compLarge)
	if err != nil {
		t.Fatal(err)
	}
	totalLarge, err := collectionInsertBatchRawLen(colLarge, orderedComp)
	if err != nil {
		t.Fatal(err)
	}
	incompLarge := makeIncompressibleCollectionBatchForCacheTest(42, totalLarge)
	orderedIncomp, err := canonicalCollectionDocuments(incompLarge)
	if err != nil {
		t.Fatal(err)
	}
	totalIncomp, err := collectionInsertBatchRawLen(colLarge, orderedIncomp)
	if err != nil {
		t.Fatal(err)
	}
	slot, tag := commandWALCodecCacheSlot(colLarge, totalLarge)
	slotIncomp, tagIncomp := commandWALCodecCacheSlot(colLarge, totalIncomp)
	if slot != slotIncomp || tag != tagIncomp {
		t.Fatalf("expected same slot/tag for size bucket >= 64KiB")
	}

	// Warm cache with compressible batch.
	out, c, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, colLarge, compLarge, intent)
	if err != nil {
		t.Fatalf("warm compressible: %v", err)
	}
	if c.WinnerCodec != "minlz" && c.WinnerCodec != "zstd" {
		t.Fatalf("expected compressed winner during warm, got %+v", c)
	}
	assertDecodedDocsEqual(t, out, colLarge, orderedComp)
	if got := slot.state.Load() & commandWALCodecMask; got == commandWALCachedNone || got == commandWALCachedRaw {
		t.Fatalf("expected cached compressed codec after warm, got %d", got)
	}

	// Switch to incompressible: cache hit fails maxSavedLen, returns raw, and clears slot immediately.
	rawOut1, c1, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, colLarge, incompLarge, intent)
	if err != nil {
		t.Fatalf("incomp 1: %v", err)
	}
	if ver := binary.LittleEndian.Uint16(rawOut1[0:2]); ver != collectionBatchPayloadVersionRaw {
		t.Fatalf("incomp 1 version=%d want raw (%d)", ver, collectionBatchPayloadVersionRaw)
	}
	if c1.RequestedIntent != "balanced" || c1.EffectiveIntent != "wal:balanced" || c1.WinnerCodec != "raw" || c1.SkipReason != "no_beneficial_candidate" || c1.HoldoffActive {
		t.Fatalf("incomp 1 unexpected counters: %+v", c1)
	}
	if got := slot.state.Load(); got != 0 {
		t.Fatalf("expected slot invalidated to 0 on maxSavedLen miss, got %#x", got)
	}
	assertDecodedDocsEqual(t, rawOut1, colLarge, orderedIncomp)

	// Next incompressible batch hits probe -> early CommandWALModeRaw exit and caches commandWALCachedRaw.
	rawOut2, c2, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, colLarge, incompLarge, intent)
	if err != nil {
		t.Fatalf("incomp 2: %v", err)
	}
	if ver := binary.LittleEndian.Uint16(rawOut2[0:2]); ver != collectionBatchPayloadVersionRaw {
		t.Fatalf("incomp 2 version=%d want raw (%d)", ver, collectionBatchPayloadVersionRaw)
	}
	if c2.WinnerCodec != "raw" || c2.SkipReason != "incompressible" {
		t.Fatalf("incomp 2 unexpected counters: %+v", c2)
	}
	if state := slot.state.Load(); (state&commandWALCodecMask) != commandWALCachedRaw || ((state>>commandWALTagShift)&commandWALTagMask) != tag {
		t.Fatalf("expected commandWALCachedRaw stored on early incompressible exit, got state=%#x", state)
	}
	assertDecodedDocsEqual(t, rawOut2, colLarge, orderedIncomp)

	// Third incompressible batch hits cached raw steady state.
	rawOut3, c3, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, colLarge, incompLarge, intent)
	if err != nil {
		t.Fatalf("incomp 3: %v", err)
	}
	if ver := binary.LittleEndian.Uint16(rawOut3[0:2]); ver != collectionBatchPayloadVersionRaw {
		t.Fatalf("incomp 3 version=%d want raw (%d)", ver, collectionBatchPayloadVersionRaw)
	}
	if c3.RequestedIntent != "balanced" || c3.EffectiveIntent != "wal:balanced" || c3.WinnerCodec != "raw" || c3.SkipReason != "no_beneficial_candidate" || c3.HoldoffActive {
		t.Fatalf("incomp 3 unexpected counters: %+v", c3)
	}
	if count := (slot.state.Load() >> commandWALCountShift) & commandWALCountMask; count != 1 {
		t.Fatalf("incomp 3 expected cache hit count=1, got %d", count)
	}
	assertDecodedDocsEqual(t, rawOut3, colLarge, orderedIncomp)

	// Also verify cached ZSTD invalidation on incompressible batch.
	slot.store(tag, commandWALCachedZSTD)
	rawZ, cz, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, colLarge, incompLarge, intent)
	if err != nil {
		t.Fatalf("incomp after cached ZSTD: %v", err)
	}
	if ver := binary.LittleEndian.Uint16(rawZ[0:2]); ver != collectionBatchPayloadVersionRaw || cz.WinnerCodec != "raw" {
		t.Fatalf("expected raw fallback after cached ZSTD miss, got ver=%d counters=%+v", binary.LittleEndian.Uint16(rawZ[0:2]), cz)
	}
	if got := slot.state.Load(); got != 0 {
		t.Fatalf("expected slot cleared after cached ZSTD miss, got %#x", got)
	}
	assertDecodedDocsEqual(t, rawZ, colLarge, orderedIncomp)

	// Part 2: < 256 KiB (skips probe, hits fastIdx < 0 && zstdIdx < 0 raw caching).
	const colSmall = "items_incomp_small"
	incompSmall := makeIncompressibleCollectionBatchForCacheTest(999, 64<<10)
	orderedSmall, err := canonicalCollectionDocuments(incompSmall)
	if err != nil {
		t.Fatal(err)
	}
	totalSmall, err := collectionInsertBatchRawLen(colSmall, orderedSmall)
	if err != nil {
		t.Fatal(err)
	}
	if totalSmall >= rawKVBatchCompressProbeMinBytes {
		t.Fatalf("expected small batch < probe min bytes, got %d", totalSmall)
	}
	slotSmall, _ := commandWALCodecCacheSlot(colSmall, totalSmall)
	smallOut, smallC, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, colSmall, incompSmall, intent)
	if err != nil {
		t.Fatalf("small incomp: %v", err)
	}
	if ver := binary.LittleEndian.Uint16(smallOut[0:2]); ver != collectionBatchPayloadVersionRaw || smallC.WinnerCodec != "raw" {
		t.Fatalf("small incomp expected raw, got ver=%d counters=%+v", binary.LittleEndian.Uint16(smallOut[0:2]), smallC)
	}
	if got := slotSmall.state.Load() & commandWALCodecMask; got != commandWALCachedRaw {
		t.Fatalf("expected commandWALCachedRaw for small incompressible batch, got %d", got)
	}
	assertDecodedDocsEqual(t, smallOut, colSmall, orderedSmall)
}

func TestCommandWALCodecCache_NonDefaultIntentBypassesCache(t *testing.T) {
	resetCommandWALCodecCacheForTest()
	t.Cleanup(resetCommandWALCodecCacheForTest)

	const collection = "items_bypass"
	docs := makeJSONCollectionBatchForWALTest(64 << 10)
	ordered, err := canonicalCollectionDocuments(docs)
	if err != nil {
		t.Fatal(err)
	}
	total, err := collectionInsertBatchRawLen(collection, ordered)
	if err != nil {
		t.Fatal(err)
	}
	slot, tag := commandWALCodecCacheSlot(collection, total)
	base := defaultStrictAutoIntent()

	with := func(fn func(*compresspolicy.Intent)) compresspolicy.Intent {
		in := base
		fn(&in)
		return in
	}

	cases := []struct {
		name           string
		intent         compresspolicy.Intent
		setHook        bool
		expectCompress bool
	}{
		{name: "GoalStorageDense", intent: with(func(in *compresspolicy.Intent) { in.Goal = compresspolicy.GoalStorageDense }), expectCompress: true},
		{name: "GoalWriteSpeed", intent: with(func(in *compresspolicy.Intent) { in.Goal = compresspolicy.GoalWriteSpeed }), expectCompress: true},
		{name: "GoalReadLatency", intent: with(func(in *compresspolicy.Intent) { in.Goal = compresspolicy.GoalReadLatency }), expectCompress: true},
		{name: "GoalOff", intent: with(func(in *compresspolicy.Intent) { in.Goal = compresspolicy.GoalOff }), expectCompress: false},
		{name: "BalanceFastestPreferSpeed", intent: with(func(in *compresspolicy.Intent) { in.BalanceProfile = compresspolicy.BalanceFastestPreferSpeed }), expectCompress: true},
		{name: "BalanceBestCompressionBoundedSlow", intent: with(func(in *compresspolicy.Intent) { in.BalanceProfile = compresspolicy.BalanceBestCompressionBoundedSlow }), expectCompress: true},
		{name: "OverrideHasMode", intent: with(func(in *compresspolicy.Intent) {
			in.Override = compresspolicy.ExplicitOverride{HasMode: true, Mode: compresspolicy.ModeAuto}
		}), expectCompress: true},
		{name: "OverrideModeOff", intent: with(func(in *compresspolicy.Intent) {
			in.Override = compresspolicy.ExplicitOverride{HasMode: true, Mode: compresspolicy.ModeOff}
		}), expectCompress: false},
		{name: "CustomCalibrator", intent: with(func(in *compresspolicy.Intent) {
			in.Calibrator = compresspolicy.NewCalibrator(compresspolicy.CalibrationDeterministicPriors)
		}), expectCompress: true},
		{name: "CustomRegistry", intent: with(func(in *compresspolicy.Intent) { in.Registry = compresspolicy.DefaultCodecRegistry() }), expectCompress: true},
		{name: "CalibrationModeNonZero", intent: with(func(in *compresspolicy.Intent) { in.CalibrationMode = compresspolicy.CalibrationDeterministicPriors }), expectCompress: true},
		{name: "ObjectiveOverridesNonZero", intent: with(func(in *compresspolicy.Intent) {
			in.ObjectiveOverrides = compresspolicy.BalanceObjectiveOverrides{SavedBytesWeight: 2.0, MinEncodeMBps: 1.0}
		}), expectCompress: true},
		{name: "DurabilityRelaxed", intent: with(func(in *compresspolicy.Intent) { in.Durability = compresspolicy.DurabilityRelaxed }), expectCompress: true},
		{name: "DurabilityNoFsync", intent: with(func(in *compresspolicy.Intent) { in.Durability = compresspolicy.DurabilityNoFsync }), expectCompress: true},
		{name: "TestHookNonNil", intent: base, setHook: true, expectCompress: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resetCommandWALCodecCacheForTest()
			prevHook := testCommandWALEncodeElapsed
			if tc.setHook {
				testCommandWALEncodeElapsed = func(codec valuelog.BlockCodec, measured int64) int64 {
					return 100
				}
			} else {
				testCommandWALEncodeElapsed = nil
			}
			t.Cleanup(func() { testCommandWALEncodeElapsed = prevHook })

			if canUseCommandWALCodecCache(tc.intent) {
				t.Fatalf("canUseCommandWALCodecCache unexpectedly returned true")
			}

			// 1) Must not populate an empty cache slot.
			if _, _, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, collection, docs, tc.intent); err != nil {
				t.Fatalf("encode (empty cache): %v", err)
			}
			if got := slot.state.Load(); got != 0 {
				t.Fatalf("non-default intent polluted cache slot: got=%#x", got)
			}

			// 2) Must ignore a pre-seeded cached raw slot (neither use nor mutate count).
			slot.store(tag, commandWALCachedRaw)
			seeded := slot.state.Load()
			out, c, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, collection, docs, tc.intent)
			if err != nil {
				t.Fatalf("encode (seeded raw): %v", err)
			}
			if got := slot.state.Load(); got != seeded {
				t.Fatalf("non-default intent mutated cache slot: got=%#x want=%#x", got, seeded)
			}
			if tc.expectCompress {
				if ver := binary.LittleEndian.Uint16(out[0:2]); ver == collectionBatchPayloadVersionRaw {
					t.Fatalf("expected compressed output bypassing cached raw slot, got raw (counters=%+v)", c)
				}
			}
		})
	}
	// GoalAuto caches MinLZ/Raw and ignores a stale commandWALCachedZSTD slot
	// (never emitting ZSTD).
	t.Run("GoalAuto_MinLZAndRawCacheIgnoresStaleZSTD", func(t *testing.T) {
		resetCommandWALCodecCacheForTest()
		t.Cleanup(resetCommandWALCodecCacheForTest)

		const col = "items_auto_minlz_cache"
		docs := makeJSONCollectionBatchForWALTest(64 << 10)
		ordered, err := canonicalCollectionDocuments(docs)
		if err != nil {
			t.Fatal(err)
		}
		total, err := collectionInsertBatchRawLen(col, ordered)
		if err != nil {
			t.Fatal(err)
		}
		autoIntent := compresspolicy.Intent{
			Goal:       compresspolicy.GoalAuto,
			Tier:       compresspolicy.TierGen0CommandWAL,
			Durability: compresspolicy.DurabilityStrictFsync,
		}
		slot, tag := commandWALCodecCacheSlotForMode(col, total, false)

		// Pre-seed ZSTD on the GoalAuto slot to verify !allowZSTD never emits ZSTD.
		slot.store(tag, commandWALCachedZSTD)
		out, c, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, col, docs, autoIntent)
		if err != nil {
			t.Fatalf("GoalAuto with stale ZSTD slot: %v", err)
		}
		if ver := binary.LittleEndian.Uint16(out[0:2]); ver != collectionBatchPayloadVersionMinLZ {
			t.Fatalf("GoalAuto must not emit ZSTD from stale cache slot: ver=%d counters=%+v", ver, c)
		}
		if c.RequestedIntent != "auto" || c.EffectiveIntent != "auto" || c.WinnerCodec != "minlz" || c.SkipReason != "none" {
			t.Fatalf("GoalAuto unexpected counters: %+v", c)
		}
		if gotCodec := slot.state.Load() & commandWALCodecMask; gotCodec != commandWALCachedMinLZ {
			t.Fatalf("expected GoalAuto to cache MinLZ after replacing stale ZSTD, got codec=%d", gotCodec)
		}
		assertDecodedDocsEqual(t, out, col, ordered)

		// Next GoalAuto call hits the cached MinLZ slot cleanly.
		hitOut, hitC, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, col, docs, autoIntent)
		if err != nil {
			t.Fatalf("GoalAuto cache hit: %v", err)
		}
		if ver := binary.LittleEndian.Uint16(hitOut[0:2]); ver != collectionBatchPayloadVersionMinLZ || hitC != c {
			t.Fatalf("GoalAuto hit mismatch: ver=%d counters=%+v want=%+v", binary.LittleEndian.Uint16(hitOut[0:2]), hitC, c)
		}
		if gotCount := (slot.state.Load() >> commandWALCountShift) & commandWALCountMask; gotCount != 1 {
			t.Fatalf("GoalAuto expected hit count=1, got %d", gotCount)
		}

		// Incompressible batch under GoalAuto caches Raw.
		const colIncomp = "items_auto_incomp_cache"
		incompDocs := makeIncompressibleCollectionBatchForCacheTest(1234, 64<<10)
		incompOrdered, err := canonicalCollectionDocuments(incompDocs)
		if err != nil {
			t.Fatal(err)
		}
		incompTotal, err := collectionInsertBatchRawLen(colIncomp, incompOrdered)
		if err != nil {
			t.Fatal(err)
		}
		incompSlot, incompTag := commandWALCodecCacheSlotForMode(colIncomp, incompTotal, false)
		rawOut, rawC, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, colIncomp, incompDocs, autoIntent)
		if err != nil {
			t.Fatalf("GoalAuto incompressible: %v", err)
		}
		if ver := binary.LittleEndian.Uint16(rawOut[0:2]); ver != collectionBatchPayloadVersionRaw || rawC.WinnerCodec != "raw" {
			t.Fatalf("GoalAuto incompressible expected raw, got ver=%d counters=%+v", binary.LittleEndian.Uint16(rawOut[0:2]), rawC)
		}
		if state := incompSlot.state.Load(); (state&commandWALCodecMask) != commandWALCachedRaw || ((state>>commandWALTagShift)&commandWALTagMask) != incompTag {
			t.Fatalf("GoalAuto incompressible expected cached raw, got state=%#x", state)
		}
		assertDecodedDocsEqual(t, rawOut, colIncomp, incompOrdered)
	})
}

func TestCommandWALCodecCache_ConcurrentRace(t *testing.T) {
	resetCommandWALCodecCacheForTest()
	t.Cleanup(resetCommandWALCodecCacheForTest)

	intent := defaultStrictAutoIntent()
	comp32 := makeJSONCollectionBatchForWALTest(32 << 10)
	comp80 := makeJSONCollectionBatchForWALTest(80 << 10)
	incomp80 := makeIncompressibleCollectionBatchForCacheTest(777, 80<<10)
	incomp280 := makeIncompressibleCollectionBatchForCacheTest(888, 280<<10)
	batches := [][]CollectionDocument{comp32, comp80, incomp80, incomp280}
	collections := []string{"c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7"}

	const workers = 8
	const iters = 64
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			var dst []byte
			for i := 0; i < iters; i++ {
				col := collections[(workerID+i)%len(collections)]
				docs := batches[(workerID*3+i)%len(batches)]
				var err error
				dst, _, err = EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(dst[:0], col, docs, intent)
				if err != nil {
					errCh <- fmt.Errorf("worker %d iter %d: %w", workerID, i, err)
					return
				}
				if _, err := DecodeCollectionInsertBatchByIDPayload(dst); err != nil {
					errCh <- fmt.Errorf("worker %d iter %d decode: %w", workerID, i, err)
					return
				}
				if i%17 == 0 {
					slot, tag := commandWALCodecCacheSlot(col, 80<<10)
					slot.store(tag, commandWALCachedNone)
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func BenchmarkEncodeCollectionInsertBatch_DefaultGoalAutoSteadyState(b *testing.B) {
	intent := compresspolicy.Intent{
		Goal:       compresspolicy.GoalAuto,
		Tier:       compresspolicy.TierGen0CommandWAL,
		Durability: compresspolicy.DurabilityStrictFsync,
	}
	makeMixedMinLZ := func(targetBytes int) []CollectionDocument {
		shared := bytes.Repeat([]byte("shared-wal-record-field-0123456789abcdef"), 6)
		const randTail = 240
		const perDoc = 240 + randTail + 16
		n := targetBytes / perDoc
		if n < 2 {
			n = 2
		}
		noise := splitMix64Bytes(12345, n*randTail)
		docs := make([]CollectionDocument, n)
		for i := 0; i < n; i++ {
			doc := make([]byte, 0, len(shared)+randTail)
			doc = append(doc, shared...)
			doc = append(doc, noise[i*randTail:(i+1)*randTail]...)
			docs[i] = CollectionDocument{
				ID:       []byte(fmt.Sprintf("doc-%06d", i)),
				Document: doc,
			}
		}
		return docs
	}
	for _, tc := range []struct {
		name string
		docs []CollectionDocument
	}{
		{name: "64KiB_Mixed_MinLZ", docs: makeMixedMinLZ(64 << 10)},
		{name: "64KiB_JSON_ZSTD", docs: makeJSONCollectionBatchForWALTest(64 << 10)},
		{name: "300KiB_JSON_ZSTD", docs: makeJSONCollectionBatchForWALTest(300 << 10)},
		{name: "300KiB_Incompressible_Raw", docs: makeIncompressibleCollectionBatchForCacheTest(42, 300<<10)},
	} {
		col := "bench_" + tc.name
		docs := tc.docs
		ordered, err := canonicalCollectionDocuments(docs)
		if err != nil {
			b.Fatal(err)
		}
		total, err := collectionInsertBatchRawLen(col, ordered)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name, func(b *testing.B) {
			dst := make([]byte, 0, total*2)
			// Warm cache/pools before timing (two calls populate early-raw cache too).
			dst, _, err = EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(dst[:0], col, docs, intent)
			if err != nil {
				b.Fatal(err)
			}
			dst, _, err = EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(dst[:0], col, docs, intent)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dst, _, err = EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(dst[:0], col, docs, intent)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
