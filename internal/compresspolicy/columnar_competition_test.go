package compresspolicy

import (
	"testing"

	"treedb.dev/internal/valuelog"
)

func TestAutoColumnClassCompetition(t *testing.T) {
	t.Run("cold_net_cost_beats_fixed_balanced_threshold", func(t *testing.T) {
		intent := Intent{Goal: GoalBalanced, Tier: TierColdCompact}
		fixed := ResolveColumnarSpecForClass(Intent{Goal: GoalBalanced, Tier: TierGen1ColumnL1}, 64<<10, ColumnarBlockRegular)
		minlzRatio := 0.50
		zstdRatio := 0.45 // 10% relative saving over MinLZ; fixed 12% bar rejects it
		if !ShouldPreferMinLZOverZSTD(fixed.ZSTDMinExtraSave, minlzRatio, zstdRatio) {
			t.Fatalf("sanity: expected fixed 12%% bar to reject 10%% extra save")
		}

		cands := []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 64 << 10, StoredPayloadBytes: 64 << 10, EncodeNs: 50, SampleCount: 1},
			{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 64 << 10, StoredPayloadBytes: 32 << 10, EncodeNs: 400, DecodeNs: 200, SampleCount: 1},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: 64 << 10, StoredPayloadBytes: 29491, EncodeNs: 1800, DecodeNs: 700, SampleCount: 1},
		}
		res, summary, err := CompeteColumnarCandidates(intent, 64<<10, ColumnarClassString, 64, CompetitionLimits{}, cands)
		if err != nil {
			t.Fatalf("CompeteColumnarCandidates: %v", err)
		}
		if res.Winner.Codec != valuelog.BlockCodecZSTD {
			t.Fatalf("winner=%s want zstd (net_bytes_cold must select lower net cost)", res.Winner.Name())
		}
		if summary.ObservedClass != "string" || summary.EligibleChoices != 3 || summary.ActualCodec != "zstd_default" {
			t.Fatalf("unexpected summary: %+v", summary)
		}
		if summary.Counters.RequestedIntent != "balanced" || summary.Counters.EffectiveIntent != "column:net_bytes_cold" {
			t.Fatalf("unexpected counters: %+v", summary.Counters)
		}
	})

	t.Run("large_logical_string_dict_decode_amp_and_no_compression_dicts", func(t *testing.T) {
		intent := Intent{Goal: GoalBalanced, Tier: TierGen1ColumnL1}
		const blockBytes = DefaultColumnarBalancedLargeBlockBytes
		cands := []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: blockBytes, StoredPayloadBytes: blockBytes, EncodeNs: blockBytes, SampleCount: 1},
			{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: blockBytes, StoredPayloadBytes: 130 << 10, EncodeNs: 130 << 10, DecodeNs: 500, SampleCount: 1},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: blockBytes, StoredPayloadBytes: 108 << 10, EncodeNs: 220 << 10, DecodeNs: 2200, SampleCount: 1},
			// Illegal on StreamColumn: compression dictionary, Snappy, LZ4
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, IsDict: true}, RawBytes: blockBytes, StoredPayloadBytes: 80 << 10, DictAvailable: true, EncodeNs: 1000, SampleCount: 1},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: blockBytes, StoredPayloadBytes: 90 << 10, EncodeNs: 1000, SampleCount: 1},
			{ID: CandidateID{Codec: valuelog.BlockCodecSnappy}, RawBytes: blockBytes, StoredPayloadBytes: 95 << 10, EncodeNs: 1000, SampleCount: 1},
		}
		res, summary, err := CompeteColumnarCandidates(intent, blockBytes, ColumnarClassLargeDictionary, 128, CompetitionLimits{}, cands)
		if err != nil {
			t.Fatalf("CompeteColumnarCandidates: %v", err)
		}
		// Large logical dictionary applies DefaultLargeDictReadAmpFactor (4.5 > hot ceiling 4.0)
		// and StreamColumn rejects dict_zstd, lz4, snappy -> MinLZ wins with only 2 eligible (raw, minlz).
		if res.Winner.Codec != valuelog.BlockCodecMinLZ {
			t.Fatalf("large logical dict winner=%s want minlz", res.Winner.Name())
		}
		if summary.ObservedClass != "large_dictionary" || summary.EligibleChoices != 2 || res.ExcludedCount != 4 {
			t.Fatalf("unexpected large dict filtering: eligible=%d excluded=%d summary=%+v", summary.EligibleChoices, res.ExcludedCount, summary)
		}
		if ColumnarDataClassForBlock(ColumnarBlockDictionary, blockBytes) != ColumnarClassLargeDictionary {
			t.Fatal("expected ColumnarBlockDictionary >= 256KiB to map to ColumnarClassLargeDictionary")
		}
		if ColumnarDataClassForBlock(ColumnarBlockDictionary, blockBytes-1) != ColumnarClassString {
			t.Fatal("expected small ColumnarBlockDictionary to map to ColumnarClassString")
		}
	})

	t.Run("transform_metadata_and_all_five_classes", func(t *testing.T) {
		intent := Intent{Goal: GoalBalanced, Tier: TierGen1ColumnL1}
		// Marginal 4% savings flips to Raw once transform metadata (500B) is charged.
		rawObs := []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 10000, StoredPayloadBytes: 10000, EncodeNs: 10, SampleCount: 1},
			{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 10000, StoredPayloadBytes: 9400, EncodeNs: 50, SampleCount: 1},
		}
		res, summary, err := CompeteColumnarCandidates(intent, 10000, ColumnarClassInteger, 500, CompetitionLimits{}, rawObs)
		if err != nil {
			t.Fatal(err)
		}
		if !res.Winner.IsRaw() || summary.ObservedClass != "integer" {
			t.Fatalf("expected metadata-charged marginal block to stay raw, got winner=%s summary=%+v", res.Winner.Name(), summary)
		}

		// Vector class selects plain ZSTD over MinLZ; ByteSplit4 wire tag is
		// illegal on StreamColumn (applied as a pre-transform above plain ZSTD).
		vecObs := []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 16384, StoredPayloadBytes: 16384, EncodeNs: 20, SampleCount: 1},
			{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 16384, StoredPayloadBytes: 12000, EncodeNs: 300, SampleCount: 1},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: 16384, StoredPayloadBytes: 6000, EncodeNs: 1200, SampleCount: 1},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTDByteSplit4}, RawBytes: 16384, StoredPayloadBytes: 4000, EncodeNs: 1200, SampleCount: 1},
		}
		vecRes, vecSummary, err := CompeteColumnarCandidates(Intent{Goal: GoalStorageDense, Tier: TierColdCompact}, 16384, ColumnarClassVector, 16, CompetitionLimits{}, vecObs)
		if err != nil {
			t.Fatal(err)
		}
		if vecRes.Winner.Codec != valuelog.BlockCodecZSTD || vecRes.ExcludedCount != 1 || vecSummary.ObservedClass != "vector" {
			t.Fatalf("expected vector plain ZSTD winner with ByteSplit4 excluded, got %s (%+v, excluded=%d)", vecRes.Winner.Name(), vecSummary, vecRes.ExcludedCount)
		}

		// Noisy incompressible class stays raw.
		noisyObs := []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 16384, StoredPayloadBytes: 16384, EncodeNs: 10, SampleCount: 1},
			{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 16384, StoredPayloadBytes: 16420, EncodeNs: 200, SampleCount: 1},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: 16384, StoredPayloadBytes: 16400, EncodeNs: 900, SampleCount: 1},
		}
		noisyRes, noisySummary, err := CompeteColumnarCandidates(intent, 16384, ColumnarClassNoisy, 0, CompetitionLimits{}, noisyObs)
		if err != nil {
			t.Fatal(err)
		}
		if !noisyRes.Winner.IsRaw() || noisySummary.ObservedClass != "noisy" {
			t.Fatalf("expected noisy raw winner, got %s (%+v)", noisyRes.Winner.Name(), noisySummary)
		}

		// Negative HeaderBytes must remain invalid and excluded even when
		// transformMetaBytes > 0.
		negHeaderObs := []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 16384, StoredPayloadBytes: 16384, EncodeNs: 10, SampleCount: 1},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: 16384, HeaderBytes: -1, StoredPayloadBytes: 2000, EncodeNs: 900, SampleCount: 1},
		}
		negRes, _, err := CompeteColumnarCandidates(Intent{Goal: GoalStorageDense, Tier: TierColdCompact}, 16384, ColumnarClassRegular, 16, CompetitionLimits{}, negHeaderObs)
		if err != nil {
			t.Fatal(err)
		}
		if !negRes.Winner.IsRaw() || negRes.ExcludedCount != 1 {
			t.Fatalf("expected negative HeaderBytes excluded despite transformMetaBytes=16, got winner=%s excluded=%d", negRes.Winner.Name(), negRes.ExcludedCount)
		}
	})

	t.Run("goal_off_read_latency_and_zero_alloc", func(t *testing.T) {
		cands := []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 16384, StoredPayloadBytes: 16384, EncodeNs: 16384, SampleCount: 1},
			{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 16384, StoredPayloadBytes: 8000, EncodeNs: 8000, SampleCount: 1},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: 16384, StoredPayloadBytes: 4000, EncodeNs: 12000, SampleCount: 1},
		}
		offRes, offSum, err := CompeteColumnarCandidates(Intent{Goal: GoalOff, Tier: TierGen1ColumnL1}, 16384, ColumnarClassRegular, 0, CompetitionLimits{}, cands)
		if err != nil {
			t.Fatal(err)
		}
		if !offRes.Winner.IsRaw() || offSum.FallbackReason != "policy_disabled" {
			t.Fatalf("GoalOff unexpected: %+v %+v", offRes, offSum)
		}
		rlRes, rlSum, err := CompeteColumnarCandidates(Intent{Goal: GoalReadLatency, Tier: TierGen1ColumnL1}, 16384, ColumnarClassRegular, 0, CompetitionLimits{}, cands)
		if err != nil {
			t.Fatal(err)
		}
		if rlRes.Winner.Codec != valuelog.BlockCodecMinLZ || rlSum.EligibleChoices != 2 {
			t.Fatalf("GoalReadLatency unexpected: %+v %+v", rlRes, rlSum)
		}

		intent := Intent{Goal: GoalBalanced, Tier: TierGen1ColumnL1}
		allocs := testing.AllocsPerRun(100, func() {
			if _, _, err := CompeteColumnarCandidates(intent, 16384, ColumnarClassString, 32, CompetitionLimits{}, cands); err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 {
			t.Fatalf("CompeteColumnarCandidates allocated %.1f allocs/op, want 0", allocs)
		}
	})
}

func BenchmarkAutoColumnClassCompetition(b *testing.B) {
	cands := []CandidateObservation{
		{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 64 << 10, StoredPayloadBytes: 64 << 10, EncodeNs: 50, SampleCount: 1},
		{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 64 << 10, StoredPayloadBytes: 30 << 10, EncodeNs: 400, DecodeNs: 200, SampleCount: 1},
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: 64 << 10, StoredPayloadBytes: 24 << 10, EncodeNs: 1800, DecodeNs: 700, SampleCount: 1},
	}
	classes := []struct {
		name  string
		class ColumnarDataClass
		size  int
	}{
		{"regular", ColumnarClassRegular, 64 << 10},
		{"integer", ColumnarClassInteger, 64 << 10},
		{"string", ColumnarClassString, 64 << 10},
		{"large_dictionary", ColumnarClassLargeDictionary, DefaultColumnarBalancedLargeBlockBytes},
		{"vector", ColumnarClassVector, 64 << 10},
		{"noisy", ColumnarClassNoisy, 64 << 10},
	}
	intent := Intent{Goal: GoalBalanced, Tier: TierGen1ColumnL1}
	for _, tc := range classes {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, _, err := CompeteColumnarCandidates(intent, tc.size, tc.class, 32, CompetitionLimits{}, cands); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
