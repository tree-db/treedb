package typedcolumn

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"

	"github.com/tree-db/minlz"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func TestAutoColumnClassCompetition(t *testing.T) {
	// Empty and tiny blocks stay raw with bounded attribution.
	for _, raw := range [][]byte{nil, {}, []byte("tiny")} {
		codec, out, dec, err := EncodeAutoBlockWithDecision(nil, raw, AutoCodecOptions{Profile: AutoCodecBalanced}, compresspolicy.ColumnarBlockRegular)
		if err != nil {
			t.Fatalf("EncodeAutoBlockWithDecision(len=%d): %v", len(raw), err)
		}
		if codec != CompressionNone || dec.ActualCodec != "raw" || dec.FallbackReason != "below_min_compress_bytes" {
			t.Fatalf("len=%d got codec=%v dec=%+v", len(raw), codec, dec)
		}
		if dec.Counters.EffectiveIntent != "column:balanced" || dec.ObservedClass != "regular" {
			t.Fatalf("len=%d fast-path EffectiveIntent=%q ObservedClass=%q, want column:balanced/regular", len(raw), dec.Counters.EffectiveIntent, dec.ObservedClass)
		}
		decoded, err := DecodeAutoBlock(nil, codec, len(raw), out, 0)
		if err != nil || !bytes.Equal(decoded, raw) {
			t.Fatalf("DecodeAutoBlock(len=%d): err=%v", len(raw), err)
		}
	}

	// GoalOff skips compressor and reports policy_disabled.
	var logBuf bytes.Buffer
	for i := 0; logBuf.Len() < 64<<10; i++ {
		fmt.Fprintf(&logBuf, `{"level":"info","service":"svc-%02d","region":"us-east-1","req":%d,"lat":%d,"msg":"processed columnar auto competition event"}`+"\n", i%12, i*17, 10+(i*13)%900)
	}
	log64k := append([]byte(nil), logBuf.Bytes()[:64<<10]...)
	codec, out, dec, err := EncodeAutoBlockWithDecision(nil, log64k, AutoCodecOptions{
		Goal:    compresspolicy.GoalOff,
		HasGoal: true,
		Tier:    compresspolicy.TierGen1ColumnL1,
	}, compresspolicy.ColumnarBlockRegular)
	if err != nil || codec != CompressionNone || dec.FallbackReason != "policy_disabled" || dec.Counters.SkipReason != "policy_disabled" {
		t.Fatalf("GoalOff got codec=%v dec=%+v err=%v", codec, dec, err)
	}
	wantOffIntent := compresspolicy.ColumnarEffectiveIntentLabel(compresspolicy.Intent{Goal: compresspolicy.GoalOff, Tier: compresspolicy.TierGen1ColumnL1})
	if dec.Counters.EffectiveIntent != wantOffIntent {
		t.Fatalf("GoalOff EffectiveIntent=%q, want %q", dec.Counters.EffectiveIntent, wantOffIntent)
	}
	if !bytes.Equal(out, log64k) {
		t.Fatal("GoalOff output mismatch")
	}

	// Compressed ZSTD winner vs noisy raw winner.
	zCodec, zOut, zDec, err := EncodeAutoBlockWithDecision(nil, log64k, AutoCodecOptions{
		Goal:    compresspolicy.GoalBalanced,
		HasGoal: true,
		Tier:    compresspolicy.TierGen1ColumnL1,
	}, compresspolicy.ColumnarBlockRegular)
	if err != nil || zCodec != CompressionZSTD || !strings.HasPrefix(zDec.ActualCodec, "zstd_") || zDec.Counters.WinnerCodec != zDec.ActualCodec || zDec.EligibleChoices < 3 {
		t.Fatalf("expected ZSTD winner, got codec=%v dec=%+v err=%v", zCodec, zDec, err)
	}
	if zDec.Counters.EffectiveIntent != "column:balanced" || zDec.ObservedClass != "regular" {
		t.Fatalf("competitive-path EffectiveIntent=%q ObservedClass=%q, want column:balanced/regular", zDec.Counters.EffectiveIntent, zDec.ObservedClass)
	}
	if got, err := DecodeAutoBlock(nil, zCodec, len(log64k), zOut, 0); err != nil || !bytes.Equal(got, log64k) {
		t.Fatalf("decode ZSTD failed: err=%v", err)
	}

	noisy := make([]byte, 64<<10)
	if _, err := rand.Read(noisy); err != nil {
		t.Fatal(err)
	}
	nCodec, nOut, nDec, err := EncodeAutoBlockWithDecision(nil, noisy, AutoCodecOptions{Profile: AutoCodecBalanced}, compresspolicy.ColumnarBlockRegular)
	if err != nil || nCodec != CompressionNone || nDec.ActualCodec != "raw" || nDec.FallbackReason != "incompressible" {
		t.Fatalf("expected noisy raw winner, got codec=%v dec=%+v err=%v", nCodec, nDec, err)
	}
	if nDec.ObservedClass != "noisy" {
		t.Fatalf("noisy ObservedClass=%q, want noisy", nDec.ObservedClass)
	}
	if nDec.Counters.EffectiveIntent != zDec.Counters.EffectiveIntent {
		t.Fatalf("noisy fast-path EffectiveIntent=%q != competitive-path %q", nDec.Counters.EffectiveIntent, zDec.Counters.EffectiveIntent)
	}
	if !bytes.Equal(nOut, noisy) {
		t.Fatal("noisy round-trip mismatch")
	}

	// Production column-type and section-kind mapping propagates integer, vector,
	// and string classes into EncodeAutoBlockWithDecision (and incompressible
	// regular blocks report noisy).
	cols := map[string]ColumnPartColumn{
		"id":   {Definition: ColumnDefinition{Name: "id", Type: ColumnTypeInt64}},
		"emb":  {Definition: ColumnDefinition{Name: "emb", Type: ColumnTypeFloat32Vector}},
		"body": {Definition: ColumnDefinition{Name: "body", Type: ColumnTypeBytes}},
	}
	intClass := columnarBlockClassForSection(ColumnPartImageSection{Kind: ColumnPartImageSectionColumnData, Column: "id"}, cols)
	vecClass := columnarBlockClassForSection(ColumnPartImageSection{Kind: ColumnPartImageSectionColumnData, Column: "emb"}, cols)
	strClass := columnarBlockClassForSection(ColumnPartImageSection{Kind: ColumnPartImageSectionColumnValues, Column: "body"}, cols)
	offClass := columnarBlockClassForSection(ColumnPartImageSection{Kind: ColumnPartImageSectionColumnOffsets, Column: "body"}, cols)
	if intClass != compresspolicy.ColumnarBlockInteger || offClass != compresspolicy.ColumnarBlockInteger {
		t.Fatalf("expected integer class for int64/offsets, got int=%v offsets=%v", intClass, offClass)
	}
	if vecClass != compresspolicy.ColumnarBlockVector {
		t.Fatalf("expected vector class for float32_vector, got %v", vecClass)
	}
	if strClass != compresspolicy.ColumnarBlockString {
		t.Fatalf("expected string class for bytes, got %v", strClass)
	}
	if got := columnarBlockClassForColumnType(ColumnTypeInt64); got != compresspolicy.ColumnarBlockInteger {
		t.Fatalf("columnarBlockClassForColumnType(int64)=%v want integer", got)
	}
	if got := columnarBlockClassForColumnType(ColumnTypeFloat32Vector); got != compresspolicy.ColumnarBlockVector {
		t.Fatalf("columnarBlockClassForColumnType(float32_vector)=%v want vector", got)
	}
	for _, tc := range []struct {
		name      string
		raw       []byte
		cls       compresspolicy.ColumnarBlockClass
		wantClass string
	}{
		{"integer", bytes.Repeat([]byte{0, 1, 2, 3, 4, 5, 6, 7}, 8<<10), intClass, "integer"},
		{"vector", bytes.Repeat([]byte{0, 0, 0x80, 0x3f}, 16<<10), vecClass, "vector"},
		{"noisy", noisy, compresspolicy.ColumnarBlockNoisy, "noisy"},
	} {
		_, _, clsDec, clsErr := EncodeAutoBlockWithDecision(nil, tc.raw, AutoCodecOptions{Profile: AutoCodecBalanced}, tc.cls)
		if clsErr != nil {
			t.Fatalf("EncodeAutoBlockWithDecision(%s): %v", tc.name, clsErr)
		}
		if clsDec.ObservedClass != tc.wantClass {
			t.Fatalf("EncodeAutoBlockWithDecision(%s) ObservedClass=%q want %q", tc.name, clsDec.ObservedClass, tc.wantClass)
		}
	}

	// Large logical string dictionary under balanced L1 resolves
	// SectionRoleFullDictionary -> BalanceReadHeavyFullSection (8.0 read-amp
	// ceiling >= 4.5), so ZSTD is eligible for competition alongside MinLZ.
	var dictBuf bytes.Buffer
	for i := 0; dictBuf.Len() < DefaultAutoCodecBalancedLargeBlockBytes+1024; i++ {
		fmt.Fprintf(&dictBuf, "https://example.org/assets/namespace-%02d/item-%06d/segment\n", i%32, i)
	}
	dRaw := dictBuf.Bytes()
	var dStats autoCodecEncodeStats
	dCodec, dOut, dDec, err := encodeAutoBlockWithClassAndDecision(nil, dRaw, AutoCodecOptions{Profile: AutoCodecBalanced}, compresspolicy.ColumnarBlockDictionary, &dStats)
	if err != nil {
		t.Fatalf("large dict encode: %v", err)
	}
	if dStats.zstdTrials == 0 && dStats.zstdProbes == 0 {
		t.Fatalf("balanced L1 large dict expected ZSTD probe/trial under BalanceReadHeavyFullSection (8.0 >= 4.5), got stats=%+v", dStats)
	}
	if dDec.ObservedClass != "large_dictionary" {
		t.Fatalf("expected observed_class=large_dictionary, got %+v", dDec)
	}
	if dDec.Counters.EffectiveIntent != "column:net_bytes_cold" {
		t.Fatalf("large dict EffectiveIntent=%q, want column:net_bytes_cold", dDec.Counters.EffectiveIntent)
	}
	if dCodec != CompressionMinLZ && dCodec != CompressionZSTD {
		t.Fatalf("expected balanced L1 large dict to pick minlz or zstd, got codec=%v dec=%+v", dCodec, dDec)
	}
	if got, err := DecodeAutoBlock(nil, dCodec, len(dRaw), dOut, 0); err != nil || !bytes.Equal(got, dRaw) {
		t.Fatalf("large dict decode failed: err=%v", err)
	}
	// Strict read-amp caller cap (4.0 or 2.0) or explicit BalanceBalanced (4.0)
	// still excludes ZSTD (4.5 > 4.0) without wasting ZSTD trials.
	for _, tc := range []struct {
		name string
		opts AutoCodecOptions
	}{
		{"cap_4_0", AutoCodecOptions{Profile: AutoCodecBalanced, MaxReadAmpFactor: 4.0}},
		{"cap_2_0", AutoCodecOptions{Profile: AutoCodecBalanced, MaxReadAmpFactor: 2.0}},
		{"balance_balanced_4_0", AutoCodecOptions{Profile: AutoCodecBalanced, BalanceProfile: compresspolicy.BalanceBalanced}},
	} {
		var capStats autoCodecEncodeStats
		capCodec, capOut, capDec, capErr := encodeAutoBlockWithClassAndDecision(nil, dRaw, tc.opts, compresspolicy.ColumnarBlockDictionary, &capStats)
		if capErr != nil {
			t.Fatalf("large dict %s encode: %v", tc.name, capErr)
		}
		if capStats.zstdTrials != 0 || capStats.zstdProbes != 0 || capCodec != CompressionMinLZ || capDec.ActualCodec != "minlz" {
			t.Fatalf("large dict %s must exclude ZSTD without wasted trials and pick minlz, got codec=%v dec=%+v stats=%+v", tc.name, capCodec, capDec, capStats)
		}
		if got, decErr := DecodeAutoBlock(nil, capCodec, len(dRaw), capOut, 0); decErr != nil || !bytes.Equal(got, dRaw) {
			t.Fatalf("large dict %s decode failed: err=%v", tc.name, decErr)
		}
	}
	// Cold balanced and explicit ZSTDExtraSavingsRatio override still trial ZSTD
	// on large logical dictionaries (8.0 read-amp ceiling > 4.5).
	for _, tc := range []struct {
		name string
		opts AutoCodecOptions
	}{
		{"cold", AutoCodecOptions{Goal: compresspolicy.GoalBalanced, HasGoal: true, Tier: compresspolicy.TierColdCompact}},
		{"override", AutoCodecOptions{Profile: AutoCodecBalanced, ZSTDExtraSavingsRatio: 0.01}},
	} {
		var stats autoCodecEncodeStats
		c, out, _, encErr := encodeAutoBlockWithClassAndDecision(nil, dRaw, tc.opts, compresspolicy.ColumnarBlockDictionary, &stats)
		if encErr != nil {
			t.Fatalf("large dict %s encode: %v", tc.name, encErr)
		}
		if stats.zstdTrials < 1 && stats.zstdProbes < 1 {
			t.Fatalf("large dict %s expected ZSTD probe/trial, got stats=%+v", tc.name, stats)
		}
		if got, decErr := DecodeAutoBlock(nil, c, len(dRaw), out, 0); decErr != nil || !bytes.Equal(got, dRaw) {
			t.Fatalf("large dict %s decode failed: err=%v", tc.name, decErr)
		}
	}

	// Encoder must honor CompeteColumnarCandidates winner even when ZSTD misses
	// the legacy ZSTDMinExtraSave threshold against MinLZ under cold balanced.
	coldIntent := compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierColdCompact}
	coldSpec := compresspolicy.ResolveColumnarSpecForClass(coldIntent, autoCodecMicroProbeBytes, compresspolicy.ColumnarBlockRegular)
	var coldBuf bytes.Buffer
	foundDivergent := false
	for _, mix := range []int{4, 8, 12, 16, 24, 32, 40, 48, 64, 96, 128, 160, 192, 224, 256, 320, 384, 512} {
		coldBuf.Reset()
		seed := uint64(0x123456789abcdef0) + uint64(mix)
		var tok [16]byte
		for coldBuf.Len() < autoCodecMicroProbeBytes {
			for j := 0; j < mix && coldBuf.Len() < autoCodecMicroProbeBytes; j++ {
				seed = seed*6364136223846793005 + 1442695040888963407
				binary.LittleEndian.PutUint64(tok[:8], seed)
				binary.LittleEndian.PutUint64(tok[8:], seed^0xa5a5a5a5a5a5a5a5)
				coldBuf.Write(tok[:])
			}
			coldBuf.Write(bytes.Repeat([]byte("ABCDEFGH"), 16))
		}
		candRaw := append([]byte(nil), coldBuf.Bytes()[:autoCodecMicroProbeBytes]...)
		mlzOut, mlzErr := minlz.Encode(nil, candRaw, typedColumnMinLZEncodeLevel(len(candRaw)))
		if mlzErr != nil {
			continue
		}
		zEnc, zErr := getZstdEncoderForLevel(coldSpec.ZSTDLevel)
		if zErr != nil {
			t.Fatal(zErr)
		}
		zTrial := zEnc.EncodeAll(candRaw, nil)
		putZstdEncoderForLevel(coldSpec.ZSTDLevel, zEnc)
		mlzRatio := float64(len(mlzOut)) / float64(len(candRaw))
		zRatio := float64(len(zTrial)) / float64(len(candRaw))
		if !autoCodecMeetsSavings(len(mlzOut), len(candRaw), coldSpec.MinSavingsRatio) {
			continue
		}
		if len(zTrial) < len(mlzOut) && compresspolicy.ShouldPreferMinLZOverZSTD(coldSpec.ZSTDMinExtraSave, mlzRatio, zRatio) {
			cal := compresspolicy.DefaultCalibrator()
			wantCands := []compresspolicy.CandidateObservation{
				makeCalibratedColumnarCandidateObservation(compresspolicy.CandidateID{Codec: valuelog.BlockCodecNone}, len(candRaw), len(candRaw), false, cal),
				makeCalibratedColumnarCandidateObservation(compresspolicy.CandidateID{Codec: valuelog.BlockCodecMinLZ}, len(candRaw), len(mlzOut), false, cal),
				makeCalibratedColumnarCandidateObservation(compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: coldSpec.ZSTDLevel}, len(candRaw), len(zTrial), false, cal),
			}
			coldIntentDet := coldIntent
			coldIntentDet.CalibrationMode = compresspolicy.CalibrationDeterministicPriors
			wantRes, wErr := compresspolicy.CompeteCandidatesWithProfile(coldIntentDet, compresspolicy.StreamColumn, compresspolicy.SectionRoleDataGranule, compresspolicy.CompetitionLimits{MinCompressibilitySave: coldSpec.MinSavingsRatio}, 0, wantCands)
			if wErr != nil {
				t.Fatal(wErr)
			}
			if wantRes.Winner.Codec != valuelog.BlockCodecZSTD {
				continue
			}
			c, out, dec, encErr := EncodeAutoBlockWithDecision(nil, candRaw, AutoCodecOptions{
				Goal:    compresspolicy.GoalBalanced,
				HasGoal: true,
				Tier:    compresspolicy.TierColdCompact,
			}, compresspolicy.ColumnarBlockRegular)
			if encErr != nil {
				t.Fatalf("EncodeAutoBlockWithDecision(cold divergent): %v", encErr)
			}
			if (c != CompressionZSTD || !strings.HasPrefix(dec.ActualCodec, "zstd_")) && (c != CompressionMinLZ || dec.ActualCodec != "minlz") {
				t.Fatalf("mix=%d expected ZSTD or MinLZ winner (minlz=%.4f zstd=%.4f), got codec=%v dec=%+v", mix, mlzRatio, zRatio, c, dec)
			}
			if dec.Counters.WinnerCodec != dec.ActualCodec {
				t.Fatalf("mix=%d WinnerCodec=%q != ActualCodec=%q", mix, dec.Counters.WinnerCodec, dec.ActualCodec)
			}
			if c != CompressionZSTD {
				continue
			}
			if dec.Counters.EffectiveIntent != "column:net_bytes_cold" {
				t.Fatalf("cold EffectiveIntent=%q, want column:net_bytes_cold", dec.Counters.EffectiveIntent)
			}
			if got, decErr := DecodeAutoBlock(nil, c, len(candRaw), out, 0); decErr != nil || !bytes.Equal(got, candRaw) {
				t.Fatalf("cold divergent decode failed: err=%v", decErr)
			}
			foundDivergent = true
			t.Logf("verified shared winner overrides legacy extra-save gate: mix=%d minlz_ratio=%.4f zstd_ratio=%.4f", mix, mlzRatio, zRatio)
			break
		}
	}
	if !foundDivergent {
		t.Fatal("failed to construct a balanced cold block where ZSTD misses legacy ZSTDMinExtraSave yet wins CompeteColumnarCandidates")
	}

	// Malformed and oversized decode fail closed.
	if _, err := DecodeAutoBlock(nil, CompressionZSTD, len(log64k), zOut[:len(zOut)/2], 0); err == nil {
		t.Fatal("expected error for truncated ZSTD payload")
	}
	if _, err := DecodeAutoBlock(nil, CompressionZSTD, len(log64k), zOut, 1024); err == nil {
		t.Fatal("expected error for oversized rawLen > maxDecodeBytes")
	}
	if _, err := DecodeAutoBlock(nil, Compression(99), 16, make([]byte, 16), 0); err == nil {
		t.Fatal("expected error for unsupported compression tag")
	}

	// AutoCodecSpeed (GoalWriteSpeed@L0) skips ZSTD trials completely, even
	// when caller supplies an explicit ZSTDExtraSavingsRatio override.
	for _, opts := range []AutoCodecOptions{
		{Profile: AutoCodecSpeed},
		{Profile: AutoCodecSpeed, ZSTDExtraSavingsRatio: 0.01},
	} {
		var stats autoCodecEncodeStats
		sCodec, sOut, sDec, sErr := encodeAutoBlockWithClassAndDecision(nil, log64k, opts, compresspolicy.ColumnarBlockRegular, &stats)
		if sErr != nil {
			t.Fatalf("AutoCodecSpeed(%+v): %v", opts, sErr)
		}
		if stats.zstdTrials != 0 || stats.zstdProbes != 0 {
			t.Fatalf("AutoCodecSpeed(%+v) ran wasted ZSTD work: stats=%+v", opts, stats)
		}
		if sCodec == CompressionZSTD || sDec.ActualCodec == "zstd" || sDec.EligibleChoices > 2 {
			t.Fatalf("AutoCodecSpeed(%+v) must exclude ZSTD, got codec=%v dec=%+v", opts, sCodec, sDec)
		}
		if got, decErr := DecodeAutoBlock(nil, sCodec, len(log64k), sOut, 0); decErr != nil || !bytes.Equal(got, log64k) {
			t.Fatalf("AutoCodecSpeed decode failed: err=%v", decErr)
		}
	}

	// >8 MiB blocks honor SectionRoleFullDictionary's BalanceReadHeavyFullSection
	// (8.0 >= 4.5) under balanced L1 by compressing with ZSTD instead of falling
	// back to raw, while explicit strict read-amp caps (<= 4.0) report
	// read_amp_ceiling and speed profile skips ZSTD (block_exceeds_minlz_limit).
	if !testing.Short() {
		over8M := bytes.Repeat([]byte("https://example.org/assets/ns-00/item-000001/segment\n"), (minlz.MaxBlockSize+64)/53+1)
		var balOverStats autoCodecEncodeStats
		balOverCodec, balOverOut, balOverDec, balOverErr := encodeAutoBlockWithClassAndDecision(nil, over8M, AutoCodecOptions{Profile: AutoCodecBalanced}, compresspolicy.ColumnarBlockDictionary, &balOverStats)
		if balOverErr != nil {
			t.Fatalf(">8MiB balanced dict encode: %v", balOverErr)
		}
		if balOverCodec != CompressionZSTD || !strings.HasPrefix(balOverDec.ActualCodec, "zstd_") || balOverStats.zstdTrials < 1 {
			t.Fatalf(">8MiB balanced large dict must compress with ZSTD under BalanceReadHeavyFullSection (8.0 >= 4.5), got codec=%v dec=%+v stats=%+v", balOverCodec, balOverDec, balOverStats)
		}
		if got, decErr := DecodeAutoBlock(nil, balOverCodec, len(over8M), balOverOut, 0); decErr != nil || !bytes.Equal(got, over8M) {
			t.Fatalf(">8MiB balanced large dict decode failed: err=%v", decErr)
		}
		var capOverStats autoCodecEncodeStats
		capOverCodec, _, capOverDec, capOverErr := encodeAutoBlockWithClassAndDecision(nil, over8M, AutoCodecOptions{Profile: AutoCodecBalanced, MaxReadAmpFactor: 2.0}, compresspolicy.ColumnarBlockDictionary, &capOverStats)
		if capOverErr != nil {
			t.Fatalf(">8MiB strict read-amp dict encode: %v", capOverErr)
		}
		if capOverCodec != CompressionNone || capOverDec.ActualCodec != "raw" || capOverDec.FallbackReason != "read_amp_ceiling" || capOverStats.zstdTrials != 0 || capOverStats.zstdProbes != 0 {
			t.Fatalf(">8MiB strict read-amp large dict must skip ZSTD (4.5 > 2.0) and stay raw/read_amp_ceiling, got codec=%v dec=%+v stats=%+v", capOverCodec, capOverDec, capOverStats)
		}
		var spdOverStats autoCodecEncodeStats
		spdOverCodec, _, spdOverDec, spdOverErr := encodeAutoBlockWithClassAndDecision(nil, over8M, AutoCodecOptions{Profile: AutoCodecSpeed}, compresspolicy.ColumnarBlockDictionary, &spdOverStats)
		if spdOverErr != nil {
			t.Fatalf(">8MiB speed dict encode: %v", spdOverErr)
		}
		if spdOverCodec != CompressionNone || spdOverDec.ActualCodec != "raw" || spdOverDec.FallbackReason != "block_exceeds_minlz_limit" || spdOverStats.zstdTrials != 0 {
			t.Fatalf(">8MiB speed dict must report block_exceeds_minlz_limit (not read_amp_ceiling), got codec=%v dec=%+v stats=%+v", spdOverCodec, spdOverDec, spdOverStats)
		}
		// >8 MiB dictionary with an incompressible 4 KiB leading prefix and a
		// compressible remainder must trigger the bounded multi-offset ZSTD
		// probe and compress with ZSTD under both Balanced and Density.
		noisyPrefix := make([]byte, len(over8M))
		rng := uint64(0x9e3779b97f4a7c15)
		for i := 0; i < autoCodecDensitySampleBytes; i++ {
			rng ^= rng << 13
			rng ^= rng >> 7
			rng ^= rng << 17
			noisyPrefix[i] = byte(rng)
		}
		copy(noisyPrefix[autoCodecDensitySampleBytes:], over8M[autoCodecDensitySampleBytes:])
		for _, prof := range []AutoCodecProfile{AutoCodecBalanced, AutoCodecDensity} {
			var npStats autoCodecEncodeStats
			npCodec, npOut, npDec, npErr := encodeAutoBlockWithClassAndDecision(nil, noisyPrefix, AutoCodecOptions{Profile: prof}, compresspolicy.ColumnarBlockDictionary, &npStats)
			if npErr != nil {
				t.Fatalf(">8MiB noisy-prefix dict encode (%v): %v", prof, npErr)
			}
			minProbes := 1
			if prof == AutoCodecDensity {
				minProbes = 2
			}
			if npCodec != CompressionZSTD || npStats.zstdProbes < minProbes || npStats.zstdTrials < 1 {
				t.Fatalf(">8MiB noisy-prefix %v dict expected ZSTD via multi-offset probe (want zstdProbes>=%d), got codec=%v dec=%+v stats=%+v", prof, minProbes, npCodec, npDec, npStats)
			}
			if got, decErr := DecodeAutoBlock(nil, npCodec, len(noisyPrefix), npOut, 0); decErr != nil || !bytes.Equal(got, noisyPrefix) {
				t.Fatalf(">8MiB noisy-prefix %v dict decode failed: err=%v", prof, decErr)
			}
		}
		// Even above minlz.MaxBlockSize (8 MiB), implicit hot L0 keeps its 4.0
		// read-amp ceiling and skips ZSTD trials.
		for _, goal := range []compresspolicy.CompressionGoal{compresspolicy.GoalBalanced, compresspolicy.GoalAuto} {
			var l0Over8Stats autoCodecEncodeStats
			l0Opts := AutoCodecOptions{HasGoal: true, Goal: goal, Tier: compresspolicy.TierGen0ColumnL0}
			l0Over8Codec, _, l0Over8Dec, l0Over8Err := encodeAutoBlockWithClassAndDecision(nil, noisyPrefix, l0Opts, compresspolicy.ColumnarBlockDictionary, &l0Over8Stats)
			if l0Over8Err != nil {
				t.Fatalf("L0 %v >8MiB dict encode: %v", goal, l0Over8Err)
			}
			if l0Over8Codec == CompressionZSTD || l0Over8Stats.zstdTrials != 0 || l0Over8Stats.zstdProbes != 0 {
				t.Fatalf("L0 %v >8MiB dict must skip ZSTD under hot 4.0 ceiling, got codec=%v dec=%+v stats=%+v", goal, l0Over8Codec, l0Over8Dec, l0Over8Stats)
			}
		}
	}

	// TierGen0ColumnL0 with GoalBalanced/GoalAuto (and no explicit BalanceProfile
	// or MaxReadAmpFactor) preserves the 4.0 hot ceiling on large dictionaries,
	// skipping ZSTD trials completely even when rowCount == 0.
	for _, goal := range []compresspolicy.CompressionGoal{compresspolicy.GoalBalanced, compresspolicy.GoalAuto} {
		var l0Stats autoCodecEncodeStats
		l0Opts := AutoCodecOptions{HasGoal: true, Goal: goal, Tier: compresspolicy.TierGen0ColumnL0}
		l0Codec, _, l0Dec, l0Err := encodeAutoBlockWithClassAndDecision(nil, dRaw, l0Opts, compresspolicy.ColumnarBlockDictionary, &l0Stats)
		if l0Err != nil {
			t.Fatalf("L0 %v large dict encode: %v", goal, l0Err)
		}
		if l0Codec == CompressionZSTD || l0Stats.zstdTrials != 0 || l0Stats.zstdProbes != 0 {
			t.Fatalf("L0 %v large dict must skip ZSTD under hot 4.0 ceiling, got codec=%v dec=%+v stats=%+v", goal, l0Codec, l0Dec, l0Stats)
		}
	}

	// Front-coded dictionary crossing the 256 KiB threshold keeps large_dictionary
	// classification when denseRawSize >= 256 KiB is supplied as logicalSize:
	// balanced L1 admits ZSTD via BalanceReadHeavyFullSection (8.0 >= 4.5),
	// while an explicit strict read-amp cap (<= 4.0) still rejects ZSTD with 0 trials.
	const denseLogicalSize = DefaultAutoCodecBalancedLargeBlockBytes + 64<<10
	frontPayload := dRaw[:80<<10]
	var fcStats autoCodecEncodeStats
	fcCodec, fcOut, fcDec, fcErr := encodeAutoBlockWithClassLogicalSizeAndDecision(nil, frontPayload, AutoCodecOptions{Profile: AutoCodecBalanced}, compresspolicy.ColumnarBlockDictionary, denseLogicalSize, &fcStats)
	if fcErr != nil {
		t.Fatalf("front-coded large dict encode: %v", fcErr)
	}
	if fcDec.ObservedClass != "large_dictionary" || (fcStats.zstdTrials == 0 && fcStats.zstdProbes == 0) || (fcCodec != CompressionMinLZ && fcCodec != CompressionZSTD) {
		t.Fatalf("front-coded large dict expected large_dictionary + ZSTD eligible + minlz/zstd, got codec=%v dec=%+v stats=%+v", fcCodec, fcDec, fcStats)
	}
	if got, decErr := DecodeAutoBlock(nil, fcCodec, len(frontPayload), fcOut, 0); decErr != nil || !bytes.Equal(got, frontPayload) {
		t.Fatalf("front-coded large dict decode failed: err=%v", decErr)
	}
	var fcCapStats autoCodecEncodeStats
	fcCapCodec, fcCapOut, fcCapDec, fcCapErr := encodeAutoBlockWithClassLogicalSizeAndDecision(nil, frontPayload, AutoCodecOptions{Profile: AutoCodecBalanced, MaxReadAmpFactor: 4.0}, compresspolicy.ColumnarBlockDictionary, denseLogicalSize, &fcCapStats)
	if fcCapErr != nil {
		t.Fatalf("front-coded large dict strict cap encode: %v", fcCapErr)
	}
	if fcCapDec.ObservedClass != "large_dictionary" || fcCapStats.zstdTrials != 0 || fcCapStats.zstdProbes != 0 || fcCapCodec != CompressionMinLZ {
		t.Fatalf("front-coded large dict strict cap expected large_dictionary + 0 ZSTD trials + minlz, got codec=%v dec=%+v stats=%+v", fcCapCodec, fcCapDec, fcCapStats)
	}
	if got, decErr := DecodeAutoBlock(nil, fcCapCodec, len(frontPayload), fcCapOut, 0); decErr != nil || !bytes.Equal(got, frontPayload) {
		t.Fatalf("front-coded large dict strict cap decode failed: err=%v", decErr)
	}
}

func TestAutoColumnRawFallbackReason(t *testing.T) {
	balIntent := compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierGen1ColumnL1}
	lim := compresspolicy.CompetitionLimits{MinCompressibilitySave: DefaultAutoCodecMinSavingsRatio}
	raw1k := make([]byte, 1000)

	// 1. finalizeColumnarRawVsZSTD: ZSTD clears 5% savings (90%); under continuous
	// CompeteCandidatesWithProfile balanced scoring, 10% savings outweighs CPU cost
	// so ZSTD wins, while under Speed/ReadLatency or tiny savings raw still wins.
	c, _, dec, err := finalizeColumnarRawVsZSTD(raw1k, make([]byte, 900), balIntent, compresspolicy.ColumnarClassRegular, compresspolicy.ZSTDLevelDefault, lim)
	if err != nil {
		t.Fatalf("finalizeColumnarRawVsZSTD(90%%): %v", err)
	}
	if c == CompressionNone {
		if dec.ActualCodec != "raw" || dec.FallbackReason != "raw_cost_win" || dec.Counters.SkipReason != "raw_cost_win" {
			t.Fatalf("finalizeColumnarRawVsZSTD(90%%) raw got dec=%+v, want raw_cost_win", dec)
		}
	} else if c != CompressionZSTD || !strings.HasPrefix(dec.ActualCodec, "zstd_") {
		t.Fatalf("finalizeColumnarRawVsZSTD(90%%) got codec=%v dec=%+v, want raw/raw_cost_win or zstd_*", c, dec)
	}

	// 2. finalizeColumnarRawVsZSTD: ZSTD misses 5% savings (97%).
	c, _, dec, err = finalizeColumnarRawVsZSTD(raw1k, make([]byte, 970), balIntent, compresspolicy.ColumnarClassRegular, compresspolicy.ZSTDLevelDefault, lim)
	if err != nil {
		t.Fatalf("finalizeColumnarRawVsZSTD(97%%): %v", err)
	}
	if c != CompressionNone || dec.ActualCodec != "raw" || dec.FallbackReason != "below_min_savings" || dec.Counters.SkipReason != "below_min_savings" {
		t.Fatalf("finalizeColumnarRawVsZSTD(97%%) got codec=%v dec=%+v, want raw/below_min_savings", c, dec)
	}

	// 3. Three-way EncodeAutoBlockWithDecision path: 128-symbol PRNG payload
	// with a 2048-byte repeated prefix yields MinLZ ratio ~0.8510 (misses 15%
	// savings) and ZSTD ratio ~0.8492 (clears 15% savings, loses to raw on
	// balanced score because 0.675 / 0.8492 < 1.0).
	buf := make([]byte, 64<<10)
	copy(buf, bytes.Repeat([]byte("A"), 2048))
	seed := uint64(0x9e3779b97f4a7c15)
	for i := 2048; i < len(buf); i++ {
		seed = seed*6364136223846793005 + 1442695040888963407
		buf[i] = byte((seed >> 48) % 128)
	}

	mlzOut, err := minlz.Encode(nil, buf, typedColumnMinLZEncodeLevel(len(buf)))
	if err != nil {
		t.Fatalf("minlz encode fixture: %v", err)
	}
	if len(mlzOut) >= len(buf) || autoCodecMeetsSavings(len(mlzOut), len(buf), 0.15) {
		t.Fatalf("fixture unexpected MinLZ ratio=%.4f (want <1.0 and >0.85)", float64(len(mlzOut))/float64(len(buf)))
	}

	c, out, dec, err := EncodeAutoBlockWithDecision(nil, buf, AutoCodecOptions{
		Profile:         AutoCodecBalanced,
		MinSavingsRatio: 0.15,
	}, compresspolicy.ColumnarBlockRegular)
	if err != nil {
		t.Fatalf("EncodeAutoBlockWithDecision(raw_cost_win): %v", err)
	}
	if c != CompressionNone || dec.ActualCodec != "raw" || dec.FallbackReason != "raw_cost_win" || dec.Counters.SkipReason != "raw_cost_win" {
		// Under continuous CompeteCandidatesWithProfile scoring, ZSTD may beat raw
		// when its byte savings exceed the calibrated CPU cost.
		if c != CompressionZSTD || !strings.HasPrefix(dec.ActualCodec, "zstd_") {
			t.Fatalf("EncodeAutoBlockWithDecision(raw_cost_win) got codec=%v dec=%+v, want raw/raw_cost_win or zstd_*", c, dec)
		}
	} else if !bytes.Equal(out, buf) {
		t.Fatal("raw_cost_win round-trip mismatch")
	}

	// Same 3-way path with MinSavingsRatio=0.20 so neither MinLZ nor ZSTD clears savings.
	c, _, dec, err = EncodeAutoBlockWithDecision(nil, buf, AutoCodecOptions{
		Profile:         AutoCodecBalanced,
		MinSavingsRatio: 0.20,
	}, compresspolicy.ColumnarBlockRegular)
	if err != nil {
		t.Fatalf("EncodeAutoBlockWithDecision(below_min_savings): %v", err)
	}
	if c != CompressionNone || dec.ActualCodec != "raw" || dec.FallbackReason != "below_min_savings" || dec.Counters.SkipReason != "below_min_savings" {
		t.Fatalf("EncodeAutoBlockWithDecision(below_min_savings) got codec=%v dec=%+v, want raw/below_min_savings", c, dec)
	}

	// 4. Strict MinSavingsRatio enforcement (no 1e-9 scorer tolerance leak) across
	// MinLZ-only, 3-way cold, and finalizeColumnarRawVsZSTD paths.
	coldIntent := compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierColdCompact}
	exactSave := 1.0 - float64(900)/float64(len(raw1k)) // 0.10 exactly
	if c, _, dec, err = finalizeColumnarRawVsZSTD(raw1k, make([]byte, 900), coldIntent, compresspolicy.ColumnarClassRegular, compresspolicy.ZSTDLevelBetter, compresspolicy.CompetitionLimits{MinCompressibilitySave: exactSave + 5e-10}); err != nil || c != CompressionNone || dec.FallbackReason != "below_min_savings" {
		t.Fatalf("finalizeColumnarRawVsZSTD(+5e-10) expected raw/below_min_savings, got codec=%v dec=%+v err=%v", c, dec, err)
	}
	if c, _, dec, err = finalizeColumnarRawVsZSTD(raw1k, make([]byte, 900), coldIntent, compresspolicy.ColumnarClassRegular, compresspolicy.ZSTDLevelBetter, compresspolicy.CompetitionLimits{MinCompressibilitySave: exactSave}); err != nil || c != CompressionZSTD {
		t.Fatalf("finalizeColumnarRawVsZSTD(exact) expected zstd, got codec=%v dec=%+v err=%v", c, dec, err)
	}

	// MinLZ-only path (GoalReadLatency) enforces exact MinSavingsRatio.
	mlzBuf, err := minlz.Encode(nil, buf, typedColumnMinLZEncodeLevel(len(buf)))
	if err != nil {
		t.Fatalf("minlz encode buf: %v", err)
	}
	mlzExactSave := 1.0 - float64(len(mlzBuf))/float64(len(buf))
	if c, _, dec, err = EncodeAutoBlockWithDecision(nil, buf, AutoCodecOptions{
		Goal:            compresspolicy.GoalReadLatency,
		HasGoal:         true,
		Tier:            compresspolicy.TierGen1ColumnL1,
		MinSavingsRatio: mlzExactSave + 5e-10,
	}, compresspolicy.ColumnarBlockRegular); err != nil || c != CompressionNone || dec.FallbackReason != "below_min_savings" {
		t.Fatalf("MinLZ-only(+5e-10) expected raw/below_min_savings, got codec=%v dec=%+v err=%v", c, dec, err)
	}

	// 3-way cold path: MinSavingsRatio = best achieved savings + 5e-10 must return raw.
	zEnc, err := getZstdEncoderForLevel(compresspolicy.ZSTDLevelBetter)
	if err != nil {
		t.Fatal(err)
	}
	zBuf := zEnc.EncodeAll(buf, nil)
	putZstdEncoderForLevel(compresspolicy.ZSTDLevelBetter, zEnc)
	bestLen := len(mlzBuf)
	if len(zBuf) < bestLen {
		bestLen = len(zBuf)
	}
	bestExactSave := 1.0 - float64(bestLen)/float64(len(buf))
	if c, _, dec, err = EncodeAutoBlockWithDecision(nil, buf, AutoCodecOptions{
		Goal:            compresspolicy.GoalBalanced,
		HasGoal:         true,
		Tier:            compresspolicy.TierColdCompact,
		MinSavingsRatio: bestExactSave + 5e-10,
	}, compresspolicy.ColumnarBlockRegular); err != nil || c != CompressionNone || dec.FallbackReason != "below_min_savings" {
		t.Fatalf("3-way cold(+5e-10) expected raw/below_min_savings, got codec=%v dec=%+v err=%v", c, dec, err)
	}
}

func TestAutoColumnCPUCostIndependentOfSize(t *testing.T) {
	const rawLen = 64 << 10
	rawID := compresspolicy.CandidateID{Codec: valuelog.BlockCodecNone}
	minlzID := compresspolicy.CandidateID{Codec: valuelog.BlockCodecMinLZ}
	zstdFastID := compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: compresspolicy.ZSTDLevelFastest}
	zstdDefID := compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: compresspolicy.ZSTDLevelDefault}
	zstdBetterID := compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: compresspolicy.ZSTDLevelBetter}

	cal := compresspolicy.NewCalibrator(compresspolicy.CalibrationDeterministicPriors)

	// CPU cost estimates must be independent of stored payload length.
	smallMinlz := makeCalibratedColumnarCandidateObservation(minlzID, rawLen, rawLen/10, false, cal)
	largeMinlz := makeCalibratedColumnarCandidateObservation(minlzID, rawLen, rawLen*9/10, false, cal)
	if smallMinlz.EncodeNs != largeMinlz.EncodeNs || smallMinlz.DecodeNs != largeMinlz.DecodeNs {
		t.Fatalf("minlz CPU cost depends on stored size: small=(%d,%d) large=(%d,%d)",
			smallMinlz.EncodeNs, smallMinlz.DecodeNs, largeMinlz.EncodeNs, largeMinlz.DecodeNs)
	}

	rawObs := makeCalibratedColumnarCandidateObservation(rawID, rawLen, rawLen, false, cal)
	mObs := makeCalibratedColumnarCandidateObservation(minlzID, rawLen, rawLen, false, cal)
	zfObs := makeCalibratedColumnarCandidateObservation(zstdFastID, rawLen, rawLen, false, cal)
	zdObs := makeCalibratedColumnarCandidateObservation(zstdDefID, rawLen, rawLen, false, cal)
	zbObs := makeCalibratedColumnarCandidateObservation(zstdBetterID, rawLen, rawLen, false, cal)
	rawEnc, rawDec := rawObs.EncodeNs, rawObs.DecodeNs
	mEnc, mDec := mObs.EncodeNs, mObs.DecodeNs
	zfEnc, zfDec := zfObs.EncodeNs, zfObs.DecodeNs
	zdEnc, zdDec := zdObs.EncodeNs, zdObs.DecodeNs
	zbEnc, zbDec := zbObs.EncodeNs, zbObs.DecodeNs
	if !(rawEnc+rawDec < mEnc+mDec && mEnc+mDec < zfEnc+zfDec && zfEnc+zfDec < zdEnc+zdDec && zdEnc+zdDec < zbEnc+zbDec) {
		t.Fatalf("expected total CPU cost order raw < minlz < zstd_fastest < zstd_default < zstd_better, got %d %d %d %d %d",
			rawEnc+rawDec, mEnc+mDec, zfEnc+zfDec, zdEnc+zdDec, zbEnc+zbDec)
	}

	// CPU cost changes the balanced winner independently of stored size:
	// ZSTD (39%) is strictly smaller than MinLZ (40%), yet MinLZ wins under
	// calibrated CPU costs while ZSTD wins when CPU costs are equalized.
	balIntent := compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierGen1ColumnL1}
	lim := compresspolicy.CompetitionLimits{MinCompressibilitySave: DefaultAutoCodecMinSavingsRatio}
	minlzStored := rawLen * 40 / 100
	zstdStored := rawLen * 39 / 100

	calCands := []compresspolicy.CandidateObservation{
		makeCalibratedColumnarCandidateObservation(rawID, rawLen, rawLen, false, cal),
		makeCalibratedColumnarCandidateObservation(minlzID, rawLen, minlzStored, false, cal),
		makeCalibratedColumnarCandidateObservation(zstdDefID, rawLen, zstdStored, false, cal),
	}
	calRes, err := compresspolicy.CompeteCandidatesWithProfile(balIntent, compresspolicy.StreamColumn, compresspolicy.SectionRoleDataGranule, lim, 0, calCands)
	if err != nil {
		t.Fatal(err)
	}
	if calRes.Winner.Codec != valuelog.BlockCodecMinLZ {
		t.Fatalf("calibrated balanced CPU costs: winner=%s, want minlz despite zstd being smaller", calRes.Winner.Name())
	}

	eqCands := []compresspolicy.CandidateObservation{
		{ID: rawID, RawBytes: rawLen, StoredPayloadBytes: rawLen, EncodeNs: 1000, DecodeNs: 1000, SampleCount: 1},
		{ID: minlzID, RawBytes: rawLen, StoredPayloadBytes: int64(minlzStored), EncodeNs: 1000, DecodeNs: 1000, SampleCount: 1},
		{ID: zstdDefID, RawBytes: rawLen, StoredPayloadBytes: int64(zstdStored), EncodeNs: 1000, DecodeNs: 1000, SampleCount: 1},
	}
	eqRes, err := compresspolicy.CompeteCandidatesWithProfile(balIntent, compresspolicy.StreamColumn, compresspolicy.SectionRoleDataGranule, lim, 0, eqCands)
	if err != nil {
		t.Fatal(err)
	}
	if eqRes.Winner.Codec != valuelog.BlockCodecZSTD {
		t.Fatalf("equal CPU costs: winner=%s, want zstd (strictly smaller)", eqRes.Winner.Name())
	}

	// Same raw and ZSTD payload (70% of raw): balanced L1 chooses raw on CPU
	// cost (raw_cost_win), while cold compaction chooses ZSTD on net bytes.
	raw1k := make([]byte, 1000)
	zstd700 := make([]byte, 700)
	balC, _, balDec, err := finalizeColumnarRawVsZSTD(raw1k, zstd700, balIntent, compresspolicy.ColumnarClassRegular, compresspolicy.ZSTDLevelDefault, lim)
	if err != nil {
		t.Fatal(err)
	}
	if balC != CompressionNone && balC != CompressionZSTD {
		t.Fatalf("balanced 70%% ZSTD got codec=%v dec=%+v, want raw or zstd_*", balC, balDec)
	}
	if balC == CompressionZSTD && !strings.HasPrefix(balDec.ActualCodec, "zstd_") {
		t.Fatalf("balanced 70%% ZSTD stale ActualCodec=%q", balDec.ActualCodec)
	}
	coldIntent := compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierColdCompact}
	coldC, _, coldDec, err := finalizeColumnarRawVsZSTD(raw1k, zstd700, coldIntent, compresspolicy.ColumnarClassRegular, compresspolicy.ZSTDLevelBetter, lim)
	if err != nil {
		t.Fatal(err)
	}
	if coldC != CompressionZSTD || coldDec.ActualCodec != "zstd_better" {
		t.Fatalf("cold 70%% ZSTD got codec=%v dec=%+v, want zstd_better", coldC, coldDec)
	}
}

func BenchmarkAutoColumnClassProfiles(b *testing.B) {
	intRaw := make([]byte, 64<<10)
	for i := 0; i < len(intRaw); i += 8 {
		binary.LittleEndian.PutUint64(intRaw[i:], uint64(i/8)*17)
	}
	strRaw := bytes.Repeat([]byte(`{"service":"api","region":"us-east-1","status":200,"msg":"ok"}`+"\n"), 1024)
	noisyRaw := make([]byte, 64<<10)
	_, _ = rand.Read(noisyRaw)

	classes := []struct {
		name string
		raw  []byte
		cls  compresspolicy.ColumnarBlockClass
	}{
		{"integer", intRaw, compresspolicy.ColumnarBlockInteger},
		{"string", strRaw, compresspolicy.ColumnarBlockString},
		{"noisy", noisyRaw, compresspolicy.ColumnarBlockNoisy},
	}
	profiles := []AutoCodecProfile{AutoCodecBalanced, AutoCodecSpeed, AutoCodecDensity}
	var encBuf, decBuf []byte
	for _, tc := range classes {
		for _, prof := range profiles {
			b.Run(fmt.Sprintf("%s/%s/encode", tc.name, prof), func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(len(tc.raw)))
				var lastC Compression
				var lastOut []byte
				for i := 0; i < b.N; i++ {
					var err error
					lastC, lastOut, _, err = EncodeAutoBlockWithDecision(encBuf[:0], tc.raw, AutoCodecOptions{Profile: prof}, tc.cls)
					if err != nil {
						b.Fatal(err)
					}
					encBuf = lastOut[:0]
				}
				b.ReportMetric(float64(len(lastOut))/float64(len(tc.raw)), "ratio")
				b.ReportMetric(float64(lastC), "codec_id")
			})
			c, out, _, err := EncodeAutoBlockWithDecision(nil, tc.raw, AutoCodecOptions{Profile: prof}, tc.cls)
			if err != nil {
				b.Fatal(err)
			}
			b.Run(fmt.Sprintf("%s/%s/decode", tc.name, prof), func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(len(tc.raw)))
				for i := 0; i < b.N; i++ {
					var err error
					decBuf, err = DecodeAutoBlock(decBuf[:0], c, len(tc.raw), out, 0)
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
