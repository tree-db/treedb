package commitlog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/tree-db/compress/zstd"
	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func makeRawKVBatchForCP7Test(t *testing.T) []byte {
	t.Helper()
	var b RawKVBatchPayloadBuilder
	_ = b.ResetWithHint(128, 64<<10)
	shared := bytes.Repeat([]byte("cp7-rawkv-zstd-competition-segment-0123456789abcdef"), 6)
	for i := 0; i < 128; i++ {
		val := make([]byte, 0, len(shared)+240)
		val = append(val, shared...)
		val = append(val, splitMix64Bytes(uint64(i+42), 240)...)
		if _, _, err := b.AppendSet([]byte(fmt.Sprintf("rk-%06d", i)), val); err != nil {
			t.Fatalf("AppendSet: %v", err)
		}
	}
	return append([]byte(nil), b.Payload()...)
}

func makeRawKVBatchCompressibleForCP7Test(t *testing.T) []byte {
	t.Helper()
	var b RawKVBatchPayloadBuilder
	_ = b.ResetWithHint(256, 64<<10)
	for i := 0; i < 256; i++ {
		val := []byte(fmt.Sprintf(
			`{"_id":"rk-%06d","email":"user%06d@example.com","city":"San Francisco","active":true,"age":%d,"tag":"repeated-schema-field-padding-0123456789abcdef"}`,
			i, i, 20+(i%50),
		))
		if _, _, err := b.AppendSet([]byte(fmt.Sprintf("rk-%06d", i)), val); err != nil {
			t.Fatalf("AppendSet: %v", err)
		}
	}
	return append([]byte(nil), b.Payload()...)
}

func TestCommandFrame_RawKVBatchV7ZSTDRoundTripCorruptRejectAndCompetition(t *testing.T) {
	raw := makeRawKVBatchForCP7Test(t)
	compRaw := makeRawKVBatchCompressibleForCP7Test(t)

	// GoalOff, BalanceOff, and ModeOff must skip all compressor trials and return raw unchanged.
	for _, tc := range []struct {
		name   string
		intent compresspolicy.Intent
	}{
		{"goal_off", compresspolicy.Intent{Goal: compresspolicy.GoalOff, Tier: compresspolicy.TierGen0CommandWAL, Durability: compresspolicy.DurabilityStrictFsync}},
		{"balance_off", compresspolicy.Intent{BalanceProfile: compresspolicy.BalanceOff, Tier: compresspolicy.TierGen0CommandWAL, Durability: compresspolicy.DurabilityStrictFsync}},
		{"mode_off", compresspolicy.Intent{Goal: compresspolicy.GoalAuto, Tier: compresspolicy.TierGen0CommandWAL, Durability: compresspolicy.DurabilityStrictFsync, Override: compresspolicy.ExplicitOverride{HasMode: true, Mode: compresspolicy.ModeOff}}},
	} {
		out, comp, dec := CompressRawKVBatchPayloadWithIntent(nil, raw, tc.intent, true)
		if comp || !bytes.Equal(out, raw) || dec.Counters.SkipReason != "goal_off" {
			t.Fatalf("%s: comp=%t len=%d/%d dec=%+v", tc.name, comp, len(out), len(raw), dec)
		}
	}

	// Non-ZSTD policies must NEVER emit v7 ZSTD.
	for _, tc := range []struct {
		name   string
		intent compresspolicy.Intent
	}{
		{"relaxed", compresspolicy.Intent{Goal: compresspolicy.GoalStorageDense, Tier: compresspolicy.TierGen0CommandWAL, Durability: compresspolicy.DurabilityRelaxed}},
		{"no_fsync", compresspolicy.Intent{Goal: compresspolicy.GoalStorageDense, Tier: compresspolicy.TierGen0CommandWAL, Durability: compresspolicy.DurabilityNoFsync}},
		{"write_speed", compresspolicy.Intent{Goal: compresspolicy.GoalWriteSpeed, Tier: compresspolicy.TierGen0CommandWAL, Durability: compresspolicy.DurabilityStrictFsync}},
		{"read_latency", compresspolicy.Intent{Goal: compresspolicy.GoalReadLatency, Tier: compresspolicy.TierGen0CommandWAL, Durability: compresspolicy.DurabilityStrictFsync}},
		{"fastest_profile", compresspolicy.Intent{BalanceProfile: compresspolicy.BalanceFastestPreferSpeed, Tier: compresspolicy.TierGen0CommandWAL, Durability: compresspolicy.DurabilityStrictFsync}},
	} {
		out, comp, dec := CompressRawKVBatchPayloadWithIntent(nil, raw, tc.intent, true)
		if !comp {
			t.Fatalf("%s: expected compression", tc.name)
		}
		if got := binary.LittleEndian.Uint16(out[0:2]); got != rawKVBatchPayloadVersionMinLZ {
			t.Fatalf("%s: version=%d want %d (MinLZ, never ZSTD); dec=%+v", tc.name, got, rawKVBatchPayloadVersionMinLZ, dec)
		}
	}

	// GoalStorageDense and BalanceBestCompressionBoundedSlow under StrictFsync emit v7 ZSTD and round-trip identically.
	// Pin nominal encode elapsed so -race CPU scheduling jitter in CI cannot dip
	// ZSTD below BalanceBestCompressionBoundedSlow's 20 MB/s MinEncodeMBps ceiling.
	prevPolicyHook := testCommandWALEncodeElapsed
	t.Cleanup(func() { testCommandWALEncodeElapsed = prevPolicyHook })
	testCommandWALEncodeElapsed = func(codec valuelog.BlockCodec, measured int64) int64 {
		return 1000
	}
	for _, tc := range []struct {
		name   string
		intent compresspolicy.Intent
	}{
		{"goal_dense", compresspolicy.Intent{Goal: compresspolicy.GoalStorageDense, Tier: compresspolicy.TierGen0CommandWAL, Durability: compresspolicy.DurabilityStrictFsync}},
		{"best_comp_profile", compresspolicy.Intent{BalanceProfile: compresspolicy.BalanceBestCompressionBoundedSlow, Tier: compresspolicy.TierGen0CommandWAL, Durability: compresspolicy.DurabilityStrictFsync}},
	} {
		out, comp, dec := CompressRawKVBatchPayloadWithIntent(nil, raw, tc.intent, true)
		if !comp {
			t.Fatalf("%s: expected compression", tc.name)
		}
		if got := binary.LittleEndian.Uint16(out[0:2]); got != rawKVBatchPayloadVersionZstd {
			t.Fatalf("%s: version=%d want %d (ZSTD v7); dec=%+v", tc.name, got, rawKVBatchPayloadVersionZstd, dec)
		}
		if dec.Counters.WinnerCodec != "zstd" || dec.Counters.SkipReason != "none" {
			t.Fatalf("%s: unexpected counters=%+v", tc.name, dec.Counters)
		}
		ops, err := DecodeRawKVBatchPayload(out)
		if err != nil || len(ops) != 128 {
			t.Fatalf("%s: DecodeRawKVBatchPayload ops=%d err=%v", tc.name, len(ops), err)
		}
	}
	testCommandWALEncodeElapsed = prevPolicyHook

	// Competition under GoalBalanced + StrictFsync: fast MinLZ beats ZSTD; tied encode cost lets ZSTD v7 win.
	// Under GoalAuto + StrictFsync, Gen0 Command WAL always selects MinLZ (#2487).
	prevHook := testCommandWALEncodeElapsed
	t.Cleanup(func() { testCommandWALEncodeElapsed = prevHook })

	testCommandWALEncodeElapsed = func(codec valuelog.BlockCodec, measured int64) int64 {
		if codec == valuelog.BlockCodecMinLZ {
			return 100
		}
		return 100000
	}
	fastOut, fastComp, fastDec := CompressRawKVBatchPayloadWithIntent(nil, raw, compresspolicy.Intent{
		Goal:       compresspolicy.GoalBalanced,
		Tier:       compresspolicy.TierGen0CommandWAL,
		Durability: compresspolicy.DurabilityStrictFsync,
	}, true)
	if !fastComp || binary.LittleEndian.Uint16(fastOut[0:2]) != rawKVBatchPayloadVersionMinLZ {
		t.Fatalf("expected MinLZ v5 to win when faster: comp=%t ver=%d dec=%+v", fastComp, binary.LittleEndian.Uint16(fastOut[0:2]), fastDec)
	}

	testCommandWALEncodeElapsed = func(codec valuelog.BlockCodec, measured int64) int64 {
		return 1000
	}
	autoOut, autoComp, autoDec := CompressRawKVBatchPayloadWithIntent(nil, compRaw, compresspolicy.Intent{
		Goal:       compresspolicy.GoalAuto,
		Tier:       compresspolicy.TierGen0CommandWAL,
		Durability: compresspolicy.DurabilityStrictFsync,
	}, true)
	if !autoComp || binary.LittleEndian.Uint16(autoOut[0:2]) != rawKVBatchPayloadVersionMinLZ {
		t.Fatalf("expected GoalAuto strict_fsync to select MinLZ v5 even when encode cost is tied: comp=%t ver=%d dec=%+v", autoComp, binary.LittleEndian.Uint16(autoOut[0:2]), autoDec)
	}

	tiedOut, tiedComp, tiedDec := CompressRawKVBatchPayloadWithIntent(nil, compRaw, compresspolicy.Intent{
		Goal:       compresspolicy.GoalBalanced,
		Tier:       compresspolicy.TierGen0CommandWAL,
		Durability: compresspolicy.DurabilityStrictFsync,
	}, true)
	if !tiedComp || binary.LittleEndian.Uint16(tiedOut[0:2]) != rawKVBatchPayloadVersionZstd {
		t.Fatalf("expected ZSTD v7 to win on compressible payload when encode cost is tied: comp=%t ver=%d dec=%+v", tiedComp, binary.LittleEndian.Uint16(tiedOut[0:2]), tiedDec)
	}
	if ops, err := DecodeRawKVBatchPayload(tiedOut); err != nil || len(ops) != 256 {
		t.Fatalf("DecodeRawKVBatchPayload(compRaw): ops=%d err=%v", len(ops), err)
	}

	// Corrupt v7 frames and unknown outer versions >= 8 must fail closed.
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(collectionBatchZstdWindowSize))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = enc.Close() }()
	nestedZstd := enc.EncodeAll(tiedOut, nil)
	var noFCSBuf bytes.Buffer
	streamEnc, err := zstd.NewWriter(&noFCSBuf, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(collectionBatchZstdWindowSize))
	if err != nil {
		t.Fatal(err)
	}
	half := len(compRaw) / 2
	if _, err := streamEnc.Write(compRaw[:half]); err != nil {
		_ = streamEnc.Close()
		t.Fatal(err)
	}
	if err := streamEnc.Flush(); err != nil {
		_ = streamEnc.Close()
		t.Fatal(err)
	}
	if _, err := streamEnc.Write(compRaw[half:]); err != nil {
		_ = streamEnc.Close()
		t.Fatal(err)
	}
	if err := streamEnc.Close(); err != nil {
		t.Fatal(err)
	}
	var noFCSHdr zstd.Header
	if err := noFCSHdr.Decode(noFCSBuf.Bytes()); err != nil {
		t.Fatalf("decode stream zstd header: %v", err)
	}
	if noFCSHdr.HasFCS {
		t.Fatalf("expected streaming encoder without FCS to omit HasFCS, got %+v", noFCSHdr)
	}
	badFrames := []struct {
		name    string
		payload []byte
		wantErr error
	}{
		{"v7_short_header", []byte{byte(rawKVBatchPayloadVersionZstd), 0, 1, 2, 3, 4}, ErrCorrupt},
		{"v7_empty_body", rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionZstd, uint32(len(raw)), nil), ErrCorrupt},
		{"v7_raw_len_too_large", rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionZstd, rawKVBatchCompressMaxBytes+1, []byte{1, 2, 3, 4}), ErrRecordTooLarge},
		{"v7_fcs_mismatch", rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionZstd, uint32(len(compRaw)+8), tiedOut[rawKVBatchCompressedHeaderSize:]), ErrCorrupt},
		{"v7_corrupt_body", rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionZstd, uint32(len(raw)), []byte{0x28, 0xb5, 0x2f, 0xfd, 0xff, 0xff}), ErrCorrupt},
		{"v7_nested_zstd", rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionZstd, uint32(len(tiedOut)), nestedZstd), ErrCorrupt},
		{"v7_missing_fcs", rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionZstd, uint32(len(compRaw)), noFCSBuf.Bytes()), ErrCorrupt},
		{"unknown_outer_v8", rawKVWALCompressTestMakeWrapped(8, uint32(len(raw)), raw), ErrCommandWALUnsupportedVersion},
		{"unknown_outer_v99", rawKVWALCompressTestMakeWrapped(99, uint32(len(raw)), raw), ErrCommandWALUnsupportedVersion},
	}
	for _, tc := range badFrames {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := DecodeRawKVBatchPayload(tc.payload); !errors.Is(err, tc.wantErr) {
				t.Fatalf("DecodeRawKVBatchPayload err=%v want %v", err, tc.wantErr)
			}
			if err := ScanRawKVBatchPayload(tc.payload, nil); !errors.Is(err, tc.wantErr) {
				t.Fatalf("ScanRawKVBatchPayload err=%v want %v", err, tc.wantErr)
			}
			if err := ScanRawKVBatchRIDs(tc.payload, nil); !errors.Is(err, tc.wantErr) {
				t.Fatalf("ScanRawKVBatchRIDs err=%v want %v", err, tc.wantErr)
			}
		})
	}

	// Workspace budget helper stays in lockstep with Intent eligibility.
	const wsRaw = uint64(64 << 10)
	if ws := CollectionInsertBatchByIDCompressionWorkspaceBytesForIntent(16, wsRaw, compresspolicy.Intent{Goal: compresspolicy.GoalOff, Durability: compresspolicy.DurabilityStrictFsync}); ws != 0 {
		t.Fatalf("GoalOff workspace=%d want 0", ws)
	}
	if ws := CollectionInsertBatchByIDCompressionWorkspaceBytesForIntent(16, wsRaw, compresspolicy.Intent{BalanceProfile: compresspolicy.BalanceOff, Durability: compresspolicy.DurabilityStrictFsync}); ws != 0 {
		t.Fatalf("BalanceOff workspace=%d want 0", ws)
	}
	wsFast := CollectionInsertBatchByIDCompressionWorkspaceBytesForIntent(16, wsRaw, compresspolicy.Intent{BalanceProfile: compresspolicy.BalanceFastestPreferSpeed, Durability: compresspolicy.DurabilityStrictFsync})
	wsDense := CollectionInsertBatchByIDCompressionWorkspaceBytesForIntent(16, wsRaw, compresspolicy.Intent{BalanceProfile: compresspolicy.BalanceBestCompressionBoundedSlow, Durability: compresspolicy.DurabilityStrictFsync})
	if wsFast == 0 || wsDense <= wsFast {
		t.Fatalf("expected dense workspace (%d) > fastest workspace (%d) > 0", wsDense, wsFast)
	}
}

func TestCommandFrameBSONColumnar_CompetesZSTDUnderDenseAndStrictFsync(t *testing.T) {
	docs := make([]CollectionDocument, 256)
	for i := range docs {
		docBytes, err := bson.Marshal(bson.D{
			{Key: "tenant", Value: "tenant-alpha-01"},
			{Key: "status", Value: "active-status"},
			{Key: "region", Value: "us-west-2"},
			{Key: "seq", Value: int64(i)},
			{Key: "note", Value: fmt.Sprintf("cp7-bson-columnar-competition-prefix-%06d-payload", i)},
		})
		if err != nil {
			t.Fatal(err)
		}
		docs[i] = CollectionDocument{ID: []byte(fmt.Sprintf("b-%06d", i)), Document: docBytes}
	}

	// GoalOff / BalanceOff -> raw v1.
	offOut, offC, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, "events", docs, compresspolicy.Intent{
		BalanceProfile: compresspolicy.BalanceOff,
		Tier:           compresspolicy.TierGen0CommandWAL,
		Durability:     compresspolicy.DurabilityStrictFsync,
	})
	if err != nil {
		t.Fatal(err)
	}
	if ver := binary.LittleEndian.Uint16(offOut[0:2]); ver != collectionBatchPayloadVersionRaw || offC.SkipReason != "goal_off" {
		t.Fatalf("BalanceOff expected raw v1, got ver=%d counters=%+v", ver, offC)
	}

	// GoalStorageDense + StrictFsync -> BSON-columnar v6 ZSTD.
	denseOut, denseC, err := EncodeCollectionInsertBatchByIDPayloadWithPolicyAndStatsTo(nil, "events", docs, compresspolicy.GoalStorageDense, compresspolicy.DurabilityStrictFsync)
	if err != nil {
		t.Fatal(err)
	}
	if ver := binary.LittleEndian.Uint16(denseOut[0:2]); ver != collectionBatchPayloadVersionBSONColumnarZstd {
		t.Fatalf("GoalStorageDense expected v6 BSON-columnar ZSTD, got ver=%d counters=%+v", ver, denseC)
	}

	// GoalBalanced + StrictFsync with tied encode cost -> v6 ZSTD MUST beat v7 MinLZ
	// (previously impossible due to the unconditional CompeteMinLZFirst short-circuit).
	prevHook := testCommandWALEncodeElapsed
	t.Cleanup(func() { testCommandWALEncodeElapsed = prevHook })
	testCommandWALEncodeElapsed = func(codec valuelog.BlockCodec, measured int64) int64 {
		return 1000
	}
	tiedOut, tiedC, err := EncodeCollectionInsertBatchByIDPayloadWithPolicyAndStatsTo(nil, "events", docs, compresspolicy.GoalBalanced, compresspolicy.DurabilityStrictFsync)
	if err != nil {
		t.Fatal(err)
	}
	if ver := binary.LittleEndian.Uint16(tiedOut[0:2]); ver != collectionBatchPayloadVersionBSONColumnarZstd {
		t.Fatalf("GoalBalanced strict_fsync tied cost expected v6 BSON-columnar ZSTD, got ver=%d counters=%+v", ver, tiedC)
	}
	if decoded, err := DecodeCollectionInsertBatchByIDPayload(tiedOut); err != nil || len(decoded.Documents) != len(docs) {
		t.Fatalf("DecodeCollectionInsertBatchByIDPayload(v6): n=%d err=%v", len(decoded.Documents), err)
	}

	// GoalAuto + StrictFsync with tied encode cost -> v7 BSON-columnar MinLZ (#2487).
	autoOut, autoC, err := EncodeCollectionInsertBatchByIDPayloadWithPolicyAndStatsTo(nil, "events", docs, compresspolicy.GoalAuto, compresspolicy.DurabilityStrictFsync)
	if err != nil {
		t.Fatal(err)
	}
	if ver := binary.LittleEndian.Uint16(autoOut[0:2]); ver != collectionBatchPayloadVersionBSONColumnarMinLZ {
		t.Fatalf("GoalAuto strict_fsync tied cost expected v7 BSON-columnar MinLZ, got ver=%d counters=%+v", ver, autoC)
	}
	if decoded, err := DecodeCollectionInsertBatchByIDPayload(autoOut); err != nil || len(decoded.Documents) != len(docs) {
		t.Fatalf("DecodeCollectionInsertBatchByIDPayload(v7 auto): n=%d err=%v", len(decoded.Documents), err)
	}

	// GoalBalanced + StrictFsync on comparable-ratio BSON (shared prefix + random tail)
	// with faster MinLZ -> v7 BSON-columnar MinLZ wins.
	noisyDocs := make([]CollectionDocument, 256)
	shared := string(bytes.Repeat([]byte("cp7-bson-shared-"), 8))
	for i := range noisyDocs {
		docBytes, err := bson.Marshal(bson.D{
			{Key: "tenant", Value: "tenant-alpha-01"},
			{Key: "shared", Value: shared},
			{Key: "noise", Value: splitMix64Bytes(uint64(i+777), 160)},
		})
		if err != nil {
			t.Fatal(err)
		}
		noisyDocs[i] = CollectionDocument{ID: []byte(fmt.Sprintf("n-%06d", i)), Document: docBytes}
	}
	testCommandWALEncodeElapsed = func(codec valuelog.BlockCodec, measured int64) int64 {
		if codec == valuelog.BlockCodecMinLZ {
			return 100
		}
		return 100000
	}
	fastOut, fastC, err := EncodeCollectionInsertBatchByIDPayloadWithPolicyAndStatsTo(nil, "events", noisyDocs, compresspolicy.GoalBalanced, compresspolicy.DurabilityStrictFsync)
	if err != nil {
		t.Fatal(err)
	}
	if ver := binary.LittleEndian.Uint16(fastOut[0:2]); ver != collectionBatchPayloadVersionBSONColumnarMinLZ {
		t.Fatalf("GoalBalanced strict_fsync fast MinLZ on comparable-ratio BSON expected v7 BSON-columnar MinLZ, got ver=%d counters=%+v", ver, fastC)
	}
	if decoded, err := DecodeCollectionInsertBatchByIDPayload(fastOut); err != nil || len(decoded.Documents) != len(noisyDocs) {
		t.Fatalf("DecodeCollectionInsertBatchByIDPayload(v7): n=%d err=%v", len(decoded.Documents), err)
	}

	// Non-ZSTD policies (Relaxed, NoFsync, WriteSpeed, ReadLatency, FastestPreferSpeed)
	// must NEVER emit v6 ZSTD even on uniform BSON where ZSTD is 2.2x smaller.
	for _, tc := range []struct {
		name   string
		intent compresspolicy.Intent
	}{
		{"relaxed", compresspolicy.Intent{Goal: compresspolicy.GoalStorageDense, Tier: compresspolicy.TierGen0CommandWAL, Durability: compresspolicy.DurabilityRelaxed}},
		{"no_fsync", compresspolicy.Intent{Goal: compresspolicy.GoalStorageDense, Tier: compresspolicy.TierGen0CommandWAL, Durability: compresspolicy.DurabilityNoFsync}},
		{"write_speed", compresspolicy.Intent{Goal: compresspolicy.GoalWriteSpeed, Tier: compresspolicy.TierGen0CommandWAL, Durability: compresspolicy.DurabilityStrictFsync}},
		{"read_latency", compresspolicy.Intent{Goal: compresspolicy.GoalReadLatency, Tier: compresspolicy.TierGen0CommandWAL, Durability: compresspolicy.DurabilityStrictFsync}},
		{"fastest_profile", compresspolicy.Intent{BalanceProfile: compresspolicy.BalanceFastestPreferSpeed, Tier: compresspolicy.TierGen0CommandWAL, Durability: compresspolicy.DurabilityStrictFsync}},
	} {
		out, c, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, "events", docs, tc.intent)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if ver := binary.LittleEndian.Uint16(out[0:2]); ver != collectionBatchPayloadVersionBSONColumnarMinLZ {
			t.Fatalf("%s: expected v7 BSON-columnar MinLZ, got ver=%d counters=%+v", tc.name, ver, c)
		}
	}
}
