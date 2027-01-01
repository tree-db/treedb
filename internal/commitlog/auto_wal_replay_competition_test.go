package commitlog

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func makeJSONCollectionBatchForWALTest(targetBytes int) []CollectionDocument {
	docs := make([]CollectionDocument, 0, 256)
	total := 0
	for i := 0; total < targetBytes || len(docs) < 2; i++ {
		id := []byte(fmt.Sprintf("doc-%06d", i))
		doc := []byte(fmt.Sprintf(
			`{"_id":"doc-%06d","email":"user%06d@example.com","city":"San Francisco","active":true,"age":%d,"tag":"repeated-schema-field-padding-0123456789abcdef"}`,
			i, i, 20+(i%50),
		))
		docs = append(docs, CollectionDocument{ID: id, Document: doc})
		total += len(id) + len(doc) + 8
	}
	return docs
}

func TestAutoWALReplayCompetition(t *testing.T) {
	// Legal ~64 KiB collection batch (bypasses BSON-columnar) with 50%
	// repeated bytes + 50% incompressible bytes so MinLZ and ZSTD both save
	// ~50% (comparable ratios):
	//   - Fast MinLZ beats slow ZSTD -> MinLZ (v5) wins ResolveCommandWALCompetition.
	//   - Tied encode cost (below) lets ZSTD's better ratio win (v4).
	docs := make([]CollectionDocument, 0, 128)
	sharedBlock := bytes.Repeat([]byte("shared-wal-record-field-0123456789abcdef"), 6)
	for i := 0; i < 128; i++ {
		id := []byte(fmt.Sprintf("doc-%06d", i))
		doc := make([]byte, 0, len(sharedBlock)+240)
		doc = append(doc, sharedBlock...)
		doc = append(doc, splitMix64Bytes(uint64(i+1), 240)...)
		docs = append(docs, CollectionDocument{ID: id, Document: doc})
	}
	prevHook := testCommandWALEncodeElapsed
	testCommandWALEncodeElapsed = func(codec valuelog.BlockCodec, measured int64) int64 {
		if codec == valuelog.BlockCodecMinLZ {
			return 100
		}
		return 100000
	}
	out, counters, err := EncodeCollectionInsertBatchByIDPayloadWithPolicyAndStatsTo(nil, "items", docs, compresspolicy.GoalBalanced, compresspolicy.DurabilityStrictFsync)
	testCommandWALEncodeElapsed = prevHook
	if err != nil {
		t.Fatalf("EncodeCollectionInsertBatchByIDPayloadWithPolicyAndStatsTo: %v", err)
	}
	if got := binary.LittleEndian.Uint16(out[0:2]); got != collectionBatchPayloadVersionMinLZ {
		t.Fatalf("GoalBalanced strict_fsync 64KiB (fast MinLZ) emitted version=%d, want %d (MinLZ); counters=%+v", got, collectionBatchPayloadVersionMinLZ, counters)
	}
	if counters.RequestedIntent != "balanced" || counters.EffectiveIntent != "wal:balanced" || counters.WinnerCodec != "minlz" || counters.SkipReason != "none" || counters.HoldoffActive {
		t.Fatalf("unexpected GoalBalanced 5-key counters: %+v", counters)
	}
	autoOut, autoCounters, err := EncodeCollectionInsertBatchByIDPayloadWithPolicyAndStatsTo(nil, "items", docs, compresspolicy.GoalAuto, compresspolicy.DurabilityStrictFsync)
	if err != nil {
		t.Fatalf("EncodeCollectionInsertBatchByIDPayloadWithPolicyAndStatsTo(auto): %v", err)
	}
	if got := binary.LittleEndian.Uint16(autoOut[0:2]); got != collectionBatchPayloadVersionMinLZ {
		t.Fatalf("GoalAuto strict_fsync 64KiB emitted version=%d, want %d (MinLZ); counters=%+v", got, collectionBatchPayloadVersionMinLZ, autoCounters)
	}
	if autoCounters.RequestedIntent != "auto" || autoCounters.EffectiveIntent != "auto" || autoCounters.WinnerCodec != "minlz" || autoCounters.SkipReason != "none" || autoCounters.HoldoffActive {
		t.Fatalf("unexpected GoalAuto 5-key counters: %+v", autoCounters)
	}
	decoded, err := DecodeCollectionInsertBatchByIDPayload(out)
	if err != nil {
		t.Fatalf("DecodeCollectionInsertBatchByIDPayload: %v", err)
	}
	if decoded.Collection != "items" || len(decoded.Documents) != len(docs) {
		t.Fatalf("decoded mismatch: col=%q n=%d want %d", decoded.Collection, len(decoded.Documents), len(docs))
	}
	for i := range docs {
		if !bytes.Equal(decoded.Documents[i].ID, docs[i].ID) || !bytes.Equal(decoded.Documents[i].Document, docs[i].Document) {
			t.Fatalf("doc %d mismatch after replay decode", i)
		}
	}

	// GoalStorageDense under strict fsync retains ZSTD (CompeteMinLZFirst=false).
	denseOut, err := EncodeCollectionInsertBatchByIDPayloadWithPolicyTo(nil, "items", docs, compresspolicy.GoalStorageDense, compresspolicy.DurabilityStrictFsync)
	if err != nil {
		t.Fatalf("EncodeCollectionInsertBatchByIDPayloadWithPolicyTo(dense): %v", err)
	}
	if got := binary.LittleEndian.Uint16(denseOut[0:2]); got != collectionBatchPayloadVersionZstd {
		t.Fatalf("GoalStorageDense strict_fsync 64KiB JSON emitted version=%d, want %d (ZSTD)", got, collectionBatchPayloadVersionZstd)
	}

	// Relaxed and no-fsync modes must NEVER emit ZSTD.
	for _, dur := range []compresspolicy.DurabilitySensitivity{compresspolicy.DurabilityRelaxed, compresspolicy.DurabilityNoFsync} {
		relOut, err := EncodeCollectionInsertBatchByIDPayloadWithPolicyTo(nil, "items", docs, compresspolicy.GoalStorageDense, dur)
		if err != nil {
			t.Fatalf("encode(dur=%s): %v", dur, err)
		}
		if got := binary.LittleEndian.Uint16(relOut[0:2]); got != collectionBatchPayloadVersionMinLZ {
			t.Fatalf("dur=%s emitted version=%d, want %d (MinLZ, never ZSTD)", dur, got, collectionBatchPayloadVersionMinLZ)
		}
	}

	// Raw KV payload may emit ZSTD v7 under GoalStorageDense + strict fsync,
	// and never emits ZSTD under relaxed/no-fsync or write_speed/read_latency.
	var rb RawKVBatchPayloadBuilder
	_ = rb.ResetWithHint(64, 64<<10)
	compVal := bytes.Repeat([]byte("raw-kv-replay-safe-payload-0123456789abcdef"), 24)
	for i := 0; i < 64; i++ {
		if _, _, err := rb.AppendSet([]byte(fmt.Sprintf("rk-%06d", i)), compVal); err != nil {
			t.Fatalf("AppendSet: %v", err)
		}
	}
	rawKV := append([]byte(nil), rb.Payload()...)
	rawOut, compressed, rawDec := CompressRawKVBatchPayloadWithDecision(nil, rawKV, compresspolicy.GoalStorageDense, compresspolicy.DurabilityStrictFsync, true)
	if !compressed {
		t.Fatalf("expected raw KV compressible payload to compress")
	}
	if ver := binary.LittleEndian.Uint16(rawOut[0:2]); ver != rawKVBatchPayloadVersionZstd && ver != rawKVBatchPayloadVersionMinLZ && ver != rawKVBatchPayloadVersionS2 {
		t.Fatalf("raw KV emitted unexpected version=%d", ver)
	}
	if rawDec.Counters.WinnerCodec != "zstd" && rawDec.Counters.WinnerCodec != "minlz" && rawDec.Counters.WinnerCodec != "s2" {
		t.Fatalf("unexpected raw KV counters: %+v", rawDec.Counters)
	}
	if ops, err := DecodeRawKVBatchPayload(rawOut); err != nil || len(ops) != 64 {
		t.Fatalf("DecodeRawKVBatchPayload: ops=%d err=%v", len(ops), err)
	}
	rawRelOut, relCompressed, _ := CompressRawKVBatchPayloadWithDecision(nil, rawKV, compresspolicy.GoalStorageDense, compresspolicy.DurabilityRelaxed, true)
	if !relCompressed || binary.LittleEndian.Uint16(rawRelOut[0:2]) == rawKVBatchPayloadVersionZstd {
		t.Fatalf("relaxed raw KV emitted ZSTD or failed to compress: compressed=%t ver=%d", relCompressed, binary.LittleEndian.Uint16(rawRelOut[0:2]))
	}

	// Threshold-adjacent raw KV payload below rawKVBatchCompressMinBytes stays raw.
	tinyRaw := make([]byte, rawKVBatchCompressMinBytes-1)
	if tOut, tComp, tDec := CompressRawKVBatchPayloadWithDecision(nil, tinyRaw, compresspolicy.GoalAuto, compresspolicy.DurabilityStrictFsync, true); tComp || len(tOut) != len(tinyRaw) || tDec.Counters.SkipReason != "below_min_size" {
		t.Fatalf("below_min_size raw KV: comp=%t len=%d dec=%+v", tComp, len(tOut), tDec)
	}

	// Threshold-adjacent incompressible noise bypasses to raw cleanly.
	var noiseB RawKVBatchPayloadBuilder
	_ = noiseB.ResetWithHint(64, 64*5000)
	for i := 0; i < 64; i++ {
		if _, _, err := noiseB.AppendSet([]byte(fmt.Sprintf("n-%06d", i)), splitMix64Bytes(uint64(i+900), 5000)); err != nil {
			t.Fatalf("AppendSet(noise): %v", err)
		}
	}
	noiseRaw := append([]byte(nil), noiseB.Payload()...)
	if nOut, nComp := CompressRawKVBatchPayloadWithRetention(nil, noiseRaw, compresspolicy.GoalAuto, compresspolicy.DurabilityStrictFsync, true); nComp || len(nOut) != len(noiseRaw) {
		t.Fatalf("incompressible noise compressed=%t len=%d want false/%d", nComp, len(nOut), len(noiseRaw))
	}

	// BSON batch competes BSON-columnar v6 (ZSTD) vs v7 (MinLZ) under GoalAuto + strict fsync
	// (no CompeteMinLZFirst short-circuit) and decodes identically.
	bsonDocs := make([]CollectionDocument, 128)
	for i := range bsonDocs {
		docBytes, err := bson.Marshal(bson.D{
			{Key: "tenant", Value: "tenant-alpha"},
			{Key: "kind", Value: "event"},
			{Key: "seq", Value: int64(i)},
			{Key: "note", Value: fmt.Sprintf("bson-replay-payload-repeated-prefix-%06d", i)},
		})
		if err != nil {
			t.Fatal(err)
		}
		bsonDocs[i] = CollectionDocument{ID: []byte(fmt.Sprintf("b-%06d", i)), Document: docBytes}
	}
	bsonOut, err := EncodeCollectionInsertBatchByIDPayloadWithPolicyTo(nil, "events", bsonDocs, compresspolicy.GoalAuto, compresspolicy.DurabilityStrictFsync)
	if err != nil {
		t.Fatal(err)
	}
	if ver := binary.LittleEndian.Uint16(bsonOut[0:2]); ver != collectionBatchPayloadVersionBSONColumnarZstd && ver != collectionBatchPayloadVersionBSONColumnarMinLZ {
		t.Fatalf("BSON GoalAuto strict_fsync emitted version=%d, want %d or %d (BSON-columnar)", ver, collectionBatchPayloadVersionBSONColumnarZstd, collectionBatchPayloadVersionBSONColumnarMinLZ)
	}
	if decodedBSON, err := DecodeCollectionInsertBatchByIDPayload(bsonOut); err != nil || len(decodedBSON.Documents) != len(bsonDocs) {
		t.Fatalf("DecodeCollectionInsertBatchByIDPayload(bson): err=%v len=%d", err, len(decodedBSON.Documents))
	}

	// Malformed compressed frame fails closed on decode.
	if len(out) > 4 {
		corrupt := append([]byte(nil), out...)
		corrupt[len(corrupt)-1] ^= 0xff
		// Corrupting the header length field reliably fails decoding even for non-CRC MinLZ streams.
		binary.LittleEndian.PutUint32(corrupt[2:6], 0)
		if _, err := DecodeCollectionInsertBatchByIDPayload(corrupt); err == nil {
			t.Fatalf("expected malformed collection batch payload to fail decode")
		}
	}
}

func TestAutoWALReplayCompetition_ZSTDWinsAndNoDoubleRawCopy(t *testing.T) {
	docs := makeJSONCollectionBatchForWALTest(64 << 10)

	// 1) When both MinLZ and ZSTD qualify under explicit GoalBalanced + strict
	//    fsync and encode latency is tied, ZSTD's better ratio wins
	//    ResolveCommandWALCompetition. Under GoalAuto (<= 8 MiB), MinLZ wins (#2487).
	prevHook := testCommandWALEncodeElapsed
	testCommandWALEncodeElapsed = func(codec valuelog.BlockCodec, measured int64) int64 {
		return 1000
	}
	t.Cleanup(func() { testCommandWALEncodeElapsed = prevHook })

	out, counters, err := EncodeCollectionInsertBatchByIDPayloadWithPolicyAndStatsTo(
		nil, "items", docs, compresspolicy.GoalBalanced, compresspolicy.DurabilityStrictFsync,
	)
	if err != nil {
		t.Fatalf("EncodeCollectionInsertBatchByIDPayloadWithPolicyAndStatsTo: %v", err)
	}
	if got := binary.LittleEndian.Uint16(out[0:2]); got != collectionBatchPayloadVersionZstd {
		t.Fatalf("expected ZSTD to win ResolveCommandWALCompetition when encode cost is tied, got version=%d counters=%+v", got, counters)
	}
	if counters.WinnerCodec != "zstd" || counters.SkipReason != "none" {
		t.Fatalf("unexpected ZSTD winner counters: %+v", counters)
	}
	if decoded, err := DecodeCollectionInsertBatchByIDPayload(out); err != nil || len(decoded.Documents) != len(docs) {
		t.Fatalf("DecodeCollectionInsertBatchByIDPayload(zstd): err=%v n=%d", err, len(decoded.Documents))
	}

	// 2) Verify CommandWALDecisionStats accumulates bounded counts cleanly.
	var stats CommandWALDecisionStats
	stats.Record(counters)
	stats.Record(compresspolicy.BoundedDecisionCounters{
		RequestedIntent: "auto",
		EffectiveIntent: "wal:balanced",
		WinnerCodec:     "minlz",
		SkipReason:      "none",
	})
	stats.Record(compresspolicy.BoundedDecisionCounters{
		RequestedIntent: "write_speed",
		EffectiveIntent: "wal:throughput_hot",
		WinnerCodec:     "raw",
		SkipReason:      "below_min_size",
	})
	stats.Record(compresspolicy.BoundedDecisionCounters{
		RequestedIntent: "off",
		EffectiveIntent: "off",
		WinnerCodec:     "raw",
		SkipReason:      "goal_off",
	})
	snap := stats.Snapshot()
	if snap.Total != 4 || snap.WinnerZSTD != 1 || snap.WinnerMinLZ != 1 || snap.WinnerRaw != 2 ||
		snap.SkipBelowMinSize != 1 || snap.SkipGoalOff != 1 ||
		snap.RequestedAuto != 1 || snap.RequestedBalanced != 1 || snap.RequestedWriteSpd != 1 || snap.RequestedOff != 1 ||
		snap.EffectiveBalanced != 2 || snap.EffectiveHot != 1 || snap.EffectiveOff != 1 {
		t.Fatalf("unexpected CommandWALDecisionStats snapshot: %+v", snap)
	}

	// 3) Verify tryEncodeCollectionInsertBatchMinLZTo returns ok=false without
	//    copying raw bytes into dst when compression fails the savings gate.
	noise := splitMix64Bytes(77, 32<<10)
	dst := make([]byte, len(noise)+64)
	if gotOut, _, ok := tryEncodeCollectionInsertBatchMinLZTo(dst, noise, len(noise), commitLogMinLZEncodeLevel(len(noise))); ok || gotOut != nil {
		t.Fatalf("expected (nil, 0, false) for incompressible MinLZ attempt, got ok=%t len=%d", ok, len(gotOut))
	}
	for i := 0; i < collectionBatchS2HeaderSize; i++ {
		if dst[i] != 0 {
			t.Fatalf("expected header bytes untouched on MinLZ miss (found non-zero byte at %d)", i)
		}
	}
	if bytes.Equal(dst[collectionBatchS2HeaderSize:collectionBatchS2HeaderSize+64], noise[:64]) {
		t.Fatalf("expected raw payload NOT copied into dst on MinLZ miss")
	}
}
