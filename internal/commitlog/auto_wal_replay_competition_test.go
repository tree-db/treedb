package commitlog

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/internal/compresspolicy"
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
	// Legal ~64 KiB JSON collection batch (bypasses BSON-columnar) under
	// strict fsync + GoalAuto must prefer MinLZ over ZSTD when MinLZ meets the
	// savings gate, and decode identically across replay.
	docs := makeJSONCollectionBatchForWALTest(64 << 10)
	out, counters, err := EncodeCollectionInsertBatchByIDPayloadWithPolicyAndStatsTo(nil, "items", docs, compresspolicy.GoalAuto, compresspolicy.DurabilityStrictFsync)
	if err != nil {
		t.Fatalf("EncodeCollectionInsertBatchByIDPayloadWithPolicyAndStatsTo: %v", err)
	}
	if got := binary.LittleEndian.Uint16(out[0:2]); got != collectionBatchPayloadVersionMinLZ {
		t.Fatalf("GoalAuto strict_fsync 64KiB JSON emitted version=%d, want %d (MinLZ)", got, collectionBatchPayloadVersionMinLZ)
	}
	if counters.RequestedIntent != "auto" || counters.EffectiveIntent != "auto" || counters.WinnerCodec != "minlz" || counters.SkipReason != "none" || counters.HoldoffActive {
		t.Fatalf("unexpected GoalAuto 5-key counters: %+v", counters)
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

	// Raw KV payload must NEVER emit a ZSTD tag even under GoalStorageDense + strict fsync.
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
	if ver := binary.LittleEndian.Uint16(rawOut[0:2]); ver != rawKVBatchPayloadVersionMinLZ && ver != rawKVBatchPayloadVersionS2 {
		t.Fatalf("raw KV emitted unexpected version=%d (must be MinLZ or S2, never ZSTD)", ver)
	}
	if rawDec.Counters.WinnerCodec != "minlz" && rawDec.Counters.WinnerCodec != "s2" {
		t.Fatalf("unexpected raw KV counters: %+v", rawDec.Counters)
	}
	if ops, err := DecodeRawKVBatchPayload(rawOut); err != nil || len(ops) != 64 {
		t.Fatalf("DecodeRawKVBatchPayload: ops=%d err=%v", len(ops), err)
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

	// BSON batch stays on BSON-columnar MinLZ under GoalAuto + strict fsync and decodes identically.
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
	if ver := binary.LittleEndian.Uint16(bsonOut[0:2]); ver != collectionBatchPayloadVersionBSONColumnarMinLZ {
		t.Fatalf("BSON GoalAuto strict_fsync emitted version=%d, want %d (BSON-columnar MinLZ)", ver, collectionBatchPayloadVersionBSONColumnarMinLZ)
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
