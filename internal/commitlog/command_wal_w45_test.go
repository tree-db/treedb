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

func makeBSONCollectionDocsForW45Test(n int) []CollectionDocument {
	docs := make([]CollectionDocument, n)
	for i := range docs {
		docBytes, err := bson.Marshal(bson.D{
			{Key: "tenant", Value: "tenant-w45-01"},
			{Key: "status", Value: "active-status"},
			{Key: "region", Value: "us-west-2"},
			{Key: "seq", Value: int64(i)},
			{Key: "note", Value: fmt.Sprintf("w45-bson-columnar-objective-limits-prefix-%06d-payload", i)},
		})
		if err != nil {
			panic(err)
		}
		docs[i] = CollectionDocument{ID: []byte(fmt.Sprintf("w45-%06d", i)), Document: docBytes}
	}
	return docs
}

func makeRawKVBatchCompressibleForW45Test(n int) []byte {
	var b RawKVBatchPayloadBuilder
	_ = b.ResetWithHint(n, 64<<10)
	for i := 0; i < n; i++ {
		val := []byte(fmt.Sprintf(
			`{"_id":"w45-%06d","email":"user%06d@example.com","city":"San Francisco","active":true,"age":%d,"tag":"repeated-w45-field-padding-0123456789abcdef"}`,
			i, i, 20+(i%50),
		))
		if _, _, err := b.AppendSet([]byte(fmt.Sprintf("w45-%06d", i)), val); err != nil {
			panic(err)
		}
	}
	return append([]byte(nil), b.Payload()...)
}

func TestCommandWAL_GoalAutoExplicitZSTDPinPreserved(t *testing.T) {
	resetCommandWALCodecCacheForTest()
	t.Cleanup(resetCommandWALCodecCacheForTest)

	// Pin nominal encode elapsed so -race CI scheduling jitter cannot make ZSTD
	// appear slower than expectations.
	prevHook := testCommandWALEncodeElapsed
	t.Cleanup(func() { testCommandWALEncodeElapsed = prevHook })
	testCommandWALEncodeElapsed = func(codec valuelog.BlockCodec, measured int64) int64 {
		return 1000
	}

	jsonDocs := makeJSONCollectionBatchForWALTest(64 << 10)
	bsonDocs := makeBSONCollectionDocsForW45Test(256)
	rawKV := makeRawKVBatchCompressibleForW45Test(256)

	pins := []struct {
		name     string
		override compresspolicy.ExplicitOverride
	}{
		{
			name:     "mode_block_zstd",
			override: compresspolicy.ExplicitOverride{HasMode: true, Mode: compresspolicy.ModeBlock, HasBlockCodec: true, BlockCodec: valuelog.BlockCodecZSTD},
		},
		{
			name:     "default_mode_zstd",
			override: compresspolicy.ExplicitOverride{HasBlockCodec: true, BlockCodec: valuelog.BlockCodecZSTD},
		},
	}

	for _, pin := range pins {
		t.Run(pin.name, func(t *testing.T) {
			strictIntent := compresspolicy.Intent{
				Goal:       compresspolicy.GoalAuto,
				Tier:       compresspolicy.TierGen0CommandWAL,
				Durability: compresspolicy.DurabilityStrictFsync,
				Override:   pin.override,
			}

			// Flat collection <= 8 MiB emits ZSTD v4.
			flatOut, flatC, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, "w45_flat", jsonDocs, strictIntent)
			if err != nil {
				t.Fatalf("flat encode: %v", err)
			}
			if got := binary.LittleEndian.Uint16(flatOut[0:2]); got != collectionBatchPayloadVersionZstd {
				t.Fatalf("flat pinned version=%d want %d (ZSTD v4); counters=%+v", got, collectionBatchPayloadVersionZstd, flatC)
			}

			// BSON-columnar <= 8 MiB emits ZSTD v6.
			bsonOut, bsonC, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, "w45_bson", bsonDocs, strictIntent)
			if err != nil {
				t.Fatalf("bson encode: %v", err)
			}
			if got := binary.LittleEndian.Uint16(bsonOut[0:2]); got != collectionBatchPayloadVersionBSONColumnarZstd {
				t.Fatalf("bson pinned version=%d want %d (BSON-columnar ZSTD v6); counters=%+v", got, collectionBatchPayloadVersionBSONColumnarZstd, bsonC)
			}

			// RawKV <= 8 MiB emits ZSTD v7.
			kvOut, kvComp, kvDec := CompressRawKVBatchPayloadWithIntent(nil, rawKV, strictIntent, true)
			if !kvComp || binary.LittleEndian.Uint16(kvOut[0:2]) != rawKVBatchPayloadVersionZstd {
				t.Fatalf("rawkv pinned comp=%t ver=%d want %d (ZSTD v7); dec=%+v", kvComp, binary.LittleEndian.Uint16(kvOut[0:2]), rawKVBatchPayloadVersionZstd, kvDec)
			}

			// Under non-strict durability, ZSTD pin must return raw (never emit excluded MinLZ).
			relaxedIntent := strictIntent
			relaxedIntent.Durability = compresspolicy.DurabilityRelaxed

			relFlat, relFlatC, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, "w45_flat_rel", jsonDocs, relaxedIntent)
			if err != nil {
				t.Fatalf("relaxed flat encode: %v", err)
			}
			if got := binary.LittleEndian.Uint16(relFlat[0:2]); got != collectionBatchPayloadVersionRaw || relFlatC.WinnerCodec != "raw" {
				t.Fatalf("relaxed pinned flat ver=%d counters=%+v want raw", got, relFlatC)
			}

			relKV, relKVComp, relKVDec := CompressRawKVBatchPayloadWithIntent(nil, rawKV, relaxedIntent, true)
			if relKVComp || !bytes.Equal(relKV, rawKV) || relKVDec.Counters.WinnerCodec != "raw" {
				t.Fatalf("relaxed pinned rawkv comp=%t dec=%+v want raw", relKVComp, relKVDec)
			}
		})
	}

	// GoalAuto + HasBlockCodec (without HasMode) must bypass commandWALCodecCache.
	if canUseCommandWALCodecCache(compresspolicy.Intent{
		Goal:       compresspolicy.GoalAuto,
		Tier:       compresspolicy.TierGen0CommandWAL,
		Durability: compresspolicy.DurabilityStrictFsync,
		Override:   compresspolicy.ExplicitOverride{HasBlockCodec: true, BlockCodec: valuelog.BlockCodecZSTD},
	}) {
		t.Fatalf("expected HasBlockCodec override to bypass commandWALCodecCache")
	}
}

func TestCommandWAL_GoalAutoHonorsObjectiveLimitsWithoutZSTD(t *testing.T) {
	resetCommandWALCodecCacheForTest()
	t.Cleanup(resetCommandWALCodecCacheForTest)

	prevHook := testCommandWALEncodeElapsed
	t.Cleanup(func() { testCommandWALEncodeElapsed = prevHook })

	jsonDocs := makeJSONCollectionBatchForWALTest(64 << 10)
	bsonDocs := makeBSONCollectionDocsForW45Test(256)
	rawKV := makeRawKVBatchCompressibleForW45Test(256)

	// Make MinLZ encode appear slow (100 ms -> < 1 MB/s) while allowing ZSTD to be
	// instant; if a ZSTD trial ever ran it would win or show up as ZSTD.
	testCommandWALEncodeElapsed = func(codec valuelog.BlockCodec, measured int64) int64 {
		if codec == valuelog.BlockCodecMinLZ {
			return 100_000_000
		}
		return 1
	}

	slowEncIntent := compresspolicy.Intent{
		Goal:       compresspolicy.GoalAuto,
		Tier:       compresspolicy.TierGen0CommandWAL,
		Durability: compresspolicy.DurabilityStrictFsync,
		ObjectiveOverrides: compresspolicy.BalanceObjectiveOverrides{
			MinEncodeMBps: 500,
		},
	}

	// 1. Flat collection: MinEncodeMBps rejects MinLZ and falls back to raw (never ZSTD).
	flatOut, flatC, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, "w45_obj_flat", jsonDocs, slowEncIntent)
	if err != nil {
		t.Fatalf("flat slow encode: %v", err)
	}
	if got := binary.LittleEndian.Uint16(flatOut[0:2]); got != collectionBatchPayloadVersionRaw || flatC.WinnerCodec != "raw" {
		t.Fatalf("flat MinEncodeMBps ver=%d counters=%+v want raw", got, flatC)
	}

	// 2. BSON-columnar: MinEncodeMBps rejects BSON-columnar MinLZ and flat MinLZ -> raw (never ZSTD).
	bsonOut, bsonC, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, "w45_obj_bson", bsonDocs, slowEncIntent)
	if err != nil {
		t.Fatalf("bson slow encode: %v", err)
	}
	if got := binary.LittleEndian.Uint16(bsonOut[0:2]); got != collectionBatchPayloadVersionRaw || bsonC.WinnerCodec != "raw" {
		t.Fatalf("bson MinEncodeMBps ver=%d counters=%+v want raw", got, bsonC)
	}

	// 3. RawKV: MinEncodeMBps rejects MinLZ -> raw (never ZSTD).
	kvOut, kvComp, kvDec := CompressRawKVBatchPayloadWithIntent(nil, rawKV, slowEncIntent, true)
	if kvComp || !bytes.Equal(kvOut, rawKV) || kvDec.Counters.WinnerCodec != "raw" {
		t.Fatalf("rawkv MinEncodeMBps comp=%t dec=%+v want raw", kvComp, kvDec)
	}

	// MaxDecodeNsPerByte rejects MinLZ across all three paths (never ZSTD).
	testCommandWALEncodeElapsed = func(codec valuelog.BlockCodec, measured int64) int64 {
		return 100
	}
	tightDecIntent := compresspolicy.Intent{
		Goal:       compresspolicy.GoalAuto,
		Tier:       compresspolicy.TierGen0CommandWAL,
		Durability: compresspolicy.DurabilityStrictFsync,
		ObjectiveOverrides: compresspolicy.BalanceObjectiveOverrides{
			MaxDecodeNsPerByte: 0.001,
		},
	}

	flatDecOut, flatDecC, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, "w45_dec_flat", jsonDocs, tightDecIntent)
	if err != nil {
		t.Fatalf("flat tight decode: %v", err)
	}
	if got := binary.LittleEndian.Uint16(flatDecOut[0:2]); got != collectionBatchPayloadVersionRaw || flatDecC.WinnerCodec != "raw" {
		t.Fatalf("flat MaxDecodeNsPerByte ver=%d counters=%+v want raw", got, flatDecC)
	}

	bsonDecOut, bsonDecC, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, "w45_dec_bson", bsonDocs, tightDecIntent)
	if err != nil {
		t.Fatalf("bson tight decode: %v", err)
	}
	if got := binary.LittleEndian.Uint16(bsonDecOut[0:2]); got != collectionBatchPayloadVersionRaw || bsonDecC.WinnerCodec != "raw" {
		t.Fatalf("bson MaxDecodeNsPerByte ver=%d counters=%+v want raw", got, bsonDecC)
	}

	kvDecOut, kvDecComp, kvDecRes := CompressRawKVBatchPayloadWithIntent(nil, rawKV, tightDecIntent, true)
	if kvDecComp || !bytes.Equal(kvDecOut, rawKV) || kvDecRes.Counters.WinnerCodec != "raw" {
		t.Fatalf("rawkv MaxDecodeNsPerByte comp=%t dec=%+v want raw", kvDecComp, kvDecRes)
	}

	// Permissive objective limits accept MinLZ on all three paths (still never ZSTD).
	permissiveIntent := compresspolicy.Intent{
		Goal:       compresspolicy.GoalAuto,
		Tier:       compresspolicy.TierGen0CommandWAL,
		Durability: compresspolicy.DurabilityStrictFsync,
		ObjectiveOverrides: compresspolicy.BalanceObjectiveOverrides{
			MinEncodeMBps:      1.0,
			MaxDecodeNsPerByte: 100.0,
		},
	}

	flatOK, flatOKC, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, "w45_ok_flat", jsonDocs, permissiveIntent)
	if err != nil {
		t.Fatalf("flat permissive: %v", err)
	}
	if got := binary.LittleEndian.Uint16(flatOK[0:2]); got != collectionBatchPayloadVersionMinLZ || flatOKC.WinnerCodec != "minlz" {
		t.Fatalf("flat permissive ver=%d counters=%+v want MinLZ v5", got, flatOKC)
	}

	bsonOK, bsonOKC, err := EncodeCollectionInsertBatchByIDPayloadWithIntentAndStatsTo(nil, "w45_ok_bson", bsonDocs, permissiveIntent)
	if err != nil {
		t.Fatalf("bson permissive: %v", err)
	}
	if got := binary.LittleEndian.Uint16(bsonOK[0:2]); got != collectionBatchPayloadVersionBSONColumnarMinLZ || bsonOKC.WinnerCodec != "bson_columnar_minlz" {
		t.Fatalf("bson permissive ver=%d counters=%+v want BSON-columnar MinLZ v7", got, bsonOKC)
	}

	kvOK, kvOKComp, kvOKDec := CompressRawKVBatchPayloadWithIntent(nil, rawKV, permissiveIntent, true)
	if !kvOKComp || binary.LittleEndian.Uint16(kvOK[0:2]) != rawKVBatchPayloadVersionMinLZ || kvOKDec.Counters.WinnerCodec != "minlz" {
		t.Fatalf("rawkv permissive comp=%t ver=%d dec=%+v want MinLZ v5", kvOKComp, binary.LittleEndian.Uint16(kvOK[0:2]), kvOKDec)
	}
}
