package commitlog

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/internal/compresspolicy"
)

func splitMix64Bytes(seed uint64, n int) []byte {
	out := make([]byte, n)
	x := seed
	for i := 0; i < n; i += 8 {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z = z ^ (z >> 31)
		rem := n - i
		if rem >= 8 {
			binary.LittleEndian.PutUint64(out[i:i+8], z)
		} else {
			var tmp [8]byte
			binary.LittleEndian.PutUint64(tmp[:], z)
			copy(out[i:], tmp[:rem])
		}
	}
	return out
}

func TestCompressRawKVBatchPayloadWithPolicyTo(t *testing.T) {
	var b RawKVBatchPayloadBuilder
	_ = b.ResetWithHint(64, 64*1024)
	compVal := bytes.Repeat([]byte("repeated-raw-kv-command-wal-payload-segment-0123456789abcdef"), 16)
	for i := 0; i < 64; i++ {
		if _, _, err := b.AppendSet([]byte(fmt.Sprintf("k%06d", i)), compVal); err != nil {
			t.Fatalf("AppendSet: %v", err)
		}
	}
	raw := append([]byte(nil), b.Payload()...)

	// GoalOff must skip compression completely and return raw unchanged.
	if out, ok := CompressRawKVBatchPayloadWithPolicyTo(nil, raw, compresspolicy.GoalOff, compresspolicy.DurabilityStrictFsync); ok || !bytes.Equal(out, raw) {
		t.Fatalf("GoalOff expected uncompressed raw, got compressed=%t len=%d (raw=%d)", ok, len(out), len(raw))
	}

	// GoalBalanced / GoalWriteSpeed must compress compressible payloads with MinLZ.
	for _, tc := range []struct {
		goal compresspolicy.CompressionGoal
		dur  compresspolicy.DurabilitySensitivity
	}{
		{compresspolicy.GoalBalanced, compresspolicy.DurabilityStrictFsync},
		{compresspolicy.GoalWriteSpeed, compresspolicy.DurabilityRelaxed},
		{compresspolicy.GoalReadLatency, compresspolicy.DurabilityNoFsync},
	} {
		out, ok := CompressRawKVBatchPayloadWithPolicyTo(nil, raw, tc.goal, tc.dur)
		if !ok || len(out) >= len(raw) {
			t.Fatalf("goal=%s dur=%s expected compression, got ok=%t len=%d raw=%d", tc.goal, tc.dur, ok, len(out), len(raw))
		}
		if ver := binary.LittleEndian.Uint16(out[0:2]); ver != rawKVBatchPayloadVersionMinLZ {
			t.Fatalf("goal=%s dur=%s version=%d want %d (MinLZ)", tc.goal, tc.dur, ver, rawKVBatchPayloadVersionMinLZ)
		}
		ops, err := DecodeRawKVBatchPayload(out)
		if err != nil || len(ops) != 64 {
			t.Fatalf("DecodeRawKVBatchPayload(goal=%s): ops=%d err=%v", tc.goal, len(ops), err)
		}
	}

	// Large incompressible SplitMix64 batch (>= 256 KiB probe window) must bypass cleanly.
	var incompB RawKVBatchPayloadBuilder
	_ = incompB.ResetWithHint(64, 64*5000)
	for i := 0; i < 64; i++ {
		if _, _, err := incompB.AppendSet([]byte(fmt.Sprintf("r%06d", i)), splitMix64Bytes(uint64(i+1), 5000)); err != nil {
			t.Fatalf("AppendSet(incomp): %v", err)
		}
	}
	incompRaw := append([]byte(nil), incompB.Payload()...)
	if out, ok := CompressRawKVBatchPayloadWithPolicyTo(nil, incompRaw, compresspolicy.GoalBalanced, compresspolicy.DurabilityStrictFsync); ok || len(out) != len(incompRaw) {
		t.Fatalf("incompressible SplitMix64 expected raw bypass, got compressed=%t len=%d raw=%d", ok, len(out), len(incompRaw))
	}
}

func TestEncodeCollectionInsertBatchByIDPayloadWithPolicyTo(t *testing.T) {
	jsonDocs := make([]CollectionDocument, 256)
	for i := range jsonDocs {
		jsonDocs[i] = CollectionDocument{
			ID: []byte(fmt.Sprintf("doc-%06d", i)),
			Document: []byte(fmt.Sprintf(
				`{"_id":"doc-%06d","email":"user%06d@example.com","city":"San Francisco","active":true,"age":%d,"tag":"repeated-schema-field-padding-0123456789abcdef"}`,
				i, i, 20+(i%50),
			)),
		}
	}

	bsonDocs := make([]CollectionDocument, 256)
	for i := range bsonDocs {
		docBytes, err := bson.Marshal(bson.D{
			{Key: "tenant", Value: "tenant-alpha-01"},
			{Key: "status", Value: "active-status"},
			{Key: "region", Value: "us-west-2"},
			{Key: "seq", Value: int64(i)},
			{Key: "note", Value: fmt.Sprintf("order-payload-repeated-prefix-%06d", i)},
		})
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		bsonDocs[i] = CollectionDocument{
			ID:       []byte(fmt.Sprintf("ord-%06d", i)),
			Document: docBytes,
		}
	}

	cases := []struct {
		name        string
		docs        []CollectionDocument
		goal        compresspolicy.CompressionGoal
		durability  compresspolicy.DurabilitySensitivity
		wantVersion uint16
	}{
		{
			name:        "json_goal_off_raw",
			docs:        jsonDocs,
			goal:        compresspolicy.GoalOff,
			durability:  compresspolicy.DurabilityStrictFsync,
			wantVersion: collectionBatchPayloadVersionRaw,
		},
		{
			name:        "json_relaxed_uses_minlz_never_zstd",
			docs:        jsonDocs,
			goal:        compresspolicy.GoalBalanced,
			durability:  compresspolicy.DurabilityRelaxed,
			wantVersion: collectionBatchPayloadVersionMinLZ,
		},
		{
			name:        "json_no_fsync_uses_minlz_never_zstd",
			docs:        jsonDocs,
			goal:        compresspolicy.GoalStorageDense,
			durability:  compresspolicy.DurabilityNoFsync,
			wantVersion: collectionBatchPayloadVersionMinLZ,
		},
		{
			name:        "json_write_speed_strict_fsync_uses_minlz",
			docs:        jsonDocs,
			goal:        compresspolicy.GoalWriteSpeed,
			durability:  compresspolicy.DurabilityStrictFsync,
			wantVersion: collectionBatchPayloadVersionMinLZ,
		},
		{
			name:        "json_read_latency_strict_fsync_uses_minlz",
			docs:        jsonDocs,
			goal:        compresspolicy.GoalReadLatency,
			durability:  compresspolicy.DurabilityStrictFsync,
			wantVersion: collectionBatchPayloadVersionMinLZ,
		},
		{
			name:        "json_strict_fsync_balanced_prefers_minlz",
			docs:        jsonDocs,
			goal:        compresspolicy.GoalBalanced,
			durability:  compresspolicy.DurabilityStrictFsync,
			wantVersion: collectionBatchPayloadVersionMinLZ,
		},
		{
			name:        "bson_goal_off_raw",
			docs:        bsonDocs,
			goal:        compresspolicy.GoalOff,
			durability:  compresspolicy.DurabilityStrictFsync,
			wantVersion: collectionBatchPayloadVersionRaw,
		},
		{
			name:        "bson_relaxed_uses_columnar_minlz",
			docs:        bsonDocs,
			goal:        compresspolicy.GoalBalanced,
			durability:  compresspolicy.DurabilityRelaxed,
			wantVersion: collectionBatchPayloadVersionBSONColumnarMinLZ,
		},
		{
			name:        "bson_strict_fsync_balanced_prefers_columnar_minlz",
			docs:        bsonDocs,
			goal:        compresspolicy.GoalBalanced,
			durability:  compresspolicy.DurabilityStrictFsync,
			wantVersion: collectionBatchPayloadVersionBSONColumnarMinLZ,
		},
		{
			name:        "bson_strict_fsync_storage_dense_uses_columnar_zstd",
			docs:        bsonDocs,
			goal:        compresspolicy.GoalStorageDense,
			durability:  compresspolicy.DurabilityStrictFsync,
			wantVersion: collectionBatchPayloadVersionBSONColumnarZstd,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, err := EncodeCollectionInsertBatchByIDPayloadWithPolicyTo(nil, "items", tc.docs, tc.goal, tc.durability)
			if err != nil {
				t.Fatalf("EncodeCollectionInsertBatchByIDPayloadWithPolicyTo: %v", err)
			}
			gotVer := binary.LittleEndian.Uint16(out[0:2])
			if gotVer != tc.wantVersion {
				t.Fatalf("version=%d want %d", gotVer, tc.wantVersion)
			}
			decoded, err := DecodeCollectionInsertBatchByIDPayload(out)
			if err != nil {
				t.Fatalf("DecodeCollectionInsertBatchByIDPayload: %v", err)
			}
			if decoded.Collection != "items" || len(decoded.Documents) != len(tc.docs) {
				t.Fatalf("decoded mismatch: col=%q n=%d", decoded.Collection, len(decoded.Documents))
			}
			for i := range tc.docs {
				if !bytes.Equal(decoded.Documents[i].ID, tc.docs[i].ID) || !bytes.Equal(decoded.Documents[i].Document, tc.docs[i].Document) {
					t.Fatalf("doc %d mismatch after round-trip", i)
				}
			}
		})
	}
}
