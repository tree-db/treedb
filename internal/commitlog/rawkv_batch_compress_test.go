package commitlog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"runtime"
	"testing"

	"github.com/tree-db/compress/s2"
	"github.com/tree-db/minlz"
)

func rawKVWALCompressTestBuildBatch(tb testing.TB, count int, valSize int, withRevisions bool, includeSpecialOps bool, pattern string) ([]RawKVOperation, []byte) {
	tb.Helper()
	tmpl := make([]byte, valSize)
	pat := []byte(`{"key":"value","active":true}`)
	for i := 0; i < len(tmpl); {
		i += copy(tmpl[i:], pat)
	}

	ops := make([]RawKVOperation, 0, count+4)
	for i := 0; i < count; i++ {
		key := make([]byte, 32)
		copy(key, "rawkv:compress:test:key:")
		binary.BigEndian.PutUint64(key[24:32], uint64(i))
		val := make([]byte, valSize)
		switch pattern {
		case "repeat_tail64":
			copy(val, tmpl)
			st := uint64(0x123456789abcdef0) ^ uint64(i+1)*0x9e3779b97f4a7c15
			rawKVCompressBenchFillSplitMix64(val[valSize-64:], &st)
		case "random_incompressible":
			st := uint64(0xfeedfacecafebeef) ^ uint64(i+1)*0x9e3779b97f4a7c15
			rawKVCompressBenchFillSplitMix64(key, &st)
			rawKVCompressBenchFillSplitMix64(val, &st)
		default:
			tb.Fatalf("unknown pattern %q", pattern)
		}
		var rev uint64
		if withRevisions {
			rev = uint64(i + 100)
		}
		ops = append(ops, RawKVOperation{
			Op:       RawKVOpSet,
			Key:      key,
			Value:    val,
			Revision: rev,
		})
	}
	if includeSpecialOps {
		var rev1, rev2, rev3 uint64
		if withRevisions {
			rev1, rev2, rev3 = uint64(count+101), uint64(count+102), uint64(count+103)
		}
		ops = append(ops,
			RawKVOperation{Op: RawKVOpDelete, Key: []byte("rawkv:compress:del:1"), Revision: rev1},
			RawKVOperation{Op: RawKVOpDeleteRange, Key: []byte("rawkv:compress:range:a"), Value: []byte("rawkv:compress:range:z")},
			RawKVOperation{Op: RawKVOpSetRID, Key: []byte("rawkv:compress:rid:1"), RID: 0x0102030405060708, Revision: rev2},
			RawKVOperation{Op: RawKVOpSetRID, Key: []byte("rawkv:compress:rid:2"), RID: 0x1112131415161718, Revision: rev3},
		)
	}
	raw, err := EncodeRawKVBatchPayload(ops)
	if err != nil {
		tb.Fatalf("EncodeRawKVBatchPayload: %v", err)
	}
	return ops, raw
}

func rawKVWALCompressTestMakeWrapped(ver uint16, rawLen uint32, body []byte) []byte {
	out := make([]byte, rawKVBatchCompressedHeaderSize+len(body))
	binary.LittleEndian.PutUint16(out[0:2], ver)
	binary.LittleEndian.PutUint32(out[2:6], rawLen)
	copy(out[rawKVBatchCompressedHeaderSize:], body)
	return out
}

func TestRawKVBatchCompressRoundTrip_V1_V2MaterializedRID_V4Revisions(t *testing.T) {
	t.Run("V1_MinLZ_with_RIDs_and_DeleteRange", func(t *testing.T) {
		wantOps, raw := rawKVWALCompressTestBuildBatch(t, 300, 256, false, true, "repeat_tail64")
		dst := make([]byte, 0, RawKVBatchCompressedScratchCap(len(raw)))
		comp, ok := CompressRawKVBatchPayloadTo(dst, raw)
		if !ok {
			t.Fatalf("expected compressible V1 batch (%d bytes) to compress", len(raw))
		}
		if gotVer := binary.LittleEndian.Uint16(comp[0:2]); gotVer != rawKVBatchPayloadVersionMinLZ {
			t.Fatalf("compressed version=%d want %d", gotVer, rawKVBatchPayloadVersionMinLZ)
		}
		if len(comp) > len(raw)-len(raw)/8 {
			t.Fatalf("compressed len=%d did not meet 12.5%% savings vs raw=%d", len(comp), len(raw))
		}
		if err := validateRawKVBatchPayloadForFormat(PayloadFormatRawKVBatchV1, comp); err != nil {
			t.Fatalf("validateRawKVBatchPayloadForFormat(V1): %v", err)
		}
		if err := validateRawKVBatchPayloadForFormat(PayloadFormatRawKVBatchV2, comp); err != nil {
			t.Fatalf("validateRawKVBatchPayloadForFormat(V2): %v", err)
		}

		gotOps, err := DecodeRawKVBatchPayload(comp)
		if err != nil {
			t.Fatalf("DecodeRawKVBatchPayload: %v", err)
		}
		if len(gotOps) != len(wantOps) {
			t.Fatalf("decoded len=%d want %d", len(gotOps), len(wantOps))
		}
		for i := range wantOps {
			if gotOps[i].Op != wantOps[i].Op || gotOps[i].RID != wantOps[i].RID || gotOps[i].Revision != wantOps[i].Revision ||
				!bytes.Equal(gotOps[i].Key, wantOps[i].Key) || !bytes.Equal(gotOps[i].Value, wantOps[i].Value) {
				t.Fatalf("op[%d] mismatch: got=%+v want=%+v", i, gotOps[i], wantOps[i])
			}
		}

		rawFence, err := ExternalRefFenceV1FromRawKVPayload(raw)
		if err != nil {
			t.Fatalf("ExternalRefFenceV1FromRawKVPayload(raw): %v", err)
		}
		compFence, err := ExternalRefFenceV1FromRawKVPayload(comp)
		if err != nil {
			t.Fatalf("ExternalRefFenceV1FromRawKVPayload(comp): %v", err)
		}
		if compFence != rawFence || compFence.Count != 2 {
			t.Fatalf("fence mismatch: comp=%+v raw=%+v", compFence, rawFence)
		}

		// Verify borrowed-slice lifetime contract: slices retained past ScanRawKVBatchPayloadWithRevision
		// must remain intact even after subsequent scans and GC.
		type retainedSlice struct {
			key []byte
			val []byte
		}
		retained := make([]retainedSlice, 0, len(wantOps))
		if err := ScanRawKVBatchPayloadWithRevision(comp, func(_ RawKVOp, key, value []byte, _ uint64) error {
			retained = append(retained, retainedSlice{key: key, val: value})
			return nil
		}); err != nil {
			t.Fatalf("ScanRawKVBatchPayloadWithRevision: %v", err)
		}
		_ = ScanRawKVBatchPayload(comp, func(_ RawKVOp, _, _ []byte) error { return nil })
		runtime.GC()
		for i := range wantOps {
			if !bytes.Equal(retained[i].key, wantOps[i].Key) {
				t.Fatalf("retained key[%d] corrupted after GC", i)
			}
			if wantOps[i].Op == RawKVOpSet && !bytes.Equal(retained[i].val, wantOps[i].Value) {
				t.Fatalf("retained value[%d] corrupted after GC", i)
			}
		}
	})

	t.Run("V2_MaterializedRID_and_V4_Revisions", func(t *testing.T) {
		wantOps, _ := rawKVWALCompressTestBuildBatch(t, 250, 256, true, true, "repeat_tail64")
		wantOps = append(wantOps, RawKVOperation{
			Op:       RawKVOpSetMaterializedRID,
			Key:      []byte("rawkv:compress:matrid:1"),
			RID:      0x2223242526272829,
			Value:    bytes.Repeat([]byte("materialized-value-bytes-"), 8),
			Revision: 9999,
		})
		raw, err := EncodeRawKVBatchPayload(wantOps)
		if err != nil {
			t.Fatalf("EncodeRawKVBatchPayload: %v", err)
		}
		if gotVer := binary.LittleEndian.Uint16(raw[0:2]); gotVer != rawKVBatchPayloadVersionWithRevisions {
			t.Fatalf("raw version=%d want %d", gotVer, rawKVBatchPayloadVersionWithRevisions)
		}

		comp, ok := CompressRawKVBatchPayloadTo(nil, raw)
		if !ok {
			t.Fatalf("expected compressible V2/V4 batch (%d bytes) to compress", len(raw))
		}
		if err := validateRawKVBatchPayloadForFormat(PayloadFormatRawKVBatchV1, comp); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("V1 format accepted materialized RID in compressed payload: err=%v want ErrCorrupt", err)
		}
		if err := validateRawKVBatchPayloadForFormat(PayloadFormatRawKVBatchV2, comp); err != nil {
			t.Fatalf("validateRawKVBatchPayloadForFormat(V2): %v", err)
		}

		gotOps, err := DecodeRawKVBatchPayload(comp)
		if err != nil {
			t.Fatalf("DecodeRawKVBatchPayload: %v", err)
		}
		if len(gotOps) != len(wantOps) {
			t.Fatalf("decoded len=%d want %d", len(gotOps), len(wantOps))
		}
		for i := range wantOps {
			if gotOps[i].Op != wantOps[i].Op || gotOps[i].RID != wantOps[i].RID || gotOps[i].Revision != wantOps[i].Revision ||
				!bytes.Equal(gotOps[i].Key, wantOps[i].Key) || !bytes.Equal(gotOps[i].Value, wantOps[i].Value) {
				t.Fatalf("op[%d] mismatch: got=%+v want=%+v", i, gotOps[i], wantOps[i])
			}
		}

		// ScanRawKVBatchRIDs must visit SetRID ops (2) and NOT MaterializedRID.
		var rids []uint64
		if err := ScanRawKVBatchRIDs(comp, func(rid uint64) error {
			rids = append(rids, rid)
			return nil
		}); err != nil {
			t.Fatalf("ScanRawKVBatchRIDs: %v", err)
		}
		if len(rids) != 2 {
			t.Fatalf("ScanRawKVBatchRIDs count=%d want 2 (rids=%v)", len(rids), rids)
		}
	})

	t.Run("AboveMinLZMaxBlockSize_UsesS2", func(t *testing.T) {
		// > 8 MiB raw payload triggers S2 sub-version (6) within the <= 128 MiB cap.
		wantOps, raw := rawKVWALCompressTestBuildBatch(t, 28000, 320, false, false, "repeat_tail64")
		if len(raw) <= minlz.MaxBlockSize {
			t.Fatalf("test raw payload len=%d must exceed minlz.MaxBlockSize=%d", len(raw), minlz.MaxBlockSize)
		}
		comp, ok := CompressRawKVBatchPayloadTo(nil, raw)
		if !ok {
			t.Fatalf("expected >8MiB compressible payload (%d bytes) to compress via S2", len(raw))
		}
		if gotVer := binary.LittleEndian.Uint16(comp[0:2]); gotVer != rawKVBatchPayloadVersionS2 {
			t.Fatalf("compressed version=%d want S2 (%d)", gotVer, rawKVBatchPayloadVersionS2)
		}
		gotOps, err := DecodeRawKVBatchPayload(comp)
		if err != nil {
			t.Fatalf("DecodeRawKVBatchPayload(>8MiB S2): %v", err)
		}
		if len(gotOps) != len(wantOps) {
			t.Fatalf("decoded len=%d want %d", len(gotOps), len(wantOps))
		}
		if !bytes.Equal(gotOps[0].Value, wantOps[0].Value) || !bytes.Equal(gotOps[len(gotOps)-1].Value, wantOps[len(wantOps)-1].Value) {
			t.Fatalf("decoded boundary values mismatch")
		}
	})
}

func TestRawKVBatchCompressIncompressibleAndGates(t *testing.T) {
	t.Run("BelowMinBytes", func(t *testing.T) {
		_, small := rawKVWALCompressTestBuildBatch(t, 10, 256, false, false, "repeat_tail64")
		if len(small) >= rawKVBatchCompressMinBytes {
			t.Fatalf("small payload unexpectedly >= %d: %d", rawKVBatchCompressMinBytes, len(small))
		}
		out, ok := CompressRawKVBatchPayloadTo(nil, small)
		if ok || !bytes.Equal(out, small) {
			t.Fatalf("expected small payload fallback: ok=%v len(out)=%d len(small)=%d", ok, len(out), len(small))
		}
	})

	t.Run("IncompressibleRandomFallback", func(t *testing.T) {
		_, raw := rawKVWALCompressTestBuildBatch(t, 8000, 256, true, false, "random_incompressible")
		dst := make([]byte, 0, RawKVBatchCompressedScratchCap(len(raw)))
		out, ok := CompressRawKVBatchPayloadTo(dst, raw)
		if ok {
			t.Fatalf("expected incompressible random payload (%d bytes) not to compress (out=%d)", len(raw), len(out))
		}
		if !bytes.Equal(out, raw) {
			t.Fatalf("incompressible fallback did not return exact raw bytes")
		}
	})

	t.Run("AlreadyCompressedDoesNotDoubleCompress", func(t *testing.T) {
		_, raw := rawKVWALCompressTestBuildBatch(t, 400, 256, false, false, "repeat_tail64")
		comp, ok := CompressRawKVBatchPayloadTo(nil, raw)
		if !ok {
			t.Fatalf("expected first compression to succeed")
		}
		if len(comp) < rawKVBatchCompressMinBytes {
			// Build a larger payload so even compressed output is >= 16 KiB.
			_, raw = rawKVWALCompressTestBuildBatch(t, 2000, 256, false, false, "repeat_tail64")
			comp, ok = CompressRawKVBatchPayloadTo(nil, raw)
			if !ok || len(comp) < rawKVBatchCompressMinBytes {
				t.Fatalf("expected compressed output >= 16 KiB, got ok=%v len=%d", ok, len(comp))
			}
		}
		out, ok2 := CompressRawKVBatchPayloadTo(nil, comp)
		if ok2 || !bytes.Equal(out, comp) {
			t.Fatalf("expected already-compressed payload not to recompress: ok=%v", ok2)
		}
	})
}

func TestRawKVBatchCompressCorruptAndBombRejection(t *testing.T) {
	_, validRaw := rawKVWALCompressTestBuildBatch(t, 100, 256, false, false, "repeat_tail64")
	validMLZ, err := minlz.Encode(nil, validRaw, minlz.LevelFastest)
	if err != nil {
		t.Fatalf("minlz.Encode: %v", err)
	}
	validS2 := s2.Encode(nil, validRaw)
	validWrappedMLZ := rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionMinLZ, uint32(len(validRaw)), validMLZ)
	validWrappedS2 := rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionS2, uint32(len(validRaw)), validS2)

	nestedMLZInMLZBody, err := minlz.Encode(nil, validWrappedMLZ, minlz.LevelFastest)
	if err != nil {
		t.Fatalf("minlz.Encode nested: %v", err)
	}
	nestedS2InMLZBody, err := minlz.Encode(nil, validWrappedS2, minlz.LevelFastest)
	if err != nil {
		t.Fatalf("minlz.Encode nested s2: %v", err)
	}
	unknownInner := append([]byte(nil), validRaw...)
	binary.LittleEndian.PutUint16(unknownInner[0:2], 99)
	unknownInnerMLZ, err := minlz.Encode(nil, unknownInner, minlz.LevelFastest)
	if err != nil {
		t.Fatalf("minlz.Encode unknown: %v", err)
	}
	truncatedBody := append([]byte(nil), validMLZ[:len(validMLZ)/2]...)
	truncatedS2Body := append([]byte(nil), validS2[:len(validS2)/2]...)

	cases := []struct {
		name    string
		payload []byte
		wantErr error
	}{
		{
			name:    "truncated_header",
			payload: []byte{byte(rawKVBatchPayloadVersionMinLZ), 0, 1},
			wantErr: ErrCorrupt,
		},
		{
			name:    "empty_body_minlz",
			payload: rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionMinLZ, uint32(len(validRaw)), nil),
			wantErr: ErrCorrupt,
		},
		{
			name:    "empty_body_s2",
			payload: rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionS2, uint32(len(validRaw)), nil),
			wantErr: ErrCorrupt,
		},
		{
			name:    "rawLen_below_header",
			payload: rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionMinLZ, rawKVBatchHeaderSize-1, validMLZ),
			wantErr: ErrCorrupt,
		},
		{
			name:    "oversized_bomb_minlz",
			payload: rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionMinLZ, rawKVBatchCompressMaxBytes+1, validMLZ),
			wantErr: ErrRecordTooLarge,
		},
		{
			name:    "oversized_bomb_s2",
			payload: rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionS2, rawKVBatchCompressMaxBytes+1, validS2),
			wantErr: ErrRecordTooLarge,
		},
		{
			name:    "minlz_above_max_block_size",
			payload: rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionMinLZ, uint32(minlz.MaxBlockSize+1), validMLZ),
			wantErr: ErrCorrupt,
		},
		{
			name:    "mismatched_rawLen_minlz",
			payload: rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionMinLZ, uint32(len(validRaw)+1), validMLZ),
			wantErr: ErrCorrupt,
		},
		{
			name:    "mismatched_rawLen_s2",
			payload: rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionS2, uint32(len(validRaw)+1), validS2),
			wantErr: ErrCorrupt,
		},
		{
			name:    "truncated_body_minlz",
			payload: rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionMinLZ, uint32(len(validRaw)), truncatedBody),
			wantErr: ErrCorrupt,
		},
		{
			name:    "truncated_body_s2",
			payload: rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionS2, uint32(len(validRaw)), truncatedS2Body),
			wantErr: ErrCorrupt,
		},
		{
			name:    "nested_minlz_in_minlz",
			payload: rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionMinLZ, uint32(len(validWrappedMLZ)), nestedMLZInMLZBody),
			wantErr: ErrCorrupt,
		},
		{
			name:    "nested_s2_in_minlz",
			payload: rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionMinLZ, uint32(len(validWrappedS2)), nestedS2InMLZBody),
			wantErr: ErrCorrupt,
		},
		{
			name:    "nested_minlz_in_s2",
			payload: rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionS2, uint32(len(validWrappedMLZ)), s2.Encode(nil, validWrappedMLZ)),
			wantErr: ErrCorrupt,
		},
		{
			name:    "nested_s2_in_s2",
			payload: rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionS2, uint32(len(validWrappedS2)), s2.Encode(nil, validWrappedS2)),
			wantErr: ErrCorrupt,
		},
		{
			name:    "unknown_inner_version",
			payload: rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionMinLZ, uint32(len(unknownInner)), unknownInnerMLZ),
			wantErr: ErrCommandWALUnsupportedVersion,
		},
	}

	for _, tc := range cases {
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

	// Verify oversized bomb rejects BEFORE any allocation.
	bomb := rawKVWALCompressTestMakeWrapped(rawKVBatchPayloadVersionS2, rawKVBatchCompressMaxBytes+1, validS2)
	if allocs := testing.AllocsPerRun(50, func() {
		if err := ScanRawKVBatchPayload(bomb, nil); !errors.Is(err, ErrRecordTooLarge) {
			t.Fatalf("expected ErrRecordTooLarge, got %v", err)
		}
	}); allocs != 0 {
		t.Fatalf("oversized bomb allocated %v times before rejection", allocs)
	}
}

func TestRawKVBatchCompressV2FrameRoundTrip(t *testing.T) {
	wantOps, raw := rawKVWALCompressTestBuildBatch(t, 250, 256, true, true, "repeat_tail64")
	comp, ok := CompressRawKVBatchPayloadTo(nil, raw)
	if !ok {
		t.Fatalf("expected payload to compress")
	}
	frame, err := EncodeCommandFrameV2(CommandEnvelope{
		DurabilityClass: CommandDurabilityDurable,
		LSN:             7,
		Kind:            CommandKindRawKVBatch,
		Scope:           CommandScopeRawKV,
		PayloadFormat:   PayloadFormatRawKVBatchV1,
		Payload:         comp,
	})
	if err != nil {
		t.Fatalf("EncodeCommandFrameV2: %v", err)
	}
	decodedEnv, err := DecodeCommandFrameV2(frame)
	if err != nil {
		t.Fatalf("DecodeCommandFrameV2: %v", err)
	}
	gotOps, err := DecodeRawKVBatchPayload(decodedEnv.Payload)
	if err != nil {
		t.Fatalf("DecodeRawKVBatchPayload: %v", err)
	}
	if len(gotOps) != len(wantOps) {
		t.Fatalf("decoded ops=%d want %d", len(gotOps), len(wantOps))
	}
}
