package commitlog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"testing"

	"github.com/tree-db/compress/zstd"
	"github.com/tree-db/minlz"
)

func TestCompositeMutationPayloadTrusted_ParityAndRoundTrip(t *testing.T) {
	docs := makeCompressibleCompositeBatchDocs(512)
	rawJSON, err := EncodeCollectionInsertBatchByIDPayload("transfers", docs)
	if err != nil {
		t.Fatalf("EncodeCollectionInsertBatchByIDPayload: %v", err)
	}
	bsonDocs := makeCompositeBSONDocs(t, 256)
	rawBSON, err := EncodeCollectionInsertBatchByIDPayload("transfers", bsonDocs)
	if err != nil {
		t.Fatalf("EncodeCollectionInsertBatchByIDPayload(bson): %v", err)
	}
	colZstd, ok := tryEncodeCollectionInsertBatchBSONColumnarZstdTo(nil, "transfers", bsonDocs, len(rawBSON))
	if !ok {
		t.Fatal("tryEncodeCollectionInsertBatchBSONColumnarZstdTo returned false")
	}
	colMinLZ, ok := tryEncodeCollectionInsertBatchBSONColumnarMinLZTo(nil, "transfers", bsonDocs, len(rawBSON))
	if !ok {
		t.Fatal("tryEncodeCollectionInsertBatchBSONColumnarMinLZTo returned false")
	}
	rawDel, err := EncodeCollectionDeleteBatchByIDPayload("accounts", [][]byte{[]byte("acct-del-1"), []byte("acct-del-2")})
	if err != nil {
		t.Fatalf("EncodeCollectionDeleteBatchByIDPayload: %v", err)
	}
	rawKV, err := EncodeRawKVBatchPayload([]RawKVOperation{{Op: RawKVOpSet, Key: []byte("k"), Value: []byte("v"), Revision: 7}})
	if err != nil {
		t.Fatalf("EncodeRawKVBatchPayload: %v", err)
	}

	variants := []struct {
		name    string
		payload []byte
	}{
		{"v1_raw", rawJSON},
		{"v3_s2", makeCompositeS2Payload(rawJSON)},
		{"v4_zstd", makeCompositeZstdPayload(t, rawJSON)},
		{"v5_minlz", makeCompositeMinLZPayload(t, rawJSON)},
		{"v6_bson_columnar_zstd", colZstd},
		{"v7_bson_columnar_minlz", colMinLZ},
	}

	for _, v := range variants {
		for _, tc := range []struct {
			name   string
			kind   CommandKind
			format PayloadFormat
		}{
			{"insert", CommandKindCollectionInsertBatchByID, PayloadFormatCollectionInsertBatchByIDV1},
			{"update", CommandKindCollectionUpdateBatchByID, PayloadFormatCollectionUpdateBatchByIDV1},
		} {
			t.Run(v.name+"/"+tc.name, func(t *testing.T) {
				members := []CompositeMutationMember{{
					Kind:          tc.kind,
					PayloadFormat: tc.format,
					Incarnation:   42,
					Payload:       v.payload,
				}}
				wantPlan, err := PlanCompositeMutationPayload(members)
				if err != nil {
					t.Fatalf("PlanCompositeMutationPayload: %v", err)
				}
				gotPlan, err := PlanCompositeMutationPayloadTrusted(members)
				if err != nil {
					t.Fatalf("PlanCompositeMutationPayloadTrusted: %v", err)
				}
				if gotPlan != wantPlan {
					t.Fatalf("plan mismatch: got=%d want=%d", gotPlan, wantPlan)
				}
				wantWire, err := EncodeCompositeMutationPayloadTo(nil, members)
				if err != nil {
					t.Fatalf("EncodeCompositeMutationPayloadTo: %v", err)
				}
				gotWire, err := EncodeCompositeMutationPayloadTrustedTo(nil, members)
				if err != nil {
					t.Fatalf("EncodeCompositeMutationPayloadTrustedTo: %v", err)
				}
				if !bytes.Equal(gotWire, wantWire) {
					t.Fatalf("wire bytes differ for %s/%s (got=%d want=%d)", v.name, tc.name, len(gotWire), len(wantWire))
				}
				if err := ScanCompositeMutationPayload(gotWire, nil); err != nil {
					t.Fatalf("ScanCompositeMutationPayload: %v", err)
				}
				decoded, err := DecodeCompositeMutationPayloadView(gotWire)
				if err != nil || !reflect.DeepEqual(decoded, members) {
					t.Fatalf("DecodeCompositeMutationPayloadView: err=%v len=%d", err, len(decoded))
				}
			})
		}
	}

	// Mixed frame: RawKV + DeleteBatch + InsertBatch(Zstd) + UpdateBatch(MinLZ) + BSONColumnar(Zstd).
	t.Run("mixed_members", func(t *testing.T) {
		mixed := []CompositeMutationMember{
			{Kind: CommandKindRawKVBatch, PayloadFormat: PayloadFormatRawKVBatchV2, Incarnation: 0, Payload: rawKV},
			{Kind: CommandKindCollectionDeleteBatchByID, PayloadFormat: PayloadFormatCollectionDeleteBatchByIDV1, Incarnation: 1, Payload: rawDel},
			{Kind: CommandKindCollectionInsertBatchByID, PayloadFormat: PayloadFormatCollectionInsertBatchByIDV1, Incarnation: 2, Payload: makeCompositeZstdPayload(t, rawJSON)},
			{Kind: CommandKindCollectionUpdateBatchByID, PayloadFormat: PayloadFormatCollectionUpdateBatchByIDV1, Incarnation: 3, Payload: makeCompositeMinLZPayload(t, rawJSON)},
			{Kind: CommandKindCollectionInsertBatchByID, PayloadFormat: PayloadFormatCollectionInsertBatchByIDV1, Incarnation: 4, Payload: colZstd},
		}
		wantWire, err := EncodeCompositeMutationPayloadTo(nil, mixed)
		if err != nil {
			t.Fatalf("EncodeCompositeMutationPayloadTo(mixed): %v", err)
		}
		gotWire, err := EncodeCompositeMutationPayloadTrustedTo(nil, mixed)
		if err != nil {
			t.Fatalf("EncodeCompositeMutationPayloadTrustedTo(mixed): %v", err)
		}
		if !bytes.Equal(gotWire, wantWire) {
			t.Fatalf("mixed wire bytes differ")
		}
		if err := ScanCompositeMutationPayload(gotWire, nil); err != nil {
			t.Fatalf("ScanCompositeMutationPayload(mixed): %v", err)
		}
	})

	// BSON-columnar v6/v7 MUST fall back to full validation so reconstructed
	// totalRaw > MaxCompositeMutationDecodedBytesV1 is rejected identically.
	t.Run("bson_columnar_amplification_fallback", func(t *testing.T) {
		colBody := makeAmplifiedBSONColumnarBody(collectionBatchBSONColumnarMaxFields, 64, 1024)
		enc, _ := collectionBatchZstdEncPool.Get().(*zstd.Encoder)
		if enc == nil {
			t.Fatal("zstd encoder unavailable")
		}
		zstdComp := enc.EncodeAll(colBody, nil)
		collectionBatchZstdEncPool.Put(enc)
		v6 := make([]byte, collectionBatchS2HeaderSize+len(zstdComp))
		binary.LittleEndian.PutUint16(v6[0:2], collectionBatchPayloadVersionBSONColumnarZstd)
		binary.LittleEndian.PutUint32(v6[2:6], uint32(len(colBody)))
		copy(v6[collectionBatchS2HeaderSize:], zstdComp)

		mlzComp, err := minlz.Encode(nil, colBody, minlz.LevelFastest)
		if err != nil {
			t.Fatalf("minlz.Encode: %v", err)
		}
		v7 := make([]byte, collectionBatchS2HeaderSize+len(mlzComp))
		binary.LittleEndian.PutUint16(v7[0:2], collectionBatchPayloadVersionBSONColumnarMinLZ)
		binary.LittleEndian.PutUint32(v7[2:6], uint32(len(colBody)))
		copy(v7[collectionBatchS2HeaderSize:], mlzComp)

		for _, tc := range []struct {
			name    string
			payload []byte
		}{
			{"v6_zstd", v6},
			{"v7_minlz", v7},
		} {
			member := []CompositeMutationMember{{
				Kind:          CommandKindCollectionInsertBatchByID,
				PayloadFormat: PayloadFormatCollectionInsertBatchByIDV1,
				Incarnation:   9,
				Payload:       tc.payload,
			}}
			if _, err := PlanCompositeMutationPayloadTrusted(member); !errors.Is(err, ErrRecordTooLarge) {
				t.Fatalf("PlanCompositeMutationPayloadTrusted(%s) err=%v, want ErrRecordTooLarge", tc.name, err)
			}
			if _, err := EncodeCompositeMutationPayloadTrustedTo(nil, member); !errors.Is(err, ErrRecordTooLarge) {
				t.Fatalf("EncodeCompositeMutationPayloadTrustedTo(%s) err=%v, want ErrRecordTooLarge", tc.name, err)
			}
		}
	})
}

func TestCompositeMutationPayloadTrusted_SentinelErrorParity(t *testing.T) {
	const overhead = 20 // collection "c" (1B) + id "a" (1B)
	half := MaxCompositeMutationDecodedBytesV1 / 2
	halfZstd := makeCompositeZstdPayload(t, makeCompositeTestRawPayload(t, "c", half-overhead))
	halfPlusOneZstd := makeCompositeZstdPayload(t, makeCompositeTestRawPayload(t, "c", half+1-overhead))
	validRaw := makeCompositeTestRawPayload(t, "c", 16)
	validZstd := makeCompositeZstdPayload(t, validRaw)

	v2 := append([]byte(nil), validRaw...)
	binary.LittleEndian.PutUint16(v2[:2], 2)

	oneKV, err := EncodeRawKVBatchPayload([]RawKVOperation{{Op: RawKVOpSet, Key: []byte("k"), Value: []byte("x")}})
	if err != nil {
		t.Fatal(err)
	}
	overValueBytes := MaxCompositeMutationPayloadBytesV1 - compositeMutationHeaderBytesV1 - compositeMutationMemberBytesV1 - (len(oneKV) - 1) + 1
	overWirePayload, err := EncodeRawKVBatchPayload([]RawKVOperation{{Op: RawKVOpSet, Key: []byte("k"), Value: bytes.Repeat([]byte("x"), overValueBytes)}})
	if err != nil {
		t.Fatal(err)
	}

	tooMany := make([]CompositeMutationMember, MaxCompositeMutationMembersV1+1)
	for i := range tooMany {
		tooMany[i] = CompositeMutationMember{
			Kind:          CommandKindCollectionInsertBatchByID,
			PayloadFormat: PayloadFormatCollectionInsertBatchByIDV1,
			Incarnation:   1,
			Payload:       validZstd,
		}
	}

	twoExact := []CompositeMutationMember{
		{Kind: CommandKindCollectionUpdateBatchByID, PayloadFormat: PayloadFormatCollectionUpdateBatchByIDV1, Incarnation: 7, Payload: halfZstd},
		{Kind: CommandKindCollectionInsertBatchByID, PayloadFormat: PayloadFormatCollectionInsertBatchByIDV1, Incarnation: 8, Payload: halfZstd},
	}
	if _, err := PlanCompositeMutationPayloadTrusted(twoExact); err != nil {
		t.Fatalf("twoExact (8MiB+8MiB) rejected: %v", err)
	}

	cases := []struct {
		name    string
		members []CompositeMutationMember
		wantErr error
	}{
		{"empty_members", nil, ErrRecordTooLarge},
		{"too_many_members", tooMany, ErrRecordTooLarge},
		{"wire_payload_too_large", []CompositeMutationMember{
			{Kind: CommandKindRawKVBatch, PayloadFormat: PayloadFormatRawKVBatchV1, Payload: overWirePayload},
		}, ErrRecordTooLarge},
		{"single_decoded_overflow", []CompositeMutationMember{
			{Kind: CommandKindCollectionInsertBatchByID, PayloadFormat: PayloadFormatCollectionInsertBatchByIDV1, Incarnation: 7,
				Payload: makeCompositeZstdPayload(t, makeCompositeTestRawPayload(t, "c", MaxCompositeMutationDecodedBytesV1+1-overhead))},
		}, ErrRecordTooLarge},
		{"multi_member_decoded_overflow", []CompositeMutationMember{
			twoExact[0],
			{Kind: CommandKindCollectionInsertBatchByID, PayloadFormat: PayloadFormatCollectionInsertBatchByIDV1, Incarnation: 8, Payload: halfPlusOneZstd},
		}, ErrRecordTooLarge},
		{"zero_incarnation", []CompositeMutationMember{
			{Kind: CommandKindCollectionInsertBatchByID, PayloadFormat: PayloadFormatCollectionInsertBatchByIDV1, Incarnation: 0, Payload: validZstd},
		}, ErrCorrupt},
		{"unsupported_kind", []CompositeMutationMember{
			{Kind: CommandKindCompositeMutation, PayloadFormat: PayloadFormatCollectionInsertBatchByIDV1, Incarnation: 1, Payload: validZstd},
		}, ErrCommandWALUnsupportedKind},
		{"disallowed_v2_version", []CompositeMutationMember{
			{Kind: CommandKindCollectionUpdateBatchByID, PayloadFormat: PayloadFormatCollectionUpdateBatchByIDV1, Incarnation: 1, Payload: v2},
		}, ErrCommandWALUnsupportedVersion},
		{"truncated_short_payload", []CompositeMutationMember{
			{Kind: CommandKindCollectionInsertBatchByID, PayloadFormat: PayloadFormatCollectionInsertBatchByIDV1, Incarnation: 1, Payload: []byte{1}},
		}, ErrCommandWALUnsupportedVersion},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, fullErr := PlanCompositeMutationPayload(tc.members)
			if !errors.Is(fullErr, tc.wantErr) {
				t.Fatalf("full PlanCompositeMutationPayload err=%v, want %v", fullErr, tc.wantErr)
			}
			_, trustedErr := PlanCompositeMutationPayloadTrusted(tc.members)
			if !errors.Is(trustedErr, tc.wantErr) {
				t.Fatalf("trusted PlanCompositeMutationPayloadTrusted err=%v, want %v", trustedErr, tc.wantErr)
			}
			if !errors.Is(trustedErr, fullErr) {
				t.Fatalf("sentinel mismatch: trusted=%v full=%v", trustedErr, fullErr)
			}

			dst := bytes.Repeat([]byte{0x5a}, 128)
			before := append([]byte(nil), dst...)
			out, encErr := EncodeCompositeMutationPayloadTrustedTo(dst[:0], tc.members)
			if !errors.Is(encErr, tc.wantErr) || out != nil {
				t.Fatalf("EncodeCompositeMutationPayloadTrustedTo out=%v err=%v, want nil/%v", out, encErr, tc.wantErr)
			}
			if !bytes.Equal(dst, before) {
				t.Fatalf("dst mutated on error")
			}
		})
	}
}

func TestCompositeMutationPayloadTrusted_ZeroDecompressAllocs(t *testing.T) {
	docs := makeCompressibleCompositeBatchDocs(256)
	rawJSON, err := EncodeCollectionInsertBatchByIDPayload("transfers", docs)
	if err != nil {
		t.Fatalf("EncodeCollectionInsertBatchByIDPayload: %v", err)
	}
	for _, tc := range []struct {
		name    string
		payload []byte
	}{
		{"v3_s2", makeCompositeS2Payload(rawJSON)},
		{"v4_zstd", makeCompositeZstdPayload(t, rawJSON)},
		{"v5_minlz", makeCompositeMinLZPayload(t, rawJSON)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			members := []CompositeMutationMember{
				{Kind: CommandKindCollectionUpdateBatchByID, PayloadFormat: PayloadFormatCollectionUpdateBatchByIDV1, Incarnation: 1, Payload: tc.payload},
				{Kind: CommandKindCollectionInsertBatchByID, PayloadFormat: PayloadFormatCollectionInsertBatchByIDV1, Incarnation: 2, Payload: tc.payload},
			}
			planned, err := PlanCompositeMutationPayloadTrusted(members)
			if err != nil {
				t.Fatalf("PlanCompositeMutationPayloadTrusted: %v", err)
			}
			dst := make([]byte, 0, planned)
			var gotLen int
			var callErr error
			if allocs := testing.AllocsPerRun(25, func() {
				gotLen, callErr = PlanCompositeMutationPayloadTrusted(members)
			}); allocs != 0 || callErr != nil || gotLen != planned {
				t.Fatalf("PlanCompositeMutationPayloadTrusted(%s) allocs=%v len=%d err=%v", tc.name, allocs, gotLen, callErr)
			}
			if allocs := testing.AllocsPerRun(25, func() {
				out, encErr := EncodeCompositeMutationPayloadTrustedTo(dst[:0], members)
				gotLen = len(out)
				callErr = encErr
			}); allocs != 0 || callErr != nil || gotLen != planned {
				t.Fatalf("EncodeCompositeMutationPayloadTrustedTo(%s) allocs=%v len=%d err=%v", tc.name, allocs, gotLen, callErr)
			}
		})
	}
}

func BenchmarkEncodeCompositeMutationPayloadTrustedVsFull(b *testing.B) {
	docs := makeCompressibleCompositeBatchDocs(256)
	acctRaw, err := EncodeCollectionUpdateBatchByIDPayload("accounts", docs)
	if err != nil {
		b.Fatal(err)
	}
	txRaw, err := EncodeCollectionInsertBatchByIDPayload("transfers", docs)
	if err != nil {
		b.Fatal(err)
	}
	enc, _ := collectionBatchZstdEncPool.Get().(*zstd.Encoder)
	if enc == nil {
		b.Fatal("zstd encoder unavailable")
	}
	defer collectionBatchZstdEncPool.Put(enc)
	wrapZstd := func(raw []byte) []byte {
		comp := enc.EncodeAll(raw, nil)
		out := make([]byte, collectionBatchS2HeaderSize+len(comp))
		binary.LittleEndian.PutUint16(out[0:2], collectionBatchPayloadVersionZstd)
		binary.LittleEndian.PutUint32(out[2:6], uint32(len(raw)))
		copy(out[collectionBatchS2HeaderSize:], comp)
		return out
	}
	members := []CompositeMutationMember{
		{Kind: CommandKindCollectionUpdateBatchByID, PayloadFormat: PayloadFormatCollectionUpdateBatchByIDV1, Incarnation: 1, Payload: wrapZstd(acctRaw)},
		{Kind: CommandKindCollectionInsertBatchByID, PayloadFormat: PayloadFormatCollectionInsertBatchByIDV1, Incarnation: 2, Payload: wrapZstd(txRaw)},
	}
	planned, err := PlanCompositeMutationPayload(members)
	if err != nil {
		b.Fatal(err)
	}
	dst := make([]byte, 0, planned)

	b.Run("full", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := EncodeCompositeMutationPayloadTo(dst[:0], members); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("trusted", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := EncodeCompositeMutationPayloadTrustedTo(dst[:0], members); err != nil {
				b.Fatal(err)
			}
		}
	})
}
