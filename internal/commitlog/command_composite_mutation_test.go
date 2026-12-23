package commitlog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/tree-db/compress/s2"
	"github.com/tree-db/compress/zstd"
	"github.com/tree-db/minlz"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func compositeTestMembers(t *testing.T) []CompositeMutationMember {
	t.Helper()
	raw, err := EncodeRawKVBatchPayload([]RawKVOperation{{Op: RawKVOpSet, Key: []byte{0, 255, 0}, Value: []byte("raw"), Revision: 23}})
	if err != nil {
		t.Fatal(err)
	}
	jsonRows, err := EncodeCollectionInsertBatchByIDPayload("json", []CollectionDocument{{ID: []byte("row"), Document: []byte(`{"unique":"x"}`)}})
	if err != nil {
		t.Fatal(err)
	}
	typedRows := CollectionTypedBatchPayload{
		Collection: "typed", SchemaHash: 7, Columns: []CollectionTypedColumn{{Name: "name", Type: CollectionTypedString}},
		Documents: []CollectionTypedDocument{{ID: []byte("id"), Values: []CollectionTypedValue{{String: "owned value"}}}},
	}
	typed, err := EncodeCollectionTypedBatchPayload(typedRows)
	if err != nil {
		t.Fatal(err)
	}
	source, err := EncodeCollectionTypedSourcePayload([][]byte{[]byte("old")}, typedRows)
	if err != nil {
		t.Fatal(err)
	}
	deleteOnlySource, err := EncodeCollectionReplaceSourceByIDPayload("typed", [][]byte{[]byte("old")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return []CompositeMutationMember{
		{Kind: CommandKindRawKVBatch, PayloadFormat: PayloadFormatRawKVBatchV2, Payload: raw},
		{Kind: CommandKindCollectionInsertBatchByID, PayloadFormat: PayloadFormatCollectionInsertBatchByIDV1, Incarnation: 12, Payload: jsonRows},
		{Kind: CommandKindCollectionUpdateBatchByID, PayloadFormat: PayloadFormatCollectionTypedBatchByIDV1, Incarnation: 13, Payload: typed},
		{Kind: CommandKindCollectionReplaceSourceByID, PayloadFormat: PayloadFormatCollectionReplaceSourceByIDV1, Incarnation: 13, Payload: deleteOnlySource},
		{Kind: CommandKindCollectionReplaceSourceByID, PayloadFormat: PayloadFormatCollectionTypedSourceByIDV1, Incarnation: 13, Payload: source},
	}
}

func TestCompositeMutationCodecPreservesOrderAndLogicalIdentities(t *testing.T) {
	members := compositeTestMembers(t)
	size, err := PlanCompositeMutationPayload(members)
	if err != nil {
		t.Fatal(err)
	}
	backing := make([]byte, size)
	raw, err := EncodeCompositeMutationPayloadTo(backing[:0], members)
	if err != nil || len(raw) != size || &raw[0] != &backing[0] {
		t.Fatal(size, err)
	}
	decoded, err := DecodeCompositeMutationPayloadView(raw)
	if err != nil || !reflect.DeepEqual(decoded, members) {
		t.Fatal(decoded, err)
	}
	seen := 0
	if err := ScanCompositeMutationPayload(raw, func(member CompositeMutationMember) error {
		if !reflect.DeepEqual(member, members[seen]) {
			t.Fatal("member order/identity changed", seen)
		}
		seen++
		return nil
	}); err != nil || seen != len(members) {
		t.Fatal(seen, err)
	}
	// Encoding owns one independent byte image, while decoding borrows exactly
	// that original image rather than copying a second uncharged payload.
	members[0].Payload[len(members[0].Payload)-1] ^= 1
	if bytes.Equal(decoded[0].Payload, members[0].Payload) {
		t.Fatal("encoder borrowed mutable caller bytes")
	}
	payloadOffset := compositeMutationHeaderBytesV1 + compositeMutationMemberBytesV1
	if &decoded[0].Payload[0] != &raw[payloadOffset] {
		t.Fatal("decoder copied original command backing")
	}
}

func TestCompositeMutationCodecValidatesWholeCommandBeforeVisitor(t *testing.T) {
	raw, err := EncodeCompositeMutationPayloadTo(nil, compositeTestMembers(t))
	if err != nil {
		t.Fatal(err)
	}
	for n := 0; n < len(raw); n++ {
		calls := 0
		if err := ScanCompositeMutationPayload(raw[:n], func(CompositeMutationMember) error { calls++; return nil }); err == nil || calls != 0 {
			t.Fatalf("truncated command exposed prefix: n=%d calls=%d err=%v", n, calls, err)
		}
	}
	for _, malformed := range [][]byte{
		append(append([]byte(nil), raw...), 0),
		append([]byte(nil), raw...),
	} {
		if len(malformed) == len(raw) {
			malformed[len(malformed)-1] = 255
		} // final typed value is invalid UTF-8
		calls := 0
		if err := ScanCompositeMutationPayload(malformed, func(CompositeMutationMember) error { calls++; return nil }); err == nil || calls != 0 {
			t.Fatal("malformed suffix exposed a valid prefix", calls, err)
		}
		if decoded, err := DecodeCompositeMutationPayloadView(malformed); err == nil || decoded != nil {
			t.Fatal("partial decoded command escaped", err)
		}
	}
	failure := errors.New("original native preparation refused")
	calls := 0
	if err := ScanCompositeMutationPayload(raw, func(CompositeMutationMember) error { calls++; return failure }); err != failure || calls != 1 {
		t.Fatal(calls, err)
	}
}

func TestCompositeMutationCodecRejectsRecursionAndStandaloneControls(t *testing.T) {
	valid := compositeTestMembers(t)
	ordinarySource, err := EncodeCollectionReplaceSourceByIDPayload("typed", [][]byte{[]byte("old")}, []CollectionDocument{{ID: []byte("new"), Document: []byte(`{"x":1}`)}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := PlanCompositeMutationPayload([]CompositeMutationMember{{Kind: CommandKindCollectionReplaceSourceByID, PayloadFormat: PayloadFormatCollectionReplaceSourceByIDV1, Incarnation: 13, Payload: ordinarySource}}); !errors.Is(err, ErrCommandWALUnsupportedKind) {
		t.Fatal("ordinary source inserts entered typed aggregate", err)
	}
	for _, kind := range []CommandKind{CommandKindCompositeMutation, CommandKindCatalogCreateCollection,
		CommandKindDurablePrefixBarrier, CommandKindCollectionRebuildVectorIndex,
		CommandKindCollectionPersistPartitionLive, CommandKindCollectionSplitVectorInsertV1, CommandKindCollectionVectorPrepareV1, CommandKindCollectionRewriteTextIndex} {
		member := valid[1]
		member.Kind = kind
		if _, err := PlanCompositeMutationPayload([]CompositeMutationMember{member}); !errors.Is(err, ErrCommandWALUnsupportedKind) {
			t.Fatal(kind, err)
		}
	}
	for _, member := range []CompositeMutationMember{
		{Kind: CommandKindRawKVBatch, PayloadFormat: valid[0].PayloadFormat, Incarnation: 1, Payload: valid[0].Payload},
		{Kind: valid[1].Kind, PayloadFormat: valid[1].PayloadFormat, Payload: valid[1].Payload},
		{Kind: valid[1].Kind, PayloadFormat: PayloadFormatCollectionUpdateBatchByIDV1, Incarnation: 1, Payload: valid[1].Payload},
		{Kind: valid[2].Kind, PayloadFormat: PayloadFormatCollectionTypedMetadataByIDV1, Incarnation: 1, Payload: valid[2].Payload},
	} {
		if _, err := PlanCompositeMutationPayload([]CompositeMutationMember{member}); err == nil {
			t.Fatal("unsupported member accepted", member.Kind, member.PayloadFormat)
		}
	}
	dst := bytes.Repeat([]byte{91}, 1024)
	before := append([]byte(nil), dst...)
	if _, err := EncodeCompositeMutationPayloadTo(dst[:0], append(valid, CompositeMutationMember{Kind: CommandKindCompositeMutation})); err == nil || !bytes.Equal(dst, before) {
		t.Fatal("invalid suffix changed output before validation", err)
	}
}

func TestCompositeMutationCodecHasExactFiniteBounds(t *testing.T) {
	valid := compositeTestMembers(t)[0]
	members := make([]CompositeMutationMember, MaxCompositeMutationMembersV1)
	for i := range members {
		members[i] = valid
	}
	raw, err := EncodeCompositeMutationPayloadTo(nil, members)
	if err != nil {
		t.Fatal(err)
	}
	if decoded, err := DecodeCompositeMutationPayloadView(raw); err != nil || len(decoded) != len(members) {
		t.Fatal(len(decoded), err)
	}
	if _, err := PlanCompositeMutationPayload(append(members, valid)); !errors.Is(err, ErrRecordTooLarge) {
		t.Fatal(err)
	}
	if _, err := PlanCompositeMutationPayload(nil); err == nil {
		t.Fatal("zero-member command accepted")
	}
	binary.LittleEndian.PutUint16(raw[2:4], uint16(MaxCompositeMutationMembersV1+1))
	if _, err := DecodeCompositeMutationPayloadView(raw); err == nil {
		t.Fatal("over-limit wire count accepted")
	}
	one, err := EncodeRawKVBatchPayload([]RawKVOperation{{Op: RawKVOpSet, Key: []byte("k"), Value: []byte("x")}})
	if err != nil {
		t.Fatal(err)
	}
	valueBytes := MaxCompositeMutationPayloadBytesV1 - compositeMutationHeaderBytesV1 - compositeMutationMemberBytesV1 - (len(one) - 1)
	valid.Payload, err = EncodeRawKVBatchPayload([]RawKVOperation{{Op: RawKVOpSet, Key: []byte("k"), Value: bytes.Repeat([]byte("x"), valueBytes)}})
	if err != nil {
		t.Fatal(err)
	}
	if size, err := PlanCompositeMutationPayload([]CompositeMutationMember{valid}); err != nil || size != MaxCompositeMutationPayloadBytesV1 {
		t.Fatal(size, err)
	}
	valid.Payload = append(valid.Payload, 0)
	if _, err := PlanCompositeMutationPayload([]CompositeMutationMember{valid}); !errors.Is(err, ErrRecordTooLarge) {
		t.Fatal(err)
	}
}

func TestCompositeMutationValidationUsesNoDecodedRowAllocation(t *testing.T) {
	members := compositeTestMembers(t)
	raw, err := EncodeCompositeMutationPayloadTo(nil, members)
	if err != nil {
		t.Fatal(err)
	}
	var planned int
	var failure error
	if allocations := testing.AllocsPerRun(20, func() { planned, failure = PlanCompositeMutationPayload(members) }); allocations != 0 || failure != nil || planned != len(raw) {
		t.Fatal("planning allocated decoded child state", allocations, planned, failure)
	}
	if allocations := testing.AllocsPerRun(20, func() { failure = ScanCompositeMutationPayload(raw, nil) }); allocations != 0 || failure != nil {
		t.Fatal("whole validation allocated decoded child state", allocations, failure)
	}
	// Ordinary row format IDs cannot smuggle their standalone colocated V2
	// attempt/outcome protocol into a user composite.
	for _, kind := range []CommandKind{CommandKindCollectionUpdateBatchByID, CommandKindCollectionDeleteBatchByID} {
		member := members[1]
		member.Kind = kind
		member.Payload = append([]byte(nil), member.Payload...)
		binary.LittleEndian.PutUint16(member.Payload[:2], 2)
		if kind == CommandKindCollectionUpdateBatchByID {
			member.PayloadFormat = PayloadFormatCollectionUpdateBatchByIDV1
		} else {
			member.PayloadFormat = PayloadFormatCollectionDeleteBatchByIDV1
		}
		if _, err := PlanCompositeMutationPayload([]CompositeMutationMember{member}); !errors.Is(err, ErrCommandWALUnsupportedVersion) {
			t.Fatal(kind, err)
		}
	}
}

func makeCompressibleCompositeBatchDocs(count int) []CollectionDocument {
	docs := make([]CollectionDocument, count)
	for i := range docs {
		id := []byte{
			'r', 'o', 'w', '-',
			byte('0' + (i/1000)%10),
			byte('0' + (i/100)%10),
			byte('0' + (i/10)%10),
			byte('0' + i%10),
		}
		doc := bytes.Join([][]byte{
			[]byte(`{"tenant":"acme-corp","region":"us-east-1","status":"settled","memo":"standard-transfer-entry-00000000","id":"`),
			id,
			[]byte(`","amount":`),
			[]byte{byte('1' + i%9), '0', '0', '0'},
			[]byte(`}`),
		}, nil)
		docs[i] = CollectionDocument{ID: id, Document: doc}
	}
	return docs
}

func makeCompositeTestRawPayload(t *testing.T, collection string, docLen int) []byte {
	t.Helper()
	// raw header = 10 + len(collection), entry header = 8 + len(id) + len(doc).
	// Caller passes docLen >= 0 for the document bytes.
	docs := []CollectionDocument{{ID: []byte("a"), Document: bytes.Repeat([]byte("x"), docLen)}}
	raw, err := EncodeCollectionInsertBatchByIDPayload(collection, docs)
	if err != nil {
		t.Fatalf("EncodeCollectionInsertBatchByIDPayload: %v", err)
	}
	return raw
}

func makeCompositeZstdPayload(t *testing.T, raw []byte) []byte {
	t.Helper()
	enc, _ := collectionBatchZstdEncPool.Get().(*zstd.Encoder)
	if enc == nil {
		t.Fatal("zstd encoder unavailable")
	}
	defer collectionBatchZstdEncPool.Put(enc)
	comp := enc.EncodeAll(raw, nil)
	out := make([]byte, collectionBatchS2HeaderSize+len(comp))
	binary.LittleEndian.PutUint16(out[0:2], collectionBatchPayloadVersionZstd)
	binary.LittleEndian.PutUint32(out[2:6], uint32(len(raw)))
	copy(out[collectionBatchS2HeaderSize:], comp)
	return out
}

func makeCompositeS2Payload(raw []byte) []byte {
	comp := s2.Encode(nil, raw)
	out := make([]byte, collectionBatchS2HeaderSize+len(comp))
	binary.LittleEndian.PutUint16(out[0:2], collectionBatchPayloadVersionS2)
	binary.LittleEndian.PutUint32(out[2:6], uint32(len(raw)))
	copy(out[collectionBatchS2HeaderSize:], comp)
	return out
}

func makeCompositeMinLZPayload(t *testing.T, raw []byte) []byte {
	t.Helper()
	comp, err := minlz.Encode(nil, raw, minlz.LevelFastest)
	if err != nil {
		t.Fatalf("minlz.Encode: %v", err)
	}
	out := make([]byte, collectionBatchS2HeaderSize+len(comp))
	binary.LittleEndian.PutUint16(out[0:2], collectionBatchPayloadVersionMinLZ)
	binary.LittleEndian.PutUint32(out[2:6], uint32(len(raw)))
	copy(out[collectionBatchS2HeaderSize:], comp)
	return out
}

func makeCompositeBSONDocs(t *testing.T, count int) []CollectionDocument {
	t.Helper()
	docs := make([]CollectionDocument, count)
	for i := range docs {
		id := []byte(fmt.Sprintf("b-%05d", i))
		doc, err := bson.Marshal(bson.D{
			{Key: "tenant", Value: "acme-corp"},
			{Key: "region", Value: "us-east-1"},
			{Key: "status", Value: "settled"},
			{Key: "memo", Value: fmt.Sprintf("standard-transfer-entry-%04d", i%32)},
			{Key: "amount", Value: int64(1000 + i%17)},
		})
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		docs[i] = CollectionDocument{ID: id, Document: doc}
	}
	return docs
}

func TestCompositeMutationCodecAcceptsCompressedCollectionBatchMembers(t *testing.T) {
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

	variants := []struct {
		name    string
		ver     uint16
		payload []byte
		wantLen int
	}{
		{"v1_raw", collectionBatchPayloadVersionRaw, rawJSON, len(rawJSON)},
		{"v3_s2", collectionBatchPayloadVersionS2, makeCompositeS2Payload(rawJSON), len(rawJSON)},
		{"v4_zstd", collectionBatchPayloadVersionZstd, makeCompositeZstdPayload(t, rawJSON), len(rawJSON)},
		{"v5_minlz", collectionBatchPayloadVersionMinLZ, makeCompositeMinLZPayload(t, rawJSON), len(rawJSON)},
		{"v6_bson_columnar_zstd", collectionBatchPayloadVersionBSONColumnarZstd, colZstd, int(binary.LittleEndian.Uint32(colZstd[2:6]))},
		{"v7_bson_columnar_minlz", collectionBatchPayloadVersionBSONColumnarMinLZ, colMinLZ, int(binary.LittleEndian.Uint32(colMinLZ[2:6]))},
	}

	for _, v := range variants {
		if gotVer := binary.LittleEndian.Uint16(v.payload[:2]); gotVer != v.ver {
			t.Fatalf("%s: got ver=%d want=%d", v.name, gotVer, v.ver)
		}
		gotLen, err := CollectionBatchDecodedPayloadLen(v.payload)
		if err != nil || gotLen != v.wantLen {
			t.Fatalf("%s: CollectionBatchDecodedPayloadLen=%d err=%v want=%d", v.name, gotLen, err, v.wantLen)
		}
		var lenErr error
		if allocs := testing.AllocsPerRun(20, func() { _, lenErr = CollectionBatchDecodedPayloadLen(v.payload) }); allocs != 0 || lenErr != nil {
			t.Fatalf("%s: CollectionBatchDecodedPayloadLen allocs=%v err=%v", v.name, allocs, lenErr)
		}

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
				planned, err := PlanCompositeMutationPayload(members)
				if err != nil {
					t.Fatalf("PlanCompositeMutationPayload(ver=%d): %v", v.ver, err)
				}
				raw, err := EncodeCompositeMutationPayloadTo(nil, members)
				if err != nil {
					t.Fatalf("EncodeCompositeMutationPayloadTo: %v", err)
				}
				if len(raw) != planned {
					t.Fatalf("len(raw)=%d planned=%d", len(raw), planned)
				}
				if err := ScanCompositeMutationPayload(raw, nil); err != nil {
					t.Fatalf("ScanCompositeMutationPayload: %v", err)
				}
				decoded, err := DecodeCompositeMutationPayloadView(raw)
				if err != nil || !reflect.DeepEqual(decoded, members) {
					t.Fatalf("DecodeCompositeMutationPayloadView: err=%v len=%d", err, len(decoded))
				}
				// Warm scratch pools and verify zero heap allocations for both planner
				// and validator (sync.Pool randomly drops entries under -race).
				if !commitlogRaceEnabled || v.ver == collectionBatchPayloadVersionRaw {
					var planErr error
					var planBytes int
					if allocs := testing.AllocsPerRun(20, func() { planBytes, planErr = PlanCompositeMutationPayload(members) }); allocs != 0 || planErr != nil || planBytes != planned {
						t.Fatalf("PlanCompositeMutationPayload(%s/%s) allocs=%v bytes=%d err=%v", v.name, tc.name, allocs, planBytes, planErr)
					}
					var scanErr error
					if allocs := testing.AllocsPerRun(20, func() { scanErr = ScanCompositeMutationPayload(raw, nil) }); allocs != 0 || scanErr != nil {
						t.Fatalf("ScanCompositeMutationPayload(%s/%s) allocs=%v err=%v", v.name, tc.name, allocs, scanErr)
					}
				}
			})
		}

		// DeleteBatchByID must continue rejecting compressed versions.
		if v.ver != collectionBatchPayloadVersionRaw {
			if _, err := PlanCompositeMutationPayload([]CompositeMutationMember{{
				Kind:          CommandKindCollectionDeleteBatchByID,
				PayloadFormat: PayloadFormatCollectionDeleteBatchByIDV1,
				Incarnation:   42,
				Payload:       v.payload,
			}}); !errors.Is(err, ErrCommandWALUnsupportedVersion) {
				t.Fatalf("DeleteBatchByID accepted %s (ver=%d): %v", v.name, v.ver, err)
			}
		}
	}

	// Version-2 colocated vector envelopes remain rejected for all collection batch kinds.
	for _, tc := range []struct {
		kind   CommandKind
		format PayloadFormat
	}{
		{CommandKindCollectionInsertBatchByID, PayloadFormatCollectionInsertBatchByIDV1},
		{CommandKindCollectionUpdateBatchByID, PayloadFormatCollectionUpdateBatchByIDV1},
		{CommandKindCollectionDeleteBatchByID, PayloadFormatCollectionDeleteBatchByIDV1},
	} {
		v2 := append([]byte(nil), rawJSON...)
		binary.LittleEndian.PutUint16(v2[:2], 2)
		if _, err := PlanCompositeMutationPayload([]CompositeMutationMember{{
			Kind:          tc.kind,
			PayloadFormat: tc.format,
			Incarnation:   42,
			Payload:       v2,
		}}); !errors.Is(err, ErrCommandWALUnsupportedVersion) {
			t.Fatalf("kind=%d accepted v2 payload: %v", tc.kind, err)
		}
		if _, err := CollectionBatchDecodedPayloadLen(v2); !errors.Is(err, ErrCommandWALUnsupportedVersion) {
			t.Fatalf("CollectionBatchDecodedPayloadLen accepted v2: %v", err)
		}
	}
}

func TestCompositeMutationDecodedBytesBound(t *testing.T) {
	// Raw header for collection "c" (1B) + 1 doc with id "a" (1B) = 10 + 1 + 8 + 1 = 20B overhead.
	const overhead = 20
	half := MaxCompositeMutationDecodedBytesV1 / 2

	exactSingleRaw := makeCompositeTestRawPayload(t, "c", MaxCompositeMutationDecodedBytesV1-overhead)
	exactSingleZstd := makeCompositeZstdPayload(t, exactSingleRaw)
	if len(exactSingleZstd) > MaxCompositeMutationPayloadBytesV1 {
		t.Fatalf("exact 16MiB ZSTD wire len %d exceeds cap %d", len(exactSingleZstd), MaxCompositeMutationPayloadBytesV1)
	}
	exactMember := []CompositeMutationMember{{
		Kind:          CommandKindCollectionInsertBatchByID,
		PayloadFormat: PayloadFormatCollectionInsertBatchByIDV1,
		Incarnation:   7,
		Payload:       exactSingleZstd,
	}}
	if _, err := PlanCompositeMutationPayload(exactMember); err != nil {
		t.Fatalf("exact 16MiB single member rejected by planner: %v", err)
	}
	exactWire, err := EncodeCompositeMutationPayloadTo(nil, exactMember)
	if err != nil {
		t.Fatalf("Encode exact 16MiB: %v", err)
	}
	if err := ScanCompositeMutationPayload(exactWire, nil); err != nil {
		t.Fatalf("exact 16MiB single member rejected by wire validator: %v", err)
	}

	overSingleRaw := makeCompositeTestRawPayload(t, "c", MaxCompositeMutationDecodedBytesV1+1-overhead)
	overSingleZstd := makeCompositeZstdPayload(t, overSingleRaw)
	overMember := []CompositeMutationMember{{
		Kind:          CommandKindCollectionInsertBatchByID,
		PayloadFormat: PayloadFormatCollectionInsertBatchByIDV1,
		Incarnation:   7,
		Payload:       overSingleZstd,
	}}
	if _, err := PlanCompositeMutationPayload(overMember); !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("16MiB+1 single member planner err=%v, want ErrRecordTooLarge", err)
	}
	// Construct a wire image bypassing the planner to prove validateCompositeMutationPayload also enforces the cap.
	overWire := make([]byte, compositeMutationHeaderBytesV1+compositeMutationMemberBytesV1+len(overSingleZstd))
	binary.LittleEndian.PutUint16(overWire[:2], 1)
	binary.LittleEndian.PutUint16(overWire[2:4], 1)
	binary.LittleEndian.PutUint16(overWire[4:6], uint16(CommandKindCollectionInsertBatchByID))
	binary.LittleEndian.PutUint16(overWire[6:8], uint16(PayloadFormatCollectionInsertBatchByIDV1))
	binary.LittleEndian.PutUint64(overWire[8:16], 7)
	binary.LittleEndian.PutUint32(overWire[16:20], uint32(len(overSingleZstd)))
	copy(overWire[20:], overSingleZstd)
	if err := ScanCompositeMutationPayload(overWire, nil); !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("16MiB+1 single member wire validator err=%v, want ErrRecordTooLarge", err)
	}

	// Cumulative bound across 2 members: 8MiB + 8MiB passes; 8MiB + (8MiB+1) fails.
	halfZstd := makeCompositeZstdPayload(t, makeCompositeTestRawPayload(t, "c", half-overhead))
	halfPlusOneZstd := makeCompositeZstdPayload(t, makeCompositeTestRawPayload(t, "c", half+1-overhead))
	twoExact := []CompositeMutationMember{
		{Kind: CommandKindCollectionUpdateBatchByID, PayloadFormat: PayloadFormatCollectionUpdateBatchByIDV1, Incarnation: 7, Payload: halfZstd},
		{Kind: CommandKindCollectionInsertBatchByID, PayloadFormat: PayloadFormatCollectionInsertBatchByIDV1, Incarnation: 8, Payload: halfZstd},
	}
	twoExactWire, err := EncodeCompositeMutationPayloadTo(nil, twoExact)
	if err != nil {
		t.Fatalf("twoExact (8MiB+8MiB) rejected: %v", err)
	}
	if err := ScanCompositeMutationPayload(twoExactWire, nil); err != nil {
		t.Fatalf("twoExact wire validator rejected: %v", err)
	}

	twoOver := []CompositeMutationMember{
		twoExact[0],
		{Kind: CommandKindCollectionInsertBatchByID, PayloadFormat: PayloadFormatCollectionInsertBatchByIDV1, Incarnation: 8, Payload: halfPlusOneZstd},
	}
	if _, err := PlanCompositeMutationPayload(twoOver); !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("twoOver (16MiB+1) planner err=%v, want ErrRecordTooLarge", err)
	}
	off := compositeMutationHeaderBytesV1
	twoOverWire := make([]byte, compositeMutationHeaderBytesV1+2*compositeMutationMemberBytesV1+len(twoOver[0].Payload)+len(twoOver[1].Payload))
	binary.LittleEndian.PutUint16(twoOverWire[:2], 1)
	binary.LittleEndian.PutUint16(twoOverWire[2:4], 2)
	for _, m := range twoOver {
		binary.LittleEndian.PutUint16(twoOverWire[off:off+2], uint16(m.Kind))
		binary.LittleEndian.PutUint16(twoOverWire[off+2:off+4], uint16(m.PayloadFormat))
		binary.LittleEndian.PutUint64(twoOverWire[off+4:off+12], m.Incarnation)
		binary.LittleEndian.PutUint32(twoOverWire[off+12:off+16], uint32(len(m.Payload)))
		off += compositeMutationMemberBytesV1
		copy(twoOverWire[off:], m.Payload)
		off += len(m.Payload)
	}
	if err := ScanCompositeMutationPayload(twoOverWire, nil); !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("twoOver (16MiB+1) wire validator err=%v, want ErrRecordTooLarge", err)
	}

	// Short/oversized header checks on CollectionBatchDecodedPayloadLen.
	if _, err := CollectionBatchDecodedPayloadLen([]byte{1}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("short raw len err=%v, want ErrCorrupt", err)
	}
	shortZstd := make([]byte, 5)
	binary.LittleEndian.PutUint16(shortZstd[:2], collectionBatchPayloadVersionZstd)
	if _, err := CollectionBatchDecodedPayloadLen(shortZstd); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("short zstd header err=%v, want ErrCorrupt", err)
	}
	hugeHdr := make([]byte, collectionBatchS2HeaderSize)
	binary.LittleEndian.PutUint16(hugeHdr[:2], collectionBatchPayloadVersionZstd)
	binary.LittleEndian.PutUint32(hugeHdr[2:6], uint32(collectionBatchS2MaxDecodedBytes+1))
	if _, err := CollectionBatchDecodedPayloadLen(hugeHdr); !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("huge zstd header err=%v, want ErrRecordTooLarge", err)
	}
}
