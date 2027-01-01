package commitlog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/tree-db/minlz"
	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/internal/compresspolicy"
)

func makeBSONColumnarTestDocs(t *testing.T, n int) []CollectionDocument {
	t.Helper()
	cities := []string{"austin", "boston", "chicago", "denver", "miami", "seattle", "newyork", "atlanta"}
	docs := make([]CollectionDocument, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("doc-%08d", i)
		oid := bson.ObjectID{byte(i), byte(i >> 8), 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
		dec, _ := bson.ParseDecimal128(fmt.Sprintf("%d.%02d", i, i%100))
		d := bson.D{
			{Key: "_id", Value: id},
			{Key: "email", Value: fmt.Sprintf("user-%08d@example.com", i)},
			{Key: "city", Value: cities[i%len(cities)]},
			{Key: "age", Value: int64(18 + (i % 70))},
			{Key: "rank", Value: int32(i)},
			{Key: "active", Value: i%2 == 0},
			{Key: "score", Value: float64(i%1000) / 10.0},
			{Key: "oid", Value: oid},
			{Key: "bin", Value: bson.Binary{Subtype: 0x04, Data: []byte(fmt.Sprintf("b%04d", i%1024))}},
			{Key: "dt", Value: bson.DateTime(1700000000000 + int64(i)*1000)},
			{Key: "ts", Value: bson.Timestamp{T: uint32(1700000000 + i), I: 1}},
			{Key: "nilv", Value: nil},
			{Key: "dec", Value: dec},
			{Key: "tags", Value: bson.A{cities[i%len(cities)], fmt.Sprintf("bucket-%02d", i%32)}},
			{Key: "profile", Value: bson.D{{Key: "rank", Value: int32(i % 1000)}, {Key: "bio", Value: "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}}},
			{Key: "payload", Value: fmt.Sprintf("record-%08d-%s-payload-padding-0123456789", i, cities[i%len(cities)])},
		}
		for k := 3; k < 20; k++ {
			d = append(d, bson.E{
				Key:   fmt.Sprintf("idx_f%02d", k),
				Value: fmt.Sprintf("v%02d-%08d", k, (i*31+k*17)%100000),
			})
		}
		raw, err := bson.Marshal(d)
		if err != nil {
			t.Fatalf("bson.Marshal(%d): %v", i, err)
		}
		docs[i] = CollectionDocument{ID: []byte(id), Document: raw}
	}
	return docs
}

func TestCollectionBatchBSONColumnarV7AndV6RoundTripAndExactBytes(t *testing.T) {
	for _, count := range []int{256, 600} {
		t.Run(fmt.Sprintf("n=%d", count), func(t *testing.T) {
			docs := makeBSONColumnarTestDocs(t, count)
			rawV1, err := EncodeCollectionInsertBatchByIDPayload("orders", docs)
			if err != nil {
				t.Fatalf("EncodeCollectionInsertBatchByIDPayload: %v", err)
			}
			v4 := encodeCollectionInsertBatchZstdTo(nil, rawV1, len(rawV1))

			// Explicit fast policy emits v7 (BSON-columnar MinLZ SIMD).
			dst := make([]byte, 0, len(rawV1)+64)
			compV7, err := EncodeCollectionInsertBatchByIDPayloadWithPolicyTo(dst, "orders", docs, compresspolicy.GoalWriteSpeed, compresspolicy.DurabilityStrictFsync)
			if err != nil {
				t.Fatalf("EncodeCollectionInsertBatchByIDPayloadWithPolicyTo: %v", err)
			}
			if got := binary.LittleEndian.Uint16(compV7[:2]); got != collectionBatchPayloadVersionBSONColumnarMinLZ {
				t.Fatalf("payload version=%d want %d (v7 BSON-columnar MinLZ)", got, collectionBatchPayloadVersionBSONColumnarMinLZ)
			}
			if len(compV7) >= len(rawV1)/2 {
				t.Fatalf("expected v7 BSON-columnar (%d B) to achieve >2x compression vs raw (%d B)", len(compV7), len(rawV1))
			}

			// v6 (BSON-columnar Zstd) remains supported for encode fallback and replay compatibility.
			compV6, ok := tryEncodeCollectionInsertBatchBSONColumnarZstdTo(nil, "orders", docs, len(rawV1))
			if !ok {
				t.Fatalf("tryEncodeCollectionInsertBatchBSONColumnarZstdTo returned ok=false")
			}
			if got := binary.LittleEndian.Uint16(compV6[:2]); got != collectionBatchPayloadVersionBSONColumnarZstd {
				t.Fatalf("v6 version=%d want %d", got, collectionBatchPayloadVersionBSONColumnarZstd)
			}
			if len(compV6) >= len(v4) {
				t.Fatalf("expected v6 BSON-columnar (%d B) to be smaller than v4 Zstd (%d B)", len(compV6), len(v4))
			}

			for _, tc := range []struct {
				name string
				buf  []byte
			}{
				{name: "v7", buf: compV7},
				{name: "v6", buf: compV6},
			} {
				if err := validateCollectionInsertBatchByIDPayload(tc.buf); err != nil {
					t.Fatalf("validateCollectionInsertBatchByIDPayload(%s): %v", tc.name, err)
				}
				decoded, err := DecodeCollectionInsertBatchByIDPayload(tc.buf)
				if err != nil {
					t.Fatalf("DecodeCollectionInsertBatchByIDPayload(%s): %v", tc.name, err)
				}
				if decoded.Collection != "orders" || len(decoded.Documents) != len(docs) {
					t.Fatalf("%s decoded collection=%q len=%d want orders/%d", tc.name, decoded.Collection, len(decoded.Documents), len(docs))
				}
				for i := range docs {
					if !bytes.Equal(decoded.Documents[i].ID, docs[i].ID) {
						t.Fatalf("%s doc[%d] ID mismatch: got %q want %q", tc.name, i, decoded.Documents[i].ID, docs[i].ID)
					}
					if !bytes.Equal(decoded.Documents[i].Document, docs[i].Document) {
						t.Fatalf("%s doc[%d] BSON byte mismatch (got len=%d want len=%d)", tc.name, i, len(decoded.Documents[i].Document), len(docs[i].Document))
					}
				}
			}
		})
	}
}

func TestCollectionBatchBSONColumnarV6FallbackOnHeterogeneousOrNestedOrJSON(t *testing.T) {
	// 1. Heterogeneous BSON (different field in last doc) -> falls back to v5 MinLZ under GoalAuto (#2487).
	docs := makeBSONColumnarTestDocs(t, 128)
	extraDoc, err := bson.Marshal(bson.D{{Key: "_id", Value: "doc-99999999"}, {Key: "other", Value: "x"}})
	if err != nil {
		t.Fatal(err)
	}
	docs[len(docs)-1] = CollectionDocument{ID: []byte("doc-99999999"), Document: extraDoc}
	comp, err := EncodeCollectionInsertBatchByIDPayloadCompressedTo(nil, "orders", docs)
	if err != nil {
		t.Fatalf("heterogeneous encode: %v", err)
	}
	if got := binary.LittleEndian.Uint16(comp[:2]); got != collectionBatchPayloadVersionMinLZ {
		t.Fatalf("heterogeneous version=%d want %d (v5 fallback)", got, collectionBatchPayloadVersionMinLZ)
	}
	decoded, err := DecodeCollectionInsertBatchByIDPayload(comp)
	if err != nil || len(decoded.Documents) != len(docs) || !bytes.Equal(decoded.Documents[len(docs)-1].Document, extraDoc) {
		t.Fatalf("heterogeneous decode failed: err=%v len=%d", err, len(decoded.Documents))
	}

	// 2. Unsupported BSON type (Regex 0x0B) -> falls back cleanly to v5 MinLZ under GoalAuto (#2487).
	regexDocs := make([]CollectionDocument, 256)
	for i := range regexDocs {
		id := fmt.Sprintf("r-%06d", i)
		raw, err := bson.Marshal(bson.D{
			{Key: "_id", Value: id},
			{Key: "pattern", Value: bson.Regex{Pattern: "^foo.*", Options: "i"}},
			{Key: "body", Value: fmt.Sprintf("regex-payload-padding-0123456789-%06d", i)},
		})
		if err != nil {
			t.Fatal(err)
		}
		regexDocs[i] = CollectionDocument{ID: []byte(id), Document: raw}
	}
	compRegex, err := EncodeCollectionInsertBatchByIDPayloadCompressedTo(nil, "regex", regexDocs)
	if err != nil {
		t.Fatalf("regex encode: %v", err)
	}
	if got := binary.LittleEndian.Uint16(compRegex[:2]); got != collectionBatchPayloadVersionMinLZ {
		t.Fatalf("regex version=%d want %d (v5 fallback)", got, collectionBatchPayloadVersionMinLZ)
	}
}

func TestCollectionBatchBSONColumnarV7AndV6RejectCorruptionFailClosed(t *testing.T) {
	docs := makeBSONColumnarTestDocs(t, 64)
	rawV1, err := EncodeCollectionInsertBatchByIDPayload("orders", docs)
	if err != nil {
		t.Fatal(err)
	}
	compV7, err := EncodeCollectionInsertBatchByIDPayloadWithPolicyTo(nil, "orders", docs, compresspolicy.GoalWriteSpeed, compresspolicy.DurabilityStrictFsync)
	if err != nil {
		t.Fatal(err)
	}
	if got := binary.LittleEndian.Uint16(compV7[:2]); got != collectionBatchPayloadVersionBSONColumnarMinLZ {
		t.Fatalf("v7 version=%d want 7", got)
	}
	compV6, ok := tryEncodeCollectionInsertBatchBSONColumnarZstdTo(nil, "orders", docs, len(rawV1))
	if !ok || binary.LittleEndian.Uint16(compV6[:2]) != collectionBatchPayloadVersionBSONColumnarZstd {
		t.Fatalf("expected valid v6 payload")
	}

	for _, tc := range []struct {
		name string
		comp []byte
	}{
		{name: "v7", comp: compV7},
		{name: "v6", comp: compV6},
	} {
		// Truncated header
		if _, err := DecodeCollectionInsertBatchByIDPayload(tc.comp[:4]); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s truncated header err=%v want ErrCorrupt", tc.name, err)
		}
		// Too-small UncompressedLen (< 12)
		tooSmall := append([]byte(nil), tc.comp...)
		binary.LittleEndian.PutUint32(tooSmall[2:6], 11)
		if _, err := DecodeCollectionInsertBatchByIDPayload(tooSmall); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s small uncompressedLen err=%v want ErrCorrupt", tc.name, err)
		}
		if err := validateCollectionInsertBatchByIDPayload(tooSmall); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s validate small uncompressedLen err=%v want ErrCorrupt", tc.name, err)
		}
		// Oversized UncompressedLen (> 128 MiB) -> ErrRecordTooLarge
		tooBig := append([]byte(nil), tc.comp...)
		binary.LittleEndian.PutUint32(tooBig[2:6], uint32(collectionBatchS2MaxDecodedBytes+1))
		if _, err := DecodeCollectionInsertBatchByIDPayload(tooBig); !errors.Is(err, ErrRecordTooLarge) {
			t.Fatalf("%s oversized uncompressedLen err=%v want ErrRecordTooLarge", tc.name, err)
		}
		if err := validateCollectionInsertBatchByIDPayload(tooBig); !errors.Is(err, ErrRecordTooLarge) {
			t.Fatalf("%s validate oversized uncompressedLen err=%v want ErrRecordTooLarge", tc.name, err)
		}
		// Corrupted compressed body
		badBody := append([]byte(nil), tc.comp...)
		badBody[len(badBody)-1] ^= 0xff
		if _, err := DecodeCollectionInsertBatchByIDPayload(badBody); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s corrupted body err=%v want ErrCorrupt", tc.name, err)
		}
		if err := validateCollectionInsertBatchByIDPayload(badBody); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s validate corrupted body err=%v want ErrCorrupt", tc.name, err)
		}
	}
	// v7 UncompressedLen > minlz.MaxBlockSize (8 MiB) -> ErrCorrupt before allocation.
	overBlock := append([]byte(nil), compV7...)
	binary.LittleEndian.PutUint32(overBlock[2:6], uint32((8<<20)+1))
	if _, err := DecodeCollectionInsertBatchByIDPayload(overBlock); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("v7 over MaxBlockSize decode err=%v want ErrCorrupt", err)
	}
	if err := validateCollectionInsertBatchByIDPayload(overBlock); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("v7 over MaxBlockSize validate err=%v want ErrCorrupt", err)
	}
	// Corrupted inner version
	badInner := make([]byte, 32)
	binary.LittleEndian.PutUint16(badInner[0:2], 99)
	if _, _, err := decodeCollectionInsertBatchBSONColumnarToRaw(badInner); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("bad inner version err=%v want ErrCorrupt", err)
	}
	if err := validateCollectionInsertBatchBSONColumnar(badInner); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("validate bad inner version err=%v want ErrCorrupt", err)
	}

	// Inflated DocumentCount in a tiny body must fail closed BEFORE allocating.
	inflated := make([]byte, 0, 32)
	inflated = binary.LittleEndian.AppendUint16(inflated, collectionBatchBSONColumnarInnerVersion)
	inflated = binary.LittleEndian.AppendUint32(inflated, 1)          // colLen
	inflated = binary.LittleEndian.AppendUint32(inflated, 0x7fffffff) // huge docCount
	inflated = binary.LittleEndian.AppendUint16(inflated, 1)          // fieldCount
	inflated = append(inflated, 'c')                                  // collection
	inflated = append(inflated, 0x08)                                 // bool field
	inflated = binary.LittleEndian.AppendUint16(inflated, 1)          // keyLen
	inflated = append(inflated, 'a')                                  // key
	if _, _, err := decodeCollectionInsertBatchBSONColumnarToRaw(inflated); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("inflated docCount decode err=%v want ErrCorrupt", err)
	}
	if err := validateCollectionInsertBatchBSONColumnar(inflated); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("inflated docCount validate err=%v want ErrCorrupt", err)
	}
}

func TestCollectionBatchBSONColumnarEdgeCasesAndSlowPaths(t *testing.T) {
	t.Run("tiny_single_field_all_hdr_modes_and_overflow_varlen", func(t *testing.T) {
		// Exercise hl=3..40, all string copy buckets (1..3, 4..7, 8..16, 17..32, >32, >=128),
		// huge growth from tiny doc0 forcing arena slow-path reallocation, and long IDs >= 128B.
		const n = 600
		docs := make([]CollectionDocument, n)
		for i := 0; i < n; i++ {
			id := fmt.Sprintf("id-%06d", i)
			if i >= 550 {
				// >128B ID to exercise appendBSONColumnarIDSlow
				id = fmt.Sprintf("id-%06d-%s", i, string(bytes.Repeat([]byte("x"), 140)))
			}
			var sVar string
			switch {
			case i == 0:
				sVar = "" // doc0 tiny to force arena overflow on later docs
			case i%7 == 0:
				sVar = "a" // len+NUL = 2
			case i%7 == 1:
				sVar = "ab" // len+NUL = 3
			case i%7 == 2:
				sVar = "abcde" // len+NUL = 6 (4..7)
			case i%7 == 3:
				sVar = "0123456789ab" // len+NUL = 13 (8..16)
			case i%7 == 4:
				sVar = "0123456789abcdefghijklmno" // len+NUL = 26 (17..32)
			case i%7 == 5:
				sVar = string(bytes.Repeat([]byte("m"), 90)) // >32, <128
			default:
				sVar = string(bytes.Repeat([]byte("L"), 220)) // >=128 uvarint slow path
			}
			var subdoc bson.D
			if i == 0 {
				subdoc = bson.D{{Key: "k", Value: int32(1)}}
			} else {
				subdoc = bson.D{{Key: "k", Value: int32(i)}, {Key: "p", Value: string(bytes.Repeat([]byte("z"), (i%160)+1))}}
			}
			var binData []byte
			if i == 0 {
				binData = []byte{}
			} else {
				binData = bytes.Repeat([]byte{byte(i)}, (i%150)+1)
			}
			d := bson.D{
				{Key: "a", Value: i%2 == 0},                                                // hl=3, fixed1
				{Key: "k6char", Value: int32(i)},                                           // hl=8, fixed4
				{Key: "k7chars", Value: sVar},                                              // hl=9, string
				{Key: "k8chars_", Value: int64(i * 100)},                                   // hl=10, fixed8 (hdrMode16)
				{Key: "k14chars______", Value: float64(i) * 0.5},                           // hl=16, fixed8 (hdrMode16)
				{Key: "k15chars_______", Value: sVar},                                      // hl=17, string (hdrModeBytes)
				{Key: "very_long_field_name_exceeding_sixteen_bytes_total", Value: subdoc}, // hl=50, subdoc
				{Key: "b", Value: bson.Binary{Subtype: 0x00, Data: binData}},               // hl=3, binary
				{Key: "o", Value: bson.ObjectID{byte(i), 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}},
				{Key: "n", Value: nil}, // last column null with hl=3 (minRem < 8!)
			}
			raw, err := bson.Marshal(d)
			if err != nil {
				t.Fatalf("bson.Marshal(%d): %v", i, err)
			}
			docs[i] = CollectionDocument{ID: []byte(id), Document: raw}
		}

		rawV1, err := EncodeCollectionInsertBatchByIDPayload("edge", docs)
		if err != nil {
			t.Fatalf("EncodeCollectionInsertBatchByIDPayload: %v", err)
		}
		compV7, ok := tryEncodeCollectionInsertBatchBSONColumnarMinLZTo(nil, "edge", docs, len(rawV1))
		if !ok {
			t.Fatalf("expected v7 columnar encode to succeed")
		}
		if err := validateCollectionInsertBatchByIDPayload(compV7); err != nil {
			t.Fatalf("validate v7: %v", err)
		}
		dec, err := DecodeCollectionInsertBatchByIDPayload(compV7)
		if err != nil {
			t.Fatalf("decode v7: %v", err)
		}
		if len(dec.Documents) != len(docs) {
			t.Fatalf("decoded len=%d want %d", len(dec.Documents), len(docs))
		}
		for i := range docs {
			if !bytes.Equal(dec.Documents[i].ID, docs[i].ID) {
				t.Fatalf("doc[%d] ID mismatch", i)
			}
			if !bytes.Equal(dec.Documents[i].Document, docs[i].Document) {
				t.Fatalf("doc[%d] BSON mismatch (got %d want %d)", i, len(dec.Documents[i].Document), len(docs[i].Document))
			}
		}
	})

	t.Run("single_short_bool_field_last_col_minRem_lt_8", func(t *testing.T) {
		docs := make([]CollectionDocument, 10)
		for i := range docs {
			id := fmt.Sprintf("s-%04d", i)
			raw, err := bson.Marshal(bson.D{{Key: "a", Value: i%2 == 0}})
			if err != nil {
				t.Fatal(err)
			}
			docs[i] = CollectionDocument{ID: []byte(id), Document: raw}
		}
		s := acquireBSONColumnarScratch()
		defer releaseBSONColumnarScratch(s)
		rawV1, err := EncodeCollectionInsertBatchByIDPayload("tiny", docs)
		if err != nil {
			t.Fatal(err)
		}
		body, ok := buildBSONColumnarBody(s, "tiny", docs, len(rawV1))
		if !ok {
			t.Fatalf("expected buildBSONColumnarBody to succeed on 1-field bool docs")
		}
		if err := validateCollectionInsertBatchBSONColumnar(body); err != nil {
			t.Fatalf("validate: %v", err)
		}
		rawDec, scratch, err := decodeCollectionInsertBatchBSONColumnarToRaw(body)
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		defer releaseCollectionBatchScratch(&collectionBatchRawScratchPool, scratch)
		if !bytes.Equal(rawDec, rawV1) {
			t.Fatalf("decoded raw mismatch")
		}
	})

	t.Run("four_shard_1500_docs_and_shard_mismatch_fallback", func(t *testing.T) {
		docs := makeBSONColumnarTestDocs(t, 1500)
		rawV1, err := EncodeCollectionInsertBatchByIDPayload("orders", docs)
		if err != nil {
			t.Fatalf("EncodeCollectionInsertBatchByIDPayload: %v", err)
		}
		comp, err := EncodeCollectionInsertBatchByIDPayloadWithPolicyTo(nil, "orders", docs, compresspolicy.GoalWriteSpeed, compresspolicy.DurabilityStrictFsync)
		if err != nil {
			t.Fatalf("EncodeCollectionInsertBatchByIDPayloadWithPolicyTo: %v", err)
		}
		if got := binary.LittleEndian.Uint16(comp[:2]); got != collectionBatchPayloadVersionBSONColumnarMinLZ {
			t.Fatalf("version=%d want %d", got, collectionBatchPayloadVersionBSONColumnarMinLZ)
		}
		if err := validateCollectionInsertBatchByIDPayload(comp); err != nil {
			t.Fatalf("validate: %v", err)
		}
		dec, err := DecodeCollectionInsertBatchByIDPayload(comp)
		if err != nil || len(dec.Documents) != len(docs) {
			t.Fatalf("decode failed: err=%v len=%d", err, len(dec.Documents))
		}
		for i := range docs {
			if !bytes.Equal(dec.Documents[i].ID, docs[i].ID) || !bytes.Equal(dec.Documents[i].Document, docs[i].Document) {
				t.Fatalf("doc[%d] mismatch after 4-shard round trip", i)
			}
		}

		// Corrupt schema in each of the 4 shards -> must cleanly fall back to v4 Zstd.
		extraDoc, err := bson.Marshal(bson.D{{Key: "_id", Value: "bad"}, {Key: "extra", Value: int32(1)}})
		if err != nil {
			t.Fatal(err)
		}
		for _, badIdx := range []int{10, 400, 800, 1490} {
			badDocs := append([]CollectionDocument(nil), docs...)
			badDocs[badIdx].Document = extraDoc
			out, ok := tryEncodeCollectionInsertBatchBSONColumnarMinLZTo(nil, "orders", badDocs, len(rawV1))
			if ok || out != nil {
				t.Fatalf("badIdx=%d expected columnar fallback ok=false, got ok=%v len=%d", badIdx, ok, len(out))
			}
		}
	})
}

func TestCollectionBatchBSONColumnarMalformedDocsAndScratchHygiene(t *testing.T) {
	wrapRawBSON := func(body []byte) []byte {
		out := make([]byte, 4+len(body)+1)
		binary.LittleEndian.PutUint32(out[0:4], uint32(len(out)))
		copy(out[4:], body)
		out[len(out)-1] = 0
		return out
	}

	t.Run("malformed_doc0_crafted_32bit_overflow_lengths", func(t *testing.T) {
		for _, typ := range []byte{0x02, 0x03, 0x04, 0x05} {
			for _, badLen := range []uint32{0, 4, 6, 0x7ffffffa, 0x7fffffff, 0xffffffff} {
				if typ == 0x05 && badLen <= 4 {
					continue // 1B subtype + 4B trailing bytes make l=0..4 valid for binary (l=0 has trailing garbage so fails pos!=end, l=4 is exact)
				}
				if typ == 0x02 && badLen == 4 {
					continue // 4B string + NUL fits within the 5 trailing NUL bytes
				}
				var body []byte
				body = append(body, typ, 'k', 0)
				body = binary.LittleEndian.AppendUint32(body, badLen)
				body = append(body, 0, 0, 0, 0, 0)
				doc0 := wrapRawBSON(body)
				s := acquireBSONColumnarScratch()
				if _, _, _, ok := parseBSONColumnarSchema(doc0, s.specs, s.coldSpecs); ok {
					releaseBSONColumnarScratch(s)
					t.Fatalf("typ=0x%02x badLen=0x%x unexpectedly parsed as valid schema", typ, badLen)
				}
				releaseBSONColumnarScratch(s)
			}
		}
	})

	t.Run("malformed_subsequent_docs_all_specialized_ops_no_panic", func(t *testing.T) {
		// Construct a valid doc0 exercising every specialized sp.op:
		// bsonOpHdr8String, bsonOpHdr9String, bsonOpHdr8Fixed8, bsonOpHdr8Fixed4,
		// bsonOpHdr8Fixed1, bsonOpHdr8Fixed12, bsonOpHdr16Fixed8, bsonOpGeneric (subdoc/binary/null).
		oid := bson.ObjectID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}
		doc0, err := bson.Marshal(bson.D{
			{Key: "s8", Value: "hello"},                        // bsonOpHdr8String (hl=4)
			{Key: "idx_f00", Value: "v00-00000001"},            // bsonOpHdr9String (hl=9)
			{Key: "age", Value: int64(42)},                     // bsonOpHdr8Fixed8 (hl=5)
			{Key: "rank", Value: int32(7)},                     // bsonOpHdr8Fixed4 (hl=6)
			{Key: "flag", Value: true},                         // bsonOpHdr8Fixed1 (hl=6)
			{Key: "oid", Value: oid},                           // bsonOpHdr8Fixed12 (hl=5)
			{Key: "created_at", Value: bson.DateTime(1700000)}, // bsonOpHdr16Fixed8 (hl=12)
			{Key: "sub", Value: bson.D{{Key: "x", Value: int32(1)}}},
			{Key: "bin", Value: bson.Binary{Subtype: 0, Data: []byte("abc")}},
			{Key: "nilv", Value: nil},
		})
		if err != nil {
			t.Fatal(err)
		}

		// Collect field byte offsets inside doc0 so we can truncate/corrupt right at every op.
		var fieldOffsets []int
		p := 4
		end := len(doc0) - 1
		for p < end {
			fieldOffsets = append(fieldOffsets, p)
			typ := doc0[p]
			p++
			z := bytes.IndexByte(doc0[p:end], 0)
			p += z + 1
			if w := bsonColumnarFixedWidth(typ); w >= 0 {
				p += w
				continue
			}
			l := int(binary.LittleEndian.Uint32(doc0[p : p+4]))
			switch typ {
			case 0x02:
				p += 4 + l
			case 0x03, 0x04:
				p += l
			case 0x05:
				p += 5 + l
			}
		}

		var badDocs [][]byte
		// Truncate at exact tight remainders e-p == 0, 3, 7, 8, 9, 13, 14 for every field start.
		for _, fOff := range fieldOffsets {
			for _, rem := range []int{0, 3, 7, 8, 9, 13, 14} {
				cut := fOff - 4 + rem
				if cut >= 0 && cut <= len(doc0)-5 {
					badDocs = append(badDocs, wrapRawBSON(doc0[4:4+cut]))
				}
			}
		}
		// Craft bad l32 values (0, 0x7ffffffa, 0xffffffff) and non-NUL terminators on string/subdoc/binary.
		for _, fOff := range fieldOffsets {
			typ := doc0[fOff]
			if typ != 0x02 && typ != 0x03 && typ != 0x04 && typ != 0x05 {
				continue
			}
			z := bytes.IndexByte(doc0[fOff+1:end], 0)
			lenOff := fOff + 1 + z + 1
			for _, badL := range []uint32{0, 0x7ffffffa, 0xffffffff} {
				if typ == 0x05 && badL == 0 {
					continue
				}
				corrupt := append([]byte(nil), doc0...)
				binary.LittleEndian.PutUint32(corrupt[lenOff:lenOff+4], badL)
				badDocs = append(badDocs, corrupt)
			}
			if typ == 0x02 {
				l := int(binary.LittleEndian.Uint32(doc0[lenOff : lenOff+4]))
				corrupt := append([]byte(nil), doc0...)
				corrupt[lenOff+4+l-1] = 'X' // non-NUL string terminator
				badDocs = append(badDocs, corrupt)
			}
			if typ == 0x03 || typ == 0x04 {
				l := int(binary.LittleEndian.Uint32(doc0[lenOff : lenOff+4]))
				corrupt := append([]byte(nil), doc0...)
				corrupt[lenOff+l-1] = 'X' // non-NUL subdoc terminator
				badDocs = append(badDocs, corrupt)
			}
		}

		for idx, bad := range badDocs {
			batch := []CollectionDocument{
				{ID: []byte("doc-0001"), Document: doc0},
				{ID: []byte("doc-0002"), Document: bad},
			}
			rawTotal := 10 + len("edge") + 8 + len(batch[0].ID) + len(batch[0].Document) + 8 + len(batch[1].ID) + len(batch[1].Document)
			s := acquireBSONColumnarScratch()
			body, ok := buildBSONColumnarBody(s, "edge", batch, rawTotal)
			releaseBSONColumnarScratch(s)
			if ok || body != nil {
				t.Fatalf("malformed case #%d unexpectedly succeeded (len=%d)", idx, len(body))
			}
		}

		// rawTotal <= 0 must fail closed cleanly without uint64 underflow wrap.
		validBatch := []CollectionDocument{
			{ID: []byte("doc-0001"), Document: doc0},
			{ID: []byte("doc-0002"), Document: doc0},
		}
		for _, badRawTotal := range []int{0, -1, -1024} {
			s := acquireBSONColumnarScratch()
			body, ok := buildBSONColumnarBody(s, "edge", validBatch, badRawTotal)
			releaseBSONColumnarScratch(s)
			if ok || body != nil {
				t.Fatalf("rawTotal=%d unexpectedly succeeded", badRawTotal)
			}
		}
	})

	t.Run("release_clears_coldSpecs_full_capacity_after_failures", func(t *testing.T) {
		// 1. Failed parseBSONColumnarSchema (valid fields followed by unsupported Regex 0x0B).
		regexDoc, err := bson.Marshal(bson.D{
			{Key: "_id", Value: "r1"},
			{Key: "name", Value: "alice"},
			{Key: "re", Value: bson.Regex{Pattern: "^a", Options: "i"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		batchRegex := []CollectionDocument{
			{ID: []byte("r1"), Document: regexDoc},
			{ID: []byte("r2"), Document: regexDoc},
		}
		s := acquireBSONColumnarScratch()
		if _, ok := buildBSONColumnarBody(s, "c", batchRegex, 4096); ok {
			t.Fatal("expected regex schema to fail")
		}
		// Verify coldSpecs backing array actually received entries prior to release, then release clears all cap.
		releaseBSONColumnarScratch(s)
		// Inspect backing array of s via fresh slice up to cap (s was returned to ring/pool; allocate dedicated scratch for deterministic check).
		dedicated := bsonColumnarScratchPool.New().(*bsonColumnarEncodeScratch)
		if _, ok := buildBSONColumnarBody(dedicated, "c", batchRegex, 4096); ok {
			t.Fatal("expected regex schema to fail on dedicated scratch")
		}
		// Before release, len(dedicated.coldSpecs) == 0 while backing cap[0..1] held regexDoc slices.
		if len(dedicated.coldSpecs) != 0 {
			t.Fatalf("expected len(coldSpecs)==0 on parse failure, got %d", len(dedicated.coldSpecs))
		}
		releaseBSONColumnarScratch(dedicated)
		for i, entry := range dedicated.coldSpecs[:cap(dedicated.coldSpecs)] {
			if entry.hdr != nil || entry.key != nil {
				t.Fatalf("coldSpecs[%d] still pins caller slice after failed parseBSONColumnarSchema", i)
			}
		}

		// 2. Failed minDocBytes pre-check (valid doc0, undersized rawTotal).
		validDoc, err := bson.Marshal(bson.D{
			{Key: "_id", Value: "v1"},
			{Key: "email", Value: "a@b.com"},
		})
		if err != nil {
			t.Fatal(err)
		}
		dedicated2 := bsonColumnarScratchPool.New().(*bsonColumnarEncodeScratch)
		if _, ok := buildBSONColumnarBody(dedicated2, "c", []CollectionDocument{
			{ID: []byte("v1"), Document: validDoc},
			{ID: []byte("v2"), Document: validDoc},
		}, 10); ok {
			t.Fatal("expected minDocBytes pre-check to fail")
		}
		releaseBSONColumnarScratch(dedicated2)
		for i, entry := range dedicated2.coldSpecs[:cap(dedicated2.coldSpecs)] {
			if entry.hdr != nil || entry.key != nil {
				t.Fatalf("coldSpecs[%d] still pins caller slice after failed minDocBytes pre-check", i)
			}
		}
	})
}

func TestCollectionBatchBSONColumnarConcurrentRace(t *testing.T) {
	smallDocs := makeBSONColumnarTestDocs(t, 64)
	twoShardDocs := makeBSONColumnarTestDocs(t, 600)
	fourShardDocs := makeBSONColumnarTestDocs(t, 1500)
	fallbackDocs := append([]CollectionDocument(nil), twoShardDocs...)
	extraDoc, err := bson.Marshal(bson.D{{Key: "_id", Value: "doc-99999999"}, {Key: "other", Value: int32(1)}})
	if err != nil {
		t.Fatal(err)
	}
	fallbackDocs[len(fallbackDocs)-1] = CollectionDocument{ID: []byte("doc-99999999"), Document: extraDoc}

	batches := []struct {
		name      string
		docs      []CollectionDocument
		goal      compresspolicy.CompressionGoal
		wantVer   uint16
		checkFull bool
	}{
		{name: "1shard", docs: smallDocs, goal: compresspolicy.GoalWriteSpeed, wantVer: collectionBatchPayloadVersionBSONColumnarMinLZ, checkFull: true},
		{name: "2shard", docs: twoShardDocs, goal: compresspolicy.GoalWriteSpeed, wantVer: collectionBatchPayloadVersionBSONColumnarMinLZ, checkFull: true},
		{name: "4shard", docs: fourShardDocs, goal: compresspolicy.GoalBalanced, wantVer: collectionBatchPayloadVersionBSONColumnarZstd, checkFull: false},
		{name: "fallback", docs: fallbackDocs, goal: compresspolicy.GoalBalanced, wantVer: collectionBatchPayloadVersionZstd, checkFull: false},
	}

	const workers = 12
	const iters = 6
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var dst []byte
			for it := 0; it < iters; it++ {
				b := batches[(id+it)%len(batches)]
				comp, err := EncodeCollectionInsertBatchByIDPayloadWithPolicyTo(dst[:0], "orders", b.docs, b.goal, compresspolicy.DurabilityStrictFsync)
				if err != nil {
					errCh <- fmt.Errorf("worker %d %s encode: %w", id, b.name, err)
					return
				}
				dst = comp
				if got := binary.LittleEndian.Uint16(comp[:2]); got != b.wantVer {
					errCh <- fmt.Errorf("worker %d %s version=%d want %d", id, b.name, got, b.wantVer)
					return
				}
				if err := validateCollectionInsertBatchByIDPayload(comp); err != nil {
					errCh <- fmt.Errorf("worker %d %s validate: %w", id, b.name, err)
					return
				}
				if it == 0 {
					dec, err := DecodeCollectionInsertBatchByIDPayload(comp)
					if err != nil || len(dec.Documents) != len(b.docs) {
						errCh <- fmt.Errorf("worker %d %s decode: err=%v len=%d", id, b.name, err, len(dec.Documents))
						return
					}
					if b.checkFull {
						for i := range b.docs {
							if !bytes.Equal(dec.Documents[i].ID, b.docs[i].ID) || !bytes.Equal(dec.Documents[i].Document, b.docs[i].Document) {
								errCh <- fmt.Errorf("worker %d %s doc[%d] mismatch", id, b.name, i)
								return
							}
						}
					} else {
						last := len(b.docs) - 1
						if !bytes.Equal(dec.Documents[last].Document, b.docs[last].Document) {
							errCh <- fmt.Errorf("worker %d %s last doc mismatch", id, b.name)
							return
						}
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func w7ColMake37FieldTestDocs(t *testing.T, n int) []CollectionDocument {
	t.Helper()
	cities := []string{"austin", "boston", "chicago", "denver", "miami", "seattle", "newyork", "atlanta"}
	bio := strings.Repeat("x", 96)
	docs := make([]CollectionDocument, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("doc-%08d", i)
		city := cities[i%len(cities)]
		d := make(bson.D, 0, 37)
		d = append(d,
			bson.E{Key: "_id", Value: id},
			bson.E{Key: "email", Value: fmt.Sprintf("user-%08d@example.com", i)},
			bson.E{Key: "city", Value: city},
			bson.E{Key: "age", Value: int64(18 + (i % 67))},
			bson.E{Key: "active", Value: i%2 == 0},
			bson.E{Key: "score", Value: float64(i%1000) / 10.0},
			bson.E{Key: "tags", Value: bson.A{city, fmt.Sprintf("bucket-%02d", i%32)}},
			bson.E{Key: "profile", Value: bson.D{
				{Key: "rank", Value: int32(i % 1000)},
				{Key: "bio", Value: bio},
			}},
		)
		for k := 3; k < 32; k++ {
			d = append(d, bson.E{
				Key:   fmt.Sprintf("idx_f%02d", k),
				Value: fmt.Sprintf("v%02d-%06d", k, (i*(k*31+17))%10000),
			})
		}
		raw, err := bson.Marshal(d)
		if err != nil {
			t.Fatalf("bson.Marshal(%d): %v", i, err)
		}
		docs[i] = CollectionDocument{ID: []byte(id), Document: raw}
	}
	return docs
}

func TestCollectionBatchBSONColumnarW7_37FieldsAndSpecializedOpsParity(t *testing.T) {
	t.Run("2500x37_lossless_v7_roundtrip", func(t *testing.T) {
		docs := w7ColMake37FieldTestDocs(t, 2500)
		// Pass a small dst (typical ~100 KiB compressed buffer, smaller than maxComp)
		// to exercise the scratch-owned compBuf path.
		dst := make([]byte, 0, 128<<10)
		comp, err := EncodeCollectionInsertBatchByIDPayloadWithPolicyTo(dst, "orders", docs, compresspolicy.GoalWriteSpeed, compresspolicy.DurabilityStrictFsync)
		if err != nil {
			t.Fatalf("EncodeCollectionInsertBatchByIDPayloadWithPolicyTo: %v", err)
		}
		if got := binary.LittleEndian.Uint16(comp[:2]); got != collectionBatchPayloadVersionBSONColumnarMinLZ {
			t.Fatalf("version=%d want %d", got, collectionBatchPayloadVersionBSONColumnarMinLZ)
		}
		if err := validateCollectionInsertBatchByIDPayload(comp); err != nil {
			t.Fatalf("validate: %v", err)
		}
		dec, err := DecodeCollectionInsertBatchByIDPayload(comp)
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		if dec.Collection != "orders" || len(dec.Documents) != len(docs) {
			t.Fatalf("decoded collection=%q len=%d want orders/%d", dec.Collection, len(dec.Documents), len(docs))
		}
		for i := range docs {
			if !bytes.Equal(dec.Documents[i].ID, docs[i].ID) || !bytes.Equal(dec.Documents[i].Document, docs[i].Document) {
				t.Fatalf("doc[%d] mismatch", i)
			}
		}
	})

	t.Run("hdr9_8to15_mixed_lengths_and_hdr16_string_and_subdocs", func(t *testing.T) {
		const n = 300
		docs := make([]CollectionDocument, n)
		for i := 0; i < n; i++ {
			id := fmt.Sprintf("mix-%06d", i)
			// doc0 establishes expLen in 8..15 for idx_a/idx_b/idx_c (hl=9),
			// while later docs vary lengths (0, 2, 7, 8, 11, 15, 24, 150) to
			// exercise fast-run exit, single-col fallback, and fast-run re-entry.
			fA := "aaaaaaaaaa" // l=11
			fB := "bbbbbbbbbbbb"
			fC := "ccccccccccc"
			switch i % 8 {
			case 1:
				fA = ""
				fC = "c"
			case 2:
				fB = "short"
			case 3:
				fA = "1234567" // l=8
				fB = "12345678901234"
			case 4:
				fB = "longer-than-15-bytes-string-value"
			case 5:
				fA = strings.Repeat("A", 160) // >128B uvarint slow path
			case 6:
				fC = strings.Repeat("C", 40)
			}
			tenant := fmt.Sprintf("tenant-%03d", i%64)
			if i%11 == 0 {
				tenant = "t"
			} else if i%11 == 5 {
				tenant = strings.Repeat("T", 140)
			}
			d := bson.D{
				{Key: "_id", Value: id},
				{Key: "tenant_id", Value: tenant}, // hl=11 -> bsonOpHdr16String
				{Key: "currency_c", Value: "USD"}, // hl=12 -> bsonOpHdr16String
				{Key: "tags", Value: bson.A{"a", fmt.Sprintf("tag-%d", i%100)}},
				{Key: "profile", Value: bson.D{{Key: "r", Value: int32(i)}, {Key: "b", Value: fB}}},
				{Key: "idx_fa0", Value: fA},
				{Key: "idx_fb0", Value: fB},
				{Key: "idx_fc0", Value: fC},
			}
			raw, err := bson.Marshal(d)
			if err != nil {
				t.Fatalf("bson.Marshal(%d): %v", i, err)
			}
			docs[i] = CollectionDocument{ID: []byte(id), Document: raw}
		}
		rawV1, err := EncodeCollectionInsertBatchByIDPayload("mix", docs)
		if err != nil {
			t.Fatal(err)
		}
		compV7, ok := tryEncodeCollectionInsertBatchBSONColumnarMinLZTo(nil, "mix", docs, len(rawV1))
		if !ok {
			t.Fatal("expected v7 encode to succeed")
		}
		if err := validateCollectionInsertBatchByIDPayload(compV7); err != nil {
			t.Fatalf("validate v7: %v", err)
		}
		dec, err := DecodeCollectionInsertBatchByIDPayload(compV7)
		if err != nil {
			t.Fatalf("decode v7: %v", err)
		}
		for i := range docs {
			if !bytes.Equal(dec.Documents[i].ID, docs[i].ID) || !bytes.Equal(dec.Documents[i].Document, docs[i].Document) {
				t.Fatalf("doc[%d] mismatch", i)
			}
		}

		// Corrupt 9th header byte and non-NUL terminator inside a bsonOpHdr9String8to15 run -> must fail closed.
		doc0 := docs[0].Document
		idxPos := bytes.Index(doc0, []byte{0x02, 'i', 'd', 'x', '_', 'f', 'a', '0', 0x00})
		if idxPos < 0 {
			t.Fatal("missing idx_fa0 header")
		}
		badHdr9 := append([]byte(nil), doc0...)
		badHdr9[idxPos+8] = 'X' // corrupt 9th header byte
		badNul := append([]byte(nil), doc0...)
		l32 := binary.LittleEndian.Uint32(badNul[idxPos+9 : idxPos+13])
		badNul[idxPos+13+int(l32)-1] = 'Z' // corrupt string NUL terminator
		for name, badDoc := range map[string][]byte{"badHdr9": badHdr9, "badNul": badNul} {
			badBatch := []CollectionDocument{
				{ID: []byte("mix-000000"), Document: doc0},
				{ID: []byte("mix-000001"), Document: badDoc},
			}
			s := acquireBSONColumnarScratch()
			body, ok := buildBSONColumnarBody(s, "mix", badBatch, 4096)
			releaseBSONColumnarScratch(s)
			if ok || body != nil {
				t.Fatalf("%s unexpectedly succeeded", name)
			}
		}
	})

	t.Run("scratch_compBuf_and_arena_bounded_retention", func(t *testing.T) {
		// Steady-state 2500x37 batch should retain colArena, body, and compBuf within RingMaxBytes.
		docs := w7ColMake37FieldTestDocs(t, 2500)
		rawV1, err := EncodeCollectionInsertBatchByIDPayload("orders", docs)
		if err != nil {
			t.Fatal(err)
		}
		dedicated := bsonColumnarScratchPool.New().(*bsonColumnarEncodeScratch)
		body, ok := buildBSONColumnarBody(dedicated, "orders", docs, len(rawV1))
		if !ok {
			t.Fatal("buildBSONColumnarBody failed")
		}
		maxComp := minlz.MaxEncodedLen(len(body))
		if cap(dedicated.compBuf) < maxComp {
			dedicated.compBuf = make([]byte, maxComp)
		}
		retained := cap(dedicated.colArena) + cap(dedicated.idsCol) + cap(dedicated.body) + cap(dedicated.compBuf)
		if retained > collectionBatchBSONColumnarRingMaxBytes {
			t.Fatalf("steady-state 2500x37 retained=%d exceeds ring max=%d", retained, collectionBatchBSONColumnarRingMaxBytes)
		}
		// Oversized buffers must be dropped on release.
		dedicated.colArena = make([]byte, 0, collectionBatchBSONColumnarMaxBodyCap+1)
		dedicated.body = make([]byte, 0, collectionBatchBSONColumnarMaxBodyCap+1)
		dedicated.compBuf = make([]byte, 0, collectionBatchBSONColumnarMaxCompCap+1)
		releaseBSONColumnarScratch(dedicated)
		if dedicated.colArena != nil || dedicated.body != nil || dedicated.compBuf != nil {
			t.Fatalf("oversized scratch buffers were not dropped on release")
		}
	})

	t.Run("outlier_doc0_does_not_starve_learned_varlen_column", func(t *testing.T) {
		const n = 256
		bigA := strings.Repeat("a", 32<<10)
		valB := strings.Repeat("b", 4<<10)
		docs := make([]CollectionDocument, n)
		for i := 0; i < n; i++ {
			id := fmt.Sprintf("out-%06d", i)
			aVal := ""
			if i == 0 {
				aVal = bigA
			}
			raw, err := bson.Marshal(bson.D{
				{Key: "a", Value: aVal},
				{Key: "b", Value: valB},
			})
			if err != nil {
				t.Fatalf("bson.Marshal(%d): %v", i, err)
			}
			docs[i] = CollectionDocument{ID: []byte(id), Document: raw}
		}
		rawV1, err := EncodeCollectionInsertBatchByIDPayload("outlier", docs)
		if err != nil {
			t.Fatal(err)
		}
		dedicated := bsonColumnarScratchPool.New().(*bsonColumnarEncodeScratch)
		specs, coldSpecs, _, ok := parseBSONColumnarSchema(docs[0].Document, dedicated.specs, dedicated.coldSpecs)
		if !ok {
			t.Fatal("parseBSONColumnarSchema failed")
		}
		// Batch 1 learns column b's true per-doc size even though doc0's outlier column a dominates firstLen.
		if !extractBSONColumnarSlice(dedicated, specs, coldSpecs, docs, len(docs[0].Document), len(rawV1)) {
			t.Fatal("batch 1 extractBSONColumnarSlice failed")
		}
		if dedicated.learnedPerDoc[1] < 4<<10 {
			t.Fatalf("expected learnedPerDoc[1] >= 4KiB after batch 1, got %d", dedicated.learnedPerDoc[1])
		}
		// Batch 2 on the warm scratch must reserve column b's learned budget inside colArena without starving it to 64B.
		if !extractBSONColumnarSlice(dedicated, specs, coldSpecs, docs, len(docs[0].Document), len(rawV1)) {
			t.Fatal("batch 2 extractBSONColumnarSlice failed")
		}
		if len(dedicated.cols[1]) < n*(4<<10) {
			t.Fatalf("unexpected cols[1] len=%d", len(dedicated.cols[1]))
		}
		// Verify cols[1] stayed inside colArena (did not spill via appendBSONColumnarVarlenSlow).
		beforeMarks := bytes.Count(dedicated.colArena, []byte{0xfe})
		dedicated.cols[1][0] = 0xfe
		if bytes.Count(dedicated.colArena, []byte{0xfe}) != beforeMarks+1 {
			t.Fatalf("cols[1] spilled outside colArena on warm scratch (cap=%d arena=%d)", cap(dedicated.cols[1]), len(dedicated.colArena))
		}
		// Verify lossless round-trip on v7.
		compV7, ok := tryEncodeCollectionInsertBatchBSONColumnarMinLZTo(nil, "outlier", docs, len(rawV1))
		if !ok {
			t.Fatal("expected v7 encode to succeed on outlier batch")
		}
		dec, err := DecodeCollectionInsertBatchByIDPayload(compV7)
		if err != nil {
			t.Fatalf("decode v7: %v", err)
		}
		for i := range docs {
			if !bytes.Equal(dec.Documents[i].ID, docs[i].ID) || !bytes.Equal(dec.Documents[i].Document, docs[i].Document) {
				t.Fatalf("outlier doc[%d] mismatch", i)
			}
		}
	})

	t.Run("hdr9_8to10_uniform_run_mid_run_fallback", func(t *testing.T) {
		const n = 12
		docs := make([]CollectionDocument, n)
		for i := 0; i < n; i++ {
			id := fmt.Sprintf("u9-%04d", i)
			// All three 9-byte-header fields have expL == 9 (8 chars + NUL) in doc0,
			// exercising extractBSONHdr9Uniform8to10Run. Doc 4 varies only the middle
			// column to trigger mid-run exit (0 < done < count) and cursor flush.
			s0 := fmt.Sprintf("a%07d", i) // len+NUL = 9
			s1 := fmt.Sprintf("b%07d", i) // len+NUL = 9
			s2 := fmt.Sprintf("c%07d", i) // len+NUL = 9
			if i == 4 {
				s1 = "mid-run-length-change-triggers-fallback"
			} else if i == 7 {
				s0 = "x"
				s2 = "longer-tail-string"
			}
			raw, err := bson.Marshal(bson.D{
				{Key: "idx_s00", Value: s0},
				{Key: "idx_s01", Value: s1},
				{Key: "idx_s02", Value: s2},
			})
			if err != nil {
				t.Fatalf("bson.Marshal(%d): %v", i, err)
			}
			docs[i] = CollectionDocument{ID: []byte(id), Document: raw}
		}
		rawV1, err := EncodeCollectionInsertBatchByIDPayload("u9col", docs)
		if err != nil {
			t.Fatal(err)
		}
		s := acquireBSONColumnarScratch()
		body, ok := buildBSONColumnarBody(s, "u9col", docs, len(rawV1))
		if !ok {
			releaseBSONColumnarScratch(s)
			t.Fatal("buildBSONColumnarBody failed on hdr9 8..10 mid-run fallback")
		}
		bodyCopy := append([]byte(nil), body...)
		releaseBSONColumnarScratch(s)
		if err := validateCollectionInsertBatchBSONColumnar(bodyCopy); err != nil {
			t.Fatalf("validate: %v", err)
		}
		rawDec, scratch, err := decodeCollectionInsertBatchBSONColumnarToRaw(bodyCopy)
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		defer releaseCollectionBatchScratch(&collectionBatchRawScratchPool, scratch)
		if !bytes.Equal(rawDec, rawV1) {
			t.Fatalf("decoded raw mismatch on hdr9 8..10 mid-run fallback")
		}
	})

	t.Run("learned_per_doc_rebases_down_on_shifted_column_widths", func(t *testing.T) {
		const n = 256
		makeShiftedBatch := func(lenA, lenB int) ([]CollectionDocument, int) {
			valA := strings.Repeat("a", lenA)
			valB := strings.Repeat("b", lenB)
			docs := make([]CollectionDocument, n)
			for i := 0; i < n; i++ {
				id := fmt.Sprintf("sh-%06d", i)
				raw, err := bson.Marshal(bson.D{
					{Key: "a", Value: valA},
					{Key: "b", Value: valB},
				})
				if err != nil {
					t.Fatalf("bson.Marshal(%d): %v", i, err)
				}
				docs[i] = CollectionDocument{ID: []byte(id), Document: raw}
			}
			rawV1, err := EncodeCollectionInsertBatchByIDPayload("shifted", docs)
			if err != nil {
				t.Fatal(err)
			}
			return docs, len(rawV1)
		}

		// Batch 1: huge col 0 (16 KiB/doc), tiny col 1 (8 B/doc).
		batchHuge0, rawHuge0 := makeShiftedBatch(16<<10, 8)
		// Batch 2 & 3: same field count (2), tiny col 0 (8 B/doc), large col 1 (4 KiB/doc).
		batchHuge1, rawHuge1 := makeShiftedBatch(8, 4<<10)

		dedicated := bsonColumnarScratchPool.New().(*bsonColumnarEncodeScratch)
		specs0, cold0, _, ok := parseBSONColumnarSchema(batchHuge0[0].Document, dedicated.specs, dedicated.coldSpecs)
		if !ok {
			t.Fatal("parseBSONColumnarSchema batchHuge0 failed")
		}
		if !extractBSONColumnarSlice(dedicated, specs0, cold0, batchHuge0, len(batchHuge0[0].Document), rawHuge0) {
			t.Fatal("extract batchHuge0 failed")
		}
		if dedicated.learnedPerDoc[0] < 16<<10 {
			t.Fatalf("expected learnedPerDoc[0] >= 16KiB after huge-col0 batch, got %d", dedicated.learnedPerDoc[0])
		}

		// Batch 2 shifts to small col 0 / large col 1 and must rebase learnedPerDoc[0] down immediately.
		specs1, cold1, _, ok := parseBSONColumnarSchema(batchHuge1[0].Document, dedicated.specs, dedicated.coldSpecs)
		if !ok {
			t.Fatal("parseBSONColumnarSchema batchHuge1 failed")
		}
		if !extractBSONColumnarSlice(dedicated, specs1, cold1, batchHuge1, len(batchHuge1[0].Document), rawHuge1) {
			t.Fatal("extract batchHuge1 (pass 1) failed")
		}
		if dedicated.learnedPerDoc[0] > 64 || dedicated.learnedPerDoc[1] < 4<<10 {
			t.Fatalf("learnedPerDoc did not rebase after column shift: got %v", dedicated.learnedPerDoc)
		}

		// Batch 3 on the warm scratch must keep col 1 inside colArena with zero starvation from stale col 0.
		if !extractBSONColumnarSlice(dedicated, specs1, cold1, batchHuge1, len(batchHuge1[0].Document), rawHuge1) {
			t.Fatal("extract batchHuge1 (pass 2) failed")
		}
		beforeMarks := bytes.Count(dedicated.colArena, []byte{0xfe})
		dedicated.cols[1][0] = 0xfe
		if bytes.Count(dedicated.colArena, []byte{0xfe}) != beforeMarks+1 {
			t.Fatalf("cols[1] spilled outside colArena after learnedPerDoc rebase (cap=%d arena=%d)", cap(dedicated.cols[1]), len(dedicated.colArena))
		}
	})
}

func TestEncodeBSONColumnarMinLZ_ZeroAllocAcrossGC(t *testing.T) {
	if commitlogRaceEnabled {
		t.Skip("AllocsPerRun is noisy under -race")
	}
	src := bytes.Repeat([]byte(`{"city":"austin","active":true,"score":99.5,"rank":12345}`), 2048)
	dst := make([]byte, minlz.MaxEncodedLen(len(src)))

	// Warm the bounded strong pool, then force GC to prove encoder scratch survives GC.
	out, err := encodeBSONColumnarMinLZ(dst, src)
	if err != nil || len(out) == 0 {
		t.Fatalf("warmup encodeBSONColumnarMinLZ: len=%d err=%v", len(out), err)
	}
	decoded, err := minlz.Decode(nil, out)
	if err != nil || !bytes.Equal(decoded, src) {
		t.Fatalf("decode mismatch: err=%v len=%d want %d", err, len(decoded), len(src))
	}
	runtime.GC()
	runtime.GC()

	// Measure the very first encode after GC directly (AllocsPerRun runs an
	// unmeasured warm-up call that would hide a sync.Pool-only miss).
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	firstOut, firstErr := encodeBSONColumnarMinLZ(dst, src)
	runtime.ReadMemStats(&after)
	if firstErr != nil || len(firstOut) == 0 {
		t.Fatalf("first post-GC encodeBSONColumnarMinLZ: len=%d err=%v", len(firstOut), firstErr)
	}
	if delta := after.Mallocs - before.Mallocs; delta != 0 {
		t.Fatalf("first post-GC encodeBSONColumnarMinLZ mallocs = %d, want 0", delta)
	}

	allocs := testing.AllocsPerRun(50, func() {
		got, encErr := encodeBSONColumnarMinLZ(dst, src)
		if encErr != nil || len(got) == 0 {
			t.Fatalf("encodeBSONColumnarMinLZ: len=%d err=%v", len(got), encErr)
		}
	})
	if allocs != 0 {
		t.Fatalf("encodeBSONColumnarMinLZ allocs/run after GC = %.1f, want 0", allocs)
	}
}
