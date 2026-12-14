package commitlog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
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

			// Default encoder emits v7 (BSON-columnar MinLZ SIMD).
			dst := make([]byte, 0, len(rawV1)+64)
			compV7, err := EncodeCollectionInsertBatchByIDPayloadCompressedTo(dst, "orders", docs)
			if err != nil {
				t.Fatalf("EncodeCollectionInsertBatchByIDPayloadCompressedTo: %v", err)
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
	// 1. Heterogeneous BSON (different field in last doc) -> falls back to v4 Zstd.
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
	if got := binary.LittleEndian.Uint16(comp[:2]); got != collectionBatchPayloadVersionZstd {
		t.Fatalf("heterogeneous version=%d want %d (v4 fallback)", got, collectionBatchPayloadVersionZstd)
	}
	decoded, err := DecodeCollectionInsertBatchByIDPayload(comp)
	if err != nil || len(decoded.Documents) != len(docs) || !bytes.Equal(decoded.Documents[len(docs)-1].Document, extraDoc) {
		t.Fatalf("heterogeneous decode failed: err=%v len=%d", err, len(decoded.Documents))
	}

	// 2. Unsupported BSON type (Regex 0x0B) -> falls back cleanly to v4 Zstd.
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
	if got := binary.LittleEndian.Uint16(compRegex[:2]); got != collectionBatchPayloadVersionZstd {
		t.Fatalf("regex version=%d want %d (v4 fallback)", got, collectionBatchPayloadVersionZstd)
	}
}

func TestCollectionBatchBSONColumnarV7AndV6RejectCorruptionFailClosed(t *testing.T) {
	docs := makeBSONColumnarTestDocs(t, 64)
	rawV1, err := EncodeCollectionInsertBatchByIDPayload("orders", docs)
	if err != nil {
		t.Fatal(err)
	}
	compV7, err := EncodeCollectionInsertBatchByIDPayloadCompressedTo(nil, "orders", docs)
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
		comp, err := EncodeCollectionInsertBatchByIDPayloadCompressedTo(nil, "orders", docs)
		if err != nil {
			t.Fatalf("EncodeCollectionInsertBatchByIDPayloadCompressedTo: %v", err)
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
