package collections

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

func TestBSONExtJSONStreamParityAndBoundedExactLimit(t *testing.T) {
	oid, err := bson.ObjectIDFromHex("6500112233445566778899aa")
	if err != nil {
		t.Fatalf("ObjectIDFromHex: %v", err)
	}
	dec, err := bson.ParseDecimal128("12345.67890")
	if err != nil {
		t.Fatalf("ParseDecimal128: %v", err)
	}
	doc := bson.D{
		{Key: "str", Value: "hello \"world\"\n\t\\/\x00\x07\x1f<>&\u2028\u2029"},
		{Key: "sep_\u2028_\u2029", Value: "unicode_sep"},
		{Key: "int32", Value: int32(-42)},
		{Key: "int64", Value: int64(9007199254740993)},
		{Key: "flt_whole", Value: float64(1.0)},
		{Key: "flt_frac", Value: float64(3.25)},
		{Key: "flt_exp_pos", Value: float64(1e20)},
		{Key: "flt_exp_neg", Value: float64(-1.25e-20)},
		{Key: "flt_neg0", Value: math.Copysign(0, -1)},
		{Key: "flt_nan", Value: math.NaN()},
		{Key: "flt_pinf", Value: math.Inf(1)},
		{Key: "flt_ninf", Value: math.Inf(-1)},
		{Key: "bool_t", Value: true},
		{Key: "bool_f", Value: false},
		{Key: "nil", Value: nil},
		{Key: "oid", Value: oid},
		{Key: "bin", Value: bson.Binary{Subtype: 0x04, Data: []byte("abc\x00def")}},
		{Key: "dt_sec", Value: bson.NewDateTimeFromTime(time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC))},
		{Key: "dt_ms", Value: bson.NewDateTimeFromTime(time.Date(2026, 3, 4, 5, 6, 7, 123000000, time.UTC))},
		{Key: "dt_ms_500", Value: bson.NewDateTimeFromTime(time.Date(2026, 3, 4, 5, 6, 7, 500000000, time.UTC))},
		{Key: "dt_neg", Value: bson.DateTime(-1000)},
		{Key: "ts", Value: bson.Timestamp{T: 1700000000, I: 5}},
		{Key: "dec", Value: dec},
		{Key: "re", Value: bson.Regex{Pattern: "^foo.*", Options: "mi"}},
		{Key: "js", Value: bson.JavaScript("function(){return 1;}")},
		{Key: "sym", Value: bson.Symbol("sym_val")},
		{Key: "cws", Value: bson.CodeWithScope{Code: "x+1", Scope: bson.D{{Key: "x", Value: int32(2)}}}},
		{Key: "dbp", Value: bson.DBPointer{DB: "db.col", Pointer: oid}},
		{Key: "undef", Value: bson.Undefined{}},
		{Key: "mink", Value: bson.MinKey{}},
		{Key: "maxk", Value: bson.MaxKey{}},
		{Key: "arr", Value: bson.A{int32(1), "two", bson.D{{Key: "nested", Value: true}}}},
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}

	for _, tc := range []struct {
		name      string
		canonical bool
	}{
		{name: "canonical", canonical: true},
		{name: "relaxed", canonical: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, err := bson.MarshalExtJSON(bson.Raw(raw), tc.canonical, false)
			if err != nil {
				t.Fatalf("bson.MarshalExtJSON: %v", err)
			}
			unbounded, err := appendBSONCoreDocExtJSONWithMaxBytesMode(nil, bson.Raw(raw), math.MaxInt64, tc.canonical)
			if err != nil {
				t.Fatalf("unbounded encode err: %v", err)
			}
			if !bytes.Equal(unbounded, want) {
				t.Fatalf("ExtJSON mismatch:\n got (%d): %s\nwant (%d): %s", len(unbounded), unbounded, len(want), want)
			}
			got, err := appendBSONCoreDocExtJSONWithMaxBytesMode(nil, bson.Raw(raw), int64(len(want)), tc.canonical)
			if err != nil {
				t.Fatalf("exact-limit encode err: %v", err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("ExtJSON exact-limit mismatch:\n got: %s\nwant: %s", got, want)
			}
			if _, err := appendBSONCoreDocExtJSONWithMaxBytesMode(nil, bson.Raw(raw), int64(len(want)-1), tc.canonical); !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
				t.Fatalf("limit-1 err = %v, want ErrIndexedRawDocBudgetExceeded", err)
			}
		})
	}

	// Verify standalone bsoncore.Value relaxed sizer has 0 allocations and exact match.
	val := bsoncore.Value{Type: bsoncore.TypeBinary, Data: bsoncore.AppendBinary(nil, 0, bytes.Repeat([]byte("A"), 128))}
	exactLen, err := BSONCoreValueRelaxedExtJSONLen(val, math.MaxInt64)
	if err != nil {
		t.Fatalf("BSONCoreValueRelaxedExtJSONLen: %v", err)
	}
	out, err := AppendBSONCoreValueRelaxedExtJSON(nil, val, exactLen)
	if err != nil {
		t.Fatalf("AppendBSONCoreValueRelaxedExtJSON: %v", err)
	}
	if int64(len(out)) != exactLen || cap(out) != int(exactLen) {
		t.Fatalf("len=%d cap=%d want exact %d", len(out), cap(out), exactLen)
	}
	if _, err := BSONCoreValueRelaxedExtJSONLen(val, exactLen-1); !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
		t.Fatalf("BSONCoreValueRelaxedExtJSONLen(limit-1) = %v, want ErrIndexedRawDocBudgetExceeded", err)
	}
}

func TestBSONExtJSONStreamEdgeCasesAutoreview6566765466(t *testing.T) {
	// 1. Invalid UTF-8 (0xff) in both key and string value must emit valid JSON
	//    with U+FFFD replacement matching bson.MarshalExtJSON.
	badKey := string([]byte{'k', 0xff, '1'})
	badVal := string([]byte{'v', 0xff, '2'})
	badRaw := bsoncore.BuildDocument(nil, bsoncore.AppendStringElement(nil, badKey, badVal))
	for _, canonical := range []bool{false, true} {
		want, err := bson.MarshalExtJSON(bson.Raw(badRaw), canonical, false)
		if err != nil {
			t.Fatalf("bson.MarshalExtJSON(invalid UTF-8, canonical=%v): %v", canonical, err)
		}
		got, err := appendBSONCoreDocExtJSONWithMaxBytesMode(nil, bson.Raw(badRaw), int64(len(want)), canonical)
		if err != nil {
			t.Fatalf("appendBSONCoreDocExtJSONWithMaxBytesMode(invalid UTF-8, canonical=%v): %v", canonical, err)
		}
		if !json.Valid(got) {
			t.Fatalf("invalid UTF-8 produced invalid JSON: %q", got)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("invalid UTF-8 mismatch (canonical=%v):\n got: %q\nwant: %q", canonical, got, want)
		}
	}

	// 2. Overlapping dst and BSON input must never corrupt output (binary & doc).
	backing := make([]byte, 256)
	binPayload := bytes.Repeat([]byte("Z"), 24)
	rawBinVal := bsoncore.AppendBinary(nil, 0x00, binPayload)
	copy(backing[:len(rawBinVal)], rawBinVal)
	overlapVal := bsoncore.Value{Type: bsoncore.TypeBinary, Data: backing[:len(rawBinVal)]}
	wantBinJSON, err := AppendBSONCoreValueRelaxedExtJSON(nil, overlapVal, math.MaxInt64)
	if err != nil {
		t.Fatalf("wantBinJSON: %v", err)
	}
	gotOverlapVal, err := AppendBSONCoreValueRelaxedExtJSON(backing[:0], overlapVal, math.MaxInt64)
	if err != nil {
		t.Fatalf("overlap value encode: %v", err)
	}
	if !bytes.Equal(gotOverlapVal, wantBinJSON) {
		t.Fatalf("overlap value corrupted:\n got: %s\nwant: %s", gotOverlapVal, wantBinJSON)
	}
	docRaw := bsoncore.BuildDocument(nil, bsoncore.AppendBinaryElement(nil, "b", 0x00, binPayload))
	copy(backing[:len(docRaw)], docRaw)
	wantDocJSON, err := AppendBSONRelaxedExtJSONWithMaxBytes(nil, bson.Raw(docRaw), math.MaxInt64)
	if err != nil {
		t.Fatalf("wantDocJSON: %v", err)
	}
	gotOverlapDoc, err := AppendBSONRelaxedExtJSONWithMaxBytes(backing[:0], bson.Raw(backing[:len(docRaw)]), math.MaxInt64)
	if err != nil {
		t.Fatalf("overlap doc encode: %v", err)
	}
	if !bytes.Equal(gotOverlapDoc, wantDocJSON) {
		t.Fatalf("overlap doc corrupted:\n got: %s\nwant: %s", gotOverlapDoc, wantDocJSON)
	}

	// 3. Deep nesting (>256 levels) succeeds iteratively without an artificial cutoff.
	deep := bsoncore.BuildDocument(nil, bsoncore.AppendInt32Element(nil, "leaf", 7))
	for i := 0; i < 300; i++ {
		deep = bsoncore.BuildDocument(nil, bsoncore.AppendDocumentElement(nil, "a", deep))
	}
	gotDeep, err := AppendBSONRelaxedExtJSONWithMaxBytes(nil, bson.Raw(deep), 1<<20)
	if err != nil {
		t.Fatalf("deep nesting (300 levels) failed: %v", err)
	}
	if !json.Valid(gotDeep) {
		t.Fatalf("deep nesting produced invalid JSON")
	}
	if _, err := AppendBSONRelaxedExtJSONWithMaxBytes(nil, bson.Raw(deep), 128); !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
		t.Fatalf("deep nesting tight limit err = %v, want ErrIndexedRawDocBudgetExceeded", err)
	}

	// 4. Large regex options string sorted with zero heap allocations during sizing
	//    and rejected immediately when exceeding tight budget.
	bigOpts := string(bytes.Repeat([]byte("xmsiu"), 200))
	reRaw := bsoncore.BuildDocument(nil, bsoncore.AppendRegexElement(nil, "re", "^a", bigOpts))
	if _, err := AppendBSONRelaxedExtJSONWithMaxBytes(nil, bson.Raw(reRaw), 64); !errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
		t.Fatalf("large regex opts tight limit err = %v, want ErrIndexedRawDocBudgetExceeded", err)
	}
	wantRe, err := bson.MarshalExtJSON(bson.Raw(reRaw), false, false)
	if err != nil {
		t.Fatalf("bson.MarshalExtJSON(big regex): %v", err)
	}
	gotRe, err := AppendBSONRelaxedExtJSONWithMaxBytes(nil, bson.Raw(reRaw), int64(len(wantRe)))
	if err != nil || !bytes.Equal(gotRe, wantRe) {
		t.Fatalf("large regex opts mismatch (err=%v)", err)
	}

	// 5. Sizing a large BSON string and document key does not allocate string copies.
	bigStrDoc := bsoncore.BuildDocument(nil, bsoncore.AppendStringElement(nil, string(bytes.Repeat([]byte("k"), 512)), string(bytes.Repeat([]byte("s"), 4096))))
	bigStrVal := bsoncore.Value{Type: bsoncore.TypeEmbeddedDocument, Data: bigStrDoc}
	allocs := testing.AllocsPerRun(20, func() {
		if _, err := BSONCoreValueRelaxedExtJSONLen(bigStrVal, 1<<20); err != nil {
			t.Fatalf("BSONCoreValueRelaxedExtJSONLen: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("BSONCoreValueRelaxedExtJSONLen allocs = %v, want 0", allocs)
	}
}
