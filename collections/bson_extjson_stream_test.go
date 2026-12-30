package collections

import (
	"bytes"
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
		{Key: "str", Value: "hello \"world\"\n\t\\/\x00\x07\x1f<>&"},
		{Key: "int32", Value: int32(-42)},
		{Key: "int64", Value: int64(9007199254740993)},
		{Key: "flt_whole", Value: float64(1.0)},
		{Key: "flt_frac", Value: float64(3.25)},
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
