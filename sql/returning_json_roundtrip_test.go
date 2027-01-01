package sql

import (
	"bytes"
	"encoding/json"
	"math"
	"reflect"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func legacyNormalizeReturningJSONValue(v query.Value) query.Value {
	if raw, err := json.Marshal(returningQueryValueToJSONAny(v)); err == nil {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		if decoded, dErr := decodeOrderedJSONValue(dec); dErr == nil {
			return decoded
		}
	}
	return v
}

func assertQueryValueIdentical(t *testing.T, got, want query.Value) {
	t.Helper()
	if got.Kind != want.Kind {
		t.Fatalf("Kind mismatch: got %s (%v), want %s (%v)", got.Kind, got, want.Kind, want)
	}
	switch got.Kind {
	case query.KindMissing, query.KindNull:
	case query.KindBool:
		if got.Bool != want.Bool {
			t.Fatalf("Bool mismatch: got %v, want %v", got.Bool, want.Bool)
		}
	case query.KindInt64:
		if got.I64 != want.I64 {
			t.Fatalf("I64 mismatch: got %d, want %d", got.I64, want.I64)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("Int64 Value mismatch (e.g. tsUnit): got %#v, want %#v", got, want)
		}
	case query.KindUint64:
		if got.U64 != want.U64 {
			t.Fatalf("U64 mismatch: got %d, want %d", got.U64, want.U64)
		}
	case query.KindFloat64:
		gb, wb := math.Float64bits(got.F64), math.Float64bits(want.F64)
		if math.IsNaN(got.F64) && math.IsNaN(want.F64) {
			if gb != wb {
				t.Fatalf("NaN bits mismatch: got %#x, want %#x", gb, wb)
			}
			return
		}
		if gb != wb {
			t.Fatalf("F64 bits mismatch: got %g (%#x), want %g (%#x)", got.F64, gb, want.F64, wb)
		}
	case query.KindString:
		if !bytes.Equal(got.Bytes, want.Bytes) {
			t.Fatalf("String mismatch: got %q (%x), want %q (%x)", got.Bytes, got.Bytes, want.Bytes, want.Bytes)
		}
	case query.KindBytes:
		if got.I64 != want.I64 || !bytes.Equal(got.Bytes, want.Bytes) {
			t.Fatalf("Bytes mismatch: got (sub=%d,%x), want (sub=%d,%x)", got.I64, got.Bytes, want.I64, want.Bytes)
		}
	case query.KindDateTime:
		if got.I64 != want.I64 {
			t.Fatalf("DateTime mismatch: got %d, want %d", got.I64, want.I64)
		}
	case query.KindObjectID:
		if !bytes.Equal(got.Bytes, want.Bytes) {
			t.Fatalf("ObjectID mismatch: got %x, want %x", got.Bytes, want.Bytes)
		}
	case query.KindArray, query.KindObject:
		if len(got.Elems) != len(want.Elems) {
			t.Fatalf("%s len mismatch: got %d (%#v), want %d (%#v)", got.Kind, len(got.Elems), got.Elems, len(want.Elems), want.Elems)
		}
		if (got.Elems == nil) != (want.Elems == nil) {
			t.Fatalf("%s nilness mismatch: got nil=%v, want nil=%v", got.Kind, got.Elems == nil, want.Elems == nil)
		}
		for i := range got.Elems {
			assertQueryValueIdentical(t, got.Elems[i], want.Elems[i])
		}
	default:
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("Value mismatch: got %#v, want %#v", got, want)
		}
	}
}

func TestReturningJSONNormalizeParity(t *testing.T) {
	jsonCol := &collections.RowColumnDef{Name: "payload", Type: collections.RowColJSON}
	oid := bson.ObjectID{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c}
	var oidArr [12]byte
	copy(oidArr[:], oid[:])

	tYear0 := time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	tYear1 := time.Date(1, 2, 3, 4, 5, 6, 789000000, time.UTC).UnixMilli()
	tYear999 := time.Date(999, 12, 31, 23, 59, 59, 123000000, time.UTC).UnixMilli()
	tYear9999 := time.Date(9999, 12, 31, 23, 59, 59, 999000000, time.UTC).UnixMilli()
	tYear10000 := time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	tYearNeg1 := time.Date(-1, 12, 31, 23, 59, 59, 0, time.UTC).UnixMilli()

	// Note: top-level KindString and KindBytes take a different switch arm in
	// normalizeUpdateSetValueForRowCol; here they are tested inside arrays and
	// objects so they exercise the default: branch normalization.
	cases := []struct {
		name string
		val  query.Value
	}{
		{name: "missing", val: query.MissingValue()},
		{name: "null", val: query.NullValue()},
		{name: "bool_true", val: query.BoolValue(true)},
		{name: "bool_false", val: query.BoolValue(false)},
		{name: "int64_zero", val: query.Int64Value(0)},
		{name: "int64_neg", val: query.Int64Value(-42)},
		{name: "int64_min", val: query.Int64Value(math.MinInt64)},
		{name: "int64_max", val: query.Int64Value(math.MaxInt64)},
		{name: "micro_ts_clears_unit", val: query.MicroTimestampValue(1700000000123456)},
		{name: "uint64_zero", val: query.Uint64Value(0)},
		{name: "uint64_fits_int64", val: query.Uint64Value(math.MaxInt64)},
		{name: "uint64_above_int64", val: query.Uint64Value(math.MaxInt64 + 1)},
		{name: "uint64_max", val: query.Uint64Value(math.MaxUint64)},
		{name: "float64_zero", val: query.Float64Value(0)},
		{name: "float64_neg_zero", val: query.Float64Value(math.Copysign(0, -1))},
		{name: "float64_int_small", val: query.Float64Value(42.0)},
		{name: "float64_neg_int", val: query.Float64Value(-123.0)},
		{name: "float64_frac", val: query.Float64Value(3.141592653589793)},
		{name: "float64_1e_minus_6", val: query.Float64Value(1e-6)},
		{name: "float64_1e_minus_7", val: query.Float64Value(1e-7)},
		{name: "float64_2p53", val: query.Float64Value(0x1p53)},
		{name: "float64_neg_2p53", val: query.Float64Value(-0x1p53)},
		{name: "float64_2p53_plus_2", val: query.Float64Value(0x1p53 + 2)},
		{name: "float64_2p53_plus_4", val: query.Float64Value(0x1p53 + 4)},
		{name: "float64_2p54", val: query.Float64Value(0x1p54)},
		{name: "float64_below_2p63", val: query.Float64Value(math.Nextafter(0x1p63, 0))},
		{name: "float64_2p63", val: query.Float64Value(0x1p63)},
		{name: "float64_neg_2p63", val: query.Float64Value(-0x1p63)},
		{name: "float64_below_neg_2p63", val: query.Float64Value(math.Nextafter(-0x1p63, -math.Inf(1)))},
		{name: "float64_below_2p64", val: query.Float64Value(math.Nextafter(0x1p64, 0))},
		{name: "float64_2p64", val: query.Float64Value(0x1p64)},
		{name: "float64_1e20", val: query.Float64Value(1e20)},
		{name: "float64_1e21", val: query.Float64Value(1e21)},
		{name: "float64_max", val: query.Float64Value(math.MaxFloat64)},
		{name: "float64_smallest_nonzero", val: query.Float64Value(math.SmallestNonzeroFloat64)},
		{name: "float64_nan_fallback", val: query.Float64Value(math.NaN())},
		{name: "float64_pos_inf_fallback", val: query.Float64Value(math.Inf(1))},
		{name: "float64_neg_inf_fallback", val: query.Float64Value(math.Inf(-1))},
		{name: "datetime_epoch", val: query.DateTimeValue(0)},
		{name: "datetime_millis", val: query.DateTimeValue(1700000000123)},
		{name: "datetime_exact_sec", val: query.DateTimeValue(1700000000000)},
		{name: "datetime_year_0", val: query.DateTimeValue(tYear0)},
		{name: "datetime_year_1", val: query.DateTimeValue(tYear1)},
		{name: "datetime_year_999", val: query.DateTimeValue(tYear999)},
		{name: "datetime_year_9999", val: query.DateTimeValue(tYear9999)},
		{name: "datetime_year_10000_fallback", val: query.DateTimeValue(tYear10000)},
		{name: "datetime_year_neg1_fallback", val: query.DateTimeValue(tYearNeg1)},
		{name: "objectid_12bytes", val: query.ObjectIDValue(oidArr)},
		{name: "objectid_empty", val: query.Value{Kind: query.KindObjectID}},
		{name: "objectid_short", val: query.Value{Kind: query.KindObjectID, Bytes: []byte{1, 2, 3}}},
		{name: "unknown_kind", val: query.Value{Kind: query.ValueKind(250)}},
		{name: "array_empty", val: query.ArrayValue(nil)},
		{name: "array_empty_nonnil", val: query.ArrayValue([]query.Value{})},
		{
			name: "array_all_kinds",
			val: query.ArrayValue([]query.Value{
				query.MissingValue(),
				query.NullValue(),
				query.BoolValue(true),
				query.Int64Value(-7),
				query.Uint64Value(math.MaxInt64),
				query.Uint64Value(math.MaxUint64),
				query.Float64Value(math.Copysign(0, -1)),
				query.Float64Value(2.5),
				query.StringValue(""),
				query.StringValue("hello <world> & \"friends\" \u2028\u2029\n\t\x00"),
				query.StringBytesValue([]byte{'a', 0xff, 0xfe, 'b', 0x80, 0xc0, 0xaf, 0xed, 0xa0, 0x80, 'z'}),
				query.BytesValue(nil),
				query.BytesValue([]byte{0xde, 0xad, 0xbe, 0xef}),
				query.BytesWithSubtypeValue(nil, 4),
				query.BytesWithSubtypeValue([]byte{1, 2, 3}, 5),
				query.Value{Kind: query.KindBytes, I64: 256, Bytes: []byte{0xaa}},
				query.DateTimeValue(1700000000500),
				query.ObjectIDValue(oidArr),
				query.Value{Kind: query.KindObjectID},
				query.Value{Kind: query.KindObjectID, Bytes: []byte{0x0a, 0x0b}},
			}),
		},
		{name: "array_nested_nan_fallback", val: query.ArrayValue([]query.Value{query.Int64Value(1), query.Float64Value(math.NaN())})},
		{name: "array_nested_bad_datetime_fallback", val: query.ArrayValue([]query.Value{query.StringValue("ok"), query.DateTimeValue(tYear10000)})},
		{name: "object_empty", val: query.ObjectValue(nil)},
		{name: "object_empty_odd", val: query.ObjectValue([]query.Value{query.StringValue("dangling")})},
		{name: "object_single", val: query.ObjectValue([]query.Value{query.StringValue("k"), query.Uint64Value(7)})},
		{
			name: "object_sorted_valid",
			val: query.ObjectValue([]query.Value{
				query.StringValue("a"), query.Int64Value(1),
				query.StringValue("b"), query.Float64Value(math.Copysign(0, -1)),
				query.StringValue("c"), query.StringValue("<b>&\"x\"</b>"),
				query.StringValue("d"), query.BytesValue([]byte("hi")),
			}),
		},
		{
			name: "object_unsorted_and_dedup",
			val: query.ObjectValue([]query.Value{
				query.StringValue("z"), query.Int64Value(1),
				query.StringValue("a"), query.Float64Value(math.NaN()), // overwritten by later "a"
				query.StringValue("m"), query.BoolValue(false),
				query.StringValue("a"), query.Int64Value(99),
				query.StringValue("z"), query.StringValue("last"),
				query.StringValue("ignored_odd"),
			}),
		},
		{
			name: "object_invalid_utf8_keys_colliding",
			val: query.ObjectValue([]query.Value{
				query.StringBytesValue([]byte{0xff}), query.Int64Value(1),
				query.StringBytesValue([]byte{0xfe}), query.Int64Value(2),
				query.StringBytesValue([]byte{0xff}), query.Int64Value(3),
				query.StringValue("a"), query.StringBytesValue([]byte{0x80, 0x81}),
			}),
		},
		{
			name: "object_non_string_key",
			val: query.ObjectValue([]query.Value{
				query.Int64Value(123), query.StringValue("empty-key"),
				query.BytesValue([]byte("bk")), query.Int64Value(42),
			}),
		},
		{
			name: "object_nested_nan_fallback",
			val: query.ObjectValue([]query.Value{
				query.StringValue("ok"), query.Int64Value(1),
				query.StringValue("bad"), query.ObjectValue([]query.Value{
					query.StringValue("x"), query.Float64Value(math.Inf(1)),
				}),
			}),
		},
		{
			name: "deep_nested_mixed",
			val: query.ObjectValue([]query.Value{
				query.StringValue("meta"), query.ObjectValue([]query.Value{
					query.StringValue("ts"), query.DateTimeValue(1700000000000),
					query.StringValue("id"), query.ObjectIDValue(oidArr),
					query.StringValue("bin"), query.BytesWithSubtypeValue([]byte{9, 8, 7}, 2),
				}),
				query.StringValue("items"), query.ArrayValue([]query.Value{
					query.ObjectValue([]query.Value{
						query.StringValue("k2"), query.Uint64Value(1<<63 + 5),
						query.StringValue("k1"), query.Float64Value(100.0),
					}),
					query.ArrayValue([]query.Value{query.NullValue(), query.MissingValue(), query.BoolValue(false)}),
				}),
			}),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := tc.val
			if !tc.val.IsNullOrMissing() {
				want = legacyNormalizeReturningJSONValue(tc.val)
			}
			got := normalizeUpdateSetValueForRowCol(compiledUpdateOp{
				Kind:   updateOpSet,
				Val:    tc.val,
				RowCol: jsonCol,
			})
			assertQueryValueIdentical(t, got, want)
		})
	}
}

func TestNormalizeReturningJSONObject_ExactCapacityForDuplicateRawKeys(t *testing.T) {
	t.Run("unsorted_duplicates", func(t *testing.T) {
		elems := []query.Value{
			query.StringValue("z"), query.Int64Value(1),
			query.StringValue("m"), query.StringValue("first"),
			query.StringValue("a"), query.Int64Value(2),
			query.StringValue("m"), query.StringValue("second"),
			query.StringValue("z"), query.Int64Value(3),
			query.StringValue("m"), query.StringValue("third"),
		}
		got, ok := normalizeReturningJSONObject(elems)
		if !ok {
			t.Fatal("normalizeReturningJSONObject returned ok=false")
		}
		if got.Kind != query.KindObject {
			t.Fatalf("got.Kind = %v, want KindObject", got.Kind)
		}
		const wantSlots = 3 * 2 // unique raw keys: "a", "m", "z"
		if len(got.Elems) != wantSlots || cap(got.Elems) != wantSlots {
			t.Fatalf("len(Elems)=%d cap(Elems)=%d, want both %d", len(got.Elems), cap(got.Elems), wantSlots)
		}
		want := query.ObjectValue([]query.Value{
			query.StringValue("a"), query.Int64Value(2),
			query.StringValue("m"), query.StringValue("third"),
			query.StringValue("z"), query.Int64Value(3),
		})
		assertQueryValueIdentical(t, got, want)
	})

	t.Run("invalid_utf8_duplicates_slow_path", func(t *testing.T) {
		badKey := []byte{0xff, 'k'}
		elems := []query.Value{
			query.StringBytesValue([]byte("a")), query.Int64Value(10),
			query.StringBytesValue(badKey), query.Int64Value(20),
			query.StringBytesValue(badKey), query.Int64Value(30),
		}
		got, ok := normalizeReturningJSONObject(elems)
		if !ok {
			t.Fatal("normalizeReturningJSONObject returned ok=false")
		}
		const wantSlots = 2 * 2 // unique raw keys: "a", "\xffk"
		if len(got.Elems) != wantSlots || cap(got.Elems) != wantSlots {
			t.Fatalf("len(Elems)=%d cap(Elems)=%d, want both %d", len(got.Elems), cap(got.Elems), wantSlots)
		}
		// Last value wins for duplicate raw key.
		if got.Elems[3].Kind != query.KindInt64 || got.Elems[3].I64 != 30 {
			t.Fatalf("duplicate invalid-UTF-8 key value = %#v, want Int64(30)", got.Elems[3])
		}
	})
}

func BenchmarkReturningJSONNormalize(b *testing.B) {
	jsonCol := &collections.RowColumnDef{Name: "payload", Type: collections.RowColJSON}
	oid := [12]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}

	sortedObj := query.ObjectValue([]query.Value{
		query.StringValue("active"), query.BoolValue(true),
		query.StringValue("count"), query.Int64Value(42),
		query.StringValue("id"), query.ObjectIDValue(oid),
		query.StringValue("name"), query.StringValue("alice"),
		query.StringValue("score"), query.Float64Value(99.5),
		query.StringValue("tags"), query.ArrayValue([]query.Value{
			query.StringValue("go"), query.StringValue("treedb"), query.StringValue("sql"),
		}),
		query.StringValue("updated_at"), query.DateTimeValue(1700000000123),
	})

	unsortedObj := query.ObjectValue([]query.Value{
		query.StringValue("z"), query.Int64Value(1),
		query.StringValue("m"), query.StringValue("middle"),
		query.StringValue("a"), query.Float64Value(10.0),
		query.StringValue("k"), query.BytesValue([]byte{0x01, 0x02, 0x03, 0x04}),
		query.StringValue("b"), query.Uint64Value(1<<63 + 9),
		query.StringValue("m"), query.StringValue("override"),
	})

	b.Run("sorted_object", func(b *testing.B) {
		op := compiledUpdateOp{Kind: updateOpSet, Val: sortedObj, RowCol: jsonCol}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = normalizeUpdateSetValueForRowCol(op)
		}
	})

	b.Run("unsorted_dup_object", func(b *testing.B) {
		op := compiledUpdateOp{Kind: updateOpSet, Val: unsortedObj, RowCol: jsonCol}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = normalizeUpdateSetValueForRowCol(op)
		}
	})

	b.Run("int64_scalar", func(b *testing.B) {
		op := compiledUpdateOp{Kind: updateOpSet, Val: query.Int64Value(123456789), RowCol: jsonCol}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = normalizeUpdateSetValueForRowCol(op)
		}
	})

	b.Run("float64_scalar", func(b *testing.B) {
		op := compiledUpdateOp{Kind: updateOpSet, Val: query.Float64Value(3.14159265), RowCol: jsonCol}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = normalizeUpdateSetValueForRowCol(op)
		}
	})
}
