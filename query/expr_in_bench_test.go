package query

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
)

// evalInListReference implements the exact O(|list|) CompareValues semantics
// used as the oracle for CompiledExpr.evalInList parity testing.
func evalInListReference(v Value, list []Value, negated, matchArrayElem bool, semantics NullSemantics) Value {
	if len(list) == 0 {
		return BoolValue(negated)
	}
	if semantics == NullSemanticsSQL && v.IsNullOrMissing() {
		return NullValue()
	}
	hasNull := false
	for i := range list {
		if list[i].IsNullOrMissing() {
			hasNull = true
			break
		}
	}
	matched := false
	if matchArrayElem && v.Kind == KindArray {
		for _, elem := range v.Elems {
			for i := range list {
				if cmp, ok := CompareValues(elem, list[i], semantics); ok && cmp == 0 {
					matched = true
					break
				}
			}
			if matched {
				break
			}
		}
	}
	if !matched {
		for i := range list {
			if cmp, ok := CompareValues(v, list[i], semantics); ok && cmp == 0 {
				matched = true
				break
			}
		}
	}
	if matched {
		return BoolValue(!negated)
	}
	if semantics == NullSemanticsSQL && hasNull {
		return NullValue()
	}
	return BoolValue(negated)
}

func inListBoundaryValues() []Value {
	negZero := math.Copysign(0, -1)
	oid1 := [12]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}
	oid2 := [12]byte{12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1}
	return []Value{
		MissingValue(),
		NullValue(),
		BoolValue(false),
		BoolValue(true),
		Int64Value(0),
		Int64Value(1),
		Int64Value(-1),
		Int64Value(42),
		Int64Value((int64(1) << 53) - 1),
		Int64Value(int64(1) << 53),
		Int64Value((int64(1) << 53) + 1),
		Int64Value((int64(1) << 53) + 2),
		Int64Value(-((int64(1) << 53) + 1)),
		Int64Value(math.MaxInt64 - 1),
		Int64Value(math.MaxInt64),
		Int64Value(math.MinInt64),
		Int64Value(math.MinInt64 + 1),
		Int64Value(9223372036854774784), // largest float64 < 2^63
		Uint64Value(0),
		Uint64Value(1),
		Uint64Value(42),
		Uint64Value((uint64(1) << 53) - 1),
		Uint64Value(uint64(1) << 53),
		Uint64Value((uint64(1) << 53) + 1),
		Uint64Value(math.MaxInt64),
		Uint64Value(uint64(math.MaxInt64) + 1), // 2^63
		Uint64Value(math.MaxUint64 - 1),
		Uint64Value(math.MaxUint64),
		Uint64Value(18446744073709549568), // largest float64 < 2^64
		Float64Value(0.0),
		Float64Value(negZero),
		Float64Value(1.0),
		Float64Value(-1.0),
		Float64Value(1.5),
		Float64Value(42.0),
		Float64Value(float64(int64(1) << 53)),
		Float64Value(float64((int64(1) << 53) + 2)),
		Float64Value(float64(math.MinInt64)),
		Float64Value(9223372036854774784.0),  // 2^63 - 1024
		Float64Value(9223372036854775808.0),  // 2^63
		Float64Value(18446744073709549568.0), // 2^64 - 2048
		Float64Value(18446744073709551616.0), // 2^64
		Float64Value(math.Inf(1)),
		Float64Value(math.Inf(-1)),
		Float64Value(math.NaN()),
		DateTimeValue(0),
		DateTimeValue(1),
		DateTimeValue(-1),
		DateTimeValue(42),
		DateTimeValue(int64(1) << 53),
		DateTimeValue((int64(1) << 53) + 1),
		DateTimeValue(math.MinInt64),
		DateTimeValue(math.MaxInt64),
		StringValue(""),
		StringValue("0"),
		StringValue("1"),
		StringValue("42"),
		StringValue("NaN"),
		StringValue("alpha"),
		StringValue("beta"),
		BytesValue(nil),
		BytesValue([]byte{}),
		BytesValue([]byte("alpha")),
		ObjectIDValue(oid1),
		ObjectIDValue(oid2),
		ArrayValue(nil),
		ArrayValue([]Value{Int64Value(1), Int64Value(2)}),
		ArrayValue([]Value{NullValue()}),
		ArrayValue([]Value{Float64Value(math.NaN())}),
		ArrayValue([]Value{Float64Value(negZero)}),
		ArrayValue([]Value{DateTimeValue(42)}),
		ArrayValue([]Value{Int64Value((int64(1) << 53) + 1)}),
		ArrayValue([]Value{StringValue("alpha"), Int64Value(999)}),
		ObjectValue([]Value{StringValue("a"), Int64Value(1)}),
		ObjectValue(nil),
	}
}

func assertEvalInResultEqual(t *testing.T, ctx string, got, want Value) {
	t.Helper()
	if got.Kind != want.Kind || (got.Kind == KindBool && got.Bool != want.Bool) {
		t.Fatalf("%s: got (%s, %v), want (%s, %v)", ctx, got.Kind, got.Bool, want.Kind, want.Bool)
	}
}

func TestEvalInList_BoundaryAndSemanticsParity(t *testing.T) {
	probes := inListBoundaryValues()
	// Include NullSemantics(2) to also cover generic non-SQL document semantics
	// where Missing == Null and DateTime shares numeric rank 2.
	semanticsList := []NullSemantics{NullSemanticsSQL, NullSemanticsMongo, NullSemantics(2)}

	lists := []struct {
		name string
		vals []Value
	}{
		{name: "empty", vals: nil},
		{name: "small_len_1", vals: []Value{Int64Value(42)}},
		{name: "small_len_7", vals: []Value{Int64Value(1), Int64Value(2), Int64Value(3), Float64Value(math.NaN()), NullValue(), DateTimeValue(42), StringValue("alpha")}},
		{name: "threshold_len_8_ints", vals: []Value{
			Int64Value(0), Int64Value(1), Int64Value(-1), Int64Value(42),
			Int64Value(int64(1) << 53), Int64Value((int64(1) << 53) + 1),
			Int64Value(math.MaxInt64), Int64Value(math.MinInt64),
		}},
		{name: "threshold_len_8_floats_specials", vals: []Value{
			Float64Value(math.Copysign(0, -1)), Float64Value(1.5),
			Float64Value(float64(int64(1) << 53)), Float64Value(9223372036854775808.0),
			Float64Value(18446744073709551616.0), Float64Value(math.Inf(1)),
			Float64Value(math.Inf(-1)), Float64Value(math.NaN()),
		}},
		{name: "threshold_len_8_no_nan", vals: []Value{
			Float64Value(0.0), Float64Value(1.0), Float64Value(-1.0), Float64Value(42.0),
			Float64Value(float64(math.MinInt64)), Float64Value(9223372036854774784.0),
			Float64Value(math.Inf(1)), Float64Value(math.Inf(-1)),
		}},
		{name: "datetime_isolated_10", vals: []Value{
			DateTimeValue(0), DateTimeValue(1), DateTimeValue(-1), DateTimeValue(42),
			DateTimeValue(100), DateTimeValue(200), DateTimeValue(int64(1) << 53),
			DateTimeValue((int64(1) << 53) + 1), DateTimeValue(math.MinInt64), DateTimeValue(math.MaxInt64),
		}},
		{name: "uint64_edges_10", vals: []Value{
			Uint64Value(0), Uint64Value(1), Uint64Value(42),
			Uint64Value((uint64(1) << 53) - 1), Uint64Value(uint64(1) << 53), Uint64Value((uint64(1) << 53) + 1),
			Uint64Value(math.MaxInt64), Uint64Value(uint64(math.MaxInt64) + 1),
			Uint64Value(18446744073709549568), Uint64Value(math.MaxUint64),
		}},
		{name: "strings_and_null_10", vals: []Value{
			StringValue(""), StringValue("0"), StringValue("1"), StringValue("alpha"),
			StringValue("gamma"), StringValue("delta"), StringValue("eps"),
			StringValue("zeta"), NullValue(), MissingValue(),
		}},
		{name: "all_boundary_mixed", vals: probes},
		{name: "all_boundary_without_null_or_nan", vals: func() []Value {
			out := make([]Value, 0, len(probes))
			for _, p := range probes {
				if p.IsNullOrMissing() || (p.Kind == KindFloat64 && math.IsNaN(p.F64)) {
					continue
				}
				out = append(out, p)
			}
			return out
		}()},
	}

	resolveSlot := func(path string) int {
		if path == "x" {
			return 0
		}
		return -1
	}

	for _, tc := range lists {
		for _, negated := range []bool{false, true} {
			for _, matchArr := range []bool{false, true} {
				ast := &Expr{
					Kind:           ExprInList,
					Child:          Field("x"),
					List:           tc.vals,
					Negated:        negated,
					MatchArrayElem: matchArr,
				}
				ce, err := CompileExpr(ast, resolveSlot, nil)
				if err != nil {
					t.Fatalf("CompileExpr(%s): %v", tc.name, err)
				}
				for _, sem := range semanticsList {
					for pi, pv := range probes {
						got, err := ce.Eval([]Value{pv}, RowMeta{}, nil, sem)
						if err != nil {
							t.Fatalf("%s neg=%v arr=%v sem=%v probe[%d]=%v: err=%v", tc.name, negated, matchArr, sem, pi, pv.Kind, err)
						}
						want := evalInListReference(pv, tc.vals, negated, matchArr, sem)
						assertEvalInResultEqual(
							t,
							fmt.Sprintf("%s neg=%v arr=%v sem=%v probe[%d](kind=%s,i64=%d,u64=%d,f64=%v)", tc.name, negated, matchArr, sem, pi, pv.Kind, pv.I64, pv.U64, pv.F64),
							got,
							want,
						)
					}
				}
			}
		}
	}
}

func TestEvalInList_RandomizedParity(t *testing.T) {
	rng := rand.New(rand.NewSource(1258))
	pool := inListBoundaryValues()
	semanticsList := []NullSemantics{NullSemanticsSQL, NullSemanticsMongo, NullSemantics(2)}
	resolveSlot := func(path string) int { return 0 }

	for trial := 0; trial < 120; trial++ {
		n := 8 + rng.Intn(40)
		list := make([]Value, n)
		for i := 0; i < n; i++ {
			list[i] = pool[rng.Intn(len(pool))]
		}
		negated := rng.Intn(2) == 1
		matchArr := rng.Intn(2) == 1
		ce, err := CompileExpr(&Expr{
			Kind:           ExprInList,
			Child:          Field("x"),
			List:           list,
			Negated:        negated,
			MatchArrayElem: matchArr,
		}, resolveSlot, nil)
		if err != nil {
			t.Fatalf("trial %d CompileExpr: %v", trial, err)
		}
		for _, sem := range semanticsList {
			for pi, pv := range pool {
				got, err := ce.Eval([]Value{pv}, RowMeta{}, nil, sem)
				if err != nil {
					t.Fatalf("trial %d sem=%v probe[%d]: %v", trial, sem, pi, err)
				}
				want := evalInListReference(pv, list, negated, matchArr, sem)
				assertEvalInResultEqual(t, fmt.Sprintf("trial=%d sem=%v neg=%v arr=%v probe=%d", trial, sem, negated, matchArr, pi), got, want)
			}
		}
	}
}

func BenchmarkEvalInList_1024(b *testing.B) {
	resolveSlot := func(path string) int { return 0 }

	b.Run("Int64_Hit_Last", func(b *testing.B) {
		vals := make([]Value, 1024)
		for i := range vals {
			vals[i] = Int64Value(int64(i + 1))
		}
		ce, err := CompileExpr(In(Field("x"), vals...), resolveSlot, nil)
		if err != nil {
			b.Fatal(err)
		}
		tuple := []Value{Int64Value(1024)}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			ok, err := ce.EvalBool(tuple, RowMeta{}, nil, NullSemanticsSQL)
			if err != nil || !ok {
				b.Fatalf("unexpected result ok=%v err=%v", ok, err)
			}
		}
	})

	b.Run("Int64_Miss", func(b *testing.B) {
		vals := make([]Value, 1024)
		for i := range vals {
			vals[i] = Int64Value(int64(i + 1))
		}
		ce, err := CompileExpr(In(Field("x"), vals...), resolveSlot, nil)
		if err != nil {
			b.Fatal(err)
		}
		tuple := []Value{Int64Value(999999)}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			ok, err := ce.EvalBool(tuple, RowMeta{}, nil, NullSemanticsSQL)
			if err != nil || ok {
				b.Fatalf("unexpected result ok=%v err=%v", ok, err)
			}
		}
	})

	b.Run("String_Hit_Last", func(b *testing.B) {
		vals := make([]Value, 1024)
		for i := range vals {
			vals[i] = StringValue(fmt.Sprintf("key-%06d", i+1))
		}
		ce, err := CompileExpr(In(Field("x"), vals...), resolveSlot, nil)
		if err != nil {
			b.Fatal(err)
		}
		tuple := []Value{StringValue("key-001024")}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			ok, err := ce.EvalBool(tuple, RowMeta{}, nil, NullSemanticsSQL)
			if err != nil || !ok {
				b.Fatalf("unexpected result ok=%v err=%v", ok, err)
			}
		}
	})

	b.Run("String_Miss", func(b *testing.B) {
		vals := make([]Value, 1024)
		for i := range vals {
			vals[i] = StringValue(fmt.Sprintf("key-%06d", i+1))
		}
		ce, err := CompileExpr(In(Field("x"), vals...), resolveSlot, nil)
		if err != nil {
			b.Fatal(err)
		}
		tuple := []Value{StringValue("key-999999")}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			ok, err := ce.EvalBool(tuple, RowMeta{}, nil, NullSemanticsSQL)
			if err != nil || ok {
				b.Fatalf("unexpected result ok=%v err=%v", ok, err)
			}
		}
	})
}
