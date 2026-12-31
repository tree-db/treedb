package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"encoding/json"
	"math"
	"reflect"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func decodeJSONUseNumber(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		t.Fatalf("decode %q: %v", string(raw), err)
	}
	return m
}

func TestPatchJSONDocument_Int64PrecisionAndFlatOps(t *testing.T) {
	t.Run("preserve_untouched_and_incremented_gt_2p53", func(t *testing.T) {
		current := []byte(`{"_id":"k1","big":9007199254740993,"cnt":9007199254740993,"name":"alice","ok":true,"empty":null}`)
		ops := []compiledUpdateOp{
			{Path: "cnt", Kind: updateOpInc, DeltaI64: 1},
			{Path: "name", Kind: updateOpSet, Val: query.StringValue("bob")},
		}
		out, changed, err := patchJSONDocument(current, ops)
		if err != nil {
			t.Fatalf("patchJSONDocument: %v", err)
		}
		if !changed {
			t.Fatalf("expected changed=true")
		}
		got := decodeJSONUseNumber(t, out)
		if gotBig, ok := got["big"].(json.Number); !ok || gotBig.String() != "9007199254740993" {
			t.Fatalf("big precision lost: got %#v (%T)", got["big"], got["big"])
		}
		if gotCnt, ok := got["cnt"].(json.Number); !ok || gotCnt.String() != "9007199254740994" {
			t.Fatalf("cnt precision lost: got %#v (%T)", got["cnt"], got["cnt"])
		}
		if got["name"] != "bob" || got["ok"] != true || got["empty"] != nil || got["_id"] != "k1" {
			t.Fatalf("unexpected patched doc: %#v", got)
		}
	})

	t.Run("unchanged_returns_false", func(t *testing.T) {
		current := []byte(`{"_id":"k1","cnt":7,"name":"alice"}`)
		ops := []compiledUpdateOp{
			{Path: "cnt", Kind: updateOpSet, Val: query.Int64Value(7)},
		}
		out, changed, err := patchJSONDocument(current, ops)
		if err != nil {
			t.Fatalf("patchJSONDocument: %v", err)
		}
		if changed {
			t.Fatalf("expected changed=false, out=%q", string(out))
		}
		if !bytes.Equal(out, current) {
			t.Fatalf("got %q want %q", string(out), string(current))
		}
	})

	t.Run("set_new_key_and_inc_missing_or_null", func(t *testing.T) {
		current := []byte(`{"a":1,"n":null}`)
		ops := []compiledUpdateOp{
			{Path: "new_k", Kind: updateOpSet, Val: query.Uint64Value(18446744073709551615)},
			{Path: "missing", Kind: updateOpInc, DeltaI64: 5},
			{Path: "n", Kind: updateOpInc, DeltaI64: 5},
		}
		out, changed, err := patchJSONDocument(current, ops)
		if err != nil {
			t.Fatalf("patchJSONDocument: %v", err)
		}
		if !changed {
			t.Fatalf("expected changed=true")
		}
		got := decodeJSONUseNumber(t, out)
		if got["a"] != json.Number("1") {
			t.Fatalf("unexpected a: %#v", got["a"])
		}
		if got["new_k"] != json.Number("18446744073709551615") {
			t.Fatalf("unexpected new_k: %#v", got["new_k"])
		}
		if got["n"] != nil {
			t.Fatalf("expected n to remain nil, got %#v", got["n"])
		}
		if _, exists := got["missing"]; exists {
			t.Fatalf("expected missing key to remain absent, got %#v", got)
		}
	})

	t.Run("tier2_map_path_preserves_int64_with_unset_and_html_chars", func(t *testing.T) {
		current := []byte(`{"big":9007199254740993,"drop":1,"tag":"ok"}`)
		ops := []compiledUpdateOp{
			{Path: "drop", Kind: updateOpUnset},
			{Path: "tag", Kind: updateOpSet, Val: query.StringValue("a<b>c")},
		}
		out, changed, err := patchJSONDocument(current, ops)
		if err != nil {
			t.Fatalf("patchJSONDocument: %v", err)
		}
		if !changed {
			t.Fatalf("expected changed=true")
		}
		if !bytes.Contains(out, []byte(`\u003cb\u003e`)) {
			t.Fatalf("expected HTML escaping parity with json.Marshal, got %q", string(out))
		}
		got := decodeJSONUseNumber(t, out)
		if got["big"] != json.Number("9007199254740993") {
			t.Fatalf("big precision lost: %#v", got["big"])
		}
		if _, exists := got["drop"]; exists {
			t.Fatalf("expected drop to be unset")
		}
		if got["tag"] != "a<b>c" {
			t.Fatalf("unexpected tag: %#v", got["tag"])
		}
	})

	t.Run("not_null_and_duplicate_op_paths", func(t *testing.T) {
		notNullCol := &collections.RowColumnDef{Name: "req", Type: collections.RowColString, Nullable: false}
		current := []byte(`{"req":"ok","x":1}`)
		if _, _, err := patchJSONDocument(current, []compiledUpdateOp{
			{Path: "req", Kind: updateOpSet, Val: query.NullValue(), RowCol: notNullCol},
		}); err == nil {
			t.Fatalf("expected NOT NULL violation error")
		}
		out, changed, err := patchJSONDocument(current, []compiledUpdateOp{
			{Path: "x", Kind: updateOpSet, Val: query.Int64Value(2)},
			{Path: "x", Kind: updateOpInc, DeltaI64: 3},
		})
		if err != nil || !changed {
			t.Fatalf("duplicate op paths failed: changed=%v err=%v", changed, err)
		}
		got := decodeJSONUseNumber(t, out)
		if got["x"] != json.Number("5") {
			t.Fatalf("expected x=5, got %#v", got["x"])
		}
	})

	t.Run("utf8_and_float_and_int_overflow", func(t *testing.T) {
		current := []byte(`{"city":"café","score":1.5e2,"i":9223372036854775807}`)
		out, changed, err := patchJSONDocument(current, []compiledUpdateOp{
			{Path: "city", Kind: updateOpSet, Val: query.StringValue("nyc")},
		})
		if err != nil || !changed {
			t.Fatalf("utf8 flat doc patch failed: changed=%v err=%v", changed, err)
		}
		got := decodeJSONUseNumber(t, out)
		if got["city"] != "nyc" || got["score"] != json.Number("1.5e2") || got["i"] != json.Number("9223372036854775807") {
			t.Fatalf("unexpected doc: %#v", got)
		}
		if _, _, err := patchJSONDocument(current, []compiledUpdateOp{
			{Path: "i", Kind: updateOpInc, DeltaI64: 1},
		}); err == nil {
			t.Fatalf("expected int64 overflow error")
		}
	})

	t.Run("uint64_inc_above_max_int64", func(t *testing.T) {
		current := []byte(`{"u":9223372036854775808}`)
		out, changed, err := patchJSONDocument(current, []compiledUpdateOp{
			{Path: "u", Kind: updateOpInc, DeltaI64: 2},
		})
		if err != nil || !changed {
			t.Fatalf("uint64 inc failed: changed=%v err=%v", changed, err)
		}
		got := decodeJSONUseNumber(t, out)
		if got["u"] != json.Number("9223372036854775810") {
			t.Fatalf("expected u=9223372036854775810, got %#v", got["u"])
		}
	})

	t.Run("assignment_order_error_parity", func(t *testing.T) {
		legacyPatch := func(current []byte, ops []compiledUpdateOp) error {
			dec := json.NewDecoder(bytes.NewReader(current))
			dec.UseNumber()
			var m map[string]any
			if err := dec.Decode(&m); err != nil {
				return err
			}
			return applyOpsToMap(m, ops)
		}
		for _, tc := range []struct {
			name    string
			current string
			ops     []compiledUpdateOp
		}{
			{
				name:    "unsorted_doc_a_before_b",
				current: `{"b":9223372036854775807,"a":9223372036854775807}`,
				ops: []compiledUpdateOp{
					{Path: "a", Kind: updateOpInc, DeltaI64: 1},
					{Path: "b", Kind: updateOpInc, DeltaI64: 1},
				},
			},
			{
				name:    "sorted_doc_b_before_a",
				current: `{"a":9223372036854775807,"b":9223372036854775807}`,
				ops: []compiledUpdateOp{
					{Path: "b", Kind: updateOpInc, DeltaI64: 1},
					{Path: "a", Kind: updateOpInc, DeltaI64: 1},
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, _, gotErr := patchJSONDocument([]byte(tc.current), tc.ops)
				wantErr := legacyPatch([]byte(tc.current), tc.ops)
				if gotErr == nil || wantErr == nil {
					t.Fatalf("expected errors: got=%v want=%v", gotErr, wantErr)
				}
				if gotErr.Error() != wantErr.Error() {
					t.Fatalf("error mismatch: got %q want %q", gotErr.Error(), wantErr.Error())
				}
			})
		}
	})

	t.Run("canonical_marshal_output_and_changed_parity", func(t *testing.T) {
		legacyPatch := func(current []byte, ops []compiledUpdateOp) ([]byte, bool, error) {
			dec := json.NewDecoder(bytes.NewReader(current))
			dec.UseNumber()
			var m map[string]any
			if err := dec.Decode(&m); err != nil {
				return nil, false, err
			}
			if err := applyOpsToMap(m, ops); err != nil {
				return nil, false, err
			}
			out, err := json.Marshal(m)
			if err != nil {
				return nil, false, err
			}
			return out, !bytes.Equal(current, out), nil
		}
		for _, tc := range []struct {
			name    string
			current string
			ops     []compiledUpdateOp
		}{
			{
				name:    "unsorted_keys_noop_still_canonicalizes",
				current: `{"z":1,"a":2}`,
				ops:     []compiledUpdateOp{{Path: "a", Kind: updateOpSet, Val: query.Int64Value(2)}},
			},
			{
				name:    "untouched_html_chars",
				current: `{"a":1,"s":"x<y>z&w"}`,
				ops:     []compiledUpdateOp{{Path: "a", Kind: updateOpSet, Val: query.Int64Value(1)}},
			},
			{
				name:    "untouched_line_separators",
				current: "{\"a\":1,\"s\":\"x\u2028y\u2029z\"}",
				ops:     []compiledUpdateOp{{Path: "a", Kind: updateOpSet, Val: query.Int64Value(1)}},
			},
			{
				name:    "inserted_new_key_sorted",
				current: `{"c":1}`,
				ops:     []compiledUpdateOp{{Path: "a", Kind: updateOpSet, Val: query.Int64Value(2)}},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				gotOut, gotChanged, gotErr := patchJSONDocument([]byte(tc.current), tc.ops)
				wantOut, wantChanged, wantErr := legacyPatch([]byte(tc.current), tc.ops)
				if gotErr != nil || wantErr != nil {
					t.Fatalf("unexpected error: got=%v want=%v", gotErr, wantErr)
				}
				if gotChanged != wantChanged || !bytes.Equal(gotOut, wantOut) {
					t.Fatalf("parity mismatch: got (%q, %v) want (%q, %v)", string(gotOut), gotChanged, string(wantOut), wantChanged)
				}
			})
		}
	})
}

func TestPatchJSONDocument_FallbackCases(t *testing.T) {
	cases := []struct {
		name    string
		current string
		ops     []compiledUpdateOp
		wantErr bool
		check   func(t *testing.T, out []byte)
	}{
		{
			name:    "nested_object",
			current: `{"nested":{"a":9007199254740993},"cnt":1}`,
			ops:     []compiledUpdateOp{{Path: "cnt", Kind: updateOpInc, DeltaI64: 1}},
			check: func(t *testing.T, out []byte) {
				got := decodeJSONUseNumber(t, out)
				nested := got["nested"].(map[string]any)
				if nested["a"] != json.Number("9007199254740993") || got["cnt"] != json.Number("2") {
					t.Fatalf("unexpected doc: %#v", got)
				}
			},
		},
		{
			name:    "nested_array",
			current: `{"arr":[1,9007199254740993],"cnt":1}`,
			ops:     []compiledUpdateOp{{Path: "cnt", Kind: updateOpInc, DeltaI64: 2}},
			check: func(t *testing.T, out []byte) {
				got := decodeJSONUseNumber(t, out)
				arr := got["arr"].([]any)
				if arr[1] != json.Number("9007199254740993") || got["cnt"] != json.Number("3") {
					t.Fatalf("unexpected doc: %#v", got)
				}
			},
		},
		{
			name:    "escaped_string",
			current: `{"s":"hello \"world\"\nline2","cnt":1}`,
			ops:     []compiledUpdateOp{{Path: "cnt", Kind: updateOpInc, DeltaI64: 1}},
			check: func(t *testing.T, out []byte) {
				got := decodeJSONUseNumber(t, out)
				if got["s"] != "hello \"world\"\nline2" || got["cnt"] != json.Number("2") {
					t.Fatalf("unexpected doc: %#v", got)
				}
			},
		},
		{
			name:    "duplicate_keys_last_wins_like_json_decoder",
			current: `{"cnt":1,"cnt":10}`,
			ops:     []compiledUpdateOp{{Path: "cnt", Kind: updateOpInc, DeltaI64: 1}},
			check: func(t *testing.T, out []byte) {
				got := decodeJSONUseNumber(t, out)
				if got["cnt"] != json.Number("11") {
					t.Fatalf("expected cnt=11, got %#v", got["cnt"])
				}
			},
		},
		{
			name:    "trailing_garbage_matches_decoder",
			current: `{"cnt":1} trailing`,
			ops:     []compiledUpdateOp{{Path: "cnt", Kind: updateOpInc, DeltaI64: 1}},
			check: func(t *testing.T, out []byte) {
				got := decodeJSONUseNumber(t, out)
				if got["cnt"] != json.Number("2") {
					t.Fatalf("expected cnt=2, got %#v", got["cnt"])
				}
			},
		},
		{
			name:    "json_null_document",
			current: `null`,
			ops:     []compiledUpdateOp{{Path: "cnt", Kind: updateOpSet, Val: query.Int64Value(4)}},
			check: func(t *testing.T, out []byte) {
				got := decodeJSONUseNumber(t, out)
				if got["cnt"] != json.Number("4") {
					t.Fatalf("expected cnt=4, got %#v", got)
				}
			},
		},
		{
			name:    "invalid_json",
			current: `{"cnt":`,
			ops:     []compiledUpdateOp{{Path: "cnt", Kind: updateOpInc, DeltaI64: 1}},
			wantErr: true,
		},
		{
			name:    "invalid_leading_zero_number",
			current: `{"cnt":01}`,
			ops:     []compiledUpdateOp{{Path: "cnt", Kind: updateOpInc, DeltaI64: 1}},
			wantErr: true,
		},
		{
			name:    "invalid_trailing_comma",
			current: `{"cnt":1,}`,
			ops:     []compiledUpdateOp{{Path: "cnt", Kind: updateOpInc, DeltaI64: 1}},
			wantErr: true,
		},
		{
			name:    "invalid_json_with_not_null_op_returns_json_error",
			current: `{"req":"ok","bad":[}`,
			ops: []compiledUpdateOp{{
				Path:   "req",
				Kind:   updateOpSet,
				Val:    query.NullValue(),
				RowCol: &collections.RowColumnDef{Name: "req", Type: collections.RowColString, Nullable: false},
			}},
			wantErr: true,
			check:   func(t *testing.T, _ []byte) {},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, _, err := patchJSONDocument([]byte(tc.current), tc.ops)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for %q, got out=%q", tc.current, string(out))
				}
				if tc.name == "invalid_json_with_not_null_op_returns_json_error" {
					if _, isSyntax := err.(*json.SyntaxError); !isSyntax {
						t.Fatalf("expected *json.SyntaxError, got %T: %v", err, err)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for %q: %v", tc.current, err)
			}
			tc.check(t, out)
		})
	}
}

func TestPatchJSONDocumentWithDomainChecks(t *testing.T) {
	ctx := context.Background()
	dom := &persistedUserType{
		Name:     "pos_int",
		Kind:     UserTypeDomain,
		BaseType: "BIGINT",
		DomainChecks: []persistedDomainCheck{
			{Name: "pos", ExprSQL: "VALUE > 0"},
		},
	}
	incOp := compiledUpdateOp{Path: "bal", Kind: updateOpInc, DeltaI64: -5}
	domChecks := []docDomainIncCheck{{op: incOp, ut: dom}}

	for _, tc := range []struct {
		name    string
		current string
		wantErr bool
	}{
		{name: "flat_fastpath_valid", current: `{"bal":10,"label":"ok"}`, wantErr: false},
		{name: "flat_fastpath_violates", current: `{"bal":3,"label":"ok"}`, wantErr: true},
		{name: "nested_fallback_valid", current: `{"bal":10,"meta":{"k":"v"}}`, wantErr: false},
		{name: "nested_fallback_violates", current: `{"bal":3,"meta":{"k":"v"}}`, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, changed, err := patchJSONDocumentWithDomainChecks(ctx, []byte(tc.current), []compiledUpdateOp{incOp}, domChecks)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected domain check error, got out=%q", string(out))
				}
				return
			}
			if err != nil || !changed {
				t.Fatalf("expected success and changed=true, got changed=%v err=%v", changed, err)
			}
			got := decodeJSONUseNumber(t, out)
			if got["bal"] != json.Number("5") {
				t.Fatalf("expected bal=5, got %#v", got["bal"])
			}
		})
	}
}

func TestSanitizeForBSON_ConversionsAndCOW(t *testing.T) {
	t.Run("uint64_conversion_semantics", func(t *testing.T) {
		wantLargeDec, err := bson.ParseDecimal128("9223372036854775808")
		if err != nil {
			t.Fatalf("ParseDecimal128: %v", err)
		}
		wantMaxDec, err := bson.ParseDecimal128("18446744073709551615")
		if err != nil {
			t.Fatalf("ParseDecimal128 max: %v", err)
		}

		safeNested := map[string]any{"s": "untouched", "i": int64(7)}
		in := map[string]any{
			"fit":    uint64(math.MaxInt64),
			"over":   uint64(math.MaxInt64) + 1,
			"max":    uint64(math.MaxUint64),
			"safe":   safeNested,
			"arr":    []any{"ok", uint64(42), map[string]any{"deep": uint64(math.MaxUint64)}},
			"arrOk":  []any{"a", int64(1), true},
			"strVal": "hello",
		}
		got := sanitizeForBSON(in).(map[string]any)
		if got["fit"] != int64(math.MaxInt64) {
			t.Fatalf("fit: got %#v (%T)", got["fit"], got["fit"])
		}
		if got["over"] != wantLargeDec {
			t.Fatalf("over: got %#v (%T) want %#v", got["over"], got["over"], wantLargeDec)
		}
		if got["max"] != wantMaxDec {
			t.Fatalf("max: got %#v (%T) want %#v", got["max"], got["max"], wantMaxDec)
		}
		// Original map must not be mutated when copy-on-write triggers.
		if _, isU64 := in["fit"].(uint64); !isU64 {
			t.Fatalf("original map was mutated: %#v", in["fit"])
		}
		// Untouched sibling subtrees are reused directly.
		if reflect.ValueOf(got["safe"]).Pointer() != reflect.ValueOf(safeNested).Pointer() {
			t.Fatalf("expected untouched sibling map to be reused")
		}
		if reflect.ValueOf(got["arrOk"]).Pointer() != reflect.ValueOf(in["arrOk"]).Pointer() {
			t.Fatalf("expected untouched sibling slice to be reused")
		}
		arr := got["arr"].([]any)
		if arr[1] != int64(42) {
			t.Fatalf("arr[1]: got %#v (%T)", arr[1], arr[1])
		}
		deep := arr[2].(map[string]any)
		if deep["deep"] != wantMaxDec {
			t.Fatalf("arr[2].deep: got %#v (%T)", deep["deep"], deep["deep"])
		}
	})

	t.Run("zero_alloc_when_no_uint64", func(t *testing.T) {
		doc := map[string]any{
			"_id":    "k1",
			"cnt":    int64(123),
			"score":  float64(9.5),
			"active": true,
			"name":   "alice",
			"nested": map[string]any{"x": int64(1), "y": "z"},
			"tags":   []any{"a", "b", map[string]any{"k": int64(2)}},
		}
		var sink any
		allocs := testing.AllocsPerRun(1000, func() {
			sink = sanitizeForBSON(doc)
		})
		if allocs != 0 {
			t.Fatalf("expected 0 allocs/run for BSON-safe doc, got %v", allocs)
		}
		if reflect.ValueOf(sink).Pointer() != reflect.ValueOf(doc).Pointer() {
			t.Fatalf("expected identical map pointer for BSON-safe doc")
		}
	})
}

func TestPatchJSONDocument_ExactSpliceAlloc(t *testing.T) {
	longVal := string(bytes.Repeat([]byte("a"), 512))
	shrinkDoc := []byte(`{"_id":"k1","counter":42,"payload":"` + longVal + `"}`)
	shrinkOps := []compiledUpdateOp{{Path: "payload", Kind: updateOpSet, Val: query.StringValue("x")}}

	growDoc := []byte(`{"_id":"k1","counter":42,"payload":"x"}`)
	growOps := []compiledUpdateOp{{Path: "payload", Kind: updateOpSet, Val: query.StringValue(longVal)}}

	for _, tc := range []struct {
		name    string
		current []byte
		ops     []compiledUpdateOp
		wantLen int
	}{
		{name: "shrink_string", current: shrinkDoc, ops: shrinkOps, wantLen: len(`{"_id":"k1","counter":42,"payload":"x"}`)},
		{name: "grow_string", current: growDoc, ops: growOps, wantLen: len(`{"_id":"k1","counter":42,"payload":"` + longVal + `"}`)},
		{
			name:    "inc_large_int_no_boxing",
			current: []byte(`{"_id":"k1","counter":1000}`),
			ops:     []compiledUpdateOp{{Path: "counter", Kind: updateOpInc, DeltaI64: 1}},
			wantLen: len(`{"_id":"k1","counter":1001}`),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out []byte
			allocs := testing.AllocsPerRun(200, func() {
				var changed bool
				var err error
				out, changed, err = patchJSONDocument(tc.current, tc.ops)
				if err != nil || !changed {
					t.Fatalf("unexpected result: changed=%v err=%v", changed, err)
				}
			})
			if allocs != 1 {
				t.Fatalf("expected 1 alloc/run, got %v", allocs)
			}
			if len(out) != tc.wantLen {
				t.Fatalf("len(out)=%d want=%d", len(out), tc.wantLen)
			}
			if cap(out) != len(out) {
				t.Fatalf("expected exact capacity cap(out)=len(out), got cap=%d len=%d", cap(out), len(out))
			}
		})
	}

	t.Run("late_fallback_zero_alloc", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			doc  []byte
			ops  []compiledUpdateOp
		}{
			{
				name: "unmatched_insert_key",
				doc:  []byte(`{"a":1,"b":2,"z":9223372036854775807}`),
				ops:  []compiledUpdateOp{{Path: "new_key", Kind: updateOpSet, Val: query.Int64Value(1)}},
			},
			{
				name: "late_unsorted_key",
				doc:  []byte(`{"a":1,"c":2,"b":3}`),
				ops:  []compiledUpdateOp{{Path: "a", Kind: updateOpInc, DeltaI64: 1}},
			},
			{
				name: "late_escape_char_after_large_inc",
				doc:  []byte(`{"a":1000,"z":"ok<bad"}`),
				ops:  []compiledUpdateOp{{Path: "a", Kind: updateOpInc, DeltaI64: 1}},
			},
			{
				name: "late_overflow_after_large_inc",
				doc:  []byte(`{"a":1000,"z":9223372036854775807}`),
				ops: []compiledUpdateOp{
					{Path: "a", Kind: updateOpInc, DeltaI64: 1},
					{Path: "z", Kind: updateOpInc, DeltaI64: 1},
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var fieldBuf [32]flatJSONField
				fields, ok := scanFlatJSONFields(tc.doc, fieldBuf[:])
				if !ok {
					t.Fatalf("expected valid flat JSON")
				}
				allocs := testing.AllocsPerRun(200, func() {
					if _, _, handled := trySpliceFlatJSONFields(tc.doc, fields, tc.ops); handled {
						t.Fatalf("expected fallback (handled=false)")
					}
				})
				if allocs != 0 {
					t.Fatalf("expected 0 allocs/run on late fallback, got %v", allocs)
				}
			})
		}
	})
}

func BenchmarkPatchJSONDocument(b *testing.B) {
	b.Run("default", func(b *testing.B) {
		current := []byte(`{"_id":"user:00000042","active":true,"balance":9007199254740993,"city":"nyc","counter":42,"email":"alice@example.com","name":"alice","tier":"gold"}`)
		ops := []compiledUpdateOp{
			{Path: "counter", Kind: updateOpInc, DeltaI64: 1},
			{Path: "name", Kind: updateOpSet, Val: query.StringValue("bob")},
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, changed, err := patchJSONDocument(current, ops)
			if err != nil || !changed || len(out) == 0 {
				b.Fatalf("unexpected result: len=%d changed=%v err=%v", len(out), changed, err)
			}
		}
	})

	longVal := string(bytes.Repeat([]byte("a"), 512))
	b.Run("shrink_string", func(b *testing.B) {
		current := []byte(`{"_id":"user:00000042","counter":42,"payload":"` + longVal + `"}`)
		ops := []compiledUpdateOp{
			{Path: "payload", Kind: updateOpSet, Val: query.StringValue("x")},
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, changed, err := patchJSONDocument(current, ops)
			if err != nil || !changed || len(out) == 0 {
				b.Fatalf("unexpected result: len=%d changed=%v err=%v", len(out), changed, err)
			}
		}
	})

	b.Run("grow_string", func(b *testing.B) {
		current := []byte(`{"_id":"user:00000042","counter":42,"payload":"x"}`)
		ops := []compiledUpdateOp{
			{Path: "payload", Kind: updateOpSet, Val: query.StringValue(longVal)},
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, changed, err := patchJSONDocument(current, ops)
			if err != nil || !changed || len(out) == 0 {
				b.Fatalf("unexpected result: len=%d changed=%v err=%v", len(out), changed, err)
			}
		}
	})
}

func BenchmarkSanitizeForBSON(b *testing.B) {
	doc := map[string]any{
		"_id":     "user:00000042",
		"active":  true,
		"balance": int64(9007199254740993),
		"counter": int64(42),
		"name":    "alice",
		"nested":  map[string]any{"city": "nyc", "tier": "gold", "visits": int64(19)},
		"tags":    []any{"a", "b", "c"},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if sanitizeForBSON(doc) == nil {
			b.Fatal("nil result")
		}
	}
}

func TestNotNullIncFastPath_SkipsTupleExtractAndEnforcesNullMissing(t *testing.T) {
	ctx := context.Background()
	balCol := &collections.RowColumnDef{Name: "balance", Type: collections.RowColInt64, DeclaredType: "BIGINT", Nullable: false}
	colB := &collections.RowColumnDef{Name: "b", Type: collections.RowColInt64, DeclaredType: "BIGINT", Nullable: false}

	// (a) Flat sorted JSON with existing numeric NOT NULL field verifies both delta!=0 and delta==0.
	for _, tc := range []struct {
		name  string
		doc   string
		ops   []compiledUpdateOp
		chg   bool
		verOK bool
	}{
		{
			name:  "delta_nonzero_verified",
			doc:   `{"balance":100,"id":1}`,
			ops:   []compiledUpdateOp{{Path: "balance", Kind: updateOpInc, DeltaI64: 5, RowCol: balCol}},
			chg:   true,
			verOK: true,
		},
		{
			name:  "delta_zero_verified",
			doc:   `{"balance":100,"id":1}`,
			ops:   []compiledUpdateOp{{Path: "balance", Kind: updateOpInc, DeltaI64: 0, RowCol: balCol}},
			chg:   false,
			verOK: true,
		},
		{
			name:  "explicit_null_nonzero_unverified",
			doc:   `{"balance":null,"id":1}`,
			ops:   []compiledUpdateOp{{Path: "balance", Kind: updateOpInc, DeltaI64: 5, RowCol: balCol}},
			chg:   false,
			verOK: false,
		},
		{
			name:  "explicit_null_zero_unverified",
			doc:   `{"balance":null,"id":1}`,
			ops:   []compiledUpdateOp{{Path: "balance", Kind: updateOpInc, DeltaI64: 0, RowCol: balCol}},
			chg:   false,
			verOK: false,
		},
		{
			name:  "missing_field_unverified",
			doc:   `{"id":1}`,
			ops:   []compiledUpdateOp{{Path: "balance", Kind: updateOpInc, DeltaI64: 5, RowCol: balCol}},
			chg:   false,
			verOK: false,
		},
		{
			name:  "multi_col_b_null_unverified",
			doc:   `{"a":10,"b":null,"id":1}`,
			ops:   []compiledUpdateOp{{Path: "a", Kind: updateOpInc, DeltaI64: 1, RowCol: &collections.RowColumnDef{Name: "a", Type: collections.RowColInt64, DeclaredType: "BIGINT", Nullable: false}}, {Path: "b", Kind: updateOpInc, DeltaI64: 1, RowCol: colB}},
			chg:   true,
			verOK: false,
		},
		{
			name:  "duplicate_key_unverified",
			doc:   `{"balance":1,"balance":2,"id":1}`,
			ops:   []compiledUpdateOp{{Path: "balance", Kind: updateOpInc, DeltaI64: 1, RowCol: balCol}},
			chg:   true,
			verOK: false,
		},
		{
			name:  "unsorted_keys_unverified",
			doc:   `{"id":1,"balance":100}`,
			ops:   []compiledUpdateOp{{Path: "balance", Kind: updateOpInc, DeltaI64: 1, RowCol: balCol}},
			chg:   true,
			verOK: false,
		},
		{
			name:  "path_mismatch_unverified",
			doc:   `{"Balance":100,"id":1}`,
			ops:   []compiledUpdateOp{{Path: "Balance", Kind: updateOpInc, DeltaI64: 1, RowCol: balCol}},
			chg:   true,
			verOK: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, chg, verified, err := patchJSONDocumentVerified([]byte(tc.doc), tc.ops)
			if err != nil {
				t.Fatalf("patchJSONDocumentVerified(%s): %v", tc.doc, err)
			}
			if chg != tc.chg || verified != tc.verOK {
				t.Fatalf("got (chg=%v, verified=%v), want (%v, %v)", chg, verified, tc.chg, tc.verOK)
			}
		})
	}

	// (e) Generated column forces notNullIncVerified=false even on a flat valid JSON doc.
	t.Run("generated_col_forces_unverified", func(t *testing.T) {
		schemaWithGen := &collections.RowSchema{
			Columns: []collections.RowColumnDef{
				{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", PrimaryKey: true},
				*balCol,
				{Name: "doubled", Type: collections.RowColInt64, DeclaredType: "BIGINT", GeneratedExpr: "balance * 2"},
			},
		}
		_, _, _, verified, err := patchDocBytesWithGeneratedColsMatProjIntoCore(
			nil, ctx, nil, nil, schemaWithGen, "accounts", []byte("1"),
			collections.DocumentFormatJSON, []byte(`{"balance":100,"doubled":200,"id":1}`),
			nil, false,
			[]compiledUpdateOp{{Path: "balance", Kind: updateOpInc, DeltaI64: 5, RowCol: balCol}},
			nil, nil, nil, nil, false,
		)
		if err != nil {
			t.Fatalf("patchDocBytesWithGeneratedColsMatProjIntoCore: %v", err)
		}
		if verified {
			t.Fatalf("expected notNullIncVerified=false when schema has generated column")
		}
	})

	// (b)-(d) End-to-end SQL enforcement: null, missing, delta==0, and multi-col must return SQLSTATE 23502.
	t.Run("sql_enforces_23502", func(t *testing.T) {
		db, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, t.TempDir()))
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer func() { _ = db.Close() }()
		backend, err := db.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("backend: %v", err)
		}
		mgr := collections.NewCollectionManager(backend)
		defer func() { _ = mgr.Close() }()
		sqlDB := OpenDB(mgr)
		defer func() { _ = sqlDB.Close() }()

		if _, err := sqlDB.ExecContext(ctx, "CREATE TABLE nn_fast (id BIGINT PRIMARY KEY, a BIGINT NOT NULL, b BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')"); err != nil {
			t.Fatalf("create: %v", err)
		}
		col, err := mgr.OpenCollection("nn_fast")
		if err != nil {
			t.Fatalf("open col: %v", err)
		}
		meta := col.Meta()
		pkCol := meta.Options.DocumentConstraints.Columns[0].ToRowColumnDef()
		putRaw := func(id int64, raw string) {
			encID, eErr := collections.EncodeRowPrimaryKeyID(pkCol, collections.RowValue{Int64: id})
			if eErr != nil {
				t.Fatalf("encode id %d: %v", id, eErr)
			}
			if _, iErr := col.Insert(encID, []byte(raw)); iErr != nil {
				t.Fatalf("insert %d: %v", id, iErr)
			}
		}
		putRaw(1, `{"a":10,"b":null,"id":1}`) // explicit NULL b
		putRaw(2, `{"a":10,"id":2}`)          // missing b
		putRaw(3, `{"a":10,"b":20,"id":3}`)   // valid flat sorted row

		for _, tc := range []struct {
			name    string
			sql     string
			wantErr bool
		}{
			{"null_nonzero", "UPDATE nn_fast SET b = b + 1 WHERE id = 1", true},
			{"null_zero", "UPDATE nn_fast SET b = b + 0 WHERE id = 1", true},
			{"missing_nonzero", "UPDATE nn_fast SET b = b + 1 WHERE id = 2", true},
			{"missing_zero", "UPDATE nn_fast SET b = b + 0 WHERE id = 2", true},
			{"multi_col_b_null", "UPDATE nn_fast SET a = a + 1, b = b + 1 WHERE id = 1", true},
			{"from_values_null", "UPDATE nn_fast SET a = a + v.d, b = b + v.d FROM (VALUES (1, 1)) AS v(id, d) WHERE nn_fast.id = v.id", true},
			{"from_values_missing", "UPDATE nn_fast SET b = b + v.d FROM (VALUES (2, 1)) AS v(id, d) WHERE nn_fast.id = v.id", true},
			{"valid_nonzero", "UPDATE nn_fast SET a = a + 5, b = b + 7 WHERE id = 3", false},
			{"valid_zero", "UPDATE nn_fast SET b = b + 0 WHERE id = 3", false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tx, err := sqlDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
				if err != nil {
					t.Fatalf("begin: %v", err)
				}
				_, err = tx.ExecContext(ctx, tc.sql)
				if err == nil {
					err = tx.Commit()
				} else {
					_ = tx.Rollback()
				}
				if tc.wantErr {
					if !hasSQLState(err, "23502") {
						t.Fatalf("got err=%v, want SQLSTATE 23502", err)
					}
					return
				}
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
			})
		}

		var a3, b3 int64
		if err := sqlDB.QueryRowContext(ctx, "SELECT a, b FROM nn_fast WHERE id = 3").Scan(&a3, &b3); err != nil {
			t.Fatalf("select row 3: %v", err)
		}
		if a3 != 15 || b3 != 27 {
			t.Fatalf("row 3=(%d, %d), want (15, 27)", a3, b3)
		}
	})
}

func TestNotNullIncFastPath_TemplateV1_VerifiedAndEnforcesNullMissing(t *testing.T) {
	ctx := context.Background()
	colA := &collections.RowColumnDef{Name: "a", Type: collections.RowColInt64, DeclaredType: "BIGINT", Nullable: false}
	colB := &collections.RowColumnDef{Name: "b", Type: collections.RowColInt64, DeclaredType: "BIGINT", Nullable: false}

	db, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, t.TempDir()))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	backend, err := db.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("backend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()
	sqlDB := OpenDB(mgr)
	defer func() { _ = sqlDB.Close() }()

	if _, err := sqlDB.ExecContext(ctx, "CREATE TABLE nn_tpl (id BIGINT PRIMARY KEY, a BIGINT NOT NULL, b BIGINT NOT NULL) ENGINE = document WITH (document_format = 'template-v1')"); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("nn_tpl")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}
	meta := col.Meta()
	pkCol := meta.Options.DocumentConstraints.Columns[0].ToRowColumnDef()
	var enc collections.TemplateV1Encoder
	putAndGetRaw := func(id int64, raw string) []byte {
		encID, eErr := collections.EncodeRowPrimaryKeyID(pkCol, collections.RowValue{Int64: id})
		if eErr != nil {
			t.Fatalf("encode id %d: %v", id, eErr)
		}
		env, envErr := enc.EncodeDocumentJSON([]byte(raw))
		if envErr != nil {
			t.Fatalf("encode template-v1 %d: %v", id, envErr)
		}
		if _, iErr := col.Insert(encID, env); iErr != nil {
			t.Fatalf("insert %d: %v", id, iErr)
		}
		doc, found, gErr := col.GetInto(encID, nil)
		if gErr != nil || !found {
			t.Fatalf("get %d: found=%v err=%v", id, found, gErr)
		}
		return append([]byte(nil), doc...)
	}

	rawNull := putAndGetRaw(1, `{"a":10,"b":null,"id":1}`)
	rawMissing := putAndGetRaw(2, `{"a":10,"id":2}`)
	rawValid := putAndGetRaw(3, `{"a":10,"b":20,"id":3}`)
	rawMismatch := putAndGetRaw(4, `{"B":20,"a":10,"id":4}`)

	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("new materializer: %v", err)
	}
	defer func() { _ = mat.Close() }()

	proj, err := col.NewRowFieldProjector([]string{"b"}, collections.RowFieldProjectorOptions{})
	if err != nil {
		t.Fatalf("new projector: %v", err)
	}
	defer func() { _ = proj.Close() }()

	// (a)-(e) Stored template-v1 document verification of notNullIncVerified.
	for _, tc := range []struct {
		name      string
		raw       []byte
		ops       []compiledUpdateOp
		proj      *collections.RowFieldProjector
		projPaths []string
		wantChg   bool
		wantVer   bool
	}{
		{
			name:    "delta_nonzero_verified",
			raw:     rawValid,
			ops:     []compiledUpdateOp{{Path: "b", Kind: updateOpInc, DeltaI64: 5, RowCol: colB}},
			wantChg: true,
			wantVer: true,
		},
		{
			name:      "delta_nonzero_shared_proj_verified",
			raw:       rawValid,
			ops:       []compiledUpdateOp{{Path: "b", Kind: updateOpInc, DeltaI64: 5, RowCol: colB}},
			proj:      proj,
			projPaths: []string{"b"},
			wantChg:   true,
			wantVer:   true,
		},
		{
			name:    "delta_zero_verified",
			raw:     rawValid,
			ops:     []compiledUpdateOp{{Path: "b", Kind: updateOpInc, DeltaI64: 0, RowCol: colB}},
			wantChg: false,
			wantVer: true,
		},
		{
			name:    "explicit_null_nonzero_unverified",
			raw:     rawNull,
			ops:     []compiledUpdateOp{{Path: "b", Kind: updateOpInc, DeltaI64: 5, RowCol: colB}},
			wantChg: false,
			wantVer: false,
		},
		{
			name:    "explicit_null_zero_unverified",
			raw:     rawNull,
			ops:     []compiledUpdateOp{{Path: "b", Kind: updateOpInc, DeltaI64: 0, RowCol: colB}},
			wantChg: false,
			wantVer: false,
		},
		{
			name:    "missing_field_unverified",
			raw:     rawMissing,
			ops:     []compiledUpdateOp{{Path: "b", Kind: updateOpInc, DeltaI64: 5, RowCol: colB}},
			wantChg: false,
			wantVer: false,
		},
		{
			name: "mixed_set_and_inc_null_unverified",
			raw:  rawNull,
			ops: []compiledUpdateOp{
				{Path: "a", Kind: updateOpSet, Val: query.Int64Value(99), RowCol: colA},
				{Path: "b", Kind: updateOpInc, DeltaI64: 1, RowCol: colB},
			},
			wantChg: true,
			wantVer: false,
		},
		{
			name:    "path_mismatch_unverified",
			raw:     rawMismatch,
			ops:     []compiledUpdateOp{{Path: "B", Kind: updateOpInc, DeltaI64: 1, RowCol: colB}},
			wantChg: true,
			wantVer: false,
		},
		{
			name:    "no_inc_op_unverified",
			raw:     rawValid,
			ops:     []compiledUpdateOp{{Path: "a", Kind: updateOpSet, Val: query.Int64Value(42), RowCol: colA}},
			wantChg: true,
			wantVer: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, chg, verified, pErr := patchDocBytesForTxWithMatProjIntoCore(
				nil, col, collections.DocumentFormatTemplateV1, tc.raw,
				nil, false, tc.ops, mat, tc.proj, tc.projPaths, nil, false,
			)
			if pErr != nil {
				t.Fatalf("patchDocBytesForTxWithMatProjIntoCore: %v", pErr)
			}
			if chg != tc.wantChg || verified != tc.wantVer {
				t.Fatalf("got (chg=%v, verified=%v), want (%v, %v)", chg, verified, tc.wantChg, tc.wantVer)
			}
		})
	}

	// (f) Staged-JSON (col==nil && hasStagedRawJSON), staged-envelope, and generated-column paths remain unverified.
	t.Run("staged_json_unverified", func(t *testing.T) {
		_, _, chg, verified, pErr := patchDocBytesForTxWithMatProjIntoCore(
			nil, nil, collections.DocumentFormatTemplateV1, nil,
			[]byte(`{"a":10,"b":20,"id":3}`), true,
			[]compiledUpdateOp{{Path: "b", Kind: updateOpInc, DeltaI64: 5, RowCol: colB}},
			nil, nil, nil, nil, false,
		)
		if pErr != nil {
			t.Fatalf("staged json patch: %v", pErr)
		}
		if !chg || verified {
			t.Fatalf("got (chg=%v, verified=%v), want (true, false)", chg, verified)
		}
	})

	t.Run("staged_envelope_unverified", func(t *testing.T) {
		var enc collections.TemplateV1Encoder
		env, eErr := enc.EncodeDocumentJSON([]byte(`{"a":10,"b":20,"id":3}`))
		if eErr != nil {
			t.Fatalf("encode staged envelope: %v", eErr)
		}
		if !collections.IsStagedTemplateV1Envelope(env) {
			t.Fatalf("expected staged template-v1 envelope")
		}
		_, _, chg, verified, pErr := patchDocBytesForTxWithMatProjIntoCore(
			nil, nil, collections.DocumentFormatTemplateV1, env,
			nil, false,
			[]compiledUpdateOp{{Path: "b", Kind: updateOpInc, DeltaI64: 5, RowCol: colB}},
			nil, nil, nil, nil, false,
		)
		if pErr != nil {
			t.Fatalf("staged envelope patch: %v", pErr)
		}
		if !chg || verified {
			t.Fatalf("got (chg=%v, verified=%v), want (true, false)", chg, verified)
		}
	})

	t.Run("generated_col_forces_unverified", func(t *testing.T) {
		schemaWithGen := &collections.RowSchema{
			Columns: []collections.RowColumnDef{
				{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", PrimaryKey: true},
				*colA,
				*colB,
				{Name: "doubled", Type: collections.RowColInt64, DeclaredType: "BIGINT", GeneratedExpr: "b * 2"},
			},
		}
		_, _, _, verified, pErr := patchDocBytesWithGeneratedColsMatProjIntoCore(
			nil, ctx, mgr, col, schemaWithGen, "nn_tpl", []byte("3"),
			collections.DocumentFormatTemplateV1, rawValid,
			nil, false,
			[]compiledUpdateOp{{Path: "b", Kind: updateOpInc, DeltaI64: 5, RowCol: colB}},
			mat, nil, nil, nil, false,
		)
		if pErr != nil {
			t.Fatalf("patchDocBytesWithGeneratedColsMatProjIntoCore: %v", pErr)
		}
		if verified {
			t.Fatalf("expected notNullIncVerified=false when schema has generated column")
		}
	})

	// (d) Verify mixed Set + Inc targeting NULL returns unverified and enforces SQLSTATE 23502.
	t.Run("mixed_set_and_inc_null_enforces_23502", func(t *testing.T) {
		effSchema := &collections.RowSchema{
			Columns: []collections.RowColumnDef{
				{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", PrimaryKey: true},
				*colA,
				*colB,
			},
		}
		ops := []compiledUpdateOp{
			{Path: "a", Kind: updateOpSet, Val: query.Int64Value(99), RowCol: colA},
			{Path: "b", Kind: updateOpInc, DeltaI64: 1, RowCol: colB},
		}
		repl, _, chg, verified, pErr := patchDocBytesForTxWithMatProjIntoCore(
			nil, col, collections.DocumentFormatTemplateV1, rawNull,
			nil, false, ops, mat, nil, nil, nil, false,
		)
		if pErr != nil || !chg {
			t.Fatalf("patch mixed set+inc null: chg=%v err=%v", chg, pErr)
		}
		if verified {
			t.Fatalf("expected notNullIncVerified=false when inc target is NULL in mixed set+inc")
		}
		encID1, eErr := collections.EncodeRowPrimaryKeyID(pkCol, collections.RowValue{Int64: 1})
		if eErr != nil {
			t.Fatalf("encode id 1: %v", eErr)
		}
		nt, tErr := extractSchemaTupleFromTxDoc(col, collections.DocumentFormatTemplateV1, repl, nil, false, encID1, effSchema)
		if tErr != nil {
			t.Fatalf("extract tuple: %v", tErr)
		}
		if nnErr := checkDocConstraintsNotNullOnIncOps(ops, effSchema, nt); !hasSQLState(nnErr, "23502") {
			t.Fatalf("got err=%v, want SQLSTATE 23502", nnErr)
		}
	})

	// (e) Verify path mismatch triggers SQLSTATE 23502 when caller validates NOT NULL on unverified inc.
	t.Run("path_mismatch_enforces_23502", func(t *testing.T) {
		effSchema := &collections.RowSchema{
			Columns: []collections.RowColumnDef{
				{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", PrimaryKey: true},
				*colA,
				*colB,
			},
		}
		ops := []compiledUpdateOp{{Path: "B", Kind: updateOpInc, DeltaI64: 1, RowCol: colB}}
		repl, _, chg, verified, pErr := patchDocBytesForTxWithMatProjIntoCore(
			nil, col, collections.DocumentFormatTemplateV1, rawMismatch,
			nil, false, ops, mat, nil, nil, nil, false,
		)
		if pErr != nil || !chg {
			t.Fatalf("patch mismatch: chg=%v err=%v", chg, pErr)
		}
		if verified {
			t.Fatalf("expected notNullIncVerified=false for path mismatch")
		}
		encID4, eErr := collections.EncodeRowPrimaryKeyID(pkCol, collections.RowValue{Int64: 4})
		if eErr != nil {
			t.Fatalf("encode id 4: %v", eErr)
		}
		nt, tErr := extractSchemaTupleFromTxDoc(col, collections.DocumentFormatTemplateV1, repl, nil, false, encID4, effSchema)
		if tErr != nil {
			t.Fatalf("extract tuple: %v", tErr)
		}
		if nnErr := checkDocConstraintsNotNullOnIncOps(ops, effSchema, nt); !hasSQLState(nnErr, "23502") {
			t.Fatalf("got err=%v, want SQLSTATE 23502", nnErr)
		}
	})

	// (g) End-to-end RC SQL enforcement on template-v1 preserves NOT NULL.
	t.Run("sql_enforces_23502", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			sql     string
			wantErr bool
		}{
			{"null_nonzero", "UPDATE nn_tpl SET b = b + 1 WHERE id = 1", true},
			{"null_zero", "UPDATE nn_tpl SET b = b + 0 WHERE id = 1", true},
			{"missing_nonzero", "UPDATE nn_tpl SET b = b + 1 WHERE id = 2", true},
			{"missing_zero", "UPDATE nn_tpl SET b = b + 0 WHERE id = 2", true},
			{"multi_col_b_null", "UPDATE nn_tpl SET a = a + 1, b = b + 1 WHERE id = 1", true},
			{"from_values_null", "UPDATE nn_tpl SET a = a + v.d, b = b + v.d FROM (VALUES (1, 1)) AS v(id, d) WHERE nn_tpl.id = v.id", true},
			{"from_values_missing", "UPDATE nn_tpl SET b = b + v.d FROM (VALUES (2, 1)) AS v(id, d) WHERE nn_tpl.id = v.id", true},
			{"path_mismatch_row_missing_lower", "UPDATE nn_tpl SET b = b + 1 WHERE id = 4", true},
			{"valid_nonzero", "UPDATE nn_tpl SET a = a + 5, b = b + 7 WHERE id = 3", false},
			{"valid_zero", "UPDATE nn_tpl SET b = b + 0 WHERE id = 3", false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tx, err := sqlDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
				if err != nil {
					t.Fatalf("begin: %v", err)
				}
				_, err = tx.ExecContext(ctx, tc.sql)
				if err == nil {
					err = tx.Commit()
				} else {
					_ = tx.Rollback()
				}
				if tc.wantErr {
					if !hasSQLState(err, "23502") {
						t.Fatalf("got err=%v, want SQLSTATE 23502", err)
					}
					return
				}
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
			})
		}

		var a3, b3 int64
		if err := sqlDB.QueryRowContext(ctx, "SELECT a, b FROM nn_tpl WHERE id = 3").Scan(&a3, &b3); err != nil {
			t.Fatalf("select row 3: %v", err)
		}
		if a3 != 15 || b3 != 27 {
			t.Fatalf("row 3=(%d, %d), want (15, 27)", a3, b3)
		}
	})
}
