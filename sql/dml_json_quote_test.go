package sql

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"treedb.dev/query"
)

func dmlJSONQuoteTestCases() []struct {
	name string
	in   string
} {
	var allControls strings.Builder
	for b := 0; b <= 0x1f; b++ {
		allControls.WriteByte(byte(b))
	}

	cases := []struct {
		name string
		in   string
	}{
		{name: "empty", in: ""},
		{name: "ascii_plain", in: "hello world 0123456789 _-./:"},
		{name: "controls_00_1f", in: allControls.String()},
		{name: "quotes_and_backslash", in: `"hello" \ "world" \\`},
		{name: "html_escape", in: `<script>alert("a&b")</script>`},
		{name: "line_separators", in: "a\u2028b\u2029c"},
		{name: "utf8_multibyte", in: "café naïve 日本語 🚀"},
		{name: "invalid_utf8_single", in: string([]byte{0xff})},
		{name: "invalid_utf8_mixed", in: "ok" + string([]byte{0x80, 0xc0, 0xfe, 0xff}) + "end"},
		{name: "invalid_utf8_truncated", in: string([]byte{0xe2, 0x80}) + "x" + string([]byte{0xf0, 0x9f, 0x9a})},
		{name: "invalid_utf8_surrogate", in: string([]byte{0xed, 0xa0, 0x80})},
		{name: "long_plain_gt64", in: strings.Repeat("abcdefghij", 10)},
		{name: "long_escaped_gt64", in: strings.Repeat(`<tag attr="v&1">ok\n</tag>`, 5)},
		{name: "long_utf8_and_invalid_gt64", in: strings.Repeat("héllo\u2028", 12) + string([]byte{0xff}) + "tail"},
	}
	for b := 0; b < 0x80; b++ {
		cases = append(cases, struct {
			name string
			in   string
		}{
			name: fmt.Sprintf("ascii_0x%02x", b),
			in:   string([]byte{byte(b)}),
		})
	}
	return cases
}

func TestDMLJSONQuoteParity(t *testing.T) {
	ctx := context.Background()
	for _, tc := range dmlJSONQuoteTestCases() {
		t.Run(tc.name, func(t *testing.T) {
			wantBytes, err := json.Marshal(tc.in)
			if err != nil {
				t.Fatalf("json.Marshal(%q): %v", tc.in, err)
			}
			want := string(normalizeInvalidUTF8JSONEscapeSQL(wantBytes))

			gotHelper := string(normalizeInvalidUTF8JSONEscapeSQL([]byte(quoteDMLJSONString(tc.in))))
			if gotHelper != want {
				t.Fatalf("quoteDMLJSONString mismatch:\n got: %q\nwant: %q", gotHelper, want)
			}

			// Branch 1: FromJSONCol literal.
			litExpr := &LiteralExpr{Val: query.StringValue(tc.in), FromJSONCol: true}
			v1, err := evalDMLExprForDocJSON(ctx, litExpr, nil, nil)
			if err != nil {
				t.Fatalf("evalDMLExprForDocJSON(lit): %v", err)
			}
			if got := string(normalizeInvalidUTF8JSONEscapeSQL([]byte(v1.AsString()))); got != want {
				t.Fatalf("evalDMLExprForDocJSON(lit) mismatch:\n got: %q\nwant: %q", got, want)
			}

			// Branch 2: mixed JSON provenance (COALESCE with JSON and non-JSON branches).
			mixedExpr := &FuncExpr{
				Name: "COALESCE",
				Args: []Expr{
					&LiteralExpr{Val: query.StringValue(tc.in), FromJSONCol: true},
					&LiteralExpr{Val: query.StringValue("fallback")},
				},
			}
			v2, err := evalDMLExprForDocJSON(ctx, mixedExpr, nil, nil)
			if err != nil {
				t.Fatalf("evalDMLExprForDocJSON(mixed): %v", err)
			}
			if got := string(normalizeInvalidUTF8JSONEscapeSQL([]byte(v2.AsString()))); got != want {
				t.Fatalf("evalDMLExprForDocJSON(mixed) mismatch:\n got: %q\nwant: %q", got, want)
			}

			// Branch 3: pure JSON expression (COALESCE with JSON and NULL branches).
			jsonExpr := &FuncExpr{
				Name: "COALESCE",
				Args: []Expr{
					&LiteralExpr{Val: query.StringValue(tc.in), FromJSONCol: true},
					&LiteralExpr{Val: query.NullValue()},
				},
			}
			v3, err := evalDMLExprForDocJSON(ctx, jsonExpr, nil, nil)
			if err != nil {
				t.Fatalf("evalDMLExprForDocJSON(json): %v", err)
			}
			if got := string(normalizeInvalidUTF8JSONEscapeSQL([]byte(v3.AsString()))); got != want {
				t.Fatalf("evalDMLExprForDocJSON(json) mismatch:\n got: %q\nwant: %q", got, want)
			}
		})
	}
}

func dmlJSONQuoteBenchInputs() []struct {
	name string
	in   string
} {
	return []struct {
		name string
		in   string
	}{
		{name: "short_plain", in: "hello world"},
		{name: "medium_plain_48B", in: "the quick brown fox jumps over the lazy dog 1234"},
		{name: "long_plain_160B", in: strings.Repeat("abcdefghij012345", 10)},
		{name: "escaped_html", in: `<b>a & c</b> "quoted" \ path`},
		{name: "utf8_unicode", in: "café \u2028 日本語 🚀"},
	}
}

func BenchmarkDMLJSONQuote(b *testing.B) {
	for _, tc := range dmlJSONQuoteBenchInputs() {
		b.Run("jsonMarshal/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var sink string
			for i := 0; i < b.N; i++ {
				quoted, err := json.Marshal(tc.in)
				if err != nil {
					b.Fatal(err)
				}
				sink = string(quoted)
			}
			_ = sink
		})
		b.Run("quoteDMLJSONString/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var sink string
			for i := 0; i < b.N; i++ {
				sink = quoteDMLJSONString(tc.in)
			}
			_ = sink
		})
	}
}

func BenchmarkEvalDMLExprForDocJSONQuote(b *testing.B) {
	ctx := context.Background()
	for _, tc := range dmlJSONQuoteBenchInputs() {
		litExpr := &LiteralExpr{Val: query.StringValue(tc.in), FromJSONCol: true}
		mixedExpr := &FuncExpr{
			Name: "COALESCE",
			Args: []Expr{
				&LiteralExpr{Val: query.StringValue(tc.in), FromJSONCol: true},
				&LiteralExpr{Val: query.StringValue("fallback")},
			},
		}
		jsonExpr := &FuncExpr{
			Name: "COALESCE",
			Args: []Expr{
				&LiteralExpr{Val: query.StringValue(tc.in), FromJSONCol: true},
				&LiteralExpr{Val: query.NullValue()},
			},
		}
		b.Run("lit/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var sink query.Value
			for i := 0; i < b.N; i++ {
				v, err := evalDMLExprForDocJSON(ctx, litExpr, nil, nil)
				if err != nil {
					b.Fatal(err)
				}
				sink = v
			}
			_ = sink
		})
		b.Run("mixed/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var sink query.Value
			for i := 0; i < b.N; i++ {
				v, err := evalDMLExprForDocJSON(ctx, mixedExpr, nil, nil)
				if err != nil {
					b.Fatal(err)
				}
				sink = v
			}
			_ = sink
		})
		b.Run("json/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var sink query.Value
			for i := 0; i < b.N; i++ {
				v, err := evalDMLExprForDocJSON(ctx, jsonExpr, nil, nil)
				if err != nil {
					b.Fatal(err)
				}
				sink = v
			}
			_ = sink
		})
	}
}
