package collections

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestColumnReconstructionQuoteParity(t *testing.T) {
	cases := []struct {
		name string
		s    string
	}{
		{name: "empty", s: ""},
		{name: "ascii", s: "plain_key-0123456789./:~!@#$%^*()+=[];',?{}|"},
		{name: "quotes_and_backslash", s: `a"b\c\"d\\e`},
		{name: "html_chars", s: `<script>&amp;</script>`},
		{name: "line_separators", s: "before\u2028middle\u2029after"},
		{name: "utf8_multibyte", s: "café_日本語_🚀_αβγ"},
		{name: "invalid_utf8", s: string([]byte{'a', 0xff, 'b', 0xc0, 0xaf, 'c', 0x80, 'd', 0xe2, 0x80, 'e'})},
		{name: "del_0x7f", s: "del\x7fend"},
		{name: "whitespace_escapes", s: "a\nb\rc\td"},
		{name: "bf_escapes", s: "a\bb\fc"},
	}
	for b := 0; b <= 0x1f; b++ {
		cases = append(cases, struct {
			name string
			s    string
		}{
			name: fmt.Sprintf("ctrl_0x%02x", b),
			s:    string([]byte{'k', byte(b), 'v'}),
		})
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := appendBoundedJSONString(nil, 0, 0, 0, tc.s)
			if err != nil {
				t.Fatalf("appendBoundedJSONString unbounded: %v", err)
			}
			// Must match jsonQuotedStringLen exactly (used for maxBytes budget accounting).
			if wantLen := jsonQuotedStringLen(tc.s); int64(len(got)) != wantLen {
				t.Fatalf("len=%d != jsonQuotedStringLen=%d for %q (got=%q)", len(got), wantLen, tc.s, got)
			}
			// Must match bounded mode (maxBytes > 0) byte-for-byte.
			gotBounded, err := appendBoundedJSONString(nil, 0, int64(len(got)), 0, tc.s)
			if err != nil {
				t.Fatalf("appendBoundedJSONString bounded(exact): %v", err)
			}
			if !bytes.Equal(gotBounded, got) {
				t.Fatalf("bounded=%q != unbounded=%q", gotBounded, got)
			}
			// Must be valid JSON decoding to the same string as encoding/json.Marshal.
			want, err := json.Marshal(tc.s)
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			var decodedGot, decodedWant string
			if err := json.Unmarshal(got, &decodedGot); err != nil {
				t.Fatalf("json.Unmarshal(got=%q): %v", got, err)
			}
			if err := json.Unmarshal(want, &decodedWant); err != nil {
				t.Fatalf("json.Unmarshal(want=%q): %v", want, err)
			}
			if decodedGot != decodedWant {
				t.Fatalf("decoded=%q != want=%q (raw got=%q want=%q)", decodedGot, decodedWant, got, want)
			}
			// Append-bounded quoting matches template_v1.go's appendJSONQuotedString byte-for-byte.
			gotTemplate := appendJSONQuotedString(nil, tc.s)
			if !bytes.Equal(got, gotTemplate) {
				t.Fatalf("appendBoundedJSONString=%q != appendJSONQuotedString=%q", got, gotTemplate)
			}
			// For everything except \b (0x08) and \f (0x0c) — where appendBoundedJSONString
			// and template_v1.go emit RFC 8259 short escapes \b/\f while encoding/json emits
			// \u0008/\u000c — require byte-for-byte parity with encoding/json.Marshal after
			// normalizing \ufffd vs Go 1.27+ encoding/json/v2's literal U+FFFD replacement bytes.
			if !strings.ContainsAny(tc.s, "\b\f") && !bytes.Equal(normalizeInvalidUTF8JSONEscapeCol(got), normalizeInvalidUTF8JSONEscapeCol(want)) {
				t.Fatalf("got=%q != json.Marshal=%q", got, want)
			}
		})
	}
}

func normalizeInvalidUTF8JSONEscapeCol(b []byte) []byte {
	if !bytes.Contains(b, []byte(`\ufffd`)) {
		return b
	}
	out := make([]byte, 0, len(b))
	for i := 0; i < len(b); {
		if b[i] == '\\' && i+1 < len(b) {
			if bytes.HasPrefix(b[i:], []byte(`\ufffd`)) {
				out = append(out, "\ufffd"...)
				i += len(`\ufffd`)
				continue
			}
			out = append(out, b[i], b[i+1])
			i += 2
			continue
		}
		out = append(out, b[i])
		i++
	}
	return out
}

func TestColumnReconstructionQuoteFunctions(t *testing.T) {
	trickyKeys := []string{
		"plain",
		`quote"and\slash`,
		"html<tag>&val",
		"ctrl\x00\x07\n\r\t\x1f",
		"bf\b\f",
		"sep\u2028\u2029",
		"utf8_日本語_🚀",
	}
	retained := make(map[string]any, len(trickyKeys))
	for i, k := range trickyKeys {
		retained[k] = i
	}

	// 1. marshalColumnReconstructedJSONObjectProjectedIntoBounded (maxBytes=0 vs bounded)
	var statsUnbounded, statsBounded DocumentMaterializationStats
	gotUnbounded, err := marshalColumnReconstructedJSONObjectProjectedIntoBounded(nil, ColumnStoreConfig{}, retained, nil, nil, &statsUnbounded, 0)
	if err != nil {
		t.Fatalf("marshalColumnReconstructedJSONObjectProjectedIntoBounded(unbounded): %v", err)
	}
	gotBounded, err := marshalColumnReconstructedJSONObjectProjectedIntoBounded(nil, ColumnStoreConfig{}, retained, nil, nil, &statsBounded, 4096)
	if err != nil {
		t.Fatalf("marshalColumnReconstructedJSONObjectProjectedIntoBounded(bounded): %v", err)
	}
	if !bytes.Equal(gotUnbounded, gotBounded) {
		t.Fatalf("unbounded=%q != bounded=%q", gotUnbounded, gotBounded)
	}
	if statsUnbounded != statsBounded || statsUnbounded.FieldsReconstructed != uint64(len(trickyKeys)) {
		t.Fatalf("stats mismatch: unbounded=%+v bounded=%+v want %d", statsUnbounded, statsBounded, len(trickyKeys))
	}

	// Value marshal error must not append partial field bytes into arena.
	prefix := []byte("prefix|")
	badOut, err := marshalColumnReconstructedJSONObjectProjectedIntoBounded(
		append([]byte(nil), prefix...),
		ColumnStoreConfig{},
		map[string]any{"bad": math.NaN()},
		nil, nil, nil, 0,
	)
	if err == nil {
		t.Fatal("expected NaN marshal error, got nil")
	}
	if want := append(append([]byte(nil), prefix...), '{'); !bytes.Equal(badOut, want) {
		t.Fatalf("arena mutated before value marshal error: got=%q want=%q", badOut, want)
	}

	// 2. projectJSONDocument
	raw, err := json.Marshal(retained)
	if err != nil {
		t.Fatalf("json.Marshal(retained): %v", err)
	}
	var statsProject DocumentMaterializationStats
	proj := &documentProjection{exclude: map[string]struct{}{"nonexistent": {}}}
	gotProject, err := projectJSONDocument(raw, proj, &statsProject)
	if err != nil {
		t.Fatalf("projectJSONDocument: %v", err)
	}
	if statsProject.FieldsReconstructed != uint64(len(trickyKeys)) {
		t.Fatalf("projectJSONDocument stats=%+v want %d", statsProject, len(trickyKeys))
	}

	// 3. marshalProjectedJSONObject
	var statsMarshal DocumentMaterializationStats
	gotMarshal, err := marshalProjectedJSONObject(retained, proj, &statsMarshal)
	if err != nil {
		t.Fatalf("marshalProjectedJSONObject: %v", err)
	}
	if statsMarshal.FieldsReconstructed != uint64(len(trickyKeys)) {
		t.Fatalf("marshalProjectedJSONObject stats=%+v want %d", statsMarshal, len(trickyKeys))
	}

	wantMap := make(map[string]any, len(trickyKeys))
	for i, k := range trickyKeys {
		wantMap[k] = float64(i)
	}
	for name, doc := range map[string][]byte{
		"reconstruct_unbounded":      gotUnbounded,
		"reconstruct_bounded":        gotBounded,
		"projectJSONDocument":        gotProject,
		"marshalProjectedJSONObject": gotMarshal,
	} {
		var gotMap map[string]any
		if err := json.Unmarshal(doc, &gotMap); err != nil {
			t.Fatalf("%s unmarshal %q: %v", name, doc, err)
		}
		if !reflect.DeepEqual(gotMap, wantMap) {
			t.Fatalf("%s decoded=%#v want=%#v", name, gotMap, wantMap)
		}
	}

	// Verify invalid UTF-8 keys in projectJSONDocument decode cleanly.
	invalidRaw := append([]byte(`{"`), 0xff, 0xfe)
	invalidRaw = append(invalidRaw, `":1}`...)
	gotInvalid, err := projectJSONDocument(invalidRaw, proj, nil)
	if err != nil {
		t.Fatalf("projectJSONDocument invalid utf8 key: %v", err)
	}
	if want := []byte("{\"\ufffd\ufffd\":1}"); !bytes.Equal(gotInvalid, want) {
		t.Fatalf("projectJSONDocument invalid utf8 key got=%q want=%q", gotInvalid, want)
	}
}

func BenchmarkColumnReconstructionQuote(b *testing.B) {
	obj := map[string]any{
		"id":           "doc-12345",
		"title":        "Benchmark document",
		"author":       "alice",
		"category":     "engineering",
		"status":       "open",
		"priority":     3,
		"score":        98.5,
		"active":       true,
		"summary":      "short summary text",
		"tag_name":     "perf",
		"html<key>&v1": "escaped",
		"region":       "us-west-2",
	}
	proj := &documentProjection{exclude: map[string]struct{}{"embedding": {}}}
	raw, err := json.Marshal(obj)
	if err != nil {
		b.Fatal(err)
	}

	b.Run("MarshalProjectedJSONObject", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			out, err := marshalProjectedJSONObject(obj, proj, nil)
			if err != nil {
				b.Fatal(err)
			}
			if len(out) == 0 {
				b.Fatal("empty")
			}
		}
	})

	b.Run("ProjectJSONDocument", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			out, err := projectJSONDocument(raw, proj, nil)
			if err != nil {
				b.Fatal(err)
			}
			if len(out) == 0 {
				b.Fatal("empty")
			}
		}
	})

	b.Run("MarshalReconstructedUnbounded", func(b *testing.B) {
		arena := make([]byte, 0, 512)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			out, err := marshalColumnReconstructedJSONObjectProjectedIntoBounded(arena[:0], ColumnStoreConfig{}, obj, nil, proj, nil, 0)
			if err != nil {
				b.Fatal(err)
			}
			if len(out) == 0 {
				b.Fatal("empty")
			}
		}
	})
}
