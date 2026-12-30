package query_test

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"treedb.dev/query"
)

func TestExprSubstringAndSubstr(t *testing.T) {
	resolve := func(path string) int {
		switch path {
		case "s":
			return 0
		case "start":
			return 1
		case "len":
			return 2
		default:
			return -1
		}
	}

	for _, fnName := range []string{"SUBSTRING", "SUBSTR", "substring", "substr"} {
		t.Run(fnName+"_3arg", func(t *testing.T) {
			ce, err := query.CompileExpr(
				query.Call(fnName, query.Field("s"), query.Field("start"), query.Field("len")),
				resolve,
				nil,
			)
			if err != nil {
				t.Fatalf("CompileExpr(%s): %v", fnName, err)
			}

			cases := []struct {
				name  string
				s     query.Value
				start query.Value
				len   query.Value
				want  query.Value
			}{
				{"ascii_www", query.StringValue("http://www.Example.com/a"), query.Int64Value(12), query.Int64Value(1), query.StringValue("E")},
				{"ascii_plain", query.StringValue("http://Example.com/a"), query.Int64Value(8), query.Int64Value(1), query.StringValue("E")},
				{"ascii_slice", query.StringValue("abcdef"), query.Int64Value(2), query.Int64Value(3), query.StringValue("bcd")},
				{"utf8_runes", query.StringValue("héllo🌍world"), query.Int64Value(2), query.Int64Value(5), query.StringValue("éllo🌍")},
				{"start_zero_consumes_len", query.StringValue("abcdef"), query.Int64Value(0), query.Int64Value(3), query.StringValue("ab")},
				{"start_neg_consumes_len", query.StringValue("abcdef"), query.Int64Value(-1), query.Int64Value(4), query.StringValue("ab")},
				{"start_past_end", query.StringValue("abc"), query.Int64Value(10), query.Int64Value(2), query.StringValue("")},
				{"len_zero", query.StringValue("abc"), query.Int64Value(1), query.Int64Value(0), query.StringValue("")},
				{"len_neg", query.StringValue("abc"), query.Int64Value(1), query.Int64Value(-3), query.StringValue("")},
				{"empty_str", query.StringValue(""), query.Int64Value(1), query.Int64Value(5), query.StringValue("")},
				{"null_str", query.NullValue(), query.Int64Value(1), query.Int64Value(2), query.NullValue()},
				{"null_start", query.StringValue("abc"), query.NullValue(), query.Int64Value(2), query.NullValue()},
				{"null_len", query.StringValue("abc"), query.Int64Value(1), query.NullValue(), query.NullValue()},
			}

			arena := query.NewByteArena(4096)
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					arena.Reset()
					for _, a := range []*query.ByteArena{nil, arena} {
						got, err := ce.Eval([]query.Value{tc.s, tc.start, tc.len}, query.RowMeta{}, a, query.NullSemanticsSQL)
						if err != nil {
							t.Fatalf("Eval(%s, arena=%v): %v", tc.name, a != nil, err)
						}
						if tc.want.IsNullOrMissing() {
							if !got.IsNullOrMissing() {
								t.Fatalf("got %v, want NULL", got)
							}
							continue
						}
						if got.Kind != query.KindString || got.AsString() != tc.want.AsString() {
							t.Fatalf("got (%v, %q), want (String, %q)", got.Kind, got.AsString(), tc.want.AsString())
						}
					}
				})
			}
		})

		t.Run(fnName+"_2arg", func(t *testing.T) {
			ce, err := query.CompileExpr(
				query.Call(fnName, query.Field("s"), query.Field("start")),
				resolve,
				nil,
			)
			if err != nil {
				t.Fatalf("CompileExpr(%s 2-arg): %v", fnName, err)
			}
			for _, tc := range []struct {
				s     string
				start int64
				want  string
			}{
				{"http://example.com", 8, "example.com"},
				{"abcdef", 1, "abcdef"},
				{"abcdef", 0, "abcdef"},
				{"abcdef", -5, "abcdef"},
				{"abcdef", 10, ""},
				{"héllo🌍world", 6, "🌍world"},
			} {
				got, err := ce.Eval([]query.Value{query.StringValue(tc.s), query.Int64Value(tc.start)}, query.RowMeta{}, nil, query.NullSemanticsSQL)
				if err != nil {
					t.Fatalf("Eval(%q, %d): %v", tc.s, tc.start, err)
				}
				if got.Kind != query.KindString || got.AsString() != tc.want {
					t.Fatalf("Eval(%q, %d) = %q, want %q", tc.s, tc.start, got.AsString(), tc.want)
				}
			}
		})
	}

	// Exact R55 compiled expression shape: LOWER(CASE WHEN Referer LIKE 'http://www.%' THEN SUBSTRING(Referer, 12, 1) ELSE SUBSTRING(Referer, 8, 1) END)
	r55Expr := query.Call("LOWER", query.Call("CASE",
		query.Like(query.Field("s"), "http://www.%"),
		query.Call("SUBSTRING", query.Field("s"), query.Lit(query.Int64Value(12)), query.Lit(query.Int64Value(1))),
		query.Call("SUBSTRING", query.Field("s"), query.Lit(query.Int64Value(8)), query.Lit(query.Int64Value(1))),
	))
	ce, err := query.CompileExpr(r55Expr, resolve, nil)
	if err != nil {
		t.Fatalf("CompileExpr(R55): %v", err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			arena := query.NewByteArena(1024)
			for i := 0; i < 200; i++ {
				arena.Reset()
				for _, tc := range []struct {
					in, want string
				}{
					{"http://www.Example.com/page", "e"},
					{"http://News.ycombinator.com", "n"},
					{"http://www.αβγ.example", "α"},
				} {
					got, err := ce.Eval([]query.Value{query.StringValue(tc.in)}, query.RowMeta{}, arena, query.NullSemanticsSQL)
					if err != nil || got.AsString() != tc.want {
						t.Errorf("R55(%q) = (%q, %v), want %q", tc.in, got.AsString(), err, tc.want)
						return
					}
				}
			}
		}()
	}
	wg.Wait()
}

func TestEvalCastValueDate(t *testing.T) {
	validCases := []struct {
		name string
		in   query.Value
		want string
	}{
		{"iso_date", query.StringValue("2013-07-15"), "2013-07-15"},
		{"iso_date_padded", query.StringValue("  2013-07-15  "), "2013-07-15"},
		{"ts_space_midnight", query.StringValue("2013-07-15 00:00:00"), "2013-07-15"},
		{"ts_space_time", query.StringValue("2013-07-15 23:59:59"), "2013-07-15"},
		{"ts_space_frac", query.StringValue("2013-07-15 12:34:56.789123"), "2013-07-15"},
		{"ts_t_utc", query.StringValue("2013-07-15T12:34:56Z"), "2013-07-15"},
		{"ts_t_frac_tz", query.StringValue("2013-07-15T12:34:56.123456+02:00"), "2013-07-15"},
		{"ts_space_short_tz", query.StringValue("2026-01-02 23:30:00+02"), "2026-01-02"},
		{"ts_space_hhmm_tz", query.StringValue("2026-01-02 23:30:00-0530"), "2026-01-02"},
		{"ts_space_hhmmss_tz", query.StringValue("2026-01-02 23:30:00+05:30:15"), "2026-01-02"},
		{"slash_date", query.StringValue("2013/07/15"), "2013-07-15"},
		{"compact_date", query.StringValue("20130715"), "2013-07-15"},
		{"month_name", query.StringValue("Jul 15, 2013"), "2013-07-15"},
		{"leap_day", query.StringValue("2024-02-29 18:00:00"), "2024-02-29"},
		{"infinity", query.StringValue("infinity"), "infinity"},
		{"plus_infinity", query.StringValue("+infinity"), "infinity"},
		{"neg_infinity", query.StringValue("-infinity"), "-infinity"},
		{"datetime_kind", query.DateTimeValue(time.Date(2013, 7, 15, 14, 30, 0, 0, time.UTC).Unix()), "2013-07-15"},
		{"micro_ts", query.MicroTimestampValue(time.Date(2013, 7, 15, 14, 30, 0, 0, time.UTC).UnixMicro()), "2013-07-15"},
	}

	arena := query.NewByteArena(4096)
	for _, tc := range validCases {
		t.Run(tc.name, func(t *testing.T) {
			arena.Reset()
			for _, a := range []*query.ByteArena{nil, arena} {
				got, err := query.EvalCastValue(tc.in, "DATE", a)
				if err != nil {
					t.Fatalf("EvalCastValue(%v, DATE, arena=%v) err: %v", tc.in, a != nil, err)
				}
				if got.Kind != query.KindString || got.AsString() != tc.want {
					t.Fatalf("EvalCastValue(%v, DATE) = (%v, %q), want (String, %q)", tc.in, got.Kind, got.AsString(), tc.want)
				}
			}
		})
	}

	// NULL propagates as NULL.
	if got, err := query.EvalCastValue(query.NullValue(), "DATE", nil); err != nil || !got.IsNullOrMissing() {
		t.Fatalf("EvalCastValue(NULL, DATE) = (%v, %v), want (NULL, nil)", got, err)
	}

	// Invalid inputs must return SQLSTATE 22007 "invalid input syntax for type date".
	invalidStrings := []string{
		"",
		"   ",
		"nope",
		"not-a-date",
		"2013-02-30",
		"2023-02-29",
		"2013-02-30 00:00:00",
		"2013-07-15 bad",
		"2013-07-15 25:00:00",
		"0000-02-03",
		"0000-02-03 12:00:00",
		"2024-01-01 00:00:00+01:60",
		"2024-01-01 00:00:00+16:00",
	}
	for _, bad := range invalidStrings {
		t.Run("invalid_"+bad, func(t *testing.T) {
			_, err := query.EvalCastValue(query.StringValue(bad), "DATE", nil)
			if err == nil {
				t.Fatalf("EvalCastValue(%q, DATE) succeeded, want 22007 error", bad)
			}
			var stater interface{ SQLState() string }
			if !errors.As(err, &stater) || stater.SQLState() != "22007" {
				t.Fatalf("EvalCastValue(%q, DATE) err = %v, want SQLSTATE 22007", bad, err)
			}
			if !strings.Contains(err.Error(), "invalid input syntax for type date") {
				t.Fatalf("EvalCastValue(%q, DATE) err = %q, want 'invalid input syntax for type date'", bad, err.Error())
			}
		})
	}

	// Array of DATE casts timestamps cleanly and rejects invalid elements with 22007.
	arrVal, err := query.EvalCastValue(query.StringValue(`{"2013-07-15 00:00:00","2013-07-16T12:00:00Z",NULL}`), "DATE[]", nil)
	if err != nil {
		t.Fatalf("DATE[] cast failed: %v", err)
	}
	if arrVal.Kind != query.KindArray || len(arrVal.Elems) != 3 ||
		arrVal.Elems[0].AsString() != "2013-07-15" ||
		arrVal.Elems[1].AsString() != "2013-07-16" ||
		!arrVal.Elems[2].IsNullOrMissing() {
		t.Fatalf("DATE[] cast unexpected result: %+v", arrVal)
	}
	if _, err := query.EvalCastValue(query.StringValue(`{"2013-07-15","not-a-date"}`), "DATE[]", nil); err == nil {
		t.Fatalf("DATE[] invalid element succeeded, want error")
	}
}
