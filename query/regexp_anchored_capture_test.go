package query

import (
	"bytes"
	"context"
	"encoding/json"
	"math/rand"
	"regexp"
	"strings"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

const testURLHostPattern = `^https?://(?:www\.)?([^/]+)/.*$`

var testURLHostCapture = mustCompileTestAnchoredCapture(testURLHostPattern)

func mustCompileTestAnchoredCapture(pat string) *anchoredPrefixCaptureRegexp {
	compiled := compileAnchoredPrefixCaptureRegexp(pat, []byte("${1}"))
	if compiled == nil {
		panic("expected compileAnchoredPrefixCaptureRegexp to compile: " + pat)
	}
	return compiled
}

func TestCompileAnchoredPrefixCaptureRegexp_GeneralPatternsParity(t *testing.T) {
	patterns := []struct {
		name      string
		pat       string
		prefixes  []string
		delim     byte
		extraSrcs []string
	}{
		{
			name:     "url_host_optional_www",
			pat:      testURLHostPattern,
			prefixes: []string{"", "http://", "https://", "http://www.", "https://www.", "ftp://", "HTTP://"},
			delim:    '/',
			extraSrcs: []string{
				"http://www./",
				"http://www./path",
				"https://www.a/b",
				"http://www.www.example.com/x",
				"http://a\nb/c",
				"http://a/b\nc",
				"https://www.пример.рф:8080/путь",
			},
		},
		{
			name:     "multi_scheme_url",
			pat:      `^(?:https?|ftps?)://(?:www\.)?([^/]+)/.*$`,
			prefixes: []string{"", "http://", "https://", "ftp://", "ftps://", "ftps://www.", "sftp://"},
			delim:    '/',
			extraSrcs: []string{
				"ftp://www.files.example.org/pub/readme",
				"ftps://www./backtrack",
				"ftps://a/b\nc",
				"sftp://host/path",
			},
		},
		{
			name:     "api_versioned_route",
			pat:      `^/api/v[12]/([^/]+)/.*$`,
			prefixes: []string{"", "/api/v1/", "/api/v2/", "/api/v3/", "/api/v1//"},
			delim:    '/',
			extraSrcs: []string{
				"/api/v1/users/123",
				"/api/v2/orders/abc/status",
				"/api/v3/orders/abc",
				"/api/v1/users",
				"/api/v2/users/1\n2",
				"/api/v2/u\nsers/1",
			},
		},
		{
			name:     "colon_service_prefix",
			pat:      `^service:([^:]+):.*$`,
			prefixes: []string{"", "service:", "service::", "svc:"},
			delim:    ':',
			extraSrcs: []string{
				"service:auth:login:ok",
				"service:billing:",
				"service::empty",
				"service:auth",
				"service:auth:line1\nline2",
			},
		},
		{
			name:     "empty_prefix_path_head",
			pat:      `^([^/]+)/.*$`,
			prefixes: []string{"", "/", "a/", "foo/bar/"},
			delim:    '/',
			extraSrcs: []string{
				"",
				"/",
				"a/",
				"segment/rest/of/path",
				"no-slash-at-all",
				"seg\nment/tail",
				"seg/tail\nmore",
			},
		},
		{
			name:     "empty_prefix_with_optional_env",
			pat:      `^(?:prod_)?([^-]+)-.*$`,
			prefixes: []string{"", "prod_", "prod_-", "stage_"},
			delim:    '-',
			extraSrcs: []string{
				"prod_api-us-east",
				"prod_-us-east",
				"prod_",
				"api-us-west",
				"-leading",
				"prod_a-b\nc",
			},
		},
		{
			name:     "single_byte_trailing_optional_char",
			pat:      `^(?:ab?)([^/]+)/.*$`,
			prefixes: []string{"", "a", "ab", "ab/", "abb/"},
			delim:    '/',
			extraSrcs: []string{
				"abx/tail",
				"ab/tail",
				"ax/tail",
				"a/tail",
				"abb/tail",
				"ab/tail\nmore",
			},
		},
		{
			name:     "char_class_scheme",
			pat:      `^[a-d]://([^/]+)/.*$`,
			prefixes: []string{"", "a://", "b://", "c://", "d://", "e://"},
			delim:    '/',
			extraSrcs: []string{
				"a://node1/data",
				"d://node4/",
				"e://node5/data",
			},
		},
		{
			name:     "query_param_extract",
			pat:      `^/search\?q=([^&]+)&.*$`,
			prefixes: []string{"", "/search?q=", "/search?p="},
			delim:    '&',
			extraSrcs: []string{
				"/search?q=treedb&page=1",
				"/search?q=&page=1",
				"/search?q=treedb",
				"/search?q=a+b&c=d\ne",
			},
		},
		{
			name:     "dotall_flag_matches_newline_tail",
			pat:      `(?s)^prefix:([^:]+):.*$`,
			prefixes: []string{"", "prefix:", "prefix::"},
			delim:    ':',
			extraSrcs: []string{
				"prefix:key:tail\nwith\nnewlines",
				"prefix:k\ney:tail\nmore",
				"prefix:key:",
				"prefix::",
				"prefix:key",
			},
		},
		{
			name:     "long_prefix_over_8_bytes",
			pat:      `^application/vnd\.custom\.([^;]+);.*$`,
			prefixes: []string{"", "application/vnd.custom.", "application/vnd.other."},
			delim:    ';',
			extraSrcs: []string{
				"application/vnd.custom.v2+json; charset=utf-8",
				"application/vnd.custom.; charset=utf-8",
				"application/vnd.custom.v2+json",
				"application/vnd.custom.v2;a\nb",
			},
		},
		{
			name:     "mixed_length_alts_over_8_bytes",
			pat:      `^(?:https://api\.|http://)([^/]+)/.*$`,
			prefixes: []string{"", "https://api.", "http://", "https://"},
			delim:    '/',
			extraSrcs: []string{
				"https://api.example.com/v1/items",
				"http://example.com/v1/items",
				"https://example.com/v1/items",
				"https://api./empty",
			},
		},
		{
			name:     "short_optional_prefix_2_bytes",
			pat:      `^https?://(?:m\.)?([^/]+)/.*$`,
			prefixes: []string{"", "http://", "https://", "http://m.", "https://m."},
			delim:    '/',
			extraSrcs: []string{
				"https://m.example.com/news",
				"https://m./backtrack",
				"http://mobile.example.com/news",
			},
		},
		{
			name:     "long_optional_prefix_7_bytes",
			pat:      `^https?://(?:mobile\.)?([^/]+)/.*$`,
			prefixes: []string{"", "http://", "https://", "http://mobile.", "https://mobile."},
			delim:    '/',
			extraSrcs: []string{
				"https://mobile.example.com/news",
				"https://mobile./backtrack",
				"https://mobile.a/x",
				"https://mobile./\n",
			},
		},
		{
			name:     "tab_delimited_field",
			pat:      "^id\t([^\t]+)\t.*$",
			prefixes: []string{"", "id\t", "id\t\t"},
			delim:    '\t',
			extraSrcs: []string{
				"id\tuser-42\tactive",
				"id\t\tactive",
				"id\tuser-42\tactive\nnext",
			},
		},
		{
			name:     "dot_delimited_host_label",
			pat:      `^host=([^.]+)\..*$`,
			prefixes: []string{"", "host=", "host=."},
			delim:    '.',
			extraSrcs: []string{
				"host=web01.prod.internal",
				"host=.prod.internal",
				"host=web01",
			},
		},
		{
			name:     "three_way_non_capturing_alt",
			pat:      `^(?:foo|bar|baz)/([^/]+)/.*$`,
			prefixes: []string{"", "foo/", "bar/", "baz/", "qux/"},
			delim:    '/',
			extraSrcs: []string{
				"foo/alpha/1",
				"bar/beta/",
				"baz/gamma/2/3",
				"qux/delta/4",
			},
		},
	}

	repl := []byte("${1}")
	for idx, tc := range patterns {
		t.Run(tc.name, func(t *testing.T) {
			compiled := compileAnchoredPrefixCaptureRegexp(tc.pat, repl)
			if compiled == nil {
				t.Fatalf("compileAnchoredPrefixCaptureRegexp(%q) returned nil, want compiled matcher", tc.pat)
			}
			re := regexp.MustCompile(tc.pat)

			check := func(src []byte) {
				t.Helper()
				want := re.ReplaceAll(src, repl)
				gotSlice, matched := compiled.Extract(src)
				got := src
				if matched {
					got = gotSlice
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("pattern %q Extract(%q) = %q (matched=%v), want %q", tc.pat, src, got, matched, want)
				}
				if bytes.IndexByte(src, '\n') < 0 {
					gotNN, matchedNN := compiled.ExtractNoNewline(src)
					actualNN := src
					if matchedNN {
						actualNN = gotNN
					}
					if matchedNN != matched || !bytes.Equal(actualNN, want) {
						t.Fatalf("pattern %q ExtractNoNewline(%q) = %q (matched=%v), want %q (matched=%v)",
							tc.pat, src, actualNN, matchedNN, want, matched)
					}
				}
			}

			for _, s := range tc.extraSrcs {
				check([]byte(s))
			}

			rng := rand.New(rand.NewSource(int64(9001 + idx)))
			alphabet := []byte{'a', 'b', 'x', '0', '.', '-', ':', '/', '&', ';', '\t', '\n', '\r', 0x00, 0xff, tc.delim}
			utf8Tokens := []string{"пример", "日本語", "🚀", string([]byte{tc.delim}), "\n", "www.", "mobile."}
			var buf []byte
			for i := 0; i < 600; i++ {
				buf = buf[:0]
				buf = append(buf, tc.prefixes[rng.Intn(len(tc.prefixes))]...)
				n := rng.Intn(48)
				for j := 0; j < n; j++ {
					if rng.Intn(6) == 0 {
						buf = append(buf, utf8Tokens[rng.Intn(len(utf8Tokens))]...)
					} else {
						buf = append(buf, alphabet[rng.Intn(len(alphabet))])
					}
				}
				check(buf)
			}
		})
	}
}

func TestCompileAnchoredPrefixCaptureRegexp_RejectsUnsupported(t *testing.T) {
	repl := []byte("${1}")
	unsupportedPatterns := []struct {
		name string
		pat  string
		repl []byte
	}{
		{"multiline_flag", `(?m)^http://([^/]+)/.*$`, repl},
		{"case_insensitive_flag", `(?i)^http://([^/]+)/.*$`, repl},
		{"nongreedy_capture_plus", `^http://([^/]+?)/.*$`, repl},
		{"nongreedy_tail_star", `^http://([^/]+)/.*?$`, repl},
		{"nongreedy_optional_prefix", `^http://(?:www\.)??([^/]+)/.*$`, repl},
		{"missing_start_anchor", `http://([^/]+)/.*$`, repl},
		{"missing_end_anchor", `^http://([^/]+)/.*`, repl},
		{"two_capture_groups", `^(https?)://([^/]+)/.*$`, repl},
		{"mismatched_suffix_delim", `^http://([^/]+):.*$`, repl},
		{"multi_char_negated_class", `^http://([^/?]+)/.*$`, repl},
		{"non_ascii_delim", `^http://([^é]+)é.*$`, repl},
		{"ambiguous_non_prefix_free_alts", `^(?:a|ab)([^/]+)/.*$`, repl},
		{"ambiguous_optional_alts", `^(?:a|ab)?([^/]+)/.*$`, repl},
		{"opt_prefix_contains_delim", `^http://(?:a/b)?([^/]+)/.*$`, repl},
		{"opt_prefix_ends_with_delim", `^(?:prod-)?([^-]+)-.*$`, repl},
		{"prefix_contains_rune_error", "^\ufffd([^/]+)/.*$", repl},
		{"opt_prefix_contains_rune_error", "^http://(?:\ufffd)?([^/]+)/.*$", repl},
		{"prefix_contains_escaped_surrogate", `^\x{D800}([^/]+)/.*$`, repl},
		{"opt_prefix_contains_escaped_surrogate", `^http://(?:\x{D800})?([^/]+)/.*$`, repl},
		{"too_many_prefix_alts", `^(?:a|b|c|d|e|f|g|h|i)/([^/]+)/.*$`, repl},
		{"capture_star_not_plus", `^http://([^/]*)/.*$`, repl},
		{"tail_plus_not_star", `^http://([^/]+)/.+$`, repl},
		{"no_capture_group", `^http://[^/]+/.*$`, repl},
		{"wrong_replacement_literal", testURLHostPattern, []byte("$$1")},
		{"wrong_replacement_group0", testURLHostPattern, []byte("${0}")},
		{"wrong_replacement_extra_text", testURLHostPattern, []byte("x${1}")},
		{"wrong_replacement_group2", testURLHostPattern, []byte("${2}")},
	}

	for _, tc := range unsupportedPatterns {
		t.Run(tc.name, func(t *testing.T) {
			if got := compileAnchoredPrefixCaptureRegexp(tc.pat, tc.repl); got != nil {
				t.Fatalf("compileAnchoredPrefixCaptureRegexp(%q, %q) = non-nil, want nil", tc.pat, tc.repl)
			}
		})
	}
}

func TestCompileAnchoredPrefixCaptureRegexp_SQLColumnarEndToEndGeneralPattern(t *testing.T) {
	const routePat = `^/api/v[12]/([^/]+)/.*$`

	ce, err := CompileExpr(
		Call("REGEXP_REPLACE", Field("route"), Lit(StringValue(routePat)), Lit(StringValue(`\1`))),
		func(path string) int { return 0 },
		nil,
	)
	if err != nil {
		t.Fatalf("CompileExpr: %v", err)
	}
	if ce.fastAnchoredCapture == nil {
		t.Fatalf("expected general pattern %q to activate fastAnchoredCapture", routePat)
	}

	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	defer func() { _ = cleanup() }()

	colOpts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
		DocumentFormat: collections.DocumentFormatJSON,
		Columns: []collections.ColumnStoreColumn{
			{Name: "route", Path: "route", ValueType: collections.ColumnStoreValueString, Owner: collections.TypedStorageOwnerColumnPart},
		},
		RetainedPayload: collections.ColumnRetainedPayloadNonColumn,
	})
	if err != nil {
		t.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "api_logs", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("api_logs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	routes := []string{
		"/api/v1/users/1",
		"/api/v1/users/2",
		"/api/v2/users/3",
		"/api/v2/orders/99/items",
		"/api/v1/orders/100/cancel",
		"/api/v3/legacy/path", // does not match -> stays unchanged
		"/healthz",            // does not match -> stays unchanged
	}
	ids := make([][]byte, 140)
	docs := make([][]byte, 140)
	for i := 0; i < 140; i++ {
		raw, err := json.Marshal(map[string]any{"route": routes[i%len(routes)]})
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		ids[i] = []byte("row-" + strings.Repeat("0", 3-len(string(rune('0'+i/100)))) + string(rune('0'+(i/100)%10)) + string(rune('0'+(i/10)%10)) + string(rune('0'+i%10)))
		docs[i] = raw
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{
					Name: "svc",
					Expr: Call("REGEXP_REPLACE", Field("route"), Lit(StringValue(routePat)), Lit(StringValue(`\1`))),
				},
			},
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("cnt"), Desc: true},
			{Expr: Field("svc"), Desc: false},
		},
	}
	cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}

	got := make(map[string]int64, len(res.Rows))
	for _, row := range res.Rows {
		got[row.Values[0].AsString()] = row.Values[1].I64
	}
	want := map[string]int64{
		"users":               60,
		"orders":              40,
		"/api/v3/legacy/path": 20,
		"/healthz":            20,
	}
	if len(got) != len(want) {
		t.Fatalf("groups len=%d got=%v want=%v", len(got), got, want)
	}
	for k, w := range want {
		if got[k] != w {
			t.Fatalf("group %q count=%d want=%d (all=%v)", k, got[k], w, got)
		}
	}
}

func BenchmarkAnchoredPrefixCaptureVsRE2(b *testing.B) {
	urlSamples := [][]byte{
		[]byte("https://www.example.com/foo/bar/baz?x=1&y=2"),
		[]byte("http://docs.golang.org/pkg/regexp/"),
		[]byte("http://no-slash.example.com"),
		[]byte("https://www.google.com/search?q=treedb"),
		[]byte("http://пример.рф/путь"),
		[]byte(""),
	}
	apiSamples := [][]byte{
		[]byte("/api/v1/users/42/profile"),
		[]byte("/api/v2/orders/987654/items?limit=50"),
		[]byte("/api/v2/billing/invoices/" + strings.Repeat("a", 40)),
		[]byte("/api/v3/unmatched/path"),
		[]byte("/healthz"),
	}
	repl := []byte("${1}")

	b.Run("URLHost/RE2", func(b *testing.B) {
		re := regexp.MustCompile(testURLHostPattern)
		b.ReportAllocs()
		var sink int
		for i := 0; i < b.N; i++ {
			sink += len(re.ReplaceAll(urlSamples[i%len(urlSamples)], repl))
		}
		_ = sink
	})
	b.Run("URLHost/Compiled", func(b *testing.B) {
		b.ReportAllocs()
		var sink int
		for i := 0; i < b.N; i++ {
			s := urlSamples[i%len(urlSamples)]
			if c, ok := testURLHostCapture.Extract(s); ok {
				sink += len(c)
			} else {
				sink += len(s)
			}
		}
		_ = sink
	})
	b.Run("URLHost/CompiledNoNewline", func(b *testing.B) {
		b.ReportAllocs()
		var sink int
		for i := 0; i < b.N; i++ {
			s := urlSamples[i%len(urlSamples)]
			if c, ok := testURLHostCapture.ExtractNoNewline(s); ok {
				sink += len(c)
			} else {
				sink += len(s)
			}
		}
		_ = sink
	})
	b.Run("APIRoute/RE2", func(b *testing.B) {
		re := regexp.MustCompile(`^/api/v[12]/([^/]+)/.*$`)
		b.ReportAllocs()
		var sink int
		for i := 0; i < b.N; i++ {
			sink += len(re.ReplaceAll(apiSamples[i%len(apiSamples)], repl))
		}
		_ = sink
	})
	b.Run("APIRoute/Compiled", func(b *testing.B) {
		cap := mustCompileTestAnchoredCapture(`^/api/v[12]/([^/]+)/.*$`)
		b.ReportAllocs()
		var sink int
		for i := 0; i < b.N; i++ {
			s := apiSamples[i%len(apiSamples)]
			if c, ok := cap.Extract(s); ok {
				sink += len(c)
			} else {
				sink += len(s)
			}
		}
		_ = sink
	})
}
