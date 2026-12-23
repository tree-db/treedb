package query

import (
	"bytes"
	"context"
	"fmt"
	"regexp"
	"sync/atomic"
	"testing"

	"github.com/zeebo/xxh3"
	"treedb.dev/collections"
)

func TestExtractURLHostBytes_RegexParity(t *testing.T) {
	re := regexp.MustCompile(clickBenchURLHostPattern)
	repl := []byte("${1}")

	cases := []struct {
		name string
		src  string
	}{
		// Short strings (len < 8 and boundary lengths 8..11)
		{"empty", ""},
		{"len1", "a"},
		{"len4", "http"},
		{"len7_http", "http://"},
		{"len8_https", "https://"},
		{"len8_http_a", "http://a"},
		{"len9_http_a_slash", "http://a/"},
		{"len9_https_a", "https://a"},
		{"len10_https_a_slash", "https://a/"},
		{"len11_http_www", "http://www."},
		{"len12_http_www_slash", "http://www./"},
		{"len13_http_www_dot_slash", "http://www.//"},
		{"len14_http_www_a_slash", "http://www.a/x"},

		// Scheme & www. handling
		{"http_basic", "http://example.com/path"},
		{"https_basic", "https://example.com/path"},
		{"http_www", "http://www.example.com/path"},
		{"https_www", "https://www.example.com/path"},
		{"http_www_www", "http://www.www.example.com/path"},
		{"http_WWW_upper", "http://WWW.example.com/path"},
		{"HTTP_upper", "HTTP://example.com/path"},
		{"HTTPS_upper", "HTTPS://example.com/path"},
		{"ftp_scheme", "ftp://example.com/path"},
		{"no_scheme", "example.com/path"},
		{"no_slash", "http://example.com"},
		{"empty_host_http", "http:///path"},
		{"empty_host_https", "https:///path"},
		{"trailing_slash_only", "http://example.com/"},

		// Critical Q28 semantic parity: NEVER truncate at :port, user@, ?, or #
		{"http_port", "http://example.com:8080/path"},
		{"https_www_port", "https://www.example.com:443/path?x=1"},
		{"http_userinfo", "http://user@example.com/path"},
		{"https_user_pass_port", "https://www.user:pass@example.com:8443/p"},
		{"query_without_slash", "http://example.com?a=1"},
		{"frag_without_slash", "http://example.com#section"},
		{"query_before_slash", "http://example.com?a=1/b"},
		{"frag_before_slash", "http://example.com#frag/b"},
		{"www_query_before_slash", "http://www.example.com?next=/home"},
		{"www_frag_before_slash", "https://www.example.com#a/b"},
		{"www_port_only_slash", "http://www.:8080/path"},

		// Embedded newline semantics (RE2 [^/] matches '\n', '.' does NOT)
		{"nl_in_host", "http://a\nb/c"},
		{"nl_in_host_www", "https://www.a\nb/c"},
		{"nl_in_path", "http://a/b\nc"},
		{"nl_right_after_slash", "http://a/\n"},
		{"nl_only_host", "http://\n/a"},
		{"nl_both", "http://a\nb/c\nd"},

		// UTF-8, arbitrary bytes, and long hosts (> 64 bytes)
		{"utf8_host", "https://www.пример.рф:8080/путь"},
		{"utf8_path", "http://example.com/тест/123"},
		{"long_host_64", "https://www." + string(bytes.Repeat([]byte("a"), 64)) + "/index.html"},
		{"long_host_128_port_query", "http://" + string(bytes.Repeat([]byte("sub."), 32)) + "example.com:9090?k=v/end"},
		{"long_no_slash", "https://" + string(bytes.Repeat([]byte("x"), 80))},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			src := []byte(tc.src)
			want := re.ReplaceAll(src, repl)

			host, matched := extractURLHostBytes(src)
			got := src
			if matched {
				got = host
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("extractURLHostBytes(%q) = %q (matched=%v), want %q", tc.src, got, matched, want)
			}

			if bytes.IndexByte(src, '\n') < 0 {
				hostNN, matchedNN := extractURLHostBytesNoNewline(src)
				gotNN := src
				if matchedNN {
					gotNN = hostNN
				}
				if !bytes.Equal(gotNN, want) || matchedNN != matched {
					t.Fatalf("extractURLHostBytesNoNewline(%q) = %q (matched=%v), want %q (matched=%v)", tc.src, gotNN, matchedNN, want, matched)
				}
			}
		})
	}
}

func TestW14Q20Q22_PopulateDictHashesDisabled(t *testing.T) {
	cases := []struct {
		name       string
		isRegexp   bool
		keySlot    int
		fastFilter []columnarFastPred
		want       bool
	}{
		{
			name:     "regexp_disabled",
			isRegexp: true,
			keySlot:  0,
			want:     false,
		},
		{
			name:     "direct_no_filter_enabled",
			isRegexp: false,
			keySlot:  0,
			want:     true,
		},
		{
			name:     "direct_same_col_neq_enabled",
			isRegexp: false,
			keySlot:  0,
			fastFilter: []columnarFastPred{
				{kind: colPredDictNeq, slotIdx: 0},
			},
			want: true,
		},
		{
			name:     "direct_same_col_eq_enabled",
			isRegexp: false,
			keySlot:  0,
			fastFilter: []columnarFastPred{
				{kind: colPredDictEq, slotIdx: 0},
			},
			want: true,
		},
		{
			name:     "direct_key_like_disabled",
			isRegexp: false,
			keySlot:  0,
			fastFilter: []columnarFastPred{
				{kind: colPredDictLike, slotIdx: 0},
			},
			want: false,
		},
		{
			name:     "direct_key_not_like_disabled",
			isRegexp: false,
			keySlot:  0,
			fastFilter: []columnarFastPred{
				{kind: colPredDictLike, slotIdx: 0, negated: true},
			},
			want: false,
		},
		{
			name:     "direct_key_multi_like_disabled",
			isRegexp: false,
			keySlot:  0,
			fastFilter: []columnarFastPred{
				{kind: colPredDictMultiLike, slotIdx: 0},
			},
			want: false,
		},
		{
			name:     "direct_non_key_dict_like_disabled",
			isRegexp: false,
			keySlot:  0,
			fastFilter: []columnarFastPred{
				{kind: colPredDictNeq, slotIdx: 0},
				{kind: colPredDictLike, slotIdx: 1},
			},
			want: false,
		},
		{
			name:     "direct_non_key_dict_eq_disabled",
			isRegexp: false,
			keySlot:  0,
			fastFilter: []columnarFastPred{
				{kind: colPredDictEq, slotIdx: 1},
			},
			want: false,
		},
		{
			name:     "direct_non_key_int_filter_enabled",
			isRegexp: false,
			keySlot:  0,
			fastFilter: []columnarFastPred{
				{kind: colPredDictNeq, slotIdx: 0},
				{kind: colPredIntEq, slotIdx: 1},
			},
			want: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := dictEvalPartWantPopulateDictHashes(tc.isRegexp, tc.keySlot, tc.fastFilter)
			if got != tc.want {
				t.Fatalf("dictEvalPartWantPopulateDictHashes() = %v, want %v", got, tc.want)
			}
		})
	}

	// End-to-end parity test: Q20/Q22-style GROUP BY with LIKE filter on non-key URL.
	col, mgr, cleanup := openW11bDictHashesFixture(t, 2, 256, false)
	defer cleanup()

	ctx := context.Background()
	qPlan := QueryPlan{
		Filter: And(
			Bin(OpNeq, Field("SearchPhrase"), Lit(StringValue(""))),
			Like(Field("URL"), "%example%"),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "avg_len", Op: AggAvg, Expr: Call("length", Field("SearchPhrase"))},
			},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("SearchPhrase")}},
		Limit:   20,
	}

	qOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}
	cp, err := Compile(col, mgr, qPlan, qOpts)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}

	var statsPart ExecutionStats
	rowsPart, ok, err := cp.tryExecColumnarDictEvalPartitioned(ctx, 2, 0, 0, &statsPart)
	if err != nil || !ok {
		t.Fatalf("tryExecColumnarDictEvalPartitioned ok=%v err=%v", ok, err)
	}

	dictEvalPartForceDisable.Store(true)
	resRef, err := cp.Execute(ctx)
	dictEvalPartForceDisable.Store(false)
	if err != nil {
		t.Fatalf("Execute ref: %v", err)
	}

	assertRowsEqual(t, "q20_q22_like", rowsPart, resRef.Rows)

	// Confirm DictHashes remains nil on SearchPhrase/URL when scanned with PopulateDictHashes=false.
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"SearchPhrase", "URL"}, collections.ColumnarBatchScanOptions{
		Workers:                       1,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		PopulateDictHashes:            false,
	}, func(_ int, batch *collections.ProjectedColumnBatch) error {
		for _, c := range batch.Columns {
			if c.DictHashes != nil {
				return fmt.Errorf("col %s unexpectedly had DictHashes populated (len=%d)", c.Name, len(c.DictHashes))
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("verify nil DictHashes: %v", err)
	}
}

func BenchmarkA10_ExtractURLHostBytes(b *testing.B) {
	urls := [][]byte{
		[]byte("https://www.example.com/path/to/page?a=1&b=2"),
		[]byte("http://news.ycombinator.com/item?id=123456"),
		[]byte("https://sub.domain.co.uk:8443/index.html"),
		[]byte("http://www.google.com/search?q=treedb"),
		[]byte(""),
		[]byte("http://no-slash.example.com?foo=bar"),
		[]byte("https://github.com/tree-db/treedb/issues/1044"),
		[]byte("http://www./empty-after-www"),
	}

	b.Run("NoNewline", func(b *testing.B) {
		var sink int
		for i := 0; i < b.N; i++ {
			h, ok := extractURLHostBytesNoNewline(urls[i&7])
			if ok {
				sink += len(h)
			}
		}
		if sink == -1 {
			b.Fatal(sink)
		}
	})

	b.Run("WithNewlineCheck", func(b *testing.B) {
		var sink int
		for i := 0; i < b.N; i++ {
			h, ok := extractURLHostBytes(urls[i&7])
			if ok {
				sink += len(h)
			}
		}
		if sink == -1 {
			b.Fatal(sink)
		}
	})
}

func BenchmarkA10_DictEvalLocalTableFindOrInsert(b *testing.B) {
	const nKeys = 4096
	keys := make([][]byte, nKeys)
	hashes := make([]uint64, nKeys)
	for i := 0; i < nKeys; i++ {
		k := []byte(fmt.Sprintf("host-%04d.example.com", i))
		keys[i] = k
		hashes[i] = xxh3.Hash(k)
	}
	tbl := newDictEvalLocalTable(nKeys*2, 4, 1, 0)
	var curMem, peakMem atomic.Int64

	// Warm table so benchmark measures steady-state hit/probe path.
	for i := 0; i < nKeys; i++ {
		if _, _, _, err := tbl.findOrInsert(keys[i], hashes[i], 0, &curMem, &peakMem); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	var sink int
	for i := 0; i < b.N; i++ {
		idx := i & (nKeys - 1)
		gi, _, _, err := tbl.findOrInsert(keys[idx], hashes[idx], 0, &curMem, &peakMem)
		if err != nil {
			b.Fatal(err)
		}
		sink += gi
	}
	if sink == -1 {
		b.Fatal(sink)
	}
}

func BenchmarkA10_DictEvalPhase2ConsumeChunkZeroCopy(b *testing.B) {
	const nRecs = 1024
	layout := dictEvalAggLayout{
		numAggs:      3,
		scalarStride: 4,
		numStrExt:    1,
		fastKind:     dictEvalLayoutSumAvgAndCount1Str,
		fastSumOff:   0,
		fastCntOff:   3,
		fastStrIsMax: false,
		scalars: []dictEvalScalarSpec{
			{aggIdx: 0, op: dictEvalScalarAvg, wordOff: 0},
			{aggIdx: 1, op: dictEvalScalarCount, wordOff: 3, isStar: true},
		},
		strExts: []dictEvalStrExtSpec{
			{aggIdx: 2, strIdx: 0, isMax: false},
		},
	}
	var pb dictEvalPartBuf
	pb.buf = make([]byte, 0, 256<<10)
	var sc [4]int64
	sc[0], sc[1], sc[2], sc[3] = 5, 125, 0, 5
	for i := 0; i < nRecs; i++ {
		kb := []byte(fmt.Sprintf("host-%03d.example.com", i%256))
		sb := []byte(fmt.Sprintf("https://host-%03d.example.com/page/%d", i%256, i))
		recSize := 48 + len(kb) + len(sb)
		pb.appendRecord1StrInline(xxh3.Hash(kb), kb, sc[:], 4, sb, recSize)
	}
	tbl := newDictEvalPhase2Table(1024, 4, 1)
	var curMem, peakMem atomic.Int64

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tbl.reset()
		tbl.zeroCopyChunks = append(tbl.zeroCopyChunks, pb.buf)
		if err := tbl.consumeChunkZeroCopy(0, pb.buf, nRecs, &layout, 0, &curMem, &peakMem); err != nil {
			b.Fatal(err)
		}
	}
}
