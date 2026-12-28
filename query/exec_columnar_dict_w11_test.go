package query

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/zeebo/xxh3"
	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestW11_ExtractURLHostBytesNoNewlineAndEdgeCases(t *testing.T) {
	re := regexp.MustCompile(clickBenchURLHostPattern)
	repl := []byte("${1}")

	cases := [][]byte{
		[]byte(""),
		[]byte("http://"),
		[]byte("https://"),
		[]byte("http://a"),
		[]byte("https://a"),
		[]byte("http://a/"),
		[]byte("https://a/"),
		[]byte("http:///"),
		[]byte("http:///a"),
		[]byte("http://www."),
		[]byte("http://www./"),
		[]byte("http://www./path"),
		[]byte("https://www./path/sub"),
		[]byte("http://www.a"),
		[]byte("http://www.a/"),
		[]byte("https://www.a/b"),
		[]byte("http://www.ab"),
		[]byte("http://www.example.com/"),
		[]byte("https://www.example.com:8443/a/b/c?x=1&y=2#hash"),
		[]byte("http://[::1]:8080/ipv6/path"),
		[]byte("https://www.[2001:db8::1]/ipv6/www"),
		[]byte("http://[2001:db8::1]/"),
		[]byte("http://user:pass@example.com:80/secret"),
		[]byte("http://пример.рф/путь/к/странице?a=1"),
		[]byte("https://www.日本語.jp/テスト/" + strings.Repeat("segment/", 32)),
		[]byte("http://www.example.com/" + strings.Repeat("abcdefghij", 30)),
		[]byte("http://www.example.com/" + strings.Repeat("abcdefghij", 30) + "\n"),
		[]byte("http://www.\n/path"),
		[]byte("http://www.\n/"),
		[]byte("http://foo\nbar/baz"),
		[]byte("http://foo/bar\nbaz"),
		[]byte("http://\xff\xfe/badutf8\x80"),
		[]byte("https://www.\xff/path"),
		[]byte("ftp://www.example.com/path"),
		[]byte("HTTP://www.example.com/path"),
	}

	check := func(src []byte) {
		t.Helper()
		want := re.ReplaceAll(src, repl)
		host, ok := extractURLHostBytes(src)
		got := src
		if ok {
			got = host
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("extractURLHostBytes(%q): got %q (ok=%v), want %q", src, got, ok, want)
		}
		if bytes.IndexByte(src, '\n') < 0 {
			host2, ok2 := extractURLHostBytesNoNewline(src)
			got2 := src
			if ok2 {
				got2 = host2
			}
			if ok2 != ok || !bytes.Equal(got2, want) {
				t.Fatalf("extractURLHostBytesNoNewline(%q): got %q (ok=%v), want %q (ok=%v)", src, got2, ok2, want, ok)
			}
		}
	}

	for _, tc := range cases {
		check(tc)
	}

	rng := rand.New(rand.NewSource(89011))
	prefixes := []string{"", "http://", "https://", "http://www.", "https://www.", "http://[::1]:80/", "ftp://"}
	alphabet := []byte("abc0123.:-/?#&=[]w\n\r\xff")
	var buf []byte
	for i := 0; i < 2000; i++ {
		buf = buf[:0]
		buf = append(buf, prefixes[rng.Intn(len(prefixes))]...)
		n := rng.Intn(96)
		for j := 0; j < n; j++ {
			buf = append(buf, alphabet[rng.Intn(len(alphabet))])
		}
		check(buf)
	}
}

func TestW11_DictEvalPartBuf_MultiChunkOversizedAndCompaction(t *testing.T) {
	plan := columnarDictEvalPlan{
		keyKind:   dictEvalKeyRegexpReplace,
		hasLenAgg: true,
		aggs: []dictEvalAggSpec{
			{kind: dictEvalAggLength, op: AggAvg},
			{kind: dictEvalAggCountStar, op: AggCountStar},
			{kind: dictEvalAggSameDictField, op: AggMin},
		},
	}
	layout, ok := buildDictEvalAggLayout(plan)
	if !ok || layout.fastKind != dictEvalLayoutSumAvgAndCount1Str {
		t.Fatalf("unexpected layout: ok=%v fastKind=%v", ok, layout.fastKind)
	}

	var curMem, peakMem atomic.Int64
	var pb dictEvalPartBuf
	defer pb.releaseAll(&curMem)

	stride := layout.scalarStride
	numStr := layout.numStrExt
	hdrSize := 12 + stride*8 + numStr*4
	recScalars := make([]int64, stride)
	recStrs := make([][]byte, numStr)

	type aggExpect struct {
		cnt    int64
		sumLen int64
		minStr string
	}
	want := make(map[string]*aggExpect)

	// Push enough records to span multiple pooled slabs (4 KiB -> 16 KiB -> 64 KiB)
	// plus an oversized record > 64 KiB, with heavy key duplication across chunks.
	const numKeys = 180
	const repeats = 14
	for rep := 0; rep < repeats; rep++ {
		for k := 0; k < numKeys; k++ {
			key := fmt.Sprintf("host-%04d.example.org", k)
			val := fmt.Sprintf("https://www.%s/path/%02d/%s", key, (repeats-rep)%7, strings.Repeat("p", 40+(rep*7+k)%60))
			if k == 0 && rep == 3 {
				// Oversized > 64 KiB string to exercise unpooled oversized slab allocation.
				val = "https://www." + key + "/" + strings.Repeat("Z", 70*1024)
			}
			cnt := int64(1 + (rep+k)%5)
			rlen := int64(len(val))
			addDictEvalScalars(recScalars, &layout, cnt, rlen, true)
			recStrs[0] = []byte(val)
			kb := []byte(key)
			h := xxh3.Hash(kb)
			recSize := hdrSize + len(kb) + len(val)
			wantCap := 0
			if len(pb.buf)+recSize > cap(pb.buf) {
				wantCap = chooseNextDictSlabCap(len(pb.chunks), cap(pb.buf), recSize, dictSlabTier0Size, dictSlabTier2Size, 0, 0)
			}
			pb.appendRecordFast(h, kb, recScalars, stride, recStrs, numStr, recSize, wantCap)
			if curB := pb.approxBytes(); curB > pb.accounted {
				curMem.Add(curB - pb.accounted)
				pb.accounted = curB
			}

			ex := want[key]
			if ex == nil {
				want[key] = &aggExpect{cnt: cnt, sumLen: cnt * rlen, minStr: val}
			} else {
				ex.cnt += cnt
				ex.sumLen += cnt * rlen
				if val < ex.minStr {
					ex.minStr = val
				}
			}
		}
	}

	if len(pb.chunks) < 3 {
		t.Fatalf("expected multi-chunk growth (>=3 sealed slabs), got %d chunks", len(pb.chunks))
	}

	// Compact across multiple slabs and verify exact group count & values via zero-copy Phase 2.
	compTbl := newDictEvalPhase2Table(64, stride, numStr)
	if err := pb.compactInPlace(&layout, compTbl, dictSlabTier0Size, dictSlabTier2Size, 0, &curMem, &peakMem); err != nil {
		t.Fatalf("compactInPlace: %v", err)
	}
	if pb.count != numKeys {
		t.Fatalf("compacted count=%d want %d", pb.count, numKeys)
	}

	p2 := newDictEvalPhase2Table(64, stride, numStr)
	for i := range pb.chunks {
		cIdx := uint32(len(p2.zeroCopyChunks))
		p2.zeroCopyChunks = append(p2.zeroCopyChunks, pb.chunks[i].data)
		if err := p2.consumeChunkZeroCopy(cIdx, pb.chunks[i].data, pb.chunks[i].recs, &layout, 0, &curMem, &peakMem); err != nil {
			t.Fatalf("consumeChunkZeroCopy sealed %d: %v", i, err)
		}
	}
	if pb.curRecs > 0 {
		cIdx := uint32(len(p2.zeroCopyChunks))
		p2.zeroCopyChunks = append(p2.zeroCopyChunks, pb.buf)
		if err := p2.consumeChunkZeroCopy(cIdx, pb.buf, pb.curRecs, &layout, 0, &curMem, &peakMem); err != nil {
			t.Fatalf("consumeChunkZeroCopy cur: %v", err)
		}
	}
	if len(p2.keys) != numKeys {
		t.Fatalf("p2 groups=%d want %d", len(p2.keys), numKeys)
	}

	tup := make([]Value, 1+layout.numAggs)
	for gi := range p2.keys {
		p2.fillTupleBorrowed(gi, &layout, NullSemanticsSQL, false, tup)
		key := tup[0].AsString()
		ex := want[key]
		if ex == nil {
			t.Fatalf("unexpected group %q", key)
		}
		wantAvg := float64(ex.sumLen) / float64(ex.cnt)
		if tup[1].F64 != wantAvg {
			t.Fatalf("key %q avg=%v want %v", key, tup[1].F64, wantAvg)
		}
		if tup[2].I64 != ex.cnt {
			t.Fatalf("key %q count=%d want %d", key, tup[2].I64, ex.cnt)
		}
		if tup[3].AsString() != ex.minStr {
			t.Fatalf("key %q min len=%d want len=%d", key, len(tup[3].AsString()), len(ex.minStr))
		}
		delete(want, key)
	}
	if len(want) != 0 {
		t.Fatalf("missing %d groups after zero-copy Phase 2", len(want))
	}
}

func TestW11_DictEvalPartitioned_HavingOpsAndNewlineFallbackParity(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "Referer", "path": "Referer", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w11_q28_edge", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("w11_q28_edge")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	// Part 0 has pure newline-free URLs; Part 1 contains embedded '\n' in path and host.
	for p := 0; p < 4; p++ {
		ids := make([][]byte, 256)
		docs := make([][]byte, 256)
		for i := 0; i < 256; i++ {
			ids[i] = []byte(fmt.Sprintf("p%d_%04d", p, i))
			var ref string
			switch {
			case i%17 == 0:
				ref = ""
			case p == 1 && i%19 == 0:
				ref = fmt.Sprintf("https://www.nl-%d.example.com/path\nwithnl", i%5)
			case p == 1 && i%23 == 0:
				ref = fmt.Sprintf("http://host\n%d.example.com/ok", i%3)
			case i%13 == 0:
				ref = "http://www./backtrack"
			case i%11 == 0:
				ref = fmt.Sprintf("https://[::1]:8080/v/%d", i%4)
			default:
				ref = fmt.Sprintf("https://www.site-%02d.example.com/page/%d", i%15, i)
			}
			raw, _ := json.Marshal(map[string]any{"Referer": ref})
			docs[i] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch %d: %v", p, err)
		}
	}

	hostExpr := Call("REGEXP_REPLACE", Field("Referer"), Lit(StringValue(clickBenchURLHostPattern)), Lit(StringValue(`\1`)))
	lenExpr := Call("LENGTH", Field("Referer"))
	havings := []struct {
		name string
		expr *Expr
	}{
		{name: "gt", expr: Gt(Field("c"), Lit(Int64Value(20)))},
		{name: "gte", expr: Gte(Field("c"), Lit(Int64Value(20)))},
		{name: "lt_flipped", expr: Gt(Lit(Int64Value(50)), Field("c"))},
		{name: "eq", expr: Eq(Field("c"), Lit(Int64Value(60)))},
		{name: "neq", expr: Neq(Field("c"), Lit(Int64Value(60)))},
	}

	for _, hv := range havings {
		t.Run(hv.name, func(t *testing.T) {
			plan := QueryPlan{
				Filter: Neq(Field("Referer"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: hostExpr}},
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: lenExpr},
						{Name: "c", Op: AggCountStar},
						{Name: "min_r", Op: AggMin, Expr: Field("Referer")},
					},
				},
				Having:  hv.expr,
				OrderBy: []OrderBySpec{{Field: "avg_l", Desc: true}, {Field: "k", Desc: false}},
				Limit:   10,
			}

			dictEvalPartForceDisable.Store(true)
			refCP, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
			if err != nil {
				dictEvalPartForceDisable.Store(false)
				t.Fatalf("compile ref: %v", err)
			}
			want, err := refCP.Execute(ctx)
			dictEvalPartForceDisable.Store(false)
			if err != nil {
				t.Fatalf("exec ref: %v", err)
			}

			partCP, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4})
			if err != nil {
				t.Fatalf("compile part: %v", err)
			}
			got, err := partCP.Execute(ctx)
			if err != nil {
				t.Fatalf("exec part: %v", err)
			}
			compareResultRowsExact(t, hv.name, got.Rows, want.Rows)
		})
	}
}

func TestW11_DictDistinctPartBuf_MultiChunkOversizedAndZeroCopyPhase2(t *testing.T) {
	var curMem, peakMem atomic.Int64
	var pb dictDistinctPartBuf
	defer pb.releaseAll(&curMem)

	want := make(map[string]map[int64]struct{})
	const numKeys = 160
	for rep := 0; rep < 12; rep++ {
		for k := 0; k < numKeys; k++ {
			key := fmt.Sprintf("phrase-%04d-%s", k, strings.Repeat("q", 32+(k%24)))
			if k == 0 && rep == 2 {
				key = "oversized-" + strings.Repeat("X", 68*1024)
			}
			vals := []int64{int64(k*100 + rep%3)}
			if k%4 == 0 {
				vals = append(vals, int64(k*100+rep), int64(k*100+rep+1))
			}
			kb := []byte(key)
			h := xxh3.Hash(kb)
			recSize := 16 + len(kb) + len(vals)*8
			wantCap := 0
			if len(pb.buf)+recSize > cap(pb.buf) {
				wantCap = chooseNextDictSlabCap(len(pb.chunks), cap(pb.buf), recSize, dictSlabTier0Size, dictSlabTier2Size, 0, 0)
			}
			pb.appendSliceValsChunked(h, kb, false, vals, nil, nil, nil, nil, recSize, wantCap)
			if curB := pb.approxBytes(); curB > pb.accounted {
				curMem.Add(curB - pb.accounted)
				pb.accounted = curB
			}
			s := want[key]
			if s == nil {
				s = make(map[int64]struct{})
				want[key] = s
			}
			for _, v := range vals {
				s[v] = struct{}{}
			}
		}
	}
	if len(pb.chunks) < 2 {
		t.Fatalf("expected multi-chunk growth (>=2 sealed slabs), got %d", len(pb.chunks))
	}

	compTbl := newDictDistinctPhase2Table(64, 0)
	var compSetHeld int64
	compSet := &pairFlatSet{}
	defer releasePairFlatSet(compSet, &curMem, &compSetHeld)

	safe, err := pb.compactInPlace(nil, nil, NullSemanticsSQL, compTbl, compSet, &compSetHeld, 0, &curMem, &peakMem)
	if err != nil || !safe {
		t.Fatalf("compactInPlace: safe=%v err=%v", safe, err)
	}
	if pb.recCount != len(want) {
		t.Fatalf("compacted recCount=%d want %d", pb.recCount, len(want))
	}

	// Stream compacted chunks zero-copy into a fresh Phase-2 table.
	p2 := newDictDistinctPhase2Table(64, 0)
	var p2SetHeld int64
	p2Set := &pairFlatSet{}
	defer releasePairFlatSet(p2Set, &curMem, &p2SetHeld)
	setReady := false
	for i := range pb.chunks {
		cIdx := uint32(len(p2.zeroCopyChunks))
		p2.zeroCopyChunks = append(p2.zeroCopyChunks, pb.chunks[i].data)
		safe, err = p2.consumeChunkZeroCopy(cIdx, pb.chunks[i].data, pb.chunks[i].recs, nil, nil, NullSemanticsSQL, p2Set, &setReady, 64, &p2SetHeld, 0, &curMem, &peakMem)
		if err != nil || !safe {
			t.Fatalf("consumeChunkZeroCopy sealed %d: safe=%v err=%v", i, safe, err)
		}
	}
	if pb.curRecs > 0 {
		cIdx := uint32(len(p2.zeroCopyChunks))
		p2.zeroCopyChunks = append(p2.zeroCopyChunks, pb.buf)
		safe, err = p2.consumeChunkZeroCopy(cIdx, pb.buf, pb.curRecs, nil, nil, NullSemanticsSQL, p2Set, &setReady, 64, &p2SetHeld, 0, &curMem, &peakMem)
		if err != nil || !safe {
			t.Fatalf("consumeChunkZeroCopy cur: safe=%v err=%v", safe, err)
		}
	}
	if len(p2.keys) != len(want) {
		t.Fatalf("p2 groups=%d want %d", len(p2.keys), len(want))
	}
	for gi, km := range p2.keys {
		k := string(p2.keyBytesAt(gi, km))
		exp, ok := want[k]
		if !ok {
			t.Fatalf("unexpected key len=%d", len(k))
		}
		if p2.distinctCounts[gi] != int64(len(exp)) {
			t.Fatalf("key %q dc=%d want %d", k[:min(len(k), 24)], p2.distinctCounts[gi], len(exp))
		}
		delete(want, k)
	}
	if len(want) != 0 {
		t.Fatalf("missing %d keys after zero-copy Phase 2", len(want))
	}
}

func TestW11_GlobalStringCountDistinct_MultiGranuleMultiChunkAndBoundedMem(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "Tag", "path": "Tag", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "Phrase", "path": "Phrase", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w11_q05_col", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("w11_q05_col")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	// Build 4 parts x 20,000 rows (>= 2 granules per part!) to exercise
	// cross-granule seen persistence under ZeroCopyGranules and PreFilterGranule,
	// plus empty strings, NULLs, tombstones, and an oversized > 64 KiB string.
	wantAll := make(map[string]struct{})
	wantFiltered := make(map[string]struct{})
	var deleteIDs [][]byte
	const parts = 4
	const rowsPerPart = 20000
	oversizedStr := "big-phrase-" + strings.Repeat("A", 68*1024)

	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			id := []byte(fmt.Sprintf("g-%d-%05d", p, i))
			ids[i] = id
			tag := int64((i + p) % 5)
			deleted := i == 17 && p == 2
			if deleted {
				deleteIDs = append(deleteIDs, id)
			}
			var raw []byte
			switch {
			case i%29 == 0:
				raw = []byte(fmt.Sprintf(`{"Tag":%d,"Phrase":null}`, tag))
			case i%31 == 0:
				raw = []byte(fmt.Sprintf(`{"Tag":%d}`, tag))
			case p == 1 && i == 100:
				raw, _ = json.Marshal(map[string]any{"Tag": tag, "Phrase": oversizedStr})
				if !deleted {
					wantAll[oversizedStr] = struct{}{}
					if tag == 1 {
						wantFiltered[oversizedStr] = struct{}{}
					}
				}
			case i%23 == 0:
				raw = []byte(fmt.Sprintf(`{"Tag":%d,"Phrase":""}`, tag))
				if !deleted {
					wantAll[""] = struct{}{}
					if tag == 1 {
						wantFiltered[""] = struct{}{}
					}
				}
			default:
				var ph string
				if deleted {
					ph = "deleted-only-unique-phrase"
				} else {
					ph = fmt.Sprintf("q05-phrase-%05d-%s", (p*7000+i)%18000, strings.Repeat("x", 24+(i%16)))
					wantAll[ph] = struct{}{}
					if tag == 1 {
						wantFiltered[ph] = struct{}{}
					}
				}
				raw, _ = json.Marshal(map[string]any{"Tag": tag, "Phrase": ph})
			}
			docs[i] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch %d: %v", p, err)
		}
	}
	for _, id := range deleteIDs {
		if err := col.Delete(id); err != nil {
			t.Fatalf("Delete: %v", err)
		}
	}

	for _, tc := range []struct {
		name   string
		filter *Expr
		want   int64
	}{
		{name: "unfiltered_ZeroCopyGranules", filter: nil, want: int64(len(wantAll))},
		{name: "filtered_PreFilterGranule", filter: Eq(Field("Tag"), Lit(Int64Value(1))), want: int64(len(wantFiltered))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := QueryPlan{
				Filter: tc.filter,
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("Phrase")}},
				},
			}
			for _, w := range []int{1, 4} {
				cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: w})
				if err != nil {
					t.Fatalf("compile w=%d: %v", w, err)
				}
				res, err := cp.Execute(ctx)
				if err != nil {
					t.Fatalf("exec w=%d: %v", w, err)
				}
				if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != tc.want {
					t.Fatalf("w=%d got %+v want %d", w, res.Rows, tc.want)
				}
			}
		})
	}

	// Verify tiny MaxMemoryBytes cleanly enforces ErrMemoryLimitExceeded.
	cpTight, err := Compile(col, mgr, QueryPlan{
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("Phrase")}},
		},
	}, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, MaxMemoryBytes: 1024})
	if err != nil {
		t.Fatalf("compile tight: %v", err)
	}
	if _, err := cpTight.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded under 1 KiB budget, got %v", err)
	}
}

func BenchmarkW11_ExtractURLHost(b *testing.B) {
	urls := make([][]byte, 4096)
	for i := range urls {
		switch i % 6 {
		case 0:
			urls[i] = []byte(fmt.Sprintf("http://www.example-%04d.com/article/2026/12/item?id=%d&utm_source=feed&ref=home&session=abcdef0123456789", i, i))
		case 1:
			urls[i] = []byte(fmt.Sprintf("https://news.site-%04d.org/category/tech/post-%d.html?page=3&sort=desc", i, i))
		case 2:
			urls[i] = []byte(fmt.Sprintf("http://www.пример-%04d.рф/каталог/раздел/товар-%d?поиск=тест", i, i))
		case 3:
			urls[i] = []byte(fmt.Sprintf("https://www.shop%d.co.uk/", i%500))
		case 4:
			urls[i] = []byte("")
		default:
			urls[i] = []byte(fmt.Sprintf("http://cdn-%d.assets.net/static/v2/bundle.min.js?v=%d", i%300, i))
		}
	}

	b.Run("extractURLHostBytes", func(b *testing.B) {
		var sink int
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for _, u := range urls {
				if h, ok := extractURLHostBytes(u); ok {
					sink += len(h)
				}
			}
		}
		_ = sink
	})
	b.Run("extractURLHostBytesNoNewline", func(b *testing.B) {
		var sink int
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for _, u := range urls {
				if h, ok := extractURLHostBytesNoNewline(u); ok {
					sink += len(h)
				}
			}
		}
		_ = sink
	})
}

func BenchmarkW11_GlobalStringCountDistinct_HighCard(b *testing.B) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: b.TempDir()})
	if err != nil {
		b.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		b.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w11_q05_bench", Options: colOpts}); err != nil {
		b.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("w11_q05_bench")
	if err != nil {
		b.Fatalf("open col: %v", err)
	}

	// 32 parts x 32,768 rows = 1,048,576 rows (~4 granules/part), 120k unique phrases.
	const parts = 32
	const rowsPerPart = 32768
	const uniquePhrases = 120000
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			idx := p*rowsPerPart + i
			ids[i] = []byte(fmt.Sprintf("id-%08d", idx))
			var sp string
			if i&3 != 0 {
				sp = ""
			} else {
				h := uint64(idx/4)*0x9e3779b97f4a7c15 ^ uint64(p)*0x517cc1b727220a95
				sp = fmt.Sprintf("search-phrase-term-%06d", h%uniquePhrases)
			}
			docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q}`, sp))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch %d: %v", p, err)
		}
	}

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}},
		},
	}
	cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 16})
	if err != nil {
		b.Fatalf("compile: %v", err)
	}
	if _, err := cp.Execute(ctx); err != nil {
		b.Fatalf("warmup: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cp.Execute(ctx)
		if err != nil || len(res.Rows) != 1 || res.Rows[0].Values[0].I64 == 0 {
			b.Fatalf("exec err=%v rows=%+v", err, res)
		}
	}
}

func BenchmarkW11_PartBufGrowth_LargeStream(b *testing.B) {
	// Models a high-cardinality partition receiving 12,000 ~140-byte records
	// (~1.68 MiB, exceeding old 512 KiB pool cap so monolithic doubling
	// repeatedly reallocates and memmoves prior bytes).
	const recs = 12000
	kb := []byte("example-site.org")
	sb := []byte("https://www.example-site.org/article/2026/12/item?id=12345&utm_source=feed&ref=home")
	sc := []int64{3, 240, 0, 3}
	recSize := 48 + len(kb) + len(sb)

	b.Run("MonolithicDoubling", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(recs * recSize))
		for i := 0; i < b.N; i++ {
			var buf []byte
			for r := 0; r < recs; r++ {
				oldLen := len(buf)
				need := oldLen + recSize
				if cap(buf) < need {
					newCap := max(cap(buf)*2, max(need, 1024))
					grown := make([]byte, oldLen, newCap)
					copy(grown, buf)
					buf = grown
				}
				buf = buf[:need]
				dst := buf[oldLen:need]
				copy(dst[48:], kb)
				copy(dst[48+len(kb):], sb)
			}
		}
	})

	b.Run("ChunkedPooledSlabs", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(recs * recSize))
		for i := 0; i < b.N; i++ {
			var pb dictEvalPartBuf
			for r := 0; r < recs; r++ {
				if len(pb.buf)+recSize > cap(pb.buf) {
					wantCap := chooseNextDictSlabCap(len(pb.chunks), cap(pb.buf), recSize, dictSlabTier0Size, dictSlabTier2Size, 0, 0)
					pb.sealAndAllocSlab(wantCap)
				}
				pb.appendRecord1StrInline(uint64(r), kb, sc, 4, sb, recSize)
			}
			pb.releaseAll(nil)
		}
	})
}

func TestW11_ShrinkToFitEmptyPreservesAccountedCharge(t *testing.T) {
	t.Run("dictEvalPartBuf", func(t *testing.T) {
		var curMem atomic.Int64
		var pb dictEvalPartBuf
		pb.sealAndAllocSlab(dictSlabTier0Size)
		pb.accounted = pb.approxBytes()
		curMem.Store(pb.accounted)

		pb.shrinkToFit()
		nb := pb.approxBytes()
		if nb != 0 {
			t.Fatalf("expected approxBytes=0 after shrinkToFit on empty buf, got %d", nb)
		}
		if nb < pb.accounted {
			curMem.Add(nb - pb.accounted)
			pb.accounted = nb
		}
		if curMem.Load() != 0 || pb.accounted != 0 {
			t.Fatalf("empty slab charge leaked: curMem=%d accounted=%d", curMem.Load(), pb.accounted)
		}
	})

	t.Run("dictDistinctPartBuf", func(t *testing.T) {
		var curMem atomic.Int64
		var pb dictDistinctPartBuf
		pb.sealAndAllocSlab(dictSlabTier0Size)
		pb.accounted = pb.approxBytes()
		curMem.Store(pb.accounted)

		pb.shrinkToFit()
		nb := pb.approxBytes()
		if nb != 0 {
			t.Fatalf("expected approxBytes=0 after shrinkToFit on empty buf, got %d", nb)
		}
		if nb < pb.accounted {
			curMem.Add(nb - pb.accounted)
			pb.accounted = nb
		}
		if curMem.Load() != 0 || pb.accounted != 0 {
			t.Fatalf("empty slab charge leaked: curMem=%d accounted=%d", curMem.Load(), pb.accounted)
		}
	})

	t.Run("globalStrDistinctPartBuf", func(t *testing.T) {
		var curMem atomic.Int64
		var pb globalStrDistinctPartBuf
		pb.sealAndAllocSlab(dictSlabTier0Size)
		pb.accounted = pb.approxBytes()
		curMem.Store(pb.accounted)

		pb.shrinkToFit()
		nb := pb.approxBytes()
		if nb != 0 {
			t.Fatalf("expected approxBytes=0 after shrinkToFit on empty buf, got %d", nb)
		}
		if nb < pb.accounted {
			curMem.Add(nb - pb.accounted)
			pb.accounted = nb
		}
		if curMem.Load() != 0 || pb.accounted != 0 {
			t.Fatalf("empty slab charge leaked: curMem=%d accounted=%d", curMem.Load(), pb.accounted)
		}
	})
}

func TestW11_CompactInPlaceReservesOutputSlabsUnderBudget(t *testing.T) {
	s1 := []byte("A" + strings.Repeat("a", 39999))
	s2 := []byte("B" + strings.Repeat("b", 39999))

	t.Run("globalStrDistinctPartBuf", func(t *testing.T) {
		var curMem, peakMem atomic.Int64
		var pb globalStrDistinctPartBuf
		defer pb.releaseAll(&curMem)

		pb.appendChunked(xxh3.Hash(s1), s1, 12+len(s1), 12+len(s1))
		pb.appendChunked(xxh3.Hash(s2), s2, 12+len(s2), 12+len(s2))
		pb.accounted = pb.approxBytes()
		curMem.Store(pb.accounted)
		peakMem.Store(pb.accounted)

		compSet := newGlobalStrDistinctPhase2Set(64)
		compSet.accounted = compSet.approxBytes()
		curMem.Add(compSet.accounted)
		peakMem.Store(curMem.Load())

		// Budget (130 KiB) cannot fit both live old slabs (~80 KiB) and fresh slabs (~80 KiB).
		const tightBudget int64 = 130000
		beforeCur := curMem.Load()
		beforeCount := pb.count
		beforeBytes := pb.totalBytes
		err := pb.compactInPlace(compSet, 256, 12+len(s1), tightBudget, &curMem, &peakMem)
		if !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded, got %v (cur=%d peak=%d)", err, curMem.Load(), peakMem.Load())
		}
		if peakMem.Load() > tightBudget {
			t.Fatalf("peakMem=%d exceeded tightBudget=%d", peakMem.Load(), tightBudget)
		}
		if pb.count != beforeCount || pb.totalBytes != beforeBytes {
			t.Fatalf("declined compaction mutated pb: count=%d/%d bytes=%d/%d", pb.count, beforeCount, pb.totalBytes, beforeBytes)
		}
		if curMem.Load() != beforeCur+compSet.accounted-(beforeCur-pb.accounted) {
			t.Fatalf("curMem leaked after declined compaction: cur=%d want=%d", curMem.Load(), pb.accounted+compSet.accounted)
		}

		// Generous budget succeeds and records simultaneous old+fresh live peak.
		const ampleBudget int64 = 240000
		peakMem.Store(curMem.Load())
		if err := pb.compactInPlace(compSet, 256, 12+len(s1), ampleBudget, &curMem, &peakMem); err != nil {
			t.Fatalf("ample budget compaction failed: %v", err)
		}
		if peakMem.Load() < 160000 {
			t.Fatalf("expected peakMem >= 160000 reflecting simultaneous old+fresh slabs, got %d", peakMem.Load())
		}
		if curMem.Load() != pb.accounted+compSet.accounted {
			t.Fatalf("post-compaction curMem=%d want=%d", curMem.Load(), pb.accounted+compSet.accounted)
		}
		curMem.Add(-compSet.accounted)
	})

	t.Run("dictEvalPartBuf", func(t *testing.T) {
		layout, ok := buildDictEvalAggLayout(columnarDictEvalPlan{
			keyKind: dictEvalKeyField,
			aggs:    []dictEvalAggSpec{{kind: dictEvalAggCountStar, op: AggCountStar}},
		})
		if !ok {
			t.Fatal("layout")
		}
		var curMem, peakMem atomic.Int64
		var pb dictEvalPartBuf
		defer pb.releaseAll(&curMem)

		sc := []int64{1}
		rec1 := 20 + len(s1)
		rec2 := 20 + len(s2)
		pb.appendRecordFast(xxh3.Hash(s1), s1, sc, 1, nil, 0, rec1, rec1)
		pb.appendRecordFast(xxh3.Hash(s2), s2, sc, 1, nil, 0, rec2, rec2)
		pb.accounted = pb.approxBytes()
		curMem.Store(pb.accounted)
		peakMem.Store(pb.accounted)

		compTbl := newDictEvalPhase2Table(64, 1, 0)
		compTbl.accounted = compTbl.approxBytes()
		curMem.Add(compTbl.accounted)
		peakMem.Store(curMem.Load())

		// Budget allows compTbl.keyArena (80 KiB) + old slabs (80 KiB), NOT fresh output slabs (+80 KiB).
		const tightBudget int64 = 200000
		err := pb.compactInPlace(&layout, compTbl, 256, rec1, tightBudget, &curMem, &peakMem)
		if !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded, got %v (cur=%d peak=%d)", err, curMem.Load(), peakMem.Load())
		}
		if peakMem.Load() > tightBudget {
			t.Fatalf("peakMem=%d exceeded tightBudget=%d", peakMem.Load(), tightBudget)
		}
		if pb.count != 2 || len(pb.chunks) != 1 || pb.curRecs != 1 {
			t.Fatalf("declined compaction mutated pb: count=%d chunks=%d curRecs=%d", pb.count, len(pb.chunks), pb.curRecs)
		}
		if curMem.Load() != pb.accounted+compTbl.accounted {
			t.Fatalf("curMem leaked: got %d want %d", curMem.Load(), pb.accounted+compTbl.accounted)
		}
		curMem.Add(-compTbl.accounted)
	})

	t.Run("dictDistinctPartBuf", func(t *testing.T) {
		var curMem, peakMem atomic.Int64
		var pb dictDistinctPartBuf
		defer pb.releaseAll(&curMem)

		v1 := []int64{1}
		v2 := []int64{2}
		rec1 := 16 + len(s1) + 8
		rec2 := 16 + len(s2) + 8
		pb.appendSliceValsChunked(xxh3.Hash(s1), s1, false, v1, nil, nil, nil, nil, rec1, rec1)
		pb.appendSliceValsChunked(xxh3.Hash(s2), s2, false, v2, nil, nil, nil, nil, rec2, rec2)
		pb.accounted = pb.approxBytes()
		curMem.Store(pb.accounted)
		peakMem.Store(pb.accounted)

		compTbl := newDictDistinctPhase2Table(64, 0)
		compTbl.accounted = compTbl.approxBytes()
		curMem.Add(compTbl.accounted)
		peakMem.Store(curMem.Load())
		var compSetHeld int64
		compSet := &pairFlatSet{}
		defer releasePairFlatSet(compSet, &curMem, &compSetHeld)

		// Because multi-chunk compaction borrows keys zero-copy from pb.chunks
		// (0 B keyArena), simultaneous live memory is old slabs (~80 KiB) + fresh
		// output slabs (~80 KiB). A 130 KiB budget cannot hold both simultaneously,
		// whereas 200 KiB succeeds cleanly with peakMem >= 160 KiB.
		const tightBudget int64 = 130000
		safe, err := pb.compactInPlaceBounded(nil, nil, NullSemanticsSQL, compTbl, compSet, &compSetHeld, 256, rec1, tightBudget, &curMem, &peakMem)
		if !safe || !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded, got safe=%v err=%v (cur=%d peak=%d)", safe, err, curMem.Load(), peakMem.Load())
		}
		if peakMem.Load() > tightBudget {
			t.Fatalf("peakMem=%d exceeded tightBudget=%d", peakMem.Load(), tightBudget)
		}
		if pb.recCount != 2 || len(pb.chunks) != 1 || pb.curRecs != 1 {
			t.Fatalf("declined compaction mutated pb: recs=%d chunks=%d curRecs=%d", pb.recCount, len(pb.chunks), pb.curRecs)
		}
		if curMem.Load() != pb.accounted+compTbl.accounted+compSetHeld {
			t.Fatalf("curMem leaked: got %d want %d", curMem.Load(), pb.accounted+compTbl.accounted+compSetHeld)
		}

		const ampleBudget int64 = 200000
		peakMem.Store(curMem.Load())
		safe, err = pb.compactInPlaceBounded(nil, nil, NullSemanticsSQL, compTbl, compSet, &compSetHeld, 256, rec1, ampleBudget, &curMem, &peakMem)
		if !safe || err != nil {
			t.Fatalf("ample budget zero-copy compaction failed: safe=%v err=%v", safe, err)
		}
		if peakMem.Load() < 160000 {
			t.Fatalf("expected peakMem >= 160000 reflecting simultaneous old+fresh slabs, got %d", peakMem.Load())
		}
		if curMem.Load() != pb.accounted+compTbl.accounted+compSetHeld {
			t.Fatalf("post-compaction curMem=%d want=%d", curMem.Load(), pb.accounted+compTbl.accounted+compSetHeld)
		}
		curMem.Add(-compTbl.accounted)
	})
}

func TestW11_GlobalStringCountDistinct_OversizedPooledNewCodesRespectsBudget(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "Phrase", "path": "Phrase", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w11_q05_pool_budget", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("w11_q05_pool_budget")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	ids := make([][]byte, 64)
	docs := make([][]byte, 64)
	for i := 0; i < 64; i++ {
		ids[i] = []byte(fmt.Sprintf("k-%03d", i))
		docs[i] = []byte(fmt.Sprintf(`{"Phrase":"val-%02d"}`, i%8))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	// Seed the pool with a 4 MiB slice (as left behind by a prior high-card query).
	releaseGlobalStrNewCodesSlab(make([]uint32, 0, 1<<20))

	// Verify acquireGlobalStrNewCodesSlab refuses the 4 MiB slice under an 8 KiB cap.
	if got := acquireGlobalStrNewCodesSlab(1, 8<<10); got == nil || int64(cap(got))*4 > 8<<10 {
		t.Fatalf("acquireGlobalStrNewCodesSlab returned oversized slice cap=%d under 8 KiB cap", cap(got))
	}

	// Re-seed with a fresh slice per iteration (never double-putting the same
	// backing array into sync.Pool) and run end-to-end under both an 8 KiB budget
	// (tinyBudget) and a 2 MiB budget (!tinyBudget, where per-worker scratch cap
	// is 256 KiB < 4 MiB).
	for _, budget := range []int64{8 << 10, 2 << 20} {
		releaseGlobalStrNewCodesSlab(make([]uint32, 0, 1<<20))
		cp, err := Compile(col, mgr, QueryPlan{
			GroupBy: &GroupBySpec{
				Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("Phrase")}},
			},
		}, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2, MaxMemoryBytes: budget})
		if err != nil {
			t.Fatalf("compile budget=%d: %v", budget, err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("exec budget=%d: %v", budget, err)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != 8 {
			t.Fatalf("budget=%d got %+v want 8", budget, res.Rows)
		}
		if res.Stats.MemoryBytesUsed > budget {
			t.Fatalf("budget=%d MemoryBytesUsed=%d exceeds budget", budget, res.Stats.MemoryBytesUsed)
		}
	}
}
