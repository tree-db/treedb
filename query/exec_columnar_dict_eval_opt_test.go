package query

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"sync/atomic"
	"testing"
	"unsafe"

	"github.com/zeebo/xxh3"
	"treedb.dev"
	"treedb.dev/collections"
)

func TestAnchoredPrefixCaptureRegexp_RangeParityAndEdgeCases(t *testing.T) {
	patterns := []struct {
		name string
		pat  string
	}{
		{"http_https_www", `^https?://(?:www\.)?([^/]+)/.*$`},
		{"empty_prefix", `^([^/]+)/.*$`},
		{"single_prefix_le8", `^ftp://([^/]+)/.*$`},
		{"three_alts_opt", `^(?:alpha|beta|gamma)://(?:sub\.)?([^/]+)/.*$`},
		{"long_prefix_gt8", `^longprefix123://([^/]+)/.*$`},
		{"dot_matches_nl", `(?s)^https?://(?:www\.)?([^/]+)/.*$`},
	}

	inputs := []string{
		"",
		"/",
		"a/",
		"a/b",
		"ab/cd",
		"http://",
		"http://a",
		"http://a/",
		"http:///x",
		"http://www./x",
		"http://www.a/",
		"http://www.example.com/path/to/page",
		"https://www.example.com/path/to/page",
		"https://example.org/short",
		"http://ya.ru/1",
		"https://sub.very-long-domain-name-1234567890.example.co.uk/a/b/c/d/e/f/g/h",
		"http://www.example.com/tail-with-newline\nmore",
		"http://www.example.com/" + string(bytes.Repeat([]byte("a"), 48)) + "\nend",
		"http://www.example.com/short\nx",
		"http://www.bad\nhost.com/path",
		"\nhttp://www.example.com/path",
		"http://www.пример.рф/каталог/123",
		"ftp://files.example.com/pub/archive.tar.gz",
		"ftp://files.example.com/pub\n/archive",
		"alpha://sub.host.io/p/q",
		"beta://host.io/p/q",
		"gamma://sub./x",
		"longprefix123://my.host/a/b",
		"longprefix123://my.host/a\nb",
		"no-match-at-all",
	}

	for _, p := range patterns {
		t.Run(p.name, func(t *testing.T) {
			fast := compileAnchoredPrefixCaptureRegexp(p.pat, []byte("${1}"))
			if fast == nil {
				t.Fatalf("expected fast compiler to accept %q", p.pat)
			}
			std := regexp.MustCompile(p.pat)
			for _, in := range inputs {
				raw := []byte(in)
				want := std.ReplaceAllString(in, "${1}")

				gotStart, gotEnd, gotOK := fast.ExtractRange(raw)
				gotStr := in
				if gotOK {
					gotStr = in[gotStart:gotEnd]
				}
				if gotStr != want {
					t.Fatalf("ExtractRange(%q): got (%d,%d,%v)->%q want %q", in, gotStart, gotEnd, gotOK, gotStr, want)
				}
				gotSlice, gotSliceOK := fast.Extract(raw)
				if gotSliceOK != gotOK || (gotOK && string(gotSlice) != gotStr) {
					t.Fatalf("Extract(%q): mismatch with ExtractRange", in)
				}

				if bytes.IndexByte(raw, '\n') < 0 || fast.dotMatchesNL {
					nlStart, nlEnd, nlOK := fast.ExtractNoNewlineRange(raw)
					if nlOK != gotOK || nlStart != gotStart || nlEnd != gotEnd {
						t.Fatalf("ExtractNoNewlineRange(%q): got (%d,%d,%v) want (%d,%d,%v)", in, nlStart, nlEnd, nlOK, gotStart, gotEnd, gotOK)
					}
					nlSlice, nlSliceOK := fast.ExtractNoNewline(raw)
					if nlSliceOK != gotOK || (gotOK && string(nlSlice) != gotStr) {
						t.Fatalf("ExtractNoNewline(%q): mismatch with ExtractRange", in)
					}
				}
			}
		})
	}
}

func TestDictEvalOpt_LocalTableExternalArenaAndCopyShort(t *testing.T) {
	// Verify copyShortNonOverlapping for every length 0..64.
	for n := 0; n <= 64; n++ {
		src := make([]byte, n)
		for i := range src {
			src[i] = byte(i*7 + 3)
		}
		dst := make([]byte, n+8)
		for i := range dst {
			dst[i] = 0xAA
		}
		got := copyShortNonOverlapping(dst, src)
		if got != n {
			t.Fatalf("len=%d: got %d", n, got)
		}
		if !bytes.Equal(dst[:n], src) {
			t.Fatalf("len=%d: copy mismatch", n)
		}
		for i := n; i < len(dst); i++ {
			if dst[i] != 0xAA {
				t.Fatalf("len=%d: overwrote guard byte at %d", n, i)
			}
		}
	}

	// Verify dictEvalLocalTable.findOrInsertInArena keeps keyArena empty and
	// deduplicates keys directly against an external flat dictionary arena.
	arena := []byte("example.com/a|example.com/b|ya.ru/1|very-long-domain-name-exceeding-32-bytes.example.org/x")
	ranges := [][2]uint32{
		{0, 11},  // "example.com"
		{14, 25}, // "example.com" (dup at different offset)
		{28, 33}, // "ya.ru"
		{36, 88}, // long domain
		{0, 11},  // "example.com" again
	}
	var curMem, peakMem atomic.Int64
	tbl := newDictEvalLocalTableWithArenaOpt(64, 4, 1, 0, true)
	if cap(tbl.keyArena) != 0 {
		t.Fatalf("expected externalKeyArena table to skip keyArena prealloc, got cap=%d", cap(tbl.keyArena))
	}
	var ids []int
	for _, r := range ranges {
		off, blen := r[0], r[1]-r[0]
		h := xxh3.Hash(arena[off : off+blen])
		gi, isNew, fits, err := tbl.findOrInsertInArena(arena, off, blen, h, 0, &curMem, &peakMem)
		if err != nil || !fits {
			t.Fatalf("findOrInsertInArena(%v): fits=%v err=%v", r, fits, err)
		}
		ids = append(ids, gi)
		if len(ids) == 1 && !isNew {
			t.Fatalf("first insert should be isNew")
		}
	}
	if ids[0] != ids[1] || ids[0] != ids[4] {
		t.Fatalf("expected duplicate keys at distinct offsets to map to same group: %v", ids)
	}
	if ids[0] == ids[2] || ids[2] == ids[3] {
		t.Fatalf("expected distinct keys to map to distinct groups: %v", ids)
	}
	if len(tbl.keyArena) != 0 || cap(tbl.keyArena) != 0 {
		t.Fatalf("expected zero keyArena usage in external-arena mode, got len=%d cap=%d", len(tbl.keyArena), cap(tbl.keyArena))
	}
}

func TestDictEvalOpt_MixedDictRefAndInlinePhase2MergeAndCompaction(t *testing.T) {
	// Build two immutable flat dictionaries with overlapping keys and distinct
	// MIN/MAX string extremes (including empty string and shared 8-byte prefix).
	makeFlatDict := func(vals []string) ([]byte, []uint32) {
		var arena []byte
		offsets := make([]uint32, len(vals)+1)
		for i, v := range vals {
			offsets[i] = uint32(len(arena))
			arena = append(arena, v...)
		}
		offsets[len(vals)] = uint32(len(arena))
		return arena, offsets
	}

	arena1, off1 := makeFlatDict([]string{
		"",
		"http://alpha.example/zzzz",
		"http://alpha.example/aaaa",
		"http://beta.example/sameprefix-9",
	})
	arena2, off2 := makeFlatDict([]string{
		"http://alpha.example/mmmm",
		"http://beta.example/sameprefix-2",
		"http://gamma.example/only-ref",
	})

	var curMem, peakMem atomic.Int64
	reg := newRadixDictRefRegistry(0)
	ref1, ok1 := registerDictRefCharged(reg, arena1, off1, 0, &curMem, &peakMem)
	ref2, ok2 := registerDictRefCharged(reg, arena2, off2, 0, &curMem, &peakMem)
	if !ok1 || !ok2 || ref1 == 0 || ref2 == 0 {
		t.Fatalf("failed to register dicts: ref1=%d(%v) ref2=%d(%v)", ref1, ok1, ref2, ok2)
	}

	// Test both fastKind == dictEvalLayoutSumAvgAndCount1Str (numStr == 1, MIN)
	// and generic layout (numStr == 2, MIN + MAX).
	t.Run("fast_1str_min_mixed_compact_and_copied", func(t *testing.T) {
		layout := dictEvalAggLayout{
			numAggs:      3,
			scalarStride: 4,
			numStrExt:    1,
			scalars: []dictEvalScalarSpec{
				{aggIdx: 0, op: dictEvalScalarAvg, wordOff: 0},
				{aggIdx: 1, op: dictEvalScalarCount, wordOff: 3, isStar: true},
			},
			strExts: []dictEvalStrExtSpec{
				{aggIdx: 2, strIdx: 0, isMax: false},
			},
			fastKind:     dictEvalLayoutSumAvgAndCount1Str,
			fastSumOff:   0,
			fastCntOff:   3,
			fastStrIsMax: false,
		}
		hdrSize := 12 + layout.scalarStride*8 + layout.numStrExt*4

		var pb dictEvalPartBuf
		defer pb.releaseAll(nil)

		appendRef := func(k string, cnt, sumLen int64, refID, code uint32) {
			kb := []byte(k)
			h := xxh3.Hash(kb)
			sc := []int64{cnt, sumLen, 0, cnt}
			recSize := hdrSize + len(kb) + 4
			if len(pb.buf)+recSize <= cap(pb.buf) {
				pb.appendRecord1StrDictRefInline(h, kb, sc, 4, refID, code, recSize)
			} else {
				pb.appendRecordWithRefs(h, kb, sc, 4, [][]byte{nil}, []uint64{(uint64(refID) << 32) | uint64(code)}, 1, recSize, 4096)
			}
		}
		appendInline := func(k string, cnt, sumLen int64, sb []byte) {
			kb := []byte(k)
			h := xxh3.Hash(kb)
			sc := []int64{cnt, sumLen, 0, cnt}
			recSize := hdrSize + len(kb) + len(sb)
			pb.appendRecordFast(h, kb, sc, 4, [][]byte{sb}, 1, recSize, 4096)
		}

		// Mix dictRef + inline + unset + empty string across same keys.
		appendRef("alpha", 2, 50, ref1, 1)                                // zzzz
		appendInline("alpha", 3, 75, []byte("http://alpha.example/bbbb")) // bbbb (inline beats zzzz)
		appendRef("alpha", 1, 25, ref1, 2)                                // aaaa (ref beats inline bbbb)
		appendRef("alpha", 4, 100, ref2, 0)                               // mmmm (loses to aaaa)
		appendRef("beta", 5, 160, ref1, 3)                                // sameprefix-9
		appendRef("beta", 5, 160, ref2, 1)                                // sameprefix-2 (same 8B prefix, smaller tail)
		appendRef("empty", 1, 0, ref1, 0)                                 // "" via dictRef
		appendInline("empty", 1, 10, []byte("http://z/"))                 // loses to ""
		appendRef("gamma", 7, 210, ref2, 2)                               // single-part ref-only group
		appendInline("unset", 2, 20, nil)                                 // unset string ext

		// Verify dictEvalRecordByteSize walks every record in pb.buf cleanly.
		pos := 0
		for i := 0; i < pb.curRecs; i++ {
			sz, err := dictEvalRecordByteSize(pb.buf[pos:], 4, 1)
			if err != nil {
				t.Fatalf("dictEvalRecordByteSize rec %d: %v", i, err)
			}
			pos += sz
		}
		if pos != len(pb.buf) {
			t.Fatalf("walked %d bytes, buf len=%d", pos, len(pb.buf))
		}

		// Compact in-place using dictReg (Phase-1 live mode) and confirm dictRefs survive.
		compTbl := newDictEvalPhase2Table(64, 4, 1)
		compTbl.dictReg = reg
		if err := pb.compactInPlace(&layout, compTbl, 4096, 65536, 0, nil, nil); err != nil {
			t.Fatalf("compactInPlace: %v", err)
		}
		if pb.count != 5 {
			t.Fatalf("expected 5 compacted groups, got %d", pb.count)
		}

		refs := reg.snapshot()

		checkTable := func(label string, tbl *dictEvalPhase2Table) {
			t.Helper()
			want := map[string]struct {
				cnt    int64
				minStr string
				isNull bool
			}{
				"alpha": {cnt: 10, minStr: "http://alpha.example/aaaa"},
				"beta":  {cnt: 10, minStr: "http://beta.example/sameprefix-2"},
				"empty": {cnt: 2, minStr: ""},
				"gamma": {cnt: 7, minStr: "http://gamma.example/only-ref"},
				"unset": {cnt: 2, isNull: true},
			}
			if len(tbl.keys) != len(want) {
				t.Fatalf("%s: got %d groups, want %d", label, len(tbl.keys), len(want))
			}
			tup := make([]Value, 1+layout.numAggs)
			for gi := range tbl.keys {
				tbl.fillTupleBorrowed(gi, &layout, NullSemanticsSQL, false, tup)
				k := string(tup[0].Bytes)
				w, ok := want[k]
				if !ok {
					t.Fatalf("%s: unexpected group %q", label, k)
				}
				if tup[2].I64 != w.cnt {
					t.Fatalf("%s group %q: cnt=%d want %d", label, k, tup[2].I64, w.cnt)
				}
				if w.isNull {
					if !tup[3].IsNullOrMissing() {
						t.Fatalf("%s group %q: expected NULL, got %v", label, k, tup[3])
					}
				} else if string(tup[3].Bytes) != w.minStr {
					t.Fatalf("%s group %q: min=%q want %q", label, k, string(tup[3].Bytes), w.minStr)
				}
			}
		}

		// Phase-2 zero-copy consume with immutable dictRefs snapshot.
		p2 := newDictEvalPhase2Table(64, 4, 1)
		p2.dictRefs = refs
		p2.zeroCopyChunks = append(p2.zeroCopyChunks, pb.buf)
		if err := p2.consumeChunkZeroCopy(0, pb.buf, pb.curRecs, &layout, 0, nil, nil); err != nil {
			t.Fatalf("consumeChunkZeroCopy: %v", err)
		}
		checkTable("zeroCopy", p2)

		// Phase-2 spilled (consumeChunkCopied) path with dictRefs snapshot.
		p2Copied := newDictEvalPhase2Table(64, 4, 1)
		p2Copied.dictRefs = refs
		if err := p2Copied.consumeChunkCopied(pb.buf, pb.curRecs, &layout, 0, nil, nil); err != nil {
			t.Fatalf("consumeChunkCopied: %v", err)
		}
		checkTable("copied", p2Copied)

		// Verify reuse of a pooled table (previously holding dictRef bits in strChunk)
		// for a subsequent copied-only query does not leak stale dictEvalChunkDictRef bits.
		p2.reset()
		p2.dictRefs = nil
		p2.dictReg = nil
		inlineBuf := dictEvalPartBuf{}
		defer inlineBuf.releaseAll(nil)
		kb := []byte("fresh")
		sb := []byte("http://fresh.example/ok")
		inlineBuf.appendRecordFast(xxh3.Hash(kb), kb, []int64{1, 23, 0, 1}, 4, [][]byte{sb}, 1, hdrSize+len(kb)+len(sb), 4096)
		if err := p2.consumeChunkCopied(inlineBuf.buf, 1, &layout, 0, nil, nil); err != nil {
			t.Fatalf("reused consumeChunkCopied: %v", err)
		}
		tup := make([]Value, 1+layout.numAggs)
		p2.fillTupleBorrowed(0, &layout, NullSemanticsSQL, false, tup)
		if string(tup[3].Bytes) != string(sb) {
			t.Fatalf("reused table min=%q want %q", string(tup[3].Bytes), string(sb))
		}
	})
}

func TestDictEvalOpt_CountDictKeyPartCodes_UnrolledRunAndRandomParity(t *testing.T) {
	dictLen := 64
	lut := make([]uint8, dictLen)
	for i := range lut {
		lut[i] = 1
	}
	lut[0] = 0

	patterns := [][]uint32{
		{},
		{5},
		{5, 5, 5},
		{5, 5, 5, 5},
		{0, 0, 0, 0, 0, 0, 0, 0, 0},
		{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11},
		{3, 3, 3, 3, 7, 8, 9, 10, 2, 2, 2, 2, 2, 99, 99, 99, 99, 12, 99, 13},
	}
	for pi, codes32 := range patterns {
		codes64 := make([]int64, len(codes32))
		for i, c := range codes32 {
			codes64[i] = int64(c)
		}
		for _, withLUT := range []bool{false, true} {
			var passLUT []uint8
			if withLUT {
				passLUT = lut
			}
			wantCounts := make([]int64, dictLen)
			var wantNulls int64
			for _, c := range codes32 {
				if int(c) < dictLen {
					wantCounts[c]++
				} else if !withLUT {
					wantNulls++
				}
			}

			got32 := make([]int64, dictLen)
			keyCol := &collections.ProjectedColumnSlice{}
			_, nulls32 := countDictKeyPartCodes(codes32, keyCol, len(codes32), nil, false, nil, passLUT, false, got32, nil)
			if nulls32 != wantNulls {
				t.Fatalf("pat=%d lut=%v u32 nulls=%d want %d", pi, withLUT, nulls32, wantNulls)
			}
			for i := range wantCounts {
				if got32[i] != wantCounts[i] {
					t.Fatalf("pat=%d lut=%v u32 code %d: got %d want %d", pi, withLUT, i, got32[i], wantCounts[i])
				}
			}

			got64 := make([]int64, dictLen)
			_, nulls64 := countDictKeyPartCodes(codes64, keyCol, len(codes64), nil, false, nil, passLUT, false, got64, nil)
			if nulls64 != wantNulls {
				t.Fatalf("pat=%d lut=%v i64 nulls=%d want %d", pi, withLUT, nulls64, wantNulls)
			}
			for i := range wantCounts {
				if got64[i] != wantCounts[i] {
					t.Fatalf("pat=%d lut=%v i64 code %d: got %d want %d", pi, withLUT, i, got64[i], wantCounts[i])
				}
			}
		}
	}
}

func openDictEvalOptTestCollection(t testing.TB, parts, rowsPerPart int) (*collections.CollectionManager, *collections.Collection, func()) {
	t.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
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
				{"name": "Referer", "path": "Referer", "value_type": "string", "nullable": false, "dictionary": true, "owner": "typed_column_part"},
				{"name": "Flag", "path": "Flag", "value_type": "int64", "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "hits_opt", Options: colOpts}); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("hits_opt")
	if err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("open col: %v", err)
	}

	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			rowNum := p*rowsPerPart + i
			ids[i] = []byte(fmt.Sprintf("r-%03d-%06d", p, i))
			flag := 0
			if rowNum%31 == 0 {
				flag = 1
			}
			var ref string
			switch {
			case i%17 == 0:
				ref = ""
			case i == 3 && p%2 == 0:
				// Sparse newline inside tail (>32B after '/') — tests sparse-NL cursor!
				ref = fmt.Sprintf("http://www.host-%03d.example.com/very/long/path/segment/exceeding/32/bytes\ntrailing-%d", p%12, p)
			case i == 7 && p%2 == 0:
				// Sparse newline right after '/' (<=32B tail).
				ref = fmt.Sprintf("https://host-%03d.example.com/a\nb", p%12)
			case i == 11 && p%3 == 0:
				// Sparse newline inside capture (does not match).
				ref = fmt.Sprintf("http://bad\nhost-%03d.com/path", p%5)
			case rowNum%23 == 0:
				// Non-matching Referer (no protocol/slash).
				ref = fmt.Sprintf("direct-referer-%03d", rowNum%13)
			case rowNum%13 == 0:
				// Multi-byte UTF-8 Referer (rune length != byte length).
				ref = fmt.Sprintf("https://www.сайт-%03d.рф/путь/%d/стр-%d", rowNum%20, (rowNum+p)%19, rowNum%37)
			case rowNum%3 == 0:
				// Short host (<=7B, tests copyShortNonOverlapping 4..7B).
				ref = fmt.Sprintf("http://s%d.ru/p/%d/q/%d/long-tail-segment-abcdefghijklmno", rowNum%9, (rowNum+p)%29, rowNum%53)
			default:
				// Standard ClickBench-style URLs with varying lengths & shared prefixes.
				h := (rowNum * 37) % 120
				proto := "http://"
				if (rowNum+p)%3 == 0 {
					proto = "https://"
				}
				www := "www."
				if (rowNum+p)%2 == 0 {
					www = ""
				}
				ref = fmt.Sprintf("%s%shost-%03d.example.com/dir/%02d/item-%04d?ref=abc1234567890&p=%d", proto, www, h, (rowNum+p)%41, rowNum%197, p)
			}
			docs[i] = []byte(fmt.Sprintf(`{"Referer":%q,"Flag":%d}`, ref, flag))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = d.Close()
			cleanup()
			t.Fatalf("insert part %d: %v", p, err)
		}
	}
	if _, err := col.ColumnStoreCompact(context.Background(), collections.ColumnStoreCompactOptions{}); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("compact: %v", err)
	}

	return mgr, col, func() {
		_ = d.Close()
		cleanup()
	}
}

func TestDictEvalOpt_EndToEndParity_SparseNL_Sorted_DictRef_Spill(t *testing.T) {
	mgr, col, cleanup := openDictEvalOptTestCollection(t, 6, 1500)
	defer cleanup()

	ctx := context.Background()
	refKey := Call("REGEXP_REPLACE", Field("Referer"), Lit(StringValue(`^https?://(?:www\.)?([^/]+)/.*$`)), Lit(StringValue(`\1`)))
	lenExpr := Call("LENGTH", Field("Referer"))

	plans := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "Q28_MIN_AVG_COUNT_HAVING_TOPK",
			plan: QueryPlan{
				Filter: Neq(Field("Referer"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: refKey}},
					Aggs: []AggSpec{
						{Name: "l", Op: AggAvg, Expr: lenExpr},
						{Name: "c", Op: AggCountStar},
						{Name: "m", Op: AggMin, Expr: Field("Referer")},
					},
				},
				Having: Gt(Field("c"), Lit(Int64Value(5))),
				OrderBy: []OrderBySpec{
					{Field: "l", Desc: true},
					{Field: "k", Desc: false},
				},
				Limit: 25,
			},
		},
		{
			name: "Q28_MAX_AVG_COUNT_TOPK",
			plan: QueryPlan{
				Filter: Neq(Field("Referer"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: refKey}},
					Aggs: []AggSpec{
						{Name: "l", Op: AggAvg, Expr: lenExpr},
						{Name: "c", Op: AggCountStar},
						{Name: "mx", Op: AggMax, Expr: Field("Referer")},
					},
				},
				OrderBy: []OrderBySpec{
					{Field: "k", Desc: false},
				},
				Limit: 50,
			},
		},
		{
			name: "Q28_MIN_AND_MAX_BOTH_2STR",
			plan: QueryPlan{
				Filter: Neq(Field("Referer"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: refKey}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "mn", Op: AggMin, Expr: Field("Referer")},
						{Name: "mx", Op: AggMax, Expr: Field("Referer")},
						{Name: "s", Op: AggSum, Expr: lenExpr},
					},
				},
				OrderBy: []OrderBySpec{
					{Field: "k", Desc: false},
				},
			},
		},
		{
			name: "Q28_SparseSelectiveFilter",
			plan: QueryPlan{
				Filter: And(Eq(Field("Flag"), Lit(Int64Value(1))), Neq(Field("Referer"), Lit(StringValue("")))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: refKey}},
					Aggs: []AggSpec{
						{Name: "l", Op: AggAvg, Expr: lenExpr},
						{Name: "c", Op: AggCountStar},
						{Name: "m", Op: AggMin, Expr: Field("Referer")},
						{Name: "mx", Op: AggMax, Expr: Field("Referer")},
					},
				},
				OrderBy: []OrderBySpec{
					{Field: "k", Desc: false},
				},
			},
		},
	}

	assertRowsEqual := func(t *testing.T, label string, got, want []Row) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s: row count %d != want %d", label, len(got), len(want))
		}
		for i := range want {
			if len(got[i].Values) != len(want[i].Values) {
				t.Fatalf("%s row %d: col count %d != %d", label, i, len(got[i].Values), len(want[i].Values))
			}
			for j := range want[i].Values {
				gv, wv := got[i].Values[j], want[i].Values[j]
				if gv.Kind != wv.Kind {
					t.Fatalf("%s row %d col %d: kind %v != %v (got=%v want=%v)", label, i, j, gv.Kind, wv.Kind, gv, wv)
				}
				switch wv.Kind {
				case KindFloat64:
					if math.Abs(gv.F64-wv.F64) > 1e-9 {
						t.Fatalf("%s row %d col %d: float %.12f != %.12f", label, i, j, gv.F64, wv.F64)
					}
				case KindInt64:
					if gv.I64 != wv.I64 {
						t.Fatalf("%s row %d col %d: int %d != %d", label, i, j, gv.I64, wv.I64)
					}
				case KindString:
					if !bytes.Equal(gv.Bytes, wv.Bytes) {
						t.Fatalf("%s row %d col %d: str %q != %q", label, i, j, string(gv.Bytes), string(wv.Bytes))
					}
				}
			}
		}
	}

	for _, tc := range plans {
		t.Run(tc.name, func(t *testing.T) {
			// Reference execution via legacy non-partitioned path.
			dictEvalPartForceDisable.Store(true)
			refCP, err := Compile(col, mgr, tc.plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1})
			if err != nil {
				dictEvalPartForceDisable.Store(false)
				t.Fatalf("compile ref: %v", err)
			}
			refRes, err := refCP.Execute(ctx)
			dictEvalPartForceDisable.Store(false)
			if err != nil {
				t.Fatalf("exec ref: %v", err)
			}
			if len(refRes.Rows) == 0 {
				t.Fatalf("expected non-empty reference result")
			}

			modes := []struct {
				label         string
				workers       int
				maxMem        int64
				disableRefReg bool
			}{
				{"dictRef_w1", 1, 0, false},
				{"dictRef_w4", 4, 0, false},
				{"dictRef_w8_warm", 8, 64 << 20, false},
				{"inlineFallback_w4", 4, 0, true},
				{"tightSpill_w4_128KiB", 4, 128 << 10, false},
			}

			for _, m := range modes {
				t.Run(m.label, func(t *testing.T) {
					if m.disableRefReg {
						radixDictRefForceDisable.Store(true)
						defer radixDictRefForceDisable.Store(false)
					}
					cp, err := Compile(col, mgr, tc.plan, QueryOptions{
						NullSemantics:  NullSemanticsSQL,
						Workers:        m.workers,
						MaxMemoryBytes: m.maxMem,
					})
					if err != nil {
						t.Fatalf("compile: %v", err)
					}
					beforeHits := dictEvalPartExecHits.Load()
					gotRes, err := cp.Execute(ctx)
					if err != nil {
						t.Fatalf("exec: %v", err)
					}
					if dictEvalPartExecHits.Load() <= beforeHits {
						t.Fatalf("expected tryExecColumnarDictEvalPartitioned hit")
					}
					assertRowsEqual(t, m.label, gotRes.Rows, refRes.Rows)
				})
			}
		})
	}
}

func TestDictEvalOpt_DictRefHeadroomAndSpillReader(t *testing.T) {
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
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
				{"name": "Referer", "path": "Referer", "value_type": "string", "nullable": false, "dictionary": true, "owner": "typed_column_part"},
				{"name": "Flag", "path": "Flag", "value_type": "int64", "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "dict_eval_2155", Options: colOpts}); err != nil {
		t.Fatalf("create col: %v", err)
	}
	col, err := mgr.OpenCollection("dict_eval_2155")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}
	ctx := context.Background()
	const (
		numParts    = 8
		rowsPerPart = 3000
	)
	pad := string(bytes.Repeat([]byte("x"), 72))
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			ids[i] = []byte(fmt.Sprintf("r-%02d-%05d", p, i))
			// High cardinality transformed key + ~120B URL so each part dict is ~360 KiB
			// (first parts fit inside maxPinBytes = 1 MiB at 4 MiB budget) while total
			// Phase-1 output (> 6 MiB) forces disk spill past pressureWatermark = 3 MiB.
			ref := fmt.Sprintf("https://h-%02d-%05d.example.com/%s/p%d", p, i, pad, p)
			docs[i] = []byte(fmt.Sprintf(`{"Referer":%q,"Flag":%d}`, ref, i&1))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("insert part %d: %v", p, err)
		}
	}
	if _, err := col.ColumnStoreCompact(ctx, collections.ColumnStoreCompactOptions{
		TargetMergedPartRows: rowsPerPart,
	}); err != nil {
		t.Fatalf("compact: %v", err)
	}

	refKey := Call("REGEXP_REPLACE", Field("Referer"), Lit(StringValue(`^https?://(?:www\.)?([^/]+)/.*$`)), Lit(StringValue(`\1`)))
	plan := QueryPlan{
		Filter: Neq(Field("Referer"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "k", Expr: refKey}},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "mn", Op: AggMin, Expr: Field("Referer")},
				{Name: "mx", Op: AggMax, Expr: Field("Referer")},
			},
		},
		OrderBy: []OrderBySpec{{Field: "k", Desc: false}},
		Limit:   50,
	}

	// Verify headroom helper and registerDictRefCharged admission boundary:
	// at 4 MiB budget (pin cap = 1 MiB, total cutoff = 2 MiB), a 512 KiB dict
	// is admitted when curMem leaves room under 2 MiB, and declined when curMem
	// pushes total accounted memory into (2 MiB, 4 MiB).
	if got := dictRefMaxMem(4 << 20); got != 2<<20 {
		t.Fatalf("dictRefMaxMem(4MiB)=%d want %d", got, 2<<20)
	}
	if got := dictRefMaxMem(0); got != 0 {
		t.Fatalf("dictRefMaxMem(0)=%d want 0", got)
	}
	{
		reg := newRadixDictRefRegistry((4 << 20) / 4)
		arenaA := make([]byte, 256<<10)
		offsA := []uint32{0, uint32(len(arenaA))}
		arenaB := make([]byte, 256<<10)
		offsB := []uint32{0, uint32(len(arenaB))}
		var cur, peak atomic.Int64
		cur.Store((2 << 20) - int64(len(arenaA)) - int64(len(offsA))*4 - 16*int64(unsafe.Sizeof(radixDictRef{})))
		if _, ok := registerDictRefCharged(reg, arenaA, offsA, dictRefMaxMem(4<<20), &cur, &peak); !ok {
			t.Fatalf("expected dictA fitting within pin cap and <=2 MiB cutoff to be admitted")
		}
		if _, ok := registerDictRefCharged(reg, arenaB, offsB, dictRefMaxMem(4<<20), &cur, &peak); ok {
			t.Fatalf("expected dictB pushing curMem into (2 MiB, 4 MiB) to be declined")
		}
	}

	const budget = 4 << 20

	// 1. Forced-inline baseline under the exact same 4 MiB tight budget.
	radixDictRefForceDisable.Store(true)
	inlineCP, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, MaxMemoryBytes: budget})
	if err != nil {
		radixDictRefForceDisable.Store(false)
		t.Fatalf("compile inline: %v", err)
	}
	inlineRes, err := inlineCP.Execute(ctx)
	radixDictRefForceDisable.Store(false)
	if err != nil {
		t.Fatalf("exec inline (budget=%d): %v", budget, err)
	}
	if len(inlineRes.Rows) != 50 {
		t.Fatalf("inline rows=%d want 50", len(inlineRes.Rows))
	}

	// 2. dictRef-enabled execution under the same 4 MiB budget: must not hit
	// ErrMemoryLimitExceeded, must spill to disk, and spill reader must consume
	// at least one dictRef record with exact parity vs forced-inline.
	var lastStats dictEvalSpillTelemetry
	var gotStats atomic.Bool
	prevHooks := dictEvalSpillHooks.Swap(&dictEvalSpillTestHooks{
		onComplete: func(stats dictEvalSpillTelemetry) {
			lastStats = stats
			gotStats.Store(true)
		},
	})
	defer dictEvalSpillHooks.Store(prevHooks)

	refCP, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, MaxMemoryBytes: budget})
	if err != nil {
		t.Fatalf("compile dictRef: %v", err)
	}
	refRes, err := refCP.Execute(ctx)
	if err != nil {
		t.Fatalf("exec dictRef (budget=%d): %v", budget, err)
	}
	if !gotStats.Load() || lastStats.spilledChunks <= 0 {
		t.Fatalf("expected disk spill under 4 MiB budget, gotStats=%v spilledChunks=%d spilledBytes=%d",
			gotStats.Load(), lastStats.spilledChunks, lastStats.spilledBytes)
	}
	if lastStats.spilledDictRefReads <= 0 {
		t.Fatalf("expected spill reader to consume >=1 dictRef record, got %d", lastStats.spilledDictRefReads)
	}
	if len(refRes.Rows) != len(inlineRes.Rows) {
		t.Fatalf("row count mismatch dictRef=%d inline=%d", len(refRes.Rows), len(inlineRes.Rows))
	}
	for i := range inlineRes.Rows {
		for j := range inlineRes.Rows[i].Values {
			gv, wv := refRes.Rows[i].Values[j], inlineRes.Rows[i].Values[j]
			if gv.Kind != wv.Kind {
				t.Fatalf("row %d col %d kind %v != %v", i, j, gv.Kind, wv.Kind)
			}
			if gv.Kind == KindInt64 && gv.I64 != wv.I64 {
				t.Fatalf("row %d col %d int %d != %d", i, j, gv.I64, wv.I64)
			}
			if gv.Kind == KindString && !bytes.Equal(gv.Bytes, wv.Bytes) {
				t.Fatalf("row %d col %d str %q != %q", i, j, string(gv.Bytes), string(wv.Bytes))
			}
		}
	}

	// 3. Large non-LIMIT result set under the same tight budget: dictRef path
	// must match forced-inline (never failing solely due to pinned dicts).
	largePlan := plan
	largePlan.Limit = 0
	radixDictRefForceDisable.Store(true)
	largeInlineCP, err := Compile(col, mgr, largePlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, MaxMemoryBytes: budget})
	if err != nil {
		radixDictRefForceDisable.Store(false)
		t.Fatalf("compile large inline: %v", err)
	}
	largeInlineRes, inlineErr := largeInlineCP.Execute(ctx)
	radixDictRefForceDisable.Store(false)

	largeRefCP, err := Compile(col, mgr, largePlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, MaxMemoryBytes: budget})
	if err != nil {
		t.Fatalf("compile large dictRef: %v", err)
	}
	largeRefRes, refErr := largeRefCP.Execute(ctx)
	if (inlineErr == nil) != (refErr == nil) {
		t.Fatalf("large non-LIMIT budget parity mismatch: inlineErr=%v refErr=%v", inlineErr, refErr)
	}
	if inlineErr == nil && len(largeRefRes.Rows) != len(largeInlineRes.Rows) {
		t.Fatalf("large non-LIMIT row count mismatch dictRef=%d inline=%d", len(largeRefRes.Rows), len(largeInlineRes.Rows))
	}
}

func BenchmarkQ28DictEval_Extract(b *testing.B) {
	m := compileAnchoredPrefixCaptureRegexp(`^https?://(?:www\.)?([^/]+)/.*$`, []byte("${1}"))
	if m == nil {
		b.Fatal("compile failed")
	}
	urls := make([][]byte, 1024)
	for i := range urls {
		if i%3 == 0 {
			urls[i] = []byte(fmt.Sprintf("https://www.host-%04d.example.com/dir/sub/page-%d?a=1&b=2&c=345678901234567890", i%128, i))
		} else {
			urls[i] = []byte(fmt.Sprintf("http://site-%04d.example.org/p/%d/article/long-slug-for-tail-scanning-1234567890", i%128, i))
		}
	}
	b.Run("ExtractNoNewlineRange", func(b *testing.B) {
		var sink int
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			s, e, ok := m.ExtractNoNewlineRange(urls[i&1023])
			if ok {
				sink += e - s
			}
		}
		_ = sink
	})
	b.Run("ExtractRange", func(b *testing.B) {
		var sink int
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			s, e, ok := m.ExtractRange(urls[i&1023])
			if ok {
				sink += e - s
			}
		}
		_ = sink
	})
}

func BenchmarkQ28DictEval_CountCodes(b *testing.B) {
	const n = 65536
	const dictLen = 4096
	lut := make([]uint8, dictLen)
	for i := range lut {
		lut[i] = 1
	}
	lut[0] = 0
	keyCol := &collections.ProjectedColumnSlice{}
	counts := make([]int64, dictLen)

	runHeavy := make([]uint32, n)
	for i := range runHeavy {
		if (i/8)%3 == 0 {
			runHeavy[i] = 0
		} else {
			runHeavy[i] = uint32((i / 4) % dictLen)
		}
	}
	randomCodes := make([]uint32, n)
	x := uint32(0x12345678)
	for i := range randomCodes {
		x ^= x << 13
		x ^= x >> 17
		x ^= x << 5
		randomCodes[i] = x % dictLen
	}

	b.Run("RunHeavy_U32", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			countDictKeyPartCodes(runHeavy, keyCol, n, nil, false, nil, lut, false, counts, nil)
		}
	})
	b.Run("Random_U32", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			countDictKeyPartCodes(randomCodes, keyCol, n, nil, false, nil, lut, false, counts, nil)
		}
	})
}

func BenchmarkQ28DictEval_EndToEnd(b *testing.B) {
	mgr, col, cleanup := openDictEvalOptTestCollection(b, 8, 8192)
	defer cleanup()
	ctx := context.Background()
	refKey := Call("REGEXP_REPLACE", Field("Referer"), Lit(StringValue(`^https?://(?:www\.)?([^/]+)/.*$`)), Lit(StringValue(`\1`)))
	lenExpr := Call("LENGTH", Field("Referer"))
	plan := QueryPlan{
		Filter: Neq(Field("Referer"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "k", Expr: refKey}},
			Aggs: []AggSpec{
				{Name: "l", Op: AggAvg, Expr: lenExpr},
				{Name: "c", Op: AggCountStar},
				{Name: "m", Op: AggMin, Expr: Field("Referer")},
			},
		},
		Having:  Gt(Field("c"), Lit(Int64Value(10))),
		OrderBy: []OrderBySpec{{Field: "l", Desc: true}, {Field: "k", Desc: false}},
		Limit:   25,
	}
	cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4})
	if err != nil {
		b.Fatalf("compile: %v", err)
	}
	// Warm block cache.
	if _, err := cp.Execute(ctx); err != nil {
		b.Fatalf("warmup: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cp.Execute(ctx)
		if err != nil || len(res.Rows) == 0 {
			b.Fatalf("exec: rows=%d err=%v", len(res.Rows), err)
		}
	}
}
