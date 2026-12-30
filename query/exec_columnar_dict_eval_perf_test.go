package query

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	"github.com/zeebo/xxh3"
	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestFastBytesEqualSameLen_ExhaustiveLengths(t *testing.T) {
	for n := 0; n <= 96; n++ {
		a := make([]byte, n)
		b := make([]byte, n)
		for i := 0; i < n; i++ {
			a[i] = byte((i*31 + 7) & 0xff)
			b[i] = a[i]
		}
		if !fastBytesEqualSameLen(a, b) {
			t.Fatalf("len=%d: equal slices reported not equal", n)
		}
		for diffPos := 0; diffPos < n; diffPos++ {
			b[diffPos] ^= 0x01
			if fastBytesEqualSameLen(a, b) {
				t.Fatalf("len=%d diffPos=%d: unequal slices reported equal", n, diffPos)
			}
			b[diffPos] ^= 0x01
		}
	}
}

func TestIsAllASCIIBytes32AndDictRuneCountBytes_UTF8Parity(t *testing.T) {
	cases := []string{
		"",
		"a",
		"hello world",
		"https://www.example.com/path/to/resource?foo=bar&baz=1234567890",
		"café",
		"cafe\u0301",
		"https://пример.рф/путь/к/странице",
		"https://例え.jp/テスト/🚀/αβγ",
		"\x80",
		"\xff\xfe\xfd",
		"0123456789abcdef0123456789abcdef🚀",
		"0123456789abcdef0123456789abcde\x80",
		string(bytes.Repeat([]byte("a"), 129)),
		string(bytes.Repeat([]byte("a"), 128)) + "é",
	}
	for _, s := range cases {
		b := []byte(s)
		wantASCII := isASCIIBytes(b)
		if got := isAllASCIIBytes32(b); got != wantASCII {
			t.Fatalf("isAllASCIIBytes32(%q) = %v, want %v", s, got, wantASCII)
		}
		wantRunes := utf8.RuneCount(b)
		if got := dictRuneCountBytes(b); got != wantRunes {
			t.Fatalf("dictRuneCountBytes(%q) = %d, want %d", s, got, wantRunes)
		}
		if got := dictRuneCountString(s); got != wantRunes {
			t.Fatalf("dictRuneCountString(%q) = %d, want %d", s, got, wantRunes)
		}
	}

	// Test every non-ASCII byte position across 0..72 bytes.
	for n := 1; n <= 72; n++ {
		buf := bytes.Repeat([]byte("x"), n)
		if !isAllASCIIBytes32(buf) || dictRuneCountBytes(buf) != n {
			t.Fatalf("pure ASCII len=%d failed", n)
		}
		for pos := 0; pos < n; pos++ {
			buf[pos] = 0xc3
			if isAllASCIIBytes32(buf) {
				t.Fatalf("len=%d pos=%d: expected non-ASCII", n, pos)
			}
			want := utf8.RuneCount(buf)
			if got := dictRuneCountBytes(buf); got != want {
				t.Fatalf("len=%d pos=%d: dictRuneCountBytes=%d want %d", n, pos, got, want)
			}
			buf[pos] = 'x'
		}
	}
}

func TestPairHashSet_FlatLayoutGrowToAndNoDupGrow(t *testing.T) {
	s := newPairHashSet(64)
	want := make(map[[2]int64]struct{})
	for i := 0; i < 44; i++ {
		k, v := int64(i), int64(i*7+3)
		h := pairHash(k, v)
		if !s.insertWithHash(k, v, h) {
			t.Fatalf("expected insert for (%d,%d)", k, v)
		}
		want[[2]int64{k, v}] = struct{}{}
	}
	beforeCap := len(s.tags)
	// Re-inserting existing keys at the load limit must NOT grow the table.
	for i := 0; i < 44; i++ {
		k, v := int64(i), int64(i*7+3)
		if s.insertWithHash(k, v, pairHash(k, v)) {
			t.Fatalf("duplicate (%d,%d) reported inserted", k, v)
		}
	}
	if len(s.tags) != beforeCap {
		t.Fatalf("duplicate insert grew table: %d -> %d", beforeCap, len(s.tags))
	}

	// Explicit pre-sizing via growTo must preserve all items and support further inserts.
	s.growTo(pairHashCapForItems(500))
	if len(s.tags) < 512 {
		t.Fatalf("growTo(500 items) cap=%d want >= 512", len(s.tags))
	}
	for i := 0; i < 500; i++ {
		k, v := int64(i%37), int64(i*13-5)
		h := pairHash(k, v)
		ins := s.insertWithHash(k, v, h)
		_, existed := want[[2]int64{k, v}]
		if ins == existed {
			t.Fatalf("(%d,%d): inserted=%v existed=%v", k, v, ins, existed)
		}
		want[[2]int64{k, v}] = struct{}{}
	}
	if s.len() != len(want) {
		t.Fatalf("len=%d want %d", s.len(), len(want))
	}
	seen := make(map[[2]int64]struct{}, s.len())
	for _, kv := range s.pairs {
		seen[[2]int64{kv.k, kv.v}] = struct{}{}
	}
	if len(seen) != len(want) {
		t.Fatalf("iterated count=%d want %d", len(seen), len(want))
	}
	for k := range want {
		if _, ok := seen[k]; !ok {
			t.Fatalf("missing pair %v after growTo", k)
		}
	}
}

func TestBytesKeyTypedGroupTable_NoDupGrowAndShortKeyParity(t *testing.T) {
	tbl := newBytesKeyTypedGroupTable(64, 1)
	keys := make([][]byte, 44)
	for i := 0; i < 44; i++ {
		// Cover lengths from 0..43 bytes including UTF-8.
		if i == 0 {
			keys[i] = []byte{}
		} else {
			keys[i] = []byte(fmt.Sprintf("%0*d", i, i))
		}
		idx, inserted, fits := tbl.findOrInsertBytes(keys[i], xxh3.Hash(keys[i]))
		if !fits || !inserted || idx != i {
			t.Fatalf("insert %d: idx=%d inserted=%v fits=%v", i, idx, inserted, fits)
		}
	}
	beforeCap := len(tbl.tags)
	for i, k := range keys {
		idx, inserted, fits := tbl.findOrInsertBytes(k, xxh3.Hash(k))
		if !fits || inserted || idx != i {
			t.Fatalf("lookup %d: idx=%d inserted=%v fits=%v", i, idx, inserted, fits)
		}
	}
	if len(tbl.tags) != beforeCap {
		t.Fatalf("duplicate lookup grew bytesKeyTypedGroupTable: %d -> %d", beforeCap, len(tbl.tags))
	}
}

func mustNewTestArenaGroupTable(tb testing.TB, keyCount int, aggSpecs []compiledAggSpec) *arenaGroupTable {
	tb.Helper()
	tbl, err := newArenaGroupTable(keyCount, aggSpecs, NullSemanticsSQL, &ByteArena{}, &ValueArena{}, 0, nil)
	if err != nil {
		tb.Fatalf("newArenaGroupTable: %v", err)
	}
	return tbl
}

func TestArenaGroupTable_FindOrCreateGroupWithHash_Parity(t *testing.T) {
	tbl := mustNewTestArenaGroupTable(t, 1, []compiledAggSpec{{op: AggCountStar}})

	// Test string keys of lengths 0..64, UTF-8, NULL/Missing equivalence, and Int64/Float64 equivalence.
	strKeys := []string{
		"",
		"a",
		"ab",
		"abc",
		"abcd",
		"abcdefgh",
		"abcdefgh12345678",
		"0123456789abcdef0123456789abcdef",
		"0123456789abcdef0123456789abcdef_longer_key_value",
		"https://пример.рф/путь",
		"🚀",
	}
	wantIdx := make(map[string]int, len(strKeys))
	for _, s := range strKeys {
		k := []Value{StringBytesValue([]byte(s))}
		idx, err := tbl.findOrCreateGroup(k)
		if err != nil {
			t.Fatalf("findOrCreateGroup(%q): %v", s, err)
		}
		wantIdx[s] = idx
	}
	// Verify every lookup hits the exact same entryIdx.
	for _, s := range strKeys {
		k := []Value{StringBytesValue([]byte(s))}
		idx, err := tbl.findOrCreateGroup(k)
		if err != nil {
			t.Fatalf("repeat findOrCreateGroup(%q): %v", s, err)
		}
		if idx != wantIdx[s] {
			t.Fatalf("repeat %q: idx=%d want %d", s, idx, wantIdx[s])
		}
	}
	// Int64(42) and Float64(42.0) must map to the same group.
	idxI, err := tbl.findOrCreateGroup([]Value{Int64Value(42)})
	if err != nil {
		t.Fatalf("int64(42): %v", err)
	}
	idxF, err := tbl.findOrCreateGroup([]Value{Float64Value(42.0)})
	if err != nil {
		t.Fatalf("float64(42.0): %v", err)
	}
	if idxI != idxF {
		t.Fatalf("Int64(42) idx=%d != Float64(42.0) idx=%d", idxI, idxF)
	}
	// Null and Missing must map to the same group.
	idxN, err := tbl.findOrCreateGroup([]Value{NullValue()})
	if err != nil {
		t.Fatalf("null: %v", err)
	}
	idxM, err := tbl.findOrCreateGroup([]Value{MissingValue()})
	if err != nil {
		t.Fatalf("missing: %v", err)
	}
	if idxN != idxM {
		t.Fatalf("Null idx=%d != Missing idx=%d", idxN, idxM)
	}
}

func TestAccumulateGlobalAndSameDictColPart_UTF8AndNullParity(t *testing.T) {
	ctx := context.Background()
	dictStrings := []string{
		"https://www.example.com/a",
		"https://пример.рф/путь/к/странице",
		"https://例え.jp/🚀",
		"plain-no-scheme",
		"",
	}
	var arena []byte
	offsets := make([]uint32, 0, len(dictStrings)+1)
	dictBytes := make([][]byte, len(dictStrings))
	for i, s := range dictStrings {
		offsets = append(offsets, uint32(len(arena)))
		arena = append(arena, s...)
		dictBytes[i] = arena[offsets[i]:len(arena)]
	}
	offsets = append(offsets, uint32(len(arena)))

	const rows = 500
	codes := make([]int64, rows)
	valid := make([]bool, rows)
	var wantNonNull, wantRuneSum int64
	wantMin := int64(math.MaxInt64)
	wantMax := int64(math.MinInt64)
	for r := 0; r < rows; r++ {
		if r%11 == 0 {
			valid[r] = false
			codes[r] = 0
			continue
		}
		valid[r] = true
		c := r % len(dictStrings)
		codes[r] = int64(c)
		rl := int64(utf8.RuneCountInString(dictStrings[c]))
		wantNonNull++
		wantRuneSum += rl
		if rl < wantMin {
			wantMin = rl
		}
		if rl > wantMax {
			wantMax = rl
		}
	}

	batch := &collections.ProjectedColumnBatch{
		Rows: rows,
		Columns: []collections.ProjectedColumnSlice{
			{
				Kind:        collections.ProjectedColumnString,
				DictBytes:   dictBytes,
				DictArena:   arena,
				DictOffsets: offsets,
				DictCodes:   codes,
				Valid:       valid,
			},
		},
	}

	plan := columnarDictEvalPlan{
		keyKind: dictEvalKeyGlobal,
		aggs: []dictEvalAggSpec{
			{kind: dictEvalAggCountStar, op: AggCountStar},
			{kind: dictEvalAggLength, op: AggSum, colSlot: 0},
			{kind: dictEvalAggLength, op: AggAvg, colSlot: 0},
			{kind: dictEvalAggLength, op: AggMin, colSlot: 0},
			{kind: dictEvalAggLength, op: AggMax, colSlot: 0},
			{kind: dictEvalAggLength, op: AggCount, colSlot: 0},
		},
		hasLenAgg: true,
	}
	aggSpecs := []compiledAggSpec{
		{op: AggCountStar},
		{op: AggSum},
		{op: AggAvg},
		{op: AggMin},
		{op: AggMax},
		{op: AggCount},
	}
	tbl := mustNewTestArenaGroupTable(t, 0, aggSpecs)
	ok, err := accumulateGlobalDictLenPart(ctx, batch, plan, false, nil, tbl)
	if err != nil || !ok {
		t.Fatalf("accumulateGlobalDictLenPart: ok=%v err=%v", ok, err)
	}
	if len(tbl.entries) != 1 {
		t.Fatalf("entries=%d want 1", len(tbl.entries))
	}
	if tbl.aggs[0].count != rows {
		t.Fatalf("count*=%d want %d", tbl.aggs[0].count, rows)
	}
	if tbl.aggs[1].sumInt() != wantRuneSum {
		t.Fatalf("sum=%d want %d", tbl.aggs[1].sumInt(), wantRuneSum)
	}
	wantAvg := float64(wantRuneSum) / float64(wantNonNull)
	gotAvg := tbl.finalizeAgg(&tbl.aggs[2]).F64
	if math.Abs(gotAvg-wantAvg) > 1e-9 || tbl.aggs[2].count != wantNonNull {
		t.Fatalf("avg=(%v/%d) want (%v/%d)", gotAvg, tbl.aggs[2].count, wantAvg, wantNonNull)
	}
	gotMin := tbl.finalizeAgg(&tbl.aggs[3]).I64
	gotMax := tbl.finalizeAgg(&tbl.aggs[4]).I64
	if gotMin != wantMin || gotMax != wantMax {
		t.Fatalf("min/max=(%d,%d) want (%d,%d)", gotMin, gotMax, wantMin, wantMax)
	}
	if tbl.aggs[5].count != wantNonNull {
		t.Fatalf("count(len)=%d want %d", tbl.aggs[5].count, wantNonNull)
	}
}

func makeBenchDictURLBatch(rows, dictSize int, withUTF8 bool) *collections.ProjectedColumnBatch {
	var arena []byte
	offsets := make([]uint32, 0, dictSize+1)
	dictBytes := make([][]byte, dictSize)
	for i := 0; i < dictSize; i++ {
		offsets = append(offsets, uint32(len(arena)))
		var s string
		if withUTF8 && i%16 == 0 {
			s = fmt.Sprintf("https://www.host-%d.пример.рф/path/item/%d?q=val%d", i%64, i, i%97)
		} else {
			s = fmt.Sprintf("https://www.host-%d.example.com/path/item/%d?q=val%d", i%64, i, i%97)
		}
		arena = append(arena, s...)
		dictBytes[i] = arena[offsets[i]:len(arena)]
	}
	offsets = append(offsets, uint32(len(arena)))
	codes := make([]int64, rows)
	for r := 0; r < rows; r++ {
		codes[r] = int64((r * 2654435761) % dictSize)
	}
	return &collections.ProjectedColumnBatch{
		Rows: rows,
		Columns: []collections.ProjectedColumnSlice{
			{
				Kind:        collections.ProjectedColumnString,
				DictBytes:   dictBytes,
				DictArena:   arena,
				DictOffsets: offsets,
				DictCodes:   codes,
			},
		},
	}
}

func BenchmarkAccumulateSameDictColPart(b *testing.B) {
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		withUTF8 bool
	}{
		{name: "PureASCII", withUTF8: false},
		{name: "MixedUTF8", withUTF8: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			batch := makeBenchDictURLBatch(65536, 4096, tc.withUTF8)
			plan := columnarDictEvalPlan{
				keyKind:     dictEvalKeyRegexpReplace,
				keySlot:     0,
				keyExpr:     &CompiledExpr{fastAnchoredCapture: testURLHostCapture},
				sameColOnly: true,
				hasLenAgg:   true,
				aggs: []dictEvalAggSpec{
					{kind: dictEvalAggLength, op: AggAvg, colSlot: 0},
					{kind: dictEvalAggCountStar, op: AggCountStar},
					{kind: dictEvalAggSameDictField, op: AggMin, colSlot: 0},
				},
			}
			aggSpecs := []compiledAggSpec{
				{op: AggAvg},
				{op: AggCountStar},
				{op: AggMin},
			}
			scratch := &ExecutorScratch{GroupKeys: make([]Value, 1)}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tbl := mustNewTestArenaGroupTable(b, 1, aggSpecs)
				ok, err := accumulateSameDictColPart(ctx, batch, plan, false, nil, tbl, scratch)
				if err != nil || !ok {
					b.Fatalf("ok=%v err=%v", ok, err)
				}
			}
		})
	}
}

func BenchmarkAccumulateGlobalDictLenPart(b *testing.B) {
	ctx := context.Background()
	batch := makeBenchDictURLBatch(65536, 4096, false)
	plan := columnarDictEvalPlan{
		keyKind:   dictEvalKeyGlobal,
		hasLenAgg: true,
		aggs: []dictEvalAggSpec{
			{kind: dictEvalAggLength, op: AggAvg, colSlot: 0},
			{kind: dictEvalAggCountStar, op: AggCountStar},
		},
	}
	aggSpecs := []compiledAggSpec{{op: AggAvg}, {op: AggCountStar}}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tbl := mustNewTestArenaGroupTable(b, 0, aggSpecs)
		ok, err := accumulateGlobalDictLenPart(ctx, batch, plan, false, nil, tbl)
		if err != nil || !ok {
			b.Fatalf("ok=%v err=%v", ok, err)
		}
	}
}

func BenchmarkPairHashSetMergePreSized(b *testing.B) {
	const workers = 4
	const pairsPerWorker = 8192
	workerSets := make([]*pairHashSet, workers)
	for w := 0; w < workers; w++ {
		s := newPairHashSet(64)
		for i := 0; i < pairsPerWorker; i++ {
			k := int64((i*31 + w*7) % 1024)
			v := int64(i*131 + w*17)
			s.insertWithHash(k, v, pairHash(k, v))
		}
		workerSets[w] = s
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		total := 0
		for _, ws := range workerSets {
			total += ws.len()
		}
		merged := newPairHashSet(pairHashCapForItems(total))
		for _, ws := range workerSets {
			for _, kv := range ws.pairs {
				merged.insertWithHash(kv.k, kv.v, pairHash(kv.k, kv.v))
			}
		}
		if merged.len() == 0 {
			b.Fatal("empty")
		}
	}
}

func BenchmarkBytesKeyTypedGroupTableFindOrInsertBytes(b *testing.B) {
	const numKeys = 2048
	const lookups = 32768
	keys := make([][]byte, numKeys)
	hashes := make([]uint64, numKeys)
	for i := 0; i < numKeys; i++ {
		keys[i] = []byte(fmt.Sprintf("host-%04d.com", i))
		hashes[i] = xxh3.Hash(keys[i])
	}
	order := make([]int, lookups)
	for i := 0; i < lookups; i++ {
		order[i] = (i * 2654435761) % numKeys
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tbl := newBytesKeyTypedGroupTable(64, 1)
		for _, idx := range order {
			_, _, fits := tbl.findOrInsertBytes(keys[idx], hashes[idx])
			if !fits {
				b.Fatal("overflow")
			}
		}
	}
}

func BenchmarkArenaGroupTableFindOrCreateGroupWithHash(b *testing.B) {
	const numKeys = 2048
	const lookups = 32768
	keys := make([][]Value, numKeys)
	hashes := make([]uint64, numKeys)
	for i := 0; i < numKeys; i++ {
		v := StringBytesValue([]byte(fmt.Sprintf("host-%04d.example", i)))
		keys[i] = []Value{v}
		hashes[i] = HashValue(v)
	}
	order := make([]int, lookups)
	for i := 0; i < lookups; i++ {
		order[i] = (i * 2654435761) % numKeys
	}
	aggSpecs := []compiledAggSpec{{op: AggCountStar}}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tbl := mustNewTestArenaGroupTable(b, 1, aggSpecs)
		for _, idx := range order {
			if _, err := tbl.findOrCreateGroupWithHash(hashes[idx], keys[idx]); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func TestAccumulateDictEval_RaceParity(t *testing.T) {
	ctx := context.Background()
	batch := makeBenchDictURLBatch(2048, 256, true)
	plan := columnarDictEvalPlan{
		keyKind:     dictEvalKeyRegexpReplace,
		keySlot:     0,
		keyExpr:     &CompiledExpr{fastAnchoredCapture: testURLHostCapture},
		sameColOnly: true,
		hasLenAgg:   true,
		aggs: []dictEvalAggSpec{
			{kind: dictEvalAggLength, op: AggAvg, colSlot: 0},
			{kind: dictEvalAggCountStar, op: AggCountStar},
			{kind: dictEvalAggSameDictField, op: AggMin, colSlot: 0},
		},
	}
	aggSpecs := []compiledAggSpec{{op: AggAvg}, {op: AggCountStar}, {op: AggMin}}

	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tbl, err := newArenaGroupTable(1, aggSpecs, NullSemanticsSQL, &ByteArena{}, &ValueArena{}, 0, nil)
			if err != nil {
				errs <- err
				return
			}
			scratch := &ExecutorScratch{GroupKeys: make([]Value, 1)}
			ok, err := accumulateSameDictColPart(ctx, batch, plan, false, nil, tbl, scratch)
			if err != nil {
				errs <- err
				return
			}
			if !ok {
				errs <- fmt.Errorf("expected ok=true")
				return
			}
			if len(tbl.entries) != 64 {
				errs <- fmt.Errorf("entries=%d want 64", len(tbl.entries))
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestDictRuneCountBytes_MalformedUTF8Parity(t *testing.T) {
	check := func(b []byte) {
		t.Helper()
		want := utf8.RuneCount(b)
		if got := dictRuneCountBytes(b); got != want {
			t.Fatalf("dictRuneCountBytes(%x) = %d, want %d", b, got, want)
		}
		if got := dictRuneCountString(string(b)); got != want {
			t.Fatalf("dictRuneCountString(%x) = %d, want %d", b, got, want)
		}
	}

	// Exhaustive boundary sequences: valid extremes, overlongs, surrogates, >U+10FFFF, truncations.
	cases := [][]byte{
		{},
		// Valid 2/3/4-byte boundary code points.
		{0xC2, 0x80},             // U+0080
		{0xDF, 0xBF},             // U+07FF
		{0xE0, 0xA0, 0x80},       // U+0800
		{0xED, 0x9F, 0xBF},       // U+D7FF
		{0xEE, 0x80, 0x80},       // U+E000
		{0xEF, 0xBF, 0xBF},       // U+FFFF
		{0xF0, 0x90, 0x80, 0x80}, // U+10000
		{0xF4, 0x8F, 0xBF, 0xBF}, // U+10FFFF
		// Overlong 2-byte (C0/C1).
		{0xC0, 0x80},
		{0xC0, 0xAF},
		{0xC1, 0x80},
		{0xC1, 0xBF},
		// Overlong 2-byte embedded in an 8-byte 2-byte SWAR block at each slot 0, 2, 4, 6.
		{0xC0, 0x80, 0xD0, 0xB0, 0xD0, 0xB1, 0xD0, 0xB2},
		{0xD0, 0xB0, 0xC1, 0xBF, 0xD0, 0xB1, 0xD0, 0xB2},
		{0xD0, 0xB0, 0xD0, 0xB1, 0xC0, 0xBF, 0xD0, 0xB2},
		{0xD0, 0xB0, 0xD0, 0xB1, 0xD0, 0xB2, 0xC1, 0x80},
		// Overlong 3-byte (E0 80..9F 80).
		{0xE0, 0x80, 0x80},
		{0xE0, 0x9F, 0xBF},
		// UTF-16 surrogates (ED A0..BF 80..BF).
		{0xED, 0xA0, 0x80},
		{0xED, 0xAD, 0xBF},
		{0xED, 0xAE, 0x80},
		{0xED, 0xBF, 0xBF},
		// Overlong 4-byte (F0 80..8F 80 80).
		{0xF0, 0x80, 0x80, 0x80},
		{0xF0, 0x8F, 0xBF, 0xBF},
		// Above U+10FFFF (F4 90..BF, F5..FF).
		{0xF4, 0x90, 0x80, 0x80},
		{0xF4, 0xBF, 0xBF, 0xBF},
		{0xF5, 0x80, 0x80, 0x80},
		{0xF8, 0x88, 0x80, 0x80, 0x80},
		{0xFE},
		{0xFF},
		// Truncated sequences.
		{0xC2},
		{0xE0},
		{0xE0, 0xA0},
		{0xE2, 0x82},
		{0xF0},
		{0xF0, 0x90},
		{0xF0, 0x90, 0x80},
		{0xF4, 0x8F, 0xBF},
		// Bare continuation bytes.
		{0x80},
		{0xBF},
		{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80},
		// Valid Cyrillic followed by invalid byte followed by valid Cyrillic/ASCII.
		append(append([]byte("приветмир"), 0xED, 0xA0, 0x80), []byte("покаworld12345678")...),
		append(append([]byte("https://пример.рф/"), 0xC1, 0x80), []byte("/путь/к/странице")...),
	}

	prefixes := [][]byte{
		nil,
		[]byte("a"),
		[]byte("https://"),
		[]byte("https://пример.рф/путь/"),
		bytes.Repeat([]byte("a"), 31),
		bytes.Repeat([]byte("a"), 32),
		bytes.Repeat([]byte("б"), 9), // 18 bytes Cyrillic
	}
	suffixes := [][]byte{
		nil,
		[]byte("z"),
		[]byte("мир"),
		[]byte("日本語🚀"),
		bytes.Repeat([]byte("x"), 16),
	}
	for _, tc := range cases {
		check(tc)
		for _, pfx := range prefixes {
			for _, sfx := range suffixes {
				buf := make([]byte, 0, len(pfx)+len(tc)+len(sfx))
				buf = append(buf, pfx...)
				buf = append(buf, tc...)
				buf = append(buf, sfx...)
				check(buf)
			}
		}
	}

	// Exhaustive 2-byte combinations for every lead byte 0x80..0xFF and key second bytes.
	secondBytes := []byte{0x00, 0x7F, 0x80, 0x8F, 0x90, 0x9F, 0xA0, 0xBF, 0xC0, 0xFF}
	for b0 := 0x80; b0 <= 0xFF; b0++ {
		for _, b1 := range secondBytes {
			check([]byte{byte(b0), b1})
			check([]byte{byte(b0), b1, 0x80})
			check([]byte{byte(b0), b1, 0x80, 0x80})
		}
	}

	// Deterministic fuzz across 10,000 random valid/malformed UTF-8 mixtures.
	rng := rand.New(rand.NewSource(3636))
	chunks := [][]byte{
		[]byte("a"),
		[]byte("https://www.example.com/"),
		[]byte("пример"),
		[]byte("кириллица"),
		[]byte("日本語"),
		[]byte("🚀"),
		[]byte("café"),
		{0x80},
		{0xC0, 0x80},
		{0xC1, 0xBF},
		{0xC2},
		{0xE0, 0x90, 0x80},
		{0xED, 0xA0, 0x80},
		{0xF0, 0x80, 0x80, 0x80},
		{0xF4, 0x90, 0x80, 0x80},
		{0xFF},
	}
	var fuzzBuf []byte
	for i := 0; i < 10000; i++ {
		fuzzBuf = fuzzBuf[:0]
		parts := rng.Intn(16)
		for j := 0; j < parts; j++ {
			if rng.Intn(4) == 0 {
				fuzzBuf = append(fuzzBuf, byte(rng.Intn(256)))
			} else {
				fuzzBuf = append(fuzzBuf, chunks[rng.Intn(len(chunks))]...)
			}
		}
		check(fuzzBuf)
	}
}

func TestFastBytesCompareAndSameDictMinMaxParity(t *testing.T) {
	samples := [][]byte{
		{},
		{0},
		{0, 0},
		[]byte("a"),
		[]byte("a\x00"),
		[]byte("a\x00b"),
		[]byte("ab"),
		[]byte("abcdefgh"),
		[]byte("abcdefgh\x00"),
		[]byte("abcdefgi"),
		[]byte("http://a/"),
		[]byte("http://example.com/a"),
		[]byte("https://example.com/a"),
		[]byte("https://example.com/b"),
		[]byte("https://www.example.com/a"),
		[]byte("https://пример.рф/путь"),
	}
	for _, a := range samples {
		pa := bePrefix8(a)
		for _, b := range samples {
			pb := bePrefix8(b)
			want := bytes.Compare(a, b)
			if pa < pb && want >= 0 {
				t.Fatalf("bePrefix8(%q)=%x < bePrefix8(%q)=%x but bytes.Compare=%d", a, pa, b, pb, want)
			}
			if pa > pb && want <= 0 {
				t.Fatalf("bePrefix8(%q)=%x > bePrefix8(%q)=%x but bytes.Compare=%d", a, pa, b, pb, want)
			}
			if got := fastBytesCompare(a, b); (got < 0) != (want < 0) || (got > 0) != (want > 0) {
				t.Fatalf("fastBytesCompare(%q, %q) = %d, want %d", a, b, got, want)
			}
			if pa == pb {
				if got := compareBytesAfterPrefix8(a, b); (got < 0) != (want < 0) || (got > 0) != (want > 0) {
					t.Fatalf("compareBytesAfterPrefix8(%q, %q) = %d, want %d", a, b, got, want)
				}
			}
		}
	}

	// Verify sameDictLocalGroupTable across lengths 0..48 and >4096 groups (pre-sizing & grow).
	local := acquireSameDictLocalGroupTable(4096, 1, true)
	defer releaseSameDictLocalGroupTable(local)
	const nKeys = 5000
	keys := make([][]byte, nKeys)
	hashes := make([]uint64, nKeys)
	for i := 0; i < nKeys; i++ {
		if i < 48 {
			keys[i] = bytes.Repeat([]byte{byte('a' + (i % 26))}, i)
		} else {
			keys[i] = []byte(fmt.Sprintf("host-%05d.example.org", i))
		}
		hashes[i] = xxh3.Hash(keys[i])
		gi, fits, err := local.findOrInsertBytes(keys[i], hashes[i], nil)
		if err != nil || !fits || gi != i {
			t.Fatalf("insert %d: gi=%d fits=%v err=%v", i, gi, fits, err)
		}
	}
	for i := 0; i < nKeys; i++ {
		gi, fits, err := local.findOrInsertBytes(keys[i], hashes[i], nil)
		if err != nil || !fits || gi != i {
			t.Fatalf("lookup %d: gi=%d fits=%v err=%v", i, gi, fits, err)
		}
		if !bytes.Equal(local.keyBytes(gi), keys[i]) {
			t.Fatalf("keyBytes(%d)=%q want %q", gi, local.keyBytes(gi), keys[i])
		}
	}
}

func makeInt64KeyDictLenBatch(rows, numGroups, dictSize int, sortedKeys, nullableKeys, withUTF8 bool) *collections.ProjectedColumnBatch {
	var arena []byte
	offsets := make([]uint32, 0, dictSize+1)
	dictBytes := make([][]byte, dictSize)
	for i := 0; i < dictSize; i++ {
		offsets = append(offsets, uint32(len(arena)))
		var s string
		if withUTF8 && i%8 == 0 {
			s = fmt.Sprintf("https://пример.рф/раздел/%d/страница/%d", i%32, i)
		} else {
			s = fmt.Sprintf("https://example.com/section/%d/page/%d?x=%d", i%32, i, i%101)
		}
		arena = append(arena, s...)
		dictBytes[i] = arena[offsets[i]:len(arena)]
	}
	offsets = append(offsets, uint32(len(arena)))

	keys := make([]int64, rows)
	codes := make([]int64, rows)
	var valid []bool
	if nullableKeys {
		valid = make([]bool, rows)
	}
	for r := 0; r < rows; r++ {
		if sortedKeys {
			keys[r] = int64((r * numGroups) / rows)
		} else {
			keys[r] = int64((r * 2654435761) % numGroups)
		}
		codes[r] = int64((r * 1315423911) % dictSize)
		if nullableKeys {
			valid[r] = r%17 != 0
		}
	}
	return &collections.ProjectedColumnBatch{
		Rows: rows,
		Columns: []collections.ProjectedColumnSlice{
			{
				Kind:   collections.ProjectedColumnInt64,
				Int64s: keys,
				Valid:  valid,
			},
			{
				Kind:        collections.ProjectedColumnString,
				DictBytes:   dictBytes,
				DictArena:   arena,
				DictOffsets: offsets,
				DictCodes:   codes,
			},
		},
	}
}

func TestAccumulateInt64KeyDictLenPart_RunLengthCacheParity(t *testing.T) {
	ctx := context.Background()
	for _, sorted := range []bool{true, false} {
		for _, filtered := range []bool{false, true} {
			for _, nullable := range []bool{false, true} {
				name := fmt.Sprintf("sorted=%v_filtered=%v_nullable=%v", sorted, filtered, nullable)
				t.Run(name, func(t *testing.T) {
					batch := makeInt64KeyDictLenBatch(4096, 32, 256, sorted, nullable, true)
					var matched []int
					if filtered {
						for r := 0; r < batch.Rows; r++ {
							if r%3 != 0 {
								matched = append(matched, r)
							}
						}
					}

					// Ground truth row-by-row.
					type refAgg struct {
						sum int64
						cnt int64
					}
					want := make(map[int64]*refAgg)
					var wantNull refAgg
					var hasNull bool
					visitRow := func(r int) {
						rl := int64(utf8.RuneCount(batch.Columns[1].DictBytes[batch.Columns[1].DictCodes[r]]))
						if nullable && !batch.Columns[0].Valid[r] {
							hasNull = true
							wantNull.sum += rl
							wantNull.cnt++
							return
						}
						k := batch.Columns[0].Int64s[r]
						st := want[k]
						if st == nil {
							st = &refAgg{}
							want[k] = st
						}
						st.sum += rl
						st.cnt++
					}
					if filtered {
						for _, r := range matched {
							visitRow(r)
						}
					} else {
						for r := 0; r < batch.Rows; r++ {
							visitRow(r)
						}
					}

					// Test specialized AVG(length(URL)), COUNT(*) path (and general path when nullable=true).
					plan := columnarDictEvalPlan{
						keyKind:   dictEvalKeyField,
						keySlot:   0,
						hasLenAgg: true,
						aggs: []dictEvalAggSpec{
							{kind: dictEvalAggLength, op: AggAvg, colSlot: 1},
							{kind: dictEvalAggCountStar, op: AggCountStar},
						},
					}
					aggSpecs := []compiledAggSpec{{op: AggAvg}, {op: AggCountStar}}
					tbl := mustNewTestArenaGroupTable(t, 1, aggSpecs)
					scratch := &ExecutorScratch{GroupKeys: make([]Value, 1)}
					ok, err := accumulateInt64KeyDictLenPart(ctx, batch, plan, filtered, matched, tbl, scratch)
					if err != nil || !ok {
						t.Fatalf("accumulateInt64KeyDictLenPart: ok=%v err=%v", ok, err)
					}

					wantGroups := len(want)
					if hasNull {
						wantGroups++
					}
					if len(tbl.entries) != wantGroups {
						t.Fatalf("groups=%d want %d", len(tbl.entries), wantGroups)
					}
					for i := range tbl.entries {
						kv := tbl.entries[i].keys[0]
						gotAvg := tbl.finalizeAgg(&tbl.aggs[i*2]).F64
						gotCnt := tbl.aggs[i*2+1].count
						if kv.Kind == KindNull {
							if !hasNull || gotCnt != wantNull.cnt {
								t.Fatalf("null group cnt=%d want %d", gotCnt, wantNull.cnt)
							}
							wantAvg := float64(wantNull.sum) / float64(wantNull.cnt)
							if math.Abs(gotAvg-wantAvg) > 1e-9 {
								t.Fatalf("null group avg=%v want %v", gotAvg, wantAvg)
							}
							continue
						}
						st := want[kv.I64]
						if st == nil || gotCnt != st.cnt {
							t.Fatalf("key %d: cnt=%d want %+v", kv.I64, gotCnt, st)
						}
						wantAvg := float64(st.sum) / float64(st.cnt)
						if math.Abs(gotAvg-wantAvg) > 1e-9 {
							t.Fatalf("key %d: avg=%v want %v", kv.I64, gotAvg, wantAvg)
						}
					}
				})
			}
		}
	}
}

func TestGlobalStringCountDistinct_PartitionedMultiPartRaceAndParity(t *testing.T) {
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
				{"name": "Tag", "path": "Tag", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "Phrase", "path": "Phrase", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "cd_parts", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("cd_parts")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	const parts = 12
	const rowsPerPart = 400
	wantAll := make(map[string]struct{})
	wantFiltered := make(map[string]struct{})
	var delIDs [][]byte
	delSet := make(map[string]bool)
	type rowRec struct {
		id     string
		tag    int64
		phrase *string
	}
	var allRows []rowRec

	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			idx := p*rowsPerPart + i
			idStr := fmt.Sprintf("r-%06d", idx)
			ids[i] = []byte(idStr)
			if idx%23 == 0 {
				delIDs = append(delIDs, []byte(idStr))
				delSet[idStr] = true
			}
			tag := int64(idx % 5)
			rec := map[string]any{"Tag": tag}
			var phPtr *string
			if idx%19 == 0 {
				rec["Phrase"] = nil
			} else {
				var s string
				switch idx % 7 {
				case 0:
					s = ""
				case 1:
					s = fmt.Sprintf("пример-%d", idx%500)
				case 2:
					s = fmt.Sprintf("unique-p%d-i%d", p, i%180)
				default:
					s = fmt.Sprintf("shared-phrase-%04d", (idx*37)%1100)
				}
				rec["Phrase"] = s
				phPtr = &s
			}
			allRows = append(allRows, rowRec{id: idStr, tag: tag, phrase: phPtr})
			b, err := json.Marshal(rec)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			docs[i] = b
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}
	for _, id := range delIDs {
		if _, err := col.DeleteDocument(id); err != nil {
			t.Fatalf("DeleteDocument: %v", err)
		}
	}
	for _, r := range allRows {
		if delSet[r.id] || r.phrase == nil {
			continue
		}
		wantAll[*r.phrase] = struct{}{}
		if r.tag >= 2 {
			wantFiltered[*r.phrase] = struct{}{}
		}
	}

	plans := []struct {
		name string
		plan QueryPlan
		want int64
	}{
		{
			name: "unfiltered",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("Phrase")}}},
			},
			want: int64(len(wantAll)),
		},
		{
			name: "filtered",
			plan: QueryPlan{
				Filter:  Gte(Field("Tag"), Lit(Int64Value(2))),
				GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("Phrase")}}},
			},
			want: int64(len(wantFiltered)),
		},
	}

	for _, tc := range plans {
		for _, workers := range []int{1, 2, 4, 8} {
			t.Run(fmt.Sprintf("%s_w%d", tc.name, workers), func(t *testing.T) {
				cp, err := Compile(col, mgr, tc.plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: workers})
				if err != nil {
					t.Fatalf("compile: %v", err)
				}
				// Execute twice to exercise buffer pooling across queries.
				for iter := 0; iter < 2; iter++ {
					res, err := cp.Execute(ctx)
					if err != nil {
						t.Fatalf("exec iter %d: %v", iter, err)
					}
					if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != tc.want {
						t.Fatalf("iter %d: got %+v want %d", iter, res.Rows, tc.want)
					}
				}
			})
		}
	}
}

func TestGlobalStringCountDistinct_LowCardManyPartsBoundedMemory(t *testing.T) {
	// 1. Direct unit test for distinctPartBuf.compactInPlace (small <=64, large >64
	// with scratch accounting, and tight-budget zero-alloc fallback).
	for _, tc := range []struct {
		name      string
		nUnique   int
		maxMem    int64
		wantAlloc bool
	}{
		{name: "small_zero_alloc", nUnique: 12, maxMem: 1 << 20, wantAlloc: false},
		{name: "large_accounted_scratch", nUnique: 120, maxMem: 1 << 20, wantAlloc: true},
		{name: "large_tight_budget_zero_alloc_fallback", nUnique: 120, maxMem: 64, wantAlloc: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var pb distinctPartBuf
			var comp partBufCompactor
			var curMem, peakMem atomic.Int64
			want := make(map[string]struct{}, tc.nUnique)
			for rep := 0; rep < 5; rep++ {
				for i := 0; i < tc.nUnique; i++ {
					s := fmt.Sprintf("partbuf-item-%04d-пример-%d", i, i%7)
					b := []byte(s)
					want[s] = struct{}{}
					pb.hashes = append(pb.hashes, xxh3.Hash(b))
					pb.lens = append(pb.lens, uint32(len(b)))
					pb.arena = append(pb.arena, b...)
				}
			}
			pb.compactInPlace(&comp, tc.maxMem, &curMem, &peakMem)
			if tc.wantAlloc {
				if comp.accounted <= 0 || comp.accounted != comp.approxBytes() || curMem.Load() != comp.accounted || peakMem.Load() < comp.accounted {
					t.Fatalf("scratch accounting mismatch: accounted=%d approx=%d cur=%d peak=%d",
						comp.accounted, comp.approxBytes(), curMem.Load(), peakMem.Load())
				}
			} else {
				if comp.accounted != 0 || comp.approxBytes() != 0 || curMem.Load() != 0 || peakMem.Load() != 0 {
					t.Fatalf("expected zero-alloc compaction: accounted=%d approx=%d cur=%d peak=%d",
						comp.accounted, comp.approxBytes(), curMem.Load(), peakMem.Load())
				}
			}
			comp.release(&curMem)
			if curMem.Load() != 0 || comp.accounted != 0 {
				t.Fatalf("after comp.release: cur=%d accounted=%d want 0", curMem.Load(), comp.accounted)
			}
			if len(pb.hashes) != tc.nUnique || len(pb.lens) != tc.nUnique {
				t.Fatalf("after compactInPlace len=%d want %d", len(pb.hashes), tc.nUnique)
			}
			got := make(map[string]struct{}, len(pb.hashes))
			off := 0
			for i, l := range pb.lens {
				s := string(pb.arena[off : off+int(l)])
				off += int(l)
				if pb.hashes[i] != xxh3.Hash([]byte(s)) {
					t.Fatalf("hash mismatch at %d for %q", i, s)
				}
				got[s] = struct{}{}
			}
			if off != len(pb.arena) || len(got) != len(want) {
				t.Fatalf("arenaOff=%d arenaLen=%d gotUnique=%d want=%d", off, len(pb.arena), len(got), len(want))
			}
			for s := range want {
				if _, ok := got[s]; !ok {
					t.Fatalf("missing %q after compactInPlace", s)
				}
			}
		})
	}

	// 2. End-to-end: 30 parts repeating the same 16 ~128-byte strings (total raw
	// per-part copies > 60 KiB, distinct set ~2 KiB) must succeed under tight
	// MaxMemoryBytes (16 KiB) with Phase 1 in-place compaction.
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
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "cd_lowcard_parts", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("cd_lowcard_parts")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	const (
		numDistinct = 16
		parts       = 30
		rowsPerPart = 64
	)
	pad := string(bytes.Repeat([]byte("x"), 110))
	distinctVals := make([]string, numDistinct)
	for i := 0; i < numDistinct; i++ {
		distinctVals[i] = fmt.Sprintf("lowcard-%02d-%s", i, pad)
	}
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			ids[i] = []byte(fmt.Sprintf("lc-%03d-%03d", p, i))
			docs[i] = []byte(fmt.Sprintf(`{"Phrase":%q}`, distinctVals[i%numDistinct]))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("Phrase")}},
		},
	}
	for _, workers := range []int{1, 4} {
		const budget int64 = 24 * 1024 // < 60 KiB uncompacted per-part copies across 30 parts
		t.Run(fmt.Sprintf("lowcard_budget_w%d", workers), func(t *testing.T) {
			cp, err := Compile(col, mgr, plan, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        workers,
				MaxMemoryBytes: budget,
			})
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			res, err := cp.Execute(ctx)
			if err != nil {
				t.Fatalf("exec w=%d budget=%d: %v", workers, budget, err)
			}
			if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != numDistinct {
				t.Fatalf("got %+v want %d", res.Rows, numDistinct)
			}
			if res.Stats.MemoryBytesUsed > budget {
				t.Fatalf("MemoryBytesUsed=%d exceeds budget=%d", res.Stats.MemoryBytesUsed, budget)
			}
		})
	}
}

func BenchmarkDictRuneCountBytes(b *testing.B) {
	cases := []struct {
		name string
		data []byte
	}{
		{name: "PureASCII", data: []byte("https://www.example.com/path/to/some/resource?utm_source=abc&utm_medium=def&id=123456")},
		{name: "CyrillicURL", data: []byte("https://пример.рф/каталог/раздел/подраздел/страница-товара-12345?запрос=поиск")},
		{name: "CyrillicText", data: []byte("Быстрый подсчёт символов в строках на русском языке для аналитических запросов")},
		{name: "MixedCJKAndEmoji", data: []byte("https://例え.jp/テスト/検索/🚀/αβγδε/пример/page?q=123")},
	}
	for _, tc := range cases {
		b.Run("dictRuneCountBytes/"+tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(tc.data)))
			var sink int
			for i := 0; i < b.N; i++ {
				sink += dictRuneCountBytes(tc.data)
			}
			_ = sink
		})
		b.Run("utf8.RuneCount/"+tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(tc.data)))
			var sink int
			for i := 0; i < b.N; i++ {
				sink += utf8.RuneCount(tc.data)
			}
			_ = sink
		})
	}
}

func BenchmarkAccumulateInt64KeyDictLenPart(b *testing.B) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		sorted bool
	}{
		{name: "SortedClustered", sorted: true},
		{name: "RandomKeys", sorted: false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			batch := makeInt64KeyDictLenBatch(65536, 1024, 4096, tc.sorted, false, true)
			plan := columnarDictEvalPlan{
				keyKind:   dictEvalKeyField,
				keySlot:   0,
				hasLenAgg: true,
				aggs: []dictEvalAggSpec{
					{kind: dictEvalAggLength, op: AggAvg, colSlot: 1},
					{kind: dictEvalAggCountStar, op: AggCountStar},
				},
			}
			aggSpecs := []compiledAggSpec{{op: AggAvg}, {op: AggCountStar}}
			scratch := &ExecutorScratch{GroupKeys: make([]Value, 1)}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tbl := mustNewTestArenaGroupTable(b, 1, aggSpecs)
				ok, err := accumulateInt64KeyDictLenPart(ctx, batch, plan, false, nil, tbl, scratch)
				if err != nil || !ok {
					b.Fatalf("ok=%v err=%v", ok, err)
				}
			}
		})
	}
}

func BenchmarkGlobalStringCountDistinct(b *testing.B) {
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
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		b.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "hits_cd_bench", Options: colOpts}); err != nil {
		b.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("hits_cd_bench")
	if err != nil {
		b.Fatalf("open col: %v", err)
	}

	const parts = 8
	const rowsPerPart = 4096
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			idx := p*rowsPerPart + i
			ids[i] = []byte(fmt.Sprintf("id-%06d", idx))
			var sp string
			if i%3 == 0 {
				sp = ""
			} else if i%5 == 0 {
				sp = fmt.Sprintf("пример-поиска-%d", (p*1000+i)%6000)
			} else {
				sp = fmt.Sprintf("search-phrase-%06d", (idx*2654435761)%16000)
			}
			docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q}`, sp))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}},
		},
	}
	cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4})
	if err != nil {
		b.Fatalf("compile: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cp.Execute(ctx)
		if err != nil {
			b.Fatalf("exec: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 == 0 {
			b.Fatalf("unexpected rows: %+v", res.Rows)
		}
	}
}
