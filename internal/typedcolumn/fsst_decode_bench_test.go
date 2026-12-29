package typedcolumn

import (
	"bytes"
	"fmt"
	"math"
	"math/rand"
	"testing"
)

func fsstWordBuildURLs(n int) ([][]byte, int64) {
	urls := make([][]byte, n)
	var total int64
	hosts := []string{
		"www.google.com",
		"news.ycombinator.com",
		"yandex.ru",
		"en.wikipedia.org",
		"github.com",
		"market.yandex.ru",
		"mail.ru",
		"vk.com",
	}
	paths := []string{
		"/search?q=treedb+clickbench+query+",
		"/catalog/electronics/laptops/item-",
		"/wiki/Column-oriented_DBMS?oldid=",
		"/tree-db/treedb/issues/",
		"/watch?v=dQw4w9WgXcQ&list=PL",
		"/products/reviews/page-",
	}
	for i := range urls {
		s := fmt.Sprintf("https://%s%s%d&hl=en&utm_source=organic&client=safari&page=%d&ref=%04x",
			hosts[i%len(hosts)], paths[i%len(paths)], i%997, i%37, i*2654435761&0xffff)
		urls[i] = []byte(s)
		total += int64(len(s))
	}
	return urls, total
}

func fsstWordBuildTitles(n int) ([][]byte, int64) {
	titles := make([][]byte, n)
	var total int64
	templates := []string{
		"Новости дня — Главные события в Москве и мире | Раздел %d — выпуск %d",
		"ClickBench Analytical Benchmark Results — Query %d Latency & Throughput (%d cores)",
		"Интернет-магазин электроники: купить ноутбук модель X%d со скидкой %d%%",
		"日本語ニュースとテクノロジー記事 — 特集 %d ページ %d",
		"PostgreSQL vs ClickHouse vs TreeDB — Columnar Storage Deep Dive #%d (part %d)",
		"Погода в Санкт-Петербурге на неделю — прогноз %d°C, влажность %d%%",
	}
	for i := range titles {
		s := fmt.Sprintf(templates[i%len(templates)], i%503, i%97)
		titles[i] = []byte(s)
		total += int64(len(s))
	}
	return titles, total
}

func fsstWordBuildReferers(n int) ([][]byte, int64) {
	refs := make([][]byte, n)
	var total int64
	for i := range refs {
		switch i % 5 {
		case 0:
			refs[i] = nil
		case 1:
			refs[i] = []byte(fmt.Sprintf("https://yandex.ru/yandsearch?text=clickbench+%d&lr=%d&clid=1955453", i%401, 213+(i%20)))
		case 2:
			refs[i] = []byte(fmt.Sprintf("https://www.google.com/url?sa=t&rct=j&q=treedb+%d&source=web&cd=%d", i%313, i%10))
		case 3:
			refs[i] = []byte(fmt.Sprintf("http://rambler.ru/search?query=analytics+%d&page=%d", i%251, i%15))
		default:
			refs[i] = []byte(fmt.Sprintf("https://mail.yandex.ru/neo2/#message/%d%06d", i%89, i))
		}
		total += int64(len(refs[i]))
	}
	return refs, total
}

func fsstWordBuildHighEntropyURLs(n int) ([][]byte, int64) {
	rng := rand.New(rand.NewSource(193201))
	domains := []string{
		"shop.example-cdn.net", "blog.analytics-hub.org", "cdn2.news-portal.ru",
		"api.metrics-cloud.io", "forum.dev-community.com", "static.media-grid.co",
		"docs.storage-engine.dev", "events.clickstream.xyz",
	}
	words := []string{
		"search", "article", "product", "category", "thread", "comment", "session",
		"profile", "checkout", "review", "filter", "archive", "mobile", "desktop",
		"promo", "campaign", "referrer", "landing", "details", "summary",
	}
	out := make([][]byte, n)
	var total int64
	for i := range out {
		d := domains[rng.Intn(len(domains))]
		w1 := words[rng.Intn(len(words))]
		w2 := words[rng.Intn(len(words))]
		w3 := words[rng.Intn(len(words))]
		tok := rng.Uint64()
		s := fmt.Sprintf("https://%s/%s/%s/%s-%x?sid=%08x&q=%s+%d&t=%d",
			d, w1, w2, w3, tok&0xffffffff, uint32(tok>>32), words[rng.Intn(len(words))], rng.Intn(99999), 1700000000+rng.Intn(9999999))
		out[i] = []byte(s)
		total += int64(len(s))
	}
	return out, total
}

func fsstWordEncodeBatch(samples [][]byte) (FSSTTable, [][]byte) {
	tbl := TrainFSST(samples)
	ix := tbl.BuildIndex()
	encoded := make([][]byte, len(samples))
	for i, s := range samples {
		encoded[i] = tbl.EncodeInto(&ix, nil, s)
	}
	return tbl, encoded
}

func fsstWordReferenceDecode(t *FSSTTable, dst, src []byte, maxBytes int) ([]byte, error) {
	if maxBytes < 0 {
		return nil, fmt.Errorf("negative")
	}
	if len(src) == 0 {
		return dst, nil
	}
	if maxBytes == 0 {
		return nil, fmt.Errorf("budget")
	}
	startLen := len(dst)
	for i := 0; i < len(src); {
		code := src[i]
		i++
		if code == FSSTEscape {
			if i >= len(src) {
				return nil, fmt.Errorf("truncated escape")
			}
			if len(dst)-startLen >= maxBytes {
				return nil, fmt.Errorf("budget")
			}
			dst = append(dst, src[i])
			i++
			continue
		}
		if code >= t.Count {
			return nil, fmt.Errorf("code out of range")
		}
		l := int(t.Lens[code])
		if l == 0 || l > 8 {
			return nil, fmt.Errorf("invalid len")
		}
		if maxBytes-(len(dst)-startLen) < l {
			return nil, fmt.Errorf("budget")
		}
		dst = append(dst, t.Symbols[code][:l]...)
	}
	return dst, nil
}

func TestFSSTWordDecodeIntoBounded_AllSymbolLengthsAndTrailingGarbage(t *testing.T) {
	// Populate symbols of every length 1..8 and intentionally fill unused
	// trailing bytes Symbols[c][l:8] with 0xAA to prove trailing bytes never
	// leak into the returned slice.
	var tbl FSSTTable
	tbl.Count = 8
	for l := 1; l <= 8; l++ {
		idx := l - 1
		tbl.Lens[idx] = uint8(l)
		for b := 0; b < 8; b++ {
			if b < l {
				tbl.Symbols[idx][b] = byte('a' + idx*3 + b)
			} else {
				tbl.Symbols[idx][b] = 0xAA
			}
		}
	}

	// Single symbol, pairs, triples, and mixed with escapes.
	var cases [][]byte
	for c := 0; c < 8; c++ {
		cases = append(cases, []byte{byte(c)})
		cases = append(cases, []byte{byte(c), FSSTEscape, 0xFF})
		cases = append(cases, []byte{FSSTEscape, 0x00, byte(c)})
		for c2 := 0; c2 < 8; c2++ {
			cases = append(cases, []byte{byte(c), byte(c2)})
		}
	}
	cases = append(cases,
		[]byte{},
		[]byte{FSSTEscape, 0x00},
		[]byte{FSSTEscape, 0xFF, FSSTEscape, 0xFE, FSSTEscape, 0x01},
		[]byte{0, 1, 2, 3, 4, 5, 6, 7, 7, 6, 5, 4, 3, 2, 1, 0},
		[]byte{7, 7, 7, 7, 7, 7, 7, 7, 7, 7}, // 8x expansion (10 -> 80 bytes)
	)

	for ci, src := range cases {
		want, err := fsstWordReferenceDecode(&tbl, nil, src, math.MaxInt)
		if err != nil {
			t.Fatalf("case[%d] reference decode error: %v", ci, err)
		}

		// 1. Nil dst with DecodeInto (maxBytes == math.MaxInt).
		got, err := tbl.DecodeInto(nil, src)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("case[%d] DecodeInto(nil): got=(%x,%v) want=%x", ci, got, err, want)
		}

		// 2. Exact decodedLen budget.
		gotExact, err := tbl.DecodeIntoBounded(nil, src, len(want))
		if err != nil || !bytes.Equal(gotExact, want) {
			t.Fatalf("case[%d] DecodeIntoBounded(exact=%d): got=(%x,%v) want=%x", ci, len(want), gotExact, err, want)
		}

		// 3. Budget == decodedLen - 1 must fail closed when len(want) > 0.
		if len(want) > 0 {
			if _, err := tbl.DecodeIntoBounded(nil, src, len(want)-1); err == nil {
				t.Fatalf("case[%d] expected budget overflow for maxBytes=%d (want len=%d)", ci, len(want)-1, len(want))
			}
		}

		// 4. Exact-capacity preallocated dst (cap == len(want)), testing
		// tail handling without over-writing past cap or reallocating.
		if len(want) > 0 {
			exactCap := make([]byte, 0, len(want))
			gotCap, err := tbl.DecodeIntoBounded(exactCap, src, len(want))
			if err != nil || !bytes.Equal(gotCap, want) {
				t.Fatalf("case[%d] exactCap(%d): got=(%x,%v) want=%x", ci, len(want), gotCap, err, want)
			}
		}

		// 5. Tight 3-index subslice dst[:prefixLen:prefixLen] with sentinel guard
		// bytes immediately after prefixLen; must never corrupt guard bytes.
		backing := []byte{0x11, 0x22, 0x33, 0x44, 0xDE, 0xAD, 0xBE, 0xEF, 0xCA, 0xFE, 0xBA, 0xBE}
		origGuard := append([]byte(nil), backing[4:]...)
		sub := backing[:4:4]
		gotSub, err := tbl.DecodeIntoBounded(sub, src, len(want))
		if err != nil {
			t.Fatalf("case[%d] tight subslice err: %v", ci, err)
		}
		if !bytes.Equal(gotSub[:4], backing[:4]) || !bytes.Equal(gotSub[4:], want) {
			t.Fatalf("case[%d] tight subslice mismatch: got=%x want=%x+%x", ci, gotSub, backing[:4], want)
		}
		if !bytes.Equal(backing[4:], origGuard) {
			t.Fatalf("case[%d] tight subslice corrupted guard bytes: got=%x want=%x", ci, backing[4:], origGuard)
		}

		// 6. Non-zero prefix with DecodeInto (maxBytes == math.MaxInt) must not
		// overflow startLen + maxBytes.
		prefixed := append([]byte(nil), []byte("PREFIX:")...)
		gotPref, err := tbl.DecodeInto(prefixed, src)
		if err != nil || !bytes.Equal(gotPref[:7], []byte("PREFIX:")) || !bytes.Equal(gotPref[7:], want) {
			t.Fatalf("case[%d] prefixed DecodeInto mismatch: got=(%q,%v)", ci, gotPref, err)
		}
	}
}

func TestFSSTWordDecodeIntoBounded_RealisticDatasetsAndDictArena(t *testing.T) {
	datasets := []struct {
		name string
		fn   func(int) ([][]byte, int64)
	}{
		{"urls", fsstWordBuildURLs},
		{"titles_utf8", fsstWordBuildTitles},
		{"referers", fsstWordBuildReferers},
	}

	for _, ds := range datasets {
		t.Run(ds.name, func(t *testing.T) {
			raw, totalBytes := ds.fn(1024)
			tbl, encoded := fsstWordEncodeBatch(raw)

			// A. Reuse dst[:0] across all entries and compare against raw + DecodeFastInto.
			var dst, fast []byte
			for i, enc := range encoded {
				var err error
				dst, err = tbl.DecodeIntoBounded(dst[:0], enc, len(raw[i]))
				if err != nil {
					t.Fatalf("entry[%d] DecodeIntoBounded: %v", i, err)
				}
				if !bytes.Equal(dst, raw[i]) {
					t.Fatalf("entry[%d] mismatch: got %q want %q", i, dst, raw[i])
				}
				fast, err = tbl.DecodeFastInto(fast[:0], enc)
				if err != nil {
					t.Fatalf("entry[%d] DecodeFastInto: %v", i, err)
				}
				if !bytes.Equal(dst, fast) {
					t.Fatalf("entry[%d] DecodeIntoBounded != DecodeFastInto", i)
				}
				if len(raw[i]) > 0 {
					if _, err := tbl.DecodeIntoBounded(dst[:0], enc, len(raw[i])-1); err == nil {
						t.Fatalf("entry[%d] expected error for maxBytes=%d", i, len(raw[i])-1)
					}
				}
			}

			// B. Mirror DecodeIndexedFSSTDictionaryColumnBlock arena-append pattern:
			// exact totalBytes capacity, appending every entry with remaining budget.
			arena := make([]byte, 0, totalBytes)
			basePtr := &arena[:1][0]
			offsets := make([]int, len(raw)+1)
			for i, enc := range encoded {
				offsets[i] = len(arena)
				if len(enc) > 0 {
					budget := int(totalBytes) - len(arena)
					var err error
					arena, err = tbl.DecodeIntoBounded(arena, enc, budget)
					if err != nil {
						t.Fatalf("arena entry[%d] DecodeIntoBounded: %v", i, err)
					}
				}
			}
			offsets[len(raw)] = len(arena)
			if int64(len(arena)) != totalBytes {
				t.Fatalf("arena len=%d want %d", len(arena), totalBytes)
			}
			if len(arena) > 0 && &arena[0] != basePtr {
				t.Fatalf("arena reallocated unexpectedly during exact-cap dictionary append (cap=%d totalBytes=%d)", cap(arena), totalBytes)
			}
			for i, want := range raw {
				got := arena[offsets[i]:offsets[i+1]]
				if !bytes.Equal(got, want) {
					t.Fatalf("arena entry[%d] mismatch: got %q want %q", i, got, want)
				}
			}
		})
	}
}

func TestFSSTWordDecodeIntoBounded_FailClosedAndEdgeCases(t *testing.T) {
	var tbl FSSTTable
	tbl.Count = 4
	tbl.Lens[0] = 1
	tbl.Symbols[0][0] = 'x'
	tbl.Lens[1] = 8
	copy(tbl.Symbols[1][:], "12345678")
	tbl.Lens[2] = 0 // invalid length 0
	tbl.Lens[3] = 9 // invalid length 9 (> 8)

	// Negative maxBytes (even with empty src).
	if _, err := tbl.DecodeIntoBounded(nil, nil, -1); err == nil {
		t.Fatal("expected error for maxBytes=-1 with nil src")
	}
	if _, err := tbl.DecodeIntoBounded(nil, []byte{0}, -5); err == nil {
		t.Fatal("expected error for maxBytes=-5 with non-empty src")
	}

	// maxBytes == 0 with empty vs non-empty src.
	out, err := tbl.DecodeIntoBounded([]byte("keep"), nil, 0)
	if err != nil || string(out) != "keep" {
		t.Fatalf("empty src maxBytes=0: got=(%q,%v) want=(\"keep\",nil)", out, err)
	}
	if _, err := tbl.DecodeIntoBounded(nil, []byte{0}, 0); err == nil {
		t.Fatal("expected error for maxBytes=0 with non-empty src")
	}
	if _, err := tbl.DecodeIntoBounded(nil, []byte{FSSTEscape}, 0); err == nil {
		t.Fatal("expected error for maxBytes=0 with escape byte")
	}

	// Invalid symbol lengths (l == 0, l == 9) in BOTH fast loop (large budget/cap)
	// and slow/tail loop (tight budget/cap < 8).
	for _, maxB := range []int{math.MaxInt, 64, 7, 1} {
		for _, badCode := range []byte{2, 3} {
			if _, err := tbl.DecodeIntoBounded(nil, []byte{badCode}, maxB); err == nil {
				t.Fatalf("expected invalid len error for code=%d maxBytes=%d", badCode, maxB)
			}
			// Also preceded by a valid symbol so it hits mid-stream.
			if maxB >= 2 {
				if _, err := tbl.DecodeIntoBounded(nil, []byte{0, badCode}, maxB); err == nil {
					t.Fatalf("expected invalid len error for [0,%d] maxBytes=%d", badCode, maxB)
				}
			}
		}
	}

	// Out-of-range codes (code >= count, including count=0 and code=254 when count=254).
	for _, maxB := range []int{math.MaxInt, 64, 4} {
		for _, badCode := range []byte{4, 5, 254} {
			if _, err := tbl.DecodeIntoBounded(nil, []byte{badCode}, maxB); err == nil {
				t.Fatalf("expected out-of-range error for code=%d maxBytes=%d", badCode, maxB)
			}
			if _, err := tbl.DecodeIntoBounded(nil, []byte{0, badCode}, maxB); err == nil {
				t.Fatalf("expected out-of-range error for [0,%d] maxBytes=%d", badCode, maxB)
			}
		}
	}
	var emptyTbl FSSTTable
	if _, err := emptyTbl.DecodeIntoBounded(nil, []byte{0}, 16); err == nil {
		t.Fatal("expected out-of-range error for count=0 code=0")
	}
	var maxTbl FSSTTable
	maxTbl.Count = FSSTMaxSymbols
	for i := 0; i < FSSTMaxSymbols; i++ {
		maxTbl.Lens[i] = 1
		maxTbl.Symbols[i][0] = byte(i)
	}
	// Code 254 is valid, code 255 is escape.
	got254, err := maxTbl.DecodeIntoBounded(nil, []byte{254, FSSTEscape, 255}, 16)
	if err != nil || !bytes.Equal(got254, []byte{254, 255}) {
		t.Fatalf("count=255 code=254+escape: got=(%x,%v) want=[fe ff]", got254, err)
	}

	// Truncated escape in fast loop, slow loop, and at exact budget boundary.
	for _, tc := range []struct {
		src  []byte
		maxB int
	}{
		{[]byte{FSSTEscape}, 64},
		{[]byte{FSSTEscape}, 1},
		{[]byte{0, FSSTEscape}, 64},
		{[]byte{0, FSSTEscape}, 1}, // pos == maxPos, truncated escape still fails closed
		{[]byte{1, FSSTEscape}, 8}, // pos == maxPos == 8, truncated escape fails closed
	} {
		if _, err := tbl.DecodeIntoBounded(nil, tc.src, tc.maxB); err == nil {
			t.Fatalf("expected truncated escape error for src=%x maxBytes=%d", tc.src, tc.maxB)
		}
	}

	// Budget overflow on escape byte (at exact boundary in fast & slow paths).
	if _, err := tbl.DecodeIntoBounded(nil, []byte{0, FSSTEscape, 'z'}, 1); err == nil {
		t.Fatal("expected budget overflow on escape after 1-byte symbol with maxBytes=1")
	}
	if _, err := tbl.DecodeIntoBounded(nil, []byte{1, FSSTEscape, 'z'}, 8); err == nil {
		t.Fatal("expected budget overflow on escape after 8-byte symbol with maxBytes=8")
	}
	// Budget overflow on 8-byte symbol with 7 bytes remaining.
	if _, err := tbl.DecodeIntoBounded(nil, []byte{1}, 7); err == nil {
		t.Fatal("expected budget overflow on 8-byte symbol with maxBytes=7")
	}
	if _, err := tbl.DecodeIntoBounded(nil, []byte{1, 1}, 15); err == nil {
		t.Fatal("expected budget overflow on second 8-byte symbol with maxBytes=15")
	}

	// 4-wide loop boundary checks: invalid length, out-of-range code, and escape
	// at every lane offset (0, 1, 2, 3) with >= 4 bytes remaining and >= 32 bytes slack.
	for lane := 0; lane < 4; lane++ {
		for _, badCode := range []byte{2, 3, 4, 254} {
			src := []byte{0, 0, 0, 0, 0, 0}
			src[lane] = badCode
			if _, err := tbl.DecodeIntoBounded(make([]byte, 0, 128), src, 128); err == nil {
				t.Fatalf("expected error for badCode=%d at 4-wide lane=%d", badCode, lane)
			}
		}
		// Valid escape at each lane offset followed by 4+ symbols so 4-wide resumes.
		escSrc := make([]byte, 0, 12)
		for k := 0; k < lane; k++ {
			escSrc = append(escSrc, 0)
		}
		escSrc = append(escSrc, FSSTEscape, 'Q', 1, 0, 0, 0, 0)
		wantEsc, err := fsstWordReferenceDecode(&tbl, nil, escSrc, 128)
		if err != nil {
			t.Fatalf("reference decode lane=%d: %v", lane, err)
		}
		gotEsc, err := tbl.DecodeIntoBounded(make([]byte, 0, 128), escSrc, 128)
		if err != nil || !bytes.Equal(gotEsc, wantEsc) {
			t.Fatalf("escape at 4-wide lane=%d: got=(%q,%v) want=%q", lane, gotEsc, err, wantEsc)
		}
	}

	// Truncated escape immediately after a 4-wide chunk.
	if _, err := tbl.DecodeIntoBounded(make([]byte, 0, 128), []byte{0, 0, 0, 0, FSSTEscape}, 128); err == nil {
		t.Fatal("expected truncated escape error after 4-wide chunk")
	}

	// 8x expansion exceeding initial 2x estimate: forces tail growth and fast-loop re-entry.
	bigSrc := bytes.Repeat([]byte{1}, 100) // 100 * 8 = 800 bytes > est=200
	gotBig, err := tbl.DecodeIntoBounded([]byte("HDR:"), bigSrc, 800)
	if err != nil {
		t.Fatalf("8x expansion DecodeIntoBounded: %v", err)
	}
	wantBig := append([]byte("HDR:"), bytes.Repeat([]byte("12345678"), 100)...)
	if !bytes.Equal(gotBig, wantBig) {
		t.Fatalf("8x expansion mismatch: len=%d want=%d", len(gotBig), len(wantBig))
	}
	if _, err := tbl.DecodeIntoBounded([]byte("HDR:"), bigSrc, 799); err == nil {
		t.Fatal("expected budget overflow on 8x expansion with maxBytes=799")
	}

	// Tight 3-index subslice must not be corrupted even when DecodeIntoBounded errors.
	guard := []byte{0x01, 0x02, 0x03, 0x04, 0xFE, 0xED, 0xFA, 0xCE, 0x99, 0x88, 0x77, 0x66}
	wantTail := append([]byte(nil), guard[4:]...)
	if _, err := tbl.DecodeIntoBounded(guard[:4:4], []byte{1, 1}, 10); err == nil {
		t.Fatal("expected budget overflow")
	}
	if !bytes.Equal(guard[4:], wantTail) {
		t.Fatalf("error path corrupted 3-index subslice guard bytes: got=%x want=%x", guard[4:], wantTail)
	}
}

func TestFSSTWordDecodeIntoBounded_DoesNotOverwriteBeyondMaxBytes(t *testing.T) {
	var tbl FSSTTable
	tbl.Count = 3
	tbl.Lens[0] = 1
	copy(tbl.Symbols[0][:], "abcdefgh") // trailing bytes 1..7 intentionally non-zero
	tbl.Lens[1] = 5
	copy(tbl.Symbols[1][:], "VWXYZ123")
	tbl.Lens[2] = 4
	copy(tbl.Symbols[2][:], "mnop9999")

	for _, tc := range []struct {
		name     string
		startLen int
		maxBytes int
		src      []byte
		want     string
	}{
		{name: "maxBytes1_len1", startLen: 0, maxBytes: 1, src: []byte{0}, want: "a"},
		{name: "maxBytes5_len5", startLen: 0, maxBytes: 5, src: []byte{1}, want: "VWXYZ"},
		{name: "maxBytes5_prefix10", startLen: 10, maxBytes: 5, src: []byte{0, 2}, want: "amnop"},
		{name: "maxBytes12_crossFastToTail", startLen: 0, maxBytes: 12, src: []byte{1, 2, 0, 0, 0}, want: "VWXYZmnopaaa"},
		{name: "maxBytes12_prefix7", startLen: 7, maxBytes: 12, src: []byte{1, 2, 0, 0, 0}, want: "VWXYZmnopaaa"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backing := make([]byte, 64)
			for i := range backing {
				backing[i] = byte(0xA0 + (i & 0x3F))
			}
			wantPrefix := append([]byte(nil), backing[:tc.startLen]...)
			wantBeyond := append([]byte(nil), backing[tc.startLen+tc.maxBytes:]...)

			got, err := tbl.DecodeIntoBounded(backing[:tc.startLen], tc.src, tc.maxBytes)
			if err != nil {
				t.Fatalf("DecodeIntoBounded: %v", err)
			}
			if !bytes.Equal(got[:tc.startLen], wantPrefix) {
				t.Fatalf("prefix corrupted: got=%x want=%x", got[:tc.startLen], wantPrefix)
			}
			if string(got[tc.startLen:]) != tc.want {
				t.Fatalf("decoded mismatch: got=%q want=%q", got[tc.startLen:], tc.want)
			}
			if !bytes.Equal(backing[tc.startLen+tc.maxBytes:], wantBeyond) {
				t.Fatalf("bytes beyond startLen+maxBytes (%d) were overwritten:\n got=%x\nwant=%x",
					tc.startLen+tc.maxBytes, backing[tc.startLen+tc.maxBytes:], wantBeyond)
			}
		})
	}
}

func TestFSSTWordDecodeIntoBounded_RandomizedParityAndGrowth(t *testing.T) {
	rng := rand.New(rand.NewSource(1932))
	var tbl FSSTTable
	tbl.Count = FSSTMaxSymbols
	for i := 0; i < FSSTMaxSymbols; i++ {
		l := 1 + rng.Intn(8)
		tbl.Lens[i] = uint8(l)
		for b := 0; b < 8; b++ {
			tbl.Symbols[i][b] = byte(rng.Intn(256))
		}
	}
	ix := tbl.BuildIndex()

	for iter := 0; iter < 300; iter++ {
		rawLen := rng.Intn(256)
		raw := make([]byte, rawLen)
		for k := range raw {
			raw[k] = byte(rng.Intn(256))
		}
		enc := tbl.EncodeInto(&ix, nil, raw)

		// Test with various initial capacities (0, 1, 7, 8, rawLen-1, rawLen, rawLen+8)
		// and various prefixes.
		caps := []int{0, 1, 7, 8, rawLen, rawLen + 8}
		if rawLen > 1 {
			caps = append(caps, rawLen-1)
		}
		for _, c := range caps {
			prefixLen := rng.Intn(5)
			buf := make([]byte, prefixLen, prefixLen+c)
			for p := 0; p < prefixLen; p++ {
				buf[p] = byte(0xA0 + p)
			}
			wantPrefix := append([]byte(nil), buf...)
			got, err := tbl.DecodeIntoBounded(buf, enc, rawLen)
			if err != nil {
				t.Fatalf("iter=%d cap=%d err=%v", iter, c, err)
			}
			if !bytes.Equal(got[:prefixLen], wantPrefix) || !bytes.Equal(got[prefixLen:], raw) {
				t.Fatalf("iter=%d cap=%d decode mismatch", iter, c)
			}
		}
	}
}

func TestFSSTWordDecodeIntoBounded_ZeroAllocsOnReuse(t *testing.T) {
	urls, totalBytes := fsstWordBuildURLs(256)
	tbl, encoded := fsstWordEncodeBatch(urls)

	dst := make([]byte, 0, 1024)
	allocsReuse := testing.AllocsPerRun(50, func() {
		for _, enc := range encoded {
			var err error
			dst, err = tbl.DecodeIntoBounded(dst[:0], enc, 1024)
			if err != nil {
				t.Fatal(err)
			}
		}
	})
	if allocsReuse != 0 {
		t.Fatalf("DecodeIntoBounded reuse allocated %.2f allocs/run, want 0", allocsReuse)
	}

	arena := make([]byte, 0, totalBytes)
	allocsArena := testing.AllocsPerRun(50, func() {
		arena = arena[:0]
		for _, enc := range encoded {
			var err error
			arena, err = tbl.DecodeIntoBounded(arena, enc, int(totalBytes)-len(arena))
			if err != nil {
				t.Fatal(err)
			}
		}
	})
	if allocsArena != 0 {
		t.Fatalf("DecodeIntoBounded exact-cap arena append allocated %.2f allocs/run, want 0", allocsArena)
	}
}

func BenchmarkFSSTWordDecodeIntoBounded(b *testing.B) {
	urls, urlBytes := fsstWordBuildURLs(1024)
	urlTbl, urlEnc := fsstWordEncodeBatch(urls)

	titles, titleBytes := fsstWordBuildTitles(1024)
	titleTbl, titleEnc := fsstWordEncodeBatch(titles)

	refs, refBytes := fsstWordBuildReferers(1024)
	refTbl, refEnc := fsstWordEncodeBatch(refs)

	heURLs, heBytes := fsstWordBuildHighEntropyURLs(1024)
	heTbl, heEnc := fsstWordEncodeBatch(heURLs)

	runReuse := func(b *testing.B, tbl *FSSTTable, encoded [][]byte, totalBytes int64) {
		dst := make([]byte, 0, 4096)
		b.SetBytes(totalBytes)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for _, enc := range encoded {
				var err error
				dst, err = tbl.DecodeIntoBounded(dst[:0], enc, 4096)
				if err != nil {
					b.Fatal(err)
				}
			}
		}
	}

	b.Run("URLs_ReuseDst", func(b *testing.B) {
		runReuse(b, &urlTbl, urlEnc, urlBytes)
	})
	b.Run("HighEntropyURLs_ReuseDst", func(b *testing.B) {
		runReuse(b, &heTbl, heEnc, heBytes)
	})
	b.Run("Titles_UTF8_ReuseDst", func(b *testing.B) {
		runReuse(b, &titleTbl, titleEnc, titleBytes)
	})
	b.Run("Referers_ReuseDst", func(b *testing.B) {
		runReuse(b, &refTbl, refEnc, refBytes)
	})
	b.Run("URLs_DictArenaExactCap", func(b *testing.B) {
		arena := make([]byte, 0, urlBytes)
		b.SetBytes(urlBytes)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			arena = arena[:0]
			for _, enc := range urlEnc {
				var err error
				arena, err = urlTbl.DecodeIntoBounded(arena, enc, int(urlBytes)-len(arena))
				if err != nil {
					b.Fatal(err)
				}
			}
		}
	})
	b.Run("URLs_DecodeFastInto_Ref", func(b *testing.B) {
		dst := make([]byte, 0, 4096)
		b.SetBytes(urlBytes)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for _, enc := range urlEnc {
				var err error
				dst, err = urlTbl.DecodeFastInto(dst[:0], enc)
				if err != nil {
					b.Fatal(err)
				}
			}
		}
	})
}
