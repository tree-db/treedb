package typedcolumn

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"testing"
)

func TestFSSTRoundTripAndCompression(t *testing.T) {
	urls := make([][]byte, 2000)
	for i := range urls {
		urls[i] = []byte(fmt.Sprintf("https://www.google.com/search?q=treedb+clickbench+query+%d&hl=en&client=safari&page=%d", i%317, i%19))
	}

	tbl := TrainFSST(urls)
	if tbl.Count == 0 {
		t.Fatal("expected non-empty FSST table")
	}

	// Verify table binary round-trip.
	rawTbl := tbl.MarshalBinary()
	decodedTbl, err := UnmarshalFSSTTable(rawTbl)
	if err != nil {
		t.Fatalf("UnmarshalFSSTTable: %v", err)
	}
	if decodedTbl != tbl {
		t.Fatal("FSST table round-trip mismatch")
	}

	ix := decodedTbl.BuildIndex()
	var encBuf, decBuf, fastBuf []byte
	rawTotal := 0
	encTotal := 0
	for i, s := range urls {
		rawTotal += len(s)
		encBuf = decodedTbl.EncodeInto(&ix, encBuf[:0], s)
		encTotal += len(encBuf)

		decBuf, err = decodedTbl.DecodeInto(decBuf[:0], encBuf)
		if err != nil {
			t.Fatalf("DecodeInto[%d]: %v", i, err)
		}
		if !bytes.Equal(decBuf, s) {
			t.Fatalf("DecodeInto[%d] mismatch: got %q want %q", i, decBuf, s)
		}
		fastBuf, err = decodedTbl.DecodeFastInto(fastBuf[:0], encBuf)
		if err != nil {
			t.Fatalf("DecodeFastInto[%d]: %v", i, err)
		}
		if !bytes.Equal(fastBuf, s) {
			t.Fatalf("DecodeFastInto[%d] mismatch: got %q want %q", i, fastBuf, s)
		}
	}

	ratio := float64(rawTotal) / float64(encTotal)
	if ratio < 2.0 {
		t.Fatalf("expected FSST URL compression ratio >= 2.0x, got %.2fx (raw=%d enc=%d)", ratio, rawTotal, encTotal)
	}
	t.Logf("FSST URL compression: raw=%d enc=%d ratio=%.2fx symbols=%d table_bytes=%d", rawTotal, encTotal, ratio, tbl.Count, len(rawTbl))
}

func TestFSSTEdgeCasesAndCorruptFailClosed(t *testing.T) {
	// Empty input & all-escape binary bytes (including 0xFF).
	var empty FSSTTable
	ix := empty.BuildIndex()
	bin := []byte{0x00, 0xff, 0xfe, 0x01, 0xff, 0xff, 0x7f}
	enc := empty.EncodeInto(&ix, nil, bin)
	dec, err := empty.DecodeInto(nil, enc)
	if err != nil || !bytes.Equal(dec, bin) {
		t.Fatalf("all-escape round-trip failed: err=%v got=%x want=%x", err, dec, bin)
	}
	fast, err := empty.DecodeFastInto(nil, enc)
	if err != nil || !bytes.Equal(fast, bin) {
		t.Fatalf("all-escape fast round-trip failed: err=%v got=%x want=%x", err, fast, bin)
	}

	// Truncated escape fails closed.
	if _, err := empty.DecodeInto(nil, []byte{FSSTEscape}); err == nil {
		t.Fatal("expected error on truncated escape in DecodeInto")
	}
	if _, err := empty.DecodeFastInto(nil, []byte{FSSTEscape}); err == nil {
		t.Fatal("expected error on truncated escape in DecodeFastInto")
	}
	// Out-of-range symbol code fails closed.
	if _, err := empty.DecodeInto(nil, []byte{0}); err == nil {
		t.Fatal("expected error on out-of-range code in DecodeInto")
	}
	if _, err := UnmarshalFSSTTable(nil); err == nil {
		t.Fatal("expected error on empty FSST table bytes")
	}
}

func BenchmarkFSSTDecodeURLs(b *testing.B) {
	urls := make([][]byte, 1024)
	totalBytes := int64(0)
	for i := range urls {
		urls[i] = []byte(fmt.Sprintf("https://www.google.com/search?q=treedb+clickbench+query+%d&hl=en&client=safari&page=%d", i%317, i%19))
		totalBytes += int64(len(urls[i]))
	}
	tbl := TrainFSST(urls)
	ix := tbl.BuildIndex()
	encoded := make([][]byte, len(urls))
	for i, s := range urls {
		encoded[i] = tbl.EncodeInto(&ix, nil, s)
	}

	b.Run("DecodeFastInto", func(b *testing.B) {
		var dst []byte
		b.SetBytes(totalBytes)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for _, enc := range encoded {
				var err error
				dst, err = tbl.DecodeFastInto(dst[:0], enc)
				if err != nil {
					b.Fatal(err)
				}
			}
		}
	})
}

func referenceMatchFSSTSymbol(t *FSSTTable, rem []byte) (uint8, uint8, bool) {
	if t == nil || t.Count == 0 || len(rem) == 0 {
		return 0, 0, false
	}
	bestID := uint8(0)
	bestLen := uint8(0)
	found := false
	for id := 0; id < int(t.Count); id++ {
		l := int(t.Lens[id])
		if l == 0 || l > 8 || l > len(rem) {
			continue
		}
		if !bytes.Equal(rem[:l], t.Symbols[id][:l]) {
			continue
		}
		if !found || l > int(bestLen) {
			bestID = uint8(id)
			bestLen = uint8(l)
			found = true
		}
	}
	return bestID, bestLen, found
}

func referenceFSSTEncodeInto(t *FSSTTable, dst, src []byte) []byte {
	for i := 0; i < len(src); {
		if id, l, ok := referenceMatchFSSTSymbol(t, src[i:]); ok {
			dst = append(dst, id)
			i += int(l)
		} else {
			dst = append(dst, FSSTEscape, src[i])
			i++
		}
	}
	return dst
}

func TestFSSTEncodeBitIdenticalParity(t *testing.T) {
	checkTable := func(t *testing.T, name string, tbl FSSTTable, inputs [][]byte) {
		t.Helper()
		ix := tbl.BuildIndex()
		var gotBuf, wantBuf []byte
		for idx, in := range inputs {
			gotBuf = tbl.EncodeInto(&ix, gotBuf[:0], in)
			wantBuf = referenceFSSTEncodeInto(&tbl, wantBuf[:0], in)
			if !bytes.Equal(gotBuf, wantBuf) {
				t.Fatalf("%s input[%d] (len=%d) EncodeInto mismatch:\n got=%x\nwant=%x", name, idx, len(in), gotBuf, wantBuf)
			}

			// Verify append semantics with a non-empty dst prefix.
			prefix := []byte{0xAA, 0xBB, 0xCC}
			gotPrefixed := tbl.EncodeInto(&ix, append([]byte(nil), prefix...), in)
			wantPrefixed := referenceFSSTEncodeInto(&tbl, append([]byte(nil), prefix...), in)
			if !bytes.Equal(gotPrefixed, wantPrefixed) {
				t.Fatalf("%s input[%d] prefixed EncodeInto mismatch", name, idx)
			}

			// Verify matchFSSTSymbol parity at every offset (including 1..8 byte tails).
			for off := 0; off <= len(in); off++ {
				gid, gl, gok := matchFSSTSymbol(&ix, in[off:])
				wid, wl, wok := referenceMatchFSSTSymbol(&tbl, in[off:])
				if gid != wid || gl != wl || gok != wok {
					t.Fatalf("%s input[%d] off=%d matchFSSTSymbol mismatch: got=(%d,%d,%v) want=(%d,%d,%v)",
						name, idx, off, gid, gl, gok, wid, wl, wok)
				}
			}

			// Verify round-trip decode.
			dec, err := tbl.DecodeInto(nil, gotBuf)
			if err != nil {
				t.Fatalf("%s input[%d] DecodeInto: %v", name, idx, err)
			}
			if !bytes.Equal(dec, in) {
				t.Fatalf("%s input[%d] round-trip mismatch", name, idx)
			}
		}
	}

	// 1. ClickBench-like URLs (trained table) + 0..16 byte slices / tails.
	urls := make([][]byte, 512)
	for i := range urls {
		urls[i] = []byte(fmt.Sprintf("https://www.google.com/search?q=treedb+clickbench+query+%d&hl=en&client=safari&page=%d", i%197, i%23))
	}
	urlTbl := TrainFSST(urls)
	urlInputs := make([][]byte, 0, len(urls)+20)
	urlInputs = append(urlInputs, nil, []byte{})
	for l := 1; l <= 16; l++ {
		urlInputs = append(urlInputs, urls[0][:l])
		urlInputs = append(urlInputs, urls[0][len(urls[0])-l:])
	}
	urlInputs = append(urlInputs, urls...)
	checkTable(t, "clickbench_urls", urlTbl, urlInputs)

	// 2. Overlapping prefixes, duplicate symbols (lowest-id tie-breaking),
	// 1-byte duplicate tie-breaking, and deliberate 2-byte hash collisions.
	var overlapTbl FSSTTable
	addSym := func(s string) {
		id := int(overlapTbl.Count)
		overlapTbl.Lens[id] = uint8(len(s))
		copy(overlapTbl.Symbols[id][:], s)
		overlapTbl.Count++
	}
	// Duplicate 1-byte symbols: ID 0 must win over ID 1.
	addSym("a")
	addSym("a")
	// Overlapping prefixes of lengths 2..8 in unsorted order, plus duplicates.
	addSym("ab")
	addSym("abcdefgh")
	addSym("abc")
	addSym("abcdefg")
	addSym("abcd")
	addSym("abcdef")
	addSym("abcde")
	addSym("abcd") // duplicate of len 4; earlier ID must win
	addSym("abcdefgh")
	addSym("ab")
	// Find two distinct 2-byte prefixes that collide in fsstHash2.
	targetHash := fsstHash2(binary.LittleEndian.Uint16([]byte("ab")))
	collisionsAdded := 0
	for p := uint32(0); p <= 0xFFFF && collisionsAdded < 3; p++ {
		if uint16(p) == binary.LittleEndian.Uint16([]byte("ab")) {
			continue
		}
		if fsstHash2(uint16(p)) == targetHash {
			b := []byte{byte(p), byte(p >> 8), 'X', 'Y', 'Z'}
			addSym(string(b))
			addSym(string(b[:2]))
			collisionsAdded++
		}
	}
	if collisionsAdded == 0 {
		t.Fatal("expected to find at least one 2-byte hash collision")
	}

	overlapInputs := [][]byte{
		nil,
		[]byte("a"),
		[]byte("ab"),
		[]byte("abc"),
		[]byte("abcd"),
		[]byte("abcde"),
		[]byte("abcdef"),
		[]byte("abcdefg"),
		[]byte("abcdefgh"),
		[]byte("abcdefghi"),
		[]byte("abcdefghabcdefghab"),
		[]byte("zzabcdefghzzabcdzzabzza"),
		[]byte("x"),
		[]byte{0xff, 0x00, 'a', 'b', 'c', 0xff},
	}
	for i := 0; i < int(overlapTbl.Count); i++ {
		s := overlapTbl.Symbols[i][:overlapTbl.Lens[i]]
		overlapInputs = append(overlapInputs, append([]byte(nil), s...))
		overlapInputs = append(overlapInputs, append(append([]byte("abcdefgh"), s...), 'a'))
	}
	checkTable(t, "overlapping_and_collisions", overlapTbl, overlapInputs)

	// 3. Random bytes and ASCII with a random 255-symbol table (including 0x00/0xFF).
	rng := rand.New(rand.NewSource(1751))
	var randTbl FSSTTable
	randTbl.Count = FSSTMaxSymbols
	for id := 0; id < FSSTMaxSymbols; id++ {
		l := 1 + rng.Intn(8)
		randTbl.Lens[id] = uint8(l)
		for k := 0; k < l; k++ {
			if id%3 == 0 {
				randTbl.Symbols[id][k] = byte('a' + rng.Intn(6))
			} else {
				randTbl.Symbols[id][k] = byte(rng.Intn(256))
			}
		}
	}
	randInputs := make([][]byte, 0, 200)
	for l := 0; l <= 32; l++ {
		buf := make([]byte, l)
		for k := range buf {
			buf[k] = byte('a' + rng.Intn(6))
		}
		randInputs = append(randInputs, buf)
	}
	for i := 0; i < 100; i++ {
		l := 1 + rng.Intn(128)
		buf := make([]byte, l)
		for k := range buf {
			buf[k] = byte(rng.Intn(256))
		}
		randInputs = append(randInputs, buf)
	}
	checkTable(t, "random_255_symbols", randTbl, randInputs)

	// 4. Empty table.
	checkTable(t, "empty_table", FSSTTable{}, [][]byte{nil, []byte("a"), []byte("1234567"), []byte("12345678"), []byte{0xff, 0x00, 0xfe}})
}

func TestFSSTBuildIndexZeroAllocs(t *testing.T) {
	urls := make([][]byte, 256)
	for i := range urls {
		urls[i] = []byte(fmt.Sprintf("https://www.google.com/search?q=treedb+clickbench+query+%d&hl=en&page=%d", i%97, i%13))
	}
	tbl := TrainFSST(urls)
	var sink FSSTEncodeIndex
	allocs := testing.AllocsPerRun(50, func() {
		sink = tbl.BuildIndex()
	})
	if sink.hCnt[0] == 255 {
		t.Fatal("unreachable")
	}
	if allocs != 0 {
		t.Fatalf("BuildIndex() allocated %.2f allocs/run, want 0", allocs)
	}
}

func BenchmarkFSSTBuildIndex(b *testing.B) {
	urls := make([][]byte, 1024)
	for i := range urls {
		urls[i] = []byte(fmt.Sprintf("https://www.google.com/search?q=treedb+clickbench+query+%d&hl=en&client=safari&page=%d", i%317, i%19))
	}
	tbl := TrainFSST(urls)
	var sink FSSTEncodeIndex
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sink = tbl.BuildIndex()
	}
	if sink.hCnt[0] == 255 {
		b.Fatal("unreachable")
	}
}

func BenchmarkFSSTEncodeInto(b *testing.B) {
	urls := make([][]byte, 1024)
	totalBytes := int64(0)
	for i := range urls {
		urls[i] = []byte(fmt.Sprintf("https://www.google.com/search?q=treedb+clickbench+query+%d&hl=en&client=safari&page=%d", i%317, i%19))
		totalBytes += int64(len(urls[i]))
	}
	tbl := TrainFSST(urls)
	ix := tbl.BuildIndex()
	var dst []byte
	b.SetBytes(totalBytes)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, s := range urls {
			dst = tbl.EncodeInto(&ix, dst[:0], s)
		}
	}
	if len(dst) == 0 {
		b.Fatal("empty output")
	}
}
