package cowbtree

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sort"
	"testing"
)

func refSearchStringBytes(items []mapPair[string, string], key []byte) (int, bool) {
	for i := range items {
		c := bytes.Compare([]byte(items[i].key), key)
		if c == 0 {
			return i, true
		}
		if c > 0 {
			return i, false
		}
	}
	return len(items), false
}

func TestW27_1_SearchStringBytesParity(t *testing.T) {
	keySet := make(map[string]struct{})
	add := func(b []byte) { keySet[string(b)] = struct{}{} }

	// Empty key and lengths 0..24 with multiple byte patterns including high bit & zero bytes.
	base := []byte("0123456789abcdefghijklmn")
	for l := 0; l <= 24; l++ {
		add(base[:l])
	}
	add([]byte{0x00})
	add([]byte{0x00, 0x00, 0x00, 0x00})
	add([]byte{0x00, 0x00, 0x00, 0x01})
	add([]byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00})
	add([]byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01})
	add([]byte{0x7f, 0xff, 0xff, 0xff})
	add([]byte{0x80, 0x00, 0x00, 0x00})
	add([]byte{0xff, 0xff, 0xff, 0xff})
	add([]byte{0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff})
	add([]byte{0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00})
	add([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff})
	add([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00})

	// Shared prefixes of lengths 3, 4, 7, 8, 9, 16 with differing tails and shorter/longer ties.
	prefixSrc := []byte("ABCDEFGHIJKLMNOPQRSTUVWX")
	for _, pLen := range []int{3, 4, 7, 8, 9, 16} {
		pfx := append([]byte(nil), prefixSrc[:pLen]...)
		add(pfx)
		for _, tail := range [][]byte{
			{0x00},
			{0x01},
			{'0'},
			{'Z'},
			{0x7f},
			{0x80},
			{0xff},
			{0x00, 0x00},
			{'A', 'B', 'C'},
			{'A', 'B', 'C', 'D'},
			{'A', 'B', 'C', 'D', 'E', 'F', 'G', 'H'},
		} {
			add(append(append([]byte(nil), pfx...), tail...))
		}
	}

	// Keys differing at byte positions 0, 3, 4, 7, 8 for multiple total lengths.
	for _, totalLen := range []int{4, 5, 8, 9, 12, 16, 24} {
		ref := append([]byte(nil), base[:totalLen]...)
		add(ref)
		for _, diffPos := range []int{0, 3, 4, 7, 8} {
			if diffPos >= totalLen {
				continue
			}
			for _, delta := range []int{-1, 1, 0x80} {
				mut := append([]byte(nil), ref...)
				mut[diffPos] = byte(int(mut[diffPos]) + delta)
				add(mut)
			}
		}
	}

	allKeys := make([]string, 0, len(keySet))
	for k := range keySet {
		allKeys = append(allKeys, k)
	}
	sort.Strings(allKeys)

	// Build queries covering every stored key plus neighbor/missing keys (shorter, longer, +/-1 byte).
	queries := make([][]byte, 0, len(allKeys)*4)
	queries = append(queries, nil, []byte{})
	for _, k := range allKeys {
		kb := []byte(k)
		queries = append(queries, kb)
		queries = append(queries, append(append([]byte(nil), kb...), 0x00))
		queries = append(queries, append(append([]byte(nil), kb...), 0xff))
		if len(kb) > 0 {
			queries = append(queries, kb[:len(kb)-1])
			inc := append([]byte(nil), kb...)
			inc[len(inc)-1]++
			queries = append(queries, inc)
			dec := append([]byte(nil), kb...)
			dec[len(dec)-1]--
			queries = append(queries, dec)
		}
	}
	// Specific shorter-vs-longer prefix ties against fixed 3, 4, 7, 8, 9, 16 byte boundaries.
	for _, pLen := range []int{3, 4, 7, 8, 9, 16} {
		queries = append(queries, prefixSrc[:pLen])
		queries = append(queries, append(append([]byte(nil), prefixSrc[:pLen]...), 0x00))
		queries = append(queries, append(append([]byte(nil), prefixSrc[:pLen]...), 'A', 0x00))
	}
	// Queries shorter than a 16-byte shared prefix: matching, < first, and > last.
	queries = append(queries,
		[]byte("ABCDEFGHIJKL"),
		[]byte("ABCDEFGHAAAA"),
		[]byte("ABCDEFGHZZZZ"),
		[]byte("000000000000"),
		[]byte("ZZZZZZZZZZZZ"),
		[]byte("ABCDEFGHIJKLMNOP"),
		[]byte("ABCDEFGHIJKLMNOP1234"),
		[]byte("ABCDEFGHIJKLMNOP12345678"),
		[]byte("ABCDEFGHIJKLMNOP\xff\xff"),
	)

	// 1. Direct searchStringBytes parity on empty, singleton, short-tie, and full nodes.
	testNodes := []*mapNode[string, string]{
		{},
		{items: []mapPair[string, string]{{key: "", value: "empty"}}},
		{items: []mapPair[string, string]{{key: "ABCD", value: "p4"}}},
		{items: []mapPair[string, string]{{key: "ABCDEFGH", value: "p8"}}},
		{items: []mapPair[string, string]{
			{key: "ABC", value: "3"},
			{key: "ABCD", value: "4"},
			{key: "ABCDEFG", value: "7"},
			{key: "ABCDEFGH", value: "8"},
			{key: "ABCDEFGHI", value: "9"},
			{key: "ABCDEFGHIJKLMNOP", value: "16"},
		}},
		// Node whose items all share a 16-byte prefix and meet
		// minSearchPrefixSkipItems (exercises skip=16 and queries shorter than
		// skip, matching prefix, < first, and > last).
		{items: []mapPair[string, string]{
			{key: "ABCDEFGHIJKLMNOP", value: "16"},
			{key: "ABCDEFGHIJKLMNOP0", value: "17"},
			{key: "ABCDEFGHIJKLMNOP1234", value: "20"},
			{key: "ABCDEFGHIJKLMNOP12345678", value: "24"},
			{key: "ABCDEFGHIJKLMNOP9", value: "17b"},
			{key: "ABCDEFGHIJKLMNOPZ", value: "17c"},
			{key: "ABCDEFGHIJKLMNOP\x80", value: "17h"},
			{key: "ABCDEFGHIJKLMNOP\xff\x00", value: "18h"},
		}},
		// Node whose items all share an 8-byte prefix with exact 8-byte min
		// and meet minSearchPrefixSkipItems (exercises skip=8).
		{items: []mapPair[string, string]{
			{key: "ABCDEFGH", value: "8"},
			{key: "ABCDEFGH\x00", value: "9a"},
			{key: "ABCDEFGH\x00\x01\x02\x03", value: "12"},
			{key: "ABCDEFGH01234567", value: "16"},
			{key: "ABCDEFGH01234568", value: "16b"},
			{key: "ABCDEFGH9", value: "9b"},
			{key: "ABCDEFGH\x80", value: "9h"},
			{key: "ABCDEFGH\xff", value: "9f"},
		}},
	}
	// Chunk allKeys into slices of up to 63 items (degree-32 full leaf).
	for off := 0; off < len(allKeys); off += 63 {
		end := min(off+63, len(allKeys))
		items := make([]mapPair[string, string], end-off)
		for i, k := range allKeys[off:end] {
			items[i] = mapPair[string, string]{key: k, value: fmt.Sprintf("v%d", off+i)}
		}
		testNodes = append(testNodes, &mapNode[string, string]{items: items})
	}

	for ni, n := range testNodes {
		for _, q := range queries {
			wantIdx, wantFound := refSearchStringBytes(n.items, q)
			gotIdx, gotFound := searchStringBytes(n, q)
			if gotIdx != wantIdx || gotFound != wantFound {
				t.Fatalf("node=%d len=%d key=%x (%q): got (%d,%v), want (%d,%v)",
					ni, len(n.items), q, q, gotIdx, gotFound, wantIdx, wantFound)
			}
		}
	}

	// 3. Long shared prefixes (64B boundary, 72B > cap, and 4 KiB on sparse
	// 2-item and 16-item nodes) verify bounded LCP scan correctness.
	for _, tc := range []struct {
		nItems    int
		prefixLen int
	}{
		{nItems: 2, prefixLen: 4096},
		{nItems: 16, prefixLen: 64},
		{nItems: 16, prefixLen: 72},
		{nItems: 16, prefixLen: 4096},
	} {
		pfx := bytes.Repeat([]byte{'P'}, tc.prefixLen)
		items := make([]mapPair[string, string], tc.nItems)
		for i := 0; i < tc.nItems; i++ {
			k := make([]byte, tc.prefixLen+2)
			copy(k, pfx)
			k[tc.prefixLen] = byte(i * 2)
			k[tc.prefixLen+1] = 0x55
			items[i] = mapPair[string, string]{key: string(k), value: fmt.Sprintf("long-%d", i)}
		}
		longNode := &mapNode[string, string]{items: items}
		longQueries := [][]byte{
			nil,
			{},
			pfx[:7],
			pfx[:8],
			pfx[:32],
			pfx[:63],
			pfx[:min(64, len(pfx))],
			pfx[:min(72, len(pfx))],
			pfx,
			append(append([]byte(nil), pfx...), 0x00, 0x00),
			append(append([]byte(nil), pfx...), 0xff, 0xff),
			append(bytes.Repeat([]byte{'A'}, 32), 'Z'),
			append(bytes.Repeat([]byte{'Z'}, 32), 'Z'),
		}
		for i := 0; i < tc.nItems; i++ {
			kb := []byte(items[i].key)
			longQueries = append(longQueries, kb)
			miss := append([]byte(nil), kb...)
			miss[tc.prefixLen] = byte(i*2 + 1)
			longQueries = append(longQueries, miss)
		}
		for _, q := range longQueries {
			wantIdx, wantFound := refSearchStringBytes(longNode.items, q)
			gotIdx, gotFound := searchStringBytes(longNode, q)
			if gotIdx != wantIdx || gotFound != wantFound {
				t.Fatalf("long n=%d pfx=%d len(q)=%d: got (%d,%v), want (%d,%v)",
					tc.nItems, tc.prefixLen, len(q), gotIdx, gotFound, wantIdx, wantFound)
			}
		}
	}

	// 2. End-to-end Map GetEntryBytes / SetBytes parity and zero-alloc lookup check.
	m := NewMap[string, string](32)
	for i, k := range allKeys {
		// Insert every other key to exercise both hits and misses.
		if i%2 == 0 {
			SetBytes(m, []byte(k), fmt.Sprintf("v%d", i))
		}
	}
	sealed := m.SealOwned()
	for _, q := range queries {
		wantV, wantOK := sealed.Get(string(q))
		gotK, gotV, gotOK := GetEntryBytes(sealed, q)
		if gotOK != wantOK || gotV != wantV || (gotOK && gotK != string(q)) {
			t.Fatalf("GetEntryBytes key=%x (%q): got (%q,%q,%v), want (%q,%q,%v)",
				q, q, gotK, gotV, gotOK, string(q), wantV, wantOK)
		}
	}
	for _, probe := range [][]byte{
		{},
		[]byte("ABC"),
		[]byte("ABCD"),
		[]byte("ABCDEFGH"),
		[]byte("ABCDEFGHIJKLMNOP"),
		[]byte("0123456789abcdefghijklmn"),
	} {
		allocs := testing.AllocsPerRun(100, func() {
			_, _, _ = GetEntryBytes(sealed, probe)
		})
		if allocs != 0 {
			t.Fatalf("GetEntryBytes(%q) allocated %.2f times/op, want 0", probe, allocs)
		}
	}
}

func makeW27BenchmarkKeys(total int, keyLen, sharedPrefix int) [][]byte {
	keys := make([][]byte, total)
	for i := 0; i < total; i++ {
		buf := make([]byte, keyLen)
		for p := 0; p < sharedPrefix && p < keyLen; p++ {
			buf[p] = byte('a' + (p % 26))
		}
		tail := buf[sharedPrefix:]
		// Spread varying bits right after the shared prefix so binary search
		// branches compare meaningful BE bytes across the node.
		var v uint64 = uint64(i) * 0x9e3779b97f4a7c15
		if len(tail) >= 8 {
			binary.BigEndian.PutUint64(tail[:8], v)
			for j := 8; j < len(tail); j++ {
				tail[j] = byte(i + j)
			}
		} else if len(tail) >= 4 {
			binary.BigEndian.PutUint32(tail[:4], uint32(v>>32))
			for j := 4; j < len(tail); j++ {
				tail[j] = byte(i + j)
			}
		} else {
			for j := range tail {
				tail[j] = byte(v >> (8 * (len(tail) - 1 - j)))
			}
		}
		keys[i] = buf
	}
	sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i], keys[j]) < 0 })
	return keys
}

func BenchmarkW27_1_SearchStringBytes(b *testing.B) {
	cases := []struct {
		name         string
		keyLen       int
		sharedPrefix int
	}{
		{name: "4B_p0", keyLen: 4, sharedPrefix: 0},
		{name: "4B_p2", keyLen: 4, sharedPrefix: 2},
		{name: "16B_p0", keyLen: 16, sharedPrefix: 0},
		{name: "16B_p4", keyLen: 16, sharedPrefix: 4},
		{name: "16B_p8", keyLen: 16, sharedPrefix: 8},
		{name: "32B_p0", keyLen: 32, sharedPrefix: 0},
		{name: "32B_p4", keyLen: 32, sharedPrefix: 4},
		{name: "32B_p8", keyLen: 32, sharedPrefix: 8},
		{name: "32B_p16", keyLen: 32, sharedPrefix: 16},
	}

	const nKeys = 63 // full degree-32 leaf
	for _, tc := range cases {
		keys := makeW27BenchmarkKeys(nKeys, tc.keyLen, tc.sharedPrefix)
		items := make([]mapPair[string, string], nKeys)
		for i, k := range keys {
			items[i] = mapPair[string, string]{key: string(k), value: "v"}
		}
		leaf := &mapNode[string, string]{items: items}

		// Probe keys in pseudo-random order to avoid single-branch predictability.
		probes := make([][]byte, 256)
		for i := range probes {
			probes[i] = keys[(i*17+3)%nKeys]
		}

		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var sink int
			for i := 0; i < b.N; i++ {
				idx, found := searchStringBytes(leaf, probes[i&255])
				if !found {
					b.Fatalf("missing key %x", probes[i&255])
				}
				sink += idx
			}
			_ = sink
		})
	}

	// Sparse (2-item) and 16-item nodes with a 4 KiB shared prefix verify that
	// the endpoint LCP scan is bypassed on small nodes and capped elsewhere.
	for _, sc := range []struct {
		name   string
		nItems int
	}{
		{name: "Sparse2_4KiB_p4096", nItems: 2},
		{name: "Node16_4KiB_p4096", nItems: 16},
	} {
		const pfxLen = 4096
		pfx := bytes.Repeat([]byte{'P'}, pfxLen)
		items := make([]mapPair[string, string], sc.nItems)
		keys := make([][]byte, sc.nItems)
		for i := 0; i < sc.nItems; i++ {
			k := make([]byte, pfxLen+2)
			copy(k, pfx)
			k[pfxLen] = byte(i * 2)
			k[pfxLen+1] = 0x55
			keys[i] = k
			items[i] = mapPair[string, string]{key: string(k), value: "v"}
		}
		node := &mapNode[string, string]{items: items}
		// Match the review scenario: probe hits (including second key) and misses.
		hitKey := keys[sc.nItems-1]
		missKey := make([]byte, pfxLen+2)
		copy(missKey, pfx)
		missKey[pfxLen] = byte(sc.nItems*2 - 1)
		missKey[pfxLen+1] = 0x55

		b.Run(sc.name+"_hit", func(b *testing.B) {
			b.ReportAllocs()
			var sink int
			for i := 0; i < b.N; i++ {
				idx, found := searchStringBytes(node, hitKey)
				if !found {
					b.Fatal("expected hit")
				}
				sink += idx
			}
			_ = sink
		})
		b.Run(sc.name+"_miss", func(b *testing.B) {
			b.ReportAllocs()
			var sink int
			for i := 0; i < b.N; i++ {
				idx, found := searchStringBytes(node, missKey)
				if found {
					b.Fatal("expected miss")
				}
				sink += idx
			}
			_ = sink
		})
	}
}
