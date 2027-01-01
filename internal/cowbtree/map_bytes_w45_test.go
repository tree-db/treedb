package cowbtree

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"sort"
	"testing"
)

func w45CommonPrefixBytes(a, b []byte) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

func TestW45_SearchStringBytesWithSkipParity(t *testing.T) {
	// Helper that checks every valid skipHint (0 .. guaranteed common prefix across
	// all items and the probe key) against a linear exact oracle.
	checkNode := func(t *testing.T, name string, items []mapPair[string, int], probes []string) {
		t.Helper()
		n := &mapNode[string, int]{items: items}
		// Compute guaranteed common prefix across all items in the node.
		nodeCommon := -1
		for i := range items {
			if i == 0 {
				nodeCommon = len(items[i].key)
			} else {
				l := w45CommonPrefixBytes([]byte(items[i-1].key), []byte(items[i].key))
				if l < nodeCommon {
					nodeCommon = l
				}
			}
		}
		if nodeCommon < 0 {
			nodeCommon = 0
		}

		for _, p := range probes {
			pb := []byte(p)
			wantIdx, wantOK := bruteLowerBoundMapItems(items, pb)

			maxHint := nodeCommon
			if len(items) > 0 {
				kp := w45CommonPrefixBytes([]byte(items[0].key), pb)
				if kp < maxHint {
					maxHint = kp
				}
			}
			// Always test 0, boundaries around 4/8/12/16/32/64, and maxHint.
			hints := []int{0}
			for _, h := range []int{1, 3, 4, 7, 8, 9, 12, 15, 16, 24, 32, 48, 63, 64, 65, 72, maxHint} {
				if h > 0 && h <= maxHint && h != hints[len(hints)-1] {
					hints = append(hints, h)
				}
			}
			for _, hint := range hints {
				gotIdx, gotOK := searchStringBytesWithSkip(n, pb, hint)
				if gotIdx != wantIdx || gotOK != wantOK {
					t.Fatalf("%s skipHint=%d probe=%x (%q): got=(%d,%v), want=(%d,%v)",
						name, hint, pb, pb, gotIdx, gotOK, wantIdx, wantOK)
				}
			}
			// Also test searchStringBytes wrapper.
			gotIdx, gotOK := searchStringBytes(n, pb)
			if gotIdx != wantIdx || gotOK != wantOK {
				t.Fatalf("%s searchStringBytes probe=%x (%q): got=(%d,%v), want=(%d,%v)",
					name, pb, pb, gotIdx, gotOK, wantIdx, wantOK)
			}
		}
	}

	makeItems := func(keys []string) []mapPair[string, int] {
		sorted := append([]string(nil), keys...)
		sort.Strings(sorted)
		out := make([]mapPair[string, int], len(sorted))
		for i, k := range sorted {
			out[i] = mapPair[string, int]{key: k, value: i}
		}
		return out
	}

	// 1. Empty node and empty key.
	t.Run("empty", func(t *testing.T) {
		checkNode(t, "empty", nil, []string{"", "a", "01234567", "0123456789abcdef"})
		checkNode(t, "single_empty_key", makeItems([]string{""}), []string{"", "\x00", "a", "01234567", "0123456789abcdef"})
	})

	// 2. Short keys (<8B), including high-bit bytes and boundary lengths 1..7.
	t.Run("short_lt8", func(t *testing.T) {
		keys := []string{
			"", "\x00", "\x00\x00", "\x01",
			"a", "ab", "abc", "abcd", "abcde", "abcdef", "abcdefg",
			"abc\x00", "abcd\x00", "abcd\xff", "abce",
			"px0", "px1", "px2", "px3", "px4", "px5", "px6", "px7",
			"\x7f", "\x80", "\x80\x00\x00\x00", "\xff", "\xff\xff\xff\xff\xff\xff\xff",
		}
		probes := []string{
			"", "\x00", "\x00\x01", "a", "ab", "abc", "abc\x00", "abcd", "abcd\x00",
			"abcd\x01", "abcd\xff", "abce", "abcdef", "abcdefg", "abcdefgh",
			"px/", "px0", "px3", "px7", "px8", "\x7f\xff", "\x80", "\x80\x00\x00\x01",
			"\xfe", "\xff\xff\xff\xff\xff\xff\xff", "\xff\xff\xff\xff\xff\xff\xff\xff",
		}
		checkNode(t, "short_lt8", makeItems(keys), probes)
	})

	// 3. Exact 8B and 16B keys (both divergent and shared prefixes 0/4/8/12/16).
	t.Run("exact_8B_16B", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			keyLen int
			pfxLen int
			count  int
		}{
			{"8B_p0_n7", 8, 0, 7},
			{"8B_p0_n8", 8, 0, 8},
			{"8B_p0_n63", 8, 0, 63},
			{"8B_p4_n63", 8, 4, 63},
			{"16B_p0_n7", 16, 0, 7},
			{"16B_p0_n63", 16, 0, 63},
			{"16B_p4_n63", 16, 4, 63},
			{"16B_p8_n7", 16, 8, 7},
			{"16B_p8_n8", 16, 8, 8},
			{"16B_p8_n63", 16, 8, 63},
			{"16B_p12_n63", 16, 12, 63},
			{"16B_p15_n16", 16, 15, 16},
		} {
			t.Run(tc.name, func(t *testing.T) {
				raw := makeW27BenchmarkKeys(tc.count, tc.keyLen, tc.pfxLen)
				keys := make([]string, len(raw))
				probes := make([]string, 0, len(raw)*2+6)
				for i, k := range raw {
					keys[i] = string(k)
					probes = append(probes, string(k))
					miss := append([]byte(nil), k...)
					if miss[tc.keyLen-1] < 0xff {
						miss[tc.keyLen-1]++
						probes = append(probes, string(miss))
					}
				}
				// Before first and after last (both inside and outside shared prefix).
				before := make([]byte, tc.keyLen)
				after := bytes.Repeat([]byte{0xff}, tc.keyLen)
				probes = append(probes, "", string(before), string(after))
				// Shorter/longer prefix probes matching the shared prefix.
				if tc.pfxLen > 0 {
					probes = append(probes, string(raw[0][:tc.pfxLen]))
					probes = append(probes, string(raw[0][:tc.pfxLen-1]))
					longer := append(append([]byte(nil), raw[0]...), 0x00)
					probes = append(probes, string(longer))
				}
				checkNode(t, tc.name, makeItems(keys), probes)
			})
		}
	})

	// 4. Exact 16B where first and last share 16B? Test duplicate-edge/longer-last boundary.
	t.Run("prefix_equals_key_len", func(t *testing.T) {
		const pfx = "0123456789abcdef"
		keys := []string{
			pfx,
			pfx + "\x00",
			pfx + "\x01",
			pfx + "0",
			pfx + "1234",
			pfx + "12345678",
			pfx + "a",
			pfx + "z",
		}
		probes := []string{
			pfx[:7], pfx[:8], pfx[:12], pfx[:15], pfx,
			pfx + "\x00", pfx + "\x00\x00", pfx + "0", pfx + "1233", pfx + "1234",
			pfx + "12345678", pfx + "12345678\x00", pfx + "{",
			"0123456789abcdee", "0123456789abcdeg",
		}
		checkNode(t, "prefix_equals_key_len", makeItems(keys), probes)
	})

	// 5. Long keys (>64B) with shared prefix at 63/64/65/72/96 bytes.
	t.Run("long_gt64", func(t *testing.T) {
		for _, pfxLen := range []int{63, 64, 65, 72, 96} {
			pfx := string(bytes.Repeat([]byte("Q"), pfxLen))
			keys := make([]string, 0, 20)
			probes := make([]string, 0, 40)
			for i := 0; i < 20; i++ {
				var tail [8]byte
				binary.BigEndian.PutUint64(tail[:], uint64(i*4+2))
				k := pfx + string(tail[:])
				keys = append(keys, k)
				probes = append(probes, k)
				binary.BigEndian.PutUint64(tail[:], uint64(i*4+3))
				probes = append(probes, pfx+string(tail[:]))
			}
			probes = append(probes,
				"",
				pfx[:7],
				pfx[:8],
				pfx[:min(63, len(pfx))],
				pfx[:min(64, len(pfx))],
				pfx,
				pfx+"\x00",
				pfx+string(bytes.Repeat([]byte{0xff}, 16)),
				string(bytes.Repeat([]byte("A"), 80)),
				string(bytes.Repeat([]byte("Z"), 80)),
			)
			// Mixed with a slightly shorter key sharing the same long prefix.
			shortLast := append(append([]string(nil), keys...), pfx[:pfxLen-1], pfx)
			checkNode(t, fmt.Sprintf("long_p%d", pfxLen), makeItems(shortLast), probes)
		}
	})

	// 6. Mixed-length keys (0..90B) sharing a common 8B prefix, plus a divergent sibling node.
	t.Run("mixed_lengths", func(t *testing.T) {
		const p = "TBL0001:"
		keys := []string{
			p,
			p + "0",
			p + "00",
			p + "000",
			p + "0000",
			p + "00000",
			p + "000000",
			p + "0000000",
			p + "00000000",
			p + "00000000\x00",
			p + "000000001234",
			p + "0000000012345678",
			p + "00000001",
			p + "AAAA",
			p + "AAAAAAAA",
			p + "AAAAAAAA\x00",
			p + "AAAAAAAA____",
			p + "AAAAAAAA________",
			p + string(bytes.Repeat([]byte("X"), 80)),
			p + string(bytes.Repeat([]byte("X"), 80)) + "\x01",
		}
		probes := []string{
			"", "TBL0000:zzzz", "TBL0001", p,
			p + "0", p + "000", p + "0000", p + "0000000", p + "00000000",
			p + "00000000\x00", p + "000000001", p + "000000001234", p + "0000000012345677",
			p + "0000000012345678", p + "0000000012345678\x00",
			p + "AAA", p + "AAAA", p + "AAAAB", p + "AAAAAAA", p + "AAAAAAAA",
			p + "AAAAAAAA\x00", p + "AAAAAAAA____", p + "AAAAAAAA________\xff",
			p + string(bytes.Repeat([]byte("X"), 80)),
			p + string(bytes.Repeat([]byte("X"), 80)) + "\x00",
			p + string(bytes.Repeat([]byte("X"), 80)) + "\x02",
			"TBL0002:0000",
		}
		checkNode(t, "mixed_shared", makeItems(keys), probes)

		// Divergent sibling keys across the same node (no shared prefix guaranteed).
		divKeys := append(append([]string(nil), keys...), "000", "A", "TBL0000:zzz", "TBL0002:aaa", "zzzzzzzzzzzzzzzz")
		checkNode(t, "mixed_divergent", makeItems(divKeys), probes)
	})
}

func TestW45_GetEntryBytesAndCursorDivergentSiblings(t *testing.T) {
	// Build a multi-level tree containing empty, short (<8B), exact 8B/16B,
	// divergent sibling prefixes, mixed lengths, and long (>64B) shared prefixes.
	m := NewMap[string, int](32)
	all := make(map[string]int)
	add := func(k string, v int) {
		m.Set(k, v)
		all[k] = v
	}

	seq := 1
	// Short keys (<8B).
	for _, k := range []string{"", "\x00", "\x01", "a", "ab", "abc", "abcd", "abcdefg", "\x7f", "\x80", "\xff"} {
		add(k, seq)
		seq++
	}
	// Exact 8B keys.
	for i := 0; i < 600; i++ {
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], uint64(i*2+2))
		add(string(buf[:]), seq)
		seq++
	}
	// Exact 16B keys across divergent 8B prefixes (forces divergent siblings in internal nodes).
	for _, pfx := range []string{"AAAAAAAA", "AAAAAAAB", "TBL0001:", "TBL0002:", "zzzzzzz0", "zzzzzzz1"} {
		for i := 0; i < 350; i++ {
			var buf [16]byte
			copy(buf[:8], pfx)
			binary.BigEndian.PutUint64(buf[8:], uint64(i*2+2))
			add(string(buf[:]), seq)
			seq++
		}
	}
	// Mixed-length keys under shared prefixes.
	for _, pfx := range []string{"MIX00001", "MIX00002"} {
		for l := 0; l <= 40; l++ {
			k := pfx + string(bytes.Repeat([]byte{'m'}, l))
			add(k, seq)
			seq++
			if l > 0 {
				add(k+"!", seq)
				seq++
			}
		}
	}
	// Long (>64B) shared-prefix keys.
	longPfx := string(bytes.Repeat([]byte{'L'}, 76))
	for i := 0; i < 200; i++ {
		var tail [8]byte
		binary.BigEndian.PutUint64(tail[:], uint64(i*2+2))
		add(longPfx+string(tail[:]), seq)
		seq++
	}

	sealed := m.SealOwned()
	sortedKeys := make([]string, 0, len(all))
	for k := range all {
		sortedKeys = append(sortedKeys, k)
	}
	sort.Strings(sortedKeys)

	// Build probes: every hit + interleaved misses (before, between, truncated, extended, after).
	probes := make([]string, 0, len(sortedKeys)*2+8)
	probes = append(probes, "", "0", "\x02", "AAAAAAA@", "TBL0001", "TBL0001;", "MIX00000", "MIX00003")
	for i, k := range sortedKeys {
		probes = append(probes, k)
		if i%2 == 0 {
			probes = append(probes, k+"\x00")
		}
		if len(k) == 16 && i%3 == 0 {
			b := []byte(k)
			b[15]++
			probes = append(probes, string(b))
		}
	}
	probes = append(probes, longPfx[:64], longPfx, longPfx+string(bytes.Repeat([]byte{0xff}, 8)), "\xff\xff\xff\xff\xff\xff\xff\xff\xff")

	// 1. GetEntryBytes exact parity.
	for _, p := range probes {
		wantV, wantOK := all[p]
		gotK, gotV, gotOK := GetEntryBytes(sealed, []byte(p))
		if gotOK != wantOK || (wantOK && (gotK != p || gotV != wantV)) || (!wantOK && (gotK != "" || gotV != 0)) {
			t.Fatalf("GetEntryBytes(%x): got=(%x,%d,%v), want=(%x,%d,%v)", p, gotK, gotV, gotOK, p, wantV, wantOK)
		}
	}

	// 2. BytesLeafCursor sorted, reverse, and random backtracking parity.
	var cur BytesLeafCursor[int]
	cur.Init(sealed)
	for _, p := range sortedKeys {
		gotK, gotV, gotOK := cur.Get([]byte(p))
		wantV := all[p]
		if !gotOK || gotK != p || gotV != wantV {
			t.Fatalf("cursor sorted(%x): got=(%x,%d,%v), want=(%x,%d,true)", p, gotK, gotV, gotOK, p, wantV)
		}
	}
	// Backtrack across divergent prefixes & lengths.
	for i := len(sortedKeys) - 1; i >= 0; i -= 3 {
		p := sortedKeys[i]
		gotK, gotV, gotOK := cur.Get([]byte(p))
		wantV := all[p]
		if !gotOK || gotK != p || gotV != wantV {
			t.Fatalf("cursor rev(%x): got=(%x,%d,%v), want=(%x,%d,true)", p, gotK, gotV, gotOK, p, wantV)
		}
	}
	rng := rand.New(rand.NewSource(45))
	for i := 0; i < 2000; i++ {
		p := probes[rng.Intn(len(probes))]
		wantV, wantOK := all[p]
		gotK, gotV, gotOK := cur.Get([]byte(p))
		if gotOK != wantOK || (wantOK && (gotK != p || gotV != wantV)) || (!wantOK && (gotK != "" || gotV != 0)) {
			t.Fatalf("cursor rand[%d](%x): got=(%x,%d,%v), want=(%x,%d,%v)", i, p, gotK, gotV, gotOK, p, wantV, wantOK)
		}
	}
	// 3. Zero-alloc check on GetEntryBytes hit & miss.
	probeHit := []byte(sortedKeys[len(sortedKeys)/2])
	probeMiss := append(append([]byte(nil), probeHit...), 0x00)
	if allocs := testing.AllocsPerRun(200, func() {
		if _, _, ok := GetEntryBytes(sealed, probeHit); !ok {
			t.Fatal("expected hit")
		}
		if _, _, ok := GetEntryBytes(sealed, probeMiss); ok {
			t.Fatal("expected miss")
		}
	}); allocs != 0 {
		t.Fatalf("GetEntryBytes allocated %.2f times/op, want 0", allocs)
	}
}

func TestW45_SetBytesMixedPrefixParity(t *testing.T) {
	m1 := NewMap[string, int](32)
	m2 := NewMap[string, int](32)
	rng := rand.New(rand.NewSource(4502))
	prefixes := []string{"", "TBL1", "TBL0001:", "TBL0002:", string(bytes.Repeat([]byte{'Z'}, 72))}
	for i := 0; i < 2500; i++ {
		pfx := prefixes[rng.Intn(len(prefixes))]
		tailLen := rng.Intn(24)
		k := make([]byte, len(pfx)+tailLen)
		copy(k, pfx)
		for j := len(pfx); j < len(k); j++ {
			k[j] = byte(rng.Intn(4) + 'a')
		}
		p1, r1 := m1.Set(string(k), i)
		p2, r2 := SetBytes(m2, k, i)
		if p1 != p2 || r1 != r2 {
			t.Fatalf("step %d key=%q: Set=(%d,%v) SetBytes=(%d,%v)", i, k, p1, r1, p2, r2)
		}
	}
	s1 := m1.SealOwned()
	s2 := m2.SealOwned()
	if s1.Len() != s2.Len() || s1.AllocationCharge() != s2.AllocationCharge() {
		t.Fatalf("mismatch: len %d vs %d, charge %d vs %d", s1.Len(), s2.Len(), s1.AllocationCharge(), s2.AllocationCharge())
	}
	it1, it2 := s1.Iter(), s2.Iter()
	for ok1, ok2 := it1.First(), it2.First(); ok1 || ok2; ok1, ok2 = it1.Next(), it2.Next() {
		if ok1 != ok2 || it1.Key() != it2.Key() || it1.Value() != it2.Value() {
			t.Fatalf("iter mismatch: (%v,%q,%d) vs (%v,%q,%d)", ok1, it1.Key(), it1.Value(), ok2, it2.Key(), it2.Value())
		}
	}
}

func makeW45Tree(nKeys, keyLen, sharedPrefix int) (*Map[string, string], [][]byte) {
	keys := makeW27BenchmarkKeys(nKeys, keyLen, sharedPrefix)
	m := NewMap[string, string](32)
	for _, k := range keys {
		m.Set(string(k), "v")
	}
	return m.SealOwned(), keys
}

func makeW45MixedTree(nKeys int) (*Map[string, string], [][]byte) {
	keys := make([][]byte, 0, nKeys)
	prefixes := []string{"", "a/", "TBL0001:", "TBL0002:", "0123456789abcdef/", "prefix-long-0123456789abcdef-0123456789abcdef-0123456789abcdef-01234567/"}
	for i := 0; i < nKeys; i++ {
		pfx := prefixes[i%len(prefixes)]
		var tail [16]byte
		v := uint64(i) * 0x9e3779b97f4a7c15
		binary.BigEndian.PutUint64(tail[:8], v)
		binary.BigEndian.PutUint64(tail[8:], v^0x5a5a5a5a5a5a5a5a)
		tLen := (i % 16) + 1
		if pfx == "" {
			tLen = (i % 12) + 1
		}
		buf := make([]byte, len(pfx)+tLen)
		copy(buf, pfx)
		copy(buf[len(pfx):], tail[:tLen])
		keys = append(keys, buf)
	}
	sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i], keys[j]) < 0 })
	// Deduplicate.
	out := keys[:0]
	for _, k := range keys {
		if len(out) == 0 || !bytes.Equal(out[len(out)-1], k) {
			out = append(out, k)
		}
	}
	m := NewMap[string, string](32)
	for _, k := range out {
		m.Set(string(k), "v")
	}
	return m.SealOwned(), out
}

func BenchmarkW45_SearchStringBytesWithSkip(b *testing.B) {
	cases := []struct {
		name         string
		keyLen       int
		sharedPrefix int
		skipHint     int
	}{
		{"16B_p0_h0", 16, 0, 0},
		{"16B_p8_h0", 16, 8, 0},
		{"16B_p8_h8", 16, 8, 8},
		{"16B_p12_h0", 16, 12, 0},
		{"16B_p12_h8", 16, 12, 8},
		{"8B_p0_h0", 8, 0, 0},
		{"24B_p8_h0", 24, 8, 0},
		{"24B_p8_h8", 24, 8, 8},
		{"24B_p16_h8", 24, 16, 8},
		{"24B_p16_h16", 24, 16, 16},
		{"32B_p16_h0", 32, 16, 0},
		{"32B_p16_h8", 32, 16, 8},
		{"32B_p16_h16", 32, 16, 16},
		{"80B_p72_h0", 80, 72, 0},
		{"80B_p72_h64", 80, 72, 64},
	}

	const nKeys = 63
	for _, tc := range cases {
		keys := makeW27BenchmarkKeys(nKeys, tc.keyLen, tc.sharedPrefix)
		items := make([]mapPair[string, string], nKeys)
		for i, k := range keys {
			items[i] = mapPair[string, string]{key: string(k), value: "v"}
		}
		leaf := &mapNode[string, string]{items: items}
		probes := make([][]byte, 256)
		for i := range probes {
			probes[i] = keys[(i*17+3)%nKeys]
		}
		b.Run(tc.name, func(b *testing.B) {
			var sink int
			for i := 0; i < b.N; i++ {
				idx, ok := searchStringBytesWithSkip(leaf, probes[i&255], tc.skipHint)
				if !ok {
					b.Fatal("miss")
				}
				sink += idx
			}
			_ = sink
		})
	}
}

func BenchmarkW45_GetEntryBytes(b *testing.B) {
	const nKeys = 16384
	cases := []struct {
		name         string
		keyLen       int
		sharedPrefix int
	}{
		{"8B_p0", 8, 0},
		{"16B_p0", 16, 0},
		{"16B_p8", 16, 8},
		{"16B_p12", 16, 12},
		{"24B_p8", 24, 8},
		{"32B_p16", 32, 16},
		{"80B_p72", 80, 72},
	}
	for _, tc := range cases {
		sealed, keys := makeW45Tree(nKeys, tc.keyLen, tc.sharedPrefix)
		probes := make([][]byte, 1024)
		rng := rand.New(rand.NewSource(45))
		for i := range probes {
			probes[i] = keys[rng.Intn(len(keys))]
		}
		b.Run(tc.name, func(b *testing.B) {
			var sink int
			for i := 0; i < b.N; i++ {
				_, v, ok := GetEntryBytes(sealed, probes[i&1023])
				if !ok {
					b.Fatal("miss")
				}
				sink += len(v)
			}
			_ = sink
		})
	}

	mixed, mixedKeys := makeW45MixedTree(nKeys)
	rng := rand.New(rand.NewSource(45))
	mixedProbes := make([][]byte, 1024)
	for i := range mixedProbes {
		mixedProbes[i] = mixedKeys[rng.Intn(len(mixedKeys))]
	}
	b.Run("MixedLen", func(b *testing.B) {
		var sink int
		for i := 0; i < b.N; i++ {
			_, v, ok := GetEntryBytes(mixed, mixedProbes[i&1023])
			if !ok {
				b.Fatal("miss")
			}
			sink += len(v)
		}
		_ = sink
	})
}

func BenchmarkW45_BytesLeafCursorGet(b *testing.B) {
	const nKeys = 16384
	cases := []struct {
		name         string
		keyLen       int
		sharedPrefix int
	}{
		{"8B_p0", 8, 0},
		{"16B_p0", 16, 0},
		{"16B_p8", 16, 8},
		{"16B_p12", 16, 12},
		{"24B_p8", 24, 8},
		{"32B_p16", 32, 16},
		{"80B_p72", 80, 72},
	}
	for _, tc := range cases {
		sealed, keys := makeW45Tree(nKeys, tc.keyLen, tc.sharedPrefix)
		// Stride sorted keys so lookups jump across leaves/subtrees regularly.
		sortedProbes := make([][]byte, 0, 256)
		for i := 0; i < len(keys) && len(sortedProbes) < 256; i += 64 {
			sortedProbes = append(sortedProbes, keys[i])
		}
		randProbes := make([][]byte, 256)
		rng := rand.New(rand.NewSource(45))
		for i := range randProbes {
			randProbes[i] = keys[rng.Intn(len(keys))]
		}

		b.Run("SortedCrossLeaf_"+tc.name, func(b *testing.B) {
			var cur BytesLeafCursor[string]
			var sink int
			for i := 0; i < b.N; i++ {
				if i%len(sortedProbes) == 0 {
					cur.Init(sealed)
				}
				_, v, ok := cur.Get(sortedProbes[i%len(sortedProbes)])
				if !ok {
					b.Fatal("miss")
				}
				sink += len(v)
			}
			_ = sink
		})
		b.Run("Random_"+tc.name, func(b *testing.B) {
			var cur BytesLeafCursor[string]
			cur.Init(sealed)
			var sink int
			for i := 0; i < b.N; i++ {
				_, v, ok := cur.Get(randProbes[i&255])
				if !ok {
					b.Fatal("miss")
				}
				sink += len(v)
			}
			_ = sink
		})
	}

	mixed, mixedKeys := makeW45MixedTree(nKeys)
	sortedMixed := make([][]byte, 0, 256)
	for i := 0; i < len(mixedKeys) && len(sortedMixed) < 256; i += len(mixedKeys) / 256 {
		sortedMixed = append(sortedMixed, mixedKeys[i])
	}
	randMixed := make([][]byte, 256)
	rng := rand.New(rand.NewSource(45))
	for i := range randMixed {
		randMixed[i] = mixedKeys[rng.Intn(len(mixedKeys))]
	}
	b.Run("SortedCrossLeaf_MixedLen", func(b *testing.B) {
		var cur BytesLeafCursor[string]
		var sink int
		for i := 0; i < b.N; i++ {
			if i%len(sortedMixed) == 0 {
				cur.Init(mixed)
			}
			_, v, ok := cur.Get(sortedMixed[i%len(sortedMixed)])
			if !ok {
				b.Fatal("miss")
			}
			sink += len(v)
		}
		_ = sink
	})
	b.Run("Random_MixedLen", func(b *testing.B) {
		var cur BytesLeafCursor[string]
		cur.Init(mixed)
		var sink int
		for i := 0; i < b.N; i++ {
			_, v, ok := cur.Get(randMixed[i&255])
			if !ok {
				b.Fatal("miss")
			}
			sink += len(v)
		}
		_ = sink
	})
}
