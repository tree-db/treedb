package cowbtree

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"sort"
	"testing"
	"unsafe"
)

func TestW46_BytesLeafFrameSizeFlat(t *testing.T) {
	// Adding skipHint uint8 must fit inside existing padding after hasUpper bool.
	if got := unsafe.Sizeof(bytesLeafFrame[string]{}); got != 40 {
		t.Fatalf("sizeof(bytesLeafFrame[string]) = %d, want 40", got)
	}
}

func TestW46_CommonPrefix8FromSkip(t *testing.T) {
	cases := []struct {
		name string
		a, b string
		skip int
		want int
	}{
		{"empty_0", "", "", 0, 0},
		{"short_lt8", "abcdefg", "abcdefh", 0, 0},
		{"exact8_diff", "abcdefg0", "abcdefg1", 0, 0},
		{"exact8_eq_0", "abcdefgh", "abcdefgh", 0, 8},
		{"exact8_prefix_longer", "abcdefgh", "abcdefgh!", 0, 8},
		{"16B_shared8_from0", "01234567aaaaaaaa", "01234567bbbbbbbb", 0, 8},
		{"16B_shared8_from8", "01234567aaaaaaaa", "01234567bbbbbbbb", 8, 8},
		{"16B_shared15_from0", "0123456789abcde0", "0123456789abcde1", 0, 8},
		{"16B_shared15_from8", "0123456789abcde0", "0123456789abcde1", 8, 8},
		{"24B_shared16_from8", "0123456789abcdef00000000", "0123456789abcdef11111111", 8, 16},
		{"24B_shared16_from16", "0123456789abcdef00000000", "0123456789abcdef11111111", 16, 16},
		{"gt64_from0", string(bytes.Repeat([]byte("Q"), 72)) + "a", string(bytes.Repeat([]byte("Q"), 72)) + "b", 0, 64},
		{"gt64_from32", string(bytes.Repeat([]byte("Q"), 72)) + "a", string(bytes.Repeat([]byte("Q"), 72)) + "b", 32, 64},
		{"gt64_from56", string(bytes.Repeat([]byte("Q"), 72)) + "a", string(bytes.Repeat([]byte("Q"), 72)) + "b", 56, 64},
		{"gt64_from64", string(bytes.Repeat([]byte("Q"), 72)) + "a", string(bytes.Repeat([]byte("Q"), 72)) + "b", 64, 64},
		{"divergent_at_skip", "AAAAAAAA00000000", "AAAAAAAA11111111", 8, 8},
		{"mixed_len_eq_at_8", "01234567", "0123456789abcdef", 0, 8},
		{"mixed_len_from8", "01234567", "0123456789abcdef", 8, 8},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := commonPrefix8(tc.a, tc.b, tc.skip); got != tc.want {
				t.Fatalf("commonPrefix8(%q, %q, %d) = %d, want %d", tc.a, tc.b, tc.skip, got, tc.want)
			}
		})
	}
}

func TestW46_SearchStringBytesFromWithSkipParity(t *testing.T) {
	makeItems := func(keys []string) []mapPair[string, int] {
		sorted := append([]string(nil), keys...)
		sort.Strings(sorted)
		out := make([]mapPair[string, int], len(sorted))
		for i, k := range sorted {
			out[i] = mapPair[string, int]{key: k, value: i}
		}
		return out
	}

	checkSlice := func(t *testing.T, name string, items []mapPair[string, int], probes []string) {
		t.Helper()
		starts := []int{0}
		for _, s := range []int{1, 2, len(items) / 2, len(items) - 9, len(items) - 8, len(items) - 2, len(items) - 1, len(items)} {
			if s > 0 && s <= len(items) {
				starts = append(starts, s)
			}
		}
		for _, start := range starts {
			nodeCommon := -1
			for i := start; i < len(items); i++ {
				if i == start {
					nodeCommon = len(items[i].key)
				} else if l := w45CommonPrefixBytes([]byte(items[i-1].key), []byte(items[i].key)); l < nodeCommon {
					nodeCommon = l
				}
			}
			if nodeCommon < 0 {
				nodeCommon = 0
			}
			for _, p := range probes {
				pb := []byte(p)
				wantIdx, wantOK := bruteLowerBoundMapItems(items[start:], pb)
				wantIdx += start

				maxHint := nodeCommon
				if start < len(items) {
					if kp := w45CommonPrefixBytes([]byte(items[start].key), pb); kp < maxHint {
						maxHint = kp
					}
				}
				hints := []int{0}
				for _, h := range []int{4, 8, 12, 16, 24, 32, 48, 64, maxHint} {
					if h > 0 && h <= maxHint && h != hints[len(hints)-1] {
						hints = append(hints, h)
					}
				}
				for _, hint := range hints {
					gotIdx, gotOK := searchStringBytesFromWithSkip(items, start, pb, hint)
					if gotIdx != wantIdx || gotOK != wantOK {
						t.Fatalf("%s start=%d hint=%d probe=%x (%q): got=(%d,%v), want=(%d,%v)",
							name, start, hint, pb, pb, gotIdx, gotOK, wantIdx, wantOK)
					}
				}
			}
		}
	}

	t.Run("empty", func(t *testing.T) {
		checkSlice(t, "empty", nil, []string{"", "a", "01234567", "0123456789abcdef"})
	})

	t.Run("short_lt8", func(t *testing.T) {
		keys := []string{"", "\x00", "\x01", "a", "ab", "abc", "abcd", "abcdefg", "px0", "px3", "px7", "\x7f", "\x80", "\xff", "\xff\xff\xff\xff\xff\xff\xff"}
		probes := []string{"", "\x00", "\x00\x00", "a", "abc", "abc\x00", "abcd", "abcdefg", "abcdefgh", "px/", "px0", "px4", "px8", "\x7f\x7f", "\x80", "\xff", "\xff\xff\xff\xff\xff\xff\xff\xff"}
		checkSlice(t, "short_lt8", makeItems(keys), probes)
	})

	t.Run("exact_8B_16B_rem", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			keyLen int
			pfxLen int
			count  int
		}{
			{"8B_p0", 8, 0, 40},
			{"16B_p0", 16, 0, 40},
			{"16B_p8", 16, 8, 40},
			{"24B_p8", 24, 8, 40},
			{"24B_p16", 24, 16, 40},
			{"32B_p16", 32, 16, 40},
			{"80B_p72", 80, 72, 40},
			{"72B_p64", 72, 64, 40},
			{"75B_p64", 75, 64, 40},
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
				probes = append(probes, "", string(bytes.Repeat([]byte{0x00}, tc.keyLen)), string(bytes.Repeat([]byte{0xff}, tc.keyLen)))
				if tc.pfxLen > 0 {
					probes = append(probes, string(raw[0][:tc.pfxLen]), string(raw[0][:tc.pfxLen-1]))
					probes = append(probes, string(append(append([]byte(nil), raw[0]...), 0x00)))
				}
				checkSlice(t, tc.name, makeItems(keys), probes)
			})
		}
	})

	t.Run("mixed_len_8_16_rem_edges", func(t *testing.T) {
		pfx := string(bytes.Repeat([]byte("P"), 64))
		keys := []string{
			pfx[:7],
			pfx[:63],
			pfx,
			pfx + "\x00",
			pfx + "1234",
			pfx + "1234567",
			pfx + "12345678",
			pfx + "12345678\x00",
			pfx + "12345678abcd",
			pfx + "12345678abcdefg",
			pfx + "12345678abcdefgh",
			pfx + "12345678abcdefgh\x00",
			pfx + "12345678abcdefgh1234",
			pfx + "22222222abcdefgh",
			pfx + "zzzzzzzz",
			pfx + "zzzzzzzzzzzzzzzz",
			pfx + "zzzzzzzzzzzzzzzzzzzzzzzz",
			"Q" + pfx,
		}
		probes := []string{
			"", pfx[:6], pfx[:7], pfx[:8], pfx[:63], pfx,
			pfx + "\x00", pfx + "1233", pfx + "1234", pfx + "1234567",
			pfx + "12345678", pfx + "12345678\x00", pfx + "12345678abc",
			pfx + "12345678abcd", pfx + "12345678abcdefg", pfx + "12345678abcdefgh",
			pfx + "12345678abcdefgh\x00", pfx + "12345678abcdefgi",
			pfx + "12345678abcdefgh1233", pfx + "12345678abcdefgh1234", pfx + "12345678abcdefgh1235",
			pfx + "22222222abcdefgg", pfx + "22222222abcdefgh",
			pfx + "zzzzzzzz", pfx + "zzzzzzzzzzzzzzzz", pfx + "zzzzzzzzzzzzzzzzzzzzzzzz\x00",
			"Q" + pfx, "R",
		}
		checkSlice(t, "mixed_len_8_16_rem_edges", makeItems(keys), probes)
	})
}

func TestW46_BytesLeafCursorSkipHintInvariantAndParity(t *testing.T) {
	verifyFrameInvariant := func(t *testing.T, label string, cur *BytesLeafCursor[int]) {
		t.Helper()
		for d := 0; d < cur.depth; d++ {
			f := cur.stack[d]
			if f.skipHint > maxSearchPrefixSkip {
				t.Fatalf("%s: frame[%d].skipHint=%d > maxSearchPrefixSkip=%d", label, d, f.skipHint, maxSearchPrefixSkip)
			}
			if f.skipHint == 0 {
				continue
			}
			if !f.hasUpper {
				t.Fatalf("%s: frame[%d] has skipHint=%d without hasUpper", label, d, f.skipHint)
			}
			s := int(f.skipHint)
			if len(f.upper) < s {
				t.Fatalf("%s: frame[%d] len(upper)=%d < skipHint=%d", label, d, len(f.upper), s)
			}
			want := f.upper[:s]
			for _, it := range f.node.items {
				if len(it.key) < s || it.key[:s] != want {
					t.Fatalf("%s: frame[%d] item %q violates skipHint=%d prefix %q", label, d, it.key, s, want)
				}
			}
		}
	}

	buildAndVerify := func(t *testing.T, name string, degree int, keys []string) {
		t.Helper()
		sort.Strings(keys)
		dedup := keys[:0]
		for _, k := range keys {
			if len(dedup) == 0 || dedup[len(dedup)-1] != k {
				dedup = append(dedup, k)
			}
		}
		keys = dedup

		m := NewMap[string, int](degree)
		all := make(map[string]int, len(keys))
		for i, k := range keys {
			m.Set(k, i+1)
			all[k] = i + 1
		}
		sealed := m.SealOwned()

		var cur BytesLeafCursor[int]
		cur.Init(sealed)
		var buf []byte
		check := func(label, s string) {
			buf = append(buf[:0], s...)
			wk, wv, wok := GetEntryBytes(sealed, buf)
			gk, gv, gok := cur.Get(buf)
			if gok != wok || gk != wk || gv != wv {
				t.Fatalf("%s %s(%x): got=(%x,%d,%v), want=(%x,%d,%v)", name, label, s, gk, gv, gok, wk, wv, wok)
			}
			verifyFrameInvariant(t, label, &cur)
		}

		// 1. Full forward sweep (before-min, every hit, interleaved misses, after-max).
		check("before", "")
		for i, k := range keys {
			check("fwd-hit", k)
			if i%5 == 0 {
				check("fwd-dup", k)
			}
			if i%3 == 0 {
				check("fwd-miss", k+"\x00")
			}
		}
		check("after", "\xff\xff\xff\xff\xff\xff\xff\xff")

		// 2. Strided cross-leaf hops (adjacent + multi-leaf + multi-frame pops).
		for _, stride := range []int{17, 64, 193, 513} {
			cur.Init(sealed)
			for i := 0; i < len(keys); i += stride {
				check(fmt.Sprintf("stride%d-hit", stride), keys[i])
				check(fmt.Sprintf("stride%d-miss", stride), keys[i]+"\x00")
			}
		}

		// 3. Reverse sweep (exercises backtracking across divergent siblings and lengths).
		for i := len(keys) - 1; i >= 0; i -= 7 {
			check("rev-hit", keys[i])
			if len(keys[i]) > 0 {
				check("rev-trunc", keys[i][:len(keys[i])-1])
			}
		}

		// 4. Random out-of-order sweep mixing hits, truncations, extensions, and divergent jumps.
		rng := rand.New(rand.NewSource(4602))
		for i := 0; i < 1500; i++ {
			k := keys[rng.Intn(len(keys))]
			switch i % 4 {
			case 0:
				check("rand-hit", k)
			case 1:
				check("rand-ext", k+"\x00")
			case 2:
				if len(k) > 0 {
					check("rand-trunc", k[:rng.Intn(len(k))])
				}
			case 3:
				b := []byte(k)
				if len(b) > 0 {
					b[len(b)-1] ^= 0x01
					check("rand-flip", string(b))
				}
			}
		}
	}

	// Long (>64B) shared prefix tree in both degree-32 and deep degree-2.
	longPfx := string(bytes.Repeat([]byte("L"), 72))
	longKeys := make([]string, 0, 2200)
	for i := 0; i < 2200; i++ {
		var tail [8]byte
		binary.BigEndian.PutUint64(tail[:], uint64(i*2+2))
		longKeys = append(longKeys, longPfx+string(tail[:]))
	}
	t.Run("long_gt64_deg32", func(t *testing.T) { buildAndVerify(t, "long_gt64_deg32", 32, append([]string(nil), longKeys...)) })
	t.Run("long_gt64_deg2", func(t *testing.T) { buildAndVerify(t, "long_gt64_deg2", 2, append([]string(nil), longKeys[:1200]...)) })

	// Divergent siblings + short (<8B) + exact 8B/16B/24B/32B + mixed lengths + >64B prefixes.
	mixed := make([]string, 0, 4000)
	for _, s := range []string{"", "\x00", "\x01", "a", "ab", "abc", "abcd", "abcdefg", "\x7f", "\x80", "\xff"} {
		mixed = append(mixed, s)
	}
	for _, pfx := range []string{"", "TBL0001:", "TBL0002:", "0123456789abcdef", string(bytes.Repeat([]byte("X"), 64)), string(bytes.Repeat([]byte("X"), 76))} {
		for i := 0; i < 550; i++ {
			var tail [16]byte
			binary.BigEndian.PutUint64(tail[:8], uint64(i*2+2))
			binary.BigEndian.PutUint64(tail[8:], uint64(i*3+1))
			switch i % 4 {
			case 0:
				mixed = append(mixed, pfx+string(tail[:8]))
			case 1:
				mixed = append(mixed, pfx+string(tail[:16]))
			case 2:
				mixed = append(mixed, pfx+string(tail[:(i%7)+1]))
			case 3:
				mixed = append(mixed, pfx+string(tail[:])+fmt.Sprintf("-%d", i%3))
			}
		}
	}
	t.Run("mixed_divergent_deg32", func(t *testing.T) { buildAndVerify(t, "mixed_divergent_deg32", 32, append([]string(nil), mixed...)) })
	t.Run("mixed_divergent_deg2", func(t *testing.T) {
		buildAndVerify(t, "mixed_divergent_deg2", 2, append([]string(nil), mixed[:1200]...))
	})

	// Zero-allocation check on >64B shared-prefix cross-leaf cursor sweep.
	m := NewMap[string, int](32)
	for i, k := range longKeys {
		m.Set(k, i+1)
	}
	sealed := m.SealOwned()
	queries := make([][]byte, 0, 64)
	for i := 0; i < len(longKeys) && len(queries) < 64; i += 32 {
		queries = append(queries, []byte(longKeys[i]))
	}
	allocs := testing.AllocsPerRun(50, func() {
		var cur BytesLeafCursor[int]
		cur.Init(sealed)
		for _, q := range queries {
			if _, _, ok := cur.Get(q); !ok {
				t.Fatal("expected hit")
			}
		}
	})
	if allocs != 0 {
		t.Fatalf("long-prefix cross-leaf cursor allocated %.2f times/op, want 0", allocs)
	}
}
