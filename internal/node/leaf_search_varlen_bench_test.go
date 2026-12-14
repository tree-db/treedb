package node

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"treedb.dev/engine/page"
)

func TestCompareLeafKeyExhaustiveLengths(t *testing.T) {
	// Exhaustively verify compareLeafKey against bytes.Compare across every
	// length pair in (0..33) x (0..33), including equal prefixes, every single
	// differing byte position, and unsigned high-bit boundaries (0x00/0x7f/0x80/0xff).
	const maxLen = 33
	base := make([]byte, maxLen)
	for i := range base {
		base[i] = byte(0x20 + i*3)
	}

	diffPairs := [][2]byte{
		{0x00, 0x01},
		{0x7f, 0x80},
		{0x80, 0xff},
		{0xfe, 0xff},
		{0x00, 0xff},
	}

	check := func(a, b []byte) {
		t.Helper()
		want := bytes.Compare(a, b)
		got := compareLeafKey(a, b)
		if got != want {
			t.Fatalf("compareLeafKey(len=%d %x, len=%d %x) = %d, want %d", len(a), a, len(b), b, got, want)
		}
		// Symmetry check.
		gotRev := compareLeafKey(b, a)
		if gotRev != -want {
			t.Fatalf("compareLeafKey reverse(len=%d %x, len=%d %x) = %d, want %d", len(b), b, len(a), a, gotRev, -want)
		}
	}

	bufA := make([]byte, maxLen)
	bufB := make([]byte, maxLen)
	for la := 0; la <= maxLen; la++ {
		for lb := 0; lb <= maxLen; lb++ {
			// Prefix-equal case (tests exact equality when la == lb and length tie-break when la != lb).
			a := bufA[:la:la]
			b := bufB[:lb:lb]
			copy(a, base[:la])
			copy(b, base[:lb])
			check(a, b)

			minLen := la
			if lb < minLen {
				minLen = lb
			}
			// Differ at every byte index in [0, minLen).
			for pos := 0; pos < minLen; pos++ {
				orig := base[pos]
				for _, dp := range diffPairs {
					a[pos] = dp[0]
					b[pos] = dp[1]
					check(a, b)
				}
				a[pos] = orig
				b[pos] = orig
			}
		}
	}

	// Also verify longer keys (> 33B) with differing bytes at start, middle, and tail.
	for _, length := range []int{40, 48, 64, 128} {
		a := make([]byte, length)
		b := make([]byte, length)
		for i := range a {
			a[i] = byte(i * 7)
			b[i] = a[i]
		}
		check(a, b)
		for _, pos := range []int{0, 3, 7, 8, 15, 16, 23, 24, 31, 32, length - 1} {
			if pos >= length {
				continue
			}
			b[pos] = a[pos] ^ 0x80
			check(a, b)
			b[pos] = a[pos]
		}
	}
}

func TestSearchLeafVarlenShapesParity(t *testing.T) {
	rng := rand.New(rand.NewSource(0x121c3a))

	buildKeys := func(mode string, count int) [][]byte {
		keys := make([][]byte, count)
		switch mode {
		case "12B":
			for i := 0; i < count; i++ {
				k := make([]byte, 12)
				binary.BigEndian.PutUint32(k[:4], uint32(i/4))
				binary.BigEndian.PutUint64(k[4:], uint64(i*3+1))
				keys[i] = k
			}
		case "16B":
			for i := 0; i < count; i++ {
				k := make([]byte, 16)
				hi := uint64(i / 8)
				if i >= count/2 {
					hi |= 1 << 63
				}
				binary.BigEndian.PutUint64(k[:8], hi)
				binary.BigEndian.PutUint64(k[8:], uint64(i*7+5))
				keys[i] = k
			}
		case "20B":
			for i := 0; i < count; i++ {
				k := make([]byte, 20)
				_, _ = rng.Read(k)
				keys[i] = k
			}
		case "32B":
			for i := 0; i < count; i++ {
				k := make([]byte, 32)
				_, _ = rng.Read(k)
				keys[i] = k
			}
		case "64B_shared_prefix":
			prefix := bytes.Repeat([]byte("tenant/0042/col/orders/2026/part-"), 2)[:48]
			for i := 0; i < count; i++ {
				k := make([]byte, 64)
				copy(k[:48], prefix)
				binary.BigEndian.PutUint64(k[48:56], uint64(i/4))
				binary.BigEndian.PutUint64(k[56:64], uint64(i*11+3))
				keys[i] = k
			}
		case "colliding_4B_prefix":
			for i := 0; i < count; i++ {
				k := make([]byte, 16)
				copy(k[:4], []byte{0xde, 0xad, 0xbe, 0xef})
				binary.BigEndian.PutUint32(k[4:8], uint32(i/3))
				binary.BigEndian.PutUint64(k[8:16], uint64(i*13+9))
				keys[i] = k
			}
		case "mixed_varlen":
			lens := []int{0, 1, 3, 4, 7, 8, 9, 12, 15, 16, 17, 20, 24, 31, 32, 48}
			for i := 0; i < count; i++ {
				l := lens[i%len(lens)]
				k := make([]byte, l)
				_, _ = rng.Read(k)
				keys[i] = k
			}
		default:
			t.Fatalf("unknown mode %q", mode)
		}
		sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i], keys[j]) < 0 })
		// Deduplicate strictly.
		out := keys[:0]
		for _, k := range keys {
			if len(out) == 0 || !bytes.Equal(out[len(out)-1], k) {
				out = append(out, k)
			}
		}
		return out
	}

	modes := []string{"12B", "16B", "20B", "32B", "64B_shared_prefix", "colliding_4B_prefix", "mixed_varlen"}
	layouts := []struct {
		name string
		opts BuilderOptions
		ref  func(*Node, []byte) (uint16, bool, error)
	}{
		{name: "ColumnarV2", opts: BuilderOptions{LeafColumnar: true}, ref: scalarSearchLeafColumnarV2Reference},
		{name: "Plain", opts: BuilderOptions{}, ref: scalarSearchLeafPlainReference},
	}

	for _, layout := range layouts {
		for _, mode := range modes {
			t.Run(layout.name+"/"+mode, func(t *testing.T) {
				keys := buildKeys(mode, 64)
				buf := make([]byte, 16*1024)
				b := NewBuilderWithOptions(buf, page.PageTypeLeaf, layout.opts)
				b.SetPageID(7)
				for i, k := range keys {
					if err := b.AddLeafEntry(k, []byte{byte(i)}, FlagInline, page.ValuePtr{}); err != nil {
						t.Fatalf("AddLeafEntry(%d): %v", i, err)
					}
				}
				n := b.Finish()

				// Probe all present keys plus adjacent misses and empty/short/long misses.
				queries := make([][]byte, 0, len(keys)*3+4)
				queries = append(queries, []byte{}, []byte{0x00}, []byte{0xff}, bytes.Repeat([]byte{0xff}, 65))
				for _, k := range keys {
					queries = append(queries, k)
					if len(k) > 0 {
						less := append([]byte(nil), k...)
						if less[len(less)-1] > 0 {
							less[len(less)-1]--
							queries = append(queries, less)
						}
						more := append([]byte(nil), k...)
						if more[len(more)-1] < 0xff {
							more[len(more)-1]++
							queries = append(queries, more)
						}
					}
					queries = append(queries, append(append([]byte(nil), k...), 0x00))
				}

				for _, q := range queries {
					gotIdx, gotFound, gotErr := n.SearchLeaf(q)
					wantIdx, wantFound, wantErr := layout.ref(n, q)
					if gotIdx != wantIdx || gotFound != wantFound || gotErr != wantErr {
						t.Fatalf("query=%x: got (%d,%v,%v) want (%d,%v,%v)", q, gotIdx, gotFound, gotErr, wantIdx, wantFound, wantErr)
					}
				}
			})
		}
	}
}

func buildVarlenBenchNode(b *testing.B, opts BuilderOptions, makeKey func(i int) []byte) (*Node, [][]byte) {
	b.Helper()
	const maxCandidates = 256
	raw := make([][]byte, maxCandidates)
	for i := 0; i < maxCandidates; i++ {
		raw[i] = makeKey(i)
	}
	sort.Slice(raw, func(i, j int) bool { return bytes.Compare(raw[i], raw[j]) < 0 })
	keys := raw[:0]
	for _, k := range raw {
		if len(keys) == 0 || !bytes.Equal(keys[len(keys)-1], k) {
			keys = append(keys, k)
		}
	}

	buf := make([]byte, page.PageSize)
	builder := NewBuilderWithOptions(buf, page.PageTypeLeaf, opts)
	builder.SetPageID(1)
	inserted := make([][]byte, 0, len(keys))
	for i, k := range keys {
		if err := builder.AddLeafEntry(k, nil, FlagPointer, page.ValuePtr{Offset: uint64(i + 1), Length: 64, FileID: 1}); err != nil {
			if err == ErrNodeFull {
				break
			}
			b.Fatalf("AddLeafEntry(%d): %v", i, err)
		}
		inserted = append(inserted, k)
	}
	n := builder.Finish()
	if len(inserted) <= smallSearchThreshold {
		b.Fatalf("expected > %d keys in bench page, got %d", smallSearchThreshold, len(inserted))
	}
	return n, inserted
}

func benchmarkSearchLeafVarlenCase(b *testing.B, opts BuilderOptions, makeKey func(i int) []byte) {
	n, inserted := buildVarlenBenchNode(b, opts, makeKey)
	const queryCount = 1024
	queries := make([][]byte, queryCount)
	rng := rand.New(rand.NewSource(121))
	for i := 0; i < queryCount; i++ {
		base := inserted[rng.Intn(len(inserted))]
		if i&1 == 0 {
			queries[i] = base
		} else {
			miss := append([]byte(nil), base...)
			if len(miss) > 0 {
				miss[len(miss)-1] ^= 0x01
			}
			queries[i] = miss
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	var sink uint16
	for i := 0; i < b.N; i++ {
		idx, _, err := n.SearchLeaf(queries[i&(queryCount-1)])
		if err != nil {
			b.Fatalf("SearchLeaf: %v", err)
		}
		sink ^= idx
	}
	b.StopTimer()
	_ = sink
}

func BenchmarkSearchLeafVarlen(b *testing.B) {
	keyGens := []struct {
		name string
		gen  func(rng *rand.Rand) func(i int) []byte
	}{
		{
			name: "8B",
			gen: func(*rand.Rand) func(int) []byte {
				return func(i int) []byte {
					k := make([]byte, 8)
					binary.BigEndian.PutUint64(k, uint64(i*2))
					return k
				}
			},
		},
		{
			name: "12B_ObjectID",
			gen: func(rng *rand.Rand) func(int) []byte {
				return func(i int) []byte {
					k := make([]byte, 12)
					binary.BigEndian.PutUint32(k[:4], 0x67000000+uint32(i/16))
					_, _ = rng.Read(k[4:])
					return k
				}
			},
		},
		{
			name: "16B_UUID",
			gen: func(rng *rand.Rand) func(int) []byte {
				return func(i int) []byte {
					k := make([]byte, 16)
					_, _ = rng.Read(k)
					return k
				}
			},
		},
		{
			name: "20B_Hash",
			gen: func(rng *rand.Rand) func(int) []byte {
				return func(i int) []byte {
					k := make([]byte, 20)
					_, _ = rng.Read(k)
					return k
				}
			},
		},
		{
			name: "32B_Hash",
			gen: func(rng *rand.Rand) func(int) []byte {
				return func(i int) []byte {
					k := make([]byte, 32)
					_, _ = rng.Read(k)
					return k
				}
			},
		},
		{
			name: "64B_SharedPrefix48",
			gen: func(*rand.Rand) func(int) []byte {
				prefix := []byte("db/prod/tenant-00042/collection/events/2026-12/")
				return func(i int) []byte {
					k := make([]byte, 64)
					copy(k[:len(prefix)], prefix)
					k[47] = 'k'
					binary.BigEndian.PutUint64(k[48:56], uint64(i/8))
					binary.BigEndian.PutUint64(k[56:64], uint64(i*2))
					return k
				}
			},
		},
		{
			name: "16B_CollidingPrefix4B",
			gen: func(*rand.Rand) func(int) []byte {
				return func(i int) []byte {
					k := make([]byte, 16)
					copy(k[:4], []byte{0x42, 0x42, 0x42, 0x42})
					binary.BigEndian.PutUint32(k[4:8], uint32(i/4))
					binary.BigEndian.PutUint64(k[8:16], uint64(i*2))
					return k
				}
			},
		},
		{
			name: "MixedVarlen",
			gen: func(rng *rand.Rand) func(int) []byte {
				lens := []int{6, 8, 12, 16, 20, 28, 32}
				return func(i int) []byte {
					k := make([]byte, lens[i%len(lens)])
					_, _ = rng.Read(k)
					return k
				}
			},
		},
	}

	layouts := []struct {
		name string
		opts BuilderOptions
	}{
		{name: "ColumnarV2", opts: BuilderOptions{LeafColumnar: true}},
		{name: "Plain", opts: BuilderOptions{}},
	}

	for _, layout := range layouts {
		for _, kg := range keyGens {
			b.Run(fmt.Sprintf("%s/%s", layout.name, kg.name), func(b *testing.B) {
				rng := rand.New(rand.NewSource(12100))
				benchmarkSearchLeafVarlenCase(b, layout.opts, kg.gen(rng))
			})
		}
	}
}
