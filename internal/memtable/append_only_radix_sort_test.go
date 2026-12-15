package memtable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"slices"
	"testing"
)

func TestAppendOnlyRadixSortEquivalence(t *testing.T) {
	rng := rand.New(rand.NewSource(12345))

	t.Run("u64_random_and_small_prefix", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			n    int
			mask uint64
		}{
			{"small_30", 30, ^uint64(0)},
			{"medium_200", 200, ^uint64(0)},
			{"large_random_4096", 4096, ^uint64(0)},
			{"large_small_range_4096", 4096, 0x0000000000ffffff},
			{"all_equal_512", 512, 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				got := make([]appendOnlySortItem64, tc.n)
				want := make([]appendOnlySortItem64, tc.n)
				for i := 0; i < tc.n; i++ {
					k := rng.Uint64() & tc.mask
					got[i] = appendOnlySortItem64{key: k, idx: i}
					want[i] = got[i]
				}
				sortAppendOnlySortItems64(got)
				slices.SortFunc(want, func(a, b appendOnlySortItem64) int {
					if a.key < b.key {
						return -1
					}
					if a.key > b.key {
						return 1
					}
					return 0
				})
				for i := range want {
					if got[i].key != want[i].key {
						t.Fatalf("idx %d: got=%x want=%x", i, got[i].key, want[i].key)
					}
				}
			})
		}
	})

	t.Run("bytes_variable_and_prefixed", func(t *testing.T) {
		const n = 4096
		got := make([]appendOnlySortItem, n)
		want := make([]appendOnlySortItem, n)
		for i := 0; i < n; i++ {
			var k []byte
			switch i % 4 {
			case 0:
				k = []byte(fmt.Sprintf("shared/prefix/tenant-01/key-%08d", rng.Intn(100000)))
			case 1:
				k = []byte(fmt.Sprintf("shared/prefix/tenant-01/key-%04d", rng.Intn(100)))
			case 2:
				var b [8]byte
				binary.BigEndian.PutUint64(b[:], rng.Uint64())
				k = b[:]
			default:
				k = []byte{}
			}
			got[i] = appendOnlySortItem{key: k, idx: i}
			want[i] = got[i]
		}
		sortAppendOnlySortItems(got)
		slices.SortFunc(want, func(a, b appendOnlySortItem) int {
			return bytes.Compare(a.key, b.key)
		})
		for i := range want {
			if !bytes.Equal(got[i].key, want[i].key) {
				t.Fatalf("idx %d: got=%q want=%q", i, got[i].key, want[i].key)
			}
		}
	})
}

func BenchmarkAppendOnlyRadixVsPdqSort64K(b *testing.B) {
	const n = 65536
	rng := rand.New(rand.NewSource(7))
	base64 := make([]appendOnlySortItem64, n)
	baseBytes := make([]appendOnlySortItem, n)
	for i := 0; i < n; i++ {
		k := rng.Uint64()
		base64[i] = appendOnlySortItem64{key: k, idx: i}
		var kb [8]byte
		binary.BigEndian.PutUint64(kb[:], k)
		baseBytes[i] = appendOnlySortItem{key: kb[:], idx: i}
	}

	b.Run("pdqsort_bytes_8B", func(b *testing.B) {
		work := make([]appendOnlySortItem, n)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			copy(work, baseBytes)
			slices.SortFunc(work, func(a, b appendOnlySortItem) int {
				return bytes.Compare(a.key, b.key)
			})
		}
	})
	b.Run("radix_u64", func(b *testing.B) {
		work := make([]appendOnlySortItem64, n)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			copy(work, base64)
			sortAppendOnlySortItems64(work)
		}
	})
	b.Run("radix_bytes_8B", func(b *testing.B) {
		work := make([]appendOnlySortItem, n)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			copy(work, baseBytes)
			sortAppendOnlySortItems(work)
		}
	})
}

func TestMSDRadixSortAppendOnlyItemsSinglePassLCPAndPingPong(t *testing.T) {
	check := func(t *testing.T, name string, keys [][]byte) {
		t.Helper()
		items := make([]appendOnlySortItem, len(keys))
		want := make([][]byte, len(keys))
		for i, k := range keys {
			items[i] = appendOnlySortItem{key: k, idx: i}
			want[i] = k
		}
		slices.SortFunc(want, bytes.Compare)
		sortAppendOnlySortItems(items)
		for i := range items {
			if !bytes.Equal(items[i].key, want[i]) {
				t.Fatalf("%s: mismatch at %d: got=%q want=%q", name, i, items[i].key, want[i])
			}
		}
	}

	// Empty and small (<= 32)
	check(t, "empty", nil)
	check(t, "single", [][]byte{[]byte("only")})

	// All identical keys (> 32)
	ident := make([][]byte, 64)
	for i := range ident {
		ident[i] = []byte("shared/long/prefix/identical/key/000000")
	}
	check(t, "all_identical", ident)

	// Long shared prefix with variable-length suffixes and exhausted keys at multiple depths
	prefixed := make([][]byte, 0, 512)
	base := []byte("namespace/tenant-0001/collection/orders/")
	for i := 0; i < 200; i++ {
		prefixed = append(prefixed, append(append([]byte(nil), base...), []byte(fmt.Sprintf("%04d/item/%06d", i%7, (i*37)%1000))...))
	}
	for i := 0; i < 40; i++ {
		prefixed = append(prefixed, append([]byte(nil), base...))
		prefixed = append(prefixed, append(append([]byte(nil), base...), []byte(fmt.Sprintf("%04d", i%7))...))
	}
	rng := rand.New(rand.NewSource(42))
	rng.Shuffle(len(prefixed), func(i, j int) { prefixed[i], prefixed[j] = prefixed[j], prefixed[i] })
	check(t, "long_shared_prefix_varlen", prefixed)

	// Large mixed variable-length random keys spanning multiple recursion depths
	mixed := make([][]byte, 8000)
	prefixes := [][]byte{
		[]byte("k/"),
		[]byte("acct/prod/us-east-1/"),
		[]byte("tx/v2/block/00000000/"),
		[]byte(""),
	}
	for i := range mixed {
		p := prefixes[rng.Intn(len(prefixes))]
		tailLen := rng.Intn(40)
		buf := make([]byte, len(p)+tailLen)
		copy(buf, p)
		for j := len(p); j < len(buf); j++ {
			buf[j] = byte(rng.Intn(256))
		}
		mixed[i] = buf
	}
	check(t, "large_mixed_8000", mixed)
}

func BenchmarkMSDRadixSortAppendOnlyItemsVarlenPrefixed(b *testing.B) {
	rng := rand.New(rand.NewSource(7))
	prefixes := [][]byte{
		[]byte("tenant/alpha/records/"),
		[]byte("tenant/bravo/records/"),
		[]byte("tenant/charlie/records/"),
		[]byte("tenant/delta/records/"),
	}
	base := make([]appendOnlySortItem, 16000)
	for i := range base {
		p := prefixes[i%len(prefixes)]
		buf := make([]byte, len(p)+16)
		copy(buf, p)
		for j := len(p); j < len(buf); j++ {
			buf[j] = byte(rng.Intn(256))
		}
		base[i] = appendOnlySortItem{key: buf, idx: i}
	}
	work := make([]appendOnlySortItem, len(base))
	scratch := make([]appendOnlySortItem, len(base))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		copy(work, base)
		msdRadixSortAppendOnlyItems(work, scratch, 0)
	}
}
