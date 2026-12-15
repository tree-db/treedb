package memtable

import (
	"bytes"
	"fmt"
	"math/rand"
	"slices"
	"testing"
)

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
