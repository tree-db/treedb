package query

import (
	"testing"
	"unsafe"
)

func TestRadixEntryStrSizeAndH3Fingerprint(t *testing.T) {
	if got := unsafe.Sizeof(radixEntryStr{}); got != radixEntryStrBytes {
		t.Fatalf("unsafe.Sizeof(radixEntryStr{}) = %d, want %d (must fit h3 in existing padding)", got, radixEntryStrBytes)
	}
}

func TestRadixHashInt64Pair0DispersionAndOrderSensitivity(t *testing.T) {
	// Order sensitivity: (a, b) != (b, a) for distinct pairs.
	for i := int64(1); i <= 100; i++ {
		if radixHashInt64Pair0(i, i+1) == radixHashInt64Pair0(i+1, i) {
			t.Fatalf("radixHashInt64Pair0(%d, %d) collided with swapped pair", i, i+1)
		}
	}

	// Verify top 10 partition bits (1024 partitions) have near-uniform dispersion
	// on sequential and skewed pairs.
	const numParts = 1024
	var counts [numParts]int
	const total = 65536
	for i := int64(0); i < total; i++ {
		h := radixHashInt64Pair0(i, i>>4)
		counts[h>>54]++
	}
	expected := total / numParts // 64
	for p, c := range counts {
		if c < expected/3 || c > expected*3 {
			t.Fatalf("partition %d count=%d out of reasonable uniformity bounds around %d", p, c, expected)
		}
	}
}

func BenchmarkRadixHashInt64Pair0(b *testing.B) {
	var sink uint64
	for i := 0; i < b.N; i++ {
		sink ^= radixHashInt64Pair0(int64(i), int64(i*17+3))
	}
	if sink == 0xdeadbeef {
		b.Fatal(sink)
	}
}
