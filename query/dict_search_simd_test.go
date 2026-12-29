package query

import (
	"bytes"
	"testing"
)

func TestIndexNeedleFastParity(t *testing.T) {
	needles := [][]byte{
		[]byte(""),
		[]byte("google"),
		[]byte(".google."),
		[]byte("Google"),
		[]byte("aa"),
		[]byte("ab"),
		[]byte("aaa"),
		[]byte("x_y_z"),
		[]byte("http://www.example.com/path/to/resource.html"),
		[]byte("z"),
	}
	base := bytes.Repeat([]byte("http://www.example.com/page.html?id=123&ref=blog.org/img/pic.jpg "), 200)

	for _, needle := range needles {
		offA, offB := pickTwoByteOffsets(needle)
		offA3, offB3, offC3 := pickThreeByteOffsets(needle)
		// 1. All-miss across many lengths (0..130 and full base, covering 16B/32B/64B boundaries).
		for _, n := range []int{0, 1, 2, 15, 16, 17, 31, 32, 33, 47, 48, 49, 63, 64, 65, 127, 128, 129, len(base)} {
			got := indexNeedleFast(base[:n], needle, offA, offB)
			want := bytes.Index(base[:n], needle)
			if got != want {
				t.Fatalf("miss needle=%q len=%d: got=%d want=%d", needle, n, got, want)
			}
			got3 := indexNeedleFast3(base[:n], needle, offA3, offB3, offC3)
			if got3 != want {
				t.Fatalf("miss3 needle=%q len=%d: got=%d want=%d", needle, n, got3, want)
			}
		}
		// 2. Hit placed at every offset around 16/32/64-byte SIMD boundaries and tail.
		buf := make([]byte, 200)
		copy(buf, base[:200])
		for pos := 0; pos+len(needle) <= len(buf); pos++ {
			trial := append([]byte(nil), buf...)
			copy(trial[pos:], needle)
			got := indexNeedleFast(trial, needle, offA, offB)
			want := bytes.Index(trial, needle)
			if got != want {
				t.Fatalf("hit needle=%q pos=%d: got=%d want=%d", needle, pos, got, want)
			}
			got3 := indexNeedleFast3(trial, needle, offA3, offB3, offC3)
			if got3 != want {
				t.Fatalf("hit3 needle=%q pos=%d: got=%d want=%d", needle, pos, got3, want)
			}
		}
	}
}

func TestPrefetchReadBatch8(t *testing.T) {
	// All-nil elements must be a safe non-faulting no-op.
	var allNil [8]*byte
	prefetchReadBatch8(&allNil)

	// Mixed nil and valid pointers across cache lines.
	var buf [256]byte
	mixed := [8]*byte{nil, &buf[0], nil, &buf[16], &buf[64], nil, &buf[128], &buf[255]}
	prefetchReadBatch8(&mixed)

	// All non-nil pointers.
	allValid := [8]*byte{&buf[0], &buf[32], &buf[64], &buf[96], &buf[128], &buf[160], &buf[192], &buf[224]}
	prefetchReadBatch8(&allValid)
}

func BenchmarkIndexNeedleFast_DotGoogleDot(b *testing.B) {
	arena := bytes.Repeat([]byte("http://www.example.com/page.html?id=123&ref=blog.org/img/pic.jpg\n"), 16384)
	needle := []byte(".google.")
	offA, offB := pickTwoByteOffsets(needle)

	b.Run("AVX2_TwoByte", func(b *testing.B) {
		b.SetBytes(int64(len(arena)))
		for i := 0; i < b.N; i++ {
			if indexNeedleFast(arena, needle, offA, offB) >= 0 {
				b.Fatal("unexpected hit")
			}
		}
	})
	b.Run("Stdlib_bytesIndex", func(b *testing.B) {
		b.SetBytes(int64(len(arena)))
		for i := 0; i < b.N; i++ {
			if bytes.Index(arena, needle) >= 0 {
				b.Fatal("unexpected hit")
			}
		}
	})
}

func TestIndexNeedleFastRepetitiveFallback(t *testing.T) {
	// Repetitive input where both selected needle bytes match at every offset.
	arena := bytes.Repeat([]byte{'b'}, 128<<10)
	needle := append(bytes.Repeat([]byte{'b'}, 4095), 'a')
	offA, offB := pickTwoByteOffsets(needle)
	if got := indexNeedleFast(arena, needle, offA, offB); got != -1 {
		t.Fatalf("got=%d want=-1 on non-matching repetitive arena", got)
	}
	// Place a real match past the false-positive fallback boundary.
	targetPos := 100 << 10
	copy(arena[targetPos:], needle)
	if got := indexNeedleFast(arena, needle, offA, offB); got != targetPos {
		t.Fatalf("got=%d want=%d on matching repetitive arena", got, targetPos)
	}
}

func BenchmarkIndexNeedleFast_AdversarialRepetitive(b *testing.B) {
	arena := bytes.Repeat([]byte{'b'}, 1<<20)
	needle := append(bytes.Repeat([]byte{'b'}, 4095), 'a')
	offA, offB := pickTwoByteOffsets(needle)
	b.Run("AVX2_WithDensityFallback", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if indexNeedleFast(arena, needle, offA, offB) != -1 {
				b.Fatal("unexpected hit")
			}
		}
	})
	b.Run("Stdlib_bytesIndex", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if bytes.Index(arena, needle) != -1 {
				b.Fatal("unexpected hit")
			}
		}
	})
}
