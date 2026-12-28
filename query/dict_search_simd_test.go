package query

import (
	"bytes"
	"testing"
)

func TestIndexNeedleFastParity(t *testing.T) {
	needles := [][]byte{
		[]byte("google"),
		[]byte(".google."),
		[]byte("Google"),
		[]byte("aa"),
		[]byte("ab"),
		[]byte("http://www.example.com/path/to/resource.html"),
		[]byte("z"),
	}
	base := bytes.Repeat([]byte("http://www.example.com/page.html?id=123&ref=blog.org/img/pic.jpg "), 200)

	for _, needle := range needles {
		offA, offB := pickTwoByteOffsets(needle)
		// 1. All-miss across many lengths (0..130 and full base).
		for _, n := range []int{0, 1, 2, 15, 31, 32, 33, 63, 64, 65, 127, 128, 129, len(base)} {
			got := indexNeedleFast(base[:n], needle, offA, offB)
			want := bytes.Index(base[:n], needle)
			if got != want {
				t.Fatalf("miss needle=%q len=%d: got=%d want=%d", needle, n, got, want)
			}
		}
		// 2. Hit placed at every offset around 32-byte SIMD boundaries and tail.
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
		}
	}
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
