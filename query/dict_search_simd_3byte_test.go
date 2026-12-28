//go:build amd64 && !purego && !noasm

package query

import (
	"bytes"
	"testing"

	"github.com/klauspost/cpuid/v2"
)

func TestDictSearch_ThreeByteAndAVX512Parity(t *testing.T) {
	needles := [][]byte{
		[]byte(".google."),
		[]byte("google"),
		[]byte("Google"),
		[]byte("aaa"),
		[]byte("ab"),
		[]byte("http://www.example.com/path/to/resource.html"),
		[]byte("x_y_z"),
	}
	base := bytes.Repeat([]byte("http://www.example.com/page.html?id=123&ref=blog.org/img/pic.jpg "), 16)

	for _, needle := range needles {
		offA, offB, offC := pickThreeByteOffsets(needle)
		if offA < 0 || offA >= len(needle) || offB < 0 || offB >= len(needle) || offC < 0 || offC >= len(needle) {
			t.Fatalf("needle=%q: invalid offsets (%d,%d,%d)", needle, offA, offB, offC)
		}

		// Test direct assembly kernels against a simple reference scan on bulkLimit-aligned slices.
		buf := make([]byte, 320)
		copy(buf, base[:len(buf)])
		for _, pos := range []int{0, 1, 15, 31, 32, 33, 63, 64, 65, 127, 128, 129, 191, 192, 255} {
			if pos+len(needle) > len(buf) {
				continue
			}
			trial := append([]byte(nil), buf...)
			copy(trial[pos:], needle)
			total := len(trial) - len(needle) + 1

			if cpuid.CPU.Supports(cpuid.AVX2) && total >= 32 {
				lim := total &^ 31
				if len(needle) >= 3 {
					rel := indexThreeByteAVX2(&trial[0], lim, offA, offB, offC, needle[offA], needle[offB], needle[offC])
					if pos < lim && (rel < 0 || rel > pos) {
						t.Fatalf("AVX2 3B needle=%q pos=%d lim=%d: got=%d", needle, pos, lim, rel)
					}
					if rel >= 0 && (trial[rel+offA] != needle[offA] || trial[rel+offB] != needle[offB] || trial[rel+offC] != needle[offC]) {
						t.Fatalf("AVX2 3B needle=%q pos=%d: invalid candidate %d", needle, pos, rel)
					}
				}
			}

			if cpuid.CPU.Supports(cpuid.AVX512BW) && total >= 64 {
				lim := total &^ 63
				rel2 := indexTwoByteAVX512(&trial[0], lim, offA, offB, needle[offA], needle[offB])
				if pos < lim && (rel2 < 0 || rel2 > pos) {
					t.Fatalf("AVX512 2B needle=%q pos=%d lim=%d: got=%d", needle, pos, lim, rel2)
				}
				if rel2 >= 0 && (trial[rel2+offA] != needle[offA] || trial[rel2+offB] != needle[offB]) {
					t.Fatalf("AVX512 2B needle=%q pos=%d: invalid candidate %d", needle, pos, rel2)
				}
				if len(needle) >= 3 {
					rel3 := indexThreeByteAVX512(&trial[0], lim, offA, offB, offC, needle[offA], needle[offB], needle[offC])
					if pos < lim && (rel3 < 0 || rel3 > pos) {
						t.Fatalf("AVX512 3B needle=%q pos=%d lim=%d: got=%d", needle, pos, lim, rel3)
					}
					if rel3 >= 0 && (trial[rel3+offA] != needle[offA] || trial[rel3+offB] != needle[offB] || trial[rel3+offC] != needle[offC]) {
						t.Fatalf("AVX512 3B needle=%q pos=%d: invalid candidate %d", needle, pos, rel3)
					}
				}
			}
		}

		// End-to-end indexNeedleFast parity across all-miss lengths and every hit offset.
		for _, n := range []int{0, 1, 2, 31, 32, 33, 63, 64, 65, 127, 128, 129, 191, 192, 255, 256, 257, len(base)} {
			if got, want := indexNeedleFast(base[:n], needle, offA, offB), bytes.Index(base[:n], needle); got != want {
				t.Fatalf("miss needle=%q len=%d: got=%d want=%d", needle, n, got, want)
			}
		}
		// Match placed past the 128-byte loop boundary and in the 64-byte tail.
		for pos := 0; pos+len(needle) <= 280; pos++ {
			trial := make([]byte, 280)
			copy(trial, base[:280])
			copy(trial[pos:], needle)
			if got, want := indexNeedleFast(trial, needle, offA, offB), bytes.Index(trial, needle); got != want {
				t.Fatalf("hit needle=%q pos=%d: got=%d want=%d", needle, pos, got, want)
			}
		}
	}
}
