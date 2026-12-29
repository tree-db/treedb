//go:build arm64 && !purego && !noasm

package query

import (
	"bytes"
	"testing"
)

func TestDictSearch_NEONKernelParity(t *testing.T) {
	ref2 := func(hay []byte, limit, offA, offB int, bA, bB byte) int {
		for i := 0; i < limit; i++ {
			if hay[i+offA] == bA && hay[i+offB] == bB {
				return i
			}
		}
		return -1
	}
	ref3 := func(hay []byte, limit, offA, offB, offC int, bA, bB, bC byte) int {
		for i := 0; i < limit; i++ {
			if hay[i+offA] == bA && hay[i+offB] == bB && hay[i+offC] == bC {
				return i
			}
		}
		return -1
	}

	// Verify zero/sub-16 limit returns -1 safely.
	var small [32]byte
	if got := indexTwoByteNEON(&small[0], 0, 0, 1, 0, 0); got != -1 {
		t.Fatalf("indexTwoByteNEON limit=0: got=%d want=-1", got)
	}
	if got := indexThreeByteNEON(&small[0], 0, 0, 1, 2, 0, 0, 0); got != -1 {
		t.Fatalf("indexThreeByteNEON limit=0: got=%d want=-1", got)
	}

	needles := [][]byte{
		[]byte(".google."),
		[]byte("google"),
		[]byte("Google"),
		[]byte("aaa"),
		[]byte("ab"),
		[]byte("http://www.example.com/path/to/resource.html"),
		[]byte("x_y_z"),
	}
	base := bytes.Repeat([]byte("http://www.example.com/page.html?id=123&ref=blog.org/img/pic.jpg "), 8)

	for _, needle := range needles {
		offA, offB, offC := pickThreeByteOffsets(needle)
		bA, bB, bC := needle[offA], needle[offB], needle[offC]

		// Test every 16-byte-aligned limit around 16, 32, 48, 64, 80, 96, 128, 144.
		for _, limit := range []int{16, 32, 48, 64, 80, 96, 128, 144} {
			bufLen := limit + len(needle)
			buf := make([]byte, bufLen)
			copy(buf, base[:bufLen])

			// All-miss check.
			if got, want := indexTwoByteNEON(&buf[0], limit, offA, offB, bA, bB), ref2(buf, limit, offA, offB, bA, bB); got != want {
				t.Fatalf("2B miss needle=%q limit=%d: got=%d want=%d", needle, limit, got, want)
			}
			if got, want := indexThreeByteNEON(&buf[0], limit, offA, offB, offC, bA, bB, bC), ref3(buf, limit, offA, offB, offC, bA, bB, bC); got != want {
				t.Fatalf("3B miss needle=%q limit=%d: got=%d want=%d", needle, limit, got, want)
			}

			// Single match at every lane in [0, limit), plus an earlier 2-byte-only decoy
			// to exercise lazy 3rd-byte rejection in loop32 and tail16.
			for pos := 0; pos < limit; pos++ {
				trial := append([]byte(nil), buf...)
				if len(needle) >= 3 && pos >= 1 {
					decoy := pos - 1
					trial[decoy+offA] = bA
					trial[decoy+offB] = bB
					if trial[decoy+offC] == bC {
						trial[decoy+offC] = bC ^ 0xFF
					}
				}
				copy(trial[pos:], needle)

				got2 := indexTwoByteNEON(&trial[0], limit, offA, offB, bA, bB)
				want2 := ref2(trial, limit, offA, offB, bA, bB)
				if got2 != want2 {
					t.Fatalf("2B hit needle=%q limit=%d pos=%d: got=%d want=%d", needle, limit, pos, got2, want2)
				}

				got3 := indexThreeByteNEON(&trial[0], limit, offA, offB, offC, bA, bB, bC)
				want3 := ref3(trial, limit, offA, offB, offC, bA, bB, bC)
				if got3 != want3 {
					t.Fatalf("3B hit needle=%q limit=%d pos=%d: got=%d want=%d", needle, limit, pos, got3, want3)
				}
			}

			// Multiple matches in the same 16B/32B chunk: must always return the lowest index.
			for _, pair := range [][2]int{{0, 1}, {0, 15}, {7, 8}, {7, 15}, {8, 15}, {15, 16}, {16, 31}, {31, 32}} {
				p1, p2 := pair[0], pair[1]
				if p2 >= limit {
					continue
				}
				trial := make([]byte, bufLen)
				for i := range trial {
					trial[i] = 0x55
				}
				trial[p1+offA] = bA
				trial[p1+offB] = bB
				trial[p1+offC] = bC
				trial[p2+offA] = bA
				trial[p2+offB] = bB
				trial[p2+offC] = bC
				if got, want := indexTwoByteNEON(&trial[0], limit, offA, offB, bA, bB), ref2(trial, limit, offA, offB, bA, bB); got != want {
					t.Fatalf("2B multi needle=%q limit=%d pair=%v: got=%d want=%d", needle, limit, pair, got, want)
				}
				if got, want := indexThreeByteNEON(&trial[0], limit, offA, offB, offC, bA, bB, bC), ref3(trial, limit, offA, offB, offC, bA, bB, bC); got != want {
					t.Fatalf("3B multi needle=%q limit=%d pair=%v: got=%d want=%d", needle, limit, pair, got, want)
				}
			}
		}
	}

	// Verify prefetchT0Batch8 is safe on nil container pointer as well as nil elements.
	prefetchT0Batch8(nil)
}
