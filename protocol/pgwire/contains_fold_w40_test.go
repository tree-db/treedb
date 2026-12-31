package pgwire

import (
	"strings"
	"testing"
)

// containsFoldASCIIScalar is the exact pre-W40-4 reference implementation used
// for differential parity checks (including uppercase-first-byte needle behavior).
func containsFoldASCIIScalar(s, needle string) bool {
	if len(needle) == 0 {
		return true
	}
	limit := len(s) - len(needle)
	first := needle[0]
	for i := 0; i <= limit; i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != first {
			continue
		}
		matched := true
		for j := 1; j < len(needle); j++ {
			b := s[i+j]
			if b >= 'A' && b <= 'Z' {
				b += 'a' - 'A'
			}
			if b != needle[j] {
				matched = false
				break
			}
		}
		if matched {
			return true
		}
	}
	return false
}

func TestContainsFoldASCII_W40ParityAndEdgeCases(t *testing.T) {
	cases := []struct {
		s      string
		needle string
		want   bool
	}{
		{"", "", true},
		{"abc", "", true},
		{"", "a", false},
		{"ret", "returning", false},
		{"returning", "returning", true},
		{"RETURNING", "returning", true},
		{"Returning", "returning", true},
		{"rEtUrNiNg", "returning", true},
		{"INSERT INTO t VALUES (1, 'x') RETURNING id", "returning", true},
		{"INSERT INTO t VALUES (1, 'x') returning", "returning", true},
		{"returning INTO t", "returning", true},
		{"INSERT INTO t VALUES (1, 'x')", "returning", false},
		{"SELECT returnin", "returning", false},
		{"rrrreturninReturnIng", "returning", true},
		{"rrrrrrrrrRETURNIN", "returning", false},
		// Exact lowercase-needle contract: uppercase first byte never matches.
		{"ABC", "A", false},
		{"abc", "A", false},
		{"RETURNING", "Returning", false},
		// Uppercase byte inside needle[1:] never matches either.
		{"returning", "rEturning", false},
		// Non-letter first byte paths.
		{"a=1 b=2", "=2", true},
		{"a=1 B=2", "=2", true},
		{"a=1 b=2", "=3", false},
		{"0xAbC", "0abc", false},
		{"0AbC", "0abc", true},
		{"   VALUES (1)", " values", true},
		{"   values (1)", " values", true},
		// Non-ASCII bytes stay untouched (only ASCII 'A'..'Z' fold).
		{"\xc3\x89returning", "returning", true},
		{"\xc3\x89", "\xc3\x89", true},
		{"\xc3\x89", "\xc3\xa9", false},
		// Mixed-case suffix only containing one case of first byte.
		{"aaaaaaaaaaaaaaaaaaR", "r", true},
		{"AAAAAAAAAAAAAAAAAAr", "r", true},
		{"aaaaaaaaaaaaaaaaaa", "r", false},
		{"AAAAAAAAAAAAAAAAAA", "r", false},
		// Match right at the limit boundary (len(s)-len(needle)).
		{"xxxxR", "r", true},
		{"Rxxxx", "r", true},
		{"xxxxrEtUrNiNg", "returning", true},
	}

	for _, tc := range cases {
		got := containsFoldASCII(tc.s, tc.needle)
		ref := containsFoldASCIIScalar(tc.s, tc.needle)
		if got != ref {
			t.Fatalf("containsFoldASCII(%q, %q) = %v, scalar ref = %v", tc.s, tc.needle, got, ref)
		}
		if got != tc.want {
			t.Fatalf("containsFoldASCII(%q, %q) = %v, want %v", tc.s, tc.needle, got, tc.want)
		}
		// Cross-check against stdlib for pure ASCII lowercase needles.
		isASCII := true
		for i := 0; i < len(tc.s); i++ {
			if tc.s[i] >= 0x80 {
				isASCII = false
				break
			}
		}
		for i := 0; isASCII && i < len(tc.needle); i++ {
			if tc.needle[i] >= 0x80 {
				isASCII = false
				break
			}
		}
		if isASCII && tc.needle == strings.ToLower(tc.needle) {
			if stdWant := strings.Contains(strings.ToLower(tc.s), tc.needle); got != stdWant {
				t.Fatalf("containsFoldASCII(%q, %q) = %v, stdlib = %v", tc.s, tc.needle, got, stdWant)
			}
		}
	}
}

func TestContainsFoldASCII_W40AdversarialLinearAndZeroAllocs(t *testing.T) {
	// Mixed-case adversarial input: many lowercase 'r' followed by a single 'R'
	// at the end must stay O(N) without rescanning the suffix for 'R' on every 'r'.
	adv := strings.Repeat("r", 65536) + "R"
	if containsFoldASCII(adv, "returning") {
		t.Fatal("expected false for adversarial input without returning")
	}
	if !containsFoldASCII(adv+"eturning", "returning") {
		t.Fatal("expected true when returning matches at final R")
	}

	// Verify posL absent cache: all uppercase 'R' except no lowercase 'r'.
	allUpper := strings.Repeat("R", 65536)
	if containsFoldASCII(allUpper, "returning") {
		t.Fatal("expected false for all-upper R input")
	}

	// Zero-allocation contract on large INSERT without RETURNING.
	largeInsert := "INSERT INTO t VALUES " + strings.Repeat("(1, 'payload_value_0123456789'),", 6400) + "(2, 'end')"
	allocs := testing.AllocsPerRun(20, func() {
		if containsFoldASCII(largeInsert, "returning") {
			t.Fatal("unexpected returning match")
		}
	})
	if allocs != 0 {
		t.Fatalf("containsFoldASCII allocs/op = %v, want 0", allocs)
	}
}

func BenchmarkContainsFoldASCII_LargeInsert(b *testing.B) {
	largeInsert := "INSERT INTO t VALUES " + strings.Repeat("(1, 'payload_value_0123456789'),", 6400) + "(2, 'end')"
	b.Run("SIMD", func(b *testing.B) {
		b.SetBytes(int64(len(largeInsert)))
		for i := 0; i < b.N; i++ {
			if containsFoldASCII(largeInsert, "returning") {
				b.Fatal("unexpected match")
			}
		}
	})
	b.Run("ScalarRef", func(b *testing.B) {
		b.SetBytes(int64(len(largeInsert)))
		for i := 0; i < b.N; i++ {
			if containsFoldASCIIScalar(largeInsert, "returning") {
				b.Fatal("unexpected match")
			}
		}
	})
}
