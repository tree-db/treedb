package cowbtree

import (
	"bytes"
	"fmt"
	"sort"
	"testing"
)

func bruteLowerBoundMapItems(items []mapPair[string, int], key []byte) (int, bool) {
	for i := range items {
		if c := bytes.Compare([]byte(items[i].key), key); c >= 0 {
			return i, c == 0
		}
	}
	return len(items), false
}

func TestW40_3_SearchStringBytesWithSkip8ExactOracle(t *testing.T) {
	// 1. 16-byte hex keys sharing 8..16 prefix bytes (hits, misses before/between/after).
	const prefix = "0123456789ab"
	keys := make([]string, 0, 128)
	for i := 0; i < 64; i++ {
		keys = append(keys, fmt.Sprintf("%s%04x", prefix, i*2))
	}
	sort.Strings(keys)
	items := make([]mapPair[string, int], len(keys))
	for i, k := range keys {
		items[i] = mapPair[string, int]{key: k, value: i}
	}
	n := &mapNode[string, int]{items: items}

	probes := []string{
		prefix + "0000", // hit first
		prefix + "0001", // miss between
		prefix + "007e", // hit last
		prefix + "007f", // miss after
		"0123456789aa9999",
		"0123456789ac0000",
	}
	for _, skipHint := range []int{0, 4, 8, 9, 10, 12} {
		for _, p := range probes {
			wantIdx, wantOK := bruteLowerBoundMapItems(items, []byte(p))
			// Only pass skipHint when it actually holds across all items and probe.
			hint := skipHint
			if len(p) < hint || p[:hint] != prefix[:hint] {
				hint = 0
			}
			gotIdx, gotOK := searchStringBytesWithSkip(n, []byte(p), hint)
			if gotIdx != wantIdx || gotOK != wantOK {
				t.Fatalf("hex skipHint=%d probe=%q: got=(%d,%v), want=(%d,%v)", hint, p, gotIdx, gotOK, wantIdx, wantOK)
			}
		}
	}

	// 2. Mixed key lengths sharing the 8-byte prefix (shorter, exact expectLen, longer with equal 8B window).
	const mixPref = "abcdefgh"
	mixedKeys := []string{
		mixPref,                    // len 8 == skip(0)+8
		mixPref + "0",              // len 9
		mixPref + "1234",           // len 12 (< expectLen=16)
		mixPref + "1234567",        // len 15 (< expectLen=16)
		mixPref + "12345678",       // len 16 == expectLen
		mixPref + "12345678\x00",   // len 17 > expectLen with equal 8B window!
		mixPref + "12345678z",      // len 17 > expectLen with equal 8B window!
		mixPref + "12345679",       // len 16 > target
		mixPref + "12345679\x00",   // len 17 > expectLen
		mixPref + "zzzzzzzz",       // len 16
		mixPref + "zzzzzzzzzzzzzz", // len 22
	}
	sort.Strings(mixedKeys)
	mixItems := make([]mapPair[string, int], len(mixedKeys))
	for i, k := range mixedKeys {
		mixItems[i] = mapPair[string, int]{key: k, value: i}
	}
	mixNode := &mapNode[string, int]{items: mixItems}

	mixProbes := []string{
		mixPref,
		mixPref + "00000000",
		mixPref + "1234567",
		mixPref + "12345677",
		mixPref + "12345678",
		mixPref + "12345678\x00",
		mixPref + "12345678a",
		mixPref + "12345679",
		mixPref + "zzzzzzzz",
		mixPref + "zzzzzzz{",
	}
	for _, skipHint := range []int{0, 4, 8} {
		for _, p := range mixProbes {
			wantIdx, wantOK := bruteLowerBoundMapItems(mixItems, []byte(p))
			gotIdx, gotOK := searchStringBytesWithSkip(mixNode, []byte(p), skipHint)
			if gotIdx != wantIdx || gotOK != wantOK {
				t.Fatalf("mixed skipHint=%d probe=%q: got=(%d,%v), want=(%d,%v)", skipHint, p, gotIdx, gotOK, wantIdx, wantOK)
			}
		}
	}

	// 3. Exact 8-byte keys (skip==0) and short keys (<8B).
	shortKeys := []string{"", "a", "ab", "abcdefg", "abcdefgh", "abcdefgh\x00", "abcdefgi"}
	sort.Strings(shortKeys)
	shortItems := make([]mapPair[string, int], len(shortKeys))
	for i, k := range shortKeys {
		shortItems[i] = mapPair[string, int]{key: k, value: i}
	}
	shortNode := &mapNode[string, int]{items: shortItems}
	for _, p := range []string{"", "a", "abc", "abcdefg", "abcdefgh", "abcdefgg", "abcdefgh\x00", "abcdefgi", "z"} {
		wantIdx, wantOK := bruteLowerBoundMapItems(shortItems, []byte(p))
		gotIdx, gotOK := searchStringBytesWithSkip(shortNode, []byte(p), 0)
		if gotIdx != wantIdx || gotOK != wantOK {
			t.Fatalf("short probe=%q: got=(%d,%v), want=(%d,%v)", p, gotIdx, gotOK, wantIdx, wantOK)
		}
	}
}
