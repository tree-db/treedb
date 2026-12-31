package memtable

import (
	"bytes"
	"fmt"
	"sort"
	"testing"
)

func bruteLowerBoundDelta(delta []cowDeltaEntry, startIdx int, key []byte) (int, bool) {
	for i := startIdx; i < len(delta); i++ {
		if c := bytes.Compare([]byte(delta[i].key), key); c >= 0 {
			return i, c == 0
		}
	}
	return len(delta), false
}

func TestW40_3_CowDeltaAdvanceFindSkip8ExactOracle(t *testing.T) {
	// 1. 16-byte hex keys sharing 8..16 prefix bytes with advancing startIdx.
	const prefix = "0123456789ab"
	keys := make([]string, 0, 128)
	for i := 0; i < 96; i++ {
		keys = append(keys, fmt.Sprintf("%s%04x", prefix, i*2))
	}
	sort.Strings(keys)
	delta := make([]cowDeltaEntry, len(keys))
	for i, k := range keys {
		delta[i] = cowDeltaEntry{key: k}
	}

	probes := []string{
		prefix + "0000", // hit first
		prefix + "0001", // miss between
		prefix + "0020", // hit mid
		prefix + "0021", // miss mid
		prefix + "00be", // hit last
		prefix + "00bf", // miss after
	}
	for _, skip := range []int{0, 4, 8, 9, 10, 12} {
		for _, startIdx := range []int{0, 1, 2, 17, len(delta) - 2, len(delta) - 1, len(delta)} {
			for _, p := range probes {
				wantIdx, wantOK := bruteLowerBoundDelta(delta, startIdx, []byte(p))
				gotIdx, gotOK := cowDeltaAdvanceFindSkip(delta, startIdx, []byte(p), skip)
				if gotIdx != wantIdx || gotOK != wantOK {
					t.Fatalf("hex skip=%d start=%d probe=%q: got=(%d,%v), want=(%d,%v)", skip, startIdx, p, gotIdx, gotOK, wantIdx, wantOK)
				}
			}
		}
	}

	// 2. Mixed key lengths sharing the 8-byte prefix (shorter, exact expectLen, longer with equal 8B window).
	const mixPref = "abcdefgh"
	mixedKeys := []string{
		mixPref,                    // len 8
		mixPref + "0",              // len 9
		mixPref + "1234",           // len 12
		mixPref + "1234567",        // len 15
		mixPref + "12345678",       // len 16 == expectLen
		mixPref + "12345678\x00",   // len 17 > expectLen with equal 8B window
		mixPref + "12345678z",      // len 17 > expectLen with equal 8B window
		mixPref + "12345679",       // len 16
		mixPref + "12345679\x00",   // len 17
		mixPref + "zzzzzzzz",       // len 16
		mixPref + "zzzzzzzzzzzzzz", // len 22
	}
	sort.Strings(mixedKeys)
	mixDelta := make([]cowDeltaEntry, len(mixedKeys))
	for i, k := range mixedKeys {
		mixDelta[i] = cowDeltaEntry{key: k}
	}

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
	for _, skip := range []int{0, 4, 8} {
		for startIdx := 0; startIdx <= len(mixDelta); startIdx++ {
			for _, p := range mixProbes {
				wantIdx, wantOK := bruteLowerBoundDelta(mixDelta, startIdx, []byte(p))
				gotIdx, gotOK := cowDeltaAdvanceFindSkip(mixDelta, startIdx, []byte(p), skip)
				if gotIdx != wantIdx || gotOK != wantOK {
					t.Fatalf("mixed skip=%d start=%d probe=%q: got=(%d,%v), want=(%d,%v)", skip, startIdx, p, gotIdx, gotOK, wantIdx, wantOK)
				}
			}
		}
	}

	// 3. Exact 8-byte keys (skip==0) and short keys (<8B).
	shortKeys := []string{"", "a", "ab", "abcdefg", "abcdefgh", "abcdefgh\x00", "abcdefgi"}
	sort.Strings(shortKeys)
	shortDelta := make([]cowDeltaEntry, len(shortKeys))
	for i, k := range shortKeys {
		shortDelta[i] = cowDeltaEntry{key: k}
	}
	for startIdx := 0; startIdx <= len(shortDelta); startIdx++ {
		for _, p := range []string{"", "a", "abc", "abcdefg", "abcdefgh", "abcdefgg", "abcdefgh\x00", "abcdefgi", "z"} {
			wantIdx, wantOK := bruteLowerBoundDelta(shortDelta, startIdx, []byte(p))
			gotIdx, gotOK := cowDeltaAdvanceFindSkip(shortDelta, startIdx, []byte(p), 0)
			if gotIdx != wantIdx || gotOK != wantOK {
				t.Fatalf("short start=%d probe=%q: got=(%d,%v), want=(%d,%v)", startIdx, p, gotIdx, gotOK, wantIdx, wantOK)
			}
		}
	}
}
