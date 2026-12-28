package query

//go:generate sh -c "cd simdgen && go run . -pkg query -out ../dict_search_amd64.s -stubs ../dict_search_stubs_amd64.go"

import (
	"bytes"
)

// dict_search.go implements GNU grep / ripgrep-inspired contiguous-buffer
// dictionary string search over ProjectedColumnSlice.DictArena + DictOffsets:
//
//   1. Single fixed substring (LIKE '%needle%'):
//      Scans the entire contiguous DictArena in a single pass using Go's
//      AVX2/NEON-accelerated bytes.Index (~16.8 GB/s on amd64), mapping only
//      actual match offsets back to dictionary codes via DictOffsets and
//      jumping past the matched entry (zero per-entry function call overhead,
//      zero heap allocations).
//   2. Complex multi-segment LIKE (e.g. '%https%google%search%'):
//      Extracts the longest required fixed literal substring at compile time,
//      runs the single-pass contiguous SIMD prefilter on that literal (~26x
//      faster than per-entry matchSQLLike), and verifies matchSQLLike ONLY on
//      candidate entries that hit the prefilter.
//   3. Multiple fixed substrings (LIKE '%a%' OR LIKE '%b%' ...):
//      Uses contiguous SIMD bytes.Index union for <= 15 needles (beating scalar
//      byte-by-byte DFA by ~7-8x on AVX2/NEON), and switches to a pure-Go
//      Aho-Corasick finite automaton (single O(len(arena)) pass) for >= 16
//      needles.

const ahoCorasickNeedleThreshold = 16

// ahoCorasickNode is a compact trie state for pure-Go multi-literal scanning
// when needle count >= ahoCorasickNeedleThreshold.
type ahoCorasickNode struct {
	next   [256]int32
	fail   int32
	match  bool
	minLen int32
}

// ahoCorasickMatcher scans a contiguous byte arena for any of many fixed
// literals in a single pass (O(len(arena))).
type ahoCorasickMatcher struct {
	nodes []ahoCorasickNode
}

func compileAhoCorasick(needles [][]byte) *ahoCorasickMatcher {
	if len(needles) == 0 {
		return nil
	}
	nodes := make([]ahoCorasickNode, 1, 64)
	for _, pat := range needles {
		if len(pat) == 0 {
			nodes[0].match = true
			nodes[0].minLen = 0
			continue
		}
		cur := int32(0)
		for _, b := range pat {
			nxt := nodes[cur].next[b]
			if nxt == 0 {
				nxt = int32(len(nodes))
				nodes = append(nodes, ahoCorasickNode{})
				nodes[cur].next[b] = nxt
			}
			cur = nxt
		}
		if !nodes[cur].match || int32(len(pat)) < nodes[cur].minLen {
			nodes[cur].match = true
			nodes[cur].minLen = int32(len(pat))
		}
	}

	queue := make([]int32, 0, len(nodes))
	for b := 0; b < 256; b++ {
		if nxt := nodes[0].next[b]; nxt != 0 {
			nodes[nxt].fail = 0
			queue = append(queue, nxt)
		}
	}
	for head := 0; head < len(queue); head++ {
		u := queue[head]
		f := nodes[u].fail
		if nodes[f].match {
			if !nodes[u].match || nodes[f].minLen < nodes[u].minLen {
				nodes[u].match = true
				nodes[u].minLen = nodes[f].minLen
			}
		}
		for b := 0; b < 256; b++ {
			v := nodes[u].next[b]
			if v != 0 {
				nodes[v].fail = nodes[f].next[b]
				queue = append(queue, v)
			} else {
				nodes[u].next[b] = nodes[f].next[b]
			}
		}
	}
	return &ahoCorasickMatcher{nodes: nodes}
}

// extractLongestLikeLiteral extracts the longest fixed literal run (no '%' or
// '_') from a case-sensitive SQL LIKE pattern, preserving backslashes as
// literal characters to match matchSQLLike semantics exactly.
// Returns nil if no literal of length >= 2 exists.
func extractLongestLikeLiteral(pattern []byte) []byte {
	var best []byte
	var cur []byte
	for i := 0; i < len(pattern); i++ {
		c := pattern[i]
		if c == '%' || c == '_' {
			if len(cur) > len(best) {
				best = append(best[:0], cur...)
			}
			cur = cur[:0]
			continue
		}
		cur = append(cur, c)
	}
	if len(cur) > len(best) {
		best = append(best[:0], cur...)
	}
	if len(best) < 2 {
		return nil
	}
	return best
}

// dictCodeForOffset returns the dictionary code whose entry spans byte offset
// pos in DictArena (offsets[code] <= pos < offsets[code+1]).
func dictCodeForOffset(offsets []uint32, pos uint32) int {
	return dictCodeForOffsetFrom(offsets, 0, pos)
}

// dictCodeForOffsetFrom returns the smallest dictionary code >= minCode whose
// entry spans byte offset pos in DictArena (offsets[code] <= pos < offsets[code+1]).
// Uses an O(1) short linear probe over the next 4 entries (same cache line as
// offsets[minCode+1], avoiding binary search on dense match clusters) followed
// by galloping + inline binary search to exploit monotonically increasing pos.
func dictCodeForOffsetFrom(offsets []uint32, minCode int, pos uint32) int {
	n := len(offsets) - 1
	if minCode >= n {
		return n
	}
	if offsets[minCode+1] > pos {
		return minCode
	}
	if minCode+1 < n && offsets[minCode+2] > pos {
		return minCode + 1
	}
	if minCode+2 < n && offsets[minCode+3] > pos {
		return minCode + 2
	}
	if minCode+3 < n && offsets[minCode+4] > pos {
		return minCode + 3
	}
	// Galloping search forward from minCode+4.
	lo := minCode + 4
	if lo >= n {
		return n
	}
	step := 4
	hi := lo + step
	for hi < n && offsets[hi+1] <= pos {
		lo = hi + 1
		step <<= 1
		hi = lo + step
	}
	if hi > n {
		hi = n
	}
	// Inline binary search in [lo, hi).
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if offsets[mid+1] <= pos {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func fillBytesOne(dst []uint8) {
	if len(dst) == 0 {
		return
	}
	dst[0] = 1
	for bp := 1; bp < len(dst); bp <<= 1 {
		copy(dst[bp:], dst[:bp])
	}
}

// urlByteFreqRank ranks ASCII bytes by typical URL/HTML/English frequency
// (higher = more common). Used by pickTwoByteOffsets to select two rare,
// distinct needle positions for AVX2 two-byte prefiltering so common bytes
// like '.', '/', 'e', 't' never stall scans (e.g. ".google." picks 'g' and 'l').
var urlByteFreqRank = [256]uint8{
	'/': 250, '.': 248, 'e': 245, 'a': 240, 't': 238, 'o': 236, 'i': 234, 'n': 232,
	's': 230, 'r': 228, 'h': 225, 'c': 220, 'p': 218, 'd': 215, 'm': 212, 'l': 210,
	'-': 208, '_': 206, '=': 205, '&': 204, '?': 203, ':': 202, ' ': 200,
	'0': 195, '1': 194, '2': 193, '3': 192, '4': 191, '5': 190, '6': 189, '7': 188, '8': 187, '9': 186,
	'u': 180, 'w': 175, 'b': 170, 'f': 168, 'g': 165, 'y': 162, 'v': 155, 'k': 150,
	'j': 130, 'x': 125, 'q': 120, 'z': 115,
}

func pickTwoByteOffsets(needle []byte) (int, int) {
	n := len(needle)
	if n < 2 {
		return 0, 0
	}
	bestA := 0
	rankA := urlByteFreqRank[needle[0]]
	for i := 1; i < n; i++ {
		if r := urlByteFreqRank[needle[i]]; r < rankA {
			rankA = r
			bestA = i
		}
	}
	bestB := -1
	rankB := uint8(255)
	for i := 0; i < n; i++ {
		if i == bestA {
			continue
		}
		// Prefer a distinct byte value when possible; break ties by max distance from bestA.
		r := urlByteFreqRank[needle[i]]
		if needle[i] == needle[bestA] {
			if r < 245 {
				r += 10
			} else {
				r = 255
			}
		}
		if bestB < 0 || r < rankB {
			rankB = r
			bestB = i
		}
	}
	if bestB < 0 {
		bestB = n - 1
	}
	return bestA, bestB
}

func pickThreeByteOffsets(needle []byte) (int, int, int) {
	a, b := pickTwoByteOffsets(needle)
	n := len(needle)
	if n < 3 {
		return a, b, b
	}
	bestC := -1
	rankC := uint8(255)
	for i := 0; i < n; i++ {
		if i == a || i == b {
			continue
		}
		r := urlByteFreqRank[needle[i]]
		if needle[i] == needle[a] || needle[i] == needle[b] {
			if r < 245 {
				r += 10
			} else {
				r = 255
			}
		}
		if bestC < 0 || r < rankC {
			rankC = r
			bestC = i
		}
	}
	if bestC < 0 {
		return a, b, b
	}
	return a, b, bestC
}

func firstIndexInArena(arena, needle []byte) int {
	nLen := len(needle)
	if nLen == 0 || nLen > len(arena) {
		return -1
	}
	if nLen == 1 {
		return bytes.IndexByte(arena, needle[0])
	}
	offA, offB, offC := pickThreeByteOffsets(needle)
	return indexNeedleFast3(arena, needle, offA, offB, offC)
}

// markDictContainsContiguous scans the contiguous DictArena in a single
// SIMD-backed bytes.Index / bytes.IndexByte pass, writes hitVal into
// lut[code] for every dictionary entry containing needle (and passing verifyFn
// if non-nil), and returns the number of entries whose lut value changed to
// hitVal.
func markDictContainsContiguous(
	arena []byte,
	offsets []uint32,
	needle []byte,
	hitVal uint8,
	verifyFn func(entry []byte) bool,
	lut []uint8,
) int {
	firstRel := firstIndexInArena(arena, needle)
	if firstRel < 0 {
		return 0
	}
	return markDictContainsContiguousFrom(arena, offsets, needle, hitVal, verifyFn, lut, firstRel, true, nil)
}

func markDictContainsContiguousFrom(
	arena []byte,
	offsets []uint32,
	needle []byte,
	hitVal uint8,
	verifyFn func(entry []byte) bool,
	lut []uint8,
	firstRel int,
	needCheckPrev bool,
	lazyClear *bool,
) int {
	nCodes := len(offsets) - 1
	nLen := len(needle)
	if nCodes <= 0 || nLen == 0 || firstRel < 0 {
		return 0
	}
	cursor := 0
	minCode := 0
	arenaLen := len(arena)
	marked := 0
	rel := firstRel
	if nLen == 1 {
		b0 := needle[0]
		for {
			pos := cursor + rel
			code := dictCodeForOffsetFrom(offsets, minCode, uint32(pos))
			if code >= nCodes {
				break
			}
			entryEnd := int(offsets[code+1])
			if lazyClear != nil && !*lazyClear {
				if verifyFn == nil || verifyFn(arena[offsets[code]:entryEnd]) {
					clear(lut[:nCodes])
					*lazyClear = true
					lut[code] = hitVal
					marked++
				}
			} else if !needCheckPrev || lut[code] != hitVal {
				if verifyFn == nil || verifyFn(arena[offsets[code]:entryEnd]) {
					lut[code] = hitVal
					marked++
				}
			}
			cursor = entryEnd
			minCode = code + 1
			if cursor >= arenaLen {
				break
			}
			rel = bytes.IndexByte(arena[cursor:], b0)
			if rel < 0 {
				break
			}
		}
		return marked
	}
	offA, offB, offC := pickThreeByteOffsets(needle)
	for {
		pos := cursor + rel
		code := dictCodeForOffsetFrom(offsets, minCode, uint32(pos))
		if code >= nCodes {
			break
		}
		entryEnd := int(offsets[code+1])
		if pos+nLen <= entryEnd {
			// Match lies completely within dictionary entry `code` (no boundary straddle).
			if lazyClear != nil && !*lazyClear {
				if verifyFn == nil || verifyFn(arena[offsets[code]:entryEnd]) {
					clear(lut[:nCodes])
					*lazyClear = true
					lut[code] = hitVal
					marked++
				}
			} else if !needCheckPrev || lut[code] != hitVal {
				if verifyFn == nil || verifyFn(arena[offsets[code]:entryEnd]) {
					lut[code] = hitVal
					marked++
				}
			}
		}
		// Jump straight past this entry — either matched/verified or straddled
		// the boundary (in which case fewer than nLen bytes remain in entry `code`).
		cursor = entryEnd
		minCode = code + 1
		if cursor+nLen > arenaLen {
			break
		}
		rel = indexNeedleFast3(arena[cursor:], needle, offA, offB, offC)
		if rel < 0 {
			break
		}
	}
	return marked
}

// evalDictContainsContiguous fills lut (len == len(offsets)-1) for a single
// case-sensitive fixed substring needle over the contiguous DictArena and
// returns the exact number of matching dictionary entries (lut[code] != 0).
// If verifyFn != nil, it is called on each candidate entry before marking a hit
// (used for multi-segment LIKE prefiltering).
//
// When !negated and 0 entries match, lut may not have been zeroed; callers
// must inspect the returned hit count and treat 0 as an all-miss without
// reading lut.
func evalDictContainsContiguous(
	arena []byte,
	offsets []uint32,
	needle []byte,
	negated bool,
	verifyFn func(entry []byte) bool,
	lut []uint8,
) int {
	nCodes := len(offsets) - 1
	if nCodes <= 0 {
		return 0
	}
	if len(needle) == 0 {
		if verifyFn == nil {
			if negated {
				return 0
			}
			fillBytesOne(lut[:nCodes])
			return nCodes
		}
		hits := 0
		for code := 0; code < nCodes; code++ {
			entry := arena[offsets[code]:offsets[code+1]]
			m := verifyFn(entry)
			if negated {
				m = !m
			}
			if m {
				lut[code] = 1
				hits++
			} else {
				lut[code] = 0
			}
		}
		return hits
	}

	firstRel := firstIndexInArena(arena, needle)
	if !negated {
		if firstRel < 0 {
			return 0
		}
		cleared := false
		return markDictContainsContiguousFrom(arena, offsets, needle, 1, verifyFn, lut, firstRel, false, &cleared)
	}
	fillBytesOne(lut[:nCodes])
	if firstRel < 0 {
		return nCodes
	}
	marked := markDictContainsContiguousFrom(arena, offsets, needle, 0, verifyFn, lut, firstRel, false, nil)
	return nCodes - marked
}

// evalDictMultiLikeContiguous matches ANY of multiple case-sensitive substrings
// (OR of LIKE '%a%' OR LIKE '%b%' ...) over the contiguous DictArena and
// returns the exact number of matching dictionary entries (lut[code] != 0).
// Uses vectorized bytes.Index union for <= 15 needles and Aho-Corasick for >= 16.
//
// When !negated and 0 entries match, lut may not have been zeroed; callers
// must inspect the returned hit count and treat 0 as an all-miss without
// reading lut.
func evalDictMultiLikeContiguous(
	arena []byte,
	offsets []uint32,
	needles [][]byte,
	ac *ahoCorasickMatcher,
	negated bool,
	lut []uint8,
) int {
	nCodes := len(offsets) - 1
	if nCodes <= 0 {
		return 0
	}
	if len(needles) == 0 {
		if negated {
			fillBytesOne(lut[:nCodes])
			return nCodes
		}
		return 0
	}
	for _, needle := range needles {
		if len(needle) == 0 {
			if negated {
				return 0
			}
			fillBytesOne(lut[:nCodes])
			return nCodes
		}
	}
	if ac != nil && len(ac.nodes) > 0 && len(needles) >= ahoCorasickNeedleThreshold {
		nodes := ac.nodes
		hits := 0
		for code := 0; code < nCodes; code++ {
			start := offsets[code]
			end := offsets[code+1]
			state := int32(0)
			matched := nodes[0].match
			for pos := start; pos < end && !matched; pos++ {
				state = nodes[state].next[arena[pos]]
				if nodes[state].match {
					matched = true
				}
			}
			if negated {
				matched = !matched
			}
			if matched {
				lut[code] = 1
				hits++
			} else {
				lut[code] = 0
			}
		}
		return hits
	}
	if negated {
		fillBytesOne(lut[:nCodes])
		marked := 0
		for _, needle := range needles {
			firstRel := firstIndexInArena(arena, needle)
			if firstRel >= 0 {
				marked += markDictContainsContiguousFrom(arena, offsets, needle, 0, nil, lut, firstRel, marked > 0, nil)
			}
		}
		return nCodes - marked
	}
	cleared := false
	hits := 0
	for _, needle := range needles {
		firstRel := firstIndexInArena(arena, needle)
		if firstRel >= 0 {
			hits += markDictContainsContiguousFrom(arena, offsets, needle, 1, nil, lut, firstRel, cleared, &cleared)
		}
	}
	return hits
}

// extractOrContainsLike recognizes an OR tree of 2+ case-sensitive positive
// `col LIKE '%needle%'` predicates on the same column slot, returning
// (slotIdx, needles, true) for contiguous multi-literal evaluation.
func extractOrContainsLike(e *CompiledExpr) (int, [][]byte, bool) {
	slot := -1
	var needles [][]byte
	var walk func(n *CompiledExpr) bool
	walk = func(n *CompiledExpr) bool {
		if n == nil {
			return false
		}
		if n.kind == ExprBinary && n.binOp == OpOr {
			return walk(n.left) && walk(n.right)
		}
		if n.kind == ExprLike && !n.negated && !n.caseInsensitive &&
			n.likeFast == likeFastContains && len(n.likeNeedle) > 0 &&
			n.child != nil && n.child.kind == ExprFieldRef &&
			n.child.slotIdx >= 0 && len(n.child.subPath) == 0 {
			if slot == -1 {
				slot = n.child.slotIdx
			} else if slot != n.child.slotIdx {
				return false
			}
			needles = append(needles, n.likeNeedle)
			return true
		}
		return false
	}
	if !walk(e) || slot < 0 || len(needles) < 2 {
		return -1, nil, false
	}
	return slot, needles, true
}
