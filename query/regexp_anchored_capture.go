package query

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"regexp/syntax"
	"unicode"
	"unicode/utf8"
)

const (
	swarLo01   = uint64(0x0101010101010101)
	swarNLMask = uint64(0x0A0A0A0A0A0A0A0A) // '\n'

	maxAnchoredPrefixAlts     = 8
	maxAnchoredPrefixBytes    = 64
	maxAnchoredOptPrefixBytes = 16
	maxAnchoredCharClassRunes = 8
)

type anchoredPrefixLit struct {
	raw   []byte
	n     int
	w0    uint64
	mask0 uint64
}

// anchoredPrefixCaptureRegexp is a compiled fast-path matcher for anchored
// REGEXP_REPLACE patterns of the structural form:
//
//	^<prefix>(?:<optLit>)?([^<d>]+)<d>.*$   ->   ${1}
//
// where:
//   - <prefix> expands to a small prefix-free set (1..8) of exact case-sensitive
//     byte literals (including empty prefix),
//   - optional trailing <optLit> is a greedy case-sensitive literal (1..16 B)
//     containing no delimiter byte <d>,
//   - capture group 1 is a greedy negated single-byte ASCII class [^<d>]+,
//   - the suffix is the matching single-byte delimiter <d> followed by .*$
//     (with or without (?s)),
//   - and the replacement is exact capture group 1 (${1}).
//
// Patterns outside this structural subset return nil from
// compileAnchoredPrefixCaptureRegexp and execute via Go's stdlib regexp (RE2).
type anchoredPrefixCaptureRegexp struct {
	prefixes       [maxAnchoredPrefixAlts]anchoredPrefixLit
	prefixCount    int
	minPrefixLen   int
	allPrefixesLE8 bool

	optPrefix []byte
	optLen    int
	optU32    uint32

	delim        byte
	delimMask    uint64
	dotMatchesNL bool
}

// compileAnchoredPrefixCaptureRegexp inspects pat's regexp/syntax AST and
// returns a compiled SWAR extractor when (pat, replBytes) is semantically
// equivalent to an anchored single-capture prefix/delimiter extraction.
// Returns nil for all other patterns.
func compileAnchoredPrefixCaptureRegexp(pat string, replBytes []byte) *anchoredPrefixCaptureRegexp {
	if len(replBytes) != 4 || replBytes[0] != '$' || replBytes[1] != '{' || replBytes[2] != '1' || replBytes[3] != '}' {
		return nil
	}
	re, err := syntax.Parse(pat, syntax.Perl)
	if err != nil || re == nil {
		return nil
	}
	elems := flattenSyntaxConcat(re)
	if len(elems) < 3 {
		return nil
	}
	if elems[0].Op != syntax.OpBeginText || elems[len(elems)-1].Op != syntax.OpEndText {
		return nil
	}
	mid := elems[1 : len(elems)-1]

	// Locate the unique capture group (must be Cap == 1, no other captures anywhere).
	capIdx := -1
	for i, e := range mid {
		if e.Op == syntax.OpCapture {
			if capIdx >= 0 || e.Cap != 1 {
				return nil
			}
			capIdx = i
			continue
		}
		if syntaxContainsCapture(e) {
			return nil
		}
	}
	if capIdx < 0 {
		return nil
	}
	capNode := mid[capIdx]
	if len(capNode.Sub) != 1 || syntaxContainsCapture(capNode.Sub[0]) {
		return nil
	}

	// Capture body must be greedy [^d]+ for a single ASCII byte d.
	delim, ok := extractNegatedASCIIBytePlus(capNode.Sub[0])
	if !ok {
		return nil
	}

	// Suffix after capture group must be exact single-byte delim followed by .* (or (?s).*).
	suffixElems := mid[capIdx+1:]
	dotMatchesNL, ok := parseAnchoredDelimStarSuffix(suffixElems, delim)
	if !ok {
		return nil
	}

	// Prefix before capture group: peel an optional greedy literal directly
	// adjacent to ([^d]+) if present (safe to backtrack when it contains no d).
	prefixElems := mid[:capIdx]
	var optPrefix []byte
	if len(prefixElems) > 0 {
		if opt, isOpt := extractTrailingOptLiteral(prefixElems[len(prefixElems)-1], delim); isOpt {
			optPrefix = opt
			prefixElems = prefixElems[:len(prefixElems)-1]
		}
	}

	// Expand remaining prefix elements into a small prefix-free set of exact byte literals.
	alts, ok := expandExactPrefixLiterals(prefixElems, maxAnchoredPrefixAlts)
	if !ok || len(alts) == 0 || len(alts) > maxAnchoredPrefixAlts {
		return nil
	}
	// Deduplicate identical expanded literals while preserving order.
	dedup := alts[:0]
	for _, a := range alts {
		if len(a) > maxAnchoredPrefixBytes {
			return nil
		}
		dup := false
		for _, prev := range dedup {
			if bytes.Equal(prev, a) {
				dup = true
				break
			}
		}
		if !dup {
			dedup = append(dedup, a)
		}
	}
	alts = dedup

	// Prefix-free invariant: when >1 prefix alternative exists, no alternative
	// may be a prefix of another; this guarantees RE2 never needs to backtrack
	// across prefix alternatives.
	for i := 0; i < len(alts); i++ {
		for j := 0; j < len(alts); j++ {
			if i != j && bytes.HasPrefix(alts[j], alts[i]) {
				return nil
			}
		}
	}

	m := &anchoredPrefixCaptureRegexp{
		prefixCount:    len(alts),
		allPrefixesLE8: true,
		optPrefix:      optPrefix,
		optLen:         len(optPrefix),
		delim:          delim,
		delimMask:      uint64(delim) * swarLo01,
		dotMatchesNL:   dotMatchesNL,
	}
	if len(optPrefix) == 4 {
		m.optU32 = binary.LittleEndian.Uint32(optPrefix)
	}
	minLen := len(alts[0])
	for i, raw := range alts {
		if len(raw) < minLen {
			minLen = len(raw)
		}
		if len(raw) > 8 {
			m.allPrefixesLE8 = false
		}
		lit := anchoredPrefixLit{
			raw: raw,
			n:   len(raw),
		}
		if len(raw) > 0 && len(raw) <= 8 {
			var buf [8]byte
			copy(buf[:], raw)
			lit.w0 = binary.LittleEndian.Uint64(buf[:])
			if len(raw) == 8 {
				lit.mask0 = ^uint64(0)
			} else {
				lit.mask0 = (uint64(1) << (uint(len(raw)) * 8)) - 1
			}
		}
		m.prefixes[i] = lit
	}
	m.minPrefixLen = minLen
	return m
}

func flattenSyntaxConcat(re *syntax.Regexp) []*syntax.Regexp {
	if re == nil {
		return nil
	}
	if re.Op == syntax.OpConcat {
		out := make([]*syntax.Regexp, 0, len(re.Sub))
		for _, s := range re.Sub {
			out = append(out, flattenSyntaxConcat(s)...)
		}
		return out
	}
	if re.Op == syntax.OpEmptyMatch {
		return nil
	}
	return []*syntax.Regexp{re}
}

func syntaxContainsCapture(re *syntax.Regexp) bool {
	if re == nil {
		return false
	}
	if re.Op == syntax.OpCapture {
		return true
	}
	for _, s := range re.Sub {
		if syntaxContainsCapture(s) {
			return true
		}
	}
	return false
}

func extractNegatedASCIIBytePlus(re *syntax.Regexp) (byte, bool) {
	if re == nil || re.Op != syntax.OpPlus || re.Flags&syntax.NonGreedy != 0 || len(re.Sub) != 1 {
		return 0, false
	}
	cc := re.Sub[0]
	if cc.Op != syntax.OpCharClass {
		return 0, false
	}
	// Negated single ASCII byte d:
	//   d == 0: [1, MaxRune]
	//   0 < d < 0x80: [0, d-1, d+1, MaxRune]
	if len(cc.Rune) == 2 && cc.Rune[0] == 1 && cc.Rune[1] == unicode.MaxRune {
		return 0, true
	}
	if len(cc.Rune) == 4 &&
		cc.Rune[0] == 0 &&
		cc.Rune[3] == unicode.MaxRune &&
		cc.Rune[1]+2 == cc.Rune[2] {
		d := cc.Rune[1] + 1
		if d > 0 && d < utf8.RuneSelf {
			return byte(d), true
		}
	}
	return 0, false
}

func parseAnchoredDelimStarSuffix(elems []*syntax.Regexp, delim byte) (dotMatchesNL bool, ok bool) {
	if len(elems) != 2 {
		return false, false
	}
	lit := elems[0]
	if lit.Op != syntax.OpLiteral || lit.Flags&syntax.FoldCase != 0 || len(lit.Rune) != 1 || lit.Rune[0] != rune(delim) {
		return false, false
	}
	star := elems[1]
	if star.Op != syntax.OpStar || star.Flags&syntax.NonGreedy != 0 || len(star.Sub) != 1 {
		return false, false
	}
	switch star.Sub[0].Op {
	case syntax.OpAnyCharNotNL:
		return false, true
	case syntax.OpAnyChar:
		return true, true
	default:
		return false, false
	}
}

func runesContainUnsafePrefixRune(runes []rune) bool {
	for _, r := range runes {
		if r == utf8.RuneError || !utf8.ValidRune(r) {
			return true
		}
	}
	return false
}

func extractTrailingOptLiteral(re *syntax.Regexp, delim byte) ([]byte, bool) {
	if re == nil || re.Op != syntax.OpQuest || re.Flags&syntax.NonGreedy != 0 || len(re.Sub) != 1 {
		return nil, false
	}
	sub := re.Sub[0]
	if sub.Op != syntax.OpLiteral || sub.Flags&syntax.FoldCase != 0 || len(sub.Rune) == 0 || runesContainUnsafePrefixRune(sub.Rune) {
		return nil, false
	}
	raw := []byte(string(sub.Rune))
	if len(raw) == 0 || len(raw) > maxAnchoredOptPrefixBytes || bytes.IndexByte(raw, delim) >= 0 {
		return nil, false
	}
	return raw, true
}

func expandExactPrefixLiterals(elems []*syntax.Regexp, maxAlts int) ([][]byte, bool) {
	cur := [][]byte{nil}
	for _, e := range elems {
		piece, ok := expandExactPrefixNode(e, maxAlts)
		if !ok || len(piece) == 0 {
			return nil, false
		}
		if len(cur)*len(piece) > maxAlts {
			return nil, false
		}
		next := make([][]byte, 0, len(cur)*len(piece))
		for _, a := range cur {
			for _, b := range piece {
				if len(a)+len(b) > maxAnchoredPrefixBytes {
					return nil, false
				}
				combined := make([]byte, len(a)+len(b))
				copy(combined, a)
				copy(combined[len(a):], b)
				next = append(next, combined)
			}
		}
		cur = next
	}
	return cur, true
}

func expandExactPrefixNode(re *syntax.Regexp, maxAlts int) ([][]byte, bool) {
	if re == nil {
		return nil, false
	}
	switch re.Op {
	case syntax.OpEmptyMatch:
		return [][]byte{nil}, true
	case syntax.OpLiteral:
		if re.Flags&syntax.FoldCase != 0 || runesContainUnsafePrefixRune(re.Rune) {
			return nil, false
		}
		return [][]byte{[]byte(string(re.Rune))}, true
	case syntax.OpConcat:
		return expandExactPrefixLiterals(re.Sub, maxAlts)
	case syntax.OpQuest:
		if re.Flags&syntax.NonGreedy != 0 || len(re.Sub) != 1 {
			return nil, false
		}
		sub, ok := expandExactPrefixNode(re.Sub[0], maxAlts-1)
		if !ok || len(sub)+1 > maxAlts {
			return nil, false
		}
		out := make([][]byte, 0, len(sub)+1)
		out = append(out, sub...)
		out = append(out, nil)
		return out, true
	case syntax.OpAlternate:
		out := make([][]byte, 0, len(re.Sub))
		for _, s := range re.Sub {
			sub, ok := expandExactPrefixNode(s, maxAlts-len(out))
			if !ok || len(out)+len(sub) > maxAlts {
				return nil, false
			}
			out = append(out, sub...)
		}
		return out, true
	case syntax.OpCharClass:
		if len(re.Rune) == 0 || len(re.Rune)%2 != 0 {
			return nil, false
		}
		var out [][]byte
		for i := 0; i < len(re.Rune); i += 2 {
			lo, hi := re.Rune[i], re.Rune[i+1]
			if lo < 0 || hi >= utf8.RuneSelf || hi-lo+1 > maxAnchoredCharClassRunes {
				return nil, false
			}
			for r := lo; r <= hi; r++ {
				if len(out) >= maxAlts || len(out) >= maxAnchoredCharClassRunes {
					return nil, false
				}
				out = append(out, []byte{byte(r)})
			}
		}
		return out, len(out) > 0
	default:
		return nil, false
	}
}

func (m *anchoredPrefixCaptureRegexp) matchPrefix(src []byte) (int, bool) {
	n := len(src)
	if n < m.minPrefixLen+2 {
		return 0, false
	}
	if m.allPrefixesLE8 && n >= 8 {
		w0 := binary.LittleEndian.Uint64(src[:8])
		p0 := &m.prefixes[0]
		if w0&p0.mask0 == p0.w0 {
			return p0.n, n >= p0.n+2
		}
		if m.prefixCount == 2 {
			p1 := &m.prefixes[1]
			if w0&p1.mask0 == p1.w0 {
				return p1.n, n >= p1.n+2
			}
			return 0, false
		}
		if m.prefixCount == 1 {
			return 0, false
		}
	}
	return m.matchPrefixSlow(src)
}

//go:noinline
func (m *anchoredPrefixCaptureRegexp) matchPrefixSlow(src []byte) (int, bool) {
	n := len(src)
	if m.allPrefixesLE8 && n >= 8 {
		w0 := binary.LittleEndian.Uint64(src[:8])
		for i := 0; i < m.prefixCount; i++ {
			p := &m.prefixes[i]
			if w0&p.mask0 == p.w0 {
				return p.n, n >= p.n+2
			}
		}
		return 0, false
	}
	for i := 0; i < m.prefixCount; i++ {
		p := &m.prefixes[i]
		if bytes.HasPrefix(src, p.raw) {
			return p.n, n >= p.n+2
		}
	}
	return 0, false
}

// ExtractNoNewlineRange evaluates the compiled anchored capture pattern when
// the caller has already verified that src contains no '\n' byte, returning the
// half-open byte range [start, end) within src on match.
func (m *anchoredPrefixCaptureRegexp) ExtractNoNewlineRange(src []byte) (int, int, bool) {
	pos, ok := m.matchPrefix(src)
	if !ok {
		return 0, 0, false
	}
	n := len(src)
	delim := m.delim
	if optLen := m.optLen; optLen > 0 && pos+optLen+1 < n {
		if optLen == 4 {
			if binary.LittleEndian.Uint32(src[pos:pos+4]) == m.optU32 && src[pos+4] != delim {
				pos += 4
			}
		} else if bytes.HasPrefix(src[pos:], m.optPrefix) && src[pos+optLen] != delim {
			pos += optLen
		}
	}
	if src[pos] == delim {
		return 0, 0, false
	}

	// Single tight SWAR scan for the first delim byte after capture start.
	dMask := m.delimMask
	i := pos + 1
	for ; i+8 <= n; i += 8 {
		x := binary.LittleEndian.Uint64(src[i:i+8]) ^ dMask
		if hit := (x - swarLo01) &^ x & swarHighBitMask; hit != 0 {
			return pos, i + (bits.TrailingZeros64(hit) >> 3), true
		}
	}
	for ; i < n; i++ {
		if src[i] == delim {
			return pos, i, true
		}
	}
	return 0, 0, false
}

// ExtractNoNewline evaluates the compiled anchored capture pattern when the
// caller has already verified that src contains no '\n' byte (e.g. via a single
// vectorized bytes.IndexByte(dictArena, '\n') scan across the part's dictionary
// arena), skipping tail newline scanning entirely.
func (m *anchoredPrefixCaptureRegexp) ExtractNoNewline(src []byte) ([]byte, bool) {
	start, end, ok := m.ExtractNoNewlineRange(src)
	if !ok {
		return nil, false
	}
	return src[start:end], true
}

// ExtractRange evaluates the compiled anchored capture pattern with full RE2
// byte-for-byte parity (including tail '\n' rejection when (?s) is not active),
// returning the half-open byte range [start, end) within src on match.
func (m *anchoredPrefixCaptureRegexp) ExtractRange(src []byte) (int, int, bool) {
	pos, delimPos, ok := m.ExtractNoNewlineRange(src)
	if !ok {
		return 0, 0, false
	}
	n := len(src)
	// RE2 '.' without (?s) matches every rune except '\n', and '$' without (?m)
	// matches only end-of-text. Any '\n' after the delimiter prevents a match.
	if !m.dotMatchesNL && delimPos+1 < n {
		j := delimPos + 1
		if n-j <= 32 {
			for ; j+8 <= n; j += 8 {
				x := binary.LittleEndian.Uint64(src[j:j+8]) ^ swarNLMask
				if (x-swarLo01)&^x&swarHighBitMask != 0 {
					return 0, 0, false
				}
			}
			for ; j < n; j++ {
				if src[j] == '\n' {
					return 0, 0, false
				}
			}
		} else if bytes.IndexByte(src[j:], '\n') >= 0 {
			return 0, 0, false
		}
	}
	return pos, delimPos, true
}

// Extract evaluates the compiled anchored capture pattern with full RE2
// byte-for-byte parity (including tail '\n' rejection when (?s) is not active).
func (m *anchoredPrefixCaptureRegexp) Extract(src []byte) ([]byte, bool) {
	start, end, ok := m.ExtractRange(src)
	if !ok {
		return nil, false
	}
	return src[start:end], true
}

// evalAnchoredPrefixCaptureRegexpReplace evaluates REGEXP_REPLACE for any
// compiled anchoredPrefixCaptureRegexp while honoring ByteArena memory limits
// identically to replaceAllRegexpBounded.
func evalAnchoredPrefixCaptureRegexpReplace(m *anchoredPrefixCaptureRegexp, src []byte, arena *ByteArena) (Value, error) {
	capBytes, matched := m.Extract(src)
	if !matched {
		return StringBytesValue(src), nil
	}
	if arena != nil {
		out, err := arena.CopyBytes(capBytes)
		if err != nil {
			return Value{}, err
		}
		return StringBytesValue(out), nil
	}
	return StringBytesValue(bytes.Clone(capBytes)), nil
}
