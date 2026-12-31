package query

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"sync"
	"sync/atomic"
	"unicode/utf8"
	"unsafe"

	"github.com/zeebo/xxh3"
	"treedb.dev/collections"
)

// ============================================================================
// Dictionary Column Access Helpers (supports Flat DictArena+DictOffsets,
// DictBytes, and Dict slices)
// ============================================================================

func colDictCodesLen(col *collections.ProjectedColumnSlice) int {
	if len(col.DictCodesU32) > 0 {
		return len(col.DictCodesU32)
	}
	return len(col.DictCodes)
}

func colDictCodeAt(col *collections.ProjectedColumnSlice, r int) (int64, bool) {
	if r < len(col.DictCodesU32) {
		return int64(col.DictCodesU32[r]), true
	}
	if r < len(col.DictCodes) {
		return col.DictCodes[r], true
	}
	return 0, false
}

func isDictStringColumn(col *collections.ProjectedColumnSlice, rows int) bool {
	return col.Kind == collections.ProjectedColumnString &&
		(col.DictBytes != nil || len(col.DictOffsets) > 1 || col.Dict != nil) &&
		(len(col.DictCodesU32) == rows || len(col.DictCodes) == rows)
}

func dictColumnLen(col *collections.ProjectedColumnSlice) int {
	if col.DictBytes != nil {
		return len(col.DictBytes)
	}
	if len(col.DictOffsets) > 1 {
		return len(col.DictOffsets) - 1
	}
	if col.Dict != nil {
		return len(col.Dict)
	}
	if len(col.DictRuneLens) > 0 {
		return len(col.DictRuneLens)
	}
	return len(col.DictByteLens)
}

func dictColumnBytesAt(col *collections.ProjectedColumnSlice, code int) []byte {
	if col.DictBytes != nil {
		return col.DictBytes[code]
	}
	if len(col.DictOffsets) > 1 {
		return col.DictArena[col.DictOffsets[code]:col.DictOffsets[code+1]]
	}
	return []byte(col.Dict[code])
}

// isAllASCIIBytes32 reports whether every byte in b is < utf8.RuneSelf (0x80)
// using a 32-byte-unrolled SWAR OR-reduction scan.
func isAllASCIIBytes32(b []byte) bool {
	n := len(b)
	i := 0
	for ; i+32 <= n; i += 32 {
		w := binary.LittleEndian.Uint64(b[i:i+8]) |
			binary.LittleEndian.Uint64(b[i+8:i+16]) |
			binary.LittleEndian.Uint64(b[i+16:i+24]) |
			binary.LittleEndian.Uint64(b[i+24:i+32])
		if w&swarHighBitMask != 0 {
			return false
		}
	}
	for ; i+8 <= n; i += 8 {
		if binary.LittleEndian.Uint64(b[i:i+8])&swarHighBitMask != 0 {
			return false
		}
	}
	for ; i < n; i++ {
		if b[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

// dictRuneCountBytes returns the exact same rune count as utf8.RuneCount(b),
// using a 32-byte-unrolled SWAR ASCII fast path followed by a validated SWAR
// UTF-8 counter on non-ASCII bytes (falling back to utf8.RuneCount only on
// invalid/truncated UTF-8 sequences for 100% exact parity).
func dictRuneCountBytes(b []byte) int {
	n := len(b)
	i := 0
	for ; i+32 <= n; i += 32 {
		w := binary.LittleEndian.Uint64(b[i:i+8]) |
			binary.LittleEndian.Uint64(b[i+8:i+16]) |
			binary.LittleEndian.Uint64(b[i+16:i+24]) |
			binary.LittleEndian.Uint64(b[i+24:i+32])
		if w&swarHighBitMask != 0 {
			return i + dictRuneCountUTF8(b[i:])
		}
	}
	for ; i+8 <= n; i += 8 {
		if binary.LittleEndian.Uint64(b[i:i+8])&swarHighBitMask != 0 {
			return i + dictRuneCountUTF8(b[i:])
		}
	}
	for ; i < n; i++ {
		if b[i] >= utf8.RuneSelf {
			return i + dictRuneCountUTF8(b[i:])
		}
	}
	return n
}

// dictRuneCountUTF8 counts UTF-8 runes in b using validated 8-byte SWAR runs
// for ASCII and consecutive 2-byte UTF-8 sequences (e.g., Cyrillic, Greek,
// Latin-extended, Arabic, Hebrew) plus tight inline validation for 2/3/4-byte
// sequences. Any invalid or truncated byte immediately delegates to
// utf8.RuneCount(b[i:]) to guarantee 100% exact parity on malformed UTF-8.
func dictRuneCountUTF8(b []byte) int {
	const (
		utf8PairTopMask   = uint64(0xC0E0C0E0C0E0C0E0)
		utf8PairTopTarget = uint64(0x80C080C080C080C0)
		utf8PairLow5Mask  = uint64(0x001F001F001F001F)
		utf8PairGe2Bias   = uint64(0x007E007E007E007E)
		utf8PairBit7Mask  = uint64(0x0080008000800080)
	)
	n := len(b)
	count := 0
	i := 0
	for i < n {
		c := b[i]
		if c < utf8.RuneSelf {
			count++
			i++
			if i < n && b[i] < utf8.RuneSelf {
				for i+8 <= n && binary.LittleEndian.Uint64(b[i:i+8])&swarHighBitMask == 0 {
					count += 8
					i += 8
				}
				for i < n && b[i] < utf8.RuneSelf {
					count++
					i++
				}
			}
			continue
		}
		if c < 0xE0 {
			// 8-byte SWAR fast path: 4 consecutive valid 2-byte UTF-8 runes
			// (even bytes in 0xC2..0xDF, odd bytes in 0x80..0xBF).
			if i+8 <= n {
				for i+8 <= n {
					w := binary.LittleEndian.Uint64(b[i : i+8])
					if w&utf8PairTopMask != utf8PairTopTarget ||
						((w&utf8PairLow5Mask)+utf8PairGe2Bias)&utf8PairBit7Mask != utf8PairBit7Mask {
						break
					}
					count += 4
					i += 8
				}
				if i >= n {
					break
				}
				c = b[i]
				if c < utf8.RuneSelf || c >= 0xE0 {
					continue
				}
			}
			// Valid 2-byte sequence tail: 0xC2..0xDF followed by 0x80..0xBF.
			if c >= 0xC2 && i+1 < n && b[i+1]&0xC0 == 0x80 {
				count++
				i += 2
				for i+1 < n && b[i] >= 0xC2 && b[i] < 0xE0 && b[i+1]&0xC0 == 0x80 {
					count++
					i += 2
				}
				continue
			}
			return count + utf8.RuneCount(b[i:])
		}
		if c < 0xF0 {
			// Valid 3-byte sequence:
			//   E0: A0..BF, 80..BF
			//   E1..EC, EE..EF: 80..BF, 80..BF
			//   ED: 80..9F, 80..BF (rejects UTF-16 surrogates U+D800..U+DFFF)
			if i+2 < n {
				c1 := b[i+1]
				c2 := b[i+2]
				if (c1&0xC0 == 0x80) && (c2&0xC0 == 0x80) &&
					(c != 0xE0 || c1 >= 0xA0) &&
					(c != 0xED || c1 < 0xA0) {
					count++
					i += 3
					continue
				}
			}
			return count + utf8.RuneCount(b[i:])
		}
		// Valid 4-byte sequence:
		//   F0: 90..BF, 80..BF, 80..BF
		//   F1..F3: 80..BF, 80..BF, 80..BF
		//   F4: 80..8F, 80..BF, 80..BF (rejects > U+10FFFF)
		if c <= 0xF4 && i+3 < n {
			c1 := b[i+1]
			c2 := b[i+2]
			c3 := b[i+3]
			if (c1&0xC0 == 0x80) && (c2&0xC0 == 0x80) && (c3&0xC0 == 0x80) &&
				(c != 0xF0 || c1 >= 0x90) &&
				(c != 0xF4 || c1 < 0x90) {
				count++
				i += 4
				continue
			}
		}
		return count + utf8.RuneCount(b[i:])
	}
	return count
}

func dictRuneCountString(s string) int {
	if len(s) == 0 {
		return 0
	}
	return dictRuneCountBytes(unsafe.Slice(unsafe.StringData(s), len(s)))
}

// dictRuneCountValidUTF8Bytes returns the exact UTF-8 rune count of b when b
// is already known to be valid UTF-8, counting continuation bytes (0x80..0xBF)
// via branchless 32-byte-unrolled SWAR POPCNT.
func dictRuneCountValidUTF8Bytes(b []byte) int {
	n := len(b)
	cont := 0
	i := 0
	for ; i+32 <= n; i += 32 {
		w0 := binary.LittleEndian.Uint64(b[i : i+8])
		w1 := binary.LittleEndian.Uint64(b[i+8 : i+16])
		w2 := binary.LittleEndian.Uint64(b[i+16 : i+24])
		w3 := binary.LittleEndian.Uint64(b[i+24 : i+32])
		cont += bits.OnesCount64((w0&^(w0<<1))&swarHighBitMask) +
			bits.OnesCount64((w1&^(w1<<1))&swarHighBitMask) +
			bits.OnesCount64((w2&^(w2<<1))&swarHighBitMask) +
			bits.OnesCount64((w3&^(w3<<1))&swarHighBitMask)
	}
	for ; i+8 <= n; i += 8 {
		w := binary.LittleEndian.Uint64(b[i : i+8])
		cont += bits.OnesCount64((w &^ (w << 1)) & swarHighBitMask)
	}
	for ; i < n; i++ {
		if b[i]&0xC0 == 0x80 {
			cont++
		}
	}
	return n - cont
}

func dictRuneCountValidUTF8String(s string) int {
	if len(s) == 0 {
		return 0
	}
	return dictRuneCountValidUTF8Bytes(unsafe.Slice(unsafe.StringData(s), len(s)))
}

func dictColumnRuneLenAt(col *collections.ProjectedColumnSlice, code int) int64 {
	if uint(code) < uint(len(col.DictRuneLens)) {
		return int64(col.DictRuneLens[code])
	}
	if col.DictAllASCII {
		if len(col.DictOffsets) > 1 {
			return int64(col.DictOffsets[code+1] - col.DictOffsets[code])
		}
		if col.DictBytes != nil {
			return int64(len(col.DictBytes[code]))
		}
		return int64(len(col.Dict[code]))
	}
	if col.DictValidUTF8 {
		if col.DictBytes != nil {
			return int64(dictRuneCountValidUTF8Bytes(col.DictBytes[code]))
		}
		if len(col.DictOffsets) > 1 {
			return int64(dictRuneCountValidUTF8Bytes(col.DictArena[col.DictOffsets[code]:col.DictOffsets[code+1]]))
		}
		return int64(dictRuneCountValidUTF8String(col.Dict[code]))
	}
	if col.DictBytes != nil {
		return int64(dictRuneCountBytes(col.DictBytes[code]))
	}
	if len(col.DictOffsets) > 1 {
		return int64(dictRuneCountBytes(col.DictArena[col.DictOffsets[code]:col.DictOffsets[code+1]]))
	}
	return int64(dictRuneCountString(col.Dict[code]))
}

// dictColumnRuneLenMemoAt returns the rune length of col's dictionary entry at
// code. When col.DictRuneLens is populated or col.DictAllASCII is true, it
// returns the exact rune length in O(1) directly with zero byte scanning and
// zero memo cache usage. Otherwise it uses a lazy per-part []uint32 cache
// encoded as (runeLen + 1) so the zero value represents an uncomputed entry
// (eliminating any -1 init loop and halving cache memory compared to []int64).
func dictColumnRuneLenMemoAt(col *collections.ProjectedColumnSlice, code int, cache []uint32) int64 {
	if uint(code) < uint(len(col.DictRuneLens)) {
		return int64(col.DictRuneLens[code])
	}
	if col.DictAllASCII {
		if len(col.DictOffsets) > 1 {
			return int64(col.DictOffsets[code+1] - col.DictOffsets[code])
		}
		if col.DictBytes != nil {
			return int64(len(col.DictBytes[code]))
		}
		return int64(len(col.Dict[code]))
	}
	if uint(code) < uint(len(cache)) {
		if v := cache[code]; v != 0 {
			return int64(v - 1)
		}
		var l int64
		if col.DictValidUTF8 {
			if col.DictBytes != nil {
				l = int64(dictRuneCountValidUTF8Bytes(col.DictBytes[code]))
			} else if len(col.DictOffsets) > 1 {
				l = int64(dictRuneCountValidUTF8Bytes(col.DictArena[col.DictOffsets[code]:col.DictOffsets[code+1]]))
			} else {
				l = int64(dictRuneCountValidUTF8String(col.Dict[code]))
			}
		} else if col.DictBytes != nil {
			l = int64(dictRuneCountBytes(col.DictBytes[code]))
		} else if len(col.DictOffsets) > 1 {
			l = int64(dictRuneCountBytes(col.DictArena[col.DictOffsets[code]:col.DictOffsets[code+1]]))
		} else {
			l = int64(dictRuneCountString(col.Dict[code]))
		}
		if uint64(l) < math.MaxUint32 {
			cache[code] = uint32(l + 1)
		}
		return l
	}
	return dictColumnRuneLenAt(col, code)
}

func evalDictLikeEntry(b []byte, p *columnarFastPred) bool {
	var m bool
	if p.caseInsensitive {
		m = matchSQLLike(b, p.likePattern, true)
	} else {
		switch p.likeFast {
		case likeFastMatchAll:
			m = true
		case likeFastExact:
			m = bytes.Equal(b, p.likeNeedle)
		case likeFastPrefix:
			m = bytes.HasPrefix(b, p.likeNeedle)
		case likeFastSuffix:
			m = bytes.HasSuffix(b, p.likeNeedle)
		case likeFastContains:
			m = bytes.Contains(b, p.likeNeedle)
		default:
			m = matchSQLLike(b, p.likePattern, false)
		}
	}
	if p.negated {
		m = !m
	}
	return m
}

// buildDictPredLUT evaluates a single dictionary string predicate once per
// unique dictionary entry in col, writing 0/1 match flags into lut and
// returning the number of matching dictionary entries.
func buildDictPredLUT(col *collections.ProjectedColumnSlice, p *columnarFastPred, lut []uint8) int {
	return buildDictPredLUTWithBudget(col, p, lut, nil, 0)
}

func buildDictPredLUTWithBudget(col *collections.ProjectedColumnSlice, p *columnarFastPred, lut []uint8, curMem *atomic.Int64, maxMem int64) int {
	dictLen := dictColumnLen(col)
	if dictLen == 0 {
		return 0
	}
	if col.DictImmutable && (p.kind == colPredDictLike || p.kind == colPredDictMultiLike) {
		if hits, ok := tryBuildDictPredLUTWithTrigram(col, p, lut, dictLen, curMem, maxMem); ok {
			return hits
		}
	}
	// Contiguous-arena SIMD fast paths when DictArena + DictOffsets are present.
	if len(col.DictOffsets) == dictLen+1 {
		if p.kind == colPredDictLike && !p.caseInsensitive {
			if p.likeFast == likeFastContains {
				return evalDictContainsContiguous(col.DictArena, col.DictOffsets, p.likeNeedle, p.negated, nil, lut)
			}
			if dictLikeBytePrefilterSound(col, p) {
				return evalDictContainsContiguous(col.DictArena, col.DictOffsets, p.prefilterLiteral, p.negated, func(b []byte) bool {
					return matchSQLLike(b, p.likePattern, false)
				}, lut)
			}
		}
		if p.kind == colPredDictMultiLike {
			return evalDictMultiLikeContiguous(col.DictArena, col.DictOffsets, p.acNeedles, p.ac, p.negated, lut)
		}
	}

	hits := 0
	if col.DictBytes != nil {
		for code, b := range col.DictBytes {
			var m bool
			switch p.kind {
			case colPredDictEq:
				m = bytes.Equal(b, p.strVal)
			case colPredDictNeq:
				m = !bytes.Equal(b, p.strVal)
			case colPredDictLt:
				m = bytes.Compare(b, p.strVal) < 0
			case colPredDictLte:
				m = bytes.Compare(b, p.strVal) <= 0
			case colPredDictGt:
				m = bytes.Compare(b, p.strVal) > 0
			case colPredDictGte:
				m = bytes.Compare(b, p.strVal) >= 0
			case colPredDictIn:
				_, m = p.strSet[string(b)]
				if p.negated {
					m = !m
				}
			case colPredDictMultiLike:
				for _, needle := range p.acNeedles {
					if bytes.Contains(b, needle) {
						m = true
						break
					}
				}
				if p.negated {
					m = !m
				}
			case colPredDictLike:
				m = evalDictLikeEntry(b, p)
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

	if len(col.DictOffsets) == dictLen+1 {
		arena := col.DictArena
		offs := col.DictOffsets
		for code := 0; code < dictLen; code++ {
			b := arena[offs[code]:offs[code+1]]
			var m bool
			switch p.kind {
			case colPredDictEq:
				m = bytes.Equal(b, p.strVal)
			case colPredDictNeq:
				m = !bytes.Equal(b, p.strVal)
			case colPredDictLt:
				m = bytes.Compare(b, p.strVal) < 0
			case colPredDictLte:
				m = bytes.Compare(b, p.strVal) <= 0
			case colPredDictGt:
				m = bytes.Compare(b, p.strVal) > 0
			case colPredDictGte:
				m = bytes.Compare(b, p.strVal) >= 0
			case colPredDictIn:
				_, m = p.strSet[string(b)]
				if p.negated {
					m = !m
				}
			case colPredDictMultiLike:
				for _, needle := range p.acNeedles {
					if bytes.Contains(b, needle) {
						m = true
						break
					}
				}
				if p.negated {
					m = !m
				}
			case colPredDictLike:
				m = evalDictLikeEntry(b, p)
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

	// Dict ([]string) fallback when DictBytes is absent.
	strVal := string(p.strVal)
	for code, s := range col.Dict {
		var m bool
		switch p.kind {
		case colPredDictEq:
			m = s == strVal
		case colPredDictNeq:
			m = s != strVal
		case colPredDictLt:
			m = s < strVal
		case colPredDictLte:
			m = s <= strVal
		case colPredDictGt:
			m = s > strVal
		case colPredDictGte:
			m = s >= strVal
		case colPredDictIn:
			_, m = p.strSet[s]
			if p.negated {
				m = !m
			}
		case colPredDictMultiLike:
			b := []byte(s)
			for _, needle := range p.acNeedles {
				if bytes.Contains(b, needle) {
					m = true
					break
				}
			}
			if p.negated {
				m = !m
			}
		case colPredDictLike:
			m = evalDictLikeEntry([]byte(s), p)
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

func isDictPredKind(k columnarFastPredKind) bool {
	return k == colPredDictLike || k == colPredDictMultiLike ||
		k == colPredDictEq || k == colPredDictNeq ||
		k == colPredDictLt || k == colPredDictLte ||
		k == colPredDictGt || k == colPredDictGte ||
		k == colPredDictIn
}

func validateDictFilterBatch(batch *collections.ProjectedColumnBatch, preds []columnarFastPred, semantics NullSemantics) bool {
	n := batch.Rows
	for i := range preds {
		p := &preds[i]
		if p.slotIdx < 0 || p.slotIdx >= len(batch.Columns) {
			return false
		}
		if fastPredAlwaysTrue(batch, p, semantics) {
			continue
		}
		col := &batch.Columns[p.slotIdx]
		if !isNullPredKind(p.kind) && (col.Valid != nil || col.Missing != nil) && semantics != NullSemanticsSQL {
			return false
		}
		if isNullPredKind(p.kind) {
			if (col.Valid != nil && len(col.Valid) < n) || (col.Missing != nil && len(col.Missing) < n) {
				return false
			}
		} else if isLightDictEmptyPred(col, p) {
			if !isDictColumnCodeReady(col, n) {
				return false
			}
		} else if isDictPredKind(p.kind) {
			if !isDictStringColumn(col, n) {
				return false
			}
		} else {
			if col.Kind != collections.ProjectedColumnInt64 || len(col.Int64s) != n {
				return false
			}
		}
	}
	return true
}

// buildActiveDictPredLUTs builds dictionary LUTs only for predicates in preds
// that are NOT already guaranteed always-true on batch. If all predicates are
// always-true, returns (nil, nil, true, false).
func buildActiveDictPredLUTs(
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	lutScratch *[]uint8,
	semantics NullSemantics,
) (luts [][]uint8, order []int, allAlwaysTrue bool, impossible bool) {
	luts, order, allAlwaysTrue, impossible, _ = buildActiveDictPredLUTsWithScratchIdx(batch, preds, lutScratch, semantics)
	return luts, order, allAlwaysTrue, impossible
}

func buildActiveDictPredLUTsWithScratchIdx(
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	lutScratch *[]uint8,
	semantics NullSemantics,
) (luts [][]uint8, order []int, allAlwaysTrue bool, impossible bool, scratchIdx int) {
	scratchIdx = -1
	hasZoneMask := batch.AlwaysTrueZoneMask != 0 || len(batch.AlwaysTrueZonePreds) > 0
	var stackOrder [16]int
	if len(preds) <= len(stackOrder) {
		order = stackOrder[:0]
	} else {
		order = make([]int, 0, len(preds))
	}
	for i := range preds {
		p := &preds[i]
		if hasZoneMask && fastPredAlwaysTrue(batch, p, semantics) {
			continue
		}
		col := &batch.Columns[p.slotIdx]
		if isLightDictEmptyPred(col, p) {
			if p.kind == colPredDictEq && col.DictEmptyCode < 0 {
				return nil, nil, false, true, -1
			}
			if p.kind == colPredDictNeq && col.DictEmptyCode < 0 && col.Valid == nil && col.Missing == nil {
				continue
			}
		}
		order = append(order, i)
	}
	if len(order) == 0 {
		return nil, nil, true, false, -1
	}

	luts = make([][]uint8, len(preds))
	var scoresStack [16]int
	var scores []int
	if len(order) <= len(scoresStack) {
		scores = scoresStack[:len(order)]
	} else {
		scores = make([]int, len(order))
	}
	releaseOnImpossible := func() {
		for idx, b := range luts {
			if b != nil && idx != scratchIdx {
				releaseColumnarLUT(b)
				luts[idx] = nil
			}
		}
	}
	usedScratch := false
	for oi, i := range order {
		p := &preds[i]
		if !isDictPredKind(p.kind) {
			scores[oi] = columnarPredSelectivityScore(p, 0, 0, false)
			continue
		}
		col := &batch.Columns[p.slotIdx]
		if isLightDictEmptyPred(col, p) {
			scores[oi] = columnarPredSelectivityScore(p, 0, 0, true)
			continue
		}
		dLen := dictColumnLen(col)
		if dLen == 0 {
			releaseOnImpossible()
			return nil, nil, false, true, -1
		}
		var lut []uint8
		if !usedScratch && lutScratch != nil {
			if cap(*lutScratch) < dLen {
				releaseColumnarLUT(*lutScratch)
				*lutScratch = acquireColumnarLUT(dLen, 0)
			} else {
				*lutScratch = (*lutScratch)[:dLen]
			}
			lut = *lutScratch
			usedScratch = true
			scratchIdx = i
		} else {
			lut = acquireColumnarLUT(dLen, 0)
		}
		hits := buildDictPredLUT(col, p, lut)
		if hits == 0 {
			if i != scratchIdx {
				releaseColumnarLUT(lut)
			}
			releaseOnImpossible()
			return nil, nil, false, true, -1
		}
		luts[i] = lut
		scores[oi] = columnarPredSelectivityScore(p, hits, dLen, false)
	}
	if len(order) > 1 {
		sortColumnarPredOrder(order, scores)
	}
	return luts, order, false, false, scratchIdx
}

// buildAllDictPredLUTs builds dictionary LUTs for all string predicates in preds.
// Returns (luts, bestOrder, impossible). If impossible is true, at least one
// conjunct matched 0 dictionary entries so zero rows in batch can match.
func buildAllDictPredLUTs(
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	lutScratch *[]uint8,
) (luts [][]uint8, order []int, impossible bool) {
	luts = make([][]uint8, len(preds))
	var stackOrder [8]int
	if len(preds) <= len(stackOrder) {
		order = stackOrder[:len(preds)]
	} else {
		order = make([]int, len(preds))
	}
	var scoresStack [16]int
	var scores []int
	if len(preds) <= len(scoresStack) {
		scores = scoresStack[:len(preds)]
	} else {
		scores = make([]int, len(preds))
	}
	for i := range preds {
		order[i] = i
	}

	usedScratch := false
	for i := range preds {
		p := &preds[i]
		if !isDictPredKind(p.kind) {
			scores[i] = columnarPredSelectivityScore(p, 0, 0, false)
			continue
		}
		col := &batch.Columns[p.slotIdx]
		if isLightDictEmptyPred(col, p) {
			if p.kind == colPredDictEq && col.DictEmptyCode < 0 {
				return nil, nil, true
			}
			scores[i] = columnarPredSelectivityScore(p, 0, 0, true)
			continue
		}
		dLen := dictColumnLen(col)
		if dLen == 0 {
			return nil, nil, true
		}
		var lut []uint8
		if !usedScratch && lutScratch != nil {
			if cap(*lutScratch) < dLen {
				releaseColumnarLUT(*lutScratch)
				*lutScratch = acquireColumnarLUT(dLen, 0)
			} else {
				*lutScratch = (*lutScratch)[:dLen]
			}
			lut = *lutScratch
			usedScratch = true
		} else {
			lut = acquireColumnarLUT(dLen, 0)
		}
		hits := buildDictPredLUT(col, p, lut)
		if hits == 0 {
			return nil, nil, true
		}
		luts[i] = lut
		scores[i] = columnarPredSelectivityScore(p, hits, dLen, false)
	}

	if len(preds) > 1 {
		sortColumnarPredOrder(order, scores)
	}
	return luts, order, false
}

// evalColumnarDictFilterMask evaluates preds directly over batch's typed slices
// and per-part dictionary LUTs (supporting both DictBytes and Dict), with
// zero-match short-circuiting and selectivity-ordered seeding.
func evalColumnarDictFilterMask(
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	dstRows []int,
	lutScratch *[]uint8,
	semantics NullSemantics,
) ([]int, bool) {
	n := batch.Rows
	if n == 0 {
		return dstRows[:0], true
	}
	if !validateDictFilterBatch(batch, preds, semantics) {
		return nil, false
	}
	luts, order, allAlwaysTrue, impossible, scratchIdx := buildActiveDictPredLUTsWithScratchIdx(batch, preds, lutScratch, semantics)
	if allAlwaysTrue {
		return fillAllVisibleRowIndices(batch, dstRows), true
	}
	if impossible {
		return dstRows[:0], true
	}
	defer func() {
		for idx, b := range luts {
			if b != nil && idx != scratchIdx {
				releaseColumnarLUT(b)
				luts[idx] = nil
			}
		}
	}()

	return evalColumnarDictFilterMaskWithLUTs(batch, preds, luts, order, dstRows), true
}

// evalColumnarDictFilterMaskWithLUTs evaluates preds using already-built
// dictionary LUTs and selectivity order (shared between direct fast-filter
// evaluation and PREWHERE LUT reuse).
func evalColumnarDictFilterMaskWithLUTs(
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	luts [][]uint8,
	order []int,
	dstRows []int,
) []int {
	return evalColumnarDictFilterMaskWithLUTsRange(batch, preds, luts, order, 0, batch.Rows, NullSemanticsSQL, dstRows)
}

func evalColumnarDictFilterMaskWithLUTsRange(
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	luts [][]uint8,
	order []int,
	start, end int,
	semantics NullSemantics,
	dstRows []int,
) []int {
	n := batch.Rows
	if n == 0 || start >= end {
		return dstRows[:0]
	}
	if start < 0 {
		start = 0
	}
	if end > n {
		end = n
	}
	var activeStack [16]int
	if batch.AlwaysTrueZoneMask != 0 || len(batch.AlwaysTrueZonePreds) > 0 {
		var active []int
		if len(order) <= len(activeStack) {
			active = activeStack[:0]
		} else {
			active = make([]int, 0, len(order))
		}
		for _, pi := range order {
			if !fastPredAlwaysTrue(batch, &preds[pi], semantics) {
				active = append(active, pi)
			}
		}
		if len(active) == 0 && (len(order) > 0 || allColumnarFastPredsAlwaysTrue(batch, preds, semantics)) {
			out := dstRows[:0]
			vis := batch.Visible
			if vis == nil {
				for r := start; r < end; r++ {
					out = append(out, r)
				}
			} else {
				for r := start; r < end; r++ {
					if vis[r] {
						out = append(out, r)
					}
				}
			}
			return out
		}
		order = active
	}
	return evalColumnarDictFilterMaskWithLUTsRangePrepared(batch, preds, luts, order, start, end, semantics, dstRows)
}

// evalColumnarDictFilterMaskWithLUTsRangePrepared evaluates a pre-filtered
// predicate order over [start, end) without re-scanning zone-predicate
// always-true metadata on every window.
func evalColumnarDictFilterMaskWithLUTsRangePrepared(
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	luts [][]uint8,
	order []int,
	start, end int,
	semantics NullSemantics,
	dstRows []int,
) []int {
	n := batch.Rows
	if n == 0 || start >= end || len(order) == 0 {
		return dstRows[:0]
	}
	if start < 0 {
		start = 0
	}
	if end > n {
		end = n
	}

	out := dstRows[:0]
	vis := batch.Visible
	p0Idx := order[0]
	p0 := &preds[p0Idx]
	col0 := &batch.Columns[p0.slotIdx]
	nullable0 := col0.Valid != nil || col0.Missing != nil

	switch p0.kind {
	case colPredIsNull, colPredIsNotNull:
		isNotNull := p0.kind == colPredIsNotNull
		if columnarColumnHasNoNulls(col0, n) {
			if isNotNull {
				if vis == nil {
					for r := start; r < end; r++ {
						out = append(out, r)
					}
				} else {
					for r := start; r < end; r++ {
						if vis[r] {
							out = append(out, r)
						}
					}
				}
			}
			break
		}
		fullCheck := columnarColumnNeedsFullNullCheck(col0, n)
		for r := start; r < end; r++ {
			if (vis == nil || vis[r]) && columnarNullPredRowMatches(col0, r, isNotNull, fullCheck) {
				out = append(out, r)
			}
		}
	case colPredIntEq:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 {
			for r := start; r < end; r++ {
				if (vis == nil || vis[r]) && vals[r] == v {
					out = append(out, r)
				}
			}
		} else {
			for r := start; r < end; r++ {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && vals[r] == v {
					out = append(out, r)
				}
			}
		}
	case colPredIntNeq:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 {
			for r := start; r < end; r++ {
				if (vis == nil || vis[r]) && vals[r] != v {
					out = append(out, r)
				}
			}
		} else {
			for r := start; r < end; r++ {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && vals[r] != v {
					out = append(out, r)
				}
			}
		}
	case colPredIntLt:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 {
			for r := start; r < end; r++ {
				if (vis == nil || vis[r]) && vals[r] < v {
					out = append(out, r)
				}
			}
		} else {
			for r := start; r < end; r++ {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && vals[r] < v {
					out = append(out, r)
				}
			}
		}
	case colPredIntLte:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 {
			for r := start; r < end; r++ {
				if (vis == nil || vis[r]) && vals[r] <= v {
					out = append(out, r)
				}
			}
		} else {
			for r := start; r < end; r++ {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && vals[r] <= v {
					out = append(out, r)
				}
			}
		}
	case colPredIntGt:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 {
			for r := start; r < end; r++ {
				if (vis == nil || vis[r]) && vals[r] > v {
					out = append(out, r)
				}
			}
		} else {
			for r := start; r < end; r++ {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && vals[r] > v {
					out = append(out, r)
				}
			}
		}
	case colPredIntGte:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 {
			for r := start; r < end; r++ {
				if (vis == nil || vis[r]) && vals[r] >= v {
					out = append(out, r)
				}
			}
		} else {
			for r := start; r < end; r++ {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && vals[r] >= v {
					out = append(out, r)
				}
			}
		}
	case colPredIntIn:
		out = evalIntInPredFirstRange(col0.Int64s, col0, p0, vis, nullable0, start, end, out)
	case colPredDictLike, colPredDictMultiLike, colPredDictEq, colPredDictNeq, colPredDictLt, colPredDictLte, colPredDictGt, colPredDictGte, colPredDictIn:
		lut := luts[p0Idx]
		if lut == nil && isLightDictEmptyPred(col0, p0) {
			isEq := p0.kind == colPredDictEq
			if codesU32 := col0.DictCodesU32; len(codesU32) == n {
				out = evalDictEmptyPredFirstRange(codesU32, col0, isEq, vis, nullable0, start, end, out)
			} else {
				out = evalDictEmptyPredFirstRange(col0.DictCodes, col0, isEq, vis, nullable0, start, end, out)
			}
		} else if codesU32 := col0.DictCodesU32; len(codesU32) == n {
			out = evalDictPredFirstRange(codesU32, col0, lut, vis, nullable0, start, end, out)
		} else {
			out = evalDictPredFirstRange(col0.DictCodes, col0, lut, vis, nullable0, start, end, out)
		}
	}

	// Refine surviving rows by remaining conjuncts in-place.
	for oi := 1; oi < len(order) && len(out) > 0; oi++ {
		pi := order[oi]
		p := &preds[pi]
		col := &batch.Columns[p.slotIdx]
		nullable := col.Valid != nil || col.Missing != nil
		w := 0
		switch p.kind {
		case colPredIsNull, colPredIsNotNull:
			isNotNull := p.kind == colPredIsNotNull
			if columnarColumnHasNoNulls(col, n) {
				if isNotNull {
					w = len(out)
				}
				break
			}
			fullCheck := columnarColumnNeedsFullNullCheck(col, n)
			for _, r := range out {
				if columnarNullPredRowMatches(col, r, isNotNull, fullCheck) {
					out[w] = r
					w++
				}
			}
		case colPredIntEq:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] == v {
					out[w] = r
					w++
				}
			}
		case colPredIntNeq:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] != v {
					out[w] = r
					w++
				}
			}
		case colPredIntLt:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] < v {
					out[w] = r
					w++
				}
			}
		case colPredIntLte:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] <= v {
					out[w] = r
					w++
				}
			}
		case colPredIntGt:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] > v {
					out[w] = r
					w++
				}
			}
		case colPredIntGte:
			v, vals := p.intVal, col.Int64s
			for _, r := range out {
				if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] >= v {
					out[w] = r
					w++
				}
			}
		case colPredIntIn:
			w = evalIntInPredRefine(col.Int64s, col, p, nullable, out)
		case colPredDictLike, colPredDictMultiLike, colPredDictEq, colPredDictNeq, colPredDictLt, colPredDictLte, colPredDictGt, colPredDictGte, colPredDictIn:
			lut := luts[pi]
			if lut == nil && isLightDictEmptyPred(col, p) {
				isEq := p.kind == colPredDictEq
				if codesU32 := col.DictCodesU32; len(codesU32) > 0 {
					w = evalDictEmptyPredRefine(codesU32, col, isEq, nullable, out)
				} else {
					w = evalDictEmptyPredRefine(col.DictCodes, col, isEq, nullable, out)
				}
			} else if codesU32 := col.DictCodesU32; len(codesU32) > 0 {
				w = evalDictPredRefine(codesU32, col, lut, nullable, out)
			} else {
				w = evalDictPredRefine(col.DictCodes, col, lut, nullable, out)
			}
		}
		out = out[:w]
	}

	return out
}

func rowMatchesColumnarFastPred(batch *collections.ProjectedColumnBatch, p *columnarFastPred, lut []uint8, r int) bool {
	col := &batch.Columns[p.slotIdx]
	if p.kind == colPredIsNull || p.kind == colPredIsNotNull {
		return columnarNullPredRowMatches(col, r, p.kind == colPredIsNotNull, columnarColumnNeedsFullNullCheck(col, batch.Rows))
	}
	if (col.Valid != nil || col.Missing != nil) && columnarRowIsNullOrMissing(col, r) {
		return false
	}
	switch p.kind {
	case colPredIntEq:
		return col.Int64s[r] == p.intVal
	case colPredIntNeq:
		return col.Int64s[r] != p.intVal
	case colPredIntLt:
		return col.Int64s[r] < p.intVal
	case colPredIntLte:
		return col.Int64s[r] <= p.intVal
	case colPredIntGt:
		return col.Int64s[r] > p.intVal
	case colPredIntGte:
		return col.Int64s[r] >= p.intVal
	case colPredIntIn:
		return p.intInContains(col.Int64s[r]) != p.negated
	case colPredDictLike, colPredDictMultiLike, colPredDictEq, colPredDictNeq, colPredDictLt, colPredDictLte, colPredDictGt, colPredDictGte, colPredDictIn:
		if lut == nil && isLightDictEmptyPred(col, p) {
			return rowMatchesDictEmptyPred(col, p.kind == colPredDictEq, r)
		}
		c, ok := colDictCodeAt(col, r)
		return ok && uint64(c) < uint64(len(lut)) && lut[c] != 0
	default:
		return false
	}
}

// rangeHasColumnarDictFilterMatch reports whether any visible row in
// [start, end) satisfies all predicates in preds, short-circuiting immediately
// on the first match with zero allocations. Used inside PREWHERE PreFilter
// callbacks to prune non-matching granules and parts before payload decoding.
func rangeHasColumnarDictFilterMatch(
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	luts [][]uint8,
	order []int,
	start, end int,
) bool {
	if start < 0 {
		start = 0
	}
	if end > batch.Rows {
		end = batch.Rows
	}
	if start >= end {
		return false
	}
	var activeStack [16]int
	if batch.AlwaysTrueZoneMask != 0 || len(batch.AlwaysTrueZonePreds) > 0 {
		var active []int
		if len(order) <= len(activeStack) {
			active = activeStack[:0]
		} else {
			active = make([]int, 0, len(order))
		}
		for _, pi := range order {
			if !fastPredAlwaysTrue(batch, &preds[pi], NullSemanticsSQL) {
				active = append(active, pi)
			}
		}
		if len(active) == 0 && (len(order) > 0 || allColumnarFastPredsAlwaysTrue(batch, preds, NullSemanticsSQL)) {
			if batch.Visible == nil {
				return true
			}
			for r := start; r < end; r++ {
				if batch.Visible[r] {
					return true
				}
			}
			return false
		}
		order = active
	}
	if len(order) == 0 {
		return false
	}
	vis := batch.Visible
	p0Idx := order[0]
	p0 := &preds[p0Idx]
	col0 := &batch.Columns[p0.slotIdx]
	nullable0 := col0.Valid != nil || col0.Missing != nil

	if len(order) == 1 {
		switch p0.kind {
		case colPredIsNull, colPredIsNotNull:
			isNotNull := p0.kind == colPredIsNotNull
			if columnarColumnHasNoNulls(col0, end) {
				if !isNotNull {
					return false
				}
				if vis == nil {
					return true
				}
				for r := start; r < end; r++ {
					if vis[r] {
						return true
					}
				}
				return false
			}
			fullCheck := columnarColumnNeedsFullNullCheck(col0, end)
			for r := start; r < end; r++ {
				if (vis == nil || vis[r]) && columnarNullPredRowMatches(col0, r, isNotNull, fullCheck) {
					return true
				}
			}
			return false
		case colPredIntEq:
			v, vals := p0.intVal, col0.Int64s
			if !nullable0 && vis == nil {
				for _, x := range vals[start:end] {
					if x == v {
						return true
					}
				}
				return false
			}
			for r := start; r < end; r++ {
				if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] == v {
					return true
				}
			}
			return false
		case colPredIntNeq:
			v, vals := p0.intVal, col0.Int64s
			if !nullable0 && vis == nil {
				for _, x := range vals[start:end] {
					if x != v {
						return true
					}
				}
				return false
			}
			for r := start; r < end; r++ {
				if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] != v {
					return true
				}
			}
			return false
		case colPredIntLt:
			v, vals := p0.intVal, col0.Int64s
			if !nullable0 && vis == nil {
				for _, x := range vals[start:end] {
					if x < v {
						return true
					}
				}
				return false
			}
			for r := start; r < end; r++ {
				if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] < v {
					return true
				}
			}
			return false
		case colPredIntLte:
			v, vals := p0.intVal, col0.Int64s
			if !nullable0 && vis == nil {
				for _, x := range vals[start:end] {
					if x <= v {
						return true
					}
				}
				return false
			}
			for r := start; r < end; r++ {
				if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] <= v {
					return true
				}
			}
			return false
		case colPredIntGt:
			v, vals := p0.intVal, col0.Int64s
			if !nullable0 && vis == nil {
				for _, x := range vals[start:end] {
					if x > v {
						return true
					}
				}
				return false
			}
			for r := start; r < end; r++ {
				if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] > v {
					return true
				}
			}
			return false
		case colPredIntGte:
			v, vals := p0.intVal, col0.Int64s
			if !nullable0 && vis == nil {
				for _, x := range vals[start:end] {
					if x >= v {
						return true
					}
				}
				return false
			}
			for r := start; r < end; r++ {
				if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] >= v {
					return true
				}
			}
			return false
		case colPredIntIn:
			return rangeHasIntInPredSingle(col0.Int64s, col0, p0, vis, nullable0, start, end)
		case colPredDictLike, colPredDictMultiLike, colPredDictEq, colPredDictNeq, colPredDictLt, colPredDictLte, colPredDictGt, colPredDictGte, colPredDictIn:
			lut := luts[p0Idx]
			if lut == nil && isLightDictEmptyPred(col0, p0) {
				isEq := p0.kind == colPredDictEq
				if codesU32 := col0.DictCodesU32; len(codesU32) >= end {
					return rangeHasDictEmptyPredSingle(codesU32, col0, isEq, vis, nullable0, start, end)
				}
				return rangeHasDictEmptyPredSingle(col0.DictCodes, col0, isEq, vis, nullable0, start, end)
			}
			if codesU32 := col0.DictCodesU32; len(codesU32) >= end {
				return rangeHasDictPredSingle(codesU32, col0, lut, vis, nullable0, start, end)
			}
			return rangeHasDictPredSingle(col0.DictCodes, col0, lut, vis, nullable0, start, end)
		}
		return false
	}

	// Multi-predicate conjunction: probe the selectivity-ordered seed predicate
	// first and verify remaining conjuncts only on candidate rows.
	restMatches := func(r int) bool {
		for oi := 1; oi < len(order); oi++ {
			pi := order[oi]
			if !rowMatchesColumnarFastPred(batch, &preds[pi], luts[pi], r) {
				return false
			}
		}
		return true
	}

	switch p0.kind {
	case colPredIsNull, colPredIsNotNull:
		isNotNull := p0.kind == colPredIsNotNull
		if columnarColumnHasNoNulls(col0, end) {
			if !isNotNull {
				return false
			}
			for r := start; r < end; r++ {
				if (vis == nil || vis[r]) && restMatches(r) {
					return true
				}
			}
			return false
		}
		fullCheck := columnarColumnNeedsFullNullCheck(col0, end)
		for r := start; r < end; r++ {
			if (vis == nil || vis[r]) && columnarNullPredRowMatches(col0, r, isNotNull, fullCheck) && restMatches(r) {
				return true
			}
		}
	case colPredIntEq:
		v, vals := p0.intVal, col0.Int64s
		for r := start; r < end; r++ {
			if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] == v && restMatches(r) {
				return true
			}
		}
	case colPredIntNeq:
		v, vals := p0.intVal, col0.Int64s
		for r := start; r < end; r++ {
			if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] != v && restMatches(r) {
				return true
			}
		}
	case colPredIntLt:
		v, vals := p0.intVal, col0.Int64s
		for r := start; r < end; r++ {
			if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] < v && restMatches(r) {
				return true
			}
		}
	case colPredIntLte:
		v, vals := p0.intVal, col0.Int64s
		for r := start; r < end; r++ {
			if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] <= v && restMatches(r) {
				return true
			}
		}
	case colPredIntGt:
		v, vals := p0.intVal, col0.Int64s
		for r := start; r < end; r++ {
			if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] > v && restMatches(r) {
				return true
			}
		}
	case colPredIntGte:
		v, vals := p0.intVal, col0.Int64s
		for r := start; r < end; r++ {
			if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] >= v && restMatches(r) {
				return true
			}
		}
	case colPredIntIn:
		neg, vals := p0.negated, col0.Int64s
		for r := start; r < end; r++ {
			if (vis != nil && !vis[r]) || (nullable0 && columnarRowIsNullOrMissing(col0, r)) {
				continue
			}
			if p0.intInContains(vals[r]) != neg && restMatches(r) {
				return true
			}
		}
	case colPredDictLike, colPredDictMultiLike, colPredDictEq, colPredDictNeq, colPredDictLt, colPredDictLte, colPredDictGt, colPredDictGte, colPredDictIn:
		lut := luts[p0Idx]
		if lut == nil && isLightDictEmptyPred(col0, p0) {
			isEq := p0.kind == colPredDictEq
			for r := start; r < end; r++ {
				if (vis != nil && !vis[r]) || (nullable0 && columnarRowIsNullOrMissing(col0, r)) {
					continue
				}
				if rowMatchesDictEmptyPred(col0, isEq, r) && restMatches(r) {
					return true
				}
			}
			return false
		}
		if codesU32 := col0.DictCodesU32; len(codesU32) >= end {
			uLutLen32 := uint32(len(lut))
			for r := start; r < end; r++ {
				if (vis != nil && !vis[r]) || (nullable0 && columnarRowIsNullOrMissing(col0, r)) {
					continue
				}
				if c := codesU32[r]; c < uLutLen32 && lut[c] != 0 && restMatches(r) {
					return true
				}
			}
		} else {
			codes := col0.DictCodes
			uLutLen := uint64(len(lut))
			for r := start; r < end; r++ {
				if (vis != nil && !vis[r]) || (nullable0 && columnarRowIsNullOrMissing(col0, r)) {
					continue
				}
				if c := codes[r]; uint64(c) < uLutLen && lut[c] != 0 && restMatches(r) {
					return true
				}
			}
		}
	}
	return false
}

// countColumnarDictFilterMatches counts rows matching preds without allocating
// a matched-row index slice for single-predicate filters (e.g. Q1, Q20).
func countColumnarDictFilterMatches(
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	selScratch *[]int,
	lutScratch *[]uint8,
	semantics NullSemantics,
) (int64, bool) {
	n := batch.Rows
	if n == 0 {
		return 0, true
	}
	if !validateDictFilterBatch(batch, preds, semantics) {
		return 0, false
	}
	singleIdx := -1
	activeCount := 0
	if batch.AlwaysTrueZoneMask != 0 || len(batch.AlwaysTrueZonePreds) > 0 {
		for i := range preds {
			if !fastPredAlwaysTrue(batch, &preds[i], semantics) {
				singleIdx = i
				activeCount++
			}
		}
		if activeCount == 0 {
			return columnarBatchVisibleRows(batch), true
		}
	} else {
		activeCount = len(preds)
		if activeCount == 1 {
			singleIdx = 0
		}
	}
	if activeCount == 1 {
		p0 := &preds[singleIdx]
		col0 := &batch.Columns[p0.slotIdx]
		vis := batch.Visible
		nullable0 := col0.Valid != nil || col0.Missing != nil
		if isDictPredKind(p0.kind) {
			if isLightDictEmptyPred(col0, p0) {
				isEq := p0.kind == colPredDictEq
				if codesU32 := col0.DictCodesU32; len(codesU32) == n {
					return countDictEmptyPredSingle(codesU32, col0, isEq, vis, nullable0, n), true
				}
				return countDictEmptyPredSingle(col0.DictCodes, col0, isEq, vis, nullable0, n), true
			}
			dLen := dictColumnLen(col0)
			if dLen == 0 {
				return 0, true
			}
			var lut []uint8
			var releaseLUT bool
			if lutScratch != nil {
				if cap(*lutScratch) < dLen {
					releaseColumnarLUT(*lutScratch)
					*lutScratch = acquireColumnarLUT(dLen, 0)
				} else {
					*lutScratch = (*lutScratch)[:dLen]
				}
				lut = *lutScratch
			} else {
				lut = acquireColumnarLUT(dLen, 0)
				releaseLUT = true
			}
			if releaseLUT {
				defer releaseColumnarLUT(lut)
			}
			if buildDictPredLUT(col0, p0, lut) == 0 {
				return 0, true
			}
			if codesU32 := col0.DictCodesU32; len(codesU32) == n {
				return countDictPredSingle(codesU32, col0, lut, vis, nullable0, n), true
			}
			return countDictPredSingle(col0.DictCodes, col0, lut, vis, nullable0, n), true
		}
		// Single int64 predicate count without row-index staging.
		vals := col0.Int64s
		var cnt int64
		switch p0.kind {
		case colPredIntEq:
			v := p0.intVal
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] == v {
					cnt++
				}
			}
			return cnt, true
		case colPredIntNeq:
			v := p0.intVal
			if !nullable0 && vis == nil {
				for _, x := range vals {
					if x != v {
						cnt++
					}
				}
				return cnt, true
			}
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] != v {
					cnt++
				}
			}
			return cnt, true
		case colPredIntLt:
			v := p0.intVal
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] < v {
					cnt++
				}
			}
			return cnt, true
		case colPredIntLte:
			v := p0.intVal
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] <= v {
					cnt++
				}
			}
			return cnt, true
		case colPredIntGt:
			v := p0.intVal
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] > v {
					cnt++
				}
			}
			return cnt, true
		case colPredIntGte:
			v := p0.intVal
			for r := 0; r < n; r++ {
				if (vis == nil || vis[r]) && (!nullable0 || !columnarRowIsNullOrMissing(col0, r)) && vals[r] >= v {
					cnt++
				}
			}
			return cnt, true
		case colPredIntIn:
			return countIntInPredSingle(vals, col0, p0, vis, nullable0, n), true
		}
	}

	var buf []int
	if selScratch != nil {
		buf = (*selScratch)[:0]
	}
	matched, ok := evalColumnarDictFilterMask(batch, preds, buf, lutScratch, semantics)
	if !ok {
		return 0, false
	}
	if selScratch != nil {
		*selScratch = matched[:0]
	}
	return int64(len(matched)), true
}

// ============================================================================
// Per-Part Dictionary-Level length(col) & REGEXP_REPLACE Group-By (Q27, Q28)
// ============================================================================

type dictEvalKeyKind uint8

const (
	dictEvalKeyGlobal dictEvalKeyKind = iota
	dictEvalKeyField
	dictEvalKeyRegexpReplace
	dictEvalKeyStringExpr
)

type dictEvalAggKind uint8

const (
	dictEvalAggCountStar dictEvalAggKind = iota
	dictEvalAggLength
	dictEvalAggSameDictField
	dictEvalAggInt64Field
)

type dictEvalAggSpec struct {
	op      AggOp
	kind    dictEvalAggKind
	colSlot int // -1 for CountStar
	lenMode dictEvalLenMode
}

type columnarDictEvalPlan struct {
	keyKind     dictEvalKeyKind
	keySlot     int           // -1 for global
	keyExpr     *CompiledExpr // non-nil for dictEvalKeyRegexpReplace
	aggs        []dictEvalAggSpec
	sameColOnly bool // true when key is a dict col and every agg depends only on keySlot or COUNT(*)
	hasLenAgg   bool
}

// extractDirectLengthSlot recognizes `LENGTH(Field(slot))` on a top-level slot.
func extractDirectLengthSlot(ce *CompiledExpr) (int, bool) {
	if ce == nil || ce.kind != ExprFunc || ce.fn != fnLength || len(ce.args) != 1 {
		return -1, false
	}
	arg := ce.args[0]
	if arg == nil || arg.kind != ExprFieldRef || arg.slotIdx < 0 || len(arg.subPath) != 0 {
		return -1, false
	}
	return arg.slotIdx, true
}

// extractDirectConstRegexpReplace recognizes `REGEXP_REPLACE(Field(slot), constPat, constRepl)`.
func extractDirectConstRegexpReplace(ce *CompiledExpr) (int, bool) {
	if ce == nil || ce.kind != ExprFunc || ce.fn != fnRegexpReplace || len(ce.args) != 3 {
		return -1, false
	}
	if ce.re == nil || !ce.hasConstRepl {
		return -1, false
	}
	arg := ce.args[0]
	if arg == nil || arg.kind != ExprFieldRef || arg.slotIdx < 0 || len(arg.subPath) != 0 {
		return -1, false
	}
	return arg.slotIdx, true
}

// extractDirectSingleDictStringExpr recognizes pure SQL string-to-string
// transforms over a single top-level field with constant arguments:
// LOWER(Field(slot)), UPPER(Field(slot)), and SUBSTRING(Field(slot), constInt [, constInt]).
// Restricted to NullSemanticsSQL so NULL->NULL and non-null string->string
// hold identically to generic row evaluation.
func extractDirectSingleDictStringExpr(ce *CompiledExpr, semantics NullSemantics) (int, bool) {
	if semantics != NullSemanticsSQL || ce == nil || ce.kind != ExprFunc || len(ce.args) == 0 {
		return -1, false
	}
	arg := ce.args[0]
	if arg == nil || arg.kind != ExprFieldRef || arg.slotIdx < 0 || len(arg.subPath) != 0 {
		return -1, false
	}
	switch ce.fn {
	case fnLower, fnUpper:
		if len(ce.args) != 1 {
			return -1, false
		}
		return arg.slotIdx, true
	case fnSubstring:
		if len(ce.args) != 2 && len(ce.args) != 3 {
			return -1, false
		}
		if ce.args[1] == nil || ce.args[1].kind != ExprLiteral || ce.args[1].lit.Kind != KindInt64 {
			return -1, false
		}
		if len(ce.args) == 3 && (ce.args[2] == nil || ce.args[2].kind != ExprLiteral || ce.args[2].lit.Kind != KindInt64) {
			return -1, false
		}
		return arg.slotIdx, true
	default:
		return -1, false
	}
}

// compileColumnarDictEvalPlan compiles a dictionary-level evaluation plan for
// queries with length(dictCol) aggregates (e.g. Q27) and/or REGEXP_REPLACE(dictCol, ...)
// group keys (e.g. Q28). Returns (plan, false) for queries that don't use any
// dictionary-eval features so existing fast paths run unchanged.
func (cp *CompiledPlan) compileColumnarDictEvalPlan() (columnarDictEvalPlan, bool) {
	if len(cp.preProject) != 0 || len(cp.groupAggs) == 0 || len(cp.groupKeys) > 1 {
		return columnarDictEvalPlan{}, false
	}
	var p columnarDictEvalPlan
	p.keySlot = -1
	usesDictFeature := false

	if len(cp.groupKeys) == 0 {
		p.keyKind = dictEvalKeyGlobal
	} else {
		ke := cp.groupKeys[0].expr
		if ke == nil {
			return columnarDictEvalPlan{}, false
		}
		if ke.kind == ExprFieldRef && ke.slotIdx >= 0 && len(ke.subPath) == 0 {
			p.keyKind = dictEvalKeyField
			p.keySlot = ke.slotIdx
		} else if slot, ok := extractDirectConstRegexpReplace(ke); ok {
			p.keyKind = dictEvalKeyRegexpReplace
			p.keySlot = slot
			p.keyExpr = ke
			usesDictFeature = true
		} else if slot, ok := extractDirectSingleDictStringExpr(ke, cp.opts.NullSemantics); ok {
			p.keyKind = dictEvalKeyStringExpr
			p.keySlot = slot
			p.keyExpr = ke
			usesDictFeature = true
		} else {
			return columnarDictEvalPlan{}, false
		}
	}

	p.aggs = make([]dictEvalAggSpec, len(cp.groupAggs))
	p.sameColOnly = p.keySlot >= 0
	for i, a := range cp.groupAggs {
		switch a.op {
		case AggCountStar:
			p.aggs[i] = dictEvalAggSpec{op: AggCountStar, kind: dictEvalAggCountStar, colSlot: -1}
		case AggCount, AggSum, AggAvg, AggMin, AggMax:
			if slot, lenMode, ok := extractDirectDictLenFuncSlot(a.expr); ok {
				p.aggs[i] = dictEvalAggSpec{op: a.op, kind: dictEvalAggLength, colSlot: slot, lenMode: lenMode}
				p.hasLenAgg = true
				usesDictFeature = true
				if slot != p.keySlot {
					p.sameColOnly = false
				}
				continue
			}
			if a.expr != nil && a.expr.kind == ExprFieldRef && a.expr.slotIdx >= 0 && len(a.expr.subPath) == 0 {
				slot := a.expr.slotIdx
				if slot == p.keySlot && (a.op == AggCount || a.op == AggMin || a.op == AggMax) {
					p.aggs[i] = dictEvalAggSpec{op: a.op, kind: dictEvalAggSameDictField, colSlot: slot}
					continue
				}
				// Plain int64 field agg (e.g. mixed with length(dictCol) agg).
				p.aggs[i] = dictEvalAggSpec{op: a.op, kind: dictEvalAggInt64Field, colSlot: slot}
				p.sameColOnly = false
				continue
			}
			return columnarDictEvalPlan{}, false
		default:
			return columnarDictEvalPlan{}, false
		}
	}

	// Only activate this plan when at least one dictionary-eval feature is used
	// (REGEXP_REPLACE key, length(col) agg, or same-column string MIN/MAX on a dict key).
	if !usesDictFeature {
		hasSameDictAgg := false
		if p.keyKind == dictEvalKeyField {
			for _, a := range p.aggs {
				if a.kind == dictEvalAggSameDictField {
					hasSameDictAgg = true
					break
				}
			}
		}
		if !hasSameDictAgg {
			return columnarDictEvalPlan{}, false
		}
	}
	return p, true
}

// accumulateColumnarDictEvalPart dispatches batch to the appropriate
// dictionary-level evaluation path for plan. Returns (true, err) if handled,
// or (false, nil) to fall back to generic row evaluation.
func accumulateColumnarDictEvalPart(
	ctx context.Context,
	batch *collections.ProjectedColumnBatch,
	plan columnarDictEvalPlan,
	filtered bool,
	matched []int,
	tbl *arenaGroupTable,
	scratch *ExecutorScratch,
) (bool, error) {
	if batch.Rows == 0 || (filtered && len(matched) == 0) {
		return true, nil
	}
	switch plan.keyKind {
	case dictEvalKeyGlobal:
		return accumulateGlobalDictLenPart(ctx, batch, plan, filtered, matched, tbl)
	case dictEvalKeyRegexpReplace:
		if !plan.sameColOnly {
			return false, nil
		}
		return accumulateSameDictColPart(ctx, batch, plan, filtered, matched, tbl, scratch)
	case dictEvalKeyField:
		if plan.keySlot < 0 || plan.keySlot >= len(batch.Columns) {
			return false, nil
		}
		keyCol := &batch.Columns[plan.keySlot]
		if keyCol.Kind == collections.ProjectedColumnString && isDictStringColumn(keyCol, batch.Rows) {
			if plan.sameColOnly {
				return accumulateSameDictColPart(ctx, batch, plan, filtered, matched, tbl, scratch)
			}
			return accumulateDictKeyDictLenPart(ctx, batch, plan, filtered, matched, tbl, scratch)
		}
		if keyCol.Kind == collections.ProjectedColumnInt64 && len(keyCol.Int64s) == batch.Rows {
			return accumulateInt64KeyDictLenPart(ctx, batch, plan, filtered, matched, tbl, scratch)
		}
		return false, nil
	default:
		return false, nil
	}
}

// sameDictKeyMeta packs a local group key's hash and arena slice span into a
// single 16-byte value (4 entries per 64B cache line) so probe verification
// touches 1 cache line instead of 3 separate slices.
type sameDictKeyMeta struct {
	hash   uint64
	off    uint32
	length uint32
}

// bePrefix8 returns the big-endian uint64 formed by the first up to 8 bytes of
// b (zero-padded on the right when len(b) < 8). For all byte slices a, b:
//   - bePrefix8(a) < bePrefix8(b) implies bytes.Compare(a, b) < 0
//   - bePrefix8(a) > bePrefix8(b) implies bytes.Compare(a, b) > 0
//
// Only equal prefixes require inspecting remaining bytes.
func bePrefix8(b []byte) uint64 {
	if len(b) >= 8 {
		return binary.BigEndian.Uint64(b[:8])
	}
	var v uint64
	for i := 0; i < len(b); i++ {
		v |= uint64(b[i]) << (56 - uint(i)*8)
	}
	return v
}

// fastBytesCompare compares a and b lexicographically with an inline 8-byte
// big-endian prefix fast path before falling back to bytes.Compare.
func fastBytesCompare(a, b []byte) int {
	if len(a) >= 8 && len(b) >= 8 {
		pa := binary.BigEndian.Uint64(a[:8])
		pb := binary.BigEndian.Uint64(b[:8])
		if pa != pb {
			if pa < pb {
				return -1
			}
			return 1
		}
		return bytes.Compare(a[8:], b[8:])
	}
	return bytes.Compare(a, b)
}

// compareBytesAfterPrefix8 compares a and b when their 8-byte big-endian
// prefixes (bePrefix8) are already known to be equal.
func compareBytesAfterPrefix8(a, b []byte) int {
	if len(a) >= 8 && len(b) >= 8 {
		return fastBytesCompare(a[8:], b[8:])
	}
	return bytes.Compare(a, b)
}

// sameDictLocalGroupTable is a flat, pointer-free open-addressed byte-arena
// pre-aggregator for per-part dictionary transforms (e.g. REGEXP_REPLACE)
// where many dictionary entries collapse to fewer output group keys.
// Storing only primitive slices eliminates GC scanning and reduces calls into
// the worker's arenaGroupTable by the dictionary-to-output collapse ratio.
type sameDictLocalGroupTable struct {
	tags         []uint8
	slotIdx      []int32
	keyHashes    []sameDictKeyMeta
	keyArena     []byte
	aggs         []fastIntAggAccum
	minMaxCodes  []int32  // winning dict code per (group, agg) for string MIN/MAX (-1 = unset)
	minMaxPrefix []uint64 // cached 8-byte big-endian prefix of winning dict entry for string MIN/MAX
	numAggs      int
	hasStrExt    bool
	limit        int
}

var sameDictLocalGroupTablePool sync.Pool // *sameDictLocalGroupTable

func acquireSameDictLocalGroupTable(initCap int, numAggs int, hasStrExt bool) *sameDictLocalGroupTable {
	return acquireSameDictLocalGroupTableBounded(initCap, numAggs, hasStrExt, 0)
}

func acquireSameDictLocalGroupTableBounded(initCap int, numAggs int, hasStrExt bool, maxBytes int64) *sameDictLocalGroupTable {
	if initCap < 64 {
		initCap = 64
	}
	c := 64
	for c < initCap {
		c <<= 1
	}
	if maxBytes > 0 {
		for c > 64 && int64(c)*5 > maxBytes {
			c >>= 1
		}
	}
	if p := sameDictLocalGroupTablePool.Get(); p != nil {
		t := p.(*sameDictLocalGroupTable)
		if maxBytes > 0 && t.approxBytes() > maxBytes {
			sameDictLocalGroupTablePool.Put(t)
		} else {
			if len(t.tags) < c {
				needTagBytes := int64(c) * 5
				if maxBytes <= 0 || t.approxBytes()-int64(len(t.tags))*5+needTagBytes <= maxBytes {
					t.tags = make([]uint8, c)
					t.slotIdx = make([]int32, c)
					t.limit = (c * 7) / 10
				} else {
					clear(t.tags)
				}
			} else {
				clear(t.tags)
			}
			t.keyHashes = t.keyHashes[:0]
			t.keyArena = t.keyArena[:0]
			t.aggs = t.aggs[:0]
			t.minMaxCodes = t.minMaxCodes[:0]
			t.minMaxPrefix = t.minMaxPrefix[:0]
			t.numAggs = numAggs
			t.hasStrExt = hasStrExt
			return t
		}
	}
	limit := (c * 7) / 10
	entryCap := limit
	arenaCap := min(entryCap*16, 256<<10)
	if maxBytes > 0 {
		tagBytes := int64(c) * 5
		rem := maxBytes - tagBytes
		if rem <= 0 {
			entryCap = 0
			arenaCap = 0
		} else {
			perEntry := int64(16 + numAggs*32)
			if hasStrExt {
				perEntry += int64(numAggs * 12)
			}
			if maxEntries := int((rem / 2) / perEntry); maxEntries < entryCap {
				entryCap = maxEntries
			}
			remAfterEntries := rem - int64(entryCap)*perEntry
			if remAfterEntries < int64(arenaCap) {
				if remAfterEntries > 0 {
					arenaCap = int(remAfterEntries)
				} else {
					arenaCap = 0
				}
			}
		}
	}
	t := &sameDictLocalGroupTable{
		tags:      make([]uint8, c),
		slotIdx:   make([]int32, c),
		numAggs:   numAggs,
		hasStrExt: hasStrExt,
		limit:     limit,
	}
	if entryCap > 0 {
		t.keyHashes = make([]sameDictKeyMeta, 0, entryCap)
		if numAggs > 0 {
			t.aggs = make([]fastIntAggAccum, 0, entryCap*numAggs)
			if hasStrExt {
				t.minMaxCodes = make([]int32, 0, entryCap*numAggs)
				t.minMaxPrefix = make([]uint64, 0, entryCap*numAggs)
			}
		}
	}
	if arenaCap > 0 {
		t.keyArena = make([]byte, 0, arenaCap)
	}
	return t
}

func releaseSameDictLocalGroupTable(t *sameDictLocalGroupTable) {
	if t == nil || t.approxBytes() > maxPooledColumnarSlabBytes {
		return
	}
	t.keyHashes = t.keyHashes[:0]
	t.keyArena = t.keyArena[:0]
	t.aggs = t.aggs[:0]
	t.minMaxCodes = t.minMaxCodes[:0]
	t.minMaxPrefix = t.minMaxPrefix[:0]
	sameDictLocalGroupTablePool.Put(t)
}

func (t *sameDictLocalGroupTable) approxBytes() int64 {
	return int64(len(t.tags))*5 +
		int64(cap(t.keyHashes))*16 +
		int64(cap(t.keyArena)) +
		int64(cap(t.aggs))*32 +
		int64(cap(t.minMaxCodes))*4 +
		int64(cap(t.minMaxPrefix))*8
}

func (t *sameDictLocalGroupTable) grow() {
	newCap := len(t.tags) * 2
	newTags := make([]uint8, newCap)
	newSlot := make([]int32, newCap)
	mask := uint64(newCap - 1)
	for i := range t.keyHashes {
		h := t.keyHashes[i].hash
		tag := uint8(h >> 56)
		if tag == 0 {
			tag = 1
		}
		pos := h & mask
		for newTags[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newTags[pos] = tag
		newSlot[pos] = int32(i)
	}
	t.tags = newTags
	t.slotIdx = newSlot
	t.limit = (newCap * 7) / 10
}

func (t *sameDictLocalGroupTable) keyBytes(idx int) []byte {
	m := t.keyHashes[idx]
	return t.keyArena[m.off : m.off+m.length]
}

func (t *sameDictLocalGroupTable) projectedBytesAfterInsert(addLen int) int64 {
	tagsLen := int64(len(t.tags))
	if len(t.keyHashes) >= t.limit {
		tagsLen *= 2
	}
	keysCap := int64(cap(t.keyHashes))
	if len(t.keyHashes)+1 > cap(t.keyHashes) {
		keysCap = max(keysCap*2, int64(len(t.keyHashes)+1))
	}
	arenaCap := int64(cap(t.keyArena))
	needArena := int64(len(t.keyArena)) + int64(addLen)
	if needArena > arenaCap {
		arenaCap = max(arenaCap*2, needArena)
	}
	aggsCap := int64(cap(t.aggs))
	if t.numAggs > 0 && len(t.aggs)+t.numAggs > cap(t.aggs) {
		aggsCap = max(aggsCap*2, int64(len(t.aggs)+t.numAggs))
	}
	mmCap := int64(cap(t.minMaxCodes))
	mmPfxCap := int64(cap(t.minMaxPrefix))
	if t.hasStrExt && t.numAggs > 0 {
		if len(t.minMaxCodes)+t.numAggs > cap(t.minMaxCodes) {
			mmCap = max(mmCap*2, int64(len(t.minMaxCodes)+t.numAggs))
		}
		if len(t.minMaxPrefix)+t.numAggs > cap(t.minMaxPrefix) {
			mmPfxCap = max(mmPfxCap*2, int64(len(t.minMaxPrefix)+t.numAggs))
		}
	}
	return tagsLen*5 + keysCap*16 + arenaCap + aggsCap*32 + mmCap*4 + mmPfxCap*8
}

func (t *sameDictLocalGroupTable) findOrInsertBytes(b []byte, h uint64, tbl *arenaGroupTable) (int, bool, error) {
	tag := uint8(h >> 56)
	if tag == 0 {
		tag = 1
	}
	tags := t.tags
	slotIdx := t.slotIdx
	keys := t.keyHashes
	keyArena := t.keyArena
	blen := uint32(len(b))
	mask := uint64(len(tags) - 1)
	pos := h & mask
	for {
		tg := tags[pos]
		if tg == 0 {
			break
		}
		if tg == tag {
			idx := int(slotIdx[pos])
			km := keys[idx]
			if km.hash == h && km.length == blen {
				a := keyArena[km.off : km.off+blen]
				if blen >= 8 {
					if binary.LittleEndian.Uint64(a[:8]) == binary.LittleEndian.Uint64(b[:8]) &&
						binary.LittleEndian.Uint64(a[blen-8:]) == binary.LittleEndian.Uint64(b[blen-8:]) {
						if blen <= 16 {
							return idx, true, nil
						}
						if blen <= 24 {
							if binary.LittleEndian.Uint64(a[8:16]) == binary.LittleEndian.Uint64(b[8:16]) {
								return idx, true, nil
							}
						} else if bytes.Equal(a[8:blen-8], b[8:blen-8]) {
							return idx, true, nil
						}
					}
				} else if fastBytesEqualSameLen(a, b) {
					return idx, true, nil
				}
			}
		}
		pos = (pos + 1) & mask
	}

	if uint64(len(keyArena))+uint64(len(b)) > math.MaxUint32 {
		return -1, false, nil
	}
	if tbl != nil && tbl.maxMemBytes > 0 {
		if err := tbl.checkMemory(t.projectedBytesAfterInsert(len(b))); err != nil {
			return -1, true, err
		}
	}

	if len(t.keyHashes) >= t.limit {
		t.grow()
		tags = t.tags
		slotIdx = t.slotIdx
		mask = uint64(len(tags) - 1)
		pos = h & mask
		for tags[pos] != 0 {
			pos = (pos + 1) & mask
		}
	}

	idx := len(t.keyHashes)
	tags[pos] = tag
	slotIdx[pos] = int32(idx)
	off := uint32(len(t.keyArena))
	t.keyArena = append(t.keyArena, b...)
	t.keyHashes = append(t.keyHashes, sameDictKeyMeta{hash: h, off: off, length: blen})
	if t.numAggs > 0 {
		need := len(t.aggs) + t.numAggs
		if cap(t.aggs) >= need {
			oldLen := len(t.aggs)
			t.aggs = t.aggs[:need]
			clear(t.aggs[oldLen:need])
		} else {
			newCap := cap(t.aggs) * 2
			if newCap < need {
				newCap = need
			}
			grown := make([]fastIntAggAccum, need, newCap)
			copy(grown, t.aggs)
			t.aggs = grown
		}
		if t.hasStrExt {
			oldLen := len(t.minMaxCodes)
			needMM := oldLen + t.numAggs
			if cap(t.minMaxCodes) >= needMM {
				t.minMaxCodes = t.minMaxCodes[:needMM]
			} else {
				newCap := cap(t.minMaxCodes) * 2
				if newCap < needMM {
					newCap = needMM
				}
				grown := make([]int32, needMM, newCap)
				copy(grown, t.minMaxCodes)
				t.minMaxCodes = grown
			}
			for i := oldLen; i < needMM; i++ {
				t.minMaxCodes[i] = -1
			}
			if cap(t.minMaxPrefix) >= needMM {
				t.minMaxPrefix = t.minMaxPrefix[:needMM]
				clear(t.minMaxPrefix[oldLen:needMM])
			} else {
				newCap := cap(t.minMaxPrefix) * 2
				if newCap < needMM {
					newCap = needMM
				}
				grown := make([]uint64, needMM, newCap)
				copy(grown, t.minMaxPrefix)
				t.minMaxPrefix = grown
			}
		}
	}
	return idx, true, nil
}

// accumulateSameDictColPart executes GROUP BY col or GROUP BY REGEXP_REPLACE(col, ...)
// when every aggregate depends only on col (e.g. ClickBench Q28:
// REGEXP_REPLACE(Referer, ...) AS k, AVG(length(Referer)), COUNT(*), MIN(Referer)).
//
// Row loop does only codeCounts[code]++ (zero regex, zero utf8.RuneCount, zero
// string hashing, zero tuple materialization); expressions and group-table updates
// run ONCE per unique active dictionary entry per part.
func accumulateSameDictColPart(
	ctx context.Context,
	batch *collections.ProjectedColumnBatch,
	plan columnarDictEvalPlan,
	filtered bool,
	matched []int,
	tbl *arenaGroupTable,
	scratch *ExecutorScratch,
) (bool, error) {
	if plan.keySlot < 0 || plan.keySlot >= len(batch.Columns) {
		return false, nil
	}
	keyCol := &batch.Columns[plan.keySlot]
	if !isDictStringColumn(keyCol, batch.Rows) {
		return false, nil
	}
	if keyCol.Missing != nil && tbl.semantics != NullSemanticsSQL {
		return false, nil
	}
	dictLen := dictColumnLen(keyCol)
	if tbl.maxMemBytes > 0 && int64(dictLen)*8 > tbl.maxMemBytes/2 {
		return false, nil
	}

	codeCounts := acquireInt64Slab(dictLen)
	defer releaseInt64Slab(codeCounts)
	var nullRows int64
	if codesU32 := keyCol.DictCodesU32; len(codesU32) == batch.Rows {
		nullRows = countDictKeyHistogram(codesU32, keyCol, batch.Visible, filtered, matched, codeCounts, true)
	} else {
		nullRows = countDictKeyHistogram(keyCol.DictCodes, keyCol, batch.Visible, filtered, matched, codeCounts, true)
	}

	numAggs := len(plan.aggs)
	isRegexp := plan.keyKind == dictEvalKeyRegexpReplace
	var fastCapture *anchoredPrefixCaptureRegexp
	if isRegexp && plan.keyExpr != nil {
		fastCapture = plan.keyExpr.fastAnchoredCapture
	}
	dictBytes := keyCol.DictBytes
	dictOffsets := keyCol.DictOffsets
	dictArena := keyCol.DictArena
	hasFlat := len(dictOffsets) > 1
	if hasFlat && len(dictOffsets) >= dictLen+1 {
		dictOffsets = dictOffsets[:dictLen+1]
	}
	dictRuneLens := keyCol.DictRuneLens
	hasRuneLens := plan.hasLenAgg && len(dictRuneLens) >= dictLen
	if hasRuneLens {
		dictRuneLens = dictRuneLens[:dictLen]
	}
	allASCII := plan.hasLenAgg && !hasRuneLens && keyCol.DictAllASCII
	validUTF8 := plan.hasLenAgg && !hasRuneLens && !allASCII && keyCol.DictValidUTF8

	if isRegexp {
		hasStrExt := false
		for _, a := range plan.aggs {
			if a.kind == dictEvalAggSameDictField && (a.op == AggMin || a.op == AggMax) {
				hasStrExt = true
				break
			}
		}
		initCap := dictLen
		if initCap > 16384 {
			initCap = 16384
		}
		var localBudget int64
		if tbl.maxMemBytes > 0 {
			localBudget = tbl.maxMemBytes / 4
			if localBudget < 1 {
				localBudget = 1
			}
			if maxCap := int(tbl.maxMemBytes / 10); maxCap < initCap {
				initCap = maxCap
			}
		}
		local := acquireSameDictLocalGroupTableBounded(initCap, numAggs, hasStrExt, localBudget)
		defer releaseSameDictLocalGroupTable(local)
		if tbl.maxMemBytes > 0 {
			if err := tbl.checkMemory(local.approxBytes()); err != nil {
				return false, nil
			}
		}

		for ci, cnt := range codeCounts {
			if cnt == 0 {
				continue
			}
			if ci&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
			}
			var rawBytes []byte
			if hasFlat {
				rawBytes = dictArena[dictOffsets[ci]:dictOffsets[ci+1]]
			} else if dictBytes != nil {
				rawBytes = dictBytes[ci]
			} else {
				rawBytes = []byte(keyCol.Dict[ci])
			}

			var keyBytes []byte
			if fastCapture != nil {
				if captured, ok := fastCapture.Extract(rawBytes); ok {
					keyBytes = captured
				} else {
					keyBytes = rawBytes
				}
			} else {
				out, err := replaceAllRegexpBounded(plan.keyExpr.re, plan.keyExpr.reMode, rawBytes, plan.keyExpr.replBytes, &scratch.RowArena)
				if err != nil {
					scratch.RowArena.Reset()
					return true, err
				}
				keyBytes = out
			}

			var runeLen int64
			if plan.hasLenAgg {
				if hasRuneLens {
					runeLen = int64(dictRuneLens[ci])
				} else if allASCII {
					runeLen = int64(len(rawBytes))
				} else if validUTF8 {
					runeLen = int64(dictRuneCountValidUTF8Bytes(rawBytes))
				} else {
					runeLen = int64(dictRuneCountBytes(rawBytes))
				}
			}

			kh := xxh3.Hash(keyBytes)
			gi, fits, err := local.findOrInsertBytes(keyBytes, kh, tbl)
			if err != nil {
				if fastCapture == nil {
					scratch.RowArena.Reset()
				}
				return true, err
			}
			if !fits {
				// Fallback for an entry that would overflow uint32 local arena: write directly to tbl.
				scratch.GroupKeys[0] = StringBytesValue(keyBytes)
				entryIdx, err := tbl.findOrCreateGroupWithHash(kh^0x9e3779b97f4a7c15, scratch.GroupKeys)
				if err != nil {
					if fastCapture == nil {
						scratch.RowArena.Reset()
					}
					return true, err
				}
				aggBase := entryIdx * numAggs
				for ai, a := range plan.aggs {
					st := &tbl.aggs[aggBase+ai]
					switch a.kind {
					case dictEvalAggCountStar:
						st.count += cnt
					case dictEvalAggSameDictField:
						switch a.op {
						case AggCount:
							st.count += cnt
						case AggMin, AggMax:
							if err := tbl.updateAggState(st, StringBytesValue(rawBytes)); err != nil {
								if fastCapture == nil {
									scratch.RowArena.Reset()
								}
								return true, err
							}
						}
					case dictEvalAggLength:
						lenVal := runeLen
						if a.lenMode == dictEvalLenBytes {
							lenVal = int64(len(rawBytes))
						} else if a.lenMode == dictEvalLenBits {
							lenVal = int64(len(rawBytes)) * 8
						}
						switch a.op {
						case AggCount:
							st.count += cnt
						case AggSum, AggAvg:
							hi, lo := bits.Mul64(uint64(lenVal), uint64(cnt))
							acc := fastIntAggAccum{count: cnt, sumLo: lo, sumHi: int64(hi)}
							if err := acc.applyToArenaState(tbl, st, a.op); err != nil {
								if fastCapture == nil {
									scratch.RowArena.Reset()
								}
								return true, err
							}
						case AggMin, AggMax:
							if err := tbl.updateAggState(st, Int64Value(lenVal)); err != nil {
								if fastCapture == nil {
									scratch.RowArena.Reset()
								}
								return true, err
							}
						}
					}
				}
				if fastCapture == nil {
					scratch.RowArena.Reset()
				}
				continue
			}

			var rawPfx uint64
			if hasStrExt {
				rawPfx = bePrefix8(rawBytes)
			}

			lBase := gi * numAggs
			for ai, a := range plan.aggs {
				acc := &local.aggs[lBase+ai]
				switch a.kind {
				case dictEvalAggCountStar:
					acc.count += cnt
				case dictEvalAggSameDictField:
					switch a.op {
					case AggCount:
						acc.count += cnt
					case AggMin:
						best := local.minMaxCodes[lBase+ai]
						if best < 0 {
							local.minMaxCodes[lBase+ai] = int32(ci)
							local.minMaxPrefix[lBase+ai] = rawPfx
						} else if bestPfx := local.minMaxPrefix[lBase+ai]; rawPfx < bestPfx {
							local.minMaxCodes[lBase+ai] = int32(ci)
							local.minMaxPrefix[lBase+ai] = rawPfx
						} else if rawPfx == bestPfx {
							var bestBytes []byte
							if hasFlat {
								bestBytes = dictArena[dictOffsets[best]:dictOffsets[best+1]]
							} else if dictBytes != nil {
								bestBytes = dictBytes[best]
							} else {
								bestBytes = []byte(keyCol.Dict[best])
							}
							if compareBytesAfterPrefix8(rawBytes, bestBytes) < 0 {
								local.minMaxCodes[lBase+ai] = int32(ci)
							}
						}
					case AggMax:
						best := local.minMaxCodes[lBase+ai]
						if best < 0 {
							local.minMaxCodes[lBase+ai] = int32(ci)
							local.minMaxPrefix[lBase+ai] = rawPfx
						} else if bestPfx := local.minMaxPrefix[lBase+ai]; rawPfx > bestPfx {
							local.minMaxCodes[lBase+ai] = int32(ci)
							local.minMaxPrefix[lBase+ai] = rawPfx
						} else if rawPfx == bestPfx {
							var bestBytes []byte
							if hasFlat {
								bestBytes = dictArena[dictOffsets[best]:dictOffsets[best+1]]
							} else if dictBytes != nil {
								bestBytes = dictBytes[best]
							} else {
								bestBytes = []byte(keyCol.Dict[best])
							}
							if compareBytesAfterPrefix8(rawBytes, bestBytes) > 0 {
								local.minMaxCodes[lBase+ai] = int32(ci)
							}
						}
					}
				case dictEvalAggLength:
					lenVal := runeLen
					if a.lenMode == dictEvalLenBytes {
						lenVal = int64(len(rawBytes))
					} else if a.lenMode == dictEvalLenBits {
						lenVal = int64(len(rawBytes)) * 8
					}
					switch a.op {
					case AggCount:
						acc.count += cnt
					case AggSum, AggAvg:
						hi, lo := bits.Mul64(uint64(lenVal), uint64(cnt))
						delta := fastIntAggAccum{count: cnt, sumLo: lo, sumHi: int64(hi)}
						acc.mergeInt(&delta, a.op)
					case AggMin:
						if acc.count == 0 || lenVal < acc.ext {
							acc.ext = lenVal
						}
						acc.count += cnt
					case AggMax:
						if acc.count == 0 || lenVal > acc.ext {
							acc.ext = lenVal
						}
						acc.count += cnt
					}
				}
			}
			if fastCapture == nil {
				scratch.RowArena.Reset()
			}
		}

		// Flush unique per-part output groups into worker's arenaGroupTable.
		// Keep local workspace bytes reserved against the query memory budget
		// throughout the flush so combined (tbl + local) memory never exceeds maxMemBytes.
		localBytes := local.approxBytes()
		if tbl.maxMemBytes > 0 && tbl.sharedMem != nil && localBytes > 0 {
			if tbl.sharedMem.Add(localBytes) > tbl.maxMemBytes {
				tbl.sharedMem.Add(-localBytes)
				return true, ErrMemoryLimitExceeded
			}
			defer tbl.sharedMem.Add(-localBytes)
		}
		// When sharedMem == nil, tbl.checkMemory only sees tbl.memoryUsed(), so pass localBytes explicitly.
		unsharedLocalBytes := int64(0)
		if tbl.sharedMem == nil {
			unsharedLocalBytes = localBytes
		}
		if len(local.keyHashes) > 64 && (tbl.maxMemBytes <= 0 || tbl.sharedMem != nil) {
			tbl.reserveForMerge(len(local.keyHashes))
		}
		for gi := range local.keyHashes {
			kh := local.keyHashes[gi].hash
			if gi&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
			}
			kb := local.keyBytes(gi)
			if tbl.maxMemBytes > 0 {
				if err := tbl.checkMemory(unsharedLocalBytes + int64(len(kb))); err != nil {
					return true, err
				}
			}
			scratch.GroupKeys[0] = StringBytesValue(kb)
			entryIdx, err := tbl.findOrCreateGroupWithHash(kh^0x9e3779b97f4a7c15, scratch.GroupKeys)
			if err != nil {
				return true, err
			}
			aggBase := entryIdx * numAggs
			lBase := gi * numAggs
			for ai, a := range plan.aggs {
				st := &tbl.aggs[aggBase+ai]
				switch a.kind {
				case dictEvalAggCountStar:
					st.count += local.aggs[lBase+ai].count
				case dictEvalAggSameDictField:
					switch a.op {
					case AggCount:
						st.count += local.aggs[lBase+ai].count
					case AggMin, AggMax:
						if best := local.minMaxCodes[lBase+ai]; best >= 0 {
							var raw []byte
							if hasFlat {
								raw = dictArena[dictOffsets[best]:dictOffsets[best+1]]
							} else if dictBytes != nil {
								raw = dictBytes[best]
							} else {
								raw = []byte(keyCol.Dict[best])
							}
							if tbl.maxMemBytes > 0 {
								if err := tbl.checkMemory(unsharedLocalBytes + int64(len(raw))); err != nil {
									return true, err
								}
							}
							if err := tbl.updateAggState(st, StringBytesValue(raw)); err != nil {
								return true, err
							}
						}
					}
				case dictEvalAggLength:
					switch a.op {
					case AggCount:
						st.count += local.aggs[lBase+ai].count
					case AggSum, AggAvg, AggMin, AggMax:
						if err := local.aggs[lBase+ai].applyToArenaState(tbl, st, a.op); err != nil {
							return true, err
						}
					}
				}
			}
			if tbl.maxMemBytes > 0 && unsharedLocalBytes > 0 {
				if err := tbl.checkMemory(unsharedLocalBytes); err != nil {
					return true, err
				}
			}
			if tbl.sharedMem != nil && tbl.memoryUsed() > tbl.accountedBytes {
				if err := tbl.commitMemory(); err != nil {
					return true, err
				}
			}
		}
	} else {
		preHashes := keyCol.DictHashes
		hasPreHashes := len(preHashes) >= dictLen
		if hasPreHashes {
			preHashes = preHashes[:dictLen]
		}
		for ci, cnt := range codeCounts {
			if cnt == 0 {
				continue
			}
			if ci&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
			}
			var rawBytes []byte
			if hasFlat {
				rawBytes = dictArena[dictOffsets[ci]:dictOffsets[ci+1]]
			} else if dictBytes != nil {
				rawBytes = dictBytes[ci]
			} else {
				rawBytes = []byte(keyCol.Dict[ci])
			}

			scratch.GroupKeys[0] = StringBytesValue(rawBytes)
			var entryIdx int
			var err error
			if hasPreHashes {
				entryIdx, err = tbl.findOrCreateGroupWithHash(preHashes[ci]^0x9e3779b97f4a7c15, scratch.GroupKeys)
			} else {
				entryIdx, err = tbl.findOrCreateGroup(scratch.GroupKeys)
			}
			if err != nil {
				return true, err
			}

			var runeLen int64
			if plan.hasLenAgg {
				if hasRuneLens {
					runeLen = int64(dictRuneLens[ci])
				} else if allASCII {
					runeLen = int64(len(rawBytes))
				} else if validUTF8 {
					runeLen = int64(dictRuneCountValidUTF8Bytes(rawBytes))
				} else {
					runeLen = int64(dictRuneCountBytes(rawBytes))
				}
			}

			aggBase := entryIdx * numAggs
			for ai, a := range plan.aggs {
				st := &tbl.aggs[aggBase+ai]
				switch a.kind {
				case dictEvalAggCountStar:
					st.count += cnt
				case dictEvalAggSameDictField:
					switch a.op {
					case AggCount:
						st.count += cnt
					case AggMin, AggMax:
						if err := tbl.updateAggState(st, StringBytesValue(rawBytes)); err != nil {
							return true, err
						}
					}
				case dictEvalAggLength:
					lenVal := runeLen
					if a.lenMode == dictEvalLenBytes {
						lenVal = int64(len(rawBytes))
					} else if a.lenMode == dictEvalLenBits {
						lenVal = int64(len(rawBytes)) * 8
					}
					switch a.op {
					case AggCount:
						st.count += cnt
					case AggSum, AggAvg:
						hi, lo := bits.Mul64(uint64(lenVal), uint64(cnt))
						acc := fastIntAggAccum{count: cnt, sumLo: lo, sumHi: int64(hi)}
						if err := acc.applyToArenaState(tbl, st, a.op); err != nil {
							return true, err
						}
					case AggMin, AggMax:
						if err := tbl.updateAggState(st, Int64Value(lenVal)); err != nil {
							return true, err
						}
					}
				}
			}
			if tbl.sharedMem != nil && tbl.memoryUsed() > tbl.accountedBytes {
				if err := tbl.commitMemory(); err != nil {
					return true, err
				}
			}
		}
	}

	if nullRows > 0 {
		scratch.GroupKeys[0] = NullValue()
		entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
		if err != nil {
			return true, err
		}
		aggBase := entryIdx * numAggs
		for ai, a := range plan.aggs {
			if a.kind == dictEvalAggCountStar {
				tbl.aggs[aggBase+ai].count += nullRows
			}
		}
		if tbl.sharedMem != nil && tbl.memoryUsed() > tbl.accountedBytes {
			if err := tbl.commitMemory(); err != nil {
				return true, err
			}
		}
	}
	return true, nil
}

// prepareDictLenCaches validates all aggregate columns in plan against batch
// and acquires pooled lazy []uint32 rune-length caches (encoded as runeLen+1
// so 0 means uncomputed — zero GC pointers, pooled across parts).
// Callers must invoke releaseDictLenCaches(plan.aggs, caches) when done.
func prepareDictLenCaches(
	batch *collections.ProjectedColumnBatch,
	plan columnarDictEvalPlan,
	maxMem int64,
) ([][]uint32, bool) {
	n := batch.Rows
	caches := make([][]uint32, len(plan.aggs))
	var totalBytes int64
	for i, a := range plan.aggs {
		switch a.kind {
		case dictEvalAggCountStar:
			continue
		case dictEvalAggLength:
			if a.colSlot < 0 || a.colSlot >= len(batch.Columns) {
				releaseDictLenCaches(plan.aggs[:i], caches[:i])
				return nil, false
			}
			col := &batch.Columns[a.colSlot]
			if !isDictColumnLenReady(col, n, a.lenMode) {
				releaseDictLenCaches(plan.aggs[:i], caches[:i])
				return nil, false
			}
			// O(1) length via DictByteLens/offsets (octet_length/bit_length) or
			// cached DictRuneLens/DictAllASCII: zero memo slab allocation and
			// zero byte scanning.
			if a.lenMode != dictEvalLenRunes || col.DictAllASCII || len(col.DictRuneLens) >= dictColumnLen(col) {
				continue
			}
			// Share a single cache slice when multiple aggregates reference the same dict slot
			// (linear scan over the tiny aggs slice avoids a heap map allocation per part).
			var shared []uint32
			for prev := 0; prev < i; prev++ {
				if plan.aggs[prev].kind == dictEvalAggLength && plan.aggs[prev].colSlot == a.colSlot {
					shared = caches[prev]
					break
				}
			}
			if shared != nil {
				caches[i] = shared
				continue
			}
			dLen := dictColumnLen(col)
			totalBytes += int64(dLen) * 4
			if maxMem > 0 && totalBytes > maxMem/2 {
				releaseDictLenCaches(plan.aggs[:i], caches[:i])
				return nil, false
			}
			caches[i] = acquireUint32Slab(dLen)
		case dictEvalAggInt64Field:
			if a.colSlot < 0 || a.colSlot >= len(batch.Columns) {
				releaseDictLenCaches(plan.aggs[:i], caches[:i])
				return nil, false
			}
			col := &batch.Columns[a.colSlot]
			if col.Kind != collections.ProjectedColumnInt64 || len(col.Int64s) != n {
				releaseDictLenCaches(plan.aggs[:i], caches[:i])
				return nil, false
			}
		default:
			releaseDictLenCaches(plan.aggs[:i], caches[:i])
			return nil, false
		}
	}
	return caches, true
}

func releaseDictLenCaches(aggs []dictEvalAggSpec, caches [][]uint32) {
	if len(caches) == 0 {
		return
	}
	for i, a := range aggs {
		if a.kind != dictEvalAggLength || caches[i] == nil {
			continue
		}
		// Release each unique slot slice exactly once.
		dup := false
		for prev := 0; prev < i; prev++ {
			if aggs[prev].kind == dictEvalAggLength && aggs[prev].colSlot == a.colSlot {
				dup = true
				break
			}
		}
		if !dup {
			releaseUint32Slab(caches[i])
		}
	}
}

func updateDictLenAggsRow(
	batch *collections.ProjectedColumnBatch,
	aggs []dictEvalAggSpec,
	lenCaches [][]uint32,
	dst []fastIntAggAccum,
	r int,
) {
	for ai, a := range aggs {
		acc := &dst[ai]
		switch a.kind {
		case dictEvalAggCountStar:
			acc.count++
		case dictEvalAggLength:
			col := &batch.Columns[a.colSlot]
			if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) {
				continue
			}
			c, ok := colDictCodeAt(col, r)
			if !ok || uint64(c) >= uint64(dictColumnLen(col)) {
				continue
			}
			if a.op == AggCount {
				acc.count++
				continue
			}
			var cache []uint32
			if lenCaches != nil {
				cache = lenCaches[ai]
			}
			v := dictColumnLenMemoAt(col, int(c), a.lenMode, cache)
			switch a.op {
			case AggSum, AggAvg:
				acc.addInt(v)
			case AggMin:
				if acc.count == 0 || v < acc.ext {
					acc.ext = v
				}
				acc.count++
			case AggMax:
				if acc.count == 0 || v > acc.ext {
					acc.ext = v
				}
				acc.count++
			}
		case dictEvalAggInt64Field:
			col := &batch.Columns[a.colSlot]
			if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) {
				continue
			}
			switch a.op {
			case AggCount:
				acc.count++
			case AggSum, AggAvg:
				acc.addInt(col.Int64s[r])
			case AggMin:
				v := col.Int64s[r]
				if acc.count == 0 || v < acc.ext {
					acc.ext = v
				}
				acc.count++
			case AggMax:
				v := col.Int64s[r]
				if acc.count == 0 || v > acc.ext {
					acc.ext = v
				}
				acc.count++
			}
		}
	}
}

// accumulateGlobalDictLenPart executes unfiltered or fast-filtered global
// aggregates involving length(dictCol) (e.g. SELECT AVG(length(URL)) FROM hits).
func accumulateGlobalDictLenPart(
	ctx context.Context,
	batch *collections.ProjectedColumnBatch,
	plan columnarDictEvalPlan,
	filtered bool,
	matched []int,
	tbl *arenaGroupTable,
) (bool, error) {
	numAggs := len(plan.aggs)

	// Fast dictionary-level batch path when all aggregates reference at most one
	// dictionary column via length(col) (plus optional COUNT(*)): count code
	// frequencies in a tight row loop and evaluate rune lengths ONCE per unique
	// active dictionary entry instead of once per row.
	singleSlot := -1
	canBatchDict := true
	needRunes := false
	needBytes := false
	for _, a := range plan.aggs {
		switch a.kind {
		case dictEvalAggCountStar:
		case dictEvalAggLength:
			if singleSlot < 0 {
				singleSlot = a.colSlot
			} else if singleSlot != a.colSlot {
				canBatchDict = false
			}
			if a.lenMode == dictEvalLenRunes {
				needRunes = true
			} else {
				needBytes = true
			}
		default:
			canBatchDict = false
		}
	}
	if canBatchDict && singleSlot >= 0 && singleSlot < len(batch.Columns) {
		col := &batch.Columns[singleSlot]
		lenReady := (!needRunes || isDictColumnLenReady(col, batch.Rows, dictEvalLenRunes)) &&
			(!needBytes || isDictColumnLenReady(col, batch.Rows, dictEvalLenBytes))
		if lenReady {
			dictLen := dictColumnLen(col)
			if tbl.maxMemBytes <= 0 || int64(dictLen)*8 <= tbl.maxMemBytes/2 {
				codeCounts := acquireInt64Slab(dictLen)
				defer releaseInt64Slab(codeCounts)
				var rowsSeen int64
				if codesU32 := col.DictCodesU32; len(codesU32) == batch.Rows {
					rowsSeen = countDictKeyHistogramRows(codesU32, col, batch.Rows, batch.Visible, filtered, matched, codeCounts)
				} else {
					rowsSeen = countDictKeyHistogramRows(col.DictCodes, col, batch.Rows, batch.Visible, filtered, matched, codeCounts)
				}
				if rowsSeen == 0 {
					return true, nil
				}
				partAggs := make([]fastIntAggAccum, numAggs)
				for ai, a := range plan.aggs {
					if a.kind == dictEvalAggCountStar {
						partAggs[ai].count = rowsSeen
					}
				}
				dictBytes := col.DictBytes
				dictOffsets := col.DictOffsets
				dictArena := col.DictArena
				hasFlat := len(dictOffsets) > 1
				dictRuneLens := col.DictRuneLens
				hasRuneLens := len(dictRuneLens) >= dictLen
				dictByteLens := col.DictByteLens
				hasByteLens := len(dictByteLens) >= dictLen
				allASCII := !hasRuneLens && col.DictAllASCII
				validUTF8 := !hasRuneLens && !allASCII && col.DictValidUTF8
				for ci, cnt := range codeCounts {
					if cnt == 0 {
						continue
					}
					if ci&1023 == 0 {
						if err := ctx.Err(); err != nil {
							return true, err
						}
					}
					var runeLen int64
					if needRunes {
						if hasRuneLens {
							runeLen = int64(dictRuneLens[ci])
						} else if allASCII {
							if hasFlat {
								runeLen = int64(dictOffsets[ci+1] - dictOffsets[ci])
							} else if dictBytes != nil {
								runeLen = int64(len(dictBytes[ci]))
							} else {
								runeLen = int64(len(col.Dict[ci]))
							}
						} else if validUTF8 {
							if hasFlat {
								runeLen = int64(dictRuneCountValidUTF8Bytes(dictArena[dictOffsets[ci]:dictOffsets[ci+1]]))
							} else if dictBytes != nil {
								runeLen = int64(dictRuneCountValidUTF8Bytes(dictBytes[ci]))
							} else {
								runeLen = int64(dictRuneCountValidUTF8String(col.Dict[ci]))
							}
						} else if hasFlat {
							runeLen = int64(dictRuneCountBytes(dictArena[dictOffsets[ci]:dictOffsets[ci+1]]))
						} else if dictBytes != nil {
							runeLen = int64(dictRuneCountBytes(dictBytes[ci]))
						} else {
							runeLen = int64(dictRuneCountString(col.Dict[ci]))
						}
					}
					var byteLen int64
					if needBytes {
						if hasByteLens {
							byteLen = int64(dictByteLens[ci])
						} else if hasFlat {
							byteLen = int64(dictOffsets[ci+1] - dictOffsets[ci])
						} else if dictBytes != nil {
							byteLen = int64(len(dictBytes[ci]))
						} else {
							byteLen = int64(len(col.Dict[ci]))
						}
					}
					for ai, a := range plan.aggs {
						if a.kind != dictEvalAggLength {
							continue
						}
						lenVal := runeLen
						if a.lenMode == dictEvalLenBytes {
							lenVal = byteLen
						} else if a.lenMode == dictEvalLenBits {
							lenVal = byteLen * 8
						}
						acc := &partAggs[ai]
						switch a.op {
						case AggCount:
							acc.count += cnt
						case AggSum, AggAvg:
							hi, lo := bits.Mul64(uint64(lenVal), uint64(cnt))
							delta := fastIntAggAccum{count: cnt, sumLo: lo, sumHi: int64(hi)}
							acc.mergeInt(&delta, a.op)
						case AggMin:
							if acc.count == 0 || lenVal < acc.ext {
								acc.ext = lenVal
							}
							acc.count += cnt
						case AggMax:
							if acc.count == 0 || lenVal > acc.ext {
								acc.ext = lenVal
							}
							acc.count += cnt
						}
					}
				}
				entryIdx, err := tbl.findOrCreateGroupWithHash(0, nil)
				if err != nil {
					return true, err
				}
				aggBase := entryIdx * numAggs
				for ai, a := range plan.aggs {
					if err := partAggs[ai].applyToArenaState(tbl, &tbl.aggs[aggBase+ai], a.op); err != nil {
						return true, err
					}
				}
				if tbl.sharedMem != nil && tbl.memoryUsed() > tbl.accountedBytes {
					if err := tbl.commitMemory(); err != nil {
						return true, err
					}
				}
				return true, nil
			}
		}
	}

	lenCaches, ok := prepareDictLenCaches(batch, plan, tbl.maxMemBytes)
	if !ok {
		return false, nil
	}
	defer releaseDictLenCaches(plan.aggs, lenCaches)
	partAggs := make([]fastIntAggAccum, numAggs)
	var rowsSeen int64

	if filtered {
		rowsSeen = int64(len(matched))
		for i, r := range matched {
			if i&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
			}
			updateDictLenAggsRow(batch, plan.aggs, lenCaches, partAggs, r)
		}
	} else {
		vis := batch.Visible
		for r := 0; r < batch.Rows; r++ {
			if r&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
			}
			if vis != nil && !vis[r] {
				continue
			}
			rowsSeen++
			updateDictLenAggsRow(batch, plan.aggs, lenCaches, partAggs, r)
		}
	}
	if rowsSeen == 0 {
		return true, nil
	}
	entryIdx, err := tbl.findOrCreateGroupWithHash(0, nil)
	if err != nil {
		return true, err
	}
	aggBase := entryIdx * numAggs
	for ai, a := range plan.aggs {
		if err := partAggs[ai].applyToArenaState(tbl, &tbl.aggs[aggBase+ai], a.op); err != nil {
			return true, err
		}
	}
	if tbl.sharedMem != nil && tbl.memoryUsed() > tbl.accountedBytes {
		if err := tbl.commitMemory(); err != nil {
			return true, err
		}
	}
	return true, nil
}

// int64SliceIsConstant reports whether every element in s equals s[0].
// Uses O(1) first/mid/last rejection followed by a 4x-unrolled XOR-OR scan.
func int64SliceIsConstant(s []int64) bool {
	n := len(s)
	if n <= 1 {
		return true
	}
	first := s[0]
	if s[n-1] != first || s[n>>1] != first {
		return false
	}
	i := 1
	for ; i+4 <= n; i += 4 {
		if (s[i]^first)|(s[i+1]^first)|(s[i+2]^first)|(s[i+3]^first) != 0 {
			return false
		}
	}
	for ; i < n; i++ {
		if s[i] != first {
			return false
		}
	}
	return true
}

// accumulateConstInt64KeySingleDictLenPart aggregates a part whose non-null
// int64 GROUP BY key is constant across all rows (Min == Max) and whose
// aggregates are all COUNT(*) or length(singleDictCol). It avoids hash-table
// allocation/probing entirely and uses either register-only O(1) length
// accumulation (when DictRuneLens or flat DictAllASCII is available) or a
// dictionary code-frequency histogram (computing UTF-8 rune lengths once per
// unique active dictionary entry).
func accumulateConstInt64KeySingleDictLenPart(
	ctx context.Context,
	batch *collections.ProjectedColumnBatch,
	plan columnarDictEvalPlan,
	constKey int64,
	singleSlot int,
	filtered bool,
	matched []int,
	tbl *arenaGroupTable,
	scratch *ExecutorScratch,
) (bool, error) {
	col := &batch.Columns[singleSlot]
	needRunes := false
	needBytes := false
	hasNonRuneMode := false
	for _, a := range plan.aggs {
		if a.kind != dictEvalAggLength {
			continue
		}
		if a.lenMode == dictEvalLenRunes {
			needRunes = true
		} else {
			needBytes = true
			hasNonRuneMode = true
		}
	}
	if (needRunes && !isDictColumnLenReady(col, batch.Rows, dictEvalLenRunes)) ||
		(needBytes && !isDictColumnLenReady(col, batch.Rows, dictEvalLenBytes)) {
		return false, nil
	}
	dictLen := dictColumnLen(col)
	numAggs := len(plan.aggs)
	dictRuneLens := col.DictRuneLens
	hasRuneLens := len(dictRuneLens) >= dictLen
	if hasRuneLens {
		dictRuneLens = dictRuneLens[:dictLen]
	}
	dictByteLens := col.DictByteLens
	hasByteLens := len(dictByteLens) >= dictLen
	if hasByteLens {
		dictByteLens = dictByteLens[:dictLen]
	}
	dictOffsets := col.DictOffsets
	dictArena := col.DictArena
	dictBytes := col.DictBytes
	hasFlat := len(dictOffsets) >= dictLen+1 && dictLen > 0
	if hasFlat {
		dictOffsets = dictOffsets[:dictLen+1]
	}
	allASCII := !hasRuneLens && col.DictAllASCII
	validUTF8 := !hasRuneLens && !allASCII && col.DictValidUTF8

	// Check if all length aggregates are SUM/AVG/COUNT (no MIN/MAX) so we can
	// accumulate in registers without allocating a codeCounts histogram when
	// O(1) lengths (DictRuneLens or flat DictAllASCII) are available.
	hasMinMax := false
	for _, a := range plan.aggs {
		if a.kind == dictEvalAggLength && (a.op == AggMin || a.op == AggMax) {
			hasMinMax = true
			break
		}
	}

	var partAggsBuf [8]fastIntAggAccum
	var partAggs []fastIntAggAccum
	if numAggs <= len(partAggsBuf) {
		partAggs = partAggsBuf[:numAggs]
	} else {
		partAggs = make([]fastIntAggAccum, numAggs)
	}

	if !hasMinMax && !hasNonRuneMode && (hasRuneLens || (allASCII && hasFlat)) && batch.Rows <= 1<<30 {
		var (
			rowsSeen int64
			validCnt int64
			sumLen   uint64
			err      error
		)
		if codesU32 := col.DictCodesU32; len(codesU32) == batch.Rows {
			rowsSeen, validCnt, sumLen, err = sumGlobalDictLenFast(ctx, codesU32, col, batch.Rows, batch.Visible, filtered, matched, dictRuneLens, hasRuneLens, dictOffsets, dictLen)
		} else {
			rowsSeen, validCnt, sumLen, err = sumGlobalDictLenFast(ctx, col.DictCodes, col, batch.Rows, batch.Visible, filtered, matched, dictRuneLens, hasRuneLens, dictOffsets, dictLen)
		}
		if err != nil {
			return true, err
		}
		if rowsSeen == 0 {
			return true, nil
		}

		for ai, a := range plan.aggs {
			switch a.kind {
			case dictEvalAggCountStar:
				partAggs[ai].count = rowsSeen
			case dictEvalAggLength:
				switch a.op {
				case AggCount:
					partAggs[ai].count = validCnt
				case AggSum, AggAvg:
					partAggs[ai] = fastIntAggAccum{count: validCnt, sumLo: sumLen, sumHi: 0}
				}
			}
		}
	} else {
		// Dictionary code-frequency histogram path: evaluates UTF-8 rune lengths
		// (and MIN/MAX) ONCE per unique active dictionary entry.
		slabBytes := int64(dictLen) * 8
		if tbl.maxMemBytes > 0 {
			if slabBytes > tbl.maxMemBytes/2 {
				return false, nil
			}
			if tbl.sharedMem != nil {
				if tbl.sharedMem.Add(slabBytes) > tbl.maxMemBytes {
					tbl.sharedMem.Add(-slabBytes)
					return false, nil
				}
				defer tbl.sharedMem.Add(-slabBytes)
			} else if err := tbl.checkMemory(slabBytes); err != nil {
				return false, nil
			}
		}
		codeCounts := acquireInt64Slab(dictLen)
		defer releaseInt64Slab(codeCounts)
		var (
			rowsSeen int64
			err      error
		)
		if codesU32 := col.DictCodesU32; len(codesU32) == batch.Rows {
			rowsSeen, err = countDictKeyHistogramRowsCtx(ctx, codesU32, col, batch.Rows, batch.Visible, filtered, matched, codeCounts)
		} else {
			rowsSeen, err = countDictKeyHistogramRowsCtx(ctx, col.DictCodes, col, batch.Rows, batch.Visible, filtered, matched, codeCounts)
		}
		if err != nil {
			return true, err
		}
		if rowsSeen == 0 {
			return true, nil
		}
		for ai, a := range plan.aggs {
			if a.kind == dictEvalAggCountStar {
				partAggs[ai].count = rowsSeen
			}
		}
		for ci, cnt := range codeCounts {
			if cnt == 0 {
				continue
			}
			if ci&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
			}
			var runeLen int64
			if needRunes {
				if hasRuneLens {
					runeLen = int64(dictRuneLens[ci])
				} else if allASCII {
					if hasFlat {
						runeLen = int64(dictOffsets[ci+1] - dictOffsets[ci])
					} else if dictBytes != nil {
						runeLen = int64(len(dictBytes[ci]))
					} else {
						runeLen = int64(len(col.Dict[ci]))
					}
				} else if validUTF8 {
					if hasFlat {
						runeLen = int64(dictRuneCountValidUTF8Bytes(dictArena[dictOffsets[ci]:dictOffsets[ci+1]]))
					} else if dictBytes != nil {
						runeLen = int64(dictRuneCountValidUTF8Bytes(dictBytes[ci]))
					} else {
						runeLen = int64(dictRuneCountValidUTF8String(col.Dict[ci]))
					}
				} else if hasFlat {
					runeLen = int64(dictRuneCountBytes(dictArena[dictOffsets[ci]:dictOffsets[ci+1]]))
				} else if dictBytes != nil {
					runeLen = int64(dictRuneCountBytes(dictBytes[ci]))
				} else {
					runeLen = int64(dictRuneCountString(col.Dict[ci]))
				}
			}
			var byteLen int64
			if needBytes {
				if hasByteLens {
					byteLen = int64(dictByteLens[ci])
				} else if hasFlat {
					byteLen = int64(dictOffsets[ci+1] - dictOffsets[ci])
				} else if dictBytes != nil {
					byteLen = int64(len(dictBytes[ci]))
				} else {
					byteLen = int64(len(col.Dict[ci]))
				}
			}
			for ai, a := range plan.aggs {
				if a.kind != dictEvalAggLength {
					continue
				}
				lenVal := runeLen
				if a.lenMode == dictEvalLenBytes {
					lenVal = byteLen
				} else if a.lenMode == dictEvalLenBits {
					lenVal = byteLen * 8
				}
				acc := &partAggs[ai]
				switch a.op {
				case AggCount:
					acc.count += cnt
				case AggSum, AggAvg:
					hi, lo := bits.Mul64(uint64(lenVal), uint64(cnt))
					delta := fastIntAggAccum{count: cnt, sumLo: lo, sumHi: int64(hi)}
					acc.mergeInt(&delta, a.op)
				case AggMin:
					if acc.count == 0 || lenVal < acc.ext {
						acc.ext = lenVal
					}
					acc.count += cnt
				case AggMax:
					if acc.count == 0 || lenVal > acc.ext {
						acc.ext = lenVal
					}
					acc.count += cnt
				}
			}
		}
	}

	scratch.GroupKeys[0] = Int64Value(constKey)
	entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
	if err != nil {
		return true, err
	}
	aggBase := entryIdx * numAggs
	for ai, a := range plan.aggs {
		if err := partAggs[ai].applyToArenaState(tbl, &tbl.aggs[aggBase+ai], a.op); err != nil {
			return true, err
		}
	}
	if tbl.sharedMem != nil && tbl.memoryUsed() > tbl.accountedBytes {
		if err := tbl.commitMemory(); err != nil {
			return true, err
		}
	}
	return true, nil
}

// accumulateInt64KeyDictLenPart executes GROUP BY <int64Key> with length(dictCol)
// and/or int64/COUNT(*) aggregates (e.g. ClickBench Q27:
// SELECT CounterID, AVG(length(URL)), COUNT(*) FROM hits WHERE URL <> ” GROUP BY CounterID).
func accumulateInt64KeyDictLenPart(
	ctx context.Context,
	batch *collections.ProjectedColumnBatch,
	plan columnarDictEvalPlan,
	filtered bool,
	matched []int,
	tbl *arenaGroupTable,
	scratch *ExecutorScratch,
) (bool, error) {
	keyCol := &batch.Columns[plan.keySlot]
	if keyCol.Missing != nil && tbl.semantics != NullSemanticsSQL {
		return false, nil
	}

	keys := keyCol.Int64s
	keyNullable := keyCol.Valid != nil || keyCol.Missing != nil

	// Constant-part Min == Max fast path: when every row in the part shares the
	// same non-null int64 group key and all aggregates are COUNT(*) or
	// length(singleDictCol), aggregate directly without hash-table probes or
	// per-row UTF-8 decoding.
	if !keyNullable && batch.Rows > 0 && len(keys) >= batch.Rows && int64SliceIsConstant(keys[:batch.Rows]) {
		singleSlot := -1
		canConstFast := true
		for _, a := range plan.aggs {
			switch a.kind {
			case dictEvalAggCountStar:
			case dictEvalAggLength:
				if singleSlot < 0 {
					singleSlot = a.colSlot
				} else if singleSlot != a.colSlot {
					canConstFast = false
				}
			default:
				canConstFast = false
			}
		}
		if canConstFast && singleSlot >= 0 && singleSlot < len(batch.Columns) {
			if handled, err := accumulateConstInt64KeySingleDictLenPart(
				ctx, batch, plan, keys[0], singleSlot, filtered, matched, tbl, scratch,
			); handled || err != nil {
				return handled, err
			}
		}
	}

	lenCaches, ok := prepareDictLenCaches(batch, plan, tbl.maxMemBytes)
	if !ok {
		return false, nil
	}
	defer releaseDictLenCaches(plan.aggs, lenCaches)

	numAggs := len(plan.aggs)
	var localBudget int64
	if tbl.maxMemBytes > 0 {
		localBudget = tbl.maxMemBytes / 4
		if localBudget < 1 {
			localBudget = 1
		}
	}
	local := acquireInt64TagGroupTableBounded(256, numAggs, localBudget)
	defer releaseInt64TagGroupTable(local)
	if tbl.maxMemBytes > 0 {
		if err := tbl.checkMemory(local.approxBytes()); err != nil {
			return false, nil
		}
	}
	var hasNullKey bool
	var nullAggs []fastIntAggAccum

	// Specialized tight inner loop for GROUP BY <non-null int64Key> with
	// AVG/SUM(length(non-null dictCol)) and optional COUNT(*) (in either order),
	// with register-buffered run-length accumulation on repeated keys.
	specLenIdx := -1
	specCntIdx := -1
	if !keyNullable && (numAggs == 1 || numAggs == 2) {
		if numAggs == 1 && plan.aggs[0].kind == dictEvalAggLength && plan.aggs[0].lenMode == dictEvalLenRunes && (plan.aggs[0].op == AggAvg || plan.aggs[0].op == AggSum) {
			specLenIdx = 0
		} else if numAggs == 2 {
			if plan.aggs[0].kind == dictEvalAggLength && plan.aggs[0].lenMode == dictEvalLenRunes && (plan.aggs[0].op == AggAvg || plan.aggs[0].op == AggSum) &&
				plan.aggs[1].kind == dictEvalAggCountStar {
				specLenIdx = 0
				specCntIdx = 1
			} else if plan.aggs[0].kind == dictEvalAggCountStar &&
				plan.aggs[1].kind == dictEvalAggLength && plan.aggs[1].lenMode == dictEvalLenRunes && (plan.aggs[1].op == AggAvg || plan.aggs[1].op == AggSum) {
				specCntIdx = 0
				specLenIdx = 1
			}
		}
	}
	if specLenIdx >= 0 {
		argCol := &batch.Columns[plan.aggs[specLenIdx].colSlot]
		if argCol.Valid == nil && argCol.Missing == nil {
			if codesU32 := argCol.DictCodesU32; len(codesU32) == batch.Rows {
				return accumulateInt64KeySpecDictLen(ctx, codesU32, batch, keys, argCol, lenCaches, specLenIdx, specCntIdx, numAggs, plan, filtered, matched, local, tbl, scratch)
			}
			return accumulateInt64KeySpecDictLen(ctx, argCol.DictCodes, batch, keys, argCol, lenCaches, specLenIdx, specCntIdx, numAggs, plan, filtered, matched, local, tbl, scratch)
		}
	}

	var lastKey int64
	var lastValid bool
	var lastGroupIdx int
	updateRow := func(r int) error {
		if keyNullable && columnarRowIsNullOrMissing(keyCol, r) {
			if !hasNullKey {
				hasNullKey = true
				nullAggs = make([]fastIntAggAccum, numAggs)
			}
			updateDictLenAggsRow(batch, plan.aggs, lenCaches, nullAggs, r)
			return nil
		}
		k := keys[r]
		var gi int
		if lastValid && k == lastKey {
			gi = lastGroupIdx
		} else {
			prevLen := len(local.keys)
			gi = local.findOrInsert(k)
			if tbl.maxMemBytes > 0 && len(local.keys) > prevLen && (len(local.keys)&63 == 0 || len(local.keys) == 1) {
				if err := tbl.checkMemory(local.approxBytes()); err != nil {
					return err
				}
			}
			lastKey = k
			lastValid = true
			lastGroupIdx = gi
		}
		base := gi * numAggs
		updateDictLenAggsRow(batch, plan.aggs, lenCaches, local.aggs[base:base+numAggs], r)
		return nil
	}

	if filtered {
		for i, r := range matched {
			if i&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
			}
			if err := updateRow(r); err != nil {
				return true, err
			}
		}
	} else {
		vis := batch.Visible
		for r := 0; r < batch.Rows; r++ {
			if r&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
			}
			if vis != nil && !vis[r] {
				continue
			}
			if err := updateRow(r); err != nil {
				return true, err
			}
		}
	}
	return flushInt64TagLocalToArena(local, hasNullKey, nullAggs, plan.aggs, tbl, scratch)
}

func flushInt64TagLocalToArena(
	local *int64TagGroupTable,
	hasNullKey bool,
	nullAggs []fastIntAggAccum,
	aggs []dictEvalAggSpec,
	tbl *arenaGroupTable,
	scratch *ExecutorScratch,
) (bool, error) {
	numAggs := len(aggs)
	if len(local.keys) > 64 {
		tbl.reserveForMerge(len(local.keys))
	}
	for i, k := range local.keys {
		scratch.GroupKeys[0] = Int64Value(k)
		entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
		if err != nil {
			return true, err
		}
		aggBase := entryIdx * numAggs
		lBase := i * numAggs
		for ai, a := range aggs {
			if err := local.aggs[lBase+ai].applyToArenaState(tbl, &tbl.aggs[aggBase+ai], a.op); err != nil {
				return true, err
			}
		}
	}
	if hasNullKey {
		scratch.GroupKeys[0] = NullValue()
		entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
		if err != nil {
			return true, err
		}
		aggBase := entryIdx * numAggs
		for ai, a := range aggs {
			if err := nullAggs[ai].applyToArenaState(tbl, &tbl.aggs[aggBase+ai], a.op); err != nil {
				return true, err
			}
		}
	}
	if tbl.sharedMem != nil && tbl.memoryUsed() > tbl.accountedBytes {
		if err := tbl.commitMemory(); err != nil {
			return true, err
		}
	}
	return true, nil
}

// fusedDictNeqFastPathHits counts batches handled by the fused single-code
// dictionary `<>` exclusion path (used by tests to verify fast-path activation).
var fusedDictNeqFastPathHits atomic.Int64

// findSingleDictNeqExclCode locates the unique dictionary code matching target
// for a `col <> const` predicate. Returns:
//   - (code, true) when exactly 1 dictionary entry equals target
//   - (-1, true) when 0 dictionary entries equal target
//   - (0, false) when 2+ duplicate dictionary entries equal target (caller falls back)
//
// When cachedLUT is non-nil (from PREWHERE), uses SIMD bytes.IndexByte to locate
// the unique zero entry without re-scanning dictionary strings.
func findSingleDictNeqExclCode(col *collections.ProjectedColumnSlice, target []byte, cachedLUT []uint8) (int64, bool) {
	if len(target) == 0 && col.HasDictEmptyCode {
		return int64(col.DictEmptyCode), true
	}
	dictLen := dictColumnLen(col)
	if dictLen == 0 {
		return -1, true
	}
	if len(cachedLUT) == dictLen {
		idx := bytes.IndexByte(cachedLUT, 0)
		if idx < 0 {
			return -1, true
		}
		if idx+1 < dictLen && bytes.IndexByte(cachedLUT[idx+1:], 0) >= 0 {
			return 0, false
		}
		return int64(idx), true
	}
	if len(col.DictOffsets) == dictLen+1 {
		offs := col.DictOffsets
		if len(target) == 0 {
			excl := int64(-1)
			for c := 0; c < dictLen; c++ {
				if offs[c+1] == offs[c] {
					if excl >= 0 {
						return 0, false
					}
					excl = int64(c)
				}
			}
			return excl, true
		}
		arena := col.DictArena
		if col.DictSorted {
			lo, hi := 0, dictLen
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				if bytes.Compare(arena[offs[mid]:offs[mid+1]], target) < 0 {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			if lo >= dictLen || !bytes.Equal(arena[offs[lo]:offs[lo+1]], target) {
				return -1, true
			}
			if lo+1 < dictLen && bytes.Equal(arena[offs[lo+1]:offs[lo+2]], target) {
				return 0, false
			}
			return int64(lo), true
		}
		excl := int64(-1)
		tLen := len(target)
		for c := 0; c < dictLen; c++ {
			s, e := offs[c], offs[c+1]
			if int(e-s) == tLen && bytes.Equal(arena[s:e], target) {
				if excl >= 0 {
					return 0, false
				}
				excl = int64(c)
			}
		}
		return excl, true
	}
	if col.DictBytes != nil {
		excl := int64(-1)
		tLen := len(target)
		for c, b := range col.DictBytes {
			if len(b) == tLen && bytes.Equal(b, target) {
				if excl >= 0 {
					return 0, false
				}
				excl = int64(c)
			}
		}
		return excl, true
	}
	targetStr := string(target)
	excl := int64(-1)
	for c, s := range col.Dict {
		if s == targetStr {
			if excl >= 0 {
				return 0, false
			}
			excl = int64(c)
		}
	}
	return excl, true
}

// tryAccumulateColumnarDictEvalFusedNeqPart fuses a single active `col <> const`
// dictionary predicate directly into accumulateInt64KeyDictLenFusedNeqPart,
// completely skipping evalColumnarDictFilterMaskWithLUTs and matched []int
// materialization. Returns (false, nil) when the batch/plan/filter does not
// qualify so callers fall back seamlessly to the standard mask+accumulate path.
func tryAccumulateColumnarDictEvalFusedNeqPart(
	ctx context.Context,
	batch *collections.ProjectedColumnBatch,
	plan columnarDictEvalPlan,
	preds []columnarFastPred,
	cachedLUTs [][]uint8,
	cachedOrder []int,
	semantics NullSemantics,
	tbl *arenaGroupTable,
	scratch *ExecutorScratch,
) (bool, error) {
	if batch.Rows == 0 {
		return true, nil
	}
	if plan.keyKind != dictEvalKeyField || plan.keySlot < 0 || plan.keySlot >= len(batch.Columns) {
		return false, nil
	}
	keyCol := &batch.Columns[plan.keySlot]
	if keyCol.Kind != collections.ProjectedColumnInt64 || len(keyCol.Int64s) != batch.Rows {
		return false, nil
	}

	activeIdx := -1
	for i := range preds {
		if fastPredAlwaysTrue(batch, &preds[i], semantics) {
			continue
		}
		if activeIdx >= 0 {
			return false, nil
		}
		activeIdx = i
	}
	if activeIdx < 0 {
		return accumulateInt64KeyDictLenPart(ctx, batch, plan, false, nil, tbl, scratch)
	}
	p := &preds[activeIdx]
	if p.kind != colPredDictNeq || p.slotIdx < 0 || p.slotIdx >= len(batch.Columns) {
		return false, nil
	}
	filterCol := &batch.Columns[p.slotIdx]
	filterNullable := filterCol.Valid != nil || filterCol.Missing != nil
	if filterNullable && semantics != NullSemanticsSQL {
		return false, nil
	}
	isLightEmpty := isLightDictEmptyPred(filterCol, p)
	if isLightEmpty {
		if !isDictColumnCodeReady(filterCol, batch.Rows) {
			return false, nil
		}
	} else if !isDictStringColumn(filterCol, batch.Rows) {
		return false, nil
	}
	dictLen := dictColumnLen(filterCol)
	if dictLen == 0 && !isLightEmpty {
		fusedDictNeqFastPathHits.Add(1)
		return true, nil
	}
	var cachedLUT []uint8
	if dictLen > 0 && activeIdx < len(cachedLUTs) && len(cachedLUTs[activeIdx]) == dictLen {
		cachedLUT = cachedLUTs[activeIdx]
	}
	_ = cachedOrder
	exclCode, ok := findSingleDictNeqExclCode(filterCol, p.strVal, cachedLUT)
	if !ok {
		return false, nil
	}
	if dictLen == 1 && exclCode == 0 {
		fusedDictNeqFastPathHits.Add(1)
		return true, nil
	}
	return accumulateInt64KeyDictLenFusedNeqPart(ctx, batch, plan, p.slotIdx, exclCode, filterNullable, tbl, scratch)
}

// accumulateInt64KeyDictLenFusedNeqPart executes GROUP BY <int64Key> with
// length(dictCol) and/or int64/COUNT(*) aggregates with a fused single-code
// dictionary `<>` exclusion (`code == exclCode` skipped inline, or `exclCode < 0`
// when the excluded constant is absent from the part dictionary). Scans keyVals
// and codes sequentially with 1-register prevKey run-length coalescing and zero
// matched []int materialization.
func accumulateInt64KeyDictLenFusedNeqPart(
	ctx context.Context,
	batch *collections.ProjectedColumnBatch,
	plan columnarDictEvalPlan,
	filterSlot int,
	exclCode int64,
	filterNullable bool,
	tbl *arenaGroupTable,
	scratch *ExecutorScratch,
) (bool, error) {
	keyCol := &batch.Columns[plan.keySlot]
	if keyCol.Missing != nil && tbl.semantics != NullSemanticsSQL {
		return false, nil
	}

	lenCaches, ok := prepareDictLenCaches(batch, plan, tbl.maxMemBytes)
	if !ok {
		return false, nil
	}
	defer releaseDictLenCaches(plan.aggs, lenCaches)

	numAggs := len(plan.aggs)
	var localBudget int64
	if tbl.maxMemBytes > 0 {
		localBudget = tbl.maxMemBytes / 4
		if localBudget < 1 {
			localBudget = 1
		}
	}
	local := acquireInt64TagGroupTableBounded(256, numAggs, localBudget)
	defer releaseInt64TagGroupTable(local)
	if tbl.maxMemBytes > 0 {
		if err := tbl.checkMemory(local.approxBytes()); err != nil {
			return false, nil
		}
	}

	fusedDictNeqFastPathHits.Add(1)

	keys := keyCol.Int64s
	keyNullable := keyCol.Valid != nil || keyCol.Missing != nil
	n := batch.Rows
	vis := batch.Visible

	// Specialized tight inner loop for GROUP BY <non-null int64Key> with
	// AVG/SUM(length(dictCol)) and optional COUNT(*) (in either order) when the
	// fused `<>` filter is on the same dictionary column as length(...).
	specLenIdx := -1
	specCntIdx := -1
	if !keyNullable && (numAggs == 1 || numAggs == 2) {
		if numAggs == 1 && plan.aggs[0].kind == dictEvalAggLength && plan.aggs[0].lenMode == dictEvalLenRunes && (plan.aggs[0].op == AggAvg || plan.aggs[0].op == AggSum) {
			specLenIdx = 0
		} else if numAggs == 2 {
			if plan.aggs[0].kind == dictEvalAggLength && plan.aggs[0].lenMode == dictEvalLenRunes && (plan.aggs[0].op == AggAvg || plan.aggs[0].op == AggSum) &&
				plan.aggs[1].kind == dictEvalAggCountStar {
				specLenIdx = 0
				specCntIdx = 1
			} else if plan.aggs[0].kind == dictEvalAggCountStar &&
				plan.aggs[1].kind == dictEvalAggLength && plan.aggs[1].lenMode == dictEvalLenRunes && (plan.aggs[1].op == AggAvg || plan.aggs[1].op == AggSum) {
				specCntIdx = 0
				specLenIdx = 1
			}
		}
	}

	if specLenIdx >= 0 && filterSlot == plan.aggs[specLenIdx].colSlot {
		argCol := &batch.Columns[filterSlot]
		if codesU32 := argCol.DictCodesU32; len(codesU32) == n {
			return accumulateInt64KeySpecDictLenNeq(ctx, codesU32, keys, argCol, lenCaches, specLenIdx, specCntIdx, numAggs, plan, vis, n, filterNullable, exclCode, local, tbl, scratch)
		}
		return accumulateInt64KeySpecDictLenNeq(ctx, argCol.DictCodes, keys, argCol, lenCaches, specLenIdx, specCntIdx, numAggs, plan, vis, n, filterNullable, exclCode, local, tbl, scratch)
	}

	// General path: nullable int64 key, MIN/MAX/COUNT(length), >2 aggs, or
	// filter on a different dictionary column than length(...).
	filterCol := &batch.Columns[filterSlot]
	filterCodesU32 := filterCol.DictCodesU32
	filterCodes := filterCol.DictCodes
	useFilterU32 := len(filterCodesU32) == n
	uFilterDict := uint64(dictColumnLen(filterCol))
	checkFilterBounds := uFilterDict > 0 || !filterCol.HasDictEmptyCode
	var hasNullKey bool
	var nullAggs []fastIntAggAccum
	var lastKey int64
	var lastValid bool
	var lastGroupIdx int
	for r := 0; r < n; r++ {
		if r&4095 == 0 {
			if err := ctx.Err(); err != nil {
				return true, err
			}
		}
		if vis != nil && !vis[r] {
			continue
		}
		if filterNullable && columnarRowIsNullOrMissing(filterCol, r) {
			continue
		}
		var fc int64
		if useFilterU32 {
			fc = int64(filterCodesU32[r])
		} else {
			fc = filterCodes[r]
		}
		if fc == exclCode || (checkFilterBounds && uint64(fc) >= uFilterDict) {
			continue
		}
		if keyNullable && columnarRowIsNullOrMissing(keyCol, r) {
			if !hasNullKey {
				hasNullKey = true
				nullAggs = make([]fastIntAggAccum, numAggs)
			}
			updateDictLenAggsRow(batch, plan.aggs, lenCaches, nullAggs, r)
			continue
		}
		k := keys[r]
		var gi int
		if lastValid && k == lastKey {
			gi = lastGroupIdx
		} else {
			prevLen := len(local.keys)
			gi = local.findOrInsert(k)
			if tbl.maxMemBytes > 0 && len(local.keys) > prevLen && (len(local.keys)&63 == 0 || len(local.keys) == 1) {
				if err := tbl.checkMemory(local.approxBytes()); err != nil {
					return true, err
				}
			}
			lastKey = k
			lastValid = true
			lastGroupIdx = gi
		}
		base := gi * numAggs
		updateDictLenAggsRow(batch, plan.aggs, lenCaches, local.aggs[base:base+numAggs], r)
	}
	return flushInt64TagLocalToArena(local, hasNullKey, nullAggs, plan.aggs, tbl, scratch)
}

// accumulateDictKeyDictLenPart executes GROUP BY <dictKey> with length(otherDictCol)
// and/or int64/COUNT(*) aggregates using O(1) dictionary-code direct indexing.
func accumulateDictKeyDictLenPart(
	ctx context.Context,
	batch *collections.ProjectedColumnBatch,
	plan columnarDictEvalPlan,
	filtered bool,
	matched []int,
	tbl *arenaGroupTable,
	scratch *ExecutorScratch,
) (bool, error) {
	keyCol := &batch.Columns[plan.keySlot]
	if keyCol.Missing != nil && tbl.semantics != NullSemanticsSQL {
		return false, nil
	}
	// If any agg is SameDictField alongside another column, keep fallback simple.
	for _, a := range plan.aggs {
		if a.kind == dictEvalAggSameDictField {
			return false, nil
		}
	}
	lenCaches, ok := prepareDictLenCaches(batch, plan, tbl.maxMemBytes)
	if !ok {
		return false, nil
	}
	defer releaseDictLenCaches(plan.aggs, lenCaches)
	dictLen := dictColumnLen(keyCol)
	numAggs := len(plan.aggs)
	if tbl.maxMemBytes > 0 && int64(dictLen)*(int64(numAggs)*32+1) > tbl.maxMemBytes/2 {
		return false, nil
	}
	active := acquireUint8Slab(dictLen)
	defer releaseUint8Slab(active)
	partAggs := acquireFastIntAggSlab(dictLen * numAggs)
	defer releaseFastIntAggSlab(partAggs)
	codesU32 := keyCol.DictCodesU32
	codes := keyCol.DictCodes
	useKeyU32 := len(codesU32) == batch.Rows
	uDict := uint64(dictLen)
	keyNullable := keyCol.Valid != nil || keyCol.Missing != nil
	var hasNullKey bool
	var nullAggs []fastIntAggAccum

	updateRow := func(r int) {
		if keyNullable && columnarRowIsNullOrMissing(keyCol, r) {
			if !hasNullKey {
				hasNullKey = true
				nullAggs = make([]fastIntAggAccum, numAggs)
			}
			updateDictLenAggsRow(batch, plan.aggs, lenCaches, nullAggs, r)
			return
		}
		var c int64
		if useKeyU32 {
			c = int64(codesU32[r])
		} else {
			c = codes[r]
		}
		if uint64(c) >= uDict {
			if !hasNullKey {
				hasNullKey = true
				nullAggs = make([]fastIntAggAccum, numAggs)
			}
			updateDictLenAggsRow(batch, plan.aggs, lenCaches, nullAggs, r)
			return
		}
		ci := int(c)
		active[ci] = 1
		base := ci * numAggs
		updateDictLenAggsRow(batch, plan.aggs, lenCaches, partAggs[base:base+numAggs], r)
	}

	if filtered {
		for i, r := range matched {
			if i&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
			}
			updateRow(r)
		}
	} else {
		vis := batch.Visible
		for r := 0; r < batch.Rows; r++ {
			if r&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
			}
			if vis != nil && !vis[r] {
				continue
			}
			updateRow(r)
		}
	}

	preHashes := keyCol.DictHashes
	hasPreHashes := len(preHashes) >= dictLen
	if hasPreHashes {
		preHashes = preHashes[:dictLen]
	}
	for ci := 0; ci < dictLen; ci++ {
		if active[ci] == 0 {
			continue
		}
		scratch.GroupKeys[0] = StringBytesValue(dictColumnBytesAt(keyCol, ci))
		var entryIdx int
		var err error
		if hasPreHashes {
			entryIdx, err = tbl.findOrCreateGroupWithHash(preHashes[ci]^0x9e3779b97f4a7c15, scratch.GroupKeys)
		} else {
			entryIdx, err = tbl.findOrCreateGroup(scratch.GroupKeys)
		}
		if err != nil {
			return true, err
		}
		aggBase := entryIdx * numAggs
		pBase := ci * numAggs
		for ai, a := range plan.aggs {
			if err := partAggs[pBase+ai].applyToArenaState(tbl, &tbl.aggs[aggBase+ai], a.op); err != nil {
				return true, err
			}
		}
	}
	if hasNullKey {
		scratch.GroupKeys[0] = NullValue()
		entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
		if err != nil {
			return true, err
		}
		aggBase := entryIdx * numAggs
		for ai, a := range plan.aggs {
			if err := nullAggs[ai].applyToArenaState(tbl, &tbl.aggs[aggBase+ai], a.op); err != nil {
				return true, err
			}
		}
	}
	if tbl.sharedMem != nil && tbl.memoryUsed() > tbl.accountedBytes {
		if err := tbl.commitMemory(); err != nil {
			return true, err
		}
	}
	return true, nil
}

// ============================================================================
// Dictionary-Unique Global COUNT(DISTINCT stringCol) Fast Path (ClickBench Q5)
// ============================================================================

// bytesOpenSet is a flat, pointer-free open-addressed byte-arena set for
// high-cardinality string distinct counting without Go map[string]struct{} or
// per-string heap allocations (0 GC pointers).
// Callers route partitions via top 8 bits (h >> 56) or top 6 bits (h >> 58),
// so bytesOpenSet uses bits 48..55 for its 1-byte fingerprint tag (255 distinct
// non-zero tags) and low bits for its bucket index, keeping partition, tag,
// and bucket bits completely independent.
type bytesOpenSet struct {
	tags    []uint8
	slotIdx []int32
	hashes  []uint64
	offs    []uint64
	lens    []uint32
	arena   []byte
	limit   int
}

func newBytesOpenSet(initCap int) *bytesOpenSet {
	if initCap < 64 {
		initCap = 64
	}
	c := 64
	for c < initCap {
		c <<= 1
	}
	return &bytesOpenSet{
		tags:    make([]uint8, c),
		slotIdx: make([]int32, c),
		limit:   (c * 7) / 10,
	}
}

var bytesOpenSetPool sync.Pool // *bytesOpenSet

func acquireBytesOpenSet(maxBudget int64) *bytesOpenSet {
	if p := bytesOpenSetPool.Get(); p != nil {
		s := p.(*bytesOpenSet)
		if maxBudget <= 0 || s.approxBytes() <= maxBudget {
			s.reset()
			return s
		}
		bytesOpenSetPool.Put(s)
	}
	return newBytesOpenSet(64)
}

func releaseBytesOpenSet(s *bytesOpenSet) {
	if s == nil || s.approxBytes() > maxPooledColumnarSlabBytes {
		return
	}
	s.reset()
	bytesOpenSetPool.Put(s)
}

func (s *bytesOpenSet) reset() {
	clear(s.tags)
	s.hashes = s.hashes[:0]
	s.offs = s.offs[:0]
	s.lens = s.lens[:0]
	s.arena = s.arena[:0]
}

func (s *bytesOpenSet) ensureEmptyCap(wantCap int) {
	if len(s.hashes) != 0 || wantCap <= len(s.tags) {
		return
	}
	c := len(s.tags)
	if c < 64 {
		c = 64
	}
	for c < wantCap {
		c <<= 1
	}
	s.tags = make([]uint8, c)
	s.slotIdx = make([]int32, c)
	s.limit = (c * 7) / 10
}

func (s *bytesOpenSet) len() int {
	return len(s.hashes)
}

func (s *bytesOpenSet) approxBytes() int64 {
	return int64(len(s.tags))*5 +
		int64(cap(s.hashes))*8 +
		int64(cap(s.offs))*8 +
		int64(cap(s.lens))*4 +
		int64(cap(s.arena))
}

func (s *bytesOpenSet) grow() {
	newCap := len(s.tags) * 2
	newTags := make([]uint8, newCap)
	newSlot := make([]int32, newCap)
	mask := uint64(newCap - 1)
	for i, h := range s.hashes {
		tag := uint8(h >> 48)
		if tag == 0 {
			tag = 1
		}
		pos := h & mask
		for newTags[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newTags[pos] = tag
		newSlot[pos] = int32(i)
	}
	s.tags = newTags
	s.slotIdx = newSlot
	s.limit = (newCap * 7) / 10
}

func (s *bytesOpenSet) insertWithHash(b []byte, h uint64) bool {
	inserted, _ := s.insertWithHashBudgetPeak(b, h, 0, nil, nil, nil)
	return inserted
}

// projectedBytesAfterInsert estimates the minimum approxBytes() after inserting
// one new entry of byte length addLen, used to reject oversized allocations
// before copying into s.arena or growing the hash table.
func (s *bytesOpenSet) projectedBytesAfterInsert(addLen int) int64 {
	tagsLen := int64(len(s.tags))
	if len(s.hashes) >= s.limit {
		tagsLen *= 2
	}
	hashesCap := int64(cap(s.hashes))
	if len(s.hashes)+1 > cap(s.hashes) {
		hashesCap = max(hashesCap*2, int64(len(s.hashes)+1))
	}
	offsCap := int64(cap(s.offs))
	if len(s.offs)+1 > cap(s.offs) {
		offsCap = max(offsCap*2, int64(len(s.offs)+1))
	}
	lensCap := int64(cap(s.lens))
	if len(s.lens)+1 > cap(s.lens) {
		lensCap = max(lensCap*2, int64(len(s.lens)+1))
	}
	arenaCap := int64(cap(s.arena))
	needArena := int64(len(s.arena)) + int64(addLen)
	if needArena > arenaCap {
		arenaCap = max(arenaCap*2, needArena)
	}
	return tagsLen*5 + hashesCap*8 + offsCap*8 + lensCap*4 + arenaCap
}

func (s *bytesOpenSet) insertWithHashBudget(
	b []byte,
	h uint64,
	maxMem int64,
	distinctMem *atomic.Int64,
	shardMem *int64,
) (bool, error) {
	return s.insertWithHashBudgetPeak(b, h, maxMem, distinctMem, nil, shardMem)
}

func (s *bytesOpenSet) insertWithHashBudgetPeak(
	b []byte,
	h uint64,
	maxMem int64,
	distinctMem *atomic.Int64,
	peakMem *atomic.Int64,
	shardMem *int64,
) (bool, error) {
	tag := uint8(h >> 48)
	if tag == 0 {
		tag = 1
	}
	tags := s.tags
	slotIdx := s.slotIdx
	hashes := s.hashes
	offs := s.offs
	lens := s.lens
	arena := s.arena
	blen := uint32(len(b))
	mask := uint64(len(tags) - 1)
	pos := h & mask
	for {
		tg := tags[pos]
		if tg == 0 {
			break
		}
		if tg == tag {
			idx := int(slotIdx[pos])
			if hashes[idx] == h && lens[idx] == blen {
				off := offs[idx]
				if fastBytesEqualSameLen(arena[off:off+uint64(blen)], b) {
					// Duplicate: never grow or allocate on existing keys.
					return false, nil
				}
			}
		}
		pos = (pos + 1) & mask
	}

	// Pre-check memory budget BEFORE growing the table or copying b into arena.
	if maxMem > 0 && distinctMem != nil && shardMem != nil {
		prevBytes := *shardMem
		projBytes := s.projectedBytesAfterInsert(len(b))
		if projBytes > prevBytes {
			if distinctMem.Load()+(projBytes-prevBytes) > maxMem {
				return false, ErrMemoryLimitExceeded
			}
		}
	}

	if len(s.hashes) >= s.limit {
		s.grow()
		tags = s.tags
		slotIdx = s.slotIdx
		mask = uint64(len(tags) - 1)
		pos = h & mask
		for tags[pos] != 0 {
			pos = (pos + 1) & mask
		}
	}

	idx := len(s.hashes)
	tags[pos] = tag
	slotIdx[pos] = int32(idx)
	s.hashes = append(s.hashes, h)
	off := uint64(len(s.arena))
	s.arena = append(s.arena, b...)
	s.offs = append(s.offs, off)
	s.lens = append(s.lens, blen)

	if distinctMem != nil && shardMem != nil {
		curBytes := s.approxBytes()
		if curBytes > *shardMem {
			delta := curBytes - *shardMem
			if !tryReserveAtomicMem(distinctMem, peakMem, delta, maxMem) {
				return false, ErrMemoryLimitExceeded
			}
			*shardMem = curBytes
		}
	}
	return true, nil
}

const (
	distinctStringPartitions      = 256
	maxPooledDistinctPartBufBytes = 256 << 10 // 256 KiB per partition buffer
	distinctPartCompactMinItems   = 2048
	distinctPartCompactMinArena   = 64 << 10 // 64 KiB
)

// distinctPartBuf stores flat, pointer-free (hash, byte-length, raw-bytes)
// records for one partition emitted by one scan worker in Phase 1.
type distinctPartBuf struct {
	hashes              []uint64
	lens                []uint32
	arena               []byte
	accounted           int64
	compactedCount      int
	compactedArenaBytes int
}

// partBufCompactor holds reusable worker-private scratch slices for in-place
// deduplication of a distinctPartBuf during Phase 1 (zero mutexes, zero GC pointers).
type partBufCompactor struct {
	tags      []uint8
	slotIdx   []int32
	offs      []int
	accounted int64
}

func (c *partBufCompactor) approxBytes() int64 {
	return int64(cap(c.tags)) + int64(cap(c.slotIdx))*4 + int64(cap(c.offs))*8
}

func (c *partBufCompactor) release(curMem *atomic.Int64) {
	if c.accounted > 0 && curMem != nil {
		curMem.Add(-c.accounted)
	}
	*c = partBufCompactor{}
}

func (pb *distinctPartBuf) approxBytes() int64 {
	return int64(cap(pb.hashes))*8 + int64(cap(pb.lens))*4 + int64(cap(pb.arena))
}

func (pb *distinctPartBuf) projectedBytesAfterAppend(addLen int) int64 {
	hashesCap := int64(cap(pb.hashes))
	if len(pb.hashes)+1 > cap(pb.hashes) {
		hashesCap = max(hashesCap*2, int64(len(pb.hashes)+1))
	}
	lensCap := int64(cap(pb.lens))
	if len(pb.lens)+1 > cap(pb.lens) {
		lensCap = max(lensCap*2, int64(len(pb.lens)+1))
	}
	arenaCap := int64(cap(pb.arena))
	needArena := int64(len(pb.arena)) + int64(addLen)
	if needArena > arenaCap {
		arenaCap = max(arenaCap*2, needArena)
	}
	return hashesCap*8 + lensCap*4 + arenaCap
}

func (pb *distinctPartBuf) contains(h uint64, b []byte) bool {
	blen := uint32(len(b))
	hashes := pb.hashes
	lens := pb.lens
	arena := pb.arena
	off := 0
	for i, eh := range hashes {
		el := lens[i]
		if eh == h && el == blen && fastBytesEqualSameLen(arena[off:off+int(el)], b) {
			return true
		}
		off += int(el)
	}
	return false
}

// compactInPlaceZeroAlloc deduplicates pb in place with zero scratch allocations.
func (pb *distinctPartBuf) compactInPlaceZeroAlloc() {
	n := len(pb.hashes)
	hashes := pb.hashes
	lens := pb.lens
	arena := pb.arena
	writeCount := 0
	writeOff := 0
	readOff := 0
	for i := 0; i < n; i++ {
		h := hashes[i]
		l := lens[i]
		il := int(l)
		start := readOff
		cur := arena[start : start+il]
		readOff += il

		dup := false
		scanOff := 0
		for j := 0; j < writeCount; j++ {
			jl := lens[j]
			if hashes[j] == h && jl == l && fastBytesEqualSameLen(arena[scanOff:scanOff+int(jl)], cur) {
				dup = true
				break
			}
			scanOff += int(jl)
		}
		if dup {
			continue
		}
		if writeOff != start {
			copy(arena[writeOff:writeOff+il], cur)
		}
		hashes[writeCount] = h
		lens[writeCount] = l
		writeOff += il
		writeCount++
	}
	pb.hashes = hashes[:writeCount]
	pb.lens = lens[:writeCount]
	pb.arena = arena[:writeOff]
	pb.compactedCount = writeCount
	pb.compactedArenaBytes = writeOff
}

// compactInPlace deduplicates pb in place so Phase 1 staging memory stays
// bounded to O(unique) even when identical strings recur across many parts.
// Small buffers (<= 64 entries) run with zero scratch allocations; larger
// buffers reuse the worker-private open-addressed index table in c, reserving
// and accounting its scratch bytes in curMem/peakMem before growing (falling
// back to zero-allocation compaction when maxMem has insufficient headroom).
func (pb *distinctPartBuf) compactInPlace(c *partBufCompactor, maxMem int64, curMem, peakMem *atomic.Int64) {
	n := len(pb.hashes)
	if n <= 1 || n <= pb.compactedCount {
		pb.compactedCount = n
		pb.compactedArenaBytes = len(pb.arena)
		return
	}
	if n <= 64 || c == nil {
		pb.compactInPlaceZeroAlloc()
		return
	}

	needCap := pairHashCapForItems(n)
	needGrowTable := len(c.tags) < needCap
	needGrowOffs := cap(c.offs) < n
	if needGrowTable || needGrowOffs {
		tagsCap := int64(cap(c.tags))
		slotCap := int64(cap(c.slotIdx))
		if needGrowTable {
			tagsCap = int64(needCap)
			slotCap = int64(needCap)
		}
		offsCap := int64(cap(c.offs))
		if needGrowOffs {
			offsCap = int64(n)
		}
		projBytes := tagsCap + slotCap*4 + offsCap*8
		var reservedDelta int64
		if curMem != nil && projBytes > c.accounted {
			delta := projBytes - c.accounted
			if !tryReserveAtomicMem(curMem, peakMem, delta, maxMem) {
				pb.compactInPlaceZeroAlloc()
				return
			}
			reservedDelta = delta
			c.accounted += delta
		}
		var newTags []uint8
		var newSlot []int32
		var newOffs []int
		if needGrowTable {
			newTags = make([]uint8, needCap)
			newSlot = make([]int32, needCap)
		} else {
			newTags = c.tags
			newSlot = c.slotIdx
		}
		if needGrowOffs {
			newOffs = make([]int, n)
		} else {
			newOffs = c.offs
		}
		actualBytes := int64(cap(newTags)) + int64(cap(newSlot))*4 + int64(cap(newOffs))*8
		if curMem != nil && actualBytes != c.accounted {
			extra := actualBytes - c.accounted
			if extra > 0 {
				if !tryReserveAtomicMem(curMem, peakMem, extra, maxMem) {
					if reservedDelta > 0 {
						curMem.Add(-reservedDelta)
						c.accounted -= reservedDelta
					}
					pb.compactInPlaceZeroAlloc()
					return
				}
			} else {
				curMem.Add(extra)
			}
			c.accounted = actualBytes
		}
		c.tags = newTags
		c.slotIdx = newSlot
		c.offs = newOffs
	}
	if !needGrowTable {
		clear(c.tags[:needCap])
	}
	c.offs = c.offs[:n]

	hashes := pb.hashes
	lens := pb.lens
	arena := pb.arena
	tags := c.tags[:needCap]
	slotIdx := c.slotIdx[:needCap]
	offs := c.offs
	mask := uint64(needCap - 1)

	writeCount := 0
	writeOff := 0
	readOff := 0
	for i := 0; i < n; i++ {
		h := hashes[i]
		l := lens[i]
		il := int(l)
		start := readOff
		cur := arena[start : start+il]
		readOff += il

		tag := uint8(h >> 48)
		if tag == 0 {
			tag = 1
		}
		pos := h & mask
		dup := false
		for {
			tg := tags[pos]
			if tg == 0 {
				break
			}
			if tg == tag {
				idx := int(slotIdx[pos])
				if hashes[idx] == h && lens[idx] == l {
					eo := offs[idx]
					if fastBytesEqualSameLen(arena[eo:eo+il], cur) {
						dup = true
						break
					}
				}
			}
			pos = (pos + 1) & mask
		}
		if dup {
			continue
		}
		if writeOff != start {
			copy(arena[writeOff:writeOff+il], cur)
		}
		tags[pos] = tag
		slotIdx[pos] = int32(writeCount)
		hashes[writeCount] = h
		lens[writeCount] = l
		offs[writeCount] = writeOff
		writeOff += il
		writeCount++
	}
	pb.hashes = hashes[:writeCount]
	pb.lens = lens[:writeCount]
	pb.arena = arena[:writeOff]
	pb.compactedCount = writeCount
	pb.compactedArenaBytes = writeOff
}

func (pb *distinctPartBuf) shrinkToFit() {
	if len(pb.hashes) == 0 {
		pb.hashes = nil
		pb.lens = nil
		pb.arena = nil
		return
	}
	if cap(pb.hashes) > len(pb.hashes) {
		nh := make([]uint64, len(pb.hashes))
		copy(nh, pb.hashes)
		pb.hashes = nh
	}
	if cap(pb.lens) > len(pb.lens) {
		nl := make([]uint32, len(pb.lens))
		copy(nl, pb.lens)
		pb.lens = nl
	}
	if cap(pb.arena) > len(pb.arena)+32 {
		na := make([]byte, len(pb.arena))
		copy(na, pb.arena)
		pb.arena = na
	}
}

type distinctWorkerPartBufs struct {
	parts          [distinctStringPartitions]distinctPartBuf
	cachedCapBytes int64
}

var distinctWorkerPartBufsPool sync.Pool // *distinctWorkerPartBufs

func acquireDistinctWorkerPartBufs(perWorkerMemCap int64) *distinctWorkerPartBufs {
	if p := distinctWorkerPartBufsPool.Get(); p != nil {
		wb := p.(*distinctWorkerPartBufs)
		if perWorkerMemCap <= 0 || wb.cachedCapBytes <= perWorkerMemCap {
			var sum int64
			for i := range wb.parts {
				pb := &wb.parts[i]
				pb.hashes = pb.hashes[:0]
				pb.lens = pb.lens[:0]
				pb.arena = pb.arena[:0]
				pb.compactedCount = 0
				pb.compactedArenaBytes = 0
				pb.accounted = pb.approxBytes()
				sum += pb.accounted
			}
			wb.cachedCapBytes = sum
			return wb
		}
		distinctWorkerPartBufsPool.Put(wb)
	}
	return &distinctWorkerPartBufs{}
}

func releaseDistinctWorkerPartBufs(wb *distinctWorkerPartBufs) {
	if wb == nil {
		return
	}
	var total int64
	for i := range wb.parts {
		pb := &wb.parts[i]
		pb.hashes = pb.hashes[:0]
		pb.lens = pb.lens[:0]
		pb.arena = pb.arena[:0]
		pb.compactedCount = 0
		pb.compactedArenaBytes = 0
		pb.accounted = 0
		b := pb.approxBytes()
		if b > maxPooledDistinctPartBufBytes {
			*pb = distinctPartBuf{}
			continue
		}
		total += b
	}
	if total > maxPooledColumnarSlabBytes {
		return
	}
	wb.cachedCapBytes = total
	distinctWorkerPartBufsPool.Put(wb)
}

func updateAtomicPeakInt64(peak *atomic.Int64, v int64) {
	for {
		cur := peak.Load()
		if v <= cur {
			return
		}
		if peak.CompareAndSwap(cur, v) {
			return
		}
	}
}

// tryReserveAtomicMem atomically adds delta to curMem iff maxMem <= 0 or
// curMem+delta <= maxMem, updating peakMem on success. Because it uses CAS when
// maxMem > 0, curMem never transiently exceeds maxMem and sibling workers never
// observe spurious budget overshoots or poison peakMem.
func tryReserveAtomicMem(curMem, peakMem *atomic.Int64, delta, maxMem int64) bool {
	if delta <= 0 {
		return true
	}
	if maxMem <= 0 {
		nv := curMem.Add(delta)
		if peakMem != nil {
			updateAtomicPeakInt64(peakMem, nv)
		}
		return true
	}
	for {
		cur := curMem.Load()
		nv := cur + delta
		if nv > maxMem {
			return false
		}
		if curMem.CompareAndSwap(cur, nv) {
			if peakMem != nil {
				updateAtomicPeakInt64(peakMem, nv)
			}
			return true
		}
	}
}

func stringAsReadOnlyBytes(s string) []byte {
	if len(s) == 0 {
		return nil
	}
	return unsafe.Slice(unsafe.StringData(s), len(s))
}

// ============================================================================
// 256-Way L2-Partitioned Chunked-Slab Global String COUNT(DISTINCT)
// ============================================================================
//
// Record wire format in each globalStrDistinctPartBuf slab (little-endian):
//   [0..8)            hash  uint64
//   [8..12)           len   uint32
//   [12..12+len)      bytes []byte

const (
	globalStrDistinctPartBits     = 8
	globalStrDistinctPartCount    = 1 << globalStrDistinctPartBits // 256 partitions (4x smaller L2-resident Phase-2 tables)
	globalStrDistinctPartShift    = 64 - globalStrDistinctPartBits // top 8 bits: h >> 56
	globalStrDistinctMaxEntries   = 1 << 24                        // 24-bit entry index in 4-byte packed bucket
	globalStrDistinctCompactMin   = 16384
	globalStrDistinctCompactB     = 2 << 20
	globalStrDictRefRecSize       = 16                         // fixed 16-byte dict-ref record: [hash uint64, (refID<<32)|code uint64]
	globalStrEntryChunkDictRefBit = uint32(1 << 31)            // high bit in entryChunk[] marking mixed dict-ref entry
	emptyStrXXH3Hash              = uint64(0x2d06800538d394c2) // xxh3.Hash(nil)
	globalStrHotInlineBuckets     = 16384                      // 16384 * 64B (2-way) = 1 MiB shared read-only (L2/L3-resident)
	globalStrHotInlineBucketMask  = globalStrHotInlineBuckets - 1
	globalStrHotInlineMaxLen      = 23   // 8B hash + 1B n + 23B bytes = 32B exact (2 slots = 1 exact 64B cache line)
	globalStrHotInlineSeedParts   = 2    // seed from first 2 parts (~83%+ coverage of recurring strings)
	globalStrSharedHotProbeCheck  = 2048 // per-worker adaptive bailout if hit rate < 10%
)

// globalStrDistinctDictRefForceDisable is an internal test-only toggle used by
// parity tests and A/B microbenchmarks to disable the zero-copy dict-ref path
// in tryExecColumnarGlobalStringCountDistinct.
var globalStrDistinctDictRefForceDisable atomic.Bool

// globalStrDistinctW16COptForceDisable is an internal test-only toggle used by
// A/B microbenchmarks to disable W16C Q05 optimizations (bitset seen + 8-code
// SWAR run-skip + dict-exhaustion early exit + L1d partCur + 2-way 64B-bucket
// shared read-only hot inline dedup table).
var globalStrDistinctW16COptForceDisable atomic.Bool

// globalStrDistinctDictOnlyForceDisable is an internal test-only toggle used
// by parity tests and A/B microbenchmarks to disable the zero-row-code
// dictionary-only fast path in tryExecColumnarGlobalStringCountDistinct.
var globalStrDistinctDictOnlyForceDisable atomic.Bool

// globalStrDistinctDictRefAllowPartHook is an optional test-only predicate that
// can selectively force specific parts onto the inline fallback path to test
// mixed immutable + non-immutable part execution end-to-end.
var globalStrDistinctDictRefAllowPartHook atomic.Pointer[func(*collections.ProjectedColumnBatch) bool]

// globalStrDistinctDropPreHashesHook is an optional test-only predicate that
// simulates per-batch DictHashes omission on a single worker so tests can
// exercise hashed -> unhashed -> hashed inline cursor transitions deterministically.
var globalStrDistinctDropPreHashesHook atomic.Pointer[func(*collections.ProjectedColumnBatch) bool]

// globalStrDistinctInlineObserver is an opt-in test-only observer loaded once
// per tryExecColumnarGlobalStringCountDistinct execution; when nil (all
// production calls) zero atomic counters are touched.
type globalStrDistinctInlineObserver struct {
	fastBatches     atomic.Int64
	fallbackBatches atomic.Int64
	slab64KSeals    atomic.Int64
}

var globalStrDistinctInlineTestObserver atomic.Pointer[globalStrDistinctInlineObserver]

// globalStrDistinctDictRefBypassCostModel is an internal test-only toggle used
// by A/B benchmarks and unit tests to bypass the W15A avgDictStrLen/32MiB
// dict-ref cost-model gate (reproducing pre-W15A behavior).
var globalStrDistinctDictRefBypassCostModel atomic.Bool

type globalStrDistinctExecStats struct {
	dictRefParts        int64
	dictRefMemBytes     int64
	dictRefBackingBytes int64
	dictRefRecs         int64
	inlineRecs          int64
	pureDictRefPart     int64
	mixedPart           int64
	pureInlinePart      int64
}

// globalStrDistinctStatsHook is an optional test-only callback notified at the
// end of tryExecColumnarGlobalStringCountDistinct with execution breakdown.
var globalStrDistinctStatsHook atomic.Pointer[func(globalStrDistinctExecStats)]

const (
	globalStrDictRefBlockShift    = 4
	globalStrDictRefBlockSize     = 1 << globalStrDictRefBlockShift // 16 stable entries per block (768 B on 64-bit)
	globalStrDictRefBlockMask     = globalStrDictRefBlockSize - 1
	minDictRefMaxMemBytes         = int64(64 << 10) // skip dict-ref pinning under ultra-tiny (< 64 KiB) MaxMemoryBytes budgets
	globalStrDictRefMinAvgLen     = 32              // require >= 32B avg dict string len so inline copy savings outweigh random Phase-2 dict lookups
	globalStrDictRefMaxWorkingSet = int64(32 << 20) // 32 MiB L3 working-set cap on cumulative pinned-dict backing bytes
)

// globalStrDictRefPart pins an immutable cached dictionary (DictArena,
// DictOffsets) for the duration of a single global string COUNT(DISTINCT) query
// so Phase 1 scatters fixed 16-byte (hash, refID, code) tuples with zero string
// byte copies and Phase 2 resolves bytes only on hash matches.
type globalStrDictRefPart struct {
	arena   []byte
	offsets []uint32
}

type globalStrDictRefBlock [globalStrDictRefBlockSize]globalStrDictRefPart

const (
	dictRefBlockSizeBytes = int64(unsafe.Sizeof(globalStrDictRefBlock{}))
	dictRefPtrSizeBytes   = int64(unsafe.Sizeof((*globalStrDictRefBlock)(nil)))
)

// globalStrDictRefView provides lock-free O(1) read access to pinned immutable
// dictionaries stored in stable fixed-size blocks so concurrent worker snapshots
// never race and individual blocks are never reallocated on growth.
type globalStrDictRefView []*globalStrDictRefBlock

func (v globalStrDictRefView) bytesAt(refID, code uint32) []byte {
	idx := refID - 1
	p := &v[idx>>globalStrDictRefBlockShift][idx&globalStrDictRefBlockMask]
	return p.arena[p.offsets[code]:p.offsets[code+1]]
}

func (v globalStrDictRefView) lenAt(refID, code uint32) uint32 {
	idx := refID - 1
	offs := v[idx>>globalStrDictRefBlockShift][idx&globalStrDictRefBlockMask].offsets
	return offs[code+1] - offs[code]
}

// globalStrDictRefEntry is a 16-byte pointer-free open-addressing hash-set slot
// for pure dict-ref Phase-2 deduplication. refID is 1-based so refCode == 0
// unambiguously denotes an empty slot (even if hash == 0).
type globalStrDictRefEntry struct {
	hash    uint64
	refCode uint64 // 0 = empty; non-zero = (uint64(refID)<<32) | uint64(code)
}

type globalStrDictRefSet struct {
	table       []globalStrDictRefEntry
	activeSlots int
	count       int
	limit       int
	accounted   int64
}

var globalStrDictRefSetPool sync.Pool // *globalStrDictRefSet

func newGlobalStrDictRefSet(initCap int) *globalStrDictRefSet {
	c := 16
	for c < initCap {
		c <<= 1
	}
	return &globalStrDictRefSet{
		table:       make([]globalStrDictRefEntry, c),
		activeSlots: c,
		limit:       (c * 7) / 10,
	}
}

func acquireGlobalStrDictRefSet(maxBudget int64) *globalStrDictRefSet {
	if p := globalStrDictRefSetPool.Get(); p != nil {
		s := p.(*globalStrDictRefSet)
		if maxBudget <= 0 || s.approxBytes() <= maxBudget {
			s.accounted = 0
			s.resetForCap(64)
			return s
		}
		globalStrDictRefSetPool.Put(s)
	}
	if maxBudget > 0 && maxBudget < 1024 {
		return newGlobalStrDictRefSet(16)
	}
	return newGlobalStrDictRefSet(64)
}

func releaseGlobalStrDictRefSet(s *globalStrDictRefSet) {
	if s == nil || s.approxBytes() > maxPooledColumnarSlabBytes {
		return
	}
	s.count = 0
	s.accounted = 0
	globalStrDictRefSetPool.Put(s)
}

func (s *globalStrDictRefSet) approxBytes() int64 {
	return int64(len(s.table)) * 16
}

func (s *globalStrDictRefSet) reset() {
	n := s.activeSlots
	if n <= 0 || n > len(s.table) {
		n = len(s.table)
	}
	clear(s.table[:n])
	s.activeSlots = n
	s.limit = (n * 7) / 10
	s.count = 0
}

func (s *globalStrDictRefSet) resetForCap(wantSlots int) {
	c := 16
	for c < wantSlots {
		c <<= 1
	}
	if c > len(s.table) {
		c = len(s.table)
	}
	clear(s.table[:c])
	s.activeSlots = c
	s.limit = (c * 7) / 10
	s.count = 0
}

func (s *globalStrDictRefSet) ensureEmptyCap(wantSlots int) {
	if s.count != 0 {
		return
	}
	c := 16
	for c < wantSlots {
		c <<= 1
	}
	if c > len(s.table) {
		s.table = make([]globalStrDictRefEntry, c)
		s.activeSlots = c
		s.limit = (c * 7) / 10
		return
	}
	clear(s.table[:c])
	s.activeSlots = c
	s.limit = (c * 7) / 10
}

func (s *globalStrDictRefSet) grow() {
	oldN := s.activeSlots
	if oldN <= 0 || oldN > len(s.table) {
		oldN = len(s.table)
	}
	newCap := oldN * 2
	if newCap < 16 {
		newCap = 16
	}
	newTable := make([]globalStrDictRefEntry, newCap)
	mask := uint64(newCap - 1)
	for _, e := range s.table[:oldN] {
		if e.refCode == 0 {
			continue
		}
		pos := e.hash & mask
		for newTable[pos].refCode != 0 {
			pos = (pos + 1) & mask
		}
		newTable[pos] = e
	}
	if newCap <= len(s.table) {
		copy(s.table[:newCap], newTable)
	} else {
		s.table = newTable
	}
	s.activeSlots = newCap
	s.limit = (newCap * 7) / 10
}

func (s *globalStrDictRefSet) consumeRefChunk(
	ctx context.Context,
	cancel *atomic.Bool,
	buf []byte,
	count int,
	reg globalStrDictRefView,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) error {
	if count <= 0 {
		return nil
	}
	end := count * globalStrDictRefRecSize
	recs := buf[:end]
	active := s.activeSlots
	if active <= 0 || active > len(s.table) {
		active = len(s.table)
		s.activeSlots = active
	}
	table := s.table[:active]
	mask := uint64(len(table) - 1)
	for i, pos := 0, 0; i < count; i, pos = i+1, pos+globalStrDictRefRecSize {
		if i&1023 == 0 && ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
			if cancel != nil && cancel.Load() {
				return nil
			}
		}
		rec := recs[pos : pos+globalStrDictRefRecSize]
		h := binary.LittleEndian.Uint64(rec[0:8])
		refCode := binary.LittleEndian.Uint64(rec[8:16])

		bpos := h & mask
		dup := false
		var candBytes []byte
		haveCand := false
		for {
			e := table[bpos]
			if e.refCode == 0 {
				break
			}
			if e.hash == h {
				if e.refCode == refCode {
					dup = true
					break
				}
				if !haveCand {
					candBytes = reg.bytesAt(uint32(refCode>>32), uint32(refCode))
					haveCand = true
				}
				eBytes := reg.bytesAt(uint32(e.refCode>>32), uint32(e.refCode))
				if len(eBytes) == len(candBytes) && dictEvalBytesEqualSameLen(eBytes, candBytes) {
					dup = true
					break
				}
			}
			bpos = (bpos + 1) & mask
		}
		if dup {
			continue
		}

		if s.count >= s.limit {
			newCap := len(table) * 2
			if newCap < 16 {
				newCap = 16
			}
			if newCap > len(s.table) {
				newBytes := int64(newCap) * 16
				if curMem != nil && newBytes > s.accounted {
					if !tryReserveAtomicMem(curMem, peakMem, newBytes-s.accounted, maxMem) {
						return ErrMemoryLimitExceeded
					}
					s.accounted = newBytes
				}
			}
			s.grow()
			table = s.table[:s.activeSlots]
			mask = uint64(len(table) - 1)
			bpos = h & mask
			for table[bpos].refCode != 0 {
				bpos = (bpos + 1) & mask
			}
		}
		table[bpos] = globalStrDictRefEntry{hash: h, refCode: refCode}
		s.count++
	}
	return nil
}

// globalStrDistinctEntry is a compact 24-byte pointer-free AoS entry storing
// (hash, off, length, chunk) in a single cache line with zero string copying
// during Phase-2 insertion. When chunk has globalStrEntryChunkDictRefBit set,
// chunk&^bit is refID and off is the dictionary code.
type globalStrDistinctEntry struct {
	hash   uint64
	off    uint32
	length uint32
	chunk  uint32
}

// copyInline32 copies non-overlapping src into dst, handling 1..32 bytes
// inline with overlapping 4/8-byte loads and stores.
func copyInline32(dst, src []byte) {
	n := len(src)
	switch {
	case n >= 16:
		if n <= 32 {
			_ = dst[n-1]
			_ = src[n-1]
			binary.LittleEndian.PutUint64(dst[0:8], binary.LittleEndian.Uint64(src[0:8]))
			binary.LittleEndian.PutUint64(dst[8:16], binary.LittleEndian.Uint64(src[8:16]))
			binary.LittleEndian.PutUint64(dst[n-16:n-8], binary.LittleEndian.Uint64(src[n-16:n-8]))
			binary.LittleEndian.PutUint64(dst[n-8:n], binary.LittleEndian.Uint64(src[n-8:n]))
			return
		}
		copy(dst, src)
	case n >= 8:
		_ = dst[n-1]
		_ = src[n-1]
		binary.LittleEndian.PutUint64(dst[0:8], binary.LittleEndian.Uint64(src[0:8]))
		binary.LittleEndian.PutUint64(dst[n-8:n], binary.LittleEndian.Uint64(src[n-8:n]))
	case n >= 4:
		_ = dst[n-1]
		_ = src[n-1]
		binary.LittleEndian.PutUint32(dst[0:4], binary.LittleEndian.Uint32(src[0:4]))
		binary.LittleEndian.PutUint32(dst[n-4:n], binary.LittleEndian.Uint32(src[n-4:n]))
	case n > 0:
		dst[0] = src[0]
		if n > 1 {
			dst[1] = src[1]
			if n > 2 {
				dst[2] = src[2]
			}
		}
	}
}

const globalStrDistinctEntryBytes = int64(unsafe.Sizeof(globalStrDistinctEntry{}))

type globalStrDistinctPhase2Set struct {
	buckets        []uint32 // 0 = empty; (tag8<<24)|idx with tag8 = (h>>48)&0xFF (clamped 0->1)
	activeBuckets  int
	entries        []globalStrDistinctEntry
	zeroCopyChunks [][]byte // immutable Phase-1 slabs alive for current partition
	limit          int
	accounted      int64
}

var globalStrDistinctPhase2SetPool sync.Pool // *globalStrDistinctPhase2Set

func newGlobalStrDistinctPhase2Set(initCap int) *globalStrDistinctPhase2Set {
	c := 64
	for c < initCap {
		c <<= 1
	}
	return &globalStrDistinctPhase2Set{
		buckets:       make([]uint32, c),
		activeBuckets: c,
		limit:         (c * 7) / 10,
	}
}

func acquireGlobalStrDistinctPhase2Set(maxBudget int64) *globalStrDistinctPhase2Set {
	if p := globalStrDistinctPhase2SetPool.Get(); p != nil {
		s := p.(*globalStrDistinctPhase2Set)
		if maxBudget <= 0 || s.approxBytes() <= maxBudget {
			s.accounted = 0
			s.resetForCap(64)
			return s
		}
		globalStrDistinctPhase2SetPool.Put(s)
	}
	return newGlobalStrDistinctPhase2Set(64)
}

func releaseGlobalStrDistinctPhase2Set(s *globalStrDistinctPhase2Set) {
	if s == nil || s.approxBytes() > maxPooledColumnarSlabBytes {
		return
	}
	clear(s.zeroCopyChunks)
	s.zeroCopyChunks = s.zeroCopyChunks[:0]
	s.entries = s.entries[:0]
	s.accounted = 0
	globalStrDistinctPhase2SetPool.Put(s)
}

func (s *globalStrDistinctPhase2Set) approxBytes() int64 {
	return int64(len(s.buckets))*4 +
		int64(cap(s.entries))*globalStrDistinctEntryBytes
}

func (s *globalStrDistinctPhase2Set) reset() {
	n := s.activeBuckets
	if n <= 0 || n > len(s.buckets) {
		n = len(s.buckets)
	}
	clear(s.buckets[:n])
	s.activeBuckets = n
	s.limit = (n * 7) / 10
	clear(s.zeroCopyChunks)
	s.zeroCopyChunks = s.zeroCopyChunks[:0]
	s.entries = s.entries[:0]
}

func (s *globalStrDistinctPhase2Set) resetForCap(wantBuckets int) {
	c := 64
	for c < wantBuckets {
		c <<= 1
	}
	if c > len(s.buckets) {
		c = len(s.buckets)
	}
	clear(s.buckets[:c])
	s.activeBuckets = c
	s.limit = (c * 7) / 10
	clear(s.zeroCopyChunks)
	s.zeroCopyChunks = s.zeroCopyChunks[:0]
	s.entries = s.entries[:0]
}

func (s *globalStrDistinctPhase2Set) ensureEmptyCap(wantBuckets, wantEntries int) {
	if len(s.entries) != 0 {
		return
	}
	c := 64
	for c < wantBuckets {
		c <<= 1
	}
	if c > len(s.buckets) {
		s.buckets = make([]uint32, c)
		s.activeBuckets = c
		s.limit = (c * 7) / 10
	} else {
		clear(s.buckets[:c])
		s.activeBuckets = c
		s.limit = (c * 7) / 10
	}
	if wantEntries > cap(s.entries) {
		s.entries = make([]globalStrDistinctEntry, 0, wantEntries)
	}
}

func (s *globalStrDistinctPhase2Set) grow() {
	oldN := s.activeBuckets
	if oldN <= 0 || oldN > len(s.buckets) {
		oldN = len(s.buckets)
	}
	newCap := oldN * 2
	if newCap < 64 {
		newCap = 64
	}
	var newBuckets []uint32
	if newCap <= len(s.buckets) {
		newBuckets = s.buckets[:newCap]
		clear(newBuckets)
	} else {
		newBuckets = make([]uint32, newCap)
		s.buckets = newBuckets
	}
	mask := uint64(newCap - 1)
	for i := range s.entries {
		h := s.entries[i].hash
		tagHi := uint32((h>>48)&0xFF) << 24
		if tagHi == 0 {
			tagHi = 1 << 24
		}
		pos := h & mask
		for newBuckets[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newBuckets[pos] = tagHi | uint32(i)
	}
	s.activeBuckets = newCap
	s.limit = (newCap * 7) / 10
}

func (s *globalStrDistinctPhase2Set) projectedBytesAfterInsert() int64 {
	bLen := int64(len(s.buckets))
	if len(s.entries) >= s.limit {
		nextActive := s.activeBuckets * 2
		if nextActive <= 0 {
			nextActive = len(s.buckets) * 2
		}
		if int64(nextActive) > bLen {
			bLen = int64(nextActive)
		}
	}
	eCap := int64(cap(s.entries))
	if len(s.entries)+1 > cap(s.entries) {
		eCap = max(eCap*2, int64(len(s.entries)+1))
	}
	return bLen*4 + eCap*globalStrDistinctEntryBytes
}

func (s *globalStrDistinctPhase2Set) consumeChunkZeroCopy(
	ctx context.Context,
	cancel *atomic.Bool,
	chunkIdx uint32,
	buf []byte,
	count int,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) error {
	active := s.activeBuckets
	if active <= 0 || active > len(s.buckets) {
		active = len(s.buckets)
		s.activeBuckets = active
	}
	buckets := s.buckets[:active]
	entries := s.entries
	chunks := s.zeroCopyChunks
	mask := uint64(len(buckets) - 1)
	pos := 0
	for i := 0; i < count; i++ {
		if i&1023 == 0 && ctx != nil {
			if err := ctx.Err(); err != nil {
				s.entries = entries
				return err
			}
			if cancel != nil && cancel.Load() {
				s.entries = entries
				return nil
			}
		}
		h := binary.LittleEndian.Uint64(buf[pos : pos+8])
		blen := binary.LittleEndian.Uint32(buf[pos+8 : pos+12])
		strStart := pos + 12
		b := buf[strStart : strStart+int(blen)]
		pos = strStart + int(blen)

		tagHi := uint32((h>>48)&0xFF) << 24
		if tagHi == 0 {
			tagHi = 1 << 24
		}
		bpos := h & mask
		dup := false
		for {
			e := buckets[bpos]
			if e == 0 {
				break
			}
			if d := e ^ tagHi; d < (1 << 24) {
				em := &entries[d]
				if em.hash == h && em.length == blen {
					eb := chunks[em.chunk][em.off : em.off+blen]
					if dictEvalBytesEqualSameLen(eb, b) {
						dup = true
						break
					}
				}
			}
			bpos = (bpos + 1) & mask
		}
		if dup {
			continue
		}

		if len(entries) >= globalStrDistinctMaxEntries {
			s.entries = entries
			return ErrMemoryLimitExceeded
		}
		willGrow := len(entries) >= s.limit || len(entries) >= cap(entries)
		if willGrow {
			s.entries = entries
			if maxMem > 0 && curMem != nil {
				proj := s.projectedBytesAfterInsert()
				if proj > s.accounted && curMem.Load()+(proj-s.accounted) > maxMem {
					return ErrMemoryLimitExceeded
				}
			}
			if len(s.entries) >= s.limit {
				s.grow()
				buckets = s.buckets[:s.activeBuckets]
				mask = uint64(len(buckets) - 1)
				bpos = h & mask
				for buckets[bpos] != 0 {
					bpos = (bpos + 1) & mask
				}
			}
		}
		idx := len(entries)
		buckets[bpos] = tagHi | uint32(idx)
		if idx < cap(entries) {
			entries = entries[:idx+1]
			entries[idx] = globalStrDistinctEntry{hash: h, off: uint32(strStart), length: blen, chunk: chunkIdx}
		} else {
			entries = append(entries, globalStrDistinctEntry{hash: h, off: uint32(strStart), length: blen, chunk: chunkIdx})
		}
		if willGrow && curMem != nil {
			s.entries = entries
			if curB := s.approxBytes(); curB > s.accounted {
				if !tryReserveAtomicMem(curMem, peakMem, curB-s.accounted, maxMem) {
					return ErrMemoryLimitExceeded
				}
				s.accounted = curB
			}
		}
	}
	s.entries = entries
	return nil
}

// consumeRefChunkMixed inserts 16-byte dict-ref records into a
// globalStrDistinctPhase2Set that may already hold inline zero-copy entries
// (from non-immutable parts) as well as prior dict-ref entries. Dict-ref
// entries are stored out-of-line (inlineLen == 0) with chunk tagged by
// globalStrEntryChunkDictRefBit | refID, off = code, length = byte len.
func (s *globalStrDistinctPhase2Set) consumeRefChunkMixed(
	ctx context.Context,
	cancel *atomic.Bool,
	buf []byte,
	count int,
	reg globalStrDictRefView,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) error {
	if count <= 0 {
		return nil
	}
	end := count * globalStrDictRefRecSize
	recs := buf[:end]
	active := s.activeBuckets
	if active <= 0 || active > len(s.buckets) {
		active = len(s.buckets)
		s.activeBuckets = active
	}
	buckets := s.buckets[:active]
	entries := s.entries
	chunks := s.zeroCopyChunks
	mask := uint64(len(buckets) - 1)
	for i, pos := 0, 0; i < count; i, pos = i+1, pos+globalStrDictRefRecSize {
		if i&1023 == 0 && ctx != nil {
			if err := ctx.Err(); err != nil {
				s.entries = entries
				return err
			}
			if cancel != nil && cancel.Load() {
				s.entries = entries
				return nil
			}
		}
		rec := recs[pos : pos+globalStrDictRefRecSize]
		h := binary.LittleEndian.Uint64(rec[0:8])
		refCode := binary.LittleEndian.Uint64(rec[8:16])
		refID := uint32(refCode >> 32)
		code := uint32(refCode)
		refTag := globalStrEntryChunkDictRefBit | refID

		tagHi := uint32((h>>48)&0xFF) << 24
		if tagHi == 0 {
			tagHi = 1 << 24
		}
		bpos := h & mask
		dup := false
		var candBytes []byte
		haveCand := false
		for {
			e := buckets[bpos]
			if e == 0 {
				break
			}
			if d := e ^ tagHi; d < (1 << 24) {
				em := &entries[d]
				if em.hash == h {
					ec := em.chunk
					eOff := em.off
					if ec == refTag && eOff == code {
						dup = true
						break
					}
					if !haveCand {
						candBytes = reg.bytesAt(refID, code)
						haveCand = true
					}
					eLen := em.length
					if eLen == uint32(len(candBytes)) {
						var eBytes []byte
						if ec&globalStrEntryChunkDictRefBit != 0 {
							eRef := ec &^ globalStrEntryChunkDictRefBit
							eBytes = reg.bytesAt(eRef, eOff)
						} else {
							eBytes = chunks[ec][eOff : eOff+eLen]
						}
						if dictEvalBytesEqualSameLen(eBytes, candBytes) {
							dup = true
							break
						}
					}
				}
			}
			bpos = (bpos + 1) & mask
		}
		if dup {
			continue
		}

		if len(entries) >= globalStrDistinctMaxEntries {
			s.entries = entries
			return ErrMemoryLimitExceeded
		}
		willGrow := len(entries) >= s.limit || len(entries) >= cap(entries)
		if willGrow {
			s.entries = entries
			if maxMem > 0 && curMem != nil {
				proj := s.projectedBytesAfterInsert()
				if proj > s.accounted && curMem.Load()+(proj-s.accounted) > maxMem {
					return ErrMemoryLimitExceeded
				}
			}
			if len(s.entries) >= s.limit {
				s.grow()
				buckets = s.buckets[:s.activeBuckets]
				mask = uint64(len(buckets) - 1)
				bpos = h & mask
				for buckets[bpos] != 0 {
					bpos = (bpos + 1) & mask
				}
			}
		}
		var blen uint32
		if haveCand {
			blen = uint32(len(candBytes))
		} else {
			blen = reg.lenAt(refID, code)
		}
		idx := len(entries)
		buckets[bpos] = tagHi | uint32(idx)
		entries = append(entries, globalStrDistinctEntry{hash: h, off: code, length: blen, chunk: refTag})
		if willGrow && curMem != nil {
			s.entries = entries
			if curB := s.approxBytes(); curB > s.accounted {
				if !tryReserveAtomicMem(curMem, peakMem, curB-s.accounted, maxMem) {
					return ErrMemoryLimitExceeded
				}
				s.accounted = curB
			}
		}
	}
	s.entries = entries
	return nil
}

type globalStrDistinctPartBuf struct {
	buf            []byte
	curRecs        int
	curKind        uint8
	curRaw         any
	chunks         []dictPooledSlab
	count          int
	totalBytes     int
	capBytes       int64
	accounted      int64
	compactedCount int
	compactedBytes int
}

func (pb *globalStrDistinctPartBuf) approxBytes() int64 {
	return pb.capBytes
}

func (pb *globalStrDistinctPartBuf) projectedBytesAfterAppend(recSize, nextCap int) int64 {
	if len(pb.buf)+recSize <= cap(pb.buf) {
		return pb.capBytes
	}
	if len(pb.buf) == 0 && cap(pb.buf) > 0 {
		return pb.capBytes - int64(cap(pb.buf)) + int64(nextCap)
	}
	return pb.capBytes + int64(nextCap)
}

//go:noinline
func (pb *globalStrDistinctPartBuf) sealAndAllocSlab(wantCap int) {
	if len(pb.buf) > 0 {
		pb.chunks = append(pb.chunks, dictPooledSlab{
			data: pb.buf,
			recs: pb.curRecs,
			kind: pb.curKind,
			raw:  pb.curRaw,
		})
	} else if cap(pb.buf) > 0 {
		pb.capBytes -= int64(cap(pb.buf))
		releaseDictSlab(pb.curKind, pb.curRaw)
	}
	data, kind, raw := acquireDictSlab(wantCap)
	pb.buf = data
	pb.curRecs = 0
	pb.curKind = kind
	pb.curRaw = raw
	pb.capBytes += int64(cap(data))
}

func (pb *globalStrDistinctPartBuf) releaseOverflow(curMem *atomic.Int64) {
	var freed int64
	for i := range pb.chunks {
		freed += int64(cap(pb.chunks[i].data))
		releaseDictSlab(pb.chunks[i].kind, pb.chunks[i].raw)
		pb.chunks[i] = dictPooledSlab{}
	}
	pb.chunks = pb.chunks[:0]
	if cap(pb.buf) > dictSlabTier2Size {
		freed += int64(cap(pb.buf))
		releaseDictSlab(pb.curKind, pb.curRaw)
		pb.buf = nil
		pb.curKind = dictSlabKindNone
		pb.curRaw = nil
	} else {
		pb.buf = pb.buf[:0]
	}
	pb.capBytes = int64(cap(pb.buf))
	if freed > 0 && pb.accounted > pb.capBytes {
		diff := pb.accounted - pb.capBytes
		if curMem != nil {
			curMem.Add(-diff)
		}
		pb.accounted = pb.capBytes
	}
	pb.curRecs = 0
	pb.count = 0
	pb.totalBytes = 0
	pb.compactedCount = 0
	pb.compactedBytes = 0
}

func (pb *globalStrDistinctPartBuf) releaseAll(curMem *atomic.Int64) {
	for i := range pb.chunks {
		releaseDictSlab(pb.chunks[i].kind, pb.chunks[i].raw)
		pb.chunks[i] = dictPooledSlab{}
	}
	pb.chunks = pb.chunks[:0]
	if pb.curRaw != nil {
		releaseDictSlab(pb.curKind, pb.curRaw)
	}
	if pb.accounted > 0 && curMem != nil {
		curMem.Add(-pb.accounted)
	}
	pb.buf = nil
	pb.curRecs = 0
	pb.curKind = dictSlabKindNone
	pb.curRaw = nil
	pb.count = 0
	pb.totalBytes = 0
	pb.capBytes = 0
	pb.accounted = 0
	pb.compactedCount = 0
	pb.compactedBytes = 0
}

func (pb *globalStrDistinctPartBuf) shrinkToFit() {
	if pb.count == 0 || pb.totalBytes == 0 {
		// Preserve pb.accounted so callers reconcile curMem via nb < pb.accounted.
		acc := pb.accounted
		pb.releaseAll(nil)
		pb.accounted = acc
		return
	}
	if len(pb.buf) == 0 && cap(pb.buf) > 0 {
		pb.capBytes -= int64(cap(pb.buf))
		releaseDictSlab(pb.curKind, pb.curRaw)
		pb.buf = nil
		pb.curRecs = 0
		pb.curKind = dictSlabKindNone
		pb.curRaw = nil
		return
	}
	if cap(pb.buf) > len(pb.buf)+32 {
		nb := make([]byte, len(pb.buf))
		copy(nb, pb.buf)
		pb.capBytes -= int64(cap(pb.buf))
		releaseDictSlab(pb.curKind, pb.curRaw)
		pb.buf = nb
		pb.curKind = dictSlabKindNone
		pb.curRaw = nil
		pb.capBytes += int64(cap(nb))
	}
}

func (pb *globalStrDistinctPartBuf) appendInline(h uint64, b []byte, recSize int) {
	oldLen := len(pb.buf)
	need := oldLen + recSize
	pb.buf = pb.buf[:need]
	dst := pb.buf[oldLen:need]
	_ = dst[recSize-1]
	binary.LittleEndian.PutUint64(dst[0:8], h)
	binary.LittleEndian.PutUint32(dst[8:12], uint32(len(b)))
	copyInline32(dst[12:], b)
	pb.curRecs++
	pb.count++
	pb.totalBytes += recSize
}

func (pb *globalStrDistinctPartBuf) appendChunked(h uint64, b []byte, recSize, wantCap int) {
	if len(pb.buf)+recSize > cap(pb.buf) {
		if wantCap < recSize {
			wantCap = recSize
		}
		pb.sealAndAllocSlab(wantCap)
	}
	pb.appendInline(h, b, recSize)
}

func globalStrChunkContains(buf []byte, recs int, h uint64, b []byte) bool {
	blen := uint32(len(b))
	pos := 0
	for i := 0; i < recs; i++ {
		eh := binary.LittleEndian.Uint64(buf[pos : pos+8])
		el := binary.LittleEndian.Uint32(buf[pos+8 : pos+12])
		start := pos + 12
		if eh == h && el == blen && dictEvalBytesEqualSameLen(buf[start:start+int(el)], b) {
			return true
		}
		pos = start + int(el)
	}
	return false
}

func (pb *globalStrDistinctPartBuf) contains(h uint64, b []byte) bool {
	for i := range pb.chunks {
		if globalStrChunkContains(pb.chunks[i].data, pb.chunks[i].recs, h, b) {
			return true
		}
	}
	if pb.curRecs > 0 {
		return globalStrChunkContains(pb.buf, pb.curRecs, h, b)
	}
	return false
}

// compactSingleBufZeroAlloc deduplicates a small single-slab buffer in place
// with zero scratch allocations (used under tiny MaxMemoryBytes budgets).
func (pb *globalStrDistinctPartBuf) compactSingleBufZeroAlloc() {
	if len(pb.chunks) != 0 || pb.curRecs <= 1 {
		pb.compactedCount = pb.count
		pb.compactedBytes = pb.totalBytes
		return
	}
	buf := pb.buf
	writeCount := 0
	writePos := 0
	readPos := 0
	for i := 0; i < pb.curRecs; i++ {
		h := binary.LittleEndian.Uint64(buf[readPos : readPos+8])
		l := binary.LittleEndian.Uint32(buf[readPos+8 : readPos+12])
		recSize := 12 + int(l)
		curBytes := buf[readPos+12 : readPos+recSize]
		if globalStrChunkContains(buf, writeCount, h, curBytes) {
			readPos += recSize
			continue
		}
		if writePos != readPos {
			copy(buf[writePos:writePos+recSize], buf[readPos:readPos+recSize])
		}
		writePos += recSize
		writeCount++
		readPos += recSize
	}
	pb.buf = buf[:writePos]
	pb.curRecs = writeCount
	pb.count = writeCount
	pb.totalBytes = writePos
	pb.compactedCount = writeCount
	pb.compactedBytes = writePos
}

func (pb *globalStrDistinctPartBuf) compactInPlace(
	compSet *globalStrDistinctPhase2Set,
	minSlabCap, maxSlabCap int,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) error {
	if pb.count <= 1 || pb.count <= pb.compactedCount {
		pb.compactedCount = pb.count
		pb.compactedBytes = pb.totalBytes
		return nil
	}
	if len(pb.chunks) == 0 && (pb.count <= 64 || compSet == nil) {
		pb.compactSingleBufZeroAlloc()
		return nil
	}
	if compSet == nil {
		return nil
	}
	compSet.reset()
	for i := range pb.chunks {
		ch := &pb.chunks[i]
		if ch.recs == 0 {
			continue
		}
		cIdx := uint32(len(compSet.zeroCopyChunks))
		compSet.zeroCopyChunks = append(compSet.zeroCopyChunks, ch.data)
		if err := compSet.consumeChunkZeroCopy(nil, nil, cIdx, ch.data, ch.recs, maxMem, curMem, peakMem); err != nil {
			clear(compSet.zeroCopyChunks)
			compSet.zeroCopyChunks = compSet.zeroCopyChunks[:0]
			if len(pb.chunks) == 0 {
				pb.compactSingleBufZeroAlloc()
				return nil
			}
			return err
		}
	}
	if pb.curRecs > 0 {
		cIdx := uint32(len(compSet.zeroCopyChunks))
		compSet.zeroCopyChunks = append(compSet.zeroCopyChunks, pb.buf)
		if err := compSet.consumeChunkZeroCopy(nil, nil, cIdx, pb.buf, pb.curRecs, maxMem, curMem, peakMem); err != nil {
			clear(compSet.zeroCopyChunks)
			compSet.zeroCopyChunks = compSet.zeroCopyChunks[:0]
			if len(pb.chunks) == 0 {
				pb.compactSingleBufZeroAlloc()
				return nil
			}
			return err
		}
	}

	oldChunks := pb.chunks
	oldCurKind := pb.curKind
	oldCurRaw := pb.curRaw
	oldAccounted := pb.accounted

	var fresh globalStrDistinctPartBuf
	var freshReserved int64
	rollbackFresh := func() {
		clear(compSet.zeroCopyChunks)
		compSet.zeroCopyChunks = compSet.zeroCopyChunks[:0]
		fresh.releaseAll(nil)
		if freshReserved > 0 && curMem != nil {
			curMem.Add(-freshReserved)
		}
	}
	for i := range compSet.entries {
		em := &compSet.entries[i]
		b := compSet.zeroCopyChunks[em.chunk][em.off : em.off+em.length]
		recSize := 12 + len(b)
		wantCap := 0
		if len(fresh.buf)+recSize > cap(fresh.buf) {
			var curVal int64
			if curMem != nil {
				curVal = curMem.Load()
			}
			wantCap = chooseNextDictSlabCap(len(fresh.chunks), cap(fresh.buf), recSize, minSlabCap, maxSlabCap, maxMem, curVal)
			if curMem != nil {
				if !tryReserveAtomicMem(curMem, peakMem, int64(wantCap), maxMem) {
					rollbackFresh()
					return ErrMemoryLimitExceeded
				}
				freshReserved += int64(wantCap)
			}
		}
		fresh.appendChunked(em.hash, b, recSize, wantCap)
		if curMem != nil && fresh.capBytes != freshReserved {
			diff := fresh.capBytes - freshReserved
			if diff > 0 {
				if !tryReserveAtomicMem(curMem, peakMem, diff, maxMem) {
					rollbackFresh()
					return ErrMemoryLimitExceeded
				}
			} else {
				curMem.Add(diff)
			}
			freshReserved = fresh.capBytes
		}
	}
	clear(compSet.zeroCopyChunks)
	compSet.zeroCopyChunks = compSet.zeroCopyChunks[:0]

	for i := range oldChunks {
		releaseDictSlab(oldChunks[i].kind, oldChunks[i].raw)
		oldChunks[i] = dictPooledSlab{}
	}
	if oldCurRaw != nil {
		releaseDictSlab(oldCurKind, oldCurRaw)
	}

	fresh.compactedCount = fresh.count
	fresh.compactedBytes = fresh.totalBytes
	if curMem != nil {
		if oldAccounted > 0 {
			curMem.Add(-oldAccounted)
			fresh.accounted = freshReserved
		} else {
			if freshReserved > 0 {
				curMem.Add(-freshReserved)
			}
			fresh.accounted = 0
		}
	} else {
		fresh.accounted = oldAccounted
	}
	*pb = fresh
	return nil
}

// globalStrDistinctRefPartBuf stores fixed 16-byte dict-ref records
// [hash uint64, (uint64(refID)<<32)|uint64(code)] in tiered pooled slabs
// (4 KiB -> 16 KiB -> 64 KiB) with zero string byte copies.
type globalStrDistinctRefPartBuf struct {
	buf            []byte
	curRecs        int
	curKind        uint8
	curRaw         any
	chunks         []dictPooledSlab
	count          int
	capBytes       int64
	accounted      int64
	compactedCount int
}

func (rb *globalStrDistinctRefPartBuf) approxBytes() int64 {
	return rb.capBytes
}

func (rb *globalStrDistinctRefPartBuf) projectedBytesAfterAppend(recSize, nextCap int) int64 {
	if len(rb.buf)+recSize <= cap(rb.buf) {
		return rb.capBytes
	}
	if len(rb.buf) == 0 && cap(rb.buf) > 0 {
		return rb.capBytes - int64(cap(rb.buf)) + int64(nextCap)
	}
	return rb.capBytes + int64(nextCap)
}

//go:noinline
func (rb *globalStrDistinctRefPartBuf) sealAndAllocSlab(wantCap int) {
	if len(rb.buf) > 0 {
		rb.chunks = append(rb.chunks, dictPooledSlab{
			data: rb.buf,
			recs: rb.curRecs,
			kind: rb.curKind,
			raw:  rb.curRaw,
		})
	} else if cap(rb.buf) > 0 {
		rb.capBytes -= int64(cap(rb.buf))
		releaseDictSlab(rb.curKind, rb.curRaw)
	}
	data, kind, raw := acquireDictSlab(wantCap)
	rb.buf = data
	rb.curRecs = 0
	rb.curKind = kind
	rb.curRaw = raw
	rb.capBytes += int64(cap(data))
}

func (rb *globalStrDistinctRefPartBuf) releaseOverflow(curMem *atomic.Int64) {
	var freed int64
	for i := range rb.chunks {
		freed += int64(cap(rb.chunks[i].data))
		releaseDictSlab(rb.chunks[i].kind, rb.chunks[i].raw)
		rb.chunks[i] = dictPooledSlab{}
	}
	rb.chunks = rb.chunks[:0]
	if cap(rb.buf) > dictSlabTier2Size {
		freed += int64(cap(rb.buf))
		releaseDictSlab(rb.curKind, rb.curRaw)
		rb.buf = nil
		rb.curKind = dictSlabKindNone
		rb.curRaw = nil
	} else {
		rb.buf = rb.buf[:0]
	}
	rb.capBytes = int64(cap(rb.buf))
	if freed > 0 && rb.accounted > rb.capBytes {
		diff := rb.accounted - rb.capBytes
		if curMem != nil {
			curMem.Add(-diff)
		}
		rb.accounted = rb.capBytes
	}
	rb.curRecs = 0
	rb.count = 0
	rb.compactedCount = 0
}

func (rb *globalStrDistinctRefPartBuf) releaseAll(curMem *atomic.Int64) {
	for i := range rb.chunks {
		releaseDictSlab(rb.chunks[i].kind, rb.chunks[i].raw)
		rb.chunks[i] = dictPooledSlab{}
	}
	rb.chunks = rb.chunks[:0]
	if rb.curRaw != nil {
		releaseDictSlab(rb.curKind, rb.curRaw)
	}
	if rb.accounted > 0 && curMem != nil {
		curMem.Add(-rb.accounted)
	}
	rb.buf = nil
	rb.curRecs = 0
	rb.curKind = dictSlabKindNone
	rb.curRaw = nil
	rb.count = 0
	rb.capBytes = 0
	rb.accounted = 0
	rb.compactedCount = 0
}

func (rb *globalStrDistinctRefPartBuf) shrinkToFit() {
	if rb.count == 0 {
		// Preserve rb.accounted so callers reconcile curMem via nb < rb.accounted.
		acc := rb.accounted
		rb.releaseAll(nil)
		rb.accounted = acc
		return
	}
	if len(rb.buf) == 0 && cap(rb.buf) > 0 {
		rb.capBytes -= int64(cap(rb.buf))
		releaseDictSlab(rb.curKind, rb.curRaw)
		rb.buf = nil
		rb.curRecs = 0
		rb.curKind = dictSlabKindNone
		rb.curRaw = nil
		return
	}
	if cap(rb.buf) > len(rb.buf)+32 {
		nb := make([]byte, len(rb.buf))
		copy(nb, rb.buf)
		rb.capBytes -= int64(cap(rb.buf))
		releaseDictSlab(rb.curKind, rb.curRaw)
		rb.buf = nb
		rb.curKind = dictSlabKindNone
		rb.curRaw = nil
		rb.capBytes += int64(cap(nb))
	}
}

func (rb *globalStrDistinctRefPartBuf) appendInline(h, refCode uint64) {
	oldLen := len(rb.buf)
	need := oldLen + globalStrDictRefRecSize
	rb.buf = rb.buf[:need]
	dst := rb.buf[oldLen:need]
	_ = dst[15]
	binary.LittleEndian.PutUint64(dst[0:8], h)
	binary.LittleEndian.PutUint64(dst[8:16], refCode)
	rb.curRecs++
	rb.count++
}

func (rb *globalStrDistinctRefPartBuf) appendChunked(h, refCode uint64, wantCap int) {
	if len(rb.buf)+globalStrDictRefRecSize > cap(rb.buf) {
		if wantCap < globalStrDictRefRecSize {
			wantCap = globalStrDictRefRecSize
		}
		rb.sealAndAllocSlab(wantCap)
	}
	rb.appendInline(h, refCode)
}

func globalStrRefChunkContains(buf []byte, recs int, h, refCode uint64, reg globalStrDictRefView) bool {
	if recs <= 0 {
		return false
	}
	end := recs * globalStrDictRefRecSize
	s := buf[:end]
	var candBytes []byte
	haveCand := false
	for pos := 0; pos < end; pos += globalStrDictRefRecSize {
		rec := s[pos : pos+globalStrDictRefRecSize]
		eh := binary.LittleEndian.Uint64(rec[0:8])
		if eh == h {
			eRefCode := binary.LittleEndian.Uint64(rec[8:16])
			if eRefCode == refCode {
				return true
			}
			if !haveCand {
				candBytes = reg.bytesAt(uint32(refCode>>32), uint32(refCode))
				haveCand = true
			}
			eBytes := reg.bytesAt(uint32(eRefCode>>32), uint32(eRefCode))
			if len(eBytes) == len(candBytes) && dictEvalBytesEqualSameLen(eBytes, candBytes) {
				return true
			}
		}
	}
	return false
}

func (rb *globalStrDistinctRefPartBuf) contains(h, refCode uint64, reg globalStrDictRefView) bool {
	for i := range rb.chunks {
		if globalStrRefChunkContains(rb.chunks[i].data, rb.chunks[i].recs, h, refCode, reg) {
			return true
		}
	}
	if rb.curRecs > 0 {
		return globalStrRefChunkContains(rb.buf, rb.curRecs, h, refCode, reg)
	}
	return false
}

func (rb *globalStrDistinctRefPartBuf) compactSingleBufZeroAlloc(reg globalStrDictRefView) {
	if len(rb.chunks) != 0 || rb.curRecs <= 1 {
		rb.compactedCount = rb.count
		return
	}
	buf := rb.buf
	writeCount := 0
	writePos := 0
	readPos := 0
	for i := 0; i < rb.curRecs; i++ {
		h := binary.LittleEndian.Uint64(buf[readPos : readPos+8])
		refCode := binary.LittleEndian.Uint64(buf[readPos+8 : readPos+16])
		if globalStrRefChunkContains(buf, writeCount, h, refCode, reg) {
			readPos += globalStrDictRefRecSize
			continue
		}
		if writePos != readPos {
			copy(buf[writePos:writePos+globalStrDictRefRecSize], buf[readPos:readPos+globalStrDictRefRecSize])
		}
		writePos += globalStrDictRefRecSize
		writeCount++
		readPos += globalStrDictRefRecSize
	}
	rb.buf = buf[:writePos]
	rb.curRecs = writeCount
	rb.count = writeCount
	rb.compactedCount = writeCount
}

func (rb *globalStrDistinctRefPartBuf) compactInPlace(
	compSet *globalStrDictRefSet,
	reg globalStrDictRefView,
	minSlabCap, maxSlabCap int,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) error {
	if rb.count <= 1 || rb.count <= rb.compactedCount {
		rb.compactedCount = rb.count
		return nil
	}
	if len(rb.chunks) == 0 && (rb.count <= 64 || compSet == nil) {
		rb.compactSingleBufZeroAlloc(reg)
		return nil
	}
	if compSet == nil {
		return nil
	}
	compSet.reset()
	for i := range rb.chunks {
		ch := &rb.chunks[i]
		if ch.recs == 0 {
			continue
		}
		if err := compSet.consumeRefChunk(nil, nil, ch.data, ch.recs, reg, maxMem, curMem, peakMem); err != nil {
			if len(rb.chunks) == 0 {
				rb.compactSingleBufZeroAlloc(reg)
				return nil
			}
			return err
		}
	}
	if rb.curRecs > 0 {
		if err := compSet.consumeRefChunk(nil, nil, rb.buf, rb.curRecs, reg, maxMem, curMem, peakMem); err != nil {
			if len(rb.chunks) == 0 {
				rb.compactSingleBufZeroAlloc(reg)
				return nil
			}
			return err
		}
	}

	oldChunks := rb.chunks
	oldCurKind := rb.curKind
	oldCurRaw := rb.curRaw
	oldAccounted := rb.accounted

	var fresh globalStrDistinctRefPartBuf
	var freshReserved int64
	rollbackFresh := func() {
		fresh.releaseAll(nil)
		if freshReserved > 0 && curMem != nil {
			curMem.Add(-freshReserved)
		}
	}
	active := compSet.activeSlots
	if active <= 0 || active > len(compSet.table) {
		active = len(compSet.table)
	}
	for _, em := range compSet.table[:active] {
		if em.refCode == 0 {
			continue
		}
		wantCap := 0
		if len(fresh.buf)+globalStrDictRefRecSize > cap(fresh.buf) {
			var curVal int64
			if curMem != nil {
				curVal = curMem.Load()
			}
			wantCap = chooseNextDictSlabCap(len(fresh.chunks), cap(fresh.buf), globalStrDictRefRecSize, minSlabCap, maxSlabCap, maxMem, curVal)
			if curMem != nil {
				if !tryReserveAtomicMem(curMem, peakMem, int64(wantCap), maxMem) {
					rollbackFresh()
					return ErrMemoryLimitExceeded
				}
				freshReserved += int64(wantCap)
			}
		}
		fresh.appendChunked(em.hash, em.refCode, wantCap)
		if curMem != nil && fresh.capBytes != freshReserved {
			diff := fresh.capBytes - freshReserved
			if diff > 0 {
				if !tryReserveAtomicMem(curMem, peakMem, diff, maxMem) {
					rollbackFresh()
					return ErrMemoryLimitExceeded
				}
			} else {
				curMem.Add(diff)
			}
			freshReserved = fresh.capBytes
		}
	}

	for i := range oldChunks {
		releaseDictSlab(oldChunks[i].kind, oldChunks[i].raw)
		oldChunks[i] = dictPooledSlab{}
	}
	if oldCurRaw != nil {
		releaseDictSlab(oldCurKind, oldCurRaw)
	}

	fresh.compactedCount = fresh.count
	if curMem != nil {
		if oldAccounted > 0 {
			curMem.Add(-oldAccounted)
			fresh.accounted = freshReserved
		} else {
			if freshReserved > 0 {
				curMem.Add(-freshReserved)
			}
			fresh.accounted = 0
		}
	} else {
		fresh.accounted = oldAccounted
	}
	*rb = fresh
	return nil
}

type globalStrDistinctInlineParts struct {
	partCur  [globalStrDistinctPartCount][]byte // L1d-resident (6 KiB) hot inline scatter cursors
	partRecs [globalStrDistinctPartCount]int32  // pending inline record deltas for partCur
	parts    [globalStrDistinctPartCount]globalStrDistinctPartBuf
}

type globalStrDistinctRefParts struct {
	refParts [globalStrDistinctPartCount]globalStrDistinctRefPartBuf
}

// globalStrDistinctWorkerParts lazily allocates its inline and dict-ref
// partition tables on first hit so pure dict-ref queries never allocate inline
// partition arrays (and vice versa), while pooled workers retain warm slabs.
// Embedding *globalStrDistinctInlineParts preserves direct field access
// (wp.partCur / wp.partRecs / wp.parts) for existing callers/tests.
type globalStrDistinctWorkerParts struct {
	*globalStrDistinctInlineParts
	refs           *globalStrDistinctRefParts
	cachedCapBytes int64
}

func (wp *globalStrDistinctWorkerParts) ensureInline() *globalStrDistinctInlineParts {
	if wp.globalStrDistinctInlineParts == nil {
		wp.globalStrDistinctInlineParts = &globalStrDistinctInlineParts{}
	}
	return wp.globalStrDistinctInlineParts
}

func (wp *globalStrDistinctWorkerParts) ensureRefs() *globalStrDistinctRefParts {
	if wp.refs == nil {
		wp.refs = &globalStrDistinctRefParts{}
	}
	return wp.refs
}

func (wp *globalStrDistinctWorkerParts) syncPartCur(p int) {
	in := wp.globalStrDistinctInlineParts
	if in == nil {
		return
	}
	recs := int(in.partRecs[p])
	if recs == 0 {
		return
	}
	pb := &in.parts[p]
	addedBytes := len(in.partCur[p]) - len(pb.buf)
	pb.buf = in.partCur[p]
	pb.curRecs += recs
	pb.count += recs
	pb.totalBytes += addedBytes
	in.partRecs[p] = 0
}

func (wp *globalStrDistinctWorkerParts) syncPartCurAll() {
	in := wp.globalStrDistinctInlineParts
	if in == nil {
		return
	}
	for p := 0; p < globalStrDistinctPartCount; p++ {
		if in.partRecs[p] != 0 {
			wp.syncPartCur(p)
		}
	}
}

func (wp *globalStrDistinctWorkerParts) refreshPartCurAll() {
	in := wp.globalStrDistinctInlineParts
	if in == nil {
		return
	}
	for p := 0; p < globalStrDistinctPartCount; p++ {
		in.partCur[p] = in.parts[p].buf
		in.partRecs[p] = 0
	}
}

var globalStrDistinctWorkerPartsPool sync.Pool // *globalStrDistinctWorkerParts

func acquireGlobalStrDistinctWorkerParts(perWorkerMemCap int64) *globalStrDistinctWorkerParts {
	wp := acquireGlobalStrDistinctWorkerPartsLazy(perWorkerMemCap)
	wp.ensureInline()
	return wp
}

func acquireGlobalStrDistinctWorkerPartsLazy(perWorkerMemCap int64) *globalStrDistinctWorkerParts {
	if p := globalStrDistinctWorkerPartsPool.Get(); p != nil {
		wp := p.(*globalStrDistinctWorkerParts)
		var sum int64
		if wp.refs != nil {
			for i := range wp.refs.refParts {
				rb := &wp.refs.refParts[i]
				rb.buf = rb.buf[:0]
				rb.curRecs = 0
				rb.count = 0
				rb.compactedCount = 0
				rb.capBytes = int64(cap(rb.buf))
				if perWorkerMemCap > 0 && sum+rb.capBytes > perWorkerMemCap {
					rb.releaseAll(nil)
					continue
				}
				rb.accounted = rb.capBytes
				sum += rb.capBytes
			}
		}
		if wp.globalStrDistinctInlineParts != nil {
			in := wp.globalStrDistinctInlineParts
			for i := range in.parts {
				pb := &in.parts[i]
				pb.buf = pb.buf[:0]
				pb.curRecs = 0
				pb.count = 0
				pb.totalBytes = 0
				pb.compactedCount = 0
				pb.compactedBytes = 0
				pb.capBytes = int64(cap(pb.buf))
				if perWorkerMemCap > 0 && sum+pb.capBytes > perWorkerMemCap {
					pb.releaseAll(nil)
					in.partCur[i] = nil
					in.partRecs[i] = 0
					continue
				}
				pb.accounted = pb.capBytes
				in.partCur[i] = pb.buf
				in.partRecs[i] = 0
				sum += pb.capBytes
			}
		}
		wp.cachedCapBytes = sum
		return wp
	}
	return &globalStrDistinctWorkerParts{}
}

func releaseGlobalStrDistinctWorkerParts(wp *globalStrDistinctWorkerParts, curMem *atomic.Int64) {
	if wp == nil {
		return
	}
	var total int64
	if wp.refs != nil {
		for i := range wp.refs.refParts {
			rb := &wp.refs.refParts[i]
			if rb.accounted > 0 && curMem != nil {
				curMem.Add(-rb.accounted)
			}
			rb.accounted = 0
			rb.releaseOverflow(nil)
			if total+rb.capBytes > maxPooledDictEvalWorkerB {
				rb.releaseAll(nil)
				continue
			}
			total += rb.capBytes
		}
	}
	if wp.globalStrDistinctInlineParts != nil {
		in := wp.globalStrDistinctInlineParts
		clear(in.partCur[:])
		clear(in.partRecs[:])
		for i := range in.parts {
			pb := &in.parts[i]
			if pb.accounted > 0 && curMem != nil {
				curMem.Add(-pb.accounted)
			}
			pb.accounted = 0
			pb.releaseOverflow(nil)
			if total+pb.capBytes > maxPooledDictEvalWorkerB {
				pb.releaseAll(nil)
				continue
			}
			total += pb.capBytes
		}
	}
	wp.cachedCapBytes = total
	globalStrDistinctWorkerPartsPool.Put(wp)
}

var globalStrNewCodesPool sync.Pool // *[]uint32

func acquireGlobalStrNewCodesSlab(minCap int, maxBytes int64) []uint32 {
	if minCap <= 0 {
		return nil
	}
	if maxBytes > 0 && int64(minCap)*4 > maxBytes {
		return nil
	}
	if p := globalStrNewCodesPool.Get(); p != nil {
		s := *p.(*[]uint32)
		if cap(s) >= minCap && (maxBytes <= 0 || int64(cap(s))*4 <= maxBytes) {
			return s[:0]
		}
		if cap(s) <= maxPooledColumnarSlabBytes/4 {
			globalStrNewCodesPool.Put(p)
		}
	}
	c := 256
	for c < minCap {
		c <<= 1
	}
	if maxBytes > 0 && int64(c)*4 > maxBytes {
		c = minCap
	}
	return make([]uint32, 0, c)
}

func releaseGlobalStrNewCodesSlab(s []uint32) {
	if cap(s) == 0 || cap(s) > maxPooledColumnarSlabBytes/4 {
		return
	}
	s = s[:0]
	globalStrNewCodesPool.Put(&s)
}

var globalStrSeenBitsPool sync.Pool // *[]uint64

func acquireGlobalStrSeenBitsSlab(minWords int) []uint64 {
	if minWords <= 0 {
		return nil
	}
	if p := globalStrSeenBitsPool.Get(); p != nil {
		s := *p.(*[]uint64)
		if cap(s) >= minWords {
			s = s[:minWords]
			clear(s)
			return s
		}
		if cap(s) <= maxPooledColumnarSlabBytes/8 {
			globalStrSeenBitsPool.Put(p)
		}
	}
	c := 64
	for c < minWords {
		c <<= 1
	}
	return make([]uint64, minWords, c)
}

func releaseGlobalStrSeenBitsSlab(s []uint64) {
	if cap(s) == 0 || cap(s) > maxPooledColumnarSlabBytes/8 {
		return
	}
	s = s[:0]
	globalStrSeenBitsPool.Put(&s)
}

// globalStrHotInlineSlot is a 32-byte (exact half cache line) pointer-free slot
// storing hash + length + up to 23 inline string bytes.
type globalStrHotInlineSlot struct {
	hash uint64
	n    uint8
	data [globalStrHotInlineMaxLen]byte
}

// globalStrHotInlineBucket packs two 32-byte slots into a single 64-byte CPU
// cache line so both hits and misses execute in exactly one cache-line load
// with zero linear-probing loop and full out-of-order memory-level parallelism.
type globalStrHotInlineBucket struct {
	s0 globalStrHotInlineSlot
	s1 globalStrHotInlineSlot
}

// globalStrSharedHotInline is a pooled 1 MiB shared read-only 2-way set-associative
// table built once by a single builder worker from its first completed parts
// (strictly over live non-empty short strings already emitted into Phase-1
// partition buffers) and published lock-free via atomic.Pointer for all workers.
type globalStrSharedHotInline struct {
	buckets [globalStrHotInlineBuckets]globalStrHotInlineBucket
	count   int
}

const globalStrSharedHotInlineBytes = int64(unsafe.Sizeof(globalStrSharedHotInline{}))

var globalStrHotInlinePool sync.Pool // *globalStrSharedHotInline

func acquireGlobalStrSharedHotInline() *globalStrSharedHotInline {
	if p := globalStrHotInlinePool.Get(); p != nil {
		hd := p.(*globalStrSharedHotInline)
		clear(hd.buckets[:])
		hd.count = 0
		return hd
	}
	return &globalStrSharedHotInline{}
}

func releaseGlobalStrSharedHotInline(hd *globalStrSharedHotInline) {
	if hd == nil {
		return
	}
	globalStrHotInlinePool.Put(hd)
}

func globalStrHotSlotEqual(s *globalStrHotInlineSlot, h uint64, b []byte) bool {
	blen := uint8(len(b))
	if s.n != blen || s.hash != h {
		return false
	}
	if blen >= 16 {
		return binary.LittleEndian.Uint64(s.data[:8]) == binary.LittleEndian.Uint64(b[:8]) &&
			binary.LittleEndian.Uint64(s.data[8:16]) == binary.LittleEndian.Uint64(b[8:16]) &&
			binary.LittleEndian.Uint64(s.data[blen-8:blen]) == binary.LittleEndian.Uint64(b[blen-8:blen])
	}
	if blen >= 8 {
		return binary.LittleEndian.Uint64(s.data[:8]) == binary.LittleEndian.Uint64(b[:8]) &&
			binary.LittleEndian.Uint64(s.data[blen-8:blen]) == binary.LittleEndian.Uint64(b[blen-8:blen])
	}
	return fastBytesEqualSameLen(s.data[:blen], b)
}

// insertIfAbsent inserts (h, b) into its 2-way cache-line bucket (called
// exclusively by the single builder worker prior to atomic publication).
// Returns true if already present.
func (hd *globalStrSharedHotInline) insertIfAbsent(h uint64, b []byte) bool {
	bk := &hd.buckets[h&globalStrHotInlineBucketMask]
	if bk.s0.n == 0 {
		bk.s0.hash = h
		bk.s0.n = uint8(len(b))
		copyInline32(bk.s0.data[:len(b)], b)
		hd.count++
		return false
	}
	if globalStrHotSlotEqual(&bk.s0, h, b) {
		return true
	}
	if bk.s1.n == 0 {
		bk.s1.hash = h
		bk.s1.n = uint8(len(b))
		copyInline32(bk.s1.data[:len(b)], b)
		hd.count++
		return false
	}
	return globalStrHotSlotEqual(&bk.s1, h, b)
}

type globalStrDistinctPartTracker struct {
	hasLast      bool
	useBits      bool
	seenTotal    int
	hotBuilder   *globalStrSharedHotInline
	hotSeedParts int
	hotProbes    int
	hotHits      int
	skipHot      bool
	gen          uint64
	partID       uint64
	partIdx      int
	dictLen      int
	dictRefDone  bool
	hasDictRef   bool
	dictRefID    uint32
	dictOffPtr   *uint32
}

// tryExecColumnarGlobalStringCountDistinct executes unfiltered or fast-filtered
// `SELECT COUNT(DISTINCT stringCol) FROM ...` directly over dictionary codes
// using a lock-free 2-phase 64-way L2-partitioned chunked-slab architecture:
//   - Phase 1: parallel zero-copy granule scan (ZeroCopyGranules when
//     unfiltered, PreFilterGranule when filtered) maintains a per-part seen
//     bitmap across granules so each unique dict code in a part is emitted AT
//     MOST ONCE into 64 L1d-resident pooled fixed-size slab streams (h >> 58),
//     short-circuiting empty string "" via atomic.Bool. When a part has
//     immutable cached (DictArena, DictOffsets) and precomputed DictHashes,
//     Phase 1 pins the immutable dictionary once per part and scatters fixed
//     16-byte dict-ref records [h uint64, (refID<<32)|code uint64] with zero
//     string byte copies; non-immutable or plain string parts fall back
//     seamlessly to inline string records.
//   - Phase 2: workers dynamically claim non-empty partitions largest-first and
//     deduplicate pure dict-ref partitions in a pooled pointer-free 16-byte
//     open-addressing set (resolving bytes only on hash matches, with an O(1)
//     ref+code fast hit and zero string arena allocation) and inline or mixed
//     partitions in the pooled 4-byte-bucket zero-copy set, releasing each
//     partition's slabs immediately after counting while strictly honoring
//     MaxMemoryBytes and MaxScanDocs throughout both phases.
func (cp *CompiledPlan) tryExecColumnarGlobalStringCountDistinct(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	if len(cp.groupKeys) != 0 || len(cp.preProject) != 0 || len(cp.groupAggs) != 1 {
		return nil, false, nil
	}
	agg := cp.groupAggs[0]
	if agg.op != AggCountDistinct || agg.fastKind != aggFastField || agg.fastSlot < 0 || agg.fastSlot >= len(cp.columnarFields) {
		return nil, false, nil
	}

	var (
		fastFilter    []columnarFastPred
		hasFastFilter bool
		zonePreds     []collections.ColumnZonePredicate
		dictReqs      map[string]collections.ProjectedDictRequirement
	)
	if cp.filterExpr != nil {
		fastFilter, hasFastFilter = compileColumnarFastFilter(cp.filterExpr)
		if !hasFastFilter {
			return nil, false, nil
		}
		dictReqs = cp.computeGroupByDictRequirements(fastFilter, nil, false)
		zonePreds, dictReqs = stripLightDictZonePreds(cp.extractColumnarZonePredicates(), dictReqs, maxScan)
		bindColumnarFastPredsToZone(fastFilter, cp.columnarFields, zonePreds)
	}

	if workers < 1 {
		workers = 1
	}
	if maxMem > 0 && workers > 1 {
		// Each Phase-1 worker maintains up to 256 inline/dict-ref partition buffers
		// and duplicates distinct keys until Phase 2 merges them. Under tight
		// MaxMemoryBytes budgets, cap effective worker parallelism so redundant
		// per-worker staging buffers cannot spuriously OOM on low-cardinality inputs.
		const minMemPerGlobalDistinctWorker = 256 << 10
		maxWorkers := int(maxMem / minMemPerGlobalDistinctWorker)
		if maxWorkers < 1 {
			maxWorkers = 1
		}
		if workers > maxWorkers {
			workers = maxWorkers
		}
	}
	// Cap Phase-1 scatter concurrency (<= 48) so the Phase-1 scatter matrix
	// (phase1Workers * 256) stays L3/TLB-resident with 4x less memory and
	// 4x smaller Phase-2 fan-in on 192-core hosts, while Phase 2 still runs
	// across up to min(workers, nonEmptyParts) cores.
	phase1Workers := phase1ScatterWorkers(workers)
	colSlot := agg.fastSlot
	pressureWatermark := (maxMem * 3) / 4
	maxDictRefBudget := maxMem / 2
	phase2Headroom := int64(min(workers, globalStrDistinctPartCount))*256 + 256
	tinyBudget := maxMem > 0 && maxMem < 1<<20
	if tinyBudget {
		maxDictRefBudget = maxMem / 3
	}
	bypassCostModel := globalStrDistinctDictRefBypassCostModel.Load()
	useW16COpt := !globalStrDistinctW16COptForceDisable.Load()
	dictRefWorkingSetCap := globalStrDictRefMaxWorkingSet
	if maxMem > 0 && maxDictRefBudget < dictRefWorkingSetCap {
		dictRefWorkingSetCap = maxDictRefBudget
	}
	minSlabCap, maxSlabCap := chooseDictSlabBounds(phase1Workers, globalStrDistinctPartCount, maxMem)
	allowSharedHot := useW16COpt && !tinyBudget && (maxMem == 0 || maxMem >= 16<<20)

	var (
		scanCount           atomic.Int64
		curMem              atomic.Int64
		peakMem             atomic.Int64
		hasEmpty            atomic.Bool
		fallbackNeeded      atomic.Bool
		sharedHotClaimed    atomic.Bool
		sharedHotMem        atomic.Int64
		sharedHot           atomic.Pointer[globalStrSharedHotInline]
		sharedHotOwned      atomic.Pointer[globalStrSharedHotInline]
		dictRefMu           sync.Mutex
		dictRefBlocks       globalStrDictRefView
		dictRefByPtr        = make(map[*uint32]uint32, 32)
		dictRefCount        uint32
		dictRefMem          int64
		dictRefBackingBytes int64
		workerSeen          = make([][]uint8, phase1Workers)
		workerSeenBits      = make([][]uint64, phase1Workers)
		workerNewCodes      = make([][]uint32, phase1Workers)
		workerNewCodesMem   = make([]int64, phase1Workers)
		workerPartTrack     = make([]globalStrDistinctPartTracker, phase1Workers)
		workerRegSnap       = make([]globalStrDictRefView, phase1Workers)
		workerSelRows       [][]int
		workerPartLUTs      []columnarPartLUTCache
		workerParts         = make([]*globalStrDistinctWorkerParts, phase1Workers)
		workerCompSets      = make([]*globalStrDistinctPhase2Set, phase1Workers)
		workerRefCompSets   = make([]*globalStrDictRefSet, phase1Workers)
	)
	perWorkerPoolCap := int64(0)
	if maxMem > 0 {
		perWorkerPoolCap = max(maxMem/(int64(phase1Workers)*2), 1)
	}
	if hasFastFilter {
		workerSelRows = make([][]int, phase1Workers)
		workerPartLUTs = make([]columnarPartLUTCache, phase1Workers)
		for w := 0; w < phase1Workers; w++ {
			workerPartLUTs[w].setMemoryBudget(&curMem, maxMem)
		}
	}
	ensureWorkerParts := func(workerID int) *globalStrDistinctWorkerParts {
		if wp := workerParts[workerID]; wp != nil {
			return wp
		}
		if tinyBudget {
			wp := &globalStrDistinctWorkerParts{}
			workerParts[workerID] = wp
			return wp
		}
		wp := acquireGlobalStrDistinctWorkerPartsLazy(perWorkerPoolCap)
		if wp.cachedCapBytes > 0 {
			if !tryReserveAtomicMem(&curMem, &peakMem, wp.cachedCapBytes, maxMem) {
				releaseGlobalStrDistinctWorkerParts(wp, nil)
				wp = &globalStrDistinctWorkerParts{}
			}
		}
		workerParts[workerID] = wp
		return wp
	}

	registerDictRef := func(arena []byte, offsets []uint32) (uint32, globalStrDictRefView, bool) {
		dictRefMu.Lock()
		// Deduplicate identical cached dictionaries across workers so pinned
		// backing storage is charged at most once per unique dictionary.
		offPtr := &offsets[0]
		if existing, ok := dictRefByPtr[offPtr]; ok {
			snap := dictRefBlocks
			dictRefMu.Unlock()
			return existing, snap, true
		}
		if dictRefCount >= math.MaxInt32 {
			dictRefMu.Unlock()
			return 0, nil, false
		}

		slotInBlock := int(dictRefCount & globalStrDictRefBlockMask)
		needNewBlock := slotInBlock == 0
		var blockBytes int64
		if needNewBlock {
			blockBytes = dictRefBlockSizeBytes
		}
		needGrowOuter := needNewBlock && len(dictRefBlocks) == cap(dictRefBlocks)
		var newOuterCap int
		var outerBytes int64
		if needGrowOuter {
			newOuterCap = cap(dictRefBlocks) * 2
			if newOuterCap < 8 {
				newOuterCap = 8
			}
			// Charge the full new outer pointer slice (not only the delta) so
			// any superseded outer slice retained by a concurrent worker
			// snapshot during Phase 1 remains accounted until defer releases it.
			outerBytes = int64(newOuterCap) * dictRefPtrSizeBytes
		}
		rawBackingBytes := int64(len(arena)) + int64(len(offsets))*4
		if !bypassCostModel && dictRefBackingBytes+rawBackingBytes > dictRefWorkingSetCap {
			dictRefMu.Unlock()
			return 0, nil, false
		}
		var backingBytes int64
		if maxMem > 0 {
			backingBytes = rawBackingBytes
		}
		needTotal := backingBytes + blockBytes + outerBytes

		if maxMem > 0 {
			effectiveLimit := maxMem - phase2Headroom
			if effectiveLimit <= 0 || dictRefMem+needTotal > maxDictRefBudget {
				dictRefMu.Unlock()
				return 0, nil, false
			}
			if !tryReserveAtomicMem(&curMem, &peakMem, needTotal, effectiveLimit) {
				dictRefMu.Unlock()
				return 0, nil, false
			}
			dictRefMem += needTotal
		} else if needTotal > 0 {
			tryReserveAtomicMem(&curMem, &peakMem, needTotal, 0)
			dictRefMem += needTotal
		}
		dictRefBackingBytes += rawBackingBytes

		if needNewBlock {
			blk := new(globalStrDictRefBlock)
			if needGrowOuter {
				next := make(globalStrDictRefView, len(dictRefBlocks), newOuterCap)
				copy(next, dictRefBlocks)
				dictRefBlocks = next
			}
			dictRefBlocks = append(dictRefBlocks, blk)
		}
		blk := dictRefBlocks[dictRefCount>>globalStrDictRefBlockShift]
		blk[slotInBlock] = globalStrDictRefPart{arena: arena, offsets: offsets}
		dictRefCount++
		refID := dictRefCount // 1-based so refCode == 0 is always empty slot
		dictRefByPtr[offPtr] = refID
		snap := dictRefBlocks
		dictRefMu.Unlock()
		return refID, snap, true
	}

	releaseCompSet := func(w int) {
		if s := workerCompSets[w]; s != nil {
			if s.accounted > 0 {
				curMem.Add(-s.accounted)
				s.accounted = 0
			}
			releaseGlobalStrDistinctPhase2Set(s)
			workerCompSets[w] = nil
		}
	}

	releaseRefCompSet := func(w int) {
		if s := workerRefCompSets[w]; s != nil {
			if s.accounted > 0 {
				curMem.Add(-s.accounted)
				s.accounted = 0
			}
			releaseGlobalStrDictRefSet(s)
			workerRefCompSets[w] = nil
		}
	}

	defer func() {
		for w := range workerPartLUTs {
			workerPartLUTs[w].release()
		}
		for w := range workerCompSets {
			releaseCompSet(w)
		}
		for w := range workerRefCompSets {
			releaseRefCompSet(w)
		}
		for w := range workerSeen {
			if workerSeen[w] != nil {
				releaseUint8Slab(workerSeen[w])
				workerSeen[w] = nil
			}
		}
		for w := range workerSeenBits {
			if workerSeenBits[w] != nil {
				releaseGlobalStrSeenBitsSlab(workerSeenBits[w])
				workerSeenBits[w] = nil
			}
		}
		for w := range workerNewCodes {
			if workerNewCodesMem[w] > 0 {
				curMem.Add(-workerNewCodesMem[w])
				workerNewCodesMem[w] = 0
			}
			if workerNewCodes[w] != nil {
				releaseGlobalStrNewCodesSlab(workerNewCodes[w])
				workerNewCodes[w] = nil
			}
		}
		if hm := sharedHotMem.Swap(0); hm > 0 {
			curMem.Add(-hm)
		}
		sharedHot.Store(nil)
		if hd := sharedHotOwned.Swap(nil); hd != nil {
			releaseGlobalStrSharedHotInline(hd)
		}
		for w := range workerParts {
			releaseGlobalStrDistinctWorkerParts(workerParts[w], &curMem)
			workerParts[w] = nil
		}
		dictRefMu.Lock()
		if dictRefMem > 0 {
			curMem.Add(-dictRefMem)
			dictRefMem = 0
		}
		dictRefMu.Unlock()
	}()

	getCompSet := func(w int) *globalStrDistinctPhase2Set {
		if s := workerCompSets[w]; s != nil {
			return s
		}
		var capBudget int64
		if maxMem > 0 {
			capBudget = max(maxMem/int64(phase1Workers*4), 1)
		}
		s := acquireGlobalStrDistinctPhase2Set(capBudget)
		initB := s.approxBytes()
		if !tryReserveAtomicMem(&curMem, &peakMem, initB, maxMem) {
			if initB > 256 {
				releaseGlobalStrDistinctPhase2Set(s)
				s = newGlobalStrDistinctPhase2Set(64)
				initB = s.approxBytes()
				if !tryReserveAtomicMem(&curMem, &peakMem, initB, maxMem) {
					return nil
				}
			} else {
				return nil
			}
		}
		s.accounted = initB
		workerCompSets[w] = s
		return s
	}

	getRefCompSet := func(w int) *globalStrDictRefSet {
		if s := workerRefCompSets[w]; s != nil {
			return s
		}
		var capBudget int64
		if maxMem > 0 {
			capBudget = max(maxMem/int64(phase1Workers*4), 1)
		}
		s := acquireGlobalStrDictRefSet(capBudget)
		initB := s.approxBytes()
		if !tryReserveAtomicMem(&curMem, &peakMem, initB, maxMem) {
			if initB > 256 {
				releaseGlobalStrDictRefSet(s)
				s = newGlobalStrDictRefSet(16)
				initB = s.approxBytes()
				if !tryReserveAtomicMem(&curMem, &peakMem, initB, maxMem) {
					return nil
				}
			} else {
				return nil
			}
		}
		s.accounted = initB
		workerRefCompSets[w] = s
		return s
	}

	compactAllWorkerParts := func(workerID int, wp *globalStrDistinctWorkerParts, skipPart int) error {
		wp.syncPartCurAll()
		defer wp.refreshPartCurAll()
		reg := workerRegSnap[workerID]
		in := wp.globalStrDistinctInlineParts
		rf := wp.refs
		var compSet *globalStrDistinctPhase2Set
		compactInlineOne := func(pi int) error {
			opb := &in.parts[pi]
			if opb.count > opb.compactedCount {
				if (len(opb.chunks) > 0 || opb.count > 64) && compSet == nil {
					compSet = getCompSet(workerID)
				}
				_ = opb.compactInPlace(compSet, minSlabCap, maxSlabCap, maxMem, &curMem, &peakMem)
			}
			opb.shrinkToFit()
			nb := opb.approxBytes()
			if nb < opb.accounted {
				curMem.Add(nb - opb.accounted)
				opb.accounted = nb
			} else if nb > opb.accounted {
				if !tryReserveAtomicMem(&curMem, &peakMem, nb-opb.accounted, maxMem) {
					return ErrMemoryLimitExceeded
				}
				opb.accounted = nb
			}
			return nil
		}
		var refCompSet *globalStrDictRefSet
		compactRefOne := func(pi int) error {
			orb := &rf.refParts[pi]
			if orb.count > orb.compactedCount {
				if (len(orb.chunks) > 0 || orb.count > 64) && refCompSet == nil {
					refCompSet = getRefCompSet(workerID)
				}
				_ = orb.compactInPlace(refCompSet, reg, minSlabCap, maxSlabCap, maxMem, &curMem, &peakMem)
			}
			orb.shrinkToFit()
			nb := orb.approxBytes()
			if nb < orb.accounted {
				curMem.Add(nb - orb.accounted)
				orb.accounted = nb
			} else if nb > orb.accounted {
				if !tryReserveAtomicMem(&curMem, &peakMem, nb-orb.accounted, maxMem) {
					return ErrMemoryLimitExceeded
				}
				orb.accounted = nb
			}
			return nil
		}
		if in != nil {
			for pi := range in.parts {
				if pi == skipPart {
					continue
				}
				if err := compactInlineOne(pi); err != nil {
					releaseCompSet(workerID)
					return err
				}
			}
			releaseCompSet(workerID)
			compSet = nil
		}
		if rf != nil {
			for pi := range rf.refParts {
				if pi == skipPart {
					continue
				}
				if err := compactRefOne(pi); err != nil {
					releaseRefCompSet(workerID)
					return err
				}
			}
			releaseRefCompSet(workerID)
			refCompSet = nil
		}
		if skipPart >= 0 {
			if in != nil {
				if err := compactInlineOne(skipPart); err != nil {
					releaseCompSet(workerID)
					return err
				}
				releaseCompSet(workerID)
				compSet = nil
			}
			if rf != nil {
				if err := compactRefOne(skipPart); err != nil {
					releaseRefCompSet(workerID)
					return err
				}
				releaseRefCompSet(workerID)
				refCompSet = nil
			}
		}
		return nil
	}

	appendRefPartitionedSlow := func(workerID int, wp *globalStrDistinctWorkerParts, partIdx int, h, refCode uint64) error {
		rf := wp.ensureRefs()
		rb := &rf.refParts[partIdx]
		reg := workerRegSnap[workerID]
		tightBudget := maxMem > 0 && (tinyBudget || curMem.Load() >= pressureWatermark)
		uncompItems := rb.count - rb.compactedCount
		uncompBytes := uncompItems * globalStrDictRefRecSize
		if uncompItems >= max(globalStrDistinctCompactMin, rb.compactedCount) ||
			uncompBytes >= max(globalStrDistinctCompactB, rb.compactedCount*globalStrDictRefRecSize) ||
			(tightBudget && uncompItems > 0) {
			var compSet *globalStrDictRefSet
			if len(rb.chunks) > 0 || rb.count > 64 {
				compSet = getRefCompSet(workerID)
			}
			_ = rb.compactInPlace(compSet, reg, minSlabCap, maxSlabCap, maxMem, &curMem, &peakMem)
			if tightBudget {
				releaseRefCompSet(workerID)
			}
			if len(rb.buf)+globalStrDictRefRecSize <= cap(rb.buf) {
				rb.appendInline(h, refCode)
				return nil
			}
		}
		if tightBudget && rb.count <= 64 && rb.contains(h, refCode, reg) {
			return nil
		}

		var curVal int64
		if maxMem > 0 {
			curVal = curMem.Load()
		}
		wantCap := chooseNextDictSlabCap(len(rb.chunks), cap(rb.buf), globalStrDictRefRecSize, minSlabCap, maxSlabCap, maxMem, curVal)

		if maxMem > 0 {
			proj := rb.projectedBytesAfterAppend(globalStrDictRefRecSize, wantCap)
			if proj > rb.accounted && curVal+(proj-rb.accounted) > maxMem {
				if rb.count > rb.compactedCount {
					var compSet *globalStrDictRefSet
					if len(rb.chunks) > 0 || rb.count > 64 {
						compSet = getRefCompSet(workerID)
					}
					_ = rb.compactInPlace(compSet, reg, minSlabCap, maxSlabCap, maxMem, &curMem, &peakMem)
					releaseRefCompSet(workerID)
					if len(rb.buf)+globalStrDictRefRecSize <= cap(rb.buf) {
						rb.appendInline(h, refCode)
						return nil
					}
				}
				if rb.contains(h, refCode, reg) {
					return nil
				}
				if err := compactAllWorkerParts(workerID, wp, partIdx); err != nil {
					return err
				}
				if len(rb.buf)+globalStrDictRefRecSize <= cap(rb.buf) {
					rb.appendInline(h, refCode)
					return nil
				}
				curVal = curMem.Load()
				wantCap = chooseNextDictSlabCap(len(rb.chunks), cap(rb.buf), globalStrDictRefRecSize, minSlabCap, maxSlabCap, maxMem, curVal)
				proj = rb.projectedBytesAfterAppend(globalStrDictRefRecSize, wantCap)
				if proj > rb.accounted && curVal+(proj-rb.accounted) > maxMem {
					return ErrMemoryLimitExceeded
				}
			}
		}

		rb.appendChunked(h, refCode, wantCap)
		curBytes := rb.approxBytes()
		if curBytes > rb.accounted {
			delta := curBytes - rb.accounted
			if !tryReserveAtomicMem(&curMem, &peakMem, delta, maxMem) {
				if err := compactAllWorkerParts(workerID, wp, partIdx); err != nil {
					return err
				}
				return nil
			}
			rb.accounted = curBytes
		}
		return nil
	}

	inlineObs := globalStrDistinctInlineTestObserver.Load()
	appendPartitionedSlow := func(workerID int, wp *globalStrDistinctWorkerParts, partIdx int, h uint64, b []byte, recSize int) error {
		in := wp.ensureInline()
		pb := &in.parts[partIdx]
		tightBudget := maxMem > 0 && (tinyBudget || curMem.Load() >= pressureWatermark)
		uncompItems := pb.count - pb.compactedCount
		uncompBytes := pb.totalBytes - pb.compactedBytes
		if uncompItems >= max(globalStrDistinctCompactMin, pb.compactedCount) ||
			uncompBytes >= max(globalStrDistinctCompactB, pb.compactedBytes) ||
			(tightBudget && uncompItems > 0) {
			var compSet *globalStrDistinctPhase2Set
			if len(pb.chunks) > 0 || pb.count > 64 {
				compSet = getCompSet(workerID)
			}
			_ = pb.compactInPlace(compSet, minSlabCap, maxSlabCap, maxMem, &curMem, &peakMem)
			if tightBudget {
				releaseCompSet(workerID)
			}
			if len(pb.buf)+recSize <= cap(pb.buf) {
				pb.appendInline(h, b, recSize)
				return nil
			}
		}
		if tightBudget && pb.count <= 64 && pb.contains(h, b) {
			return nil
		}

		var curVal int64
		if maxMem > 0 {
			curVal = curMem.Load()
		}
		wantCap := chooseNextDictSlabCap(len(pb.chunks), cap(pb.buf), recSize, minSlabCap, maxSlabCap, maxMem, curVal)

		if maxMem > 0 {
			proj := pb.projectedBytesAfterAppend(recSize, wantCap)
			if proj > pb.accounted && curVal+(proj-pb.accounted) > maxMem {
				if pb.count > pb.compactedCount {
					var compSet *globalStrDistinctPhase2Set
					if len(pb.chunks) > 0 || pb.count > 64 {
						compSet = getCompSet(workerID)
					}
					_ = pb.compactInPlace(compSet, minSlabCap, maxSlabCap, maxMem, &curMem, &peakMem)
					releaseCompSet(workerID)
					if len(pb.buf)+recSize <= cap(pb.buf) {
						pb.appendInline(h, b, recSize)
						return nil
					}
				}
				if pb.contains(h, b) {
					return nil
				}
				if err := compactAllWorkerParts(workerID, wp, partIdx); err != nil {
					return err
				}
				if len(pb.buf)+recSize <= cap(pb.buf) {
					pb.appendInline(h, b, recSize)
					return nil
				}
				curVal = curMem.Load()
				wantCap = chooseNextDictSlabCap(len(pb.chunks), cap(pb.buf), recSize, minSlabCap, maxSlabCap, maxMem, curVal)
				proj = pb.projectedBytesAfterAppend(recSize, wantCap)
				if proj > pb.accounted && curVal+(proj-pb.accounted) > maxMem {
					return ErrMemoryLimitExceeded
				}
			}
		}

		if inlineObs != nil && cap(pb.buf) >= dictSlabTier2Size {
			inlineObs.slab64KSeals.Add(1)
		}
		pb.appendChunked(h, b, recSize, wantCap)
		curBytes := pb.approxBytes()
		if curBytes > pb.accounted {
			delta := curBytes - pb.accounted
			if !tryReserveAtomicMem(&curMem, &peakMem, delta, maxMem) {
				if err := compactAllWorkerParts(workerID, wp, partIdx); err != nil {
					return err
				}
				return nil
			}
			pb.accounted = curBytes
		}
		return nil
	}

	appendPartitionedWithHash := func(workerID int, wp *globalStrDistinctWorkerParts, h uint64, b []byte) error {
		if len(b) == 0 {
			hasEmpty.Store(true)
			return nil
		}
		if uint64(len(b)) > math.MaxUint32-12 {
			return ErrMemoryLimitExceeded
		}
		partIdx := int(h >> globalStrDistinctPartShift)
		in := wp.ensureInline()
		wp.syncPartCur(partIdx)
		pb := &in.parts[partIdx]
		recSize := 12 + len(b)
		if len(pb.buf)+recSize <= cap(pb.buf) {
			pb.appendInline(h, b, recSize)
			in.partCur[partIdx] = pb.buf
			return nil
		}
		err := appendPartitionedSlow(workerID, wp, partIdx, h, b, recSize)
		in.partCur[partIdx] = in.parts[partIdx].buf
		return err
	}

	appendPartitioned := func(workerID int, wp *globalStrDistinctWorkerParts, b []byte) error {
		if len(b) == 0 {
			hasEmpty.Store(true)
			return nil
		}
		if uint64(len(b)) > math.MaxUint32-12 {
			return ErrMemoryLimitExceeded
		}
		h := xxh3.Hash(b)
		partIdx := int(h >> globalStrDistinctPartShift)
		in := wp.ensureInline()
		wp.syncPartCur(partIdx)
		pb := &in.parts[partIdx]
		recSize := 12 + len(b)
		if len(pb.buf)+recSize <= cap(pb.buf) {
			pb.appendInline(h, b, recSize)
			in.partCur[partIdx] = pb.buf
			return nil
		}
		err := appendPartitionedSlow(workerID, wp, partIdx, h, b, recSize)
		in.partCur[partIdx] = in.parts[partIdx].buf
		return err
	}

	// Phase 1A: Zero-row-code dictionary-only fast path for completely
	// unfiltered COUNT(DISTINCT <non-nullable dict string>) on insert-only
	// non-RLS collections. Skips decompressing and scanning all row-level
	// DictCodes blocks completely, and on section-scoped mapped parts with a
	// layout contract avoids all row-code I/O and whole-part checksums.
	var (
		scanStats    collections.ColumnarBatchScanStats
		usedDictOnly bool
	)
	if cp.filterExpr == nil && maxScan <= 0 && !globalStrDistinctDictOnlyForceDisable.Load() {
		wantHooks := globalStrDistinctStatsHook.Load() != nil ||
			inlineObs != nil ||
			globalStrDistinctDropPreHashesHook.Load() != nil ||
			globalStrDistinctDictRefAllowPartHook.Load() != nil
		dictScanOpts := collections.ColumnStringDictScanOptions{
			Workers:                phase1Workers,
			PopulateDictHashes:     wantPopulateDictHashes(true),
			SkipHashesIfSinglePart: !wantHooks,
		}
		var (
			singlePartDone     atomic.Bool
			singlePartDistinct atomic.Int64
		)
		dictStats, dictErr := cp.col.ScanColumnStringDictionariesParallel(
			ctx,
			cp.columnarFields[colSlot],
			dictScanOpts,
			func(workerID int, part *collections.ColumnStringDictionaryPart) error {
				if workerID < 0 || workerID >= phase1Workers {
					return collections.ErrColumnQueryPlanUnsupported
				}
				scanCount.Add(int64(part.Rows))
				dictLen := part.DictLen
				if dictLen <= 0 {
					return nil
				}
				if part.PartCount == 1 && !wantHooks {
					singlePartDistinct.Store(int64(dictLen))
					singlePartDone.Store(true)
					return nil
				}

				wp := ensureWorkerParts(workerID)
				tr := &workerPartTrack[workerID]

				preHashes := part.DictHashes
				hasPreHashes := len(preHashes) >= dictLen
				if hasPreHashes {
					if hook := globalStrDistinctDropPreHashesHook.Load(); hook != nil {
						stub := collections.ProjectedColumnBatch{
							Generation: part.Generation,
							PartID:     part.PartID,
							PartIdx:    part.PartIdx,
							Rows:       part.Rows,
						}
						if (*hook)(&stub) {
							hasPreHashes = false
						}
					}
					if hasPreHashes {
						preHashes = preHashes[:dictLen]
					}
				}

				// Try zero-copy dict-ref pinning when backed by an immutable flat dict.
				canPinDictRef := part.DictImmutable &&
					len(part.DictOffsets) == dictLen+1 &&
					hasPreHashes &&
					!globalStrDistinctDictRefForceDisable.Load()
				if canPinDictRef {
					backingBytes := int64(len(part.DictArena)) + int64(len(part.DictOffsets))*4
					if !bypassCostModel && (int64(len(part.DictArena)) < int64(dictLen)*globalStrDictRefMinAvgLen || backingBytes > dictRefWorkingSetCap) {
						canPinDictRef = false
					}
					if canPinDictRef && maxMem > 0 && (maxMem < minDictRefMaxMemBytes || backingBytes > maxDictRefBudget) {
						canPinDictRef = false
					}
					if canPinDictRef {
						if hook := globalStrDistinctDictRefAllowPartHook.Load(); hook != nil {
							stub := collections.ProjectedColumnBatch{
								Generation: part.Generation,
								PartID:     part.PartID,
								PartIdx:    part.PartIdx,
								Rows:       part.Rows,
							}
							if !(*hook)(&stub) {
								canPinDictRef = false
							}
						}
					}
					if canPinDictRef {
						if refID, snap, ok := registerDictRef(part.DictArena, part.DictOffsets); ok {
							workerRegSnap[workerID] = snap
							refHi := uint64(refID) << 32
							dictOffsets := part.DictOffsets
							rf := wp.ensureRefs()
							for ci := 0; ci < dictLen; ci++ {
								if ci&1023 == 0 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
								h := preHashes[ci]
								if h == emptyStrXXH3Hash && dictOffsets[ci] == dictOffsets[ci+1] {
									hasEmpty.Store(true)
									continue
								}
								partIdx := int(h >> globalStrDistinctPartShift)
								rb := &rf.refParts[partIdx]
								refCode := refHi | uint64(ci)
								if len(rb.buf)+globalStrDictRefRecSize <= cap(rb.buf) {
									rb.appendInline(h, refCode)
									continue
								}
								if err := appendRefPartitionedSlow(workerID, wp, partIdx, h, refCode); err != nil {
									return err
								}
							}
							return nil
						}
					}
				}

				if len(part.DictOffsets) > 1 {
					dictArena := part.DictArena
					dictOffsets := part.DictOffsets
					if hasPreHashes {
						if useW16COpt {
							if inlineObs != nil {
								inlineObs.fastBatches.Add(1)
							}
							var hot *globalStrSharedHotInline
							if allowSharedHot && !tr.skipHot {
								hot = sharedHot.Load()
							}
							builder := tr.hotBuilder
							if allowSharedHot && hot == nil && builder == nil && !sharedHotClaimed.Load() {
								if sharedHotClaimed.CompareAndSwap(false, true) {
									if maxMem == 0 || tryReserveAtomicMem(&curMem, &peakMem, globalStrSharedHotInlineBytes, maxMem) {
										if maxMem == 0 {
											tryReserveAtomicMem(&curMem, &peakMem, globalStrSharedHotInlineBytes, 0)
										}
										builder = acquireGlobalStrSharedHotInline()
										sharedHotMem.Store(globalStrSharedHotInlineBytes)
										sharedHotOwned.Store(builder)
										tr.hotBuilder = builder
										tr.hotSeedParts = 0
									}
								}
							}
							in := wp.ensureInline()
							partCur := &in.partCur
							partRecs := &in.partRecs
							for ci := 0; ci < dictLen; ci++ {
								if ci&1023 == 0 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
								s0, s1 := dictOffsets[ci], dictOffsets[ci+1]
								blen := int(s1 - s0)
								if blen == 0 {
									hasEmpty.Store(true)
									continue
								}
								if uint64(blen) > math.MaxUint32-12 {
									return ErrMemoryLimitExceeded
								}
								b := dictArena[s0:s1]
								h := preHashes[ci]
								if blen <= globalStrHotInlineMaxLen {
									if hot != nil {
										tr.hotProbes++
										bk := &hot.buckets[h&globalStrHotInlineBucketMask]
										if bk.s0.hash == h && bk.s0.n == uint8(blen) {
											var eq bool
											if blen >= 16 {
												eq = binary.LittleEndian.Uint64(bk.s0.data[:8]) == binary.LittleEndian.Uint64(b[:8]) &&
													binary.LittleEndian.Uint64(bk.s0.data[8:16]) == binary.LittleEndian.Uint64(b[8:16]) &&
													binary.LittleEndian.Uint64(bk.s0.data[blen-8:blen]) == binary.LittleEndian.Uint64(b[blen-8:blen])
											} else if blen >= 8 {
												eq = binary.LittleEndian.Uint64(bk.s0.data[:8]) == binary.LittleEndian.Uint64(b[:8]) &&
													binary.LittleEndian.Uint64(bk.s0.data[blen-8:blen]) == binary.LittleEndian.Uint64(b[blen-8:blen])
											} else {
												eq = fastBytesEqualSameLen(bk.s0.data[:blen], b)
											}
											if eq {
												tr.hotHits++
												continue
											}
										}
										if bk.s1.hash == h && bk.s1.n == uint8(blen) {
											var eq bool
											if blen >= 16 {
												eq = binary.LittleEndian.Uint64(bk.s1.data[:8]) == binary.LittleEndian.Uint64(b[:8]) &&
													binary.LittleEndian.Uint64(bk.s1.data[8:16]) == binary.LittleEndian.Uint64(b[8:16]) &&
													binary.LittleEndian.Uint64(bk.s1.data[blen-8:blen]) == binary.LittleEndian.Uint64(b[blen-8:blen])
											} else if blen >= 8 {
												eq = binary.LittleEndian.Uint64(bk.s1.data[:8]) == binary.LittleEndian.Uint64(b[:8]) &&
													binary.LittleEndian.Uint64(bk.s1.data[blen-8:blen]) == binary.LittleEndian.Uint64(b[blen-8:blen])
											} else {
												eq = fastBytesEqualSameLen(bk.s1.data[:blen], b)
											}
											if eq {
												tr.hotHits++
												continue
											}
										}
										if tr.hotProbes == globalStrSharedHotProbeCheck && tr.hotHits*100 < globalStrSharedHotProbeCheck*10 {
											tr.skipHot = true
											hot = nil
										}
									} else if builder != nil {
										if builder.insertIfAbsent(h, b) {
											continue
										}
									}
								}
								partIdx := int(h >> globalStrDistinctPartShift)
								buf := partCur[partIdx]
								recSize := 12 + blen
								oldLen := len(buf)
								need := oldLen + recSize
								if need <= cap(buf) {
									buf = buf[:need]
									dst := buf[oldLen:need]
									_ = dst[recSize-1]
									binary.LittleEndian.PutUint64(dst[0:8], h)
									binary.LittleEndian.PutUint32(dst[8:12], uint32(blen))
									db := dst[12:]
									_ = db[blen-1]
									_ = b[blen-1]
									if blen >= 16 && blen <= 32 {
										binary.LittleEndian.PutUint64(db[0:8], binary.LittleEndian.Uint64(b[0:8]))
										binary.LittleEndian.PutUint64(db[8:16], binary.LittleEndian.Uint64(b[8:16]))
										binary.LittleEndian.PutUint64(db[blen-16:blen-8], binary.LittleEndian.Uint64(b[blen-16:blen-8]))
										binary.LittleEndian.PutUint64(db[blen-8:blen], binary.LittleEndian.Uint64(b[blen-8:blen]))
									} else if blen >= 8 && blen < 16 {
										binary.LittleEndian.PutUint64(db[0:8], binary.LittleEndian.Uint64(b[0:8]))
										binary.LittleEndian.PutUint64(db[blen-8:blen], binary.LittleEndian.Uint64(b[blen-8:blen]))
									} else if blen >= 4 && blen < 8 {
										binary.LittleEndian.PutUint32(db[0:4], binary.LittleEndian.Uint32(b[0:4]))
										binary.LittleEndian.PutUint32(db[blen-4:blen], binary.LittleEndian.Uint32(b[blen-4:blen]))
									} else if blen < 4 {
										db[0] = b[0]
										if blen > 1 {
											db[1] = b[1]
											if blen > 2 {
												db[2] = b[2]
											}
										}
									} else {
										copy(db, b)
									}
									partCur[partIdx] = buf
									partRecs[partIdx]++
									continue
								}
								wp.syncPartCur(partIdx)
								if err := appendPartitionedSlow(workerID, wp, partIdx, h, b, recSize); err != nil {
									return err
								}
								partCur[partIdx] = in.parts[partIdx].buf
							}
							// Publish sharedHot only AFTER all entries inserted into builder
							// during this part have been emitted into wp.
							if tr.hotBuilder != nil {
								tr.hotSeedParts++
								if tr.hotSeedParts >= globalStrHotInlineSeedParts {
									if tr.hotBuilder.count > 0 {
										sharedHot.Store(tr.hotBuilder)
									}
									tr.hotBuilder = nil
								}
							}
						} else {
							if inlineObs != nil {
								inlineObs.fallbackBatches.Add(1)
							}
							for ci := 0; ci < dictLen; ci++ {
								if ci&1023 == 0 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
								b := dictArena[dictOffsets[ci]:dictOffsets[ci+1]]
								if err := appendPartitionedWithHash(workerID, wp, preHashes[ci], b); err != nil {
									return err
								}
							}
						}
					} else {
						if inlineObs != nil {
							inlineObs.fallbackBatches.Add(1)
						}
						for ci := 0; ci < dictLen; ci++ {
							if ci&1023 == 0 {
								if err := ctx.Err(); err != nil {
									return err
								}
							}
							b := dictArena[dictOffsets[ci]:dictOffsets[ci+1]]
							if err := appendPartitioned(workerID, wp, b); err != nil {
								return err
							}
						}
					}
					return nil
				}
				if part.DictBytes != nil {
					dictBytes := part.DictBytes
					for ci := 0; ci < dictLen; ci++ {
						if ci&1023 == 0 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
						var err error
						if hasPreHashes {
							err = appendPartitionedWithHash(workerID, wp, preHashes[ci], dictBytes[ci])
						} else {
							err = appendPartitioned(workerID, wp, dictBytes[ci])
						}
						if err != nil {
							return err
						}
					}
					return nil
				}
				for ci := 0; ci < dictLen; ci++ {
					if ci&1023 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					var err error
					if hasPreHashes {
						err = appendPartitionedWithHash(workerID, wp, preHashes[ci], stringAsReadOnlyBytes(part.Dict[ci]))
					} else {
						err = appendPartitioned(workerID, wp, stringAsReadOnlyBytes(part.Dict[ci]))
					}
					if err != nil {
						return err
					}
				}
				return nil
			},
		)
		if dictErr == nil {
			scanStats = dictStats
			usedDictOnly = true
			if singlePartDone.Load() && scanStats.PartsTotal == 1 {
				total := singlePartDistinct.Load()
				stats.RowsExamined = scanCount.Load()
				stats.PrimaryDocsRead = 0
				stats.FullDocsMaterialized = 0
				recordColumnarScanStats(stats, scanStats)
				notifyColumnarPreFilterStatsHook(scanStats)
				stats.GroupsCreated = 1
				stats.MemoryBytesUsed = peakMem.Load()
				rows, err := cp.finalizeGroupedTuples(ctx, [][]Value{{Int64Value(total)}}, stats)
				return rows, true, err
			}
		} else if errors.Is(dictErr, collections.ErrColumnQueryPlanUnsupported) {
			// Cleanly discard any partial Phase-1 state (e.g. if a pre-evolution
			// part triggered fallback after another worker processed a part).
			for w := range workerCompSets {
				releaseCompSet(w)
			}
			for w := range workerRefCompSets {
				releaseRefCompSet(w)
			}
			if hm := sharedHotMem.Swap(0); hm > 0 {
				curMem.Add(-hm)
			}
			sharedHot.Store(nil)
			sharedHotClaimed.Store(false)
			if hd := sharedHotOwned.Swap(nil); hd != nil {
				releaseGlobalStrSharedHotInline(hd)
			}
			for w := range workerParts {
				if workerParts[w] != nil {
					workerParts[w].syncPartCurAll()
					releaseGlobalStrDistinctWorkerParts(workerParts[w], &curMem)
					workerParts[w] = nil
				}
			}
			dictRefMu.Lock()
			if dictRefMem > 0 {
				curMem.Add(-dictRefMem)
				dictRefMem = 0
			}
			dictRefBlocks = nil
			clear(dictRefByPtr)
			dictRefCount = 0
			dictRefBackingBytes = 0
			dictRefMu.Unlock()
			clear(workerPartTrack)
			clear(workerRegSnap)
			scanCount.Store(0)
			curMem.Store(0)
			peakMem.Store(0)
			hasEmpty.Store(false)
		} else {
			return nil, true, dictErr
		}
	}

	// Phase 1B: lock-free parallel zero-copy scan & 64-way chunked hash partitioning.
	if !usedDictOnly {
		var filterOnlyCols []bool
		if hasFastFilter && len(zonePreds) > 0 {
			nonFilterSlots := map[int]bool{colSlot: true}
			filterOnlyCols = computeColumnarFilterOnlyColumns(cp.col.MetaView(), cp.projectedFields, cp.columnarFields, fastFilter, zonePreds, cp.opts.NullSemantics, nonFilterSlots)
		}
		var preFilter *columnarPreFilterSpec
		if hasFastFilter {
			preFilter = buildColumnarPreFilterSpec(cp.columnarFields, cp.filterExpr, fastFilter, cp.opts.NullSemantics, phase1Workers, false)
			preFilter.setMemoryBudget(&curMem, maxMem)
			preFilter.setCollectSurvivors(true)
			defer preFilter.release()
		}
		scanOpts := collections.ColumnarBatchScanOptions{
			EnforceRLS:                    true,
			Workers:                       phase1Workers,
			ZonePredicates:                zonePreds,
			FilterOnlyColumns:             filterOnlyCols,
			SkipStringDictMaterialization: true,
			SkipDictBytesMaterialization:  true,
			PopulateDictHashes:            wantPopulateDictHashes(len(dictReqs) == 0),
			DictRequirements:              dictReqs,
			ZeroCopyGranules:              preFilter == nil,
			AcceptDictCodesU32:            wantAcceptDictCodesU32(),
		}
		if preFilter != nil {
			scanOpts.PreFilterColumns = preFilter.preFilterColumns()
			scanOpts.PreFilterGranule = preFilter.makePreFilterGranuleFn(ctx, &scanCount, maxScan, nil)
		}
		var err error
		scanStats, err = cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, scanOpts, func(workerID int, batch *collections.ProjectedColumnBatch) error {
			if fallbackNeeded.Load() {
				return collections.ErrColumnQueryPlanUnsupported
			}
			if workerID < 0 || workerID >= phase1Workers {
				fallbackNeeded.Store(true)
				return collections.ErrColumnQueryPlanUnsupported
			}
			if colSlot >= len(batch.Columns) || batch.Columns[colSlot].Kind != collections.ProjectedColumnString {
				fallbackNeeded.Store(true)
				return collections.ErrColumnQueryPlanUnsupported
			}
			col := &batch.Columns[colSlot]
			vis := batch.Visible
			if preFilter == nil {
				visCount := columnarBatchVisibleRows(batch)
				if n := scanCount.Add(visCount); maxScan > 0 && n > maxScan {
					return ErrScanLimitExceeded
				}
			}
			if batch.Rows == 0 {
				return nil
			}

			var matched []int
			filtered := false
			if hasFastFilter && !allColumnarFastPredsAlwaysTrue(batch, fastFilter, cp.opts.NullSemantics) {
				if preMatched, preOK := preFilter.consumePreFilteredRows(workerID, batch); preOK {
					if len(preMatched) == 0 {
						return nil
					}
					matched = preMatched
					filtered = true
				} else {
					selIn := workerSelRows[workerID][:0]
					if luts, order, cached := preFilter.consumeCachedActiveLUTs(workerID, batch); cached {
						matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, luts, order, selIn)
						workerSelRows[workerID] = matched[:0]
						if len(matched) == 0 {
							return nil
						}
						filtered = true
					} else {
						luts, order, allTrue, impossible, ok := workerPartLUTs[workerID].evalActiveLUTs(batch, fastFilter, cp.opts.NullSemantics)
						if budgetErr := workerPartLUTs[workerID].takeBudgetErr(); budgetErr != nil {
							return budgetErr
						}
						if !ok {
							fallbackNeeded.Store(true)
							return collections.ErrColumnQueryPlanUnsupported
						}
						if impossible {
							return nil
						}
						if !allTrue && len(order) > 0 {
							matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, luts, order, selIn)
							workerSelRows[workerID] = matched[:0]
							if len(matched) == 0 {
								return nil
							}
							filtered = true
						}
					}
				}
			}

			nullable := col.Valid != nil || col.Missing != nil

			// Primary fast path: dictionary-encoded string column with cross-granule
			// per-part seen persistence so each dict code is hashed/scattered once per part.
			if isDictStringColumn(col, batch.Rows) {
				dictLen := dictColumnLen(col)
				if dictLen == 0 {
					return nil
				}
				if maxMem > 0 && int64(dictLen) > maxMem/2 {
					fallbackNeeded.Store(true)
					return collections.ErrColumnQueryPlanUnsupported
				}
				// Ensure workerNewCodes[workerID] has capacity >= dictLen (so append
				// inside the granule loop can never grow uncharged) and charge its
				// exact backing capacity against curMem/peakMem; fall back to the
				// zero-extra-memory 2-state seen scan whenever budget is tight.
				useNewCodes := false
				if !tinyBudget {
					maxScratchBytes := int64(0)
					if maxMem > 0 {
						maxScratchBytes = maxMem / int64(phase1Workers*4)
					}
					if cap(workerNewCodes[workerID]) >= dictLen && (maxMem <= 0 || workerNewCodesMem[workerID] == int64(cap(workerNewCodes[workerID]))*4) {
						useNewCodes = true
					} else if maxMem <= 0 || int64(dictLen)*4 <= maxScratchBytes {
						if workerNewCodes[workerID] != nil {
							releaseGlobalStrNewCodesSlab(workerNewCodes[workerID])
							workerNewCodes[workerID] = nil
							if workerNewCodesMem[workerID] > 0 {
								curMem.Add(-workerNewCodesMem[workerID])
								workerNewCodesMem[workerID] = 0
							}
						}
						if cand := acquireGlobalStrNewCodesSlab(dictLen, maxScratchBytes); cand != nil {
							needBytes := int64(cap(cand)) * 4
							if tryReserveAtomicMem(&curMem, &peakMem, needBytes, maxMem) {
								workerNewCodes[workerID] = cand
								workerNewCodesMem[workerID] = needBytes
								useNewCodes = true
							} else {
								releaseGlobalStrNewCodesSlab(cand)
							}
						}
					}
				}

				wantUseBits := useW16COpt && useNewCodes
				tr := &workerPartTrack[workerID]
				sameDictPart := tr.hasLast &&
					tr.useBits == wantUseBits &&
					(batch.Generation != 0 || batch.PartID != 0) &&
					tr.gen == batch.Generation &&
					tr.partID == batch.PartID &&
					tr.partIdx == batch.PartIdx &&
					tr.dictLen == dictLen
				if !sameDictPart {
					if wantUseBits {
						words := (dictLen + 63) >> 6
						if cap(workerSeenBits[workerID]) < words {
							if workerSeenBits[workerID] != nil {
								releaseGlobalStrSeenBitsSlab(workerSeenBits[workerID])
							}
							workerSeenBits[workerID] = acquireGlobalStrSeenBitsSlab(words)
						} else {
							workerSeenBits[workerID] = workerSeenBits[workerID][:words]
							clear(workerSeenBits[workerID])
						}
					} else {
						if cap(workerSeen[workerID]) < dictLen {
							if workerSeen[workerID] != nil {
								releaseUint8Slab(workerSeen[workerID])
							}
							workerSeen[workerID] = acquireUint8Slab(dictLen)
						} else {
							workerSeen[workerID] = workerSeen[workerID][:dictLen]
							clear(workerSeen[workerID])
						}
					}
					if tr.hotBuilder != nil {
						tr.hotSeedParts++
						if tr.hotSeedParts >= globalStrHotInlineSeedParts {
							if tr.hotBuilder.count > 0 {
								sharedHot.Store(tr.hotBuilder)
							}
							tr.hotBuilder = nil
						}
					}
					tr.hasLast = true
					tr.useBits = wantUseBits
					tr.seenTotal = 0
					tr.gen = batch.Generation
					tr.partID = batch.PartID
					tr.partIdx = batch.PartIdx
					tr.dictLen = dictLen
					tr.dictRefDone = false
					tr.hasDictRef = false
					tr.dictRefID = 0
					tr.dictOffPtr = nil
				}
				pinDictRef := func() (uint32, bool) {
					if !col.DictImmutable || len(col.DictOffsets) != dictLen+1 || len(col.DictHashes) < dictLen || globalStrDistinctDictRefForceDisable.Load() {
						return 0, false
					}
					offPtr := &col.DictOffsets[0]
					if tr.dictRefDone && tr.dictOffPtr == offPtr {
						return tr.dictRefID, tr.hasDictRef
					}
					backingBytes := int64(len(col.DictArena)) + int64(len(col.DictOffsets))*4
					if !bypassCostModel {
						if int64(len(col.DictArena)) < int64(dictLen)*globalStrDictRefMinAvgLen || backingBytes > dictRefWorkingSetCap {
							tr.dictRefDone = true
							tr.hasDictRef = false
							tr.dictOffPtr = offPtr
							return 0, false
						}
					}
					if maxMem > 0 && (maxMem < minDictRefMaxMemBytes || backingBytes > maxDictRefBudget) {
						tr.dictRefDone = true
						tr.hasDictRef = false
						tr.dictOffPtr = offPtr
						return 0, false
					}
					if hook := globalStrDistinctDictRefAllowPartHook.Load(); hook != nil && !(*hook)(batch) {
						tr.dictRefDone = true
						tr.hasDictRef = false
						tr.dictOffPtr = offPtr
						return 0, false
					}
					id, snap, ok := registerDictRef(col.DictArena, col.DictOffsets)
					tr.dictRefDone = true
					tr.dictOffPtr = offPtr
					if !ok {
						tr.hasDictRef = false
						tr.dictRefID = 0
						return 0, false
					}
					tr.hasDictRef = true
					tr.dictRefID = id
					workerRegSnap[workerID] = snap
					return id, true
				}

				if useNewCodes {
					if useW16COpt && tr.seenTotal >= dictLen && dictLen > 0 {
						return nil
					}
					newCodes := workerNewCodes[workerID][:0]
					if wantUseBits {
						seenBits := workerSeenBits[workerID]
						if codesU32 := col.DictCodesU32; len(codesU32) == batch.Rows {
							newCodes = collectGlobalStrDistinctNewCodesBitsU32(codesU32, col, batch.Rows, vis, nullable, filtered, matched, seenBits, dictLen, newCodes)
						} else {
							newCodes = collectGlobalStrDistinctNewCodesBits(col.DictCodes, col, batch.Rows, vis, nullable, filtered, matched, seenBits, dictLen, newCodes)
						}
					} else {
						seen := workerSeen[workerID][:dictLen]
						if codesU32 := col.DictCodesU32; len(codesU32) == batch.Rows {
							newCodes = collectGlobalStrDistinctNewCodes(codesU32, col, batch.Rows, vis, nullable, filtered, matched, seen, newCodes)
						} else {
							newCodes = collectGlobalStrDistinctNewCodes(col.DictCodes, col, batch.Rows, vis, nullable, filtered, matched, seen, newCodes)
						}
					}
					workerNewCodes[workerID] = newCodes[:0]
					if len(newCodes) == 0 {
						return nil
					}
					wp := ensureWorkerParts(workerID)
					tr.seenTotal += len(newCodes)
					preHashes := col.DictHashes
					hasPreHashes := len(preHashes) >= dictLen
					if hasPreHashes {
						if hook := globalStrDistinctDropPreHashesHook.Load(); hook != nil && (*hook)(batch) {
							hasPreHashes = false
						} else {
							preHashes = preHashes[:dictLen]
						}
					}
					if refID, ok := pinDictRef(); ok {
						refHi := uint64(refID) << 32
						dictOffsets := col.DictOffsets
						rf := wp.ensureRefs()
						for i, ci := range newCodes {
							if i&1023 == 0 {
								if err := ctx.Err(); err != nil {
									return err
								}
							}
							h := preHashes[ci]
							if h == emptyStrXXH3Hash && dictOffsets[ci] == dictOffsets[ci+1] {
								hasEmpty.Store(true)
								continue
							}
							partIdx := int(h >> globalStrDistinctPartShift)
							rb := &rf.refParts[partIdx]
							refCode := refHi | uint64(ci)
							if len(rb.buf)+globalStrDictRefRecSize <= cap(rb.buf) {
								rb.appendInline(h, refCode)
								continue
							}
							if err := appendRefPartitionedSlow(workerID, wp, partIdx, h, refCode); err != nil {
								return err
							}
						}
						return nil
					}
					if len(col.DictOffsets) > 1 {
						dictArena := col.DictArena
						dictOffsets := col.DictOffsets
						if hasPreHashes {
							if useW16COpt {
								if inlineObs != nil {
									inlineObs.fastBatches.Add(1)
								}
								var hot *globalStrSharedHotInline
								if allowSharedHot && !tr.skipHot {
									hot = sharedHot.Load()
								}
								builder := tr.hotBuilder
								if allowSharedHot && hot == nil && builder == nil && !sharedHotClaimed.Load() {
									if sharedHotClaimed.CompareAndSwap(false, true) {
										if maxMem == 0 || tryReserveAtomicMem(&curMem, &peakMem, globalStrSharedHotInlineBytes, maxMem) {
											if maxMem == 0 {
												tryReserveAtomicMem(&curMem, &peakMem, globalStrSharedHotInlineBytes, 0)
											}
											builder = acquireGlobalStrSharedHotInline()
											sharedHotMem.Store(globalStrSharedHotInlineBytes)
											sharedHotOwned.Store(builder)
											tr.hotBuilder = builder
											tr.hotSeedParts = 0
										}
									}
								}
								in := wp.ensureInline()
								partCur := &in.partCur
								partRecs := &in.partRecs
								for i, ci := range newCodes {
									if i&1023 == 0 {
										if err := ctx.Err(); err != nil {
											return err
										}
									}
									s0, s1 := dictOffsets[ci], dictOffsets[ci+1]
									blen := int(s1 - s0)
									if blen == 0 {
										hasEmpty.Store(true)
										continue
									}
									if uint64(blen) > math.MaxUint32-12 {
										return ErrMemoryLimitExceeded
									}
									b := dictArena[s0:s1]
									h := preHashes[ci]
									if blen <= globalStrHotInlineMaxLen {
										if hot != nil {
											tr.hotProbes++
											bk := &hot.buckets[h&globalStrHotInlineBucketMask]
											if bk.s0.hash == h && bk.s0.n == uint8(blen) {
												var eq bool
												if blen >= 16 {
													eq = binary.LittleEndian.Uint64(bk.s0.data[:8]) == binary.LittleEndian.Uint64(b[:8]) &&
														binary.LittleEndian.Uint64(bk.s0.data[8:16]) == binary.LittleEndian.Uint64(b[8:16]) &&
														binary.LittleEndian.Uint64(bk.s0.data[blen-8:blen]) == binary.LittleEndian.Uint64(b[blen-8:blen])
												} else if blen >= 8 {
													eq = binary.LittleEndian.Uint64(bk.s0.data[:8]) == binary.LittleEndian.Uint64(b[:8]) &&
														binary.LittleEndian.Uint64(bk.s0.data[blen-8:blen]) == binary.LittleEndian.Uint64(b[blen-8:blen])
												} else {
													eq = fastBytesEqualSameLen(bk.s0.data[:blen], b)
												}
												if eq {
													tr.hotHits++
													continue
												}
											}
											if bk.s1.hash == h && bk.s1.n == uint8(blen) {
												var eq bool
												if blen >= 16 {
													eq = binary.LittleEndian.Uint64(bk.s1.data[:8]) == binary.LittleEndian.Uint64(b[:8]) &&
														binary.LittleEndian.Uint64(bk.s1.data[8:16]) == binary.LittleEndian.Uint64(b[8:16]) &&
														binary.LittleEndian.Uint64(bk.s1.data[blen-8:blen]) == binary.LittleEndian.Uint64(b[blen-8:blen])
												} else if blen >= 8 {
													eq = binary.LittleEndian.Uint64(bk.s1.data[:8]) == binary.LittleEndian.Uint64(b[:8]) &&
														binary.LittleEndian.Uint64(bk.s1.data[blen-8:blen]) == binary.LittleEndian.Uint64(b[blen-8:blen])
												} else {
													eq = fastBytesEqualSameLen(bk.s1.data[:blen], b)
												}
												if eq {
													tr.hotHits++
													continue
												}
											}
											if tr.hotProbes == globalStrSharedHotProbeCheck && tr.hotHits*100 < globalStrSharedHotProbeCheck*10 {
												tr.skipHot = true
												hot = nil
											}
										} else if builder != nil {
											if builder.insertIfAbsent(h, b) {
												// Already emitted in an earlier seed part by this builder!
												continue
											}
										}
									}
									partIdx := int(h >> globalStrDistinctPartShift)
									buf := partCur[partIdx]
									recSize := 12 + blen
									oldLen := len(buf)
									need := oldLen + recSize
									if need <= cap(buf) {
										buf = buf[:need]
										dst := buf[oldLen:need]
										_ = dst[recSize-1]
										binary.LittleEndian.PutUint64(dst[0:8], h)
										binary.LittleEndian.PutUint32(dst[8:12], uint32(blen))
										db := dst[12:]
										_ = db[blen-1]
										_ = b[blen-1]
										if blen >= 16 && blen <= 32 {
											binary.LittleEndian.PutUint64(db[0:8], binary.LittleEndian.Uint64(b[0:8]))
											binary.LittleEndian.PutUint64(db[8:16], binary.LittleEndian.Uint64(b[8:16]))
											binary.LittleEndian.PutUint64(db[blen-16:blen-8], binary.LittleEndian.Uint64(b[blen-16:blen-8]))
											binary.LittleEndian.PutUint64(db[blen-8:blen], binary.LittleEndian.Uint64(b[blen-8:blen]))
										} else if blen >= 8 && blen < 16 {
											binary.LittleEndian.PutUint64(db[0:8], binary.LittleEndian.Uint64(b[0:8]))
											binary.LittleEndian.PutUint64(db[blen-8:blen], binary.LittleEndian.Uint64(b[blen-8:blen]))
										} else if blen >= 4 && blen < 8 {
											binary.LittleEndian.PutUint32(db[0:4], binary.LittleEndian.Uint32(b[0:4]))
											binary.LittleEndian.PutUint32(db[blen-4:blen], binary.LittleEndian.Uint32(b[blen-4:blen]))
										} else if blen < 4 {
											db[0] = b[0]
											if blen > 1 {
												db[1] = b[1]
												if blen > 2 {
													db[2] = b[2]
												}
											}
										} else {
											copy(db, b)
										}
										partCur[partIdx] = buf
										partRecs[partIdx]++
										continue
									}
									wp.syncPartCur(partIdx)
									if err := appendPartitionedSlow(workerID, wp, partIdx, h, b, recSize); err != nil {
										return err
									}
									partCur[partIdx] = in.parts[partIdx].buf
								}
							} else {
								if inlineObs != nil {
									inlineObs.fallbackBatches.Add(1)
								}
								for i, ci := range newCodes {
									if i&1023 == 0 {
										if err := ctx.Err(); err != nil {
											return err
										}
									}
									b := dictArena[dictOffsets[ci]:dictOffsets[ci+1]]
									if err := appendPartitionedWithHash(workerID, wp, preHashes[ci], b); err != nil {
										return err
									}
								}
							}
						} else {
							if inlineObs != nil {
								inlineObs.fallbackBatches.Add(1)
							}
							for i, ci := range newCodes {
								if i&1023 == 0 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
								b := dictArena[dictOffsets[ci]:dictOffsets[ci+1]]
								if err := appendPartitioned(workerID, wp, b); err != nil {
									return err
								}
							}
						}
						return nil
					}
					if col.DictBytes != nil {
						dictBytes := col.DictBytes
						for i, ci := range newCodes {
							if i&1023 == 0 {
								if err := ctx.Err(); err != nil {
									return err
								}
							}
							var err error
							if hasPreHashes {
								err = appendPartitionedWithHash(workerID, wp, preHashes[ci], dictBytes[ci])
							} else {
								err = appendPartitioned(workerID, wp, dictBytes[ci])
							}
							if err != nil {
								return err
							}
						}
						return nil
					}
					for i, ci := range newCodes {
						if i&1023 == 0 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
						var err error
						if hasPreHashes {
							err = appendPartitionedWithHash(workerID, wp, preHashes[ci], stringAsReadOnlyBytes(col.Dict[ci]))
						} else {
							err = appendPartitioned(workerID, wp, stringAsReadOnlyBytes(col.Dict[ci]))
						}
						if err != nil {
							return err
						}
					}
					return nil
				}

				// Tight-memory 2-state seen scan (0=unseen, 1=newly seen in granule, 2=already emitted).
				seen := workerSeen[workerID][:dictLen]
				var anyNew bool
				if codesU32 := col.DictCodesU32; len(codesU32) == batch.Rows {
					anyNew = markGlobalStrDistinctSeen2State(codesU32, col, batch.Rows, vis, nullable, filtered, matched, seen)
				} else {
					anyNew = markGlobalStrDistinctSeen2State(col.DictCodes, col, batch.Rows, vis, nullable, filtered, matched, seen)
				}
				if !anyNew {
					return nil
				}
				wp := ensureWorkerParts(workerID)

				preHashes := col.DictHashes
				hasPreHashes := len(preHashes) >= dictLen
				if hasPreHashes {
					preHashes = preHashes[:dictLen]
				}
				if refID, ok := pinDictRef(); ok {
					refHi := uint64(refID) << 32
					dictOffsets := col.DictOffsets
					rf := wp.ensureRefs()
					for ci, flag := range seen {
						if flag != 1 {
							continue
						}
						seen[ci] = 2
						if ci&1023 == 0 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
						h := preHashes[ci]
						if h == emptyStrXXH3Hash && dictOffsets[ci] == dictOffsets[ci+1] {
							hasEmpty.Store(true)
							continue
						}
						partIdx := int(h >> globalStrDistinctPartShift)
						rb := &rf.refParts[partIdx]
						refCode := refHi | uint64(ci)
						if len(rb.buf)+globalStrDictRefRecSize <= cap(rb.buf) {
							rb.appendInline(h, refCode)
							continue
						}
						if err := appendRefPartitionedSlow(workerID, wp, partIdx, h, refCode); err != nil {
							return err
						}
					}
					return nil
				}
				if len(col.DictOffsets) > 1 {
					dictArena := col.DictArena
					dictOffsets := col.DictOffsets
					for ci, flag := range seen {
						if flag != 1 {
							continue
						}
						seen[ci] = 2
						if ci&1023 == 0 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
						var err error
						if hasPreHashes {
							err = appendPartitionedWithHash(workerID, wp, preHashes[ci], dictArena[dictOffsets[ci]:dictOffsets[ci+1]])
						} else {
							err = appendPartitioned(workerID, wp, dictArena[dictOffsets[ci]:dictOffsets[ci+1]])
						}
						if err != nil {
							return err
						}
					}
					return nil
				}
				if col.DictBytes != nil {
					dictBytes := col.DictBytes
					for ci, flag := range seen {
						if flag != 1 {
							continue
						}
						seen[ci] = 2
						if ci&1023 == 0 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
						var err error
						if hasPreHashes {
							err = appendPartitionedWithHash(workerID, wp, preHashes[ci], dictBytes[ci])
						} else {
							err = appendPartitioned(workerID, wp, dictBytes[ci])
						}
						if err != nil {
							return err
						}
					}
					return nil
				}
				for ci, flag := range seen {
					if flag != 1 {
						continue
					}
					seen[ci] = 2
					if ci&1023 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					var err error
					if hasPreHashes {
						err = appendPartitionedWithHash(workerID, wp, preHashes[ci], stringAsReadOnlyBytes(col.Dict[ci]))
					} else {
						err = appendPartitioned(workerID, wp, stringAsReadOnlyBytes(col.Dict[ci]))
					}
					if err != nil {
						return err
					}
				}
				return nil
			}

			// Plain (non-dictionary) ProjectedColumnString path.
			if len(col.Strings) != batch.Rows {
				fallbackNeeded.Store(true)
				return collections.ErrColumnQueryPlanUnsupported
			}
			var wp *globalStrDistinctWorkerParts
			var lastStr string
			var hasLast bool
			addPlainRow := func(r int) error {
				if nullable && columnarRowIsNullOrMissing(col, r) {
					return nil
				}
				v := col.Strings[r]
				if len(v) == 0 {
					hasEmpty.Store(true)
					return nil
				}
				if hasLast && v == lastStr {
					return nil
				}
				lastStr = v
				hasLast = true
				if wp == nil {
					wp = ensureWorkerParts(workerID)
				}
				return appendPartitioned(workerID, wp, stringAsReadOnlyBytes(v))
			}
			if filtered {
				for i, r := range matched {
					if i&4095 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					if err := addPlainRow(r); err != nil {
						return err
					}
				}
			} else {
				for r := 0; r < batch.Rows; r++ {
					if r&4095 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					if vis != nil && !vis[r] {
						continue
					}
					if err := addPlainRow(r); err != nil {
						return err
					}
				}
			}
			return nil
		})
		preFilter.release()
		for w := range workerPartLUTs {
			workerPartLUTs[w].release()
		}
		if err != nil {
			if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) || fallbackNeeded.Load() {
				return nil, false, nil
			}
			return nil, true, err
		}
	}

	// Release Phase-1 scratch and compaction tables before Phase 2 starts.
	for w := range workerSeenBits {
		if workerSeenBits[w] != nil {
			releaseGlobalStrSeenBitsSlab(workerSeenBits[w])
			workerSeenBits[w] = nil
		}
	}
	for w := range workerNewCodes {
		if workerNewCodesMem[w] > 0 {
			curMem.Add(-workerNewCodesMem[w])
			workerNewCodesMem[w] = 0
		}
		if workerNewCodes[w] != nil {
			releaseGlobalStrNewCodesSlab(workerNewCodes[w])
			workerNewCodes[w] = nil
		}
	}
	if hm := sharedHotMem.Swap(0); hm > 0 {
		curMem.Add(-hm)
	}
	sharedHot.Store(nil)
	if hd := sharedHotOwned.Swap(nil); hd != nil {
		releaseGlobalStrSharedHotInline(hd)
	}
	for w := 0; w < phase1Workers; w++ {
		if workerParts[w] != nil {
			workerParts[w].syncPartCurAll()
		}
	}
	for w := range workerCompSets {
		releaseCompSet(w)
	}
	for w := range workerRefCompSets {
		releaseRefCompSet(w)
	}
	if maxMem > 0 && (tinyBudget || curMem.Load() > pressureWatermark) {
		for w := 0; w < phase1Workers; w++ {
			if workerParts[w] != nil {
				_ = compactAllWorkerParts(w, workerParts[w], -1)
			}
		}
	}

	// Collect active Phase-1 workers so Phase 2 scans only workers that
	// actually emitted at least one non-empty string.
	var activeWPStack [phase1ScatterMaxWorkers]*globalStrDistinctWorkerParts
	activeWP := activeWPStack[:0]
	for w := 0; w < phase1Workers; w++ {
		if wp := workerParts[w]; wp != nil && (wp.globalStrDistinctInlineParts != nil || wp.refs != nil) {
			activeWP = append(activeWP, wp)
		}
	}

	// Identify non-empty partitions and schedule largest-first to avoid stragglers.
	var nonEmptyParts [globalStrDistinctPartCount]int
	var partInlineCounts [globalStrDistinctPartCount]int
	var partRefCounts [globalStrDistinctPartCount]int
	var partByteSizes [globalStrDistinctPartCount]int
	var execStats globalStrDistinctExecStats
	execStats.dictRefParts = int64(dictRefCount)
	execStats.dictRefMemBytes = dictRefMem
	execStats.dictRefBackingBytes = dictRefBackingBytes
	nonEmptyCount := 0
	for p := 0; p < globalStrDistinctPartCount; p++ {
		inCnt, refCnt, bs := 0, 0, 0
		for _, wp := range activeWP {
			if wp.globalStrDistinctInlineParts != nil {
				pb := &wp.globalStrDistinctInlineParts.parts[p]
				inCnt += pb.count
				bs += pb.totalBytes
			}
			if wp.refs != nil {
				rb := &wp.refs.refParts[p]
				refCnt += rb.count
				bs += rb.count * globalStrDictRefRecSize
			}
		}
		if inCnt+refCnt > 0 {
			nonEmptyParts[nonEmptyCount] = p
			partInlineCounts[p] = inCnt
			partRefCounts[p] = refCnt
			partByteSizes[p] = bs
			nonEmptyCount++
			execStats.inlineRecs += int64(inCnt)
			execStats.dictRefRecs += int64(refCnt)
			if inCnt == 0 {
				execStats.pureDictRefPart++
			} else if refCnt == 0 {
				execStats.pureInlinePart++
			} else {
				execStats.mixedPart++
			}
		}
	}
	for i := 1; i < nonEmptyCount; i++ {
		p := nonEmptyParts[i]
		bs := partByteSizes[p]
		j := i - 1
		for j >= 0 && partByteSizes[nonEmptyParts[j]] < bs {
			nonEmptyParts[j+1] = nonEmptyParts[j]
			j--
		}
		nonEmptyParts[j+1] = p
	}

	// Phase 2: lock-free parallel per-partition zero-copy deduplication.
	var (
		totalDistinct atomic.Int64
		nextIdx       atomic.Int64
		cancelPhase2  atomic.Bool
		phase2ErrOnce sync.Once
		phase2Err     error
	)
	setPhase2Err := func(e error) {
		if e != nil {
			phase2ErrOnce.Do(func() {
				phase2Err = e
				cancelPhase2.Store(true)
			})
		}
	}

	phase2Workers := workers
	if nonEmptyCount < phase2Workers {
		phase2Workers = nonEmptyCount
	}
	setPoolMaxBudget := int64(0)
	if maxMem > 0 && phase2Workers > 0 {
		rem := maxMem - curMem.Load()
		if rem > 0 {
			setPoolMaxBudget = max(rem/int64(phase2Workers*2), 1)
		} else {
			setPoolMaxBudget = 1
		}
	}

	runPhase2Worker := func() {
		var (
			set        *globalStrDistinctPhase2Set
			refSet     *globalStrDictRefSet
			localTotal int64
		)
		releaseWorkerSet := func() {
			if set != nil {
				if set.accounted > 0 {
					curMem.Add(-set.accounted)
					set.accounted = 0
				}
				releaseGlobalStrDistinctPhase2Set(set)
				set = nil
			}
		}
		releaseWorkerRefSet := func() {
			if refSet != nil {
				if refSet.accounted > 0 {
					curMem.Add(-refSet.accounted)
					refSet.accounted = 0
				}
				releaseGlobalStrDictRefSet(refSet)
				refSet = nil
			}
		}
		defer func() {
			if localTotal > 0 {
				totalDistinct.Add(localTotal)
			}
			releaseWorkerSet()
			releaseWorkerRefSet()
		}()

		for {
			if cancelPhase2.Load() {
				return
			}
			idx := int(nextIdx.Add(1) - 1)
			if idx >= nonEmptyCount {
				return
			}
			if err := ctx.Err(); err != nil {
				setPhase2Err(err)
				return
			}
			p := nonEmptyParts[idx]
			inCnt := partInlineCounts[p]
			refCnt := partRefCounts[p]

			if inCnt+refCnt == 1 {
				localTotal++
			} else if inCnt == 0 {
				// Pure dict-ref fast path: compact pointer-free open-addressing
				// set storing (hash, refCode) with zero string arena allocation.
				releaseWorkerSet()
				wantSlots := pairHashCapForItems(refCnt)
				if wantSlots > 524288 {
					wantSlots = 524288
				}
				if refSet == nil {
					if tinyBudget {
						refSet = newGlobalStrDictRefSet(16)
					} else {
						refSet = acquireGlobalStrDictRefSet(setPoolMaxBudget)
					}
					initBytes := refSet.approxBytes()
					if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, maxMem) {
						if initBytes > 256 {
							releaseGlobalStrDictRefSet(refSet)
							refSet = newGlobalStrDictRefSet(16)
							initBytes = refSet.approxBytes()
							if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, maxMem) {
								refSet = nil
								setPhase2Err(ErrMemoryLimitExceeded)
								return
							}
						} else {
							refSet = nil
							setPhase2Err(ErrMemoryLimitExceeded)
							return
						}
					}
					refSet.accounted = initBytes
				}
				if wantSlots <= len(refSet.table) {
					refSet.resetForCap(wantSlots)
				} else {
					refSet.reset()
				}
				if maxMem > 0 && wantSlots > len(refSet.table) {
					avail := pressureWatermark - curMem.Load()
					if phase2Workers > 1 {
						avail /= int64(phase2Workers)
					}
					for wantSlots > len(refSet.table) && int64(wantSlots)*16-refSet.accounted > avail {
						wantSlots >>= 1
					}
				}
				if wantSlots > len(refSet.table) {
					newBytes := int64(wantSlots) * 16
					extra := newBytes - refSet.accounted
					if extra <= 0 || maxMem == 0 || (curMem.Load()+extra <= pressureWatermark && tryReserveAtomicMem(&curMem, &peakMem, extra, maxMem)) {
						refSet.ensureEmptyCap(wantSlots)
						if maxMem == 0 && extra > 0 {
							tryReserveAtomicMem(&curMem, &peakMem, extra, 0)
						}
						refSet.accounted = refSet.approxBytes()
					}
				}

				for _, wp := range activeWP {
					if wp.refs == nil {
						continue
					}
					rb := &wp.refs.refParts[p]
					if rb.count == 0 {
						continue
					}
					for ci := range rb.chunks {
						ch := &rb.chunks[ci]
						if ch.recs == 0 {
							continue
						}
						if err := refSet.consumeRefChunk(ctx, &cancelPhase2, ch.data, ch.recs, dictRefBlocks, maxMem, &curMem, &peakMem); err != nil {
							setPhase2Err(err)
							return
						}
					}
					if rb.curRecs > 0 {
						if err := refSet.consumeRefChunk(ctx, &cancelPhase2, rb.buf, rb.curRecs, dictRefBlocks, maxMem, &curMem, &peakMem); err != nil {
							setPhase2Err(err)
							return
						}
					}
				}
				localTotal += int64(refSet.count)
			} else {
				// Inline-only or mixed (inline + dict-ref) partition path.
				releaseWorkerRefSet()
				items := inCnt + refCnt
				wantBuckets := pairHashCapForItems(items)
				if wantBuckets > 524288 {
					wantBuckets = 524288
				}
				if set == nil {
					if tinyBudget {
						set = newGlobalStrDistinctPhase2Set(64)
					} else {
						set = acquireGlobalStrDistinctPhase2Set(setPoolMaxBudget)
					}
					initBytes := set.approxBytes()
					if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, maxMem) {
						if initBytes > 256 {
							releaseGlobalStrDistinctPhase2Set(set)
							set = newGlobalStrDistinctPhase2Set(64)
							initBytes = set.approxBytes()
							if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, maxMem) {
								set = nil
								setPhase2Err(ErrMemoryLimitExceeded)
								return
							}
						} else {
							set = nil
							setPhase2Err(ErrMemoryLimitExceeded)
							return
						}
					}
					set.accounted = initBytes
				}
				if wantBuckets <= len(set.buckets) {
					set.resetForCap(wantBuckets)
				} else {
					set.reset()
				}

				// Pre-size buckets and entry slices once per partition from exact
				// part record count, capped by available remaining memory budget.
				if maxMem > 0 && wantBuckets > len(set.buckets) {
					avail := pressureWatermark - curMem.Load()
					if phase2Workers > 1 {
						avail /= int64(phase2Workers)
					}
					oldB := set.approxBytes()
					for wantBuckets > len(set.buckets) {
						we := min(items, (wantBuckets*7)/10)
						projB := int64(wantBuckets)*4 + int64(max(cap(set.entries), we))*globalStrDistinctEntryBytes
						if projB-oldB <= avail {
							break
						}
						wantBuckets >>= 1
					}
				}
				wantEntries := min(items, (wantBuckets*7)/10)
				if wantBuckets > len(set.buckets) || wantEntries > cap(set.entries) {
					oldB := set.approxBytes()
					projB := int64(max(len(set.buckets), wantBuckets))*4 +
						int64(max(cap(set.entries), wantEntries))*globalStrDistinctEntryBytes
					extra := projB - oldB
					if extra <= 0 || maxMem == 0 || (curMem.Load()+extra <= pressureWatermark && tryReserveAtomicMem(&curMem, &peakMem, extra, maxMem)) {
						set.ensureEmptyCap(wantBuckets, wantEntries)
						newBytes := set.approxBytes()
						if maxMem == 0 {
							if newBytes > set.accounted {
								tryReserveAtomicMem(&curMem, &peakMem, newBytes-set.accounted, 0)
								set.accounted = newBytes
							}
						} else {
							actual := set.accounted
							if extra > 0 {
								actual += extra
							}
							if newBytes > actual {
								if tryReserveAtomicMem(&curMem, &peakMem, newBytes-actual, maxMem) {
									set.accounted = newBytes
								} else {
									set.accounted = actual
								}
							} else if newBytes < actual {
								curMem.Add(newBytes - actual)
								set.accounted = newBytes
							} else {
								set.accounted = newBytes
							}
						}
					}
				}

				for _, wp := range activeWP {
					if wp.globalStrDistinctInlineParts == nil {
						continue
					}
					pb := &wp.globalStrDistinctInlineParts.parts[p]
					if pb.count == 0 {
						continue
					}
					for ci := range pb.chunks {
						ch := &pb.chunks[ci]
						if ch.recs == 0 {
							continue
						}
						cIdx := uint32(len(set.zeroCopyChunks))
						set.zeroCopyChunks = append(set.zeroCopyChunks, ch.data)
						if err := set.consumeChunkZeroCopy(ctx, &cancelPhase2, cIdx, ch.data, ch.recs, maxMem, &curMem, &peakMem); err != nil {
							setPhase2Err(err)
							return
						}
					}
					if pb.curRecs > 0 {
						cIdx := uint32(len(set.zeroCopyChunks))
						set.zeroCopyChunks = append(set.zeroCopyChunks, pb.buf)
						if err := set.consumeChunkZeroCopy(ctx, &cancelPhase2, cIdx, pb.buf, pb.curRecs, maxMem, &curMem, &peakMem); err != nil {
							setPhase2Err(err)
							return
						}
					}
				}
				if refCnt > 0 {
					for _, wp := range activeWP {
						if wp.refs == nil {
							continue
						}
						rb := &wp.refs.refParts[p]
						if rb.count == 0 {
							continue
						}
						for ci := range rb.chunks {
							ch := &rb.chunks[ci]
							if ch.recs == 0 {
								continue
							}
							if err := set.consumeRefChunkMixed(ctx, &cancelPhase2, ch.data, ch.recs, dictRefBlocks, maxMem, &curMem, &peakMem); err != nil {
								setPhase2Err(err)
								return
							}
						}
						if rb.curRecs > 0 {
							if err := set.consumeRefChunkMixed(ctx, &cancelPhase2, rb.buf, rb.curRecs, dictRefBlocks, maxMem, &curMem, &peakMem); err != nil {
								setPhase2Err(err)
								return
							}
						}
					}
				}
				localTotal += int64(len(set.entries))

				clear(set.zeroCopyChunks)
				set.zeroCopyChunks = set.zeroCopyChunks[:0]
			}

			// Release overflow Phase-1 slabs back to the pool; retain warm primary
			// slabs unless under memory pressure.
			underPressure := maxMem > 0 && curMem.Load() > pressureWatermark
			for _, wp := range activeWP {
				if wp.globalStrDistinctInlineParts != nil {
					pb := &wp.globalStrDistinctInlineParts.parts[p]
					if underPressure {
						pb.releaseAll(&curMem)
					} else if len(pb.chunks) > 0 || cap(pb.buf) > dictSlabTier2Size {
						pb.releaseOverflow(&curMem)
					}
				}
				if wp.refs != nil {
					rb := &wp.refs.refParts[p]
					if underPressure {
						rb.releaseAll(&curMem)
					} else if len(rb.chunks) > 0 || cap(rb.buf) > dictSlabTier2Size {
						rb.releaseOverflow(&curMem)
					}
				}
			}
		}
	}

	if phase2Workers == 1 {
		runPhase2Worker()
	} else if phase2Workers > 1 {
		var wg sync.WaitGroup
		wg.Add(phase2Workers - 1)
		for i := 0; i < phase2Workers-1; i++ {
			go func() {
				defer wg.Done()
				runPhase2Worker()
			}()
		}
		runPhase2Worker()
		wg.Wait()
	}

	if phase2Err != nil {
		return nil, true, phase2Err
	}

	if hook := globalStrDistinctStatsHook.Load(); hook != nil {
		(*hook)(execStats)
	}

	total := totalDistinct.Load()
	if hasEmpty.Load() {
		total++
	}
	stats.RowsExamined = scanCount.Load()
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	recordColumnarScanStats(stats, scanStats)
	notifyColumnarPreFilterStatsHook(scanStats)
	stats.GroupsCreated = 1
	stats.MemoryBytesUsed = peakMem.Load()
	rows, err := cp.finalizeGroupedTuples(ctx, [][]Value{{Int64Value(total)}}, stats)
	return rows, true, err
}

func evalDictPredFirst[C ~int64 | ~uint32](
	codes []C,
	col0 *collections.ProjectedColumnSlice,
	lut []uint8,
	vis []bool,
	nullable0 bool,
	n int,
	out []int,
) []int {
	return evalDictPredFirstRange(codes, col0, lut, vis, nullable0, 0, n, out)
}

func evalDictPredFirstRange[C ~int64 | ~uint32](
	codes []C,
	col0 *collections.ProjectedColumnSlice,
	lut []uint8,
	vis []bool,
	nullable0 bool,
	start, end int,
	out []int,
) []int {
	uLutLen := uint64(len(lut))
	if !nullable0 && vis == nil {
		for r := start; r < end; r++ {
			c := codes[r]
			if uint64(c) < uLutLen && lut[c] != 0 {
				out = append(out, r)
			}
		}
		return out
	}
	if !nullable0 {
		for r := start; r < end; r++ {
			if !vis[r] {
				continue
			}
			c := codes[r]
			if uint64(c) < uLutLen && lut[c] != 0 {
				out = append(out, r)
			}
		}
		return out
	}
	for r := start; r < end; r++ {
		if (vis != nil && !vis[r]) || columnarRowIsNullOrMissing(col0, r) {
			continue
		}
		c := codes[r]
		if uint64(c) < uLutLen && lut[c] != 0 {
			out = append(out, r)
		}
	}
	return out
}

func evalDictPredRefine[C ~int64 | ~uint32](
	codes []C,
	col *collections.ProjectedColumnSlice,
	lut []uint8,
	nullable bool,
	out []int,
) int {
	uLutLen := uint64(len(lut))
	w := 0
	if !nullable {
		for _, r := range out {
			c := codes[r]
			if uint64(c) < uLutLen && lut[c] != 0 {
				out[w] = r
				w++
			}
		}
		return w
	}
	for _, r := range out {
		if columnarRowIsNullOrMissing(col, r) {
			continue
		}
		c := codes[r]
		if uint64(c) < uLutLen && lut[c] != 0 {
			out[w] = r
			w++
		}
	}
	return w
}

func rangeHasDictPredSingle[C ~int64 | ~uint32](
	codes []C,
	col0 *collections.ProjectedColumnSlice,
	lut []uint8,
	vis []bool,
	nullable0 bool,
	start, end int,
) bool {
	uLutLen := uint64(len(lut))
	if !nullable0 && vis == nil {
		for _, c := range codes[start:end] {
			if uint64(c) < uLutLen && lut[c] != 0 {
				return true
			}
		}
		return false
	}
	for r := start; r < end; r++ {
		if (vis != nil && !vis[r]) || (nullable0 && columnarRowIsNullOrMissing(col0, r)) {
			continue
		}
		if c := codes[r]; uint64(c) < uLutLen && lut[c] != 0 {
			return true
		}
	}
	return false
}

func countDictPredSingle[C ~int64 | ~uint32](
	codes []C,
	col0 *collections.ProjectedColumnSlice,
	lut []uint8,
	vis []bool,
	nullable0 bool,
	n int,
) int64 {
	uLutLen := uint64(len(lut))
	var cnt int64
	if !nullable0 && vis == nil {
		for _, c := range codes {
			if uint64(c) < uLutLen {
				cnt += int64(lut[c])
			}
		}
		return cnt
	}
	if !nullable0 {
		for r := 0; r < n; r++ {
			if vis[r] {
				if c := codes[r]; uint64(c) < uLutLen {
					cnt += int64(lut[c])
				}
			}
		}
		return cnt
	}
	for r := 0; r < n; r++ {
		if (vis != nil && !vis[r]) || columnarRowIsNullOrMissing(col0, r) {
			continue
		}
		if c := codes[r]; uint64(c) < uLutLen {
			cnt += int64(lut[c])
		}
	}
	return cnt
}

func countDictKeyHistogram[C ~int64 | ~uint32](
	codes []C,
	keyCol *collections.ProjectedColumnSlice,
	vis []bool,
	filtered bool,
	matched []int,
	codeCounts []int64,
	countNulls bool,
) int64 {
	uDict := uint64(len(codeCounts))
	keyNullable := keyCol.Valid != nil || keyCol.Missing != nil
	var nullRows int64
	if filtered {
		if !keyNullable {
			for _, r := range matched {
				c := codes[r]
				if uint64(c) < uDict {
					codeCounts[c]++
				} else if countNulls {
					nullRows++
				}
			}
		} else {
			for _, r := range matched {
				if columnarRowIsNullOrMissing(keyCol, r) {
					if countNulls {
						nullRows++
					}
					continue
				}
				c := codes[r]
				if uint64(c) < uDict {
					codeCounts[c]++
				} else if countNulls {
					nullRows++
				}
			}
		}
		return nullRows
	}
	if !keyNullable && vis == nil {
		for _, c := range codes {
			if uint64(c) < uDict {
				codeCounts[c]++
			} else if countNulls {
				nullRows++
			}
		}
		return nullRows
	}
	for r := 0; r < len(codes); r++ {
		if vis != nil && !vis[r] {
			continue
		}
		if keyNullable && columnarRowIsNullOrMissing(keyCol, r) {
			if countNulls {
				nullRows++
			}
			continue
		}
		c := codes[r]
		if uint64(c) < uDict {
			codeCounts[c]++
		} else if countNulls {
			nullRows++
		}
	}
	return nullRows
}

func countDictKeyHistogramRows[C ~int64 | ~uint32](
	codes []C,
	col *collections.ProjectedColumnSlice,
	batchRows int,
	vis []bool,
	filtered bool,
	matched []int,
	codeCounts []int64,
) int64 {
	uDict := uint64(len(codeCounts))
	nullable := col.Valid != nil || col.Missing != nil
	var rowsSeen int64
	if filtered {
		rowsSeen = int64(len(matched))
		if !nullable {
			for _, r := range matched {
				if c := codes[r]; uint64(c) < uDict {
					codeCounts[c]++
				}
			}
		} else {
			for _, r := range matched {
				if columnarRowIsNullOrMissing(col, r) {
					continue
				}
				if c := codes[r]; uint64(c) < uDict {
					codeCounts[c]++
				}
			}
		}
		return rowsSeen
	}
	if !nullable && vis == nil {
		rowsSeen = int64(batchRows)
		for _, c := range codes[:batchRows] {
			if uint64(c) < uDict {
				codeCounts[c]++
			}
		}
		return rowsSeen
	}
	for r := 0; r < batchRows; r++ {
		if vis != nil && !vis[r] {
			continue
		}
		rowsSeen++
		if nullable && columnarRowIsNullOrMissing(col, r) {
			continue
		}
		if c := codes[r]; uint64(c) < uDict {
			codeCounts[c]++
		}
	}
	return rowsSeen
}

func countDictKeyHistogramRowsCtx[C ~int64 | ~uint32](
	ctx context.Context,
	codes []C,
	col *collections.ProjectedColumnSlice,
	batchRows int,
	vis []bool,
	filtered bool,
	matched []int,
	codeCounts []int64,
) (int64, error) {
	uDict := uint64(len(codeCounts))
	nullable := col.Valid != nil || col.Missing != nil
	var rowsSeen int64
	if filtered {
		rowsSeen = int64(len(matched))
		if !nullable {
			for i, r := range matched {
				if i&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return 0, err
					}
				}
				if c := codes[r]; uint64(c) < uDict {
					codeCounts[c]++
				}
			}
		} else {
			for i, r := range matched {
				if i&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return 0, err
					}
				}
				if columnarRowIsNullOrMissing(col, r) {
					continue
				}
				if c := codes[r]; uint64(c) < uDict {
					codeCounts[c]++
				}
			}
		}
		return rowsSeen, nil
	}
	if !nullable && vis == nil {
		rowsSeen = int64(batchRows)
		for i, c := range codes[:batchRows] {
			if i&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return 0, err
				}
			}
			if uint64(c) < uDict {
				codeCounts[c]++
			}
		}
		return rowsSeen, nil
	}
	for r := 0; r < batchRows; r++ {
		if r&4095 == 0 {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
		}
		if vis != nil && !vis[r] {
			continue
		}
		rowsSeen++
		if nullable && columnarRowIsNullOrMissing(col, r) {
			continue
		}
		if c := codes[r]; uint64(c) < uDict {
			codeCounts[c]++
		}
	}
	return rowsSeen, nil
}

func sumGlobalDictLenFast[C ~int64 | ~uint32](
	ctx context.Context,
	codes []C,
	col *collections.ProjectedColumnSlice,
	batchRows int,
	vis []bool,
	filtered bool,
	matched []int,
	dictRuneLens []uint32,
	hasRuneLens bool,
	dictOffsets []uint32,
	dictLen int,
) (rowsSeen, validCnt int64, sumLen uint64, err error) {
	uDict := uint64(dictLen)
	nullable := col.Valid != nil || col.Missing != nil
	if filtered {
		rowsSeen = int64(len(matched))
		if rowsSeen == 0 {
			return 0, 0, 0, nil
		}
		if !nullable {
			if hasRuneLens {
				for i, r := range matched {
					if i&4095 == 0 {
						if err := ctx.Err(); err != nil {
							return 0, 0, 0, err
						}
					}
					if c := codes[r]; uint64(c) < uint64(len(dictRuneLens)) {
						sumLen += uint64(dictRuneLens[c])
						validCnt++
					}
				}
			} else {
				for i, r := range matched {
					if i&4095 == 0 {
						if err := ctx.Err(); err != nil {
							return 0, 0, 0, err
						}
					}
					if c := codes[r]; uint64(c) < uDict {
						sumLen += uint64(dictOffsets[c+1] - dictOffsets[c])
						validCnt++
					}
				}
			}
		} else {
			for i, r := range matched {
				if i&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return 0, 0, 0, err
					}
				}
				if columnarRowIsNullOrMissing(col, r) {
					continue
				}
				if c := codes[r]; uint64(c) < uDict {
					if hasRuneLens {
						sumLen += uint64(dictRuneLens[c])
					} else {
						sumLen += uint64(dictOffsets[c+1] - dictOffsets[c])
					}
					validCnt++
				}
			}
		}
		return rowsSeen, validCnt, sumLen, nil
	}
	if !nullable && vis == nil {
		rowsSeen = int64(batchRows)
		if rowsSeen == 0 {
			return 0, 0, 0, nil
		}
		cSlice := codes[:batchRows]
		if hasRuneLens {
			for i, c := range cSlice {
				if i&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return 0, 0, 0, err
					}
				}
				if uint64(c) < uint64(len(dictRuneLens)) {
					sumLen += uint64(dictRuneLens[c])
					validCnt++
				}
			}
		} else {
			for i, c := range cSlice {
				if i&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return 0, 0, 0, err
					}
				}
				if uint64(c) < uDict {
					sumLen += uint64(dictOffsets[c+1] - dictOffsets[c])
					validCnt++
				}
			}
		}
		return rowsSeen, validCnt, sumLen, nil
	}
	for r := 0; r < batchRows; r++ {
		if r&4095 == 0 {
			if err := ctx.Err(); err != nil {
				return 0, 0, 0, err
			}
		}
		if vis != nil && !vis[r] {
			continue
		}
		rowsSeen++
		if nullable && columnarRowIsNullOrMissing(col, r) {
			continue
		}
		if c := codes[r]; uint64(c) < uDict {
			if hasRuneLens {
				sumLen += uint64(dictRuneLens[c])
			} else {
				sumLen += uint64(dictOffsets[c+1] - dictOffsets[c])
			}
			validCnt++
		}
	}
	return rowsSeen, validCnt, sumLen, nil
}

func accumulateInt64KeySpecDictLen[C ~int64 | ~uint32](
	ctx context.Context,
	codes []C,
	batch *collections.ProjectedColumnBatch,
	keys []int64,
	argCol *collections.ProjectedColumnSlice,
	lenCaches [][]uint32,
	specLenIdx int,
	specCntIdx int,
	numAggs int,
	plan columnarDictEvalPlan,
	filtered bool,
	matched []int,
	local *int64TagGroupTable,
	tbl *arenaGroupTable,
	scratch *ExecutorScratch,
) (bool, error) {
	var cache []uint32
	if lenCaches != nil {
		cache = lenCaches[specLenIdx]
	}
	dictLen := dictColumnLen(argCol)
	uDict := uint64(dictLen)
	dictRuneLens := argCol.DictRuneLens
	hasRuneLens := len(dictRuneLens) >= dictLen
	if hasRuneLens {
		dictRuneLens = dictRuneLens[:dictLen]
	}
	dictBytes := argCol.DictBytes
	dictOffsets := argCol.DictOffsets
	dictArena := argCol.DictArena
	hasFlat := len(dictOffsets) >= dictLen+1 && dictLen > 0
	if hasFlat {
		dictOffsets = dictOffsets[:dictLen+1]
	}
	allASCII := !hasRuneLens && argCol.DictAllASCII
	validUTF8 := !hasRuneLens && !allASCII && argCol.DictValidUTF8
	maxMem := tbl.maxMemBytes
	lenOp := plan.aggs[specLenIdx].op

	flushRun := func(gi int, runSum uint64, runValid, runTotal int64) {
		base := gi * numAggs
		if runValid > 0 {
			delta := fastIntAggAccum{count: runValid, sumLo: runSum, sumHi: 0}
			local.aggs[base+specLenIdx].mergeInt(&delta, lenOp)
		}
		if specCntIdx >= 0 {
			local.aggs[base+specCntIdx].count += runTotal
		}
	}

	if filtered {
		var lastKey int64
		var lastValid bool
		var lastGroupIdx int
		var runSum uint64
		var runValid, runTotal int64
		switch {
		case hasRuneLens && len(matched) <= 1<<30:
			for i, r := range matched {
				if i&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return true, err
					}
				}
				k := keys[r]
				if !lastValid || k != lastKey {
					if lastValid {
						flushRun(lastGroupIdx, runSum, runValid, runTotal)
						runSum, runValid, runTotal = 0, 0, 0
					}
					prevLen := len(local.keys)
					gi := local.findOrInsert(k)
					if maxMem > 0 && len(local.keys) > prevLen && (len(local.keys)&63 == 0 || len(local.keys) == 1) {
						if err := tbl.checkMemory(local.approxBytes()); err != nil {
							return true, err
						}
					}
					lastKey = k
					lastValid = true
					lastGroupIdx = gi
				}
				if c := codes[r]; uint64(c) < uint64(len(dictRuneLens)) {
					runSum += uint64(dictRuneLens[c])
					runValid++
				}
				runTotal++
			}
			if lastValid {
				flushRun(lastGroupIdx, runSum, runValid, runTotal)
			}
		case allASCII && hasFlat && len(matched) <= 1<<30:
			for i, r := range matched {
				if i&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return true, err
					}
				}
				k := keys[r]
				if !lastValid || k != lastKey {
					if lastValid {
						flushRun(lastGroupIdx, runSum, runValid, runTotal)
						runSum, runValid, runTotal = 0, 0, 0
					}
					prevLen := len(local.keys)
					gi := local.findOrInsert(k)
					if maxMem > 0 && len(local.keys) > prevLen && (len(local.keys)&63 == 0 || len(local.keys) == 1) {
						if err := tbl.checkMemory(local.approxBytes()); err != nil {
							return true, err
						}
					}
					lastKey = k
					lastValid = true
					lastGroupIdx = gi
				}
				if c := codes[r]; uint64(c) < uDict {
					runSum += uint64(dictOffsets[c+1] - dictOffsets[c])
					runValid++
				}
				runTotal++
			}
			if lastValid {
				flushRun(lastGroupIdx, runSum, runValid, runTotal)
			}
		default:
			for i, r := range matched {
				if i&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return true, err
					}
				}
				k := keys[r]
				var gi int
				if lastValid && k == lastKey {
					gi = lastGroupIdx
				} else {
					prevLen := len(local.keys)
					gi = local.findOrInsert(k)
					if maxMem > 0 && len(local.keys) > prevLen && (len(local.keys)&63 == 0 || len(local.keys) == 1) {
						if err := tbl.checkMemory(local.approxBytes()); err != nil {
							return true, err
						}
					}
					lastKey = k
					lastValid = true
					lastGroupIdx = gi
				}
				base := gi * numAggs
				if c := codes[r]; uint64(c) < uDict {
					var l int64
					if hasRuneLens {
						l = int64(dictRuneLens[c])
					} else if allASCII {
						if hasFlat {
							l = int64(dictOffsets[c+1] - dictOffsets[c])
						} else if dictBytes != nil {
							l = int64(len(dictBytes[c]))
						} else {
							l = int64(len(argCol.Dict[c]))
						}
					} else if v := cache[c]; v != 0 {
						l = int64(v - 1)
					} else {
						if validUTF8 {
							if hasFlat {
								l = int64(dictRuneCountValidUTF8Bytes(dictArena[dictOffsets[c]:dictOffsets[c+1]]))
							} else if dictBytes != nil {
								l = int64(dictRuneCountValidUTF8Bytes(dictBytes[c]))
							} else {
								l = int64(dictRuneCountValidUTF8String(argCol.Dict[c]))
							}
						} else if hasFlat {
							l = int64(dictRuneCountBytes(dictArena[dictOffsets[c]:dictOffsets[c+1]]))
						} else if dictBytes != nil {
							l = int64(dictRuneCountBytes(dictBytes[c]))
						} else {
							l = int64(dictRuneCountString(argCol.Dict[c]))
						}
						if uint64(l) < math.MaxUint32 {
							cache[c] = uint32(l + 1)
						}
					}
					local.aggs[base+specLenIdx].addInt(l)
				}
				if specCntIdx >= 0 {
					local.aggs[base+specCntIdx].count++
				}
			}
		}
	} else {
		vis := batch.Visible
		var lastKey int64
		var lastValid bool
		var lastGroupIdx int
		var runSum uint64
		var runValid, runTotal int64
		n := batch.Rows
		if vis == nil && len(keys) >= n && len(codes) >= n && n <= 1<<30 && (hasRuneLens || (allASCII && hasFlat)) {
			kSlice := keys[:n]
			cSlice := codes[:n]
			if hasRuneLens {
				for r, k := range kSlice {
					if r&4095 == 0 {
						if err := ctx.Err(); err != nil {
							return true, err
						}
					}
					if !lastValid || k != lastKey {
						if lastValid {
							flushRun(lastGroupIdx, runSum, runValid, runTotal)
							runSum, runValid, runTotal = 0, 0, 0
						}
						prevLen := len(local.keys)
						gi := local.findOrInsert(k)
						if maxMem > 0 && len(local.keys) > prevLen && (len(local.keys)&63 == 0 || len(local.keys) == 1) {
							if err := tbl.checkMemory(local.approxBytes()); err != nil {
								return true, err
							}
						}
						lastKey = k
						lastValid = true
						lastGroupIdx = gi
					}
					if c := cSlice[r]; uint64(c) < uint64(len(dictRuneLens)) {
						runSum += uint64(dictRuneLens[c])
						runValid++
					}
					runTotal++
				}
				if lastValid {
					flushRun(lastGroupIdx, runSum, runValid, runTotal)
				}
			} else {
				for r, k := range kSlice {
					if r&4095 == 0 {
						if err := ctx.Err(); err != nil {
							return true, err
						}
					}
					if !lastValid || k != lastKey {
						if lastValid {
							flushRun(lastGroupIdx, runSum, runValid, runTotal)
							runSum, runValid, runTotal = 0, 0, 0
						}
						prevLen := len(local.keys)
						gi := local.findOrInsert(k)
						if maxMem > 0 && len(local.keys) > prevLen && (len(local.keys)&63 == 0 || len(local.keys) == 1) {
							if err := tbl.checkMemory(local.approxBytes()); err != nil {
								return true, err
							}
						}
						lastKey = k
						lastValid = true
						lastGroupIdx = gi
					}
					if c := cSlice[r]; uint64(c) < uDict {
						runSum += uint64(dictOffsets[c+1] - dictOffsets[c])
						runValid++
					}
					runTotal++
				}
				if lastValid {
					flushRun(lastGroupIdx, runSum, runValid, runTotal)
				}
			}
		} else {
			for r := 0; r < n; r++ {
				if r&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return true, err
					}
				}
				if vis != nil && !vis[r] {
					continue
				}
				k := keys[r]
				var gi int
				if lastValid && k == lastKey {
					gi = lastGroupIdx
				} else {
					prevLen := len(local.keys)
					gi = local.findOrInsert(k)
					if maxMem > 0 && len(local.keys) > prevLen && (len(local.keys)&63 == 0 || len(local.keys) == 1) {
						if err := tbl.checkMemory(local.approxBytes()); err != nil {
							return true, err
						}
					}
					lastKey = k
					lastValid = true
					lastGroupIdx = gi
				}
				base := gi * numAggs
				if c := codes[r]; uint64(c) < uDict {
					var l int64
					if hasRuneLens {
						l = int64(dictRuneLens[c])
					} else if allASCII {
						if hasFlat {
							l = int64(dictOffsets[c+1] - dictOffsets[c])
						} else if dictBytes != nil {
							l = int64(len(dictBytes[c]))
						} else {
							l = int64(len(argCol.Dict[c]))
						}
					} else if v := cache[c]; v != 0 {
						l = int64(v - 1)
					} else {
						if validUTF8 {
							if hasFlat {
								l = int64(dictRuneCountValidUTF8Bytes(dictArena[dictOffsets[c]:dictOffsets[c+1]]))
							} else if dictBytes != nil {
								l = int64(dictRuneCountValidUTF8Bytes(dictBytes[c]))
							} else {
								l = int64(dictRuneCountValidUTF8String(argCol.Dict[c]))
							}
						} else if hasFlat {
							l = int64(dictRuneCountBytes(dictArena[dictOffsets[c]:dictOffsets[c+1]]))
						} else if dictBytes != nil {
							l = int64(dictRuneCountBytes(dictBytes[c]))
						} else {
							l = int64(dictRuneCountString(argCol.Dict[c]))
						}
						if uint64(l) < math.MaxUint32 {
							cache[c] = uint32(l + 1)
						}
					}
					local.aggs[base+specLenIdx].addInt(l)
				}
				if specCntIdx >= 0 {
					local.aggs[base+specCntIdx].count++
				}
			}
		}
	}
	return flushInt64TagLocalToArena(local, false, nil, plan.aggs, tbl, scratch)
}

func accumulateInt64KeySpecDictLenNeq[C ~int64 | ~uint32](
	ctx context.Context,
	codes []C,
	keys []int64,
	argCol *collections.ProjectedColumnSlice,
	lenCaches [][]uint32,
	specLenIdx int,
	specCntIdx int,
	numAggs int,
	plan columnarDictEvalPlan,
	vis []bool,
	n int,
	filterNullable bool,
	exclCode int64,
	local *int64TagGroupTable,
	tbl *arenaGroupTable,
	scratch *ExecutorScratch,
) (bool, error) {
	var cache []uint32
	if lenCaches != nil {
		cache = lenCaches[specLenIdx]
	}
	dictLen := dictColumnLen(argCol)
	uDict := uint64(dictLen)
	dictRuneLens := argCol.DictRuneLens
	hasRuneLens := len(dictRuneLens) >= dictLen
	if hasRuneLens {
		dictRuneLens = dictRuneLens[:dictLen]
	}
	dictBytes := argCol.DictBytes
	dictOffsets := argCol.DictOffsets
	dictArena := argCol.DictArena
	hasFlat := len(dictOffsets) >= dictLen+1 && dictLen > 0
	if hasFlat {
		dictOffsets = dictOffsets[:dictLen+1]
	}
	allASCII := !hasRuneLens && argCol.DictAllASCII
	validUTF8 := !hasRuneLens && !allASCII && argCol.DictValidUTF8
	maxMem := tbl.maxMemBytes
	lenOp := plan.aggs[specLenIdx].op

	flushRun := func(gi int, runSum uint64, runCount int64) {
		base := gi * numAggs
		if runCount > 0 {
			delta := fastIntAggAccum{count: runCount, sumLo: runSum, sumHi: 0}
			local.aggs[base+specLenIdx].mergeInt(&delta, lenOp)
			if specCntIdx >= 0 {
				local.aggs[base+specCntIdx].count += runCount
			}
		}
	}

	lookupLen := func(c int64) int64 {
		if hasRuneLens {
			return int64(dictRuneLens[c])
		}
		if allASCII {
			if hasFlat {
				return int64(dictOffsets[c+1] - dictOffsets[c])
			}
			if dictBytes != nil {
				return int64(len(dictBytes[c]))
			}
			return int64(len(argCol.Dict[c]))
		}
		if uint64(c) < uint64(len(cache)) {
			if v := cache[c]; v != 0 {
				return int64(v - 1)
			}
		}
		var l int64
		if validUTF8 {
			if hasFlat {
				l = int64(dictRuneCountValidUTF8Bytes(dictArena[dictOffsets[c]:dictOffsets[c+1]]))
			} else if dictBytes != nil {
				l = int64(dictRuneCountValidUTF8Bytes(dictBytes[c]))
			} else {
				l = int64(dictRuneCountValidUTF8String(argCol.Dict[c]))
			}
		} else if hasFlat {
			l = int64(dictRuneCountBytes(dictArena[dictOffsets[c]:dictOffsets[c+1]]))
		} else if dictBytes != nil {
			l = int64(dictRuneCountBytes(dictBytes[c]))
		} else {
			l = int64(dictRuneCountString(argCol.Dict[c]))
		}
		if uint64(c) < uint64(len(cache)) && uint64(l) < math.MaxUint32 {
			cache[c] = uint32(l + 1)
		}
		return l
	}

	if !filterNullable && vis == nil && len(keys) >= n && len(codes) >= n && n <= 1<<30 {
		kSlice := keys[:n]
		cSlice := codes[:n]
		switch {
		case hasRuneLens:
			dLens := dictRuneLens
			uLens := uint64(len(dLens))
			startRow := 0
			for ; startRow < n; startRow++ {
				c := cSlice[startRow]
				if int64(c) != exclCode && uint64(c) < uLens {
					break
				}
			}
			if startRow >= n {
				return true, nil
			}
			lastKey := kSlice[startRow]
			lastGroupIdx := local.findOrInsert(lastKey)
			if maxMem > 0 {
				if err := tbl.checkMemory(local.approxBytes()); err != nil {
					return true, err
				}
			}
			runSum := uint64(dLens[cSlice[startRow]])
			runCount := int64(1)
			for base := startRow + 1; base < n; base += 4096 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
				end := base + 4096
				if end > n {
					end = n
				}
				ks := kSlice[base:end]
				cs := cSlice[base:end]
				m := len(ks)
				_ = cs[m-1]
				i := 0
				for ; i+3 < m; i += 4 {
					k0, k1, k2, k3 := ks[i], ks[i+1], ks[i+2], ks[i+3]
					c0, c1, c2, c3 := cs[i], cs[i+1], cs[i+2], cs[i+3]
					if ((k0^lastKey)|(k1^lastKey)|(k2^lastKey)|(k3^lastKey)) == 0 &&
						int64(c0) != exclCode && int64(c1) != exclCode && int64(c2) != exclCode && int64(c3) != exclCode &&
						uint64(c0) < uLens && uint64(c1) < uLens && uint64(c2) < uLens && uint64(c3) < uLens {
						runSum += uint64(dLens[c0]) + uint64(dLens[c1]) + uint64(dLens[c2]) + uint64(dLens[c3])
						runCount += 4
						continue
					}
					for j := i; j < i+4; j++ {
						c := cs[j]
						if int64(c) == exclCode || uint64(c) >= uLens {
							continue
						}
						k := ks[j]
						if k != lastKey {
							flushRun(lastGroupIdx, runSum, runCount)
							runSum, runCount = 0, 0
							prevLen := len(local.keys)
							gi := local.findOrInsert(k)
							if maxMem > 0 && len(local.keys) > prevLen && (len(local.keys)&63 == 0 || len(local.keys) == 1) {
								if err := tbl.checkMemory(local.approxBytes()); err != nil {
									return true, err
								}
							}
							lastKey = k
							lastGroupIdx = gi
						}
						runSum += uint64(dLens[c])
						runCount++
					}
				}
				for ; i < m; i++ {
					c := cs[i]
					if int64(c) == exclCode || uint64(c) >= uLens {
						continue
					}
					k := ks[i]
					if k != lastKey {
						flushRun(lastGroupIdx, runSum, runCount)
						runSum, runCount = 0, 0
						prevLen := len(local.keys)
						gi := local.findOrInsert(k)
						if maxMem > 0 && len(local.keys) > prevLen && (len(local.keys)&63 == 0 || len(local.keys) == 1) {
							if err := tbl.checkMemory(local.approxBytes()); err != nil {
								return true, err
							}
						}
						lastKey = k
						lastGroupIdx = gi
					}
					runSum += uint64(dLens[c])
					runCount++
				}
			}
			flushRun(lastGroupIdx, runSum, runCount)
		case allASCII && hasFlat:
			offs := dictOffsets
			startRow := 0
			for ; startRow < n; startRow++ {
				c := cSlice[startRow]
				if int64(c) != exclCode && uint64(c) < uDict {
					break
				}
			}
			if startRow >= n {
				return true, nil
			}
			lastKey := kSlice[startRow]
			lastGroupIdx := local.findOrInsert(lastKey)
			if maxMem > 0 {
				if err := tbl.checkMemory(local.approxBytes()); err != nil {
					return true, err
				}
			}
			c0 := cSlice[startRow]
			runSum := uint64(offs[c0+1] - offs[c0])
			runCount := int64(1)
			for base := startRow + 1; base < n; base += 4096 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
				end := base + 4096
				if end > n {
					end = n
				}
				ks := kSlice[base:end]
				cs := cSlice[base:end]
				m := len(ks)
				_ = cs[m-1]
				i := 0
				for ; i+3 < m; i += 4 {
					k0, k1, k2, k3 := ks[i], ks[i+1], ks[i+2], ks[i+3]
					c0, c1, c2, c3 := cs[i], cs[i+1], cs[i+2], cs[i+3]
					if ((k0^lastKey)|(k1^lastKey)|(k2^lastKey)|(k3^lastKey)) == 0 &&
						int64(c0) != exclCode && int64(c1) != exclCode && int64(c2) != exclCode && int64(c3) != exclCode &&
						uint64(c0) < uDict && uint64(c1) < uDict && uint64(c2) < uDict && uint64(c3) < uDict {
						runSum += uint64(offs[c0+1]-offs[c0]) + uint64(offs[c1+1]-offs[c1]) + uint64(offs[c2+1]-offs[c2]) + uint64(offs[c3+1]-offs[c3])
						runCount += 4
						continue
					}
					for j := i; j < i+4; j++ {
						c := cs[j]
						if int64(c) == exclCode || uint64(c) >= uDict {
							continue
						}
						k := ks[j]
						if k != lastKey {
							flushRun(lastGroupIdx, runSum, runCount)
							runSum, runCount = 0, 0
							prevLen := len(local.keys)
							gi := local.findOrInsert(k)
							if maxMem > 0 && len(local.keys) > prevLen && (len(local.keys)&63 == 0 || len(local.keys) == 1) {
								if err := tbl.checkMemory(local.approxBytes()); err != nil {
									return true, err
								}
							}
							lastKey = k
							lastGroupIdx = gi
						}
						runSum += uint64(offs[c+1] - offs[c])
						runCount++
					}
				}
				for ; i < m; i++ {
					c := cs[i]
					if int64(c) == exclCode || uint64(c) >= uDict {
						continue
					}
					k := ks[i]
					if k != lastKey {
						flushRun(lastGroupIdx, runSum, runCount)
						runSum, runCount = 0, 0
						prevLen := len(local.keys)
						gi := local.findOrInsert(k)
						if maxMem > 0 && len(local.keys) > prevLen && (len(local.keys)&63 == 0 || len(local.keys) == 1) {
							if err := tbl.checkMemory(local.approxBytes()); err != nil {
								return true, err
							}
						}
						lastKey = k
						lastGroupIdx = gi
					}
					runSum += uint64(offs[c+1] - offs[c])
					runCount++
				}
			}
			flushRun(lastGroupIdx, runSum, runCount)
		default:
			startRow := 0
			for ; startRow < n; startRow++ {
				c := cSlice[startRow]
				if int64(c) != exclCode && uint64(c) < uDict {
					break
				}
			}
			if startRow >= n {
				return true, nil
			}
			lastKey := kSlice[startRow]
			lastGroupIdx := local.findOrInsert(lastKey)
			if maxMem > 0 {
				if err := tbl.checkMemory(local.approxBytes()); err != nil {
					return true, err
				}
			}
			runSum := uint64(lookupLen(int64(cSlice[startRow])))
			runCount := int64(1)
			for base := startRow + 1; base < n; base += 4096 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
				end := base + 4096
				if end > n {
					end = n
				}
				ks := kSlice[base:end]
				cs := cSlice[base:end]
				_ = cs[len(ks)-1]
				for i, k := range ks {
					c := cs[i]
					if int64(c) == exclCode || uint64(c) >= uDict {
						continue
					}
					if k != lastKey {
						flushRun(lastGroupIdx, runSum, runCount)
						runSum, runCount = 0, 0
						prevLen := len(local.keys)
						gi := local.findOrInsert(k)
						if maxMem > 0 && len(local.keys) > prevLen && (len(local.keys)&63 == 0 || len(local.keys) == 1) {
							if err := tbl.checkMemory(local.approxBytes()); err != nil {
								return true, err
							}
						}
						lastKey = k
						lastGroupIdx = gi
					}
					runSum += uint64(lookupLen(int64(c)))
					runCount++
				}
			}
			flushRun(lastGroupIdx, runSum, runCount)
		}
		return flushInt64TagLocalToArena(local, false, nil, plan.aggs, tbl, scratch)
	}

	var lastKey int64
	var lastValid bool
	var lastGroupIdx int
	var runSum uint64
	var runCount int64
	canBufferRun := n <= 1<<30
	for r := 0; r < n; r++ {
		if r&4095 == 0 {
			if err := ctx.Err(); err != nil {
				return true, err
			}
		}
		if vis != nil && !vis[r] {
			continue
		}
		if filterNullable && columnarRowIsNullOrMissing(argCol, r) {
			continue
		}
		c := int64(codes[r])
		if c == exclCode || uint64(c) >= uDict {
			continue
		}
		k := keys[r]
		if !lastValid || k != lastKey {
			if canBufferRun && lastValid {
				flushRun(lastGroupIdx, runSum, runCount)
				runSum, runCount = 0, 0
			}
			prevLen := len(local.keys)
			gi := local.findOrInsert(k)
			if maxMem > 0 && len(local.keys) > prevLen && (len(local.keys)&63 == 0 || len(local.keys) == 1) {
				if err := tbl.checkMemory(local.approxBytes()); err != nil {
					return true, err
				}
			}
			lastKey = k
			lastValid = true
			lastGroupIdx = gi
		}
		l := lookupLen(c)
		if canBufferRun {
			runSum += uint64(l)
			runCount++
		} else {
			base := lastGroupIdx * numAggs
			local.aggs[base+specLenIdx].addInt(l)
			if specCntIdx >= 0 {
				local.aggs[base+specCntIdx].count++
			}
		}
	}
	if canBufferRun && lastValid {
		flushRun(lastGroupIdx, runSum, runCount)
	}
	return flushInt64TagLocalToArena(local, false, nil, plan.aggs, tbl, scratch)
}

func collectGlobalStrDistinctNewCodes[C ~int64 | ~uint32](
	codes []C,
	col *collections.ProjectedColumnSlice,
	batchRows int,
	vis []bool,
	nullable bool,
	filtered bool,
	matched []int,
	seen []uint8,
	newCodes []uint32,
) []uint32 {
	uDict := uint64(len(seen))
	if filtered {
		if !nullable {
			var prevCode C
			hasPrev := false
			for _, r := range matched {
				c := codes[r]
				if hasPrev && c == prevCode {
					continue
				}
				prevCode = c
				hasPrev = true
				if uc := uint64(c); uc < uDict && seen[uc] == 0 {
					seen[uc] = 1
					newCodes = append(newCodes, uint32(uc))
				}
			}
		} else {
			var prevCode C
			hasPrev := false
			for _, r := range matched {
				if columnarRowIsNullOrMissing(col, r) {
					continue
				}
				c := codes[r]
				if hasPrev && c == prevCode {
					continue
				}
				prevCode = c
				hasPrev = true
				if uc := uint64(c); uc < uDict && seen[uc] == 0 {
					seen[uc] = 1
					newCodes = append(newCodes, uint32(uc))
				}
			}
		}
		return newCodes
	}
	if !nullable && vis == nil {
		n := len(codes)
		if n > 0 {
			prev := ^codes[0]
			i := 0
			for ; i+3 < n; i += 4 {
				s := codes[i : i+4 : i+4]
				c0, c1, c2, c3 := s[0], s[1], s[2], s[3]
				if c0 != prev {
					prev = c0
					if uc := uint64(c0); uc < uDict && seen[uc] == 0 {
						seen[uc] = 1
						newCodes = append(newCodes, uint32(uc))
					}
				}
				if c1 != prev {
					prev = c1
					if uc := uint64(c1); uc < uDict && seen[uc] == 0 {
						seen[uc] = 1
						newCodes = append(newCodes, uint32(uc))
					}
				}
				if c2 != prev {
					prev = c2
					if uc := uint64(c2); uc < uDict && seen[uc] == 0 {
						seen[uc] = 1
						newCodes = append(newCodes, uint32(uc))
					}
				}
				if c3 != prev {
					prev = c3
					if uc := uint64(c3); uc < uDict && seen[uc] == 0 {
						seen[uc] = 1
						newCodes = append(newCodes, uint32(uc))
					}
				}
			}
			for ; i < n; i++ {
				c := codes[i]
				if c != prev {
					prev = c
					if uc := uint64(c); uc < uDict && seen[uc] == 0 {
						seen[uc] = 1
						newCodes = append(newCodes, uint32(uc))
					}
				}
			}
		}
		return newCodes
	}
	var prevCode C
	hasPrev := false
	for r := 0; r < batchRows; r++ {
		if (vis != nil && !vis[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
			continue
		}
		c := codes[r]
		if hasPrev && c == prevCode {
			continue
		}
		prevCode = c
		hasPrev = true
		if uc := uint64(c); uc < uDict && seen[uc] == 0 {
			seen[uc] = 1
			newCodes = append(newCodes, uint32(uc))
		}
	}
	return newCodes
}

func markGlobalStrDistinctSeen2State[C ~int64 | ~uint32](
	codes []C,
	col *collections.ProjectedColumnSlice,
	batchRows int,
	vis []bool,
	nullable bool,
	filtered bool,
	matched []int,
	seen []uint8,
) bool {
	uDict := uint64(len(seen))
	anyNew := false
	if filtered {
		if !nullable {
			var prevCode C
			hasPrev := false
			for _, r := range matched {
				c := codes[r]
				if hasPrev && c == prevCode {
					continue
				}
				prevCode = c
				hasPrev = true
				if uc := uint64(c); uc < uDict && seen[uc] == 0 {
					seen[uc] = 1
					anyNew = true
				}
			}
		} else {
			var prevCode C
			hasPrev := false
			for _, r := range matched {
				if columnarRowIsNullOrMissing(col, r) {
					continue
				}
				c := codes[r]
				if hasPrev && c == prevCode {
					continue
				}
				prevCode = c
				hasPrev = true
				if uc := uint64(c); uc < uDict && seen[uc] == 0 {
					seen[uc] = 1
					anyNew = true
				}
			}
		}
		return anyNew
	}
	if !nullable && vis == nil {
		n := len(codes)
		if n > 0 {
			prev := ^codes[0]
			i := 0
			for ; i+3 < n; i += 4 {
				s := codes[i : i+4 : i+4]
				c0, c1, c2, c3 := s[0], s[1], s[2], s[3]
				if c0 != prev {
					prev = c0
					if uc := uint64(c0); uc < uDict && seen[uc] == 0 {
						seen[uc] = 1
						anyNew = true
					}
				}
				if c1 != prev {
					prev = c1
					if uc := uint64(c1); uc < uDict && seen[uc] == 0 {
						seen[uc] = 1
						anyNew = true
					}
				}
				if c2 != prev {
					prev = c2
					if uc := uint64(c2); uc < uDict && seen[uc] == 0 {
						seen[uc] = 1
						anyNew = true
					}
				}
				if c3 != prev {
					prev = c3
					if uc := uint64(c3); uc < uDict && seen[uc] == 0 {
						seen[uc] = 1
						anyNew = true
					}
				}
			}
			for ; i < n; i++ {
				c := codes[i]
				if c != prev {
					prev = c
					if uc := uint64(c); uc < uDict && seen[uc] == 0 {
						seen[uc] = 1
						anyNew = true
					}
				}
			}
		}
		return anyNew
	}
	var prevCode C
	hasPrev := false
	for r := 0; r < batchRows; r++ {
		if (vis != nil && !vis[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
			continue
		}
		c := codes[r]
		if hasPrev && c == prevCode {
			continue
		}
		prevCode = c
		hasPrev = true
		if uc := uint64(c); uc < uDict && seen[uc] == 0 {
			seen[uc] = 1
			anyNew = true
		}
	}
	return anyNew
}

// collectGlobalStrDistinctNewCodesBitsU32 scans dense []uint32 dictionary codes
// 8 codes (4 x uint64) per iteration using an 8-byte aligned view (safe under
// -race / -d=checkptr) and a sticky hot-code fast-skip so isolated non-dominant
// codes do not disrupt runs of the dominant value.
func collectGlobalStrDistinctNewCodesBitsU32(
	codes []uint32,
	col *collections.ProjectedColumnSlice,
	batchRows int,
	vis []bool,
	nullable bool,
	filtered bool,
	matched []int,
	seenBits []uint64,
	dictLen int,
	newCodes []uint32,
) []uint32 {
	if filtered || nullable || vis != nil || len(codes) < 8 {
		return collectGlobalStrDistinctNewCodesBits(codes, col, batchRows, vis, nullable, filtered, matched, seenBits, dictLen, newCodes)
	}
	uDict := uint64(dictLen)
	if maxDict := uint64(len(seenBits)) << 6; uDict > maxDict {
		uDict = maxDict
	}
	n := len(codes)
	hot := codes[0]
	if uc := uint64(hot); uc < uDict {
		wi := uc >> 6
		bit := uint64(1) << (uc & 63)
		if w := seenBits[wi]; w&bit == 0 {
			seenBits[wi] = w | bit
			newCodes = append(newCodes, hot)
		}
	}
	hot64 := uint64(hot) | (uint64(hot) << 32)

	start := 0
	if uintptr(unsafe.Pointer(&codes[0]))&7 != 0 {
		start = 1
	}
	nPairs := (n - start) >> 1
	u64 := unsafe.Slice((*uint64)(unsafe.Pointer(&codes[start])), nPairs)

	pi := 0
	for ; pi+3 < nPairs; pi += 4 {
		s := u64[pi : pi+4 : pi+4]
		w0, w1, w2, w3 := s[0], s[1], s[2], s[3]
		if (w0^hot64)|(w1^hot64)|(w2^hot64)|(w3^hot64) == 0 {
			continue
		}
		if w0 != hot64 {
			c0, c1 := uint32(w0), uint32(w0>>32)
			if c0 != hot {
				if uc := uint64(c0); uc < uDict {
					wi := uc >> 6
					bit := uint64(1) << (uc & 63)
					if w := seenBits[wi]; w&bit == 0 {
						seenBits[wi] = w | bit
						newCodes = append(newCodes, c0)
					}
				}
				if c0 == c1 {
					hot = c0
					hot64 = w0
					goto afterW0
				}
			}
			if c1 != hot {
				if uc := uint64(c1); uc < uDict {
					wi := uc >> 6
					bit := uint64(1) << (uc & 63)
					if w := seenBits[wi]; w&bit == 0 {
						seenBits[wi] = w | bit
						newCodes = append(newCodes, c1)
					}
				}
			}
		}
	afterW0:
		if w1 != hot64 {
			c0, c1 := uint32(w1), uint32(w1>>32)
			if c0 != hot {
				if uc := uint64(c0); uc < uDict {
					wi := uc >> 6
					bit := uint64(1) << (uc & 63)
					if w := seenBits[wi]; w&bit == 0 {
						seenBits[wi] = w | bit
						newCodes = append(newCodes, c0)
					}
				}
				if c0 == c1 {
					hot = c0
					hot64 = w1
					goto afterW1
				}
			}
			if c1 != hot {
				if uc := uint64(c1); uc < uDict {
					wi := uc >> 6
					bit := uint64(1) << (uc & 63)
					if w := seenBits[wi]; w&bit == 0 {
						seenBits[wi] = w | bit
						newCodes = append(newCodes, c1)
					}
				}
			}
		}
	afterW1:
		if w2 != hot64 {
			c0, c1 := uint32(w2), uint32(w2>>32)
			if c0 != hot {
				if uc := uint64(c0); uc < uDict {
					wi := uc >> 6
					bit := uint64(1) << (uc & 63)
					if w := seenBits[wi]; w&bit == 0 {
						seenBits[wi] = w | bit
						newCodes = append(newCodes, c0)
					}
				}
				if c0 == c1 {
					hot = c0
					hot64 = w2
					goto afterW2
				}
			}
			if c1 != hot {
				if uc := uint64(c1); uc < uDict {
					wi := uc >> 6
					bit := uint64(1) << (uc & 63)
					if w := seenBits[wi]; w&bit == 0 {
						seenBits[wi] = w | bit
						newCodes = append(newCodes, c1)
					}
				}
			}
		}
	afterW2:
		if w3 != hot64 {
			c0, c1 := uint32(w3), uint32(w3>>32)
			if c0 != hot {
				if uc := uint64(c0); uc < uDict {
					wi := uc >> 6
					bit := uint64(1) << (uc & 63)
					if w := seenBits[wi]; w&bit == 0 {
						seenBits[wi] = w | bit
						newCodes = append(newCodes, c0)
					}
				}
				if c0 == c1 {
					hot = c0
					hot64 = w3
					continue
				}
			}
			if c1 != hot {
				if uc := uint64(c1); uc < uDict {
					wi := uc >> 6
					bit := uint64(1) << (uc & 63)
					if w := seenBits[wi]; w&bit == 0 {
						seenBits[wi] = w | bit
						newCodes = append(newCodes, c1)
					}
				}
			}
		}
	}
	for i := start + pi*2; i < n; i++ {
		c := codes[i]
		if c != hot {
			if uc := uint64(c); uc < uDict {
				wi := uc >> 6
				bit := uint64(1) << (uc & 63)
				if w := seenBits[wi]; w&bit == 0 {
					seenBits[wi] = w | bit
					newCodes = append(newCodes, c)
				}
			}
		}
	}
	return newCodes
}

// collectGlobalStrDistinctNewCodesBits marks distinct dictionary codes in an
// L1-resident []uint64 bitset (8x smaller than []uint8) and appends newly-seen
// codes to newCodes, using a 4-wide XOR/OR run-skip on dense non-null scans.
func collectGlobalStrDistinctNewCodesBits[C ~int64 | ~uint32](
	codes []C,
	col *collections.ProjectedColumnSlice,
	batchRows int,
	vis []bool,
	nullable bool,
	filtered bool,
	matched []int,
	seenBits []uint64,
	dictLen int,
	newCodes []uint32,
) []uint32 {
	uDict := uint64(dictLen)
	if filtered {
		if !nullable {
			var prevCode C
			hasPrev := false
			for _, r := range matched {
				c := codes[r]
				if hasPrev && c == prevCode {
					continue
				}
				prevCode = c
				hasPrev = true
				if uc := uint64(c); uc < uDict {
					wi := uc >> 6
					bit := uint64(1) << (uc & 63)
					if w := seenBits[wi]; w&bit == 0 {
						seenBits[wi] = w | bit
						newCodes = append(newCodes, uint32(uc))
					}
				}
			}
		} else {
			var prevCode C
			hasPrev := false
			for _, r := range matched {
				if columnarRowIsNullOrMissing(col, r) {
					continue
				}
				c := codes[r]
				if hasPrev && c == prevCode {
					continue
				}
				prevCode = c
				hasPrev = true
				if uc := uint64(c); uc < uDict {
					wi := uc >> 6
					bit := uint64(1) << (uc & 63)
					if w := seenBits[wi]; w&bit == 0 {
						seenBits[wi] = w | bit
						newCodes = append(newCodes, uint32(uc))
					}
				}
			}
		}
		return newCodes
	}
	if !nullable && vis == nil {
		n := len(codes)
		if n > 0 {
			prev := ^codes[0]
			i := 0
			for ; i+3 < n; i += 4 {
				s := codes[i : i+4 : i+4]
				c0, c1, c2, c3 := s[0], s[1], s[2], s[3]
				if (c0^prev)|(c1^prev)|(c2^prev)|(c3^prev) == 0 {
					continue
				}
				if c0 != prev {
					prev = c0
					if uc := uint64(c0); uc < uDict {
						wi := uc >> 6
						bit := uint64(1) << (uc & 63)
						if w := seenBits[wi]; w&bit == 0 {
							seenBits[wi] = w | bit
							newCodes = append(newCodes, uint32(uc))
						}
					}
				}
				if c1 != prev {
					prev = c1
					if uc := uint64(c1); uc < uDict {
						wi := uc >> 6
						bit := uint64(1) << (uc & 63)
						if w := seenBits[wi]; w&bit == 0 {
							seenBits[wi] = w | bit
							newCodes = append(newCodes, uint32(uc))
						}
					}
				}
				if c2 != prev {
					prev = c2
					if uc := uint64(c2); uc < uDict {
						wi := uc >> 6
						bit := uint64(1) << (uc & 63)
						if w := seenBits[wi]; w&bit == 0 {
							seenBits[wi] = w | bit
							newCodes = append(newCodes, uint32(uc))
						}
					}
				}
				if c3 != prev {
					prev = c3
					if uc := uint64(c3); uc < uDict {
						wi := uc >> 6
						bit := uint64(1) << (uc & 63)
						if w := seenBits[wi]; w&bit == 0 {
							seenBits[wi] = w | bit
							newCodes = append(newCodes, uint32(uc))
						}
					}
				}
			}
			for ; i < n; i++ {
				c := codes[i]
				if c != prev {
					prev = c
					if uc := uint64(c); uc < uDict {
						wi := uc >> 6
						bit := uint64(1) << (uc & 63)
						if w := seenBits[wi]; w&bit == 0 {
							seenBits[wi] = w | bit
							newCodes = append(newCodes, uint32(uc))
						}
					}
				}
			}
		}
		return newCodes
	}
	var prevCode C
	hasPrev := false
	for r := 0; r < batchRows; r++ {
		if (vis != nil && !vis[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
			continue
		}
		c := codes[r]
		if hasPrev && c == prevCode {
			continue
		}
		prevCode = c
		hasPrev = true
		if uc := uint64(c); uc < uDict {
			wi := uc >> 6
			bit := uint64(1) << (uc & 63)
			if w := seenBits[wi]; w&bit == 0 {
				seenBits[wi] = w | bit
				newCodes = append(newCodes, uint32(uc))
			}
		}
	}
	return newCodes
}
