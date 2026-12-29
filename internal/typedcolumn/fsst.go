package typedcolumn

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
)

// FSSTEscape is the reserved escape code (255) followed by one literal byte.
const FSSTEscape byte = 255

// FSSTMaxSymbols is the maximum number of 1..8-byte symbols in an FSST table.
const FSSTMaxSymbols = 255

// FSSTTable holds up to 255 variable-length (1..8 byte) compression symbols
// (Boncz, Neumann, Leis, VLDB 2020). Code c < Count expands to Symbols[c][:Lens[c]];
// code 255 escapes the next literal byte.
type FSSTTable struct {
	Count   uint8
	Lens    [FSSTMaxSymbols]uint8
	Symbols [FSSTMaxSymbols][8]byte
}

const fsstHashBuckets = 1024

func fsstHash2(p16 uint16) uint32 {
	return (uint32(p16) * 2654435761) >> 22
}

// FSSTEncodeIndex is a compact, cache-friendly lookup index for fast
// longest-match FSST encoding.
type FSSTEncodeIndex struct {
	short1 [256]uint8
	hStart [fsstHashBuckets]uint8
	hCnt   [fsstHashBuckets]uint8
	vals   [FSSTMaxSymbols]uint64
	masks  [FSSTMaxSymbols]uint64
	ids    [FSSTMaxSymbols]uint8
	lens   [FSSTMaxSymbols]uint8
}

// BuildIndex builds a reusable encode index from t using stack-only storage
// (zero heap allocations), grouping len>=2 symbols into a 1024-bucket 2-byte
// prefix hash table ordered longest-first then lowest-id-first, with O(1)
// 1-byte fallback in short1.
func (t *FSSTTable) BuildIndex() FSSTEncodeIndex {
	var ix FSSTEncodeIndex
	for i := range ix.short1 {
		ix.short1[i] = FSSTEscape
	}
	if t == nil || t.Count == 0 {
		return ix
	}

	// Pass 1: populate short1 (lowest-id 1-byte symbol per byte) and count
	// len>=2 symbols per 2-byte prefix hash bucket.
	for id := 0; id < int(t.Count); id++ {
		l := t.Lens[id]
		if l == 0 || l > 8 {
			continue
		}
		if l == 1 {
			b0 := t.Symbols[id][0]
			if ix.short1[b0] == FSSTEscape {
				ix.short1[b0] = uint8(id)
			}
			continue
		}
		p16 := binary.LittleEndian.Uint16(t.Symbols[id][:2])
		ix.hCnt[fsstHash2(p16)]++
	}

	// Prefix sum into hStart and per-bucket scatter cursor.
	var writePos [fsstHashBuckets]uint8
	var pos uint8
	for h := 0; h < fsstHashBuckets; h++ {
		ix.hStart[h] = pos
		writePos[h] = pos
		pos += ix.hCnt[h]
	}

	// Pass 2: scatter len>=2 symbols into packed parallel arrays.
	for id := 0; id < int(t.Count); id++ {
		l := t.Lens[id]
		if l < 2 || l > 8 {
			continue
		}
		p16 := binary.LittleEndian.Uint16(t.Symbols[id][:2])
		h := fsstHash2(p16)
		p := writePos[h]
		writePos[h] = p + 1

		mask := ^uint64(0) >> (64 - 8*uint(l))
		ix.vals[p] = binary.LittleEndian.Uint64(t.Symbols[id][:]) & mask
		ix.masks[p] = mask
		ix.ids[p] = uint8(id)
		ix.lens[p] = l
	}

	// Pass 3: in-place insertion sort each bucket by (len desc, id asc).
	for h := 0; h < fsstHashBuckets; h++ {
		cnt := int(ix.hCnt[h])
		if cnt <= 1 {
			continue
		}
		start := int(ix.hStart[h])
		end := start + cnt
		for i := start + 1; i < end; i++ {
			v := ix.vals[i]
			m := ix.masks[i]
			id := ix.ids[i]
			l := ix.lens[i]
			j := i - 1
			for j >= start && (ix.lens[j] < l || (ix.lens[j] == l && ix.ids[j] > id)) {
				ix.vals[j+1] = ix.vals[j]
				ix.masks[j+1] = ix.masks[j]
				ix.ids[j+1] = ix.ids[j]
				ix.lens[j+1] = ix.lens[j]
				j--
			}
			ix.vals[j+1] = v
			ix.masks[j+1] = m
			ix.ids[j+1] = id
			ix.lens[j+1] = l
		}
	}
	return ix
}

// TrainFSST trains an FSSTTable on a slice of sample strings (capped at 256 KiB
// total sample bytes) using multi-generation greedy symbol selection.
func TrainFSST(samples [][]byte) FSSTTable {
	const maxSampleBytes = 256 << 10
	sampled := make([][]byte, 0, len(samples))
	totalBytes := 0
	for _, s := range samples {
		if len(s) == 0 {
			continue
		}
		if totalBytes+len(s) > maxSampleBytes {
			if totalBytes == 0 {
				sampled = append(sampled, s[:maxSampleBytes])
				totalBytes = maxSampleBytes
			}
			break
		}
		sampled = append(sampled, s)
		totalBytes += len(s)
	}
	if totalBytes == 0 {
		return FSSTTable{}
	}

	type symKey struct {
		len uint8
		buf [8]byte
	}
	var tbl FSSTTable

	// 5 generations of greedy symbol refinement (standard FSST training schedule).
	const generations = 5
	counts := make(map[symKey]int, 1024)
	for gen := 0; gen < generations; gen++ {
		ix := tbl.BuildIndex()
		clear(counts)

		for _, s := range sampled {
			i := 0
			var prevKey symKey
			hasPrev := false
			for i < len(s) {
				var cur symKey
				if id, l, ok := matchFSSTSymbol(&ix, s[i:]); ok {
					cur.len = l
					copy(cur.buf[:], tbl.Symbols[id][:l])
					i += int(l)
				} else {
					cur.len = 1
					cur.buf[0] = s[i]
					i++
				}
				counts[cur]++
				if hasPrev && int(prevKey.len)+int(cur.len) <= 8 {
					var merged symKey
					merged.len = prevKey.len + cur.len
					copy(merged.buf[:prevKey.len], prevKey.buf[:prevKey.len])
					copy(merged.buf[prevKey.len:merged.len], cur.buf[:cur.len])
					counts[merged]++
				}
				prevKey = cur
				hasPrev = true
			}
		}

		type scoredSym struct {
			key   symKey
			gain  int
			count int
		}
		cands := make([]scoredSym, 0, len(counts))
		for k, cnt := range counts {
			gain := cnt * int(k.len)
			if k.len == 1 {
				// Single-byte symbol saves 1 byte vs 2-byte escape sequence.
				gain = cnt
			}
			if gain > 0 {
				cands = append(cands, scoredSym{key: k, gain: gain, count: cnt})
			}
		}
		sort.Slice(cands, func(i, j int) bool {
			if cands[i].gain != cands[j].gain {
				return cands[i].gain > cands[j].gain
			}
			if cands[i].key.len != cands[j].key.len {
				return cands[i].key.len > cands[j].key.len
			}
			for b := 0; b < 8; b++ {
				if cands[i].key.buf[b] != cands[j].key.buf[b] {
					return cands[i].key.buf[b] < cands[j].key.buf[b]
				}
			}
			return false
		})

		limit := FSSTMaxSymbols
		if len(cands) < limit {
			limit = len(cands)
		}
		var next FSSTTable
		next.Count = uint8(limit)
		for idx := 0; idx < limit; idx++ {
			next.Lens[idx] = cands[idx].key.len
			next.Symbols[idx] = cands[idx].key.buf
		}
		tbl = next
	}
	return tbl
}

func matchFSSTSymbol(ix *FSSTEncodeIndex, rem []byte) (uint8, uint8, bool) {
	remLen := len(rem)
	if remLen == 0 {
		return 0, 0, false
	}
	if remLen >= 8 {
		word := binary.LittleEndian.Uint64(rem)
		h := fsstHash2(uint16(word))
		if cnt := int(ix.hCnt[h]); cnt > 0 {
			start := int(ix.hStart[h])
			end := start + cnt
			for j := start; j < end; j++ {
				if (word & ix.masks[j]) == ix.vals[j] {
					return ix.ids[j], ix.lens[j], true
				}
			}
		}
		if id := ix.short1[byte(word)]; id != FSSTEscape {
			return id, 1, true
		}
		return 0, 0, false
	}
	if remLen >= 2 {
		var word uint64
		for k := 0; k < remLen; k++ {
			word |= uint64(rem[k]) << (8 * uint(k))
		}
		h := fsstHash2(uint16(word))
		if cnt := int(ix.hCnt[h]); cnt > 0 {
			start := int(ix.hStart[h])
			end := start + cnt
			for j := start; j < end; j++ {
				if int(ix.lens[j]) <= remLen && (word&ix.masks[j]) == ix.vals[j] {
					return ix.ids[j], ix.lens[j], true
				}
			}
		}
	}
	if id := ix.short1[rem[0]]; id != FSSTEscape {
		return id, 1, true
	}
	return 0, 0, false
}

// EncodeInto compresses src using t and ix, appending to dst and returning the
// extended slice. Worst-case output length is 2*len(src).
func (t *FSSTTable) EncodeInto(ix *FSSTEncodeIndex, dst, src []byte) []byte {
	n := len(src)
	if n == 0 {
		return dst
	}
	base := len(dst)
	need := base + n*2
	if cap(dst) < need {
		grown := make([]byte, base, need)
		copy(grown, dst)
		dst = grown
	}
	out := dst[:need]
	outPos := base

	i := 0
	limit := n - 8
	for i <= limit {
		word := binary.LittleEndian.Uint64(src[i:])
		h := fsstHash2(uint16(word))
		if cnt := int(ix.hCnt[h]); cnt > 0 {
			start := int(ix.hStart[h])
			end := start + cnt
			matched := false
			for j := start; j < end; j++ {
				if (word & ix.masks[j]) == ix.vals[j] {
					out[outPos] = ix.ids[j]
					outPos++
					i += int(ix.lens[j])
					matched = true
					break
				}
			}
			if matched {
				continue
			}
		}
		b0 := byte(word)
		if id := ix.short1[b0]; id != FSSTEscape {
			out[outPos] = id
			outPos++
		} else {
			out[outPos] = FSSTEscape
			out[outPos+1] = b0
			outPos += 2
		}
		i++
	}

	for i < n {
		remLen := n - i
		if remLen >= 2 {
			var word uint64
			for k := 0; k < remLen; k++ {
				word |= uint64(src[i+k]) << (8 * uint(k))
			}
			h := fsstHash2(uint16(word))
			if cnt := int(ix.hCnt[h]); cnt > 0 {
				start := int(ix.hStart[h])
				end := start + cnt
				matched := false
				for j := start; j < end; j++ {
					l := int(ix.lens[j])
					if l <= remLen && (word&ix.masks[j]) == ix.vals[j] {
						out[outPos] = ix.ids[j]
						outPos++
						i += l
						matched = true
						break
					}
				}
				if matched {
					continue
				}
			}
		}
		b0 := src[i]
		if id := ix.short1[b0]; id != FSSTEscape {
			out[outPos] = id
			outPos++
		} else {
			out[outPos] = FSSTEscape
			out[outPos+1] = b0
			outPos += 2
		}
		i++
	}
	return out[:outPos]
}

// DecodeInto expands FSST-encoded bytes src using t, appending to dst.
// Returns an error on truncated escape sequences or out-of-range symbol codes.
func (t *FSSTTable) DecodeInto(dst, src []byte) ([]byte, error) {
	return t.DecodeIntoBounded(dst, src, math.MaxInt)
}

// growFSSTDecodeBuf grows out (which has len(out) == cap(out)) to hold at least
// pos + minNeed + 8 bytes while preserving out[:pos], returning a full-capacity
// slice. Marked noinline to keep the decode hot path compact.
//
//go:noinline
func growFSSTDecodeBuf(out []byte, pos, minNeed int) []byte {
	need := pos + minNeed + 8
	if need < pos {
		need = math.MaxInt
	}
	newCap := cap(out) * 2
	if newCap < need {
		newCap = need
	}
	grown := make([]byte, newCap)
	copy(grown, out[:pos])
	return grown
}

//go:noinline
func fsstErrNegativeBudget() error {
	return errors.New("typedcolumn: fsst negative decode budget")
}

//go:noinline
func fsstErrBudget(maxBytes int) error {
	return fmt.Errorf("typedcolumn: fsst decoded entry exceeds budget=%d", maxBytes)
}

//go:noinline
func fsstErrTruncatedEscape() error {
	return errors.New("typedcolumn: fsst truncated escape sequence")
}

//go:noinline
func fsstErrCodeOutOfRange(code, count uint8) error {
	return fmt.Errorf("typedcolumn: fsst code=%d out of range count=%d", code, count)
}

//go:noinline
func fsstErrInvalidSymLen(code, l uint8) error {
	return fmt.Errorf("typedcolumn: invalid fsst symbol[%d] len=%d", code, l)
}

// decodeFSSTTail handles remaining bytes when within 8 bytes of cap(out) or
// maxPos, growing out safely when capacity is exhausted and re-entering the
// branchless 8-byte word-store loop whenever slack is available.
//
//go:noinline
func (t *FSSTTable) decodeFSSTTail(out, src []byte, pos, startLen, maxBytes int) ([]byte, error) {
	maxPos := math.MaxInt
	if maxBytes < math.MaxInt-startLen {
		maxPos = startLen + maxBytes
	}
	count := t.Count
	lens := &t.Lens
	syms := &t.Symbols
	for len(src) > 0 {
		code := src[0]
		if code < count {
			l := lens[code]
			if l-1 >= 8 {
				return nil, fsstErrInvalidSymLen(code, l)
			}
			li := int(l)
			if pos > maxPos-li {
				return nil, fsstErrBudget(maxBytes)
			}
			if pos <= len(out)-8 && pos <= maxPos-8 {
				word := binary.LittleEndian.Uint64(syms[code][:])
				binary.LittleEndian.PutUint64(out[pos:pos+8], word)
			} else if li <= len(out)-pos {
				copy(out[pos:pos+li], syms[code][:li])
			} else {
				out = growFSSTDecodeBuf(out, pos, li)
				if pos <= maxPos-8 {
					word := binary.LittleEndian.Uint64(syms[code][:])
					binary.LittleEndian.PutUint64(out[pos:pos+8], word)
				} else {
					copy(out[pos:pos+li], syms[code][:li])
				}
			}
			pos += li
			src = src[1:]
		} else if code == FSSTEscape {
			if len(src) < 2 {
				return nil, fsstErrTruncatedEscape()
			}
			if pos >= maxPos {
				return nil, fsstErrBudget(maxBytes)
			}
			if pos >= len(out) {
				out = growFSSTDecodeBuf(out, pos, 1)
			}
			out[pos] = src[1]
			pos++
			src = src[2:]
		} else {
			return nil, fsstErrCodeOutOfRange(code, count)
		}

		// Re-enter branchless word-store loop if we grew out and have slack.
		bound := len(out)
		if maxPos < bound {
			bound = maxPos
		}
		if bound-pos >= 8 && len(src) > 0 {
			w := out[pos:bound]
			wStart := len(w)
			for len(w) >= 8 && len(src) > 0 {
				c := src[0]
				if c < count {
					l := lens[c]
					if l-1 >= 8 {
						return nil, fsstErrInvalidSymLen(c, l)
					}
					binary.LittleEndian.PutUint64(w, binary.LittleEndian.Uint64(syms[c][:]))
					w = w[l:]
					src = src[1:]
					continue
				}
				if c == FSSTEscape {
					if len(src) < 2 {
						return nil, fsstErrTruncatedEscape()
					}
					w[0] = src[1]
					w = w[1:]
					src = src[2:]
					continue
				}
				return nil, fsstErrCodeOutOfRange(c, count)
			}
			pos += wStart - len(w)
		}
	}
	return out[:pos], nil
}

// DecodeIntoBounded expands FSST-encoded bytes src using t, appending to dst,
// and failing closed without exceeding maxBytes appended bytes.
func (t *FSSTTable) DecodeIntoBounded(dst, src []byte, maxBytes int) ([]byte, error) {
	n := len(src)
	if maxBytes <= 0 || n == 0 {
		if maxBytes < 0 {
			return nil, fsstErrNegativeBudget()
		}
		if n == 0 {
			return dst, nil
		}
		return nil, fsstErrBudget(maxBytes)
	}
	startLen := len(dst)
	remCap := cap(dst) - startLen
	// Conservative initial estimate: 2x input, clamped to maxBytes. Avoid
	// reallocating caller-provided exact-capacity buffers (e.g. dictionary arenas)
	// when cap(dst)-startLen already satisfies est.
	est := n * 2
	if est > maxBytes || est < n {
		est = maxBytes
	}
	var out []byte
	if remCap < est {
		out = growFSSTDecodeBuf(dst[:cap(dst)], startLen, est)
		remCap = len(out) - startLen
	} else {
		out = dst[:cap(dst)]
	}
	bound := len(out)
	if maxBytes < remCap {
		bound = startLen + maxBytes
	}

	pos := startLen
	i := 0
	if bound-pos >= 8 {
		count := t.Count
		lens := &t.Lens
		syms := &t.Symbols
		work := out[:bound]

		// 4-symbol unrolled branchless word-store fast path using plain integer
		// indices pos and i. All 4 symbol words are loaded before any store to
		// work (avoiding store-load aliasing stalls) and each l-1 < 8 check lets
		// Go's prove pass elide bounds checks on d[p1:], d[p2:], d[p3:].
		if n >= 4 && bound >= 32 {
			safe4 := bound - 32
			n4 := n - 4
			for uint(i) <= uint(n4) && uint(pos) <= uint(safe4) {
				for uint(i) <= uint(n4) && uint(pos) <= uint(safe4) {
					s4 := src[i : i+4]
					c0, c1, c2, c3 := s4[0], s4[1], s4[2], s4[3]
					if c0 >= count || c1 >= count || c2 >= count || c3 >= count {
						break
					}
					l0, l1, l2, l3 := lens[c0], lens[c1], lens[c2], lens[c3]
					if l0-1 >= 8 || l1-1 >= 8 || l2-1 >= 8 || l3-1 >= 8 {
						break
					}
					w0 := binary.LittleEndian.Uint64(syms[c0][:])
					w1 := binary.LittleEndian.Uint64(syms[c1][:])
					w2 := binary.LittleEndian.Uint64(syms[c2][:])
					w3 := binary.LittleEndian.Uint64(syms[c3][:])
					p1 := int(l0)
					p2 := p1 + int(l1)
					l23 := int(l2) + int(l3)
					p3 := p2 + int(l2)
					d := (*[32]byte)(work[pos : pos+32])
					binary.LittleEndian.PutUint64(d[0:], w0)
					binary.LittleEndian.PutUint64(d[p1:], w1)
					binary.LittleEndian.PutUint64(d[p2:], w2)
					binary.LittleEndian.PutUint64(d[p3:], w3)
					pos += p2 + l23
					i += 4
				}
				if uint(i) > uint(n4) || uint(pos) > uint(safe4) {
					break
				}
				// Advance past the non-fast byte (escape or error) then resume 4-wide.
				code := src[i]
				if code < count {
					l := lens[code]
					if l-1 >= 8 {
						return nil, fsstErrInvalidSymLen(code, l)
					}
					binary.LittleEndian.PutUint64(work[pos:pos+8], binary.LittleEndian.Uint64(syms[code][:]))
					pos += int(l)
					i++
					continue
				}
				if code == FSSTEscape {
					work[pos] = src[i+1]
					pos++
					i += 2
					continue
				}
				return nil, fsstErrCodeOutOfRange(code, count)
			}
		}

		// 1-symbol branchless word-store fast path while pos+8 <= bound.
		safe1 := bound - 8
		for uint(i) < uint(n) && uint(pos) <= uint(safe1) {
			code := src[i]
			if code < count {
				l := lens[code]
				if l-1 >= 8 {
					return nil, fsstErrInvalidSymLen(code, l)
				}
				binary.LittleEndian.PutUint64(work[pos:pos+8], binary.LittleEndian.Uint64(syms[code][:]))
				pos += int(l)
				i++
				continue
			}
			if code == FSSTEscape {
				if i+1 >= n {
					return nil, fsstErrTruncatedEscape()
				}
				work[pos] = src[i+1]
				pos++
				i += 2
				continue
			}
			return nil, fsstErrCodeOutOfRange(code, count)
		}
		if i >= n {
			return out[:pos], nil
		}
	}

	return t.decodeFSSTTail(out, src[i:], pos, startLen, maxBytes)
}

// MarshalBinary serializes FSSTTable compactly: [count:1][lens:count][packed symbols].
func (t *FSSTTable) MarshalBinary() []byte {
	totalSymBytes := 0
	for i := 0; i < int(t.Count); i++ {
		totalSymBytes += int(t.Lens[i])
	}
	out := make([]byte, 0, 1+int(t.Count)+totalSymBytes)
	out = append(out, t.Count)
	for i := 0; i < int(t.Count); i++ {
		out = append(out, t.Lens[i])
	}
	for i := 0; i < int(t.Count); i++ {
		out = append(out, t.Symbols[i][:t.Lens[i]]...)
	}
	return out
}

// UnmarshalFSSTTable decodes a serialized FSSTTable, failing closed on corruption.
func UnmarshalFSSTTable(data []byte) (FSSTTable, error) {
	if len(data) < 1 {
		return FSSTTable{}, errors.New("typedcolumn: empty fsst table")
	}
	count := int(data[0])
	if count > FSSTMaxSymbols {
		return FSSTTable{}, fmt.Errorf("typedcolumn: fsst table count=%d exceeds max=%d", count, FSSTMaxSymbols)
	}
	if len(data) < 1+count {
		return FSSTTable{}, errors.New("typedcolumn: truncated fsst table lengths")
	}
	var tbl FSSTTable
	tbl.Count = uint8(count)
	off := 1 + count
	for i := 0; i < count; i++ {
		l := data[1+i]
		if l == 0 || l > 8 {
			return FSSTTable{}, fmt.Errorf("typedcolumn: invalid fsst symbol[%d] len=%d", i, l)
		}
		if off+int(l) > len(data) {
			return FSSTTable{}, errors.New("typedcolumn: truncated fsst table symbols")
		}
		tbl.Lens[i] = l
		copy(tbl.Symbols[i][:l], data[off:off+int(l)])
		off += int(l)
	}
	if off != len(data) {
		return FSSTTable{}, fmt.Errorf("typedcolumn: trailing fsst table bytes=%d", len(data)-off)
	}
	return tbl, nil
}

// DecodeFastInto expands src using 8-byte little-endian word stores into a
// pre-sized buffer for maximum decode throughput.
func (t *FSSTTable) DecodeFastInto(dst, src []byte) ([]byte, error) {
	if len(src) == 0 {
		return dst, nil
	}
	count := t.Count
	// Compute exact expanded length first to allocate once with 8-byte slack.
	expanded := 0
	for i := 0; i < len(src); {
		c := src[i]
		i++
		if c == FSSTEscape {
			if i >= len(src) {
				return nil, errors.New("typedcolumn: fsst truncated escape sequence")
			}
			expanded++
			i++
			continue
		}
		if c >= count {
			return nil, fmt.Errorf("typedcolumn: fsst code=%d out of range count=%d", c, count)
		}
		l := int(t.Lens[c])
		if l == 0 || l > 8 {
			return nil, fmt.Errorf("typedcolumn: invalid fsst symbol[%d] len=%d", c, l)
		}
		expanded += l
	}
	base := len(dst)
	need := base + expanded + 8
	if cap(dst) < need {
		grown := make([]byte, base, need)
		copy(grown, dst)
		dst = grown
	}
	buf := dst[:need]
	pos := base
	for i := 0; i < len(src); {
		c := src[i]
		i++
		if c == FSSTEscape {
			buf[pos] = src[i]
			pos++
			i++
			continue
		}
		word := binary.LittleEndian.Uint64(t.Symbols[c][:])
		binary.LittleEndian.PutUint64(buf[pos:pos+8], word)
		pos += int(t.Lens[c])
	}
	return buf[:base+expanded], nil
}
