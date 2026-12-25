package valuelog

import (
	"sync"
	"sync/atomic"
)

const (
	// LeafFrameMaxInlineExpectedLen is the largest expectedLen (HeaderSize - 4 +
	// bodyLen) packed directly into the low 24 bits of LeafFrameIndex.meta.
	// Values >= 0x00FFFFFF use the leafFrameLen24Overflow sentinel and spill into
	// LeafFrameIndex.lenOverflow.
	LeafFrameMaxInlineExpectedLen uint32 = 0x00FFFFFE

	leafFrameLen24Mask     uint32 = 0x00FFFFFF
	leafFrameLen24Overflow uint32 = 0x00FFFFFF
	leafFrameK8Shift       uint32 = 24
)

// LeafFrameMeta describes a single leaf-log frame or ungrouped record at a
// known record payload offset (recordStart + 4).
type LeafFrameMeta struct {
	ExpectedLen uint32 // HeaderSize - 4 + bodyLen (record length excluding 4-byte CRC)
	K           uint8  // Effective sub-record count: 1 for ungrouped or grouped K=1..255
	Grouped     bool   // false when wire k8 == 0 (ungrouped); true when wire k8 in 1..255
}

// PhysicalLen returns the total on-disk record byte size including its 4-byte CRC.
func (m LeafFrameMeta) PhysicalLen() uint32 {
	if m.ExpectedLen > ^uint32(0)-4 {
		return ^uint32(0)
	}
	return m.ExpectedLen + 4
}

// RawK8 returns the compact TLGI v2 k8 byte: 0 for ungrouped records and
// 1..255 for grouped frames.
func (m LeafFrameMeta) RawK8() uint8 {
	if !m.Grouped {
		return 0
	}
	return m.K
}

// ByteShare returns the deterministic physical byte attribution for subIdx
// within this frame or ungrouped record.
func (m LeafFrameMeta) ByteShare(subIdx uint8) (uint32, bool) {
	if m.ExpectedLen == 0 || m.ExpectedLen > ^uint32(0)-4 {
		return 0, false
	}
	k := m.K
	if !m.Grouped {
		k = 1
	}
	return UniformGroupedFrameByteShare(m.ExpectedLen+4, k, subIdx)
}

// UniformGroupedFrameByteShare attributes physicalLen deterministically across
// k grouped sub-records [0..k-1] with exact sum conservation whenever
// physicalLen >= uint32(k), clamping synthetic sub-byte shares to at least 1.
func UniformGroupedFrameByteShare(physicalLen uint32, k uint8, subIdx uint8) (uint32, bool) {
	if k == 0 || subIdx >= k || physicalLen == 0 {
		return 0, false
	}
	p := uint64(physicalLen)
	ku := uint64(k)
	hi := (p * (uint64(subIdx) + 1)) / ku
	lo := (p * uint64(subIdx)) / ku
	share := uint32(hi - lo)
	if share == 0 {
		share = 1
	}
	return share, true
}

// IsFastBlockCodecFrameHeader reports whether a grouped frame header represents
// an uncompressed grouped frame or a fast block/dict codec eligible for dense
// ZSTD upgrade (Snappy, LZ4, or MinLZ).
func IsFastBlockCodecFrameHeader(header FrameHeader) bool {
	if header.Version != FrameVersion {
		return false
	}
	if header.Flags&FrameFlagCompressed == 0 {
		return true
	}
	switch BlockCodec(header.Reserved) {
	case BlockCodecSnappy, BlockCodecLZ4, BlockCodecMinLZ:
		return true
	default:
		return false
	}
}

type leafFrameHighOffsetSpan struct {
	startIdx int
	high32   uint32
}

// LeafFrameIndex is a compact 8-byte-per-frame per-segment directory bound to a
// *File. Active writable segments synchronize concurrent appends and lookups
// via RWMutex; sealed immutable snapshots created via Seal() serve lock-free
// zero-allocation binary-search lookups.
type LeafFrameIndex struct {
	mu                   sync.RWMutex
	offsets              []uint32
	meta                 []uint32
	lenOverflow          map[uint64]uint32
	highOffsets          []leafFrameHighOffsetSpan
	unknownCodecOffsets  map[uint64]struct{}
	unknownKOffsets      map[uint64]struct{}
	hasFastBlockCodec    atomic.Bool
	codecObserved        atomic.Bool
	hasUnknownCodecFrame atomic.Bool
	hasUnknownKFrame     atomic.Bool
	bornSealed           bool
}

// NewLeafFrameIndex constructs an empty mutable LeafFrameIndex.
func NewLeafFrameIndex() *LeafFrameIndex {
	return &LeafFrameIndex{}
}

// NewLeafFrameIndexWithCapacity constructs a mutable LeafFrameIndex with
// preallocated capacity for capHint frames.
func NewLeafFrameIndexWithCapacity(capHint int) *LeafFrameIndex {
	if capHint <= 0 {
		return &LeafFrameIndex{}
	}
	return &LeafFrameIndex{
		offsets: make([]uint32, 0, capHint),
		meta:    make([]uint32, 0, capHint),
	}
}

func packLeafFrameMetaWord(expectedLen uint32, k8 uint8) uint32 {
	len24 := expectedLen
	if len24 >= leafFrameLen24Overflow {
		len24 = leafFrameLen24Overflow
	}
	return (uint32(k8) << leafFrameK8Shift) | len24
}

func (idx *LeafFrameIndex) cloneWithSealed(sealed bool) *LeafFrameIndex {
	if idx == nil {
		return nil
	}
	if !idx.bornSealed {
		idx.mu.RLock()
		defer idx.mu.RUnlock()
	}
	cp := &LeafFrameIndex{
		offsets:    make([]uint32, len(idx.offsets)),
		meta:       make([]uint32, len(idx.meta)),
		bornSealed: sealed,
	}
	copy(cp.offsets, idx.offsets)
	copy(cp.meta, idx.meta)
	if len(idx.lenOverflow) > 0 {
		cp.lenOverflow = make(map[uint64]uint32, len(idx.lenOverflow))
		for k, v := range idx.lenOverflow {
			cp.lenOverflow[k] = v
		}
	}
	if len(idx.highOffsets) > 0 {
		cp.highOffsets = make([]leafFrameHighOffsetSpan, len(idx.highOffsets))
		copy(cp.highOffsets, idx.highOffsets)
	}
	if len(idx.unknownCodecOffsets) > 0 {
		cp.unknownCodecOffsets = make(map[uint64]struct{}, len(idx.unknownCodecOffsets))
		for k := range idx.unknownCodecOffsets {
			cp.unknownCodecOffsets[k] = struct{}{}
		}
	}
	if len(idx.unknownKOffsets) > 0 {
		cp.unknownKOffsets = make(map[uint64]struct{}, len(idx.unknownKOffsets))
		for k := range idx.unknownKOffsets {
			cp.unknownKOffsets[k] = struct{}{}
		}
	}
	if idx.hasFastBlockCodec.Load() {
		cp.hasFastBlockCodec.Store(true)
	}
	if idx.codecObserved.Load() {
		cp.codecObserved.Store(true)
	}
	if idx.hasUnknownCodecFrame.Load() {
		cp.hasUnknownCodecFrame.Store(true)
	}
	if idx.hasUnknownKFrame.Load() {
		cp.hasUnknownKFrame.Store(true)
	}
	return cp
}

// Seal returns an immutable snapshot of idx whose Lookups execute without mutex
// contention. If idx was already sealed, Seal returns idx directly.
func (idx *LeafFrameIndex) Seal() *LeafFrameIndex {
	if idx == nil || idx.bornSealed {
		return idx
	}
	return idx.cloneWithSealed(true)
}

// IsSealed reports whether idx is an immutable sealed snapshot.
func (idx *LeafFrameIndex) IsSealed() bool {
	return idx != nil && idx.bornSealed
}

func (idx *LeafFrameIndex) high32AtLocked(i int) uint32 {
	if len(idx.highOffsets) == 0 {
		return 0
	}
	high := uint32(0)
	for _, span := range idx.highOffsets {
		if i < span.startIdx {
			break
		}
		high = span.high32
	}
	return high
}

func (idx *LeafFrameIndex) fullOffsetAtLocked(i int) uint64 {
	return (uint64(idx.high32AtLocked(i)) << 32) | uint64(idx.offsets[i])
}

func (idx *LeafFrameIndex) expectedLenAtLocked(i int, fullOffset uint64) (uint32, bool) {
	m := idx.meta[i]
	len24 := m & leafFrameLen24Mask
	if len24 == leafFrameLen24Overflow {
		full, ok := idx.lenOverflow[fullOffset]
		if !ok || full == 0 {
			return 0, false
		}
		return full, true
	}
	if len24 == 0 {
		return 0, false
	}
	return len24, true
}

// searchLocked returns (index, true) when offset exists in idx, or
// (insertIndex, false) where offset should be inserted to maintain strict
// ascending 64-bit order.
func (idx *LeafFrameIndex) searchLocked(offset uint64) (int, bool) {
	n := len(idx.offsets)
	if n == 0 {
		return 0, false
	}
	wantHigh := uint32(offset >> 32)
	wantLow := uint32(offset)

	if len(idx.highOffsets) == 0 {
		if wantHigh != 0 {
			return n, false
		}
		lo, hi := 0, n
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if idx.offsets[mid] < wantLow {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		return lo, lo < n && idx.offsets[lo] == wantLow
	}

	var subLo, subHi int
	if wantHigh == 0 {
		subLo = 0
		subHi = idx.highOffsets[0].startIdx
	} else {
		foundSpan := -1
		for s, span := range idx.highOffsets {
			if span.high32 == wantHigh {
				foundSpan = s
				break
			}
			if span.high32 > wantHigh {
				return span.startIdx, false
			}
		}
		if foundSpan < 0 {
			return n, false
		}
		subLo = idx.highOffsets[foundSpan].startIdx
		if foundSpan+1 < len(idx.highOffsets) {
			subHi = idx.highOffsets[foundSpan+1].startIdx
		} else {
			subHi = n
		}
	}
	lo, hi := subLo, subHi
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if idx.offsets[mid] < wantLow {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, lo < subHi && idx.offsets[lo] == wantLow
}

// NoteAppendedLeafFrame records an appended leaf frame (k8 in 1..255) or
// ungrouped record (k8 == 0) with authoritative fast-block-codec presence.
func (idx *LeafFrameIndex) NoteAppendedLeafFrame(offset uint64, expectedLen uint32, k8 uint8, fastBlockCodec bool) bool {
	return idx.noteFrame(offset, expectedLen, k8, fastBlockCodec, true, true)
}

// NoteAppendedLeafLengthHint records a fallback length/K hint when K is known
// (e.g. a complete grouped run or known-ungrouped record) while codec metadata
// was not observed directly at the writer. It never clobbers an authoritative
// k8 or fastBlockCodec flag already recorded for the same offset.
func (idx *LeafFrameIndex) NoteAppendedLeafLengthHint(offset uint64, expectedLen uint32, k8 uint8) bool {
	return idx.noteFrame(offset, expectedLen, k8, false, false, true)
}

// NoteAppendedLeafUnknownKHint records a length-only hint whose grouped sub-leaf
// count K is unknown (e.g. a single sub-pointer of a grouped frame). Lookup on
// an unknown-K entry fails closed (returning ok == false instead of fabricating
// Grouped=false, K=1) and marks AuthoritativeKKnown() == false until upgraded
// by the writer observer or a 32-byte header-hop scan.
func (idx *LeafFrameIndex) NoteAppendedLeafUnknownKHint(offset uint64, expectedLen uint32) bool {
	return idx.noteFrame(offset, expectedLen, 0, false, false, false)
}

func (idx *LeafFrameIndex) noteFrame(offset uint64, expectedLen uint32, k8 uint8, fastBlockCodec bool, codecKnown bool, kKnown bool) bool {
	if idx == nil || idx.bornSealed || expectedLen == 0 {
		return false
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()

	if codecKnown {
		idx.codecObserved.Store(true)
		if fastBlockCodec {
			idx.hasFastBlockCodec.Store(true)
		}
	}

	n := len(idx.offsets)
	wantHigh := uint32(offset >> 32)
	wantLow := uint32(offset)

	// Fast path: strictly ascending append at tail.
	if n == 0 || idx.fullOffsetAtLocked(n-1) < offset {
		if wantHigh > 0 {
			lastHigh := uint32(0)
			if len(idx.highOffsets) > 0 {
				lastHigh = idx.highOffsets[len(idx.highOffsets)-1].high32
			}
			if wantHigh != lastHigh {
				idx.highOffsets = append(idx.highOffsets, leafFrameHighOffsetSpan{
					startIdx: n,
					high32:   wantHigh,
				})
			}
		}
		storedK8 := k8
		if !kKnown {
			storedK8 = 0
		}
		idx.offsets = append(idx.offsets, wantLow)
		idx.meta = append(idx.meta, packLeafFrameMetaWord(expectedLen, storedK8))
		if expectedLen >= leafFrameLen24Overflow {
			if idx.lenOverflow == nil {
				idx.lenOverflow = make(map[uint64]uint32, 4)
			}
			idx.lenOverflow[offset] = expectedLen
		}
		if !codecKnown {
			if idx.unknownCodecOffsets == nil {
				idx.unknownCodecOffsets = make(map[uint64]struct{}, 4)
			}
			idx.unknownCodecOffsets[offset] = struct{}{}
			idx.hasUnknownCodecFrame.Store(true)
		}
		if !kKnown {
			if idx.unknownKOffsets == nil {
				idx.unknownKOffsets = make(map[uint64]struct{}, 4)
			}
			idx.unknownKOffsets[offset] = struct{}{}
			idx.hasUnknownKFrame.Store(true)
		}
		return true
	}

	pos, found := idx.searchLocked(offset)
	if found {
		curLen, _ := idx.expectedLenAtLocked(pos, offset)
		curK8 := uint8(idx.meta[pos] >> leafFrameK8Shift)
		_, curWasUnknownK := idx.unknownKOffsets[offset]
		upgraded := false

		if codecKnown && len(idx.unknownCodecOffsets) > 0 {
			if _, wasUnknown := idx.unknownCodecOffsets[offset]; wasUnknown {
				delete(idx.unknownCodecOffsets, offset)
				idx.hasUnknownCodecFrame.Store(len(idx.unknownCodecOffsets) > 0)
				upgraded = true
			}
		}
		if kKnown && curWasUnknownK {
			delete(idx.unknownKOffsets, offset)
			idx.hasUnknownKFrame.Store(len(idx.unknownKOffsets) > 0)
			upgraded = true
		}

		newK8 := k8
		if !kKnown {
			// Never overwrite an already-known K with an unknown-K hint.
			newK8 = curK8
		} else if !codecKnown && newK8 == 0 && curK8 != 0 && !curWasUnknownK {
			// Preserve an already-recorded grouped K when a later non-codec
			// k8==0 hint arrives.
			newK8 = curK8
		}

		if curLen == expectedLen && curK8 == newK8 {
			return upgraded
		}
		idx.meta[pos] = packLeafFrameMetaWord(expectedLen, newK8)
		if expectedLen >= leafFrameLen24Overflow {
			if idx.lenOverflow == nil {
				idx.lenOverflow = make(map[uint64]uint32, 4)
			}
			idx.lenOverflow[offset] = expectedLen
		} else if idx.lenOverflow != nil {
			delete(idx.lenOverflow, offset)
		}
		return true
	}

	// Out-of-order insert at pos: update highOffsets spans first.
	hasWantHighSpan := false
	insertSpanAt := len(idx.highOffsets)
	for s := range idx.highOffsets {
		spanHigh := idx.highOffsets[s].high32
		if spanHigh == wantHigh {
			hasWantHighSpan = true
			if pos < idx.highOffsets[s].startIdx {
				idx.highOffsets[s].startIdx = pos
			}
		} else if spanHigh > wantHigh {
			if insertSpanAt == len(idx.highOffsets) {
				insertSpanAt = s
			}
			if idx.highOffsets[s].startIdx >= pos {
				idx.highOffsets[s].startIdx++
			}
		}
	}
	if wantHigh > 0 && !hasWantHighSpan {
		idx.highOffsets = append(idx.highOffsets, leafFrameHighOffsetSpan{})
		copy(idx.highOffsets[insertSpanAt+1:], idx.highOffsets[insertSpanAt:])
		idx.highOffsets[insertSpanAt] = leafFrameHighOffsetSpan{
			startIdx: pos,
			high32:   wantHigh,
		}
	}

	storedK8 := k8
	if !kKnown {
		storedK8 = 0
	}
	idx.offsets = append(idx.offsets, 0)
	copy(idx.offsets[pos+1:], idx.offsets[pos:])
	idx.offsets[pos] = wantLow

	idx.meta = append(idx.meta, 0)
	copy(idx.meta[pos+1:], idx.meta[pos:])
	idx.meta[pos] = packLeafFrameMetaWord(expectedLen, storedK8)

	if expectedLen >= leafFrameLen24Overflow {
		if idx.lenOverflow == nil {
			idx.lenOverflow = make(map[uint64]uint32, 4)
		}
		idx.lenOverflow[offset] = expectedLen
	}
	if !codecKnown {
		if idx.unknownCodecOffsets == nil {
			idx.unknownCodecOffsets = make(map[uint64]struct{}, 4)
		}
		idx.unknownCodecOffsets[offset] = struct{}{}
		idx.hasUnknownCodecFrame.Store(true)
	}
	if !kKnown {
		if idx.unknownKOffsets == nil {
			idx.unknownKOffsets = make(map[uint64]struct{}, 4)
		}
		idx.unknownKOffsets[offset] = struct{}{}
		idx.hasUnknownKFrame.Store(true)
	}
	return true
}

// Lookup resolves the frame/record metadata at offset (recordStart + 4) and
// cross-checks inlineRecordLenHint when non-zero. If inlineRecordLenHint != 0
// and inlineRecordLenHint != expectedLen, or if authoritative K is unknown for
// offset, Lookup fails closed with ok == false.
func (idx *LeafFrameIndex) Lookup(offset uint64, inlineRecordLenHint uint32) (LeafFrameMeta, bool) {
	if idx == nil {
		return LeafFrameMeta{}, false
	}
	if !idx.bornSealed {
		idx.mu.RLock()
		defer idx.mu.RUnlock()
	}
	pos, found := idx.searchLocked(offset)
	if !found {
		return LeafFrameMeta{}, false
	}
	if len(idx.unknownKOffsets) > 0 {
		if _, unknownK := idx.unknownKOffsets[offset]; unknownK {
			return LeafFrameMeta{}, false
		}
	}
	expectedLen, ok := idx.expectedLenAtLocked(pos, offset)
	if !ok || expectedLen == 0 {
		return LeafFrameMeta{}, false
	}
	if inlineRecordLenHint != 0 && inlineRecordLenHint != expectedLen {
		return LeafFrameMeta{}, false
	}
	k8 := uint8(idx.meta[pos] >> leafFrameK8Shift)
	if k8 == 0 {
		return LeafFrameMeta{
			ExpectedLen: expectedLen,
			K:           1,
			Grouped:     false,
		}, true
	}
	return LeafFrameMeta{
		ExpectedLen: expectedLen,
		K:           k8,
		Grouped:     true,
	}, true
}

// Len returns the number of indexed frames/records.
func (idx *LeafFrameIndex) Len() int {
	if idx == nil {
		return 0
	}
	if !idx.bornSealed {
		idx.mu.RLock()
		defer idx.mu.RUnlock()
	}
	return len(idx.offsets)
}

// Entry returns the i-th ascending (offset, expectedLen, k8) entry. Entries
// with unknown K return ok == false.
func (idx *LeafFrameIndex) Entry(i int) (offset uint64, expectedLen uint32, k8 uint8, ok bool) {
	if idx == nil || i < 0 {
		return 0, 0, 0, false
	}
	if !idx.bornSealed {
		idx.mu.RLock()
		defer idx.mu.RUnlock()
	}
	if i >= len(idx.offsets) {
		return 0, 0, 0, false
	}
	fullOff := idx.fullOffsetAtLocked(i)
	if len(idx.unknownKOffsets) > 0 {
		if _, unknownK := idx.unknownKOffsets[fullOff]; unknownK {
			return 0, 0, 0, false
		}
	}
	expLen, valid := idx.expectedLenAtLocked(i, fullOff)
	if !valid {
		return 0, 0, 0, false
	}
	return fullOff, expLen, uint8(idx.meta[i] >> leafFrameK8Shift), true
}

// HasFastBlockCodec reports whether any indexed grouped frame uses an
// uncompressed or fast block codec (Snappy, LZ4, or MinLZ).
func (idx *LeafFrameIndex) HasFastBlockCodec() bool {
	return idx != nil && idx.hasFastBlockCodec.Load()
}

// FastBlockCodecKnown reports whether HasFastBlockCodec() is authoritative for
// the entire indexed frame set.
func (idx *LeafFrameIndex) FastBlockCodecKnown() bool {
	if idx == nil {
		return false
	}
	if idx.hasFastBlockCodec.Load() {
		return true
	}
	return idx.codecObserved.Load() && !idx.hasUnknownCodecFrame.Load()
}

// AuthoritativeKKnown reports whether every indexed entry has an authoritative
// grouped sub-leaf count K (or ungrouped k8 == 0).
func (idx *LeafFrameIndex) AuthoritativeKKnown() bool {
	return idx != nil && !idx.hasUnknownKFrame.Load()
}

// IsAuthoritative reports whether idx has complete authoritative K and
// fast-block-codec metadata for every indexed entry.
func (idx *LeafFrameIndex) IsAuthoritative() bool {
	return idx.FastBlockCodecKnown() && idx.AuthoritativeKKnown()
}

// SetHasFastBlockCodec sets an authoritative segment-level fast-block-codec flag.
func (idx *LeafFrameIndex) SetHasFastBlockCodec(has bool) {
	if idx == nil || idx.bornSealed {
		return
	}
	idx.mu.Lock()
	idx.unknownCodecOffsets = nil
	idx.hasFastBlockCodec.Store(has)
	idx.codecObserved.Store(true)
	idx.hasUnknownCodecFrame.Store(false)
	idx.mu.Unlock()
}

func (f *File) ensureMutableLeafFrameIndex() *LeafFrameIndex {
	for {
		cur := f.leafFrameIndex.Load()
		if cur != nil && !cur.bornSealed {
			return cur
		}
		var next *LeafFrameIndex
		if cur == nil {
			next = NewLeafFrameIndex()
		} else {
			next = cur.cloneWithSealed(false)
		}
		if f.leafFrameIndex.CompareAndSwap(cur, next) {
			return next
		}
	}
}

// NoteAppendedLeafLengthHint records a fallback length/K hint onto f's live
// LeafFrameIndex when K is known without clobbering authoritative writer
// codec/K metadata.
func (f *File) NoteAppendedLeafLengthHint(offset uint64, expectedLen uint32, k8 uint8) {
	if f == nil || expectedLen == 0 {
		return
	}
	f.ensureMutableLeafFrameIndex().NoteAppendedLeafLengthHint(offset, expectedLen, k8)
}

// NoteAppendedLeafUnknownKHint records an unknown-K length hint onto f's live
// LeafFrameIndex so Lookup fails closed on that offset and IsAuthoritative()
// reports false until upgraded by writer observation or header-hop scan.
func (f *File) NoteAppendedLeafUnknownKHint(offset uint64, expectedLen uint32) {
	if f == nil || expectedLen == 0 {
		return
	}
	f.ensureMutableLeafFrameIndex().NoteAppendedLeafUnknownKHint(offset, expectedLen)
}

// MergeLeafFrameIndex merges entries from src into f's mutable LeafFrameIndex
// without losing concurrent active-writer appends.
func (f *File) MergeLeafFrameIndex(src *LeafFrameIndex) {
	if f == nil || src == nil {
		return
	}
	srcSnap := src.cloneWithSealed(true)
	for {
		cur := f.leafFrameIndex.Load()
		if cur == nil {
			cp := srcSnap.cloneWithSealed(false)
			if f.leafFrameIndex.CompareAndSwap(nil, cp) {
				return
			}
			continue
		}
		dst := f.ensureMutableLeafFrameIndex()
		fast := srcSnap.HasFastBlockCodec()
		allCodecObserved := srcSnap.codecObserved.Load()
		for i := 0; i < len(srcSnap.offsets); i++ {
			off := srcSnap.fullOffsetAtLocked(i)
			expLen, valid := srcSnap.expectedLenAtLocked(i, off)
			if !valid {
				continue
			}
			_, unknownCodec := srcSnap.unknownCodecOffsets[off]
			_, unknownK := srcSnap.unknownKOffsets[off]
			k8 := uint8(srcSnap.meta[i] >> leafFrameK8Shift)
			codecKnown := allCodecObserved && !unknownCodec
			dst.noteFrame(off, expLen, k8, fast && codecKnown && i == 0, codecKnown, !unknownK)
		}
		if fast {
			dst.hasFastBlockCodec.Store(true)
		}
		return
	}
}
