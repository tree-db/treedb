package valuelog

import (
	"encoding/binary"

	"treedb.dev/engine/page"
)

const maxPendingLeafFrames = 65536

// ProducedLeafFrameMeta captures scalar metadata for an appended value-log or
// leaf-log frame/record at write time with zero syscalls.
type ProducedLeafFrameMeta struct {
	FileID         uint32
	Offset         uint64
	ExpectedLen    uint32
	K              uint8 // 0 = ungrouped (k=1), 1..255 = grouped K
	FastBlockCodec bool
	KKnown         bool
	CodecKnown     bool
}

// LeafFrameObserver consumes live per-frame metadata on a Writer across
// ordinary and rotated appends without disturbing SwapProducedFrameObserver.
type LeafFrameObserver func(ProducedLeafFrameMeta)

// LastLeafFrameMeta returns scalar metadata for the most recently appended
// frame or raw record on w.
func (w *Writer) LastLeafFrameMeta() (ProducedLeafFrameMeta, bool) {
	if w == nil || !w.hasLastLeafFrameMeta {
		return ProducedLeafFrameMeta{}, false
	}
	return w.lastLeafFrameMeta, true
}

// HasLeafFrameObserver reports whether a persistent LeafFrameObserver is
// currently installed on w.
func (w *Writer) HasLeafFrameObserver() bool {
	return w != nil && w.leafFrameObserver != nil
}

// SetLeafFrameObserver installs (or clears) a persistent LeafFrameObserver on
// w under the writer's exclusive append owner. Any leaf frames appended before
// observer installation are replayed in order and cleared.
func (w *Writer) SetLeafFrameObserver(obs LeafFrameObserver) {
	if w == nil {
		return
	}
	w.leafFrameObserver = obs
	if len(w.pendingLeafFrames) > 0 {
		pending := w.pendingLeafFrames
		w.pendingLeafFrames = nil
		if obs != nil {
			for _, m := range pending {
				obs(m)
			}
		}
	}
}

func (w *Writer) recordProducedLeafFrameMeta(meta ProducedLeafFrameMeta) {
	if w == nil || meta.ExpectedLen == 0 {
		return
	}
	w.lastLeafFrameMeta = meta
	w.hasLastLeafFrameMeta = true
	if w.leafFrameObserver != nil {
		w.leafFrameObserver(meta)
		return
	}
	if w.allowsCompactLeafLogPayload() && len(w.pendingLeafFrames) < maxPendingLeafFrames {
		w.pendingLeafFrames = append(w.pendingLeafFrames, meta)
	}
}

// ProducedFrameObserver consumes producer-owned metadata only during a
// successful append. first is the first produced grouped pointer, and count
// is this frame's record count. No record/RID buffer or writer storage escapes.
// The observer must be bounded, perform no IO, and copy scalar metadata before
// returning. It is a visibility/dependency seam, not a durability authority.
type ProducedFrameObserver func(header FrameHeader, first page.ValuePtr, count int)

// SwapProducedFrameObserver requires the writer's existing exclusive append
// owner. Restore the returned observer before relinquishing that owner, on
// every success and error path. Writers themselves are not concurrent objects.
func (w *Writer) SwapProducedFrameObserver(next ProducedFrameObserver) ProducedFrameObserver {
	old := w.producedFrameObserver
	w.producedFrameObserver = next
	return old
}

func producedFrameHeader(body []byte) FrameHeader {
	return FrameHeader{Version: body[0], Flags: body[1], K: body[2], Reserved: body[3], DictID: binary.LittleEndian.Uint64(body[4:12])}
}

func (w *Writer) resolveProducedExpectedLen(ptr page.ValuePtr) uint32 {
	if l := page.ValuePtrRecordLength(ptr); l != 0 {
		return l
	}
	if w != nil && uint64(w.size) > ptr.Offset {
		delta := uint64(w.size) - ptr.Offset
		if delta <= uint64(^uint32(0)) {
			return uint32(delta)
		}
	}
	return 0
}

func (w *Writer) observeProducedFrame(header FrameHeader, first page.ValuePtr, count int) {
	expectedLen := w.resolveProducedExpectedLen(first)
	w.recordProducedLeafFrameMeta(ProducedLeafFrameMeta{
		FileID:         first.FileID,
		Offset:         first.Offset,
		ExpectedLen:    expectedLen,
		K:              header.K,
		FastBlockCodec: IsFastBlockCodecFrameHeader(header),
		KKnown:         true,
		CodecKnown:     true,
	})
	if w.producedFrameObserver != nil {
		w.producedFrameObserver(header, first, count)
	}
}

func (w *Writer) observeProducedPointer(header FrameHeader, ptr page.ValuePtr) page.ValuePtr {
	w.observeProducedFrame(header, ptr, 1)
	return ptr
}

func isValidProducedRawGroupedFrameHeader(hdr FrameHeader) bool {
	if hdr.Version != FrameVersion || hdr.K == 0 || hdr.Flags&^frameFlagKnown != 0 {
		return false
	}
	if hdr.Flags&FrameFlagCompressed == 0 {
		return hdr.Reserved == 0
	}
	if hdr.Reserved == 0 {
		return true
	}
	if hdr.DictID != 0 {
		return BlockCodec(hdr.Reserved) == BlockCodecLZ4
	}
	return BlockCodec(hdr.Reserved) <= BlockCodecMinLZ
}

func (w *Writer) observeProducedRawRecord(raw []byte, length uint32, offset uint64, expectedLen uint32) {
	if w == nil || len(raw) < 4 || expectedLen == 0 {
		return
	}
	var (
		k8         uint8
		fast       bool
		kKnown     bool
		codecKnown bool
	)
	groupedPtr := page.ValuePtrIsGrouped(page.ValuePtr{Length: length})
	if len(raw) >= HeaderSize &&
		raw[4] == Version &&
		raw[5]&^recordFlagGrouped == 0 &&
		raw[6] == 0 &&
		raw[7] == 0 &&
		uint64(HeaderSize)+uint64(binary.LittleEndian.Uint32(raw[16:20])) == uint64(len(raw)) {
		rawGrouped := raw[5]&recordFlagGrouped != 0
		if !rawGrouped {
			if !groupedPtr {
				kKnown = true
				codecKnown = true
			}
		} else if len(raw) >= HeaderSize+FrameHeaderSize {
			hdr := producedFrameHeader(raw[HeaderSize:])
			if isValidProducedRawGroupedFrameHeader(hdr) {
				k8 = hdr.K
				fast = IsFastBlockCodecFrameHeader(hdr)
				kKnown = true
				codecKnown = true
			}
		}
	}
	w.recordProducedLeafFrameMeta(ProducedLeafFrameMeta{
		FileID:         w.fileID,
		Offset:         offset,
		ExpectedLen:    expectedLen,
		K:              k8,
		FastBlockCodec: fast,
		KKnown:         kKnown,
		CodecKnown:     codecKnown,
	})
}

func (w *Writer) observeProducedRawFrames(ptrs []page.ValuePtr) {
	if w == nil || len(ptrs) == 0 {
		return
	}
	if w.producedFrameObserver == nil && w.leafFrameObserver == nil && !w.allowsCompactLeafLogPayload() {
		// Fast O(K) tail scan to keep LastLeafFrameMeta accurate without walking
		// large raw value_vlog batches when no observers are active.
		lastIdx := len(ptrs) - 1
		last := ptrs[lastIdx]
		start := lastIdx
		for start > 0 && ptrs[start-1].Offset == last.Offset && ptrs[start-1].FileID == last.FileID {
			start--
		}
		k := len(ptrs) - start
		expectedLen := page.ValuePtrRecordLength(last)
		if expectedLen == 0 && uint64(w.size) > last.Offset {
			expectedLen = uint32(uint64(w.size) - last.Offset)
		}
		w.lastLeafFrameMeta = ProducedLeafFrameMeta{
			FileID:         last.FileID,
			Offset:         last.Offset,
			ExpectedLen:    expectedLen,
			K:              uint8(k),
			FastBlockCodec: true,
			KKnown:         true,
			CodecKnown:     true,
		}
		w.hasLastLeafFrameMeta = expectedLen != 0
		return
	}
	for start := 0; start < len(ptrs); {
		end := start + 1
		for end < len(ptrs) && ptrs[end].Offset == ptrs[start].Offset && ptrs[end].FileID == ptrs[start].FileID {
			end++
		}
		expectedLen := page.ValuePtrRecordLength(ptrs[start])
		if expectedLen == 0 {
			if end < len(ptrs) && ptrs[end].FileID == ptrs[start].FileID && ptrs[end].Offset > ptrs[start].Offset+4 {
				expectedLen = uint32(ptrs[end].Offset - ptrs[start].Offset - 4)
			} else if uint64(w.size) > ptrs[start].Offset {
				expectedLen = uint32(uint64(w.size) - ptrs[start].Offset)
			}
		}
		hdr := FrameHeader{Version: FrameVersion, K: uint8(end - start)}
		w.recordProducedLeafFrameMeta(ProducedLeafFrameMeta{
			FileID:         ptrs[start].FileID,
			Offset:         ptrs[start].Offset,
			ExpectedLen:    expectedLen,
			K:              hdr.K,
			FastBlockCodec: true,
			KKnown:         true,
			CodecKnown:     true,
		})
		if w.producedFrameObserver != nil {
			w.producedFrameObserver(hdr, ptrs[start], end-start)
		}
		start = end
	}
}
