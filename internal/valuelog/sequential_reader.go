package valuelog

import (
	"encoding/binary"
	"errors"

	"treedb.dev/engine/page"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/limits"
	templ "treedb.dev/internal/template"
)

// SequentialReader is a single-goroutine, caller-owned sequential value-log
// reader intended for one-shot cold scans (such as CREATE TEXT INDEX backfill).
//
// Unlike Set.ReadAppend, SequentialReader never inserts decoded grouped frames
// into File's shared groupedFrameCache. Instead it keeps at most one decoded
// grouped frame in its own reusable scratch buffers (avoiding repeated
// decompression for adjacent records in the same grouped frame) and returns
// those private scratch buffers to the bounded decode scratch pool on Close.
type SequentialReader struct {
	set *Set
	win ReadAheadWindow

	hasFrame     bool
	frameFileID  uint32
	frameStart   int64
	frameExpLen  uint32
	frameK       int
	frameOffsets [MaxFrameK + 1]uint32
	frameBuf     []byte
	rawScratch   []byte
	tmplScratch  []byte
	headerBuf    [HeaderSize]byte
}

// NewSequentialReader constructs a caller-owned single-goroutine sequential
// reader bound to s. Call Close when finished to release its private buffers.
func (s *Set) NewSequentialReader() *SequentialReader {
	return &SequentialReader{set: s}
}

// Close releases all private buffers retained by the reader, returning its
// decode scratch buffers to the bounded decode scratch pool and clearing its
// bound Set reference so pooled readers never retain a snapshot Set.
func (r *SequentialReader) Close() {
	if r == nil {
		return
	}
	r.set = nil
	r.hasFrame = false
	r.frameFileID = 0
	r.frameStart = 0
	r.frameExpLen = 0
	r.frameK = 0
	putDecodeScratch(r.frameBuf)
	putDecodeScratch(r.rawScratch)
	putDecodeScratch(r.tmplScratch)
	r.frameBuf = nil
	r.rawScratch = nil
	r.tmplScratch = nil
	buf := r.win.ReleaseBacking()
	putReadAheadSlotBuf(buf)
}

// Reset releases any previously cached frame/buffers and rebinds r to s so a
// pooled or embedded SequentialReader can be reused across waves and snapshots
// without heap-allocating a new SequentialReader struct.
func (r *SequentialReader) Reset(s *Set) {
	if r == nil {
		return
	}
	r.Close()
	r.set = s
}

// ReadAppend resolves ptr and appends the decoded value onto dst. The returned
// slice never aliases SequentialReader's internal buffers or file mmaps.
func (r *SequentialReader) ReadAppend(ptr page.ValuePtr, dst []byte) ([]byte, error) {
	if r == nil || r.set == nil {
		return nil, errors.New("valuelog: nil sequential reader")
	}
	f, ok := r.set.Files[ptr.FileID]
	if !ok {
		return nil, &fileNotFoundError{id: ptr.FileID, inSnapshot: true}
	}
	if f == nil || f.readerAt() == nil {
		return nil, errors.New("valuelog: nil file")
	}
	if err := f.ensureCurrentWritableReadableFor(ptr); err != nil {
		return nil, err
	}
	verifyCRC := !r.set.disableReadChecksum

	if !page.ValuePtrIsGrouped(ptr) || ptr.Offset < valueLogRecordCRCPrefixBytes {
		return r.readSingletonAppend(f, ptr, verifyCRC, dst)
	}

	start := int64(ptr.Offset - valueLogRecordCRCPrefixBytes)
	subIndex := int(page.ValuePtrSubIndex(ptr))

	if r.hasFrame && r.frameFileID == ptr.FileID && r.frameStart == start &&
		page.ValuePtrRecordLengthHintMatches(ptr, r.frameExpLen) {
		if subIndex < 0 || subIndex >= r.frameK {
			return nil, ErrCorrupt
		}
		val := r.frameBuf[r.frameOffsets[subIndex]:r.frameOffsets[subIndex+1]]
		return r.finishGroupedValue(f, val, dst)
	}

	loaded, err := r.loadGroupedFrame(f, ptr, start, verifyCRC)
	if err != nil {
		return nil, err
	}
	if !loaded {
		return r.readSingletonAppend(f, ptr, verifyCRC, dst)
	}
	if subIndex < 0 || subIndex >= r.frameK {
		return nil, ErrCorrupt
	}
	val := r.frameBuf[r.frameOffsets[subIndex]:r.frameOffsets[subIndex+1]]
	return r.finishGroupedValue(f, val, dst)
}

func (r *SequentialReader) readSingletonAppend(f *File, ptr page.ValuePtr, verifyCRC bool, dst []byte) ([]byte, error) {
	val, usedDst, err := f.ReadUnsafeToWithWindow(ptr, verifyCRC, dst[len(dst):cap(dst)], &r.win)
	if err != nil {
		return nil, err
	}
	if usedDst {
		return dst[:len(dst)+len(val)], nil
	}
	return append(dst, val...), nil
}

func sequentialTemplateDecodedLen(val []byte, def templ.TemplateDef, off int, maxDecoded int) int {
	var need int
	if def.Kind == templ.TemplateMask {
		need = len(def.Base)
	} else {
		for _, a := range def.Anchors {
			need += len(a)
		}
		if gapCount64, gn := binary.Uvarint(val[off:]); gn > 0 && gapCount64 > 0 && int(gapCount64) == len(def.Anchors)+1 {
			cur := off + gn
			gapSum := 0
			ok := true
			for i := 0; i < int(gapCount64); i++ {
				gapLen64, ln := binary.Uvarint(val[cur:])
				if ln <= 0 || gapLen64 > uint64(len(val)-cur-ln) {
					ok = false
					break
				}
				cur += ln + int(gapLen64)
				gapSum += int(gapLen64)
			}
			if ok && cur == len(val) {
				need += gapSum
			} else {
				need += len(val) - off
			}
		} else {
			need += len(val) - off
		}
	}
	if maxDecoded > 0 && need > maxDecoded {
		return 0
	}
	return need
}

func sequentialFrameBufCap(frame FrameHeader, rawLen uint32) int {
	if frame.Flags&FrameFlagCompressed != 0 && frame.DictID == 0 && BlockCodec(frame.Reserved) == BlockCodecZSTDByteSplit4 {
		return int(rawLen)
	}
	return decodeScratchCapForFrame(frame, rawLen)
}

func (r *SequentialReader) finishGroupedValue(f *File, val []byte, dst []byte) ([]byte, error) {
	if f.templateLookup != nil && templ.IsEncodedPayload(val) {
		if len(val) > 4 {
			if id, n := binary.Uvarint(val[4:]); n > 0 {
				def, err := resolveTemplateDef(id, f.templateLookup, f.templateDefCache)
				if err != nil {
					return nil, err
				}
				if need := sequentialTemplateDecodedLen(val, def, 4+n, f.templateDecodeOpts.MaxDecodedBytes); need > 0 && cap(r.tmplScratch) < need {
					putDecodeScratch(r.tmplScratch)
					r.tmplScratch = getDecodeScratch(need)[:0]
				}
				prevTmpl := r.tmplScratch
				decoded, err := templ.DecodePayloadAppend(prevTmpl[:0], val, func(gotID uint64) (templ.TemplateDef, error) {
					if gotID == id {
						return def, nil
					}
					return resolveTemplateDef(gotID, f.templateLookup, f.templateDefCache)
				}, f.templateDecodeOpts)
				if err != nil {
					return nil, err
				}
				if cap(prevTmpl) > 0 && !sliceAliasesBytes(prevTmpl, decoded) {
					putDecodeScratch(prevTmpl)
				}
				r.tmplScratch = decoded
				return f.appendMaybeDecodeLeafLogPayload(dst, decoded)
			}
		}
		prevTmpl := r.tmplScratch
		decoded, err := templ.DecodePayloadAppend(prevTmpl[:0], val, func(id uint64) (templ.TemplateDef, error) {
			return resolveTemplateDef(id, f.templateLookup, f.templateDefCache)
		}, f.templateDecodeOpts)
		if err != nil {
			return nil, err
		}
		if cap(prevTmpl) > 0 && !sliceAliasesBytes(prevTmpl, decoded) {
			putDecodeScratch(prevTmpl)
		}
		r.tmplScratch = decoded
		return f.appendMaybeDecodeLeafLogPayload(dst, decoded)
	}
	return f.appendMaybeDecodeLeafLogPayload(dst, val)
}

// loadGroupedFrame decodes the grouped frame at (f, start) into r.frameBuf
// without inserting into File's shared groupedFrameCache. Returns loaded=false
// only if the on-disk record header is not marked grouped.
func (r *SequentialReader) loadGroupedFrame(f *File, ptr page.ValuePtr, start int64, verifyCRC bool) (bool, error) {
	r.hasFrame = false

	// Prefer zero-copy mmap slice when available; fall back to ReadAheadWindow.
	if header, payload, ok, err := r.readRecordViaMmap(f, ptr, start); err != nil {
		return false, err
	} else if ok {
		f.recordMmapReadHit(ptr.Offset)
		return r.decodeGroupedRecord(f, ptr, start, verifyCRC, header, payload)
	}

	ra := r.win.bind(ptr.FileID, f.readerAt())
	if _, err := ra.ReadAt(r.headerBuf[:], start); err != nil {
		return false, err
	}
	if r.headerBuf[4] != Version {
		return false, ErrCorrupt
	}
	if r.headerBuf[5]&recordFlagGrouped == 0 {
		return false, nil
	}
	valueLen := binary.LittleEndian.Uint32(r.headerBuf[16:20])
	if recordSizeExceedsMax(valueLen) {
		return false, ErrRecordTooLarge
	}
	expectedLen := uint32(headerWithoutCRC) + valueLen
	if !page.ValuePtrRecordLengthHintMatches(ptr, expectedLen) {
		return false, ErrCorrupt
	}
	if int(valueLen) < FrameHeaderSize {
		return false, ErrCorrupt
	}
	if cap(r.rawScratch) < int(valueLen) {
		putDecodeScratch(r.rawScratch)
		r.rawScratch = getDecodeScratch(int(valueLen))[:valueLen]
	}
	payload := r.rawScratch[:valueLen]
	if _, err := ra.ReadAt(payload, start+HeaderSize); err != nil {
		return false, err
	}
	return r.decodeGroupedRecord(f, ptr, start, verifyCRC, r.headerBuf[:], payload)
}

func (r *SequentialReader) readRecordViaMmap(f *File, ptr page.ValuePtr, start int64) (header, payload []byte, ok bool, err error) {
	if f.skipMmapForReopenedColdOffset(start) {
		return nil, nil, false, nil
	}
	data, _ := f.mmapData.Load().([]byte)
	if data == nil {
		return nil, nil, false, nil
	}
	fullRangeReadable := false
	if refreshed, readable, full := f.ensureMmapRecordInitialRange(data, ptr, start); readable {
		data = refreshed
		fullRangeReadable = full
	} else {
		return nil, nil, false, nil
	}
	header = data[start : start+HeaderSize : start+HeaderSize]
	if header[4] != Version {
		return nil, nil, false, ErrCorrupt
	}
	valueLen := binary.LittleEndian.Uint32(header[16:20])
	if recordSizeExceedsMax(valueLen) {
		return nil, nil, false, ErrRecordTooLarge
	}
	expectedLen := uint32(headerWithoutCRC) + valueLen
	if !page.ValuePtrRecordLengthHintMatches(ptr, expectedLen) {
		return nil, nil, false, ErrCorrupt
	}
	end := start + HeaderSize + int64(valueLen)
	if !fullRangeReadable || end > int64(len(data)) {
		if refreshed, readable := f.ensureMmapRangeReadable(data, start, end); readable {
			data = refreshed
			header = data[start : start+HeaderSize : start+HeaderSize]
		} else {
			return nil, nil, false, nil
		}
	}
	return header, data[start+HeaderSize : end : end], true, nil
}

func (r *SequentialReader) decodeGroupedRecord(f *File, ptr page.ValuePtr, start int64, verifyCRC bool, header, payload []byte) (bool, error) {
	if len(header) < HeaderSize || header[4] != Version {
		return false, ErrCorrupt
	}
	if header[5]&recordFlagGrouped == 0 {
		return false, nil
	}
	valueLen := binary.LittleEndian.Uint32(header[16:20])
	if int(valueLen) != len(payload) || int(valueLen) < FrameHeaderSize {
		return false, ErrCorrupt
	}
	expectedLen := uint32(headerWithoutCRC) + valueLen
	if !page.ValuePtrRecordLengthHintMatches(ptr, expectedLen) {
		return false, ErrCorrupt
	}
	if verifyCRC {
		f.noteRecordCRCCheckAt(uint64(start))
		if crc.ChecksumParts(header[4:], payload) != binary.LittleEndian.Uint32(header[:4]) {
			return false, ErrCorrupt
		}
	}

	if payload[0] != FrameVersion {
		return false, ErrCorrupt
	}
	k := int(payload[2])
	if k <= 0 || k > MaxFrameK {
		return false, ErrCorrupt
	}
	encoded := payload[1]&frameFlagEncoded != 0
	if payload[1]&FrameFlagEncrypted != 0 && f.cipher == nil {
		return false, crypto.ErrMissingKeyRing
	}

	ridBytes := k * 8
	offsetBytes := (k + 1) * 4
	prefixLen := FrameHeaderSize + ridBytes + offsetBytes
	if len(payload) < prefixLen {
		return false, ErrCorrupt
	}
	for ridOff, i := FrameHeaderSize, 0; i < k; i, ridOff = i+1, ridOff+8 {
		if binary.LittleEndian.Uint64(payload[ridOff:ridOff+8]) == 0 {
			return false, ErrCorrupt
		}
	}

	var offsets [MaxFrameK + 1]uint32
	off := FrameHeaderSize + ridBytes
	prev := uint32(0)
	for i := 0; i < k+1; i++ {
		cur := binary.LittleEndian.Uint32(payload[off : off+4])
		if cur < prev {
			return false, ErrCorrupt
		}
		offsets[i] = cur
		prev = cur
		off += 4
	}
	rawLen := offsets[k]
	if limits.MaxRecordSize > 0 && int64(rawLen) > limits.MaxRecordSize {
		return false, ErrRecordTooLarge
	}

	framePayload, _, err := splitFrameSummaryTrailer(payload, prefixLen, payload[1])
	if err != nil {
		return false, err
	}
	if encoded {
		frame := FrameHeader{
			Version:  payload[0],
			Flags:    payload[1],
			K:        uint8(k),
			Reserved: payload[3],
			DictID:   binary.LittleEndian.Uint64(payload[4:12]),
		}
		need := sequentialFrameBufCap(frame, rawLen)
		if cap(r.frameBuf) < need {
			putDecodeScratch(r.frameBuf)
			r.frameBuf = getDecodeScratch(need)[:0]
		}
		prevBuf := r.frameBuf
		decoded, err := decodeFramePayloadWithCipherTo(frame, framePayload, f.dictLookup, f.cipher, f.ID, uint64(start), rawLen, prevBuf[:0])
		if err != nil {
			return false, err
		}
		if cap(prevBuf) > 0 && !sliceAliasesBytes(prevBuf, decoded) {
			putDecodeScratch(prevBuf)
		}
		r.frameBuf = decoded
	} else {
		if uint32(len(framePayload)) != rawLen {
			return false, ErrCorrupt
		}
		if cap(r.frameBuf) < len(framePayload) {
			putDecodeScratch(r.frameBuf)
			r.frameBuf = getDecodeScratch(len(framePayload))
		}
		r.frameBuf = r.frameBuf[:len(framePayload)]
		copy(r.frameBuf, framePayload)
	}
	if uint32(len(r.frameBuf)) != rawLen {
		return false, ErrCorrupt
	}

	r.hasFrame = true
	r.frameFileID = ptr.FileID
	r.frameStart = start
	r.frameExpLen = expectedLen
	r.frameK = k
	r.frameOffsets = offsets
	return true, nil
}
