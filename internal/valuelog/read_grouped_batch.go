package valuelog

import (
	"encoding/binary"
	"errors"
	"io"

	"treedb.dev/engine/page"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/limits"
	templ "treedb.dev/internal/template"
)

// groupedRecordBatchRun returns the maximal contiguous run starting at i that
// points at the same grouped value-log record. The caller still validates the
// record header/shape before trusting any value bytes.
func groupedRecordBatchRun(ptrs []page.ValuePtr, i int) int {
	if i < 0 || i >= len(ptrs) {
		return i
	}
	first := ptrs[i]
	if first.Offset < valueLogRecordCRCPrefixBytes || !page.ValuePtrIsGrouped(first) {
		return i + 1
	}
	recordLen := page.ValuePtrRecordLength(first)
	j := i + 1
	for j < len(ptrs) {
		ptr := ptrs[j]
		if ptr.FileID != first.FileID || ptr.Offset != first.Offset || !page.ValuePtrIsGrouped(ptr) || page.ValuePtrRecordLength(ptr) != recordLen {
			break
		}
		j++
	}
	return j
}

type groupedBatchBudget struct {
	baseIdx         int
	decodedBytes    int
	maxDecodedBytes int
	written         int
	stopped         bool
}

func (f *File) readUnsafeAppendGroupedRecordBatch(ptrs []page.ValuePtr, verifyCRC bool, dst [][]byte) (bool, error) {
	return f.readUnsafeAppendGroupedRecordBatchWithWindowBounded(ptrs, verifyCRC, dst, nil, nil)
}

func (f *File) readUnsafeAppendGroupedRecordBatchBounded(ptrs []page.ValuePtr, verifyCRC bool, dst [][]byte, budget *groupedBatchBudget) (bool, error) {
	return f.readUnsafeAppendGroupedRecordBatchWithWindowBounded(ptrs, verifyCRC, dst, nil, budget)
}

func (f *File) readUnsafeAppendGroupedRecordBatchWithWindow(ptrs []page.ValuePtr, verifyCRC bool, dst [][]byte, win *ReadAheadWindow) (bool, error) {
	return f.readUnsafeAppendGroupedRecordBatchWithWindowBounded(ptrs, verifyCRC, dst, win, nil)
}

func (f *File) readUnsafeAppendGroupedRecordBatchWithWindowBounded(ptrs []page.ValuePtr, verifyCRC bool, dst [][]byte, win *ReadAheadWindow, budget *groupedBatchBudget) (bool, error) {
	if f == nil || f.readerAt() == nil {
		return true, errors.New("valuelog: nil file")
	}
	// A batch scan should decode a grouped record once regardless of checksum
	// mode. Verified callers additionally amortize the record CRC; unchecked
	// maintenance callers avoid retaining every decoded frame in the shared
	// point-read cache.
	if len(ptrs) < 2 {
		return false, nil
	}
	first := ptrs[0]
	if first.Offset < valueLogRecordCRCPrefixBytes || !page.ValuePtrIsGrouped(first) {
		return false, nil
	}
	for _, ptr := range ptrs[1:] {
		if ptr.FileID != first.FileID || ptr.Offset != first.Offset || !page.ValuePtrIsGrouped(ptr) || page.ValuePtrRecordLength(ptr) != page.ValuePtrRecordLength(first) {
			return false, nil
		}
	}
	if err := f.ensureCurrentWritableReadableFor(first); err != nil {
		return true, err
	}
	start := int64(first.Offset - valueLogRecordCRCPrefixBytes)
	if !f.skipMmapForReopenedColdOffset(start) {
		if ok, err := f.readViaMmapAppendGroupedRecordBatchBounded(ptrs, verifyCRC, dst, budget); ok {
			f.recordMmapReadHit(first.Offset)
			return true, err
		}
		if f.usesPersistentMmap() && f.reopenedColdPrefixBytes() > 0 {
			data, _ := f.mmapData.Load().([]byte)
			if data == nil || !deadMappingsCapExhausted(f.deadMappingsCount.Load(), len(data)) {
				if f.remapToFileSize() {
					if ok, err := f.readViaMmapAppendGroupedRecordBatchBounded(ptrs, verifyCRC, dst, budget); ok {
						f.recordMmapReadHit(first.Offset)
						return true, err
					}
				}
			}
		}
		data, _ := f.mmapData.Load().([]byte)
		if data != nil && deadMappingsCapExhausted(f.deadMappingsCount.Load(), len(data)) {
			f.mmapReadMissDeadMappingCap.Add(1)
		}
	}
	f.mmapReadFallbackReadAt.Add(1)
	return true, f.readAtAppendGroupedRecordBatchWithWindowBounded(ptrs, verifyCRC, dst, win, budget)
}

func (f *File) readViaMmapAppendGroupedRecordBatch(ptrs []page.ValuePtr, verifyCRC bool, dst [][]byte) (bool, error) {
	return f.readViaMmapAppendGroupedRecordBatchBounded(ptrs, verifyCRC, dst, nil)
}

func (f *File) readViaMmapAppendGroupedRecordBatchBounded(ptrs []page.ValuePtr, verifyCRC bool, dst [][]byte, budget *groupedBatchBudget) (bool, error) {
	data, _ := f.mmapData.Load().([]byte)
	if data == nil {
		f.mmapReadMissNoMapping.Add(1)
		f.maybeScheduleRemap()
		return false, nil
	}
	ptr := ptrs[0]
	if ptr.Offset < valueLogRecordCRCPrefixBytes {
		return true, ErrCorrupt
	}
	start := int64(ptr.Offset - valueLogRecordCRCPrefixBytes)
	fullRangeReadable := false
	if refreshed, ok, full := f.ensureMmapRecordInitialRange(data, ptr, start); ok {
		data = refreshed
		fullRangeReadable = full
	} else {
		f.mmapReadMissOutOfRange.Add(1)
		return false, nil
	}

	header := data[start : start+HeaderSize]
	valueLen := binary.LittleEndian.Uint32(header[16:20])
	if recordSizeExceedsMax(valueLen) {
		return true, ErrRecordTooLarge
	}
	expectedLen := uint32(headerWithoutCRC) + valueLen
	if !page.ValuePtrRecordLengthHintMatches(ptr, expectedLen) {
		return true, ErrCorrupt
	}
	end := start + HeaderSize + int64(valueLen)
	if !fullRangeReadable || end > int64(len(data)) {
		if refreshed, ok := f.ensureMmapRangeReadable(data, start, end); ok {
			data = refreshed
			header = data[start : start+HeaderSize]
		} else {
			f.mmapReadMissOutOfRange.Add(1)
			return false, nil
		}
	}
	payload := data[start+HeaderSize : end]
	return true, f.appendGroupedRecordBatchFromRecordBounded(header, payload, ptrs, verifyCRC, dst, budget)
}

func (f *File) readAtAppendGroupedRecordBatch(ptrs []page.ValuePtr, verifyCRC bool, dst [][]byte) error {
	return f.readAtAppendGroupedRecordBatchWithWindowBounded(ptrs, verifyCRC, dst, nil, nil)
}

func (f *File) readAtAppendGroupedRecordBatchWithWindow(ptrs []page.ValuePtr, verifyCRC bool, dst [][]byte, win *ReadAheadWindow) error {
	return f.readAtAppendGroupedRecordBatchWithWindowBounded(ptrs, verifyCRC, dst, win, nil)
}

func (f *File) readAtAppendGroupedRecordBatchWithWindowBounded(ptrs []page.ValuePtr, verifyCRC bool, dst [][]byte, win *ReadAheadWindow, budget *groupedBatchBudget) error {
	ptr := ptrs[0]
	if ptr.Offset < valueLogRecordCRCPrefixBytes {
		return ErrCorrupt
	}
	start := int64(ptr.Offset - valueLogRecordCRCPrefixBytes)
	ra := f.readerAt()
	if ra == nil {
		return errors.New("valuelog: nil file")
	}
	if win != nil {
		ra = win.bind(ptr.FileID, ra)
	}
	header := getHeaderScratch()
	defer putHeaderScratch(header)
	if _, err := ra.ReadAt(header[:], start); err != nil {
		return err
	}
	if header[4] != Version || header[5]&recordFlagGrouped == 0 {
		return ErrCorrupt
	}
	valueLen := binary.LittleEndian.Uint32(header[16:20])
	if recordSizeExceedsMax(valueLen) {
		return ErrRecordTooLarge
	}
	expectedLen := uint32(headerWithoutCRC) + valueLen
	first := ptrs[0]
	for _, ptr := range ptrs {
		if ptr.FileID != first.FileID || ptr.Offset != first.Offset || !page.ValuePtrIsGrouped(ptr) || !page.ValuePtrRecordLengthHintMatches(ptr, expectedLen) {
			return ErrCorrupt
		}
	}
	if !verifyCRC && win != nil && budget == nil && int(valueLen) > readAheadWindowSlotBytes {
		if done, err := f.tryReadAtSparsePlainGroupedBatch(ra, win, start, valueLen, ptrs, dst); done {
			return err
		}
	}
	payloadScratch := getDecodeScratch(int(valueLen))
	payload := payloadScratch[:int(valueLen)]
	if _, err := ra.ReadAt(payload, start+HeaderSize); err != nil {
		putDecodeScratch(payloadScratch)
		return err
	}
	err := f.appendGroupedRecordBatchFromRecordBounded(header[:], payload, ptrs, verifyCRC, dst, budget)
	putDecodeScratch(payloadScratch)
	return err
}

// tryReadAtSparsePlainGroupedBatch avoids reading and allocating a full
// multi-128KiB payload when checksums are disabled and the grouped frame is a
// plain uncompressed, unencrypted frame without a value-pointer summary. It
// reads only the compact frame prefix and the requested sub-value slices
// (reusing already-read slices for duplicate sub-indices), preserving
// ReadAheadWindow hits for buffered sub-values.
func (f *File) tryReadAtSparsePlainGroupedBatch(ra io.ReaderAt, win *ReadAheadWindow, start int64, valueLen uint32, ptrs []page.ValuePtr, dst [][]byte) (bool, error) {
	if int(valueLen) < FrameHeaderSize {
		return true, ErrCorrupt
	}
	var fh [FrameHeaderSize]byte
	if _, err := ra.ReadAt(fh[:], start+HeaderSize); err != nil {
		return true, err
	}
	if fh[0] != FrameVersion {
		return true, ErrCorrupt
	}
	// Only handle plain frames (no compression, no encryption, no summary).
	if fh[1] != 0 {
		return false, nil
	}
	k := int(fh[2])
	if k <= 0 || k > MaxFrameK {
		return true, ErrCorrupt
	}
	ridBytes := k * 8
	offsetBytes := (k + 1) * 4
	prefixLen := FrameHeaderSize + ridBytes + offsetBytes
	if int(valueLen) < prefixLen {
		return true, ErrCorrupt
	}
	var metaBuf [FrameHeaderSize + MaxFrameK*8 + (MaxFrameK+1)*4]byte
	meta := metaBuf[:prefixLen]
	copy(meta[:FrameHeaderSize], fh[:])
	if _, err := ra.ReadAt(meta[FrameHeaderSize:], start+HeaderSize+FrameHeaderSize); err != nil {
		return true, err
	}
	ridOff := FrameHeaderSize
	for i := 0; i < k; i++ {
		if binary.LittleEndian.Uint64(meta[ridOff:ridOff+8]) == 0 {
			return true, ErrCorrupt
		}
		ridOff += 8
	}
	var offsets [MaxFrameK + 1]uint32
	offPos := FrameHeaderSize + ridBytes
	prev := uint32(0)
	for i := 0; i <= k; i++ {
		cur := binary.LittleEndian.Uint32(meta[offPos : offPos+4])
		if cur < prev {
			return true, ErrCorrupt
		}
		offsets[i] = cur
		prev = cur
		offPos += 4
	}
	if uint64(prefixLen)+uint64(offsets[k]) != uint64(valueLen) {
		return true, ErrCorrupt
	}
	if limits.MaxRecordSize > 0 && int64(offsets[k]) > limits.MaxRecordSize {
		return true, ErrRecordTooLarge
	}
	for _, ptr := range ptrs {
		sub := int(page.ValuePtrSubIndex(ptr))
		if sub < 0 || sub >= k {
			return true, ErrCorrupt
		}
	}
	// Estimate both byte coverage and additional backing ReadAt calls across
	// distinct requested sub-indices. Fall back to the single-ReadAt full-payload
	// path when coverage is dense (>=50%) OR when scattered unbuffered sub-values
	// would trigger more than one extra backing ReadAt refill.
	rawBase := start + HeaderSize + int64(prefixLen)
	fileID := ptrs[0].FileID
	var (
		uniqueMask     [MaxFrameK]bool
		uniqueSubs     int
		requestedBytes uint64
		uncachedMisses int
		simWinStart    int64
		simWinEnd      int64
		simReplaced    bool
	)
	for _, ptr := range ptrs {
		sub := int(page.ValuePtrSubIndex(ptr))
		if uniqueMask[sub] {
			continue
		}
		uniqueMask[sub] = true
		uniqueSubs++
		vOff := rawBase + int64(offsets[sub])
		vLen := int(offsets[sub+1] - offsets[sub])
		requestedBytes += uint64(vLen)
		if vLen == 0 {
			continue
		}
		if simWinEnd > simWinStart && vOff >= simWinStart && vOff+int64(vLen) <= simWinEnd {
			continue
		}
		if !simReplaced && win.Contains(fileID, vOff, vLen) {
			continue
		}
		if simReplaced && win.containsPinned(fileID, vOff, vLen) {
			continue
		}
		uncachedMisses++
		if uncachedMisses > 1 {
			break
		}
		if ws, we, ok := win.simulateMissWindow(fileID, f.readerAt(), vOff, vLen); ok {
			simWinStart = ws
			simWinEnd = we
			simReplaced = true
		}
	}
	if (uniqueSubs > 1 && requestedBytes*2 >= uint64(offsets[k])) || uncachedMisses > 1 {
		return false, nil
	}

	declaredEnd := start + HeaderSize + int64(valueLen)
	extentChecked := false
	if f.File != nil {
		if info, err := f.File.Stat(); err == nil {
			extentChecked = true
			if declaredEnd > info.Size() {
				return true, io.ErrUnexpectedEOF
			}
		}
	}
	if !extentChecked && f.remote != nil && f.remote.size > 0 {
		extentChecked = true
		if declaredEnd > f.remote.size {
			return true, io.ErrUnexpectedEOF
		}
	}
	if !extentChecked {
		if sz := f.fileSize.Load(); sz > 0 {
			extentChecked = true
			if declaredEnd > sz {
				return true, io.ErrUnexpectedEOF
			}
		}
	}
	if !extentChecked && valueLen > 0 {
		var tailByte [1]byte
		if _, err := f.readerAt().ReadAt(tailByte[:], declaredEnd-1); err != nil {
			return true, err
		}
	}

	var seenIdx [MaxFrameK]int
	for i := range seenIdx {
		seenIdx[i] = -1
	}
	var rawScratch []byte
	defer func() {
		if rawScratch != nil {
			putDecodeScratch(rawScratch)
		}
	}()
	for j, ptr := range ptrs {
		sub := int(page.ValuePtrSubIndex(ptr))
		if prevJ := seenIdx[sub]; prevJ >= 0 {
			dst[j] = append(dst[j][:0], dst[prevJ]...)
			continue
		}
		valStart := offsets[sub]
		valEnd := offsets[sub+1]
		valLen := int(valEnd - valStart)
		var rawVal []byte
		if valLen > 0 {
			if cap(rawScratch) < valLen {
				if rawScratch != nil {
					putDecodeScratch(rawScratch)
				}
				rawScratch = getDecodeScratch(valLen)
			}
			rawVal = rawScratch[:valLen]
			if _, err := ra.ReadAt(rawVal, rawBase+int64(valStart)); err != nil {
				return true, err
			}
		}
		out, err := f.appendGroupedBatchValue(dst[j][:0], rawVal)
		if err != nil {
			return true, err
		}
		dst[j] = out
		seenIdx[sub] = j
	}
	return true, nil
}

func parseGroupedFramePayloadAll(payload []byte) (FrameHeader, int, [MaxFrameK + 1]uint32, uint32, []byte, error) {
	var offsets [MaxFrameK + 1]uint32
	if len(payload) < FrameHeaderSize {
		return FrameHeader{}, 0, offsets, 0, nil, ErrCorrupt
	}
	if payload[0] != FrameVersion {
		return FrameHeader{}, 0, offsets, 0, nil, ErrCorrupt
	}
	k := int(payload[2])
	if k <= 0 || k > MaxFrameK {
		return FrameHeader{}, 0, offsets, 0, nil, ErrCorrupt
	}
	ridBytes := k * 8
	offsetBytes := (k + 1) * 4
	prefixLen := FrameHeaderSize + ridBytes + offsetBytes
	if len(payload) < prefixLen {
		return FrameHeader{}, 0, offsets, 0, nil, ErrCorrupt
	}
	frame := FrameHeader{
		Version:  payload[0],
		Flags:    payload[1],
		K:        uint8(k),
		Reserved: payload[3],
		DictID:   binary.LittleEndian.Uint64(payload[4:12]),
	}
	ridOff := FrameHeaderSize
	for i := 0; i < k; i++ {
		if binary.LittleEndian.Uint64(payload[ridOff:ridOff+8]) == 0 {
			return FrameHeader{}, 0, offsets, 0, nil, ErrCorrupt
		}
		ridOff += 8
	}
	off := FrameHeaderSize + ridBytes
	prev := uint32(0)
	for i := 0; i < k+1; i++ {
		cur := binary.LittleEndian.Uint32(payload[off : off+4])
		if cur < prev {
			return FrameHeader{}, 0, offsets, 0, nil, ErrCorrupt
		}
		offsets[i] = cur
		prev = cur
		off += 4
	}
	rawLen := offsets[k]
	framePayload, _, err := splitFrameSummaryTrailer(payload, prefixLen, frame.Flags)
	if err != nil {
		return FrameHeader{}, 0, offsets, 0, nil, err
	}
	if len(framePayload) == 0 && rawLen != 0 {
		return FrameHeader{}, 0, offsets, 0, nil, ErrCorrupt
	}
	if frame.Flags&frameFlagEncoded == 0 && uint32(len(framePayload)) != rawLen {
		return FrameHeader{}, 0, offsets, 0, nil, ErrCorrupt
	}
	return frame, k, offsets, rawLen, framePayload, nil
}

func (f *File) appendGroupedRecordBatchFromRecord(header []byte, payload []byte, ptrs []page.ValuePtr, verifyCRC bool, dst [][]byte) error {
	return f.appendGroupedRecordBatchFromRecordBounded(header, payload, ptrs, verifyCRC, dst, nil)
}

func (f *File) appendGroupedRecordBatchFromRecordBounded(header []byte, payload []byte, ptrs []page.ValuePtr, verifyCRC bool, dst [][]byte, budget *groupedBatchBudget) error {
	if len(header) < HeaderSize || len(ptrs) == 0 || len(dst) < len(ptrs) {
		return ErrCorrupt
	}
	first := ptrs[0]
	if first.Offset < valueLogRecordCRCPrefixBytes || !page.ValuePtrIsGrouped(first) {
		return ErrCorrupt
	}
	crcVal := binary.LittleEndian.Uint32(header[0:4])
	if header[4] != Version {
		return ErrCorrupt
	}
	if header[5]&recordFlagGrouped == 0 {
		return ErrCorrupt
	}
	valueLen := binary.LittleEndian.Uint32(header[16:20])
	if recordSizeExceedsMax(valueLen) || int(valueLen) != len(payload) {
		return ErrCorrupt
	}
	expectedLen := uint32(headerWithoutCRC) + valueLen
	for _, ptr := range ptrs {
		if ptr.FileID != first.FileID || ptr.Offset != first.Offset || !page.ValuePtrIsGrouped(ptr) || !page.ValuePtrRecordLengthHintMatches(ptr, expectedLen) {
			return ErrCorrupt
		}
	}
	if verifyCRC {
		f.noteRecordCRCCheckAt(first.Offset)
		if sum := crc.ChecksumParts(header[4:HeaderSize], payload); sum != crcVal {
			return ErrCorrupt
		}
	}

	frame, k, offsets, rawLen, framePayload, err := parseGroupedFramePayloadAll(payload)
	if err != nil {
		return err
	}
	if limits.MaxRecordSize > 0 && int64(rawLen) > limits.MaxRecordSize {
		return ErrRecordTooLarge
	}
	bounded := budget != nil && budget.maxDecodedBytes > 0
	if !bounded {
		for _, ptr := range ptrs {
			subIndex := int(page.ValuePtrSubIndex(ptr))
			if subIndex < 0 || subIndex >= k {
				return ErrCorrupt
			}
			valStart := offsets[subIndex]
			valEnd := offsets[subIndex+1]
			if valEnd < valStart || valEnd > rawLen {
				return ErrCorrupt
			}
		}
	}

	start := int64(first.Offset - 4)
	encoded := frame.Flags&frameFlagEncoded != 0
	if encoded {
		if hit, cacheErr := f.groupedFrameCacheReadBatchAppend(start, verifyCRC, k, &offsets, rawLen, ptrs, dst, budget); hit {
			return cacheErr
		}
	}

	raw := framePayload
	pooledRaw := false
	lockedLargeDecode := false
	unlockLargeDecode := func() {
		if lockedLargeDecode {
			lockedLargeDecode = false
			largeEncodedFrameDecodeMu.Unlock()
		}
	}
	if encoded {
		dictLookup := f.dictLookup
		if rawLen > parallelPreadMaxTaskHintBytes {
			if frame.DictID != 0 && dictLookup != nil {
				dictBytes, dictErr := dictLookup(frame.DictID)
				if dictErr != nil {
					return dictErr
				}
				dictLookup = func(uint64) ([]byte, error) { return dictBytes, nil }
			}
			largeEncodedFrameDecodeMu.Lock()
			lockedLargeDecode = true
		}
		decodeDst := f.takeDecodeScratch(decodeScratchCapForFrame(frame, rawLen))
		pooledRaw = true
		raw, err = decodeFramePayloadWithCipherTo(frame, framePayload, dictLookup, f.cipher, first.FileID, first.Offset-4, rawLen, decodeDst)
		if err != nil {
			f.releaseDecodeScratch(decodeDst)
			unlockLargeDecode()
			return err
		}
		if uint32(len(raw)) != rawLen {
			f.releaseDecodeScratch(raw)
			unlockLargeDecode()
			return ErrCorrupt
		}
	}
	defer func() {
		if pooledRaw {
			f.releaseDecodeScratch(raw)
		}
		unlockLargeDecode()
	}()

	var deferredSlices [][]byte
	for i, ptr := range ptrs {
		if bounded && budget.baseIdx+i >= 2 && budget.decodedBytes >= budget.maxDecodedBytes {
			budget.written = i
			budget.stopped = true
			break
		}
		subIndex := int(page.ValuePtrSubIndex(ptr))
		if subIndex < 0 || subIndex >= k {
			return ErrCorrupt
		}
		valStart := offsets[subIndex]
		valEnd := offsets[subIndex+1]
		if valEnd < valStart || valEnd > rawLen {
			return ErrCorrupt
		}
		valSlice := raw[valStart:valEnd]
		if lockedLargeDecode && f.templateLookup != nil && templ.IsEncodedPayload(valSlice) {
			// Copy remaining requested slices out of decodeScratch so we can
			// release scratch and unlock largeEncodedFrameDecodeMu before
			// invoking templateLookup callbacks, then decode & budget in exact
			// caller order starting at i.
			deferredSlices = make([][]byte, len(ptrs)-i)
			for j := i; j < len(ptrs); j++ {
				sj := int(page.ValuePtrSubIndex(ptrs[j]))
				if sj < 0 || sj >= k {
					// Defer sub-index validation until caller-order budget check.
					continue
				}
				vs, ve := offsets[sj], offsets[sj+1]
				if ve >= vs && ve <= rawLen {
					deferredSlices[j-i] = append([]byte(nil), raw[vs:ve]...)
				}
			}
			break
		}
		out, err := f.appendGroupedBatchValue(dst[i][:0], valSlice)
		if err != nil {
			return err
		}
		if bounded && budget.baseIdx+i >= 2 && budget.decodedBytes+len(out) > budget.maxDecodedBytes {
			budget.written = i
			budget.stopped = true
			break
		}
		dst[i] = out
		if bounded {
			budget.decodedBytes += len(out)
			budget.written = i + 1
		}
	}
	if encoded && verifyCRC && f.groupedFrameCacheAllowsRaw(int(rawLen)) {
		if f.groupedFrameCacheStoreWithRecordLen(start, verifyCRC, expectedLen, k, offsets, raw, true) {
			pooledRaw = false
		}
	}
	if pooledRaw {
		f.releaseDecodeScratch(raw)
		pooledRaw = false
	}
	unlockLargeDecode()
	if len(deferredSlices) > 0 {
		startIdx := len(ptrs) - len(deferredSlices)
		for offsetIdx, slice := range deferredSlices {
			i := startIdx + offsetIdx
			if bounded && budget.baseIdx+i >= 2 && budget.decodedBytes >= budget.maxDecodedBytes {
				budget.written = i
				budget.stopped = true
				break
			}
			subIndex := int(page.ValuePtrSubIndex(ptrs[i]))
			if subIndex < 0 || subIndex >= k {
				return ErrCorrupt
			}
			valStart := offsets[subIndex]
			valEnd := offsets[subIndex+1]
			if valEnd < valStart || valEnd > rawLen {
				return ErrCorrupt
			}
			out, err := f.appendGroupedBatchValue(dst[i][:0], slice)
			if err != nil {
				return err
			}
			if bounded && budget.baseIdx+i >= 2 && budget.decodedBytes+len(out) > budget.maxDecodedBytes {
				budget.written = i
				budget.stopped = true
				break
			}
			dst[i] = out
			if bounded {
				budget.decodedBytes += len(out)
				budget.written = i + 1
			}
		}
	}
	return nil
}

func (f *File) appendGroupedBatchValue(dst []byte, val []byte) ([]byte, error) {
	oldLen := len(dst)
	out, err := appendDecodedTemplatePayload(dst, val, f.templateLookup, f.templateDefCache, f.templateDecodeOpts)
	if err != nil {
		return nil, err
	}
	return f.appendMaybeDecodeLeafLogPayload(out[:oldLen], out[oldLen:])
}
