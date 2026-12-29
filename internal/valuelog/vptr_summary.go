package valuelog

import (
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"sync"

	"treedb.dev/engine/page"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/node"
	templ "treedb.dev/internal/template"
)

const (
	valuePtrSummaryVersion           = byte(1)
	valuePtrSummaryAADTag            = "vptr-summary-v1"
	valuePtrSummaryHeaderSize        = 4 // version(1) + entryCount(1) + distinctFileCount(2)
	valuePtrSummaryCRCSize           = 4
	valuePtrSummaryLenSize           = 4
	valuePtrSummaryEntryHdr          = 3  // subIndex(1) + ptrCount(2)
	valuePtrSummaryPtrSize           = 14 // fileIdx(2) + offset(8) + length(4)
	vptrSummaryStackTrailerBytes     = 4096
	vptrSummaryMaxPooledTrailerBytes = 65536
)

var vptrSummaryTrailerPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, vptrSummaryMaxPooledTrailerBytes)
		return &buf
	},
}

func acquireVPtrSummaryTrailerBuf(size int) (*[]byte, []byte) {
	bufPtr := vptrSummaryTrailerPool.Get().(*[]byte)
	buf := *bufPtr
	if cap(buf) < size {
		allocCap := vptrSummaryMaxPooledTrailerBytes
		if size > allocCap {
			allocCap = size
		}
		buf = make([]byte, size, allocCap)
		*bufPtr = buf
		return bufPtr, buf
	}
	buf = buf[:size]
	*bufPtr = buf
	return bufPtr, buf
}

func releaseVPtrSummaryTrailerBuf(bufPtr *[]byte) {
	if bufPtr == nil {
		return
	}
	buf := *bufPtr
	if cap(buf) == 0 || cap(buf) > vptrSummaryMaxPooledTrailerBytes {
		*bufPtr = nil
		return
	}
	*bufPtr = buf[:0]
	vptrSummaryTrailerPool.Put(bufPtr)
}

// LeafFrameValuePtrEntry stores all value-log ValuePtrs referenced by one
// live sub-record (subIndex in 0..K-1) of an outer-leaf grouped frame.
type LeafFrameValuePtrEntry struct {
	SubIndex uint8
	Ptrs     []page.ValuePtr
}

// LeafFrameValuePtrSummary is the decoded uncompressed ValuePtr summary
// trailer stored outside the compressed/encrypted payload of an outer-leaf
// grouped frame that contains at least one live value-log ValuePtr.
//
// DistinctFileIDs is strictly sorted ascending.
// Entries is strictly sorted ascending by SubIndex; any subIndex in 0..K-1
// omitted from Entries contains zero value-log ValuePtrs.
type LeafFrameValuePtrSummary struct {
	K               uint8
	DistinctFileIDs []uint32
	Entries         []LeafFrameValuePtrEntry
	ptrArena        []page.ValuePtr
	trailerScratch  []byte
	hdrScratch      [HeaderSize + FrameHeaderSize]byte
}

func (s *LeafFrameValuePtrSummary) Reset() {
	if s == nil {
		return
	}
	s.K = 0
	s.DistinctFileIDs = s.DistinctFileIDs[:0]
	s.Entries = s.Entries[:0]
	s.ptrArena = s.ptrArena[:0]
	if s.trailerScratch != nil {
		s.trailerScratch = s.trailerScratch[:0]
	}
}

// MayReferenceAny reports whether the frame summary lists any FileID matching
// singleID (when ids == nil and singleID != 0) or contained in ids.
func (s *LeafFrameValuePtrSummary) MayReferenceAny(singleID uint32, ids map[uint32]struct{}) bool {
	if s == nil || len(s.DistinctFileIDs) == 0 {
		return false
	}
	if ids == nil {
		if singleID == 0 {
			return true
		}
		_, found := slices.BinarySearch(s.DistinctFileIDs, singleID)
		return found
	}
	if len(ids) == 0 {
		return false
	}
	for _, id := range s.DistinctFileIDs {
		if _, ok := ids[id]; ok {
			return true
		}
	}
	return false
}

// SubIndexPtrs returns the value-log ValuePtrs recorded for subIndex, or nil
// when subIndex contains no value-log ValuePtrs.
func (s *LeafFrameValuePtrSummary) SubIndexPtrs(subIndex uint8) []page.ValuePtr {
	if s == nil || len(s.Entries) == 0 {
		return nil
	}
	lo, hi := 0, len(s.Entries)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if s.Entries[mid].SubIndex < subIndex {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(s.Entries) && s.Entries[lo].SubIndex == subIndex {
		return s.Entries[lo].Ptrs
	}
	return nil
}

// ForEachSubIndexPtr invokes fn for every value-log ValuePtr recorded for
// subIndex. Missing subIndexes invoke fn zero times and return nil.
func (s *LeafFrameValuePtrSummary) ForEachSubIndexPtr(subIndex uint8, fn func(page.ValuePtr) error) error {
	for _, ptr := range s.SubIndexPtrs(subIndex) {
		if err := fn(ptr); err != nil {
			return err
		}
	}
	return nil
}

// appendValueLogSummaryAAD appends the canonical domain-separated AAD for a
// grouped frame's ValuePtr summary trailer:
//
//	("vlog", file_id, frame_offset) || "vptr-summary-v1"
func appendValueLogSummaryAAD(dst []byte, fileID uint32, frameOffset uint64) []byte {
	dst = crypto.AppendValueLogAAD(dst, fileID, frameOffset)
	return append(dst, valuePtrSummaryAADTag...)
}

// stripFrameSummaryTrailerBytes splits a grouped frame's post-prefix bytes
// into (framePayload, summaryEnvelope). When FrameFlagHasValuePtrSummary is
// clear, afterPrefix is returned unchanged with a nil summaryEnvelope.
func stripFrameSummaryTrailerBytes(afterPrefix []byte, flags byte) (framePayload, summaryEnvelope []byte, err error) {
	if flags&FrameFlagHasValuePtrSummary == 0 {
		return afterPrefix, nil, nil
	}
	if len(afterPrefix) < valuePtrSummaryLenSize {
		return nil, nil, ErrCorrupt
	}
	trailerLen := binary.LittleEndian.Uint32(afterPrefix[len(afterPrefix)-valuePtrSummaryLenSize:])
	if trailerLen == 0 {
		return nil, nil, ErrCorrupt
	}
	if uint64(trailerLen)+valuePtrSummaryLenSize > uint64(len(afterPrefix)) {
		return nil, nil, ErrCorrupt
	}
	payloadEnd := len(afterPrefix) - valuePtrSummaryLenSize - int(trailerLen)
	envEnd := len(afterPrefix) - valuePtrSummaryLenSize
	return afterPrefix[:payloadEnd:payloadEnd], afterPrefix[payloadEnd:envEnd:envEnd], nil
}

// splitFrameSummaryTrailer splits a grouped frame body (starting at
// FrameHeader) into (framePayload, summaryEnvelope).
func splitFrameSummaryTrailer(body []byte, prefixLen int, flags byte) (framePayload, summaryEnvelope []byte, err error) {
	if prefixLen < 0 || prefixLen > len(body) {
		return nil, nil, ErrCorrupt
	}
	return stripFrameSummaryTrailerBytes(body[prefixLen:], flags)
}

func appendFrameSummaryTrailerBytes(dst, trailer []byte) []byte {
	if len(trailer) == 0 {
		return dst
	}
	dst = append(dst, trailer...)
	var lenBuf [valuePtrSummaryLenSize]byte
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(trailer)))
	return append(dst, lenBuf[:]...)
}

// encodeLeafValuePtrSummaryTo extracts and encodes the uncompressed ValuePtr
// summary trailer for records representing outer-leaf pages.
//
// It returns (nil, false) when:
//   - any record is not a parseable raw or compact leaf page (e.g. template-encoded),
//   - no record contains any value-log ValuePtr (so inline-only frames stay 0 overhead),
//   - distinct file IDs or per-entry pointer counts exceed uint16 limits.
func encodeLeafValuePtrSummaryTo(dst []byte, records []Record) ([]byte, bool) {
	if len(records) == 0 || len(records) > MaxFrameK {
		return nil, false
	}
	type rawEntry struct {
		subIndex uint8
		start    uint32
		count    uint32
	}
	var (
		ptrBuf     [256]page.ValuePtr
		entryBuf   [MaxFrameK]rawEntry
		fileBuf    [64]uint32
		expanded   [page.PageSize]byte
		lastFileID uint32
	)
	allPtrs := ptrBuf[:0]
	entries := entryBuf[:0]
	distinctFiles := fileBuf[:0]

	for i := range records {
		val := records[i].Value
		if templ.IsEncodedPayload(val) {
			return nil, false
		}
		var leafBytes []byte
		if HasCompactLeafLogPayload(val) {
			dec, _, decoded, err := decodeCompactLeafLogPayloadTo(val, expanded[:0])
			if err != nil || !decoded || len(dec) != page.PageSize {
				return nil, false
			}
			leafBytes = dec
		} else if len(val) == page.PageSize {
			leafBytes = val
		} else {
			return nil, false
		}
		n := node.NewNodeView(leafBytes)
		if n.Type() != page.PageTypeLeaf {
			return nil, false
		}
		start := len(allPtrs)
		err := n.ForEachLeafValuePtr(func(ptr page.ValuePtr) error {
			if !page.IsValueLogFileID(ptr.FileID) {
				return nil
			}
			allPtrs = append(allPtrs, ptr)
			if ptr.FileID != lastFileID {
				lastFileID = ptr.FileID
				found := false
				if len(distinctFiles) <= len(fileBuf) {
					for _, id := range distinctFiles {
						if id == ptr.FileID {
							found = true
							break
						}
					}
				}
				if !found {
					distinctFiles = append(distinctFiles, ptr.FileID)
				}
			}
			return nil
		})
		if err != nil {
			return nil, false
		}
		leafCount := len(allPtrs) - start
		if leafCount == 0 {
			continue
		}
		if leafCount > math.MaxUint16 {
			return nil, false
		}
		entries = append(entries, rawEntry{
			subIndex: uint8(i),
			start:    uint32(start),
			count:    uint32(leafCount),
		})
	}
	totalPtrs := len(allPtrs)
	if totalPtrs == 0 || len(entries) == 0 {
		return nil, false
	}
	slices.Sort(distinctFiles)
	distinctFiles = slices.Compact(distinctFiles)
	if len(distinctFiles) == 0 || len(distinctFiles) > math.MaxUint16 {
		return nil, false
	}

	need := valuePtrSummaryHeaderSize +
		len(distinctFiles)*4 +
		len(entries)*valuePtrSummaryEntryHdr +
		totalPtrs*valuePtrSummaryPtrSize +
		valuePtrSummaryCRCSize
	if cap(dst) < need {
		dst = make([]byte, need)
	} else {
		dst = dst[:need]
	}

	dst[0] = valuePtrSummaryVersion
	dst[1] = uint8(len(entries))
	binary.LittleEndian.PutUint16(dst[2:4], uint16(len(distinctFiles)))
	off := valuePtrSummaryHeaderSize
	for _, id := range distinctFiles {
		binary.LittleEndian.PutUint32(dst[off:off+4], id)
		off += 4
	}
	for _, e := range entries {
		dst[off] = e.subIndex
		binary.LittleEndian.PutUint16(dst[off+1:off+3], uint16(e.count))
		off += valuePtrSummaryEntryHdr
		for _, ptr := range allPtrs[e.start : e.start+e.count] {
			fileIdx, ok := slices.BinarySearch(distinctFiles, ptr.FileID)
			if !ok || fileIdx > math.MaxUint16 {
				return nil, false
			}
			binary.LittleEndian.PutUint16(dst[off:off+2], uint16(fileIdx))
			binary.LittleEndian.PutUint64(dst[off+2:off+10], ptr.Offset)
			binary.LittleEndian.PutUint32(dst[off+10:off+14], ptr.Length)
			off += valuePtrSummaryPtrSize
		}
	}
	sum := crc.Checksum(dst[:off])
	binary.LittleEndian.PutUint32(dst[off:off+4], sum)
	return dst, true
}

func decodeLeafValuePtrSummary(k uint8, plain []byte, dst *LeafFrameValuePtrSummary) error {
	if dst == nil {
		return errors.New("valuelog: nil summary dst")
	}
	if len(plain) < valuePtrSummaryHeaderSize+valuePtrSummaryCRCSize {
		return ErrCorrupt
	}
	bodyLen := len(plain) - valuePtrSummaryCRCSize
	wantCRC := binary.LittleEndian.Uint32(plain[bodyLen:])
	if crc.Checksum(plain[:bodyLen]) != wantCRC {
		return ErrCorrupt
	}
	if plain[0] != valuePtrSummaryVersion {
		return ErrCorrupt
	}
	entryCount := int(plain[1])
	distinctCount := int(binary.LittleEndian.Uint16(plain[2:4]))
	if entryCount == 0 || entryCount > int(k) || distinctCount == 0 {
		return ErrCorrupt
	}
	off := valuePtrSummaryHeaderSize
	if off+distinctCount*4 > bodyLen {
		return ErrCorrupt
	}

	dst.Reset()
	dst.K = k
	if cap(dst.DistinctFileIDs) < distinctCount {
		dst.DistinctFileIDs = make([]uint32, distinctCount)
	} else {
		dst.DistinctFileIDs = dst.DistinctFileIDs[:distinctCount]
	}
	var prevFileID uint32
	for i := 0; i < distinctCount; i++ {
		id := binary.LittleEndian.Uint32(plain[off : off+4])
		if !page.IsValueLogFileID(id) || (i > 0 && id <= prevFileID) {
			dst.Reset()
			return ErrCorrupt
		}
		dst.DistinctFileIDs[i] = id
		prevFileID = id
		off += 4
	}

	if cap(dst.Entries) < entryCount {
		dst.Entries = make([]LeafFrameValuePtrEntry, entryCount)
	} else {
		dst.Entries = dst.Entries[:entryCount]
	}
	// First pass validates entry headers and computes total pointer count so
	// ptrArena can be sized once without reallocations invalidating slices.
	scanOff := off
	totalPtrs := 0
	prevSub := -1
	for i := 0; i < entryCount; i++ {
		if scanOff+valuePtrSummaryEntryHdr > bodyLen {
			dst.Reset()
			return ErrCorrupt
		}
		sub := int(plain[scanOff])
		cnt := int(binary.LittleEndian.Uint16(plain[scanOff+1 : scanOff+3]))
		if sub <= prevSub || sub >= int(k) || cnt == 0 {
			dst.Reset()
			return ErrCorrupt
		}
		prevSub = sub
		scanOff += valuePtrSummaryEntryHdr
		bytesNeeded := cnt * valuePtrSummaryPtrSize
		if scanOff+bytesNeeded > bodyLen {
			dst.Reset()
			return ErrCorrupt
		}
		totalPtrs += cnt
		scanOff += bytesNeeded
	}
	if scanOff != bodyLen {
		dst.Reset()
		return ErrCorrupt
	}

	if cap(dst.ptrArena) < totalPtrs {
		dst.ptrArena = make([]page.ValuePtr, totalPtrs)
	} else {
		dst.ptrArena = dst.ptrArena[:totalPtrs]
	}
	arenaPos := 0
	for i := 0; i < entryCount; i++ {
		sub := plain[off]
		cnt := int(binary.LittleEndian.Uint16(plain[off+1 : off+3]))
		off += valuePtrSummaryEntryHdr
		ptrs := dst.ptrArena[arenaPos : arenaPos+cnt : arenaPos+cnt]
		for j := 0; j < cnt; j++ {
			fileIdx := int(binary.LittleEndian.Uint16(plain[off : off+2]))
			if fileIdx >= distinctCount {
				dst.Reset()
				return ErrCorrupt
			}
			ptrs[j] = page.ValuePtr{
				FileID: dst.DistinctFileIDs[fileIdx],
				Offset: binary.LittleEndian.Uint64(plain[off+2 : off+10]),
				Length: binary.LittleEndian.Uint32(plain[off+10 : off+14]),
			}
			off += valuePtrSummaryPtrSize
		}
		dst.Entries[i] = LeafFrameValuePtrEntry{
			SubIndex: sub,
			Ptrs:     ptrs,
		}
		arenaPos += cnt
	}
	return nil
}

// ReadLeafFrameValuePtrSummary reads and decodes the uncompressed ValuePtr
// summary trailer of the grouped outer-leaf frame referenced by ptr without
// decrypting or decompressing the frame payload.
//
// verifyCRC is intentionally unused on this fast path because only the record
// header, frame header, trailing 4-byte length delimiter, and summary envelope
// are read (never the frame prefix or compressed/encrypted payload bytes).
// Summary integrity is always checked via the trailer CRC32C and, when
// FrameFlagEncrypted is set, AEAD authentication using domain-separated AAD.
//
// Returns (true, nil) when the frame carries FrameFlagHasValuePtrSummary and
// its summary was authenticated (if encrypted) and decoded into dst.
// Returns (false, nil) for legacy/ungrouped frames without the flag so callers
// can fall back seamlessly to normal payload decoding.
func (s *Set) ReadLeafFrameValuePtrSummary(ptr page.ValuePtr, verifyCRC bool, dst *LeafFrameValuePtrSummary) (bool, error) {
	if s == nil {
		return false, ErrCorrupt
	}
	f, ok := s.Files[ptr.FileID]
	if !ok {
		return false, &fileNotFoundError{id: ptr.FileID, inSnapshot: true}
	}
	return f.ReadLeafFrameValuePtrSummary(ptr, verifyCRC, dst)
}

// ReadLeafFrameValuePtrSummary reads and decodes the uncompressed ValuePtr
// summary trailer for ptr without decrypting or decompressing the frame payload.
//
// verifyCRC is unused on this fast path: only the trailer CRC32C (and AEAD tag
// when encrypted) is verified, not the outer record CRC32C, frame prefix, or
// payload bytes.
func (f *File) ReadLeafFrameValuePtrSummary(ptr page.ValuePtr, verifyCRC bool, dst *LeafFrameValuePtrSummary) (bool, error) {
	hasRemote := f != nil && f.remote != nil && f.remote.reader != nil
	if f == nil || (!hasRemote && f.File == nil) {
		return false, errors.New("valuelog: nil file")
	}
	if !page.ValuePtrIsGrouped(ptr) || ptr.Offset < valueLogRecordCRCPrefixBytes {
		return false, nil
	}
	if err := f.ensureCurrentWritableReadableFor(ptr); err != nil {
		return false, err
	}
	start := int64(ptr.Offset - valueLogRecordCRCPrefixBytes)

	var (
		frameFlags byte
		k          uint8
		summaryEnv []byte
	)

	if data, _ := f.mmapData.Load().([]byte); data != nil {
		if refreshed, readable, full := f.ensureMmapRecordInitialRange(data, ptr, start); readable {
			data = refreshed
			header := data[start : start+HeaderSize : start+HeaderSize]
			if header[4] != Version {
				return false, ErrCorrupt
			}
			if header[5]&recordFlagGrouped == 0 {
				return false, nil
			}
			valueLen := binary.LittleEndian.Uint32(header[16:20])
			if recordSizeExceedsMax(valueLen) {
				return false, ErrRecordTooLarge
			}
			expectedLen := uint32(headerWithoutCRC) + valueLen
			if !page.ValuePtrRecordLengthHintMatches(ptr, expectedLen) {
				return false, ErrCorrupt
			}
			if valueLen < FrameHeaderSize {
				return false, ErrCorrupt
			}
			end := start + HeaderSize + int64(valueLen)
			if !full || end > int64(len(data)) {
				if refreshed, ok := f.ensureMmapRangeReadable(data, start, end); ok {
					data = refreshed
				} else {
					goto readAtPath
				}
			}
			body := data[start+HeaderSize : end : end]
			if body[0] != FrameVersion {
				return false, ErrCorrupt
			}
			k = body[2]
			if k == 0 || int(k) > MaxFrameK {
				return false, ErrCorrupt
			}
			frameFlags = body[1]
			if frameFlags&FrameFlagHasValuePtrSummary == 0 {
				return false, nil
			}
			prefixLen := FrameHeaderSize + int(k)*8 + (int(k)+1)*4
			if prefixLen > len(body) {
				return false, ErrCorrupt
			}
			var splitErr error
			_, summaryEnv, splitErr = splitFrameSummaryTrailer(body, prefixLen, frameFlags)
			if splitErr != nil {
				return false, splitErr
			}
			f.recordMmapReadHit(ptr.Offset)
			goto decodeSummary
		}
	}

readAtPath:
	{
		if hasRemote {
			return f.readLeafFrameValuePtrSummaryRemoteAt(ptr, start, verifyCRC, dst)
		}
		var hdrAndFrame []byte
		if dst != nil {
			hdrAndFrame = dst.hdrScratch[:]
		} else {
			hdrAndFrame = make([]byte, HeaderSize+FrameHeaderSize)
		}
		if _, err := f.File.ReadAt(hdrAndFrame, start); err != nil {
			return false, err
		}
		if hdrAndFrame[4] != Version {
			return false, ErrCorrupt
		}
		if hdrAndFrame[5]&recordFlagGrouped == 0 {
			return false, nil
		}
		valueLen := binary.LittleEndian.Uint32(hdrAndFrame[16:20])
		if recordSizeExceedsMax(valueLen) {
			return false, ErrRecordTooLarge
		}
		expectedLen := uint32(headerWithoutCRC) + valueLen
		if !page.ValuePtrRecordLengthHintMatches(ptr, expectedLen) {
			return false, ErrCorrupt
		}
		if valueLen < FrameHeaderSize {
			return false, ErrCorrupt
		}
		fh := hdrAndFrame[HeaderSize:]
		if fh[0] != FrameVersion {
			return false, ErrCorrupt
		}
		k = fh[2]
		if k == 0 || int(k) > MaxFrameK {
			return false, ErrCorrupt
		}
		frameFlags = fh[1]
		if frameFlags&FrameFlagHasValuePtrSummary == 0 {
			return false, nil
		}
		prefixLen := FrameHeaderSize + int(k)*8 + (int(k)+1)*4
		if uint64(prefixLen)+valuePtrSummaryLenSize > uint64(valueLen) {
			return false, ErrCorrupt
		}
		recordEnd := start + HeaderSize + int64(valueLen)
		lenBuf := hdrAndFrame[:valuePtrSummaryLenSize]
		if _, err := f.File.ReadAt(lenBuf, recordEnd-valuePtrSummaryLenSize); err != nil {
			return false, err
		}
		trailerLen := binary.LittleEndian.Uint32(lenBuf)
		if trailerLen == 0 || uint64(trailerLen)+valuePtrSummaryLenSize > uint64(valueLen-uint32(prefixLen)) {
			return false, ErrCorrupt
		}
		trailerOff := recordEnd - valuePtrSummaryLenSize - int64(trailerLen)
		if dst != nil && trailerLen <= vptrSummaryStackTrailerBytes {
			// Reuse bounded <=4 KiB scratch on dst instead of a function-local
			// [4096]byte array: decodeLeafValuePtrSummary verifies CRC32C via
			// hash/crc32 (indirect arch function pointer), which marks plain as
			// escaping and would move a local [4096]byte array to the heap.
			if cap(dst.trailerScratch) < int(trailerLen) {
				dst.trailerScratch = make([]byte, trailerLen, vptrSummaryStackTrailerBytes)
			} else {
				dst.trailerScratch = dst.trailerScratch[:trailerLen]
			}
			if _, err := f.File.ReadAt(dst.trailerScratch, trailerOff); err != nil {
				return false, err
			}
			summaryEnv = dst.trailerScratch
		} else if trailerLen <= vptrSummaryMaxPooledTrailerBytes {
			pooledPtr, buf := acquireVPtrSummaryTrailerBuf(int(trailerLen))
			defer releaseVPtrSummaryTrailerBuf(pooledPtr)
			if _, err := f.File.ReadAt(buf, trailerOff); err != nil {
				return false, err
			}
			summaryEnv = buf
		} else {
			buf := make([]byte, trailerLen)
			if _, err := f.File.ReadAt(buf, trailerOff); err != nil {
				return false, err
			}
			summaryEnv = buf
		}
	}

decodeSummary:
	// verifyCRC is unused here: the fast path does not read the frame prefix or
	// payload bytes, so integrity relies on the AEAD tag (when encrypted) plus
	// the trailer CRC32C verified in decodeLeafValuePtrSummary.
	_ = verifyCRC
	plain := summaryEnv
	if frameFlags&FrameFlagEncrypted != 0 {
		if f.cipher == nil {
			return false, crypto.ErrMissingKeyRing
		}
		var aadBuf [31]byte
		aad := appendValueLogSummaryAAD(aadBuf[:0], f.ID, uint64(start))
		decBuf := f.cipher.GetScratch(len(summaryEnv))
		var openErr error
		plain, openErr = f.cipher.OpenFrame(decBuf[:0], summaryEnv, aad)
		if openErr != nil {
			f.cipher.PutScratch(decBuf)
			return false, openErr
		}
		defer f.cipher.PutScratch(plain)
	}
	if err := decodeLeafValuePtrSummary(k, plain, dst); err != nil {
		return false, err
	}
	return true, nil
}

// readLeafFrameValuePtrSummaryRemoteAt handles remote io.ReaderAt segments out
// of line so interface calls on f.remote never cause local *os.File stack
// buffers in ReadLeafFrameValuePtrSummary to escape to the heap.
func (f *File) readLeafFrameValuePtrSummaryRemoteAt(ptr page.ValuePtr, start int64, verifyCRC bool, dst *LeafFrameValuePtrSummary) (bool, error) {
	_ = verifyCRC
	ra := f.remote
	if ra == nil || ra.reader == nil {
		return false, errors.New("valuelog: nil file")
	}
	var hdrAndFrame [HeaderSize + FrameHeaderSize]byte
	if _, err := ra.ReadAt(hdrAndFrame[:], start); err != nil {
		return false, err
	}
	if hdrAndFrame[4] != Version {
		return false, ErrCorrupt
	}
	if hdrAndFrame[5]&recordFlagGrouped == 0 {
		return false, nil
	}
	valueLen := binary.LittleEndian.Uint32(hdrAndFrame[16:20])
	if recordSizeExceedsMax(valueLen) {
		return false, ErrRecordTooLarge
	}
	expectedLen := uint32(headerWithoutCRC) + valueLen
	if !page.ValuePtrRecordLengthHintMatches(ptr, expectedLen) {
		return false, ErrCorrupt
	}
	if valueLen < FrameHeaderSize {
		return false, ErrCorrupt
	}
	fh := hdrAndFrame[HeaderSize:]
	if fh[0] != FrameVersion {
		return false, ErrCorrupt
	}
	k := fh[2]
	if k == 0 || int(k) > MaxFrameK {
		return false, ErrCorrupt
	}
	frameFlags := fh[1]
	if frameFlags&FrameFlagHasValuePtrSummary == 0 {
		return false, nil
	}
	prefixLen := FrameHeaderSize + int(k)*8 + (int(k)+1)*4
	if uint64(prefixLen)+valuePtrSummaryLenSize > uint64(valueLen) {
		return false, ErrCorrupt
	}
	recordEnd := start + HeaderSize + int64(valueLen)
	var lenBuf [valuePtrSummaryLenSize]byte
	if _, err := ra.ReadAt(lenBuf[:], recordEnd-valuePtrSummaryLenSize); err != nil {
		return false, err
	}
	trailerLen := binary.LittleEndian.Uint32(lenBuf[:])
	if trailerLen == 0 || uint64(trailerLen)+valuePtrSummaryLenSize > uint64(valueLen-uint32(prefixLen)) {
		return false, ErrCorrupt
	}
	trailerOff := recordEnd - valuePtrSummaryLenSize - int64(trailerLen)
	var summaryEnv []byte
	if trailerLen <= vptrSummaryMaxPooledTrailerBytes {
		pooledPtr, buf := acquireVPtrSummaryTrailerBuf(int(trailerLen))
		defer releaseVPtrSummaryTrailerBuf(pooledPtr)
		if _, err := ra.ReadAt(buf, trailerOff); err != nil {
			return false, err
		}
		summaryEnv = buf
	} else {
		buf := make([]byte, trailerLen)
		if _, err := ra.ReadAt(buf, trailerOff); err != nil {
			return false, err
		}
		summaryEnv = buf
	}
	plain := summaryEnv
	if frameFlags&FrameFlagEncrypted != 0 {
		if f.cipher == nil {
			return false, crypto.ErrMissingKeyRing
		}
		var aadBuf [31]byte
		aad := appendValueLogSummaryAAD(aadBuf[:0], f.ID, uint64(start))
		decBuf := f.cipher.GetScratch(len(summaryEnv))
		var openErr error
		plain, openErr = f.cipher.OpenFrame(decBuf[:0], summaryEnv, aad)
		if openErr != nil {
			f.cipher.PutScratch(decBuf)
			return false, openErr
		}
		defer f.cipher.PutScratch(plain)
	}
	if err := decodeLeafValuePtrSummary(k, plain, dst); err != nil {
		return false, err
	}
	return true, nil
}
