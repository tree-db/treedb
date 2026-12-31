package typedcolumn

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync/atomic"
)

// ErrDictPointLookupBudgetExceeded is returned by LookupValuesByCodesBounded
// when materializing the requested strings would exceed the caller's byte budget.
var ErrDictPointLookupBudgetExceeded = errors.New("typedcolumn: dictionary point lookup budget exceeded")

// RawDictBlockFormat identifies the raw on-disk encoding of a single column's
// dictionary payload extracted without materializing a full FlatDictionary.
type RawDictBlockFormat uint8

const (
	RawDictBlockUnknown RawDictBlockFormat = iota
	RawDictBlockFrontCoded
	RawDictBlockDense
	RawDictBlockFSST
	RawDictBlockIndexedRaw
	RawDictBlockLegacyDense
	RawDictBlockLegacyRaw
)

// RawDictionaryColumnBlock holds a single column's decompressed (or zero-copy
// uncompressed) dictionary block bytes so callers can resolve sparse code->string
// and sorted string->code point lookups without allocating a multi-gigabyte
// FlatDictionary arena or offsets slice. Callers must call Release when done.
type RawDictionaryColumnBlock struct {
	Name              string
	Entries           int
	Format            RawDictBlockFormat
	Data              []byte
	Owned             bool
	Validated         bool
	StrictlyAscending bool

	scratchHolder *[]byte
	scratchBuf    []byte
}

var (
	rawDictPointBlocksExtracted   atomic.Int64
	rawDictPointBytesDecompressed atomic.Int64
	rawDictPointFullDecodeAvoided atomic.Int64
)

// RawDictPointLookupStatsSnapshot returns diagnostic counters for raw
// dictionary point lookups (primarily for tests and benchmarks).
func RawDictPointLookupStatsSnapshot() (blocksExtracted, bytesDecompressed int64) {
	return rawDictPointBlocksExtracted.Load(), rawDictPointBytesDecompressed.Load()
}

// RawBytesLen returns the retained backing buffer capacity owned by b
// (0 for zero-copy slices pointing into an mmap or caller buffer).
func (b *RawDictionaryColumnBlock) RawBytesLen() int {
	if b == nil || !b.Owned {
		return 0
	}
	return max(cap(b.scratchBuf), cap(b.Data))
}

// Release returns any pooled decompression scratch buffer owned by b.
// Calling Release multiple times or on a nil receiver is safe.
func (b *RawDictionaryColumnBlock) Release() {
	if b == nil {
		return
	}
	if b.Owned && b.scratchHolder != nil {
		putDictBlockScratch(b.scratchHolder, b.scratchBuf)
	}
	b.Data = nil
	b.Owned = false
	b.scratchHolder = nil
	b.scratchBuf = nil
}

// ExtractDictionaryColumnBlock locates and decompresses (if compressed) ONLY
// colName's dictionary payload from i without decoding other columns or
// building a full FlatDictionary arena. Entry count mismatches fail closed.
func (i ColumnPartImage) ExtractDictionaryColumnBlock(colName string, expectedCardinality uint32) (*RawDictionaryColumnBlock, error) {
	rb, _, err := i.ExtractDictionaryColumnBlockWithReserve(colName, expectedCardinality, nil, nil)
	return rb, err
}

// ExtractDictionaryColumnBlockWithReserve behaves like
// ExtractDictionaryColumnBlock while reserving decompression memory via
// reserveFn BEFORE allocating or decompressing any compressed dictionary
// section or per-column compressed block. If reserveFn returns false, it
// returns ErrDictPointLookupBudgetExceeded without decompressing. On any later
// error inside extraction, releaseFn is invoked for all bytes reserved during
// this call. On success, reservedBytes reports the total bytes reserved for
// the returned block (0 when uncompressed or reserveFn == nil) that the caller
// owns and should release via releaseFn once b.Release() is called.
func (i ColumnPartImage) ExtractDictionaryColumnBlockWithReserve(
	colName string,
	expectedCardinality uint32,
	reserveFn func(int64) bool,
	releaseFn func(int64),
) (*RawDictionaryColumnBlock, int64, error) {
	if err := i.validateForRead(); err != nil {
		return nil, 0, err
	}
	sections := i.sectionsByKind(ColumnPartImageSectionDictionaries)
	if len(sections) == 0 {
		return nil, 0, fmt.Errorf("typedcolumn: missing dictionary section for column %s", colName)
	}
	if len(sections) != 1 {
		return nil, 0, fmt.Errorf("typedcolumn: image has %d dictionary sections, want 1", len(sections))
	}
	sec := sections[0]
	var secReserved int64
	if sec.Compression != CompressionNone && reserveFn != nil {
		switch sec.Encoding {
		case 0, EncodingDictionaryDense:
			rawBytes := sec.RawBytes
			if rawBytes <= 0 {
				rawBytes = sec.Length
			}
			// Only enforce budget when rawBytes is within valid format bounds;
			// out-of-bounds headers must fail closed as corruption in dictionarySectionBytes.
			if rawBytes > 0 && rawBytes <= maxCompressedDictionarySectionRawBytes {
				if !reserveFn(int64(rawBytes)) {
					return nil, 0, ErrDictPointLookupBudgetExceeded
				}
				secReserved = int64(rawBytes)
			}
		}
	}
	dictionaryBytes, err := i.dictionarySectionBytes(sec)
	if err != nil {
		if secReserved > 0 && releaseFn != nil {
			releaseFn(secReserved)
		}
		return nil, 0, err
	}
	if sec.Compression != CompressionNone {
		rawDictPointBytesDecompressed.Add(int64(len(dictionaryBytes)))
	}
	rb, colReserved, err := extractDictionaryColumnBlockFromSectionBytesWithReserve(sec.Encoding, dictionaryBytes, colName, expectedCardinality, reserveFn, releaseFn)
	if err != nil {
		if secReserved > 0 && releaseFn != nil {
			releaseFn(secReserved)
		}
		return nil, 0, err
	}
	if colReserved > 0 {
		// Per-column decompression produced an independent buffer (rb.Owned == true),
		// so the whole-section decompressed buffer is no longer retained by rb.
		if secReserved > 0 && releaseFn != nil {
			releaseFn(secReserved)
		}
		return rb, colReserved, nil
	}
	// rb.Data slices dictionaryBytes directly; if the section itself was
	// decompressed into a fresh buffer, keep secReserved accounted until Release.
	return rb, secReserved, nil
}

func extractDictionaryColumnBlockFromSectionBytesWithReserve(
	encoding Encoding,
	dictionaryBytes []byte,
	colName string,
	expectedCardinality uint32,
	reserveFn func(int64) bool,
	releaseFn func(int64),
) (*RawDictionaryColumnBlock, int64, error) {
	switch encoding {
	case EncodingDictionaryDense:
		return extractDenseOrIndexedDictColumnBlockWithReserve(dictionaryBytes, colName, expectedCardinality, reserveFn, releaseFn)
	case 0:
		rb, err := extractLegacyRawDictColumnBlock(dictionaryBytes, colName, expectedCardinality)
		return rb, 0, err
	default:
		return nil, 0, fmt.Errorf("typedcolumn: dictionaries encoding=%s is unsupported", encoding)
	}
}

func extractDenseOrIndexedDictColumnBlockWithReserve(
	dictionaryBytes []byte,
	colName string,
	expectedCardinality uint32,
	reserveFn func(int64) bool,
	releaseFn func(int64),
) (*RawDictionaryColumnBlock, int64, error) {
	dec := columnPartImageDecoder{data: dictionaryBytes}
	magic, err := dec.u32()
	if err != nil {
		return nil, 0, err
	}
	if magic != dictionaryDenseMagic {
		return nil, 0, fmt.Errorf("typedcolumn: invalid dense dictionary magic 0x%x", magic)
	}
	version, err := dec.u16()
	if err != nil {
		return nil, 0, err
	}
	if version != dictionaryDenseVersion && version != dictionaryIndexedVersion {
		return nil, 0, fmt.Errorf("typedcolumn: unsupported dense dictionary version %d", version)
	}
	if reserved, err := dec.u16(); err != nil {
		return nil, 0, err
	} else if reserved != 0 {
		return nil, 0, fmt.Errorf("typedcolumn: dense dictionary reserved=%d want 0", reserved)
	}
	count, err := dec.u32()
	if err != nil {
		return nil, 0, err
	}
	if version == dictionaryIndexedVersion {
		table, err := parseIndexedDictionaryTable(dictionaryBytes, &dec, count)
		if err != nil {
			return nil, 0, err
		}
		for _, col := range table {
			if col.name != colName {
				continue
			}
			if uint64(col.entryCount) != uint64(expectedCardinality) {
				return nil, 0, fmt.Errorf("typedcolumn: dictionary %s entry count %d does not match cardinality %d", col.name, col.entryCount, expectedCardinality)
			}
			var format RawDictBlockFormat
			switch col.flags {
			case dictionaryIndexedFlagFrontCoded:
				format = RawDictBlockFrontCoded
			case dictionaryIndexedFlagDense:
				format = RawDictBlockDense
			case dictionaryIndexedFlagFSST:
				format = RawDictBlockFSST
			case 0:
				format = RawDictBlockIndexedRaw
			default:
				return nil, 0, fmt.Errorf("typedcolumn: indexed dictionary %s unsupported flags=0x%x", col.name, col.flags)
			}
			payload := dictionaryBytes[col.offset : col.offset+col.compressedLen]
			if col.codec == CompressionNone {
				if len(payload) != col.rawLen {
					return nil, 0, fmt.Errorf("typedcolumn: dictionary column %s bytes=%d want raw bytes=%d", col.name, len(payload), col.rawLen)
				}
				rawDictPointBlocksExtracted.Add(1)
				return &RawDictionaryColumnBlock{
					Name:    col.name,
					Entries: col.entryCount,
					Format:  format,
					Data:    payload,
					Owned:   false,
				}, 0, nil
			}
			needCap := dictBlockNeededScratchCap(col.codec, col.rawLen)
			var colReserved int64
			if reserveFn != nil && needCap > 0 {
				if !reserveFn(int64(needCap)) {
					return nil, 0, ErrDictPointLookupBudgetExceeded
				}
				colReserved = int64(needCap)
			}
			var (
				scratchHolder *[]byte
				scratch       []byte
			)
			if (col.codec == CompressionZSTD || col.codec == CompressionMinLZ) && needCap <= dictBlockLargeScratchMaxCap {
				scratchHolder, scratch = getDictBlockScratchFor(needCap)
			}
			blockBytes, nextScratch, err := decompressDictionaryColumnBlockInto(col.name, payload, col.codec, col.rawLen, scratch)
			if err != nil {
				if scratchHolder != nil {
					putDictBlockScratch(scratchHolder, nextScratch)
				}
				if colReserved > 0 && releaseFn != nil {
					releaseFn(colReserved)
				}
				return nil, 0, err
			}
			rawDictPointBlocksExtracted.Add(1)
			rawDictPointBytesDecompressed.Add(int64(len(blockBytes)))
			var scratchBuf []byte
			if scratchHolder != nil {
				// Return unclipped nextScratch on Release; if blockBytes did not
				// reuse scratch and exceeds poolable cap, return nextScratch now.
				if cap(nextScratch) > 0 && cap(nextScratch) <= dictBlockLargeScratchMaxCap &&
					(len(blockBytes) == 0 || &blockBytes[0] == &nextScratch[:cap(nextScratch)][0]) {
					scratchBuf = nextScratch
				} else {
					putDictBlockScratch(scratchHolder, nextScratch)
					scratchHolder = nil
				}
			}
			return &RawDictionaryColumnBlock{
				Name:          col.name,
				Entries:       col.entryCount,
				Format:        format,
				Data:          blockBytes,
				Owned:         true,
				scratchHolder: scratchHolder,
				scratchBuf:    scratchBuf,
			}, colReserved, nil
		}
		return nil, 0, fmt.Errorf("typedcolumn: missing dictionary for column %s", colName)
	}

	// Legacy v1 dense dictionary section.
	total, err := dec.boundedCount(count, 8, "dictionaries")
	if err != nil {
		return nil, 0, err
	}
	var (
		found        bool
		foundEntries int
		foundStart   int
		foundEnd     int
	)
	seenNames := make(map[string]struct{}, total)
	for idx := 0; idx < total; idx++ {
		name, err := dec.str()
		if err != nil {
			return nil, 0, err
		}
		if _, exists := seenNames[name]; exists {
			return nil, 0, fmt.Errorf("typedcolumn: duplicate dictionary %s", name)
		}
		seenNames[name] = struct{}{}
		entryCount, err := dec.u32()
		if err != nil {
			return nil, 0, err
		}
		entries, err := dec.boundedCount(entryCount, 4, "dictionary entries")
		if err != nil {
			return nil, 0, err
		}
		colStart := dec.offset
		for j := 0; j < entries; j++ {
			if _, err := dec.strBytes(); err != nil {
				return nil, 0, err
			}
		}
		if name == colName {
			if uint64(entries) != uint64(expectedCardinality) {
				return nil, 0, fmt.Errorf("typedcolumn: dictionary %s entry count %d does not match cardinality %d", name, entries, expectedCardinality)
			}
			found = true
			foundEntries = entries
			foundStart = colStart
			foundEnd = dec.offset
		}
	}
	if err := dec.finish(); err != nil {
		return nil, 0, err
	}
	if !found {
		return nil, 0, fmt.Errorf("typedcolumn: missing dictionary for column %s", colName)
	}
	rawDictPointBlocksExtracted.Add(1)
	return &RawDictionaryColumnBlock{
		Name:    colName,
		Entries: foundEntries,
		Format:  RawDictBlockLegacyDense,
		Data:    dictionaryBytes[foundStart:foundEnd],
		Owned:   false,
	}, 0, nil
}

func extractLegacyRawDictColumnBlock(dictionaryBytes []byte, colName string, expectedCardinality uint32) (*RawDictionaryColumnBlock, error) {
	dec := columnPartImageDecoder{data: dictionaryBytes}
	count, err := dec.u32()
	if err != nil {
		return nil, err
	}
	total, err := dec.boundedCount(count, 8, "dictionaries")
	if err != nil {
		return nil, err
	}
	var (
		found        bool
		foundEntries int
		foundStart   int
		foundEnd     int
	)
	seenNames := make(map[string]struct{}, total)
	for idx := 0; idx < total; idx++ {
		name, err := dec.str()
		if err != nil {
			return nil, err
		}
		if _, exists := seenNames[name]; exists {
			return nil, fmt.Errorf("typedcolumn: duplicate dictionary %s", name)
		}
		seenNames[name] = struct{}{}
		entryCount, err := dec.u32()
		if err != nil {
			return nil, err
		}
		entries, err := dec.boundedCount(entryCount, 12, "dictionary entries")
		if err != nil {
			return nil, err
		}
		colStart := dec.offset
		for j := 0; j < entries; j++ {
			if _, err := dec.i64(); err != nil {
				return nil, err
			}
			if _, err := dec.strBytes(); err != nil {
				return nil, err
			}
		}
		if name == colName {
			if uint64(entries) != uint64(expectedCardinality) {
				return nil, fmt.Errorf("typedcolumn: dictionary %s entry count %d does not match cardinality %d", name, entries, expectedCardinality)
			}
			found = true
			foundEntries = entries
			foundStart = colStart
			foundEnd = dec.offset
		}
	}
	if err := dec.finish(); err != nil {
		return nil, err
	}
	if !found {
		return nil, fmt.Errorf("typedcolumn: missing dictionary for column %s", colName)
	}
	rawDictPointBlocksExtracted.Add(1)
	return &RawDictionaryColumnBlock{
		Name:    colName,
		Entries: foundEntries,
		Format:  RawDictBlockLegacyRaw,
		Data:    dictionaryBytes[foundStart:foundEnd],
		Owned:   false,
	}, nil
}

// LookupValuesByCodes resolves a sparse set of dictionary codes to their string
// values directly from b without building a FlatDictionary arena. On the first
// unvalidated pass over b, every entry and structural invariant (including
// strict bytewise ascending order when requireStrictlyAscending is true) is
// validated fail-closed.
func (b *RawDictionaryColumnBlock) LookupValuesByCodes(codes []uint32, requireStrictlyAscending bool) (map[uint32]string, error) {
	vals, _, err := b.LookupValuesByCodesBounded(codes, requireStrictlyAscending, 0)
	return vals, err
}

const dictPointLookupPerEntryOverheadBytes = 48

// LookupValuesByCodesBounded behaves like LookupValuesByCodes while bounding
// the allocated map and string-copy bytes to maxBytes (when maxBytes > 0).
// If copying the requested values would exceed maxBytes, it stops immediately
// and returns ErrDictPointLookupBudgetExceeded.
func (b *RawDictionaryColumnBlock) LookupValuesByCodesBounded(codes []uint32, requireStrictlyAscending bool, maxBytes int64) (map[uint32]string, int64, error) {
	if maxBytes <= 0 {
		return b.LookupValuesByCodesWithReserve(codes, requireStrictlyAscending, nil, nil)
	}
	var used int64
	reserveFn := func(delta int64) bool {
		if delta <= 0 {
			return true
		}
		if used+delta > maxBytes {
			return false
		}
		used += delta
		return true
	}
	releaseFn := func(delta int64) {
		if delta > 0 {
			used -= delta
		}
	}
	return b.LookupValuesByCodesWithReserve(codes, requireStrictlyAscending, reserveFn, releaseFn)
}

// LookupValuesByCodesWithReserve behaves like LookupValuesByCodes while
// reserving map overhead and each copied string's byte length atomically via
// reserveFn BEFORE allocating/copying. If reserveFn returns false, all bytes
// reserved during this call are released via releaseFn and
// ErrDictPointLookupBudgetExceeded is returned. On any error after reserving
// bytes, releaseFn is invoked for all bytes reserved during this call before
// returning. On success, reservedBytes reports the total bytes reserved (which
// the caller owns and should release via releaseFn when no longer retained).
func (b *RawDictionaryColumnBlock) LookupValuesByCodesWithReserve(
	codes []uint32,
	requireStrictlyAscending bool,
	reserveFn func(int64) bool,
	releaseFn func(int64),
) (map[uint32]string, int64, error) {
	if b == nil {
		return nil, 0, fmt.Errorf("typedcolumn: nil raw dictionary block")
	}
	if b.Entries < 0 {
		return nil, 0, fmt.Errorf("typedcolumn: dictionary %s negative entry count=%d", b.Name, b.Entries)
	}
	for _, c := range codes {
		if uint64(c) >= uint64(b.Entries) {
			return nil, 0, fmt.Errorf("typedcolumn: dictionary %s code %d outside cardinality %d", b.Name, c, b.Entries)
		}
	}
	if len(codes) == 0 && b.Validated && (!requireStrictlyAscending || b.StrictlyAscending) {
		return nil, 0, nil
	}
	sorted := make([]uint32, len(codes))
	copy(sorted, codes)
	slices.Sort(sorted)
	sorted = slices.Compact(sorted)

	var reserved int64
	reserve := func(delta int64) bool {
		if delta <= 0 {
			return true
		}
		if reserveFn != nil && !reserveFn(delta) {
			return false
		}
		reserved += delta
		return true
	}
	rollback := func() {
		if reserved > 0 && releaseFn != nil {
			releaseFn(reserved)
		}
		reserved = 0
	}

	baseOverhead := int64(len(sorted)) * dictPointLookupPerEntryOverheadBytes
	if !reserve(baseOverhead) {
		return nil, 0, ErrDictPointLookupBudgetExceeded
	}

	rawDictPointFullDecodeAvoided.Add(1)

	var (
		out map[uint32]string
		err error
	)
	switch b.Format {
	case RawDictBlockFrontCoded:
		out, err = b.lookupFrontCodedValuesByCodes(sorted, requireStrictlyAscending, reserve)
	case RawDictBlockDense, RawDictBlockLegacyDense:
		out, err = b.lookupDenseValuesByCodes(sorted, requireStrictlyAscending, reserve)
	case RawDictBlockFSST:
		out, err = b.lookupFSSTValuesByCodes(sorted, requireStrictlyAscending, reserve)
	case RawDictBlockIndexedRaw, RawDictBlockLegacyRaw:
		out, err = b.lookupRawValuesByCodes(sorted, requireStrictlyAscending, reserve)
	default:
		err = fmt.Errorf("typedcolumn: dictionary %s unsupported raw block format %d", b.Name, b.Format)
	}
	if err != nil {
		rollback()
		return nil, 0, err
	}
	return out, reserved, nil
}

func (b *RawDictionaryColumnBlock) lookupFrontCodedValuesByCodes(sortedTargets []uint32, requireStrictlyAscending bool, reserve func(int64) bool) (map[uint32]string, error) {
	blockBytes := b.Data
	entries := b.Entries
	nData := len(blockBytes)
	if entries == 0 {
		if nData == dictionaryFrontCodedHeaderBytes {
			if total := binary.LittleEndian.Uint64(blockBytes[:dictionaryFrontCodedHeaderBytes]); total != 0 {
				return nil, fmt.Errorf("typedcolumn: front-coded dictionary %s empty entries with total_str_bytes=%d", b.Name, total)
			}
		} else if nData != 0 {
			return nil, fmt.Errorf("typedcolumn: front-coded dictionary %s trailing bytes=%d", b.Name, nData)
		}
		b.Validated = true
		b.StrictlyAscending = true
		return make(map[uint32]string), nil
	}
	if nData < dictionaryFrontCodedHeaderBytes {
		return nil, fmt.Errorf("typedcolumn: truncated front-coded dictionary %s header: have %d bytes", b.Name, nData)
	}
	totalStrBytesU64 := binary.LittleEndian.Uint64(blockBytes[:dictionaryFrontCodedHeaderBytes])
	if totalStrBytesU64 > uint64(maxDictionaryDecodedBytes) {
		return nil, fmt.Errorf("typedcolumn: front-coded dictionary %s total_str_bytes=%d exceeds max=%d", b.Name, totalStrBytesU64, maxDictionaryDecodedBytes)
	}
	if maxExpanded := frontCodedDictExpandedBound(uint64(nData), uint64(maxDictionaryDecodedBytes)); totalStrBytesU64 > maxExpanded {
		return nil, fmt.Errorf("typedcolumn: front-coded dictionary %s total_str_bytes=%d exceeds max expansion=%d for raw_len=%d", b.Name, totalStrBytesU64, maxExpanded, nData)
	}
	totalStrBytes := int(totalStrBytesU64)
	off := dictionaryFrontCodedHeaderBytes
	pos := 0
	prevLen := 0
	strictAsc := true
	canEarlyStop := b.Validated && (!requireStrictlyAscending || b.StrictlyAscending)

	var curBuf []byte
	out := make(map[uint32]string, len(sortedTargets))
	ti := 0
	nTargets := len(sortedTargets)

	for j := 0; j < entries; j++ {
		if canEarlyStop && ti >= nTargets {
			return out, nil
		}
		if off >= nData {
			return nil, fmt.Errorf("typedcolumn: truncated front-coded dictionary %s at entry %d", b.Name, j)
		}
		var sharedU64 uint64
		if bt := blockBytes[off]; bt < 0x80 {
			sharedU64 = uint64(bt)
			off++
		} else {
			var n int
			sharedU64, n = binary.Uvarint(blockBytes[off:])
			if n <= 0 {
				return nil, fmt.Errorf("typedcolumn: malformed front-coded dictionary %s shared varint at entry %d", b.Name, j)
			}
			off += n
		}
		if off >= nData {
			return nil, fmt.Errorf("typedcolumn: truncated front-coded dictionary %s at entry %d", b.Name, j)
		}
		var suffixLenU64 uint64
		if bt := blockBytes[off]; bt < 0x80 {
			suffixLenU64 = uint64(bt)
			off++
		} else {
			var n int
			suffixLenU64, n = binary.Uvarint(blockBytes[off:])
			if n <= 0 {
				return nil, fmt.Errorf("typedcolumn: malformed front-coded dictionary %s suffix varint at entry %d", b.Name, j)
			}
			off += n
		}
		if j == 0 && sharedU64 != 0 {
			return nil, fmt.Errorf("typedcolumn: front-coded dictionary %s entry 0 has non-zero shared prefix=%d", b.Name, sharedU64)
		}
		if sharedU64 > uint64(prevLen) {
			return nil, fmt.Errorf("typedcolumn: front-coded dictionary %s entry %d shared prefix=%d exceeds previous length=%d", b.Name, j, sharedU64, prevLen)
		}
		if suffixLenU64 > uint64(nData-off) {
			return nil, fmt.Errorf("typedcolumn: truncated front-coded dictionary %s suffix at entry %d: need %d bytes, have %d", b.Name, j, suffixLenU64, nData-off)
		}
		shared := int(sharedU64)
		suffixLen := int(suffixLenU64)
		entryLen := shared + suffixLen
		if entryLen > maxColumnPartImageStringBytes {
			return nil, fmt.Errorf("typedcolumn: string bytes=%d exceeds max=%d", entryLen, maxColumnPartImageStringBytes)
		}
		if entryLen > totalStrBytes-pos {
			return nil, fmt.Errorf("typedcolumn: front-coded dictionary %s entry %d overflows total_str_bytes=%d", b.Name, j, totalStrBytes)
		}
		suffix := blockBytes[off : off+suffixLen]
		if j > 0 && strictAsc {
			if shared < prevLen {
				if suffixLen == 0 {
					strictAsc = false
				} else {
					pb := curBuf[shared]
					sb := suffix[0]
					if pb > sb {
						strictAsc = false
					} else if pb == sb && bytes.Compare(curBuf[shared+1:prevLen], suffix[1:]) >= 0 {
						strictAsc = false
					}
				}
			} else if suffixLen == 0 {
				strictAsc = false
			}
			if !strictAsc && requireStrictlyAscending {
				return nil, fmt.Errorf("typedcolumn: front-coded dictionary %s is not strictly bytewise ascending at code %d", b.Name, j)
			}
		}
		curBuf = append(curBuf[:shared], suffix...)
		off += suffixLen
		pos += entryLen
		prevLen = entryLen
		if ti < nTargets && uint32(j) == sortedTargets[ti] {
			if !reserve(int64(len(curBuf))) {
				return nil, ErrDictPointLookupBudgetExceeded
			}
			out[uint32(j)] = string(curBuf)
			ti++
		}
	}
	if off != nData {
		return nil, fmt.Errorf("typedcolumn: trailing bytes=%d", nData-off)
	}
	if pos != totalStrBytes {
		return nil, fmt.Errorf("typedcolumn: front-coded dictionary %s decoded bytes=%d want total_str_bytes=%d", b.Name, pos, totalStrBytes)
	}
	b.Validated = true
	b.StrictlyAscending = strictAsc
	return out, nil
}

func (b *RawDictionaryColumnBlock) lookupDenseValuesByCodes(sortedTargets []uint32, requireStrictlyAscending bool, reserve func(int64) bool) (map[uint32]string, error) {
	blockBytes := b.Data
	entries := b.Entries
	nData := len(blockBytes)
	if uint64(entries)*4 > uint64(nData) {
		return nil, fmt.Errorf("typedcolumn: truncated column part image: need %d bytes for %d entries, have %d", uint64(entries)*4, entries, nData)
	}
	out := make(map[uint32]string, len(sortedTargets))
	ti := 0
	nTargets := len(sortedTargets)
	off := 0
	strictAsc := true
	canEarlyStop := b.Validated && (!requireStrictlyAscending || b.StrictlyAscending)
	var prev []byte

	for j := 0; j < entries; j++ {
		if canEarlyStop && ti >= nTargets {
			return out, nil
		}
		if nData-off < 4 {
			return nil, fmt.Errorf("typedcolumn: truncated dense dictionary %s at entry %d", b.Name, j)
		}
		strLenU32 := binary.LittleEndian.Uint32(blockBytes[off : off+4])
		off += 4
		if uint64(strLenU32) > uint64(maxColumnPartImageStringBytes) {
			return nil, fmt.Errorf("typedcolumn: string bytes=%d exceeds max=%d", strLenU32, maxColumnPartImageStringBytes)
		}
		strLen := int(strLenU32)
		if strLen > nData-off {
			return nil, fmt.Errorf("typedcolumn: truncated dense dictionary %s value at entry %d: need %d, have %d", b.Name, j, strLen, nData-off)
		}
		cur := blockBytes[off : off+strLen]
		off += strLen
		if j > 0 && strictAsc {
			if bytes.Compare(prev, cur) >= 0 {
				strictAsc = false
				if requireStrictlyAscending {
					return nil, fmt.Errorf("typedcolumn: dense dictionary %s is not strictly bytewise ascending at code %d", b.Name, j)
				}
			}
		}
		prev = cur
		if ti < nTargets && uint32(j) == sortedTargets[ti] {
			if !reserve(int64(len(cur))) {
				return nil, ErrDictPointLookupBudgetExceeded
			}
			out[uint32(j)] = string(cur)
			ti++
		}
	}
	if off != nData {
		return nil, fmt.Errorf("typedcolumn: trailing bytes=%d", nData-off)
	}
	b.Validated = true
	b.StrictlyAscending = strictAsc
	return out, nil
}

func (b *RawDictionaryColumnBlock) lookupFSSTValuesByCodes(sortedTargets []uint32, requireStrictlyAscending bool, reserve func(int64) bool) (map[uint32]string, error) {
	blockBytes := b.Data
	entries := b.Entries
	nData := len(blockBytes)
	if entries == 0 {
		if nData == dictionaryFrontCodedHeaderBytes {
			if total := binary.LittleEndian.Uint64(blockBytes[:dictionaryFrontCodedHeaderBytes]); total != 0 {
				return nil, fmt.Errorf("typedcolumn: fsst dictionary %s empty entries with total_str_bytes=%d", b.Name, total)
			}
		} else if nData != 0 {
			return nil, fmt.Errorf("typedcolumn: fsst dictionary %s trailing bytes=%d", b.Name, nData)
		}
		b.Validated = true
		b.StrictlyAscending = true
		return make(map[uint32]string), nil
	}
	if nData < dictionaryFSSTHeaderBytes {
		return nil, fmt.Errorf("typedcolumn: truncated fsst dictionary %s header: have %d bytes", b.Name, nData)
	}
	totalStrBytesU64 := binary.LittleEndian.Uint64(blockBytes[:dictionaryFrontCodedHeaderBytes])
	if totalStrBytesU64 > uint64(maxDictionaryDecodedBytes) {
		return nil, fmt.Errorf("typedcolumn: fsst dictionary %s total_str_bytes=%d exceeds max=%d", b.Name, totalStrBytesU64, maxDictionaryDecodedBytes)
	}
	if maxExpanded := FSSTDictExpandedBound(uint64(nData), uint64(maxDictionaryDecodedBytes)); totalStrBytesU64 > maxExpanded {
		return nil, fmt.Errorf("typedcolumn: fsst dictionary %s total_str_bytes=%d exceeds max expansion=%d for raw_len=%d", b.Name, totalStrBytesU64, maxExpanded, nData)
	}
	off := dictionaryFrontCodedHeaderBytes
	tblLenU64, n := binary.Uvarint(blockBytes[off:])
	if n <= 0 {
		return nil, fmt.Errorf("typedcolumn: corrupt fsst dictionary %s table length varint", b.Name)
	}
	off += n
	if tblLenU64 == 0 || tblLenU64 > uint64(nData-off) {
		return nil, fmt.Errorf("typedcolumn: truncated fsst dictionary %s table bytes=%d remaining=%d", b.Name, tblLenU64, nData-off)
	}
	tbl, err := UnmarshalFSSTTable(blockBytes[off : off+int(tblLenU64)])
	if err != nil {
		return nil, fmt.Errorf("typedcolumn: invalid fsst dictionary %s table: %w", b.Name, err)
	}
	off += int(tblLenU64)
	if entries > nData-off {
		return nil, fmt.Errorf("typedcolumn: truncated fsst dictionary %s entries=%d remaining=%d", b.Name, entries, nData-off)
	}

	totalStrBytes := int(totalStrBytesU64)
	pos := 0
	strictAsc := true
	canEarlyStop := b.Validated && (!requireStrictlyAscending || b.StrictlyAscending)
	out := make(map[uint32]string, len(sortedTargets))
	ti := 0
	nTargets := len(sortedTargets)
	var curBuf, prevBuf []byte

	for j := 0; j < entries; j++ {
		if canEarlyStop && ti >= nTargets {
			return out, nil
		}
		if off >= nData {
			return nil, fmt.Errorf("typedcolumn: truncated fsst dictionary %s at entry %d", b.Name, j)
		}
		encLenU64, vn := binary.Uvarint(blockBytes[off:])
		if vn <= 0 {
			return nil, fmt.Errorf("typedcolumn: corrupt fsst dictionary %s entry %d length varint", b.Name, j)
		}
		off += vn
		if encLenU64 > uint64(nData-off) {
			return nil, fmt.Errorf("typedcolumn: truncated fsst dictionary %s entry %d payload len=%d remaining=%d", b.Name, j, encLenU64, nData-off)
		}
		curBuf = curBuf[:0]
		if encLenU64 > 0 {
			budget := totalStrBytes - pos
			if budget > maxColumnPartImageStringBytes {
				budget = maxColumnPartImageStringBytes
			}
			var decErr error
			curBuf, decErr = tbl.DecodeIntoBounded(curBuf, blockBytes[off:off+int(encLenU64)], budget)
			if decErr != nil {
				return nil, fmt.Errorf("typedcolumn: decode fsst dictionary %s entry %d: %w", b.Name, j, decErr)
			}
			off += int(encLenU64)
		}
		if len(curBuf) > maxColumnPartImageStringBytes {
			return nil, fmt.Errorf("typedcolumn: fsst dictionary %s entry %d bytes=%d exceeds max=%d", b.Name, j, len(curBuf), maxColumnPartImageStringBytes)
		}
		pos += len(curBuf)
		if pos > totalStrBytes {
			return nil, fmt.Errorf("typedcolumn: fsst dictionary %s expanded bytes=%d exceeds header=%d", b.Name, pos, totalStrBytes)
		}
		if j > 0 && strictAsc {
			if bytes.Compare(prevBuf, curBuf) >= 0 {
				strictAsc = false
				if requireStrictlyAscending {
					return nil, fmt.Errorf("typedcolumn: fsst dictionary %s is not strictly bytewise ascending at code %d", b.Name, j)
				}
			}
		}
		if ti < nTargets && uint32(j) == sortedTargets[ti] {
			if !reserve(int64(len(curBuf))) {
				return nil, ErrDictPointLookupBudgetExceeded
			}
			out[uint32(j)] = string(curBuf)
			ti++
		}
		prevBuf, curBuf = curBuf, prevBuf
	}
	if off != nData {
		return nil, fmt.Errorf("typedcolumn: fsst dictionary %s trailing bytes=%d", b.Name, nData-off)
	}
	if pos != totalStrBytes {
		return nil, fmt.Errorf("typedcolumn: fsst dictionary %s decoded bytes=%d want header=%d", b.Name, pos, totalStrBytes)
	}
	b.Validated = true
	b.StrictlyAscending = strictAsc
	return out, nil
}

func (b *RawDictionaryColumnBlock) lookupRawValuesByCodes(sortedTargets []uint32, requireStrictlyAscending bool, reserve func(int64) bool) (map[uint32]string, error) {
	dec := columnPartImageDecoder{data: b.Data}
	entries := b.Entries
	out := make(map[uint32]string, len(sortedTargets))
	wantSet := make(map[uint32]struct{}, len(sortedTargets))
	for _, c := range sortedTargets {
		wantSet[c] = struct{}{}
	}
	seen := make([]bool, entries)
	strictAsc := true
	inOrder := true
	var prev []byte
	for j := 0; j < entries; j++ {
		code, err := dec.i64()
		if err != nil {
			return nil, err
		}
		if code < 0 || uint64(code) >= uint64(entries) {
			return nil, fmt.Errorf("typedcolumn: dictionary %s code %d outside cardinality %d", b.Name, code, entries)
		}
		if seen[code] {
			return nil, fmt.Errorf("typedcolumn: duplicate dictionary code %d in %s", code, b.Name)
		}
		seen[code] = true
		if code != int64(j) {
			inOrder = false
		}
		rawStr, err := dec.strBytes()
		if err != nil {
			return nil, err
		}
		if j > 0 && inOrder && strictAsc {
			if bytes.Compare(prev, rawStr) >= 0 {
				strictAsc = false
			}
		}
		prev = rawStr
		if _, ok := wantSet[uint32(code)]; ok {
			if !reserve(int64(len(rawStr))) {
				return nil, ErrDictPointLookupBudgetExceeded
			}
			out[uint32(code)] = string(rawStr)
		}
	}
	if err := dec.finish(); err != nil {
		return nil, err
	}
	if !inOrder {
		// Verify strict ascending by dense code order if codes were stored out-of-order.
		vals := make([]string, entries)
		dec2 := columnPartImageDecoder{data: b.Data}
		for j := 0; j < entries; j++ {
			code, _ := dec2.i64()
			rawStr, _ := dec2.strBytes()
			vals[code] = string(rawStr)
		}
		strictAsc = true
		for j := 1; j < entries; j++ {
			if vals[j-1] >= vals[j] {
				strictAsc = false
				break
			}
		}
	}
	if requireStrictlyAscending && !strictAsc {
		return nil, fmt.Errorf("typedcolumn: raw dictionary %s is not strictly bytewise ascending", b.Name)
	}
	b.Validated = true
	b.StrictlyAscending = strictAsc
	return out, nil
}

// LookupCodesBySortedStrings resolves a strictly ascending slice of target
// strings to their exact dictionary codes (-1 if absent) directly from b
// without materializing a full FlatDictionary arena.
//
// When b is validated and strictly ascending, front-coded blocks use an LCP
// merge-scan (skipping byte comparisons whenever sharedPrefix > prevLCP) and
// stop immediately once all targets are resolved or passed.
func (b *RawDictionaryColumnBlock) LookupCodesBySortedStrings(sortedTargets []string, requireStrictlyAscending bool) ([]int32, error) {
	if b == nil {
		return nil, fmt.Errorf("typedcolumn: nil raw dictionary block")
	}
	if b.Entries < 0 {
		return nil, fmt.Errorf("typedcolumn: dictionary %s negative entry count=%d", b.Name, b.Entries)
	}
	if len(sortedTargets) == 0 {
		return nil, nil
	}
	for i := 1; i < len(sortedTargets); i++ {
		if sortedTargets[i-1] >= sortedTargets[i] {
			return nil, fmt.Errorf("typedcolumn: LookupCodesBySortedStrings requires strictly ascending targets")
		}
	}
	res := make([]int32, len(sortedTargets))
	for i := range res {
		res[i] = -1
	}
	if b.Entries == 0 {
		if !b.Validated {
			if _, err := b.LookupValuesByCodes(nil, requireStrictlyAscending); err != nil {
				return nil, err
			}
		}
		return res, nil
	}
	if b.Entries > math.MaxInt32 {
		return nil, fmt.Errorf("typedcolumn: dictionary %s entries=%d exceeds int32", b.Name, b.Entries)
	}

	switch b.Format {
	case RawDictBlockFrontCoded:
		return b.lookupFrontCodedCodesBySortedStrings(sortedTargets, res, requireStrictlyAscending)
	case RawDictBlockDense, RawDictBlockLegacyDense:
		return b.lookupDenseCodesBySortedStrings(sortedTargets, res, requireStrictlyAscending, false)
	case RawDictBlockFSST:
		return b.lookupFSSTCodesBySortedStrings(sortedTargets, res, requireStrictlyAscending, false)
	case RawDictBlockIndexedRaw, RawDictBlockLegacyRaw:
		return b.lookupRawCodesBySortedStrings(sortedTargets, res, requireStrictlyAscending)
	default:
		return nil, fmt.Errorf("typedcolumn: dictionary %s unsupported raw block format %d", b.Name, b.Format)
	}
}

func commonPrefixLenBytesStr(a []byte, b string) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	i := 0
	for i+8 <= n {
		if string(a[i:i+8]) != b[i:i+8] {
			break
		}
		i += 8
	}
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// advanceSortedTargetFromBytes compares cur against sortedTargets[ti:],
// recording matches in res, skipping targets < cur, and returning the updated
// target index ti and LCP(cur, sortedTargets[ti]) (valid when ti < len).
func advanceSortedTargetFromBytes(cur []byte, code int32, sortedTargets []string, res []int32, ti int) (int, int) {
	nTargets := len(sortedTargets)
	for ti < nTargets {
		t := sortedTargets[ti]
		lcp := commonPrefixLenBytesStr(cur, t)
		if lcp == len(cur) {
			if lcp == len(t) {
				res[ti] = code
				ti++
				if ti < nTargets {
					return ti, commonPrefixLenBytesStr(cur, sortedTargets[ti])
				}
				return ti, 0
			}
			// cur is a strict prefix of t => cur < t.
			return ti, lcp
		}
		if lcp == len(t) {
			// t is a strict prefix of cur => cur > t.
			ti++
			continue
		}
		if cur[lcp] < t[lcp] {
			return ti, lcp
		}
		ti++
	}
	return ti, 0
}

func (b *RawDictionaryColumnBlock) lookupFrontCodedCodesBySortedStrings(sortedTargets []string, res []int32, requireStrictlyAscending bool) ([]int32, error) {
	blockBytes := b.Data
	entries := b.Entries
	nData := len(blockBytes)
	if nData < dictionaryFrontCodedHeaderBytes {
		return nil, fmt.Errorf("typedcolumn: truncated front-coded dictionary %s header: have %d bytes", b.Name, nData)
	}
	totalStrBytesU64 := binary.LittleEndian.Uint64(blockBytes[:dictionaryFrontCodedHeaderBytes])
	if totalStrBytesU64 > uint64(maxDictionaryDecodedBytes) {
		return nil, fmt.Errorf("typedcolumn: front-coded dictionary %s total_str_bytes=%d exceeds max=%d", b.Name, totalStrBytesU64, maxDictionaryDecodedBytes)
	}
	if maxExpanded := frontCodedDictExpandedBound(uint64(nData), uint64(maxDictionaryDecodedBytes)); totalStrBytesU64 > maxExpanded {
		return nil, fmt.Errorf("typedcolumn: front-coded dictionary %s total_str_bytes=%d exceeds max expansion=%d for raw_len=%d", b.Name, totalStrBytesU64, maxExpanded, nData)
	}
	totalStrBytes := int(totalStrBytesU64)
	off := dictionaryFrontCodedHeaderBytes
	pos := 0
	prevLen := 0
	strictAsc := true
	canEarlyStop := b.Validated && b.StrictlyAscending
	useUnsortedFallback := b.Validated && !b.StrictlyAscending

	if useUnsortedFallback {
		if requireStrictlyAscending {
			return nil, fmt.Errorf("typedcolumn: front-coded dictionary %s is not strictly bytewise ascending", b.Name)
		}
		return b.lookupFrontCodedCodesUnsorted(sortedTargets, res)
	}

	var curBuf []byte
	ti := 0
	prevLCP := 0
	nTargets := len(sortedTargets)

	for j := 0; j < entries; j++ {
		if canEarlyStop && ti >= nTargets {
			return res, nil
		}
		if off >= nData {
			return nil, fmt.Errorf("typedcolumn: truncated front-coded dictionary %s at entry %d", b.Name, j)
		}
		var sharedU64 uint64
		if bt := blockBytes[off]; bt < 0x80 {
			sharedU64 = uint64(bt)
			off++
		} else {
			var n int
			sharedU64, n = binary.Uvarint(blockBytes[off:])
			if n <= 0 {
				return nil, fmt.Errorf("typedcolumn: malformed front-coded dictionary %s shared varint at entry %d", b.Name, j)
			}
			off += n
		}
		if off >= nData {
			return nil, fmt.Errorf("typedcolumn: truncated front-coded dictionary %s at entry %d", b.Name, j)
		}
		var suffixLenU64 uint64
		if bt := blockBytes[off]; bt < 0x80 {
			suffixLenU64 = uint64(bt)
			off++
		} else {
			var n int
			suffixLenU64, n = binary.Uvarint(blockBytes[off:])
			if n <= 0 {
				return nil, fmt.Errorf("typedcolumn: malformed front-coded dictionary %s suffix varint at entry %d", b.Name, j)
			}
			off += n
		}
		if j == 0 && sharedU64 != 0 {
			return nil, fmt.Errorf("typedcolumn: front-coded dictionary %s entry 0 has non-zero shared prefix=%d", b.Name, sharedU64)
		}
		if sharedU64 > uint64(prevLen) {
			return nil, fmt.Errorf("typedcolumn: front-coded dictionary %s entry %d shared prefix=%d exceeds previous length=%d", b.Name, j, sharedU64, prevLen)
		}
		if suffixLenU64 > uint64(nData-off) {
			return nil, fmt.Errorf("typedcolumn: truncated front-coded dictionary %s suffix at entry %d: need %d bytes, have %d", b.Name, j, suffixLenU64, nData-off)
		}
		shared := int(sharedU64)
		suffixLen := int(suffixLenU64)
		entryLen := shared + suffixLen
		if entryLen > maxColumnPartImageStringBytes {
			return nil, fmt.Errorf("typedcolumn: string bytes=%d exceeds max=%d", entryLen, maxColumnPartImageStringBytes)
		}
		if entryLen > totalStrBytes-pos {
			return nil, fmt.Errorf("typedcolumn: front-coded dictionary %s entry %d overflows total_str_bytes=%d", b.Name, j, totalStrBytes)
		}
		suffix := blockBytes[off : off+suffixLen]
		if j > 0 && !canEarlyStop && strictAsc {
			if shared < prevLen {
				if suffixLen == 0 {
					strictAsc = false
				} else {
					pb := curBuf[shared]
					sb := suffix[0]
					if pb > sb {
						strictAsc = false
					} else if pb == sb && bytes.Compare(curBuf[shared+1:prevLen], suffix[1:]) >= 0 {
						strictAsc = false
					}
				}
			} else if suffixLen == 0 {
				strictAsc = false
			}
			if !strictAsc {
				if requireStrictlyAscending {
					return nil, fmt.Errorf("typedcolumn: front-coded dictionary %s is not strictly bytewise ascending at code %d", b.Name, j)
				}
				// Re-run via unsorted map lookup so matches aren't missed.
				for i := range res {
					res[i] = -1
				}
				return b.lookupFrontCodedCodesUnsorted(sortedTargets, res)
			}
		}
		curBuf = append(curBuf[:shared], suffix...)
		off += suffixLen
		pos += entryLen
		prevLen = entryLen

		if ti < nTargets {
			if j == 0 {
				ti, prevLCP = advanceSortedTargetFromBytes(curBuf, 0, sortedTargets, res, ti)
			} else if shared > prevLCP {
				// curBuf shares at least prevLCP+1 bytes with previous entry,
				// which already diverged < sortedTargets[ti] at prevLCP.
			} else if shared < prevLCP {
				// Normal front-coding sets shared == LCP(prev, cur), so
				// curBuf[shared] > prev[shared] == t[shared] on byte 0.
				// Guard with the 1-byte check so even encoders that
				// under-report shared remain 100% exact.
				if entryLen > shared && curBuf[shared] > sortedTargets[ti][shared] {
					ti++
				}
				ti, prevLCP = advanceSortedTargetFromBytes(curBuf, int32(j), sortedTargets, res, ti)
			} else {
				// shared == prevLCP: compare suffix against sortedTargets[ti][shared:].
				t := sortedTargets[ti]
				lcpDelta := commonPrefixLenBytesStr(suffix, t[shared:])
				newLCP := shared + lcpDelta
				if newLCP == entryLen {
					if newLCP == len(t) {
						res[ti] = int32(j)
						ti++
						if ti < nTargets {
							prevLCP = commonPrefixLenBytesStr(curBuf, sortedTargets[ti])
						}
					} else {
						prevLCP = newLCP
					}
				} else if newLCP == len(t) || curBuf[newLCP] > t[newLCP] {
					ti++
					ti, prevLCP = advanceSortedTargetFromBytes(curBuf, int32(j), sortedTargets, res, ti)
				} else {
					prevLCP = newLCP
				}
			}
		}
	}
	if off != nData {
		return nil, fmt.Errorf("typedcolumn: trailing bytes=%d", nData-off)
	}
	if pos != totalStrBytes {
		return nil, fmt.Errorf("typedcolumn: front-coded dictionary %s decoded bytes=%d want total_str_bytes=%d", b.Name, pos, totalStrBytes)
	}
	b.Validated = true
	b.StrictlyAscending = strictAsc
	return res, nil
}

func (b *RawDictionaryColumnBlock) lookupFrontCodedCodesUnsorted(sortedTargets []string, res []int32) ([]int32, error) {
	targetIdx := make(map[string]int, len(sortedTargets))
	minLen := len(sortedTargets[0])
	maxLen := len(sortedTargets[0])
	for i, t := range sortedTargets {
		targetIdx[t] = i
		if len(t) < minLen {
			minLen = len(t)
		}
		if len(t) > maxLen {
			maxLen = len(t)
		}
	}
	blockBytes := b.Data
	entries := b.Entries
	nData := len(blockBytes)
	totalStrBytes := int(binary.LittleEndian.Uint64(blockBytes[:dictionaryFrontCodedHeaderBytes]))
	off := dictionaryFrontCodedHeaderBytes
	pos := 0
	prevLen := 0
	var curBuf []byte
	for j := 0; j < entries; j++ {
		if off >= nData {
			return nil, fmt.Errorf("typedcolumn: truncated front-coded dictionary %s at entry %d", b.Name, j)
		}
		sharedU64, n := binary.Uvarint(blockBytes[off:])
		if n <= 0 {
			return nil, fmt.Errorf("typedcolumn: malformed front-coded dictionary %s shared varint at entry %d", b.Name, j)
		}
		off += n
		suffixLenU64, n2 := binary.Uvarint(blockBytes[off:])
		if n2 <= 0 {
			return nil, fmt.Errorf("typedcolumn: malformed front-coded dictionary %s suffix varint at entry %d", b.Name, j)
		}
		off += n2
		if (j == 0 && sharedU64 != 0) || sharedU64 > uint64(prevLen) || suffixLenU64 > uint64(nData-off) {
			return nil, fmt.Errorf("typedcolumn: corrupt front-coded dictionary %s at entry %d", b.Name, j)
		}
		shared := int(sharedU64)
		suffixLen := int(suffixLenU64)
		entryLen := shared + suffixLen
		if entryLen > maxColumnPartImageStringBytes || entryLen > totalStrBytes-pos {
			return nil, fmt.Errorf("typedcolumn: front-coded dictionary %s entry %d exceeds bounds", b.Name, j)
		}
		curBuf = append(curBuf[:shared], blockBytes[off:off+suffixLen]...)
		off += suffixLen
		pos += entryLen
		prevLen = entryLen
		if entryLen >= minLen && entryLen <= maxLen {
			if idx, ok := targetIdx[string(curBuf)]; ok {
				res[idx] = int32(j)
			}
		}
	}
	if off != nData || pos != totalStrBytes {
		return nil, fmt.Errorf("typedcolumn: front-coded dictionary %s length mismatch", b.Name)
	}
	b.Validated = true
	b.StrictlyAscending = false
	return res, nil
}

func (b *RawDictionaryColumnBlock) lookupDenseCodesBySortedStrings(sortedTargets []string, res []int32, requireStrictlyAscending bool, forceUnsorted bool) ([]int32, error) {
	blockBytes := b.Data
	entries := b.Entries
	nData := len(blockBytes)
	if uint64(entries)*4 > uint64(nData) {
		return nil, fmt.Errorf("typedcolumn: truncated dense dictionary %s", b.Name)
	}
	canEarlyStop := !forceUnsorted && b.Validated && b.StrictlyAscending
	useUnsorted := forceUnsorted || (b.Validated && !b.StrictlyAscending)
	if useUnsorted && requireStrictlyAscending {
		return nil, fmt.Errorf("typedcolumn: dense dictionary %s is not strictly bytewise ascending", b.Name)
	}

	var targetIdx map[string]int
	minLen, maxLen := len(sortedTargets[0]), len(sortedTargets[0])
	if useUnsorted {
		targetIdx = make(map[string]int, len(sortedTargets))
		for i, t := range sortedTargets {
			targetIdx[t] = i
			if len(t) < minLen {
				minLen = len(t)
			}
			if len(t) > maxLen {
				maxLen = len(t)
			}
		}
	}

	off := 0
	strictAsc := !useUnsorted
	var prev []byte
	ti := 0
	nTargets := len(sortedTargets)

	for j := 0; j < entries; j++ {
		if canEarlyStop && ti >= nTargets {
			return res, nil
		}
		if nData-off < 4 {
			return nil, fmt.Errorf("typedcolumn: truncated dense dictionary %s at entry %d", b.Name, j)
		}
		strLenU32 := binary.LittleEndian.Uint32(blockBytes[off : off+4])
		off += 4
		if uint64(strLenU32) > uint64(maxColumnPartImageStringBytes) {
			return nil, fmt.Errorf("typedcolumn: string bytes=%d exceeds max=%d", strLenU32, maxColumnPartImageStringBytes)
		}
		strLen := int(strLenU32)
		if strLen > nData-off {
			return nil, fmt.Errorf("typedcolumn: truncated dense dictionary %s at entry %d", b.Name, j)
		}
		cur := blockBytes[off : off+strLen]
		off += strLen

		if !useUnsorted {
			if j > 0 && !canEarlyStop && strictAsc {
				if bytes.Compare(prev, cur) >= 0 {
					strictAsc = false
					if requireStrictlyAscending {
						return nil, fmt.Errorf("typedcolumn: dense dictionary %s is not strictly bytewise ascending at code %d", b.Name, j)
					}
					// Restart in unsorted mode without prematurely marking Validated;
					// Validated is set only after the unsorted pass validates to EOF.
					for i := range res {
						res[i] = -1
					}
					return b.lookupDenseCodesBySortedStrings(sortedTargets, res, false, true)
				}
			}
			prev = cur
			if ti < nTargets {
				ti, _ = advanceSortedTargetFromBytes(cur, int32(j), sortedTargets, res, ti)
			}
		} else if strLen >= minLen && strLen <= maxLen {
			if idx, ok := targetIdx[string(cur)]; ok {
				res[idx] = int32(j)
			}
		}
	}
	if off != nData {
		return nil, fmt.Errorf("typedcolumn: trailing bytes=%d", nData-off)
	}
	b.Validated = true
	b.StrictlyAscending = strictAsc
	return res, nil
}

func (b *RawDictionaryColumnBlock) lookupFSSTCodesBySortedStrings(sortedTargets []string, res []int32, requireStrictlyAscending bool, forceUnsorted bool) ([]int32, error) {
	blockBytes := b.Data
	entries := b.Entries
	nData := len(blockBytes)
	if nData < dictionaryFSSTHeaderBytes {
		return nil, fmt.Errorf("typedcolumn: truncated fsst dictionary %s header: have %d bytes", b.Name, nData)
	}
	totalStrBytesU64 := binary.LittleEndian.Uint64(blockBytes[:dictionaryFrontCodedHeaderBytes])
	if totalStrBytesU64 > uint64(maxDictionaryDecodedBytes) {
		return nil, fmt.Errorf("typedcolumn: fsst dictionary %s total_str_bytes=%d exceeds max=%d", b.Name, totalStrBytesU64, maxDictionaryDecodedBytes)
	}
	if maxExpanded := FSSTDictExpandedBound(uint64(nData), uint64(maxDictionaryDecodedBytes)); totalStrBytesU64 > maxExpanded {
		return nil, fmt.Errorf("typedcolumn: fsst dictionary %s total_str_bytes=%d exceeds max expansion=%d", b.Name, totalStrBytesU64, maxExpanded)
	}
	off := dictionaryFrontCodedHeaderBytes
	tblLenU64, n := binary.Uvarint(blockBytes[off:])
	if n <= 0 {
		return nil, fmt.Errorf("typedcolumn: corrupt fsst dictionary %s table length varint", b.Name)
	}
	off += n
	if tblLenU64 == 0 || tblLenU64 > uint64(nData-off) {
		return nil, fmt.Errorf("typedcolumn: truncated fsst dictionary %s table", b.Name)
	}
	tbl, err := UnmarshalFSSTTable(blockBytes[off : off+int(tblLenU64)])
	if err != nil {
		return nil, fmt.Errorf("typedcolumn: invalid fsst dictionary %s table: %w", b.Name, err)
	}
	off += int(tblLenU64)
	if entries > nData-off {
		return nil, fmt.Errorf("typedcolumn: truncated fsst dictionary %s entries", b.Name)
	}

	canEarlyStop := !forceUnsorted && b.Validated && b.StrictlyAscending
	useUnsorted := forceUnsorted || (b.Validated && !b.StrictlyAscending)
	if useUnsorted && requireStrictlyAscending {
		return nil, fmt.Errorf("typedcolumn: fsst dictionary %s is not strictly bytewise ascending", b.Name)
	}

	var targetIdx map[string]int
	minLen, maxLen := len(sortedTargets[0]), len(sortedTargets[0])
	if useUnsorted {
		targetIdx = make(map[string]int, len(sortedTargets))
		for i, t := range sortedTargets {
			targetIdx[t] = i
			if len(t) < minLen {
				minLen = len(t)
			}
			if len(t) > maxLen {
				maxLen = len(t)
			}
		}
	}

	totalStrBytes := int(totalStrBytesU64)
	pos := 0
	strictAsc := !useUnsorted
	ti := 0
	nTargets := len(sortedTargets)
	var curBuf, prevBuf []byte

	for j := 0; j < entries; j++ {
		if canEarlyStop && ti >= nTargets {
			return res, nil
		}
		if off >= nData {
			return nil, fmt.Errorf("typedcolumn: truncated fsst dictionary %s at entry %d", b.Name, j)
		}
		encLenU64, vn := binary.Uvarint(blockBytes[off:])
		if vn <= 0 {
			return nil, fmt.Errorf("typedcolumn: corrupt fsst dictionary %s entry %d length varint", b.Name, j)
		}
		off += vn
		if encLenU64 > uint64(nData-off) {
			return nil, fmt.Errorf("typedcolumn: truncated fsst dictionary %s entry %d", b.Name, j)
		}
		curBuf = curBuf[:0]
		if encLenU64 > 0 {
			budget := totalStrBytes - pos
			if budget > maxColumnPartImageStringBytes {
				budget = maxColumnPartImageStringBytes
			}
			var decErr error
			curBuf, decErr = tbl.DecodeIntoBounded(curBuf, blockBytes[off:off+int(encLenU64)], budget)
			if decErr != nil {
				return nil, fmt.Errorf("typedcolumn: decode fsst dictionary %s entry %d: %w", b.Name, j, decErr)
			}
			off += int(encLenU64)
		}
		pos += len(curBuf)
		if pos > totalStrBytes {
			return nil, fmt.Errorf("typedcolumn: fsst dictionary %s expanded bytes=%d exceeds header=%d", b.Name, pos, totalStrBytes)
		}
		if !useUnsorted {
			if j > 0 && !canEarlyStop && strictAsc {
				if bytes.Compare(prevBuf, curBuf) >= 0 {
					strictAsc = false
					if requireStrictlyAscending {
						return nil, fmt.Errorf("typedcolumn: fsst dictionary %s is not strictly bytewise ascending at code %d", b.Name, j)
					}
					// Restart in unsorted mode without prematurely marking Validated;
					// Validated is set only after the unsorted pass validates to EOF.
					for i := range res {
						res[i] = -1
					}
					return b.lookupFSSTCodesBySortedStrings(sortedTargets, res, false, true)
				}
			}
			if ti < nTargets {
				ti, _ = advanceSortedTargetFromBytes(curBuf, int32(j), sortedTargets, res, ti)
			}
			prevBuf, curBuf = curBuf, prevBuf
		} else if len(curBuf) >= minLen && len(curBuf) <= maxLen {
			if idx, ok := targetIdx[string(curBuf)]; ok {
				res[idx] = int32(j)
			}
		}
	}
	if off != nData {
		return nil, fmt.Errorf("typedcolumn: fsst dictionary %s trailing bytes=%d", b.Name, nData-off)
	}
	if pos != totalStrBytes {
		return nil, fmt.Errorf("typedcolumn: fsst dictionary %s decoded bytes=%d want header=%d", b.Name, pos, totalStrBytes)
	}
	b.Validated = true
	b.StrictlyAscending = strictAsc
	return res, nil
}

func (b *RawDictionaryColumnBlock) lookupRawCodesBySortedStrings(sortedTargets []string, res []int32, requireStrictlyAscending bool) ([]int32, error) {
	if !b.Validated {
		if _, err := b.lookupRawValuesByCodes(nil, requireStrictlyAscending, func(int64) bool { return true }); err != nil {
			return nil, err
		}
	} else if requireStrictlyAscending && !b.StrictlyAscending {
		return nil, fmt.Errorf("typedcolumn: raw dictionary %s is not strictly bytewise ascending", b.Name)
	}
	targetIdx := make(map[string]int, len(sortedTargets))
	minLen, maxLen := len(sortedTargets[0]), len(sortedTargets[0])
	for i, t := range sortedTargets {
		targetIdx[t] = i
		if len(t) < minLen {
			minLen = len(t)
		}
		if len(t) > maxLen {
			maxLen = len(t)
		}
	}
	dec := columnPartImageDecoder{data: b.Data}
	for j := 0; j < b.Entries; j++ {
		code, err := dec.i64()
		if err != nil {
			return nil, err
		}
		rawStr, err := dec.strBytes()
		if err != nil {
			return nil, err
		}
		if len(rawStr) >= minLen && len(rawStr) <= maxLen {
			if idx, ok := targetIdx[string(rawStr)]; ok {
				res[idx] = int32(code)
			}
		}
	}
	if err := dec.finish(); err != nil {
		return nil, err
	}
	return res, nil
}

// EstimatedFlatBytes returns a conservative estimate of the flat dictionary
// arena + offsets allocation size (in bytes) required by DecodeFlatDictionary.
// Returns 0 if the block header is truncated or exceeds valid format bounds so
// DecodeFlatDictionary can validate and fail closed.
func (b *RawDictionaryColumnBlock) EstimatedFlatBytes() int64 {
	if b == nil || b.Entries < 0 {
		return 0
	}
	offsetsBytes := int64(b.Entries+1) * 4
	if b.Entries == 0 {
		return offsetsBytes
	}
	switch b.Format {
	case RawDictBlockFrontCoded, RawDictBlockFSST:
		if len(b.Data) < dictionaryFrontCodedHeaderBytes {
			return 0
		}
		totalStrBytes := binary.LittleEndian.Uint64(b.Data[:dictionaryFrontCodedHeaderBytes])
		if totalStrBytes > uint64(maxDictionaryDecodedBytes) {
			return 0
		}
		return int64(totalStrBytes) + offsetsBytes
	case RawDictBlockDense, RawDictBlockLegacyDense:
		overhead := int64(b.Entries) * 4
		strBytes := int64(len(b.Data)) - overhead
		if strBytes < 0 {
			return 0
		}
		return strBytes + offsetsBytes
	case RawDictBlockIndexedRaw, RawDictBlockLegacyRaw:
		overhead := int64(b.Entries) * 12
		strBytes := int64(len(b.Data)) - overhead
		if strBytes < 0 {
			return 0
		}
		// Raw blocks may store entries out of code order, in which case
		// decodeIndexedRawColumnBlockForMode holds a staging arena, []string
		// headers (16B/entry), and a seen bitmap (1B/entry) concurrently with
		// the final flat arena and offsets.
		stagingBytes := strBytes + int64(b.Entries)*17
		return strBytes + offsetsBytes + stagingBytes
	default:
		return 0
	}
}

// DecodeFlatDictionary decodes b in a single pass into a pointer-free
// FlatDictionary (arena + uint32 offsets), or fallback []string if total
// decoded bytes exceed 4 GiB, without re-decompressing the underlying block.
// When requireStrictlyAscending is true, non-ascending dictionaries fail closed.
func (b *RawDictionaryColumnBlock) DecodeFlatDictionary(requireStrictlyAscending bool, skipUTF8Validation bool) (FlatDictionary, []string, error) {
	if b == nil {
		return FlatDictionary{}, nil, fmt.Errorf("typedcolumn: nil raw dictionary block")
	}
	if b.Entries < 0 {
		return FlatDictionary{}, nil, fmt.Errorf("typedcolumn: dictionary %s negative entry count=%d", b.Name, b.Entries)
	}
	mode := DictionaryDecodeMode{
		FlatValuesByCode:   true,
		SkipUTF8Validation: skipUTF8Validation,
	}
	out := DecodedDictionaries{
		FlatValuesByCode: make(map[string]FlatDictionary, 1),
		ValuesByCode:     make(map[string][]string, 1),
	}
	switch b.Format {
	case RawDictBlockFrontCoded:
		if err := decodeIndexedFrontCodedColumnBlockForMode(b.Name, b.Data, b.Entries, mode, &out); err != nil {
			return FlatDictionary{}, nil, err
		}
	case RawDictBlockDense, RawDictBlockLegacyDense:
		if _, err := decodeIndexedDenseColumnBlockForModeOwned(b.Name, b.Data, b.Entries, mode, false, &out); err != nil {
			return FlatDictionary{}, nil, err
		}
	case RawDictBlockFSST:
		if err := DecodeIndexedFSSTDictionaryColumnBlock(b.Name, b.Data, b.Entries, mode, &out); err != nil {
			return FlatDictionary{}, nil, err
		}
	case RawDictBlockIndexedRaw, RawDictBlockLegacyRaw:
		if err := decodeIndexedRawColumnBlockForMode(b.Name, b.Data, b.Entries, true, uint32(b.Entries), mode, &out); err != nil {
			return FlatDictionary{}, nil, err
		}
	default:
		return FlatDictionary{}, nil, fmt.Errorf("typedcolumn: dictionary %s unsupported raw block format %d", b.Name, b.Format)
	}

	if flat, ok := out.FlatValuesByCode[b.Name]; ok {
		if flat.Len() != b.Entries {
			return FlatDictionary{}, nil, fmt.Errorf("typedcolumn: dictionary %s decoded entries=%d want=%d", b.Name, flat.Len(), b.Entries)
		}
		if b.Entries <= 1 {
			flat.StrictlyAscending = true
		} else if !flat.StrictlyAscending {
			arena := flat.Arena
			offsets := flat.Offsets
			strictAsc := true
			prevEnd := offsets[1]
			prev := arena[offsets[0]:prevEnd]
			for j := 1; j < b.Entries; j++ {
				nextEnd := offsets[j+1]
				cur := arena[prevEnd:nextEnd]
				if bytes.Compare(prev, cur) >= 0 {
					strictAsc = false
					if requireStrictlyAscending {
						return FlatDictionary{}, nil, fmt.Errorf("typedcolumn: dictionary %s is not strictly bytewise ascending at code %d", b.Name, j)
					}
					break
				}
				prevEnd = nextEnd
				prev = cur
			}
			flat.StrictlyAscending = strictAsc
		}
		b.Validated = true
		b.StrictlyAscending = flat.StrictlyAscending
		return flat, nil, nil
	}
	if vals, ok := out.ValuesByCode[b.Name]; ok {
		if len(vals) != b.Entries {
			return FlatDictionary{}, nil, fmt.Errorf("typedcolumn: dictionary %s decoded entries=%d want=%d", b.Name, len(vals), b.Entries)
		}
		strictAsc := true
		for j := 1; j < len(vals); j++ {
			if vals[j-1] >= vals[j] {
				strictAsc = false
				if requireStrictlyAscending {
					return FlatDictionary{}, nil, fmt.Errorf("typedcolumn: dictionary %s is not strictly bytewise ascending at code %d", b.Name, j)
				}
				break
			}
		}
		b.Validated = true
		b.StrictlyAscending = strictAsc
		return FlatDictionary{}, vals, nil
	}
	return FlatDictionary{}, nil, fmt.Errorf("typedcolumn: flat dictionary decode for %s produced no output", b.Name)
}

// LookupFlatSortedDictCodes resolves a strictly ascending slice of target
// strings against a sorted flat dictionary (arena + uint32 offsets) in
// O(|targets| log N) using shrinking-window binary search. Returns a slice of
// length len(sortedTargets) where each element is the matching code (>= 0) or
// -1 if absent.
func LookupFlatSortedDictCodes(arena []byte, offsets []uint32, sortedTargets []string) []int32 {
	if len(sortedTargets) == 0 {
		return nil
	}
	res := make([]int32, len(sortedTargets))
	for i := range res {
		res[i] = -1
	}
	n := len(offsets) - 1
	if n <= 0 {
		return res
	}
	lo := 0
	for i, target := range sortedTargets {
		if lo >= n {
			break
		}
		// Inline binary search in [lo, n) for the first entry >= target.
		l, r := lo, n
		for l < r {
			mid := int(uint(l+r) >> 1)
			if string(arena[offsets[mid]:offsets[mid+1]]) < target {
				l = mid + 1
			} else {
				r = mid
			}
		}
		if l < n && string(arena[offsets[l]:offsets[l+1]]) == target {
			res[i] = int32(l)
			lo = l + 1
			continue
		}
		lo = l
	}
	return res
}

// LookupFlatSortedDictCodes64 is the uint64-offset counterpart of
// LookupFlatSortedDictCodes for dictionaries whose total arena exceeds 4 GiB.
func LookupFlatSortedDictCodes64(arena []byte, offsets []uint64, sortedTargets []string) []int32 {
	if len(sortedTargets) == 0 {
		return nil
	}
	res := make([]int32, len(sortedTargets))
	for i := range res {
		res[i] = -1
	}
	n := len(offsets) - 1
	if n <= 0 {
		return res
	}
	lo := 0
	for i, target := range sortedTargets {
		if lo >= n {
			break
		}
		l, r := lo, n
		for l < r {
			mid := int(uint(l+r) >> 1)
			if string(arena[offsets[mid]:offsets[mid+1]]) < target {
				l = mid + 1
			} else {
				r = mid
			}
		}
		if l < n && string(arena[offsets[l]:offsets[l+1]]) == target {
			res[i] = int32(l)
			lo = l + 1
			continue
		}
		lo = l
	}
	return res
}
