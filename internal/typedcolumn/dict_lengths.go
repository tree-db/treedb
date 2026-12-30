package typedcolumn

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"unicode/utf8"

	"treedb.dev/internal/crc"
)

const (
	dictLengthsMagic          = uint32(0x4E454C44) // "DLEN" little-endian
	DictLengthsFormatVersion  = uint16(1)
	dictLengthsHeaderBytes    = 16 // magic(4) + version(2) + flags(2) + colCount(4) + tableBytes(4)
	dictLengthsEntryFixedSize = 46 // nameLen(2) + entryCount(4) + colFlags(1) + codec(1) + reserved(2) + emptyCode(4) + min/max rune/byte(16) + off/len/raw/crc(16)

	dictLengthsMinCompressBytes = 64

	// maxDictLengthsDecodedBytes bounds the combined decoded RuneLens + ByteLens
	// byte allocation for a single column (accounting for aliasing when AllASCII).
	maxDictLengthsDecodedBytes uint64 = 256 << 20

	DictLengthsFlagAllASCII        uint8 = 1 << 0
	DictLengthsFlagValidUTF8       uint8 = 1 << 1
	DictLengthsFlagHasByteDiff     uint8 = 1 << 2
	DictLengthsFlagConstantRuneLen uint8 = 1 << 3
	DictLengthsFlagConstantByteLen uint8 = 1 << 4

	dictLengthsValidColFlagsMask uint8 = DictLengthsFlagAllASCII |
		DictLengthsFlagValidUTF8 |
		DictLengthsFlagHasByteDiff |
		DictLengthsFlagConstantRuneLen |
		DictLengthsFlagConstantByteLen

	dictLengthsWidthConstant uint8 = 0
	dictLengthsWidthU8       uint8 = 1
	dictLengthsWidthU16      uint8 = 2
	dictLengthsWidthU32      uint8 = 3
)

// ErrDictLengthsColumnNotFound is returned when a requested column is absent
// from a part_dict_lengths (DLEN) section.
var ErrDictLengthsColumnNotFound = errors.New("typedcolumn: dict lengths column not found")

// DictLengthsColumnMeta describes one column's entry in the DLEN v1 index
// header. Readers can inspect EmptyCode and min/max lengths without reading or
// decompressing the per-column payload, or range-read and CRC32C-verify only a
// single column's payload slice.
type DictLengthsColumnMeta struct {
	ColumnName    string
	EntryCount    uint32
	Flags         uint8
	Codec         Compression
	EmptyCode     int32 // -1 if "" is absent from this column's dictionary
	MinRuneLen    uint32
	MaxRuneLen    uint32
	MinByteLen    uint32
	MaxByteLen    uint32
	PayloadOffset uint32 // relative to start of DLEN payload area (TableBytes)
	PayloadLen    uint32
	RawBytes      uint32
	PayloadCRC32  uint32
}

func (m DictLengthsColumnMeta) AllASCII() bool        { return m.Flags&DictLengthsFlagAllASCII != 0 }
func (m DictLengthsColumnMeta) ValidUTF8() bool       { return m.Flags&DictLengthsFlagValidUTF8 != 0 }
func (m DictLengthsColumnMeta) HasByteDiff() bool     { return m.Flags&DictLengthsFlagHasByteDiff != 0 }
func (m DictLengthsColumnMeta) ConstantRuneLen() bool { return m.Flags&DictLengthsFlagConstantRuneLen != 0 }
func (m DictLengthsColumnMeta) ConstantByteLen() bool { return m.Flags&DictLengthsFlagConstantByteLen != 0 }

// SectionPayloadOffset returns the byte offset of this column's payload
// relative to the start of the part_dict_lengths section.
func (m DictLengthsColumnMeta) SectionPayloadOffset(tableBytes uint32) uint64 {
	return uint64(tableBytes) + uint64(m.PayloadOffset)
}

// DictLengthsIndex holds the parsed DLEN v1 header and sorted column directory.
type DictLengthsIndex struct {
	Version    uint16
	Flags      uint16
	TableBytes uint32
	Columns    []DictLengthsColumnMeta
}

// Column looks up a column's DLEN metadata by name using binary search.
func (idx *DictLengthsIndex) Column(name string) (DictLengthsColumnMeta, bool) {
	if idx == nil || len(idx.Columns) == 0 {
		return DictLengthsColumnMeta{}, false
	}
	i := sort.Search(len(idx.Columns), func(i int) bool {
		return idx.Columns[i].ColumnName >= name
	})
	if i < len(idx.Columns) && idx.Columns[i].ColumnName == name {
		return idx.Columns[i], true
	}
	return DictLengthsColumnMeta{}, false
}

// DictColumnLengths holds decoded rune and byte lengths for every dense
// dictionary code 0..EntryCount-1 of a single column. When AllASCII is true,
// ByteLens aliases RuneLens (zero extra allocation).
type DictColumnLengths struct {
	ColumnName string
	EntryCount uint32
	EmptyCode  int32 // -1 if "" is absent from this column's dictionary
	AllASCII   bool
	ValidUTF8  bool
	MinRuneLen uint32
	MaxRuneLen uint32
	MinByteLen uint32
	MaxByteLen uint32
	RuneLens   []uint32
	ByteLens   []uint32
}

// DictLengthsSection returns the optional part_dict_lengths section from an image.
func (i ColumnPartImage) DictLengthsSection() (ColumnPartImageSection, bool, error) {
	sections := i.sectionsByKind(ColumnPartImageSectionDictLengths)
	if len(sections) == 0 {
		return ColumnPartImageSection{}, false, nil
	}
	if len(sections) != 1 {
		return ColumnPartImageSection{}, false, fmt.Errorf("typedcolumn: image has %d %s sections, want at most 1", len(sections), ColumnPartImageSectionDictLengths)
	}
	return sections[0], true, nil
}

// EstimateDictLengthsSectionBytes returns a deterministic upper bound on the
// uncompressed DLEN v1 section bytes for the given dense dictionaries.
func EstimateDictLengthsSectionBytes(dictionaries map[string]map[string]int64) (int64, error) {
	if len(dictionaries) == 0 {
		return 0, nil
	}
	prepared := prepareDictionarySectionColumns(dictionaries)
	total := int64(dictLengthsHeaderBytes)
	included := 0
	for _, col := range prepared.columns {
		if col.entries != nil {
			// Sparse non-dense code dictionary is omitted from DLEN.
			continue
		}
		if len(col.name) > math.MaxUint16 {
			return 0, fmt.Errorf("typedcolumn: dict lengths column name length=%d out of range", len(col.name))
		}
		n := len(col.denseValues)
		if uint64(n) > math.MaxUint32 {
			return 0, fmt.Errorf("typedcolumn: dict lengths column %q entry count=%d exceeds uint32", col.name, n)
		}
		included++
		entryHeader := int64(dictLengthsEntryFixedSize) + int64(len(col.name))
		if entryHeader > math.MaxInt64-total {
			return 0, fmt.Errorf("typedcolumn: dict lengths estimate overflow")
		}
		total += entryHeader
		if n <= 1 {
			// 0 or 1 entry is always constant rune and byte length -> 0 payload bytes.
			continue
		}
		// Upper bound on uncompressed per-column payload:
		// runeEnc(1) + 4*n + max(4 + n*(2*MaxVarintLen32), 1 + 4*n).
		perEntryMax := int64(4 + 2*binary.MaxVarintLen32)
		payloadBound := int64(1 + 4)
		if int64(n) > (math.MaxInt64-payloadBound)/perEntryMax {
			return 0, fmt.Errorf("typedcolumn: dict lengths payload estimate overflow")
		}
		payloadBound += int64(n) * perEntryMax
		if payloadBound > math.MaxInt64-total {
			return 0, fmt.Errorf("typedcolumn: dict lengths estimate overflow")
		}
		total += payloadBound
	}
	if included == 0 {
		return 0, nil
	}
	return total, nil
}

func (b *columnPartImageBuilder) addDictLengthsSection() error {
	if len(b.opts.Dictionaries) == 0 {
		return nil
	}
	prepared := prepareDictionarySectionColumns(b.opts.Dictionaries)
	data, err := b.encodeDictLengthsSection(prepared)
	if err != nil {
		return err
	}
	if len(data) == 0 {
		return nil
	}
	section := ColumnPartImageSection{
		Kind:        ColumnPartImageSectionDictLengths,
		Category:    ColumnPartImageCategoryDictionaries,
		Name:        "part_dict_lengths",
		Compression: CompressionNone,
		Length:      len(data),
		RawBytes:    len(data),
	}
	b.sections = append(b.sections, columnPartImageSectionData{
		section: section,
		data:    data,
	})
	return nil
}

func (b *columnPartImageBuilder) encodeDictLengthsSection(prepared preparedDictionarySection) ([]byte, error) {
	compression := b.sectionCompression(ColumnPartImageSectionDictionaries)
	useAuto := b.sectionUsesAutoCodec(ColumnPartImageSectionDictionaries)

	type encodedCol struct {
		meta    DictLengthsColumnMeta
		payload []byte
	}
	cols := make([]encodedCol, 0, len(prepared.columns))
	var compScratch []byte
	var rawBuf []byte
	var runeBuf []uint32
	var byteBuf []uint32

	for _, col := range prepared.columns {
		if col.entries != nil {
			// Skip sparse non-dense dictionaries; DLEN indexes dense codes 0..N-1.
			continue
		}
		if len(col.name) > math.MaxUint16 {
			return nil, fmt.Errorf("typedcolumn: dict lengths column name %q length=%d invalid", col.name, len(col.name))
		}
		n := len(col.denseValues)
		if uint64(n) > math.MaxUint32 {
			return nil, fmt.Errorf("typedcolumn: dict lengths column %q entry count=%d exceeds uint32", col.name, n)
		}
		meta := DictLengthsColumnMeta{
			ColumnName: col.name,
			EntryCount: uint32(n),
			Codec:      CompressionNone,
			EmptyCode:  -1,
		}
		if n == 0 {
			meta.Flags = DictLengthsFlagAllASCII | DictLengthsFlagValidUTF8 | DictLengthsFlagConstantRuneLen | DictLengthsFlagConstantByteLen
			cols = append(cols, encodedCol{meta: meta})
			continue
		}

		if cap(runeBuf) < n {
			runeBuf = make([]uint32, n)
		} else {
			runeBuf = runeBuf[:n]
		}
		if cap(byteBuf) < n {
			byteBuf = make([]uint32, n)
		} else {
			byteBuf = byteBuf[:n]
		}

		allASCII := true
		allValidUTF8 := true
		var minRune, maxRune uint32 = math.MaxUint32, 0
		var minByte, maxByte uint32 = math.MaxUint32, 0
		diffCount := uint32(0)

		for code, s := range col.denseValues {
			bLen := len(s)
			if uint64(bLen) > math.MaxUint32 {
				return nil, fmt.Errorf("typedcolumn: dict lengths column %q code %d byte len=%d exceeds uint32", col.name, code, bLen)
			}
			isASCII := true
			for i := 0; i < bLen; i++ {
				if s[i] >= utf8.RuneSelf {
					isASCII = false
					break
				}
			}
			var rLen int
			if isASCII {
				rLen = bLen
			} else {
				allASCII = false
				if allValidUTF8 && !utf8.ValidString(s) {
					allValidUTF8 = false
				}
				rLen = utf8.RuneCountInString(s)
			}
			bLen32 := uint32(bLen)
			rLen32 := uint32(rLen)
			runeBuf[code] = rLen32
			byteBuf[code] = bLen32
			if bLen32 == 0 {
				meta.EmptyCode = int32(code)
			}
			if rLen32 < minRune {
				minRune = rLen32
			}
			if rLen32 > maxRune {
				maxRune = rLen32
			}
			if bLen32 < minByte {
				minByte = bLen32
			}
			if bLen32 > maxByte {
				maxByte = bLen32
			}
			if bLen32 != rLen32 {
				diffCount++
			}
		}

		meta.MinRuneLen = minRune
		meta.MaxRuneLen = maxRune
		meta.MinByteLen = minByte
		meta.MaxByteLen = maxByte

		constRune := minRune == maxRune
		constByte := minByte == maxByte
		if allASCII {
			meta.Flags |= DictLengthsFlagAllASCII
		}
		if allValidUTF8 {
			meta.Flags |= DictLengthsFlagValidUTF8
		}
		if constRune {
			meta.Flags |= DictLengthsFlagConstantRuneLen
		}
		if constByte {
			meta.Flags |= DictLengthsFlagConstantByteLen
		}

		if constRune && constByte {
			// Both rune and byte lengths are constant -> zero payload bytes needed!
			cols = append(cols, encodedCol{meta: meta})
			continue
		}

		hasByteDiff := !allASCII
		if hasByteDiff {
			meta.Flags |= DictLengthsFlagHasByteDiff
		}

		rawBuf = encodeDictLengthsRawPayload(rawBuf[:0], runeBuf, byteBuf, constRune, constByte, maxRune, maxByte, hasByteDiff, allValidUTF8, diffCount)
		if uint64(len(rawBuf)) > math.MaxUint32 {
			return nil, fmt.Errorf("typedcolumn: dict lengths column %q raw payload=%d exceeds uint32", col.name, len(rawBuf))
		}
		meta.RawBytes = uint32(len(rawBuf))

		stored := rawBuf
		storedCodec := CompressionNone
		if len(rawBuf) >= dictLengthsMinCompressBytes && len(rawBuf) <= maxCompressedImageSectionRawBytes && (compression != CompressionNone || useAuto) {
			blockSec := ColumnPartImageSection{
				Kind:     ColumnPartImageSectionDictionaries,
				Category: ColumnPartImageCategoryDictionaries,
				Name:     "part_dict_lengths",
				Column:   col.name,
			}
			selected, nextScratch, err := b.selectSectionPayloadInto(compScratch, blockSec, rawBuf, compression, useAuto)
			if err != nil {
				return nil, err
			}
			compScratch = nextScratch
			if selected.section.Compression != CompressionNone && len(selected.data) < len(rawBuf) {
				storedCodec = selected.section.Compression
				stored = selected.data
			}
		}

		if uint64(len(stored)) > math.MaxUint32 {
			return nil, fmt.Errorf("typedcolumn: dict lengths column %q stored payload=%d exceeds uint32", col.name, len(stored))
		}
		payloadCopy := make([]byte, len(stored))
		copy(payloadCopy, stored)
		meta.Codec = storedCodec
		meta.PayloadLen = uint32(len(payloadCopy))
		meta.PayloadCRC32 = crc.Checksum(payloadCopy)
		cols = append(cols, encodedCol{meta: meta, payload: payloadCopy})
	}

	if len(cols) == 0 {
		return nil, nil
	}

	tableBytes := uint64(dictLengthsHeaderBytes)
	payloadBytes := uint64(0)
	for i := range cols {
		tableBytes += uint64(dictLengthsEntryFixedSize) + uint64(len(cols[i].meta.ColumnName))
		if payloadBytes > math.MaxUint32 {
			return nil, fmt.Errorf("typedcolumn: dict lengths payload area offset=%d exceeds uint32", payloadBytes)
		}
		cols[i].meta.PayloadOffset = uint32(payloadBytes)
		payloadBytes += uint64(cols[i].meta.PayloadLen)
	}
	if tableBytes > math.MaxUint32 {
		return nil, fmt.Errorf("typedcolumn: dict lengths table bytes=%d exceeds uint32", tableBytes)
	}
	totalBytes := tableBytes + payloadBytes
	if totalBytes > uint64(math.MaxInt) {
		return nil, fmt.Errorf("typedcolumn: dict lengths total bytes=%d overflows int", totalBytes)
	}

	buf := make([]byte, 0, int(totalBytes))
	buf = binary.LittleEndian.AppendUint32(buf, dictLengthsMagic)
	buf = binary.LittleEndian.AppendUint16(buf, DictLengthsFormatVersion)
	buf = binary.LittleEndian.AppendUint16(buf, 0) // flags
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(cols)))
	buf = binary.LittleEndian.AppendUint32(buf, uint32(tableBytes))
	for i := range cols {
		m := cols[i].meta
		buf = binary.LittleEndian.AppendUint16(buf, uint16(len(m.ColumnName)))
		buf = append(buf, m.ColumnName...)
		buf = binary.LittleEndian.AppendUint32(buf, m.EntryCount)
		buf = append(buf, m.Flags, uint8(m.Codec))
		buf = binary.LittleEndian.AppendUint16(buf, 0) // reserved
		buf = binary.LittleEndian.AppendUint32(buf, uint32(m.EmptyCode))
		buf = binary.LittleEndian.AppendUint32(buf, m.MinRuneLen)
		buf = binary.LittleEndian.AppendUint32(buf, m.MaxRuneLen)
		buf = binary.LittleEndian.AppendUint32(buf, m.MinByteLen)
		buf = binary.LittleEndian.AppendUint32(buf, m.MaxByteLen)
		buf = binary.LittleEndian.AppendUint32(buf, m.PayloadOffset)
		buf = binary.LittleEndian.AppendUint32(buf, m.PayloadLen)
		buf = binary.LittleEndian.AppendUint32(buf, m.RawBytes)
		buf = binary.LittleEndian.AppendUint32(buf, m.PayloadCRC32)
	}
	for i := range cols {
		buf = append(buf, cols[i].payload...)
	}
	return buf, nil
}

func encodeDictLengthsRawPayload(
	dst []byte,
	runeLens []uint32,
	byteLens []uint32,
	constRune bool,
	constByte bool,
	maxRune uint32,
	maxByte uint32,
	hasByteDiff bool,
	validUTF8 bool,
	diffCount uint32,
) []byte {
	dst = appendWidthEncodedUint32s(dst, runeLens, constRune, maxRune)
	if !hasByteDiff {
		return dst
	}
	if validUTF8 {
		dst = binary.LittleEndian.AppendUint32(dst, diffCount)
		var prevCode uint32
		first := true
		for i := range runeLens {
			if byteLens[i] == runeLens[i] {
				continue
			}
			code := uint32(i)
			var delta uint32
			if first {
				delta = code
				first = false
			} else {
				delta = code - prevCode - 1
			}
			prevCode = code
			dst = binary.AppendUvarint(dst, uint64(delta))
			dst = binary.AppendUvarint(dst, uint64(byteLens[i]-runeLens[i]))
		}
		return dst
	}
	// Non-UTF-8 fallback: store full byte lengths array for 100% lossless decoding.
	dst = appendWidthEncodedUint32s(dst, byteLens, constByte, maxByte)
	return dst
}

func appendWidthEncodedUint32s(dst []byte, values []uint32, isConst bool, maxVal uint32) []byte {
	if isConst {
		return append(dst, dictLengthsWidthConstant)
	}
	if maxVal <= math.MaxUint8 {
		dst = append(dst, dictLengthsWidthU8)
		for _, v := range values {
			dst = append(dst, byte(v))
		}
		return dst
	}
	if maxVal <= math.MaxUint16 {
		dst = append(dst, dictLengthsWidthU16)
		for _, v := range values {
			dst = binary.LittleEndian.AppendUint16(dst, uint16(v))
		}
		return dst
	}
	dst = append(dst, dictLengthsWidthU32)
	for _, v := range values {
		dst = binary.LittleEndian.AppendUint32(dst, v)
	}
	return dst
}

// ParseDictLengthsIndex parses and validates ONLY the DLEN v1 header and column
// directory. sectionBytes may be either the exact index prefix of length
// TableBytes (e.g., from a cold range-read verified against LayoutContract v4's
// DictLengthsIndex checksum) or the full part_dict_lengths section. Full-section
// callers that must reject missing payloads should use ParseDictLengthsIndexFull.
func ParseDictLengthsIndex(sectionBytes []byte) (*DictLengthsIndex, error) {
	return parseDictLengthsIndex(sectionBytes, false)
}

// ParseDictLengthsIndexFull parses and validates the DLEN v1 header, column
// directory, and exact full-section payload coverage, rejecting truncated
// table-only inputs whenever any entry declares non-empty payload bytes.
func ParseDictLengthsIndexFull(sectionBytes []byte) (*DictLengthsIndex, error) {
	return parseDictLengthsIndex(sectionBytes, true)
}

func parseDictLengthsIndex(sectionBytes []byte, requireFull bool) (*DictLengthsIndex, error) {
	if len(sectionBytes) < dictLengthsHeaderBytes {
		return nil, fmt.Errorf("typedcolumn: truncated dict lengths header len=%d", len(sectionBytes))
	}
	magic := binary.LittleEndian.Uint32(sectionBytes[0:4])
	if magic != dictLengthsMagic {
		return nil, fmt.Errorf("typedcolumn: bad dict lengths magic=0x%08x", magic)
	}
	version := binary.LittleEndian.Uint16(sectionBytes[4:6])
	if version != DictLengthsFormatVersion {
		return nil, fmt.Errorf("typedcolumn: unsupported dict lengths version=%d", version)
	}
	flags := binary.LittleEndian.Uint16(sectionBytes[6:8])
	if flags != 0 {
		return nil, fmt.Errorf("typedcolumn: dict lengths header flags=0x%x want 0", flags)
	}
	colCount := binary.LittleEndian.Uint32(sectionBytes[8:12])
	tableBytes := binary.LittleEndian.Uint32(sectionBytes[12:16])
	if tableBytes < dictLengthsHeaderBytes {
		return nil, fmt.Errorf("typedcolumn: invalid dict lengths table_bytes=%d", tableBytes)
	}
	if uint64(tableBytes) > uint64(len(sectionBytes)) {
		return nil, fmt.Errorf("typedcolumn: dict lengths table_bytes=%d exceeds input len=%d", tableBytes, len(sectionBytes))
	}
	tableArea := sectionBytes[:tableBytes]
	remaining := uint64(len(tableArea) - dictLengthsHeaderBytes)
	if uint64(colCount)*uint64(dictLengthsEntryFixedSize) > remaining {
		return nil, fmt.Errorf("typedcolumn: dict lengths col_count=%d exceeds table bytes=%d", colCount, remaining)
	}

	cols := make([]DictLengthsColumnMeta, 0, int(colCount))
	off := dictLengthsHeaderBytes
	checkPayloadBounds := requireFull || len(sectionBytes) > int(tableBytes)
	payloadAreaLen := uint64(len(sectionBytes)) - uint64(tableBytes)
	var expectedPayloadOff uint64

	for i := uint32(0); i < colCount; i++ {
		if len(tableArea)-off < 2 {
			return nil, fmt.Errorf("typedcolumn: truncated dict lengths column %d name length", i)
		}
		nameLen := int(binary.LittleEndian.Uint16(tableArea[off : off+2]))
		off += 2
		if len(tableArea)-off < nameLen+dictLengthsEntryFixedSize-2 {
			return nil, fmt.Errorf("typedcolumn: invalid dict lengths column %d name length=%d", i, nameLen)
		}
		colName := string(tableArea[off : off+nameLen])
		off += nameLen
		if i > 0 && colName <= cols[len(cols)-1].ColumnName {
			return nil, fmt.Errorf("typedcolumn: dict lengths columns not strictly sorted at %q after %q", colName, cols[len(cols)-1].ColumnName)
		}

		entryCount := binary.LittleEndian.Uint32(tableArea[off : off+4])
		colFlags := tableArea[off+4]
		codec := Compression(tableArea[off+5])
		reserved := binary.LittleEndian.Uint16(tableArea[off+6 : off+8])
		emptyCode := int32(binary.LittleEndian.Uint32(tableArea[off+8 : off+12]))
		minRune := binary.LittleEndian.Uint32(tableArea[off+12 : off+16])
		maxRune := binary.LittleEndian.Uint32(tableArea[off+16 : off+20])
		minByte := binary.LittleEndian.Uint32(tableArea[off+20 : off+24])
		maxByte := binary.LittleEndian.Uint32(tableArea[off+24 : off+28])
		payloadOff := binary.LittleEndian.Uint32(tableArea[off+28 : off+32])
		payloadLen := binary.LittleEndian.Uint32(tableArea[off+32 : off+36])
		rawBytes := binary.LittleEndian.Uint32(tableArea[off+36 : off+40])
		payloadCRC := binary.LittleEndian.Uint32(tableArea[off+40 : off+44])
		off += 44

		if reserved != 0 {
			return nil, fmt.Errorf("typedcolumn: dict lengths column %q reserved=%d want 0", colName, reserved)
		}
		if colFlags&^dictLengthsValidColFlagsMask != 0 {
			return nil, fmt.Errorf("typedcolumn: dict lengths column %q unsupported flags=0x%x", colName, colFlags)
		}
		if !isSupportedDictLengthsCodec(codec) {
			return nil, fmt.Errorf("typedcolumn: dict lengths column %q unsupported codec=%d", colName, codec)
		}
		meta := DictLengthsColumnMeta{
			ColumnName:    colName,
			EntryCount:    entryCount,
			Flags:         colFlags,
			Codec:         codec,
			EmptyCode:     emptyCode,
			MinRuneLen:    minRune,
			MaxRuneLen:    maxRune,
			MinByteLen:    minByte,
			MaxByteLen:    maxByte,
			PayloadOffset: payloadOff,
			PayloadLen:    payloadLen,
			RawBytes:      rawBytes,
			PayloadCRC32:  payloadCRC,
		}
		if err := validateDictLengthsColumnMeta(meta); err != nil {
			return nil, err
		}
		if uint64(payloadOff) != expectedPayloadOff {
			return nil, fmt.Errorf("typedcolumn: dict lengths column %q payload_offset=%d want %d", colName, payloadOff, expectedPayloadOff)
		}
		if uint64(payloadOff)+uint64(payloadLen) > math.MaxUint32 {
			return nil, fmt.Errorf("typedcolumn: dict lengths column %q payload range overflows uint32", colName)
		}
		expectedPayloadOff += uint64(payloadLen)
		if checkPayloadBounds && expectedPayloadOff > payloadAreaLen {
			return nil, fmt.Errorf("typedcolumn: dict lengths column %q payload [%d:%d] exceeds section payload bytes=%d", colName, payloadOff, uint64(payloadOff)+uint64(payloadLen), payloadAreaLen)
		}
		cols = append(cols, meta)
	}
	if off != int(tableBytes) {
		return nil, fmt.Errorf("typedcolumn: dict lengths table consumed=%d want table_bytes=%d", off, tableBytes)
	}
	if checkPayloadBounds && expectedPayloadOff != payloadAreaLen {
		return nil, fmt.Errorf("typedcolumn: dict lengths payload bytes=%d want %d", payloadAreaLen, expectedPayloadOff)
	}

	return &DictLengthsIndex{
		Version:    version,
		Flags:      flags,
		TableBytes: tableBytes,
		Columns:    cols,
	}, nil
}

func isSupportedDictLengthsCodec(c Compression) bool {
	switch c {
	case CompressionNone, CompressionSnappy, CompressionLZ4, CompressionZSTD, CompressionMinLZ:
		return true
	default:
		return false
	}
}

func validateDictLengthsColumnMeta(m DictLengthsColumnMeta) error {
	if m.Flags&^dictLengthsValidColFlagsMask != 0 {
		return fmt.Errorf("typedcolumn: dict lengths column %q unsupported flags=0x%x", m.ColumnName, m.Flags)
	}
	if !isSupportedDictLengthsCodec(m.Codec) {
		return fmt.Errorf("typedcolumn: dict lengths column %q unsupported codec=%d", m.ColumnName, m.Codec)
	}
	if m.EntryCount == 0 {
		if m.EmptyCode != -1 || m.MinRuneLen != 0 || m.MaxRuneLen != 0 || m.MinByteLen != 0 || m.MaxByteLen != 0 || m.PayloadLen != 0 || m.RawBytes != 0 || m.PayloadCRC32 != 0 || m.Codec != CompressionNone {
			return fmt.Errorf("typedcolumn: dict lengths empty column %q has non-zero metadata", m.ColumnName)
		}
		return nil
	}
	if m.EmptyCode < -1 || (m.EmptyCode >= 0 && uint64(m.EmptyCode) >= uint64(m.EntryCount)) {
		return fmt.Errorf("typedcolumn: dict lengths column %q empty_code=%d out of range for entry_count=%d", m.ColumnName, m.EmptyCode, m.EntryCount)
	}
	hasEmpty := m.EmptyCode >= 0
	if (m.MinByteLen == 0) != hasEmpty || (m.MinRuneLen == 0) != hasEmpty {
		return fmt.Errorf("typedcolumn: dict lengths column %q empty_code=%d inconsistent with min lengths rune=%d byte=%d", m.ColumnName, m.EmptyCode, m.MinRuneLen, m.MinByteLen)
	}
	if m.MaxByteLen == 0 || m.MaxRuneLen == 0 {
		if m.EntryCount != 1 || m.EmptyCode != 0 || m.MaxByteLen != 0 || m.MaxRuneLen != 0 {
			return fmt.Errorf("typedcolumn: dict lengths column %q zero max lengths rune=%d byte=%d require entry_count=1 and empty_code=0, got entry_count=%d empty_code=%d", m.ColumnName, m.MaxRuneLen, m.MaxByteLen, m.EntryCount, m.EmptyCode)
		}
	}
	if m.MinRuneLen > m.MaxRuneLen || m.MinByteLen > m.MaxByteLen {
		return fmt.Errorf("typedcolumn: dict lengths column %q inverted min/max rune=(%d,%d) byte=(%d,%d)", m.ColumnName, m.MinRuneLen, m.MaxRuneLen, m.MinByteLen, m.MaxByteLen)
	}
	if m.AllASCII() {
		if !m.ValidUTF8() || m.HasByteDiff() || m.MinRuneLen != m.MinByteLen || m.MaxRuneLen != m.MaxByteLen {
			return fmt.Errorf("typedcolumn: dict lengths column %q inconsistent AllASCII flags/bounds", m.ColumnName)
		}
	}
	if m.ValidUTF8() && (m.MinByteLen < m.MinRuneLen || m.MaxByteLen < m.MaxRuneLen) {
		return fmt.Errorf("typedcolumn: dict lengths column %q ValidUTF8 has byte len < rune len", m.ColumnName)
	}
	if m.ConstantRuneLen() && m.MinRuneLen != m.MaxRuneLen {
		return fmt.Errorf("typedcolumn: dict lengths column %q ConstantRuneLen with min=%d max=%d", m.ColumnName, m.MinRuneLen, m.MaxRuneLen)
	}
	if m.ConstantByteLen() && m.MinByteLen != m.MaxByteLen {
		return fmt.Errorf("typedcolumn: dict lengths column %q ConstantByteLen with min=%d max=%d", m.ColumnName, m.MinByteLen, m.MaxByteLen)
	}
	if m.ConstantRuneLen() && m.ConstantByteLen() {
		if m.PayloadLen != 0 || m.RawBytes != 0 || m.PayloadCRC32 != 0 || m.Codec != CompressionNone || m.HasByteDiff() {
			return fmt.Errorf("typedcolumn: dict lengths constant column %q has unexpected payload metadata", m.ColumnName)
		}
		return nil
	}
	if m.AllASCII() && m.HasByteDiff() {
		return fmt.Errorf("typedcolumn: dict lengths column %q AllASCII cannot set HasByteDiff", m.ColumnName)
	}
	if !m.AllASCII() && !m.HasByteDiff() {
		return fmt.Errorf("typedcolumn: dict lengths non-ASCII non-constant column %q missing HasByteDiff flag", m.ColumnName)
	}
	if m.PayloadLen == 0 || m.RawBytes == 0 {
		return fmt.Errorf("typedcolumn: dict lengths non-constant column %q missing payload (len=%d raw=%d)", m.ColumnName, m.PayloadLen, m.RawBytes)
	}
	if m.Codec == CompressionNone {
		if m.PayloadLen != m.RawBytes {
			return fmt.Errorf("typedcolumn: dict lengths uncompressed column %q payload_len=%d != raw_bytes=%d", m.ColumnName, m.PayloadLen, m.RawBytes)
		}
	} else {
		if int(m.RawBytes) > maxCompressedImageSectionRawBytes {
			return fmt.Errorf("typedcolumn: dict lengths compressed column %q raw_bytes=%d exceeds max=%d", m.ColumnName, m.RawBytes, maxCompressedImageSectionRawBytes)
		}
	}
	return nil
}

// DecodeDictLengthsColumn parses the full DLEN v1 section, locates colName,
// verifies its per-column PayloadCRC32, decompresses if compressed, and decodes
// its rune and byte length arrays.
func DecodeDictLengthsColumn(sectionBytes []byte, colName string) (DictColumnLengths, error) {
	idx, err := ParseDictLengthsIndexFull(sectionBytes)
	if err != nil {
		return DictColumnLengths{}, err
	}
	entry, ok := idx.Column(colName)
	if !ok {
		return DictColumnLengths{}, fmt.Errorf("%w: %q", ErrDictLengthsColumnNotFound, colName)
	}
	start := entry.SectionPayloadOffset(idx.TableBytes)
	end := start + uint64(entry.PayloadLen)
	if end > uint64(len(sectionBytes)) {
		return DictColumnLengths{}, fmt.Errorf("typedcolumn: dict lengths column %q payload [%d:%d] exceeds section len=%d", colName, start, end, len(sectionBytes))
	}
	var payload []byte
	if entry.PayloadLen > 0 {
		payload = sectionBytes[start:end]
	}
	return DecodeDictLengthsColumnPayload(entry, payload)
}

func checkDictLengthsDecodedMemoryBudget(entry DictLengthsColumnMeta) error {
	if entry.EntryCount == 0 {
		return nil
	}
	arrays := uint64(2) // separate RuneLens and ByteLens arrays
	if entry.ConstantRuneLen() && entry.ConstantByteLen() {
		if entry.AllASCII() || entry.MinByteLen == entry.MinRuneLen {
			arrays = 1 // ByteLens aliases RuneLens
		}
	} else if !entry.HasByteDiff() {
		arrays = 1 // ByteLens aliases RuneLens
	}
	bytesPerEntry := arrays * 4 // 4 bytes per uint32
	if uint64(entry.EntryCount) > maxDictLengthsDecodedBytes/bytesPerEntry {
		return fmt.Errorf("typedcolumn: dict lengths column %q decoded arrays (%d entries x %d bytes) exceed max decoded budget=%d", entry.ColumnName, entry.EntryCount, bytesPerEntry, maxDictLengthsDecodedBytes)
	}
	return nil
}

// DecodeDictLengthsColumnPayload verifies PayloadCRC32, decompresses, and
// decodes a single column's DLEN payload slice (ideal for cold range-reads of
// one column after verifying the DLEN index header).
func DecodeDictLengthsColumnPayload(entry DictLengthsColumnMeta, payload []byte) (DictColumnLengths, error) {
	if err := validateDictLengthsColumnMeta(entry); err != nil {
		return DictColumnLengths{}, err
	}
	if err := checkDictLengthsDecodedMemoryBudget(entry); err != nil {
		return DictColumnLengths{}, err
	}
	if uint64(len(payload)) != uint64(entry.PayloadLen) {
		return DictColumnLengths{}, fmt.Errorf("typedcolumn: dict lengths column %q payload len=%d want %d", entry.ColumnName, len(payload), entry.PayloadLen)
	}

	out := DictColumnLengths{
		ColumnName: entry.ColumnName,
		EntryCount: entry.EntryCount,
		EmptyCode:  entry.EmptyCode,
		AllASCII:   entry.AllASCII(),
		ValidUTF8:  entry.ValidUTF8(),
		MinRuneLen: entry.MinRuneLen,
		MaxRuneLen: entry.MaxRuneLen,
		MinByteLen: entry.MinByteLen,
		MaxByteLen: entry.MaxByteLen,
	}

	n := int(entry.EntryCount)
	if n == 0 {
		return out, nil
	}

	if entry.ConstantRuneLen() && entry.ConstantByteLen() {
		runeLens := make([]uint32, n)
		for i := range runeLens {
			runeLens[i] = entry.MinRuneLen
		}
		out.RuneLens = runeLens
		if entry.AllASCII() || entry.MinByteLen == entry.MinRuneLen {
			out.ByteLens = runeLens
		} else {
			byteLens := make([]uint32, n)
			for i := range byteLens {
				byteLens[i] = entry.MinByteLen
			}
			out.ByteLens = byteLens
		}
		return out, nil
	}

	if gotCRC := crc.Checksum(payload); gotCRC != entry.PayloadCRC32 {
		return DictColumnLengths{}, fmt.Errorf("typedcolumn: dict lengths column %q payload crc32=%08x want %08x", entry.ColumnName, gotCRC, entry.PayloadCRC32)
	}

	sec := ColumnPartImageSection{
		Kind:        ColumnPartImageSectionDictLengths,
		Compression: entry.Codec,
		Length:      int(entry.PayloadLen),
		RawBytes:    int(entry.RawBytes),
	}
	maxRaw := maxCompressedImageSectionRawBytes
	if entry.Codec == CompressionNone && int(entry.RawBytes) > maxRaw {
		maxRaw = int(entry.RawBytes)
	}
	rawPayload, err := sectionPayloadBytesWithKnownRawLength(sec, payload, int(entry.RawBytes), maxRaw, "dict lengths")
	if err != nil {
		return DictColumnLengths{}, err
	}

	runeLens, off, err := decodeWidthEncodedUint32s(rawPayload, 0, n, entry.MinRuneLen, entry.ColumnName, "rune")
	if err != nil {
		return DictColumnLengths{}, err
	}
	var byteLens []uint32
	if !entry.HasByteDiff() {
		byteLens = runeLens
	} else if entry.ValidUTF8() {
		if len(rawPayload)-off < 4 {
			return DictColumnLengths{}, fmt.Errorf("typedcolumn: dict lengths column %q truncated byte diff count", entry.ColumnName)
		}
		diffCount := binary.LittleEndian.Uint32(rawPayload[off : off+4])
		off += 4
		if diffCount == 0 || uint64(diffCount) > uint64(entry.EntryCount) {
			return DictColumnLengths{}, fmt.Errorf("typedcolumn: dict lengths column %q invalid diff_count=%d for entry_count=%d", entry.ColumnName, diffCount, entry.EntryCount)
		}
		byteLens = make([]uint32, n)
		copy(byteLens, runeLens)
		var prevCode uint64
		for i := uint32(0); i < diffCount; i++ {
			delta, n1 := binary.Uvarint(rawPayload[off:])
			if n1 <= 0 {
				return DictColumnLengths{}, fmt.Errorf("typedcolumn: dict lengths column %q corrupt diff delta uvarint at %d", entry.ColumnName, i)
			}
			off += n1
			diff, n2 := binary.Uvarint(rawPayload[off:])
			if n2 <= 0 {
				return DictColumnLengths{}, fmt.Errorf("typedcolumn: dict lengths column %q corrupt diff value uvarint at %d", entry.ColumnName, i)
			}
			off += n2
			if diff == 0 {
				return DictColumnLengths{}, fmt.Errorf("typedcolumn: dict lengths column %q zero byte-rune diff at %d", entry.ColumnName, i)
			}
			var code uint64
			if i == 0 {
				code = delta
			} else {
				if prevCode >= math.MaxUint64-1 || delta > math.MaxUint64-prevCode-1 {
					return DictColumnLengths{}, fmt.Errorf("typedcolumn: dict lengths column %q diff code overflow at %d", entry.ColumnName, i)
				}
				code = prevCode + 1 + delta
			}
			if code >= uint64(entry.EntryCount) {
				return DictColumnLengths{}, fmt.Errorf("typedcolumn: dict lengths column %q diff code=%d exceeds entry_count=%d", entry.ColumnName, code, entry.EntryCount)
			}
			prevCode = code
			rVal := uint64(runeLens[code])
			if diff > uint64(math.MaxUint32)-rVal {
				return DictColumnLengths{}, fmt.Errorf("typedcolumn: dict lengths column %q byte len overflow at code=%d", entry.ColumnName, code)
			}
			byteLens[code] = uint32(rVal + diff)
		}
	} else {
		byteLens, off, err = decodeWidthEncodedUint32s(rawPayload, off, n, entry.MinByteLen, entry.ColumnName, "byte")
		if err != nil {
			return DictColumnLengths{}, err
		}
	}
	if off != len(rawPayload) {
		return DictColumnLengths{}, fmt.Errorf("typedcolumn: dict lengths column %q has %d trailing payload bytes", entry.ColumnName, len(rawPayload)-off)
	}

	// Cross-check decoded lengths against index header bounds and EmptyCode.
	var gotMinRune, gotMaxRune uint32 = math.MaxUint32, 0
	var gotMinByte, gotMaxByte uint32 = math.MaxUint32, 0
	foundEmpty := int32(-1)
	for i := 0; i < n; i++ {
		r, b := runeLens[i], byteLens[i]
		if r < gotMinRune {
			gotMinRune = r
		}
		if r > gotMaxRune {
			gotMaxRune = r
		}
		if b < gotMinByte {
			gotMinByte = b
		}
		if b > gotMaxByte {
			gotMaxByte = b
		}
		if b == 0 {
			if foundEmpty != -1 {
				return DictColumnLengths{}, fmt.Errorf("typedcolumn: dict lengths column %q duplicate empty string codes %d and %d", entry.ColumnName, foundEmpty, i)
			}
			foundEmpty = int32(i)
		}
	}
	if gotMinRune != entry.MinRuneLen || gotMaxRune != entry.MaxRuneLen || gotMinByte != entry.MinByteLen || gotMaxByte != entry.MaxByteLen {
		return DictColumnLengths{}, fmt.Errorf("typedcolumn: dict lengths column %q decoded bounds rune=(%d,%d) byte=(%d,%d) != meta rune=(%d,%d) byte=(%d,%d)",
			entry.ColumnName, gotMinRune, gotMaxRune, gotMinByte, gotMaxByte, entry.MinRuneLen, entry.MaxRuneLen, entry.MinByteLen, entry.MaxByteLen)
	}
	if foundEmpty != entry.EmptyCode {
		return DictColumnLengths{}, fmt.Errorf("typedcolumn: dict lengths column %q decoded empty_code=%d != meta empty_code=%d", entry.ColumnName, foundEmpty, entry.EmptyCode)
	}

	out.RuneLens = runeLens
	out.ByteLens = byteLens
	return out, nil
}

func decodeWidthEncodedUint32s(raw []byte, off int, n int, constVal uint32, colName string, kind string) ([]uint32, int, error) {
	if n < 0 || uint64(n) > maxDictLengthsDecodedBytes/4 {
		return nil, off, fmt.Errorf("typedcolumn: dict lengths column %q %s count=%d exceeds decoded byte budget=%d", colName, kind, n, maxDictLengthsDecodedBytes)
	}
	if off >= len(raw) {
		return nil, off, fmt.Errorf("typedcolumn: dict lengths column %q truncated %s width tag", colName, kind)
	}
	width := raw[off]
	off++
	switch width {
	case dictLengthsWidthConstant:
		out := make([]uint32, n)
		for i := range out {
			out[i] = constVal
		}
		return out, off, nil
	case dictLengthsWidthU8:
		if len(raw)-off < n {
			return nil, off, fmt.Errorf("typedcolumn: dict lengths column %q truncated %s u8 array", colName, kind)
		}
		out := make([]uint32, n)
		for i := 0; i < n; i++ {
			out[i] = uint32(raw[off+i])
		}
		return out, off + n, nil
	case dictLengthsWidthU16:
		need := uint64(n) * 2
		if need > uint64(len(raw)-off) {
			return nil, off, fmt.Errorf("typedcolumn: dict lengths column %q truncated %s u16 array", colName, kind)
		}
		out := make([]uint32, n)
		for i := 0; i < n; i++ {
			out[i] = uint32(binary.LittleEndian.Uint16(raw[off+i*2 : off+i*2+2]))
		}
		return out, off + int(need), nil
	case dictLengthsWidthU32:
		need := uint64(n) * 4
		if need > uint64(len(raw)-off) {
			return nil, off, fmt.Errorf("typedcolumn: dict lengths column %q truncated %s u32 array", colName, kind)
		}
		out := make([]uint32, n)
		for i := 0; i < n; i++ {
			out[i] = binary.LittleEndian.Uint32(raw[off+i*4 : off+i*4+4])
		}
		return out, off + int(need), nil
	default:
		return nil, off, fmt.Errorf("typedcolumn: dict lengths column %q unsupported %s width=%d", colName, kind, width)
	}
}
