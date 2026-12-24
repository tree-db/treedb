package typedcolumn

import (
	"encoding/binary"
	"fmt"
	"unsafe"
)

// StringListMaskAllowedCodes evaluates a per-part allowed-code bitset against a
// string_list column's split offsets and values sections in image with zero
// heap allocations and zero string decoding.
//
// For each row r in [0, rows), offsets monotonicity and bounds against the
// values section are validated fail-closed. If visible[r] is true, row r stays
// visible iff at least one code in values[offsets[r]:offsets[r+1]] has its bit
// set in allowedBits; otherwise visible[r] is cleared to false. Returns the
// number of rows remaining visible.
func StringListMaskAllowedCodes(
	image ColumnPartImage,
	columnName string,
	rows int,
	cardinality uint32,
	allowedBits []uint64,
	visible []bool,
) (int, error) {
	if rows < 0 {
		return 0, fmt.Errorf("typedcolumn: string_list negative rows=%d", rows)
	}
	if len(visible) < rows {
		return 0, fmt.Errorf("typedcolumn: string_list visible len=%d < rows=%d", len(visible), rows)
	}
	offsetsSec, valuesSec, ok := image.columnOffsetsListSections(columnName)
	if !ok {
		return 0, fmt.Errorf("typedcolumn: string_list column %q missing offsets/values sections", columnName)
	}
	if offsetsSec.Offset < 0 || offsetsSec.Length < 0 || offsetsSec.Offset > len(image.Bytes)-offsetsSec.Length {
		return 0, fmt.Errorf("typedcolumn: string_list column %q offsets section [%d:%d] outside image len=%d", columnName, offsetsSec.Offset, offsetsSec.Offset+offsetsSec.Length, len(image.Bytes))
	}
	if valuesSec.Offset < 0 || valuesSec.Length < 0 || valuesSec.Offset > len(image.Bytes)-valuesSec.Length {
		return 0, fmt.Errorf("typedcolumn: string_list column %q values section [%d:%d] outside image len=%d", columnName, valuesSec.Offset, valuesSec.Offset+valuesSec.Length, len(image.Bytes))
	}
	offsetsRaw := image.sectionBytes(offsetsSec)
	valuesRaw := image.sectionBytes(valuesSec)
	if offsetsSec.Encoding != EncodingRawUint32OffsetsList || valuesSec.Encoding != EncodingRawUint32OffsetsList {
		return 0, fmt.Errorf("typedcolumn: string_list column %q encoding=(%s,%s) want %s", columnName, offsetsSec.Encoding, valuesSec.Encoding, EncodingRawUint32OffsetsList)
	}
	if offsetsSec.Compression != CompressionNone || valuesSec.Compression != CompressionNone {
		return 0, fmt.Errorf("typedcolumn: string_list column %q compression=(%s,%s) want none", columnName, offsetsSec.Compression, valuesSec.Compression)
	}
	if offsetsSec.Rows != rows || valuesSec.Rows != rows {
		return 0, fmt.Errorf("typedcolumn: string_list column %q section rows=(%d,%d) want %d", columnName, offsetsSec.Rows, valuesSec.Rows, rows)
	}
	if err := validateRawUint32OffsetsListSectionLengths(len(offsetsRaw), len(valuesRaw), rows); err != nil {
		return 0, err
	}
	if rows == 0 {
		return 0, nil
	}
	valueCount := uint64(len(valuesRaw) / 4)
	if cardinality == 0 && valueCount > 0 {
		return 0, fmt.Errorf("typedcolumn: string_list column %q has %d values with cardinality 0", columnName, valueCount)
	}
	allowedWords := len(allowedBits)

	if hostLittleEndian &&
		uintptr(unsafe.Pointer(&offsetsRaw[0]))%8 == 0 &&
		(len(valuesRaw) == 0 || uintptr(unsafe.Pointer(&valuesRaw[0]))%4 == 0) {
		offsets := unsafe.Slice((*uint64)(unsafe.Pointer(&offsetsRaw[0])), rows+1)
		if offsets[0] != 0 {
			return 0, fmt.Errorf("typedcolumn: string_list column %q offsets[0]=%d want 0", columnName, offsets[0])
		}
		if offsets[rows] != valueCount {
			return 0, fmt.Errorf("typedcolumn: string_list column %q final offset=%d want values=%d", columnName, offsets[rows], valueCount)
		}
		var values []uint32
		if len(valuesRaw) > 0 {
			values = unsafe.Slice((*uint32)(unsafe.Pointer(&valuesRaw[0])), len(valuesRaw)/4)
		}
		kept := 0
		prev := uint64(0)
		for r := 0; r < rows; r++ {
			end := offsets[r+1]
			if end < prev || end > valueCount {
				return 0, fmt.Errorf("typedcolumn: string_list column %q row %d invalid offsets [%d,%d) values=%d", columnName, r, prev, end, valueCount)
			}
			if visible[r] {
				matched := false
				if allowedWords > 0 {
					for idx := prev; idx < end; idx++ {
						code := values[idx]
						if code >= cardinality {
							return 0, fmt.Errorf("typedcolumn: string_list column %q row %d code=%d outside cardinality=%d", columnName, r, code, cardinality)
						}
						word := int(code >> 6)
						if word < allowedWords && (allowedBits[word]&(uint64(1)<<(code&63))) != 0 {
							matched = true
							break
						}
					}
				}
				if matched {
					kept++
				} else {
					visible[r] = false
				}
			}
			prev = end
		}
		return kept, nil
	}

	// Portable little-endian fallback when section buffers are unaligned or on big-endian hosts.
	first := binary.LittleEndian.Uint64(offsetsRaw[:8])
	if first != 0 {
		return 0, fmt.Errorf("typedcolumn: string_list column %q offsets[0]=%d want 0", columnName, first)
	}
	last := binary.LittleEndian.Uint64(offsetsRaw[rows*8 : (rows+1)*8])
	if last != valueCount {
		return 0, fmt.Errorf("typedcolumn: string_list column %q final offset=%d want values=%d", columnName, last, valueCount)
	}
	kept := 0
	prev := uint64(0)
	for r := 0; r < rows; r++ {
		end := binary.LittleEndian.Uint64(offsetsRaw[(r+1)*8 : (r+2)*8])
		if end < prev || end > valueCount {
			return 0, fmt.Errorf("typedcolumn: string_list column %q row %d invalid offsets [%d,%d) values=%d", columnName, r, prev, end, valueCount)
		}
		if visible[r] {
			matched := false
			if allowedWords > 0 {
				for idx := prev; idx < end; idx++ {
					code := binary.LittleEndian.Uint32(valuesRaw[idx*4 : idx*4+4])
					if code >= cardinality {
						return 0, fmt.Errorf("typedcolumn: string_list column %q row %d code=%d outside cardinality=%d", columnName, r, code, cardinality)
					}
					word := int(code >> 6)
					if word < allowedWords && (allowedBits[word]&(uint64(1)<<(code&63))) != 0 {
						matched = true
						break
					}
				}
			}
			if matched {
				kept++
			} else {
				visible[r] = false
			}
		}
		prev = end
	}
	return kept, nil
}
