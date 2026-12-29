package typedcolumn

import (
	"errors"
	"fmt"
	"math"
	"math/bits"

	"treedb.dev/internal/colsimd"
)

// Uint32CodeSelectionScratch owns caller/session-scoped temporary storage for
// low-cardinality dictionary-code predicate selections. Returned selections may
// alias this scratch until the next use.
type Uint32CodeSelectionScratch struct {
	Rows   []int
	Ranges []RowRange
	Bitmap []uint64
	Bits   []uint64
}

// CountUint32Code counts rows in selection whose low-cardinality uint32 code
// equals code. It scans encoded codes directly and does not decode dictionary
// strings.
func (r *GranuleReader) CountUint32Code(g EncodedGranule, selection RowSelection, code uint32) (int, error) {
	if err := validateUint32CodeSelectionRows(g, selection); err != nil {
		return 0, err
	}
	if selection.IsEmpty() {
		return 0, nil
	}
	if g.Encoding == EncodingUint32PFOR {
		codes, cardinality, err := r.decodeUint32PFORCodes(g)
		if err != nil {
			return 0, err
		}
		if code >= cardinality {
			return 0, nil
		}
		return countUint32SliceCodeSelection(codes, cardinality, selection, code)
	}
	header, err := r.uint32CodesHeader(g)
	if err != nil {
		return 0, err
	}
	if code >= header.cardinality {
		return 0, nil
	}
	return countUint32CodeSelection(header, selection, code)
}

// CountUint32CodesIn counts rows in selection whose low-cardinality uint32 code
// is present in codes. Out-of-cardinality query codes are ignored.
func (r *GranuleReader) CountUint32CodesIn(g EncodedGranule, selection RowSelection, codes []uint32, scratch *Uint32CodeSelectionScratch) (int, error) {
	if err := validateUint32CodeSelectionRows(g, selection); err != nil {
		return 0, err
	}
	if selection.IsEmpty() || len(codes) == 0 {
		return 0, nil
	}
	if scratch == nil {
		scratch = &Uint32CodeSelectionScratch{}
	}
	if g.Encoding == EncodingUint32PFOR {
		raw, err := r.decompressPayload(g)
		if err != nil {
			return 0, err
		}
		cardinality, err := parseUint32PFORHeaderCardinality(raw, g.Rows)
		if err != nil {
			return 0, err
		}
		// Build the query bitset before decoding into r.codes so a caller-supplied
		// codes slice aliasing r.codes (e.g. from DecodeUint32Codes) is preserved.
		bits, any := prepareUint32CodeSet(codes, cardinality, scratch)
		decoded, decodedCard, err := DecodeUint32PFORInto(r.codes[:0], raw, g.Rows)
		if err != nil {
			return 0, err
		}
		r.codes = decoded
		if !any {
			return 0, nil
		}
		return countUint32SliceCodeSetSelection(decoded, decodedCard, selection, bits)
	}
	header, err := r.uint32CodesHeader(g)
	if err != nil {
		return 0, err
	}
	bits, any := prepareUint32CodeSet(codes, header.cardinality, scratch)
	if !any {
		return 0, nil
	}
	return countUint32CodeSetSelection(header, selection, bits)
}

// SelectUint32Code returns the subset of selection whose low-cardinality uint32
// code equals code. The returned selection may alias scratch when scratch is
// non-nil.
func (r *GranuleReader) SelectUint32Code(g EncodedGranule, selection RowSelection, code uint32, scratch *Uint32CodeSelectionScratch) (RowSelection, error) {
	if err := validateUint32CodeSelectionRows(g, selection); err != nil {
		return RowSelection{}, err
	}
	if selection.IsEmpty() {
		return NewEmptyRowSelection(g.Rows)
	}
	if scratch == nil {
		scratch = &Uint32CodeSelectionScratch{}
	}
	if g.Encoding == EncodingUint32PFOR {
		codes, cardinality, err := r.decodeUint32PFORCodes(g)
		if err != nil {
			return RowSelection{}, err
		}
		if code >= cardinality {
			return NewEmptyRowSelection(g.Rows)
		}
		return selectUint32SliceCodeSelection(codes, cardinality, g.Rows, selection, code, scratch)
	}
	header, err := r.uint32CodesHeader(g)
	if err != nil {
		return RowSelection{}, err
	}
	if code >= header.cardinality {
		return NewEmptyRowSelection(g.Rows)
	}
	return selectUint32CodeSelection(header, g.Rows, selection, code, scratch)
}

// SelectUint32CodesIn returns the subset of selection whose low-cardinality
// uint32 code is present in codes. The returned selection may alias scratch when
// scratch is non-nil. Out-of-cardinality query codes are ignored.
func (r *GranuleReader) SelectUint32CodesIn(g EncodedGranule, selection RowSelection, codes []uint32, scratch *Uint32CodeSelectionScratch) (RowSelection, error) {
	if err := validateUint32CodeSelectionRows(g, selection); err != nil {
		return RowSelection{}, err
	}
	if selection.IsEmpty() || len(codes) == 0 {
		return NewEmptyRowSelection(g.Rows)
	}
	if scratch == nil {
		scratch = &Uint32CodeSelectionScratch{}
	}
	if g.Encoding == EncodingUint32PFOR {
		raw, err := r.decompressPayload(g)
		if err != nil {
			return RowSelection{}, err
		}
		cardinality, err := parseUint32PFORHeaderCardinality(raw, g.Rows)
		if err != nil {
			return RowSelection{}, err
		}
		// Build the query bitset before decoding into r.codes so a caller-supplied
		// codes slice aliasing r.codes (e.g. from DecodeUint32Codes) is preserved.
		bits, any := prepareUint32CodeSet(codes, cardinality, scratch)
		decoded, decodedCard, err := DecodeUint32PFORInto(r.codes[:0], raw, g.Rows)
		if err != nil {
			return RowSelection{}, err
		}
		r.codes = decoded
		if !any {
			return NewEmptyRowSelection(g.Rows)
		}
		return selectUint32SliceCodeSetSelection(decoded, decodedCard, g.Rows, selection, bits, scratch)
	}
	header, err := r.uint32CodesHeader(g)
	if err != nil {
		return RowSelection{}, err
	}
	bits, any := prepareUint32CodeSet(codes, header.cardinality, scratch)
	if !any {
		return NewEmptyRowSelection(g.Rows)
	}
	return selectUint32CodeSetSelection(header, g.Rows, selection, bits, scratch)
}

// CountUint32CodeRange counts rows in selection whose low-cardinality uint32
// code satisfies lowCode <= code <= highCode. It scans encoded codes directly
// and does not decode dictionary strings.
func (r *GranuleReader) CountUint32CodeRange(g EncodedGranule, selection RowSelection, lowCode, highCode uint32) (int, error) {
	if err := validateUint32CodeSelectionRows(g, selection); err != nil {
		return 0, err
	}
	if selection.IsEmpty() {
		return 0, nil
	}
	if g.Encoding == EncodingUint32PFOR {
		codes, cardinality, err := r.decodeUint32PFORCodes(g)
		if err != nil {
			return 0, err
		}
		if lowCode > highCode || lowCode >= cardinality {
			return 0, nil
		}
		if highCode >= cardinality {
			highCode = cardinality - 1
		}
		return countUint32SliceCodeRangeSelection(codes, cardinality, selection, lowCode, highCode)
	}
	header, err := r.uint32CodesHeader(g)
	if err != nil {
		return 0, err
	}
	if lowCode > highCode || lowCode >= header.cardinality {
		return 0, nil
	}
	if highCode >= header.cardinality {
		highCode = header.cardinality - 1
	}
	return countUint32CodeRangeSelection(header, selection, lowCode, highCode)
}

// SelectUint32CodeRange returns the subset of selection whose low-cardinality
// uint32 code satisfies lowCode <= code <= highCode. The returned selection
// may alias scratch when scratch is non-nil.
func (r *GranuleReader) SelectUint32CodeRange(g EncodedGranule, selection RowSelection, lowCode, highCode uint32, scratch *Uint32CodeSelectionScratch) (RowSelection, error) {
	if err := validateUint32CodeSelectionRows(g, selection); err != nil {
		return RowSelection{}, err
	}
	if selection.IsEmpty() {
		return NewEmptyRowSelection(g.Rows)
	}
	if scratch == nil {
		scratch = &Uint32CodeSelectionScratch{}
	}
	if g.Encoding == EncodingUint32PFOR {
		codes, cardinality, err := r.decodeUint32PFORCodes(g)
		if err != nil {
			return RowSelection{}, err
		}
		if lowCode > highCode || lowCode >= cardinality {
			return NewEmptyRowSelection(g.Rows)
		}
		if highCode >= cardinality {
			highCode = cardinality - 1
		}
		return selectUint32SliceCodeRangeSelection(codes, cardinality, g.Rows, selection, lowCode, highCode, scratch)
	}
	header, err := r.uint32CodesHeader(g)
	if err != nil {
		return RowSelection{}, err
	}
	if lowCode > highCode || lowCode >= header.cardinality {
		return NewEmptyRowSelection(g.Rows)
	}
	if highCode >= header.cardinality {
		highCode = header.cardinality - 1
	}
	return selectUint32CodeRangeSelection(header, g.Rows, selection, lowCode, highCode, scratch)
}

func isUint32CodeEncoding(enc Encoding) bool {
	return enc == EncodingLowCardinalityUint32 || enc == EncodingUint32PFOR
}

func (r *GranuleReader) uint32CodesHeader(g EncodedGranule) (uint32CodesHeader, error) {
	if g.Encoding != EncodingLowCardinalityUint32 {
		return uint32CodesHeader{}, fmt.Errorf("typedcolumn: code predicate got encoding %d", g.Encoding)
	}
	raw, err := r.decompressPayload(g)
	if err != nil {
		return uint32CodesHeader{}, err
	}
	return parseUint32CodesHeader(raw, g.Rows)
}

func validateUint32CodeSelectionRows(g EncodedGranule, selection RowSelection) error {
	if !isUint32CodeEncoding(g.Encoding) {
		return fmt.Errorf("typedcolumn: code predicate got encoding %d", g.Encoding)
	}
	if err := validateGranuleDecodeRows(g.Rows); err != nil {
		return err
	}
	if selection.Rows() != g.Rows {
		return fmt.Errorf("typedcolumn: code selection rows=%d want %d", selection.Rows(), g.Rows)
	}
	return nil
}

func countUint32CodeSelection(header uint32CodesHeader, selection RowSelection, code uint32) (int, error) {
	countRange := func(start, end int) (int, error) {
		n := end - start
		if n <= 0 {
			return 0, nil
		}
		if header.width == 1 && header.cardinality >= 256 {
			if code > math.MaxUint8 {
				return 0, nil
			}
			return colsimd.CountEqUint8(header.data[start:end], uint8(code)), nil
		}
		if header.width == 2 && header.cardinality >= 65536 {
			if code > math.MaxUint16 {
				return 0, nil
			}
			return colsimd.CountEqUint16(header.data[start*2:end*2], uint16(code)), nil
		}
		w := int(header.width)
		count, maxCode := countEqUintValidated(header.data[start*w:end*w], header.width, n, code)
		if maxCode >= header.cardinality {
			return 0, firstInvalidUint32CodeError(header, start, end)
		}
		return count, nil
	}
	switch selection.Kind() {
	case RowSelectionEmpty:
		return 0, nil
	case RowSelectionAll:
		return countRange(0, selection.Rows())
	case RowSelectionRange:
		start, end, _ := selection.SingleRange()
		return countRange(start, end)
	case RowSelectionRanges:
		count := 0
		for _, r := range selection.Ranges() {
			n, err := countRange(r.Start, r.End)
			if err != nil {
				return 0, err
			}
			count += n
		}
		return count, nil
	case RowSelectionBitmap:
		count := 0
		for wordIndex, word := range selection.BitmapWords() {
			for word != 0 {
				bit := bits.TrailingZeros64(word)
				row := wordIndex*64 + bit
				if row >= selection.Rows() {
					break
				}
				got, err := readValidUint32Code(header, row)
				if err != nil {
					return 0, err
				}
				if got == code {
					count++
				}
				word &^= uint64(1) << uint(bit)
			}
		}
		return count, nil
	case RowSelectionSparse:
		count := 0
		for _, row := range selection.SparseRows() {
			got, err := readValidUint32Code(header, row)
			if err != nil {
				return 0, err
			}
			if got == code {
				count++
			}
		}
		return count, nil
	default:
		return 0, fmt.Errorf("typedcolumn: unsupported code row selection shape %s", selection.Shape().Kind)
	}
}

func countUint32CodeSetSelection(header uint32CodesHeader, selection RowSelection, codeBits []uint64) (int, error) {
	countRange := func(start, end int) (int, error) {
		count := 0
		for row := start; row < end; row++ {
			got, err := readValidUint32Code(header, row)
			if err != nil {
				return 0, err
			}
			if uint32CodeSetContains(codeBits, got) {
				count++
			}
		}
		return count, nil
	}
	switch selection.Kind() {
	case RowSelectionEmpty:
		return 0, nil
	case RowSelectionAll:
		return countRange(0, selection.Rows())
	case RowSelectionRange:
		start, end, _ := selection.SingleRange()
		return countRange(start, end)
	case RowSelectionRanges:
		count := 0
		for _, r := range selection.Ranges() {
			n, err := countRange(r.Start, r.End)
			if err != nil {
				return 0, err
			}
			count += n
		}
		return count, nil
	case RowSelectionBitmap:
		count := 0
		for wordIndex, word := range selection.BitmapWords() {
			for word != 0 {
				bit := bits.TrailingZeros64(word)
				row := wordIndex*64 + bit
				if row >= selection.Rows() {
					break
				}
				got, err := readValidUint32Code(header, row)
				if err != nil {
					return 0, err
				}
				if uint32CodeSetContains(codeBits, got) {
					count++
				}
				word &^= uint64(1) << uint(bit)
			}
		}
		return count, nil
	case RowSelectionSparse:
		count := 0
		for _, row := range selection.SparseRows() {
			got, err := readValidUint32Code(header, row)
			if err != nil {
				return 0, err
			}
			if uint32CodeSetContains(codeBits, got) {
				count++
			}
		}
		return count, nil
	default:
		return 0, fmt.Errorf("typedcolumn: unsupported code row selection shape %s", selection.Shape().Kind)
	}
}

func selectUint32CodeSelection(header uint32CodesHeader, rows int, selection RowSelection, code uint32, scratch *Uint32CodeSelectionScratch) (RowSelection, error) {
	switch selection.Kind() {
	case RowSelectionEmpty:
		return NewEmptyRowSelection(rows)
	case RowSelectionSparse:
		scratch.Rows = scratch.Rows[:0]
		for _, row := range selection.SparseRows() {
			got, err := readValidUint32Code(header, row)
			if err != nil {
				return RowSelection{}, err
			}
			if got == code {
				scratch.Rows = append(scratch.Rows, row)
			}
		}
		return uint32CodeRowsSelection(rows, scratch)
	default:
		words := rowSelectionBitmapWords(rows)
		if cap(scratch.Bitmap) < words {
			scratch.Bitmap = make([]uint64, words)
		} else {
			scratch.Bitmap = scratch.Bitmap[:words]
			clear(scratch.Bitmap)
		}
		switch selection.Kind() {
		case RowSelectionAll:
			if err := applyCodeRangeRows(header, code, scratch.Bitmap, 0, rows); err != nil {
				return RowSelection{}, err
			}
		case RowSelectionRange:
			start, end, _ := selection.SingleRange()
			if err := applyCodeRangeRows(header, code, scratch.Bitmap, start, end); err != nil {
				return RowSelection{}, err
			}
		case RowSelectionRanges:
			for _, r := range selection.Ranges() {
				if err := applyCodeRangeRows(header, code, scratch.Bitmap, r.Start, r.End); err != nil {
					return RowSelection{}, err
				}
			}
		case RowSelectionBitmap:
			if err := applyCodeBitmapRows(header, code, rows, selection.BitmapWords(), scratch.Bitmap); err != nil {
				return RowSelection{}, err
			}
		default:
			return RowSelection{}, fmt.Errorf("typedcolumn: unsupported code row selection shape %s", selection.Shape().Kind)
		}
		return NewBitmapRowSelectionNoCopy(rows, scratch.Bitmap)
	}
}

func selectUint32CodeSetSelection(header uint32CodesHeader, rows int, selection RowSelection, codeBits []uint64, scratch *Uint32CodeSelectionScratch) (RowSelection, error) {
	switch selection.Kind() {
	case RowSelectionEmpty:
		return NewEmptyRowSelection(rows)
	case RowSelectionSparse:
		scratch.Rows = scratch.Rows[:0]
		for _, row := range selection.SparseRows() {
			got, err := readValidUint32Code(header, row)
			if err != nil {
				return RowSelection{}, err
			}
			if uint32CodeSetContains(codeBits, got) {
				scratch.Rows = append(scratch.Rows, row)
			}
		}
		return uint32CodeRowsSelection(rows, scratch)
	default:
		words := rowSelectionBitmapWords(rows)
		if cap(scratch.Bitmap) < words {
			scratch.Bitmap = make([]uint64, words)
		} else {
			scratch.Bitmap = scratch.Bitmap[:words]
			clear(scratch.Bitmap)
		}
		switch selection.Kind() {
		case RowSelectionAll:
			if err := applyCodeSetRangeRows(header, codeBits, scratch.Bitmap, 0, rows); err != nil {
				return RowSelection{}, err
			}
		case RowSelectionRange:
			start, end, _ := selection.SingleRange()
			if err := applyCodeSetRangeRows(header, codeBits, scratch.Bitmap, start, end); err != nil {
				return RowSelection{}, err
			}
		case RowSelectionRanges:
			for _, r := range selection.Ranges() {
				if err := applyCodeSetRangeRows(header, codeBits, scratch.Bitmap, r.Start, r.End); err != nil {
					return RowSelection{}, err
				}
			}
		case RowSelectionBitmap:
			if err := applyCodeSetBitmapRows(header, codeBits, rows, selection.BitmapWords(), scratch.Bitmap); err != nil {
				return RowSelection{}, err
			}
		default:
			return RowSelection{}, fmt.Errorf("typedcolumn: unsupported code row selection shape %s", selection.Shape().Kind)
		}
		return NewBitmapRowSelectionNoCopy(rows, scratch.Bitmap)
	}
}

func applyCodeRangeRows(header uint32CodesHeader, code uint32, out []uint64, start int, end int) error {
	n := end - start
	if n <= 0 {
		return nil
	}
	if start == 0 {
		if header.width == 1 && header.cardinality >= 256 {
			if code > math.MaxUint8 {
				return nil
			}
			colsimd.FilterEqUint8Mask(header.data[:end], uint8(code), out)
			return nil
		}
		if header.width == 2 && header.cardinality >= 65536 {
			if code > math.MaxUint16 {
				return nil
			}
			colsimd.FilterEqUint16Mask(header.data[:end*2], uint16(code), out)
			return nil
		}
		w := int(header.width)
		_, maxCode := filterEqUintMaskValidated(header.data[:end*w], header.width, end, code, out)
		if maxCode >= header.cardinality {
			return firstInvalidUint32CodeError(header, 0, end)
		}
		return nil
	}
	for row := start; row < end; row++ {
		got, err := readValidUint32Code(header, row)
		if err != nil {
			return err
		}
		if got == code {
			out[row/64] |= uint64(1) << uint(row%64)
		}
	}
	return nil
}

func firstInvalidUint32CodeError(header uint32CodesHeader, start, end int) error {
	for row := start; row < end; row++ {
		if _, err := readValidUint32Code(header, row); err != nil {
			return err
		}
	}
	return fmt.Errorf("typedcolumn: code outside cardinality %d", header.cardinality)
}

func applyCodeBitmapRows(header uint32CodesHeader, code uint32, rows int, selectedWords []uint64, out []uint64) error {
	for wordIndex, word := range selectedWords {
		for word != 0 {
			bit := bits.TrailingZeros64(word)
			row := wordIndex*64 + bit
			if row >= rows {
				break
			}
			got, err := readValidUint32Code(header, row)
			if err != nil {
				return err
			}
			if got == code {
				out[wordIndex] |= uint64(1) << uint(bit)
			}
			word &^= uint64(1) << uint(bit)
		}
	}
	return nil
}

func applyCodeSetRangeRows(header uint32CodesHeader, codeBits []uint64, out []uint64, start int, end int) error {
	for row := start; row < end; row++ {
		got, err := readValidUint32Code(header, row)
		if err != nil {
			return err
		}
		if uint32CodeSetContains(codeBits, got) {
			out[row/64] |= uint64(1) << uint(row%64)
		}
	}
	return nil
}

func applyCodeSetBitmapRows(header uint32CodesHeader, codeBits []uint64, rows int, selectedWords []uint64, out []uint64) error {
	for wordIndex, word := range selectedWords {
		for word != 0 {
			bit := bits.TrailingZeros64(word)
			row := wordIndex*64 + bit
			if row >= rows {
				break
			}
			got, err := readValidUint32Code(header, row)
			if err != nil {
				return err
			}
			if uint32CodeSetContains(codeBits, got) {
				out[wordIndex] |= uint64(1) << uint(bit)
			}
			word &^= uint64(1) << uint(bit)
		}
	}
	return nil
}

func readValidUint32Code(header uint32CodesHeader, row int) (uint32, error) {
	code := readUint32Code(header.data, header.width, row)
	if code >= header.cardinality {
		return 0, fmt.Errorf("typedcolumn: code %d outside cardinality %d", code, header.cardinality)
	}
	return code, nil
}

const uint32CodeSelectionRangeLimit = 8

func uint32CodeRowsSelection(rows int, scratch *Uint32CodeSelectionScratch) (RowSelection, error) {
	selected := scratch.Rows
	if len(selected) == 0 {
		return NewEmptyRowSelection(rows)
	}
	if len(selected) == rows {
		return NewAllRowSelection(rows)
	}
	if isContiguousBoolRows(selected) {
		return NewRangeRowSelection(rows, selected[0], selected[len(selected)-1]+1)
	}
	scratch.Ranges = scratch.Ranges[:0]
	start, prev := selected[0], selected[0]
	for _, row := range selected[1:] {
		if row == prev+1 {
			prev = row
			continue
		}
		scratch.Ranges = append(scratch.Ranges, RowRange{Start: start, End: prev + 1})
		start, prev = row, row
	}
	scratch.Ranges = append(scratch.Ranges, RowRange{Start: start, End: prev + 1})
	if len(scratch.Ranges) <= uint32CodeSelectionRangeLimit {
		return NewRangesRowSelectionNoCopy(rows, scratch.Ranges)
	}
	if len(selected) >= 64 && len(selected)*4 >= rows*3 {
		words := rowSelectionBitmapWords(rows)
		if cap(scratch.Bitmap) < words {
			scratch.Bitmap = make([]uint64, words)
		} else {
			scratch.Bitmap = scratch.Bitmap[:words]
			clear(scratch.Bitmap)
		}
		for _, row := range selected {
			scratch.Bitmap[row/64] |= uint64(1) << uint(row%64)
		}
		return NewBitmapRowSelectionNoCopy(rows, scratch.Bitmap)
	}
	return NewSparseRowSelectionNoCopy(rows, selected)
}

func prepareUint32CodeSet(codes []uint32, cardinality uint32, scratch *Uint32CodeSelectionScratch) ([]uint64, bool) {
	if cardinality == 0 {
		return nil, false
	}
	words := (int(cardinality) + 63) / 64
	if cap(scratch.Bits) < words {
		scratch.Bits = make([]uint64, words)
	} else {
		scratch.Bits = scratch.Bits[:words]
		clear(scratch.Bits)
	}
	any := false
	for _, code := range codes {
		if code >= cardinality {
			continue
		}
		scratch.Bits[code/64] |= uint64(1) << uint(code%64)
		any = true
	}
	return scratch.Bits, any
}

func uint32CodeSetContains(codeBits []uint64, code uint32) bool {
	word := int(code / 64)
	return word < len(codeBits) && codeBits[word]&(uint64(1)<<uint(code%64)) != 0
}

func validateUint32CodeSelectedGranules(granules []EncodedGranule, selections []RowSelection) error {
	if len(granules) != len(selections) {
		return fmt.Errorf("typedcolumn: code granules=%d selections=%d", len(granules), len(selections))
	}
	if len(granules) == 0 {
		return errors.New("typedcolumn: empty code granules")
	}
	for i, g := range granules {
		if err := validateUint32CodeSelectionRows(g, selections[i]); err != nil {
			return fmt.Errorf("typedcolumn: code granule %d: %w", i, err)
		}
	}
	return nil
}

func countUint32SliceCodeSelection(codes []uint32, cardinality uint32, selection RowSelection, code uint32) (int, error) {
	countRange := func(start, end int) (int, error) {
		count := 0
		for row := start; row < end; row++ {
			got := codes[row]
			if got >= cardinality {
				return 0, fmt.Errorf("typedcolumn: code %d outside cardinality %d", got, cardinality)
			}
			if got == code {
				count++
			}
		}
		return count, nil
	}
	switch selection.Kind() {
	case RowSelectionEmpty:
		return 0, nil
	case RowSelectionAll:
		return countRange(0, selection.Rows())
	case RowSelectionRange:
		start, end, _ := selection.SingleRange()
		return countRange(start, end)
	case RowSelectionRanges:
		count := 0
		for _, r := range selection.Ranges() {
			n, err := countRange(r.Start, r.End)
			if err != nil {
				return 0, err
			}
			count += n
		}
		return count, nil
	case RowSelectionBitmap:
		count := 0
		for wordIndex, word := range selection.BitmapWords() {
			for word != 0 {
				bit := bits.TrailingZeros64(word)
				row := wordIndex*64 + bit
				if row >= selection.Rows() {
					break
				}
				got := codes[row]
				if got >= cardinality {
					return 0, fmt.Errorf("typedcolumn: code %d outside cardinality %d", got, cardinality)
				}
				if got == code {
					count++
				}
				word &^= uint64(1) << uint(bit)
			}
		}
		return count, nil
	case RowSelectionSparse:
		count := 0
		for _, row := range selection.SparseRows() {
			got := codes[row]
			if got >= cardinality {
				return 0, fmt.Errorf("typedcolumn: code %d outside cardinality %d", got, cardinality)
			}
			if got == code {
				count++
			}
		}
		return count, nil
	default:
		return 0, fmt.Errorf("typedcolumn: unsupported code row selection shape %s", selection.Shape().Kind)
	}
}

func countUint32SliceCodeSetSelection(codes []uint32, cardinality uint32, selection RowSelection, codeBits []uint64) (int, error) {
	countRange := func(start, end int) (int, error) {
		count := 0
		for row := start; row < end; row++ {
			got := codes[row]
			if got >= cardinality {
				return 0, fmt.Errorf("typedcolumn: code %d outside cardinality %d", got, cardinality)
			}
			if uint32CodeSetContains(codeBits, got) {
				count++
			}
		}
		return count, nil
	}
	switch selection.Kind() {
	case RowSelectionEmpty:
		return 0, nil
	case RowSelectionAll:
		return countRange(0, selection.Rows())
	case RowSelectionRange:
		start, end, _ := selection.SingleRange()
		return countRange(start, end)
	case RowSelectionRanges:
		count := 0
		for _, r := range selection.Ranges() {
			n, err := countRange(r.Start, r.End)
			if err != nil {
				return 0, err
			}
			count += n
		}
		return count, nil
	case RowSelectionBitmap:
		count := 0
		for wordIndex, word := range selection.BitmapWords() {
			for word != 0 {
				bit := bits.TrailingZeros64(word)
				row := wordIndex*64 + bit
				if row >= selection.Rows() {
					break
				}
				got := codes[row]
				if got >= cardinality {
					return 0, fmt.Errorf("typedcolumn: code %d outside cardinality %d", got, cardinality)
				}
				if uint32CodeSetContains(codeBits, got) {
					count++
				}
				word &^= uint64(1) << uint(bit)
			}
		}
		return count, nil
	case RowSelectionSparse:
		count := 0
		for _, row := range selection.SparseRows() {
			got := codes[row]
			if got >= cardinality {
				return 0, fmt.Errorf("typedcolumn: code %d outside cardinality %d", got, cardinality)
			}
			if uint32CodeSetContains(codeBits, got) {
				count++
			}
		}
		return count, nil
	default:
		return 0, fmt.Errorf("typedcolumn: unsupported code row selection shape %s", selection.Shape().Kind)
	}
}

func selectUint32SliceCodeSelection(codes []uint32, cardinality uint32, rows int, selection RowSelection, code uint32, scratch *Uint32CodeSelectionScratch) (RowSelection, error) {
	switch selection.Kind() {
	case RowSelectionEmpty:
		return NewEmptyRowSelection(rows)
	case RowSelectionSparse:
		scratch.Rows = scratch.Rows[:0]
		for _, row := range selection.SparseRows() {
			got := codes[row]
			if got >= cardinality {
				return RowSelection{}, fmt.Errorf("typedcolumn: code %d outside cardinality %d", got, cardinality)
			}
			if got == code {
				scratch.Rows = append(scratch.Rows, row)
			}
		}
		return uint32CodeRowsSelection(rows, scratch)
	default:
		words := rowSelectionBitmapWords(rows)
		if cap(scratch.Bitmap) < words {
			scratch.Bitmap = make([]uint64, words)
		} else {
			scratch.Bitmap = scratch.Bitmap[:words]
			clear(scratch.Bitmap)
		}
		applyRange := func(start, end int) error {
			for row := start; row < end; row++ {
				got := codes[row]
				if got >= cardinality {
					return fmt.Errorf("typedcolumn: code %d outside cardinality %d", got, cardinality)
				}
				if got == code {
					scratch.Bitmap[row/64] |= uint64(1) << uint(row%64)
				}
			}
			return nil
		}
		switch selection.Kind() {
		case RowSelectionAll:
			if err := applyRange(0, rows); err != nil {
				return RowSelection{}, err
			}
		case RowSelectionRange:
			start, end, _ := selection.SingleRange()
			if err := applyRange(start, end); err != nil {
				return RowSelection{}, err
			}
		case RowSelectionRanges:
			for _, r := range selection.Ranges() {
				if err := applyRange(r.Start, r.End); err != nil {
					return RowSelection{}, err
				}
			}
		case RowSelectionBitmap:
			for wordIndex, word := range selection.BitmapWords() {
				for word != 0 {
					bit := bits.TrailingZeros64(word)
					row := wordIndex*64 + bit
					if row >= rows {
						break
					}
					got := codes[row]
					if got >= cardinality {
						return RowSelection{}, fmt.Errorf("typedcolumn: code %d outside cardinality %d", got, cardinality)
					}
					if got == code {
						scratch.Bitmap[wordIndex] |= uint64(1) << uint(bit)
					}
					word &^= uint64(1) << uint(bit)
				}
			}
		default:
			return RowSelection{}, fmt.Errorf("typedcolumn: unsupported code row selection shape %s", selection.Shape().Kind)
		}
		return NewBitmapRowSelectionNoCopy(rows, scratch.Bitmap)
	}
}

func selectUint32SliceCodeSetSelection(codes []uint32, cardinality uint32, rows int, selection RowSelection, codeBits []uint64, scratch *Uint32CodeSelectionScratch) (RowSelection, error) {
	switch selection.Kind() {
	case RowSelectionEmpty:
		return NewEmptyRowSelection(rows)
	case RowSelectionSparse:
		scratch.Rows = scratch.Rows[:0]
		for _, row := range selection.SparseRows() {
			got := codes[row]
			if got >= cardinality {
				return RowSelection{}, fmt.Errorf("typedcolumn: code %d outside cardinality %d", got, cardinality)
			}
			if uint32CodeSetContains(codeBits, got) {
				scratch.Rows = append(scratch.Rows, row)
			}
		}
		return uint32CodeRowsSelection(rows, scratch)
	default:
		words := rowSelectionBitmapWords(rows)
		if cap(scratch.Bitmap) < words {
			scratch.Bitmap = make([]uint64, words)
		} else {
			scratch.Bitmap = scratch.Bitmap[:words]
			clear(scratch.Bitmap)
		}
		applyRange := func(start, end int) error {
			for row := start; row < end; row++ {
				got := codes[row]
				if got >= cardinality {
					return fmt.Errorf("typedcolumn: code %d outside cardinality %d", got, cardinality)
				}
				if uint32CodeSetContains(codeBits, got) {
					scratch.Bitmap[row/64] |= uint64(1) << uint(row%64)
				}
			}
			return nil
		}
		switch selection.Kind() {
		case RowSelectionAll:
			if err := applyRange(0, rows); err != nil {
				return RowSelection{}, err
			}
		case RowSelectionRange:
			start, end, _ := selection.SingleRange()
			if err := applyRange(start, end); err != nil {
				return RowSelection{}, err
			}
		case RowSelectionRanges:
			for _, r := range selection.Ranges() {
				if err := applyRange(r.Start, r.End); err != nil {
					return RowSelection{}, err
				}
			}
		case RowSelectionBitmap:
			for wordIndex, word := range selection.BitmapWords() {
				for word != 0 {
					bit := bits.TrailingZeros64(word)
					row := wordIndex*64 + bit
					if row >= rows {
						break
					}
					got := codes[row]
					if got >= cardinality {
						return RowSelection{}, fmt.Errorf("typedcolumn: code %d outside cardinality %d", got, cardinality)
					}
					if uint32CodeSetContains(codeBits, got) {
						scratch.Bitmap[wordIndex] |= uint64(1) << uint(bit)
					}
					word &^= uint64(1) << uint(bit)
				}
			}
		default:
			return RowSelection{}, fmt.Errorf("typedcolumn: unsupported code row selection shape %s", selection.Shape().Kind)
		}
		return NewBitmapRowSelectionNoCopy(rows, scratch.Bitmap)
	}
}

const (
	codeRangeChunkWords = 128
	codeRangeChunkRows  = codeRangeChunkWords * 64
)

func countUint32CodeRangeSelection(header uint32CodesHeader, selection RowSelection, lowCode, highCode uint32) (int, error) {
	switch selection.Kind() {
	case RowSelectionEmpty:
		return 0, nil
	case RowSelectionAll:
		return countUint32CodeRangeSpan(header, 0, selection.Rows(), lowCode, highCode)
	case RowSelectionRange:
		start, end, _ := selection.SingleRange()
		return countUint32CodeRangeSpan(header, start, end, lowCode, highCode)
	case RowSelectionRanges:
		count := 0
		for _, r := range selection.Ranges() {
			n, err := countUint32CodeRangeSpan(header, r.Start, r.End, lowCode, highCode)
			if err != nil {
				return 0, err
			}
			count += n
		}
		return count, nil
	case RowSelectionBitmap:
		return countUint32CodeRangeBitmap(header, selection.Rows(), selection.BitmapWords(), lowCode, highCode)
	case RowSelectionSparse:
		count := 0
		for _, row := range selection.SparseRows() {
			got, err := readValidUint32Code(header, row)
			if err != nil {
				return 0, err
			}
			if got >= lowCode && got <= highCode {
				count++
			}
		}
		return count, nil
	default:
		return 0, fmt.Errorf("typedcolumn: unsupported code row selection shape %s", selection.Shape().Kind)
	}
}

func countUint32CodeRangeSpan(header uint32CodesHeader, start, end int, lowCode, highCode uint32) (int, error) {
	if end <= start {
		return 0, nil
	}
	if header.width == 1 {
		if lowCode > math.MaxUint8 {
			return 0, nil
		}
		hi := highCode
		if hi > math.MaxUint8 {
			hi = math.MaxUint8
		}
		needBounds := header.cardinality < 256
		var mask [codeRangeChunkWords]uint64
		count := 0
		for pos := start; pos < end; pos += codeRangeChunkRows {
			chunkEnd := pos + codeRangeChunkRows
			if chunkEnd > end {
				chunkEnd = end
			}
			chunk := header.data[pos:chunkEnd]
			if needBounds {
				if FilterUint8RangeMask(chunk, uint8(header.cardinality), 0xFF, mask[:]) != 0 {
					return 0, firstInvalidUint32CodeError(header, pos, chunkEnd)
				}
			}
			count += FilterUint8RangeMask(chunk, uint8(lowCode), uint8(hi), mask[:])
		}
		return count, nil
	}
	if header.width == 2 {
		if lowCode > math.MaxUint16 {
			return 0, nil
		}
		hi := highCode
		if hi > math.MaxUint16 {
			hi = math.MaxUint16
		}
		needBounds := header.cardinality < 65536
		var mask [codeRangeChunkWords]uint64
		count := 0
		for pos := start; pos < end; pos += codeRangeChunkRows {
			chunkEnd := pos + codeRangeChunkRows
			if chunkEnd > end {
				chunkEnd = end
			}
			chunkN := chunkEnd - pos
			chunk := header.data[pos*2 : chunkEnd*2]
			if needBounds {
				if FilterUint16RangeMask(chunk, chunkN, uint16(header.cardinality), 0xFFFF, mask[:]) != 0 {
					return 0, firstInvalidUint32CodeError(header, pos, chunkEnd)
				}
			}
			count += FilterUint16RangeMask(chunk, chunkN, uint16(lowCode), uint16(hi), mask[:])
		}
		return count, nil
	}
	count := 0
	for row := start; row < end; row++ {
		got, err := readValidUint32Code(header, row)
		if err != nil {
			return 0, err
		}
		if got >= lowCode && got <= highCode {
			count++
		}
	}
	return count, nil
}

func countUint32CodeRangeBitmap(header uint32CodesHeader, rows int, selWords []uint64, lowCode, highCode uint32) (int, error) {
	if header.width == 1 {
		if lowCode > math.MaxUint8 {
			return 0, nil
		}
		hi := highCode
		if hi > math.MaxUint8 {
			hi = math.MaxUint8
		}
		needBounds := header.cardinality < 256
		var mask [codeRangeChunkWords]uint64
		count := 0
		for baseRow := 0; baseRow < rows; baseRow += codeRangeChunkRows {
			chunkEnd := baseRow + codeRangeChunkRows
			if chunkEnd > rows {
				chunkEnd = rows
			}
			chunk := header.data[baseRow:chunkEnd]
			baseWord := baseRow >> 6
			chunkWords := (chunkEnd - baseRow + 63) >> 6
			selChunk := selWords[baseWord : baseWord+chunkWords]
			if needBounds {
				if FilterUint8RangeMask(chunk, uint8(header.cardinality), 0xFF, mask[:chunkWords]) != 0 {
					for w := 0; w < chunkWords; w++ {
						if bad := mask[w] & selChunk[w]; bad != 0 {
							row := baseRow + w*64 + bits.TrailingZeros64(bad)
							_, err := readValidUint32Code(header, row)
							return 0, err
						}
					}
				}
			}
			if FilterUint8RangeMask(chunk, uint8(lowCode), uint8(hi), mask[:chunkWords]) != 0 {
				for w := 0; w < chunkWords; w++ {
					count += bits.OnesCount64(mask[w] & selChunk[w])
				}
			}
		}
		return count, nil
	}
	if header.width == 2 {
		if lowCode > math.MaxUint16 {
			return 0, nil
		}
		hi := highCode
		if hi > math.MaxUint16 {
			hi = math.MaxUint16
		}
		needBounds := header.cardinality < 65536
		var mask [codeRangeChunkWords]uint64
		count := 0
		for baseRow := 0; baseRow < rows; baseRow += codeRangeChunkRows {
			chunkEnd := baseRow + codeRangeChunkRows
			if chunkEnd > rows {
				chunkEnd = rows
			}
			chunkN := chunkEnd - baseRow
			chunk := header.data[baseRow*2 : chunkEnd*2]
			baseWord := baseRow >> 6
			chunkWords := (chunkN + 63) >> 6
			selChunk := selWords[baseWord : baseWord+chunkWords]
			if needBounds {
				if FilterUint16RangeMask(chunk, chunkN, uint16(header.cardinality), 0xFFFF, mask[:chunkWords]) != 0 {
					for w := 0; w < chunkWords; w++ {
						if bad := mask[w] & selChunk[w]; bad != 0 {
							row := baseRow + w*64 + bits.TrailingZeros64(bad)
							_, err := readValidUint32Code(header, row)
							return 0, err
						}
					}
				}
			}
			if FilterUint16RangeMask(chunk, chunkN, uint16(lowCode), uint16(hi), mask[:chunkWords]) != 0 {
				for w := 0; w < chunkWords; w++ {
					count += bits.OnesCount64(mask[w] & selChunk[w])
				}
			}
		}
		return count, nil
	}
	count := 0
	for wordIndex, word := range selWords {
		for word != 0 {
			bit := bits.TrailingZeros64(word)
			row := wordIndex*64 + bit
			if row >= rows {
				break
			}
			got, err := readValidUint32Code(header, row)
			if err != nil {
				return 0, err
			}
			if got >= lowCode && got <= highCode {
				count++
			}
			word &^= uint64(1) << uint(bit)
		}
	}
	return count, nil
}

func selectUint32CodeRangeSelection(header uint32CodesHeader, rows int, selection RowSelection, lowCode, highCode uint32, scratch *Uint32CodeSelectionScratch) (RowSelection, error) {
	switch selection.Kind() {
	case RowSelectionEmpty:
		return NewEmptyRowSelection(rows)
	case RowSelectionSparse:
		scratch.Rows = scratch.Rows[:0]
		for _, row := range selection.SparseRows() {
			got, err := readValidUint32Code(header, row)
			if err != nil {
				return RowSelection{}, err
			}
			if got >= lowCode && got <= highCode {
				scratch.Rows = append(scratch.Rows, row)
			}
		}
		return uint32CodeRowsSelection(rows, scratch)
	default:
		words := rowSelectionBitmapWords(rows)
		if cap(scratch.Bitmap) < words {
			scratch.Bitmap = make([]uint64, words)
		} else {
			scratch.Bitmap = scratch.Bitmap[:words]
			clear(scratch.Bitmap)
		}
		switch selection.Kind() {
		case RowSelectionAll:
			if err := applyCodeRangeSpanRows(header, lowCode, highCode, scratch.Bitmap, 0, rows); err != nil {
				return RowSelection{}, err
			}
		case RowSelectionRange:
			start, end, _ := selection.SingleRange()
			if err := applyCodeRangeSpanRows(header, lowCode, highCode, scratch.Bitmap, start, end); err != nil {
				return RowSelection{}, err
			}
		case RowSelectionRanges:
			for _, r := range selection.Ranges() {
				if err := applyCodeRangeSpanRows(header, lowCode, highCode, scratch.Bitmap, r.Start, r.End); err != nil {
					return RowSelection{}, err
				}
			}
		case RowSelectionBitmap:
			if err := applyCodeRangeBitmapRows(header, lowCode, highCode, rows, selection.BitmapWords(), scratch.Bitmap); err != nil {
				return RowSelection{}, err
			}
		default:
			return RowSelection{}, fmt.Errorf("typedcolumn: unsupported code row selection shape %s", selection.Shape().Kind)
		}
		return NewBitmapRowSelectionNoCopy(rows, scratch.Bitmap)
	}
}

func applyCodeRangeSpanRows(header uint32CodesHeader, lowCode, highCode uint32, out []uint64, start, end int) error {
	if end <= start {
		return nil
	}
	if header.width == 1 {
		if lowCode > math.MaxUint8 {
			return nil
		}
		hi := highCode
		if hi > math.MaxUint8 {
			hi = math.MaxUint8
		}
		needBounds := header.cardinality < 256
		var tmp [codeRangeChunkWords]uint64
		aligned := (start & 63) == 0
		for pos := start; pos < end; pos += codeRangeChunkRows {
			chunkEnd := pos + codeRangeChunkRows
			if chunkEnd > end {
				chunkEnd = end
			}
			chunkN := chunkEnd - pos
			chunk := header.data[pos:chunkEnd]
			if needBounds {
				if FilterUint8RangeMask(chunk, uint8(header.cardinality), 0xFF, tmp[:]) != 0 {
					return firstInvalidUint32CodeError(header, pos, chunkEnd)
				}
			}
			if aligned {
				FilterUint8RangeMask(chunk, uint8(lowCode), uint8(hi), out[pos>>6:])
			} else if FilterUint8RangeMask(chunk, uint8(lowCode), uint8(hi), tmp[:]) != 0 {
				orShiftedMask(out, pos, tmp[:], chunkN)
			}
		}
		return nil
	}
	if header.width == 2 {
		if lowCode > math.MaxUint16 {
			return nil
		}
		hi := highCode
		if hi > math.MaxUint16 {
			hi = math.MaxUint16
		}
		needBounds := header.cardinality < 65536
		var tmp [codeRangeChunkWords]uint64
		aligned := (start & 63) == 0
		for pos := start; pos < end; pos += codeRangeChunkRows {
			chunkEnd := pos + codeRangeChunkRows
			if chunkEnd > end {
				chunkEnd = end
			}
			chunkN := chunkEnd - pos
			chunk := header.data[pos*2 : chunkEnd*2]
			if needBounds {
				if FilterUint16RangeMask(chunk, chunkN, uint16(header.cardinality), 0xFFFF, tmp[:]) != 0 {
					return firstInvalidUint32CodeError(header, pos, chunkEnd)
				}
			}
			if aligned {
				FilterUint16RangeMask(chunk, chunkN, uint16(lowCode), uint16(hi), out[pos>>6:])
			} else if FilterUint16RangeMask(chunk, chunkN, uint16(lowCode), uint16(hi), tmp[:]) != 0 {
				orShiftedMask(out, pos, tmp[:], chunkN)
			}
		}
		return nil
	}
	for row := start; row < end; row++ {
		got, err := readValidUint32Code(header, row)
		if err != nil {
			return err
		}
		if got >= lowCode && got <= highCode {
			out[row/64] |= uint64(1) << uint(row%64)
		}
	}
	return nil
}

func applyCodeRangeBitmapRows(header uint32CodesHeader, lowCode, highCode uint32, rows int, selWords []uint64, out []uint64) error {
	if header.width == 1 {
		if lowCode > math.MaxUint8 {
			return nil
		}
		hi := highCode
		if hi > math.MaxUint8 {
			hi = math.MaxUint8
		}
		needBounds := header.cardinality < 256
		var mask [codeRangeChunkWords]uint64
		for baseRow := 0; baseRow < rows; baseRow += codeRangeChunkRows {
			chunkEnd := baseRow + codeRangeChunkRows
			if chunkEnd > rows {
				chunkEnd = rows
			}
			chunk := header.data[baseRow:chunkEnd]
			baseWord := baseRow >> 6
			chunkWords := (chunkEnd - baseRow + 63) >> 6
			selChunk := selWords[baseWord : baseWord+chunkWords]
			if needBounds {
				if FilterUint8RangeMask(chunk, uint8(header.cardinality), 0xFF, mask[:chunkWords]) != 0 {
					for w := 0; w < chunkWords; w++ {
						if bad := mask[w] & selChunk[w]; bad != 0 {
							row := baseRow + w*64 + bits.TrailingZeros64(bad)
							_, err := readValidUint32Code(header, row)
							return err
						}
					}
				}
			}
			if FilterUint8RangeMask(chunk, uint8(lowCode), uint8(hi), mask[:chunkWords]) != 0 {
				outChunk := out[baseWord : baseWord+chunkWords]
				for w := 0; w < chunkWords; w++ {
					outChunk[w] = mask[w] & selChunk[w]
				}
			}
		}
		return nil
	}
	if header.width == 2 {
		if lowCode > math.MaxUint16 {
			return nil
		}
		hi := highCode
		if hi > math.MaxUint16 {
			hi = math.MaxUint16
		}
		needBounds := header.cardinality < 65536
		var mask [codeRangeChunkWords]uint64
		for baseRow := 0; baseRow < rows; baseRow += codeRangeChunkRows {
			chunkEnd := baseRow + codeRangeChunkRows
			if chunkEnd > rows {
				chunkEnd = rows
			}
			chunkN := chunkEnd - baseRow
			chunk := header.data[baseRow*2 : chunkEnd*2]
			baseWord := baseRow >> 6
			chunkWords := (chunkN + 63) >> 6
			selChunk := selWords[baseWord : baseWord+chunkWords]
			if needBounds {
				if FilterUint16RangeMask(chunk, chunkN, uint16(header.cardinality), 0xFFFF, mask[:chunkWords]) != 0 {
					for w := 0; w < chunkWords; w++ {
						if bad := mask[w] & selChunk[w]; bad != 0 {
							row := baseRow + w*64 + bits.TrailingZeros64(bad)
							_, err := readValidUint32Code(header, row)
							return err
						}
					}
				}
			}
			if FilterUint16RangeMask(chunk, chunkN, uint16(lowCode), uint16(hi), mask[:chunkWords]) != 0 {
				outChunk := out[baseWord : baseWord+chunkWords]
				for w := 0; w < chunkWords; w++ {
					outChunk[w] = mask[w] & selChunk[w]
				}
			}
		}
		return nil
	}
	for wordIndex, word := range selWords {
		for word != 0 {
			bit := bits.TrailingZeros64(word)
			row := wordIndex*64 + bit
			if row >= rows {
				break
			}
			got, err := readValidUint32Code(header, row)
			if err != nil {
				return err
			}
			if got >= lowCode && got <= highCode {
				out[wordIndex] |= uint64(1) << uint(bit)
			}
			word &^= uint64(1) << uint(bit)
		}
	}
	return nil
}

func orShiftedMask(out []uint64, startBit int, mask []uint64, nBits int) {
	if nBits <= 0 {
		return
	}
	words := (nBits + 63) >> 6
	dstWord := startBit >> 6
	shift := uint(startBit & 63)
	if shift == 0 {
		for i := 0; i < words; i++ {
			out[dstWord+i] |= mask[i]
		}
		return
	}
	invShift := 64 - shift
	for i := 0; i < words; i++ {
		w := mask[i]
		if w == 0 {
			continue
		}
		out[dstWord+i] |= w << shift
		if hi := w >> invShift; hi != 0 {
			out[dstWord+i+1] |= hi
		}
	}
}

func countUint32SliceCodeRangeSelection(codes []uint32, cardinality uint32, selection RowSelection, lowCode, highCode uint32) (int, error) {
	countRange := func(start, end int) (int, error) {
		count := 0
		for row := start; row < end; row++ {
			got := codes[row]
			if got >= cardinality {
				return 0, fmt.Errorf("typedcolumn: code %d outside cardinality %d", got, cardinality)
			}
			if got >= lowCode && got <= highCode {
				count++
			}
		}
		return count, nil
	}
	switch selection.Kind() {
	case RowSelectionEmpty:
		return 0, nil
	case RowSelectionAll:
		return countRange(0, selection.Rows())
	case RowSelectionRange:
		start, end, _ := selection.SingleRange()
		return countRange(start, end)
	case RowSelectionRanges:
		count := 0
		for _, r := range selection.Ranges() {
			n, err := countRange(r.Start, r.End)
			if err != nil {
				return 0, err
			}
			count += n
		}
		return count, nil
	case RowSelectionBitmap:
		count := 0
		for wordIndex, word := range selection.BitmapWords() {
			for word != 0 {
				bit := bits.TrailingZeros64(word)
				row := wordIndex*64 + bit
				if row >= selection.Rows() {
					break
				}
				got := codes[row]
				if got >= cardinality {
					return 0, fmt.Errorf("typedcolumn: code %d outside cardinality %d", got, cardinality)
				}
				if got >= lowCode && got <= highCode {
					count++
				}
				word &^= uint64(1) << uint(bit)
			}
		}
		return count, nil
	case RowSelectionSparse:
		count := 0
		for _, row := range selection.SparseRows() {
			got := codes[row]
			if got >= cardinality {
				return 0, fmt.Errorf("typedcolumn: code %d outside cardinality %d", got, cardinality)
			}
			if got >= lowCode && got <= highCode {
				count++
			}
		}
		return count, nil
	default:
		return 0, fmt.Errorf("typedcolumn: unsupported code row selection shape %s", selection.Shape().Kind)
	}
}

func selectUint32SliceCodeRangeSelection(codes []uint32, cardinality uint32, rows int, selection RowSelection, lowCode, highCode uint32, scratch *Uint32CodeSelectionScratch) (RowSelection, error) {
	switch selection.Kind() {
	case RowSelectionEmpty:
		return NewEmptyRowSelection(rows)
	case RowSelectionSparse:
		scratch.Rows = scratch.Rows[:0]
		for _, row := range selection.SparseRows() {
			got := codes[row]
			if got >= cardinality {
				return RowSelection{}, fmt.Errorf("typedcolumn: code %d outside cardinality %d", got, cardinality)
			}
			if got >= lowCode && got <= highCode {
				scratch.Rows = append(scratch.Rows, row)
			}
		}
		return uint32CodeRowsSelection(rows, scratch)
	default:
		words := rowSelectionBitmapWords(rows)
		if cap(scratch.Bitmap) < words {
			scratch.Bitmap = make([]uint64, words)
		} else {
			scratch.Bitmap = scratch.Bitmap[:words]
			clear(scratch.Bitmap)
		}
		applyRange := func(start, end int) error {
			for row := start; row < end; row++ {
				got := codes[row]
				if got >= cardinality {
					return fmt.Errorf("typedcolumn: code %d outside cardinality %d", got, cardinality)
				}
				if got >= lowCode && got <= highCode {
					scratch.Bitmap[row/64] |= uint64(1) << uint(row%64)
				}
			}
			return nil
		}
		switch selection.Kind() {
		case RowSelectionAll:
			if err := applyRange(0, rows); err != nil {
				return RowSelection{}, err
			}
		case RowSelectionRange:
			start, end, _ := selection.SingleRange()
			if err := applyRange(start, end); err != nil {
				return RowSelection{}, err
			}
		case RowSelectionRanges:
			for _, r := range selection.Ranges() {
				if err := applyRange(r.Start, r.End); err != nil {
					return RowSelection{}, err
				}
			}
		case RowSelectionBitmap:
			for wordIndex, word := range selection.BitmapWords() {
				for word != 0 {
					bit := bits.TrailingZeros64(word)
					row := wordIndex*64 + bit
					if row >= rows {
						break
					}
					got := codes[row]
					if got >= cardinality {
						return RowSelection{}, fmt.Errorf("typedcolumn: code %d outside cardinality %d", got, cardinality)
					}
					if got >= lowCode && got <= highCode {
						scratch.Bitmap[wordIndex] |= uint64(1) << uint(bit)
					}
					word &^= uint64(1) << uint(bit)
				}
			}
		default:
			return RowSelection{}, fmt.Errorf("typedcolumn: unsupported code row selection shape %s", selection.Shape().Kind)
		}
		return NewBitmapRowSelectionNoCopy(rows, scratch.Bitmap)
	}
}
