package typedcolumn

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

const (
	int64RLEVersion = 1
	// int64RLEHeaderFixedBytes is the 1-byte version tag.
	int64RLEHeaderFixedBytes = 1
	// int64RLEMaxRunCountBytes is the worst-case uvarint width for runCount.
	int64RLEMaxRunCountBytes = binary.MaxVarintLen64
	// int64RLEMaxValueBytes is the worst-case zigzag varint width for one int64 value.
	int64RLEMaxValueBytes = binary.MaxVarintLen64
	// int64RLEMaxLengthBytes is the worst-case uvarint width for one run length
	// when rows <= math.MaxUint32 (maxGranuleDecodeRows = 1<<20 needs <= 3 bytes).
	int64RLEMaxLengthBytes = 5
)

// maxInt64RLERawBytesChecked returns the checked worst-case raw payload size
// for EncodingInt64RLE: 1 + 10 + rows*10 + rows*5.
func maxInt64RLERawBytesChecked(rows int) (int, error) {
	if rows < 0 {
		return 0, fmt.Errorf("int64_rle negative rows=%d", rows)
	}
	if err := validateGranuleDecodeRows(rows); err != nil {
		return 0, err
	}
	headerBytes, err := checkedAddInt(int64RLEHeaderFixedBytes, int64RLEMaxRunCountBytes, "int64_rle header bytes")
	if err != nil {
		return 0, err
	}
	valBytes, err := checkedMulInt(rows, int64RLEMaxValueBytes, "int64_rle value bytes")
	if err != nil {
		return 0, err
	}
	lenBytes, err := checkedMulInt(rows, int64RLEMaxLengthBytes, "int64_rle length bytes")
	if err != nil {
		return 0, err
	}
	total, err := checkedAddInt(headerBytes, valBytes, "int64_rle raw bytes")
	if err != nil {
		return 0, err
	}
	return checkedAddInt(total, lenBytes, "int64_rle raw bytes")
}

func maxInt64RLERawBytes(rows int) int {
	n, err := maxInt64RLERawBytesChecked(rows)
	if err != nil {
		return -1
	}
	return n
}

func errInt64RLETruncatedHeader() error {
	return errors.New("typedcolumn: int64_rle truncated header")
}

func errInt64RLEInvalidVersion(v byte) error {
	return fmt.Errorf("typedcolumn: int64_rle invalid version %d", v)
}

func errInt64RLEMalformedRunCount() error {
	return errors.New("typedcolumn: int64_rle malformed run count")
}

func errInt64RLEZeroRunCount(rows int) error {
	return fmt.Errorf("typedcolumn: int64_rle runCount=0 for rows=%d", rows)
}

func errInt64RLENonZeroRunCount(runCount uint64) error {
	return fmt.Errorf("typedcolumn: int64_rle runCount=%d for rows=0", runCount)
}

func errInt64RLERunCountExceedsRows(runCount uint64, rows int) error {
	return fmt.Errorf("typedcolumn: int64_rle runCount=%d exceeds rows=%d", runCount, rows)
}

func errInt64RLERunCountMismatch() error {
	return errors.New("typedcolumn: int64_rle run count mismatch")
}

func errInt64RLEMalformedValue() error {
	return errors.New("typedcolumn: int64_rle malformed value varint")
}

func errInt64RLEMalformedLength() error {
	return errors.New("typedcolumn: int64_rle malformed length varint")
}

func errInt64RLEZeroLengthRun() error {
	return errors.New("typedcolumn: int64_rle zero-length run")
}

func errInt64RLERunSumOverflow(rows int) error {
	return fmt.Errorf("typedcolumn: int64_rle run length sum exceeds rows=%d", rows)
}

func errInt64RLERunSumMismatch(got uint64, want int) error {
	return fmt.Errorf("typedcolumn: int64_rle run length sum=%d want=%d", got, want)
}

func errInt64RLETrailingBytes() error {
	return errors.New("typedcolumn: int64_rle trailing bytes")
}

func errInt64RLETruncatedPayload() error {
	return errors.New("typedcolumn: int64_rle truncated payload")
}

func appendUvarintFast(dst []byte, u uint64) []byte {
	if u < 0x80 {
		return append(dst, byte(u))
	}
	if u < 0x4000 {
		return append(dst, byte(u)|0x80, byte(u>>7))
	}
	return binary.AppendUvarint(dst, u)
}

func readUvarintFast(raw []byte, pos int) (uint64, int, bool) {
	if pos >= len(raw) {
		return 0, 0, false
	}
	b0 := raw[pos]
	if b0 < 0x80 {
		return uint64(b0), 1, true
	}
	if pos+1 < len(raw) {
		b1 := raw[pos+1]
		if b1 < 0x80 {
			return uint64(b0&0x7f) | uint64(b1)<<7, 2, true
		}
	}
	u, n := binary.Uvarint(raw[pos:])
	if n <= 0 {
		return 0, 0, false
	}
	return u, n, true
}

// encodeInt64RLE encodes values into the v1 int64_rle wire format:
//
//	version (1B = 1) | runCount (uvarint) | values[] (zigzag varint × runCount) | lengths[] (uvarint × runCount)
func encodeInt64RLE(dst []byte, values []int64) []byte {
	if len(values) == 0 {
		return append(dst[:0], int64RLEVersion, 0)
	}
	runs := 1
	prev := values[0]
	for _, v := range values[1:] {
		if v != prev {
			runs++
			prev = v
		}
	}
	initCap := 1 + binary.MaxVarintLen64 + runs*4
	if cap(dst) < initCap {
		dst = make([]byte, 0, initCap)
	} else {
		dst = dst[:0]
	}
	dst = append(dst, int64RLEVersion)
	dst = appendUvarintFast(dst, uint64(runs))

	// Emit run values[].
	prev = values[0]
	dst = appendZigzagVarint(dst, prev)
	for _, v := range values[1:] {
		if v != prev {
			dst = appendZigzagVarint(dst, v)
			prev = v
		}
	}

	// Emit run lengths[] (each >= 1, sum == len(values)).
	prev = values[0]
	runLen := uint64(1)
	for _, v := range values[1:] {
		if v == prev {
			runLen++
			continue
		}
		dst = appendUvarintFast(dst, runLen)
		prev = v
		runLen = 1
	}
	dst = appendUvarintFast(dst, runLen)
	return dst
}

// parseInt64RLEHeaderAndValues validates the v1 header, runCount, and that
// exactly runCount well-formed value varints precede lengths[].
func parseInt64RLEHeaderAndValues(raw []byte, rows int) (runCount int, valuesOffset int, lengthsOffset int, err error) {
	if err := validateGranuleDecodeRows(rows); err != nil {
		return 0, 0, 0, err
	}
	if len(raw) < int64RLEHeaderFixedBytes {
		return 0, 0, 0, errInt64RLETruncatedHeader()
	}
	if raw[0] != int64RLEVersion {
		return 0, 0, 0, errInt64RLEInvalidVersion(raw[0])
	}
	rc, n, ok := readUvarintFast(raw, int64RLEHeaderFixedBytes)
	if !ok {
		return 0, 0, 0, errInt64RLEMalformedRunCount()
	}
	valuesOffset = int64RLEHeaderFixedBytes + n
	if rows == 0 {
		if rc != 0 {
			return 0, 0, 0, errInt64RLENonZeroRunCount(rc)
		}
		if valuesOffset != len(raw) {
			return 0, 0, 0, errInt64RLETrailingBytes()
		}
		return 0, valuesOffset, valuesOffset, nil
	}
	if rc == 0 {
		return 0, 0, 0, errInt64RLEZeroRunCount(rows)
	}
	if rc > uint64(rows) {
		return 0, 0, 0, errInt64RLERunCountExceedsRows(rc, rows)
	}
	// Each run occupies at least 1 byte in values[] and 1 byte in lengths[].
	rem := uint64(len(raw) - valuesOffset)
	if rc > rem/2 {
		return 0, 0, 0, errInt64RLETruncatedPayload()
	}
	pos := valuesOffset
	nraw := len(raw)
	runCount = int(rc)
	for i := 0; i < runCount; i++ {
		if pos >= nraw {
			return 0, 0, 0, errInt64RLEMalformedValue()
		}
		if raw[pos] < 0x80 {
			pos++
			continue
		}
		_, vn := binary.Uvarint(raw[pos:])
		if vn <= 0 {
			return 0, 0, 0, errInt64RLEMalformedValue()
		}
		pos += vn
	}
	lengthsOffset = pos
	// Ensure at least 1 byte remains per run length.
	if rc > uint64(nraw-lengthsOffset) {
		return 0, 0, 0, errInt64RLETruncatedPayload()
	}
	return runCount, valuesOffset, lengthsOffset, nil
}

// decodeInt64RLE decodes a v1 int64_rle payload into dst with full fail-closed validation.
func decodeInt64RLE(dst []int64, raw []byte, rows int) ([]int64, error) {
	runCount, valPos, lenPos, err := parseInt64RLEHeaderAndValues(raw, rows)
	if err != nil {
		return nil, err
	}
	if rows == 0 {
		return dst[:0], nil
	}
	out := dst[:0]
	if cap(out) < rows {
		out = make([]int64, rows)
	} else {
		out = out[:rows]
	}
	var sum uint64
	row := 0
	for i := 0; i < runCount; i++ {
		uVal, nVal, ok := readUvarintFast(raw, valPos)
		if !ok {
			return nil, errInt64RLEMalformedValue()
		}
		valPos += nVal

		uLen, nLen, ok := readUvarintFast(raw, lenPos)
		if !ok {
			return nil, errInt64RLEMalformedLength()
		}
		lenPos += nLen

		if uLen == 0 {
			return nil, errInt64RLEZeroLengthRun()
		}
		if uLen > uint64(rows)-sum {
			return nil, errInt64RLERunSumOverflow(rows)
		}
		sum += uLen

		val := unzigzag(uVal)
		end := row + int(uLen)
		runOut := out[row:end]
		for j := range runOut {
			runOut[j] = val
		}
		row = end
	}
	if sum != uint64(rows) {
		return nil, errInt64RLERunSumMismatch(sum, rows)
	}
	if lenPos != len(raw) {
		return nil, errInt64RLETrailingBytes()
	}
	return out, nil
}

// addCountSumInt64Run adds value*runLen to *sum using exact int64 overflow
// semantics equivalent to adding value sequentially runLen times.
func addCountSumInt64Run(sum *int64, value int64, runLen uint64) error {
	if value == 0 || runLen == 0 {
		return nil
	}
	cur := *sum
	if value > 0 {
		// Exact headroom from cur up to math.MaxInt64 without signed overflow.
		var rem uint64
		if cur >= 0 {
			rem = uint64(math.MaxInt64) - uint64(cur)
		} else {
			rem = uint64(math.MaxInt64) + (uint64(0) - uint64(cur))
		}
		uv := uint64(value)
		if runLen > rem/uv {
			return fmt.Errorf("typedcolumn: int64 sum overflow: current=%d value=%d run_len=%d", cur, value, runLen)
		}
		*sum = int64(uint64(cur) + uv*runLen)
		return nil
	}
	// value < 0: exact headroom from cur down to math.MinInt64.
	uv := uint64(0) - uint64(value)
	const minInt64Bits uint64 = 1 << 63
	rem := uint64(cur) - minInt64Bits
	if runLen > rem/uv {
		return fmt.Errorf("typedcolumn: int64 sum overflow: current=%d value=%d run_len=%d", cur, value, runLen)
	}
	*sum = int64(uint64(cur) - uv*runLen)
	return nil
}

// countSumInt64RLE computes (rows, sum) directly over runs without materializing
// per-row values, enforcing exact int64 overflow semantics and full validation.
func countSumInt64RLE(raw []byte, rows int) (int, int64, error) {
	runCount, valPos, lenPos, err := parseInt64RLEHeaderAndValues(raw, rows)
	if err != nil {
		return 0, 0, err
	}
	if rows == 0 {
		return 0, 0, nil
	}
	var sum int64
	var totalRows uint64
	for i := 0; i < runCount; i++ {
		uVal, nVal, ok := readUvarintFast(raw, valPos)
		if !ok {
			return 0, 0, errInt64RLEMalformedValue()
		}
		valPos += nVal

		uLen, nLen, ok := readUvarintFast(raw, lenPos)
		if !ok {
			return 0, 0, errInt64RLEMalformedLength()
		}
		lenPos += nLen

		if uLen == 0 {
			return 0, 0, errInt64RLEZeroLengthRun()
		}
		if uLen > uint64(rows)-totalRows {
			return 0, 0, errInt64RLERunSumOverflow(rows)
		}
		totalRows += uLen

		if err := addCountSumInt64Run(&sum, unzigzag(uVal), uLen); err != nil {
			return 0, 0, err
		}
	}
	if totalRows != uint64(rows) {
		return 0, 0, errInt64RLERunSumMismatch(totalRows, rows)
	}
	if lenPos != len(raw) {
		return 0, 0, errInt64RLETrailingBytes()
	}
	return rows, sum, nil
}

// countRangeInt64RLE counts rows with value in [lo, hi] directly at run granularity.
func countRangeInt64RLE(raw []byte, rows int, lo, hi int64) (int, error) {
	runCount, valPos, lenPos, err := parseInt64RLEHeaderAndValues(raw, rows)
	if err != nil {
		return 0, err
	}
	if rows == 0 {
		return 0, nil
	}
	emptyRange := lo > hi
	var totalRows uint64
	var count int
	for i := 0; i < runCount; i++ {
		uVal, nVal, ok := readUvarintFast(raw, valPos)
		if !ok {
			return 0, errInt64RLEMalformedValue()
		}
		valPos += nVal

		uLen, nLen, ok := readUvarintFast(raw, lenPos)
		if !ok {
			return 0, errInt64RLEMalformedLength()
		}
		lenPos += nLen

		if uLen == 0 {
			return 0, errInt64RLEZeroLengthRun()
		}
		if uLen > uint64(rows)-totalRows {
			return 0, errInt64RLERunSumOverflow(rows)
		}
		totalRows += uLen

		if !emptyRange {
			v := unzigzag(uVal)
			if v >= lo && v <= hi {
				count += int(uLen)
			}
		}
	}
	if totalRows != uint64(rows) {
		return 0, errInt64RLERunSumMismatch(totalRows, rows)
	}
	if lenPos != len(raw) {
		return 0, errInt64RLETrailingBytes()
	}
	return count, nil
}

// filterRangeInt64RLE evaluates lo <= value <= hi once per run and writes an
// LSB-first selection bitmask into dst (sized (rows+7)/8 bytes), guaranteeing
// that unused tail bits in the final byte are zero. Returns (dst, matchCount, err).
func filterRangeInt64RLE(dst []byte, raw []byte, rows int, lo, hi int64) ([]byte, int, error) {
	runCount, valPos, lenPos, err := parseInt64RLEHeaderAndValues(raw, rows)
	if err != nil {
		return nil, 0, err
	}
	need := (rows + 7) / 8
	if cap(dst) < need {
		dst = make([]byte, need)
	} else {
		dst = dst[:need]
	}
	clear(dst)
	if rows == 0 {
		return dst, 0, nil
	}
	emptyRange := lo > hi
	var totalRows uint64
	matchCount := 0
	for i := 0; i < runCount; i++ {
		uVal, nVal, ok := readUvarintFast(raw, valPos)
		if !ok {
			return nil, 0, errInt64RLEMalformedValue()
		}
		valPos += nVal

		uLen, nLen, ok := readUvarintFast(raw, lenPos)
		if !ok {
			return nil, 0, errInt64RLEMalformedLength()
		}
		lenPos += nLen

		if uLen == 0 {
			return nil, 0, errInt64RLEZeroLengthRun()
		}
		if uLen > uint64(rows)-totalRows {
			return nil, 0, errInt64RLERunSumOverflow(rows)
		}
		rowStart := int(totalRows)
		totalRows += uLen
		rowEnd := int(totalRows)

		if !emptyRange {
			v := unzigzag(uVal)
			if v >= lo && v <= hi {
				setBitRangeLSB(dst, rowStart, rowEnd)
				matchCount += int(uLen)
			}
		}
	}
	if totalRows != uint64(rows) {
		return nil, 0, errInt64RLERunSumMismatch(totalRows, rows)
	}
	if lenPos != len(raw) {
		return nil, 0, errInt64RLETrailingBytes()
	}
	return dst, matchCount, nil
}

// setBitRangeLSB sets bits [start, end) in an LSB-first bitmap.
// Caller guarantees 0 <= start < end <= len(dst)*8.
func setBitRangeLSB(dst []byte, start, end int) {
	firstByte := start >> 3
	lastByte := (end - 1) >> 3
	startBit := uint(start & 7)
	endBit := uint((end - 1) & 7)
	if firstByte == lastByte {
		mask := byte(((uint16(1) << (endBit + 1)) - 1) ^ ((uint16(1) << startBit) - 1))
		dst[firstByte] |= mask
		return
	}
	dst[firstByte] |= byte(0xff << startBit)
	for i := firstByte + 1; i < lastByte; i++ {
		dst[i] = 0xff
	}
	dst[lastByte] |= byte((uint16(1) << (endBit + 1)) - 1)
}

// decodeInt64RLEAt returns the int64 value at row without materializing the full
// granule slice, while still validating the full payload structure fail-closed.
func decodeInt64RLEAt(raw []byte, rows int, row int) (int64, error) {
	runCount, valPos, lenPos, err := parseInt64RLEHeaderAndValues(raw, rows)
	if err != nil {
		return 0, err
	}
	if row < 0 || row >= rows {
		return 0, fmt.Errorf("typedcolumn: row %d outside granule rows=%d", row, rows)
	}
	target := uint64(row)
	var totalRows uint64
	var targetVal int64
	found := false
	for i := 0; i < runCount; i++ {
		uLen, nLen, ok := readUvarintFast(raw, lenPos)
		if !ok {
			return 0, errInt64RLEMalformedLength()
		}
		lenPos += nLen

		if uLen == 0 {
			return 0, errInt64RLEZeroLengthRun()
		}
		if uLen > uint64(rows)-totalRows {
			return 0, errInt64RLERunSumOverflow(rows)
		}
		if !found {
			uVal, nVal, ok := readUvarintFast(raw, valPos)
			if !ok {
				return 0, errInt64RLEMalformedValue()
			}
			valPos += nVal
			if target < totalRows+uLen {
				targetVal = unzigzag(uVal)
				found = true
			}
		}
		totalRows += uLen
	}
	if totalRows != uint64(rows) {
		return 0, errInt64RLERunSumMismatch(totalRows, rows)
	}
	if lenPos != len(raw) {
		return 0, errInt64RLETrailingBytes()
	}
	if !found {
		return 0, fmt.Errorf("typedcolumn: row %d not found in int64_rle rows=%d", row, rows)
	}
	return targetVal, nil
}
