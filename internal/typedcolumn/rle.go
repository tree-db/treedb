package typedcolumn

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
)

const (
	int64RLEVersion   = 1
	int64RLEVersionV2 = 2
	// int64RLEHeaderFixedBytes is the 1-byte version tag.
	int64RLEHeaderFixedBytes = 1
	// int64RLEMaxRunCountBytes is the worst-case uvarint width for runCount.
	int64RLEMaxRunCountBytes = binary.MaxVarintLen64
	// int64RLEMaxValueBytes is the worst-case zigzag varint width for one int64 value.
	int64RLEMaxValueBytes = binary.MaxVarintLen64
	// int64RLEMaxLengthBytes is the worst-case uvarint width for one run length
	// when rows <= math.MaxUint32 (maxGranuleDecodeRows = 1<<20 needs <= 3 bytes).
	int64RLEMaxLengthBytes = 5

	// v2 run-value payload modes (emitted only when strictly smaller than v1):
	int64RLEValModeDeltaZigzag  byte = 1
	int64RLEValModeFORBitpack   byte = 2
	int64RLEValModeDeltaBitpack byte = 3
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

func deltaBitpackEncodedBytes(values []int64) int {
	nVals := len(values)
	if nVals == 0 {
		return 0
	}
	total := deltaBitpackHeaderBytes
	if nVals == 1 {
		return total
	}
	prev := values[0]
	for pos := 1; pos < nVals; {
		n := nVals - pos
		if n > deltaBitpackBlockSize {
			n = deltaBitpackBlockSize
		}
		block := values[pos : pos+n]
		d0 := block[0] - prev
		minD, maxD := d0, d0
		prev = block[0]
		for j := 1; j < n; j++ {
			v := block[j]
			d := v - prev
			if d < minD {
				minD = d
			}
			if d > maxD {
				maxD = d
			}
			prev = v
		}
		span := uint64(maxD) - uint64(minD)
		bw := bits.Len64(span)
		total += deltaBitpackBlockHeaderBytes
		if bw > 0 {
			total += (n*bw + 7) / 8
		}
		pos += n
	}
	return total
}

func appendInt64RLELengths(dst []byte, values []int64) []byte {
	prev := values[0]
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
	return appendUvarintFast(dst, runLen)
}

// encodeInt64RLE encodes values into the v1 or v2 int64_rle wire format:
//
//	v1: version (1B = 1) | runCount (uvarint) | values[] (zigzag varint × runCount) | lengths[] (uvarint × runCount)
//	v2: version (1B = 2) | valMode (1B) | runCount (uvarint) | valuesLen (uvarint) | valuesPayload | lengths[] (uvarint × runCount)
//
// v2 is emitted only when strictly smaller than v1, guaranteeing that every
// encoded payload respects maxInt64RLERawBytesChecked(len(values)).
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

	// Small run counts rarely benefit from v2 headers, and run-less data
	// (runs > 75% of rows) is not RLE-shaped and should not smuggle bitpacked
	// singletons past RawInt64/FORBitpack auto-selection guards.
	if runs <= 4 || runs > len(values)*3/4 {
		initCap := 1 + binary.MaxVarintLen64 + runs*4
		if cap(dst) < initCap {
			dst = make([]byte, 0, initCap)
		} else {
			dst = dst[:0]
		}
		dst = append(dst, int64RLEVersion)
		dst = appendUvarintFast(dst, uint64(runs))
		prev = values[0]
		dst = appendZigzagVarint(dst, prev)
		for _, v := range values[1:] {
			if v != prev {
				dst = appendZigzagVarint(dst, v)
				prev = v
			}
		}
		return appendInt64RLELengths(dst, values)
	}

	// Extract distinct run values into a stack buffer for typical granules.
	var stackVals [1024]int64
	var runVals []int64
	if runs <= len(stackVals) {
		runVals = stackVals[:runs]
	} else {
		runVals = make([]int64, runs)
	}
	runVals[0] = values[0]
	minV, maxV := values[0], values[0]
	ri := 1
	prev = values[0]
	for _, v := range values[1:] {
		if v != prev {
			runVals[ri] = v
			ri++
			prev = v
			if v < minV {
				minV = v
			}
			if v > maxV {
				maxV = v
			}
		}
	}

	// Compare exact header+values byte sizes across v1 and v2 modes.
	runCountBytes := uvarintLen(uint64(runs))
	v1ValBytes := 0
	dzValBytes := uvarintLen(zigzag(runVals[0]))
	for i, v := range runVals {
		v1ValBytes += uvarintLen(zigzag(v))
		if i > 0 {
			dzValBytes += uvarintLen(zigzag(v - runVals[i-1]))
		}
	}
	forValBytes := forBitpackEncodedBytes(minV, maxV, runs)
	dbpValBytes := deltaBitpackEncodedBytes(runVals)

	bestMode := byte(0) // 0 = v1
	bestValBytes := v1ValBytes
	bestTotal := 1 + runCountBytes + v1ValBytes

	if dzTotal := 2 + runCountBytes + uvarintLen(uint64(dzValBytes)) + dzValBytes; dzTotal < bestTotal {
		bestMode = int64RLEValModeDeltaZigzag
		bestValBytes = dzValBytes
		bestTotal = dzTotal
	}
	if forTotal := 2 + runCountBytes + uvarintLen(uint64(forValBytes)) + forValBytes; forTotal < bestTotal {
		bestMode = int64RLEValModeFORBitpack
		bestValBytes = forValBytes
		bestTotal = forTotal
	}
	if dbpTotal := 2 + runCountBytes + uvarintLen(uint64(dbpValBytes)) + dbpValBytes; dbpTotal < bestTotal {
		bestMode = int64RLEValModeDeltaBitpack
		bestValBytes = dbpValBytes
		bestTotal = dbpTotal
	}

	initCap := bestTotal + runs*2
	if cap(dst) < initCap {
		dst = make([]byte, 0, initCap)
	} else {
		dst = dst[:0]
	}

	if bestMode == 0 {
		dst = append(dst, int64RLEVersion)
		dst = appendUvarintFast(dst, uint64(runs))
		for _, v := range runVals {
			dst = appendZigzagVarint(dst, v)
		}
		return appendInt64RLELengths(dst, values)
	}

	dst = append(dst, int64RLEVersionV2, bestMode)
	dst = appendUvarintFast(dst, uint64(runs))
	dst = appendUvarintFast(dst, uint64(bestValBytes))

	switch bestMode {
	case int64RLEValModeDeltaZigzag:
		dst = appendZigzagVarint(dst, runVals[0])
		for i := 1; i < len(runVals); i++ {
			dst = appendZigzagVarint(dst, runVals[i]-runVals[i-1])
		}
	case int64RLEValModeFORBitpack:
		valStart := len(dst)
		dst = append(dst, make([]byte, bestValBytes)...)
		encoded := encodeFORBitpack(dst[valStart:valStart], runVals)
		if len(encoded) != bestValBytes {
			dst = append(dst[:valStart], encoded...)
		}
	case int64RLEValModeDeltaBitpack:
		valStart := len(dst)
		dst = append(dst, make([]byte, bestValBytes)...)
		encoded := encodeDeltaBitpack(dst[valStart:valStart], runVals)
		if len(encoded) != bestValBytes {
			dst = append(dst[:valStart], encoded...)
		}
	}

	return appendInt64RLELengths(dst, values)
}

type int64RLEHeader struct {
	version       byte
	valMode       byte
	runCount      int
	valuesOffset  int
	valuesEnd     int
	lengthsOffset int
}

func errInt64RLEInvalidValMode(mode byte) error {
	return fmt.Errorf("typedcolumn: int64_rle invalid v2 value mode %d", mode)
}

// parseInt64RLEHeader validates the v1 or v2 header, runCount, and value slice bounds.
func parseInt64RLEHeader(raw []byte, rows int) (int64RLEHeader, error) {
	if err := validateGranuleDecodeRows(rows); err != nil {
		return int64RLEHeader{}, err
	}
	if len(raw) < int64RLEHeaderFixedBytes {
		return int64RLEHeader{}, errInt64RLETruncatedHeader()
	}
	ver := raw[0]
	if ver == int64RLEVersion {
		rc, valPos, lenPos, err := parseInt64RLEv1HeaderAndValues(raw, rows)
		if err != nil {
			return int64RLEHeader{}, err
		}
		return int64RLEHeader{
			version:       int64RLEVersion,
			runCount:      rc,
			valuesOffset:  valPos,
			valuesEnd:     lenPos,
			lengthsOffset: lenPos,
		}, nil
	}
	if ver != int64RLEVersionV2 {
		return int64RLEHeader{}, errInt64RLEInvalidVersion(ver)
	}
	if len(raw) < 2 {
		return int64RLEHeader{}, errInt64RLETruncatedHeader()
	}
	valMode := raw[1]
	if valMode != int64RLEValModeDeltaZigzag && valMode != int64RLEValModeFORBitpack && valMode != int64RLEValModeDeltaBitpack {
		return int64RLEHeader{}, errInt64RLEInvalidValMode(valMode)
	}
	pos := 2
	rc, n, ok := readUvarintFast(raw, pos)
	if !ok {
		return int64RLEHeader{}, errInt64RLEMalformedRunCount()
	}
	pos += n
	vLen, n, ok := readUvarintFast(raw, pos)
	if !ok {
		return int64RLEHeader{}, errInt64RLETruncatedPayload()
	}
	pos += n
	if rows == 0 {
		if rc != 0 {
			return int64RLEHeader{}, errInt64RLENonZeroRunCount(rc)
		}
		if vLen != 0 || pos != len(raw) {
			return int64RLEHeader{}, errInt64RLETrailingBytes()
		}
		return int64RLEHeader{
			version:       int64RLEVersionV2,
			valMode:       valMode,
			runCount:      0,
			valuesOffset:  pos,
			valuesEnd:     pos,
			lengthsOffset: pos,
		}, nil
	}
	if rc == 0 {
		return int64RLEHeader{}, errInt64RLEZeroRunCount(rows)
	}
	if rc > uint64(rows) {
		return int64RLEHeader{}, errInt64RLERunCountExceedsRows(rc, rows)
	}
	rem := uint64(len(raw) - pos)
	if vLen > rem || rc > rem-vLen {
		return int64RLEHeader{}, errInt64RLETruncatedPayload()
	}
	valEnd := pos + int(vLen)
	return int64RLEHeader{
		version:       int64RLEVersionV2,
		valMode:       valMode,
		runCount:      int(rc),
		valuesOffset:  pos,
		valuesEnd:     valEnd,
		lengthsOffset: valEnd,
	}, nil
}

func decodeInt64RLEv2Values(dst []int64, valMode byte, valBytes []byte, runCount int) ([]int64, error) {
	if runCount == 0 {
		if len(valBytes) != 0 {
			return nil, errInt64RLETrailingBytes()
		}
		return dst[:0], nil
	}
	switch valMode {
	case int64RLEValModeDeltaZigzag:
		out := dst[:0]
		if cap(out) < runCount {
			out = make([]int64, runCount)
		} else {
			out = out[:runCount]
		}
		pos := 0
		var prev int64
		for i := 0; i < runCount; i++ {
			u, n, ok := readUvarintFast(valBytes, pos)
			if !ok {
				return nil, errInt64RLEMalformedValue()
			}
			pos += n
			d := unzigzag(u)
			if i == 0 {
				prev = d
			} else {
				prev += d
			}
			out[i] = prev
		}
		if pos != len(valBytes) {
			return nil, errInt64RLETrailingBytes()
		}
		return out, nil
	case int64RLEValModeFORBitpack:
		return decodeFORBitpack(dst, valBytes, runCount)
	case int64RLEValModeDeltaBitpack:
		return decodeDeltaBitpack(dst, valBytes, runCount)
	default:
		return nil, errInt64RLEInvalidValMode(valMode)
	}
}

// parseInt64RLEv1HeaderAndValues validates the v1 header, runCount, and that
// exactly runCount well-formed value varints precede lengths[].
func parseInt64RLEv1HeaderAndValues(raw []byte, rows int) (runCount int, valuesOffset int, lengthsOffset int, err error) {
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

// decodeInt64RLE decodes a v1 or v2 int64_rle payload into dst with full fail-closed validation.
func decodeInt64RLE(dst []int64, raw []byte, rows int) ([]int64, error) {
	hdr, err := parseInt64RLEHeader(raw, rows)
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
	if hdr.version == int64RLEVersionV2 {
		var stackVals [1024]int64
		runVals, err := decodeInt64RLEv2Values(stackVals[:0], hdr.valMode, raw[hdr.valuesOffset:hdr.valuesEnd], hdr.runCount)
		if err != nil {
			return nil, err
		}
		lenPos := hdr.lengthsOffset
		var sum uint64
		row := 0
		for i := 0; i < hdr.runCount; i++ {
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
			end := row + int(uLen)
			fillConstantInt64(out[row:end], runVals[i])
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
	valPos, lenPos := hdr.valuesOffset, hdr.lengthsOffset
	var sum uint64
	row := 0
	for i := 0; i < hdr.runCount; i++ {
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
		fillConstantInt64(out[row:end], val)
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
	return countSumInt64RLEWithScratch(nil, raw, rows)
}

func countSumInt64RLEWithScratch(scratch *[]int64, raw []byte, rows int) (int, int64, error) {
	hdr, err := parseInt64RLEHeader(raw, rows)
	if err != nil {
		return 0, 0, err
	}
	if rows == 0 {
		return 0, 0, nil
	}
	var sum int64
	var totalRows uint64
	if hdr.version == int64RLEVersionV2 {
		var runVals []int64
		if scratch != nil && (hdr.runCount > 1024 || cap(*scratch) >= hdr.runCount) {
			vals, err := decodeInt64RLEv2Values((*scratch)[:0], hdr.valMode, raw[hdr.valuesOffset:hdr.valuesEnd], hdr.runCount)
			if err != nil {
				return 0, 0, err
			}
			*scratch = vals
			runVals = vals
		} else {
			var stackVals [1024]int64
			vals, err := decodeInt64RLEv2Values(stackVals[:0], hdr.valMode, raw[hdr.valuesOffset:hdr.valuesEnd], hdr.runCount)
			if err != nil {
				return 0, 0, err
			}
			runVals = vals
		}
		lenPos := hdr.lengthsOffset
		for i := 0; i < hdr.runCount; i++ {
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
			if err := addCountSumInt64Run(&sum, runVals[i], uLen); err != nil {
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
	valPos, lenPos := hdr.valuesOffset, hdr.lengthsOffset
	for i := 0; i < hdr.runCount; i++ {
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
	return countRangeInt64RLEWithScratch(nil, raw, rows, lo, hi)
}

func countRangeInt64RLEWithScratch(scratch *[]int64, raw []byte, rows int, lo, hi int64) (int, error) {
	hdr, err := parseInt64RLEHeader(raw, rows)
	if err != nil {
		return 0, err
	}
	if rows == 0 {
		return 0, nil
	}
	emptyRange := lo > hi
	var totalRows uint64
	var count int
	if hdr.version == int64RLEVersionV2 {
		var runVals []int64
		if scratch != nil && (hdr.runCount > 1024 || cap(*scratch) >= hdr.runCount) {
			vals, err := decodeInt64RLEv2Values((*scratch)[:0], hdr.valMode, raw[hdr.valuesOffset:hdr.valuesEnd], hdr.runCount)
			if err != nil {
				return 0, err
			}
			*scratch = vals
			runVals = vals
		} else {
			var stackVals [1024]int64
			vals, err := decodeInt64RLEv2Values(stackVals[:0], hdr.valMode, raw[hdr.valuesOffset:hdr.valuesEnd], hdr.runCount)
			if err != nil {
				return 0, err
			}
			runVals = vals
		}
		lenPos := hdr.lengthsOffset
		for i := 0; i < hdr.runCount; i++ {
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
				v := runVals[i]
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
	valPos, lenPos := hdr.valuesOffset, hdr.lengthsOffset
	for i := 0; i < hdr.runCount; i++ {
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
	return filterRangeInt64RLEWithScratch(dst, nil, raw, rows, lo, hi)
}

func filterRangeInt64RLEWithScratch(dst []byte, scratch *[]int64, raw []byte, rows int, lo, hi int64) ([]byte, int, error) {
	hdr, err := parseInt64RLEHeader(raw, rows)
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
	if hdr.version == int64RLEVersionV2 {
		var runVals []int64
		if scratch != nil && (hdr.runCount > 1024 || cap(*scratch) >= hdr.runCount) {
			vals, err := decodeInt64RLEv2Values((*scratch)[:0], hdr.valMode, raw[hdr.valuesOffset:hdr.valuesEnd], hdr.runCount)
			if err != nil {
				return nil, 0, err
			}
			*scratch = vals
			runVals = vals
		} else {
			var stackVals [1024]int64
			vals, err := decodeInt64RLEv2Values(stackVals[:0], hdr.valMode, raw[hdr.valuesOffset:hdr.valuesEnd], hdr.runCount)
			if err != nil {
				return nil, 0, err
			}
			runVals = vals
		}
		lenPos := hdr.lengthsOffset
		for i := 0; i < hdr.runCount; i++ {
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
				v := runVals[i]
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
	valPos, lenPos := hdr.valuesOffset, hdr.lengthsOffset
	for i := 0; i < hdr.runCount; i++ {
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

// decodeInt64RLEv2ValueAt validates the entire v2 value payload fail-closed and
// returns only the value at targetRun without heap-allocating an int64 slice
// proportional to runCount.
func decodeInt64RLEv2ValueAt(valMode byte, valBytes []byte, runCount int, targetRun int) (int64, error) {
	if targetRun < 0 || targetRun >= runCount {
		return 0, fmt.Errorf("typedcolumn: int64_rle target run %d outside runCount=%d", targetRun, runCount)
	}
	switch valMode {
	case int64RLEValModeDeltaZigzag:
		pos := 0
		var prev int64
		var targetVal int64
		for i := 0; i < runCount; i++ {
			u, n, ok := readUvarintFast(valBytes, pos)
			if !ok {
				return 0, errInt64RLEMalformedValue()
			}
			pos += n
			d := unzigzag(u)
			if i == 0 {
				prev = d
			} else {
				prev += d
			}
			if i == targetRun {
				targetVal = prev
			}
		}
		if pos != len(valBytes) {
			return 0, errInt64RLETrailingBytes()
		}
		return targetVal, nil

	case int64RLEValModeFORBitpack:
		bitWidth, minVal, payload, err := parseFORBitpackHeader(valBytes, runCount)
		if err != nil {
			return 0, err
		}
		if err := validateFORBitpackOffsets(payload, runCount, bitWidth, minVal); err != nil {
			return 0, err
		}
		return decodeFORBitpackAt(valBytes, runCount, targetRun)

	case int64RLEValModeDeltaBitpack:
		if err := validateGranuleDecodeRows(runCount); err != nil {
			return 0, err
		}
		if len(valBytes) < deltaBitpackHeaderBytes {
			return 0, errDeltaBitpackTruncatedHeader()
		}
		if valBytes[0] != deltaBitpackVersion {
			return 0, errDeltaBitpackInvalidVersion(valBytes[0])
		}
		prev := int64(binary.LittleEndian.Uint64(valBytes[1:9]))
		var targetVal int64
		if targetRun == 0 {
			targetVal = prev
		}
		pos := deltaBitpackHeaderBytes
		idx := 1
		var blockBuf [deltaBitpackBlockSize]int64
		for idx < runCount {
			if pos+deltaBitpackBlockHeaderBytes > len(valBytes) {
				return 0, errDeltaBitpackTruncatedBlockHeader()
			}
			bitWidth := valBytes[pos]
			if bitWidth > 64 {
				return 0, errDeltaBitpackInvalidBitWidth(bitWidth)
			}
			minDelta := int64(binary.LittleEndian.Uint64(valBytes[pos+1 : pos+9]))
			pos += deltaBitpackBlockHeaderBytes
			n := runCount - idx
			if n > deltaBitpackBlockSize {
				n = deltaBitpackBlockSize
			}
			if bitWidth == 0 {
				if targetRun >= idx && targetRun < idx+n {
					targetVal = prev + int64(targetRun-idx+1)*minDelta
				}
				prev += int64(n) * minDelta
				idx += n
				continue
			}
			payloadBytes := (n*int(bitWidth) + 7) / 8
			if pos+payloadBytes > len(valBytes) {
				return 0, errDeltaBitpackTruncatedPayload()
			}
			payload := valBytes[pos : pos+payloadBytes]
			pos += payloadBytes
			blockOut := blockBuf[:n]
			if err := unpackDeltaBitpackBlock(blockOut, payload, n, bitWidth, minDelta); err != nil {
				return 0, err
			}
			blockOut[0] += prev
			prefixSumInt64Order1(blockOut)
			if targetRun >= idx && targetRun < idx+n {
				targetVal = blockOut[targetRun-idx]
			}
			prev = blockOut[n-1]
			idx += n
		}
		if pos != len(valBytes) {
			return 0, errDeltaBitpackTrailingBytes()
		}
		return targetVal, nil

	default:
		return 0, errInt64RLEInvalidValMode(valMode)
	}
}

// decodeInt64RLEAt returns the int64 value at row without materializing the full
// granule slice, while still validating the full payload structure fail-closed.
func decodeInt64RLEAt(raw []byte, rows int, row int) (int64, error) {
	hdr, err := parseInt64RLEHeader(raw, rows)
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
	if hdr.version == int64RLEVersionV2 {
		lenPos := hdr.lengthsOffset
		targetRun := -1
		for i := 0; i < hdr.runCount; i++ {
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
			if targetRun < 0 && target < totalRows+uLen {
				targetRun = i
			}
			totalRows += uLen
		}
		if totalRows != uint64(rows) {
			return 0, errInt64RLERunSumMismatch(totalRows, rows)
		}
		if lenPos != len(raw) {
			return 0, errInt64RLETrailingBytes()
		}
		if targetRun < 0 {
			return 0, fmt.Errorf("typedcolumn: row %d not found in int64_rle rows=%d", row, rows)
		}
		return decodeInt64RLEv2ValueAt(hdr.valMode, raw[hdr.valuesOffset:hdr.valuesEnd], hdr.runCount, targetRun)
	}
	valPos, lenPos := hdr.valuesOffset, hdr.lengthsOffset
	for i := 0; i < hdr.runCount; i++ {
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
