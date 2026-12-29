//go:build arm64 && !purego && !noasm

package typedcolumn

// unpackDeltaVarintsAll1ByteNEON decodes 16-element chunks of 1-byte zigzag varints (<0x80).
// Returns the number of decoded elements (multiple of 16), or -1 if any byte >= 0x80.
//
//go:noescape
func unpackDeltaVarintsAll1ByteNEON(dst *int64, src *byte, n int) int

// unpackDeltaVarintsBulkNEON decodes mixed 1..8 byte zigzag varints using NEON Masked-VByte LUTs
// with dedicated 16x 1-byte and 8x 2-byte fast paths. Returns (decodedRows, consumedBytes).
//
//go:noescape
func unpackDeltaVarintsBulkNEON(dst *int64, src *byte, rows int, rawLen int) (decoded int, consumed int)

// unpackUint8CodesToUint32NEON zero-extends n bytes to uint32s and returns max(src).
//
//go:noescape
func unpackUint8CodesToUint32NEON(dst *uint32, src *byte, n int) uint32

// unpackUint16CodesToUint32NEON zero-extends n little-endian uint16s to uint32s and returns max(src).
//
//go:noescape
func unpackUint16CodesToUint32NEON(dst *uint32, src *byte, n int) uint32

// unpackUint32CodesNEON copies n little-endian uint32s to dst and returns max(src).
//
//go:noescape
func unpackUint32CodesNEON(dst *uint32, src *byte, n int) uint32

// countEqUint8ValidatedNEON counts occurrences of target in src[:n] while tracking max(src).
//
//go:noescape
func countEqUint8ValidatedNEON(src *byte, n int, target uint8) (count int, maxCode uint32)

// countEqUint16ValidatedNEON counts occurrences of little-endian uint16 target in src[:2*n] while tracking max(src).
//
//go:noescape
func countEqUint16ValidatedNEON(src *byte, n int, target uint16) (count int, maxCode uint32)

// countEqUint32ValidatedNEON counts occurrences of little-endian uint32 target in src[:4*n] while tracking max(src).
//
//go:noescape
func countEqUint32ValidatedNEON(src *byte, n int, target uint32) (count int, maxCode uint32)

// filterEqUint8MaskValidatedNEON writes full 64-element bitmask words for src[i]==target and tracks max(src[:n&^63]).
// Caller handles the final n&63 tail elements.
//
//go:noescape
func filterEqUint8MaskValidatedNEON(src *byte, n int, target uint8, dst *uint64) (count int, maxCode uint32)

// filterEqUint16MaskValidatedNEON writes full 64-element bitmask words for uint16 src[i]==target and tracks max(src[:n&^63]).
//
//go:noescape
func filterEqUint16MaskValidatedNEON(src *byte, n int, target uint16, dst *uint64) (count int, maxCode uint32)

// filterEqUint32MaskValidatedNEON writes full 64-element bitmask words for uint32 src[i]==target and tracks max(src[:n&^63]).
//
//go:noescape
func filterEqUint32MaskValidatedNEON(src *byte, n int, target uint32, dst *uint64) (count int, maxCode uint32)

//go:noescape
func unpackDeltaBitpackW8NEON(dst *int64, src *byte, n int, minDelta int64)

//go:noescape
func unpackDeltaBitpackW16NEON(dst *int64, src *byte, n int, minDelta int64)

//go:noescape
func unpackDeltaBitpackW32NEON(dst *int64, src *byte, n int, minDelta int64)

//go:noescape
func unpackDeltaBitpackW64NEON(dst *int64, src *byte, n int, minDelta int64)

// unpackDeltaBitpackNarrowNEON unpacks 8 elements/iter for bitWidth in 1..15 into dst with +minDelta.
// Returns the number of elements unpacked (multiple of 8); caller handles the safe tail.
//
//go:noescape
func unpackDeltaBitpackNarrowNEON(dst *int64, src *byte, n int, payloadLen int, bitWidth int, minDelta int64) int

// unpackDeltaBitpackWideNEON unpacks 8 elements/iter for bitWidth in 17..31 into dst with +minDelta.
// Returns the number of elements unpacked (multiple of 8); caller handles the safe tail.
//
//go:noescape
func unpackDeltaBitpackWideNEON(dst *int64, src *byte, n int, payloadLen int, bitWidth int, minDelta int64) int

// unpackBitPackedUint32NEON unpacks 8 LSB-first bit-packed uint32 codes per iteration for bitWidth in 1..24.
// Returns the number of codes unpacked (multiple of 8); caller handles the safe tail.
//
//go:noescape
func unpackBitPackedUint32NEON(dst *uint32, src *byte, n int, payloadLen int, bitWidth int) int

// filterInt64RangeMaskNEON evaluates low <= src[i] <= high for full 64-element blocks,
// writing 64-bit bitmask words to dst and returning the match count across src[:n&^63].
//
//go:noescape
func filterInt64RangeMaskNEON(src *int64, n int, low int64, high int64, dst *uint64) int

// filterUint8RangeMaskNEON evaluates low <= src[i] <= high (with low <= high) for full 64-element blocks,
// writing 64-bit bitmask words to dst and returning the match count across src[:n&^63].
// Caller handles low > high and the final n&63 tail elements.
//
//go:noescape
func filterUint8RangeMaskNEON(src *byte, n int, low uint8, high uint8, dst *uint64) int

// filterUint16RangeMaskNEON evaluates low <= uint16LE(src[2*i:]) <= high (with low <= high) for full 64-element blocks,
// writing 64-bit bitmask words to dst and returning the match count across src[:2*(n&^63)].
// Caller handles low > high and the final n&63 tail elements.
//
//go:noescape
func filterUint16RangeMaskNEON(src *byte, n int, low uint16, high uint16, dst *uint64) int

//go:noescape
func widenInt8ToInt64NEON(dst *int64, src *int8, n int)

//go:noescape
func widenInt16ToInt64NEON(dst *int64, src *int16, n int)

//go:noescape
func widenInt32ToInt64NEON(dst *int64, src *int32, n int)

//go:noescape
func widenUint32ToInt64NEON(dst *int64, src *uint32, n int)
