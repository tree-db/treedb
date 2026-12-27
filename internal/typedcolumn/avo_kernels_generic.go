//go:build !amd64 || purego || noasm

package typedcolumn

func unpackDeltaVarintsSIMD(out []int64, raw []byte, rows int, doubleDelta bool) error {
	return unpackDeltaVarintsGeneric(out, raw, rows, doubleDelta)
}

func unpackUint32Codes(dst []uint32, data []byte, width byte) uint32 {
	return unpackUint32CodesGeneric(dst, data, width)
}

func countEqUintValidated(data []byte, width byte, n int, target uint32) (int, uint32) {
	return countEqUintValidatedGeneric(data, width, n, target)
}

func filterEqUintMaskValidated(data []byte, width byte, n int, target uint32, dst []uint64) (int, uint32) {
	return filterEqUintMaskValidatedGeneric(data, width, n, target, dst)
}

func unpackDeltaBitpackValues(dst []int64, payload []byte, n int, bitWidth uint8, minDelta int64) {
	unpackDeltaBitpackValuesGeneric(dst, payload, n, bitWidth, minDelta)
}

func unpackBitPackedUint32(dst []uint32, payload []byte, bitWidth uint8) {
	unpackBitPackedUint32Generic(dst, payload, bitWidth)
}

func filterInt64RangeMask(src []int64, low, high int64, dst []uint64) int {
	return filterInt64RangeMaskGeneric(src, low, high, dst)
}

func filterUint8RangeMask(src []byte, low, high uint8, dst []uint64) int {
	return filterUint8RangeMaskGeneric(src, low, high, dst)
}

func filterUint16RangeMask(src []byte, n int, low, high uint16, dst []uint64) int {
	return filterUint16RangeMaskGeneric(src, n, low, high, dst)
}
