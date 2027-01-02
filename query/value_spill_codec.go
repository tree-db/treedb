package query

import (
	"encoding/binary"
	"fmt"
	"math"
)

// EncodeStage2Value appends a lossless binary encoding of v (including tsUnit
// for KindInt64 and subtype metadata in I64 for KindBytes) to dst without
// relying on encoding/json. Returns an error on unknown ValueKind values.
func EncodeStage2Value(dst []byte, v Value) ([]byte, error) {
	dst = append(dst, byte(v.Kind))
	switch v.Kind {
	case KindMissing, KindNull:
		return dst, nil
	case KindBool:
		if v.Bool {
			return append(dst, 1), nil
		}
		return append(dst, 0), nil
	case KindInt64:
		dst = append(dst, v.tsUnit)
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], uint64(v.I64))
		return append(dst, buf[:]...), nil
	case KindDateTime:
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], uint64(v.I64))
		return append(dst, buf[:]...), nil
	case KindUint64:
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], v.U64)
		return append(dst, buf[:]...), nil
	case KindFloat64:
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], math.Float64bits(v.F64))
		return append(dst, buf[:]...), nil
	case KindBytes:
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], uint64(v.I64))
		dst = append(dst, buf[:]...)
		dst = binary.AppendUvarint(dst, uint64(len(v.Bytes)))
		return append(dst, v.Bytes...), nil
	case KindString, KindObjectID:
		dst = binary.AppendUvarint(dst, uint64(len(v.Bytes)))
		return append(dst, v.Bytes...), nil
	case KindArray, KindObject:
		dst = binary.AppendUvarint(dst, uint64(len(v.Elems)))
		var err error
		for i := range v.Elems {
			dst, err = EncodeStage2Value(dst, v.Elems[i])
			if err != nil {
				return nil, err
			}
		}
		return dst, nil
	default:
		return nil, fmt.Errorf("query: cannot encode unknown ValueKind %d for spill", v.Kind)
	}
}

// DecodeStage2Value decodes a Value previously written by EncodeStage2Value,
// validating lengths before allocation and returning an error on unknown kinds.
func DecodeStage2Value(src []byte) (Value, int, error) {
	if len(src) == 0 {
		return Value{}, 0, fmt.Errorf("query: truncated spill value kind")
	}
	kind := ValueKind(src[0])
	pos := 1
	switch kind {
	case KindMissing, KindNull:
		return Value{Kind: kind}, pos, nil
	case KindBool:
		if pos >= len(src) {
			return Value{}, 0, fmt.Errorf("query: truncated spill bool")
		}
		return BoolValue(src[pos] != 0), pos + 1, nil
	case KindInt64:
		if pos+9 > len(src) {
			return Value{}, 0, fmt.Errorf("query: truncated spill int64")
		}
		tsUnit := src[pos]
		pos++
		return Value{
			Kind:   KindInt64,
			tsUnit: tsUnit,
			I64:    int64(binary.LittleEndian.Uint64(src[pos : pos+8])),
		}, pos + 8, nil
	case KindDateTime:
		if pos+8 > len(src) {
			return Value{}, 0, fmt.Errorf("query: truncated spill datetime")
		}
		return Value{Kind: KindDateTime, I64: int64(binary.LittleEndian.Uint64(src[pos : pos+8]))}, pos + 8, nil
	case KindUint64:
		if pos+8 > len(src) {
			return Value{}, 0, fmt.Errorf("query: truncated spill uint64")
		}
		return Uint64Value(binary.LittleEndian.Uint64(src[pos : pos+8])), pos + 8, nil
	case KindFloat64:
		if pos+8 > len(src) {
			return Value{}, 0, fmt.Errorf("query: truncated spill float64")
		}
		return Float64Value(math.Float64frombits(binary.LittleEndian.Uint64(src[pos : pos+8]))), pos + 8, nil
	case KindBytes:
		if pos+8 > len(src) {
			return Value{}, 0, fmt.Errorf("query: truncated spill bytes subtype")
		}
		subtype := int64(binary.LittleEndian.Uint64(src[pos : pos+8]))
		pos += 8
		n, vn := binary.Uvarint(src[pos:])
		if vn <= 0 {
			return Value{}, 0, fmt.Errorf("query: bad spill bytes len")
		}
		pos += vn
		if n > uint64(len(src)-pos) {
			return Value{}, 0, fmt.Errorf("query: truncated spill bytes")
		}
		cp := make([]byte, int(n))
		copy(cp, src[pos:pos+int(n)])
		return Value{Kind: KindBytes, I64: subtype, Bytes: cp}, pos + int(n), nil
	case KindString, KindObjectID:
		n, vn := binary.Uvarint(src[pos:])
		if vn <= 0 {
			return Value{}, 0, fmt.Errorf("query: bad spill string len")
		}
		pos += vn
		if n > uint64(len(src)-pos) {
			return Value{}, 0, fmt.Errorf("query: truncated spill string")
		}
		cp := make([]byte, int(n))
		copy(cp, src[pos:pos+int(n)])
		return Value{Kind: kind, Bytes: cp}, pos + int(n), nil
	case KindArray, KindObject:
		n, vn := binary.Uvarint(src[pos:])
		if vn <= 0 {
			return Value{}, 0, fmt.Errorf("query: bad spill elem count")
		}
		pos += vn
		// Each encoded element requires at least 1 byte for its kind tag.
		if n > uint64(len(src)-pos) {
			return Value{}, 0, fmt.Errorf("query: spill elem count %d exceeds remaining %d bytes", n, len(src)-pos)
		}
		elems := make([]Value, int(n))
		for i := range elems {
			v, used, err := DecodeStage2Value(src[pos:])
			if err != nil {
				return Value{}, 0, err
			}
			elems[i] = v
			pos += used
		}
		return Value{Kind: kind, Elems: elems}, pos, nil
	default:
		return Value{}, 0, fmt.Errorf("query: unknown spill ValueKind %d", kind)
	}
}
