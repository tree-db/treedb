package ordinalset

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"

	"github.com/jpg/goaring"
	"treedb.dev/internal/crc"
)

const (
	codecVersion byte = 1
	// header: 4B magic + 1B version + 1B kind + 2B reserved = 8B
	codecHeaderSize = 8
	// trailer: 4B CRC-32/IEEE
	codecTrailerSize = 4
)

var codecMagic = [4]byte{'T', 'O', 'S', '1'}

// MarshalBinaryAppend appends the deterministic, CRC32-verified binary encoding
// of s to dst and returns the extended slice.
func (s *Set) MarshalBinaryAppend(dst []byte) ([]byte, error) {
	start := len(dst)
	kind := s.Kind()
	dst = append(dst,
		codecMagic[0], codecMagic[1], codecMagic[2], codecMagic[3],
		codecVersion,
		byte(kind),
		0, 0, // reserved
	)

	switch kind {
	case KindEmpty:
		// No payload.
	case KindAll:
		if s.universe == 0 {
			return nil, ErrCorruptOrdinalSet
		}
		dst = binary.LittleEndian.AppendUint64(dst, s.universe)
	case KindSmallSorted:
		if len(s.small) == 0 || len(s.small) > maxSmallSorted {
			return nil, ErrCorruptOrdinalSet
		}
		dst = append(dst, byte(len(s.small)))
		for _, v := range s.small {
			dst = binary.LittleEndian.AppendUint64(dst, v)
		}
	case KindRoaring32:
		if s.epoch0 == nil || s.epoch0.IsEmpty() {
			return nil, ErrCorruptOrdinalSet
		}
		if memSize := s.epoch0.MemSize(); memSize < 0 || uint64(memSize) > maxTotalMaterializedBytes {
			return nil, ErrOrdinalSetMemoryLimit
		}
		encSize := s.epoch0.EncodedSize()
		if encSize <= 0 || uint64(encSize) > math.MaxUint32 {
			return nil, ErrCorruptOrdinalSet
		}
		if err := checkEncodedSizeLimit(is32BitPlatform, uint64(encSize)); err != nil {
			return nil, err
		}
		dst = binary.LittleEndian.AppendUint32(dst, uint32(encSize))
		var err error
		dst, err = s.epoch0.AppendBinary(dst)
		if err != nil {
			return nil, err
		}
	case KindEpochRoaring:
		if len(s.epochs) == 0 || len(s.epochs) > maxEpochsDefault {
			return nil, ErrCorruptOrdinalSet
		}
		var totalBytes uint64
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(s.epochs)))
		for _, e := range s.epochs {
			if e.bm == nil || e.bm.IsEmpty() {
				return nil, ErrCorruptOrdinalSet
			}
			if memSize := e.bm.MemSize(); memSize < 0 || uint64(memSize) > maxTotalMaterializedBytes-totalBytes {
				return nil, ErrOrdinalSetMemoryLimit
			} else {
				totalBytes += uint64(memSize)
			}
			encSize := e.bm.EncodedSize()
			if encSize <= 0 || uint64(encSize) > math.MaxUint32 {
				return nil, ErrCorruptOrdinalSet
			}
			if err := checkEncodedSizeLimit(is32BitPlatform, uint64(encSize)); err != nil {
				return nil, err
			}
			dst = binary.LittleEndian.AppendUint32(dst, e.hi32)
			dst = binary.LittleEndian.AppendUint32(dst, uint32(encSize))
			var err error
			dst, err = e.bm.AppendBinary(dst)
			if err != nil {
				return nil, err
			}
		}
	default:
		return nil, ErrCorruptOrdinalSet
	}

	checksum := crc.Checksum(dst[start:])
	dst = binary.LittleEndian.AppendUint32(dst, checksum)
	return dst, nil
}

// UnmarshalBinary decodes a CRC32-verified binary representation produced by
// MarshalBinaryAppend. Any corruption, trailing bytes, or invariant violation
// fails closed with ErrCorruptOrdinalSet.
func UnmarshalBinary(src []byte) (*Set, error) {
	if len(src) < codecHeaderSize+codecTrailerSize {
		return nil, ErrCorruptOrdinalSet
	}
	if src[0] != codecMagic[0] || src[1] != codecMagic[1] || src[2] != codecMagic[2] || src[3] != codecMagic[3] {
		return nil, ErrCorruptOrdinalSet
	}
	if src[4] != codecVersion {
		return nil, ErrCorruptOrdinalSet
	}
	if src[6] != 0 || src[7] != 0 {
		return nil, ErrCorruptOrdinalSet
	}

	bodyEnd := len(src) - codecTrailerSize
	wantCRC := binary.LittleEndian.Uint32(src[bodyEnd:])
	gotCRC := crc.Checksum(src[:bodyEnd])
	if gotCRC != wantCRC {
		return nil, ErrCorruptOrdinalSet
	}

	kind := Kind(src[5])
	payload := src[codecHeaderSize:bodyEnd]

	switch kind {
	case KindEmpty:
		if len(payload) != 0 {
			return nil, ErrCorruptOrdinalSet
		}
		return Empty(), nil

	case KindAll:
		if len(payload) != 8 {
			return nil, ErrCorruptOrdinalSet
		}
		u := binary.LittleEndian.Uint64(payload)
		if u == 0 {
			return nil, ErrCorruptOrdinalSet
		}
		return All(u), nil

	case KindSmallSorted:
		if len(payload) < 1 {
			return nil, ErrCorruptOrdinalSet
		}
		n := int(payload[0])
		if n == 0 || n > maxSmallSorted {
			return nil, ErrCorruptOrdinalSet
		}
		if len(payload) != 1+n*8 {
			return nil, ErrCorruptOrdinalSet
		}
		var buf [maxSmallSorted]uint64
		for i := 0; i < n; i++ {
			v := binary.LittleEndian.Uint64(payload[1+i*8:])
			if i > 0 && v <= buf[i-1] {
				return nil, ErrCorruptOrdinalSet
			}
			buf[i] = v
		}
		s := AcquireSet()
		s.setSmallCopy(buf[:n])
		return s, nil

	case KindRoaring32:
		if len(payload) < 4 {
			return nil, ErrCorruptOrdinalSet
		}
		bmLen := uint64(binary.LittleEndian.Uint32(payload[:4]))
		if bmLen == 0 || bmLen != uint64(len(payload)-4) {
			return nil, ErrCorruptOrdinalSet
		}
		bm, err := decodeBitmapDirect(payload[4:])
		if err != nil {
			return nil, err
		}
		if memSize := bm.MemSize(); memSize < 0 || uint64(memSize) > maxTotalMaterializedBytes {
			releaseBitmap(bm)
			return nil, ErrOrdinalSetMemoryLimit
		}
		card := bm.Count()
		if card == 0 || card <= maxSmallSorted {
			releaseBitmap(bm)
			return nil, ErrCorruptOrdinalSet
		}
		s := AcquireSet()
		s.setRoaring32Take(bm, card)
		return s, nil

	case KindEpochRoaring:
		if len(payload) < 4 {
			return nil, ErrCorruptOrdinalSet
		}
		epochCount := binary.LittleEndian.Uint32(payload[:4])
		if epochCount == 0 || epochCount > maxEpochsDefault {
			return nil, ErrCorruptOrdinalSet
		}
		decodeEpochs := func(fresh bool) (*Set, error) {
			off := 4
			epochs := make([]epochBitmap, 0, int(epochCount))
			var total uint64
			var totalBytes uint64
			var prevHi uint32
			for i := uint32(0); i < epochCount; i++ {
				if len(payload)-off < 8 {
					releaseEpochs(epochs)
					return nil, ErrCorruptOrdinalSet
				}
				hi := binary.LittleEndian.Uint32(payload[off:])
				bmLen := uint64(binary.LittleEndian.Uint32(payload[off+4:]))
				off += 8
				if i > 0 && hi <= prevHi {
					releaseEpochs(epochs)
					return nil, ErrCorruptOrdinalSet
				}
				prevHi = hi
				if bmLen == 0 || bmLen > uint64(len(payload)-off) {
					releaseEpochs(epochs)
					return nil, ErrCorruptOrdinalSet
				}
				bm, err := decodeBitmapDirectMode(payload[off:off+int(bmLen)], fresh)
				if err != nil {
					releaseEpochs(epochs)
					return nil, err
				}
				if memSize := bm.MemSize(); memSize < 0 || uint64(memSize) > maxTotalMaterializedBytes-totalBytes {
					releaseBitmap(bm)
					releaseEpochs(epochs)
					return nil, ErrOrdinalSetMemoryLimit
				} else {
					totalBytes += uint64(memSize)
				}
				off += int(bmLen)
				c := bm.Count()
				if c == 0 {
					releaseBitmap(bm)
					releaseEpochs(epochs)
					return nil, ErrCorruptOrdinalSet
				}
				total += c
				epochs = append(epochs, epochBitmap{hi32: hi, bm: bm})
			}
			if off != len(payload) || total <= maxSmallSorted || (len(epochs) == 1 && epochs[0].hi32 == 0) {
				releaseEpochs(epochs)
				return nil, ErrCorruptOrdinalSet
			}
			s := AcquireSet()
			s.setEpochsTake(epochs, total)
			return s, nil
		}
		s, err := decodeEpochs(false)
		if errors.Is(err, ErrOrdinalSetMemoryLimit) {
			// Preloaded pooled bitmaps retain prior backing capacity across
			// goaring.Decode calls. Retry once with fresh bitmaps while
			// preserving the exact same aggregate memory limit.
			return decodeEpochs(true)
		}
		return s, err

	default:
		return nil, ErrCorruptOrdinalSet
	}
}

// decodeBitmapDirect decodes a single portable Roaring bitmap directly into a
// non-nil ordinalset-pooled *goaring.Bitmap, bypassing goaring's scratch and
// opening pools (Guardrail 2).
func decodeBitmapDirect(data []byte) (*goaring.Bitmap, error) {
	return decodeBitmapDirectMode(data, false)
}

func decodeBitmapDirectMode(data []byte, fresh bool) (*goaring.Bitmap, error) {
	if err := checkEncodedDecodeLimit(is32BitPlatform, len(data)); err != nil {
		return nil, err
	}
	var dst *goaring.Bitmap
	if fresh {
		dst = new(goaring.Bitmap)
	} else {
		dst = acquireBitmap()
	}
	r := bytes.NewReader(data)
	out, err := goaring.Decode(dst, r)
	if err != nil || out == nil || r.Len() != 0 {
		if !fresh {
			releaseBitmap(dst)
		}
		return nil, ErrCorruptOrdinalSet
	}
	if err := checkBitmapMemLimit(out); err != nil {
		if !fresh {
			releaseBitmap(out)
		}
		return nil, err
	}
	return out, nil
}
