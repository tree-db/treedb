package valuelog

import (
	"errors"
	"fmt"
	"sync"

	"github.com/pierrec/lz4/v4"
	"github.com/tree-db/compress/s2"
	"github.com/tree-db/compress/zstd"
	"github.com/tree-db/minlz"
	"treedb.dev/internal/limits"
)

// BlockCodec identifies non-dictionary value-log frame compression codecs.
type BlockCodec uint8

const (
	BlockCodecNone BlockCodec = iota
	BlockCodecSnappy
	BlockCodecLZ4
	BlockCodecZSTD
	BlockCodecZSTDByteSplit4
	BlockCodecMinLZ
)

// UnsupportedBlockCodecError reports an unknown per-frame block codec ID.
type UnsupportedBlockCodecError struct {
	CodecID uint8
}

func (e UnsupportedBlockCodecError) Error() string {
	return fmt.Sprintf("valuelog: unsupported block codec id %d", e.CodecID)
}

func normalizeBlockCodec(codec BlockCodec) BlockCodec {
	switch codec {
	case BlockCodecSnappy, BlockCodecLZ4, BlockCodecZSTD, BlockCodecZSTDByteSplit4, BlockCodecMinLZ:
		return codec
	default:
		return BlockCodecSnappy
	}
}

func normalizeDictCodec(codec BlockCodec) BlockCodec {
	if codec == BlockCodecLZ4 {
		return BlockCodecLZ4
	}
	return BlockCodecNone
}

const (
	blockZstdSmallMaxBytes = 256 << 10
	// MinLZSIMDMinBytes is the minimum raw payload length that uses MinLZ's
	// SIMD-dict (pivco) stream (matching MinLZ's 64 KiB SIMD crossover).
	// Smaller payloads — including single 4 KiB pages and grouped K<=8 (~32.8 KiB)
	// leaf_vlog frames — use scalar LevelFastest so cold reads avoid rebuilding
	// pivco tables on decode while keeping MinLZ's compression ratio and
	// wire-format compatibility.
	MinLZSIMDMinBytes      = 64 << 10
	blockMinLZSIMDMinBytes = MinLZSIMDMinBytes
)

// MinLZEncodeLevel returns the calibrated MinLZ encode level for a raw payload
// of rawLen bytes: scalar LevelFastest below MinLZSIMDMinBytes (64 KiB), and
// LevelFastestSIMD at or above 64 KiB.
func MinLZEncodeLevel(rawLen int) int {
	if rawLen < MinLZSIMDMinBytes {
		return minlz.LevelFastest
	}
	return minlz.LevelFastestSIMD
}

// EncodeMinLZAuto encodes raw into dst using MinLZ with the calibrated 64 KiB
// SIMD crossover (scalar LevelFastest for <64 KiB, LevelFastestSIMD for
// >=64 KiB). dst is resized or grown to minlz.MaxEncodedLen(len(raw)) as needed.
// Returns minlz.ErrTooLarge when len(raw) exceeds minlz.MaxBlockSize.
func EncodeMinLZAuto(dst, raw []byte) ([]byte, error) {
	need := minlz.MaxEncodedLen(len(raw))
	if need < 0 {
		return nil, minlz.ErrTooLarge
	}
	if cap(dst) < need {
		dst = make([]byte, need)
	} else {
		dst = dst[:need]
	}
	return minlz.Encode(dst, raw, MinLZEncodeLevel(len(raw)))
}

func blockMinLZEncodeLevel(rawLen int) int {
	return MinLZEncodeLevel(rawLen)
}

const blockZstdLevelCount = 4

func normalizeBlockZSTDLevel(level zstd.EncoderLevel) zstd.EncoderLevel {
	switch level {
	case zstd.SpeedFastest, zstd.SpeedDefault, zstd.SpeedBetterCompression, zstd.SpeedBestCompression:
		return level
	default:
		return zstd.SpeedFastest
	}
}

func blockZSTDLevelIndex(level zstd.EncoderLevel) int {
	switch level {
	case zstd.SpeedDefault:
		return 1
	case zstd.SpeedBetterCompression:
		return 2
	case zstd.SpeedBestCompression:
		return 3
	default:
		return 0
	}
}

var (
	blockZstdEncoderPools      [blockZstdLevelCount]sync.Pool
	blockZstdSmallEncoderPools [blockZstdLevelCount]sync.Pool
)

func newBlockZstdEncoder(window int) (*zstd.Encoder, error) {
	return newBlockZstdEncoderWithLevel(window, zstd.SpeedFastest)
}

func newBlockZstdEncoderWithLevel(window int, level zstd.EncoderLevel) (*zstd.Encoder, error) {
	return zstd.NewWriter(nil,
		zstd.WithEncoderLevel(normalizeBlockZSTDLevel(level)),
		zstd.WithWindowSize(window),
		zstd.WithEncoderConcurrency(1),
		zstd.WithEncoderCRC(false),
	)
}

func getBlockZstdEncoder() (*zstd.Encoder, error) {
	return getBlockZstdEncoderWithLevel(zstd.SpeedFastest)
}

func putBlockZstdEncoder(enc *zstd.Encoder) {
	putBlockZstdEncoderWithLevel(zstd.SpeedFastest, enc)
}

func getBlockZstdEncoderWithLevel(level zstd.EncoderLevel) (*zstd.Encoder, error) {
	level = normalizeBlockZSTDLevel(level)
	idx := blockZSTDLevelIndex(level)
	if v := blockZstdEncoderPools[idx].Get(); v != nil {
		if enc, ok := v.(*zstd.Encoder); ok && enc != nil {
			return enc, nil
		}
	}
	return newBlockZstdEncoderWithLevel(1<<20, level)
}

func putBlockZstdEncoderWithLevel(level zstd.EncoderLevel, enc *zstd.Encoder) {
	if enc == nil {
		return
	}
	idx := blockZSTDLevelIndex(normalizeBlockZSTDLevel(level))
	blockZstdEncoderPools[idx].Put(enc)
}

func getBlockZstdSmallEncoderWithLevel(level zstd.EncoderLevel) (*zstd.Encoder, error) {
	level = normalizeBlockZSTDLevel(level)
	idx := blockZSTDLevelIndex(level)
	if v := blockZstdSmallEncoderPools[idx].Get(); v != nil {
		if enc, ok := v.(*zstd.Encoder); ok && enc != nil {
			return enc, nil
		}
	}
	return newBlockZstdEncoderWithLevel(blockZstdSmallMaxBytes, level)
}

func putBlockZstdSmallEncoderWithLevel(level zstd.EncoderLevel, enc *zstd.Encoder) {
	if enc == nil {
		return
	}
	idx := blockZSTDLevelIndex(normalizeBlockZSTDLevel(level))
	blockZstdSmallEncoderPools[idx].Put(enc)
}

// blockCodecScratch holds per-writer/preparer codec state. It is intentionally
// caller-owned and not safe for concurrent use.
type blockCodecScratch struct {
	lz4Compressor      *lz4.Compressor
	zstdSmallEnc       *zstd.Encoder
	zstdSmallExtraEncs [blockZstdLevelCount - 1]*zstd.Encoder
	splitScratch       []byte
	planeScratch       []byte
}

func (s *blockCodecScratch) zstdSmall(level zstd.EncoderLevel) (*zstd.Encoder, error) {
	if s == nil {
		return nil, nil
	}
	level = normalizeBlockZSTDLevel(level)
	idx := blockZSTDLevelIndex(level)
	if idx == 0 {
		if s.zstdSmallEnc == nil {
			enc, err := getBlockZstdSmallEncoderWithLevel(level)
			if err != nil {
				return nil, err
			}
			s.zstdSmallEnc = enc
		}
		return s.zstdSmallEnc, nil
	}
	slot := idx - 1
	if s.zstdSmallExtraEncs[slot] == nil {
		enc, err := getBlockZstdSmallEncoderWithLevel(level)
		if err != nil {
			return nil, err
		}
		s.zstdSmallExtraEncs[slot] = enc
	}
	return s.zstdSmallExtraEncs[slot], nil
}

func (s *blockCodecScratch) hasRetained() bool {
	if s == nil {
		return false
	}
	if s.lz4Compressor != nil || s.zstdSmallEnc != nil || cap(s.splitScratch) > 0 || cap(s.planeScratch) > 0 {
		return true
	}
	for i := range s.zstdSmallExtraEncs {
		if s.zstdSmallExtraEncs[i] != nil {
			return true
		}
	}
	return false
}

func (s *blockCodecScratch) release() {
	if s == nil {
		return
	}
	if s.zstdSmallEnc != nil {
		putBlockZstdSmallEncoderWithLevel(zstd.SpeedFastest, s.zstdSmallEnc)
	}
	if s.zstdSmallExtraEncs[0] != nil {
		putBlockZstdSmallEncoderWithLevel(zstd.SpeedDefault, s.zstdSmallExtraEncs[0])
	}
	if s.zstdSmallExtraEncs[1] != nil {
		putBlockZstdSmallEncoderWithLevel(zstd.SpeedBetterCompression, s.zstdSmallExtraEncs[1])
	}
	*s = blockCodecScratch{}
}

func (s *blockCodecScratch) lz4() *lz4.Compressor {
	if s == nil {
		return nil
	}
	if s.lz4Compressor == nil {
		s.lz4Compressor = &lz4.Compressor{}
	}
	return s.lz4Compressor
}

func encodeBlockPayload(codec BlockCodec, raw []byte, dst []byte) ([]byte, error) {
	return encodeBlockPayloadWithScratch(codec, raw, dst, nil)
}

// ensureBlockEncodeScratch pre-sizes dst so codecs that require a worst-case
// output buffer (Snappy, LZ4, MinLZ) keep their backing slice on the caller's
// scratch field even when encodeBlockPayloadWithScratch returns errEncodedTooLarge.
func ensureBlockEncodeScratch(dst []byte, codec BlockCodec, rawLen int) []byte {
	if rawLen <= 0 {
		return dst[:0]
	}
	var need int
	switch normalizeBlockCodec(codec) {
	case BlockCodecSnappy:
		need = s2.MaxEncodedLen(rawLen)
	case BlockCodecLZ4:
		need = lz4.CompressBlockBound(rawLen)
	case BlockCodecMinLZ:
		need = minlz.MaxEncodedLen(rawLen)
	default:
		return dst[:0]
	}
	if need > 0 && cap(dst) < need {
		dst = make([]byte, 0, need)
	}
	return dst[:0]
}

func encodeBlockPayloadWithScratch(codec BlockCodec, raw []byte, dst []byte, scratch *blockCodecScratch) ([]byte, error) {
	return encodeBlockPayloadWithLevelAndScratch(codec, zstd.SpeedFastest, raw, dst, scratch)
}

func encodeBlockPayloadWithLevelAndScratch(codec BlockCodec, zstdLevel zstd.EncoderLevel, raw []byte, dst []byte, scratch *blockCodecScratch) ([]byte, error) {
	if len(raw) == 0 {
		if dst == nil {
			return nil, nil
		}
		return dst[:0], nil
	}
	switch normalizeBlockCodec(codec) {
	case BlockCodecSnappy:
		need := s2.MaxEncodedLen(len(raw))
		if len(dst) < need {
			if cap(dst) < need {
				dst = make([]byte, need)
			} else {
				dst = dst[:need]
			}
		} else {
			dst = dst[:need]
		}
		return s2.EncodeSnappy(dst, raw), nil
	case BlockCodecLZ4:
		bound := lz4.CompressBlockBound(len(raw))
		if cap(dst) < bound {
			dst = make([]byte, bound)
		}
		dst = dst[:bound]
		var (
			n   int
			err error
		)
		if scratch != nil {
			n, err = scratch.lz4().CompressBlock(raw, dst)
		} else {
			n, err = lz4.CompressBlock(raw, dst, nil)
		}
		if err != nil {
			return nil, err
		}
		if n <= 0 {
			return nil, errEncodedTooLarge
		}
		return dst[:n], nil
	case BlockCodecZSTD:
		level := normalizeBlockZSTDLevel(zstdLevel)
		if len(raw) <= blockZstdSmallMaxBytes {
			if scratch != nil {
				enc, err := scratch.zstdSmall(level)
				if err != nil {
					return nil, err
				}
				return enc.EncodeAll(raw, dst[:0]), nil
			}
			enc, err := getBlockZstdSmallEncoderWithLevel(level)
			if err != nil {
				return nil, err
			}
			defer putBlockZstdSmallEncoderWithLevel(level, enc)
			return enc.EncodeAll(raw, dst[:0]), nil
		}
		enc, err := getBlockZstdEncoderWithLevel(level)
		if err != nil {
			return nil, err
		}
		defer putBlockZstdEncoderWithLevel(level, enc)
		return enc.EncodeAll(raw, dst[:0]), nil
	case BlockCodecZSTDByteSplit4:
		mode := detectByteSplit4Mode(raw)
		rot1 := mode == byteSplit4Rot1
		return encodeByteSplit4PayloadWithScratch(raw, dst, rot1, scratch)
	case BlockCodecMinLZ:
		out, err := EncodeMinLZAuto(dst, raw)
		if err != nil {
			if errors.Is(err, minlz.ErrTooLarge) {
				return nil, errEncodedTooLarge
			}
			return nil, err
		}
		return out, nil
	default:
		return nil, UnsupportedBlockCodecError{CodecID: uint8(codec)}
	}
}

func decodeBlockPayload(codecID uint8, payload []byte, rawLen uint32, dst []byte) ([]byte, error) {
	if rawLen == 0 {
		if len(payload) != 0 {
			return nil, ErrCorrupt
		}
		return dst[:0], nil
	}
	switch BlockCodec(codecID) {
	case BlockCodecSnappy:
		need := int(rawLen)
		decodedLen, err := s2.DecodedLen(payload)
		if err != nil {
			return nil, err
		}
		if decodedLen != need {
			return nil, ErrCorrupt
		}
		if cap(dst) < need {
			dst = make([]byte, need)
		} else {
			dst = dst[:need]
		}
		out, err := s2.Decode(dst, payload)
		if err != nil {
			return nil, err
		}
		if uint32(len(out)) != rawLen {
			return nil, ErrCorrupt
		}
		return out, nil
	case BlockCodecLZ4:
		if cap(dst) < int(rawLen) {
			dst = make([]byte, int(rawLen))
		} else {
			dst = dst[:int(rawLen)]
		}
		n, err := lz4.UncompressBlock(payload, dst)
		if err != nil {
			return nil, err
		}
		if n != int(rawLen) {
			return nil, ErrCorrupt
		}
		return dst[:n], nil
	case BlockCodecZSTD:
		needCap := zstdDecodeDstCap(rawLen)
		if cap(dst) < int(rawLen) {
			dst = make([]byte, 0, needCap)
		} else if cap(dst) >= needCap {
			dst = dst[:0:needCap]
		} else {
			dst = dst[:0:int(rawLen)]
		}
		dec, err := getNoDictDecoder()
		if err != nil {
			return nil, err
		}
		defer putNoDictDecoder(dec)
		out, err := dec.DecodeAll(payload, dst)
		if err != nil {
			return nil, err
		}
		if uint32(len(out)) != rawLen {
			return nil, ErrCorrupt
		}
		return out, nil
	case BlockCodecZSTDByteSplit4:
		return decodeByteSplit4Payload(payload, rawLen, dst)
	case BlockCodecMinLZ:
		need := int(rawLen)
		isMLZ, decodedLen, err := minlz.IsMinLZ(payload)
		if err != nil || !isMLZ || decodedLen != need {
			return nil, ErrCorrupt
		}
		if cap(dst) < need {
			dst = make([]byte, need)
		} else {
			dst = dst[:need]
		}
		out, err := minlz.Decode(dst, payload)
		if err != nil {
			return nil, ErrCorrupt
		}
		if uint32(len(out)) != rawLen {
			return nil, ErrCorrupt
		}
		return out, nil
	default:
		return nil, UnsupportedBlockCodecError{CodecID: codecID}
	}
}

func encodeDictLZ4PayloadWithScratch(raw, dict, dst []byte, scratch *blockCodecScratch) ([]byte, error) {
	if len(raw) == 0 {
		if dst == nil {
			return nil, nil
		}
		return dst[:0], nil
	}
	if len(dict) == 0 {
		return nil, ErrMissingDict
	}
	bound := lz4.CompressBlockBound(len(raw))
	if cap(dst) < bound {
		dst = make([]byte, bound)
	}
	dst = dst[:bound]
	var (
		n   int
		err error
	)
	if scratch != nil {
		n, err = scratch.lz4().CompressBlockWithDict(raw, dst, dict)
	} else {
		n, err = lz4.CompressBlockWithDict(raw, dst, dict)
	}
	if err != nil {
		return nil, err
	}
	if n <= 0 {
		return nil, errEncodedTooLarge
	}
	return dst[:n], nil
}

func decodeDictLZ4Payload(payload, dict []byte, rawLen uint32, dst []byte) ([]byte, error) {
	if len(dict) == 0 {
		return nil, ErrMissingDict
	}
	if rawLen == 0 {
		if len(payload) != 0 {
			return nil, ErrCorrupt
		}
		return dst[:0], nil
	}
	if limits.MaxRecordSize > 0 && int64(rawLen) > limits.MaxRecordSize {
		return nil, ErrRecordTooLarge
	}
	if cap(dst) < int(rawLen) {
		dst = make([]byte, int(rawLen))
	} else {
		dst = dst[:int(rawLen)]
	}
	n, err := lz4.UncompressBlockWithDict(payload, dst, dict)
	if err != nil {
		return nil, err
	}
	if n != int(rawLen) {
		return nil, ErrCorrupt
	}
	return dst[:n], nil
}
