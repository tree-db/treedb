package typedcolumn

import (
	"fmt"
	"time"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/internal/compresspolicy"
)

const buildCodecMaxWindowBytes = 4 << 20

// BuildCodecCapacity bounds the operation-local, concurrency-one ZSTD encoder
// with window history capped at buildCodecMaxWindowBytes (4 MiB).
// enc_base.ensureHist reserves twice the 4 MiB window; enc_fast has
// 32768 eight-byte hash entries. A 64 KiB block has at most one sequence per
// three input bytes. Fourfold sequence backing covers append growth plus the
// old buffer. Block literals/output, six FSE coders, Huffman tables/four lanes,
// and encoder/channel headers are covered by the explicit fixed terms below.
// Output byte slices belong to the enclosing source-derived image allowance.
func BuildCodecCapacity() uint64 {
	const windowHistory = 2 * buildCodecMaxWindowBytes
	const hashTable = 32768 * 8
	const sequenceGrowth = 4 * ((64<<10)/3 + 1) * 16
	const blockBuffers = 4 * (128 << 10)
	const huffmanBuffers = 8 * (256 << 10)
	const fseAndHeaders = 6*(16<<10) + (64 << 10)
	return windowHistory + hashTable + sequenceGrowth + blockBuffers + huffmanBuffers + fseAndHeaders
}

// BuildCodec borrows the caller's preadmitted construction credit. It owns no
// budget or publication authority. Native construction uses an operation-local
// encoder so a global pool cannot keep its workspace after the receipt closes.
// Switching compresspolicy.ZSTDLevelHint retires/closes the prior encoder
// before opening the new level so at most one encoder workspace is live.
type BuildCodec struct {
	encoder *zstd.Encoder
	level   compresspolicy.ZSTDLevelHint
	hasEnc  bool
}

func (c *BuildCodec) Close() error {
	if c == nil || c.encoder == nil {
		return nil
	}
	encoder := c.encoder
	c.encoder = nil
	c.hasEnc = false
	return encoder.Close()
}

func (c *BuildCodec) encoderForLevel(level compresspolicy.ZSTDLevelHint) (*zstd.Encoder, error) {
	if c.encoder != nil && c.hasEnc && c.level == level {
		return c.encoder, nil
	}
	if c.encoder != nil {
		old := c.encoder
		c.encoder = nil
		c.hasEnc = false
		_ = old.Close()
	}
	zLevel := zstd.SpeedFastest
	switch level {
	case compresspolicy.ZSTDLevelDefault:
		zLevel = zstd.SpeedDefault
	case compresspolicy.ZSTDLevelBetter:
		zLevel = zstd.SpeedBetterCompression
	}
	enc, err := zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zLevel),
		zstd.WithEncoderConcurrency(1),
		zstd.WithEncoderCRC(false),
		zstd.WithWindowSize(buildCodecMaxWindowBytes),
	)
	if err != nil {
		return nil, fmt.Errorf("typedcolumn: build zstd encoder (%s): %w", level, err)
	}
	c.encoder = enc
	c.level = level
	c.hasEnc = true
	return enc, nil
}

func admitCompressionIntoWithCodec(dst, raw []byte, encoding Encoding, compression Compression, codec *BuildCodec) (CompressionSelection, error) {
	return admitCompressionIntoWithCodecAndZSTDLevel(dst, raw, encoding, compression, codec, compresspolicy.ZSTDLevelFastest)
}

func admitCompressionIntoWithCodecAndZSTDLevel(dst, raw []byte, encoding Encoding, compression Compression, codec *BuildCodec, level compresspolicy.ZSTDLevelHint) (CompressionSelection, error) {
	if codec == nil || compression != CompressionZSTD {
		return admitCompressionInto(dst, raw, encoding, compression)
	}
	enc, err := codec.encoderForLevel(level)
	if err != nil {
		return CompressionSelection{}, err
	}
	start := time.Now()
	out := enc.EncodeAll(raw, dst[:0])
	report := CodecReport{Encoding: encoding, RequestedCompression: compression, ActualCompression: compression, RawBytes: len(raw), CompressionAttempted: true, CompressionNanos: time.Since(start).Nanoseconds()}
	if len(out) >= len(raw) {
		report.ActualCompression = CompressionNone
		report.CompressionFallbackReason = "not_smaller"
		report.StoredBytes = len(raw)
		return CompressionSelection{Payload: raw, Actual: CompressionNone, Scratch: out[:0], Report: report}, nil
	}
	report.CompressionKept, report.StoredBytes = true, len(out)
	return CompressionSelection{Payload: out, Actual: compression, Scratch: out, Report: report}, nil
}
