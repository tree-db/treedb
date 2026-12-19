package compression

import "time"

type Kind uint8

const (
	KindNone Kind = iota
	KindZSTD
)

type Options struct {
	Kind            Kind
	MinBytes        int
	MinSavingsBytes int
	Level           int
}

type TrainConfig struct {
	TrainBytes     int
	DictBytes      int
	MinRecords     int
	MaxRecordBytes int
	SampleStride   int
	DedupWindow    int
	Level          int
	// Optional holdout-competition limits. Zero values resolve to conservative
	// built-in defaults (calibrated in treedb-bench#67 prior to #671).
	MinSavingsRatio      float64
	ExpectedUsefulBytes  uint64
	MaxCopiedSampleBytes uint64
	MaxDictBytes         int
	LossCooldown         time.Duration
	// Deterministic cost modeling (tests/benches only). When >0, overrides
	// encode/decode timing estimates in training evaluation.
	EncodeNsPerRawByte float64
	DecodeNsPerRawByte float64
}
