package compresspolicy

import (
	"math"
	"sync/atomic"
)

// CalibrationMode selects whether EffectiveCosts uses live host EWMA timings
// or exact static descriptor priors (for DST and deterministic replay).
type CalibrationMode uint8

const (
	// CalibrationLiveEWMA adapts encode/decode cost estimates using lock-free
	// atomic EWMA samples observed on the running host.
	CalibrationLiveEWMA CalibrationMode = 0
	// CalibrationDeterministicPriors ignores all wall-clock observations and
	// returns exact static CodecDescriptor priors.
	CalibrationDeterministicPriors CalibrationMode = 1
)

// String returns the canonical snake_case name of m.
func (m CalibrationMode) String() string {
	switch m {
	case CalibrationLiveEWMA:
		return "live_ewma"
	case CalibrationDeterministicPriors:
		return "deterministic_priors"
	default:
		return "unknown"
	}
}

const (
	// CalibratorMinSampleBytes ignores tiny (< 1 KiB) noisy samples.
	CalibratorMinSampleBytes int64 = 1024
	// CalibratorDefaultAlpha is the EWMA smoothing factor for new observations.
	CalibratorDefaultAlpha float64 = 0.2
	// CalibratorMinNsPerKiB clamps absurdly small observations.
	CalibratorMinNsPerKiB float64 = 1.0
	// CalibratorMaxNsPerKiB clamps extreme GC/scheduler outlier spikes (10 ms/KiB).
	CalibratorMaxNsPerKiB float64 = 10_000_000.0
)

type atomicEWMAPair struct {
	encodeBits atomic.Uint64
	decodeBits atomic.Uint64
}

// Calibrator maintains lock-free atomic EWMA (encodeNsPerKiB, decodeNsPerKiB)
// estimates per (CodecDescriptor slot, SizeBucket). Pure Go and WASM-safe.
type Calibrator struct {
	mode atomic.Uint32
	ewma [MaxRegisteredCodecs][2]atomicEWMAPair
}

var defaultCalibrator = NewCalibrator(CalibrationLiveEWMA)

// NewCalibrator constructs a new lock-free Calibrator in mode.
func NewCalibrator(mode CalibrationMode) *Calibrator {
	c := &Calibrator{}
	c.mode.Store(uint32(mode))
	return c
}

// DefaultCalibrator returns the process-wide default Calibrator.
func DefaultCalibrator() *Calibrator {
	return defaultCalibrator
}

// Mode returns the current CalibrationMode of c.
func (c *Calibrator) Mode() CalibrationMode {
	if c == nil {
		return CalibrationDeterministicPriors
	}
	return CalibrationMode(c.mode.Load())
}

// SetMode atomically updates the CalibrationMode of c.
func (c *Calibrator) SetMode(mode CalibrationMode) {
	if c == nil {
		return
	}
	c.mode.Store(uint32(mode))
}

// Reset clears all observed EWMA values so subsequent reads fall back to priors.
func (c *Calibrator) Reset() {
	if c == nil {
		return
	}
	for i := range c.ewma {
		for b := range c.ewma[i] {
			c.ewma[i][b].encodeBits.Store(0)
			c.ewma[i][b].decodeBits.Store(0)
		}
	}
}

func clampNsPerKiB(rawBytes, elapsedNs int64) (float64, bool) {
	if rawBytes < CalibratorMinSampleBytes || elapsedNs <= 0 {
		return 0, false
	}
	nsPerKiB := float64(elapsedNs) * 1024.0 / float64(rawBytes)
	if math.IsNaN(nsPerKiB) || math.IsInf(nsPerKiB, 0) {
		return 0, false
	}
	if nsPerKiB < CalibratorMinNsPerKiB {
		nsPerKiB = CalibratorMinNsPerKiB
	} else if nsPerKiB > CalibratorMaxNsPerKiB {
		nsPerKiB = CalibratorMaxNsPerKiB
	}
	return nsPerKiB, true
}

func updateEWMA(dst *atomic.Uint64, sample float64) {
	for {
		oldBits := dst.Load()
		var next float64
		if oldBits == 0 {
			next = sample
		} else {
			prev := math.Float64frombits(oldBits)
			next = prev*(1.0-CalibratorDefaultAlpha) + sample*CalibratorDefaultAlpha
		}
		if dst.CompareAndSwap(oldBits, math.Float64bits(next)) {
			return
		}
	}
}

// ObserveEncode records one encode timing sample for id using the active registry.
// Samples smaller than CalibratorMinSampleBytes or with non-positive elapsedNs
// are ignored. When c is in CalibrationDeterministicPriors mode, this is a no-op.
func (c *Calibrator) ObserveEncode(id CandidateID, rawBytes int64, elapsedNs int64) {
	c.ObserveEncodeWithRegistry(nil, id, rawBytes, elapsedNs)
}

// ObserveEncodeWithRegistry records one encode timing sample for id using reg
// (or the active registry when reg is nil).
func (c *Calibrator) ObserveEncodeWithRegistry(reg *CodecRegistry, id CandidateID, rawBytes int64, elapsedNs int64) {
	if c == nil || c.Mode() == CalibrationDeterministicPriors {
		return
	}
	sample, ok := clampNsPerKiB(rawBytes, elapsedNs)
	if !ok {
		return
	}
	slot, ok := currentCodecRegistry(reg).SlotFor(id)
	if !ok {
		return
	}
	bucket := SizeBucketForBytes(rawBytes)
	updateEWMA(&c.ewma[slot][bucket].encodeBits, sample)
}

// ObserveDecode records one decode timing sample for id using the active registry.
// Samples smaller than CalibratorMinSampleBytes or with non-positive elapsedNs
// are ignored. When c is in CalibrationDeterministicPriors mode, this is a no-op.
func (c *Calibrator) ObserveDecode(id CandidateID, rawBytes int64, elapsedNs int64) {
	c.ObserveDecodeWithRegistry(nil, id, rawBytes, elapsedNs)
}

// ObserveDecodeWithRegistry records one decode timing sample for id using reg
// (or the active registry when reg is nil).
func (c *Calibrator) ObserveDecodeWithRegistry(reg *CodecRegistry, id CandidateID, rawBytes int64, elapsedNs int64) {
	if c == nil || c.Mode() == CalibrationDeterministicPriors {
		return
	}
	sample, ok := clampNsPerKiB(rawBytes, elapsedNs)
	if !ok {
		return
	}
	slot, ok := currentCodecRegistry(reg).SlotFor(id)
	if !ok {
		return
	}
	bucket := SizeBucketForBytes(rawBytes)
	updateEWMA(&c.ewma[slot][bucket].decodeBits, sample)
}

// EffectiveCosts returns the effective (encodeNsPerKiB, decodeNsPerKiB) for id
// and rawBytes using the active codec registry.
func (c *Calibrator) EffectiveCosts(id CandidateID, rawBytes int64) (encodeNsPerKiB, decodeNsPerKiB float64) {
	return c.EffectiveCostsWithRegistry(nil, id, rawBytes)
}

// EffectiveCostsWithRegistry returns the effective (encodeNsPerKiB, decodeNsPerKiB)
// for id and rawBytes using reg (or the active registry when reg is nil).
// When c is nil or in CalibrationDeterministicPriors mode, returns the exact
// static descriptor priors with zero host-timing nondeterminism.
func (c *Calibrator) EffectiveCostsWithRegistry(reg *CodecRegistry, id CandidateID, rawBytes int64) (encodeNsPerKiB, decodeNsPerKiB float64) {
	r := currentCodecRegistry(reg)
	desc, ok := r.Lookup(id)
	if !ok {
		return 0, 0
	}
	priors := desc.PriorsForBytes(rawBytes)
	enc := priors.PriorEncodeNsPerKiB
	dec := priors.PriorDecodeNsPerKiB

	if c == nil || c.Mode() == CalibrationDeterministicPriors {
		return enc, dec
	}
	slot, ok := r.SlotFor(id)
	if !ok {
		return enc, dec
	}
	bucket := SizeBucketForBytes(rawBytes)
	if bits := c.ewma[slot][bucket].encodeBits.Load(); bits != 0 {
		enc = math.Float64frombits(bits)
	}
	if bits := c.ewma[slot][bucket].decodeBits.Load(); bits != 0 {
		dec = math.Float64frombits(bits)
	}
	return enc, dec
}
