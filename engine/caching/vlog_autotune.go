package caching

import (
	"math"

	"treedb.dev/internal/compression"
	"treedb.dev/internal/valuelog"
)

type vlogAutotuneProfile struct {
	DictHash         uint64
	HistoryBytes     int
	K                int
	TotalRatio       float64
	EncodeNsEstimate int64
	AvgSampleBytes   int
	LowConfidence    bool
	GeometryReason   string
}

func (db *DB) valueLogAutotuneSafetyMargin() float64 {
	if db == nil {
		return valuelog.DefaultKeepSafetyMargin
	}
	switch db.valueLogAutotuneOptions.Mode {
	case valuelog.AutotuneAggressive:
		return 0.02
	default:
		return valuelog.DefaultKeepSafetyMargin
	}
}

const (
	defaultPointReadMaxScratchBytes  = 256 << 10
	defaultSequentialMaxScratchBytes = 4 << 20
)

// defaultFrameGeometryMaxScratchBytes returns a finite per-frame scratch budget
// for production ChooseFrameGeometry calls.
func (db *DB) defaultFrameGeometryMaxScratchBytes() int {
	if db != nil && normalizeVlogAutoPolicy(db.valueLogAutoPolicy) == vlogAutoSize {
		return defaultSequentialMaxScratchBytes
	}
	return defaultPointReadMaxScratchBytes
}

// valueLogAutotuneCandidate builds a candidate autotune profile whose grouped
// frame size K is bounded by valuelog.ChooseFrameGeometry (read-amplification,
// decoded-bytes, and scratch limits). Both hot writers and cold rewriters reuse
// the same geometry budget so autotune cannot promote a denser group that
// violates point-read or memory ceilings.
func (db *DB) valueLogAutotuneCandidate(profile *compression.ActiveProfile, k int) *vlogAutotuneProfile {
	if profile == nil {
		return nil
	}
	chosenK := k
	reason := ""
	lowConf := profile.TotalRatio <= 0 || profile.AvgSampleBytes <= 0
	if chosenK > 1 && profile.AvgSampleBytes > 0 {
		incumbentK := 0
		if current, ok := db.valueLogAutotuneLastProfile.Load().(*vlogAutotuneProfile); ok && current != nil {
			incumbentK = current.K
		}
		pointRead := normalizeVlogAutoPolicy(db.valueLogAutoPolicy) != vlogAutoSize
		maxRecords := valuelog.MaxFrameK
		if chosenK > maxRecords {
			maxRecords = chosenK
		}
		geom := valuelog.ChooseFrameGeometry(valuelog.FrameGeometryBudget{
			Records:               maxRecords,
			RawPayloadBytes:       profile.AvgSampleBytes * maxRecords,
			TargetCompressedBytes: db.valueLogBlockTargetBytes,
			ObservedRatio:         profile.TotalRatio,
			Codec:                 db.valueLogBlockCodec,
			PointReadTrace:        pointRead,
			MaxScratchBytes:       db.defaultFrameGeometryMaxScratchBytes(),
			IncumbentK:            incumbentK,
			LowConfidence:         lowConf,
		})
		if geom.K > 0 && geom.K < chosenK {
			chosenK = geom.K
		}
		reason = geom.Reason
	}
	return &vlogAutotuneProfile{
		DictHash:         profile.DictHash,
		HistoryBytes:     profile.HistoryBytes,
		K:                chosenK,
		TotalRatio:       profile.TotalRatio,
		EncodeNsEstimate: profile.EncodeNsEstimate,
		AvgSampleBytes:   profile.AvgSampleBytes,
		LowConfidence:    lowConf,
		GeometryReason:   reason,
	}
}

func (db *DB) valueLogAutotuneScore(profile *vlogAutotuneProfile, ioNsPerStoredByte float64) float64 {
	if profile == nil || profile.TotalRatio <= 0 {
		return 0
	}
	if normalizeVlogAutoPolicy(db.valueLogAutoPolicy) == vlogAutoSize {
		return 1.0 / profile.TotalRatio
	}
	if ioNsPerStoredByte <= 0 {
		return 0
	}
	encodeNsPerRaw := 0.0
	if profile.EncodeNsEstimate > 0 && profile.AvgSampleBytes > 0 {
		encodeNsPerRaw = float64(profile.EncodeNsEstimate) / float64(profile.AvgSampleBytes)
	}
	cost := encodeNsPerRaw + ioNsPerStoredByte*profile.TotalRatio
	if cost <= 0 || math.IsNaN(cost) || math.IsInf(cost, 0) {
		return 0
	}
	return 1.0 / cost
}

func (db *DB) valueLogAutotuneShouldSwitch(candidate *vlogAutotuneProfile, ioNsPerStoredByte float64) bool {
	if db == nil || candidate == nil {
		return false
	}
	opts := db.valueLogAutotuneOptions
	policy := normalizeVlogAutoPolicy(db.valueLogAutoPolicy)
	if opts.Mode == valuelog.AutotuneOff {
		return true
	}
	if candidate.LowConfidence {
		// Retain incumbent when observation confidence is too low to switch.
		if current, _ := db.valueLogAutotuneLastProfile.Load().(*vlogAutotuneProfile); current != nil {
			return false
		}
	}
	if opts.MinDwellFrames > 0 {
		last := db.valueLogAutotuneLastSwitchFrames.Load()
		if last > 0 {
			total := db.valueLogDictFrames.total.Load()
			if total > last && total-last < opts.MinDwellFrames {
				return false
			}
		}
	}
	if opts.MinGainToSwitch > 0 && (policy == vlogAutoSize || ioNsPerStoredByte > 0) {
		current, _ := db.valueLogAutotuneLastProfile.Load().(*vlogAutotuneProfile)
		currentScore := db.valueLogAutotuneScore(current, ioNsPerStoredByte)
		candidateScore := db.valueLogAutotuneScore(candidate, ioNsPerStoredByte)
		if currentScore > 0 && candidateScore > 0 {
			if candidateScore < currentScore*(1+opts.MinGainToSwitch) {
				return false
			}
		}
	}
	return true
}

func (db *DB) valueLogAutotuneRecordSwitch(candidate *vlogAutotuneProfile) {
	if db == nil || candidate == nil {
		return
	}
	db.valueLogAutotuneLastProfile.Store(candidate)
	db.valueLogAutotuneLastSwitchFrames.Store(db.valueLogDictFrames.total.Load())
}
