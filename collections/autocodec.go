package collections

import (
	"fmt"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/typedcolumn"
)

// CompressionGoal expresses a high-level semantic compression intent shared
// across value-log row storage, typed-column AutoCodec, and L0->L1 compaction.
type CompressionGoal = backenddb.CompressionGoal

const (
	CompressionGoalAuto         = backenddb.CompressionGoalAuto
	CompressionGoalBalanced     = backenddb.CompressionGoalBalanced
	CompressionGoalWriteSpeed   = backenddb.CompressionGoalWriteSpeed
	CompressionGoalReadLatency  = backenddb.CompressionGoalReadLatency
	CompressionGoalStorageDense = backenddb.CompressionGoalStorageDense
	CompressionGoalOff          = backenddb.CompressionGoalOff
)

// CompressionBalanceProfile selects a semantic compression balance profile
// shared across value logs, outer leaves, WAL, and typed columnar storage.
type CompressionBalanceProfile = backenddb.CompressionBalanceProfile

const (
	CompressionBalanceAuto                       = backenddb.CompressionBalanceAuto
	CompressionBalanceFastestPreferSpeed         = backenddb.CompressionBalanceFastestPreferSpeed
	CompressionBalanceReadLatency                = backenddb.CompressionBalanceReadLatency
	CompressionBalanceBalancedPreferFast         = backenddb.CompressionBalanceBalancedPreferFast
	CompressionBalanceBalanced                   = backenddb.CompressionBalanceBalanced
	CompressionBalanceReadHeavyFullSection       = backenddb.CompressionBalanceReadHeavyFullSection
	CompressionBalanceBestCompressionBoundedSlow = backenddb.CompressionBalanceBestCompressionBoundedSlow
	CompressionBalanceOff                        = backenddb.CompressionBalanceOff
)

// ParseCompressionBalanceProfile parses a canonical CompressionBalanceProfile
// name or documented alias.
func ParseCompressionBalanceProfile(raw string) (CompressionBalanceProfile, error) {
	return backenddb.ParseCompressionBalanceProfile(raw)
}

// AutoCodecTier selects the columnar storage lifecycle tier used when resolving
// CompressionGoal in EncodeAutoBlock.
type AutoCodecTier uint8

const (
	// AutoCodecTierDefault uses single-tier defaults for CompressionGoal.
	AutoCodecTierDefault AutoCodecTier = iota
	// AutoCodecTierL0 targets hot L0 columnar ingest.
	AutoCodecTierL0
	// AutoCodecTierL1 targets warm/settled L1 columnar compaction.
	AutoCodecTierL1
	// AutoCodecTierCold targets cold archival columnar compaction.
	AutoCodecTierCold
)

func (t AutoCodecTier) String() string {
	switch t {
	case AutoCodecTierDefault:
		return "default"
	case AutoCodecTierL0:
		return "l0"
	case AutoCodecTierL1:
		return "l1"
	case AutoCodecTierCold:
		return "cold"
	default:
		return fmt.Sprintf("auto_codec_tier_%d", t)
	}
}

func toInternalAutoCodecTier(tier AutoCodecTier) (compresspolicy.LifecycleTier, error) {
	switch tier {
	case AutoCodecTierDefault:
		return compresspolicy.TierGen0ColumnL0, nil
	case AutoCodecTierL0:
		return compresspolicy.TierGen0ColumnL0, nil
	case AutoCodecTierL1:
		return compresspolicy.TierGen1ColumnL1, nil
	case AutoCodecTierCold:
		return compresspolicy.TierColdCompact, nil
	default:
		return 0, fmt.Errorf("collections: unsupported autocodec tier %d", tier)
	}
}

// AutoBlockCodec identifies the wire-stable block compression codec chosen by
// EncodeAutoBlock and accepted by DecodeAutoBlock.
type AutoBlockCodec uint8

const (
	// AutoBlockCodecRaw stores the payload uncompressed.
	AutoBlockCodecRaw AutoBlockCodec = 0
	// AutoBlockCodecMinLZ stores the payload as a MinLZ block.
	AutoBlockCodecMinLZ AutoBlockCodec = 1
	// AutoBlockCodecZSTD stores the payload as a ZSTD frame.
	AutoBlockCodecZSTD AutoBlockCodec = 2
)

func (c AutoBlockCodec) String() string {
	switch c {
	case AutoBlockCodecRaw:
		return "raw"
	case AutoBlockCodecMinLZ:
		return "minlz"
	case AutoBlockCodecZSTD:
		return "zstd"
	default:
		return fmt.Sprintf("auto_block_codec_%d", c)
	}
}

// AutoCodecProfile selects the throughput-vs-density tradeoff used by
// EncodeAutoBlock.
type AutoCodecProfile uint8

const (
	// AutoCodecBalanced is the default profile (balanced speed and density).
	AutoCodecBalanced AutoCodecProfile = 0
	// AutoCodecSpeed prioritizes throughput and skips ZSTD when MinLZ already
	// achieves strong compression.
	AutoCodecSpeed AutoCodecProfile = 1
	// AutoCodecDensity prioritizes compressed size using ZSTD
	// SpeedBetterCompression and lower ZSTD extra-savings thresholds.
	AutoCodecDensity AutoCodecProfile = 2
)

func (p AutoCodecProfile) String() string {
	switch p {
	case AutoCodecBalanced:
		return "balanced"
	case AutoCodecSpeed:
		return "speed"
	case AutoCodecDensity:
		return "density"
	default:
		return fmt.Sprintf("auto_codec_profile_%d", p)
	}
}

const (
	// DefaultAutoCodecMinCompressBytes is the minimum raw payload length
	// eligible for compression; smaller payloads stay AutoBlockCodecRaw.
	DefaultAutoCodecMinCompressBytes = typedcolumn.DefaultAutoCodecMinCompressBytes
	// DefaultAutoCodecMinSavingsRatio requires a compressed payload to shrink
	// the raw block by at least 5% before replacing Raw.
	DefaultAutoCodecMinSavingsRatio = typedcolumn.DefaultAutoCodecMinSavingsRatio
	// DefaultAutoCodecBalancedZSTDExtraSavingsRatio is the default ZSTD
	// extra-savings threshold over MinLZ for AutoCodecBalanced.
	DefaultAutoCodecBalancedZSTDExtraSavingsRatio = typedcolumn.DefaultAutoCodecBalancedZSTDExtraSavingsRatio
	// DefaultAutoCodecSpeedZSTDExtraSavingsRatio is the default ZSTD
	// extra-savings threshold over MinLZ for AutoCodecSpeed.
	DefaultAutoCodecSpeedZSTDExtraSavingsRatio = typedcolumn.DefaultAutoCodecSpeedZSTDExtraSavingsRatio
	// DefaultAutoCodecDensityZSTDExtraSavingsRatio is the default ZSTD
	// extra-savings threshold over MinLZ for AutoCodecDensity.
	DefaultAutoCodecDensityZSTDExtraSavingsRatio = typedcolumn.DefaultAutoCodecDensityZSTDExtraSavingsRatio
	// DefaultAutoCodecMaxDecodeBytes is the default fail-closed raw length cap
	// enforced by DecodeAutoBlock (64 MiB).
	DefaultAutoCodecMaxDecodeBytes = typedcolumn.DefaultAutoCodecMaxDecodeBytes
)

// AutoCodecOptions configures AutoCodec block admission thresholds. Zero-value
// fields fall back to goal/profile defaults.
type AutoCodecOptions struct {
	Profile               AutoCodecProfile
	BalanceProfile        CompressionBalanceProfile
	CompressionGoal       CompressionGoal
	Tier                  AutoCodecTier
	MinCompressBytes      int
	MinSavingsRatio       float64
	ZSTDExtraSavingsRatio float64
	MaxDecodeBytes        int
}

func intentForBalanceProfile(bp CompressionBalanceProfile, tier compresspolicy.LifecycleTier) (compresspolicy.Intent, bool) {
	p := compresspolicy.BalanceProfile(bp)
	if !p.Valid() {
		return compresspolicy.Intent{}, false
	}
	effTier := tier
	switch p {
	case compresspolicy.BalanceOff:
		return compresspolicy.Intent{Goal: compresspolicy.GoalOff, Tier: effTier, BalanceProfile: p}, true
	case compresspolicy.BalanceFastestPreferSpeed:
		if effTier == 0 {
			effTier = compresspolicy.TierGen0ColumnL0
		}
		return compresspolicy.Intent{Goal: compresspolicy.GoalWriteSpeed, Tier: effTier, BalanceProfile: p}, true
	case compresspolicy.BalanceReadLatency:
		if effTier == 0 {
			effTier = compresspolicy.TierGen0ColumnL0
		}
		return compresspolicy.Intent{Goal: compresspolicy.GoalReadLatency, Tier: effTier, BalanceProfile: p}, true
	case compresspolicy.BalanceBalancedPreferFast:
		if effTier == 0 {
			effTier = compresspolicy.TierGen1ColumnL1
		}
		return compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: effTier, BalanceProfile: p}, true
	case compresspolicy.BalanceBalanced:
		if effTier == 0 {
			effTier = compresspolicy.TierGen1WarmRewrite
		}
		return compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: effTier, BalanceProfile: p}, true
	case compresspolicy.BalanceReadHeavyFullSection:
		if effTier == 0 {
			effTier = compresspolicy.TierGen1ColumnL1
		}
		return compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: effTier, BalanceProfile: p}, true
	case compresspolicy.BalanceBestCompressionBoundedSlow:
		if effTier == 0 {
			effTier = compresspolicy.TierColdCompact
		}
		return compresspolicy.Intent{Goal: compresspolicy.GoalStorageDense, Tier: effTier, BalanceProfile: p}, true
	default: // BalanceAuto
		if effTier == 0 {
			effTier = compresspolicy.TierGen0ColumnL0
		}
		return compresspolicy.Intent{Goal: compresspolicy.GoalAuto, Tier: effTier, BalanceProfile: compresspolicy.BalanceAuto}, true
	}
}

func toInternalAutoCodecProfile(profile AutoCodecProfile) (typedcolumn.AutoCodecProfile, error) {
	switch profile {
	case AutoCodecBalanced:
		return typedcolumn.AutoCodecBalanced, nil
	case AutoCodecSpeed:
		return typedcolumn.AutoCodecSpeed, nil
	case AutoCodecDensity:
		return typedcolumn.AutoCodecDensity, nil
	default:
		return 0, fmt.Errorf("collections: unsupported autocodec profile %d", profile)
	}
}

func toInternalAutoBlockCodec(codec AutoBlockCodec) (typedcolumn.Compression, error) {
	switch codec {
	case AutoBlockCodecRaw:
		return typedcolumn.CompressionNone, nil
	case AutoBlockCodecMinLZ:
		return typedcolumn.CompressionMinLZ, nil
	case AutoBlockCodecZSTD:
		return typedcolumn.CompressionZSTD, nil
	default:
		return 0, fmt.Errorf("collections: unsupported auto block codec %d", codec)
	}
}

func fromInternalAutoBlockCodec(codec typedcolumn.Compression) (AutoBlockCodec, error) {
	switch codec {
	case typedcolumn.CompressionNone:
		return AutoBlockCodecRaw, nil
	case typedcolumn.CompressionMinLZ:
		return AutoBlockCodecMinLZ, nil
	case typedcolumn.CompressionZSTD:
		return AutoBlockCodecZSTD, nil
	default:
		return 0, fmt.Errorf("collections: unexpected internal autocodec compression %s", codec)
	}
}

// EncodeAutoBlock selects Raw, MinLZ, or ZSTD for raw using opts and writes the
// encoded payload into dst (reusing dst's backing array when sufficient and
// non-overlapping; if dst overlaps raw, a fresh output buffer is allocated).
func EncodeAutoBlock(dst, raw []byte, opts AutoCodecOptions) (AutoBlockCodec, []byte, error) {
	internalOpts := typedcolumn.AutoCodecOptions{
		MinCompressBytes:      opts.MinCompressBytes,
		MinSavingsRatio:       opts.MinSavingsRatio,
		ZSTDExtraSavingsRatio: opts.ZSTDExtraSavingsRatio,
		MaxDecodeBytes:        opts.MaxDecodeBytes,
	}
	if !opts.BalanceProfile.Valid() {
		return AutoBlockCodecRaw, nil, fmt.Errorf("collections: unsupported autocodec balance profile %d", opts.BalanceProfile)
	}
	if !compresspolicy.CompressionGoal(opts.CompressionGoal).Valid() {
		return AutoBlockCodecRaw, nil, fmt.Errorf("collections: unsupported autocodec compression goal %d", opts.CompressionGoal)
	}
	tier, err := toInternalAutoCodecTier(opts.Tier)
	if err != nil {
		return AutoBlockCodecRaw, nil, err
	}
	profile, err := toInternalAutoCodecProfile(opts.Profile)
	if err != nil {
		return AutoBlockCodecRaw, nil, err
	}
	if opts.CompressionGoal == CompressionGoalOff || opts.BalanceProfile == CompressionBalanceOff {
		internalOpts.HasGoal = true
		internalOpts.Goal = compresspolicy.GoalOff
		internalOpts.Tier = tier
		if opts.BalanceProfile == CompressionBalanceOff {
			internalOpts.BalanceProfile = compresspolicy.BalanceOff
		} else {
			internalOpts.BalanceProfile = compresspolicy.BalanceProfile(opts.BalanceProfile)
		}
	} else if opts.BalanceProfile != CompressionBalanceAuto {
		var bpTier compresspolicy.LifecycleTier
		if opts.Tier != AutoCodecTierDefault {
			bpTier = tier
		}
		intent, ok := intentForBalanceProfile(opts.BalanceProfile, bpTier)
		if !ok {
			return AutoBlockCodecRaw, nil, fmt.Errorf("collections: unsupported autocodec balance profile %d", opts.BalanceProfile)
		}
		internalOpts.HasGoal = true
		internalOpts.Goal = intent.Goal
		internalOpts.Tier = intent.Tier
		internalOpts.BalanceProfile = intent.BalanceProfile
	} else if opts.CompressionGoal != CompressionGoalAuto || opts.Tier != AutoCodecTierDefault {
		internalOpts.HasGoal = true
		internalOpts.Goal = compresspolicy.CompressionGoal(opts.CompressionGoal)
		internalOpts.Tier = tier
	} else {
		internalOpts.Profile = profile
	}
	internalCodec, out, err := typedcolumn.EncodeAutoBlock(dst, raw, internalOpts)
	if err != nil {
		return AutoBlockCodecRaw, nil, err
	}
	pubCodec, err := fromInternalAutoBlockCodec(internalCodec)
	if err != nil {
		return AutoBlockCodecRaw, nil, err
	}
	return pubCodec, out, nil
}

// DecodeAutoBlock decodes a payload produced by EncodeAutoBlock into dst
// (reusing dst's backing array when sufficient and non-overlapping; if dst
// overlaps payload, a fresh output buffer is allocated), failing closed on
// unsupported codecs, negative or oversized rawLen (> maxDecodeBytes), corrupt
// payloads, and decoded length mismatches. When maxDecodeBytes == 0,
// DefaultAutoCodecMaxDecodeBytes (64 MiB) is used.
func DecodeAutoBlock(dst []byte, codec AutoBlockCodec, rawLen int, payload []byte, maxDecodeBytes int) ([]byte, error) {
	internalCodec, err := toInternalAutoBlockCodec(codec)
	if err != nil {
		return nil, err
	}
	return typedcolumn.DecodeAutoBlock(dst, internalCodec, rawLen, payload, maxDecodeBytes)
}
