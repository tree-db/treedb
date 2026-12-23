package kv

import (
	"github.com/tree-db/compress/zstd"
	"treedb.dev/engine/db"
	"treedb.dev/internal/compression"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/valuelog"
)

// Re-export key option types/constants so callers can configure TreeDB without
// importing internal packages.

type DurabilityMode = db.DurabilityMode

const (
	DurabilityDurable       = db.DurabilityDurable
	DurabilityWALOnRelaxed  = db.DurabilityWALOnRelaxed
	DurabilityWALOffRelaxed = db.DurabilityWALOffRelaxed
)

type IntegrityMode = db.IntegrityMode

const (
	IntegrityVerify        = db.IntegrityVerify
	IntegritySkipChecksums = db.IntegritySkipChecksums
)

type ValueLogOptions = db.ValueLogOptions
type ValueLogDomainThreshold = db.ValueLogDomainThreshold

type ValueLogCompressionMode = db.ValueLogCompressionMode

const (
	ValueLogCompressionOff   = db.ValueLogCompressionOff
	ValueLogCompressionBlock = db.ValueLogCompressionBlock
	ValueLogCompressionDict  = db.ValueLogCompressionDict
	ValueLogCompressionAuto  = db.ValueLogCompressionAuto
)

type CompressionGoal = db.CompressionGoal

const (
	CompressionGoalAuto         = db.CompressionGoalAuto
	CompressionGoalBalanced     = db.CompressionGoalBalanced
	CompressionGoalWriteSpeed   = db.CompressionGoalWriteSpeed
	CompressionGoalReadLatency  = db.CompressionGoalReadLatency
	CompressionGoalStorageDense = db.CompressionGoalStorageDense
	CompressionGoalOff          = db.CompressionGoalOff
)

type CompressionBalanceProfile = db.CompressionBalanceProfile

const (
	CompressionBalanceAuto                       = db.CompressionBalanceAuto
	CompressionBalanceFastestPreferSpeed         = db.CompressionBalanceFastestPreferSpeed
	CompressionBalanceReadLatency                = db.CompressionBalanceReadLatency
	CompressionBalanceBalancedPreferFast         = db.CompressionBalanceBalancedPreferFast
	CompressionBalanceBalanced                   = db.CompressionBalanceBalanced
	CompressionBalanceReadHeavyFullSection       = db.CompressionBalanceReadHeavyFullSection
	CompressionBalanceBestCompressionBoundedSlow = db.CompressionBalanceBestCompressionBoundedSlow
	CompressionBalanceOff                        = db.CompressionBalanceOff
)

type CompressionCalibrationMode = db.CompressionCalibrationMode

const (
	CompressionCalibrationLiveEWMA            = db.CompressionCalibrationLiveEWMA
	CompressionCalibrationDeterministicPriors = db.CompressionCalibrationDeterministicPriors
)

type CompressionPolicyConfig = db.CompressionPolicyConfig

// ParseCompressionBalanceProfile parses a canonical CompressionBalanceProfile
// name or documented alias (case-insensitive, allowing "_" or "-" separators).
func ParseCompressionBalanceProfile(raw string) (CompressionBalanceProfile, error) {
	return db.ParseCompressionBalanceProfile(raw)
}

type ValueLogBlockCodec = db.ValueLogBlockCodec

const (
	ValueLogBlockAuto   = db.ValueLogBlockAuto
	ValueLogBlockSnappy = db.ValueLogBlockSnappy
	ValueLogBlockLZ4    = db.ValueLogBlockLZ4
	ValueLogBlockZSTD   = db.ValueLogBlockZSTD
	ValueLogBlockMinLZ  = db.ValueLogBlockMinLZ
)

type ValueLogAutoPolicy = db.ValueLogAutoPolicy

const (
	ValueLogAutoThroughput = db.ValueLogAutoThroughput
	ValueLogAutoBalanced   = db.ValueLogAutoBalanced
	ValueLogAutoSize       = db.ValueLogAutoSize
)

type ValueLogDictClassMode = db.ValueLogDictClassMode

const (
	ValueLogDictClassSingle         = db.ValueLogDictClassSingle
	ValueLogDictClassSplitOuterLeaf = db.ValueLogDictClassSplitOuterLeaf
)

type ValueLogGenerationPolicy = db.ValueLogGenerationPolicy
type ValueLogGenerationConfig = db.ValueLogGenerationConfig

const (
	ValueLogGenerationDefault     = db.ValueLogGenerationDefault
	ValueLogGenerationOff         = db.ValueLogGenerationOff
	ValueLogGenerationHotWarmCold = db.ValueLogGenerationHotWarmCold
)

// Value-log compression autotune types (re-exported from internal packages so
// callers can configure Options without importing internal/).

type AutotuneMode = valuelog.AutotuneMode

const (
	AutotuneUnset      = valuelog.AutotuneUnset
	AutotuneOff        = valuelog.AutotuneOff
	AutotuneMedium     = valuelog.AutotuneMedium
	AutotuneAggressive = valuelog.AutotuneAggressive
)

type AutotuneOptions = valuelog.AutotuneOptions

// Dictionary training/lookup helpers for value-log compression.
type TrainConfig = compression.TrainConfig
type DictLookup = valuelog.DictLookup

// Zstd encoder levels (for dict-compressed value-log frames).
type ZSTDEncoderLevel = zstd.EncoderLevel

const (
	ZSTDLevelFastest = zstd.SpeedFastest
	ZSTDLevelDefault = zstd.SpeedDefault
	ZSTDLevelBetter  = zstd.SpeedBetterCompression
	ZSTDLevelBest    = zstd.SpeedBestCompression
)

// Tier-3 compress-then-encrypt frame cipher types and helpers.
type EncryptionKeyRing = crypto.KeyRing
type StaticKeyRing = crypto.StaticKeyRing

var (
	NewStaticKeyRing         = crypto.NewStaticKeyRing
	NewSingleKeyRing         = crypto.NewSingleKeyRing
	ErrMissingKeyRing        = crypto.ErrMissingKeyRing
	ErrEncryptionKeyNotFound = crypto.ErrKeyNotFound
	ErrAuthFailed            = crypto.ErrAuthFailed
	ErrInvalidEncryptionKey  = crypto.ErrInvalidKey
)
