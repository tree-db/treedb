package collections

import (
	"fmt"
	"strings"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/compresspolicy"
)

// RowStoreCompressionMode selects a curated row-store value-log / outer-leaf
// compression configuration for TreeDB collections.
type RowStoreCompressionMode string

const (
	// RowStoreCompressionDefaultLZ4 keeps explicit legacy outer-leaf storage
	// with LZ4 block compression (no forced value pointers, no outer-leaf ZSTD
	// opt-in).
	RowStoreCompressionDefaultLZ4 RowStoreCompressionMode = "default"
	// RowStoreCompressionOuterLeafZSTD stores rows inline in outer leaves
	// (leaf_vlog) compressed with ZSTD block compression.
	RowStoreCompressionOuterLeafZSTD RowStoreCompressionMode = "outer-zstd"
	// RowStoreCompressionOuterLeafDictZSTD stores rows inline in outer leaves
	// (leaf_vlog) compressed with ZSTD dictionary compression.
	RowStoreCompressionOuterLeafDictZSTD RowStoreCompressionMode = "outer-dict-zstd"
	// RowStoreCompressionMicroblockZSTD forces all row payloads into grouped
	// ZSTD-compressed value-log microblocks.
	RowStoreCompressionMicroblockZSTD RowStoreCompressionMode = "microblock-zstd"
	// RowStoreCompressionMicroblockDictZSTD forces all row payloads into grouped
	// dictionary-ZSTD-compressed value-log microblocks.
	RowStoreCompressionMicroblockDictZSTD RowStoreCompressionMode = "microblock-dict-zstd"

	// Semantic CompressionGoal-backed RowStoreCompressionMode values resolved
	// through compresspolicy.ResolveRowStorePreset.
	RowStoreCompressionGoalAuto         RowStoreCompressionMode = "auto"
	RowStoreCompressionGoalBalanced     RowStoreCompressionMode = "balanced"
	RowStoreCompressionGoalWriteSpeed   RowStoreCompressionMode = "write_speed"
	RowStoreCompressionGoalReadLatency  RowStoreCompressionMode = "read_latency"
	RowStoreCompressionGoalStorageDense RowStoreCompressionMode = "storage_dense"
	RowStoreCompressionGoalOff          RowStoreCompressionMode = "off"
)

func compressPolicyDurabilityForMode(d backenddb.DurabilityMode) compresspolicy.DurabilitySensitivity {
	switch d {
	case backenddb.DurabilityWALOffRelaxed:
		return compresspolicy.DurabilityNoFsync
	case backenddb.DurabilityWALOnRelaxed:
		return compresspolicy.DurabilityRelaxed
	default:
		return compresspolicy.DurabilityStrictFsync
	}
}

// ConfigureRowStoreStorageWithGoal applies a semantic CompressionGoal row-store
// compression preset compiled via compresspolicy.ResolveRowStorePreset.
func ConfigureRowStoreStorageWithGoal(opts *backenddb.Options, goal CompressionGoal, targetBlockBytes int) error {
	if opts == nil {
		return fmt.Errorf("collections: nil db options")
	}
	if targetBlockBytes < 0 {
		return fmt.Errorf("collections: invalid target block bytes %d", targetBlockBytes)
	}
	g := compresspolicy.CompressionGoal(goal)
	if !g.Valid() {
		return fmt.Errorf("collections: unsupported row-store compression goal %d", goal)
	}
	opts.ValueLog.ForcePointers = false
	opts.ValueLog.PointerThreshold = 0
	opts.ValueLog.CompressionGoal = goal
	preset := applyRowStorePresetToValueLog(&opts.ValueLog, g, compressPolicyDurabilityForMode(opts.Durability), targetBlockBytes)
	if preset.IndexOuterLeavesInVLog {
		opts.IndexOuterLeavesInValueLog = true
	}
	return nil
}

// ConfigureRowStoreStorage applies a curated row-store storage and compression
// preset to opts. Passing an empty mode resolves via
// compresspolicy.ResolveRowStorePreset using opts.ValueLog.CompressionGoal
// (defaulting to GoalBalanced) and opts.Durability. Explicit legacy
// RowStoreCompressionMode constants preserve their exact legacy behavior.
// When targetBlockBytes > 0, ValueLog.BlockTargetCompressedBytes is set to
// targetBlockBytes.
func ConfigureRowStoreStorage(opts *backenddb.Options, mode RowStoreCompressionMode, targetBlockBytes int) error {
	if opts == nil {
		return fmt.Errorf("collections: nil db options")
	}
	if targetBlockBytes < 0 {
		return fmt.Errorf("collections: invalid target block bytes %d", targetBlockBytes)
	}
	normalized := RowStoreCompressionMode(strings.ToLower(strings.TrimSpace(string(mode))))
	if normalized == "" {
		return ConfigureRowStoreStorageWithGoal(opts, opts.ValueLog.CompressionGoal, targetBlockBytes)
	}

	switch normalized {
	case RowStoreCompressionDefaultLZ4:
		opts.ValueLog.CompressionGoal = CompressionGoalAuto
		opts.ValueLog.ForcePointers = false
		opts.ValueLog.PointerThreshold = 0
		opts.ValueLog.AllowOuterLeafZSTD = false
		opts.ValueLog.Compression = backenddb.ValueLogCompressionBlock
		opts.ValueLog.BlockCodec = backenddb.ValueLogBlockLZ4
		opts.ValueLogIntent.CallerMode = true
		opts.ValueLogIntent.CallerCodec = true
		opts.ValueLogIntent.CallerAllowLeafZSTD = true
		if targetBlockBytes > 0 {
			opts.ValueLog.BlockTargetCompressedBytes = targetBlockBytes
		}
	case RowStoreCompressionOuterLeafZSTD:
		opts.ValueLog.CompressionGoal = CompressionGoalAuto
		opts.IndexOuterLeavesInValueLog = true
		opts.ValueLog.ForcePointers = false
		opts.ValueLog.PointerThreshold = 0
		opts.ValueLog.AllowOuterLeafZSTD = true
		opts.ValueLog.Compression = backenddb.ValueLogCompressionBlock
		opts.ValueLog.BlockCodec = backenddb.ValueLogBlockZSTD
		opts.ValueLogIntent.CallerMode = true
		opts.ValueLogIntent.CallerCodec = true
		opts.ValueLogIntent.CallerAllowLeafZSTD = true
		if targetBlockBytes > 0 {
			opts.ValueLog.BlockTargetCompressedBytes = targetBlockBytes
		}
	case RowStoreCompressionOuterLeafDictZSTD:
		opts.ValueLog.CompressionGoal = CompressionGoalAuto
		opts.IndexOuterLeavesInValueLog = true
		opts.ValueLog.ForcePointers = false
		opts.ValueLog.PointerThreshold = 0
		opts.ValueLog.AllowOuterLeafZSTD = true
		opts.ValueLog.Compression = backenddb.ValueLogCompressionDict
		opts.ValueLog.BlockCodec = backenddb.ValueLogBlockZSTD
		opts.ValueLogIntent.CallerMode = true
		opts.ValueLogIntent.CallerCodec = true
		opts.ValueLogIntent.CallerAllowLeafZSTD = true
		if targetBlockBytes > 0 {
			opts.ValueLog.BlockTargetCompressedBytes = targetBlockBytes
		}
	case RowStoreCompressionMicroblockZSTD:
		opts.ValueLog.CompressionGoal = CompressionGoalAuto
		opts.ValueLog.ForcePointers = true
		opts.ValueLog.PointerThreshold = 1
		opts.ValueLog.Compression = backenddb.ValueLogCompressionBlock
		opts.ValueLog.BlockCodec = backenddb.ValueLogBlockZSTD
		opts.ValueLogIntent.CallerMode = true
		opts.ValueLogIntent.CallerCodec = true
		if targetBlockBytes > 0 {
			opts.ValueLog.BlockTargetCompressedBytes = targetBlockBytes
		}
	case RowStoreCompressionMicroblockDictZSTD:
		opts.ValueLog.CompressionGoal = CompressionGoalAuto
		opts.ValueLog.ForcePointers = true
		opts.ValueLog.PointerThreshold = 1
		opts.ValueLog.Compression = backenddb.ValueLogCompressionDict
		opts.ValueLog.BlockCodec = backenddb.ValueLogBlockZSTD
		opts.ValueLogIntent.CallerMode = true
		opts.ValueLogIntent.CallerCodec = true
		if targetBlockBytes > 0 {
			opts.ValueLog.BlockTargetCompressedBytes = targetBlockBytes
		}
	default:
		if goal, ok := compresspolicy.ParseGoal(string(normalized)); ok {
			return ConfigureRowStoreStorageWithGoal(opts, CompressionGoal(goal), targetBlockBytes)
		}
		return fmt.Errorf("collections: unsupported row-store compression mode %q", mode)
	}
	return nil
}
