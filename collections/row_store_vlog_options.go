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
// compression preset to opts.
//
// Precedence:
//  1. Validation runs on a copy before mutating opts; any error leaves *opts
//     completely unchanged.
//  2. CompressionGoalAuto preserves inherited Auto intent (ValueLogCompressionAuto
//     when unset, ValueLogBlockAuto when unset, no hidden concrete codec or
//     dictionary-training ban) and honors any caller-specified Compression,
//     BlockCodec, DictTrain.TrainBytes, or BlockTargetCompressedBytes.
//  3. Explicit non-Auto goals (balanced, write_speed, read_latency,
//     storage_dense, off) resolve via compresspolicy.ResolveRowStorePreset.
//  4. When targetBlockBytes > 0, ValueLog.BlockTargetCompressedBytes is set to
//     targetBlockBytes.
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
	next := *opts
	next.ValueLog.CompressionGoal = goal
	if goal == CompressionGoalAuto {
		next.ValueLog.ForcePointers = false
		next.ValueLog.PointerThreshold = 0
		if next.ValueLog.Compression == 0 {
			next.ValueLog.Compression = backenddb.ValueLogCompressionAuto
		}
		if targetBlockBytes > 0 {
			next.ValueLog.BlockTargetCompressedBytes = targetBlockBytes
		}
		*opts = next
		return nil
	}
	next.ValueLog.ForcePointers = false
	next.ValueLog.PointerThreshold = 0
	preset := applyRowStorePresetToValueLog(&next.ValueLog, g, compressPolicyDurabilityForMode(next.Durability), targetBlockBytes)
	if preset.IndexOuterLeavesInVLog {
		next.IndexOuterLeavesInValueLog = true
	}
	*opts = next
	return nil
}

// ConfigureRowStoreStorage applies a curated row-store storage and compression
// preset to opts.
//
// Precedence:
//  1. Validation runs on a copy before mutating opts; any error leaves *opts
//     completely unchanged.
//  2. Empty mode ("") delegates to ConfigureRowStoreStorageWithGoal using
//     opts.ValueLog.CompressionGoal so empty mode and explicit goal selection
//     (including "auto") share identical pointer-placement and inheritance
//     semantics (clearing ForcePointers and PointerThreshold while preserving
//     Auto intent, caller Compression/BlockCodec, DictTrain.TrainBytes, and
//     BlockTargetCompressedBytes).
//  3. Explicit legacy RowStoreCompressionMode constants preserve their exact
//     behavior and compatibility aliases.
//  4. Semantic goal strings ("auto", "balanced", "write_speed", "read_latency",
//     "storage_dense", "off") delegate to ConfigureRowStoreStorageWithGoal.
//  5. When targetBlockBytes > 0, ValueLog.BlockTargetCompressedBytes is set to
//     targetBlockBytes.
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

	next := *opts
	clearMicroblockAutoPolicy := func() {
		if next.ValueLog.ForcePointers && next.ValueLog.AutoPolicy == backenddb.ValueLogAutoSize {
			next.ValueLog.AutoPolicy = 0
			next.ValueLogIntent.CallerPolicy = false
		}
	}
	switch normalized {
	case RowStoreCompressionDefaultLZ4:
		clearMicroblockAutoPolicy()
		next.ValueLog.CompressionGoal = CompressionGoalAuto
		next.ValueLog.ForcePointers = false
		next.ValueLog.PointerThreshold = 0
		next.ValueLog.AllowOuterLeafZSTD = false
		next.ValueLog.Compression = backenddb.ValueLogCompressionBlock
		next.ValueLog.BlockCodec = backenddb.ValueLogBlockLZ4
		next.ValueLogIntent.CallerMode = true
		next.ValueLogIntent.CallerCodec = true
		next.ValueLogIntent.CallerAllowLeafZSTD = true
		if targetBlockBytes > 0 {
			next.ValueLog.BlockTargetCompressedBytes = targetBlockBytes
		}
	case RowStoreCompressionOuterLeafZSTD:
		clearMicroblockAutoPolicy()
		next.ValueLog.CompressionGoal = CompressionGoalAuto
		next.IndexOuterLeavesInValueLog = true
		next.ValueLog.ForcePointers = false
		next.ValueLog.PointerThreshold = 0
		next.ValueLog.AllowOuterLeafZSTD = true
		next.ValueLog.Compression = backenddb.ValueLogCompressionBlock
		next.ValueLog.BlockCodec = backenddb.ValueLogBlockZSTD
		next.ValueLogIntent.CallerMode = true
		next.ValueLogIntent.CallerCodec = true
		next.ValueLogIntent.CallerAllowLeafZSTD = true
		if targetBlockBytes > 0 {
			next.ValueLog.BlockTargetCompressedBytes = targetBlockBytes
		}
	case RowStoreCompressionOuterLeafDictZSTD:
		clearMicroblockAutoPolicy()
		next.ValueLog.CompressionGoal = CompressionGoalAuto
		next.IndexOuterLeavesInValueLog = true
		next.ValueLog.ForcePointers = false
		next.ValueLog.PointerThreshold = 0
		next.ValueLog.AllowOuterLeafZSTD = true
		next.ValueLog.Compression = backenddb.ValueLogCompressionDict
		next.ValueLog.BlockCodec = backenddb.ValueLogBlockZSTD
		next.ValueLogIntent.CallerMode = true
		next.ValueLogIntent.CallerCodec = true
		next.ValueLogIntent.CallerAllowLeafZSTD = true
		if targetBlockBytes > 0 {
			next.ValueLog.BlockTargetCompressedBytes = targetBlockBytes
		}
	case RowStoreCompressionMicroblockZSTD:
		next.ValueLog.CompressionGoal = CompressionGoalAuto
		next.ValueLog.ForcePointers = true
		next.ValueLog.PointerThreshold = 1
		next.ValueLog.Compression = backenddb.ValueLogCompressionBlock
		next.ValueLog.BlockCodec = backenddb.ValueLogBlockZSTD
		next.ValueLog.AutoPolicy = backenddb.ValueLogAutoSize
		next.ValueLogIntent.CallerMode = true
		next.ValueLogIntent.CallerCodec = true
		next.ValueLogIntent.CallerPolicy = true
		if targetBlockBytes > 0 {
			next.ValueLog.BlockTargetCompressedBytes = targetBlockBytes
		}
	case RowStoreCompressionMicroblockDictZSTD:
		next.ValueLog.CompressionGoal = CompressionGoalAuto
		next.ValueLog.ForcePointers = true
		next.ValueLog.PointerThreshold = 1
		next.ValueLog.Compression = backenddb.ValueLogCompressionDict
		next.ValueLog.BlockCodec = backenddb.ValueLogBlockZSTD
		next.ValueLog.AutoPolicy = backenddb.ValueLogAutoSize
		next.ValueLogIntent.CallerMode = true
		next.ValueLogIntent.CallerCodec = true
		next.ValueLogIntent.CallerPolicy = true
		if targetBlockBytes > 0 {
			next.ValueLog.BlockTargetCompressedBytes = targetBlockBytes
		}
	default:
		if goal, ok := compresspolicy.ParseGoal(string(normalized)); ok {
			return ConfigureRowStoreStorageWithGoal(opts, CompressionGoal(goal), targetBlockBytes)
		}
		return fmt.Errorf("collections: unsupported row-store compression mode %q", mode)
	}
	*opts = next
	return nil
}
