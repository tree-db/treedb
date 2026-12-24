package collections

import (
	"fmt"
	"slices"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

const prepRowDefaultValueLogTargetCompressedBytes = 32 << 10

// NewProjectedColumnSidecarConfig builds a canonical Hybrid HTAP
// ColumnStoreConfig that retains full JSON documents in the primary B+Tree
// (for single-seek Get(_id) and parallel row scans) while maintaining typed
// column parts and aggregate metadata sidecars for analytical queries.
func NewProjectedColumnSidecarConfig(
	columns []ColumnStoreColumn,
	sortKey []ColumnSortKey,
	aggregates []ColumnAggregateMetadata,
) *ColumnStoreConfig {
	return NewProjectedColumnSidecarConfigForFormat(DocumentFormatJSON, columns, sortKey, aggregates)
}

// NewProjectedColumnSidecarConfigForFormat builds a canonical row-primary
// projected column sidecar ColumnStoreConfig for the requested primary
// DocumentFormat (JSON, template-v1, or BSON).
func NewProjectedColumnSidecarConfigForFormat(
	format DocumentFormat,
	columns []ColumnStoreColumn,
	sortKey []ColumnSortKey,
	aggregates []ColumnAggregateMetadata,
) *ColumnStoreConfig {
	encoding, err := fullRetainedPayloadEncodingForDocumentFormat(format)
	if err != nil {
		encoding = ColumnRetainedPayloadEncodingJSON
	}
	return &ColumnStoreConfig{
		Enabled:                       true,
		Columns:                       slices.Clone(columns),
		SortKey:                       slices.Clone(sortKey),
		AggregateMetadata:             cloneColumnAggregateMetadata(aggregates),
		RetainedPayload:               ColumnRetainedPayloadFull,
		RetainedPayloadEncoding:       encoding,
		Reconstruction:                ColumnReconstructionRetainedPayloadAndColumns,
		CompressionPolicy:             TypedColumnTieredAutoCodec,
		TypedColumnCompression:        ColumnStoreTypedColumnCompressionAuto,
		TypedColumnSectionCompression: ColumnStoreTypedColumnCompressionAuto,
		AssetManager: &ColumnAssetManagerConfig{
			Kind: ColumnAssetManagerValueLogShaped,
		},
		Locator: &ColumnLocatorConfig{
			Strategy: ColumnLocatorStrategyRoot,
		},
	}
}

func backendValueLogCompressionMode(mode compresspolicy.CompressionMode) backenddb.ValueLogCompressionMode {
	switch mode {
	case compresspolicy.ModeOff:
		return backenddb.ValueLogCompressionOff
	case compresspolicy.ModeBlock:
		return backenddb.ValueLogCompressionBlock
	case compresspolicy.ModeDict:
		return backenddb.ValueLogCompressionDict
	case compresspolicy.ModeAuto:
		return backenddb.ValueLogCompressionAuto
	default:
		return 0
	}
}

func backendValueLogBlockCodec(codec valuelog.BlockCodec) backenddb.ValueLogBlockCodec {
	switch codec {
	case valuelog.BlockCodecSnappy:
		return backenddb.ValueLogBlockSnappy
	case valuelog.BlockCodecLZ4:
		return backenddb.ValueLogBlockLZ4
	case valuelog.BlockCodecZSTD, valuelog.BlockCodecZSTDByteSplit4:
		return backenddb.ValueLogBlockZSTD
	case valuelog.BlockCodecMinLZ:
		return backenddb.ValueLogBlockMinLZ
	default:
		return backenddb.ValueLogBlockMinLZ
	}
}

func backendValueLogAutoPolicy(policy compresspolicy.AutoPolicy) backenddb.ValueLogAutoPolicy {
	switch policy {
	case compresspolicy.AutoPolicyThroughput:
		return backenddb.ValueLogAutoThroughput
	case compresspolicy.AutoPolicySize:
		return backenddb.ValueLogAutoSize
	default:
		return backenddb.ValueLogAutoBalanced
	}
}

func applyRowStorePresetToValueLog(
	vlog *backenddb.ValueLogOptions,
	goal compresspolicy.CompressionGoal,
	durability compresspolicy.DurabilitySensitivity,
	targetCompressedBytes int,
) compresspolicy.RowStoreStoragePreset {
	preset := compresspolicy.ResolveRowStorePreset(goal, durability)
	vlog.Compression = backendValueLogCompressionMode(preset.Mode)
	if preset.Mode != compresspolicy.ModeOff {
		vlog.BlockCodec = backendValueLogBlockCodec(preset.BlockCodec)
		vlog.AutoPolicy = backendValueLogAutoPolicy(preset.AutoPolicy)
	}
	vlog.AllowOuterLeafZSTD = preset.AllowOuterLeafZSTD
	switch {
	case targetCompressedBytes > 0:
		vlog.BlockTargetCompressedBytes = targetCompressedBytes
	case preset.TargetBlockBytes > 0:
		vlog.BlockTargetCompressedBytes = preset.TargetBlockBytes
	case preset.Mode != compresspolicy.ModeOff:
		vlog.BlockTargetCompressedBytes = prepRowDefaultValueLogTargetCompressedBytes
	default:
		vlog.BlockTargetCompressedBytes = 0
	}
	return preset
}

// ConfigureRowGroupValueLog configures ValueLogOptions for packed grouped
// value-log row micro-blocks with pointer-only B+Tree leaves. When no explicit
// legacy Compression mode is pinned, codec selection resolves via
// compresspolicy.ResolveRowStorePreset using vlog.CompressionGoal (defaulting
// to GoalBalanced when CompressionGoalAuto).
func ConfigureRowGroupValueLog(vlog *backenddb.ValueLogOptions, targetCompressedBytes int) {
	if vlog == nil {
		return
	}
	vlog.ForcePointers = true
	vlog.PointerThreshold = 1
	if vlog.CompressionGoal != CompressionGoalAuto {
		applyRowStorePresetToValueLog(vlog, compresspolicy.CompressionGoal(vlog.CompressionGoal), compresspolicy.DurabilityNoFsync, targetCompressedBytes)
		return
	}
	if vlog.Compression == 0 {
		applyRowStorePresetToValueLog(vlog, compresspolicy.GoalBalanced, compresspolicy.DurabilityNoFsync, targetCompressedBytes)
		return
	}
	if targetCompressedBytes <= 0 {
		targetCompressedBytes = prepRowDefaultValueLogTargetCompressedBytes
	}
	vlog.BlockTargetCompressedBytes = targetCompressedBytes
	if vlog.Compression == backenddb.ValueLogCompressionAuto && vlog.AutoPolicy == 0 {
		vlog.AutoPolicy = backenddb.ValueLogAutoSize
	}
}

// ConfigureRowGroupValueLogWithGoal configures ValueLogOptions for packed
// grouped value-log row micro-blocks governed by a semantic CompressionGoal.
// It uses DurabilityStrictFsync by default; callers that know the DB's
// DurabilityMode should prefer ConfigureRowGroupValueLogWithGoalAndDurability.
func ConfigureRowGroupValueLogWithGoal(vlog *backenddb.ValueLogOptions, goal CompressionGoal, targetCompressedBytes int) error {
	return ConfigureRowGroupValueLogWithGoalAndDurability(vlog, goal, backenddb.DurabilityDurable, targetCompressedBytes)
}

// ConfigureRowGroupValueLogWithGoalAndDurability configures ValueLogOptions
// for packed grouped value-log row micro-blocks using the caller's real DB
// DurabilityMode.
func ConfigureRowGroupValueLogWithGoalAndDurability(vlog *backenddb.ValueLogOptions, goal CompressionGoal, durability backenddb.DurabilityMode, targetCompressedBytes int) error {
	if vlog == nil {
		return nil
	}
	g := compresspolicy.CompressionGoal(goal)
	if !g.Valid() {
		return fmt.Errorf("collections: unsupported row-group compression goal %d", goal)
	}
	vlog.ForcePointers = true
	vlog.PointerThreshold = 1
	vlog.CompressionGoal = goal
	applyRowStorePresetToValueLog(vlog, g, compressPolicyDurabilityForMode(durability), targetCompressedBytes)
	return nil
}
