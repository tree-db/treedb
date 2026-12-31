package collections

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/typedcolumn"
)

const (
	typedColumnBenchmarkCompressionEnv           = "TREEDB_COLUMN_STORE_TYPED_COMPRESSION"
	typedColumnBenchmarkSectionCompressionEnv    = "TREEDB_COLUMN_STORE_TYPED_SECTION_COMPRESSION"
	typedColumnBenchmarkLocatorCompressionEnv    = "TREEDB_COLUMN_STORE_TYPED_LOCATOR_COMPRESSION"
	typedColumnBenchmarkDictionaryCompressionEnv = "TREEDB_COLUMN_STORE_TYPED_DICTIONARY_COMPRESSION"
	typedColumnBenchmarkPruningCompressionEnv    = "TREEDB_COLUMN_STORE_TYPED_PRUNING_COMPRESSION"
	typedColumnBenchmarkInt64EncodingEnv         = "TREEDB_COLUMN_STORE_TYPED_INT64_ENCODING"
	typedColumnBenchmarkRowsPerGranuleEnv        = "TREEDB_COLUMN_STORE_TYPED_ROWS_PER_GRANULE"
	typedColumnBenchmarkAdaptiveEnabledEnv       = "TREEDB_COLUMN_STORE_TYPED_ADAPTIVE_ENABLED"
	typedColumnBenchmarkAdaptiveTargetBytesEnv   = "TREEDB_COLUMN_STORE_TYPED_ADAPTIVE_TARGET_BYTES"
	typedColumnBenchmarkAdaptiveMinRowsEnv       = "TREEDB_COLUMN_STORE_TYPED_ADAPTIVE_MIN_ROWS"
	typedColumnBenchmarkAdaptiveMaxRowsEnv       = "TREEDB_COLUMN_STORE_TYPED_ADAPTIVE_MAX_ROWS"
)

func typedColumnPublicationAdapterOptionsFromConfig(cfg ColumnStoreConfig, partID uint64, fields []TypedStorageField, sortKey []ColumnSortKey) (typedColumnAdapterOptions, error) {
	return typedColumnPublicationAdapterOptionsFromConfigWithCompactionZSTD(cfg, partID, fields, sortKey, false)
}

func typedColumnPublicationAdapterOptionsFromConfigWithCompactionZSTD(cfg ColumnStoreConfig, partID uint64, fields []TypedStorageField, sortKey []ColumnSortKey, allowCompactionZSTD bool) (typedColumnAdapterOptions, error) {
	return typedColumnPublicationAdapterOptionsFromConfigWithCompactionZSTDAndVectorIndexFields(cfg, partID, fields, sortKey, allowCompactionZSTD, nil)
}

func typedColumnPublicationAdapterOptionsFromConfigWithCompactionZSTDAndVectorIndexFields(cfg ColumnStoreConfig, partID uint64, fields []TypedStorageField, sortKey []ColumnSortKey, allowCompactionZSTD bool, vectorIndexFields map[string]struct{}) (typedColumnAdapterOptions, error) {
	opts := typedColumnAdapterOptions{
		Collection:             "",
		Namespace:              cfg.AssetManager.Namespace,
		SchemaVersion:          uint32(cfg.SchemaHash),
		PartID:                 partID,
		Fields:                 fields,
		SortKey:                sortKey,
		VectorIndexFields:      vectorIndexFields,
		IncludeRetainedLocator: columnStoreUsesImplicitRetainedLocator(cfg),
	}
	if err := applyTypedColumnProductionCompressionPolicy(cfg, allowCompactionZSTD, &opts); err != nil {
		return typedColumnAdapterOptions{}, err
	}
	if err := applyTypedColumnBenchmarkPolicyFromEnv(cfg, &opts); err != nil {
		return typedColumnAdapterOptions{}, err
	}
	return opts, nil
}

func typedColumnAutoCodecProfileForSpec(spec compresspolicy.ColumnarCodecSpec) typedcolumn.AutoCodecProfile {
	switch compresspolicy.ColumnarSpecProfileName(spec) {
	case "speed":
		return typedcolumn.AutoCodecSpeed
	case "density":
		return typedcolumn.AutoCodecDensity
	default:
		return typedcolumn.AutoCodecBalanced
	}
}

func resolveTypedColumnBalanceIntent(cfg ColumnStoreConfig) (compresspolicy.Intent, compresspolicy.BalanceProfile, error) {
	if !cfg.BalanceProfile.Valid() {
		return compresspolicy.Intent{}, compresspolicy.BalanceAuto, fmt.Errorf("%w: invalid balance_profile %d", errTypedColumnProductionLayoutUnsupported, cfg.BalanceProfile)
	}
	goal := compresspolicy.CompressionGoal(cfg.CompressionGoal)
	if !goal.Valid() {
		return compresspolicy.Intent{}, compresspolicy.BalanceAuto, fmt.Errorf("%w: invalid compression_goal %d", errTypedColumnProductionLayoutUnsupported, cfg.CompressionGoal)
	}
	if cfg.AutoCodecProfile != "" {
		if _, err := typedcolumn.ParseAutoCodecProfile(cfg.AutoCodecProfile); err != nil {
			return compresspolicy.Intent{}, compresspolicy.BalanceAuto, fmt.Errorf("%w: invalid auto_codec_profile %q: %v", errTypedColumnProductionLayoutUnsupported, cfg.AutoCodecProfile, err)
		}
	}
	if cfg.BalanceProfile != CompressionBalanceAuto {
		var tier compresspolicy.LifecycleTier
		if cfg.CompressionPolicy == TypedColumnTieredAutoCodec &&
			cfg.BalanceProfile != CompressionBalanceBalancedPreferFast &&
			cfg.BalanceProfile != CompressionBalanceBalanced &&
			cfg.BalanceProfile != CompressionBalanceBestCompressionBoundedSlow &&
			cfg.BalanceProfile != CompressionBalanceReadHeavyFullSection {
			tier = compresspolicy.TierGen0ColumnL0
		}
		intent, ok := intentForBalanceProfile(cfg.BalanceProfile, tier)
		if !ok {
			return compresspolicy.Intent{}, compresspolicy.BalanceAuto, fmt.Errorf("%w: invalid balance_profile %d", errTypedColumnProductionLayoutUnsupported, cfg.BalanceProfile)
		}
		return intent, compresspolicy.BalanceProfile(cfg.BalanceProfile), nil
	}
	if cfg.CompressionGoal != CompressionGoalAuto {
		tier := compresspolicy.TierGen1ColumnL1
		if cfg.CompressionPolicy == TypedColumnTieredAutoCodec {
			tier = compresspolicy.TierGen0ColumnL0
		}
		intent := compresspolicy.Intent{Goal: goal, Tier: tier}
		bp, _ := compresspolicy.ResolveBalanceObjective(intent, compresspolicy.SectionRoleDataGranule)
		return intent, bp, nil
	}
	if cfg.CompressionPolicy == TypedColumnTieredAutoCodec {
		// L0 ingest under TypedColumnTieredAutoCodec bridges to compresspolicy
		// TierGen0ColumnL0 (fast MinLZ-biased). L1 compaction clears
		// CompressionPolicy on its prep config so it resolves TierGen1ColumnL1.
		intent := compresspolicy.Intent{
			Goal: compresspolicy.GoalBalanced,
			Tier: compresspolicy.TierGen0ColumnL0,
		}
		bp, _ := compresspolicy.ResolveBalanceObjective(intent, compresspolicy.SectionRoleDataGranule)
		return intent, bp, nil
	}
	intent, ok := compresspolicy.ColumnarProfileIntent(cfg.AutoCodecProfile)
	if !ok {
		return compresspolicy.Intent{}, compresspolicy.BalanceAuto, fmt.Errorf("%w: invalid auto_codec_profile %q", errTypedColumnProductionLayoutUnsupported, cfg.AutoCodecProfile)
	}
	bp, _ := compresspolicy.ResolveBalanceObjective(intent, compresspolicy.SectionRoleDataGranule)
	return intent, bp, nil
}

func resolveTypedColumnPolicyStamp(cfg ColumnStoreConfig) (typedcolumn.ColumnPartImagePolicyStamp, error) {
	intent, bp, err := resolveTypedColumnBalanceIntent(cfg)
	if err != nil {
		return typedcolumn.ColumnPartImagePolicyStamp{}, err
	}
	return typedcolumn.ColumnPartImagePolicyStamp{
		Present:     true,
		ProfileCode: bp.Code5Bit(),
		TierCode:    uint8(intent.Tier) & 0x7,
	}, nil
}

func resolveTypedColumnAutoCodecIntent(cfg ColumnStoreConfig) (compresspolicy.Intent, error) {
	intent, _, err := resolveTypedColumnBalanceIntent(cfg)
	return intent, err
}

func typedColumnAdapterAllowsFSSTDictionaries(opts typedColumnAdapterOptions) bool {
	if opts.DefaultCompressionSet && opts.DefaultCompression == typedcolumn.CompressionNone && !opts.AutoCodec {
		return false
	}
	// Avoid expensive multi-generation FSST dictionary training on fast L0
	// ingest or write-speed-focused tiers; L1 compaction and balanced/dense
	// tiers remain eligible.
	ao := opts.AutoCodecOptions
	if opts.SectionAutoCodec && ao.Tier == 0 && opts.SectionAutoCodecOptions.Tier != 0 {
		ao = opts.SectionAutoCodecOptions
	}
	if ao.Tier == compresspolicy.TierGen0ColumnL0 ||
		ao.Goal == compresspolicy.GoalWriteSpeed ||
		ao.Goal == compresspolicy.GoalOff ||
		ao.BalanceProfile == compresspolicy.BalanceFastestPreferSpeed ||
		ao.BalanceProfile == compresspolicy.BalanceOff {
		return false
	}
	return true
}

func resolveTypedColumnAutoCodecOptions(cfg ColumnStoreConfig) (typedcolumn.AutoCodecOptions, error) {
	intent, err := resolveTypedColumnAutoCodecIntent(cfg)
	if err != nil {
		return typedcolumn.AutoCodecOptions{}, err
	}
	spec := compresspolicy.ResolveColumnarSpec(intent, 0)
	return typedcolumn.AutoCodecOptions{
		Profile:        typedColumnAutoCodecProfileForSpec(spec),
		BalanceProfile: intent.BalanceProfile,
		HasGoal:        true,
		Goal:           intent.Goal,
		Tier:           intent.Tier,
	}, nil
}

func applyTypedColumnProductionCompressionPolicy(cfg ColumnStoreConfig, allowCompactionZSTD bool, opts *typedColumnAdapterOptions) error {
	if opts == nil {
		return nil
	}
	if !cfg.BalanceProfile.Valid() {
		return fmt.Errorf("%w: invalid balance_profile %d", errTypedColumnProductionLayoutUnsupported, cfg.BalanceProfile)
	}
	if !compresspolicy.CompressionGoal(cfg.CompressionGoal).Valid() {
		return fmt.Errorf("%w: invalid compression_goal %d", errTypedColumnProductionLayoutUnsupported, cfg.CompressionGoal)
	}
	// BalanceOff / GoalOff disables all typed-column and section compression
	// without ever forcing compaction ZSTD.
	if cfg.BalanceProfile == CompressionBalanceOff || cfg.CompressionGoal == CompressionGoalOff {
		opts.DefaultCompression = typedcolumn.CompressionNone
		opts.DefaultCompressionSet = true
		opts.DefaultCompressionOnlySupported = true
		opts.AutoCodec = false
		opts.AutoCodecOptions = typedcolumn.AutoCodecOptions{}
		opts.SectionCompression = typedcolumn.CompressionNone
		opts.SectionCompressionSet = true
		opts.SectionAutoCodec = false
		opts.SectionAutoCodecOptions = typedcolumn.AutoCodecOptions{}
		opts.PolicyStamp = typedcolumn.ColumnPartImagePolicyStamp{}
		return nil
	}
	// Tiered/policy-driven compaction routes through AutoCodec Pareto
	// evaluation rather than forcing blind ZSTD when MinLZ already satisfies
	// the policy margin.
	if (cfg.BalanceProfile != CompressionBalanceAuto || cfg.CompressionGoal != CompressionGoalAuto || cfg.CompressionPolicy == TypedColumnTieredAutoCodec) && allowCompactionZSTD {
		allowCompactionZSTD = false
		if cfg.TypedColumnCompression == "" || cfg.TypedColumnCompression == ColumnStoreTypedColumnCompressionZSTD {
			cfg.TypedColumnCompression = ColumnStoreTypedColumnCompressionAuto
		}
		if cfg.TypedColumnSectionCompression != ColumnStoreTypedColumnCompressionNone {
			cfg.TypedColumnSectionCompression = ColumnStoreTypedColumnCompressionAuto
		}
	}

	var resolvedAutoOpts typedcolumn.AutoCodecOptions
	var resolvedStamp typedcolumn.ColumnPartImagePolicyStamp
	autoOptsResolved := false
	resolveAutoOpts := func() (typedcolumn.AutoCodecOptions, typedcolumn.ColumnPartImagePolicyStamp, error) {
		if autoOptsResolved {
			return resolvedAutoOpts, resolvedStamp, nil
		}
		ao, err := resolveTypedColumnAutoCodecOptions(cfg)
		if err != nil {
			return typedcolumn.AutoCodecOptions{}, typedcolumn.ColumnPartImagePolicyStamp{}, err
		}
		st, err := resolveTypedColumnPolicyStamp(cfg)
		if err != nil {
			return typedcolumn.AutoCodecOptions{}, typedcolumn.ColumnPartImagePolicyStamp{}, err
		}
		resolvedAutoOpts = ao
		resolvedStamp = st
		autoOptsResolved = true
		return resolvedAutoOpts, resolvedStamp, nil
	}

	if allowCompactionZSTD {
		opts.DefaultCompression = typedcolumn.CompressionZSTD
		opts.DefaultCompressionSet = true
		opts.DefaultCompressionOnlySupported = true
		opts.AutoCodec = false
		opts.AutoCodecOptions = typedcolumn.AutoCodecOptions{}
		opts.PolicyStamp = typedcolumn.ColumnPartImagePolicyStamp{}
	} else {
		canonicalComp, err := canonicalColumnStoreTypedColumnCompression("typed_column_compression", cfg.TypedColumnCompression)
		if err != nil {
			return err
		}
		if canonicalComp == ColumnStoreTypedColumnCompressionAuto {
			autoOpts, stamp, err := resolveAutoOpts()
			if err != nil {
				return err
			}
			opts.DefaultCompression = typedcolumn.CompressionNone
			opts.DefaultCompressionSet = false
			opts.DefaultCompressionOnlySupported = true
			opts.AutoCodec = true
			opts.AutoCodecOptions = autoOpts
			opts.PolicyStamp = stamp
		} else {
			compression, err := parseColumnStoreTypedColumnCompression("typed_column_compression", canonicalComp)
			if err != nil {
				return err
			}
			opts.DefaultCompression = compression
			opts.DefaultCompressionSet = true
			opts.DefaultCompressionOnlySupported = true
			opts.AutoCodec = false
			opts.AutoCodecOptions = typedcolumn.AutoCodecOptions{}
			opts.PolicyStamp = typedcolumn.ColumnPartImagePolicyStamp{}
		}
	}

	canonicalSection, err := canonicalColumnStoreTypedColumnCompression("typed_column_section_compression", cfg.TypedColumnSectionCompression)
	if err != nil {
		return err
	}
	if allowCompactionZSTD {
		if canonicalSection == ColumnStoreTypedColumnCompressionNone {
			opts.SectionCompression = typedcolumn.CompressionNone
		} else {
			opts.SectionCompression = typedcolumn.CompressionZSTD
		}
		opts.SectionCompressionSet = true
		opts.SectionAutoCodec = false
		opts.SectionAutoCodecOptions = typedcolumn.AutoCodecOptions{}
	} else if canonicalSection == ColumnStoreTypedColumnCompressionAuto {
		autoOpts, stamp, err := resolveAutoOpts()
		if err != nil {
			return err
		}
		opts.SectionCompression = typedcolumn.CompressionNone
		opts.SectionCompressionSet = false
		opts.SectionAutoCodec = true
		opts.SectionAutoCodecOptions = autoOpts
		if !opts.PolicyStamp.Present {
			opts.PolicyStamp = stamp
		}
	} else {
		sectionCompression, err := parseColumnStoreTypedColumnCompression("typed_column_section_compression", canonicalSection)
		if err != nil {
			return err
		}
		opts.SectionCompression = sectionCompression
		opts.SectionCompressionSet = true
		opts.SectionAutoCodec = false
		opts.SectionAutoCodecOptions = typedcolumn.AutoCodecOptions{}
	}
	return nil
}

func applyTypedColumnBenchmarkPolicyFromEnv(cfg ColumnStoreConfig, opts *typedColumnAdapterOptions) error {
	if opts == nil {
		return nil
	}
	active := false
	if raw, ok := os.LookupEnv(typedColumnBenchmarkCompressionEnv); ok {
		compression, set, err := parseTypedColumnBenchmarkCompression(raw)
		if err != nil {
			return err
		}
		if set {
			opts.DefaultCompression = compression
			opts.DefaultCompressionSet = true
			opts.DefaultCompressionOnlySupported = false
			opts.AutoCodec = false
			opts.AutoCodecOptions = typedcolumn.AutoCodecOptions{}
			opts.SectionCompression = compression
			opts.SectionCompressionSet = true
			opts.SectionAutoCodec = false
			opts.SectionAutoCodecOptions = typedcolumn.AutoCodecOptions{}
			active = true
		}
	}
	if raw, ok := os.LookupEnv(typedColumnBenchmarkSectionCompressionEnv); ok {
		compression, set, err := parseTypedColumnBenchmarkCompression(raw)
		if err != nil {
			return err
		}
		if set {
			opts.SectionCompression = compression
			opts.SectionCompressionSet = true
			opts.SectionAutoCodec = false
			opts.SectionAutoCodecOptions = typedcolumn.AutoCodecOptions{}
			active = true
		}
	}
	if raw, ok := os.LookupEnv(typedColumnBenchmarkLocatorCompressionEnv); ok {
		compression, set, err := parseTypedColumnBenchmarkCompression(raw)
		if err != nil {
			return err
		}
		if set {
			opts.LocatorSectionCompression = compression
			opts.LocatorSectionCompressionSet = true
			active = true
		}
	}
	if raw, ok := os.LookupEnv(typedColumnBenchmarkDictionaryCompressionEnv); ok {
		compression, set, err := parseTypedColumnBenchmarkCompression(raw)
		if err != nil {
			return err
		}
		if set {
			opts.DictionarySectionCompression = compression
			opts.DictionarySectionCompressionSet = true
			active = true
		}
	}
	if raw, ok := os.LookupEnv(typedColumnBenchmarkPruningCompressionEnv); ok {
		compression, set, err := parseTypedColumnBenchmarkCompression(raw)
		if err != nil {
			return err
		}
		if set {
			opts.PruningSectionCompression = compression
			opts.PruningSectionCompressionSet = true
			active = true
		}
	}
	if raw, ok := os.LookupEnv(typedColumnBenchmarkInt64EncodingEnv); ok {
		encoding, set, err := parseTypedColumnBenchmarkInt64Encoding(raw)
		if err != nil {
			return err
		}
		if set {
			opts.Int64Encoding = encoding
			opts.Int64EncodingSet = true
			active = true
		}
	}
	if raw, ok := os.LookupEnv(typedColumnBenchmarkRowsPerGranuleEnv); ok && strings.TrimSpace(raw) != "" {
		rows, err := parsePositiveTypedColumnBenchmarkInt(typedColumnBenchmarkRowsPerGranuleEnv, raw)
		if err != nil {
			return err
		}
		opts.RowsPerGranule = rows
		active = true
	}
	adaptive, adaptiveSet, err := parseTypedColumnBenchmarkAdaptiveSizingFromEnv()
	if err != nil {
		return err
	}
	if adaptiveSet {
		opts.AdaptiveMarkSizing = adaptive
		active = true
	}
	if active && cfg.ProfileSupport != ColumnStoreProfileBenchmarkRelaxed {
		return fmt.Errorf("collections: typed-column benchmark codec/granule policy requires column_store profile_support=%q (got %q); policy is controlled by internal benchmark env vars, not public config", ColumnStoreProfileBenchmarkRelaxed, cfg.ProfileSupport)
	}
	return nil
}

func canonicalColumnStoreTypedColumnCompression(name string, raw ColumnStoreTypedColumnCompression) (ColumnStoreTypedColumnCompression, error) {
	switch strings.ToLower(strings.TrimSpace(string(raw))) {
	case "", "default":
		return ColumnStoreTypedColumnCompressionAuto, nil
	case "none", "off", "compression_off":
		return ColumnStoreTypedColumnCompressionNone, nil
	case "snappy":
		return ColumnStoreTypedColumnCompressionSnappy, nil
	case "lz4":
		return ColumnStoreTypedColumnCompressionLZ4, nil
	case "minlz":
		return TypedColumnCompressionMinLZ, nil
	case "auto":
		return ColumnStoreTypedColumnCompressionAuto, nil
	case "zstd":
		if name == "typed_column_section_compression" {
			return ColumnStoreTypedColumnCompressionZSTD, nil
		}
		return "", fmt.Errorf("%w: unsupported %s zstd (zstd is currently benchmark-relaxed/internal only)", errTypedColumnProductionLayoutUnsupported, name)
	case "zstd_dict", "zstd-dict":
		return "", fmt.Errorf("%w: unsupported %s zstd_dict (production zstd dictionary encode/decode is deferred)", errTypedColumnProductionLayoutUnsupported, name)
	default:
		return "", fmt.Errorf("%w: unknown %s %q", errTypedColumnProductionLayoutUnsupported, name, raw)
	}
}

func isDefaultColumnStoreTypedColumnCompression(raw ColumnStoreTypedColumnCompression) bool {
	switch strings.ToLower(strings.TrimSpace(string(raw))) {
	case "", "default":
		return true
	default:
		return false
	}
}

func canonicalColumnStoreAutoCodecProfile(raw string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return "", nil
	}
	profile, err := typedcolumn.ParseAutoCodecProfile(raw)
	if err != nil {
		return "", fmt.Errorf("collections: invalid auto_codec_profile %q: %w", raw, err)
	}
	return profile.String(), nil
}

func parseColumnStoreTypedColumnCompression(name string, raw ColumnStoreTypedColumnCompression) (typedcolumn.Compression, error) {
	canonical, err := canonicalColumnStoreTypedColumnCompression(name, raw)
	if err != nil {
		return 0, err
	}
	switch canonical {
	case ColumnStoreTypedColumnCompressionNone:
		return typedcolumn.CompressionNone, nil
	case ColumnStoreTypedColumnCompressionSnappy:
		return typedcolumn.CompressionSnappy, nil
	case ColumnStoreTypedColumnCompressionLZ4:
		return typedcolumn.CompressionLZ4, nil
	case ColumnStoreTypedColumnCompressionZSTD:
		return typedcolumn.CompressionZSTD, nil
	case TypedColumnCompressionMinLZ:
		return typedcolumn.CompressionMinLZ, nil
	default:
		return 0, fmt.Errorf("%w: unknown %s %q", errTypedColumnProductionLayoutUnsupported, name, raw)
	}
}

func parseTypedColumnBenchmarkCompression(raw string) (typedcolumn.Compression, bool, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "default":
		return typedcolumn.CompressionNone, false, nil
	case "none", "off", "compression_off":
		return typedcolumn.CompressionNone, true, nil
	case "snappy":
		return typedcolumn.CompressionSnappy, true, nil
	case "lz4":
		return typedcolumn.CompressionLZ4, true, nil
	case "zstd":
		return typedcolumn.CompressionZSTD, true, nil
	case "minlz":
		return typedcolumn.CompressionMinLZ, true, nil
	case "zstd_dict", "zstd-dict":
		return 0, false, fmt.Errorf("%w: unsupported compression zstd_dict (production zstd dictionary encode/decode is deferred)", errTypedColumnProductionLayoutUnsupported)
	default:
		return 0, false, fmt.Errorf("%w: unknown compression %q", errTypedColumnProductionLayoutUnsupported, raw)
	}
}

func parseTypedColumnBenchmarkInt64Encoding(raw string) (typedcolumn.Encoding, bool, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "default":
		return 0, false, nil
	case "raw", "raw_int64":
		return typedcolumn.EncodingRawInt64, true, nil
	case "delta", "delta_varint":
		return typedcolumn.EncodingDeltaVarint, true, nil
	case "double_delta", "double-delta", "double_delta_varint":
		return typedcolumn.EncodingDoubleDeltaVarint, true, nil
	default:
		return 0, false, fmt.Errorf("%w: unsupported int64 encoding override %q", errTypedColumnProductionLayoutUnsupported, raw)
	}
}

func parseTypedColumnBenchmarkAdaptiveSizingFromEnv() (typedcolumn.ColumnAdaptiveMarkSizing, bool, error) {
	cfg := typedcolumn.ColumnAdaptiveMarkSizing{}
	set := false
	if raw, ok := os.LookupEnv(typedColumnBenchmarkAdaptiveEnabledEnv); ok {
		enabled, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return cfg, false, fmt.Errorf("collections: invalid %s=%q: %w", typedColumnBenchmarkAdaptiveEnabledEnv, raw, err)
		}
		cfg.Enabled = enabled
		set = true
	}
	if raw, ok := os.LookupEnv(typedColumnBenchmarkAdaptiveTargetBytesEnv); ok && strings.TrimSpace(raw) != "" {
		value, err := parsePositiveTypedColumnBenchmarkInt(typedColumnBenchmarkAdaptiveTargetBytesEnv, raw)
		if err != nil {
			return cfg, false, err
		}
		cfg.TargetBytes = value
		cfg.Enabled = true
		set = true
	}
	if raw, ok := os.LookupEnv(typedColumnBenchmarkAdaptiveMinRowsEnv); ok && strings.TrimSpace(raw) != "" {
		value, err := parsePositiveTypedColumnBenchmarkInt(typedColumnBenchmarkAdaptiveMinRowsEnv, raw)
		if err != nil {
			return cfg, false, err
		}
		cfg.MinRows = value
		cfg.Enabled = true
		set = true
	}
	if raw, ok := os.LookupEnv(typedColumnBenchmarkAdaptiveMaxRowsEnv); ok && strings.TrimSpace(raw) != "" {
		value, err := parsePositiveTypedColumnBenchmarkInt(typedColumnBenchmarkAdaptiveMaxRowsEnv, raw)
		if err != nil {
			return cfg, false, err
		}
		cfg.MaxRows = value
		cfg.Enabled = true
		set = true
	}
	if !set || !cfg.Enabled {
		return cfg, set, nil
	}
	normalized, err := typedcolumn.NormalizeColumnAdaptiveMarkSizing(cfg, 0)
	if err != nil {
		return cfg, false, err
	}
	return normalized, true, nil
}

func parsePositiveTypedColumnBenchmarkInt(name, raw string) (int, error) {
	value, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil {
		return 0, fmt.Errorf("collections: invalid %s=%q: %w", name, raw, err)
	}
	if value <= 0 {
		return 0, fmt.Errorf("collections: invalid %s=%d: must be positive", name, value)
	}
	return value, nil
}
