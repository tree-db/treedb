package db

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"treedb.dev/internal/commitlog"
)

const formatConfigFileName = "format.json"

const formatConfigVersion = 2
const formatConfigRequiredFeaturesVersion = 3
const formatConfigDurabilityProfileVersion = 4
const formatConfigStoreIDVersion = 5

const (
	RequiredFeatureCommandWALV2          = "command_wal_v2"
	RequiredFeatureDependencyDirectoryV2 = "dependency_directory_v2"
	RequiredFeatureFreelistPatriciaV2    = "freelist_patricia_v2"
	RequiredFeatureSystemPagerLeaves     = "system_pager_leaves"
	// RequiredFeatureCommandWALV1 is retained as a source-compatibility alias
	// during the pre-alpha cutover. Newly persisted configs always require V2.
	RequiredFeatureCommandWALV1       = RequiredFeatureCommandWALV2
	legacyRequiredFeatureCommandWALV1 = "command_wal_v1"
)

// FormatConfig captures the format-affecting knobs that maintenance tooling
// should preserve when rewriting index/value-log state.
//
// Ordinary options are best-effort and pre-alpha. Required features describe
// physical storage contracts: a nonempty index requires its persisted freelist
// marker even when ordinary format options are ignored. Versioned files written
// by SaveFormatConfig are expected to be fully populated; new ordinary fields
// require a version bump so older binaries do not apply zero-values.
type FormatConfig struct {
	Version int `json:"version"`

	RequiredFeatures  []string          `json:"required_features,omitempty"`
	DurabilityProfile DurabilityProfile `json:"durability_profile,omitempty"`
	StoreID           uint64            `json:"store_id,omitempty"`

	// RelaxedStandaloneWALStream is a creation policy. Both existing WAL
	// containers remain readable regardless of this field.
	RelaxedStandaloneWALStream bool `json:"relaxed_standalone_ext4_wal_stream,omitempty"`

	IndexOuterLeavesInValueLog bool `json:"index_outer_leaves_in_vlog"`

	LeafPrefixCompression     bool `json:"leaf_prefix_compression"`
	IndexColumnarLeaves       bool `json:"index_columnar_leaves"`
	IndexPackedValuePtr       bool `json:"index_packed_valueptr"`
	IndexInternalBaseDelta    bool `json:"index_internal_base_delta"`
	IndexAdaptiveLeafEncoding bool `json:"index_adaptive_leaf_encoding"`

	ValueLogCompression        string `json:"vlog_compression"`
	ValueLogBlockCodec         string `json:"vlog_block_codec"`
	ValueLogAutoPolicy         string `json:"vlog_auto_policy"`
	AllowOuterLeafZSTD         bool   `json:"allow_outer_leaf_zstd,omitempty"`
	ValueLogBlockCodecExplicit bool   `json:"vlog_block_codec_explicit,omitempty"`
	CompressionProfile         string `json:"compression_profile,omitempty"`

	// IntegritySHA256 holds an optional SHA-256 hex digest of the canonical
	// JSON encoding of this struct with IntegritySHA256 cleared. It is always
	// populated on write and verified on read when present (cleared after
	// verification so callers compare logical configs).
	IntegritySHA256 string `json:"integrity_sha256,omitempty"`
}

func (cfg FormatConfig) RequiresCommandWALV1() bool {
	for _, feature := range cfg.RequiredFeatures {
		if normalizeFormatConfigMode(feature) == RequiredFeatureCommandWALV1 {
			return true
		}
	}
	return false
}

func (cfg FormatConfig) RequiresCommandWALV2() bool { return cfg.RequiresCommandWALV1() }

func (cfg FormatConfig) RequiresDependencyDirectoryV2() bool {
	for _, feature := range cfg.RequiredFeatures {
		if normalizeFormatConfigMode(feature) == RequiredFeatureDependencyDirectoryV2 {
			return true
		}
	}
	return false
}

func (cfg FormatConfig) RequiresFreelistPatriciaV2() bool {
	for _, feature := range cfg.RequiredFeatures {
		if normalizeFormatConfigMode(feature) == RequiredFeatureFreelistPatriciaV2 {
			return true
		}
	}
	return false
}

func (cfg FormatConfig) requiresSystemPagerLeaves() bool {
	for _, feature := range cfg.RequiredFeatures {
		if normalizeFormatConfigMode(feature) == RequiredFeatureSystemPagerLeaves {
			return true
		}
	}
	return false
}

func formatConfigPath(dir string) string {
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, formatConfigFileName)
}

func normalizeFormatConfigMode(raw string) string {
	return strings.ToLower(strings.TrimSpace(raw))
}

func formatConfigFromOptions(opts Options) FormatConfig {
	vlogMode := formatOptionCompressionMode(opts)
	vlogCodec := formatOptionBlockCodec(opts)
	vlogPolicy := formatOptionAutoPolicy(opts)
	allowOuterLeafZSTD := opts.ValueLog.AllowOuterLeafZSTD
	balanceProfile := opts.ValueLog.BalanceProfile
	_, codecInherited, _ := valueLogIntentInheritance(opts)
	vlogCodecExplicit := vlogCodec != ValueLogBlockAuto && !codecInherited
	if opts.ValueLogIntent.HasNonEnvFormat {
		vlogMode = opts.ValueLogIntent.NonEnvCompression
		vlogCodec = opts.ValueLogIntent.NonEnvBlockCodec
		vlogPolicy = opts.ValueLogIntent.NonEnvAutoPolicy
		allowOuterLeafZSTD = opts.ValueLogIntent.NonEnvAllowLeafZSTD
		balanceProfile = opts.ValueLogIntent.NonEnvBalanceProfile
		vlogCodecExplicit = opts.ValueLogIntent.NonEnvBlockCodec != ValueLogBlockAuto
	}
	compressionProfile := ""
	if balanceProfile != CompressionBalanceAuto && balanceProfile.Valid() {
		compressionProfile = normalizeFormatConfigMode(balanceProfile.String())
	}
	cfg := FormatConfig{
		Version:           formatConfigVersion,
		DurabilityProfile: opts.ResolvedProfile,

		IndexOuterLeavesInValueLog: opts.IndexOuterLeavesInValueLog,

		LeafPrefixCompression:     opts.LeafPrefixCompression,
		IndexColumnarLeaves:       opts.IndexColumnarLeaves,
		IndexPackedValuePtr:       opts.IndexPackedValuePtr,
		IndexInternalBaseDelta:    opts.IndexInternalBaseDelta,
		IndexAdaptiveLeafEncoding: opts.IndexAdaptiveLeafEncoding,

		ValueLogCompression: normalizeFormatConfigMode(formatValueLogCompressionMode(vlogMode)),
		ValueLogBlockCodec:  normalizeFormatConfigMode(formatValueLogBlockCodec(vlogCodec)),
		ValueLogAutoPolicy:  normalizeFormatConfigMode(formatValueLogAutoPolicy(vlogPolicy)),
		AllowOuterLeafZSTD:  allowOuterLeafZSTD,
		ValueLogBlockCodecExplicit: (vlogMode == 0 || vlogMode == ValueLogCompressionAuto) &&
			vlogCodec == ValueLogBlockZSTD &&
			!allowOuterLeafZSTD &&
			vlogCodecExplicit,
		CompressionProfile: compressionProfile,
	}
	// Leaf-log child pages use an explicit LogRecordRef layout instead of page
	// child IDs, so keep base-delta disabled for outer-leaf-in-vlog roots until
	// mixed internal-level policy is supported.
	if cfg.IndexOuterLeavesInValueLog && cfg.IndexInternalBaseDelta {
		cfg.IndexInternalBaseDelta = false
	}
	cfg.Version = formatConfigRequiredFeaturesVersion
	cfg.RequiredFeatures = appendRequiredFormatFeature(cfg.RequiredFeatures, RequiredFeatureFreelistPatriciaV2)
	if opts.CommandWAL {
		cfg.Version = formatConfigRequiredFeaturesVersion
		cfg.RequiredFeatures = appendRequiredFormatFeature(cfg.RequiredFeatures, RequiredFeatureCommandWALV1)
	}
	if cfg.DurabilityProfile != "" {
		cfg.Version = formatConfigDurabilityProfileVersion
	}

	return cfg
}

func formatConfigFromOptionsPreservingRequiredFeatures(opts Options) (FormatConfig, error) {
	cfg := formatConfigFromOptions(opts)
	existing, ok, err := LoadFormatConfig(opts.Dir)
	if err != nil {
		return FormatConfig{}, err
	}
	if ok {
		cfg.RelaxedStandaloneWALStream = existing.RelaxedStandaloneWALStream
		if opts.ValueLog.CompressionGoal != CompressionGoalAuto || opts.ValueLog.BalanceProfile != CompressionBalanceAuto || opts.ValueLogIntent.PreservePersisted {
			// Runtime CompressionGoal, BalanceProfile, or transient caller/env
			// overrides must not clobber persisted format.json value-log codec
			// settings on an existing store.
			cfg.ValueLogCompression = existing.ValueLogCompression
			cfg.ValueLogBlockCodec = existing.ValueLogBlockCodec
			cfg.ValueLogAutoPolicy = existing.ValueLogAutoPolicy
			cfg.AllowOuterLeafZSTD = existing.AllowOuterLeafZSTD
			cfg.ValueLogBlockCodecExplicit = existing.ValueLogBlockCodecExplicit
			cfg.CompressionProfile = existing.CompressionProfile
		} else if existing.CompressionProfile != "" {
			// Bare reopen on an existing store (e.g. direct engine/db.Open)
			// must not erase a persisted compression_profile.
			cfg.CompressionProfile = existing.CompressionProfile
		}
		if cfg.StoreID == 0 && existing.StoreID != 0 {
			cfg.StoreID = existing.StoreID
		}
		for _, feature := range existing.RequiredFeatures {
			cfg.RequiredFeatures = appendRequiredFormatFeature(cfg.RequiredFeatures, feature)
		}
		if cfg.StoreID != 0 {
			cfg.Version = formatConfigStoreIDVersion
		} else if cfg.DurabilityProfile != "" {
			cfg.Version = formatConfigDurabilityProfileVersion
		} else if len(cfg.RequiredFeatures) != 0 {
			cfg.Version = formatConfigRequiredFeaturesVersion
		}
	}
	return cfg, nil
}

func appendRequiredFormatFeature(features []string, feature string) []string {
	normalized := normalizeFormatConfigMode(feature)
	for _, existing := range features {
		if normalizeFormatConfigMode(existing) == normalized {
			return features
		}
	}
	return append(features, normalized)
}

// ApplyToOptions overwrites format-affecting knobs in opts from cfg.
//
// Callers should treat cfg as best-effort (it may be absent) and may apply
// explicit overrides after this call.
func (cfg FormatConfig) ApplyToOptions(opts *Options) {
	if opts == nil {
		return
	}
	opts.IndexOuterLeavesInValueLog = cfg.IndexOuterLeavesInValueLog

	opts.LeafPrefixCompression = cfg.LeafPrefixCompression
	opts.IndexColumnarLeaves = cfg.IndexColumnarLeaves
	opts.IndexPackedValuePtr = cfg.IndexPackedValuePtr
	opts.IndexInternalBaseDelta = cfg.IndexInternalBaseDelta
	opts.IndexAdaptiveLeafEncoding = cfg.IndexAdaptiveLeafEncoding

	if m, ok := parseValueLogCompressionMode(cfg.ValueLogCompression); ok {
		opts.ValueLog.Compression = m
	}
	if c, ok := parseValueLogBlockCodec(cfg.ValueLogBlockCodec); ok {
		opts.ValueLog.BlockCodec = c
	}
	if p, ok := parseValueLogAutoPolicy(cfg.ValueLogAutoPolicy); ok {
		opts.ValueLog.AutoPolicy = p
	}
	opts.ValueLog.AllowOuterLeafZSTD = cfg.AllowOuterLeafZSTD
	if raw := normalizeFormatConfigMode(cfg.CompressionProfile); raw != "" {
		if bp, err := ParseCompressionBalanceProfile(raw); err == nil {
			opts.ValueLog.BalanceProfile = bp
		}
	}
}

// ApplyCompressionFormatToOptions merges persisted value-log compression
// provenance from cfg into opts for fields not explicitly overridden by the
// caller or environment. An explicit persisted pin ("off", "block", "dict",
// concrete block codec, non-default auto policy) is preserved; persisted
// "auto"/empty block codec leaves the caller/profile runtime default intact.
func (cfg FormatConfig) ApplyCompressionFormatToOptions(opts *Options, hasCallerMode, hasCallerCodec, hasCallerPolicy, hasCallerAllowLeafZSTD bool) {
	if opts == nil {
		return
	}
	if !hasCallerMode {
		if m, ok := parseValueLogCompressionMode(cfg.ValueLogCompression); ok && m != 0 && m != ValueLogCompressionAuto {
			opts.ValueLog.Compression = m
			opts.ValueLogIntent.PersistedMode = true
		}
	}
	if !hasCallerCodec {
		if c, ok := parseValueLogBlockCodec(cfg.ValueLogBlockCodec); ok && c != ValueLogBlockAuto {
			// Legacy format.json stores may record "vlog_compression": "auto"
			// and allow_outer_leaf_zstd: false alongside a historical
			// "vlog_block_codec": "zstd" seed. Preserve explicit Auto+ZSTD
			// pins (flagged via vlog_block_codec_explicit), and avoid
			// promoting unflagged legacy seeds into PersistedCodec.
			m, modeOK := parseValueLogCompressionMode(cfg.ValueLogCompression)
			isAutoMode := !modeOK || m == 0 || m == ValueLogCompressionAuto
			if !(isAutoMode && !cfg.AllowOuterLeafZSTD && c == ValueLogBlockZSTD && !cfg.ValueLogBlockCodecExplicit) {
				opts.ValueLog.BlockCodec = c
				opts.ValueLogIntent.PersistedCodec = true
			}
		}
	}
	if !hasCallerPolicy {
		if p, ok := parseValueLogAutoPolicy(cfg.ValueLogAutoPolicy); ok && p != ValueLogAutoBalanced {
			opts.ValueLog.AutoPolicy = p
			opts.ValueLogIntent.PersistedPolicy = true
		}
	}
	if !hasCallerAllowLeafZSTD && cfg.AllowOuterLeafZSTD {
		opts.ValueLog.AllowOuterLeafZSTD = true
		opts.ValueLogIntent.PersistedAllowLeafZSTD = true
	}
	cfg.applyPersistedCompressionProfile(opts, hasCallerMode, hasCallerCodec, hasCallerPolicy, hasCallerAllowLeafZSTD)
}

func (cfg FormatConfig) applyPersistedCompressionProfile(opts *Options, hasCallerMode, hasCallerCodec, hasCallerPolicy, hasCallerAllowLeafZSTD bool) {
	if opts == nil {
		return
	}
	if !opts.ValueLogIntent.CallerBalanceProfile &&
		!hasCallerMode && !hasCallerCodec && !hasCallerPolicy && !hasCallerAllowLeafZSTD &&
		opts.ValueLog.BalanceProfile == CompressionBalanceAuto &&
		opts.ValueLog.CompressionGoal == CompressionGoalAuto {
		if raw := normalizeFormatConfigMode(cfg.CompressionProfile); raw != "" {
			if bp, err := ParseCompressionBalanceProfile(raw); err == nil && bp != CompressionBalanceAuto {
				opts.ValueLog.BalanceProfile = bp
				opts.ValueLogIntent.PersistedBalanceProfile = true
			}
		}
	}
}

func valueLogCallerExplicitnessForMerge(opts Options) (hasCallerMode, hasCallerCodec, hasCallerPolicy, hasCallerAllowLeafZSTD bool) {
	if opts.ValueLogIntent.HasSeeded {
		return opts.ValueLogIntent.CallerMode,
			opts.ValueLogIntent.CallerCodec,
			opts.ValueLogIntent.CallerPolicy,
			opts.ValueLogIntent.CallerAllowLeafZSTD
	}
	return opts.ValueLogIntent.CallerMode || (opts.ValueLog.Compression != 0 && opts.ValueLog.Compression != ValueLogCompressionAuto),
		opts.ValueLogIntent.CallerCodec || opts.ValueLog.BlockCodec != ValueLogBlockAuto,
		opts.ValueLogIntent.CallerPolicy || opts.ValueLog.AutoPolicy != ValueLogAutoBalanced,
		opts.ValueLogIntent.CallerAllowLeafZSTD || opts.ValueLog.AllowOuterLeafZSTD
}

func valueLogIntentInheritance(opts Options) (modeInherited, codecInherited, policyInherited bool) {
	if !opts.ValueLogIntent.HasSeeded {
		return false, false, false
	}
	return !opts.ValueLogIntent.CallerMode && !opts.ValueLogIntent.PersistedMode && opts.ValueLog.Compression == opts.ValueLogIntent.SeededCompression,
		!opts.ValueLogIntent.CallerCodec && !opts.ValueLogIntent.PersistedCodec && opts.ValueLog.BlockCodec == opts.ValueLogIntent.SeededBlockCodec,
		!opts.ValueLogIntent.CallerPolicy && !opts.ValueLogIntent.PersistedPolicy && opts.ValueLog.AutoPolicy == opts.ValueLogIntent.SeededAutoPolicy
}

func formatOptionCompressionMode(opts Options) ValueLogCompressionMode {
	if modeInh, _, _ := valueLogIntentInheritance(opts); modeInh {
		return ValueLogCompressionAuto
	}
	return opts.ValueLog.Compression
}

func formatOptionBlockCodec(opts Options) ValueLogBlockCodec {
	if _, codecInh, _ := valueLogIntentInheritance(opts); codecInh {
		return ValueLogBlockAuto
	}
	return opts.ValueLog.BlockCodec
}

func formatOptionAutoPolicy(opts Options) ValueLogAutoPolicy {
	if _, _, policyInh := valueLogIntentInheritance(opts); policyInh {
		return ValueLogAutoBalanced
	}
	return opts.ValueLog.AutoPolicy
}

// ApplyIndexFormatToOptions overwrites index-format-affecting knobs in opts
// from cfg.
//
// This is intentionally narrower than ApplyToOptions: it is safe for normal
// DB opens where callers may want to tune runtime policies (e.g. value-log
// compression) via env vars or flags, while still ensuring the index encoding
// matches on-disk state.
func (cfg FormatConfig) ApplyIndexFormatToOptions(opts *Options) {
	if opts == nil {
		return
	}
	opts.IndexOuterLeavesInValueLog = cfg.IndexOuterLeavesInValueLog

	opts.LeafPrefixCompression = cfg.LeafPrefixCompression
	opts.IndexColumnarLeaves = cfg.IndexColumnarLeaves
	opts.IndexPackedValuePtr = cfg.IndexPackedValuePtr
	opts.IndexInternalBaseDelta = cfg.IndexInternalBaseDelta
	opts.IndexAdaptiveLeafEncoding = cfg.IndexAdaptiveLeafEncoding
}

// LoadFormatConfig loads the best-effort persisted format config for dir.
// The returned bool reports whether the file was found.
func LoadFormatConfig(dir string) (FormatConfig, bool, error) {
	var cfg FormatConfig
	path := formatConfigPath(dir)
	if path == "" {
		return cfg, false, errors.New("missing db dir")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return cfg, false, nil
		}
		return cfg, false, err
	}
	if len(data) == 0 {
		return cfg, false, nil
	}
	cfg, err = decodeFormatConfigBytes(data, filepath.Base(path))
	if err != nil {
		return FormatConfig{}, false, err
	}
	return cfg, true, nil
}

func decodeStrictJSON(data []byte, dst any) error {
	if err := json.Unmarshal(data, dst); err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		if err == nil {
			return errors.New("unexpected trailing JSON data")
		}
		return err
	}
	return nil
}

func computeCanonicalJSONSHA256(v any) (string, error) {
	canonical, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), nil
}

func marshalFormatConfigWithIntegrity(cfg FormatConfig) ([]byte, error) {
	cfg.IntegritySHA256 = ""
	digest, err := computeCanonicalJSONSHA256(cfg)
	if err != nil {
		return nil, err
	}
	cfg.IntegritySHA256 = digest
	return json.MarshalIndent(cfg, "", "  ")
}

func decodeFormatConfigBytes(data []byte, diagnosticName string) (FormatConfig, error) {
	var cfg FormatConfig
	if err := decodeStrictJSON(data, &cfg); err != nil {
		return FormatConfig{}, fmt.Errorf("treedb: decode %s: %w", diagnosticName, err)
	}
	if cfg.IntegritySHA256 != "" {
		recorded := cfg.IntegritySHA256
		cfg.IntegritySHA256 = ""
		want, err := computeCanonicalJSONSHA256(cfg)
		if err != nil {
			return FormatConfig{}, fmt.Errorf("treedb: decode %s: compute integrity digest: %w", diagnosticName, err)
		}
		if recorded != want {
			return FormatConfig{}, fmt.Errorf("treedb: decode %s: integrity_sha256 mismatch (got %q want %q)", diagnosticName, recorded, want)
		}
	}
	switch cfg.Version {
	case formatConfigVersion:
		if len(cfg.RequiredFeatures) != 0 {
			return FormatConfig{}, fmt.Errorf("treedb: decode %s: required_features require format version %d", diagnosticName, formatConfigRequiredFeaturesVersion)
		}
		if cfg.DurabilityProfile != "" {
			return FormatConfig{}, fmt.Errorf("treedb: decode %s: durability_profile requires format version %d", diagnosticName, formatConfigDurabilityProfileVersion)
		}
		if cfg.StoreID != 0 {
			return FormatConfig{}, fmt.Errorf("treedb: decode %s: store_id requires format version %d", diagnosticName, formatConfigStoreIDVersion)
		}
	case formatConfigRequiredFeaturesVersion:
		if cfg.DurabilityProfile != "" {
			return FormatConfig{}, fmt.Errorf("treedb: decode %s: durability_profile requires format version %d", diagnosticName, formatConfigDurabilityProfileVersion)
		}
		if cfg.StoreID != 0 {
			return FormatConfig{}, fmt.Errorf("treedb: decode %s: store_id requires format version %d", diagnosticName, formatConfigStoreIDVersion)
		}
	case formatConfigDurabilityProfileVersion:
		if cfg.DurabilityProfile == "" {
			return FormatConfig{}, fmt.Errorf("treedb: decode %s: format version %d requires durability_profile", diagnosticName, formatConfigDurabilityProfileVersion)
		}
		if cfg.StoreID != 0 {
			return FormatConfig{}, fmt.Errorf("treedb: decode %s: store_id requires format version %d", diagnosticName, formatConfigStoreIDVersion)
		}
	case formatConfigStoreIDVersion:
		if cfg.StoreID == 0 {
			return FormatConfig{}, fmt.Errorf("treedb: decode %s: format version %d requires store_id", diagnosticName, formatConfigStoreIDVersion)
		}
	default:
		return FormatConfig{}, fmt.Errorf("treedb: unsupported %s version %d", diagnosticName, cfg.Version)
	}
	if err := validateRequiredFormatFeatures(cfg.RequiredFeatures); err != nil {
		return FormatConfig{}, fmt.Errorf("treedb: decode %s: %w", diagnosticName, err)
	}
	if cfg.DurabilityProfile != "" && !cfg.DurabilityProfile.Valid() {
		return FormatConfig{}, fmt.Errorf("treedb: decode %s: unsupported durability_profile %q", diagnosticName, cfg.DurabilityProfile)
	}
	if raw := normalizeFormatConfigMode(cfg.ValueLogCompression); raw != "" {
		if _, ok := parseValueLogCompressionMode(raw); !ok {
			return FormatConfig{}, fmt.Errorf("treedb: decode %s: unsupported vlog_compression %q", diagnosticName, cfg.ValueLogCompression)
		}
	}
	if raw := normalizeFormatConfigMode(cfg.ValueLogBlockCodec); raw != "" {
		if _, ok := parseValueLogBlockCodec(raw); !ok {
			return FormatConfig{}, fmt.Errorf("treedb: decode %s: unsupported vlog_block_codec %q", diagnosticName, cfg.ValueLogBlockCodec)
		}
	}
	if raw := normalizeFormatConfigMode(cfg.ValueLogAutoPolicy); raw != "" {
		if _, ok := parseValueLogAutoPolicy(raw); !ok {
			return FormatConfig{}, fmt.Errorf("treedb: decode %s: unsupported vlog_auto_policy %q", diagnosticName, cfg.ValueLogAutoPolicy)
		}
	}
	if raw := normalizeFormatConfigMode(cfg.CompressionProfile); raw != "" {
		if _, err := ParseCompressionBalanceProfile(raw); err != nil {
			return FormatConfig{}, fmt.Errorf("treedb: decode %s: %w", diagnosticName, err)
		}
	}
	return cfg, nil
}

type durabilityProfileGateState struct {
	persisted            DurabilityProfile
	legacyWithoutProfile bool
}

// LoadPersistedDurabilityProfile reads only the durability-profile gate from
// format.json. It intentionally ignores unrelated malformed or future format
// fields so callers can resolve the acknowledgement contract even when
// IgnoreFormatConfig is set.
func LoadPersistedDurabilityProfile(dir string) (DurabilityProfile, bool, error) {
	state, err := loadDurabilityProfileGate(dir)
	if err != nil {
		return "", false, err
	}
	return state.persisted, state.persisted != "", nil
}

func loadDurabilityProfileGate(dir string) (durabilityProfileGateState, error) {
	path := formatConfigPath(dir)
	if path == "" {
		return durabilityProfileGateState{}, errors.New("missing db dir")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return durabilityProfileGateState{}, nil
		}
		return durabilityProfileGateState{}, err
	}
	if len(data) == 0 {
		return durabilityProfileGateState{}, nil
	}
	var gate struct {
		Version           int                `json:"version"`
		DurabilityProfile *DurabilityProfile `json:"durability_profile"`
	}
	if err := json.Unmarshal(data, &gate); err != nil {
		if gate.Version == formatConfigDurabilityProfileVersion || gate.Version > formatConfigStoreIDVersion || gate.DurabilityProfile != nil || bytes.Contains(data, []byte("durability_profile")) {
			return durabilityProfileGateState{}, fmt.Errorf("treedb: decode %s durability-profile gate: %w", filepath.Base(path), err)
		}
		return durabilityProfileGateState{}, nil
	}
	if gate.DurabilityProfile == nil {
		if gate.Version == formatConfigDurabilityProfileVersion || gate.Version > formatConfigStoreIDVersion {
			return durabilityProfileGateState{}, fmt.Errorf("treedb: decode %s: format version %d requires durability_profile", filepath.Base(path), formatConfigDurabilityProfileVersion)
		}
		return durabilityProfileGateState{legacyWithoutProfile: true}, nil
	}
	persisted := *gate.DurabilityProfile
	if gate.Version < formatConfigDurabilityProfileVersion {
		return durabilityProfileGateState{}, fmt.Errorf("treedb: decode %s: durability_profile requires format version %d", filepath.Base(path), formatConfigDurabilityProfileVersion)
	}
	if !persisted.Valid() {
		return durabilityProfileGateState{}, fmt.Errorf("treedb: decode %s: unsupported durability_profile %q", filepath.Base(path), persisted)
	}
	return durabilityProfileGateState{persisted: persisted}, nil
}

// ValidateDurabilityProfileGate binds a persisted production DB directory to
// the exact canonical durability profile selected by its public constructor.
// The gate remains active even when IgnoreFormatConfig is set, just like the
// required-feature gate: neither option may bypass an acknowledgement contract.
func ValidateDurabilityProfileGate(dir string, selected DurabilityProfile) error {
	state, err := loadDurabilityProfileGate(dir)
	if err != nil {
		return err
	}
	if state.persisted == "" {
		if !state.legacyWithoutProfile || selected == "" {
			return nil
		}
		return fmt.Errorf(
			"%w: format.json has no persisted durability_profile; rebuild the pre-alpha DB directory before selecting %q",
			ErrLegacyFormatRebuildRequired,
			selected,
		)
	}
	persisted := state.persisted
	if selected == "" {
		return fmt.Errorf(
			"%w: format.json requires explicit canonical durability profile %q",
			ErrLegacyFormatRebuildRequired,
			persisted,
		)
	}
	if persisted != selected {
		return fmt.Errorf(
			"%w: format.json durability_profile=%q conflicts with selected profile %q; rebuild the pre-alpha DB directory to change contracts",
			ErrLegacyFormatRebuildRequired,
			persisted,
			selected,
		)
	}
	return nil
}

// LoadPersistedStoreID reads only the store_id gate from format.json so
// IgnoreFormatConfig cannot bypass store identity enforcement.
func LoadPersistedStoreID(dir string) (uint64, bool, error) {
	path := formatConfigPath(dir)
	if path == "" {
		return 0, false, errors.New("missing db dir")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, false, nil
		}
		return 0, false, err
	}
	if len(data) == 0 {
		return 0, false, nil
	}
	var gate struct {
		Version int     `json:"version"`
		StoreID *uint64 `json:"store_id"`
	}
	if err := json.Unmarshal(data, &gate); err != nil {
		if gate.Version >= formatConfigStoreIDVersion || gate.StoreID != nil || bytes.Contains(data, []byte("store_id")) {
			return 0, false, fmt.Errorf("treedb: decode %s store-id gate: %w", filepath.Base(path), err)
		}
		return 0, false, nil
	}
	if gate.StoreID == nil {
		return 0, false, nil
	}
	if *gate.StoreID == 0 {
		return 0, false, nil
	}
	if gate.Version < formatConfigStoreIDVersion {
		return 0, false, fmt.Errorf("treedb: decode %s: store_id requires format version %d", filepath.Base(path), formatConfigStoreIDVersion)
	}
	return *gate.StoreID, true, nil
}

// ValidateStoreIDGate verifies that format.json's persisted store_id agrees
// with the durable root's StoreID whenever both are non-zero.
func ValidateStoreIDGate(dir string, rootStoreID uint64) error {
	persisted, ok, err := LoadPersistedStoreID(dir)
	if err != nil {
		return err
	}
	if ok && rootStoreID != 0 && persisted != rootStoreID {
		return fmt.Errorf("%w: format.json store_id=%d conflicts with durable root store_id=%d", ErrStoreIdentityMismatch, persisted, rootStoreID)
	}
	return nil
}

func updateFormatConfigStoreID(dir string, newStoreID uint64) error {
	return updateFormatConfigStoreIDWithCharge(dir, newStoreID, nil)
}

func updateFormatConfigStoreIDWithCharge(dir string, newStoreID uint64, charge func(int64) error) error {
	cfg, ok, err := LoadFormatConfig(dir)
	if err != nil || !ok {
		return err
	}
	cfg.StoreID = newStoreID
	return writeFormatConfigWithCharge(dir, cfg, charge)
}

// ValidateFormatRequiredFeatureGate checks only the required-feature gate in
// format.json. It is intentionally narrower than LoadFormatConfig so
// IgnoreFormatConfig remains an escape hatch for malformed or future ordinary
// format configs, while still failing closed for explicitly required features.
func ValidateFormatRequiredFeatureGate(dir string) error {
	_, err := commandWALRequiredFeatureGate(dir)
	return err
}

func CommandWALRequiredFeatureEnabled(dir string) (bool, error) {
	return commandWALRequiredFeatureGate(dir)
}

func commandWALRequiredFeatureGate(dir string) (bool, error) {
	return requiredFormatFeatureEnabled(dir, RequiredFeatureCommandWALV2)
}

func requiredFormatFeatureEnabled(dir, wanted string) (bool, error) {
	path := formatConfigPath(dir)
	if path == "" {
		return false, errors.New("missing db dir")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	if len(data) == 0 {
		return false, nil
	}

	var gate struct {
		Version          int      `json:"version"`
		RequiredFeatures []string `json:"required_features,omitempty"`
	}
	if err := json.Unmarshal(data, &gate); err != nil {
		if bytes.Contains(data, []byte("required_features")) {
			return false, fmt.Errorf("treedb: decode %s required-feature gate: %w", filepath.Base(path), err)
		}
		return false, nil
	}
	if len(gate.RequiredFeatures) == 0 {
		return false, nil
	}
	if gate.Version < formatConfigRequiredFeaturesVersion {
		return false, fmt.Errorf("treedb: decode %s: required_features require format version %d", filepath.Base(path), formatConfigRequiredFeaturesVersion)
	}
	if err := validateRequiredFormatFeatures(gate.RequiredFeatures); err != nil {
		return false, fmt.Errorf("treedb: decode %s: %w", filepath.Base(path), err)
	}
	requiresCommandWAL := false
	for _, feature := range gate.RequiredFeatures {
		if normalizeFormatConfigMode(feature) == wanted {
			requiresCommandWAL = true
		}
	}
	return requiresCommandWAL, nil
}

// SaveFormatConfig writes cfg to dir/format.json atomically. A transition into
// command_wal_v2 validates that legacy WAL state is clean; re-saving a config
// that already requires command_wal_v2 does not re-run activation validation
// because command-WAL segments are expected after activation. The incremental
// dependency directory and pager system leaves are new-store opt-ins that
// cannot be removed once saved.
// This replaces the configuration; callers updating an existing store must load
// its config first and preserve required features. In particular, the persisted
// freelist_patricia_v2 physical-format requirement cannot be removed.
func SaveFormatConfig(dir string, cfg FormatConfig) error {
	existing, ok, err := LoadFormatConfig(dir)
	if err != nil {
		return err
	}
	if ok && existing.DurabilityProfile != "" {
		switch {
		case cfg.DurabilityProfile == "":
			cfg.DurabilityProfile = existing.DurabilityProfile
		case cfg.DurabilityProfile != existing.DurabilityProfile:
			return fmt.Errorf(
				"%w: %s durability_profile=%q cannot be replaced with %q",
				ErrLegacyFormatRebuildRequired,
				formatConfigFileName,
				existing.DurabilityProfile,
				cfg.DurabilityProfile,
			)
		}
	}
	if ok && existing.StoreID != 0 {
		switch {
		case cfg.StoreID == 0:
			cfg.StoreID = existing.StoreID
		case cfg.StoreID != existing.StoreID:
			return fmt.Errorf(
				"%w: %s store_id=%d cannot be replaced with %d",
				ErrStoreIdentityMismatch,
				formatConfigFileName,
				existing.StoreID,
				cfg.StoreID,
			)
		}
	}
	if cfg.RequiresCommandWALV1() {
		if !ok || !existing.RequiresCommandWALV1() {
			if err := ValidateCommandWALActivationClean(dir); err != nil {
				return err
			}
		}
	}
	if ok && existing.RequiresDependencyDirectoryV2() && !cfg.RequiresDependencyDirectoryV2() {
		return fmt.Errorf("%w: cannot remove dependency_directory_v2", ErrLegacyFormatRebuildRequired)
	}
	if cfg.RequiresDependencyDirectoryV2() && (!ok || !existing.RequiresDependencyDirectoryV2()) {
		// Activation is deliberately new-store only. No V1 root or WAL is
		// decoded or rewritten as part of adding this required feature.
		if info, err := os.Stat(filepath.Join(dir, indexFileName)); err == nil {
			if info.Size() != 0 {
				return fmt.Errorf("%w: dependency_directory_v2 requires a new store", ErrLegacyFormatRebuildRequired)
			}
		} else if !os.IsNotExist(err) {
			return err
		}
		if err := ValidateCommandWALActivationClean(dir); err != nil {
			return err
		}
	}
	if ok && existing.RequiresFreelistPatriciaV2() && !cfg.RequiresFreelistPatriciaV2() {
		return fmt.Errorf("%w: cannot remove freelist_patricia_v2", ErrLegacyFormatRebuildRequired)
	}
	if ok && existing.requiresSystemPagerLeaves() && !cfg.requiresSystemPagerLeaves() {
		return fmt.Errorf("%w: cannot remove %s", ErrLegacyFormatRebuildRequired, RequiredFeatureSystemPagerLeaves)
	}
	if cfg.requiresSystemPagerLeaves() && (!ok || !existing.requiresSystemPagerLeaves()) {
		if info, statErr := os.Stat(filepath.Join(dir, indexFileName)); statErr == nil {
			if info.Size() != 0 {
				return fmt.Errorf("%w: %s requires a new store", ErrLegacyFormatRebuildRequired, RequiredFeatureSystemPagerLeaves)
			}
		} else if !os.IsNotExist(statErr) {
			return statErr
		}
	}
	if ok && existing.RelaxedStandaloneWALStream {
		cfg.RelaxedStandaloneWALStream = true
	} else if cfg.RelaxedStandaloneWALStream {
		if info, statErr := os.Stat(filepath.Join(dir, indexFileName)); statErr == nil {
			if info.Size() != 0 {
				return fmt.Errorf("%w: relaxed standalone WAL stream policy requires a new store", ErrLegacyFormatRebuildRequired)
			}
		} else if !os.IsNotExist(statErr) {
			return statErr
		}
	}
	if cfg.RequiresFreelistPatriciaV2() && (!ok || !existing.RequiresFreelistPatriciaV2()) {
		if info, statErr := os.Stat(filepath.Join(dir, indexFileName)); statErr == nil {
			if info.Size() != 0 {
				return fmt.Errorf("%w: freelist_patricia_v2 requires a new store", ErrLegacyFormatRebuildRequired)
			}
		} else if !os.IsNotExist(statErr) {
			return statErr
		}
	}
	return writeFormatConfig(dir, cfg)
}

func writeFormatConfig(dir string, cfg FormatConfig) error {
	return writeFormatConfigWithCharge(dir, cfg, nil)
}

func writeFormatConfigWithCharge(dir string, cfg FormatConfig, charge func(int64) error) error {
	path := formatConfigPath(dir)
	if path == "" {
		return errors.New("missing db dir")
	}
	if cfg.DurabilityProfile != "" && !cfg.DurabilityProfile.Valid() {
		return fmt.Errorf("treedb: unsupported durability_profile %q", cfg.DurabilityProfile)
	}
	if cfg.StoreID != 0 {
		cfg.Version = formatConfigStoreIDVersion
	} else if cfg.DurabilityProfile != "" {
		cfg.Version = formatConfigDurabilityProfileVersion
	} else if len(cfg.RequiredFeatures) != 0 {
		cfg.Version = formatConfigRequiredFeaturesVersion
	} else if cfg.Version >= formatConfigDurabilityProfileVersion {
		return fmt.Errorf("treedb: format version %d requires durability_profile", formatConfigDurabilityProfileVersion)
	} else if cfg.Version == 0 {
		cfg.Version = formatConfigVersion
	}
	data, err := marshalFormatConfigWithIntegrity(cfg)
	if err != nil {
		return err
	}
	if charge != nil {
		if err := charge(int64(len(data))); err != nil {
			return err
		}
	}
	return writeFileAtomic(path, data, 0o600)
}

func commandWALFormatNeedsActivation(opts Options) (bool, error) {
	if !opts.CommandWAL || opts.ReadOnly {
		return false, nil
	}
	requiresCommandWAL, err := CommandWALRequiredFeatureEnabled(opts.Dir)
	if err != nil {
		return false, err
	}
	return !requiresCommandWAL, nil
}

func recoverFormatConfigForIgnoreFormat(opts Options, loadErr error) (FormatConfig, error) {
	if gateErr := ValidateDurabilityProfileGate(opts.Dir, opts.ResolvedProfile); gateErr != nil {
		return FormatConfig{}, gateErr
	}
	if gateErr := ValidateFormatRequiredFeatureGate(opts.Dir); gateErr != nil {
		return FormatConfig{}, gateErr
	}
	if _, gateErr := validateFreelistTopologyGateV2(opts.Dir); gateErr != nil {
		return FormatConfig{}, gateErr
	}
	persistedProfile, hasProfile, profileErr := LoadPersistedDurabilityProfile(opts.Dir)
	if profileErr != nil {
		return FormatConfig{}, profileErr
	}
	persistedStoreID, _, storeIDErr := LoadPersistedStoreID(opts.Dir)
	if storeIDErr != nil {
		return FormatConfig{}, storeIDErr
	}
	raw, readErr := os.ReadFile(formatConfigPath(opts.Dir))
	if readErr != nil {
		return FormatConfig{}, readErr
	}
	var gate struct {
		RequiredFeatures           []string        `json:"required_features"`
		RelaxedStandaloneWALStream *bool           `json:"relaxed_standalone_ext4_wal_stream"`
		CompressionProfile         json.RawMessage `json:"compression_profile,omitempty"`
	}
	if decodeErr := json.Unmarshal(raw, &gate); decodeErr != nil &&
		(bytes.Contains(raw, []byte("required_features")) || bytes.Contains(raw, []byte("relaxed_standalone_ext4_wal_stream"))) {
		return FormatConfig{}, loadErr
	}
	cfg := formatConfigFromOptions(opts)
	if hasProfile && cfg.DurabilityProfile == "" {
		cfg.DurabilityProfile = persistedProfile
	}
	if persistedStoreID != 0 {
		cfg.StoreID = persistedStoreID
	}
	if gate.RelaxedStandaloneWALStream != nil && *gate.RelaxedStandaloneWALStream {
		cfg.RelaxedStandaloneWALStream = true
	}
	if cfg.CompressionProfile == "" && len(gate.CompressionProfile) > 0 {
		var rawProfile string
		if json.Unmarshal(gate.CompressionProfile, &rawProfile) == nil {
			if cp := normalizeFormatConfigMode(rawProfile); cp != "" {
				if bp, cpErr := ParseCompressionBalanceProfile(cp); cpErr == nil && bp != CompressionBalanceAuto {
					cfg.CompressionProfile = bp.String()
				}
			}
		}
	}
	for _, feature := range gate.RequiredFeatures {
		cfg.RequiredFeatures = appendRequiredFormatFeature(cfg.RequiredFeatures, feature)
	}
	return cfg, nil
}

// saveFreshFreelistFormatConfig runs under the store lock, before creating the
// first index page. IgnoreFormatConfig may replace malformed ordinary options,
// but never bypass a required-feature or durability contract.
func saveFreshFreelistFormatConfig(opts Options, nativeSemanticOwner bool) error {
	cfg, err := formatConfigFromOptionsPreservingRequiredFeatures(opts)
	if err == nil {
		if opts.FreshSystemPagerLeaves && opts.IndexOuterLeavesInValueLog {
			cfg.RequiredFeatures = appendRequiredFormatFeature(cfg.RequiredFeatures, RequiredFeatureSystemPagerLeaves)
		}
		if opts.requestsRelaxedStandaloneWALStream(nativeSemanticOwner) {
			if dir, openErr := os.Open(WALDirPath(opts.Dir)); openErr == nil {
				ext4 := commitlog.IsExt4WALFilesystem(dir)
				_ = dir.Close()
				if ext4 {
					cfg.RelaxedStandaloneWALStream = true
				}
			}
		}
		return SaveFormatConfig(opts.Dir, cfg)
	}
	if !opts.IgnoreFormatConfig {
		return err
	}
	cfg, err = recoverFormatConfigForIgnoreFormat(opts, err)
	if err != nil {
		return err
	}
	if cfg.RequiresCommandWALV1() {
		if activationErr := ValidateCommandWALActivationClean(opts.Dir); activationErr != nil {
			return activationErr
		}
	}
	return writeFormatConfig(opts.Dir, cfg)
}

func (opts Options) requestsRelaxedStandaloneWALStream(nativeSemanticOwner bool) bool {
	return nativeSemanticOwner && opts.FreshRelaxedStandaloneWALStream && opts.CommandWAL &&
		opts.ResolvedProfile == ProfileCommandWALRelaxed && opts.MemtableMode == "cow_btree"
}

// saveOpenFormatConfig is an openWithLock post-open refresh hook. It must not
// be used as a command-WAL activation helper; fresh activation is gated earlier
// via commandWALFormatNeedsActivation + ValidateCommandWALActivationClean +
// writeFormatConfig in openWithLock before the journal opens.
func saveOpenFormatConfig(opts Options) error {
	return saveOpenFormatConfigWithStoreID(opts, 0)
}

func saveOpenFormatConfigWithStoreID(opts Options, storeID uint64) error {
	if opts.ReadOnly {
		return nil
	}
	cfg, err := formatConfigFromOptionsPreservingRequiredFeatures(opts)
	recovered := false
	if err != nil {
		if !opts.IgnoreFormatConfig {
			return err
		}
		cfg, err = recoverFormatConfigForIgnoreFormat(opts, err)
		if err != nil {
			return err
		}
		recovered = true
	}
	if storeID != 0 {
		if cfg.StoreID != 0 && cfg.StoreID != storeID {
			return fmt.Errorf(
				"%w: %s store_id=%d cannot be replaced with %d",
				ErrStoreIdentityMismatch,
				formatConfigFileName,
				cfg.StoreID,
				storeID,
			)
		}
		cfg.StoreID = storeID
	}
	if recovered {
		if cfg.RequiresCommandWALV1() && !opts.CommandWAL {
			if activationErr := ValidateCommandWALActivationClean(opts.Dir); activationErr != nil {
				return activationErr
			}
		}
		return writeFormatConfig(opts.Dir, cfg)
	}
	if opts.CommandWAL {
		// By the time saveOpenFormatConfig is called at the end of openWithLock,
		// the command journal is already open. Skip ValidateCommandWALActivationClean
		// (which asserts the WAL directory is clean) because it only applies to
		// fresh activations; those are handled by the needsCommandWALFormat path
		// in openWithLock before the journal is opened.
		return writeFormatConfig(opts.Dir, cfg)
	}
	return SaveFormatConfig(opts.Dir, cfg)
}

func formatValueLogCompressionMode(mode ValueLogCompressionMode) string {
	switch mode {
	case ValueLogCompressionOff:
		return "off"
	case ValueLogCompressionBlock:
		return "block"
	case ValueLogCompressionDict:
		return "dict"
	case 0, ValueLogCompressionAuto:
		return "auto"
	default:
		return fmt.Sprintf("mode_%d", mode)
	}
}

func parseValueLogCompressionMode(raw string) (ValueLogCompressionMode, bool) {
	switch normalizeFormatConfigMode(raw) {
	case "off":
		return ValueLogCompressionOff, true
	case "block":
		return ValueLogCompressionBlock, true
	case "dict":
		return ValueLogCompressionDict, true
	case "", "auto":
		return ValueLogCompressionAuto, true
	default:
		return 0, false
	}
}

func formatValueLogBlockCodec(codec ValueLogBlockCodec) string {
	switch codec {
	case ValueLogBlockAuto:
		return "auto"
	case ValueLogBlockSnappy:
		return "snappy"
	case ValueLogBlockLZ4:
		return "lz4"
	case ValueLogBlockZSTD:
		return "zstd"
	case ValueLogBlockMinLZ:
		return "minlz"
	default:
		return fmt.Sprintf("codec_%d", codec)
	}
}

func parseValueLogBlockCodec(raw string) (ValueLogBlockCodec, bool) {
	switch normalizeFormatConfigMode(raw) {
	case "", "auto":
		return ValueLogBlockAuto, true
	case "snappy":
		return ValueLogBlockSnappy, true
	case "lz4":
		return ValueLogBlockLZ4, true
	case "zstd":
		return ValueLogBlockZSTD, true
	case "minlz":
		return ValueLogBlockMinLZ, true
	default:
		return 0, false
	}
}

func formatValueLogAutoPolicy(policy ValueLogAutoPolicy) string {
	switch policy {
	case ValueLogAutoBalanced:
		return "balanced"
	case ValueLogAutoThroughput:
		return "throughput"
	case ValueLogAutoSize:
		return "size"
	default:
		return fmt.Sprintf("policy_%d", policy)
	}
}

func parseValueLogAutoPolicy(raw string) (ValueLogAutoPolicy, bool) {
	switch normalizeFormatConfigMode(raw) {
	case "", "balanced":
		return ValueLogAutoBalanced, true
	case "throughput":
		return ValueLogAutoThroughput, true
	case "size":
		return ValueLogAutoSize, true
	default:
		return 0, false
	}
}

func applyFormatConfigForMaintenance(opts *Options) error {
	return applyFormatConfigForMaintenanceWithOptions(opts, false)
}

func applyFormatConfigForMaintenanceWithOptions(opts *Options, allowCommandWAL bool) error {
	if opts == nil {
		return nil
	}
	if err := ValidateDurabilityProfileGate(opts.Dir, opts.ResolvedProfile); err != nil {
		return err
	}
	if opts.IgnoreFormatConfig {
		requiresCommandWAL, err := CommandWALRequiredFeatureEnabled(opts.Dir)
		if err != nil {
			return err
		}
		if requiresCommandWAL && !allowCommandWAL {
			return ErrCommandWALUnsupported
		}
		opts.CommandWAL = opts.CommandWAL || requiresCommandWAL
		return nil
	}
	cfg, ok, err := LoadFormatConfig(opts.Dir)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	requiresCommandWAL := cfg.RequiresCommandWALV1()
	if requiresCommandWAL && !allowCommandWAL {
		return ErrCommandWALUnsupported
	}
	opts.CommandWAL = opts.CommandWAL || requiresCommandWAL
	cfg.ApplyIndexFormatToOptions(opts)
	hasCallerMode, hasCallerCodec, hasCallerPolicy, hasCallerAllowLeafZSTD := valueLogCallerExplicitnessForMerge(*opts)
	cfg.ApplyCompressionFormatToOptions(opts, hasCallerMode, hasCallerCodec, hasCallerPolicy, hasCallerAllowLeafZSTD)
	return nil
}

func validateRequiredFormatFeatures(features []string) error {
	seen := make(map[string]struct{}, len(features))
	for _, raw := range features {
		feature := normalizeFormatConfigMode(raw)
		if feature == "" {
			return fmt.Errorf("%w: empty feature", ErrUnsupportedRequiredFeature)
		}
		if _, dup := seen[feature]; dup {
			continue
		}
		seen[feature] = struct{}{}
		switch feature {
		case RequiredFeatureCommandWALV1, RequiredFeatureDependencyDirectoryV2, RequiredFeatureFreelistPatriciaV2, RequiredFeatureSystemPagerLeaves:
		case legacyRequiredFeatureCommandWALV1:
			return fmt.Errorf("%w: %s", commitlog.ErrCommandWALV1RebuildRequired, raw)
		default:
			return fmt.Errorf("%w: %s", ErrUnsupportedRequiredFeature, raw)
		}
	}
	return nil
}

// validateFreelistTopologyGateV2 runs before index decode or storage cleanup.
// A nonempty index cannot acquire the marker through open or slot fallback.
func validateFreelistTopologyGateV2(dir string) (bool, error) {
	enabled, err := requiredFormatFeatureEnabled(dir, RequiredFeatureFreelistPatriciaV2)
	if err != nil || enabled {
		return enabled, err
	}
	info, err := os.Stat(filepath.Join(dir, indexFileName))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if info.Size() != 0 {
		return false, fmt.Errorf("%w: freelist_patricia_v2 marker missing on nonempty index; rebuild required", ErrLegacyFormatRebuildRequired)
	}
	return false, nil
}
