package typedcolumn

import (
	"encoding/binary"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"sort"
	"sync"
	"time"
	"unsafe"

	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

const columnPartImageVersion uint16 = 4

const columnPartImageMagic uint32 = 0x4d494354 // "TCIM", little-endian on disk.

const columnPartImageSectionAlignment = 8

const (
	columnPartImageFlagAutoCodecProfileMask     uint16 = 0x0003
	columnPartImageFlagAutoCodecProfileNone     uint16 = 0
	columnPartImageFlagAutoCodecProfileSpeed    uint16 = 1
	columnPartImageFlagAutoCodecProfileBalanced uint16 = 2
	columnPartImageFlagAutoCodecProfileDensity  uint16 = 3

	columnPartImageFlagPolicyProfileShift uint16 = 2
	columnPartImageFlagPolicyProfileMask  uint16 = 0x007C
	columnPartImagePolicyProfileMax       uint8  = 31

	columnPartImageFlagPolicyTierShift uint16 = 7
	columnPartImageFlagPolicyTierMask  uint16 = 0x0380
	columnPartImagePolicyTierMax       uint8  = 7

	columnPartImageFlagStringList         uint16 = 0x0400 // bit 10: part contains ColumnTypeStringList column(s)
	columnPartImageFlagPolicyReservedMask uint16 = 0x7800 // bits 11..14
	columnPartImageFlagHasPolicyStampV1   uint16 = 0x8000
)

// ColumnPartImagePolicyStamp encodes the full semantic compression policy
// profile (0..31) and lifecycle tier (0..7) in TCIM v4 headerFlags bits 2..9
// when bit 15 (columnPartImageFlagHasPolicyStampV1) is set.
type ColumnPartImagePolicyStamp struct {
	Present     bool  `json:"present,omitempty"`
	ProfileCode uint8 `json:"profile_code,omitempty"`
	TierCode    uint8 `json:"tier_code,omitempty"`
}

func legacyAutoCodecProfileFlagFromName(profile string) (uint16, error) {
	switch profile {
	case "":
		return columnPartImageFlagAutoCodecProfileNone, nil
	case "speed":
		return columnPartImageFlagAutoCodecProfileSpeed, nil
	case "balanced":
		return columnPartImageFlagAutoCodecProfileBalanced, nil
	case "density":
		return columnPartImageFlagAutoCodecProfileDensity, nil
	default:
		return 0, fmt.Errorf("typedcolumn: unsupported autocodec profile %q", profile)
	}
}

// EncodeColumnPartImagePolicyStampFlags encodes an optional 16-bit policy stamp
// together with the nearest legacy 2-bit AutoCodec summary bucket into TCIM v4
// headerFlags.
func EncodeColumnPartImagePolicyStampFlags(stamp ColumnPartImagePolicyStamp, legacyProfile string) (uint16, error) {
	legacyBits, err := legacyAutoCodecProfileFlagFromName(legacyProfile)
	if err != nil {
		return 0, err
	}
	if !stamp.Present {
		return legacyBits, nil
	}
	if stamp.ProfileCode > columnPartImagePolicyProfileMax {
		return 0, fmt.Errorf("typedcolumn: policy stamp profile code %d exceeds max %d", stamp.ProfileCode, columnPartImagePolicyProfileMax)
	}
	if stamp.TierCode > columnPartImagePolicyTierMax {
		return 0, fmt.Errorf("typedcolumn: policy stamp tier code %d exceeds max %d", stamp.TierCode, columnPartImagePolicyTierMax)
	}
	return columnPartImageFlagHasPolicyStampV1 |
		(uint16(stamp.ProfileCode) << columnPartImageFlagPolicyProfileShift) |
		(uint16(stamp.TierCode) << columnPartImageFlagPolicyTierShift) |
		legacyBits, nil
}

// DecodeColumnPartImagePolicyStampFlags decodes TCIM v4 headerFlags into a
// ColumnPartImagePolicyStamp and legacy 2-bit AutoCodecProfile name. Images
// with bit 15 == 1 and any reserved bit (bits 11..14, mask 0x7800) set fail
// closed. Bit 10 (columnPartImageFlagStringList) is an allocated feature flag.
func DecodeColumnPartImagePolicyStampFlags(flags uint16) (ColumnPartImagePolicyStamp, string, error) {
	legacyProfile := decodeColumnPartImageAutoCodecProfileFlag(flags)
	if flags&columnPartImageFlagHasPolicyStampV1 == 0 {
		return ColumnPartImagePolicyStamp{}, legacyProfile, nil
	}
	if flags&columnPartImageFlagPolicyReservedMask != 0 {
		return ColumnPartImagePolicyStamp{}, "", fmt.Errorf("typedcolumn: unsupported TCIM policy stamp flags 0x%04x", flags)
	}
	stamp := ColumnPartImagePolicyStamp{
		Present:     true,
		ProfileCode: uint8((flags & columnPartImageFlagPolicyProfileMask) >> columnPartImageFlagPolicyProfileShift),
		TierCode:    uint8((flags & columnPartImageFlagPolicyTierMask) >> columnPartImageFlagPolicyTierShift),
	}
	return stamp, legacyProfile, nil
}

func encodeColumnPartImageAutoCodecProfileFlag(profile AutoCodecProfile) (uint16, string, error) {
	switch profile {
	case AutoCodecSpeed:
		return columnPartImageFlagAutoCodecProfileSpeed, AutoCodecSpeed.String(), nil
	case AutoCodecBalanced:
		return columnPartImageFlagAutoCodecProfileBalanced, AutoCodecBalanced.String(), nil
	case AutoCodecDensity:
		return columnPartImageFlagAutoCodecProfileDensity, AutoCodecDensity.String(), nil
	default:
		return 0, "", fmt.Errorf("typedcolumn: unsupported autocodec profile %d", profile)
	}
}

func decodeColumnPartImageAutoCodecProfileFlag(flags uint16) string {
	switch flags & columnPartImageFlagAutoCodecProfileMask {
	case columnPartImageFlagAutoCodecProfileSpeed:
		return AutoCodecSpeed.String()
	case columnPartImageFlagAutoCodecProfileBalanced:
		return AutoCodecBalanced.String()
	case columnPartImageFlagAutoCodecProfileDensity:
		return AutoCodecDensity.String()
	default:
		return ""
	}
}

func encodeColumnPartImageAutoCodecOptionsFlag(opts AutoCodecOptions) (uint16, string, error) {
	norm, err := normalizeAutoCodecOptions(opts)
	if err != nil {
		return 0, "", err
	}
	switch compresspolicy.ColumnarSpecProfileName(norm.spec) {
	case "":
		return columnPartImageFlagAutoCodecProfileNone, "", nil
	case "speed":
		return columnPartImageFlagAutoCodecProfileSpeed, AutoCodecSpeed.String(), nil
	case "balanced":
		return columnPartImageFlagAutoCodecProfileBalanced, AutoCodecBalanced.String(), nil
	case "density":
		return columnPartImageFlagAutoCodecProfileDensity, AutoCodecDensity.String(), nil
	default:
		return 0, "", fmt.Errorf("typedcolumn: unsupported autocodec profile %q", compresspolicy.ColumnarSpecProfileName(norm.spec))
	}
}

func columnPartImageEffectivePolicyStamp(part *ColumnPart, opts ColumnPartImageOptions) ColumnPartImagePolicyStamp {
	if opts.PolicyStamp.Present {
		return opts.PolicyStamp
	}
	var autoOpts AutoCodecOptions
	if part != nil && part.Options.Compression.AutoCodec {
		autoOpts = part.Options.Compression.AutoCodecOptions
	} else if opts.SectionAutoCodec {
		autoOpts = opts.SectionAutoCodecOptions
	} else {
		return ColumnPartImagePolicyStamp{}
	}
	intent, balProfile, _, err := resolveAutoCodecBalanceObjective(autoOpts, compresspolicy.ColumnarBlockRegular)
	if err != nil {
		return ColumnPartImagePolicyStamp{}
	}
	return ColumnPartImagePolicyStamp{
		Present:     true,
		ProfileCode: balProfile.Code5Bit(),
		TierCode:    uint8(intent.Tier) & columnPartImagePolicyTierMax,
	}
}

func partHasStringListColumn(part *ColumnPart) bool {
	if part == nil {
		return false
	}
	for _, col := range part.Descriptor.Columns {
		if col.Type == ColumnTypeStringList {
			return true
		}
	}
	return false
}

func columnPartImageAutoCodecHeaderFlags(part *ColumnPart, opts ColumnPartImageOptions) (uint16, string, error) {
	var flags uint16
	var legacyProfile string
	var err error
	if part != nil && part.Options.Compression.AutoCodec {
		flags, legacyProfile, err = encodeColumnPartImageAutoCodecOptionsFlag(part.Options.Compression.AutoCodecOptions)
	} else if opts.SectionAutoCodec {
		flags, legacyProfile, err = encodeColumnPartImageAutoCodecOptionsFlag(opts.SectionAutoCodecOptions)
	} else {
		flags, legacyProfile = columnPartImageFlagAutoCodecProfileNone, ""
	}
	if err != nil {
		return 0, "", err
	}
	stamp := columnPartImageEffectivePolicyStamp(part, opts)
	if stamp.Present {
		flags, err = EncodeColumnPartImagePolicyStampFlags(stamp, legacyProfile)
		if err != nil {
			return 0, "", err
		}
	}
	if partHasStringListColumn(part) {
		flags |= columnPartImageFlagStringList
	}
	return flags, legacyProfile, nil
}

const (
	rowLocatorContiguousMagic        uint32 = 0x54434c52 // "RLCT", little-endian on disk.
	rowLocatorContiguousVersion      uint16 = 1
	rowLocatorContiguousPayloadBytes        = 32
	rowLocatorRunsMagic              uint32 = 0x4e524c52 // "RLRN", little-endian on disk.
	rowLocatorRunsVersion            uint16 = 1
	rowLocatorRunsHeaderBytes               = 32
	rowLocatorRunEntryBytes                 = 24
	rowLocatorCompactMagic           uint32 = 0x50434c52 // "RLCP", little-endian on disk.
	rowLocatorCompactVersion         uint16 = 1
	rowLocatorCompactHeaderBytes            = 24
	rowLocatorCompactEntryBytes             = 8
	preparedRowLocatorRawMaxBytes           = 64 << 10
	dictionaryDenseMagic             uint32 = 0x54434944 // "DICT", little-endian on disk.
	dictionaryDenseVersion           uint16 = 1
	dictionaryIndexedVersion         uint16 = 2
	dictionaryIndexedFlagDense       uint16 = 1 << 0
	dictionaryIndexedFlagFrontCoded  uint16 = 1 << 1
	dictionaryIndexedFlagFSST        uint16 = 1 << 2
	// DictionaryIndexedFlagFSST marks a DICT v2 per-column dictionary block
	// encoded with an embedded FSST symbol table and per-entry FSST payloads.
	DictionaryIndexedFlagFSST       uint16 = dictionaryIndexedFlagFSST
	dictionaryFrontCodedMinEntries         = 16
	dictionaryFSSTMinEntries               = 16
	dictionaryFrontCodedHeaderBytes        = 8
	dictionaryFSSTHeaderBytes              = 9 // 8-byte totalStrBytes + >=1-byte uvarint tableLen
	maxFrontCodedDictExpansionRatio        = 8
	// MaxFSSTDictExpansionRatio caps declared expanded string bytes relative to
	// the raw FSST dictionary block size so corrupt headers fail closed.
	MaxFSSTDictExpansionRatio      = 16
	dictionaryIndexedHeaderBytes   = 12
	dictionaryIndexedMinEntryBytes = 36

	// dictionaryFrontCodedBalancedMinCompressedSavingsRatio requires front-coding
	// to beat dense compressed size by at least 12% under AutoCodecBalanced when
	// front-coding stays in the same decode codec tier (e.g. Front+ZSTD vs
	// Dense+ZSTD or Front+MinLZ vs Dense+MinLZ), offsetting front-coded unpack
	// CPU (varint decode + dual memmove) and its extra full-arena allocation.
	dictionaryFrontCodedBalancedMinCompressedSavingsRatio = DefaultAutoCodecBalancedZSTDExtraSavingsRatio
	// dictionaryFrontCodedDensityMinCompressedSavingsRatio requires front-coding
	// to deliver at least 3% compressed savings under AutoCodecDensity.
	dictionaryFrontCodedDensityMinCompressedSavingsRatio = DefaultAutoCodecDensityZSTDExtraSavingsRatio
	// dictionaryFrontCodedExplicitMinCompressedSavingsRatio requires front-coding
	// to deliver at least 5% compressed savings under explicit non-AutoCodec
	// compression (e.g. CompressionMinLZ / CompressionZSTD).
	dictionaryFrontCodedExplicitMinCompressedSavingsRatio = DefaultAutoCodecMinSavingsRatio
)

type rowLocatorRun struct {
	partRowStart  uint64
	rowCount      uint64
	basePrimaryID int64
}

func isHeaderPartIDRowLocatorEncoding(encoding Encoding) bool {
	switch encoding {
	case EncodingRowLocatorContiguous, EncodingRowLocatorRuns, EncodingRowLocatorCompact:
		return true
	default:
		return false
	}
}

type ColumnPartImageSectionKind string

const (
	ColumnPartImageSectionManifest          ColumnPartImageSectionKind = "manifest"
	ColumnPartImageSectionDescriptor        ColumnPartImageSectionKind = "descriptor"
	ColumnPartImageSectionSortKeyMetadata   ColumnPartImageSectionKind = "sort_key_metadata"
	ColumnPartImageSectionSortKeyMarks      ColumnPartImageSectionKind = "sort_key_marks"
	ColumnPartImageSectionRowLocators       ColumnPartImageSectionKind = "row_locators"
	ColumnPartImageSectionAggregateMetadata ColumnPartImageSectionKind = "aggregate_metadata"
	ColumnPartImageSectionColumnStats       ColumnPartImageSectionKind = "column_stats"
	ColumnPartImageSectionPruningMetadata   ColumnPartImageSectionKind = "pruning_metadata"
	ColumnPartImageSectionDictLengths       ColumnPartImageSectionKind = "part_dict_lengths"
	ColumnPartImageSectionDictionaries      ColumnPartImageSectionKind = "dictionaries"
	ColumnPartImageSectionLayoutContract    ColumnPartImageSectionKind = "layout_contract"
	ColumnPartImageSectionColumnData        ColumnPartImageSectionKind = "column_data"
	ColumnPartImageSectionColumnOffsets     ColumnPartImageSectionKind = "column_offsets"
	ColumnPartImageSectionColumnValues      ColumnPartImageSectionKind = "column_values"
	ColumnPartImageSectionPadding           ColumnPartImageSectionKind = "padding"
)

type ColumnPartImageSectionCategory string

const (
	ColumnPartImageCategoryManifest              ColumnPartImageSectionCategory = "manifest"
	ColumnPartImageCategoryDescriptor            ColumnPartImageSectionCategory = "descriptor"
	ColumnPartImageCategorySortKeyMetadata       ColumnPartImageSectionCategory = "sort_key_metadata"
	ColumnPartImageCategoryMarks                 ColumnPartImageSectionCategory = "marks"
	ColumnPartImageCategoryLocators              ColumnPartImageSectionCategory = "locators"
	ColumnPartImageCategoryAggregateMetadata     ColumnPartImageSectionCategory = "aggregate_metadata"
	ColumnPartImageCategoryColumnStats           ColumnPartImageSectionCategory = "column_stats"
	ColumnPartImageCategoryPruningMetadata       ColumnPartImageSectionCategory = "pruning_metadata"
	ColumnPartImageCategoryDictionaries          ColumnPartImageSectionCategory = "dictionaries"
	ColumnPartImageCategoryLayoutContract        ColumnPartImageSectionCategory = "layout_contract"
	ColumnPartImageCategoryDeclaredColumns       ColumnPartImageSectionCategory = "declared_columns"
	ColumnPartImageCategoryDeclaredColumnOffsets ColumnPartImageSectionCategory = "declared_column_offsets"
	ColumnPartImageCategoryDeclaredColumnValues  ColumnPartImageSectionCategory = "declared_column_values"
	ColumnPartImageCategoryPadding               ColumnPartImageSectionCategory = "padding"
)

type ColumnPartImageOptions struct {
	// BuildCodec is borrowed for this operation only. Its owner closes it after
	// encoding; neither the image nor its format retains the codec.
	BuildCodec          *BuildCodec
	Dictionaries        map[string]map[string]int64
	LayoutLogicalTypes  map[string]string
	DictionaryOrder     map[string]bool
	DictionaryCollation map[string]string
	// SectionAlignment defaults to 8. Writers may request 64-byte section
	// placement for direct SIMD views; readers continue accepting 8-byte images.
	SectionAlignment int
	// SectionCompression compresses eligible whole-image sections. It is
	// intentionally limited to sections whose raw length can be recovered from
	// existing manifest fields without a TCIM/TCS1 format change.
	SectionCompression Compression
	// SectionZSTDLevel selects the ZSTD encoder level for explicit non-auto
	// CompressionZSTD whole-image sections when SectionZSTDLevelSet is true.
	// When SectionZSTDLevelSet is false, existing callers retain ZSTDLevelDefault;
	// L0 bulk ingest sets SectionZSTDLevelSet = true and SectionZSTDLevel =
	// ZSTDLevelFastest to avoid zstd.doubleFastEncoder CPU and ~16 MiB/worker
	// live encoder state while keeping wire format "zstd".
	SectionZSTDLevel        compresspolicy.ZSTDLevelHint
	SectionZSTDLevelSet     bool
	SectionAutoCodec        bool
	SectionAutoCodecOptions AutoCodecOptions
	// PolicyStamp optionally writes the 16-bit semantic (profile, tier) policy
	// stamp into TCIM v4 headerFlags bits 2..9 with bit 15 set. When Present is
	// false, only the legacy 2-bit summary bucket is written.
	PolicyStamp                     ColumnPartImagePolicyStamp
	RowLocatorSectionCompression    Compression
	RowLocatorSectionCompressionSet bool
	DictionarySectionCompression    Compression
	DictionarySectionCompressionSet bool
	// PerColumnDictionaryBlocks writes ColumnPartImageSectionDictionaries in
	// the versioned v2 per-column indexed format (compact uncompressed header
	// and offset table followed by independently compressed per-column
	// dictionary blocks) so selective readers such as DictionariesForModes
	// decompress only requested columns.
	PerColumnDictionaryBlocks bool
	// AllowFSSTDictionaries enables emitting DICT v2 per-column dictionary
	// blocks using dictionaryIndexedFlagFSST (1 << 2). Defaults to false in
	// CP8 until all direct DICT v2 parsers (CP9b) support the flag.
	AllowFSSTDictionaries bool
	// DisableLayoutContractV4 forces emitting legacy ColumnPartLayoutContract
	// format v3 instead of the default format v4 (which adds ColumnStats +
	// DictLengths/DictLengthsIndex section descriptors and per-block
	// PayloadCRC32 in the existing 88-byte block slot). Intended only for
	// backward-compatibility tests.
	DisableLayoutContractV4              bool
	PruningMetadataSectionCompression    Compression
	PruningMetadataSectionCompressionSet bool
	// EncodeWorkers bounds intra-part parallel dictionary/section encoding
	// when BuildCodec == nil. Values <= 1 run sequentially.
	EncodeWorkers int
}

type ColumnPartImage struct {
	Version          uint16                     `json:"version"`
	AutoCodecProfile string                     `json:"auto_codec_profile,omitempty"`
	PolicyStamp      ColumnPartImagePolicyStamp `json:"policy_stamp,omitempty"`
	HasStringList    bool                       `json:"has_string_list,omitempty"`
	PartID           uint64                     `json:"part_id"`
	Rows             int                        `json:"rows"`
	ManifestBytes    int                        `json:"manifest_bytes"`
	Sections         []ColumnPartImageSection   `json:"sections"`
	Bytes            []byte                     `json:"-"`
}

type ColumnPartImageSection struct {
	Kind        ColumnPartImageSectionKind     `json:"kind"`
	Category    ColumnPartImageSectionCategory `json:"category"`
	Name        string                         `json:"name,omitempty"`
	Column      string                         `json:"column,omitempty"`
	Offset      int                            `json:"offset"`
	Length      int                            `json:"length"`
	Rows        int                            `json:"rows,omitempty"`
	Granules    int                            `json:"granules,omitempty"`
	Blocks      int                            `json:"blocks,omitempty"`
	Encoding    Encoding                       `json:"encoding,omitempty"`
	Compression Compression                    `json:"compression,omitempty"`
	RawBytes    int                            `json:"raw_bytes,omitempty"`
}

type ColumnPartImageSectionByteAccounting struct {
	Kind        ColumnPartImageSectionKind     `json:"kind"`
	Category    ColumnPartImageSectionCategory `json:"category"`
	Name        string                         `json:"name,omitempty"`
	Column      string                         `json:"column,omitempty"`
	Bytes       int                            `json:"bytes"`
	Compression Compression                    `json:"compression,omitempty"`
	RawBytes    int                            `json:"raw_bytes,omitempty"`
	StoredBytes int                            `json:"stored_bytes,omitempty"`
}

func BuildColumnPartImage(part *ColumnPart, opts ColumnPartImageOptions) (ColumnPartImage, error) {
	if part == nil {
		return ColumnPartImage{}, fmt.Errorf("typedcolumn: nil part")
	}
	if opts.SectionAutoCodec {
		if _, err := normalizeAutoCodecOptions(opts.SectionAutoCodecOptions); err != nil {
			return ColumnPartImage{}, err
		}
	}
	sectionAlignment, err := columnPartImageAlignment(opts.SectionAlignment)
	if err != nil {
		return ColumnPartImage{}, err
	}
	builder := columnPartImageBuilder{part: part, opts: opts, sectionAlignment: sectionAlignment}
	return builder.build()
}

// PreparedColumnPartImage holds pre-encoded ColumnPartImage sections whose
// heavy payloads (dictionaries, column granules, marks, stats, pruning) are
// independent of the final commit-assigned PartID. Calling Finalize(partID)
// re-encodes only the small PartID-bearing metadata sections (Descriptor,
// RowLocators, Manifest, LayoutContract) and emits a byte-for-byte identical
// ColumnPartImage to BuildColumnPartImage built directly with partID.
type PreparedColumnPartImage struct {
	builder             columnPartImageBuilder
	rowLocatorRaw       []byte
	pruningRaw          []byte
	pruningPartIDOffset []int
}

func PrepareColumnPartImage(part *ColumnPart, opts ColumnPartImageOptions) (*PreparedColumnPartImage, error) {
	if part == nil {
		return nil, fmt.Errorf("typedcolumn: nil part")
	}
	if opts.SectionAutoCodec {
		if _, err := normalizeAutoCodecOptions(opts.SectionAutoCodecOptions); err != nil {
			return nil, err
		}
	}
	sectionAlignment, err := columnPartImageAlignment(opts.SectionAlignment)
	if err != nil {
		return nil, err
	}
	builder := columnPartImageBuilder{part: part, opts: opts, sectionAlignment: sectionAlignment}
	if err := builder.encodeSectionsForPrepare(); err != nil {
		return nil, err
	}
	return &PreparedColumnPartImage{
		builder:             builder,
		rowLocatorRaw:       builder.preparedRowLocatorRaw,
		pruningRaw:          builder.preparedPruningRaw,
		pruningPartIDOffset: builder.preparedPruningOffsets,
	}, nil
}

func (p *PreparedColumnPartImage) EstimatedBytes() int64 {
	if p == nil {
		return 0
	}
	var total int64
	for i := range p.builder.sections {
		total += int64(p.builder.sections[i].payloadLen())
	}
	total += int64(cap(p.rowLocatorRaw))
	total += int64(cap(p.pruningRaw))
	total += int64(cap(p.pruningPartIDOffset)) * int64(unsafe.Sizeof(int(0)))
	return total
}

func (p *PreparedColumnPartImage) Finalize(partID uint64) (ColumnPartImage, error) {
	if p == nil || p.builder.part == nil {
		return ColumnPartImage{}, fmt.Errorf("typedcolumn: nil prepared part image")
	}
	b := &p.builder
	if b.part.Descriptor.PartID != partID {
		b.part.Descriptor.PartID = partID
		if !b.part.ColumnStats.Empty() {
			b.part.ColumnStats.PartID = partID
			for name, st := range b.part.ColumnStats.Int64 {
				st.Envelope.PartID = partID
				b.part.ColumnStats.Int64[name] = st
			}
		}
		newTmp := func() columnPartImageBuilder {
			return columnPartImageBuilder{part: b.part, opts: b.opts, sectionAlignment: b.sectionAlignment, encoderCapacity: b.encoderCapacity}
		}
		for i := range b.sections {
			switch b.sections[i].section.Kind {
			case ColumnPartImageSectionDescriptor:
				tmp := newTmp()
				if err := tmp.addDescriptorSection(); err != nil {
					return ColumnPartImage{}, err
				}
				b.sections[i] = tmp.sections[0]
			case ColumnPartImageSectionRowLocators:
				sec := &b.sections[i]
				compression := b.sectionCompression(ColumnPartImageSectionRowLocators)
				useAuto := b.sectionUsesAutoCodec(ColumnPartImageSectionRowLocators)
				if isHeaderPartIDRowLocatorEncoding(sec.section.Encoding) &&
					!useAuto &&
					compression == CompressionNone &&
					sec.section.Compression == CompressionNone &&
					len(sec.data) >= 16 {
					binary.LittleEndian.PutUint64(sec.data[8:16], partID)
				} else if isHeaderPartIDRowLocatorEncoding(sec.section.Encoding) &&
					len(p.rowLocatorRaw) >= 16 {
					binary.LittleEndian.PutUint64(p.rowLocatorRaw[8:16], partID)
					section := ColumnPartImageSection{
						Kind:     ColumnPartImageSectionRowLocators,
						Category: ColumnPartImageCategoryLocators,
						Name:     "primary_id_locators",
						Rows:     b.part.Descriptor.RowCount,
						Encoding: sec.section.Encoding,
					}
					selected, err := b.selectSectionPayload(section, p.rowLocatorRaw, compression, useAuto)
					if err != nil {
						return ColumnPartImage{}, err
					}
					b.sections[i] = selected
				} else {
					if b.part.Locators != nil {
						for k, loc := range b.part.Locators {
							loc.PartID = partID
							b.part.Locators[k] = loc
						}
					}
					tmp := newTmp()
					if err := tmp.addRowLocatorsSection(); err != nil {
						return ColumnPartImage{}, err
					}
					b.sections[i] = tmp.sections[0]
				}
			case ColumnPartImageSectionColumnStats:
				tmp := newTmp()
				if err := tmp.addColumnStatsSection(); err != nil {
					return ColumnPartImage{}, err
				}
				b.sections[i] = tmp.sections[0]
			case ColumnPartImageSectionPruningMetadata:
				sec := &b.sections[i]
				useAuto := b.sectionUsesAutoCodec(ColumnPartImageSectionPruningMetadata)
				if len(p.pruningPartIDOffset) > 0 && !useAuto && sec.section.Compression == CompressionNone && len(sec.data) > 0 {
					for _, off := range p.pruningPartIDOffset {
						binary.LittleEndian.PutUint64(sec.data[off:off+8], partID)
					}
				} else if len(p.pruningPartIDOffset) > 0 && len(p.pruningRaw) > 0 {
					for _, off := range p.pruningPartIDOffset {
						binary.LittleEndian.PutUint64(p.pruningRaw[off:off+8], partID)
					}
					section := ColumnPartImageSection{
						Kind:     ColumnPartImageSectionPruningMetadata,
						Category: ColumnPartImageCategoryPruningMetadata,
						Name:     "column_pruning",
						Rows:     b.part.Descriptor.RowCount,
						Granules: len(b.part.Descriptor.Granules),
						Blocks:   countColumnBlocks(b.part.Descriptor),
					}
					selected, err := b.selectSectionPayload(section, p.pruningRaw, b.sectionCompression(section.Kind), useAuto)
					if err != nil {
						return ColumnPartImage{}, err
					}
					b.sections[i] = selected
				} else {
					if !b.part.PruningMetadata.Empty() {
						b.part.PruningMetadata.PartID = partID
						for name, pr := range b.part.PruningMetadata.Int64 {
							pr.Envelope.PartID = partID
							b.part.PruningMetadata.Int64[name] = pr
						}
					}
					tmp := newTmp()
					if err := tmp.addPruningMetadataSection(); err != nil {
						return ColumnPartImage{}, err
					}
					b.sections[i] = tmp.sections[0]
				}
			case ColumnPartImageSectionLayoutContract:
				// Handled unconditionally below after refreshing partID so repeated
				// Finalize calls (same-ID or different-ID) always start from zeroed
				// offsets and a fresh layout seed matching BuildColumnPartImage.
			}
		}
	}
	for i := range b.sections {
		b.sections[i].section.Offset = 0
	}
	for i := range b.sections {
		if b.sections[i].section.Kind != ColumnPartImageSectionLayoutContract {
			continue
		}
		data, err := encodeColumnPartLayoutContractWithCapacity(b.part, b.opts, b.sections, 0, b.encoderCapacity)
		if err != nil {
			return ColumnPartImage{}, err
		}
		section := ColumnPartImageSection{
			Kind:     ColumnPartImageSectionLayoutContract,
			Category: ColumnPartImageCategoryLayoutContract,
			Name:     "writer_layout_contract",
			Rows:     b.part.Descriptor.RowCount,
			Granules: len(b.part.Descriptor.Granules),
			Blocks:   countColumnBlocks(b.part.Descriptor),
		}
		entry, err := b.selectSectionPayload(section, data, b.sectionCompression(section.Kind), b.sectionUsesAutoCodec(section.Kind))
		if err != nil {
			return ColumnPartImage{}, err
		}
		b.sections[i] = entry
		break
	}
	return b.assemble()
}

func (p *ColumnPart) WithImagePayloads(image ColumnPartImage) (*ColumnPart, error) {
	if p == nil {
		return nil, fmt.Errorf("typedcolumn: nil part")
	}
	if image.TotalBytes() == 0 {
		return nil, fmt.Errorf("typedcolumn: empty part image")
	}
	if err := image.validateForRead(); err != nil {
		return nil, err
	}
	if image.PartID != p.Descriptor.PartID {
		return nil, fmt.Errorf("typedcolumn: image part id=%d does not match part id=%d", image.PartID, p.Descriptor.PartID)
	}
	if image.Rows != p.Descriptor.RowCount {
		return nil, fmt.Errorf("typedcolumn: image rows=%d does not match part rows=%d", image.Rows, p.Descriptor.RowCount)
	}
	if err := validateImageDescriptorMatchesPart(image, p); err != nil {
		return nil, err
	}
	out := *p
	out.ColumnStats = cloneColumnPartStats(p.ColumnStats)
	out.PruningMetadata = cloneColumnPartPruning(p.PruningMetadata)
	out.Columns = make(map[string]ColumnPartColumn, len(p.Columns))
	for name, column := range p.Columns {
		outColumn := column
		outColumn.Blocks = append([]ColumnBlock(nil), column.Blocks...)
		out.Columns[name] = outColumn
	}
	if err := attachColumnPayloadsFromImage(image, out.Columns); err != nil {
		return nil, err
	}
	return &out, nil
}

func (i ColumnPartImage) TotalBytes() int {
	return len(i.Bytes)
}

func (i ColumnPartImage) CategoryBytes(category ColumnPartImageSectionCategory) int {
	switch category {
	case ColumnPartImageCategoryManifest:
		return i.ManifestBytes
	case ColumnPartImageCategoryPadding:
		return i.PaddingBytes()
	}
	total := 0
	for _, section := range i.Sections {
		if section.Category == category {
			total += section.Length
		}
	}
	return total
}

func (i ColumnPartImage) PaddingBytes() int {
	cursor := i.ManifestBytes
	padding := 0
	for _, section := range i.Sections {
		if section.Offset > cursor {
			padding += section.Offset - cursor
		}
		if end := section.Offset + section.Length; end > cursor {
			cursor = end
		}
	}
	if len(i.Bytes) > cursor {
		padding += len(i.Bytes) - cursor
	}
	return padding
}

func (i ColumnPartImage) SectionByteAccounting() []ColumnPartImageSectionByteAccounting {
	out := make([]ColumnPartImageSectionByteAccounting, 0, len(i.Sections)+1)
	if i.ManifestBytes > 0 {
		out = append(out, ColumnPartImageSectionByteAccounting{
			Kind:     ColumnPartImageSectionManifest,
			Category: ColumnPartImageCategoryManifest,
			Bytes:    i.ManifestBytes,
		})
	}
	if padding := i.PaddingBytes(); padding > 0 {
		out = append(out, ColumnPartImageSectionByteAccounting{
			Kind:     ColumnPartImageSectionPadding,
			Category: ColumnPartImageCategoryPadding,
			Bytes:    padding,
		})
	}
	for _, section := range i.Sections {
		rawBytes := section.Length
		compression := section.Compression
		if section.Kind == ColumnPartImageSectionRowLocators {
			if raw, err := rowLocatorSectionRawBytes(section.Rows); err == nil {
				rawBytes = raw
			} else {
				rawBytes = 0
			}
		} else if section.Kind == ColumnPartImageSectionDictionaries &&
			section.Encoding == EncodingDictionaryDense &&
			section.Compression == CompressionNone {
			if v2Raw, v2Compression, ok := indexedDictionarySectionAccounting(i, section); ok {
				rawBytes = v2Raw
				compression = v2Compression
			} else if section.RawBytes > 0 {
				rawBytes = section.RawBytes
			}
		} else if section.RawBytes > 0 {
			rawBytes = section.RawBytes
		}
		out = append(out, ColumnPartImageSectionByteAccounting{
			Kind:        section.Kind,
			Category:    section.Category,
			Name:        section.Name,
			Column:      section.Column,
			Bytes:       section.Length,
			Compression: compression,
			RawBytes:    rawBytes,
			StoredBytes: section.Length,
		})
	}
	return out
}

func indexedDictionarySectionAccounting(image ColumnPartImage, sec ColumnPartImageSection) (int, Compression, bool) {
	if sec.Encoding != EncodingDictionaryDense || sec.Compression != CompressionNone {
		return 0, CompressionNone, false
	}
	if sec.Offset < 0 || sec.Length < dictionaryIndexedHeaderBytes || sec.Offset > len(image.Bytes) || sec.Length > len(image.Bytes)-sec.Offset {
		return 0, CompressionNone, false
	}
	payload := image.Bytes[sec.Offset : sec.Offset+sec.Length]
	dec := columnPartImageDecoder{data: payload}
	magic, err := dec.u32()
	if err != nil || magic != dictionaryDenseMagic {
		return 0, CompressionNone, false
	}
	version, err := dec.u16()
	if err != nil || version != dictionaryIndexedVersion {
		return 0, CompressionNone, false
	}
	reserved, err := dec.u16()
	if err != nil || reserved != 0 {
		return 0, CompressionNone, false
	}
	count, err := dec.u32()
	if err != nil {
		return 0, CompressionNone, false
	}
	table, err := parseIndexedDictionaryTable(payload, &dec, count)
	if err != nil {
		return 0, CompressionNone, false
	}
	totalRaw := int64(dec.offset)
	var codecRawBytes [256]int64
	for _, entry := range table {
		if int64(entry.rawLen) > math.MaxInt64-totalRaw {
			totalRaw = math.MaxInt64
		} else {
			totalRaw += int64(entry.rawLen)
		}
		if entry.codec != CompressionNone {
			if int64(entry.rawLen) > math.MaxInt64-codecRawBytes[entry.codec] {
				codecRawBytes[entry.codec] = math.MaxInt64
			} else {
				codecRawBytes[entry.codec] += int64(entry.rawLen)
			}
		}
	}
	if totalRaw > int64(math.MaxInt) {
		totalRaw = int64(math.MaxInt)
	}
	bestCodec := CompressionNone
	bestBytes := int64(0)
	for code := 1; code < len(codecRawBytes); code++ {
		if codecRawBytes[code] > bestBytes {
			bestBytes = codecRawBytes[code]
			bestCodec = Compression(code)
		}
	}
	return int(totalRaw), bestCodec, true
}

func (i ColumnPartImage) columnDataSection(column string) (ColumnPartImageSection, bool) {
	for _, section := range i.Sections {
		if section.Kind == ColumnPartImageSectionColumnData && section.Column == column {
			return section, true
		}
	}
	return ColumnPartImageSection{}, false
}

func (i ColumnPartImage) columnOffsetsListSections(column string) (ColumnPartImageSection, ColumnPartImageSection, bool) {
	var offsets ColumnPartImageSection
	var values ColumnPartImageSection
	foundOffsets := false
	foundValues := false
	for _, section := range i.Sections {
		if section.Column != column {
			continue
		}
		switch section.Kind {
		case ColumnPartImageSectionColumnOffsets:
			if foundOffsets {
				return ColumnPartImageSection{}, ColumnPartImageSection{}, false
			}
			offsets = section
			foundOffsets = true
		case ColumnPartImageSectionColumnValues:
			if foundValues {
				return ColumnPartImageSection{}, ColumnPartImageSection{}, false
			}
			values = section
			foundValues = true
		}
	}
	return offsets, values, foundOffsets && foundValues
}

// ColumnOffsetsListSections returns the unique offsets and values sections for
// the named offsets-list column. The boolean is false when either section is
// missing or duplicated, so callers fail closed instead of selecting a last
// matching section from a malformed image.
func (i ColumnPartImage) ColumnOffsetsListSections(column string) (ColumnPartImageSection, ColumnPartImageSection, bool) {
	return i.columnOffsetsListSections(column)
}

func validateImageDescriptorMatchesPart(image ColumnPartImage, part *ColumnPart) error {
	descriptorSection, err := image.singleSection(ColumnPartImageSectionDescriptor)
	if err != nil {
		return err
	}
	descriptorBytes, err := image.descriptorSectionBytes(descriptorSection)
	if err != nil {
		return err
	}
	imageDesc, imageColumns, err := decodeColumnPartDescriptorSection(descriptorBytes)
	if err != nil {
		return err
	}
	partDesc := part.Descriptor
	imageDesc.SortKey = nil
	partDesc.SortKey = nil
	if !reflect.DeepEqual(imageDesc, partDesc) {
		return fmt.Errorf("typedcolumn: image descriptor does not match part descriptor")
	}
	sortKey, err := decodeSortKeyMetadataSection(image)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(sortKey, part.Descriptor.SortKey) {
		return fmt.Errorf("typedcolumn: image sort key does not match part sort key")
	}
	if len(imageColumns) != len(part.Columns) {
		return fmt.Errorf("typedcolumn: image has %d columns, part has %d", len(imageColumns), len(part.Columns))
	}
	for name, imageColumn := range imageColumns {
		partColumn, ok := part.Columns[name]
		if !ok {
			return fmt.Errorf("typedcolumn: image descriptor has unknown column %s", name)
		}
		partDefinition, err := comparablePartColumnDefinitionForImage(imageColumn.Definition, partColumn)
		if err != nil {
			return err
		}
		if comparableColumnDefinition(imageColumn.Definition) != partDefinition {
			return fmt.Errorf("typedcolumn: image descriptor column %s definition does not match part", name)
		}
		if len(imageColumn.Blocks) != len(partColumn.Blocks) {
			return fmt.Errorf("typedcolumn: image descriptor column %s blocks=%d part blocks=%d", name, len(imageColumn.Blocks), len(partColumn.Blocks))
		}
		for i := range imageColumn.Blocks {
			if imageColumn.Blocks[i].Descriptor != partColumn.Blocks[i].Descriptor {
				return fmt.Errorf("typedcolumn: image descriptor column %s block %d descriptor does not match part", name, i)
			}
			if comparableGranuleMetadata(imageColumn.Blocks[i].Granule) != comparableGranuleMetadata(partColumn.Blocks[i].Granule) {
				return fmt.Errorf("typedcolumn: image descriptor column %s block %d granule metadata does not match part", name, i)
			}
		}
	}
	return nil
}

func comparablePartColumnDefinitionForImage(imageDefinition ColumnDefinition, partColumn ColumnPartColumn) (ColumnDefinition, error) {
	definition := comparableColumnDefinition(partColumn.Definition)
	if imageDefinition.Type != ColumnTypeLowCardinalityCode || definition.Cardinality != 0 {
		return definition, nil
	}
	cardinality, err := imageColumnCardinalityForDescriptor(ColumnPartColumnDescriptor{
		Name: imageDefinition.Name,
		Type: imageDefinition.Type,
	}, partColumn)
	if err != nil {
		return ColumnDefinition{}, err
	}
	definition.Cardinality = cardinality
	return definition, nil
}

func comparableColumnDefinition(def ColumnDefinition) ColumnDefinition {
	def.CodecBlockRows = 0
	def.Compression = 0
	def.CompressionSet = false
	def.StatsDisabled = false
	return def
}

type comparableEncodedGranuleMetadata struct {
	Rows         int
	NullCount    int
	DefaultCount int
	HasMinMax    bool
	Min          int64
	Max          int64
	Encoding     Encoding
	Compression  Compression
	RawBytes     int
	StoredBytes  int
}

func comparableGranuleMetadata(granule EncodedGranule) comparableEncodedGranuleMetadata {
	return comparableEncodedGranuleMetadata{
		Rows:         granule.Rows,
		NullCount:    granule.NullCount,
		DefaultCount: granule.DefaultCount,
		HasMinMax:    granule.HasMinMax,
		Min:          granule.Min,
		Max:          granule.Max,
		Encoding:     granule.Encoding,
		Compression:  granule.Compression,
		RawBytes:     granule.RawBytes,
		StoredBytes:  granule.StoredBytes,
	}
}

type columnPartImageBuilder struct {
	part             *ColumnPart
	opts             ColumnPartImageOptions
	sectionAlignment int
	sections         []columnPartImageSectionData
	// Nonzero only for the allocation-planned raw ordinal constructor.
	encoderCapacity             int
	recordPreparedRowLocatorRaw bool
	preparedRowLocatorRaw       []byte
	preparedPruningRaw          []byte
	preparedPruningOffsets      []int
}

type columnPartImageSectionData struct {
	section ColumnPartImageSection
	data    []byte
	chunks  [][]byte
}

func (b *columnPartImageBuilder) newEncoder() columnPartImageEncoder {
	return columnPartImageEncoder{buf: make([]byte, 0, b.encoderCapacity)}
}

func (b *columnPartImageBuilder) encodeSectionsForPrepare() error {
	b.recordPreparedRowLocatorRaw = true
	if err := b.addDescriptorSection(); err != nil {
		return err
	}
	if err := b.addSortKeyMetadataSection(); err != nil {
		return err
	}
	if err := b.addSortKeyMarksSection(); err != nil {
		return err
	}
	if err := b.addRowLocatorsSection(); err != nil {
		return err
	}
	if err := b.addAggregateMetadataSections(); err != nil {
		return err
	}
	if err := b.addColumnStatsSection(); err != nil {
		return err
	}
	if err := b.addPruningMetadataSectionRecordingOffsets(); err != nil {
		return err
	}
	if err := b.addDictLengthsSection(); err != nil {
		return err
	}
	if err := b.addDictionarySection(); err != nil {
		return err
	}
	if err := b.addColumnDataSections(); err != nil {
		return err
	}
	if err := b.addLayoutContractSection(); err != nil {
		return err
	}
	return nil
}

func (b *columnPartImageBuilder) addPruningMetadataSectionRecordingOffsets() error {
	data, offsets, err := encodeColumnPartPruningSectionWithPartIDOffsets(b.part.PruningMetadata, b.encoderCapacity)
	if err != nil {
		return err
	}
	if len(data) == 0 {
		return nil
	}
	b.preparedPruningOffsets = offsets
	section := ColumnPartImageSection{
		Kind:     ColumnPartImageSectionPruningMetadata,
		Category: ColumnPartImageCategoryPruningMetadata,
		Name:     "column_pruning",
		Rows:     b.part.Descriptor.RowCount,
		Granules: len(b.part.Descriptor.Granules),
		Blocks:   countColumnBlocks(b.part.Descriptor),
	}
	compression := b.sectionCompression(section.Kind)
	if compression != CompressionNone || b.sectionUsesAutoCodec(section.Kind) {
		b.preparedPruningRaw = data
	}
	return b.appendSectionWithOptionalCompression(section, data, compression)
}

func (b *columnPartImageBuilder) encodeSections() error {
	if err := b.addDescriptorSection(); err != nil {
		return err
	}
	if err := b.addSortKeyMetadataSection(); err != nil {
		return err
	}
	if err := b.addSortKeyMarksSection(); err != nil {
		return err
	}
	if err := b.addRowLocatorsSection(); err != nil {
		return err
	}
	if err := b.addAggregateMetadataSections(); err != nil {
		return err
	}
	if err := b.addColumnStatsSection(); err != nil {
		return err
	}
	if err := b.addPruningMetadataSection(); err != nil {
		return err
	}
	if err := b.addDictLengthsSection(); err != nil {
		return err
	}
	if err := b.addDictionarySection(); err != nil {
		return err
	}
	if err := b.addColumnDataSections(); err != nil {
		return err
	}
	if err := b.addLayoutContractSection(); err != nil {
		return err
	}
	return nil
}

func (b *columnPartImageBuilder) build() (ColumnPartImage, error) {
	if err := b.encodeSections(); err != nil {
		return ColumnPartImage{}, err
	}
	return b.assemble()
}

func (b *columnPartImageBuilder) assemble() (ColumnPartImage, error) {
	_, autoProfile, err := columnPartImageAutoCodecHeaderFlags(b.part, b.opts)
	if err != nil {
		return ColumnPartImage{}, err
	}
	sections, manifest, err := b.layoutManifestAndSections()
	if err != nil {
		return ColumnPartImage{}, err
	}
	imageBytes := len(manifest)
	if len(sections) > 0 {
		last := sections[len(sections)-1]
		imageBytes = last.Offset + last.Length
	}
	out := make([]byte, 0, imageBytes)
	out = append(out, manifest...)
	var alignPad [64]byte
	for _, section := range b.sections {
		if section.section.Offset < len(out) {
			return ColumnPartImage{}, fmt.Errorf("typedcolumn: section %s offset=%d overlaps image bytes=%d", section.section.Kind, section.section.Offset, len(out))
		}
		if pad := section.section.Offset - len(out); pad > 0 {
			if pad <= len(alignPad) {
				out = append(out, alignPad[:pad]...)
			} else {
				out = append(out, make([]byte, pad)...)
			}
		}
		out = section.appendPayloadTo(out)
	}
	image := ColumnPartImage{
		Version:          columnPartImageVersion,
		AutoCodecProfile: autoProfile,
		PolicyStamp:      columnPartImageEffectivePolicyStamp(b.part, b.opts),
		HasStringList:    partHasStringListColumn(b.part),
		PartID:           b.part.Descriptor.PartID,
		Rows:             b.part.Descriptor.RowCount,
		ManifestBytes:    len(manifest),
		Sections:         sections,
		Bytes:            out,
	}
	if _, err := CertifyColumnPartLayoutContractFromImage(image); err != nil {
		return ColumnPartImage{}, fmt.Errorf("typedcolumn: writer-certified layout contract validation: %w", err)
	}
	return image, nil
}

func (b *columnPartImageBuilder) layoutManifestAndSections() ([]ColumnPartImageSection, []byte, error) {
	headerFlags, _, err := columnPartImageAutoCodecHeaderFlags(b.part, b.opts)
	if err != nil {
		return nil, nil, err
	}
	sections := make([]ColumnPartImageSection, len(b.sections))
	for i := range b.sections {
		sections[i] = b.sections[i].section
	}
	manifestBytes := 0
	layoutReserved := 0
	for attempt := 0; attempt < 8; attempt++ {
		manifest, err := encodeColumnPartImageManifestWithFlagsAndCapacity(b.part, sections, manifestBytes, headerFlags, b.encoderCapacity)
		if err != nil {
			return nil, nil, err
		}
		offset := alignColumnPartImageOffsetTo(len(manifest), b.sectionAlignment)
		for i := range b.sections {
			offset = alignColumnPartImageOffsetTo(offset, b.sectionAlignment)
			b.sections[i].section.Offset = offset
			b.sections[i].section.Length = b.sections[i].payloadLen()
			sections[i] = b.sections[i].section
			advance := b.sections[i].payloadLen()
			if b.sections[i].section.Kind == ColumnPartImageSectionLayoutContract && layoutReserved > advance {
				advance = layoutReserved
			}
			offset += advance
		}
		forceUncompressed := attempt >= 6
		newReserved, layoutChanged, err := b.refreshLayoutContractSection(sections, len(manifest), layoutReserved, forceUncompressed)
		if err != nil {
			return nil, nil, err
		}
		layoutReserved = newReserved
		finalManifest, err := encodeColumnPartImageManifestWithFlagsAndCapacity(b.part, sections, len(manifest), headerFlags, b.encoderCapacity)
		if err != nil {
			return nil, nil, err
		}
		if !layoutChanged && len(finalManifest) == len(manifest) {
			return sections, finalManifest, nil
		}
		manifestBytes = len(finalManifest)
	}
	return nil, nil, fmt.Errorf("typedcolumn: part image manifest length did not stabilize")
}

func (b *columnPartImageBuilder) addDescriptorSection() error {
	enc := b.newEncoder()
	desc := b.part.Descriptor
	enc.u16(uint16(desc.Version))
	enc.u64(desc.PartID)
	enc.u32(desc.SchemaVersion)
	enc.i64(int64(desc.RowCount))
	enc.i64(int64(desc.VisibleRowCount))
	enc.stringSlice(desc.LogicalPrimaryKey)
	enc.u32(uint32(len(desc.Granules)))
	for _, granule := range desc.Granules {
		enc.i64(int64(granule.Ordinal))
		enc.i64(int64(granule.FirstRow))
		enc.i64(int64(granule.RowCount))
		enc.i64(int64(granule.VisibleRows))
		enc.i64(int64(granule.DeletedRows))
		enc.i64(granule.IDLower)
		enc.i64(granule.IDUpperExclusive)
		enc.i64(int64(granule.MarkOrdinal))
	}
	enc.u32(uint32(len(desc.Columns)))
	for _, column := range desc.Columns {
		partColumn, ok := b.part.Columns[column.Name]
		if !ok {
			return fmt.Errorf("typedcolumn: missing column %s", column.Name)
		}
		enc.str(column.Name)
		columnType, err := columnTypeCode(column.Type)
		if err != nil {
			return err
		}
		enc.u16(columnType)
		cardinality, err := imageColumnCardinalityForDescriptor(column, partColumn)
		if err != nil {
			return err
		}
		enc.u32(cardinality)
		if column.FixedWidthElements < 0 || uint64(column.FixedWidthElements) > uint64(^uint32(0)) {
			return fmt.Errorf("typedcolumn: descriptor column %s fixed-width elements=%d", column.Name, column.FixedWidthElements)
		}
		switch column.Type {
		case ColumnTypeFloat32Vector, ColumnTypeUint8Vector, ColumnTypeInt8Vector, ColumnTypeUint16Vector, ColumnTypeInt16Vector, ColumnTypeUint32Vector, ColumnTypeInt32Vector, ColumnTypeUint64Vector, ColumnTypeInt64Vector, ColumnTypeFloat16Vector, ColumnTypeBFloat16Vector, ColumnTypeFloat64Vector:
			if column.FixedWidthElements <= 0 {
				return fmt.Errorf("typedcolumn: descriptor column %s type=%s requires positive fixed-width elements", column.Name, column.Type)
			}
			if column.BitsPerElement != 0 {
				return fmt.Errorf("typedcolumn: descriptor column %s type=%s requires bits_per_element=0", column.Name, column.Type)
			}
		case ColumnTypeFixedBytes:
			if column.FixedWidthElements <= 0 {
				return fmt.Errorf("typedcolumn: descriptor column %s type=%s requires positive fixed-width elements/bytes_per_row", column.Name, column.Type)
			}
			if column.BitsPerElement != 0 {
				return fmt.Errorf("typedcolumn: descriptor column %s type=%s requires bits_per_element=0", column.Name, column.Type)
			}
			if !columnDescriptorAllBlocksEncoding(column, EncodingRawFixedBytes) {
				zeroRowFixedBytes := desc.RowCount == 0 && len(column.Blocks) == 0 && partColumn.Definition.Encoding == EncodingRawFixedBytes
				if !zeroRowFixedBytes {
					return fmt.Errorf("typedcolumn: descriptor column %s type=%s requires encoding=%s", column.Name, column.Type, EncodingRawFixedBytes)
				}
			}
		case ColumnTypePackedBitVector, ColumnTypePackedUint2Vector, ColumnTypePackedUint4Vector:
			bitsPerElement, ok := PackedUintVectorBits(column.Type)
			if !ok || column.FixedWidthElements <= 0 || column.BitsPerElement != bitsPerElement {
				return fmt.Errorf("typedcolumn: descriptor column %s type=%s requires positive fixed-width elements and bits_per_element=%d", column.Name, column.Type, bitsPerElement)
			}
			wantEncoding, _ := PackedUintVectorEncoding(column.Type)
			if !columnDescriptorAllBlocksEncoding(column, wantEncoding) {
				zeroRowPacked := desc.RowCount == 0 && len(column.Blocks) == 0 && partColumn.Definition.Encoding == wantEncoding
				if !zeroRowPacked {
					return fmt.Errorf("typedcolumn: descriptor column %s type=%s requires encoding=%s", column.Name, column.Type, wantEncoding)
				}
			}
		case ColumnTypeUint32List, ColumnTypeStringList:
			if column.BitsPerElement != 0 {
				return fmt.Errorf("typedcolumn: descriptor column %s type=%s requires bits_per_element=0", column.Name, column.Type)
			}
			if column.FixedWidthElements != 0 {
				return fmt.Errorf("typedcolumn: descriptor column %s type=%s requires fixed-width elements=0", column.Name, column.Type)
			}
			if !columnDescriptorAllBlocksEncoding(column, EncodingRawUint32OffsetsList) {
				zeroRowOffsetsList := desc.RowCount == 0 && len(column.Blocks) == 0 && partColumn.Definition.Encoding == EncodingRawUint32OffsetsList
				if !zeroRowOffsetsList {
					return fmt.Errorf("typedcolumn: descriptor column %s type=%s requires encoding=%s", column.Name, column.Type, EncodingRawUint32OffsetsList)
				}
			}
		case ColumnTypeBytes:
			if column.BitsPerElement != 0 {
				return fmt.Errorf("typedcolumn: descriptor column %s type=%s requires bits_per_element=0", column.Name, column.Type)
			}
			if column.FixedWidthElements != 0 {
				return fmt.Errorf("typedcolumn: descriptor column %s type=%s requires fixed-width elements=0", column.Name, column.Type)
			}
			if !columnDescriptorAllBlocksEncoding(column, EncodingRawBytesOffsets) {
				zeroRowBytes := desc.RowCount == 0 && len(column.Blocks) == 0 && partColumn.Definition.Encoding == EncodingRawBytesOffsets
				if !zeroRowBytes {
					return fmt.Errorf("typedcolumn: descriptor column %s type=%s requires encoding=%s", column.Name, column.Type, EncodingRawBytesOffsets)
				}
			}
		case ColumnTypeAdjacencyList:
			if column.BitsPerElement != 0 {
				return fmt.Errorf("typedcolumn: descriptor column %s type=%s requires bits_per_element=0", column.Name, column.Type)
			}
			if column.FixedWidthElements < 0 {
				return fmt.Errorf("typedcolumn: descriptor column %s type=%s has negative fixed-width elements=%d", column.Name, column.Type, column.FixedWidthElements)
			}
			if column.FixedWidthElements == 0 && !columnDescriptorAllBlocksEncoding(column, EncodingRawUint32OffsetsList) {
				zeroRowOffsetsList := desc.RowCount == 0 && len(column.Blocks) == 0 && partColumn.Definition.Encoding == EncodingRawUint32OffsetsList
				if !zeroRowOffsetsList {
					return fmt.Errorf("typedcolumn: descriptor column %s type=%s requires positive fixed-width elements unless encoding=%s", column.Name, column.Type, EncodingRawUint32OffsetsList)
				}
			}
		default:
			if column.BitsPerElement != 0 {
				return fmt.Errorf("typedcolumn: descriptor column %s type=%s has bits_per_element=%d", column.Name, column.Type, column.BitsPerElement)
			}
			if column.FixedWidthElements != 0 {
				return fmt.Errorf("typedcolumn: descriptor column %s type=%s has fixed-width elements=%d", column.Name, column.Type, column.FixedWidthElements)
			}
		}
		enc.u32(uint32(column.FixedWidthElements))
		if column.BitsPerElement < 0 || uint64(column.BitsPerElement) > uint64(^uint32(0)) {
			return fmt.Errorf("typedcolumn: descriptor column %s bits_per_element=%d", column.Name, column.BitsPerElement)
		}
		enc.u32(uint32(column.BitsPerElement))
		enc.u32(uint32(len(column.Blocks)))
		for i, block := range column.Blocks {
			if i >= len(partColumn.Blocks) {
				return fmt.Errorf("typedcolumn: descriptor column %s block %d missing payload block", column.Name, i)
			}
			granule := partColumn.Blocks[i].Granule
			enc.i64(int64(block.FirstRow))
			enc.i64(int64(block.RowCount))
			enc.i64(int64(block.FirstGranule))
			enc.i64(int64(block.LastGranule))
			enc.u16(uint16(block.Encoding))
			enc.u16(uint16(block.Compression))
			enc.i64(int64(block.RawBytes))
			enc.i64(int64(block.StoredBytes))
			enc.i64(int64(block.CodecBlockOrdinal))
			enc.i64(int64(granule.NullCount))
			enc.i64(int64(granule.DefaultCount))
			enc.boolean(granule.HasMinMax)
			enc.i64(granule.Min)
			enc.i64(granule.Max)
		}
	}
	section := ColumnPartImageSection{
		Kind:     ColumnPartImageSectionDescriptor,
		Category: ColumnPartImageCategoryDescriptor,
		Name:     "part_descriptor",
		Rows:     desc.RowCount,
		Granules: len(desc.Granules),
		Blocks:   countColumnBlocks(desc),
	}
	return b.appendSectionWithOptionalCompression(section, enc.bytes(), b.sectionCompression(section.Kind))
}

func columnDescriptorAllBlocksEncoding(column ColumnPartColumnDescriptor, encoding Encoding) bool {
	if len(column.Blocks) == 0 {
		return false
	}
	for _, block := range column.Blocks {
		if block.Encoding != encoding {
			return false
		}
	}
	return true
}

func imageColumnCardinalityForDescriptor(column ColumnPartColumnDescriptor, partColumn ColumnPartColumn) (uint32, error) {
	cardinality := partColumn.Definition.Cardinality
	if column.Type != ColumnTypeLowCardinalityCode {
		return cardinality, nil
	}
	for i, block := range partColumn.Blocks {
		if !block.Granule.HasMinMax {
			continue
		}
		if block.Granule.Min < 0 || block.Granule.Max < 0 {
			return 0, fmt.Errorf("typedcolumn: descriptor column %s block %d has negative low-cardinality min/max", column.Name, i)
		}
		needed := uint64(block.Granule.Max) + 1
		if needed > maxCodeCardinality {
			return 0, fmt.Errorf("typedcolumn: descriptor column %s block %d inferred cardinality %d exceeds cap %d", column.Name, i, needed, maxCodeCardinality)
		}
		if uint32(needed) > cardinality {
			cardinality = uint32(needed)
		}
	}
	if cardinality == 0 && (len(partColumn.Blocks) == 0 || partColumn.Definition.Encoding != EncodingNullableInt64) {
		return 0, fmt.Errorf("typedcolumn: descriptor column %s has zero low-cardinality cardinality", column.Name)
	}
	return cardinality, nil
}

func (b *columnPartImageBuilder) addSortKeyMetadataSection() error {
	enc := b.newEncoder()
	enc.u32(uint32(len(b.part.Descriptor.SortKey)))
	for _, column := range b.part.Descriptor.SortKey {
		enc.str(column.Column)
		enc.str(string(column.Direction))
		enc.str(string(column.Nulls))
	}
	b.appendSection(ColumnPartImageSection{
		Kind:     ColumnPartImageSectionSortKeyMetadata,
		Category: ColumnPartImageCategorySortKeyMetadata,
		Name:     "sort_key",
	}, enc.bytes())
	return nil
}

func (b *columnPartImageBuilder) addSortKeyMarksSection() error {
	enc := b.newEncoder()
	enc.u32(uint32(len(b.part.Marks)))
	for _, mark := range b.part.Marks {
		enc.i64(int64(mark.Rows))
		enc.stringSlice(mark.Columns)
		enc.u32(uint32(len(mark.Prefixes)))
		for _, prefix := range mark.Prefixes {
			enc.stringSlice(prefix.Columns)
			encodeSortKeyBound(&enc, prefix.Lower)
			encodeSortKeyBound(&enc, prefix.UpperExclusive)
		}
	}
	section := ColumnPartImageSection{
		Kind:     ColumnPartImageSectionSortKeyMarks,
		Category: ColumnPartImageCategoryMarks,
		Name:     "sort_key_marks",
		Rows:     b.part.Descriptor.RowCount,
		Granules: len(b.part.Marks),
	}
	return b.appendSectionWithOptionalCompression(section, enc.bytes(), b.sectionCompression(section.Kind))
}

func (b *columnPartImageBuilder) addRowLocatorsSection() error {
	compression := b.sectionCompression(ColumnPartImageSectionRowLocators)
	useAuto := b.sectionUsesAutoCodec(ColumnPartImageSectionRowLocators)
	appendRowLocators := func(section ColumnPartImageSection, payload []byte) error {
		if b.recordPreparedRowLocatorRaw &&
			(compression != CompressionNone || useAuto) &&
			isHeaderPartIDRowLocatorEncoding(section.Encoding) &&
			len(payload) <= preparedRowLocatorRawMaxBytes {
			b.preparedRowLocatorRaw = payload
		}
		return b.appendSectionWithOptionalCompression(section, payload, compression)
	}
	if b.part.Locators == nil && b.part.contiguousLocators.valid {
		rows := b.part.Descriptor.RowCount
		if uint64(rows) > uint64(^uint32(0)) {
			return fmt.Errorf("typedcolumn: row locator count=%d exceeds uint32", rows)
		}
		if _, err := rowLocatorSectionRawBytes(rows); err != nil {
			return err
		}
		base := b.part.contiguousLocators.base
		if rows > 0 && base > math.MaxInt64-int64(rows-1) {
			return fmt.Errorf("typedcolumn: contiguous row locator base=%d rows=%d exceeds int64 primary id range", base, rows)
		}
		section := ColumnPartImageSection{
			Kind:     ColumnPartImageSectionRowLocators,
			Category: ColumnPartImageCategoryLocators,
			Name:     "primary_id_locators",
			Rows:     rows,
			Encoding: EncodingRowLocatorContiguous,
		}
		enc := columnPartImageEncoder{buf: make([]byte, 0, rowLocatorContiguousPayloadBytes)}
		enc.u32(rowLocatorContiguousMagic)
		enc.u16(rowLocatorContiguousVersion)
		enc.u16(0)
		enc.u64(b.part.Descriptor.PartID)
		enc.u64(uint64(rows))
		enc.i64(base)
		return appendRowLocators(section, enc.bytes())
	}
	if err := validateDecodedRowLocators(b.part.Descriptor, b.part.Descriptor.PartID, b.part.Locators); err != nil {
		return err
	}
	rows := len(b.part.Locators)
	section := ColumnPartImageSection{
		Kind:     ColumnPartImageSectionRowLocators,
		Category: ColumnPartImageCategoryLocators,
		Name:     "primary_id_locators",
		Rows:     rows,
	}
	if uint64(rows) > uint64(^uint32(0)) {
		return fmt.Errorf("typedcolumn: row locator count=%d exceeds uint32", rows)
	}
	rawPayloadBytes, err := rowLocatorSectionRawBytes(rows)
	if err != nil {
		return err
	}
	if rows > 0 && granulesCoverContiguously(b.part.Descriptor) {
		primaryByRow := make([]int64, rows)
		for primaryID, locator := range b.part.Locators {
			primaryByRow[locator.PartRow] = primaryID
		}
		compactPayloadBytes, err := rowLocatorCompactSectionRawBytes(rows)
		if err != nil {
			return err
		}
		runLimitBytes := rawPayloadBytes
		if compactPayloadBytes < runLimitBytes {
			runLimitBytes = compactPayloadBytes
		}
		runs, okRuns := detectRowLocatorRuns(primaryByRow, runLimitBytes)
		if okRuns && len(runs) == 1 && rawPayloadBytes > rowLocatorContiguousPayloadBytes {
			base := runs[0].basePrimaryID
			if base > math.MaxInt64-int64(rows-1) {
				return fmt.Errorf("typedcolumn: contiguous row locator base=%d rows=%d exceeds int64 primary id range", base, rows)
			}
			enc := columnPartImageEncoder{buf: make([]byte, 0, rowLocatorContiguousPayloadBytes)}
			enc.u32(rowLocatorContiguousMagic)
			enc.u16(rowLocatorContiguousVersion)
			enc.u16(0)
			enc.u64(b.part.Descriptor.PartID)
			enc.u64(uint64(rows))
			enc.i64(base)
			section.Encoding = EncodingRowLocatorContiguous
			return appendRowLocators(section, enc.bytes())
		}
		if okRuns && len(runs) >= 2 {
			runsPayloadBytes := rowLocatorRunsHeaderBytes + len(runs)*rowLocatorRunEntryBytes
			enc := columnPartImageEncoder{buf: make([]byte, 0, runsPayloadBytes)}
			enc.u32(rowLocatorRunsMagic)
			enc.u16(rowLocatorRunsVersion)
			enc.u16(0)
			enc.u64(b.part.Descriptor.PartID)
			enc.u64(uint64(rows))
			enc.u64(uint64(len(runs)))
			for _, run := range runs {
				enc.u64(run.partRowStart)
				enc.u64(run.rowCount)
				enc.i64(run.basePrimaryID)
			}
			section.Encoding = EncodingRowLocatorRuns
			return appendRowLocators(section, enc.bytes())
		}
		if compactPayloadBytes < rawPayloadBytes {
			enc := columnPartImageEncoder{buf: make([]byte, 0, compactPayloadBytes)}
			enc.u32(rowLocatorCompactMagic)
			enc.u16(rowLocatorCompactVersion)
			enc.u16(0)
			enc.u64(b.part.Descriptor.PartID)
			enc.u64(uint64(rows))
			for _, primaryID := range primaryByRow {
				enc.i64(primaryID)
			}
			section.Encoding = EncodingRowLocatorCompact
			return appendRowLocators(section, enc.bytes())
		}
	}
	primaryIDs := make([]int64, 0, rows)
	for primaryID := range b.part.Locators {
		primaryIDs = append(primaryIDs, primaryID)
	}
	sort.Slice(primaryIDs, func(i, j int) bool { return primaryIDs[i] < primaryIDs[j] })
	enc := columnPartImageEncoder{buf: make([]byte, 0, rawPayloadBytes)}
	enc.u32(uint32(len(primaryIDs)))
	for _, primaryID := range primaryIDs {
		locator := b.part.Locators[primaryID]
		enc.i64(primaryID)
		enc.u64(locator.PartID)
		enc.u32(uint32(locator.PartRow))
		enc.u32(uint32(locator.GranuleOrdinal))
		enc.u32(uint32(locator.RowInGranule))
		enc.u32(0)
	}
	return appendRowLocators(section, enc.bytes())
}

func granulesCoverContiguously(desc ColumnPartDescriptor) bool {
	expectedRow := 0
	for _, granule := range desc.Granules {
		if granule.FirstRow != expectedRow || granule.RowCount < 0 {
			return false
		}
		expectedRow += granule.RowCount
	}
	return expectedRow == desc.RowCount
}

func detectRowLocatorRuns(primaryByRow []int64, limitBytes int) ([]rowLocatorRun, bool) {
	rows := len(primaryByRow)
	if rows == 0 {
		return nil, false
	}
	maxRuns := 1
	if limitBytes > rowLocatorRunsHeaderBytes {
		allowed := (limitBytes - 1 - rowLocatorRunsHeaderBytes) / rowLocatorRunEntryBytes
		if allowed > maxRuns {
			maxRuns = allowed
		}
	}
	runs := make([]rowLocatorRun, 0, min(maxRuns, 16))
	start := 0
	base := primaryByRow[0]
	prev := base
	for r := 1; r < rows; r++ {
		cur := primaryByRow[r]
		if prev < math.MaxInt64 && cur == prev+1 {
			prev = cur
			continue
		}
		runs = append(runs, rowLocatorRun{
			partRowStart:  uint64(start),
			rowCount:      uint64(r - start),
			basePrimaryID: base,
		})
		if len(runs) >= maxRuns {
			return nil, false
		}
		start = r
		base = cur
		prev = cur
	}
	runs = append(runs, rowLocatorRun{
		partRowStart:  uint64(start),
		rowCount:      uint64(rows - start),
		basePrimaryID: base,
	})
	return runs, true
}

func (b *columnPartImageBuilder) addAggregateMetadataSections() error {
	if len(b.part.AggregateMetadata) == 0 {
		return nil
	}
	names := make([]string, 0, len(b.part.AggregateMetadata))
	for name := range b.part.AggregateMetadata {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		metadata := b.part.AggregateMetadata[name]
		var enc columnPartImageEncoder
		if err := encodeAggregateMetadataDefinition(&enc, metadata.Definition); err != nil {
			return err
		}
		if err := encodeAggregateMetadataStats(&enc, metadata.Stats); err != nil {
			return err
		}
		enc.u32(uint32(len(metadata.Granules)))
		for _, granule := range metadata.Granules {
			enc.i64(int64(granule.GranuleOrdinal))
			enc.i64(int64(granule.FirstRow))
			enc.i64(int64(granule.RowCount))
			enc.i64(int64(granule.MatchedRows))
			enc.u32(uint32(len(granule.Entries)))
			for _, entry := range granule.Entries {
				enc.u32(entry.Group)
				enc.u32(entry.Count)
				enc.i64(entry.Min)
				enc.i64(entry.Max)
			}
		}
		b.appendSection(ColumnPartImageSection{
			Kind:     ColumnPartImageSectionAggregateMetadata,
			Category: ColumnPartImageCategoryAggregateMetadata,
			Name:     name,
			Rows:     metadata.Stats.RowsMatched,
			Granules: metadata.Stats.Granules,
			Blocks:   metadata.Stats.Entries,
		}, enc.bytes())
	}
	return nil
}

func (b *columnPartImageBuilder) addColumnStatsSection() error {
	data, err := encodeColumnPartStatsSectionWithCapacity(b.part.ColumnStats, b.encoderCapacity)
	if err != nil {
		return err
	}
	if len(data) == 0 {
		return nil
	}
	section := ColumnPartImageSection{
		Kind:     ColumnPartImageSectionColumnStats,
		Category: ColumnPartImageCategoryColumnStats,
		Name:     "column_stats",
		Rows:     b.part.Descriptor.RowCount,
		Granules: len(b.part.Descriptor.Granules),
		Blocks:   countColumnBlocks(b.part.Descriptor),
	}
	return b.appendSectionWithOptionalCompression(section, data, b.sectionCompression(section.Kind))
}

func (b *columnPartImageBuilder) addPruningMetadataSection() error {
	data, err := encodeColumnPartPruningSectionWithCapacity(b.part.PruningMetadata, b.encoderCapacity)
	if err != nil {
		return err
	}
	if len(data) == 0 {
		return nil
	}
	section := ColumnPartImageSection{
		Kind:     ColumnPartImageSectionPruningMetadata,
		Category: ColumnPartImageCategoryPruningMetadata,
		Name:     "column_pruning",
		Rows:     b.part.Descriptor.RowCount,
		Granules: len(b.part.Descriptor.Granules),
		Blocks:   countColumnBlocks(b.part.Descriptor),
	}
	return b.appendSectionWithOptionalCompression(section, data, b.sectionCompression(section.Kind))
}

func (b *columnPartImageBuilder) addDictionarySection() error {
	if len(b.opts.Dictionaries) == 0 {
		return nil
	}
	section := ColumnPartImageSection{
		Kind:     ColumnPartImageSectionDictionaries,
		Category: ColumnPartImageCategoryDictionaries,
		Name:     "part_dictionaries",
	}
	compression := b.sectionCompression(section.Kind)
	useAuto := b.sectionUsesAutoCodec(section.Kind)
	prepared := prepareDictionarySectionColumns(b.opts.Dictionaries)
	if b.opts.PerColumnDictionaryBlocks {
		selected, err := b.encodePreparedDictionaryIndexed(section, prepared, compression, useAuto)
		if err != nil {
			return err
		}
		b.sections = append(b.sections, selected)
		return nil
	}
	if !canCompressImageSectionWithAuto(section, prepared.rawSize, compression, useAuto) &&
		(!prepared.compactOK || !canCompressImageSectionWithAuto(section, prepared.compactSize, compression, useAuto)) {
		if prepared.compactOK {
			compactData := encodePreparedDictionaryCompact(prepared, b.encoderCapacity)
			section.Encoding = EncodingDictionaryDense
			section.Length = len(compactData)
			section.RawBytes = len(compactData)
			b.sections = append(b.sections, columnPartImageSectionData{section: section, data: compactData})
			return nil
		}
		rawData := encodePreparedDictionaryRaw(prepared, b.encoderCapacity)
		section.Length = len(rawData)
		section.RawBytes = len(rawData)
		b.sections = append(b.sections, columnPartImageSectionData{section: section, data: rawData})
		return nil
	}
	rawData := encodePreparedDictionaryRaw(prepared, b.encoderCapacity)
	rawSection, err := b.selectSectionPayload(section, rawData, compression, useAuto)
	if err != nil {
		return err
	}
	selected := rawSection
	if prepared.compactOK {
		compactData := encodePreparedDictionaryCompact(prepared, b.encoderCapacity)
		compactSection := section
		compactSection.Encoding = EncodingDictionaryDense
		compactSelection, err := b.selectSectionPayload(compactSection, compactData, compression, useAuto)
		if err != nil {
			return err
		}
		if len(compactSelection.data) < len(selected.data) {
			selected = compactSelection
		}
	}
	b.sections = append(b.sections, selected)
	return nil
}

type preparedDictionaryColumn struct {
	name        string
	denseValues []string
	entries     []dictionaryImageEntry
}

type preparedDictionarySection struct {
	columns     []preparedDictionaryColumn
	rawSize     int
	compactSize int
	compactOK   bool
}

func prepareDictionarySectionColumns(dictionaries map[string]map[string]int64) preparedDictionarySection {
	names := make([]string, 0, len(dictionaries))
	for name := range dictionaries {
		names = append(names, name)
	}
	sort.Strings(names)

	out := preparedDictionarySection{
		columns:     make([]preparedDictionaryColumn, len(names)),
		rawSize:     4,
		compactSize: 12,
		compactOK:   true,
	}
	var seen []bool
	for i, name := range names {
		values := dictionaries[name]
		n := len(values)
		colHeaderBytes := 4 + len(name) + 4
		out.rawSize += colHeaderBytes
		out.compactSize += colHeaderBytes

		dense := true
		var denseValues []string
		if n > 0 {
			denseValues = make([]string, n)
			if cap(seen) < n {
				seen = make([]bool, n)
			} else {
				seen = seen[:n]
				clear(seen)
			}
			for value, code := range values {
				if code < 0 || code >= int64(n) || seen[int(code)] {
					dense = false
					break
				}
				seen[int(code)] = true
				denseValues[int(code)] = value
			}
		}
		if dense {
			for _, value := range denseValues {
				valLen := 4 + len(value)
				out.rawSize += 8 + valLen
				out.compactSize += valLen
			}
			out.columns[i] = preparedDictionaryColumn{
				name:        name,
				denseValues: denseValues,
			}
			continue
		}
		entries := make([]dictionaryImageEntry, 0, n)
		for value, code := range values {
			entries = append(entries, dictionaryImageEntry{Value: value, Code: code})
		}
		sort.Slice(entries, func(a, b int) bool {
			if entries[a].Code != entries[b].Code {
				return entries[a].Code < entries[b].Code
			}
			return entries[a].Value < entries[b].Value
		})
		for idx, entry := range entries {
			if entry.Code != int64(idx) {
				out.compactOK = false
			}
			valLen := 4 + len(entry.Value)
			out.rawSize += 8 + valLen
			out.compactSize += valLen
		}
		out.columns[i] = preparedDictionaryColumn{
			name:    name,
			entries: entries,
		}
	}
	out.compactOK = out.compactOK && out.compactSize < out.rawSize
	return out
}

func encodePreparedDictionaryRaw(prepared preparedDictionarySection, minCapacity int) []byte {
	capacity := max(prepared.rawSize, minCapacity)
	enc := columnPartImageEncoder{buf: make([]byte, 0, capacity)}
	enc.u32(uint32(len(prepared.columns)))
	for _, col := range prepared.columns {
		enc.str(col.name)
		if col.entries == nil {
			enc.u32(uint32(len(col.denseValues)))
			for idx, value := range col.denseValues {
				enc.i64(int64(idx))
				enc.str(value)
			}
			continue
		}
		enc.u32(uint32(len(col.entries)))
		for _, entry := range col.entries {
			enc.i64(entry.Code)
			enc.str(entry.Value)
		}
	}
	return enc.bytes()
}

func encodePreparedDictionaryCompact(prepared preparedDictionarySection, minCapacity int) []byte {
	capacity := max(prepared.compactSize, minCapacity)
	enc := columnPartImageEncoder{buf: make([]byte, 0, capacity)}
	enc.u32(dictionaryDenseMagic)
	enc.u16(dictionaryDenseVersion)
	enc.u16(0)
	enc.u32(uint32(len(prepared.columns)))
	for _, col := range prepared.columns {
		enc.str(col.name)
		if col.entries == nil {
			enc.u32(uint32(len(col.denseValues)))
			for _, value := range col.denseValues {
				enc.str(value)
			}
			continue
		}
		enc.u32(uint32(len(col.entries)))
		for _, entry := range col.entries {
			enc.str(entry.Value)
		}
	}
	return enc.bytes()
}

type encodedIndexedDictionaryColumn struct {
	name          string
	entryCount    uint32
	flags         uint16
	codec         Compression
	rawLen        uint64
	payloadOffset int
	payloadLen    int
}

func frontCodedDictExpandedBound(rawLen, maxBytes uint64) uint64 {
	if rawLen > maxBytes/maxFrontCodedDictExpansionRatio {
		return maxBytes
	}
	return rawLen * maxFrontCodedDictExpansionRatio
}

// FSSTDictExpandedBound returns the fail-closed maximum expanded string bytes
// allowed for an FSST DICT v2 block of rawLen bytes (capped at maxBytes).
func FSSTDictExpandedBound(rawLen, maxBytes uint64) uint64 {
	if rawLen > maxBytes/MaxFSSTDictExpansionRatio {
		return maxBytes
	}
	return rawLen * MaxFSSTDictExpansionRatio
}

// encodeFSSTDictionaryBlock encodes denseValues using a trained FSSTTable into
// dst[:0]:
//
//	[uint64 LE totalStrBytes]
//	[uvarint fsstTableLen]
//	[fsstTableBytes]
//	repeat len(denseValues) times:
//	  [uvarint encodedLen][fsstEncodedBytes]
//
// If maxBytes > 0 and the encoded size reaches or exceeds maxBytes, encoding
// aborts early and returns (dst, false).
func encodeFSSTDictionaryBlock(dst []byte, denseValues []string, totalStrBytes uint64, maxBytes int) ([]byte, bool) {
	if len(denseValues) == 0 || totalStrBytes == 0 {
		return dst[:0], false
	}
	sampleCap := min(len(denseValues), 256)
	samples := make([][]byte, 0, sampleCap)
	step := 1
	if len(denseValues) > sampleCap {
		step = len(denseValues) / sampleCap
	}
	for i := 0; i < len(denseValues) && len(samples) < sampleCap; i += step {
		if len(denseValues[i]) > 0 {
			samples = append(samples, []byte(denseValues[i]))
		}
	}
	tbl := TrainFSST(samples)
	if tbl.Count == 0 {
		return dst[:0], false
	}
	tblBytes := tbl.MarshalBinary()
	var tblLenBuf [binary.MaxVarintLen64]byte
	tblLenN := binary.PutUvarint(tblLenBuf[:], uint64(len(tblBytes)))
	if maxBytes > 0 && dictionaryFrontCodedHeaderBytes+tblLenN+len(tblBytes) >= maxBytes {
		return dst[:0], false
	}
	ix := tbl.BuildIndex()
	out := binary.LittleEndian.AppendUint64(dst[:0], totalStrBytes)
	out = append(out, tblLenBuf[:tblLenN]...)
	out = append(out, tblBytes...)
	var entryScratch []byte
	for _, value := range denseValues {
		entryScratch = tbl.EncodeInto(&ix, entryScratch[:0], []byte(value))
		out = binary.AppendUvarint(out, uint64(len(entryScratch)))
		out = append(out, entryScratch...)
		if maxBytes > 0 && len(out) >= maxBytes {
			return out, false
		}
	}
	return out, true
}

func commonPrefixLen(a, b string) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	i := 0
	for i+8 <= n {
		if a[i:i+8] != b[i:i+8] {
			break
		}
		i += 8
	}
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// encodeFrontCodedDictionaryBlock encodes denseValues using incremental front
// coding into dst[:0]:
//
//	[uint64 LE totalStrBytes]
//	repeat len(denseValues) times:
//	  [uvarint sharedPrefixLen][uvarint suffixLen][suffix bytes]
//
// If maxBytes > 0 and the encoded size reaches or exceeds maxBytes, encoding
// aborts early and returns (dst, false).
func encodeFrontCodedDictionaryBlock(dst []byte, denseValues []string, totalStrBytes uint64, maxBytes int) ([]byte, bool) {
	if maxBytes > 0 && dictionaryFrontCodedHeaderBytes >= maxBytes {
		return dst[:0], false
	}
	out := binary.LittleEndian.AppendUint64(dst[:0], totalStrBytes)
	for j, value := range denseValues {
		shared := 0
		if j > 0 {
			shared = commonPrefixLen(denseValues[j-1], value)
		}
		suffix := value[shared:]
		out = binary.AppendUvarint(out, uint64(shared))
		out = binary.AppendUvarint(out, uint64(len(suffix)))
		out = append(out, suffix...)
		if maxBytes > 0 && len(out) >= maxBytes {
			return out, false
		}
	}
	return out, true
}

type dictRepKind uint8

const (
	dictRepDense dictRepKind = iota
	dictRepFrontCoded
	dictRepFSST
)

type dictCandidateSpec struct {
	rep       dictRepKind
	codec     Compression
	zstdLevel compresspolicy.ZSTDLevelHint
	storedLen int
	rawLen    int
}

const (
	// Unpack CPU overheads (ns/KiB) for non-dense dictionary encodings,
	// registered in dictionaryCodecRegistry so CalibrationDeterministicPriors
	// models their decode and encode costs natively inside
	// CompeteCandidatesWithProfile under SectionRoleFullDictionary.
	frontCodedEncodeOverheadNsPerKiB = 300
	frontCodedDecodeOverheadNsPerKiB = 260
	fsstEncodeOverheadNsPerKiB       = 1200
	fsstDecodeOverheadNsPerKiB       = 360
)

var dictCodecSlots struct {
	once sync.Once
	reg  *compresspolicy.CodecRegistry
	ids  [3][5]compresspolicy.CandidateID
}

func dictCodecBaseID(codec Compression, zstdLevel compresspolicy.ZSTDLevelHint) (int, compresspolicy.CandidateID) {
	switch codec {
	case CompressionMinLZ:
		return 1, compresspolicy.CandidateID{Codec: valuelog.BlockCodecMinLZ}
	case CompressionZSTD:
		switch zstdLevel {
		case compresspolicy.ZSTDLevelFastest:
			return 2, compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: compresspolicy.ZSTDLevelFastest}
		case compresspolicy.ZSTDLevelBetter:
			return 4, compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: compresspolicy.ZSTDLevelBetter}
		default:
			return 3, compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: compresspolicy.ZSTDLevelDefault}
		}
	default:
		return 0, compresspolicy.CandidateID{Codec: valuelog.BlockCodecNone}
	}
}

func dictionaryCodecRegistry() (*compresspolicy.CodecRegistry, *[3][5]compresspolicy.CandidateID) {
	dictCodecSlots.once.Do(func() {
		reg := compresspolicy.NewCodecRegistry()
		defaults := compresspolicy.DefaultCodecRegistry()
		repNames := [3]string{"dense", "front", "fsst"}
		encAdders := [3]float64{0, frontCodedEncodeOverheadNsPerKiB, fsstEncodeOverheadNsPerKiB}
		decAdders := [3]float64{0, frontCodedDecodeOverheadNsPerKiB, fsstDecodeOverheadNsPerKiB}
		baseCodecs := [5]compresspolicy.CandidateID{
			{Codec: valuelog.BlockCodecNone},
			{Codec: valuelog.BlockCodecMinLZ},
			{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: compresspolicy.ZSTDLevelFastest},
			{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: compresspolicy.ZSTDLevelDefault},
			{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: compresspolicy.ZSTDLevelBetter},
		}
		for rep := 0; rep < 3; rep++ {
			for ci, baseID := range baseCodecs {
				baseDesc, _ := defaults.Lookup(baseID)
				small := baseDesc.SmallBlock
				large := baseDesc.LargeBlock
				small.PriorEncodeNsPerKiB += encAdders[rep]
				small.PriorDecodeNsPerKiB += decAdders[rep]
				large.PriorEncodeNsPerKiB += encAdders[rep]
				large.PriorDecodeNsPerKiB += decAdders[rep]
				desc := compresspolicy.CodecDescriptor{
					Name:         "dict_" + repNames[rep] + "_" + baseDesc.Name,
					OrderRank:    uint16(100 + rep*10 + ci),
					LegalStreams: compresspolicy.StreamMaskColumn,
					// Leave MaxBlockBytes unset (0): obs.RawBytes holds the
					// shared denseRawLen baseline for ratio scoring, built-in
					// ZSTD's 1 MiB vlog cap does not apply to typedcolumn
					// dictionaries, and selectSectionPayloadLevelIntoWithLogicalSize
					// already enforces per-representation encoder limits
					// (including minlz.MaxBlockSize) before competition.
					EncoderStateBytes: baseDesc.EncoderStateBytes,
					DecoderStateBytes: baseDesc.DecoderStateBytes,
					SmallBlock:        small,
					LargeBlock:        large,
				}
				id, err := reg.Register(desc)
				if err != nil {
					panic("typedcolumn: register dict codec descriptor: " + err.Error())
				}
				dictCodecSlots.ids[rep][ci] = id
			}
		}
		dictCodecSlots.reg = reg
	})
	return dictCodecSlots.reg, &dictCodecSlots.ids
}

func effectiveDictZSTDLevel(useAuto bool, compression Compression, winLevel compresspolicy.ZSTDLevelHint, rawLen int, opts ColumnPartImageOptions) compresspolicy.ZSTDLevelHint {
	if compression != CompressionZSTD {
		return 0
	}
	if winLevel != 0 {
		return winLevel
	}
	if !useAuto {
		if opts.SectionZSTDLevelSet {
			return opts.SectionZSTDLevel
		}
		return compresspolicy.ZSTDLevelDefault
	}
	norm, err := normalizeAutoCodecOptionsForBlockClass(opts.SectionAutoCodecOptions, rawLen, compresspolicy.ColumnarBlockDictionary)
	if err != nil {
		return compresspolicy.ZSTDLevelDefault
	}
	return norm.spec.ZSTDLevel
}

// competeDictCandidateSubset scores a subset of dictionary representation
// candidates via CP1's CompeteCandidatesWithProfile under
// SectionRoleFullDictionary using deterministic priors (unless an explicit
// caller calibrator is set on intent).
func competeDictCandidateSubset(
	denseRawLen int,
	cands []dictCandidateSpec,
	indices []int,
	intent compresspolicy.Intent,
	lim compresspolicy.CompetitionLimits,
) (int, bool) {
	if len(indices) == 0 {
		return -1, false
	}
	reg, ids := dictionaryCodecRegistry()
	intent.Registry = reg
	if intent.Calibrator == nil || intent.CalibrationMode == compresspolicy.CalibrationDeterministicPriors {
		intent.Calibrator = nil
		intent.CalibrationMode = compresspolicy.CalibrationDeterministicPriors
	}
	dataClass := compresspolicy.ColumnarDataClassForBlock(compresspolicy.ColumnarBlockDictionary, denseRawLen)
	isLargeDict := dataClass == compresspolicy.ColumnarClassLargeDictionary &&
		denseRawLen >= compresspolicy.DefaultColumnarBalancedLargeBlockBytes
	balProfile, _ := compresspolicy.ResolveBalanceObjective(intent, compresspolicy.SectionRoleFullDictionary)
	liftOverMinLZCapReadAmp := false
	var obsBuf [8]compresspolicy.CandidateObservation
	obsList := obsBuf[:0]
	var mapBuf [8]int
	idxMap := mapBuf[:0]
	for _, ci := range indices {
		c := cands[ci]
		if c.storedLen <= 0 {
			continue
		}
		codecIdx, _ := dictCodecBaseID(c.codec, c.zstdLevel)
		id := ids[c.rep][codecIdx]
		if c.rep == dictRepDense && c.codec == CompressionNone && c.storedLen >= denseRawLen {
			id = compresspolicy.CandidateID{Codec: valuelog.BlockCodecNone}
		}
		obs := compresspolicy.CandidateObservation{
			ID:                 id,
			RawBytes:           int64(denseRawLen),
			StoredPayloadBytes: int64(c.storedLen),
			SampleCount:        1,
		}
		if isLargeDict && c.codec == CompressionZSTD {
			candRawLen := c.rawLen
			if candRawLen <= 0 {
				candRawLen = denseRawLen
			}
			if allowOverMinLZCapDictZSTDReadAmp(candRawLen, intent, balProfile, lim) {
				liftOverMinLZCapReadAmp = true
			}
			obs.ReadAmpFactor = compresspolicy.DefaultLargeDictReadAmpFactor
		}
		obsList = append(obsList, obs)
		idxMap = append(idxMap, ci)
	}
	if len(obsList) == 0 {
		return -1, false
	}
	if liftOverMinLZCapReadAmp && lim.MaxReadAmpFactor < compresspolicy.DefaultMaxColdReadAmpFactor {
		lim.MaxReadAmpFactor = compresspolicy.DefaultMaxColdReadAmpFactor
	}
	res, _, err := competeColumnarWithProfile(intent, compresspolicy.SectionRoleFullDictionary, denseRawLen, dataClass, lim, obsList)
	if err != nil || res.WinnerIndex < 0 {
		return -1, false
	}
	for i, obs := range obsList {
		if obs.ID == res.Winner {
			return idxMap[i], true
		}
	}
	return -1, false
}

func dictFallbackCandidateIndex(cands []dictCandidateSpec, valid []int) int {
	for _, i := range valid {
		if cands[i].rep == dictRepDense && cands[i].codec == CompressionNone {
			return i
		}
	}
	for _, i := range valid {
		if cands[i].codec == CompressionNone {
			return i
		}
	}
	for _, i := range valid {
		if cands[i].rep == dictRepDense {
			return i
		}
	}
	return valid[0]
}

// selectDictionaryCandidate picks the winning dictionary representation among
// {Dense, FrontCoded, FSST} x {None, MinLZ, ZSTD}. Explicit caller overrides
// (!useAuto, GoalOff, ZSTDExtraSavingsRatio > 0) are honored directly; all
// other AutoCodec decisions route through CompeteCandidatesWithProfile under
// SectionRoleFullDictionary using deterministic priors and modeled unpack cost.
func selectDictionaryCandidate(
	denseRawLen int,
	cands []dictCandidateSpec,
	useAuto bool,
	autoOpts AutoCodecOptions,
) int {
	if len(cands) == 0 {
		return 0
	}
	var validBuf [8]int
	valid := validBuf[:0]
	for i, c := range cands {
		if c.storedLen > 0 {
			valid = append(valid, i)
		}
	}
	if len(valid) == 0 {
		return 0
	}
	if len(valid) == 1 {
		return valid[0]
	}

	// Explicit non-auto compression (!useAuto) or GoalOff: honor explicit
	// savings bar directly without invoking AutoCodec objective weights.
	intent, _, _, err := resolveAutoCodecBalanceObjective(autoOpts, compresspolicy.ColumnarBlockDictionary)
	if err != nil {
		intent = compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierGen1ColumnL1}
	}
	norm, nErr := normalizeAutoCodecOptionsForBlockClass(autoOpts, denseRawLen, compresspolicy.ColumnarBlockDictionary)
	if !useAuto || (nErr == nil && !norm.spec.Enabled) {
		best := valid[0]
		for _, i := range valid[1:] {
			if autoCodecMeetsSavings(cands[i].storedLen, cands[best].storedLen, dictionaryFrontCodedExplicitMinCompressedSavingsRatio) {
				best = i
			}
		}
		return best
	}

	lim := compresspolicy.CompetitionLimits{
		MinCompressibilitySave: 0,
	}
	// Explicit caller ZSTDExtraSavingsRatio override: honor the requested
	// ZSTD-over-non-ZSTD savings margin directly across representations.
	if autoOpts.ZSTDExtraSavingsRatio > 0 && nErr == nil {
		lim.MaxReadAmpFactor = compresspolicy.DefaultMaxColdReadAmpFactor
		var nonZBuf [8]int
		var zBuf [8]int
		nonZ := nonZBuf[:0]
		zOnly := zBuf[:0]
		for _, i := range valid {
			if cands[i].codec == CompressionZSTD {
				zOnly = append(zOnly, i)
			} else {
				nonZ = append(nonZ, i)
			}
		}
		if len(nonZ) > 0 && len(zOnly) > 0 {
			bestNonZ, okNonZ := competeDictCandidateSubset(denseRawLen, cands, nonZ, intent, lim)
			bestZ, okZ := competeDictCandidateSubset(denseRawLen, cands, zOnly, intent, lim)
			if okNonZ && okZ {
				nonZRatio := float64(cands[bestNonZ].storedLen) / float64(denseRawLen)
				zRatio := float64(cands[bestZ].storedLen) / float64(denseRawLen)
				if cands[bestZ].storedLen < cands[bestNonZ].storedLen &&
					!compresspolicy.ShouldPreferMinLZOverZSTD(norm.spec.ZSTDMinExtraSave, nonZRatio, zRatio) {
					return bestZ
				}
				return bestNonZ
			}
			if okNonZ {
				return bestNonZ
			}
			if okZ {
				return bestZ
			}
			return dictFallbackCandidateIndex(cands, valid)
		}
	}

	if win, ok := competeDictCandidateSubset(denseRawLen, cands, valid, intent, lim); ok {
		return win
	}
	return dictFallbackCandidateIndex(cands, valid)
}

func shouldUseFrontCodedDictionaryBlock(
	denseRawLen int,
	denseStoredLen int,
	denseCodec Compression,
	frontStoredLen int,
	frontCodec Compression,
	useAuto bool,
	autoOpts AutoCodecOptions,
) bool {
	if denseStoredLen <= 0 || frontStoredLen <= 0 {
		return false
	}
	denseLevel := compresspolicy.ZSTDLevelHint(0)
	if denseCodec == CompressionZSTD {
		denseLevel = compresspolicy.ZSTDLevelDefault
	}
	frontLevel := compresspolicy.ZSTDLevelHint(0)
	if frontCodec == CompressionZSTD {
		frontLevel = compresspolicy.ZSTDLevelDefault
	}
	if useAuto {
		if norm, err := normalizeAutoCodecOptionsForBlockClass(autoOpts, denseRawLen, compresspolicy.ColumnarBlockDictionary); err == nil {
			if denseCodec == CompressionZSTD {
				denseLevel = norm.spec.ZSTDLevel
			}
			if frontCodec == CompressionZSTD {
				frontLevel = norm.spec.ZSTDLevel
			}
		}
	}
	cands := [2]dictCandidateSpec{
		{rep: dictRepDense, codec: denseCodec, zstdLevel: denseLevel, storedLen: denseStoredLen},
		{rep: dictRepFrontCoded, codec: frontCodec, zstdLevel: frontLevel, storedLen: frontStoredLen},
	}
	return selectDictionaryCandidate(denseRawLen, cands[:], useAuto, autoOpts) == 1
}

type indexedDictColScratch struct {
	rawScratch      []byte
	frontScratch    []byte
	fsstScratch     []byte
	encScratch      []byte
	frontEncScratch []byte
	fsstEncScratch  []byte
}

const indexedDictColScratchPoolMax = 16

var indexedDictColScratchPool struct {
	mu   sync.Mutex
	free []*indexedDictColScratch
}

func acquireIndexedDictColScratch() *indexedDictColScratch {
	indexedDictColScratchPool.mu.Lock()
	if n := len(indexedDictColScratchPool.free); n > 0 {
		s := indexedDictColScratchPool.free[n-1]
		indexedDictColScratchPool.free[n-1] = nil
		indexedDictColScratchPool.free = indexedDictColScratchPool.free[:n-1]
		indexedDictColScratchPool.mu.Unlock()
		return s
	}
	indexedDictColScratchPool.mu.Unlock()
	return &indexedDictColScratch{}
}

func trimPooledDictScratchSlice(buf []byte) []byte {
	if cap(buf) > autoCodecMaxPooledScratchBytes {
		return nil
	}
	return buf[:0]
}

func releaseIndexedDictColScratch(s *indexedDictColScratch) {
	if s == nil {
		return
	}
	s.rawScratch = trimPooledDictScratchSlice(s.rawScratch)
	s.frontScratch = trimPooledDictScratchSlice(s.frontScratch)
	s.fsstScratch = trimPooledDictScratchSlice(s.fsstScratch)
	s.encScratch = trimPooledDictScratchSlice(s.encScratch)
	s.frontEncScratch = trimPooledDictScratchSlice(s.frontEncScratch)
	s.fsstEncScratch = trimPooledDictScratchSlice(s.fsstEncScratch)

	indexedDictColScratchPool.mu.Lock()
	if len(indexedDictColScratchPool.free) < indexedDictColScratchPoolMax {
		indexedDictColScratchPool.free = append(indexedDictColScratchPool.free, s)
	}
	indexedDictColScratchPool.mu.Unlock()
}

type encodedIndexedDictResult struct {
	entryCount uint32
	flags      uint16
	codec      Compression
	rawLen     uint64
	payload    []byte
}

func (b *columnPartImageBuilder) encodeOneIndexedDictionaryColumn(
	sectionName string,
	col preparedDictionaryColumn,
	compression Compression,
	useAuto bool,
	copyPayload bool,
	scratch *indexedDictColScratch,
) (encodedIndexedDictResult, error) {
	var (
		flags         uint16
		entryCount    int
		denseRawSize  int
		totalStrBytes uint64
	)
	if col.entries == nil {
		flags = dictionaryIndexedFlagDense
		entryCount = len(col.denseValues)
		for _, value := range col.denseValues {
			denseRawSize += 4 + len(value)
			totalStrBytes += uint64(len(value))
		}
	} else {
		entryCount = len(col.entries)
		for _, entry := range col.entries {
			denseRawSize += 8 + 4 + len(entry.Value)
		}
	}
	if uint64(entryCount) > uint64(^uint32(0)) {
		return encodedIndexedDictResult{}, fmt.Errorf("typedcolumn: dictionary %s entry count=%d exceeds uint32", col.name, entryCount)
	}
	storedCodec := CompressionNone
	storedRawLen := uint64(denseRawSize)
	var outPayload []byte
	if denseRawSize > 0 {
		blockSection := ColumnPartImageSection{
			Kind:     ColumnPartImageSectionDictionaries,
			Category: ColumnPartImageCategoryDictionaries,
			Name:     sectionName,
			Column:   col.name,
		}
		hasFrontCandidate := false
		if col.entries == nil && entryCount >= dictionaryFrontCodedMinEntries && totalStrBytes <= uint64(maxDictionaryDecodedBytes) {
			maxFrontSize := denseRawSize * 7 / 8
			if maxFrontSize > dictionaryFrontCodedHeaderBytes {
				if cap(scratch.frontScratch) < maxFrontSize {
					scratch.frontScratch = make([]byte, 0, maxFrontSize)
				}
				var ok bool
				scratch.frontScratch, ok = encodeFrontCodedDictionaryBlock(scratch.frontScratch, col.denseValues, totalStrBytes, maxFrontSize)
				if ok && len(scratch.frontScratch) < maxFrontSize && totalStrBytes <= frontCodedDictExpandedBound(uint64(len(scratch.frontScratch)), uint64(maxDictionaryDecodedBytes)) {
					hasFrontCandidate = true
				}
			}
		}
		hasFSSTCandidate := false
		if b.opts.AllowFSSTDictionaries &&
			b.opts.SectionAutoCodecOptions.Tier != compresspolicy.TierGen0ColumnL0 &&
			b.opts.SectionAutoCodecOptions.Goal != compresspolicy.GoalWriteSpeed &&
			b.opts.SectionAutoCodecOptions.BalanceProfile != compresspolicy.BalanceFastestPreferSpeed &&
			col.entries == nil && entryCount >= dictionaryFSSTMinEntries && totalStrBytes <= uint64(maxDictionaryDecodedBytes) {
			maxFSSTSize := denseRawSize * 7 / 8
			if maxFSSTSize > dictionaryFSSTHeaderBytes {
				if cap(scratch.fsstScratch) < maxFSSTSize {
					scratch.fsstScratch = make([]byte, 0, maxFSSTSize)
				}
				var ok bool
				scratch.fsstScratch, ok = encodeFSSTDictionaryBlock(scratch.fsstScratch, col.denseValues, totalStrBytes, maxFSSTSize)
				if ok && len(scratch.fsstScratch) < maxFSSTSize && totalStrBytes <= FSSTDictExpandedBound(uint64(len(scratch.fsstScratch)), uint64(maxDictionaryDecodedBytes)) {
					hasFSSTCandidate = true
				}
			}
		}

		// Uncompressed fast path: front-coding already passed < 7/8 raw
		// dense size, so emit it directly without building dense bytes.
		if hasFrontCandidate &&
			!hasFSSTCandidate &&
			!canCompressImageSectionWithAuto(blockSection, denseRawSize, compression, useAuto) &&
			!canCompressImageSectionWithAuto(blockSection, len(scratch.frontScratch), compression, useAuto) {
			flags = dictionaryIndexedFlagFrontCoded
			storedCodec = CompressionNone
			storedRawLen = uint64(len(scratch.frontScratch))
			outPayload = scratch.frontScratch
		} else {
			if cap(scratch.rawScratch) < denseRawSize {
				scratch.rawScratch = make([]byte, 0, denseRawSize)
			} else {
				scratch.rawScratch = scratch.rawScratch[:0]
			}
			rawEnc := columnPartImageEncoder{buf: scratch.rawScratch}
			if col.entries == nil {
				for _, value := range col.denseValues {
					rawEnc.str(value)
				}
			} else {
				for _, entry := range col.entries {
					rawEnc.i64(entry.Code)
					rawEnc.str(entry.Value)
				}
			}
			rawBlock := rawEnc.bytes()
			scratch.rawScratch = rawBlock

			denseSelected, nextEncScratch, denseZSTDLevel, err := b.selectSectionPayloadLevelIntoWithLogicalSize(scratch.encScratch[:0], blockSection, rawBlock, denseRawSize, compression, useAuto)
			if err != nil {
				return encodedIndexedDictResult{}, err
			}
			if cap(nextEncScratch) <= autoCodecMaxPooledScratchBytes {
				scratch.encScratch = nextEncScratch
			}

			var repCandBuf [3]dictCandidateSpec
			var repSelBuf [3]columnPartImageSectionData
			var repRawLenBuf [3]uint64
			var repFlagsBuf [3]uint16
			repCands := repCandBuf[:0]
			repSels := repSelBuf[:0]
			repRawLens := repRawLenBuf[:0]
			repFlags := repFlagsBuf[:0]
			repCands = append(repCands, dictCandidateSpec{
				rep:       dictRepDense,
				codec:     denseSelected.section.Compression,
				zstdLevel: effectiveDictZSTDLevel(useAuto, denseSelected.section.Compression, denseZSTDLevel, denseRawSize, b.opts),
				storedLen: len(denseSelected.data),
				rawLen:    denseRawSize,
			})
			repSels = append(repSels, denseSelected)
			repRawLens = append(repRawLens, uint64(denseRawSize))
			repFlags = append(repFlags, flags)
			if hasFrontCandidate {
				frontSelected, nextFrontEncScratch, frontZSTDLevel, err := b.selectSectionPayloadLevelIntoWithLogicalSize(scratch.frontEncScratch[:0], blockSection, scratch.frontScratch, denseRawSize, compression, useAuto)
				if err != nil {
					return encodedIndexedDictResult{}, err
				}
				if cap(nextFrontEncScratch) <= autoCodecMaxPooledScratchBytes {
					scratch.frontEncScratch = nextFrontEncScratch
				}
				repCands = append(repCands, dictCandidateSpec{
					rep:       dictRepFrontCoded,
					codec:     frontSelected.section.Compression,
					zstdLevel: effectiveDictZSTDLevel(useAuto, frontSelected.section.Compression, frontZSTDLevel, denseRawSize, b.opts),
					storedLen: len(frontSelected.data),
					rawLen:    len(scratch.frontScratch),
				})
				repSels = append(repSels, frontSelected)
				repRawLens = append(repRawLens, uint64(len(scratch.frontScratch)))
				repFlags = append(repFlags, dictionaryIndexedFlagFrontCoded)
			}
			if hasFSSTCandidate {
				fsstSelected, nextFSSTEncScratch, fsstZSTDLevel, err := b.selectSectionPayloadLevelIntoWithLogicalSize(scratch.fsstEncScratch[:0], blockSection, scratch.fsstScratch, denseRawSize, compression, useAuto)
				if err != nil {
					return encodedIndexedDictResult{}, err
				}
				if cap(nextFSSTEncScratch) <= autoCodecMaxPooledScratchBytes {
					scratch.fsstEncScratch = nextFSSTEncScratch
				}
				repCands = append(repCands, dictCandidateSpec{
					rep:       dictRepFSST,
					codec:     fsstSelected.section.Compression,
					zstdLevel: effectiveDictZSTDLevel(useAuto, fsstSelected.section.Compression, fsstZSTDLevel, denseRawSize, b.opts),
					storedLen: len(fsstSelected.data),
					rawLen:    len(scratch.fsstScratch),
				})
				repSels = append(repSels, fsstSelected)
				repRawLens = append(repRawLens, uint64(len(scratch.fsstScratch)))
				repFlags = append(repFlags, dictionaryIndexedFlagFSST)
			}
			winIdx := selectDictionaryCandidate(denseRawSize, repCands, useAuto, b.opts.SectionAutoCodecOptions)
			flags = repFlags[winIdx]
			storedRawLen = repRawLens[winIdx]
			chosen := repSels[winIdx]
			storedCodec = chosen.section.Compression
			outPayload = chosen.data
		}
	}
	if copyPayload && len(outPayload) > 0 {
		owned := make([]byte, len(outPayload))
		copy(owned, outPayload)
		outPayload = owned
	}
	if cap(scratch.rawScratch) > autoCodecMaxPooledScratchBytes {
		scratch.rawScratch = nil
	}
	if cap(scratch.frontScratch) > autoCodecMaxPooledScratchBytes {
		scratch.frontScratch = nil
	}
	if cap(scratch.fsstScratch) > autoCodecMaxPooledScratchBytes {
		scratch.fsstScratch = nil
	}
	return encodedIndexedDictResult{
		entryCount: uint32(entryCount),
		flags:      flags,
		codec:      storedCodec,
		rawLen:     storedRawLen,
		payload:    outPayload,
	}, nil
}

func (b *columnPartImageBuilder) encodePreparedDictionaryIndexed(section ColumnPartImageSection, prepared preparedDictionarySection, compression Compression, useAuto bool) (columnPartImageSectionData, error) {
	numCols := len(prepared.columns)
	blocks := make([]encodedIndexedDictionaryColumn, numCols)
	indexBytes := dictionaryIndexedHeaderBytes
	for _, col := range prepared.columns {
		indexBytes += dictionaryIndexedMinEntryBytes + len(col.name)
	}
	payloadCapHint := min(prepared.compactSize, prepared.rawSize) / 16
	if payloadCapHint > 64<<10 {
		payloadCapHint = 64 << 10
	}
	payloadBuf := make([]byte, 0, payloadCapHint)

	workers := b.opts.EncodeWorkers
	if workers > runtime.GOMAXPROCS(0) {
		workers = runtime.GOMAXPROCS(0)
	}
	// Cap intra-part dictionary encoding concurrency at 4 so tail buckets with
	// scaled-up BuildWorkers do not allocate 8-10 simultaneous FSST+ZSTD scratch
	// sets on wide string schemas.
	if workers > 4 {
		workers = 4
	}
	if workers > numCols {
		workers = numCols
	}
	if b.opts.BuildCodec == nil && workers > 1 && numCols > 1 {
		// Dispatch largest dictionaries first so heavy columns (e.g. URL/Title
		// with FSST + ZSTD) do not become tail stragglers; assemble payloadBuf
		// in deterministic column order 0..numCols-1.
		order := make([]int, numCols)
		sizes := make([]int, numCols)
		for i, col := range prepared.columns {
			order[i] = i
			if col.entries == nil {
				sizes[i] = len(col.denseValues)
			} else {
				sizes[i] = len(col.entries)
			}
		}
		sort.Slice(order, func(a, c int) bool {
			if sizes[order[a]] != sizes[order[c]] {
				return sizes[order[a]] > sizes[order[c]]
			}
			return order[a] < order[c]
		})
		results := make([]encodedIndexedDictResult, numCols)
		errs := make([]error, numCols)
		colCh := make(chan int, numCols)
		for _, idx := range order {
			colCh <- idx
		}
		close(colCh)
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func() {
				defer wg.Done()
				scratch := acquireIndexedDictColScratch()
				defer releaseIndexedDictColScratch(scratch)
				for idx := range colCh {
					results[idx], errs[idx] = b.encodeOneIndexedDictionaryColumn(section.Name, prepared.columns[idx], compression, useAuto, true, scratch)
				}
			}()
		}
		wg.Wait()
		totalPayload := 0
		for i := 0; i < numCols; i++ {
			if errs[i] != nil {
				return columnPartImageSectionData{}, errs[i]
			}
			totalPayload += len(results[i].payload)
		}
		if cap(payloadBuf) < totalPayload {
			payloadBuf = make([]byte, 0, totalPayload)
		}
		for i, col := range prepared.columns {
			res := results[i]
			payloadOffset := len(payloadBuf)
			payloadBuf = append(payloadBuf, res.payload...)
			blocks[i] = encodedIndexedDictionaryColumn{
				name:          col.name,
				entryCount:    res.entryCount,
				flags:         res.flags,
				codec:         res.codec,
				rawLen:        res.rawLen,
				payloadOffset: payloadOffset,
				payloadLen:    len(res.payload),
			}
		}
	} else {
		scratch := acquireIndexedDictColScratch()
		defer releaseIndexedDictColScratch(scratch)
		for i, col := range prepared.columns {
			res, err := b.encodeOneIndexedDictionaryColumn(section.Name, col, compression, useAuto, false, scratch)
			if err != nil {
				return columnPartImageSectionData{}, err
			}
			payloadOffset := len(payloadBuf)
			payloadBuf = append(payloadBuf, res.payload...)
			blocks[i] = encodedIndexedDictionaryColumn{
				name:          col.name,
				entryCount:    res.entryCount,
				flags:         res.flags,
				codec:         res.codec,
				rawLen:        res.rawLen,
				payloadOffset: payloadOffset,
				payloadLen:    len(res.payload),
			}
		}
	}

	totalBytes := indexBytes + len(payloadBuf)
	enc := columnPartImageEncoder{buf: make([]byte, 0, max(totalBytes, b.encoderCapacity))}
	enc.u32(dictionaryDenseMagic)
	enc.u16(dictionaryIndexedVersion)
	enc.u16(0)
	enc.u32(uint32(len(blocks)))
	for _, block := range blocks {
		enc.str(block.name)
		enc.u32(block.entryCount)
		enc.u16(block.flags)
		enc.u16(uint16(block.codec))
		enc.u64(uint64(indexBytes + block.payloadOffset))
		enc.u64(uint64(block.payloadLen))
		enc.u64(block.rawLen)
	}
	enc.buf = append(enc.buf, payloadBuf...)
	data := enc.bytes()
	section.Encoding = EncodingDictionaryDense
	section.Compression = CompressionNone
	section.Length = len(data)
	section.RawBytes = len(data)
	return columnPartImageSectionData{section: section, data: data}, nil
}

func encodeDictionarySectionPayloads(dictionaries map[string]map[string]int64) ([]byte, []byte, bool) {
	return encodeDictionarySectionPayloadsWithCapacity(dictionaries, 0)
}

func encodeDictionarySectionPayloadsWithCapacity(dictionaries map[string]map[string]int64, capacity int) ([]byte, []byte, bool) {
	prepared := prepareDictionarySectionColumns(dictionaries)
	rawBytes := encodePreparedDictionaryRaw(prepared, capacity)
	compactBytes := encodePreparedDictionaryCompact(prepared, capacity)
	return rawBytes, compactBytes, prepared.compactOK
}

func (b *columnPartImageBuilder) addColumnDataSections() error {
	for _, columnDescriptor := range b.part.Descriptor.Columns {
		column, ok := b.part.Columns[columnDescriptor.Name]
		if !ok {
			return fmt.Errorf("typedcolumn: missing column %s", columnDescriptor.Name)
		}
		if column.Definition.Encoding == EncodingRawUint32OffsetsList {
			if err := b.addUint32OffsetsListColumnSections(columnDescriptor, column); err != nil {
				return err
			}
			continue
		}
		if column.Definition.Encoding == EncodingRawBytesOffsets {
			if err := b.addBytesColumnSections(columnDescriptor, column); err != nil {
				return err
			}
			continue
		}
		totalPayloadBytes := 0
		payloadChunks := make([][]byte, 0, len(column.Blocks))
		for i, block := range column.Blocks {
			if len(block.Granule.Payload) != block.Descriptor.StoredBytes {
				return fmt.Errorf("typedcolumn: column %s block %d payload bytes=%d descriptor stored bytes=%d", columnDescriptor.Name, i, len(block.Granule.Payload), block.Descriptor.StoredBytes)
			}
			totalPayloadBytes += block.Descriptor.StoredBytes
			payloadChunks = append(payloadChunks, block.Granule.Payload)
		}
		b.appendChunkedSection(ColumnPartImageSection{
			Kind:        ColumnPartImageSectionColumnData,
			Category:    ColumnPartImageCategoryDeclaredColumns,
			Column:      columnDescriptor.Name,
			Rows:        b.part.Descriptor.RowCount,
			Granules:    len(b.part.Descriptor.Granules),
			Blocks:      len(column.Blocks),
			Encoding:    column.Definition.Encoding,
			Compression: column.Definition.Compression,
		}, payloadChunks, totalPayloadBytes)
	}
	return nil
}

func (b *columnPartImageBuilder) addUint32OffsetsListColumnSections(columnDescriptor ColumnPartColumnDescriptor, column ColumnPartColumn) error {
	globalOffsets := resizeFixedWidthValues([]uint64(nil), b.part.Descriptor.RowCount+1)
	globalValuesCapacity := 0
	for i, block := range column.Blocks {
		if len(block.Granule.Payload) != block.Descriptor.StoredBytes {
			return fmt.Errorf("typedcolumn: column %s block %d payload bytes=%d descriptor stored bytes=%d", columnDescriptor.Name, i, len(block.Granule.Payload), block.Descriptor.StoredBytes)
		}
		_, valuesBytes, err := RawUint32OffsetsListBlockPayloadBytes(block.Descriptor.RowCount, len(block.Granule.Payload))
		if err != nil {
			return fmt.Errorf("typedcolumn: column %s block %d offsets-list payload bytes: %w", columnDescriptor.Name, i, err)
		}
		globalValuesCapacity, err = checkedAddInt(globalValuesCapacity, valuesBytes/4, "offsets-list global values")
		if err != nil {
			return fmt.Errorf("typedcolumn: column %s offsets-list values: %w", columnDescriptor.Name, err)
		}
	}
	globalValues := make([]uint32, 0, globalValuesCapacity)
	expectedFirstRow := 0
	var reader GranuleReader
	var offsetsScratch []uint64
	var valuesScratch []uint32
	for i, block := range column.Blocks {
		if block.Descriptor.FirstRow != expectedFirstRow {
			return fmt.Errorf("typedcolumn: column %s block %d first_row=%d want %d", columnDescriptor.Name, i, block.Descriptor.FirstRow, expectedFirstRow)
		}
		decoded, err := reader.DecodeUint32OffsetsListInto(offsetsScratch[:0], valuesScratch[:0], block.Granule)
		if err != nil {
			return fmt.Errorf("typedcolumn: column %s block %d offsets-list payload: %w", columnDescriptor.Name, i, err)
		}
		if decoded.Rows != block.Descriptor.RowCount || len(decoded.Offsets) != block.Descriptor.RowCount+1 {
			return fmt.Errorf("typedcolumn: column %s block %d offsets-list rows=%d offsets=%d want rows=%d", columnDescriptor.Name, i, decoded.Rows, len(decoded.Offsets), block.Descriptor.RowCount)
		}
		base := uint64(len(globalValues))
		if base > maxHostIntUint64() || uint64(len(decoded.Values)) > maxHostIntUint64()-base {
			return fmt.Errorf("typedcolumn: column %s offsets-list values exceed host int", columnDescriptor.Name)
		}
		first := block.Descriptor.FirstRow
		for row := 0; row <= decoded.Rows; row++ {
			globalOffsets[first+row] = base + decoded.Offsets[row]
		}
		globalValues = append(globalValues, decoded.Values...)
		offsetsScratch = decoded.Offsets
		valuesScratch = decoded.Values
		expectedFirstRow += block.Descriptor.RowCount
	}
	if expectedFirstRow != b.part.Descriptor.RowCount {
		return fmt.Errorf("typedcolumn: column %s offsets-list covers %d rows, want %d", columnDescriptor.Name, expectedFirstRow, b.part.Descriptor.RowCount)
	}
	if err := ValidateRawUint32OffsetsListShape(b.part.Descriptor.RowCount, globalOffsets, uint64(len(globalValues))); err != nil {
		return fmt.Errorf("typedcolumn: column %s offsets-list global shape: %w", columnDescriptor.Name, err)
	}
	offsetsData, err := EncodeRawUint32OffsetsListOffsets(nil, globalOffsets)
	if err != nil {
		return err
	}
	valuesData, err := EncodeRawUint32OffsetsListValues(nil, globalValues)
	if err != nil {
		return err
	}
	offsetsSection, valuesSection, err := NewRawUint32OffsetsListImageSections(columnDescriptor.Name, b.part.Descriptor.RowCount, len(offsetsData), len(valuesData))
	if err != nil {
		return err
	}
	offsetsSection.Granules = len(b.part.Descriptor.Granules)
	offsetsSection.Blocks = len(column.Blocks)
	valuesSection.Granules = len(b.part.Descriptor.Granules)
	valuesSection.Blocks = len(column.Blocks)
	b.appendSection(offsetsSection, offsetsData)
	b.appendSection(valuesSection, valuesData)
	return nil
}

func (b *columnPartImageBuilder) addBytesColumnSections(columnDescriptor ColumnPartColumnDescriptor, column ColumnPartColumn) error {
	globalOffsets := resizeFixedWidthValues([]uint64(nil), b.part.Descriptor.RowCount+1)
	globalValues := make([]byte, 0)
	expectedFirstRow := 0
	var reader GranuleReader
	var offsetsScratch []uint64
	var valuesScratch []byte
	for i, block := range column.Blocks {
		if len(block.Granule.Payload) != block.Descriptor.StoredBytes {
			return fmt.Errorf("typedcolumn: column %s block %d payload bytes=%d descriptor stored bytes=%d", columnDescriptor.Name, i, len(block.Granule.Payload), block.Descriptor.StoredBytes)
		}
		if block.Descriptor.FirstRow != expectedFirstRow {
			return fmt.Errorf("typedcolumn: column %s block %d first_row=%d want %d", columnDescriptor.Name, i, block.Descriptor.FirstRow, expectedFirstRow)
		}
		decoded, err := reader.DecodeBytesInto(offsetsScratch[:0], valuesScratch[:0], block.Granule)
		if err != nil {
			return fmt.Errorf("typedcolumn: column %s block %d bytes payload: %w", columnDescriptor.Name, i, err)
		}
		if decoded.Rows != block.Descriptor.RowCount || len(decoded.Offsets) != block.Descriptor.RowCount+1 {
			return fmt.Errorf("typedcolumn: column %s block %d bytes rows=%d offsets=%d want rows=%d", columnDescriptor.Name, i, decoded.Rows, len(decoded.Offsets), block.Descriptor.RowCount)
		}
		base := uint64(len(globalValues))
		if base > maxHostIntUint64() || uint64(len(decoded.Values)) > maxHostIntUint64()-base {
			return fmt.Errorf("typedcolumn: column %s bytes values exceed host int", columnDescriptor.Name)
		}
		first := block.Descriptor.FirstRow
		for row := 0; row <= decoded.Rows; row++ {
			globalOffsets[first+row] = base + decoded.Offsets[row]
		}
		globalValues = append(globalValues, decoded.Values...)
		offsetsScratch = decoded.Offsets
		valuesScratch = decoded.Values
		expectedFirstRow += block.Descriptor.RowCount
	}
	if expectedFirstRow != b.part.Descriptor.RowCount {
		return fmt.Errorf("typedcolumn: column %s bytes covers %d rows, want %d", columnDescriptor.Name, expectedFirstRow, b.part.Descriptor.RowCount)
	}
	if err := ValidateRawBytesOffsetsShape(b.part.Descriptor.RowCount, globalOffsets, uint64(len(globalValues))); err != nil {
		return fmt.Errorf("typedcolumn: column %s bytes global shape: %w", columnDescriptor.Name, err)
	}
	offsetsData, err := EncodeRawBytesOffsetsOffsets(nil, globalOffsets)
	if err != nil {
		return err
	}
	valuesData, err := EncodeRawBytesOffsetsValues(nil, globalValues)
	if err != nil {
		return err
	}
	offsetsSection, valuesSection, err := NewRawBytesOffsetsImageSections(columnDescriptor.Name, b.part.Descriptor.RowCount, len(offsetsData), len(valuesData))
	if err != nil {
		return err
	}
	offsetsSection.Granules = len(b.part.Descriptor.Granules)
	offsetsSection.Blocks = len(column.Blocks)
	valuesSection.Granules = len(b.part.Descriptor.Granules)
	valuesSection.Blocks = len(column.Blocks)
	b.appendSection(offsetsSection, offsetsData)
	b.appendSection(valuesSection, valuesData)
	return nil
}

func (b *columnPartImageBuilder) addLayoutContractSection() error {
	data, err := encodeColumnPartLayoutContractWithCapacity(b.part, b.opts, b.sections, 0, b.encoderCapacity)
	if err != nil {
		return err
	}
	section := ColumnPartImageSection{
		Kind:     ColumnPartImageSectionLayoutContract,
		Category: ColumnPartImageCategoryLayoutContract,
		Name:     "writer_layout_contract",
		Rows:     b.part.Descriptor.RowCount,
		Granules: len(b.part.Descriptor.Granules),
		Blocks:   countColumnBlocks(b.part.Descriptor),
	}
	entry, err := b.selectSectionPayload(section, data, b.sectionCompression(section.Kind), b.sectionUsesAutoCodec(section.Kind))
	if err != nil {
		return err
	}
	insert := len(b.sections)
	for i, existing := range b.sections {
		if existing.section.Kind == ColumnPartImageSectionDictLengths || existing.section.Kind == ColumnPartImageSectionDictionaries || existing.section.Kind == ColumnPartImageSectionColumnData {
			insert = i
			break
		}
	}
	b.sections = append(b.sections, columnPartImageSectionData{})
	copy(b.sections[insert+1:], b.sections[insert:])
	b.sections[insert] = entry
	return nil
}

func (b *columnPartImageBuilder) refreshLayoutContractSection(sections []ColumnPartImageSection, manifestBytes int, layoutReserved int, forceUncompressed bool) (int, bool, error) {
	idx := -1
	for i := range b.sections {
		if b.sections[i].section.Kind == ColumnPartImageSectionLayoutContract {
			idx = i
			break
		}
	}
	if idx < 0 {
		return layoutReserved, false, fmt.Errorf("typedcolumn: missing layout contract section")
	}
	data, err := encodeColumnPartLayoutContractWithCapacity(b.part, b.opts, b.sections, manifestBytes, b.encoderCapacity)
	if err != nil {
		return layoutReserved, false, err
	}
	prevOffset := b.sections[idx].section.Offset
	prevSlot := b.sections[idx].payloadLen()
	if layoutReserved > prevSlot {
		prevSlot = layoutReserved
	}
	section := ColumnPartImageSection{
		Kind:     ColumnPartImageSectionLayoutContract,
		Category: ColumnPartImageCategoryLayoutContract,
		Name:     "writer_layout_contract",
		Rows:     b.part.Descriptor.RowCount,
		Granules: len(b.part.Descriptor.Granules),
		Blocks:   countColumnBlocks(b.part.Descriptor),
	}
	var updated columnPartImageSectionData
	if forceUncompressed {
		section.Length = len(data)
		section.RawBytes = len(data)
		updated = columnPartImageSectionData{section: section, data: data}
	} else {
		updated, err = b.selectSectionPayload(section, data, b.sectionCompression(section.Kind), b.sectionUsesAutoCodec(section.Kind))
		if err != nil {
			return layoutReserved, false, err
		}
	}
	updated.section.Offset = prevOffset
	newLen := updated.payloadLen()
	b.sections[idx] = updated
	sections[idx] = updated.section
	// When the refreshed layout contract fits within the already-laid-out slot
	// (prevSlot), every downstream section offset remains valid and exact.
	if newLen <= prevSlot {
		return prevSlot, false, nil
	}
	// Reserve small monotonic headroom above newLen so the next pass stabilizes
	// in one iteration without oscillating on +-8-byte compressed-size jitter.
	nextReserved := alignColumnPartImageOffsetTo(newLen+64, b.sectionAlignment)
	return nextReserved, true, nil
}

func (b *columnPartImageBuilder) appendSection(section ColumnPartImageSection, data []byte) {
	section.Length = len(data)
	if section.RawBytes == 0 && (section.Compression == CompressionNone || section.Kind != ColumnPartImageSectionColumnData) {
		section.RawBytes = len(data)
	}
	b.sections = append(b.sections, columnPartImageSectionData{
		section: section,
		data:    data,
	})
}

func (b *columnPartImageBuilder) appendChunkedSection(section ColumnPartImageSection, chunks [][]byte, payloadBytes int) {
	section.Length = payloadBytes
	if section.RawBytes == 0 && (section.Compression == CompressionNone || section.Kind != ColumnPartImageSectionColumnData) {
		section.RawBytes = payloadBytes
	}
	b.sections = append(b.sections, columnPartImageSectionData{
		section: section,
		chunks:  chunks,
	})
}

func (b *columnPartImageBuilder) appendSectionWithOptionalCompression(section ColumnPartImageSection, data []byte, compression Compression) error {
	selected, err := b.selectSectionPayload(section, data, compression, b.sectionUsesAutoCodec(section.Kind))
	if err != nil {
		return err
	}
	b.sections = append(b.sections, selected)
	return nil
}

func (b *columnPartImageBuilder) sectionUsesAutoCodec(kind ColumnPartImageSectionKind) bool {
	if !b.opts.SectionAutoCodec {
		return false
	}
	switch kind {
	case ColumnPartImageSectionDescriptor,
		ColumnPartImageSectionSortKeyMarks,
		ColumnPartImageSectionColumnStats,
		ColumnPartImageSectionLayoutContract:
		return true
	case ColumnPartImageSectionRowLocators:
		return !b.opts.RowLocatorSectionCompressionSet
	case ColumnPartImageSectionDictionaries:
		return !b.opts.DictionarySectionCompressionSet
	case ColumnPartImageSectionPruningMetadata:
		return !b.opts.PruningMetadataSectionCompressionSet
	default:
		return false
	}
}

func (b *columnPartImageBuilder) selectSectionPayload(section ColumnPartImageSection, data []byte, compression Compression, useAuto bool) (columnPartImageSectionData, error) {
	selected, _, err := b.selectSectionPayloadIntoWithLogicalSize(nil, section, data, 0, compression, useAuto)
	return selected, err
}

func (b *columnPartImageBuilder) selectSectionPayloadInto(dst []byte, section ColumnPartImageSection, data []byte, compression Compression, useAuto bool) (columnPartImageSectionData, []byte, error) {
	return b.selectSectionPayloadIntoWithLogicalSize(dst, section, data, 0, compression, useAuto)
}

func (b *columnPartImageBuilder) selectSectionPayloadIntoWithLogicalSize(dst []byte, section ColumnPartImageSection, data []byte, logicalSize int, compression Compression, useAuto bool) (columnPartImageSectionData, []byte, error) {
	selected, scratch, _, err := b.selectSectionPayloadLevelIntoWithLogicalSize(dst, section, data, logicalSize, compression, useAuto)
	return selected, scratch, err
}

func (b *columnPartImageBuilder) selectSectionPayloadLevelIntoWithLogicalSize(dst []byte, section ColumnPartImageSection, data []byte, logicalSize int, compression Compression, useAuto bool) (columnPartImageSectionData, []byte, compresspolicy.ZSTDLevelHint, error) {
	if !useAuto && compression == CompressionZSTD && b.opts.SectionZSTDLevelSet && (b.opts.BuildCodec != nil || b.opts.SectionZSTDLevel != compresspolicy.ZSTDLevelDefault) {
		if !canCompressImageSection(section, len(data), compression) {
			section.Length = len(data)
			if section.RawBytes == 0 && (section.Compression == CompressionNone || section.Kind != ColumnPartImageSectionColumnData) {
				section.RawBytes = len(data)
			}
			return columnPartImageSectionData{section: section, data: data}, dst, 0, nil
		}
		var selection CompressionSelection
		var err error
		if b.opts.BuildCodec != nil {
			selection, err = admitCompressionIntoWithCodecAndZSTDLevel(dst[:0], data, 0, compression, b.opts.BuildCodec, b.opts.SectionZSTDLevel)
		} else {
			selection, err = admitCompressionIntoWithZSTDLevel(dst[:0], data, 0, compression, b.opts.SectionZSTDLevel)
		}
		if err != nil {
			return columnPartImageSectionData{}, dst, 0, fmt.Errorf("typedcolumn: compress section %s/%s: %w", section.Kind, section.Name, err)
		}
		section.Compression = selection.Actual
		section.RawBytes = len(data)
		section.Length = len(selection.Payload)
		var winLevel compresspolicy.ZSTDLevelHint
		if selection.Actual == CompressionZSTD {
			winLevel = b.opts.SectionZSTDLevel
		}
		return columnPartImageSectionData{section: section, data: selection.Payload}, selection.Scratch, winLevel, nil
	}
	return selectImageSectionPayloadWithAutoCodecLevelIntoForColumnsAndLogicalSize(dst, section, data, logicalSize, compression, b.opts.BuildCodec, useAuto, b.opts.SectionAutoCodecOptions, b.part.Columns)
}

func (b *columnPartImageBuilder) sectionCompression(kind ColumnPartImageSectionKind) Compression {
	switch kind {
	case ColumnPartImageSectionRowLocators:
		if b.opts.RowLocatorSectionCompressionSet {
			return b.opts.RowLocatorSectionCompression
		}
	case ColumnPartImageSectionDictionaries:
		if b.opts.DictionarySectionCompressionSet {
			return b.opts.DictionarySectionCompression
		}
	case ColumnPartImageSectionPruningMetadata:
		if b.opts.PruningMetadataSectionCompressionSet {
			return b.opts.PruningMetadataSectionCompression
		}
	}
	return b.opts.SectionCompression
}

func selectImageSectionPayload(section ColumnPartImageSection, data []byte, compression Compression) (columnPartImageSectionData, error) {
	return selectImageSectionPayloadWithCodec(section, data, compression, nil)
}

func selectImageSectionPayloadWithCodec(section ColumnPartImageSection, data []byte, compression Compression, codec *BuildCodec) (columnPartImageSectionData, error) {
	return selectImageSectionPayloadWithAutoCodec(section, data, compression, codec, false, AutoCodecOptions{})
}

func selectImageSectionPayloadWithAutoCodec(section ColumnPartImageSection, data []byte, compression Compression, codec *BuildCodec, autoCodec bool, autoOpts AutoCodecOptions) (columnPartImageSectionData, error) {
	return selectImageSectionPayloadWithAutoCodecForColumns(section, data, compression, codec, autoCodec, autoOpts, nil)
}

func selectImageSectionPayloadWithAutoCodecForColumns(section ColumnPartImageSection, data []byte, compression Compression, codec *BuildCodec, autoCodec bool, autoOpts AutoCodecOptions, columns map[string]ColumnPartColumn) (columnPartImageSectionData, error) {
	selected, _, err := selectImageSectionPayloadWithAutoCodecIntoForColumns(nil, section, data, compression, codec, autoCodec, autoOpts, columns)
	return selected, err
}

func columnarBlockClassForSection(section ColumnPartImageSection, columns map[string]ColumnPartColumn) compresspolicy.ColumnarBlockClass {
	switch section.Kind {
	case ColumnPartImageSectionDictionaries:
		return compresspolicy.ColumnarBlockDictionary
	case ColumnPartImageSectionColumnOffsets:
		return compresspolicy.ColumnarBlockInteger
	case ColumnPartImageSectionColumnData, ColumnPartImageSectionColumnValues:
		if col, ok := columns[section.Column]; ok {
			return columnarBlockClassForColumnType(col.Definition.Type)
		}
	}
	return compresspolicy.ColumnarBlockRegular
}

func selectImageSectionPayloadWithAutoCodecInto(dst []byte, section ColumnPartImageSection, data []byte, compression Compression, codec *BuildCodec, autoCodec bool, autoOpts AutoCodecOptions) (columnPartImageSectionData, []byte, error) {
	return selectImageSectionPayloadWithAutoCodecIntoForColumns(dst, section, data, compression, codec, autoCodec, autoOpts, nil)
}

func selectImageSectionPayloadWithAutoCodecIntoForColumns(dst []byte, section ColumnPartImageSection, data []byte, compression Compression, codec *BuildCodec, autoCodec bool, autoOpts AutoCodecOptions, columns map[string]ColumnPartColumn) (columnPartImageSectionData, []byte, error) {
	return selectImageSectionPayloadWithAutoCodecIntoForColumnsAndLogicalSize(dst, section, data, 0, compression, codec, autoCodec, autoOpts, columns)
}

func selectImageSectionPayloadWithAutoCodecIntoForColumnsAndLogicalSize(dst []byte, section ColumnPartImageSection, data []byte, logicalSize int, compression Compression, codec *BuildCodec, autoCodec bool, autoOpts AutoCodecOptions, columns map[string]ColumnPartColumn) (columnPartImageSectionData, []byte, error) {
	selected, scratch, _, err := selectImageSectionPayloadWithAutoCodecLevelIntoForColumnsAndLogicalSize(dst, section, data, logicalSize, compression, codec, autoCodec, autoOpts, columns)
	return selected, scratch, err
}

func selectImageSectionPayloadWithAutoCodecLevelIntoForColumnsAndLogicalSize(dst []byte, section ColumnPartImageSection, data []byte, logicalSize int, compression Compression, codec *BuildCodec, autoCodec bool, autoOpts AutoCodecOptions, columns map[string]ColumnPartColumn) (columnPartImageSectionData, []byte, compresspolicy.ZSTDLevelHint, error) {
	if autoCodec {
		if !canCompressImageSectionWithAuto(section, len(data), compression, true) {
			section.Compression = CompressionNone
			section.Length = len(data)
			if section.RawBytes == 0 && (section.Compression == CompressionNone || section.Kind != ColumnPartImageSectionColumnData) {
				section.RawBytes = len(data)
			}
			return columnPartImageSectionData{section: section, data: data}, dst, 0, nil
		}
		chosen, encoded, _, winLevel, err := encodeAutoBlockWithClassLogicalSizeLevelAndDecision(dst[:0], data, autoOpts, columnarBlockClassForSection(section, columns), logicalSize, nil)
		if err != nil {
			return columnPartImageSectionData{}, dst, 0, fmt.Errorf("typedcolumn: autocodec section %s/%s: %w", section.Kind, section.Name, err)
		}
		if chosen == CompressionNone || len(encoded) >= len(data) {
			section.Compression = CompressionNone
			section.RawBytes = len(data)
			section.Length = len(data)
			return columnPartImageSectionData{section: section, data: data}, encoded, 0, nil
		}
		section.Compression = chosen
		section.RawBytes = len(data)
		section.Length = len(encoded)
		if chosen != CompressionZSTD {
			winLevel = 0
		}
		return columnPartImageSectionData{section: section, data: encoded}, encoded, winLevel, nil
	}
	if !canCompressImageSection(section, len(data), compression) {
		section.Length = len(data)
		if section.RawBytes == 0 && (section.Compression == CompressionNone || section.Kind != ColumnPartImageSectionColumnData) {
			section.RawBytes = len(data)
		}
		return columnPartImageSectionData{section: section, data: data}, dst, 0, nil
	}
	selection, err := admitCompressionIntoWithCodec(dst[:0], data, 0, compression, codec)
	if err != nil {
		return columnPartImageSectionData{}, dst, 0, fmt.Errorf("typedcolumn: compress section %s/%s: %w", section.Kind, section.Name, err)
	}
	section.Compression = selection.Actual
	section.RawBytes = len(data)
	section.Length = len(selection.Payload)
	var winLevel compresspolicy.ZSTDLevelHint
	if selection.Actual == CompressionZSTD {
		winLevel = compresspolicy.ZSTDLevelDefault
	}
	return columnPartImageSectionData{section: section, data: selection.Payload}, selection.Scratch, winLevel, nil
}

func canCompressImageSectionWithAuto(section ColumnPartImageSection, rawBytes int, compression Compression, autoCodec bool) bool {
	if !autoCodec {
		return canCompressImageSection(section, rawBytes, compression)
	}
	if rawBytes > maxCompressedImageSectionRawBytes {
		return false
	}
	switch section.Kind {
	case ColumnPartImageSectionDescriptor,
		ColumnPartImageSectionSortKeyMarks,
		ColumnPartImageSectionColumnStats,
		ColumnPartImageSectionLayoutContract,
		ColumnPartImageSectionRowLocators,
		ColumnPartImageSectionDictionaries,
		ColumnPartImageSectionPruningMetadata:
		return true
	default:
		return false
	}
}

func canCompressImageSection(section ColumnPartImageSection, rawBytes int, compression Compression) bool {
	switch compression {
	case CompressionSnappy, CompressionLZ4, CompressionZSTD, CompressionMinLZ:
		if rawBytes > maxCompressedImageSectionRawBytes {
			return false
		}
		switch section.Kind {
		case ColumnPartImageSectionDescriptor,
			ColumnPartImageSectionSortKeyMarks,
			ColumnPartImageSectionColumnStats,
			ColumnPartImageSectionLayoutContract,
			ColumnPartImageSectionRowLocators,
			ColumnPartImageSectionDictionaries,
			ColumnPartImageSectionPruningMetadata:
			return true
		default:
			return false
		}
	default:
		return false
	}
}

type dictionaryImageEntry struct {
	Value string
	Code  int64
}

type columnPartImageEncoder struct {
	buf []byte
}

func (e *columnPartImageEncoder) bytes() []byte {
	return e.buf
}

func (e *columnPartImageEncoder) u16(v uint16) {
	e.buf = binary.LittleEndian.AppendUint16(e.buf, v)
}

func (e *columnPartImageEncoder) u32(v uint32) {
	e.buf = binary.LittleEndian.AppendUint32(e.buf, v)
}

func (e *columnPartImageEncoder) u64(v uint64) {
	e.buf = binary.LittleEndian.AppendUint64(e.buf, v)
}

func (e *columnPartImageEncoder) i64(v int64) {
	e.u64(uint64(v))
}

func (e *columnPartImageEncoder) boolean(v bool) {
	if v {
		e.u16(1)
		return
	}
	e.u16(0)
}

func (e *columnPartImageEncoder) str(v string) {
	e.u32(uint32(len(v)))
	e.buf = append(e.buf, v...)
}

func (e *columnPartImageEncoder) stringSlice(values []string) {
	e.u32(uint32(len(values)))
	for _, value := range values {
		e.str(value)
	}
}

func encodeColumnPartImageManifest(part *ColumnPart, sections []ColumnPartImageSection, manifestBytes int) ([]byte, error) {
	return encodeColumnPartImageManifestWithCapacity(part, sections, manifestBytes, 0)
}

func encodeColumnPartImageManifestWithCapacity(part *ColumnPart, sections []ColumnPartImageSection, manifestBytes int, capacity int) ([]byte, error) {
	headerFlags, _, err := columnPartImageAutoCodecHeaderFlags(part, ColumnPartImageOptions{})
	if err != nil {
		return nil, err
	}
	return encodeColumnPartImageManifestWithFlagsAndCapacity(part, sections, manifestBytes, headerFlags, capacity)
}

func encodeColumnPartImageManifestWithFlagsAndCapacity(part *ColumnPart, sections []ColumnPartImageSection, manifestBytes int, headerFlags uint16, capacity int) ([]byte, error) {
	enc := columnPartImageEncoder{buf: make([]byte, 0, capacity)}
	enc.u32(columnPartImageMagic)
	enc.u16(columnPartImageVersion)
	enc.u16(headerFlags)
	enc.u64(part.Descriptor.PartID)
	enc.i64(int64(part.Descriptor.RowCount))
	enc.u32(uint32(manifestBytes))
	enc.u32(uint32(len(sections)))
	for _, section := range sections {
		kindCode, err := columnPartImageSectionKindCode(section.Kind)
		if err != nil {
			return nil, err
		}
		categoryCode, err := columnPartImageSectionCategoryCode(section.Category)
		if err != nil {
			return nil, err
		}
		enc.u16(kindCode)
		enc.u16(categoryCode)
		enc.u64(uint64(section.Offset))
		enc.u64(uint64(section.Length))
		enc.i64(int64(section.Rows))
		enc.i64(int64(section.Granules))
		enc.i64(int64(section.Blocks))
		enc.u16(uint16(section.Encoding))
		enc.u16(uint16(section.Compression))
		enc.u64(uint64(section.RawBytes))
		enc.str(section.Name)
		enc.str(section.Column)
	}
	return enc.bytes(), nil
}

func encodeSortKeyBound(enc *columnPartImageEncoder, bound SortKeyBound) {
	enc.boolean(bound.Exclusive)
	enc.boolean(bound.Unbounded)
	enc.u32(uint32(len(bound.Values)))
	for _, value := range bound.Values {
		enc.i64(value)
	}
}

func encodeAggregateMetadataDefinition(enc *columnPartImageEncoder, def AggregateMetadataDefinition) error {
	enc.str(def.Name)
	enc.u16(def.Version)
	enc.str(string(def.Kind))
	enc.str(string(def.Scope))
	enc.stringSlice(def.GroupKeys)
	enc.u32(uint32(len(def.Measures)))
	for _, measure := range def.Measures {
		enc.str(string(measure.Op))
		enc.str(measure.Column)
	}
	enc.u32(uint32(len(def.Predicates)))
	for _, predicate := range def.Predicates {
		enc.str(predicate.Column)
		enc.str(string(predicate.Op))
		enc.i64(predicate.Value)
	}
	if err := encodeNonNegativeScaledFloat(enc, fmt.Sprintf("aggregate metadata %s max bytes per row", def.Name), def.MaxBytesPerRow); err != nil {
		return err
	}
	return nil
}

func encodeAggregateMetadataStats(enc *columnPartImageEncoder, stats AggregateMetadataStats) error {
	enc.boolean(stats.Admitted)
	enc.str(stats.RejectedReason)
	enc.i64(durationNanos(stats.BuildDuration))
	enc.i64(int64(stats.Granules))
	enc.i64(int64(stats.GranulesWithRows))
	enc.i64(int64(stats.RowsMatched))
	enc.i64(int64(stats.Entries))
	enc.i64(int64(stats.ValueBytes))
	enc.i64(int64(stats.DescriptorBytes))
	enc.i64(int64(stats.TotalBytes))
	if err := encodeNonNegativeScaledFloat(enc, "aggregate metadata bytes per part row", stats.BytesPerPartRow); err != nil {
		return err
	}
	if err := encodeNonNegativeScaledFloat(enc, "aggregate metadata bytes per matched row", stats.BytesPerMatchedRow); err != nil {
		return err
	}
	enc.str(stats.Compression)
	if err := encodeNonNegativeScaledFloat(enc, "aggregate metadata admission max bytes", stats.AdmissionMaxBytes); err != nil {
		return err
	}
	enc.str(stats.AdmissionMeasuredBy)
	return nil
}

func encodeNonNegativeScaledFloat(enc *columnPartImageEncoder, field string, value float64) error {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return fmt.Errorf("typedcolumn: %s must be finite, got %v", field, value)
	}
	if value < 0 {
		return fmt.Errorf("typedcolumn: %s %.6f is negative", field, value)
	}
	scaled := math.Round(value * 1_000_000)
	if scaled > math.MaxInt64 {
		return fmt.Errorf("typedcolumn: %s %.6f exceeds scaled int64", field, value)
	}
	enc.i64(int64(scaled))
	return nil
}

func countColumnBlocks(desc ColumnPartDescriptor) int {
	total := 0
	for _, column := range desc.Columns {
		total += len(column.Blocks)
	}
	return total
}

func (s columnPartImageSectionData) payloadLen() int {
	if len(s.chunks) == 0 {
		return len(s.data)
	}
	total := 0
	for _, chunk := range s.chunks {
		total += len(chunk)
	}
	return total
}

func (s columnPartImageSectionData) appendPayloadTo(dst []byte) []byte {
	if len(s.chunks) == 0 {
		return append(dst, s.data...)
	}
	for _, chunk := range s.chunks {
		dst = append(dst, chunk...)
	}
	return dst
}

func alignColumnPartImageOffset(offset int) int {
	return alignColumnPartImageOffsetTo(offset, columnPartImageSectionAlignment)
}

func alignColumnPartImageOffsetTo(offset, alignment int) int {
	mask := alignment - 1
	return (offset + mask) &^ mask
}

func columnPartImageAlignment(requested int) (int, error) {
	switch requested {
	case 0, columnPartImageSectionAlignment:
		return columnPartImageSectionAlignment, nil
	case 64:
		return 64, nil
	default:
		return 0, fmt.Errorf("typedcolumn: unsupported section alignment %d", requested)
	}
}

func durationNanos(d time.Duration) int64 {
	return int64(d)
}

func columnTypeCode(t ColumnType) (uint16, error) {
	switch t {
	case ColumnTypeInt64:
		return 1, nil
	case ColumnTypeLowCardinalityCode:
		return 2, nil
	case ColumnTypeBool:
		return 3, nil
	case ColumnTypeFloat32Vector:
		return 4, nil
	case ColumnTypeAdjacencyList:
		return 5, nil
	case ColumnTypeFloat32:
		return 6, nil
	case ColumnTypeFloat64:
		return 7, nil
	case ColumnTypeUint32List:
		return 8, nil
	case ColumnTypeStringList:
		return 34, nil
	case ColumnTypeBytes:
		return 9, nil
	case ColumnTypeInt8:
		return 10, nil
	case ColumnTypeUint8:
		return 11, nil
	case ColumnTypeInt16:
		return 12, nil
	case ColumnTypeUint16:
		return 13, nil
	case ColumnTypeInt32:
		return 14, nil
	case ColumnTypeUint32:
		return 15, nil
	case ColumnTypeUint64:
		return 16, nil
	case ColumnTypeFloat16:
		return 17, nil
	case ColumnTypeBFloat16:
		return 18, nil
	case ColumnTypeUint8Vector:
		return 19, nil
	case ColumnTypeInt8Vector:
		return 20, nil
	case ColumnTypeUint16Vector:
		return 21, nil
	case ColumnTypeInt16Vector:
		return 22, nil
	case ColumnTypeUint32Vector:
		return 23, nil
	case ColumnTypeInt32Vector:
		return 24, nil
	case ColumnTypeUint64Vector:
		return 25, nil
	case ColumnTypeInt64Vector:
		return 26, nil
	case ColumnTypeFloat16Vector:
		return 27, nil
	case ColumnTypeBFloat16Vector:
		return 28, nil
	case ColumnTypeFloat64Vector:
		return 29, nil
	case ColumnTypeFixedBytes:
		return 30, nil
	case ColumnTypePackedBitVector:
		return 31, nil
	case ColumnTypePackedUint2Vector:
		return 32, nil
	case ColumnTypePackedUint4Vector:
		return 33, nil
	default:
		return 0, fmt.Errorf("typedcolumn: unsupported column type %s", t)
	}
}

type columnPartImageSectionCode struct {
	kind         ColumnPartImageSectionKind
	kindCode     uint16
	category     ColumnPartImageSectionCategory
	categoryCode uint16
}

var columnPartImageSectionCodes = []columnPartImageSectionCode{
	{kind: ColumnPartImageSectionDescriptor, kindCode: 1, category: ColumnPartImageCategoryDescriptor, categoryCode: 1},
	{kind: ColumnPartImageSectionSortKeyMetadata, kindCode: 2, category: ColumnPartImageCategorySortKeyMetadata, categoryCode: 2},
	{kind: ColumnPartImageSectionSortKeyMarks, kindCode: 3, category: ColumnPartImageCategoryMarks, categoryCode: 3},
	{kind: ColumnPartImageSectionRowLocators, kindCode: 4, category: ColumnPartImageCategoryLocators, categoryCode: 4},
	{kind: ColumnPartImageSectionAggregateMetadata, kindCode: 5, category: ColumnPartImageCategoryAggregateMetadata, categoryCode: 5},
	{kind: ColumnPartImageSectionDictionaries, kindCode: 6, category: ColumnPartImageCategoryDictionaries, categoryCode: 6},
	{kind: ColumnPartImageSectionColumnData, kindCode: 7, category: ColumnPartImageCategoryDeclaredColumns, categoryCode: 7},
	{kind: ColumnPartImageSectionManifest, kindCode: 8, category: ColumnPartImageCategoryManifest, categoryCode: 8},
	{kind: ColumnPartImageSectionLayoutContract, kindCode: 9, category: ColumnPartImageCategoryLayoutContract, categoryCode: 9},
	{kind: ColumnPartImageSectionColumnStats, kindCode: 10, category: ColumnPartImageCategoryColumnStats, categoryCode: 10},
	{kind: ColumnPartImageSectionPruningMetadata, kindCode: 11, category: ColumnPartImageCategoryPruningMetadata, categoryCode: 11},
	{kind: ColumnPartImageSectionColumnOffsets, kindCode: 12, category: ColumnPartImageCategoryDeclaredColumnOffsets, categoryCode: 12},
	{kind: ColumnPartImageSectionColumnValues, kindCode: 13, category: ColumnPartImageCategoryDeclaredColumnValues, categoryCode: 13},
	{kind: ColumnPartImageSectionDictLengths, kindCode: 14, category: ColumnPartImageCategoryDictionaries, categoryCode: 6},
}

func columnPartImageSectionKindCode(kind ColumnPartImageSectionKind) (uint16, error) {
	for _, code := range columnPartImageSectionCodes {
		if code.kind == kind {
			return code.kindCode, nil
		}
	}
	return 0, fmt.Errorf("typedcolumn: unknown image section kind %s", kind)
}

func columnPartImageSectionKindFromCode(code uint16) (ColumnPartImageSectionKind, error) {
	for _, entry := range columnPartImageSectionCodes {
		if entry.kindCode == code {
			return entry.kind, nil
		}
	}
	return "", fmt.Errorf("typedcolumn: unknown image section kind code %d", code)
}

func columnPartImageSectionCategoryCode(category ColumnPartImageSectionCategory) (uint16, error) {
	for _, code := range columnPartImageSectionCodes {
		if code.category == category {
			return code.categoryCode, nil
		}
	}
	return 0, fmt.Errorf("typedcolumn: unknown image section category %s", category)
}

func columnPartImageSectionCategoryFromCode(code uint16) (ColumnPartImageSectionCategory, error) {
	for _, entry := range columnPartImageSectionCodes {
		if entry.categoryCode == code {
			return entry.category, nil
		}
	}
	return "", fmt.Errorf("typedcolumn: unknown image section category code %d", code)
}
