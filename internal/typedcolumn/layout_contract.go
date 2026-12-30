package typedcolumn

import (
	"encoding/binary"
	"fmt"
	"math"
	"sort"

	"treedb.dev/internal/crc"
)

const (
	legacyLayoutContractVersion       uint16 = 2
	ColumnPartLayoutContractVersion   uint16 = 3
	ColumnPartLayoutContractVersionV4 uint16 = 4

	columnPartLayoutContractV2HeaderBytes  = 52
	columnPartLayoutContractV3HeaderBytes  = 76
	columnPartLayoutContractV4ExtraBytes   = 60 // ColumnStats(20) + DictLengths(20) + DictLengthsIndex(20)
	columnPartLayoutContractSectionBytes   = 20
	columnPartLayoutContractColScalarBytes = 76
	columnPartLayoutContractBlockBytes     = 88
)

// ColumnPartLayoutEndian records the byte order guaranteed by the writer for a
// certified physical section. Codec-defined variable-width encodings do not
// expose fixed-width endian-sensitive values to hot direct-view paths.
type ColumnPartLayoutEndian uint16

const (
	ColumnPartLayoutEndianNone ColumnPartLayoutEndian = iota
	ColumnPartLayoutEndianLittle
	ColumnPartLayoutEndianCodecDefined
)

func (e ColumnPartLayoutEndian) String() string {
	switch e {
	case ColumnPartLayoutEndianNone:
		return "none"
	case ColumnPartLayoutEndianLittle:
		return "little"
	case ColumnPartLayoutEndianCodecDefined:
		return "codec_defined"
	default:
		return fmt.Sprintf("endian_%d", e)
	}
}

type ColumnPartLayoutContractSection struct {
	Offset   int
	Length   int
	Checksum uint32
}

type ColumnPartLayoutContractBlock struct {
	FirstRow      int
	RowCount      int
	FirstGranule  int
	LastGranule   int
	Encoding      Encoding
	Compression   Compression
	PayloadCRC32  uint32 // v4+: CRC32C of stored on-disk block payload bytes (0 in v2/v3 or offsets-list)
	RawBytes      int
	StoredBytes   int
	PayloadOffset int
	PayloadLength int
	NullCount     int
	DefaultCount  int
}

type ColumnPartLayoutContractColumn struct {
	Name                string
	LogicalType         string
	Type                ColumnType
	Encoding            Encoding
	Compression         Compression
	Rows                int
	Section             ColumnPartLayoutContractSection
	OffsetsSection      ColumnPartLayoutContractSection
	ValuesSection       ColumnPartLayoutContractSection
	OffsetsBytes        int
	ValuesBytes         int
	FixedWidthElements  int
	BitsPerElement      int
	BytesPerRow         int
	LogicalBitsPerRow   int
	ElementSize         int
	Alignment           int
	Endian              ColumnPartLayoutEndian
	LengthMultiple      int
	DirectViewCertified bool
	StreamingCertified  bool
	StatsCertified      bool
	PruningCertified    bool
	Dictionary          bool
	DictionaryOrdered   bool
	DictionaryCollation string
	DictionarySection   ColumnPartLayoutContractSection
	NullMaskPresent     bool
	DefaultMaskPresent  bool
	NullCount           int
	DefaultCount        int
	Blocks              []ColumnPartLayoutContractBlock
}

type ColumnPartLayoutContractAuxDictionary struct {
	Name    string
	Section ColumnPartLayoutContractSection
}

type ColumnPartLayoutContract struct {
	Version               uint16
	PartID                uint64
	Rows                  int
	ImageVersion          uint16
	ManifestBytes         int
	Descriptor            ColumnPartLayoutContractSection
	DictionaryIndexHeader ColumnPartLayoutContractSection
	AuxDictionaries       []ColumnPartLayoutContractAuxDictionary
	ColumnStats           ColumnPartLayoutContractSection // v4+: stored column_stats section
	DictLengths           ColumnPartLayoutContractSection // v4+: full part_dict_lengths section
	DictLengthsIndex      ColumnPartLayoutContractSection // v4+: DLEN header+table prefix
	Columns               []ColumnPartLayoutContractColumn
}

func (c ColumnPartLayoutContract) HasColumnStats() bool {
	return c.ColumnStats != (ColumnPartLayoutContractSection{})
}

func (c ColumnPartLayoutContract) HasDictLengths() bool {
	return c.DictLengths != (ColumnPartLayoutContractSection{})
}

func (c ColumnPartLayoutContract) AuxDictionary(name string) (ColumnPartLayoutContractAuxDictionary, bool) {
	for _, aux := range c.AuxDictionaries {
		if aux.Name == name {
			return aux, true
		}
	}
	return ColumnPartLayoutContractAuxDictionary{}, false
}

type ColumnPartLayoutCertification struct {
	Contract              ColumnPartLayoutContract
	DirectViewCertified   int
	StreamingCertified    int
	StatsCertified        int
	PruningCertified      int
	CertificationFallback []string
}

func (c ColumnPartLayoutContract) Column(name string) (ColumnPartLayoutContractColumn, bool) {
	for _, column := range c.Columns {
		if column.Name == name {
			return column, true
		}
	}
	return ColumnPartLayoutContractColumn{}, false
}

func (c ColumnPartLayoutCertification) Column(name string) (ColumnPartLayoutContractColumn, bool) {
	return c.Contract.Column(name)
}

func (i ColumnPartImage) LayoutContractSection() (ColumnPartImageSection, error) {
	section, err := i.singleSection(ColumnPartImageSectionLayoutContract)
	if err != nil {
		return ColumnPartImageSection{}, fmt.Errorf("typedcolumn: missing writer-certified layout contract (pre-alpha typed-column assets must be rebuilt): %w", err)
	}
	return section, nil
}

func CertifyColumnPartLayoutContractFromImage(image ColumnPartImage) (ColumnPartLayoutCertification, error) {
	if err := image.validateForRead(); err != nil {
		return ColumnPartLayoutCertification{}, err
	}
	descriptorSection, err := image.singleSection(ColumnPartImageSectionDescriptor)
	if err != nil {
		return ColumnPartLayoutCertification{}, err
	}
	descriptorRaw := image.sectionBytes(descriptorSection)
	desc, columns, err := DecodeColumnPartDescriptorImageSection(descriptorSection, descriptorRaw)
	if err != nil {
		return ColumnPartLayoutCertification{}, err
	}
	contractSection, err := image.LayoutContractSection()
	if err != nil {
		return ColumnPartLayoutCertification{}, err
	}
	return CertifyColumnPartLayoutContract(image, desc, columns, descriptorRaw, image.sectionBytes(contractSection))
}

func DecodeColumnPartLayoutContract(data []byte) (ColumnPartLayoutContract, error) {
	dec := columnPartImageDecoder{data: data}
	version, err := dec.u16()
	if err != nil {
		return ColumnPartLayoutContract{}, err
	}
	if version != legacyLayoutContractVersion && version != ColumnPartLayoutContractVersion && version != ColumnPartLayoutContractVersionV4 {
		return ColumnPartLayoutContract{}, fmt.Errorf("typedcolumn: unsupported layout contract version %d", version)
	}
	if reserved, err := dec.u16(); err != nil {
		return ColumnPartLayoutContract{}, err
	} else if reserved != 0 {
		return ColumnPartLayoutContract{}, fmt.Errorf("typedcolumn: layout contract reserved=%d want 0", reserved)
	}
	partID, err := dec.u64()
	if err != nil {
		return ColumnPartLayoutContract{}, err
	}
	rows64, err := dec.i64()
	if err != nil {
		return ColumnPartLayoutContract{}, err
	}
	rows, err := nonNegativeInt64ToInt(rows64, "layout contract rows")
	if err != nil {
		return ColumnPartLayoutContract{}, err
	}
	imageVersion, err := dec.u16()
	if err != nil {
		return ColumnPartLayoutContract{}, err
	}
	if reserved, err := dec.u16(); err != nil {
		return ColumnPartLayoutContract{}, err
	} else if reserved != 0 {
		return ColumnPartLayoutContract{}, fmt.Errorf("typedcolumn: layout contract image reserved=%d want 0", reserved)
	}
	manifestBytes64, err := dec.i64()
	if err != nil {
		return ColumnPartLayoutContract{}, err
	}
	manifestBytes, err := nonNegativeInt64ToInt(manifestBytes64, "layout contract manifest bytes")
	if err != nil {
		return ColumnPartLayoutContract{}, err
	}
	descriptor, err := decodeColumnPartLayoutContractSection(&dec)
	if err != nil {
		return ColumnPartLayoutContract{}, err
	}
	var dictIndexHeader ColumnPartLayoutContractSection
	var auxDicts []ColumnPartLayoutContractAuxDictionary
	if version >= ColumnPartLayoutContractVersion {
		dictIndexHeader, err = decodeColumnPartLayoutContractSection(&dec)
		if err != nil {
			return ColumnPartLayoutContract{}, err
		}
		auxDictCount, err := dec.u32()
		if err != nil {
			return ColumnPartLayoutContract{}, err
		}
		auxDictTotal, err := dec.boundedCount(auxDictCount, 24, "layout contract aux dictionaries")
		if err != nil {
			return ColumnPartLayoutContract{}, err
		}
		if auxDictTotal > 0 {
			auxDicts = make([]ColumnPartLayoutContractAuxDictionary, 0, auxDictTotal)
			seenAux := make(map[string]struct{}, auxDictTotal)
			for i := 0; i < auxDictTotal; i++ {
				auxName, err := dec.str()
				if err != nil {
					return ColumnPartLayoutContract{}, err
				}
				if _, exists := seenAux[auxName]; exists {
					return ColumnPartLayoutContract{}, fmt.Errorf("typedcolumn: duplicate layout contract aux dictionary %q", auxName)
				}
				seenAux[auxName] = struct{}{}
				auxSec, err := decodeColumnPartLayoutContractSection(&dec)
				if err != nil {
					return ColumnPartLayoutContract{}, err
				}
				auxDicts = append(auxDicts, ColumnPartLayoutContractAuxDictionary{
					Name:    auxName,
					Section: auxSec,
				})
			}
		}
	}
	var columnStats ColumnPartLayoutContractSection
	var dictLengths ColumnPartLayoutContractSection
	var dictLengthsIndex ColumnPartLayoutContractSection
	if version >= ColumnPartLayoutContractVersionV4 {
		columnStats, err = decodeColumnPartLayoutContractSection(&dec)
		if err != nil {
			return ColumnPartLayoutContract{}, err
		}
		dictLengths, err = decodeColumnPartLayoutContractSection(&dec)
		if err != nil {
			return ColumnPartLayoutContract{}, err
		}
		dictLengthsIndex, err = decodeColumnPartLayoutContractSection(&dec)
		if err != nil {
			return ColumnPartLayoutContract{}, err
		}
		hasDL := dictLengths != (ColumnPartLayoutContractSection{})
		hasDLIdx := dictLengthsIndex != (ColumnPartLayoutContractSection{})
		if hasDL != hasDLIdx {
			return ColumnPartLayoutContract{}, fmt.Errorf("typedcolumn: layout contract v4 inconsistent dict_lengths=(%d,%d) dict_lengths_index=(%d,%d)", dictLengths.Offset, dictLengths.Length, dictLengthsIndex.Offset, dictLengthsIndex.Length)
		}
		if hasDL {
			if dictLengthsIndex.Offset != dictLengths.Offset || dictLengthsIndex.Length < dictLengthsHeaderBytes || dictLengthsIndex.Length > dictLengths.Length {
				return ColumnPartLayoutContract{}, fmt.Errorf("typedcolumn: layout contract v4 dict_lengths_index (%d,%d) invalid for dict_lengths (%d,%d)", dictLengthsIndex.Offset, dictLengthsIndex.Length, dictLengths.Offset, dictLengths.Length)
			}
		}
	}
	columnCount, err := dec.u32()
	if err != nil {
		return ColumnPartLayoutContract{}, err
	}
	columnsTotal, err := dec.boundedCount(columnCount, 96, "layout contract columns")
	if err != nil {
		return ColumnPartLayoutContract{}, err
	}
	contract := ColumnPartLayoutContract{
		Version:               version,
		PartID:                partID,
		Rows:                  rows,
		ImageVersion:          imageVersion,
		ManifestBytes:         manifestBytes,
		Descriptor:            descriptor,
		DictionaryIndexHeader: dictIndexHeader,
		AuxDictionaries:       auxDicts,
		ColumnStats:           columnStats,
		DictLengths:           dictLengths,
		DictLengthsIndex:      dictLengthsIndex,
		Columns:               make([]ColumnPartLayoutContractColumn, 0, columnsTotal),
	}
	seen := make(map[string]struct{}, columnsTotal)
	for i := 0; i < columnsTotal; i++ {
		column, err := decodeColumnPartLayoutContractColumn(&dec, version)
		if err != nil {
			return ColumnPartLayoutContract{}, err
		}
		if column.Name == "" {
			return ColumnPartLayoutContract{}, fmt.Errorf("typedcolumn: layout contract column %d has empty name", i)
		}
		if _, exists := seen[column.Name]; exists {
			return ColumnPartLayoutContract{}, fmt.Errorf("typedcolumn: duplicate layout contract column %s", column.Name)
		}
		seen[column.Name] = struct{}{}
		contract.Columns = append(contract.Columns, column)
	}
	if err := dec.finish(); err != nil {
		return ColumnPartLayoutContract{}, err
	}
	return contract, nil
}

func CertifyColumnPartLayoutContract(image ColumnPartImage, desc ColumnPartDescriptor, columns map[string]ColumnPartColumn, descriptorRaw []byte, contractRaw []byte) (ColumnPartLayoutCertification, error) {
	return certifyColumnPartLayoutContract(image, desc, columns, descriptorRaw, contractRaw, true)
}

func certifyColumnPartLayoutContract(image ColumnPartImage, desc ColumnPartDescriptor, columns map[string]ColumnPartColumn, descriptorRaw []byte, contractRaw []byte, verifyChecksums bool) (ColumnPartLayoutCertification, error) {
	if len(contractRaw) == 0 {
		return ColumnPartLayoutCertification{}, fmt.Errorf("typedcolumn: missing writer-certified layout contract (pre-alpha typed-column assets must be rebuilt)")
	}
	contractSection, err := image.LayoutContractSection()
	if err != nil {
		return ColumnPartLayoutCertification{}, err
	}
	if len(contractRaw) != contractSection.Length {
		return ColumnPartLayoutCertification{}, fmt.Errorf("typedcolumn: layout contract bytes=%d want section length=%d", len(contractRaw), contractSection.Length)
	}
	contract, err := DecodeColumnPartLayoutContractImageSection(contractSection, contractRaw)
	if err != nil {
		return ColumnPartLayoutCertification{}, err
	}
	cert := ColumnPartLayoutCertification{Contract: contract}
	if contract.PartID != image.PartID || contract.PartID != desc.PartID {
		return cert, fmt.Errorf("typedcolumn: layout contract part_id=%d image_part=%d descriptor_part=%d", contract.PartID, image.PartID, desc.PartID)
	}
	if contract.Rows != image.Rows || contract.Rows != desc.RowCount {
		return cert, fmt.Errorf("typedcolumn: layout contract rows=%d image_rows=%d descriptor_rows=%d", contract.Rows, image.Rows, desc.RowCount)
	}
	if contract.ImageVersion != image.Version {
		return cert, fmt.Errorf("typedcolumn: layout contract image version=%d want %d", contract.ImageVersion, image.Version)
	}
	if contract.ManifestBytes != image.ManifestBytes {
		return cert, fmt.Errorf("typedcolumn: layout contract manifest bytes=%d want %d", contract.ManifestBytes, image.ManifestBytes)
	}
	descriptorSection, err := image.singleSection(ColumnPartImageSectionDescriptor)
	if err != nil {
		return cert, err
	}
	if descriptorRaw == nil {
		return cert, fmt.Errorf("typedcolumn: descriptor bytes are required for layout contract certification")
	}
	if len(descriptorRaw) != descriptorSection.Length {
		return cert, fmt.Errorf("typedcolumn: descriptor bytes=%d want section length=%d", len(descriptorRaw), descriptorSection.Length)
	}
	if err := certifyLayoutContractSection("descriptor", contract.Descriptor, descriptorSection, descriptorRaw, verifyChecksums); err != nil {
		return cert, err
	}
	dictSection, dictSectionErr := image.singleSection(ColumnPartImageSectionDictionaries)
	hasDictSection := dictSectionErr == nil
	var dictRaw []byte
	hasDictRaw := false
	if hasDictSection && dictSection.Offset >= 0 && dictSection.Length >= 0 && dictSection.Offset <= len(image.Bytes)-dictSection.Length {
		dictRaw = image.sectionBytes(dictSection)
		hasDictRaw = true
	}
	var dictIndexInfo layoutContractIndexedDictInfo
	if contract.Version >= ColumnPartLayoutContractVersion {
		if !hasDictSection {
			if contract.DictionaryIndexHeader != (ColumnPartLayoutContractSection{}) {
				return cert, fmt.Errorf("typedcolumn: layout contract dictionary index header present without dictionaries section")
			}
			if len(contract.AuxDictionaries) > 0 {
				return cert, fmt.Errorf("typedcolumn: layout contract aux dictionaries present without dictionaries section")
			}
		} else if hasDictRaw {
			if contract.DictionaryIndexHeader != (ColumnPartLayoutContractSection{}) {
				if contract.DictionaryIndexHeader.Offset != dictSection.Offset || contract.DictionaryIndexHeader.Length <= 0 || contract.DictionaryIndexHeader.Length > dictSection.Length {
					return cert, fmt.Errorf("typedcolumn: layout contract dictionary index header offset/length=(%d,%d) invalid for dictionaries section (%d,%d)", contract.DictionaryIndexHeader.Offset, contract.DictionaryIndexHeader.Length, dictSection.Offset, dictSection.Length)
				}
				if verifyChecksums {
					if got := crc.Checksum(dictRaw[:contract.DictionaryIndexHeader.Length]); got != contract.DictionaryIndexHeader.Checksum {
						return cert, fmt.Errorf("typedcolumn: layout contract dictionary index header checksum=%08x want %08x", got, contract.DictionaryIndexHeader.Checksum)
					}
				}
			}
			var err error
			dictIndexInfo, err = inspectIndexedDictionaryV2(dictSection, dictRaw)
			if err != nil {
				return cert, err
			}
			if dictIndexInfo.isIndexedV2 {
				if contract.DictionaryIndexHeader.Offset != dictSection.Offset || contract.DictionaryIndexHeader.Length != dictIndexInfo.tableEnd {
					return cert, fmt.Errorf("typedcolumn: layout contract dictionary index header offset/length=(%d,%d) want (%d,%d)", contract.DictionaryIndexHeader.Offset, contract.DictionaryIndexHeader.Length, dictSection.Offset, dictIndexInfo.tableEnd)
				}
				if verifyChecksums && dictIndexInfo.indexCRC != contract.DictionaryIndexHeader.Checksum {
					return cert, fmt.Errorf("typedcolumn: layout contract dictionary index header checksum=%08x want %08x", dictIndexInfo.indexCRC, contract.DictionaryIndexHeader.Checksum)
				}
				partDictCols := make(map[string]struct{}, len(desc.Columns))
				for _, columnDesc := range desc.Columns {
					if columnDesc.Type == ColumnTypeLowCardinalityCode || columnDesc.Type == ColumnTypeStringList {
						partDictCols[columnDesc.Name] = struct{}{}
					}
				}
				expectedAuxCount := 0
				for name := range dictIndexInfo.entries {
					if _, isCol := partDictCols[name]; !isCol {
						expectedAuxCount++
					}
				}
				if len(contract.AuxDictionaries) != expectedAuxCount {
					return cert, fmt.Errorf("typedcolumn: layout contract aux dictionaries=%d want %d", len(contract.AuxDictionaries), expectedAuxCount)
				}
				for _, aux := range contract.AuxDictionaries {
					if _, isCol := partDictCols[aux.Name]; isCol {
						return cert, fmt.Errorf("typedcolumn: layout contract aux dictionary %s duplicates physical dictionary column", aux.Name)
					}
					entry, ok := dictIndexInfo.entries[aux.Name]
					if !ok {
						return cert, fmt.Errorf("typedcolumn: layout contract aux dictionary %s absent from indexed dictionary table", aux.Name)
					}
					wantOffset := dictSection.Offset + entry.offset
					wantLength := entry.compressedLen
					if aux.Section.Offset != wantOffset || aux.Section.Length != wantLength {
						return cert, fmt.Errorf("typedcolumn: layout contract aux dictionary %s offset/length=(%d,%d) want (%d,%d)", aux.Name, aux.Section.Offset, aux.Section.Length, wantOffset, wantLength)
					}
					if verifyChecksums {
						var blockRaw []byte
						if entry.compressedLen > 0 {
							blockRaw = dictRaw[entry.offset : entry.offset+entry.compressedLen]
						}
						if got := crc.Checksum(blockRaw); got != aux.Section.Checksum {
							return cert, fmt.Errorf("typedcolumn: layout contract aux dictionary %s checksum=%08x want %08x", aux.Name, got, aux.Section.Checksum)
						}
					}
				}
			} else {
				if contract.DictionaryIndexHeader != (ColumnPartLayoutContractSection{}) {
					return cert, fmt.Errorf("typedcolumn: layout contract dictionary index header present for non-indexed dictionaries section")
				}
				if len(contract.AuxDictionaries) > 0 {
					return cert, fmt.Errorf("typedcolumn: layout contract aux dictionaries present for non-indexed dictionaries section")
				}
			}
		} else if contract.DictionaryIndexHeader != (ColumnPartLayoutContractSection{}) {
			if dictSection.Encoding != EncodingDictionaryDense || dictSection.Compression != CompressionNone {
				return cert, fmt.Errorf("typedcolumn: layout contract dictionary index header requires uncompressed dense dictionaries section, got encoding=%s compression=%s", dictSection.Encoding, dictSection.Compression)
			}
			if contract.DictionaryIndexHeader.Offset != dictSection.Offset || contract.DictionaryIndexHeader.Length <= 0 || contract.DictionaryIndexHeader.Length > dictSection.Length {
				return cert, fmt.Errorf("typedcolumn: layout contract dictionary index header offset/length=(%d,%d) invalid for dictionaries section (%d,%d)", contract.DictionaryIndexHeader.Offset, contract.DictionaryIndexHeader.Length, dictSection.Offset, dictSection.Length)
			}
			dataStart := dictSection.Offset + contract.DictionaryIndexHeader.Length
			dataEnd := dictSection.Offset + dictSection.Length
			for _, aux := range contract.AuxDictionaries {
				if aux.Section.Offset < dataStart || aux.Section.Length < 0 || aux.Section.Offset > dataEnd || aux.Section.Length > dataEnd-aux.Section.Offset {
					return cert, fmt.Errorf("typedcolumn: layout contract aux dictionary %s offset/length=(%d,%d) outside indexed dictionaries payload=[%d:%d]", aux.Name, aux.Section.Offset, aux.Section.Length, dataStart, dataEnd)
				}
			}
		} else if len(contract.AuxDictionaries) > 0 {
			return cert, fmt.Errorf("typedcolumn: layout contract aux dictionaries present without dictionary index header")
		}
	}
	dictCtx := layoutContractCertifyDictContext{
		contractVersion: contract.Version,
		dictIndexHeader: contract.DictionaryIndexHeader,
		hasDictSection:  hasDictSection,
		dictSection:     dictSection,
		dictSectionErr:  dictSectionErr,
		hasDictRaw:      hasDictRaw,
		dictRaw:         dictRaw,
		dictIndexInfo:   dictIndexInfo,
	}
	if contract.Version >= ColumnPartLayoutContractVersionV4 {
		statsSection, hasStatsSection, statsErr := image.ColumnStatsSection()
		if statsErr != nil {
			return cert, statsErr
		}
		if !hasStatsSection {
			if contract.ColumnStats != (ColumnPartLayoutContractSection{}) {
				return cert, fmt.Errorf("typedcolumn: layout contract column_stats present without column_stats section")
			}
		} else {
			var statsRaw []byte
			if statsSection.Offset >= 0 && statsSection.Length >= 0 && statsSection.Offset <= len(image.Bytes)-statsSection.Length {
				statsRaw = image.sectionBytes(statsSection)
			}
			if err := certifyLayoutContractSection("column_stats", contract.ColumnStats, statsSection, statsRaw, verifyChecksums); err != nil {
				return cert, err
			}
		}

		dlenSection, hasDlenSection, dlenErr := image.DictLengthsSection()
		if dlenErr != nil {
			return cert, dlenErr
		}
		if !hasDlenSection {
			if contract.DictLengths != (ColumnPartLayoutContractSection{}) || contract.DictLengthsIndex != (ColumnPartLayoutContractSection{}) {
				return cert, fmt.Errorf("typedcolumn: layout contract dict_lengths present without part_dict_lengths section")
			}
		} else {
			var dlenRaw []byte
			if dlenSection.Offset >= 0 && dlenSection.Length >= 0 && dlenSection.Offset <= len(image.Bytes)-dlenSection.Length {
				dlenRaw = image.sectionBytes(dlenSection)
			}
			if err := certifyLayoutContractSection("part_dict_lengths", contract.DictLengths, dlenSection, dlenRaw, verifyChecksums); err != nil {
				return cert, err
			}
			if contract.DictLengthsIndex.Offset != dlenSection.Offset || contract.DictLengthsIndex.Length < dictLengthsHeaderBytes || contract.DictLengthsIndex.Length > dlenSection.Length {
				return cert, fmt.Errorf("typedcolumn: layout contract dict_lengths_index offset/length=(%d,%d) invalid for part_dict_lengths section (%d,%d)", contract.DictLengthsIndex.Offset, contract.DictLengthsIndex.Length, dlenSection.Offset, dlenSection.Length)
			}
			if dlenRaw != nil {
				dlenIdx, err := ParseDictLengthsIndexFull(dlenRaw)
				if err != nil {
					return cert, err
				}
				if contract.DictLengthsIndex.Length != int(dlenIdx.TableBytes) {
					return cert, fmt.Errorf("typedcolumn: layout contract dict_lengths_index length=%d want table_bytes=%d", contract.DictLengthsIndex.Length, dlenIdx.TableBytes)
				}
				if verifyChecksums {
					if got := crc.Checksum(dlenRaw[:dlenIdx.TableBytes]); got != contract.DictLengthsIndex.Checksum {
						return cert, fmt.Errorf("typedcolumn: layout contract dict_lengths_index checksum=%08x want %08x", got, contract.DictLengthsIndex.Checksum)
					}
				}
			}
		}
	}
	if len(contract.Columns) != len(desc.Columns) {
		return cert, fmt.Errorf("typedcolumn: layout contract columns=%d descriptor columns=%d", len(contract.Columns), len(desc.Columns))
	}
	contractColumnIndex := make(map[string]int, len(contract.Columns))
	for i, column := range contract.Columns {
		contractColumnIndex[column.Name] = i
	}
	for _, columnDesc := range desc.Columns {
		colIdx, ok := contractColumnIndex[columnDesc.Name]
		if !ok {
			return cert, fmt.Errorf("typedcolumn: layout contract missing column %s", columnDesc.Name)
		}
		contractColumn := cert.Contract.Columns[colIdx]
		column, ok := columns[columnDesc.Name]
		if !ok {
			return cert, fmt.Errorf("typedcolumn: layout contract descriptor column %s missing decoded column", columnDesc.Name)
		}
		certifiedColumn, err := certifyLayoutContractColumn(image, desc, columnDesc, column, contractColumn, dictCtx, verifyChecksums)
		if err != nil {
			return cert, err
		}
		cert.Contract.Columns[colIdx] = certifiedColumn
		if certifiedColumn.DirectViewCertified {
			cert.DirectViewCertified++
		}
		if certifiedColumn.StreamingCertified {
			cert.StreamingCertified++
		}
		if certifiedColumn.StatsCertified {
			cert.StatsCertified++
		}
		if certifiedColumn.PruningCertified {
			cert.PruningCertified++
		}
		if !certifiedColumn.DirectViewCertified && !certifiedColumn.StreamingCertified {
			cert.CertificationFallback = append(cert.CertificationFallback, certifiedColumn.Name+":no_fast_layout")
		}
	}
	return cert, nil
}

type columnPartImageColumnSections struct {
	data    columnPartImageSectionData
	offsets columnPartImageSectionData
	values  columnPartImageSectionData
}

func encodeColumnPartLayoutContract(part *ColumnPart, opts ColumnPartImageOptions, sectionData []columnPartImageSectionData, manifestBytes int) ([]byte, error) {
	return encodeColumnPartLayoutContractWithCapacity(part, opts, sectionData, manifestBytes, 0)
}

type layoutContractIndexedDictInfo struct {
	isIndexedV2 bool
	tableEnd    int
	indexCRC    uint32
	entries     map[string]indexedDictionaryColumnEntry
}

func inspectIndexedDictionaryV2(section ColumnPartImageSection, dictBytes []byte) (layoutContractIndexedDictInfo, error) {
	if section.Kind != ColumnPartImageSectionDictionaries ||
		section.Encoding != EncodingDictionaryDense ||
		section.Compression != CompressionNone {
		return layoutContractIndexedDictInfo{}, nil
	}
	if len(dictBytes) < 6 {
		return layoutContractIndexedDictInfo{}, nil
	}
	dec := columnPartImageDecoder{data: dictBytes}
	magic, err := dec.u32()
	if err != nil {
		return layoutContractIndexedDictInfo{}, err
	}
	if magic != dictionaryDenseMagic {
		return layoutContractIndexedDictInfo{}, nil
	}
	version, err := dec.u16()
	if err != nil {
		return layoutContractIndexedDictInfo{}, err
	}
	if version != dictionaryIndexedVersion {
		return layoutContractIndexedDictInfo{}, nil
	}
	if reserved, err := dec.u16(); err != nil {
		return layoutContractIndexedDictInfo{}, err
	} else if reserved != 0 {
		return layoutContractIndexedDictInfo{}, fmt.Errorf("typedcolumn: dense dictionary reserved=%d want 0", reserved)
	}
	count, err := dec.u32()
	if err != nil {
		return layoutContractIndexedDictInfo{}, err
	}
	entries, err := parseIndexedDictionaryTable(dictBytes, &dec, count)
	if err != nil {
		return layoutContractIndexedDictInfo{}, err
	}
	tableEnd := dec.offset
	byName := make(map[string]indexedDictionaryColumnEntry, len(entries))
	for _, entry := range entries {
		byName[entry.name] = entry
	}
	return layoutContractIndexedDictInfo{
		isIndexedV2: true,
		tableEnd:    tableEnd,
		indexCRC:    crc.Checksum(dictBytes[:tableEnd]),
		entries:     byName,
	}, nil
}

func encodeColumnPartLayoutContractWithCapacity(part *ColumnPart, opts ColumnPartImageOptions, sectionData []columnPartImageSectionData, manifestBytes int, capacity int) ([]byte, error) {
	if part == nil {
		return nil, fmt.Errorf("typedcolumn: nil part")
	}
	sectionsByColumn := make(map[string]columnPartImageColumnSections, len(part.Descriptor.Columns))
	var descriptorData columnPartImageSectionData
	var dictionaryData columnPartImageSectionData
	var columnStatsData columnPartImageSectionData
	var dictLengthsData columnPartImageSectionData
	for _, section := range sectionData {
		switch section.section.Kind {
		case ColumnPartImageSectionDescriptor:
			descriptorData = section
		case ColumnPartImageSectionDictionaries:
			dictionaryData = section
		case ColumnPartImageSectionColumnStats:
			columnStatsData = section
		case ColumnPartImageSectionDictLengths:
			dictLengthsData = section
		case ColumnPartImageSectionColumnData:
			entry := sectionsByColumn[section.section.Column]
			entry.data = section
			sectionsByColumn[section.section.Column] = entry
		case ColumnPartImageSectionColumnOffsets:
			entry := sectionsByColumn[section.section.Column]
			entry.offsets = section
			sectionsByColumn[section.section.Column] = entry
		case ColumnPartImageSectionColumnValues:
			entry := sectionsByColumn[section.section.Column]
			entry.values = section
			sectionsByColumn[section.section.Column] = entry
		}
	}
	if descriptorData.section.Kind != ColumnPartImageSectionDescriptor {
		return nil, fmt.Errorf("typedcolumn: layout contract requires descriptor section")
	}
	version := ColumnPartLayoutContractVersionV4
	if opts.DisableLayoutContractV4 {
		version = ColumnPartLayoutContractVersion
	}
	var (
		dictBytes           []byte
		dictIndexInfo       layoutContractIndexedDictInfo
		dictIndexHeader     ColumnPartLayoutContractSection
		auxDicts            []ColumnPartLayoutContractAuxDictionary
		dictFullChecksum    uint32
		columnStatsSection  ColumnPartLayoutContractSection
		dictLengthsSection  ColumnPartLayoutContractSection
		dictLengthsIndexSec ColumnPartLayoutContractSection
	)
	if version >= ColumnPartLayoutContractVersionV4 {
		if columnStatsData.section.Kind == ColumnPartImageSectionColumnStats {
			columnStatsSection = ColumnPartLayoutContractSection{
				Offset:   columnStatsData.section.Offset,
				Length:   columnStatsData.payloadLen(),
				Checksum: columnStatsData.payloadChecksum(),
			}
		}
		if dictLengthsData.section.Kind == ColumnPartImageSectionDictLengths {
			dlenBytes := dictLengthsData.data
			if len(dictLengthsData.chunks) > 0 {
				dlenBytes = dictLengthsData.appendPayloadTo(nil)
			}
			dlenIdx, err := ParseDictLengthsIndexFull(dlenBytes)
			if err != nil {
				return nil, fmt.Errorf("typedcolumn: layout contract v4 dict_lengths index: %w", err)
			}
			dictLengthsSection = ColumnPartLayoutContractSection{
				Offset:   dictLengthsData.section.Offset,
				Length:   len(dlenBytes),
				Checksum: crc.Checksum(dlenBytes),
			}
			dictLengthsIndexSec = ColumnPartLayoutContractSection{
				Offset:   dictLengthsData.section.Offset,
				Length:   int(dlenIdx.TableBytes),
				Checksum: crc.Checksum(dlenBytes[:dlenIdx.TableBytes]),
			}
		}
	}
	if dictionaryData.section.Kind == ColumnPartImageSectionDictionaries {
		dictBytes = dictionaryData.data
		if len(dictionaryData.chunks) > 0 {
			dictBytes = dictionaryData.appendPayloadTo(nil)
		}
		var err error
		dictIndexInfo, err = inspectIndexedDictionaryV2(dictionaryData.section, dictBytes)
		if err != nil {
			return nil, err
		}
		if dictIndexInfo.isIndexedV2 {
			dictIndexHeader = ColumnPartLayoutContractSection{
				Offset:   dictionaryData.section.Offset,
				Length:   dictIndexInfo.tableEnd,
				Checksum: dictIndexInfo.indexCRC,
			}
			partDictCols := make(map[string]struct{}, len(part.Descriptor.Columns))
			for _, columnDesc := range part.Descriptor.Columns {
				if columnDesc.Type == ColumnTypeLowCardinalityCode || columnDesc.Type == ColumnTypeStringList {
					partDictCols[columnDesc.Name] = struct{}{}
				}
			}
			for name, entry := range dictIndexInfo.entries {
				if _, isCol := partDictCols[name]; isCol {
					continue
				}
				var blockBytes []byte
				if entry.compressedLen > 0 {
					blockBytes = dictBytes[entry.offset : entry.offset+entry.compressedLen]
				}
				auxDicts = append(auxDicts, ColumnPartLayoutContractAuxDictionary{
					Name: name,
					Section: ColumnPartLayoutContractSection{
						Offset:   dictionaryData.section.Offset + entry.offset,
						Length:   entry.compressedLen,
						Checksum: crc.Checksum(blockBytes),
					},
				})
			}
			sort.Slice(auxDicts, func(i, j int) bool {
				return auxDicts[i].Name < auxDicts[j].Name
			})
		} else {
			dictFullChecksum = dictionaryData.payloadChecksum()
		}
	}
	enc := columnPartImageEncoder{buf: make([]byte, 0, capacity)}
	enc.u16(version)
	enc.u16(0)
	enc.u64(part.Descriptor.PartID)
	enc.i64(int64(part.Descriptor.RowCount))
	enc.u16(columnPartImageVersion)
	enc.u16(0)
	enc.i64(int64(manifestBytes))
	encodeColumnPartLayoutContractSection(&enc, ColumnPartLayoutContractSection{Offset: descriptorData.section.Offset, Length: descriptorData.payloadLen(), Checksum: descriptorData.payloadChecksum()})
	encodeColumnPartLayoutContractSection(&enc, dictIndexHeader)
	enc.u32(uint32(len(auxDicts)))
	for _, aux := range auxDicts {
		enc.str(aux.Name)
		encodeColumnPartLayoutContractSection(&enc, aux.Section)
	}
	if version >= ColumnPartLayoutContractVersionV4 {
		encodeColumnPartLayoutContractSection(&enc, columnStatsSection)
		encodeColumnPartLayoutContractSection(&enc, dictLengthsSection)
		encodeColumnPartLayoutContractSection(&enc, dictLengthsIndexSec)
	}
	enc.u32(uint32(len(part.Descriptor.Columns)))
	for _, columnDesc := range part.Descriptor.Columns {
		column, ok := part.Columns[columnDesc.Name]
		if !ok {
			return nil, fmt.Errorf("typedcolumn: layout contract missing part column %s", columnDesc.Name)
		}
		sections, ok := sectionsByColumn[columnDesc.Name]
		if !ok {
			return nil, fmt.Errorf("typedcolumn: layout contract missing data section %s", columnDesc.Name)
		}
		contractColumn, err := buildColumnPartLayoutContractColumn(opts, version, columnDesc, column, sections, dictionaryData, dictBytes, dictIndexInfo, dictFullChecksum)
		if err != nil {
			return nil, err
		}
		if err := encodeColumnPartLayoutContractColumnWithVersion(&enc, contractColumn, version); err != nil {
			return nil, err
		}
	}
	return enc.bytes(), nil
}

func buildColumnPartLayoutContractColumn(opts ColumnPartImageOptions, contractVersion uint16, columnDesc ColumnPartColumnDescriptor, column ColumnPartColumn, sections columnPartImageColumnSections, dictionaryData columnPartImageSectionData, dictBytes []byte, dictIndexInfo layoutContractIndexedDictInfo, dictFullChecksum uint32) (ColumnPartLayoutContractColumn, error) {
	logicalType := ""
	if opts.LayoutLogicalTypes != nil {
		logicalType = opts.LayoutLogicalTypes[columnDesc.Name]
	}
	dictOrdered := false
	if opts.DictionaryOrder != nil {
		dictOrdered = opts.DictionaryOrder[columnDesc.Name]
	}
	dictCollation := ""
	if opts.DictionaryCollation != nil {
		dictCollation = opts.DictionaryCollation[columnDesc.Name]
	}
	sectionEncoding := column.Definition.Encoding
	sectionCompression := column.Definition.Compression
	sectionRows := 0
	var sectionContract ColumnPartLayoutContractSection
	if column.Definition.Encoding == EncodingRawUint32OffsetsList || column.Definition.Encoding == EncodingRawBytesOffsets {
		if sections.offsets.section.Kind != ColumnPartImageSectionColumnOffsets || sections.values.section.Kind != ColumnPartImageSectionColumnValues {
			return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract column %s missing offsets/value sections", columnDesc.Name)
		}
		sectionRows = sections.offsets.section.Rows
		sectionEncoding = sections.offsets.section.Encoding
		sectionCompression = sections.offsets.section.Compression
	} else {
		if sections.data.section.Kind != ColumnPartImageSectionColumnData {
			return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract missing data section %s", columnDesc.Name)
		}
		sectionRows = sections.data.section.Rows
		sectionEncoding = sections.data.section.Encoding
		sectionCompression = sections.data.section.Compression
		sectionContract = ColumnPartLayoutContractSection{Offset: sections.data.section.Offset, Length: sections.data.payloadLen(), Checksum: sections.data.payloadChecksum()}
	}
	contractDef := column.Definition
	contractDef.Encoding = sectionEncoding
	contractDef.Compression = sectionCompression
	layout := columnPartContractLayoutForBlocks(logicalType, contractDef, column.Blocks)
	contract := ColumnPartLayoutContractColumn{
		Name:                columnDesc.Name,
		LogicalType:         logicalType,
		Type:                columnDesc.Type,
		Encoding:            sectionEncoding,
		Compression:         sectionCompression,
		Rows:                sectionRows,
		Section:             sectionContract,
		FixedWidthElements:  column.Definition.FixedWidthElements,
		BitsPerElement:      column.Definition.BitsPerElement,
		BytesPerRow:         layout.bytesPerRow,
		LogicalBitsPerRow:   layout.logicalBitsPerRow,
		ElementSize:         layout.elementSize,
		Alignment:           layout.alignment,
		Endian:              layout.endian,
		LengthMultiple:      layout.lengthMultiple,
		DirectViewCertified: layout.direct,
		StreamingCertified:  layout.streaming,
		StatsCertified:      layout.stats,
		PruningCertified:    layout.pruning,
		Dictionary:          column.Definition.Type == ColumnTypeLowCardinalityCode || column.Definition.Type == ColumnTypeStringList,
		DictionaryOrdered:   dictOrdered,
		DictionaryCollation: dictCollation,
		Blocks:              make([]ColumnPartLayoutContractBlock, 0, len(column.Blocks)),
	}
	if column.Definition.Encoding == EncodingRawUint32OffsetsList || column.Definition.Encoding == EncodingRawBytesOffsets {
		contract.OffsetsSection = ColumnPartLayoutContractSection{Offset: sections.offsets.section.Offset, Length: sections.offsets.payloadLen(), Checksum: sections.offsets.payloadChecksum()}
		contract.ValuesSection = ColumnPartLayoutContractSection{Offset: sections.values.section.Offset, Length: sections.values.payloadLen(), Checksum: sections.values.payloadChecksum()}
		contract.OffsetsBytes = sections.offsets.payloadLen()
		contract.ValuesBytes = sections.values.payloadLen()
	}
	if contract.Dictionary && dictionaryData.section.Kind == ColumnPartImageSectionDictionaries {
		if dictIndexInfo.isIndexedV2 {
			if entry, ok := dictIndexInfo.entries[columnDesc.Name]; ok {
				var blockBytes []byte
				if entry.compressedLen > 0 {
					blockBytes = dictBytes[entry.offset : entry.offset+entry.compressedLen]
				}
				contract.DictionarySection = ColumnPartLayoutContractSection{
					Offset:   dictionaryData.section.Offset + entry.offset,
					Length:   entry.compressedLen,
					Checksum: crc.Checksum(blockBytes),
				}
			} else {
				contract.StreamingCertified = false
				contract.StatsCertified = false
				contract.PruningCertified = false
			}
		} else {
			contract.DictionarySection = ColumnPartLayoutContractSection{Offset: dictionaryData.section.Offset, Length: dictionaryData.payloadLen(), Checksum: dictFullChecksum}
		}
	} else if contract.Dictionary {
		contract.StreamingCertified = false
		contract.StatsCertified = false
		contract.PruningCertified = false
	}
	payloadOffset := sections.data.section.Offset
	offsetsList := column.Definition.Encoding == EncodingRawUint32OffsetsList || column.Definition.Encoding == EncodingRawBytesOffsets
	if offsetsList {
		// Offsets-list images store two discontiguous global sections, so the generic
		// per-block combined payload offset/length fields are intentionally empty.
		// Section-level offsets/checksums plus block row spans carry the durable
		// identity until a future contract version adds per-block split ranges.
		payloadOffset = 0
	}
	for i, block := range column.Blocks {
		if i >= len(columnDesc.Blocks) {
			return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract column %s block %d missing descriptor", columnDesc.Name, i)
		}
		if block.Granule.NullCount > 0 {
			contract.NullMaskPresent = true
		}
		if block.Granule.DefaultCount > 0 {
			contract.DefaultMaskPresent = true
		}
		contract.NullCount += block.Granule.NullCount
		contract.DefaultCount += block.Granule.DefaultCount
		payloadLength := block.Descriptor.StoredBytes
		var payloadCRC32 uint32
		if offsetsList {
			payloadLength = 0
		} else if contractVersion >= ColumnPartLayoutContractVersionV4 {
			payloadCRC32 = crc.Checksum(block.Granule.Payload)
		}
		contract.Blocks = append(contract.Blocks, ColumnPartLayoutContractBlock{
			FirstRow:      block.Descriptor.FirstRow,
			RowCount:      block.Descriptor.RowCount,
			FirstGranule:  block.Descriptor.FirstGranule,
			LastGranule:   block.Descriptor.LastGranule,
			Encoding:      block.Descriptor.Encoding,
			Compression:   block.Descriptor.Compression,
			PayloadCRC32:  payloadCRC32,
			RawBytes:      block.Descriptor.RawBytes,
			StoredBytes:   block.Descriptor.StoredBytes,
			PayloadOffset: payloadOffset,
			PayloadLength: payloadLength,
			NullCount:     block.Granule.NullCount,
			DefaultCount:  block.Granule.DefaultCount,
		})
		if !offsetsList {
			payloadOffset += block.Descriptor.StoredBytes
		}
	}
	return contract, nil
}

func (s columnPartImageSectionData) payloadChecksum() uint32 {
	if len(s.chunks) == 0 {
		return crc.Checksum(s.data)
	}
	return crc.ChecksumParts(s.chunks...)
}

type columnPartContractLayout struct {
	elementSize       int
	alignment         int
	endian            ColumnPartLayoutEndian
	lengthMultiple    int
	bytesPerRow       int
	logicalBitsPerRow int
	direct            bool
	streaming         bool
	stats             bool
	pruning           bool
}

func columnPartContractLayoutForBlocks(logicalType string, sectionDef ColumnDefinition, blocks []ColumnBlock) columnPartContractLayout {
	base := physicalColumnLayoutForContract(logicalType, sectionDef)
	if len(blocks) == 0 {
		return base
	}
	scalarInt64 := logicalType == "int64" && sectionDef.Type == ColumnTypeInt64 && sectionDef.FixedWidthElements == 0
	direct := base.direct
	streaming := base.streaming
	allScalarInt64Streamable := scalarInt64 && (base.streaming || base.direct)
	stats := base.stats
	pruning := base.pruning
	for _, block := range blocks {
		blockDef := sectionDef
		blockDef.Encoding = block.Descriptor.Encoding
		blockDef.Compression = block.Descriptor.Compression
		bl := physicalColumnLayoutForContract(logicalType, blockDef)
		if block.Descriptor.Encoding != sectionDef.Encoding || block.Descriptor.Compression != CompressionNone {
			direct = false
		} else {
			direct = direct && bl.direct
		}
		blockStreaming := bl.streaming
		if scalarInt64 && bl.direct {
			// Uncompressed raw_int64 blocks are also streamable via Int64Cursor
			// when combined with compressed or heterogeneous int64 blocks under
			// AutoCodec, while keeping DirectViewCertified false.
			blockStreaming = true
		}
		streaming = streaming && blockStreaming
		allScalarInt64Streamable = allScalarInt64Streamable && blockStreaming
		stats = stats && bl.stats
		pruning = pruning && bl.pruning
	}
	if !direct && allScalarInt64Streamable {
		streaming = true
	}
	base.direct = direct
	base.streaming = streaming
	base.stats = stats
	base.pruning = pruning
	return base
}

func physicalColumnLayoutForContract(logicalType string, def ColumnDefinition) columnPartContractLayout {
	switch def.Encoding {
	case EncodingRawInt64:
		scalarInt64 := logicalType == "int64" && def.Type == ColumnTypeInt64 && def.FixedWidthElements == 0
		direct := def.Compression == CompressionNone && scalarInt64
		streaming := scalarInt64 && !direct
		return columnPartContractLayout{elementSize: 8, alignment: 8, endian: ColumnPartLayoutEndianLittle, lengthMultiple: 8, direct: direct, streaming: streaming, stats: scalarInt64, pruning: scalarInt64}
	case EncodingRawFloat32:
		direct := def.Compression == CompressionNone && logicalType == "float32" && def.Type == ColumnTypeFloat32 && def.FixedWidthElements == 0
		return columnPartContractLayout{elementSize: 4, alignment: 4, endian: ColumnPartLayoutEndianLittle, lengthMultiple: 4, direct: direct}
	case EncodingRawFloat64:
		direct := def.Compression == CompressionNone && logicalType == "double" && def.Type == ColumnTypeFloat64 && def.FixedWidthElements == 0
		return columnPartContractLayout{elementSize: 8, alignment: 8, endian: ColumnPartLayoutEndianLittle, lengthMultiple: 8, direct: direct}
	case EncodingRawInt8, EncodingRawUint8, EncodingRawInt16, EncodingRawUint16, EncodingRawInt32, EncodingRawUint32, EncodingRawUint64, EncodingRawFloat16, EncodingRawBFloat16:
		width := rawScalarWidthForColumnType(def.Type)
		if width == 0 || rawScalarEncodingForColumnType(def.Type) != def.Encoding {
			return columnPartContractLayout{endian: ColumnPartLayoutEndianNone}
		}
		direct := def.Compression == CompressionNone && logicalType == string(def.Type) && def.FixedWidthElements == 0
		statsPruning := logicalType == string(def.Type) && def.FixedWidthElements == 0 && integerStatsPayloadColumnType(def.Type)
		return columnPartContractLayout{elementSize: width, alignment: width, endian: ColumnPartLayoutEndianLittle, lengthMultiple: width, direct: direct, stats: statsPruning, pruning: statsPruning}
	case EncodingRawFloat32Vector:
		direct := def.Compression == CompressionNone && logicalType == "float32_vector" && def.Type == ColumnTypeFloat32Vector && def.FixedWidthElements > 0
		return columnPartContractLayout{elementSize: 4, alignment: 4, endian: ColumnPartLayoutEndianLittle, lengthMultiple: 4, direct: direct, stats: direct, pruning: direct}
	case EncodingRawUint8Vector, EncodingRawInt8Vector, EncodingRawUint16Vector, EncodingRawInt16Vector, EncodingRawUint32Vector, EncodingRawInt32Vector, EncodingRawUint64Vector, EncodingRawInt64Vector, EncodingRawFloat16Vector, EncodingRawBFloat16Vector, EncodingRawFloat64Vector:
		width, ok := DenseFixedWidthVectorElementWidth(def.Type)
		wantEncoding, encOK := DenseFixedWidthVectorEncoding(def.Type)
		if !ok || !encOK || def.Encoding != wantEncoding || def.FixedWidthElements <= 0 {
			return columnPartContractLayout{endian: ColumnPartLayoutEndianNone}
		}
		bytesPerRow, err := checkedMulInt(def.FixedWidthElements, width, "layout contract dense vector row bytes")
		if err != nil {
			return columnPartContractLayout{endian: ColumnPartLayoutEndianNone}
		}
		logicalBitsPerRow, err := checkedMulInt(bytesPerRow, 8, "layout contract dense vector logical bits")
		if err != nil {
			return columnPartContractLayout{endian: ColumnPartLayoutEndianNone}
		}
		direct := def.Compression == CompressionNone && logicalType == string(def.Type)
		return columnPartContractLayout{elementSize: width, alignment: width, endian: ColumnPartLayoutEndianLittle, lengthMultiple: width, bytesPerRow: bytesPerRow, logicalBitsPerRow: logicalBitsPerRow, direct: direct}
	case EncodingRawFixedBytes:
		if def.Type != ColumnTypeFixedBytes || def.FixedWidthElements <= 0 || def.BitsPerElement != 0 {
			return columnPartContractLayout{endian: ColumnPartLayoutEndianNone}
		}
		logicalBitsPerRow, err := checkedMulInt(def.FixedWidthElements, 8, "layout contract fixed-bytes logical bits")
		if err != nil {
			return columnPartContractLayout{endian: ColumnPartLayoutEndianNone}
		}
		direct := def.Compression == CompressionNone && logicalType == "byte_vector"
		return columnPartContractLayout{elementSize: 1, alignment: 1, endian: ColumnPartLayoutEndianLittle, lengthMultiple: 1, bytesPerRow: def.FixedWidthElements, logicalBitsPerRow: logicalBitsPerRow, direct: direct}
	case EncodingRawPackedBitVector, EncodingRawPackedUint2Vector, EncodingRawPackedUint4Vector:
		bitsPerElement, ok := PackedUintEncodingBits(def.Encoding)
		wantEncoding, encOK := PackedUintVectorEncoding(def.Type)
		if !ok || !encOK || def.Encoding != wantEncoding || def.FixedWidthElements <= 0 || def.BitsPerElement != bitsPerElement {
			return columnPartContractLayout{endian: ColumnPartLayoutEndianNone}
		}
		rowBytes, err := PackedUintRowBytes(def.FixedWidthElements, bitsPerElement)
		if err != nil {
			return columnPartContractLayout{endian: ColumnPartLayoutEndianNone}
		}
		logicalBitsPerRow, err := checkedMulInt(def.FixedWidthElements, bitsPerElement, "layout contract packed logical bits")
		if err != nil {
			return columnPartContractLayout{endian: ColumnPartLayoutEndianNone}
		}
		direct := def.Compression == CompressionNone && logicalType == string(def.Type)
		return columnPartContractLayout{elementSize: 1, alignment: 1, endian: ColumnPartLayoutEndianLittle, lengthMultiple: 1, bytesPerRow: rowBytes, logicalBitsPerRow: logicalBitsPerRow, direct: direct}
	case EncodingRawUint32Dense:
		// adjacency_list payload bytes are little-endian dense uint32, but certified
		// adjacency direct views are deferred to #1901 for the active #1886 stack.
		return columnPartContractLayout{elementSize: 4, alignment: 4, endian: ColumnPartLayoutEndianLittle, lengthMultiple: 4}
	case EncodingRawUint32OffsetsList:
		// The primitive is sectioned into uint64 offsets and uint32 values. The
		// shared element identity is the value width; direct-view validation checks
		// offsets-section (8-byte) and values-section (4-byte) alignment separately.
		direct := def.Compression == CompressionNone && def.FixedWidthElements == 0 && ((logicalType == "uint32_list" && def.Type == ColumnTypeUint32List) || (logicalType == "string_list" && def.Type == ColumnTypeStringList) || (logicalType == "adjacency_list" && def.Type == ColumnTypeAdjacencyList))
		return columnPartContractLayout{elementSize: 4, alignment: 4, endian: ColumnPartLayoutEndianLittle, lengthMultiple: 4, direct: direct}
	case EncodingRawBytesOffsets:
		// The bytes primitive is sectioned into uint64 offsets and uninterpreted
		// payload bytes. Direct-view validation checks offsets-section alignment;
		// values are byte-aligned and never reinterpreted as text.
		direct := def.Compression == CompressionNone && def.FixedWidthElements == 0 && logicalType == "bytes" && def.Type == ColumnTypeBytes
		return columnPartContractLayout{elementSize: 1, alignment: 1, endian: ColumnPartLayoutEndianLittle, lengthMultiple: 1, direct: direct}
	case EncodingDeltaVarint, EncodingDoubleDeltaVarint, EncodingDeltaBitpack, EncodingFORBitpack:
		streaming := logicalType == "int64"
		statsPruning := streaming
		return columnPartContractLayout{endian: ColumnPartLayoutEndianCodecDefined, streaming: streaming, stats: statsPruning, pruning: statsPruning}
	case EncodingInt64RLE:
		streaming := logicalType == "int64" && def.Type == ColumnTypeInt64
		statsPruning := streaming
		return columnPartContractLayout{endian: ColumnPartLayoutEndianCodecDefined, streaming: streaming, stats: statsPruning, pruning: statsPruning}
	case EncodingPCO:
		streaming := logicalType == "int64" && def.Type == ColumnTypeInt64
		statsPruning := (logicalType == "int64" && def.Type == ColumnTypeInt64) ||
			(logicalType == string(def.Type) && def.FixedWidthElements == 0 && (def.Type == ColumnTypeInt32 || def.Type == ColumnTypeUint32))
		return columnPartContractLayout{endian: ColumnPartLayoutEndianCodecDefined, streaming: streaming, stats: statsPruning, pruning: statsPruning}
	case EncodingByteSplitFloat32Vector, EncodingByteSplitFloat16Vector, EncodingByteSplitBFloat16Vector:
		return columnPartContractLayout{endian: ColumnPartLayoutEndianCodecDefined}
	case EncodingBoolBitpackRLE:
		streaming := logicalType == "bool"
		return columnPartContractLayout{endian: ColumnPartLayoutEndianCodecDefined, streaming: streaming, stats: streaming && def.Compression == CompressionNone}
	case EncodingLowCardinalityUint32:
		streaming := logicalType == "string"
		statsPruning := streaming && def.Compression == CompressionNone
		return columnPartContractLayout{endian: ColumnPartLayoutEndianCodecDefined, streaming: streaming, stats: statsPruning, pruning: statsPruning}
	case EncodingUint32PFOR:
		return columnPartContractLayout{endian: ColumnPartLayoutEndianCodecDefined}
	case EncodingNullableInt64:
		return columnPartContractLayout{endian: ColumnPartLayoutEndianCodecDefined}
	default:
		return columnPartContractLayout{endian: ColumnPartLayoutEndianNone}
	}
}

const legacyMixedScalarInt64LayoutContractVersion uint16 = 2

// legacyV2MixedScalarInt64StreamingFallback identifies the exact legacy
// version-2 layout contract condition where pre-#1746 writers persisted
// StreamingCertified=false for mixed scalar Int64 columns combining at least
// one uncompressed EncodingRawInt64 block with at least one streamable
// non-raw/compressed Int64 block (excluding compressed raw_int64 sections,
// which pre-#1746 writers already certified with StreamingCertified=true).
func legacyV2MixedScalarInt64StreamingFallback(contractVersion uint16, logicalType string, sectionDef ColumnDefinition, blocks []ColumnBlock, expectedLayout columnPartContractLayout) bool {
	if contractVersion != legacyMixedScalarInt64LayoutContractVersion {
		return false
	}
	if logicalType != "int64" || sectionDef.Type != ColumnTypeInt64 || sectionDef.FixedWidthElements != 0 {
		return false
	}
	if expectedLayout.direct || !expectedLayout.streaming || len(blocks) == 0 {
		return false
	}
	if sectionDef.Encoding == EncodingRawInt64 && sectionDef.Compression != CompressionNone {
		return false
	}
	hasUncompressedRaw := false
	hasStreamableNonDirect := false
	for _, block := range blocks {
		if block.Descriptor.Encoding == EncodingRawInt64 && block.Descriptor.Compression == CompressionNone {
			hasUncompressedRaw = true
			continue
		}
		blockDef := sectionDef
		blockDef.Encoding = block.Descriptor.Encoding
		blockDef.Compression = block.Descriptor.Compression
		if physicalColumnLayoutForContract(logicalType, blockDef).streaming {
			hasStreamableNonDirect = true
		}
	}
	return hasUncompressedRaw && hasStreamableNonDirect
}

type layoutContractCertifyDictContext struct {
	contractVersion uint16
	dictIndexHeader ColumnPartLayoutContractSection
	hasDictSection  bool
	dictSection     ColumnPartImageSection
	dictSectionErr  error
	hasDictRaw      bool
	dictRaw         []byte
	dictIndexInfo   layoutContractIndexedDictInfo
}

func certifyLayoutContractColumnDictionary(colName string, contract ColumnPartLayoutContractColumn, dictCtx layoutContractCertifyDictContext, verifyChecksums bool, isStringList bool) error {
	if !dictCtx.hasDictSection {
		if contract.DictionarySection != (ColumnPartLayoutContractSection{}) || (!isStringList && (contract.StreamingCertified || contract.PruningCertified || contract.StatsCertified)) {
			return fmt.Errorf("typedcolumn: layout contract column %s dictionary identity: %w", colName, dictCtx.dictSectionErr)
		}
		return nil
	}
	if dictCtx.contractVersion >= ColumnPartLayoutContractVersion && dictCtx.hasDictRaw && dictCtx.dictIndexInfo.isIndexedV2 {
		entry, ok := dictCtx.dictIndexInfo.entries[colName]
		if !ok {
			if contract.DictionarySection != (ColumnPartLayoutContractSection{}) || (!isStringList && (contract.StreamingCertified || contract.PruningCertified || contract.StatsCertified)) {
				return fmt.Errorf("typedcolumn: layout contract column %s dictionary section present for column absent from indexed dictionary table", colName)
			}
			return nil
		}
		wantOffset := dictCtx.dictSection.Offset + entry.offset
		wantLength := entry.compressedLen
		if contract.DictionarySection.Offset != wantOffset || contract.DictionarySection.Length != wantLength {
			return fmt.Errorf("typedcolumn: layout contract column %s dictionary section offset/length=(%d,%d) want (%d,%d)", colName, contract.DictionarySection.Offset, contract.DictionarySection.Length, wantOffset, wantLength)
		}
		if verifyChecksums {
			var blockRaw []byte
			if entry.compressedLen > 0 {
				blockRaw = dictCtx.dictRaw[entry.offset : entry.offset+entry.compressedLen]
			}
			if got := crc.Checksum(blockRaw); got != contract.DictionarySection.Checksum {
				return fmt.Errorf("typedcolumn: layout contract column %s dictionary checksum=%08x want %08x", colName, got, contract.DictionarySection.Checksum)
			}
		}
		return nil
	}
	if dictCtx.contractVersion >= ColumnPartLayoutContractVersion && !dictCtx.hasDictRaw && dictCtx.dictIndexHeader != (ColumnPartLayoutContractSection{}) {
		if contract.DictionarySection == (ColumnPartLayoutContractSection{}) {
			if !isStringList && (contract.StreamingCertified || contract.PruningCertified || contract.StatsCertified) {
				return fmt.Errorf("typedcolumn: layout contract column %s missing dictionary section for certified capability flags", colName)
			}
			return nil
		}
		dataStart := dictCtx.dictSection.Offset + dictCtx.dictIndexHeader.Length
		dataEnd := dictCtx.dictSection.Offset + dictCtx.dictSection.Length
		if contract.DictionarySection.Offset < dataStart || contract.DictionarySection.Length < 0 || contract.DictionarySection.Offset > dataEnd || contract.DictionarySection.Length > dataEnd-contract.DictionarySection.Offset {
			return fmt.Errorf("typedcolumn: layout contract column %s dictionary section offset/length=(%d,%d) outside indexed dictionaries payload=[%d:%d]", colName, contract.DictionarySection.Offset, contract.DictionarySection.Length, dataStart, dataEnd)
		}
		return nil
	}
	if contract.DictionarySection.Offset != dictCtx.dictSection.Offset || contract.DictionarySection.Length != dictCtx.dictSection.Length {
		return fmt.Errorf("typedcolumn: layout contract column %s dictionary section offset/length=(%d,%d) want (%d,%d)", colName, contract.DictionarySection.Offset, contract.DictionarySection.Length, dictCtx.dictSection.Offset, dictCtx.dictSection.Length)
	}
	if dictCtx.hasDictRaw {
		return certifyLayoutContractSection("column "+colName+" dictionary", contract.DictionarySection, dictCtx.dictSection, dictCtx.dictRaw, verifyChecksums)
	}
	return nil
}

func certifyLayoutContractColumn(image ColumnPartImage, desc ColumnPartDescriptor, columnDesc ColumnPartColumnDescriptor, column ColumnPartColumn, contract ColumnPartLayoutContractColumn, dictCtx layoutContractCertifyDictContext, verifyChecksums bool) (ColumnPartLayoutContractColumn, error) {
	if contract.Encoding == EncodingRawUint32OffsetsList || column.Definition.Encoding == EncodingRawUint32OffsetsList {
		return contract, certifyLayoutContractOffsetsListColumn(image, desc, columnDesc, column, contract, dictCtx, verifyChecksums)
	}
	if contract.Encoding == EncodingRawBytesOffsets || column.Definition.Encoding == EncodingRawBytesOffsets {
		return contract, certifyLayoutContractBytesColumn(image, desc, columnDesc, column, contract, verifyChecksums)
	}
	section, ok := image.columnDataSection(columnDesc.Name)
	if !ok {
		return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract column %s missing image section", columnDesc.Name)
	}
	var sectionRaw []byte
	if section.Offset >= 0 && section.Length >= 0 && section.Offset <= len(image.Bytes)-section.Length {
		sectionRaw = image.sectionBytes(section)
	}
	if err := certifyLayoutContractSection("column "+columnDesc.Name, contract.Section, section, sectionRaw, verifyChecksums); err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	if contract.Type != columnDesc.Type || contract.Type != column.Definition.Type {
		return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract column %s type=%s descriptor=%s definition=%s", columnDesc.Name, contract.Type, columnDesc.Type, column.Definition.Type)
	}
	if contract.Encoding != section.Encoding || contract.Compression != section.Compression {
		return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract column %s encoding=%s compression=%s want section encoding=%s compression=%s", columnDesc.Name, contract.Encoding, contract.Compression, section.Encoding, section.Compression)
	}
	if contract.FixedWidthElements != column.Definition.FixedWidthElements || contract.FixedWidthElements != columnDesc.FixedWidthElements {
		return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract column %s fixed_width_elements=%d want %d", columnDesc.Name, contract.FixedWidthElements, column.Definition.FixedWidthElements)
	}
	if contract.BitsPerElement != column.Definition.BitsPerElement || contract.BitsPerElement != columnDesc.BitsPerElement {
		return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract column %s bits_per_element=%d want %d", columnDesc.Name, contract.BitsPerElement, column.Definition.BitsPerElement)
	}
	if contract.Rows != desc.RowCount || section.Rows != desc.RowCount {
		return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract column %s rows=%d section_rows=%d descriptor_rows=%d", columnDesc.Name, contract.Rows, section.Rows, desc.RowCount)
	}
	if len(contract.Blocks) != len(column.Blocks) || len(contract.Blocks) != len(columnDesc.Blocks) {
		return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract column %s blocks=%d descriptor=%d", columnDesc.Name, len(contract.Blocks), len(column.Blocks))
	}
	expectedDef := column.Definition
	expectedDef.Encoding = contract.Encoding
	expectedDef.Compression = contract.Compression
	expectedLayout := columnPartContractLayoutForBlocks(contract.LogicalType, expectedDef, column.Blocks)
	if contract.Dictionary && contract.DictionarySection == (ColumnPartLayoutContractSection{}) {
		expectedLayout.streaming = false
		expectedLayout.stats = false
		expectedLayout.pruning = false
	}
	if contract.ElementSize != expectedLayout.elementSize || contract.Alignment != expectedLayout.alignment || contract.Endian != expectedLayout.endian || contract.LengthMultiple != expectedLayout.lengthMultiple || contract.BytesPerRow != expectedLayout.bytesPerRow || contract.LogicalBitsPerRow != expectedLayout.logicalBitsPerRow {
		return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract column %s element/alignment/endian/length/row=(%d,%d,%s,%d,%d,%d) want (%d,%d,%s,%d,%d,%d)", columnDesc.Name, contract.ElementSize, contract.Alignment, contract.Endian, contract.LengthMultiple, contract.BytesPerRow, contract.LogicalBitsPerRow, expectedLayout.elementSize, expectedLayout.alignment, expectedLayout.endian, expectedLayout.lengthMultiple, expectedLayout.bytesPerRow, expectedLayout.logicalBitsPerRow)
	}
	effectiveStreaming := contract.StreamingCertified
	if !contract.StreamingCertified && legacyV2MixedScalarInt64StreamingFallback(dictCtx.contractVersion, contract.LogicalType, expectedDef, column.Blocks, expectedLayout) {
		effectiveStreaming = true
	}
	if contract.DirectViewCertified != expectedLayout.direct || effectiveStreaming != expectedLayout.streaming || contract.StatsCertified != expectedLayout.stats || contract.PruningCertified != expectedLayout.pruning {
		return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract column %s capability flags direct=%v streaming=%v stats=%v pruning=%v want direct=%v streaming=%v stats=%v pruning=%v", columnDesc.Name, contract.DirectViewCertified, contract.StreamingCertified, contract.StatsCertified, contract.PruningCertified, expectedLayout.direct, expectedLayout.streaming, expectedLayout.stats, expectedLayout.pruning)
	}
	contract.StreamingCertified = effectiveStreaming
	if contract.Dictionary != (column.Definition.Type == ColumnTypeLowCardinalityCode) {
		return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract column %s dictionary=%v type=%s", columnDesc.Name, contract.Dictionary, column.Definition.Type)
	}
	if contract.DictionaryOrdered && contract.DictionaryCollation == "" {
		return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract column %s dictionary order requires collation", columnDesc.Name)
	}
	if contract.Dictionary {
		if err := certifyLayoutContractColumnDictionary(columnDesc.Name, contract, dictCtx, verifyChecksums, false); err != nil {
			return ColumnPartLayoutContractColumn{}, err
		}
	}
	payloadOffset := section.Offset
	nullCount := 0
	defaultCount := 0
	for i, block := range column.Blocks {
		if err := certifyLayoutContractBlock(columnDesc.Name, i, dictCtx.contractVersion, contract, section, sectionRaw, block, contract.Blocks[i], payloadOffset, verifyChecksums); err != nil {
			return ColumnPartLayoutContractColumn{}, err
		}
		payloadOffset += block.Descriptor.StoredBytes
		nullCount += block.Granule.NullCount
		defaultCount += block.Granule.DefaultCount
	}
	if payloadOffset != section.Offset+section.Length {
		return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract column %s consumed=%d section=%d", columnDesc.Name, payloadOffset-section.Offset, section.Length)
	}
	if contract.NullCount != nullCount || contract.DefaultCount != defaultCount {
		return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract column %s null/default counts=(%d,%d) want (%d,%d)", columnDesc.Name, contract.NullCount, contract.DefaultCount, nullCount, defaultCount)
	}
	if contract.NullMaskPresent != (nullCount > 0) || contract.DefaultMaskPresent != (defaultCount > 0) {
		return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract column %s null/default mask flags=(%v,%v) want (%v,%v)", columnDesc.Name, contract.NullMaskPresent, contract.DefaultMaskPresent, nullCount > 0, defaultCount > 0)
	}
	if contract.DirectViewCertified {
		if nullCount != 0 || defaultCount != 0 || contract.NullMaskPresent || contract.DefaultMaskPresent {
			return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract column %s direct-view null/default counts=(%d,%d) mask_flags=(%v,%v)", columnDesc.Name, nullCount, defaultCount, contract.NullMaskPresent, contract.DefaultMaskPresent)
		}
	}
	return contract, nil
}

func certifyLayoutContractOffsetsListColumn(image ColumnPartImage, desc ColumnPartDescriptor, columnDesc ColumnPartColumnDescriptor, column ColumnPartColumn, contract ColumnPartLayoutContractColumn, dictCtx layoutContractCertifyDictContext, verifyChecksums bool) error {
	offsetsSection, valuesSection, ok := image.columnOffsetsListSections(columnDesc.Name)
	if !ok {
		return fmt.Errorf("typedcolumn: layout contract column %s missing offsets-list image sections", columnDesc.Name)
	}
	if contract.Type != columnDesc.Type || contract.Type != column.Definition.Type || (contract.Type != ColumnTypeUint32List && contract.Type != ColumnTypeStringList && contract.Type != ColumnTypeAdjacencyList) {
		return fmt.Errorf("typedcolumn: layout contract column %s offsets-list type=%s descriptor=%s definition=%s", columnDesc.Name, contract.Type, columnDesc.Type, column.Definition.Type)
	}
	if contract.Encoding != EncodingRawUint32OffsetsList || column.Definition.Encoding != EncodingRawUint32OffsetsList || offsetsSection.Encoding != EncodingRawUint32OffsetsList || valuesSection.Encoding != EncodingRawUint32OffsetsList {
		return fmt.Errorf("typedcolumn: layout contract column %s offsets-list encoding contract=%s definition=%s offsets=%s values=%s", columnDesc.Name, contract.Encoding, column.Definition.Encoding, offsetsSection.Encoding, valuesSection.Encoding)
	}
	if contract.Compression != CompressionNone || column.Definition.Compression != CompressionNone || offsetsSection.Compression != CompressionNone || valuesSection.Compression != CompressionNone {
		return fmt.Errorf("typedcolumn: layout contract column %s offsets-list compression contract=%s definition=%s offsets=%s values=%s", columnDesc.Name, contract.Compression, column.Definition.Compression, offsetsSection.Compression, valuesSection.Compression)
	}
	if contract.FixedWidthElements != 0 || column.Definition.FixedWidthElements != 0 || columnDesc.FixedWidthElements != 0 {
		return fmt.Errorf("typedcolumn: layout contract column %s offsets-list fixed_width_elements=(%d,%d,%d) want 0", columnDesc.Name, contract.FixedWidthElements, column.Definition.FixedWidthElements, columnDesc.FixedWidthElements)
	}
	if contract.Rows != desc.RowCount || offsetsSection.Rows != desc.RowCount || valuesSection.Rows != desc.RowCount {
		return fmt.Errorf("typedcolumn: layout contract column %s offsets-list rows=%d offsets_rows=%d values_rows=%d descriptor_rows=%d", columnDesc.Name, contract.Rows, offsetsSection.Rows, valuesSection.Rows, desc.RowCount)
	}
	expectedLayout := physicalColumnLayoutForContract(contract.LogicalType, column.Definition)
	if contract.ElementSize != expectedLayout.elementSize || contract.Alignment != expectedLayout.alignment || contract.Endian != expectedLayout.endian || contract.LengthMultiple != expectedLayout.lengthMultiple {
		return fmt.Errorf("typedcolumn: layout contract column %s offsets-list element/alignment/endian/length=(%d,%d,%s,%d) want (%d,%d,%s,%d)", columnDesc.Name, contract.ElementSize, contract.Alignment, contract.Endian, contract.LengthMultiple, expectedLayout.elementSize, expectedLayout.alignment, expectedLayout.endian, expectedLayout.lengthMultiple)
	}
	if contract.DirectViewCertified != expectedLayout.direct || contract.StreamingCertified != expectedLayout.streaming || contract.StatsCertified != expectedLayout.stats || contract.PruningCertified != expectedLayout.pruning {
		return fmt.Errorf("typedcolumn: layout contract column %s offsets-list capability flags direct=%v streaming=%v stats=%v pruning=%v want direct=%v streaming=%v stats=%v pruning=%v", columnDesc.Name, contract.DirectViewCertified, contract.StreamingCertified, contract.StatsCertified, contract.PruningCertified, expectedLayout.direct, expectedLayout.streaming, expectedLayout.stats, expectedLayout.pruning)
	}
	if contract.Type == ColumnTypeStringList {
		if !contract.Dictionary {
			return fmt.Errorf("typedcolumn: layout contract column %s string_list missing dictionary flag", columnDesc.Name)
		}
		if contract.DictionaryOrdered && contract.DictionaryCollation == "" {
			return fmt.Errorf("typedcolumn: layout contract column %s dictionary order requires collation", columnDesc.Name)
		}
		if err := certifyLayoutContractColumnDictionary(columnDesc.Name, contract, dictCtx, verifyChecksums, true); err != nil {
			return err
		}
	} else if contract.Dictionary || contract.DictionarySection != (ColumnPartLayoutContractSection{}) {
		return fmt.Errorf("typedcolumn: layout contract column %s offsets-list dictionary metadata present", columnDesc.Name)
	}
	if err := certifyLayoutContractSection("column "+columnDesc.Name+" offsets", contract.OffsetsSection, offsetsSection, image.sectionBytes(offsetsSection), verifyChecksums); err != nil {
		return err
	}
	if err := certifyLayoutContractSection("column "+columnDesc.Name+" values", contract.ValuesSection, valuesSection, image.sectionBytes(valuesSection), verifyChecksums); err != nil {
		return err
	}
	if contract.OffsetsBytes != offsetsSection.Length || contract.ValuesBytes != valuesSection.Length {
		return fmt.Errorf("typedcolumn: layout contract column %s offsets-list bytes offsets=%d/%d values=%d/%d", columnDesc.Name, contract.OffsetsBytes, offsetsSection.Length, contract.ValuesBytes, valuesSection.Length)
	}
	if len(contract.Blocks) != len(column.Blocks) || len(contract.Blocks) != len(columnDesc.Blocks) {
		return fmt.Errorf("typedcolumn: layout contract column %s offsets-list blocks=%d descriptor=%d", columnDesc.Name, len(contract.Blocks), len(column.Blocks))
	}
	expectedOffsetCount, err := checkedAddInt(desc.RowCount, 1, "layout contract offsets-list global offset count")
	if err != nil {
		return err
	}
	expectedOffsetsBytes, err := checkedMulInt(expectedOffsetCount, 8, "layout contract offsets-list global offsets bytes")
	if err != nil {
		return err
	}
	valuesBytes := 0
	nullCount := 0
	defaultCount := 0
	for i, block := range column.Blocks {
		certified := contract.Blocks[i]
		want := block.Descriptor
		if certified.FirstRow != want.FirstRow || certified.RowCount != want.RowCount || certified.FirstGranule != want.FirstGranule || certified.LastGranule != want.LastGranule {
			return fmt.Errorf("typedcolumn: layout contract column %s block %d row span=(%d,%d,%d,%d) want (%d,%d,%d,%d)", columnDesc.Name, i, certified.FirstRow, certified.RowCount, certified.FirstGranule, certified.LastGranule, want.FirstRow, want.RowCount, want.FirstGranule, want.LastGranule)
		}
		if certified.Encoding != want.Encoding || certified.Compression != want.Compression || certified.RawBytes != want.RawBytes || certified.StoredBytes != want.StoredBytes {
			return fmt.Errorf("typedcolumn: layout contract column %s block %d encoding/compression/raw/stored=(%s,%s,%d,%d) want (%s,%s,%d,%d)", columnDesc.Name, i, certified.Encoding, certified.Compression, certified.RawBytes, certified.StoredBytes, want.Encoding, want.Compression, want.RawBytes, want.StoredBytes)
		}
		if certified.PayloadOffset != 0 || certified.PayloadLength != 0 || certified.PayloadCRC32 != 0 {
			return fmt.Errorf("typedcolumn: layout contract column %s block %d offsets-list payload offset/length/crc=(%d,%d,%08x) want (0,0,0)", columnDesc.Name, i, certified.PayloadOffset, certified.PayloadLength, certified.PayloadCRC32)
		}
		_, blockValuesBytes, err := RawUint32OffsetsListBlockPayloadBytes(block.Descriptor.RowCount, block.Descriptor.StoredBytes)
		if err != nil {
			return err
		}
		valuesBytes += blockValuesBytes
		nullCount += block.Granule.NullCount
		defaultCount += block.Granule.DefaultCount
		if certified.NullCount != block.Granule.NullCount || certified.DefaultCount != block.Granule.DefaultCount {
			return fmt.Errorf("typedcolumn: layout contract column %s block %d null/default=(%d,%d) want (%d,%d)", columnDesc.Name, i, certified.NullCount, certified.DefaultCount, block.Granule.NullCount, block.Granule.DefaultCount)
		}
	}
	if expectedOffsetsBytes != offsetsSection.Length || valuesBytes != valuesSection.Length {
		return fmt.Errorf("typedcolumn: layout contract column %s offsets-list consumed offsets=%d/%d values=%d/%d", columnDesc.Name, expectedOffsetsBytes, offsetsSection.Length, valuesBytes, valuesSection.Length)
	}
	if contract.NullCount != nullCount || contract.DefaultCount != defaultCount || contract.NullMaskPresent || contract.DefaultMaskPresent || nullCount != 0 || defaultCount != 0 {
		return fmt.Errorf("typedcolumn: layout contract column %s offsets-list null/default counts=(%d,%d) flags=(%v,%v)", columnDesc.Name, contract.NullCount, contract.DefaultCount, contract.NullMaskPresent, contract.DefaultMaskPresent)
	}
	if contract.DirectViewCertified {
		if contract.Endian != ColumnPartLayoutEndianLittle || contract.Compression != CompressionNone {
			return fmt.Errorf("typedcolumn: layout contract column %s offsets-list direct-view endian/compression=(%s,%s)", columnDesc.Name, contract.Endian, contract.Compression)
		}
		if offsetsSection.Offset%8 != 0 || valuesSection.Offset%4 != 0 {
			return fmt.Errorf("typedcolumn: layout contract column %s offsets-list direct-view alignment offsets=%d values=%d", columnDesc.Name, offsetsSection.Offset, valuesSection.Offset)
		}
		if offsetsSection.Length != expectedOffsetsBytes || valuesSection.Length%4 != 0 {
			return fmt.Errorf("typedcolumn: layout contract column %s offsets-list direct-view length offsets=%d/%d values=%d", columnDesc.Name, offsetsSection.Length, expectedOffsetsBytes, valuesSection.Length)
		}
	}
	return nil
}

func certifyLayoutContractBytesColumn(image ColumnPartImage, desc ColumnPartDescriptor, columnDesc ColumnPartColumnDescriptor, column ColumnPartColumn, contract ColumnPartLayoutContractColumn, verifyChecksums bool) error {
	offsetsSection, valuesSection, ok := image.columnOffsetsListSections(columnDesc.Name)
	if !ok {
		return fmt.Errorf("typedcolumn: layout contract column %s missing bytes image sections", columnDesc.Name)
	}
	if contract.Type != columnDesc.Type || contract.Type != column.Definition.Type || contract.Type != ColumnTypeBytes {
		return fmt.Errorf("typedcolumn: layout contract column %s bytes type=%s descriptor=%s definition=%s", columnDesc.Name, contract.Type, columnDesc.Type, column.Definition.Type)
	}
	if contract.Encoding != EncodingRawBytesOffsets || column.Definition.Encoding != EncodingRawBytesOffsets || offsetsSection.Encoding != EncodingRawBytesOffsets || valuesSection.Encoding != EncodingRawBytesOffsets {
		return fmt.Errorf("typedcolumn: layout contract column %s bytes encoding contract=%s definition=%s offsets=%s values=%s", columnDesc.Name, contract.Encoding, column.Definition.Encoding, offsetsSection.Encoding, valuesSection.Encoding)
	}
	if contract.Compression != CompressionNone || column.Definition.Compression != CompressionNone || offsetsSection.Compression != CompressionNone || valuesSection.Compression != CompressionNone {
		return fmt.Errorf("typedcolumn: layout contract column %s bytes compression contract=%s definition=%s offsets=%s values=%s", columnDesc.Name, contract.Compression, column.Definition.Compression, offsetsSection.Compression, valuesSection.Compression)
	}
	if contract.FixedWidthElements != 0 || column.Definition.FixedWidthElements != 0 || columnDesc.FixedWidthElements != 0 {
		return fmt.Errorf("typedcolumn: layout contract column %s bytes fixed_width_elements=(%d,%d,%d) want 0", columnDesc.Name, contract.FixedWidthElements, column.Definition.FixedWidthElements, columnDesc.FixedWidthElements)
	}
	if contract.Rows != desc.RowCount || offsetsSection.Rows != desc.RowCount || valuesSection.Rows != desc.RowCount {
		return fmt.Errorf("typedcolumn: layout contract column %s bytes rows=%d offsets_rows=%d values_rows=%d descriptor_rows=%d", columnDesc.Name, contract.Rows, offsetsSection.Rows, valuesSection.Rows, desc.RowCount)
	}
	expectedLayout := physicalColumnLayoutForContract(contract.LogicalType, column.Definition)
	if contract.ElementSize != expectedLayout.elementSize || contract.Alignment != expectedLayout.alignment || contract.Endian != expectedLayout.endian || contract.LengthMultiple != expectedLayout.lengthMultiple {
		return fmt.Errorf("typedcolumn: layout contract column %s bytes element/alignment/endian/length=(%d,%d,%s,%d) want (%d,%d,%s,%d)", columnDesc.Name, contract.ElementSize, contract.Alignment, contract.Endian, contract.LengthMultiple, expectedLayout.elementSize, expectedLayout.alignment, expectedLayout.endian, expectedLayout.lengthMultiple)
	}
	if contract.DirectViewCertified != expectedLayout.direct || contract.StreamingCertified != expectedLayout.streaming || contract.StatsCertified != expectedLayout.stats || contract.PruningCertified != expectedLayout.pruning {
		return fmt.Errorf("typedcolumn: layout contract column %s bytes capability flags direct=%v streaming=%v stats=%v pruning=%v want direct=%v streaming=%v stats=%v pruning=%v", columnDesc.Name, contract.DirectViewCertified, contract.StreamingCertified, contract.StatsCertified, contract.PruningCertified, expectedLayout.direct, expectedLayout.streaming, expectedLayout.stats, expectedLayout.pruning)
	}
	if contract.Dictionary || contract.DictionarySection != (ColumnPartLayoutContractSection{}) {
		return fmt.Errorf("typedcolumn: layout contract column %s bytes dictionary metadata present", columnDesc.Name)
	}
	if err := certifyLayoutContractSection("column "+columnDesc.Name+" offsets", contract.OffsetsSection, offsetsSection, image.sectionBytes(offsetsSection), verifyChecksums); err != nil {
		return err
	}
	if err := certifyLayoutContractSection("column "+columnDesc.Name+" values", contract.ValuesSection, valuesSection, image.sectionBytes(valuesSection), verifyChecksums); err != nil {
		return err
	}
	if contract.OffsetsBytes != offsetsSection.Length || contract.ValuesBytes != valuesSection.Length {
		return fmt.Errorf("typedcolumn: layout contract column %s bytes bytes offsets=%d/%d values=%d/%d", columnDesc.Name, contract.OffsetsBytes, offsetsSection.Length, contract.ValuesBytes, valuesSection.Length)
	}
	if len(contract.Blocks) != len(column.Blocks) || len(contract.Blocks) != len(columnDesc.Blocks) {
		return fmt.Errorf("typedcolumn: layout contract column %s bytes blocks=%d descriptor=%d", columnDesc.Name, len(contract.Blocks), len(column.Blocks))
	}
	expectedOffsetCount, err := checkedAddInt(desc.RowCount, 1, "layout contract bytes global offset count")
	if err != nil {
		return err
	}
	expectedOffsetsBytes, err := checkedMulInt(expectedOffsetCount, 8, "layout contract bytes global offsets bytes")
	if err != nil {
		return err
	}
	valuesBytes := 0
	nullCount := 0
	defaultCount := 0
	for i, block := range column.Blocks {
		certified := contract.Blocks[i]
		want := block.Descriptor
		if certified.FirstRow != want.FirstRow || certified.RowCount != want.RowCount || certified.FirstGranule != want.FirstGranule || certified.LastGranule != want.LastGranule {
			return fmt.Errorf("typedcolumn: layout contract column %s block %d row span=(%d,%d,%d,%d) want (%d,%d,%d,%d)", columnDesc.Name, i, certified.FirstRow, certified.RowCount, certified.FirstGranule, certified.LastGranule, want.FirstRow, want.RowCount, want.FirstGranule, want.LastGranule)
		}
		if certified.Encoding != want.Encoding || certified.Compression != want.Compression || certified.RawBytes != want.RawBytes || certified.StoredBytes != want.StoredBytes {
			return fmt.Errorf("typedcolumn: layout contract column %s block %d encoding/compression/raw/stored=(%s,%s,%d,%d) want (%s,%s,%d,%d)", columnDesc.Name, i, certified.Encoding, certified.Compression, certified.RawBytes, certified.StoredBytes, want.Encoding, want.Compression, want.RawBytes, want.StoredBytes)
		}
		if certified.PayloadOffset != 0 || certified.PayloadLength != 0 || certified.PayloadCRC32 != 0 {
			return fmt.Errorf("typedcolumn: layout contract column %s block %d bytes payload offset/length/crc=(%d,%d,%08x) want (0,0,0)", columnDesc.Name, i, certified.PayloadOffset, certified.PayloadLength, certified.PayloadCRC32)
		}
		_, blockValuesBytes, err := RawBytesOffsetsBlockPayloadBytes(block.Descriptor.RowCount, block.Descriptor.StoredBytes)
		if err != nil {
			return err
		}
		valuesBytes += blockValuesBytes
		nullCount += block.Granule.NullCount
		defaultCount += block.Granule.DefaultCount
		if certified.NullCount != block.Granule.NullCount || certified.DefaultCount != block.Granule.DefaultCount {
			return fmt.Errorf("typedcolumn: layout contract column %s block %d null/default=(%d,%d) want (%d,%d)", columnDesc.Name, i, certified.NullCount, certified.DefaultCount, block.Granule.NullCount, block.Granule.DefaultCount)
		}
	}
	if expectedOffsetsBytes != offsetsSection.Length || valuesBytes != valuesSection.Length {
		return fmt.Errorf("typedcolumn: layout contract column %s bytes consumed offsets=%d/%d values=%d/%d", columnDesc.Name, expectedOffsetsBytes, offsetsSection.Length, valuesBytes, valuesSection.Length)
	}
	if contract.NullCount != nullCount || contract.DefaultCount != defaultCount || contract.NullMaskPresent || contract.DefaultMaskPresent || nullCount != 0 || defaultCount != 0 {
		return fmt.Errorf("typedcolumn: layout contract column %s bytes null/default counts=(%d,%d) flags=(%v,%v)", columnDesc.Name, contract.NullCount, contract.DefaultCount, contract.NullMaskPresent, contract.DefaultMaskPresent)
	}
	if contract.DirectViewCertified {
		if contract.Endian != ColumnPartLayoutEndianLittle || contract.Compression != CompressionNone {
			return fmt.Errorf("typedcolumn: layout contract column %s bytes direct-view endian/compression=(%s,%s)", columnDesc.Name, contract.Endian, contract.Compression)
		}
		if offsetsSection.Offset%8 != 0 {
			return fmt.Errorf("typedcolumn: layout contract column %s bytes direct-view offsets alignment=%d", columnDesc.Name, offsetsSection.Offset)
		}
		if offsetsSection.Length != expectedOffsetsBytes {
			return fmt.Errorf("typedcolumn: layout contract column %s bytes direct-view length offsets=%d/%d values=%d", columnDesc.Name, offsetsSection.Length, expectedOffsetsBytes, valuesSection.Length)
		}
	}
	return nil
}

func certifyLayoutContractBlock(column string, index int, contractVersion uint16, contract ColumnPartLayoutContractColumn, section ColumnPartImageSection, sectionRaw []byte, block ColumnBlock, certified ColumnPartLayoutContractBlock, expectedPayloadOffset int, verifyChecksums bool) error {
	want := block.Descriptor
	if certified.FirstRow != want.FirstRow || certified.RowCount != want.RowCount || certified.FirstGranule != want.FirstGranule || certified.LastGranule != want.LastGranule {
		return fmt.Errorf("typedcolumn: layout contract column %s block %d row span=(%d,%d,%d,%d) want (%d,%d,%d,%d)", column, index, certified.FirstRow, certified.RowCount, certified.FirstGranule, certified.LastGranule, want.FirstRow, want.RowCount, want.FirstGranule, want.LastGranule)
	}
	if certified.Encoding != want.Encoding || certified.Compression != want.Compression || certified.RawBytes != want.RawBytes || certified.StoredBytes != want.StoredBytes {
		return fmt.Errorf("typedcolumn: layout contract column %s block %d encoding/compression/raw/stored=(%s,%s,%d,%d) want (%s,%s,%d,%d)", column, index, certified.Encoding, certified.Compression, certified.RawBytes, certified.StoredBytes, want.Encoding, want.Compression, want.RawBytes, want.StoredBytes)
	}
	if certified.NullCount != block.Granule.NullCount || certified.DefaultCount != block.Granule.DefaultCount {
		return fmt.Errorf("typedcolumn: layout contract column %s block %d null/default=(%d,%d) want (%d,%d)", column, index, certified.NullCount, certified.DefaultCount, block.Granule.NullCount, block.Granule.DefaultCount)
	}
	if certified.PayloadOffset != expectedPayloadOffset || certified.PayloadLength != want.StoredBytes {
		return fmt.Errorf("typedcolumn: layout contract column %s block %d payload offset/length=(%d,%d) want (%d,%d)", column, index, certified.PayloadOffset, certified.PayloadLength, expectedPayloadOffset, want.StoredBytes)
	}
	if contractVersion >= ColumnPartLayoutContractVersionV4 && verifyChecksums && sectionRaw != nil {
		relOff := certified.PayloadOffset - section.Offset
		if relOff < 0 || relOff > len(sectionRaw) || certified.PayloadLength > len(sectionRaw)-relOff {
			return fmt.Errorf("typedcolumn: layout contract column %s block %d payload range [%d:%d] outside section len=%d", column, index, relOff, relOff+certified.PayloadLength, len(sectionRaw))
		}
		if got := crc.Checksum(sectionRaw[relOff : relOff+certified.PayloadLength]); got != certified.PayloadCRC32 {
			return fmt.Errorf("typedcolumn: layout contract column %s block %d payload checksum=%08x want %08x", column, index, got, certified.PayloadCRC32)
		}
	}
	if contract.DirectViewCertified {
		if contract.Alignment <= 0 || certified.PayloadOffset%contract.Alignment != 0 || contract.Section.Offset%contract.Alignment != 0 {
			return fmt.Errorf("typedcolumn: layout contract column %s block %d direct-view alignment offset=%d section=%d alignment=%d", column, index, certified.PayloadOffset, contract.Section.Offset, contract.Alignment)
		}
		if contract.LengthMultiple <= 0 || certified.PayloadLength%contract.LengthMultiple != 0 || certified.RawBytes%contract.LengthMultiple != 0 {
			return fmt.Errorf("typedcolumn: layout contract column %s block %d direct-view length payload=%d raw=%d multiple=%d", column, index, certified.PayloadLength, certified.RawBytes, contract.LengthMultiple)
		}
		if contract.Endian != ColumnPartLayoutEndianLittle || certified.Compression != CompressionNone {
			return fmt.Errorf("typedcolumn: layout contract column %s block %d direct-view endian/compression=(%s,%s)", column, index, contract.Endian, certified.Compression)
		}
		wantBytes := 0
		var err error
		if contract.BytesPerRow > 0 {
			wantBytes, err = checkedMulInt(certified.RowCount, contract.BytesPerRow, "layout contract fixed-width row bytes")
			if err != nil {
				return err
			}
		} else {
			elementsPerRow := contract.FixedWidthElements
			if elementsPerRow == 0 {
				elementsPerRow = 1
			}
			wantBytes, err = checkedMulInt(certified.RowCount, elementsPerRow, "layout contract fixed-width elements")
			if err != nil {
				return err
			}
			wantBytes, err = checkedMulInt(wantBytes, contract.ElementSize, "layout contract fixed-width bytes")
			if err != nil {
				return err
			}
		}
		if certified.PayloadLength != wantBytes || certified.RawBytes != wantBytes || certified.StoredBytes != wantBytes {
			return fmt.Errorf("typedcolumn: layout contract column %s block %d fixed-width bytes payload/raw/stored=(%d,%d,%d) want %d", column, index, certified.PayloadLength, certified.RawBytes, certified.StoredBytes, wantBytes)
		}
	}
	return nil
}

func certifyLayoutContractSection(name string, contract ColumnPartLayoutContractSection, section ColumnPartImageSection, raw []byte, verifyChecksum bool) error {
	if contract.Offset != section.Offset || contract.Length != section.Length {
		return fmt.Errorf("typedcolumn: layout contract %s section offset/length=(%d,%d) want (%d,%d)", name, contract.Offset, contract.Length, section.Offset, section.Length)
	}
	if raw != nil {
		if len(raw) != section.Length {
			return fmt.Errorf("typedcolumn: layout contract %s raw bytes=%d want %d", name, len(raw), section.Length)
		}
		if verifyChecksum {
			if got := crc.Checksum(raw); got != contract.Checksum {
				return fmt.Errorf("typedcolumn: layout contract %s checksum=%08x want %08x", name, got, contract.Checksum)
			}
		}
	}
	return nil
}

func encodeColumnPartLayoutContractSection(enc *columnPartImageEncoder, section ColumnPartLayoutContractSection) {
	enc.i64(int64(section.Offset))
	enc.i64(int64(section.Length))
	enc.u32(section.Checksum)
}

func decodeColumnPartLayoutContractSection(dec *columnPartImageDecoder) (ColumnPartLayoutContractSection, error) {
	offset64, err := dec.i64()
	if err != nil {
		return ColumnPartLayoutContractSection{}, err
	}
	length64, err := dec.i64()
	if err != nil {
		return ColumnPartLayoutContractSection{}, err
	}
	checksum, err := dec.u32()
	if err != nil {
		return ColumnPartLayoutContractSection{}, err
	}
	offset, err := nonNegativeInt64ToInt(offset64, "layout contract section offset")
	if err != nil {
		return ColumnPartLayoutContractSection{}, err
	}
	length, err := nonNegativeInt64ToInt(length64, "layout contract section length")
	if err != nil {
		return ColumnPartLayoutContractSection{}, err
	}
	return ColumnPartLayoutContractSection{Offset: offset, Length: length, Checksum: checksum}, nil
}

const (
	layoutContractFlagDirectView uint32 = 1 << iota
	layoutContractFlagStreaming
	layoutContractFlagStats
	layoutContractFlagPruning
	layoutContractFlagDictionary
	layoutContractFlagDictionaryOrdered
	layoutContractFlagNullMask
	layoutContractFlagDefaultMask
)

func encodeColumnPartLayoutContractColumn(enc *columnPartImageEncoder, column ColumnPartLayoutContractColumn) error {
	return encodeColumnPartLayoutContractColumnWithVersion(enc, column, ColumnPartLayoutContractVersion)
}

func encodeColumnPartLayoutContractColumnWithVersion(enc *columnPartImageEncoder, column ColumnPartLayoutContractColumn, version uint16) error {
	enc.str(column.Name)
	enc.str(column.LogicalType)
	columnTypeCode, err := columnTypeCode(column.Type)
	if err != nil {
		return err
	}
	enc.u16(columnTypeCode)
	enc.u16(uint16(column.Encoding))
	enc.u16(uint16(column.Compression))
	enc.u16(0)
	flags := uint32(0)
	if column.DirectViewCertified {
		flags |= layoutContractFlagDirectView
	}
	if column.StreamingCertified {
		flags |= layoutContractFlagStreaming
	}
	if column.StatsCertified {
		flags |= layoutContractFlagStats
	}
	if column.PruningCertified {
		flags |= layoutContractFlagPruning
	}
	if column.Dictionary {
		flags |= layoutContractFlagDictionary
	}
	if column.DictionaryOrdered {
		flags |= layoutContractFlagDictionaryOrdered
	}
	if column.NullMaskPresent {
		flags |= layoutContractFlagNullMask
	}
	if column.DefaultMaskPresent {
		flags |= layoutContractFlagDefaultMask
	}
	enc.u32(flags)
	enc.i64(int64(column.Rows))
	encodeColumnPartLayoutContractSection(enc, column.Section)
	if column.Encoding == EncodingRawUint32OffsetsList || column.Encoding == EncodingRawBytesOffsets {
		encodeColumnPartLayoutContractSection(enc, column.OffsetsSection)
		encodeColumnPartLayoutContractSection(enc, column.ValuesSection)
		enc.i64(int64(column.OffsetsBytes))
		enc.i64(int64(column.ValuesBytes))
	}
	enc.i64(int64(column.FixedWidthElements))
	enc.i64(int64(column.BitsPerElement))
	enc.i64(int64(column.BytesPerRow))
	enc.i64(int64(column.LogicalBitsPerRow))
	enc.i64(int64(column.ElementSize))
	enc.i64(int64(column.Alignment))
	enc.u16(uint16(column.Endian))
	enc.u16(0)
	enc.i64(int64(column.LengthMultiple))
	enc.i64(int64(column.NullCount))
	enc.i64(int64(column.DefaultCount))
	encodeColumnPartLayoutContractSection(enc, column.DictionarySection)
	enc.str(column.DictionaryCollation)
	enc.u32(uint32(len(column.Blocks)))
	for _, block := range column.Blocks {
		encodeColumnPartLayoutContractBlock(enc, block, version)
	}
	return nil
}

func decodeColumnPartLayoutContractColumn(dec *columnPartImageDecoder, version uint16) (ColumnPartLayoutContractColumn, error) {
	name, err := dec.str()
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	logicalType, err := dec.str()
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	columnTypeCode, err := dec.u16()
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	columnType, err := columnTypeFromCode(columnTypeCode)
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	encoding, err := dec.u16()
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	compression, err := dec.u16()
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	if reserved, err := dec.u16(); err != nil {
		return ColumnPartLayoutContractColumn{}, err
	} else if reserved != 0 {
		return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract column %s reserved=%d want 0", name, reserved)
	}
	flags, err := dec.u32()
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	if flags&^(layoutContractFlagDirectView|layoutContractFlagStreaming|layoutContractFlagStats|layoutContractFlagPruning|layoutContractFlagDictionary|layoutContractFlagDictionaryOrdered|layoutContractFlagNullMask|layoutContractFlagDefaultMask) != 0 {
		return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract column %s unsupported flags 0x%x", name, flags)
	}
	rows64, err := dec.i64()
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	rows, err := nonNegativeInt64ToInt(rows64, "layout contract column rows")
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	section, err := decodeColumnPartLayoutContractSection(dec)
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	var offsetsSection ColumnPartLayoutContractSection
	var valuesSection ColumnPartLayoutContractSection
	var offsetsBytes int
	var valuesBytes int
	if Encoding(encoding) == EncodingRawUint32OffsetsList || Encoding(encoding) == EncodingRawBytesOffsets {
		offsetsSection, err = decodeColumnPartLayoutContractSection(dec)
		if err != nil {
			return ColumnPartLayoutContractColumn{}, err
		}
		valuesSection, err = decodeColumnPartLayoutContractSection(dec)
		if err != nil {
			return ColumnPartLayoutContractColumn{}, err
		}
		offsetsBytes, err = decodeNonNegativeLayoutInt(dec, "layout contract offsets bytes")
		if err != nil {
			return ColumnPartLayoutContractColumn{}, err
		}
		valuesBytes, err = decodeNonNegativeLayoutInt(dec, "layout contract values bytes")
		if err != nil {
			return ColumnPartLayoutContractColumn{}, err
		}
	}
	fixedWidthElements, err := decodeNonNegativeLayoutInt(dec, "layout contract fixed-width elements")
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	bitsPerElement, err := decodeNonNegativeLayoutInt(dec, "layout contract bits per element")
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	bytesPerRow, err := decodeNonNegativeLayoutInt(dec, "layout contract bytes per row")
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	logicalBitsPerRow, err := decodeNonNegativeLayoutInt(dec, "layout contract logical bits per row")
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	elementSize, err := decodeNonNegativeLayoutInt(dec, "layout contract element size")
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	alignment, err := decodeNonNegativeLayoutInt(dec, "layout contract alignment")
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	endianCode, err := dec.u16()
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	if endianCode > uint16(ColumnPartLayoutEndianCodecDefined) {
		return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract column %s unsupported endian=%d", name, endianCode)
	}
	if reserved, err := dec.u16(); err != nil {
		return ColumnPartLayoutContractColumn{}, err
	} else if reserved != 0 {
		return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract column %s endian reserved=%d want 0", name, reserved)
	}
	lengthMultiple, err := decodeNonNegativeLayoutInt(dec, "layout contract length multiple")
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	nullCount, err := decodeNonNegativeLayoutInt(dec, "layout contract null count")
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	defaultCount, err := decodeNonNegativeLayoutInt(dec, "layout contract default count")
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	dictionarySection, err := decodeColumnPartLayoutContractSection(dec)
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	dictionaryCollation, err := dec.str()
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	blockCount, err := dec.u32()
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	blocksTotal, err := dec.boundedCount(blockCount, 88, "layout contract column blocks")
	if err != nil {
		return ColumnPartLayoutContractColumn{}, err
	}
	column := ColumnPartLayoutContractColumn{
		Name:                name,
		LogicalType:         logicalType,
		Type:                columnType,
		Encoding:            Encoding(encoding),
		Compression:         Compression(compression),
		Rows:                rows,
		Section:             section,
		OffsetsSection:      offsetsSection,
		ValuesSection:       valuesSection,
		OffsetsBytes:        offsetsBytes,
		ValuesBytes:         valuesBytes,
		FixedWidthElements:  fixedWidthElements,
		BitsPerElement:      bitsPerElement,
		BytesPerRow:         bytesPerRow,
		LogicalBitsPerRow:   logicalBitsPerRow,
		ElementSize:         elementSize,
		Alignment:           alignment,
		Endian:              ColumnPartLayoutEndian(endianCode),
		LengthMultiple:      lengthMultiple,
		DirectViewCertified: flags&layoutContractFlagDirectView != 0,
		StreamingCertified:  flags&layoutContractFlagStreaming != 0,
		StatsCertified:      flags&layoutContractFlagStats != 0,
		PruningCertified:    flags&layoutContractFlagPruning != 0,
		Dictionary:          flags&layoutContractFlagDictionary != 0,
		DictionaryOrdered:   flags&layoutContractFlagDictionaryOrdered != 0,
		NullMaskPresent:     flags&layoutContractFlagNullMask != 0,
		DefaultMaskPresent:  flags&layoutContractFlagDefaultMask != 0,
		NullCount:           nullCount,
		DefaultCount:        defaultCount,
		DictionarySection:   dictionarySection,
		DictionaryCollation: dictionaryCollation,
		Blocks:              make([]ColumnPartLayoutContractBlock, 0, blocksTotal),
	}
	isOffsetsList := Encoding(encoding) == EncodingRawUint32OffsetsList || Encoding(encoding) == EncodingRawBytesOffsets
	for i := 0; i < blocksTotal; i++ {
		block, err := decodeColumnPartLayoutContractBlock(dec, version)
		if err != nil {
			return ColumnPartLayoutContractColumn{}, err
		}
		if isOffsetsList && block.PayloadCRC32 != 0 {
			return ColumnPartLayoutContractColumn{}, fmt.Errorf("typedcolumn: layout contract column %s block %d offsets-list payload_crc32=%08x want 0", name, i, block.PayloadCRC32)
		}
		column.Blocks = append(column.Blocks, block)
	}
	return column, nil
}

func encodeColumnPartLayoutContractBlock(enc *columnPartImageEncoder, block ColumnPartLayoutContractBlock, version uint16) {
	enc.i64(int64(block.FirstRow))
	enc.i64(int64(block.RowCount))
	enc.i64(int64(block.FirstGranule))
	enc.i64(int64(block.LastGranule))
	enc.u16(uint16(block.Encoding))
	enc.u16(uint16(block.Compression))
	if version >= ColumnPartLayoutContractVersionV4 {
		enc.u32(block.PayloadCRC32)
	} else {
		enc.u32(0)
	}
	enc.i64(int64(block.RawBytes))
	enc.i64(int64(block.StoredBytes))
	enc.i64(int64(block.PayloadOffset))
	enc.i64(int64(block.PayloadLength))
	enc.i64(int64(block.NullCount))
	enc.i64(int64(block.DefaultCount))
}

func decodeColumnPartLayoutContractBlock(dec *columnPartImageDecoder, version uint16) (ColumnPartLayoutContractBlock, error) {
	firstRow, err := decodeNonNegativeLayoutInt(dec, "layout contract block first row")
	if err != nil {
		return ColumnPartLayoutContractBlock{}, err
	}
	rowCount, err := decodeNonNegativeLayoutInt(dec, "layout contract block row count")
	if err != nil {
		return ColumnPartLayoutContractBlock{}, err
	}
	firstGranule, err := decodeNonNegativeLayoutInt(dec, "layout contract block first granule")
	if err != nil {
		return ColumnPartLayoutContractBlock{}, err
	}
	lastGranule, err := decodeNonNegativeLayoutInt(dec, "layout contract block last granule")
	if err != nil {
		return ColumnPartLayoutContractBlock{}, err
	}
	encoding, err := dec.u16()
	if err != nil {
		return ColumnPartLayoutContractBlock{}, err
	}
	compression, err := dec.u16()
	if err != nil {
		return ColumnPartLayoutContractBlock{}, err
	}
	var payloadCRC32 uint32
	if version >= ColumnPartLayoutContractVersionV4 {
		payloadCRC32, err = dec.u32()
		if err != nil {
			return ColumnPartLayoutContractBlock{}, err
		}
	} else if reserved, err := dec.u32(); err != nil {
		return ColumnPartLayoutContractBlock{}, err
	} else if reserved != 0 {
		return ColumnPartLayoutContractBlock{}, fmt.Errorf("typedcolumn: layout contract block reserved=%d want 0", reserved)
	}
	rawBytes, err := decodeNonNegativeLayoutInt(dec, "layout contract block raw bytes")
	if err != nil {
		return ColumnPartLayoutContractBlock{}, err
	}
	storedBytes, err := decodeNonNegativeLayoutInt(dec, "layout contract block stored bytes")
	if err != nil {
		return ColumnPartLayoutContractBlock{}, err
	}
	payloadOffset, err := decodeNonNegativeLayoutInt(dec, "layout contract block payload offset")
	if err != nil {
		return ColumnPartLayoutContractBlock{}, err
	}
	payloadLength, err := decodeNonNegativeLayoutInt(dec, "layout contract block payload length")
	if err != nil {
		return ColumnPartLayoutContractBlock{}, err
	}
	nullCount, err := decodeNonNegativeLayoutInt(dec, "layout contract block null count")
	if err != nil {
		return ColumnPartLayoutContractBlock{}, err
	}
	defaultCount, err := decodeNonNegativeLayoutInt(dec, "layout contract block default count")
	if err != nil {
		return ColumnPartLayoutContractBlock{}, err
	}
	return ColumnPartLayoutContractBlock{FirstRow: firstRow, RowCount: rowCount, FirstGranule: firstGranule, LastGranule: lastGranule, Encoding: Encoding(encoding), Compression: Compression(compression), PayloadCRC32: payloadCRC32, RawBytes: rawBytes, StoredBytes: storedBytes, PayloadOffset: payloadOffset, PayloadLength: payloadLength, NullCount: nullCount, DefaultCount: defaultCount}, nil
}

func decodeNonNegativeLayoutInt(dec *columnPartImageDecoder, field string) (int, error) {
	value, err := dec.i64()
	if err != nil {
		return 0, err
	}
	return nonNegativeInt64ToInt(value, field)
}

// ColumnPartLayoutContractBlockRange is the compact 16-byte per-block byte span
// and CRC32C checksum decoded from a layout contract block entry (88 bytes on
// disk). It enables selective per-block verification during cold PREWHERE scans
// without allocating full ColumnPartLayoutContractBlock slices.
type ColumnPartLayoutContractBlockRange struct {
	Offset       uint64
	Length       uint32
	PayloadCRC32 uint32
}

// ColumnPartLayoutContractFastColumn holds section-scoped checksums and an
// index slice into the parent ColumnPartLayoutContractFast's flat block array.
type ColumnPartLayoutContractFastColumn struct {
	Section          ColumnPartLayoutContractSection
	Offsets          ColumnPartLayoutContractSection
	Values           ColumnPartLayoutContractSection
	Dictionary       ColumnPartLayoutContractSection
	HasOffsetsValues bool
	HasDictionary    bool
	BlockCount       int
	blockStart       int
	hasBlockCRC32    bool
}

// HasBlockCRC32 reports whether this column's per-block PayloadCRC32 values
// were populated by the writer (Layout Contract v4+ non-offsets-list columns).
func (c ColumnPartLayoutContractFastColumn) HasBlockCRC32() bool {
	return c.hasBlockCRC32
}

// ColumnPartLayoutContractFast is the compact parsed representation of a
// writer-certified ColumnPartLayoutContract (v2, v3, or v4). It avoids
// allocating full ColumnPartLayoutContractColumn/Block structs while exposing
// O(1) section and per-block (Offset, Length, PayloadCRC32) lookups backed by
// a single pointer-free flat slice.
type ColumnPartLayoutContractFast struct {
	Version               uint16
	PartID                uint64
	Rows                  int
	ImageVersion          uint16
	ManifestBytes         int
	Descriptor            ColumnPartLayoutContractSection
	DictionaryIndexHeader ColumnPartLayoutContractSection
	HasDictIndexHeader    bool
	AuxDictionaries       map[string]ColumnPartLayoutContractSection
	ColumnStats           ColumnPartLayoutContractSection
	HasColumnStats        bool
	DictLengths           ColumnPartLayoutContractSection
	DictLengthsIndex      ColumnPartLayoutContractSection
	HasDictLengths        bool
	Columns               map[string]ColumnPartLayoutContractFastColumn
	blocks                []ColumnPartLayoutContractBlockRange
}

// ColumnBlocks returns the compact per-block (Offset, Length, PayloadCRC32)
// slice for colName in O(1) with zero allocations.
func (f *ColumnPartLayoutContractFast) ColumnBlocks(colName string) ([]ColumnPartLayoutContractBlockRange, bool) {
	if f == nil {
		return nil, false
	}
	col, ok := f.Columns[colName]
	if !ok {
		return nil, false
	}
	if col.BlockCount == 0 {
		return nil, true
	}
	return f.blocks[col.blockStart : col.blockStart+col.BlockCount], true
}

// ColumnBlockRange returns the compact (Offset, Length, PayloadCRC32) entry for
// block blockIdx of colName in O(1) with zero allocations.
func (f *ColumnPartLayoutContractFast) ColumnBlockRange(colName string, blockIdx int) (ColumnPartLayoutContractBlockRange, bool) {
	if f == nil || blockIdx < 0 {
		return ColumnPartLayoutContractBlockRange{}, false
	}
	col, ok := f.Columns[colName]
	if !ok || blockIdx >= col.BlockCount {
		return ColumnPartLayoutContractBlockRange{}, false
	}
	return f.blocks[col.blockStart+blockIdx], true
}

func decodeLayoutContractSectionSlice(data []byte) (ColumnPartLayoutContractSection, error) {
	if len(data) < columnPartLayoutContractSectionBytes {
		return ColumnPartLayoutContractSection{}, fmt.Errorf("typedcolumn: truncated layout contract section")
	}
	off64 := int64(binary.LittleEndian.Uint64(data[0:8]))
	len64 := int64(binary.LittleEndian.Uint64(data[8:16]))
	crc32Val := binary.LittleEndian.Uint32(data[16:20])
	if off64 < 0 || len64 < 0 || int64(int(off64)) != off64 || int64(int(len64)) != len64 {
		return ColumnPartLayoutContractSection{}, fmt.Errorf("typedcolumn: invalid layout contract section offset=%d length=%d", off64, len64)
	}
	return ColumnPartLayoutContractSection{
		Offset:   int(off64),
		Length:   int(len64),
		Checksum: crc32Val,
	}, nil
}

const layoutContractValidFlagsMask uint32 = layoutContractFlagDirectView |
	layoutContractFlagStreaming |
	layoutContractFlagStats |
	layoutContractFlagPruning |
	layoutContractFlagDictionary |
	layoutContractFlagDictionaryOrdered |
	layoutContractFlagNullMask |
	layoutContractFlagDefaultMask

// ParseColumnPartLayoutContractFast parses a v2, v3, or v4
// ColumnPartLayoutContract payload into a compact checksum + block-range index
// without allocating full ColumnPartLayoutContractBlock structs.
func ParseColumnPartLayoutContractFast(data []byte) (*ColumnPartLayoutContractFast, error) {
	if len(data) < columnPartLayoutContractV2HeaderBytes+4 {
		return nil, fmt.Errorf("typedcolumn: truncated layout contract header len=%d", len(data))
	}
	version := binary.LittleEndian.Uint16(data[0:2])
	if version != legacyLayoutContractVersion && version != ColumnPartLayoutContractVersion && version != ColumnPartLayoutContractVersionV4 {
		return nil, fmt.Errorf("typedcolumn: unsupported layout contract version %d", version)
	}
	if reserved := binary.LittleEndian.Uint16(data[2:4]); reserved != 0 {
		return nil, fmt.Errorf("typedcolumn: layout contract reserved=%d want 0", reserved)
	}
	partID := binary.LittleEndian.Uint64(data[4:12])
	rows64 := int64(binary.LittleEndian.Uint64(data[12:20]))
	rows, err := nonNegativeInt64ToInt(rows64, "layout contract rows")
	if err != nil {
		return nil, err
	}
	imageVersion := binary.LittleEndian.Uint16(data[20:22])
	if reserved := binary.LittleEndian.Uint16(data[22:24]); reserved != 0 {
		return nil, fmt.Errorf("typedcolumn: layout contract image reserved=%d want 0", reserved)
	}
	manifestBytes64 := int64(binary.LittleEndian.Uint64(data[24:32]))
	manifestBytes, err := nonNegativeInt64ToInt(manifestBytes64, "layout contract manifest bytes")
	if err != nil {
		return nil, err
	}
	descSec, err := decodeLayoutContractSectionSlice(data[32:52])
	if err != nil {
		return nil, err
	}
	off := 52

	var dictIndexHeader ColumnPartLayoutContractSection
	var hasDictIndexHeader bool
	var auxDicts map[string]ColumnPartLayoutContractSection
	if version >= ColumnPartLayoutContractVersion {
		if len(data) < columnPartLayoutContractV3HeaderBytes+4 {
			return nil, fmt.Errorf("typedcolumn: truncated v3 layout contract header len=%d", len(data))
		}
		dictIndexHeader, err = decodeLayoutContractSectionSlice(data[52:72])
		if err != nil {
			return nil, err
		}
		hasDictIndexHeader = dictIndexHeader != (ColumnPartLayoutContractSection{})
		auxCount := binary.LittleEndian.Uint32(data[72:76])
		if !hasDictIndexHeader && auxCount > 0 {
			return nil, fmt.Errorf("typedcolumn: layout contract has %d aux dictionaries without dictionary index header", auxCount)
		}
		off = 76
		if uint64(auxCount)*24 > uint64(len(data)-off) {
			return nil, fmt.Errorf("typedcolumn: layout contract aux dictionary count=%d exceeds remaining bytes=%d", auxCount, len(data)-off)
		}
		if auxCount > 0 {
			auxDicts = make(map[string]ColumnPartLayoutContractSection, int(auxCount))
			for i := uint32(0); i < auxCount; i++ {
				if len(data)-off < 4 {
					return nil, fmt.Errorf("typedcolumn: truncated layout contract aux dictionary %d name len", i)
				}
				nameLen := binary.LittleEndian.Uint32(data[off : off+4])
				off += 4
				if nameLen > maxColumnPartImageStringBytes || uint64(nameLen) > uint64(len(data)-off) {
					return nil, fmt.Errorf("typedcolumn: invalid layout contract aux dictionary %d name len=%d", i, nameLen)
				}
				auxName := string(data[off : off+int(nameLen)])
				off += int(nameLen)
				if _, dup := auxDicts[auxName]; dup {
					return nil, fmt.Errorf("typedcolumn: duplicate layout contract aux dictionary %q", auxName)
				}
				if len(data)-off < columnPartLayoutContractSectionBytes {
					return nil, fmt.Errorf("typedcolumn: truncated layout contract aux dictionary %q section", auxName)
				}
				auxSec, err := decodeLayoutContractSectionSlice(data[off : off+columnPartLayoutContractSectionBytes])
				if err != nil {
					return nil, err
				}
				off += columnPartLayoutContractSectionBytes
				auxDicts[auxName] = auxSec
			}
		}
	}

	var columnStats ColumnPartLayoutContractSection
	var hasColumnStats bool
	var dictLengths ColumnPartLayoutContractSection
	var dictLengthsIndex ColumnPartLayoutContractSection
	var hasDictLengths bool
	if version >= ColumnPartLayoutContractVersionV4 {
		if len(data)-off < columnPartLayoutContractV4ExtraBytes+4 {
			return nil, fmt.Errorf("typedcolumn: truncated v4 layout contract header remaining=%d", len(data)-off)
		}
		columnStats, err = decodeLayoutContractSectionSlice(data[off : off+20])
		if err != nil {
			return nil, err
		}
		off += 20
		hasColumnStats = columnStats != (ColumnPartLayoutContractSection{})
		dictLengths, err = decodeLayoutContractSectionSlice(data[off : off+20])
		if err != nil {
			return nil, err
		}
		off += 20
		dictLengthsIndex, err = decodeLayoutContractSectionSlice(data[off : off+20])
		if err != nil {
			return nil, err
		}
		off += 20
		hasDL := dictLengths != (ColumnPartLayoutContractSection{})
		hasDLIdx := dictLengthsIndex != (ColumnPartLayoutContractSection{})
		if hasDL != hasDLIdx {
			return nil, fmt.Errorf("typedcolumn: layout contract v4 inconsistent dict_lengths=(%d,%d) dict_lengths_index=(%d,%d)", dictLengths.Offset, dictLengths.Length, dictLengthsIndex.Offset, dictLengthsIndex.Length)
		}
		if hasDL {
			if dictLengthsIndex.Offset != dictLengths.Offset || dictLengthsIndex.Length < dictLengthsHeaderBytes || dictLengthsIndex.Length > dictLengths.Length {
				return nil, fmt.Errorf("typedcolumn: layout contract v4 dict_lengths_index (%d,%d) invalid for dict_lengths (%d,%d)", dictLengthsIndex.Offset, dictLengthsIndex.Length, dictLengths.Offset, dictLengths.Length)
			}
			hasDictLengths = true
		}
	}

	if len(data)-off < 4 {
		return nil, fmt.Errorf("typedcolumn: truncated layout contract column count")
	}
	colCount := binary.LittleEndian.Uint32(data[off : off+4])
	off += 4
	if uint64(colCount)*96 > uint64(len(data)-off) {
		return nil, fmt.Errorf("typedcolumn: layout contract column count=%d exceeds remaining bytes=%d", colCount, len(data)-off)
	}

	cols := make(map[string]ColumnPartLayoutContractFastColumn, int(colCount))
	var blocks []ColumnPartLayoutContractBlockRange
	for i := uint32(0); i < colCount; i++ {
		if len(data)-off < 4 {
			return nil, fmt.Errorf("typedcolumn: truncated layout contract column %d name len", i)
		}
		nameLen := binary.LittleEndian.Uint32(data[off : off+4])
		off += 4
		if nameLen == 0 || nameLen > maxColumnPartImageStringBytes || uint64(nameLen) > uint64(len(data)-off) {
			return nil, fmt.Errorf("typedcolumn: invalid layout contract column %d name len=%d", i, nameLen)
		}
		name := string(data[off : off+int(nameLen)])
		off += int(nameLen)
		if _, dup := cols[name]; dup {
			return nil, fmt.Errorf("typedcolumn: duplicate layout contract column %q", name)
		}

		if len(data)-off < 4 {
			return nil, fmt.Errorf("typedcolumn: truncated layout contract column %q logical type len", name)
		}
		ltLen := binary.LittleEndian.Uint32(data[off : off+4])
		off += 4
		if ltLen > maxColumnPartImageStringBytes || uint64(ltLen) > uint64(len(data)-off) {
			return nil, fmt.Errorf("typedcolumn: invalid layout contract column %q logical type len=%d", name, ltLen)
		}
		off += int(ltLen)

		// columnType(2) + encoding(2) + compression(2) + reserved(2) + flags(4) + rows(8) = 20 bytes
		if len(data)-off < 20+columnPartLayoutContractSectionBytes {
			return nil, fmt.Errorf("typedcolumn: truncated layout contract column %q header", name)
		}
		encoding := Encoding(binary.LittleEndian.Uint16(data[off+2 : off+4]))
		if reserved := binary.LittleEndian.Uint16(data[off+6 : off+8]); reserved != 0 {
			return nil, fmt.Errorf("typedcolumn: layout contract column %q reserved=%d want 0", name, reserved)
		}
		flags := binary.LittleEndian.Uint32(data[off+8 : off+12])
		if flags&^layoutContractValidFlagsMask != 0 {
			return nil, fmt.Errorf("typedcolumn: layout contract column %q unsupported flags=0x%x", name, flags)
		}
		colRows64 := int64(binary.LittleEndian.Uint64(data[off+12 : off+20]))
		if colRows64 < 0 {
			return nil, fmt.Errorf("typedcolumn: layout contract column %q negative rows=%d", name, colRows64)
		}
		off += 20

		sec, err := decodeLayoutContractSectionSlice(data[off : off+columnPartLayoutContractSectionBytes])
		if err != nil {
			return nil, err
		}
		off += columnPartLayoutContractSectionBytes

		entry := ColumnPartLayoutContractFastColumn{Section: sec}
		isOffsetsList := encoding == EncodingRawUint32OffsetsList || encoding == EncodingRawBytesOffsets
		if isOffsetsList {
			if len(data)-off < 2*columnPartLayoutContractSectionBytes+16 {
				return nil, fmt.Errorf("typedcolumn: truncated layout contract column %q offsets/values", name)
			}
			offsetsSec, err := decodeLayoutContractSectionSlice(data[off : off+columnPartLayoutContractSectionBytes])
			if err != nil {
				return nil, err
			}
			off += columnPartLayoutContractSectionBytes
			valuesSec, err := decodeLayoutContractSectionSlice(data[off : off+columnPartLayoutContractSectionBytes])
			if err != nil {
				return nil, err
			}
			off += columnPartLayoutContractSectionBytes
			off += 16 // offsetsBytes(8) + valuesBytes(8)
			entry.Offsets = offsetsSec
			entry.Values = valuesSec
			entry.HasOffsetsValues = true
		}

		if len(data)-off < columnPartLayoutContractColScalarBytes+columnPartLayoutContractSectionBytes+4 {
			return nil, fmt.Errorf("typedcolumn: truncated layout contract column %q scalars", name)
		}
		endianCode := binary.LittleEndian.Uint16(data[off+48 : off+50])
		if endianCode > uint16(ColumnPartLayoutEndianCodecDefined) {
			return nil, fmt.Errorf("typedcolumn: layout contract column %q unsupported endian=%d", name, endianCode)
		}
		if endianRes := binary.LittleEndian.Uint16(data[off+50 : off+52]); endianRes != 0 {
			return nil, fmt.Errorf("typedcolumn: layout contract column %q endian reserved=%d want 0", name, endianRes)
		}
		off += columnPartLayoutContractColScalarBytes

		dictSec, err := decodeLayoutContractSectionSlice(data[off : off+columnPartLayoutContractSectionBytes])
		if err != nil {
			return nil, err
		}
		off += columnPartLayoutContractSectionBytes
		if flags&layoutContractFlagDictionary != 0 && dictSec != (ColumnPartLayoutContractSection{}) {
			entry.Dictionary = dictSec
			entry.HasDictionary = true
		}

		if len(data)-off < 4 {
			return nil, fmt.Errorf("typedcolumn: truncated layout contract column %q collation len", name)
		}
		collLen := binary.LittleEndian.Uint32(data[off : off+4])
		off += 4
		if collLen > maxColumnPartImageStringBytes || uint64(collLen) > uint64(len(data)-off) {
			return nil, fmt.Errorf("typedcolumn: invalid layout contract column %q collation len=%d", name, collLen)
		}
		off += int(collLen)

		if len(data)-off < 4 {
			return nil, fmt.Errorf("typedcolumn: truncated layout contract column %q block count", name)
		}
		blockCount := binary.LittleEndian.Uint32(data[off : off+4])
		off += 4
		blockBytes := uint64(blockCount) * columnPartLayoutContractBlockBytes
		if blockBytes > uint64(len(data)-off) {
			return nil, fmt.Errorf("typedcolumn: layout contract column %q block count=%d exceeds remaining bytes=%d", name, blockCount, len(data)-off)
		}

		entry.BlockCount = int(blockCount)
		entry.blockStart = len(blocks)
		entry.hasBlockCRC32 = version >= ColumnPartLayoutContractVersionV4 && !isOffsetsList
		if blockCount > 0 {
			if cap(blocks)-len(blocks) < int(blockCount) {
				// Grow cleanly bounded by remaining bytes / 88 to minimize reallocations.
				estRemaining := (len(data) - off) / columnPartLayoutContractBlockBytes
				newCap := len(blocks) + max(int(blockCount), estRemaining)
				grown := make([]ColumnPartLayoutContractBlockRange, len(blocks), newCap)
				copy(grown, blocks)
				blocks = grown
			}
			for b := uint32(0); b < blockCount; b++ {
				bOff := off + int(b)*columnPartLayoutContractBlockBytes
				slot32 := binary.LittleEndian.Uint32(data[bOff+36 : bOff+40])
				if version < ColumnPartLayoutContractVersionV4 {
					if slot32 != 0 {
						return nil, fmt.Errorf("typedcolumn: layout contract column %q block %d reserved=%d want 0", name, b, slot32)
					}
				} else if isOffsetsList && slot32 != 0 {
					return nil, fmt.Errorf("typedcolumn: layout contract column %q block %d offsets-list payload_crc32=%08x want 0", name, b, slot32)
				}
				pOff := int64(binary.LittleEndian.Uint64(data[bOff+56 : bOff+64]))
				pLen := int64(binary.LittleEndian.Uint64(data[bOff+64 : bOff+72]))
				if pOff < 0 || pLen < 0 || uint64(pLen) > math.MaxUint32 {
					return nil, fmt.Errorf("typedcolumn: layout contract column %q block %d invalid payload offset=%d length=%d", name, b, pOff, pLen)
				}
				blocks = append(blocks, ColumnPartLayoutContractBlockRange{
					Offset:       uint64(pOff),
					Length:       uint32(pLen),
					PayloadCRC32: slot32,
				})
			}
		}
		off += int(blockBytes)
		cols[name] = entry
	}
	if off != len(data) {
		return nil, fmt.Errorf("typedcolumn: layout contract has %d trailing bytes", len(data)-off)
	}
	return &ColumnPartLayoutContractFast{
		Version:               version,
		PartID:                partID,
		Rows:                  rows,
		ImageVersion:          imageVersion,
		ManifestBytes:         manifestBytes,
		Descriptor:            descSec,
		DictionaryIndexHeader: dictIndexHeader,
		HasDictIndexHeader:    hasDictIndexHeader,
		AuxDictionaries:       auxDicts,
		ColumnStats:           columnStats,
		HasColumnStats:        hasColumnStats,
		DictLengths:           dictLengths,
		DictLengthsIndex:      dictLengthsIndex,
		HasDictLengths:        hasDictLengths,
		Columns:               cols,
		blocks:                blocks,
	}, nil
}
