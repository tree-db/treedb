package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"treedb.dev/internal/typedcolumn"
)

const (
	// rowFetchPointDictMaxRows caps the number of unique selected rows per part
	// for which an uncached string dictionary uses direct point code lookup
	// (LookupDictionarySectionValuesAtCodes) instead of decompressing and
	// materializing the full dictionary into blockCache.
	rowFetchPointDictMaxRows = 16

	// rowFetchScratchMaxIntCap bounds pooled decode scratch slice capacity so
	// large outlier blocks are never pinned indefinitely in sync.Pool.
	rowFetchScratchMaxIntCap = 1 << 16 // 64K elements (~512 KiB int64)

	// rowFetchSchemaCacheMaxEntries bounds the read-only cache of precomputed
	// projected schema contexts and field lookup maps for FetchProjectedColumnRows.
	rowFetchSchemaCacheMaxEntries = 32

	// rowFetchPointDictHugeCardinality is the minimum dictionary cardinality for
	// which a cacheable fetch with <= 2 distinct requested codes prefers point
	// lookup over full dictionary materialization when the dictionary would
	// exceed the block-cache budget fraction.
	rowFetchPointDictHugeCardinality = 65536
)

type rowFetchSchemaCacheEntry struct {
	schemaVersion        uint32
	allowSchemaEvolution bool
	fields               []TypedStorageField
	fieldByName          map[string]TypedStorageField
	schemaCtx            *typedColumnAdapterProjectedSchemaContext
}

var (
	rowFetchSchemaCacheMu sync.RWMutex
	rowFetchSchemaCache   []*rowFetchSchemaCacheEntry
)

func getOrBuildRowFetchSchemaEntry(
	schemaVersion uint32,
	allowSchemaEvolution bool,
	fields []TypedStorageField,
	adapterOpts typedColumnAdapterOptions,
) (*rowFetchSchemaCacheEntry, error) {
	rowFetchSchemaCacheMu.RLock()
	for i := len(rowFetchSchemaCache) - 1; i >= 0; i-- {
		e := rowFetchSchemaCache[i]
		if e.schemaVersion == schemaVersion &&
			e.allowSchemaEvolution == allowSchemaEvolution &&
			len(e.fields) == len(fields) &&
			slices.Equal(e.fields, fields) {
			rowFetchSchemaCacheMu.RUnlock()
			return e, nil
		}
	}
	rowFetchSchemaCacheMu.RUnlock()

	schemaCtx, err := newTypedColumnAdapterProjectedSchemaContext(adapterOpts)
	if err != nil {
		return nil, err
	}
	fieldByName := make(map[string]TypedStorageField, len(fields)*2)
	for _, f := range fields {
		if f.Name != "" {
			fieldByName[f.Name] = f
		}
		if f.Path != "" {
			fieldByName[f.Path] = f
		}
	}
	ownedFields := make([]TypedStorageField, len(fields))
	copy(ownedFields, fields)
	entry := &rowFetchSchemaCacheEntry{
		schemaVersion:        schemaVersion,
		allowSchemaEvolution: allowSchemaEvolution,
		fields:               ownedFields,
		fieldByName:          fieldByName,
		schemaCtx:            schemaCtx,
	}

	rowFetchSchemaCacheMu.Lock()
	for i := len(rowFetchSchemaCache) - 1; i >= 0; i-- {
		e := rowFetchSchemaCache[i]
		if e.schemaVersion == schemaVersion &&
			e.allowSchemaEvolution == allowSchemaEvolution &&
			len(e.fields) == len(fields) &&
			slices.Equal(e.fields, fields) {
			rowFetchSchemaCacheMu.Unlock()
			return e, nil
		}
	}
	if len(rowFetchSchemaCache) >= rowFetchSchemaCacheMaxEntries {
		copy(rowFetchSchemaCache, rowFetchSchemaCache[1:])
		rowFetchSchemaCache[len(rowFetchSchemaCache)-1] = entry
	} else {
		rowFetchSchemaCache = append(rowFetchSchemaCache, entry)
	}
	rowFetchSchemaCacheMu.Unlock()
	return entry, nil
}

type rowFetchDecodeScratch struct {
	batch  typedColumnProjectedBatchScratch
	i8     []int8
	u8     []uint8
	i16    []int16
	u16    []uint16
	i32    []int32
	u32    []uint32
	u64    []uint64
	f32    []float32
	f64    []float64
	codes  []int64
	rows   []int
	colIDs []string
}

var rowFetchDecodeScratchPool = sync.Pool{
	New: func() any {
		return &rowFetchDecodeScratch{}
	},
}

func acquireRowFetchDecodeScratch() *rowFetchDecodeScratch {
	return rowFetchDecodeScratchPool.Get().(*rowFetchDecodeScratch)
}

func releaseRowFetchDecodeScratch(s *rowFetchDecodeScratch) {
	if s == nil {
		return
	}
	// Drop outlier scratch objects rather than pinning oversized internal
	// GranuleReader or slice buffers in sync.Pool.
	if cap(s.batch.i64Scratch) > rowFetchScratchMaxIntCap ||
		cap(s.batch.u32Scratch) > rowFetchScratchMaxIntCap ||
		cap(s.batch.f32Scratch) > rowFetchScratchMaxIntCap ||
		cap(s.batch.f64Scratch) > rowFetchScratchMaxIntCap ||
		cap(s.batch.boolScratch) > rowFetchScratchMaxIntCap ||
		cap(s.batch.nullScratch) > rowFetchScratchMaxIntCap ||
		cap(s.batch.defScratch) > rowFetchScratchMaxIntCap ||
		cap(s.i8) > rowFetchScratchMaxIntCap ||
		cap(s.u8) > rowFetchScratchMaxIntCap ||
		cap(s.i16) > rowFetchScratchMaxIntCap ||
		cap(s.u16) > rowFetchScratchMaxIntCap ||
		cap(s.i32) > rowFetchScratchMaxIntCap ||
		cap(s.u32) > rowFetchScratchMaxIntCap ||
		cap(s.u64) > rowFetchScratchMaxIntCap ||
		cap(s.f32) > rowFetchScratchMaxIntCap ||
		cap(s.f64) > rowFetchScratchMaxIntCap {
		return
	}
	s.batch.i64Scratch = s.batch.i64Scratch[:0]
	s.batch.u32Scratch = s.batch.u32Scratch[:0]
	s.batch.f32Scratch = s.batch.f32Scratch[:0]
	s.batch.f64Scratch = s.batch.f64Scratch[:0]
	s.batch.boolScratch = s.batch.boolScratch[:0]
	s.batch.nullScratch = s.batch.nullScratch[:0]
	s.batch.defScratch = s.batch.defScratch[:0]
	s.i8 = s.i8[:0]
	s.u8 = s.u8[:0]
	s.i16 = s.i16[:0]
	s.u16 = s.u16[:0]
	s.i32 = s.i32[:0]
	s.u32 = s.u32[:0]
	s.u64 = s.u64[:0]
	s.f32 = s.f32[:0]
	s.f64 = s.f64[:0]
	if cap(s.codes) > 1024 {
		s.codes = nil
	} else {
		s.codes = s.codes[:0]
	}
	if cap(s.rows) > 1024 {
		s.rows = nil
	} else {
		s.rows = s.rows[:0]
	}
	if cap(s.colIDs) > 256 {
		s.colIDs = nil
	} else {
		clear(s.colIDs[:cap(s.colIDs)])
		s.colIDs = s.colIDs[:0]
	}
	s.batch.cols = nil
	s.batch.zcCols = nil
	s.batch.zcPartCols = nil
	s.batch.zcColIDs = nil
	s.batch.zcPartColEntries = nil
	s.batch.zcAlwaysTrueBuf = nil
	rowFetchDecodeScratchPool.Put(s)
}

// rowFetchDictResolver provides thread-safe, per-part dictionary resolution
// across colWorkers:
//   - Cached dictionaries in blockCache are resolved lock-free (read-only lookup).
//   - When selected rows are small (<= rowFetchPointDictMaxRows), uncached
//     dictionaries resolve only the needed code(s) via point lookup
//     (LookupDictionarySectionValuesAtCodes) without decompressing or caching
//     multi-MB full dictionaries.
//   - Otherwise, uncached dictionaries are decoded on demand per column in
//     parallel across colWorkers (with per-section CRC32 verification when
//     pview.sectionScoped is true).
type rowFetchDictResolver struct {
	part            *typedColumnAdapterPart
	image           typedcolumn.ColumnPartImage
	raw             []byte
	blockCache      *columnBlockCache
	partKey         columnBlockPartKey
	compactPart     columnBlockCompactPartKey
	cacheable       bool
	allowPoint      bool
	sectionScoped   bool
	rc              *columnPhysicalAssetReadCache
	ref             ColumnAssetRef
	pview           columnPhysicalAssetProjectedView
	lc              *columnPartLayoutChecksums
	dictSec         typedcolumn.ColumnPartImageSection
	hasDictSec      bool
	verifiedDictSec typedcolumn.ColumnPartImageSection
	dictIndexReady  bool
	dictIdxTable    *columnPartV2DictIndexTable
	lowCardinality  map[string]uint32
	metaValidated   atomic.Bool
	metaValidateMu  sync.Mutex
	dictVerifyMu    sync.Mutex
	verifiedDictCol map[string]bool
	monolithicDone  bool
	cachedDicts     []*columnBlockCachedDict // indexed by resolvedNames index
	cachedDictsBuf  [128]*columnBlockCachedDict
}

func (r *rowFetchDictResolver) initForPart(
	part *typedColumnAdapterPart,
	image typedcolumn.ColumnPartImage,
	raw []byte,
	resolvedNames []string,
	resolvedFields []TypedStorageField,
	sortedRows []int,
	blockCache *columnBlockCache,
	partKey columnBlockPartKey,
	cacheable bool,
	sectionScoped bool,
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	lc *columnPartLayoutChecksums,
) error {
	r.part = part
	r.image = image
	r.raw = raw
	r.blockCache = blockCache
	r.partKey = partKey
	r.cacheable = cacheable && blockCache != nil && blockCache.enabled()
	r.allowPoint = len(sortedRows) > 0 && len(sortedRows) <= rowFetchPointDictMaxRows
	r.sectionScoped = sectionScoped
	r.rc = rc
	r.ref = ref
	r.pview = pview
	r.lc = lc
	r.dictSec, r.hasDictSec = findColumnPartImageSection(image, typedcolumn.ColumnPartImageSectionDictionaries)

	needAnyDict := false
	for _, f := range resolvedFields {
		if f.ValueType == ColumnStoreValueString {
			needAnyDict = true
			break
		}
	}
	if !needAnyDict {
		return nil
	}

	if len(resolvedNames) <= len(r.cachedDictsBuf) {
		r.cachedDicts = r.cachedDictsBuf[:len(resolvedNames)]
		clear(r.cachedDicts)
	} else {
		r.cachedDicts = make([]*columnBlockCachedDict, len(resolvedNames))
	}
	anyMiss := false
	anyCachedHit := false
	if r.cacheable {
		blockCache.pruneMu.RLock()
		r.compactPart = blockCache.internPartKey(partKey)
		for i, name := range resolvedNames {
			f := resolvedFields[i]
			if f.ValueType != ColumnStoreValueString {
				continue
			}
			col, ok := part.columnByName(name)
			if !ok || !typedColumnAdapterIsDictionaryColumnType(col.Definition.Type) {
				continue
			}
			partCol, ok := part.Part.Columns[col.Definition.Name]
			if !ok {
				continue
			}
			if partCol.Definition.Cardinality == 0 && typedColumnAdapterAllowsEmptyDictionary(col) {
				continue
			}
			colID := blockCache.internCol(col.Definition.Name)
			if cd, hit := blockCache.getDictCompact(r.compactPart, colID, columnBlockDictModeValuesByCode); hit && cd != nil && cd.count() > 0 {
				r.cachedDicts[i] = cd
				anyCachedHit = true
			} else {
				anyMiss = true
			}
		}
		blockCache.pruneMu.RUnlock()
	} else {
		anyMiss = true
	}

	// Verify warm cached dictionaries against the current file identity on
	// section-scoped reads. When the backing file is unchanged, every lookup
	// hits the verified-section cache in O(1) with zero allocations or hashing;
	// if the backing file changed without clearing blockCache, ensureDictVerified
	// re-hashes the dictionary range and fails closed on corruption.
	if anyCachedHit && r.sectionScoped && r.lc != nil {
		if err := r.verifyWarmCachedDictionaries(part, resolvedNames); err != nil {
			return err
		}
	}

	if !anyMiss {
		return nil
	}

	// Precompute low-cardinality column cardinalities once per part (zero
	// descriptor re-parsing) for all uncached dictionary lookups/decodes.
	if part != nil && part.Part != nil && len(part.Part.Columns) > 0 {
		lowCard, err := typedcolumn.LowCardinalityColumnCardinalities(part.Part.Columns)
		if err != nil {
			return err
		}
		r.lowCardinality = lowCard
	}

	// For outer-compressed monolithic v1 dictionary sections, batch all missing
	// requested dictionary columns + adapter metadata into a single decode pass
	// per part so colWorkers never redundantly decompress the monolithic section.
	if r.hasDictSec && r.dictSec.Compression != typedcolumn.CompressionNone {
		return r.decodeCompressedMonolithicDictsOnce(part, resolvedNames, resolvedFields)
	}
	return nil
}

func (r *rowFetchDictResolver) verifyWarmCachedDictionaries(
	part *typedColumnAdapterPart,
	resolvedNames []string,
) error {
	if r.lc.HasDictIndexHeader {
		hdr := r.lc.DictionaryIndexHeader
		hdrOK := columnAssetVerifiedSectionCacheContains(r.rc.rootDir, r.ref, r.pview.fileIdentity, hdr.Offset, hdr.Length, hdr.Checksum)
		metaOK := true
		if metaSec, okMeta := r.lc.AuxDictionaries[typedColumnAdapterMetadataDictionary]; okMeta {
			metaOK = columnAssetVerifiedSectionCacheContains(r.rc.rootDir, r.ref, r.pview.fileIdentity, metaSec.Offset, metaSec.Length, metaSec.Checksum)
		} else {
			metaOK = false
		}
		for i, cd := range r.cachedDicts {
			if cd == nil {
				continue
			}
			col, ok := part.columnByName(resolvedNames[i])
			if !ok {
				continue
			}
			physName := col.Definition.Name
			colLC, hasColLC := r.lc.Columns[physName]
			colOK := hdrOK && metaOK && hasColLC && colLC.HasDictionary &&
				columnAssetVerifiedSectionCacheContains(r.rc.rootDir, r.ref, r.pview.fileIdentity, colLC.Dictionary.Offset, colLC.Dictionary.Length, colLC.Dictionary.Checksum)
			if !colOK {
				if err := r.ensureDictVerified(physName, true); err != nil {
					return err
				}
				hdrOK = true
				metaOK = true
			}
		}
		return nil
	}
	for i, cd := range r.cachedDicts {
		if cd == nil {
			continue
		}
		col, ok := part.columnByName(resolvedNames[i])
		if !ok {
			continue
		}
		physName := col.Definition.Name
		colLC, hasColLC := r.lc.Columns[physName]
		if !hasColLC || !colLC.HasDictionary ||
			!columnAssetVerifiedSectionCacheContains(r.rc.rootDir, r.ref, r.pview.fileIdentity, colLC.Dictionary.Offset, colLC.Dictionary.Length, colLC.Dictionary.Checksum) {
			if err := r.ensureDictVerified(physName, true); err != nil {
				return err
			}
		}
		// Monolithic v1 dictionary sections cover all columns in one checksummed range.
		return nil
	}
	return nil
}

func (r *rowFetchDictResolver) decodeCompressedMonolithicDictsOnce(
	part *typedColumnAdapterPart,
	resolvedNames []string,
	resolvedFields []TypedStorageField,
) error {
	var (
		modes      map[string]typedcolumn.DictionaryDecodeMode
		missIdxs   []int
		missCols   []typedColumnAdapterColumn
		missPartCs []typedcolumn.ColumnPartColumn
	)
	for i, name := range resolvedNames {
		if r.cachedDicts[i] != nil || resolvedFields[i].ValueType != ColumnStoreValueString {
			continue
		}
		col, ok := part.columnByName(name)
		if !ok || !typedColumnAdapterIsDictionaryColumnType(col.Definition.Type) {
			continue
		}
		partCol, ok := part.Part.Columns[col.Definition.Name]
		if !ok {
			continue
		}
		if partCol.Definition.Cardinality == 0 && typedColumnAdapterAllowsEmptyDictionary(col) {
			continue
		}
		if modes == nil {
			modes = make(map[string]typedcolumn.DictionaryDecodeMode, 16)
			modes[typedColumnAdapterMetadataDictionary] = typedcolumn.DictionaryDecodeMode{Forward: true}
		}
		modes[col.Definition.Name] = typedcolumn.DictionaryDecodeMode{
			FlatValuesByCode:   true,
			SkipUTF8Validation: true,
		}
		missIdxs = append(missIdxs, i)
		missCols = append(missCols, col)
		missPartCs = append(missPartCs, partCol)
	}
	if len(missIdxs) == 0 {
		return nil
	}
	if err := r.ensureDictVerified(missCols[0].Definition.Name, true); err != nil {
		return err
	}
	typedColumnAdapterDictSectionDecodeCalls.Add(1)
	decoded, err := r.image.DictionariesForModesWithCardinalities(modes, r.lowCardinality)
	if err != nil {
		return err
	}
	if err := validateTypedColumnAdapterMetadataForPart(decoded.Forward, r.part.Columns, r.part.Part); err != nil {
		return err
	}
	r.metaValidated.Store(true)

	var toPublish []*columnBlockCachedDict
	var toPublishNames []string
	if r.cacheable && r.blockCache != nil {
		toPublish = make([]*columnBlockCachedDict, 0, len(missIdxs))
		toPublishNames = make([]string, 0, len(missIdxs))
	}
	for m, idx := range missIdxs {
		col := missCols[m]
		partCol := missPartCs[m]
		physName := col.Definition.Name
		var (
			flat         typedcolumn.FlatDictionary
			valuesByCode []string
			knownSorted  bool
		)
		if f, ok := decoded.FlatValuesByCode[physName]; ok {
			flat = f
			if flat.Len() == 0 && !(typedColumnAdapterAllowsEmptyDictionary(col) && partCol.Definition.Cardinality == 0) {
				return fmt.Errorf("collections: typed-column adapter image missing dictionary for %q", physName)
			}
			if err := validateTypedColumnAdapterStringDictionaryFlat(col, partCol.Definition.Cardinality, flat); err != nil {
				return err
			}
			knownSorted = true
		} else {
			valuesByCode = decoded.ValuesByCode[physName]
			if len(valuesByCode) == 0 && !(typedColumnAdapterAllowsEmptyDictionary(col) && partCol.Definition.Cardinality == 0) {
				return fmt.Errorf("collections: typed-column adapter image missing dictionary for %q", physName)
			}
			if err := validateTypedColumnAdapterStringDictionaryValuesByCode(col, partCol.Definition.Cardinality, valuesByCode); err != nil {
				return err
			}
		}
		utf8State := columnBlockDictUTF8Unknown
		if flat.AllASCII {
			utf8State = columnBlockDictUTF8Valid
		} else if flat.ValidUTF8Known {
			if flat.ValidUTF8 {
				utf8State = columnBlockDictUTF8Valid
			} else {
				utf8State = columnBlockDictUTF8Invalid
			}
		}
		cached := newColumnBlockCachedDictFromFlatWithState(flat.Arena, flat.Offsets, flat.AllASCII, utf8State, knownSorted, valuesByCode, nil, nil)
		r.cachedDicts[idx] = cached
		if r.cacheable && r.blockCache != nil {
			toPublish = append(toPublish, cached)
			toPublishNames = append(toPublishNames, physName)
		}
	}
	if len(toPublish) > 0 {
		r.blockCache.pruneMu.RLock()
		compactPart := r.blockCache.internPartKey(r.partKey)
		for i, cached := range toPublish {
			colID := r.blockCache.internCol(toPublishNames[i])
			if !r.blockCache.putDictCompact(compactPart, colID, columnBlockDictModeValuesByCode, cached) {
				cached.cacheRejected.Store(true)
			}
		}
		r.blockCache.pruneMu.RUnlock()
	}
	return nil
}

// resolveColumnCodesToStrings uses pre-populated cachedDicts when available.
// If any string column had a cache miss and will use point lookup or on-demand
// decode, ensureDictVerified / ensureAdapterMetadataValidated are called lazily.

func (r *rowFetchDictResolver) ensureDictVerified(physName string, needMeta bool) error {
	if !r.sectionScoped || r.lc == nil {
		return nil
	}
	r.dictVerifyMu.Lock()
	defer r.dictVerifyMu.Unlock()

	if r.lc.HasDictIndexHeader {
		if !r.dictIndexReady {
			dictSec, idxTable, err := verifyColumnPartDictionaryIndexHeader(r.rc, r.ref, r.pview, r.image, r.lc)
			if err != nil {
				return err
			}
			r.verifiedDictSec = dictSec
			r.dictIdxTable = idxTable
			r.dictIndexReady = true
		}
		if r.verifiedDictCol == nil {
			r.verifiedDictCol = make(map[string]bool, 8)
		}
		var pending [2]columnPartPendingSectionVerify
		p := pending[:0]
		if needMeta && !r.verifiedDictCol[typedColumnAdapterMetadataDictionary] {
			sec, present, err := resolveColumnPartV2DictEntrySection(r.verifiedDictSec, r.dictIdxTable, r.lc, typedColumnAdapterMetadataDictionary)
			if err != nil {
				return err
			}
			if present {
				p = append(p, columnPartPendingSectionVerify{label: "dictionary " + typedColumnAdapterMetadataDictionary, sec: sec})
			}
		}
		if physName != "" && !r.verifiedDictCol[physName] {
			sec, present, err := resolveColumnPartV2DictEntrySection(r.verifiedDictSec, r.dictIdxTable, r.lc, physName)
			if err != nil {
				return err
			}
			if present {
				p = append(p, columnPartPendingSectionVerify{label: "dictionary " + physName, sec: sec})
			}
		}
		if len(p) > 0 {
			if err := verifyColumnPartSectionChecksumsBatch(r.rc, r.ref, r.pview, p); err != nil {
				return err
			}
		}
		if needMeta {
			r.verifiedDictCol[typedColumnAdapterMetadataDictionary] = true
		}
		if physName != "" {
			r.verifiedDictCol[physName] = true
		}
		return nil
	}

	if r.monolithicDone {
		return nil
	}
	if colLC, ok := r.lc.Columns[physName]; ok && colLC.HasDictionary {
		if err := verifyColumnPartDictionarySectionForContract(r.rc, r.ref, r.pview, r.image, r.lc, physName, colLC.Dictionary); err != nil {
			return err
		}
		r.monolithicDone = true
		return nil
	}
	// Fallback: verify any declared dictionary contract section if this column
	// uses monolithic v1 dictionaries.
	for name, colLC := range r.lc.Columns {
		if colLC.HasDictionary {
			if err := verifyColumnPartDictionarySectionForContract(r.rc, r.ref, r.pview, r.image, r.lc, name, colLC.Dictionary); err != nil {
				return err
			}
			r.monolithicDone = true
			return nil
		}
	}
	r.monolithicDone = true
	return nil
}

func (r *rowFetchDictResolver) ensureAdapterMetadataValidated() error {
	if r.metaValidated.Load() {
		return nil
	}
	r.metaValidateMu.Lock()
	defer r.metaValidateMu.Unlock()
	if r.metaValidated.Load() {
		return nil
	}
	if err := r.ensureDictVerified("", true); err != nil {
		return err
	}
	decoded, err := r.image.DictionariesForModesWithCardinalities(
		map[string]typedcolumn.DictionaryDecodeMode{
			typedColumnAdapterMetadataDictionary: {Forward: true},
		},
		r.lowCardinality,
	)
	if err != nil {
		return err
	}
	if err := validateTypedColumnAdapterMetadataForPart(decoded.Forward, r.part.Columns, r.part.Part); err != nil {
		return err
	}
	r.metaValidated.Store(true)
	return nil
}

func (r *rowFetchDictResolver) canPointLookupColumn(col typedColumnAdapterColumn, partCol typedcolumn.ColumnPartColumn) bool {
	if !r.allowPoint || !r.hasDictSec {
		return false
	}
	if r.dictSec.Offset < 0 || r.dictSec.Length <= 0 || r.dictSec.Offset > len(r.raw) || r.dictSec.Length > len(r.raw)-r.dictSec.Offset {
		return false
	}
	// Only use point lookup on v2/v3 per-column indexed dictionaries (or
	// uncompressed dense sections); for compressed monolithic v1 sections,
	// full decode + caching is strictly better than re-decompressing the whole
	// monolithic section per column.
	if r.dictSec.Encoding != typedcolumn.EncodingDictionaryDense || r.dictSec.Compression != typedcolumn.CompressionNone {
		return false
	}
	if partCol.Definition.Cardinality == 0 {
		return false
	}
	return true
}

// resolveColumnCodesToStrings resolves dictionary codes for column ci into owned
// strings. If the dictionary is cached in blockCache, it uses O(1) slice lookups.
// On cache miss:
//   - When selected rows are small (<= rowFetchPointDictMaxRows) and the part uses
//     uncompressed indexed/dense dictionaries, it resolves only the distinct
//     requested codes via LookupDictionarySectionValuesAtCodes (never
//     decompressing or allocating a full multi-MB dictionary arena).
//   - Otherwise, it decodes the single column's dictionary (concurrently across
//     colWorkers) and caches it in blockCache when cacheable.
func (r *rowFetchDictResolver) resolveColumnCodesToStrings(
	ci int,
	col typedColumnAdapterColumn,
	partCol typedcolumn.ColumnPartColumn,
	codes []int64,
	rowValid []bool, // nil if all rows valid
	nullable bool,
	chargeMem func(int64) error,
) ([]string, []bool, bool, error) {
	nRows := len(codes)
	if err := chargeMem(int64(nRows) * 16); err != nil {
		return nil, nil, false, err
	}
	strs := make([]string, nRows)

	var valid []bool
	allValid := true
	if nullable {
		valid = make([]bool, nRows)
	}

	// Fast path 1: already cached in blockCache or pre-attached on col.
	cd := r.cachedDicts[ci]
	if cd == nil && col.cachedProjectedDict != nil && col.cachedProjectedDict.count() > 0 {
		cd = col.cachedProjectedDict
	}
	if cd != nil || len(col.DictionaryValuesByCode) > 0 {
		lookup := func(code int64) (string, bool) {
			if code < 0 || code > math.MaxInt {
				return "", false
			}
			if cd != nil {
				return cd.valueAt(int(code))
			}
			if int(code) < len(col.DictionaryValuesByCode) {
				return col.DictionaryValuesByCode[code], true
			}
			return "", false
		}
		for k := 0; k < nRows; k++ {
			if rowValid != nil && !rowValid[k] {
				allValid = false
				continue
			}
			if s, ok := lookup(codes[k]); ok {
				if err := chargeMem(int64(len(s))); err != nil {
					return nil, nil, false, err
				}
				strs[k] = strings.Clone(s)
				if valid != nil {
					valid[k] = true
				}
			} else {
				allValid = false
				if !nullable && valid == nil {
					if err := chargeMem(int64(nRows)); err != nil {
						return nil, nil, false, err
					}
					valid = make([]bool, nRows)
					for prev := 0; prev < k; prev++ {
						valid[prev] = true
					}
				}
			}
		}
		return strs, valid, allValid, nil
	}

	// Empty nullable dictionary: all rows must be null/missing or out-of-range.
	if partCol.Definition.Cardinality == 0 && typedColumnAdapterAllowsEmptyDictionary(col) {
		for k := 0; k < nRows; k++ {
			if rowValid != nil && !rowValid[k] {
				allValid = false
				continue
			}
			allValid = false
			if !nullable && valid == nil {
				if err := chargeMem(int64(nRows)); err != nil {
					return nil, nil, false, err
				}
				valid = make([]bool, nRows)
				for prev := 0; prev < k; prev++ {
					valid[prev] = true
				}
			}
		}
		return strs, valid, allValid, nil
	}

	physName := col.Definition.Name

	// Fast path 2: uncached tiny-row point lookup (avoids full dictionary decode
	// & multi-MB arena allocation on Verify mode or tight-RAM hosts).
	if r.canPointLookupColumn(col, partCol) {
		card := int64(partCol.Definition.Cardinality)
		// Count distinct valid codes in this request.
		var uniqCodesStack [rowFetchPointDictMaxRows]int64
		uniqCodes := uniqCodesStack[:0]
		for k := 0; k < nRows; k++ {
			if rowValid != nil && !rowValid[k] {
				continue
			}
			code := codes[k]
			if code < 0 || code >= card {
				continue
			}
			seen := false
			for _, uc := range uniqCodes {
				if uc == code {
					seen = true
					break
				}
			}
			if !seen {
				uniqCodes = append(uniqCodes, code)
			}
		}

		// When blockCache is enabled, decode & cache dictionaries in parallel
		// across colWorkers so subsequent hot fetches are O(1) zero-decode hits.
		// Prefer point lookup when:
		//   1. No valid codes need decoding (len(uniqCodes) == 0),
		//   2. Caching is disabled (e.g. ReadIntegrityVerify / nil blockCache)
		//      and <= 4 distinct codes are needed, OR
		//   3. The dictionary is huge (> 65536 entries) with <= 2 distinct codes
		//      and its estimated arena footprint exceeds the blockCache entry
		//      budget (tight-RAM hosts where caching a multi-10MB dict would
		//      either be rejected or evict hot blocks).
		usePointLookup := len(uniqCodes) == 0 ||
			(!r.cacheable && len(uniqCodes) <= 4)
		if !usePointLookup && r.cacheable && card > rowFetchPointDictHugeCardinality && len(uniqCodes) <= 2 && r.blockCache != nil {
			estBytes := card * 64
			if maxB := r.blockCache.maxBytes; maxB > 0 && estBytes > maxB/16 {
				usePointLookup = true
			}
		}
		if usePointLookup {
			if len(uniqCodes) > 0 {
				if err := r.ensureAdapterMetadataValidated(); err != nil {
					return nil, nil, false, err
				}
				if err := r.ensureDictVerified(physName, false); err != nil {
					return nil, nil, false, err
				}
			}
			dictPayload := r.raw[r.dictSec.Offset : r.dictSec.Offset+r.dictSec.Length]
			var uniqValsStack [rowFetchPointDictMaxRows]string
			uniqVals := uniqValsStack[:len(uniqCodes)]
			if len(uniqCodes) > 0 {
				singleReq := make(map[string]int64, 1)
				for u, uc := range uniqCodes {
					singleReq[physName] = uc
					resolved, err := typedcolumn.LookupDictionarySectionValuesAtCodes(r.dictSec, dictPayload, singleReq, r.lowCardinality)
					if err != nil {
						return nil, nil, false, err
					}
					val, ok := resolved[physName]
					if !ok {
						return nil, nil, false, fmt.Errorf("collections: typed-column adapter image missing dictionary value for %q code %d", physName, uc)
					}
					uniqVals[u] = val
				}
			}
			for k := 0; k < nRows; k++ {
				if rowValid != nil && !rowValid[k] {
					allValid = false
					continue
				}
				code := codes[k]
				if code < 0 || code >= card {
					allValid = false
					if !nullable && valid == nil {
						if err := chargeMem(int64(nRows)); err != nil {
							return nil, nil, false, err
						}
						valid = make([]bool, nRows)
						for prev := 0; prev < k; prev++ {
							valid[prev] = true
						}
					}
					continue
				}
				var s string
				for u, uc := range uniqCodes {
					if uc == code {
						s = uniqVals[u]
						break
					}
				}
				if err := chargeMem(int64(len(s))); err != nil {
					return nil, nil, false, err
				}
				strs[k] = strings.Clone(s)
				if valid != nil {
					valid[k] = true
				}
			}
			return strs, valid, allValid, nil
		}
	}

	// Fast path 3: full per-column dictionary decode (runs in parallel across
	// colWorkers) with blockCache population when cacheable.
	decodedDict, err := r.decodeAndCacheSingleColumnDict(col, partCol)
	if err != nil {
		return nil, nil, false, err
	}
	for k := 0; k < nRows; k++ {
		if rowValid != nil && !rowValid[k] {
			allValid = false
			continue
		}
		code := codes[k]
		if code >= 0 && code <= math.MaxInt {
			if s, ok := decodedDict.valueAt(int(code)); ok {
				if err := chargeMem(int64(len(s))); err != nil {
					return nil, nil, false, err
				}
				strs[k] = strings.Clone(s)
				if valid != nil {
					valid[k] = true
				}
				continue
			}
		}
		allValid = false
		if !nullable && valid == nil {
			if err := chargeMem(int64(nRows)); err != nil {
				return nil, nil, false, err
			}
			valid = make([]bool, nRows)
			for prev := 0; prev < k; prev++ {
				valid[prev] = true
			}
		}
	}
	return strs, valid, allValid, nil
}

func (r *rowFetchDictResolver) decodeAndCacheSingleColumnDict(
	col typedColumnAdapterColumn,
	partCol typedcolumn.ColumnPartColumn,
) (*columnBlockCachedDict, error) {
	physName := col.Definition.Name
	if err := r.ensureDictVerified(physName, !r.metaValidated.Load()); err != nil {
		return nil, err
	}

	needMeta := !r.metaValidated.Load()
	modes := make(map[string]typedcolumn.DictionaryDecodeMode, 2)
	if needMeta {
		modes[typedColumnAdapterMetadataDictionary] = typedcolumn.DictionaryDecodeMode{Forward: true}
	}
	modes[physName] = typedcolumn.DictionaryDecodeMode{
		FlatValuesByCode:   true,
		SkipUTF8Validation: true,
	}

	typedColumnAdapterDictSectionDecodeCalls.Add(1)
	decoded, err := r.image.DictionariesForModesWithCardinalities(modes, r.lowCardinality)
	if err != nil {
		return nil, err
	}
	if needMeta {
		r.metaValidateMu.Lock()
		if !r.metaValidated.Load() {
			if err := validateTypedColumnAdapterMetadataForPart(decoded.Forward, r.part.Columns, r.part.Part); err != nil {
				r.metaValidateMu.Unlock()
				return nil, err
			}
			r.metaValidated.Store(true)
		}
		r.metaValidateMu.Unlock()
	}

	var (
		flat         typedcolumn.FlatDictionary
		valuesByCode []string
		knownSorted  bool
	)
	var hasFlat bool
	flat, hasFlat = decoded.FlatValuesByCode[physName]
	if hasFlat {
		if flat.Len() == 0 && !(typedColumnAdapterAllowsEmptyDictionary(col) && partCol.Definition.Cardinality == 0) {
			return nil, fmt.Errorf("collections: typed-column adapter image missing dictionary for %q", physName)
		}
		if err := validateTypedColumnAdapterStringDictionaryFlat(col, partCol.Definition.Cardinality, flat); err != nil {
			return nil, err
		}
		knownSorted = true
	} else {
		valuesByCode = decoded.ValuesByCode[physName]
		if len(valuesByCode) == 0 && !(typedColumnAdapterAllowsEmptyDictionary(col) && partCol.Definition.Cardinality == 0) {
			return nil, fmt.Errorf("collections: typed-column adapter image missing dictionary for %q", physName)
		}
		if err := validateTypedColumnAdapterStringDictionaryValuesByCode(col, partCol.Definition.Cardinality, valuesByCode); err != nil {
			return nil, err
		}
	}

	utf8State := columnBlockDictUTF8Unknown
	if flat.AllASCII {
		utf8State = columnBlockDictUTF8Valid
	} else if flat.ValidUTF8Known {
		if flat.ValidUTF8 {
			utf8State = columnBlockDictUTF8Valid
		} else {
			utf8State = columnBlockDictUTF8Invalid
		}
	}
	cached := newColumnBlockCachedDictFromFlatWithState(flat.Arena, flat.Offsets, flat.AllASCII, utf8State, knownSorted, valuesByCode, nil, nil)
	if r.cacheable && r.blockCache != nil {
		r.blockCache.pruneMu.RLock()
		compactPart := r.blockCache.internPartKey(r.partKey)
		colID := r.blockCache.internCol(physName)
		if !r.blockCache.putDictCompact(compactPart, colID, columnBlockDictModeValuesByCode, cached) {
			cached.cacheRejected.Store(true)
		}
		r.blockCache.pruneMu.RUnlock()
	}
	return cached, nil
}

// ErrColumnPartNotFound is returned by FetchProjectedColumnRows when a
// requested (Generation, PartID) typed_column_part is no longer present in the
// active collection manifest (for example, after a concurrent compaction).
var ErrColumnPartNotFound = errors.New("collections: typed column part not found in active manifest")

// ErrColumnRowFetchMemoryLimitExceeded is returned by FetchProjectedColumnRows
// when retained materialized column buffers exceed ColumnarRowFetchOptions.MaxMemoryBytes.
var ErrColumnRowFetchMemoryLimitExceeded = errors.New("collections: targeted column row fetch exceeded memory limit")

// ColumnarPartRowRequest specifies the physical row indices to materialize from
// a single typed_column_part identified by (Generation, PartID).
type ColumnarPartRowRequest struct {
	Generation uint64
	PartID     uint64
	Rows       []int
}

// ColumnarPartRowBatch holds the materialized column slices for a single
// ColumnarPartRowRequest, aligned 1:1 with the caller's request.Rows slice.
// All returned slices and strings are owned copies safe to retain after
// FetchProjectedColumnRows returns.
type ColumnarPartRowBatch struct {
	Generation uint64
	PartID     uint64
	Rows       int
	Columns    []ProjectedColumnSlice
}

// ColumnarRowFetchOptions controls targeted multi-column row materialization.
type ColumnarRowFetchOptions struct {
	ReadIntegrity  ColumnAssetReadIntegrity
	MaxMemoryBytes int64
	Workers        int
}

// ColumnarRowFetchStats summarizes a completed targeted multi-column row fetch.
type ColumnarRowFetchStats struct {
	PartsFetched    int64
	RowsFetched     int64
	GranulesDecoded int64
	BytesAllocated  int64
}

type columnarPartKey struct {
	generation uint64
	partID     uint64
}

// FetchProjectedColumnRows materializes only the requested columns for the
// requested (Generation, PartID, rowIdx) coordinates directly from
// typed_column_part assets, decoding only the granules/blocks that cover the
// requested rows.
func (c *Collection) FetchProjectedColumnRows(
	ctx context.Context,
	columnNames []string,
	requests []ColumnarPartRowRequest,
	opts ColumnarRowFetchOptions,
) ([]ColumnarPartRowBatch, ColumnarRowFetchStats, error) {
	if c == nil {
		return nil, ColumnarRowFetchStats{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, ColumnarRowFetchStats{}, err
	}
	if len(requests) == 0 {
		return nil, ColumnarRowFetchStats{}, nil
	}
	if len(columnNames) == 0 {
		out := make([]ColumnarPartRowBatch, len(requests))
		for i, req := range requests {
			out[i] = ColumnarPartRowBatch{
				Generation: req.Generation,
				PartID:     req.PartID,
				Rows:       len(req.Rows),
			}
		}
		return out, ColumnarRowFetchStats{}, nil
	}
	if c.RLSEnabled() {
		_, _, bypass, err := c.ResolveRLSPrincipal(ctx)
		if err != nil {
			return nil, ColumnarRowFetchStats{}, err
		}
		if !bypass {
			return nil, ColumnarRowFetchStats{}, fmt.Errorf("%w: targeted column row fetch is disabled when RLS is enforced", ErrColumnQueryPlanUnsupported)
		}
	}

	view, closeView, err := c.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if closeView != nil {
		defer closeView()
	}
	if err != nil {
		if strings.Contains(err.Error(), "requires active column manifest") {
			return nil, ColumnarRowFetchStats{}, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
		}
		return nil, ColumnarRowFetchStats{}, err
	}
	if !view.ColumnStoreEnabled {
		return nil, ColumnarRowFetchStats{}, fmt.Errorf("%w: typed storage not enabled", ErrColumnQueryPlanUnsupported)
	}
	if len(view.TypedColumnPartRefs) == 0 {
		return nil, ColumnarRowFetchStats{}, fmt.Errorf("%w: no typed_column_part assets in manifest", ErrColumnPartNotFound)
	}

	fields := columnStoreTypedColumnPartFields(view.FullConfig)
	readIntegrity := opts.ReadIntegrity
	if readIntegrity == "" {
		readIntegrity = ColumnAssetReadIntegrityCachedVerify
	}

	evolutionCfg := columnPhysicalScanEvolutionConfig(view)
	adapterOpts := typedColumnAdapterOptions{
		Fields:                fields,
		SchemaVersion:         uint32(view.FullConfig.SchemaHash),
		AllowSchemaEvolution:  evolutionCfg != nil,
		SchemaEvolutionConfig: evolutionCfg,
	}
	schemaEntry, err := getOrBuildRowFetchSchemaEntry(adapterOpts.SchemaVersion, adapterOpts.AllowSchemaEvolution, fields, adapterOpts)
	if err != nil {
		return nil, ColumnarRowFetchStats{}, err
	}
	fieldByName := schemaEntry.fieldByName
	schemaCtx := schemaEntry.schemaCtx

	var (
		hasDictCols       bool
		resolvedNamesBuf  [128]string
		resolvedFieldsBuf [128]TypedStorageField
		resolvedNames     []string
		resolvedFields    []TypedStorageField
	)
	if len(columnNames) <= len(resolvedNamesBuf) {
		resolvedNames = resolvedNamesBuf[:len(columnNames)]
		resolvedFields = resolvedFieldsBuf[:len(columnNames)]
	} else {
		resolvedNames = make([]string, len(columnNames))
		resolvedFields = make([]TypedStorageField, len(columnNames))
	}
	for i, name := range columnNames {
		f, ok := fieldByName[name]
		if !ok {
			return nil, ColumnarRowFetchStats{}, fmt.Errorf("%w: column %q not declared in typed storage", ErrColumnQueryPlanUnsupported, name)
		}
		if !ColumnarProjectedScanSupportsType(f.ValueType) {
			return nil, ColumnarRowFetchStats{}, fmt.Errorf("%w: column %q value_type %q unsupported for columnar projection", ErrColumnQueryPlanUnsupported, name, f.ValueType)
		}
		colName := f.Name
		if colName == "" {
			colName = f.Path
		}
		resolvedNames[i] = colName
		resolvedFields[i] = f
		if projectedColumnKindForValueType(f.ValueType) == ProjectedColumnString {
			hasDictCols = true
		}
	}

	var typedRefByKey map[columnarPartKey]columnManifestAssetRefForScan
	if len(requests) > 4 || len(view.TypedColumnPartRefs) > 32 {
		typedRefByKey = make(map[columnarPartKey]columnManifestAssetRefForScan, len(view.TypedColumnPartRefs))
		for _, ref := range view.TypedColumnPartRefs {
			typedRefByKey[columnarPartKey{
				generation: ref.Ref.Generation,
				partID:     ref.Ref.PartID,
			}] = ref
		}
	}
	lookupTypedRef := func(gen, partID uint64) (columnManifestAssetRefForScan, bool) {
		if typedRefByKey != nil {
			ref, ok := typedRefByKey[columnarPartKey{generation: gen, partID: partID}]
			return ref, ok
		}
		for i := range view.TypedColumnPartRefs {
			ref := view.TypedColumnPartRefs[i]
			if ref.Ref.Generation == gen && ref.Ref.PartID == partID {
				return ref, true
			}
		}
		return columnManifestAssetRefForScan{}, false
	}

	blockCache := activeColumnBlockCache()
	allowMetaCache := readIntegrity != ColumnAssetReadIntegrityVerify &&
		readIntegrity != ColumnAssetReadIntegritySkipChecksums &&
		view.ColumnAssetRootDir != ""
	allowBlockCache := blockCache != nil && blockCache.enabled() && allowMetaCache
	cleanRootDir := ""
	if view.ColumnAssetRootDir != "" {
		cleanRootDir = filepath.Clean(view.ColumnAssetRootDir)
	}

	workers := opts.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	if workers < 1 {
		workers = 1
	}
	reqWorkers := workers
	if reqWorkers > len(requests) {
		reqWorkers = len(requests)
	}
	colWorkers := 1
	if len(resolvedNames) >= 16 && workers > 1 {
		colWorkers = workers / reqWorkers
		if colWorkers < 1 {
			colWorkers = 1
		}
		if colWorkers > len(resolvedNames) {
			colWorkers = len(resolvedNames)
		}
	}

	out := make([]ColumnarPartRowBatch, len(requests))
	var (
		retainedBytes   atomic.Int64
		partsFetched    atomic.Int64
		rowsFetched     atomic.Int64
		granulesDecoded atomic.Int64
		firstErr        error
		errOnce         sync.Once
		cancelFlag      atomic.Bool
	)
	setErr := func(e error) {
		if e != nil {
			errOnce.Do(func() {
				firstErr = e
				cancelFlag.Store(true)
			})
		}
	}
	chargeMem := func(delta int64) error {
		if delta <= 0 {
			return nil
		}
		total := retainedBytes.Add(delta)
		if opts.MaxMemoryBytes > 0 && total > opts.MaxMemoryBytes {
			return ErrColumnRowFetchMemoryLimitExceeded
		}
		return nil
	}

	processRequest := func(reqIdx int, rc *columnPhysicalAssetReadCache, reusePart *typedColumnAdapterPart) bool {
		if cancelFlag.Load() || ctx.Err() != nil {
			if ctx.Err() != nil {
				setErr(ctx.Err())
			}
			return false
		}
		req := requests[reqIdx]
		if len(req.Rows) == 0 {
			out[reqIdx] = ColumnarPartRowBatch{
				Generation: req.Generation,
				PartID:     req.PartID,
				Rows:       0,
				Columns:    make([]ProjectedColumnSlice, len(resolvedNames)),
			}
			return true
		}

		typedRef, ok := lookupTypedRef(req.Generation, req.PartID)
		if !ok {
			setErr(fmt.Errorf("%w: generation=%d part_id=%d", ErrColumnPartNotFound, req.Generation, req.PartID))
			return false
		}

		partKey, partCacheable := columnBlockPartKeyForCleanRoot(cleanRootDir, typedRef.Ref)
		metaCacheable := allowMetaCache && partCacheable
		cacheable := allowBlockCache && partCacheable

		// Prefer section-scoped lazy mmap under CachedVerify so fetching a handful
		// of rows never triggers a full-part CRC32 scan of a multi-100 MB .tca file.
		// Every metadata, data block, and dictionary section touched is CRC32-verified
		// fail-closed against the part's layout contract before decoding.
		var (
			raw           []byte
			pview         columnPhysicalAssetProjectedView
			usedLazy      bool
			lc            *columnPartLayoutChecksums
			sectionScoped bool
		)
		if readIntegrity == ColumnAssetReadIntegrityCachedVerify {
			var lazyErr error
			pview, usedLazy, lazyErr = rc.acquireProjectedMappedView(typedRef.Ref)
			if lazyErr != nil {
				setErr(fmt.Errorf("collections: targeted row fetch read generation=%d part_id=%d: %w", req.Generation, req.PartID, lazyErr))
				return false
			}
		}
		if usedLazy {
			raw = pview.raw
			if pview.sectionScoped {
				var (
					hdrImg   typedcolumn.ColumnPartImage
					hasHK    bool
					hk       columnPartHeaderCacheKey
					parseErr error
				)
				if metaCacheable && cleanRootDir != "" {
					hk, hasHK = columnPartHeaderCacheKeyForCleanRoot(cleanRootDir, typedRef.Ref)
					if hasHK && columnAssetVerifiedSectionCacheContains(rc.rootDir, typedRef.Ref, pview.fileIdentity, columnAssetVerifiedPartMetaSentinelOffset, 0, 0) {
						if cachedLC, okLC := globalColumnPartHeaderCache.getLayoutChecksums(hk); okLC {
							lc = cachedLC
						}
					}
				}
				if lc == nil {
					hdrImg, parseErr = typedcolumn.ParseColumnPartImage(raw)
					if parseErr != nil {
						setErr(fmt.Errorf("collections: targeted row fetch parse generation=%d part_id=%d: %w", req.Generation, req.PartID, parseErr))
						return false
					}
					var metaErr error
					lc, metaErr = verifyColumnPartMetadataSections(rc, typedRef.Ref, pview, hdrImg, true, metaCacheable)
					if metaErr != nil {
						setErr(fmt.Errorf("collections: targeted row fetch verify generation=%d part_id=%d: %w", req.Generation, req.PartID, metaErr))
						return false
					}
					if hasHK {
						globalColumnPartHeaderCache.putHeader(hk, hdrImg)
					}
				}
				sectionScoped = lc != nil
			}
		} else {
			var err error
			raw, err = rc.read(typedRef.Ref, nil)
			if err != nil {
				setErr(fmt.Errorf("collections: targeted row fetch read generation=%d part_id=%d: %w", req.Generation, req.PartID, err))
				return false
			}
		}

		parsed, err := typedColumnAdapterParseProjectedPartMetadataCachedWithSchema(
			adapterOpts,
			schemaCtx,
			view.ColumnAssetRootDir,
			typedRef.Ref,
			raw,
			false,
			metaCacheable,
			reusePart,
		)
		if err != nil {
			setErr(fmt.Errorf("collections: targeted row fetch parse generation=%d part_id=%d: %w", req.Generation, req.PartID, err))
			return false
		}
		if parsed.part.isPreEvolution() {
			for _, name := range resolvedNames {
				if !parsed.part.hasPhysicalColumn(name) {
					setErr(fmt.Errorf("%w: pre-evolution typed_column_part missing column %q", ErrColumnQueryPlanUnsupported, name))
					return false
				}
			}
		}
		part, rowCount := parsed.part, parsed.rowCount

		sortedRows, remap, err := normalizeRequestedPartRows(req.Rows, rowCount)
		if err != nil {
			setErr(fmt.Errorf("collections: targeted row fetch generation=%d part_id=%d: %w", req.Generation, req.PartID, err))
			return false
		}

		// Verify only the selected column blocks (or sections when selective block
		// CRC32 is unavailable) before any parallel column decode.
		if sectionScoped {
			if err := verifyRowFetchSelectedColumnBlocks(rc, typedRef.Ref, pview, parsed.image, part, lc, resolvedNames, sortedRows); err != nil {
				setErr(fmt.Errorf("collections: targeted row fetch verify generation=%d part_id=%d: %w", req.Generation, req.PartID, err))
				return false
			}
		}

		var dictResolver rowFetchDictResolver
		if hasDictCols {
			if err := dictResolver.initForPart(
				part,
				parsed.image,
				raw,
				resolvedNames,
				resolvedFields,
				sortedRows,
				blockCache,
				partKey,
				cacheable,
				sectionScoped,
				rc,
				typedRef.Ref,
				pview,
				lc,
			); err != nil {
				setErr(fmt.Errorf("collections: targeted row fetch dictionaries generation=%d part_id=%d: %w", req.Generation, req.PartID, err))
				return false
			}
		}

		// Determine if any requested column requires attached block payloads
		// (i.e., cannot be served directly from detached blockDataOffsets via
		// block-cacheable granule decode or primitive-scalar decode). With PCO
		// and primitive scalars handled directly via resolveBlockGranule,
		// hot/cold Q24 never runs ensureAttachedColumnPart.
		needAttach := false
		if part.detachedPayloads {
			for i, name := range resolvedNames {
				if canDecodeDetachedRowFetchColumn(part, name, resolvedFields[i]) {
					continue
				}
				needAttach = true
				break
			}
		}
		if needAttach && part.detachedPayloads {
			if err := part.ensureAttachedColumnPart(); err != nil {
				setErr(fmt.Errorf("collections: targeted row fetch attach generation=%d part_id=%d: %w", req.Generation, req.PartID, err))
				return false
			}
		}

		// Guard against non-block-cacheable dictionary string columns that fall
		// back to decodeTypedColumnSelectedRows: pre-decode dictionaries for any
		// dictionary-typed string column not handled by block-cache + dictResolver.
		needPreDict := false
		if hasDictCols {
			for i, name := range resolvedNames {
				if resolvedFields[i].ValueType != ColumnStoreValueString {
					continue
				}
				col, ok := part.columnByName(name)
				if !ok || !typedColumnAdapterIsDictionaryColumnType(col.Definition.Type) {
					continue
				}
				if !isBlockCacheableRowFetchColumnWithResolver(part, name, resolvedFields[i], &dictResolver) {
					needPreDict = true
					break
				}
			}
		}
		if needPreDict {
			preDictModes := make(map[string]typedColumnAdapterDictionaryMode, 16)
			for i, f := range resolvedFields {
				if projectedColumnKindForValueType(f.ValueType) == ProjectedColumnString {
					preDictModes[resolvedNames[i]] = typedColumnAdapterDictionaryMode{ValuesByCode: true}
				}
			}
			if sectionScoped {
				if err := verifyColumnPartDictionaryModesIfCompact(rc, typedRef.Ref, pview, parsed.image, part, lc, preDictModes); err != nil {
					setErr(fmt.Errorf("collections: targeted row fetch dictionaries verify generation=%d part_id=%d: %w", req.Generation, req.PartID, err))
					return false
				}
			}
			preOpts := adapterOpts
			preOpts.DictionaryModes = preDictModes
			if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, preOpts, blockCache, partKey, cacheable); err != nil {
				setErr(fmt.Errorf("collections: targeted row fetch dictionaries generation=%d part_id=%d: %w", req.Generation, req.PartID, err))
				return false
			}
		}

		var resolverPtr *rowFetchDictResolver
		if hasDictCols {
			resolverPtr = &dictResolver
		}

		cols, partGranules, err := decodeTypedColumnSelectedRowsParallel(
			ctx,
			part,
			resolvedNames,
			resolvedFields,
			sortedRows,
			remap,
			blockCache,
			partKey,
			cacheable,
			colWorkers,
			resolverPtr,
			&cancelFlag,
			chargeMem,
		)
		if err != nil {
			if errors.Is(err, ErrColumnRowFetchMemoryLimitExceeded) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				setErr(err)
			} else {
				setErr(fmt.Errorf("collections: targeted row fetch decode generation=%d part_id=%d: %w", req.Generation, req.PartID, err))
			}
			return false
		}

		out[reqIdx] = ColumnarPartRowBatch{
			Generation: req.Generation,
			PartID:     req.PartID,
			Rows:       len(req.Rows),
			Columns:    cols,
		}
		partsFetched.Add(1)
		rowsFetched.Add(int64(len(req.Rows)))
		granulesDecoded.Add(int64(partGranules))
		return true
	}

	if reqWorkers == 1 {
		rc, err := newColumnPhysicalAssetReadCacheForView(view, readIntegrity)
		if err != nil {
			return nil, ColumnarRowFetchStats{}, err
		}
		rc.returnViews = true
		defer func() { _ = rc.close() }()
		var reusePart typedColumnAdapterPart
		for reqIdx := range requests {
			if !processRequest(reqIdx, &rc, &reusePart) {
				break
			}
		}
	} else {
		var nextReq atomic.Int64
		var wg sync.WaitGroup
		for w := 0; w < reqWorkers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				rc, err := newColumnPhysicalAssetReadCacheForView(view, readIntegrity)
				if err != nil {
					setErr(err)
					return
				}
				rc.returnViews = true
				defer func() { _ = rc.close() }()
				var reusePart typedColumnAdapterPart
				for {
					if cancelFlag.Load() || ctx.Err() != nil {
						if ctx.Err() != nil {
							setErr(ctx.Err())
						}
						return
					}
					reqIdx := int(nextReq.Add(1) - 1)
					if reqIdx >= len(requests) {
						return
					}
					if !processRequest(reqIdx, &rc, &reusePart) {
						return
					}
				}
			}()
		}
		wg.Wait()
	}

	stats := ColumnarRowFetchStats{
		PartsFetched:    partsFetched.Load(),
		RowsFetched:     rowsFetched.Load(),
		GranulesDecoded: granulesDecoded.Load(),
		BytesAllocated:  retainedBytes.Load(),
	}
	if firstErr != nil {
		return nil, stats, firstErr
	}
	return out, stats, nil
}

// normalizeRequestedPartRows validates row indices against rowCount and returns
// strictly increasing unique row indices. If reqRows is already strictly
// increasing, remap is nil and sortedRows aliases reqRows. Otherwise remap[i]
// gives the index in sortedRows corresponding to reqRows[i].
func normalizeRequestedPartRows(reqRows []int, rowCount int) (sortedRows []int, remap []int, err error) {
	strictlyInc := true
	prev := -1
	for i, r := range reqRows {
		if r < 0 || r >= rowCount {
			return nil, nil, fmt.Errorf("row[%d]=%d outside part rows=%d", i, r, rowCount)
		}
		if r <= prev {
			strictlyInc = false
		}
		prev = r
	}
	if strictlyInc {
		return reqRows, nil, nil
	}

	type rowPos struct {
		row int
		pos int
	}
	pairs := make([]rowPos, len(reqRows))
	for i, r := range reqRows {
		pairs[i] = rowPos{row: r, pos: i}
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].row != pairs[j].row {
			return pairs[i].row < pairs[j].row
		}
		return pairs[i].pos < pairs[j].pos
	})
	sortedRows = make([]int, 0, len(reqRows))
	remap = make([]int, len(reqRows))
	for _, p := range pairs {
		if len(sortedRows) == 0 || sortedRows[len(sortedRows)-1] != p.row {
			sortedRows = append(sortedRows, p.row)
		}
		remap[p.pos] = len(sortedRows) - 1
	}
	return sortedRows, remap, nil
}

func adapterColumnHasDictValues(col typedColumnAdapterColumn) bool {
	return (col.cachedProjectedDict != nil && col.cachedProjectedDict.count() > 0) || len(col.DictionaryValuesByCode) > 0
}

func adapterColumnDictValueAt(col typedColumnAdapterColumn, code int64) (string, bool) {
	if code < 0 {
		return "", false
	}
	if col.cachedProjectedDict != nil {
		return col.cachedProjectedDict.valueAt(int(code))
	}
	if int(code) < len(col.DictionaryValuesByCode) {
		return col.DictionaryValuesByCode[code], true
	}
	return "", false
}

// verifyRowFetchSelectedColumnBlocks verifies only the blocks covering
// sortedRows for each requested column using Layout Contract v4 per-block
// PayloadCRC32 when available, falling back cleanly to whole-column section
// verification when selective block CRC32 is unavailable or when blocks do not
// align across columns.
func verifyRowFetchSelectedColumnBlocks(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	image typedcolumn.ColumnPartImage,
	part *typedColumnAdapterPart,
	lc *columnPartLayoutChecksums,
	colNames []string,
	sortedRows []int,
) error {
	if !pview.sectionScoped || lc == nil || len(colNames) == 0 || len(sortedRows) == 0 {
		return nil
	}
	// Fast O(1) zero-alloc path: if every requested column's whole data section
	// is already cached in the process-wide verified-section cache for this
	// exact (rootDir, ref, fileIdentity, offset, length, checksum), skip the
	// per-section slice allocations and O(N^2) manifest section scans.
	allWholeVerified := true
	for _, name := range colNames {
		physName := name
		if part != nil {
			if col, ok := part.columnByName(name); ok {
				physName = col.Definition.Name
			}
		}
		colLC, ok := lc.Columns[physName]
		if !ok || colLC.HasOffsetsValues ||
			!columnAssetVerifiedSectionCacheContains(rc.rootDir, ref, pview.fileIdentity, colLC.Section.Offset, colLC.Section.Length, colLC.Section.Checksum) {
			allWholeVerified = false
			break
		}
	}
	if allWholeVerified {
		return nil
	}
	// Check if all requested columns share a uniform block layout (the common
	// case for typed_column_part assets). If so, build a single keepBlock mask
	// and delegate directly to verifyColumnPartSelectedBlockChecksums.
	if part != nil && part.Part != nil {
		var refBlocks []typedcolumn.ColumnBlock
		uniform := true
		for _, name := range colNames {
			col, ok := part.columnByName(name)
			if !ok {
				uniform = false
				break
			}
			partCol, ok := part.Part.Columns[col.Definition.Name]
			if !ok || len(partCol.Blocks) == 0 {
				uniform = false
				break
			}
			if refBlocks == nil {
				refBlocks = partCol.Blocks
				continue
			}
			if len(partCol.Blocks) != len(refBlocks) {
				uniform = false
				break
			}
			for bi := range refBlocks {
				if partCol.Blocks[bi].Descriptor.FirstRow != refBlocks[bi].Descriptor.FirstRow ||
					partCol.Blocks[bi].Descriptor.RowCount != refBlocks[bi].Descriptor.RowCount {
					uniform = false
					break
				}
			}
			if !uniform {
				break
			}
		}
		if uniform && len(refBlocks) > 0 {
			var maskStack [128]bool
			var keepBlock []bool
			if len(refBlocks) <= len(maskStack) {
				keepBlock = maskStack[:len(refBlocks)]
			} else {
				keepBlock = make([]bool, len(refBlocks))
			}
			rowPos := 0
			keptCount := 0
			for bi := range refBlocks {
				first := refBlocks[bi].Descriptor.FirstRow
				limit := first + refBlocks[bi].Descriptor.RowCount
				for rowPos < len(sortedRows) && sortedRows[rowPos] < first {
					rowPos++
				}
				if rowPos < len(sortedRows) && sortedRows[rowPos] < limit {
					keepBlock[bi] = true
					keptCount++
					for rowPos < len(sortedRows) && sortedRows[rowPos] < limit {
						rowPos++
					}
				}
				if rowPos >= len(sortedRows) {
					break
				}
			}
			// Zero-alloc hot path for multi-block selective verification: if
			// every selected block across all requested columns is already in
			// the verified-section cache, return immediately.
			if keptCount > 0 && keptCount < len(refBlocks) {
				allBlocksVerified := true
				for _, name := range colNames {
					physName := name
					if col, ok := part.columnByName(name); ok {
						physName = col.Definition.Name
					}
					colLC, ok := lc.Columns[physName]
					if !ok || colLC.HasOffsetsValues {
						allBlocksVerified = false
						break
					}
					if columnAssetVerifiedSectionCacheContains(rc.rootDir, ref, pview.fileIdentity, colLC.Section.Offset, colLC.Section.Length, colLC.Section.Checksum) {
						continue
					}
					if !colLC.HasBlockCRC32() || colLC.BlockCount != len(keepBlock) {
						allBlocksVerified = false
						break
					}
					blocks, okBlocks := lc.ColumnBlocks(physName)
					if !okBlocks || len(blocks) != len(keepBlock) {
						allBlocksVerified = false
						break
					}
					for bi, keep := range keepBlock {
						if !keep {
							continue
						}
						br := blocks[bi]
						bOff, bLen, err := validateColumnPartBlockRange(physName, colLC, part, bi, br)
						if err != nil || !columnAssetVerifiedSectionCacheContains(rc.rootDir, ref, pview.fileIdentity, bOff, bLen, br.PayloadCRC32) {
							allBlocksVerified = false
							break
						}
					}
					if !allBlocksVerified {
						break
					}
				}
				if allBlocksVerified {
					return nil
				}
			}
			return verifyColumnPartSelectedBlockChecksums(rc, ref, pview, image, part, lc, colNames, nil, keepBlock)
		}
	}
	return verifyColumnPartProjectedColumnSections(rc, ref, pview, image, part, lc, colNames, nil)
}

func isBlockCacheableInt64BlockEncoding(enc typedcolumn.Encoding) bool {
	switch enc {
	case typedcolumn.EncodingRawInt64,
		typedcolumn.EncodingDeltaVarint,
		typedcolumn.EncodingDoubleDeltaVarint,
		typedcolumn.EncodingDeltaBitpack,
		typedcolumn.EncodingFORBitpack,
		typedcolumn.EncodingInt64RLE,
		typedcolumn.EncodingPCO:
		return true
	default:
		return false
	}
}

func isBlockCacheableRowFetchColumn(part *typedColumnAdapterPart, name string, field TypedStorageField) bool {
	return isBlockCacheableRowFetchColumnWithResolver(part, name, field, nil)
}

func isBlockCacheableRowFetchColumnWithResolver(part *typedColumnAdapterPart, name string, field TypedStorageField, dictResolver *rowFetchDictResolver) bool {
	if part == nil || part.Part == nil {
		return false
	}
	col, ok := part.columnByName(name)
	if !ok {
		return false
	}
	partCol, ok := part.Part.Columns[col.Definition.Name]
	if !ok {
		return false
	}

	// Verify every block's encoding is supported by our block-cache granule
	// decoder (including EncodingPCO and per-block mixed encodings).
	if !field.Nullable {
		switch field.ValueType {
		case ColumnStoreValueInt64:
			for _, blk := range partCol.Blocks {
				if blk.Descriptor.Encoding != blk.Granule.Encoding || !isBlockCacheableInt64BlockEncoding(blk.Granule.Encoding) {
					return false
				}
			}
			return true
		case ColumnStoreValueBool:
			for _, blk := range partCol.Blocks {
				if blk.Descriptor.Encoding != typedcolumn.EncodingBoolBitpackRLE || blk.Granule.Encoding != typedcolumn.EncodingBoolBitpackRLE {
					return false
				}
			}
			return true
		case ColumnStoreValueDouble:
			if col.Definition.Type == typedcolumn.ColumnTypeInt64 {
				for _, blk := range partCol.Blocks {
					if blk.Descriptor.Encoding != blk.Granule.Encoding || !isBlockCacheableInt64BlockEncoding(blk.Granule.Encoding) {
						return false
					}
				}
				return true
			}
			if col.Definition.Type == typedcolumn.ColumnTypeFloat64 && isTypedColumnNativeFloat64Encoding(col.Definition.Encoding) {
				for _, blk := range partCol.Blocks {
					if blk.Descriptor.Encoding != blk.Granule.Encoding || !isTypedColumnNativeFloat64Encoding(blk.Granule.Encoding) {
						return false
					}
				}
				return true
			}
			return false
		case ColumnStoreValueFloat32:
			if col.Definition.Type == typedcolumn.ColumnTypeInt64 {
				for _, blk := range partCol.Blocks {
					if blk.Descriptor.Encoding != blk.Granule.Encoding || !isBlockCacheableInt64BlockEncoding(blk.Granule.Encoding) {
						return false
					}
				}
				return true
			}
			if col.Definition.Type == typedcolumn.ColumnTypeFloat32 && isTypedColumnNativeFloat32Encoding(col.Definition.Encoding) {
				for _, blk := range partCol.Blocks {
					if blk.Descriptor.Encoding != blk.Granule.Encoding || !isTypedColumnNativeFloat32Encoding(blk.Granule.Encoding) {
						return false
					}
				}
				return true
			}
			return false
		case ColumnStoreValueString:
			if !typedColumnAdapterIsDictionaryColumnType(col.Definition.Type) || !isTypedColumnLowCardinalityCodeEncoding(col.Definition.Encoding) {
				return false
			}
			if dictResolver == nil && !adapterColumnHasDictValues(col) {
				return false
			}
			for _, blk := range partCol.Blocks {
				if blk.Descriptor.Encoding != blk.Granule.Encoding || !isTypedColumnLowCardinalityCodeEncoding(blk.Granule.Encoding) {
					return false
				}
			}
			return true
		case ColumnStoreValueInt8, ColumnStoreValueUint8,
			ColumnStoreValueInt16, ColumnStoreValueUint16,
			ColumnStoreValueInt32, ColumnStoreValueUint32,
			ColumnStoreValueUint64:
			if !typedColumnAdapterPrimitiveScalarColumnType(col.Definition.Type) {
				return false
			}
			for _, blk := range partCol.Blocks {
				if blk.Descriptor.Encoding != blk.Granule.Encoding {
					return false
				}
				switch field.ValueType {
				case ColumnStoreValueInt8:
					if blk.Granule.Encoding != typedcolumn.EncodingRawInt8 {
						return false
					}
				case ColumnStoreValueUint8:
					if blk.Granule.Encoding != typedcolumn.EncodingRawUint8 {
						return false
					}
				case ColumnStoreValueInt16:
					if blk.Granule.Encoding != typedcolumn.EncodingRawInt16 {
						return false
					}
				case ColumnStoreValueUint16:
					if blk.Granule.Encoding != typedcolumn.EncodingRawUint16 {
						return false
					}
				case ColumnStoreValueInt32:
					if blk.Granule.Encoding != typedcolumn.EncodingRawInt32 && blk.Granule.Encoding != typedcolumn.EncodingPCO {
						return false
					}
				case ColumnStoreValueUint32:
					if blk.Granule.Encoding != typedcolumn.EncodingRawUint32 && blk.Granule.Encoding != typedcolumn.EncodingPCO {
						return false
					}
				case ColumnStoreValueUint64:
					if blk.Granule.Encoding != typedcolumn.EncodingRawUint64 && blk.Granule.Encoding != typedcolumn.EncodingPCO {
						return false
					}
				}
			}
			return true
		default:
			return false
		}
	}

	if partCol.Definition.Encoding != typedcolumn.EncodingNullableInt64 {
		return false
	}
	for _, blk := range partCol.Blocks {
		if blk.Descriptor.Encoding != typedcolumn.EncodingNullableInt64 || blk.Granule.Encoding != typedcolumn.EncodingNullableInt64 {
			return false
		}
	}
	switch field.ValueType {
	case ColumnStoreValueInt64, ColumnStoreValueDouble, ColumnStoreValueFloat32, ColumnStoreValueBool:
		return true
	case ColumnStoreValueString:
		return typedColumnAdapterIsDictionaryColumnType(col.Definition.Type) && (dictResolver != nil || adapterColumnHasDictValues(col))
	default:
		return false
	}
}

// canDecodeDetachedRowFetchColumn reports whether a column can be decoded
// directly from detached blockDataOffsets without calling ensureAttachedColumnPart.
func canDecodeDetachedRowFetchColumn(part *typedColumnAdapterPart, name string, field TypedStorageField) bool {
	if part == nil || part.Part == nil {
		return false
	}
	col, ok := part.columnByName(name)
	if !ok {
		return false
	}
	if part.cachedMeta == nil {
		return false
	}
	if _, hasOffs := part.cachedMeta.blockDataOffsets[col.Definition.Name]; !hasOffs {
		partCol, ok := part.Part.Columns[col.Definition.Name]
		if !ok || len(partCol.Blocks) > 0 {
			return false
		}
	}
	return isBlockCacheableRowFetchColumnWithResolver(part, name, field, &rowFetchDictResolver{})
}

// decodePrimitiveScalarGranuleMiss decodes a narrow integer or uint64 primitive
// scalar block (including PCO-encoded int32/uint32/uint64) into a compact
// columnBlockCachedGranule and inserts it into blockCache.
// For uint64 values exceeding math.MaxInt64, returns (nil, ErrColumnQueryPlanUnsupported)
// matching declaredValuesToProjectedSlice parity without caching.
func decodePrimitiveScalarGranuleMiss(
	part *typedColumnAdapterPart,
	blockCache *columnBlockCache,
	gKey columnBlockCompactKey,
	col *typedColumnAdapterColumn,
	blockIdx int,
	block *typedcolumn.ColumnBlock,
	scratch *rowFetchDecodeScratch,
) (*columnBlockCachedGranule, error) {
	granule, err := part.resolveBlockGranule(col.Definition.Name, blockIdx, block)
	if err != nil {
		return nil, err
	}
	field := col.Field
	wantRows := block.Descriptor.RowCount
	var entry *columnBlockCachedGranule

	switch field.ValueType {
	case ColumnStoreValueInt8:
		vals, err := scratch.batch.reader.DecodeInt8Into(scratch.i8[:0], granule)
		if err != nil {
			return nil, fmt.Errorf("collections: typed-column adapter column %q block %d: %w", col.Definition.Name, blockIdx, err)
		}
		scratch.i8 = vals
		if len(vals) != wantRows {
			return nil, fmt.Errorf("collections: typed-column adapter column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), wantRows)
		}
		owned := make([]int8, wantRows)
		copy(owned, vals)
		entry = &columnBlockCachedGranule{
			kind:        ProjectedColumnInt64,
			rows:        wantRows,
			int8s:       owned,
			approxBytes: columnBlockCacheGranuleOverheadBytes + int64(cap(owned)),
		}
	case ColumnStoreValueUint8:
		vals, err := scratch.batch.reader.DecodeUint8Into(scratch.u8[:0], granule)
		if err != nil {
			return nil, fmt.Errorf("collections: typed-column adapter column %q block %d: %w", col.Definition.Name, blockIdx, err)
		}
		scratch.u8 = vals
		if len(vals) != wantRows {
			return nil, fmt.Errorf("collections: typed-column adapter column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), wantRows)
		}
		owned := make([]int16, wantRows)
		for i, v := range vals {
			owned[i] = int16(v)
		}
		entry = &columnBlockCachedGranule{
			kind:        ProjectedColumnInt64,
			rows:        wantRows,
			int16s:      owned,
			approxBytes: columnBlockCacheGranuleOverheadBytes + int64(cap(owned))*2,
		}
	case ColumnStoreValueInt16:
		vals, err := scratch.batch.reader.DecodeInt16Into(scratch.i16[:0], granule)
		if err != nil {
			return nil, fmt.Errorf("collections: typed-column adapter column %q block %d: %w", col.Definition.Name, blockIdx, err)
		}
		scratch.i16 = vals
		if len(vals) != wantRows {
			return nil, fmt.Errorf("collections: typed-column adapter column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), wantRows)
		}
		owned := make([]int16, wantRows)
		copy(owned, vals)
		entry = &columnBlockCachedGranule{
			kind:        ProjectedColumnInt64,
			rows:        wantRows,
			int16s:      owned,
			approxBytes: columnBlockCacheGranuleOverheadBytes + int64(cap(owned))*2,
		}
	case ColumnStoreValueUint16:
		vals, err := scratch.batch.reader.DecodeUint16Into(scratch.u16[:0], granule)
		if err != nil {
			return nil, fmt.Errorf("collections: typed-column adapter column %q block %d: %w", col.Definition.Name, blockIdx, err)
		}
		scratch.u16 = vals
		if len(vals) != wantRows {
			return nil, fmt.Errorf("collections: typed-column adapter column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), wantRows)
		}
		owned := make([]int32, wantRows)
		for i, v := range vals {
			owned[i] = int32(v)
		}
		entry = &columnBlockCachedGranule{
			kind:        ProjectedColumnInt64,
			rows:        wantRows,
			int32s:      owned,
			approxBytes: columnBlockCacheGranuleOverheadBytes + int64(cap(owned))*4,
		}
	case ColumnStoreValueInt32:
		vals, err := scratch.batch.reader.DecodeInt32Into(scratch.i32[:0], granule)
		if err != nil {
			return nil, fmt.Errorf("collections: typed-column adapter column %q block %d: %w", col.Definition.Name, blockIdx, err)
		}
		scratch.i32 = vals
		if len(vals) != wantRows {
			return nil, fmt.Errorf("collections: typed-column adapter column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), wantRows)
		}
		owned := make([]int32, wantRows)
		copy(owned, vals)
		entry = &columnBlockCachedGranule{
			kind:        ProjectedColumnInt64,
			rows:        wantRows,
			int32s:      owned,
			approxBytes: columnBlockCacheGranuleOverheadBytes + int64(cap(owned))*4,
		}
	case ColumnStoreValueUint32:
		vals, err := scratch.batch.reader.DecodeUint32Into(scratch.u32[:0], granule)
		if err != nil {
			return nil, fmt.Errorf("collections: typed-column adapter column %q block %d: %w", col.Definition.Name, blockIdx, err)
		}
		scratch.u32 = vals
		if len(vals) != wantRows {
			return nil, fmt.Errorf("collections: typed-column adapter column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), wantRows)
		}
		owned := make([]uint32, wantRows)
		copy(owned, vals)
		entry = &columnBlockCachedGranule{
			kind:        ProjectedColumnInt64,
			rows:        wantRows,
			uint32s:     owned,
			approxBytes: columnBlockCacheGranuleOverheadBytes + int64(cap(owned))*4,
		}
	case ColumnStoreValueUint64:
		vals, err := scratch.batch.reader.DecodeUint64Into(scratch.u64[:0], granule)
		if err != nil {
			return nil, fmt.Errorf("collections: typed-column adapter column %q block %d: %w", col.Definition.Name, blockIdx, err)
		}
		scratch.u64 = vals
		if len(vals) != wantRows {
			return nil, fmt.Errorf("collections: typed-column adapter column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), wantRows)
		}
		for _, v := range vals {
			if v > math.MaxInt64 {
				// Return nil so the caller reads only selected rows from
				// scratch.u64 (checked individually against MaxInt64) without
				// failing on an unselected row > MaxInt64 or caching truncated values.
				return nil, nil
			}
		}
		if cap(scratch.batch.i64Scratch) < wantRows {
			scratch.batch.i64Scratch = make([]int64, wantRows)
		} else {
			scratch.batch.i64Scratch = scratch.batch.i64Scratch[:wantRows]
		}
		i64s := scratch.batch.i64Scratch
		for i, v := range vals {
			i64s[i] = int64(v)
		}
		var took bool
		entry, took = newColumnBlockCachedInt64GranuleFromScratchOrTake(i64s, nil, nil, blockCache != nil && blockCache.shouldCompact32Bit())
		if took {
			scratch.batch.i64Scratch = nil
		}
	default:
		return nil, nil
	}

	if entry == nil {
		return nil, nil
	}
	if blockCache != nil && blockCache.enabled() {
		blockCache.putGranuleCompact(gKey, entry)
	}
	return entry, nil
}

func decodeSelectedColumnFromBlockCache(
	part *typedColumnAdapterPart,
	blockCache *columnBlockCache,
	partKey columnBlockPartKey,
	name string,
	field TypedStorageField,
	sortedRows []int,
	scratch *typedColumnProjectedBatchScratch,
	chargeMem func(int64) error,
) (ProjectedColumnSlice, int, bool, error) {
	if blockCache == nil || !blockCache.enabled() {
		return ProjectedColumnSlice{}, 0, false, nil
	}
	var rfScratch rowFetchDecodeScratch
	if scratch != nil {
		rfScratch.batch = *scratch
	}
	slice, granules, handled, err := decodeSelectedColumnFromBlockCacheWithResolver(
		part,
		blockCache,
		partKey,
		0,
		name,
		field,
		sortedRows,
		&rfScratch,
		nil,
		chargeMem,
	)
	if scratch != nil {
		*scratch = rfScratch.batch
	}
	return slice, granules, handled, err
}

func decodeSelectedColumnFromBlockCacheWithResolver(
	part *typedColumnAdapterPart,
	blockCache *columnBlockCache,
	partKey columnBlockPartKey,
	colIdx int,
	name string,
	field TypedStorageField,
	sortedRows []int,
	scratch *rowFetchDecodeScratch,
	dictResolver *rowFetchDictResolver,
	chargeMem func(int64) error,
) (ProjectedColumnSlice, int, bool, error) {
	useCache := blockCache != nil && blockCache.enabled()
	col, ok := part.columnByName(name)
	if !ok {
		return ProjectedColumnSlice{}, 0, false, fmt.Errorf("missing column %q", name)
	}
	partCol, ok := part.Part.Columns[col.Definition.Name]
	if !ok {
		return ProjectedColumnSlice{}, 0, false, fmt.Errorf("missing column %q", name)
	}

	nRows := len(sortedRows)
	dst := ProjectedColumnSlice{
		Name: name,
		Kind: projectedColumnKindForValueType(field.ValueType),
	}

	isPrimScalar := !field.Nullable && typedColumnAdapterPrimitiveScalarColumnType(col.Definition.Type)
	var (
		ints     []int64
		flts     []float64
		bools    []bool
		strs     []string
		codes    []int64
		valid    []bool
		missing  []bool
		allValid = true
		anyMiss  = false
	)
	switch field.ValueType {
	case ColumnStoreValueInt64,
		ColumnStoreValueInt32, ColumnStoreValueInt16, ColumnStoreValueInt8,
		ColumnStoreValueUint64, ColumnStoreValueUint32, ColumnStoreValueUint16, ColumnStoreValueUint8:
		if err := chargeMem(int64(nRows) * 8); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		ints = make([]int64, nRows)
	case ColumnStoreValueDouble, ColumnStoreValueFloat32:
		if err := chargeMem(int64(nRows) * 8); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		flts = make([]float64, nRows)
	case ColumnStoreValueBool:
		if err := chargeMem(int64(nRows)); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		bools = make([]bool, nRows)
	case ColumnStoreValueString:
		if !typedColumnAdapterIsDictionaryColumnType(col.Definition.Type) {
			return ProjectedColumnSlice{}, 0, false, nil
		}
		if dictResolver == nil && !adapterColumnHasDictValues(col) {
			return ProjectedColumnSlice{}, 0, false, nil
		}
		if dictResolver != nil {
			if cap(scratch.codes) < nRows {
				scratch.codes = make([]int64, nRows)
			} else {
				scratch.codes = scratch.codes[:nRows]
			}
			codes = scratch.codes
		} else {
			if err := chargeMem(int64(nRows) * 16); err != nil {
				return ProjectedColumnSlice{}, 0, false, err
			}
			strs = make([]string, nRows)
		}
	default:
		return ProjectedColumnSlice{}, 0, false, nil
	}
	if field.Nullable {
		valid = make([]bool, nRows)
		missing = make([]bool, nRows)
	}

	var (
		compactPart columnBlockCompactPartKey
		partHash    uint64
		colID       uint32
		partColHit  *columnBlockCachedGranule
		pruneLocked bool
	)
	if useCache {
		blockCache.pruneMu.RLock()
		pruneLocked = true
		compactPart = blockCache.internPartKey(partKey)
		partHash = hashColumnBlockPartPrefix(compactPart)
		colID = blockCache.internCol(col.Definition.Name)
		if !isPrimScalar && len(partCol.Blocks) > 1 {
			if pe, ok := blockCache.peekPartColCompactWithPartHash(partHash, columnBlockCompactKey{
				part:  compactPart,
				colID: colID,
				kind:  columnBlockCacheKindPartCol,
			}); ok && pe != nil && pe.rows == part.Part.Descriptor.RowCount {
				partColHit = pe
			}
		}
	}
	unlockPrune := func() {
		if pruneLocked {
			blockCache.pruneMu.RUnlock()
			pruneLocked = false
		}
	}
	defer unlockPrune()

	granules := 0
	if partColHit != nil {
		// Fast path: full-part contiguous cached column hit (e.g., populated by
		// Phase-1 ScanProjectedColumnsParallel). Read selected rows directly with
		// zero per-block cache probes or granule decodes.
		cg := partColHit
		if !field.Nullable {
			switch field.ValueType {
			case ColumnStoreValueInt64,
				ColumnStoreValueInt32, ColumnStoreValueInt16, ColumnStoreValueInt8,
				ColumnStoreValueUint64, ColumnStoreValueUint32, ColumnStoreValueUint16, ColumnStoreValueUint8:
				for k, rowIdx := range sortedRows {
					ints[k] = cg.int64At(rowIdx)
				}
			case ColumnStoreValueDouble, ColumnStoreValueFloat32:
				for k, rowIdx := range sortedRows {
					flts[k] = cg.float64s[rowIdx]
				}
			case ColumnStoreValueBool:
				for k, rowIdx := range sortedRows {
					bools[k] = cg.bools[rowIdx]
				}
			case ColumnStoreValueString:
				if dictResolver != nil {
					for k, rowIdx := range sortedRows {
						codes[k] = cg.int64At(rowIdx)
					}
				} else {
					for k, rowIdx := range sortedRows {
						code := cg.int64At(rowIdx)
						if s, ok := adapterColumnDictValueAt(col, code); ok {
							if err := chargeMem(int64(len(s))); err != nil {
								return ProjectedColumnSlice{}, 0, false, err
							}
							strs[k] = strings.Clone(s)
							if valid != nil {
								valid[k] = true
							}
						} else if valid == nil {
							if err := chargeMem(int64(nRows)); err != nil {
								return ProjectedColumnSlice{}, 0, false, err
							}
							valid = make([]bool, nRows)
							for prev := 0; prev < k; prev++ {
								valid[prev] = true
							}
						}
					}
				}
			}
		} else {
			for k, rowIdx := range sortedRows {
				if cg.missing != nil && cg.missing[rowIdx] {
					allValid = false
					anyMiss = true
					missing[k] = true
					continue
				}
				if cg.valid != nil && !cg.valid[rowIdx] {
					allValid = false
					continue
				}
				switch field.ValueType {
				case ColumnStoreValueInt64:
					valid[k] = true
					ints[k] = cg.int64At(rowIdx)
				case ColumnStoreValueDouble, ColumnStoreValueFloat32:
					valid[k] = true
					flts[k] = cg.float64s[rowIdx]
				case ColumnStoreValueBool:
					valid[k] = true
					bools[k] = cg.bools[rowIdx]
				case ColumnStoreValueString:
					valid[k] = true
					code := cg.int64At(rowIdx)
					if dictResolver != nil {
						codes[k] = code
					} else if s, ok := adapterColumnDictValueAt(col, code); ok {
						if err := chargeMem(int64(len(s))); err != nil {
							return ProjectedColumnSlice{}, 0, false, err
						}
						strs[k] = strings.Clone(s)
					} else {
						valid[k] = false
						allValid = false
					}
				}
			}
		}
		rowPos := 0
		for blockIdx := range partCol.Blocks {
			block := &partCol.Blocks[blockIdx]
			first := block.Descriptor.FirstRow
			limit := first + block.Descriptor.RowCount
			start := rowPos
			for rowPos < nRows && sortedRows[rowPos] < limit {
				if sortedRows[rowPos] < first {
					return ProjectedColumnSlice{}, 0, false, fmt.Errorf("collections: row %d before column %q block %d first row %d", sortedRows[rowPos], col.Definition.Name, blockIdx, first)
				}
				rowPos++
			}
			if start != rowPos {
				granules += block.Descriptor.LastGranule - block.Descriptor.FirstGranule + 1
			}
		}
		if rowPos != nRows {
			return ProjectedColumnSlice{}, 0, false, fmt.Errorf("collections: %d rows outside column %q blocks", nRows-rowPos, col.Definition.Name)
		}
	} else {
		rowPos := 0
		for blockIdx := range partCol.Blocks {
			block := &partCol.Blocks[blockIdx]
			first := block.Descriptor.FirstRow
			limit := first + block.Descriptor.RowCount
			start := rowPos
			for rowPos < nRows && sortedRows[rowPos] < limit {
				if sortedRows[rowPos] < first {
					return ProjectedColumnSlice{}, 0, false, fmt.Errorf("collections: row %d before column %q block %d first row %d", sortedRows[rowPos], col.Definition.Name, blockIdx, first)
				}
				rowPos++
			}
			if start == rowPos {
				continue
			}

			var (
				cg  *columnBlockCachedGranule
				hit bool
			)
			gKey := columnBlockCompactKey{
				part:       compactPart,
				colID:      colID,
				granuleIdx: int32(blockIdx),
				kind:       columnBlockCacheKindGranule,
			}
			if useCache {
				cg, hit = blockCache.getGranuleCompactWithPartHash(partHash, gKey)
			}
			if !hit {
				var err error
				if isPrimScalar {
					cg, err = decodePrimitiveScalarGranuleMiss(part, blockCache, gKey, &col, blockIdx, block, scratch)
				} else if useCache {
					cg, err = typedColumnAdapterDecodeGranuleMiss(part, blockCache, gKey, &col, &partCol, blockIdx, block, &scratch.batch)
				} else {
					cg, err = decodeRowFetchUncachedGranule(part, &col, &partCol, blockIdx, block, &scratch.batch)
				}
				if err != nil {
					return ProjectedColumnSlice{}, 0, false, err
				}
				if cg == nil {
					// Special case: uint64 block contained an element > MaxInt64,
					// so it was not cached into an int64 granule. Read only the
					// selected rows directly from scratch.u64 and check range per row.
					if isPrimScalar && field.ValueType == ColumnStoreValueUint64 && len(scratch.u64) == block.Descriptor.RowCount {
						for k := start; k < rowPos; k++ {
							v := scratch.u64[sortedRows[k]-first]
							if v > math.MaxInt64 {
								return ProjectedColumnSlice{}, 0, false, fmt.Errorf("%w: uint64 value %d in column %q exceeds int64 range", ErrColumnQueryPlanUnsupported, v, name)
							}
							ints[k] = int64(v)
						}
						granules += block.Descriptor.LastGranule - block.Descriptor.FirstGranule + 1
						continue
					}
					return ProjectedColumnSlice{}, 0, false, nil
				}
			}
			if cg.rows != block.Descriptor.RowCount {
				return ProjectedColumnSlice{}, 0, false, fmt.Errorf("collections: cached granule column %q block %d rows=%d want %d", col.Definition.Name, blockIdx, cg.rows, block.Descriptor.RowCount)
			}

			if !field.Nullable {
				switch field.ValueType {
				case ColumnStoreValueInt64,
					ColumnStoreValueInt32, ColumnStoreValueInt16, ColumnStoreValueInt8,
					ColumnStoreValueUint64, ColumnStoreValueUint32, ColumnStoreValueUint16, ColumnStoreValueUint8:
					for k := start; k < rowPos; k++ {
						ints[k] = cg.int64At(sortedRows[k] - first)
					}
				case ColumnStoreValueDouble, ColumnStoreValueFloat32:
					for k := start; k < rowPos; k++ {
						flts[k] = cg.float64s[sortedRows[k]-first]
					}
				case ColumnStoreValueBool:
					for k := start; k < rowPos; k++ {
						bools[k] = cg.bools[sortedRows[k]-first]
					}
				case ColumnStoreValueString:
					if dictResolver != nil {
						for k := start; k < rowPos; k++ {
							codes[k] = cg.int64At(sortedRows[k] - first)
						}
					} else {
						for k := start; k < rowPos; k++ {
							code := cg.int64At(sortedRows[k] - first)
							if s, ok := adapterColumnDictValueAt(col, code); ok {
								if err := chargeMem(int64(len(s))); err != nil {
									return ProjectedColumnSlice{}, 0, false, err
								}
								strs[k] = strings.Clone(s)
								if valid != nil {
									valid[k] = true
								}
							} else if valid == nil {
								if err := chargeMem(int64(nRows)); err != nil {
									return ProjectedColumnSlice{}, 0, false, err
								}
								valid = make([]bool, nRows)
								for prev := 0; prev < k; prev++ {
									valid[prev] = true
								}
							}
						}
					}
				}
			} else {
				for k := start; k < rowPos; k++ {
					j := sortedRows[k] - first
					if cg.missing != nil && cg.missing[j] {
						allValid = false
						anyMiss = true
						missing[k] = true
						continue
					}
					if cg.valid != nil && !cg.valid[j] {
						allValid = false
						continue
					}
					switch field.ValueType {
					case ColumnStoreValueInt64:
						valid[k] = true
						ints[k] = cg.int64At(j)
					case ColumnStoreValueDouble, ColumnStoreValueFloat32:
						valid[k] = true
						flts[k] = cg.float64s[j]
					case ColumnStoreValueBool:
						valid[k] = true
						bools[k] = cg.bools[j]
					case ColumnStoreValueString:
						valid[k] = true
						code := cg.int64At(j)
						if dictResolver != nil {
							codes[k] = code
						} else if s, ok := adapterColumnDictValueAt(col, code); ok {
							if err := chargeMem(int64(len(s))); err != nil {
								return ProjectedColumnSlice{}, 0, false, err
							}
							strs[k] = strings.Clone(s)
						} else {
							valid[k] = false
							allValid = false
						}
					}
				}
			}
			granules += block.Descriptor.LastGranule - block.Descriptor.FirstGranule + 1
		}
		if rowPos != nRows {
			return ProjectedColumnSlice{}, 0, false, fmt.Errorf("collections: %d rows outside column %q blocks", nRows-rowPos, col.Definition.Name)
		}
	}

	// Release pruneMu.RLock before dictionary resolution (which may acquire
	// pruneMu.RLock internally if it populates blockCache on dict miss).
	unlockPrune()

	if field.ValueType == ColumnStoreValueString && dictResolver != nil {
		var rowValid []bool
		if field.Nullable {
			rowValid = valid
		}
		resolvedStrs, resolvedValid, dictAllValid, err := dictResolver.resolveColumnCodesToStrings(
			colIdx, col, partCol, codes, rowValid, field.Nullable, chargeMem,
		)
		if err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		strs = resolvedStrs
		if field.Nullable {
			valid = resolvedValid
			if !dictAllValid {
				allValid = false
			}
		} else {
			valid = resolvedValid
		}
	}

	dst.Int64s = ints
	dst.Float64s = flts
	dst.Bools = bools
	dst.Strings = strs
	if field.Nullable {
		if !allValid {
			if err := chargeMem(int64(nRows)); err != nil {
				return ProjectedColumnSlice{}, 0, false, err
			}
			dst.Valid = valid
		}
		if anyMiss {
			if err := chargeMem(int64(nRows)); err != nil {
				return ProjectedColumnSlice{}, 0, false, err
			}
			dst.Missing = missing
		}
	} else if valid != nil {
		dst.Valid = valid
	}
	return dst, granules, true, nil
}

// decodeRowFetchUncachedGranule decodes a single block into a transient
// columnBlockCachedGranule without inserting into blockCache (used when
// cacheable=false, e.g. ReadIntegrityVerify, while preserving detached payload
// resolution and zero ensureAttachedColumnPart).
func decodeRowFetchUncachedGranule(
	part *typedColumnAdapterPart,
	col *typedColumnAdapterColumn,
	partCol *typedcolumn.ColumnPartColumn,
	blockIdx int,
	block *typedcolumn.ColumnBlock,
	scratch *typedColumnProjectedBatchScratch,
) (*columnBlockCachedGranule, error) {
	colName := col.Definition.Name
	field := col.Field
	granule, err := part.resolveBlockGranule(colName, blockIdx, block)
	if err != nil {
		return nil, err
	}
	if !field.Nullable {
		switch field.ValueType {
		case ColumnStoreValueInt64:
			vals, err := scratch.reader.DecodeInt64Into(scratch.i64Scratch[:0], granule)
			if err != nil {
				return nil, err
			}
			scratch.i64Scratch = vals
			if len(vals) != block.Descriptor.RowCount {
				return nil, fmt.Errorf("typedcolumn: block rows=%d decoded=%d", block.Descriptor.RowCount, len(vals))
			}
			return &columnBlockCachedGranule{kind: ProjectedColumnInt64, rows: len(vals), int64s: vals}, nil
		case ColumnStoreValueString:
			codes, err := scratch.reader.DecodeLowCardinalityCodesInto(scratch.u32Scratch[:0], partCol.Definition, granule)
			if err != nil {
				return nil, err
			}
			scratch.u32Scratch = codes
			if len(codes) != block.Descriptor.RowCount {
				return nil, fmt.Errorf("typedcolumn: block rows=%d decoded=%d", block.Descriptor.RowCount, len(codes))
			}
			return &columnBlockCachedGranule{kind: ProjectedColumnInt64, rows: len(codes), uint32s: codes}, nil
		case ColumnStoreValueBool:
			vals, err := scratch.reader.DecodeBoolInto(scratch.boolScratch[:0], granule)
			if err != nil {
				return nil, err
			}
			scratch.boolScratch = vals
			if len(vals) != block.Descriptor.RowCount {
				return nil, fmt.Errorf("typedcolumn: block rows=%d decoded=%d", block.Descriptor.RowCount, len(vals))
			}
			return &columnBlockCachedGranule{kind: ProjectedColumnBool, rows: len(vals), bools: vals}, nil
		case ColumnStoreValueDouble:
			if col.Definition.Type == typedcolumn.ColumnTypeInt64 {
				vals, err := scratch.reader.DecodeInt64Into(scratch.i64Scratch[:0], granule)
				if err != nil {
					return nil, err
				}
				scratch.i64Scratch = vals
				if len(vals) != block.Descriptor.RowCount {
					return nil, fmt.Errorf("typedcolumn: block rows=%d decoded=%d", block.Descriptor.RowCount, len(vals))
				}
				if cap(scratch.f64Scratch) < len(vals) {
					scratch.f64Scratch = make([]float64, len(vals))
				} else {
					scratch.f64Scratch = scratch.f64Scratch[:len(vals)]
				}
				for j, v := range vals {
					scratch.f64Scratch[j] = math.Float64frombits(uint64(v))
				}
				return &columnBlockCachedGranule{kind: ProjectedColumnFloat64, rows: len(vals), float64s: scratch.f64Scratch}, nil
			}
			if col.Definition.Type == typedcolumn.ColumnTypeFloat64 && isTypedColumnNativeFloat64Encoding(col.Definition.Encoding) {
				vals, err := scratch.reader.DecodeFloat64Into(scratch.f64Scratch[:0], granule)
				if err != nil {
					return nil, fmt.Errorf("collections: typed-column adapter native float64 column %q block %d: %w", colName, blockIdx, err)
				}
				scratch.f64Scratch = vals
				if len(vals) != block.Descriptor.RowCount {
					return nil, fmt.Errorf("collections: typed-column adapter native float64 column %q block %d decoded rows=%d want %d", colName, blockIdx, len(vals), block.Descriptor.RowCount)
				}
				return &columnBlockCachedGranule{kind: ProjectedColumnFloat64, rows: len(vals), float64s: vals}, nil
			}
		case ColumnStoreValueFloat32:
			if col.Definition.Type == typedcolumn.ColumnTypeInt64 {
				vals, err := scratch.reader.DecodeInt64Into(scratch.i64Scratch[:0], granule)
				if err != nil {
					return nil, err
				}
				scratch.i64Scratch = vals
				if len(vals) != block.Descriptor.RowCount {
					return nil, fmt.Errorf("typedcolumn: block rows=%d decoded=%d", block.Descriptor.RowCount, len(vals))
				}
				if cap(scratch.f64Scratch) < len(vals) {
					scratch.f64Scratch = make([]float64, len(vals))
				} else {
					scratch.f64Scratch = scratch.f64Scratch[:len(vals)]
				}
				for j, v := range vals {
					if v < 0 || v > int64(^uint32(0)) {
						return nil, fmt.Errorf("float32 encoded bits %d outside uint32", v)
					}
					scratch.f64Scratch[j] = float64(math.Float32frombits(uint32(v)))
				}
				return &columnBlockCachedGranule{kind: ProjectedColumnFloat64, rows: len(vals), float64s: scratch.f64Scratch}, nil
			}
			if col.Definition.Type == typedcolumn.ColumnTypeFloat32 && isTypedColumnNativeFloat32Encoding(col.Definition.Encoding) {
				vals, err := scratch.reader.DecodeFloat32Into(scratch.f32Scratch[:0], granule)
				if err != nil {
					return nil, fmt.Errorf("collections: typed-column adapter native float32 column %q block %d: %w", colName, blockIdx, err)
				}
				scratch.f32Scratch = vals
				if len(vals) != block.Descriptor.RowCount {
					return nil, fmt.Errorf("collections: typed-column adapter native float32 column %q block %d decoded rows=%d want %d", colName, blockIdx, len(vals), block.Descriptor.RowCount)
				}
				if cap(scratch.f64Scratch) < len(vals) {
					scratch.f64Scratch = make([]float64, len(vals))
				} else {
					scratch.f64Scratch = scratch.f64Scratch[:len(vals)]
				}
				for j, v := range vals {
					scratch.f64Scratch[j] = float64(v)
				}
				return &columnBlockCachedGranule{kind: ProjectedColumnFloat64, rows: len(vals), float64s: scratch.f64Scratch}, nil
			}
		}
		return nil, nil
	}
	if partCol.Definition.Encoding != typedcolumn.EncodingNullableInt64 {
		return nil, nil
	}
	dVals, dNulls, dDefs, err := scratch.reader.DecodeNullableInt64Into(
		scratch.i64Scratch[:0],
		scratch.nullScratch[:0],
		scratch.defScratch[:0],
		granule,
	)
	if err != nil {
		return nil, fmt.Errorf("collections: typed-column adapter nullable column %q block %d: %w", colName, blockIdx, err)
	}
	scratch.i64Scratch, scratch.nullScratch, scratch.defScratch = dVals, dNulls, dDefs
	n := len(dVals)
	if n != block.Descriptor.RowCount {
		return nil, fmt.Errorf("collections: typed-column adapter nullable column %q block %d decoded rows=%d want %d", colName, blockIdx, n, block.Descriptor.RowCount)
	}
	allValid := true
	anyMissing := false
	for j := 0; j < n; j++ {
		if dDefs[j] {
			allValid = false
			anyMissing = true
		} else if dNulls[j] {
			allValid = false
		}
	}
	var valid, missing []bool
	if !allValid {
		valid = make([]bool, n)
		for j := 0; j < n; j++ {
			if !dDefs[j] && !dNulls[j] {
				valid[j] = true
			}
		}
	}
	if anyMissing {
		missing = dDefs
	}
	switch field.ValueType {
	case ColumnStoreValueInt64, ColumnStoreValueString:
		return &columnBlockCachedGranule{kind: ProjectedColumnInt64, rows: n, int64s: dVals, valid: valid, missing: missing}, nil
	case ColumnStoreValueDouble, ColumnStoreValueFloat32:
		if cap(scratch.f64Scratch) < n {
			scratch.f64Scratch = make([]float64, n)
		} else {
			scratch.f64Scratch = scratch.f64Scratch[:n]
		}
		isF32 := field.ValueType == ColumnStoreValueFloat32
		for j, raw := range dVals {
			if !dDefs[j] && !dNulls[j] {
				if isF32 {
					scratch.f64Scratch[j] = float64(math.Float32frombits(uint32(raw)))
				} else {
					scratch.f64Scratch[j] = math.Float64frombits(uint64(raw))
				}
			} else {
				scratch.f64Scratch[j] = 0
			}
		}
		return &columnBlockCachedGranule{kind: ProjectedColumnFloat64, rows: n, float64s: scratch.f64Scratch, valid: valid, missing: missing}, nil
	case ColumnStoreValueBool:
		if cap(scratch.boolScratch) < n {
			scratch.boolScratch = make([]bool, n)
		} else {
			scratch.boolScratch = scratch.boolScratch[:n]
		}
		for j, raw := range dVals {
			scratch.boolScratch[j] = !dDefs[j] && !dNulls[j] && raw != 0
		}
		return &columnBlockCachedGranule{kind: ProjectedColumnBool, rows: n, bools: scratch.boolScratch, valid: valid, missing: missing}, nil
	}
	return nil, nil
}

func applyRemapWithMem(slice ProjectedColumnSlice, remap []int, chargeMem func(int64) error) (ProjectedColumnSlice, error) {
	if remap == nil {
		return slice, nil
	}
	before := projectedColumnSliceApproxBytes(slice)
	remapped := remapProjectedColumnSlice(slice, remap)
	after := projectedColumnSliceApproxBytes(remapped)
	if after > before {
		if err := chargeMem(after - before); err != nil {
			return ProjectedColumnSlice{}, err
		}
	}
	return remapped, nil
}

func decodeTypedColumnSelectedRowsParallel(
	ctx context.Context,
	part *typedColumnAdapterPart,
	names []string,
	fields []TypedStorageField,
	sortedRows []int,
	remap []int,
	blockCache *columnBlockCache,
	partKey columnBlockPartKey,
	cacheable bool,
	colWorkers int,
	dictResolver *rowFetchDictResolver,
	cancelFlag *atomic.Bool,
	chargeMem func(int64) error,
) ([]ProjectedColumnSlice, int, error) {
	effectiveCache := blockCache
	if !cacheable {
		effectiveCache = nil
	}

	if colWorkers <= 1 {
		cols := make([]ProjectedColumnSlice, len(names))
		rfScratch := acquireRowFetchDecodeScratch()
		defer releaseRowFetchDecodeScratch(rfScratch)
		var scanDst map[string][]int64
		scanColNames := rfScratch.colIDs[:0]
		maxGranules := 0
		for ci, name := range names {
			if cancelFlag.Load() || ctx.Err() != nil {
				if err := ctx.Err(); err != nil {
					return nil, 0, err
				}
				return nil, 0, nil
			}
			field := fields[ci]
			if isBlockCacheableRowFetchColumnWithResolver(part, name, field, dictResolver) {
				slice, g, handled, err := decodeSelectedColumnFromBlockCacheWithResolver(
					part, effectiveCache, partKey, ci, name, field, sortedRows, rfScratch, dictResolver, chargeMem,
				)
				if err != nil {
					return nil, 0, err
				}
				if handled {
					slice, err = applyRemapWithMem(slice, remap, chargeMem)
					if err != nil {
						return nil, 0, err
					}
					cols[ci] = slice
					if g > maxGranules {
						maxGranules = g
					}
					continue
				}
			}
			if scanDst == nil {
				scanDst = make(map[string][]int64, 4)
			}
			one, g, err := decodeTypedColumnSelectedRows(part, names[ci:ci+1], fields[ci:ci+1], sortedRows, scanDst, &scanColNames, chargeMem)
			if err != nil {
				return nil, 0, err
			}
			slice, err := applyRemapWithMem(one[0], remap, chargeMem)
			if err != nil {
				return nil, 0, err
			}
			cols[ci] = slice
			if g > maxGranules {
				maxGranules = g
			}
		}
		rfScratch.colIDs = scanColNames
		if effectiveCache != nil {
			effectiveCache.maybePruneUnusedInterners()
		}
		return cols, maxGranules, nil
	}

	cols := make([]ProjectedColumnSlice, len(names))
	workerGranules := make([]int, colWorkers)
	var (
		nextCol atomic.Int64
		colErr  error
		errOnce sync.Once
		wg      sync.WaitGroup
	)
	setColErr := func(e error) {
		if e != nil {
			errOnce.Do(func() {
				colErr = e
				cancelFlag.Store(true)
			})
		}
	}

	for w := 0; w < colWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			rfScratch := acquireRowFetchDecodeScratch()
			defer releaseRowFetchDecodeScratch(rfScratch)
			var scanDst map[string][]int64
			scanColNames := rfScratch.colIDs[:0]
			localMaxG := 0
			for {
				if cancelFlag.Load() || ctx.Err() != nil {
					if err := ctx.Err(); err != nil {
						setColErr(err)
					}
					break
				}
				ci := int(nextCol.Add(1) - 1)
				if ci >= len(names) {
					break
				}
				name := names[ci]
				field := fields[ci]
				if isBlockCacheableRowFetchColumnWithResolver(part, name, field, dictResolver) {
					slice, g, handled, err := decodeSelectedColumnFromBlockCacheWithResolver(
						part, effectiveCache, partKey, ci, name, field, sortedRows, rfScratch, dictResolver, chargeMem,
					)
					if err != nil {
						setColErr(err)
						break
					}
					if handled {
						slice, err = applyRemapWithMem(slice, remap, chargeMem)
						if err != nil {
							setColErr(err)
							break
						}
						cols[ci] = slice
						if g > localMaxG {
							localMaxG = g
						}
						continue
					}
				}
				if scanDst == nil {
					scanDst = make(map[string][]int64, 4)
				}
				one, g, err := decodeTypedColumnSelectedRows(part, names[ci:ci+1], fields[ci:ci+1], sortedRows, scanDst, &scanColNames, chargeMem)
				if err != nil {
					setColErr(err)
					break
				}
				slice, err := applyRemapWithMem(one[0], remap, chargeMem)
				if err != nil {
					setColErr(err)
					break
				}
				cols[ci] = slice
				if g > localMaxG {
					localMaxG = g
				}
			}
			rfScratch.colIDs = scanColNames
			workerGranules[workerID] = localMaxG
		}(w)
	}
	wg.Wait()
	if effectiveCache != nil {
		effectiveCache.maybePruneUnusedInterners()
	}
	if colErr != nil {
		return nil, 0, colErr
	}
	maxGranules := 0
	for _, g := range workerGranules {
		if g > maxGranules {
			maxGranules = g
		}
	}
	return cols, maxGranules, nil
}

func decodeTypedColumnSelectedRows(
	part *typedColumnAdapterPart,
	names []string,
	fields []TypedStorageField,
	sortedRows []int,
	scanDst map[string][]int64,
	scanColNames *[]string,
	chargeMem func(int64) error,
) ([]ProjectedColumnSlice, int, error) {
	scanner := part.Part.NewScanner()
	nRows := len(sortedRows)

	batchNames := (*scanColNames)[:0]
	seenBatch := make(map[string]struct{}, len(names))
	addBatchName := func(colName string) {
		if _, ok := seenBatch[colName]; ok {
			return
		}
		seenBatch[colName] = struct{}{}
		batchNames = append(batchNames, colName)
	}
	for i, name := range names {
		field := fields[i]
		if field.Nullable {
			continue
		}
		col, ok := part.columnByName(name)
		if !ok {
			return nil, 0, fmt.Errorf("missing column %q", name)
		}
		switch field.ValueType {
		case ColumnStoreValueInt64, ColumnStoreValueBool:
			addBatchName(col.Definition.Name)
		case ColumnStoreValueDouble, ColumnStoreValueFloat32:
			if col.Definition.Type == typedcolumn.ColumnTypeInt64 {
				addBatchName(col.Definition.Name)
			}
		case ColumnStoreValueString:
			if field.Dictionary && isTypedColumnLowCardinalityCodeEncoding(col.Definition.Encoding) {
				addBatchName(col.Definition.Name)
			}
		}
	}
	*scanColNames = batchNames

	var scanned typedcolumn.ProjectedScanResult
	maxGranules := 0
	if len(batchNames) > 0 {
		var err error
		scanned, err = scanner.ScanProjectedRowsInto(scanDst, batchNames, sortedRows)
		if err != nil {
			return nil, 0, err
		}
		if scanned.Diagnostics.GranulesDecoded > maxGranules {
			maxGranules = scanned.Diagnostics.GranulesDecoded
		}
	}

	cols := make([]ProjectedColumnSlice, len(names))
	for i, name := range names {
		field := fields[i]
		col, ok := part.columnByName(name)
		if !ok {
			return nil, 0, fmt.Errorf("missing column %q", name)
		}
		dst := ProjectedColumnSlice{
			Name: name,
			Kind: projectedColumnKindForValueType(field.ValueType),
		}

		if !field.Nullable {
			switch field.ValueType {
			case ColumnStoreValueInt64:
				raw := scanned.Columns[col.Definition.Name]
				if err := chargeMem(int64(len(raw)) * 8); err != nil {
					return nil, 0, err
				}
				ints := make([]int64, len(raw))
				copy(ints, raw)
				dst.Int64s = ints
				cols[i] = dst
				continue

			case ColumnStoreValueDouble:
				if col.Definition.Type == typedcolumn.ColumnTypeInt64 {
					raw := scanned.Columns[col.Definition.Name]
					if err := chargeMem(int64(len(raw)) * 8); err != nil {
						return nil, 0, err
					}
					flts := make([]float64, len(raw))
					for r, v := range raw {
						flts[r] = math.Float64frombits(uint64(v))
					}
					dst.Float64s = flts
					cols[i] = dst
					continue
				}
				if col.Definition.Type == typedcolumn.ColumnTypeFloat64 && isTypedColumnNativeFloat64Encoding(col.Definition.Encoding) {
					if err := chargeMem(int64(nRows) * 8); err != nil {
						return nil, 0, err
					}
					flts, granules, err := decodeSelectedFloat64Column(part.Part, col.Definition.Name, sortedRows)
					if err != nil {
						return nil, 0, err
					}
					if granules > maxGranules {
						maxGranules = granules
					}
					dst.Float64s = flts
					cols[i] = dst
					continue
				}

			case ColumnStoreValueFloat32:
				if col.Definition.Type == typedcolumn.ColumnTypeInt64 {
					raw := scanned.Columns[col.Definition.Name]
					if err := chargeMem(int64(len(raw)) * 8); err != nil {
						return nil, 0, err
					}
					flts := make([]float64, len(raw))
					for r, v := range raw {
						if v < 0 || v > int64(^uint32(0)) {
							return nil, 0, fmt.Errorf("float32 encoded bits %d outside uint32", v)
						}
						flts[r] = float64(math.Float32frombits(uint32(v)))
					}
					dst.Float64s = flts
					cols[i] = dst
					continue
				}
				if col.Definition.Type == typedcolumn.ColumnTypeFloat32 && isTypedColumnNativeFloat32Encoding(col.Definition.Encoding) {
					if err := chargeMem(int64(nRows) * 8); err != nil {
						return nil, 0, err
					}
					flts, granules, err := decodeSelectedFloat32Column(part.Part, col.Definition.Name, sortedRows)
					if err != nil {
						return nil, 0, err
					}
					if granules > maxGranules {
						maxGranules = granules
					}
					dst.Float64s = flts
					cols[i] = dst
					continue
				}

			case ColumnStoreValueBool:
				raw := scanned.Columns[col.Definition.Name]
				if err := chargeMem(int64(len(raw))); err != nil {
					return nil, 0, err
				}
				bools := make([]bool, len(raw))
				for r, v := range raw {
					bools[r] = v != 0
				}
				dst.Bools = bools
				cols[i] = dst
				continue

			case ColumnStoreValueString:
				if field.Dictionary && isTypedColumnLowCardinalityCodeEncoding(col.Definition.Encoding) {
					if adapterColumnHasDictValues(col) {
						rawCodes := scanned.Columns[col.Definition.Name]
						if err := chargeMem(int64(len(rawCodes)) * 16); err != nil {
							return nil, 0, err
						}
						strs := make([]string, len(rawCodes))
						var valid []bool
						for r, code := range rawCodes {
							if s, ok := adapterColumnDictValueAt(col, code); ok {
								if err := chargeMem(int64(len(s))); err != nil {
									return nil, 0, err
								}
								strs[r] = strings.Clone(s)
								if valid != nil {
									valid[r] = true
								}
							} else if valid == nil {
								if err := chargeMem(int64(len(rawCodes))); err != nil {
									return nil, 0, err
								}
								valid = make([]bool, len(rawCodes))
								for k := 0; k < r; k++ {
									valid[k] = true
								}
							}
						}
						dst.Strings = strs
						dst.Valid = valid
						cols[i] = dst
						continue
					}
				}
				if col.Definition.Encoding == typedcolumn.EncodingRawBytesOffsets {
					bc, err := part.Part.BytesColumn(col.Definition.Name, nil, nil)
					if err != nil {
						return nil, 0, err
					}
					if err := chargeMem(int64(nRows) * 16); err != nil {
						return nil, 0, err
					}
					strs := make([]string, nRows)
					for r, rowIdx := range sortedRows {
						rowBytes, err := bc.Row(rowIdx)
						if err != nil {
							return nil, 0, err
						}
						if err := chargeMem(int64(len(rowBytes))); err != nil {
							return nil, 0, err
						}
						strs[r] = string(rowBytes)
					}
					dst.Strings = strs
					cols[i] = dst
					continue
				}

			case ColumnStoreValueBytes:
				bc, err := part.Part.BytesColumn(col.Definition.Name, nil, nil)
				if err != nil {
					return nil, 0, err
				}
				if err := chargeMem(int64(nRows) * 24); err != nil {
					return nil, 0, err
				}
				outBytes := make([][]byte, nRows)
				for r, rowIdx := range sortedRows {
					rowBytes, err := bc.Row(rowIdx)
					if err != nil {
						return nil, 0, err
					}
					if err := chargeMem(int64(len(rowBytes))); err != nil {
						return nil, 0, err
					}
					outBytes[r] = bytes.Clone(rowBytes)
				}
				dst.Bytes = outBytes
				cols[i] = dst
				continue
			}
		}

		if field.Nullable {
			partCol, pOK := part.Part.Columns[col.Definition.Name]
			if pOK && partCol.Definition.Encoding == typedcolumn.EncodingNullableInt64 {
				slice, granules, handled, err := decodeSelectedNullableInt64Column(col, partCol, field, sortedRows, chargeMem)
				if err != nil {
					return nil, 0, err
				}
				if handled {
					if granules > maxGranules {
						maxGranules = granules
					}
					cols[i] = slice
					continue
				}
			}
		}

		// Granule-targeted scalar path for narrow integer / primitive scalar columns.
		if !field.Nullable && typedColumnAdapterPrimitiveScalarColumnType(col.Definition.Type) {
			vals, diag, err := part.scanColumnValuesRows(col.Definition.Name, sortedRows)
			if err != nil {
				return nil, 0, err
			}
			if diag.GranulesDecoded > maxGranules {
				maxGranules = diag.GranulesDecoded
			}
			slice, err := declaredValuesToProjectedSlice(name, field, vals)
			if err != nil {
				return nil, 0, err
			}
			if err := chargeMem(projectedColumnSliceApproxBytes(slice)); err != nil {
				return nil, 0, err
			}
			cols[i] = slice
			continue
		}

		// Generic fallback for any remaining nullable or alternative encodings.
		allVals, err := part.scanColumnValues(col.Definition.Name)
		if err != nil {
			return nil, 0, err
		}
		selVals := make([]columnDeclaredValue, nRows)
		for r, rowIdx := range sortedRows {
			if rowIdx < 0 || rowIdx >= len(allVals) {
				return nil, 0, fmt.Errorf("column %q row %d out of range [0,%d)", name, rowIdx, len(allVals))
			}
			selVals[r] = allVals[rowIdx]
		}
		slice, err := declaredValuesToProjectedSlice(name, field, selVals)
		if err != nil {
			return nil, 0, err
		}
		if err := chargeMem(projectedColumnSliceApproxBytes(slice)); err != nil {
			return nil, 0, err
		}
		cols[i] = slice
	}

	return cols, maxGranules, nil
}

func decodeSelectedFloat64Column(part *typedcolumn.ColumnPart, colName string, sortedRows []int) ([]float64, int, error) {
	partCol, ok := part.Columns[colName]
	if !ok {
		return nil, 0, fmt.Errorf("collections: typed-column adapter missing column %q", colName)
	}
	out := make([]float64, len(sortedRows))
	var reader typedcolumn.GranuleReader
	var blockScratch []float64
	rowPos := 0
	granules := 0
	for blockIdx, block := range partCol.Blocks {
		first := block.Descriptor.FirstRow
		limit := first + block.Descriptor.RowCount
		start := rowPos
		for rowPos < len(sortedRows) && sortedRows[rowPos] < limit {
			if sortedRows[rowPos] < first {
				return nil, 0, fmt.Errorf("collections: row %d before block %d first row %d", sortedRows[rowPos], blockIdx, first)
			}
			rowPos++
		}
		if start == rowPos {
			continue
		}
		values, err := reader.DecodeFloat64Into(blockScratch[:0], block.Granule)
		if err != nil {
			return nil, 0, fmt.Errorf("collections: native float64 column %q block %d: %w", colName, blockIdx, err)
		}
		blockScratch = values
		if len(values) != block.Descriptor.RowCount {
			return nil, 0, fmt.Errorf("collections: native float64 column %q block %d decoded rows=%d want %d", colName, blockIdx, len(values), block.Descriptor.RowCount)
		}
		for k := start; k < rowPos; k++ {
			out[k] = values[sortedRows[k]-first]
		}
		granules += block.Descriptor.LastGranule - block.Descriptor.FirstGranule + 1
	}
	if rowPos != len(sortedRows) {
		return nil, 0, fmt.Errorf("collections: %d rows outside float64 column %q blocks", len(sortedRows)-rowPos, colName)
	}
	return out, granules, nil
}

func decodeSelectedFloat32Column(part *typedcolumn.ColumnPart, colName string, sortedRows []int) ([]float64, int, error) {
	partCol, ok := part.Columns[colName]
	if !ok {
		return nil, 0, fmt.Errorf("collections: typed-column adapter missing column %q", colName)
	}
	out := make([]float64, len(sortedRows))
	var reader typedcolumn.GranuleReader
	var blockScratch []float32
	rowPos := 0
	granules := 0
	for blockIdx, block := range partCol.Blocks {
		first := block.Descriptor.FirstRow
		limit := first + block.Descriptor.RowCount
		start := rowPos
		for rowPos < len(sortedRows) && sortedRows[rowPos] < limit {
			if sortedRows[rowPos] < first {
				return nil, 0, fmt.Errorf("collections: row %d before block %d first row %d", sortedRows[rowPos], blockIdx, first)
			}
			rowPos++
		}
		if start == rowPos {
			continue
		}
		values, err := reader.DecodeFloat32Into(blockScratch[:0], block.Granule)
		if err != nil {
			return nil, 0, fmt.Errorf("collections: native float32 column %q block %d: %w", colName, blockIdx, err)
		}
		blockScratch = values
		if len(values) != block.Descriptor.RowCount {
			return nil, 0, fmt.Errorf("collections: native float32 column %q block %d decoded rows=%d want %d", colName, blockIdx, len(values), block.Descriptor.RowCount)
		}
		for k := start; k < rowPos; k++ {
			out[k] = float64(values[sortedRows[k]-first])
		}
		granules += block.Descriptor.LastGranule - block.Descriptor.FirstGranule + 1
	}
	if rowPos != len(sortedRows) {
		return nil, 0, fmt.Errorf("collections: %d rows outside float32 column %q blocks", len(sortedRows)-rowPos, colName)
	}
	return out, granules, nil
}

func decodeSelectedNullableInt64Column(
	col typedColumnAdapterColumn,
	partCol typedcolumn.ColumnPartColumn,
	field TypedStorageField,
	sortedRows []int,
	chargeMem func(int64) error,
) (ProjectedColumnSlice, int, bool, error) {
	nRows := len(sortedRows)
	dst := ProjectedColumnSlice{
		Name: col.Definition.Name,
		Kind: projectedColumnKindForValueType(field.ValueType),
	}
	if field.Name != "" {
		dst.Name = field.Name
	} else if field.Path != "" {
		dst.Name = field.Path
	}

	var ints []int64
	var flts []float64
	var bools []bool
	var strs []string

	switch field.ValueType {
	case ColumnStoreValueInt64:
		if err := chargeMem(int64(nRows) * 8); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		ints = make([]int64, nRows)
	case ColumnStoreValueDouble, ColumnStoreValueFloat32:
		if err := chargeMem(int64(nRows) * 8); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		flts = make([]float64, nRows)
	case ColumnStoreValueBool:
		if err := chargeMem(int64(nRows)); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		bools = make([]bool, nRows)
	case ColumnStoreValueString:
		if !field.Dictionary || !adapterColumnHasDictValues(col) {
			return ProjectedColumnSlice{}, 0, false, nil
		}
		if err := chargeMem(int64(nRows) * 16); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		strs = make([]string, nRows)
	default:
		return ProjectedColumnSlice{}, 0, false, nil
	}

	valid := make([]bool, nRows)
	missing := make([]bool, nRows)
	allValid := true
	anyMissing := false
	isF32 := field.ValueType == ColumnStoreValueFloat32

	var nScratch typedColumnAdapterNullableScanScratch
	rowPos := 0
	granules := 0
	for blockIdx, block := range partCol.Blocks {
		first := block.Descriptor.FirstRow
		limit := first + block.Descriptor.RowCount
		start := rowPos
		for rowPos < nRows && sortedRows[rowPos] < limit {
			if sortedRows[rowPos] < first {
				return ProjectedColumnSlice{}, 0, false, fmt.Errorf("collections: row %d before nullable block %d first row %d", sortedRows[rowPos], blockIdx, first)
			}
			rowPos++
		}
		if start == rowPos {
			continue
		}
		dVals, dNulls, dDefs, err := nScratch.reader.DecodeNullableInt64Into(nScratch.values[:0], nScratch.nulls[:0], nScratch.defaults[:0], block.Granule)
		if err != nil {
			return ProjectedColumnSlice{}, 0, false, fmt.Errorf("collections: nullable column %q block %d: %w", col.Definition.Name, blockIdx, err)
		}
		nScratch.values, nScratch.nulls, nScratch.defaults = dVals, dNulls, dDefs
		if len(dVals) != block.Descriptor.RowCount {
			return ProjectedColumnSlice{}, 0, false, fmt.Errorf("collections: nullable column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(dVals), block.Descriptor.RowCount)
		}
		for k := start; k < rowPos; k++ {
			j := sortedRows[k] - first
			if dDefs[j] {
				allValid = false
				anyMissing = true
				missing[k] = true
				continue
			}
			if dNulls[j] {
				allValid = false
				continue
			}
			raw := dVals[j]
			switch field.ValueType {
			case ColumnStoreValueInt64:
				valid[k] = true
				ints[k] = raw
			case ColumnStoreValueDouble, ColumnStoreValueFloat32:
				valid[k] = true
				if isF32 {
					flts[k] = float64(math.Float32frombits(uint32(raw)))
				} else {
					flts[k] = math.Float64frombits(uint64(raw))
				}
			case ColumnStoreValueBool:
				valid[k] = true
				bools[k] = raw != 0
			case ColumnStoreValueString:
				if s, ok := adapterColumnDictValueAt(col, raw); ok {
					if err := chargeMem(int64(len(s))); err != nil {
						return ProjectedColumnSlice{}, 0, false, err
					}
					valid[k] = true
					strs[k] = strings.Clone(s)
				} else {
					allValid = false
				}
			}
		}
		granules += block.Descriptor.LastGranule - block.Descriptor.FirstGranule + 1
	}
	if rowPos != nRows {
		return ProjectedColumnSlice{}, 0, false, fmt.Errorf("collections: %d rows outside nullable column %q blocks", nRows-rowPos, col.Definition.Name)
	}

	dst.Int64s = ints
	dst.Float64s = flts
	dst.Bools = bools
	dst.Strings = strs
	if !allValid {
		if err := chargeMem(int64(nRows)); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		dst.Valid = valid
	}
	if anyMissing {
		if err := chargeMem(int64(nRows)); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		dst.Missing = missing
	}
	return dst, granules, true, nil
}

func projectedColumnSliceApproxBytes(s ProjectedColumnSlice) int64 {
	var total int64
	total += int64(len(s.Int64s)) * 8
	total += int64(len(s.Float64s)) * 8
	total += int64(len(s.Bools))
	total += int64(len(s.Valid))
	total += int64(len(s.Missing))
	if len(s.Strings) > 0 {
		total += int64(len(s.Strings)) * 16
		for _, v := range s.Strings {
			total += int64(len(v))
		}
	}
	if len(s.Bytes) > 0 {
		total += int64(len(s.Bytes)) * 24
		for _, v := range s.Bytes {
			total += int64(len(v))
		}
	}
	return total
}

func declaredValuesToProjectedSlice(name string, field TypedStorageField, vals []columnDeclaredValue) (ProjectedColumnSlice, error) {
	n := len(vals)
	dst := ProjectedColumnSlice{
		Name: name,
		Kind: projectedColumnKindForValueType(field.ValueType),
	}
	valid := make([]bool, n)
	missing := make([]bool, n)
	allValid := true
	anyMissing := false

	switch field.ValueType {
	case ColumnStoreValueInt64, ColumnStoreValueInt32, ColumnStoreValueInt16, ColumnStoreValueInt8,
		ColumnStoreValueUint64, ColumnStoreValueUint32, ColumnStoreValueUint16, ColumnStoreValueUint8:
		ints := make([]int64, n)
		for r, v := range vals {
			if !v.Present {
				allValid = false
				anyMissing = true
				missing[r] = true
				continue
			}
			if v.Null {
				allValid = false
				continue
			}
			valid[r] = true
			switch field.ValueType {
			case ColumnStoreValueInt64:
				ints[r] = v.Int64
			case ColumnStoreValueInt32:
				ints[r] = int64(v.Int32)
			case ColumnStoreValueInt16:
				ints[r] = int64(v.Int16)
			case ColumnStoreValueInt8:
				ints[r] = int64(v.Int8)
			case ColumnStoreValueUint64:
				if v.Uint64 > math.MaxInt64 {
					return ProjectedColumnSlice{}, fmt.Errorf("%w: uint64 value %d in column %q exceeds int64 range", ErrColumnQueryPlanUnsupported, v.Uint64, name)
				}
				ints[r] = int64(v.Uint64)
			case ColumnStoreValueUint32:
				ints[r] = int64(v.Uint32)
			case ColumnStoreValueUint16:
				ints[r] = int64(v.Uint16)
			case ColumnStoreValueUint8:
				ints[r] = int64(v.Uint8)
			}
		}
		dst.Kind = ProjectedColumnInt64
		dst.Int64s = ints

	case ColumnStoreValueDouble, ColumnStoreValueFloat32:
		flts := make([]float64, n)
		for r, v := range vals {
			if !v.Present {
				allValid = false
				anyMissing = true
				missing[r] = true
				continue
			}
			if v.Null {
				allValid = false
				continue
			}
			valid[r] = true
			if field.ValueType == ColumnStoreValueFloat32 {
				flts[r] = float64(v.Float32)
			} else {
				flts[r] = v.Double
			}
		}
		dst.Kind = ProjectedColumnFloat64
		dst.Float64s = flts

	case ColumnStoreValueBool:
		bools := make([]bool, n)
		for r, v := range vals {
			if !v.Present {
				allValid = false
				anyMissing = true
				missing[r] = true
				continue
			}
			if v.Null {
				allValid = false
				continue
			}
			valid[r] = true
			bools[r] = v.Bool
		}
		dst.Kind = ProjectedColumnBool
		dst.Bools = bools

	case ColumnStoreValueString:
		strs := make([]string, n)
		for r, v := range vals {
			if !v.Present {
				allValid = false
				anyMissing = true
				missing[r] = true
				continue
			}
			if v.Null {
				allValid = false
				continue
			}
			valid[r] = true
			strs[r] = strings.Clone(v.String)
		}
		dst.Kind = ProjectedColumnString
		dst.Strings = strs

	case ColumnStoreValueBytes:
		bs := make([][]byte, n)
		for r, v := range vals {
			if !v.Present {
				allValid = false
				anyMissing = true
				missing[r] = true
				continue
			}
			if v.Null {
				allValid = false
				continue
			}
			valid[r] = true
			bs[r] = bytes.Clone(v.Bytes)
		}
		dst.Kind = ProjectedColumnBytes
		dst.Bytes = bs

	default:
		return ProjectedColumnSlice{}, fmt.Errorf("%w: unsupported value_type %q for column %q", ErrColumnQueryPlanUnsupported, field.ValueType, name)
	}

	if !allValid {
		dst.Valid = valid
	}
	if anyMissing {
		dst.Missing = missing
	}
	return dst, nil
}

func remapProjectedColumnSlice(src ProjectedColumnSlice, remap []int) ProjectedColumnSlice {
	n := len(remap)
	out := ProjectedColumnSlice{
		Name: src.Name,
		Kind: src.Kind,
	}
	if src.Int64s != nil {
		out.Int64s = make([]int64, n)
		for i, idx := range remap {
			out.Int64s[i] = src.Int64s[idx]
		}
	}
	if src.Float64s != nil {
		out.Float64s = make([]float64, n)
		for i, idx := range remap {
			out.Float64s[i] = src.Float64s[idx]
		}
	}
	if src.Bools != nil {
		out.Bools = make([]bool, n)
		for i, idx := range remap {
			out.Bools[i] = src.Bools[idx]
		}
	}
	if src.Strings != nil {
		out.Strings = make([]string, n)
		for i, idx := range remap {
			out.Strings[i] = src.Strings[idx]
		}
	}
	if src.Bytes != nil {
		out.Bytes = make([][]byte, n)
		for i, idx := range remap {
			out.Bytes[i] = src.Bytes[idx]
		}
	}
	if src.Valid != nil {
		out.Valid = make([]bool, n)
		for i, idx := range remap {
			out.Valid[i] = src.Valid[idx]
		}
	}
	if src.Missing != nil {
		out.Missing = make([]bool, n)
		for i, idx := range remap {
			out.Missing[i] = src.Missing[idx]
		}
	}
	return out
}
