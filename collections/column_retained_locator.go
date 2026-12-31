package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sort"
	"sync"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/valuelog"
)

const (
	typedColumnAdapterRetainedLocatorColumn = "__treedb_retained_locator"

	// semanticStreamPackedLocatorRowBits encodes rowInBlock in the low 11 bits
	// (1 << 11 == 2048 == columnRetainedSemanticStreamV1BlockRows) and blockID in
	// bits 11..62 (52 bits, strictly positive, keeping int64 bitcast >= 0 so
	// typedcolumn's signed int64 delta/FOR/PCO encoders see strictly increasing
	// non-negative values on append-order ingest).
	semanticStreamPackedLocatorRowBits    = 11
	semanticStreamPackedLocatorRowMask    = (uint64(1) << semanticStreamPackedLocatorRowBits) - 1
	semanticStreamPackedLocatorMaxBlockID = (uint64(1) << (63 - semanticStreamPackedLocatorRowBits)) - 1

	// semanticStreamPackedLocatorEmptyObject denotes an explicitly empty
	// non-column residual object ({}), used by direct all-projected-declared
	// columnar bulk commits (e.g. Parquet/CSV with zero undeclared fields) so
	// no redundant semantic-stream block is written while 0 remains strictly
	// reserved as an invalid/uninitialized sentinel.
	semanticStreamPackedLocatorEmptyObject uint64 = 1

	// globalSortSpillRetainedLocatorTag marks the optional trailing packed
	// uint64 retained-locator section in GlobalSortMerge spill chunks. Absent
	// (0 bytes emitted) whenever implicit retained locators are inactive.
	globalSortSpillRetainedLocatorTag byte = 0xA5

	defaultOmitPKRetainedBlockCacheBlocks        = 64
	defaultOmitPKRetainedBlockCacheMaxBytes      = 32 << 20
	minOmitPKRetainedBlockCacheMaxBytesPerWorker = 64 << 10
)

func init() {
	if 1<<semanticStreamPackedLocatorRowBits != columnRetainedSemanticStreamV1BlockRows {
		panic("collections: semanticStreamPackedLocatorRowBits mismatch with columnRetainedSemanticStreamV1BlockRows")
	}
}

// columnStoreUsesImplicitRetainedLocator reports whether typed column parts
// (.tca) carry an implicit internal uint64 retained-payload locator column
// (__treedb_retained_locator) mapping each physical row to its
// (blockID, rowInBlock) position in retained/semantic-stream-v1.
//
// It is active ONLY when omit_primary_key_index = true AND
// retained_payload = 'non-column' (semantic-stream-v1) with typed column parts.
// It is strictly inactive (zero storage/CPU overhead) for retained_payload =
// 'none', retained_payload = 'full', and standard primary-key-indexed tables.
func columnStoreUsesImplicitRetainedLocator(cfg ColumnStoreConfig) bool {
	return cfg.Enabled &&
		cfg.OmitPrimaryKeyIndex &&
		cfg.RetainedPayload == ColumnRetainedPayloadNonColumn &&
		columnRetainedPayloadEffectiveEncoding(&cfg) == ColumnRetainedPayloadEncodingSemanticStreamV1 &&
		columnStoreHasTypedColumnPartOwners(cfg)
}

func columnStoreMetaUsesImplicitRetainedLocator(meta CollectionMeta) bool {
	if meta.Options.ColumnStore == nil {
		return false
	}
	return columnStoreUsesImplicitRetainedLocator(*meta.Options.ColumnStore)
}

func packSemanticStreamV2Locator(blockID, row uint64) (uint64, error) {
	if blockID == 0 || blockID > semanticStreamPackedLocatorMaxBlockID {
		return 0, fmt.Errorf("collections: semantic-stream retained locator block_id=%d outside valid range [1,%d]", blockID, semanticStreamPackedLocatorMaxBlockID)
	}
	if row >= columnRetainedSemanticStreamV1BlockRows {
		return 0, fmt.Errorf("collections: semantic-stream retained locator row=%d outside valid range [0,%d)", row, columnRetainedSemanticStreamV1BlockRows)
	}
	return (blockID << semanticStreamPackedLocatorRowBits) | row, nil
}

func unpackSemanticStreamV2Locator(packed uint64) (uint64, uint64, error) {
	if packed == 0 {
		return 0, 0, errors.New("collections: missing or zero packed semantic-stream retained locator")
	}
	if packed == semanticStreamPackedLocatorEmptyObject {
		return 0, 0, nil
	}
	if packed>>63 != 0 {
		return 0, 0, fmt.Errorf("collections: invalid packed semantic-stream retained locator %#x (sign bit set)", packed)
	}
	blockID := packed >> semanticStreamPackedLocatorRowBits
	row := packed & semanticStreamPackedLocatorRowMask
	if blockID == 0 || blockID > semanticStreamPackedLocatorMaxBlockID {
		return 0, 0, fmt.Errorf("collections: invalid packed semantic-stream retained locator block_id=%d", blockID)
	}
	return blockID, row, nil
}

func packSemanticStreamV2LocatorFromRaw(raw []byte) (uint64, error) {
	blockKey, row, ok, err := parseColumnRetainedSemanticStreamV1Locator(raw)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, errors.New("collections: retained payload is not a semantic-stream locator")
	}
	if len(blockKey) != columnRetainedSemanticStreamV2BlockKeySize {
		return 0, fmt.Errorf("collections: implicit retained locator requires compact 8-byte semantic-stream v2 block key, got %d bytes", len(blockKey))
	}
	blockID := binary.BigEndian.Uint64(blockKey)
	return packSemanticStreamV2Locator(blockID, row)
}

func columnRetainedSemanticStreamV2BlockKey(blockID uint64) [columnRetainedSemanticStreamV2BlockKeySize]byte {
	var key [columnRetainedSemanticStreamV2BlockKeySize]byte
	binary.BigEndian.PutUint64(key[:], blockID)
	return key
}

// semanticStreamRetainedBlockReader caches decompressed raw crss1blk blocks
// keyed by uint64 blockID so locator-based scans decompress each block at most
// once per cache residency while decoding only the individual rows visited.
type semanticStreamRetainedBlockReader struct {
	snap       *backenddb.Snapshot
	catalog    *collectionCatalog
	streamRoot string

	nativeRead      *NativeJSONRead
	nativeDomain    nativeDomainRead
	hasNativeDomain bool
	nativeBuf       []byte

	maxBlocks   int
	maxBytes    int64
	cachedBytes int64
	blocks      map[uint64][]byte
	leases      map[uint64]*memtable.COWExternalLease
	order       []uint64
}

func omitPKRetainedBlockCacheBudgetBytes(workers int) int64 {
	if workers <= 1 {
		return defaultOmitPKRetainedBlockCacheMaxBytes
	}
	perWorker := int64(defaultOmitPKRetainedBlockCacheMaxBytes) / int64(workers)
	if perWorker < minOmitPKRetainedBlockCacheMaxBytesPerWorker {
		perWorker = minOmitPKRetainedBlockCacheMaxBytesPerWorker
	}
	return perWorker
}

func newSemanticStreamRetainedBlockReader(snap *backenddb.Snapshot, catalog *collectionCatalog, maxBlocks int) *semanticStreamRetainedBlockReader {
	return newSemanticStreamRetainedBlockReaderWithBudget(snap, catalog, maxBlocks, defaultOmitPKRetainedBlockCacheMaxBytes)
}

func newSemanticStreamRetainedBlockReaderWithBudget(snap *backenddb.Snapshot, catalog *collectionCatalog, maxBlocks int, maxBytes int64) *semanticStreamRetainedBlockReader {
	if maxBlocks <= 0 {
		maxBlocks = defaultOmitPKRetainedBlockCacheBlocks
	}
	if maxBytes <= 0 {
		maxBytes = defaultOmitPKRetainedBlockCacheMaxBytes
	}
	return &semanticStreamRetainedBlockReader{
		snap:       snap,
		catalog:    catalog,
		streamRoot: collectionRetainedSemanticStreamRootName(catalog.meta.Name),
		maxBlocks:  maxBlocks,
		maxBytes:   maxBytes,
		blocks:     make(map[uint64][]byte, min(maxBlocks, 16)),
		order:      make([]uint64, 0, min(maxBlocks, 16)),
	}
}

func newNativeSemanticStreamRetainedBlockReader(read *NativeJSONRead, maxBlocks int) (*semanticStreamRetainedBlockReader, error) {
	if maxBlocks <= 0 {
		maxBlocks = defaultOmitPKRetainedBlockCacheBlocks
	}
	source, ok := read.collection.domains.Get("retained/semantic-stream-v1")
	if !ok {
		return nil, errors.New("collections: native semantic-stream-v1 domain missing")
	}
	domain, err := newNativeDomainRead(source, read.capture.Snapshot())
	if err != nil {
		return nil, err
	}
	return &semanticStreamRetainedBlockReader{
		nativeRead:      read,
		nativeDomain:    domain,
		hasNativeDomain: true,
		maxBlocks:       maxBlocks,
		maxBytes:        defaultOmitPKRetainedBlockCacheMaxBytes,
		blocks:          make(map[uint64][]byte, min(maxBlocks, 16)),
		leases:          make(map[uint64]*memtable.COWExternalLease, min(maxBlocks, 16)),
		order:           make([]uint64, 0, min(maxBlocks, 16)),
	}, nil
}

func (r *semanticStreamRetainedBlockReader) nativeAllocator() backenddb.NativeSemanticAllocator {
	if r == nil || !r.hasNativeDomain || r.nativeRead == nil || r.nativeRead.capture == nil {
		return nil
	}
	return r.nativeRead.capture.NativeAllocator()
}

func (r *semanticStreamRetainedBlockReader) evictOldest() bool {
	if len(r.order) == 0 {
		return false
	}
	evict := r.order[0]
	copy(r.order, r.order[1:])
	r.order = r.order[:len(r.order)-1]
	if evicted, ok := r.blocks[evict]; ok {
		r.cachedBytes -= int64(cap(evicted))
		delete(r.blocks, evict)
	}
	if lease, ok := r.leases[evict]; ok {
		if lease != nil {
			lease.Close()
		}
		delete(r.leases, evict)
	}
	if r.cachedBytes < 0 {
		r.cachedBytes = 0
	}
	return true
}

func (r *semanticStreamRetainedBlockReader) close() {
	if r == nil {
		return
	}
	r.hasNativeDomain = false
	r.nativeDomain = nativeDomainRead{}
	for _, lease := range r.leases {
		if lease != nil {
			lease.Close()
		}
	}
	clear(r.leases)
	clear(r.blocks)
	r.order = nil
	r.cachedBytes = 0
}

func (r *semanticStreamRetainedBlockReader) rawBlock(blockID uint64) ([]byte, func(), error) {
	if raw, ok := r.blocks[blockID]; ok {
		return raw, nil, nil
	}
	key := columnRetainedSemanticStreamV2BlockKey(blockID)
	var stored []byte
	if r.hasNativeDomain {
		scratch, err := r.nativeRead.physicalScratch()
		if err != nil {
			return nil, nil, err
		}
		entry, err := r.nativeDomain.getEntry(key[:], scratch, r.nativeRead.readLeaf)
		if err != nil {
			if errors.Is(err, tree.ErrKeyNotFound) {
				return nil, nil, fmt.Errorf("collections: semantic-stream-v1 retained block %d missing", blockID)
			}
			return nil, nil, err
		}
		if entry.Flags&node.FlagTombstone != 0 {
			return nil, nil, fmt.Errorf("collections: semantic-stream-v1 retained block %d deleted", blockID)
		}
		stored = entry.Value
		if entry.Flags&node.FlagPointer != 0 {
			var lease *memtable.COWExternalLease
			val, err := r.nativeRead.readValue(entry.ValuePtr, func(n uint64) error {
				alloc := r.nativeAllocator()
				if alloc == nil {
					return nil
				}
				var admitErr error
				lease, admitErr = alloc.AdmitNativeBytes(n)
				return admitErr
			})
			if lease != nil {
				defer lease.Close()
			}
			if err != nil {
				return nil, nil, err
			}
			stored = val
		}
	} else {
		block, found, err := collectionGetAppendAtCatalogRoot(r.snap, r.catalog, r.streamRoot, key[:], nil)
		if err != nil {
			return nil, nil, err
		}
		if !found {
			return nil, nil, fmt.Errorf("collections: semantic-stream-v1 retained block %d missing", blockID)
		}
		stored = block
	}

	var decodedLease *memtable.COWExternalLease
	var decoderLease *memtable.COWExternalLease
	defer func() {
		if decoderLease != nil {
			decoderLease.Close()
		}
		if decodedLease != nil {
			decodedLease.Close()
		}
	}()

	var expectedRawLen uint64
	if alloc := r.nativeAllocator(); alloc != nil {
		rawLen := uint64(len(stored))
		magic, compressed := columnRetainedSemanticStreamV1CompressedBlockMagic(stored)
		if compressed {
			var err error
			rawLen, _, err = readColumnRetainedSemanticStreamV1Uvarint(stored, len(magic), "compressed raw block length")
			if err != nil {
				return nil, nil, err
			}
			if rawLen == 0 || rawLen > maxColumnRetainedSemanticStreamV1CompressedRawBlockBytes {
				return nil, nil, backenddb.ErrNativeSemanticUnsupported
			}
		}
		expectedRawLen = rawLen
		// Evict stale cached blocks before admitting the replacement block so
		// tight native budgets release evicted cache leases ahead of admission.
		if r.maxBlocks > 0 && r.maxBytes > 0 && rawLen <= uint64(r.maxBytes) {
			for len(r.order) > 0 && (len(r.order) >= r.maxBlocks || r.cachedBytes+int64(rawLen) > r.maxBytes) {
				r.evictOldest()
			}
		}
		var err error
		decodedLease, err = alloc.AdmitNativeBytes(memtable.COWAllocationCharge(rawLen))
		if err != nil {
			return nil, nil, err
		}
		if compressed {
			sizes, e := valuelog.COWDecoderRetentionSizes(0, rawLen, uint64(len(stored)), max(rawLen, 1<<20))
			if e != nil {
				return nil, nil, e
			}
			var decoderCharge uint64
			for _, n := range []uint64{sizes.OwnerWrapper, sizes.DefinitionCopy, sizes.RawBacking, sizes.InputBacking, sizes.SequenceBacking, rawLen} {
				if err = nativeTypedCheckedAdd(&decoderCharge, memtable.COWAllocationCharge(n)); err != nil {
					return nil, nil, err
				}
			}
			for i := 0; i < sizes.FixedAllocationCount; i++ {
				if err = nativeTypedCheckedAdd(&decoderCharge, memtable.COWAllocationCharge(sizes.FixedAllocationBytes)); err != nil {
					return nil, nil, err
				}
			}
			decoderLease, err = alloc.AdmitNativeBytes(decoderCharge)
			if err != nil {
				return nil, nil, err
			}
		}
	}

	raw, err := decodeColumnRetainedSemanticStreamV1StoredBlock(stored)
	if err != nil {
		return nil, nil, err
	}
	if decodedLease != nil && uint64(len(raw)) > expectedRawLen {
		return nil, nil, backenddb.ErrNativeSemanticUnsupported
	}
	// Allocate an exact-capacity owned slice independent of reader/pointer scratch
	// while decoderLease still covers raw, so cap(owned) == len(raw) matches
	// decodedLease's native byte admission with zero unadmitted overlap.
	owned := make([]byte, len(raw))
	copy(owned, raw)
	raw = nil
	if decoderLease != nil {
		decoderLease.Close()
		decoderLease = nil
	}
	ownedBytes := int64(cap(owned))
	if r.maxBlocks > 0 && r.maxBytes > 0 && ownedBytes <= r.maxBytes {
		if prev, exists := r.blocks[blockID]; exists {
			r.cachedBytes -= int64(cap(prev))
			if prevLease, ok := r.leases[blockID]; ok {
				if prevLease != nil {
					prevLease.Close()
				}
				delete(r.leases, blockID)
			}
		} else {
			r.order = append(r.order, blockID)
		}
		r.blocks[blockID] = owned
		if decodedLease != nil {
			if r.leases == nil {
				r.leases = make(map[uint64]*memtable.COWExternalLease, min(r.maxBlocks, 16))
			}
			r.leases[blockID] = decodedLease
			decodedLease = nil
		}
		r.cachedBytes += ownedBytes
		for len(r.order) > 0 && (len(r.order) > r.maxBlocks || r.cachedBytes > r.maxBytes) {
			r.evictOldest()
		}
		if r.cachedBytes < 0 {
			r.cachedBytes = 0
		}
		return owned, nil, nil
	}
	var release func()
	if decodedLease != nil {
		l := decodedLease
		decodedLease = nil
		release = l.Close
	}
	return owned, release, nil
}

func (r *semanticStreamRetainedBlockReader) decodeRowObject(packed uint64) (map[string]any, error) {
	if packed == semanticStreamPackedLocatorEmptyObject {
		return make(map[string]any), nil
	}
	blockID, row, err := unpackSemanticStreamV2Locator(packed)
	if err != nil {
		return nil, err
	}
	raw, release, err := r.rawBlock(blockID)
	if err != nil {
		return nil, err
	}
	if release != nil {
		defer release()
	}
	return decodeColumnRetainedSemanticStreamV1BlockRowObject(raw, row)
}

type omitPKRetainedGenerationSpec struct {
	generation uint64
	typedRef   ColumnAssetRef
	hasTyped   bool
	rowRef     ColumnAssetRef
	hasRow     bool
	rows       int
}

func collectOmitPKRetainedGenerations(records []columnManifestRecord) ([]omitPKRetainedGenerationSpec, error) {
	byGen := make(map[uint64]*omitPKRetainedGenerationSpec)
	for _, rec := range records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			return nil, err
		}
		if part.PartRole == ColumnManifestPartRoleTombstone || part.PartRole == ColumnManifestPartRoleDelta {
			return nil, fmt.Errorf("collections: unsupported mutation part role %q in omit_primary_key_index retained scan", part.PartRole)
		}
		gen := part.AssetRef.Generation
		if gen == 0 {
			continue
		}
		spec := byGen[gen]
		if spec == nil {
			spec = &omitPKRetainedGenerationSpec{generation: gen}
			byGen[gen] = spec
		}
		switch part.AssetRef.Kind {
		case ColumnAssetKindTCS1TypedColumnPart:
			if part.AssetRef.PartID == typedColumnPartAssetPartID {
				spec.typedRef = part.AssetRef
				spec.hasTyped = true
				if part.Rows > spec.rows {
					spec.rows = part.Rows
				}
			}
		case ColumnAssetKindTCS1PartImage:
			spec.rowRef = part.AssetRef
			spec.hasRow = true
			if part.Rows > spec.rows {
				spec.rows = part.Rows
			}
		}
	}
	gens := make([]omitPKRetainedGenerationSpec, 0, len(byGen))
	for _, spec := range byGen {
		if spec.rows == 0 {
			continue
		}
		if !spec.hasTyped {
			return nil, fmt.Errorf("collections: omit_primary_key_index generation %d missing typed_column_part", spec.generation)
		}
		gens = append(gens, *spec)
	}
	sort.Slice(gens, func(i, j int) bool { return gens[i].generation < gens[j].generation })
	return gens, nil
}

type omitPKRetainedPartDecoded struct {
	partBuf      globalSortTypedPartBuffer
	rowIDs       [][]byte
	rowAssetVals [][]columnDeclaredValue
}

func (p *omitPKRetainedPartDecoded) reset() {
	p.partBuf.resetRefs()
	p.rowIDs = nil
	p.rowAssetVals = nil
}

func decodeOmitPKRetainedGeneration(
	ctx context.Context,
	collectionName string,
	cfg ColumnStoreConfig,
	typedFields []TypedStorageField,
	typedDictModes map[string]typedColumnAdapterDictionaryMode,
	rowAssetCols []ColumnStoreColumn,
	spec omitPKRetainedGenerationSpec,
	readCache *columnPhysicalAssetReadCache,
	rawScratch []byte,
	dst *omitPKRetainedPartDecoded,
) ([]byte, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return rawScratch, err
		}
	}
	dst.reset()
	rawTyped, err := readCache.read(spec.typedRef, rawScratch)
	if err != nil {
		return rawScratch, fmt.Errorf("collections: omit_primary_key_index read typed_column_part generation=%d: %w", spec.generation, err)
	}
	rawScratch = rawTyped
	adapterPart, err := typedColumnAdapterPartFromBytesForReconstruction(typedColumnAdapterOptions{
		Fields:                 typedFields,
		SchemaVersion:          uint32(cfg.SchemaHash),
		DictionaryModes:        typedDictModes,
		IncludeRetainedLocator: true,
	}, rawTyped)
	if err != nil {
		return rawScratch, fmt.Errorf("collections: omit_primary_key_index decode typed_column_part generation=%d: %w", spec.generation, err)
	}
	if err := dst.partBuf.decodeFromPart(adapterPart); err != nil {
		return rawScratch, fmt.Errorf("collections: omit_primary_key_index buffer typed_column_part generation=%d: %w", spec.generation, err)
	}
	if len(dst.partBuf.retainedLocators) != dst.partBuf.rows {
		return rawScratch, fmt.Errorf("collections: omit_primary_key_index generation=%d missing implicit retained locators (%d/%d)", spec.generation, len(dst.partBuf.retainedLocators), dst.partBuf.rows)
	}
	if spec.hasRow {
		rawRow, err := readCache.read(spec.rowRef, nil)
		if err != nil {
			return rawScratch, fmt.Errorf("collections: omit_primary_key_index read row asset generation=%d: %w", spec.generation, err)
		}
		if len(rowAssetCols) == 0 {
			ids, err := decodeOmitPKRowAssetIDsOnly(ctx, collectionName, rawRow, spec.rowRef, cfg)
			if err != nil {
				return rawScratch, fmt.Errorf("collections: omit_primary_key_index decode row asset ids generation=%d: %w", spec.generation, err)
			}
			dst.rowIDs = ids
		} else {
			asset, err := decodeColumnPhysicalAsset(rawRow)
			if err != nil {
				return rawScratch, fmt.Errorf("collections: omit_primary_key_index decode row asset generation=%d: %w", spec.generation, err)
			}
			dst.rowIDs = make([][]byte, len(asset.Rows))
			dst.rowAssetVals = make([][]columnDeclaredValue, len(asset.Rows))
			for i, r := range asset.Rows {
				dst.rowIDs[i] = r.ID
				dst.rowAssetVals[i] = r.Values
			}
		}
	} else if len(rowAssetCols) > 0 {
		return rawScratch, fmt.Errorf("collections: omit_primary_key_index generation=%d missing row asset for %d row-asset columns", spec.generation, len(rowAssetCols))
	}
	return rawScratch, nil
}

func decodeOmitPKRowAssetIDsOnly(ctx context.Context, collectionName string, raw []byte, ref ColumnAssetRef, cfg ColumnStoreConfig) ([][]byte, error) {
	view := columnPhysicalScanSnapshotView{CollectionName: collectionName, Config: columnStoreRowAssetConfig(cfg)}
	meta, ok, err := parseColumnPhysicalAssetEncodedIDMeta(raw, ref, &view, ColumnPublishOperationInsert)
	if err != nil {
		return nil, err
	}
	if ok {
		ids := make([][]byte, meta.RowCount)
		switch {
		case meta.IsDenseIDRange:
			arena := make([]byte, meta.RowCount*8)
			for i := 0; i < meta.RowCount; i++ {
				off := i * 8
				binary.BigEndian.PutUint64(arena[off:off+8], meta.BaseID+uint64(i))
				ids[i] = arena[off : off+8 : off+8]
			}
		case meta.IsFixedIDBlocksZSTD:
			arena, err := decodeColumnPhysicalFixedIDBlocksIntoArena(ctx, raw, meta.FixedIDBlocks)
			if err != nil {
				return nil, err
			}
			w := meta.IDWidth
			for i := 0; i < meta.RowCount; i++ {
				off := i * w
				ids[i] = arena[off : off+w : off+w]
			}
		default:
			w := meta.IDWidth
			arena := make([]byte, meta.RowCount*w)
			copy(arena, meta.FixedIDBytes)
			for i := 0; i < meta.RowCount; i++ {
				off := i * w
				ids[i] = arena[off : off+w : off+w]
			}
		}
		return ids, nil
	}
	asset, err := decodeColumnPhysicalAsset(raw)
	if err != nil {
		return nil, err
	}
	ids := make([][]byte, len(asset.Rows))
	for i, r := range asset.Rows {
		ids[i] = r.ID
	}
	return ids, nil
}

func buildOmitPKColumnRoutes(cfg ColumnStoreConfig, typedFields []TypedStorageField, rowAssetCols []ColumnStoreColumn) ([]insertOnlyColumnRoute, error) {
	typedIdxByPath := make(map[string]int, len(typedFields))
	for i, f := range typedFields {
		typedIdxByPath[f.Path] = i
	}
	rowIdxByPath := make(map[string]int, len(rowAssetCols))
	for i, col := range rowAssetCols {
		rowIdxByPath[col.Path] = i
	}
	routes := make([]insertOnlyColumnRoute, len(cfg.Columns))
	for i, col := range cfg.Columns {
		if columnStoreColumnIsTypedColumnPart(col) {
			idx, ok := typedIdxByPath[col.Path]
			if !ok {
				return nil, fmt.Errorf("collections: omit_primary_key_index missing typed column route for %q", col.Path)
			}
			routes[i] = insertOnlyColumnRoute{isTyped: true, srcIdx: idx}
		} else {
			idx, ok := rowIdxByPath[col.Path]
			if !ok {
				return nil, fmt.Errorf("collections: omit_primary_key_index missing row-asset column route for %q", col.Path)
			}
			routes[i] = insertOnlyColumnRoute{isTyped: false, srcIdx: idx}
		}
	}
	return routes, nil
}

func reconstructOmitPKRowInto(
	arena []byte,
	cfg ColumnStoreConfig,
	routes []insertOnlyColumnRoute,
	decoded *omitPKRetainedPartDecoded,
	partRow int,
	blockReader *semanticStreamRetainedBlockReader,
	valuesBuf []columnDeclaredValue,
	fallbackIDBuf *[8]byte,
) ([]byte, []byte, []byte, error) {
	if partRow < 0 || partRow >= decoded.partBuf.rows {
		return arena, nil, nil, fmt.Errorf("collections: omit_primary_key_index row %d outside part rows %d", partRow, decoded.partBuf.rows)
	}
	primaryID := decoded.partBuf.primaryIDs[partRow]
	var id []byte
	var rowVals []columnDeclaredValue
	if len(decoded.rowIDs) > 0 {
		if primaryID < 0 || int(primaryID) >= len(decoded.rowIDs) {
			return arena, nil, nil, fmt.Errorf("collections: omit_primary_key_index primary_id=%d outside row asset rows=%d", primaryID, len(decoded.rowIDs))
		}
		id = decoded.rowIDs[int(primaryID)]
		if len(decoded.rowAssetVals) > 0 {
			rowVals = decoded.rowAssetVals[int(primaryID)]
		}
	}
	locator := decoded.partBuf.retainedLocators[partRow]
	if len(id) == 0 {
		binary.BigEndian.PutUint64(fallbackIDBuf[:], locator)
		id = fallbackIDBuf[:]
	}
	for i, route := range routes {
		if route.isTyped {
			if err := decoded.partBuf.writeValueAt(route.srcIdx, partRow, &valuesBuf[i]); err != nil {
				return arena, nil, nil, err
			}
		} else {
			if route.srcIdx >= len(rowVals) {
				return arena, nil, nil, fmt.Errorf("collections: omit_primary_key_index row-asset value index %d outside %d", route.srcIdx, len(rowVals))
			}
			valuesBuf[i] = rowVals[route.srcIdx]
		}
	}
	retainedObj, err := blockReader.decodeRowObject(locator)
	if err != nil {
		return arena, nil, nil, err
	}
	nextArena, doc, err := reconstructColumnJSONDocumentFromObjectProjectedIntoBounded(arena[:0], 0, cfg, retainedObj, valuesBuf, nil, nil, 0)
	if err != nil {
		return nextArena, nil, nil, err
	}
	return nextArena, id, doc, nil
}

func (c *Collection) wrapOmitPKScanWithRLS(
	capturedMeta CollectionMeta,
	maxDocuments int,
	rlsCtx *scanRLSContext,
	fn func(BorrowedDocumentRecord) (bool, error),
) (effectiveMax int, effectiveFn func(BorrowedDocumentRecord) (bool, error), err error) {
	if rlsCtx == nil {
		return maxDocuments, fn, nil
	}
	if rlsCtx.explicitBypass || c.privateStagingLease != nil {
		rlsCtx.bypass = true
	} else {
		p, policy, bypass, rlsErr := c.resolveRLSPrincipalForMeta(rlsCtx.ctx, capturedMeta)
		if rlsErr != nil {
			return 0, nil, rlsErr
		}
		rlsCtx.p = p
		rlsCtx.policy = policy
		rlsCtx.bypass = bypass
	}
	if rlsCtx.bypass || !rlsCtx.policy.Enabled {
		return maxDocuments, func(rec BorrowedDocumentRecord) (bool, error) {
			if err := rlsCtx.ctx.Err(); err != nil {
				return false, err
			}
			return fn(rec)
		}, nil
	}
	var jsonScratch []byte
	effectiveMax = math.MaxInt
	if rlsCtx.countDeniedTowardMax {
		effectiveMax = maxDocuments
	}
	return effectiveMax, func(rec BorrowedDocumentRecord) (bool, error) {
		if err := rlsCtx.ctx.Err(); err != nil {
			return false, err
		}
		if rlsCtx.beforeRLSCheck != nil {
			if err := rlsCtx.beforeRLSCheck(); err != nil {
				return false, err
			}
		}
		allowed, checkErr := c.checkRLSReadWithMaterializer(rlsCtx.ctx, rlsCtx.p, rlsCtx.policy, DocumentFormatJSON, rec.Document, nil, &jsonScratch)
		if checkErr != nil {
			return false, checkErr
		}
		if !allowed {
			return true, nil
		}
		if !rlsCtx.countDeniedTowardMax {
			if rlsCtx.emitted >= rlsCtx.maxDocuments {
				rlsCtx.truncated = true
				return false, nil
			}
			rlsCtx.emitted++
		}
		return fn(rec)
	}, nil
}

// scanOmitPKRetainedDocumentsRange performs a lossless reconstructed document
// scan in physical column-part order over an append-only
// omit_primary_key_index = true, retained_payload = 'non-column'
// (semantic-stream-v1) collection using the implicit __treedb_retained_locator
// column in active .tca parts.
//
// Bounded or reversed primary-key range scans (opts.HasStart || opts.HasEnd ||
// opts.Reverse) still fail closed with ErrPrimaryKeyIndexOmitted because no
// primary-key B+Tree index exists.
func (c *Collection) scanOmitPKRetainedDocumentsRange(
	ctx context.Context,
	opts PrimaryKeyRangeScanOptions,
	maxDocuments int,
	fn func(BorrowedDocumentRecord) (bool, error),
	allowRequiresRLS bool,
) (bool, error) {
	return c.scanOmitPKRetainedDocumentsRangeWithFlushState(ctx, opts, maxDocuments, fn, allowRequiresRLS, nil, false, false)
}

func (c *Collection) scanOmitPKRetainedDocumentsRangeWithFlushState(
	ctx context.Context,
	opts PrimaryKeyRangeScanOptions,
	maxDocuments int,
	fn func(BorrowedDocumentRecord) (bool, error),
	allowRequiresRLS bool,
	rlsCtx *scanRLSContext,
	admissionLocked bool,
	vectorMutationLocked bool,
) (bool, error) {
	if opts.HasStart || opts.HasEnd || opts.Reverse {
		return false, ErrPrimaryKeyIndexOmitted
	}
	if c == nil {
		return false, errCollectionNil
	}
	if maxDocuments <= 0 {
		return false, errors.New("collections: max documents must be positive")
	}
	if fn == nil {
		return false, errors.New("collections: scan callback is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if c.nativeJSON != nil {
		return c.scanNativeOmitPKRetainedDocumentsRange(ctx, maxDocuments, fn, allowRequiresRLS, rlsCtx)
	}
	if c.db == nil {
		return false, errCollectionDBNil
	}
	var flushErr error
	if vectorMutationLocked {
		flushErr = c.flushBufferedWritesWithVectorMutationLocked()
	} else if admissionLocked {
		flushErr = c.flushBufferedWritesWithVectorAdmissionLocked()
	} else {
		flushErr = c.flushBufferedWrites()
	}
	if flushErr != nil {
		return false, flushErr
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return false, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()
	catalog, err := c.catalogForSnapshotWithAccess(snap, false, true, allowRequiresRLS)
	if err != nil {
		return false, err
	}
	if catalog == nil {
		return false, errCollectionNotFound
	}
	if !allowRequiresRLS && c.RLSEnabled() {
		return false, ErrRLSMissingPrincipal
	}
	if !columnStoreMetaUsesImplicitRetainedLocator(catalog.meta) {
		return false, ErrPrimaryKeyIndexOmitted
	}
	if rlsCtx == nil && !allowRequiresRLS && c.privateStagingLease == nil && (catalog.meta.RequiresRLS || c.RLSEnabled()) {
		return false, ErrRLSMissingPrincipal
	}
	effectiveMax, effectiveFn, err := c.wrapOmitPKScanWithRLS(catalog.meta, maxDocuments, rlsCtx, fn)
	if err != nil {
		return false, err
	}
	cfg := *catalog.meta.Options.ColumnStore
	if cfg.AssetManager == nil || cfg.AssetManager.Namespace == "" {
		return false, errors.New("collections: omit_primary_key_index retained scan requires column asset manager metadata")
	}
	manifestRoot := catalog.rootID(collectionColumnManifestRootName(catalog.meta.Name))
	if manifestRoot == 0 {
		return false, nil
	}
	records, err := loadColumnManifestRecordsFromRoot(snap, manifestRoot)
	if err != nil {
		return false, err
	}
	gens, err := collectOmitPKRetainedGenerations(records)
	if err != nil {
		return false, err
	}
	if len(gens) == 0 {
		return false, nil
	}

	typedFields := columnStoreTypedColumnPartFields(cfg)
	typedDictModes := typedColumnValuesByCodeDictionaryModes(typedFields)
	rowAssetCols := columnStoreRowAssetColumns(cfg)
	routes, err := buildOmitPKColumnRoutes(cfg, typedFields, rowAssetCols)
	if err != nil {
		return false, err
	}
	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), cfg.AssetManager.Namespace, ColumnAssetReadIntegrityVerify)
	if err != nil {
		return false, err
	}
	readCache.setCipherBound(resolveHandleColumnAssetCipher(c.db))
	readCache.operationLocal = c.nativeOperationLocalReads
	defer func() { _ = readCache.close() }()

	blockReader := newSemanticStreamRetainedBlockReader(snap, catalog, defaultOmitPKRetainedBlockCacheBlocks)
	defer blockReader.close()

	var decoded omitPKRetainedPartDecoded
	defer decoded.reset()
	var rawScratch []byte
	var arena []byte
	var fallbackID [8]byte
	valuesBuf := make([]columnDeclaredValue, len(cfg.Columns))

	scanned := 0
	for _, spec := range gens {
		rawScratch, err = decodeOmitPKRetainedGeneration(ctx, catalog.meta.Name, cfg, typedFields, typedDictModes, rowAssetCols, spec, &readCache, rawScratch, &decoded)
		if err != nil {
			return false, err
		}
		n := decoded.partBuf.rows
		for partRow := 0; partRow < n; partRow++ {
			if partRow&63 == 0 {
				if err := ctx.Err(); err != nil {
					return false, err
				}
			}
			if scanned >= effectiveMax {
				return true, nil
			}
			var id, doc []byte
			arena, id, doc, err = reconstructOmitPKRowInto(arena, cfg, routes, &decoded, partRow, blockReader, valuesBuf, &fallbackID)
			if err != nil {
				return false, err
			}
			scanned++
			cont, cbErr := effectiveFn(BorrowedDocumentRecord{ID: id, Document: doc})
			if cbErr != nil {
				return false, cbErr
			}
			if !cont {
				if rlsCtx != nil && rlsCtx.truncated {
					return true, nil
				}
				return false, nil
			}
		}
	}
	if rlsCtx != nil && rlsCtx.truncated {
		return true, nil
	}
	return false, nil
}

func (c *Collection) scanNativeOmitPKRetainedDocumentsRange(
	ctx context.Context,
	maxDocuments int,
	fn func(BorrowedDocumentRecord) (bool, error),
	allowRequiresRLS bool,
	rlsCtx *scanRLSContext,
) (truncated bool, resultErr error) {
	if c.nativeJSON == nil || c.nativeJSON.db == nil {
		return false, backenddb.ErrClosed
	}
	read, err := c.nativeJSON.captureWithPrivateLeaseAndRLS(c.name, c.privateStagingLease, allowRequiresRLS)
	if err != nil {
		return false, err
	}
	defer func() { resultErr = errors.Join(resultErr, read.Close()) }()
	if !columnStoreMetaUsesImplicitRetainedLocator(read.meta) {
		return false, ErrPrimaryKeyIndexOmitted
	}
	if rlsCtx == nil && !allowRequiresRLS && c.privateStagingLease == nil && (read.meta.RequiresRLS || c.RLSEnabled()) {
		return false, ErrRLSMissingPrincipal
	}
	effectiveMax, effectiveFn, err := c.wrapOmitPKScanWithRLS(read.meta, maxDocuments, rlsCtx, fn)
	if err != nil {
		return false, err
	}
	cfg := *read.meta.Options.ColumnStore

	// Collect in-memory unmaterialized typed deltas in oldest->newest order.
	var memDeltas []*nativeTypedDelta
	if primary, ok := read.collection.domains.Get("primary"); ok && primary != nil {
		for d := primary.typed; d != nil; d = d.previous {
			if len(d.rows) > 0 {
				memDeltas = append(memDeltas, d)
			}
		}
		for l, r := 0, len(memDeltas)-1; l < r; l, r = l+1, r-1 {
			memDeltas[l], memDeltas[r] = memDeltas[r], memDeltas[l]
		}
	}

	var gens []omitPKRetainedGenerationSpec
	if manifest, ok := read.collection.domains.Get("column/manifest"); ok && manifest != nil && manifest.baseRoot != 0 {
		records, err := loadColumnManifestRecordsFromRoot(read.capture.Snapshot(), manifest.baseRoot)
		if err != nil {
			return false, err
		}
		gens, err = collectOmitPKRetainedGenerations(records)
		if err != nil {
			return false, err
		}
	}

	scanned := 0
	emitMemDeltas := func() (done bool, trunc bool, err error) {
		var arena []byte
		for _, d := range memDeltas {
			n := len(d.rows)
			for idx := 0; idx < n; idx++ {
				if idx&63 == 0 {
					if err := ctx.Err(); err != nil {
						return true, false, err
					}
				}
				if scanned >= effectiveMax {
					return true, true, nil
				}
				var retained []byte
				if idx < len(d.retained) {
					retained = d.retained[idx]
				}
				var doc []byte
				arena, doc, err = reconstructColumnJSONDocumentProjectedInto(arena[:0], cfg, retained, d.rows[idx].Values, nil, nil)
				if err != nil {
					return true, false, err
				}
				scanned++
				cont, cbErr := effectiveFn(BorrowedDocumentRecord{ID: d.rows[idx].ID, Document: doc})
				if cbErr != nil {
					return true, false, cbErr
				}
				if !cont {
					return true, rlsCtx != nil && rlsCtx.truncated, nil
				}
			}
		}
		return false, false, nil
	}

	emitPersisted := func() (done bool, trunc bool, err error) {
		if len(gens) == 0 {
			return false, false, nil
		}
		if cfg.AssetManager == nil || cfg.AssetManager.Namespace == "" {
			return true, false, errors.New("collections: omit_primary_key_index retained scan requires column asset manager metadata")
		}
		typedFields := columnStoreTypedColumnPartFields(cfg)
		typedDictModes := typedColumnValuesByCodeDictionaryModes(typedFields)
		rowAssetCols := columnStoreRowAssetColumns(cfg)
		routes, err := buildOmitPKColumnRoutes(cfg, typedFields, rowAssetCols)
		if err != nil {
			return true, false, err
		}
		readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.nativeJSON.db.ColumnAssetRootDir(), cfg.AssetManager.Namespace, ColumnAssetReadIntegrityVerify)
		if err != nil {
			return true, false, err
		}
		readCache.setCipherBound(resolveHandleColumnAssetCipher(c.nativeJSON.db))
		readCache.operationLocal = true
		defer func() { _ = readCache.close() }()

		blockReader, err := newNativeSemanticStreamRetainedBlockReader(read, defaultOmitPKRetainedBlockCacheBlocks)
		if err != nil {
			return true, false, err
		}
		defer blockReader.close()

		var decoded omitPKRetainedPartDecoded
		defer decoded.reset()
		var rawScratch []byte
		var arena []byte
		var fallbackID [8]byte
		valuesBuf := make([]columnDeclaredValue, len(cfg.Columns))

		for _, spec := range gens {
			rawScratch, err = decodeOmitPKRetainedGeneration(ctx, read.meta.Name, cfg, typedFields, typedDictModes, rowAssetCols, spec, &readCache, rawScratch, &decoded)
			if err != nil {
				return true, false, err
			}
			n := decoded.partBuf.rows
			for partRow := 0; partRow < n; partRow++ {
				if partRow&63 == 0 {
					if err := ctx.Err(); err != nil {
						return true, false, err
					}
				}
				if scanned >= effectiveMax {
					return true, true, nil
				}
				var id, doc []byte
				arena, id, doc, err = reconstructOmitPKRowInto(arena, cfg, routes, &decoded, partRow, blockReader, valuesBuf, &fallbackID)
				if err != nil {
					return true, false, err
				}
				scanned++
				cont, cbErr := effectiveFn(BorrowedDocumentRecord{ID: id, Document: doc})
				if cbErr != nil {
					return true, false, cbErr
				}
				if !cont {
					return true, rlsCtx != nil && rlsCtx.truncated, nil
				}
			}
		}
		return false, false, nil
	}

	if done, trunc, err := emitPersisted(); done || err != nil {
		return trunc, err
	}
	_, trunc, err := emitMemDeltas()
	if err == nil && !trunc && rlsCtx != nil && rlsCtx.truncated {
		trunc = true
	}
	return trunc, err
}

// scanOmitPKRetainedDocumentsParallel executes parallel locator-based lossless
// document reconstruction across active generations (and row chunks within
// large generations) for omit_primary_key_index = true,
// retained_payload = 'non-column' collections.
func (c *Collection) wrapParallelWorkerWithRLS(
	ctx context.Context,
	opts ParallelRowScanOptions,
	p Principal,
	policy RLSPolicy,
	format DocumentFormat,
	origWorkerFn func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error,
) func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error {
	return func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error {
		var mat *StoredDocumentJSONMaterializer
		if format == DocumentFormatTemplateV1 {
			var matErr error
			mat, matErr = c.NewStoredDocumentJSONMaterializer()
			if matErr != nil {
				return matErr
			}
			defer func() { _ = mat.Close() }()
		}
		var jsonScratch []byte
		var scratchCharged int64
		defer func() {
			jsonScratch = nil
			if scratchCharged > 0 && opts.AdmitRLSMaterializeBytes != nil {
				_ = opts.AdmitRLSMaterializeBytes(-scratchCharged)
				scratchCharged = 0
			}
		}()
		filteredNext := func() (BorrowedDocumentRecord, bool, error) {
			for {
				rec, ok, err := next()
				if err != nil || !ok {
					return rec, ok, err
				}
				if opts.BeforeRLSCheck != nil {
					if err := opts.BeforeRLSCheck(); err != nil {
						return BorrowedDocumentRecord{}, false, err
					}
				}
				var maxMatBytes int64
				if opts.MaxRLSMaterializeBytes != nil {
					maxMatBytes, err = opts.MaxRLSMaterializeBytes()
					if err != nil {
						return BorrowedDocumentRecord{}, false, err
					}
				}
				if opts.AdmitRLSMaterializeBytes != nil && mat != nil && len(rec.Document) > 0 &&
					(format == DocumentFormatTemplateV1 || hasTemplateV1Magic(rec.Document, templateV1StoredMagic) || hasTemplateV1Magic(rec.Document, templateV1InputMagic)) {
					exactLen, lenErr := mat.MaterializedJSONLen(rec.Document, maxMatBytes)
					if lenErr != nil {
						return BorrowedDocumentRecord{}, false, lenErr
					}
					if exactLen > scratchCharged {
						needDelta := exactLen - scratchCharged
						if admitErr := opts.AdmitRLSMaterializeBytes(needDelta); admitErr != nil {
							return BorrowedDocumentRecord{}, false, admitErr
						}
						scratchCharged += needDelta
						jsonScratch = make([]byte, 0, int(exactLen))
					}
					if maxMatBytes > 0 && scratchCharged > maxMatBytes {
						maxMatBytes = scratchCharged
					}
				}
				allowed, rlsCheckErr := c.checkRLSReadWithMaterializerBounded(ctx, p, policy, format, rec.Document, mat, &jsonScratch, maxMatBytes)
				if rlsCheckErr != nil {
					return BorrowedDocumentRecord{}, false, rlsCheckErr
				}
				if allowed {
					return rec, true, nil
				}
			}
		}
		return origWorkerFn(workerID, filteredNext)
	}
}

func (c *Collection) scanOmitPKRetainedDocumentsParallel(
	ctx context.Context,
	opts ParallelRowScanOptions,
	workerFn func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error,
) error {
	if len(opts.StartID) > 0 || len(opts.EndID) > 0 {
		return ErrPrimaryKeyIndexOmitted
	}
	if c.nativeJSON != nil {
		return c.scanOmitPKRetainedDocumentsParallelSingleWorker(ctx, opts, workerFn)
	}
	if c.db == nil {
		return errCollectionDBNil
	}
	if err := c.flushBufferedWrites(); err != nil {
		return err
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()
	catalog, err := c.catalogForSnapshotWithAccess(snap, false, true, true)
	if err != nil {
		return err
	}
	if catalog == nil {
		return errCollectionNotFound
	}
	if !columnStoreMetaUsesImplicitRetainedLocator(catalog.meta) {
		return ErrPrimaryKeyIndexOmitted
	}
	// Resolve RLS against the exact captured snapshot metadata before spawning
	// any workers so metadata swaps cannot bypass authorization.
	if c.privateStagingLease == nil {
		p, policy, bypass, rlsErr := c.resolveRLSPrincipalForMeta(ctx, catalog.meta)
		if rlsErr != nil {
			return rlsErr
		}
		if !bypass && policy.Enabled {
			workerFn = c.wrapParallelWorkerWithRLS(ctx, opts, p, policy, normalizedDocumentFormat(catalog.meta.Options.DocumentFormat), workerFn)
		}
	}
	cfg := *catalog.meta.Options.ColumnStore
	manifestRoot := catalog.rootID(collectionColumnManifestRootName(catalog.meta.Name))
	if manifestRoot == 0 {
		return workerFn(0, func() (BorrowedDocumentRecord, bool, error) {
			return BorrowedDocumentRecord{}, false, nil
		})
	}
	records, err := loadColumnManifestRecordsFromRoot(snap, manifestRoot)
	if err != nil {
		return err
	}
	gens, err := collectOmitPKRetainedGenerations(records)
	if err != nil {
		return err
	}
	if len(gens) == 0 {
		return workerFn(0, func() (BorrowedDocumentRecord, bool, error) {
			return BorrowedDocumentRecord{}, false, nil
		})
	}
	if cfg.AssetManager == nil || cfg.AssetManager.Namespace == "" {
		return errors.New("collections: omit_primary_key_index retained scan requires column asset manager metadata")
	}

	workers := opts.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	if workers < 1 {
		workers = 1
	}
	maxWorkers := runtime.GOMAXPROCS(0) * 2
	if maxWorkers < 4 {
		maxWorkers = 4
	}
	if workers > maxWorkers {
		workers = maxWorkers
	}

	// Build row-chunk tasks so both multi-part L0 tables and single-part
	// GlobalSortMerge L1 tables parallelize cleanly across workers.
	totalRows := 0
	for _, g := range gens {
		totalRows += g.rows
	}
	if workers > totalRows && totalRows > 0 {
		workers = totalRows
	}
	if workers == 1 {
		return c.scanOmitPKRetainedDocumentsParallelOnSnapshot(ctx, snap, catalog, cfg, gens, 1, workerFn)
	}
	return c.scanOmitPKRetainedDocumentsParallelOnSnapshot(ctx, snap, catalog, cfg, gens, workers, workerFn)
}

func (c *Collection) scanOmitPKRetainedDocumentsParallelSingleWorker(
	ctx context.Context,
	opts ParallelRowScanOptions,
	workerFn func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error,
) error {
	// Native COW mode uses a single worker via streaming channel/callback so
	// read cut ownership stays pinned on one goroutine. Authorization is
	// resolved inside scanOmitPKRetainedDocumentsRangeWithFlushState against
	// the exact captured native metadata. Distinguish internal worker-stopped
	// cancellation from caller ctx cancellation so context errors are never
	// masked as clean EOF.
	type item struct {
		rec BorrowedDocumentRecord
		err error
	}
	ch := make(chan item, 64)
	stopProducer := make(chan struct{})
	var stopOnce sync.Once
	signalStop := func() { stopOnce.Do(func() { close(stopProducer) }) }
	var producerErr error
	producerDone := make(chan struct{})
	rlsCtx := &scanRLSContext{
		ctx:            ctx,
		maxDocuments:   math.MaxInt,
		beforeRLSCheck: opts.BeforeRLSCheck,
	}
	go func() {
		defer close(producerDone)
		defer close(ch)
		_, producerErr = c.scanOmitPKRetainedDocumentsRangeWithFlushState(ctx, PrimaryKeyRangeScanOptions{}, math.MaxInt, func(rec BorrowedDocumentRecord) (bool, error) {
			cloned := BorrowedDocumentRecord{
				ID:       bytes.Clone(rec.ID),
				Document: bytes.Clone(rec.Document),
			}
			select {
			case ch <- item{rec: cloned}:
				return true, nil
			case <-stopProducer:
				return false, nil
			case <-ctx.Done():
				return false, ctx.Err()
			}
		}, true, rlsCtx, false, false)
	}()
	next := func() (BorrowedDocumentRecord, bool, error) {
		it, ok := <-ch
		if !ok {
			<-producerDone
			if producerErr != nil {
				return BorrowedDocumentRecord{}, false, producerErr
			}
			if cErr := ctx.Err(); cErr != nil {
				return BorrowedDocumentRecord{}, false, cErr
			}
			return BorrowedDocumentRecord{}, false, nil
		}
		if it.err != nil {
			return BorrowedDocumentRecord{}, false, it.err
		}
		return it.rec, true, nil
	}
	workerErr := workerFn(0, next)
	signalStop()
	for range ch {
	}
	<-producerDone
	if workerErr != nil {
		return workerErr
	}
	if producerErr != nil {
		return producerErr
	}
	return ctx.Err()
}

func (c *Collection) scanOmitPKRetainedDocumentsParallelOnSnapshot(
	ctx context.Context,
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	cfg ColumnStoreConfig,
	gens []omitPKRetainedGenerationSpec,
	workers int,
	workerFn func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error,
) error {
	typedFields := columnStoreTypedColumnPartFields(cfg)
	typedDictModes := typedColumnValuesByCodeDictionaryModes(typedFields)
	rowAssetCols := columnStoreRowAssetColumns(cfg)
	routes, err := buildOmitPKColumnRoutes(cfg, typedFields, rowAssetCols)
	if err != nil {
		return err
	}
	cipher, cipherBound := resolveHandleColumnAssetCipher(c.db)

	// Partition generations across workers. When there are fewer generations than
	// workers (for example a single GlobalSortMerge compacted L1 part), decode
	// each generation once and shard its physical row range across workers so
	// semantic-stream decompression and JSON reconstruction run in parallel.
	type genShard struct {
		genIdx   int
		startRow int
		endRow   int
	}
	if len(gens) == 1 && workers > 1 && gens[0].rows >= 512 {
		readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), cfg.AssetManager.Namespace, ColumnAssetReadIntegrityVerify)
		if err != nil {
			return err
		}
		readCache.setCipherBound(cipher, cipherBound)
		readCache.operationLocal = c.nativeOperationLocalReads
		defer func() { _ = readCache.close() }()

		var shared omitPKRetainedPartDecoded
		defer shared.reset()
		if _, err := decodeOmitPKRetainedGeneration(ctx, catalog.meta.Name, cfg, typedFields, typedDictModes, rowAssetCols, gens[0], &readCache, nil, &shared); err != nil {
			return err
		}
		rows := shared.partBuf.rows
		if workers > rows {
			workers = rows
		}
		workerCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		errCh := make(chan error, workers)
		var wg sync.WaitGroup
		chunk := (rows + workers - 1) / workers
		for w := 0; w < workers; w++ {
			startRow := w * chunk
			endRow := min(startRow+chunk, rows)
			if startRow >= endRow {
				continue
			}
			wg.Add(1)
			go func(workerID, lo, hi int) {
				defer wg.Done()
				blockReader := newSemanticStreamRetainedBlockReaderWithBudget(snap, catalog, defaultOmitPKRetainedBlockCacheBlocks, omitPKRetainedBlockCacheBudgetBytes(workers))
				defer blockReader.close()
				var arena []byte
				var fallbackID [8]byte
				valuesBuf := make([]columnDeclaredValue, len(cfg.Columns))
				cur := lo
				next := func() (BorrowedDocumentRecord, bool, error) {
					if cur >= hi {
						return BorrowedDocumentRecord{}, false, nil
					}
					if (cur-lo)&63 == 0 {
						if err := workerCtx.Err(); err != nil {
							return BorrowedDocumentRecord{}, false, err
						}
					}
					var id, doc []byte
					var recErr error
					arena, id, doc, recErr = reconstructOmitPKRowInto(arena, cfg, routes, &shared, cur, blockReader, valuesBuf, &fallbackID)
					if recErr != nil {
						return BorrowedDocumentRecord{}, false, recErr
					}
					cur++
					return BorrowedDocumentRecord{ID: id, Document: doc}, true, nil
				}
				if wErr := workerFn(workerID, next); wErr != nil {
					errCh <- wErr
					cancel()
				}
			}(w, startRow, endRow)
		}
		wg.Wait()
		close(errCh)
		var firstCancelErr error
		for wErr := range errCh {
			if wErr == nil {
				continue
			}
			if !errors.Is(wErr, context.Canceled) {
				return wErr
			}
			if firstCancelErr == nil {
				firstCancelErr = wErr
			}
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return firstCancelErr
	}

	if workers > len(gens) {
		workers = len(gens)
	}
	shards := make([][]genShard, workers)
	for i := range gens {
		w := i % workers
		shards[w] = append(shards[w], genShard{genIdx: i})
	}

	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		workerShards := shards[w]
		if len(workerShards) == 0 {
			continue
		}
		wg.Add(1)
		go func(workerID int, myShards []genShard) {
			defer wg.Done()
			readCache, rcErr := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), cfg.AssetManager.Namespace, ColumnAssetReadIntegrityVerify)
			if rcErr != nil {
				errCh <- rcErr
				cancel()
				return
			}
			readCache.setCipherBound(cipher, cipherBound)
			readCache.operationLocal = c.nativeOperationLocalReads
			defer func() { _ = readCache.close() }()

			blockReader := newSemanticStreamRetainedBlockReaderWithBudget(snap, catalog, defaultOmitPKRetainedBlockCacheBlocks, omitPKRetainedBlockCacheBudgetBytes(workers))
			defer blockReader.close()

			var decoded omitPKRetainedPartDecoded
			defer decoded.reset()
			var rawScratch []byte
			var arena []byte
			var fallbackID [8]byte
			valuesBuf := make([]columnDeclaredValue, len(cfg.Columns))

			shardIdx := 0
			rowIdx := 0
			loaded := false
			next := func() (BorrowedDocumentRecord, bool, error) {
				for {
					if !loaded {
						if shardIdx >= len(myShards) {
							return BorrowedDocumentRecord{}, false, nil
						}
						if err := workerCtx.Err(); err != nil {
							return BorrowedDocumentRecord{}, false, err
						}
						spec := gens[myShards[shardIdx].genIdx]
						var dErr error
						rawScratch, dErr = decodeOmitPKRetainedGeneration(workerCtx, catalog.meta.Name, cfg, typedFields, typedDictModes, rowAssetCols, spec, &readCache, rawScratch, &decoded)
						if dErr != nil {
							return BorrowedDocumentRecord{}, false, dErr
						}
						rowIdx = 0
						loaded = true
					}
					if rowIdx >= decoded.partBuf.rows {
						shardIdx++
						loaded = false
						continue
					}
					if rowIdx&63 == 0 {
						if err := workerCtx.Err(); err != nil {
							return BorrowedDocumentRecord{}, false, err
						}
					}
					var id, doc []byte
					var recErr error
					arena, id, doc, recErr = reconstructOmitPKRowInto(arena, cfg, routes, &decoded, rowIdx, blockReader, valuesBuf, &fallbackID)
					if recErr != nil {
						return BorrowedDocumentRecord{}, false, recErr
					}
					rowIdx++
					return BorrowedDocumentRecord{ID: id, Document: doc}, true, nil
				}
			}
			if wErr := workerFn(workerID, next); wErr != nil {
				errCh <- wErr
				cancel()
			}
		}(w, workerShards)
	}
	wg.Wait()
	close(errCh)
	var firstCancelErr error
	for wErr := range errCh {
		if wErr == nil {
			continue
		}
		if !errors.Is(wErr, context.Canceled) {
			return wErr
		}
		if firstCancelErr == nil {
			firstCancelErr = wErr
		}
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return firstCancelErr
}
