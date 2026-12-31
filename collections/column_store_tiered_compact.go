package collections

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commandwalbarrier"
	"treedb.dev/internal/node"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/typedcolumn"
)

const (
	// DefaultL0CompactThresholdParts is the default number of uncompacted L0
	// typed-column generations that triggers an asynchronous L0->L1 compaction cycle.
	DefaultL0CompactThresholdParts = 4
	// DefaultBackgroundColumnCompactionPollInterval is the default poll interval
	// for the background L0->L1 compaction worker when idle.
	DefaultBackgroundColumnCompactionPollInterval = 250 * time.Millisecond
	// DefaultIdleQuiesceDelay is the default quiet duration after the last
	// write before background compaction ramps up to IdleWindowWorkers and runs
	// idle tail merges.
	DefaultIdleQuiesceDelay = 2 * time.Second
	// DefaultAutoConsolidateRollupMinParts is the default minimum number of
	// uncovered per-part aggregate metadata assets that triggers automatic TCMR
	// rollup consolidation during active writes.
	DefaultAutoConsolidateRollupMinParts = 8

	autoAggregateMetadataGroupPrefix = "auto_count_by_"
)

// appendTypedColumnAutoAggregateMetadata idempotently appends deterministic
// auto_aggregate_metadata summaries (dictionary-column grouped counts) onto
// cfg.AggregateMetadata without colliding with user-declared names. Unfiltered
// global COUNT/SUM/MIN/MAX aggregates are served directly from persisted
// typed_column_part ColumnStats (HasMinMax + Sum + ValueCount).
func appendTypedColumnAutoAggregateMetadata(cfg *ColumnStoreConfig) {
	if cfg == nil {
		return
	}
	existing := make(map[string]struct{}, len(cfg.AggregateMetadata))
	for _, agg := range cfg.AggregateMetadata {
		existing[agg.Name] = struct{}{}
	}
	for _, col := range cfg.Columns {
		if col.ValueType != ColumnStoreValueString || !col.Dictionary {
			continue
		}
		groupName := autoAggregateMetadataGroupPrefix + col.Name
		if _, ok := existing[groupName]; ok {
			continue
		}
		if err := ValidateIndexName(groupName); err != nil {
			continue
		}
		cfg.AggregateMetadata = append(cfg.AggregateMetadata, ColumnAggregateMetadata{
			Name:        groupName,
			GroupColumn: col.Name,
			Kind:        ColumnAggregateCount,
		})
		existing[groupName] = struct{}{}
	}
}

// TypedColumnAutoAggregateMetadataSpecs returns the auto_aggregate_metadata
// definitions derived for a collection's typed-storage configuration.
func TypedColumnAutoAggregateMetadataSpecs(cfg ColumnStoreConfig) []ColumnAggregateMetadata {
	cloned := cfg.copy()
	cloned.AggregateMetadata = nil
	appendTypedColumnAutoAggregateMetadata(&cloned)
	return cloned.AggregateMetadata
}

// CompactedPartMetadataSummary describes the on-disk codec, zone-map stats,
// and persisted aggregate metadata for one active typed-column generation.
type CompactedPartMetadataSummary struct {
	Generation             uint64
	Rows                   int
	FileID                 uint32
	TypedPartBytes         int64
	ColumnCodecs           map[string]typedcolumn.Compression
	HasColumnStats         bool
	HasFullMinMax          bool
	HasPolicyStamp         bool
	PolicyProfileCode      uint8
	PolicyTierCode         uint8
	AggregateMetadataNames []string
}

// InspectTypedColumnPartMetadata inspects all active typed-column generations
// on disk and reports each part's per-column compression codec, HasMinMax zone
// map coverage, and persisted aggregate metadata summaries.
func (c *Collection) InspectTypedColumnPartMetadata(ctx context.Context) ([]CompactedPartMetadataSummary, error) {
	if c == nil {
		return nil, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.nativeJSON != nil {
		return c.inspectNativeTypedColumnPartMetadata(ctx)
	}
	if c.db == nil {
		return nil, errCollectionDBNil
	}
	if _, err := c.FlushColumnarBuffer(); err != nil {
		return nil, err
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return nil, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()
	catalog, err := loadCollectionCatalog(snap, c.currentMeta().Name)
	if err != nil {
		return nil, err
	}
	if catalog == nil {
		return nil, errCollectionNotFound
	}
	if catalog.meta.Options.ColumnStore == nil || !catalog.meta.Options.ColumnStore.Enabled {
		return nil, errors.New("collections: column store compaction requires enabled column_store")
	}
	cfg := catalog.meta.Options.ColumnStore.copy()
	if cfg.ActiveManifest != nil && cfg.ActiveManifest.Format == columnSourceDirectoryFormatV2 {
		rootName := collectionColumnManifestRootName(catalog.meta.Name)
		if cfg.ManifestRoot != nil && cfg.ManifestRoot.Name != "" {
			rootName = cfg.ManifestRoot.Name
		}
		baseRoot := catalog.rootID(rootName)
		if baseRoot == 0 {
			return nil, fmt.Errorf("collections: typed-column metadata inspection missing manifest root %q", rootName)
		}
		records, _, err := loadTypedColumnPartMetadataRecordsV2(ctx, snap, baseRoot, catalog.meta.Name, cfg, nil, nil)
		if err != nil {
			return nil, err
		}
		return inspectTypedColumnPartMetadataFromRecords(ctx, c.db, cfg, records, c.nativeOperationLocalReads)
	}
	state, err := c.loadColumnStoreCompactionStateFromSnapshot(ctx, snap, catalog, nil)
	if err != nil {
		return nil, err
	}
	return inspectTypedColumnPartMetadataFromRecords(ctx, c.db, state.cfg, state.records, c.nativeOperationLocalReads)
}

func (c *Collection) inspectNativeTypedColumnPartMetadata(ctx context.Context) ([]CompactedPartMetadataSummary, error) {
	if c.manager.isClosing() {
		return nil, backenddb.ErrClosed
	}
	read, err := c.nativeJSON.Capture(c.name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = read.Close() }()
	if read.database == nil || !nativeTypedMeta(read.meta) || read.collection == nil {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	if read.meta.Options.ColumnStore == nil || !read.meta.Options.ColumnStore.Enabled {
		return nil, errors.New("collections: column store compaction requires enabled column_store")
	}
	cfg := read.meta.Options.ColumnStore.copy()
	if cfg.ActiveManifest == nil {
		return nil, errors.New("collections: typed-column metadata inspection requires active column manifest")
	}
	if cfg.RecoveryAuthoritativeManifest == nil {
		return nil, errors.New("collections: typed-column metadata inspection requires recovery-authoritative column manifest")
	}
	if !columnManifestIdentityValueEqual(*cfg.ActiveManifest, *cfg.RecoveryAuthoritativeManifest) {
		return nil, errors.New("collections: typed-column metadata inspection requires active recovery-authoritative manifest")
	}
	if cfg.RecoveryAuthoritativeAppliedCommandLSN == 0 {
		return nil, errors.New("collections: typed-column metadata inspection requires recovery-authoritative AppliedCommandLSN")
	}
	if cfg.AssetManager == nil {
		return nil, errors.New("collections: column store compaction requires column asset manager metadata")
	}
	manifest, ok := read.collection.domains.Get("column/manifest")
	if !ok || manifest.baseRoot == 0 {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	snap := read.capture.Snapshot()
	if err := validateColumnManifestIdentityAtRoot(snap, manifest.baseRoot, *cfg.ActiveManifest); err != nil {
		return nil, err
	}

	lease, err := read.capture.NativeAllocator().AdmitNativeBytes(0)
	if err != nil {
		return nil, fmt.Errorf("native typed-column metadata manifest reserve: %w", err)
	}
	defer lease.Close()

	var (
		records      []columnManifestRecord
		maxPartBytes uint64
		totalCharge  uint64
	)
	if cfg.ActiveManifest.Format == columnSourceDirectoryFormatV2 {
		admitV2Bytes := func(n uint64) error {
			if addErr := nativeTypedCheckedAdd(&totalCharge, n); addErr != nil {
				return addErr
			}
			if resizeErr := lease.Resize(totalCharge); resizeErr != nil {
				return fmt.Errorf("native typed-column metadata V2 manifest reserve %d bytes: %w", totalCharge, resizeErr)
			}
			return nil
		}
		releaseV2Bytes := func(n uint64) {
			if n >= totalCharge {
				totalCharge = 0
			} else {
				totalCharge -= n
			}
			_ = lease.Resize(totalCharge)
		}
		records, maxPartBytes, err = loadTypedColumnPartMetadataRecordsV2(ctx, snap, manifest.baseRoot, read.meta.Name, cfg, admitV2Bytes, releaseV2Bytes)
		if err != nil {
			return nil, err
		}
	} else {
		manifestCharge, capErr := nativeTypedReadManifestCapacity(snap, manifest.baseRoot, nil)
		if capErr != nil {
			return nil, capErr
		}
		if err := lease.Resize(manifestCharge); err != nil {
			return nil, fmt.Errorf("native typed-column metadata manifest reserve %d bytes: %w", manifestCharge, err)
		}
		totalCharge = manifestCharge

		records, err = loadColumnManifestRecordsFromRoot(snap, manifest.baseRoot)
		if err != nil {
			return nil, err
		}
		decoded, decErr := decodeColumnManifestSnapshotForScan(records)
		if decErr != nil {
			return nil, decErr
		}
		if err := validateColumnManifestSnapshot(decoded, records, cfg, *cfg.ActiveManifest, read.meta.Name, "typed-column metadata inspection"); err != nil {
			return nil, err
		}

		// Preflight peak single-part workspace (raw + decrypted + manifest + stats)
		// before opening or reading any typed-column part image.
		for _, rec := range records {
			if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
				continue
			}
			part, decErr := decodeColumnManifestPartRecord(rec.value)
			if decErr != nil {
				return nil, decErr
			}
			if part.PartRole == ColumnManifestPartRoleTombstone {
				continue
			}
			if part.AssetRef.Kind == ColumnAssetKindTCS1TypedColumnPart && part.AssetRef.PartID == typedColumnPartAssetPartID {
				if part.AssetRef.Length < 0 {
					return nil, backenddb.ErrNativeSemanticUnsupported
				}
				if uint64(part.AssetRef.Length) > maxPartBytes {
					maxPartBytes = uint64(part.AssetRef.Length)
				}
			}
		}
	}
	if maxPartBytes > 0 {
		partScratch, mulErr := nativeTypedCheckedMul(maxPartBytes, 16)
		if mulErr != nil {
			return nil, mulErr
		}
		if addErr := nativeTypedCheckedAdd(&totalCharge, partScratch); addErr != nil {
			return nil, addErr
		}
		if err := lease.Resize(totalCharge); err != nil {
			return nil, fmt.Errorf("native typed-column metadata part reserve %d bytes: %w", totalCharge, err)
		}
	}
	indexWorkspace, wsErr := typedColumnPartMetadataIndexWorkspaceBytes(records, cfg)
	if wsErr != nil {
		return nil, wsErr
	}
	if indexWorkspace > 0 {
		if addErr := nativeTypedCheckedAdd(&totalCharge, indexWorkspace); addErr != nil {
			return nil, addErr
		}
		if err := lease.Resize(totalCharge); err != nil {
			return nil, fmt.Errorf("native typed-column metadata index reserve %d bytes: %w", totalCharge, err)
		}
	}
	chargeSummary := func(summaryBytes uint64) error {
		if addErr := nativeTypedCheckedAdd(&totalCharge, summaryBytes); addErr != nil {
			return addErr
		}
		if err := lease.Resize(totalCharge); err != nil {
			return fmt.Errorf("native typed-column metadata summary reserve %d bytes: %w", totalCharge, err)
		}
		return nil
	}
	return inspectTypedColumnPartMetadataFromRecordsWithCharge(ctx, read.database, cfg, records, true, chargeSummary)
}

func loadTypedColumnPartMetadataRecordsV2(
	ctx context.Context,
	snap *backenddb.Snapshot,
	root uint64,
	collectionName string,
	cfg ColumnStoreConfig,
	admitBytes func(uint64) error,
	releaseBytes func(uint64),
) ([]columnManifestRecord, uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if snap == nil || root == 0 || !cfg.Enabled || cfg.AssetManager == nil ||
		cfg.ActiveManifest == nil || cfg.RecoveryAuthoritativeManifest == nil ||
		cfg.ActiveManifest.Format != columnSourceDirectoryFormatV2 ||
		cfg.ActiveManifest.Version != 2 ||
		!columnManifestIdentityValueEqual(*cfg.ActiveManifest, *cfg.RecoveryAuthoritativeManifest) {
		return nil, 0, errors.New("collections: incomplete source directory V2 identity")
	}
	if err := validateColumnManifestIdentityAtRoot(snap, root, *cfg.ActiveManifest); err != nil {
		return nil, 0, err
	}
	entry, err := snap.GetEntryAtRoot(root, []byte(columnSourceDirectoryHeaderKeyV2))
	if err != nil {
		return nil, 0, err
	}
	if entry.Flags&(node.FlagPointer|node.FlagTombstone) != 0 {
		return nil, 0, errors.New("collections: source directory header is not inline")
	}
	header, err := decodeColumnSourceDirectoryHeaderV2(entry.Value)
	if err != nil {
		return nil, 0, err
	}
	schema, err := VectorPartitionSourceSchemaDigestV2(cfg)
	if err != nil {
		return nil, 0, err
	}
	if header.Generation != cfg.ActiveManifest.Generation ||
		header.CollectionDigest != sha256.Sum256([]byte(collectionName)) ||
		header.SchemaDigest != schema ||
		header.AppliedCommandLSN != cfg.RecoveryAuthoritativeAppliedCommandLSN ||
		binary.BigEndian.Uint64(header.Digest[:8]) != cfg.ActiveManifest.Checksum {
		return nil, 0, errors.New("collections: source directory V2 identity mismatch")
	}

	const hardRecords = 1 << 20
	const hardBytes = 64 << 20
	if header.Parts > uint64(hardRecords) {
		return nil, 0, ErrColumnAssetReachabilityManifestLimit
	}
	var (
		records      []columnManifestRecord
		capCharge    uint64
		live         columnManifestLivePartRowsForScan
		liveCharge   uint64
		liveParts    int
		maxPartBytes uint64
		refs         uint64
		rows         uint64
		seenRecords  = 1
		seenBytes    = int64(len(columnSourceDirectoryHeaderKeyV2) + len(entry.Value))
	)
	if seenBytes > hardBytes {
		return nil, 0, ErrColumnAssetReachabilityManifestLimit
	}
	if admitBytes != nil {
		if err := admitBytes(uint64(seenBytes)); err != nil {
			return nil, 0, err
		}
	}

	scanPrefix := func(prefix []byte, retain bool, visit func(key, value []byte) error) error {
		it, err := snap.IteratorAtRoot(root, prefix, prefixEnd(prefix))
		if err != nil {
			return err
		}
		defer it.Close()
		for it.Valid() {
			if err := ctx.Err(); err != nil {
				return err
			}
			key := it.UnsafeKey()
			value, _, flags := it.UnsafeEntry()
			if flags&(node.FlagPointer|node.FlagTombstone) != 0 || len(value) > 3000 {
				return errors.New("collections: source directory asset record is not bounded inline data")
			}
			if seenRecords >= hardRecords || int64(len(key))+int64(len(value)) > hardBytes-seenBytes {
				return ErrColumnAssetReachabilityManifestLimit
			}
			seenRecords++
			seenBytes += int64(len(key) + len(value))
			if err := visit(key, value); err != nil {
				return err
			}
			refs++
			if retain {
				if len(records) == cap(records) {
					newCap := cap(records) * 2
					if newCap == 0 {
						newCap = 16
					}
					if newCap > hardRecords {
						newCap = hardRecords
					}
					newCapBytes, mulErr := nativeTypedCheckedMul(uint64(newCap), uint64(unsafe.Sizeof(columnManifestRecord{})))
					if mulErr != nil {
						return mulErr
					}
					if admitBytes != nil {
						if err := admitBytes(newCapBytes); err != nil {
							return err
						}
					}
					grown := make([]columnManifestRecord, len(records), newCap)
					copy(grown, records)
					records = grown
					if releaseBytes != nil && capCharge > 0 {
						releaseBytes(capCharge)
					}
					capCharge = newCapBytes
				}
				if admitBytes != nil {
					kvBytes := uint64(len(key))
					if addErr := nativeTypedCheckedAdd(&kvBytes, uint64(len(value))); addErr != nil {
						return addErr
					}
					if err := admitBytes(kvBytes); err != nil {
						return err
					}
				}
				records = append(records, columnManifestRecord{
					key:   append([]byte(nil), key...),
					value: append([]byte(nil), value...),
				})
			}
			it.Next()
		}
		return it.Error()
	}
	if err := scanPrefix(columnManifestPartRecordPrefixBytes, true, func(key, value []byte) error {
		generation, partID, keyErr := columnManifestPartKeyFromRecordKeyForScan(key)
		if keyErr != nil {
			return keyErr
		}
		ref, count, _, _, _, reason, decErr := decodeColumnManifestPartFieldsForScan(value, cfg.AssetManager.Namespace)
		if decErr != nil {
			return decErr
		}
		if generation == 0 || generation > header.Generation {
			return errors.New("collections: source directory V2 part identity/bounds")
		}
		if err := validateColumnSourceDirectoryPartBoundsV2(ref, generation, partID, count); err != nil {
			return err
		}
		op, ok := columnPhysicalScanOperationFromBytes(reason)
		if !ok || op != ColumnPublishOperationInsert {
			return errors.New("collections: source directory V2 refuses mutation part")
		}
		if _, roleErr := decodeColumnManifestPartRoleForScan(value, ref, reason); roleErr != nil {
			return roleErr
		}
		if _, sortErr := decodeColumnManifestPartSortKeyForScan(value); sortErr != nil {
			return sortErr
		}
		switch ref.Kind {
		case ColumnAssetKindTCS1PartImage:
			rows += uint64(count)
		case ColumnAssetKindTCS1TypedColumnPart:
			if ref.PartID == typedColumnPartAssetPartID {
				if uint64(ref.Length) > maxPartBytes {
					maxPartBytes = uint64(ref.Length)
				}
			}
		default:
			return errors.New("collections: source directory V2 unsupported asset kind")
		}
		if admitBytes != nil {
			entryCharge := uint64(128) + uint64(unsafe.Sizeof([2]uint64{})) + uint64(unsafe.Sizeof(int(0)))
			if liveParts == 0 {
				if addErr := nativeTypedCheckedAdd(&entryCharge, 64); addErr != nil {
					return addErr
				}
			}
			if err := admitBytes(entryCharge); err != nil {
				return err
			}
			if addErr := nativeTypedCheckedAdd(&liveCharge, entryCharge); addErr != nil {
				return addErr
			}
		}
		liveParts++
		live.add(generation, partID, count)
		return nil
	}); err != nil {
		return nil, 0, err
	}
	if err := scanPrefix(columnManifestAggregateMetadataRecordPrefixBytes, true, func(key, value []byte) error {
		_, decErr := decodeColumnManifestAggregateMetadataRecordForScan(key, value, cfg.AssetManager.Namespace, header.Generation, &live, "")
		return decErr
	}); err != nil {
		return nil, 0, err
	}
	if err := scanPrefix(columnManifestDictionaryCodesRecordPrefixBytes, false, func(key, value []byte) error {
		_, decErr := decodeColumnManifestDictionaryCodesRecordForScan(key, value, cfg.AssetManager.Namespace, header.Generation, &live, "")
		return decErr
	}); err != nil {
		return nil, 0, err
	}
	if err := scanPrefix(columnManifestInt64ValuesRecordPrefixBytes, false, func(key, value []byte) error {
		_, decErr := decodeColumnManifestInt64ValuesRecordForScan(key, value, cfg.AssetManager.Namespace, header.Generation, &live, "")
		return decErr
	}); err != nil {
		return nil, 0, err
	}
	if releaseBytes != nil && liveCharge > 0 {
		releaseBytes(liveCharge)
	}
	live = columnManifestLivePartRowsForScan{}
	if refs != header.Parts || rows != header.Rows {
		return nil, 0, errors.New("collections: source directory V2 incomplete asset/row coverage")
	}
	return records, maxPartBytes, nil
}

func typedColumnPartMetadataIndexWorkspaceBytes(records []columnManifestRecord, cfg ColumnStoreConfig) (uint64, error) {
	// Conservative upper bound for the generation-index workspace allocated in
	// inspectTypedColumnPartMetadataFromRecordsWithCharge: 3 map headers
	// (genRows, typedPartRefByGen, aggNamesByGen), per-record map bucket +
	// entry + sorted gens slice overhead, aggregate name slices/strings
	// (including generations without row entries), and int64TypedCols.
	total := uint64(3 * 64)
	partEntryCharge := uint64(128) + uint64(unsafe.Sizeof(uint64(0))) + uint64(unsafe.Sizeof(ColumnAssetRef{})) + uint64(unsafe.Sizeof(uint64(0)))
	aggEntryFixed := uint64(128) + uint64(unsafe.Sizeof(uint64(0))) + uint64(unsafe.Sizeof([]string(nil))) + 2*uint64(unsafe.Sizeof(""))
	for _, rec := range records {
		switch {
		case bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes):
			if err := nativeTypedCheckedAdd(&total, partEntryCharge); err != nil {
				return 0, err
			}
		case bytes.HasPrefix(rec.key, columnManifestAggregateMetadataRecordPrefixBytes):
			entryBytes := aggEntryFixed
			if err := nativeTypedCheckedAdd(&entryBytes, uint64(len(rec.value))); err != nil {
				return 0, err
			}
			if err := nativeTypedCheckedAdd(&total, entryBytes); err != nil {
				return 0, err
			}
		}
	}
	int64ColsBytes, err := nativeTypedCheckedMul(uint64(len(cfg.Columns)), uint64(unsafe.Sizeof("")))
	if err != nil {
		return 0, err
	}
	if err := nativeTypedCheckedAdd(&total, int64ColsBytes); err != nil {
		return 0, err
	}
	return total, nil
}

func compactedPartMetadataSummaryPayloadRetainedBytes(summary CompactedPartMetadataSummary) (uint64, error) {
	var total uint64
	if summary.ColumnCodecs != nil {
		// Account for Go map header + per-entry map bucket/string overhead +
		// section column name and codec string backing bytes.
		if err := nativeTypedCheckedAdd(&total, 64); err != nil {
			return 0, err
		}
		for colName, codec := range summary.ColumnCodecs {
			entryBytes := uint64(64)
			if err := nativeTypedCheckedAdd(&entryBytes, uint64(len(colName))); err != nil {
				return 0, err
			}
			if err := nativeTypedCheckedAdd(&entryBytes, uint64(unsafe.Sizeof(codec))); err != nil {
				return 0, err
			}
			if err := nativeTypedCheckedAdd(&total, entryBytes); err != nil {
				return 0, err
			}
		}
	}
	for _, aggName := range summary.AggregateMetadataNames {
		entryBytes := uint64(unsafe.Sizeof(aggName))
		if err := nativeTypedCheckedAdd(&entryBytes, uint64(len(aggName))); err != nil {
			return 0, err
		}
		if err := nativeTypedCheckedAdd(&total, entryBytes); err != nil {
			return 0, err
		}
	}
	return total, nil
}

func compactedPartMetadataSummaryRetainedBytes(summary CompactedPartMetadataSummary) (uint64, error) {
	payload, err := compactedPartMetadataSummaryPayloadRetainedBytes(summary)
	if err != nil {
		return 0, err
	}
	total := uint64(unsafe.Sizeof(summary))
	if err := nativeTypedCheckedAdd(&total, payload); err != nil {
		return 0, err
	}
	return total, nil
}

func inspectTypedColumnPartMetadataFromRecords(
	ctx context.Context,
	handle *backenddb.DB,
	cfg ColumnStoreConfig,
	records []columnManifestRecord,
	operationLocal bool,
) ([]CompactedPartMetadataSummary, error) {
	return inspectTypedColumnPartMetadataFromRecordsWithCharge(ctx, handle, cfg, records, operationLocal, nil)
}

func inspectTypedColumnPartMetadataFromRecordsWithCharge(
	ctx context.Context,
	handle *backenddb.DB,
	cfg ColumnStoreConfig,
	records []columnManifestRecord,
	operationLocal bool,
	chargeSummary func(uint64) error,
) ([]CompactedPartMetadataSummary, error) {
	genRows := make(map[uint64]int)
	typedPartRefByGen := make(map[uint64]ColumnAssetRef)
	aggNamesByGen := make(map[uint64][]string)
	for _, rec := range records {
		switch {
		case bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes):
			part, err := decodeColumnManifestPartRecord(rec.value)
			if err != nil {
				return nil, err
			}
			if part.PartRole == ColumnManifestPartRoleTombstone {
				continue
			}
			if part.AssetRef.Kind == ColumnAssetKindTCS1PartImage {
				genRows[part.AssetRef.Generation] += part.Rows
			} else if part.AssetRef.Kind == ColumnAssetKindTCS1TypedColumnPart && part.AssetRef.PartID == typedColumnPartAssetPartID {
				typedPartRefByGen[part.AssetRef.Generation] = part.AssetRef
			}
		case bytes.HasPrefix(rec.key, columnManifestAggregateMetadataRecordPrefixBytes):
			part, err := decodeColumnManifestPartRecord(rec.value)
			if err != nil {
				return nil, err
			}
			if part.Reason != "" {
				aggNamesByGen[part.AssetRef.Generation] = append(aggNamesByGen[part.AssetRef.Generation], part.Reason)
			}
		}
	}

	gens := make([]uint64, 0, len(genRows))
	for gen := range genRows {
		gens = append(gens, gen)
	}
	sort.Slice(gens, func(i, j int) bool { return gens[i] < gens[j] })

	int64TypedCols := make([]string, 0)
	for _, col := range cfg.Columns {
		if col.ValueType == ColumnStoreValueInt64 && columnStoreColumnIsTypedColumnPart(col) {
			int64TypedCols = append(int64TypedCols, col.Name)
		}
	}

	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(handle.ColumnAssetRootDir(), cfg.AssetManager.Namespace, ColumnAssetReadIntegrityVerify)
	if err != nil {
		return nil, err
	}
	readCache.setCipherBound(resolveHandleColumnAssetCipher(handle))
	readCache.operationLocal = operationLocal
	defer func() { _ = readCache.close() }()

	if chargeSummary != nil && len(gens) > 0 {
		sliceBytes, mulErr := nativeTypedCheckedMul(uint64(len(gens)), uint64(unsafe.Sizeof(CompactedPartMetadataSummary{})))
		if mulErr != nil {
			return nil, mulErr
		}
		if err := chargeSummary(sliceBytes); err != nil {
			return nil, err
		}
	}
	summaries := make([]CompactedPartMetadataSummary, 0, len(gens))
	var rawScratch []byte
	var activeFileID uint32
	for _, gen := range gens {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		aggNames := aggNamesByGen[gen]
		sort.Strings(aggNames)
		summary := CompactedPartMetadataSummary{
			Generation:             gen,
			Rows:                   genRows[gen],
			ColumnCodecs:           make(map[string]typedcolumn.Compression),
			AggregateMetadataNames: aggNames,
		}
		if ref, ok := typedPartRefByGen[gen]; ok {
			summary.FileID = ref.FileID
			summary.TypedPartBytes = ref.Length
			if activeFileID != 0 && activeFileID != ref.FileID {
				if err := readCache.close(); err != nil {
					return nil, err
				}
				rawScratch = nil
				activeFileID = 0
			}
			raw, err := readCache.read(ref, rawScratch)
			if err != nil {
				return nil, err
			}
			activeFileID = ref.FileID
			rawScratch = raw

			logicalLen := len(raw)
			if logicalLen >= typedcolumn.ColumnPartImageManifestHeaderBytes {
				manifestBytes, err := typedcolumn.ColumnPartImageManifestLength(raw[:typedcolumn.ColumnPartImageManifestHeaderBytes])
				if err != nil {
					return nil, err
				}
				if manifestBytes <= logicalLen {
					image, err := typedcolumn.ParseColumnPartImageManifest(raw[:manifestBytes], logicalLen)
					if err != nil {
						return nil, err
					}
					summary.HasPolicyStamp = image.PolicyStamp.Present
					summary.PolicyProfileCode = image.PolicyStamp.ProfileCode
					summary.PolicyTierCode = image.PolicyStamp.TierCode
					for _, section := range image.Sections {
						if section.Kind == typedcolumn.ColumnPartImageSectionColumnData {
							summary.ColumnCodecs[section.Column] = section.Compression
						}
					}
				}
			}

			partStats, _, hasStats, err := typedColumnAdapterParseStatsOnly(raw)
			if err != nil {
				return nil, err
			}
			summary.HasColumnStats = hasStats
			if hasStats && len(int64TypedCols) > 0 {
				allMinMax := true
				for _, colName := range int64TypedCols {
					st, ok := partStats.Int64Column(colName)
					if !ok || (st.ValueCount > 0 && !st.HasMinMax) {
						allMinMax = false
						break
					}
				}
				summary.HasFullMinMax = allMinMax
			} else if hasStats {
				summary.HasFullMinMax = true
			}
		}
		if chargeSummary != nil {
			summaryBytes, sizeErr := compactedPartMetadataSummaryPayloadRetainedBytes(summary)
			if sizeErr != nil {
				return nil, sizeErr
			}
			if err := chargeSummary(summaryBytes); err != nil {
				return nil, err
			}
		}
		summaries = append(summaries, summary)
	}
	return summaries, nil
}

// TypedColumnL0BufferStats reports current and cumulative statistics for a
// collection's opt-in multi-batch L0 columnar write buffer.
type TypedColumnL0BufferStats struct {
	Enabled           bool
	WriteBufferRows   int
	WriteBufferBytes  int64
	BufferedRows      int
	BufferedBytes     int64
	TotalFlushes      uint64
	TotalRowsFlushed  uint64
	TotalBytesFlushed uint64
}

// TypedColumnL0BufferFlushStats reports the outcome of a single L0 columnar
// write buffer insert or flush operation.
type TypedColumnL0BufferFlushStats struct {
	Flushed       bool
	FlushedRows   int
	FlushedBytes  int64
	BufferedRows  int
	BufferedBytes int64
	InsertedIDs   [][]byte
}

type bufferedColumnarBatch struct {
	ids   [][]byte
	docs  [][]byte
	bytes int64
}

type typedColumnL0BufferState struct {
	db         *backenddb.DB
	name       string
	collection *Collection

	mu              sync.Mutex
	flushMu         sync.Mutex
	batches         []bufferedColumnarBatch
	bufferedRows    int
	bufferedBytes   int64
	pendingRows     atomic.Int64
	inFlightFlushes atomic.Int64

	totalFlushes      atomic.Uint64
	totalRowsFlushed  atomic.Uint64
	totalBytesFlushed atomic.Uint64

	hooksOnce         sync.Once
	unregisterBarrier func()
	unregisterClose   func()
	closed            atomic.Bool
}

type typedColumnL0BufferKey struct {
	db   *backenddb.DB
	name string
}

var (
	typedColumnL0Buffers                   sync.Map // map[typedColumnL0BufferKey]*typedColumnL0BufferState
	typedColumnBgWorkers                   sync.Map // map[typedColumnL0BufferKey]*BackgroundColumnCompactionController
	typedColumnTempDrainManagers           sync.Map // map[*CollectionManager]struct{}
	typedColumnL0BufferBeforeFlushHookMu   sync.RWMutex
	typedColumnL0BufferBeforeFlushTestHook func() error
)

func runTypedColumnL0BufferBeforeFlushHook() error {
	typedColumnL0BufferBeforeFlushHookMu.RLock()
	hook := typedColumnL0BufferBeforeFlushTestHook
	typedColumnL0BufferBeforeFlushHookMu.RUnlock()
	if hook == nil {
		return nil
	}
	return hook()
}

func setTypedColumnL0BufferBeforeFlushTestHook(hook func() error) func() {
	typedColumnL0BufferBeforeFlushHookMu.Lock()
	prev := typedColumnL0BufferBeforeFlushTestHook
	typedColumnL0BufferBeforeFlushTestHook = hook
	typedColumnL0BufferBeforeFlushHookMu.Unlock()
	return func() {
		typedColumnL0BufferBeforeFlushHookMu.Lock()
		typedColumnL0BufferBeforeFlushTestHook = prev
		typedColumnL0BufferBeforeFlushHookMu.Unlock()
	}
}

func typedColumnL0BufferKeyFor(c *Collection) (typedColumnL0BufferKey, bool) {
	if c == nil || c.db == nil {
		return typedColumnL0BufferKey{}, false
	}
	name := c.currentMeta().Name
	if name == "" {
		return typedColumnL0BufferKey{}, false
	}
	return typedColumnL0BufferKey{db: c.db, name: name}, true
}

func getTypedColumnL0BufferState(c *Collection, create bool) *typedColumnL0BufferState {
	key, ok := typedColumnL0BufferKeyFor(c)
	if !ok {
		return nil
	}
	if existing, loaded := typedColumnL0Buffers.Load(key); loaded {
		state := existing.(*typedColumnL0BufferState)
		// Always wait for hook initialization to finish before returning an
		// existing buffer so concurrent first inserts cannot return success
		// before checkpoint/close barriers are registered.
		state.ensureHooks()
		// Keep state.collection pointing at a live unrestricted handle if the
		// previously recorded handle belongs to a closing manager.
		if c != nil && !c.RLSEnabled() && (c.manager == nil || !c.manager.isClosing()) {
			state.mu.Lock()
			if state.collection == nil || (state.collection.manager != nil && state.collection.manager.isClosing()) {
				state.collection = c
			}
			state.mu.Unlock()
		}
		return state
	}
	if !create {
		return nil
	}
	created := &typedColumnL0BufferState{
		db:         key.db,
		name:       key.name,
		collection: c,
	}
	actual, _ := typedColumnL0Buffers.LoadOrStore(key, created)
	state := actual.(*typedColumnL0BufferState)
	state.ensureHooks()
	return state
}

func (s *typedColumnL0BufferState) ensureHooks() {
	if s == nil || s.collection == nil || s.collection.db == nil {
		return
	}
	s.hooksOnce.Do(func() {
		db := s.collection.db
		s.unregisterBarrier = db.RegisterCommandWALRawPublishBarrier(func() error {
			// Keep both queued and in-flight buffered flushes visible to
			// checkpoint barriers (including after a transient close-time
			// flush failure) so DB.Checkpoint() never seals before buffered
			// rows reach WAL and published roots.
			if s.pendingRows.Load() <= 0 && s.inFlightFlushes.Load() <= 0 {
				return nil
			}
			return &commandwalbarrier.PendingDrain{
				Drain: func() error {
					s.mu.Lock()
					col := s.collection
					s.mu.Unlock()
					if col == nil {
						return nil
					}
					_, err := col.FlushColumnarBuffer()
					return err
				},
			}
		})
		s.unregisterClose = db.RegisterCloseHookBefore(func() error {
			return s.closeAndFlush()
		})
	})
}

func (s *typedColumnL0BufferState) closeAndFlush() error {
	if s == nil {
		return nil
	}
	// Stop background compaction before taking flushMu so it cannot contend
	// with close-time flushing.
	retireBackgroundColumnCompactionForCollection(s.db, s.name)

	s.flushMu.Lock()
	s.mu.Lock()
	alreadyClosed := s.closed.Swap(true)
	hasPending := s.bufferedRows > 0
	col := s.collection
	s.mu.Unlock()
	if alreadyClosed && !hasPending {
		s.flushMu.Unlock()
		return nil
	}
	_, cleanup, flushErr := col.flushColumnarBufferLocked(s)
	remaining := s.pendingRows.Load()
	if remaining > 0 {
		// Reopen buffer state for a live sibling handle on the same DB while
		// the closing manager's own handles remain rejected by isClosing().
		s.mu.Lock()
		s.closed.Store(false)
		s.mu.Unlock()
	}
	s.flushMu.Unlock()
	if cleanup != nil {
		cleanup()
	}

	// If a transient flush error left acknowledged rows requeued, keep the
	// buffer registered and its checkpoint/close hooks active so a subsequent
	// FlushColumnarBuffer() or DB.Checkpoint() can still drain and persist them.
	if remaining > 0 {
		return flushErr
	}

	if s.unregisterBarrier != nil {
		s.unregisterBarrier()
	}
	if s.unregisterClose != nil {
		s.unregisterClose()
	}
	if key, ok := typedColumnL0BufferKeyFor(s.collection); ok {
		typedColumnL0Buffers.CompareAndDelete(key, s)
	}
	return flushErr
}

// detachColumnarBufferForDrop atomically removes the L0 columnar buffer for
// (m.db, name) from typedColumnL0Buffers while the caller holds schemaMu so a
// concurrent CreateCollection for the same name can never attach to a retiring
// buffer. Call finishRetireColumnarBufferForDrop after releasing schemaMu.
func (m *CollectionManager) detachColumnarBufferForDrop(name string) *typedColumnL0BufferState {
	if m == nil || m.db == nil || name == "" {
		return nil
	}
	key := typedColumnL0BufferKey{db: m.db, name: name}
	raw, loaded := typedColumnL0Buffers.LoadAndDelete(key)
	if !loaded {
		return nil
	}
	state := raw.(*typedColumnL0BufferState)
	state.mu.Lock()
	state.closed.Store(true)
	state.mu.Unlock()
	return state
}

// detachBackgroundColumnCompactionForCollection atomically removes any
// registered background compaction controller for (db, name) without blocking
// on worker shutdown. Call Stop() on the returned controller after releasing
// schema or catalog locks so workers waiting on schema read locks cannot
// deadlock and a recreated collection with the same name cannot have its fresh
// controller evicted by an earlier drop/rename.
func detachBackgroundColumnCompactionForCollection(db *backenddb.DB, name string) *BackgroundColumnCompactionController {
	if db == nil || name == "" {
		return nil
	}
	key := typedColumnL0BufferKey{db: db, name: name}
	rawCtrl, loaded := typedColumnBgWorkers.LoadAndDelete(key)
	if !loaded || rawCtrl == nil {
		return nil
	}
	return rawCtrl.(*BackgroundColumnCompactionController)
}

// retireBackgroundColumnCompactionForCollection stops and removes any
// registered background compaction controller for (db, name).
func retireBackgroundColumnCompactionForCollection(db *backenddb.DB, name string) {
	if ctrl := detachBackgroundColumnCompactionForCollection(db, name); ctrl != nil {
		ctrl.Stop()
	}
}

// finishRetireColumnarBufferForDrop discards unsealed in-memory rows from the
// detached buffer and unregisters its checkpoint/close hooks after schemaMu is
// released. Callers should detach any background compaction worker before
// releasing schemaMu and stop it afterward.
func (m *CollectionManager) finishRetireColumnarBufferForDrop(name string, state *typedColumnL0BufferState) {
	if state == nil {
		return
	}
	state.flushMu.Lock()
	state.mu.Lock()
	state.closed.Store(true)
	state.batches = nil
	state.bufferedRows = 0
	state.bufferedBytes = 0
	state.pendingRows.Store(0)
	state.mu.Unlock()
	state.flushMu.Unlock()

	if state.unregisterBarrier != nil {
		state.unregisterBarrier()
	}
	if state.unregisterClose != nil {
		state.unregisterClose()
	}
}

func (m *CollectionManager) flushAllColumnarBuffersForClose() error {
	if m == nil {
		return nil
	}
	// Temporary drain managers created inside flushColumnarBufferLocked must
	// never re-enter shared-buffer shutdown for other buffers on the same DB.
	if _, isTemp := typedColumnTempDrainManagers.Load(m); isTemp {
		return nil
	}
	var workers []*BackgroundColumnCompactionController
	typedColumnBgWorkers.Range(func(key, value any) bool {
		k, _ := key.(typedColumnL0BufferKey)
		ctrl, _ := value.(*BackgroundColumnCompactionController)
		if ctrl != nil && ((m.db != nil && k.db == m.db) || (ctrl.collection != nil && ctrl.collection.manager == m)) {
			workers = append(workers, ctrl)
		}
		return true
	})
	for _, ctrl := range workers {
		ctrl.Stop()
	}

	var states []*typedColumnL0BufferState
	typedColumnL0Buffers.Range(func(key, value any) bool {
		k, _ := key.(typedColumnL0BufferKey)
		st, _ := value.(*typedColumnL0BufferState)
		if st != nil && ((m.db != nil && k.db == m.db) || (st.collection != nil && st.collection.manager == m)) {
			states = append(states, st)
		}
		return true
	})

	var errs []error
	for _, st := range states {
		if err := st.closeAndFlush(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func typedColumnL0BufferConfigFor(c *Collection) (TypedColumnL0BufferConfig, bool) {
	if c == nil {
		return TypedColumnL0BufferConfig{}, false
	}
	meta := c.currentMeta()
	if meta.Options.ColumnStore == nil || !meta.Options.ColumnStore.Enabled || meta.Options.ColumnStore.L0Buffer == nil || !meta.Options.ColumnStore.L0Buffer.Enabled {
		return TypedColumnL0BufferConfig{}, false
	}
	return *meta.Options.ColumnStore.L0Buffer, true
}

func (c *Collection) checkColumnarBufferWriteOpen() error {
	if c == nil {
		return errCollectionNil
	}
	if err := c.ensureWriteDomainOpen(); err != nil {
		return err
	}
	if c.db != nil {
		if err := c.db.CheckStorageMaintenanceReady(); err != nil {
			return err
		}
		meta := c.currentMeta()
		if err := c.requireColumnStoreCommandWAL(meta, nil); err != nil {
			return err
		}
		if err := requireColumnStoreWriteOperationSupported(meta, ColumnPublishOperationInsert); err != nil {
			return err
		}
	}
	if c.manager != nil && c.manager.isClosing() {
		return backenddb.ErrClosed
	}
	return nil
}

// InsertBatchColumnarBuffered appends a batch of documents into the
// collection's opt-in multi-batch L0 columnar write buffer.
//
// Durability boundary: while buffered rows remain below WriteBufferRows and
// WriteBufferBytes, they reside in process memory and are not durable across a
// sudden process crash until sealed by threshold flush, explicit
// FlushColumnarBuffer(), WithColumnarReadSnapshot(), DB.Checkpoint(), or
// CollectionManager.Close(). Once flushed, all rows are committed via
// InsertBatch with full CommandWAL + value_vlog durability.
//
// When L0Buffer is not enabled on the collection, this delegates directly to
// InsertBatch.
func (c *Collection) InsertBatchColumnarBuffered(ids, documents [][]byte) (TypedColumnL0BufferFlushStats, error) {
	if c == nil {
		return TypedColumnL0BufferFlushStats{}, errCollectionNil
	}
	if err := c.checkColumnarBufferWriteOpen(); err != nil {
		return TypedColumnL0BufferFlushStats{}, err
	}
	if len(ids) != len(documents) {
		return TypedColumnL0BufferFlushStats{}, fmt.Errorf("collections: ids length=%d does not match documents length=%d", len(ids), len(documents))
	}
	if len(documents) == 0 {
		return TypedColumnL0BufferFlushStats{}, nil
	}
	cfg, enabled := typedColumnL0BufferConfigFor(c)
	// Native collection handles (c.db == nil), RLS-enabled handles (which must
	// enforce per-manager principal/tenant checks directly on the caller's
	// handle), and collections without L0Buffer enabled delegate directly to
	// InsertBatch.
	if !enabled || c.db == nil || c.RLSEnabled() {
		return c.insertBatchColumnarDirect(ids, documents)
	}

	state := getTypedColumnL0BufferState(c, true)
	if state == nil {
		return c.insertBatchColumnarDirect(ids, documents)
	}
	var batchBytes int64
	clonedIDs := make([][]byte, len(ids))
	clonedDocs := make([][]byte, len(documents))
	for i := range documents {
		clonedIDs[i] = bytes.Clone(ids[i])
		clonedDocs[i] = bytes.Clone(documents[i])
		batchBytes += int64(len(clonedIDs[i]) + len(clonedDocs[i]))
	}

	state.mu.Lock()
	if state.closed.Load() || c.checkColumnarBufferWriteOpen() != nil {
		state.mu.Unlock()
		return TypedColumnL0BufferFlushStats{}, backenddb.ErrClosed
	}
	state.batches = append(state.batches, bufferedColumnarBatch{
		ids:   clonedIDs,
		docs:  clonedDocs,
		bytes: batchBytes,
	})
	state.bufferedRows += len(clonedDocs)
	state.bufferedBytes += batchBytes
	curRows := state.bufferedRows
	curBytes := state.bufferedBytes
	state.pendingRows.Store(int64(curRows))
	shouldFlush := (cfg.WriteBufferRows > 0 && curRows >= cfg.WriteBufferRows) ||
		(cfg.WriteBufferBytes > 0 && curBytes >= cfg.WriteBufferBytes)
	state.mu.Unlock()

	c.ensureAutoCompactionStarted()
	c.notifyBackgroundColumnCompactionWrite()

	if shouldFlush {
		return c.FlushColumnarBuffer()
	}
	return TypedColumnL0BufferFlushStats{
		Flushed:       false,
		BufferedRows:  curRows,
		BufferedBytes: curBytes,
	}, nil
}

func (c *Collection) insertBatchColumnarDirect(ids, documents [][]byte) (TypedColumnL0BufferFlushStats, error) {
	insertedIDs, err := c.InsertBatch(ids, documents)
	if err != nil {
		return TypedColumnL0BufferFlushStats{}, err
	}
	var totalBytes int64
	for i := range documents {
		totalBytes += int64(len(ids[i]) + len(documents[i]))
	}
	return TypedColumnL0BufferFlushStats{
		Flushed:      true,
		FlushedRows:  len(documents),
		FlushedBytes: totalBytes,
		InsertedIDs:  insertedIDs,
	}, nil
}

// FlushColumnarBuffer seals all rows currently buffered in the collection's
// multi-batch L0 columnar write buffer into a single durable L0 .tca part via
// InsertBatch (full CommandWAL + value_vlog durability).
func (c *Collection) FlushColumnarBuffer() (TypedColumnL0BufferFlushStats, error) {
	if c == nil {
		return TypedColumnL0BufferFlushStats{}, errCollectionNil
	}
	state := getTypedColumnL0BufferState(c, false)
	if state == nil {
		return TypedColumnL0BufferFlushStats{}, nil
	}
	state.flushMu.Lock()
	res, cleanup, err := c.flushColumnarBufferLocked(state)
	state.flushMu.Unlock()
	if cleanup != nil {
		cleanup()
	}
	return res, err
}

// flushColumnarBufferWithContext drains pending L0 columnar batches while
// bounding flushMu, schema-read, and mutation-lock waits to ctx so background
// maintenance defers contended collections instead of stalling indefinitely.
func (c *Collection) flushColumnarBufferWithContext(ctx context.Context) (TypedColumnL0BufferFlushStats, error) {
	if c == nil {
		return TypedColumnL0BufferFlushStats{}, errCollectionNil
	}
	if ctx == nil || ctx.Done() == nil {
		return c.FlushColumnarBuffer()
	}
	if err := ctx.Err(); err != nil {
		return TypedColumnL0BufferFlushStats{}, err
	}
	state := getTypedColumnL0BufferState(c, false)
	if state == nil {
		return TypedColumnL0BufferFlushStats{}, nil
	}
	if state.pendingRows.Load() == 0 && state.inFlightFlushes.Load() == 0 {
		return TypedColumnL0BufferFlushStats{}, nil
	}
	if !state.flushMu.TryLock() {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return TypedColumnL0BufferFlushStats{}, ctx.Err()
			case <-ticker.C:
				if state.flushMu.TryLock() {
					goto acquiredFlushMu
				}
			}
		}
	}
acquiredFlushMu:
	res, cleanup, err := c.flushColumnarBufferLockedWithContext(ctx, state)
	state.flushMu.Unlock()
	if cleanup != nil {
		cleanup()
	}
	return res, err
}

func (c *Collection) flushColumnarBufferLocked(state *typedColumnL0BufferState) (TypedColumnL0BufferFlushStats, func(), error) {
	return c.flushColumnarBufferLockedWithContext(nil, state)
}

func (c *Collection) flushColumnarBufferLockedWithContext(ctx context.Context, state *typedColumnL0BufferState) (TypedColumnL0BufferFlushStats, func(), error) {
	state.mu.Lock()
	if len(state.batches) == 0 {
		state.mu.Unlock()
		return TypedColumnL0BufferFlushStats{}, nil, nil
	}
	batches := state.batches
	totalRows := state.bufferedRows
	totalBytes := state.bufferedBytes
	flusher := state.collection
	state.batches = nil
	state.bufferedRows = 0
	state.bufferedBytes = 0
	// Increment inFlightFlushes BEFORE clearing pendingRows so a concurrent
	// checkpoint barrier never observes a zero-pending gap while InsertBatch
	// is still executing.
	state.inFlightFlushes.Add(1)
	state.pendingRows.Store(0)
	state.mu.Unlock()
	defer state.inFlightFlushes.Add(-1)

	allIDs := make([][]byte, 0, totalRows)
	allDocs := make([][]byte, 0, totalRows)
	for _, b := range batches {
		allIDs = append(allIDs, b.ids...)
		allDocs = append(allDocs, b.docs...)
	}

	var closeTempMgr func()
	if flusher == nil || (flusher.manager != nil && flusher.manager.isClosing()) {
		if c != nil && !c.RLSEnabled() && (c.manager == nil || !c.manager.isClosing()) {
			flusher = c
		} else if state.db != nil && !state.db.IsClosing() && state.name != "" {
			// Open a hook-free temporary unrestricted manager on state.db so
			// DB.Checkpoint() can always drain retained rows even after the
			// submitting manager closed following a transient flush failure.
			// Register it in typedColumnTempDrainManagers so closing tempMgr
			// cleans up only tempMgr's own resources without re-entering
			// shared-buffer shutdown (preventing recursion on repeated errors).
			tempMgr := newCollectionManager(state.db, collectionManagerOptions{
				registerBackendHooks:    false,
				skipChangeStreamRestore: true,
			})
			typedColumnTempDrainManagers.Store(tempMgr, struct{}{})
			cleanupTemp := func() {
				defer typedColumnTempDrainManagers.Delete(tempMgr)
				_ = tempMgr.Close()
			}
			if tempCol, openErr := tempMgr.OpenCollection(state.name); openErr == nil {
				flusher = tempCol
				closeTempMgr = cleanupTemp
			} else {
				cleanupTemp()
			}
		}
	}
	if flusher == nil {
		flusher = c
	}
	var insertedIDs [][]byte
	err := runTypedColumnL0BufferBeforeFlushHook()
	if err == nil {
		if ctx != nil && ctx.Done() != nil {
			insertedIDs, err = flusher.insertBatchWithLockContext(ctx, allIDs, allDocs)
		} else {
			insertedIDs, err = flusher.InsertBatch(allIDs, allDocs)
		}
	}
	if err == nil {
		state.totalFlushes.Add(1)
		state.totalRowsFlushed.Add(uint64(totalRows))
		state.totalBytesFlushed.Add(uint64(totalBytes))
		if state.db != nil && state.name != "" {
			if rawCtrl, ok := typedColumnBgWorkers.Load(typedColumnL0BufferKey{db: state.db, name: state.name}); ok && rawCtrl != nil {
				bgCtrl := rawCtrl.(*BackgroundColumnCompactionController)
				bgCtrl.NotifyWrite()
				bgCtrl.Trigger()
			}
		}
		return TypedColumnL0BufferFlushStats{
			Flushed:      true,
			FlushedRows:  totalRows,
			FlushedBytes: totalBytes,
			InsertedIDs:  insertedIDs,
		}, closeTempMgr, nil
	}

	// Distinguish permanent batch validation/conflict rejections from transient
	// storage/I/O/asset-preparation errors. Permanently rejected batches are
	// dropped so they never poison future Flush/Checkpoint/Close calls, whereas
	// transiently failed batches are retained in the buffer for retry.
	if len(batches) == 1 {
		if !isPermanentColumnarBatchError(err) {
			requeueColumnarBatches(state, batches)
		}
		return TypedColumnL0BufferFlushStats{}, closeTempMgr, err
	}
	if ctx != nil && ctx.Err() != nil {
		// Individual batch outcomes are unknown because the combined flush
		// failed and ctx expired before per-batch isolation could run; requeue
		// all batches so valid rows are never discarded by a sibling batch's
		// permanent error. Preserve any independent storage/I/O error alongside
		// ctx.Err() so callers never misclassify it as a pure local deadline.
		requeueColumnarBatches(state, batches)
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return TypedColumnL0BufferFlushStats{}, closeTempMgr, err
		}
		return TypedColumnL0BufferFlushStats{}, closeTempMgr, errors.Join(err, ctx.Err())
	}

	var committedIDs [][]byte
	var committedRows int
	var committedBytes int64
	var retryBatches []bufferedColumnarBatch
	var batchErrs []error
	for i, b := range batches {
		if ctx != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				retryBatches = append(retryBatches, batches[i:]...)
				batchErrs = append(batchErrs, ctxErr)
				break
			}
		}
		var idsOut [][]byte
		var bErr error
		if ctx != nil && ctx.Done() != nil {
			idsOut, bErr = flusher.insertBatchWithLockContext(ctx, b.ids, b.docs)
		} else {
			idsOut, bErr = flusher.InsertBatch(b.ids, b.docs)
		}
		if bErr != nil {
			if ctx != nil && ctx.Err() != nil && (errors.Is(bErr, context.DeadlineExceeded) || errors.Is(bErr, context.Canceled)) {
				retryBatches = append(retryBatches, batches[i:]...)
				batchErrs = append(batchErrs, bErr)
				break
			}
			if !isPermanentColumnarBatchError(bErr) {
				retryBatches = append(retryBatches, b)
			}
			batchErrs = append(batchErrs, bErr)
			continue
		}
		committedIDs = append(committedIDs, idsOut...)
		committedRows += len(b.docs)
		committedBytes += b.bytes
	}
	if len(retryBatches) > 0 {
		requeueColumnarBatches(state, retryBatches)
	}
	if committedRows > 0 {
		state.totalFlushes.Add(1)
		state.totalRowsFlushed.Add(uint64(committedRows))
		state.totalBytesFlushed.Add(uint64(committedBytes))
		if state.db != nil && state.name != "" {
			if rawCtrl, ok := typedColumnBgWorkers.Load(typedColumnL0BufferKey{db: state.db, name: state.name}); ok && rawCtrl != nil {
				bgCtrl := rawCtrl.(*BackgroundColumnCompactionController)
				bgCtrl.NotifyWrite()
				bgCtrl.Trigger()
			}
		}
	}
	return TypedColumnL0BufferFlushStats{
		Flushed:      committedRows > 0,
		FlushedRows:  committedRows,
		FlushedBytes: committedBytes,
		InsertedIDs:  committedIDs,
	}, closeTempMgr, errors.Join(batchErrs...)
}

func requeueColumnarBatches(state *typedColumnL0BufferState, retry []bufferedColumnarBatch) {
	if state == nil || len(retry) == 0 {
		return
	}
	var rows int
	var totalBytes int64
	for _, b := range retry {
		rows += len(b.docs)
		totalBytes += b.bytes
	}
	state.mu.Lock()
	state.batches = append(retry, state.batches...)
	state.bufferedRows += rows
	state.bufferedBytes += totalBytes
	state.pendingRows.Store(int64(state.bufferedRows))
	state.mu.Unlock()
}

func isPermanentColumnarBatchError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrPrimaryKeyIndexOmitted) ||
		errors.Is(err, ErrDocumentExists) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "invalid json") ||
		strings.Contains(msg, "invalid bson") ||
		strings.Contains(msg, "invalid document") ||
		strings.Contains(msg, "invalid _id") ||
		strings.Contains(msg, "duplicate key") ||
		strings.Contains(msg, "malformed") ||
		strings.Contains(msg, "parse json") ||
		strings.Contains(msg, "syntax error") ||
		strings.Contains(msg, "unexpected end of json") ||
		strings.Contains(msg, "document must be")
}

// WithColumnarReadSnapshot flushes any buffered L0 columnar rows before
// invoking fn so read-snapshot callers observe all previously buffered writes.
func (c *Collection) WithColumnarReadSnapshot(ctx context.Context, fn func() error) error {
	if c == nil {
		return errCollectionNil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if _, err := c.FlushColumnarBuffer(); err != nil {
		return err
	}
	if fn == nil {
		return nil
	}
	return fn()
}

// ColumnarBufferStats returns a point-in-time snapshot of the collection's L0
// columnar write buffer configuration and counters.
func (c *Collection) ColumnarBufferStats() TypedColumnL0BufferStats {
	cfg, enabled := typedColumnL0BufferConfigFor(c)
	out := TypedColumnL0BufferStats{
		Enabled:          enabled,
		WriteBufferRows:  cfg.WriteBufferRows,
		WriteBufferBytes: cfg.WriteBufferBytes,
	}
	state := getTypedColumnL0BufferState(c, false)
	if state == nil {
		return out
	}
	state.mu.Lock()
	out.BufferedRows = state.bufferedRows
	out.BufferedBytes = state.bufferedBytes
	state.mu.Unlock()
	out.TotalFlushes = state.totalFlushes.Load()
	out.TotalRowsFlushed = state.totalRowsFlushed.Load()
	out.TotalBytesFlushed = state.totalBytesFlushed.Load()
	return out
}

// AdaptiveTargetMergedPartRows computes a scale-adaptive target row count per
// merged L1 part based on the collection's current live row count while
// honoring minTarget as a lower bound.
func AdaptiveTargetMergedPartRows(totalRows uint64, minTarget int) int {
	var target int
	switch {
	case totalRows >= 100_000_000:
		target = 2_000_000
	case totalRows >= 20_000_000:
		target = 1_000_000
	case totalRows >= 2_000_000:
		target = 512_000
	default:
		target = 256_000
	}
	if minTarget > target {
		return minTarget
	}
	return target
}

func defaultActiveWriteWindowWorkers(gomaxprocs int) int {
	w := gomaxprocs / 4
	if w > 4 {
		w = 4
	}
	if w < 1 {
		w = 1
	}
	return w
}

func defaultIdleWindowWorkers(gomaxprocs int) int {
	w := gomaxprocs / 2
	if w < 1 {
		w = 1
	}
	return w
}

// BackgroundColumnCompactionConfig configures continuous background L0->L1
// compaction and eager ColumnAssetGC.
type BackgroundColumnCompactionConfig struct {
	// L0CompactThresholdParts triggers compaction when the number of uncompacted
	// L0 generations reaches or exceeds this threshold. Zero defaults to
	// DefaultL0CompactThresholdParts (4).
	L0CompactThresholdParts int
	// TargetMergedPartRows bounds the target row count per merged L1 part. When
	// AdaptiveTargetRows is false, zero defaults to
	// max(DefaultTargetMergedPartRows, L0Buffer.WriteBufferRows). When
	// AdaptiveTargetRows is true, TargetMergedPartRows is preserved as the
	// minTarget lower bound passed to AdaptiveTargetMergedPartRows.
	TargetMergedPartRows int
	// AdaptiveTargetRows enables scale-adaptive L1 part row targeting via
	// AdaptiveTargetMergedPartRows(totalRows, TargetMergedPartRows). Default
	// false preserves legacy static targeting.
	AdaptiveTargetRows bool
	// MaxWindowsPerCommit bounds how many merge windows are committed per wave.
	// Zero defaults to DefaultMaxInsertOnlyMergeWindowsPerCommit.
	MaxWindowsPerCommit int
	// ActiveWriteWindowWorkers bounds concurrent compaction merge window workers
	// while writes are active (within IdleQuiesceDelay of the last write). Zero
	// defaults to max(1, min(4, GOMAXPROCS/4)).
	ActiveWriteWindowWorkers int
	// IdleWindowWorkers bounds concurrent compaction merge window workers once
	// writes have been idle for at least IdleQuiesceDelay. Zero defaults to
	// max(1, GOMAXPROCS/2).
	IdleWindowWorkers int
	// IdleQuiesceDelay sets how long writes must be quiet before ramping up to
	// IdleWindowWorkers and running idle tail merges. Zero defaults to
	// DefaultIdleQuiesceDelay (2s).
	IdleQuiesceDelay time.Duration
	// IdleTailMerge enables merging remaining sub-target parts (>= 2 mergeable
	// parts or any part needing codec recompression) once writes have been idle
	// for at least IdleQuiesceDelay, even when below L0CompactThresholdParts.
	IdleTailMerge bool
	// AutoConsolidateRollups enables automatic TCMR aggregate metadata rollup
	// consolidation via ConsolidateColumnAggregateMetadata when uncovered
	// per-part aggregate metadata refs reach AutoConsolidateRollupMinParts, or
	// >= 2 after a compaction wave / during idle periods.
	AutoConsolidateRollups bool
	// AutoConsolidateRollupMinParts sets the minimum number of uncovered
	// per-part aggregate metadata assets that triggers TCMR consolidation during
	// active writes. Zero defaults to DefaultAutoConsolidateRollupMinParts (8).
	AutoConsolidateRollupMinParts int
	// PollInterval sets how frequently the background worker polls when idle.
	// Zero defaults to DefaultBackgroundColumnCompactionPollInterval (250ms).
	PollInterval time.Duration
	// ReadIntegrity controls asset read validation during compaction.
	ReadIntegrity ColumnAssetReadIntegrity
	// TypedColumnCompression optionally overrides the L1 target compression.
	// When empty, defaults to TypedColumnCompressionZSTD under
	// TypedColumnTieredCompression and TypedColumnCompressionAuto under
	// TypedColumnTieredAutoCodec.
	TypedColumnCompression ColumnStoreTypedColumnCompression
	// DisableEagerGC disables automatic eager ColumnAssetGC after each
	// compaction cycle. Default false (eager GC enabled).
	DisableEagerGC bool
	// OnCycleComplete is an optional callback invoked after each compaction or
	// eager-GC cycle.
	OnCycleComplete func(BackgroundColumnCompactionCycleStats)
}

// BackgroundColumnCompactionCycleStats summarizes one background compaction
// and eager-GC cycle.
type BackgroundColumnCompactionCycleStats struct {
	UncompactedPartsBefore int
	AdaptiveTargetRows     int
	WindowWorkers          int
	IdleTailMerge          bool
	CompactStats           ColumnStoreCompactStats
	RollupStats            ColumnAggregateRollupStats
	GCStats                ColumnAssetGCStats
	Err                    error
}

// BackgroundColumnCompactionStats reports cumulative background compaction and
// eager-GC telemetry.
type BackgroundColumnCompactionStats struct {
	Running                   bool
	Cycles                    uint64
	CompactionsPerformed      uint64
	RowsCompacted             uint64
	GCRuns                    uint64
	SegmentsDeleted           uint64
	BytesReclaimed            uint64
	PendingSupersededRefs     int
	RollupConsolidations      uint64
	IdleTailMerges            uint64
	CurrentAdaptiveTargetRows int
	LastError                 error
}

// BackgroundColumnCompactionController manages a cancellable background L0->L1
// compaction and eager ColumnAssetGC worker attached to a Collection.
type BackgroundColumnCompactionController struct {
	collection   *Collection
	workerKey    typedColumnL0BufferKey
	hasWorkerKey bool
	cfg          BackgroundColumnCompactionConfig

	ctx    context.Context
	cancel context.CancelFunc
	wakeCh chan struct{}
	doneCh chan struct{}

	lastWriteUnixNano atomic.Int64

	stopOnce        sync.Once
	unregisterClose func()
	cycleMu         sync.Mutex

	mu                        sync.Mutex
	running                   bool
	stopped                   bool
	fgPreemptCount            int
	activeCompactCtx          context.Context
	activeCompactCancel       context.CancelFunc
	activeCompactDone         chan struct{}
	cycles                    uint64
	compactionsPerformed      uint64
	rowsCompacted             uint64
	gcRuns                    uint64
	segmentsDeleted           uint64
	bytesReclaimed            uint64
	rollupConsolidations      uint64
	idleTailMerges            uint64
	currentAdaptiveTargetRows int
	lastRollupNoOpManifestGen uint64
	pendingSupersededRefs     []ColumnAssetRef
	gcNoProgressStreak        int
	nextGCRetryAt             time.Time
	lastErr                   error
}

func backgroundColumnCompactionConfigFromAutoConfig(autoCfg TypedStorageAutoCompactionConfig) BackgroundColumnCompactionConfig {
	return BackgroundColumnCompactionConfig{
		L0CompactThresholdParts:       autoCfg.L0CompactThresholdParts,
		TargetMergedPartRows:          autoCfg.TargetMergedPartRows,
		AdaptiveTargetRows:            autoCfg.AdaptiveTargetRows,
		IdleQuiesceDelay:              time.Duration(autoCfg.IdleQuiesceDelayMillis) * time.Millisecond,
		IdleTailMerge:                 autoCfg.IdleTailMerge,
		AutoConsolidateRollups:        autoCfg.AutoConsolidateRollups,
		AutoConsolidateRollupMinParts: autoCfg.AutoConsolidateRollupMinParts,
		DisableEagerGC:                autoCfg.DisableEagerGC,
	}
}

func normalizeBackgroundColumnCompactionConfig(
	meta CollectionMeta,
	cfg BackgroundColumnCompactionConfig,
) (BackgroundColumnCompactionConfig, error) {
	if meta.Options.ColumnStore == nil || !meta.Options.ColumnStore.Enabled {
		return BackgroundColumnCompactionConfig{}, errors.New("collections: background column compaction requires enabled typed storage")
	}
	if cfg.L0CompactThresholdParts <= 0 {
		cfg.L0CompactThresholdParts = DefaultL0CompactThresholdParts
	}
	if !cfg.AdaptiveTargetRows && cfg.TargetMergedPartRows <= 0 {
		cfg.TargetMergedPartRows = DefaultTargetMergedPartRows
		if meta.Options.ColumnStore.L0Buffer != nil && meta.Options.ColumnStore.L0Buffer.Enabled &&
			meta.Options.ColumnStore.L0Buffer.WriteBufferRows > cfg.TargetMergedPartRows {
			cfg.TargetMergedPartRows = meta.Options.ColumnStore.L0Buffer.WriteBufferRows
		}
	} else if cfg.AdaptiveTargetRows && cfg.TargetMergedPartRows < 0 {
		cfg.TargetMergedPartRows = 0
	}
	if cfg.MaxWindowsPerCommit <= 0 {
		cfg.MaxWindowsPerCommit = DefaultMaxInsertOnlyMergeWindowsPerCommit
	}
	if cfg.ActiveWriteWindowWorkers <= 0 {
		cfg.ActiveWriteWindowWorkers = defaultActiveWriteWindowWorkers(runtime.GOMAXPROCS(0))
	}
	if cfg.IdleWindowWorkers <= 0 {
		cfg.IdleWindowWorkers = defaultIdleWindowWorkers(runtime.GOMAXPROCS(0))
	}
	if cfg.IdleQuiesceDelay <= 0 {
		cfg.IdleQuiesceDelay = DefaultIdleQuiesceDelay
	}
	if cfg.AutoConsolidateRollupMinParts <= 0 {
		cfg.AutoConsolidateRollupMinParts = DefaultAutoConsolidateRollupMinParts
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultBackgroundColumnCompactionPollInterval
	}
	if cfg.TypedColumnCompression == "" {
		if meta.Options.ColumnStore.CompressionGoal == CompressionGoalOff {
			cfg.TypedColumnCompression = ColumnStoreTypedColumnCompressionNone
		} else if meta.Options.ColumnStore.CompressionGoal != CompressionGoalAuto {
			cfg.TypedColumnCompression = TypedColumnCompressionAuto
		} else {
			switch meta.Options.ColumnStore.CompressionPolicy {
			case TypedColumnTieredCompression:
				cfg.TypedColumnCompression = TypedColumnCompressionZSTD
			case TypedColumnTieredAutoCodec:
				cfg.TypedColumnCompression = TypedColumnCompressionAuto
			}
		}
	}
	return cfg, nil
}

func (ctrl *BackgroundColumnCompactionController) startWithDBCloseHook(db *backenddb.DB) {
	go ctrl.run()
	if db == nil {
		return
	}
	unreg := db.RegisterCloseHookBefore(func() error {
		ctrl.Stop()
		return nil
	})
	var alreadyStopped bool
	ctrl.mu.Lock()
	if ctrl.stopped {
		alreadyStopped = true
	} else {
		ctrl.unregisterClose = unreg
	}
	ctrl.mu.Unlock()
	if alreadyStopped && unreg != nil {
		unreg()
	}
}

// StartBackgroundColumnCompaction launches a clean, cancellable background
// worker that monitors uncompacted L0 typed-column parts, merges them into L1
// parts (recompressing MinLZ -> ZSTD under TieredMinLZToZSTD) once count >=
// L0CompactThresholdParts, and immediately runs eager ColumnAssetGC to reclaim
// superseded .tca segments once unpinned by active snapshots.
func (c *Collection) StartBackgroundColumnCompaction(
	ctx context.Context,
	cfg BackgroundColumnCompactionConfig,
) (*BackgroundColumnCompactionController, error) {
	if c == nil {
		return nil, errCollectionNil
	}
	if c.db == nil {
		return nil, errCollectionDBNil
	}
	meta := c.currentMeta()
	var err error
	cfg, err = normalizeBackgroundColumnCompactionConfig(meta, cfg)
	if err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}

	initialAdaptiveTarget := 0
	if cfg.AdaptiveTargetRows {
		initialAdaptiveTarget = AdaptiveTargetMergedPartRows(0, cfg.TargetMergedPartRows)
	}

	workerKey, hasWorkerKey := typedColumnL0BufferKeyFor(c)
	workerCtx, cancel := context.WithCancel(ctx)
	ctrl := &BackgroundColumnCompactionController{
		collection:                c,
		workerKey:                 workerKey,
		hasWorkerKey:              hasWorkerKey,
		cfg:                       cfg,
		ctx:                       workerCtx,
		cancel:                    cancel,
		wakeCh:                    make(chan struct{}, 1),
		doneCh:                    make(chan struct{}),
		running:                   true,
		currentAdaptiveTargetRows: initialAdaptiveTarget,
	}
	if hasWorkerKey {
		if prev, loaded := typedColumnBgWorkers.Swap(workerKey, ctrl); loaded && prev != nil {
			prev.(*BackgroundColumnCompactionController).Stop()
		}
	}
	ctrl.startWithDBCloseHook(c.db)
	return ctrl, nil
}

func detachBackgroundColumnCompactionWithSchemaFence(db *backenddb.DB, name string) *BackgroundColumnCompactionController {
	coord := collectionSchemaCoordinatorForDBCollection(db, name)
	if coord != nil {
		coord.schemaMu.Lock()
		defer coord.schemaMu.Unlock()
		coord.namespaceEpoch.Add(1)
	}
	return detachBackgroundColumnCompactionForCollection(db, name)
}

func detachRenameBackgroundCompactionWithSchemaFence(db *backenddb.DB, from, to string) (fromWorker, toWorker *BackgroundColumnCompactionController) {
	fromCoord := collectionSchemaCoordinatorForDBCollection(db, from)
	toCoord := collectionSchemaCoordinatorForDBCollection(db, to)
	firstCoord, secondCoord := fromCoord, toCoord
	if from > to {
		firstCoord, secondCoord = toCoord, fromCoord
	}
	if firstCoord != nil {
		firstCoord.schemaMu.Lock()
		defer firstCoord.schemaMu.Unlock()
	}
	if secondCoord != nil && secondCoord != firstCoord {
		secondCoord.schemaMu.Lock()
		defer secondCoord.schemaMu.Unlock()
	}
	if fromCoord != nil {
		fromCoord.namespaceEpoch.Add(1)
	}
	if toCoord != nil && toCoord != fromCoord {
		toCoord.namespaceEpoch.Add(1)
	}
	return detachBackgroundColumnCompactionForCollection(db, from), detachBackgroundColumnCompactionForCollection(db, to)
}

// ensureAutoCompactionStarted idempotently ensures a single background
// compaction controller is running for a writable collection whose declarative
// AutoCompaction config is enabled. It returns true when this call started a
// new controller. Callers must NOT hold the collection schema lock.
func (c *Collection) ensureAutoCompactionStarted() bool {
	return c.ensureAutoCompactionStartedInternal(false, false)
}

// ensureAutoCompactionStartedAndTrigger is like ensureAutoCompactionStarted and
// triggers an immediate compaction poll cycle when a new controller is started
// (used on writable OpenCollection so reopening resumes convergence immediately).
func (c *Collection) ensureAutoCompactionStartedAndTrigger() bool {
	return c.ensureAutoCompactionStartedInternal(false, true)
}

// ensureAutoCompactionStartedSchemaLocked is like ensureAutoCompactionStarted
// for callers that ALREADY hold the collection schema read lock.
func (c *Collection) ensureAutoCompactionStartedSchemaLocked() bool {
	return c.ensureAutoCompactionStartedInternal(true, false)
}

func (c *Collection) ensureAutoCompactionStartedInternal(schemaLocked, trigger bool) bool {
	if c == nil || c.db == nil || c.nativeJSON != nil {
		return false
	}
	meta := c.meta.Load()
	autoCfg, schemaHash, enabled := typedStorageAutoCompactionConfigFor(meta)
	if !enabled {
		return false
	}
	if c.manager != nil && (c.manager.isClosing() || c.manager.bgCompactionClosed.Load() || !c.manager.backendHooksRegistered) {
		return false
	}
	if c.ensureWriteDomainOpen() != nil {
		return false
	}
	key := typedColumnL0BufferKey{db: c.db, name: meta.Name}
	if _, loaded := typedColumnBgWorkers.Load(key); loaded {
		return false
	}

	var (
		unlockSchema   func()
		schemaUnlocked bool
	)
	if !schemaLocked {
		unlockSchema = c.lockCollectionSchemaRead()
		defer func() {
			if !schemaUnlocked && unlockSchema != nil {
				unlockSchema()
			}
		}()
	}

	// Revalidate under the collection schema read lock so concurrent
	// DropCollection / RenameCollection (which hold schemaMu.Lock while
	// advancing namespaceEpoch, marking write domains dropped, and detaching
	// workers) cannot race with a stale handle installing a zombie worker.
	if c.manager != nil && (c.manager.isClosing() || c.manager.bgCompactionClosed.Load()) {
		return false
	}
	if c.ensureWriteDomainOpen() != nil {
		return false
	}
	if c.writeDomain != nil && c.manager != nil && c.manager.existingWriteDomainForCollection(meta.Name) != c.writeDomain {
		return false
	}
	if c.hasNamespaceEpoch {
		if coord := c.collectionSchemaCoordinator(); coord != nil && coord.namespaceEpoch.Load() != c.openedNamespaceEpoch {
			return false
		}
	}
	if c.db.CheckStorageMaintenanceReady() != nil {
		return false
	}
	if _, loaded := typedColumnBgWorkers.Load(key); loaded {
		return false
	}

	// Verify the live catalog still contains this exact collection config so a
	// stale handle whose catalog was dropped or replaced cannot install a worker.
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return false
	}
	liveCatalog, err := loadCollectionCatalog(snap, meta.Name)
	_ = snap.Close()
	if err != nil || liveCatalog == nil {
		return false
	}
	liveAutoCfg, liveSchemaHash, liveEnabled := typedStorageAutoCompactionConfigFor(&liveCatalog.meta)
	if !liveEnabled || liveAutoCfg != autoCfg || liveSchemaHash != schemaHash {
		return false
	}

	bgCfg, err := normalizeBackgroundColumnCompactionConfig(liveCatalog.meta, backgroundColumnCompactionConfigFromAutoConfig(liveAutoCfg))
	if err != nil {
		return false
	}
	initialAdaptiveTarget := 0
	if bgCfg.AdaptiveTargetRows {
		initialAdaptiveTarget = AdaptiveTargetMergedPartRows(0, bgCfg.TargetMergedPartRows)
	}
	workerCtx, cancel := context.WithCancel(context.Background())
	ctrl := &BackgroundColumnCompactionController{
		collection:                c,
		workerKey:                 key,
		hasWorkerKey:              true,
		cfg:                       bgCfg,
		ctx:                       workerCtx,
		cancel:                    cancel,
		wakeCh:                    make(chan struct{}, 1),
		doneCh:                    make(chan struct{}),
		running:                   true,
		currentAdaptiveTargetRows: initialAdaptiveTarget,
	}
	if c.manager != nil {
		c.manager.bgCompactionMu.RLock()
		if c.manager.bgCompactionClosed.Load() || c.manager.isClosing() {
			c.manager.bgCompactionMu.RUnlock()
			cancel()
			return false
		}
	}
	if _, loaded := typedColumnBgWorkers.LoadOrStore(key, ctrl); loaded {
		if c.manager != nil {
			c.manager.bgCompactionMu.RUnlock()
		}
		cancel()
		return false
	}
	ctrl.startWithDBCloseHook(c.db)
	if trigger {
		ctrl.Trigger()
	}
	if c.manager != nil {
		c.manager.bgCompactionMu.RUnlock()
	}
	if c.db.IsClosing() || (c.manager != nil && (c.manager.isClosing() || c.manager.bgCompactionClosed.Load())) {
		if !schemaLocked {
			if unlockSchema != nil {
				unlockSchema()
				schemaUnlocked = true
			}
			ctrl.Stop()
		} else {
			// Avoid waiting on <-ctrl.doneCh while caller holds schemaMu.RLock.
			typedColumnBgWorkers.CompareAndDelete(key, ctrl)
			ctrl.cancel()
			go ctrl.Stop()
		}
		return false
	}
	return true
}

func lookupBackgroundColumnCompactionController(c *Collection) *BackgroundColumnCompactionController {
	key, ok := typedColumnL0BufferKeyFor(c)
	if !ok {
		return nil
	}
	rawCtrl, loaded := typedColumnBgWorkers.Load(key)
	if !loaded || rawCtrl == nil {
		return nil
	}
	return rawCtrl.(*BackgroundColumnCompactionController)
}

// notifyBackgroundColumnCompactionWrite records write activity on any attached
// background compaction controller for the collection's (db, name) identity
// without taking locks.
func (c *Collection) notifyBackgroundColumnCompactionWrite() {
	if bgCtrl := lookupBackgroundColumnCompactionController(c); bgCtrl != nil {
		bgCtrl.NotifyWrite()
	}
}

// NotifyWrite records recent write activity on the collection without taking
// any lock so background compaction throttles CPU workers during active writes
// and defers idle tail merges until IdleQuiesceDelay has elapsed.
func (ctrl *BackgroundColumnCompactionController) NotifyWrite() {
	if ctrl == nil {
		return
	}
	ctrl.lastWriteUnixNano.Store(time.Now().UnixNano())
}

// IsWriteActive reports whether write activity was recorded within
// IdleQuiesceDelay of now.
func (ctrl *BackgroundColumnCompactionController) IsWriteActive(now time.Time) bool {
	if ctrl == nil {
		return false
	}
	last := ctrl.lastWriteUnixNano.Load()
	if last <= 0 {
		return false
	}
	if now.IsZero() {
		now = time.Now()
	}
	quiesce := ctrl.cfg.IdleQuiesceDelay
	if quiesce <= 0 {
		quiesce = DefaultIdleQuiesceDelay
	}
	return now.UnixNano()-last < int64(quiesce)
}

func (ctrl *BackgroundColumnCompactionController) windowWorkersForNow(now time.Time) int {
	if ctrl.IsWriteActive(now) {
		if ctrl.cfg.ActiveWriteWindowWorkers > 0 {
			return ctrl.cfg.ActiveWriteWindowWorkers
		}
		return defaultActiveWriteWindowWorkers(runtime.GOMAXPROCS(0))
	}
	if ctrl.cfg.IdleWindowWorkers > 0 {
		return ctrl.cfg.IdleWindowWorkers
	}
	return defaultIdleWindowWorkers(runtime.GOMAXPROCS(0))
}

// Trigger wakes the background compaction worker immediately without blocking.
func (ctrl *BackgroundColumnCompactionController) Trigger() {
	if ctrl == nil {
		return
	}
	select {
	case ctrl.wakeCh <- struct{}{}:
	default:
	}
}

// beginForegroundPreempt signals an explicit foreground compaction, canceling
// any in-flight background compaction cycle and waiting for it to unwind before
// returning a release closure. While fgPreemptCount > 0, the background
// controller will not start new compaction cycles.
func (ctrl *BackgroundColumnCompactionController) beginForegroundPreempt(ctx context.Context) (func(), error) {
	if ctrl == nil {
		return func() {}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	ctrl.mu.Lock()
	ctrl.fgPreemptCount++
	for ctrl.activeCompactDone != nil {
		cancel := ctrl.activeCompactCancel
		done := ctrl.activeCompactDone
		ctrl.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		select {
		case <-done:
		case <-ctx.Done():
			ctrl.mu.Lock()
			ctrl.fgPreemptCount--
			ctrl.mu.Unlock()
			return nil, ctx.Err()
		}
		ctrl.mu.Lock()
	}
	ctrl.mu.Unlock()

	var releaseOnce sync.Once
	return func() {
		releaseOnce.Do(func() {
			ctrl.mu.Lock()
			ctrl.fgPreemptCount--
			ctrl.mu.Unlock()
		})
	}, nil
}

func (ctrl *BackgroundColumnCompactionController) isForegroundPreempted() bool {
	if ctrl == nil {
		return false
	}
	ctrl.mu.Lock()
	preempted := ctrl.fgPreemptCount > 0
	ctrl.mu.Unlock()
	return preempted
}

func (ctrl *BackgroundColumnCompactionController) runBackgroundCompact(
	summary columnCompactionScanSummary,
	windowWorkers int,
) (stats ColumnStoreCompactStats, preempted bool, err error) {
	ctrl.mu.Lock()
	if ctrl.fgPreemptCount > 0 || ctrl.ctx.Err() != nil {
		ctrl.mu.Unlock()
		return ColumnStoreCompactStats{}, true, nil
	}
	cycleCtx, cycleCancel := context.WithCancel(ctrl.ctx)
	done := make(chan struct{})
	ctrl.activeCompactCtx = cycleCtx
	ctrl.activeCompactCancel = cycleCancel
	ctrl.activeCompactDone = done
	ctrl.mu.Unlock()

	defer func() {
		ctrl.mu.Lock()
		ctrl.activeCompactCtx = nil
		ctrl.activeCompactCancel = nil
		ctrl.activeCompactDone = nil
		ctrl.mu.Unlock()
		cycleCancel()
		close(done)
	}()

	effectiveTargetRows := summary.effectiveTargetRows
	if summary.maxUncompactedRows > effectiveTargetRows {
		effectiveTargetRows = summary.maxUncompactedRows
	}
	stats, err = ctrl.collection.columnStoreCompactFromBackground(cycleCtx, ColumnStoreCompactOptions{
		ReadIntegrity:          ctrl.cfg.ReadIntegrity,
		MergeInsertOnlyParts:   true,
		TargetMergedPartRows:   effectiveTargetRows,
		MaxWindowsPerCommit:    ctrl.cfg.MaxWindowsPerCommit,
		MaxWindowWorkers:       windowWorkers,
		TypedColumnCompression: ctrl.cfg.TypedColumnCompression,
	})
	return stats, false, err
}

// Stop cancels the background compaction worker and waits for it to exit.
// Stop is idempotent and safe to call multiple times.
func (ctrl *BackgroundColumnCompactionController) Stop() {
	if ctrl == nil {
		return
	}
	ctrl.stopOnce.Do(func() {
		ctrl.cancel()
		<-ctrl.doneCh
		ctrl.mu.Lock()
		ctrl.stopped = true
		unreg := ctrl.unregisterClose
		ctrl.unregisterClose = nil
		ctrl.mu.Unlock()
		if unreg != nil {
			unreg()
		}
		if ctrl.hasWorkerKey {
			typedColumnBgWorkers.CompareAndDelete(ctrl.workerKey, ctrl)
		}
	})
}

// Stats returns a thread-safe snapshot of background compaction telemetry.
func (ctrl *BackgroundColumnCompactionController) Stats() BackgroundColumnCompactionStats {
	if ctrl == nil {
		return BackgroundColumnCompactionStats{}
	}
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	return BackgroundColumnCompactionStats{
		Running:                   ctrl.running,
		Cycles:                    ctrl.cycles,
		CompactionsPerformed:      ctrl.compactionsPerformed,
		RowsCompacted:             ctrl.rowsCompacted,
		GCRuns:                    ctrl.gcRuns,
		SegmentsDeleted:           ctrl.segmentsDeleted,
		BytesReclaimed:            ctrl.bytesReclaimed,
		PendingSupersededRefs:     len(ctrl.pendingSupersededRefs),
		RollupConsolidations:      ctrl.rollupConsolidations,
		IdleTailMerges:            ctrl.idleTailMerges,
		CurrentAdaptiveTargetRows: ctrl.currentAdaptiveTargetRows,
		LastError:                 ctrl.lastErr,
	}
}

func (ctrl *BackgroundColumnCompactionController) run() {
	defer func() {
		ctrl.mu.Lock()
		ctrl.running = false
		ctrl.mu.Unlock()
		close(ctrl.doneCh)
	}()

	ticker := time.NewTicker(ctrl.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctrl.ctx.Done():
			return
		case <-ctrl.wakeCh:
		case <-ticker.C:
		}
		if ctrl.ctx.Err() != nil {
			return
		}
		ctrl.runCycle(time.Now())
	}
}

func isBackgroundCompactionBenignCancelErr(err error) bool {
	if err == nil {
		return false
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		errs := multi.Unwrap()
		if len(errs) == 0 {
			return false
		}
		hasNonNil := false
		for _, sub := range errs {
			if sub == nil {
				continue
			}
			hasNonNil = true
			if !isBackgroundCompactionBenignCancelErr(sub) {
				return false
			}
		}
		return hasNonNil
	}
	if wrapped := errors.Unwrap(err); wrapped != nil && containsJoinedError(wrapped) {
		return isBackgroundCompactionBenignCancelErr(wrapped)
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, backenddb.ErrClosed)
}

func (ctrl *BackgroundColumnCompactionController) beginBackgroundPreemptibleOp() (context.Context, func(), bool) {
	ctrl.mu.Lock()
	if ctrl.fgPreemptCount > 0 || ctrl.ctx.Err() != nil {
		ctrl.mu.Unlock()
		return nil, nil, false
	}
	opCtx, opCancel := context.WithCancel(ctrl.ctx)
	done := make(chan struct{})
	ctrl.activeCompactCtx = opCtx
	ctrl.activeCompactCancel = opCancel
	ctrl.activeCompactDone = done
	ctrl.mu.Unlock()

	var once sync.Once
	finish := func() {
		once.Do(func() {
			ctrl.mu.Lock()
			if ctrl.activeCompactDone == done {
				ctrl.activeCompactCtx = nil
				ctrl.activeCompactCancel = nil
				ctrl.activeCompactDone = nil
			}
			ctrl.mu.Unlock()
			opCancel()
			close(done)
		})
	}
	return opCtx, finish, true
}

func isBackgroundCompactionRetryablePreApplyErr(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, ErrConcurrentMutation) &&
		errors.Is(err, backenddb.ErrStorageMaintenancePublishPreApplyFailed) &&
		isBackgroundCompactionRetryablePreApplyTree(err)
}

func isBackgroundCompactionRetryablePreApplyTree(err error) bool {
	if err == nil {
		return false
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		errs := multi.Unwrap()
		if len(errs) == 0 {
			return false
		}
		hasNonNil := false
		for _, sub := range errs {
			if sub == nil {
				continue
			}
			hasNonNil = true
			if !isBackgroundCompactionRetryablePreApplyTree(sub) {
				return false
			}
		}
		return hasNonNil
	}
	if wrapped := errors.Unwrap(err); wrapped != nil && containsJoinedError(wrapped) {
		return isBackgroundCompactionRetryablePreApplyTree(wrapped)
	}
	return errors.Is(err, backenddb.ErrRecoverableRootSetStale) ||
		errors.Is(err, ErrColumnAssetGCPlanStale) ||
		errors.Is(err, ErrConcurrentMutation) ||
		errors.Is(err, errColumnAssetRewritePublishPreflightFailed) ||
		errors.Is(err, backenddb.ErrStorageMaintenancePublishPreApplyFailed)
}

func (ctrl *BackgroundColumnCompactionController) runCycle(now time.Time) {
	c := ctrl.collection
	if c == nil || c.db == nil || c.db.IsClosing() {
		return
	}
	ctrl.cycleMu.Lock()
	defer ctrl.cycleMu.Unlock()
	if c.db.IsClosing() || ctrl.ctx.Err() != nil {
		return
	}

	writeActive := ctrl.IsWriteActive(now)

	summary, err := c.countUncompactedL0Generations(
		ctrl.ctx,
		ctrl.cfg.TargetMergedPartRows,
		ctrl.cfg.AdaptiveTargetRows,
		ctrl.cfg.TypedColumnCompression,
		ctrl.cfg.AutoConsolidateRollups,
		ctrl.cfg.IdleTailMerge && !writeActive,
	)
	if err != nil {
		if isBackgroundCompactionBenignCancelErr(err) {
			return
		}
		// Manifest may not exist yet before the first insert.
		return
	}

	ctrl.mu.Lock()
	if ctrl.cfg.AdaptiveTargetRows && summary.effectiveTargetRows > 0 {
		ctrl.currentAdaptiveTargetRows = summary.effectiveTargetRows
	}
	pendingCount := len(ctrl.pendingSupersededRefs)
	nextGCRetryAt := ctrl.nextGCRetryAt
	lastRollupNoOpGen := ctrl.lastRollupNoOpManifestGen
	ctrl.mu.Unlock()

	gcDue := !ctrl.cfg.DisableEagerGC && pendingCount > 0 && (nextGCRetryAt.IsZero() || !now.Before(nextGCRetryAt))

	normalCompact := summary.hasMutations || summary.uncompactedParts >= ctrl.cfg.L0CompactThresholdParts
	idleTailCompact := !normalCompact && ctrl.cfg.IdleTailMerge && !writeActive &&
		(summary.recompressParts > 0 || summary.mergeableSubTargetPairs > 0)
	shouldCompact := normalCompact || idleTailCompact

	shouldConsolidateBeforeCompact := ctrl.cfg.AutoConsolidateRollups &&
		summary.hasAggregateMetadata &&
		!summary.hasMutations &&
		(summary.manifestGeneration == 0 || summary.manifestGeneration != lastRollupNoOpGen) &&
		(summary.uncoveredAggParts >= ctrl.cfg.AutoConsolidateRollupMinParts ||
			(!writeActive && (summary.uncoveredAggParts >= 2 || (summary.hasPartialRollupDelta && summary.uncoveredAggParts >= 1))))

	if !shouldCompact && !shouldConsolidateBeforeCompact && !gcDue {
		return
	}

	windowWorkers := ctrl.windowWorkersForNow(now)
	cycle := BackgroundColumnCompactionCycleStats{
		UncompactedPartsBefore: summary.uncompactedParts,
		WindowWorkers:          windowWorkers,
		IdleTailMerge:          idleTailCompact,
	}
	if ctrl.cfg.AdaptiveTargetRows {
		cycle.AdaptiveTargetRows = summary.effectiveTargetRows
	}

	if shouldCompact {
		compactStats, preempted, err := ctrl.runBackgroundCompact(summary, windowWorkers)
		if compactStats.Compacted {
			cycle.CompactStats = compactStats
			if !ctrl.cfg.DisableEagerGC && len(compactStats.SupersededRefs) > 0 {
				ctrl.appendPendingSupersededRefs(compactStats.SupersededRefs)
			}
		}
		if err != nil {
			if isBackgroundCompactionBenignCancelErr(err) || isBackgroundCompactionRetryablePreApplyErr(err) {
				if cycle.CompactStats.Compacted {
					ctrl.recordCycle(cycle)
				}
				return
			}
			cycle.Err = err
			ctrl.recordCycle(cycle)
			return
		}
		if preempted {
			if cycle.CompactStats.Compacted {
				ctrl.recordCycle(cycle)
			}
			return
		}
	}

	if ctrl.isForegroundPreempted() {
		if cycle.CompactStats.Compacted {
			ctrl.recordCycle(cycle)
		}
		return
	}

	if ctrl.cfg.AutoConsolidateRollups && summary.hasAggregateMetadata && !c.db.IsClosing() && ctrl.ctx.Err() == nil {
		runRollup := false
		if cycle.CompactStats.Compacted && cycle.CompactStats.MutationPartsAfter == 0 {
			// Compaction just published new parts: re-inspect uncovered per-part
			// aggregate metadata refs via a lock-free snapshot read so we only
			// invoke ConsolidateColumnAggregateMetadata when >= 2 uncovered parts remain.
			postSummary, postErr := c.countUncompactedL0Generations(
				ctrl.ctx,
				ctrl.cfg.TargetMergedPartRows,
				ctrl.cfg.AdaptiveTargetRows,
				"",
				true,
				false,
			)
			if postErr != nil {
				if isBackgroundCompactionBenignCancelErr(postErr) {
					if cycle.CompactStats.Compacted {
						ctrl.recordCycle(cycle)
					}
					return
				}
			} else {
				if ctrl.cfg.AdaptiveTargetRows && postSummary.effectiveTargetRows > 0 {
					ctrl.mu.Lock()
					ctrl.currentAdaptiveTargetRows = postSummary.effectiveTargetRows
					ctrl.mu.Unlock()
					cycle.AdaptiveTargetRows = postSummary.effectiveTargetRows
				}
				if !postSummary.hasMutations &&
					(postSummary.uncoveredAggParts >= 2 || (postSummary.hasPartialRollupDelta && postSummary.uncoveredAggParts >= 1)) &&
					(postSummary.manifestGeneration == 0 || postSummary.manifestGeneration != lastRollupNoOpGen) {
					runRollup = true
				}
			}
		} else if !cycle.CompactStats.Compacted && shouldConsolidateBeforeCompact {
			runRollup = true
		}

		if runRollup {
			rollupCtx, finishRollup, ok := ctrl.beginBackgroundPreemptibleOp()
			if !ok {
				if cycle.CompactStats.Compacted {
					ctrl.recordCycle(cycle)
				}
				return
			}
			rollupStats, rollupErr := c.ConsolidateColumnAggregateMetadata(rollupCtx)
			finishRollup()
			if rollupErr != nil {
				if isBackgroundCompactionBenignCancelErr(rollupErr) {
					if cycle.CompactStats.Compacted {
						ctrl.recordCycle(cycle)
					}
					return
				}
				if !isBackgroundCompactionRetryablePreApplyErr(rollupErr) && cycle.Err == nil {
					cycle.Err = rollupErr
				}
			} else {
				cycle.RollupStats = rollupStats
				if rollupStats.Published {
					ctrl.mu.Lock()
					ctrl.lastRollupNoOpManifestGen = 0
					ctrl.mu.Unlock()
					if !ctrl.cfg.DisableEagerGC && len(rollupStats.SupersededRefs) > 0 {
						ctrl.appendPendingSupersededRefs(rollupStats.SupersededRefs)
					}
				} else if rollupStats.ManifestGeneration > 0 {
					ctrl.mu.Lock()
					ctrl.lastRollupNoOpManifestGen = rollupStats.ManifestGeneration
					ctrl.mu.Unlock()
				}
			}
		}
	}

	if !ctrl.cfg.DisableEagerGC && !c.db.IsClosing() && ctrl.ctx.Err() == nil {
		candidates := ctrl.snapshotPendingSupersededRefs()
		if len(candidates) > 0 {
			gcCtx, finishGC, ok := ctrl.beginBackgroundPreemptibleOp()
			if !ok {
				if cycle.CompactStats.Compacted {
					ctrl.recordCycle(cycle)
				}
				return
			}
			gcStats, remaining, gcErr := c.reclaimSupersededColumnAssetsEager(gcCtx, candidates)
			finishGC()
			cycle.GCStats = gcStats
			if gcErr != nil && !isBackgroundCompactionBenignCancelErr(gcErr) {
				if cycle.Err == nil {
					cycle.Err = gcErr
				}
			}
			madeProgress := gcStats.SegmentsDeleted > 0 || len(remaining) < len(candidates)
			ctrl.replacePendingSupersededRefs(candidates, remaining, madeProgress)
		}
	}

	ctrl.recordCycle(cycle)
	if ctrl.cfg.OnCycleComplete != nil {
		ctrl.cfg.OnCycleComplete(cycle)
	}
}

func (ctrl *BackgroundColumnCompactionController) appendPendingSupersededRefs(refs []ColumnAssetRef) {
	if ctrl.cfg.DisableEagerGC || len(refs) == 0 {
		return
	}
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	seen := make(map[ColumnAssetRef]struct{}, len(ctrl.pendingSupersededRefs)+len(refs))
	for _, r := range ctrl.pendingSupersededRefs {
		seen[r] = struct{}{}
	}
	for _, r := range refs {
		if _, dup := seen[r]; dup {
			continue
		}
		seen[r] = struct{}{}
		ctrl.pendingSupersededRefs = append(ctrl.pendingSupersededRefs, r)
	}
	ctrl.gcNoProgressStreak = 0
	ctrl.nextGCRetryAt = time.Time{}
}

func (ctrl *BackgroundColumnCompactionController) snapshotPendingSupersededRefs() []ColumnAssetRef {
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	if len(ctrl.pendingSupersededRefs) == 0 {
		return nil
	}
	out := make([]ColumnAssetRef, len(ctrl.pendingSupersededRefs))
	copy(out, ctrl.pendingSupersededRefs)
	return out
}

func (ctrl *BackgroundColumnCompactionController) replacePendingSupersededRefs(attempted, remaining []ColumnAssetRef, madeProgress bool) {
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	attemptedSet := make(map[ColumnAssetRef]struct{}, len(attempted))
	for _, r := range attempted {
		attemptedSet[r] = struct{}{}
	}
	next := make([]ColumnAssetRef, 0, len(remaining))
	seen := make(map[ColumnAssetRef]struct{}, len(remaining))
	for _, r := range remaining {
		if _, dup := seen[r]; dup {
			continue
		}
		seen[r] = struct{}{}
		next = append(next, r)
	}
	// Preserve any newer refs appended concurrently while GC was running.
	addedNew := false
	for _, r := range ctrl.pendingSupersededRefs {
		if _, wasAttempted := attemptedSet[r]; wasAttempted {
			continue
		}
		if _, dup := seen[r]; dup {
			continue
		}
		seen[r] = struct{}{}
		next = append(next, r)
		addedNew = true
	}
	ctrl.pendingSupersededRefs = next
	if len(next) == 0 || madeProgress || addedNew {
		ctrl.gcNoProgressStreak = 0
		ctrl.nextGCRetryAt = time.Time{}
		return
	}
	ctrl.gcNoProgressStreak++
	backoff := ctrl.cfg.PollInterval
	if backoff <= 0 {
		backoff = DefaultBackgroundColumnCompactionPollInterval
	}
	shift := ctrl.gcNoProgressStreak
	if shift > 5 {
		shift = 5
	}
	backoff <<= shift
	if backoff > 5*time.Second {
		backoff = 5 * time.Second
	}
	ctrl.nextGCRetryAt = time.Now().Add(backoff)
}

func (ctrl *BackgroundColumnCompactionController) recordCycle(cycle BackgroundColumnCompactionCycleStats) {
	ctrl.mu.Lock()
	ctrl.cycles++
	if cycle.CompactStats.Compacted {
		ctrl.compactionsPerformed++
		ctrl.rowsCompacted += uint64(cycle.CompactStats.RowsCompacted)
		if cycle.IdleTailMerge {
			ctrl.idleTailMerges++
		}
	}
	if cycle.RollupStats.Published {
		ctrl.rollupConsolidations++
	}
	if cycle.GCStats.SegmentsDeleted > 0 || cycle.GCStats.SegmentsEligible > 0 || cycle.GCStats.SegmentsRetained > 0 {
		ctrl.gcRuns++
		ctrl.segmentsDeleted += uint64(cycle.GCStats.SegmentsDeleted)
		ctrl.bytesReclaimed += uint64(cycle.GCStats.BytesDeleted)
	}
	if cycle.Err != nil {
		ctrl.lastErr = cycle.Err
	}
	ctrl.mu.Unlock()
}

type columnCompactionScanSummary struct {
	uncompactedParts        int
	recompressParts         int
	mergeableSubTargetPairs int
	maxUncompactedRows      int
	totalRows               uint64
	effectiveTargetRows     int
	manifestGeneration      uint64
	hasMutations            bool
	hasAggregateMetadata    bool
	uncoveredAggParts       int
	hasPartialRollupDelta   bool
}

type typedColumnGenRowCount struct {
	gen  uint64
	rows int
}

func (c *Collection) countUncompactedL0Generations(ctx context.Context, targetRows int, adaptiveTarget bool, targetCodec ColumnStoreTypedColumnCompression, includeRollups bool, checkIdleTail bool) (columnCompactionScanSummary, error) {
	state, closeState, err := c.loadColumnStoreCompactionState(ctx)
	if closeState != nil {
		defer closeState()
	}
	if err != nil {
		return columnCompactionScanSummary{}, err
	}

	hasAggMeta := (len(state.cfg.AggregateMetadata) > 0 || state.cfg.AutoAggregateMetadata) &&
		len(state.cfg.AggregateMetadata) > 0 &&
		state.cfg.ActiveManifest != nil &&
		state.cfg.ActiveManifest.Format != columnSourceDirectoryFormatV2

	fallbackTarget := targetRows
	if adaptiveTarget {
		fallbackTarget = AdaptiveTargetMergedPartRows(0, targetRows)
	} else if fallbackTarget <= 0 {
		fallbackTarget = DefaultTargetMergedPartRows
	}

	if state.cfg.PhysicalMutationParts > 0 {
		return columnCompactionScanSummary{
			effectiveTargetRows:  fallbackTarget,
			manifestGeneration:   state.manifest.Generation,
			hasMutations:         true,
			hasAggregateMetadata: hasAggMeta,
		}, nil
	}

	var wantCompressionByCol map[string]typedcolumn.Compression
	var wantAutoProfile string
	var wantPolicyStamp typedcolumn.ColumnPartImagePolicyStamp
	wantAutoAllowZSTD := true
	wantSectionNone := false
	isAutoTarget := false
	checkCodec := false
	if targetCodec != "" && columnStoreHasTypedColumnPartOwners(state.cfg) {
		validCodec := targetCodec == TypedColumnCompressionZSTD || targetCodec == TypedColumnCompressionAuto
		if !validCodec {
			if _, parseErr := parseColumnStoreTypedColumnCompression("typed_column_compression", targetCodec); parseErr == nil {
				validCodec = true
			}
		}
		if validCodec {
			prepCfg := state.cfg.copy()
			allowCompactionZSTD := applyCompactionTypedColumnCompressionOverride(&prepCfg, targetCodec)
			effectiveGoalOff := prepCfg.BalanceProfile == CompressionBalanceOff || prepCfg.CompressionGoal == CompressionGoalOff
			isAutoTarget = !allowCompactionZSTD && !effectiveGoalOff && prepCfg.TypedColumnCompression == ColumnStoreTypedColumnCompressionAuto
			if isAutoTarget || effectiveGoalOff || allowCompactionZSTD || prepCfg.TypedColumnCompression != state.cfg.TypedColumnCompression {
				if isAutoTarget {
					profile, profErr := resolveCompactionAutoCodecProfile(prepCfg)
					if profErr != nil {
						return columnCompactionScanSummary{}, profErr
					}
					stamp, stampErr := resolveTypedColumnPolicyStamp(prepCfg)
					if stampErr != nil {
						return columnCompactionScanSummary{}, stampErr
					}
					wantAutoProfile = profile
					wantPolicyStamp = stamp
					wantAutoAllowZSTD = resolveCompactionAutoCodecAllowsZSTD(prepCfg)
				}
				fields := columnStoreTypedColumnPartFields(prepCfg)
				if len(fields) > 0 {
					sortKey, sortErr := typedColumnPartPublicationSortKey(prepCfg, fields)
					if sortErr != nil {
						return columnCompactionScanSummary{}, sortErr
					}
					adapterOpts, optErr := typedColumnPublicationAdapterOptionsFromConfigWithCompactionZSTDAndVectorIndexFields(prepCfg, typedColumnPartAssetPartID, fields, sortKey, allowCompactionZSTD, vectorIndexFieldsFromMeta(state.meta))
					if optErr != nil {
						return columnCompactionScanSummary{}, optErr
					}
					adapterOpts.DictionaryModes = typedColumnPublicationDictionaryModes(fields)
					targetCols, colErr := typedColumnAdapterColumnsForFieldsWithOptions(fields, adapterOpts)
					if colErr != nil {
						return columnCompactionScanSummary{}, colErr
					}
					wantCompressionByCol = make(map[string]typedcolumn.Compression, len(targetCols)+2)
					for _, col := range targetCols {
						wantCompressionByCol[col.Definition.Name] = col.Definition.Compression
					}
					wantCompressionByCol[typedColumnAdapterPrimaryIDColumn] = typedColumnAdapterPrimaryIDDefinition(adapterOpts).Compression
					if adapterOpts.IncludeRetainedLocator {
						wantCompressionByCol[typedColumnAdapterRetainedLocatorColumn] = typedColumnAdapterRetainedLocatorDefinition(adapterOpts).Compression
					}
					if !isAutoTarget && adapterOpts.SectionCompressionSet && adapterOpts.SectionCompression == typedcolumn.CompressionNone {
						wantSectionNone = true
					}
					checkCodec = len(wantCompressionByCol) > 0
				}
			}
		}
	}

	genRows := make(map[uint64]int)
	typedRefByGen := make(map[uint64]ColumnAssetRef)
	var livePartRows map[[2]uint64]int
	var aggPerPartByName map[string][]columnManifestAggregateMetadataSnapshot
	var existingRollups map[string]columnManifestAggregateRollupSnapshot
	scanRollups := includeRollups && hasAggMeta
	if scanRollups {
		livePartRows = make(map[[2]uint64]int)
		aggPerPartByName = make(map[string][]columnManifestAggregateMetadataSnapshot, len(state.cfg.AggregateMetadata))
		existingRollups = make(map[string]columnManifestAggregateRollupSnapshot, len(state.cfg.AggregateMetadata))
	}

	for _, rec := range state.records {
		switch {
		case bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes):
			part, err := decodeColumnManifestPartRecord(rec.value)
			if err != nil {
				return columnCompactionScanSummary{}, err
			}
			if part.PartRole == ColumnManifestPartRoleTombstone || part.PartRole == ColumnManifestPartRoleDelta {
				return columnCompactionScanSummary{
					effectiveTargetRows:  fallbackTarget,
					manifestGeneration:   state.manifest.Generation,
					hasMutations:         true,
					hasAggregateMetadata: hasAggMeta,
				}, nil
			}
			if scanRollups {
				livePartRows[[2]uint64{part.AssetRef.Generation, part.AssetRef.PartID}] = part.Rows
			}
			if part.AssetRef.Kind == ColumnAssetKindTCS1PartImage {
				genRows[part.AssetRef.Generation] += part.Rows
			} else if part.AssetRef.Kind == ColumnAssetKindTCS1TypedColumnPart && part.AssetRef.PartID == typedColumnPartAssetPartID {
				typedRefByGen[part.AssetRef.Generation] = part.AssetRef
			}
		case scanRollups && bytes.HasPrefix(rec.key, columnManifestAggregateMetadataRecordPrefixBytes):
			part, err := decodeColumnManifestPartRecord(rec.value)
			if err != nil {
				return columnCompactionScanSummary{}, err
			}
			if part.Reason != "" {
				aggPerPartByName[part.Reason] = append(aggPerPartByName[part.Reason], columnManifestAggregateMetadataSnapshot{
					AssetRef: part.AssetRef,
					Name:     part.Reason,
					Rows:     part.Rows,
					Bytes:    part.Bytes,
				})
			}
		case scanRollups && bytes.HasPrefix(rec.key, columnManifestAggregateRollupRecordPrefixBytes):
			rollup, err := decodeColumnManifestAggregateRollupRecord(rec.key, rec.value)
			if err != nil {
				return columnCompactionScanSummary{}, err
			}
			existingRollups[rollup.Name] = rollup
		}
	}

	// Pass 1 over genRows: compute total live rows and derive effectiveTarget.
	var totalRows uint64
	for _, rows := range genRows {
		if rows > 0 {
			totalRows += uint64(rows)
		}
	}
	effectiveTarget := targetRows
	if adaptiveTarget {
		effectiveTarget = AdaptiveTargetMergedPartRows(totalRows, targetRows)
	} else if effectiveTarget <= 0 {
		effectiveTarget = DefaultTargetMergedPartRows
	}

	var readCache columnPhysicalAssetReadCache
	var readCacheOpen bool
	defer func() {
		if readCacheOpen {
			_ = readCache.close()
		}
	}()
	checkPartNeedsRecompress := func(gen uint64) (bool, error) {
		ref, ok := typedRefByGen[gen]
		if !ok {
			return false, nil
		}
		if !readCacheOpen {
			var openErr error
			readCache, openErr = newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, ColumnAssetReadIntegrityVerify)
			if openErr != nil {
				return false, openErr
			}
			readCache.setCipherBound(resolveHandleColumnAssetCipher(c.db))
			readCache.operationLocal = c.nativeOperationLocalReads
			readCacheOpen = true
		}
		return typedColumnPartNeedsCodecRecompress(&readCache, ref, wantCompressionByCol, isAutoTarget, wantAutoProfile, wantPolicyStamp, wantAutoAllowZSTD, wantSectionNone)
	}

	// Pass 2 over genRows: count sub-target parts and oversized parts needing
	// codec recompression against effectiveTarget.
	uncompacted := 0
	recompressParts := 0
	maxUncompactedRows := 0
	var subTargetGens []typedColumnGenRowCount
	for gen, rows := range genRows {
		if rows <= 0 {
			continue
		}
		if rows < effectiveTarget {
			uncompacted++
			if rows > maxUncompactedRows {
				maxUncompactedRows = rows
			}
			subTargetGens = append(subTargetGens, typedColumnGenRowCount{gen: gen, rows: rows})
			continue
		}
		if checkCodec {
			needsRecomp, err := checkPartNeedsRecompress(gen)
			if err != nil {
				return columnCompactionScanSummary{}, err
			}
			if needsRecomp {
				uncompacted++
				recompressParts++
				if rows > maxUncompactedRows {
					maxUncompactedRows = rows
				}
			}
		}
	}

	mergeableSubTargetPairs := 0
	if len(subTargetGens) >= 2 {
		sort.Slice(subTargetGens, func(i, j int) bool { return subTargetGens[i].gen < subTargetGens[j].gen })
		for i := 0; i+1 < len(subTargetGens); i++ {
			if subTargetGens[i].rows+subTargetGens[i+1].rows <= effectiveTarget {
				mergeableSubTargetPairs++
			}
		}
	}
	if checkIdleTail && checkCodec && recompressParts == 0 && mergeableSubTargetPairs == 0 && len(subTargetGens) > 0 {
		for _, cand := range subTargetGens {
			needsRecomp, err := checkPartNeedsRecompress(cand.gen)
			if err != nil {
				return columnCompactionScanSummary{}, err
			}
			if needsRecomp {
				recompressParts++
				break
			}
		}
	}

	uncoveredAggParts := 0
	hasPartialRollupDelta := false
	if scanRollups {
		for _, agg := range state.cfg.AggregateMetadata {
			perPart := aggPerPartByName[agg.Name]
			if len(perPart) < 2 {
				continue
			}
			for i := range perPart {
				if rows, ok := livePartRows[[2]uint64{perPart[i].AssetRef.Generation, perPart[i].AssetRef.PartID}]; ok {
					perPart[i].Rows = rows
				}
			}
			uncovered := len(perPart)
			if rollup, ok := existingRollups[agg.Name]; ok && rollup.CoveredGeneration > 0 && rollup.CoveredGeneration <= state.manifest.Generation {
				covered, delta, coveredRows, partOK := partitionColumnAggregateMetadataForRollup(perPart, rollup.CoveredGeneration)
				if partOK &&
					uint64(len(covered)) == rollup.CoveredPartCount &&
					coveredRows == rollup.CoveredRows &&
					columnAggregateRollupCoveredPartsDigest(covered) == rollup.CoveredPartsDigest {
					uncovered = len(delta)
					if uncovered > 0 {
						hasPartialRollupDelta = true
					}
				}
			}
			if uncovered > uncoveredAggParts {
				uncoveredAggParts = uncovered
			}
		}
	}

	return columnCompactionScanSummary{
		uncompactedParts:        uncompacted,
		recompressParts:         recompressParts,
		mergeableSubTargetPairs: mergeableSubTargetPairs,
		maxUncompactedRows:      maxUncompactedRows,
		totalRows:               totalRows,
		effectiveTargetRows:     effectiveTarget,
		manifestGeneration:      state.manifest.Generation,
		hasMutations:            false,
		hasAggregateMetadata:    hasAggMeta,
		uncoveredAggParts:       uncoveredAggParts,
		hasPartialRollupDelta:   hasPartialRollupDelta,
	}, nil
}

func typedColumnPartNeedsCodecRecompress(readCache *columnPhysicalAssetReadCache, ref ColumnAssetRef, wantByCol map[string]typedcolumn.Compression, isAutoTarget bool, wantAutoProfile string, wantPolicyStamp typedcolumn.ColumnPartImagePolicyStamp, wantAutoAllowZSTD bool, wantSectionNone bool) (bool, error) {
	if len(wantByCol) == 0 && !isAutoTarget {
		return false, nil
	}
	header, err := readCache.readRange(ref, 0, typedcolumn.ColumnPartImageManifestHeaderBytes)
	if err != nil {
		return false, err
	}
	manifestBytes, err := typedcolumn.ColumnPartImageManifestLength(header)
	if err != nil {
		return false, err
	}
	logicalLen := int(ref.Length)
	if columnAssetIsEncryptedOnDisk(readCache.rootDir, ref) {
		logicalLen = int(ref.Length - columnAssetEncryptedOverhead)
	}
	if manifestBytes > logicalLen {
		return false, fmt.Errorf("collections: typed-column part manifest bytes=%d exceed ref length=%d", manifestBytes, logicalLen)
	}
	manifest := header
	if manifestBytes > len(header) {
		manifest, err = readCache.readRange(ref, 0, int64(manifestBytes))
		if err != nil {
			return false, err
		}
	}
	image, err := typedcolumn.ParseColumnPartImageManifest(manifest, logicalLen)
	if err != nil {
		return false, err
	}
	if isAutoTarget && (wantPolicyStamp.Present || wantAutoProfile != "") && !typedColumnPartPolicyStampMatches(image, wantPolicyStamp, wantAutoProfile) {
		return true, nil
	}
	for _, section := range image.Sections {
		if isAutoTarget && !wantAutoAllowZSTD && section.Compression == typedcolumn.CompressionZSTD {
			return true, nil
		}
		if !isAutoTarget && wantSectionNone &&
			section.Kind != typedcolumn.ColumnPartImageSectionColumnData &&
			section.Compression != typedcolumn.CompressionNone {
			return true, nil
		}
		if section.Kind != typedcolumn.ColumnPartImageSectionColumnData {
			continue
		}
		want, ok := wantByCol[section.Column]
		if !ok {
			continue
		}
		if isAutoTarget {
			switch section.Compression {
			case typedcolumn.CompressionNone, typedcolumn.CompressionMinLZ:
				continue
			case typedcolumn.CompressionZSTD:
				if !wantAutoAllowZSTD {
					return true, nil
				}
				continue
			default:
				return true, nil
			}
		}
		if section.Compression != want {
			return true, nil
		}
	}
	return false, nil
}

// ReclaimSupersededColumnAssets eagerly reclaims superseded column-asset
// segments produced by a column-store compaction (such as SQL
// COPY ... (COMPACT true) or COMPACT TABLE). It evacuates any mixed segments,
// converges the durable fallback root slot so unpinned superseded segments
// become immediately reclaimable, and runs ColumnAssetGC.
//
// On native semantic collections or platforms where stable relative namespace
// persistence is unsupported, it degrades gracefully and returns (stats, nil).
// Transient plan-staleness contention (ErrColumnAssetGCPlanStale or
// ErrRecoverableRootSetStale) is also treated as non-fatal and returns
// (stats, nil).
func (c *Collection) ReclaimSupersededColumnAssets(ctx context.Context, candidates []ColumnAssetRef) (ColumnAssetGCStats, error) {
	if c == nil {
		return ColumnAssetGCStats{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ColumnAssetGCStats{}, err
	}
	if len(candidates) == 0 || c.nativeJSON != nil {
		return ColumnAssetGCStats{}, nil
	}
	if c.db == nil {
		return ColumnAssetGCStats{}, errCollectionDBNil
	}
	gcStats, _, err := c.reclaimSupersededColumnAssetsEager(ctx, candidates)
	if err != nil {
		if errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) ||
			isColumnAssetGCStalePlanError(err) {
			return gcStats, nil
		}
		return gcStats, err
	}
	return gcStats, nil
}

const (
	// columnAssetEagerGCMaxStalePlanRetries bounds fresh-plan GC retries inside
	// reclaimSupersededColumnAssetsEager when a concurrent checkpoint or root
	// publication advances mid-delete loop (for example during post-COPY
	// compaction reclamation).
	columnAssetEagerGCMaxStalePlanRetries = 4
	// columnAssetEagerFallbackAdvanceAttempts bounds retries of
	// AdvanceColumnAssetDurableFallback on explicitly transient contention errors
	// so a concurrent maintenance/checkpoint tick does not leave the durable
	// fallback root pinned at the pre-compaction manifest.
	columnAssetEagerFallbackAdvanceAttempts = 3
)

func isTransientDurableFallbackAdvanceErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, backenddb.ErrClosed) ||
		errors.Is(err, backenddb.ErrReadOnly) ||
		errors.Is(err, backenddb.ErrRecoveryRequired) ||
		errors.Is(err, backenddb.ErrCommandWALContextMissingFrame) ||
		errors.Is(err, ErrRecoveryRequired) {
		return false
	}
	return isTransientDurableFallbackAdvanceTree(err, errors.Is(err, backenddb.ErrRecoverableRootSetStale))
}

func isTransientDurableFallbackAdvanceTree(err error, allowInvalidCandidate bool) bool {
	if err == nil {
		return false
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		errs := multi.Unwrap()
		if len(errs) == 0 {
			return false
		}
		hasNonNil := false
		for _, sub := range errs {
			if sub == nil {
				continue
			}
			hasNonNil = true
			if !isTransientDurableFallbackAdvanceTree(sub, allowInvalidCandidate) {
				return false
			}
		}
		return hasNonNil
	}
	if wrapped := errors.Unwrap(err); wrapped != nil && containsJoinedError(wrapped) {
		return isTransientDurableFallbackAdvanceTree(wrapped, allowInvalidCandidate)
	}
	if errors.Is(err, ErrColumnAssetGCPlanStale) ||
		errors.Is(err, backenddb.ErrRecoverableRootSetStale) ||
		errors.Is(err, ErrConcurrentMutation) ||
		errors.Is(err, backenddb.ErrDurableWALCleanupProofStale) {
		return true
	}
	if allowInvalidCandidate && errors.Is(err, rootpublication.ErrInvalidCandidate) {
		return true
	}
	return false
}

func (c *Collection) reclaimSupersededColumnAssetsEager(ctx context.Context, candidates []ColumnAssetRef) (ColumnAssetGCStats, []ColumnAssetRef, error) {
	if len(candidates) == 0 {
		return ColumnAssetGCStats{}, nil, nil
	}
	allCandidates := append([]ColumnAssetRef(nil), candidates...)

	// Evacuate any mixed segments holding both live and superseded refs so
	// superseded .tca segments become wholly reclaimable.
	rwStats, rwErr := c.ColumnAssetRewrite(ctx, ColumnAssetRewriteOptions{
		CandidateRefs: allCandidates,
	})
	if errors.Is(rwErr, ErrColumnAssetReachabilityIncomplete) && c.nativeJSON == nil && ordinaryColumnStableAuthorityEnabled() {
		// When a candidate segment also contains untracked dead prefix bytes
		// (or an older candidate segment was already unlinked), evacuate live
		// refs out of unknown/mixed segments without injecting stale candidates.
		rwStats, rwErr = c.columnAssetRewriteWithOptions(ctx, columnAssetRewriteOptions{
			evacuateUnknownSegments: true,
		})
	}
	if rwErr != nil && (errors.Is(rwErr, context.Canceled) || errors.Is(rwErr, context.DeadlineExceeded) || errors.Is(rwErr, backenddb.ErrClosed)) {
		return ColumnAssetGCStats{}, allCandidates, rwErr
	}
	if rwErr == nil && len(rwStats.SupersededRefs) > 0 {
		allCandidates = append(allCandidates, rwStats.SupersededRefs...)
	}

	// Converge the fallback durable root slot so unpinned superseded segments
	// are eligible for immediate reclamation rather than waiting on a future write.
	if c.db != nil {
		if c.db.CommandWALEnabled() {
			_ = c.db.CheckpointAndConvergeCommandWAL()
		}
		for attempt := 0; attempt < columnAssetEagerFallbackAdvanceAttempts; attempt++ {
			err := c.AdvanceColumnAssetDurableFallback(ctx)
			if err == nil {
				break
			}
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, backenddb.ErrClosed) {
				return ColumnAssetGCStats{}, allCandidates, err
			}
			if !isTransientDurableFallbackAdvanceErr(err) {
				break
			}
			if attempt+1 < columnAssetEagerFallbackAdvanceAttempts {
				if waitErr := waitColumnAssetGCStaleRetryBackoff(ctx, attempt); waitErr != nil {
					return ColumnAssetGCStats{}, allCandidates, waitErr
				}
			}
		}
	}

	if !rootpublication.StableRelativeNamespaceSupported() {
		dryStats, err := c.ColumnAssetGC(ctx, ColumnAssetGCOptions{
			DryRun:        true,
			CandidateRefs: allCandidates,
		})
		if errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) {
			return dryStats, nil, nil
		}
		return dryStats, nil, err
	}

	gcStats, err := c.ColumnAssetGC(ctx, ColumnAssetGCOptions{
		SegmentDetails:      true,
		CandidateRefs:       allCandidates,
		MaxStalePlanRetries: columnAssetEagerGCMaxStalePlanRetries,
	})
	if errors.Is(err, ErrColumnAssetReachabilityIncomplete) && len(allCandidates) > 0 &&
		gcStats.Plan.Sources.PinnedRefs == 0 &&
		!c.columnAssetReachabilityOlderSnapshotPinned(gcStats.Plan.PlanCommitSeq) {
		// After durable fallback advances and no older snapshot predates the
		// compacted manifest, unreferenced whole segments (including evacuated
		// shared segments with untracked dead prefixes) are reclaimable without
		// injecting partial CandidateRefs ranges.
		prevStats := gcStats
		fallbackStats, fallbackErr := c.ColumnAssetGC(ctx, ColumnAssetGCOptions{
			SegmentDetails:      true,
			MaxStalePlanRetries: columnAssetEagerGCMaxStalePlanRetries,
		})
		gcStats = mergeColumnAssetGCPassStats(prevStats, prevStats.SegmentsDeleted, prevStats.BytesDeleted, fallbackStats)
		err = fallbackErr
	}
	if err != nil {
		if isColumnAssetGCStalePlanError(err) {
			// Concurrent writer or reader changed the frontier; retry next cycle.
			return gcStats, allCandidates, nil
		}
		if errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) {
			return gcStats, nil, nil
		}
		return gcStats, allCandidates, err
	}

	// Retain only candidates whose segment is still on disk and could become
	// reclaimable later (e.g. pinned by an active reader snapshot or not yet
	// deleted). Drop already-deleted (missing), remote-immutable, reclaimed, or
	// unpinned 100%-live segments so background GC never spins once converged.
	olderSnapshotPinned := c.columnAssetReachabilityOlderSnapshotPinned(gcStats.Plan.PlanCommitSeq)
	hasActivePins := gcStats.Plan.Sources.PinnedRefs > 0 || olderSnapshotPinned
	retainedFileIDs := make(map[uint32]struct{})
	for _, seg := range gcStats.Plan.SegmentEntries {
		switch seg.Status {
		case ColumnAssetReachabilitySegmentMissing, ColumnAssetReachabilitySegmentRemoteImmutable:
			continue
		case ColumnAssetReachabilitySegmentReclaimable:
			if gcStats.SegmentsDeleted >= gcStats.SegmentsEligible {
				continue
			}
		case ColumnAssetReachabilitySegmentProtected:
			if !hasActivePins && seg.ReclaimableBytes == 0 {
				continue
			}
		}
		retainedFileIDs[seg.FileID] = struct{}{}
	}
	var remaining []ColumnAssetRef
	for _, ref := range allCandidates {
		if _, stillOnDisk := retainedFileIDs[ref.FileID]; stillOnDisk {
			remaining = append(remaining, ref)
		}
	}
	return gcStats, remaining, nil
}
