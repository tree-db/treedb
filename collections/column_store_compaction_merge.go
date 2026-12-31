package collections

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"runtime"
	"runtime/debug"
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/storagemaintenance"
	"treedb.dev/internal/typedcolumn"
)

// DefaultTargetMergedPartRows is the default row budget per merged generation
// when ColumnStoreCompact runs with MergeInsertOnlyParts enabled.
const DefaultTargetMergedPartRows = 128000

// DefaultMaxInsertOnlyMergeWindowsPerCommit is the default maximum number of
// insert-only merge windows committed in a single root-publication wave.
const DefaultMaxInsertOnlyMergeWindowsPerCommit = 32

// maxInsertOnlyMergeWavePreparedBytes bounds the base prepared asset bytes
// accumulated in a single serial commit wave before publishing atomically.
const maxInsertOnlyMergeWavePreparedBytes = 512 << 20

// maxInsertOnlyMergeParallelWavePreparedBytes caps the scaled prepared disk
// asset bytes accumulated in a parallel multi-window commit wave.
const maxInsertOnlyMergeParallelWavePreparedBytes = 4 << 30

// maxInsertOnlyMergeWaveLocatorBytes bounds the in-memory non-range primary row
// locator documents retained across a single commit wave.
const maxInsertOnlyMergeWaveLocatorBytes = 512 << 20

// columnPrimaryRowLocatorDocSize is the per-row struct size of a retained
// non-range primary row locator document.
const columnPrimaryRowLocatorDocSize = int64(unsafe.Sizeof(columnWriteDocument{}))

// insertOnlyMergeWaveDiskBytesOverride allows tests to override the per-wave
// prepared disk asset byte budget without writing 512 MiB+ of fixture assets.
var insertOnlyMergeWaveDiskBytesOverride atomic.Int64

// insertOnlyMergeWaveLocatorBytesOverride allows tests to override the per-wave
// non-range locator byte budget without allocating 512 MiB of fixture rows.
var insertOnlyMergeWaveLocatorBytesOverride atomic.Int64

func insertOnlyMergeWaveLocatorBudgetBytes() int64 {
	if override := insertOnlyMergeWaveLocatorBytesOverride.Load(); override > 0 {
		return override
	}
	return maxInsertOnlyMergeWaveLocatorBytes
}

// defaultInsertOnlyMergeWindowMemoryBudgetBytes is the fallback working-set
// memory budget when neither host RAM nor GOMEMLIMIT is available.
const defaultInsertOnlyMergeWindowMemoryBudgetBytes = 4 << 30

// minAutoInsertOnlyMergeWindowMemoryBudgetBytes floors the auto-derived working
// set budget (explicit WindowMemoryBudgetBytes > 0 bypasses this floor).
const minAutoInsertOnlyMergeWindowMemoryBudgetBytes = 256 << 20

// minInsertOnlyMergeWindowEstimateBytes floors per-window working-set memory
// estimates so small windows do not divide by zero.
const minInsertOnlyMergeWindowEstimateBytes = 8 << 20

const maxInsertOnlyMergePublishRetries = 4

type insertOnlyMergeCandidate struct {
	generation uint64
	rows       int
	inputBytes int64
	recompress bool
}

func planInsertOnlyCompactionMergeWindows(records []columnManifestRecord, targetRows int, forceRecompress bool) ([][]uint64, bool, error) {
	return planInsertOnlyCompactionMergeWindowsWithRecompress(records, targetRows, forceRecompress, nil)
}

func planInsertOnlyCompactionMergeWindowsWithRecompress(
	records []columnManifestRecord,
	targetRows int,
	forceRecompress bool,
	needsRecompress func(gen uint64) (bool, error),
) ([][]uint64, bool, error) {
	return planInsertOnlyCompactionMergeWindowsWithRecompressAndBudget(records, targetRows, forceRecompress, needsRecompress, 0, nil)
}

func planInsertOnlyCompactionMergeWindowsWithRecompressAndBudget(
	records []columnManifestRecord,
	targetRows int,
	forceRecompress bool,
	needsRecompress func(gen uint64) (bool, error),
	maxWindowMemBytes int64,
	estimateWindowMem func(rows int, inputAssetBytes int64) int64,
) ([][]uint64, bool, error) {
	windows, blocked, hasMut, err := planInsertOnlyCompactionMergeWindowsWithBlocked(records, targetRows, forceRecompress, needsRecompress, maxWindowMemBytes, estimateWindowMem)
	if err != nil || hasMut {
		return nil, hasMut, err
	}
	if len(blocked) > 0 {
		return nil, false, formatInsertOnlyBlockedRecompressError(blocked, maxWindowMemBytes)
	}
	return windows, false, nil
}

var errInsertOnlyRecompressBlocked = errors.New("collections: insert-only recompression singleton exceeds window memory budget")

func formatInsertOnlyBlockedRecompressError(blocked []uint64, maxWindowMemBytes int64) error {
	return fmt.Errorf("%w: generation(s)=%v exceed %d bytes", errInsertOnlyRecompressBlocked, blocked, maxWindowMemBytes)
}

func planInsertOnlyCompactionMergeWindowsWithBlocked(
	records []columnManifestRecord,
	targetRows int,
	forceRecompress bool,
	needsRecompress func(gen uint64) (bool, error),
	maxWindowMemBytes int64,
	estimateWindowMem func(rows int, inputAssetBytes int64) int64,
) ([][]uint64, []uint64, bool, error) {
	if targetRows <= 0 {
		targetRows = DefaultTargetMergedPartRows
	}
	genRows := make(map[uint64]int)
	genInputBytes := make(map[uint64]int64)
	hasMutation := false
	for _, rec := range records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			return nil, nil, false, err
		}
		if part.PartRole == ColumnManifestPartRoleTombstone || part.PartRole == ColumnManifestPartRoleDelta {
			hasMutation = true
			break
		}
		switch part.AssetRef.Kind {
		case ColumnAssetKindTCS1PartImage:
			genRows[part.AssetRef.Generation] += part.Rows
			if part.AssetRef.Length > 0 {
				genInputBytes[part.AssetRef.Generation] = saturatingAddNonNegativeInt64(genInputBytes[part.AssetRef.Generation], part.AssetRef.Length)
			}
		case ColumnAssetKindTCS1TypedColumnPart:
			if part.AssetRef.Length > 0 {
				genInputBytes[part.AssetRef.Generation] = saturatingAddNonNegativeInt64(genInputBytes[part.AssetRef.Generation], part.AssetRef.Length)
			}
		}
	}
	if hasMutation {
		return nil, nil, true, nil
	}
	gens := make([]uint64, 0, len(genRows))
	for gen := range genRows {
		gens = append(gens, gen)
	}
	sort.Slice(gens, func(i, j int) bool { return gens[i] < gens[j] })

	candidates := make([]insertOnlyMergeCandidate, 0, len(gens))
	for _, gen := range gens {
		rows := genRows[gen]
		if rows <= 0 || rows > targetRows {
			continue
		}
		recompress := forceRecompress
		if recompress && needsRecompress != nil {
			var err error
			recompress, err = needsRecompress(gen)
			if err != nil {
				return nil, nil, false, err
			}
		}
		if rows < targetRows || (recompress && rows <= targetRows) {
			candidates = append(candidates, insertOnlyMergeCandidate{
				generation: gen,
				rows:       rows,
				inputBytes: genInputBytes[gen],
				recompress: recompress,
			})
		}
	}
	var windows [][]uint64
	var blockedRecompress []uint64
	var cur []uint64
	curRows := 0
	var curInputBytes int64
	curNeedsRecompress := false
	flush := func() {
		if len(cur) >= 2 || (curNeedsRecompress && len(cur) >= 1) {
			windows = append(windows, cur)
		}
		cur = nil
		curRows = 0
		curInputBytes = 0
		curNeedsRecompress = false
	}
	for _, cand := range candidates {
		if maxWindowMemBytes > 0 && estimateWindowMem != nil && len(cur) == 0 && estimateWindowMem(cand.rows, cand.inputBytes) > maxWindowMemBytes {
			if cand.recompress {
				blockedRecompress = append(blockedRecompress, cand.generation)
			}
			continue
		}
		nextRows := curRows + cand.rows
		nextInputBytes := saturatingAddNonNegativeInt64(curInputBytes, cand.inputBytes)
		exceedsRows := nextRows > targetRows
		exceedsMem := maxWindowMemBytes > 0 && estimateWindowMem != nil && estimateWindowMem(nextRows, nextInputBytes) > maxWindowMemBytes
		if len(cur) > 0 && (exceedsRows || exceedsMem) {
			flush()
			if maxWindowMemBytes > 0 && estimateWindowMem != nil && estimateWindowMem(cand.rows, cand.inputBytes) > maxWindowMemBytes {
				if cand.recompress {
					blockedRecompress = append(blockedRecompress, cand.generation)
				}
				continue
			}
		}
		cur = append(cur, cand.generation)
		curRows += cand.rows
		curInputBytes = saturatingAddNonNegativeInt64(curInputBytes, cand.inputBytes)
		if cand.recompress {
			curNeedsRecompress = true
		}
		if curRows >= targetRows || (maxWindowMemBytes > 0 && estimateWindowMem != nil && estimateWindowMem(curRows, curInputBytes) >= maxWindowMemBytes) {
			flush()
		}
	}
	flush()
	return windows, blockedRecompress, false, nil
}

func estimateInsertOnlyDeclaredWindowMemoryBytes(rows, numCols int, inputAssetBytes int64) int64 {
	if rows <= 0 {
		return 0
	}
	colValSize := int64(unsafe.Sizeof(columnDeclaredValue{}))
	rowStructSize := int64(unsafe.Sizeof(columnDeclaredRow{}))
	slabsBytes := saturatingMulNonNegativeInt64(saturatingMulNonNegativeInt64(int64(rows), int64(numCols)), colValSize)
	rowSliceBytes := saturatingMulNonNegativeInt64(int64(rows), rowStructSize)
	payloadBytes := saturatingMulNonNegativeInt64(inputAssetBytes, 4)
	if floor := saturatingMulNonNegativeInt64(int64(rows), 128); payloadBytes < floor {
		payloadBytes = floor
	}
	return saturatingAddNonNegativeInt64(saturatingAddNonNegativeInt64(slabsBytes, rowSliceBytes), payloadBytes)
}

func estimateInsertOnlyCompactBucketWindowMemoryBytes(rows int, cols []ColumnStoreColumn, inputAssetBytes int64) int64 {
	if rows <= 0 {
		return 0
	}
	rowBytes := saturatingMulNonNegativeInt64(int64(rows), estimateGlobalSortAutoTargetRowWorkingBytes(cols))
	assetBytes := saturatingMulNonNegativeInt64(inputAssetBytes, 3)
	return saturatingAddNonNegativeInt64(rowBytes, assetBytes)
}

func resolveInsertOnlyAutoWindowPlanParamsWithInputs(
	totalRows int,
	cols []ColumnStoreColumn,
	useCompactBucketMerge bool,
	explicitWindowMemBudget int64,
	rawAutoTotalBudget int64,
) (targetRows int, maxWindowMemBytes int64, estimateWindowMem func(rows int, inputAssetBytes int64) int64) {
	windowMemBudget := explicitWindowMemBudget
	if windowMemBudget <= 0 {
		windowMemBudget = rawAutoTotalBudget
	}
	if !useCompactBucketMerge {
		// Fallback insert-only merges materialize full columnDeclaredValue slabs
		// and cannot split an oversized window even with 1 worker. Retain the
		// conservative DefaultTargetMergedPartRows cap and bound each automatic
		// window by the declared-row materializer estimate against the budget.
		numCols := len(cols)
		return DefaultTargetMergedPartRows, windowMemBudget, func(rows int, inputAssetBytes int64) int64 {
			return estimateInsertOnlyDeclaredWindowMemoryBytes(rows, numCols, inputAssetBytes)
		}
	}
	targetRows = resolveAutoTargetMergedPartRowsWithInputs(totalRows, cols, explicitWindowMemBudget, rawAutoTotalBudget)
	return targetRows, windowMemBudget, func(rows int, inputAssetBytes int64) int64 {
		return estimateInsertOnlyCompactBucketWindowMemoryBytes(rows, cols, inputAssetBytes)
	}
}

func (c *Collection) planInsertOnlyCompactionMergeWindowsForState(state columnStoreCompactionState, opts ColumnStoreCompactOptions) ([][]uint64, bool, error) {
	windows, blocked, hasMut, err := c.planInsertOnlyCompactionMergeWindowsForStateWithBlocked(state, opts)
	if err != nil || hasMut {
		return nil, hasMut, err
	}
	if len(blocked) > 0 {
		maxMem := opts.WindowMemoryBudgetBytes
		if maxMem <= 0 {
			maxMem = resolveGlobalSortRawAutoTotalBudgetBytes()
		}
		return nil, false, formatInsertOnlyBlockedRecompressError(blocked, maxMem)
	}
	return windows, false, nil
}

func (c *Collection) planInsertOnlyCompactionMergeWindowsForStateWithBlocked(state columnStoreCompactionState, opts ColumnStoreCompactOptions) ([][]uint64, []uint64, bool, error) {
	targetRows := opts.TargetMergedPartRows
	var maxWindowMemBytes int64
	var estimateWindowMem func(rows int, inputAssetBytes int64) int64
	if targetRows <= 0 {
		totalRows := 0
		for _, rec := range state.records {
			if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
				continue
			}
			part, err := decodeColumnManifestPartRecord(rec.value)
			if err != nil {
				return nil, nil, false, err
			}
			if part.AssetRef.Kind == ColumnAssetKindTCS1PartImage && part.Rows > 0 {
				if totalRows > math.MaxInt-part.Rows {
					totalRows = math.MaxInt
				} else {
					totalRows += part.Rows
				}
			}
		}
		useCompactBucketMerge := false
		if len(state.cfg.AggregateMetadata) == 0 && columnStoreHasTypedColumnPartOwners(state.cfg) {
			if _, expectedRowCols, _, routeErr := state.buildInsertOnlyColumnRoutes(); routeErr == nil && expectedRowCols == 0 {
				useCompactBucketMerge = true
			}
		}
		var rawAutoTotalBudget int64
		if opts.WindowMemoryBudgetBytes <= 0 {
			rawAutoTotalBudget = resolveGlobalSortRawAutoTotalBudgetBytes()
		}
		targetRows, maxWindowMemBytes, estimateWindowMem = resolveInsertOnlyAutoWindowPlanParamsWithInputs(
			totalRows,
			state.cfg.Columns,
			useCompactBucketMerge,
			opts.WindowMemoryBudgetBytes,
			rawAutoTotalBudget,
		)
	}
	plan := resolveCompactionCompressionPlan(state.cfg, opts)
	if !plan.forceRecompress || !columnStoreHasTypedColumnPartOwners(state.cfg) {
		return planInsertOnlyCompactionMergeWindowsWithBlocked(state.records, targetRows, false, nil, maxWindowMemBytes, estimateWindowMem)
	}
	prepCfg := plan.prepCfg
	allowCompactionZSTD := plan.allowCompactionZSTD
	isAutoTarget := plan.isAutoTarget
	var wantAutoProfile string
	var wantPolicyStamp typedcolumn.ColumnPartImagePolicyStamp
	wantAutoAllowZSTD := true
	if isAutoTarget {
		profile, err := resolveCompactionAutoCodecProfile(prepCfg)
		if err != nil {
			return nil, nil, false, err
		}
		stamp, err := resolveTypedColumnPolicyStamp(prepCfg)
		if err != nil {
			return nil, nil, false, err
		}
		wantAutoProfile = profile
		wantPolicyStamp = stamp
		wantAutoAllowZSTD = resolveCompactionAutoCodecAllowsZSTD(prepCfg)
	}
	fields := columnStoreTypedColumnPartFields(prepCfg)
	if len(fields) == 0 {
		return planInsertOnlyCompactionMergeWindowsWithBlocked(state.records, targetRows, false, nil, maxWindowMemBytes, estimateWindowMem)
	}
	sortKey, err := typedColumnPartPublicationSortKey(prepCfg, fields)
	if err != nil {
		return nil, nil, false, err
	}
	adapterOpts, err := typedColumnPublicationAdapterOptionsFromConfigWithCompactionZSTDAndVectorIndexFields(prepCfg, typedColumnPartAssetPartID, fields, sortKey, allowCompactionZSTD, vectorIndexFieldsFromMeta(state.meta))
	if err != nil {
		return nil, nil, false, err
	}
	adapterOpts.DictionaryModes = typedColumnPublicationDictionaryModes(fields)
	targetCols, err := typedColumnAdapterColumnsForFieldsWithOptions(fields, adapterOpts)
	if err != nil {
		return nil, nil, false, err
	}
	wantCompressionByCol := make(map[string]typedcolumn.Compression, len(targetCols)+2)
	for _, col := range targetCols {
		wantCompressionByCol[col.Definition.Name] = col.Definition.Compression
	}
	wantCompressionByCol[typedColumnAdapterPrimaryIDColumn] = typedColumnAdapterPrimaryIDDefinition(adapterOpts).Compression
	if adapterOpts.IncludeRetainedLocator {
		wantCompressionByCol[typedColumnAdapterRetainedLocatorColumn] = typedColumnAdapterRetainedLocatorDefinition(adapterOpts).Compression
	}
	typedPartRefByGen := make(map[uint64]ColumnAssetRef)
	for _, rec := range state.records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			return nil, nil, false, err
		}
		if part.AssetRef.Kind == ColumnAssetKindTCS1TypedColumnPart && part.AssetRef.PartID == typedColumnPartAssetPartID {
			typedPartRefByGen[part.AssetRef.Generation] = part.AssetRef
		}
	}
	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, opts.ReadIntegrity)
	if err != nil {
		return nil, nil, false, err
	}
	readCache.setCipherBound(resolveHandleColumnAssetCipher(c.db))
	readCache.operationLocal = c.nativeOperationLocalReads
	defer func() { _ = readCache.close() }()

	needsRecompress := func(gen uint64) (bool, error) {
		ref, ok := typedPartRefByGen[gen]
		if !ok {
			return false, nil
		}
		image, err := readTypedColumnPartImageManifestForCompaction(&readCache, ref)
		if err != nil {
			return false, err
		}
		if isAutoTarget && !typedColumnPartPolicyStampMatches(image, wantPolicyStamp, wantAutoProfile) {
			// Upgrade L0 parts (and untagged legacy parts) to the target L1
			// TCIM policy stamp once; converged parts share wantPolicyStamp
			// and skip recompaction cleanly.
			return true, nil
		}
		for _, section := range image.Sections {
			if isAutoTarget && !wantAutoAllowZSTD && section.Compression == typedcolumn.CompressionZSTD {
				// MinLZ-only goals (e.g. CompressionGoalReadLatency) must rewrite
				// any ZSTD-compressed section, including auxiliary sections
				// (dictionaries, row locators, pruning metadata).
				return true, nil
			}
			if !isAutoTarget && adapterOpts.SectionCompressionSet &&
				adapterOpts.SectionCompression == typedcolumn.CompressionNone &&
				section.Kind != typedcolumn.ColumnPartImageSectionColumnData &&
				section.Compression != typedcolumn.CompressionNone {
				return true, nil
			}
			if section.Kind != typedcolumn.ColumnPartImageSectionColumnData {
				continue
			}
			wantComp, ok := wantCompressionByCol[section.Column]
			if !ok {
				continue
			}
			if isAutoTarget {
				// AutoCodec parts legitimately mix CompressionNone, CompressionMinLZ,
				// and (when policy allows ZSTD) CompressionZSTD across columns.
				// Recompress legacy codecs outside that set, or ZSTD sections when
				// a MinLZ-only goal (e.g. CompressionGoalReadLatency) is active.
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
			if section.Compression != wantComp {
				return true, nil
			}
		}
		return false, nil
	}
	return planInsertOnlyCompactionMergeWindowsWithBlocked(state.records, targetRows, true, needsRecompress, maxWindowMemBytes, estimateWindowMem)
}

func readTypedColumnPartImageManifestForCompaction(readCache *columnPhysicalAssetReadCache, ref ColumnAssetRef) (typedcolumn.ColumnPartImage, error) {
	if ref.Length > int64(maxCollectionInt) {
		return typedcolumn.ColumnPartImage{}, fmt.Errorf("collections: typed-column part length=%d overflows int", ref.Length)
	}
	header, err := readCache.readRange(ref, 0, typedcolumn.ColumnPartImageManifestHeaderBytes)
	if err != nil {
		return typedcolumn.ColumnPartImage{}, err
	}
	manifestBytes, err := typedcolumn.ColumnPartImageManifestLength(header)
	if err != nil {
		return typedcolumn.ColumnPartImage{}, err
	}
	logicalLen := int(ref.Length)
	if columnAssetIsEncryptedOnDisk(readCache.rootDir, ref) {
		logicalLen = int(ref.Length - columnAssetEncryptedOverhead)
	}
	if manifestBytes > logicalLen {
		return typedcolumn.ColumnPartImage{}, fmt.Errorf("collections: typed-column part manifest bytes=%d exceed ref length=%d", manifestBytes, logicalLen)
	}
	manifest := header
	if manifestBytes > len(header) {
		manifest, err = readCache.readRange(ref, 0, int64(manifestBytes))
		if err != nil {
			return typedcolumn.ColumnPartImage{}, err
		}
	}
	return typedcolumn.ParseColumnPartImageManifest(manifest, logicalLen)
}

func resolveCompactionAutoCodecProfile(cfg ColumnStoreConfig) (string, error) {
	autoOpts, err := resolveTypedColumnAutoCodecOptions(cfg)
	if err != nil {
		return "", err
	}
	return autoOpts.Profile.String(), nil
}

func resolveCompactionAutoCodecAllowsZSTD(cfg ColumnStoreConfig) bool {
	intent, err := resolveTypedColumnAutoCodecIntent(cfg)
	if err != nil {
		return true
	}
	return compresspolicy.ResolveColumnarSpec(intent, 0).AllowZSTD
}

func (c *Collection) typedColumnPartNeedsAutoRecompress(state columnStoreCompactionState, readIntegrity ColumnAssetReadIntegrity, gen uint64, wantAutoProfile string, wantPolicyStamp typedcolumn.ColumnPartImagePolicyStamp, allowZSTD bool) (bool, error) {
	var ref ColumnAssetRef
	found := false
	for _, rec := range state.records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			return false, err
		}
		if part.AssetRef.Kind == ColumnAssetKindTCS1TypedColumnPart &&
			part.AssetRef.PartID == typedColumnPartAssetPartID &&
			part.AssetRef.Generation == gen {
			ref = part.AssetRef
			found = true
			break
		}
	}
	if !found {
		return false, nil
	}
	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
	if err != nil {
		return false, err
	}
	readCache.setCipherBound(resolveHandleColumnAssetCipher(c.db))
	readCache.operationLocal = c.nativeOperationLocalReads
	defer func() { _ = readCache.close() }()
	image, err := readTypedColumnPartImageManifestForCompaction(&readCache, ref)
	if err != nil {
		return false, err
	}
	if isAuto := wantPolicyStamp.Present || wantAutoProfile != ""; isAuto && !typedColumnPartPolicyStampMatches(image, wantPolicyStamp, wantAutoProfile) {
		return true, nil
	}
	for _, section := range image.Sections {
		if !allowZSTD && section.Compression == typedcolumn.CompressionZSTD {
			// Enforce MinLZ-only across both column data and auxiliary sections
			// (dictionaries, row locators, pruning metadata).
			return true, nil
		}
		if section.Kind != typedcolumn.ColumnPartImageSectionColumnData {
			continue
		}
		switch section.Compression {
		case typedcolumn.CompressionNone, typedcolumn.CompressionMinLZ:
			continue
		case typedcolumn.CompressionZSTD:
			if !allowZSTD {
				return true, nil
			}
			continue
		default:
			return true, nil
		}
	}
	return false, nil
}

func (c *Collection) typedColumnPartNeedsConcreteRecompress(
	state columnStoreCompactionState,
	prepCfg ColumnStoreConfig,
	allowCompactionZSTD bool,
	readIntegrity ColumnAssetReadIntegrity,
	gen uint64,
) (bool, error) {
	fields := columnStoreTypedColumnPartFields(prepCfg)
	if len(fields) == 0 {
		return false, nil
	}
	sortKey, err := typedColumnPartPublicationSortKey(prepCfg, fields)
	if err != nil {
		return false, err
	}
	adapterOpts, err := typedColumnPublicationAdapterOptionsFromConfigWithCompactionZSTDAndVectorIndexFields(prepCfg, typedColumnPartAssetPartID, fields, sortKey, allowCompactionZSTD, vectorIndexFieldsFromMeta(state.meta))
	if err != nil {
		return false, err
	}
	adapterOpts.DictionaryModes = typedColumnPublicationDictionaryModes(fields)
	targetCols, err := typedColumnAdapterColumnsForFieldsWithOptions(fields, adapterOpts)
	if err != nil {
		return false, err
	}
	wantCompressionByCol := make(map[string]typedcolumn.Compression, len(targetCols)+2)
	for _, col := range targetCols {
		wantCompressionByCol[col.Definition.Name] = col.Definition.Compression
	}
	wantCompressionByCol[typedColumnAdapterPrimaryIDColumn] = typedColumnAdapterPrimaryIDDefinition(adapterOpts).Compression
	if adapterOpts.IncludeRetainedLocator {
		wantCompressionByCol[typedColumnAdapterRetainedLocatorColumn] = typedColumnAdapterRetainedLocatorDefinition(adapterOpts).Compression
	}
	var ref ColumnAssetRef
	found := false
	for _, rec := range state.records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			return false, err
		}
		if part.AssetRef.Kind == ColumnAssetKindTCS1TypedColumnPart &&
			part.AssetRef.PartID == typedColumnPartAssetPartID &&
			part.AssetRef.Generation == gen {
			ref = part.AssetRef
			found = true
			break
		}
	}
	if !found {
		return false, nil
	}
	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
	if err != nil {
		return false, err
	}
	readCache.setCipherBound(resolveHandleColumnAssetCipher(c.db))
	readCache.operationLocal = c.nativeOperationLocalReads
	defer func() { _ = readCache.close() }()
	image, err := readTypedColumnPartImageManifestForCompaction(&readCache, ref)
	if err != nil {
		return false, err
	}
	for _, section := range image.Sections {
		if adapterOpts.SectionCompressionSet &&
			adapterOpts.SectionCompression == typedcolumn.CompressionNone &&
			section.Kind != typedcolumn.ColumnPartImageSectionColumnData &&
			section.Compression != typedcolumn.CompressionNone {
			return true, nil
		}
		if section.Kind != typedcolumn.ColumnPartImageSectionColumnData {
			continue
		}
		wantComp, ok := wantCompressionByCol[section.Column]
		if !ok {
			continue
		}
		if section.Compression != wantComp {
			return true, nil
		}
	}
	return false, nil
}

func filterManifestRecordsExcludingGenerations(records []columnManifestRecord, exclude map[uint64]struct{}, activeGeneration uint64, expectedNamespace string) ([]columnManifestRecord, []ColumnAssetRef, error) {
	retained := make([]columnManifestRecord, 0, len(records))
	retainedRefs := make(map[ColumnAssetRef]struct{}, len(records))
	var rawSuperseded []ColumnAssetRef
	for _, rec := range records {
		if vecRefs, isVec, err := columnStoreCompactionVectorRefsFromRecord(rec, activeGeneration, expectedNamespace); err != nil {
			return nil, nil, err
		} else if isVec {
			// Merging any base generation changes BaseManifestGeneration,
			// BaseManifestChecksum, and row_refs into base .tca parts; stale
			// TCMG/TVIS records must be dropped atomically and their assets
			// reported as superseded for reclamation.
			rawSuperseded = append(rawSuperseded, vecRefs...)
			continue
		}
		if bytes.HasPrefix(rec.key, columnManifestAggregateRollupRecordPrefixBytes) {
			rollup, err := decodeColumnManifestAggregateRollupRecord(rec.key, rec.value)
			if err != nil {
				return nil, nil, err
			}
			drop := false
			for gen := range exclude {
				if gen <= rollup.CoveredGeneration {
					drop = true
					break
				}
			}
			if drop {
				rawSuperseded = append(rawSuperseded, rollup.AssetRef)
				continue
			}
			retainedRefs[rollup.AssetRef] = struct{}{}
			retained = append(retained, rec)
			continue
		}
		if bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) ||
			bytes.HasPrefix(rec.key, columnManifestAggregateMetadataRecordPrefixBytes) ||
			bytes.HasPrefix(rec.key, columnManifestDictionaryCodesRecordPrefixBytes) ||
			bytes.HasPrefix(rec.key, columnManifestInt64ValuesRecordPrefixBytes) {
			part, err := decodeColumnManifestPartRecord(rec.value)
			if err != nil {
				return nil, nil, err
			}
			if _, drop := exclude[part.AssetRef.Generation]; drop {
				rawSuperseded = append(rawSuperseded, part.AssetRef)
				continue
			}
			retainedRefs[part.AssetRef] = struct{}{}
		}
		retained = append(retained, rec)
	}
	if len(rawSuperseded) == 0 {
		return retained, nil, nil
	}
	superseded := make([]ColumnAssetRef, 0, len(rawSuperseded))
	seen := make(map[ColumnAssetRef]struct{}, len(rawSuperseded))
	for _, ref := range rawSuperseded {
		if _, stillLive := retainedRefs[ref]; stillLive {
			continue
		}
		if _, dup := seen[ref]; dup {
			continue
		}
		seen[ref] = struct{}{}
		superseded = append(superseded, ref)
	}
	return retained, superseded, nil
}

type insertOnlyColumnRoute struct {
	isTyped bool
	srcIdx  int
}

func (s columnStoreCompactionState) buildInsertOnlyColumnRoutes() ([]insertOnlyColumnRoute, int, int, error) {
	columns := s.cfg.Columns
	routes := make([]insertOnlyColumnRoute, len(columns))
	rowCols := 0
	typedCols := 0
	for i, col := range columns {
		switch columnStoreColumnOwnerOrRowAsset(col) {
		case TypedStorageOwnerRowAsset:
			routes[i] = insertOnlyColumnRoute{isTyped: false, srcIdx: rowCols}
			rowCols++
		case TypedStorageOwnerColumnPart:
			routes[i] = insertOnlyColumnRoute{isTyped: true, srcIdx: typedCols}
			typedCols++
		default:
			return nil, 0, 0, fmt.Errorf("collections: column reconstruction unsupported owner %q for column %q", col.Owner, col.Name)
		}
	}
	return routes, rowCols, typedCols, nil
}

func (c *Collection) loadInsertOnlyTypedCompactPart(
	state columnStoreCompactionState,
	generation uint64,
	fields []TypedStorageField,
	dictModes map[string]typedColumnAdapterDictionaryMode,
	typedCache *typedColumnPartReconstructionCache,
	dst *typedColumnCompactPart,
) error {
	ref, found, err := c.typedColumnPartRefForGenerationWithCache(state.snap, state.baseRoot, state.cfg, generation, typedCache)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("collections: typed-column reconstruction missing typed_column_part asset for generation=%d", generation)
	}
	raw, err := typedCache.ReadCache.read(ref.Ref, nil)
	if err != nil {
		return fmt.Errorf("collections: typed-column reconstruction read generation=%d part_id=%d: %w", ref.Ref.Generation, ref.Ref.PartID, err)
	}
	// TreeDB is pre-alpha; omit-PK retained-non-column parts MUST carry the
	// implicit __treedb_retained_locator column (fail closed if absent rather
	// than synthesizing empty locators and silently dropping undeclared fields).
	part, err := typedColumnAdapterPartFromBytesForReconstruction(typedColumnAdapterOptions{
		Fields:                 fields,
		SchemaVersion:          uint32(state.cfg.SchemaHash),
		DictionaryModes:        dictModes,
		IncludeRetainedLocator: columnStoreUsesImplicitRetainedLocator(state.cfg),
	}, raw)
	if err != nil {
		return fmt.Errorf("collections: typed-column reconstruction decode generation=%d part_id=%d: %w", ref.Ref.Generation, ref.Ref.PartID, err)
	}
	if err := dst.decodeFromPart(part, typedCache.ReadCache.lastView); err != nil {
		return err
	}
	if len(dst.columns) != len(fields) {
		return fmt.Errorf("collections: typed-column reconstruction decoded fields=%d want %d", len(dst.columns), len(fields))
	}
	return nil
}

type insertOnlyMergeWaveScanContext struct {
	baseView        columnPhysicalScanSnapshotView
	assetRefsByGen  map[uint64][]columnManifestAssetRefForScan
	typedRefsByGen  map[uint64][]columnManifestAssetRefForScan
	presentGens     map[uint64]struct{}
	genRows         map[uint64]int
	genInputBytes   map[uint64]int64
	colRoutes       []insertOnlyColumnRoute
	expectedRowCols int
	hasTypedOwners  bool
	typedFields     []TypedStorageField
	typedDictModes  map[string]typedColumnAdapterDictionaryMode
	typedRefs       map[uint64]columnManifestAssetRefForScan
	typedRefsLoaded bool
}

func (c *Collection) prepareInsertOnlyMergeWaveScanContext(state columnStoreCompactionState) (*insertOnlyMergeWaveScanContext, error) {
	view, err := c.prepareColumnPhysicalScanSnapshotViewAtSnapshotWithSidecars(
		state.snap,
		state.catalog,
		state.meta.Name,
		state.baseRoot,
		state.cfg,
		true,
		columnManifestScanNoSidecars(),
	)
	if err != nil {
		return nil, err
	}
	colRoutes, expectedRowCols, expectedTypedCols, err := state.buildInsertOnlyColumnRoutes()
	if err != nil {
		return nil, err
	}

	hasTypedOwners := columnStoreHasTypedColumnPartOwners(state.cfg) && expectedTypedCols > 0
	var typedFields []TypedStorageField
	var typedDictModes map[string]typedColumnAdapterDictionaryMode
	var typedRefs map[uint64]columnManifestAssetRefForScan
	typedRefsLoaded := false
	if hasTypedOwners {
		typedFields = columnStoreTypedColumnPartFields(state.cfg)
		if len(typedFields) == 0 {
			hasTypedOwners = false
		} else {
			typedDictModes = typedColumnValuesByCodeDictionaryModes(typedFields)
			if state.cfg.ActiveManifest == nil || state.cfg.ActiveManifest.Format != columnSourceDirectoryFormatV2 {
				refs, err := typedColumnPartRefsByGenerationFromManifestRecords(state.records, state.cfg.AssetManager.Namespace)
				if err != nil {
					return nil, err
				}
				typedRefs = refs
				typedRefsLoaded = true
			}
		}
	}

	assetRefsByGen := make(map[uint64][]columnManifestAssetRefForScan, len(view.AssetRefs))
	for _, ref := range view.AssetRefs {
		assetRefsByGen[ref.Ref.Generation] = append(assetRefsByGen[ref.Ref.Generation], ref)
	}
	typedRefsByGen := make(map[uint64][]columnManifestAssetRefForScan, len(view.TypedColumnPartRefs))
	for _, ref := range view.TypedColumnPartRefs {
		typedRefsByGen[ref.Ref.Generation] = append(typedRefsByGen[ref.Ref.Generation], ref)
	}

	presentGens := make(map[uint64]struct{}, len(assetRefsByGen))
	genRows := make(map[uint64]int, len(assetRefsByGen))
	genInputBytes := make(map[uint64]int64, len(assetRefsByGen))
	for _, rec := range state.records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			return nil, err
		}
		if part.AssetRef.Kind == ColumnAssetKindTCS1PartImage && part.Rows > 0 {
			presentGens[part.AssetRef.Generation] = struct{}{}
			genRows[part.AssetRef.Generation] += part.Rows
			if part.AssetRef.Length > 0 {
				genInputBytes[part.AssetRef.Generation] = saturatingAddNonNegativeInt64(genInputBytes[part.AssetRef.Generation], part.AssetRef.Length)
			}
		} else if part.AssetRef.Kind == ColumnAssetKindTCS1TypedColumnPart && part.AssetRef.Length > 0 {
			genInputBytes[part.AssetRef.Generation] = saturatingAddNonNegativeInt64(genInputBytes[part.AssetRef.Generation], part.AssetRef.Length)
		}
	}

	return &insertOnlyMergeWaveScanContext{
		baseView:        view,
		assetRefsByGen:  assetRefsByGen,
		typedRefsByGen:  typedRefsByGen,
		presentGens:     presentGens,
		genRows:         genRows,
		genInputBytes:   genInputBytes,
		colRoutes:       colRoutes,
		expectedRowCols: expectedRowCols,
		hasTypedOwners:  hasTypedOwners,
		typedFields:     typedFields,
		typedDictModes:  typedDictModes,
		typedRefs:       typedRefs,
		typedRefsLoaded: typedRefsLoaded,
	}, nil
}

func (s *insertOnlyMergeWaveScanContext) hasAllGenerations(gens []uint64) bool {
	for _, g := range gens {
		if _, ok := s.presentGens[g]; !ok {
			return false
		}
	}
	return true
}

func (s *insertOnlyMergeWaveScanContext) windowStats(gens []uint64) (rows int, inputBytes int64) {
	if len(gens) == 1 {
		g := gens[0]
		return s.genRows[g], s.genInputBytes[g]
	}
	seen := make(map[uint64]struct{}, len(gens))
	for _, g := range gens {
		if _, dup := seen[g]; dup {
			continue
		}
		seen[g] = struct{}{}
		rows += s.genRows[g]
		inputBytes = saturatingAddNonNegativeInt64(inputBytes, s.genInputBytes[g])
	}
	return rows, inputBytes
}

func (s *insertOnlyMergeWaveScanContext) filteredViewForGenerations(gens []uint64) columnPhysicalScanSnapshotView {
	view := s.baseView
	if len(gens) == 0 {
		view.AssetRefs = nil
		view.TypedColumnPartRefs = nil
		return view
	}
	orderedGens := gens
	if len(gens) > 1 {
		sorted := true
		for i := 1; i < len(gens); i++ {
			if gens[i] <= gens[i-1] {
				sorted = false
				break
			}
		}
		if !sorted {
			orderedGens = append([]uint64(nil), gens...)
			sort.Slice(orderedGens, func(i, j int) bool { return orderedGens[i] < orderedGens[j] })
			unique := orderedGens[:0]
			for _, g := range orderedGens {
				if len(unique) == 0 || unique[len(unique)-1] != g {
					unique = append(unique, g)
				}
			}
			orderedGens = unique
		}
	}
	assetCount := 0
	typedCount := 0
	for _, g := range orderedGens {
		assetCount += len(s.assetRefsByGen[g])
		typedCount += len(s.typedRefsByGen[g])
	}
	filteredAssets := make([]columnManifestAssetRefForScan, 0, assetCount)
	filteredTyped := make([]columnManifestAssetRefForScan, 0, typedCount)
	for _, g := range orderedGens {
		filteredAssets = append(filteredAssets, s.assetRefsByGen[g]...)
		filteredTyped = append(filteredTyped, s.typedRefsByGen[g]...)
	}
	view.AssetRefs = filteredAssets
	view.TypedColumnPartRefs = filteredTyped
	return view
}

func saturatingMulNonNegativeInt64(a, b int64) int64 {
	if a <= 0 || b <= 0 {
		return 0
	}
	if a > math.MaxInt64/b {
		return math.MaxInt64
	}
	return a * b
}

func estimateInsertOnlyWindowBuildMemoryBytes(rows, numCols int, inputAssetBytes int64) int64 {
	if rows <= 0 {
		return minInsertOnlyMergeWindowEstimateBytes
	}
	colValSize := int64(unsafe.Sizeof(columnDeclaredValue{}))
	rowStructSize := int64(unsafe.Sizeof(columnDeclaredRow{}))
	slabsBytes := saturatingMulNonNegativeInt64(saturatingMulNonNegativeInt64(int64(rows), int64(numCols)), colValSize)
	rowSliceBytes := saturatingMulNonNegativeInt64(int64(rows), rowStructSize)
	payloadBytes := saturatingMulNonNegativeInt64(inputAssetBytes, 4)
	if floor := saturatingMulNonNegativeInt64(int64(rows), 128); payloadBytes < floor {
		payloadBytes = floor
	}
	est := saturatingAddNonNegativeInt64(saturatingAddNonNegativeInt64(slabsBytes, rowSliceBytes), payloadBytes)
	if est < minInsertOnlyMergeWindowEstimateBytes {
		return minInsertOnlyMergeWindowEstimateBytes
	}
	return est
}

func parseProcMeminfoTotalBytes(r io.Reader) int64 {
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		line := scanner.Bytes()
		if !bytes.HasPrefix(line, []byte("MemTotal:")) {
			continue
		}
		fields := bytes.Fields(line[len("MemTotal:"):])
		if len(fields) == 0 {
			return 0
		}
		kb, err := strconv.ParseInt(string(fields[0]), 10, 64)
		if err != nil || kb <= 0 {
			return 0
		}
		if kb > math.MaxInt64/1024 {
			return math.MaxInt64
		}
		return kb * 1024
	}
	return 0
}

func detectHostMemoryBytes() int64 {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0
	}
	defer func() { _ = f.Close() }()
	return parseProcMeminfoTotalBytes(f)
}

func resolveInsertOnlyMergeWindowMemoryBudgetBytes(explicitBudget int64) int64 {
	if explicitBudget > 0 {
		return explicitBudget
	}
	return resolveInsertOnlyMergeWindowMemoryBudgetBytesWithInputs(explicitBudget, detectHostMemoryBytes(), debug.SetMemoryLimit(-1))
}

func resolveInsertOnlyMergeWindowMemoryBudgetBytesWithInputs(explicitBudget, hostMemBytes, goMemLimitBytes int64) int64 {
	if explicitBudget > 0 {
		return explicitBudget
	}
	var budget int64
	if hostMemBytes > 0 {
		budget = hostMemBytes / 4
	}
	if goMemLimitBytes > 0 && goMemLimitBytes < math.MaxInt64 {
		limitBudget := goMemLimitBytes / 3
		if budget <= 0 || limitBudget < budget {
			budget = limitBudget
		}
	}
	if budget <= 0 {
		budget = defaultInsertOnlyMergeWindowMemoryBudgetBytes
	}
	if budget < minAutoInsertOnlyMergeWindowMemoryBudgetBytes {
		budget = minAutoInsertOnlyMergeWindowMemoryBudgetBytes
	}
	return budget
}

func resolveInsertOnlyMergeWindowWorkers(maxWorkersOpt, numWindows int, maxWindowEstBytes, memBudget int64) int {
	if numWindows <= 1 {
		return 1
	}
	workers := runtime.GOMAXPROCS(0)
	if workers < 1 {
		workers = 1
	}
	if maxWorkersOpt > 0 {
		workers = maxWorkersOpt
	}
	if maxWindowEstBytes > 0 && memBudget > 0 {
		memCap64 := memBudget / maxWindowEstBytes
		if memCap64 < 1 {
			memCap64 = 1
		}
		if memCap64 < int64(workers) {
			workers = int(memCap64)
		}
	}
	if workers > numWindows {
		workers = numWindows
	}
	if workers < 1 {
		workers = 1
	}
	return workers
}

func resolveInsertOnlyMergeWaveDiskBudgetBytes(windowWorkers int) int64 {
	if override := insertOnlyMergeWaveDiskBytesOverride.Load(); override > 0 {
		return override
	}
	if windowWorkers <= 1 {
		return maxInsertOnlyMergeWavePreparedBytes
	}
	scaled := saturatingMulNonNegativeInt64(int64(windowWorkers), maxInsertOnlyMergeWavePreparedBytes)
	if scaled < maxInsertOnlyMergeWavePreparedBytes {
		return maxInsertOnlyMergeWavePreparedBytes
	}
	if scaled > maxInsertOnlyMergeParallelWavePreparedBytes {
		return maxInsertOnlyMergeParallelWavePreparedBytes
	}
	return scaled
}

func (c *Collection) materializeInsertOnlyWindowRows(ctx context.Context, state columnStoreCompactionState, genSet map[uint64]struct{}, readIntegrity ColumnAssetReadIntegrity) ([]columnDeclaredRow, int64, error) {
	rows, _, physBytes, err := c.materializeInsertOnlyWindowRowsWithSlabs(ctx, state, genSet, readIntegrity)
	return rows, physBytes, err
}

func (c *Collection) materializeInsertOnlyWindowRowsWithSlabs(ctx context.Context, state columnStoreCompactionState, genSet map[uint64]struct{}, readIntegrity ColumnAssetReadIntegrity) ([]columnDeclaredRow, [][]columnDeclaredValue, int64, error) {
	scanCtx, err := c.prepareInsertOnlyMergeWaveScanContext(state)
	if err != nil {
		return nil, nil, 0, err
	}
	gens := make([]uint64, 0, len(genSet))
	for g := range genSet {
		gens = append(gens, g)
	}
	return c.materializeInsertOnlyWindowRowsWithSlabsForPreparedView(ctx, state, scanCtx, gens, readIntegrity, runtime.GOMAXPROCS(0))
}

func (c *Collection) materializeInsertOnlyWindowRowsWithSlabsForPreparedView(
	ctx context.Context,
	state columnStoreCompactionState,
	scanCtx *insertOnlyMergeWaveScanContext,
	winGens []uint64,
	readIntegrity ColumnAssetReadIntegrity,
	maxAssetWorkers int,
) ([]columnDeclaredRow, [][]columnDeclaredValue, int64, error) {
	view := scanCtx.filteredViewForGenerations(winGens)
	if len(view.AssetRefs) == 0 {
		return nil, nil, 0, nil
	}

	colRoutes := scanCtx.colRoutes
	expectedRowCols := scanCtx.expectedRowCols
	hasTypedOwners := scanCtx.hasTypedOwners
	typedFields := scanCtx.typedFields
	typedDictModes := scanCtx.typedDictModes
	typedRefs := scanCtx.typedRefs
	typedRefsLoaded := scanCtx.typedRefsLoaded

	const slabRows = 4096
	numCols := len(state.cfg.Columns)

	assetWorkers := maxAssetWorkers
	if assetWorkers <= 0 {
		assetWorkers = runtime.GOMAXPROCS(0)
	}
	if assetWorkers > len(view.AssetRefs) {
		assetWorkers = len(view.AssetRefs)
	}
	if len(view.AssetRefs) >= 2 && assetWorkers > 1 {
		return c.materializeInsertOnlyWindowRowsParallel(ctx, state, view, readIntegrity, colRoutes, expectedRowCols, hasTypedOwners, typedFields, typedDictModes, typedRefs, typedRefsLoaded, slabRows, numCols, assetWorkers)
	}

	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
	if err != nil {
		return nil, nil, 0, err
	}
	readCache.setCipherBound(resolveHandleColumnAssetCipher(c.db))
	readCache.operationLocal = c.nativeOperationLocalReads
	defer func() { _ = readCache.close() }()

	typedReadCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
	if err != nil {
		return nil, nil, 0, err
	}
	typedReadCache.setCipherBound(resolveHandleColumnAssetCipher(c.db))
	typedReadCache.operationLocal = c.nativeOperationLocalReads
	defer func() { _ = typedReadCache.close() }()

	typedCache := typedColumnPartReconstructionCache{
		ReadCache:  &typedReadCache,
		Refs:       typedRefs,
		RefsLoaded: typedRefsLoaded,
	}
	var valuesSlab []columnDeclaredValue
	var allocatedSlabs [][]columnDeclaredValue
	var rawScratch []byte
	var compactPart typedColumnCompactPart
	defer func() {
		compactPart.resetRefs()
	}()

	totalRowsHint := 0
	for _, ref := range view.AssetRefs {
		if ref.Rows > 0 {
			totalRowsHint += ref.Rows
		}
	}
	rows := make([]columnDeclaredRow, 0, totalRowsHint)
	var totalBytes int64
	for idx := range view.AssetRefs {
		var assetRows []columnDeclaredRow
		var physBytes int64
		assetRows, physBytes, rawScratch, err = c.materializeInsertOnlySingleAssetRows(
			ctx,
			state,
			view,
			idx,
			readIntegrity,
			&readCache,
			&typedCache,
			colRoutes,
			expectedRowCols,
			hasTypedOwners,
			typedFields,
			typedDictModes,
			&compactPart,
			slabRows,
			numCols,
			rawScratch,
			&valuesSlab,
			&allocatedSlabs,
		)
		totalBytes += physBytes
		if err != nil {
			if len(allocatedSlabs) > 0 && len(valuesSlab) > 0 {
				lastIdx := len(allocatedSlabs) - 1
				allocatedSlabs[lastIdx] = allocatedSlabs[lastIdx][:len(allocatedSlabs[lastIdx])-len(valuesSlab)]
				valuesSlab = nil
			}
			releaseColumnDeclaredValueSlabs(allocatedSlabs)
			return nil, nil, totalBytes, err
		}
		if len(rows) == 0 && len(view.AssetRefs) == 1 {
			rows = assetRows
		} else {
			rows = append(rows, assetRows...)
		}
	}
	if len(allocatedSlabs) > 0 && len(valuesSlab) > 0 {
		lastIdx := len(allocatedSlabs) - 1
		allocatedSlabs[lastIdx] = allocatedSlabs[lastIdx][:len(allocatedSlabs[lastIdx])-len(valuesSlab)]
	}
	return rows, allocatedSlabs, totalBytes, nil
}

func (c *Collection) materializeInsertOnlySingleAssetRows(
	ctx context.Context,
	state columnStoreCompactionState,
	view columnPhysicalScanSnapshotView,
	assetIdx int,
	readIntegrity ColumnAssetReadIntegrity,
	readCache *columnPhysicalAssetReadCache,
	typedCache *typedColumnPartReconstructionCache,
	colRoutes []insertOnlyColumnRoute,
	expectedRowCols int,
	hasTypedOwners bool,
	typedFields []TypedStorageField,
	typedDictModes map[string]typedColumnAdapterDictionaryMode,
	compactPart *typedColumnCompactPart,
	slabRows int,
	numCols int,
	rawScratch []byte,
	valuesSlab *[]columnDeclaredValue,
	allocatedSlabs *[][]columnDeclaredValue,
) ([]columnDeclaredRow, int64, []byte, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, 0, rawScratch, err
		}
	}
	assetRef := view.AssetRefs[assetIdx]
	ref := assetRef.Ref

	// Fast path: V7/V8/V10 encoded-ID physical assets (dense_id_range /
	// fixed_id / fixed_id_blocks_zstd) carry zero inline row columns, so all
	// columns come from typed_column_part. Bypass per-row visitor dispatch and
	// materialize IDs + typed columns in L2-cache-friendly tiles directly into
	// pre-zeroed value slabs.
	if expectedRowCols == 0 && (numCols == 0 || hasTypedOwners) && view.Config.Enabled && view.Config.ActiveManifest != nil {
		raw, err := readCache.read(ref, rawScratch)
		if err != nil {
			return nil, 0, rawScratch, fmt.Errorf("collections: column physical scan read generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
		}
		rawScratch = raw
		physBytes := int64(len(raw))
		meta, ok, err := parseColumnPhysicalAssetEncodedIDMeta(raw, ref, &view, assetRef.Reason)
		if err != nil {
			return nil, physBytes, rawScratch, fmt.Errorf("collections: column physical scan decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
		}
		if ok {
			if meta.RowCount > 0 && meta.Operation == ColumnPublishOperationDelete {
				return nil, physBytes, rawScratch, fmt.Errorf("collections: column physical scan decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, errors.New("collections: unexpected delete row during insert-only part merge"))
			}
			if meta.RowCount == 0 {
				return nil, physBytes, rawScratch, nil
			}
			if hasTypedOwners {
				if err := c.loadInsertOnlyTypedCompactPart(state, meta.Generation, typedFields, typedDictModes, typedCache, compactPart); err != nil {
					return nil, physBytes, rawScratch, fmt.Errorf("collections: column physical scan decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
				}
				defer compactPart.resetRefs()
				if meta.RowCount > compactPart.rows {
					return nil, physBytes, rawScratch, fmt.Errorf("collections: column physical scan decode generation=%d part_id=%d: collections: typed-column reconstruction row_index=%d outside typed_column_part rows=%d", ref.Generation, ref.PartID, compactPart.rows, compactPart.rows)
				}
			}

			assetRows := make([]columnDeclaredRow, meta.RowCount)
			if meta.IsDenseIDRange {
				idArena := make([]byte, meta.RowCount*8)
				baseID := meta.BaseID
				for i := 0; i < meta.RowCount; i++ {
					off := i * 8
					binary.BigEndian.PutUint64(idArena[off:off+8], baseID+uint64(i))
					assetRows[i].ID = idArena[off : off+8 : off+8]
				}
			} else if meta.IsFixedIDBlocksZSTD {
				idWidth := meta.IDWidth
				idArena, err := decodeColumnPhysicalFixedIDBlocksIntoArena(ctx, raw, meta.FixedIDBlocks)
				if err != nil {
					if ctx != nil && ctx.Err() != nil {
						return nil, physBytes, rawScratch, ctx.Err()
					}
					return nil, physBytes, rawScratch, fmt.Errorf("collections: column physical scan decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
				}
				for i := 0; i < meta.RowCount; i++ {
					off := i * idWidth
					assetRows[i].ID = idArena[off : off+idWidth : off+idWidth]
				}
			} else {
				idWidth := meta.IDWidth
				idArena := make([]byte, meta.RowCount*idWidth)
				copy(idArena, meta.FixedIDBytes)
				for i := 0; i < meta.RowCount; i++ {
					off := i * idWidth
					assetRows[i].ID = idArena[off : off+idWidth : off+idWidth]
				}
			}

			if len(compactPart.retainedLocators) == compactPart.rows && compactPart.rows >= meta.RowCount {
				if compactPart.hasRowByPrimaryID {
					for i := 0; i < meta.RowCount; i++ {
						assetRows[i].RetainedLocator = compactPart.retainedLocators[compactPart.rowByPrimaryID[i]]
					}
				} else {
					for i := 0; i < meta.RowCount; i++ {
						assetRows[i].RetainedLocator = compactPart.retainedLocators[i]
					}
				}
			}

			if numCols > 0 {
				// Seal any partially-used tail slab from an earlier fallback asset
				// before appending full fast-path slabs.
				if len(*allocatedSlabs) > 0 && len(*valuesSlab) > 0 {
					lastIdx := len(*allocatedSlabs) - 1
					(*allocatedSlabs)[lastIdx] = (*allocatedSlabs)[lastIdx][:len((*allocatedSlabs)[lastIdx])-len(*valuesSlab)]
					*valuesSlab = nil
				}
				const tileRows = 256
				for chunkStart := 0; chunkStart < meta.RowCount; chunkStart += slabRows {
					chunkLen := meta.RowCount - chunkStart
					if chunkLen > slabRows {
						chunkLen = slabRows
					}
					slab := acquireColumnDeclaredValueSlabLoose(chunkLen * numCols)
					*allocatedSlabs = append(*allocatedSlabs, slab)
					for i := 0; i < chunkLen; i++ {
						off := i * numCols
						assetRows[chunkStart+i].Values = slab[off : off+numCols : off+numCols]
					}
					for tileStart := 0; tileStart < chunkLen; tileStart += tileRows {
						if ctx != nil {
							if err := ctx.Err(); err != nil {
								return nil, physBytes, rawScratch, err
							}
						}
						tileLen := chunkLen - tileStart
						if tileLen > tileRows {
							tileLen = tileRows
						}
						tileDst := slab[tileStart*numCols : (tileStart+tileLen)*numCols]
						for colIdx, route := range colRoutes {
							if err := compactPart.writeColumnRangeZeroed(route.srcIdx, chunkStart+tileStart, tileLen, tileDst, colIdx, numCols); err != nil {
								return nil, physBytes, rawScratch, fmt.Errorf("collections: column physical scan decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
							}
						}
					}
				}
			}
			return assetRows, physBytes, rawScratch, nil
		}
	}

	// Fallback path: non-encoded-ID assets or assets with inline row columns.
	subView := view
	subView.AssetRefs = view.AssetRefs[assetIdx : assetIdx+1]
	if len(view.TypedColumnPartRefs) > 0 {
		var genTyped []columnManifestAssetRefForScan
		for _, tref := range view.TypedColumnPartRefs {
			if tref.Ref.Generation == ref.Generation {
				genTyped = append(genTyped, tref)
			}
		}
		subView.TypedColumnPartRefs = genTyped
	}
	var shouldCancel func() bool
	if ctx != nil {
		shouldCancel = func() bool { return ctx.Err() != nil }
	}
	var assetRows []columnDeclaredRow
	var idArena []byte
	workerSlabRows := slabRows
	if hint := assetRef.Rows; hint > 0 {
		assetRows = make([]columnDeclaredRow, 0, hint)
		idArena = make([]byte, 0, hint*24)
		if hint < workerSlabRows {
			workerSlabRows = hint
		}
	}
	var compactGen uint64
	compactLoaded := false
	rowsSinceCheck := 0
	diag, err := c.scanColumnPhysicalRowsInSnapshotView(subView, columnPhysicalScanRequest{
		ReadIntegrity: readIntegrity,
		ReadCache:     readCache,
		ShouldCancel:  shouldCancel,
		Visitor: func(row columnPhysicalScanRowView) error {
			rowsSinceCheck++
			if ctx != nil && rowsSinceCheck&63 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if row.Operation == ColumnPublishOperationDelete {
				return errors.New("collections: unexpected delete row during insert-only part merge")
			}
			if len(row.Values) != expectedRowCols {
				if len(row.Values) < expectedRowCols {
					return fmt.Errorf("collections: column reconstruction missing typed_row_asset values=%d want %d", len(row.Values), expectedRowCols)
				}
				return fmt.Errorf("collections: column reconstruction unused typed_row_asset values=%d", len(row.Values)-expectedRowCols)
			}
			partRow := 0
			if hasTypedOwners {
				if !compactLoaded || compactGen != row.Generation {
					if err := c.loadInsertOnlyTypedCompactPart(state, row.Generation, typedFields, typedDictModes, typedCache, compactPart); err != nil {
						return err
					}
					compactGen = row.Generation
					compactLoaded = true
				}
				var err error
				partRow, err = compactPart.resolveRow(row.RowIndex)
				if err != nil {
					return err
				}
			}
			idStart := len(idArena)
			idArena = append(idArena, row.ID...)
			rowID := idArena[idStart:len(idArena):len(idArena)]
			var rowVals []columnDeclaredValue
			if numCols > 0 {
				if len(*valuesSlab) < numCols {
					if len(*allocatedSlabs) > 0 && len(*valuesSlab) > 0 {
						lastIdx := len(*allocatedSlabs) - 1
						(*allocatedSlabs)[lastIdx] = (*allocatedSlabs)[lastIdx][:len((*allocatedSlabs)[lastIdx])-len(*valuesSlab)]
					}
					*valuesSlab = acquireColumnDeclaredValueSlabLoose(workerSlabRows * numCols)
					*allocatedSlabs = append(*allocatedSlabs, *valuesSlab)
				}
				dst := (*valuesSlab)[:numCols:numCols]
				*valuesSlab = (*valuesSlab)[numCols:]
				for colIdx, route := range colRoutes {
					if route.isTyped {
						if err := compactPart.writeValueAt(route.srcIdx, partRow, &dst[colIdx]); err != nil {
							return err
						}
					} else {
						cloneColumnDeclaredValueInto(&dst[colIdx], row.Values[route.srcIdx])
					}
				}
				rowVals = dst
			}
			var retainedLocator uint64
			if hasTypedOwners && len(compactPart.retainedLocators) == compactPart.rows {
				retainedLocator = compactPart.retainedLocators[partRow]
			}
			assetRows = append(assetRows, columnDeclaredRow{
				ID:              rowID,
				Values:          rowVals,
				RetainedLocator: retainedLocator,
			})
			return nil
		},
	})
	compactPart.resetRefs()
	return assetRows, diag.PhysicalBytesScanned, rawScratch, err
}

func (c *Collection) materializeInsertOnlyWindowRowsParallel(
	ctx context.Context,
	state columnStoreCompactionState,
	view columnPhysicalScanSnapshotView,
	readIntegrity ColumnAssetReadIntegrity,
	colRoutes []insertOnlyColumnRoute,
	expectedRowCols int,
	hasTypedOwners bool,
	typedFields []TypedStorageField,
	typedDictModes map[string]typedColumnAdapterDictionaryMode,
	typedRefs map[uint64]columnManifestAssetRefForScan,
	typedRefsLoaded bool,
	slabRows int,
	numCols int,
	workers int,
) ([]columnDeclaredRow, [][]columnDeclaredValue, int64, error) {
	workCtx := ctx
	if workCtx == nil {
		workCtx = context.Background()
	}
	workCtx, cancel := context.WithCancel(workCtx)
	defer cancel()

	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	if workers > len(view.AssetRefs) {
		workers = len(view.AssetRefs)
	}
	if workers < 1 {
		workers = 1
	}
	perAssetRows := make([][]columnDeclaredRow, len(view.AssetRefs))
	perAssetBytes := make([]int64, len(view.AssetRefs))
	perWorkerSlabs := make([][][]columnDeclaredValue, workers)

	var nextIdx atomic.Int64
	var firstErrMu sync.Mutex
	var firstErr error
	recordErr := func(err error) {
		if err == nil {
			return
		}
		firstErrMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		firstErrMu.Unlock()
		cancel()
	}

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(workerIdx int) {
			defer wg.Done()
			readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
			if err != nil {
				recordErr(err)
				return
			}
			readCache.setCipherBound(resolveHandleColumnAssetCipher(c.db))
			readCache.operationLocal = c.nativeOperationLocalReads
			defer func() { _ = readCache.close() }()

			typedReadCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
			if err != nil {
				recordErr(err)
				return
			}
			typedReadCache.setCipherBound(resolveHandleColumnAssetCipher(c.db))
			typedReadCache.operationLocal = c.nativeOperationLocalReads
			defer func() { _ = typedReadCache.close() }()

			typedCache := typedColumnPartReconstructionCache{
				ReadCache:  &typedReadCache,
				Refs:       typedRefs,
				RefsLoaded: typedRefsLoaded,
			}
			var valuesSlab []columnDeclaredValue
			var workerSlabs [][]columnDeclaredValue
			var rawScratch []byte
			var compactPart typedColumnCompactPart
			defer func() {
				compactPart.resetRefs()
				if len(workerSlabs) > 0 && len(valuesSlab) > 0 {
					lastIdx := len(workerSlabs) - 1
					workerSlabs[lastIdx] = workerSlabs[lastIdx][:len(workerSlabs[lastIdx])-len(valuesSlab)]
				}
				perWorkerSlabs[workerIdx] = workerSlabs
			}()

			for {
				if workCtx.Err() != nil {
					return
				}
				idx := int(nextIdx.Add(1) - 1)
				if idx >= len(view.AssetRefs) {
					return
				}
				var assetRows []columnDeclaredRow
				var physBytes int64
				assetRows, physBytes, rawScratch, err = c.materializeInsertOnlySingleAssetRows(
					workCtx,
					state,
					view,
					idx,
					readIntegrity,
					&readCache,
					&typedCache,
					colRoutes,
					expectedRowCols,
					hasTypedOwners,
					typedFields,
					typedDictModes,
					&compactPart,
					slabRows,
					numCols,
					rawScratch,
					&valuesSlab,
					&workerSlabs,
				)
				perAssetBytes[idx] = physBytes
				if err != nil {
					recordErr(err)
					return
				}
				perAssetRows[idx] = assetRows
			}
		}(w)
	}
	wg.Wait()

	var totalBytes int64
	for _, b := range perAssetBytes {
		totalBytes += b
	}
	totalSlabs := 0
	for _, ws := range perWorkerSlabs {
		totalSlabs += len(ws)
	}
	allSlabs := make([][]columnDeclaredValue, 0, totalSlabs)
	for _, ws := range perWorkerSlabs {
		allSlabs = append(allSlabs, ws...)
	}
	if firstErr != nil {
		releaseColumnDeclaredValueSlabs(allSlabs)
		return nil, nil, totalBytes, firstErr
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			releaseColumnDeclaredValueSlabs(allSlabs)
			return nil, nil, totalBytes, err
		}
	}
	totalRows := 0
	for _, partRows := range perAssetRows {
		totalRows += len(partRows)
	}
	rows := make([]columnDeclaredRow, 0, totalRows)
	for _, partRows := range perAssetRows {
		rows = append(rows, partRows...)
	}
	return rows, allSlabs, totalBytes, nil
}

type globalSortTypedPartColKind uint8

const (
	gsPartColNone globalSortTypedPartColKind = iota
	gsPartColInt64
	gsPartColInt32
	gsPartColInt16
	gsPartColInt8
	gsPartColUint64
	gsPartColUint32
	gsPartColUint16
	gsPartColUint8
	gsPartColFloat64
	gsPartColFloat32
	gsPartColInt64Float64 // legacy int64-bit-encoded double
	gsPartColInt64Float32 // legacy int64-bit-encoded float32
	gsPartColBool
	gsPartColString
	gsPartColNullableScalar
	gsPartColFallback
)

type globalSortTypedPartCol struct {
	kind         globalSortTypedPartColKind
	scalarType   typedColumnCompactScalarType
	valueType    ColumnStoreValueType
	colName      string
	i64          []int64
	i32          []int32
	i16          []int16
	i8           []int8
	u64          []uint64
	u32          []uint32
	u16          []uint16
	u8           []uint8
	f64          []float64
	f32          []float32
	nulls        []bool
	defaults     []bool
	dictByCode   []string
	revDict      map[int64]string
	fallbackVals []columnDeclaredValue
}

// globalSortTypedPartBuffer decodes an entire typed_column_part directly into
// worker-reusable, pointer-free flat numeric slices without boxing primitive
// scalar or native float columns into []columnDeclaredValue.
type globalSortTypedPartBuffer struct {
	rows              int
	primaryIDs        []int64
	retainedLocators  []uint64
	rowByPrimaryID    []int
	hasRowByPrimaryID bool
	columns           []globalSortTypedPartCol

	// Reusable per-worker decode scratch across parts.
	reader          typedcolumn.GranuleReader
	scanDst         map[string][]int64
	denseNames      []string
	denseColIndices []int
	i8Scratch       []int8
	u8Scratch       []uint8
	i16Scratch      []int16
	u16Scratch      []uint16
	i32Scratch      []int32
	u32Scratch      []uint32
	u64Scratch      []uint64
	f32Scratch      []float32
	f64Scratch      []float64
	nullValScratch  []int64
	nullFlagScratch []bool
	defFlagScratch  []bool
}

func (d *globalSortTypedPartBuffer) resetRefs() {
	d.rows = 0
	d.primaryIDs = nil
	d.retainedLocators = d.retainedLocators[:0]
	d.hasRowByPrimaryID = false
	for i := range d.columns {
		c := &d.columns[i]
		c.kind = gsPartColNone
		c.dictByCode = nil
		c.revDict = nil
		c.fallbackVals = nil
	}
}

func (d *globalSortTypedPartBuffer) resolveRow(rowIdx int) (int, error) {
	if rowIdx < 0 || rowIdx >= d.rows {
		return 0, fmt.Errorf("collections: typed-column reconstruction row_index=%d outside typed_column_part rows=%d", rowIdx, d.rows)
	}
	if d.hasRowByPrimaryID {
		partRow := d.rowByPrimaryID[rowIdx]
		if partRow < 0 {
			return 0, fmt.Errorf("collections: typed-column reconstruction missing locator for row_index=%d", rowIdx)
		}
		return partRow, nil
	}
	if d.primaryIDs[rowIdx] != int64(rowIdx) {
		return 0, fmt.Errorf("collections: typed-column reconstruction locator=%d want row_index=%d", d.primaryIDs[rowIdx], rowIdx)
	}
	return rowIdx, nil
}

func (d *globalSortTypedPartBuffer) sortAtomAt(colIdx, partRow int) (globalSortKeyAtom, error) {
	c := &d.columns[colIdx]
	switch c.kind {
	case gsPartColInt64, gsPartColBool:
		return globalSortKeyAtom{i64: c.i64[partRow]}, nil
	case gsPartColInt32:
		return globalSortKeyAtom{i64: int64(c.i32[partRow])}, nil
	case gsPartColInt16:
		return globalSortKeyAtom{i64: int64(c.i16[partRow])}, nil
	case gsPartColInt8:
		return globalSortKeyAtom{i64: int64(c.i8[partRow])}, nil
	case gsPartColUint64:
		return globalSortKeyAtom{isUint64: true, u64: c.u64[partRow]}, nil
	case gsPartColUint32:
		return globalSortKeyAtom{isUint64: true, u64: uint64(c.u32[partRow])}, nil
	case gsPartColUint16:
		return globalSortKeyAtom{isUint64: true, u64: uint64(c.u16[partRow])}, nil
	case gsPartColUint8:
		return globalSortKeyAtom{isUint64: true, u64: uint64(c.u8[partRow])}, nil
	case gsPartColString:
		code := c.i64[partRow]
		if uint64(code) < uint64(len(c.dictByCode)) {
			return globalSortKeyAtom{isString: true, str: c.dictByCode[code]}, nil
		}
		if s, ok := c.revDict[code]; ok {
			return globalSortKeyAtom{isString: true, str: s}, nil
		}
		return globalSortKeyAtom{}, fmt.Errorf("collections: global sort-merge missing string dictionary code %d for column %q", code, c.colName)
	case gsPartColNullableScalar:
		var dv columnDeclaredValue
		if err := d.writeValueAt(colIdx, partRow, &dv); err != nil {
			return globalSortKeyAtom{}, err
		}
		return globalSortAtomFromDeclaredValue(dv)
	case gsPartColFallback:
		if partRow >= 0 && partRow < len(c.fallbackVals) {
			return globalSortAtomFromDeclaredValue(c.fallbackVals[partRow])
		}
	}
	var dv columnDeclaredValue
	if err := d.writeValueAt(colIdx, partRow, &dv); err != nil {
		return globalSortKeyAtom{}, err
	}
	return globalSortAtomFromDeclaredValue(dv)
}

func (d *globalSortTypedPartBuffer) writeValueAt(colIdx, partRow int, dst *columnDeclaredValue) error {
	c := &d.columns[colIdx]
	switch c.kind {
	case gsPartColInt64:
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Int64: c.i64[partRow]}
		return nil
	case gsPartColInt32:
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Int32: c.i32[partRow]}
		return nil
	case gsPartColInt16:
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Int16: c.i16[partRow]}
		return nil
	case gsPartColInt8:
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Int8: c.i8[partRow]}
		return nil
	case gsPartColUint64:
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Uint64: c.u64[partRow]}
		return nil
	case gsPartColUint32:
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Uint32: c.u32[partRow]}
		return nil
	case gsPartColUint16:
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Uint16: c.u16[partRow]}
		return nil
	case gsPartColUint8:
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Uint8: c.u8[partRow]}
		return nil
	case gsPartColFloat64:
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Double: c.f64[partRow]}
		return nil
	case gsPartColFloat32:
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Float32: c.f32[partRow]}
		return nil
	case gsPartColInt64Float64:
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Double: math.Float64frombits(uint64(c.i64[partRow]))}
		return nil
	case gsPartColInt64Float32:
		raw := c.i64[partRow]
		if uint64(raw) > uint64(^uint32(0)) {
			return fmt.Errorf("collections: typed-column adapter row %d column %q: float32 encoded bits %d outside uint32", partRow, c.colName, raw)
		}
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Float32: math.Float32frombits(uint32(raw))}
		return nil
	case gsPartColBool:
		raw := c.i64[partRow]
		if uint64(raw) > 1 {
			return fmt.Errorf("collections: typed-column adapter row %d column %q: bool encoded value %d outside 0/1", partRow, c.colName, raw)
		}
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Bool: raw != 0}
		return nil
	case gsPartColString:
		raw := c.i64[partRow]
		if len(c.dictByCode) > 0 {
			if uint64(raw) >= uint64(len(c.dictByCode)) {
				return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", partRow, c.colName, raw)
			}
			*dst = columnDeclaredValue{Type: c.valueType, Present: true, String: c.dictByCode[raw]}
			return nil
		}
		text, ok := c.revDict[raw]
		if !ok {
			return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", partRow, c.colName, raw)
		}
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, String: text}
		return nil
	case gsPartColNullableScalar:
		if c.nulls[partRow] {
			*dst = columnDeclaredValue{Type: c.valueType, Present: true, Null: true}
			return nil
		}
		if c.defaults[partRow] {
			*dst = columnDeclaredValue{Type: c.valueType, Present: false, Null: true}
			return nil
		}
		raw := c.i64[partRow]
		switch c.scalarType {
		case typedColumnCompactScalarBool:
			if uint64(raw) > 1 {
				return fmt.Errorf("collections: typed-column adapter row %d column %q: bool encoded value %d outside 0/1", partRow, c.colName, raw)
			}
			*dst = columnDeclaredValue{Type: c.valueType, Present: true, Bool: raw != 0}
		case typedColumnCompactScalarInt64:
			*dst = columnDeclaredValue{Type: c.valueType, Present: true, Int64: raw}
		case typedColumnCompactScalarFloat32:
			if uint64(raw) > uint64(^uint32(0)) {
				return fmt.Errorf("collections: typed-column adapter row %d column %q: float32 encoded bits %d outside uint32", partRow, c.colName, raw)
			}
			*dst = columnDeclaredValue{Type: c.valueType, Present: true, Float32: math.Float32frombits(uint32(raw))}
		case typedColumnCompactScalarDouble:
			*dst = columnDeclaredValue{Type: c.valueType, Present: true, Double: math.Float64frombits(uint64(raw))}
		case typedColumnCompactScalarString:
			if len(c.dictByCode) > 0 {
				if uint64(raw) >= uint64(len(c.dictByCode)) {
					return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", partRow, c.colName, raw)
				}
				*dst = columnDeclaredValue{Type: c.valueType, Present: true, String: c.dictByCode[raw]}
			} else {
				text, ok := c.revDict[raw]
				if !ok {
					return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", partRow, c.colName, raw)
				}
				*dst = columnDeclaredValue{Type: c.valueType, Present: true, String: text}
			}
		default:
			return fmt.Errorf("collections: typed-column adapter row %d column %q: %w: %s", partRow, c.colName, errTypedColumnAdapterUnsupportedType, c.valueType)
		}
		return nil
	case gsPartColFallback:
		cloneColumnDeclaredValueInto(dst, c.fallbackVals[partRow])
		return nil
	default:
		*dst = columnDeclaredValue{}
		return nil
	}
}

func (d *globalSortTypedPartBuffer) decodeFromPart(part *typedColumnAdapterPart) error {
	if part == nil || part.Part == nil {
		return errors.New("collections: nil typed-column adapter part")
	}
	rows := part.Part.Descriptor.RowCount
	numCols := len(part.Columns)
	if cap(d.columns) < numCols {
		prev := d.columns
		d.columns = make([]globalSortTypedPartCol, numCols)
		copy(d.columns, prev)
	} else {
		d.columns = d.columns[:numCols]
	}

	if d.scanDst == nil {
		d.scanDst = make(map[string][]int64, numCols+2)
	}
	d.denseNames = append(d.denseNames[:0], typedColumnAdapterPrimaryIDColumn)
	hasRetainedLocator := part.Options.IncludeRetainedLocator
	if hasRetainedLocator {
		if _, ok := part.Part.Columns[typedColumnAdapterRetainedLocatorColumn]; !ok {
			return fmt.Errorf("collections: typed-column adapter missing retained-locator column %q", typedColumnAdapterRetainedLocatorColumn)
		}
		d.denseNames = append(d.denseNames, typedColumnAdapterRetainedLocatorColumn)
	}
	d.denseColIndices = d.denseColIndices[:0]

	for i, col := range part.Columns {
		c := &d.columns[i]
		c.colName = col.Definition.Name
		c.valueType = col.Field.ValueType
		c.scalarType = typedColumnCompactScalarTypeFor(string(col.Field.ValueType))
		c.dictByCode = nil
		c.revDict = nil
		c.fallbackVals = nil
		c.kind = gsPartColNone

		if col.Field.Nullable {
			partCol, ok := part.Part.Columns[col.Definition.Name]
			if !ok {
				return fmt.Errorf("collections: typed-column adapter missing column %q", col.Definition.Name)
			}
			if partCol.Definition.Encoding != typedcolumn.EncodingNullableInt64 {
				return fmt.Errorf("collections: typed-column adapter nullable column %q encoding=%s want %s", col.Definition.Name, partCol.Definition.Encoding, typedcolumn.EncodingNullableInt64)
			}
			if cap(c.i64) < rows {
				c.i64 = make([]int64, rows)
			} else {
				c.i64 = c.i64[:rows]
			}
			if cap(c.nulls) < rows {
				c.nulls = make([]bool, rows)
			} else {
				c.nulls = c.nulls[:rows]
			}
			if cap(c.defaults) < rows {
				c.defaults = make([]bool, rows)
			} else {
				c.defaults = c.defaults[:rows]
			}
			for blockIdx, block := range partCol.Blocks {
				decodedValues, decodedNulls, decodedDefaults, err := d.reader.DecodeNullableInt64Into(
					d.nullValScratch[:0],
					d.nullFlagScratch[:0],
					d.defFlagScratch[:0],
					block.Granule,
				)
				if err != nil {
					return fmt.Errorf("collections: typed-column adapter nullable column %q block %d: %w", col.Definition.Name, blockIdx, err)
				}
				d.nullValScratch = decodedValues
				d.nullFlagScratch = decodedNulls
				d.defFlagScratch = decodedDefaults
				blockRows := block.Descriptor.RowCount
				if len(decodedValues) != blockRows || len(decodedNulls) != blockRows || len(decodedDefaults) != blockRows {
					return fmt.Errorf("collections: typed-column adapter nullable column %q block %d decoded rows mismatch", col.Definition.Name, blockIdx)
				}
				first := block.Descriptor.FirstRow
				if first < 0 || first+blockRows > rows {
					return fmt.Errorf("collections: typed-column adapter nullable column %q block %d rows %d..%d outside rows=%d", col.Definition.Name, blockIdx, first, first+blockRows, rows)
				}
				copy(c.i64[first:first+blockRows], decodedValues)
				copy(c.nulls[first:first+blockRows], decodedNulls)
				copy(c.defaults[first:first+blockRows], decodedDefaults)
			}
			c.dictByCode = col.DictionaryValuesByCode
			c.revDict = col.ReverseDictionary
			c.kind = gsPartColNullableScalar
			continue
		}

		// Native float32 / float64 columns decoded directly into pointer-free typed slices.
		if col.Field.ValueType == ColumnStoreValueFloat32 && col.Definition.Type == typedcolumn.ColumnTypeFloat32 {
			partCol, ok := part.Part.Columns[col.Definition.Name]
			if !ok {
				return fmt.Errorf("collections: typed-column adapter missing column %q", col.Definition.Name)
			}
			if partCol.Definition.Type != typedcolumn.ColumnTypeFloat32 || !isTypedColumnNativeFloat32Encoding(partCol.Definition.Encoding) {
				return fmt.Errorf("collections: typed-column adapter native float32 column %q type=%s encoding=%s", col.Definition.Name, partCol.Definition.Type, partCol.Definition.Encoding)
			}
			if cap(c.f32) < rows {
				c.f32 = make([]float32, rows)
			} else {
				c.f32 = c.f32[:rows]
			}
			for blockIdx, block := range partCol.Blocks {
				first := block.Descriptor.FirstRow
				blockRows := block.Descriptor.RowCount
				if first < 0 || blockRows < 0 || first > rows-blockRows {
					return fmt.Errorf("collections: typed-column adapter native float32 column %q block %d rows %d..%d outside rows=%d", col.Definition.Name, blockIdx, first, first+blockRows, rows)
				}
				vals, err := d.reader.DecodeFloat32Into(d.f32Scratch[:0], block.Granule)
				if err != nil {
					return fmt.Errorf("collections: typed-column adapter native float32 column %q block %d: %w", col.Definition.Name, blockIdx, err)
				}
				d.f32Scratch = vals
				if len(vals) != blockRows {
					return fmt.Errorf("collections: typed-column adapter native float32 column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), blockRows)
				}
				copy(c.f32[first:first+blockRows], vals)
			}
			c.kind = gsPartColFloat32
			continue
		}
		if col.Field.ValueType == ColumnStoreValueDouble && col.Definition.Type == typedcolumn.ColumnTypeFloat64 {
			partCol, ok := part.Part.Columns[col.Definition.Name]
			if !ok {
				return fmt.Errorf("collections: typed-column adapter missing column %q", col.Definition.Name)
			}
			if partCol.Definition.Type != typedcolumn.ColumnTypeFloat64 || !isTypedColumnNativeFloat64Encoding(partCol.Definition.Encoding) {
				return fmt.Errorf("collections: typed-column adapter native float64 column %q type=%s encoding=%s", col.Definition.Name, partCol.Definition.Type, partCol.Definition.Encoding)
			}
			if cap(c.f64) < rows {
				c.f64 = make([]float64, rows)
			} else {
				c.f64 = c.f64[:rows]
			}
			for blockIdx, block := range partCol.Blocks {
				first := block.Descriptor.FirstRow
				blockRows := block.Descriptor.RowCount
				if first < 0 || blockRows < 0 || first > rows-blockRows {
					return fmt.Errorf("collections: typed-column adapter native float64 column %q block %d rows %d..%d outside rows=%d", col.Definition.Name, blockIdx, first, first+blockRows, rows)
				}
				vals, err := d.reader.DecodeFloat64Into(d.f64Scratch[:0], block.Granule)
				if err != nil {
					return fmt.Errorf("collections: typed-column adapter native float64 column %q block %d: %w", col.Definition.Name, blockIdx, err)
				}
				d.f64Scratch = vals
				if len(vals) != blockRows {
					return fmt.Errorf("collections: typed-column adapter native float64 column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), blockRows)
				}
				copy(c.f64[first:first+blockRows], vals)
			}
			c.kind = gsPartColFloat64
			continue
		}

		// Native primitive scalar integer columns decoded directly into exact-width pointer-free slices.
		if typedColumnAdapterPrimitiveScalarColumnType(col.Definition.Type) {
			partCol, ok := part.Part.Columns[col.Definition.Name]
			if !ok {
				return fmt.Errorf("collections: typed-column adapter missing column %q", col.Definition.Name)
			}
			if partCol.Definition.Type != col.Definition.Type || partCol.Definition.Encoding != col.Definition.Encoding {
				return fmt.Errorf("collections: typed-column adapter column %q type/encoding=(%s,%s) want (%s,%s)", col.Definition.Name, partCol.Definition.Type, partCol.Definition.Encoding, col.Definition.Type, col.Definition.Encoding)
			}
			switch col.Field.ValueType {
			case ColumnStoreValueInt8:
				if cap(c.i8) < rows {
					c.i8 = make([]int8, rows)
				} else {
					c.i8 = c.i8[:rows]
				}
				for blockIdx, block := range partCol.Blocks {
					first, blockRows := block.Descriptor.FirstRow, block.Descriptor.RowCount
					if first < 0 || blockRows < 0 || first > rows-blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d rows %d..%d outside part rows=%d", col.Definition.Name, blockIdx, first, first+blockRows, rows)
					}
					vals, err := d.reader.DecodeInt8Into(d.i8Scratch[:0], block.Granule)
					if err != nil {
						return fmt.Errorf("collections: typed-column adapter column %q block %d: %w", col.Definition.Name, blockIdx, err)
					}
					d.i8Scratch = vals
					if len(vals) != blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), blockRows)
					}
					copy(c.i8[first:first+blockRows], vals)
				}
				c.kind = gsPartColInt8
				continue
			case ColumnStoreValueUint8:
				if cap(c.u8) < rows {
					c.u8 = make([]uint8, rows)
				} else {
					c.u8 = c.u8[:rows]
				}
				for blockIdx, block := range partCol.Blocks {
					first, blockRows := block.Descriptor.FirstRow, block.Descriptor.RowCount
					if first < 0 || blockRows < 0 || first > rows-blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d rows %d..%d outside part rows=%d", col.Definition.Name, blockIdx, first, first+blockRows, rows)
					}
					vals, err := d.reader.DecodeUint8Into(d.u8Scratch[:0], block.Granule)
					if err != nil {
						return fmt.Errorf("collections: typed-column adapter column %q block %d: %w", col.Definition.Name, blockIdx, err)
					}
					d.u8Scratch = vals
					if len(vals) != blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), blockRows)
					}
					copy(c.u8[first:first+blockRows], vals)
				}
				c.kind = gsPartColUint8
				continue
			case ColumnStoreValueInt16:
				if cap(c.i16) < rows {
					c.i16 = make([]int16, rows)
				} else {
					c.i16 = c.i16[:rows]
				}
				for blockIdx, block := range partCol.Blocks {
					first, blockRows := block.Descriptor.FirstRow, block.Descriptor.RowCount
					if first < 0 || blockRows < 0 || first > rows-blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d rows %d..%d outside part rows=%d", col.Definition.Name, blockIdx, first, first+blockRows, rows)
					}
					vals, err := d.reader.DecodeInt16Into(d.i16Scratch[:0], block.Granule)
					if err != nil {
						return fmt.Errorf("collections: typed-column adapter column %q block %d: %w", col.Definition.Name, blockIdx, err)
					}
					d.i16Scratch = vals
					if len(vals) != blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), blockRows)
					}
					copy(c.i16[first:first+blockRows], vals)
				}
				c.kind = gsPartColInt16
				continue
			case ColumnStoreValueUint16:
				if cap(c.u16) < rows {
					c.u16 = make([]uint16, rows)
				} else {
					c.u16 = c.u16[:rows]
				}
				for blockIdx, block := range partCol.Blocks {
					first, blockRows := block.Descriptor.FirstRow, block.Descriptor.RowCount
					if first < 0 || blockRows < 0 || first > rows-blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d rows %d..%d outside part rows=%d", col.Definition.Name, blockIdx, first, first+blockRows, rows)
					}
					vals, err := d.reader.DecodeUint16Into(d.u16Scratch[:0], block.Granule)
					if err != nil {
						return fmt.Errorf("collections: typed-column adapter column %q block %d: %w", col.Definition.Name, blockIdx, err)
					}
					d.u16Scratch = vals
					if len(vals) != blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), blockRows)
					}
					copy(c.u16[first:first+blockRows], vals)
				}
				c.kind = gsPartColUint16
				continue
			case ColumnStoreValueInt32:
				if cap(c.i32) < rows {
					c.i32 = make([]int32, rows)
				} else {
					c.i32 = c.i32[:rows]
				}
				for blockIdx, block := range partCol.Blocks {
					first, blockRows := block.Descriptor.FirstRow, block.Descriptor.RowCount
					if first < 0 || blockRows < 0 || first > rows-blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d rows %d..%d outside part rows=%d", col.Definition.Name, blockIdx, first, first+blockRows, rows)
					}
					vals, err := d.reader.DecodeInt32Into(d.i32Scratch[:0], block.Granule)
					if err != nil {
						return fmt.Errorf("collections: typed-column adapter column %q block %d: %w", col.Definition.Name, blockIdx, err)
					}
					d.i32Scratch = vals
					if len(vals) != blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), blockRows)
					}
					copy(c.i32[first:first+blockRows], vals)
				}
				c.kind = gsPartColInt32
				continue
			case ColumnStoreValueUint32:
				if cap(c.u32) < rows {
					c.u32 = make([]uint32, rows)
				} else {
					c.u32 = c.u32[:rows]
				}
				for blockIdx, block := range partCol.Blocks {
					first, blockRows := block.Descriptor.FirstRow, block.Descriptor.RowCount
					if first < 0 || blockRows < 0 || first > rows-blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d rows %d..%d outside part rows=%d", col.Definition.Name, blockIdx, first, first+blockRows, rows)
					}
					vals, err := d.reader.DecodeUint32Into(d.u32Scratch[:0], block.Granule)
					if err != nil {
						return fmt.Errorf("collections: typed-column adapter column %q block %d: %w", col.Definition.Name, blockIdx, err)
					}
					d.u32Scratch = vals
					if len(vals) != blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), blockRows)
					}
					copy(c.u32[first:first+blockRows], vals)
				}
				c.kind = gsPartColUint32
				continue
			case ColumnStoreValueUint64:
				if cap(c.u64) < rows {
					c.u64 = make([]uint64, rows)
				} else {
					c.u64 = c.u64[:rows]
				}
				for blockIdx, block := range partCol.Blocks {
					first, blockRows := block.Descriptor.FirstRow, block.Descriptor.RowCount
					if first < 0 || blockRows < 0 || first > rows-blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d rows %d..%d outside part rows=%d", col.Definition.Name, blockIdx, first, first+blockRows, rows)
					}
					vals, err := d.reader.DecodeUint64Into(d.u64Scratch[:0], block.Granule)
					if err != nil {
						return fmt.Errorf("collections: typed-column adapter column %q block %d: %w", col.Definition.Name, blockIdx, err)
					}
					d.u64Scratch = vals
					if len(vals) != blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), blockRows)
					}
					copy(c.u64[first:first+blockRows], vals)
				}
				c.kind = gsPartColUint64
				continue
			}
		}

		if isTypedColumnCompactDenseScalar(col) {
			d.denseNames = append(d.denseNames, col.Definition.Name)
			d.denseColIndices = append(d.denseColIndices, i)
			c.dictByCode = col.DictionaryValuesByCode
			c.revDict = col.ReverseDictionary
			switch col.Field.ValueType {
			case ColumnStoreValueInt64:
				c.kind = gsPartColInt64
			case ColumnStoreValueBool:
				c.kind = gsPartColBool
			case ColumnStoreValueString:
				c.kind = gsPartColString
			case ColumnStoreValueFloat32:
				c.kind = gsPartColInt64Float32
			case ColumnStoreValueDouble:
				c.kind = gsPartColInt64Float64
			}
			continue
		}

		// Fallback for vectors, bytes, lists, float16/bfloat16.
		vals, err := part.scanColumnValues(col.Definition.Name)
		if err != nil {
			return err
		}
		if len(vals) != rows {
			return fmt.Errorf("collections: typed-column adapter column %q rows=%d want %d", col.Definition.Name, len(vals), rows)
		}
		c.fallbackVals = vals
		c.kind = gsPartColFallback
	}

	// Batch-decode primaryIDs and all dense int64/bool/string columns in one pass
	// reusing d.scanDst slices across parts.
	scan, err := part.Part.NewScanner().ScanProjectedInto(d.scanDst, d.denseNames)
	if err != nil {
		return err
	}
	ids := scan.Columns[typedColumnAdapterPrimaryIDColumn]
	if len(ids) != rows {
		return fmt.Errorf("collections: typed-column adapter primary_id rows=%d want %d", len(ids), rows)
	}
	d.rows = rows
	d.primaryIDs = ids
	if hasRetainedLocator {
		rawLocs := scan.Columns[typedColumnAdapterRetainedLocatorColumn]
		if len(rawLocs) != rows {
			return fmt.Errorf("collections: typed-column adapter retained_locator rows=%d want %d", len(rawLocs), rows)
		}
		if cap(d.retainedLocators) < rows {
			d.retainedLocators = make([]uint64, rows)
		} else {
			d.retainedLocators = d.retainedLocators[:rows]
		}
		for i, v := range rawLocs {
			d.retainedLocators[i] = uint64(v)
		}
	} else {
		d.retainedLocators = d.retainedLocators[:0]
	}

	identity := true
	for row, id := range ids {
		if id != int64(row) {
			identity = false
			break
		}
	}
	if identity {
		d.hasRowByPrimaryID = false
	} else {
		if cap(d.rowByPrimaryID) < rows {
			d.rowByPrimaryID = make([]int, rows)
		} else {
			d.rowByPrimaryID = d.rowByPrimaryID[:rows]
		}
		for i := range d.rowByPrimaryID {
			d.rowByPrimaryID[i] = -1
		}
		for partRow, primaryID := range ids {
			if primaryID < 0 || primaryID >= int64(rows) {
				return fmt.Errorf("collections: typed-column reconstruction primary_id=%d outside rows=%d", primaryID, rows)
			}
			idx := int(primaryID)
			if d.rowByPrimaryID[idx] >= 0 {
				return fmt.Errorf("collections: typed-column reconstruction duplicate primary_id=%d", primaryID)
			}
			d.rowByPrimaryID[idx] = partRow
		}
		for primaryID, partRow := range d.rowByPrimaryID {
			if partRow < 0 {
				return fmt.Errorf("collections: typed-column reconstruction missing primary_id=%d", primaryID)
			}
		}
		d.hasRowByPrimaryID = true
	}

	for _, colIdx := range d.denseColIndices {
		c := &d.columns[colIdx]
		encoded := scan.Columns[c.colName]
		if len(encoded) != rows {
			return fmt.Errorf("collections: typed-column adapter column %q rows=%d want %d", c.colName, len(encoded), rows)
		}
		c.i64 = encoded
	}
	return nil
}

func (c *Collection) loadInsertOnlyPointerFreePart(
	state columnStoreCompactionState,
	generation uint64,
	fields []TypedStorageField,
	dictModes map[string]typedColumnAdapterDictionaryMode,
	typedCache *typedColumnPartReconstructionCache,
	dst *globalSortTypedPartBuffer,
) error {
	ref, found, err := c.typedColumnPartRefForGenerationWithCache(state.snap, state.baseRoot, state.cfg, generation, typedCache)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("collections: typed-column reconstruction missing typed_column_part asset for generation=%d", generation)
	}
	raw, err := typedCache.ReadCache.read(ref.Ref, nil)
	if err != nil {
		return fmt.Errorf("collections: typed-column reconstruction read generation=%d part_id=%d: %w", ref.Ref.Generation, ref.Ref.PartID, err)
	}
	// TreeDB is pre-alpha; omit-PK retained-non-column parts MUST carry the
	// implicit __treedb_retained_locator column (fail closed if absent rather
	// than synthesizing empty locators and silently dropping undeclared fields).
	part, err := typedColumnAdapterPartFromBytesForReconstruction(typedColumnAdapterOptions{
		Fields:                 fields,
		SchemaVersion:          uint32(state.cfg.SchemaHash),
		DictionaryModes:        dictModes,
		IncludeRetainedLocator: columnStoreUsesImplicitRetainedLocator(state.cfg),
	}, raw)
	if err != nil {
		return fmt.Errorf("collections: typed-column reconstruction decode generation=%d part_id=%d: %w", ref.Ref.Generation, ref.Ref.PartID, err)
	}
	if err := dst.decodeFromPart(part); err != nil {
		return err
	}
	if len(dst.columns) != len(fields) {
		return fmt.Errorf("collections: typed-column reconstruction decoded fields=%d want %d", len(dst.columns), len(fields))
	}
	return nil
}

func appendPointerFreePartToCompactBucket(
	bucket *compactSortBucket,
	partIDs *globalSortPartIDs,
	rowCount int,
	colRoutes []insertOnlyColumnRoute,
	partBuf *globalSortTypedPartBuffer,
	remapScratch *globalSortSpillDecodeScratch,
) error {
	if rowCount == 0 {
		return nil
	}
	bucket.declaredStrCopyBytesValid = false
	baseRows := bucket.rows
	if partIDs.isDenseRange {
		need := rowCount * 8
		if uint64(len(bucket.idArena))+uint64(need) > math.MaxUint32 {
			return fmt.Errorf("collections: insert-only merge bucket id arena exceeds uint32 capacity")
		}
		baseIDOff := len(bucket.idArena)
		bucket.idArena = slices.Grow(bucket.idArena, need)[:baseIDOff+need]
		bucket.idOffsets = slices.Grow(bucket.idOffsets, rowCount)
		baseID := partIDs.baseID
		out := bucket.idArena[baseIDOff:]
		for i := 0; i < rowCount; i++ {
			off := i * 8
			binary.BigEndian.PutUint64(out[off:off+8], baseID+uint64(i))
			bucket.idOffsets = append(bucket.idOffsets, uint32(baseIDOff+off+8))
		}
	} else if partIDs.fixedWidth > 0 {
		w := partIDs.fixedWidth
		need := rowCount * w
		if uint64(len(bucket.idArena))+uint64(need) > math.MaxUint32 {
			return fmt.Errorf("collections: insert-only merge bucket id arena exceeds uint32 capacity")
		}
		baseIDOff := len(bucket.idArena)
		bucket.idArena = append(bucket.idArena, partIDs.arena[:need]...)
		bucket.idOffsets = slices.Grow(bucket.idOffsets, rowCount)
		for i := 0; i < rowCount; i++ {
			bucket.idOffsets = append(bucket.idOffsets, uint32(baseIDOff+(i+1)*w))
		}
	} else {
		if uint64(len(bucket.idArena))+uint64(len(partIDs.arena)) > math.MaxUint32 {
			return fmt.Errorf("collections: insert-only merge bucket id arena exceeds uint32 capacity")
		}
		baseIDOff := uint32(len(bucket.idArena))
		bucket.idArena = append(bucket.idArena, partIDs.arena...)
		bucket.idOffsets = slices.Grow(bucket.idOffsets, rowCount)
		for i := 1; i <= rowCount; i++ {
			bucket.idOffsets = append(bucket.idOffsets, baseIDOff+partIDs.offsets[i])
		}
	}

	identity := !partBuf.hasRowByPrimaryID
	var rowMap []int
	if !identity {
		rowMap = partBuf.rowByPrimaryID[:rowCount]
	}

	for ci := range bucket.cols {
		dstCol := &bucket.cols[ci]
		route := colRoutes[ci]
		srcCol := &partBuf.columns[route.srcIdx]
		vt := dstCol.spec.ValueType

		if !dstCol.isCompactScalar() {
			dstCol.fallback = slices.Grow(dstCol.fallback, rowCount)
			var dv columnDeclaredValue
			for i := 0; i < rowCount; i++ {
				pr := i
				if !identity {
					pr = rowMap[i]
				}
				if err := partBuf.writeValueAt(route.srcIdx, pr, &dv); err != nil {
					return err
				}
				dstCol.appendFallback(dv)
			}
			continue
		}

		if srcCol.kind == gsPartColNullableScalar {
			dstCol.ensureFlags(baseRows)
			baseF := len(dstCol.flags)
			dstCol.flags = slices.Grow(dstCol.flags, rowCount)[:baseF+rowCount]
			dstF := dstCol.flags[baseF:]
			srcNulls := srcCol.nulls
			srcDefaults := srcCol.defaults
			srcVals := srcCol.i64
			for i := 0; i < rowCount; i++ {
				pr := i
				if !identity {
					pr = rowMap[i]
				}
				if srcNulls[pr] {
					dstF[i] = compactFlagNull
				} else if srcDefaults[pr] {
					dstF[i] = compactFlagMissing
				} else {
					dstF[i] = compactFlagPresent
				}
			}
			switch vt {
			case ColumnStoreValueInt64:
				base := len(dstCol.i64)
				dstCol.i64 = slices.Grow(dstCol.i64, rowCount)[:base+rowCount]
				dst := dstCol.i64[base:]
				for i := 0; i < rowCount; i++ {
					if dstF[i] == compactFlagPresent {
						pr := i
						if !identity {
							pr = rowMap[i]
						}
						dst[i] = srcVals[pr]
					} else {
						dst[i] = 0
					}
				}
			case ColumnStoreValueDouble:
				base := len(dstCol.f64)
				dstCol.f64 = slices.Grow(dstCol.f64, rowCount)[:base+rowCount]
				dst := dstCol.f64[base:]
				for i := 0; i < rowCount; i++ {
					if dstF[i] == compactFlagPresent {
						pr := i
						if !identity {
							pr = rowMap[i]
						}
						dst[i] = math.Float64frombits(uint64(srcVals[pr]))
					} else {
						dst[i] = 0
					}
				}
			case ColumnStoreValueFloat32:
				base := len(dstCol.f32)
				dstCol.f32 = slices.Grow(dstCol.f32, rowCount)[:base+rowCount]
				dst := dstCol.f32[base:]
				for i := 0; i < rowCount; i++ {
					if dstF[i] == compactFlagPresent {
						pr := i
						if !identity {
							pr = rowMap[i]
						}
						raw := srcVals[pr]
						if uint64(raw) > uint64(^uint32(0)) {
							return fmt.Errorf("collections: typed-column adapter row %d column %q: float32 encoded bits %d outside uint32", pr, srcCol.colName, raw)
						}
						dst[i] = math.Float32frombits(uint32(raw))
					} else {
						dst[i] = 0
					}
				}
			case ColumnStoreValueBool:
				base := len(dstCol.bools)
				dstCol.bools = slices.Grow(dstCol.bools, rowCount)[:base+rowCount]
				dst := dstCol.bools[base:]
				for i := 0; i < rowCount; i++ {
					if dstF[i] == compactFlagPresent {
						pr := i
						if !identity {
							pr = rowMap[i]
						}
						raw := srcVals[pr]
						if uint64(raw) > 1 {
							return fmt.Errorf("collections: typed-column adapter row %d column %q: bool encoded value %d outside 0/1", pr, srcCol.colName, raw)
						}
						dst[i] = raw != 0
					} else {
						dst[i] = false
					}
				}
			case ColumnStoreValueString:
				base := len(dstCol.codes)
				dstCol.codes = slices.Grow(dstCol.codes, rowCount)[:base+rowCount]
				dst := dstCol.codes[base:]
				if len(srcCol.dictByCode) > 0 {
					dictLen := len(srcCol.dictByCode)
					remap := remapScratch.ensureRemap(dictLen)
					if dstCol.strDict.count() == 0 && dictLen > 0 {
						dstCol.strDict.reserve(dictLen, dictLen*16)
						for sc, s := range srcCol.dictByCode {
							code, err := dstCol.strDict.appendUniqueString(s)
							if err != nil {
								return err
							}
							remap[sc] = code
						}
					} else {
						for sc, s := range srcCol.dictByCode {
							code, _, err := dstCol.strDict.internString(s)
							if err != nil {
								return err
							}
							remap[sc] = code
						}
					}
					for i := 0; i < rowCount; i++ {
						if dstF[i] != compactFlagPresent {
							dst[i] = 0
							continue
						}
						pr := i
						if !identity {
							pr = rowMap[i]
						}
						raw := srcVals[pr]
						if uint64(raw) >= uint64(dictLen) {
							return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", pr, srcCol.colName, raw)
						}
						dst[i] = remap[raw]
					}
				} else {
					for i := 0; i < rowCount; i++ {
						if dstF[i] != compactFlagPresent {
							dst[i] = 0
							continue
						}
						pr := i
						if !identity {
							pr = rowMap[i]
						}
						raw := srcVals[pr]
						text, ok := srcCol.revDict[raw]
						if !ok {
							return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", pr, srcCol.colName, raw)
						}
						code, _, err := dstCol.strDict.intern([]byte(text))
						if err != nil {
							return err
						}
						dst[i] = code
					}
				}
			default:
				return fmt.Errorf("collections: insert-only merge unsupported nullable scalar type %q", vt)
			}
			continue
		}

		if dstCol.flags != nil && srcCol.kind != gsPartColFallback && srcCol.kind != gsPartColNone {
			baseF := len(dstCol.flags)
			dstCol.flags = slices.Grow(dstCol.flags, rowCount)[:baseF+rowCount]
			dstF := dstCol.flags[baseF:]
			for i := range dstF {
				dstF[i] = compactFlagPresent
			}
		}

		switch srcCol.kind {
		case gsPartColInt64:
			if identity {
				dstCol.i64 = append(dstCol.i64, srcCol.i64[:rowCount]...)
			} else {
				base := len(dstCol.i64)
				dstCol.i64 = slices.Grow(dstCol.i64, rowCount)[:base+rowCount]
				dst := dstCol.i64[base:]
				src := srcCol.i64
				for i, pr := range rowMap {
					dst[i] = src[pr]
				}
			}
		case gsPartColInt32:
			if identity {
				dstCol.i32 = append(dstCol.i32, srcCol.i32[:rowCount]...)
			} else {
				base := len(dstCol.i32)
				dstCol.i32 = slices.Grow(dstCol.i32, rowCount)[:base+rowCount]
				dst := dstCol.i32[base:]
				src := srcCol.i32
				for i, pr := range rowMap {
					dst[i] = src[pr]
				}
			}
		case gsPartColInt16:
			if identity {
				dstCol.i16 = append(dstCol.i16, srcCol.i16[:rowCount]...)
			} else {
				base := len(dstCol.i16)
				dstCol.i16 = slices.Grow(dstCol.i16, rowCount)[:base+rowCount]
				dst := dstCol.i16[base:]
				src := srcCol.i16
				for i, pr := range rowMap {
					dst[i] = src[pr]
				}
			}
		case gsPartColInt8:
			if identity {
				dstCol.i8 = append(dstCol.i8, srcCol.i8[:rowCount]...)
			} else {
				base := len(dstCol.i8)
				dstCol.i8 = slices.Grow(dstCol.i8, rowCount)[:base+rowCount]
				dst := dstCol.i8[base:]
				src := srcCol.i8
				for i, pr := range rowMap {
					dst[i] = src[pr]
				}
			}
		case gsPartColUint64:
			if identity {
				dstCol.u64 = append(dstCol.u64, srcCol.u64[:rowCount]...)
			} else {
				base := len(dstCol.u64)
				dstCol.u64 = slices.Grow(dstCol.u64, rowCount)[:base+rowCount]
				dst := dstCol.u64[base:]
				src := srcCol.u64
				for i, pr := range rowMap {
					dst[i] = src[pr]
				}
			}
		case gsPartColUint32:
			if identity {
				dstCol.u32 = append(dstCol.u32, srcCol.u32[:rowCount]...)
			} else {
				base := len(dstCol.u32)
				dstCol.u32 = slices.Grow(dstCol.u32, rowCount)[:base+rowCount]
				dst := dstCol.u32[base:]
				src := srcCol.u32
				for i, pr := range rowMap {
					dst[i] = src[pr]
				}
			}
		case gsPartColUint16:
			if identity {
				dstCol.u16 = append(dstCol.u16, srcCol.u16[:rowCount]...)
			} else {
				base := len(dstCol.u16)
				dstCol.u16 = slices.Grow(dstCol.u16, rowCount)[:base+rowCount]
				dst := dstCol.u16[base:]
				src := srcCol.u16
				for i, pr := range rowMap {
					dst[i] = src[pr]
				}
			}
		case gsPartColUint8:
			if identity {
				dstCol.u8 = append(dstCol.u8, srcCol.u8[:rowCount]...)
			} else {
				base := len(dstCol.u8)
				dstCol.u8 = slices.Grow(dstCol.u8, rowCount)[:base+rowCount]
				dst := dstCol.u8[base:]
				src := srcCol.u8
				for i, pr := range rowMap {
					dst[i] = src[pr]
				}
			}
		case gsPartColFloat64:
			if identity {
				dstCol.f64 = append(dstCol.f64, srcCol.f64[:rowCount]...)
			} else {
				base := len(dstCol.f64)
				dstCol.f64 = slices.Grow(dstCol.f64, rowCount)[:base+rowCount]
				dst := dstCol.f64[base:]
				src := srcCol.f64
				for i, pr := range rowMap {
					dst[i] = src[pr]
				}
			}
		case gsPartColFloat32:
			if identity {
				dstCol.f32 = append(dstCol.f32, srcCol.f32[:rowCount]...)
			} else {
				base := len(dstCol.f32)
				dstCol.f32 = slices.Grow(dstCol.f32, rowCount)[:base+rowCount]
				dst := dstCol.f32[base:]
				src := srcCol.f32
				for i, pr := range rowMap {
					dst[i] = src[pr]
				}
			}
		case gsPartColInt64Float64:
			base := len(dstCol.f64)
			dstCol.f64 = slices.Grow(dstCol.f64, rowCount)[:base+rowCount]
			dst := dstCol.f64[base:]
			src := srcCol.i64
			if identity {
				for i := 0; i < rowCount; i++ {
					dst[i] = math.Float64frombits(uint64(src[i]))
				}
			} else {
				for i, pr := range rowMap {
					dst[i] = math.Float64frombits(uint64(src[pr]))
				}
			}
		case gsPartColInt64Float32:
			base := len(dstCol.f32)
			dstCol.f32 = slices.Grow(dstCol.f32, rowCount)[:base+rowCount]
			dst := dstCol.f32[base:]
			src := srcCol.i64
			for i := 0; i < rowCount; i++ {
				pr := i
				if !identity {
					pr = rowMap[i]
				}
				raw := src[pr]
				if uint64(raw) > uint64(^uint32(0)) {
					return fmt.Errorf("collections: typed-column adapter row %d column %q: float32 encoded bits %d outside uint32", pr, srcCol.colName, raw)
				}
				dst[i] = math.Float32frombits(uint32(raw))
			}
		case gsPartColBool:
			base := len(dstCol.bools)
			dstCol.bools = slices.Grow(dstCol.bools, rowCount)[:base+rowCount]
			dst := dstCol.bools[base:]
			src := srcCol.i64
			for i := 0; i < rowCount; i++ {
				pr := i
				if !identity {
					pr = rowMap[i]
				}
				raw := src[pr]
				if uint64(raw) > 1 {
					return fmt.Errorf("collections: typed-column adapter row %d column %q: bool encoded value %d outside 0/1", pr, srcCol.colName, raw)
				}
				dst[i] = raw != 0
			}
		case gsPartColString:
			base := len(dstCol.codes)
			dstCol.codes = slices.Grow(dstCol.codes, rowCount)[:base+rowCount]
			dst := dstCol.codes[base:]
			src := srcCol.i64
			if len(srcCol.dictByCode) > 0 {
				dictLen := len(srcCol.dictByCode)
				remap := remapScratch.ensureRemap(dictLen)
				if dstCol.strDict.count() == 0 && dictLen > 0 {
					dstCol.strDict.reserve(dictLen, dictLen*16)
					for sc, s := range srcCol.dictByCode {
						code, err := dstCol.strDict.appendUniqueString(s)
						if err != nil {
							return err
						}
						remap[sc] = code
					}
				} else {
					for sc, s := range srcCol.dictByCode {
						code, _, err := dstCol.strDict.internString(s)
						if err != nil {
							return err
						}
						remap[sc] = code
					}
				}
				if identity {
					for i := 0; i < rowCount; i++ {
						raw := src[i]
						if uint64(raw) >= uint64(dictLen) {
							return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", i, srcCol.colName, raw)
						}
						dst[i] = remap[raw]
					}
				} else {
					for i, pr := range rowMap {
						raw := src[pr]
						if uint64(raw) >= uint64(dictLen) {
							return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", pr, srcCol.colName, raw)
						}
						dst[i] = remap[raw]
					}
				}
			} else {
				for i := 0; i < rowCount; i++ {
					pr := i
					if !identity {
						pr = rowMap[i]
					}
					raw := src[pr]
					text, ok := srcCol.revDict[raw]
					if !ok {
						return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", pr, srcCol.colName, raw)
					}
					code, _, err := dstCol.strDict.intern([]byte(text))
					if err != nil {
						return err
					}
					dst[i] = code
				}
			}
		default:
			var dv columnDeclaredValue
			for i := 0; i < rowCount; i++ {
				pr := i
				if !identity {
					pr = rowMap[i]
				}
				if err := partBuf.writeValueAt(route.srcIdx, pr, &dv); err != nil {
					return err
				}
				if !dv.Present || dv.Null {
					dstCol.ensureFlags(baseRows + i)
					if !dv.Present {
						dstCol.flags = append(dstCol.flags, compactFlagMissing)
					} else {
						dstCol.flags = append(dstCol.flags, compactFlagNull)
					}
					switch vt {
					case ColumnStoreValueInt64:
						dstCol.i64 = append(dstCol.i64, 0)
					case ColumnStoreValueInt32:
						dstCol.i32 = append(dstCol.i32, 0)
					case ColumnStoreValueInt16:
						dstCol.i16 = append(dstCol.i16, 0)
					case ColumnStoreValueInt8:
						dstCol.i8 = append(dstCol.i8, 0)
					case ColumnStoreValueUint64:
						dstCol.u64 = append(dstCol.u64, 0)
					case ColumnStoreValueUint32:
						dstCol.u32 = append(dstCol.u32, 0)
					case ColumnStoreValueUint16:
						dstCol.u16 = append(dstCol.u16, 0)
					case ColumnStoreValueUint8:
						dstCol.u8 = append(dstCol.u8, 0)
					case ColumnStoreValueDouble:
						dstCol.f64 = append(dstCol.f64, 0)
					case ColumnStoreValueFloat32:
						dstCol.f32 = append(dstCol.f32, 0)
					case ColumnStoreValueBool:
						dstCol.bools = append(dstCol.bools, false)
					case ColumnStoreValueString:
						dstCol.codes = append(dstCol.codes, 0)
					}
					continue
				}
				if dstCol.flags != nil {
					dstCol.flags = append(dstCol.flags, compactFlagPresent)
				}
				switch vt {
				case ColumnStoreValueInt64:
					dstCol.i64 = append(dstCol.i64, dv.Int64)
				case ColumnStoreValueInt32:
					dstCol.i32 = append(dstCol.i32, dv.Int32)
				case ColumnStoreValueInt16:
					dstCol.i16 = append(dstCol.i16, dv.Int16)
				case ColumnStoreValueInt8:
					dstCol.i8 = append(dstCol.i8, dv.Int8)
				case ColumnStoreValueUint64:
					dstCol.u64 = append(dstCol.u64, dv.Uint64)
				case ColumnStoreValueUint32:
					dstCol.u32 = append(dstCol.u32, dv.Uint32)
				case ColumnStoreValueUint16:
					dstCol.u16 = append(dstCol.u16, dv.Uint16)
				case ColumnStoreValueUint8:
					dstCol.u8 = append(dstCol.u8, dv.Uint8)
				case ColumnStoreValueDouble:
					dstCol.f64 = append(dstCol.f64, dv.Double)
				case ColumnStoreValueFloat32:
					dstCol.f32 = append(dstCol.f32, dv.Float32)
				case ColumnStoreValueBool:
					dstCol.bools = append(dstCol.bools, dv.Bool)
				case ColumnStoreValueString:
					code, _, err := dstCol.strDict.intern([]byte(dv.String))
					if err != nil {
						return err
					}
					dstCol.codes = append(dstCol.codes, code)
				}
			}
		}
	}
	if len(partBuf.retainedLocators) > 0 {
		if len(bucket.retainedLocators) != baseRows {
			return fmt.Errorf("collections: insert-only merge bucket retained_locator len=%d want %d", len(bucket.retainedLocators), baseRows)
		}
		bucket.retainedLocators = slices.Grow(bucket.retainedLocators, rowCount)[:baseRows+rowCount]
		dstLocs := bucket.retainedLocators[baseRows:]
		if identity {
			copy(dstLocs, partBuf.retainedLocators[:rowCount])
		} else {
			for i := 0; i < rowCount; i++ {
				dstLocs[i] = partBuf.retainedLocators[rowMap[i]]
			}
		}
	} else if len(bucket.retainedLocators) > 0 {
		return fmt.Errorf("collections: insert-only merge missing retained locators in source part (bucket already has %d)", len(bucket.retainedLocators))
	}
	bucket.rows += rowCount
	return nil
}

type insertOnlyMergeWindowWorkerScratch struct {
	bucket       *compactSortBucket
	partBuf      globalSortTypedPartBuffer
	partIDs      globalSortPartIDs
	remapScratch globalSortSpillDecodeScratch
	batchScratch compactBucketBatchScratch
	rawScratch   []byte
}

func (c *Collection) materializeInsertOnlyWindowIntoCompactBucket(
	ctx context.Context,
	state columnStoreCompactionState,
	scanCtx *insertOnlyMergeWaveScanContext,
	winGens []uint64,
	readIntegrity ColumnAssetReadIntegrity,
	ws *insertOnlyMergeWindowWorkerScratch,
) (int64, error) {
	view := scanCtx.filteredViewForGenerations(winGens)
	if len(view.AssetRefs) == 0 {
		return 0, nil
	}

	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
	if err != nil {
		return 0, err
	}
	readCache.setCipherBound(resolveHandleColumnAssetCipher(c.db))
	readCache.operationLocal = c.nativeOperationLocalReads
	defer func() { _ = readCache.close() }()

	typedReadCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
	if err != nil {
		return 0, err
	}
	typedReadCache.setCipherBound(resolveHandleColumnAssetCipher(c.db))
	typedReadCache.operationLocal = c.nativeOperationLocalReads
	defer func() { _ = typedReadCache.close() }()

	typedCache := typedColumnPartReconstructionCache{
		ReadCache:  &typedReadCache,
		Refs:       scanCtx.typedRefs,
		RefsLoaded: scanCtx.typedRefsLoaded,
	}

	var totalBytes int64
	for assetIdx := range view.AssetRefs {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return totalBytes, err
			}
		}
		assetRef := view.AssetRefs[assetIdx]
		ref := assetRef.Ref
		ws.partIDs.reset()
		var physBytes int64
		var rowCount int
		usedFastIDs := false

		if view.Config.Enabled && view.Config.ActiveManifest != nil {
			raw, err := readCache.read(ref, ws.rawScratch)
			if err != nil {
				return totalBytes, fmt.Errorf("collections: column physical scan read generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
			}
			// The worker outlives this window. The cache reuses its own
			// pooled scratch until close, when a sibling can acquire it.
			if readCache.operationLocal {
				ws.rawScratch = raw
			}
			physBytes = int64(len(raw))
			meta, ok, err := parseColumnPhysicalAssetEncodedIDMeta(raw, ref, &view, assetRef.Reason)
			if err != nil {
				return totalBytes + physBytes, fmt.Errorf("collections: column physical scan decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
			}
			if ok {
				if meta.RowCount > 0 && meta.Operation == ColumnPublishOperationDelete {
					return totalBytes + physBytes, fmt.Errorf("collections: column physical scan decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, errors.New("collections: unexpected delete row during insert-only part merge"))
				}
				rowCount = meta.RowCount
				if rowCount > 0 {
					if meta.IsDenseIDRange {
						ws.partIDs.isDenseRange = true
						ws.partIDs.baseID = meta.BaseID
					} else if meta.IsFixedIDBlocksZSTD {
						idArena, err := decodeColumnPhysicalFixedIDBlocksIntoArena(ctx, raw, meta.FixedIDBlocks)
						if err != nil {
							if ctx != nil && ctx.Err() != nil {
								return totalBytes + physBytes, ctx.Err()
							}
							return totalBytes + physBytes, fmt.Errorf("collections: column physical scan decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
						}
						ws.partIDs.fixedWidth = meta.IDWidth
						ws.partIDs.arena = idArena
					} else {
						ws.partIDs.fixedWidth = meta.IDWidth
						need := rowCount * meta.IDWidth
						if cap(ws.partIDs.arena) < need {
							ws.partIDs.arena = make([]byte, need)
						} else {
							ws.partIDs.arena = ws.partIDs.arena[:need]
						}
						copy(ws.partIDs.arena, meta.FixedIDBytes)
					}
				}
				usedFastIDs = true
			}
		}
		if !usedFastIDs {
			subView := view
			subView.AssetRefs = view.AssetRefs[assetIdx : assetIdx+1]
			if len(view.TypedColumnPartRefs) > 0 {
				var genTyped []columnManifestAssetRefForScan
				for _, tref := range view.TypedColumnPartRefs {
					if tref.Ref.Generation == ref.Generation {
						genTyped = append(genTyped, tref)
					}
				}
				subView.TypedColumnPartRefs = genTyped
			}
			var shouldCancel func() bool
			if ctx != nil {
				shouldCancel = func() bool { return ctx.Err() != nil }
			}
			diag, err := c.scanColumnPhysicalRowsInSnapshotView(subView, columnPhysicalScanRequest{
				ReadIntegrity: readIntegrity,
				ReadCache:     &readCache,
				ShouldCancel:  shouldCancel,
				Visitor: func(row columnPhysicalScanRowView) error {
					if row.Operation == ColumnPublishOperationDelete {
						return errors.New("collections: unexpected delete row during insert-only part merge")
					}
					if len(row.Values) != 0 {
						return fmt.Errorf("collections: column reconstruction unused typed_row_asset values=%d", len(row.Values))
					}
					if err := ws.partIDs.appendID(row.ID); err != nil {
						return err
					}
					rowCount++
					return nil
				},
			})
			physBytes = diag.PhysicalBytesScanned
			if err != nil {
				return totalBytes + physBytes, err
			}
		}
		totalBytes += physBytes
		if rowCount == 0 {
			continue
		}
		if err := c.loadInsertOnlyPointerFreePart(state, ref.Generation, scanCtx.typedFields, scanCtx.typedDictModes, &typedCache, &ws.partBuf); err != nil {
			ws.partBuf.resetRefs()
			return totalBytes, fmt.Errorf("collections: column physical scan decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
		}
		if rowCount > ws.partBuf.rows {
			rows := ws.partBuf.rows
			ws.partBuf.resetRefs()
			return totalBytes, fmt.Errorf("collections: column physical scan decode generation=%d part_id=%d: collections: typed-column reconstruction row_index=%d outside typed_column_part rows=%d", ref.Generation, ref.PartID, rows, rows)
		}
		if err := appendPointerFreePartToCompactBucket(ws.bucket, &ws.partIDs, rowCount, scanCtx.colRoutes, &ws.partBuf, &ws.remapScratch); err != nil {
			ws.partBuf.resetRefs()
			return totalBytes, err
		}
		ws.partBuf.resetRefs()
	}
	ws.bucket.sealDictionaries()
	return totalBytes, nil
}

func (c *Collection) prepareColumnStoreCompactionAssetsWithConfig(state columnStoreCompactionState, cfg ColumnStoreConfig, allowCompactionZSTD bool, rows []columnDeclaredRow) (ColumnPublishPreparedAssets, error) {
	return c.prepareColumnStoreCompactionAssetsWithConfigAndWorkers(state, cfg, allowCompactionZSTD, 0, rows)
}

func (c *Collection) prepareColumnStoreCompactionAssetsWithConfigAndWorkers(state columnStoreCompactionState, cfg ColumnStoreConfig, allowCompactionZSTD bool, aggregateMetadataMaxWorkers int, rows []columnDeclaredRow) (ColumnPublishPreparedAssets, error) {
	prepared := ColumnPublishPreparedAssets{RowCount: len(rows)}
	if len(rows) == 0 {
		return prepared, nil
	}
	input := columnWritePublishInput{
		allowCompactionZSTD:         allowCompactionZSTD,
		aggregateMetadataMaxWorkers: aggregateMetadataMaxWorkers,
		meta:                        state.meta,
		operation:                   ColumnPublishOperationInsert,
		rows:                        len(rows),
		declaredRows:                rows,
		declaredRowsReady:           true,
	}
	return c.prepareColumnPhysicalAssetRowsForCompaction(prepared, input, ColumnPublishAssetPrepareInput{
		Collection:        state.meta.Name,
		ColumnStore:       cfg,
		Operation:         ColumnPublishOperationInsert,
		AppliedCommandLSN: cfg.RecoveryAuthoritativeAppliedCommandLSN,
		CurrentManifest:   cfg.ActiveManifest,
	}, rows)
}

func columnPrimaryRowLocatorRangeOverlapsAny(firstKey, lastKey []byte, prior []columnPrimaryRowLocatorWaveWindow) bool {
	for i := range prior {
		if !prior[i].hasRange {
			continue
		}
		if bytes.Compare(firstKey, prior[i].lastKey) <= 0 && bytes.Compare(lastKey, prior[i].firstKey) >= 0 {
			return true
		}
	}
	return false
}

func (c *Collection) columnStoreCompactInsertOnlyMerge(ctx context.Context, windows [][]uint64, opts ColumnStoreCompactOptions, initialStats ColumnStoreCompactStats) (ColumnStoreCompactStats, error) {
	return c.columnStoreCompactInsertOnlyMergeWithLockTimeout(ctx, windows, opts, initialStats, 0)
}

func (c *Collection) columnStoreCompactInsertOnlyMergeWithLockTimeout(ctx context.Context, windows [][]uint64, opts ColumnStoreCompactOptions, initialStats ColumnStoreCompactStats, mutationLockTimeout time.Duration) (ColumnStoreCompactStats, error) {
	stats := initialStats
	if len(windows) == 0 {
		return stats, nil
	}
	// Coalesce generation-summary sidecar refreshes across intermediate merge
	// waves and flush once for the final published generation when exiting.
	defer c.deferPendingColumnGenerationSummary(ctx)()
	maxWindowsPerCommit := opts.MaxWindowsPerCommit
	if maxWindowsPerCommit <= 0 {
		maxWindowsPerCommit = DefaultMaxInsertOnlyMergeWindowsPerCommit
	}
	memBudget := opts.WindowMemoryBudgetBytes
	if memBudget <= 0 {
		memBudget = resolveGlobalSortRawAutoTotalBudgetBytes()
	}

	type waveCandidate struct {
		windowIdx     int
		gens          []uint64
		estRows       int
		estInputBytes int64
		estMemBytes   int64
	}
	type wavePreparedItem struct {
		prepared            ColumnPublishPreparedAssets
		ownedCleanupTargets []unpublishedRebuildOwnedSegmentTarget
		physBytes           int64
		rows                int
		locator             columnPrimaryRowLocatorWaveWindow
	}
	type waveSlotResult struct {
		prepared            ColumnPublishPreparedAssets
		ownedCleanupTargets []unpublishedRebuildOwnedSegmentTarget
		physBytes           int64
		rows                int
		targetGen           uint64
		skipped             bool
		completed           bool
		locator             columnPrimaryRowLocatorWaveWindow
		rangeCandidate      bool
		rangeValue          columnPrimaryRowLocatorRange
		firstKey            []byte
		lastKey             []byte
	}

	for startIdx := 0; startIdx < len(windows); {
		for attempt := 0; ; attempt++ {
			if err := ctx.Err(); err != nil {
				return stats, err
			}
			state, closeState, err := c.loadColumnStoreCompactionState(ctx)
			if err != nil {
				return stats, err
			}
			scanCtx, err := c.prepareInsertOnlyMergeWaveScanContext(state)
			if err != nil {
				closeState()
				return stats, err
			}
			omitPK := columnStoreOmitPrimaryKeyIndex(state.meta)
			allowRange := columnMetaAllowsRangeLocators(state.meta)
			locatorRootName := collectionColumnRowLocatorRootName(state.meta.Name)
			locatorRoots := state.catalog.rootStack(locatorRootName)
			numCols := len(state.cfg.Columns)

			// Non-circular iterative wave candidate pre-selection.
			locatorBudget := insertOnlyMergeWaveLocatorBudgetBytes()
			waveCandidates := make([]waveCandidate, 0, min(maxWindowsPerCommit, len(windows)-startIdx))
			waveEndIdx := startIdx
			var maxWindowEstBytes int64
			var estWaveDiskBytes int64
			var estWaveLocatorBytes int64
			for idx := startIdx; idx < len(windows) && len(waveCandidates) < maxWindowsPerCommit; idx++ {
				winGens := windows[idx]
				if !scanCtx.hasAllGenerations(winGens) {
					waveEndIdx = idx + 1
					continue
				}
				winRows, winInputBytes := scanCtx.windowStats(winGens)
				candEstMem := estimateInsertOnlyWindowBuildMemoryBytes(winRows, numCols, winInputBytes)
				nextMaxEst := maxWindowEstBytes
				if candEstMem > nextMaxEst {
					nextMaxEst = candEstMem
				}
				provWorkers := resolveInsertOnlyMergeWindowWorkers(opts.MaxWindowWorkers, len(waveCandidates)+1, nextMaxEst, memBudget)
				waveDiskBudget := resolveInsertOnlyMergeWaveDiskBudgetBytes(provWorkers)
				if len(waveCandidates) > 0 {
					if estWaveDiskBytes >= waveDiskBudget {
						break
					}
					if !omitPK && !allowRange && estWaveLocatorBytes >= locatorBudget {
						break
					}
				}
				waveCandidates = append(waveCandidates, waveCandidate{
					windowIdx:     idx,
					gens:          winGens,
					estRows:       winRows,
					estInputBytes: winInputBytes,
					estMemBytes:   candEstMem,
				})
				maxWindowEstBytes = nextMaxEst
				estWaveDiskBytes = saturatingAddNonNegativeInt64(estWaveDiskBytes, winInputBytes)
				if !omitPK && !allowRange {
					estWaveLocatorBytes = saturatingAddNonNegativeInt64(estWaveLocatorBytes, saturatingMulNonNegativeInt64(int64(winRows), columnPrimaryRowLocatorDocSize))
				}
				waveEndIdx = idx + 1
			}

			if len(waveCandidates) == 0 {
				closeState()
				startIdx = waveEndIdx
				break
			}

			waveCandidateGenSet := make(map[uint64]struct{}, len(waveCandidates)*2)
			for _, cand := range waveCandidates {
				for _, g := range cand.gens {
					waveCandidateGenSet[g] = struct{}{}
				}
			}

			windowWorkers := resolveInsertOnlyMergeWindowWorkers(opts.MaxWindowWorkers, len(waveCandidates), maxWindowEstBytes, memBudget)
			waveDiskBudget := resolveInsertOnlyMergeWaveDiskBudgetBytes(windowWorkers)
			assetWorkers := runtime.GOMAXPROCS(0)
			aggMaxWorkers := 0
			if windowWorkers > 1 {
				sub := runtime.GOMAXPROCS(0) / windowWorkers
				if sub < 1 {
					sub = 1
				}
				assetWorkers = sub
				aggMaxWorkers = sub
			}

			slotResults := make([]waveSlotResult, len(waveCandidates))
			var waveItems []wavePreparedItem
			var waveLocators []columnPrimaryRowLocatorWaveWindow
			var mergedStableResources *rootpublication.StableResourceSet

			releaseWaveStable := func() {
				if mergedStableResources != nil {
					mergedStableResources.Release()
					mergedStableResources = nil
				}
				for i := range waveItems {
					if waveItems[i].prepared.stableResources != nil {
						waveItems[i].prepared.stableResources.Release()
						waveItems[i].prepared.stableResources = nil
					}
				}
				for i := range slotResults {
					if slotResults[i].prepared.stableResources != nil {
						slotResults[i].prepared.stableResources.Release()
						slotResults[i].prepared.stableResources = nil
					}
				}
			}
			cleanupWave := func(baseErr error) error {
				releaseWaveStable()
				var cleanupErrs []error
				if baseErr != nil {
					cleanupErrs = append(cleanupErrs, baseErr)
				}
				var legacyAssets []ColumnPreparedAsset
				var ownedTargets []unpublishedRebuildOwnedSegmentTarget
				for i := range waveItems {
					if !waveItems[i].prepared.stableResourcesRequired {
						if len(waveItems[i].prepared.Assets) > 0 {
							legacyAssets = append(legacyAssets, waveItems[i].prepared.Assets...)
						}
					} else if len(waveItems[i].ownedCleanupTargets) > 0 {
						ownedTargets = append(ownedTargets, waveItems[i].ownedCleanupTargets...)
					}
				}
				for i := range slotResults {
					if !slotResults[i].prepared.stableResourcesRequired {
						if len(slotResults[i].prepared.Assets) > 0 {
							legacyAssets = append(legacyAssets, slotResults[i].prepared.Assets...)
						}
					} else if len(slotResults[i].ownedCleanupTargets) > 0 {
						ownedTargets = append(ownedTargets, slotResults[i].ownedCleanupTargets...)
					}
				}
				if len(legacyAssets) > 0 {
					if cleanupErr := cleanupColumnPreparedAssets(c.db.ColumnAssetRootDir(), legacyAssets); cleanupErr != nil {
						cleanupErrs = append(cleanupErrs, cleanupErr)
					}
				}
				if len(ownedTargets) > 0 {
					if cleanupErr := c.deleteUnpublishedCompactionOwnedSegments(ownedTargets); cleanupErr != nil {
						cleanupErrs = append(cleanupErrs, cleanupErr)
					}
				}
				return errors.Join(cleanupErrs...)
			}

			waveCtx, cancelWave := context.WithCancel(ctx)
			var dispatchMu sync.Mutex
			dispatchCond := sync.NewCond(&dispatchMu)
			stopCancelBroadcast := context.AfterFunc(waveCtx, func() {
				dispatchMu.Lock()
				dispatchCond.Broadcast()
				dispatchMu.Unlock()
			})

			var firstErrMu sync.Mutex
			var firstErr error
			recordErr := func(err error) {
				if err == nil {
					return
				}
				firstErrMu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				firstErrMu.Unlock()
				cancelWave()
			}

			nextSlot := 0
			inFlightCount := 0
			var actualPreparedDiskBytes int64
			var inFlightReservedDiskBytes int64
			var actualNonRangeLocatorBytes int64
			var inFlightReservedLocatorBytes int64
			nextCandidateSlot := func() (int, int64, int64, bool) {
				dispatchMu.Lock()
				defer dispatchMu.Unlock()
				for {
					if waveCtx.Err() != nil {
						return 0, 0, 0, false
					}
					if nextSlot >= len(waveCandidates) {
						return 0, 0, 0, false
					}
					if nextSlot > 0 {
						if actualPreparedDiskBytes >= waveDiskBudget {
							return 0, 0, 0, false
						}
						if !omitPK && actualNonRangeLocatorBytes >= locatorBudget {
							return 0, 0, 0, false
						}
						diskSaturated := saturatingAddNonNegativeInt64(actualPreparedDiskBytes, inFlightReservedDiskBytes) >= waveDiskBudget
						locSaturated := !omitPK && saturatingAddNonNegativeInt64(actualNonRangeLocatorBytes, inFlightReservedLocatorBytes) >= locatorBudget
						if diskSaturated || locSaturated {
							if inFlightCount == 0 {
								return 0, 0, 0, false
							}
							dispatchCond.Wait()
							continue
						}
					}
					slot := nextSlot
					nextSlot++
					cand := waveCandidates[slot]
					resDisk := cand.estInputBytes
					var resLoc int64
					if !omitPK {
						resLoc = saturatingMulNonNegativeInt64(int64(cand.estRows), columnPrimaryRowLocatorDocSize)
					}
					inFlightCount++
					inFlightReservedDiskBytes = saturatingAddNonNegativeInt64(inFlightReservedDiskBytes, resDisk)
					inFlightReservedLocatorBytes = saturatingAddNonNegativeInt64(inFlightReservedLocatorBytes, resLoc)
					return slot, resDisk, resLoc, true
				}
			}
			finishCandidateSlot := func(resDisk, actualDisk, resLoc, actualLoc int64) {
				dispatchMu.Lock()
				inFlightCount--
				if inFlightCount <= 0 {
					inFlightCount = 0
					inFlightReservedDiskBytes = 0
					inFlightReservedLocatorBytes = 0
				} else {
					inFlightReservedDiskBytes -= resDisk
					if inFlightReservedDiskBytes < 0 {
						inFlightReservedDiskBytes = 0
					}
					inFlightReservedLocatorBytes -= resLoc
					if inFlightReservedLocatorBytes < 0 {
						inFlightReservedLocatorBytes = 0
					}
				}
				if actualDisk > 0 {
					actualPreparedDiskBytes = saturatingAddNonNegativeInt64(actualPreparedDiskBytes, actualDisk)
				}
				if !omitPK && actualLoc > 0 {
					actualNonRangeLocatorBytes = saturatingAddNonNegativeInt64(actualNonRangeLocatorBytes, actualLoc)
				}
				dispatchCond.Broadcast()
				dispatchMu.Unlock()
			}
			type checkedLocatorRangeBounds struct {
				firstKey []byte
				lastKey  []byte
			}
			var locatorCheckMu sync.Mutex
			var checkedRanges []checkedLocatorRangeBounds

			useCompactBucketMerge := len(state.cfg.AggregateMetadata) == 0 && scanCtx.expectedRowCols == 0 && scanCtx.hasTypedOwners
			perWindowRetainBudget := memBudget / int64(windowWorkers)

			buildSlot := func(slot int, resDisk, resLoc int64, ws *insertOnlyMergeWindowWorkerScratch) {
				var actualDisk int64
				var actualLoc int64
				defer func() {
					finishCandidateSlot(resDisk, actualDisk, resLoc, actualLoc)
				}()
				if err := waveCtx.Err(); err != nil {
					return
				}
				cand := waveCandidates[slot]
				targetGen := state.manifest.Generation + 1 + uint64(slot)
				prepCfg := state.cfg.copy()
				prevIdentity := ColumnManifestIdentity{Generation: targetGen - 1}
				prepCfg.ActiveManifest = &prevIdentity
				allowCompactionZSTD := applyCompactionCompressionOverridesWithBalanceProfileExplicit(&prepCfg, opts.TypedColumnCompression, opts.AutoCodecProfile, opts.CompressionGoal, opts.BalanceProfile, opts.OverrideBalanceProfile)

				var prepared ColumnPublishPreparedAssets
				var physBytes int64
				var rowCount int
				var windowRows []columnDeclaredRow
				var bucketUsed bool

				if useCompactBucketMerge && ws != nil {
					if ws.bucket == nil {
						ws.bucket = newCompactSortBucket(state.cfg.Columns, cand.estRows)
					} else {
						ws.bucket.reset(perWindowRetainBudget)
					}
					var err error
					physBytes, err = c.materializeInsertOnlyWindowIntoCompactBucket(waveCtx, state, scanCtx, cand.gens, opts.ReadIntegrity, ws)
					if err != nil {
						ws.bucket.reset(perWindowRetainBudget)
						recordErr(err)
						return
					}
					rowCount = ws.bucket.rows
					if rowCount == 0 {
						ws.bucket.reset(perWindowRetainBudget)
						slotResults[slot] = waveSlotResult{
							physBytes: physBytes,
							skipped:   true,
							completed: true,
						}
						return
					}
					if err := waveCtx.Err(); err != nil {
						ws.bucket.reset(perWindowRetainBudget)
						return
					}
					rowView := &compactBucketRowView{bucket: ws.bucket}
					prepared, err = c.prepareColumnStoreCompactionAssetsFromCompactBucketWithScratch(state, prepCfg, allowCompactionZSTD, aggMaxWorkers, rowView, &ws.batchScratch)
					if err != nil {
						ws.bucket.reset(perWindowRetainBudget)
						recordErr(err)
						return
					}
					bucketUsed = true
				} else {
					var windowSlabs [][]columnDeclaredValue
					var err error
					windowRows, windowSlabs, physBytes, err = c.materializeInsertOnlyWindowRowsWithSlabsForPreparedView(waveCtx, state, scanCtx, cand.gens, opts.ReadIntegrity, assetWorkers)
					if err != nil {
						recordErr(err)
						return
					}
					rowCount = len(windowRows)
					if rowCount == 0 {
						releaseColumnDeclaredValueSlabs(windowSlabs)
						slotResults[slot] = waveSlotResult{
							physBytes: physBytes,
							skipped:   true,
							completed: true,
						}
						return
					}
					if err := waveCtx.Err(); err != nil {
						releaseColumnDeclaredValueSlabs(windowSlabs)
						return
					}
					prepared, err = c.prepareColumnStoreCompactionAssetsWithConfigAndWorkers(state, prepCfg, allowCompactionZSTD, aggMaxWorkers, windowRows)
					releaseColumnDeclaredValueSlabs(windowSlabs)
					if err != nil {
						recordErr(err)
						return
					}
				}

				for _, asset := range prepared.Assets {
					if asset.Bytes > 0 {
						actualDisk = saturatingAddNonNegativeInt64(actualDisk, asset.Bytes)
					}
				}
				ownedCleanupTargets := collectUnpublishedRebuildOwnedSegmentTargets(c.db.ColumnAssetRootDir(), &prepared)
				res := waveSlotResult{
					prepared:            prepared,
					ownedCleanupTargets: ownedCleanupTargets,
					physBytes:           physBytes,
					rows:                rowCount,
					targetGen:           targetGen,
				}
				// Attach prepared assets before validation so unified post-wave
				// cleanup always releases stableResources and batches legacy
				// shared-segment cleanup on validation failure.
				slotResults[slot] = res
				if prepared.stableResourcesRequired || prepared.stableResources != nil {
					if err := validateStableColumnResourcesMatchPrepared(prepared.Assets, prepared.stableResources); err != nil {
						if bucketUsed {
							ws.bucket.reset(perWindowRetainBudget)
						}
						recordErr(err)
						return
					}
				}
				if !omitPK {
					locWin := columnPrimaryRowLocatorWaveWindow{
						generation:        targetGen,
						appliedCommandLSN: state.cfg.RecoveryAuthoritativeAppliedCommandLSN,
					}
					var bucketLocatorDocs []columnWriteDocument
					if bucketUsed {
						idSlab := make([]byte, len(ws.bucket.idArena))
						copy(idSlab, ws.bucket.idArena)
						bucketLocatorDocs = make([]columnWriteDocument, rowCount)
						for i := 0; i < rowCount; i++ {
							start := ws.bucket.idOffsets[i]
							end := ws.bucket.idOffsets[i+1]
							bucketLocatorDocs[i].ID = idSlab[start:end:end]
						}
					}
					if allowRange {
						winPlan := ColumnPublishPlan{
							Operation:             ColumnPublishOperationInsert,
							AppliedCommandLSN:     state.cfg.RecoveryAuthoritativeAppliedCommandLSN,
							UpdatedActiveManifest: ColumnManifestIdentity{Generation: targetGen},
							Rows:                  rowCount,
						}
						var r columnPrimaryRowLocatorRange
						var firstKey, lastKey []byte
						var ok bool
						if bucketUsed {
							r, firstKey, lastKey, ok = detectColumnPrimaryRowLocatorRange(winPlan, bucketLocatorDocs)
						} else {
							r, firstKey, lastKey, ok = detectColumnPrimaryRowLocatorRangeFromDeclaredRows(winPlan, windowRows)
						}
						if ok {
							locatorCheckMu.Lock()
							canEmit, checkErr := columnPrimaryRowLocatorRangeCanEmit(state.snap, locatorRoots, firstKey, lastKey, waveCandidateGenSet)
							overlapped := false
							if checkErr == nil && canEmit {
								for i := range checkedRanges {
									if bytes.Compare(firstKey, checkedRanges[i].lastKey) <= 0 && bytes.Compare(lastKey, checkedRanges[i].firstKey) >= 0 {
										overlapped = true
										break
									}
								}
								if !overlapped {
									checkedRanges = append(checkedRanges, checkedLocatorRangeBounds{
										firstKey: bytes.Clone(firstKey),
										lastKey:  bytes.Clone(lastKey),
									})
								}
							}
							locatorCheckMu.Unlock()
							if checkErr != nil {
								if bucketUsed {
									ws.bucket.reset(perWindowRetainBudget)
								}
								recordErr(checkErr)
								return
							}
							if canEmit {
								res.rangeCandidate = true
								res.rangeValue = r
								res.firstKey = bytes.Clone(firstKey)
								res.lastKey = bytes.Clone(lastKey)
								bucketLocatorDocs = nil
								if overlapped {
									// Conservatively charge fallback point-locator bytes before
									// dispatching further slots; final overlap winner is still
									// resolved deterministically in ascending slot order below.
									actualLoc = saturatingMulNonNegativeInt64(int64(rowCount), columnPrimaryRowLocatorDocSize)
								}
							}
						}
					}
					if !res.rangeCandidate {
						var locatorDocs []columnWriteDocument
						if bucketUsed {
							locatorDocs = bucketLocatorDocs
						} else {
							locatorDocs = make([]columnWriteDocument, len(windowRows))
							for i := range windowRows {
								locatorDocs[i].ID = windowRows[i].ID
							}
						}
						locWin.documents = locatorDocs
						actualLoc = saturatingMulNonNegativeInt64(int64(len(locatorDocs)), columnPrimaryRowLocatorDocSize)
					}
					res.locator = locWin
				}
				if bucketUsed {
					ws.bucket.reset(perWindowRetainBudget)
				}
				res.completed = true
				slotResults[slot] = res
				windowRows = nil
			}

			if windowWorkers == 1 {
				var ws *insertOnlyMergeWindowWorkerScratch
				if useCompactBucketMerge {
					ws = &insertOnlyMergeWindowWorkerScratch{}
				}
				for {
					slot, resDisk, resLoc, ok := nextCandidateSlot()
					if !ok {
						break
					}
					buildSlot(slot, resDisk, resLoc, ws)
				}
			} else {
				var wg sync.WaitGroup
				wg.Add(windowWorkers)
				for w := 0; w < windowWorkers; w++ {
					go func() {
						defer wg.Done()
						var ws *insertOnlyMergeWindowWorkerScratch
						if useCompactBucketMerge {
							ws = &insertOnlyMergeWindowWorkerScratch{}
						}
						for {
							slot, resDisk, resLoc, ok := nextCandidateSlot()
							if !ok {
								return
							}
							buildSlot(slot, resDisk, resLoc, ws)
						}
					}()
				}
				wg.Wait()
			}
			cancelWave()
			stopCancelBroadcast()

			dispatched := nextSlot
			if firstErr != nil {
				closeState()
				return stats, cleanupWave(firstErr)
			}
			if err := ctx.Err(); err != nil {
				closeState()
				return stats, cleanupWave(err)
			}
			if dispatched > 0 && dispatched < len(waveCandidates) {
				waveEndIdx = waveCandidates[dispatched-1].windowIdx + 1
			}

			// Deterministic ascending slot-order assembly.
			waveGenSet := make(map[uint64]struct{})
			var waveSkippedPhysBytes int64
			var maxTargetGen uint64
			nonSkippedCount := 0
			for slot := 0; slot < dispatched; slot++ {
				res := &slotResults[slot]
				if !res.completed {
					closeState()
					return stats, cleanupWave(fmt.Errorf("collections: insert-only merge wave slot %d incomplete", slot))
				}
				if res.skipped {
					waveSkippedPhysBytes += res.physBytes
					continue
				}
				nonSkippedCount++
				if res.targetGen > maxTargetGen {
					maxTargetGen = res.targetGen
				}
				for _, g := range waveCandidates[slot].gens {
					waveGenSet[g] = struct{}{}
				}
			}

			if nonSkippedCount == 0 {
				stats.PhysicalBytesRead += waveSkippedPhysBytes
				closeState()
				startIdx = waveEndIdx
				break
			}

			waveGenSetMatchesCandidates := dispatched == len(waveCandidates) && nonSkippedCount == len(waveCandidates)
			waveItems = make([]wavePreparedItem, 0, nonSkippedCount)
			if !omitPK {
				waveLocators = make([]columnPrimaryRowLocatorWaveWindow, 0, nonSkippedCount)
			}
			for slot := 0; slot < dispatched; slot++ {
				res := &slotResults[slot]
				if res.skipped {
					continue
				}
				locWin := res.locator
				if !omitPK && res.rangeCandidate {
					if !columnPrimaryRowLocatorRangeOverlapsAny(res.firstKey, res.lastKey, waveLocators) {
						canEmit := true
						if !waveGenSetMatchesCandidates {
							var err error
							canEmit, err = columnPrimaryRowLocatorRangeCanEmit(state.snap, locatorRoots, res.firstKey, res.lastKey, waveGenSet)
							if err != nil {
								closeState()
								return stats, cleanupWave(err)
							}
						}
						if canEmit {
							locWin.hasRange = true
							locWin.rangeValue = res.rangeValue
							locWin.firstKey = res.firstKey
							locWin.lastKey = res.lastKey
						}
					}
					if !locWin.hasRange {
						locWin.documents = expandColumnPrimaryRowLocatorRangeDocuments(res.rangeValue)
					}
				}
				// Transfer ownership of prepared assets & stableResources into
				// waveItems so cleanupWave never double-releases or duplicates.
				prepared := res.prepared
				ownedTargets := res.ownedCleanupTargets
				res.prepared = ColumnPublishPreparedAssets{}
				res.ownedCleanupTargets = nil
				waveItems = append(waveItems, wavePreparedItem{
					prepared:            prepared,
					ownedCleanupTargets: ownedTargets,
					physBytes:           res.physBytes,
					rows:                res.rows,
					locator:             locWin,
				})
				if !omitPK {
					waveLocators = append(waveLocators, locWin)
				}
			}

			combinedPrepared := ColumnPublishPreparedAssets{}
			for i := range waveItems {
				combinedPrepared.RowCount += waveItems[i].prepared.RowCount
				combinedPrepared.Assets = append(combinedPrepared.Assets, waveItems[i].prepared.Assets...)
				if waveItems[i].prepared.stableResourcesRequired {
					combinedPrepared.stableResourcesRequired = true
				}
				if len(waveItems[i].prepared.ownedSegmentFileIDs) > 0 {
					if combinedPrepared.ownedSegmentFileIDs == nil {
						combinedPrepared.ownedSegmentFileIDs = make(map[uint32]struct{}, len(waveItems[i].prepared.ownedSegmentFileIDs))
					}
					for fid := range waveItems[i].prepared.ownedSegmentFileIDs {
						combinedPrepared.ownedSegmentFileIDs[fid] = struct{}{}
					}
				}
			}

			if err := runColumnStoreCompactionAfterPrepareHook(combinedPrepared); err != nil {
				closeState()
				return stats, cleanupWave(err)
			}

			var stableBuilder *rootpublication.StableResourceSetBuilder
			for i := range waveItems {
				res := waveItems[i].prepared.stableResources
				if res == nil {
					continue
				}
				if stableBuilder == nil {
					stableBuilder = rootpublication.NewStableResourceSetBuilder()
				}
				waveItems[i].prepared.stableResources = nil
				if err := stableBuilder.Merge(res); err != nil {
					res.Release()
					stableBuilder.Abandon()
					closeState()
					return stats, cleanupWave(err)
				}
			}
			if stableBuilder != nil {
				frozen, err := stableBuilder.Freeze()
				if err != nil {
					stableBuilder.Abandon()
					closeState()
					return stats, cleanupWave(err)
				}
				mergedStableResources = frozen
			}

			retainedRecords, supersededRefs, err := filterManifestRecordsExcludingGenerations(state.records, waveGenSet, state.manifest.Generation, state.cfg.AssetManager.Namespace)
			if err != nil {
				closeState()
				return stats, cleanupWave(err)
			}
			finalGen := maxTargetGen
			manifest, err := encodeColumnManifestAtGeneration(ColumnPublishManifestEncodeInput{
				Collection:             state.meta.Name,
				ColumnStore:            state.cfg,
				Operation:              ColumnPublishOperationInsert,
				AppliedCommandLSN:      state.cfg.RecoveryAuthoritativeAppliedCommandLSN,
				CurrentManifest:        state.cfg.ActiveManifest,
				CurrentManifestRecords: retainedRecords,
				Prepared:               combinedPrepared,
			}, finalGen)
			if err != nil {
				closeState()
				return stats, cleanupWave(fmt.Errorf("collections: insert-only merge manifest encode failed: %w", err))
			}
			updatedMeta, err := columnStoreCompactionUpdatedMeta(state.meta, manifest.Identity)
			if err != nil {
				closeState()
				return stats, cleanupWave(err)
			}
			policy, err := columnStoreCompactionManifestRootStoragePolicy(state)
			if err != nil {
				closeState()
				return stats, cleanupWave(err)
			}
			identityRecord := encodeColumnManifestIdentityRecordArray(manifest.Identity)
			deltaIter := columnStoreCompactionManifestDeltaIterator(identityRecord, state.records, manifest.Records)
			durableRequirements, err := stableColumnManifestDurableRequirements(manifest.Records, manifest.Identity.Generation, state.cfg.AssetManager.Namespace)
			if err != nil {
				_ = deltaIter.Close()
				closeState()
				return stats, cleanupWave(fmt.Errorf("collections: insert-only merge durable requirements: %w", err))
			}
			durableRequirements, _, err = c.unionTypedGraphBaseRequirements(durableRequirements, state.catalog.typedGraphBase)
			if err != nil {
				_ = deltaIter.Close()
				closeState()
				return stats, cleanupWave(err)
			}
			rootNames := []string{state.rootName}
			baseRootIDs := map[string]uint64{state.rootName: state.baseRoot}
			var locatorBaseRoot uint64
			var locatorPolicy backenddb.OrderedRootStoragePolicy
			var locatorIter iterator.UnsafeIterator
			var locatorTable memtable.Table
			if !columnStoreOmitPrimaryKeyIndex(state.meta) {
				locatorBaseRoot = state.catalog.rootID(locatorRootName)
				locatorPolicy, err = collectionRootStoragePolicyForDB(c.db, state.meta, locatorRootName)
				if err != nil {
					_ = deltaIter.Close()
					closeState()
					return stats, cleanupWave(err)
				}
				locatorTable, err = buildColumnPrimaryRowLocatorTableForCompactionWave(waveLocators, columnPrimaryRowLocatorBuildOptions{
					snap:                  state.snap,
					roots:                 locatorRoots,
					allowRange:            allowRange,
					supersededGenerations: waveGenSet,
				})
				if err != nil {
					_ = deltaIter.Close()
					closeState()
					return stats, cleanupWave(err)
				}
				locatorIter = locatorTable.NewIterator(nil, nil)
				rootNames = append(rootNames, locatorRootName)
				baseRootIDs[locatorRootName] = locatorBaseRoot
			}
			preflight := c.columnStoreCompactionRootDescriptorPreflight(state, rootNames, baseRootIDs)
			unlock, err := c.lockMutationWithOptionalTimeout(ctx, mutationLockTimeout)
			if err != nil {
				_ = deltaIter.Close()
				if locatorIter != nil {
					_ = locatorIter.Close()
				}
				closeState()
				return stats, cleanupWave(err)
			}
			publishResources := mergedStableResources
			mergedStableResources = nil
			orderedInputs := []backenddb.StorageMaintenanceRootDeltaPublishInput{
				{
					BaseRoot:                    state.baseRoot,
					Iter:                        deltaIter,
					StoragePolicy:               policy,
					DurableResources:            publishResources,
					DurableResourceRequirements: durableRequirements,
				},
			}
			if locatorIter != nil {
				orderedInputs = append(orderedInputs, backenddb.StorageMaintenanceRootDeltaPublishInput{
					BaseRoot:      locatorBaseRoot,
					Iter:          locatorIter,
					StoragePolicy: locatorPolicy,
				})
			}
			newSystemRoot, rootIDs, err := c.db.PublishOrderedRootDeltaGroupWithPreflightMaintenanceSystemDeltaBuilder(
				storagemaintenance.ColumnAssetRewritePlan(),
				orderedInputs,
				preflight,
				func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
					return c.buildColumnAssetRewriteSystemDeltaIteratorForMetaWithSummaryRefresh(state.meta, updatedMeta, state.baseCommitSeq, state.baseSystemRoot, rootNames, baseRootIDs, rootIDs, false)
				},
			)
			closeState()
			if err != nil {
				unlock.Unlock()
				if columnAssetRewritePublishFailedBeforeApply(err) {
					if errors.Is(err, ErrConcurrentMutation) && attempt < maxInsertOnlyMergePublishRetries {
						if cleanupErr := cleanupWave(nil); cleanupErr != nil {
							return stats, errors.Join(err, cleanupErr)
						}
						continue
					}
					return stats, cleanupWave(err)
				}
				return stats, err
			}
			if len(rootIDs) != len(rootNames) || rootIDs[0] == 0 {
				unlock.Unlock()
				return stats, unexpectedOrderedRootCountError(state.meta.Name, len(rootNames), len(rootIDs))
			}
			wavePhysBytes := waveSkippedPhysBytes
			waveRows := 0
			for i := range waveItems {
				wavePhysBytes += waveItems[i].physBytes
				waveRows += waveItems[i].rows
			}
			stats.PhysicalBytesRead += wavePhysBytes
			stats.RowsScanned += waveRows
			stats.Compacted = true
			stats.Commits++
			stats.NewGeneration = manifest.Identity.Generation
			stats.ManifestRoot = rootIDs[0]
			stats.SystemRoot = newSystemRoot
			stats.ManifestRecordsAfter = len(manifest.Records)
			stats.RowsCompacted += waveRows
			stats.AssetsPublished += len(combinedPrepared.Assets)
			stats.AggregateMetadataPublished += columnStoreCompactionAggregateMetadataAssets(combinedPrepared.Assets)
			stats.PublishedRefs = append(stats.PublishedRefs, columnStoreCompactionPreparedRefs(combinedPrepared.Assets)...)
			stats.SupersededRefs = append(stats.SupersededRefs, supersededRefs...)
			nextCatalog := cloneCatalogWithRootUpdates(state.catalog, updatedMeta, rootNames, rootIDs)
			c.setMeta(updatedMeta)
			if cs := updatedMeta.Options.ColumnStore; cs != nil && cs.Enabled && cs.PhysicalMutationParts == 0 && cs.ActiveManifest != nil && cs.ActiveManifest.Generation != 0 && cs.ActiveManifest.Checksum != 0 {
				c.pendingGenSummaryGen.Store(cs.ActiveManifest.Generation)
				c.pendingGenSummaryChecksum.Store(cs.ActiveManifest.Checksum)
			}
			c.rememberCatalogAtSystemRoot(newSystemRoot, nextCatalog)
			c.noteWriteDomainCatalog(newSystemRoot, nextCatalog)
			c.invalidateTypedGraphPublication()
			unlock.Unlock()
			slotResults = nil
			scanCtx = nil
			waveItems = nil
			waveLocators = nil
			locatorTable = nil
			startIdx = waveEndIdx
			runtime.GC()
			break
		}
	}
	return stats, nil
}

// AdvanceColumnAssetDurableFallback settles the current durable root and
// publishes one lightweight checkpointed commit so the previous durable
// fallback root advances past superseded column-asset segments, allowing
// ColumnAssetGC to physically unlink them.
func (c *Collection) AdvanceColumnAssetDurableFallback(ctx context.Context) error {
	if c == nil || c.db == nil {
		return errCollectionDBNil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if err := checkpointBackendAllowingStaleCleanupProof(c.db); err != nil {
		return err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	payload, err := commitlog.EncodeRawKVBatchPayload(nil)
	if err != nil {
		return err
	}
	intent, err := c.db.NewCommandWALIntent(commitlog.CommandKindRawKVBatch, commitlog.CommandScopeRawKV, commitlog.PayloadFormatRawKVBatchV1, payload)
	if err != nil {
		return err
	}
	emptySystemDelta, err := memtable.NewWithCapacityMode(1, memtable.ModeBTree)
	if err != nil {
		return err
	}
	emptySystemDelta.Freeze()
	if _, _, err := c.db.PublishOrderedRootDeltaGroupWithPreflightCommandWALContextAndSystemDeltaBuilder(nil, nil, intent, func(_ backenddb.CommandWALPublishContext, _ []uint64) (iterator.UnsafeIterator, error) {
		return emptySystemDelta.NewIterator(nil, nil), nil
	}); err != nil {
		return err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return checkpointBackendAllowingStaleCleanupProof(c.db)
}
