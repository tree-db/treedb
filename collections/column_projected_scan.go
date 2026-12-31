package collections

import (
	"bytes"
	"cmp"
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
	"unicode/utf8"

	"github.com/zeebo/xxh3"
	"treedb.dev/internal/typedcolumn"
)

// ProjectedColumnKind identifies the decoded Go slice representation carried
// by a ProjectedColumnSlice.
type ProjectedColumnKind uint8

const (
	ProjectedColumnUnknown ProjectedColumnKind = iota
	ProjectedColumnInt64
	ProjectedColumnFloat64
	ProjectedColumnBool
	ProjectedColumnString
	ProjectedColumnBytes
)

func projectedColumnKindForValueType(vt ColumnStoreValueType) ProjectedColumnKind {
	switch vt {
	case ColumnStoreValueInt64,
		ColumnStoreValueInt32,
		ColumnStoreValueInt16,
		ColumnStoreValueInt8,
		ColumnStoreValueUint64,
		ColumnStoreValueUint32,
		ColumnStoreValueUint16,
		ColumnStoreValueUint8:
		return ProjectedColumnInt64
	case ColumnStoreValueDouble, ColumnStoreValueFloat32:
		return ProjectedColumnFloat64
	case ColumnStoreValueBool:
		return ProjectedColumnBool
	case ColumnStoreValueString:
		return ProjectedColumnString
	default:
		return ProjectedColumnUnknown
	}
}

// ProjectedColumnSlice holds one decoded column for a columnar part batch.
// Exactly one value slice (or DictBytes+DictArena+DictOffsets+DictCodes, or
// Dict+DictCodes) is populated according to Kind. On the pointer-free flat
// dictionary fast path, DictBytes, DictArena, and DictOffsets are populated
// without materializing a redundant Dict []string slice. Valid is nil when
// every row in the batch is present and non-null.
type ProjectedColumnSlice struct {
	Name             string
	Kind             ProjectedColumnKind
	Int64s           []int64
	Float64s         []float64
	Bools            []bool
	Strings          []string
	Bytes            [][]byte
	Dict             []string
	DictBytes        [][]byte
	DictArena        []byte   // contiguous backing bytes for DictBytes when non-nil
	DictOffsets      []uint32 // len(DictBytes)+1 byte offsets into DictArena: DictBytes[i] == DictArena[DictOffsets[i]:DictOffsets[i+1]]
	DictCodes        []int64
	DictCodesU32     []uint32               // populated instead of DictCodes when AcceptDictCodesU32 is enabled and all codes fit in uint32; callers must never mutate
	DictAllASCII     bool                   // true when every byte in the dictionary values is 7-bit ASCII (< 0x80)
	dictCachedDict   *columnBlockCachedDict // private cached dictionary backing lazy metadata checks (DictHasNoNewline)
	DictValidUTF8    bool                   // true when every dictionary entry is known to be valid UTF-8 (always true when DictAllASCII is true; lazily validated for non-ASCII dictionaries when PopulateDictRuneLens is true)
	DictImmutable    bool                   // true ONLY when DictArena and DictOffsets point directly into an immutable columnBlockCachedDict (never worker-reused scratch buffers), guaranteeing callers may retain read-only references to (DictArena, DictOffsets) across batches for the lifetime of the scan without copying string bytes
	DictSorted       bool                   // true when dictionary entries [0..N-1] are verified lexicographically non-decreasing (bytes.Compare(dict[i-1], dict[i]) <= 0 for all i)
	DictRuneLens     []uint32               // read-only per-code UTF-8 rune lengths when PopulateDictRuneLens && DictValidUTF8 && !DictAllASCII, or always when ProjectedDictLengthsOnly is requested
	DictByteLens     []uint32               // read-only per-code byte lengths when ProjectedDictLengthsOnly is requested (aliases DictRuneLens when DictAllASCII)
	DictEmptyCode    int32                  // exact dictionary code of "" (-1 if "" absent); valid when HasDictEmptyCode is true
	HasDictEmptyCode bool                   // true when DictEmptyCode carries exact empty-string dictionary code metadata
	DictHashes       []uint64               // read-only per-code XXH3-64 hashes (empty string = xxh3.Hash(nil) = 0x2d06800538d394c2) when PopulateDictHashes is true
	Valid            []bool
	Missing          []bool // nil when no row in the batch is missing
}

// DictHasNoNewline reports whether no entry in DictArena contains '\n'.
// For cache-backed dictionaries, the result is computed lazily on first call
// and cached privately for reuse across subsequent scans.
func (s *ProjectedColumnSlice) DictHasNoNewline() bool {
	if s == nil || len(s.DictArena) == 0 {
		return true
	}
	if s.dictCachedDict != nil {
		return s.dictCachedDict.ensureNoNewline()
	}
	return bytes.IndexByte(s.DictArena, '\n') < 0
}

// ProjectedColumnBatch is a batch of projected columnar slices for one physical
// typedcolumn part. Buffers may be owned by the worker and reused across
// batches or backed by read-only shared block-cache slices; callers must never
// mutate any slice in batch and must copy any bytes/strings retained past the
// callback return.
type ProjectedColumnBatch struct {
	Rows                     int
	Columns                  []ProjectedColumnSlice
	Visible                  []bool   // nil when all rows in the batch are visible (insert-only)
	DocIDs                   [][]byte // populated for visitor fn when ColumnarBatchScanOptions.IncludeDocIDs is true; always nil in PreFilter (physical doc-ID reads are deferred until after a part survives PreFilter)
	GranuleRowOffsets        []int    // when non-nil, len == len(keptBlocks)+1: kept block g covers batch rows [GranuleRowOffsets[g], GranuleRowOffsets[g+1])
	GranulePhysicalFirstRows []int    // when non-nil, len == len(GranuleRowOffsets)-1: kept block g starts at physical part row GranulePhysicalFirstRows[g]
	PartIdx                  int
	Granules                 int
	Generation               uint64
	PartID                   uint64
	// ZonePredicates references ColumnarBatchScanOptions.ZonePredicates
	// (read-only) whenever at least one zone predicate is guaranteed always-true
	// for every row in this batch.
	ZonePredicates []ColumnZonePredicate
	// AlwaysTrueZoneMask has bit i set when ZonePredicates[i] (0 <= i < 64) is
	// guaranteed to evaluate to TRUE for every row in this batch based on
	// non-null part or granule zone metadata.
	AlwaysTrueZoneMask uint64
	// AlwaysTrueZonePreds is populated when len(ZonePredicates) > 64 and at least
	// one predicate at index >= 64 is guaranteed always-true on this batch.
	AlwaysTrueZonePreds []bool
}

// IsZonePredicateAlwaysTrue reports whether ZonePredicates[idx] is guaranteed
// to evaluate to TRUE for every row in b based on part or granule zone stats.
func (b *ProjectedColumnBatch) IsZonePredicateAlwaysTrue(idx int) bool {
	if b == nil || idx < 0 {
		return false
	}
	if idx < 64 {
		return (b.AlwaysTrueZoneMask & (uint64(1) << uint(idx))) != 0
	}
	return idx < len(b.AlwaysTrueZonePreds) && b.AlwaysTrueZonePreds[idx]
}

// ProjectedDictRequirement specifies the minimum dictionary metadata needed
// for a projected dictionary-encoded string column during
// ScanProjectedColumnsParallel.
type ProjectedDictRequirement uint8

const (
	// ProjectedDictFull decodes full dictionary strings (default).
	ProjectedDictFull ProjectedDictRequirement = iota
	// ProjectedDictLengthsOnly decodes per-code DictRuneLens, DictByteLens, and
	// DictEmptyCode directly from part_dict_lengths (DLEN v1) without reading
	// or decompressing part_dictionaries.
	ProjectedDictLengthsOnly
	// ProjectedDictEmptyOnly reads only DictEmptyCode from the DLEN v1 index
	// header without reading part_dictionaries or DLEN per-column payloads.
	ProjectedDictEmptyOnly
)

// ColumnarBatchScanOptions controls parallel projected columnar scanning.
type ColumnarBatchScanOptions struct {
	Workers        int
	ReadIntegrity  ColumnAssetReadIntegrity
	IncludeDocIDs  bool
	ZonePredicates []ColumnZonePredicate
	TopKBound      *ColumnTopKBound
	// EnableTopKGranulePruning enables per-granule (typically 8192-row block)
	// Top-K pruning when TopKBound is active, the collection is insert-only
	// (visState == nil), and IncludeDocIDs is false. Surviving granules are
	// packed contiguously into ProjectedColumnBatch; callers that need original
	// physical part row indices (e.g., two-phase late materialization) should
	// map via ProjectedColumnBatch.GranuleRowOffsets and
	// ProjectedColumnBatch.GranulePhysicalFirstRows.
	EnableTopKGranulePruning bool
	// OrderByZoneColumn, when non-empty, orders candidate typed_column_part
	// tasks by their integer or dictionary-string zone-map Min (when
	// OrderByZoneDesc is false) or Max (when OrderByZoneDesc is true) before
	// dispatching to workers. Parts without zone stats (and parts with
	// NULL/Missing values when OrderByZoneNullsLast is false) are placed first
	// so correctness is always preserved. When OrderByZoneColumn is empty and
	// TopKBound is set, the scan automatically orders by TopKBound.Column using
	// TopKBound.Desc and conservative NULLS FIRST semantics.
	OrderByZoneColumn    string
	OrderByZoneDesc      bool
	OrderByZoneNullsLast bool
	// SeedTopKBound, when true alongside an active TopKBound and
	// OrderByZoneColumn with workers > 1, runs worker 0 serially on leading
	// OrderByZoneColumn-sorted part tasks (up to a small bounded prefix) until
	// TopKBound becomes active, then prunes and fans out all remaining tasks in
	// parallel across all workers. This prevents all workers from launching
	// concurrently without a cutoff on queries with selective/expensive filters.
	SeedTopKBound bool
	// SkipStringDictMaterialization skips populating ProjectedColumnSlice.Dict
	// ([]string) when a pointer-free flat dictionary (DictBytes + DictArena +
	// DictOffsets) is available. Callers that consume DictBytes or
	// DictArena/DictOffsets directly can enable this to avoid per-part []string
	// header writes and GC write barriers.
	SkipStringDictMaterialization bool
	// SkipDictBytesMaterialization skips populating ProjectedColumnSlice.DictBytes
	// ([][]byte) when a uint32 flat dictionary (DictArena + DictOffsets) is
	// available. Callers that consume DictArena/DictOffsets directly can enable
	// both SkipStringDictMaterialization and SkipDictBytesMaterialization for
	// O(1) zero-copy, allocation-free dictionary attachment.
	SkipDictBytesMaterialization bool
	// PopulateDictRuneLens lazily computes and attaches per-code UTF-8 rune
	// lengths (ProjectedColumnSlice.DictRuneLens) for dictionary-encoded string
	// columns whose dictionary is valid UTF-8 with non-ASCII entries
	// (DictValidUTF8 && !DictAllASCII). Pure-ASCII dictionaries leave
	// DictRuneLens nil because byte length equals rune length in O(1). When the
	// column block cache is active, DictRuneLens is built once per cached
	// dictionary block and reused lock-free across subsequent queries.
	PopulateDictRuneLens bool
	// PopulateDictHashes lazily computes and attaches per-code XXH3-64 hashes
	// (ProjectedColumnSlice.DictHashes) for dictionary-encoded string columns
	// using github.com/zeebo/xxh3.Hash (empty string hashes to xxh3.Hash(nil) =
	// 0x2d06800538d394c2). When the column block cache is active, DictHashes is
	// built once per cached dictionary block and reused lock-free across
	// subsequent queries.
	PopulateDictHashes bool
	// DictRequirements optionally specifies per-column dictionary requirements
	// (ProjectedDictLengthsOnly or ProjectedDictEmptyOnly) so dictionary string
	// columns whose queries only inspect rune/byte lengths or empty-string
	// membership can be satisfied from part_dict_lengths (DLEN v1) without
	// reading part_dictionaries. Omitted columns default to ProjectedDictFull.
	// Columns also needed in full by string ZonePredicates, string TopKBound,
	// PopulateDictHashes, PartDictFilter, or GranuleDictColFilter, as well as
	// legacy parts lacking DLEN v1, transparently promote to ProjectedDictFull
	// while still populating DictEmptyCode/HasDictEmptyCode (and DictRuneLens/
	// DictByteLens for ProjectedDictLengthsOnly).
	DictRequirements map[string]ProjectedDictRequirement
	// ZeroCopyGranules, when true, dispatches fn once per surviving granule
	// (typically 8,192 rows) directly over immutable read-only slices borrowed
	// from the column block cache (Int64s, Float64s, Bools, DictCodes, Valid,
	// Missing) while sharing the part's immutable dictionary (DictArena,
	// DictOffsets, DictRuneLens, DictHashes, and worker-reused Dict/DictBytes
	// when requested). This eliminates per-part memmove copies and keeps working
	// sets L2-cache resident.
	//
	// Read-only slice ownership contract: every slice in batch.Columns (and
	// batch.Visible when non-nil) may alias shared immutable cache memory or
	// worker-owned scratch buffers. Callbacks MUST treat all slices in batch as
	// strictly read-only and MUST copy any bytes, strings, or values retained
	// past callback return.
	//
	// When zero-copy granule borrowing is unavailable for a part (e.g., block
	// cache disabled or part uncacheable, IncludeDocIDs is true, PreFilter is
	// non-nil, zero columns projected, any column is not cache-borrowable, or
	// column blocks are unaligned), ScanProjectedColumnsParallel transparently
	// falls back to the standard part-level batch path for that part.
	ZeroCopyGranules bool
	// PreFilterColumns and PreFilter enable PREWHERE filter-first column
	// decoding. When PreFilter is non-nil, ScanProjectedColumnsParallel decodes
	// ONLY PreFilterColumns (and only dictionaries required by PreFilterColumns
	// and string ZonePredicates) first per surviving part, then invokes
	// PreFilter with a batch whose Columns align 1:1 with PreFilterColumns
	// (along with Rows, Visible when mutations exist, PartIdx, Granules,
	// Generation, PartID, and GranuleRowOffsets when sub-part pruning is
	// available). batch.DocIDs is always nil during PreFilter regardless of
	// IncludeDocIDs so physical TCS1 document-ID reads are skipped for pruned
	// parts; when IncludeDocIDs is true, batch.DocIDs is populated before
	// invoking fn for surviving parts.
	//
	// When sub-part granule pruning is available (insert-only, !IncludeDocIDs,
	// and aligned prunable column blocks across prefilter + projected columns),
	// keepGranules is pre-filled with true (len == len(batch.GranuleRowOffsets)-1)
	// and PreFilter may set keepGranules[g] = false for non-matching granules.
	// When sub-part granule pruning is unavailable, keepGranules is nil.
	//
	// If PreFilter returns anyMatch == false (or clears all keepGranules to
	// false), the entire part is skipped without decoding remaining payload
	// columns or their dictionaries, and fn is not invoked for that part. If
	// only a subset of keepGranules remain true, remaining payload columns are
	// decoded only for the kept granules and fn receives only those granules.
	PreFilterColumns []string
	PreFilter        func(workerID int, batch *ProjectedColumnBatch, keepGranules []bool) (anyMatch bool, err error)
	// PreFilterGranule enables zero-copy granule-at-a-time PREWHERE filtering
	// over PreFilterColumns (mutually exclusive with PreFilter). When the column
	// block cache is active and columns are cache-borrowable and aligned (with
	// IncludeDocIDs == false), ScanProjectedColumnsParallel evaluates
	// PreFilterGranule directly over borrowed immutable cached granule slices
	// (zero memmove, zero makeslice) and only lazily decodes payload
	// dictionaries and borrows payload granule slices for granules where
	// PreFilterGranule returns keep == true, then invokes fn per surviving
	// granule. Callbacks must treat all slices in batch as strictly read-only
	// and must not retain them past callback return. When zero-copy granule
	// borrowing is unavailable, ScanProjectedColumnsParallel transparently falls
	// back to the part-level PREWHERE path while preserving exact row parity.
	PreFilterGranule func(workerID int, batch *ProjectedColumnBatch) (keep bool, err error)
	// PartDictFilter, when non-nil, is invoked after string dictionaries are
	// decoded (and again after payload dictionary decode on PREWHERE paths that
	// decode additional payload dictionaries), before borrowing payload row
	// codes or blocks. Implementations must be idempotent per (partIdx, colName).
	// lookup returns a read-only dictionary-only ProjectedColumnSlice
	// (DictArena/DictOffsets or Dict) for colName, or ok=false if unavailable.
	// Returning false prunes the part immediately without decoding payload rows.
	// Disabled centrally on non-bypass RLS scans so raw whole-part dictionaries
	// are never exposed across tenant boundaries.
	PartDictFilter func(workerID int, generation, partID uint64, partIdx int, lookup func(colName string) (ProjectedColumnSlice, bool)) bool
	// GranuleDictColFilterCols and GranuleDictColFilter enable granule-level
	// pruning on surviving zero-copy PREWHERE granules using dictionaries
	// already checked by PartDictFilter. On each granule passing PreFilter,
	// only non-skipped payload string columns listed in GranuleDictColFilterCols
	// are decoded first and passed to GranuleDictColFilter; returning false
	// skips decoding all remaining payload columns for that granule.
	// Disabled centrally on non-bypass RLS scans.
	GranuleDictColFilterCols []string
	GranuleDictColFilter     func(workerID int, generation, partID uint64, partIdx int, col *ProjectedColumnSlice, visible []bool) bool
	// FilterOnlyColumns, when non-empty (len == len(columnNames)), marks columns
	// projected solely for evaluating ZonePredicates (never read by fn for output,
	// GROUP BY, ORDER BY, or aggregates). On any part (or granule) where every
	// ZonePredicate referencing a filter-only column is guaranteed always-true
	// (and at least one ZonePredicate references that column),
	// ScanProjectedColumnsParallel skips decoding that column's granules (and its
	// dictionary when cached string min/max already proved satisfaction), leaving
	// its ProjectedColumnSlice value slices nil.
	FilterOnlyColumns []bool
	// AcceptDictCodesU32 opts in to receiving dictionary codes for
	// dictionary-encoded string columns in ProjectedColumnSlice.DictCodesU32
	// ([]uint32) instead of widening to DictCodes ([]int64) whenever all codes
	// fit in uint32. Callbacks must treat DictCodesU32 as strictly read-only
	// and fall back to DictCodes when DictCodesU32 is nil.
	AcceptDictCodesU32 bool
	// EnforceRLS opts in to engine-enforced declarative Row-Level Security
	// pushdown on RLS-enabled collections. Callers setting EnforceRLS MUST honor
	// ProjectedColumnBatch.Visible (returning rows only where Visible is nil or
	// Visible[i] is true). When EnforceRLS is true and the collection's RLS
	// policy is declarative (ReadPredicate == nil) with all policy fields backed
	// by declared typed_column_part columns, ScanProjectedColumnsParallel injects
	// the required RLS ZonePredicates and masks batch.Visible before invoking
	// fn. Opaque ReadPredicate closures and unbacked fields fail closed with
	// ErrColumnQueryPlanUnsupported. When EnforceRLS is false, non-bypass RLS
	// callers continue to fail closed with ErrColumnQueryPlanUnsupported.
	EnforceRLS bool
	// EnforceStringListZonePredicates opts in to row-level visibility masking
	// for caller-supplied ColumnZoneOpContainsAny entries in ZonePredicates
	// (in addition to part-level dictionary pruning). Callers setting
	// EnforceStringListZonePredicates MUST honor ProjectedColumnBatch.Visible
	// (returning rows only where Visible is nil or Visible[i] is true). When
	// false, caller-supplied ColumnZoneOpContainsAny predicates act only as
	// part-level zone pruning hints (RLS-injected ContainsAny predicates are
	// still enforced whenever EnforceRLS is true).
	EnforceStringListZonePredicates bool
}

// ColumnarBatchScanStats summarizes a completed parallel projected columnar scan.
type ColumnarBatchScanStats struct {
	RowsScanned               int64
	VisibleRows               int64
	GranulesScanned           int64
	GranulesPruned            int64
	PartsTotal                int64
	PartsScanned              int64
	PartsPruned               int64
	PreFilterPartsPruned      int64 // subset of PartsPruned skipped by PreFilter
	PreFilterGranulesPruned   int64 // subset of GranulesPruned skipped by PreFilter
	AlwaysTrueParts           int64 // surviving parts where >= 1 ZonePredicate was proven always-true
	SkippedFilterOnlyColParts int64 // (part, filter-only column) decodes skipped via always-true zone stats
	DocFallbackParts          int64 // pre-evolution parts that materialized >= 1 missing evolved column from primary documents
	DocFallbackRows           int64 // primary document lookups performed for pre-evolution missing-column fallback
}

// HasPreparedQueryReadyColumnGeneration reports whether the collection already
// has a prepared query-ready (QRBG) generation cached in memory for the current
// handle cipher policy. Callers can use this to prefer direct parallel
// typed_column_part scans over triggering an on-the-fly QRBG build on ad-hoc
// high-cardinality GROUP BY queries.
func (c *Collection) HasPreparedQueryReadyColumnGeneration() bool {
	if c == nil {
		return false
	}
	if c.hasWarmCollectionQueryReadyGenerationCache() {
		return true
	}
	state := queryReadyAutoStateFor(c)
	state.mu.Lock()
	explicitColumnAssetCiphersMu.RLock()
	liveStamp := resolveHandleColumnAssetCipherStampLocked(c.db)
	ready := state.valid && state.cipherStamp == liveStamp
	explicitColumnAssetCiphersMu.RUnlock()
	state.mu.Unlock()
	return ready
}

// ColumnarProjectedScanSupportsType reports whether a declared typed-storage
// value type can be projected directly by ScanProjectedColumnsParallel.
func ColumnarProjectedScanSupportsType(vt ColumnStoreValueType) bool {
	return projectedColumnKindForValueType(vt) != ProjectedColumnUnknown
}

// ColumnarZoneOrderSupportsField reports whether a declared typed-storage field
// supports min/max zone-map part ordering and dynamic Top-K pruning (integer
// columns and dictionary-encoded string/timestamp columns).
func ColumnarZoneOrderSupportsField(f TypedStorageField) bool {
	return columnMetadataAggSupportsIntStats(f.ValueType) || columnMetadataAggSupportsStringStats(f)
}

// ScanProjectedColumnsParallel scans only the requested declared typed columns
// directly from typedcolumn parts in parallel without reading primary row
// documents. It returns ErrColumnQueryPlanUnsupported fail-closed whenever the
// collection has no active typedcolumn parts, any requested column is not
// covered, or sorted-part mutation visibility is unsupported.
func (c *Collection) ScanProjectedColumnsParallel(
	ctx context.Context,
	columnNames []string,
	opts ColumnarBatchScanOptions,
	fn func(workerID int, batch *ProjectedColumnBatch) error,
) (ColumnarBatchScanStats, error) {
	if c == nil {
		return ColumnarBatchScanStats{}, errCollectionNil
	}
	if fn == nil {
		return ColumnarBatchScanStats{}, errors.New("collections: nil columnar batch visitor")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ColumnarBatchScanStats{}, err
	}
	var (
		rlsEnforcePushdown bool
		rlsResolved        RLSResolvedRead
	)
	if c.RLSEnabled() {
		var rlsErr error
		rlsResolved, rlsErr = c.ResolveRLSRead(ctx)
		if rlsErr != nil {
			return ColumnarBatchScanStats{}, rlsErr
		}
		if !rlsResolved.Bypass {
			if !opts.EnforceRLS {
				return ColumnarBatchScanStats{}, fmt.Errorf("%w: projected column scan is disabled when RLS is enforced", ErrColumnQueryPlanUnsupported)
			}
			if rlsResolved.RowCheckRequired {
				return ColumnarBatchScanStats{}, fmt.Errorf("%w: custom RLS ReadPredicate requires row-level evaluation", ErrColumnQueryPlanUnsupported)
			}
			rlsEnforcePushdown = true
		}
	}
	if rlsEnforcePushdown {
		// PartDictFilter and GranuleDictColFilter inspect raw whole-part
		// dictionaries (or payload codes before RLS-filtered output), so
		// disable both callbacks centrally for non-bypass RLS scans.
		opts.PartDictFilter = nil
		opts.GranuleDictColFilterCols = nil
		opts.GranuleDictColFilter = nil
	}

	if err := c.flushBufferedWrites(); err != nil {
		return ColumnarBatchScanStats{}, err
	}

	view, closeView, err := c.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if closeView != nil {
		defer closeView()
	}
	if err != nil {
		if strings.Contains(err.Error(), "requires active column manifest") {
			return ColumnarBatchScanStats{}, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
		}
		return ColumnarBatchScanStats{}, err
	}
	if !view.ColumnStoreEnabled {
		return ColumnarBatchScanStats{}, fmt.Errorf("%w: typed storage not enabled", ErrColumnQueryPlanUnsupported)
	}
	if len(view.AssetRefs) == 0 {
		return ColumnarBatchScanStats{}, nil
	}
	if len(view.TypedColumnPartRefs) == 0 {
		return ColumnarBatchScanStats{}, fmt.Errorf("%w: no typed_column_part assets in manifest", ErrColumnQueryPlanUnsupported)
	}

	// Resolve requested column names against view.FullConfig using an immutable
	// schema bundle cached across queries (validated structurally against
	// view.FullConfig.Columns so DDL or schema evolution never reads stale state).
	schemaBundle := lookupOrBuildProjectedScanSchemaBundle(&view.FullConfig)
	fields := schemaBundle.fields
	fieldByName := schemaBundle.fieldByName
	resolvedNames := make([]string, len(columnNames))
	resolvedFields := make([]TypedStorageField, len(columnNames))
	for i, name := range columnNames {
		f, ok := fieldByName[name]
		if !ok {
			return ColumnarBatchScanStats{}, fmt.Errorf("%w: column %q not declared in typed storage", ErrColumnQueryPlanUnsupported, name)
		}
		if !ColumnarProjectedScanSupportsType(f.ValueType) {
			return ColumnarBatchScanStats{}, fmt.Errorf("%w: column %q value_type %q unsupported for columnar projection", ErrColumnQueryPlanUnsupported, name, f.ValueType)
		}
		colName := f.Name
		if colName == "" {
			colName = f.Path
		}
		resolvedNames[i] = colName
		resolvedFields[i] = f
	}

	origColCount := len(resolvedNames)
	type projectedRLSBinding struct {
		pred    RLSPredicate
		colIdx  int
		zoneIdx int
	}
	type projectedStringListBinding struct {
		pred    RLSPredicate
		colName string
		field   TypedStorageField
		zoneIdx int
	}
	var (
		rlsBindings        []projectedRLSBinding
		stringListBindings []projectedStringListBinding
	)
	if rlsEnforcePushdown {
		// Resolve strictly by document Path (falling back to Name only when Path is empty)
		// so a storage Name can never shadow an authoritative RLS document path.
		fieldByPath, ambiguousPath := schemaBundle.rlsFieldsByPath()
		rlsBindings = make([]projectedRLSBinding, 0, len(rlsResolved.Predicates))
		zoneCloned := false
		filterOnlyCloned := false
		for _, pred := range rlsResolved.Predicates {
			if ambiguousPath[pred.Field] {
				return ColumnarBatchScanStats{}, fmt.Errorf("%w: ambiguous RLS field path %q in typed storage", ErrColumnQueryPlanUnsupported, pred.Field)
			}
			f, ok := fieldByPath[pred.Field]
			if !ok {
				return ColumnarBatchScanStats{}, fmt.Errorf("%w: RLS field %q not declared in typed storage", ErrColumnQueryPlanUnsupported, pred.Field)
			}
			if pred.Op == RLSPredicateContainsAny {
				if pred.IsInt64 {
					return ColumnarBatchScanStats{}, fmt.Errorf("%w: RLS contains_any predicate on %q requires string values", ErrColumnQueryPlanUnsupported, pred.Field)
				}
				if f.ValueType != ColumnStoreValueStringList {
					return ColumnarBatchScanStats{}, fmt.Errorf("%w: RLS contains_any field %q value_type %q requires string_list", ErrColumnQueryPlanUnsupported, pred.Field, f.ValueType)
				}
			} else if !ColumnarProjectedScanSupportsType(f.ValueType) {
				return ColumnarBatchScanStats{}, fmt.Errorf("%w: RLS field %q value_type %q unsupported for columnar projection", ErrColumnQueryPlanUnsupported, pred.Field, f.ValueType)
			}
			colName := f.Name
			if colName == "" {
				colName = f.Path
			}
			// Fail closed if the resolved storage column name collides with
			// any other field's Name or Path, since downstream zone-map and
			// cache lookups share the Name/Path namespace.
			for fi := range fields {
				other := &fields[fi]
				otherPath := other.Path
				if otherPath == "" {
					otherPath = other.Name
				}
				if otherPath == pred.Field {
					continue
				}
				if other.Name == colName || other.Path == colName {
					return ColumnarBatchScanStats{}, fmt.Errorf("%w: ambiguous RLS storage column %q for path %q", ErrColumnQueryPlanUnsupported, colName, pred.Field)
				}
			}
			zp, ok := pred.ToZonePredicate(colName)
			if !ok {
				return ColumnarBatchScanStats{}, fmt.Errorf("%w: RLS predicate on %q cannot be pushed to columnar scan", ErrColumnQueryPlanUnsupported, pred.Field)
			}
			zoneIdx := -1
			for zi := range opts.ZonePredicates {
				if columnZonePredicatesEqual(opts.ZonePredicates[zi], zp) {
					zoneIdx = zi
					break
				}
			}
			if zoneIdx < 0 {
				if !zoneCloned {
					zps := make([]ColumnZonePredicate, len(opts.ZonePredicates), len(opts.ZonePredicates)+len(rlsResolved.Predicates))
					copy(zps, opts.ZonePredicates)
					opts.ZonePredicates = zps
					zoneCloned = true
				}
				zoneIdx = len(opts.ZonePredicates)
				opts.ZonePredicates = append(opts.ZonePredicates, zp)
			}
			if pred.Op == RLSPredicateContainsAny {
				stringListBindings = append(stringListBindings, projectedStringListBinding{
					pred:    pred,
					colName: colName,
					field:   f,
					zoneIdx: zoneIdx,
				})
				continue
			}
			colIdx := -1
			for i, existing := range resolvedNames {
				if existing == colName {
					colIdx = i
					break
				}
			}
			if colIdx < 0 {
				colIdx = len(resolvedNames)
				resolvedNames = append(resolvedNames, colName)
				resolvedFields = append(resolvedFields, f)
				if len(opts.FilterOnlyColumns) == origColCount && !filterOnlyCloned {
					fo := make([]bool, len(opts.FilterOnlyColumns), len(opts.FilterOnlyColumns)+len(rlsResolved.Predicates))
					copy(fo, opts.FilterOnlyColumns)
					opts.FilterOnlyColumns = fo
					filterOnlyCloned = true
				}
				if filterOnlyCloned {
					opts.FilterOnlyColumns = append(opts.FilterOnlyColumns, true)
				}
			}
			rlsBindings = append(rlsBindings, projectedRLSBinding{
				pred:    pred,
				colIdx:  colIdx,
				zoneIdx: zoneIdx,
			})
		}
	}

	// Validate ColumnZoneOpContainsAny and string_list zone predicates fail-closed.
	hasAlwaysEmptyZonePred := false
	for zi, zp := range opts.ZonePredicates {
		f, hasField := fieldByName[zp.Column]
		if zp.Op == ColumnZoneOpContainsAny {
			if !zp.IsString {
				return ColumnarBatchScanStats{}, fmt.Errorf("%w: ColumnZoneOpContainsAny on %q requires IsString=true", ErrColumnQueryPlanUnsupported, zp.Column)
			}
			if zp.Negated {
				return ColumnarBatchScanStats{}, fmt.Errorf("%w: ColumnZoneOpContainsAny on %q does not support Negated=true", ErrColumnQueryPlanUnsupported, zp.Column)
			}
			if !hasField || f.ValueType != ColumnStoreValueStringList {
				return ColumnarBatchScanStats{}, fmt.Errorf("%w: ColumnZoneOpContainsAny on %q requires a declared string_list column", ErrColumnQueryPlanUnsupported, zp.Column)
			}
			if len(zp.StrSet) == 0 {
				hasAlwaysEmptyZonePred = true
			}
			if opts.EnforceStringListZonePredicates {
				colName := cmp.Or(f.Name, f.Path)
				docPath := cmp.Or(f.Path, f.Name)
				normZP := zp
				normZP.Column = colName
				alreadyBound := false
				for _, existing := range stringListBindings {
					if existing.zoneIdx == zi {
						alreadyBound = true
						break
					}
					if existingZP, ok := existing.pred.ToZonePredicate(existing.colName); ok && columnZonePredicatesEqual(existingZP, normZP) {
						alreadyBound = true
						break
					}
				}
				if !alreadyBound {
					stringListBindings = append(stringListBindings, projectedStringListBinding{
						pred: RLSPredicate{
							Field:           docPath,
							Op:              RLSPredicateContainsAny,
							StrVals:         zp.StrSet,
							CaseInsensitive: zp.CaseInsensitive,
						},
						colName: colName,
						field:   f,
						zoneIdx: zi,
					})
				}
			}
		} else if hasField && f.ValueType == ColumnStoreValueStringList {
			return ColumnarBatchScanStats{}, fmt.Errorf("%w: column %q value_type string_list only supports ColumnZoneOpContainsAny", ErrColumnQueryPlanUnsupported, zp.Column)
		}
	}

	if opts.PreFilter != nil && opts.PreFilterGranule != nil {
		return ColumnarBatchScanStats{}, errors.New("collections: cannot specify both PreFilter and PreFilterGranule")
	}
	hasPreFilter := opts.PreFilter != nil
	hasPreFilterGranule := opts.PreFilterGranule != nil
	hasAnyPreFilter := hasPreFilter || hasPreFilterGranule
	var (
		preNames         []string
		preFields        []TypedStorageField
		payloadNames     []string
		payloadFields    []TypedStorageField
		unionNames       []string
		unionFields      []TypedStorageField
		finalFromPre     []int
		finalFromPayload []int
		origPreColCount  int
		rlsPreBindings   []projectedRLSBinding
	)
	if hasAnyPreFilter {
		preNames = make([]string, len(opts.PreFilterColumns))
		preFields = make([]TypedStorageField, len(opts.PreFilterColumns))
		useSmallPreIndex := len(opts.PreFilterColumns)+len(resolvedNames)+len(rlsBindings) <= 24
		var (
			preIdxByName     map[string]int
			unionSeen        map[string]struct{}
			payloadIdxByName map[string]int
		)
		if !useSmallPreIndex {
			preIdxByName = make(map[string]int, len(opts.PreFilterColumns)+len(rlsBindings))
			unionSeen = make(map[string]struct{}, len(opts.PreFilterColumns)+len(resolvedNames))
			payloadIdxByName = make(map[string]int, len(resolvedNames))
		}
		unionNames = make([]string, 0, len(opts.PreFilterColumns)+len(resolvedNames))
		unionFields = make([]TypedStorageField, 0, len(opts.PreFilterColumns)+len(resolvedNames))
		for i, name := range opts.PreFilterColumns {
			f, ok := fieldByName[name]
			if !ok {
				return ColumnarBatchScanStats{}, fmt.Errorf("%w: prefilter column %q not declared in typed storage", ErrColumnQueryPlanUnsupported, name)
			}
			if !ColumnarProjectedScanSupportsType(f.ValueType) {
				return ColumnarBatchScanStats{}, fmt.Errorf("%w: prefilter column %q value_type %q unsupported for columnar projection", ErrColumnQueryPlanUnsupported, name, f.ValueType)
			}
			colName := f.Name
			if colName == "" {
				colName = f.Path
			}
			preNames[i] = colName
			preFields[i] = f
			if useSmallPreIndex {
				if !slices.Contains(unionNames, colName) {
					unionNames = append(unionNames, colName)
					unionFields = append(unionFields, f)
				}
			} else {
				if _, exists := preIdxByName[colName]; !exists {
					preIdxByName[colName] = i
				}
				if _, exists := unionSeen[colName]; !exists {
					unionSeen[colName] = struct{}{}
					unionNames = append(unionNames, colName)
					unionFields = append(unionFields, f)
				}
			}
		}
		origPreColCount = len(preNames)
		if rlsEnforcePushdown && len(rlsBindings) > 0 {
			rlsPreBindings = make([]projectedRLSBinding, len(rlsBindings))
			for i, b := range rlsBindings {
				colName := resolvedNames[b.colIdx]
				var pi int
				var ok bool
				if useSmallPreIndex {
					pi = slices.Index(preNames, colName)
					ok = pi >= 0
				} else {
					pi, ok = preIdxByName[colName]
				}
				if !ok {
					pi = len(preNames)
					preNames = append(preNames, colName)
					preFields = append(preFields, resolvedFields[b.colIdx])
					if useSmallPreIndex {
						if !slices.Contains(unionNames, colName) {
							unionNames = append(unionNames, colName)
							unionFields = append(unionFields, resolvedFields[b.colIdx])
						}
					} else {
						preIdxByName[colName] = pi
						if _, exists := unionSeen[colName]; !exists {
							unionSeen[colName] = struct{}{}
							unionNames = append(unionNames, colName)
							unionFields = append(unionFields, resolvedFields[b.colIdx])
						}
					}
				}
				rlsPreBindings[i] = projectedRLSBinding{
					pred:    b.pred,
					colIdx:  pi,
					zoneIdx: b.zoneIdx,
				}
			}
		}
		finalFromPre = make([]int, len(resolvedNames))
		finalFromPayload = make([]int, len(resolvedNames))
		for fi, name := range resolvedNames {
			var pi int
			var inPre bool
			if useSmallPreIndex {
				pi = slices.Index(preNames, name)
				inPre = pi >= 0
			} else {
				pi, inPre = preIdxByName[name]
			}
			if inPre {
				finalFromPre[fi] = pi
				finalFromPayload[fi] = -1
				continue
			}
			finalFromPre[fi] = -1
			var pli int
			var inPayload bool
			if useSmallPreIndex {
				pli = slices.Index(payloadNames, name)
				inPayload = pli >= 0
			} else {
				pli, inPayload = payloadIdxByName[name]
			}
			if inPayload {
				finalFromPayload[fi] = pli
				continue
			}
			pli = len(payloadNames)
			if !useSmallPreIndex {
				payloadIdxByName[name] = pli
			}
			payloadNames = append(payloadNames, name)
			payloadFields = append(payloadFields, resolvedFields[fi])
			finalFromPayload[fi] = pli
			if useSmallPreIndex {
				if !slices.Contains(unionNames, name) {
					unionNames = append(unionNames, name)
					unionFields = append(unionFields, resolvedFields[fi])
				}
			} else if _, exists := unionSeen[name]; !exists {
				unionSeen[name] = struct{}{}
				unionNames = append(unionNames, name)
				unionFields = append(unionFields, resolvedFields[fi])
			}
		}
	}

	refsByGeneration, err := typedColumnPhysicalQueryRefsByGeneration(view)
	if err != nil {
		return ColumnarBatchScanStats{}, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
	}
	if err := validateTypedColumnMultipartAssetPairing(refsByGeneration, view.AssetRefs); err != nil {
		return ColumnarBatchScanStats{}, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
	}

	hasSortKey := typedColumnRefsHaveSortKey(refsByGeneration)
	if opts.IncludeDocIDs && hasSortKey && view.MutationParts != 0 {
		return ColumnarBatchScanStats{}, fmt.Errorf("%w: document ID projection unsupported for sorted typed_column_part with mutations", ErrColumnQueryPlanUnsupported)
	}

	var idOnlyProjection columnPhysicalScanProjection
	if opts.IncludeDocIDs {
		idOnlyProjection.outputByColumn = make([]int, len(view.Config.Columns))
		for i := range idOnlyProjection.outputByColumn {
			idOnlyProjection.outputByColumn[i] = -1
		}
	}

	readIntegrity := opts.ReadIntegrity
	if readIntegrity == "" {
		readIntegrity = ColumnAssetReadIntegrityCachedVerify
	}
	if _, err := columnAssetReadIntegrityVerifyChecksum(readIntegrity); err != nil {
		return ColumnarBatchScanStats{}, err
	}

	var visState *typedColumnLatestVisibilityState
	if view.MutationParts != 0 {
		if typedColumnRefsHaveSortKey(refsByGeneration) {
			return ColumnarBatchScanStats{}, typedColumnSortedMutationVisibilityUnsupported("projected columnar scan")
		}
		visCache, err := newColumnPhysicalAssetReadCacheForView(view, readIntegrity)
		if err != nil {
			return ColumnarBatchScanStats{}, err
		}
		var visDiag TypedColumnInt64PredicateScanDiagnostics
		visState, err = buildTypedColumnLatestVisibilityState(view, &visCache, &visDiag)
		_ = visCache.close()
		if err != nil {
			return ColumnarBatchScanStats{}, fmt.Errorf("%w: visibility state: %v", ErrColumnQueryPlanUnsupported, err)
		}
	}

	tasks := make([]projectedScanPartTask, 0, len(view.AssetRefs))
	for i, physical := range view.AssetRefs {
		if physical.Reason == ColumnPublishOperationDelete {
			continue
		}
		typedRef, ok := refsByGeneration[physical.Ref.Generation]
		if !ok {
			return ColumnarBatchScanStats{}, fmt.Errorf("%w: missing typed_column_part for generation %d", ErrColumnQueryPlanUnsupported, physical.Ref.Generation)
		}
		tasks = append(tasks, projectedScanPartTask{partIdx: i, physical: physical, typedRef: typedRef})
	}
	if len(tasks) == 0 {
		return ColumnarBatchScanStats{}, nil
	}
	totalParts := len(tasks)

	// Wave B1b: When a verified compact generation-level zone & stats summary
	// exists (insert-only, non-Verify integrity), prune non-matching integer and
	// bounded dictionary-string zone parts BEFORE opening, statting, or mmapping
	// any pruned .tca file!
	hasEarlyZonePred := false
	for _, zp := range opts.ZonePredicates {
		if !zp.IsString {
			hasEarlyZonePred = true
			break
		}
		if !zp.CaseInsensitive && zp.Op != ColumnZoneOpLike && zp.Op != ColumnZoneOpContainsAny {
			if f, ok := fieldByName[zp.Column]; ok && columnMetadataAggSupportsStringStats(f) {
				hasEarlyZonePred = true
				break
			}
		}
	}
	wantGenSummaryForZoneOrder := false
	{
		zCol := opts.OrderByZoneColumn
		if zCol == "" && opts.TopKBound != nil && opts.TopKBound.Column != "" {
			zCol = opts.TopKBound.Column
		}
		if zCol != "" {
			if f, ok := fieldByName[zCol]; ok && ColumnarZoneOrderSupportsField(f) {
				wantGenSummaryForZoneOrder = true
			}
		}
	}
	var (
		genSummary            *ColumnGenerationSummary
		genSummaryPrunedParts int64
		genSummaryPrunedGran  int64
	)
	if visState == nil &&
		readIntegrity != ColumnAssetReadIntegrityVerify &&
		!hasAlwaysEmptyZonePred &&
		(hasEarlyZonePred || wantGenSummaryForZoneOrder) {
		gs, hasGS, gsErr := loadColumnGenerationSummaryForView(view)
		if gsErr != nil {
			return ColumnarBatchScanStats{PartsTotal: int64(totalParts)}, gsErr
		}
		if err := ctx.Err(); err != nil {
			return ColumnarBatchScanStats{PartsTotal: int64(totalParts)}, err
		}
		if hasGS {
			genSummary = gs
			if hasEarlyZonePred {
				surviving := tasks[:0]
				for _, task := range tasks {
					if err := ctx.Err(); err != nil {
						return ColumnarBatchScanStats{
							PartsTotal:     int64(totalParts),
							PartsPruned:    genSummaryPrunedParts,
							GranulesPruned: genSummaryPrunedGran,
						}, err
					}
					partSum, ok := genSummary.partByRef(task.typedRef.Ref)
					if ok && (partSum.HasIntStats || partSum.HasStrStats) && !columnGenerationPartSummaryMatchesZone(genSummary, partSum, fieldByName, opts.ZonePredicates) {
						genSummaryPrunedParts++
						genSummaryPrunedGran += int64(partSum.Granules)
						continue
					}
					surviving = append(surviving, task)
				}
				tasks = surviving
				if err := ctx.Err(); err != nil {
					return ColumnarBatchScanStats{
						PartsTotal:     int64(totalParts),
						PartsPruned:    genSummaryPrunedParts,
						GranulesPruned: genSummaryPrunedGran,
					}, err
				}
				if len(tasks) == 0 {
					return ColumnarBatchScanStats{
						PartsTotal:     int64(totalParts),
						PartsPruned:    genSummaryPrunedParts,
						GranulesPruned: genSummaryPrunedGran,
					}, nil
				}
			}
		}
	}

	blockCache := activeColumnBlockCache()
	allowBlockCache := blockCache != nil && readIntegrity != ColumnAssetReadIntegritySkipChecksums
	allowHeaderMetaCache := readIntegrity != ColumnAssetReadIntegritySkipChecksums && view.ColumnAssetRootDir != ""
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
	uniquePartCount := len(tasks)
	// Expand eligible multi-granule parts into disjoint [blockStart, blockEnd)
	// sub-tasks BEFORE clamping workers to len(tasks) and before allocating
	// per-worker slices (e.g., workerRLSVis).
	canSplitIntraPart := workers > 1 &&
		len(tasks) < workers*2 &&
		opts.TopKBound == nil &&
		opts.OrderByZoneColumn == "" &&
		opts.PreFilter == nil &&
		!opts.IncludeDocIDs &&
		!hasAlwaysEmptyZonePred &&
		len(stringListBindings) == 0 &&
		allowBlockCache &&
		blockCache.enabled() &&
		cleanRootDir != "" &&
		((hasPreFilterGranule && len(preNames) > 0) || (opts.ZeroCopyGranules && !hasAnyPreFilter && len(resolvedNames) > 0))
	if canSplitIntraPart {
		tasks = expandProjectedScanTasksForIntraPartParallelism(tasks, workers, allowHeaderMetaCache, cleanRootDir)
	}
	if workers > len(tasks) {
		workers = len(tasks)
	}
	partPrefetchCapBytes := currentColumnLookaheadPrefetchBudget(workers, uniquePartCount).perPartCapBytes
	if partPrefetchCapBytes <= 0 {
		partPrefetchCapBytes = columnLookaheadMinPerPartBytes
	}

	if rlsEnforcePushdown && len(rlsBindings) > 0 {
		applyRLSMask := func(workerID int, batch *ProjectedColumnBatch, bindings []projectedRLSBinding, visBufs [][]bool) (origCols []ProjectedColumnSlice, origVis []bool, restoreVis bool, kept int, err error) {
			origCols = batch.Columns
			origVis = batch.Visible
			allAlwaysTrue := true
			for i := range bindings {
				if !batch.IsZonePredicateAlwaysTrue(bindings[i].zoneIdx) {
					allAlwaysTrue = false
					break
				}
			}
			if allAlwaysTrue {
				return origCols, origVis, false, batch.Rows, nil
			}
			if workerID < 0 || workerID >= len(visBufs) {
				return origCols, origVis, false, 0, fmt.Errorf("%w: invalid RLS workerID=%d", ErrColumnQueryPlanUnsupported, workerID)
			}
			vis := visBufs[workerID]
			if cap(vis) < batch.Rows {
				vis = make([]bool, batch.Rows)
				visBufs[workerID] = vis
			} else {
				vis = vis[:batch.Rows]
			}
			anyFiltered := false
			for r := 0; r < batch.Rows; r++ {
				if origVis != nil && !origVis[r] {
					vis[r] = false
					continue
				}
				allowed := true
				for i := range bindings {
					b := &bindings[i]
					if batch.IsZonePredicateAlwaysTrue(b.zoneIdx) {
						continue
					}
					if b.colIdx >= len(origCols) || !matchRLSPredicateSliceValue(&origCols[b.colIdx], r, b.pred) {
						allowed = false
						break
					}
				}
				vis[r] = allowed
				if allowed {
					kept++
				} else {
					anyFiltered = true
				}
			}
			if kept > 0 && anyFiltered {
				batch.Visible = vis
				restoreVis = true
			}
			return origCols, origVis, restoreVis, kept, nil
		}

		origFn := fn
		workerRLSVis := make([][]bool, workers)
		fn = func(workerID int, batch *ProjectedColumnBatch) error {
			if batch == nil || batch.Rows == 0 {
				return nil
			}
			origCols, origVis, restoreVis, kept, err := applyRLSMask(workerID, batch, rlsBindings, workerRLSVis)
			if err != nil {
				return err
			}
			if kept == 0 {
				return nil
			}
			trimCols := origColCount < len(origCols)
			if trimCols {
				batch.Columns = origCols[:origColCount]
			}
			err = origFn(workerID, batch)
			if restoreVis {
				batch.Visible = origVis
			}
			if trimCols {
				batch.Columns = origCols
			}
			return err
		}

		if hasPreFilter && len(rlsPreBindings) > 0 {
			origPreFilter := opts.PreFilter
			workerRLSPreVis := make([][]bool, workers)
			opts.PreFilter = func(workerID int, batch *ProjectedColumnBatch, keepGranules []bool) (bool, error) {
				if batch == nil || batch.Rows == 0 {
					return false, nil
				}
				origCols, origVis, restoreVis, kept, err := applyRLSMask(workerID, batch, rlsPreBindings, workerRLSPreVis)
				if err != nil {
					return false, err
				}
				if kept == 0 {
					return false, nil
				}
				trimCols := origPreColCount < len(origCols)
				if trimCols {
					batch.Columns = origCols[:origPreColCount]
				}
				keep, err := origPreFilter(workerID, batch, keepGranules)
				if restoreVis {
					batch.Visible = origVis
				}
				if trimCols {
					batch.Columns = origCols
				}
				return keep, err
			}
		}

		if hasPreFilterGranule && len(rlsPreBindings) > 0 {
			origPreFilterGranule := opts.PreFilterGranule
			workerRLSPreVis := make([][]bool, workers)
			opts.PreFilterGranule = func(workerID int, batch *ProjectedColumnBatch) (bool, error) {
				if batch == nil || batch.Rows == 0 {
					return false, nil
				}
				origCols, origVis, restoreVis, kept, err := applyRLSMask(workerID, batch, rlsPreBindings, workerRLSPreVis)
				if err != nil {
					return false, err
				}
				if kept == 0 {
					return false, nil
				}
				trimCols := origPreColCount < len(origCols)
				if trimCols {
					batch.Columns = origCols[:origPreColCount]
				}
				keep, err := origPreFilterGranule(workerID, batch)
				if restoreVis {
					batch.Visible = origVis
				}
				if trimCols {
					batch.Columns = origCols
				}
				return keep, err
			}
		}
	}

	var (
		nextTask                  atomic.Int64
		rowsScanned               atomic.Int64
		visibleRows               atomic.Int64
		granulesScanned           atomic.Int64
		granulesPruned            atomic.Int64
		partsScanned              atomic.Int64
		partsPruned               atomic.Int64
		preFilterPartsPruned      atomic.Int64
		preFilterGranulesPruned   atomic.Int64
		alwaysTrueParts           atomic.Int64
		skippedFilterOnlyColParts atomic.Int64
		docFallbackParts          atomic.Int64
		docFallbackRows           atomic.Int64
		firstErr                  error
		errOnce                   sync.Once
		cancelFlag                atomic.Bool
		wg                        sync.WaitGroup
	)
	setErr := func(e error) {
		if e != nil {
			errOnce.Do(func() {
				firstErr = e
				cancelFlag.Store(true)
			})
		}
	}
	if genSummaryPrunedParts > 0 {
		partsPruned.Store(genSummaryPrunedParts)
	}
	if genSummaryPrunedGran > 0 {
		granulesPruned.Store(genSummaryPrunedGran)
	}

	var requestedDictReqs map[string]ProjectedDictRequirement
	var effectiveDictReqs map[string]ProjectedDictRequirement
	if len(opts.DictRequirements) > 0 {
		requestedDictReqs = make(map[string]ProjectedDictRequirement, len(opts.DictRequirements))
		effectiveDictReqs = make(map[string]ProjectedDictRequirement, len(opts.DictRequirements))
		for rawName, req := range opts.DictRequirements {
			if req != ProjectedDictLengthsOnly && req != ProjectedDictEmptyOnly {
				continue
			}
			f, ok := fieldByName[rawName]
			if !ok || f.ValueType != ColumnStoreValueString || !f.Dictionary {
				continue
			}
			colName := f.Name
			if colName == "" {
				colName = f.Path
			}
			// Keep the richer requirement if the caller passed both Name and Path.
			if prev, exists := requestedDictReqs[colName]; exists && prev == ProjectedDictLengthsOnly {
				continue
			}
			requestedDictReqs[colName] = req
			if !opts.PopulateDictHashes {
				effectiveDictReqs[colName] = req
			}
		}
		if len(opts.GranuleDictColFilterCols) > 0 {
			for _, gCol := range opts.GranuleDictColFilterCols {
				colName := gCol
				if f, ok := fieldByName[gCol]; ok {
					if f.Name != "" {
						colName = f.Name
					} else if f.Path != "" {
						colName = f.Path
					}
				}
				delete(effectiveDictReqs, colName)
			}
		}
	}

	var dictModes map[string]typedColumnAdapterDictionaryMode
	var payloadDictModes map[string]typedColumnAdapterDictionaryMode
	var dictLightReqs map[string]ProjectedDictRequirement
	var payloadDictLightReqs map[string]ProjectedDictRequirement
	if hasAnyPreFilter {
		for i, f := range preFields {
			if projectedColumnKindForValueType(f.ValueType) == ProjectedColumnString {
				colName := preNames[i]
				if req, isLight := effectiveDictReqs[colName]; isLight {
					if dictLightReqs == nil {
						dictLightReqs = make(map[string]ProjectedDictRequirement, len(effectiveDictReqs))
					}
					dictLightReqs[colName] = req
				} else {
					if dictModes == nil {
						dictModes = make(map[string]typedColumnAdapterDictionaryMode, len(preNames)+len(opts.ZonePredicates))
					}
					dictModes[colName] = typedColumnAdapterDictionaryMode{ValuesByCode: true}
				}
			}
		}
	} else {
		for i, f := range resolvedFields {
			if projectedColumnKindForValueType(f.ValueType) == ProjectedColumnString {
				colName := resolvedNames[i]
				if req, isLight := effectiveDictReqs[colName]; isLight {
					if dictLightReqs == nil {
						dictLightReqs = make(map[string]ProjectedDictRequirement, len(effectiveDictReqs))
					}
					dictLightReqs[colName] = req
				} else {
					if dictModes == nil {
						dictModes = make(map[string]typedColumnAdapterDictionaryMode, len(resolvedNames)+len(opts.ZonePredicates))
					}
					dictModes[colName] = typedColumnAdapterDictionaryMode{ValuesByCode: true}
				}
			}
		}
	}
	hasStringZonePred := false
	hasNonStringZonePred := false
	var stringZonePreds []ColumnZonePredicate
	var nonStringZonePreds []ColumnZonePredicate
	var stringZoneIndices []int
	var nonStringZoneIndices []int
	var stringZoneColNames []string
	var stringZoneNullable []bool
	var zonePredsByCol map[string][]int
	var dictColRequiredByNonFilterOnly map[string]bool
	if len(opts.ZonePredicates) > 0 {
		zonePredsByCol = make(map[string][]int, len(opts.ZonePredicates))
	}
	for zi, zp := range opts.ZonePredicates {
		colName := zp.Column
		colNullable := false
		if f, ok := fieldByName[zp.Column]; ok {
			if f.Name != "" {
				colName = f.Name
			} else if f.Path != "" {
				colName = f.Path
			}
			colNullable = f.Nullable
		}
		zonePredsByCol[colName] = append(zonePredsByCol[colName], zi)
		if zp.IsString {
			if f, ok := fieldByName[zp.Column]; ok && (projectedColumnKindForValueType(f.ValueType) == ProjectedColumnString || f.ValueType == ColumnStoreValueStringList) {
				delete(effectiveDictReqs, colName)
				delete(dictLightReqs, colName)
				if dictModes == nil {
					dictModes = make(map[string]typedColumnAdapterDictionaryMode, len(resolvedNames)+len(opts.ZonePredicates))
				}
				m := dictModes[colName]
				m.ValuesByCode = true
				dictModes[colName] = m
				hasStringZonePred = true
				if zp.Op == ColumnZoneOpLike || zp.Op == ColumnZoneOpContainsAny {
					if dictColRequiredByNonFilterOnly == nil {
						dictColRequiredByNonFilterOnly = make(map[string]bool, 4)
					}
					dictColRequiredByNonFilterOnly[colName] = true
				}
			}
			stringZonePreds = append(stringZonePreds, zp)
			stringZoneIndices = append(stringZoneIndices, zi)
			stringZoneColNames = append(stringZoneColNames, colName)
			stringZoneNullable = append(stringZoneNullable, colNullable)
		} else {
			hasNonStringZonePred = true
			nonStringZonePreds = append(nonStringZonePreds, zp)
			nonStringZoneIndices = append(nonStringZoneIndices, zi)
		}
	}
	hasStringTopKBound := false
	if opts.TopKBound != nil && opts.TopKBound.IsString && opts.TopKBound.Column != "" {
		if f, ok := fieldByName[opts.TopKBound.Column]; ok && columnMetadataAggSupportsStringStats(f) {
			if dictModes == nil {
				dictModes = make(map[string]typedColumnAdapterDictionaryMode, len(resolvedNames)+len(opts.ZonePredicates)+1)
			}
			name := f.Name
			if name == "" {
				name = f.Path
			}
			delete(effectiveDictReqs, name)
			delete(dictLightReqs, name)
			m := dictModes[name]
			m.ValuesByCode = true
			dictModes[name] = m
			hasStringTopKBound = true
			if dictColRequiredByNonFilterOnly == nil {
				dictColRequiredByNonFilterOnly = make(map[string]bool, 4)
			}
			dictColRequiredByNonFilterOnly[name] = true
		}
	}
	// Resolve filter-only columns eligible for per-part/per-granule decode skipping
	// when all ZonePredicates referencing them are proven always-true.
	var (
		filterOnlyByName            map[string]bool
		resolvedFilterOnlyZonePreds [][]int
		preFilterOnlyZonePreds      [][]int
		payloadFilterOnlyZonePreds  [][]int
		unionFilterOnlyZonePreds    [][]int
		hasSkippableDictCol         bool
	)
	if len(opts.FilterOnlyColumns) == len(resolvedNames) && len(opts.ZonePredicates) > 0 {
		notFilterOnly := make(map[string]bool, len(resolvedNames))
		for i, name := range resolvedNames {
			if !opts.FilterOnlyColumns[i] {
				notFilterOnly[name] = true
			}
		}
		for i, name := range resolvedNames {
			if opts.FilterOnlyColumns[i] && !notFilterOnly[name] && len(zonePredsByCol[name]) > 0 {
				if filterOnlyByName == nil {
					filterOnlyByName = make(map[string]bool, len(resolvedNames))
				}
				filterOnlyByName[name] = true
			}
		}
		if len(filterOnlyByName) > 0 {
			resolvedFilterOnlyZonePreds = make([][]int, len(resolvedNames))
			for i, name := range resolvedNames {
				if filterOnlyByName[name] {
					resolvedFilterOnlyZonePreds[i] = zonePredsByCol[name]
				}
			}
			if hasAnyPreFilter {
				preFilterOnlyZonePreds = make([][]int, len(preNames))
				for i, name := range preNames {
					if filterOnlyByName[name] {
						preFilterOnlyZonePreds[i] = zonePredsByCol[name]
					}
				}
				payloadFilterOnlyZonePreds = make([][]int, len(payloadNames))
				for i, name := range payloadNames {
					if filterOnlyByName[name] {
						payloadFilterOnlyZonePreds[i] = zonePredsByCol[name]
					}
				}
				unionFilterOnlyZonePreds = make([][]int, len(unionNames))
				for i, name := range unionNames {
					if filterOnlyByName[name] {
						unionFilterOnlyZonePreds[i] = zonePredsByCol[name]
					}
				}
			}
			if len(dictModes) > 0 {
				for colName := range dictModes {
					if !filterOnlyByName[colName] {
						if dictColRequiredByNonFilterOnly == nil {
							dictColRequiredByNonFilterOnly = make(map[string]bool, len(dictModes))
						}
						dictColRequiredByNonFilterOnly[colName] = true
					} else if !dictColRequiredByNonFilterOnly[colName] {
						hasSkippableDictCol = true
					}
				}
			}
		}
	}
	hasFilterOnlyCols := len(filterOnlyByName) > 0
	if hasAnyPreFilter {
		for i, f := range payloadFields {
			if projectedColumnKindForValueType(f.ValueType) != ProjectedColumnString {
				continue
			}
			name := payloadNames[i]
			if _, already := dictModes[name]; already {
				continue
			}
			if _, alreadyLight := dictLightReqs[name]; alreadyLight {
				continue
			}
			if req, isLight := effectiveDictReqs[name]; isLight {
				if payloadDictLightReqs == nil {
					payloadDictLightReqs = make(map[string]ProjectedDictRequirement, len(effectiveDictReqs))
				}
				payloadDictLightReqs[name] = req
				continue
			}
			if payloadDictModes == nil {
				payloadDictModes = make(map[string]typedColumnAdapterDictionaryMode, len(payloadNames))
			}
			payloadDictModes[name] = typedColumnAdapterDictionaryMode{ValuesByCode: true}
		}
	}
	allowSchemaEvolution := view.FullConfig.Enabled && view.FullConfig.RetainedPayload == ColumnRetainedPayloadFull && len(view.FullConfig.Columns) > 1
	var evolutionCfg *ColumnStoreConfig
	if allowSchemaEvolution {
		evolutionCfg = &view.FullConfig
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:                fields,
		SchemaVersion:         uint32(view.FullConfig.SchemaHash),
		DictionaryModes:       dictModes,
		AllowSchemaEvolution:  allowSchemaEvolution,
		SchemaEvolutionConfig: evolutionCfg,
	}
	payloadAdapterOpts := typedColumnAdapterOptions{
		Fields:                fields,
		SchemaVersion:         uint32(view.FullConfig.SchemaHash),
		DictionaryModes:       payloadDictModes,
		AllowSchemaEvolution:  allowSchemaEvolution,
		SchemaEvolutionConfig: evolutionCfg,
	}
	schemaCtx, err := schemaBundle.projectedSchemaContext()
	if err != nil {
		return ColumnarBatchScanStats{PartsTotal: int64(totalParts)}, err
	}

	// Optional min/max-first part ordering and pre-read dynamic Top-K pruning.
	zoneOrderReqCol := opts.OrderByZoneColumn
	zoneOrderDesc := opts.OrderByZoneDesc
	zoneOrderNullsLast := opts.OrderByZoneNullsLast
	if zoneOrderReqCol == "" && opts.TopKBound != nil && opts.TopKBound.Column != "" {
		zoneOrderReqCol = opts.TopKBound.Column
		zoneOrderDesc = opts.TopKBound.Desc
		zoneOrderNullsLast = false
	}
	zoneOrderColName := ""
	zoneOrderIsString := false
	zoneOrderNullable := false
	if zoneOrderReqCol != "" {
		if f, ok := fieldByName[zoneOrderReqCol]; ok && ColumnarZoneOrderSupportsField(f) {
			name := f.Name
			if name == "" {
				name = f.Path
			}
			zoneOrderColName = name
			zoneOrderIsString = columnMetadataAggSupportsStringStats(f)
			zoneOrderNullable = f.Nullable
		}
	}
	topKBoundColName := ""
	if opts.TopKBound != nil && opts.TopKBound.Column != "" {
		if f, ok := fieldByName[opts.TopKBound.Column]; ok {
			name := f.Name
			if name == "" {
				name = f.Path
			}
			topKBoundColName = name
		} else {
			topKBoundColName = opts.TopKBound.Column
		}
	}
	topKNullsLast := zoneOrderColName != "" && topKBoundColName == zoneOrderColName && zoneOrderNullsLast
	canPrePruneTopK := zoneOrderColName != "" &&
		opts.TopKBound != nil &&
		topKBoundColName == zoneOrderColName &&
		opts.TopKBound.IsString == zoneOrderIsString &&
		readIntegrity != ColumnAssetReadIntegrityVerify
	if zoneOrderColName != "" && len(tasks) > 1 {
		headerCacheable := readIntegrity != ColumnAssetReadIntegritySkipChecksums && view.ColumnAssetRootDir != ""
		if err := populateAndOrderProjectedPartTasksByZone(
			ctx,
			view,
			readIntegrity,
			headerCacheable,
			tasks,
			zoneOrderColName,
			zoneOrderIsString,
			zoneOrderNullable,
			zoneOrderDesc,
			zoneOrderNullsLast,
			workers,
			genSummary,
		); err != nil {
			return ColumnarBatchScanStats{PartsTotal: int64(totalParts)}, err
		}
	}

	newWorkerState := func() (*projectedWorkerState, error) {
		rc, err := newColumnPhysicalAssetReadCacheForView(view, readIntegrity)
		if err != nil {
			return nil, err
		}
		rc.returnViews = true
		if columnProjectedScanForceReadAtFallback.Load() {
			rc.forceReadAtFallback = true
		}
		scanCap := len(resolvedNames)
		if hasAnyPreFilter {
			scanCap = len(payloadNames)
		}
		ws := acquireProjectedWorkerState(
			rc,
			scanCap,
			len(resolvedNames),
			len(preNames),
			len(payloadNames),
			opts.ZeroCopyGranules && !hasPreFilter && !opts.IncludeDocIDs,
			hasAnyPreFilter,
			hasPreFilterGranule,
			opts.SkipStringDictMaterialization,
			opts.SkipDictBytesMaterialization,
			opts.PopulateDictRuneLens,
			opts.PopulateDictHashes,
			opts.AcceptDictCodesU32,
		)
		return ws, nil
	}
	releaseWorkerState := func(ws *projectedWorkerState) {
		if ws == nil {
			return
		}
		_ = ws.rc.close()
		releaseProjectedWorkerState(ws)
	}
	processTask := func(workerID int, ws *projectedWorkerState, task projectedScanPartTask) (ok bool) {
		grp := task.group
		if grp != nil {
			defer func() {
				if grp.remainingSubTasks.Add(-1) != 0 || !ok {
					return
				}
				if grp.anyAlwaysTrue.Load() {
					alwaysTrueParts.Add(1)
				}
				if s := grp.skippedFilterCols.Load(); s > 0 {
					skippedFilterOnlyColParts.Add(s)
				}
				if grp.anyScanned.Load() {
					partsScanned.Add(1)
				} else {
					partsPruned.Add(1)
					if grp.anyPreFilterPruned.Load() {
						preFilterPartsPruned.Add(1)
					}
					if !grp.granulesAccounted.Load() {
						if g := grp.partGranules.Load(); g > 0 {
							granulesPruned.Add(g)
						}
					}
				}
			}()
		}
		recordPartPruned := func(g int) {
			if grp != nil {
				grp.partGranules.Store(int64(g))
				grp.partPruned.Store(true)
			} else {
				partsPruned.Add(1)
				granulesPruned.Add(int64(g))
			}
		}
		if cancelFlag.Load() || ctx.Err() != nil {
			if ctx.Err() != nil {
				setErr(ctx.Err())
			}
			return false
		}
		if grp != nil && (grp.partPruned.Load() || grp.partEmptyVis.Load() || grp.fallbackClaimed.Load()) {
			return true
		}
		if canPrePruneTopK && canPruneProjectedPartTaskByTopK(task, opts.TopKBound, zoneOrderNullsLast) {
			partsPruned.Add(1)
			granulesPruned.Add(int64(task.zoneGranules))
			return true
		}

		partKey, partCacheable := columnBlockPartKeyForCleanRoot(cleanRootDir, task.typedRef.Ref)
		cacheable := allowBlockCache && partCacheable
		metaCacheable := allowHeaderMetaCache && partCacheable

		var (
			raw      []byte
			pview    columnPhysicalAssetProjectedView
			usedLazy bool
			lc       *columnPartLayoutChecksums
		)
		if !(opts.IncludeDocIDs && hasSortKey) {
			var lazyErr error
			pview, usedLazy, lazyErr = ws.rc.acquireProjectedMappedView(task.typedRef.Ref)
			if lazyErr != nil {
				setErr(fmt.Errorf("collections: columnar scan read generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, lazyErr))
				return false
			}
		}
		if usedLazy {
			raw = pview.raw
			if pview.sectionScoped {
				var hk columnPartHeaderCacheKey
				var hasHK bool
				var hdrImg typedcolumn.ColumnPartImage
				var hasHdrImg bool
				if metaCacheable {
					hk, hasHK = columnPartHeaderCacheKeyForCleanRoot(cleanRootDir, task.typedRef.Ref)
					if hasHK && columnAssetVerifiedSectionCacheContains(ws.rc.rootDir, task.typedRef.Ref, pview.fileIdentity, columnAssetVerifiedPartMetaSentinelOffset, 0, 0) {
						if cachedLC, ok := globalColumnPartHeaderCache.getLayoutChecksums(hk); ok {
							lc = cachedLC
						}
						if snap, ok := globalColumnPartHeaderCache.get(hk); ok {
							hdrImg = snap.imageHeader
							hdrImg.Bytes = raw
							hasHdrImg = true
						}
					}
				}
				var nonStringTopKPre *ColumnTopKBound
				if opts.TopKBound != nil && !opts.TopKBound.IsString {
					nonStringTopKPre = opts.TopKBound
				}
				tryStatsBeforeDesc := !hasAlwaysEmptyZonePred && (hasNonStringZonePred || nonStringTopKPre != nil)
				metaAlreadyDoneInGroup := false
				if grp != nil && metaCacheable && hasHK && lc == nil {
					prunedOrErr, keepGoing := func() (bool, bool) {
						grp.metaMu.Lock()
						defer grp.metaMu.Unlock()
						if cancelFlag.Load() || ctx.Err() != nil {
							if ctx.Err() != nil {
								setErr(ctx.Err())
							}
							return true, false
						}
						if grp.partPruned.Load() {
							return true, true
						}
						if columnAssetVerifiedSectionCacheContains(ws.rc.rootDir, task.typedRef.Ref, pview.fileIdentity, columnAssetVerifiedPartMetaSentinelOffset, 0, 0) {
							if cachedLC, ok := globalColumnPartHeaderCache.getLayoutChecksums(hk); ok {
								lc = cachedLC
							}
							if snap, ok := globalColumnPartHeaderCache.get(hk); ok {
								hdrImg = snap.imageHeader
								hdrImg.Bytes = raw
								hasHdrImg = true
							}
							if lc != nil {
								return false, true
							}
						}
						var parseErr error
						hdrImg, parseErr = typedcolumn.ParseColumnPartImage(raw)
						if parseErr != nil {
							setErr(fmt.Errorf("collections: columnar scan parse generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, parseErr))
							return true, false
						}
						hasHdrImg = true
						if pview.reader != nil && len(pview.reader.mmap) > 0 && grp.metaAdvised.CompareAndSwap(false, true) {
							adviseColumnPartMetadataBatch(
								pview.reader.mmap,
								task.typedRef.Ref,
								len(raw),
								hdrImg,
								tryStatsBeforeDesc,
								!tryStatsBeforeDesc || genSummary != nil,
								partPrefetchCapBytes,
							)
						}
						var metaErr error
						lc, metaErr = verifyColumnPartMetadataSections(&ws.rc, task.typedRef.Ref, pview, hdrImg, !tryStatsBeforeDesc, metaCacheable)
						if metaErr != nil {
							setErr(fmt.Errorf("collections: columnar scan verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, metaErr))
							return true, false
						}
						globalColumnPartHeaderCache.putHeader(hk, hdrImg)
						if tryStatsBeforeDesc && lc != nil {
							if lc.HasColumnStats {
								if err := verifyColumnPartColumnStatsSection(&ws.rc, task.typedRef.Ref, pview, hdrImg, lc); err != nil {
									setErr(fmt.Errorf("collections: columnar scan stats verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
									return true, false
								}
								lc = globalColumnPartHeaderCache.putLayoutChecksums(hk, lc)
								columnAssetVerifiedSectionCacheStore(ws.rc.rootDir, task.typedRef.Ref, pview.fileIdentity, columnAssetVerifiedPartMetaSentinelOffset, 0, 0)
								statsVerif := columnPartStatsVerification{
									verified:     true,
									fileIdentity: pview.fileIdentity,
									statsOffset:  lc.ColumnStats.Offset,
									statsLength:  lc.ColumnStats.Length,
									statsCRC32:   lc.ColumnStats.Checksum,
								}
								partStats, hasPartStats, statsErr := lookupOrParseColumnPartStatsCached(cleanRootDir, task.typedRef.Ref, hdrImg, raw, metaCacheable, statsVerif)
								if statsErr != nil {
									setErr(fmt.Errorf("collections: columnar scan stats decode generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, statsErr))
									return true, false
								}
								if hasPartStats {
									enableBlockPrune := visState == nil && !opts.IncludeDocIDs
									enableTopKBlockPrune := enableBlockPrune && opts.EnableTopKGranulePruning && nonStringTopKPre != nil && nonStringTopKPre.hasActiveBound()
									if !columnPartStatsMatchesNonStringZone(partStats, hdrImg.Rows, fieldByName, nonStringZonePreds, nonStringTopKPre, topKNullsLast, enableBlockPrune, enableTopKBlockPrune) {
										recordPartPruned(columnPartImageGranuleCount(hdrImg))
										return true, true
									}
								}
							}
							if err := verifyColumnPartSectionChecksum(&ws.rc, task.typedRef.Ref, pview, "descriptor", lc.Descriptor); err != nil {
								setErr(fmt.Errorf("collections: columnar scan verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
								return true, false
							}
							lc = globalColumnPartHeaderCache.putLayoutChecksums(hk, lc)
							columnAssetVerifiedSectionCacheStore(ws.rc.rootDir, task.typedRef.Ref, pview.fileIdentity, columnAssetVerifiedPartMetaSentinelOffset, 0, 0)
						} else if lc != nil {
							if err := verifyColumnPartSectionChecksum(&ws.rc, task.typedRef.Ref, pview, "descriptor", lc.Descriptor); err != nil {
								setErr(fmt.Errorf("collections: columnar scan verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
								return true, false
							}
						}
						metaAlreadyDoneInGroup = true
						return false, true
					}()
					if prunedOrErr {
						return keepGoing
					}
				}
				if lc == nil {
					var parseErr error
					hdrImg, parseErr = typedcolumn.ParseColumnPartImage(raw)
					if parseErr != nil {
						setErr(fmt.Errorf("collections: columnar scan parse generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, parseErr))
						return false
					}
					hasHdrImg = true
					if pview.reader != nil && len(pview.reader.mmap) > 0 {
						adviseColumnPartMetadataBatch(
							pview.reader.mmap,
							task.typedRef.Ref,
							len(raw),
							hdrImg,
							tryStatsBeforeDesc,
							!tryStatsBeforeDesc || genSummary != nil,
							partPrefetchCapBytes,
						)
					}
					var metaErr error
					lc, metaErr = verifyColumnPartMetadataSections(&ws.rc, task.typedRef.Ref, pview, hdrImg, !tryStatsBeforeDesc, metaCacheable)
					if metaErr != nil {
						setErr(fmt.Errorf("collections: columnar scan verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, metaErr))
						return false
					}
					if hasHK {
						globalColumnPartHeaderCache.putHeader(hk, hdrImg)
					}
				}
				if !metaAlreadyDoneInGroup && tryStatsBeforeDesc && lc != nil {
					if lc.HasColumnStats {
						if !hasHdrImg {
							var parseErr error
							hdrImg, parseErr = typedcolumn.ParseColumnPartImage(raw)
							if parseErr != nil {
								setErr(fmt.Errorf("collections: columnar scan parse generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, parseErr))
								return false
							}
							hasHdrImg = true
							if hasHK {
								globalColumnPartHeaderCache.putHeader(hk, hdrImg)
							}
						}
						if err := verifyColumnPartColumnStatsSection(&ws.rc, task.typedRef.Ref, pview, hdrImg, lc); err != nil {
							setErr(fmt.Errorf("collections: columnar scan stats verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
							return false
						}
						if hasHK {
							lc = globalColumnPartHeaderCache.putLayoutChecksums(hk, lc)
						}
						columnAssetVerifiedSectionCacheStore(ws.rc.rootDir, task.typedRef.Ref, pview.fileIdentity, columnAssetVerifiedPartMetaSentinelOffset, 0, 0)
						statsVerif := columnPartStatsVerification{
							verified:     true,
							fileIdentity: pview.fileIdentity,
							statsOffset:  lc.ColumnStats.Offset,
							statsLength:  lc.ColumnStats.Length,
							statsCRC32:   lc.ColumnStats.Checksum,
						}
						partStats, hasPartStats, statsErr := lookupOrParseColumnPartStatsCached(cleanRootDir, task.typedRef.Ref, hdrImg, raw, metaCacheable, statsVerif)
						if statsErr != nil {
							setErr(fmt.Errorf("collections: columnar scan stats decode generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, statsErr))
							return false
						}
						if hasPartStats {
							enableBlockPrune := visState == nil && !opts.IncludeDocIDs
							enableTopKBlockPrune := enableBlockPrune && opts.EnableTopKGranulePruning && nonStringTopKPre != nil && nonStringTopKPre.hasActiveBound()
							if !columnPartStatsMatchesNonStringZone(partStats, hdrImg.Rows, fieldByName, nonStringZonePreds, nonStringTopKPre, topKNullsLast, enableBlockPrune, enableTopKBlockPrune) {
								recordPartPruned(columnPartImageGranuleCount(hdrImg))
								return true
							}
						}
					}
					if err := verifyColumnPartSectionChecksum(&ws.rc, task.typedRef.Ref, pview, "descriptor", lc.Descriptor); err != nil {
						setErr(fmt.Errorf("collections: columnar scan verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
						return false
					}
					if hasHK {
						lc = globalColumnPartHeaderCache.putLayoutChecksums(hk, lc)
					}
					columnAssetVerifiedSectionCacheStore(ws.rc.rootDir, task.typedRef.Ref, pview.fileIdentity, columnAssetVerifiedPartMetaSentinelOffset, 0, 0)
				} else if !metaAlreadyDoneInGroup && lc != nil {
					if err := verifyColumnPartSectionChecksum(&ws.rc, task.typedRef.Ref, pview, "descriptor", lc.Descriptor); err != nil {
						setErr(fmt.Errorf("collections: columnar scan verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
						return false
					}
				}
			}
		} else {
			var err error
			raw, err = ws.rc.read(task.typedRef.Ref, ws.rawScratch)
			if err != nil {
				setErr(fmt.Errorf("collections: columnar scan read generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
				return false
			}
			ws.rawScratch = raw
		}

		parsed, err := typedColumnAdapterParseProjectedPartMetadataCachedWithSchema(
			adapterOpts,
			schemaCtx,
			view.ColumnAssetRootDir,
			task.typedRef.Ref,
			raw,
			opts.IncludeDocIDs && hasSortKey,
			metaCacheable,
			&ws.reusePart,
		)
		if err != nil {
			setErr(fmt.Errorf("collections: columnar scan parse generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
			return false
		}
		part, rowCount, granuleCount := parsed.part, parsed.rowCount, parsed.granuleCount
		partIsPreEvolution := part.isPreEvolution()
		if len(requestedDictReqs) > 0 {
			for colName, req := range requestedDictReqs {
				if partIsPreEvolution && !part.hasPhysicalColumn(colName) {
					continue
				}
				if idx, ok := part.colIndex[colName]; ok && idx >= 0 && idx < len(part.Columns) {
					part.columnMutPtrByIndex(idx).dictReq = req
				}
			}
		}

		if hasAlwaysEmptyZonePred {
			recordPartPruned(granuleCount)
			return true
		}

		// Evaluate header/ColumnStats non-string zone predicates and dynamic
		// non-string Top-K bounds BEFORE decoding any dictionary section payload.
		var (
			partAlwaysTrueMask uint64
			allNonStrTrue      = hasNonStringZonePred
		)
		ws.partAlwaysTrueSlice = ws.partAlwaysTrueSlice[:0]
		var nonStringTopK *ColumnTopKBound
		if opts.TopKBound != nil && !opts.TopKBound.IsString {
			nonStringTopK = opts.TopKBound
		}
		if (hasNonStringZonePred || nonStringTopK != nil) &&
			!typedColumnAdapterPartMatchesZone(part, nonStringZonePreds, nonStringTopK, topKNullsLast) {
			recordPartPruned(granuleCount)
			return true
		}
		if hasNonStringZonePred {
			for ni, zp := range nonStringZonePreds {
				if typedColumnAdapterPartIntZoneAlwaysTrue(part, zp) {
					zoneMaskSetIndex(&partAlwaysTrueMask, &ws.partAlwaysTrueSlice, len(opts.ZonePredicates), nonStringZoneIndices[ni])
				} else {
					allNonStrTrue = false
				}
			}
		}

		// Consult cached string min/max zone metadata (globalColumnMetaStringMinMaxCache
		// and projectedPartNullableZoneCache) BEFORE dictionary decode so already-disproven
		// parts prune early and already-satisfied filter-only string columns skip dict decode.
		var (
			strZoneCacheHitStack [64]bool
			strZoneCacheHit      []bool
			allStrTrue           = hasStringZonePred
		)
		if hasStringZonePred {
			if len(stringZonePreds) <= len(strZoneCacheHitStack) {
				strZoneCacheHit = strZoneCacheHitStack[:len(stringZonePreds)]
			} else {
				strZoneCacheHit = make([]bool, len(stringZonePreds))
			}
			var headerCacheKey columnPartHeaderCacheKey
			hasHeaderCacheKey := false
			if metaCacheable {
				headerCacheKey, hasHeaderCacheKey = columnPartHeaderCacheKeyForCleanRoot(cleanRootDir, task.typedRef.Ref)
			}
			for si, zp := range stringZonePreds {
				if zp.Op == ColumnZoneOpContainsAny || (!metaCacheable && genSummary == nil) {
					allStrTrue = false
					continue
				}
				colName := stringZoneColNames[si]
				if partIsPreEvolution && !part.hasPhysicalColumn(colName) {
					allStrTrue = false
					continue
				}
				nullable := stringZoneNullable[si]
				var (
					hit      bool
					allNull  bool
					hasNull  bool
					hasRange bool
					minStr   string
					maxStr   string
				)
				if genSummary != nil && !zp.CaseInsensitive && zp.Op != ColumnZoneOpLike {
					if partSum, ok := genSummary.partByRef(task.typedRef.Ref); ok {
						if st, okSt := genSummary.strColumn(partSum, colName); okSt {
							hit = true
							allNull = st.AllNull
							hasNull = st.HasNull
							hasRange = st.HasMinMax
							minStr = st.Min
							maxStr = st.Max
						}
					}
				}
				if !hit && metaCacheable {
					if nullable {
						if hasHeaderCacheKey {
							if s, ok := lookupProjectedPartNullableZoneSummary(projectedPartNullableZoneCacheKey{partKey: headerCacheKey, colName: colName}); ok && s.isString {
								hit = true
								allNull = s.allNull
								hasNull = s.hasNull
								hasRange = s.hasRange
								minStr = s.minStr
								maxStr = s.maxStr
							}
						}
					} else if sk, ok := columnMetaStringMinMaxCacheKeyForCleanRoot(cleanRootDir, task.typedRef.Ref, colName); ok {
						if cv, ok := globalColumnMetaStringMinMaxCache.get(sk); ok && cv.found {
							hit = true
							allNull = cv.rows == 0 || !cv.hasValue
							hasNull = false
							hasRange = cv.rows > 0 && cv.hasValue
							minStr = cv.minStr
							maxStr = cv.maxStr
						}
					}
				}
				if !hit {
					allStrTrue = false
					continue
				}
				strZoneCacheHit[si] = true
				if !evalStringZoneMatchesMinMax(zp, nullable, allNull, hasNull, hasRange, minStr, maxStr) {
					recordPartPruned(granuleCount)
					return true
				}
				if !allNull && !hasNull && hasRange && evalStringZoneAlwaysTrue(zp, minStr, maxStr, nil) {
					zoneMaskSetIndex(&partAlwaysTrueMask, &ws.partAlwaysTrueSlice, len(opts.ZonePredicates), stringZoneIndices[si])
				} else {
					allStrTrue = false
				}
			}
		}

		var keepBlock []bool
		preDictBlockPruned := false
		var activeTopKForBlocks *ColumnTopKBound
		if opts.EnableTopKGranulePruning && opts.TopKBound != nil && opts.TopKBound.hasActiveBound() {
			activeTopKForBlocks = opts.TopKBound
		}
		// When dictionary decode is needed, run non-string granule-level pruning
		// first so parts whose granules fail non-string predicates (e.g.
		// CounterID = 62) skip dictionary decoding entirely.
		if (len(dictModes) > 0 || len(dictLightReqs) > 0) && visState == nil && !opts.IncludeDocIDs {
			var preDictTopK *ColumnTopKBound
			if activeTopKForBlocks != nil && !activeTopKForBlocks.IsString {
				preDictTopK = activeTopKForBlocks
			}
			if (hasNonStringZonePred && !allNonStrTrue) || preDictTopK != nil {
				mask, keptBlocks, _, active := typedColumnAdapterComputeBlockMaskWithTopKInto(part, nonStringZonePreds, preDictTopK, topKNullsLast, nil, ws.zoneKeepBlock)
				preDictBlockPruned = true
				if active {
					ws.zoneKeepBlock = mask
					if keptBlocks == 0 {
						recordPartPruned(granuleCount)
						return true
					}
					keepBlock = mask
				}
			} else if allNonStrTrue {
				preDictBlockPruned = true
			}
		}

		var (
			visChecked      bool
			visCount        = int64(rowCount)
			partVisIdxSaved = -1
			partVisBuf      []bool
		)
		checkPartVisibility := func() bool {
			if visChecked {
				return visCount > 0
			}
			visChecked = true
			if visState == nil || visState.resolver == nil {
				return true
			}
			partVisIdx, ok := visState.resolver.byGeneration[task.physical.Ref.Generation]
			if !ok {
				// Entire part was overwritten/deleted.
				visCount = 0
				if grp != nil {
					if grp.zeroVisReported.CompareAndSwap(false, true) {
						rowsScanned.Add(int64(rowCount))
						grp.anyScanned.Store(true)
						grp.granulesAccounted.Store(true)
					}
					grp.partEmptyVis.Store(true)
				} else {
					rowsScanned.Add(int64(rowCount))
					partsScanned.Add(1)
				}
				return false
			}
			partVisIdxSaved = partVisIdx
			partVis := &visState.resolver.parts[partVisIdx]
			if cap(ws.visibleBuf) < rowCount {
				ws.visibleBuf = make([]bool, rowCount)
			} else {
				ws.visibleBuf = ws.visibleBuf[:rowCount]
			}
			partVisBuf = ws.visibleBuf
			visCount = 0
			for r := 0; r < rowCount; r++ {
				v := partVis.rowVisible(r)
				partVisBuf[r] = v
				if v {
					visCount++
				}
			}
			if visCount == 0 {
				if grp != nil {
					if grp.zeroVisReported.CompareAndSwap(false, true) {
						rowsScanned.Add(int64(rowCount))
						grp.anyScanned.Store(true)
						grp.granulesAccounted.Store(true)
					}
					grp.partEmptyVis.Store(true)
				} else {
					rowsScanned.Add(int64(rowCount))
					partsScanned.Add(1)
				}
				return false
			}
			return true
		}

		var upfrontDataAdvised bool
		var deferredEarlyDictModes map[string]typedColumnAdapterDictionaryMode
		verifyAndDecodeDictModes := func(modes map[string]typedColumnAdapterDictionaryMode, phaseLabel string) bool {
			if len(modes) == 0 {
				return true
			}
			if usedLazy && pview.sectionScoped && lc != nil {
				if err := verifyColumnPartDictionaryModesIfCompact(&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc, modes); err != nil {
					setErr(fmt.Errorf("collections: columnar scan %s verify generation=%d part_id=%d: %w", phaseLabel, task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
					return false
				}
			}
			subOpts := adapterOpts
			subOpts.DictionaryModes = modes
			if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, subOpts, blockCache, partKey, cacheable); err != nil {
				setErr(fmt.Errorf("collections: columnar scan %s generation=%d part_id=%d: %w", phaseLabel, task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
				return false
			}
			return true
		}
		if len(dictModes) > 0 {
			activeDictModes := dictModes
			skipAnyDict := false
			if hasSkippableDictCol && (partAlwaysTrueMask != 0 || len(ws.partAlwaysTrueSlice) > 0) {
				for colName := range dictModes {
					if !dictColRequiredByNonFilterOnly[colName] &&
						zoneMaskHasAllIndices(partAlwaysTrueMask, ws.partAlwaysTrueSlice, zonePredsByCol[colName]) {
						skipAnyDict = true
						break
					}
				}
			}
			if partIsPreEvolution {
				for colName := range dictModes {
					if !part.hasPhysicalColumn(colName) {
						skipAnyDict = true
						break
					}
				}
			}
			if skipAnyDict {
				if ws.partDictModes == nil {
					ws.partDictModes = make(map[string]typedColumnAdapterDictionaryMode, len(dictModes))
				} else {
					clear(ws.partDictModes)
				}
				for colName, mode := range dictModes {
					if partIsPreEvolution && !part.hasPhysicalColumn(colName) {
						continue
					}
					if hasSkippableDictCol && (partAlwaysTrueMask != 0 || len(ws.partAlwaysTrueSlice) > 0) &&
						!dictColRequiredByNonFilterOnly[colName] &&
						zoneMaskHasAllIndices(partAlwaysTrueMask, ws.partAlwaysTrueSlice, zonePredsByCol[colName]) {
						continue
					}
					ws.partDictModes[colName] = mode
				}
				activeDictModes = ws.partDictModes
			}
			canDeferEarlyDicts := len(activeDictModes) > 0 &&
				(hasStringZonePred || hasStringTopKBound || opts.PartDictFilter != nil || visState != nil || len(stringListBindings) > 0 || activeTopKForBlocks != nil)
			if canDeferEarlyDicts {
				var earlyDictModes map[string]typedColumnAdapterDictionaryMode
				for colName, mode := range activeDictModes {
					needEarly := hasStringTopKBound && colName == topKBoundColName
					if !needEarly {
						for _, szCol := range stringZoneColNames {
							if szCol == colName {
								needEarly = true
								break
							}
						}
					}
					if !needEarly {
						for _, sb := range stringListBindings {
							if sb.colName == colName {
								needEarly = true
								break
							}
						}
					}
					if needEarly {
						if earlyDictModes == nil {
							earlyDictModes = make(map[string]typedColumnAdapterDictionaryMode, len(activeDictModes))
						}
						earlyDictModes[colName] = mode
					} else {
						if deferredEarlyDictModes == nil {
							deferredEarlyDictModes = make(map[string]typedColumnAdapterDictionaryMode, len(activeDictModes))
						}
						deferredEarlyDictModes[colName] = mode
					}
				}
				if len(deferredEarlyDictModes) == 0 {
					if !verifyAndDecodeDictModes(activeDictModes, "dictionaries") {
						return false
					}
				} else if len(earlyDictModes) > 0 {
					if !verifyAndDecodeDictModes(earlyDictModes, "dictionaries") {
						return false
					}
				}
			} else if len(activeDictModes) > 0 {
				if usedLazy && pview.sectionScoped && lc != nil && pview.reader != nil && len(pview.reader.mmap) > 0 {
					// Wave B: overlap dictionary index header + requested dicts
					// + DLEN + surviving phase-1/projected column sections in
					// ONE coalesced MADV_WILLNEED batch before blocking on dict 0.
					var earlySkipStack [32]bool
					if hasAnyPreFilter {
						if grp == nil || grp.preDataAdvised.CompareAndSwap(false, true) {
							var earlySkipPre []bool
							if hasFilterOnlyCols && (partAlwaysTrueMask != 0 || len(ws.partAlwaysTrueSlice) > 0) {
								earlySkipPre = earlySkipStack[:0]
								for _, zIdxs := range preFilterOnlyZonePreds {
									earlySkipPre = append(earlySkipPre, len(zIdxs) > 0 && zoneMaskHasAllIndices(partAlwaysTrueMask, ws.partAlwaysTrueSlice, zIdxs))
								}
							}
							adviseColumnPartUpfrontDataBatch(
								&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc,
								activeDictModes, len(dictLightReqs) > 0,
								preNames, earlySkipPre, keepBlock, partPrefetchCapBytes,
							)
							upfrontDataAdvised = true
						}
					} else if grp == nil || grp.dataAdvised.CompareAndSwap(false, true) {
						var earlySkipRes []bool
						if hasFilterOnlyCols && (partAlwaysTrueMask != 0 || len(ws.partAlwaysTrueSlice) > 0) {
							earlySkipRes = earlySkipStack[:0]
							for _, zIdxs := range resolvedFilterOnlyZonePreds {
								earlySkipRes = append(earlySkipRes, len(zIdxs) > 0 && zoneMaskHasAllIndices(partAlwaysTrueMask, ws.partAlwaysTrueSlice, zIdxs))
							}
						}
						adviseColumnPartUpfrontDataBatch(
							&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc,
							activeDictModes, len(dictLightReqs) > 0,
							resolvedNames, earlySkipRes, keepBlock, partPrefetchCapBytes,
						)
						upfrontDataAdvised = true
					}
				}
				if !verifyAndDecodeDictModes(activeDictModes, "dictionaries") {
					return false
				}
			}
			var stringTopK *ColumnTopKBound
			if hasStringTopKBound {
				stringTopK = opts.TopKBound
			}
			if (hasStringZonePred && !allStrTrue) || stringTopK != nil {
				if !typedColumnAdapterPartMatchesZone(part, stringZonePreds, stringTopK, topKNullsLast) {
					recordPartPruned(granuleCount)
					return true
				}
			}
			if opts.PartDictFilter != nil {
				if !checkPartVisibility() {
					return true
				}
				if grp != nil && grp.partPruned.Load() {
					return true
				}
				var ensureEarlyDict func(colName string) error
				if len(deferredEarlyDictModes) > 0 || len(dictLightReqs) > 0 {
					partCopy := part
					defModes := deferredEarlyDictModes
					lazyCopy := usedLazy
					pvCopy := pview
					lcCopy := lc
					tRefCopy := task.typedRef.Ref
					parsedCopy := parsed
					partKeyCopy := partKey
					cacheableCopy := cacheable
					wsCopy := ws
					ensureEarlyDict = func(colName string) error {
						dictKey, mode, ok := resolveDictModeKeyForPart(partCopy, defModes, colName)
						fromDeferred := ok
						if !ok && len(dictLightReqs) > 0 {
							if col := partCopy.columnPtrByName(colName); col != nil &&
								col.Field.ValueType == ColumnStoreValueString &&
								col.Field.Dictionary &&
								col.cachedProjectedDict.count() == 0 &&
								len(col.DictionaryValuesByCode) == 0 &&
								len(col.Dictionary) == 0 {
								dictKey = col.Definition.Name
								mode = typedColumnAdapterDictionaryMode{ValuesByCode: true}
								ok = true
							}
						}
						if !ok {
							return nil
						}
						singleMode := map[string]typedColumnAdapterDictionaryMode{dictKey: mode}
						if lazyCopy && pvCopy.sectionScoped && lcCopy != nil {
							if err := verifyColumnPartDictionaryModesIfCompact(&wsCopy.rc, tRefCopy, pvCopy, parsedCopy.image, partCopy, lcCopy, singleMode); err != nil {
								return fmt.Errorf("collections: columnar scan dictionaries verify generation=%d part_id=%d: %w", tRefCopy.Generation, tRefCopy.PartID, err)
							}
						}
						subOpts := adapterOpts
						subOpts.DictionaryModes = singleMode
						if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsedCopy, subOpts, blockCache, partKeyCopy, cacheableCopy); err != nil {
							return fmt.Errorf("collections: columnar scan dictionaries generation=%d part_id=%d: %w", tRefCopy.Generation, tRefCopy.PartID, err)
						}
						if fromDeferred {
							delete(defModes, dictKey)
						}
						return nil
					}
				}
				keepPart, pdfErr := runPartDictFilterLazy(opts.PartDictFilter, workerID, task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, task.partIdx, part, ensureEarlyDict)
				if pdfErr != nil {
					setErr(pdfErr)
					return false
				}
				if !keepPart {
					recordPartPruned(granuleCount)
					return true
				}
			}
			if hasStringZonePred && !allStrTrue {
				allStrTrue = true
				var headerCacheKey columnPartHeaderCacheKey
				hasHeaderCacheKey := false
				if metaCacheable {
					headerCacheKey, hasHeaderCacheKey = columnPartHeaderCacheKeyForCleanRoot(cleanRootDir, task.typedRef.Ref)
				}
				for si, zp := range stringZonePreds {
					zi := stringZoneIndices[si]
					if zoneMaskHasIndex(partAlwaysTrueMask, ws.partAlwaysTrueSlice, zi) {
						continue
					}
					if typedColumnAdapterPartStringZoneAlwaysTrue(part, zp) {
						zoneMaskSetIndex(&partAlwaysTrueMask, &ws.partAlwaysTrueSlice, len(opts.ZonePredicates), zi)
					} else {
						allStrTrue = false
					}
					// Opportunistically populate string min/max caches on cold miss so
					// subsequent queries can skip dictionary decode for filter-only columns.
					if metaCacheable && !strZoneCacheHit[si] {
						strZoneCacheHit[si] = true
						colName := stringZoneColNames[si]
						if col, ok := part.columnByName(colName); ok && columnMetadataAggSupportsStringStats(col.Field) && typedColumnAdapterHasDecodedStringDict(&col) {
							minStr, maxStr, okMM := typedColumnAdapterStringDictMinMax(col)
							if okMM && len(minStr)+len(maxStr) <= columnMetaStringCacheMaxValBytes {
								if stringZoneNullable[si] {
									if hasHeaderCacheKey {
										if allNull, hasNull, nullOK := typedColumnAdapterPartStringNullSummary(part, col); nullOK {
											storeProjectedPartNullableZoneSummary(projectedPartNullableZoneCacheKey{partKey: headerCacheKey, colName: colName}, projectedPartZoneSummary{
												isString: true,
												hasRange: !allNull,
												allNull:  allNull,
												hasNull:  hasNull,
												minStr:   minStr,
												maxStr:   maxStr,
												granules: granuleCount,
											})
										}
									}
								} else if sk, okK := columnMetaStringMinMaxCacheKeyForCleanRoot(cleanRootDir, task.typedRef.Ref, colName); okK {
									globalColumnMetaStringMinMaxCache.put(sk, columnMetaStringMinMaxCacheVal{
										rows:     rowCount,
										granules: granuleCount,
										found:    true,
										hasValue: rowCount > 0,
										minStr:   minStr,
										maxStr:   maxStr,
									})
								}
							}
						}
					}
				}
			}
		}

		if opts.PartDictFilter != nil && len(dictModes) == 0 && len(dictLightReqs) > 0 {
			if !checkPartVisibility() {
				return true
			}
			if grp != nil && grp.partPruned.Load() {
				return true
			}
			partCopy := part
			lazyCopy := usedLazy
			pvCopy := pview
			lcCopy := lc
			tRefCopy := task.typedRef.Ref
			parsedCopy := parsed
			partKeyCopy := partKey
			cacheableCopy := cacheable
			wsCopy := ws
			ensureEarlyLightDict := func(colName string) error {
				col := partCopy.columnPtrByName(colName)
				if col == nil || col.Field.ValueType != ColumnStoreValueString || !col.Field.Dictionary {
					return nil
				}
				if col.cachedProjectedDict.count() > 0 || len(col.DictionaryValuesByCode) > 0 || len(col.Dictionary) > 0 {
					return nil
				}
				singleMode := map[string]typedColumnAdapterDictionaryMode{col.Definition.Name: {ValuesByCode: true}}
				if lazyCopy && pvCopy.sectionScoped && lcCopy != nil {
					if err := verifyColumnPartDictionaryModesIfCompact(&wsCopy.rc, tRefCopy, pvCopy, parsedCopy.image, partCopy, lcCopy, singleMode); err != nil {
						return fmt.Errorf("collections: columnar scan dictionaries verify generation=%d part_id=%d: %w", tRefCopy.Generation, tRefCopy.PartID, err)
					}
				}
				subOpts := adapterOpts
				subOpts.DictionaryModes = singleMode
				if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsedCopy, subOpts, blockCache, partKeyCopy, cacheableCopy); err != nil {
					return fmt.Errorf("collections: columnar scan dictionaries generation=%d part_id=%d: %w", tRefCopy.Generation, tRefCopy.PartID, err)
				}
				return nil
			}
			keepPart, pdfErr := runPartDictFilterLazy(opts.PartDictFilter, workerID, task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, task.partIdx, part, ensureEarlyLightDict)
			if pdfErr != nil {
				setErr(pdfErr)
				return false
			}
			if !keepPart {
				recordPartPruned(granuleCount)
				return true
			}
		}

		ws.batch.Rows = rowCount
		ws.batch.PartIdx = task.partIdx
		ws.batch.Granules = granuleCount
		ws.batch.Generation = task.typedRef.Ref.Generation
		ws.batch.PartID = task.typedRef.Ref.PartID
		ws.batch.Visible = nil
		ws.batch.DocIDs = nil
		ws.batch.GranuleRowOffsets = nil
		ws.batch.GranulePhysicalFirstRows = nil
		ws.batch.AlwaysTrueZoneMask = partAlwaysTrueMask
		if len(ws.partAlwaysTrueSlice) > 0 {
			ws.batch.AlwaysTrueZonePreds = ws.partAlwaysTrueSlice
		} else {
			ws.batch.AlwaysTrueZonePreds = nil
		}
		if partAlwaysTrueMask != 0 || len(ws.partAlwaysTrueSlice) > 0 {
			ws.batch.ZonePredicates = opts.ZonePredicates
			if grp != nil {
				grp.anyAlwaysTrue.Store(true)
			} else {
				alwaysTrueParts.Add(1)
			}
		} else {
			ws.batch.ZonePredicates = nil
		}

		// Compute per-part filter-only column skip masks when any zone predicate
		// is already guaranteed always-true across the entire part.
		var (
			skipResolved []bool
			skipPre      []bool
			skipPayload  []bool
			skipUnion    []bool
		)
		if hasFilterOnlyCols && (partAlwaysTrueMask != 0 || len(ws.partAlwaysTrueSlice) > 0) {
			anyResSkip := false
			var localSkippedFilterCols int64
			if cap(ws.skipResolved) < len(resolvedNames) {
				ws.skipResolved = make([]bool, len(resolvedNames))
			} else {
				ws.skipResolved = ws.skipResolved[:len(resolvedNames)]
				clear(ws.skipResolved)
			}
			for i, zIdxs := range resolvedFilterOnlyZonePreds {
				if len(zIdxs) > 0 && zoneMaskHasAllIndices(partAlwaysTrueMask, ws.partAlwaysTrueSlice, zIdxs) {
					ws.skipResolved[i] = true
					anyResSkip = true
					localSkippedFilterCols++
				}
			}
			if localSkippedFilterCols > 0 {
				if grp != nil {
					grp.skippedFilterCols.Store(localSkippedFilterCols)
				} else {
					skippedFilterOnlyColParts.Add(localSkippedFilterCols)
				}
			}
			if anyResSkip {
				skipResolved = ws.skipResolved
			}
			if hasAnyPreFilter {
				anyPreSkip := false
				if cap(ws.skipPre) < len(preNames) {
					ws.skipPre = make([]bool, len(preNames))
				} else {
					ws.skipPre = ws.skipPre[:len(preNames)]
					clear(ws.skipPre)
				}
				for i, zIdxs := range preFilterOnlyZonePreds {
					if len(zIdxs) > 0 && zoneMaskHasAllIndices(partAlwaysTrueMask, ws.partAlwaysTrueSlice, zIdxs) {
						ws.skipPre[i] = true
						anyPreSkip = true
					}
				}
				if anyPreSkip {
					skipPre = ws.skipPre
				}
				anyPayloadSkip := false
				if cap(ws.skipPayload) < len(payloadNames) {
					ws.skipPayload = make([]bool, len(payloadNames))
				} else {
					ws.skipPayload = ws.skipPayload[:len(payloadNames)]
					clear(ws.skipPayload)
				}
				for i, zIdxs := range payloadFilterOnlyZonePreds {
					if len(zIdxs) > 0 && zoneMaskHasAllIndices(partAlwaysTrueMask, ws.partAlwaysTrueSlice, zIdxs) {
						ws.skipPayload[i] = true
						anyPayloadSkip = true
					}
				}
				if anyPayloadSkip {
					skipPayload = ws.skipPayload
				}
				anyUnionSkip := false
				if cap(ws.skipUnion) < len(unionNames) {
					ws.skipUnion = make([]bool, len(unionNames))
				} else {
					ws.skipUnion = ws.skipUnion[:len(unionNames)]
					clear(ws.skipUnion)
				}
				for i, zIdxs := range unionFilterOnlyZonePreds {
					if len(zIdxs) > 0 && zoneMaskHasAllIndices(partAlwaysTrueMask, ws.partAlwaysTrueSlice, zIdxs) {
						ws.skipUnion[i] = true
						anyUnionSkip = true
					}
				}
				if anyUnionSkip {
					skipUnion = ws.skipUnion
				}
			}
		}

		if !checkPartVisibility() {
			return true
		}
		if partVisBuf != nil {
			ws.batch.Visible = partVisBuf
		}
		if opts.IncludeDocIDs && partVisIdxSaved >= 0 && visState != nil && visState.resolver != nil {
			ws.batch.DocIDs = visState.resolver.parts[partVisIdxSaved].DocumentIDs
		}

		var (
			partMissingAnyPre      bool
			partMissingAnyPayload  bool
			partMissingAnyResolved bool
			docIDsLoaded           bool
			partDocFallbackCounted bool
		)

		if len(stringListBindings) > 0 && rowCount > 0 {
			if ws.batch.Visible == nil {
				if cap(ws.visibleBuf) < rowCount {
					ws.visibleBuf = make([]bool, rowCount)
				} else {
					ws.visibleBuf = ws.visibleBuf[:rowCount]
				}
				for r := 0; r < rowCount; r++ {
					ws.visibleBuf[r] = true
				}
				ws.batch.Visible = ws.visibleBuf
			}
			var missingStringListPreds []RLSPredicate
			for _, sb := range stringListBindings {
				if !part.hasPhysicalColumn(sb.colName) {
					missingStringListPreds = append(missingStringListPreds, sb.pred)
					continue
				}
				col, ok := part.columnByName(sb.colName)
				if !ok {
					setErr(fmt.Errorf("%w: string_list column %q missing from part", ErrColumnQueryPlanUnsupported, sb.colName))
					return false
				}
				if col.Definition.Cardinality > 0 && usedLazy && pview.sectionScoped && lc != nil {
					if err := verifyColumnPartProjectedColumnSections(&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc, []string{sb.colName}, nil); err != nil {
						setErr(fmt.Errorf("collections: columnar scan string_list verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
						return false
					}
				}
				kept, bitsetOut, err := typedColumnAdapterMaskStringListPart(parsed.image, col, rowCount, sb.pred.StrVals, sb.pred.CaseInsensitive, ws.stringListBitset, ws.batch.Visible)
				ws.stringListBitset = bitsetOut
				if err != nil {
					setErr(fmt.Errorf("collections: columnar scan string_list mask generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
					return false
				}
				visCount = int64(kept)
				if kept == 0 {
					rowsScanned.Add(int64(rowCount))
					partsScanned.Add(1)
					return true
				}
			}
			if len(missingStringListPreds) > 0 {
				kept, fetched, err := c.applyMissingStringListRLSPredicatesForPart(
					view,
					task,
					&parsed,
					part,
					hasSortKey,
					usedLazy,
					pview,
					rowCount,
					ws,
					missingStringListPreds,
					ws.batch.Visible,
					&docIDsLoaded,
				)
				if err != nil {
					setErr(err)
					return false
				}
				if !partDocFallbackCounted {
					docFallbackParts.Add(1)
					partDocFallbackCounted = true
				}
				docFallbackRows.Add(fetched)
				visCount = int64(kept)
				if kept == 0 {
					rowsScanned.Add(int64(rowCount))
					partsScanned.Add(1)
					return true
				}
			}
			// Keep batch rows 1:1 with physical part rows when string_list masking
			// has populated ws.batch.Visible (ZeroCopyGranules still skips 0-visible granules).
			keepBlock = nil
		}

		if opts.EnableTopKGranulePruning && opts.TopKBound != nil && opts.TopKBound.hasActiveBound() {
			activeTopKForBlocks = opts.TopKBound
		}
		allZonePredsTrue := (!hasNonStringZonePred || allNonStrTrue) && (!hasStringZonePred || allStrTrue)
		if visState == nil && len(stringListBindings) == 0 && !opts.IncludeDocIDs {
			if preDictBlockPruned {
				if (hasStringZonePred && !allStrTrue) || activeTopKForBlocks != nil {
					mask, keptBlocks, _, active := typedColumnAdapterComputeBlockMaskWithTopKInto(part, stringZonePreds, activeTopKForBlocks, topKNullsLast, keepBlock, ws.zoneKeepBlock)
					if active {
						ws.zoneKeepBlock = mask
						if keptBlocks == 0 {
							recordPartPruned(granuleCount)
							return true
						}
						keepBlock = mask
					}
				}
			} else if (len(opts.ZonePredicates) > 0 && !allZonePredsTrue) || activeTopKForBlocks != nil {
				mask, keptBlocks, _, active := typedColumnAdapterComputeBlockMaskWithTopKInto(part, opts.ZonePredicates, activeTopKForBlocks, topKNullsLast, nil, ws.zoneKeepBlock)
				if active {
					ws.zoneKeepBlock = mask
					if keptBlocks == 0 {
						recordPartPruned(granuleCount)
						return true
					}
					keepBlock = mask
				}
			}
		}

		if !upfrontDataAdvised && usedLazy && pview.sectionScoped && lc != nil && pview.reader != nil && len(pview.reader.mmap) > 0 &&
			(len(deferredEarlyDictModes) > 0 || len(dictLightReqs) > 0) {
			if hasAnyPreFilter {
				if grp == nil || grp.preDataAdvised.CompareAndSwap(false, true) {
					adviseColumnPartUpfrontDataBatch(
						&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc,
						deferredEarlyDictModes, len(dictLightReqs) > 0,
						preNames, skipPre, keepBlock, partPrefetchCapBytes,
					)
					upfrontDataAdvised = true
				}
			} else if grp == nil || grp.dataAdvised.CompareAndSwap(false, true) {
				adviseColumnPartUpfrontDataBatch(
					&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc,
					deferredEarlyDictModes, len(dictLightReqs) > 0,
					resolvedNames, skipResolved, keepBlock, partPrefetchCapBytes,
				)
				upfrontDataAdvised = true
			}
		}
		if len(deferredEarlyDictModes) > 0 {
			if !verifyAndDecodeDictModes(deferredEarlyDictModes, "dictionaries") {
				return false
			}
			deferredEarlyDictModes = nil
		}
		if len(dictLightReqs) > 0 {
			if err := resolveProjectedPartDictLightReqs(&ws.rc, task.typedRef.Ref, pview, &parsed, part, raw, lc, usedLazy, partIsPreEvolution, adapterOpts, blockCache, partKey, cacheable, dictLightReqs, "dict_lengths"); err != nil {
				setErr(err)
				return false
			}
		}

		if partIsPreEvolution {
			if hasAnyPreFilter {
				partMissingAnyPre = projectedPartHasMissingColumns(part, preNames, skipPre)
				partMissingAnyPayload = projectedPartHasMissingColumns(part, payloadNames, skipPayload)
			} else {
				partMissingAnyResolved = projectedPartHasMissingColumns(part, resolvedNames, skipResolved)
			}
		}
		partMissingAny := partMissingAnyPre || partMissingAnyPayload || partMissingAnyResolved
		if partMissingAny {
			// Keep batch rows 1:1 with physical part rows for missing-column
			// primary-document fallback so row indices stay exact.
			keepBlock = nil
		}

		if hasPreFilterGranule && !opts.IncludeDocIDs && cacheable && len(preNames) > 0 && !partMissingAny {
			var verifyPayloadDictModes func(modes map[string]typedColumnAdapterDictionaryMode) error
			var resolvePayloadDictLightReqs func() error
			var payloadBlockVerifier *columnPartBlockVerifyState
			var payloadPrefetch *projectedPayloadAdaptivePrefetcher
			verifyPayloadDictsViaVerifier := false
			if usedLazy && pview.sectionScoped && lc != nil {
				if !upfrontDataAdvised && pview.reader != nil && len(pview.reader.mmap) > 0 &&
					(grp == nil || grp.preDataAdvised.CompareAndSwap(false, true)) {
					adviseColumnPartUpfrontDataBatch(
						&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc,
						nil, false,
						preNames, skipPre, keepBlock, partPrefetchCapBytes,
					)
				}
				partNumBlocks := 0
				var firstColBlocks []typedcolumn.ColumnBlock
				if firstCol, ok := part.columnByName(preNames[0]); ok {
					if pc, ok := part.Part.Columns[firstCol.Definition.Name]; ok {
						partNumBlocks = len(pc.Blocks)
						firstColBlocks = pc.Blocks
					}
				}
				preZCVerifyKeepBlock := keepBlock
				canZCPre := typedColumnAdapterCanZeroCopyGranulesColumns(part, preNames, preFields, skipPre, preZCVerifyKeepBlock, blockCache, cacheable, &ws.preBatchScratch)
				if len(preZCVerifyKeepBlock) > 0 && !canZCPre {
					preZCVerifyKeepBlock = nil
				} else if canZCPre && grp != nil && (task.blockStart > 0 || task.blockEnd > 0) && partNumBlocks > 0 {
					var subMaskStack [64]bool
					preZCVerifyKeepBlock = sliceKeepBlockForTaskRange(preZCVerifyKeepBlock, partNumBlocks, task.blockStart, task.blockEnd, subMaskStack[:0])
				}
				if err := verifyColumnPartSelectedBlockChecksums(&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc, preNames, skipPre, preZCVerifyKeepBlock); err != nil {
					setErr(fmt.Errorf("collections: columnar scan prefilter verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
					return false
				}
				if pview.reader != nil && len(pview.reader.mmap) > 0 &&
					(len(payloadNames) > 0 || len(payloadDictModes) > 0 || len(payloadDictLightReqs) > 0) {
					payloadPrefetch = ws.payloadPrefetch.init(
						&ws.rc,
						task.typedRef.Ref,
						pview,
						parsed.image,
						part,
						lc,
						payloadNames,
						skipPayload,
						keepBlock,
						task.blockStart,
						task.blockEnd,
						firstColBlocks,
						partPrefetchCapBytes,
						grp,
						opts.PartDictFilter == nil && len(opts.GranuleDictColFilterCols) == 0,
						len(payloadDictLightReqs) > 0,
					)
				}
				if len(payloadNames) > 0 {
					payloadBlockVerifier = ws.blockVerifier.init(&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc, payloadNames, skipPayload, partNumBlocks)
				}
				if len(payloadDictModes) > 0 || (opts.PartDictFilter != nil && len(payloadDictLightReqs) > 0) {
					if payloadBlockVerifier != nil {
						verifyPayloadDictsViaVerifier = true
					} else {
						pf := payloadPrefetch
						wsCopy := ws
						tRefCopy := task.typedRef.Ref
						pvCopy := pview
						imgCopy := parsed.image
						partCopy := part
						lcCopy := lc
						verifyPayloadDictModes = func(modes map[string]typedColumnAdapterDictionaryMode) error {
							if len(modes) == 0 {
								return nil
							}
							if pf != nil {
								pf.adviseDictsAndInitialBlocks(modes)
							}
							if vErr := verifyColumnPartDictionaryModesIfCompact(&wsCopy.rc, tRefCopy, pvCopy, imgCopy, partCopy, lcCopy, modes); vErr != nil {
								return fmt.Errorf("collections: columnar scan payload dictionaries verify generation=%d part_id=%d: %w", tRefCopy.Generation, tRefCopy.PartID, vErr)
							}
							return nil
						}
					}
				}
			}
			if len(payloadDictLightReqs) > 0 {
				pf := payloadPrefetch
				wsCopy := ws
				tRefCopy := task.typedRef.Ref
				pvCopy := pview
				parsedCopy := parsed
				partCopy := part
				rawCopy := raw
				lcCopy := lc
				lazyCopy := usedLazy
				preEvolCopy := partIsPreEvolution
				partKeyCopy := partKey
				cacheableCopy := cacheable
				resolvePayloadDictLightReqs = func() error {
					if pf != nil && pf.allowBlockPrefetchWithDict {
						pf.adviseDictsAndInitialBlocks(nil)
					}
					return resolveProjectedPartDictLightReqs(&wsCopy.rc, tRefCopy, pvCopy, &parsedCopy, partCopy, rawCopy, lcCopy, lazyCopy, preEvolCopy, adapterOpts, blockCache, partKeyCopy, cacheableCopy, payloadDictLightReqs, "payload dict_lengths")
				}
			}
			zcPreRes, err := typedColumnAdapterScanZeroCopyGranulesWithPreFilterRangeWithPrefetch(
				&parsed,
				payloadAdapterOpts,
				preNames,
				preFields,
				skipPre,
				preFilterOnlyZonePreds,
				payloadNames,
				payloadFields,
				skipPayload,
				opts.ZonePredicates,
				resolvedNames,
				finalFromPre,
				finalFromPayload,
				keepBlock,
				rowCount,
				ws.batch.Visible,
				ws.batch,
				&ws.zcPreBatch,
				&ws.zcBatch,
				&ws.zcPayloadCols,
				blockCache,
				partKey,
				cacheable,
				&ws.preBatchScratch,
				&ws.batchScratch,
				&cancelFlag,
				workerID,
				task.blockStart,
				task.blockEnd,
				opts.PreFilterGranule,
				opts.PartDictFilter,
				opts.GranuleDictColFilterCols,
				opts.GranuleDictColFilter,
				verifyPayloadDictModes,
				nil,
				nil,
				resolvePayloadDictLightReqs,
				payloadBlockVerifier,
				payloadPrefetch,
				verifyPayloadDictsViaVerifier,
				fn,
			)
			if zcPreRes.used {
				if err != nil {
					setErr(err)
					return false
				}
				if grp != nil {
					if zcPreRes.rowsScanned > 0 {
						rowsScanned.Add(zcPreRes.rowsScanned)
					}
					if zcPreRes.visibleRows > 0 {
						visibleRows.Add(zcPreRes.visibleRows)
					}
					if zcPreRes.granulesScanned > 0 {
						granulesScanned.Add(zcPreRes.granulesScanned)
					}
					if zcPreRes.granulesPruned > 0 {
						granulesPruned.Add(zcPreRes.granulesPruned)
					}
					if zcPreRes.preFilterGranulesPruned > 0 {
						preFilterGranulesPruned.Add(zcPreRes.preFilterGranulesPruned)
					}
					grp.granulesAccounted.Store(true)
					if zcPreRes.anyMatched || zcPreRes.rowsScanned > 0 {
						grp.anyScanned.Store(true)
					} else if zcPreRes.granulesPruned > 0 || zcPreRes.preFilterGranulesPruned > 0 {
						grp.anyPreFilterPruned.Store(true)
					}
				} else if zcPreRes.anyMatched || zcPreRes.rowsScanned > 0 {
					rowsScanned.Add(zcPreRes.rowsScanned)
					visibleRows.Add(zcPreRes.visibleRows)
					granulesScanned.Add(zcPreRes.granulesScanned)
					if zcPreRes.granulesPruned > 0 {
						granulesPruned.Add(zcPreRes.granulesPruned)
					}
					if zcPreRes.preFilterGranulesPruned > 0 {
						preFilterGranulesPruned.Add(zcPreRes.preFilterGranulesPruned)
					}
					partsScanned.Add(1)
				} else {
					partsPruned.Add(1)
					preFilterPartsPruned.Add(1)
					granulesPruned.Add(int64(granuleCount))
					if zcPreRes.preFilterGranulesPruned > 0 {
						preFilterGranulesPruned.Add(zcPreRes.preFilterGranulesPruned)
					}
				}
				if cancelFlag.Load() || ctx.Err() != nil {
					if ctx.Err() != nil {
						setErr(ctx.Err())
					}
					return false
				}
				return true
			}
			if err != nil {
				setErr(err)
				return false
			}
		}

		if hasAnyPreFilter {
			// If a split part falls back to full-part PREWHERE decoding, allow
			// at most one sub-task to execute the full part so rows are never duplicated.
			if grp != nil && !grp.fallbackClaimed.CompareAndSwap(false, true) {
				return true
			}
			// Determine whether sub-part block pruning is valid across the union
			// of prefilter and projected columns so both phases stay row-aligned.
			canSubPrune := false
			numBlocks := 0
			preSurvivingGranules := granuleCount
			preSurvivingRows := rowCount
			var preKeepGranules []bool
			var preGranuleRowOffsets []int
			var preGranulePhysicalFirstRows []int
			if visState == nil && !opts.IncludeDocIDs && len(unionNames) > 0 && !partMissingAny && len(stringListBindings) == 0 && ws.batch.Visible == nil {
				if firstCol, ok := part.columnByName(unionNames[0]); ok {
					if pc, ok := part.Part.Columns[firstCol.Definition.Name]; ok && len(pc.Blocks) > 0 {
						numBlocks = len(pc.Blocks)
						testMask := keepBlock
						if testMask == nil {
							if cap(ws.allBlocksTrue) < numBlocks {
								ws.allBlocksTrue = make([]bool, numBlocks)
							} else {
								ws.allBlocksTrue = ws.allBlocksTrue[:numBlocks]
							}
							for bi := range ws.allBlocksTrue {
								ws.allBlocksTrue[bi] = true
							}
							testMask = ws.allBlocksTrue
						}
						allowNullableSubPrune := cacheable && blockCache != nil && blockCache.enabled()
						if okPrune, keptRows, _, decGranules := typedColumnAdapterCanPruneBlocksForProjectedScanWithSkip(part, unionNames, unionFields, skipUnion, testMask, allowNullableSubPrune, true); okPrune {
							canSubPrune = true
							preSurvivingRows = keptRows
							preSurvivingGranules = decGranules
							ws.prePhysBlocks = ws.prePhysBlocks[:0]
							ws.preBlockGranules = ws.preBlockGranules[:0]
							ws.preGranuleRowOffsets = append(ws.preGranuleRowOffsets[:0], 0)
							ws.preGranulePhysicalFirstRows = ws.preGranulePhysicalFirstRows[:0]
							ws.preKeepGranules = ws.preKeepGranules[:0]
							rowOff := 0
							for bi, keep := range testMask {
								if !keep {
									continue
								}
								blk := pc.Blocks[bi]
								ws.prePhysBlocks = append(ws.prePhysBlocks, bi)
								ws.preBlockGranules = append(ws.preBlockGranules, blk.Descriptor.LastGranule-blk.Descriptor.FirstGranule+1)
								ws.preGranulePhysicalFirstRows = append(ws.preGranulePhysicalFirstRows, blk.Descriptor.FirstRow)
								rowOff += blk.Descriptor.RowCount
								ws.preGranuleRowOffsets = append(ws.preGranuleRowOffsets, rowOff)
								ws.preKeepGranules = append(ws.preKeepGranules, true)
							}
							preKeepGranules = ws.preKeepGranules
							preGranuleRowOffsets = ws.preGranuleRowOffsets
							preGranulePhysicalFirstRows = ws.preGranulePhysicalFirstRows
						}
					}
				}
			}
			if !canSubPrune {
				// Clear zoneKeepBlock when any column in unionNames cannot prune
				// blocks so prefilter and payload batches stay row-aligned.
				keepBlock = nil
			}

			ws.preBatch.Rows = rowCount
			ws.preBatch.PartIdx = task.partIdx
			ws.preBatch.Granules = granuleCount
			ws.preBatch.Generation = task.typedRef.Ref.Generation
			ws.preBatch.PartID = task.typedRef.Ref.PartID
			ws.preBatch.Visible = ws.batch.Visible
			ws.preBatch.DocIDs = nil
			ws.preBatch.GranuleRowOffsets = preGranuleRowOffsets
			ws.preBatch.GranulePhysicalFirstRows = preGranulePhysicalFirstRows
			ws.preBatch.AlwaysTrueZoneMask = ws.batch.AlwaysTrueZoneMask
			ws.preBatch.AlwaysTrueZonePreds = ws.batch.AlwaysTrueZonePreds
			ws.preBatch.ZonePredicates = ws.batch.ZonePredicates

			if len(preNames) > 0 {
				effectiveSkipPre := skipPre
				if partMissingAnyPre {
					effectiveSkipPre = markMissingProjectedColumnsInSkipMask(part, preNames, skipPre, &ws.physSkipPre)
				}
				if usedLazy && pview.sectionScoped && lc != nil {
					preVerifyKeepBlock := keepBlock
					if len(preVerifyKeepBlock) > 0 && !typedColumnAdapterDecodeProjectedBatchWillPruneBlocks(part, preNames, preFields, effectiveSkipPre, preVerifyKeepBlock, blockCache, cacheable, &ws.preBatchScratch) {
						preVerifyKeepBlock = nil
					}
					if err := verifyColumnPartSelectedBlockChecksums(&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc, preNames, effectiveSkipPre, preVerifyKeepBlock); err != nil {
						setErr(fmt.Errorf("collections: columnar scan prefilter verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
						return false
					}
				}
				preDecodedGranules, prePrunedUsed, err := typedColumnAdapterDecodeProjectedBatchWithCacheAndSkip(part, preNames, preFields, effectiveSkipPre, ws.preScanDst, &ws.preScanColNames, keepBlock, &ws.preBatch, blockCache, partKey, cacheable, &ws.preBatchScratch)
				if err != nil {
					setErr(err)
					return false
				}
				if prePrunedUsed {
					ws.preBatch.Granules = preDecodedGranules
				}
				if partMissingAnyPre {
					fetched, err := c.materializeMissingProjectedColumnsForPart(
						view,
						task,
						&parsed,
						part,
						hasSortKey,
						usedLazy,
						pview,
						rowCount,
						ws,
						preNames,
						preFields,
						skipPre,
						ws.preBatch.Visible,
						opts,
						&docIDsLoaded,
						&ws.preBatch,
					)
					if err != nil {
						setErr(err)
						return false
					}
					if !partDocFallbackCounted {
						docFallbackParts.Add(1)
						partDocFallbackCounted = true
					}
					docFallbackRows.Add(fetched)
				}
			} else if keepBlock != nil && canSubPrune {
				ws.preBatch.Rows = preSurvivingRows
				ws.preBatch.Granules = preSurvivingGranules
			}

			var (
				anyMatch bool
				preErr   error
			)
			if hasPreFilter {
				anyMatch, preErr = opts.PreFilter(workerID, &ws.preBatch, preKeepGranules)
			} else if len(preKeepGranules) > 0 && len(preGranuleRowOffsets) == len(preKeepGranules)+1 {
				if cap(ws.zcPreBatch.Columns) < len(ws.preBatch.Columns) {
					ws.zcPreBatch.Columns = make([]ProjectedColumnSlice, len(ws.preBatch.Columns))
				} else {
					ws.zcPreBatch.Columns = ws.zcPreBatch.Columns[:len(ws.preBatch.Columns)]
				}
				ws.zcPreBatch.PartIdx = ws.preBatch.PartIdx
				ws.zcPreBatch.Generation = ws.preBatch.Generation
				ws.zcPreBatch.PartID = ws.preBatch.PartID
				ws.zcPreBatch.DocIDs = nil
				for g := 0; g < len(preKeepGranules); g++ {
					start, end := preGranuleRowOffsets[g], preGranuleRowOffsets[g+1]
					for ci := range ws.preBatch.Columns {
						ws.zcPreBatch.Columns[ci] = sliceProjectedColumnRange(ws.preBatch.Columns[ci], start, end)
					}
					ws.zcPreBatch.Rows = end - start
					ws.zcPreBatch.Granules = ws.preBlockGranules[g]
					if ws.preBatch.Visible != nil {
						ws.zcPreBatch.Visible = ws.preBatch.Visible[start:end]
					} else {
						ws.zcPreBatch.Visible = nil
					}
					blkMask, blkSlice := typedColumnAdapterComputeBlockAlwaysTrueMask(part, opts.ZonePredicates, ws.preBatch.AlwaysTrueZoneMask, ws.preBatch.AlwaysTrueZonePreds, ws.prePhysBlocks[g], &ws.preBatchScratch.zcAlwaysTrueBuf)
					ws.zcPreBatch.AlwaysTrueZoneMask = blkMask
					ws.zcPreBatch.AlwaysTrueZonePreds = blkSlice
					if blkMask != 0 || len(blkSlice) > 0 {
						ws.zcPreBatch.ZonePredicates = opts.ZonePredicates
					} else {
						ws.zcPreBatch.ZonePredicates = nil
					}
					ws.preBatchScratch.zcRowOffsets[0] = 0
					ws.preBatchScratch.zcRowOffsets[1] = end - start
					ws.preBatchScratch.zcPhysFirst[0] = preGranulePhysicalFirstRows[g]
					ws.zcPreBatch.GranuleRowOffsets = ws.preBatchScratch.zcRowOffsets[:]
					ws.zcPreBatch.GranulePhysicalFirstRows = ws.preBatchScratch.zcPhysFirst[:]
					keep, err := opts.PreFilterGranule(workerID, &ws.zcPreBatch)
					if err != nil {
						preErr = err
						break
					}
					preKeepGranules[g] = keep
					if keep {
						anyMatch = true
					}
				}
				clear(ws.zcPreBatch.Columns)
				ws.zcPreBatch.Visible = nil
				ws.zcPreBatch.ZonePredicates = nil
				ws.zcPreBatch.AlwaysTrueZoneMask = 0
				ws.zcPreBatch.AlwaysTrueZonePreds = nil
			} else if len(stringListBindings) > 0 && ws.batch.Visible != nil {
				// Evaluate PreFilterGranule per physical granule/block so rejected
				// granules have their rows masked out in ws.batch.Visible, matching
				// the zero-copy PreFilterGranule path row-for-row.
				var blocks []typedcolumn.ColumnBlock
				for _, name := range unionNames {
					if col, ok := part.columnByName(name); ok {
						if pc, ok := part.Part.Columns[col.Definition.Name]; ok && len(pc.Blocks) > 0 {
							validBlocks := true
							expectedRow := 0
							for _, blk := range pc.Blocks {
								if blk.Descriptor.FirstRow != expectedRow || blk.Descriptor.RowCount < 0 {
									validBlocks = false
									break
								}
								expectedRow += blk.Descriptor.RowCount
							}
							if validBlocks && expectedRow == rowCount {
								blocks = pc.Blocks
								break
							}
						}
					}
				}
				if len(blocks) > 0 {
					if cap(ws.zcPreBatch.Columns) < len(ws.preBatch.Columns) {
						ws.zcPreBatch.Columns = make([]ProjectedColumnSlice, len(ws.preBatch.Columns))
					} else {
						ws.zcPreBatch.Columns = ws.zcPreBatch.Columns[:len(ws.preBatch.Columns)]
					}
					ws.zcPreBatch.PartIdx = ws.preBatch.PartIdx
					ws.zcPreBatch.Generation = ws.preBatch.Generation
					ws.zcPreBatch.PartID = ws.preBatch.PartID
					ws.zcPreBatch.DocIDs = nil
					var keptVisCount int64
					var rejectedGranules int64
					for bi, blk := range blocks {
						start := blk.Descriptor.FirstRow
						end := start + blk.Descriptor.RowCount
						blkGranules := blk.Descriptor.LastGranule - blk.Descriptor.FirstGranule + 1
						var blkVis int64
						for r := start; r < end; r++ {
							if ws.batch.Visible[r] {
								blkVis++
							}
						}
						if blkVis == 0 {
							continue
						}
						for ci := range ws.preBatch.Columns {
							ws.zcPreBatch.Columns[ci] = sliceProjectedColumnRange(ws.preBatch.Columns[ci], start, end)
						}
						ws.zcPreBatch.Rows = end - start
						ws.zcPreBatch.Granules = blkGranules
						ws.zcPreBatch.Visible = ws.batch.Visible[start:end]
						blkMask, blkSlice := typedColumnAdapterComputeBlockAlwaysTrueMask(part, opts.ZonePredicates, ws.preBatch.AlwaysTrueZoneMask, ws.preBatch.AlwaysTrueZonePreds, bi, &ws.preBatchScratch.zcAlwaysTrueBuf)
						ws.zcPreBatch.AlwaysTrueZoneMask = blkMask
						ws.zcPreBatch.AlwaysTrueZonePreds = blkSlice
						if blkMask != 0 || len(blkSlice) > 0 {
							ws.zcPreBatch.ZonePredicates = opts.ZonePredicates
						} else {
							ws.zcPreBatch.ZonePredicates = nil
						}
						ws.preBatchScratch.zcRowOffsets[0] = 0
						ws.preBatchScratch.zcRowOffsets[1] = end - start
						ws.preBatchScratch.zcPhysFirst[0] = start
						ws.zcPreBatch.GranuleRowOffsets = ws.preBatchScratch.zcRowOffsets[:]
						ws.zcPreBatch.GranulePhysicalFirstRows = ws.preBatchScratch.zcPhysFirst[:]
						keep, err := opts.PreFilterGranule(workerID, &ws.zcPreBatch)
						if err != nil {
							preErr = err
							break
						}
						if !keep {
							clear(ws.batch.Visible[start:end])
							rejectedGranules += int64(blkGranules)
							continue
						}
						anyMatch = true
						keptVisCount += blkVis
					}
					clear(ws.zcPreBatch.Columns)
					ws.zcPreBatch.Visible = nil
					ws.zcPreBatch.ZonePredicates = nil
					ws.zcPreBatch.AlwaysTrueZoneMask = 0
					ws.zcPreBatch.AlwaysTrueZonePreds = nil
					if preErr == nil {
						visCount = keptVisCount
						if anyMatch && rejectedGranules > 0 {
							preFilterGranulesPruned.Add(rejectedGranules)
						}
					}
				} else {
					anyMatch, preErr = opts.PreFilterGranule(workerID, &ws.preBatch)
				}
			} else {
				anyMatch, preErr = opts.PreFilterGranule(workerID, &ws.preBatch)
			}
			if preErr != nil {
				setErr(preErr)
				return false
			}
			keptBlockCount := 0
			finalKeptGranules := 0
			finalKeptRows := 0
			if anyMatch && len(preKeepGranules) > 0 {
				for g, keep := range preKeepGranules {
					if keep {
						keptBlockCount++
						finalKeptGranules += ws.preBlockGranules[g]
						finalKeptRows += preGranuleRowOffsets[g+1] - preGranuleRowOffsets[g]
					}
				}
				if keptBlockCount == 0 {
					anyMatch = false
				}
			}
			if !anyMatch {
				if grp != nil {
					granulesPruned.Add(int64(granuleCount))
					preFilterGranulesPruned.Add(int64(preSurvivingGranules))
					grp.granulesAccounted.Store(true)
					grp.anyPreFilterPruned.Store(true)
				} else {
					partsPruned.Add(1)
					preFilterPartsPruned.Add(1)
					granulesPruned.Add(int64(granuleCount))
					preFilterGranulesPruned.Add(int64(preSurvivingGranules))
				}
				return true
			}

			preNarrowed := len(preKeepGranules) > 0 && keptBlockCount < len(preKeepGranules)
			payloadKeepBlock := keepBlock
			if preNarrowed {
				if cap(ws.finalKeepBlock) < numBlocks {
					ws.finalKeepBlock = make([]bool, numBlocks)
				} else {
					ws.finalKeepBlock = ws.finalKeepBlock[:numBlocks]
					clear(ws.finalKeepBlock)
				}
				for g, keep := range preKeepGranules {
					if keep {
						ws.finalKeepBlock[ws.prePhysBlocks[g]] = true
					}
				}
				payloadKeepBlock = ws.finalKeepBlock
				if preSurvivingGranules > finalKeptGranules {
					preFilterGranulesPruned.Add(int64(preSurvivingGranules - finalKeptGranules))
				}
			}

			// Part survived PreFilter: decode remaining payload dictionaries and columns.
			if opts.PartDictFilter == nil && usedLazy && pview.sectionScoped && lc != nil &&
				pview.reader != nil && len(pview.reader.mmap) > 0 &&
				(len(payloadDictModes) > 0 || len(payloadDictLightReqs) > 0) {
				var prePartPayloadSkip []bool
				if partMissingAnyPayload {
					prePartPayloadSkip = markMissingProjectedColumnsInSkipMask(part, payloadNames, skipPayload, &ws.physSkipPayload)
				} else {
					prePartPayloadSkip = skipPayload
				}
				adviseColumnPartUpfrontDataBatch(
					&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc,
					payloadDictModes, len(payloadDictLightReqs) > 0,
					payloadNames, prePartPayloadSkip, payloadKeepBlock, partPrefetchCapBytes,
				)
			}
			if len(payloadDictModes) > 0 || len(payloadDictLightReqs) > 0 {
				partPayloadOpts := payloadAdapterOpts
				if partIsPreEvolution && len(payloadDictModes) > 0 {
					filtered := make(map[string]typedColumnAdapterDictionaryMode, len(payloadDictModes))
					for colName, mode := range payloadDictModes {
						if part.hasPhysicalColumn(colName) {
							filtered[colName] = mode
						}
					}
					partPayloadOpts.DictionaryModes = filtered
				}
				var decodedPayloadPartDicts map[string]bool
				if opts.PartDictFilter != nil {
					var ensurePayloadDict func(colName string) error
					if len(partPayloadOpts.DictionaryModes) > 0 || len(payloadDictLightReqs) > 0 {
						decodedPayloadPartDicts = make(map[string]bool, len(partPayloadOpts.DictionaryModes)+len(payloadDictLightReqs))
						decodedMap := decodedPayloadPartDicts
						partCopy := part
						ppOpts := partPayloadOpts
						lazyCopy := usedLazy
						pvCopy := pview
						lcCopy := lc
						tRefCopy := task.typedRef.Ref
						parsedCopy := parsed
						partKeyCopy := partKey
						cacheableCopy := cacheable
						wsCopy := ws
						ensurePayloadDict = func(colName string) error {
							dictKey, mode, ok := resolveDictModeKeyForPart(partCopy, ppOpts.DictionaryModes, colName)
							if !ok && len(payloadDictLightReqs) > 0 {
								if col := partCopy.columnPtrByName(colName); col != nil &&
									col.Field.ValueType == ColumnStoreValueString &&
									col.Field.Dictionary &&
									col.cachedProjectedDict.count() == 0 &&
									len(col.DictionaryValuesByCode) == 0 &&
									len(col.Dictionary) == 0 {
									dictKey = col.Definition.Name
									mode = typedColumnAdapterDictionaryMode{ValuesByCode: true}
									ok = true
								}
							}
							if !ok || decodedMap[dictKey] {
								return nil
							}
							singleMode := map[string]typedColumnAdapterDictionaryMode{dictKey: mode}
							if lazyCopy && pvCopy.sectionScoped && lcCopy != nil {
								if err := verifyColumnPartDictionaryModesIfCompact(&wsCopy.rc, tRefCopy, pvCopy, parsedCopy.image, partCopy, lcCopy, singleMode); err != nil {
									return fmt.Errorf("collections: columnar scan payload dictionaries verify generation=%d part_id=%d: %w", tRefCopy.Generation, tRefCopy.PartID, err)
								}
							}
							subOpts := ppOpts
							subOpts.DictionaryModes = singleMode
							if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsedCopy, subOpts, blockCache, partKeyCopy, cacheableCopy); err != nil {
								return fmt.Errorf("collections: columnar scan payload dictionaries generation=%d part_id=%d: %w", tRefCopy.Generation, tRefCopy.PartID, err)
							}
							decodedMap[dictKey] = true
							return nil
						}
					}
					keepPart, pdfErr := runPartDictFilterLazy(opts.PartDictFilter, workerID, task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, task.partIdx, part, ensurePayloadDict)
					if pdfErr != nil {
						setErr(pdfErr)
						return false
					}
					if !keepPart {
						if grp != nil {
							granulesPruned.Add(int64(granuleCount))
							grp.granulesAccounted.Store(true)
						} else {
							partsPruned.Add(1)
							granulesPruned.Add(int64(granuleCount))
						}
						return true
					}
				}
				remPayloadDictModes := partPayloadOpts.DictionaryModes
				if len(decodedPayloadPartDicts) > 0 {
					rem := make(map[string]typedColumnAdapterDictionaryMode, len(partPayloadOpts.DictionaryModes))
					for colName, mode := range partPayloadOpts.DictionaryModes {
						if !decodedPayloadPartDicts[colName] {
							rem[colName] = mode
						}
					}
					remPayloadDictModes = rem
				}
				if len(remPayloadDictModes) > 0 {
					partPayloadOpts.DictionaryModes = remPayloadDictModes
					if usedLazy && pview.sectionScoped && lc != nil {
						if err := verifyColumnPartDictionaryModesIfCompact(&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc, partPayloadOpts.DictionaryModes); err != nil {
							setErr(fmt.Errorf("collections: columnar scan payload dictionaries verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
							return false
						}
					}
					if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, partPayloadOpts, blockCache, partKey, cacheable); err != nil {
						setErr(fmt.Errorf("collections: columnar scan payload dictionaries generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
						return false
					}
				}
				if len(payloadDictLightReqs) > 0 {
					if err := resolveProjectedPartDictLightReqs(&ws.rc, task.typedRef.Ref, pview, &parsed, part, raw, lc, usedLazy, partIsPreEvolution, adapterOpts, blockCache, partKey, cacheable, payloadDictLightReqs, "payload dict_lengths"); err != nil {
						setErr(err)
						return false
					}
				}
			}
			if len(payloadNames) > 0 {
				effectiveSkipPayload := skipPayload
				if partMissingAnyPayload {
					effectiveSkipPayload = markMissingProjectedColumnsInSkipMask(part, payloadNames, skipPayload, &ws.physSkipPayload)
				}
				if usedLazy && pview.sectionScoped && lc != nil {
					payloadVerifyKeepBlock := payloadKeepBlock
					if len(payloadVerifyKeepBlock) > 0 && !typedColumnAdapterDecodeProjectedBatchWillPruneBlocks(part, payloadNames, payloadFields, effectiveSkipPayload, payloadVerifyKeepBlock, blockCache, cacheable, &ws.batchScratch) {
						payloadVerifyKeepBlock = nil
					}
					if err := verifyColumnPartSelectedBlockChecksums(&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc, payloadNames, effectiveSkipPayload, payloadVerifyKeepBlock); err != nil {
						setErr(fmt.Errorf("collections: columnar scan payload verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
						return false
					}
				}
				ws.payloadBatch.Rows = rowCount
				ws.payloadBatch.Granules = granuleCount
				_, payloadPrunedUsed, err := typedColumnAdapterDecodeProjectedBatchWithCacheAndSkip(part, payloadNames, payloadFields, effectiveSkipPayload, ws.scanDst, &ws.scanColNames, payloadKeepBlock, &ws.payloadBatch, blockCache, partKey, cacheable, &ws.batchScratch)
				if err != nil {
					setErr(err)
					return false
				}
				if len(payloadKeepBlock) > 0 && !payloadPrunedUsed {
					setErr(fmt.Errorf("collections: columnar scan payload block pruning rejected for aligned prefilter batch generation=%d part_id=%d", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID))
					return false
				}
				if partMissingAnyPayload {
					fetched, err := c.materializeMissingProjectedColumnsForPart(
						view,
						task,
						&parsed,
						part,
						hasSortKey,
						usedLazy,
						pview,
						rowCount,
						ws,
						payloadNames,
						payloadFields,
						skipPayload,
						ws.batch.Visible,
						opts,
						&docIDsLoaded,
						&ws.payloadBatch,
					)
					if err != nil {
						setErr(err)
						return false
					}
					if !partDocFallbackCounted {
						docFallbackParts.Add(1)
						partDocFallbackCounted = true
					}
					docFallbackRows.Add(fetched)
				}
			}

			if preNarrowed {
				ws.finalGranuleRowOffsets = append(ws.finalGranuleRowOffsets[:0], 0)
				ws.finalGranulePhysicalFirstRows = ws.finalGranulePhysicalFirstRows[:0]
				off := 0
				for g, keep := range preKeepGranules {
					if keep {
						ws.finalGranulePhysicalFirstRows = append(ws.finalGranulePhysicalFirstRows, preGranulePhysicalFirstRows[g])
						off += preGranuleRowOffsets[g+1] - preGranuleRowOffsets[g]
						ws.finalGranuleRowOffsets = append(ws.finalGranuleRowOffsets, off)
					}
				}
				ws.batch.Rows = finalKeptRows
				ws.batch.Granules = finalKeptGranules
				ws.batch.GranuleRowOffsets = ws.finalGranuleRowOffsets
				ws.batch.GranulePhysicalFirstRows = ws.finalGranulePhysicalFirstRows
				if finalKeptGranules < granuleCount {
					granulesPruned.Add(int64(granuleCount - finalKeptGranules))
				}
				rowCount = finalKeptRows
				visCount = int64(finalKeptRows)
			} else if keepBlock != nil && canSubPrune {
				ws.batch.Rows = preSurvivingRows
				ws.batch.Granules = preSurvivingGranules
				ws.batch.GranuleRowOffsets = preGranuleRowOffsets
				ws.batch.GranulePhysicalFirstRows = preGranulePhysicalFirstRows
				if preSurvivingGranules < granuleCount {
					granulesPruned.Add(int64(granuleCount - preSurvivingGranules))
				}
				rowCount = preSurvivingRows
				visCount = int64(preSurvivingRows)
			} else {
				ws.batch.Rows = rowCount
				ws.batch.Granules = granuleCount
				ws.batch.GranuleRowOffsets = preGranuleRowOffsets
				ws.batch.GranulePhysicalFirstRows = preGranulePhysicalFirstRows
			}

			if preNarrowed && keptBlockCount > 1 && len(ws.compactScratch) < len(resolvedNames) {
				ws.compactScratch = make([]typedColumnProjectedColumnScratch, len(resolvedNames))
			}
			for fi := range resolvedNames {
				if pi := finalFromPre[fi]; pi >= 0 {
					if preNarrowed {
						var cs *typedColumnProjectedColumnScratch
						if keptBlockCount > 1 {
							cs = &ws.compactScratch[fi]
						}
						ws.batch.Columns[fi] = compactProjectedColumnSlice(ws.preBatch.Columns[pi], preGranuleRowOffsets, preKeepGranules, keptBlockCount, finalKeptRows, cs)
					} else {
						ws.batch.Columns[fi] = ws.preBatch.Columns[pi]
					}
				} else {
					ws.batch.Columns[fi] = ws.payloadBatch.Columns[finalFromPayload[fi]]
				}
			}
		} else {
			effectiveSkipResolved := skipResolved
			if partMissingAnyResolved {
				effectiveSkipResolved = markMissingProjectedColumnsInSkipMask(part, resolvedNames, skipResolved, &ws.physSkipResolved)
			}
			tryZeroCopy := opts.ZeroCopyGranules && !opts.IncludeDocIDs && cacheable && len(resolvedNames) > 0 && !partMissingAnyResolved
			canPruneBatchDecode := len(keepBlock) > 0 && typedColumnAdapterDecodeProjectedBatchWillPruneBlocks(part, resolvedNames, resolvedFields, effectiveSkipResolved, keepBlock, blockCache, cacheable, &ws.batchScratch)
			verifiedWholeResolved := false
			slicedForSubTask := false
			if usedLazy && pview.sectionScoped && lc != nil && len(resolvedNames) > 0 {
				if !upfrontDataAdvised && grp != nil && pview.reader != nil && len(pview.reader.mmap) > 0 &&
					grp.dataAdvised.CompareAndSwap(false, true) {
					adviseColumnPartUpfrontDataBatch(
						&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc,
						nil, false,
						resolvedNames, effectiveSkipResolved, keepBlock, partPrefetchCapBytes,
					)
				}
				verifyKeepBlock := keepBlock
				canZeroCopy := tryZeroCopy && typedColumnAdapterCanZeroCopyGranulesColumns(part, resolvedNames, resolvedFields, effectiveSkipResolved, verifyKeepBlock, blockCache, cacheable, &ws.batchScratch)
				if len(verifyKeepBlock) > 0 && !canPruneBatchDecode && !canZeroCopy {
					verifyKeepBlock = nil
				}
				if canZeroCopy && grp != nil && (task.blockStart > 0 || task.blockEnd > 0) {
					if firstCol, ok := part.columnByName(resolvedNames[0]); ok {
						if pc, ok := part.Part.Columns[firstCol.Definition.Name]; ok && len(pc.Blocks) > 0 {
							var subMaskStack [64]bool
							verifyKeepBlock = sliceKeepBlockForTaskRange(verifyKeepBlock, len(pc.Blocks), task.blockStart, task.blockEnd, subMaskStack[:0])
							slicedForSubTask = true
						}
					}
				}
				if len(verifyKeepBlock) == 0 && !slicedForSubTask {
					verifiedWholeResolved = true
				}
				if err := verifyColumnPartSelectedBlockChecksums(&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc, resolvedNames, effectiveSkipResolved, verifyKeepBlock); err != nil {
					setErr(fmt.Errorf("collections: columnar scan verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
					return false
				}
			}
			if tryZeroCopy {
				zcRes, err := typedColumnAdapterScanZeroCopyGranulesWithCacheRange(
					part,
					resolvedNames,
					resolvedFields,
					skipResolved,
					opts.ZonePredicates,
					resolvedFilterOnlyZonePreds,
					keepBlock,
					rowCount,
					ws.batch.Visible,
					ws.batch,
					&ws.zcBatch,
					blockCache,
					partKey,
					cacheable,
					&ws.batchScratch,
					&cancelFlag,
					workerID,
					task.blockStart,
					task.blockEnd,
					fn,
				)
				if zcRes.used {
					rowsScanned.Add(zcRes.rowsScanned)
					visibleRows.Add(zcRes.visibleRows)
					granulesScanned.Add(zcRes.granulesScanned)
					if zcRes.granulesPruned > 0 {
						granulesPruned.Add(zcRes.granulesPruned)
					}
					if grp != nil {
						grp.granulesAccounted.Store(true)
						grp.anyScanned.Store(true)
					} else {
						partsScanned.Add(1)
					}
					if err != nil {
						setErr(err)
						return false
					}
					if cancelFlag.Load() || ctx.Err() != nil {
						if ctx.Err() != nil {
							setErr(ctx.Err())
						}
						return false
					}
					return true
				}
				if err != nil {
					setErr(err)
					return false
				}
			}
			// If a split part falls back to full-part decoding, allow at most one
			// sub-task to execute the full part so rows are never duplicated.
			if grp != nil && !grp.fallbackClaimed.CompareAndSwap(false, true) {
				return true
			}
			// If ZeroCopyGranules was ineligible and fell back to batch decode
			// without block pruning (or after a sub-task range verification),
			// verify whole column sections before decoding.
			if usedLazy && pview.sectionScoped && lc != nil && len(resolvedNames) > 0 && !verifiedWholeResolved && ((len(keepBlock) > 0 && !canPruneBatchDecode) || slicedForSubTask) {
				if err := verifyColumnPartSelectedBlockChecksums(&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc, resolvedNames, effectiveSkipResolved, nil); err != nil {
					setErr(fmt.Errorf("collections: columnar scan fallback verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
					return false
				}
			}
			// Decode typed columns before reading the physical TCS1 image for
			// document IDs so ReadAt/Windows/remote-asset paths that reuse
			// rc's internal scratch buffer cannot overwrite part's backing bytes.
			decodedGranules, prunedUsed, err := typedColumnAdapterDecodeProjectedBatchWithCacheAndSkip(part, resolvedNames, resolvedFields, effectiveSkipResolved, ws.scanDst, &ws.scanColNames, keepBlock, &ws.batch, blockCache, partKey, cacheable, &ws.batchScratch)
			if err != nil {
				setErr(err)
				return false
			}
			if partMissingAnyResolved {
				fetched, err := c.materializeMissingProjectedColumnsForPart(
					view,
					task,
					&parsed,
					part,
					hasSortKey,
					usedLazy,
					pview,
					rowCount,
					ws,
					resolvedNames,
					resolvedFields,
					skipResolved,
					ws.batch.Visible,
					opts,
					&docIDsLoaded,
					&ws.batch,
				)
				if err != nil {
					setErr(err)
					return false
				}
				if !partDocFallbackCounted {
					docFallbackParts.Add(1)
					partDocFallbackCounted = true
				}
				docFallbackRows.Add(fetched)
			}
			if prunedUsed {
				if decodedGranules < granuleCount {
					granulesPruned.Add(int64(granuleCount - decodedGranules))
				}
				ws.batch.Granules = decodedGranules
				rowCount = ws.batch.Rows
				visCount = int64(ws.batch.Rows)
				if len(resolvedNames) > 0 && len(keepBlock) > 0 {
					if firstCol, ok := part.columnByName(resolvedNames[0]); ok {
						if pc, ok := part.Part.Columns[firstCol.Definition.Name]; ok && len(pc.Blocks) == len(keepBlock) {
							ws.finalGranuleRowOffsets = append(ws.finalGranuleRowOffsets[:0], 0)
							ws.finalGranulePhysicalFirstRows = ws.finalGranulePhysicalFirstRows[:0]
							off := 0
							for bi, keep := range keepBlock {
								if !keep {
									continue
								}
								blk := pc.Blocks[bi]
								ws.finalGranulePhysicalFirstRows = append(ws.finalGranulePhysicalFirstRows, blk.Descriptor.FirstRow)
								off += blk.Descriptor.RowCount
								ws.finalGranuleRowOffsets = append(ws.finalGranuleRowOffsets, off)
							}
							ws.batch.GranuleRowOffsets = ws.finalGranuleRowOffsets
							ws.batch.GranulePhysicalFirstRows = ws.finalGranulePhysicalFirstRows
						}
					}
				}
			}
		}

		if (visState == nil || visState.resolver == nil) && opts.IncludeDocIDs {
			if docIDsLoaded {
				ws.batch.DocIDs = ws.docIDs
			} else {
				if task.physical.Ref.Kind != ColumnAssetKindTCS1PartImage {
					setErr(fmt.Errorf("%w: physical ref kind=%q unsupported for doc ID projection", ErrColumnQueryPlanUnsupported, task.physical.Ref.Kind))
					return false
				}
				physRaw, err := ws.rc.read(task.physical.Ref, ws.physScratch)
				if err != nil {
					setErr(fmt.Errorf("collections: columnar scan physical read generation=%d part_id=%d: %w", task.physical.Ref.Generation, task.physical.Ref.PartID, err))
					return false
				}
				ws.physScratch = physRaw
				if cap(ws.docIDs) < rowCount {
					ws.docIDs = make([][]byte, rowCount)
				} else {
					ws.docIDs = ws.docIDs[:rowCount]
					for i := range ws.docIDs {
						ws.docIDs[i] = nil
					}
				}
				ws.docIDArena = ws.docIDArena[:0]
				physCfg := columnPhysicalAssetConfigForHeader(view.Config, view.FullConfig, physRaw)
				physProj := idOnlyProjection
				if len(physCfg.Columns) != len(physProj.outputByColumn) {
					physProj.outputByColumn = make([]int, len(physCfg.Columns))
					for i := range physProj.outputByColumn {
						physProj.outputByColumn[i] = -1
					}
				}
				rcRows := rowCount
				rawPart := part.Part
				wsCopy := ws
				_, err = scanColumnPhysicalAssetRowsWithManifestOperation(physRaw, task.physical.Ref, view.CollectionName, &physCfg, physProj, task.physical.Reason, func(row columnPhysicalScanRowView) error {
					if row.RowIndex < 0 || row.RowIndex >= rcRows {
						return fmt.Errorf("collections: columnar scan doc ID row_index=%d outside part rows=%d", row.RowIndex, rcRows)
					}
					dstIdx := row.RowIndex
					if hasSortKey && rawPart != nil {
						loc, ok := rawPart.LocatePrimaryID(int64(row.RowIndex))
						if !ok || loc.PartRow < 0 || loc.PartRow >= rcRows {
							return fmt.Errorf("collections: columnar scan missing sorted row locator for row_index=%d", row.RowIndex)
						}
						dstIdx = loc.PartRow
					}
					if len(row.ID) > 0 {
						start := len(wsCopy.docIDArena)
						wsCopy.docIDArena = append(wsCopy.docIDArena, row.ID...)
						wsCopy.docIDs[dstIdx] = wsCopy.docIDArena[start:len(wsCopy.docIDArena)]
					}
					return nil
				})
				if err != nil {
					setErr(fmt.Errorf("collections: columnar scan doc ID decode generation=%d part_id=%d: %w", task.physical.Ref.Generation, task.physical.Ref.PartID, err))
					return false
				}
				ws.batch.DocIDs = ws.docIDs
			}
		}

		rowsScanned.Add(int64(rowCount))
		visibleRows.Add(visCount)
		granulesScanned.Add(int64(ws.batch.Granules))
		if grp != nil {
			grp.granulesAccounted.Store(true)
			grp.anyScanned.Store(true)
		} else {
			partsScanned.Add(1)
		}

		if err := fn(workerID, &ws.batch); err != nil {
			setErr(err)
			return false
		}
		return true
	}

	// When dynamic Top-K zone pruning is enabled on min/max-ordered parts,
	// pre-filter any already-pruned parts and seed the best part synchronously
	// on worker 0 so its K-th cutoff can prune remaining parts before spawning
	// the full worker pool.
	var seedWS *projectedWorkerState
	defer func() {
		releaseWorkerState(seedWS)
	}()
	if canPrePruneTopK && len(tasks) > 1 {
		if opts.TopKBound.hasActiveBound() {
			surviving := tasks[:0]
			for _, task := range tasks {
				if canPruneProjectedPartTaskByTopK(task, opts.TopKBound, zoneOrderNullsLast) {
					partsPruned.Add(1)
					granulesPruned.Add(int64(task.zoneGranules))
					continue
				}
				surviving = append(surviving, task)
			}
			tasks = surviving
		}
		if len(tasks) > 0 {
			seedLimit := 1
			if opts.SeedTopKBound && workers > 1 {
				if opts.TopKBound.hasActiveBound() {
					seedLimit = 0
				} else {
					seedLimit = 4
					if len(tasks) < seedLimit {
						seedLimit = len(tasks)
					}
				}
			}
			if seedLimit > 0 {
				ws, err := newWorkerState()
				if err != nil {
					setErr(err)
					tasks = nil
				} else {
					seedWS = ws
					for seeded := 0; seeded < seedLimit && len(tasks) > 0; seeded++ {
						if cancelFlag.Load() || ctx.Err() != nil {
							if ctx.Err() != nil {
								setErr(ctx.Err())
							}
							break
						}
						ok := processTask(0, seedWS, tasks[0])
						tasks = tasks[1:]
						if !ok || opts.TopKBound.hasActiveBound() {
							break
						}
					}
				}
			}
		}
		if !cancelFlag.Load() && ctx.Err() == nil && len(tasks) > 0 {
			if opts.TopKBound.hasActiveBound() {
				surviving := tasks[:0]
				for _, task := range tasks {
					if canPruneProjectedPartTaskByTopK(task, opts.TopKBound, zoneOrderNullsLast) {
						partsPruned.Add(1)
						granulesPruned.Add(int64(task.zoneGranules))
						continue
					}
					surviving = append(surviving, task)
				}
				tasks = surviving
			}
		}
	}

	if !cancelFlag.Load() && ctx.Err() == nil && len(tasks) > 0 {
		if workers > len(tasks) {
			workers = len(tasks)
		}
		var (
			scanPrefetcher       *columnPartLookaheadPrefetcher
			scanPrefetchSeedOnce sync.Once
		)
		if len(tasks) > 0 &&
			readIntegrity == ColumnAssetReadIntegrityCachedVerify &&
			!columnProjectedScanForceReadAtFallback.Load() &&
			!(opts.IncludeDocIDs && hasSortKey) &&
			!hasAlwaysEmptyZonePred {
			taskRefs := make([]ColumnAssetRef, len(tasks))
			for i := range tasks {
				taskRefs[i] = tasks[i].typedRef.Ref
			}
			prefetchCols := resolvedNames
			if hasAnyPreFilter {
				prefetchCols = preNames
			}
			enableStage2 := opts.TopKBound == nil &&
				(!hasNonStringZonePred || genSummary != nil) &&
				!hasStringZonePred &&
				opts.PartDictFilter == nil
			scanPrefetcher = newColumnPartLookaheadPrefetcher(
				taskRefs,
				workers,
				prefetchCols,
				len(dictModes) > 0,
				enableStage2,
				cleanRootDir,
				allowHeaderMetaCache,
			)
			if scanPrefetcher != nil && len(dictLightReqs) > 0 && len(dictModes) > 0 {
				light := make(map[string]struct{}, len(dictLightReqs))
				for colName, req := range dictLightReqs {
					if req == ProjectedDictLengthsOnly || req == ProjectedDictEmptyOnly {
						light[colName] = struct{}{}
					}
				}
				if len(light) > 0 {
					scanPrefetcher.lightDictCols = light
				}
			}
		}
		for w := 0; w < workers; w++ {
			var initialWS *projectedWorkerState
			if w == 0 && seedWS != nil {
				initialWS = seedWS
				seedWS = nil
			}
			wg.Add(1)
			go func(workerID int, ws *projectedWorkerState) {
				defer wg.Done()
				if ws == nil {
					var err error
					ws, err = newWorkerState()
					if err != nil {
						setErr(err)
						return
					}
				}
				defer releaseWorkerState(ws)

				if scanPrefetcher != nil {
					scanPrefetchSeedOnce.Do(func() {
						scanPrefetcher.seedInitial(&ws.rc)
					})
				}

				for {
					if cancelFlag.Load() || ctx.Err() != nil {
						if ctx.Err() != nil {
							setErr(ctx.Err())
						}
						return
					}
					idx := int(nextTask.Add(1) - 1)
					if idx >= len(tasks) {
						return
					}
					if scanPrefetcher != nil {
						scanPrefetcher.onTaskStart(idx, &ws.rc)
					}
					ok := processTask(workerID, ws, tasks[idx])
					if scanPrefetcher != nil {
						scanPrefetcher.onTaskDone(idx)
					}
					if !ok {
						return
					}
				}
			}(w, initialWS)
		}
		wg.Wait()
	} else if ctx.Err() != nil {
		setErr(ctx.Err())
	}

	stats := ColumnarBatchScanStats{
		RowsScanned:               rowsScanned.Load(),
		VisibleRows:               visibleRows.Load(),
		GranulesScanned:           granulesScanned.Load(),
		GranulesPruned:            granulesPruned.Load(),
		PartsTotal:                int64(totalParts),
		PartsScanned:              partsScanned.Load(),
		PartsPruned:               partsPruned.Load(),
		PreFilterPartsPruned:      preFilterPartsPruned.Load(),
		PreFilterGranulesPruned:   preFilterGranulesPruned.Load(),
		AlwaysTrueParts:           alwaysTrueParts.Load(),
		SkippedFilterOnlyColParts: skippedFilterOnlyColParts.Load(),
		DocFallbackParts:          docFallbackParts.Load(),
		DocFallbackRows:           docFallbackRows.Load(),
	}
	if firstErr != nil {
		return stats, firstErr
	}
	return stats, nil
}

const (
	maxPooledProjectedScalarElems            = 2 << 20 // 16 MiB cap for []int64 / []float64
	maxPooledProjectedBoolElems              = 4 << 20 // 4 MiB cap for []bool
	maxPooledProjectedCols                   = 32
	maxPooledProjectedReadCacheOverflowFiles = 64
)

type projectedWorkerState struct {
	rc                            columnPhysicalAssetReadCache
	rcInlineFiles                 [columnPhysicalAssetInlineReaderSlots]columnPhysicalAssetInlineReader
	rawScratch                    []byte
	physScratch                   []byte
	docIDArena                    []byte
	docIDs                        [][]byte
	visibleBuf                    []bool
	stringListBitset              []uint64
	zoneKeepBlock                 []bool
	reusePart                     typedColumnAdapterPart
	batchScratch                  typedColumnProjectedBatchScratch
	scanDst                       map[string][]int64
	scanColNames                  []string
	batch                         ProjectedColumnBatch
	zcBatch                       ProjectedColumnBatch
	zcPreBatch                    ProjectedColumnBatch
	zcPayloadCols                 []ProjectedColumnSlice
	preBatchScratch               typedColumnProjectedBatchScratch
	preScanDst                    map[string][]int64
	preScanColNames               []string
	preBatch                      ProjectedColumnBatch
	payloadBatch                  ProjectedColumnBatch
	compactScratch                []typedColumnProjectedColumnScratch
	prePhysBlocks                 []int
	preBlockGranules              []int
	preGranuleRowOffsets          []int
	preGranulePhysicalFirstRows   []int
	preKeepGranules               []bool
	finalKeepBlock                []bool
	finalGranuleRowOffsets        []int
	finalGranulePhysicalFirstRows []int
	allBlocksTrue                 []bool
	partAlwaysTrueSlice           []bool
	partDictModes                 map[string]typedColumnAdapterDictionaryMode
	skipResolved                  []bool
	skipPre                       []bool
	skipPayload                   []bool
	physSkipResolved              []bool
	physSkipPre                   []bool
	physSkipPayload               []bool
	skipUnion                     []bool
	blockVerifier                 columnPartBlockVerifyState
	payloadPrefetch               projectedPayloadAdaptivePrefetcher
}

var projectedWorkerStatePool = sync.Pool{
	New: func() any {
		return &projectedWorkerState{}
	},
}

func resetPooledColumnScratchSlice(cols []typedColumnProjectedColumnScratch) []typedColumnProjectedColumnScratch {
	if len(cols) > maxPooledProjectedCols {
		return nil
	}
	for i := range cols {
		c := &cols[i]
		if cap(c.int64s) > maxPooledProjectedScalarElems {
			c.int64s = nil
		} else {
			c.int64s = c.int64s[:0]
		}
		if cap(c.uint32s) > maxPooledProjectedScalarElems*2 {
			c.uint32s = nil
		} else {
			c.uint32s = c.uint32s[:0]
		}
		if cap(c.float64s) > maxPooledProjectedScalarElems {
			c.float64s = nil
		} else {
			c.float64s = c.float64s[:0]
		}
		if cap(c.bools) > maxPooledProjectedBoolElems {
			c.bools = nil
		} else {
			c.bools = c.bools[:0]
		}
		if cap(c.valid) > maxPooledProjectedBoolElems {
			c.valid = nil
		} else {
			c.valid = c.valid[:0]
		}
		if cap(c.missing) > maxPooledProjectedBoolElems {
			c.missing = nil
		} else {
			c.missing = c.missing[:0]
		}
		// Never retain pointer-bearing or dictionary slices across queries.
		c.strings = nil
		c.bytes = nil
		c.dict = nil
		c.dictBytes = nil
		c.dictArena = nil
		c.dictOffsets = nil
	}
	return cols
}

func resetPooledBatchScratch(s *typedColumnProjectedBatchScratch) {
	s.cols = resetPooledColumnScratchSlice(s.cols)
	clear(s.zcCols)
	s.zcCols = s.zcCols[:0]
	clear(s.zcPartCols)
	s.zcPartCols = s.zcPartCols[:0]
	clear(s.zcPartColEntries)
	if cap(s.zcPartColEntries) > maxPooledProjectedCols*4 {
		s.zcPartColEntries = nil
	} else {
		s.zcPartColEntries = s.zcPartColEntries[:0]
	}
	s.zcColIDs = s.zcColIDs[:0]
	s.zcAlwaysTrueBuf = s.zcAlwaysTrueBuf[:0]
	if cap(s.i64Scratch) > maxPooledProjectedScalarElems {
		s.i64Scratch = nil
	} else {
		s.i64Scratch = s.i64Scratch[:0]
	}
	if cap(s.u32Scratch) > maxPooledProjectedScalarElems {
		s.u32Scratch = nil
	} else {
		s.u32Scratch = s.u32Scratch[:0]
	}
	if cap(s.f32Scratch) > maxPooledProjectedScalarElems {
		s.f32Scratch = nil
	} else {
		s.f32Scratch = s.f32Scratch[:0]
	}
	if cap(s.f64Scratch) > maxPooledProjectedScalarElems {
		s.f64Scratch = nil
	} else {
		s.f64Scratch = s.f64Scratch[:0]
	}
	if cap(s.boolScratch) > maxPooledProjectedBoolElems {
		s.boolScratch = nil
	} else {
		s.boolScratch = s.boolScratch[:0]
	}
	if cap(s.nullScratch) > maxPooledProjectedBoolElems {
		s.nullScratch = nil
	} else {
		s.nullScratch = s.nullScratch[:0]
	}
	if cap(s.defScratch) > maxPooledProjectedBoolElems {
		s.defScratch = nil
	} else {
		s.defScratch = s.defScratch[:0]
	}
	s.skipStringDict = false
	s.skipDictBytes = false
	s.populateDictRuneLens = false
	s.populateDictHashes = false
	s.acceptDictCodesU32 = false
	s.batchHasBorrowedSlices = false
}

func acquireProjectedWorkerState(
	rc columnPhysicalAssetReadCache,
	scanCap int,
	resolvedLen int,
	preLen int,
	payloadLen int,
	needZCBatch bool,
	hasAnyPreFilter bool,
	hasPreFilterGranule bool,
	skipStringDict bool,
	skipDictBytes bool,
	populateDictRuneLens bool,
	populateDictHashes bool,
	acceptDictCodesU32 bool,
) *projectedWorkerState {
	ws := projectedWorkerStatePool.Get().(*projectedWorkerState)
	prevFiles := ws.rc.files
	prevFilesPeak := ws.rc.filesPeakLen
	clear(ws.rcInlineFiles[:])
	ws.rc = rc
	if ws.rc.inlineFiles == nil {
		ws.rc.inlineFiles = &ws.rcInlineFiles
	}
	if len(prevFiles) == 0 && rc.files == nil {
		ws.rc.files = prevFiles
		ws.rc.filesPeakLen = prevFilesPeak
	}
	if ws.scanDst == nil {
		ws.scanDst = make(map[string][]int64, scanCap)
	}
	if cap(ws.batch.Columns) < resolvedLen {
		ws.batch.Columns = make([]ProjectedColumnSlice, resolvedLen)
	} else {
		ws.batch.Columns = ws.batch.Columns[:resolvedLen]
		clear(ws.batch.Columns)
	}
	ws.batchScratch.skipStringDict = skipStringDict
	ws.batchScratch.skipDictBytes = skipDictBytes
	ws.batchScratch.populateDictRuneLens = populateDictRuneLens
	ws.batchScratch.populateDictHashes = populateDictHashes
	ws.batchScratch.acceptDictCodesU32 = acceptDictCodesU32
	ws.batchScratch.batchHasBorrowedSlices = false
	if needZCBatch || hasPreFilterGranule {
		if cap(ws.zcBatch.Columns) < resolvedLen {
			ws.zcBatch.Columns = make([]ProjectedColumnSlice, resolvedLen)
		} else {
			ws.zcBatch.Columns = ws.zcBatch.Columns[:resolvedLen]
			clear(ws.zcBatch.Columns)
		}
	}
	if hasAnyPreFilter {
		ws.preBatchScratch.skipStringDict = skipStringDict
		ws.preBatchScratch.skipDictBytes = skipDictBytes
		ws.preBatchScratch.populateDictRuneLens = populateDictRuneLens
		ws.preBatchScratch.populateDictHashes = populateDictHashes
		ws.preBatchScratch.acceptDictCodesU32 = acceptDictCodesU32
		ws.preBatchScratch.batchHasBorrowedSlices = false
		if ws.preScanDst == nil {
			ws.preScanDst = make(map[string][]int64, preLen)
		}
		if cap(ws.preBatch.Columns) < preLen {
			ws.preBatch.Columns = make([]ProjectedColumnSlice, preLen)
		} else {
			ws.preBatch.Columns = ws.preBatch.Columns[:preLen]
			clear(ws.preBatch.Columns)
		}
		if cap(ws.payloadBatch.Columns) < payloadLen {
			ws.payloadBatch.Columns = make([]ProjectedColumnSlice, payloadLen)
		} else {
			ws.payloadBatch.Columns = ws.payloadBatch.Columns[:payloadLen]
			clear(ws.payloadBatch.Columns)
		}
	}
	return ws
}

func retainProjectedWorkerReadCache(rc *columnPhysicalAssetReadCache) columnPhysicalAssetReadCache {
	if rc == nil || rc.files == nil || len(rc.files) != 0 {
		return columnPhysicalAssetReadCache{}
	}
	peakFiles := max(len(rc.files), rc.filesPeakLen)
	if peakFiles > maxPooledProjectedReadCacheOverflowFiles {
		return columnPhysicalAssetReadCache{}
	}
	return columnPhysicalAssetReadCache{
		files:        rc.files,
		filesPeakLen: peakFiles,
	}
}

func releaseProjectedWorkerState(ws *projectedWorkerState) {
	if ws == nil {
		return
	}
	ws.rc = retainProjectedWorkerReadCache(&ws.rc)
	clear(ws.rcInlineFiles[:])
	ws.blockVerifier.resetForPool()
	ws.payloadPrefetch.resetForPool()
	// Never retain mmap views or scratch from read cache across queries.
	ws.rawScratch = nil
	ws.physScratch = nil
	ws.docIDArena = nil
	ws.docIDs = nil
	ws.reusePart = typedColumnAdapterPart{}
	if cap(ws.visibleBuf) > maxPooledProjectedBoolElems {
		ws.visibleBuf = nil
	} else {
		ws.visibleBuf = ws.visibleBuf[:0]
	}
	if cap(ws.stringListBitset) > 4096 {
		ws.stringListBitset = nil
	} else {
		ws.stringListBitset = ws.stringListBitset[:0]
	}
	clear(ws.batch.Columns)
	ws.batch.Visible = nil
	ws.batch.DocIDs = nil
	ws.batch.GranuleRowOffsets = nil
	ws.batch.GranulePhysicalFirstRows = nil
	ws.batch.ZonePredicates = nil
	ws.batch.AlwaysTrueZoneMask = 0
	ws.batch.AlwaysTrueZonePreds = nil
	clear(ws.zcBatch.Columns)
	ws.zcBatch.Visible = nil
	ws.zcBatch.DocIDs = nil
	ws.zcBatch.GranuleRowOffsets = nil
	ws.zcBatch.GranulePhysicalFirstRows = nil
	ws.zcBatch.ZonePredicates = nil
	ws.zcBatch.AlwaysTrueZoneMask = 0
	ws.zcBatch.AlwaysTrueZonePreds = nil
	clear(ws.zcPreBatch.Columns)
	ws.zcPreBatch.Visible = nil
	ws.zcPreBatch.DocIDs = nil
	ws.zcPreBatch.GranuleRowOffsets = nil
	ws.zcPreBatch.GranulePhysicalFirstRows = nil
	ws.zcPreBatch.ZonePredicates = nil
	ws.zcPreBatch.AlwaysTrueZoneMask = 0
	ws.zcPreBatch.AlwaysTrueZonePreds = nil
	clear(ws.zcPayloadCols)
	clear(ws.preBatch.Columns)
	ws.preBatch.Visible = nil
	ws.preBatch.DocIDs = nil
	ws.preBatch.GranuleRowOffsets = nil
	ws.preBatch.GranulePhysicalFirstRows = nil
	ws.preBatch.ZonePredicates = nil
	ws.preBatch.AlwaysTrueZoneMask = 0
	ws.preBatch.AlwaysTrueZonePreds = nil
	clear(ws.payloadBatch.Columns)
	ws.payloadBatch.Visible = nil
	ws.payloadBatch.DocIDs = nil
	ws.payloadBatch.GranuleRowOffsets = nil
	ws.payloadBatch.GranulePhysicalFirstRows = nil
	ws.payloadBatch.ZonePredicates = nil
	ws.payloadBatch.AlwaysTrueZoneMask = 0
	ws.payloadBatch.AlwaysTrueZonePreds = nil
	clear(ws.scanDst)
	clear(ws.preScanDst)
	ws.scanColNames = ws.scanColNames[:0]
	ws.preScanColNames = ws.preScanColNames[:0]
	resetPooledBatchScratch(&ws.batchScratch)
	resetPooledBatchScratch(&ws.preBatchScratch)
	ws.compactScratch = resetPooledColumnScratchSlice(ws.compactScratch)
	ws.zoneKeepBlock = ws.zoneKeepBlock[:0]
	ws.prePhysBlocks = ws.prePhysBlocks[:0]
	ws.preBlockGranules = ws.preBlockGranules[:0]
	ws.preGranuleRowOffsets = ws.preGranuleRowOffsets[:0]
	ws.preGranulePhysicalFirstRows = ws.preGranulePhysicalFirstRows[:0]
	ws.preKeepGranules = ws.preKeepGranules[:0]
	ws.finalKeepBlock = ws.finalKeepBlock[:0]
	ws.finalGranuleRowOffsets = ws.finalGranuleRowOffsets[:0]
	ws.finalGranulePhysicalFirstRows = ws.finalGranulePhysicalFirstRows[:0]
	ws.allBlocksTrue = ws.allBlocksTrue[:0]
	ws.partAlwaysTrueSlice = ws.partAlwaysTrueSlice[:0]
	clear(ws.partDictModes)
	ws.skipResolved = ws.skipResolved[:0]
	ws.skipPre = ws.skipPre[:0]
	ws.skipPayload = ws.skipPayload[:0]
	ws.physSkipResolved = ws.physSkipResolved[:0]
	ws.physSkipPre = ws.physSkipPre[:0]
	ws.physSkipPayload = ws.physSkipPayload[:0]
	ws.skipUnion = ws.skipUnion[:0]
	projectedWorkerStatePool.Put(ws)
}

func sliceProjectedColumnRange(src ProjectedColumnSlice, start, end int) ProjectedColumnSlice {
	dst := src
	if src.Int64s != nil {
		dst.Int64s = src.Int64s[start:end]
	}
	if src.Float64s != nil {
		dst.Float64s = src.Float64s[start:end]
	}
	if src.Bools != nil {
		dst.Bools = src.Bools[start:end]
	}
	if src.Strings != nil {
		dst.Strings = src.Strings[start:end]
	}
	if src.Bytes != nil {
		dst.Bytes = src.Bytes[start:end]
	}
	if src.DictCodes != nil {
		dst.DictCodes = src.DictCodes[start:end]
	}
	if src.DictCodesU32 != nil {
		dst.DictCodesU32 = src.DictCodesU32[start:end]
	}
	if src.Valid != nil {
		dst.Valid = src.Valid[start:end]
	}
	if src.Missing != nil {
		dst.Missing = src.Missing[start:end]
	}
	return dst
}

// compactProjectedColumnSlice narrows a prefilter-decoded ProjectedColumnSlice
// to only the granules marked true in keepGranules without mutating src.
// When the kept granules form a single contiguous run (including keptCount == 1),
// it sub-slices src directly with zero copies and zero allocations.
func compactProjectedColumnSlice(
	src ProjectedColumnSlice,
	granuleRowOffsets []int,
	keepGranules []bool,
	keptCount int,
	totalKeptRows int,
	scratch *typedColumnProjectedColumnScratch,
) ProjectedColumnSlice {
	firstG, lastG := -1, -1
	for g, keep := range keepGranules {
		if !keep {
			continue
		}
		if firstG < 0 {
			firstG = g
		}
		lastG = g
	}
	if firstG >= 0 && lastG-firstG+1 == keptCount {
		return sliceProjectedColumnRange(src, granuleRowOffsets[firstG], granuleRowOffsets[lastG+1])
	}
	dst := src
	if src.Int64s != nil {
		buf := scratch.int64s
		if cap(buf) < totalKeptRows {
			buf = make([]int64, totalKeptRows)
		} else {
			buf = buf[:totalKeptRows]
		}
		off := 0
		for g, keep := range keepGranules {
			if !keep {
				continue
			}
			start, end := granuleRowOffsets[g], granuleRowOffsets[g+1]
			off += copy(buf[off:], src.Int64s[start:end])
		}
		scratch.int64s = buf
		dst.Int64s = buf
	}
	if src.DictCodes != nil {
		buf := scratch.int64s
		if cap(buf) < totalKeptRows {
			buf = make([]int64, totalKeptRows)
		} else {
			buf = buf[:totalKeptRows]
		}
		off := 0
		for g, keep := range keepGranules {
			if !keep {
				continue
			}
			start, end := granuleRowOffsets[g], granuleRowOffsets[g+1]
			off += copy(buf[off:], src.DictCodes[start:end])
		}
		scratch.int64s = buf
		dst.DictCodes = buf
	}
	if src.DictCodesU32 != nil {
		buf := scratch.uint32s
		if cap(buf) < totalKeptRows {
			buf = make([]uint32, totalKeptRows)
		} else {
			buf = buf[:totalKeptRows]
		}
		off := 0
		for g, keep := range keepGranules {
			if !keep {
				continue
			}
			start, end := granuleRowOffsets[g], granuleRowOffsets[g+1]
			off += copy(buf[off:], src.DictCodesU32[start:end])
		}
		scratch.uint32s = buf
		dst.DictCodesU32 = buf
	}
	if src.Float64s != nil {
		buf := scratch.float64s
		if cap(buf) < totalKeptRows {
			buf = make([]float64, totalKeptRows)
		} else {
			buf = buf[:totalKeptRows]
		}
		off := 0
		for g, keep := range keepGranules {
			if !keep {
				continue
			}
			start, end := granuleRowOffsets[g], granuleRowOffsets[g+1]
			off += copy(buf[off:], src.Float64s[start:end])
		}
		scratch.float64s = buf
		dst.Float64s = buf
	}
	if src.Bools != nil {
		buf := scratch.bools
		if cap(buf) < totalKeptRows {
			buf = make([]bool, totalKeptRows)
		} else {
			buf = buf[:totalKeptRows]
		}
		off := 0
		for g, keep := range keepGranules {
			if !keep {
				continue
			}
			start, end := granuleRowOffsets[g], granuleRowOffsets[g+1]
			off += copy(buf[off:], src.Bools[start:end])
		}
		scratch.bools = buf
		dst.Bools = buf
	}
	if src.Strings != nil {
		buf := scratch.strings
		if cap(buf) < totalKeptRows {
			buf = make([]string, totalKeptRows)
		} else {
			buf = buf[:totalKeptRows]
		}
		off := 0
		for g, keep := range keepGranules {
			if !keep {
				continue
			}
			start, end := granuleRowOffsets[g], granuleRowOffsets[g+1]
			off += copy(buf[off:], src.Strings[start:end])
		}
		scratch.strings = buf
		dst.Strings = buf
	}
	if src.Bytes != nil {
		buf := scratch.bytes
		if cap(buf) < totalKeptRows {
			buf = make([][]byte, totalKeptRows)
		} else {
			buf = buf[:totalKeptRows]
		}
		off := 0
		for g, keep := range keepGranules {
			if !keep {
				continue
			}
			start, end := granuleRowOffsets[g], granuleRowOffsets[g+1]
			off += copy(buf[off:], src.Bytes[start:end])
		}
		scratch.bytes = buf
		dst.Bytes = buf
	}
	if src.Valid != nil {
		buf := scratch.valid
		if cap(buf) < totalKeptRows {
			buf = make([]bool, totalKeptRows)
		} else {
			buf = buf[:totalKeptRows]
		}
		off := 0
		for g, keep := range keepGranules {
			if !keep {
				continue
			}
			start, end := granuleRowOffsets[g], granuleRowOffsets[g+1]
			off += copy(buf[off:], src.Valid[start:end])
		}
		scratch.valid = buf
		dst.Valid = buf
	}
	if src.Missing != nil {
		buf := scratch.missing
		if cap(buf) < totalKeptRows {
			buf = make([]bool, totalKeptRows)
		} else {
			buf = buf[:totalKeptRows]
		}
		off := 0
		for g, keep := range keepGranules {
			if !keep {
				continue
			}
			start, end := granuleRowOffsets[g], granuleRowOffsets[g+1]
			off += copy(buf[off:], src.Missing[start:end])
		}
		scratch.missing = buf
		dst.Missing = buf
	}
	return dst
}

const (
	projectedScanMinSplitGranules      = 4
	projectedScanMinGranulesPerSubTask = 2
)

type projectedScanPartGroupState struct {
	metaMu             sync.Mutex
	metaAdvised        atomic.Bool
	preDataAdvised     atomic.Bool
	dataAdvised        atomic.Bool
	payloadDictAdvised atomic.Bool
	remainingSubTasks  atomic.Int32
	partPruned         atomic.Bool
	partEmptyVis       atomic.Bool
	fallbackClaimed    atomic.Bool
	anyScanned         atomic.Bool
	anyPreFilterPruned atomic.Bool
	granulesAccounted  atomic.Bool
	anyAlwaysTrue      atomic.Bool
	skippedFilterCols  atomic.Int64
	partGranules       atomic.Int64
	zeroVisReported    atomic.Bool
}

type projectedScanPartTask struct {
	partIdx      int
	physical     columnManifestAssetRefForScan
	typedRef     columnManifestAssetRefForScan
	blockStart   int
	blockEnd     int
	group        *projectedScanPartGroupState
	hasZoneStats bool
	zoneIsString bool
	zoneHasRange bool
	zoneAllNull  bool
	zoneHasNull  bool
	zoneMin      int64
	zoneMax      int64
	zoneMinStr   string
	zoneMaxStr   string
	zoneGranules int
}

func estimateProjectedScanPartGranules(task projectedScanPartTask, allowHeaderMetaCache bool, cleanRootDir string, defaultGranuleRows int) int {
	if allowHeaderMetaCache && cleanRootDir != "" {
		if hk, ok := columnPartHeaderCacheKeyForCleanRoot(cleanRootDir, task.typedRef.Ref); ok {
			if snap, hit := globalColumnPartHeaderCache.get(hk); hit {
				if g := columnPartImageGranuleCount(snap.imageHeader); g > 0 {
					return g
				}
			}
		}
	}
	rows := task.typedRef.Rows
	if rows <= 0 {
		rows = task.physical.Rows
	}
	if rows <= 0 {
		return 0
	}
	if defaultGranuleRows <= 0 {
		defaultGranuleRows = 8192
	}
	return (rows + defaultGranuleRows - 1) / defaultGranuleRows
}

func expandProjectedScanTasksForIntraPartParallelism(
	tasks []projectedScanPartTask,
	requestedWorkers int,
	allowHeaderMetaCache bool,
	cleanRootDir string,
) []projectedScanPartTask {
	targetTasks := requestedWorkers * 2
	if requestedWorkers <= 1 || len(tasks) == 0 || len(tasks) >= targetTasks {
		return tasks
	}

	defaultGranuleRows := typedColumnDefaultRowsPerGranule()
	if defaultGranuleRows <= 0 {
		defaultGranuleRows = 8192
	}

	var (
		estGranulesStack   [64]int
		maxSlicesStack     [64]int
		slicesPerPartStack [64]int
		estGranules        []int
		maxSlices          []int
		slicesPerPart      []int
	)
	if len(tasks) <= len(estGranulesStack) {
		estGranules = estGranulesStack[:len(tasks)]
		maxSlices = maxSlicesStack[:len(tasks)]
		slicesPerPart = slicesPerPartStack[:len(tasks)]
	} else {
		estGranules = make([]int, len(tasks))
		maxSlices = make([]int, len(tasks))
		slicesPerPart = make([]int, len(tasks))
	}
	totalEligibleGranules := 0
	ineligibleParts := 0
	eligibleParts := 0
	for i, task := range tasks {
		g := estimateProjectedScanPartGranules(task, allowHeaderMetaCache, cleanRootDir, defaultGranuleRows)
		estGranules[i] = g
		if g >= projectedScanMinSplitGranules {
			ms := g / projectedScanMinGranulesPerSubTask
			if ms >= 2 {
				maxSlices[i] = ms
				totalEligibleGranules += g
				eligibleParts++
				continue
			}
		}
		maxSlices[i] = 1
		ineligibleParts++
	}
	if eligibleParts == 0 || totalEligibleGranules == 0 {
		return tasks
	}

	eligibleBudget := targetTasks - ineligibleParts
	if eligibleBudget <= eligibleParts {
		return tasks
	}

	totalAllocated := 0
	for i := range tasks {
		if maxSlices[i] <= 1 {
			slicesPerPart[i] = 1
			continue
		}
		want := int((int64(eligibleBudget)*int64(estGranules[i]) + int64(totalEligibleGranules)/2) / int64(totalEligibleGranules))
		if want < 1 {
			want = 1
		}
		if want > maxSlices[i] {
			want = maxSlices[i]
		}
		slicesPerPart[i] = want
		totalAllocated += want
	}

	for totalAllocated < eligibleBudget {
		bestIdx := -1
		for i := range tasks {
			if slicesPerPart[i] >= maxSlices[i] {
				continue
			}
			if bestIdx < 0 || int64(estGranules[i])*int64(slicesPerPart[bestIdx]) > int64(estGranules[bestIdx])*int64(slicesPerPart[i]) {
				bestIdx = i
			}
		}
		if bestIdx < 0 {
			break
		}
		slicesPerPart[bestIdx]++
		totalAllocated++
	}
	for totalAllocated > eligibleBudget {
		worstIdx := -1
		for i := range tasks {
			if maxSlices[i] <= 1 || slicesPerPart[i] <= 1 {
				continue
			}
			if worstIdx < 0 || int64(estGranules[i])*int64(slicesPerPart[worstIdx]) < int64(estGranules[worstIdx])*int64(slicesPerPart[i]) {
				worstIdx = i
			}
		}
		if worstIdx < 0 {
			break
		}
		slicesPerPart[worstIdx]--
		totalAllocated--
	}

	totalTasks := ineligibleParts + totalAllocated
	if totalTasks <= len(tasks) {
		return tasks
	}

	splitGroupCount := 0
	for i := range tasks {
		if slicesPerPart[i] > 1 {
			splitGroupCount++
		}
	}
	groups := make([]projectedScanPartGroupState, splitGroupCount)
	groupIdx := 0

	expanded := make([]projectedScanPartTask, 0, totalTasks)
	for i, task := range tasks {
		k := slicesPerPart[i]
		if k <= 1 {
			expanded = append(expanded, task)
			continue
		}
		gTotal := estGranules[i]
		grp := &groups[groupIdx]
		groupIdx++
		grp.remainingSubTasks.Store(int32(k))
		for s := 0; s < k; s++ {
			bStart := (s * gTotal) / k
			bEnd := ((s + 1) * gTotal) / k
			if s == k-1 {
				// 0 sentinel scans through numBlocks so trailing blocks are never missed
				// even if actual block count exceeds estimated granules.
				bEnd = 0
			}
			sub := task
			sub.blockStart = bStart
			sub.blockEnd = bEnd
			sub.group = grp
			expanded = append(expanded, sub)
		}
	}
	return expanded
}

func columnPartImageGranuleCount(img typedcolumn.ColumnPartImage) int {
	for _, sec := range img.Sections {
		if sec.Granules > 0 {
			return sec.Granules
		}
	}
	return 0
}

func applyPartTaskZoneStats(task *projectedScanPartTask, img typedcolumn.ColumnPartImage, partStats typedcolumn.ColumnPartStats, colName string) bool {
	st, ok := partStats.Int64Column(colName)
	if !ok {
		return false
	}
	rows := img.Rows
	if st.Count > 0 {
		rows = st.Count
	}
	task.hasZoneStats = true
	task.zoneIsString = false
	task.zoneHasRange = st.HasMinMax
	task.zoneAllNull = st.ValueCount == 0
	task.zoneHasNull = st.NullCount > 0 || st.ValueCount < rows
	task.zoneMin = st.Min
	task.zoneMax = st.Max
	task.zoneGranules = columnPartImageGranuleCount(img)
	return true
}

type projectedPartZoneSummary struct {
	isString bool
	hasRange bool
	allNull  bool
	hasNull  bool
	minVal   int64
	maxVal   int64
	minStr   string
	maxStr   string
	granules int
}

type projectedPartNullableZoneCacheKey struct {
	partKey columnPartHeaderCacheKey
	colName string
}

var projectedPartNullableZoneCache = struct {
	mu      sync.RWMutex
	entries map[projectedPartNullableZoneCacheKey]projectedPartZoneSummary
}{
	entries: make(map[projectedPartNullableZoneCacheKey]projectedPartZoneSummary, 256),
}

const maxProjectedPartNullableZoneCacheEntries = 4096

func lookupProjectedPartNullableZoneSummary(key projectedPartNullableZoneCacheKey) (projectedPartZoneSummary, bool) {
	projectedPartNullableZoneCache.mu.RLock()
	v, ok := projectedPartNullableZoneCache.entries[key]
	projectedPartNullableZoneCache.mu.RUnlock()
	return v, ok
}

func storeProjectedPartNullableZoneSummary(key projectedPartNullableZoneCacheKey, v projectedPartZoneSummary) {
	projectedPartNullableZoneCache.mu.Lock()
	if len(projectedPartNullableZoneCache.entries) >= maxProjectedPartNullableZoneCacheEntries {
		clear(projectedPartNullableZoneCache.entries)
	}
	projectedPartNullableZoneCache.entries[key] = v
	projectedPartNullableZoneCache.mu.Unlock()
}

func extractNullableInt64ZoneSummaryFromColumnPart(cp *typedcolumn.ColumnPart, img typedcolumn.ColumnPartImage, colName string) (projectedPartZoneSummary, bool) {
	if cp == nil {
		return projectedPartZoneSummary{}, false
	}
	col, ok := cp.Columns[colName]
	if !ok || len(col.Blocks) == 0 || col.Definition.StatsDisabled {
		return projectedPartZoneSummary{}, false
	}
	allNonNullHave := true
	hasAnyMinMax := false
	var minV, maxV int64
	totalRows := 0
	nullOrMissing := 0
	for _, blk := range col.Blocks {
		g := blk.Granule
		totalRows += g.Rows
		// Both explicit NULLs (NullCount) and omitted/missing values
		// (DefaultCount) sort as NULL/Missing in CompareForSort, so both
		// must be tracked to keep NULLS FIRST/LAST pruning exact.
		blockNullOrMissing := g.NullCount + g.DefaultCount
		nullOrMissing += blockNullOrMissing
		if !g.HasMinMax {
			if blockNullOrMissing < g.Rows {
				allNonNullHave = false
			}
			continue
		}
		if !hasAnyMinMax {
			minV = g.Min
			maxV = g.Max
			hasAnyMinMax = true
		} else {
			if g.Min < minV {
				minV = g.Min
			}
			if g.Max > maxV {
				maxV = g.Max
			}
		}
	}
	granules := len(cp.Descriptor.Granules)
	if granules == 0 {
		granules = columnPartImageGranuleCount(img)
	}
	return projectedPartZoneSummary{
		hasRange: allNonNullHave && hasAnyMinMax,
		allNull:  totalRows == 0 || nullOrMissing >= totalRows,
		hasNull:  nullOrMissing > 0,
		minVal:   minV,
		maxVal:   maxV,
		granules: granules,
	}, true
}

func extractNullableStringZoneSummaryFromColumnPart(
	cp *typedcolumn.ColumnPart,
	img typedcolumn.ColumnPartImage,
	colName string,
	sv columnMetaStringMinMax,
) (projectedPartZoneSummary, bool) {
	if cp == nil {
		return projectedPartZoneSummary{}, false
	}
	col, ok := cp.Columns[colName]
	if !ok {
		return projectedPartZoneSummary{}, false
	}
	if len(col.Blocks) == 0 {
		if img.Rows != 0 {
			return projectedPartZoneSummary{}, false
		}
		return projectedPartZoneSummary{
			isString: true,
			hasRange: false,
			allNull:  true,
			hasNull:  false,
			granules: 0,
		}, true
	}
	totalRows := 0
	nullOrMissing := 0
	for _, blk := range col.Blocks {
		g := blk.Granule
		totalRows += g.Rows
		nullOrMissing += g.NullCount + g.DefaultCount
	}
	granules := len(cp.Descriptor.Granules)
	if granules == 0 {
		granules = columnPartImageGranuleCount(img)
	}
	allNull := totalRows == 0 || nullOrMissing >= totalRows
	hasNull := nullOrMissing > 0
	hasRange := !allNull && sv.found && sv.hasValue
	return projectedPartZoneSummary{
		isString: true,
		hasRange: hasRange,
		allNull:  allNull,
		hasNull:  hasNull,
		minStr:   sv.minStr,
		maxStr:   sv.maxStr,
		granules: granules,
	}, true
}

func applyPartTaskZoneSummary(task *projectedScanPartTask, s projectedPartZoneSummary) {
	task.hasZoneStats = true
	task.zoneIsString = s.isString
	task.zoneHasRange = s.hasRange
	task.zoneAllNull = s.allNull
	task.zoneHasNull = s.hasNull
	task.zoneMin = s.minVal
	task.zoneMax = s.maxVal
	task.zoneMinStr = s.minStr
	task.zoneMaxStr = s.maxStr
	task.zoneGranules = s.granules
}

func canPruneProjectedPartTaskByTopK(task projectedScanPartTask, topKBound *ColumnTopKBound, nullsLast bool) bool {
	if topKBound == nil || !task.hasZoneStats {
		return false
	}
	if task.zoneIsString {
		if !topKBound.IsString {
			return false
		}
		boundStr, active := topKBound.StringCutoff()
		if !active {
			return false
		}
		if !nullsLast {
			// NULLS FIRST: never prune any part that could contain NULL or Missing rows.
			if task.zoneHasNull || !task.zoneHasRange {
				return false
			}
		} else {
			// NULLS LAST: an active string bound means K non-null entries are already
			// known, so an all-NULL/Missing part can never enter Top-K.
			if task.zoneAllNull {
				return true
			}
			if !task.zoneHasRange {
				return false
			}
		}
		if topKBound.Desc {
			return task.zoneMaxStr < boundStr
		}
		return task.zoneMinStr > boundStr
	}
	if topKBound.IsString {
		return false
	}
	boundVal, active := topKBound.Current()
	if !active {
		return false
	}
	if !nullsLast {
		// NULLS FIRST: never prune any part that could contain NULL or Missing rows.
		if task.zoneHasNull || !task.zoneHasRange {
			return false
		}
	} else {
		// NULLS LAST: an active int64 bound means K non-null entries are already
		// known, so an all-NULL/Missing part can never enter Top-K.
		if task.zoneAllNull {
			return true
		}
		if !task.zoneHasRange {
			return false
		}
	}
	if topKBound.Desc {
		return task.zoneMax < boundVal
	}
	return task.zoneMin > boundVal
}

func projectedPartTaskOrderTier(task projectedScanPartTask, nullsLast bool) int {
	if !task.hasZoneStats {
		return 0
	}
	if !nullsLast {
		if task.zoneHasNull || !task.zoneHasRange {
			return 0
		}
		return 1
	}
	if task.zoneAllNull {
		return 2
	}
	if !task.zoneHasRange {
		return 0
	}
	return 1
}

func populateAndOrderProjectedPartTasksByZone(
	ctx context.Context,
	view columnPhysicalScanSnapshotView,
	readIntegrity ColumnAssetReadIntegrity,
	headerCacheable bool,
	tasks []projectedScanPartTask,
	colName string,
	isString bool,
	nullable bool,
	desc bool,
	nullsLast bool,
	workers int,
	genSummary *ColumnGenerationSummary,
) error {
	var (
		warmRC    columnPhysicalAssetReadCache
		hasWarmRC bool
	)
	var coldIndices []int
	for i := range tasks {
		if genSummary != nil {
			if partSum, ok := genSummary.partByRef(tasks[i].typedRef.Ref); ok && applyPartTaskZoneSummaryFromGenSummary(&tasks[i], genSummary, partSum, colName, isString) {
				continue
			}
		}
		if headerCacheable {
			if !isString && !hasWarmRC {
				if rc, rcErr := newColumnPhysicalAssetReadCacheForView(view, readIntegrity); rcErr == nil {
					rc.returnViews = true
					warmRC = rc
					hasWarmRC = true
					defer func() { _ = warmRC.close() }()
				}
			}
			if isString {
				if nullable {
					if key, ok := columnPartHeaderCacheKeyForRef(view.ColumnAssetRootDir, tasks[i].typedRef.Ref); ok {
						if s, sHit := lookupProjectedPartNullableZoneSummary(projectedPartNullableZoneCacheKey{partKey: key, colName: colName}); sHit && s.isString {
							applyPartTaskZoneSummary(&tasks[i], s)
							continue
						}
					}
				} else {
					if key, ok := columnMetaStringMinMaxCacheKeyForRef(view.ColumnAssetRootDir, tasks[i].typedRef.Ref, colName); ok {
						if cv, hit := globalColumnMetaStringMinMaxCache.get(key); hit {
							granules := cv.granules
							if granules == 0 && cv.rows > 0 {
								if hKey, hOK := columnPartHeaderCacheKeyForRef(view.ColumnAssetRootDir, tasks[i].typedRef.Ref); hOK {
									if snap, hHit := globalColumnPartHeaderCache.get(hKey); hHit {
										granules = columnPartImageGranuleCount(snap.imageHeader)
									}
								}
							}
							if cv.rows == 0 {
								applyPartTaskZoneSummary(&tasks[i], projectedPartZoneSummary{
									isString: true,
									allNull:  true,
									granules: granules,
								})
								continue
							}
							if cv.found && cv.hasValue {
								applyPartTaskZoneSummary(&tasks[i], projectedPartZoneSummary{
									isString: true,
									hasRange: true,
									minStr:   cv.minStr,
									maxStr:   cv.maxStr,
									granules: granules,
								})
								continue
							}
							if cv.found {
								// Known part with no non-null values in dictionary; leave conservative.
								continue
							}
						}
					}
				}
			} else {
				if key, ok := columnPartHeaderCacheKeyForRef(view.ColumnAssetRootDir, tasks[i].typedRef.Ref); ok {
					if snap, hit := globalColumnPartHeaderCache.get(key); hit && snap.statsParsed {
						statsTrusted := !hasWarmRC || !warmRC.verifyChecksum
						if !statsTrusted && hasWarmRC {
							poolIdent, fullVerif, metaVerif, idErr := warmRC.verifiedPersistentPoolIdentity(tasks[i].typedRef.Ref)
							if idErr == nil && (fullVerif || metaVerif) && snap.statsVerif.verifiedForPersistentPool(warmRC.rootDir, tasks[i].typedRef.Ref, poolIdent, fullVerif) {
								statsTrusted = true
							}
						}
						if statsTrusted {
							if snap.hasIntStats && applyPartTaskZoneStats(&tasks[i], snap.imageHeader, snap.partStats, colName) {
								continue
							}
							if s, sHit := lookupProjectedPartNullableZoneSummary(projectedPartNullableZoneCacheKey{partKey: key, colName: colName}); sHit && !s.isString {
								applyPartTaskZoneSummary(&tasks[i], s)
								continue
							}
						}
					}
				}
			}
		}
		coldIndices = append(coldIndices, i)
	}

	if len(coldIndices) > 0 {
		loadOneCold := func(rc *columnPhysicalAssetReadCache, metaWS *columnMetaWorkerScratch, wantIdx map[string]int, rawScratch []byte, taskIdx int) ([]byte, error) {
			ref := tasks[taskIdx].typedRef.Ref
			pview, usedLazy, lazyErr := rc.acquireProjectedMappedView(ref)
			if lazyErr != nil {
				return rawScratch, fmt.Errorf("collections: columnar zone stats read generation=%d part_id=%d: %w", ref.Generation, ref.PartID, lazyErr)
			}
			var (
				raw              []byte
				lc               *columnPartLayoutChecksums
				lazyHeaderImg    typedcolumn.ColumnPartImage
				hasLazyHeaderImg bool
			)
			if usedLazy {
				raw = pview.raw
				if pview.sectionScoped {
					hdrImg, parseErr := typedcolumn.ParseColumnPartImage(raw)
					if parseErr != nil {
						return rawScratch, fmt.Errorf("collections: columnar zone stats parse generation=%d part_id=%d: %w", ref.Generation, ref.PartID, parseErr)
					}
					lazyHeaderImg = hdrImg
					hasLazyHeaderImg = true
					var metaErr error
					lc, metaErr = verifyColumnPartMetadataSections(rc, ref, pview, hdrImg, true, headerCacheable)
					if metaErr != nil {
						return rawScratch, fmt.Errorf("collections: columnar zone stats verify generation=%d part_id=%d: %w", ref.Generation, ref.PartID, metaErr)
					}
				}
			} else {
				var err error
				raw, err = rc.read(ref, rawScratch)
				if err != nil {
					return rawScratch, fmt.Errorf("collections: columnar zone stats read generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
				}
				rawScratch = raw
			}

			if isString {
				var (
					image typedcolumn.ColumnPartImage
					pErr  error
				)
				if hasLazyHeaderImg {
					image = lazyHeaderImg
					if headerCacheable {
						if hk, ok := columnPartHeaderCacheKeyForRef(view.ColumnAssetRootDir, ref); ok {
							globalColumnPartHeaderCache.putHeader(hk, image)
						}
					}
				} else if headerCacheable {
					image, _, pErr = lookupOrParseColumnPartImageCached(view.ColumnAssetRootDir, ref, raw)
				} else {
					image, pErr = typedcolumn.ParseColumnPartImage(raw)
				}
				if pErr != nil {
					return rawScratch, fmt.Errorf("collections: columnar string zone parse generation=%d part_id=%d: %w", ref.Generation, ref.PartID, pErr)
				}
				granules := columnPartImageGranuleCount(image)
				strCacheKey, strCacheable := columnMetaStringMinMaxCacheKeyForRef(view.ColumnAssetRootDir, ref, colName)
				strCacheable = strCacheable && headerCacheable

				var sv columnMetaStringMinMax
				if image.Rows > 0 {
					haveSV := false
					if strCacheable {
						if cv, hit := globalColumnMetaStringMinMaxCache.get(strCacheKey); hit {
							sv = columnMetaStringMinMax{
								found:    cv.found,
								hasValue: cv.hasValue,
								minStr:   cv.minStr,
								maxStr:   cv.maxStr,
							}
							haveSV = true
						}
					}
					if !haveSV {
						if usedLazy && pview.sectionScoped && lc != nil {
							if dictErr := verifyColumnPartDictionarySectionIfCompact(rc, ref, pview, image, nil, lc, []string{colName}); dictErr != nil {
								return rawScratch, fmt.Errorf("collections: columnar string zone dict verify generation=%d part_id=%d: %w", ref.Generation, ref.PartID, dictErr)
							}
						}
						var out [1]columnMetaStringMinMax
						if err := extractColumnPartStringDictMinMax(image, raw, wantIdx, out[:], metaWS); err != nil {
							return rawScratch, fmt.Errorf("collections: columnar string zone dict generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
						}
						sv = out[0]
						if strCacheable {
							globalColumnMetaStringMinMaxCache.put(strCacheKey, columnMetaStringMinMaxCacheVal{
								rows:     image.Rows,
								granules: granules,
								found:    sv.found,
								hasValue: sv.hasValue,
								minStr:   sv.minStr,
								maxStr:   sv.maxStr,
							})
						}
					}
				} else if strCacheable {
					globalColumnMetaStringMinMaxCache.put(strCacheKey, columnMetaStringMinMaxCacheVal{
						rows:     0,
						granules: granules,
					})
				}

				if !nullable {
					if image.Rows == 0 {
						applyPartTaskZoneSummary(&tasks[taskIdx], projectedPartZoneSummary{
							isString: true,
							allNull:  true,
							granules: granules,
						})
					} else if sv.found && sv.hasValue {
						applyPartTaskZoneSummary(&tasks[taskIdx], projectedPartZoneSummary{
							isString: true,
							hasRange: true,
							minStr:   sv.minStr,
							maxStr:   sv.maxStr,
							granules: granules,
						})
					}
					return rawScratch, nil
				}

				// Nullable dictionary string column: inspect block granule headers for
				// exact NullCount + DefaultCount so NULLS FIRST/LAST is exact.
				var (
					cp    *typedcolumn.ColumnPart
					cpErr error
				)
				if headerCacheable {
					var meta *cachedColumnPartMeta
					_, meta, _, cpErr = lookupOrParseColumnPartMetaCached(view.ColumnAssetRootDir, ref, raw)
					if meta != nil {
						cp = meta.part
					}
				} else {
					cp, cpErr = typedcolumn.ColumnPartFromImageWithOptions(image, typedcolumn.ColumnPartImageReadOptions{
						IncludeRowLocators:          false,
						ValidateRowLocators:         false,
						IncludeAggregateMetadata:    false,
						DeferPayloadShapeValidation: true,
					})
				}
				if cpErr != nil {
					return rawScratch, fmt.Errorf("collections: columnar nullable string zone map decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, cpErr)
				}
				if s, ok := extractNullableStringZoneSummaryFromColumnPart(cp, image, colName, sv); ok {
					if headerCacheable && len(s.minStr)+len(s.maxStr) <= columnMetaStringCacheMaxValBytes {
						if key, hasK := columnPartHeaderCacheKeyForRef(view.ColumnAssetRootDir, ref); hasK {
							storeProjectedPartNullableZoneSummary(projectedPartNullableZoneCacheKey{partKey: key, colName: colName}, s)
						}
					}
					applyPartTaskZoneSummary(&tasks[taskIdx], s)
				}
				return rawScratch, nil
			}

			var (
				statsVerif columnPartStatsVerification
				image      typedcolumn.ColumnPartImage
				key        columnPartHeaderCacheKey
				hasK       bool
			)
			if usedLazy && pview.sectionScoped {
				if lc != nil {
					if lc.HasColumnStats {
						if statsErr := verifyColumnPartColumnStatsSection(rc, ref, pview, lazyHeaderImg, lc); statsErr != nil {
							return rawScratch, fmt.Errorf("collections: columnar zone stats verify generation=%d part_id=%d: %w", ref.Generation, ref.PartID, statsErr)
						}
						statsVerif = columnPartStatsVerification{
							verified:     true,
							fileIdentity: pview.fileIdentity,
							statsOffset:  lc.ColumnStats.Offset,
							statsLength:  lc.ColumnStats.Length,
							statsCRC32:   lc.ColumnStats.Checksum,
						}
					} else if _, hasStats, secErr := lazyHeaderImg.ColumnStatsSection(); secErr != nil {
						return rawScratch, fmt.Errorf("collections: columnar zone stats section generation=%d part_id=%d: %w", ref.Generation, ref.PartID, secErr)
					} else if hasStats {
						if fullErr := rc.verifyReadChecksum(pview.raw, ref, pview.reader); fullErr != nil {
							return rawScratch, fmt.Errorf("collections: columnar zone stats full verify generation=%d part_id=%d: %w", ref.Generation, ref.PartID, fullErr)
						}
						statsVerif = columnPartStatsVerification{
							verified:     true,
							fullPart:     true,
							fileIdentity: pview.fileIdentity,
						}
					} else {
						statsVerif = columnPartStatsVerification{
							verified:     true,
							fileIdentity: pview.fileIdentity,
						}
					}
				} else {
					statsVerif = columnPartStatsVerification{
						verified:     true,
						fullPart:     true,
						fileIdentity: pview.fileIdentity,
					}
				}
			} else {
				statsVerif = columnPartStatsVerification{
					verified:     true,
					fullPart:     true,
					fileIdentity: pview.fileIdentity,
				}
			}
			if headerCacheable {
				if _, _, err := lookupOrParseColumnPartMetadataSummaryVerifiedCached(view.ColumnAssetRootDir, ref, raw, true, statsVerif); err != nil {
					return rawScratch, fmt.Errorf("collections: columnar zone stats parse generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err)
				}
				key, hasK = columnPartHeaderCacheKeyForRef(view.ColumnAssetRootDir, ref)
				if hasK {
					if snap, hit := globalColumnPartHeaderCache.get(key); hit && snap.statsParsed && snap.statsVerif.matches(statsVerif) {
						image = snap.imageHeader
						image.Bytes = raw
						if snap.hasIntStats && applyPartTaskZoneStats(&tasks[taskIdx], snap.imageHeader, snap.partStats, colName) {
							return rawScratch, nil
						}
						if s, sHit := lookupProjectedPartNullableZoneSummary(projectedPartNullableZoneCacheKey{partKey: key, colName: colName}); sHit && !s.isString {
							applyPartTaskZoneSummary(&tasks[taskIdx], s)
							return rawScratch, nil
						}
					}
				}
			} else {
				var parseErr error
				if hasLazyHeaderImg {
					image = lazyHeaderImg
				} else {
					image, parseErr = typedcolumn.ParseColumnPartImage(raw)
					if parseErr != nil {
						return rawScratch, fmt.Errorf("collections: columnar zone stats parse generation=%d part_id=%d: %w", ref.Generation, ref.PartID, parseErr)
					}
				}
				section, ok, secErr := image.ColumnStatsSection()
				if secErr != nil {
					return rawScratch, fmt.Errorf("collections: columnar zone stats section generation=%d part_id=%d: %w", ref.Generation, ref.PartID, secErr)
				}
				if ok {
					end := section.Offset + section.Length
					if section.Offset < 0 || section.Length < 0 || end > len(raw) {
						return rawScratch, fmt.Errorf("collections: columnar zone stats out of bounds generation=%d part_id=%d", ref.Generation, ref.PartID)
					}
					partStats, decErr := typedcolumn.DecodeColumnPartStatsImageSection(section, raw[section.Offset:end])
					if decErr != nil {
						return rawScratch, fmt.Errorf("collections: columnar zone stats decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, decErr)
					}
					if partStats.PartID != image.PartID || partStats.Rows != image.Rows {
						return rawScratch, fmt.Errorf("collections: columnar zone stats header mismatch generation=%d part_id=%d", ref.Generation, ref.PartID)
					}
					if applyPartTaskZoneStats(&tasks[taskIdx], image, partStats, colName) {
						return rawScratch, nil
					}
				}
			}

			// Fallback for nullable integer columns whose min/max, NullCount,
			// and DefaultCount (missing rows) live in block granule headers
			// rather than ColumnStats.Int64.
			var (
				cp    *typedcolumn.ColumnPart
				cpErr error
			)
			if headerCacheable {
				var meta *cachedColumnPartMeta
				image, meta, _, cpErr = lookupOrParseColumnPartMetaCached(view.ColumnAssetRootDir, ref, raw)
				if meta != nil {
					cp = meta.part
				}
			} else {
				if len(image.Bytes) == 0 {
					var parseErr error
					image, parseErr = typedcolumn.ParseColumnPartImage(raw)
					if parseErr != nil {
						return rawScratch, fmt.Errorf("collections: columnar zone map parse generation=%d part_id=%d: %w", ref.Generation, ref.PartID, parseErr)
					}
				}
				cp, cpErr = typedcolumn.ColumnPartFromImageWithOptions(image, typedcolumn.ColumnPartImageReadOptions{
					IncludeRowLocators:          false,
					ValidateRowLocators:         false,
					IncludeAggregateMetadata:    false,
					DeferPayloadShapeValidation: true,
				})
			}
			if cpErr != nil {
				return rawScratch, fmt.Errorf("collections: columnar zone map decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, cpErr)
			}
			if s, ok := extractNullableInt64ZoneSummaryFromColumnPart(cp, image, colName); ok {
				if headerCacheable && hasK {
					storeProjectedPartNullableZoneSummary(projectedPartNullableZoneCacheKey{partKey: key, colName: colName}, s)
				}
				applyPartTaskZoneSummary(&tasks[taskIdx], s)
			}
			return rawScratch, nil
		}

		loadColdRange := func(indices []int) error {
			rc, err := newColumnPhysicalAssetReadCacheForView(view, readIntegrity)
			if err != nil {
				return err
			}
			rc.returnViews = true
			defer func() { _ = rc.close() }()

			var metaWS columnMetaWorkerScratch
			defer metaWS.close()
			var wantIdx map[string]int
			if isString {
				wantIdx = map[string]int{colName: 0}
			}

			var rawScratch []byte
			for _, taskIdx := range indices {
				if err := ctx.Err(); err != nil {
					return err
				}
				rawScratch, err = loadOneCold(&rc, &metaWS, wantIdx, rawScratch, taskIdx)
				if err != nil {
					return err
				}
			}
			return nil
		}

		metaWorkers := workers
		if metaWorkers > len(coldIndices) {
			metaWorkers = len(coldIndices)
		}
		if metaWorkers <= 1 || len(coldIndices) < 8 {
			if err := loadColdRange(coldIndices); err != nil {
				return err
			}
		} else {
			var (
				nextCold atomic.Int64
				firstErr error
				errOnce  sync.Once
				cancel   atomic.Bool
				wg       sync.WaitGroup
			)
			for w := 0; w < metaWorkers; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					rc, err := newColumnPhysicalAssetReadCacheForView(view, readIntegrity)
					if err != nil {
						errOnce.Do(func() {
							firstErr = err
							cancel.Store(true)
						})
						return
					}
					rc.returnViews = true
					defer func() { _ = rc.close() }()

					var metaWS columnMetaWorkerScratch
					defer metaWS.close()
					var wantIdx map[string]int
					if isString {
						wantIdx = map[string]int{colName: 0}
					}

					var rawScratch []byte
					for {
						if cancel.Load() || ctx.Err() != nil {
							if ctx.Err() != nil {
								errOnce.Do(func() {
									firstErr = ctx.Err()
									cancel.Store(true)
								})
							}
							return
						}
						ci := int(nextCold.Add(1) - 1)
						if ci >= len(coldIndices) {
							return
						}
						rawScratch, err = loadOneCold(&rc, &metaWS, wantIdx, rawScratch, coldIndices[ci])
						if err != nil {
							errOnce.Do(func() {
								firstErr = err
								cancel.Store(true)
							})
							return
						}
					}
				}()
			}
			wg.Wait()
			if firstErr != nil {
				return firstErr
			}
		}
	}

	sort.Slice(tasks, func(i, j int) bool {
		ti := projectedPartTaskOrderTier(tasks[i], nullsLast)
		tj := projectedPartTaskOrderTier(tasks[j], nullsLast)
		if ti != tj {
			return ti < tj
		}
		if ti == 1 {
			if isString {
				if desc {
					if tasks[i].zoneMaxStr != tasks[j].zoneMaxStr {
						return tasks[i].zoneMaxStr > tasks[j].zoneMaxStr
					}
					if tasks[i].zoneMinStr != tasks[j].zoneMinStr {
						return tasks[i].zoneMinStr > tasks[j].zoneMinStr
					}
				} else {
					if tasks[i].zoneMinStr != tasks[j].zoneMinStr {
						return tasks[i].zoneMinStr < tasks[j].zoneMinStr
					}
					if tasks[i].zoneMaxStr != tasks[j].zoneMaxStr {
						return tasks[i].zoneMaxStr < tasks[j].zoneMaxStr
					}
				}
			} else {
				if desc {
					if tasks[i].zoneMax != tasks[j].zoneMax {
						return tasks[i].zoneMax > tasks[j].zoneMax
					}
					if tasks[i].zoneMin != tasks[j].zoneMin {
						return tasks[i].zoneMin > tasks[j].zoneMin
					}
				} else {
					if tasks[i].zoneMin != tasks[j].zoneMin {
						return tasks[i].zoneMin < tasks[j].zoneMin
					}
					if tasks[i].zoneMax != tasks[j].zoneMax {
						return tasks[i].zoneMax < tasks[j].zoneMax
					}
				}
			}
		}
		return tasks[i].partIdx < tasks[j].partIdx
	})
	return nil
}

// columnProjectedScanForceReadAtFallback forces ScanProjectedColumnsParallel
// workers onto the non-mmap ReadAt-backed path (used by tests to verify
// buffer-isolation invariants matching Windows/remote asset readers).
var columnProjectedScanForceReadAtFallback atomic.Bool

func projectedPartHasMissingColumns(part *typedColumnAdapterPart, names []string, skipCols []bool) bool {
	if part == nil || part.Part == nil {
		return false
	}
	for i, name := range names {
		if i < len(skipCols) && skipCols[i] {
			continue
		}
		if !part.hasPhysicalColumn(name) {
			return true
		}
	}
	return false
}

func markMissingProjectedColumnsInSkipMask(part *typedColumnAdapterPart, names []string, baseSkip []bool, buf *[]bool) []bool {
	if cap(*buf) < len(names) {
		*buf = make([]bool, len(names))
	} else {
		*buf = (*buf)[:len(names)]
	}
	mask := *buf
	for i, name := range names {
		mask[i] = (i < len(baseSkip) && baseSkip[i]) || !part.hasPhysicalColumn(name)
	}
	return mask
}

type projectedMissingColBuilder struct {
	batchColIdx int
	field       TypedStorageField
	kind        ProjectedColumnKind
	int64s      []int64
	float64s    []float64
	bools       []bool
	strings     []string
	tempCodes   []int32
	dictMap     map[string]int32
	dictVals    []string
	valid       []bool
	missing     []bool
	anyInvalid  bool
	anyMissing  bool
}

func (c *Collection) materializeMissingProjectedColumnsForPart(
	view columnPhysicalScanSnapshotView,
	task projectedScanPartTask,
	parsed *typedColumnAdapterProjectedPart,
	part *typedColumnAdapterPart,
	hasSortKey bool,
	usedLazy bool,
	pview columnPhysicalAssetProjectedView,
	rowCount int,
	ws *projectedWorkerState,
	names []string,
	fields []TypedStorageField,
	baseSkip []bool,
	visible []bool,
	opts ColumnarBatchScanOptions,
	docIDsLoaded *bool,
	batch *ProjectedColumnBatch,
) (int64, error) {
	if view.snapshot == nil || view.Catalog == nil || view.FullConfig.RetainedPayload != ColumnRetainedPayloadFull {
		return 0, fmt.Errorf("%w: pre-evolution missing-column fallback requires full retained payload snapshot", ErrColumnQueryPlanUnsupported)
	}

	var (
		builders    []projectedMissingColBuilder
		missingCols []ColumnStoreColumn
	)
	declaredByName := make(map[string]ColumnStoreColumn, len(view.FullConfig.Columns))
	for _, col := range view.FullConfig.Columns {
		key := col.Name
		if key == "" {
			key = col.Path
		}
		declaredByName[key] = col
	}
	for i, name := range names {
		if i < len(baseSkip) && baseSkip[i] {
			continue
		}
		if part.hasPhysicalColumn(name) {
			continue
		}
		f := fields[i]
		kind := projectedColumnKindForValueType(f.ValueType)
		path := f.Path
		if path == "" {
			path = f.Name
		}
		b := projectedMissingColBuilder{
			batchColIdx: i,
			field:       f,
			kind:        kind,
			valid:       make([]bool, rowCount),
			missing:     make([]bool, rowCount),
		}
		switch kind {
		case ProjectedColumnInt64:
			b.int64s = make([]int64, rowCount)
		case ProjectedColumnFloat64:
			b.float64s = make([]float64, rowCount)
		case ProjectedColumnBool:
			b.bools = make([]bool, rowCount)
		case ProjectedColumnString:
			if f.Dictionary {
				b.tempCodes = make([]int32, rowCount)
				b.dictMap = make(map[string]int32, 32)
			} else {
				b.strings = make([]string, rowCount)
			}
		default:
			return 0, fmt.Errorf("%w: pre-evolution missing column %q value_type %q unsupported", ErrColumnQueryPlanUnsupported, name, f.ValueType)
		}
		colSpec, ok := declaredByName[name]
		if !ok {
			colSpec = ColumnStoreColumn{
				Name:       f.Name,
				Path:       path,
				ValueType:  f.ValueType,
				Nullable:   f.Nullable,
				Dictionary: f.Dictionary,
				Owner:      f.Owner,
			}
		}
		builders = append(builders, b)
		missingCols = append(missingCols, colSpec)
	}
	if len(builders) == 0 {
		return 0, nil
	}

	var docIDs [][]byte
	if ws.batch.DocIDs != nil && len(ws.batch.DocIDs) == rowCount {
		docIDs = ws.batch.DocIDs
	} else if *docIDsLoaded && len(ws.docIDs) == rowCount {
		docIDs = ws.docIDs
	} else {
		if task.physical.Ref.Kind != ColumnAssetKindTCS1PartImage {
			return 0, fmt.Errorf("%w: physical ref kind=%q unsupported for pre-evolution doc fallback", ErrColumnQueryPlanUnsupported, task.physical.Ref.Kind)
		}
		var locatorPart *typedcolumn.ColumnPart
		if hasSortKey && rowCount > 0 {
			if usedLazy && pview.sectionScoped {
				if err := ws.rc.verifyReadChecksum(pview.raw, task.typedRef.Ref, pview.reader); err != nil {
					return 0, fmt.Errorf("collections: columnar scan pre-evolution row locators verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err)
				}
			}
			var locErr error
			locatorPart, locErr = typedcolumn.ColumnPartFromImageWithOptions(parsed.image, typedcolumn.ColumnPartImageReadOptions{
				IncludeRowLocators:       true,
				ValidateRowLocators:      true,
				IncludeAggregateMetadata: false,
			})
			if locErr != nil {
				return 0, fmt.Errorf("collections: columnar scan pre-evolution row locators generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, locErr)
			}
		}
		physRC, err := newColumnPhysicalAssetReadCacheForView(view, ws.rc.readIntegrity)
		if err != nil {
			return 0, fmt.Errorf("collections: columnar scan pre-evolution physical cache generation=%d part_id=%d: %w", task.physical.Ref.Generation, task.physical.Ref.PartID, err)
		}
		physRC.returnViews = ws.rc.returnViews
		physRC.forceReadAtFallback = ws.rc.forceReadAtFallback
		physRC.operationLocal = ws.rc.operationLocal
		physRaw, err := physRC.read(task.physical.Ref, nil)
		if err != nil {
			_ = physRC.close()
			return 0, fmt.Errorf("collections: columnar scan pre-evolution physical read generation=%d part_id=%d: %w", task.physical.Ref.Generation, task.physical.Ref.PartID, err)
		}
		if cap(ws.docIDs) < rowCount {
			ws.docIDs = make([][]byte, rowCount)
		} else {
			ws.docIDs = ws.docIDs[:rowCount]
			for i := range ws.docIDs {
				ws.docIDs[i] = nil
			}
		}
		ws.docIDArena = ws.docIDArena[:0]
		physCfg := columnPhysicalAssetConfigForHeader(view.Config, view.FullConfig, physRaw)
		var physProj columnPhysicalScanProjection
		if len(physCfg.Columns) > 0 {
			physProj.outputByColumn = make([]int, len(physCfg.Columns))
			for i := range physProj.outputByColumn {
				physProj.outputByColumn[i] = -1
			}
		}
		var (
			seenDst   []bool
			seenCount int
		)
		if hasSortKey && rowCount > 0 {
			seenDst = make([]bool, rowCount)
		}
		_, err = scanColumnPhysicalAssetRowsWithManifestOperation(physRaw, task.physical.Ref, view.CollectionName, &physCfg, physProj, task.physical.Reason, func(row columnPhysicalScanRowView) error {
			if row.RowIndex < 0 || row.RowIndex >= rowCount {
				return fmt.Errorf("collections: columnar scan pre-evolution doc ID row_index=%d outside part rows=%d", row.RowIndex, rowCount)
			}
			dstIdx := row.RowIndex
			if hasSortKey && locatorPart != nil {
				loc, ok := locatorPart.LocatePrimaryID(int64(row.RowIndex))
				if !ok || loc.PartRow < 0 || loc.PartRow >= rowCount {
					return fmt.Errorf("collections: columnar scan missing sorted row locator for row_index=%d", row.RowIndex)
				}
				dstIdx = loc.PartRow
				if seenDst[dstIdx] {
					return fmt.Errorf("collections: columnar scan duplicate sorted row locator destination=%d for row_index=%d", dstIdx, row.RowIndex)
				}
				seenDst[dstIdx] = true
				seenCount++
			}
			if len(row.ID) > 0 {
				start := len(ws.docIDArena)
				ws.docIDArena = append(ws.docIDArena, row.ID...)
				ws.docIDs[dstIdx] = ws.docIDArena[start:len(ws.docIDArena)]
			}
			return nil
		})
		_ = physRC.close()
		if err != nil {
			return 0, fmt.Errorf("collections: columnar scan pre-evolution doc ID decode generation=%d part_id=%d: %w", task.physical.Ref.Generation, task.physical.Ref.PartID, err)
		}
		if hasSortKey && rowCount > 0 && seenCount != rowCount {
			return 0, fmt.Errorf("collections: columnar scan sorted row locator coverage=%d want %d", seenCount, rowCount)
		}
		*docIDsLoaded = true
		docIDs = ws.docIDs
	}

	extractMeta := *view.Catalog.meta.copy()
	extractCfg := view.FullConfig.copy()
	extractCfg.Columns = missingCols
	extractMeta.Options.ColumnStore = &extractCfg

	var resolver templateV1Resolver
	if normalizedDocumentFormat(extractMeta.Options.DocumentFormat) == DocumentFormatTemplateV1 {
		resolver = &templateV1SnapshotResolver{
			snap:   view.snapshot,
			rootID: view.Catalog.rootID(collectionTemplateRootName(view.CollectionName)),
			byID:   make(map[uint64]*templateV1Template),
			byHash: make(map[[32]byte]*templateV1Template),
		}
	}

	var fetchedRows int64
	primaryRoot := view.Catalog.primaryRootName
	if primaryRoot == "" {
		primaryRoot = collectionPrimaryRootName(view.CollectionName)
	}

	const extractBatchCap = 128
	docBatch := make([]columnWriteDocument, 0, extractBatchCap)
	rowBatch := make([]int, 0, extractBatchCap)
	flushExtractBatch := func() error {
		if len(docBatch) == 0 {
			return nil
		}
		extracted, extErr := extractColumnDeclaredRowsFromDocumentsForFormat(extractMeta, docBatch, resolver)
		if extErr != nil {
			return fmt.Errorf("collections: columnar scan pre-evolution doc extract: %w", extErr)
		}
		if len(extracted) != len(rowBatch) {
			return fmt.Errorf("collections: columnar scan pre-evolution doc extract rows=%d want %d", len(extracted), len(rowBatch))
		}
		for di, r := range rowBatch {
			vals := extracted[di].Values
			for bi := range builders {
				b := &builders[bi]
				v := vals[bi]
				if !v.Present {
					b.missing[r] = true
					b.anyMissing = true
					b.anyInvalid = true
					continue
				}
				if v.Null {
					b.anyInvalid = true
					continue
				}
				switch b.field.ValueType {
				case ColumnStoreValueInt64:
					b.int64s[r] = v.Int64
				case ColumnStoreValueInt32:
					b.int64s[r] = int64(v.Int32)
				case ColumnStoreValueInt16:
					b.int64s[r] = int64(v.Int16)
				case ColumnStoreValueInt8:
					b.int64s[r] = int64(v.Int8)
				case ColumnStoreValueUint64:
					if v.Uint64 > math.MaxInt64 {
						return fmt.Errorf("%w: uint64 value %d in column %q exceeds int64 range", ErrColumnQueryPlanUnsupported, v.Uint64, b.field.Name)
					}
					b.int64s[r] = int64(v.Uint64)
				case ColumnStoreValueUint32:
					b.int64s[r] = int64(v.Uint32)
				case ColumnStoreValueUint16:
					b.int64s[r] = int64(v.Uint16)
				case ColumnStoreValueUint8:
					b.int64s[r] = int64(v.Uint8)
				case ColumnStoreValueFloat32:
					b.float64s[r] = float64(v.Float32)
				case ColumnStoreValueDouble:
					b.float64s[r] = v.Double
				case ColumnStoreValueBool:
					b.bools[r] = v.Bool
				case ColumnStoreValueString:
					if b.field.Dictionary {
						code, exists := b.dictMap[v.String]
						if !exists {
							code = int32(len(b.dictVals))
							b.dictVals = append(b.dictVals, v.String)
							b.dictMap[v.String] = code
						}
						b.tempCodes[r] = code
					} else {
						b.strings[r] = v.String
					}
				}
				b.valid[r] = true
			}
		}
		docBatch = docBatch[:0]
		rowBatch = rowBatch[:0]
		return nil
	}

	for r := 0; r < rowCount; r++ {
		if visible != nil && !visible[r] {
			continue
		}
		docID := docIDs[r]
		if len(docID) == 0 {
			for bi := range builders {
				if !builders[bi].field.Nullable {
					return fetchedRows, fmt.Errorf("%w: pre-evolution document missing non-null declared column %q", ErrColumnDeclaredValueUnsupported, builders[bi].field.Name)
				}
				builders[bi].missing[r] = true
				builders[bi].anyMissing = true
				builders[bi].anyInvalid = true
			}
			continue
		}
		docBytes, found, getErr := collectionGetAppendAtCatalogRoot(view.snapshot, view.Catalog, primaryRoot, docID, nil)
		if getErr != nil {
			return fetchedRows, fmt.Errorf("collections: columnar scan pre-evolution primary doc read: %w", getErr)
		}
		if !found {
			for bi := range builders {
				if !builders[bi].field.Nullable {
					return fetchedRows, fmt.Errorf("%w: pre-evolution document missing non-null declared column %q", ErrColumnDeclaredValueUnsupported, builders[bi].field.Name)
				}
				builders[bi].missing[r] = true
				builders[bi].anyMissing = true
				builders[bi].anyInvalid = true
			}
			continue
		}
		fetchedRows++
		docBatch = append(docBatch, columnWriteDocument{ID: docID, Document: docBytes})
		rowBatch = append(rowBatch, r)
		if len(docBatch) >= extractBatchCap {
			if err := flushExtractBatch(); err != nil {
				return fetchedRows, err
			}
		}
	}
	if err := flushExtractBatch(); err != nil {
		return fetchedRows, err
	}

	for bi := range builders {
		b := &builders[bi]
		slice := ProjectedColumnSlice{
			Name: names[b.batchColIdx],
			Kind: b.kind,
		}
		switch b.kind {
		case ProjectedColumnInt64:
			slice.Int64s = b.int64s
		case ProjectedColumnFloat64:
			slice.Float64s = b.float64s
		case ProjectedColumnBool:
			slice.Bools = b.bools
		case ProjectedColumnString:
			if b.field.Dictionary {
				finalizeFallbackStringDictSlice(&slice, b.dictVals, b.tempCodes, b.valid, rowCount, opts)
			} else {
				slice.Strings = b.strings
			}
		}
		if b.anyInvalid {
			slice.Valid = b.valid
		}
		if b.anyMissing {
			slice.Missing = b.missing
		}
		batch.Columns[b.batchColIdx] = slice
	}

	return fetchedRows, nil
}

func finalizeFallbackStringDictSlice(
	dst *ProjectedColumnSlice,
	dictVals []string,
	tempCodes []int32,
	valid []bool,
	rowCount int,
	opts ColumnarBatchScanOptions,
) {
	n := len(dictVals)
	order := make([]int, n)
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(i, j int) bool {
		return dictVals[order[i]] < dictVals[order[j]]
	})
	oldToNew := make([]int32, n)
	totalBytes := 0
	for newCode, oldCode := range order {
		oldToNew[oldCode] = int32(newCode)
		totalBytes += len(dictVals[oldCode])
	}

	arena := make([]byte, 0, totalBytes)
	offsets := make([]uint32, n+1)
	allASCII := true
	validUTF8 := true
	for newCode, oldCode := range order {
		s := dictVals[oldCode]
		arena = append(arena, s...)
		offsets[newCode+1] = uint32(len(arena))
		if allASCII {
			for i := 0; i < len(s); i++ {
				if s[i] >= 0x80 {
					allASCII = false
					break
				}
			}
		}
		if !allASCII && validUTF8 && !utf8.ValidString(s) {
			validUTF8 = false
		}
	}

	dst.DictArena = arena
	dst.DictOffsets = offsets
	dst.DictAllASCII = allASCII
	dst.DictValidUTF8 = validUTF8
	dst.DictSorted = true
	dst.DictImmutable = false

	if !opts.SkipDictBytesMaterialization {
		dictBytes := make([][]byte, n)
		for i := 0; i < n; i++ {
			dictBytes[i] = arena[offsets[i]:offsets[i+1]]
		}
		dst.DictBytes = dictBytes
	}
	if !opts.SkipStringDictMaterialization {
		dict := make([]string, n)
		for newCode, oldCode := range order {
			dict[newCode] = dictVals[oldCode]
		}
		dst.Dict = dict
	}
	if opts.PopulateDictRuneLens && validUTF8 && !allASCII {
		runeLens := make([]uint32, n)
		for i := 0; i < n; i++ {
			runeLens[i] = uint32(utf8.RuneCount(arena[offsets[i]:offsets[i+1]]))
		}
		dst.DictRuneLens = runeLens
	}
	if opts.PopulateDictHashes {
		hashes := make([]uint64, n)
		for i := 0; i < n; i++ {
			entry := arena[offsets[i]:offsets[i+1]]
			if len(entry) == 0 {
				hashes[i] = xxh3.Hash(nil)
			} else {
				hashes[i] = xxh3.Hash(entry)
			}
		}
		dst.DictHashes = hashes
	}

	if opts.AcceptDictCodesU32 {
		codes := make([]uint32, rowCount)
		for r := 0; r < rowCount; r++ {
			if valid[r] {
				codes[r] = uint32(oldToNew[tempCodes[r]])
			}
		}
		dst.DictCodesU32 = codes
	} else {
		codes := make([]int64, rowCount)
		for r := 0; r < rowCount; r++ {
			if valid[r] {
				codes[r] = int64(oldToNew[tempCodes[r]])
			}
		}
		dst.DictCodes = codes
	}
}

func (c *Collection) applyMissingStringListRLSPredicatesForPart(
	view columnPhysicalScanSnapshotView,
	task projectedScanPartTask,
	parsed *typedColumnAdapterProjectedPart,
	part *typedColumnAdapterPart,
	hasSortKey bool,
	usedLazy bool,
	pview columnPhysicalAssetProjectedView,
	rowCount int,
	ws *projectedWorkerState,
	preds []RLSPredicate,
	visible []bool,
	docIDsLoaded *bool,
) (kept int, fetchedRows int64, err error) {
	if view.snapshot == nil || view.Catalog == nil || view.FullConfig.RetainedPayload != ColumnRetainedPayloadFull {
		return 0, 0, fmt.Errorf("%w: pre-evolution missing string_list RLS fallback requires full retained payload snapshot", ErrColumnQueryPlanUnsupported)
	}
	var docIDs [][]byte
	if ws.batch.DocIDs != nil && len(ws.batch.DocIDs) == rowCount {
		docIDs = ws.batch.DocIDs
	} else if *docIDsLoaded && len(ws.docIDs) == rowCount {
		docIDs = ws.docIDs
	} else {
		if task.physical.Ref.Kind != ColumnAssetKindTCS1PartImage {
			return 0, 0, fmt.Errorf("%w: physical ref kind=%q unsupported for pre-evolution string_list RLS fallback", ErrColumnQueryPlanUnsupported, task.physical.Ref.Kind)
		}
		locatorPart := part.Part
		if hasSortKey && rowCount > 0 {
			if _, ok := locatorPart.LocatePrimaryID(0); !ok {
				if usedLazy && pview.sectionScoped {
					if err := ws.rc.verifyReadChecksum(pview.raw, task.typedRef.Ref, pview.reader); err != nil {
						return 0, 0, fmt.Errorf("collections: columnar scan pre-evolution row locators verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err)
					}
				}
				var locErr error
				locatorPart, locErr = typedcolumn.ColumnPartFromImageWithOptions(parsed.image, typedcolumn.ColumnPartImageReadOptions{
					IncludeRowLocators:       true,
					ValidateRowLocators:      true,
					IncludeAggregateMetadata: false,
				})
				if locErr != nil {
					return 0, 0, fmt.Errorf("collections: columnar scan pre-evolution row locators generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, locErr)
				}
			}
		}
		// Use a separate read cache for the physical TCS1 image so ReadAt
		// fallback cannot overwrite ws.rc's reusable buffer backing parsed.image
		// before projected payload columns are decoded.
		physRC, rcErr := newColumnPhysicalAssetReadCacheForView(view, ws.rc.readIntegrity)
		if rcErr != nil {
			return 0, 0, fmt.Errorf("collections: columnar scan pre-evolution physical cache generation=%d part_id=%d: %w", task.physical.Ref.Generation, task.physical.Ref.PartID, rcErr)
		}
		physRC.returnViews = ws.rc.returnViews
		physRC.forceReadAtFallback = ws.rc.forceReadAtFallback
		physRC.operationLocal = ws.rc.operationLocal
		physRaw, readErr := physRC.read(task.physical.Ref, nil)
		if readErr != nil {
			_ = physRC.close()
			return 0, 0, fmt.Errorf("collections: columnar scan pre-evolution physical read generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, readErr)
		}
		if cap(ws.docIDs) < rowCount {
			ws.docIDs = make([][]byte, rowCount)
		} else {
			ws.docIDs = ws.docIDs[:rowCount]
			for i := range ws.docIDs {
				ws.docIDs[i] = nil
			}
		}
		ws.docIDArena = ws.docIDArena[:0]
		physCfg := columnPhysicalAssetConfigForHeader(view.Config, view.FullConfig, physRaw)
		var physProj columnPhysicalScanProjection
		if len(physCfg.Columns) > 0 {
			physProj.outputByColumn = make([]int, len(physCfg.Columns))
			for i := range physProj.outputByColumn {
				physProj.outputByColumn[i] = -1
			}
		}
		var (
			seenDst   []bool
			seenCount int
		)
		if hasSortKey && rowCount > 0 {
			seenDst = make([]bool, rowCount)
		}
		_, scanErr := scanColumnPhysicalAssetRowsWithManifestOperation(physRaw, task.physical.Ref, view.CollectionName, &physCfg, physProj, task.physical.Reason, func(row columnPhysicalScanRowView) error {
			if row.RowIndex < 0 || row.RowIndex >= rowCount {
				return fmt.Errorf("collections: columnar scan pre-evolution doc ID row_index=%d outside part rows=%d", row.RowIndex, rowCount)
			}
			dstIdx := row.RowIndex
			if hasSortKey && locatorPart != nil {
				loc, ok := locatorPart.LocatePrimaryID(int64(row.RowIndex))
				if !ok || loc.PartRow < 0 || loc.PartRow >= rowCount {
					return fmt.Errorf("collections: columnar scan missing sorted row locator for row_index=%d", row.RowIndex)
				}
				dstIdx = loc.PartRow
				if seenDst[dstIdx] {
					return fmt.Errorf("collections: columnar scan duplicate sorted row locator destination=%d for row_index=%d", dstIdx, row.RowIndex)
				}
				seenDst[dstIdx] = true
				seenCount++
			}
			if len(row.ID) > 0 {
				start := len(ws.docIDArena)
				ws.docIDArena = append(ws.docIDArena, row.ID...)
				ws.docIDs[dstIdx] = ws.docIDArena[start:len(ws.docIDArena)]
			}
			return nil
		})
		_ = physRC.close()
		if scanErr != nil {
			return 0, 0, fmt.Errorf("collections: columnar scan pre-evolution doc ID decode generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, scanErr)
		}
		if hasSortKey && rowCount > 0 && seenCount != rowCount {
			return 0, 0, fmt.Errorf("collections: columnar scan sorted row locator coverage=%d want %d", seenCount, rowCount)
		}
		*docIDsLoaded = true
		docIDs = ws.docIDs
	}

	docFormat := c.rlsDocFormat()
	var mat *StoredDocumentJSONMaterializer
	if docFormat == DocumentFormatTemplateV1 {
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return 0, 0, fmt.Errorf("collections: columnar scan pre-evolution template materializer: %w", err)
		}
		defer func() { _ = mat.Close() }()
	}

	primaryRoot := view.Catalog.primaryRootName
	if primaryRoot == "" {
		primaryRoot = collectionPrimaryRootName(view.CollectionName)
	}
	var (
		docBuf      []byte
		jsonScratch []byte
	)
	for r := 0; r < rowCount; r++ {
		if !visible[r] {
			continue
		}
		docID := docIDs[r]
		if len(docID) == 0 {
			visible[r] = false
			continue
		}
		var found bool
		docBuf, found, err = collectionGetAppendAtCatalogRoot(view.snapshot, view.Catalog, primaryRoot, docID, docBuf[:0])
		if err != nil {
			return kept, fetchedRows, fmt.Errorf("collections: columnar scan pre-evolution primary doc read: %w", err)
		}
		if !found {
			visible[r] = false
			continue
		}
		fetchedRows++
		evalDoc, evalFormat, matErr := c.materializeRLSDoc(docBuf, docFormat, mat, &jsonScratch)
		if matErr != nil {
			return kept, fetchedRows, fmt.Errorf("collections: columnar scan pre-evolution doc materialize: %w", matErr)
		}
		if !matchRLSDocPredicates(evalDoc, evalFormat, preds) {
			visible[r] = false
			continue
		}
		kept++
	}
	return kept, fetchedRows, nil
}

func resolveProjectedPartDictLightReqs(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	parsed *typedColumnAdapterProjectedPart,
	part *typedColumnAdapterPart,
	raw []byte,
	lc *columnPartLayoutChecksums,
	usedLazy bool,
	partIsPreEvolution bool,
	adapterOpts typedColumnAdapterOptions,
	blockCache *columnBlockCache,
	partKey columnBlockPartKey,
	cacheable bool,
	reqs map[string]ProjectedDictRequirement,
	phaseLabel string,
) error {
	if len(reqs) == 0 {
		return nil
	}
	dlenSec, dlenIdx, hasDLEN, err := verifyAndParseColumnPartDictLengthsIndex(rc, ref, pview, parsed.image, raw, lc)
	if err != nil {
		return fmt.Errorf("collections: columnar scan %s verify generation=%d part_id=%d: %w", phaseLabel, ref.Generation, ref.PartID, err)
	}
	var fallbackModes map[string]typedColumnAdapterDictionaryMode
	for colName, req := range reqs {
		if partIsPreEvolution && !part.hasPhysicalColumn(colName) {
			continue
		}
		idx, ok := part.colIndex[colName]
		if !ok || idx < 0 || idx >= len(part.Columns) {
			continue
		}
		cur := part.columnByIndex(idx)
		if cur.cachedProjectedDict.count() > 0 || len(cur.DictionaryValuesByCode) > 0 || len(cur.Dictionary) > 0 {
			part.columnMutPtrByIndex(idx).dictReq = req
			continue
		}
		if hasDLEN {
			if meta, okMeta := dlenIdx.Column(cur.Definition.Name); okMeta {
				mut := part.columnMutPtrByIndex(idx)
				mut.dictReq = req
				mut.dictEmptyCode = meta.EmptyCode
				mut.hasDictEmptyCode = true
				if req == ProjectedDictLengthsOnly {
					var dlenMapped []byte
					if usedLazy && pview.reader != nil {
						dlenMapped = pview.reader.mmap
					}
					dl, okDL, dlErr := loadColumnPartDictLengthsColumn(dlenSec, dlenIdx, raw, dlenMapped, ref.Offset, cur.Definition.Name, blockCache, partKey, cacheable)
					if dlErr != nil {
						return fmt.Errorf("collections: columnar scan %s decode generation=%d part_id=%d col=%q: %w", phaseLabel, ref.Generation, ref.PartID, cur.Definition.Name, dlErr)
					}
					if okDL {
						mut.dictLengths = dl
						continue
					}
				} else {
					continue
				}
			}
		}
		part.columnMutPtrByIndex(idx).dictReq = req
		if fallbackModes == nil {
			fallbackModes = make(map[string]typedColumnAdapterDictionaryMode, len(reqs))
		}
		fallbackModes[colName] = typedColumnAdapterDictionaryMode{ValuesByCode: true}
	}
	if len(fallbackModes) > 0 {
		if usedLazy && pview.sectionScoped && lc != nil {
			if err := verifyColumnPartDictionaryModesIfCompact(rc, ref, pview, parsed.image, part, lc, fallbackModes); err != nil {
				return fmt.Errorf("collections: columnar scan %s fallback verify generation=%d part_id=%d: %w", phaseLabel, ref.Generation, ref.PartID, err)
			}
		}
		subOpts := adapterOpts
		subOpts.DictionaryModes = fallbackModes
		if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(parsed, subOpts, blockCache, partKey, cacheable); err != nil {
			return fmt.Errorf("collections: columnar scan %s fallback generation=%d part_id=%d: %w", phaseLabel, ref.Generation, ref.PartID, err)
		}
	}
	return nil
}

func resolveDictModeKeyForPart(
	part *typedColumnAdapterPart,
	modes map[string]typedColumnAdapterDictionaryMode,
	colName string,
) (string, typedColumnAdapterDictionaryMode, bool) {
	if len(modes) == 0 {
		return "", typedColumnAdapterDictionaryMode{}, false
	}
	if m, ok := modes[colName]; ok {
		return colName, m, true
	}
	if part != nil {
		if col := part.columnPtrByName(colName); col != nil {
			if m, ok := modes[col.Definition.Name]; ok {
				return col.Definition.Name, m, true
			}
			if col.Field.Name != "" {
				if m, ok := modes[col.Field.Name]; ok {
					return col.Field.Name, m, true
				}
			}
			if col.Field.Path != "" {
				if m, ok := modes[col.Field.Path]; ok {
					return col.Field.Path, m, true
				}
			}
		}
	}
	return "", typedColumnAdapterDictionaryMode{}, false
}

func runPartDictFilter(
	fn func(workerID int, generation, partID uint64, partIdx int, lookup func(colName string) (ProjectedColumnSlice, bool)) bool,
	workerID int,
	gen, partID uint64,
	partIdx int,
	part *typedColumnAdapterPart,
) bool {
	keep, _ := runPartDictFilterLazy(fn, workerID, gen, partID, partIdx, part, nil)
	return keep
}

// runPartDictFilterLazy runs PartDictFilter with optional on-demand dictionary
// verification/decoding via ensureDict(colName) so non-filter projected string
// dictionaries are never touched when PartDictFilter prunes a part. Any error
// returned by ensureDict fails closed regardless of fn's boolean return value.
func runPartDictFilterLazy(
	fn func(workerID int, generation, partID uint64, partIdx int, lookup func(colName string) (ProjectedColumnSlice, bool)) bool,
	workerID int,
	gen, partID uint64,
	partIdx int,
	part *typedColumnAdapterPart,
	ensureDict func(colName string) error,
) (bool, error) {
	if part == nil || part.Part == nil {
		return true, nil
	}
	var lookupErr error
	keep := fn(workerID, gen, partID, partIdx, func(colName string) (ProjectedColumnSlice, bool) {
		if lookupErr != nil {
			return ProjectedColumnSlice{}, false
		}
		col, ok := part.columnByName(colName)
		if !ok || !col.Field.Dictionary {
			return ProjectedColumnSlice{}, false
		}
		if !typedColumnAdapterHasDecodedStringDict(&col) {
			if ensureDict == nil {
				return ProjectedColumnSlice{}, false
			}
			if err := ensureDict(colName); err != nil {
				lookupErr = err
				return ProjectedColumnSlice{}, false
			}
			col, ok = part.columnByName(colName)
			if !ok || !typedColumnAdapterHasDecodedStringDict(&col) {
				return ProjectedColumnSlice{}, false
			}
		}
		if col.cachedProjectedDict.count() > 0 && len(col.cachedProjectedDict.dictOffsets) > 1 {
			return ProjectedColumnSlice{
				Name:          colName,
				Kind:          ProjectedColumnString,
				DictArena:     col.cachedProjectedDict.dictArena,
				DictOffsets:   col.cachedProjectedDict.dictOffsets,
				DictAllASCII:  col.cachedProjectedDict.allASCII,
				DictSorted:    col.cachedProjectedDict.sorted,
				DictImmutable: true,
			}, true
		}
		if len(col.DictionaryValuesByCode) > 0 {
			return ProjectedColumnSlice{
				Name: colName,
				Kind: ProjectedColumnString,
				Dict: col.DictionaryValuesByCode,
			}, true
		}
		return ProjectedColumnSlice{}, false
	})
	if lookupErr != nil {
		return false, lookupErr
	}
	return keep, nil
}

// adviseColumnPartMetadataBatch issues a single coalesced MADV_WILLNEED batch
// covering LayoutContract + optional ColumnStats + optional Descriptor right
// after manifest header parsing so cold parts avoid 2-3 serial metadata RTTs.
func adviseColumnPartMetadataBatch(
	mapped []byte,
	ref ColumnAssetRef,
	rawLen int,
	hdrImg typedcolumn.ColumnPartImage,
	includeColumnStats bool,
	includeDescriptor bool,
	budgetBytes int64,
) {
	if len(mapped) == 0 || rawLen <= 0 {
		return
	}
	var rawRangesStack [4]columnAssetByteRange
	rawRanges := rawRangesStack[:0]
	addSec := func(sec typedcolumn.ColumnPartImageSection) {
		if sec.Offset < 0 || sec.Length <= 0 || sec.Offset > rawLen || sec.Length > rawLen-sec.Offset {
			return
		}
		rawRanges = append(rawRanges, columnAssetByteRange{
			off:    ref.Offset + int64(sec.Offset),
			length: int64(sec.Length),
		})
	}
	if sec, err := hdrImg.LayoutContractSection(); err == nil {
		addSec(sec)
	}
	if includeColumnStats {
		if sec, ok, err := hdrImg.ColumnStatsSection(); err == nil && ok {
			addSec(sec)
		}
	}
	if includeDescriptor {
		if sec, ok := findColumnPartImageSection(hdrImg, typedcolumn.ColumnPartImageSectionDescriptor); ok {
			addSec(sec)
		}
	}
	if len(rawRanges) <= 1 {
		// Single-section metadata (LayoutContract only) is already advised by
		// verifyColumnPartMetadataSections directly.
		return
	}
	madviseCoalescedColumnAssetRanges(mapped, rawRanges, budgetBytes)
}

// sliceKeepBlockForTaskRange intersects keepBlock (or an all-true mask of
// length numBlocks when keepBlock is empty) with [blockStart, blockEnd) so
// intra-part sub-tasks verify only their own disjoint slice of blocks.
func sliceKeepBlockForTaskRange(keepBlock []bool, numBlocks, blockStart, blockEnd int, dst []bool) []bool {
	if numBlocks <= 0 {
		return keepBlock
	}
	if blockStart < 0 {
		blockStart = 0
	}
	if blockEnd <= 0 || blockEnd > numBlocks {
		blockEnd = numBlocks
	}
	if blockStart == 0 && blockEnd == numBlocks {
		return keepBlock
	}
	if cap(dst) < numBlocks {
		dst = make([]bool, numBlocks)
	} else {
		dst = dst[:numBlocks]
		clear(dst)
	}
	if len(keepBlock) == numBlocks {
		for bi := blockStart; bi < blockEnd; bi++ {
			dst[bi] = keepBlock[bi]
		}
	} else {
		for bi := blockStart; bi < blockEnd; bi++ {
			dst[bi] = true
		}
	}
	return dst
}

// appendColumnPartDictPrefetchRanges appends unverified dictionary ranges
// (index header, adapter metadata entry, requested column dicts, and optional
// DLEN index/data) for a single part.
func appendColumnPartDictPrefetchRanges(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	image typedcolumn.ColumnPartImage,
	part *typedColumnAdapterPart,
	lc *columnPartLayoutChecksums,
	dictModes map[string]typedColumnAdapterDictionaryMode,
	includeDLEN bool,
	budgetBytes int64,
	dst []columnAssetByteRange,
) []columnAssetByteRange {
	if lc == nil {
		return dst
	}
	rawLen := len(pview.raw)
	addContractSec := func(sec typedcolumn.ColumnPartLayoutContractSection) {
		if sec.Offset < 0 || sec.Length <= 0 || sec.Offset > rawLen || sec.Length > rawLen-sec.Offset {
			return
		}
		if columnAssetVerifiedSectionCacheContains(rc.rootDir, ref, pview.fileIdentity, sec.Offset, sec.Length, sec.Checksum) {
			return
		}
		dst = append(dst, columnAssetByteRange{
			off:    ref.Offset + int64(sec.Offset),
			length: int64(sec.Length),
		})
	}
	if len(dictModes) > 0 {
		if lc.HasDictIndexHeader {
			addContractSec(lc.DictionaryIndexHeader)
			if metaSec, ok := lc.AuxDictionaries[typedColumnAdapterMetadataDictionary]; ok {
				addContractSec(metaSec)
			}
			for colName := range dictModes {
				physName := colName
				if part != nil {
					if col, ok := part.columnByName(colName); ok {
						physName = col.Definition.Name
					}
				}
				if colLC, ok := lc.Columns[physName]; ok && colLC.HasDictionary {
					addContractSec(colLC.Dictionary)
				}
			}
		} else if sec, ok := findColumnPartImageSection(image, typedcolumn.ColumnPartImageSectionDictionaries); ok &&
			sec.Offset >= 0 && sec.Length > 0 && sec.Offset <= rawLen && sec.Length <= rawLen-sec.Offset &&
			(budgetBytes <= 0 || int64(sec.Length) <= budgetBytes/2) {
			wholeVerified := false
			for _, colLC := range lc.Columns {
				if colLC.HasDictionary &&
					colLC.Dictionary.Offset == sec.Offset &&
					colLC.Dictionary.Length == sec.Length &&
					columnAssetVerifiedSectionCacheContains(rc.rootDir, ref, pview.fileIdentity, colLC.Dictionary.Offset, colLC.Dictionary.Length, colLC.Dictionary.Checksum) {
					wholeVerified = true
					break
				}
			}
			if !wholeVerified {
				dst = append(dst, columnAssetByteRange{
					off:    ref.Offset + int64(sec.Offset),
					length: int64(sec.Length),
				})
			}
		}
	}
	if includeDLEN && lc.HasDictLengths {
		addContractSec(lc.DictLengthsIndex)
		addContractSec(lc.DictLengths)
	}
	return dst
}

// appendColumnPartColumnsPrefetchRanges appends unverified column data ranges
// for colNames (using exact surviving block ranges when keepBlock selects
// < 70% of an uncompressed v4 block-CRC32 column, else whole column sections).
func appendColumnPartColumnsPrefetchRanges(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	image typedcolumn.ColumnPartImage,
	part *typedColumnAdapterPart,
	lc *columnPartLayoutChecksums,
	colNames []string,
	skipCols []bool,
	keepBlock []bool,
	dst []columnAssetByteRange,
) []columnAssetByteRange {
	if lc == nil || len(colNames) == 0 {
		return dst
	}
	rawLen := len(pview.raw)
	addContractSec := func(sec typedcolumn.ColumnPartLayoutContractSection) {
		if sec.Offset < 0 || sec.Length <= 0 || sec.Offset > rawLen || sec.Length > rawLen-sec.Offset {
			return
		}
		if columnAssetVerifiedSectionCacheContains(rc.rootDir, ref, pview.fileIdentity, sec.Offset, sec.Length, sec.Checksum) {
			return
		}
		dst = append(dst, columnAssetByteRange{
			off:    ref.Offset + int64(sec.Offset),
			length: int64(sec.Length),
		})
	}
	keptCount := 0
	for _, keep := range keepBlock {
		if keep {
			keptCount++
		}
	}
	selectiveBlocks := len(keepBlock) > 0 && keptCount > 0 && keptCount < len(keepBlock)
	for i, colName := range colNames {
		if i < len(skipCols) && skipCols[i] {
			continue
		}
		physName := colName
		if part != nil {
			if col, ok := part.columnByName(colName); ok {
				physName = col.Definition.Name
			}
		}
		colLC, ok := lc.Columns[physName]
		if !ok {
			continue
		}
		if colLC.HasOffsetsValues {
			addContractSec(colLC.Offsets)
			addContractSec(colLC.Values)
			continue
		}
		if columnAssetVerifiedSectionCacheContains(rc.rootDir, ref, pview.fileIdentity, colLC.Section.Offset, colLC.Section.Length, colLC.Section.Checksum) {
			continue
		}
		if selectiveBlocks && colLC.HasBlockCRC32() && colLC.BlockCount == len(keepBlock) && colLC.Section.Length > 0 {
			if colSec, okSec := findColumnPartImageColumnSection(image, typedcolumn.ColumnPartImageSectionColumnData, physName); okSec && colSec.Compression == typedcolumn.CompressionNone {
				if blocks, okBlocks := lc.ColumnBlocks(physName); okBlocks && len(blocks) == len(keepBlock) {
					var selBytes int64
					for bi, keep := range keepBlock {
						if keep {
							selBytes += int64(blocks[bi].Length)
						}
					}
					if selBytes*100 < int64(colLC.Section.Length)*columnPartSelectiveBlockCRCMaxPct {
						for bi, keep := range keepBlock {
							if !keep {
								continue
							}
							br := blocks[bi]
							if br.Length == 0 {
								continue
							}
							off := int64(br.Offset)
							length := int64(br.Length)
							if off >= 0 && off <= int64(rawLen) && length <= int64(rawLen)-off {
								dst = append(dst, columnAssetByteRange{
									off:    ref.Offset + off,
									length: length,
								})
							}
						}
						continue
					}
				}
			}
		}
		addContractSec(colLC.Section)
	}
	return dst
}

// adviseColumnPartUpfrontDataBatch issues ONE coalesced MADV_WILLNEED batch
// covering requested dictionaries, DLEN, and surviving column data sections so
// storage overlaps dictionary reads with column block reads at high queue depth.
func adviseColumnPartUpfrontDataBatch(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	image typedcolumn.ColumnPartImage,
	part *typedColumnAdapterPart,
	lc *columnPartLayoutChecksums,
	dictModes map[string]typedColumnAdapterDictionaryMode,
	includeDLEN bool,
	colNames []string,
	skipCols []bool,
	keepBlock []bool,
	budgetBytes int64,
) {
	if pview.reader == nil || len(pview.reader.mmap) == 0 || lc == nil {
		return
	}
	var rawRangesStack [48]columnAssetByteRange
	rawRanges := appendColumnPartDictPrefetchRanges(rc, ref, pview, image, part, lc, dictModes, includeDLEN, budgetBytes, rawRangesStack[:0])
	rawRanges = appendColumnPartColumnsPrefetchRanges(rc, ref, pview, image, part, lc, colNames, skipCols, keepBlock, rawRanges)
	if len(rawRanges) == 0 {
		return
	}
	madviseCoalescedColumnAssetRanges(pview.reader.mmap, rawRanges, budgetBytes)
}

const (
	projectedPayloadPrefetchInitWindowBlocks = 8
	projectedPayloadPrefetchMaxWindowBlocks  = 64
	projectedPayloadPrefetchMissResetThresh  = 4
)

// projectedPayloadAdaptivePrefetcher overlaps payload dictionary reads and
// adaptive lookahead windows of payload column blocks AFTER PreFilterGranule
// confirms a surviving granule, eliminating queue-depth-1 per-block EBS stalls
// while advising zero payload bytes when all granules are rejected.
type projectedPayloadAdaptivePrefetcher struct {
	rc                         *columnPhysicalAssetReadCache
	ref                        ColumnAssetRef
	pview                      columnPhysicalAssetProjectedView
	image                      typedcolumn.ColumnPartImage
	part                       *typedColumnAdapterPart
	lc                         *columnPartLayoutChecksums
	payloadNames               []string
	physNames                  []string
	skipPayload                []bool
	wholeColAdvised            []bool
	keepBlock                  []bool
	firstColBlocks             []typedcolumn.ColumnBlock
	blockStart                 int
	blockEnd                   int
	budgetBytes                int64
	advisedBytes               int64
	grp                        *projectedScanPartGroupState
	allowBlockPrefetchWithDict bool
	includeDLEN                bool
	dlenAdvised                bool
	lastMatchedFirstRow        int
	cursorBlock                int
	advisedUpToBlock           int
	advisedAnyBlocks           bool
	windowBlocks               int
	consecutiveMisses          int
}

func newProjectedPayloadAdaptivePrefetcher(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	image typedcolumn.ColumnPartImage,
	part *typedColumnAdapterPart,
	lc *columnPartLayoutChecksums,
	payloadNames []string,
	skipPayload []bool,
	keepBlock []bool,
	blockStart int,
	blockEnd int,
	firstColBlocks []typedcolumn.ColumnBlock,
	budgetBytes int64,
	grp *projectedScanPartGroupState,
	allowBlockPrefetchWithDict bool,
	includeDLEN bool,
) *projectedPayloadAdaptivePrefetcher {
	var p projectedPayloadAdaptivePrefetcher
	return p.init(
		rc,
		ref,
		pview,
		image,
		part,
		lc,
		payloadNames,
		skipPayload,
		keepBlock,
		blockStart,
		blockEnd,
		firstColBlocks,
		budgetBytes,
		grp,
		allowBlockPrefetchWithDict,
		includeDLEN,
	)
}

func (p *projectedPayloadAdaptivePrefetcher) init(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	image typedcolumn.ColumnPartImage,
	part *typedColumnAdapterPart,
	lc *columnPartLayoutChecksums,
	payloadNames []string,
	skipPayload []bool,
	keepBlock []bool,
	blockStart int,
	blockEnd int,
	firstColBlocks []typedcolumn.ColumnBlock,
	budgetBytes int64,
	grp *projectedScanPartGroupState,
	allowBlockPrefetchWithDict bool,
	includeDLEN bool,
) *projectedPayloadAdaptivePrefetcher {
	if p == nil || pview.reader == nil || len(pview.reader.mmap) == 0 || lc == nil {
		return nil
	}
	numBlocks := len(firstColBlocks)
	if blockStart < 0 {
		blockStart = 0
	}
	if blockEnd <= 0 || blockEnd > numBlocks {
		blockEnd = numBlocks
	}
	if blockStart > blockEnd {
		blockStart = blockEnd
	}
	n := len(payloadNames)
	physNames := p.physNames
	if cap(physNames) < n {
		physNames = make([]string, n)
	} else {
		physNames = physNames[:n]
	}
	for i, name := range payloadNames {
		physName := name
		if part != nil {
			if col, ok := part.columnByName(name); ok {
				physName = col.Definition.Name
			}
		}
		physNames[i] = physName
	}
	wholeColAdvised := p.wholeColAdvised
	if cap(wholeColAdvised) < n {
		wholeColAdvised = make([]bool, n)
	} else {
		wholeColAdvised = wholeColAdvised[:n]
		clear(wholeColAdvised)
	}
	*p = projectedPayloadAdaptivePrefetcher{
		rc:                         rc,
		ref:                        ref,
		pview:                      pview,
		image:                      image,
		part:                       part,
		lc:                         lc,
		payloadNames:               payloadNames,
		physNames:                  physNames,
		skipPayload:                skipPayload,
		wholeColAdvised:            wholeColAdvised,
		keepBlock:                  keepBlock,
		firstColBlocks:             firstColBlocks,
		blockStart:                 blockStart,
		blockEnd:                   blockEnd,
		budgetBytes:                budgetBytes,
		grp:                        grp,
		allowBlockPrefetchWithDict: allowBlockPrefetchWithDict,
		includeDLEN:                includeDLEN,
		lastMatchedFirstRow:        -1,
		cursorBlock:                blockStart,
		advisedUpToBlock:           blockStart,
		windowBlocks:               projectedPayloadPrefetchInitWindowBlocks,
	}
	return p
}

func (p *projectedPayloadAdaptivePrefetcher) resetForPool() {
	if p == nil {
		return
	}
	physNames := p.physNames
	clear(physNames)
	if cap(physNames) > maxPooledColumnPartVerifyCols {
		physNames = nil
	} else {
		physNames = physNames[:0]
	}
	wholeColAdvised := p.wholeColAdvised
	if cap(wholeColAdvised) > maxPooledColumnPartVerifyCols {
		wholeColAdvised = nil
	} else {
		wholeColAdvised = wholeColAdvised[:0]
	}
	*p = projectedPayloadAdaptivePrefetcher{
		physNames:       physNames,
		wholeColAdvised: wholeColAdvised,
	}
}

const (
	projectedScanSchemaCacheShardCount       = 16
	maxProjectedScanSchemaEntriesPerShard    = 16
	maxProjectedScanSchemaShardRetainedBytes = 2 << 20 // 2 MiB/shard (32 MiB max process-wide)
	projectedScanSchemaBundleBaseBytes       = 512
	projectedScanSchemaBundlePerColBytes     = 1024
)

type projectedScanSchemaCacheKey struct {
	schemaHash           uint64
	colCount             int
	allowSchemaEvolution bool
}

// projectedScanSchemaBundle holds strictly immutable, read-only schema lookup
// structures and the precomputed *typedColumnAdapterProjectedSchemaContext for
// a ColumnStoreConfig. Callers MUST NEVER mutate fields, fieldByName,
// fieldByPath, ambiguousPath, or schemaCtx.
type projectedScanSchemaBundle struct {
	key            projectedScanSchemaCacheKey
	estimatedBytes int64
	sourceColumns  []ColumnStoreColumn
	fields         []TypedStorageField
	fieldByName    map[string]TypedStorageField

	schemaCtxOnce sync.Once
	schemaCtx     *typedColumnAdapterProjectedSchemaContext
	schemaCtxErr  error

	rlsOnce       sync.Once
	fieldByPath   map[string]TypedStorageField
	ambiguousPath map[string]bool
}

type projectedScanSchemaCacheShard struct {
	latest        atomic.Pointer[projectedScanSchemaBundle]
	mu            sync.RWMutex
	entries       map[projectedScanSchemaCacheKey]*projectedScanSchemaBundle
	retainedBytes int64
}

var globalProjectedScanSchemaCache struct {
	shards [projectedScanSchemaCacheShardCount]projectedScanSchemaCacheShard
}

func (b *projectedScanSchemaBundle) matches(cfg *ColumnStoreConfig, allowSchemaEvolution bool) bool {
	if b == nil || cfg == nil {
		return false
	}
	return b.key.schemaHash == cfg.SchemaHash &&
		b.key.colCount == len(cfg.Columns) &&
		b.key.allowSchemaEvolution == allowSchemaEvolution &&
		slices.Equal(b.sourceColumns, cfg.Columns)
}

func (b *projectedScanSchemaBundle) projectedSchemaContext() (*typedColumnAdapterProjectedSchemaContext, error) {
	b.schemaCtxOnce.Do(func() {
		b.schemaCtx, b.schemaCtxErr = newTypedColumnAdapterProjectedSchemaContext(typedColumnAdapterOptions{
			Fields:               b.fields,
			SchemaVersion:        uint32(b.key.schemaHash),
			AllowSchemaEvolution: b.key.allowSchemaEvolution,
		})
	})
	return b.schemaCtx, b.schemaCtxErr
}

func (b *projectedScanSchemaBundle) rlsFieldsByPath() (map[string]TypedStorageField, map[string]bool) {
	b.rlsOnce.Do(func() {
		fieldByPath := make(map[string]TypedStorageField, len(b.fields))
		var ambiguousPath map[string]bool
		for _, f := range b.fields {
			key := f.Path
			if key == "" {
				key = f.Name
			}
			if key == "" {
				continue
			}
			if _, exists := fieldByPath[key]; exists {
				if ambiguousPath == nil {
					ambiguousPath = make(map[string]bool, 2)
				}
				ambiguousPath[key] = true
				continue
			}
			fieldByPath[key] = f
		}
		b.fieldByPath = fieldByPath
		b.ambiguousPath = ambiguousPath
	})
	return b.fieldByPath, b.ambiguousPath
}

func estimateProjectedScanSchemaBundleBytes(cols []ColumnStoreColumn, fields []TypedStorageField) int64 {
	// Conservatively budget eager sourceColumns + fields + fieldByName AND lazy
	// typedColumnAdapterProjectedSchemaContext + RLS fieldByPath/ambiguousPath maps.
	n := max(len(cols), len(fields))
	total := int64(projectedScanSchemaBundleBaseBytes) + int64(n)*projectedScanSchemaBundlePerColBytes
	for i := range cols {
		total += int64(len(cols[i].Name)+len(cols[i].Path)) * 3
	}
	for i := range fields {
		total += int64(len(fields[i].Name)+len(fields[i].Path)) * 3
	}
	return total
}

func newProjectedScanSchemaBundle(cfg *ColumnStoreConfig, allowSchemaEvolution bool) *projectedScanSchemaBundle {
	fields := columnStoreTypedColumnPartFields(*cfg)
	fieldByName := make(map[string]TypedStorageField, len(fields)*2)
	for _, f := range fields {
		if f.Name != "" {
			fieldByName[f.Name] = f
		}
		if f.Path != "" {
			fieldByName[f.Path] = f
		}
	}
	sourceCols := make([]ColumnStoreColumn, len(cfg.Columns))
	copy(sourceCols, cfg.Columns)
	return &projectedScanSchemaBundle{
		key: projectedScanSchemaCacheKey{
			schemaHash:           cfg.SchemaHash,
			colCount:             len(cfg.Columns),
			allowSchemaEvolution: allowSchemaEvolution,
		},
		estimatedBytes: estimateProjectedScanSchemaBundleBytes(sourceCols, fields),
		sourceColumns:  sourceCols,
		fields:         fields,
		fieldByName:    fieldByName,
	}
}

func lookupOrBuildProjectedScanSchemaBundle(cfg *ColumnStoreConfig) *projectedScanSchemaBundle {
	if cfg == nil {
		return &projectedScanSchemaBundle{}
	}
	allowSchemaEvolution := cfg.Enabled && cfg.RetainedPayload == ColumnRetainedPayloadFull && len(cfg.Columns) > 1
	shardIdx := (cfg.SchemaHash ^ (cfg.SchemaHash >> 32) ^ uint64(len(cfg.Columns))) & (projectedScanSchemaCacheShardCount - 1)
	shard := &globalProjectedScanSchemaCache.shards[shardIdx]

	if b := shard.latest.Load(); b != nil && b.matches(cfg, allowSchemaEvolution) {
		return b
	}

	key := projectedScanSchemaCacheKey{
		schemaHash:           cfg.SchemaHash,
		colCount:             len(cfg.Columns),
		allowSchemaEvolution: allowSchemaEvolution,
	}
	shard.mu.RLock()
	if shard.entries != nil {
		if b := shard.entries[key]; b != nil && b.matches(cfg, allowSchemaEvolution) {
			shard.mu.RUnlock()
			shard.latest.Store(b)
			return b
		}
	}
	shard.mu.RUnlock()

	shard.mu.Lock()
	if shard.entries == nil {
		shard.entries = make(map[projectedScanSchemaCacheKey]*projectedScanSchemaBundle, 4)
	} else if b := shard.entries[key]; b != nil && b.matches(cfg, allowSchemaEvolution) {
		shard.mu.Unlock()
		shard.latest.Store(b)
		return b
	}
	b := newProjectedScanSchemaBundle(cfg, allowSchemaEvolution)
	if b.estimatedBytes > maxProjectedScanSchemaShardRetainedBytes {
		shard.mu.Unlock()
		return b
	}
	if old, exists := shard.entries[key]; exists {
		if old != nil {
			shard.retainedBytes -= old.estimatedBytes
		}
		delete(shard.entries, key)
	}
	for len(shard.entries) >= maxProjectedScanSchemaEntriesPerShard ||
		(len(shard.entries) > 0 && shard.retainedBytes+b.estimatedBytes > maxProjectedScanSchemaShardRetainedBytes) {
		for victimKey, victim := range shard.entries {
			if victim != nil {
				shard.retainedBytes -= victim.estimatedBytes
			}
			delete(shard.entries, victimKey)
			break
		}
	}
	shard.entries[key] = b
	shard.retainedBytes += b.estimatedBytes
	shard.latest.Store(b)
	shard.mu.Unlock()
	return b
}

func (p *projectedPayloadAdaptivePrefetcher) onGranuleMiss() {
	p.consecutiveMisses++
	if p.consecutiveMisses >= projectedPayloadPrefetchMissResetThresh {
		p.windowBlocks = projectedPayloadPrefetchInitWindowBlocks
	}
}

func (p *projectedPayloadAdaptivePrefetcher) blockIndexForFirstRow(firstRow int) int {
	if firstRow < 0 || len(p.firstColBlocks) == 0 {
		return p.blockStart
	}
	bi := p.cursorBlock
	if bi < p.blockStart {
		bi = p.blockStart
	}
	for bi < p.blockEnd && p.firstColBlocks[bi].Descriptor.FirstRow < firstRow {
		bi++
	}
	if bi < p.blockEnd && p.firstColBlocks[bi].Descriptor.FirstRow == firstRow {
		p.cursorBlock = bi
		return bi
	}
	return p.cursorBlock
}

func (p *projectedPayloadAdaptivePrefetcher) appendPayloadBlocks(fromBlock, maxSurviving int, dst []columnAssetByteRange) ([]columnAssetByteRange, int) {
	if len(p.payloadNames) == 0 || fromBlock >= p.blockEnd || maxSurviving <= 0 {
		return dst, fromBlock
	}
	rawLen := len(p.pview.raw)
	// Collect up to maxSurviving surviving block indices starting at fromBlock.
	var blkIdxsStack [64]int
	blkIdxs := blkIdxsStack[:0]
	nextBlock := fromBlock
	for nextBlock < p.blockEnd && len(blkIdxs) < maxSurviving {
		if len(p.keepBlock) == 0 || (nextBlock < len(p.keepBlock) && p.keepBlock[nextBlock]) {
			blkIdxs = append(blkIdxs, nextBlock)
		}
		nextBlock++
	}
	if len(blkIdxs) == 0 {
		return dst, nextBlock
	}
	addContractSec := func(sec typedcolumn.ColumnPartLayoutContractSection) {
		if sec.Offset < 0 || sec.Length <= 0 || sec.Offset > rawLen || sec.Length > rawLen-sec.Offset {
			return
		}
		if columnAssetVerifiedSectionCacheContains(p.rc.rootDir, p.ref, p.pview.fileIdentity, sec.Offset, sec.Length, sec.Checksum) {
			return
		}
		dst = append(dst, columnAssetByteRange{
			off:    p.ref.Offset + int64(sec.Offset),
			length: int64(sec.Length),
		})
	}
	for ci := range p.payloadNames {
		if (ci < len(p.skipPayload) && p.skipPayload[ci]) || p.wholeColAdvised[ci] {
			continue
		}
		physName := p.physNames[ci]
		colLC, ok := p.lc.Columns[physName]
		if !ok {
			p.wholeColAdvised[ci] = true
			continue
		}
		if colLC.HasOffsetsValues {
			addContractSec(colLC.Offsets)
			addContractSec(colLC.Values)
			p.wholeColAdvised[ci] = true
			continue
		}
		if columnAssetVerifiedSectionCacheContains(p.rc.rootDir, p.ref, p.pview.fileIdentity, colLC.Section.Offset, colLC.Section.Length, colLC.Section.Checksum) {
			p.wholeColAdvised[ci] = true
			continue
		}
		useBlockRanges := false
		if colLC.HasBlockCRC32() && colLC.BlockCount == len(p.firstColBlocks) && colLC.Section.Length > 0 {
			if colSec, okSec := findColumnPartImageColumnSection(p.image, typedcolumn.ColumnPartImageSectionColumnData, physName); okSec && colSec.Compression == typedcolumn.CompressionNone {
				if blocks, okBlocks := p.lc.ColumnBlocks(physName); okBlocks && len(blocks) == len(p.firstColBlocks) {
					useBlockRanges = true
					for _, bi := range blkIdxs {
						br := blocks[bi]
						if br.Length == 0 {
							continue
						}
						off := int64(br.Offset)
						length := int64(br.Length)
						if off >= 0 && off <= int64(rawLen) && length <= int64(rawLen)-off {
							dst = append(dst, columnAssetByteRange{
								off:    p.ref.Offset + off,
								length: length,
							})
						}
					}
				}
			}
		}
		if !useBlockRanges {
			addContractSec(colLC.Section)
			p.wholeColAdvised[ci] = true
		}
	}
	return dst, nextBlock
}

func (p *projectedPayloadAdaptivePrefetcher) adviseDictsAndInitialBlocks(modes map[string]typedColumnAdapterDictionaryMode) {
	if p == nil || p.pview.reader == nil || len(p.pview.reader.mmap) == 0 {
		return
	}
	remBudget := p.budgetBytes - p.advisedBytes
	if p.budgetBytes > 0 && remBudget <= 0 {
		return
	}
	var rawRangesStack [48]columnAssetByteRange
	rawRanges := rawRangesStack[:0]
	wantDLEN := p.includeDLEN && !p.dlenAdvised
	if len(modes) > 0 || wantDLEN {
		// When a part is split across intra-part sub-tasks, issue part-wide
		// dictionary/DLEN advice once across the group unless PartDictFilter
		// is requesting incremental per-column dicts.
		shouldAdvisePartDict := p.grp == nil || !p.allowBlockPrefetchWithDict || p.grp.payloadDictAdvised.CompareAndSwap(false, true)
		if shouldAdvisePartDict {
			rawRanges = appendColumnPartDictPrefetchRanges(
				p.rc, p.ref, p.pview, p.image, p.part, p.lc,
				modes, wantDLEN, remBudget, rawRanges,
			)
			if wantDLEN {
				p.dlenAdvised = true
			}
		}
	}
	if p.allowBlockPrefetchWithDict && len(p.payloadNames) > 0 && p.advisedUpToBlock < p.blockEnd {
		startBi := p.blockIndexForFirstRow(p.lastMatchedFirstRow)
		if startBi < p.advisedUpToBlock {
			startBi = p.advisedUpToBlock
		}
		var nextBi int
		rawRanges, nextBi = p.appendPayloadBlocks(startBi, p.windowBlocks, rawRanges)
		if nextBi > p.advisedUpToBlock {
			p.advisedUpToBlock = nextBi
			p.advisedAnyBlocks = true
		}
	}
	if len(rawRanges) == 0 {
		return
	}
	p.advisedBytes += madviseCoalescedColumnAssetRanges(p.pview.reader.mmap, rawRanges, remBudget)
}

func (p *projectedPayloadAdaptivePrefetcher) onBatchMatched(firstRow int) {
	if p == nil || len(p.payloadNames) == 0 || p.advisedUpToBlock >= p.blockEnd {
		return
	}
	remBudget := p.budgetBytes - p.advisedBytes
	if p.budgetBytes > 0 && remBudget <= 0 {
		return
	}
	p.consecutiveMisses = 0
	bi := p.blockIndexForFirstRow(firstRow)
	nextNeeded := bi + 1
	if nextNeeded > p.advisedUpToBlock {
		p.advisedUpToBlock = nextNeeded
	}
	if p.advisedUpToBlock >= p.blockEnd {
		return
	}
	inFlightSurviving := 0
	for b := nextNeeded; b < p.advisedUpToBlock; b++ {
		if len(p.keepBlock) == 0 || (b < len(p.keepBlock) && p.keepBlock[b]) {
			inFlightSurviving++
		}
	}
	if inFlightSurviving > p.windowBlocks/2 {
		return
	}
	if p.advisedAnyBlocks && p.windowBlocks < projectedPayloadPrefetchMaxWindowBlocks {
		p.windowBlocks *= 2
		if p.windowBlocks > projectedPayloadPrefetchMaxWindowBlocks {
			p.windowBlocks = projectedPayloadPrefetchMaxWindowBlocks
		}
	}
	var rawRangesStack [48]columnAssetByteRange
	rawRanges, nextBi := p.appendPayloadBlocks(p.advisedUpToBlock, p.windowBlocks, rawRangesStack[:0])
	if nextBi > p.advisedUpToBlock {
		p.advisedUpToBlock = nextBi
		p.advisedAnyBlocks = true
	}
	if len(rawRanges) == 0 {
		return
	}
	p.advisedBytes += madviseCoalescedColumnAssetRanges(p.pview.reader.mmap, rawRanges, remBudget)
}
