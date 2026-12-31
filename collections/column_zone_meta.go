package collections

import (
	"bufio"
	"bytes"
	"container/list"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/typedcolumn"
)

// ColumnMetadataAggOp identifies an aggregate answerable directly from
// typedcolumn part metadata (ColumnStats) without decoding column payloads.
type ColumnMetadataAggOp uint8

const (
	ColumnMetadataAggCountStar ColumnMetadataAggOp = iota + 1
	ColumnMetadataAggCount
	ColumnMetadataAggCountNonZero
	ColumnMetadataAggCountZero
	ColumnMetadataAggSum
	ColumnMetadataAggSumAddConst
	ColumnMetadataAggSumSubConst
	ColumnMetadataAggSumMulConst
	ColumnMetadataAggAvg
	ColumnMetadataAggMin
	ColumnMetadataAggMax
)

// ColumnMetadataAggSpec describes one metadata-direct aggregate request.
type ColumnMetadataAggSpec struct {
	Op     ColumnMetadataAggOp
	Column string
	Const  int64
}

// ColumnMetadataAggValue holds the computed result of one ColumnMetadataAggSpec.
type ColumnMetadataAggValue struct {
	HasValue bool
	IsFloat  bool
	IsString bool
	Int64    int64
	Float64  float64
	String   string
}

// ColumnMetadataAggResult holds the metadata-direct aggregate outputs and counters.
type ColumnMetadataAggResult struct {
	Values       []ColumnMetadataAggValue
	RowsExamined int64
	PartsScanned int64
}

// ColumnZoneOp identifies a zone-prunable predicate operator.
type ColumnZoneOp uint8

const (
	ColumnZoneOpEq ColumnZoneOp = iota + 1
	ColumnZoneOpNeq
	ColumnZoneOpLt
	ColumnZoneOpLte
	ColumnZoneOpGt
	ColumnZoneOpGte
	ColumnZoneOpIn
	ColumnZoneOpLike
	ColumnZoneOpContainsAny
)

// ColumnZonePredicate describes a conjunctive single-column predicate used to
// prune entire typedcolumn parts before decoding any column payloads.
type ColumnZonePredicate struct {
	Column          string
	Op              ColumnZoneOp
	IsString        bool
	IntVal          int64
	IntSet          []int64
	StrVal          string
	StrSet          []string
	CaseInsensitive bool
	Negated         bool
	// RequireNoNullsToPrune requires zone pruning to skip a part or granule
	// only when metadata proves the predicate evaluates to FALSE (never NULL)
	// for every skipped row. Used for leading conjuncts ahead of a fallible
	// residual predicate under SQL three-valued AND short-circuiting.
	RequireNoNullsToPrune bool
}

// ColumnTopKBound is a thread-safe dynamic threshold shared across workers
// during columnar Top-K scans to skip parts (and optionally granules) whose
// [Min, Max] cannot enter the Top-K. Callers must only tighten the bound once
// a bounded heap of size K is full and the boundary entry is non-null /
// non-missing.
type ColumnTopKBound struct {
	Column   string
	Desc     bool
	IsString bool
	mu       sync.Mutex
	active   atomic.Bool
	bound    atomic.Int64
	strBound atomic.Pointer[string]
}

// Update monotonically tightens the shared int64 threshold once a worker's
// bounded heap is full. Update is serialized under mu so concurrent
// initializations never clobber a tighter bound, while Current remains
// lock-free.
func (b *ColumnTopKBound) Update(val int64) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.active.Load() {
		b.bound.Store(val)
		b.active.Store(true)
		return
	}
	cur := b.bound.Load()
	if b.Desc {
		// DESC Top-K keeps largest values; worst in heap is smallest -> tighten upward.
		if val <= cur {
			return
		}
	} else {
		// ASC Top-K keeps smallest values; worst in heap is largest -> tighten downward.
		if val >= cur {
			return
		}
	}
	b.bound.Store(val)
}

// Current returns the current active int64 bound if any worker has filled its
// heap.
func (b *ColumnTopKBound) Current() (int64, bool) {
	if b == nil || !b.active.Load() {
		return 0, false
	}
	return b.bound.Load(), true
}

// UpdateString monotonically tightens the shared string threshold once a
// worker's bounded heap is full. UpdateString is serialized under mu so
// concurrent initializations never clobber a tighter bound, while StringCutoff
// remains lock-free.
func (b *ColumnTopKBound) UpdateString(val string) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if curPtr := b.strBound.Load(); curPtr != nil {
		cur := *curPtr
		if b.Desc {
			// DESC Top-K keeps largest strings; worst in heap is smallest -> tighten upward.
			if val <= cur {
				return
			}
		} else {
			// ASC Top-K keeps smallest strings; worst in heap is largest -> tighten downward.
			if val >= cur {
				return
			}
		}
	}
	v := strings.Clone(val)
	b.strBound.Store(&v)
}

// StringCutoff returns the current active string bound if any worker has
// filled its heap.
func (b *ColumnTopKBound) StringCutoff() (string, bool) {
	if b == nil {
		return "", false
	}
	p := b.strBound.Load()
	if p == nil {
		return "", false
	}
	return *p, true
}

func (b *ColumnTopKBound) hasActiveBound() bool {
	if b == nil {
		return false
	}
	if b.IsString {
		return b.strBound.Load() != nil
	}
	return b.active.Load()
}

func signedInt128ToBigInt(lo uint64, hi int64) *big.Int {
	b := big.NewInt(hi)
	b.Lsh(b, 64)
	var loBig big.Int
	loBig.SetUint64(lo)
	return b.Add(b, &loBig)
}

func bigIntToMetadataAggValue(total *big.Int) ColumnMetadataAggValue {
	if total.IsInt64() {
		return ColumnMetadataAggValue{HasValue: true, Int64: total.Int64()}
	}
	f, _ := new(big.Float).SetInt(total).Float64()
	return ColumnMetadataAggValue{HasValue: true, IsFloat: true, Float64: f}
}

func addInt64Overflows(a, b int64) bool {
	return (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b)
}

func subInt64Overflows(a, b int64) bool {
	return (b < 0 && a > math.MaxInt64+b) || (b > 0 && a < math.MinInt64+b)
}

func mulInt64Overflows(a, b int64) bool {
	if a == 0 || b == 0 {
		return false
	}
	if (a == math.MinInt64 && b == -1) || (b == math.MinInt64 && a == -1) {
		return true
	}
	prod := a * b
	return prod/b != a
}

func bigIntAddSignedInt128(acc *big.Int, lo uint64, hi int64) {
	if acc == nil {
		return
	}
	acc.Add(acc, signedInt128ToBigInt(lo, hi))
}

func columnMetadataAggSupportsIntStats(vt ColumnStoreValueType) bool {
	switch vt {
	case ColumnStoreValueInt64,
		ColumnStoreValueInt32,
		ColumnStoreValueInt16,
		ColumnStoreValueInt8,
		ColumnStoreValueUint32,
		ColumnStoreValueUint16,
		ColumnStoreValueUint8:
		return true
	default:
		return false
	}
}

func columnMetadataAggSupportsStringStats(f TypedStorageField) bool {
	return f.ValueType == ColumnStoreValueString && f.Dictionary
}

// ColumnStoreActivePartCount returns the number of active non-delete physical
// parts in the collection's current column manifest without decoding any .tca
// asset payloads. Returns (0, nil) when column storage is not enabled or empty,
// and propagates snapshot errors fail-closed.
func (c *Collection) ColumnStoreActivePartCount(ctx context.Context) (int, error) {
	if c == nil {
		return 0, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	view, closeView, err := c.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if closeView != nil {
		defer closeView()
	}
	if err != nil {
		if errors.Is(err, errColumnPhysicalNoActiveManifest) {
			return 0, nil
		}
		return 0, err
	}
	if !view.ColumnStoreEnabled {
		return 0, nil
	}
	count := 0
	for _, ref := range view.AssetRefs {
		if ref.Reason != ColumnPublishOperationDelete {
			count++
		}
	}
	return count, nil
}

type boundRLSMetaEq struct {
	field string
	val   string
}

// QueryColumnMetadataAggregates answers unfiltered global aggregates directly
// from typedcolumn part ColumnStats and string dictionary metadata with zero
// column payload decoding (GranulesDecoded == 0, PrimaryDocsRead == 0). Returns
// ErrColumnQueryPlanUnsupported fail-closed whenever the collection has
// mutations, lacks typedcolumn parts, or any part lacks valid stats for a
// requested column.
func (c *Collection) QueryColumnMetadataAggregates(
	ctx context.Context,
	specs []ColumnMetadataAggSpec,
) (ColumnMetadataAggResult, error) {
	return c.queryColumnMetadataAggregates(ctx, specs, nil)
}

// QueryColumnMetadataAggregatesForBoundRLSEq answers global aggregates strictly
// from typedcolumn part metadata (zero column payload decoding, zero internal
// row/column fallback scans) for a single-tenant equality RLS predicate already
// bound by the query planner. If RLS is disabled, the live policy drifted from
// the bound (tenantField, tenantVal) equality predicate, or any part is mixed
// or requires document fallback, it returns ErrColumnQueryPlanUnsupported so
// the caller falls back cleanly to its tenant-filtered execution plan.
func (c *Collection) QueryColumnMetadataAggregatesForBoundRLSEq(
	ctx context.Context,
	specs []ColumnMetadataAggSpec,
	tenantField, tenantVal string,
) (ColumnMetadataAggResult, error) {
	return c.queryColumnMetadataAggregates(ctx, specs, &boundRLSMetaEq{
		field: tenantField,
		val:   tenantVal,
	})
}

func (c *Collection) queryColumnMetadataAggregates(
	ctx context.Context,
	specs []ColumnMetadataAggSpec,
	boundRLS *boundRLSMetaEq,
) (ColumnMetadataAggResult, error) {
	if c == nil {
		return ColumnMetadataAggResult{}, errCollectionNil
	}
	if len(specs) == 0 {
		return ColumnMetadataAggResult{}, fmt.Errorf("%w: empty metadata aggregate specs", ErrColumnQueryPlanUnsupported)
	}
	for _, sp := range specs {
		switch sp.Op {
		case ColumnMetadataAggCountStar,
			ColumnMetadataAggCount,
			ColumnMetadataAggCountNonZero,
			ColumnMetadataAggCountZero,
			ColumnMetadataAggSum,
			ColumnMetadataAggSumAddConst,
			ColumnMetadataAggSumSubConst,
			ColumnMetadataAggSumMulConst,
			ColumnMetadataAggAvg,
			ColumnMetadataAggMin,
			ColumnMetadataAggMax:
		default:
			return ColumnMetadataAggResult{}, fmt.Errorf("%w: unsupported metadata aggregate op %d", ErrColumnQueryPlanUnsupported, sp.Op)
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ColumnMetadataAggResult{}, err
	}
	var (
		rlsTenantFilter bool
		rlsTenantCol    string
		rlsTenantVal    string
	)
	if boundRLS != nil {
		if !c.RLSEnabled() {
			return ColumnMetadataAggResult{}, fmt.Errorf("%w: bound RLS metadata aggregate declined because RLS is no longer enabled", ErrColumnQueryPlanUnsupported)
		}
		rlsRes, err := c.ResolveRLSRead(ctx)
		if err != nil {
			return ColumnMetadataAggResult{}, err
		}
		if rlsRes.Bypass ||
			rlsRes.RowCheckRequired ||
			rlsRes.Policy.ReadFilter != nil ||
			len(rlsRes.Predicates) != 1 ||
			rlsRes.Predicates[0].IsInt64 ||
			rlsRes.Predicates[0].Op != RLSPredicateEq ||
			rlsRes.Predicates[0].Field != boundRLS.field ||
			rlsRes.Predicates[0].StrVal != boundRLS.val {
			return ColumnMetadataAggResult{}, fmt.Errorf("%w: bound RLS metadata aggregate declined due to policy drift", ErrColumnQueryPlanUnsupported)
		}
		rlsTenantFilter = true
		rlsTenantCol = boundRLS.field
		rlsTenantVal = boundRLS.val
	} else if c.RLSEnabled() {
		rlsRes, err := c.ResolveRLSRead(ctx)
		if err != nil {
			return ColumnMetadataAggResult{}, err
		}
		if !rlsRes.Bypass {
			if rlsRes.RowCheckRequired || len(rlsRes.Predicates) != 1 || rlsRes.Predicates[0].IsInt64 || rlsRes.Predicates[0].Op != RLSPredicateEq {
				return ColumnMetadataAggResult{}, fmt.Errorf("%w: metadata-direct global aggregates are disabled when RLS is enabled", ErrColumnQueryPlanUnsupported)
			}
			rlsTenantFilter = true
			rlsTenantCol = rlsRes.Predicates[0].Field
			rlsTenantVal = rlsRes.Predicates[0].StrVal
		}
	}

	if err := c.flushBufferedWrites(); err != nil {
		return ColumnMetadataAggResult{}, err
	}

	view, closeView, err := c.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if closeView != nil {
		defer closeView()
	}
	if err != nil {
		if strings.Contains(err.Error(), "requires active column manifest") {
			return ColumnMetadataAggResult{}, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
		}
		return ColumnMetadataAggResult{}, err
	}
	if !view.ColumnStoreEnabled {
		return ColumnMetadataAggResult{}, fmt.Errorf("%w: typed storage not enabled", ErrColumnQueryPlanUnsupported)
	}
	var rlsFullJSONPayload bool
	if rlsTenantFilter {
		// Fail closed unless the stored tenant column is guaranteed to agree
		// with document-level RLS: column-only RetainedPayloadNone, strict
		// typed RowSchema, or JSON/template-v1 formats (which share canonical
		// last-key-wins semantics). BSON retains first-key-wins semantics and
		// stays fail-closed unless RetainedPayload=none.
		meta := c.currentMeta()
		docFmt := normalizedDocumentFormat(meta.Options.DocumentFormat)
		if view.FullConfig.RetainedPayload != ColumnRetainedPayloadNone &&
			meta.Options.RowSchema == nil &&
			docFmt != DocumentFormatJSON &&
			docFmt != DocumentFormatTemplateV1 {
			return ColumnMetadataAggResult{}, fmt.Errorf("%w: metadata-direct RLS aggregates require RetainedPayload=none, strict RowSchema, or JSON/template-v1 format to guarantee agreement with document-level RLS", ErrColumnQueryPlanUnsupported)
		}
		rlsFullJSONPayload = view.FullConfig.RetainedPayload != ColumnRetainedPayloadNone &&
			meta.Options.RowSchema == nil &&
			docFmt == DocumentFormatJSON
	}
	if view.MutationParts != 0 {
		return ColumnMetadataAggResult{}, fmt.Errorf("%w: metadata aggregates require insert-only manifest", ErrColumnQueryPlanUnsupported)
	}
	if len(view.AssetRefs) == 0 {
		out := make([]ColumnMetadataAggValue, len(specs))
		for i, sp := range specs {
			if sp.Op == ColumnMetadataAggCountStar ||
				sp.Op == ColumnMetadataAggCount ||
				sp.Op == ColumnMetadataAggCountNonZero ||
				sp.Op == ColumnMetadataAggCountZero {
				out[i] = ColumnMetadataAggValue{HasValue: true, Int64: 0}
			}
		}
		return ColumnMetadataAggResult{Values: out}, nil
	}
	if len(view.TypedColumnPartRefs) == 0 {
		return ColumnMetadataAggResult{}, fmt.Errorf("%w: no typed_column_part assets in manifest", ErrColumnQueryPlanUnsupported)
	}

	fields := columnStoreTypedColumnPartFields(view.FullConfig)
	fieldByName := make(map[string]TypedStorageField, len(fields)*2)
	for _, f := range fields {
		if f.Name != "" {
			fieldByName[f.Name] = f
		}
		if f.Path != "" {
			fieldByName[f.Path] = f
		}
	}
	resolvedCols := make([]string, len(specs))
	resolvedPaths := make([]string, len(specs))
	resolvedIsString := make([]bool, len(specs))
	resolvedNullable := make([]bool, len(specs))
	specStringIdx := make([]int, len(specs))
	for i := range specStringIdx {
		specStringIdx[i] = -1
	}
	needIntStats := false
	var stringCols []string
	stringColsIdx := make(map[string]int)
	for i, sp := range specs {
		if sp.Op == ColumnMetadataAggCountStar {
			continue
		}
		f, ok := fieldByName[sp.Column]
		if !ok {
			return ColumnMetadataAggResult{}, fmt.Errorf("%w: column %q not declared in typed storage", ErrColumnQueryPlanUnsupported, sp.Column)
		}
		name := f.Name
		if name == "" {
			name = f.Path
		}
		path := f.Path
		if path == "" {
			path = name
		}
		resolvedCols[i] = name
		resolvedPaths[i] = path
		resolvedNullable[i] = f.Nullable
		if columnMetadataAggSupportsIntStats(f.ValueType) {
			needIntStats = true
			continue
		}
		if f.ValueType == ColumnStoreValueString && f.Dictionary &&
			(sp.Op == ColumnMetadataAggMin || sp.Op == ColumnMetadataAggMax) {
			resolvedIsString[i] = true
			idx, seen := stringColsIdx[name]
			if !seen {
				idx = len(stringCols)
				stringColsIdx[name] = idx
				stringCols = append(stringCols, name)
			}
			specStringIdx[i] = idx
			continue
		}
		return ColumnMetadataAggResult{}, fmt.Errorf("%w: column %q (type=%s) unsupported for metadata aggregate op %d", ErrColumnQueryPlanUnsupported, sp.Column, f.ValueType, sp.Op)
	}

	rlsTenantStringIdx := -1
	if rlsTenantFilter {
		// Resolve strictly by document Path and reject cross-namespace
		// Name/Path collisions so neither metadata lookup nor the mixed-part
		// fallback can ever bind the tenant predicate to a different column.
		var tf TypedStorageField
		matchCount := 0
		for _, f := range fields {
			if f.Path == rlsTenantCol {
				tf = f
				matchCount++
			}
		}
		if matchCount != 1 || tf.Nullable || tf.ValueType != ColumnStoreValueString || !tf.Dictionary {
			return ColumnMetadataAggResult{}, fmt.Errorf("%w: metadata-direct global aggregates are disabled when RLS is enabled", ErrColumnQueryPlanUnsupported)
		}
		name := tf.Name
		if name == "" {
			name = tf.Path
		}
		for _, other := range fields {
			if other.Path == rlsTenantCol {
				continue
			}
			if other.Name == name || other.Path == name || other.Name == rlsTenantCol {
				return ColumnMetadataAggResult{}, fmt.Errorf("%w: ambiguous RLS storage column %q for path %q", ErrColumnQueryPlanUnsupported, name, rlsTenantCol)
			}
		}
		// Reject aggregate column identifiers (both requested sp.Column and
		// resolved storage name) that collide with another field's Name or
		// Path regardless of declaration order so mixed-part fallback always
		// aggregates the exact field.
		for i, sp := range specs {
			if sp.Op == ColumnMetadataAggCountStar || resolvedCols[i] == "" {
				continue
			}
			for _, target := range [2]string{sp.Column, resolvedCols[i]} {
				if target == "" {
					continue
				}
				hits := 0
				for _, other := range fields {
					if other.Name == target || other.Path == target {
						hits++
					}
				}
				if hits > 1 {
					return ColumnMetadataAggResult{}, fmt.Errorf("%w: ambiguous aggregate column %q across Name/Path namespaces", ErrColumnQueryPlanUnsupported, sp.Column)
				}
			}
		}
		if rlsFullJSONPayload &&
			(!utf8.ValidString(rlsTenantVal) ||
				strings.ContainsRune(rlsTenantVal, utf8.RuneError) ||
				!utf8.ValidString(rlsTenantCol) ||
				strings.ContainsRune(rlsTenantCol, utf8.RuneError)) {
			if boundRLS != nil {
				return ColumnMetadataAggResult{}, fmt.Errorf("%w: bound RLS metadata aggregate requires row fallback for replacement/invalid UTF-8 tenant value or field", ErrColumnQueryPlanUnsupported)
			}
			// Pre-upgrade full-JSON tenant dictionaries may contain raw invalid
			// UTF-8 member names or values that document-level RLS normalizes
			// to U+FFFD; evaluate directly over retained documents without
			// trusting the tenant dictionary and without exposing an error oracle.
			return c.queryColumnMetadataAggregatesRetainedRLSFallback(ctx, specs, resolvedPaths, resolvedIsString)
		}
		idx, seen := stringColsIdx[name]
		if !seen {
			idx = len(stringCols)
			stringColsIdx[name] = idx
			stringCols = append(stringCols, name)
		}
		rlsTenantStringIdx = idx
	}

	refsByGeneration, err := typedColumnPhysicalQueryRefsByGeneration(view)
	if err != nil {
		return ColumnMetadataAggResult{}, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
	}
	if err := validateTypedColumnMultipartAssetPairing(refsByGeneration, view.AssetRefs); err != nil {
		return ColumnMetadataAggResult{}, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
	}

	type metaPartTask struct {
		typedRef columnManifestAssetRefForScan
	}
	tasks := make([]metaPartTask, 0, len(view.AssetRefs))
	for _, physical := range view.AssetRefs {
		if physical.Reason == ColumnPublishOperationDelete {
			continue
		}
		typedRef, ok := refsByGeneration[physical.Ref.Generation]
		if !ok {
			return ColumnMetadataAggResult{}, fmt.Errorf("%w: missing typed_column_part for generation %d", ErrColumnQueryPlanUnsupported, physical.Ref.Generation)
		}
		tasks = append(tasks, metaPartTask{typedRef: typedRef})
	}
	if len(tasks) == 0 {
		out := make([]ColumnMetadataAggValue, len(specs))
		for i, sp := range specs {
			if sp.Op == ColumnMetadataAggCountStar ||
				sp.Op == ColumnMetadataAggCount ||
				sp.Op == ColumnMetadataAggCountNonZero ||
				sp.Op == ColumnMetadataAggCountZero {
				out[i] = ColumnMetadataAggValue{HasValue: true, Int64: 0}
			}
		}
		return ColumnMetadataAggResult{Values: out}, nil
	}

	// Wave B1b: When a verified compact generation-level zone & stats summary
	// covers all live immutable parts (insert-only, no RLS), answer COUNT(*),
	// int64, and bounded dictionary-string MIN/MAX aggregates directly from the
	// single <100 KB summary with 0 .tca part opens or reads. Fail closed if the
	// sidecar is present and corrupted; cleanly fall back to per-part reads if
	// any requested string column is omitted (e.g. wide string > 64B or v1 sidecar).
	if !rlsTenantFilter {
		genSummary, hasGenSummary, genSummaryErr := loadColumnGenerationSummaryForView(view)
		if genSummaryErr != nil {
			return ColumnMetadataAggResult{}, genSummaryErr
		}
		if err := ctx.Err(); err != nil {
			return ColumnMetadataAggResult{}, err
		}
		if hasGenSummary {
			taskRefs := make([]ColumnAssetRef, len(tasks))
			for i := range tasks {
				taskRefs[i] = tasks[i].typedRef.Ref
			}
			res, covered, err := evaluateMetadataAggregatesFromGenerationSummary(
				ctx,
				genSummary,
				taskRefs,
				specs,
				resolvedCols,
				resolvedIsString,
				resolvedNullable,
			)
			if err != nil {
				return ColumnMetadataAggResult{}, err
			}
			if covered {
				return res, nil
			}
		}
	}

	type aggAcc struct {
		count  int64
		sumBig *big.Int
		hasMin bool
		minVal int64
		minStr string
		hasMax bool
		maxVal int64
		maxStr string
	}
	makeAccs := func() []aggAcc {
		a := make([]aggAcc, len(specs))
		for i, sp := range specs {
			switch sp.Op {
			case ColumnMetadataAggSum, ColumnMetadataAggSumAddConst, ColumnMetadataAggSumSubConst, ColumnMetadataAggSumMulConst, ColumnMetadataAggAvg:
				a[i].sumBig = new(big.Int)
			}
		}
		return a
	}

	workers := 1
	if len(tasks) > 1 && (len(stringCols) > 0 || len(tasks) >= 8) {
		workers = runtime.GOMAXPROCS(0)
		if workers < 1 {
			workers = 1
		}
		if workers > len(tasks) {
			workers = len(tasks)
		}
	}

	type workerResult struct {
		accs         []aggAcc
		totalRows    int64
		partsScanned int64
	}
	results := make([]workerResult, workers)
	cacheable := len(stringCols) > 0 && view.ColumnAssetRootDir != ""

	var (
		nextTask         atomic.Int64
		firstErr         error
		errOnce          sync.Once
		cancelFlag       atomic.Bool
		sawMixed         atomic.Bool
		sawInvalidBounds atomic.Bool
		prefetchSeedOnce sync.Once
	)
	var metaPrefetcher *columnPartLookaheadPrefetcher
	if len(tasks) > 1 {
		metaTaskRefs := make([]ColumnAssetRef, len(tasks))
		for i := range tasks {
			metaTaskRefs[i] = tasks[i].typedRef.Ref
		}
		cleanMetaRoot := ""
		if view.ColumnAssetRootDir != "" {
			cleanMetaRoot = filepath.Clean(view.ColumnAssetRootDir)
		}
		metaPrefetcher = newColumnPartLookaheadPrefetcher(
			metaTaskRefs,
			workers,
			nil,
			len(stringCols) > 0,
			false,
			cleanMetaRoot,
			view.ColumnAssetRootDir != "",
		)
	}
	setErr := func(e error) {
		if e != nil {
			errOnce.Do(func() {
				firstErr = e
				cancelFlag.Store(true)
			})
		}
	}

	runWorker := func(workerID int) {
		rc, err := newColumnPhysicalAssetReadCacheForView(view, ColumnAssetReadIntegrityCachedVerify)
		if err != nil {
			setErr(err)
			return
		}
		rc.returnViews = true
		defer func() { _ = rc.close() }()

		if metaPrefetcher != nil {
			prefetchSeedOnce.Do(func() {
				metaPrefetcher.seedInitial(&rc)
			})
		}

		var ws columnMetaWorkerScratch
		defer ws.close()

		localAccs := makeAccs()
		var localRows int64
		var localParts int64
		var rawScratch []byte
		partStrVals := make([]columnMetaStringMinMax, len(stringCols))
		var missedCols []string
		var missedIdx map[string]int
		var missedVals []columnMetaStringMinMax
		if len(stringCols) > 0 {
			missedCols = make([]string, 0, len(stringCols))
			missedIdx = make(map[string]int, len(stringCols))
			missedVals = make([]columnMetaStringMinMax, len(stringCols))
		}

		prevTaskIdx := -1
		defer func() {
			if metaPrefetcher != nil && prevTaskIdx >= 0 {
				metaPrefetcher.onTaskDone(prevTaskIdx)
			}
		}()

		for {
			if metaPrefetcher != nil && prevTaskIdx >= 0 {
				metaPrefetcher.onTaskDone(prevTaskIdx)
				prevTaskIdx = -1
			}
			if cancelFlag.Load() || ctx.Err() != nil {
				if ctx.Err() != nil {
					setErr(ctx.Err())
				}
				return
			}
			taskIdx := int(nextTask.Add(1) - 1)
			if taskIdx >= len(tasks) {
				break
			}
			prevTaskIdx = taskIdx
			if metaPrefetcher != nil {
				metaPrefetcher.onTaskStart(taskIdx, &rc)
			}
			ref := tasks[taskIdx].typedRef.Ref
			partCacheable := cacheable && ref.Checksum != 0 && ref.Length > 0
			headerKey, hasHeaderKey := columnPartHeaderCacheKeyForRef(view.ColumnAssetRootDir, ref)

			var (
				rowCount      int
				metaSummary   typedColumnAdapterMetadataPartSummary
				haveRowCount  bool
				haveIntMeta   bool
				allStringHits bool
				cachedRows    int
			)
			lookupStringMinMax := func() {
				missedCols = missedCols[:0]
				if partCacheable {
					allStringHits = true
					for si, colName := range stringCols {
						key, ok := columnMetaStringMinMaxCacheKeyForRef(view.ColumnAssetRootDir, ref, colName)
						if ok {
							if cv, hit := globalColumnMetaStringMinMaxCache.get(key); hit {
								partStrVals[si] = columnMetaStringMinMax{
									found:    cv.found,
									hasValue: cv.hasValue,
									minStr:   cv.minStr,
									maxStr:   cv.maxStr,
								}
								cachedRows = cv.rows
								continue
							}
						}
						allStringHits = false
						missedCols = append(missedCols, colName)
					}
				} else {
					allStringHits = false
					missedCols = append(missedCols, stringCols...)
				}
			}

			// When the segment is already verified in the persistent mmap pool,
			// consult cross-query metadata caches before reading or re-parsing
			// raw part bytes.
			poolIdent, fullVerifiedInPool, metaVerifiedInPool, verifyErr := rc.verifiedPersistentPoolIdentity(ref)
			if verifyErr != nil {
				setErr(verifyErr)
				return
			}
			verifiedInPool := fullVerifiedInPool || metaVerifiedInPool
			if verifiedInPool {
				if len(stringCols) > 0 {
					lookupStringMinMax()
					if allStringHits {
						rowCount = cachedRows
						haveRowCount = true
					}
				}
				if hasHeaderKey {
					if cached, ok := globalColumnPartHeaderCache.get(headerKey); ok {
						if needIntStats {
							if cached.statsParsed && cached.statsVerif.verifiedForPersistentPool(rc.rootDir, ref, poolIdent, fullVerifiedInPool) {
								metaSummary = typedColumnAdapterMetadataPartSummary{
									Rows:        cached.imageHeader.Rows,
									HasIntStats: cached.hasIntStats,
									IntStats:    cached.intMeta,
								}
								rowCount = cached.imageHeader.Rows
								haveIntMeta = true
								haveRowCount = true
							}
						} else if !haveRowCount {
							rowCount = cached.imageHeader.Rows
							haveRowCount = true
						}
					}
				}
			}

			needRaw := (needIntStats && !haveIntMeta) ||
				(len(stringCols) > 0 && !allStringHits) ||
				!haveRowCount

			if needRaw {
				pview, usedLazy, lazyErr := rc.acquireProjectedMappedView(ref)
				if lazyErr != nil {
					setErr(lazyErr)
					return
				}
				var raw []byte
				var lc *columnPartLayoutChecksums
				var lazyHeaderImg typedcolumn.ColumnPartImage
				var hasLazyHeaderImg bool
				var statsVerif columnPartStatsVerification
				if usedLazy {
					raw = pview.raw
					if pview.sectionScoped {
						hdrImg, parseErr := typedcolumn.ParseColumnPartImage(raw)
						if parseErr != nil {
							setErr(parseErr)
							return
						}
						lazyHeaderImg = hdrImg
						hasLazyHeaderImg = true
						var metaErr error
						lc, metaErr = verifyColumnPartMetadataSections(&rc, ref, pview, hdrImg, false, hasHeaderKey)
						if metaErr != nil {
							setErr(metaErr)
							return
						}
						if lc != nil {
							verifyDesc := false
							if needIntStats {
								if lc.HasColumnStats {
									if statsErr := verifyColumnPartColumnStatsSection(&rc, ref, pview, hdrImg, lc); statsErr != nil {
										setErr(statsErr)
										return
									}
									statsVerif = columnPartStatsVerification{
										verified:     true,
										fileIdentity: pview.fileIdentity,
										statsOffset:  lc.ColumnStats.Offset,
										statsLength:  lc.ColumnStats.Length,
										statsCRC32:   lc.ColumnStats.Checksum,
									}
								} else if _, hasStats, secErr := hdrImg.ColumnStatsSection(); secErr != nil {
									setErr(secErr)
									return
								} else if hasStats {
									// Legacy v2/v3 layout contracts omit a ColumnStats CRC32.
									// Verify the full part fail-closed before reading or caching stats.
									if fullErr := rc.verifyReadChecksum(pview.raw, ref, pview.reader); fullErr != nil {
										setErr(fullErr)
										return
									}
									statsVerif = columnPartStatsVerification{
										verified:     true,
										fullPart:     true,
										fileIdentity: pview.fileIdentity,
									}
								} else {
									verifyDesc = true
									statsVerif = columnPartStatsVerification{
										verified:     true,
										fileIdentity: pview.fileIdentity,
									}
								}
							} else if lc.Version < typedcolumn.ColumnPartLayoutContractVersionV4 {
								verifyDesc = true
							}
							if verifyDesc {
								if descErr := verifyColumnPartSectionChecksum(&rc, ref, pview, "descriptor", lc.Descriptor); descErr != nil {
									setErr(descErr)
									return
								}
							}
							if hasHeaderKey {
								lc = globalColumnPartHeaderCache.putLayoutChecksums(headerKey, lc)
							}
							columnAssetVerifiedSectionCacheStore(rc.rootDir, ref, pview.fileIdentity, columnAssetVerifiedPartMetaSentinelOffset, 0, 0)
						} else {
							// verifyColumnPartMetadataSections fell back to full-part verification.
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
				} else {
					raw, err = rc.read(ref, rawScratch)
					if err != nil {
						setErr(err)
						return
					}
					rawScratch = raw
					statsVerif = columnPartStatsVerification{
						verified: true,
						fullPart: true,
					}
				}

				if len(stringCols) > 0 && !verifiedInPool {
					lookupStringMinMax()
				}

				if needIntStats && !haveIntMeta {
					metaSummary, _, err = lookupOrParseColumnPartMetadataSummaryVerifiedCached(view.ColumnAssetRootDir, ref, raw, true, statsVerif)
					if err != nil {
						setErr(err)
						return
					}
					rowCount = metaSummary.Rows
					haveIntMeta = true
					haveRowCount = true
				}

				if len(stringCols) > 0 {
					if allStringHits {
						if !haveRowCount {
							rowCount = cachedRows
							haveRowCount = true
						}
					} else {
						var image typedcolumn.ColumnPartImage
						if hasLazyHeaderImg {
							image = lazyHeaderImg
							if hasHeaderKey {
								globalColumnPartHeaderCache.putHeader(headerKey, image)
							}
						} else {
							image, _, err = lookupOrParseColumnPartImageCached(view.ColumnAssetRootDir, ref, raw)
							if err != nil {
								setErr(err)
								return
							}
						}
						if !haveRowCount {
							rowCount = image.Rows
							haveRowCount = true
						}
						partGranules := columnPartImageGranuleCount(image)
						if rowCount > 0 {
							if usedLazy && pview.sectionScoped && lc != nil {
								if dictErr := verifyColumnPartDictionarySectionIfCompact(&rc, ref, pview, image, nil, lc, missedCols); dictErr != nil {
									setErr(dictErr)
									return
								}
							}
							clear(missedIdx)
							for mi, colName := range missedCols {
								missedIdx[colName] = mi
							}
							subOut := missedVals[:len(missedCols)]
							if err := extractColumnPartStringDictMinMax(image, raw, missedIdx, subOut, &ws); err != nil {
								setErr(fmt.Errorf("%w: string dictionary metadata decode: %v", ErrColumnQueryPlanUnsupported, err))
								return
							}
							for mi, colName := range missedCols {
								si := stringColsIdx[colName]
								partStrVals[si] = subOut[mi]
								if partCacheable {
									if k, ok := columnMetaStringMinMaxCacheKeyForRef(view.ColumnAssetRootDir, ref, colName); ok {
										globalColumnMetaStringMinMaxCache.put(k, columnMetaStringMinMaxCacheVal{
											rows:     rowCount,
											granules: partGranules,
											found:    subOut[mi].found,
											hasValue: subOut[mi].hasValue,
											minStr:   subOut[mi].minStr,
											maxStr:   subOut[mi].maxStr,
										})
									}
								}
							}
						} else {
							for _, colName := range missedCols {
								si := stringColsIdx[colName]
								partStrVals[si] = columnMetaStringMinMax{}
								if partCacheable {
									if k, ok := columnMetaStringMinMaxCacheKeyForRef(view.ColumnAssetRootDir, ref, colName); ok {
										globalColumnMetaStringMinMaxCache.put(k, columnMetaStringMinMaxCacheVal{rows: 0, granules: partGranules})
									}
								}
							}
						}
					}
				} else if !haveRowCount {
					var image typedcolumn.ColumnPartImage
					if hasLazyHeaderImg {
						image = lazyHeaderImg
						if hasHeaderKey {
							globalColumnPartHeaderCache.putHeader(headerKey, image)
						}
					} else {
						image, _, err = lookupOrParseColumnPartImageCached(view.ColumnAssetRootDir, ref, raw)
						if err != nil {
							setErr(err)
							return
						}
					}
					rowCount = image.Rows
					haveRowCount = true
				}
			}

			if rlsTenantFilter {
				if rowCount == 0 {
					continue
				}
				sv := partStrVals[rlsTenantStringIdx]
				if !sv.found || !sv.hasValue {
					// Missing or null tenant dictionary stats: fall back
					// internally so callers never observe an error oracle
					// about other tenants' part contents.
					sawMixed.Store(true)
					cancelFlag.Store(true)
					return
				}
				if rlsFullJSONPayload && (!utf8.ValidString(sv.minStr) || !utf8.ValidString(sv.maxStr)) {
					// Pre-upgrade part with invalid-UTF-8 tenant dictionary
					// bounds: fall back internally to retained documents so
					// callers never observe an error oracle from unrelated parts.
					sawInvalidBounds.Store(true)
					cancelFlag.Store(true)
					return
				}
				if sv.maxStr < rlsTenantVal || sv.minStr > rlsTenantVal {
					// Disjoint part: provably zero rows visible to this tenant.
					continue
				}
				if sv.minStr != rlsTenantVal || sv.maxStr != rlsTenantVal {
					// Mixed part spanning multiple tenants: record and fall back
					// internally after scan so callers never observe an error
					// oracle distinguishing disjoint vs mixed tenant ranges.
					sawMixed.Store(true)
					cancelFlag.Store(true)
					return
				}
			}

			localRows += int64(rowCount)
			localParts++

			for i, sp := range specs {
				if sp.Op == ColumnMetadataAggCountStar {
					localAccs[i].count += int64(rowCount)
					continue
				}
				if resolvedIsString[i] {
					if rowCount == 0 {
						continue
					}
					sv := partStrVals[specStringIdx[i]]
					if !sv.hasValue {
						if !resolvedNullable[i] {
							setErr(fmt.Errorf("%w: missing string dictionary values for non-null column %q", ErrColumnQueryPlanUnsupported, resolvedCols[i]))
							return
						}
						continue
					}
					if sp.Op == ColumnMetadataAggMin {
						if !localAccs[i].hasMin || sv.minStr < localAccs[i].minStr {
							localAccs[i].minStr = sv.minStr
							localAccs[i].hasMin = true
						}
					} else {
						if !localAccs[i].hasMax || sv.maxStr > localAccs[i].maxStr {
							localAccs[i].maxStr = sv.maxStr
							localAccs[i].hasMax = true
						}
					}
					continue
				}
				if !metaSummary.HasIntStats {
					setErr(fmt.Errorf("%w: missing column stats section", ErrColumnQueryPlanUnsupported))
					return
				}
				st, ok := metaSummary.IntStats[resolvedCols[i]]
				if !ok {
					setErr(fmt.Errorf("%w: missing int64 column stats for %q", ErrColumnQueryPlanUnsupported, resolvedCols[i]))
					return
				}
				switch sp.Op {
				case ColumnMetadataAggCount:
					localAccs[i].count += int64(st.ValueCount)
				case ColumnMetadataAggCountNonZero:
					if !st.HasZeroCount {
						setErr(fmt.Errorf("%w: missing zero_count stats for %q", ErrColumnQueryPlanUnsupported, resolvedCols[i]))
						return
					}
					if st.ValueCount < 0 || st.ZeroCount > uint64(st.ValueCount) {
						setErr(fmt.Errorf("%w: invalid zero_count=%d value_count=%d for %q", ErrColumnQueryPlanUnsupported, st.ZeroCount, st.ValueCount, resolvedCols[i]))
						return
					}
					localAccs[i].count += int64(uint64(st.ValueCount) - st.ZeroCount)
				case ColumnMetadataAggCountZero:
					if !st.HasZeroCount {
						setErr(fmt.Errorf("%w: missing zero_count stats for %q", ErrColumnQueryPlanUnsupported, resolvedCols[i]))
						return
					}
					if st.ValueCount < 0 || st.ZeroCount > uint64(st.ValueCount) {
						setErr(fmt.Errorf("%w: invalid zero_count=%d value_count=%d for %q", ErrColumnQueryPlanUnsupported, st.ZeroCount, st.ValueCount, resolvedCols[i]))
						return
					}
					localAccs[i].count += int64(st.ZeroCount)
				case ColumnMetadataAggSum, ColumnMetadataAggSumAddConst, ColumnMetadataAggSumSubConst, ColumnMetadataAggSumMulConst, ColumnMetadataAggAvg:
					if !st.SumValid && !st.HasSum128 {
						setErr(fmt.Errorf("%w: part int64 sum overflow for %q", ErrColumnQueryPlanUnsupported, resolvedCols[i]))
						return
					}
					if st.ValueCount > 0 && (sp.Op == ColumnMetadataAggSumAddConst || sp.Op == ColumnMetadataAggSumSubConst || sp.Op == ColumnMetadataAggSumMulConst) {
						if !st.HasMinMax {
							setErr(fmt.Errorf("%w: missing min/max stats for affine sum on %q", ErrColumnQueryPlanUnsupported, resolvedCols[i]))
							return
						}
						var overflows bool
						switch sp.Op {
						case ColumnMetadataAggSumAddConst:
							overflows = addInt64Overflows(st.Min, sp.Const) || addInt64Overflows(st.Max, sp.Const)
						case ColumnMetadataAggSumSubConst:
							overflows = subInt64Overflows(st.Min, sp.Const) || subInt64Overflows(st.Max, sp.Const)
						case ColumnMetadataAggSumMulConst:
							overflows = mulInt64Overflows(st.Min, sp.Const) || mulInt64Overflows(st.Max, sp.Const)
						}
						if overflows {
							setErr(fmt.Errorf("%w: per-row affine overflow possible on %q", ErrColumnQueryPlanUnsupported, resolvedCols[i]))
							return
						}
					}
					localAccs[i].count += int64(st.ValueCount)
					if st.SumValid {
						localAccs[i].sumBig.Add(localAccs[i].sumBig, big.NewInt(st.Sum))
					} else {
						bigIntAddSignedInt128(localAccs[i].sumBig, st.Sum128Lo, st.Sum128Hi)
					}
				case ColumnMetadataAggMin:
					if st.ValueCount > 0 {
						if !st.HasMinMax {
							setErr(fmt.Errorf("%w: missing min/max stats for %q", ErrColumnQueryPlanUnsupported, resolvedCols[i]))
							return
						}
						if !localAccs[i].hasMin || st.Min < localAccs[i].minVal {
							localAccs[i].minVal = st.Min
							localAccs[i].hasMin = true
						}
					}
				case ColumnMetadataAggMax:
					if st.ValueCount > 0 {
						if !st.HasMinMax {
							setErr(fmt.Errorf("%w: missing min/max stats for %q", ErrColumnQueryPlanUnsupported, resolvedCols[i]))
							return
						}
						if !localAccs[i].hasMax || st.Max > localAccs[i].maxVal {
							localAccs[i].maxVal = st.Max
							localAccs[i].hasMax = true
						}
					}
				}
			}
		}

		results[workerID] = workerResult{
			accs:         localAccs,
			totalRows:    localRows,
			partsScanned: localParts,
		}
	}

	if workers == 1 {
		runWorker(0)
	} else {
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func(id int) {
				defer wg.Done()
				runWorker(id)
			}(w)
		}
		wg.Wait()
	}
	if firstErr != nil {
		return ColumnMetadataAggResult{}, firstErr
	}
	if sawInvalidBounds.Load() {
		if boundRLS != nil {
			return ColumnMetadataAggResult{}, fmt.Errorf("%w: bound RLS metadata aggregate requires row fallback for invalid UTF-8 dictionary bounds", ErrColumnQueryPlanUnsupported)
		}
		return c.queryColumnMetadataAggregatesRetainedRLSFallback(ctx, specs, resolvedPaths, resolvedIsString)
	}
	if sawMixed.Load() {
		if boundRLS != nil {
			return ColumnMetadataAggResult{}, fmt.Errorf("%w: bound RLS metadata aggregate requires columnar/indexed execution for mixed-tenant parts", ErrColumnQueryPlanUnsupported)
		}
		return c.queryColumnMetadataAggregatesRLSFallback(ctx, specs, resolvedCols, resolvedIsString, rlsTenantCol)
	}

	accs := makeAccs()
	var totalRows int64
	var partsScanned int64
	for w := 0; w < workers; w++ {
		wr := results[w]
		totalRows += wr.totalRows
		partsScanned += wr.partsScanned
		if len(wr.accs) == 0 {
			continue
		}
		for i, sp := range specs {
			la := wr.accs[i]
			accs[i].count += la.count
			if accs[i].sumBig != nil && la.sumBig != nil {
				accs[i].sumBig.Add(accs[i].sumBig, la.sumBig)
			}
			if sp.Op == ColumnMetadataAggMin && la.hasMin {
				if resolvedIsString[i] {
					if !accs[i].hasMin || la.minStr < accs[i].minStr {
						accs[i].minStr = la.minStr
						accs[i].hasMin = true
					}
				} else {
					if !accs[i].hasMin || la.minVal < accs[i].minVal {
						accs[i].minVal = la.minVal
						accs[i].hasMin = true
					}
				}
			} else if sp.Op == ColumnMetadataAggMax && la.hasMax {
				if resolvedIsString[i] {
					if !accs[i].hasMax || la.maxStr > accs[i].maxStr {
						accs[i].maxStr = la.maxStr
						accs[i].hasMax = true
					}
				} else {
					if !accs[i].hasMax || la.maxVal > accs[i].maxVal {
						accs[i].maxVal = la.maxVal
						accs[i].hasMax = true
					}
				}
			}
		}
	}

	out := make([]ColumnMetadataAggValue, len(specs))
	for i, sp := range specs {
		a := accs[i]
		switch sp.Op {
		case ColumnMetadataAggCountStar, ColumnMetadataAggCount, ColumnMetadataAggCountNonZero, ColumnMetadataAggCountZero:
			out[i] = ColumnMetadataAggValue{HasValue: true, Int64: a.count}
		case ColumnMetadataAggSum:
			if a.count == 0 {
				continue
			}
			out[i] = bigIntToMetadataAggValue(a.sumBig)
		case ColumnMetadataAggSumAddConst:
			if a.count == 0 {
				continue
			}
			// SUM(col + c) = SUM(col) + count*c using exact wide integer arithmetic.
			total := new(big.Int).Set(a.sumBig)
			delta := new(big.Int).Mul(big.NewInt(a.count), big.NewInt(sp.Const))
			total.Add(total, delta)
			out[i] = bigIntToMetadataAggValue(total)
		case ColumnMetadataAggSumSubConst:
			if a.count == 0 {
				continue
			}
			total := new(big.Int).Set(a.sumBig)
			delta := new(big.Int).Mul(big.NewInt(a.count), big.NewInt(sp.Const))
			total.Sub(total, delta)
			out[i] = bigIntToMetadataAggValue(total)
		case ColumnMetadataAggSumMulConst:
			if a.count == 0 {
				continue
			}
			total := new(big.Int).Set(a.sumBig)
			total.Mul(total, big.NewInt(sp.Const))
			out[i] = bigIntToMetadataAggValue(total)
		case ColumnMetadataAggAvg:
			if a.count == 0 {
				continue
			}
			avg, _ := new(big.Rat).SetFrac(a.sumBig, big.NewInt(a.count)).Float64()
			out[i] = ColumnMetadataAggValue{HasValue: true, IsFloat: true, Float64: avg}
		case ColumnMetadataAggMin:
			if a.hasMin {
				if resolvedIsString[i] {
					out[i] = ColumnMetadataAggValue{HasValue: true, IsString: true, String: a.minStr}
				} else {
					out[i] = ColumnMetadataAggValue{HasValue: true, Int64: a.minVal}
				}
			}
		case ColumnMetadataAggMax:
			if a.hasMax {
				if resolvedIsString[i] {
					out[i] = ColumnMetadataAggValue{HasValue: true, IsString: true, String: a.maxStr}
				} else {
					out[i] = ColumnMetadataAggValue{HasValue: true, Int64: a.maxVal}
				}
			}
		}
	}

	return ColumnMetadataAggResult{
		Values:       out,
		RowsExamined: totalRows,
		PartsScanned: partsScanned,
	}, nil
}

func projectedColumnStringValueAt(col *ProjectedColumnSlice, rowIdx int) (string, bool) {
	if col == nil || rowIdx < 0 {
		return "", false
	}
	if len(col.Strings) > 0 {
		if rowIdx >= len(col.Strings) {
			return "", false
		}
		return col.Strings[rowIdx], true
	}
	if len(col.Bytes) > 0 {
		if rowIdx >= len(col.Bytes) {
			return "", false
		}
		return string(col.Bytes[rowIdx]), true
	}
	if code, ok := projectedColumnDictCodeAt(col, rowIdx); ok {
		if len(col.Dict) > 0 {
			if code < 0 || code >= len(col.Dict) {
				return "", false
			}
			return col.Dict[code], true
		}
		if len(col.DictBytes) > 0 {
			if code < 0 || code >= len(col.DictBytes) {
				return "", false
			}
			return string(col.DictBytes[code]), true
		}
		if len(col.DictOffsets) > 0 && code >= 0 && code+1 < len(col.DictOffsets) {
			start, end := col.DictOffsets[code], col.DictOffsets[code+1]
			if int(end) <= len(col.DictArena) && start <= end {
				return string(col.DictArena[start:end]), true
			}
		}
	}
	return "", false
}

// queryColumnMetadataAggregatesRLSFallback evaluates specs over RLS-visible
// rows using ScanProjectedColumnsParallel(EnforceRLS: true) when one or more
// parts span multiple tenants or lack usable tenant dictionary metadata, so
// callers never observe an error oracle distinguishing disjoint vs mixed parts.
func (c *Collection) queryColumnMetadataAggregatesRLSFallback(
	ctx context.Context,
	specs []ColumnMetadataAggSpec,
	resolvedCols []string,
	resolvedIsString []bool,
	rlsTenantCol string,
) (ColumnMetadataAggResult, error) {
	colIdxByName := make(map[string]int, len(specs))
	colNames := make([]string, 0, len(specs))
	specColIdx := make([]int, len(specs))
	for i, sp := range specs {
		if sp.Op == ColumnMetadataAggCountStar {
			specColIdx[i] = -1
			continue
		}
		name := resolvedCols[i]
		if name == "" {
			name = sp.Column
		}
		idx, ok := colIdxByName[name]
		if !ok {
			idx = len(colNames)
			colIdxByName[name] = idx
			colNames = append(colNames, name)
		}
		specColIdx[i] = idx
	}
	var filterOnly []bool
	if len(colNames) == 0 && rlsTenantCol != "" {
		colNames = []string{rlsTenantCol}
		filterOnly = []bool{true}
	}

	type fallbackAcc struct {
		count  int64
		sumBig *big.Int
		hasMin bool
		minVal int64
		minStr string
		hasMax bool
		maxVal int64
		maxStr string
	}
	makeAccs := func() []fallbackAcc {
		a := make([]fallbackAcc, len(specs))
		for i, sp := range specs {
			switch sp.Op {
			case ColumnMetadataAggSum, ColumnMetadataAggSumAddConst, ColumnMetadataAggSumSubConst, ColumnMetadataAggSumMulConst, ColumnMetadataAggAvg:
				a[i].sumBig = new(big.Int)
			}
		}
		return a
	}

	workers := runtime.GOMAXPROCS(0)
	if workers < 1 {
		workers = 1
	}
	workerAccs := make([][]fallbackAcc, workers)
	workerRows := make([]int64, workers)

	scanStats, err := c.ScanProjectedColumnsParallel(ctx, colNames, ColumnarBatchScanOptions{
		EnforceRLS:        true,
		Workers:           workers,
		FilterOnlyColumns: filterOnly,
	}, func(workerID int, batch *ProjectedColumnBatch) error {
		if batch == nil || batch.Rows == 0 {
			return nil
		}
		if workerAccs[workerID] == nil {
			workerAccs[workerID] = makeAccs()
		}
		la := workerAccs[workerID]
		for r := 0; r < batch.Rows; r++ {
			if batch.Visible != nil && !batch.Visible[r] {
				continue
			}
			workerRows[workerID]++
			for i, sp := range specs {
				if sp.Op == ColumnMetadataAggCountStar {
					la[i].count++
					continue
				}
				ci := specColIdx[i]
				if ci < 0 || ci >= len(batch.Columns) {
					continue
				}
				col := &batch.Columns[ci]
				if (col.Valid != nil && !col.Valid[r]) || (col.Missing != nil && col.Missing[r]) {
					continue
				}
				if resolvedIsString[i] {
					s, ok := projectedColumnStringValueAt(col, r)
					if !ok {
						continue
					}
					if sp.Op == ColumnMetadataAggMin {
						if !la[i].hasMin || s < la[i].minStr {
							la[i].minStr = s
							la[i].hasMin = true
						}
					} else if sp.Op == ColumnMetadataAggMax {
						if !la[i].hasMax || s > la[i].maxStr {
							la[i].maxStr = s
							la[i].hasMax = true
						}
					}
					continue
				}
				if r >= len(col.Int64s) {
					continue
				}
				v := col.Int64s[r]
				switch sp.Op {
				case ColumnMetadataAggCount:
					la[i].count++
				case ColumnMetadataAggCountNonZero:
					if v != 0 {
						la[i].count++
					}
				case ColumnMetadataAggCountZero:
					if v == 0 {
						la[i].count++
					}
				case ColumnMetadataAggSum, ColumnMetadataAggAvg:
					la[i].count++
					la[i].sumBig.Add(la[i].sumBig, big.NewInt(v))
				case ColumnMetadataAggSumAddConst:
					if addInt64Overflows(v, sp.Const) {
						return fmt.Errorf("%w: per-row affine overflow possible on %q", ErrColumnQueryPlanUnsupported, resolvedCols[i])
					}
					la[i].count++
					la[i].sumBig.Add(la[i].sumBig, big.NewInt(v))
				case ColumnMetadataAggSumSubConst:
					if subInt64Overflows(v, sp.Const) {
						return fmt.Errorf("%w: per-row affine overflow possible on %q", ErrColumnQueryPlanUnsupported, resolvedCols[i])
					}
					la[i].count++
					la[i].sumBig.Add(la[i].sumBig, big.NewInt(v))
				case ColumnMetadataAggSumMulConst:
					if mulInt64Overflows(v, sp.Const) {
						return fmt.Errorf("%w: per-row affine overflow possible on %q", ErrColumnQueryPlanUnsupported, resolvedCols[i])
					}
					la[i].count++
					la[i].sumBig.Add(la[i].sumBig, big.NewInt(v))
				case ColumnMetadataAggMin:
					if !la[i].hasMin || v < la[i].minVal {
						la[i].minVal = v
						la[i].hasMin = true
					}
				case ColumnMetadataAggMax:
					if !la[i].hasMax || v > la[i].maxVal {
						la[i].maxVal = v
						la[i].hasMax = true
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		return ColumnMetadataAggResult{}, err
	}

	accs := makeAccs()
	var totalRows int64
	for w := 0; w < workers; w++ {
		totalRows += workerRows[w]
		la := workerAccs[w]
		if la == nil {
			continue
		}
		for i, sp := range specs {
			accs[i].count += la[i].count
			if accs[i].sumBig != nil && la[i].sumBig != nil {
				accs[i].sumBig.Add(accs[i].sumBig, la[i].sumBig)
			}
			if sp.Op == ColumnMetadataAggMin && la[i].hasMin {
				if resolvedIsString[i] {
					if !accs[i].hasMin || la[i].minStr < accs[i].minStr {
						accs[i].minStr = la[i].minStr
						accs[i].hasMin = true
					}
				} else if !accs[i].hasMin || la[i].minVal < accs[i].minVal {
					accs[i].minVal = la[i].minVal
					accs[i].hasMin = true
				}
			} else if sp.Op == ColumnMetadataAggMax && la[i].hasMax {
				if resolvedIsString[i] {
					if !accs[i].hasMax || la[i].maxStr > accs[i].maxStr {
						accs[i].maxStr = la[i].maxStr
						accs[i].hasMax = true
					}
				} else if !accs[i].hasMax || la[i].maxVal > accs[i].maxVal {
					accs[i].maxVal = la[i].maxVal
					accs[i].hasMax = true
				}
			}
		}
	}

	out := make([]ColumnMetadataAggValue, len(specs))
	for i, sp := range specs {
		a := accs[i]
		switch sp.Op {
		case ColumnMetadataAggCountStar, ColumnMetadataAggCount, ColumnMetadataAggCountNonZero, ColumnMetadataAggCountZero:
			out[i] = ColumnMetadataAggValue{HasValue: true, Int64: a.count}
		case ColumnMetadataAggSum:
			if a.count > 0 {
				out[i] = bigIntToMetadataAggValue(a.sumBig)
			}
		case ColumnMetadataAggSumAddConst:
			if a.count > 0 {
				total := new(big.Int).Set(a.sumBig)
				total.Add(total, new(big.Int).Mul(big.NewInt(a.count), big.NewInt(sp.Const)))
				out[i] = bigIntToMetadataAggValue(total)
			}
		case ColumnMetadataAggSumSubConst:
			if a.count > 0 {
				total := new(big.Int).Set(a.sumBig)
				total.Sub(total, new(big.Int).Mul(big.NewInt(a.count), big.NewInt(sp.Const)))
				out[i] = bigIntToMetadataAggValue(total)
			}
		case ColumnMetadataAggSumMulConst:
			if a.count > 0 {
				total := new(big.Int).Set(a.sumBig)
				total.Mul(total, big.NewInt(sp.Const))
				out[i] = bigIntToMetadataAggValue(total)
			}
		case ColumnMetadataAggAvg:
			if a.count > 0 {
				avg, _ := new(big.Rat).SetFrac(a.sumBig, big.NewInt(a.count)).Float64()
				out[i] = ColumnMetadataAggValue{HasValue: true, IsFloat: true, Float64: avg}
			}
		case ColumnMetadataAggMin:
			if a.hasMin {
				if resolvedIsString[i] {
					out[i] = ColumnMetadataAggValue{HasValue: true, IsString: true, String: a.minStr}
				} else {
					out[i] = ColumnMetadataAggValue{HasValue: true, Int64: a.minVal}
				}
			}
		case ColumnMetadataAggMax:
			if a.hasMax {
				if resolvedIsString[i] {
					out[i] = ColumnMetadataAggValue{HasValue: true, IsString: true, String: a.maxStr}
				} else {
					out[i] = ColumnMetadataAggValue{HasValue: true, Int64: a.maxVal}
				}
			}
		}
	}

	return ColumnMetadataAggResult{
		Values:       out,
		RowsExamined: totalRows,
		PartsScanned: scanStats.PartsScanned,
	}, nil
}

// queryColumnMetadataAggregatesRetainedRLSFallback evaluates specs directly
// over retained JSON documents using ScanBorrowedDocumentsParallel (which
// enforces document-level CheckRLSRead) and RowFieldProjector with
// FullJSONObjectScan enabled. Used on RetainedPayloadFull JSON collections when
// the tenant field name, tenant principal, or part tenant dictionary bounds
// contain invalid UTF-8 or U+FFFD so pre-upgrade raw-UTF-8 dictionaries are
// never trusted and callers never observe an error oracle.
func (c *Collection) queryColumnMetadataAggregatesRetainedRLSFallback(
	ctx context.Context,
	specs []ColumnMetadataAggSpec,
	resolvedPaths []string,
	resolvedIsString []bool,
) (ColumnMetadataAggResult, error) {
	if columnStoreOmitPrimaryKeyIndex(c.currentMeta()) {
		return ColumnMetadataAggResult{}, fmt.Errorf("%w: retained primary index omitted", ErrColumnQueryPlanUnsupported)
	}
	pathIdxByPath := make(map[string]int, len(specs))
	projPaths := make([]string, 0, len(specs))
	specProjIdx := make([]int, len(specs))
	for i, sp := range specs {
		if sp.Op == ColumnMetadataAggCountStar {
			specProjIdx[i] = -1
			continue
		}
		path := resolvedPaths[i]
		if path == "" {
			path = sp.Column
		}
		// ColumnStoreColumn.Path splits literally on '.', whereas
		// NewRowFieldProjector treats '\' as an escape prefix ('\.' / '\\').
		// Escape literal backslashes so backslash-containing column paths
		// resolve identically to lookupColumnJSONPath.
		projPath := strings.ReplaceAll(path, `\`, `\\`)
		idx, ok := pathIdxByPath[projPath]
		if !ok {
			idx = len(projPaths)
			pathIdxByPath[projPath] = idx
			projPaths = append(projPaths, projPath)
		}
		specProjIdx[i] = idx
	}

	var baseProj *RowFieldProjector
	if len(projPaths) > 0 {
		var err error
		baseProj, err = c.NewRowFieldProjector(projPaths, RowFieldProjectorOptions{FullJSONObjectScan: true})
		if err != nil {
			return ColumnMetadataAggResult{}, err
		}
		defer func() { _ = baseProj.Close() }()
	}

	type retainedAcc struct {
		count  int64
		sumBig *big.Int
		hasMin bool
		minVal int64
		minStr string
		hasMax bool
		maxVal int64
		maxStr string
	}
	makeAccs := func() []retainedAcc {
		a := make([]retainedAcc, len(specs))
		for i, sp := range specs {
			switch sp.Op {
			case ColumnMetadataAggSum, ColumnMetadataAggSumAddConst, ColumnMetadataAggSumSubConst, ColumnMetadataAggSumMulConst, ColumnMetadataAggAvg:
				a[i].sumBig = new(big.Int)
			}
		}
		return a
	}

	workers := runtime.GOMAXPROCS(0)
	if workers < 1 {
		workers = 1
	}
	workerAccs := make([][]retainedAcc, workers)
	workerRows := make([]int64, workers)

	if err := c.ScanBorrowedDocumentsParallel(ctx, ParallelRowScanOptions{Workers: workers}, func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error {
		var proj *RowFieldProjector
		if baseProj != nil {
			var cloneErr error
			proj, cloneErr = baseProj.Clone()
			if cloneErr != nil {
				return cloneErr
			}
			defer func() { _ = proj.Close() }()
		}
		scalars := make([]ProjectedScalar, len(projPaths))
		la := makeAccs()
		var rows int64
		for {
			rec, ok, err := next()
			if err != nil {
				return err
			}
			if !ok {
				break
			}
			rows++
			if proj != nil {
				matched, projErr := proj.Extract(rec.Document, scalars)
				if projErr != nil {
					return projErr
				}
				if !matched {
					continue
				}
			}
			for i, sp := range specs {
				if sp.Op == ColumnMetadataAggCountStar {
					la[i].count++
					continue
				}
				pi := specProjIdx[i]
				if pi < 0 || pi >= len(scalars) {
					continue
				}
				sc := scalars[pi]
				if sc.Kind == ProjectedScalarMissing || sc.Kind == ProjectedScalarNull {
					continue
				}
				if resolvedIsString[i] {
					if sc.Kind != ProjectedScalarString {
						continue
					}
					s := string(sc.Bytes)
					if sp.Op == ColumnMetadataAggMin {
						if !la[i].hasMin || s < la[i].minStr {
							la[i].minStr = s
							la[i].hasMin = true
						}
					} else if sp.Op == ColumnMetadataAggMax {
						if !la[i].hasMax || s > la[i].maxStr {
							la[i].maxStr = s
							la[i].hasMax = true
						}
					}
					continue
				}
				if sc.Kind != ProjectedScalarInt64 {
					continue
				}
				v := sc.Int64
				switch sp.Op {
				case ColumnMetadataAggCount:
					la[i].count++
				case ColumnMetadataAggCountNonZero:
					if v != 0 {
						la[i].count++
					}
				case ColumnMetadataAggCountZero:
					if v == 0 {
						la[i].count++
					}
				case ColumnMetadataAggSum, ColumnMetadataAggAvg:
					la[i].count++
					la[i].sumBig.Add(la[i].sumBig, big.NewInt(v))
				case ColumnMetadataAggSumAddConst:
					if addInt64Overflows(v, sp.Const) {
						return fmt.Errorf("%w: per-row affine overflow possible on %q", ErrColumnQueryPlanUnsupported, sp.Column)
					}
					la[i].count++
					la[i].sumBig.Add(la[i].sumBig, big.NewInt(v))
				case ColumnMetadataAggSumSubConst:
					if subInt64Overflows(v, sp.Const) {
						return fmt.Errorf("%w: per-row affine overflow possible on %q", ErrColumnQueryPlanUnsupported, sp.Column)
					}
					la[i].count++
					la[i].sumBig.Add(la[i].sumBig, big.NewInt(v))
				case ColumnMetadataAggSumMulConst:
					if mulInt64Overflows(v, sp.Const) {
						return fmt.Errorf("%w: per-row affine overflow possible on %q", ErrColumnQueryPlanUnsupported, sp.Column)
					}
					la[i].count++
					la[i].sumBig.Add(la[i].sumBig, big.NewInt(v))
				case ColumnMetadataAggMin:
					if !la[i].hasMin || v < la[i].minVal {
						la[i].minVal = v
						la[i].hasMin = true
					}
				case ColumnMetadataAggMax:
					if !la[i].hasMax || v > la[i].maxVal {
						la[i].maxVal = v
						la[i].hasMax = true
					}
				}
			}
		}
		workerAccs[workerID] = la
		workerRows[workerID] = rows
		return nil
	}); err != nil {
		return ColumnMetadataAggResult{}, err
	}

	accs := makeAccs()
	var totalRows int64
	for w := 0; w < workers; w++ {
		totalRows += workerRows[w]
		la := workerAccs[w]
		if la == nil {
			continue
		}
		for i, sp := range specs {
			accs[i].count += la[i].count
			if accs[i].sumBig != nil && la[i].sumBig != nil {
				accs[i].sumBig.Add(accs[i].sumBig, la[i].sumBig)
			}
			if sp.Op == ColumnMetadataAggMin && la[i].hasMin {
				if resolvedIsString[i] {
					if !accs[i].hasMin || la[i].minStr < accs[i].minStr {
						accs[i].minStr = la[i].minStr
						accs[i].hasMin = true
					}
				} else if !accs[i].hasMin || la[i].minVal < accs[i].minVal {
					accs[i].minVal = la[i].minVal
					accs[i].hasMin = true
				}
			} else if sp.Op == ColumnMetadataAggMax && la[i].hasMax {
				if resolvedIsString[i] {
					if !accs[i].hasMax || la[i].maxStr > accs[i].maxStr {
						accs[i].maxStr = la[i].maxStr
						accs[i].hasMax = true
					}
				} else if !accs[i].hasMax || la[i].maxVal > accs[i].maxVal {
					accs[i].maxVal = la[i].maxVal
					accs[i].hasMax = true
				}
			}
		}
	}

	out := make([]ColumnMetadataAggValue, len(specs))
	for i, sp := range specs {
		a := accs[i]
		switch sp.Op {
		case ColumnMetadataAggCountStar, ColumnMetadataAggCount, ColumnMetadataAggCountNonZero, ColumnMetadataAggCountZero:
			out[i] = ColumnMetadataAggValue{HasValue: true, Int64: a.count}
		case ColumnMetadataAggSum:
			if a.count > 0 {
				out[i] = bigIntToMetadataAggValue(a.sumBig)
			}
		case ColumnMetadataAggSumAddConst:
			if a.count > 0 {
				total := new(big.Int).Set(a.sumBig)
				total.Add(total, new(big.Int).Mul(big.NewInt(a.count), big.NewInt(sp.Const)))
				out[i] = bigIntToMetadataAggValue(total)
			}
		case ColumnMetadataAggSumSubConst:
			if a.count > 0 {
				total := new(big.Int).Set(a.sumBig)
				total.Sub(total, new(big.Int).Mul(big.NewInt(a.count), big.NewInt(sp.Const)))
				out[i] = bigIntToMetadataAggValue(total)
			}
		case ColumnMetadataAggSumMulConst:
			if a.count > 0 {
				total := new(big.Int).Set(a.sumBig)
				total.Mul(total, big.NewInt(sp.Const))
				out[i] = bigIntToMetadataAggValue(total)
			}
		case ColumnMetadataAggAvg:
			if a.count > 0 {
				avg, _ := new(big.Rat).SetFrac(a.sumBig, big.NewInt(a.count)).Float64()
				out[i] = ColumnMetadataAggValue{HasValue: true, IsFloat: true, Float64: avg}
			}
		case ColumnMetadataAggMin:
			if a.hasMin {
				if resolvedIsString[i] {
					out[i] = ColumnMetadataAggValue{HasValue: true, IsString: true, String: a.minStr}
				} else {
					out[i] = ColumnMetadataAggValue{HasValue: true, Int64: a.minVal}
				}
			}
		case ColumnMetadataAggMax:
			if a.hasMax {
				if resolvedIsString[i] {
					out[i] = ColumnMetadataAggValue{HasValue: true, IsString: true, String: a.maxStr}
				} else {
					out[i] = ColumnMetadataAggValue{HasValue: true, Int64: a.maxVal}
				}
			}
		}
	}

	return ColumnMetadataAggResult{
		Values:       out,
		RowsExamined: totalRows,
	}, nil
}

func absInt64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}

// matchSimpleLike evaluates SQL LIKE patterns (% and _) for dictionary-level
// zone pruning using UTF-8 rune matching with no backslash escaping, matching
// query.matchSQLLike semantics.
func matchSimpleLike(s, pat string, caseInsensitive bool) bool {
	if caseInsensitive {
		s = strings.ToLower(s)
		pat = strings.ToLower(pat)
	}
	if pat == "%" {
		return true
	}
	if !strings.Contains(pat, "_") {
		if !strings.Contains(pat, "%") {
			return s == pat
		}
		if strings.HasPrefix(pat, "%") && strings.HasSuffix(pat, "%") && len(pat) >= 2 && !strings.Contains(pat[1:len(pat)-1], "%") {
			return strings.Contains(s, pat[1:len(pat)-1])
		}
		if strings.HasSuffix(pat, "%") && !strings.Contains(pat[:len(pat)-1], "%") {
			return strings.HasPrefix(s, pat[:len(pat)-1])
		}
		if strings.HasPrefix(pat, "%") && !strings.Contains(pat[1:], "%") {
			return strings.HasSuffix(s, pat[1:])
		}
	}
	// General UTF-8 rune wildcard match for dictionary entries (no backslash escaping).
	return matchWildcardRunes([]rune(s), []rune(pat))
}

func matchWildcardRunes(s, p []rune) bool {
	si, pi := 0, 0
	starIdx, matchIdx := -1, 0
	for si < len(s) {
		if pi < len(p) && p[pi] == '%' {
			starIdx = pi
			matchIdx = si
			pi++
			continue
		}
		if pi < len(p) && (p[pi] == '_' || p[pi] == s[si]) {
			si++
			pi++
			continue
		}
		if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			si = matchIdx
			continue
		}
		return false
	}
	for pi < len(p) && p[pi] == '%' {
		pi++
	}
	return pi == len(p)
}

const (
	columnMetaDictDenseMagic             uint32 = 0x54434944 // "DICT", little-endian
	columnMetaDictDenseVersion           uint16 = 1
	columnMetaDictIndexedVersion         uint16 = 2
	columnMetaDictIndexedFlagDense       uint16 = 1 << 0
	columnMetaDictIndexedFlagFrontCoded  uint16 = 1 << 1
	columnMetaDictFrontCodedHeaderBytes         = 8
	columnMetaDictMaxFrontCodedExpansion        = 8
	columnMetaDictIndexedMinEntryBytes          = 36
	columnMetaMaxDictSectionRawBytes            = 256 << 20
	columnMetaMaxDictStringBytes                = 1 << 20
	columnMetaDictStreamBufBytes                = 64 << 10
	columnMetaDictScratchMaxKeepBytes           = 16 << 20
	columnMetaStringCacheMaxEntries             = 4096
	columnMetaStringCacheMaxValBytes            = 4096
)

// columnMetaMaxDictSectionRawBytesOverride allows unit tests to override
// columnMetaMaxDictSectionRawBytes (when > 0) without allocating >256 MiB
// under -race.
var columnMetaMaxDictSectionRawBytesOverride atomic.Int64

func columnMetaDictSectionMaxRawBytes() int {
	if v := columnMetaMaxDictSectionRawBytesOverride.Load(); v > 0 {
		return int(v)
	}
	return columnMetaMaxDictSectionRawBytes
}

func columnMetaFrontCodedExpandedBound(rawLen, maxBytes uint64) uint64 {
	if rawLen > maxBytes/columnMetaDictMaxFrontCodedExpansion {
		return maxBytes
	}
	return rawLen * columnMetaDictMaxFrontCodedExpansion
}

type columnMetaStringMinMax struct {
	found    bool
	hasValue bool
	minStr   string
	maxStr   string
}

type columnMetaStringMinMaxCacheKey struct {
	rootDir    string
	namespace  string
	fileID     uint32
	offset     int64
	length     int64
	checksum   uint32
	partID     uint64
	generation uint64
	column     string
}

type columnMetaStringMinMaxCacheVal struct {
	rows     int
	granules int
	found    bool
	hasValue bool
	minStr   string
	maxStr   string
}

func columnMetaStringMinMaxCacheKeyForRef(rootDir string, ref ColumnAssetRef, colName string) (columnMetaStringMinMaxCacheKey, bool) {
	if rootDir == "" {
		return columnMetaStringMinMaxCacheKey{}, false
	}
	return columnMetaStringMinMaxCacheKeyForCleanRoot(filepath.Clean(rootDir), ref, colName)
}

func columnMetaStringMinMaxCacheKeyForCleanRoot(cleanRootDir string, ref ColumnAssetRef, colName string) (columnMetaStringMinMaxCacheKey, bool) {
	if cleanRootDir == "" || colName == "" || ref.Namespace == "" || ref.Length <= 0 || ref.Offset < 0 || ref.Checksum == 0 {
		return columnMetaStringMinMaxCacheKey{}, false
	}
	return columnMetaStringMinMaxCacheKey{
		rootDir:    cleanRootDir,
		namespace:  ref.Namespace,
		fileID:     ref.FileID,
		offset:     ref.Offset,
		length:     ref.Length,
		checksum:   ref.Checksum,
		partID:     ref.PartID,
		generation: ref.Generation,
		column:     colName,
	}, true
}

type columnMetaStringMinMaxCache struct {
	mu      sync.RWMutex
	entries map[columnMetaStringMinMaxCacheKey]columnMetaStringMinMaxCacheVal
	ring    []columnMetaStringMinMaxCacheKey
	ringPos int
}

var globalColumnMetaStringMinMaxCache columnMetaStringMinMaxCache

func (c *columnMetaStringMinMaxCache) get(key columnMetaStringMinMaxCacheKey) (columnMetaStringMinMaxCacheVal, bool) {
	c.mu.RLock()
	v, ok := c.entries[key]
	c.mu.RUnlock()
	return v, ok
}

func (c *columnMetaStringMinMaxCache) put(key columnMetaStringMinMaxCacheKey, val columnMetaStringMinMaxCacheVal) {
	if len(val.minStr)+len(val.maxStr) > columnMetaStringCacheMaxValBytes {
		return
	}
	c.mu.Lock()
	if c.entries == nil {
		c.entries = make(map[columnMetaStringMinMaxCacheKey]columnMetaStringMinMaxCacheVal, 256)
	}
	if _, exists := c.entries[key]; exists {
		c.entries[key] = val
		c.mu.Unlock()
		return
	}
	if len(c.ring) < columnMetaStringCacheMaxEntries {
		c.ring = append(c.ring, key)
	} else {
		evict := c.ring[c.ringPos]
		delete(c.entries, evict)
		c.ring[c.ringPos] = key
		c.ringPos++
		if c.ringPos >= len(c.ring) {
			c.ringPos = 0
		}
	}
	c.entries[key] = val
	c.mu.Unlock()
}

func (c *columnMetaStringMinMaxCache) reset() {
	c.mu.Lock()
	c.entries = nil
	c.ring = nil
	c.ringPos = 0
	c.mu.Unlock()
}

type columnMetaZSTDStreamState struct {
	dec *zstd.Decoder
	br  *bufio.Reader
}

var columnMetaZSTDStreamPool = sync.Pool{}

func getColumnMetaZSTDStreamState() (*columnMetaZSTDStreamState, error) {
	if v := columnMetaZSTDStreamPool.Get(); v != nil {
		return v.(*columnMetaZSTDStreamState), nil
	}
	dec, err := zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderLowmem(true),
		zstd.WithDecoderMaxWindow(columnMetaMaxDictSectionRawBytes),
	)
	if err != nil {
		return nil, err
	}
	return &columnMetaZSTDStreamState{
		dec: dec,
		br:  bufio.NewReaderSize(nil, columnMetaDictStreamBufBytes),
	}, nil
}

func putColumnMetaZSTDStreamState(st *columnMetaZSTDStreamState) {
	if st == nil {
		return
	}
	_ = st.dec.Reset(nil)
	st.br.Reset(nil)
	columnMetaZSTDStreamPool.Put(st)
}

type columnMetaWorkerScratch struct {
	zstdState   *columnMetaZSTDStreamState
	bytesR      bytes.Reader
	dictScratch []byte
	nameBuf     []byte
	strBuf      []byte
	minBuf      []byte
	maxBuf      []byte
}

func (ws *columnMetaWorkerScratch) close() {
	if ws == nil {
		return
	}
	if ws.zstdState != nil {
		putColumnMetaZSTDStreamState(ws.zstdState)
		ws.zstdState = nil
	}
	ws.dictScratch = nil
	ws.nameBuf = nil
	ws.strBuf = nil
	ws.minBuf = nil
	ws.maxBuf = nil
}

// extractColumnPartStringDictMinMax reads ONLY the requested columns' dictionary
// vocabularies from a typed_column_part image and computes exact byte-order
// MIN/MAX without decoding column descriptors, full dictionary slices, or
// trailing compressed dictionary columns.
func extractColumnPartStringDictMinMax(
	image typedcolumn.ColumnPartImage,
	raw []byte,
	wantIdx map[string]int,
	out []columnMetaStringMinMax,
	ws *columnMetaWorkerScratch,
) error {
	for i := range out {
		out[i] = columnMetaStringMinMax{}
	}
	if len(wantIdx) == 0 {
		return nil
	}
	if image.Rows < 0 || image.ManifestBytes <= 0 || image.ManifestBytes > len(raw) {
		return fmt.Errorf("invalid column part image header rows=%d manifest_bytes=%d raw_len=%d", image.Rows, image.ManifestBytes, len(raw))
	}
	var sec typedcolumn.ColumnPartImageSection
	dictSecCount := 0
	for _, s := range image.Sections {
		if s.Kind == typedcolumn.ColumnPartImageSectionDictionaries {
			sec = s
			dictSecCount++
		}
	}
	if dictSecCount == 0 {
		return nil
	}
	if dictSecCount != 1 {
		return fmt.Errorf("image has %d dictionary sections, want 1", dictSecCount)
	}
	if sec.Offset < 0 || sec.Length < 0 || sec.Offset > len(raw) || sec.Length > len(raw)-sec.Offset {
		return fmt.Errorf("dictionary section out of bounds offset=%d length=%d raw_len=%d", sec.Offset, sec.Length, len(raw))
	}
	if sec.Encoding != 0 && sec.Encoding != typedcolumn.EncodingDictionaryDense {
		return fmt.Errorf("dictionaries encoding=%s is unsupported", sec.Encoding)
	}
	rawBytes := sec.RawBytes
	if rawBytes == 0 && sec.Compression == typedcolumn.CompressionNone {
		rawBytes = sec.Length
	}
	payload := raw[sec.Offset : sec.Offset+sec.Length]
	// Indexed v2 dictionary sections are uncompressed multi-column containers
	// whose combined byte length can legitimately exceed the per-section
	// decompression cap (e.g. >256 MiB across dozens of string columns).
	// Dispatch directly to scanColumnMetaDictIndexedV2, which reads only the
	// compact v2 index table + requested wantIdx columns and enforces the
	// per-column raw-byte cap on compressed blocks.
	if sec.Compression == typedcolumn.CompressionNone &&
		sec.Encoding == typedcolumn.EncodingDictionaryDense &&
		len(payload) >= 12 &&
		binary.LittleEndian.Uint32(payload[0:4]) == columnMetaDictDenseMagic &&
		binary.LittleEndian.Uint16(payload[4:6]) == columnMetaDictIndexedVersion {
		if rawBytes <= 0 || len(payload) != rawBytes {
			return fmt.Errorf("dictionaries section bytes=%d want raw bytes=%d", len(payload), rawBytes)
		}
		if reserved := binary.LittleEndian.Uint16(payload[6:8]); reserved != 0 {
			return fmt.Errorf("dense dictionary reserved=%d want 0", reserved)
		}
		return scanColumnMetaDictIndexedV2(payload, wantIdx, out, ws)
	}
	maxRawBytes := columnMetaDictSectionMaxRawBytes()
	if rawBytes <= 0 || rawBytes > maxRawBytes {
		return fmt.Errorf("dictionaries raw bytes=%d invalid or exceeds max=%d", rawBytes, maxRawBytes)
	}

	switch sec.Compression {
	case typedcolumn.CompressionNone:
		if len(payload) != rawBytes {
			return fmt.Errorf("dictionaries section bytes=%d want raw bytes=%d", len(payload), rawBytes)
		}
		return scanColumnMetaDictBytes(payload, sec.Encoding, wantIdx, out, ws)
	case typedcolumn.CompressionZSTD:
		return scanColumnMetaDictZSTDStream(payload, rawBytes, sec.Encoding, wantIdx, out, ws)
	case typedcolumn.CompressionMinLZ, typedcolumn.CompressionSnappy, typedcolumn.CompressionLZ4:
		dst := ws.allocDictScratch(rawBytes)
		decoded, err := typedcolumn.DecompressSectionPayloadInto(dst, sec.Compression, rawBytes, payload, maxRawBytes)
		if err != nil {
			ws.trimDictScratch()
			return fmt.Errorf("dictionaries %s decode: %w", sec.Compression, err)
		}
		err = scanColumnMetaDictBytes(decoded, sec.Encoding, wantIdx, out, nil)
		ws.trimDictScratch()
		return err
	default:
		return fmt.Errorf("dictionaries compression=%s is unsupported", sec.Compression)
	}
}

func (ws *columnMetaWorkerScratch) allocDictScratch(n int) []byte {
	if cap(ws.dictScratch) < n {
		ws.dictScratch = make([]byte, n)
	} else {
		ws.dictScratch = ws.dictScratch[:n]
	}
	return ws.dictScratch
}

func (ws *columnMetaWorkerScratch) trimDictScratch() {
	if cap(ws.dictScratch) > columnMetaDictScratchMaxKeepBytes {
		ws.dictScratch = nil
	}
}

func scanColumnMetaDictBytes(
	data []byte,
	encoding typedcolumn.Encoding,
	wantIdx map[string]int,
	out []columnMetaStringMinMax,
	ws *columnMetaWorkerScratch,
) error {
	off := 0
	isDense := encoding == typedcolumn.EncodingDictionaryDense
	if isDense {
		if len(data) < 12 {
			return fmt.Errorf("truncated dense dictionary header")
		}
		magic := binary.LittleEndian.Uint32(data[0:4])
		if magic != columnMetaDictDenseMagic {
			return fmt.Errorf("invalid dense dictionary magic 0x%x", magic)
		}
		version := binary.LittleEndian.Uint16(data[4:6])
		reserved := binary.LittleEndian.Uint16(data[6:8])
		if reserved != 0 {
			return fmt.Errorf("dense dictionary reserved=%d want 0", reserved)
		}
		if version == columnMetaDictIndexedVersion {
			return scanColumnMetaDictIndexedV2(data, wantIdx, out, ws)
		}
		if version != columnMetaDictDenseVersion {
			return fmt.Errorf("unsupported dense dictionary version %d", version)
		}
		off = 8
	}
	if len(data)-off < 4 {
		return fmt.Errorf("truncated dictionary count")
	}
	count := binary.LittleEndian.Uint32(data[off : off+4])
	off += 4
	if uint64(count)*8 > uint64(len(data)-off) {
		return fmt.Errorf("dictionary count=%d exceeds remaining bytes=%d", count, len(data)-off)
	}

	remaining := len(wantIdx)
	entryMinBytes := uint64(12)
	if isDense {
		entryMinBytes = 4
	}
	for idx := uint32(0); idx < count && remaining > 0; idx++ {
		if len(data)-off < 4 {
			return fmt.Errorf("truncated dictionary column name length")
		}
		nameLen := binary.LittleEndian.Uint32(data[off : off+4])
		off += 4
		if uint64(nameLen) > columnMetaMaxDictStringBytes || uint64(nameLen) > uint64(len(data)-off) {
			return fmt.Errorf("invalid dictionary column name length=%d", nameLen)
		}
		nameBytes := data[off : off+int(nameLen)]
		off += int(nameLen)

		if len(data)-off < 4 {
			return fmt.Errorf("truncated dictionary entry count")
		}
		entryCount := binary.LittleEndian.Uint32(data[off : off+4])
		off += 4
		if uint64(entryCount)*entryMinBytes > uint64(len(data)-off) {
			return fmt.Errorf("dictionary entry count=%d exceeds remaining bytes=%d", entryCount, len(data)-off)
		}

		colIdx, wanted := wantIdx[string(nameBytes)]
		if !wanted {
			if isDense {
				for j := uint32(0); j < entryCount; j++ {
					if len(data)-off < 4 {
						return fmt.Errorf("truncated dense dictionary string length")
					}
					sLen := binary.LittleEndian.Uint32(data[off : off+4])
					off += 4
					if uint64(sLen) > uint64(len(data)-off) {
						return fmt.Errorf("truncated dense dictionary string payload")
					}
					off += int(sLen)
				}
			} else {
				for j := uint32(0); j < entryCount; j++ {
					if len(data)-off < 12 {
						return fmt.Errorf("truncated raw dictionary entry")
					}
					off += 8 // int64 code
					sLen := binary.LittleEndian.Uint32(data[off : off+4])
					off += 4
					if uint64(sLen) > uint64(len(data)-off) {
						return fmt.Errorf("truncated raw dictionary string payload")
					}
					off += int(sLen)
				}
			}
			continue
		}

		if out[colIdx].found {
			return fmt.Errorf("duplicate dictionary column %q", string(nameBytes))
		}
		out[colIdx].found = true
		remaining--

		var hasVal bool
		var minB, maxB []byte
		if isDense {
			for j := uint32(0); j < entryCount; j++ {
				if len(data)-off < 4 {
					return fmt.Errorf("truncated dense dictionary string length")
				}
				sLen := binary.LittleEndian.Uint32(data[off : off+4])
				off += 4
				if uint64(sLen) > uint64(len(data)-off) {
					return fmt.Errorf("truncated dense dictionary string payload")
				}
				s := data[off : off+int(sLen)]
				off += int(sLen)
				if !hasVal {
					minB, maxB, hasVal = s, s, true
				} else if bytes.Compare(s, minB) < 0 {
					minB = s
				} else if bytes.Compare(s, maxB) > 0 {
					maxB = s
				}
			}
		} else {
			for j := uint32(0); j < entryCount; j++ {
				if len(data)-off < 12 {
					return fmt.Errorf("truncated raw dictionary entry")
				}
				code := int64(binary.LittleEndian.Uint64(data[off : off+8]))
				if code < 0 {
					return fmt.Errorf("negative dictionary code %d", code)
				}
				off += 8
				sLen := binary.LittleEndian.Uint32(data[off : off+4])
				off += 4
				if uint64(sLen) > uint64(len(data)-off) {
					return fmt.Errorf("truncated raw dictionary string payload")
				}
				s := data[off : off+int(sLen)]
				off += int(sLen)
				if !hasVal {
					minB, maxB, hasVal = s, s, true
				} else if bytes.Compare(s, minB) < 0 {
					minB = s
				} else if bytes.Compare(s, maxB) > 0 {
					maxB = s
				}
			}
		}
		if hasVal {
			out[colIdx].hasValue = true
			out[colIdx].minStr = string(minB)
			out[colIdx].maxStr = string(maxB)
		}
	}

	if remaining > 0 && off != len(data) {
		return fmt.Errorf("trailing %d bytes in dictionary section", len(data)-off)
	}
	return nil
}

type columnMetaDictIndexedEntry struct {
	name          string
	entryCount    uint32
	flags         uint16
	codec         typedcolumn.Compression
	offset        int
	compressedLen int
	rawLen        int
}

func scanColumnMetaDictIndexedV2(
	data []byte,
	wantIdx map[string]int,
	out []columnMetaStringMinMax,
	ws *columnMetaWorkerScratch,
) error {
	if len(data) < 12 {
		return fmt.Errorf("truncated indexed dictionary header")
	}
	count := binary.LittleEndian.Uint32(data[8:12])
	off := 12
	if uint64(count)*columnMetaDictIndexedMinEntryBytes > uint64(len(data)-off) {
		return fmt.Errorf("indexed dictionary count=%d exceeds remaining bytes=%d", count, len(data)-off)
	}
	const columnMetaDictIndexedMaxColumns = 65536
	if uint64(count) > columnMetaDictIndexedMaxColumns {
		return fmt.Errorf("indexed dictionary column count=%d exceeds max=%d", count, columnMetaDictIndexedMaxColumns)
	}
	maxRawBytes := columnMetaDictSectionMaxRawBytes()
	prealloc := int(count)
	if prealloc > 256 {
		prealloc = 256
	}
	entries := make([]columnMetaDictIndexedEntry, 0, prealloc)
	seenNames := make(map[string]struct{}, prealloc)
	for idx := uint32(0); idx < count; idx++ {
		if len(data)-off < 4 {
			return fmt.Errorf("truncated indexed dictionary column name length")
		}
		nameLen := binary.LittleEndian.Uint32(data[off : off+4])
		off += 4
		if uint64(nameLen) > columnMetaMaxDictStringBytes || uint64(nameLen) > uint64(len(data)-off) {
			return fmt.Errorf("invalid indexed dictionary column name length=%d", nameLen)
		}
		name := string(data[off : off+int(nameLen)])
		off += int(nameLen)
		if _, exists := seenNames[name]; exists {
			return fmt.Errorf("duplicate indexed dictionary column %q", name)
		}
		seenNames[name] = struct{}{}
		if len(data)-off < 32 {
			return fmt.Errorf("truncated indexed dictionary table entry for %q", name)
		}
		entryCount := binary.LittleEndian.Uint32(data[off : off+4])
		flags := binary.LittleEndian.Uint16(data[off+4 : off+6])
		codecU16 := binary.LittleEndian.Uint16(data[off+6 : off+8])
		blockOffU64 := binary.LittleEndian.Uint64(data[off+8 : off+16])
		compLenU64 := binary.LittleEndian.Uint64(data[off+16 : off+24])
		rawLenU64 := binary.LittleEndian.Uint64(data[off+24 : off+32])
		off += 32

		if flags != 0 &&
			flags != columnMetaDictIndexedFlagDense &&
			flags != columnMetaDictIndexedFlagFrontCoded &&
			flags != typedcolumn.DictionaryIndexedFlagFSST {
			return fmt.Errorf("indexed dictionary %q unsupported flags=0x%x", name, flags)
		}
		if codecU16 > math.MaxUint8 {
			return fmt.Errorf("indexed dictionary %q unsupported compression code=%d", name, codecU16)
		}
		codec := typedcolumn.Compression(codecU16)
		switch codec {
		case typedcolumn.CompressionNone,
			typedcolumn.CompressionSnappy,
			typedcolumn.CompressionLZ4,
			typedcolumn.CompressionZSTD,
			typedcolumn.CompressionMinLZ:
		default:
			return fmt.Errorf("indexed dictionary %q unsupported compression=%s", name, codec)
		}
		if blockOffU64 > uint64(math.MaxInt) || compLenU64 > uint64(math.MaxInt) || rawLenU64 > uint64(math.MaxInt) {
			return fmt.Errorf("indexed dictionary %q lengths exceed host int", name)
		}
		blockOff := int(blockOffU64)
		compLen := int(compLenU64)
		rawLen := int(rawLenU64)
		if codec == typedcolumn.CompressionNone {
			if compLen != rawLen {
				return fmt.Errorf("indexed dictionary %q uncompressed len=%d raw=%d mismatch", name, compLen, rawLen)
			}
		} else {
			if compLen == 0 || rawLen == 0 {
				return fmt.Errorf("indexed dictionary %q compressed/raw len=(%d,%d) invalid", name, compLen, rawLen)
			}
			if rawLen > maxRawBytes {
				return fmt.Errorf("indexed dictionary %q raw bytes=%d exceeds max=%d", name, rawLen, maxRawBytes)
			}
		}
		switch flags {
		case typedcolumn.DictionaryIndexedFlagFSST:
			minRaw := uint64(0)
			if entryCount > 0 {
				minRaw = uint64(typedColumnPreparedDictFSSTHeaderBytes)
			}
			if minRaw > uint64(rawLen) {
				return fmt.Errorf("indexed fsst dictionary %q entry count=%d exceeds raw bytes=%d", name, entryCount, rawLen)
			}
		case columnMetaDictIndexedFlagFrontCoded:
			minRaw := uint64(0)
			if entryCount > 0 || rawLen > 0 {
				minRaw = uint64(columnMetaDictFrontCodedHeaderBytes) + uint64(entryCount)*2
			}
			if minRaw > uint64(rawLen) {
				return fmt.Errorf("indexed dictionary %q entry count=%d exceeds raw bytes=%d", name, entryCount, rawLen)
			}
		case columnMetaDictIndexedFlagDense:
			if uint64(entryCount)*4 > uint64(rawLen) {
				return fmt.Errorf("indexed dictionary %q entry count=%d exceeds raw bytes=%d", name, entryCount, rawLen)
			}
		default:
			if uint64(entryCount)*12 > uint64(rawLen) {
				return fmt.Errorf("indexed dictionary %q entry count=%d exceeds raw bytes=%d", name, entryCount, rawLen)
			}
		}
		entries = append(entries, columnMetaDictIndexedEntry{
			name:          name,
			entryCount:    entryCount,
			flags:         flags,
			codec:         codec,
			offset:        blockOff,
			compressedLen: compLen,
			rawLen:        rawLen,
		})
	}
	expectedOff := off
	for _, entry := range entries {
		if entry.offset != expectedOff {
			return fmt.Errorf("indexed dictionary %q offset=%d want %d", entry.name, entry.offset, expectedOff)
		}
		if entry.compressedLen > len(data)-expectedOff {
			return fmt.Errorf("indexed dictionary %q offset=%d len=%d exceeds section bytes=%d", entry.name, entry.offset, entry.compressedLen, len(data))
		}
		expectedOff += entry.compressedLen
	}
	if expectedOff != len(data) {
		return fmt.Errorf("trailing %d bytes in indexed dictionary section", len(data)-expectedOff)
	}

	var localWS columnMetaWorkerScratch
	if ws == nil {
		ws = &localWS
		defer localWS.close()
	}

	for _, entry := range entries {
		colIdx, wanted := wantIdx[entry.name]
		if !wanted {
			continue
		}
		out[colIdx].found = true
		if entry.rawLen == 0 {
			if entry.codec != typedcolumn.CompressionNone || entry.compressedLen != 0 || entry.entryCount != 0 {
				return fmt.Errorf("indexed dictionary %q empty block invalid codec=%s comp=%d entries=%d", entry.name, entry.codec, entry.compressedLen, entry.entryCount)
			}
			continue
		}
		payload := data[entry.offset : entry.offset+entry.compressedLen]
		blockBytes, err := decompressColumnMetaDictV2Block(entry.name, payload, entry.codec, entry.rawLen, ws)
		if err != nil {
			ws.trimDictScratch()
			return err
		}
		blockOff := 0
		var hasVal bool
		var minB, maxB []byte
		if entry.flags == typedcolumn.DictionaryIndexedFlagFSST {
			tmpOut := typedcolumn.DecodedDictionaries{
				ValuesByCode: make(map[string][]string, 1),
			}
			if err := typedcolumn.DecodeIndexedFSSTDictionaryColumnBlock(entry.name, blockBytes, int(entry.entryCount), typedcolumn.DictionaryDecodeMode{ValuesByCode: true}, &tmpOut); err != nil {
				ws.trimDictScratch()
				return err
			}
			for _, v := range tmpOut.ValuesByCode[entry.name] {
				if !hasVal {
					minB = append(minB[:0], v...)
					maxB = append(maxB[:0], v...)
					hasVal = true
				} else if bytes.Compare([]byte(v), minB) < 0 {
					minB = append(minB[:0], v...)
				} else if bytes.Compare([]byte(v), maxB) > 0 {
					maxB = append(maxB[:0], v...)
				}
			}
			if hasVal {
				out[colIdx].minStr = string(minB)
				out[colIdx].maxStr = string(maxB)
				out[colIdx].hasValue = true
			}
			ws.trimDictScratch()
			continue
		}
		if entry.flags == columnMetaDictIndexedFlagFrontCoded {
			if len(blockBytes) < columnMetaDictFrontCodedHeaderBytes {
				ws.trimDictScratch()
				return fmt.Errorf("truncated indexed front-coded dictionary %q header", entry.name)
			}
			totalStrBytesU64 := binary.LittleEndian.Uint64(blockBytes[:columnMetaDictFrontCodedHeaderBytes])
			if totalStrBytesU64 > columnMetaMaxDictSectionRawBytes {
				ws.trimDictScratch()
				return fmt.Errorf("indexed front-coded dictionary %q total_str_bytes=%d exceeds max=%d", entry.name, totalStrBytesU64, columnMetaMaxDictSectionRawBytes)
			}
			if maxExpanded := columnMetaFrontCodedExpandedBound(uint64(len(blockBytes)), columnMetaMaxDictSectionRawBytes); totalStrBytesU64 > maxExpanded {
				ws.trimDictScratch()
				return fmt.Errorf("indexed front-coded dictionary %q total_str_bytes=%d exceeds max expansion=%d for raw_len=%d", entry.name, totalStrBytesU64, maxExpanded, len(blockBytes))
			}
			totalStrBytes := int(totalStrBytesU64)
			blockOff = columnMetaDictFrontCodedHeaderBytes
			pos := 0
			prevLen := 0
			var curBuf []byte
			for j := uint32(0); j < entry.entryCount; j++ {
				if blockOff >= len(blockBytes) {
					ws.trimDictScratch()
					return fmt.Errorf("truncated indexed front-coded dictionary %q at entry %d", entry.name, j)
				}
				var sharedU64 uint64
				if b := blockBytes[blockOff]; b < 0x80 {
					sharedU64 = uint64(b)
					blockOff++
				} else {
					var n int
					sharedU64, n = binary.Uvarint(blockBytes[blockOff:])
					if n <= 0 {
						ws.trimDictScratch()
						return fmt.Errorf("malformed indexed front-coded dictionary %q shared varint at entry %d", entry.name, j)
					}
					blockOff += n
				}
				if blockOff >= len(blockBytes) {
					ws.trimDictScratch()
					return fmt.Errorf("truncated indexed front-coded dictionary %q at entry %d", entry.name, j)
				}
				var suffixLenU64 uint64
				if b := blockBytes[blockOff]; b < 0x80 {
					suffixLenU64 = uint64(b)
					blockOff++
				} else {
					var n int
					suffixLenU64, n = binary.Uvarint(blockBytes[blockOff:])
					if n <= 0 {
						ws.trimDictScratch()
						return fmt.Errorf("malformed indexed front-coded dictionary %q suffix varint at entry %d", entry.name, j)
					}
					blockOff += n
				}
				if j == 0 && sharedU64 != 0 {
					ws.trimDictScratch()
					return fmt.Errorf("indexed front-coded dictionary %q entry 0 non-zero shared=%d", entry.name, sharedU64)
				}
				if sharedU64 > uint64(prevLen) {
					ws.trimDictScratch()
					return fmt.Errorf("indexed front-coded dictionary %q entry %d shared=%d exceeds prev=%d", entry.name, j, sharedU64, prevLen)
				}
				if suffixLenU64 > uint64(len(blockBytes)-blockOff) {
					ws.trimDictScratch()
					return fmt.Errorf("truncated indexed front-coded dictionary %q suffix payload", entry.name)
				}
				shared := int(sharedU64)
				suffixLen := int(suffixLenU64)
				entryLen := shared + suffixLen
				if uint64(entryLen) > columnMetaMaxDictStringBytes {
					ws.trimDictScratch()
					return fmt.Errorf("indexed front-coded dictionary %q string bytes=%d exceeds max=%d", entry.name, entryLen, columnMetaMaxDictStringBytes)
				}
				if entryLen > totalStrBytes-pos {
					ws.trimDictScratch()
					return fmt.Errorf("indexed front-coded dictionary %q entry %d overflows total_str_bytes=%d", entry.name, j, totalStrBytes)
				}
				curBuf = append(curBuf[:shared], blockBytes[blockOff:blockOff+suffixLen]...)
				blockOff += suffixLen
				pos += entryLen
				prevLen = entryLen
				if !hasVal {
					minB = append(minB[:0], curBuf...)
					maxB = append(maxB[:0], curBuf...)
					hasVal = true
				} else if bytes.Compare(curBuf, minB) < 0 {
					minB = append(minB[:0], curBuf...)
				} else if bytes.Compare(curBuf, maxB) > 0 {
					maxB = append(maxB[:0], curBuf...)
				}
			}
			if pos != totalStrBytes {
				ws.trimDictScratch()
				return fmt.Errorf("indexed front-coded dictionary %q decoded bytes=%d want %d", entry.name, pos, totalStrBytes)
			}
		} else if entry.flags&columnMetaDictIndexedFlagDense != 0 {
			for j := uint32(0); j < entry.entryCount; j++ {
				if len(blockBytes)-blockOff < 4 {
					ws.trimDictScratch()
					return fmt.Errorf("truncated indexed dense dictionary %q string length", entry.name)
				}
				sLen := binary.LittleEndian.Uint32(blockBytes[blockOff : blockOff+4])
				blockOff += 4
				if uint64(sLen) > columnMetaMaxDictStringBytes || uint64(sLen) > uint64(len(blockBytes)-blockOff) {
					ws.trimDictScratch()
					return fmt.Errorf("invalid indexed dense dictionary %q string length=%d", entry.name, sLen)
				}
				s := blockBytes[blockOff : blockOff+int(sLen)]
				blockOff += int(sLen)
				if !hasVal {
					minB, maxB, hasVal = s, s, true
				} else if bytes.Compare(s, minB) < 0 {
					minB = s
				} else if bytes.Compare(s, maxB) > 0 {
					maxB = s
				}
			}
		} else {
			for j := uint32(0); j < entry.entryCount; j++ {
				if len(blockBytes)-blockOff < 12 {
					ws.trimDictScratch()
					return fmt.Errorf("truncated indexed sparse dictionary %q entry", entry.name)
				}
				code := int64(binary.LittleEndian.Uint64(blockBytes[blockOff : blockOff+8]))
				if code < 0 {
					ws.trimDictScratch()
					return fmt.Errorf("negative dictionary code %d in %q", code, entry.name)
				}
				blockOff += 8
				sLen := binary.LittleEndian.Uint32(blockBytes[blockOff : blockOff+4])
				blockOff += 4
				if uint64(sLen) > columnMetaMaxDictStringBytes || uint64(sLen) > uint64(len(blockBytes)-blockOff) {
					ws.trimDictScratch()
					return fmt.Errorf("invalid indexed sparse dictionary %q string length=%d", entry.name, sLen)
				}
				s := blockBytes[blockOff : blockOff+int(sLen)]
				blockOff += int(sLen)
				if !hasVal {
					minB, maxB, hasVal = s, s, true
				} else if bytes.Compare(s, minB) < 0 {
					minB = s
				} else if bytes.Compare(s, maxB) > 0 {
					maxB = s
				}
			}
		}
		if blockOff != len(blockBytes) {
			ws.trimDictScratch()
			return fmt.Errorf("trailing %d bytes in indexed dictionary block %q", len(blockBytes)-blockOff, entry.name)
		}
		if hasVal {
			out[colIdx].hasValue = true
			out[colIdx].minStr = string(minB)
			out[colIdx].maxStr = string(maxB)
		}
		ws.trimDictScratch()
	}
	return nil
}

func decompressColumnMetaDictV2Block(
	name string,
	payload []byte,
	codec typedcolumn.Compression,
	rawLen int,
	ws *columnMetaWorkerScratch,
) ([]byte, error) {
	if codec == typedcolumn.CompressionNone {
		// Uncompressed v2 column blocks are sliced directly with zero allocation
		// (matching typedcolumn.sectionPayloadBytesWithKnownRawLength and
		// decodeTypedColumnPreparedDictionarySectionBytes), so do not apply the
		// compressed-block decompression cap.
		decoded, err := typedcolumn.DecompressSectionPayloadInto(nil, codec, rawLen, payload, 0)
		if err != nil {
			return nil, fmt.Errorf("indexed dictionary %q: %w", name, err)
		}
		return decoded, nil
	}
	maxRawBytes := columnMetaDictSectionMaxRawBytes()
	scratchCap := rawLen
	if codec == typedcolumn.CompressionZSTD {
		scratchCap = rawLen + zstdDecodeFastSlack
	}
	dst := ws.allocDictScratch(scratchCap)
	decoded, err := typedcolumn.DecompressSectionPayloadInto(dst, codec, rawLen, payload, maxRawBytes)
	if err != nil {
		return nil, fmt.Errorf("indexed dictionary %q %s decode: %w", name, codec, err)
	}
	return decoded, nil
}

type columnMetaDictStreamCursor struct {
	br  *bufio.Reader
	rem int
	hdr [12]byte
}

func (c *columnMetaDictStreamCursor) readFull(dst []byte) error {
	if len(dst) > c.rem {
		return fmt.Errorf("dictionary stream truncated: need %d bytes, rem %d", len(dst), c.rem)
	}
	if _, err := io.ReadFull(c.br, dst); err != nil {
		return err
	}
	c.rem -= len(dst)
	return nil
}

func (c *columnMetaDictStreamCursor) readU32() (uint32, error) {
	if err := c.readFull(c.hdr[:4]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(c.hdr[:4]), nil
}

func (c *columnMetaDictStreamCursor) readI64U32() (int64, uint32, error) {
	if err := c.readFull(c.hdr[:12]); err != nil {
		return 0, 0, err
	}
	code := int64(binary.LittleEndian.Uint64(c.hdr[:8]))
	sLen := binary.LittleEndian.Uint32(c.hdr[8:12])
	return code, sLen, nil
}

func (c *columnMetaDictStreamCursor) discard(n int) error {
	if n < 0 || n > c.rem {
		return fmt.Errorf("dictionary stream discard %d exceeds rem %d", n, c.rem)
	}
	if n == 0 {
		return nil
	}
	skipped, err := c.br.Discard(n)
	c.rem -= skipped
	if err != nil {
		return err
	}
	if skipped != n {
		return fmt.Errorf("dictionary stream short discard %d want %d", skipped, n)
	}
	return nil
}

func (c *columnMetaDictStreamCursor) readBuf(buf *[]byte, n int) ([]byte, error) {
	if n < 0 || n > c.rem {
		return nil, fmt.Errorf("dictionary stream string length %d exceeds rem %d", n, c.rem)
	}
	if n == 0 {
		return nil, nil
	}
	if cap(*buf) < n {
		*buf = make([]byte, n)
	} else {
		*buf = (*buf)[:n]
	}
	if err := c.readFull(*buf); err != nil {
		return nil, err
	}
	return *buf, nil
}

func scanColumnMetaDictZSTDStream(
	payload []byte,
	rawBytes int,
	encoding typedcolumn.Encoding,
	wantIdx map[string]int,
	out []columnMetaStringMinMax,
	ws *columnMetaWorkerScratch,
) error {
	if ws.zstdState == nil {
		st, err := getColumnMetaZSTDStreamState()
		if err != nil {
			return fmt.Errorf("dictionaries zstd reader: %w", err)
		}
		ws.zstdState = st
	}
	zstdDec := ws.zstdState.dec
	br := ws.zstdState.br
	ws.bytesR.Reset(payload)
	if err := zstdDec.Reset(&ws.bytesR); err != nil {
		return fmt.Errorf("dictionaries zstd reset: %w", err)
	}
	defer func() {
		_ = zstdDec.Reset(nil)
		br.Reset(nil)
	}()

	lr := io.LimitReader(zstdDec, int64(rawBytes))
	br.Reset(lr)

	cur := columnMetaDictStreamCursor{br: br, rem: rawBytes}
	isDense := encoding == typedcolumn.EncodingDictionaryDense
	if isDense {
		if err := cur.readFull(cur.hdr[:8]); err != nil {
			return fmt.Errorf("truncated dense dictionary header: %w", err)
		}
		magic := binary.LittleEndian.Uint32(cur.hdr[0:4])
		if magic != columnMetaDictDenseMagic {
			return fmt.Errorf("invalid dense dictionary magic 0x%x", magic)
		}
		version := binary.LittleEndian.Uint16(cur.hdr[4:6])
		if version != columnMetaDictDenseVersion {
			return fmt.Errorf("unsupported dense dictionary version %d", version)
		}
		reserved := binary.LittleEndian.Uint16(cur.hdr[6:8])
		if reserved != 0 {
			return fmt.Errorf("dense dictionary reserved=%d want 0", reserved)
		}
	}
	count, err := cur.readU32()
	if err != nil {
		return fmt.Errorf("truncated dictionary count: %w", err)
	}
	if uint64(count)*8 > uint64(cur.rem) {
		return fmt.Errorf("dictionary count=%d exceeds remaining bytes=%d", count, cur.rem)
	}

	remaining := len(wantIdx)
	entryMinBytes := uint64(12)
	if isDense {
		entryMinBytes = 4
	}
	peekMax := br.Size() / 2

	for idx := uint32(0); idx < count && remaining > 0; idx++ {
		nameLen, err := cur.readU32()
		if err != nil {
			return fmt.Errorf("truncated dictionary column name length: %w", err)
		}
		if uint64(nameLen) > columnMetaMaxDictStringBytes || uint64(nameLen) > uint64(cur.rem) {
			return fmt.Errorf("invalid dictionary column name length=%d", nameLen)
		}
		nameBytes, err := cur.readBuf(&ws.nameBuf, int(nameLen))
		if err != nil {
			return fmt.Errorf("truncated dictionary column name: %w", err)
		}
		entryCount, err := cur.readU32()
		if err != nil {
			return fmt.Errorf("truncated dictionary entry count: %w", err)
		}
		if uint64(entryCount)*entryMinBytes > uint64(cur.rem) {
			return fmt.Errorf("dictionary entry count=%d exceeds remaining bytes=%d", entryCount, cur.rem)
		}

		colIdx, wanted := wantIdx[string(nameBytes)]
		if !wanted {
			if isDense {
				for j := uint32(0); j < entryCount; j++ {
					sLen, err := cur.readU32()
					if err != nil {
						return fmt.Errorf("truncated dense dictionary string length: %w", err)
					}
					if uint64(sLen) > uint64(cur.rem) {
						return fmt.Errorf("truncated dense dictionary string payload length=%d rem=%d", sLen, cur.rem)
					}
					if err := cur.discard(int(sLen)); err != nil {
						return fmt.Errorf("truncated dense dictionary string payload: %w", err)
					}
				}
			} else {
				for j := uint32(0); j < entryCount; j++ {
					_, sLen, err := cur.readI64U32()
					if err != nil {
						return fmt.Errorf("truncated raw dictionary entry: %w", err)
					}
					if uint64(sLen) > uint64(cur.rem) {
						return fmt.Errorf("truncated raw dictionary string payload length=%d rem=%d", sLen, cur.rem)
					}
					if err := cur.discard(int(sLen)); err != nil {
						return fmt.Errorf("truncated raw dictionary string payload: %w", err)
					}
				}
			}
			continue
		}

		if out[colIdx].found {
			return fmt.Errorf("duplicate dictionary column %q", string(nameBytes))
		}
		out[colIdx].found = true
		remaining--

		var hasVal bool
		ws.minBuf = ws.minBuf[:0]
		ws.maxBuf = ws.maxBuf[:0]

		for j := uint32(0); j < entryCount; j++ {
			var sLen uint32
			if isDense {
				sLen, err = cur.readU32()
				if err != nil {
					return fmt.Errorf("truncated dense dictionary string length: %w", err)
				}
			} else {
				var code int64
				code, sLen, err = cur.readI64U32()
				if err != nil {
					return fmt.Errorf("truncated raw dictionary entry: %w", err)
				}
				if code < 0 {
					return fmt.Errorf("negative dictionary code %d", code)
				}
			}
			n := int(sLen)
			if uint64(sLen) > uint64(cur.rem) {
				return fmt.Errorf("truncated dictionary string payload length=%d rem=%d", sLen, cur.rem)
			}
			if n == 0 {
				if !hasVal {
					ws.minBuf = ws.minBuf[:0]
					ws.maxBuf = ws.maxBuf[:0]
					hasVal = true
				} else if len(ws.minBuf) > 0 {
					ws.minBuf = ws.minBuf[:0]
				}
				continue
			}
			if n <= peekMax {
				s, err := cur.br.Peek(n)
				if err != nil {
					return fmt.Errorf("truncated dictionary string payload: %w", err)
				}
				if !hasVal {
					ws.minBuf = append(ws.minBuf[:0], s...)
					ws.maxBuf = append(ws.maxBuf[:0], s...)
					hasVal = true
				} else if bytes.Compare(s, ws.minBuf) < 0 {
					ws.minBuf = append(ws.minBuf[:0], s...)
				} else if bytes.Compare(s, ws.maxBuf) > 0 {
					ws.maxBuf = append(ws.maxBuf[:0], s...)
				}
				if err := cur.discard(n); err != nil {
					return err
				}
				continue
			}
			s, err := cur.readBuf(&ws.strBuf, n)
			if err != nil {
				return fmt.Errorf("truncated dictionary string payload: %w", err)
			}
			if !hasVal {
				ws.minBuf = append(ws.minBuf[:0], s...)
				ws.maxBuf = append(ws.maxBuf[:0], s...)
				hasVal = true
			} else if bytes.Compare(s, ws.minBuf) < 0 {
				ws.minBuf = append(ws.minBuf[:0], s...)
			} else if bytes.Compare(s, ws.maxBuf) > 0 {
				ws.maxBuf = append(ws.maxBuf[:0], s...)
			}
		}
		if hasVal {
			out[colIdx].hasValue = true
			out[colIdx].minStr = string(ws.minBuf)
			out[colIdx].maxStr = string(ws.maxBuf)
		}
	}

	if remaining > 0 {
		if cur.rem != 0 {
			return fmt.Errorf("trailing %d bytes in zstd dictionary section", cur.rem)
		}
		var extra [1]byte
		n, err := zstdDec.Read(extra[:])
		if n > 0 {
			return fmt.Errorf("zstd dictionary decoded length exceeds raw bytes=%d", rawBytes)
		}
		if err != nil && err != io.EOF {
			return fmt.Errorf("zstd dictionary frame verification: %w", err)
		}
	}
	return nil
}

// =============================================================================
// Bounded cross-query cache of parsed part headers & ColumnPartStats (I2)
// =============================================================================

type columnPartHeaderCacheKey struct {
	rootDir          string
	namespace        string
	fileID           uint32
	offset           int64
	length           int64
	verifiedChecksum uint32
}

type columnPartStatsVerification struct {
	verified     bool
	fullPart     bool
	fileIdentity columnAssetVerifiedChecksumFileIdentity
	statsOffset  int
	statsLength  int
	statsCRC32   uint32
}

func (v columnPartStatsVerification) matches(want columnPartStatsVerification) bool {
	if !v.verified || !want.verified {
		return false
	}
	if want.fileIdentity.valid && v.fileIdentity != want.fileIdentity {
		return false
	}
	if want.fullPart {
		return v.fullPart
	}
	if v.fullPart {
		return true
	}
	return v.statsOffset == want.statsOffset && v.statsLength == want.statsLength && v.statsCRC32 == want.statsCRC32
}

func (v columnPartStatsVerification) verifiedForPersistentPool(
	rootDir string,
	ref ColumnAssetRef,
	poolIdent columnAssetVerifiedChecksumFileIdentity,
	fullVerifiedInPool bool,
) bool {
	if !v.verified {
		return false
	}
	if poolIdent.valid && v.fileIdentity != poolIdent {
		return false
	}
	if fullVerifiedInPool {
		return true
	}
	if v.fullPart {
		return false
	}
	if v.statsLength == 0 {
		return true
	}
	return columnAssetVerifiedSectionCacheContains(rootDir, ref, poolIdent, v.statsOffset, v.statsLength, v.statsCRC32)
}

func (c *columnPhysicalAssetReadCache) verifiedPersistentPoolIdentity(ref ColumnAssetRef) (columnAssetVerifiedChecksumFileIdentity, bool, bool, error) {
	if c == nil || !c.returnViews || c.forceReadAtFallback || c.operationLocal || c.servingSourceAccess != nil {
		return columnAssetVerifiedChecksumFileIdentity{}, false, false, nil
	}
	if c.readIntegrity != ColumnAssetReadIntegrityCachedVerify || !c.verifyChecksum {
		return columnAssetVerifiedChecksumFileIdentity{}, false, false, nil
	}
	if ref.Checksum == 0 || ref.Length <= 0 || ref.Offset < 0 {
		return columnAssetVerifiedChecksumFileIdentity{}, false, false, nil
	}
	if err := validateColumnAssetRefForPlan(ref); err != nil {
		return columnAssetVerifiedChecksumFileIdentity{}, false, false, err
	}
	if ref.Namespace != c.namespace {
		return columnAssetVerifiedChecksumFileIdentity{}, false, false, fmt.Errorf("collections: column physical asset ref namespace=%q want %q", ref.Namespace, c.namespace)
	}
	if columnAssetCipherForRoot(c.rootDir) != nil {
		return columnAssetVerifiedChecksumFileIdentity{}, false, false, nil
	}
	if borrow, err := c.shouldBorrowServingAsset(ref); err != nil {
		return columnAssetVerifiedChecksumFileIdentity{}, false, false, err
	} else if borrow {
		return columnAssetVerifiedChecksumFileIdentity{}, false, false, nil
	}
	if c.isRemoteRef(ref) {
		return columnAssetVerifiedChecksumFileIdentity{}, false, false, nil
	}
	reader, err := c.fileForRef(ref)
	if err != nil {
		return columnAssetVerifiedChecksumFileIdentity{}, false, false, err
	}
	if reader == nil || reader.poolLease == nil || len(reader.mmap) == 0 || !reader.identity.valid {
		return columnAssetVerifiedChecksumFileIdentity{}, false, false, nil
	}
	if !c.trustCachedVerifyFileIdentity && reader.poolLease.entry != nil {
		currentInfo, statErr := os.Stat(reader.poolLease.entry.key)
		if statErr != nil || !columnAssetFileInfoMatches(reader.poolLease.entry.fileInfo, currentInfo) {
			reader.identity = columnAssetVerifiedChecksumFileIdentity{}
			_ = reader.poolLease.pool.InvalidateSegment(reader.poolLease.entry.key)
			return columnAssetVerifiedChecksumFileIdentity{}, false, false, nil
		}
	}
	end := ref.Offset + ref.Length
	if end < ref.Offset || end > int64(len(reader.mmap)) {
		return columnAssetVerifiedChecksumFileIdentity{}, false, false, nil
	}
	fullVerified := columnAssetVerifiedChecksumCacheContains(c.rootDir, ref, reader.identity)
	metaVerified := columnAssetVerifiedSectionCacheContains(c.rootDir, ref, reader.identity, columnAssetVerifiedPartMetaSentinelOffset, 0, 0)
	return reader.identity, fullVerified, metaVerified, nil
}

type columnPartHeaderCacheSnapshot struct {
	imageHeader typedcolumn.ColumnPartImage
	statsParsed bool
	statsVerif  columnPartStatsVerification
	hasIntStats bool
	partStats   typedcolumn.ColumnPartStats
	intMeta     map[string]typedColumnAdapterInt64MetaStat
}

const (
	defaultColumnPartMetaCacheMaxBytes64 int64 = 512 << 20 // 512 MiB on 64-bit
	defaultColumnPartMetaCacheMaxBytes32 int64 = 64 << 20  // 64 MiB on 32-bit
	maxValidatedSchemasPerPartMeta             = 4
)

func defaultColumnPartMetaCacheMaxBytes() int64 {
	if ^uint(0)>>63 == 1 {
		return defaultColumnPartMetaCacheMaxBytes64
	}
	return defaultColumnPartMetaCacheMaxBytes32
}

type cachedValidatedPartSchema struct {
	digest   [32]byte
	columns  []typedColumnAdapterColumn // strictly read-only; stored definitions already applied
	colIndex map[string]int             // Field.Name, Field.Path, Definition.Name -> index in columns
}

type cachedPartIntZoneStat struct {
	hasRange     bool
	allNull      bool
	nullOrDefCnt int
	minVal       int64
	maxVal       int64
}

// cachedColumnPartMeta holds an immutable, payload-detached *typedcolumn.ColumnPart
// (built with IncludeRowLocators=false) alongside per-block byte offsets into the
// raw part image and lazily validated schema/zone summaries. Callers MUST treat
// part and all slices/maps inside it as strictly read-only.
type cachedColumnPartMeta struct {
	part             *typedcolumn.ColumnPart
	blockDataOffsets map[string][]int // colName -> per-block byte offset in raw part image
	hasNonRawColumns bool
	approxBytes      int64

	primarySchema atomic.Pointer[cachedValidatedPartSchema]
	schemaMu      sync.RWMutex
	extraSchemas  []*cachedValidatedPartSchema

	intZoneMu    sync.RWMutex
	intZoneStats map[string]cachedPartIntZoneStat

	nullSummaryMu  sync.RWMutex
	colNullSummary map[string]cachedPartColNullSummary
}

type cachedPartColNullSummary struct {
	allNull      bool
	hasNull      bool
	nullOrDefCnt int
}

func (m *cachedColumnPartMeta) lookupValidatedSchema(digest [32]byte) *cachedValidatedPartSchema {
	if m == nil {
		return nil
	}
	if primary := m.primarySchema.Load(); primary != nil && primary.digest == digest {
		return primary
	}
	m.schemaMu.RLock()
	for _, s := range m.extraSchemas {
		if s.digest == digest {
			m.schemaMu.RUnlock()
			return s
		}
	}
	m.schemaMu.RUnlock()
	return nil
}

func (m *cachedColumnPartMeta) storeValidatedSchema(s *cachedValidatedPartSchema) {
	if m == nil || s == nil {
		return
	}
	if m.primarySchema.CompareAndSwap(nil, s) {
		return
	}
	if primary := m.primarySchema.Load(); primary != nil && primary.digest == s.digest {
		return
	}
	m.schemaMu.Lock()
	defer m.schemaMu.Unlock()
	for _, existing := range m.extraSchemas {
		if existing.digest == s.digest {
			return
		}
	}
	if len(m.extraSchemas) < maxValidatedSchemasPerPartMeta {
		m.extraSchemas = append(m.extraSchemas, s)
	}
}

func (m *cachedColumnPartMeta) intZoneStat(colName string) (cachedPartIntZoneStat, bool) {
	if m == nil || m.part == nil {
		return cachedPartIntZoneStat{}, false
	}
	m.intZoneMu.RLock()
	if m.intZoneStats != nil {
		if st, ok := m.intZoneStats[colName]; ok {
			m.intZoneMu.RUnlock()
			return st, true
		}
	}
	m.intZoneMu.RUnlock()

	st, ok := computeColumnPartIntZoneStat(m.part, colName)
	if !ok {
		return cachedPartIntZoneStat{}, false
	}
	m.intZoneMu.Lock()
	if m.intZoneStats == nil {
		m.intZoneStats = make(map[string]cachedPartIntZoneStat, 4)
	}
	m.intZoneStats[colName] = st
	m.intZoneMu.Unlock()
	return st, true
}

func (m *cachedColumnPartMeta) colNullStat(colName string) (cachedPartColNullSummary, bool) {
	if m == nil || m.part == nil {
		return cachedPartColNullSummary{}, false
	}
	m.nullSummaryMu.RLock()
	if m.colNullSummary != nil {
		if st, ok := m.colNullSummary[colName]; ok {
			m.nullSummaryMu.RUnlock()
			return st, true
		}
	}
	m.nullSummaryMu.RUnlock()

	st, ok := computeColumnPartColNullSummary(m.part, colName)
	if !ok {
		return cachedPartColNullSummary{}, false
	}
	m.nullSummaryMu.Lock()
	if m.colNullSummary == nil {
		m.colNullSummary = make(map[string]cachedPartColNullSummary, 4)
	}
	m.colNullSummary[colName] = st
	m.nullSummaryMu.Unlock()
	return st, true
}

func computeColumnPartColNullSummary(cp *typedcolumn.ColumnPart, colName string) (cachedPartColNullSummary, bool) {
	if cp == nil {
		return cachedPartColNullSummary{}, false
	}
	pc, ok := cp.Columns[colName]
	if !ok {
		return cachedPartColNullSummary{}, false
	}
	if len(pc.Blocks) == 0 {
		if cp.Descriptor.RowCount == 0 {
			return cachedPartColNullSummary{allNull: true}, true
		}
		return cachedPartColNullSummary{}, false
	}
	totalRows := 0
	nullOrDef := 0
	for _, blk := range pc.Blocks {
		totalRows += blk.Granule.Rows
		nullOrDef += blk.Granule.NullCount + blk.Granule.DefaultCount
	}
	return cachedPartColNullSummary{
		allNull:      totalRows == 0 || nullOrDef >= totalRows,
		hasNull:      nullOrDef > 0,
		nullOrDefCnt: nullOrDef,
	}, true
}

func computeColumnPartIntZoneStat(cp *typedcolumn.ColumnPart, colName string) (cachedPartIntZoneStat, bool) {
	if cp == nil {
		return cachedPartIntZoneStat{}, false
	}
	if st, ok := cp.ColumnStats.Int64Column(colName); ok {
		rows := cp.Descriptor.RowCount
		if st.Count > 0 {
			rows = st.Count
		}
		nullOrDef := st.NullCount
		if rows > st.ValueCount && rows-st.ValueCount > nullOrDef {
			nullOrDef = rows - st.ValueCount
		}
		return cachedPartIntZoneStat{
			hasRange:     st.HasMinMax,
			allNull:      st.ValueCount == 0,
			nullOrDefCnt: nullOrDef,
			minVal:       st.Min,
			maxVal:       st.Max,
		}, true
	}
	pc, ok := cp.Columns[colName]
	if !ok || len(pc.Blocks) == 0 || pc.Definition.StatsDisabled {
		return cachedPartIntZoneStat{}, false
	}
	allNonNullHave := true
	hasAnyMinMax := false
	var minV, maxV int64
	totalRows := 0
	nullOrDef := 0
	for _, blk := range pc.Blocks {
		g := blk.Granule
		totalRows += g.Rows
		blockNullOrDef := g.NullCount + g.DefaultCount
		nullOrDef += blockNullOrDef
		if !g.HasMinMax {
			if blockNullOrDef < g.Rows {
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
	return cachedPartIntZoneStat{
		hasRange:     allNonNullHave && hasAnyMinMax,
		allNull:      totalRows == 0 || nullOrDef >= totalRows,
		nullOrDefCnt: nullOrDef,
		minVal:       minV,
		maxVal:       maxV,
	}, true
}

func buildDetachedCachedColumnPartMeta(image typedcolumn.ColumnPartImage, cp *typedcolumn.ColumnPart) *cachedColumnPartMeta {
	if cp == nil {
		return nil
	}
	sectionOffsetByCol := make(map[string]int, len(cp.Columns))
	for _, sec := range image.Sections {
		if sec.Kind == typedcolumn.ColumnPartImageSectionColumnData && sec.Column != "" {
			sectionOffsetByCol[sec.Column] = sec.Offset
		}
	}
	blockDataOffsets := make(map[string][]int, len(cp.Columns))
	hasNonRaw := false
	approxBytes := int64(512) + int64(len(cp.Descriptor.Granules))*64 + int64(len(cp.Marks))*64 + int64(len(cp.Descriptor.Columns))*128
	for name, col := range cp.Columns {
		approxBytes += 128 + int64(len(col.Blocks))*256
		if col.Definition.Encoding == typedcolumn.EncodingRawUint32OffsetsList || col.Definition.Encoding == typedcolumn.EncodingRawBytesOffsets {
			hasNonRaw = true
			for i := range col.Blocks {
				col.Blocks[i].Granule.Payload = nil
			}
			cp.Columns[name] = col
			continue
		}
		secOff, hasSec := sectionOffsetByCol[name]
		if hasSec && len(col.Blocks) > 0 {
			offs := make([]int, len(col.Blocks))
			off := secOff
			for i := range col.Blocks {
				offs[i] = off
				off += col.Blocks[i].Descriptor.StoredBytes
				col.Blocks[i].Granule.Payload = nil
			}
			blockDataOffsets[name] = offs
			approxBytes += int64(len(offs)) * 8
		} else {
			for i := range col.Blocks {
				col.Blocks[i].Granule.Payload = nil
			}
		}
		cp.Columns[name] = col
	}
	return &cachedColumnPartMeta{
		part:             cp,
		blockDataOffsets: blockDataOffsets,
		hasNonRawColumns: hasNonRaw,
		approxBytes:      approxBytes,
	}
}

type columnPartHeaderCacheEntry struct {
	key             columnPartHeaderCacheKey
	hasHeader       bool
	imageHeader     typedcolumn.ColumnPartImage
	statsParsed     bool
	statsVerif      columnPartStatsVerification
	hasIntStats     bool
	partStats       typedcolumn.ColumnPartStats
	intMeta         map[string]typedColumnAdapterInt64MetaStat
	baseZoneMap     *typedcolumn.PartZoneMap
	layoutChecksums *columnPartLayoutChecksums
	partMeta        *cachedColumnPartMeta
	partMetaLRUElem *list.Element
	lruElem         *list.Element
}

type columnPartHeaderCacheStats struct {
	Hits              uint64
	Misses            uint64
	Evictions         uint64
	Invalidations     uint64
	ActiveEntries     int
	PartMetaHits      uint64
	PartMetaMisses    uint64
	PartMetaEvictions uint64
	PartMetaBytes     int64
	PartMetaEntries   int
}

type columnPartHeaderCache struct {
	mu                sync.Mutex
	maxEntries        int
	maxPartMetaBytes  int64
	entries           map[columnPartHeaderCacheKey]*columnPartHeaderCacheEntry
	lru               *list.List
	partMetaLRU       *list.List
	partMetaBytes     int64
	hits              uint64
	misses            uint64
	evictions         uint64
	invalidations     uint64
	partMetaHits      uint64
	partMetaMisses    uint64
	partMetaEvictions uint64
}

var globalColumnPartHeaderCache = newColumnPartHeaderCache(defaultColumnPartHeaderCacheEntries)

func newColumnPartHeaderCache(maxEntries int) *columnPartHeaderCache {
	return newColumnPartHeaderCacheWithPartMetaBudget(maxEntries, defaultColumnPartMetaCacheMaxBytes())
}

func newColumnPartHeaderCacheWithPartMetaBudget(maxEntries int, maxPartMetaBytes int64) *columnPartHeaderCache {
	if maxEntries <= 0 {
		maxEntries = defaultColumnPartHeaderCacheEntries
	}
	if maxPartMetaBytes < 0 {
		maxPartMetaBytes = 0
	}
	return &columnPartHeaderCache{
		maxEntries:       maxEntries,
		maxPartMetaBytes: maxPartMetaBytes,
		entries:          make(map[columnPartHeaderCacheKey]*columnPartHeaderCacheEntry, 128),
		lru:              list.New(),
		partMetaLRU:      list.New(),
	}
}

func columnPartHeaderCacheKeyForRef(rootDir string, ref ColumnAssetRef) (columnPartHeaderCacheKey, bool) {
	if rootDir == "" {
		return columnPartHeaderCacheKey{}, false
	}
	return columnPartHeaderCacheKeyForCleanRoot(filepath.Clean(rootDir), ref)
}

func columnPartHeaderCacheKeyForCleanRoot(cleanRootDir string, ref ColumnAssetRef) (columnPartHeaderCacheKey, bool) {
	if cleanRootDir == "" || ref.Namespace == "" || ref.FileID == 0 || ref.Length <= 0 || ref.Offset < 0 || ref.Checksum == 0 {
		return columnPartHeaderCacheKey{}, false
	}
	return columnPartHeaderCacheKey{
		rootDir:          cleanRootDir,
		namespace:        ref.Namespace,
		fileID:           ref.FileID,
		offset:           ref.Offset,
		length:           ref.Length,
		verifiedChecksum: ref.Checksum,
	}, true
}

func (c *columnPartHeaderCache) get(key columnPartHeaderCacheKey) (columnPartHeaderCacheSnapshot, bool) {
	if c == nil {
		return columnPartHeaderCacheSnapshot{}, false
	}
	c.mu.Lock()
	entry := c.entries[key]
	if entry == nil || !entry.hasHeader {
		c.misses++
		c.mu.Unlock()
		return columnPartHeaderCacheSnapshot{}, false
	}
	c.hits++
	if entry.lruElem != nil {
		c.lru.MoveToFront(entry.lruElem)
	}
	snap := columnPartHeaderCacheSnapshot{
		imageHeader: entry.imageHeader,
		statsParsed: entry.statsParsed,
		statsVerif:  entry.statsVerif,
		hasIntStats: entry.hasIntStats,
		partStats:   entry.partStats,
		intMeta:     entry.intMeta,
	}
	c.mu.Unlock()
	return snap, true
}

func (c *columnPartHeaderCache) putHeader(key columnPartHeaderCacheKey, imageHeader typedcolumn.ColumnPartImage) {
	if c == nil {
		return
	}
	// Never retain a slice pointing into mmap or scratch buffers.
	imageHeader.Bytes = nil
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing := c.entries[key]; existing != nil {
		existing.hasHeader = true
		existing.imageHeader = imageHeader
		if existing.lruElem != nil {
			c.lru.MoveToFront(existing.lruElem)
		}
		return
	}
	entry := &columnPartHeaderCacheEntry{
		key:         key,
		hasHeader:   true,
		imageHeader: imageHeader,
	}
	entry.lruElem = c.lru.PushFront(entry)
	c.entries[key] = entry
	c.evictLocked()
}

func (c *columnPartHeaderCache) putHeaderAndStats(
	key columnPartHeaderCacheKey,
	imageHeader typedcolumn.ColumnPartImage,
	hasIntStats bool,
	partStats typedcolumn.ColumnPartStats,
	intMeta map[string]typedColumnAdapterInt64MetaStat,
) {
	c.putHeaderAndStatsVerified(key, imageHeader, hasIntStats, partStats, intMeta, columnPartStatsVerification{})
}

func (c *columnPartHeaderCache) putHeaderAndStatsVerified(
	key columnPartHeaderCacheKey,
	imageHeader typedcolumn.ColumnPartImage,
	hasIntStats bool,
	partStats typedcolumn.ColumnPartStats,
	intMeta map[string]typedColumnAdapterInt64MetaStat,
	statsVerif columnPartStatsVerification,
) {
	if c == nil {
		return
	}
	imageHeader.Bytes = nil
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing := c.entries[key]; existing != nil {
		existing.hasHeader = true
		existing.imageHeader = imageHeader
		existing.statsParsed = true
		existing.statsVerif = statsVerif
		existing.hasIntStats = hasIntStats
		existing.partStats = partStats
		existing.intMeta = intMeta
		if existing.lruElem != nil {
			c.lru.MoveToFront(existing.lruElem)
		}
		return
	}
	entry := &columnPartHeaderCacheEntry{
		key:         key,
		hasHeader:   true,
		imageHeader: imageHeader,
		statsParsed: true,
		statsVerif:  statsVerif,
		hasIntStats: hasIntStats,
		partStats:   partStats,
		intMeta:     intMeta,
	}
	entry.lruElem = c.lru.PushFront(entry)
	c.entries[key] = entry
	c.evictLocked()
}

func (c *columnPartHeaderCache) getBaseZoneMap(key columnPartHeaderCacheKey) (*typedcolumn.PartZoneMap, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	entry := c.entries[key]
	if entry == nil || entry.baseZoneMap == nil {
		c.misses++
		c.mu.Unlock()
		return nil, false
	}
	c.hits++
	if entry.lruElem != nil {
		c.lru.MoveToFront(entry.lruElem)
	}
	zm := entry.baseZoneMap
	c.mu.Unlock()
	return zm, true
}

func (c *columnPartHeaderCache) putBaseZoneMap(key columnPartHeaderCacheKey, zm *typedcolumn.PartZoneMap) {
	if c == nil || zm == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing := c.entries[key]; existing != nil {
		existing.baseZoneMap = zm
		if existing.lruElem != nil {
			c.lru.MoveToFront(existing.lruElem)
		}
		return
	}
	entry := &columnPartHeaderCacheEntry{
		key:         key,
		baseZoneMap: zm,
	}
	entry.lruElem = c.lru.PushFront(entry)
	c.entries[key] = entry
	c.evictLocked()
}

func (c *columnPartHeaderCache) getImageAndPartMeta(key columnPartHeaderCacheKey) (typedcolumn.ColumnPartImage, bool, *cachedColumnPartMeta) {
	if c == nil {
		return typedcolumn.ColumnPartImage{}, false, nil
	}
	c.mu.Lock()
	entry := c.entries[key]
	if entry == nil || !entry.hasHeader {
		c.misses++
		c.partMetaMisses++
		c.mu.Unlock()
		return typedcolumn.ColumnPartImage{}, false, nil
	}
	c.hits++
	if entry.lruElem != nil && entry.lruElem != c.lru.Front() {
		c.lru.MoveToFront(entry.lruElem)
	}
	hdr := entry.imageHeader
	meta := entry.partMeta
	if meta != nil {
		c.partMetaHits++
		if entry.partMetaLRUElem != nil && entry.partMetaLRUElem != c.partMetaLRU.Front() {
			c.partMetaLRU.MoveToFront(entry.partMetaLRUElem)
		}
	} else {
		c.partMetaMisses++
	}
	c.mu.Unlock()
	return hdr, true, meta
}

func (c *columnPartHeaderCache) putHeaderAndPartMeta(
	key columnPartHeaderCacheKey,
	imageHeader typedcolumn.ColumnPartImage,
	partMeta *cachedColumnPartMeta,
) *cachedColumnPartMeta {
	if c == nil {
		return partMeta
	}
	// Never retain a slice pointing into mmap or scratch buffers.
	imageHeader.Bytes = nil
	c.mu.Lock()
	defer c.mu.Unlock()
	entry := c.entries[key]
	if entry == nil {
		entry = &columnPartHeaderCacheEntry{
			key:         key,
			hasHeader:   true,
			imageHeader: imageHeader,
		}
		entry.lruElem = c.lru.PushFront(entry)
		c.entries[key] = entry
	} else {
		entry.hasHeader = true
		entry.imageHeader = imageHeader
		if entry.lruElem != nil && entry.lruElem != c.lru.Front() {
			c.lru.MoveToFront(entry.lruElem)
		}
	}
	if partMeta != nil {
		// If a peer worker already installed partMeta for this immutable key,
		// reuse the canonical instance so schema/zone sub-caches converge.
		if entry.partMeta != nil {
			if entry.partMetaLRUElem != nil && entry.partMetaLRUElem != c.partMetaLRU.Front() {
				c.partMetaLRU.MoveToFront(entry.partMetaLRUElem)
			}
			return entry.partMeta
		}
		if c.maxPartMetaBytes > 0 && partMeta.approxBytes > 0 && partMeta.approxBytes <= c.maxPartMetaBytes {
			entry.partMeta = partMeta
			entry.partMetaLRUElem = c.partMetaLRU.PushFront(entry)
			c.partMetaBytes += partMeta.approxBytes
			c.evictPartMetaLocked()
		}
	}
	c.evictLocked()
	return partMeta
}

func (c *columnPartHeaderCache) detachEntryPartMetaLocked(entry *columnPartHeaderCacheEntry) {
	if entry == nil || entry.partMeta == nil {
		return
	}
	if entry.partMetaLRUElem != nil {
		c.partMetaLRU.Remove(entry.partMetaLRUElem)
		entry.partMetaLRUElem = nil
	}
	c.partMetaBytes -= entry.partMeta.approxBytes
	if c.partMetaBytes < 0 {
		c.partMetaBytes = 0
	}
	entry.partMeta = nil
}

func (c *columnPartHeaderCache) evictPartMetaLocked() {
	for c.maxPartMetaBytes > 0 && c.partMetaBytes > c.maxPartMetaBytes {
		back := c.partMetaLRU.Back()
		if back == nil {
			c.partMetaBytes = 0
			break
		}
		victim := back.Value.(*columnPartHeaderCacheEntry)
		c.detachEntryPartMetaLocked(victim)
		c.partMetaEvictions++
	}
}

func (c *columnPartHeaderCache) evictLocked() {
	for c.maxEntries > 0 && len(c.entries) > c.maxEntries {
		back := c.lru.Back()
		if back == nil {
			break
		}
		victim := back.Value.(*columnPartHeaderCacheEntry)
		c.detachEntryPartMetaLocked(victim)
		c.lru.Remove(back)
		victim.lruElem = nil
		delete(c.entries, victim.key)
		c.evictions++
	}
}

func (c *columnPartHeaderCache) invalidateSegment(rootDir, namespace string, fileID uint32) {
	if c == nil || rootDir == "" {
		return
	}
	cleanRoot := filepath.Clean(rootDir)
	c.mu.Lock()
	for k, entry := range c.entries {
		if k.rootDir == cleanRoot && k.namespace == namespace && k.fileID == fileID {
			c.detachEntryPartMetaLocked(entry)
			if entry.lruElem != nil {
				c.lru.Remove(entry.lruElem)
				entry.lruElem = nil
			}
			delete(c.entries, k)
			c.invalidations++
		}
	}
	c.mu.Unlock()
}

func (c *columnPartHeaderCache) invalidateNamespace(rootDir, namespace string) {
	if c == nil || rootDir == "" {
		return
	}
	cleanRoot := filepath.Clean(rootDir)
	c.mu.Lock()
	for k, entry := range c.entries {
		if k.rootDir == cleanRoot && k.namespace == namespace {
			c.detachEntryPartMetaLocked(entry)
			if entry.lruElem != nil {
				c.lru.Remove(entry.lruElem)
				entry.lruElem = nil
			}
			delete(c.entries, k)
			c.invalidations++
		}
	}
	c.mu.Unlock()
}

func (c *columnPartHeaderCache) invalidateRoot(rootDir string) {
	if c == nil || rootDir == "" {
		return
	}
	cleanRoot := filepath.Clean(rootDir)
	c.mu.Lock()
	for k, entry := range c.entries {
		if k.rootDir == cleanRoot {
			c.detachEntryPartMetaLocked(entry)
			if entry.lruElem != nil {
				c.lru.Remove(entry.lruElem)
				entry.lruElem = nil
			}
			delete(c.entries, k)
			c.invalidations++
		}
	}
	c.mu.Unlock()
}

func (c *columnPartHeaderCache) hasRootNonBlocking(cleanRoot string) bool {
	if c == nil || cleanRoot == "" {
		return false
	}
	if !c.mu.TryLock() {
		return true
	}
	found := false
	for k := range c.entries {
		if k.rootDir == cleanRoot {
			found = true
			break
		}
	}
	c.mu.Unlock()
	return found
}

func (c *columnPartHeaderCache) invalidateRootNonBlocking(cleanRoot string) {
	if c == nil || cleanRoot == "" {
		return
	}
	if !c.mu.TryLock() {
		return
	}
	for k, entry := range c.entries {
		if k.rootDir == cleanRoot {
			c.detachEntryPartMetaLocked(entry)
			if entry.lruElem != nil {
				c.lru.Remove(entry.lruElem)
				entry.lruElem = nil
			}
			delete(c.entries, k)
			c.invalidations++
		}
	}
	c.mu.Unlock()
}

func (c *columnPartHeaderCache) clear() {
	if c == nil {
		return
	}
	c.mu.Lock()
	clear(c.entries)
	c.lru.Init()
	c.partMetaLRU.Init()
	c.partMetaBytes = 0
	c.mu.Unlock()
}

func (c *columnPartHeaderCache) stats() columnPartHeaderCacheStats {
	if c == nil {
		return columnPartHeaderCacheStats{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return columnPartHeaderCacheStats{
		Hits:              c.hits,
		Misses:            c.misses,
		Evictions:         c.evictions,
		Invalidations:     c.invalidations,
		ActiveEntries:     len(c.entries),
		PartMetaHits:      c.partMetaHits,
		PartMetaMisses:    c.partMetaMisses,
		PartMetaEvictions: c.partMetaEvictions,
		PartMetaBytes:     c.partMetaBytes,
		PartMetaEntries:   c.partMetaLRU.Len(),
	}
}

func lookupOrParseColumnPartMetaCached(rootDir string, ref ColumnAssetRef, raw []byte) (typedcolumn.ColumnPartImage, *cachedColumnPartMeta, bool, error) {
	return lookupOrParseColumnPartMetaInCache(globalColumnPartHeaderCache, rootDir, ref, raw)
}

func lookupOrParseColumnPartMetaInCache(
	cache *columnPartHeaderCache,
	rootDir string,
	ref ColumnAssetRef,
	raw []byte,
) (typedcolumn.ColumnPartImage, *cachedColumnPartMeta, bool, error) {
	key, cacheable := columnPartHeaderCacheKeyForRef(rootDir, ref)
	var (
		image     typedcolumn.ColumnPartImage
		hasHeader bool
	)
	if cacheable && cache != nil {
		hdr, okHdr, meta := cache.getImageAndPartMeta(key)
		if okHdr {
			image = hdr
			image.Bytes = raw
			hasHeader = true
			if meta != nil {
				return image, meta, true, nil
			}
		}
	}
	if !hasHeader {
		var err error
		image, err = typedcolumn.ParseColumnPartImage(raw)
		if err != nil {
			return typedcolumn.ColumnPartImage{}, nil, false, err
		}
	}
	cp, err := typedcolumn.ColumnPartFromImageWithOptions(image, typedcolumn.ColumnPartImageReadOptions{
		IncludeRowLocators:          false,
		ValidateRowLocators:         false,
		IncludeAggregateMetadata:    false,
		DeferPayloadShapeValidation: true,
	})
	if err != nil {
		return typedcolumn.ColumnPartImage{}, nil, false, err
	}
	meta := buildDetachedCachedColumnPartMeta(image, cp)
	if cacheable && cache != nil {
		meta = cache.putHeaderAndPartMeta(key, image, meta)
	}
	return image, meta, false, nil
}

func lookupOrParseColumnPartImageCached(rootDir string, ref ColumnAssetRef, raw []byte) (typedcolumn.ColumnPartImage, bool, error) {
	return lookupOrParseColumnPartImageInCache(globalColumnPartHeaderCache, rootDir, ref, raw)
}

func lookupOrParseColumnPartImageInCache(cache *columnPartHeaderCache, rootDir string, ref ColumnAssetRef, raw []byte) (typedcolumn.ColumnPartImage, bool, error) {
	key, cacheable := columnPartHeaderCacheKeyForRef(rootDir, ref)
	if cacheable && cache != nil {
		if snap, ok := cache.get(key); ok {
			img := snap.imageHeader
			img.Bytes = raw
			return img, true, nil
		}
	}
	img, err := typedcolumn.ParseColumnPartImage(raw)
	if err != nil {
		return typedcolumn.ColumnPartImage{}, false, err
	}
	if cacheable && cache != nil {
		cache.putHeader(key, img)
	}
	return img, false, nil
}

func lookupOrParseColumnPartMetadataSummaryCached(rootDir string, ref ColumnAssetRef, raw []byte, needIntStats bool) (typedColumnAdapterMetadataPartSummary, bool, error) {
	return lookupOrParseColumnPartMetadataSummaryVerifiedInCache(globalColumnPartHeaderCache, rootDir, ref, raw, needIntStats, columnPartStatsVerification{})
}

func lookupOrParseColumnPartMetadataSummaryVerifiedCached(rootDir string, ref ColumnAssetRef, raw []byte, needIntStats bool, statsVerif columnPartStatsVerification) (typedColumnAdapterMetadataPartSummary, bool, error) {
	return lookupOrParseColumnPartMetadataSummaryVerifiedInCache(globalColumnPartHeaderCache, rootDir, ref, raw, needIntStats, statsVerif)
}

func lookupOrParseColumnPartMetadataSummaryInCache(cache *columnPartHeaderCache, rootDir string, ref ColumnAssetRef, raw []byte, needIntStats bool) (typedColumnAdapterMetadataPartSummary, bool, error) {
	return lookupOrParseColumnPartMetadataSummaryVerifiedInCache(cache, rootDir, ref, raw, needIntStats, columnPartStatsVerification{})
}

func lookupOrParseColumnPartMetadataSummaryVerifiedInCache(cache *columnPartHeaderCache, rootDir string, ref ColumnAssetRef, raw []byte, needIntStats bool, statsVerif columnPartStatsVerification) (typedColumnAdapterMetadataPartSummary, bool, error) {
	key, cacheable := columnPartHeaderCacheKeyForRef(rootDir, ref)
	var cachedHeader *typedcolumn.ColumnPartImage
	if cacheable && cache != nil {
		if snap, ok := cache.get(key); ok {
			statsOK := !needIntStats || (snap.statsParsed && (!statsVerif.verified || snap.statsVerif.matches(statsVerif)))
			if statsOK {
				return typedColumnAdapterMetadataPartSummary{
					Rows:        snap.imageHeader.Rows,
					HasIntStats: snap.hasIntStats,
					IntStats:    snap.intMeta,
				}, true, nil
			}
			if !statsVerif.verified || !snap.statsParsed {
				hdr := snap.imageHeader
				hdr.Bytes = raw
				cachedHeader = &hdr
			}
		}
	}
	var image typedcolumn.ColumnPartImage
	if cachedHeader != nil {
		image = *cachedHeader
	} else {
		var err error
		image, err = typedcolumn.ParseColumnPartImage(raw)
		if err != nil {
			return typedColumnAdapterMetadataPartSummary{}, false, err
		}
	}
	out := typedColumnAdapterMetadataPartSummary{Rows: image.Rows}
	if !needIntStats {
		if cacheable && cache != nil {
			cache.putHeader(key, image)
		}
		return out, false, nil
	}
	section, ok, err := image.ColumnStatsSection()
	if err != nil {
		return out, false, err
	}
	var partStats typedcolumn.ColumnPartStats
	if ok {
		end := section.Offset + section.Length
		if section.Offset < 0 || section.Length < 0 || end > len(raw) {
			return out, false, fmt.Errorf("collections: column stats section out of bounds")
		}
		partStats, err = typedcolumn.DecodeColumnPartStatsImageSection(section, raw[section.Offset:end])
		if err != nil {
			return out, false, err
		}
		if partStats.PartID != image.PartID || partStats.Rows != image.Rows {
			return out, false, fmt.Errorf("collections: column stats header part_id=%d rows=%d mismatch image part_id=%d rows=%d", partStats.PartID, partStats.Rows, image.PartID, image.Rows)
		}
		out.HasIntStats = true
		if len(partStats.Int64) > 0 {
			out.IntStats = make(map[string]typedColumnAdapterInt64MetaStat, len(partStats.Int64))
			for name, st := range partStats.Int64 {
				if err := typedcolumn.ValidateInt64ColumnStatsBlockTotals(st); err != nil {
					return out, false, err
				}
				out.IntStats[name] = typedColumnAdapterInt64MetaStat{
					ValueCount:   st.ValueCount,
					SumValid:     st.SumValid,
					Sum:          st.Sum,
					HasSum128:    st.HasSum128,
					Sum128Lo:     st.Sum128Lo,
					Sum128Hi:     st.Sum128Hi,
					HasMinMax:    st.HasMinMax,
					Min:          st.Min,
					Max:          st.Max,
					HasZeroCount: st.HasZeroCount,
					ZeroCount:    st.ZeroCount,
				}
			}
		}
	}
	if cacheable && cache != nil {
		cache.putHeaderAndStatsVerified(key, image, out.HasIntStats, partStats, out.IntStats, statsVerif)
	}
	return out, false, nil
}

// =============================================================================
// Section-scoped layout-contract checksum index for cold projected scans
// =============================================================================

type columnPartV2DictIndexRange struct {
	blockOff int
	compLen  int
}

type columnPartV2DictIndexTable struct {
	dictSecLen int
	entries    map[string]columnPartV2DictIndexRange
}

type columnPartLayoutChecksums struct {
	*typedcolumn.ColumnPartLayoutContractFast
	verifiedDictIndex      atomic.Pointer[columnPartV2DictIndexTable]
	verifiedDictLengthsIdx atomic.Pointer[typedcolumn.DictLengthsIndex]
}

func (c *columnPartHeaderCache) getLayoutChecksums(key columnPartHeaderCacheKey) (*columnPartLayoutChecksums, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	entry := c.entries[key]
	if entry == nil || entry.layoutChecksums == nil {
		c.mu.Unlock()
		return nil, false
	}
	if entry.lruElem != nil && entry.lruElem != c.lru.Front() {
		c.lru.MoveToFront(entry.lruElem)
	}
	lc := entry.layoutChecksums
	c.mu.Unlock()
	return lc, true
}

func (c *columnPartHeaderCache) putLayoutChecksums(key columnPartHeaderCacheKey, lc *columnPartLayoutChecksums) *columnPartLayoutChecksums {
	if c == nil || lc == nil {
		return lc
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing := c.entries[key]; existing != nil {
		if existing.layoutChecksums != nil {
			if existing.lruElem != nil && existing.lruElem != c.lru.Front() {
				c.lru.MoveToFront(existing.lruElem)
			}
			return existing.layoutChecksums
		}
		existing.layoutChecksums = lc
		if existing.lruElem != nil && existing.lruElem != c.lru.Front() {
			c.lru.MoveToFront(existing.lruElem)
		}
		return lc
	}
	entry := &columnPartHeaderCacheEntry{
		key:             key,
		layoutChecksums: lc,
	}
	entry.lruElem = c.lru.PushFront(entry)
	c.entries[key] = entry
	c.evictLocked()
	return lc
}

// parseColumnPartLayoutChecksumsFast delegates directly to
// typedcolumn.ParseColumnPartLayoutContractFast (supporting v2, v3, and v4 with
// compact 16-byte per-block PayloadCRC32 descriptors).
func parseColumnPartLayoutChecksumsFast(data []byte) (*columnPartLayoutChecksums, error) {
	fast, err := typedcolumn.ParseColumnPartLayoutContractFast(data)
	if err != nil {
		return nil, err
	}
	return &columnPartLayoutChecksums{
		ColumnPartLayoutContractFast: fast,
	}, nil
}

const columnAssetBatchMadviseMaxBytes int64 = 256 << 20

var columnAssetMadviseWillNeedHook atomic.Pointer[func(mapped []byte, off, length int64)]

type columnPartPendingSectionVerify struct {
	label  string
	prefix string
	name   string
	suffix string
	sec    typedcolumn.ColumnPartLayoutContractSection
}

func (p columnPartPendingSectionVerify) labelString() string {
	if p.label != "" {
		return p.label
	}
	if p.prefix == "" && p.suffix == "" {
		return p.name
	}
	return p.prefix + p.name + p.suffix
}

func madviseColumnAssetWillNeedWithHook(mapped []byte, off, length int64) {
	if fn := columnAssetMadviseWillNeedHook.Load(); fn != nil {
		(*fn)(mapped, off, length)
	}
	madviseColumnAssetWillNeed(mapped, off, length)
}

func verifyColumnPartSectionChecksum(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	secLabel string,
	sec typedcolumn.ColumnPartLayoutContractSection,
) error {
	return verifyColumnPartNamedSectionChecksum(rc, ref, pview, "", secLabel, "", sec)
}

func verifyColumnPartNamedSectionChecksum(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	prefix string,
	name string,
	suffix string,
	sec typedcolumn.ColumnPartLayoutContractSection,
) error {
	if sec.Offset < 0 || sec.Length < 0 || sec.Offset > len(pview.raw) || sec.Length > len(pview.raw)-sec.Offset {
		return fmt.Errorf("collections: column physical asset %s section [%d:%d] outside raw len=%d", (columnPartPendingSectionVerify{prefix: prefix, name: name, suffix: suffix}).labelString(), sec.Offset, sec.Offset+sec.Length, len(pview.raw))
	}
	if columnAssetVerifiedSectionCacheContains(rc.rootDir, ref, pview.fileIdentity, sec.Offset, sec.Length, sec.Checksum) {
		return nil
	}
	if pview.reader != nil && len(pview.reader.mmap) > 0 {
		madviseColumnAssetWillNeedWithHook(pview.reader.mmap, ref.Offset+int64(sec.Offset), int64(sec.Length))
	}
	return verifyColumnPartNamedSectionChecksumNoPrefetch(rc, ref, pview, prefix, name, suffix, sec)
}

func verifyColumnPartSectionChecksumNoPrefetch(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	secLabel string,
	sec typedcolumn.ColumnPartLayoutContractSection,
) error {
	return verifyColumnPartNamedSectionChecksumNoPrefetch(rc, ref, pview, "", secLabel, "", sec)
}

func verifyColumnPartNamedSectionChecksumNoPrefetch(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	prefix string,
	name string,
	suffix string,
	sec typedcolumn.ColumnPartLayoutContractSection,
) error {
	if sec.Offset < 0 || sec.Length < 0 || sec.Offset > len(pview.raw) || sec.Length > len(pview.raw)-sec.Offset {
		return fmt.Errorf("collections: column physical asset %s section [%d:%d] outside raw len=%d", (columnPartPendingSectionVerify{prefix: prefix, name: name, suffix: suffix}).labelString(), sec.Offset, sec.Offset+sec.Length, len(pview.raw))
	}
	if columnAssetVerifiedSectionCacheContains(rc.rootDir, ref, pview.fileIdentity, sec.Offset, sec.Length, sec.Checksum) {
		return nil
	}
	secBytes := pview.raw[sec.Offset : sec.Offset+sec.Length]
	columnAssetSectionChecksumBytes.Add(int64(len(secBytes)))
	if got := crc.Checksum(secBytes); got != sec.Checksum {
		return fmt.Errorf("collections: column physical asset %s section checksum=%08x does not match layout contract checksum=%08x", (columnPartPendingSectionVerify{prefix: prefix, name: name, suffix: suffix}).labelString(), got, sec.Checksum)
	}
	columnAssetVerifiedSectionCacheStore(rc.rootDir, ref, pview.fileIdentity, sec.Offset, sec.Length, sec.Checksum)
	return nil
}

// verifyColumnPartSectionChecksumsBatch verifies a batch of layout-contract
// sections using a 2-pass pattern: Pass 1 validates all bounds, filters out
// already-verified sections, and issues upfront MADV_WILLNEED across unverified
// sections (bounded by columnAssetBatchMadviseMaxBytes) so storage I/O pipelines
// in parallel; Pass 2 runs deterministic CRC32 verification and cache updates.
func verifyColumnPartSectionChecksumsBatch(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	pending []columnPartPendingSectionVerify,
) error {
	if len(pending) == 0 {
		return nil
	}
	if len(pending) == 1 {
		p0 := pending[0]
		return verifyColumnPartNamedSectionChecksum(rc, ref, pview, p0.prefix, p0.name, p0.suffix, p0.sec)
	}
	var unverifiedStack [16]int
	unverified := unverifiedStack[:0]
	for i := range pending {
		sec := pending[i].sec
		if sec.Offset < 0 || sec.Length < 0 || sec.Offset > len(pview.raw) || sec.Length > len(pview.raw)-sec.Offset {
			return fmt.Errorf("collections: column physical asset %s section [%d:%d] outside raw len=%d", pending[i].labelString(), sec.Offset, sec.Offset+sec.Length, len(pview.raw))
		}
		if columnAssetVerifiedSectionCacheContains(rc.rootDir, ref, pview.fileIdentity, sec.Offset, sec.Length, sec.Checksum) {
			continue
		}
		unverified = append(unverified, i)
	}
	if len(unverified) == 0 {
		return nil
	}
	if pview.reader != nil && len(pview.reader.mmap) > 0 {
		var rawRangesStack [16]columnAssetByteRange
		rawRanges := rawRangesStack[:0]
		for _, idx := range unverified {
			sec := pending[idx].sec
			if sec.Length <= 0 {
				continue
			}
			rawRanges = append(rawRanges, columnAssetByteRange{
				off:    ref.Offset + int64(sec.Offset),
				length: int64(sec.Length),
			})
		}
		var coalescedStack [16]columnAssetByteRange
		coalesced := coalesceColumnAssetMadviseRanges(
			rawRanges,
			columnAssetMadviseCoalesceGapBytes,
			columnAssetMadviseCoalesceMaxRunBytes,
			columnAssetBatchMadviseMaxBytes,
			coalescedStack[:0],
		)
		for _, r := range coalesced {
			madviseColumnAssetWillNeedMinWithHook(pview.reader.mmap, r.off, r.length, columnAssetMadvisePrefetchMinBytes)
		}
	}
	// Verify all pending sections without issuing additional per-section
	// MADV_WILLNEED calls so sections beyond columnAssetBatchMadviseMaxBytes
	// cannot bypass the batch byte cap.
	for _, idx := range unverified {
		p := pending[idx]
		if err := verifyColumnPartNamedSectionChecksumNoPrefetch(rc, ref, pview, p.prefix, p.name, p.suffix, p.sec); err != nil {
			return err
		}
	}
	return nil
}

func findColumnPartImageSection(image typedcolumn.ColumnPartImage, kind typedcolumn.ColumnPartImageSectionKind) (typedcolumn.ColumnPartImageSection, bool) {
	for _, s := range image.Sections {
		if s.Kind == kind {
			return s, true
		}
	}
	return typedcolumn.ColumnPartImageSection{}, false
}

func findColumnPartImageColumnSection(image typedcolumn.ColumnPartImage, kind typedcolumn.ColumnPartImageSectionKind, colName string) (typedcolumn.ColumnPartImageSection, bool) {
	for _, s := range image.Sections {
		if s.Kind == kind && s.Column == colName {
			return s, true
		}
	}
	return typedcolumn.ColumnPartImageSection{}, false
}

// verifyColumnPartMetadataSections validates a cold demand-paged part's
// manifest against its writer-certified layout contract and (when
// verifyDescriptor is true) verifies the descriptor section CRC32 without
// touching unprojected column payloads. Falls back to full-part verification
// for legacy/synthetic parts lacking a layout contract section.
func verifyColumnPartMetadataSections(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	image typedcolumn.ColumnPartImage,
	verifyDescriptor bool,
	metaCacheable bool,
) (*columnPartLayoutChecksums, error) {
	if !pview.sectionScoped {
		return nil, nil
	}
	if ref.PartID != 0 && image.PartID != ref.PartID {
		return nil, fmt.Errorf("collections: column physical asset part_id=%d does not match ref part_id=%d", image.PartID, ref.PartID)
	}
	contractSec, err := image.LayoutContractSection()
	if err != nil {
		// Fail-safe fallback for legacy/synthetic parts without a layout contract:
		// perform full-part CRC32 verification.
		if verifyErr := rc.verifyReadChecksum(pview.raw, ref, pview.reader); verifyErr != nil {
			return nil, verifyErr
		}
		return nil, nil
	}

	var (
		hk    columnPartHeaderCacheKey
		hasHK bool
		lc    *columnPartLayoutChecksums
	)
	if metaCacheable {
		hk, hasHK = columnPartHeaderCacheKeyForRef(rc.rootDir, ref)
		if hasHK && columnAssetVerifiedSectionCacheContains(rc.rootDir, ref, pview.fileIdentity, columnAssetVerifiedPartMetaSentinelOffset, 0, 0) {
			if cachedLC, ok := globalColumnPartHeaderCache.getLayoutChecksums(hk); ok {
				lc = cachedLC
			}
		}
	}
	if lc == nil {
		if contractSec.Offset < 0 || contractSec.Length <= 0 || contractSec.Offset > len(pview.raw) || contractSec.Length > len(pview.raw)-contractSec.Offset {
			return nil, fmt.Errorf("collections: column physical asset layout contract section [%d:%d] outside raw len=%d", contractSec.Offset, contractSec.Offset+contractSec.Length, len(pview.raw))
		}
		if pview.reader != nil && len(pview.reader.mmap) > 0 {
			madviseColumnAssetWillNeedMinWithHook(pview.reader.mmap, ref.Offset+int64(contractSec.Offset), int64(contractSec.Length), columnAssetMadvisePrefetchMinBytes)
		}
		contractPayload, decErr := typedcolumn.DecompressColumnPartLayoutContractSection(contractSec, pview.raw[contractSec.Offset:contractSec.Offset+contractSec.Length])
		if decErr != nil {
			return nil, decErr
		}
		parsedLC, parseErr := parseColumnPartLayoutChecksumsFast(contractPayload)
		if parseErr != nil {
			return nil, parseErr
		}
		if parsedLC.PartID != image.PartID || parsedLC.Rows != image.Rows || parsedLC.ImageVersion != image.Version || parsedLC.ManifestBytes != image.ManifestBytes {
			return nil, fmt.Errorf("collections: column physical asset layout contract header mismatch part_id=(%d,%d) rows=(%d,%d) version=(%d,%d) manifest=(%d,%d)",
				parsedLC.PartID, image.PartID, parsedLC.Rows, image.Rows, parsedLC.ImageVersion, image.Version, parsedLC.ManifestBytes, image.ManifestBytes)
		}
		descSec, okDesc := findColumnPartImageSection(image, typedcolumn.ColumnPartImageSectionDescriptor)
		if !okDesc {
			return nil, fmt.Errorf("collections: column physical asset missing descriptor section")
		}
		if parsedLC.Descriptor.Offset != descSec.Offset || parsedLC.Descriptor.Length != descSec.Length {
			return nil, fmt.Errorf("collections: column physical asset descriptor section bounds=(%d,%d) do not match layout contract=(%d,%d)",
				descSec.Offset, descSec.Length, parsedLC.Descriptor.Offset, parsedLC.Descriptor.Length)
		}
		lc = parsedLC
	}

	if verifyDescriptor {
		if err := verifyColumnPartSectionChecksum(rc, ref, pview, "descriptor", lc.Descriptor); err != nil {
			return nil, err
		}
		if hasHK {
			lc = globalColumnPartHeaderCache.putLayoutChecksums(hk, lc)
		}
		columnAssetVerifiedSectionCacheStore(rc.rootDir, ref, pview.fileIdentity, columnAssetVerifiedPartMetaSentinelOffset, 0, 0)
	}
	return lc, nil
}

// verifyColumnPartColumnStatsSection validates and CRC32C-verifies only the
// part's column_stats section against Layout Contract v4's ColumnStats entry,
// allowing metadata aggregates and stats-before-descriptor integer zone pruning
// to avoid reading or decompressing part_descriptor.
func verifyColumnPartColumnStatsSection(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	image typedcolumn.ColumnPartImage,
	lc *columnPartLayoutChecksums,
) error {
	if !pview.sectionScoped || lc == nil {
		return nil
	}
	if !lc.HasColumnStats {
		return fmt.Errorf("collections: column physical asset layout contract lacks column_stats checksum")
	}
	statsSec, okStats, err := image.ColumnStatsSection()
	if err != nil {
		return err
	}
	if !okStats {
		return fmt.Errorf("collections: column physical asset missing column_stats section declared in layout contract")
	}
	if statsSec.Offset != lc.ColumnStats.Offset || statsSec.Length != lc.ColumnStats.Length {
		return fmt.Errorf("collections: column physical asset column_stats section bounds=(%d,%d) do not match layout contract=(%d,%d)",
			statsSec.Offset, statsSec.Length, lc.ColumnStats.Offset, lc.ColumnStats.Length)
	}
	return verifyColumnPartSectionChecksum(rc, ref, pview, "column_stats", lc.ColumnStats)
}

func lookupOrParseColumnPartStatsCached(
	cleanRootDir string,
	ref ColumnAssetRef,
	image typedcolumn.ColumnPartImage,
	raw []byte,
	cacheable bool,
	statsVerif columnPartStatsVerification,
) (typedcolumn.ColumnPartStats, bool, error) {
	var hk columnPartHeaderCacheKey
	var hasHK bool
	if cacheable && cleanRootDir != "" {
		hk, hasHK = columnPartHeaderCacheKeyForCleanRoot(cleanRootDir, ref)
		if hasHK {
			if snap, ok := globalColumnPartHeaderCache.get(hk); ok && snap.statsParsed && (!statsVerif.verified || snap.statsVerif.matches(statsVerif)) {
				return snap.partStats, snap.hasIntStats, nil
			}
		}
	}
	section, ok, err := image.ColumnStatsSection()
	if err != nil {
		return typedcolumn.ColumnPartStats{}, false, err
	}
	if !ok {
		if hasHK {
			globalColumnPartHeaderCache.putHeaderAndStatsVerified(hk, image, false, typedcolumn.ColumnPartStats{}, nil, statsVerif)
		}
		return typedcolumn.ColumnPartStats{}, false, nil
	}
	end := section.Offset + section.Length
	if section.Offset < 0 || section.Length < 0 || end > len(raw) {
		return typedcolumn.ColumnPartStats{}, false, fmt.Errorf("collections: column stats section out of bounds")
	}
	partStats, err := typedcolumn.DecodeColumnPartStatsImageSection(section, raw[section.Offset:end])
	if err != nil {
		return typedcolumn.ColumnPartStats{}, false, err
	}
	if partStats.PartID != image.PartID || partStats.Rows != image.Rows {
		return typedcolumn.ColumnPartStats{}, false, fmt.Errorf("collections: column stats header part_id=%d rows=%d mismatch image part_id=%d rows=%d", partStats.PartID, partStats.Rows, image.PartID, image.Rows)
	}
	var intMeta map[string]typedColumnAdapterInt64MetaStat
	if len(partStats.Int64) > 0 {
		intMeta = make(map[string]typedColumnAdapterInt64MetaStat, len(partStats.Int64))
		for name, st := range partStats.Int64 {
			if err := typedcolumn.ValidateInt64ColumnStatsBlockTotals(st); err != nil {
				return typedcolumn.ColumnPartStats{}, false, err
			}
			intMeta[name] = typedColumnAdapterInt64MetaStat{
				ValueCount:   st.ValueCount,
				SumValid:     st.SumValid,
				Sum:          st.Sum,
				HasSum128:    st.HasSum128,
				Sum128Lo:     st.Sum128Lo,
				Sum128Hi:     st.Sum128Hi,
				HasMinMax:    st.HasMinMax,
				Min:          st.Min,
				Max:          st.Max,
				HasZeroCount: st.HasZeroCount,
				ZeroCount:    st.ZeroCount,
			}
		}
	}
	if hasHK {
		globalColumnPartHeaderCache.putHeaderAndStatsVerified(hk, image, true, partStats, intMeta, statsVerif)
	}
	return partStats, true, nil
}

func evalIntZoneBoundsMatchesPred(
	pred ColumnZonePredicate,
	nullable bool,
	hasRange bool,
	allNull bool,
	nullOrDefCnt int,
	minV int64,
	maxV int64,
) bool {
	if !pred.Negated && pred.Op == ColumnZoneOpIn && len(pred.IntSet) == 0 {
		return false
	}
	if nullable && (pred.Op == ColumnZoneOpNeq || pred.Negated) {
		return true
	}
	op, neg := typedColumnAdapterNormalizeZoneOp(pred.Op, pred.Negated)
	if pred.RequireNoNullsToPrune {
		if allNull || (nullable && nullOrDefCnt > 0) {
			return true
		}
	} else if allNull {
		switch op {
		case ColumnZoneOpEq, ColumnZoneOpLt, ColumnZoneOpLte, ColumnZoneOpGt, ColumnZoneOpGte:
			return false
		case ColumnZoneOpIn:
			if !neg {
				return false
			}
		}
		return true
	}
	if !hasRange {
		return true
	}
	switch op {
	case ColumnZoneOpEq:
		return pred.IntVal >= minV && pred.IntVal <= maxV
	case ColumnZoneOpNeq:
		return !(minV == pred.IntVal && maxV == pred.IntVal && nullOrDefCnt == 0)
	case ColumnZoneOpLt:
		return minV < pred.IntVal
	case ColumnZoneOpLte:
		return minV <= pred.IntVal
	case ColumnZoneOpGt:
		return maxV > pred.IntVal
	case ColumnZoneOpGte:
		return maxV >= pred.IntVal
	case ColumnZoneOpIn:
		if !neg {
			for _, v := range pred.IntSet {
				if v >= minV && v <= maxV {
					return true
				}
			}
			return false
		}
		if len(pred.IntSet) > 0 && minV == maxV && nullOrDefCnt == 0 {
			for _, v := range pred.IntSet {
				if minV == v {
					return false
				}
			}
		}
		return true
	}
	return true
}

func evalIntZoneBoundsMatchesTopK(
	topKBound *ColumnTopKBound,
	topKNullsLast bool,
	hasRange bool,
	allNull bool,
	hasNull bool,
	minV int64,
	maxV int64,
) bool {
	if topKBound == nil || topKBound.IsString {
		return true
	}
	boundVal, active := topKBound.Current()
	if !active {
		return true
	}
	if !topKNullsLast {
		if hasNull {
			return true
		}
		if !hasRange {
			return true
		}
		if topKBound.Desc {
			return maxV >= boundVal
		}
		return minV <= boundVal
	}
	if allNull {
		return false
	}
	if !hasRange {
		return true
	}
	if topKBound.Desc {
		return maxV >= boundVal
	}
	return minV <= boundVal
}

// columnPartStatsMatchesNonStringZone evaluates non-string integer ZonePredicates
// and optional non-string TopKBound directly against verified ColumnPartStats
// (both part-level and, when enableBlockPruning is true, per-block) BEFORE
// reading or decompressing part_descriptor. Conservatively returns true when
// stats are absent for any referenced column (e.g., pre-evolution parts).
func columnPartStatsMatchesNonStringZone(
	partStats typedcolumn.ColumnPartStats,
	partRows int,
	fieldByName map[string]TypedStorageField,
	preds []ColumnZonePredicate,
	topKBound *ColumnTopKBound,
	topKNullsLast bool,
	enableBlockPruning bool,
	enableTopKBlockPruning bool,
) bool {
	if len(preds) > 0 && partRows <= 0 {
		return false
	}
	numBlocks := 0
	for _, pred := range preds {
		if pred.IsString {
			continue
		}
		if !pred.Negated && pred.Op == ColumnZoneOpIn && len(pred.IntSet) == 0 {
			return false
		}
		f, ok := fieldByName[pred.Column]
		if !ok || projectedColumnKindForValueType(f.ValueType) != ProjectedColumnInt64 {
			continue
		}
		physName := f.Name
		if physName == "" {
			physName = f.Path
		}
		st, ok := partStats.Int64Column(physName)
		if !ok {
			continue
		}
		rows := partRows
		if st.Count > 0 {
			rows = st.Count
		}
		nullOrDef := st.NullCount
		if rows > st.ValueCount && rows-st.ValueCount > nullOrDef {
			nullOrDef = rows - st.ValueCount
		}
		if !evalIntZoneBoundsMatchesPred(pred, f.Nullable, st.HasMinMax, st.ValueCount == 0, nullOrDef, st.Min, st.Max) {
			return false
		}
		if numBlocks == 0 && len(st.Blocks) > 0 {
			numBlocks = len(st.Blocks)
		}
	}

	var topKField TypedStorageField
	var topKStats typedcolumn.Int64ColumnStats
	hasTopKStats := false
	if topKBound != nil && !topKBound.IsString && topKBound.Column != "" && topKBound.hasActiveBound() {
		if f, ok := fieldByName[topKBound.Column]; ok && columnMetadataAggSupportsIntStats(f.ValueType) {
			physName := f.Name
			if physName == "" {
				physName = f.Path
			}
			if st, ok := partStats.Int64Column(physName); ok {
				rows := st.Count
				hasNull := st.NullCount > 0 || st.ValueCount < rows
				if !evalIntZoneBoundsMatchesTopK(topKBound, topKNullsLast, st.HasMinMax, st.ValueCount == 0, hasNull, st.Min, st.Max) {
					return false
				}
				topKField = f
				topKStats = st
				hasTopKStats = true
				if numBlocks == 0 && enableTopKBlockPruning && len(st.Blocks) > 0 {
					numBlocks = len(st.Blocks)
				}
			}
		}
	}

	if !enableBlockPruning || numBlocks <= 1 || partRows <= 0 {
		return true
	}

	// Only combine per-block stats across columns whose block row boundaries
	// (FirstRow and RowCount) match identically. Columns with different block
	// layouts fall back to the conservative part-level check already run above.
	var refBlocks []typedcolumn.Int64BlockStats
	for _, pred := range preds {
		if pred.IsString {
			continue
		}
		f, ok := fieldByName[pred.Column]
		if !ok || projectedColumnKindForValueType(f.ValueType) != ProjectedColumnInt64 {
			continue
		}
		physName := f.Name
		if physName == "" {
			physName = f.Path
		}
		if st, ok := partStats.Int64Column(physName); ok && len(st.Blocks) == numBlocks {
			refBlocks = st.Blocks
			break
		}
	}
	if len(refBlocks) == 0 && enableTopKBlockPruning && hasTopKStats && len(topKStats.Blocks) == numBlocks {
		refBlocks = topKStats.Blocks
	}
	if len(refBlocks) != numBlocks {
		return true
	}
	blockLayoutMatchesRef := func(cand []typedcolumn.Int64BlockStats) bool {
		if len(cand) != len(refBlocks) {
			return false
		}
		for i := range refBlocks {
			if cand[i].FirstRow != refBlocks[i].FirstRow || cand[i].RowCount != refBlocks[i].RowCount {
				return false
			}
		}
		return true
	}
	topKBlockAligned := enableTopKBlockPruning && hasTopKStats && blockLayoutMatchesRef(topKStats.Blocks)

	// Check whether at least one block survives all aligned integer predicates
	// (and Top-K block bound if enabled & aligned). If zero blocks survive,
	// prune the entire part without touching part_descriptor.
	for bi := 0; bi < numBlocks; bi++ {
		blockOK := true
		for _, pred := range preds {
			if pred.IsString {
				continue
			}
			f, ok := fieldByName[pred.Column]
			if !ok || projectedColumnKindForValueType(f.ValueType) != ProjectedColumnInt64 {
				continue
			}
			physName := f.Name
			if physName == "" {
				physName = f.Path
			}
			st, ok := partStats.Int64Column(physName)
			if !ok || !blockLayoutMatchesRef(st.Blocks) {
				continue
			}
			blk := st.Blocks[bi]
			bNullOrDef := blk.NullCount
			if blk.RowCount > blk.ValueCount && blk.RowCount-blk.ValueCount > bNullOrDef {
				bNullOrDef = blk.RowCount - blk.ValueCount
			}
			if !evalIntZoneBoundsMatchesPred(pred, f.Nullable, blk.HasMinMax, blk.ValueCount == 0, bNullOrDef, blk.Min, blk.Max) {
				blockOK = false
				break
			}
		}
		if blockOK && topKBlockAligned {
			_ = topKField
			blk := topKStats.Blocks[bi]
			bHasNull := blk.NullCount > 0 || blk.ValueCount < blk.RowCount
			if !evalIntZoneBoundsMatchesTopK(topKBound, topKNullsLast, blk.HasMinMax, blk.ValueCount == 0, bHasNull, blk.Min, blk.Max) {
				blockOK = false
			}
		}
		if blockOK {
			return true
		}
	}
	return false
}

const columnPartSelectiveBlockCRCMaxPct = 70

type columnPartPendingBlockVerify struct {
	physName string
	blockIdx int
	offset   int
	length   int
	crc32    uint32
}

// verifyColumnPartBlockChecksumsBatch runs 2-pass upfront MADV_WILLNEED + CRC32
// verification across selected per-block byte ranges WITHOUT marking whole
// column sections in columnAssetVerifiedSectionCache (so unverified sibling
// blocks always verify fail-closed on future queries).
func verifyColumnPartBlockChecksumsBatch(
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	pending []columnPartPendingBlockVerify,
) error {
	if len(pending) == 0 {
		return nil
	}
	for i := range pending {
		p := pending[i]
		if p.offset < 0 || p.length < 0 || p.offset > len(pview.raw) || p.length > len(pview.raw)-p.offset {
			return fmt.Errorf("collections: column physical asset column %s[%d] block [%d:%d] outside raw len=%d", p.physName, p.blockIdx, p.offset, p.offset+p.length, len(pview.raw))
		}
	}
	if pview.reader != nil && len(pview.reader.mmap) > 0 {
		var rawRangesStack [32]columnAssetByteRange
		rawRanges := rawRangesStack[:0]
		for i := range pending {
			p := pending[i]
			if p.length <= 0 {
				continue
			}
			rawRanges = append(rawRanges, columnAssetByteRange{
				off:    ref.Offset + int64(p.offset),
				length: int64(p.length),
			})
		}
		var coalescedStack [32]columnAssetByteRange
		coalesced := coalesceColumnAssetMadviseRanges(
			rawRanges,
			columnAssetMadviseCoalesceGapBytes,
			columnAssetMadviseCoalesceMaxRunBytes,
			columnAssetBatchMadviseMaxBytes,
			coalescedStack[:0],
		)
		for _, r := range coalesced {
			madviseColumnAssetWillNeedMinWithHook(pview.reader.mmap, r.off, r.length, columnAssetMadvisePrefetchMinBytes)
		}
	}
	for i := range pending {
		p := pending[i]
		blkBytes := pview.raw[p.offset : p.offset+p.length]
		columnAssetSectionChecksumBytes.Add(int64(len(blkBytes)))
		if got := crc.Checksum(blkBytes); got != p.crc32 {
			return fmt.Errorf("collections: column physical asset column %s[%d] block checksum=%08x does not match layout contract payload_crc32=%08x", p.physName, p.blockIdx, got, p.crc32)
		}
	}
	return nil
}

func validateColumnPartBlockRange(
	physName string,
	colLC typedcolumn.ColumnPartLayoutContractFastColumn,
	part *typedColumnAdapterPart,
	blockIdx int,
	br typedcolumn.ColumnPartLayoutContractBlockRange,
) (int, int, error) {
	secStart := uint64(colLC.Section.Offset)
	secEnd := secStart + uint64(colLC.Section.Length)
	blkEnd := br.Offset + uint64(br.Length)
	if br.Offset < secStart || blkEnd < br.Offset || blkEnd > secEnd || blkEnd > uint64(math.MaxInt) {
		return 0, 0, fmt.Errorf("collections: column physical asset column %q block %d range [%d:%d] outside section [%d:%d]",
			physName, blockIdx, br.Offset, blkEnd, secStart, secEnd)
	}
	if part != nil && part.Part != nil {
		if partCol, ok := part.Part.Columns[physName]; ok {
			if len(partCol.Blocks) != colLC.BlockCount {
				return 0, 0, fmt.Errorf("collections: column physical asset column %q descriptor blocks=%d mismatch layout contract blocks=%d",
					physName, len(partCol.Blocks), colLC.BlockCount)
			}
			if blockIdx >= 0 && blockIdx < len(partCol.Blocks) && partCol.Blocks[blockIdx].Descriptor.StoredBytes != int(br.Length) {
				return 0, 0, fmt.Errorf("collections: column physical asset column %q block %d stored_bytes=%d mismatch layout contract length=%d",
					physName, blockIdx, partCol.Blocks[blockIdx].Descriptor.StoredBytes, br.Length)
			}
		}
	}
	return int(br.Offset), int(br.Length), nil
}

// verifyColumnPartSelectedBlockChecksums verifies projected columns using
// Layout Contract v4 per-block PayloadCRC32 whenever keepBlock selects a strict
// subset of blocks whose combined bytes are < 70% of a column section (and the
// whole column section is not already cached as verified). Falls back cleanly
// to whole-section verification (and caches the whole section) when all blocks
// survive, surviving bytes >= 70%, or on legacy v2/v3 / offsets-list columns.
func verifyColumnPartSelectedBlockChecksums(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	image typedcolumn.ColumnPartImage,
	part *typedColumnAdapterPart,
	lc *columnPartLayoutChecksums,
	colNames []string,
	skipCols []bool,
	keepBlock []bool,
) error {
	if !pview.sectionScoped || lc == nil || len(colNames) == 0 {
		return nil
	}
	if len(keepBlock) == 0 {
		return verifyColumnPartProjectedColumnSections(rc, ref, pview, image, part, lc, colNames, skipCols)
	}
	keptCount := 0
	for _, keep := range keepBlock {
		if keep {
			keptCount++
		}
	}
	if keptCount == 0 {
		return nil
	}
	if keptCount >= len(keepBlock) {
		return verifyColumnPartProjectedColumnSections(rc, ref, pview, image, part, lc, colNames, skipCols)
	}

	var wholePendingStack [16]columnPartPendingSectionVerify
	wholePending := wholePendingStack[:0]
	var blockPendingStack [32]columnPartPendingBlockVerify
	blockPending := blockPendingStack[:0]

	for i, name := range colNames {
		if i < len(skipCols) && skipCols[i] {
			continue
		}
		physName := name
		if part != nil {
			if col, ok := part.columnByName(name); ok {
				physName = col.Definition.Name
			}
		}
		colLC, ok := lc.Columns[physName]
		if !ok {
			return fmt.Errorf("collections: column physical asset column %q missing from layout contract", physName)
		}
		if colLC.HasOffsetsValues {
			offsetsSec, okOff := findColumnPartImageColumnSection(image, typedcolumn.ColumnPartImageSectionColumnOffsets, physName)
			if !okOff {
				return fmt.Errorf("collections: column physical asset column %q missing manifest offsets section", physName)
			}
			if offsetsSec.Offset != colLC.Offsets.Offset || offsetsSec.Length != colLC.Offsets.Length {
				return fmt.Errorf("collections: column physical asset column %q offsets section bounds=(%d,%d) do not match layout contract=(%d,%d)",
					physName, offsetsSec.Offset, offsetsSec.Length, colLC.Offsets.Offset, colLC.Offsets.Length)
			}
			valuesSec, okVal := findColumnPartImageColumnSection(image, typedcolumn.ColumnPartImageSectionColumnValues, physName)
			if !okVal {
				return fmt.Errorf("collections: column physical asset column %q missing manifest values section", physName)
			}
			if valuesSec.Offset != colLC.Values.Offset || valuesSec.Length != colLC.Values.Length {
				return fmt.Errorf("collections: column physical asset column %q values section bounds=(%d,%d) do not match layout contract=(%d,%d)",
					physName, valuesSec.Offset, valuesSec.Length, colLC.Values.Offset, colLC.Values.Length)
			}
			wholePending = append(wholePending,
				columnPartPendingSectionVerify{prefix: "column ", name: physName, suffix: " offsets", sec: colLC.Offsets},
				columnPartPendingSectionVerify{prefix: "column ", name: physName, suffix: " values", sec: colLC.Values},
			)
			continue
		}
		colSec, okSec := findColumnPartImageColumnSection(image, typedcolumn.ColumnPartImageSectionColumnData, physName)
		if !okSec {
			return fmt.Errorf("collections: column physical asset column %q missing manifest data section", physName)
		}
		if colSec.Offset != colLC.Section.Offset || colSec.Length != colLC.Section.Length {
			return fmt.Errorf("collections: column physical asset column %q section bounds=(%d,%d) do not match layout contract=(%d,%d)",
				physName, colSec.Offset, colSec.Length, colLC.Section.Offset, colLC.Section.Length)
		}
		// Already verified as a whole section: O(1) skip.
		if columnAssetVerifiedSectionCacheContains(rc.rootDir, ref, pview.fileIdentity, colLC.Section.Offset, colLC.Section.Length, colLC.Section.Checksum) {
			continue
		}
		useSelective := colLC.HasBlockCRC32() &&
			colSec.Compression == typedcolumn.CompressionNone &&
			colLC.BlockCount == len(keepBlock) &&
			colLC.Section.Length > 0
		if useSelective {
			blocks, okBlocks := lc.ColumnBlocks(physName)
			if !okBlocks || len(blocks) != len(keepBlock) {
				useSelective = false
			} else {
				var selectedBytes int64
				for bi, keep := range keepBlock {
					if keep {
						selectedBytes += int64(blocks[bi].Length)
					}
				}
				if selectedBytes*100 < int64(colLC.Section.Length)*columnPartSelectiveBlockCRCMaxPct {
					for bi, keep := range keepBlock {
						if !keep {
							continue
						}
						br := blocks[bi]
						bOff, bLen, err := validateColumnPartBlockRange(physName, colLC, part, bi, br)
						if err != nil {
							return err
						}
						blockPending = append(blockPending, columnPartPendingBlockVerify{
							physName: physName,
							blockIdx: bi,
							offset:   bOff,
							length:   bLen,
							crc32:    br.PayloadCRC32,
						})
					}
					continue
				}
			}
		}
		wholePending = append(wholePending, columnPartPendingSectionVerify{prefix: "column ", name: physName, sec: colLC.Section})
	}

	if err := verifyColumnPartBlockChecksumsBatch(ref, pview, blockPending); err != nil {
		return err
	}
	return verifyColumnPartSectionChecksumsBatch(rc, ref, pview, wholePending)
}

// columnPartBlockVerifyState tracks per-column, per-block CRC32 verification
// across streaming granules in a single part scan (zero-copy PreFilterGranule).
// It verifies only surviving blocks via Layout Contract v4 PayloadCRC32 without
// polluting columnAssetVerifiedSectionCache with partial-column verifications,
// and upgrades a column to whole-section verification once cumulative verified
// block bytes reach >= 70% of the section.
type columnPartBlockVerifyState struct {
	rc            *columnPhysicalAssetReadCache
	ref           ColumnAssetRef
	pview         columnPhysicalAssetProjectedView
	image         typedcolumn.ColumnPartImage
	part          *typedColumnAdapterPart
	lc            *columnPartLayoutChecksums
	colNames      []string
	physNames     []string
	skipCols      []bool
	numBlocks     int
	wholeVerified []bool
	blockVerified []bool // flattened [colIdx*numBlocks + blockIdx]
	verifiedBytes []int64
}

const (
	maxPooledColumnPartVerifyCols   = 256
	maxPooledColumnPartVerifyBlocks = 65536
)

func newColumnPartBlockVerifyState(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	image typedcolumn.ColumnPartImage,
	part *typedColumnAdapterPart,
	lc *columnPartLayoutChecksums,
	colNames []string,
	skipCols []bool,
	numBlocks int,
) *columnPartBlockVerifyState {
	var st columnPartBlockVerifyState
	return st.init(rc, ref, pview, image, part, lc, colNames, skipCols, numBlocks)
}

func (s *columnPartBlockVerifyState) init(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	image typedcolumn.ColumnPartImage,
	part *typedColumnAdapterPart,
	lc *columnPartLayoutChecksums,
	colNames []string,
	skipCols []bool,
	numBlocks int,
) *columnPartBlockVerifyState {
	if s == nil || !pview.sectionScoped || lc == nil || len(colNames) == 0 {
		return nil
	}
	n := len(colNames)
	s.rc = rc
	s.ref = ref
	s.pview = pview
	s.image = image
	s.part = part
	s.lc = lc
	s.colNames = colNames
	s.skipCols = skipCols
	s.numBlocks = numBlocks

	if cap(s.physNames) < n {
		s.physNames = make([]string, n)
	} else {
		s.physNames = s.physNames[:n]
	}
	if cap(s.wholeVerified) < n {
		s.wholeVerified = make([]bool, n)
	} else {
		s.wholeVerified = s.wholeVerified[:n]
		clear(s.wholeVerified)
	}
	if cap(s.verifiedBytes) < n {
		s.verifiedBytes = make([]int64, n)
	} else {
		s.verifiedBytes = s.verifiedBytes[:n]
		clear(s.verifiedBytes)
	}
	if numBlocks > 0 {
		total := n * numBlocks
		if cap(s.blockVerified) < total {
			s.blockVerified = make([]bool, total)
		} else {
			s.blockVerified = s.blockVerified[:total]
			clear(s.blockVerified)
		}
	} else {
		s.blockVerified = s.blockVerified[:0]
	}
	for i, name := range colNames {
		if i < len(skipCols) && skipCols[i] {
			s.physNames[i] = ""
			s.wholeVerified[i] = true
			continue
		}
		physName := name
		if part != nil {
			if col, ok := part.columnByName(name); ok {
				physName = col.Definition.Name
			}
		}
		s.physNames[i] = physName
		if colLC, ok := lc.Columns[physName]; ok && !colLC.HasOffsetsValues {
			if columnAssetVerifiedSectionCacheContains(rc.rootDir, ref, pview.fileIdentity, colLC.Section.Offset, colLC.Section.Length, colLC.Section.Checksum) {
				s.wholeVerified[i] = true
			}
		}
	}
	return s
}

func (s *columnPartBlockVerifyState) resetForPool() {
	if s == nil {
		return
	}
	physNames := s.physNames
	clear(physNames)
	if cap(physNames) > maxPooledColumnPartVerifyCols {
		physNames = nil
	} else {
		physNames = physNames[:0]
	}
	wholeVerified := s.wholeVerified
	if cap(wholeVerified) > maxPooledColumnPartVerifyCols {
		wholeVerified = nil
	} else {
		wholeVerified = wholeVerified[:0]
	}
	verifiedBytes := s.verifiedBytes
	if cap(verifiedBytes) > maxPooledColumnPartVerifyCols {
		verifiedBytes = nil
	} else {
		verifiedBytes = verifiedBytes[:0]
	}
	blockVerified := s.blockVerified
	if cap(blockVerified) > maxPooledColumnPartVerifyBlocks {
		blockVerified = nil
	} else {
		blockVerified = blockVerified[:0]
	}
	*s = columnPartBlockVerifyState{
		physNames:     physNames,
		wholeVerified: wholeVerified,
		verifiedBytes: verifiedBytes,
		blockVerified: blockVerified,
	}
}

func (s *columnPartBlockVerifyState) verifyDictModes(
	modes map[string]typedColumnAdapterDictionaryMode,
	prefetch *projectedPayloadAdaptivePrefetcher,
) error {
	if len(modes) == 0 || s == nil {
		return nil
	}
	if prefetch != nil {
		prefetch.adviseDictsAndInitialBlocks(modes)
	}
	if vErr := verifyColumnPartDictionaryModesIfCompact(s.rc, s.ref, s.pview, s.image, s.part, s.lc, modes); vErr != nil {
		return fmt.Errorf("collections: columnar scan payload dictionaries verify generation=%d part_id=%d: %w", s.ref.Generation, s.ref.PartID, vErr)
	}
	return nil
}

func (s *columnPartBlockVerifyState) needsVerifyColBlock(colIdx, blockIdx int) bool {
	if s == nil || colIdx < 0 || colIdx >= len(s.colNames) {
		return false
	}
	if s.wholeVerified[colIdx] {
		return false
	}
	if s.numBlocks > 0 && blockIdx >= 0 && blockIdx < s.numBlocks {
		return !s.blockVerified[colIdx*s.numBlocks+blockIdx]
	}
	return true
}

func (s *columnPartBlockVerifyState) needsVerifyRemainingBlock(blockIdx int, exclude []bool) bool {
	if s == nil {
		return false
	}
	for i := range s.colNames {
		if i < len(exclude) && exclude[i] {
			continue
		}
		if s.needsVerifyColBlock(i, blockIdx) {
			return true
		}
	}
	return false
}

func (s *columnPartBlockVerifyState) enqueueColBlock(
	colIdx int,
	blockIdx int,
	wholePending *[]columnPartPendingSectionVerify,
	wholeColIdxs *[]int,
	blockPending *[]columnPartPendingBlockVerify,
	blockColIdxs *[]int,
) error {
	if !s.needsVerifyColBlock(colIdx, blockIdx) {
		return nil
	}
	physName := s.physNames[colIdx]
	colLC, ok := s.lc.Columns[physName]
	if !ok {
		return fmt.Errorf("collections: column physical asset column %q missing from layout contract", physName)
	}
	if colLC.HasOffsetsValues {
		offsetsSec, okOff := findColumnPartImageColumnSection(s.image, typedcolumn.ColumnPartImageSectionColumnOffsets, physName)
		if !okOff {
			return fmt.Errorf("collections: column physical asset column %q missing manifest offsets section", physName)
		}
		if offsetsSec.Offset != colLC.Offsets.Offset || offsetsSec.Length != colLC.Offsets.Length {
			return fmt.Errorf("collections: column physical asset column %q offsets section bounds=(%d,%d) do not match layout contract=(%d,%d)",
				physName, offsetsSec.Offset, offsetsSec.Length, colLC.Offsets.Offset, colLC.Offsets.Length)
		}
		valuesSec, okVal := findColumnPartImageColumnSection(s.image, typedcolumn.ColumnPartImageSectionColumnValues, physName)
		if !okVal {
			return fmt.Errorf("collections: column physical asset column %q missing manifest values section", physName)
		}
		if valuesSec.Offset != colLC.Values.Offset || valuesSec.Length != colLC.Values.Length {
			return fmt.Errorf("collections: column physical asset column %q values section bounds=(%d,%d) do not match layout contract=(%d,%d)",
				physName, valuesSec.Offset, valuesSec.Length, colLC.Values.Offset, colLC.Values.Length)
		}
		*wholePending = append(*wholePending,
			columnPartPendingSectionVerify{prefix: "column ", name: physName, suffix: " offsets", sec: colLC.Offsets},
			columnPartPendingSectionVerify{prefix: "column ", name: physName, suffix: " values", sec: colLC.Values},
		)
		*wholeColIdxs = append(*wholeColIdxs, colIdx)
		return nil
	}
	colSec, okSec := findColumnPartImageColumnSection(s.image, typedcolumn.ColumnPartImageSectionColumnData, physName)
	if !okSec {
		return fmt.Errorf("collections: column physical asset column %q missing manifest data section", physName)
	}
	if colSec.Offset != colLC.Section.Offset || colSec.Length != colLC.Section.Length {
		return fmt.Errorf("collections: column physical asset column %q section bounds=(%d,%d) do not match layout contract=(%d,%d)",
			physName, colSec.Offset, colSec.Length, colLC.Section.Offset, colLC.Section.Length)
	}
	if columnAssetVerifiedSectionCacheContains(s.rc.rootDir, s.ref, s.pview.fileIdentity, colLC.Section.Offset, colLC.Section.Length, colLC.Section.Checksum) {
		s.wholeVerified[colIdx] = true
		return nil
	}
	if colLC.HasBlockCRC32() &&
		colSec.Compression == typedcolumn.CompressionNone &&
		colLC.BlockCount > 1 &&
		blockIdx >= 0 && blockIdx < colLC.BlockCount &&
		s.numBlocks == colLC.BlockCount &&
		colLC.Section.Length > 0 {
		if br, okBR := s.lc.ColumnBlockRange(physName, blockIdx); okBR {
			nextBytes := s.verifiedBytes[colIdx] + int64(br.Length)
			if nextBytes*100 < int64(colLC.Section.Length)*columnPartSelectiveBlockCRCMaxPct {
				bOff, bLen, err := validateColumnPartBlockRange(physName, colLC, s.part, blockIdx, br)
				if err != nil {
					return err
				}
				*blockPending = append(*blockPending, columnPartPendingBlockVerify{
					physName: physName,
					blockIdx: blockIdx,
					offset:   bOff,
					length:   bLen,
					crc32:    br.PayloadCRC32,
				})
				*blockColIdxs = append(*blockColIdxs, colIdx)
				return nil
			}
		}
	}
	*wholePending = append(*wholePending, columnPartPendingSectionVerify{prefix: "column ", name: physName, sec: colLC.Section})
	*wholeColIdxs = append(*wholeColIdxs, colIdx)
	return nil
}

func (s *columnPartBlockVerifyState) verifyColBlock(colIdx, blockIdx int) error {
	if !s.needsVerifyColBlock(colIdx, blockIdx) {
		return nil
	}
	var wholePending [2]columnPartPendingSectionVerify
	wp := wholePending[:0]
	var wholeIdxs [1]int
	wi := wholeIdxs[:0]
	var blockPending [1]columnPartPendingBlockVerify
	bp := blockPending[:0]
	var blockIdxs [1]int
	bi := blockIdxs[:0]
	if err := s.enqueueColBlock(colIdx, blockIdx, &wp, &wi, &bp, &bi); err != nil {
		return err
	}
	if err := verifyColumnPartBlockChecksumsBatch(s.ref, s.pview, bp); err != nil {
		return err
	}
	for k, ci := range bi {
		s.blockVerified[ci*s.numBlocks+blockIdx] = true
		s.verifiedBytes[ci] += int64(bp[k].length)
	}
	if err := verifyColumnPartSectionChecksumsBatch(s.rc, s.ref, s.pview, wp); err != nil {
		return err
	}
	for _, ci := range wi {
		s.wholeVerified[ci] = true
	}
	return nil
}

func (s *columnPartBlockVerifyState) verifyRemainingBlock(blockIdx int, exclude []bool) error {
	if s == nil {
		return nil
	}
	var wholePendingStack [16]columnPartPendingSectionVerify
	wp := wholePendingStack[:0]
	var wholeIdxsStack [16]int
	wi := wholeIdxsStack[:0]
	var blockPendingStack [16]columnPartPendingBlockVerify
	bp := blockPendingStack[:0]
	var blockIdxsStack [16]int
	bi := blockIdxsStack[:0]
	for i := range s.colNames {
		if i < len(exclude) && exclude[i] {
			continue
		}
		if err := s.enqueueColBlock(i, blockIdx, &wp, &wi, &bp, &bi); err != nil {
			return err
		}
	}
	if err := verifyColumnPartBlockChecksumsBatch(s.ref, s.pview, bp); err != nil {
		return err
	}
	for k, ci := range bi {
		s.blockVerified[ci*s.numBlocks+blockIdx] = true
		s.verifiedBytes[ci] += int64(bp[k].length)
	}
	if err := verifyColumnPartSectionChecksumsBatch(s.rc, s.ref, s.pview, wp); err != nil {
		return err
	}
	for _, ci := range wi {
		s.wholeVerified[ci] = true
	}
	return nil
}

// verifyAndParseColumnPartDictLengthsIndex validates and CRC32C-verifies ONLY
// the DLEN v1 index prefix (never touching DLEN payloads or part_dictionaries)
// and caches the parsed *typedcolumn.DictLengthsIndex on lc. Returns ok=false
// for legacy parts without a DLEN v1 section or without a v4 layout contract.
func verifyAndParseColumnPartDictLengthsIndex(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	image typedcolumn.ColumnPartImage,
	raw []byte,
	lc *columnPartLayoutChecksums,
) (typedcolumn.ColumnPartImageSection, *typedcolumn.DictLengthsIndex, bool, error) {
	dlenSec, hasDLEN, err := image.DictLengthsSection()
	if err != nil {
		return typedcolumn.ColumnPartImageSection{}, nil, false, err
	}
	if !hasDLEN {
		return typedcolumn.ColumnPartImageSection{}, nil, false, nil
	}
	if pview.sectionScoped && lc != nil {
		if !lc.HasDictLengths {
			return typedcolumn.ColumnPartImageSection{}, nil, false, nil
		}
		if dlenSec.Offset != lc.DictLengths.Offset || dlenSec.Length != lc.DictLengths.Length {
			return typedcolumn.ColumnPartImageSection{}, nil, false, fmt.Errorf("collections: column physical asset dict_lengths section bounds=(%d,%d) do not match layout contract=(%d,%d)",
				dlenSec.Offset, dlenSec.Length, lc.DictLengths.Offset, lc.DictLengths.Length)
		}
		idxSec := lc.DictLengthsIndex
		if idxSec.Offset != dlenSec.Offset || idxSec.Length <= 0 || idxSec.Length > dlenSec.Length {
			return typedcolumn.ColumnPartImageSection{}, nil, false, fmt.Errorf("collections: column physical asset dict_lengths_index bounds=(%d,%d) invalid for section=(%d,%d)",
				idxSec.Offset, idxSec.Length, dlenSec.Offset, dlenSec.Length)
		}
		if err := verifyColumnPartSectionChecksum(rc, ref, pview, "dict_lengths_index", idxSec); err != nil {
			return typedcolumn.ColumnPartImageSection{}, nil, false, err
		}
		if cachedIdx := lc.verifiedDictLengthsIdx.Load(); cachedIdx != nil && int(cachedIdx.TableBytes) == idxSec.Length {
			return dlenSec, cachedIdx, true, nil
		}
		idxBytes := pview.raw[idxSec.Offset : idxSec.Offset+idxSec.Length]
		idx, err := typedcolumn.ParseDictLengthsIndex(idxBytes)
		if err != nil {
			return typedcolumn.ColumnPartImageSection{}, nil, false, err
		}
		if int(idx.TableBytes) != idxSec.Length {
			return typedcolumn.ColumnPartImageSection{}, nil, false, fmt.Errorf("collections: column physical asset dict_lengths_index table_bytes=%d mismatch layout contract length=%d",
				idx.TableBytes, idxSec.Length)
		}
		lc.verifiedDictLengthsIdx.Store(idx)
		return dlenSec, idx, true, nil
	}
	if dlenSec.Offset < 0 || dlenSec.Length <= 0 || dlenSec.Offset > len(raw) || dlenSec.Length > len(raw)-dlenSec.Offset {
		return typedcolumn.ColumnPartImageSection{}, nil, false, fmt.Errorf("collections: column physical asset dict_lengths section [%d:%d] outside raw len=%d",
			dlenSec.Offset, dlenSec.Offset+dlenSec.Length, len(raw))
	}
	idx, err := typedcolumn.ParseDictLengthsIndexFull(raw[dlenSec.Offset : dlenSec.Offset+dlenSec.Length])
	if err != nil {
		return typedcolumn.ColumnPartImageSection{}, nil, false, err
	}
	return dlenSec, idx, true, nil
}

// loadColumnPartDictLengthsColumn loads and caches a single column's decoded
// DLEN v1 lengths using columnBlockCacheKindDictLengths, reading and CRC32C-
// verifying only that column's payload slice on cache miss.
func loadColumnPartDictLengthsColumn(
	dlenSec typedcolumn.ColumnPartImageSection,
	idx *typedcolumn.DictLengthsIndex,
	raw []byte,
	mapped []byte,
	partOffset int64,
	colName string,
	cache *columnBlockCache,
	partKey columnBlockPartKey,
	cacheable bool,
) (*columnBlockCachedDictLengths, bool, error) {
	if idx == nil {
		return nil, false, nil
	}
	meta, ok := idx.Column(colName)
	if !ok {
		return nil, false, nil
	}
	if cacheable && cache != nil && cache.enabled() {
		if cached, hit := cache.getDictLengths(partKey, colName); hit {
			return cached, true, nil
		}
	}
	start := uint64(dlenSec.Offset) + meta.SectionPayloadOffset(idx.TableBytes)
	end := start + uint64(meta.PayloadLen)
	secEnd := uint64(dlenSec.Offset) + uint64(dlenSec.Length)
	if end < start || end > secEnd || end > uint64(len(raw)) {
		return nil, false, fmt.Errorf("collections: column physical asset dict_lengths column %q payload [%d:%d] outside section [%d:%d]",
			colName, start, end, dlenSec.Offset, secEnd)
	}
	var payload []byte
	if meta.PayloadLen > 0 {
		if len(mapped) > 0 && partOffset >= 0 && int64(start) <= math.MaxInt64-partOffset {
			madviseColumnAssetWillNeedMinWithHook(mapped, partOffset+int64(start), int64(meta.PayloadLen), columnAssetMadvisePrefetchMinBytes)
		}
		payload = raw[start:end]
		columnAssetSectionChecksumBytes.Add(int64(len(payload)))
	}
	decoded, err := typedcolumn.DecodeDictLengthsColumnPayload(meta, payload)
	if err != nil {
		return nil, false, err
	}
	entry := newColumnBlockCachedDictLengths(
		decoded.EntryCount,
		decoded.EmptyCode,
		decoded.AllASCII,
		decoded.ValidUTF8,
		decoded.MinRuneLen,
		decoded.MaxRuneLen,
		decoded.MinByteLen,
		decoded.MaxByteLen,
		decoded.RuneLens,
		decoded.ByteLens,
	)
	if cacheable && cache != nil && cache.enabled() {
		cache.putDictLengths(partKey, colName, entry)
	}
	return entry, true, nil
}

func verifyColumnPartProjectedColumnSections(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	image typedcolumn.ColumnPartImage,
	part *typedColumnAdapterPart,
	lc *columnPartLayoutChecksums,
	colNames []string,
	skipCols []bool,
) error {
	if !pview.sectionScoped || lc == nil || len(colNames) == 0 {
		return nil
	}
	var pendingStack [16]columnPartPendingSectionVerify
	pending := pendingStack[:0]
	for i, name := range colNames {
		if i < len(skipCols) && skipCols[i] {
			continue
		}
		physName := name
		if part != nil {
			if col, ok := part.columnByName(name); ok {
				physName = col.Definition.Name
			}
		}
		colLC, ok := lc.Columns[physName]
		if !ok {
			return fmt.Errorf("collections: column physical asset column %q missing from layout contract", physName)
		}
		if colLC.HasOffsetsValues {
			offsetsSec, okOff := findColumnPartImageColumnSection(image, typedcolumn.ColumnPartImageSectionColumnOffsets, physName)
			if !okOff {
				return fmt.Errorf("collections: column physical asset column %q missing manifest offsets section", physName)
			}
			if offsetsSec.Offset != colLC.Offsets.Offset || offsetsSec.Length != colLC.Offsets.Length {
				return fmt.Errorf("collections: column physical asset column %q offsets section bounds=(%d,%d) do not match layout contract=(%d,%d)",
					physName, offsetsSec.Offset, offsetsSec.Length, colLC.Offsets.Offset, colLC.Offsets.Length)
			}
			valuesSec, okVal := findColumnPartImageColumnSection(image, typedcolumn.ColumnPartImageSectionColumnValues, physName)
			if !okVal {
				return fmt.Errorf("collections: column physical asset column %q missing manifest values section", physName)
			}
			if valuesSec.Offset != colLC.Values.Offset || valuesSec.Length != colLC.Values.Length {
				return fmt.Errorf("collections: column physical asset column %q values section bounds=(%d,%d) do not match layout contract=(%d,%d)",
					physName, valuesSec.Offset, valuesSec.Length, colLC.Values.Offset, colLC.Values.Length)
			}
			pending = append(pending,
				columnPartPendingSectionVerify{prefix: "column ", name: physName, suffix: " offsets", sec: colLC.Offsets},
				columnPartPendingSectionVerify{prefix: "column ", name: physName, suffix: " values", sec: colLC.Values},
			)
			continue
		}
		colSec, okSec := findColumnPartImageColumnSection(image, typedcolumn.ColumnPartImageSectionColumnData, physName)
		if !okSec {
			return fmt.Errorf("collections: column physical asset column %q missing manifest data section", physName)
		}
		if colSec.Offset != colLC.Section.Offset || colSec.Length != colLC.Section.Length {
			return fmt.Errorf("collections: column physical asset column %q section bounds=(%d,%d) do not match layout contract=(%d,%d)",
				physName, colSec.Offset, colSec.Length, colLC.Section.Offset, colLC.Section.Length)
		}
		pending = append(pending, columnPartPendingSectionVerify{prefix: "column ", name: physName, sec: colLC.Section})
	}
	return verifyColumnPartSectionChecksumsBatch(rc, ref, pview, pending)
}

func parseVerifiedV2DictIndexEntries(headerBytes []byte, dictSecLen int) (*columnPartV2DictIndexTable, error) {
	if len(headerBytes) < 12 {
		return nil, fmt.Errorf("collections: column physical asset truncated v2 dictionary index header len=%d", len(headerBytes))
	}
	magic := binary.LittleEndian.Uint32(headerBytes[0:4])
	if magic != columnMetaDictDenseMagic {
		return nil, fmt.Errorf("collections: column physical asset invalid v2 dictionary magic=0x%x", magic)
	}
	version := binary.LittleEndian.Uint16(headerBytes[4:6])
	if version != columnMetaDictIndexedVersion {
		return nil, fmt.Errorf("collections: column physical asset unsupported v2 dictionary version=%d", version)
	}
	if reserved := binary.LittleEndian.Uint16(headerBytes[6:8]); reserved != 0 {
		return nil, fmt.Errorf("collections: column physical asset v2 dictionary reserved=%d want 0", reserved)
	}
	count := binary.LittleEndian.Uint32(headerBytes[8:12])
	off := 12
	if uint64(count)*columnMetaDictIndexedMinEntryBytes > uint64(len(headerBytes)-off) {
		return nil, fmt.Errorf("collections: column physical asset v2 dictionary count=%d exceeds index header bytes=%d", count, len(headerBytes)-off)
	}
	type orderedEntry struct {
		name     string
		blockOff int
		compLen  int
	}
	ordered := make([]orderedEntry, 0, int(count))
	entries := make(map[string]columnPartV2DictIndexRange, int(count))
	for idx := uint32(0); idx < count; idx++ {
		if len(headerBytes)-off < 4 {
			return nil, fmt.Errorf("collections: column physical asset truncated v2 dictionary entry %d name len", idx)
		}
		nameLen := binary.LittleEndian.Uint32(headerBytes[off : off+4])
		off += 4
		if uint64(nameLen) > columnMetaMaxDictStringBytes || uint64(nameLen) > uint64(len(headerBytes)-off) {
			return nil, fmt.Errorf("collections: column physical asset invalid v2 dictionary entry %d name len=%d", idx, nameLen)
		}
		name := string(headerBytes[off : off+int(nameLen)])
		off += int(nameLen)
		if _, dup := entries[name]; dup {
			return nil, fmt.Errorf("collections: column physical asset duplicate v2 dictionary entry %q", name)
		}
		if len(headerBytes)-off < 32 {
			return nil, fmt.Errorf("collections: column physical asset truncated v2 dictionary entry %q", name)
		}
		blockOffU64 := binary.LittleEndian.Uint64(headerBytes[off+8 : off+16])
		compLenU64 := binary.LittleEndian.Uint64(headerBytes[off+16 : off+24])
		off += 32
		if blockOffU64 > uint64(math.MaxInt) || compLenU64 > uint64(math.MaxInt) {
			return nil, fmt.Errorf("collections: column physical asset v2 dictionary entry %q range exceeds host int", name)
		}
		blockOff := int(blockOffU64)
		compLen := int(compLenU64)
		ordered = append(ordered, orderedEntry{name: name, blockOff: blockOff, compLen: compLen})
		entries[name] = columnPartV2DictIndexRange{blockOff: blockOff, compLen: compLen}
	}
	if off != len(headerBytes) {
		return nil, fmt.Errorf("collections: column physical asset dictionaries index header len=%d does not match parsed table end=%d", len(headerBytes), off)
	}
	expectedOff := off
	for _, e := range ordered {
		if e.blockOff != expectedOff {
			return nil, fmt.Errorf("collections: column physical asset v2 dictionary entry %q offset=%d want %d", e.name, e.blockOff, expectedOff)
		}
		if e.compLen < 0 || e.compLen > dictSecLen-expectedOff {
			return nil, fmt.Errorf("collections: column physical asset v2 dictionary entry %q range=(%d,%d) exceeds section len=%d", e.name, e.blockOff, e.compLen, dictSecLen)
		}
		expectedOff += e.compLen
	}
	if expectedOff != dictSecLen {
		return nil, fmt.Errorf("collections: column physical asset v2 dictionary payload end=%d want section len=%d", expectedOff, dictSecLen)
	}
	return &columnPartV2DictIndexTable{
		dictSecLen: dictSecLen,
		entries:    entries,
	}, nil
}

func verifyColumnPartDictionaryIndexHeader(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	image typedcolumn.ColumnPartImage,
	lc *columnPartLayoutChecksums,
) (typedcolumn.ColumnPartImageSection, *columnPartV2DictIndexTable, error) {
	dictSec, ok := findColumnPartImageSection(image, typedcolumn.ColumnPartImageSectionDictionaries)
	if !ok {
		return typedcolumn.ColumnPartImageSection{}, nil, fmt.Errorf("collections: column physical asset missing dictionaries section for layout contract index header")
	}
	if dictSec.Encoding != typedcolumn.EncodingDictionaryDense || dictSec.Compression != typedcolumn.CompressionNone {
		return typedcolumn.ColumnPartImageSection{}, nil, fmt.Errorf("collections: column physical asset dictionaries index header requires uncompressed dense dictionaries section, got encoding=%s compression=%s",
			dictSec.Encoding, dictSec.Compression)
	}
	hdr := lc.DictionaryIndexHeader
	if hdr.Offset != dictSec.Offset || hdr.Length <= 0 || hdr.Length > dictSec.Length {
		return typedcolumn.ColumnPartImageSection{}, nil, fmt.Errorf("collections: column physical asset dictionaries index header bounds=(%d,%d) invalid for section=(%d,%d)",
			hdr.Offset, hdr.Length, dictSec.Offset, dictSec.Length)
	}
	if err := verifyColumnPartSectionChecksum(rc, ref, pview, "dictionaries_index", hdr); err != nil {
		return typedcolumn.ColumnPartImageSection{}, nil, err
	}
	if tbl := lc.verifiedDictIndex.Load(); tbl != nil && tbl.dictSecLen == dictSec.Length {
		return dictSec, tbl, nil
	}
	hdrBytes := pview.raw[hdr.Offset : hdr.Offset+hdr.Length]
	tbl, err := parseVerifiedV2DictIndexEntries(hdrBytes, dictSec.Length)
	if err != nil {
		return typedcolumn.ColumnPartImageSection{}, nil, err
	}
	lc.verifiedDictIndex.Store(tbl)
	return dictSec, tbl, nil
}

func resolveColumnPartV2DictEntrySection(
	dictSec typedcolumn.ColumnPartImageSection,
	idxTable *columnPartV2DictIndexTable,
	lc *columnPartLayoutChecksums,
	physName string,
) (typedcolumn.ColumnPartLayoutContractSection, bool, error) {
	idxRange, inIndex := idxTable.entries[physName]
	var (
		contractSec typedcolumn.ColumnPartLayoutContractSection
		hasContract bool
	)
	if colLC, ok := lc.Columns[physName]; ok && colLC.HasDictionary {
		contractSec = colLC.Dictionary
		hasContract = true
	} else if auxSec, ok := lc.AuxDictionaries[physName]; ok {
		contractSec = auxSec
		hasContract = true
	}
	if !inIndex {
		if hasContract {
			return typedcolumn.ColumnPartLayoutContractSection{}, false, fmt.Errorf("collections: column physical asset dictionary %q present in layout contract but absent from verified v2 index", physName)
		}
		return typedcolumn.ColumnPartLayoutContractSection{}, false, nil
	}
	if !hasContract {
		return typedcolumn.ColumnPartLayoutContractSection{}, false, fmt.Errorf("collections: column physical asset dictionary %q present in verified v2 index but missing from layout contract", physName)
	}
	wantOff := dictSec.Offset + idxRange.blockOff
	wantLen := idxRange.compLen
	if contractSec.Offset != wantOff || contractSec.Length != wantLen {
		return typedcolumn.ColumnPartLayoutContractSection{}, false, fmt.Errorf("collections: column physical asset dictionary %q layout contract bounds=(%d,%d) do not match verified v2 index=(%d,%d)",
			physName, contractSec.Offset, contractSec.Length, wantOff, wantLen)
	}
	return contractSec, true, nil
}

func verifyColumnPartV2DictEntry(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	dictSec typedcolumn.ColumnPartImageSection,
	idxTable *columnPartV2DictIndexTable,
	lc *columnPartLayoutChecksums,
	physName string,
) error {
	contractSec, present, err := resolveColumnPartV2DictEntrySection(dictSec, idxTable, lc, physName)
	if err != nil || !present {
		return err
	}
	return verifyColumnPartNamedSectionChecksum(rc, ref, pview, "dictionary ", physName, "", contractSec)
}

func verifyColumnPartDictionarySectionForContract(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	image typedcolumn.ColumnPartImage,
	lc *columnPartLayoutChecksums,
	physName string,
	dictContract typedcolumn.ColumnPartLayoutContractSection,
) error {
	if lc != nil && lc.HasDictIndexHeader {
		dictSec, idxTable, err := verifyColumnPartDictionaryIndexHeader(rc, ref, pview, image, lc)
		if err != nil {
			return err
		}
		idxRange, inIndex := idxTable.entries[physName]
		if !inIndex {
			return fmt.Errorf("collections: column physical asset dictionary %q absent from verified v2 index", physName)
		}
		wantOff := dictSec.Offset + idxRange.blockOff
		wantLen := idxRange.compLen
		if dictContract.Offset != wantOff || dictContract.Length != wantLen {
			return fmt.Errorf("collections: column physical asset dictionary %q layout contract bounds=(%d,%d) do not match verified v2 index=(%d,%d)",
				physName, dictContract.Offset, dictContract.Length, wantOff, wantLen)
		}
		return verifyColumnPartNamedSectionChecksum(rc, ref, pview, "dictionary ", physName, "", dictContract)
	}
	dictSec, ok := findColumnPartImageSection(image, typedcolumn.ColumnPartImageSectionDictionaries)
	if !ok {
		return nil
	}
	if dictContract.Offset != dictSec.Offset || dictContract.Length != dictSec.Length {
		return fmt.Errorf("collections: column physical asset dictionaries section bounds=(%d,%d) do not match layout contract=(%d,%d)",
			dictSec.Offset, dictSec.Length, dictContract.Offset, dictContract.Length)
	}
	return verifyColumnPartSectionChecksum(rc, ref, pview, "dictionaries", dictContract)
}

func verifyColumnPartDictionarySectionIfCompact(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	image typedcolumn.ColumnPartImage,
	part *typedColumnAdapterPart,
	lc *columnPartLayoutChecksums,
	dictColNames []string,
) error {
	if !pview.sectionScoped || lc == nil || len(dictColNames) == 0 {
		return nil
	}
	if lc.HasDictIndexHeader {
		dictSec, idxTable, err := verifyColumnPartDictionaryIndexHeader(rc, ref, pview, image, lc)
		if err != nil {
			return err
		}
		var pendingStack [16]columnPartPendingSectionVerify
		pending := pendingStack[:0]
		for _, name := range dictColNames {
			physName := name
			if part != nil {
				if col, ok := part.columnByName(name); ok {
					physName = col.Definition.Name
				}
			}
			sec, present, err := resolveColumnPartV2DictEntrySection(dictSec, idxTable, lc, physName)
			if err != nil {
				return err
			}
			if present {
				pending = append(pending, columnPartPendingSectionVerify{prefix: "dictionary ", name: physName, sec: sec})
			}
		}
		return verifyColumnPartSectionChecksumsBatch(rc, ref, pview, pending)
	}
	for _, name := range dictColNames {
		physName := name
		if part != nil {
			if col, ok := part.columnByName(name); ok {
				physName = col.Definition.Name
			}
		}
		if colLC, ok := lc.Columns[physName]; ok && colLC.HasDictionary {
			return verifyColumnPartDictionarySectionForContract(rc, ref, pview, image, lc, physName, colLC.Dictionary)
		}
	}
	return nil
}

func verifyColumnPartDictionaryModesIfCompact(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	image typedcolumn.ColumnPartImage,
	part *typedColumnAdapterPart,
	lc *columnPartLayoutChecksums,
	dictModes map[string]typedColumnAdapterDictionaryMode,
) error {
	if !pview.sectionScoped || lc == nil || len(dictModes) == 0 {
		return nil
	}
	if lc.HasDictIndexHeader {
		dictSec, idxTable, err := verifyColumnPartDictionaryIndexHeader(rc, ref, pview, image, lc)
		if err != nil {
			return err
		}
		var pendingStack [16]columnPartPendingSectionVerify
		pending := pendingStack[:0]
		// Projected dictionary decode automatically reads __treedb_adapter_metadata
		// alongside requested column dictionaries; bind and verify it once (cached per part).
		if metaSec, present, err := resolveColumnPartV2DictEntrySection(dictSec, idxTable, lc, typedColumnAdapterMetadataDictionary); err != nil {
			return err
		} else if present {
			pending = append(pending, columnPartPendingSectionVerify{prefix: "dictionary ", name: typedColumnAdapterMetadataDictionary, sec: metaSec})
		}
		var namesStack [16]string
		names := namesStack[:0]
		for name := range dictModes {
			names = append(names, name)
		}
		if len(names) > 1 {
			slices.Sort(names)
		}
		for _, name := range names {
			physName := name
			if part != nil {
				if col, ok := part.columnByName(name); ok {
					physName = col.Definition.Name
				}
			}
			if physName == typedColumnAdapterMetadataDictionary {
				continue
			}
			sec, present, err := resolveColumnPartV2DictEntrySection(dictSec, idxTable, lc, physName)
			if err != nil {
				return err
			}
			if present {
				pending = append(pending, columnPartPendingSectionVerify{prefix: "dictionary ", name: physName, sec: sec})
			}
		}
		return verifyColumnPartSectionChecksumsBatch(rc, ref, pview, pending)
	}
	for name := range dictModes {
		physName := name
		if part != nil {
			if col, ok := part.columnByName(name); ok {
				physName = col.Definition.Name
			}
		}
		if colLC, ok := lc.Columns[physName]; ok && colLC.HasDictionary {
			return verifyColumnPartDictionarySectionForContract(rc, ref, pview, image, lc, physName, colLC.Dictionary)
		}
	}
	return nil
}

// collectColumnPartStage2PrefetchRanges extracts the unverified metadata and
// projected column byte ranges for Stage-2 lookahead MADV_WILLNEED while
// keeping internal/typedcolumn imports inside the approved column_zone_meta seam.
func collectColumnPartStage2PrefetchRanges(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	projectedCols []string,
	includeDict bool,
	perPartCapBytes int64,
	cleanRootDir string,
	allowHeaderCache bool,
	dst []columnAssetByteRange,
) []columnAssetByteRange {
	return collectColumnPartStage2PrefetchRangesWithCachedHeader(
		rc,
		ref,
		pview,
		projectedCols,
		includeDict,
		perPartCapBytes,
		cleanRootDir,
		allowHeaderCache,
		nil,
		false,
		nil,
		dst,
	)
}

func collectColumnPartStage2PrefetchRangesWithCachedHeader(
	rc *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	pview columnPhysicalAssetProjectedView,
	projectedCols []string,
	includeDict bool,
	perPartCapBytes int64,
	cleanRootDir string,
	allowHeaderCache bool,
	cachedSnap *columnPartHeaderCacheSnapshot,
	cachedHeaderOnly bool,
	lightDictCols map[string]struct{},
	dst []columnAssetByteRange,
) []columnAssetByteRange {
	var (
		img    typedcolumn.ColumnPartImage
		hasImg bool
		lc     *columnPartLayoutChecksums
	)
	metaVerified := columnAssetVerifiedSectionCacheContains(rc.rootDir, ref, pview.fileIdentity, columnAssetVerifiedPartMetaSentinelOffset, 0, 0)
	if cachedSnap != nil {
		img = cachedSnap.imageHeader
		img.Bytes = pview.raw
		hasImg = true
	}
	if allowHeaderCache && cleanRootDir != "" {
		if hk, ok := columnPartHeaderCacheKeyForCleanRoot(cleanRootDir, ref); ok {
			if !hasImg {
				if snap, hit := globalColumnPartHeaderCache.get(hk); hit {
					img = snap.imageHeader
					img.Bytes = pview.raw
					hasImg = true
				}
			}
			if metaVerified {
				if cachedLC, hitLC := globalColumnPartHeaderCache.getLayoutChecksums(hk); hitLC {
					lc = cachedLC
				}
			}
		}
	}
	if !hasImg {
		if cachedHeaderOnly {
			return dst[:0]
		}
		parsed, parseErr := typedcolumn.ParseColumnPartImage(pview.raw)
		if parseErr != nil {
			// Best-effort advisory only; real worker will fail closed on corrupt header.
			return dst[:0]
		}
		img = parsed
	}

	sectionAlreadyVerified := func(sec typedcolumn.ColumnPartImageSection, contractSec typedcolumn.ColumnPartLayoutContractSection) bool {
		if lc == nil || contractSec.Length <= 0 {
			return false
		}
		if sec.Offset != contractSec.Offset || sec.Length != contractSec.Length {
			return false
		}
		return columnAssetVerifiedSectionCacheContains(rc.rootDir, ref, pview.fileIdentity, contractSec.Offset, contractSec.Length, contractSec.Checksum)
	}

	ranges := dst[:0]
	addSec := func(sec typedcolumn.ColumnPartImageSection) {
		if sec.Offset < 0 || sec.Length <= 0 || sec.Offset > len(pview.raw) || sec.Length > len(pview.raw)-sec.Offset {
			return
		}
		ranges = append(ranges, columnAssetByteRange{
			off:    ref.Offset + int64(sec.Offset),
			length: int64(sec.Length),
		})
	}

	if !metaVerified {
		if sec, ok := findColumnPartImageSection(img, typedcolumn.ColumnPartImageSectionLayoutContract); ok {
			addSec(sec)
		}
		if sec, ok := findColumnPartImageSection(img, typedcolumn.ColumnPartImageSectionDescriptor); ok {
			addSec(sec)
		}
	}
	if includeDict {
		if lc != nil && lc.HasDictIndexHeader {
			// For v3+ indexed dictionaries, advise only the index header,
			// adapter metadata entry, and requested projected columns' blocks
			// rather than pulling in the whole multi-column section.
			addContractSec := func(cs typedcolumn.ColumnPartLayoutContractSection) {
				if cs.Offset < 0 || cs.Length <= 0 || cs.Offset > len(pview.raw) || cs.Length > len(pview.raw)-cs.Offset {
					return
				}
				if columnAssetVerifiedSectionCacheContains(rc.rootDir, ref, pview.fileIdentity, cs.Offset, cs.Length, cs.Checksum) {
					return
				}
				ranges = append(ranges, columnAssetByteRange{
					off:    ref.Offset + int64(cs.Offset),
					length: int64(cs.Length),
				})
			}
			addContractSec(lc.DictionaryIndexHeader)
			if metaSec, ok := lc.AuxDictionaries[typedColumnAdapterMetadataDictionary]; ok {
				addContractSec(metaSec)
			}
			for _, colName := range projectedCols {
				if lc.HasDictLengths && lightDictCols != nil {
					if _, isLight := lightDictCols[colName]; isLight {
						continue
					}
				}
				if colLC, ok := lc.Columns[colName]; ok && colLC.HasDictionary {
					addContractSec(colLC.Dictionary)
				}
			}
		} else if sec, ok := findColumnPartImageSection(img, typedcolumn.ColumnPartImageSectionDictionaries); ok && int64(sec.Length) <= perPartCapBytes/2 {
			// Legacy v2 monolithic dictionary section (only when layout
			// contract confirms non-indexed format, or a small <= 64 KiB
			// section when lc is unavailable).
			if lc != nil || int64(sec.Length) <= 64<<10 {
				wholeDictVerified := false
				if lc != nil {
					for _, colLC := range lc.Columns {
						if colLC.HasDictionary && sectionAlreadyVerified(sec, colLC.Dictionary) {
							wholeDictVerified = true
							break
						}
					}
				}
				if !wholeDictVerified {
					addSec(sec)
				}
			}
		}
	}
	for _, colName := range projectedCols {
		var (
			colLC   typedcolumn.ColumnPartLayoutContractFastColumn
			okColLC bool
		)
		if lc != nil {
			colLC, okColLC = lc.Columns[colName]
		}
		if sec, ok := findColumnPartImageColumnSection(img, typedcolumn.ColumnPartImageSectionColumnData, colName); ok {
			// Block-verified columns never populate the whole-section cache key,
			// so only a true whole-section verification hit omits the range.
			if !(okColLC && !colLC.HasOffsetsValues && sectionAlreadyVerified(sec, colLC.Section)) {
				addSec(sec)
			}
			continue
		}
		if sec, ok := findColumnPartImageColumnSection(img, typedcolumn.ColumnPartImageSectionColumnOffsets, colName); ok {
			if !(okColLC && colLC.HasOffsetsValues && sectionAlreadyVerified(sec, colLC.Offsets)) {
				addSec(sec)
			}
		}
		if sec, ok := findColumnPartImageColumnSection(img, typedcolumn.ColumnPartImageSectionColumnValues, colName); ok {
			if !(okColLC && colLC.HasOffsetsValues && sectionAlreadyVerified(sec, colLC.Values)) {
				addSec(sec)
			}
		}
	}
	return ranges
}

func buildGenSummaryStringStatFromNullableZone(s projectedPartZoneSummary) (ColumnGenerationStringColumnStats, bool) {
	if !s.isString {
		return ColumnGenerationStringColumnStats{}, false
	}
	if s.allNull {
		return ColumnGenerationStringColumnStats{
			AllNull: true,
			HasNull: s.hasNull,
		}, true
	}
	if !s.hasRange {
		return ColumnGenerationStringColumnStats{}, false
	}
	if len(s.minStr) > columnGenerationSummaryMaxStringBytes || len(s.maxStr) > columnGenerationSummaryMaxStringBytes {
		return ColumnGenerationStringColumnStats{}, false
	}
	return ColumnGenerationStringColumnStats{
		HasMinMax: true,
		HasNull:   s.hasNull,
		Min:       s.minStr,
		Max:       s.maxStr,
	}, true
}

// extractColumnGenerationPartSummary verifies and extracts one part's compact
// integer and bounded dictionary-string zone & stats summary while keeping
// internal/typedcolumn imports inside the approved column_zone_meta seam.
func extractColumnGenerationPartSummary(
	rc *columnPhysicalAssetReadCache,
	view columnPhysicalScanSnapshotView,
	ref ColumnAssetRef,
	sortKeyIntCol string,
	strFields []columnGenStringFieldSpec,
	strWantIdx map[string]int,
	strColNames []string,
	hasNullableStrField bool,
	ws *columnMetaWorkerScratch,
	rawScratch []byte,
) (extractedColumnGenPart, []byte, error) {
	// Fast path: reuse verified header/stats already in RAM when no non-empty
	// dictionary string stats need verified provenance (string caches do not
	// track file identity or per-dictionary checksums, so non-empty parts with
	// string columns always go through section-verified extraction below).
	if hk, hasHK := columnPartHeaderCacheKeyForRef(view.ColumnAssetRootDir, ref); hasHK {
		if poolIdent, fullVerif, metaVerif, idErr := rc.verifiedPersistentPoolIdentity(ref); idErr == nil && (fullVerif || metaVerif) {
			if snap, hit := globalColumnPartHeaderCache.get(hk); hit && snap.statsParsed && snap.statsVerif.verifiedForPersistentPool(rc.rootDir, ref, poolIdent, fullVerif) {
				ep := buildExtractedPartFromPartStats(ref, snap.imageHeader, snap.partStats, snap.hasIntStats, sortKeyIntCol)
				if len(strFields) == 0 {
					return ep, rawScratch, nil
				}
				if ep.rows == 0 {
					ep.hasStrStats = true
					ep.strStats = make(map[string]ColumnGenerationStringColumnStats, len(strFields))
					for _, sf := range strFields {
						ep.strStats[sf.name] = ColumnGenerationStringColumnStats{AllNull: true}
					}
					return ep, rawScratch, nil
				}
			}
		}
	}

	pview, usedLazy, lazyErr := rc.acquireProjectedMappedView(ref)
	if lazyErr != nil {
		return extractedColumnGenPart{}, rawScratch, lazyErr
	}
	var (
		raw        []byte
		hdrImg     typedcolumn.ColumnPartImage
		hasHdrImg  bool
		lc         *columnPartLayoutChecksums
		statsVerif columnPartStatsVerification
	)
	if usedLazy {
		raw = pview.raw
		if pview.sectionScoped {
			parsedImg, parseErr := typedcolumn.ParseColumnPartImage(raw)
			if parseErr != nil {
				return extractedColumnGenPart{}, rawScratch, parseErr
			}
			hdrImg = parsedImg
			hasHdrImg = true
			var metaErr error
			lc, metaErr = verifyColumnPartMetadataSections(rc, ref, pview, hdrImg, false, true)
			if metaErr != nil {
				return extractedColumnGenPart{}, rawScratch, metaErr
			}
			if lc != nil {
				if lc.HasColumnStats {
					if sErr := verifyColumnPartColumnStatsSection(rc, ref, pview, hdrImg, lc); sErr != nil {
						return extractedColumnGenPart{}, rawScratch, sErr
					}
					statsVerif = columnPartStatsVerification{
						verified:     true,
						fileIdentity: pview.fileIdentity,
						statsOffset:  lc.ColumnStats.Offset,
						statsLength:  lc.ColumnStats.Length,
						statsCRC32:   lc.ColumnStats.Checksum,
					}
				} else if _, hasStats, secErr := hdrImg.ColumnStatsSection(); secErr != nil {
					return extractedColumnGenPart{}, rawScratch, secErr
				} else if hasStats {
					if fullErr := rc.verifyReadChecksum(pview.raw, ref, pview.reader); fullErr != nil {
						return extractedColumnGenPart{}, rawScratch, fullErr
					}
					statsVerif = columnPartStatsVerification{
						verified:     true,
						fullPart:     true,
						fileIdentity: pview.fileIdentity,
					}
				} else {
					if descErr := verifyColumnPartSectionChecksum(rc, ref, pview, "descriptor", lc.Descriptor); descErr != nil {
						return extractedColumnGenPart{}, rawScratch, descErr
					}
					statsVerif = columnPartStatsVerification{
						verified:     true,
						fileIdentity: pview.fileIdentity,
					}
				}
				if hk, hasHK := columnPartHeaderCacheKeyForRef(view.ColumnAssetRootDir, ref); hasHK {
					globalColumnPartHeaderCache.putHeader(hk, hdrImg)
					globalColumnPartHeaderCache.putLayoutChecksums(hk, lc)
				}
				columnAssetVerifiedSectionCacheStore(rc.rootDir, ref, pview.fileIdentity, columnAssetVerifiedPartMetaSentinelOffset, 0, 0)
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
	} else {
		var readErr error
		raw, readErr = rc.read(ref, rawScratch)
		if readErr != nil {
			return extractedColumnGenPart{}, rawScratch, readErr
		}
		rawScratch = raw
		statsVerif = columnPartStatsVerification{
			verified: true,
			fullPart: true,
		}
	}

	if !hasHdrImg {
		parsedImg, _, parseErr := lookupOrParseColumnPartImageCached(view.ColumnAssetRootDir, ref, raw)
		if parseErr != nil {
			return extractedColumnGenPart{}, rawScratch, parseErr
		}
		hdrImg = parsedImg
	}
	partStats, hasIntStats, statsErr := lookupOrParseColumnPartStatsCached(filepath.Clean(view.ColumnAssetRootDir), ref, hdrImg, raw, true, statsVerif)
	if statsErr != nil {
		return extractedColumnGenPart{}, rawScratch, statsErr
	}
	out := buildExtractedPartFromPartStats(ref, hdrImg, partStats, hasIntStats, sortKeyIntCol)

	if len(strFields) > 0 {
		out.hasStrStats = true
		if out.rows == 0 {
			out.strStats = make(map[string]ColumnGenerationStringColumnStats, len(strFields))
			for _, sf := range strFields {
				out.strStats[sf.name] = ColumnGenerationStringColumnStats{AllNull: true}
			}
			return out, rawScratch, nil
		}
		if usedLazy && pview.sectionScoped && lc != nil {
			if dictErr := verifyColumnPartDictionarySectionIfCompact(rc, ref, pview, hdrImg, nil, lc, strColNames); dictErr != nil {
				return extractedColumnGenPart{}, rawScratch, dictErr
			}
			if hasNullableStrField {
				if descErr := verifyColumnPartSectionChecksum(rc, ref, pview, "descriptor", lc.Descriptor); descErr != nil {
					return extractedColumnGenPart{}, rawScratch, descErr
				}
			}
		}
		strVals := make([]columnMetaStringMinMax, len(strFields))
		if err := extractColumnPartStringDictMinMax(hdrImg, raw, strWantIdx, strVals, ws); err != nil {
			return extractedColumnGenPart{}, rawScratch, err
		}
		var cp *typedcolumn.ColumnPart
		if hasNullableStrField {
			if view.ColumnAssetRootDir != "" {
				_, meta, _, cpErr := lookupOrParseColumnPartMetaCached(view.ColumnAssetRootDir, ref, raw)
				if cpErr != nil {
					return extractedColumnGenPart{}, rawScratch, cpErr
				}
				if meta != nil {
					cp = meta.part
				}
			} else {
				hdrCopy := hdrImg
				hdrCopy.Bytes = raw
				var cpErr error
				cp, cpErr = typedcolumn.ColumnPartFromImageWithOptions(hdrCopy, typedcolumn.ColumnPartImageReadOptions{
					IncludeRowLocators:          false,
					ValidateRowLocators:         false,
					IncludeAggregateMetadata:    false,
					DeferPayloadShapeValidation: true,
				})
				if cpErr != nil {
					return extractedColumnGenPart{}, rawScratch, cpErr
				}
			}
		}
		partCacheable := view.ColumnAssetRootDir != "" && ref.Checksum != 0 && ref.Length > 0
		headerKey, hasHeaderKey := columnPartHeaderCacheKeyForRef(view.ColumnAssetRootDir, ref)
		for idx, sf := range strFields {
			sv := strVals[idx]
			if !sf.nullable {
				if partCacheable {
					if sk, okK := columnMetaStringMinMaxCacheKeyForRef(view.ColumnAssetRootDir, ref, sf.name); okK {
						globalColumnMetaStringMinMaxCache.put(sk, columnMetaStringMinMaxCacheVal{
							rows:     out.rows,
							granules: out.granules,
							found:    sv.found,
							hasValue: sv.hasValue,
							minStr:   sv.minStr,
							maxStr:   sv.maxStr,
						})
					}
				}
				if sv.found && sv.hasValue && len(sv.minStr) <= columnGenerationSummaryMaxStringBytes && len(sv.maxStr) <= columnGenerationSummaryMaxStringBytes {
					if out.strStats == nil {
						out.strStats = make(map[string]ColumnGenerationStringColumnStats, len(strFields))
					}
					out.strStats[sf.name] = ColumnGenerationStringColumnStats{
						HasMinMax: true,
						Min:       sv.minStr,
						Max:       sv.maxStr,
					}
				}
				continue
			}
			s, ok := extractNullableStringZoneSummaryFromColumnPart(cp, hdrImg, sf.name, sv)
			if !ok {
				continue
			}
			if partCacheable && hasHeaderKey && len(s.minStr)+len(s.maxStr) <= columnMetaStringCacheMaxValBytes {
				storeProjectedPartNullableZoneSummary(projectedPartNullableZoneCacheKey{partKey: headerKey, colName: sf.name}, s)
			}
			if st, include := buildGenSummaryStringStatFromNullableZone(s); include {
				if out.strStats == nil {
					out.strStats = make(map[string]ColumnGenerationStringColumnStats, len(strFields))
				}
				out.strStats[sf.name] = st
			}
		}
	}
	return out, rawScratch, nil
}

func buildExtractedPartFromPartStats(
	ref ColumnAssetRef,
	hdrImg typedcolumn.ColumnPartImage,
	partStats typedcolumn.ColumnPartStats,
	hasIntStats bool,
	sortKeyIntCol string,
) extractedColumnGenPart {
	rows := hdrImg.Rows
	if rows == 0 && partStats.Rows > 0 {
		rows = partStats.Rows
	}
	out := extractedColumnGenPart{
		ref:         ref,
		rows:        rows,
		granules:    columnPartImageGranuleCount(hdrImg),
		hasIntStats: hasIntStats,
	}
	if hasIntStats && len(partStats.Int64) > 0 {
		out.intStats = make(map[string]ColumnGenerationInt64ColumnStats, len(partStats.Int64))
		for colName, st := range partStats.Int64 {
			out.intStats[colName] = ColumnGenerationInt64ColumnStats{
				Count:        st.Count,
				NullCount:    st.NullCount,
				DefaultCount: st.DefaultCount,
				ValueCount:   st.ValueCount,
				HasMinMax:    st.HasMinMax,
				Min:          st.Min,
				Max:          st.Max,
				SumValid:     st.SumValid,
				Sum:          st.Sum,
				HasSum128:    st.HasSum128,
				Sum128Lo:     st.Sum128Lo,
				Sum128Hi:     st.Sum128Hi,
				HasZeroCount: st.HasZeroCount,
				ZeroCount:    st.ZeroCount,
			}
			if sortKeyIntCol != "" && colName == sortKeyIntCol && st.HasMinMax && st.ValueCount > 0 {
				out.hasSortKeyBounds = true
				out.sortKeyMin = st.Min
				out.sortKeyMax = st.Max
			}
		}
	}
	return out
}
