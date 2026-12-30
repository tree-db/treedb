package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sort"
	"strings"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/valuelog"
)

func indexedValuePtrEstBytes(ptr page.ValuePtr) int64 {
	if page.ValuePtrIsGrouped(ptr) {
		return 0
	}
	return int64(page.ValuePtrRecordLength(ptr))
}

// IndexedPredicateOp selects the secondary-index predicate operator.
type IndexedPredicateOp string

const (
	IndexedPredicateEq    IndexedPredicateOp = "eq"
	IndexedPredicateIn    IndexedPredicateOp = "in"
	IndexedPredicateRange IndexedPredicateOp = "range"
)

// IndexedPredicateCombinator selects how multiple index predicates combine.
type IndexedPredicateCombinator string

const (
	IndexedPredicateAnd IndexedPredicateCombinator = "and"
	IndexedPredicateOr  IndexedPredicateCombinator = "or"
)

// IndexedScalarPredicate describes one secondary-index predicate (eq, in, range,
// or compound prefix+range) evaluated into a sorted document-ID set.
type IndexedScalarPredicate struct {
	IndexName string
	Op        IndexedPredicateOp
	// Prefix fixes leading equality components on compound ordered v2 indexes.
	Prefix []any
	// Value is used when Op == IndexedPredicateEq.
	Value any
	// Values is used when Op == IndexedPredicateIn.
	Values []any
	// Lower and Upper are used when Op == IndexedPredicateRange.
	Lower IndexRangeBound
	Upper IndexRangeBound
}

// SortedDocIDSet is a compact, sorted, deduplicated set of document IDs
// produced by secondary index evaluation, supporting fast AND intersection and
// OR union. Exported so downstream query planners (e.g. hybrid vector/text/scalar
// planners) can reuse scalar index posting sets directly.
type SortedDocIDSet struct {
	IDs [][]byte
}

// Len returns the number of unique document IDs in the set.
func (s SortedDocIDSet) Len() int {
	return len(s.IDs)
}

// NewSortedDocIDSet sorts and deduplicates raw document IDs into a SortedDocIDSet.
func NewSortedDocIDSet(ids [][]byte) SortedDocIDSet {
	if len(ids) == 0 {
		return SortedDocIDSet{}
	}
	out := make([][]byte, len(ids))
	copy(out, ids)
	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i], out[j]) < 0
	})
	w := 1
	for i := 1; i < len(out); i++ {
		if !bytes.Equal(out[i], out[w-1]) {
			out[w] = out[i]
			w++
		}
	}
	return SortedDocIDSet{IDs: out[:w]}
}

// IntersectSortedDocIDSets returns the sorted AND intersection of sets.
// Evaluates smallest sets first to minimize comparisons.
func IntersectSortedDocIDSets(sets ...SortedDocIDSet) SortedDocIDSet {
	if len(sets) == 0 {
		return SortedDocIDSet{}
	}
	ordered := make([]SortedDocIDSet, len(sets))
	copy(ordered, sets)
	sort.Slice(ordered, func(i, j int) bool {
		return len(ordered[i].IDs) < len(ordered[j].IDs)
	})
	if len(ordered[0].IDs) == 0 {
		return SortedDocIDSet{}
	}
	acc := ordered[0].IDs
	for sIdx := 1; sIdx < len(ordered); sIdx++ {
		other := ordered[sIdx].IDs
		if len(acc) == 0 || len(other) == 0 {
			return SortedDocIDSet{}
		}
		next := make([][]byte, 0, min(len(acc), len(other)))
		i, j := 0, 0
		for i < len(acc) && j < len(other) {
			cmp := bytes.Compare(acc[i], other[j])
			if cmp == 0 {
				next = append(next, acc[i])
				i++
				j++
			} else if cmp < 0 {
				i++
			} else {
				j++
			}
		}
		acc = next
	}
	return SortedDocIDSet{IDs: acc}
}

// UnionSortedDocIDSets returns the sorted, deduplicated OR union of sets.
func UnionSortedDocIDSets(sets ...SortedDocIDSet) SortedDocIDSet {
	total := 0
	for _, s := range sets {
		total += len(s.IDs)
	}
	if total == 0 {
		return SortedDocIDSet{}
	}
	all := make([][]byte, 0, total)
	for _, s := range sets {
		all = append(all, s.IDs...)
	}
	return NewSortedDocIDSet(all)
}

// ErrIndexedRawDocBudgetExceeded is returned by QueryRowsWithIndexes when
// retaining requested raw document copies exceeds IndexedRowQueryRequest.MaxRawDocBytes.
var ErrIndexedRawDocBudgetExceeded = errors.New("collections: indexed raw-document budget exceeded")

// ErrIndexedScanLimitExceeded is returned by QueryRowsWithIndexes /
// VisitRowsWithIndexes when the number of primary document candidates read
// exceeds IndexedRowQueryRequest.MaxScanDocs (counted before decoding and
// row-level filtering).
var ErrIndexedScanLimitExceeded = errors.New("collections: indexed scan limit exceeded")

var errIndexedChunkCapReached = errors.New("collections: indexed chunk cap reached")

// IndexedRowQueryRequest configures Collection.QueryRowsWithIndexes.
type IndexedRowQueryRequest struct {
	Predicates     []IndexedScalarPredicate
	Combinator     IndexedPredicateCombinator // defaults to IndexedPredicateAnd
	ProjectFields  []string
	ResidualFilter *IndexPartialFilter
	OrderBy        []SortSpec
	Offset         int
	Limit          int // 0 = unlimited
	IncludeRawDoc  bool
	// IncludeRawDocOnStructured, when true in visitor mode, borrows the already-
	// decoded pinned-snapshot raw document on IndexedRowResult.RawDoc only for
	// rows where at least one projected field is ProjectedScalarOther, avoiding
	// live-collection rereads and double scan counting.
	IncludeRawDocOnStructured bool
	MaxRawDocBytes            int64 // 0 = unlimited; caps retained/visited RawDoc bytes when IncludeRawDoc is true
	// MaxDecodeBytes, when > 0, enforces an upper bound on single external
	// value-log pointer decodes BEFORE decompression and buffer allocation
	// (including candidate 0), returning ErrIndexedRawDocBudgetExceeded if a
	// decoded document exceeds this bound. Independent of post-filter
	// MaxRawDocBytes / ChargeLiveRawBytes.
	MaxDecodeBytes int64
	// RemainingDecodeBytes, when non-nil, is invoked outside collection and
	// engine read locks before each external value-log decode (streaming one
	// row at a time) to tighten the pre-decode cap to the caller's live
	// remaining memory headroom. Returning <= 0 or an error aborts before decode.
	RemainingDecodeBytes func() (int64, error)
	// MaxScanDocs, when > 0 (or when EnforceMaxScanDocs is true, including 0),
	// caps the number of live primary document candidates inspected before
	// pointer decode and row-level filtering, returning
	// ErrIndexedScanLimitExceeded if exceeded.
	MaxScanDocs        int64
	EnforceMaxScanDocs bool
	// ChargeLiveRawBytes, when non-nil, is called outside collection and engine
	// read locks with positive byte deltas for one live document at a time
	// before invoking the visitor and with matching negative deltas as soon as
	// that payload is dropped.
	ChargeLiveRawBytes func(delta int64) error
	// AdmitValueLogScratch, when non-nil, optionally reserves and releases
	// temporary storage-layer scratch for legacy grouped value-log frame reads
	// BEFORE acquiring decode buffers (positive delta on admit, matching
	// negative delta on release). Kept separate from MaxDecodeBytes,
	// RemainingDecodeBytes, and ChargeLiveRawBytes (which bound the selected
	// document and retained query rows, matching native grouped reads admitting
	// frame scratch against NativeAllocator rather than query MaxMemoryBytes).
	AdmitValueLogScratch func(delta int64) error
}

// IndexedRowResult holds one projected row returned by QueryRowsWithIndexes.
type IndexedRowResult struct {
	ID        []byte
	Values    []ProjectedScalar
	RawDoc    []byte
	DocFormat DocumentFormat
}

// IndexedRowQueryDiagnostics reports execution counters for QueryRowsWithIndexes.
type IndexedRowQueryDiagnostics struct {
	IndexCandidates    int64
	IntersectedDocs    int64
	RowsFetched        int64
	DocsScanned        int64
	PointerSortedReads int64
}

// IndexedRowQueryResult is returned by Collection.QueryRowsWithIndexes.
type IndexedRowQueryResult struct {
	Rows        []IndexedRowResult
	Diagnostics IndexedRowQueryDiagnostics
}

// EvaluateIndexPredicate evaluates a single secondary-index scalar predicate
// (eq, in, range, or compound prefix+range) into a sorted, deduplicated
// SortedDocIDSet at a single consistent MVCC snapshot.
func (c *Collection) EvaluateIndexPredicate(ctx context.Context, pred IndexedScalarPredicate) (SortedDocIDSet, error) {
	if c == nil {
		return SortedDocIDSet{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return SortedDocIDSet{}, err
	}
	p, policy, bypassRLS, err := c.ResolveRLSPrincipal(ctx)
	if err != nil {
		return SortedDocIDSet{}, err
	}
	set, err := c.evaluateIndexPredicateUnchecked(ctx, pred)
	if err != nil || !policy.Enabled || bypassRLS {
		return set, err
	}
	return c.buildRLSAllowedDocIDSet(ctx, p, policy, &set)
}

func (c *Collection) evaluateIndexPredicateUnchecked(ctx context.Context, pred IndexedScalarPredicate) (SortedDocIDSet, error) {
	if c == nil {
		return SortedDocIDSet{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return SortedDocIDSet{}, err
	}
	if c.nativeJSON != nil {
		return c.evaluateNativeIndexPredicate(ctx, pred)
	}
	return c.evaluateLegacyIndexPredicate(ctx, pred)
}

func (c *Collection) evaluateNativeIndexPredicate(ctx context.Context, pred IndexedScalarPredicate) (out SortedDocIDSet, resultErr error) {
	r, err := c.nativeJSON.Capture(c.name)
	if err != nil {
		return SortedDocIDSet{}, err
	}
	defer func() { resultErr = errors.Join(resultErr, r.Close()) }()
	r.mu.Lock()
	if r.capture == nil || r.failure != nil || r.closing || r.visits == ^uint32(0) {
		r.mu.Unlock()
		return SortedDocIDSet{}, backenddb.ErrClosed
	}
	r.visits++
	defer func() { r.visits--; r.mu.Unlock() }()
	if r.collection == nil {
		return SortedDocIDSet{}, backenddb.ErrNativeSemanticUnsupported
	}
	idx, ok := findIndex(r.meta.Indexes, pred.IndexName)
	if !ok {
		return SortedDocIDSet{}, fmt.Errorf("collections: index %q not found", pred.IndexName)
	}
	ranges, err := predicateScanRanges(idx, pred)
	if err != nil {
		return SortedDocIDSet{}, err
	}
	var ids [][]byte
	for _, rng := range ranges {
		err := visitNativeReadSecondaryIndexRangeLocked(ctx, r, idx.Name, rng.start, rng.end, false, func(key []byte) (bool, error) {
			docID, err := indexKeyDocumentID(idx.ValueType, key)
			if err != nil {
				return false, err
			}
			ids = append(ids, bytes.Clone(docID))
			return true, nil
		})
		if err != nil {
			return SortedDocIDSet{}, err
		}
	}
	return NewSortedDocIDSet(ids), nil
}

func (c *Collection) evaluateLegacyIndexPredicate(ctx context.Context, pred IndexedScalarPredicate) (SortedDocIDSet, error) {
	if err := c.flushBufferedNoIndex(); err != nil {
		return SortedDocIDSet{}, err
	}
	domain := c.writeDomain
	if domain != nil {
		domain.mu.RLock()
		defer domain.mu.RUnlock()
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return SortedDocIDSet{}, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()
	catalog, err := c.catalogForSnapshotWithWriteDomainLocked(snap)
	if err != nil {
		return SortedDocIDSet{}, err
	}
	if catalog == nil {
		return SortedDocIDSet{}, errCollectionNotFound
	}
	idx, ok := findIndex(catalog.meta.Indexes, pred.IndexName)
	if !ok {
		return SortedDocIDSet{}, fmt.Errorf("collections: index %q not found", pred.IndexName)
	}
	ranges, err := predicateScanRanges(idx, pred)
	if err != nil {
		return SortedDocIDSet{}, err
	}
	var ids [][]byte
	for _, rng := range ranges {
		err := visitLegacySecondaryIndexRangeWithSnapshotLocked(ctx, snap, catalog, domain, idx.Name, rng.start, rng.end, false, func(key []byte) (bool, error) {
			docID, err := indexKeyDocumentID(idx.ValueType, key)
			if err != nil {
				return false, err
			}
			ids = append(ids, bytes.Clone(docID))
			return true, nil
		})
		if err != nil {
			return SortedDocIDSet{}, err
		}
	}
	return NewSortedDocIDSet(ids), nil
}

// QueryRowsWithIndexes evaluates 1..N secondary index predicates into sorted
// candidate document-ID sets, combines them via AND intersection or OR union,
// resolves primary B+Tree entries at the SAME consistent MVCC snapshot, sorts
// any external value-log ValuePtrs by (FileID, Offset) for sequential
// grouped-frame batch reads, and projects requested fields via RowFieldProjector
// across json, template-v1, and bson.
func (c *Collection) QueryRowsWithIndexes(ctx context.Context, req IndexedRowQueryRequest) (IndexedRowQueryResult, error) {
	if c == nil {
		return IndexedRowQueryResult{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return IndexedRowQueryResult{}, err
	}
	p, policy, bypassRLS, err := c.ResolveRLSPrincipal(ctx)
	if err != nil {
		return IndexedRowQueryResult{}, err
	}
	var rlsCheck func([]byte, int64) (bool, error)
	if policy.Enabled && !bypassRLS {
		rlsCheck = func(rawDoc []byte, maxMatBytes int64) (bool, error) {
			return c.CheckRLSReadBounded(ctx, p, policy, rawDoc, maxMatBytes)
		}
	}
	if len(req.Predicates) == 0 {
		return IndexedRowQueryResult{}, errors.New("collections: QueryRowsWithIndexes requires at least one predicate")
	}
	if req.Offset < 0 {
		return IndexedRowQueryResult{}, errors.New("collections: QueryRowsWithIndexes offset cannot be negative")
	}
	if req.Limit < 0 {
		return IndexedRowQueryResult{}, errors.New("collections: QueryRowsWithIndexes limit cannot be negative")
	}
	if len(req.OrderBy) > 0 || req.Offset > 0 {
		if req.ResidualFilter == nil && rlsCheck == nil && !req.IncludeRawDoc && req.MaxDecodeBytes <= 0 && req.RemainingDecodeBytes == nil && req.MaxScanDocs <= 0 && !req.EnforceMaxScanDocs {
			return c.queryRowsWithIndexesLateMaterialized(ctx, req)
		}
		return c.queryRowsWithIndexesResidualOrdered(ctx, req, rlsCheck)
	}
	combinator := req.Combinator
	if combinator == "" {
		combinator = IndexedPredicateAnd
	}
	if combinator != IndexedPredicateAnd && combinator != IndexedPredicateOr {
		return IndexedRowQueryResult{}, fmt.Errorf("collections: unsupported predicate combinator %q", combinator)
	}

	var compiledResidual *compiledPartialFilter
	if req.ResidualFilter != nil {
		var err error
		compiledResidual, err = compilePartialFilter(req.ResidualFilter)
		if err != nil {
			return IndexedRowQueryResult{}, fmt.Errorf("collections: invalid residual filter: %w", err)
		}
	}

	// Build unified projector field list: req.ProjectFields + any residual filter fields.
	allFields := make([]string, 0, len(req.ProjectFields)+4)
	fieldToSlot := make(map[string]int, len(req.ProjectFields)+4)
	for _, f := range req.ProjectFields {
		if _, exists := fieldToSlot[f]; !exists {
			fieldToSlot[f] = len(allFields)
			allFields = append(allFields, f)
		}
	}
	if compiledResidual != nil {
		for _, cond := range compiledResidual.conditions {
			if _, exists := fieldToSlot[cond.field]; !exists {
				fieldToSlot[cond.field] = len(allFields)
				allFields = append(allFields, cond.field)
			}
		}
	}

	res, _, err := c.queryRowsWithIndexesWithOrder(ctx, req, combinator, compiledResidual, allFields, fieldToSlot, nil, rlsCheck)
	return res, err
}

// VisitRowsWithIndexes evaluates secondary index predicates and streams
// matching rows against a single consistent MVCC snapshot without buffering
// the full raw-document batch in memory. Slices inside the IndexedRowResult
// passed to visit (including RawDoc, ID, and Values byte slices) are only
// valid for the duration of the callback.
func (c *Collection) VisitRowsWithIndexes(
	ctx context.Context,
	req IndexedRowQueryRequest,
	visit func(IndexedRowResult) (bool, error),
) (IndexedRowQueryDiagnostics, error) {
	if c == nil {
		return IndexedRowQueryDiagnostics{}, errCollectionNil
	}
	if visit == nil {
		return IndexedRowQueryDiagnostics{}, errors.New("collections: VisitRowsWithIndexes requires a non-nil callback")
	}
	view, err := c.OpenCollectionReadViewContext(ctx)
	if err != nil {
		return IndexedRowQueryDiagnostics{}, err
	}
	defer func() { _ = view.Close() }()
	return view.VisitRowsWithIndexes(ctx, req, visit)
}

// QueryRowsWithIndexes evaluates secondary index predicates and resolves
// matching rows against this view's pinned snapshot without acquiring a new
// snapshot or observing concurrent writes committed after OpenCollectionReadView.
func (v *CollectionReadView) QueryRowsWithIndexes(ctx context.Context, req IndexedRowQueryRequest) (IndexedRowQueryResult, error) {
	res, err := v.queryOrVisitRowsWithIndexes(ctx, req, nil)
	return res, err
}

// VisitRowsWithIndexes evaluates secondary index predicates and streams
// matching rows against this view's pinned snapshot without buffering the full
// raw-document batch in memory. Slices inside the IndexedRowResult passed to
// visit (including RawDoc, ID, and Values byte slices) are only valid for the
// duration of the callback.
func (v *CollectionReadView) VisitRowsWithIndexes(
	ctx context.Context,
	req IndexedRowQueryRequest,
	visit func(IndexedRowResult) (bool, error),
) (IndexedRowQueryDiagnostics, error) {
	if visit == nil {
		return IndexedRowQueryDiagnostics{}, errors.New("collections: VisitRowsWithIndexes requires a non-nil callback")
	}
	res, err := v.queryOrVisitRowsWithIndexes(ctx, req, visit)
	return res.Diagnostics, err
}

func (v *CollectionReadView) queryOrVisitRowsWithIndexes(
	ctx context.Context,
	req IndexedRowQueryRequest,
	visit func(IndexedRowResult) (bool, error),
) (IndexedRowQueryResult, error) {
	if v == nil || v.collection == nil {
		return IndexedRowQueryResult{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return IndexedRowQueryResult{}, err
	}
	var rlsCheck func([]byte, int64) (bool, error)
	if policy := v.collection.RLSPolicy(); policy.Enabled && !v.rlsBypass {
		if v.rlsEnforce {
			rlsCheck = func(rawDoc []byte, maxMatBytes int64) (bool, error) {
				return v.collection.CheckRLSReadBounded(v.rlsCtx, v.rlsPrincipal, policy, rawDoc, maxMatBytes)
			}
		} else {
			p, curPolicy, bypassRLS, err := v.collection.ResolveRLSPrincipal(ctx)
			if err != nil {
				return IndexedRowQueryResult{}, err
			}
			if curPolicy.Enabled && !bypassRLS {
				rlsCheck = func(rawDoc []byte, maxMatBytes int64) (bool, error) {
					return v.collection.CheckRLSReadBounded(ctx, p, curPolicy, rawDoc, maxMatBytes)
				}
			}
		}
	}
	if len(req.Predicates) == 0 {
		return IndexedRowQueryResult{}, errors.New("collections: QueryRowsWithIndexes requires at least one predicate")
	}
	if req.Offset < 0 {
		return IndexedRowQueryResult{}, errors.New("collections: QueryRowsWithIndexes offset cannot be negative")
	}
	if req.Limit < 0 {
		return IndexedRowQueryResult{}, errors.New("collections: QueryRowsWithIndexes limit cannot be negative")
	}
	if len(req.OrderBy) > 0 || req.Offset > 0 {
		return IndexedRowQueryResult{}, errors.New("collections: CollectionReadView.QueryRowsWithIndexes does not support OrderBy or Offset")
	}
	combinator := req.Combinator
	if combinator == "" {
		combinator = IndexedPredicateAnd
	}
	if combinator != IndexedPredicateAnd && combinator != IndexedPredicateOr {
		return IndexedRowQueryResult{}, fmt.Errorf("collections: unsupported predicate combinator %q", combinator)
	}
	var compiledResidual *compiledPartialFilter
	if req.ResidualFilter != nil {
		var err error
		compiledResidual, err = compilePartialFilter(req.ResidualFilter)
		if err != nil {
			return IndexedRowQueryResult{}, fmt.Errorf("collections: invalid residual filter: %w", err)
		}
	}
	allFields := make([]string, 0, len(req.ProjectFields)+4)
	fieldToSlot := make(map[string]int, len(req.ProjectFields)+4)
	for _, f := range req.ProjectFields {
		if _, exists := fieldToSlot[f]; !exists {
			fieldToSlot[f] = len(allFields)
			allFields = append(allFields, f)
		}
	}
	if compiledResidual != nil {
		for _, cond := range compiledResidual.conditions {
			if _, exists := fieldToSlot[cond.field]; !exists {
				fieldToSlot[cond.field] = len(allFields)
				allFields = append(allFields, cond.field)
			}
		}
	}
	if v.nativeRead != nil {
		if v.closed {
			return IndexedRowQueryResult{}, backenddb.ErrClosed
		}
		res, _, err := v.collection.queryNativeReadRowsWithIndexes(ctx, v.nativeRead, req, combinator, compiledResidual, allFields, fieldToSlot, nil, rlsCheck, visit)
		return res, err
	}
	if err := v.validateOpen(); err != nil {
		return IndexedRowQueryResult{}, err
	}
	endForegroundRead := v.beginForegroundRead()
	defer endForegroundRead()
	res, _, err := v.collection.queryLegacySnapshotRowsWithIndexes(ctx, v.snapshot, v.catalog, nil, nil, req, combinator, compiledResidual, allFields, fieldToSlot, nil, rlsCheck, visit)
	return res, err
}

func (c *Collection) queryRowsWithIndexesWithOrder(
	ctx context.Context,
	req IndexedRowQueryRequest,
	combinator IndexedPredicateCombinator,
	compiledResidual *compiledPartialFilter,
	allFields []string,
	fieldToSlot map[string]int,
	orderFields []string,
	rlsCheck func([]byte, int64) (bool, error),
) (IndexedRowQueryResult, [][]ProjectedScalar, error) {
	if c.nativeJSON != nil {
		return c.queryNativeRowsWithIndexes(ctx, req, combinator, compiledResidual, allFields, fieldToSlot, orderFields, rlsCheck)
	}
	return c.queryLegacyRowsWithIndexes(ctx, req, combinator, compiledResidual, allFields, fieldToSlot, orderFields, rlsCheck)
}

func predicateScanRanges(idx IndexDefinition, pred IndexedScalarPredicate) ([]rawKeyRange, error) {
	switch pred.Op {
	case IndexedPredicateEq:
		if idx.ValueType == IndexValueBSONOrderedV2 {
			prefix := make([]any, 0, len(pred.Prefix)+1)
			prefix = append(prefix, pred.Prefix...)
			prefix = append(prefix, pred.Value)
			start, end, empty, err := coveringQueryScanBounds(idx, prefix, IndexRangeBound{Unbounded: true}, IndexRangeBound{Unbounded: true})
			if err != nil || empty {
				return nil, err
			}
			return []rawKeyRange{{start: start, end: end}}, nil
		}
		if len(pred.Prefix) > 0 {
			return nil, errors.New("collections: prefix predicates require an ordered v2 index")
		}
		enc, err := encodeIndexScalar(idx.ValueType, pred.Value)
		if err != nil {
			return nil, err
		}
		return []rawKeyRange{{start: enc, end: prefixEnd(enc)}}, nil

	case IndexedPredicateIn:
		if len(pred.Values) == 0 {
			return nil, nil
		}
		out := make([]rawKeyRange, 0, len(pred.Values))
		for _, val := range pred.Values {
			sub, err := predicateScanRanges(idx, IndexedScalarPredicate{
				IndexName: pred.IndexName,
				Op:        IndexedPredicateEq,
				Prefix:    pred.Prefix,
				Value:     val,
			})
			if err != nil {
				return nil, err
			}
			out = append(out, sub...)
		}
		return out, nil

	case IndexedPredicateRange:
		start, end, empty, err := coveringQueryScanBounds(idx, pred.Prefix, pred.Lower, pred.Upper)
		if err != nil || empty {
			return nil, err
		}
		return []rawKeyRange{{start: start, end: end}}, nil

	default:
		return nil, fmt.Errorf("collections: unsupported indexed predicate op %q", pred.Op)
	}
}

type resolvedPrimaryDoc struct {
	idIndex       int
	id            []byte
	entry         node.LeafEntry
	isPtr         bool
	reconstructed bool
	rawDoc        []byte
	chargedBytes  int64
}

func (c *Collection) queryNativeRowsWithIndexes(
	ctx context.Context,
	req IndexedRowQueryRequest,
	combinator IndexedPredicateCombinator,
	compiledResidual *compiledPartialFilter,
	allFields []string,
	fieldToSlot map[string]int,
	orderFields []string,
	rlsCheck func([]byte, int64) (bool, error),
) (res IndexedRowQueryResult, orderKeys [][]ProjectedScalar, resultErr error) {
	r, err := c.nativeJSON.Capture(c.name)
	if err != nil {
		return res, nil, err
	}
	defer func() { resultErr = errors.Join(resultErr, r.Close()) }()
	return c.queryNativeReadRowsWithIndexes(ctx, r, req, combinator, compiledResidual, allFields, fieldToSlot, orderFields, rlsCheck, nil)
}

const (
	indexedRowQueryChunkSize     = 256
	indexedRowVisitChunkMaxBytes = 2 << 20
)

func (c *Collection) queryNativeReadRowsWithIndexes(
	ctx context.Context,
	r *NativeJSONRead,
	req IndexedRowQueryRequest,
	combinator IndexedPredicateCombinator,
	compiledResidual *compiledPartialFilter,
	allFields []string,
	fieldToSlot map[string]int,
	orderFields []string,
	rlsCheck func([]byte, int64) (bool, error),
	visit func(IndexedRowResult) (bool, error),
) (res IndexedRowQueryResult, orderKeys [][]ProjectedScalar, resultErr error) {
	r.mu.Lock()
	if r.capture == nil || r.failure != nil || r.closing || r.visits == ^uint32(0) {
		r.mu.Unlock()
		return res, nil, backenddb.ErrClosed
	}
	// Hold one visit reference across the entire query so NativeJSONRead.Close
	// defers capture disposal while r.mu is unlocked for callbacks/projectors.
	r.visits++
	locked := true
	unlockRead := func() {
		if locked {
			r.mu.Unlock()
			locked = false
		}
	}
	lockRead := func() error {
		if locked {
			return nil
		}
		r.mu.Lock()
		if r.capture == nil || r.failure != nil {
			r.mu.Unlock()
			return backenddb.ErrClosed
		}
		locked = true
		return nil
	}
	defer func() {
		if !locked {
			r.mu.Lock()
			locked = true
		}
		r.visits--
		closeRequested := r.closing && r.visits == 0
		r.mu.Unlock()
		locked = false
		if closeRequested {
			resultErr = joinErrors(resultErr, r.Close())
		}
	}()
	if r.collection == nil {
		return res, nil, backenddb.ErrNativeSemanticUnsupported
	}

	// 1. Evaluate all secondary index predicates at this single snapshot.
	sets := make([]SortedDocIDSet, len(req.Predicates))
	for i, pred := range req.Predicates {
		idx, ok := findIndex(r.meta.Indexes, pred.IndexName)
		if !ok {
			return res, nil, fmt.Errorf("collections: index %q not found", pred.IndexName)
		}
		ranges, err := predicateScanRanges(idx, pred)
		if err != nil {
			return res, nil, err
		}
		var ids [][]byte
		for _, rng := range ranges {
			err := visitNativeReadSecondaryIndexRangeLocked(ctx, r, idx.Name, rng.start, rng.end, false, func(key []byte) (bool, error) {
				docID, err := indexKeyDocumentID(idx.ValueType, key)
				if err != nil {
					return false, err
				}
				ids = append(ids, bytes.Clone(docID))
				return true, nil
			})
			if err != nil {
				return res, nil, err
			}
		}
		sets[i] = NewSortedDocIDSet(ids)
		res.Diagnostics.IndexCandidates += int64(sets[i].Len())
	}

	var winners SortedDocIDSet
	if combinator == IndexedPredicateAnd {
		winners = IntersectSortedDocIDSets(sets...)
	} else {
		winners = UnionSortedDocIDSets(sets...)
	}
	res.Diagnostics.IntersectedDocs = int64(winners.Len())
	if winners.Len() == 0 {
		return res, nil, nil
	}

	// 2. Prepare primary reader and projectors once for this snapshot.
	primDomain, ok := r.collection.domains.Get("primary")
	if !ok {
		return res, nil, nil
	}
	primRead, err := newNativeDomainRead(primDomain, r.capture.Snapshot())
	if err != nil {
		return res, nil, err
	}
	scratch, err := r.physicalScratch()
	if err != nil {
		return res, nil, err
	}
	typedMeta := nativeTypedMeta(r.meta)
	needsReconstruct := nativeColumnNeedsReconstruct(&r.meta)
	docFmt := normalizedDocumentFormat(r.meta.Options.DocumentFormat)
	if needsReconstruct {
		docFmt = DocumentFormatJSON
	}
	physicalVal, hasPhysicalVal := r.capture.(backenddb.NativePhysicalValueReader)
	valInto, hasValInto := r.capture.(nativePhysicalValueIntoReader)
	valBounded, hasValBounded := r.capture.(nativePhysicalValueBoundedReader)

	// Release r.mu before constructing RowFieldProjectors while keeping r pinned
	// via r.visits so template-v1 lookups bind to this exact same MVCC snapshot
	// without re-entering r.mu.
	unlockRead()
	projOpts := RowFieldProjectorOptions{}
	orderProjOpts := RowFieldProjectorOptions{NormalizeExtendedJSONNumbers: true}
	if needsReconstruct {
		projOpts.DocumentFormatOverride = docFmt
		orderProjOpts.DocumentFormatOverride = docFmt
	}
	var projector *RowFieldProjector
	if len(allFields) > 0 {
		projector, err = c.newRowFieldProjectorWithNativeRead(allFields, projOpts, r)
		if err != nil {
			return res, nil, err
		}
		defer func() { resultErr = errors.Join(resultErr, projector.Close()) }()
	}
	var orderProjector *RowFieldProjector
	if len(orderFields) > 0 {
		orderProjector, err = c.newRowFieldProjectorWithNativeRead(orderFields, orderProjOpts, r)
		if err != nil {
			return res, nil, err
		}
		defer func() { resultErr = errors.Join(resultErr, orderProjector.Close()) }()
	}

	earlyStopDocs := 0
	if req.Limit > 0 && compiledResidual == nil && len(req.OrderBy) == 0 && rlsCheck == nil {
		if req.Offset >= 0 && req.Offset <= math.MaxInt-req.Limit {
			earlyStopDocs = req.Offset + req.Limit
		}
	}
	enforceRawDocCap := req.IncludeRawDoc && req.MaxRawDocBytes > 0
	visitRawCap := visit != nil && enforceRawDocCap
	chunkCap := indexedRowQueryChunkSize
	if req.ChargeLiveRawBytes != nil || req.RemainingDecodeBytes != nil {
		// Stream one row at a time when sharing a live-byte budget with the
		// caller so unread prefetched rows never compete with row zero or the
		// visitor callback's own retained output/group/lookup budget.
		chunkCap = 1
	}
	if winners.Len() < chunkCap {
		chunkCap = winners.Len()
	}
	if earlyStopDocs > 0 && earlyStopDocs < chunkCap {
		chunkCap = earlyStopDocs
	}
	chunkByteCap := int64(indexedRowVisitChunkMaxBytes)
	if visitRawCap {
		if q := req.MaxRawDocBytes / 4; q < chunkByteCap {
			chunkByteCap = max(int64(1), q)
		}
	}

	slots := make([]ProjectedScalar, len(allFields))
	var orderSlots []ProjectedScalar
	if orderProjector != nil && len(orderFields) > 0 {
		orderSlots = make([]ProjectedScalar, len(orderFields))
		orderKeys = make([][]ProjectedScalar, 0, chunkCap)
	}
	outSlots := make([]int, len(req.ProjectFields))
	for i, f := range req.ProjectFields {
		outSlots[i] = fieldToSlot[f]
	}

	docs := make([]resolvedPrimaryDoc, 0, chunkCap)
	ptrIndices := make([]int, 0, chunkCap)
	var (
		retainedRawBytes int64
		liveChargedBytes int64
		skippedOffset    int
		emitted          int
		totalResolved    int
		groupedEstBytes  int64 = 4096
	)
	chargeLive := func(delta int64) error {
		if req.ChargeLiveRawBytes == nil || delta == 0 {
			return nil
		}
		if err := req.ChargeLiveRawBytes(delta); err != nil {
			return err
		}
		liveChargedBytes += delta
		return nil
	}
	remainingQueryHeadroom := func() (int64, error) {
		rem, remErr := req.RemainingDecodeBytes()
		if remErr != nil {
			return 0, remErr
		}
		if req.ChargeLiveRawBytes == nil {
			rem -= retainedRawBytes
		}
		return rem, nil
	}
	defer func() {
		res.Diagnostics.DocsScanned = int64(totalResolved)
		unlockRead()
		if req.ChargeLiveRawBytes != nil && liveChargedBytes != 0 {
			_ = req.ChargeLiveRawBytes(-liveChargedBytes)
			liveChargedBytes = 0
		}
	}()

	for idx := 0; idx < len(winners.IDs); {
		if earlyStopDocs > 0 && totalResolved >= earlyStopDocs {
			break
		}
		if req.Limit > 0 && emitted >= req.Limit {
			break
		}
		if err := lockRead(); err != nil {
			return res, nil, err
		}
		docs = docs[:0]
		ptrIndices = ptrIndices[:0]
		var chunkRawBytes int64

		for idx < len(winners.IDs) && len(docs) < chunkCap {
			if earlyStopDocs > 0 && totalResolved >= earlyStopDocs {
				break
			}
			if err := ctx.Err(); err != nil {
				return res, nil, err
			}
			id := winners.IDs[idx]
			if typedMeta {
				if row, residual, ok := r.lookupPendingTypedLocked(id); ok {
					if row == nil {
						idx++
						continue
					}
					if (req.EnforceMaxScanDocs || req.MaxScanDocs > 0) && int64(totalResolved) >= req.MaxScanDocs {
						if len(docs) > 0 {
							break
						}
						return res, nil, ErrIndexedScanLimitExceeded
					}
					// Keep MaxDecodeBytes scoped to external value-log decodes;
					// bound in-memory pending typed materialization only by live
					// query memory headroom (RemainingDecodeBytes).
					var pendingCap int64
					if req.RemainingDecodeBytes != nil {
						unlockRead()
						rem, remErr := remainingQueryHeadroom()
						if remErr != nil {
							return res, nil, remErr
						}
						if req.ChargeLiveRawBytes == nil {
							rem -= chunkRawBytes
						}
						if rem <= 0 {
							return res, nil, ErrIndexedRawDocBudgetExceeded
						}
						pendingCap = rem
						if lErr := lockRead(); lErr != nil {
							return res, nil, lErr
						}
						row, residual, ok = r.lookupPendingTypedLocked(id)
						if !ok || row == nil {
							idx++
							continue
						}
					}
					val, err := r.reconstructPendingTypedBounded(row, residual, pendingCap)
					if err != nil {
						return res, nil, err
					}
					nextBytes := int64(len(val))
					if len(docs) > 0 && chunkRawBytes+nextBytes > chunkByteCap {
						break
					}
					var pendingCharged int64
					if req.ChargeLiveRawBytes != nil && nextBytes > 0 {
						unlockRead()
						if cErr := chargeLive(nextBytes); cErr != nil {
							return res, nil, cErr
						}
						pendingCharged = nextBytes
						if lErr := lockRead(); lErr != nil {
							return res, nil, lErr
						}
					}
					chunkRawBytes += nextBytes
					docs = append(docs, resolvedPrimaryDoc{
						idIndex:       idx,
						id:            id,
						rawDoc:        val,
						reconstructed: true,
						chargedBytes:  pendingCharged,
					})
					totalResolved++
					idx++
					continue
				}
			}
			entry, err := primRead.getEntry(id, scratch, r.readLeaf)
			if err != nil {
				if errors.Is(err, tree.ErrKeyNotFound) {
					idx++
					continue
				}
				return res, nil, err
			}
			if entry.Flags&node.FlagTombstone != 0 {
				idx++
				continue
			}
			if (req.EnforceMaxScanDocs || req.MaxScanDocs > 0) && int64(totalResolved) >= req.MaxScanDocs {
				if len(docs) > 0 {
					break
				}
				return res, nil, ErrIndexedScanLimitExceeded
			}
			isPtr := entry.Flags&node.FlagPointer != 0
			if !isPtr {
				actual := int64(len(entry.Value))
				if len(docs) > 0 && chunkRawBytes+actual > chunkByteCap {
					break
				}
				var inlineCharged int64
				if req.ChargeLiveRawBytes != nil && actual > 0 {
					// Admit known inline document bytes outside r.mu BEFORE cloning
					// regardless of whether a residual filter is present; dropped
					// rows release their charge in projectResolvedPrimaryDocsChunk.
					// Never carry borrowed entry.Value bytes across unlockRead():
					// re-read from the pinned snapshot under the reacquired lock
					// before cloning.
					unlockRead()
					if cErr := chargeLive(actual); cErr != nil {
						return res, nil, cErr
					}
					if lErr := lockRead(); lErr != nil {
						_ = chargeLive(-actual)
						return res, nil, lErr
					}
					reread, rErr := primRead.getEntry(id, scratch, r.readLeaf)
					if rErr != nil {
						unlockRead()
						_ = chargeLive(-actual)
						if errors.Is(rErr, tree.ErrKeyNotFound) {
							if lErr := lockRead(); lErr != nil {
								return res, nil, lErr
							}
							idx++
							continue
						}
						return res, nil, rErr
					}
					if reread.Flags&node.FlagTombstone != 0 {
						unlockRead()
						_ = chargeLive(-actual)
						if lErr := lockRead(); lErr != nil {
							return res, nil, lErr
						}
						idx++
						continue
					}
					if reread.Flags&node.FlagPointer != 0 || int64(len(reread.Value)) != actual {
						unlockRead()
						_ = chargeLive(-actual)
						return res, nil, backenddb.ErrNativeSemanticUnsupported
					}
					entry = reread
					inlineCharged = actual
				}
				raw := bytes.Clone(entry.Value)
				chunkRawBytes += actual
				docs = append(docs, resolvedPrimaryDoc{
					idIndex:      idx,
					id:           id,
					entry:        entry,
					rawDoc:       raw,
					chargedBytes: inlineCharged,
				})
				totalResolved++
				idx++
				continue
			}
			// Use pointer length only as a batching heuristic (never reject a
			// document based on stored record length, which includes headers).
			// Grouped/zero-hint pointers use rolling groupedEstBytes so they
			// remain in the FileID/Offset sort for frame locality while
			// bounding decoded batch size.
			estBytes := indexedValuePtrEstBytes(entry.ValuePtr)
			batchEst := estBytes
			if batchEst == 0 {
				batchEst = groupedEstBytes
			}
			if len(docs) > 0 && chunkRawBytes+batchEst > chunkByteCap {
				break
			}
			rec := resolvedPrimaryDoc{
				idIndex: idx,
				id:      id,
				entry:   entry,
				isPtr:   true,
			}
			chunkRawBytes += batchEst
			ptrIndices = append(ptrIndices, len(docs))
			docs = append(docs, rec)
			totalResolved++
			idx++
		}

		// 3. Sort all external ValuePtr reads in this bounded window by
		// (FileID, Offset) for sequential/grouped frame reuse. Keep lock-held
		// output admission internal (never invoking user ChargeLiveRawBytes
		// under read locks) and compare COWAllocationCharge against monotonic
		// rounded limits before enforcing exact decoded lengths.
		cut := len(docs)
		var pendingRelease int64
		if len(ptrIndices) > 0 {
			effectiveDecodeCap := req.MaxDecodeBytes
			if req.RemainingDecodeBytes != nil {
				unlockRead()
				rem, remErr := remainingQueryHeadroom()
				if remErr != nil {
					return res, nil, remErr
				}
				if rem <= 0 {
					return res, nil, ErrIndexedRawDocBudgetExceeded
				}
				if effectiveDecodeCap <= 0 || rem < effectiveDecodeCap {
					effectiveDecodeCap = rem
				}
				if err := lockRead(); err != nil {
					return res, nil, err
				}
			}
			sort.Slice(ptrIndices, func(i, j int) bool {
				a := docs[ptrIndices[i]].entry.ValuePtr
				b := docs[ptrIndices[j]].entry.ValuePtr
				if a.FileID != b.FileID {
					return a.FileID < b.FileID
				}
				return a.Offset < b.Offset
			})
			if !hasPhysicalVal {
				return res, nil, backenddb.ErrNativeSemanticUnsupported
			}
			var decodedChunkBytes int64
			for i := range docs {
				if !docs[i].isPtr {
					decodedChunkBytes += int64(len(docs[i].rawDoc))
				}
			}
			for _, di := range ptrIndices {
				if di >= cut {
					continue
				}
				if err := ctx.Err(); err != nil {
					return res, nil, err
				}
				ptr := docs[di].entry.ValuePtr
				admitOutput := func(n uint64) error {
					if effectiveDecodeCap > 0 && n > memtable.COWAllocationCharge(uint64(effectiveDecodeCap)) {
						return ErrIndexedRawDocBudgetExceeded
					}
					if di > 0 {
						rem := chunkByteCap - decodedChunkBytes
						if rem <= 0 || n > memtable.COWAllocationCharge(uint64(rem)) {
							return errIndexedChunkCapReached
						}
					}
					return nil
				}
				var val []byte
				if effectiveDecodeCap > 0 && hasValBounded {
					val, err = valBounded.NativeValueAtPointerBounded(ptr, uint64(effectiveDecodeCap), admitOutput)
					if errors.Is(err, valuelog.ErrCOWReadCapacity) {
						err = ErrIndexedRawDocBudgetExceeded
					}
				} else if hasValInto {
					val, err = valInto.NativeValueAtPointerInto(ptr, nil, admitOutput)
				} else {
					val, err = physicalVal.NativeValueAtPointer(ptr, admitOutput)
				}
				if err != nil {
					if errors.Is(err, errIndexedChunkCapReached) || (di > 0 && errors.Is(err, ErrIndexedRawDocBudgetExceeded)) {
						if di > 0 {
							if di < cut {
								cut = di
							}
							continue
						}
					}
					return res, nil, err
				}
				actual := int64(len(val))
				if di > 0 && decodedChunkBytes+actual > chunkByteCap {
					if di < cut {
						cut = di
					}
					continue
				}
				if di == 0 && decodedChunkBytes+actual > chunkByteCap && cut > 1 {
					// Keep the oversized-first-row exception strictly to a
					// singleton chunk by dropping/rewinding any later buffered
					// suffix rows decoded earlier in physical pointer order.
					for j := 1; j < cut; j++ {
						pendingRelease += docs[j].chargedBytes
						docs[j].chargedBytes = 0
						docs[j].rawDoc = nil
					}
					cut = 1
					decodedChunkBytes = 0
				}
				docs[di].rawDoc = val
				decodedChunkBytes += actual
				if indexedValuePtrEstBytes(ptr) == 0 && actual > 0 {
					groupedEstBytes = (groupedEstBytes + actual) / 2
					if actual > groupedEstBytes {
						groupedEstBytes = actual
					}
				}
				res.Diagnostics.PointerSortedReads++
			}
		}
		if cut < len(docs) {
			rewindIdx := docs[cut].idIndex
			for j := cut; j < len(docs); j++ {
				pendingRelease += docs[j].chargedBytes
				docs[j].chargedBytes = 0
				docs[j].rawDoc = nil
			}
			totalResolved -= len(docs) - cut
			docs = docs[:cut]
			idx = rewindIdx
		}

		// 4. Column reconstruction in strict document-ID order, enforcing
		// chunkByteCap, MaxDecodeBytes, and live query memory headroom before
		// allocating expanded documents while keeping caller callbacks outside r.mu.
		if needsReconstruct && len(docs) > 0 {
			if req.ChargeLiveRawBytes != nil || req.RemainingDecodeBytes != nil {
				unlockRead()
				if pendingRelease != 0 {
					_ = chargeLive(-pendingRelease)
					pendingRelease = 0
				}
				var reconBytes int64
				reconCut := len(docs)
				for i := range docs {
					if err := ctx.Err(); err != nil {
						return res, nil, err
					}
					if docs[i].reconstructed {
						reconBytes += int64(len(docs[i].rawDoc))
						continue
					}
					// Account for retained payload bytes in live budget while both
					// retained and reconstructed buffers are live.
					oldLen := int64(len(docs[i].rawDoc))
					if req.ChargeLiveRawBytes != nil && docs[i].chargedBytes == 0 && oldLen > 0 {
						if cErr := chargeLive(oldLen); cErr != nil {
							return res, nil, cErr
						}
						docs[i].chargedBytes = oldLen
					}
					// Keep MaxDecodeBytes scoped to external value-log reads;
					// bound column reconstruction output by live query headroom,
					// subtracting any uncharged live payloads in docs when
					// ChargeLiveRawBytes is absent.
					var reconCap int64
					if req.RemainingDecodeBytes != nil {
						rem, remErr := remainingQueryHeadroom()
						if remErr != nil {
							return res, nil, remErr
						}
						var unchargedLive int64
						for j := range docs {
							if docs[j].chargedBytes == 0 {
								unchargedLive += int64(len(docs[j].rawDoc))
							}
						}
						avail := rem - unchargedLive
						if avail <= 0 {
							return res, nil, ErrIndexedRawDocBudgetExceeded
						}
						reconCap = avail
					}
					blockDecodeCap := req.MaxDecodeBytes
					if reconCap > 0 && (blockDecodeCap <= 0 || reconCap < blockDecodeCap) {
						blockDecodeCap = reconCap
					}
					if lErr := lockRead(); lErr != nil {
						return res, nil, lErr
					}
					reconstructed, err := r.reconstructColumnDocumentBounded(docs[i].id, docs[i].rawDoc, reconCap, blockDecodeCap)
					unlockRead()
					if err != nil {
						return res, nil, err
					}
					newLen := int64(len(reconstructed))
					if i > 0 && reconBytes+newLen > chunkByteCap {
						reconCut = i
						break
					}
					oldCharged := docs[i].chargedBytes
					if req.ChargeLiveRawBytes != nil && newLen > 0 {
						if cErr := chargeLive(newLen); cErr != nil {
							return res, nil, cErr
						}
					}
					docs[i].rawDoc = reconstructed
					docs[i].reconstructed = true
					if req.ChargeLiveRawBytes != nil {
						if oldCharged != 0 {
							_ = chargeLive(-oldCharged)
						}
						docs[i].chargedBytes = newLen
					}
					reconBytes += newLen
				}
				if reconCut < len(docs) {
					rewindIdx := docs[reconCut].idIndex
					for j := reconCut; j < len(docs); j++ {
						if docs[j].chargedBytes != 0 {
							_ = chargeLive(-docs[j].chargedBytes)
							docs[j].chargedBytes = 0
						}
						docs[j].rawDoc = nil
					}
					totalResolved -= len(docs) - reconCut
					docs = docs[:reconCut]
					idx = rewindIdx
				}
			} else {
				var reconBytes int64
				reconCut := len(docs)
				for i := range docs {
					if err := ctx.Err(); err != nil {
						return res, nil, err
					}
					if docs[i].reconstructed {
						reconBytes += int64(len(docs[i].rawDoc))
						continue
					}
					reconstructed, err := r.reconstructColumnDocumentBounded(docs[i].id, docs[i].rawDoc, 0, req.MaxDecodeBytes)
					if err != nil {
						return res, nil, err
					}
					newLen := int64(len(reconstructed))
					if i > 0 && reconBytes+newLen > chunkByteCap {
						reconCut = i
						break
					}
					docs[i].rawDoc = reconstructed
					docs[i].reconstructed = true
					reconBytes += newLen
				}
				if reconCut < len(docs) {
					rewindIdx := docs[reconCut].idIndex
					for j := reconCut; j < len(docs); j++ {
						pendingRelease += docs[j].chargedBytes
						docs[j].chargedBytes = 0
						docs[j].rawDoc = nil
					}
					totalResolved -= len(docs) - reconCut
					docs = docs[:reconCut]
					idx = rewindIdx
				}
			}
		}
		unlockRead()

		if pendingRelease != 0 {
			_ = chargeLive(-pendingRelease)
			pendingRelease = 0
		}

		if len(docs) == 0 {
			continue
		}
		stop, err := projectResolvedPrimaryDocsChunk(
			docs, req, docFmt, compiledResidual, projector, outSlots, slots, fieldToSlot,
			orderProjector, orderSlots, len(orderFields), rlsCheck, visit,
			&res, &orderKeys, &retainedRawBytes, &skippedOffset, &emitted, chargeLive,
		)
		if err != nil {
			return res, nil, err
		}
		if stop {
			break
		}
	}
	res.Diagnostics.DocsScanned = int64(totalResolved)
	return res, orderKeys, nil
}

func (c *Collection) queryLegacyRowsWithIndexes(
	ctx context.Context,
	req IndexedRowQueryRequest,
	combinator IndexedPredicateCombinator,
	compiledResidual *compiledPartialFilter,
	allFields []string,
	fieldToSlot map[string]int,
	orderFields []string,
	rlsCheck func([]byte, int64) (bool, error),
) (IndexedRowQueryResult, [][]ProjectedScalar, error) {
	const maxConcurrentRetries = 32
	for attempt := 0; attempt < maxConcurrentRetries; attempt++ {
		res, keys, err := c.queryLegacyRowsWithIndexesOnce(ctx, req, combinator, compiledResidual, allFields, fieldToSlot, orderFields, rlsCheck)
		if err == nil || (!errors.Is(err, ErrConcurrentMutation) && !isConcurrentRootModification(err)) {
			return res, keys, err
		}
		if err := ctx.Err(); err != nil {
			return IndexedRowQueryResult{}, nil, err
		}
		runtime.Gosched()
	}
	return c.queryLegacyRowsWithIndexesOnce(ctx, req, combinator, compiledResidual, allFields, fieldToSlot, orderFields, rlsCheck)
}

func (c *Collection) queryLegacyRowsWithIndexesOnce(
	ctx context.Context,
	req IndexedRowQueryRequest,
	combinator IndexedPredicateCombinator,
	compiledResidual *compiledPartialFilter,
	allFields []string,
	fieldToSlot map[string]int,
	orderFields []string,
	rlsCheck func([]byte, int64) (bool, error),
) (IndexedRowQueryResult, [][]ProjectedScalar, error) {
	var res IndexedRowQueryResult
	if err := c.flushBufferedWrites(); err != nil {
		return res, nil, err
	}
	domain := c.writeDomain
	domainLocked := false
	unlockDomain := func() {
		if domainLocked {
			domain.mu.RUnlock()
			domainLocked = false
		}
	}
	if domain != nil {
		domain.mu.RLock()
		domainLocked = true
		defer unlockDomain()
		if domain.count != 0 {
			return res, nil, ErrConcurrentMutation
		}
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return res, nil, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()
	catalog, err := c.catalogForSnapshotWithWriteDomainLocked(snap)
	if err != nil {
		return res, nil, err
	}
	if catalog == nil {
		return res, nil, errCollectionNotFound
	}
	return c.queryLegacySnapshotRowsWithIndexes(ctx, snap, catalog, domain, unlockDomain, req, combinator, compiledResidual, allFields, fieldToSlot, orderFields, rlsCheck, nil)
}

func (c *Collection) queryLegacySnapshotRowsWithIndexes(
	ctx context.Context,
	snap *backenddb.Snapshot,
	catalog *collectionCatalog,
	domain *collectionWriteDomain,
	unlockDomain func(),
	req IndexedRowQueryRequest,
	combinator IndexedPredicateCombinator,
	compiledResidual *compiledPartialFilter,
	allFields []string,
	fieldToSlot map[string]int,
	orderFields []string,
	rlsCheck func([]byte, int64) (bool, error),
	visit func(IndexedRowResult) (bool, error),
) (res IndexedRowQueryResult, orderKeys [][]ProjectedScalar, resultErr error) {
	// 1. Evaluate all secondary index predicates at this single snapshot.
	sets := make([]SortedDocIDSet, len(req.Predicates))
	for i, pred := range req.Predicates {
		idx, ok := findIndex(catalog.meta.Indexes, pred.IndexName)
		if !ok {
			return res, nil, fmt.Errorf("collections: index %q not found", pred.IndexName)
		}
		ranges, err := predicateScanRanges(idx, pred)
		if err != nil {
			return res, nil, err
		}
		var ids [][]byte
		for _, rng := range ranges {
			err := visitLegacySecondaryIndexRangeWithSnapshotLocked(ctx, snap, catalog, domain, idx.Name, rng.start, rng.end, false, func(key []byte) (bool, error) {
				docID, err := indexKeyDocumentID(idx.ValueType, key)
				if err != nil {
					return false, err
				}
				ids = append(ids, bytes.Clone(docID))
				return true, nil
			})
			if err != nil {
				return res, nil, err
			}
		}
		sets[i] = NewSortedDocIDSet(ids)
		res.Diagnostics.IndexCandidates += int64(sets[i].Len())
	}

	// Release domain.mu once snapshot index evaluation is complete; all primary
	// and projector reads below use the immutable snapshot + catalog directly.
	if unlockDomain != nil {
		unlockDomain()
	}

	var winners SortedDocIDSet
	if combinator == IndexedPredicateAnd {
		winners = IntersectSortedDocIDSets(sets...)
	} else {
		winners = UnionSortedDocIDSets(sets...)
	}
	res.Diagnostics.IntersectedDocs = int64(winners.Len())
	if winners.Len() == 0 {
		return res, nil, nil
	}

	needsReconstruct := columnStoreCanReconstructDocument(catalog.meta)
	docFmt := normalizedDocumentFormat(catalog.meta.Options.DocumentFormat)
	if needsReconstruct {
		docFmt = DocumentFormatJSON
	}
	projOpts := RowFieldProjectorOptions{}
	orderProjOpts := RowFieldProjectorOptions{NormalizeExtendedJSONNumbers: true}
	if needsReconstruct {
		projOpts.DocumentFormatOverride = docFmt
		orderProjOpts.DocumentFormatOverride = docFmt
	}
	var (
		projector *RowFieldProjector
		err       error
	)
	if len(allFields) > 0 {
		projector, err = c.newRowFieldProjectorWithSnapshot(allFields, projOpts, snap, catalog)
		if err != nil {
			return res, nil, err
		}
		defer func() { _ = projector.Close() }()
	}
	var orderProjector *RowFieldProjector
	if len(orderFields) > 0 {
		orderProjector, err = c.newRowFieldProjectorWithSnapshot(orderFields, orderProjOpts, snap, catalog)
		if err != nil {
			return res, nil, err
		}
		defer func() { _ = orderProjector.Close() }()
	}

	// 2. Resolve and project primary entries in bounded chunks at the SAME snapshot.
	primRootName := collectionPrimaryRootName(catalog.meta.Name)
	earlyStopDocs := 0
	if req.Limit > 0 && compiledResidual == nil && len(req.OrderBy) == 0 && rlsCheck == nil {
		if req.Offset >= 0 && req.Offset <= math.MaxInt-req.Limit {
			earlyStopDocs = req.Offset + req.Limit
		}
	}
	enforceRawDocCap := req.IncludeRawDoc && req.MaxRawDocBytes > 0
	visitRawCap := visit != nil && enforceRawDocCap
	chunkCap := indexedRowQueryChunkSize
	if req.ChargeLiveRawBytes != nil || req.RemainingDecodeBytes != nil {
		// Stream one row at a time when sharing a live-byte budget with the
		// caller so unread prefetched rows never compete with row zero or the
		// visitor callback's own retained output/group/lookup budget.
		chunkCap = 1
	}
	if winners.Len() < chunkCap {
		chunkCap = winners.Len()
	}
	if earlyStopDocs > 0 && earlyStopDocs < chunkCap {
		chunkCap = earlyStopDocs
	}
	chunkByteCap := int64(indexedRowVisitChunkMaxBytes)
	if visitRawCap {
		if q := req.MaxRawDocBytes / 4; q < chunkByteCap {
			chunkByteCap = max(int64(1), q)
		}
	}

	slots := make([]ProjectedScalar, len(allFields))
	var orderSlots []ProjectedScalar
	if orderProjector != nil && len(orderFields) > 0 {
		orderSlots = make([]ProjectedScalar, len(orderFields))
		orderKeys = make([][]ProjectedScalar, 0, chunkCap)
	}
	outSlots := make([]int, len(req.ProjectFields))
	for i, f := range req.ProjectFields {
		outSlots[i] = fieldToSlot[f]
	}

	docs := make([]resolvedPrimaryDoc, 0, chunkCap)
	ptrIndices := make([]int, 0, chunkCap)
	var (
		retainedRawBytes int64
		liveChargedBytes int64
		skippedOffset    int
		emitted          int
		totalResolved    int
		groupedEstBytes  int64 = 4096
	)
	chargeLive := func(delta int64) error {
		if req.ChargeLiveRawBytes == nil || delta == 0 {
			return nil
		}
		if err := req.ChargeLiveRawBytes(delta); err != nil {
			return err
		}
		liveChargedBytes += delta
		return nil
	}
	remainingQueryHeadroom := func() (int64, error) {
		rem, remErr := req.RemainingDecodeBytes()
		if remErr != nil {
			return 0, remErr
		}
		if req.ChargeLiveRawBytes == nil {
			rem -= retainedRawBytes
		}
		return rem, nil
	}
	defer func() {
		res.Diagnostics.DocsScanned = int64(totalResolved)
		if req.ChargeLiveRawBytes != nil && liveChargedBytes != 0 {
			_ = req.ChargeLiveRawBytes(-liveChargedBytes)
			liveChargedBytes = 0
		}
	}()

	for idx := 0; idx < len(winners.IDs); {
		if earlyStopDocs > 0 && totalResolved >= earlyStopDocs {
			break
		}
		if req.Limit > 0 && emitted >= req.Limit {
			break
		}
		docs = docs[:0]
		ptrIndices = ptrIndices[:0]
		var chunkRawBytes int64

		for idx < len(winners.IDs) && len(docs) < chunkCap {
			if earlyStopDocs > 0 && totalResolved >= earlyStopDocs {
				break
			}
			if err := ctx.Err(); err != nil {
				return res, nil, err
			}
			id := winners.IDs[idx]
			entry, _, err := collectionGetEntryAtCatalogRoot(snap, catalog, primRootName, id)
			if err != nil {
				if errors.Is(err, tree.ErrKeyNotFound) {
					idx++
					continue
				}
				return res, nil, err
			}
			if entry.Flags&node.FlagTombstone != 0 {
				idx++
				continue
			}
			if (req.EnforceMaxScanDocs || req.MaxScanDocs > 0) && int64(totalResolved) >= req.MaxScanDocs {
				if len(docs) > 0 {
					break
				}
				return res, nil, ErrIndexedScanLimitExceeded
			}
			isPtr := entry.Flags&node.FlagPointer != 0
			if !isPtr {
				actual := int64(len(entry.Value))
				if len(docs) > 0 && chunkRawBytes+actual > chunkByteCap {
					break
				}
				var inlineCharged int64
				if req.ChargeLiveRawBytes != nil && actual > 0 {
					if cErr := chargeLive(actual); cErr != nil {
						return res, nil, cErr
					}
					inlineCharged = actual
				}
				raw := bytes.Clone(entry.Value)
				chunkRawBytes += actual
				docs = append(docs, resolvedPrimaryDoc{
					idIndex:      idx,
					id:           id,
					entry:        entry,
					rawDoc:       raw,
					chargedBytes: inlineCharged,
				})
				totalResolved++
				idx++
				continue
			}
			estBytes := indexedValuePtrEstBytes(entry.ValuePtr)
			batchEst := estBytes
			if batchEst == 0 {
				batchEst = groupedEstBytes
			}
			if len(docs) > 0 && chunkRawBytes+batchEst > chunkByteCap {
				break
			}
			rec := resolvedPrimaryDoc{
				idIndex: idx,
				id:      id,
				entry:   entry,
				isPtr:   true,
			}
			chunkRawBytes += batchEst
			ptrIndices = append(ptrIndices, len(docs))
			docs = append(docs, rec)
			totalResolved++
			idx++
		}

		// 3. Sort all external ValuePtr reads in this bounded window by
		// (FileID, Offset) for sequential/grouped frame reuse.
		cut := len(docs)
		if len(ptrIndices) > 0 {
			effectiveDecodeCap := req.MaxDecodeBytes
			if req.RemainingDecodeBytes != nil {
				rem, remErr := remainingQueryHeadroom()
				if remErr != nil {
					return res, nil, remErr
				}
				if rem <= 0 {
					return res, nil, ErrIndexedRawDocBudgetExceeded
				}
				if effectiveDecodeCap <= 0 || rem < effectiveDecodeCap {
					effectiveDecodeCap = rem
				}
			}
			sort.Slice(ptrIndices, func(i, j int) bool {
				a := docs[ptrIndices[i]].entry.ValuePtr
				b := docs[ptrIndices[j]].entry.ValuePtr
				if a.FileID != b.FileID {
					return a.FileID < b.FileID
				}
				return a.Offset < b.Offset
			})
			var decodedChunkBytes int64
			for i := range docs {
				if !docs[i].isPtr {
					decodedChunkBytes += int64(len(docs[i].rawDoc))
				}
			}
			for _, di := range ptrIndices {
				if di >= cut {
					continue
				}
				if err := ctx.Err(); err != nil {
					return res, nil, err
				}
				ptr := docs[di].entry.ValuePtr
				var val []byte
				var admitScratch func(int64) error
				if page.ValuePtrIsGrouped(ptr) && req.AdmitValueLogScratch != nil {
					admitScratch = req.AdmitValueLogScratch
				}
				if effectiveDecodeCap > 0 || admitScratch != nil {
					val, err = readLegacyValueLogPointerBoundedWithScratch(snap, ptr, nil, effectiveDecodeCap, admitScratch)
					if errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
						if di > 0 {
							if di < cut {
								cut = di
							}
							continue
						}
						return res, nil, ErrIndexedRawDocBudgetExceeded
					}
					if err != nil {
						return res, nil, err
					}
				} else {
					val, err = c.db.ReadValueLogRecordAppend(ptr, nil)
					if err != nil {
						return res, nil, err
					}
				}
				actual := int64(len(val))
				if di > 0 && decodedChunkBytes+actual > chunkByteCap {
					if di < cut {
						cut = di
					}
					continue
				}
				if di == 0 && decodedChunkBytes+actual > chunkByteCap && cut > 1 {
					// Keep the oversized-first-row exception strictly to a
					// singleton chunk by dropping/rewinding any later buffered
					// suffix rows decoded earlier in physical pointer order.
					for j := 1; j < cut; j++ {
						if docs[j].chargedBytes != 0 {
							_ = chargeLive(-docs[j].chargedBytes)
							docs[j].chargedBytes = 0
						}
						docs[j].rawDoc = nil
					}
					cut = 1
					decodedChunkBytes = 0
				}
				docs[di].rawDoc = val
				decodedChunkBytes += actual
				if indexedValuePtrEstBytes(ptr) == 0 && actual > 0 {
					groupedEstBytes = (groupedEstBytes + actual) / 2
					if actual > groupedEstBytes {
						groupedEstBytes = actual
					}
				}
				res.Diagnostics.PointerSortedReads++
			}
		}
		if cut < len(docs) {
			rewindIdx := docs[cut].idIndex
			for j := cut; j < len(docs); j++ {
				if docs[j].chargedBytes != 0 {
					_ = chargeLive(-docs[j].chargedBytes)
					docs[j].chargedBytes = 0
				}
				docs[j].rawDoc = nil
			}
			totalResolved -= len(docs) - cut
			docs = docs[:cut]
			idx = rewindIdx
		}

		// 4. Column reconstruction in strict document-ID order, accounting for
		// retained payload bytes while both retained and reconstructed buffers
		// are live and bounding output against MaxDecodeBytes / live headroom.
		if needsReconstruct && len(docs) > 0 {
			var reconBytes int64
			reconCut := len(docs)
			for i := range docs {
				if err := ctx.Err(); err != nil {
					return res, nil, err
				}
				if docs[i].reconstructed {
					reconBytes += int64(len(docs[i].rawDoc))
					continue
				}
				oldLen := int64(len(docs[i].rawDoc))
				if req.ChargeLiveRawBytes != nil && docs[i].chargedBytes == 0 && oldLen > 0 {
					if cErr := chargeLive(oldLen); cErr != nil {
						return res, nil, cErr
					}
					docs[i].chargedBytes = oldLen
				}
				// Keep MaxDecodeBytes scoped to external value-log reads;
				// bound column reconstruction output by live query headroom,
				// subtracting any uncharged live payloads in docs when
				// ChargeLiveRawBytes is absent.
				var reconCap int64
				if req.RemainingDecodeBytes != nil {
					rem, remErr := remainingQueryHeadroom()
					if remErr != nil {
						return res, nil, remErr
					}
					var unchargedLive int64
					for j := range docs {
						if docs[j].chargedBytes == 0 {
							unchargedLive += int64(len(docs[j].rawDoc))
						}
					}
					avail := rem - unchargedLive
					if avail <= 0 {
						return res, nil, ErrIndexedRawDocBudgetExceeded
					}
					reconCap = avail
				}
				blockDecodeCap := req.MaxDecodeBytes
				if reconCap > 0 && (blockDecodeCap <= 0 || reconCap < blockDecodeCap) {
					blockDecodeCap = reconCap
				}
				reconstructed, err := c.reconstructColumnDocumentAtSnapshotBoundedWithScratch(snap, catalog, docs[i].id, docs[i].rawDoc, reconCap, blockDecodeCap, req.AdmitValueLogScratch)
				if err != nil {
					return res, nil, err
				}
				newLen := int64(len(reconstructed))
				if i > 0 && reconBytes+newLen > chunkByteCap {
					reconCut = i
					break
				}
				oldCharged := docs[i].chargedBytes
				if req.ChargeLiveRawBytes != nil && newLen > 0 {
					if cErr := chargeLive(newLen); cErr != nil {
						return res, nil, cErr
					}
				}
				docs[i].rawDoc = reconstructed
				docs[i].reconstructed = true
				if req.ChargeLiveRawBytes != nil {
					if oldCharged != 0 {
						_ = chargeLive(-oldCharged)
					}
					docs[i].chargedBytes = newLen
				}
				reconBytes += newLen
			}
			if reconCut < len(docs) {
				rewindIdx := docs[reconCut].idIndex
				for j := reconCut; j < len(docs); j++ {
					if docs[j].chargedBytes != 0 {
						_ = chargeLive(-docs[j].chargedBytes)
						docs[j].chargedBytes = 0
					}
					docs[j].rawDoc = nil
				}
				totalResolved -= len(docs) - reconCut
				docs = docs[:reconCut]
				idx = rewindIdx
			}
		}

		if len(docs) == 0 {
			continue
		}
		stop, err := projectResolvedPrimaryDocsChunk(
			docs, req, docFmt, compiledResidual, projector, outSlots, slots, fieldToSlot,
			orderProjector, orderSlots, len(orderFields), rlsCheck, visit,
			&res, &orderKeys, &retainedRawBytes, &skippedOffset, &emitted, chargeLive,
		)
		if err != nil {
			return res, nil, err
		}
		if stop {
			break
		}
	}
	res.Diagnostics.DocsScanned = int64(totalResolved)
	return res, orderKeys, nil
}

func projectResolvedPrimaryDocsChunk(
	docs []resolvedPrimaryDoc,
	req IndexedRowQueryRequest,
	docFmt DocumentFormat,
	compiledResidual *compiledPartialFilter,
	projector *RowFieldProjector,
	outSlots []int,
	slots []ProjectedScalar,
	fieldToSlot map[string]int,
	orderProjector *RowFieldProjector,
	orderSlots []ProjectedScalar,
	numOrderFields int,
	rlsCheck func([]byte, int64) (bool, error),
	visit func(IndexedRowResult) (bool, error),
	res *IndexedRowQueryResult,
	orderKeys *[][]ProjectedScalar,
	retainedRawBytes *int64,
	skippedOffset *int,
	emitted *int,
	chargeLive func(int64) error,
) (bool, error) {
	releaseDoc := func(i int) {
		if docs[i].chargedBytes != 0 {
			_ = chargeLive(-docs[i].chargedBytes)
			docs[i].chargedBytes = 0
		}
		docs[i].rawDoc = nil
	}
	for i := range docs {
		rawDoc := docs[i].rawDoc
		if req.Limit > 0 && *emitted >= req.Limit {
			for j := i; j < len(docs); j++ {
				releaseDoc(j)
			}
			return true, nil
		}
		if rlsCheck != nil {
			// Charge live source bytes before RLS evaluation for all formats,
			// and request materialization headroom ONLY when rawDoc is an
			// encoded TemplateV1 payload that actually requires expansion during
			// RLS evaluation (so an inline JSON/BSON row using the exact last
			// byte of budget is not falsely rejected).
			if req.ChargeLiveRawBytes != nil && docs[i].chargedBytes == 0 {
				sz := int64(len(rawDoc))
				if err := chargeLive(sz); err != nil {
					releaseDoc(i)
					return false, err
				}
				docs[i].chargedBytes = sz
			}
			var rlsMatCap int64
			if hasTemplateV1Magic(rawDoc, templateV1StoredMagic) || hasTemplateV1Magic(rawDoc, templateV1InputMagic) {
				// Keep MaxDecodeBytes strictly on external value-log reads;
				// bound TemplateV1 RLS expansion only by live headroom.
				if req.RemainingDecodeBytes != nil {
					rem, remErr := req.RemainingDecodeBytes()
					if remErr != nil {
						releaseDoc(i)
						return false, remErr
					}
					if docs[i].chargedBytes == 0 {
						rem -= int64(len(rawDoc))
					}
					if rem <= 0 {
						releaseDoc(i)
						return false, ErrIndexedRawDocBudgetExceeded
					}
					rlsMatCap = rem
				}
			}
			allowed, err := rlsCheck(rawDoc, rlsMatCap)
			if err != nil {
				releaseDoc(i)
				return false, err
			}
			if !allowed {
				releaseDoc(i)
				continue
			}
		}
		res.Diagnostics.RowsFetched++
		if projector != nil {
			if _, err := projector.Extract(rawDoc, slots); err != nil {
				releaseDoc(i)
				return false, err
			}
			if compiledResidual != nil {
				matched, needsFallback := compiledResidual.matchesProjectedSlots(slots, fieldToSlot)
				if needsFallback {
					var resolver templateV1Resolver
					if projector.shared != nil {
						if projector.shared.nativeRead != nil {
							resolver = projector.shared.nativeRead.templateResolver(func(uint64) error { return nil })
						} else {
							resolver = projector.shared.templateResolver
						}
					}
					var err error
					matched, err = compiledResidual.matchesDocumentBytes(rawDoc, projector.format, resolver)
					if err != nil {
						releaseDoc(i)
						return false, err
					}
				}
				if !matched {
					releaseDoc(i)
					continue
				}
			}
		}
		if visit == nil && req.Offset > 0 && *skippedOffset < req.Offset {
			*skippedOffset++
			releaseDoc(i)
			continue
		}
		rowVals := make([]ProjectedScalar, len(outSlots))
		for oi, slotIdx := range outSlots {
			sv := slots[slotIdx]
			if visit == nil && (sv.Kind == ProjectedScalarString || sv.Kind == ProjectedScalarBytes) && len(sv.Bytes) > 0 {
				sv.Bytes = bytes.Clone(sv.Bytes)
			}
			rowVals[oi] = sv
		}
		if orderProjector != nil && numOrderFields > 0 {
			if _, err := orderProjector.Extract(rawDoc, orderSlots); err != nil {
				releaseDoc(i)
				return false, err
			}
			k := make([]ProjectedScalar, numOrderFields)
			for oi := 0; oi < numOrderFields; oi++ {
				sv := orderSlots[oi]
				if (sv.Kind == ProjectedScalarString || sv.Kind == ProjectedScalarBytes) && len(sv.Bytes) > 0 {
					sv.Bytes = bytes.Clone(sv.Bytes)
				}
				k[oi] = sv
			}
			*orderKeys = append(*orderKeys, k)
		}
		if visit != nil {
			if req.IncludeRawDoc && req.MaxRawDocBytes > 0 && int64(len(rawDoc)) > req.MaxRawDocBytes {
				releaseDoc(i)
				return false, ErrIndexedRawDocBudgetExceeded
			}
			if req.ChargeLiveRawBytes != nil && docs[i].chargedBytes == 0 {
				sz := int64(len(rawDoc))
				if err := chargeLive(sz); err != nil {
					releaseDoc(i)
					return false, err
				}
				docs[i].chargedBytes = sz
			}
			row := IndexedRowResult{
				ID:     docs[i].id,
				Values: rowVals,
			}
			includeStructuredRaw := false
			if !req.IncludeRawDoc && req.IncludeRawDocOnStructured {
				for _, sv := range rowVals {
					if sv.Kind == ProjectedScalarOther {
						includeStructuredRaw = true
						break
					}
				}
			}
			if req.IncludeRawDoc || includeStructuredRaw {
				row.RawDoc = rawDoc
				row.DocFormat = docFmt
			}
			keepGoing, err := visit(row)
			releaseDoc(i)
			if err != nil {
				return false, err
			}
			*emitted++
			if !keepGoing {
				for j := i + 1; j < len(docs); j++ {
					releaseDoc(j)
				}
				return true, nil
			}
			continue
		}
		row := IndexedRowResult{
			ID:     bytes.Clone(docs[i].id),
			Values: rowVals,
		}
		if req.IncludeRawDoc {
			sz := int64(len(rawDoc))
			if req.MaxRawDocBytes > 0 && *retainedRawBytes+sz > req.MaxRawDocBytes {
				releaseDoc(i)
				return false, ErrIndexedRawDocBudgetExceeded
			}
			if req.ChargeLiveRawBytes != nil {
				delta := sz - docs[i].chargedBytes
				if delta != 0 {
					if cErr := chargeLive(delta); cErr != nil {
						releaseDoc(i)
						return false, cErr
					}
				}
				// Transfer live charge ownership to res.Rows; liveChargedBytes
				// retains the charge until the query's deferred cleanup.
				docs[i].chargedBytes = 0
				docs[i].rawDoc = nil
			}
			*retainedRawBytes += sz
			// Transfer already-owned payload directly into row without cloning.
			row.RawDoc = rawDoc
			row.DocFormat = docFmt
		}
		releaseDoc(i)
		res.Rows = append(res.Rows, row)
		*emitted++
	}
	return false, nil
}

func partialFilterToScalarFilterExpr(compiled *compiledPartialFilter) (*ScalarFilterExpr, error) {
	if compiled == nil || len(compiled.conditions) == 0 {
		return nil, nil
	}
	convertScalar := func(v partialScalarValue) (ProjectedScalar, error) {
		switch v.kind {
		case partialScalarNull:
			return ScalarNull(), nil
		case partialScalarBool:
			return ScalarBool(v.b), nil
		case partialScalarInt64:
			return ScalarInt64(v.i64), nil
		case partialScalarFloat64:
			return ScalarFloat64(v.f64), nil
		case partialScalarString:
			return ScalarString(v.str), nil
		default:
			return ProjectedScalar{}, fmt.Errorf("collections: unsupported residual scalar kind %d", v.kind)
		}
	}
	children := make([]ScalarFilterExpr, 0, len(compiled.conditions))
	for _, cond := range compiled.conditions {
		switch cond.op {
		case IndexPartialOpExists:
			children = append(children, FilterExists(cond.field, cond.value.b))
		case IndexPartialOpIsNull:
			if cond.value.b {
				children = append(children, FilterOr(
					FilterExists(cond.field, false),
					FilterLeaf(cond.field, ScalarFilterOpEq, ScalarNull()),
				))
			} else {
				children = append(children, FilterAnd(
					FilterExists(cond.field, true),
					FilterLeaf(cond.field, ScalarFilterOpNe, ScalarNull()),
				))
			}
		case IndexPartialOpIn:
			vals := make([]ProjectedScalar, len(cond.values))
			for i, v := range cond.values {
				sv, err := convertScalar(v)
				if err != nil {
					return nil, err
				}
				vals[i] = sv
			}
			children = append(children, FilterIn(cond.field, vals...))
		default:
			var op ScalarFilterOp
			switch cond.op {
			case IndexPartialOpEq:
				op = ScalarFilterOpEq
			case IndexPartialOpNe:
				op = ScalarFilterOpNe
			case IndexPartialOpGt:
				op = ScalarFilterOpGt
			case IndexPartialOpGte:
				op = ScalarFilterOpGte
			case IndexPartialOpLt:
				op = ScalarFilterOpLt
			case IndexPartialOpLte:
				op = ScalarFilterOpLte
			default:
				return nil, fmt.Errorf("collections: unsupported residual filter op %q", cond.op)
			}
			sv, err := convertScalar(cond.value)
			if err != nil {
				return nil, err
			}
			children = append(children, FilterLeaf(cond.field, op, sv))
		}
	}
	if len(children) == 1 {
		return &children[0], nil
	}
	expr := FilterAnd(children...)
	return &expr, nil
}

func (c *Collection) queryRowsWithIndexesLateMaterialized(ctx context.Context, req IndexedRowQueryRequest) (IndexedRowQueryResult, error) {
	var filterExpr *ScalarFilterExpr
	if req.ResidualFilter != nil {
		compiled, err := compilePartialFilter(req.ResidualFilter)
		if err != nil {
			return IndexedRowQueryResult{}, fmt.Errorf("collections: invalid residual filter: %w", err)
		}
		filterExpr, err = partialFilterToScalarFilterExpr(compiled)
		if err != nil {
			return IndexedRowQueryResult{}, err
		}
	}
	lmRes, err := c.QueryLateMaterialized(ctx, LateMaterializedQueryRequest{
		IndexPredicates: req.Predicates,
		IndexCombinator: req.Combinator,
		Filter:          filterExpr,
		OrderBy:         req.OrderBy,
		Offset:          req.Offset,
		Limit:           req.Limit,
		ProjectFields:   req.ProjectFields,
	})
	if err != nil {
		return IndexedRowQueryResult{}, err
	}
	out := IndexedRowQueryResult{
		Rows: make([]IndexedRowResult, len(lmRes.Rows)),
		Diagnostics: IndexedRowQueryDiagnostics{
			IndexCandidates:    lmRes.Stats.IndexCandidates,
			IntersectedDocs:    lmRes.Stats.RowsExamined,
			RowsFetched:        int64(len(lmRes.Rows)),
			PointerSortedReads: lmRes.Stats.PointerSortedReads,
		},
	}
	for i, r := range lmRes.Rows {
		out.Rows[i] = IndexedRowResult{
			ID:     r.ID,
			Values: r.Values,
		}
	}
	return out, nil
}

func (c *Collection) queryRowsWithIndexesResidualOrdered(ctx context.Context, req IndexedRowQueryRequest, rlsCheck func([]byte, int64) (bool, error)) (IndexedRowQueryResult, error) {
	if c == nil {
		return IndexedRowQueryResult{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return IndexedRowQueryResult{}, err
	}
	if len(req.Predicates) == 0 {
		return IndexedRowQueryResult{}, errors.New("collections: QueryRowsWithIndexes requires at least one predicate")
	}
	for _, spec := range req.OrderBy {
		if strings.TrimSpace(spec.Field) == "" {
			return IndexedRowQueryResult{}, errors.New("collections: OrderBy field cannot be empty")
		}
	}
	combinator := req.Combinator
	if combinator == "" {
		combinator = IndexedPredicateAnd
	}
	if combinator != IndexedPredicateAnd && combinator != IndexedPredicateOr {
		return IndexedRowQueryResult{}, fmt.Errorf("collections: unsupported indexed predicate combinator %q", combinator)
	}
	var compiledResidual *compiledPartialFilter
	if req.ResidualFilter != nil {
		var err error
		compiledResidual, err = compilePartialFilter(req.ResidualFilter)
		if err != nil {
			return IndexedRowQueryResult{}, err
		}
	}
	allFields := make([]string, 0, len(req.ProjectFields))
	fieldToSlot := make(map[string]int, len(req.ProjectFields))
	for _, f := range req.ProjectFields {
		if _, exists := fieldToSlot[f]; !exists {
			fieldToSlot[f] = len(allFields)
			allFields = append(allFields, f)
		}
	}
	if compiledResidual != nil {
		for _, cond := range compiledResidual.conditions {
			if _, exists := fieldToSlot[cond.field]; !exists {
				fieldToSlot[cond.field] = len(allFields)
				allFields = append(allFields, cond.field)
			}
		}
	}
	orderFields := make([]string, len(req.OrderBy))
	for i, spec := range req.OrderBy {
		orderFields[i] = spec.Field
	}
	// When no OrderBy sorting is requested, index order already suffices: pass
	// Offset and Limit straight through so skipped rows never retain RawDoc or
	// count against MaxRawDocBytes.
	if len(req.OrderBy) == 0 {
		inner := req
		inner.OrderBy = nil
		res, _, err := c.queryRowsWithIndexesWithOrder(ctx, inner, combinator, compiledResidual, allFields, fieldToSlot, nil, rlsCheck)
		if err != nil {
			return IndexedRowQueryResult{}, err
		}
		return res, nil
	}

	// When OrderBy requires sorting and IncludeRawDoc is requested, select the
	// winning page on a single pinned read view WITHOUT retaining RawDocs for
	// rows outside the page, then materialize RawDoc only for the winning page.
	if req.IncludeRawDoc {
		view, err := c.OpenCollectionReadViewContext(ctx)
		if err != nil {
			return IndexedRowQueryResult{}, err
		}
		defer func() { _ = view.Close() }()
		inner := req
		inner.OrderBy = nil
		inner.Offset = 0
		inner.Limit = 0
		inner.IncludeRawDoc = false
		inner.MaxRawDocBytes = 0
		var (
			res  IndexedRowQueryResult
			keys [][]ProjectedScalar
		)
		if view.nativeRead != nil {
			if view.closed {
				return IndexedRowQueryResult{}, backenddb.ErrClosed
			}
			res, keys, err = c.queryNativeReadRowsWithIndexes(ctx, view.nativeRead, inner, combinator, compiledResidual, allFields, fieldToSlot, orderFields, rlsCheck, nil)
		} else {
			if err := view.validateOpen(); err != nil {
				return IndexedRowQueryResult{}, err
			}
			endForegroundRead := view.beginForegroundRead()
			res, keys, err = c.queryLegacySnapshotRowsWithIndexes(ctx, view.snapshot, view.catalog, nil, nil, inner, combinator, compiledResidual, allFields, fieldToSlot, orderFields, rlsCheck, nil)
			endForegroundRead()
		}
		if err != nil {
			return IndexedRowQueryResult{}, err
		}
		if len(res.Rows) > 1 {
			order := make([]int, len(res.Rows))
			for i := range order {
				order[i] = i
			}
			sort.Slice(order, func(i, j int) bool {
				ai, aj := order[i], order[j]
				return compareTopKKeysAndID(keys[ai], res.Rows[ai].ID, keys[aj], res.Rows[aj].ID, req.OrderBy) < 0
			})
			sorted := make([]IndexedRowResult, len(res.Rows))
			for i, idx := range order {
				sorted[i] = res.Rows[idx]
			}
			res.Rows = sorted
		}
		if req.Offset >= len(res.Rows) {
			res.Rows = nil
			return res, nil
		}
		take := len(res.Rows) - req.Offset
		if req.Limit > 0 && req.Limit < take {
			take = req.Limit
		}
		page := make([]IndexedRowResult, 0, take)
		var viewMeta CollectionMeta
		if view.nativeRead != nil {
			viewMeta = view.nativeRead.meta
		} else if view.catalog != nil {
			viewMeta = view.catalog.meta
		}
		reconstructedJSON := columnStoreCanReconstructDocument(viewMeta)
		var pageRawBytes int64
		var orderedLiveCharged int64
		var orderedChargeLive func(int64) error
		if req.ChargeLiveRawBytes != nil {
			orderedChargeLive = func(delta int64) error {
				if delta == 0 {
					return nil
				}
				if err := req.ChargeLiveRawBytes(delta); err != nil {
					return err
				}
				orderedLiveCharged += delta
				return nil
			}
			defer func() {
				if orderedLiveCharged != 0 {
					_ = req.ChargeLiveRawBytes(-orderedLiveCharged)
					orderedLiveCharged = 0
				}
			}()
		}
		for _, candidate := range res.Rows[req.Offset : req.Offset+take] {
			if err := ctx.Err(); err != nil {
				return IndexedRowQueryResult{}, err
			}
			maxExtDecodeCap := req.MaxDecodeBytes
			var maxReconstructCap int64
			var inlinePageCap int64
			if req.MaxRawDocBytes > 0 {
				pageRem := req.MaxRawDocBytes - pageRawBytes
				if pageRem <= 0 {
					return IndexedRowQueryResult{}, ErrIndexedRawDocBudgetExceeded
				}
				// Keep stored-value decode admission separate from the returned-page
				// budget when column reconstruction is enabled (a stored semantic-stream
				// locator can be larger than the reconstructed JSON returned in RawDoc),
				// while bounding the reconstructed output itself by pageRem.
				if reconstructedJSON {
					maxReconstructCap = pageRem
				} else {
					if maxExtDecodeCap <= 0 || pageRem < maxExtDecodeCap {
						maxExtDecodeCap = pageRem
					}
					inlinePageCap = pageRem
				}
			}
			var remLiveHeadroom func() (int64, error)
			if req.RemainingDecodeBytes != nil {
				remLiveHeadroom = func() (int64, error) {
					rem, remErr := req.RemainingDecodeBytes()
					if remErr != nil {
						return 0, remErr
					}
					// Earlier winners remain live in page; subtract their retained bytes
					// (when not already reflected in orderedLiveCharged) before admitting
					// the next external read or reconstruction.
					if orderedChargeLive == nil {
						return rem - pageRawBytes, nil
					}
					return rem, nil
				}
			}
			var remInlineCap func() (int64, error)
			if reconstructedJSON {
				// For column reconstruction, check live headroom BEFORE copying
				// persisted inline retained payloads while keeping maxReconstructCap
				// (pageRem) separate for the reconstructed JSON output.
				remInlineCap = remLiveHeadroom
			} else if inlinePageCap > 0 {
				// Enforce remaining page budget on plain inline winners BEFORE
				// copying without invoking req.RemainingDecodeBytes (which is
				// scoped to external value-log decodes); live-memory admission
				// for inline winners is enforced via admitInline (orderedChargeLive).
				pageCap := inlinePageCap
				remInlineCap = func() (int64, error) {
					return pageCap, nil
				}
			}
			var preChargedInline int64
			var admitInline func(int64) error
			if !reconstructedJSON && orderedChargeLive != nil {
				admitInline = func(n int64) error {
					if cErr := orderedChargeLive(n); cErr != nil {
						return cErr
					}
					preChargedInline = n
					return nil
				}
			}
			// Pass 1 already authorized every candidate row on this exact pinned
			// snapshot using rlsCheck; do not re-run stateful RLS predicates after
			// OFFSET/LIMIT. Keep external decode caps, live overlapping-buffer
			// headroom, and returned-page MaxRawDocBytes separate; admit inline
			// winners strictly before copying their raw bytes outside read locks.
			raw, fmtDoc, found, gErr := view.getIntoWithFormatUncheckedBoundedWithInlineAdmit(candidate.ID, nil, maxExtDecodeCap, remLiveHeadroom, remInlineCap, maxReconstructCap, orderedChargeLive, admitInline, req.AdmitValueLogScratch)
			if gErr != nil {
				if preChargedInline != 0 {
					_ = orderedChargeLive(-preChargedInline)
				}
				return IndexedRowQueryResult{}, gErr
			}
			if !found {
				if preChargedInline != 0 {
					_ = orderedChargeLive(-preChargedInline)
				}
				continue
			}
			rowLen := int64(len(raw))
			if orderedChargeLive != nil {
				if delta := rowLen - preChargedInline; delta != 0 {
					if cErr := orderedChargeLive(delta); cErr != nil {
						return IndexedRowQueryResult{}, cErr
					}
				}
			}
			pageRawBytes += rowLen
			if req.MaxRawDocBytes > 0 && pageRawBytes > req.MaxRawDocBytes {
				return IndexedRowQueryResult{}, ErrIndexedRawDocBudgetExceeded
			}
			if reconstructedJSON {
				fmtDoc = DocumentFormatJSON
			} else {
				fmtDoc = normalizedDocumentFormat(fmtDoc)
			}
			candidate.RawDoc = raw
			candidate.DocFormat = fmtDoc
			page = append(page, candidate)
		}
		if err := ctx.Err(); err != nil {
			return IndexedRowQueryResult{}, err
		}
		res.Rows = page
		return res, nil
	}

	inner := req
	inner.OrderBy = nil
	inner.Offset = 0
	inner.Limit = 0
	res, keys, err := c.queryRowsWithIndexesWithOrder(ctx, inner, combinator, compiledResidual, allFields, fieldToSlot, orderFields, rlsCheck)
	if err != nil {
		return IndexedRowQueryResult{}, err
	}
	if len(res.Rows) > 1 {
		order := make([]int, len(res.Rows))
		for i := range order {
			order[i] = i
		}
		sort.Slice(order, func(i, j int) bool {
			ai, aj := order[i], order[j]
			return compareTopKKeysAndID(keys[ai], res.Rows[ai].ID, keys[aj], res.Rows[aj].ID, req.OrderBy) < 0
		})
		sorted := make([]IndexedRowResult, len(res.Rows))
		for i, idx := range order {
			sorted[i] = res.Rows[idx]
		}
		res.Rows = sorted
	}
	if req.Offset >= len(res.Rows) {
		res.Rows = nil
	} else {
		take := len(res.Rows) - req.Offset
		if req.Limit > 0 && req.Limit < take {
			take = req.Limit
		}
		page := make([]IndexedRowResult, take)
		copy(page, res.Rows[req.Offset:req.Offset+take])
		res.Rows = page
	}
	return res, nil
}
