package collections

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"go.mongodb.org/mongo-driver/v2/bson"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/txnhistory"
)

// A row owns its first captured document, latest staged document and optional
// scalar state for that latest document. Nil documents denote absence. This
// same finite reduction is used by foreground and replay; it owns no engine/root,
// publication authority or callback.
type nativeJSONRow struct {
	id, opening, current []byte
	// This immutable encoded scalar state belongs to current, under this row's
	// captured schema and original stage receipt. Replay/array rows leave it nil.
	currentState orderedDocumentIndexState
	// currentExclusive reports that current is backed by a freshly allocated
	// buffer exclusively owned by this transaction (never borrowed from an
	// immutable memtable entry or already aliased by a staged WAL member).
	currentExclusive bool
	// modified reports that this row was mutated in-place by a primary-only
	// BSON $set update in this transaction, allowing commit finalization to
	// skip missing, unmatched, and unchanged rows.
	modified bool
}
type nativeJSONRows struct {
	rows       []nativeJSONRow
	inlineRows [8]nativeJSONRow
}

func (p *nativeJSONRows) find(id []byte) *nativeJSONRow {
	i := len(p.rows)
	if i > 0 && bytes.Compare(p.rows[i-1].id, id) >= 0 {
		i = sort.Search(i, func(j int) bool { return bytes.Compare(p.rows[j].id, id) >= 0 })
	}
	if i < len(p.rows) && bytes.Equal(p.rows[i].id, id) {
		return &p.rows[i]
	}
	return nil
}
func (p *nativeJSONRows) touch(id []byte, read func([]byte) ([]byte, error), admit func(uint64) error) (*nativeJSONRow, error) {
	if row := p.find(id); row != nil {
		return row, nil
	}
	value, err := read(id)
	if errors.Is(err, tree.ErrKeyNotFound) {
		value = nil
	} else if err != nil {
		return nil, err
	}
	return p.insertTouched(id, value, admit)
}

func (p *nativeJSONRows) insertTouched(id, value []byte, admit func(uint64) error) (*nativeJSONRow, error) {
	return p.insertTouchedOwnedValue(id, value, false, admit)
}

func (p *nativeJSONRows) insertTouchedOwnedValue(id, value []byte, valueOwnedAndAdmitted bool, admit func(uint64) error) (*nativeJSONRow, error) {
	return p.insertTouchedOwned(id, value, false, valueOwnedAndAdmitted, admit)
}

func (p *nativeJSONRows) insertTouchedOwned(id, value []byte, idOwnedAndAdmitted, valueOwnedAndAdmitted bool, admit func(uint64) error) (*nativeJSONRow, error) {
	return p.insertTouchedOwnedCore(id, value, idOwnedAndAdmitted, valueOwnedAndAdmitted, admit, nil, nil)
}

func (p *nativeJSONRows) insertTouchedOwnedWithTxn(t *NativeJSONTxn, g *nativeJSONTxnBinding, id, value []byte, idOwnedAndAdmitted, valueOwnedAndAdmitted bool) (*nativeJSONRow, error) {
	return p.insertTouchedOwnedCore(id, value, idOwnedAndAdmitted, valueOwnedAndAdmitted, nil, t, g)
}

func (p *nativeJSONRows) insertTouchedOwnedCore(id, value []byte, idOwnedAndAdmitted, valueOwnedAndAdmitted bool, admit func(uint64) error, txn *NativeJSONTxn, g *nativeJSONTxnBinding) (*nativeJSONRow, error) {
	var charge uint64
	if !idOwnedAndAdmitted {
		charge = memtable.COWAllocationCharge(uint64(len(id)))
	}
	if !(valueOwnedAndAdmitted && value != nil) {
		valCharge := memtable.COWAllocationCharge(uint64(len(value)))
		if valCharge > ^uint64(0)-charge {
			return nil, memtable.ErrCOWCapacity
		}
		charge += valCharge
	}
	growCapacity := 0
	useInline := false
	if len(p.rows) == cap(p.rows) {
		if cap(p.rows) == 0 {
			useInline = true
		} else {
			growCapacity = 2 * cap(p.rows)
			if growCapacity < 0 || uint64(growCapacity) > ^uint64(0)/uint64(unsafe.Sizeof(nativeJSONRow{})) {
				return nil, memtable.ErrCOWCapacity
			}
			growCharge := memtable.COWAllocationCharge(uint64(growCapacity) * uint64(unsafe.Sizeof(nativeJSONRow{})))
			if growCharge > ^uint64(0)-charge {
				return nil, memtable.ErrCOWCapacity
			}
			charge += growCharge
		}
	}
	if charge != 0 {
		var err error
		if txn != nil {
			err = txn.admitStage(g, charge)
		} else {
			err = admit(charge)
		}
		if err != nil {
			return nil, err
		}
	}
	if useInline {
		p.rows = p.inlineRows[:0]
	} else if growCapacity != 0 {
		var next []nativeJSONRow
		if txn != nil && txn.pooled {
			next = txn.allocBatchRows(growCapacity)[:len(p.rows):growCapacity]
		} else {
			next = make([]nativeJSONRow, len(p.rows), growCapacity)
		}
		copy(next, p.rows)
		p.rows = next
	}
	i := len(p.rows)
	if i > 0 && bytes.Compare(p.rows[i-1].id, id) >= 0 {
		i = sort.Search(i, func(j int) bool { return bytes.Compare(p.rows[j].id, id) >= 0 })
	}
	p.rows = append(p.rows, nativeJSONRow{})
	copy(p.rows[i+1:], p.rows[i:])
	var owned []byte
	var exclusive bool
	if valueOwnedAndAdmitted && value != nil {
		owned = value
	} else {
		owned = bytes.Clone(value)
		exclusive = owned != nil
	}
	ownedID := id
	if !idOwnedAndAdmitted {
		ownedID = bytes.Clone(id)
	}
	p.rows[i] = nativeJSONRow{id: ownedID, opening: owned, current: owned, currentExclusive: exclusive}
	return &p.rows[i], nil
}

// nativeJSONFinalRows is the maintained pure old/new-effect boundary. It is
// independent of command kind: inserts have no old state, deletes no new state.
func nativeJSONFinalRows(name string, meta CollectionMeta, rows *nativeJSONRows, admit func(uint64) error, prepareScratch func([]byte) error) (*directBufferedInsertPlan, []preparedBatchUpdate, []indexRuntime, error) {
	return nativeJSONFinalRowsWithMode(name, meta, rows, admit, prepareScratch, updateBatchModeAny)
}

func nativeJSONFinalRowsWithMode(name string, meta CollectionMeta, rows *nativeJSONRows, admit func(uint64) error, prepareScratch func([]byte) error, mode updateBatchMode) (*directBufferedInsertPlan, []preparedBatchUpdate, []indexRuntime, error) {
	return nativeJSONFinalRowsResolved(name, meta, rows, admit, prepareScratch, mode, nil)
}

type nativeJSONResolvedFinalRows struct {
	valid    bool
	options  collectionOptions
	changed  []preparedBatchUpdate
	runtimes []indexRuntime
}

func nativeJSONFinalRowsResolved(name string, meta CollectionMeta, rows *nativeJSONRows, admit func(uint64) error, prepareScratch func([]byte) error, mode updateBatchMode, resolver templateV1Resolver) (*directBufferedInsertPlan, []preparedBatchUpdate, []indexRuntime, error) {
	return nativeJSONFinalRowsResolvedWithSchema(name, nil, meta, rows, admit, prepareScratch, mode, resolver)
}

type resolveIndexScratch struct {
	buf []byte
}

var resolveIndexScratchPool = sync.Pool{
	New: func() any {
		return &resolveIndexScratch{}
	},
}

func nativeJSONFinalRowsResolvedWithSchema(name string, schema *nativeSchemaState, meta CollectionMeta, rows *nativeJSONRows, admit func(uint64) error, prepareScratch func([]byte) error, mode updateBatchMode, resolver templateV1Resolver) (*directBufferedInsertPlan, []preparedBatchUpdate, []indexRuntime, error) {
	return nativeJSONFinalRowsResolvedWithSchemaAndTxn(name, schema, meta, rows, admit, prepareScratch, mode, resolver, nil)
}

func nativeJSONFinalRowsResolvedWithSchemaAndTxn(name string, schema *nativeSchemaState, meta CollectionMeta, rows *nativeJSONRows, admit func(uint64) error, prepareScratch func([]byte) error, mode updateBatchMode, resolver templateV1Resolver, txn *NativeJSONTxn) (*directBufferedInsertPlan, []preparedBatchUpdate, []indexRuntime, error) {
	opts, changed, runtimes, err := resolveNativeJSONFinalRowsWithSchemaAndTxn(name, schema, meta, rows, admit, prepareScratch, mode, resolver, txn)
	if err != nil {
		return nil, nil, nil, err
	}
	if mode == updateBatchModeNoSecondaryUniqueIndexChanges {
		return nil, changed, runtimes, nil
	}
	plan, err := finishNativeJSONFinalRowsPlanWithSchema(name, schema, opts, runtimes, changed, admit)
	return plan, changed, runtimes, err
}

func nativeJSONFinalRowsResolvedWithSchemaAndTxnPooled(name string, schema *nativeSchemaState, meta CollectionMeta, rows *nativeJSONRows, admit func(uint64) error, prepareScratch func([]byte) error, mode updateBatchMode, resolver templateV1Resolver, txn *NativeJSONTxn) (*directBufferedInsertPlan, nativeCRUDPlanPoolHandle, []preparedBatchUpdate, []indexRuntime, error) {
	opts, changed, runtimes, err := resolveNativeJSONFinalRowsWithSchemaAndTxn(name, schema, meta, rows, admit, prepareScratch, mode, resolver, txn)
	if err != nil {
		return nil, nativeCRUDPlanPoolHandle{}, nil, nil, err
	}
	if mode == updateBatchModeNoSecondaryUniqueIndexChanges {
		return nil, nativeCRUDPlanPoolHandle{}, changed, runtimes, nil
	}
	plan, handle, err := finishNativeJSONFinalRowsPlanWithSchemaPooled(name, schema, opts, runtimes, changed, admit)
	return plan, handle, changed, runtimes, err
}

func resolveNativeJSONFinalRows(name string, meta CollectionMeta, rows *nativeJSONRows, admit func(uint64) error, prepareScratch func([]byte) error, mode updateBatchMode, resolver templateV1Resolver) (collectionOptions, []preparedBatchUpdate, []indexRuntime, error) {
	return resolveNativeJSONFinalRowsWithSchemaAndTxn(name, nil, meta, rows, admit, prepareScratch, mode, resolver, nil)
}

func resolveNativeJSONFinalRowsWithSchema(name string, schema *nativeSchemaState, meta CollectionMeta, rows *nativeJSONRows, admit func(uint64) error, prepareScratch func([]byte) error, mode updateBatchMode, resolver templateV1Resolver) (collectionOptions, []preparedBatchUpdate, []indexRuntime, error) {
	return resolveNativeJSONFinalRowsWithSchemaAndTxn(name, schema, meta, rows, admit, prepareScratch, mode, resolver, nil)
}

func resolveNativeJSONFinalRowsWithSchemaAndTxn(name string, schema *nativeSchemaState, meta CollectionMeta, rows *nativeJSONRows, admit func(uint64) error, prepareScratch func([]byte) error, mode updateBatchMode, resolver templateV1Resolver, txn *NativeJSONTxn) (collectionOptions, []preparedBatchUpdate, []indexRuntime, error) {
	// Runtime descriptors are allocated before per-row parsing unless reused
	// from the immutable schema state; admit them first when allocating.
	headerCharge, err := nativeJSONIndexedPlanCharge(meta, nil, nil)
	if err != nil {
		return collectionOptions{}, nil, nil, err
	}
	cachedPlanner := schema != nil && schema.plannerOK && schema.meta != nil && schema.meta.Name == meta.Name
	if !cachedPlanner {
		if err = admit(headerCharge); err != nil {
			return collectionOptions{}, nil, nil, err
		}
	}
	planner, err := nativeJSONInsertPlannerForSchema(schema, meta)
	if err != nil {
		return collectionOptions{}, nil, nil, err
	}
	planner.options.templateResolver = resolver
	runtimes, err := planner.indexRuntimes()
	if err != nil {
		return collectionOptions{}, nil, nil, err
	}
	// One maintained arena owns every retained old/new state. Multi-value
	// extraction keeps its own normalized reference slices; reserve those
	// retained slices before the original parser allocates them.
	var (
		totalCharge uint64
		bytesCap    int
		stateCount  int
		maxDocument int
	)
	if cachedPlanner {
		totalCharge = headerCharge
	}
	addArrayCharge := func(count int, size uint64) bool {
		if count < 0 || size == 0 || uint64(count) > ^uint64(0)/size {
			return false
		}
		n := memtable.COWAllocationCharge(uint64(count) * size)
		if n > ^uint64(0)-totalCharge {
			return false
		}
		totalCharge += n
		return true
	}
	if !addArrayCharge(len(rows.rows), uint64(unsafe.Sizeof(preparedBatchUpdate{}))) {
		return collectionOptions{}, nil, nil, memtable.ErrCOWCapacity
	}
	if len(runtimes) != 0 {
		for _, row := range rows.rows {
			for position, doc := range [2][]byte{row.opening, row.current} {
				if doc == nil || (position == 1 && row.currentState != nil) {
					continue
				}
				capacity, err := nativeJSONDocumentEncodedCapacity(doc, meta)
				if err != nil || capacity > int(^uint(0)>>1)-bytesCap || len(runtimes) > int(^uint(0)>>1)-stateCount {
					return collectionOptions{}, nil, nil, memtable.ErrCOWCapacity
				}
				bytesCap += capacity
				stateCount += len(runtimes)
				source, scalar := nativeJSONIndexedDocumentSource(doc, meta)
				for _, index := range meta.Indexes {
					if !scalar && (index.MultiKey || meta.Options.AllowArrayValuesInIndex) {
						// Every array value occupies at least one source byte.
						// The maintained parser allocates a reference for every
						// input element before sorting/deduplicating it.
						if !addArrayCharge(len(doc), uint64(unsafe.Sizeof([]byte{}))) {
							return collectionOptions{}, nil, nil, memtable.ErrCOWCapacity
						}
					}
				}
				maxDocument = max(maxDocument, source)
			}
		}
	}
	if maxDocument > int(^uint(0)>>1)-bytesCap {
		return collectionOptions{}, nil, nil, memtable.ErrCOWCapacity
	}
	// Compare one combined backing against separate retained + pooled scratch
	// backings and keep whichever admits for strictly fewer rounded COW bytes.
	useCombinedBuf := false
	if bytesCap > 0 && maxDocument > 0 {
		combinedCharge := memtable.COWAllocationCharge(uint64(bytesCap + maxDocument))
		bytesCharge := memtable.COWAllocationCharge(uint64(bytesCap))
		scratchCharge := memtable.COWAllocationCharge(uint64(maxDocument))
		if bytesCharge > ^uint64(0)-scratchCharge || combinedCharge < bytesCharge+scratchCharge {
			useCombinedBuf = true
		}
	}
	if useCombinedBuf {
		if !addArrayCharge(bytesCap+maxDocument, 1) {
			return collectionOptions{}, nil, nil, memtable.ErrCOWCapacity
		}
	} else if !addArrayCharge(bytesCap, 1) || !addArrayCharge(maxDocument, 1) {
		return collectionOptions{}, nil, nil, memtable.ErrCOWCapacity
	}
	if !addArrayCharge(stateCount, uint64(unsafe.Sizeof([][]byte{}))) ||
		!addArrayCharge(stateCount, uint64(unsafe.Sizeof([]byte{}))) {
		return collectionOptions{}, nil, nil, memtable.ErrCOWCapacity
	}
	if totalCharge != 0 {
		if err = admit(totalCharge); err != nil {
			return collectionOptions{}, nil, nil, err
		}
	}
	var (
		byteBuf    []byte
		scratchBox *resolveIndexScratch
		scratchBuf []byte
	)
	if useCombinedBuf {
		combined := make([]byte, 0, bytesCap+maxDocument)
		byteBuf = combined[:0:bytesCap]
		scratchBuf = combined[bytesCap : bytesCap : bytesCap+maxDocument]
	} else {
		if bytesCap > 0 {
			byteBuf = make([]byte, 0, bytesCap)
		}
		if maxDocument > 0 {
			scratchBox = resolveIndexScratchPool.Get().(*resolveIndexScratch)
			scratchBuf = scratchBox.buf
			if cap(scratchBuf) < maxDocument {
				scratchBuf = make([]byte, 0, maxDocument)
			} else {
				scratchBuf = scratchBuf[:0]
			}
			defer func() {
				if cap(scratchBuf) <= 64<<10 {
					scratchBox.buf = scratchBuf[:0]
				} else {
					scratchBox.buf = nil
				}
				resolveIndexScratchPool.Put(scratchBox)
			}()
		}
	}
	var encoder indexEncodeArena
	if bytesCap > 0 || stateCount > 0 || maxDocument > 0 {
		encoder = indexEncodeArena{
			buf:     byteBuf,
			scratch: scratchBuf,
		}
		if stateCount > 0 {
			encoder.states = make([][][]byte, 0, stateCount)
			encoder.valueRefs = make([][]byte, 0, stateCount)
		}
	}
	var changed []preparedBatchUpdate
	if txn != nil {
		changed = txn.allocBatchChanged(len(rows.rows))[:0]
	} else {
		changed = make([]preparedBatchUpdate, 0, len(rows.rows))
	}
	stats := CollectionUpdateStats{}
	for i, row := range rows.rows {
		item := preparedBatchUpdate{itemIndex: i, documentID: row.id, document: row.current}
		if row.opening != nil {
			if prepareScratch != nil {
				if err = prepareScratch(row.opening); err != nil {
					return collectionOptions{}, nil, nil, err
				}
			}
			item.oldState, err = orderedIndexStateForDocumentWithArena(row.opening, runtimes, planner.options, &encoder)
			if err != nil {
				return collectionOptions{}, nil, nil, err
			}
		}
		if row.current == nil {
			markBatchUpdateIndexEffects(&item, runtimes, &stats)
		} else if row.currentState != nil {
			// Staging used this same captured schema and maintained parser. Its
			// compact state owns its bytes independently of validation scratch.
			item.newState = row.currentState
			markBatchUpdateIndexEffects(&item, runtimes, &stats)
		} else {
			if prepareScratch != nil {
				if err = prepareScratch(row.current); err != nil {
					return collectionOptions{}, nil, nil, err
				}
			}
			if err = prepareBatchUpdateIndexEffects(&item, runtimes, planner.options, &encoder, &stats, false); err != nil {
				return collectionOptions{}, nil, nil, err
			}
		}
		changed = append(changed, item)
	}
	if mode == updateBatchModeNoSecondaryUniqueIndexChanges {
		if updateBatchChangesSecondaryUniqueIndex(runtimes, changed) {
			return collectionOptions{}, nil, nil, errUpdateBatchChangesSecondaryUniqueIndex
		}
		// Conditional eligibility is decided before final uniqueness or publication.
		return planner.options, changed, runtimes, nil
	}
	return planner.options, changed, runtimes, nil
}

func finishNativeJSONFinalRowsPlan(name string, opts collectionOptions, runtimes []indexRuntime, changed []preparedBatchUpdate, admit func(uint64) error) (*directBufferedInsertPlan, error) {
	return finishNativeJSONFinalRowsPlanWithSchema(name, nil, opts, runtimes, changed, admit)
}

func finishNativeJSONFinalRowsPlanWithSchema(name string, schema *nativeSchemaState, opts collectionOptions, runtimes []indexRuntime, changed []preparedBatchUpdate, admit func(uint64) error) (*directBufferedInsertPlan, error) {
	charge, stateEntries, roots, err := nativeJSONFinalPlanCharge(name, opts, runtimes, changed)
	if err != nil {
		return nil, err
	}
	if err = admit(charge); err != nil {
		return nil, err
	}
	if err = rejectBatchUniqueConflicts(runtimes, changed); err != nil {
		return nil, err
	}
	primaryRoot, indexStateRoot := nativeSchemaRootNames(schema, name)
	return buildNativeCRUDFinalPlanWithRootNames(name, primaryRoot, indexStateRoot, opts, runtimes, changed, stateEntries, roots)
}

func finishNativeJSONFinalRowsPlanWithSchemaPooled(name string, schema *nativeSchemaState, opts collectionOptions, runtimes []indexRuntime, changed []preparedBatchUpdate, admit func(uint64) error) (*directBufferedInsertPlan, nativeCRUDPlanPoolHandle, error) {
	charge, stateEntries, roots, err := nativeJSONFinalPlanCharge(name, opts, runtimes, changed)
	if err != nil {
		return nil, nativeCRUDPlanPoolHandle{}, err
	}
	if err = admit(charge); err != nil {
		return nil, nativeCRUDPlanPoolHandle{}, err
	}
	if err = rejectBatchUniqueConflicts(runtimes, changed); err != nil {
		return nil, nativeCRUDPlanPoolHandle{}, err
	}
	primaryRoot, indexStateRoot := nativeSchemaRootNames(schema, name)
	return buildNativeCRUDFinalPlanWithRootNamesPooled(name, primaryRoot, indexStateRoot, opts, runtimes, changed, stateEntries, roots)
}

type nativeWaveWorkerReclaimer interface {
	WaveWorkerReclaimGen() uint64
	ReleaseIdleWaveWorkersSince(uint64) bool
}

type reclaimAwareNativeAllocator struct {
	backenddb.NativeSemanticAllocator
	reclaimer nativeWaveWorkerReclaimer
}

func (a reclaimAwareNativeAllocator) UnderlyingNativeSemanticAllocator() backenddb.NativeSemanticAllocator {
	return a.NativeSemanticAllocator
}

func rawNativeSemanticAllocator(alloc backenddb.NativeSemanticAllocator) backenddb.NativeSemanticAllocator {
	for alloc != nil {
		u, ok := alloc.(interface {
			UnderlyingNativeSemanticAllocator() backenddb.NativeSemanticAllocator
		})
		if !ok {
			return alloc
		}
		next := u.UnderlyingNativeSemanticAllocator()
		if next == nil || next == alloc {
			return alloc
		}
		alloc = next
	}
	return nil
}

func (a reclaimAwareNativeAllocator) WaveWorkerReclaimGen() uint64 {
	return a.reclaimer.WaveWorkerReclaimGen()
}

func (a reclaimAwareNativeAllocator) ReleaseIdleWaveWorkersSince(gen uint64) bool {
	return a.reclaimer.ReleaseIdleWaveWorkersSince(gen)
}

func (a reclaimAwareNativeAllocator) AdmitNativeBytes(bytes uint64) (*memtable.COWExternalLease, error) {
	gen := a.reclaimer.WaveWorkerReclaimGen()
	l, err := a.NativeSemanticAllocator.AdmitNativeBytes(bytes)
	if errors.Is(err, memtable.ErrCOWCapacity) && a.reclaimer.ReleaseIdleWaveWorkersSince(gen) {
		l, err = a.NativeSemanticAllocator.AdmitNativeBytes(bytes)
	}
	return l, err
}

func (a reclaimAwareNativeAllocator) NewNativeCOWWriter(sourceOwnerBytes uint64) (*memtable.COWWriter, error) {
	gen := a.reclaimer.WaveWorkerReclaimGen()
	w, err := a.NativeSemanticAllocator.NewNativeCOWWriter(sourceOwnerBytes)
	if errors.Is(err, memtable.ErrCOWCapacity) && a.reclaimer.ReleaseIdleWaveWorkersSince(gen) {
		w, err = a.NativeSemanticAllocator.NewNativeCOWWriter(sourceOwnerBytes)
	}
	return w, err
}

type reclaimAwareValueNativeAllocator struct {
	reclaimAwareNativeAllocator
	valAlloc nativeExternalValueAllocator
}

func (a reclaimAwareValueNativeAllocator) AcquireExternalValue(bytes uint64) (memtable.COWExternalLease, error) {
	gen := a.reclaimer.WaveWorkerReclaimGen()
	l, err := a.valAlloc.AcquireExternalValue(bytes)
	if errors.Is(err, memtable.ErrCOWCapacity) && a.reclaimer.ReleaseIdleWaveWorkersSince(gen) {
		l, err = a.valAlloc.AcquireExternalValue(bytes)
	}
	return l, err
}

type reclaimAwareResizableNativeAllocator struct {
	reclaimAwareNativeAllocator
	resizable nativeExternalResizableValueAllocator
}

func (a reclaimAwareResizableNativeAllocator) AcquireExternalResizableValue(bytes uint64) (memtable.COWExternalLease, error) {
	gen := a.reclaimer.WaveWorkerReclaimGen()
	l, err := a.resizable.AcquireExternalResizableValue(bytes)
	if errors.Is(err, memtable.ErrCOWCapacity) && a.reclaimer.ReleaseIdleWaveWorkersSince(gen) {
		l, err = a.resizable.AcquireExternalResizableValue(bytes)
	}
	return l, err
}

type reclaimAwareFullNativeAllocator struct {
	reclaimAwareNativeAllocator
	valAlloc  nativeExternalValueAllocator
	resizable nativeExternalResizableValueAllocator
}

func (a reclaimAwareFullNativeAllocator) AcquireExternalValue(bytes uint64) (memtable.COWExternalLease, error) {
	gen := a.reclaimer.WaveWorkerReclaimGen()
	l, err := a.valAlloc.AcquireExternalValue(bytes)
	if errors.Is(err, memtable.ErrCOWCapacity) && a.reclaimer.ReleaseIdleWaveWorkersSince(gen) {
		l, err = a.valAlloc.AcquireExternalValue(bytes)
	}
	return l, err
}

func (a reclaimAwareFullNativeAllocator) AcquireExternalResizableValue(bytes uint64) (memtable.COWExternalLease, error) {
	gen := a.reclaimer.WaveWorkerReclaimGen()
	l, err := a.resizable.AcquireExternalResizableValue(bytes)
	if errors.Is(err, memtable.ErrCOWCapacity) && a.reclaimer.ReleaseIdleWaveWorkersSince(gen) {
		l, err = a.resizable.AcquireExternalResizableValue(bytes)
	}
	return l, err
}

func reclaimAwareAllocator(source any, alloc backenddb.NativeSemanticAllocator) backenddb.NativeSemanticAllocator {
	if alloc == nil {
		return nil
	}
	r, ok := source.(nativeWaveWorkerReclaimer)
	if !ok {
		return alloc
	}
	base := reclaimAwareNativeAllocator{NativeSemanticAllocator: alloc, reclaimer: r}
	valAlloc, hasVal := alloc.(nativeExternalValueAllocator)
	resAlloc, hasRes := alloc.(nativeExternalResizableValueAllocator)
	switch {
	case hasVal && hasRes:
		return reclaimAwareFullNativeAllocator{reclaimAwareNativeAllocator: base, valAlloc: valAlloc, resizable: resAlloc}
	case hasVal:
		return reclaimAwareValueNativeAllocator{reclaimAwareNativeAllocator: base, valAlloc: valAlloc}
	case hasRes:
		return reclaimAwareResizableNativeAllocator{reclaimAwareNativeAllocator: base, resizable: resAlloc}
	default:
		return base
	}
}

func resizeNativeLeaseWithReclaim(source any, lease *memtable.COWExternalLease, target uint64) error {
	reclaimer, hasReclaimer := source.(nativeWaveWorkerReclaimer)
	var gen uint64
	if hasReclaimer {
		gen = reclaimer.WaveWorkerReclaimGen()
	}
	err := lease.Resize(target)
	if errors.Is(err, memtable.ErrCOWCapacity) && hasReclaimer && reclaimer.ReleaseIdleWaveWorkersSince(gen) {
		err = lease.Resize(target)
	}
	return err
}

func (t *NativeJSONTxn) resizeLease(target uint64) error {
	return resizeNativeLeaseWithReclaim(t.core, t.lease, target)
}

func (t *NativeJSONTxn) admitStage(g *nativeJSONTxnBinding, n uint64) error {
	index := 0
	for &t.bindings[index] != g {
		index++
	}
	if n > ^uint64(0)-g.stageCharge {
		return memtable.ErrCOWCapacity
	}
	next := g.stageCharge + n
	if t.stageLeases[index] == nil {
		alloc := reclaimAwareAllocator(t.core, t.core.NativeAllocator())
		if index < len(t.stageLeaseVals) {
			if resAlloc, ok := t.core.(nativeExternalResizableValueAllocator); ok {
				v, err := resAlloc.AcquireExternalResizableValue(next)
				if err != nil {
					return err
				}
				t.stageLeaseVals[index] = v
				t.stageLeases[index] = &t.stageLeaseVals[index]
				g.stageCharge = next
				return nil
			}
			if resAlloc, ok := alloc.(nativeExternalResizableValueAllocator); ok {
				v, err := resAlloc.AcquireExternalResizableValue(next)
				if err != nil {
					return err
				}
				t.stageLeaseVals[index] = v
				t.stageLeases[index] = &t.stageLeaseVals[index]
				g.stageCharge = next
				return nil
			}
		}
		lease, err := alloc.AdmitNativeBytes(next)
		if err != nil {
			return err
		}
		t.stageLeases[index] = lease
	} else {
		if err := resizeNativeLeaseWithReclaim(t.core, t.stageLeases[index], next); err != nil {
			return err
		}
	}
	g.stageCharge = next
	return nil
}

// Staging retains actual ID/document copies, not a fresh publication/planner
// envelope per document. touch accounts opening copies independently; canonical
// member images are admitted from their complete lengths immediately below.
func (t *NativeJSONTxn) admitRowDocument(g *nativeJSONTxnBinding, id, doc []byte) error {
	ids := memtable.COWAllocationCharge(uint64(len(id)))
	document := memtable.COWAllocationCharge(uint64(len(doc)))
	if ids > (^uint64(0)-document)/2 {
		return memtable.ErrCOWCapacity
	}
	return t.admitStage(g, 2*ids+document)
}

// Scalar queries and scalar-only schemas use bounded string escaping or the
// maintained V2 numeric digit cap. Array documents add their per-value bound below.
func nativeJSONEncodedCapacity(document int, indexes []IndexDefinition) (int, error) {
	limit := int(^uint(0) >> 1)
	if document < 0 || document > (limit-16)/2 {
		return 0, memtable.ErrCOWCapacity
	}
	var total int
	for _, index := range indexes {
		capacity := 2*document + 16
		if index.ValueType == IndexValueBSONOrderedV2 {
			// V2 numbers have a marker, numeric tag/class, two-byte exponent,
			// packed decimal digits and a terminator. Exact float expansion can
			// exceed its eight-byte source; use the maintained codec's digit cap.
			capacity = max(capacity, 6+(bsonIndexKeyNumericV2MaxDigits+1)/2)
		}
		// Each compound component owns an encoded image in the SAME tuple.
		// Repeated paths still encode independently; numeric caps apply to each.
		components := max(1, len(index.Components))
		if capacity > (limit-total)/components {
			return 0, memtable.ErrCOWCapacity
		}
		total += capacity * components
	}
	return total, nil
}

// nativeJSONDocumentEncodedCapacity extends the original scalar bound only
// for array-capable schemas. At most len(document) values can be present per
// indexed path. Each fixed scalar/tag/terminator fits 16 bytes; escaped source
// strings fit twice their source. BSON V2 additionally has the maintained exact
// numeric digit cap: each numeric element has its BSON type byte somewhere in
// the source. Counting every such byte (including false positives inside values)
// is a conservative allocation-free bound, not an alternate document parser.
// Repeated/dotted indexed paths each receive their independent full allowance.
func nativeJSONDocumentEncodedCapacity(document []byte, meta CollectionMeta) (int, error) {
	limit := int(^uint(0) >> 1)
	indexes, allowArrays := meta.Indexes, meta.Options.AllowArrayValuesInIndex
	source, scalar := nativeJSONIndexedDocumentSource(document, meta)
	format := normalizedDocumentFormat(meta.Options.DocumentFormat)
	var total, numericBytes, templateArrayBound int
	for _, index := range indexes {
		if scalar || index.ValueType != IndexValueBSONOrderedV2 || (!index.MultiKey && !allowArrays) {
			continue
		}
		switch format {
		case DocumentFormatBSON:
			for _, b := range document {
				switch b {
				case 0x01, 0x10, 0x12, 0x13:
					numericBytes++
				} // double, int32, int64, decimal128
			}
		case DocumentFormatTemplateV1:
			numericBytes, templateArrayBound = nativeTemplateV1MultiKeyBounds(document)
		default:
			// Upper bound on array elements in JSON payloads.
			numericBytes = bytes.Count(document, []byte{44}) + 1
		}
		break
	}
	for _, index := range indexes {
		capacity, err := nativeJSONEncodedCapacity(source, []IndexDefinition{index})
		if err != nil {
			return 0, err
		}
		if !scalar && (index.MultiKey || allowArrays) {
			// For compound multikey indexes, each array element combines with the
			// fixed components, multiplying the fixed-component encoded footprint
			// by the upper bound on array elements.
			if len(index.Components) > 1 {
				elemBound := max(1, numericBytes)
				switch format {
				case DocumentFormatBSON:
					elemBound = nativeBSONCompoundMultiKeyElemBound(document, index)
				case DocumentFormatTemplateV1:
					elemBound = max(1, templateArrayBound)
				}
				if capacity > limit/elemBound {
					return 0, memtable.ErrCOWCapacity
				}
				capacity *= elemBound
			}
			if len(document) > (limit-capacity)/16 {
				return 0, memtable.ErrCOWCapacity
			}
			capacity += len(document) * 16
			if index.ValueType == IndexValueBSONOrderedV2 {
				const numeric = 6 + (bsonIndexKeyNumericV2MaxDigits+1)/2
				if numericBytes > (limit-capacity)/numeric {
					return 0, memtable.ErrCOWCapacity
				}
				capacity += numericBytes * numeric
			}
		}
		if capacity > limit-total {
			return 0, memtable.ErrCOWCapacity
		}
		total += capacity
	}
	return total, nil
}

// One original transaction-local scratch receipt owns the maintained arena and
// the decoder fallback envelope. Only its maximum document demand is retained.
// No validation-arena alias escapes; eligible rows copy the encoded scalar state
// to their original stage receipt. Growth admits old+new before replacement.
func (t *NativeJSONTxn) prepareValidation(g *nativeJSONTxnBinding, doc []byte) error {
	if len(g.probe.meta.Indexes) == 0 {
		return nil
	}
	// Fast path: once validation scratch is admitted, check an O(1) upper bound
	// derived from len(doc) for scalar-only BSON schemas before re-parsing BSON.
	if g.validationCharge != 0 && nativeBSONValidationFitsWithoutParse(g, len(doc)) {
		return nil
	}
	n, err := nativeJSONIndexedPlanCharge(g.probe.meta, [][]byte{nil}, [][]byte{doc})
	if err != nil {
		return err
	}
	capacity, err := nativeJSONDocumentEncodedCapacity(doc, g.probe.meta)
	if err != nil {
		return err
	}
	source, _ := nativeJSONIndexedDocumentSource(doc, g.probe.meta)
	if source > int(^uint(0)>>1)-capacity {
		return memtable.ErrCOWCapacity
	}
	byteCap := capacity + source
	if byteCharge := memtable.COWAllocationCharge(uint64(byteCap)); byteCharge > n {
		n = byteCharge
	}
	if n <= g.validationCharge && capacity <= cap(g.validation.buf) && source <= cap(g.validation.scratch) {
		return nil
	}
	n = max(n, g.validationCharge)
	if n > ^uint64(0)-g.validationCharge {
		return memtable.ErrCOWCapacity
	}
	hadLease := g.validationLease != nil
	if !hadLease {
		g.validationLease, err = reclaimAwareAllocator(t.core, t.core.NativeAllocator()).AdmitNativeBytes(n)
	} else {
		err = resizeNativeLeaseWithReclaim(t.core, g.validationLease, g.validationCharge+n)
	}
	if err != nil {
		return err
	}
	var byteBuf []byte
	if byteCap > 0 {
		byteBuf = make([]byte, 0, byteCap)
	}
	var (
		states    [][][]byte
		valueRefs [][]byte
	)
	if len(g.probe.meta.Indexes) <= len(g.inlineValStates) {
		states = g.inlineValStates[:0]
		valueRefs = g.inlineValRefs[:0]
	} else {
		states = make([][][]byte, 0, len(g.probe.meta.Indexes))
		valueRefs = make([][]byte, 0, len(g.probe.meta.Indexes))
	}
	g.validation = indexEncodeArena{
		buf:       byteBuf[:0:capacity],
		scratch:   byteBuf[capacity:capacity:byteCap],
		states:    states,
		valueRefs: valueRefs,
	}
	if hadLease {
		// Replacement detached every old arena alias before the original charge shrinks.
		if err = resizeNativeLeaseWithReclaim(t.core, g.validationLease, n); err != nil {
			return err
		}
	}
	g.validationCharge = n
	return nil
}

func nativeBSONValidationFitsWithoutParse(g *nativeJSONTxnBinding, docLen int) bool {
	meta := g.probe.meta
	if normalizedDocumentFormat(meta.Options.DocumentFormat) != DocumentFormatBSON || meta.Options.AllowArrayValuesInIndex {
		return false
	}
	for _, index := range meta.Indexes {
		if index.MultiKey || len(index.Components) > 0 {
			return false
		}
	}
	// Each scalar field's value is at most docLen bytes; source per index is at
	// most max(docLen+16, bsonIndexKeyNumericV2MaxDigits).
	perIdx := max(docLen+16, bsonIndexKeyNumericV2MaxDigits)
	maxSource := max(64, len(meta.Indexes)*perIdx)
	if maxSource > cap(g.validation.scratch) {
		return false
	}
	maxCap, err := nativeJSONEncodedCapacity(maxSource, meta.Indexes)
	if err != nil || maxCap > cap(g.validation.buf) {
		return false
	}
	// Conservative upper bound matching nativeJSONIndexedCharge for scalar-only single-doc validation.
	perIndex := uint64(unsafe.Sizeof(indexDefinition{})) + uint64(unsafe.Sizeof(indexRuntime{})) + uint64(unsafe.Sizeof(directBufferedSecondaryRootPlan{})) + uint64(unsafe.Sizeof(directBufferedUniqueValueRootPlan{})) + uint64(unsafe.Sizeof(collectionUniqueProbeRun{})) + uint64(unsafe.Sizeof(CollectionSecondaryRunStats{}))
	upper := memtable.COWAllocationCharge(uint64(len(meta.Indexes)) * perIndex)
	upper += memtable.COWAllocationCharge((uint64(maxSource) + uint64(len(meta.Name)) + 64) * 16 * uint64(len(meta.Indexes)))
	upper += memtable.COWAllocationCharge(uint64(maxSource) * 128)
	headers := uint64(unsafe.Sizeof(uniqueProbeCandidate{})) + uint64(unsafe.Sizeof(directBufferedSecondaryRootEntry{})) + uint64(unsafe.Sizeof(directBufferedRootEntry{})) + 8*uint64(unsafe.Sizeof([]byte{}))
	upper += memtable.COWAllocationCharge(uint64(len(meta.Indexes)) * headers)
	upper += memtable.COWAllocationCharge(uint64(estimateIndexEncodeArenaBytesForCount(1, len(meta.Indexes))) * 2)
	for _, index := range meta.Indexes {
		upper += memtable.COWAllocationCharge(uint64(len(index.Name)+len(index.Field)+len(meta.Name)) * 8)
	}
	return upper <= g.validationCharge
}

// A binding keeps the active chunk of each backing. Staged rows keep their
// slices into older chunks, so refill never copies or refunds those chunks.
// The stage lease outlives all of these aliases.
func (t *NativeJSONTxn) retainNativeJSONScalarState(g *nativeJSONTxnBinding, state orderedDocumentIndexState, rowsRemaining int) (orderedDocumentIndexState, error) {
	if len(state) == 0 {
		return nil, nil
	}
	var valueCount, bytesCount int
	limit := int(^uint(0) >> 1)
	for _, values := range state {
		if len(values) > 1 {
			return nil, nil
		}
		if len(values) == 0 {
			continue
		}
		if len(values[0]) > limit-bytesCount {
			return nil, memtable.ErrCOWCapacity
		}
		bytesCount += len(values[0])
		valueCount++
	}
	arena := &g.retainedScalar
	if rowsRemaining <= 1 && arena.buf == nil && arena.states == nil && arena.valueRefs == nil &&
		bytesCount <= len(g.inlineScalarBuf) && len(state) <= len(g.inlineScalarStates) && valueCount <= len(g.inlineScalarRefs) {
		arena.buf = g.inlineScalarBuf[:0:bytesCount]
		arena.states = g.inlineScalarStates[:0:len(state)]
		arena.valueRefs = g.inlineScalarRefs[:0:valueCount]
	}
	if bytesCount > cap(arena.buf)-len(arena.buf) ||
		len(state) > cap(arena.states)-len(arena.states) ||
		valueCount > cap(arena.valueRefs)-len(arena.valueRefs) {
		if err := t.refillNativeJSONScalarArena(g, bytesCount, len(state), valueCount, rowsRemaining); err != nil {
			return nil, err
		}
	}
	owned := arena.appendState(len(state))
	for i, values := range state {
		if len(values) == 0 {
			continue
		}
		start := len(arena.buf)
		arena.buf = append(arena.buf, values[0]...)
		owned[i] = arena.appendSingleValueRef(arena.buf[start:len(arena.buf):len(arena.buf)])
	}
	return owned, nil
}

func (t *NativeJSONTxn) refillNativeJSONScalarArena(g *nativeJSONTxnBinding, bytesCount, stateCount, valueCount, rowsRemaining int) error {
	const (
		stateSize = int(unsafe.Sizeof([][]byte{}))
		valueSize = int(unsafe.Sizeof([]byte{}))
	)
	arena := &g.retainedScalar
	capacities := func(rows int) [3]int {
		return [3]int{
			nativeJSONScalarRefillCapacity(bytesCount, cap(arena.buf)-len(arena.buf), rows, 1),
			nativeJSONScalarRefillCapacity(stateCount, cap(arena.states)-len(arena.states), rows, stateSize),
			nativeJSONScalarRefillCapacity(valueCount, cap(arena.valueRefs)-len(arena.valueRefs), rows, valueSize),
		}
	}
	admit := func(caps [3]int) error {
		charge := memtable.COWAllocationCharge(uint64(caps[0]))
		for i, unit := range [...]int{stateSize, valueSize} {
			n := memtable.COWAllocationCharge(uint64(caps[i+1]) * uint64(unit))
			if n > ^uint64(0)-charge {
				return memtable.ErrCOWCapacity
			}
			charge += n
		}
		return t.admitStage(g, charge)
	}
	caps := capacities(min(rowsRemaining, 64))
	if err := admit(caps); err != nil {
		// Spare capacity is optional. A failed resize leaves the original
		// receipt and all arena backings intact.
		exact := capacities(1)
		if caps == exact || !errors.Is(err, memtable.ErrCOWCapacity) {
			return err
		}
		caps = exact
		if err = admit(caps); err != nil {
			return err
		}
	}
	if caps[0] != 0 {
		arena.buf = make([]byte, 0, caps[0])
	}
	if caps[1] != 0 {
		arena.states = make([][][]byte, 0, caps[1])
	}
	if caps[2] != 0 {
		arena.valueRefs = make([][]byte, 0, caps[2])
	}
	return nil
}

// Limit optional capacity both by remaining rows and by raw backing bytes.
// A large single value still gets the full space it requires.
func nativeJSONScalarRefillCapacity(needed, available, rows, unit int) int {
	if needed <= available {
		return 0
	}
	limit := int(^uint(0)>>1) / unit
	spare := min((64<<10)/unit, limit-needed)
	return needed + min(rows-1, spare/needed)*needed
}

func (t *NativeJSONTxn) validateDocument(g *nativeJSONTxnBinding, doc []byte, runtimes []indexRuntime, opts collectionOptions, rowsRemaining int) (orderedDocumentIndexState, error) {
	if err := t.prepareValidation(g, doc); err != nil {
		return nil, err
	}
	state, err := orderedIndexStateForDocumentWithArena(doc, runtimes, opts, &g.validation)
	var retained orderedDocumentIndexState
	if err == nil && len(state) != 0 && !opts.allowArrayValuesInIndex && opts.typedProjection == nil {
		scalar := true
		for _, runtime := range runtimes {
			if runtime.def.multiKey {
				scalar = false
				break
			}
		}
		if scalar {
			retained, err = t.retainNativeJSONScalarState(g, state, rowsRemaining)
		}
	}
	clear(g.validation.states)
	clear(g.validation.valueRefs)
	g.validation.buf = g.validation.buf[:0]
	g.validation.scratch = g.validation.scratch[:0]
	g.validation.states = g.validation.states[:0]
	g.validation.valueRefs = g.validation.valueRefs[:0]
	return retained, err
}

func (t *NativeJSONTxn) admitMemberPayload(g *nativeJSONTxnBinding, docs []commitlog.CollectionDocument, ids [][]byte) error {
	// v1 header=10+name; canonical encoders copy one header array before sort.
	n := uint64(10 + len(g.name))
	for _, doc := range docs {
		extra := uint64(8) + uint64(len(doc.ID)) + uint64(len(doc.Document))
		if extra > ^uint64(0)-n {
			return memtable.ErrCOWCapacity
		}
		n += extra
	}
	for _, id := range ids {
		extra := uint64(4) + uint64(len(id))
		if extra > ^uint64(0)-n {
			return memtable.ErrCOWCapacity
		}
		n += extra
	}
	docSize, idSize := uint64(unsafe.Sizeof(commitlog.CollectionDocument{})), uint64(unsafe.Sizeof([]byte{}))
	if uint64(len(docs)) > ^uint64(0)/docSize || uint64(len(ids)) > ^uint64(0)/idSize {
		return memtable.ErrCOWCapacity
	}
	docHeaders := memtable.COWAllocationCharge(uint64(len(docs)) * docSize)
	idHeaders := memtable.COWAllocationCharge(uint64(len(ids)) * idSize)
	charge := memtable.COWAllocationCharge(n)
	if docHeaders > ^uint64(0)-charge || idHeaders > ^uint64(0)-charge-docHeaders {
		return memtable.ErrCOWCapacity
	}
	return t.admitStage(g, charge+docHeaders+idHeaders)
}

func (t *NativeJSONTxn) admitMemberCompressionWorkspace(g *nativeJSONTxnBinding, docs []commitlog.CollectionDocument) (func(), error) {
	if len(docs) < 2 {
		return nil, nil
	}
	n := uint64(10 + len(g.name))
	for _, doc := range docs {
		extra := uint64(8) + uint64(len(doc.ID)) + uint64(len(doc.Document))
		if extra > ^uint64(0)-n {
			return nil, memtable.ErrCOWCapacity
		}
		n += extra
	}
	ws := commitlog.CollectionInsertBatchByIDCompressionWorkspaceBytesForDurability(len(docs), n, compresspolicy.DurabilityStrictFsync)
	if ws == 0 {
		return nil, nil
	}
	lease, err := reclaimAwareAllocator(t.core, t.core.NativeAllocator()).AdmitNativeBytes(ws)
	if err != nil {
		return nil, err
	}
	return lease.Close, nil
}

// Admit aggregate staging headers before the maintained planner/callback adapter.
// Old grown backings coexist until the original transaction receipt terminates.
func (t *NativeJSONTxn) admitRowControls(g *nativeJSONTxnBinding, count int) error {
	return t.admitRowControlsAndExtra(g, count, 0)
}

func (t *NativeJSONTxn) admitRowControlsAndExtra(g *nativeJSONTxnBinding, count int, extra uint64) error {
	perItem := uint64(unsafe.Sizeof(insertBatchItem{})) + uint64(unsafe.Sizeof(int(0))) + uint64(unsafe.Sizeof(preparedBatchUpdate{})) + uint64(unsafe.Sizeof(updateBatchItem{})) + uint64(unsafe.Sizeof(UpdateBatchResult{})) + uint64(unsafe.Sizeof(commitlog.CollectionDocument{})) + 8*uint64(unsafe.Sizeof([]byte{})) + 256
	if uint64(count) > ^uint64(0)/perItem {
		return memtable.ErrCOWCapacity
	}
	// Fixed publication/planner/read headers occur once per member scope, rather
	// than once per row. Keep the original conservative header formula.
	fixed, err := nativeJSONInsertCharge(g.name, nil, nil)
	if err != nil {
		return err
	}
	indexed, err := nativeJSONIndexedPlanCharge(g.probe.meta, nil, nil)
	if err != nil || indexed > ^uint64(0)-fixed {
		return memtable.ErrCOWCapacity
	}
	rows := memtable.COWAllocationCharge(uint64(count) * perItem)
	if rows > ^uint64(0)-fixed-indexed {
		return memtable.ErrCOWCapacity
	}
	total := fixed + indexed + rows
	if extra > ^uint64(0)-total {
		return memtable.ErrCOWCapacity
	}
	return t.admitStage(g, total+extra)
}
func (t *NativeJSONTxn) touchNativeRow(g *nativeJSONTxnBinding, id []byte) (*nativeJSONRow, error) {
	return t.touchNativeRowWithInsertProbe(g, id, false)
}

func (t *NativeJSONTxn) touchNativeInsertRow(g *nativeJSONTxnBinding, id []byte) (*nativeJSONRow, error) {
	return t.touchNativeRowWithInsertProbe(g, id, true)
}

type nativePhysicalAdmittedEntryReader interface {
	NativeEntryAtRootAdmitted(root uint64, key []byte, admitOutput func(uint64) error) (node.LeafEntry, error)
}

type nativePhysicalAdmittedBatchEntryReader interface {
	NativeEntriesAtRootAdmitted(root uint64, keys [][]byte, dst []node.LeafEntry, found []bool, admitOutput func(uint64) error) error
}

func (t *NativeJSONTxn) prefetchNativeUpdateBatchRows(g *nativeJSONTxnBinding, items []UpdateBatchItem) (bool, bool, error) {
	return t.prefetchNativeBatchRows(g, len(items), func(i int) []byte { return items[i].DocumentID })
}

func (t *NativeJSONTxn) prefetchNativeUpdateBatchRowsWithOwnedIDs(g *nativeJSONTxnBinding, items []UpdateBatchItem) (bool, bool, [][]byte, error) {
	return t.prefetchNativeBatchRowsWithOwnedIDs(g, len(items), func(i int) []byte { return items[i].DocumentID }, true)
}

func (t *NativeJSONTxn) prefetchNativeOwnedUpdateBatchRows(g *nativeJSONTxnBinding, items []updateBatchItem) (bool, bool, error) {
	return t.prefetchNativeBatchRows(g, len(items), func(i int) []byte { return items[i].DocumentID })
}

var nonNilEmptyOpeningSentinel = []byte{}

const nativePrefetchWorkerIdleTTL = 100 * time.Millisecond

type nativePrefetchJob struct {
	fn func()
	wg *sync.WaitGroup
}

// Unbuffered dispatch channel guarantees a non-blocking send only succeeds
// when a live idle worker actively receives the job, eliminating any chance
// of a buffered job being orphaned if workers exit on idle timeout.
var nativePrefetchJobs = make(chan nativePrefetchJob)

func dispatchNativePrefetchWorkers(extraWorkers int, fn func(), wg *sync.WaitGroup) {
	job := nativePrefetchJob{fn: fn, wg: wg}
	for i := 0; i < extraWorkers; i++ {
		select {
		case nativePrefetchJobs <- job:
		default:
			go runNativePrefetchWorker(job)
		}
	}
}

func runNativePrefetchWorker(first nativePrefetchJob) {
	first.fn()
	first.wg.Done()
	timer := time.NewTimer(nativePrefetchWorkerIdleTTL)
	defer timer.Stop()
	for {
		select {
		case job := <-nativePrefetchJobs:
			job.fn()
			job.wg.Done()
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(nativePrefetchWorkerIdleTTL)
		case <-timer.C:
			return
		}
	}
}

func (t *NativeJSONTxn) prefetchNativeBSONSetBatchRows(g *nativeJSONTxnBinding, items []BSONSetUpdateBatchItem) (bool, bool, error) {
	return t.prefetchNativeBatchRows(g, len(items), func(i int) []byte { return items[i].DocumentID })
}

type nativePtrReadTask struct {
	itemIdx int
	rowIdx  int
	ptr     page.ValuePtr
}

func sortNativePtrReadTasksByFrame(tasks []nativePtrReadTask) {
	slices.SortFunc(tasks, func(a, b nativePtrReadTask) int {
		if c := cmp.Compare(a.ptr.FileID, b.ptr.FileID); c != 0 {
			return c
		}
		if c := cmp.Compare(a.ptr.Offset, b.ptr.Offset); c != 0 {
			return c
		}
		return cmp.Compare(page.ValuePtrSubIndex(a.ptr), page.ValuePtrSubIndex(b.ptr))
	})
}

// nativeByteSlabVsSeparateCharge compares the COW charge of packing non-empty
// byte slices into a single contiguous slab of totalBytes against the
// overflow-checked sum of separate per-slice COWAllocationCharge values.
// When separate copies are strictly cheaper under allocator size-class rounding
// (e.g. two 512-byte slices), it selects separate copies so tight COW budgets
// never fail where separate clones would fit.
func nativeByteSlabVsSeparateCharge(totalBytes, separateSum uint64, separateOverflow bool) (charge uint64, useSlab bool) {
	slabCharge := memtable.COWAllocationCharge(totalBytes)
	if !separateOverflow && separateSum < slabCharge {
		return separateSum, false
	}
	return slabCharge, true
}

const (
	nativeByteSlabChunkMaxBytes = 64 << 10
	nativeByteSlabChunkMaxItems = 2048
)

type nativeByteSlabChunk struct {
	end   int
	bytes int
}

// planNativeByteSlabChunks partitions count non-empty byte slices into bounded
// contiguous slab chunks so every chunk strictly satisfies
// COWAllocationCharge(chunkBytes) <= sum(COWAllocationCharge(lenAt(i)))
// (with chunkBytes <= nativeByteSlabChunkMaxBytes unless a single slice itself
// exceeds that bound). Consequently totalCharge <= separateSum always holds,
// while eliminating O(N) per-row bytes.Clone allocations when one giant slab
// would round past an allocator boundary.
func planNativeByteSlabChunks(count int, lenAt func(int) int, dst []nativeByteSlabChunk) ([]nativeByteSlabChunk, uint64, bool) {
	chunks := dst[:0]
	var totalCharge uint64
	maxInt := int(^uint(0) >> 1)
	for pos := 0; pos < count; {
		firstLen := lenAt(pos)
		firstCharge := memtable.COWAllocationCharge(uint64(firstLen))
		bestEnd := pos + 1
		bestBytes := firstLen
		bestCharge := firstCharge
		if firstLen > 0 && firstLen < nativeByteSlabChunkMaxBytes {
			runBytes := uint64(firstLen)
			runSep := firstCharge
			runSepOverflow := false
			limit := pos + nativeByteSlabChunkMaxItems
			if limit > count {
				limit = count
			}
			for i := pos + 1; i < limit; i++ {
				n := lenAt(i)
				if n == 0 {
					if bestEnd == i {
						bestEnd = i + 1
					}
					continue
				}
				un := uint64(n)
				if un > uint64(nativeByteSlabChunkMaxBytes)-runBytes || un > uint64(maxInt)-runBytes {
					break
				}
				runBytes += un
				if !runSepOverflow {
					c := memtable.COWAllocationCharge(un)
					if c > ^uint64(0)-runSep {
						runSepOverflow = true
					} else {
						runSep += c
					}
				}
				charge := memtable.COWAllocationCharge(runBytes)
				if runSepOverflow || charge <= runSep {
					bestEnd = i + 1
					bestBytes = int(runBytes)
					bestCharge = charge
				}
			}
		}
		if bestCharge > ^uint64(0)-totalCharge {
			return nil, 0, false
		}
		totalCharge += bestCharge
		chunks = append(chunks, nativeByteSlabChunk{end: bestEnd, bytes: bestBytes})
		pos = bestEnd
	}
	return chunks, totalCharge, true
}

const prefetchBatchScratchMaxCap = 1024

type prefetchBatchScratch struct {
	ownedIDs      [][]byte
	uniqueOrder   []int
	missRows      []int
	missKeys      [][]byte
	missEntries   []node.LeafEntry
	missFound     []bool
	ptrTasks      []nativePtrReadTask
	ptrVals       [][]byte
	ptrErrs       []error
	memInlineRows []int
	inlineChunks  []nativeByteSlabChunk
	frameStarts   []int
}

var prefetchBatchScratchPool = sync.Pool{
	New: func() any {
		return &prefetchBatchScratch{}
	},
}

func getPrefetchBatchScratch() *prefetchBatchScratch {
	return prefetchBatchScratchPool.Get().(*prefetchBatchScratch)
}

func putPrefetchBatchScratch(sc *prefetchBatchScratch) {
	if sc == nil {
		return
	}
	if cap(sc.ownedIDs) > 0 {
		clear(sc.ownedIDs[:cap(sc.ownedIDs)])
		if cap(sc.ownedIDs) > prefetchBatchScratchMaxCap {
			sc.ownedIDs = nil
		} else {
			sc.ownedIDs = sc.ownedIDs[:0]
		}
	}
	if cap(sc.uniqueOrder) > prefetchBatchScratchMaxCap {
		sc.uniqueOrder = nil
	} else {
		sc.uniqueOrder = sc.uniqueOrder[:0]
	}
	if cap(sc.missRows) > prefetchBatchScratchMaxCap {
		sc.missRows = nil
	} else {
		sc.missRows = sc.missRows[:0]
	}
	if cap(sc.missKeys) > 0 {
		clear(sc.missKeys[:cap(sc.missKeys)])
		if cap(sc.missKeys) > prefetchBatchScratchMaxCap {
			sc.missKeys = nil
		} else {
			sc.missKeys = sc.missKeys[:0]
		}
	}
	if cap(sc.missEntries) > 0 {
		clear(sc.missEntries[:cap(sc.missEntries)])
		if cap(sc.missEntries) > prefetchBatchScratchMaxCap {
			sc.missEntries = nil
		} else {
			sc.missEntries = sc.missEntries[:0]
		}
	}
	if cap(sc.missFound) > prefetchBatchScratchMaxCap {
		sc.missFound = nil
	} else {
		sc.missFound = sc.missFound[:0]
	}
	if cap(sc.ptrTasks) > prefetchBatchScratchMaxCap {
		sc.ptrTasks = nil
	} else {
		sc.ptrTasks = sc.ptrTasks[:0]
	}
	if cap(sc.ptrVals) > 0 {
		clear(sc.ptrVals[:cap(sc.ptrVals)])
		if cap(sc.ptrVals) > prefetchBatchScratchMaxCap {
			sc.ptrVals = nil
		} else {
			sc.ptrVals = sc.ptrVals[:0]
		}
	}
	if cap(sc.ptrErrs) > 0 {
		clear(sc.ptrErrs[:cap(sc.ptrErrs)])
		if cap(sc.ptrErrs) > prefetchBatchScratchMaxCap {
			sc.ptrErrs = nil
		} else {
			sc.ptrErrs = sc.ptrErrs[:0]
		}
	}
	if cap(sc.memInlineRows) > prefetchBatchScratchMaxCap {
		sc.memInlineRows = nil
	} else {
		sc.memInlineRows = sc.memInlineRows[:0]
	}
	if cap(sc.inlineChunks) > prefetchBatchScratchMaxCap {
		sc.inlineChunks = nil
	} else {
		sc.inlineChunks = sc.inlineChunks[:0]
	}
	if cap(sc.frameStarts) > prefetchBatchScratchMaxCap {
		sc.frameStarts = nil
	} else {
		sc.frameStarts = sc.frameStarts[:0]
	}
	prefetchBatchScratchPool.Put(sc)
}

func (t *NativeJSONTxn) prefetchNativeBatchRows(g *nativeJSONTxnBinding, n int, docIDAt func(int) []byte) (bool, bool, error) {
	prefetched, directOrder, _, err := t.prefetchNativeBatchRowsWithOwnedIDs(g, n, docIDAt, false)
	return prefetched, directOrder, err
}

func (t *NativeJSONTxn) prefetchNativeBatchRowsWithOwnedIDs(g *nativeJSONTxnBinding, n int, docIDAt func(int) []byte, returnUnsortedOwnedIDs bool) (bool, bool, [][]byte, error) {
	if n <= 1 || len(g.rows.rows) != 0 || g.probe.domain.domain == nil {
		return false, false, nil, nil
	}
	hasBaseRoot := g.probe.domain.domain.baseRoot != 0
	var batchReader nativePhysicalAdmittedBatchEntryReader
	if hasBaseRoot {
		var ok bool
		batchReader, ok = g.probe.capture.(nativePhysicalAdmittedBatchEntryReader)
		if !ok {
			return false, false, nil, nil
		}
	}
	for i := 0; i < n; i++ {
		if len(docIDAt(i)) == 0 {
			return false, false, nil, nil
		}
	}
	sc := getPrefetchBatchScratch()
	defer putPrefetchBatchScratch(sc)

	if cap(sc.ownedIDs) < n {
		sc.ownedIDs = make([][]byte, n)
	} else {
		sc.ownedIDs = sc.ownedIDs[:n]
	}
	ownedIDs := sc.ownedIDs
	if err := t.trackPointDependenciesBatchInto(g.namespace(), txnhistory.PointEffect, n, docIDAt, ownedIDs); err != nil {
		return false, false, nil, err
	}
	strictlySorted := true
	for i := 1; i < n; i++ {
		if bytes.Compare(ownedIDs[i-1], ownedIDs[i]) >= 0 {
			strictlySorted = false
			break
		}
	}

	// Build a strictly sorted unique ID order up front so g.rows.rows is
	// populated directly by row index in O(N) (or O(N log N) if unsorted)
	// rather than O(N^2) sorted-slice insertions after frame-order value-log
	// pointer reads.
	var (
		uniqueOrder []int
		uniqueN     int
	)
	if strictlySorted {
		uniqueN = n
	} else {
		if cap(sc.uniqueOrder) < n {
			sc.uniqueOrder = make([]int, n)
		} else {
			sc.uniqueOrder = sc.uniqueOrder[:n]
		}
		uniqueOrder = sc.uniqueOrder
		for i := 0; i < n; i++ {
			uniqueOrder[i] = i
		}
		slices.SortFunc(uniqueOrder, func(a, b int) int {
			if c := bytes.Compare(ownedIDs[a], ownedIDs[b]); c != 0 {
				return c
			}
			return cmp.Compare(a, b)
		})
		uniqueN = 0
		for i := 0; i < n; i++ {
			idx := uniqueOrder[i]
			if uniqueN > 0 && bytes.Equal(ownedIDs[uniqueOrder[uniqueN-1]], ownedIDs[idx]) {
				continue
			}
			uniqueOrder[uniqueN] = idx
			uniqueN++
		}
		uniqueOrder = uniqueOrder[:uniqueN]
	}

	admitStage := t.stageAdmitFunc(g)
	if cap(g.rows.rows) == 0 && uniqueN <= len(g.rows.inlineRows) {
		g.rows.rows = g.rows.inlineRows[:uniqueN]
	} else if cap(g.rows.rows) < uniqueN {
		rowSize := uint64(unsafe.Sizeof(nativeJSONRow{}))
		if uint64(uniqueN) > ^uint64(0)/rowSize {
			return true, false, nil, memtable.ErrCOWCapacity
		}
		if err := t.admitStage(g, memtable.COWAllocationCharge(uint64(uniqueN)*rowSize)); err != nil {
			return true, false, nil, err
		}
		if t.pooled {
			g.rows.rows = t.allocBatchRows(uniqueN)
		} else {
			g.rows.rows = make([]nativeJSONRow, uniqueN)
		}
	} else {
		g.rows.rows = g.rows.rows[:uniqueN]
	}
	clear(g.rows.rows)
	if strictlySorted {
		for r := 0; r < uniqueN; r++ {
			g.rows.rows[r].id = ownedIDs[r]
		}
	} else {
		for r := 0; r < uniqueN; r++ {
			g.rows.rows[r].id = ownedIDs[uniqueOrder[r]]
		}
	}

	var unsortedOwnedIDs [][]byte
	if !strictlySorted && returnUnsortedOwnedIDs {
		unsortedOwnedIDs = make([][]byte, n)
		copy(unsortedOwnedIDs, ownedIDs)
	}

	// Zero-slice fast path when all input items collapse to 1 unique ID.
	if uniqueN == 1 {
		id := g.rows.rows[0].id
		entry, resolved, memErr := g.probe.domain.memoryEntry(id)
		if errors.Is(memErr, tree.ErrKeyNotFound) {
			return true, strictlySorted, unsortedOwnedIDs, nil
		}
		if memErr != nil {
			clear(g.rows.rows)
			g.rows.rows = g.rows.rows[:0]
			return true, false, nil, memErr
		}
		if !resolved {
			if !hasBaseRoot {
				return true, strictlySorted, unsortedOwnedIDs, nil
			}
			var found bool
			if physicalAdmitted, ok := g.probe.capture.(nativePhysicalAdmittedEntryReader); ok {
				var baseErr error
				entry, baseErr = physicalAdmitted.NativeEntryAtRootAdmitted(g.probe.domain.domain.baseRoot, id, admitStage)
				if errors.Is(baseErr, tree.ErrKeyNotFound) {
					return true, strictlySorted, unsortedOwnedIDs, nil
				}
				if baseErr != nil {
					clear(g.rows.rows)
					g.rows.rows = g.rows.rows[:0]
					return true, false, nil, baseErr
				}
				found = true
			} else {
				if cap(sc.missKeys) < 1 {
					sc.missKeys = make([][]byte, 1)
				} else {
					sc.missKeys = sc.missKeys[:1]
				}
				if cap(sc.missEntries) < 1 {
					sc.missEntries = make([]node.LeafEntry, 1)
				} else {
					sc.missEntries = sc.missEntries[:1]
					sc.missEntries[0] = node.LeafEntry{}
				}
				if cap(sc.missFound) < 1 {
					sc.missFound = make([]bool, 1)
				} else {
					sc.missFound = sc.missFound[:1]
					sc.missFound[0] = false
				}
				sc.missKeys[0] = id
				if baseErr := batchReader.NativeEntriesAtRootAdmitted(g.probe.domain.domain.baseRoot, sc.missKeys, sc.missEntries, sc.missFound, admitStage); baseErr != nil {
					clear(g.rows.rows)
					g.rows.rows = g.rows.rows[:0]
					return true, false, nil, baseErr
				}
				found = sc.missFound[0]
				entry = sc.missEntries[0]
			}
			if !found || entry.Flags&node.FlagTombstone != 0 {
				return true, strictlySorted, unsortedOwnedIDs, nil
			}
			if entry.Flags&node.FlagPointer != 0 {
				val, valErr := g.probe.readValue(entry.ValuePtr, admitStage)
				if valErr != nil {
					clear(g.rows.rows)
					g.rows.rows = g.rows.rows[:0]
					return true, false, nil, valErr
				}
				g.rows.rows[0].opening = val
				g.rows.rows[0].current = val
				g.rows.rows[0].currentExclusive = val != nil
			} else if entry.Value != nil {
				g.rows.rows[0].opening = entry.Value
				g.rows.rows[0].current = entry.Value
				g.rows.rows[0].currentExclusive = true
			}
			return true, strictlySorted, unsortedOwnedIDs, nil
		}
		if entry.Flags&node.FlagTombstone != 0 {
			return true, strictlySorted, unsortedOwnedIDs, nil
		}
		if entry.Flags&node.FlagPointer != 0 {
			val, valErr := g.probe.readValue(entry.ValuePtr, admitStage)
			if valErr != nil {
				clear(g.rows.rows)
				g.rows.rows = g.rows.rows[:0]
				return true, false, nil, valErr
			}
			g.rows.rows[0].opening = val
			g.rows.rows[0].current = val
			g.rows.rows[0].currentExclusive = val != nil
		} else if entry.Value != nil {
			if len(entry.Value) == 0 {
				g.rows.rows[0].opening = nonNilEmptyOpeningSentinel
				g.rows.rows[0].current = nonNilEmptyOpeningSentinel
				g.rows.rows[0].currentExclusive = true
			} else {
				if err := t.admitStage(g, memtable.COWAllocationCharge(uint64(len(entry.Value)))); err != nil {
					clear(g.rows.rows)
					g.rows.rows = g.rows.rows[:0]
					return true, false, nil, err
				}
				owned := t.allocSmallDocChunk(len(entry.Value))
				copy(owned, entry.Value)
				g.rows.rows[0].opening = owned
				g.rows.rows[0].current = owned
				g.rows.rows[0].currentExclusive = true
			}
		}
		return true, strictlySorted, unsortedOwnedIDs, nil
	}

	missRows := sc.missRows[:0]
	missKeys := sc.missKeys[:0]
	ptrTasks := sc.ptrTasks[:0]
	memInlineRows := sc.memInlineRows[:0]
	var totalMemInlineBytes uint64
	var separateMemInlineCharge uint64
	separateMemInlineOverflow := false
	for r := 0; r < uniqueN; r++ {
		id := g.rows.rows[r].id
		itemIdx := r
		if !strictlySorted {
			itemIdx = uniqueOrder[r]
		}
		entry, resolved, memErr := g.probe.domain.memoryEntry(id)
		if errors.Is(memErr, tree.ErrKeyNotFound) {
			continue
		}
		if memErr != nil {
			clear(g.rows.rows)
			g.rows.rows = g.rows.rows[:0]
			return true, false, nil, memErr
		}
		if resolved {
			if entry.Flags&node.FlagTombstone != 0 {
				continue
			}
			if entry.Flags&node.FlagPointer != 0 {
				if len(ptrTasks) == 0 && cap(ptrTasks) < uniqueN-r {
					ptrTasks = make([]nativePtrReadTask, 0, uniqueN-r)
				}
				ptrTasks = append(ptrTasks, nativePtrReadTask{itemIdx: itemIdx, rowIdx: r, ptr: entry.ValuePtr})
			} else if entry.Value != nil {
				if len(entry.Value) == 0 {
					g.rows.rows[r].opening = nonNilEmptyOpeningSentinel
					g.rows.rows[r].current = nonNilEmptyOpeningSentinel
					g.rows.rows[r].currentExclusive = true
				} else {
					valLen := uint64(len(entry.Value))
					if valLen > ^uint64(0)-totalMemInlineBytes {
						clear(g.rows.rows)
						g.rows.rows = g.rows.rows[:0]
						return true, false, nil, memtable.ErrCOWCapacity
					}
					totalMemInlineBytes += valLen
					if !separateMemInlineOverflow {
						c := memtable.COWAllocationCharge(valLen)
						if c > ^uint64(0)-separateMemInlineCharge {
							separateMemInlineOverflow = true
						} else {
							separateMemInlineCharge += c
						}
					}
					// Temporarily store the borrowed memtable slice in opening until
					// copied into owned admitted storage immediately after this loop.
					g.rows.rows[r].opening = entry.Value
					if len(memInlineRows) == 0 && cap(memInlineRows) < uniqueN-r {
						memInlineRows = make([]int, 0, uniqueN-r)
					}
					memInlineRows = append(memInlineRows, r)
				}
			}
			continue
		}
		if !hasBaseRoot {
			continue
		}
		if len(missRows) == 0 && cap(missRows) < uniqueN-r {
			missRows = make([]int, 0, uniqueN-r)
		}
		if len(missKeys) == 0 && cap(missKeys) < uniqueN-r {
			missKeys = make([][]byte, 0, uniqueN-r)
		}
		missRows = append(missRows, r)
		missKeys = append(missKeys, id)
	}
	sc.missRows = missRows
	sc.missKeys = missKeys
	sc.ptrTasks = ptrTasks
	sc.memInlineRows = memInlineRows
	if len(memInlineRows) > 0 {
		if totalMemInlineBytes > uint64(int(^uint(0)>>1)) {
			clear(g.rows.rows)
			g.rows.rows = g.rows.rows[:0]
			return true, false, nil, memtable.ErrCOWCapacity
		}
		inlineCharge, useSlab := nativeByteSlabVsSeparateCharge(totalMemInlineBytes, separateMemInlineCharge, separateMemInlineOverflow)
		if useSlab {
			if inlineCharge != 0 {
				if err := t.admitStage(g, inlineCharge); err != nil {
					clear(g.rows.rows)
					g.rows.rows = g.rows.rows[:0]
					return true, false, nil, err
				}
			}
			slab := t.allocSmallDocChunk(int(totalMemInlineBytes))
			off := 0
			for _, r := range memInlineRows {
				src := g.rows.rows[r].opening
				owned := slab[off : off+len(src) : off+len(src)]
				copy(owned, src)
				off += len(src)
				g.rows.rows[r].opening = owned
				g.rows.rows[r].current = owned
				g.rows.rows[r].currentExclusive = true
			}
		} else {
			chunks, chunkCharge, ok := planNativeByteSlabChunks(len(memInlineRows), func(i int) int {
				return len(g.rows.rows[memInlineRows[i]].opening)
			}, sc.inlineChunks[:0])
			sc.inlineChunks = chunks
			if !ok {
				clear(g.rows.rows)
				g.rows.rows = g.rows.rows[:0]
				return true, false, nil, memtable.ErrCOWCapacity
			}
			if chunkCharge != 0 {
				if err := t.admitStage(g, chunkCharge); err != nil {
					clear(g.rows.rows)
					g.rows.rows = g.rows.rows[:0]
					return true, false, nil, err
				}
			}
			start := 0
			for _, ch := range chunks {
				if ch.end-start == 1 {
					r := memInlineRows[start]
					src := g.rows.rows[r].opening
					owned := t.allocSmallDocChunk(len(src))
					copy(owned, src)
					g.rows.rows[r].opening = owned
					g.rows.rows[r].current = owned
					g.rows.rows[r].currentExclusive = true
				} else {
					slab := t.allocSmallDocChunk(ch.bytes)
					off := 0
					for i := start; i < ch.end; i++ {
						r := memInlineRows[i]
						src := g.rows.rows[r].opening
						owned := slab[off : off+len(src) : off+len(src)]
						copy(owned, src)
						off += len(src)
						g.rows.rows[r].opening = owned
						g.rows.rows[r].current = owned
						g.rows.rows[r].currentExclusive = true
					}
				}
				start = ch.end
			}
		}
	}
	if len(missKeys) > 0 {
		if cap(sc.missEntries) < len(missKeys) {
			sc.missEntries = make([]node.LeafEntry, len(missKeys))
		} else {
			sc.missEntries = sc.missEntries[:len(missKeys)]
			clear(sc.missEntries)
		}
		if cap(sc.missFound) < len(missKeys) {
			sc.missFound = make([]bool, len(missKeys))
		} else {
			sc.missFound = sc.missFound[:len(missKeys)]
			clear(sc.missFound)
		}
		missEntries := sc.missEntries
		missFound := sc.missFound
		if err := batchReader.NativeEntriesAtRootAdmitted(g.probe.domain.domain.baseRoot, missKeys, missEntries, missFound, admitStage); err != nil {
			g.rows.rows = g.rows.rows[:0]
			return true, false, nil, err
		}
		for m, r := range missRows {
			if !missFound[m] {
				continue
			}
			entry := missEntries[m]
			if entry.Flags&node.FlagTombstone != 0 {
				continue
			}
			if entry.Flags&node.FlagPointer != 0 {
				if rem := len(missRows) - m; len(ptrTasks)+rem > cap(ptrTasks) {
					if len(ptrTasks) == 0 {
						ptrTasks = make([]nativePtrReadTask, 0, rem)
					} else {
						grown := make([]nativePtrReadTask, len(ptrTasks), len(ptrTasks)+rem)
						copy(grown, ptrTasks)
						ptrTasks = grown
					}
				}
				itemIdx := r
				if !strictlySorted {
					itemIdx = uniqueOrder[r]
				}
				ptrTasks = append(ptrTasks, nativePtrReadTask{itemIdx: itemIdx, rowIdx: r, ptr: entry.ValuePtr})
			} else if entry.Value != nil {
				g.rows.rows[r].opening = entry.Value
				g.rows.rows[r].current = entry.Value
				g.rows.rows[r].currentExclusive = true
			}
		}
		sc.ptrTasks = ptrTasks
	}
	if len(ptrTasks) > 0 {
		// Sort pointer reads by (FileID, Offset, SubIndex) so all records
		// sharing a grouped value-log frame are processed back-to-back by one
		// worker, avoiding duplicate frame decodes and grouped-frame cache thrashing.
		if len(ptrTasks) >= 4 {
			sortNativePtrReadTasksByFrame(ptrTasks)
		}
		if cap(sc.ptrVals) < len(ptrTasks) {
			sc.ptrVals = make([][]byte, len(ptrTasks))
		} else {
			sc.ptrVals = sc.ptrVals[:len(ptrTasks)]
			clear(sc.ptrVals)
		}
		if cap(sc.ptrErrs) < len(ptrTasks) {
			sc.ptrErrs = make([]error, len(ptrTasks))
		} else {
			sc.ptrErrs = sc.ptrErrs[:len(ptrTasks)]
			clear(sc.ptrErrs)
		}
		ptrVals := sc.ptrVals
		ptrErrs := sc.ptrErrs
		physical, canParallel := g.probe.capture.(backenddb.NativePhysicalValueReader)
		cursorOpener, hasCursor := g.probe.capture.(nativePhysicalGroupedValueCursorOpener)
		if canParallel && len(ptrTasks) >= 2 {
			// Partition into contiguous (FileID, Offset) frame runs so each
			// grouped frame is owned by a single worker.
			frameStarts := sc.frameStarts[:0]
			frameStarts = append(frameStarts, 0)
			for k := 1; k < len(ptrTasks); k++ {
				prev := ptrTasks[k-1].ptr
				cur := ptrTasks[k].ptr
				if cur.FileID != prev.FileID || cur.Offset != prev.Offset {
					frameStarts = append(frameStarts, k)
				}
			}
			numFrames := len(frameStarts)
			frameStarts = append(frameStarts, len(ptrTasks))
			sc.frameStarts = frameStarts
			prefetchFrameRun := func(groupedCursor *lazyGroupedScanCursor, start, end int, admitFn func(uint64) error) {
				readWithCursorRelease := func(ptr page.ValuePtr) ([]byte, error) {
					val, err := physical.NativeValueAtPointer(ptr, admitFn)
					if errors.Is(err, memtable.ErrCOWCapacity) && groupedCursor.releaseAndDisable() {
						val, err = physical.NativeValueAtPointer(ptr, admitFn)
					}
					return val, err
				}
				if groupedCursor.opener != nil && !groupedCursor.disabled && page.ValuePtrIsGrouped(ptrTasks[start].ptr) {
					for k := start; k < end; k++ {
						if groupedCursor.disabled {
							ptrVals[k], ptrErrs[k] = physical.NativeValueAtPointer(ptrTasks[k].ptr, admitFn)
							if ptrErrs[k] != nil {
								return
							}
							continue
						}
						val, ok, err := groupedCursor.borrow(ptrTasks[k].ptr)
						if err != nil {
							ptrErrs[k] = err
							return
						}
						if ok {
							if len(val) == 0 {
								ptrVals[k] = []byte{}
								continue
							}
							if err := admitFn(memtable.COWAllocationCharge(uint64(len(val)))); err != nil {
								if errors.Is(err, memtable.ErrCOWCapacity) && groupedCursor.releaseAndDisable() {
									// Released the worker cursor (including selfLease
									// and any detached pins) so row-staging headroom
									// is reclaimed; fall back to ordinary pointer reads.
									ptrVals[k], ptrErrs[k] = physical.NativeValueAtPointer(ptrTasks[k].ptr, admitFn)
									if ptrErrs[k] != nil {
										return
									}
									continue
								}
								ptrErrs[k] = err
								return
							}
							owned := make([]byte, len(val))
							copy(owned, val)
							ptrVals[k] = owned
							continue
						}
						ptrVals[k], ptrErrs[k] = readWithCursorRelease(ptrTasks[k].ptr)
						if ptrErrs[k] != nil {
							return
						}
					}
					return
				}
				for k := start; k < end; k++ {
					ptrVals[k], ptrErrs[k] = readWithCursorRelease(ptrTasks[k].ptr)
					if ptrErrs[k] != nil {
						return
					}
				}
			}
			workers := min(numFrames, runtime.GOMAXPROCS(0))
			if workers > 16 {
				workers = 16
			}
			if workers < 2 {
				var groupedCursor lazyGroupedScanCursor
				if hasCursor {
					groupedCursor.opener = cursorOpener
					defer groupedCursor.close()
				}
				for f := 0; f < numFrames; f++ {
					prefetchFrameRun(&groupedCursor, frameStarts[f], frameStarts[f+1], admitStage)
				}
			} else {
				var admitMu sync.Mutex
				admitLocked := func(bytes uint64) error {
					admitMu.Lock()
					err := t.admitStage(g, bytes)
					admitMu.Unlock()
					return err
				}
				var nextFrame atomic.Int64
				runWorker := func() {
					var groupedCursor lazyGroupedScanCursor
					if hasCursor {
						groupedCursor.opener = cursorOpener
						defer groupedCursor.close()
					}
					for {
						f := int(nextFrame.Add(1) - 1)
						if f >= numFrames {
							return
						}
						prefetchFrameRun(&groupedCursor, frameStarts[f], frameStarts[f+1], admitLocked)
					}
				}
				var wg sync.WaitGroup
				wg.Add(workers - 1)
				dispatchNativePrefetchWorkers(workers-1, runWorker, &wg)
				runWorker()
				wg.Wait()
			}
		} else {
			for k, task := range ptrTasks {
				ptrVals[k], ptrErrs[k] = g.probe.readValue(task.ptr, admitStage)
			}
		}
		for k, task := range ptrTasks {
			if ptrErrs[k] != nil {
				g.rows.rows = g.rows.rows[:0]
				return true, false, nil, ptrErrs[k]
			}
			val := ptrVals[k]
			row := &g.rows.rows[task.rowIdx]
			row.opening = val
			row.current = val
			row.currentExclusive = val != nil
		}
	}
	return true, strictlySorted, unsortedOwnedIDs, nil
}

func (t *NativeJSONTxn) updatePrimaryOnlyBSONSetBatchInto(name string, input []BSONSetUpdateBatchItem) (result []UpdateBatchResult, resultErr error) {
	return t.updatePrimaryOnlyBSONSetBatchIntoDst(name, input, nil)
}

func (t *NativeJSONTxn) updatePrimaryOnlyBSONSetBatchIntoDst(name string, input []BSONSetUpdateBatchItem, resultDst []UpdateBatchResult) (result []UpdateBatchResult, resultErr error) {
	return t.updatePrimaryOnlyBSONSetBatchIntoDstWithOptions(name, input, resultDst, false)
}

func (t *NativeJSONTxn) updatePrimaryOnlyBSONSetBatchIntoDstWithOptions(name string, input []BSONSetUpdateBatchItem, resultDst []UpdateBatchResult, allowSkipOpeningClone bool) (result []UpdateBatchResult, resultErr error) {
	if t == nil {
		return nil, backenddb.ErrClosed
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.core == nil {
		return nil, backenddb.ErrClosed
	}
	if t.failure != nil {
		return nil, t.failure
	}
	defer func() {
		if resultErr != nil {
			t.failure = resultErr
		}
	}()
	g := t.binding(name)
	if g == nil || !nativeBSONSetMeta(&g.probe.meta) {
		return nil, errBSONSetRequiresBSONFormat
	}
	if len(input) == 0 {
		return nil, nil
	}
	controls, err := nativeTypedCheckedMul(uint64(len(input)), 2*preparedSemanticStreamMapEntryReserveBytes)
	if err != nil {
		return nil, err
	}
	var docIDCharge uint64
	for _, item := range input {
		n, err := nativeTypedCheckedMul(uint64(item.fieldCount()), uint64(unsafe.Sizeof(BSONSetField{}))+preparedSemanticStreamMapEntryReserveBytes+2)
		if err != nil {
			return nil, err
		}
		if err = nativeTypedCheckedAdd(&controls, n); err != nil {
			return nil, err
		}
		ids := memtable.COWAllocationCharge(uint64(len(item.DocumentID)))
		if ids > (^uint64(0)-docIDCharge)/2 {
			return nil, memtable.ErrCOWCapacity
		}
		docIDCharge += 2 * ids
	}
	extraCharge := memtable.COWAllocationCharge(controls)
	if docIDCharge > ^uint64(0)-extraCharge {
		return nil, memtable.ErrCOWCapacity
	}
	extraCharge += docIDCharge
	if err := t.admitRowControlsAndExtra(g, len(input), extraCharge); err != nil {
		return nil, err
	}
	// Fast path: when every item in a large sorted batch shares the exact same
	// pre-validated Spec (common for UpdateMany), validate strict ascending
	// unique DocumentIDs in O(N) without allocating a per-item specs slice.
	var (
		sharedSpec    bsonSetUpdate
		useSharedSpec bool
		specsBuf      [64]bsonSetUpdate
		specs         []bsonSetUpdate
	)
	if len(input) > len(specsBuf) {
		if s, ok, shareErr := validateSharedBSONSetUpdateSpec(input); shareErr != nil {
			return nil, shareErr
		} else if ok {
			sharedSpec = s
			useSharedSpec = true
		}
	}
	if !useSharedSpec {
		if len(input) <= len(specsBuf) {
			specs = specsBuf[:0]
		} else {
			specs = make([]bsonSetUpdate, 0, len(input))
		}
		specs, err = prepareBSONSetUpdateSpecsInto(input, specs)
		if err != nil {
			return nil, err
		}
	}

	g.resolvedFinal = nativeJSONResolvedFinalRows{}
	g.primaryOnlyBSONSet = false

	if cap(resultDst) >= len(input) {
		result = resultDst[:len(input)]
		clear(result)
	} else {
		result = make([]UpdateBatchResult, len(input))
	}
	var inlineDocs [64]commitlog.CollectionDocument
	var docs []commitlog.CollectionDocument
	if len(input) <= len(inlineDocs) {
		docs = inlineDocs[:0]
	} else {
		docs = make([]commitlog.CollectionDocument, 0, len(input))
	}
	hadPriorRowsOrMembers := len(g.rows.rows) != 0 || len(t.members) != 0
	var prefetched, directRowOrder bool
	if len(input) > 1 {
		prefetched, directRowOrder, err = t.prefetchNativeBSONSetBatchRows(g, input)
		if err != nil {
			return nil, err
		}
	}
	var inlineTrackedIDs [32][]byte
	var trackedIDs [][]byte
	if !prefetched && len(input) > 1 {
		allNonEmpty := true
		for i := range input {
			if len(input[i].DocumentID) == 0 {
				allNonEmpty = false
				break
			}
		}
		if allNonEmpty {
			if len(input) <= len(inlineTrackedIDs) {
				trackedIDs = inlineTrackedIDs[:len(input)]
			} else {
				trackedIDs = make([][]byte, len(input))
			}
			if err = t.trackPointDependenciesBatchInto(g.namespace(), txnhistory.PointEffect, len(input), func(i int) []byte {
				return input[i].DocumentID
			}, trackedIDs); err != nil {
				return nil, err
			}
		}
	}
	// On pooled multi-doc primary-only BSON updates with no text/vector
	// indexes, no typed/columnar storage, no active change streams, and no
	// RLS, the caller has already proven no mutated field touches any secondary
	// index and canFinalizePrimaryOnlyBSONSet handles missing/unmodified rows
	// without falling back to secondary-index diffing. row.opening bytes are
	// never read — only row.opening != nil is checked — so preserve existence
	// with a static sentinel instead of cloning the full document before
	// in-place BSON patching.
	skipOpeningClone := allowSkipOpeningClone && t.pooled && t.count == 1 && !hadPriorRowsOrMembers && len(input) > 1 &&
		len(g.probe.meta.TextIndexes) == 0 &&
		len(g.probe.meta.VectorIndexes) == 0 &&
		g.probe.meta.Options.ColumnSidecars == nil &&
		g.probe.meta.Options.RowSchema == nil &&
		nativeBSONSetMeta(&g.probe.meta)
	applyItems := func() (loopErr error) {
		activeIdx := -1
		inUserCallback := false
		defer func() {
			if recovered := recover(); recovered != nil {
				if inUserCallback && activeIdx >= 0 {
					loopErr = updateBatchItemError(activeIdx, collectionUpdatePanicError("structured", recovered))
					return
				}
				panic(recovered)
			}
		}()
		for i := range input {
			var row *nativeJSONRow
			if prefetched {
				if directRowOrder {
					row = &g.rows.rows[i]
				} else {
					row = g.rows.find(input[i].DocumentID)
				}
			} else if trackedIDs != nil {
				row, err = t.touchNativeRowTracked(g, trackedIDs[i], false, true)
				if err != nil {
					return err
				}
			} else {
				row, err = t.touchNativeRowWithOptions(g, input[i].DocumentID, false, true)
				if err != nil {
					return err
				}
			}
			if row == nil || row.current == nil {
				continue
			}
			if matchFn := input[i].Match; matchFn != nil {
				activeIdx = i
				inUserCallback = true
				matched, matchErr := matchFn(row.current)
				inUserCallback = false
				if matchErr != nil {
					return updateBatchItemError(i, matchErr)
				}
				if !matched {
					continue
				}
			}
			result[i].Matched = true
			var spec bsonSetUpdate
			if useSharedSpec {
				spec = sharedSpec
			} else {
				spec = specs[i]
			}
			triedSameShape := false
			pureAppend := false
			if row.currentExclusive && len(row.current) >= 4 && int(binary.LittleEndian.Uint32(row.current[:4])) == len(row.current) {
				if len(row.opening) > 0 && &row.opening[0] == &row.current[0] {
					if skipOpeningClone {
						row.opening = nonNilEmptyOpeningSentinel
					} else {
						row.opening = bytes.Clone(row.opening)
					}
				}
				triedSameShape = true
				modified, sameShape, isPureAppend, patchErr := spec.patchSameShapeOrDetectPureAppend(row.current)
				if patchErr != nil {
					return updateBatchItemError(i, patchErr)
				}
				if sameShape {
					if !modified {
						continue
					}
					// Once appended to docs, row.current is aliased by the staged
					// WAL member; clear currentExclusive so any duplicate key later
					// in the same batch allocates a fresh buffer instead of mutating
					// the earlier staged doc bytes.
					row.currentExclusive = false
					row.currentState = nil
					row.modified = true
					result[i].Modified = true
					docs = append(docs, commitlog.CollectionDocument{ID: row.id, Document: row.current})
					continue
				}
				pureAppend = isPureAppend
			}
			n := uint64(len(row.current)) + uint64(bsonSetReplacementSlackBytes)
			hasInc := spec.hasInc()
			for _, field := range spec.fields {
				valSize := uint64(len(field.Value.Value))
				if hasInc && valSize < 8 {
					valSize = 8
				}
				for _, size := range [...]uint64{2, uint64(len(field.Key)), valSize} {
					if err := nativeTypedCheckedAdd(&n, size); err != nil {
						return updateBatchItemError(i, err)
					}
				}
			}
			if n > uint64(int(^uint(0)>>1)) {
				return updateBatchItemError(i, memtable.ErrCOWCapacity)
			}
			if err := t.admitStage(g, memtable.COWAllocationCharge(n)); err != nil {
				return updateBatchItemError(i, err)
			}
			var document []byte
			var modified bool
			if pureAppend {
				document = spec.appendPureAppendReplacementWithCapHint(row.current, int(n))
				modified = true
			} else if triedSameShape {
				document, modified, err = callBSONSetUpdateAppendReplacementNoSameShapeWithCapHint(spec, row.current, int(n))
			} else {
				document, modified, err = callBSONSetUpdateAppendReplacementWithCapHint(spec, row.current, int(n))
			}
			if err != nil {
				return updateBatchItemError(i, err)
			}
			if !modified {
				continue
			}
			if len(document) == 0 {
				return updateBatchItemError(i, errors.New("changed replacement document cannot be empty"))
			}
			if len(row.current) < 4 || int(binary.LittleEndian.Uint32(row.current[:4])) != len(row.current) {
				if err := validateBSONReplacementPreservesID(row.current, document, collectionOptions{documentFormat: DocumentFormatBSON}); err != nil {
					return updateBatchItemError(i, err)
				}
			}
			row.current = document
			row.currentExclusive = false
			row.currentState = nil
			row.modified = true
			result[i].Modified = true
			docs = append(docs, commitlog.CollectionDocument{ID: row.id, Document: row.current})
		}
		return nil
	}
	if err = applyItems(); err != nil {
		return nil, err
	}
	if len(docs) == 0 {
		return result, nil
	}
	var payload []byte
	// Skip encoding the Command WAL payload only on private single-member pooled
	// transactions when Command WAL is disabled. Non-pooled transactions may add
	// additional members and run PlanCompositeMutationPayload at Commit.
	if t.db == nil || t.db.CommandWALEnabled() || !t.pooled || t.count != 1 || t.rawStaged || len(t.members) != 0 {
		if err = t.admitMemberPayload(g, docs, nil); err != nil {
			return nil, err
		}
		rawLen, _ := collectionBatchRawPayloadLen(g.name, docs)
		dst, usesUpdateBuf := t.acquireNativeMemberPayloadDst(rawLen)
		payload, err = commitlog.EncodeCollectionUpdateBatchByIDPayloadTo(dst, g.name, docs)
		if err != nil {
			return nil, err
		}
		if usesUpdateBuf {
			t.updatePayloadBuf = payload
			if len(payload) >= 4096 {
				t.precomputedPayloadCRC = commitlog.ChecksumCommandPayload(payload)
				t.hasPrecomputedPayloadCRC = true
			}
		}
	}
	if err = t.appendNativeMember(g, commitlog.CommandKindCollectionUpdateBatchByID, commitlog.PayloadFormatCollectionUpdateBatchByIDV1, payload); err != nil {
		return nil, err
	}
	allInPlace := !hadPriorRowsOrMembers && len(g.rows.rows) > 0
	modifiedCount := 0
	if allInPlace {
		for i := range g.rows.rows {
			row := &g.rows.rows[i]
			if row.opening == nil && row.current == nil {
				continue
			}
			if row.opening == nil || row.current == nil {
				allInPlace = false
				break
			}
			if row.modified {
				modifiedCount++
			}
		}
	}
	g.primaryOnlyBSONSet = allInPlace && modifiedCount > 0
	return result, nil
}

func (t *NativeJSONTxn) touchNativeRowWithInsertProbe(g *nativeJSONTxnBinding, id []byte, insert bool) (*nativeJSONRow, error) {
	return t.touchNativeRowWithOptions(g, id, insert, false)
}

func (t *NativeJSONTxn) touchNativeInsertRowTracked(g *nativeJSONTxnBinding, ownedID []byte) (*nativeJSONRow, error) {
	return t.touchNativeRowTracked(g, ownedID, true, false)
}

func (t *NativeJSONTxn) touchNativeRowWithOptions(g *nativeJSONTxnBinding, id []byte, insert, borrowInlineOpening bool) (*nativeJSONRow, error) {
	if len(id) == 0 {
		return nil, errors.New("collections: document id cannot be empty")
	}
	if err := t.trackRead(g, id); err != nil {
		return nil, err
	}
	ownedID := t.dependencies[len(t.dependencies)-1].Key
	return t.touchNativeRowTracked(g, ownedID, insert, borrowInlineOpening)
}

func (t *NativeJSONTxn) touchNativeRowTracked(g *nativeJSONTxnBinding, ownedID []byte, insert, borrowInlineOpening bool) (*nativeJSONRow, error) {
	if len(ownedID) == 0 {
		return nil, errors.New("collections: document id cannot be empty")
	}
	if row := g.rows.find(ownedID); row != nil {
		return row, nil
	}
	var (
		value                 []byte
		valueOwnedAndAdmitted bool
		valueExclusive        bool
		err                   error
	)
	// The transaction mutex excludes every use of this private probe. Borrow the
	// exact captured domain/scratch until touch copies it; public Get's output is
	// caller-owned and must not become an unadmitted internal temporary.
	if g.probe.domain.domain == nil {
		err = tree.ErrKeyNotFound
	} else {
		entry, resolved, memErr := g.probe.domain.memoryEntry(ownedID)
		err = memErr
		usedAdmittedPhysical := false
		if !resolved {
			if insert {
				if physical, ok := g.probe.capture.(backenddb.NativePhysicalReader); ok {
					// Reuse the original cut's admitted physical workspace for a
					// negative INSERT probe. A hit returns no inline bytes: retain
					// the full read below, including pointer errors and ownership.
					if _, probeErr := physical.NativeEntryAtRoot(g.probe.domain.domain.baseRoot, ownedID, false); probeErr != nil {
						err = probeErr
					}
				}
			} else if physicalAdmitted, ok := g.probe.capture.(nativePhysicalAdmittedEntryReader); ok {
				entry, err = physicalAdmitted.NativeEntryAtRootAdmitted(g.probe.domain.domain.baseRoot, ownedID, t.stageAdmitFunc(g))
				usedAdmittedPhysical = true
			}
			if !usedAdmittedPhysical && err == nil {
				scratch, scratchErr := g.probe.physicalScratch()
				if scratchErr != nil {
					err = scratchErr
				} else {
					entry, err = g.probe.domain.baseEntry(ownedID, scratch, g.probe.readLeaf)
				}
			}
		}
		if err == nil {
			if entry.Flags&node.FlagTombstone != 0 {
				err = tree.ErrKeyNotFound
			} else if entry.Flags&node.FlagPointer != 0 {
				value, err = g.probe.readValue(entry.ValuePtr, t.stageAdmitFunc(g))
				if !insert && err == nil && value != nil {
					valueOwnedAndAdmitted = true
					valueExclusive = true
				}
			} else {
				value = entry.Value
				if (usedAdmittedPhysical || (borrowInlineOpening && resolved)) && value != nil {
					valueOwnedAndAdmitted = true
					valueExclusive = usedAdmittedPhysical
				}
			}
		}
	}
	if errors.Is(err, tree.ErrKeyNotFound) {
		value = nil
		valueOwnedAndAdmitted = false
		valueExclusive = false
	} else if err != nil {
		return nil, err
	}
	row, err := g.rows.insertTouchedOwnedWithTxn(t, g, ownedID, value, true, valueOwnedAndAdmitted)
	if err != nil {
		return nil, err
	}
	if row != nil && valueExclusive {
		row.currentExclusive = true
	}
	return row, nil
}

// collectionBatchRawPayloadLen returns the exact version-1 raw byte length
// produced by commitlog.EncodeCollectionInsertBatchByIDPayloadTo /
// EncodeCollectionUpdateBatchByIDPayloadTo for (name, docs).
func collectionBatchRawPayloadLen(name string, docs []commitlog.CollectionDocument) (int, bool) {
	n := uint64(10 + len(name))
	for _, doc := range docs {
		extra := uint64(8) + uint64(len(doc.ID)) + uint64(len(doc.Document))
		if extra > ^uint64(0)-n {
			return 0, false
		}
		n += extra
	}
	if n > uint64(int(^uint(0)>>1)) {
		return 0, false
	}
	return int(n), true
}

// acquireNativeMemberPayloadDst returns a pooled destination slice for encoding
// one Command WAL member payload in t without aliasing any earlier live member
// in t.members:
//   - Member 0 of a pooled non-raw transaction (`!t.rawStaged && len(t.members) == 0`)
//     reuses `t.updatePayloadBuf[:0]` (retained up to 256 KiB across pooled txns).
//   - Subsequent members (`len(t.members) > 0` or `t.rawStaged`) of a pooled
//     transaction acquire an exclusive, non-aliasing chunk from `t.depKeyChunks`
//     (bounded to 128 KiB total and reset only on releaseStageBuffersBeforeDurableWait
//     / closeLocked after WAL encoding and composite payload assembly complete).
func (t *NativeJSONTxn) acquireNativeMemberPayloadDst(rawLen int) (dst []byte, usesUpdateBuf bool) {
	if !t.pooled {
		return nil, false
	}
	if !t.rawStaged && len(t.members) == 0 {
		return t.updatePayloadBuf[:0], true
	}
	if rawLen > 0 {
		return t.allocDepKeyChunk(rawLen)[:0], false
	}
	return nil, false
}

func (t *NativeJSONTxn) appendNativeMember(g *nativeJSONTxnBinding, kind commitlog.CommandKind, format commitlog.PayloadFormat, payload []byte) error {
	limit := commitlog.MaxCompositeMutationMembersV1
	if t.rawStaged {
		limit--
	}
	if len(t.members) >= limit {
		return backenddb.ErrNativeSemanticUnsupported
	}
	if len(t.members) == cap(t.members) {
		capacity := cap(t.members) * 2
		if capacity == 0 {
			capacity = 1
		}
		if capacity > limit {
			capacity = limit
		}
		n := memtable.COWAllocationCharge(uint64(capacity) * uint64(unsafe.Sizeof(commitlog.CompositeMutationMember{})))
		if n > ^uint64(0)-t.charge {
			return memtable.ErrCOWCapacity
		}
		if err := t.resizeLease(t.charge + n); err != nil {
			return err
		}
		t.charge += n
		next := make([]commitlog.CompositeMutationMember, len(t.members), capacity)
		copy(next, t.members)
		t.members = next
	}
	t.members = append(t.members, commitlog.CompositeMutationMember{Kind: kind, PayloadFormat: format, Incarnation: g.incarnation, Payload: payload})
	if len(t.members) > 1 {
		t.precomputedPayloadCRC = 0
		t.hasPrecomputedPayloadCRC = false
	}
	return nil
}
func (t *NativeJSONTxn) stageNativeInsert(g *nativeJSONTxnBinding, ids, documents [][]byte) error {
	if len(ids) == 0 || len(ids) != len(documents) {
		return backenddb.ErrNativeSemanticUnsupported
	}
	g.resolvedFinal = nativeJSONResolvedFinalRows{}
	g.primaryOnlyBSONSet = false
	var idOnlyCharge uint64
	for i := range ids {
		idCharge := memtable.COWAllocationCharge(uint64(len(ids[i])))
		if idCharge > ^uint64(0)/2 || 2*idCharge > ^uint64(0)-idOnlyCharge {
			return memtable.ErrCOWCapacity
		}
		idOnlyCharge += 2 * idCharge
	}
	if err := t.admitRowControlsAndExtra(g, len(ids), idOnlyCharge); err != nil {
		return err
	}
	planner, err := nativeJSONInsertPlannerForSchema(g.probe.collection.schema, g.probe.meta)
	if err != nil {
		return err
	}
	if g.trustedBSON && normalizedDocumentFormat(planner.options.documentFormat) == DocumentFormatBSON {
		planner.options.trustedBSONDocuments = true
	}
	runtimes, err := planner.indexRuntimes()
	if err != nil {
		return err
	}
	// Reuse maintained normalization, scalar validation and ID rules here. Full
	// primary/secondary effects and uniqueness are computed once from opening
	// to final rows at Commit; a transient unique value may disappear later.
	// Validate IDs before cloning once into trackPointDependenciesBatchInto's
	// contiguous owned key slab (eliminating the redundant cloneBatchDocumentIDs copy).
	totalIDBytes := 0
	maxInt := int(^uint(0) >> 1)
	for _, id := range ids {
		if len(id) == 0 {
			return errors.New("collections: document id cannot be empty")
		}
		if len(id) > maxInt-totalIDBytes {
			return errors.New("collections: total document id bytes exceed maximum supported size")
		}
		totalIDBytes += len(id)
	}
	normalized, options, err := t.prepareTemplateDocumentsWithTxnScratch(g, documents, planner.options)
	planner.options = options
	if err != nil {
		return err
	}
	var (
		orderHolder      *[]int
		trackedIDsHolder *[][]byte
		docsHolder       *[]commitlog.CollectionDocument
		inlineIDsLen     int
		inlineDocsLen    int
	)
	defer func() {
		if orderHolder != nil {
			nativeStageIntPool.put(orderHolder)
		}
		if inlineIDsLen > 0 {
			clear(t.inlineStageIDs[:inlineIDsLen])
		} else if trackedIDsHolder != nil {
			nativeStageByteSlicesPool.put(trackedIDsHolder)
		}
		if inlineDocsLen > 0 {
			clear(t.inlineStageDocs[:inlineDocsLen])
		} else if docsHolder != nil {
			nativeStageDocsPool.put(docsHolder)
		}
	}()
	var order []int
	if len(ids) > 1 {
		for i := 1; i < len(ids); i++ {
			if bytes.Compare(ids[i-1], ids[i]) > 0 {
				if len(ids) <= len(t.inlineStageOrder) {
					order = t.inlineStageOrder[:len(ids)]
				} else {
					orderHolder, order = nativeStageIntPool.getLen(len(ids))
				}
				for j := range order {
					order[j] = j
				}
				slices.SortFunc(order, func(a, b int) int {
					return bytes.Compare(ids[a], ids[b])
				})
				break
			}
		}
		for i := 1; i < len(ids); i++ {
			if bytes.Equal(ids[orderedItemIndex(order, i-1)], ids[orderedItemIndex(order, i)]) {
				return ErrDuplicateDocumentID
			}
		}
	}
	isTemplateV1 := normalizedDocumentFormat(planner.options.documentFormat) == DocumentFormatTemplateV1
	var totalDocBytes int
	var separateDocCharge uint64
	separateDocOverflow := false
	for i := range ids {
		origIdx := orderedItemIndex(order, i)
		doc := normalized[origIdx]
		if doc == nil {
			return backenddb.ErrNativeSemanticUnsupported
		}
		if len(doc) > maxInt-totalDocBytes {
			return memtable.ErrCOWCapacity
		}
		totalDocBytes += len(doc)
		if len(doc) > 0 && !separateDocOverflow {
			c := memtable.COWAllocationCharge(uint64(len(doc)))
			if c > ^uint64(0)-separateDocCharge {
				separateDocOverflow = true
			} else {
				separateDocCharge += c
			}
		}
	}
	var trackedIDs [][]byte
	if len(ids) <= len(t.inlineStageIDs) {
		trackedIDs = t.inlineStageIDs[:len(ids)]
		inlineIDsLen = len(ids)
	} else {
		trackedIDsHolder, trackedIDs = nativeStageByteSlicesPool.getLen(len(ids))
	}
	if order == nil {
		err = t.trackPointDependenciesSliceInto(g.namespace(), txnhistory.PointEffect, ids, trackedIDs)
	} else {
		err = t.trackPointDependenciesBatchInto(g.namespace(), txnhistory.PointEffect, len(ids), func(i int) []byte {
			return ids[order[i]]
		}, trackedIDs)
	}
	if err != nil {
		return err
	}
	var (
		docSlab         []byte
		useSingleSlab   bool
		inlineChunksBuf [32]nativeByteSlabChunk
		docChunks       []nativeByteSlabChunk
	)
	if totalDocBytes > 0 {
		var docAllocCharge uint64
		docAllocCharge, useSingleSlab = nativeByteSlabVsSeparateCharge(uint64(totalDocBytes), separateDocCharge, separateDocOverflow)
		if useSingleSlab {
			if err = t.admitStage(g, docAllocCharge); err != nil {
				return err
			}
			docSlab = t.allocSmallDocChunk(totalDocBytes)
		} else {
			// A single contiguous slab would cost strictly more COW bytes than
			// separate copies under allocator size-class rounding. Partition into
			// bounded slab chunks whose total COW charge is guaranteed <= separateDocCharge
			// so later mandatory reservations are never starved while avoiding O(N)
			// per-document bytes.Clone allocations.
			var ok bool
			docChunks, docAllocCharge, ok = planNativeByteSlabChunks(len(ids), func(k int) int {
				return len(normalized[orderedItemIndex(order, k)])
			}, inlineChunksBuf[:0])
			if !ok {
				return memtable.ErrCOWCapacity
			}
			if err = t.admitStage(g, docAllocCharge); err != nil {
				return err
			}
		}
	}
	docOff := 0
	chunkIdx := 0
	var chunkSlab []byte
	chunkOff := 0
	var docs []commitlog.CollectionDocument
	if len(ids) <= len(t.inlineStageDocs) {
		docs = t.inlineStageDocs[:len(ids)]
		inlineDocsLen = len(ids)
	} else {
		docsHolder, docs = nativeStageDocsPool.getLen(len(ids))
	}
	allAbsentAboveTail := false
	if len(ids) >= 2 && len(g.rows.rows) == 0 && g.probe.domain.domain != nil {
		if !g.probe.domain.hasBase {
			foundEntry, foundGE := g.probe.domain.domain.seekMemoryGE(trackedIDs[0], nil)
			allAbsentAboveTail = !foundGE || bytes.Compare(foundEntry.Key, trackedIDs[len(trackedIDs)-1]) > 0
		} else {
			hadScratch := g.probe.scratch != nil
			if scratch, sErr := g.probe.physicalScratch(); sErr == nil {
				foundEntry, foundGE, seekErr := g.probe.domain.seekGE(trackedIDs[0], nil, scratch, g.probe.readLeaf)
				allAbsentAboveTail = seekErr == nil && (!foundGE || bytes.Compare(foundEntry.Key, trackedIDs[len(trackedIDs)-1]) > 0)
				if !hadScratch {
					if lease := g.probe.detachScratch(); lease != nil {
						lease.Close()
					}
				}
			}
		}
	}
	for i := range ids {
		origIdx := orderedItemIndex(order, i)
		doc := normalized[origIdx]
		state, err := t.validateDocument(g, doc, runtimes, planner.options, len(ids)-i)
		if err != nil {
			return err
		}
		var row *nativeJSONRow
		if allAbsentAboveTail {
			row, err = g.rows.insertTouchedOwnedWithTxn(t, g, trackedIDs[i], nil, true, false)
		} else {
			row, err = t.touchNativeInsertRowTracked(g, trackedIDs[i])
		}
		if err != nil {
			return err
		}
		if row.current != nil {
			return ErrDocumentExists
		}
		if len(doc) > 0 {
			if useSingleSlab {
				copied := docSlab[docOff : docOff+len(doc) : docOff+len(doc)]
				copy(copied, doc)
				docOff += len(doc)
				row.current = copied
			} else {
				ch := docChunks[chunkIdx]
				if chunkSlab == nil {
					chunkSlab = t.allocSmallDocChunk(ch.bytes)
					chunkOff = 0
				}
				copied := chunkSlab[chunkOff : chunkOff+len(doc) : chunkOff+len(doc)]
				copy(copied, doc)
				chunkOff += len(doc)
				row.current = copied
			}
		} else {
			row.current = nonNilEmptyOpeningSentinel
		}
		if !useSingleSlab && totalDocBytes > 0 && i+1 == docChunks[chunkIdx].end {
			chunkIdx++
			chunkSlab = nil
		}
		row.currentState = state
		canonical := row.current
		if isTemplateV1 {
			canonical = documents[origIdx]
		}
		docs[i] = commitlog.CollectionDocument{ID: row.id, Document: canonical}
	}
	if err = t.admitMemberPayload(g, docs, nil); err != nil {
		return err
	}
	compressWAL := t.db != nil && t.db.CommandWALEnabled() && t.db.DurabilityMode() == backenddb.DurabilityDurable
	rawLen, _ := collectionBatchRawPayloadLen(g.name, docs)
	var payload []byte
	var releaseWorkspace func()
	if compressWAL {
		var wsErr error
		releaseWorkspace, wsErr = t.admitMemberCompressionWorkspace(g, docs)
		if wsErr != nil {
			if !errors.Is(wsErr, memtable.ErrCOWCapacity) {
				return wsErr
			}
			// Optional compression workspace failed admission after the raw
			// member was already admitted; fall back to uncompressed raw v1.
			compressWAL = false
		}
	}
	dst, usesUpdateBuf := t.acquireNativeMemberPayloadDst(rawLen)
	if compressWAL {
		var counters compresspolicy.BoundedDecisionCounters
		payload, counters, err = commitlog.EncodeCollectionInsertBatchByIDPayloadWithPolicyAndStatsTo(
			dst, g.name, docs, compresspolicy.GoalAuto, compresspolicy.DurabilityStrictFsync,
		)
		if releaseWorkspace != nil {
			releaseWorkspace()
		}
		if err == nil {
			if usesUpdateBuf {
				t.updatePayloadBuf = payload
			}
			t.db.RecordCommandWALDecision(counters)
		}
	} else {
		payload, err = commitlog.EncodeCollectionInsertBatchByIDPayloadTo(dst, g.name, docs)
		if err == nil && usesUpdateBuf {
			t.updatePayloadBuf = payload
			if len(payload) >= 4096 {
				t.precomputedPayloadCRC = commitlog.ChecksumCommandPayload(payload)
				t.hasPrecomputedPayloadCRC = true
			}
		}
	}
	if err != nil {
		return err
	}
	return t.appendNativeMember(g, commitlog.CommandKindCollectionInsertBatchByID, commitlog.PayloadFormatCollectionInsertBatchByIDV1, payload)
}

// UpdateBatch/DeleteBatch share the same staged row source as Insert/Get. Only
// immutable final documents or IDs enter canonical members, never callbacks.
func (t *NativeJSONTxn) UpdateBatch(items []UpdateBatchItem) ([]UpdateBatchResult, error) {
	return t.UpdateBatchInto("", items)
}
func (t *NativeJSONTxn) UpdateBatchInto(name string, items []UpdateBatchItem) (result []UpdateBatchResult, resultErr error) {
	return t.updateBatchInto(name, items, false)
}

func validateUpdateBatchItemsFast(items []UpdateBatchItem) error {
	if len(items) == 0 {
		return nil
	}
	if len(items) == 1 {
		if len(items[0].DocumentID) == 0 {
			return fmt.Errorf("collections: document id cannot be empty at index 0")
		}
		if items[0].Update == nil {
			return fmt.Errorf("collections: update function is nil at index 0")
		}
		return nil
	}
	sortedUnique := true
	for i := range items {
		if len(items[i].DocumentID) == 0 {
			return fmt.Errorf("collections: document id cannot be empty at index %d", i)
		}
		if items[i].Update == nil {
			return fmt.Errorf("collections: update function is nil at index %d", i)
		}
		if i > 0 && bytes.Compare(items[i-1].DocumentID, items[i].DocumentID) >= 0 {
			sortedUnique = false
			break
		}
	}
	if sortedUnique {
		return nil
	}
	seen := make(map[string]struct{}, len(items))
	for i := range items {
		if len(items[i].DocumentID) == 0 {
			return fmt.Errorf("collections: document id cannot be empty at index %d", i)
		}
		if items[i].Update == nil {
			return fmt.Errorf("collections: update function is nil at index %d", i)
		}
		key := unsafeStringFromBytes(items[i].DocumentID)
		if _, ok := seen[key]; ok {
			return fmt.Errorf("%w at index %d", ErrDuplicateDocumentID, i)
		}
		seen[key] = struct{}{}
	}
	return nil
}

func (t *NativeJSONTxn) updateBatchInto(name string, items []UpdateBatchItem, primaryOnlyBSONSet bool) (result []UpdateBatchResult, resultErr error) {
	if t == nil {
		return nil, backenddb.ErrClosed
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.core == nil {
		return nil, backenddb.ErrClosed
	}
	if t.failure != nil {
		return nil, t.failure
	}
	defer func() {
		if resultErr != nil {
			t.failure = resultErr
		}
	}()
	g := t.binding(name)
	if g == nil {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	if columnStoreOmitPrimaryKeyIndex(g.probe.meta) {
		return nil, ErrPrimaryKeyIndexOmitted
	}
	if g.probe.meta.Options.ColumnStore != nil && !nativeOrdinaryColumnGraphMeta(g.probe.meta) {
		g.primaryOnlyBSONSet = false
		return t.stageNativeTypedUpdate(g, items)
	}
	if len(items) == 0 {
		return nil, nil
	}
	g.resolvedFinal = nativeJSONResolvedFinalRows{}
	g.primaryOnlyBSONSet = false
	primaryOnlyBSONSet = primaryOnlyBSONSet &&
		len(g.rows.rows) == 0 &&
		len(t.members) == 0 &&
		nativeBSONSetMeta(&g.probe.meta) &&
		len(g.probe.meta.TextIndexes) == 0 &&
		len(g.probe.meta.VectorIndexes) == 0 &&
		g.typed == nil &&
		g.projection == nil &&
		len(g.templateRecords) == 0
	var docIDCharge uint64
	for _, item := range items {
		ids := memtable.COWAllocationCharge(uint64(len(item.DocumentID)))
		if ids > (^uint64(0)-docIDCharge)/2 {
			return nil, memtable.ErrCOWCapacity
		}
		docIDCharge += 2 * ids
	}
	if err := t.admitRowControlsAndExtra(g, len(items), docIDCharge); err != nil {
		return nil, err
	}
	var err error
	if !primaryOnlyBSONSet {
		if err = validateUpdateBatchItemsFast(items); err != nil {
			return nil, err
		}
	}
	result = make([]UpdateBatchResult, len(items))
	var singleDoc [1]commitlog.CollectionDocument
	var docs []commitlog.CollectionDocument
	if len(items) <= len(singleDoc) {
		docs = singleDoc[:0]
	} else {
		docs = make([]commitlog.CollectionDocument, 0, len(items))
	}
	var (
		planner  insertBatchPlanner
		runtimes []indexRuntime
	)
	if primaryOnlyBSONSet {
		planner.options = collectionOptions{documentFormat: DocumentFormatBSON}
	} else {
		planner, err = nativeJSONInsertPlannerForSchema(g.probe.collection.schema, g.probe.meta)
		if err != nil {
			return nil, err
		}
		runtimes, err = planner.indexRuntimes()
		if err != nil {
			return nil, err
		}
	}
	templateBatch := !primaryOnlyBSONSet && normalizedDocumentFormat(planner.options.documentFormat) == DocumentFormatTemplateV1
	var changedIndices []int
	if templateBatch {
		for _, size := range [2]uint64{uint64(unsafe.Sizeof(int(0))), uint64(unsafe.Sizeof([]byte{}))} {
			if err = admitNativeInsertArray(len(items), size, func(n uint64) error { return t.admitStage(g, n) }); err != nil {
				return nil, err
			}
		}
		changedIndices = make([]int, 0, len(items))
	}
	var prefetched, directRowOrder bool
	var prefetchedUnsortedIDs [][]byte
	if len(items) > 1 {
		if primaryOnlyBSONSet {
			prefetched, directRowOrder, err = t.prefetchNativeUpdateBatchRows(g, items)
		} else {
			prefetched, directRowOrder, prefetchedUnsortedIDs, err = t.prefetchNativeUpdateBatchRowsWithOwnedIDs(g, items)
		}
		if err != nil {
			return nil, err
		}
	}
	var inlineTrackedIDs [32][]byte
	var trackedIDs [][]byte
	if !prefetched && len(items) > 1 {
		allNonEmpty := true
		for i := range items {
			if len(items[i].DocumentID) == 0 {
				allNonEmpty = false
				break
			}
		}
		if allNonEmpty {
			if len(items) <= len(inlineTrackedIDs) {
				trackedIDs = inlineTrackedIDs[:len(items)]
			} else {
				trackedIDs = make([][]byte, len(items))
			}
			if err = t.trackPointDependenciesBatchInto(g.namespace(), txnhistory.PointEffect, len(items), func(i int) []byte {
				return items[i].DocumentID
			}, trackedIDs); err != nil {
				return nil, err
			}
		}
	}
	var (
		inlineCallbacks [1]struct {
			update                   func([]byte) ([]byte, bool, error)
			checkPreparedReplacement func([]byte, templateV1Resolver) error
		}
		callbacks []struct {
			update                   func([]byte) ([]byte, bool, error)
			checkPreparedReplacement func([]byte, templateV1Resolver) error
		}
	)
	if !primaryOnlyBSONSet {
		if len(items) == 1 {
			callbacks = inlineCallbacks[:1]
		} else {
			callbacks = make([]struct {
				update                   func([]byte) ([]byte, bool, error)
				checkPreparedReplacement func([]byte, templateV1Resolver) error
			}, len(items))
		}
		for i := range items {
			callbacks[i].update = items[i].Update
			callbacks[i].checkPreparedReplacement = items[i].checkPreparedReplacement
		}
	}
	var singleDocInput [1][]byte
	isJSONFormat := !primaryOnlyBSONSet && !templateBatch && normalizedDocumentFormat(planner.options.documentFormat) == DocumentFormatJSON
	for i := range items {
		var row *nativeJSONRow
		if prefetched {
			if directRowOrder {
				row = &g.rows.rows[i]
			} else if prefetchedUnsortedIDs != nil {
				row = g.rows.find(prefetchedUnsortedIDs[i])
			} else {
				row = g.rows.find(items[i].DocumentID)
			}
		} else if trackedIDs != nil {
			row, err = t.touchNativeRowTracked(g, trackedIDs[i], false, false)
			if err != nil {
				return nil, err
			}
		} else {
			row, err = t.touchNativeRow(g, items[i].DocumentID)
			if err != nil {
				return nil, err
			}
		}
		if row.current == nil {
			continue
		}
		result[i].Matched = true
		var (
			document []byte
			modified bool
		)
		if primaryOnlyBSONSet {
			// prepareNativeBSONSetItems callbacks only read current and write into
			// a freshly admitted replacement slice, so no defensive clone is needed.
			document, modified, err = callCollectionUpdateCallback(items[i].Update, row.current)
		} else {
			// A callback may mutate or retain its input past return. Give each
			// ordinary callback its own cloned backing array, admitting this
			// row's clone charge right before its callback so later rows never
			// consume headroom before earlier callbacks run.
			if err = t.admitStage(g, memtable.COWAllocationCharge(uint64(len(row.current)))); err != nil {
				return nil, err
			}
			document, modified, err = callCollectionUpdateCallback(callbacks[i].update, bytes.Clone(row.current))
		}
		if err != nil {
			if errors.Is(err, errRLSHiddenTarget) {
				result[i].Matched = false
				continue
			}
			return nil, updateBatchItemError(i, err)
		}
		if !modified {
			continue
		}
		if len(document) == 0 {
			return nil, updateBatchItemError(i, errors.New("changed replacement document cannot be empty"))
		}
		if err := validateBSONReplacementPreservesID(row.current, document, planner.options); err != nil {
			return nil, updateBatchItemError(i, err)
		}
		if primaryOnlyBSONSet {
			row.current = document
			row.currentState = nil
			row.modified = true
			result[i].Modified = true
			docs = append(docs, commitlog.CollectionDocument{ID: row.id, Document: row.current})
			continue
		}
		if err = t.admitRowDocument(g, row.id, document); err != nil {
			return nil, err
		}
		// Copy callback-owned bytes before invoking another callback. Use exact-size
		// copies because later callback replacement sizes and input-clone charges are
		// unknown at this point, so unused speculative tail bytes must never starve
		// a subsequent callback's admission under tight COW budgets. Template
		// envelopes must be prepared together: a TD1H replacement may precede
		// its defining TD1I envelope later in this same UpdateBatch member.
		ownedDocument := bytes.Clone(document)
		if templateBatch {
			docs = append(docs, commitlog.CollectionDocument{ID: row.id, Document: ownedDocument})
			changedIndices = append(changedIndices, i)
			continue
		}
		var preparedDoc []byte
		if isJSONFormat {
			preparedDoc = ownedDocument
		} else {
			singleDocInput[0] = ownedDocument
			normalized, options, err := t.prepareTemplateDocuments(g, singleDocInput[:], planner.options)
			planner.options = options
			if err != nil {
				return nil, updateBatchItemError(i, err)
			}
			preparedDoc = normalized[0]
		}
		if check := callbacks[i].checkPreparedReplacement; check != nil {
			if err := callCollectionPreparedCheck(check, preparedDoc, planner.options.templateResolver); err != nil {
				return nil, updateBatchItemError(i, err)
			}
		}
		state, err := t.validateDocument(g, preparedDoc, runtimes, planner.options, len(items)-i)
		if err != nil {
			return nil, updateBatchItemError(i, err)
		}
		row.current = preparedDoc
		row.currentState = state
		result[i].Modified = true
		docs = append(docs, commitlog.CollectionDocument{ID: row.id, Document: row.current})
	}
	if len(docs) == 0 {
		return result, nil
	}
	if templateBatch {
		// The input header backing was admitted with the item indices above;
		// the original envelope copies stay owned through canonical encoding.
		inputs := make([][]byte, len(docs))
		for i := range docs {
			inputs[i] = docs[i].Document
		}
		normalized, options, err := t.prepareTemplateDocuments(g, inputs, planner.options)
		if err != nil {
			return nil, fmt.Errorf("collections: update batch replacement prepare: %w", err)
		}
		planner.options = options
		for i, document := range normalized {
			if check := callbacks[changedIndices[i]].checkPreparedReplacement; check != nil {
				if err := callCollectionPreparedCheck(check, document, planner.options.templateResolver); err != nil {
					return nil, updateBatchItemError(changedIndices[i], err)
				}
			}
			state, err := t.validateDocument(g, document, runtimes, planner.options, len(docs)-i)
			if err != nil {
				return nil, updateBatchItemError(changedIndices[i], err)
			}
			// Later touches may grow or shift the sorted row slice. Only the
			// separately owned ID survives that movement, never a saved row pointer.
			row := g.rows.find(docs[i].ID)
			if row == nil {
				return nil, backenddb.ErrNativeSemanticUnsupported
			}
			row.current = document
			row.currentState = state
			result[changedIndices[i]].Modified = true
		}
	}
	if err = t.appendNativeUpdateBatchMember(g, docs, false); err != nil {
		return nil, err
	}
	if primaryOnlyBSONSet {
		allInPlace := len(g.rows.rows) > 0
		modifiedCount := 0
		for i := range g.rows.rows {
			row := &g.rows.rows[i]
			if row.opening == nil && row.current == nil {
				continue
			}
			if row.opening == nil || row.current == nil {
				allInPlace = false
				break
			}
			if row.modified {
				modifiedCount++
			}
		}
		g.primaryOnlyBSONSet = allInPlace && modifiedCount > 0
	}
	return result, nil
}

func (t *NativeJSONTxn) appendNativeUpdateBatchMember(g *nativeJSONTxnBinding, docs []commitlog.CollectionDocument, skipWALCompress bool) error {
	if err := t.admitMemberPayload(g, docs, nil); err != nil {
		return err
	}
	compressWAL := !skipWALCompress && t.db != nil && t.db.CommandWALEnabled() && t.db.DurabilityMode() == backenddb.DurabilityDurable
	var (
		payload          []byte
		releaseWorkspace func()
		err              error
	)
	if compressWAL {
		var wsErr error
		releaseWorkspace, wsErr = t.admitMemberCompressionWorkspace(g, docs)
		if wsErr != nil {
			if !errors.Is(wsErr, memtable.ErrCOWCapacity) {
				return wsErr
			}
			// Optional compression workspace failed admission after the raw
			// member was already admitted; fall back to uncompressed raw v1.
			compressWAL = false
		}
	}
	rawLen, _ := collectionBatchRawPayloadLen(g.name, docs)
	dst, usesUpdateBuf := t.acquireNativeMemberPayloadDst(rawLen)
	if compressWAL {
		var counters compresspolicy.BoundedDecisionCounters
		payload, counters, err = commitlog.EncodeCollectionUpdateBatchByIDPayloadWithPolicyAndStatsTo(
			dst, g.name, docs, compresspolicy.GoalAuto, compresspolicy.DurabilityStrictFsync,
		)
		if releaseWorkspace != nil {
			releaseWorkspace()
		}
		if err == nil {
			if usesUpdateBuf {
				t.updatePayloadBuf = payload
			}
			t.db.RecordCommandWALDecision(counters)
		}
	} else {
		payload, err = commitlog.EncodeCollectionUpdateBatchByIDPayloadTo(dst, g.name, docs)
		if err == nil && usesUpdateBuf {
			t.updatePayloadBuf = payload
			if len(payload) >= 4096 {
				t.precomputedPayloadCRC = commitlog.ChecksumCommandPayload(payload)
				t.hasPrecomputedPayloadCRC = true
			}
		}
	}
	if err != nil {
		return err
	}
	return t.appendNativeMember(g, commitlog.CommandKindCollectionUpdateBatchByID, commitlog.PayloadFormatCollectionUpdateBatchByIDV1, payload)
}

func validateReplaceBatchInputsFast(ids, documents [][]byte) error {
	if len(ids) != len(documents) {
		return backenddb.ErrNativeSemanticUnsupported
	}
	if len(ids) == 0 {
		return nil
	}
	if len(ids) == 1 {
		if len(ids[0]) == 0 {
			return fmt.Errorf("collections: document id cannot be empty at index 0")
		}
		if len(documents[0]) == 0 {
			return updateBatchItemError(0, errors.New("changed replacement document cannot be empty"))
		}
		return nil
	}
	sortedUnique := true
	for i := range ids {
		if len(ids[i]) == 0 {
			return fmt.Errorf("collections: document id cannot be empty at index %d", i)
		}
		if len(documents[i]) == 0 {
			return updateBatchItemError(i, errors.New("changed replacement document cannot be empty"))
		}
		if i > 0 && bytes.Compare(ids[i-1], ids[i]) >= 0 {
			sortedUnique = false
			break
		}
	}
	if sortedUnique {
		return nil
	}
	seen := make(map[string]struct{}, len(ids))
	for i := range ids {
		if len(ids[i]) == 0 {
			return fmt.Errorf("collections: document id cannot be empty at index %d", i)
		}
		if len(documents[i]) == 0 {
			return updateBatchItemError(i, errors.New("changed replacement document cannot be empty"))
		}
		key := unsafeStringFromBytes(ids[i])
		if _, ok := seen[key]; ok {
			return fmt.Errorf("%w at index %d", ErrDuplicateDocumentID, i)
		}
		seen[key] = struct{}{}
	}
	return nil
}

// replaceBatchInto applies pre-computed replacement documents for existing rows
// in a single native transaction step without per-row callback closures or
// defensive clones of row.current.
// prepareTemplateDocumentsWithTxnScratch prepares documents for a native
// transaction, threading per-NativeJSONTxn bounded append-only scratch into
// prepareInsertDocumentsWithScratch on pooled small/medium batches so multiple
// statements within one transaction never alias each other's converted bytes.
func (t *NativeJSONTxn) prepareTemplateDocumentsWithTxnScratch(g *nativeJSONTxnBinding, documents [][]byte, opts collectionOptions) ([][]byte, collectionOptions, error) {
	var err error
	opts, err = t.templateOptions(g, opts)
	if err != nil {
		return nil, opts, err
	}
	if normalizedDocumentFormat(opts.documentFormat) != DocumentFormatTemplateV1 {
		prepared, _, _, _, err := prepareInsertDocuments(documents, opts)
		return prepared, opts, err
	}
	admit := t.stageAdmitFunc(g)
	if err = admitNativeInsertArray(len(documents), uint64(unsafe.Sizeof(int(0)))+uint64(unsafe.Sizeof([]byte{})), admit); err != nil {
		return nil, opts, err
	}
	parseCharge, conversionCharge, chargeErr := nativeTemplateBatchParseAndConversionCharge(documents)
	if chargeErr != nil {
		return nil, opts, chargeErr
	}
	if parseCharge > ^uint64(0)-conversionCharge {
		return nil, opts, memtable.ErrCOWCapacity
	}
	if totalCharge := parseCharge + conversionCharge; totalCharge > 0 {
		if err = admit(totalCharge); err != nil {
			return nil, opts, err
		}
	}
	var (
		sc           *insertBatchPlanScratch
		borrowedSlot = -1
		borrowedCap  int
	)
	if t.pooled {
		if t.templateScratch == nil {
			t.templateScratch = new(insertBatchPlanScratch)
		}
		sc = t.templateScratch
		if t.templateArenas.used < len(t.templateArenas.chunks) {
			borrowedSlot = t.templateArenas.used
			borrowed := t.templateArenas.chunks[borrowedSlot]
			borrowedCap = cap(borrowed)
			sc.templateConversionArena = borrowed[:0]
		} else {
			sc.templateConversionArena = nil
		}
	}
	prepared, records, learned, resolver, err := prepareInsertDocumentsWithScratch(documents, opts, sc)
	if sc != nil {
		outArena := sc.templateConversionArena
		sc.templateConversionArena = nil
		if len(outArena) > 0 {
			if borrowedSlot >= 0 {
				// Always reserve the borrowed slot for the rest of this transaction
				// even if conversion grew off it mid-batch (early prepared[i] slices
				// may still reference the borrowed slot's bytes).
				t.templateArenas.used = borrowedSlot + 1
				if unsafe.SliceData(outArena) != unsafe.SliceData(t.templateArenas.chunks[borrowedSlot]) {
					if cap(outArena) > borrowedCap && cap(outArena) <= nativeJSONTxnTemplateArenaMaxCap {
						t.recordTemplateArenaPromotion(borrowedSlot, outArena)
					} else {
						t.templateArenas.retainLargeForStrongPool(outArena)
					}
				}
			} else if !t.templateArenas.retainAllocated(outArena, nativeJSONTxnTemplateArenaMaxCap) {
				t.templateArenas.retainLargeForStrongPool(outArena)
			}
		} else if err != nil && borrowedSlot >= 0 {
			t.templateArenas.used = borrowedSlot + 1
		}
	}
	if err != nil {
		return nil, opts, err
	}
	if len(records) > 0 {
		if err = admitNativeInsertArray(len(g.templateRecords)+len(records), uint64(unsafe.Sizeof(templateV1Record{})), admit); err != nil {
			return nil, opts, err
		}
		all := make([]templateV1Record, len(g.templateRecords)+len(records))
		copy(all, g.templateRecords)
		copy(all[len(g.templateRecords):], records)
		g.templateRecords = all
	}
	if len(learned) > 0 {
		if err = admitNativeInsertArray(len(g.templateLearned)+len(learned), uint64(unsafe.Sizeof(templateV1LearnedTemplate{})), admit); err != nil {
			return nil, opts, err
		}
		ids := make([]templateV1LearnedTemplate, len(g.templateLearned)+len(learned))
		copy(ids, g.templateLearned)
		copy(ids[len(g.templateLearned):], learned)
		g.templateLearned = ids
	}
	g.templates = resolver
	opts.templateResolver = resolver
	return prepared, opts, nil
}

func (t *NativeJSONTxn) replaceBatchInto(name string, ids, documents [][]byte) ([]UpdateBatchResult, error) {
	return t.replaceBatchIntoCore(name, ids, documents, true, false, false)
}

func (t *NativeJSONTxn) replaceBatchIntoNoResult(name string, ids, documents [][]byte) error {
	_, err := t.replaceBatchIntoCore(name, ids, documents, false, false, false)
	return err
}

func (t *NativeJSONTxn) replaceExistingPrimaryBatchNoResult(name string, ids, documents [][]byte) error {
	_, err := t.replaceBatchIntoCore(name, ids, documents, false, true, false)
	return err
}

func (t *NativeJSONTxn) replaceExistingPrimaryBatchNoResultSkipWALCompress(name string, ids, documents [][]byte) error {
	_, err := t.replaceBatchIntoCore(name, ids, documents, false, true, true)
	return err
}

func nativeIDsStrictlyAscending(ids [][]byte) bool {
	for i := 1; i < len(ids); i++ {
		if bytes.Compare(ids[i-1], ids[i]) >= 0 {
			return false
		}
	}
	return true
}

func (t *NativeJSONTxn) replaceBatchIntoCore(name string, ids, documents [][]byte, needResult, assumeExistingPrimary, skipWALCompress bool) (result []UpdateBatchResult, resultErr error) {
	if t == nil {
		return nil, backenddb.ErrClosed
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.core == nil {
		return nil, backenddb.ErrClosed
	}
	if t.failure != nil {
		return nil, t.failure
	}
	defer func() {
		if resultErr != nil {
			t.failure = resultErr
		}
	}()
	g := t.binding(name)
	if g == nil {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	if columnStoreOmitPrimaryKeyIndex(g.probe.meta) {
		return nil, ErrPrimaryKeyIndexOmitted
	}
	if len(ids) != len(documents) {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	if g.probe.meta.Options.ColumnStore != nil && !nativeOrdinaryColumnGraphMeta(g.probe.meta) {
		g.primaryOnlyBSONSet = false
		if len(ids) == 0 {
			return t.stageNativeTypedUpdate(g, nil)
		}
		if !nativeTypedMeta(g.probe.meta) || columnRetainedPayloadEffectiveEncoding(g.probe.meta.Options.ColumnStore) != ColumnRetainedPayloadEncodingJSON {
			return nil, backenddb.ErrNativeSemanticUnsupported
		}
		if err := validateReplaceBatchInputsFast(ids, documents); err != nil {
			return nil, err
		}
		items := make([]UpdateBatchItem, len(ids))
		for i := range ids {
			doc := documents[i]
			items[i] = UpdateBatchItem{
				DocumentID: ids[i],
				Update: func([]byte) ([]byte, bool, error) {
					return doc, true, nil
				},
			}
		}
		return t.stageNativeTypedUpdate(g, items)
	}
	if len(ids) == 0 {
		return nil, nil
	}
	g.resolvedFinal = nativeJSONResolvedFinalRows{}
	g.primaryOnlyBSONSet = false
	var docIDCharge uint64
	for _, id := range ids {
		idCharge := memtable.COWAllocationCharge(uint64(len(id)))
		if idCharge > (^uint64(0)-docIDCharge)/2 {
			return nil, memtable.ErrCOWCapacity
		}
		docIDCharge += 2 * idCharge
	}
	if err := t.admitRowControlsAndExtra(g, len(ids), docIDCharge); err != nil {
		return nil, err
	}
	if err := validateReplaceBatchInputsFast(ids, documents); err != nil {
		return nil, err
	}
	var (
		matchedHolder    *[]bool
		docsHolder       *[]commitlog.CollectionDocument
		changedHolder    *[]int
		trackedIDsHolder *[][]byte
		inputsHolder     *[][]byte
		clearInlineDocs  bool
		inlineInputsLen  int
	)
	defer func() {
		if matchedHolder != nil {
			nativeStageBoolPool.put(matchedHolder)
		}
		if clearInlineDocs {
			clear(t.inlineReplaceDocs[:])
		} else if docsHolder != nil {
			nativeStageDocsPool.put(docsHolder)
		}
		if changedHolder != nil {
			nativeStageIntPool.put(changedHolder)
		}
		if trackedIDsHolder != nil {
			nativeStageByteSlicesPool.put(trackedIDsHolder)
		}
		if inlineInputsLen > 0 {
			clear(t.inlineReplaceInputs[:inlineInputsLen])
		} else if inputsHolder != nil {
			nativeStageByteSlicesPool.put(inputsHolder)
		}
	}()
	var matchedBuf [16]bool
	var matched []bool
	if needResult {
		result = make([]UpdateBatchResult, len(ids))
	} else if len(ids) <= len(matchedBuf) {
		matched = matchedBuf[:len(ids)]
	} else {
		matchedHolder, matched = nativeStageBoolPool.getLen(len(ids))
	}
	var docs []commitlog.CollectionDocument
	if len(ids) <= len(t.inlineReplaceDocs) {
		docs = t.inlineReplaceDocs[:0]
		clearInlineDocs = true
	} else {
		docsHolder, docs = nativeStageDocsPool.getCap(len(ids))
	}
	planner, err := nativeJSONInsertPlannerForSchema(g.probe.collection.schema, g.probe.meta)
	if err != nil {
		return nil, err
	}
	runtimes, err := planner.indexRuntimes()
	if err != nil {
		return nil, err
	}
	templateBatch := normalizedDocumentFormat(planner.options.documentFormat) == DocumentFormatTemplateV1
	var inlineChangedIndices [8]int
	var changedIndices []int
	if templateBatch {
		admit := t.stageAdmitFunc(g)
		for _, size := range [2]uint64{uint64(unsafe.Sizeof(int(0))), uint64(unsafe.Sizeof([]byte{}))} {
			if err = admitNativeInsertArray(len(ids), size, admit); err != nil {
				return nil, err
			}
		}
		if len(ids) <= len(inlineChangedIndices) {
			changedIndices = inlineChangedIndices[:0]
		} else {
			changedHolder, changedIndices = nativeStageIntPool.getCap(len(ids))
		}
	}
	skipPrefetchExisting := assumeExistingPrimary && !needResult && !templateBatch && len(ids) > 1 &&
		len(runtimes) == 0 && len(g.rows.rows) == 0 &&
		isPrimaryOnlyRebaseMeta(&g.probe.meta) &&
		g.probe.meta.Options.ColumnSidecars == nil &&
		normalizedDocumentFormat(planner.options.documentFormat) == DocumentFormatJSON &&
		nativeIDsStrictlyAscending(ids)
	var prefetched, directRowOrder bool
	var prefetchedUnsortedIDs [][]byte
	if len(ids) > 1 && !skipPrefetchExisting {
		prefetched, directRowOrder, prefetchedUnsortedIDs, err = t.prefetchNativeBatchRowsWithOwnedIDs(g, len(ids), func(i int) []byte { return ids[i] }, true)
		if err != nil {
			return nil, err
		}
	}
	var inlineTrackedIDs [32][]byte
	var trackedIDs [][]byte
	if !prefetched && len(ids) > 1 {
		if len(ids) <= len(inlineTrackedIDs) {
			trackedIDs = inlineTrackedIDs[:len(ids)]
		} else {
			trackedIDsHolder, trackedIDs = nativeStageByteSlicesPool.getLen(len(ids))
		}
		if err = t.trackPointDependenciesSliceInto(g.namespace(), txnhistory.PointEffect, ids, trackedIDs); err != nil {
			return nil, err
		}
	}
	if skipPrefetchExisting {
		if cap(g.rows.rows) == 0 && len(ids) <= len(g.rows.inlineRows) {
			g.rows.rows = g.rows.inlineRows[:len(ids)]
		} else if cap(g.rows.rows) < len(ids) {
			rowSize := uint64(unsafe.Sizeof(nativeJSONRow{}))
			if uint64(len(ids)) > ^uint64(0)/rowSize {
				return nil, memtable.ErrCOWCapacity
			}
			if err = t.admitStage(g, memtable.COWAllocationCharge(uint64(len(ids))*rowSize)); err != nil {
				return nil, err
			}
			if t.pooled {
				g.rows.rows = t.allocBatchRows(len(ids))
			} else {
				g.rows.rows = make([]nativeJSONRow, len(ids))
			}
		} else {
			g.rows.rows = g.rows.rows[:len(ids)]
		}
		for i := range ids {
			g.rows.rows[i] = nativeJSONRow{
				id:      trackedIDs[i],
				opening: nonNilEmptyOpeningSentinel,
				current: nonNilEmptyOpeningSentinel,
			}
		}
		prefetched = true
		directRowOrder = true
	}
	var (
		singleRow         *nativeJSONRow
		matchedCount      int
		totalDocBytes     uint64
		separateDocCharge uint64
		separateOverflow  bool
	)
	for i := range ids {
		var row *nativeJSONRow
		if prefetched {
			if directRowOrder {
				row = &g.rows.rows[i]
			} else if prefetchedUnsortedIDs != nil {
				row = g.rows.find(prefetchedUnsortedIDs[i])
			} else {
				row = g.rows.find(ids[i])
			}
		} else if trackedIDs != nil {
			row, err = t.touchNativeRowTracked(g, trackedIDs[i], false, false)
			if err != nil {
				return nil, err
			}
		} else {
			row, err = t.touchNativeRow(g, ids[i])
			if err != nil {
				return nil, err
			}
		}
		if len(ids) == 1 {
			singleRow = row
		}
		if row.current == nil {
			continue
		}
		if needResult {
			result[i].Matched = true
		} else {
			matched[i] = true
		}
		matchedCount++
		docLen := uint64(len(documents[i]))
		if docLen > ^uint64(0)-totalDocBytes {
			return nil, memtable.ErrCOWCapacity
		}
		totalDocBytes += docLen
		if !separateOverflow {
			c := memtable.COWAllocationCharge(docLen)
			if c > ^uint64(0)-separateDocCharge {
				separateOverflow = true
			} else {
				separateDocCharge += c
			}
		}
	}
	if matchedCount == 0 {
		return result, nil
	}
	if totalDocBytes > uint64(int(^uint(0)>>1)) {
		return nil, memtable.ErrCOWCapacity
	}
	docCharge, useSingleSlab := nativeByteSlabVsSeparateCharge(totalDocBytes, separateDocCharge, separateOverflow)
	var (
		singleSlab      []byte
		singleSlabOff   int
		inlineChunksBuf [16]nativeByteSlabChunk
		docChunks       []nativeByteSlabChunk
		inlineMatchBuf  [64]int
		matchedIndices  []int
	)
	if useSingleSlab {
		if err = t.admitStage(g, docCharge); err != nil {
			return nil, err
		}
		singleSlab = t.allocSmallDocChunk(int(totalDocBytes))
	} else {
		var matchedIndicesHolder *[]int
		if matchedCount < len(ids) {
			if matchedCount <= len(inlineMatchBuf) {
				matchedIndices = inlineMatchBuf[:0]
			} else {
				matchedIndicesHolder, matchedIndices = nativeStageIntPool.getCap(matchedCount)
			}
			for i := range ids {
				isMatched := false
				if needResult {
					isMatched = result[i].Matched
				} else {
					isMatched = matched[i]
				}
				if isMatched {
					matchedIndices = append(matchedIndices, i)
				}
			}
		}
		var ok bool
		docChunks, docCharge, ok = planNativeByteSlabChunks(matchedCount, func(k int) int {
			if matchedIndices != nil {
				return len(documents[matchedIndices[k]])
			}
			return len(documents[k])
		}, inlineChunksBuf[:0])
		if matchedIndicesHolder != nil {
			nativeStageIntPool.put(matchedIndicesHolder)
		}
		if !ok {
			return nil, memtable.ErrCOWCapacity
		}
		if err = t.admitStage(g, docCharge); err != nil {
			return nil, err
		}
	}
	isJSONFormat := !templateBatch && normalizedDocumentFormat(planner.options.documentFormat) == DocumentFormatJSON
	chunkIdx := 0
	chunkStart := 0
	var chunkSlab []byte
	chunkOff := 0
	matchedOrdinal := 0
	for i := range ids {
		if needResult {
			if !result[i].Matched {
				continue
			}
		} else if !matched[i] {
			continue
		}
		var row *nativeJSONRow
		if len(ids) == 1 {
			row = singleRow
		} else if prefetched {
			if directRowOrder {
				row = &g.rows.rows[i]
			} else if prefetchedUnsortedIDs != nil {
				row = g.rows.find(prefetchedUnsortedIDs[i])
			} else {
				row = g.rows.find(ids[i])
			}
		} else if trackedIDs != nil {
			row = g.rows.find(trackedIDs[i])
		} else {
			row = g.rows.find(ids[i])
		}
		if row == nil || row.current == nil {
			return nil, backenddb.ErrNativeSemanticUnsupported
		}
		document := documents[i]
		if err := validateBSONReplacementPreservesID(row.current, document, planner.options); err != nil {
			return nil, updateBatchItemError(i, err)
		}
		var ownedDocument []byte
		if useSingleSlab {
			n := len(document)
			ownedDocument = singleSlab[singleSlabOff : singleSlabOff+n : singleSlabOff+n]
			copy(ownedDocument, document)
			singleSlabOff += n
		} else {
			ch := docChunks[chunkIdx]
			if matchedOrdinal == chunkStart {
				chunkSlab = t.allocSmallDocChunk(ch.bytes)
				chunkOff = 0
			}
			n := len(document)
			ownedDocument = chunkSlab[chunkOff : chunkOff+n : chunkOff+n]
			copy(ownedDocument, document)
			chunkOff += n
			matchedOrdinal++
			if matchedOrdinal == ch.end {
				chunkStart = ch.end
				chunkIdx++
				chunkSlab = nil
			}
		}
		if templateBatch {
			docs = append(docs, commitlog.CollectionDocument{ID: row.id, Document: ownedDocument})
			changedIndices = append(changedIndices, i)
			continue
		}
		var preparedDoc []byte
		if isJSONFormat {
			preparedDoc = ownedDocument
		} else {
			t.inlineReplaceInputs[0] = ownedDocument
			normalized, options, err := t.prepareTemplateDocumentsWithTxnScratch(g, t.inlineReplaceInputs[:1], planner.options)
			planner.options = options
			if err != nil {
				t.inlineReplaceInputs[0] = nil
				return nil, updateBatchItemError(i, err)
			}
			preparedDoc = normalized[0]
			t.inlineReplaceInputs[0] = nil
		}
		state, err := t.validateDocument(g, preparedDoc, runtimes, planner.options, len(ids)-i)
		if err != nil {
			return nil, updateBatchItemError(i, err)
		}
		row.current = preparedDoc
		row.currentExclusive = false
		row.currentState = state
		if needResult {
			result[i].Modified = true
		}
		docs = append(docs, commitlog.CollectionDocument{ID: row.id, Document: row.current})
	}
	if len(docs) == 0 {
		return result, nil
	}
	if templateBatch {
		var inputs [][]byte
		if len(docs) <= len(t.inlineReplaceInputs) {
			inputs = t.inlineReplaceInputs[:len(docs)]
			inlineInputsLen = len(docs)
		} else {
			inputsHolder, inputs = nativeStageByteSlicesPool.getLen(len(docs))
		}
		for i := range docs {
			inputs[i] = docs[i].Document
		}
		normalized, options, err := t.prepareTemplateDocumentsWithTxnScratch(g, inputs, planner.options)
		if err != nil {
			return nil, fmt.Errorf("collections: update batch replacement prepare: %w", err)
		}
		planner.options = options
		for i, document := range normalized {
			state, err := t.validateDocument(g, document, runtimes, planner.options, len(docs)-i)
			if err != nil {
				return nil, updateBatchItemError(changedIndices[i], err)
			}
			// Later touches may grow or shift the sorted row slice. Only the
			// separately owned ID survives that movement, never a saved row pointer.
			row := g.rows.find(docs[i].ID)
			if row == nil {
				return nil, backenddb.ErrNativeSemanticUnsupported
			}
			row.current = document
			row.currentExclusive = false
			row.currentState = state
			if needResult {
				result[changedIndices[i]].Modified = true
			}
		}
	}
	if err = t.appendNativeUpdateBatchMember(g, docs, skipWALCompress); err != nil {
		return nil, err
	}
	return result, nil
}
func (t *NativeJSONTxn) DeleteBatch(ids [][]byte) (int, error) { return t.DeleteBatchFrom("", ids) }
func (t *NativeJSONTxn) DeleteBatchFrom(name string, ids [][]byte) (count int, resultErr error) {
	if t == nil {
		return 0, backenddb.ErrClosed
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.core == nil {
		return 0, backenddb.ErrClosed
	}
	if t.failure != nil {
		return 0, t.failure
	}
	defer func() {
		if resultErr != nil {
			t.failure = resultErr
		}
	}()
	g := t.binding(name)
	if g != nil && g.probe.meta.Options.ColumnStore != nil && !nativeOrdinaryColumnGraphMeta(g.probe.meta) {
		_, count, err := t.stageNativeTypedBatch(g, nil, nil, nil, ids, commitlog.CommandKindCollectionDeleteBatchByID, false)
		return count, err
	}
	if g == nil {
		return 0, backenddb.ErrNativeSemanticUnsupported
	}
	g.resolvedFinal = nativeJSONResolvedFinalRows{}
	g.primaryOnlyBSONSet = false
	if err := t.admitRowControls(g, len(ids)); err != nil {
		return 0, err
	}
	firstEmptyIdx := len(ids)
	for i, id := range ids {
		if len(id) == 0 {
			firstEmptyIdx = i
			break
		}
	}
	firstDupIdx := len(ids)
	if firstEmptyIdx > 1 {
		prefix := firstEmptyIdx
		if prefix <= 16 {
			for i := 1; i < prefix && firstDupIdx == len(ids); i++ {
				for _, prior := range ids[:i] {
					if bytes.Equal(ids[i], prior) {
						firstDupIdx = i
						break
					}
				}
			}
		} else {
			strictlyAscending := true
			for i := 1; i < prefix; i++ {
				if bytes.Compare(ids[i-1], ids[i]) >= 0 {
					strictlyAscending = false
					break
				}
			}
			if !strictlyAscending {
				// One int per item is already admitted by admitRowControls.
				order := make([]int, prefix)
				for i := range order {
					order[i] = i
				}
				slices.SortFunc(order, func(a, b int) int {
					if c := bytes.Compare(ids[a], ids[b]); c != 0 {
						return c
					}
					return cmp.Compare(a, b)
				})
				for k := 1; k < prefix; k++ {
					if bytes.Equal(ids[order[k-1]], ids[order[k]]) && order[k] < firstDupIdx {
						firstDupIdx = order[k]
					}
				}
			}
		}
	}
	var inlineTrackedIDs [32][]byte
	var trackedIDs [][]byte
	if len(ids) > 1 && firstEmptyIdx == len(ids) && firstDupIdx == len(ids) {
		if len(ids) <= len(inlineTrackedIDs) {
			trackedIDs = inlineTrackedIDs[:len(ids)]
		} else {
			trackedIDs = make([][]byte, len(ids))
		}
		if err := t.trackPointDependenciesBatchInto(g.namespace(), txnhistory.PointEffect, len(ids), func(i int) []byte {
			return ids[i]
		}, trackedIDs); err != nil {
			return 0, err
		}
	}
	removed := make([][]byte, 0, len(ids))
	for i, id := range ids {
		if i == firstDupIdx {
			return 0, ErrDuplicateDocumentID
		}
		if err := t.admitRowDocument(g, id, nil); err != nil {
			return 0, err
		}
		var (
			row *nativeJSONRow
			err error
		)
		if trackedIDs != nil {
			row, err = t.touchNativeRowTracked(g, trackedIDs[i], false, false)
		} else {
			row, err = t.touchNativeRow(g, id)
		}
		if err != nil {
			return 0, err
		}
		if row.current == nil {
			continue
		}
		row.current = nil
		row.currentState = nil
		removed = append(removed, row.id)
	}
	if len(removed) == 0 {
		return 0, nil
	}
	if err := t.admitMemberPayload(g, nil, removed); err != nil {
		return 0, err
	}
	payload, err := commitlog.EncodeCollectionDeleteBatchByIDPayload(g.name, removed)
	if err != nil {
		return 0, err
	}
	return len(removed), t.appendNativeMember(g, commitlog.CommandKindCollectionDeleteBatchByID, commitlog.PayloadFormatCollectionDeleteBatchByIDV1, payload)
}

func (g *nativeJSONTxnBinding) canFinalizePrimaryOnlyBSONSet() bool {
	if !g.primaryOnlyBSONSet || g.resolvedFinal.valid || g.typed != nil || g.projection != nil || len(g.templateRecords) != 0 {
		return false
	}
	meta := &g.probe.meta
	if !nativeBSONSetMeta(meta) || len(meta.TextIndexes) != 0 || len(meta.VectorIndexes) != 0 {
		return false
	}
	modified := 0
	for i := range g.rows.rows {
		row := &g.rows.rows[i]
		if row.opening == nil && row.current == nil {
			continue
		}
		if row.opening == nil || row.current == nil {
			return false
		}
		if row.modified {
			modified++
		}
	}
	return modified > 0
}

func (t *NativeJSONTxn) finalizeNativeRows(graphSingleton bool) error {
	return t.finalizeNativeRowsWithStats(graphSingleton, nil)
}

func (t *NativeJSONTxn) finalizeNativeRowsWithStats(graphSingleton bool, stats *CollectionInsertStats) error {
	for i := range t.bindings {
		g := &t.bindings[i]
		if g.plan != nil {
			continue
		}
		if g.typed != nil {
			if err := t.finalizeNativeTyped(g); err != nil {
				return err
			}
			continue
		}
		if len(g.rows.rows) == 0 {
			continue
		}
		if g.canFinalizePrimaryOnlyBSONSet() {
			opts, err := collectionPlannerOptions(g.probe.meta)
			if err != nil {
				return err
			}
			n := 0
			for j := range g.rows.rows {
				if g.rows.rows[j].modified {
					n++
				}
			}
			mutSize := uint64(unsafe.Sizeof(memtable.COWMutation{}))
			effSize := uint64(unsafe.Sizeof(txnhistory.Effect{}))
			if uint64(n) > ^uint64(0)/mutSize || uint64(n) > ^uint64(0)/effSize {
				return memtable.ErrCOWCapacity
			}
			charge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeJSONLogicalInsert{})))
			mutCharge := memtable.COWAllocationCharge(uint64(n) * mutSize)
			effCharge := memtable.COWAllocationCharge(uint64(n) * effSize)
			if mutCharge > ^uint64(0)-charge || effCharge > ^uint64(0)-charge-mutCharge {
				return memtable.ErrCOWCapacity
			}
			if err = t.admitStage(g, charge+mutCharge+effCharge); err != nil {
				return err
			}
			var (
				mutations []memtable.COWMutation
				effects   []txnhistory.Effect
				plan      *nativeJSONLogicalInsert
			)
			plan = &g.singlePlan
			if n == 1 {
				mutations = g.singleMutation[:1]
				effects = g.singleEffect[:1]
			} else {
				mutations = t.allocBatchMutations(n)
				effects = t.allocBatchEffects(n)
			}
			primaryNS := g.namespace()
			outIdx := 0
			for j := range g.rows.rows {
				row := &g.rows.rows[j]
				if !row.modified {
					continue
				}
				mutations[outIdx] = memtable.COWMutation{Key: row.id, Value: row.current, Flags: node.FlagInline}
				effects[outIdx] = txnhistory.Effect{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: row.id}
				outIdx++
			}
			*plan = nativeJSONLogicalInsert{
				name:          g.name,
				incarnation:   g.incarnation,
				bootstrap:     t.imported,
				custody:       t.custody,
				primaryPolicy: opts.dataStoragePolicy,
				mutations:     mutations,
			}
			g.plan = plan
			g.effects = effects
			if stats != nil {
				var emptyDirect directBufferedInsertPlan
				if err = t.collectNativeInsertStats(g, &emptyDirect, stats); err != nil {
					return err
				}
			}
			continue
		}
		admit := t.stageAdmitFunc(g)
		var docCountDelta int64
		for j := range g.rows.rows {
			row := &g.rows.rows[j]
			if row.opening == nil && row.current != nil {
				docCountDelta++
			} else if row.opening != nil && row.current == nil {
				docCountDelta--
			}
		}
		g.docCountDelta = docCountDelta
		var opts collectionOptions
		if normalizedDocumentFormat(g.probe.meta.Options.DocumentFormat) == DocumentFormatTemplateV1 {
			var err error
			opts, err = collectionPlannerOptions(g.probe.meta)
			if err != nil {
				return err
			}
			opts, err = t.templateOptions(g, opts)
			if err != nil {
				return err
			}
		}
		var (
			direct     *directBufferedInsertPlan
			planHandle nativeCRUDPlanPoolHandle
			changed    []preparedBatchUpdate
			runtimes   []indexRuntime
			err        error
		)
		if g.resolvedFinal.valid {
			resolved := g.resolvedFinal
			g.resolvedFinal = nativeJSONResolvedFinalRows{}
			changed, runtimes = resolved.changed, resolved.runtimes
			direct, planHandle, err = finishNativeJSONFinalRowsPlanWithSchemaPooled(g.name, g.probe.collection.schema, resolved.options, runtimes, changed, admit)
		} else {
			direct, planHandle, changed, runtimes, err = nativeJSONFinalRowsResolvedWithSchemaAndTxnPooled(g.name, g.probe.collection.schema, g.probe.meta, &g.rows, admit, t.prepareValidationFunc(g), updateBatchModeAny, g.templates, t)
		}
		if err != nil {
			planHandle.release()
			return err
		}
		g.directPlanHandle.release()
		g.directPlanHandle = planHandle
		if err = nativeTemplatePlanEntries(direct, g.name, g.templateRecords, opts, admit); err != nil {
			return err
		}
		hasUnique := false
		for _, runtime := range runtimes {
			if runtime.def.unique {
				hasUnique = true
				break
			}
		}
		if hasUnique {
			// Reserve the maintained nested unique-owner maps and copied string keys
			// before construction. Charge every actual old value independently, including
			// multikey values, map headers
			// and small-map backing. The final-plan inventory already owns its arenas.
			uniqueCharge := memtable.COWAllocationCharge(256)
			for runtimeIdx, runtime := range runtimes {
				if !runtime.def.unique {
					continue
				}
				for _, item := range changed {
					if !preparedBatchUpdateIndexChanged(item, runtimeIdx) {
						continue
					}
					for _, value := range item.oldState.valuesAt(runtimeIdx) {
						if documentIndexStateContainsValue(item.newState.valuesAt(runtimeIdx), value) {
							continue
						}
						n := memtable.COWAllocationCharge(uint64(len(value))) + memtable.COWAllocationCharge(uint64(len(item.documentID))) + memtable.COWAllocationCharge(uint64(len(runtime.def.name))) + memtable.COWAllocationCharge(768)
						if n > ^uint64(0)-uniqueCharge {
							return memtable.ErrCOWCapacity
						}
						uniqueCharge += n
					}
				}
			}
			if err = admit(uniqueCharge); err != nil {
				return err
			}
			if err = t.checkNativeUpdateUnique(g, runtimes, changed, batchUniqueReplacementOwners(runtimes, changed)); err != nil {
				return err
			}
		}
		if err = admit(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeJSONLogicalInsert{}))) + memtable.COWAllocationCharge(uint64(len(direct.primaryEntries))*uint64(unsafe.Sizeof(memtable.COWMutation{})))); err != nil {
			return err
		}
		var (
			plan      *nativeJSONLogicalInsert
			mutations []memtable.COWMutation
		)
		plan = &g.singlePlan
		if len(direct.primaryEntries) == 1 {
			mutations = g.singleMutation[:1]
		} else {
			mutations = t.allocBatchMutations(len(direct.primaryEntries))
		}
		*plan = nativeJSONLogicalInsert{name: g.name, incarnation: g.incarnation, bootstrap: t.imported, custody: t.custody, primaryPolicy: nativeInsertRootPolicy(direct, direct.primaryRootName), mutations: mutations}
		g.plan = plan
		text, err := t.prepareNativeText(g)
		if err != nil {
			return err
		}
		g.plan.additional, g.effects, err = extractNativeInsertEffectsAndTextPtrWithTxn(g.name, g.incarnation, direct, g.plan.mutations, admit, text, &g.probe.meta, t)
		if err != nil {
			return err
		}
		if nativeOrdinaryColumnGraphMeta(g.probe.meta) {
			if err = t.attachNativeOrdinaryColumnGraph(g); err != nil {
				return fmt.Errorf("native ordinary ColumnGraph attachment: %w", err)
			}
		}
		if stats != nil {
			if err = t.collectNativeInsertStats(g, direct, stats); err != nil {
				return err
			}
		}
	}
	// Graph rebuild finalizes a catalog effect and a typed recipe without CRUD
	// members. Ordinary empty transactions still have no publishable mutation.
	if len(t.members) == 0 && !graphSingleton {
		return fmt.Errorf("%w: no staged row mutations", backenddb.ErrNativeSemanticUnsupported)
	}
	return nil
}

// nativeBSONCompoundMultiKeyElemBound returns an exact upper bound on the
// number of keys emitted by one BSON compound multikey index for document
// (at most one component may be array-valued) without multiplying by unrelated
// document payload size.
func nativeBSONCompoundMultiKeyElemBound(document []byte, index IndexDefinition) int {
	raw := bson.Raw(document)
	maxElems := 1
	for _, comp := range index.Components {
		count, fromArray := bsonCountPathValues(raw, comp.Field)
		if fromArray && count > maxElems {
			maxElems = count
		}
	}
	return maxElems
}

func bsonCountPathValues(raw bson.Raw, fieldPath string) (int, bool) {
	if fieldPath == "" {
		return 0, false
	}
	head, rest, hasDot := strings.Cut(fieldPath, ".")
	v := raw.Lookup(head)
	if v.IsZero() {
		return 0, false
	}
	if !hasDot {
		return bsonCountLeafValue(v)
	}
	return bsonCountDescendantValues(v, rest)
}

func bsonCountLeafValue(v bson.RawValue) (int, bool) {
	if v.Type != bson.TypeArray {
		return 1, false
	}
	arr, ok := v.ArrayOK()
	if !ok {
		return 1, true
	}
	count := 0
	rem := []byte(arr)
	if len(rem) < 5 {
		return 0, true
	}
	rem = rem[4 : len(rem)-1]
	for len(rem) > 0 {
		_, _, _, nextRem, ok := readBSONElementFast(rem)
		if !ok {
			return max(count, 1), true
		}
		count++
		rem = nextRem
	}
	return count, true
}

func bsonCountDescendantValues(v bson.RawValue, rest string) (int, bool) {
	if doc, ok := v.DocumentOK(); ok {
		return bsonCountPathValues(doc, rest)
	}
	if v.Type != bson.TypeArray {
		return 0, false
	}
	arr, ok := v.ArrayOK()
	if !ok {
		return 0, true
	}
	rem := []byte(arr)
	if len(rem) < 5 {
		return 0, true
	}
	rem = rem[4 : len(rem)-1]
	total := 0
	for len(rem) > 0 {
		elemType, _, valBytes, nextRem, ok := readBSONElementFast(rem)
		if !ok {
			return max(total, 1), true
		}
		c, _ := bsonCountDescendantValues(bson.RawValue{Type: bson.Type(elemType), Value: valBytes}, rest)
		total += c
		rem = nextRem
	}
	return total, true
}

// nativeTemplateV1MultiKeyBounds computes conservative, allocation-free upper
// bounds on numeric elements and total array elements inside a binary
// template-v1 document (or pre-encoded JSON input) without requiring a template
// resolver.
func nativeTemplateV1MultiKeyBounds(document []byte) (numericElems, arrayElems int) {
	commaBound := bytes.Count(document, []byte{44}) + 1
	var numCount, arrSum int
	for i := 0; i < len(document); i++ {
		switch document[i] {
		case templateV1KindFloat64, templateV1KindJSONNumber, templateV1KindInt64, templateV1KindUint64:
			numCount++
		case templateV1KindArray:
			pos := i + 1
			if pos < len(document) {
				if count, err := readTemplateV1Uvarint(document, &pos); err == nil && count <= uint64(len(document)-pos) {
					if int(count) > len(document)-arrSum {
						arrSum = len(document)
					} else {
						arrSum += int(count)
					}
				}
			}
		}
	}
	return max(numCount, commaBound), max(arrSum, commaBound)
}
