package collections

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
	"weak"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/cowbtree"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/txnhistory"
	"treedb.dev/internal/valuelog"
)

// One reconstruction bounds work under sustained history pressure. Explicit
// transactions retain their original opening and are never retried here.
const nativeInsertAttempts = 2

// nativeInsertProjectedRefusal is private to the ordinary in-process attempt.
// Its scope and weak schema stamp survive successful teardown without retaining
// the captured catalog or any allocator edge.
type nativeInsertProjectedRefusal struct {
	pressure backenddb.NativeProjectedGenerationPressure
	schema   weak.Pointer[nativeSchemaState]
}

func (r *nativeInsertProjectedRefusal) Error() string { return r.pressure.Refusal.Error() }
func (r *nativeInsertProjectedRefusal) Unwrap() error { return r.pressure.Refusal }

// InsertBatch is the one-shot form of Begin, staged InsertBatch, and Commit.
func (m *NativeJSONManager) InsertBatch(name string, ids, documents [][]byte) error {
	if m == nil || m.db == nil {
		return backenddb.ErrClosed
	}
	if len(ids) > 1 && len(ids) == len(documents) {
		return m.insertBulkBatch(name, ids, documents)
	}
	for attempt := 0; ; attempt++ {
		tx, err := m.Begin(name)
		_, retry, err := finishNativeJSONInsert(tx, err, ids, documents, nil, false, nil, nil)
		if !retry || attempt+1 == nativeInsertAttempts {
			return err
		}
	}
}

func (m *NativeJSONManager) insertPrepared(name string, ids, documents [][]byte, stats *CollectionInsertStats, ordinaryOnly bool, projection *trustedFloat32Projection, projected **nativeInsertProjectedRefusal, journal *nativeOperationJournal) (bool, bool, error) {
	return m.insertPreparedTrusted(name, 0, ids, documents, stats, ordinaryOnly, projection, projected, journal, false, nil)
}

func (m *NativeJSONManager) insertPreparedTrusted(name string, expectedIncarnation uint64, ids, documents [][]byte, stats *CollectionInsertStats, ordinaryOnly bool, projection *trustedFloat32Projection, projected **nativeInsertProjectedRefusal, journal *nativeOperationJournal, trustedBSON bool, privateLease *PrivateStagingLease) (bool, bool, error) {
	return m.insertPreparedTrustedWithRLS(name, expectedIncarnation, ids, documents, stats, ordinaryOnly, projection, projected, journal, trustedBSON, privateLease, privateLease != nil)
}

func (m *NativeJSONManager) insertPreparedTrustedWithRLS(name string, expectedIncarnation uint64, ids, documents [][]byte, stats *CollectionInsertStats, ordinaryOnly bool, projection *trustedFloat32Projection, projected **nativeInsertProjectedRefusal, journal *nativeOperationJournal, trustedBSON bool, privateLease *PrivateStagingLease, allowRequiresRLS bool) (bool, bool, error) {
	for {
		tx, err := m.beginPreparedPooledWithLeaseAndRLS(privateLease, name, allowRequiresRLS)
		var waitErr errNativePendingTextBackfill
		if errors.As(err, &waitErr) {
			if waitFail := waitErr.pending.wait(nil); waitFail != nil {
				return false, false, waitFail
			}
			continue
		}
		return finishNativeJSONInsertWithPreimage(tx, err, expectedIncarnation, ids, documents, nil, 0, stats, ordinaryOnly, projection, projected, journal, trustedBSON)
	}
}

func finishNativeJSONInsert(tx *NativeJSONTxn, err error, ids, documents [][]byte, stats *CollectionInsertStats, ordinaryOnly bool, projection *trustedFloat32Projection, projected **nativeInsertProjectedRefusal) (recordStats, retry bool, resultErr error) {
	return finishNativeJSONInsertWithJournal(tx, err, ids, documents, stats, ordinaryOnly, projection, projected, nil)
}

func finishNativeJSONInsertWithJournal(tx *NativeJSONTxn, err error, ids, documents [][]byte, stats *CollectionInsertStats, ordinaryOnly bool, projection *trustedFloat32Projection, projected **nativeInsertProjectedRefusal, journal *nativeOperationJournal) (recordStats, retry bool, resultErr error) {
	return finishNativeJSONInsertWithPreimage(tx, err, 0, ids, documents, nil, 0, stats, ordinaryOnly, projection, projected, journal, false)
}

func finishNativeJSONInsertWithPreimage(tx *NativeJSONTxn, err error, expectedIncarnation uint64, ids, documents [][]byte, pre *nativeBulkInsertPreimage, preElapsed time.Duration, stats *CollectionInsertStats, ordinaryOnly bool, projection *trustedFloat32Projection, projected **nativeInsertProjectedRefusal, journal *nativeOperationJournal, trustedBSON bool) (recordStats, retry bool, resultErr error) {
	var previous *nativeInsertProjectedRefusal
	if projected != nil {
		previous, *projected = *projected, nil
	}
	if err != nil {
		return false, false, err
	}
	defer func() {
		if unlock := tx.beforeDurableWait; unlock != nil {
			tx.beforeDurableWait = nil
			unlock()
		}
		cleanupErr := tx.releasePooled()
		if cleanupErr != nil {
			clearNativeCommitRetry(&retry, nil, projected)
		}
		resultErr = joinErrors(resultErr, cleanupErr)
		if resultErr != nil && journal != nil {
			journal.completion = journal.completion.WithoutSuccess()
		}
	}()
	binding := &tx.bindings[0]
	if expectedIncarnation != 0 && binding.incarnation != expectedIncarnation {
		return false, false, fmt.Errorf("%w: collection %q was replaced", ErrCollectionNotFound, binding.name)
	}
	if previous != nil && (previous.pressure.Collection != binding.incarnation || previous.schema.Value() != binding.probe.collection.schema) {
		return false, false, backenddb.ErrConcurrentModification
	}
	if binding.probe.meta.Options.ColumnStore != nil || projection != nil {
		projected = nil
	}
	journal.selectCapturedBSON(binding.probe.meta)
	ordinary := binding.probe.meta.Options.ColumnStore == nil || nativeOrdinaryColumnGraphMeta(binding.probe.meta)
	if !ordinary {
		if ordinaryOnly {
			return false, false, backenddb.ErrNativeSemanticUnsupported
		}
		// Plain typed insertion keeps its existing route and Last behavior.
		// Typed diagnostics use their distinct maintained API.
		stats = nil
	}
	if projection != nil {
		if !nativeOrdinaryColumnGraphMeta(tx.bindings[0].probe.meta) {
			return false, false, backenddb.ErrNativeSemanticUnsupported
		}
		if err = validateTrustedFloat32ProjectionMeta(tx.bindings[0].probe.meta, projection); err != nil {
			return false, false, err
		}
		// Borrow only for this synchronous request. The binding is cleared on
		// Close; retained typed values always belong to their original delta.
		tx.bindings[0].projection = projection
	}
	var started time.Time
	if stats != nil {
		started = time.Now()
	}
	attached := false
	if pre != nil && projection == nil && ordinary {
		attached, err = tx.attachNativeBulkInsertPreimage(pre, stats)
		if err != nil {
			return false, false, mutationNotAcceptedError(err)
		}
	}
	if !attached {
		binding.trustedBSON = trustedBSON
		if err = tx.InsertBatch(ids, documents); err != nil {
			return false, false, mutationNotAcceptedError(err)
		}
	}
	if stats != nil {
		stats.PrepareDocuments = preElapsed + time.Since(started)
	}
	err = tx.commitNativePlanWithJournal(false, nil, false, stats, &retry, nil, projected, journal)
	return stats != nil, retry && ordinary, err
}

// collectNativeInsertStats observes the original prepared work without another
// capture or document decode. Its one array and cloned names become diagnostic
// output owned by the Collection handle only after successful completion; the
// request gets a separate slice only when WithStats was requested. Until then
// construction is admitted on the original transaction's staging lease.
func (t *NativeJSONTxn) collectNativeInsertStats(g *nativeJSONTxnBinding, direct *directBufferedInsertPlan, stats *CollectionInsertStats) error {
	indexes := g.probe.meta.Indexes
	if uint64(len(indexes)) > ^uint64(0)/uint64(unsafe.Sizeof(CollectionSecondaryRunStats{})) {
		return memtable.ErrCOWCapacity
	}
	charge := memtable.COWAllocationCharge(uint64(len(indexes)) * uint64(unsafe.Sizeof(CollectionSecondaryRunStats{})))
	for _, index := range indexes {
		n := memtable.COWAllocationCharge(uint64(len(index.Name)))
		if n > ^uint64(0)-charge {
			return memtable.ErrCOWCapacity
		}
		charge += n
	}
	if charge != 0 {
		if err := t.admitStage(g, charge); err != nil {
			return err
		}
	}
	s := stats
	docCount := len(g.rows.rows)
	if docCount == 0 {
		docCount = len(direct.primaryEntries)
	}
	s.Documents, s.Indexes = docCount, len(indexes)
	// These are prepared logical domain runs, not physical checkpoint roots.
	s.Runs = 1 + len(g.plan.additional)
	if len(indexes) != 0 {
		s.SecondaryRuns = make([]CollectionSecondaryRunStats, len(indexes))
	}
	for i, index := range indexes {
		s.SecondaryRuns[i].IndexName = strings.Clone(index.Name)
	}
	for _, run := range direct.secondaryRootPlans {
		entry := &s.SecondaryRuns[run.runtimeIdx]
		entry.Entries, entry.KeyBytes = len(run.entries), run.keyBytes
		// The maintained native planner has sorted the prepared run already;
		// this does not claim that caller input was originally ordered.
		entry.AlreadySorted = true
		s.SecondaryEntries += entry.Entries
		s.SecondaryKeyBytes += entry.KeyBytes
		if entry.Entries != 0 {
			s.SecondarySortedRuns++
		}
	}
	return nil
}

var nativeJSONInsertChargeBaseFixed = func() uint64 {
	var total uint64
	for _, n := range [...]uint64{
		uint64(unsafe.Sizeof(insertBatchPlan{})),
		uint64(unsafe.Sizeof(directBufferedInsertPlan{})),
		uint64(unsafe.Sizeof(backenddb.NativePreparedPublication{})),
		uint64(unsafe.Sizeof(backenddb.CommandWALIntent{})),
		uint64(unsafe.Sizeof(cowbtree.OwnedMapRefund{})),
		uint64(unsafe.Sizeof(NativeJSONRead{})),
		uint64(unsafe.Sizeof(string(""))),
		uint64(unsafe.Sizeof(backenddb.OrderedRootStoragePolicy(0))),
	} {
		total += memtable.COWAllocationCharge(n)
	}
	for _, bytes := range valuelog.COWInspectionMetadataAllocationSizes() {
		total += memtable.COWAllocationCharge(bytes)
	}
	return total
}()

func nativeJSONInsertCharge(name string, ids, documents [][]byte) (uint64, error) {
	total := nativeJSONInsertChargeBaseFixed
	add := func(bytes uint64) bool {
		n := memtable.COWAllocationCharge(bytes)
		if n > ^uint64(0)-total {
			return false
		}
		total += n
		return true
	}
	if len(ids) == 0 {
		if !add(uint64(10 + len(name))) {
			return 0, memtable.ErrCOWCapacity
		}
		return total, nil
	}
	// Two ID-header arrays cover resultIDs and the single-row primaryKeys
	// specialization; sorted multi-row plans reuse resultIDs for primaryKeys.
	for _, n := range [...]uint64{2 * uint64(unsafe.Sizeof([]byte{})), uint64(unsafe.Sizeof(insertBatchItem{})), uint64(unsafe.Sizeof(directBufferedRootEntry{})), uint64(unsafe.Sizeof(memtable.COWMutation{})), uint64(unsafe.Sizeof(txnhistory.Effect{})), uint64(unsafe.Sizeof(commitlog.CollectionDocument{}))} {
		if uint64(len(ids)) > ^uint64(0)/n || !add(uint64(len(ids))*n) {
			return 0, memtable.ErrCOWCapacity
		}
	}
	idBytes, payloadBytes := uint64(0), uint64(10+len(name))
	for i, id := range ids {
		n := uint64(len(id))
		if n > ^uint64(0)-idBytes {
			return 0, memtable.ErrCOWCapacity
		}
		idBytes += n
		n += uint64(len(documents[i])) + 8
		if n > ^uint64(0)-payloadBytes {
			return 0, memtable.ErrCOWCapacity
		}
		payloadBytes += n
	}
	if !add(idBytes) || !add(payloadBytes) {
		return 0, memtable.ErrCOWCapacity
	}
	return total, nil
}

// nativeJSONDomainChange is one immutable maintained-planner root delta.
// Root names are collection-relative; they are never physical root identities.
type nativeJSONDomainChange struct {
	name     string
	policy   backenddb.OrderedRootStoragePolicy
	domain   uint64
	entries  []memtable.COWMutation
	prebuilt *memtable.COWPrebuiltBulk
}

type nativeJSONPrimaryChange struct {
	collection        *nativeCollectionState
	entries           []memtable.COWMutation
	prebuiltPrimary   *memtable.COWPrebuiltBulk
	primaryPolicy     backenddb.OrderedRootStoragePolicy
	additional        []nativeJSONDomainChange
	typed             *nativeTypedDelta
	knownBrandNewKeys bool
	generationDelta   uint64
}

// nativeNamedDomainChange keeps replacement-only metadata off the ordinary
// maintained index delta representation and its per-write allocation budget.
type nativeNamedDomainChange struct {
	name    string
	policy  backenddb.OrderedRootStoragePolicy
	entries []memtable.COWMutation
	// Replacement discards all old physical and logical sources. The expected
	// interpretation authenticates the captured domain before issuing a fresh one.
	replace                bool
	expectedInterpretation uint64
}

// nativeNamedCollectionChange borrows an already captured immutable collection.
// Named-only changes never advance documentGeneration. Saved images must cover
// exactly the document generation and prior domain interpretation they read.
type nativeNamedCollectionChange struct {
	collection       *nativeCollectionState
	sourceGeneration uint64
	domains          []nativeNamedDomainChange
}

func prepareNativeNamedDomains(base *nativeEngineVersion, changes []nativeNamedCollectionChange) (*nativeEngineVersion, error) {
	return prepareNativeCollectionChanges(base, nil, changes, false)
}

func prepareNativeJSONPrimary(base *nativeEngineVersion, c *nativeCollectionState, entries []memtable.COWMutation) (*nativeEngineVersion, error) {
	return prepareNativeJSONPrimaries(base, []nativeJSONPrimaryChange{{collection: c, entries: entries}})
}
func prepareNativeJSONPrimaries(base *nativeEngineVersion, changes []nativeJSONPrimaryChange) (*nativeEngineVersion, error) {
	return prepareNativeCollectionChanges(base, changes, nil, false)
}

// prepareNativeSinglePrimaryUpdate is the streamlined single-collection
// primary-only path of prepareNativeCollectionChanges (count == 1, no
// additional domains, no typed delta). It allocates no OwnedMapBuilders,
// avoids deferred builder sealing, skips redundant base.collections lookups
// when verifiedInBase is true, and returns the replacement directly.
func prepareNativeSinglePrimaryUpdate(base *nativeEngineVersion, c *nativeCollectionState, entries []memtable.COWMutation, primaryPolicy backenddb.OrderedRootStoragePolicy, verifiedInBase, reportProjection, knownBrandNewKeys bool, prebuiltBulk *memtable.COWPrebuiltBulk) (*nativeEngineVersion, *nativeCollectionState, error) {
	return prepareNativeSinglePrimaryUpdateWithDelta(base, c, entries, primaryPolicy, verifiedInBase, reportProjection, knownBrandNewKeys, prebuiltBulk, 1)
}

func prepareNativeSinglePrimaryUpdateWithDelta(base *nativeEngineVersion, c *nativeCollectionState, entries []memtable.COWMutation, primaryPolicy backenddb.OrderedRootStoragePolicy, verifiedInBase, reportProjection, knownBrandNewKeys bool, prebuiltBulk *memtable.COWPrebuiltBulk, genDelta uint64) (*nativeEngineVersion, *nativeCollectionState, error) {
	return prepareNativeSinglePrimaryUpdateWithDeltaParallel(base, c, entries, primaryPolicy, verifiedInBase, reportProjection, knownBrandNewKeys, prebuiltBulk, genDelta, nil, false)
}

func prepareNativeSinglePrimaryUpdateWithDeltaParallel(base *nativeEngineVersion, c *nativeCollectionState, entries []memtable.COWMutation, primaryPolicy backenddb.OrderedRootStoragePolicy, verifiedInBase, reportProjection, knownBrandNewKeys bool, prebuiltBulk *memtable.COWPrebuiltBulk, genDelta uint64, runParallel func(tasks, work int, fn func(int)), deferWarmRoot bool) (*nativeEngineVersion, *nativeCollectionState, error) {
	return prepareNativeSinglePrimaryUpdateWithDeltaParallelAllocator(base, c, entries, primaryPolicy, verifiedInBase, reportProjection, knownBrandNewKeys, prebuiltBulk, genDelta, runParallel, deferWarmRoot, nil)
}

func prepareNativeSinglePrimaryUpdateWithDeltaParallelAllocator(base *nativeEngineVersion, c *nativeCollectionState, entries []memtable.COWMutation, primaryPolicy backenddb.OrderedRootStoragePolicy, verifiedInBase, reportProjection, knownBrandNewKeys bool, prebuiltBulk *memtable.COWPrebuiltBulk, genDelta uint64, runParallel func(tasks, work int, fn func(int)), deferWarmRoot bool, overrideAlloc backenddb.NativeSemanticAllocator) (*nativeEngineVersion, *nativeCollectionState, error) {
	if base == nil || base.inventory != nil {
		return nil, nil, backenddb.ErrNativeSemanticUnsupported
	}
	allocator := overrideAlloc
	if allocator == nil {
		allocator = base.allocator
	}
	next, err := newNativeEnginePreparation(base, 1, 1, allocator)
	if err != nil {
		return nil, nil, err
	}
	p := next.preparation
	admit := func(n uint64) (cowbtree.OwnedMapLease, error) { return allocator.AdmitNativeBytes(n) }
	if base.catalog != nil {
		(nativeDomainLifetime{}).Retain(base.catalog)
		next.catalog = base.catalog
	}
	if c == nil {
		return next, nil, backenddb.ErrNativeSemanticUnsupported
	}
	if !verifiedInBase {
		current, exists := base.collections.Get(c.incarnation)
		if !exists || current != c {
			return next, nil, backenddb.ErrConcurrentModification
		}
	}
	sharePending := base.pending == base.collections
	if !sharePending && base.collections.Len() == 1 {
		if base.pending.Len() == 0 {
			sharePending = true
		} else if base.pending.Len() == 1 {
			_, sharePending = base.pending.Get(c.incarnation)
		}
	}
	generation := c.documentGeneration
	if len(entries) != 0 {
		delta := genDelta
		if delta == 0 {
			delta = 1
		}
		if generation > ^uint64(0)-delta {
			return next, nil, memtable.ErrCOWCapacity
		}
		generation += delta
	}
	old, ok := c.domains.Get("primary")
	shareDomains := c.pending == c.domains || (c.domains.Len() == 0 && c.pending.Len() == 0)
	if !shareDomains && ok && c.domains.Len() == 1 {
		if c.pending.Len() == 0 {
			shareDomains = true
		} else if c.pending.Len() == 1 {
			_, shareDomains = c.pending.Get("primary")
		}
	}
	root := uint64(0)
	policy := primaryPolicy
	interpretation := uint64(1)
	if old != nil {
		root = old.baseRoot
		policy = old.storagePolicy
		interpretation = old.interpretation
	}
	stageReturned := false
	defer func() {
		if !stageReturned && next != nil {
			_ = finishPrivateNative(next.Release())
		}
	}()
	domain, stagedWarm, err := stageNativeDomainUpdateObservedWithAdmitParallel(old, "primary", root, interpretation, policy, entries, allocator, admit, reportProjection, knownBrandNewKeys, prebuiltBulk, runParallel)
	stageReturned = true
	if domain != nil {
		p.ownedDomains = append(p.ownedDomains, domain)
	}
	defer func() {
		if stagedWarm != nil {
			stagedWarm.cancel()
		}
	}()
	if err != nil {
		if refusal, ok := err.(*memtable.COWProjectedGenerationRefusal); ok {
			err = &nativeInsertProjectedRefusal{
				pressure: backenddb.NativeProjectedGenerationPressure{Collection: c.incarnation, Domain: "primary", Refusal: refusal},
				schema:   weak.Make(c.schema),
			}
		}
		return next, nil, err
	}
	p.domains, err = c.domains.SetSingle("primary", domain, nativeDomainLifetime{}, admit)
	if err != nil {
		return next, nil, err
	}
	if shareDomains {
		p.domains.Retain()
		p.pendingDomains = p.domains
	} else {
		p.pendingDomains, err = c.pending.SetSingle("primary", domain, nativeDomainLifetime{}, admit)
		if err != nil {
			return next, nil, err
		}
	}
	c.schema.retain()
	p.schema = c.schema
	valAlloc, _ := allocator.(nativeExternalValueAllocator)
	replacement, err := newNativeCollectionStateWithValueAllocator(c.incarnation, generation, p.schema, p.domains, p.pendingDomains, valAlloc, admit)
	if err != nil {
		return next, nil, err
	}
	p.schema, p.domains, p.pendingDomains = nil, nil, nil
	p.ownedCollections = append(p.ownedCollections, replacement)
	next.names, err = base.names.SetSingle(c.schema.meta.Name, replacement, nativeCollectionLifetime{}, admit)
	if err != nil {
		return next, nil, err
	}
	next.collections, err = base.collections.SetSingle(c.incarnation, replacement, nativeCollectionLifetime{}, admit)
	if err != nil {
		return next, nil, err
	}
	if sharePending {
		next.collections.Retain()
		next.pending = next.collections
	} else {
		next.pending, err = base.pending.SetSingle(c.incarnation, replacement, nativeCollectionLifetime{}, admit)
		if err != nil {
			return next, nil, err
		}
	}
	// Commit point: every structural/map admission has succeeded. Either defer
	// the staged warm root onto next.deferredSingleWarm (combined wave path)
	// or infallibly publish it now.
	if stagedWarm != nil {
		if deferWarmRoot {
			next.deferredSingleWarm = stagedWarm
		} else {
			stagedWarm.publish()
		}
		stagedWarm = nil
	}
	return next, replacement, nil
}

func nativeKnownBrandNewDomain(name string) bool {
	return name == "primary" || nativeIndexDomain(name)
}

const (
	nativeMultiPrimaryFastMin      = 2
	nativeMultiPrimaryFastMax      = 4
	nativeMultiPrimarySetSingleMax = 16
	// At most 2 domain maps per collection + 3 engine maps (1 each via SetSmallBatch).
	nativeDualPrimaryMaxMapSlices  = nativeMultiPrimaryFastMin*2 + 3
	nativeMultiPrimaryMaxMapSlices = nativeMultiPrimaryFastMax*2 + 3
)

type nativeResizableExternalAllocator interface {
	AcquireExternal(bytes uint64) (*memtable.COWExternalLease, error)
}

type nativePrimaryBatchCore struct {
	mu              sync.Mutex
	refs            int64
	liveBytes       uint64
	admittedBytes   uint64
	structRemaining uint64
	mapRemaining    uint64
	preparing       bool
	lease           *memtable.COWExternalLease
	leaseStorage    memtable.COWExternalLease
}

func (b *nativePrimaryBatchCore) flushShrink() {
	b.mu.Lock()
	if b.lease != nil && b.liveBytes < b.admittedBytes {
		_ = b.lease.Resize(b.liveBytes)
		b.admittedBytes = b.liveBytes
	}
	b.mu.Unlock()
}

func (b *nativePrimaryBatchCore) finishPrepare() bool {
	b.mu.Lock()
	if !b.preparing {
		b.mu.Unlock()
		return false
	}
	unused := b.structRemaining + b.mapRemaining
	b.structRemaining, b.mapRemaining = 0, 0
	b.preparing = false
	b.liveBytes -= unused
	b.refs--
	if b.refs < 0 {
		b.mu.Unlock()
		panic("collections: native multi-primary batch lease released twice")
	}
	if b.refs == 0 {
		lease := b.lease
		var embeddedLease memtable.COWExternalLease
		if lease == &b.leaseStorage {
			embeddedLease = b.leaseStorage
			b.leaseStorage = memtable.COWExternalLease{}
			lease = &embeddedLease
		}
		b.lease = nil
		b.liveBytes = 0
		b.admittedBytes = 0
		b.mu.Unlock()
		if lease != nil {
			lease.Close()
		}
		return true
	}
	if b.lease != nil && b.liveBytes < b.admittedBytes {
		_ = b.lease.Resize(b.liveBytes)
		b.admittedBytes = b.liveBytes
	}
	b.mu.Unlock()
	return false
}

func (b *nativePrimaryBatchCore) releaseCharge(chargeSlot *uint64) bool {
	b.mu.Lock()
	if *chargeSlot == ^uint64(0) {
		b.mu.Unlock()
		return false
	}
	charge := *chargeSlot
	*chargeSlot = ^uint64(0)
	b.refs--
	if b.refs < 0 {
		b.mu.Unlock()
		panic("collections: native multi-primary batch lease released twice")
	}
	b.liveBytes -= charge
	if b.refs == 0 {
		lease := b.lease
		var embeddedLease memtable.COWExternalLease
		if lease == &b.leaseStorage {
			embeddedLease = b.leaseStorage
			b.leaseStorage = memtable.COWExternalLease{}
			lease = &embeddedLease
		}
		b.lease = nil
		b.liveBytes = 0
		b.admittedBytes = 0
		b.structRemaining = 0
		b.mapRemaining = 0
		b.preparing = false
		b.mu.Unlock()
		if lease != nil {
			lease.Close()
		}
		return true
	}
	if !b.preparing && b.lease != nil && b.liveBytes < b.admittedBytes {
		_ = b.lease.Resize(b.liveBytes)
		b.admittedBytes = b.liveBytes
	}
	b.mu.Unlock()
	return false
}

// nativeDualPrimaryBatchLeaseFreelistMax bounds the strong freelist for
// nativeDualPrimaryBatchLease structs. Sized at 512 (~768 KiB worst-case idle
// RSS) so high-concurrency writer bursts plus queued asynchronous retirement
// callbacks do not overflow the freelist into cold heap allocations.
const nativeDualPrimaryBatchLeaseFreelistMax = 512

type nativeDualPrimaryBatchLeaseFreelist struct {
	mu    sync.Mutex
	items []*nativeDualPrimaryBatchLease
}

func (f *nativeDualPrimaryBatchLeaseFreelist) get() *nativeDualPrimaryBatchLease {
	f.mu.Lock()
	n := len(f.items)
	if n == 0 {
		f.mu.Unlock()
		return new(nativeDualPrimaryBatchLease)
	}
	b := f.items[n-1]
	f.items[n-1] = nil
	f.items = f.items[:n-1]
	f.mu.Unlock()
	return b
}

func (f *nativeDualPrimaryBatchLeaseFreelist) put(b *nativeDualPrimaryBatchLease) bool {
	if b == nil {
		return false
	}
	f.mu.Lock()
	if len(f.items) >= nativeDualPrimaryBatchLeaseFreelistMax {
		f.mu.Unlock()
		return false
	}
	f.items = append(f.items, b)
	f.mu.Unlock()
	return true
}

func (f *nativeDualPrimaryBatchLeaseFreelist) drain() {
	f.mu.Lock()
	clear(f.items)
	f.items = f.items[:0]
	f.mu.Unlock()
}

func (f *nativeDualPrimaryBatchLeaseFreelist) len() int {
	f.mu.Lock()
	n := len(f.items)
	f.mu.Unlock()
	return n
}

var nativeDualPrimaryBatchLeasePool = nativeDualPrimaryBatchLeaseFreelist{
	items: make([]*nativeDualPrimaryBatchLease, 0, nativeDualPrimaryBatchLeaseFreelistMax),
}

func acquireNativeDualPrimaryBatchLease(totalCharge, mapReserve uint64) *nativeDualPrimaryBatchLease {
	b := nativeDualPrimaryBatchLeasePool.get()
	b.refs = 1 // preparation frame; released and trimmed by defer dualBatch.finishPrepare()
	b.liveBytes = totalCharge
	b.admittedBytes = totalCharge
	b.mapRemaining = mapReserve
	b.preparing = true
	return b
}

func releaseNativeDualPrimaryBatchLease(b *nativeDualPrimaryBatchLease) {
	if b == nil {
		return
	}
	b.holder = nativeDualPrimaryVersionHolder{}
	b.engineRefund = nativeEngineRefund{}
	b.engineSlice = nativeDualPrimaryLeaseSlice{}
	clear(b.domains[:])
	clear(b.domainRefunds[:])
	clear(b.domainSlices[:])
	clear(b.cols[:])
	clear(b.colRefunds[:])
	clear(b.colSlices[:])
	clear(b.mapSlices[:])
	b.mapSliceCount = 0
	nativeDualPrimaryBatchLeasePool.put(b)
}

func (b *nativeDualPrimaryBatchLease) finishPrepare() {
	if b.nativePrimaryBatchCore.finishPrepare() {
		releaseNativeDualPrimaryBatchLease(b)
	}
}

func (b *nativeDualPrimaryBatchLease) releaseCharge(chargeSlot *uint64) {
	if b.nativePrimaryBatchCore.releaseCharge(chargeSlot) {
		releaseNativeDualPrimaryBatchLease(b)
	}
}

var nativeMultiPrimaryBatchLeasePool = sync.Pool{
	New: func() any {
		return new(nativeMultiPrimaryBatchLease)
	},
}

func acquireNativeMultiPrimaryBatchLease(totalCharge, mapReserve uint64) *nativeMultiPrimaryBatchLease {
	b := nativeMultiPrimaryBatchLeasePool.Get().(*nativeMultiPrimaryBatchLease)
	b.refs = 1 // preparation frame; released and trimmed by defer multiBatch.finishPrepare()
	b.liveBytes = totalCharge
	b.admittedBytes = totalCharge
	b.mapRemaining = mapReserve
	b.preparing = true
	return b
}

func releaseNativeMultiPrimaryBatchLease(b *nativeMultiPrimaryBatchLease) {
	b.holder = nativeMultiPrimaryVersionHolder{}
	b.engineRefund = nativeEngineRefund{}
	b.engineSlice = nativeMultiPrimaryLeaseSlice{}
	clear(b.domains[:])
	clear(b.domainRefunds[:])
	clear(b.domainSlices[:])
	clear(b.cols[:])
	clear(b.colRefunds[:])
	clear(b.colSlices[:])
	clear(b.mapSlices[:])
	b.mapSliceCount = 0
	nativeMultiPrimaryBatchLeasePool.Put(b)
}

func (b *nativeMultiPrimaryBatchLease) finishPrepare() {
	if b.nativePrimaryBatchCore.finishPrepare() {
		releaseNativeMultiPrimaryBatchLease(b)
	}
}

func (b *nativeMultiPrimaryBatchLease) releaseCharge(chargeSlot *uint64) {
	if b.nativePrimaryBatchCore.releaseCharge(chargeSlot) {
		releaseNativeMultiPrimaryBatchLease(b)
	}
}

type nativeDualPrimaryLeaseSlice struct {
	parent *nativeDualPrimaryBatchLease
	charge uint64
}

func (s *nativeDualPrimaryLeaseSlice) Close() {
	if s == nil {
		return
	}
	parent := s.parent
	if parent == nil {
		return
	}
	parent.releaseCharge(&s.charge)
}

type nativeDualPrimaryVersionHolder struct {
	fused        nativeEngineVersionWithPrep
	ownedDomains [nativeMultiPrimaryFastMin]*nativeDomainState
	ownedCols    [nativeMultiPrimaryFastMin]*nativeCollectionState
}

// nativeDualPrimaryBatchLease is the compact 2-collection specialization of
// nativeMultiPrimaryBatchLease with co-allocated engine version/preparation,
// domain/collection descriptors, embedded resizable COWExternalLease, [2]
// inline descriptor/refund arrays, and exact unsafe.Sizeof COW admission
// accounting.
type nativeDualPrimaryBatchLease struct {
	holder nativeDualPrimaryVersionHolder
	nativePrimaryBatchCore
	engineRefund  nativeEngineRefund
	engineSlice   nativeDualPrimaryLeaseSlice
	domains       [nativeMultiPrimaryFastMin]nativeDomainState
	domainRefunds [nativeMultiPrimaryFastMin]cowbtree.OwnedMapRefund
	domainSlices  [nativeMultiPrimaryFastMin]nativeDualPrimaryLeaseSlice
	cols          [nativeMultiPrimaryFastMin]nativeCollectionState
	colRefunds    [nativeMultiPrimaryFastMin]cowbtree.OwnedMapRefund
	colSlices     [nativeMultiPrimaryFastMin]nativeDualPrimaryLeaseSlice
	mapSlices     [nativeDualPrimaryMaxMapSlices]nativeDualPrimaryLeaseSlice
	mapSliceCount int
}

func (b *nativeDualPrimaryBatchLease) assignStructSlice(s *nativeDualPrimaryLeaseSlice, charge uint64) {
	b.structRemaining -= charge
	b.refs++
	s.parent = b
	s.charge = charge
}

func (b *nativeDualPrimaryBatchLease) tryAssignMapSlice(charge uint64) (*nativeDualPrimaryLeaseSlice, bool) {
	if charge > b.mapRemaining || b.mapSliceCount >= len(b.mapSlices) {
		return nil, false
	}
	b.mapRemaining -= charge
	b.refs++
	s := &b.mapSlices[b.mapSliceCount]
	b.mapSliceCount++
	s.parent = b
	s.charge = charge
	return s, true
}

type nativeMultiPrimaryLeaseSlice struct {
	parent *nativeMultiPrimaryBatchLease
	charge uint64
}

func (s *nativeMultiPrimaryLeaseSlice) Close() {
	if s == nil {
		return
	}
	parent := s.parent
	if parent == nil {
		return
	}
	parent.releaseCharge(&s.charge)
}

type nativeMultiPrimaryVersionHolder struct {
	fused        nativeEngineVersionWithPrep
	ownedDomains [nativeMultiPrimaryFastMax]*nativeDomainState
	ownedCols    [nativeMultiPrimaryFastMax]*nativeCollectionState
}

// nativeMultiPrimaryBatchLease acquires one lock-free COWExternalLease
// (embedded by value via AcquireExternalResizableValue when supported) for a
// 3..4 primary-only collection update while giving every distinct lifetime
// owner (engine version, each collection, each domain, and each OwnedMap) its
// own independently refundable receipt. Unused map reserve and temporary
// intermediate map copies are shrunk immediately before preparation returns;
// each retired owner shrinks the lease immediately on Close, and the final
// Close releases the underlying COWExternalLease. Co-allocated engine version
// and preparation fields are zeroed by FinishSemanticCleanup before refund
// handoff, so nativeEngineRefund holds zero live backpointers to any engine
// state, collection, domain, or map.
type nativeMultiPrimaryBatchLease struct {
	holder nativeMultiPrimaryVersionHolder
	nativePrimaryBatchCore
	engineRefund  nativeEngineRefund
	engineSlice   nativeMultiPrimaryLeaseSlice
	domains       [nativeMultiPrimaryFastMax]nativeDomainState
	domainRefunds [nativeMultiPrimaryFastMax]cowbtree.OwnedMapRefund
	domainSlices  [nativeMultiPrimaryFastMax]nativeMultiPrimaryLeaseSlice
	cols          [nativeMultiPrimaryFastMax]nativeCollectionState
	colRefunds    [nativeMultiPrimaryFastMax]cowbtree.OwnedMapRefund
	colSlices     [nativeMultiPrimaryFastMax]nativeMultiPrimaryLeaseSlice
	mapSlices     [nativeMultiPrimaryMaxMapSlices]nativeMultiPrimaryLeaseSlice
	mapSliceCount int
}

// initNativeDomainStateFromPreparedRoot initializes a co-allocated
// nativeDomainState in place with identical semantics to
// newNativeDomainStateFromPreparedRoot.
func initNativeDomainStateFromPreparedRoot(domain, base *nativeDomainState, name string, baseRoot, interpretation uint64, policy backenddb.OrderedRootStoragePolicy, root *memtable.COWRoot, refund *cowbtree.OwnedMapRefund) {
	ownedName := "primary"
	if name != "primary" {
		ownedName = strings.Clone(name)
	}
	*domain = nativeDomainState{
		name:           ownedName,
		baseRoot:       baseRoot,
		catalogRoot:    baseRoot,
		interpretation: interpretation,
		storagePolicy:  policy,
		pending:        root,
		refund:         refund,
	}
	domain.refs.Store(1)
	if base != nil {
		domain.catalogRoot = base.catalogRoot
		domain.sourceGeneration = base.sourceGeneration
		if base.typed != nil {
			base.typed.retain()
			domain.typed = base.typed
		}
		if base.captured != nil {
			base.captured.retain()
			domain.captured = base.captured
		}
	}
}

func (b *nativeMultiPrimaryBatchLease) assignStructSlice(s *nativeMultiPrimaryLeaseSlice, charge uint64) {
	b.structRemaining -= charge
	b.refs++
	s.parent = b
	s.charge = charge
}

func (b *nativeMultiPrimaryBatchLease) tryAssignMapSlice(charge uint64) (*nativeMultiPrimaryLeaseSlice, bool) {
	if charge > b.mapRemaining || b.mapSliceCount >= len(b.mapSlices) {
		return nil, false
	}
	b.mapRemaining -= charge
	b.refs++
	s := &b.mapSlices[b.mapSliceCount]
	b.mapSliceCount++
	s.parent = b
	s.charge = charge
	return s, true
}

func nativeOwnedMapSingleLeafChargeBound(newLen int) uint64 {
	const baseBound = 768
	if newLen <= 4 {
		return memtable.COWAllocationCharge(baseBound)
	}
	return memtable.COWAllocationCharge(baseBound + uint64(newLen)*24)
}

func setSmallOwnedMap[K interface{ ~string | ~uint64 }, V any](
	base *cowbtree.OwnedMap[K, V],
	keys []K,
	vals []V,
	lifetime cowbtree.OwnedValueLifetime[V],
	admit cowbtree.OwnedMapAdmit,
) (*cowbtree.OwnedMap[K, V], error) {
	if base != nil && base.Len() <= nativeMultiPrimarySetSingleMax {
		return base.SetSmallBatch(keys, vals, lifetime, admit)
	}
	b, err := cowbtree.NewOwnedMapBuilder(base, len(keys), lifetime, admit)
	if err != nil {
		return nil, err
	}
	for i := range keys {
		if err := b.Set(keys[i], vals[i]); err != nil {
			b.Cancel().Complete()
			return nil, err
		}
	}
	return b.Seal(), nil
}

type preparedNativeDomainInput struct {
	name           string
	policy         backenddb.OrderedRootStoragePolicy
	rows           []memtable.COWMutation
	prebuilt       *memtable.COWPrebuiltBulk
	old            *nativeDomainState
	root           uint64
	catalogRoot    uint64
	interpretation uint64
	replace        bool
}

func prepareNativeDomainsParallel(
	inputs []preparedNativeDomainInput,
	allocator nativeDomainAllocator,
	reportProjection, knownBrandNewKeys bool,
) ([]*nativeDomainState, []*stagedNativeWarmRoot, []error) {
	domainCount := len(inputs)
	preparedDomains := make([]*nativeDomainState, domainCount)
	preparedStaged := make([]*stagedNativeWarmRoot, domainCount)
	preparedErrs := make([]error, domainCount)
	admit := func(n uint64) (cowbtree.OwnedMapLease, error) { return allocator.AdmitNativeBytes(n) }
	workers := min(domainCount, max(1, runtime.GOMAXPROCS(0)))
	var nextIdx atomic.Int64
	runWorker := func() {
		for {
			idx := int(nextIdx.Add(1) - 1)
			if idx >= domainCount {
				return
			}
			in := &inputs[idx]
			knownBrandNew := knownBrandNewKeys && nativeKnownBrandNewDomain(in.name)
			preparedDomains[idx], preparedStaged[idx], preparedErrs[idx] = stageNativeDomainUpdateObservedWithAdmit(
				in.old, in.name, in.root, in.interpretation, in.policy, in.rows, allocator, admit, reportProjection, knownBrandNew, in.prebuilt,
			)
		}
	}
	var wg sync.WaitGroup
	if workers > 1 {
		wg.Add(workers - 1)
		for w := 1; w < workers; w++ {
			go func() {
				defer wg.Done()
				runWorker()
			}()
		}
	}
	runWorker()
	wg.Wait()
	return preparedDomains, preparedStaged, preparedErrs
}

var nativeMultiPrimaryWarmStagingPool = sync.Pool{
	New: func() any {
		return new([nativeMultiPrimaryFastMax]memtable.COWRootPrepared)
	},
}

func acquireNativeMultiPrimaryWarmStaging() *[nativeMultiPrimaryFastMax]memtable.COWRootPrepared {
	return nativeMultiPrimaryWarmStagingPool.Get().(*[nativeMultiPrimaryFastMax]memtable.COWRootPrepared)
}

func releaseNativeMultiPrimaryWarmStaging(buf *[nativeMultiPrimaryFastMax]memtable.COWRootPrepared, used int) {
	if buf == nil {
		return
	}
	for j := 0; j < used; j++ {
		buf[j] = memtable.COWRootPrepared{}
	}
	nativeMultiPrimaryWarmStagingPool.Put(buf)
}

// unwindNativeMultiPrimaryStaging cancels any staged warm roots, releases the
// pooled warm staging buffer, releases any prepared cold roots, and closes the
// optional staging lease without capturing stack state in a defer closure.
func unwindNativeMultiPrimaryStaging(
	warmStaging *[nativeMultiPrimaryFastMax]memtable.COWRootPrepared,
	warmUsed int,
	coldRoots *[nativeMultiPrimaryFastMax]*memtable.COWRoot,
	count int,
	hasStagingVal bool,
	stagingLeaseVal *memtable.COWExternalLease,
	stagingLeasePtr *memtable.COWExternalLease,
) {
	if warmStaging != nil {
		for j := 0; j < warmUsed; j++ {
			warmStaging[j].Cancel()
		}
		releaseNativeMultiPrimaryWarmStaging(warmStaging, warmUsed)
	}
	for i := 0; i < count; i++ {
		if coldRoots[i] != nil {
			retirement := coldRoots[i].Release()
			coldRoots[i] = nil
			retirement.Drain()
		}
	}
	if hasStagingVal {
		stagingLeaseVal.Close()
	} else if stagingLeasePtr != nil {
		stagingLeasePtr.Close()
	}
}

// prepareNativeMultiPrimaryUpdates is the streamlined multi-collection
// primary-only path for 2..4 distinct collections with no additional domains
// and no typed delta. It validates all targets up front, computes exact
// sharePending for 2..4 collections, batches structural COW admissions into a
// single lock-free AcquireExternal call when supported by base.allocator (with
// a compact 2-slot lease/holder for count == 2), avoids OwnedMapBuilder
// allocations on small directories via SetSmallBatch, keeps warm staging on
// the stack, and guarantees exact refcount and COWExternalLease cleanup on
// every failure path.
func prepareNativeMultiPrimaryUpdates(base *nativeEngineVersion, changes []nativeJSONPrimaryChange, reportProjection bool) (*nativeEngineVersion, error) {
	return prepareNativeMultiPrimaryUpdatesParallelAllocator(base, changes, reportProjection, false, nil, false, nil)
}

func prepareNativeMultiPrimaryUpdatesParallel(
	base *nativeEngineVersion,
	changes []nativeJSONPrimaryChange,
	reportProjection bool,
	sortAndCheck bool,
	runParallel func(tasks, work int, fn func(int)),
	deferWarmRoots bool,
) (*nativeEngineVersion, error) {
	return prepareNativeMultiPrimaryUpdatesParallelWithSort(base, changes, reportProjection, sortAndCheck, nil, runParallel, deferWarmRoots, nil)
}

func prepareNativeMultiPrimaryUpdatesParallelAllocator(
	base *nativeEngineVersion,
	changes []nativeJSONPrimaryChange,
	reportProjection bool,
	sortAndCheck bool,
	runParallel func(tasks, work int, fn func(int)),
	deferWarmRoots bool,
	overrideAlloc backenddb.NativeSemanticAllocator,
) (*nativeEngineVersion, error) {
	return prepareNativeMultiPrimaryUpdatesParallelWithSort(base, changes, reportProjection, sortAndCheck, nil, runParallel, deferWarmRoots, overrideAlloc)
}

func prepareNativeMultiPrimaryUpdatesParallelWithSort(
	base *nativeEngineVersion,
	changes []nativeJSONPrimaryChange,
	reportProjection bool,
	sortAndCheck bool,
	sortCompact func(int) error,
	runParallel func(tasks, work int, fn func(int)),
	deferWarmRoots bool,
	overrideAlloc backenddb.NativeSemanticAllocator,
) (*nativeEngineVersion, error) {
	count := len(changes)
	if count == 0 || count > nativeMultiPrimaryFastMax {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	allocator := overrideAlloc
	if allocator == nil {
		allocator = base.allocator
	}
	if allocator == nil {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	var (
		incs         [nativeMultiPrimaryFastMax]uint64
		names        [nativeMultiPrimaryFastMax]string
		generations  [nativeMultiPrimaryFastMax]uint64
		oldDomains   [nativeMultiPrimaryFastMax]*nativeDomainState
		shareDomains [nativeMultiPrimaryFastMax]bool
	)
	for i := 0; i < count; i++ {
		c := changes[i].collection
		if c == nil {
			return nil, backenddb.ErrNativeSemanticUnsupported
		}
		current, exists := base.collections.Get(c.incarnation)
		if !exists || current != c {
			return nil, backenddb.ErrConcurrentModification
		}
		gen := c.documentGeneration
		if len(changes[i].entries) != 0 {
			delta := changes[i].generationDelta
			if delta == 0 {
				delta = 1
			}
			if gen > ^uint64(0)-delta {
				return nil, memtable.ErrCOWCapacity
			}
			gen += delta
		}
		incs[i] = c.incarnation
		names[i] = c.schema.meta.Name
		generations[i] = gen

		old, ok := c.domains.Get("primary")
		oldDomains[i] = old
		sd := c.pending == c.domains || (c.domains.Len() == 0 && c.pending.Len() == 0)
		if !sd && ok && c.domains.Len() == 1 {
			if c.pending.Len() == 0 {
				sd = true
			} else if c.pending.Len() == 1 {
				_, sd = c.pending.Get("primary")
			}
		}
		shareDomains[i] = sd
	}

	sharePending := base.pending == base.collections
	if !sharePending && base.collections.Len() == count {
		pendingLen := base.pending.Len()
		if pendingLen == 0 {
			sharePending = true
		} else if pendingLen <= count {
			found := 0
			for i := 0; i < count; i++ {
				if _, ok := base.pending.Get(incs[i]); ok {
					found++
				}
			}
			sharePending = found == pendingLen
		}
	}

	// Prepare all count primary roots before taking the optional batch COW
	// reservation so the batch reserve never starves root capacity:
	// - Cold roots (old == nil || old.pending == nil) own a fresh private
	//   generation not shared with base; publishing each immediately and
	//   closing its writer sheds its Temporary staging bytes before the next
	//   root or admission runs, while Release+Drain on error refunds 100% of
	//   its HistoryBytes and TotalBytes.
	// - Warm roots (old != nil && old.pending != nil) stage via PrepareInto
	//   without charging HistoryBytes to the live shared generation until all
	//   roots and structural/map admissions have succeeded; Cancel on any
	//   error refunds 100% of staging bytes with zero HistoryBytes leak.
	// Count warm roots up front so the temporary staging buffer is admitted
	// before allocation and skipped entirely when warmCount == 0.
	warmCount := 0
	totalEntries := 0
	maxEntries := 0
	for i := 0; i < count; i++ {
		n := len(changes[i].entries)
		totalEntries += n
		if n > maxEntries {
			maxEntries = n
		}
		if oldDomains[i] != nil && oldDomains[i].pending != nil {
			warmCount++
		}
	}
	var (
		rootIDs         [nativeMultiPrimaryFastMax]uint64
		policies        [nativeMultiPrimaryFastMax]backenddb.OrderedRootStoragePolicy
		interpretations [nativeMultiPrimaryFastMax]uint64
		coldRoots       [nativeMultiPrimaryFastMax]*memtable.COWRoot
		warmSlotIdx     [nativeMultiPrimaryFastMax]int
		warmStagingBuf  *[nativeMultiPrimaryFastMax]memtable.COWRootPrepared
		stagingLeaseVal memtable.COWExternalLease
		stagingLeasePtr *memtable.COWExternalLease
		hasStagingVal   bool
	)
	for i := 0; i < count; i++ {
		warmSlotIdx[i] = -1
		old := oldDomains[i]
		rootID := uint64(0)
		policy := changes[i].primaryPolicy
		interpretation := uint64(1)
		if old != nil {
			rootID = old.baseRoot
			policy = old.storagePolicy
			interpretation = old.interpretation
		}
		if err := validateNativeDomainPrepareArgs(old, "primary", rootID, interpretation, policy, allocator); err != nil {
			return nil, err
		}
		rootIDs[i] = rootID
		policies[i] = policy
		interpretations[i] = interpretation
	}
	nextWarmSlot := 0
	for i := 0; i < count; i++ {
		if oldDomains[i] != nil && oldDomains[i].pending != nil {
			warmSlotIdx[i] = nextWarmSlot
			nextWarmSlot++
		}
	}
	if warmCount > 0 {
		stagingCharge := memtable.COWAllocationCharge(uint64(warmCount) * uint64(unsafe.Sizeof(memtable.COWRootPrepared{})))
		if valAlloc, ok := allocator.(nativeExternalValueAllocator); ok {
			var serr error
			stagingLeaseVal, serr = valAlloc.AcquireExternalValue(stagingCharge)
			if serr != nil {
				return nil, serr
			}
			hasStagingVal = true
		} else {
			var serr error
			stagingLeasePtr, serr = allocator.AdmitNativeBytes(stagingCharge)
			if serr != nil {
				return nil, serr
			}
		}
		warmStagingBuf = acquireNativeMultiPrimaryWarmStaging()
	}
	clearPreparedSlots := func() {
		if warmStagingBuf != nil {
			for j := 0; j < warmCount; j++ {
				warmStagingBuf[j].Cancel()
				warmStagingBuf[j] = memtable.COWRootPrepared{}
			}
		}
		for i := 0; i < count; i++ {
			if coldRoots[i] != nil {
				retirement := coldRoots[i].Release()
				coldRoots[i] = nil
				retirement.Drain()
			}
		}
	}
	var sortedDone [nativeMultiPrimaryFastMax]bool
	runSortAndCheck := func(i int) error {
		if sortedDone[i] {
			return nil
		}
		if sortCompact != nil {
			if serr := sortCompact(i); serr != nil {
				return serr
			}
			sortedDone[i] = true
			return nil
		}
		entries := changes[i].entries
		slices.SortFunc(entries, func(a, b memtable.COWMutation) int {
			return bytes.Compare(a.Key, b.Key)
		})
		for j := 1; j < len(entries); j++ {
			if bytes.Equal(entries[j-1].Key, entries[j].Key) {
				return backenddb.ErrConcurrentModification
			}
		}
		sortedDone[i] = true
		return nil
	}
	runSerialStage := func(doSort bool) error {
		for i := 0; i < count; i++ {
			change := &changes[i]
			c := change.collection
			if doSort {
				if serr := runSortAndCheck(i); serr != nil {
					return serr
				}
			}
			old := oldDomains[i]
			var rerr error
			if old != nil && old.pending != nil {
				slot := warmSlotIdx[i]
				prepareOpts := memtable.COWPrepareOptions{
					KnownBrandNewKeys: change.knownBrandNewKeys,
					PrebuiltBulk:      change.prebuiltPrimary,
				}
				reclaimer, hasReclaimer := allocator.(nativeWaveWorkerReclaimer)
				var gen uint64
				if hasReclaimer {
					gen = reclaimer.WaveWorkerReclaimGen()
				}
				rerr = old.pending.PrepareInto(&warmStagingBuf[slot], change.entries, prepareOpts, reportProjection)
				if errors.Is(rerr, memtable.ErrCOWCapacity) && hasReclaimer && reclaimer.ReleaseIdleWaveWorkersSince(gen) {
					rerr = old.pending.PrepareInto(&warmStagingBuf[slot], change.entries, prepareOpts, reportProjection)
				}
			} else {
				coldRoots[i], rerr = prepareNativeDomainRoot(old, "primary", rootIDs[i], interpretations[i], policies[i], change.entries, allocator, reportProjection, change.knownBrandNewKeys, change.prebuiltPrimary)
			}
			if rerr != nil {
				if refusal, ok := rerr.(*memtable.COWProjectedGenerationRefusal); ok {
					rerr = &nativeInsertProjectedRefusal{
						pressure: backenddb.NativeProjectedGenerationPressure{Collection: c.incarnation, Domain: "primary", Refusal: refusal},
						schema:   weak.Make(c.schema),
					}
				}
				return rerr
			}
		}
		return nil
	}

	allStaged := false
	defer func() {
		if !allStaged {
			unwindNativeMultiPrimaryStaging(warmStagingBuf, warmCount, &coldRoots, count, hasStagingVal, &stagingLeaseVal, stagingLeasePtr)
		}
	}()
	useTwoPhase := false
	if memtable.COWBulkParallelEnabled() && runParallel != nil && count == 2 && maxEntries >= 512 {
		for i := 0; i < count; i++ {
			if oldDomains[i] != nil && oldDomains[i].pending != nil && changes[i].prebuiltPrimary == nil && len(changes[i].entries) >= 256 && nativeMutationsNonTombstone(changes[i].entries) {
				useTwoPhase = true
				break
			}
		}
	}
	if useTwoPhase {
		// Two-phase fan-out for large 2-collection waves (e.g. accounts + transfers):
		// Phase 1 overlaps both collection sorts/dup-checks with sibling journal prep
		// and joins, leaving s.stepBInOuter == false.
		if sortAndCheck {
			var sortErrs [nativeMultiPrimaryFastMax]error
			runParallel(count, totalEntries, func(i int) {
				sortErrs[i] = runSortAndCheck(i)
			})
			for i := 0; i < count; i++ {
				if sortErrs[i] != nil {
					return nil, sortErrs[i]
				}
			}
		}
		// Phase 2 runs each collection at top level so buildCOWPrebuiltBulkForPrepare
		// fans out across the full worker pool instead of capping at 2 serial tasks.
		for i := 0; i < count; i++ {
			change := &changes[i]
			c := change.collection
			old := oldDomains[i]
			var rerr error
			if old != nil && old.pending != nil {
				slot := warmSlotIdx[i]
				prepareOpts := memtable.COWPrepareOptions{
					KnownBrandNewKeys: change.knownBrandNewKeys,
					PrebuiltBulk:      change.prebuiltPrimary,
					RunParallel:       runParallel,
				}
				reclaimer, hasReclaimer := allocator.(nativeWaveWorkerReclaimer)
				var gen uint64
				if hasReclaimer {
					gen = reclaimer.WaveWorkerReclaimGen()
				}
				rerr = old.pending.PrepareInto(&warmStagingBuf[slot], change.entries, prepareOpts, reportProjection)
				if errors.Is(rerr, memtable.ErrCOWCapacity) && hasReclaimer && reclaimer.ReleaseIdleWaveWorkersSince(gen) {
					rerr = old.pending.PrepareInto(&warmStagingBuf[slot], change.entries, prepareOpts, reportProjection)
				}
			} else {
				coldRoots[i], rerr = prepareNativeDomainRoot(old, "primary", rootIDs[i], interpretations[i], policies[i], change.entries, allocator, reportProjection, change.knownBrandNewKeys, change.prebuiltPrimary)
			}
			if rerr != nil {
				if errors.Is(rerr, memtable.ErrCOWCapacity) {
					// Release all parallel slots/reservations and retry once
					// serially before surfacing ErrCOWCapacity.
					clearPreparedSlots()
					if serr := runSerialStage(false); serr != nil {
						return nil, serr
					}
					break
				}
				if refusal, ok := rerr.(*memtable.COWProjectedGenerationRefusal); ok {
					rerr = &nativeInsertProjectedRefusal{
						pressure: backenddb.NativeProjectedGenerationPressure{Collection: c.incarnation, Domain: "primary", Refusal: refusal},
						schema:   weak.Make(c.schema),
					}
				}
				return nil, rerr
			}
		}
	} else if runParallel != nil && (count > 1 || sortAndCheck) {
		var taskErrs [nativeMultiPrimaryFastMax]error
		runParallel(count, totalEntries, func(i int) {
			change := &changes[i]
			if sortAndCheck {
				if serr := runSortAndCheck(i); serr != nil {
					taskErrs[i] = serr
					return
				}
			}
			old := oldDomains[i]
			var rerr error
			if old != nil && old.pending != nil {
				slot := warmSlotIdx[i]
				// Outer pool barrier owns all workers; leave RunParallel nil so
				// smaller/3..4-collection waves skip buildCOWPrebuiltBulkForPrepare
				// pre-scan overhead.
				prepareOpts := memtable.COWPrepareOptions{
					KnownBrandNewKeys: change.knownBrandNewKeys,
					PrebuiltBulk:      change.prebuiltPrimary,
				}
				rerr = old.pending.PrepareInto(&warmStagingBuf[slot], change.entries, prepareOpts, reportProjection)
			} else {
				coldRoots[i], rerr = prepareNativeDomainRoot(old, "primary", rootIDs[i], interpretations[i], policies[i], change.entries, allocator, reportProjection, change.knownBrandNewKeys, change.prebuiltPrimary)
			}
			taskErrs[i] = rerr
		})
		// Wait for all dispatched tasks above before inspecting any error;
		// lowest collection index wins deterministically on multi-error.
		var firstErr error
		firstIdx := -1
		for i := 0; i < count; i++ {
			if taskErrs[i] != nil {
				firstErr = taskErrs[i]
				firstIdx = i
				break
			}
		}
		if firstErr != nil {
			if errors.Is(firstErr, memtable.ErrCOWCapacity) {
				// Concurrent parallel reservations may exceed MaxInFlightBytes
				// even when serial staging fits after moveReservedToStaged().
				clearPreparedSlots()
				if serr := runSerialStage(sortAndCheck); serr != nil {
					return nil, serr
				}
			} else {
				if refusal, ok := firstErr.(*memtable.COWProjectedGenerationRefusal); ok {
					c := changes[firstIdx].collection
					firstErr = &nativeInsertProjectedRefusal{
						pressure: backenddb.NativeProjectedGenerationPressure{Collection: c.incarnation, Domain: "primary", Refusal: refusal},
						schema:   weak.Make(c.schema),
					}
				}
				return nil, firstErr
			}
		}
	} else if runParallel == nil && count >= 2 && totalEntries >= 512 {
		var taskErrs [nativeMultiPrimaryFastMax]error
		var wg sync.WaitGroup
		runTask := func(i int) {
			change := &changes[i]
			if sortAndCheck {
				if serr := runSortAndCheck(i); serr != nil {
					taskErrs[i] = serr
					return
				}
			}
			old := oldDomains[i]
			var rerr error
			if old != nil && old.pending != nil {
				slot := warmSlotIdx[i]
				prepareOpts := memtable.COWPrepareOptions{
					KnownBrandNewKeys: change.knownBrandNewKeys,
					PrebuiltBulk:      change.prebuiltPrimary,
				}
				rerr = old.pending.PrepareInto(&warmStagingBuf[slot], change.entries, prepareOpts, reportProjection)
			} else {
				coldRoots[i], rerr = prepareNativeDomainRoot(old, "primary", rootIDs[i], interpretations[i], policies[i], change.entries, allocator, reportProjection, change.knownBrandNewKeys, change.prebuiltPrimary)
			}
			taskErrs[i] = rerr
		}
		for i := 1; i < count; i++ {
			idx := i
			wg.Add(1)
			go func() {
				defer wg.Done()
				runTask(idx)
			}()
		}
		runTask(0)
		wg.Wait()
		var firstErr error
		firstIdx := -1
		for i := 0; i < count; i++ {
			if taskErrs[i] != nil {
				firstErr = taskErrs[i]
				firstIdx = i
				break
			}
		}
		if firstErr != nil {
			if errors.Is(firstErr, memtable.ErrCOWCapacity) {
				clearPreparedSlots()
				if serr := runSerialStage(sortAndCheck); serr != nil {
					return nil, serr
				}
			} else {
				if refusal, ok := firstErr.(*memtable.COWProjectedGenerationRefusal); ok {
					c := changes[firstIdx].collection
					firstErr = &nativeInsertProjectedRefusal{
						pressure: backenddb.NativeProjectedGenerationPressure{Collection: c.incarnation, Domain: "primary", Refusal: refusal},
						schema:   weak.Make(c.schema),
					}
				}
				return nil, firstErr
			}
		}
	} else {
		if rerr := runSerialStage(sortAndCheck); rerr != nil {
			return nil, rerr
		}
	}
	allStaged = true

	// Only take the single batched COW reservation when every map update in
	// this batch is guaranteed to stay on cowbtree.OwnedMap single-leaf copy
	// paths (SetSingle for domain maps, SetSmallBatch for engine maps: non-empty
	// and <= nativeMultiPrimarySetSingleMax, so total items including newly
	// inserted keys stay well below leaf max 63). When any map is empty or
	// large enough to require an OwnedMapBuilder, skip the batch reservation
	// and use unbatched per-allocation admission.
	canBatch := true
	nLen := base.names.Len()
	cLen := base.collections.Len()
	pLen := 0
	if nLen == 0 || nLen > nativeMultiPrimarySetSingleMax || cLen == 0 || cLen > nativeMultiPrimarySetSingleMax {
		canBatch = false
	}
	if canBatch && !sharePending {
		pLen = base.pending.Len()
		if pLen == 0 || pLen > nativeMultiPrimarySetSingleMax {
			canBatch = false
		}
	}
	for i := 0; i < count && canBatch; i++ {
		c := changes[i].collection
		dLen := c.domains.Len()
		if dLen == 0 || dLen > nativeMultiPrimarySetSingleMax {
			canBatch = false
			break
		}
		if !shareDomains[i] {
			cpLen := c.pending.Len()
			if cpLen == 0 || cpLen > nativeMultiPrimarySetSingleMax {
				canBatch = false
				break
			}
		}
	}

	var (
		dualBatch  *nativeDualPrimaryBatchLease
		multiBatch *nativeMultiPrimaryBatchLease
		next       *nativeEngineVersion
		err        error
	)
	valResizeAlloc, hasValResize := allocator.(nativeExternalResizableValueAllocator)
	var resizeAlloc nativeResizableExternalAllocator
	hasPtrResize := false
	if !hasValResize {
		resizeAlloc, hasPtrResize = allocator.(nativeResizableExternalAllocator)
	}
	if (hasValResize || hasPtrResize) && canBatch {
		var batchCharge uint64
		if count == nativeMultiPrimaryFastMin {
			batchCharge = memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeDualPrimaryBatchLease{})))
		} else {
			batchCharge = memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeMultiPrimaryBatchLease{})))
		}
		var mapReserve uint64
		addMap := func(n uint64) bool {
			if n > ^uint64(0)-mapReserve {
				return false
			}
			mapReserve += n
			return true
		}
		for i := 0; i < count; i++ {
			c := changes[i].collection
			newLen := c.domains.Len()
			if oldDomains[i] == nil {
				newLen++
			}
			if !addMap(nativeOwnedMapSingleLeafChargeBound(newLen)) {
				unwindNativeMultiPrimaryStaging(warmStagingBuf, nextWarmSlot, &coldRoots, count, hasStagingVal, &stagingLeaseVal, stagingLeasePtr)
				return nil, memtable.ErrCOWCapacity
			}
			if !shareDomains[i] {
				if !addMap(nativeOwnedMapSingleLeafChargeBound(c.pending.Len() + 1)) {
					unwindNativeMultiPrimaryStaging(warmStagingBuf, nextWarmSlot, &coldRoots, count, hasStagingVal, &stagingLeaseVal, stagingLeasePtr)
					return nil, memtable.ErrCOWCapacity
				}
			}
		}
		// SetSmallBatch produces one single-leaf slab per updated engine map.
		if !addMap(nativeOwnedMapSingleLeafChargeBound(nLen)) {
			unwindNativeMultiPrimaryStaging(warmStagingBuf, nextWarmSlot, &coldRoots, count, hasStagingVal, &stagingLeaseVal, stagingLeasePtr)
			return nil, memtable.ErrCOWCapacity
		}
		if !addMap(nativeOwnedMapSingleLeafChargeBound(cLen)) {
			unwindNativeMultiPrimaryStaging(warmStagingBuf, nextWarmSlot, &coldRoots, count, hasStagingVal, &stagingLeaseVal, stagingLeasePtr)
			return nil, memtable.ErrCOWCapacity
		}
		if !sharePending {
			newPendingKeys := 0
			for i := 0; i < count; i++ {
				if _, exists := base.pending.Get(incs[i]); !exists {
					newPendingKeys++
				}
			}
			if !addMap(nativeOwnedMapSingleLeafChargeBound(pLen + newPendingKeys)) {
				unwindNativeMultiPrimaryStaging(warmStagingBuf, nextWarmSlot, &coldRoots, count, hasStagingVal, &stagingLeaseVal, stagingLeasePtr)
				return nil, memtable.ErrCOWCapacity
			}
		}
		if mapReserve > ^uint64(0)-batchCharge {
			unwindNativeMultiPrimaryStaging(warmStagingBuf, nextWarmSlot, &coldRoots, count, hasStagingVal, &stagingLeaseVal, stagingLeasePtr)
			return nil, memtable.ErrCOWCapacity
		}
		totalCharge := batchCharge + mapReserve
		var (
			batchLeaseVal memtable.COWExternalLease
			batchLeasePtr *memtable.COWExternalLease
			lerr          error
		)
		if hasValResize {
			batchLeaseVal, lerr = valResizeAlloc.AcquireExternalResizableValue(totalCharge)
		} else {
			batchLeasePtr, lerr = resizeAlloc.AcquireExternal(totalCharge)
		}
		if lerr != nil {
			if !errors.Is(lerr, memtable.ErrCOWCapacity) {
				unwindNativeMultiPrimaryStaging(warmStagingBuf, nextWarmSlot, &coldRoots, count, hasStagingVal, &stagingLeaseVal, stagingLeasePtr)
				return nil, lerr
			}
			// Upfront upper-bound batch reservation did not fit under a tight
			// COW budget; fall through to the unbatched per-allocation path
			// below, reusing the already-prepared roots.
		} else if count == nativeMultiPrimaryFastMin {
			dualBatch = acquireNativeDualPrimaryBatchLease(totalCharge, mapReserve)
			if hasValResize {
				dualBatch.leaseStorage = batchLeaseVal
				dualBatch.lease = &dualBatch.leaseStorage
			} else {
				dualBatch.lease = batchLeasePtr
			}
			defer dualBatch.finishPrepare()
			dualBatch.assignStructSlice(&dualBatch.engineSlice, 0)

			holder := &dualBatch.holder
			next = &holder.fused.version
			p := &holder.fused.prep
			next.nextIncarnation = base.nextIncarnation
			next.allocator = rawNativeSemanticAllocator(base.allocator)
			next.maintenance = rawNativeSemanticAllocator(base.maintenance)
			next.noPendingTyped = base.noPendingTyped
			dualBatch.engineRefund.lease = &dualBatch.engineSlice
			next.refund = &dualBatch.engineRefund
			next.preparation = p
			p.ownedDomains = holder.ownedDomains[:0:count]
			p.ownedCollections = holder.ownedCols[:0:count]
			next.refs.Store(1)
			next.cleanup.Work = next
		} else {
			multiBatch = acquireNativeMultiPrimaryBatchLease(totalCharge, mapReserve)
			if hasValResize {
				multiBatch.leaseStorage = batchLeaseVal
				multiBatch.lease = &multiBatch.leaseStorage
			} else {
				multiBatch.lease = batchLeasePtr
			}
			defer multiBatch.finishPrepare()
			multiBatch.assignStructSlice(&multiBatch.engineSlice, 0)

			holder := &multiBatch.holder
			next = &holder.fused.version
			p := &holder.fused.prep
			next.nextIncarnation = base.nextIncarnation
			next.allocator = rawNativeSemanticAllocator(base.allocator)
			next.maintenance = rawNativeSemanticAllocator(base.maintenance)
			next.noPendingTyped = base.noPendingTyped
			multiBatch.engineRefund.lease = &multiBatch.engineSlice
			next.refund = &multiBatch.engineRefund
			next.preparation = p
			p.ownedDomains = holder.ownedDomains[:0:count]
			p.ownedCollections = holder.ownedCols[:0:count]
			next.refs.Store(1)
			next.cleanup.Work = next
		}
	}
	if next == nil {
		next, err = newNativeEnginePreparation(base, count, count, allocator)
		if err != nil {
			unwindNativeMultiPrimaryStaging(warmStagingBuf, nextWarmSlot, &coldRoots, count, hasStagingVal, &stagingLeaseVal, stagingLeasePtr)
			return nil, err
		}
	}

	p := next.preparation
	if base.catalog != nil {
		(nativeDomainLifetime{}).Retain(base.catalog)
		next.catalog = base.catalog
	}

	mapAdmit := func(n uint64) (cowbtree.OwnedMapLease, error) {
		if dualBatch != nil {
			need := memtable.COWAllocationCharge(n)
			if s, ok := dualBatch.tryAssignMapSlice(need); ok {
				return s, nil
			}
			dualBatch.flushShrink()
		} else if multiBatch != nil {
			need := memtable.COWAllocationCharge(n)
			if s, ok := multiBatch.tryAssignMapSlice(need); ok {
				return s, nil
			}
			multiBatch.flushShrink()
		}
		return allocator.AdmitNativeBytes(n)
	}

	for i := 0; i < count; i++ {
		c := changes[i].collection
		old := oldDomains[i]
		rootID := rootIDs[i]
		policy := policies[i]
		interpretation := interpretations[i]
		var domain *nativeDomainState
		if dualBatch != nil {
			dualBatch.assignStructSlice(&dualBatch.domainSlices[i], 0)
			refund := &dualBatch.domainRefunds[i]
			refund.Init(&dualBatch.domainSlices[i])
			domain = &dualBatch.domains[i]
			initNativeDomainStateFromPreparedRoot(domain, old, "primary", rootID, interpretation, policy, nil, refund)
		} else if multiBatch != nil {
			multiBatch.assignStructSlice(&multiBatch.domainSlices[i], 0)
			refund := &multiBatch.domainRefunds[i]
			refund.Init(&multiBatch.domainSlices[i])
			domain = &multiBatch.domains[i]
			initNativeDomainStateFromPreparedRoot(domain, old, "primary", rootID, interpretation, policy, nil, refund)
		} else {
			valAlloc, _ := allocator.(nativeExternalValueAllocator)
			var refund *cowbtree.OwnedMapRefund
			refund, err = admitNativeOwnedMapRefund(nativeDomainStateCharge("primary"), valAlloc, mapAdmit)
			if err != nil {
				unwindNativeMultiPrimaryStaging(warmStagingBuf, nextWarmSlot, &coldRoots, count, hasStagingVal, &stagingLeaseVal, stagingLeasePtr)
				return next, err
			}
			domain = newNativeDomainStateFromPreparedRoot(old, "primary", rootID, interpretation, policy, nil, refund)
		}
		p.ownedDomains = append(p.ownedDomains, domain)

		p.domains, err = c.domains.SetSingle("primary", domain, nativeDomainLifetime{}, mapAdmit)
		if err != nil {
			unwindNativeMultiPrimaryStaging(warmStagingBuf, nextWarmSlot, &coldRoots, count, hasStagingVal, &stagingLeaseVal, stagingLeasePtr)
			return next, err
		}
		if shareDomains[i] {
			p.domains.Retain()
			p.pendingDomains = p.domains
		} else {
			p.pendingDomains, err = c.pending.SetSingle("primary", domain, nativeDomainLifetime{}, mapAdmit)
			if err != nil {
				unwindNativeMultiPrimaryStaging(warmStagingBuf, nextWarmSlot, &coldRoots, count, hasStagingVal, &stagingLeaseVal, stagingLeasePtr)
				return next, err
			}
		}
		c.schema.retain()
		p.schema = c.schema
		var replacement *nativeCollectionState
		if dualBatch != nil {
			dualBatch.assignStructSlice(&dualBatch.colSlices[i], 0)
			refund := &dualBatch.colRefunds[i]
			refund.Init(&dualBatch.colSlices[i])
			replacement = &dualBatch.cols[i]
			*replacement = nativeCollectionState{
				incarnation:        c.incarnation,
				documentGeneration: generations[i],
				schema:             p.schema,
				domains:            p.domains,
				pending:            p.pendingDomains,
				refund:             refund,
			}
			replacement.refs.Store(1)
		} else if multiBatch != nil {
			multiBatch.assignStructSlice(&multiBatch.colSlices[i], 0)
			refund := &multiBatch.colRefunds[i]
			refund.Init(&multiBatch.colSlices[i])
			replacement = &multiBatch.cols[i]
			*replacement = nativeCollectionState{
				incarnation:        c.incarnation,
				documentGeneration: generations[i],
				schema:             p.schema,
				domains:            p.domains,
				pending:            p.pendingDomains,
				refund:             refund,
			}
			replacement.refs.Store(1)
		} else {
			valAlloc, _ := allocator.(nativeExternalValueAllocator)
			replacement, err = newNativeCollectionStateWithValueAllocator(c.incarnation, generations[i], p.schema, p.domains, p.pendingDomains, valAlloc, mapAdmit)
			if err != nil {
				unwindNativeMultiPrimaryStaging(warmStagingBuf, nextWarmSlot, &coldRoots, count, hasStagingVal, &stagingLeaseVal, stagingLeasePtr)
				return next, err
			}
		}
		p.schema, p.domains, p.pendingDomains = nil, nil, nil
		p.ownedCollections = append(p.ownedCollections, replacement)
	}

	next.names, err = setSmallOwnedMap(base.names, names[:count], p.ownedCollections, nativeCollectionLifetime{}, mapAdmit)
	if err != nil {
		unwindNativeMultiPrimaryStaging(warmStagingBuf, nextWarmSlot, &coldRoots, count, hasStagingVal, &stagingLeaseVal, stagingLeasePtr)
		return next, err
	}
	next.collections, err = setSmallOwnedMap(base.collections, incs[:count], p.ownedCollections, nativeCollectionLifetime{}, mapAdmit)
	if err != nil {
		unwindNativeMultiPrimaryStaging(warmStagingBuf, nextWarmSlot, &coldRoots, count, hasStagingVal, &stagingLeaseVal, stagingLeasePtr)
		return next, err
	}
	if sharePending {
		next.collections.Retain()
		next.pending = next.collections
	} else {
		next.pending, err = setSmallOwnedMap(base.pending, incs[:count], p.ownedCollections, nativeCollectionLifetime{}, mapAdmit)
		if err != nil {
			unwindNativeMultiPrimaryStaging(warmStagingBuf, nextWarmSlot, &coldRoots, count, hasStagingVal, &stagingLeaseVal, stagingLeasePtr)
			return next, err
		}
	}

	// Commit point: every primary root and every structural/map admission has
	// succeeded. Transfer cold roots. When deferWarmRoots is true (combined
	// wave path), keep warm root preparations staged on next.deferredWarm so
	// journal admission, cut admission, and zero-assignment WAL failures can
	// cancel them without charging live-generation history.
	for i := 0; i < count; i++ {
		if coldRoots[i] != nil {
			p.ownedDomains[i].pending = coldRoots[i]
			coldRoots[i] = nil
		}
	}
	if deferWarmRoots && nextWarmSlot > 0 {
		dwCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeDeferredWarmRoots{})))
		var (
			dwLeaseVal memtable.COWExternalLease
			dwLeasePtr *memtable.COWExternalLease
			dwHasVal   bool
			dwErr      error
		)
		if valAlloc, ok := allocator.(nativeExternalValueAllocator); ok {
			dwLeaseVal, dwErr = valAlloc.AcquireExternalValue(dwCharge)
			dwHasVal = true
		} else {
			dwLeasePtr, dwErr = allocator.AdmitNativeBytes(dwCharge)
		}
		if dwErr != nil {
			unwindNativeMultiPrimaryStaging(warmStagingBuf, nextWarmSlot, &coldRoots, count, hasStagingVal, &stagingLeaseVal, stagingLeasePtr)
			return next, dwErr
		}
		dw := &nativeDeferredWarmRoots{
			buf:             warmStagingBuf,
			count:           nextWarmSlot,
			slots:           count,
			hasStagingVal:   hasStagingVal,
			stagingLeaseVal: stagingLeaseVal,
			stagingLeasePtr: stagingLeasePtr,
			hasSelfVal:      dwHasVal,
			selfLeaseVal:    dwLeaseVal,
			selfLeasePtr:    dwLeasePtr,
		}
		for i := 0; i < count; i++ {
			dw.slotIdx[i] = warmSlotIdx[i]
			if warmSlotIdx[i] >= 0 {
				dw.domains[i] = p.ownedDomains[i]
			}
		}
		next.deferredWarm = dw
		warmStagingBuf = nil
		nextWarmSlot = 0
		hasStagingVal = false
		stagingLeaseVal = memtable.COWExternalLease{}
		stagingLeasePtr = nil
		return next, nil
	}
	for i := 0; i < count; i++ {
		if slot := warmSlotIdx[i]; slot >= 0 {
			p.ownedDomains[i].pending = warmStagingBuf[slot].Publish()
		}
	}
	releaseNativeMultiPrimaryWarmStaging(warmStagingBuf, nextWarmSlot)
	if hasStagingVal {
		stagingLeaseVal.Close()
	} else if stagingLeasePtr != nil {
		stagingLeasePtr.Close()
	}
	return next, nil
}

const combinedNativeMutsPoolMaxCap = 20480

type combinedNativeMutsBuf struct {
	muts []memtable.COWMutation
}

// combinedNativeMutsFastCache retains one scratch buffer across GC cycles so
// steady-state flat-combiner waves avoid reallocating up to 20,480 COWMutation
// entries after each GC sweep.
var combinedNativeMutsFastCache atomic.Pointer[combinedNativeMutsBuf]

var combinedNativeMutsPool = sync.Pool{
	New: func() any {
		return &combinedNativeMutsBuf{
			muts: make([]memtable.COWMutation, 0, 64),
		}
	},
}

func acquireCombinedNativeMuts(n int) (*combinedNativeMutsBuf, []memtable.COWMutation) {
	if n <= combinedNativeMutsPoolMaxCap {
		buf := combinedNativeMutsFastCache.Swap(nil)
		if buf == nil {
			buf = combinedNativeMutsPool.Get().(*combinedNativeMutsBuf)
		}
		if cap(buf.muts) < n {
			capSize := n
			if capSize < 64 {
				capSize = 64
			}
			if capSize > combinedNativeMutsPoolMaxCap {
				capSize = combinedNativeMutsPoolMaxCap
			}
			buf.muts = make([]memtable.COWMutation, n, capSize)
		} else {
			buf.muts = buf.muts[:n]
		}
		return buf, buf.muts
	}
	return nil, make([]memtable.COWMutation, n)
}

func releaseCombinedNativeMuts(buf *combinedNativeMutsBuf, allMuts []memtable.COWMutation) {
	if buf == nil {
		return
	}
	clear(allMuts)
	if cap(buf.muts) <= combinedNativeMutsPoolMaxCap {
		buf.muts = buf.muts[:0]
		if combinedNativeMutsFastCache.CompareAndSwap(nil, buf) {
			return
		}
		combinedNativeMutsPool.Put(buf)
	}
}

// prepareCombinedNativePrimaryUpdates coalesces 2..K pairwise-disjoint
// primary-only nativeJSONLogicalGroup plans touching 1..nativeMultiPrimaryFastMax
// collections into ONE combined nativeEngineVersion without mutating any member
// plan's sparse custody (so any pre-install failure can fall back standalone
// cleanly with 100% COWBudget/refcount refund).
func prepareCombinedNativePrimaryUpdates(
	latest backenddb.NativeSemanticState,
	exact *backenddb.Snapshot,
	plans []backenddb.NativePrimaryBatchCombinable,
) (backenddb.NativeFinalizedPublication, error) {
	return prepareCombinedNativePrimaryUpdatesParallel(latest, exact, plans, nil)
}

func prepareCombinedNativePrimaryUpdatesParallel(
	latest backenddb.NativeSemanticState,
	exact *backenddb.Snapshot,
	plans []backenddb.NativePrimaryBatchCombinable,
	runParallel func(tasks, work int, fn func(int)),
) (backenddb.NativeFinalizedPublication, error) {
	return prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(latest, exact, plans, nil, runParallel)
}

func prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(
	latest backenddb.NativeSemanticState,
	exact *backenddb.Snapshot,
	plans []backenddb.NativePrimaryBatchCombinable,
	finalDoc func(incarnation uint64, key []byte) ([]byte, bool),
	runParallel func(tasks, work int, fn func(int)),
) (backenddb.NativeFinalizedPublication, error) {
	if exact == nil || len(plans) < 2 {
		return backenddb.NativeFinalizedPublication{}, backenddb.ErrNativeSemanticUnsupported
	}
	base, ok := latest.(*nativeEngineVersion)
	if !ok || base == nil || base.inventory != nil {
		return backenddb.NativeFinalizedPublication{}, backenddb.ErrNativeSemanticUnsupported
	}
	var (
		changes          [nativeMultiPrimaryFastMax]nativeJSONPrimaryChange
		bucketCounts     [nativeMultiPrimaryFastMax]int
		colRunCounts     [nativeMultiPrimaryFastMax]int
		colHasRebase     [nativeMultiPrimaryFastMax]bool
		anyRebasePlan    bool
		numCols          int
		totalMuts        int
		totalRuns        int
		reportProjection bool
	)
	for i := range plans {
		gPlan, ok := plans[i].(*nativeJSONLogicalGroup)
		if !ok || !gPlan.CanCombineNativePrimaryBatch() {
			return backenddb.NativeFinalizedPublication{}, backenddb.ErrNativeSemanticUnsupported
		}
		if gPlan.reportProjectedGeneration {
			reportProjection = true
		}
		var memberTouched uint8
		for bi := 0; bi < gPlan.count; bi++ {
			b := &gPlan.bindings[bi]
			c, cok := base.collections.Get(b.incarnation)
			named, nok := base.names.Get(b.name)
			if !cok || !nok || named.incarnation != b.incarnation || c == nil {
				return backenddb.NativeFinalizedPublication{}, backenddb.ErrConcurrentModification
			}
			idx := -1
			for k := 0; k < numCols; k++ {
				if changes[k].collection.incarnation == c.incarnation {
					idx = k
					break
				}
			}
			if idx < 0 {
				if numCols >= nativeMultiPrimaryFastMax {
					return backenddb.NativeFinalizedPublication{}, backenddb.ErrNativeSemanticUnsupported
				}
				idx = numCols
				numCols++
				changes[idx] = nativeJSONPrimaryChange{
					collection:        c,
					primaryPolicy:     b.plan.primaryPolicy,
					knownBrandNewKeys: b.plan.knownBrandNewKeys,
				}
			} else {
				if old, _ := c.domains.Get("primary"); old == nil && changes[idx].primaryPolicy != b.plan.primaryPolicy {
					return backenddb.NativeFinalizedPublication{}, backenddb.ErrNativeSemanticUnsupported
				}
				changes[idx].knownBrandNewKeys = changes[idx].knownBrandNewKeys && b.plan.knownBrandNewKeys
			}
			if len(b.plan.mutations) > 0 {
				if memberTouched&(uint8(1)<<uint(idx)) == 0 {
					memberTouched |= uint8(1) << uint(idx)
					changes[idx].generationDelta++
				}
				colRunCounts[idx]++
				totalRuns++
			}
			if gPlan.rebase != nil && bi < len(gPlan.rebase.bindings) && gPlan.rebase.bindings[bi].hasRebase {
				anyRebasePlan = true
				colHasRebase[idx] = true
			}
			bucketCounts[idx] += len(b.plan.mutations)
			totalMuts += len(b.plan.mutations)
		}
	}
	if numCols == 0 || totalMuts == 0 {
		return backenddb.NativeFinalizedPublication{}, backenddb.ErrNativeSemanticUnsupported
	}
	for k := 0; k < numCols; k++ {
		delta := changes[k].generationDelta
		if delta == 0 {
			delta = 1
		}
		if changes[k].collection.documentGeneration > ^uint64(0)-delta {
			return backenddb.NativeFinalizedPublication{}, memtable.ErrCOWCapacity
		}
	}

	// Neither prepareNativeSinglePrimaryUpdateWithDelta nor
	// prepareNativeMultiPrimaryUpdates retains any subslice of changes[k].entries
	// after returning; pool and clear the transient mutation buffer up to 256 entries.
	mutsBuf, allMuts := acquireCombinedNativeMuts(totalMuts)
	defer releaseCombinedNativeMuts(mutsBuf, allMuts)
	// Keep len(changes[k].entries) == bucketCounts[k] before calling
	// prepareNativeMultiPrimaryUpdatesParallelWithSort so documentGeneration
	// increments (:1121) and parallel work sizing (:1181) remain exact.
	// colRuns[k] points at the immutable member b.plan.mutations slices so
	// sortAndCompact(k) merges directly into changes[k].entries[:0] and is
	// idempotent across any retry or unsorted-run fallback.
	off := 0
	for k := 0; k < numCols; k++ {
		changes[k].entries = allMuts[off : off+bucketCounts[k] : off+bucketCounts[k]]
		off += bucketCounts[k]
	}
	var stackRuns [128][]memtable.COWMutation
	var allRuns [][]memtable.COWMutation
	if totalRuns <= len(stackRuns) {
		allRuns = stackRuns[:totalRuns]
	} else {
		allRuns = make([][]memtable.COWMutation, totalRuns)
	}
	var colRuns [nativeMultiPrimaryFastMax][][]memtable.COWMutation
	runOff := 0
	for k := 0; k < numCols; k++ {
		nRuns := colRunCounts[k]
		colRuns[k] = allRuns[runOff : runOff : runOff+nRuns]
		runOff += nRuns
	}
	for i := range plans {
		gPlan := plans[i].(*nativeJSONLogicalGroup)
		for bi := 0; bi < gPlan.count; bi++ {
			b := &gPlan.bindings[bi]
			if len(b.plan.mutations) == 0 {
				continue
			}
			for k := 0; k < numCols; k++ {
				if changes[k].collection.incarnation == b.incarnation {
					colRuns[k] = append(colRuns[k], b.plan.mutations)
					break
				}
			}
		}
	}
	type kwayRunNode struct {
		key    []byte
		runIdx int
		pos    int
	}
	sortAndCompactFallback := func(k int, runs [][]memtable.COWMutation) error {
		entries := changes[k].entries[:0]
		for _, r := range runs {
			entries = append(entries, r...)
		}
		slices.SortStableFunc(entries, func(a, b memtable.COWMutation) int {
			return bytes.Compare(a.Key, b.Key)
		})
		allowRebaseDup := finalDoc != nil && (!anyRebasePlan || colHasRebase[k])
		if !allowRebaseDup {
			for j := 1; j < len(entries); j++ {
				if bytes.Equal(entries[j-1].Key, entries[j].Key) {
					return backenddb.ErrConcurrentModification
				}
			}
			changes[k].entries = entries
			return nil
		}
		inc := changes[k].collection.incarnation
		write := 0
		for j := 0; j < len(entries); {
			end := j + 1
			for end < len(entries) && bytes.Equal(entries[j].Key, entries[end].Key) {
				end++
			}
			chosen := entries[end-1]
			if doc, hasFinal := finalDoc(inc, chosen.Key); hasFinal {
				if len(doc) == 0 || chosen.Flags != node.FlagInline || chosen.Remove {
					return backenddb.ErrConcurrentModification
				}
				chosen.Value = doc
			} else if end-j > 1 {
				return backenddb.ErrConcurrentModification
			}
			entries[write] = chosen
			write++
			j = end
		}
		changes[k].entries = entries[:write]
		return nil
	}
	// Helper to run k-way merge + finalDoc resolution over a slice of sub-runs
	// into dst (which must have capacity >= total entries across subRuns).
	// Returns (written, okOrdered, err).
	mergeSubRunsInto := func(
		dst []memtable.COWMutation,
		subRuns [][]memtable.COWMutation,
		inc uint64,
		allowRebaseDup bool,
	) ([]memtable.COWMutation, bool, error) {
		kwayLess := func(a, b kwayRunNode) bool {
			if c := bytes.Compare(a.key, b.key); c != 0 {
				return c < 0
			}
			return a.runIdx < b.runIdx
		}
		var stackHeap [64]kwayRunNode
		var heap []kwayRunNode
		if len(subRuns) <= len(stackHeap) {
			heap = stackHeap[:0]
		} else {
			heap = make([]kwayRunNode, 0, len(subRuns))
		}
		siftDown := func(idx int) {
			n := len(heap)
			for {
				left := idx*2 + 1
				if left >= n {
					break
				}
				smallest := left
				if right := left + 1; right < n && kwayLess(heap[right], heap[left]) {
					smallest = right
				}
				if !kwayLess(heap[smallest], heap[idx]) {
					break
				}
				heap[idx], heap[smallest] = heap[smallest], heap[idx]
				idx = smallest
			}
		}
		for rIdx, r := range subRuns {
			if len(r) == 0 {
				continue
			}
			heap = append(heap, kwayRunNode{key: r[0].Key, runIdx: rIdx, pos: 0})
		}
		for i := len(heap)/2 - 1; i >= 0; i-- {
			siftDown(i)
		}
		advanceTop := func() (memtable.COWMutation, bool) {
			top := heap[0]
			r := subRuns[top.runIdx]
			m := r[top.pos]
			nextPos := top.pos + 1
			if nextPos < len(r) {
				nextKey := r[nextPos].Key
				if bytes.Compare(top.key, nextKey) > 0 {
					return memtable.COWMutation{}, false
				}
				heap[0] = kwayRunNode{key: nextKey, runIdx: top.runIdx, pos: nextPos}
				siftDown(0)
			} else {
				last := len(heap) - 1
				heap[0] = heap[last]
				heap = heap[:last]
				if len(heap) > 1 {
					siftDown(0)
				}
			}
			return m, true
		}
		out := dst[:0]
		var prevKey []byte
		hasPrev := false
		for len(heap) > 0 {
			chosen, ok := advanceTop()
			if !ok {
				return nil, false, nil
			}
			dupCount := 1
			for len(heap) > 0 && bytes.Equal(heap[0].key, chosen.Key) {
				if !allowRebaseDup {
					return nil, true, backenddb.ErrConcurrentModification
				}
				next, ok := advanceTop()
				if !ok {
					return nil, false, nil
				}
				chosen = next
				dupCount++
			}
			if hasPrev && bytes.Compare(prevKey, chosen.Key) >= 0 {
				return nil, false, nil
			}
			prevKey = chosen.Key
			hasPrev = true
			if allowRebaseDup {
				if doc, hasFinal := finalDoc(inc, chosen.Key); hasFinal {
					if len(doc) == 0 || chosen.Flags != node.FlagInline || chosen.Remove {
						return nil, true, backenddb.ErrConcurrentModification
					}
					chosen.Value = doc
				} else if dupCount > 1 {
					return nil, true, backenddb.ErrConcurrentModification
				}
			}
			out = append(out, chosen)
		}
		return out, true, nil
	}
	sortAndCompact := func(k int) error {
		runs := colRuns[k]
		if len(runs) == 0 {
			changes[k].entries = changes[k].entries[:0]
			return nil
		}
		allowRebaseDup := finalDoc != nil && (!anyRebasePlan || colHasRebase[k])
		inc := changes[k].collection.incarnation
		if len(runs) == 1 {
			r := runs[0]
			out := changes[k].entries[:0]
			for j := 0; j < len(r); j++ {
				if j > 0 {
					cmp := bytes.Compare(r[j-1].Key, r[j].Key)
					if cmp > 0 {
						return sortAndCompactFallback(k, runs)
					}
					if cmp == 0 {
						if !allowRebaseDup {
							return backenddb.ErrConcurrentModification
						}
						return sortAndCompactFallback(k, runs)
					}
				}
				// Copy by value: never mutate runs[0] (member's b.plan.mutations).
				m := r[j]
				if allowRebaseDup {
					if doc, hasFinal := finalDoc(inc, m.Key); hasFinal {
						if len(doc) == 0 || m.Flags != node.FlagInline || m.Remove {
							return backenddb.ErrConcurrentModification
						}
						m.Value = doc
					}
				}
				out = append(out, m)
			}
			changes[k].entries = out
			return nil
		}
		// Fast path for pairwise-disjoint sorted runs (e.g., concurrent
		// SERIAL/append-only inserts where each tx allocates a disjoint key
		// range): sort the <=64 run headers by minKey and verify strict
		// pairwise disjointness plus internal strict order in one pass,
		// skipping the K-way binary heap (~12 compares/key -> 1 compare/key).
		if len(runs) <= 64 {
			type disjointRunRange struct {
				runIdx int
				minKey []byte
				maxKey []byte
			}
			var orderBuf [64]disjointRunRange
			order := orderBuf[:0]
			for rIdx, r := range runs {
				if len(r) == 0 {
					continue
				}
				order = append(order, disjointRunRange{runIdx: rIdx, minKey: r[0].Key, maxKey: r[len(r)-1].Key})
			}
			if len(order) == 0 {
				changes[k].entries = changes[k].entries[:0]
				return nil
			}
			for i := 1; i < len(order); i++ {
				cur := order[i]
				j := i - 1
				for j >= 0 && bytes.Compare(order[j].minKey, cur.minKey) > 0 {
					order[j+1] = order[j]
					j--
				}
				order[j+1] = cur
			}
			disjoint := true
			for i := 1; i < len(order); i++ {
				if bytes.Compare(order[i-1].maxKey, order[i].minKey) >= 0 {
					disjoint = false
					break
				}
			}
			if disjoint {
				out := changes[k].entries[:0]
				orderedOK := true
				for _, rr := range order {
					r := runs[rr.runIdx]
					for j := 0; j < len(r); j++ {
						if j > 0 {
							cmp := bytes.Compare(r[j-1].Key, r[j].Key)
							if cmp > 0 {
								orderedOK = false
								break
							}
							if cmp == 0 {
								if !allowRebaseDup {
									return backenddb.ErrConcurrentModification
								}
								orderedOK = false
								break
							}
						}
						m := r[j]
						if allowRebaseDup {
							if doc, hasFinal := finalDoc(inc, m.Key); hasFinal {
								if len(doc) == 0 || m.Flags != node.FlagInline || m.Remove {
									return backenddb.ErrConcurrentModification
								}
								m.Value = doc
							}
						}
						out = append(out, m)
					}
					if !orderedOK {
						break
					}
				}
				if orderedOK {
					changes[k].entries = out
					return nil
				}
				return sortAndCompactFallback(k, runs)
			}
		}
		out, okOrd, mErr := mergeSubRunsInto(changes[k].entries[:0], runs, inc, allowRebaseDup)
		if mErr != nil {
			return mErr
		}
		if !okOrd {
			return sortAndCompactFallback(k, runs)
		}
		changes[k].entries = out
		return nil
	}

	// Parallel range-partitioned k-way merge for large overlapping collections
	// (e.g. hot-key Zipf updates across 16-32 wave members) executed in ONE flat
	// runParallel pass alongside sibling collections so no nested runParallel
	// call ever touches cowWaveWorkerPool.runMu.
	const (
		parallelMergeMaxParts = 8
		parallelMergeMinMuts  = 1024
		parallelMergeMinRuns  = 4
	)
	type mergePartPlan struct {
		active   bool
		nParts   int
		subRuns  [parallelMergeMaxParts][][]memtable.COWMutation
		partOff  [parallelMergeMaxParts]int
		partCap  [parallelMergeMaxParts]int
		partLen  [parallelMergeMaxParts]int
		partErr  [parallelMergeMaxParts]error
		partFail [parallelMergeMaxParts]bool
	}
	var partPlans *[nativeMultiPrimaryFastMax]mergePartPlan
	if runParallel != nil {
		for k := 0; k < numCols; k++ {
			runs := colRuns[k]
			if len(runs) < parallelMergeMinRuns || bucketCounts[k] < parallelMergeMinMuts || len(runs) > 64 {
				continue
			}
			// Skip if pairwise-disjoint (single linear pass is already optimal).
			disjoint := true
			longestIdx := -1
			longestLen := 0
			type rng struct {
				minKey []byte
				maxKey []byte
			}
			var rngsBuf [64]rng
			rngs := rngsBuf[:0]
			for rIdx, r := range runs {
				if len(r) == 0 {
					continue
				}
				if len(r) > longestLen {
					longestLen = len(r)
					longestIdx = rIdx
				}
				rngs = append(rngs, rng{minKey: r[0].Key, maxKey: r[len(r)-1].Key})
			}
			if longestIdx < 0 || longestLen < 16 || len(rngs) < parallelMergeMinRuns {
				continue
			}
			for i := 1; i < len(rngs); i++ {
				cur := rngs[i]
				j := i - 1
				for j >= 0 && bytes.Compare(rngs[j].minKey, cur.minKey) > 0 {
					rngs[j+1] = rngs[j]
					j--
				}
				rngs[j+1] = cur
			}
			for i := 1; i < len(rngs); i++ {
				if bytes.Compare(rngs[i-1].maxKey, rngs[i].minKey) >= 0 {
					disjoint = false
					break
				}
			}
			if disjoint {
				continue
			}
			nParts := bucketCounts[k] / 512
			if nParts > parallelMergeMaxParts {
				nParts = parallelMergeMaxParts
			}
			if nParts > longestLen/2 {
				nParts = longestLen / 2
			}
			if nParts < 2 {
				continue
			}
			longest := runs[longestIdx]
			var pivots [parallelMergeMaxParts - 1][]byte
			pivotsOK := true
			for p := 0; p < nParts-1; p++ {
				piv := longest[(p+1)*longestLen/nParts].Key
				if p > 0 && bytes.Compare(pivots[p-1], piv) >= 0 {
					pivotsOK = false
					break
				}
				pivots[p] = piv
			}
			if !pivotsOK {
				continue
			}
			// Binary-search each run at the P-1 pivots and verify boundary order
			// so no key straddles adjacent partitions when runs are sorted.
			var splitBounds [64][parallelMergeMaxParts + 1]int
			splitsOK := true
			for rIdx, r := range runs {
				splitBounds[rIdx][0] = 0
				splitBounds[rIdx][nParts] = len(r)
				if len(r) == 0 {
					for p := 1; p < nParts; p++ {
						splitBounds[rIdx][p] = 0
					}
					continue
				}
				prevPos := 0
				for p := 1; p < nParts; p++ {
					piv := pivots[p-1]
					lo, hi := prevPos, len(r)
					for lo < hi {
						mid := int(uint(lo+hi) >> 1)
						if bytes.Compare(r[mid].Key, piv) < 0 {
							lo = mid + 1
						} else {
							hi = mid
						}
					}
					if lo > 0 && bytes.Compare(r[lo-1].Key, piv) >= 0 {
						splitsOK = false
						break
					}
					if lo < len(r) && bytes.Compare(r[lo].Key, piv) < 0 {
						splitsOK = false
						break
					}
					splitBounds[rIdx][p] = lo
					prevPos = lo
				}
				if !splitsOK {
					break
				}
				for p := 0; p < nParts; p++ {
					lo := splitBounds[rIdx][p]
					hi := splitBounds[rIdx][p+1]
					if lo < hi {
						if p > 0 && bytes.Compare(r[lo].Key, pivots[p-1]) < 0 {
							splitsOK = false
							break
						}
						if p < nParts-1 && bytes.Compare(r[hi-1].Key, pivots[p]) >= 0 {
							splitsOK = false
							break
						}
					}
				}
				if !splitsOK {
					break
				}
			}
			if !splitsOK {
				continue
			}
			if partPlans == nil {
				partPlans = new([nativeMultiPrimaryFastMax]mergePartPlan)
			}
			pp := &partPlans[k]
			// Backing slice for sub-run headers across all P partitions (1 small alloc).
			flatSubRuns := make([][]memtable.COWMutation, nParts*len(runs))
			off := 0
			for p := 0; p < nParts; p++ {
				sr := flatSubRuns[p*len(runs) : (p+1)*len(runs)]
				pCap := 0
				for rIdx, r := range runs {
					lo := splitBounds[rIdx][p]
					hi := splitBounds[rIdx][p+1]
					if lo < hi {
						sr[rIdx] = r[lo:hi]
						pCap += hi - lo
					}
				}
				pp.subRuns[p] = sr
				pp.partOff[p] = off
				pp.partCap[p] = pCap
				off += pCap
			}
			pp.nParts = nParts
			pp.active = true
		}
	}

	var (
		next *nativeEngineVersion
		err  error
	)
	if partPlans != nil {
		plans := partPlans
		type mergeTask struct {
			colIdx  int
			partIdx int // -1 => full sortAndCompact(colIdx)
		}
		var tasksBuf [nativeMultiPrimaryFastMax * parallelMergeMaxParts]mergeTask
		tasks := tasksBuf[:0]
		for k := 0; k < numCols; k++ {
			if plans[k].active {
				for p := 0; p < plans[k].nParts; p++ {
					tasks = append(tasks, mergeTask{colIdx: k, partIdx: p})
				}
			} else {
				tasks = append(tasks, mergeTask{colIdx: k, partIdx: -1})
			}
		}
		var wholeErrs [nativeMultiPrimaryFastMax]error
		runParallel(len(tasks), totalMuts, func(ti int) {
			t := tasks[ti]
			k := t.colIdx
			if t.partIdx < 0 {
				wholeErrs[k] = sortAndCompact(k)
				return
			}
			pp := &plans[k]
			p := t.partIdx
			if pp.partCap[p] == 0 {
				pp.partLen[p] = 0
				return
			}
			allowRebaseDup := finalDoc != nil && (!anyRebasePlan || colHasRebase[k])
			inc := changes[k].collection.incarnation
			dst := changes[k].entries[pp.partOff[p] : pp.partOff[p] : pp.partOff[p]+pp.partCap[p]]
			out, okOrd, mErr := mergeSubRunsInto(dst, pp.subRuns[p], inc, allowRebaseDup)
			if mErr != nil {
				pp.partErr[p] = mErr
				return
			}
			if !okOrd {
				pp.partFail[p] = true
				return
			}
			pp.partLen[p] = len(out)
		})
		for k := 0; k < numCols; k++ {
			if !plans[k].active {
				if wholeErrs[k] != nil {
					return backenddb.NativeFinalizedPublication{}, wholeErrs[k]
				}
				continue
			}
			pp := &plans[k]
			// Scan ALL partitions for unsorted-input fallback FIRST so a sibling
			// partition's spurious partErr cannot preempt sortAndCompactFallback.
			needFallback := false
			for p := 0; p < pp.nParts; p++ {
				if pp.partFail[p] {
					needFallback = true
				}
			}
			if needFallback {
				if fbErr := sortAndCompactFallback(k, colRuns[k]); fbErr != nil {
					return backenddb.NativeFinalizedPublication{}, fbErr
				}
				continue
			}
			for p := 0; p < pp.nParts; p++ {
				if pp.partErr[p] != nil {
					return backenddb.NativeFinalizedPublication{}, pp.partErr[p]
				}
			}
			// Compact partition outputs tightly into changes[k].entries in-place.
			baseSlice := changes[k].entries[:bucketCounts[k]]
			w := 0
			for p := 0; p < pp.nParts; p++ {
				n := pp.partLen[p]
				if n == 0 {
					continue
				}
				srcOff := pp.partOff[p]
				if w != srcOff {
					copy(baseSlice[w:w+n], baseSlice[srcOff:srcOff+n])
				}
				w += n
			}
			changes[k].entries = baseSlice[:w]
		}
		if numCols == 1 {
			next, _, err = prepareNativeSinglePrimaryUpdateWithDeltaParallel(
				base,
				changes[0].collection,
				changes[0].entries,
				changes[0].primaryPolicy,
				true,
				reportProjection,
				changes[0].knownBrandNewKeys,
				nil,
				changes[0].generationDelta,
				runParallel,
				true,
			)
		} else {
			next, err = prepareNativeMultiPrimaryUpdatesParallelWithSort(base, changes[:numCols], reportProjection, false, nil, runParallel, true, nil)
		}
	} else if numCols == 1 {
		sortSingle := func() {
			err = sortAndCompact(0)
		}
		if runParallel != nil && totalMuts >= 64 {
			// Phase 1 overlaps sort/dup-check with sibling journal prep and joins,
			// releasing s.stepBInOuter so Phase 2 bulk encoding fans out across all workers.
			runParallel(1, totalMuts, func(int) { sortSingle() })
		} else {
			sortSingle()
		}
		if err == nil {
			next, _, err = prepareNativeSinglePrimaryUpdateWithDeltaParallel(
				base,
				changes[0].collection,
				changes[0].entries,
				changes[0].primaryPolicy,
				true,
				reportProjection,
				changes[0].knownBrandNewKeys,
				nil,
				changes[0].generationDelta,
				runParallel,
				true,
			)
		}
	} else if runParallel != nil {
		// Defer per-collection k-way merge/sortAndCompact into the parallel barrier so
		// multi-table merging overlaps across cores alongside journal prep (both
		// finalDoc != nil and finalDoc == nil); sortedDone[i] guards against
		// ErrCOWCapacity double-compaction.
		next, err = prepareNativeMultiPrimaryUpdatesParallelWithSort(base, changes[:numCols], reportProjection, true, sortAndCompact, runParallel, true, nil)
	} else {
		for k := 0; k < numCols; k++ {
			if err = sortAndCompact(k); err != nil {
				return backenddb.NativeFinalizedPublication{}, err
			}
		}
		next, err = prepareNativeMultiPrimaryUpdatesParallel(base, changes[:numCols], reportProjection, false, nil, true)
	}
	if err != nil {
		return nativeFinalizedPublication(next), err
	}
	if !next.noPendingTyped {
		if err = nativeTypedEnsureConstructible(next, exact); err != nil {
			return nativeFinalizedPublication(next), err
		}
	}
	return nativeFinalizedPublication(next), nil
}

func nativeFinalizedPublication(next *nativeEngineVersion) backenddb.NativeFinalizedPublication {
	if next == nil {
		return backenddb.NativeFinalizedPublication{}
	}
	return backenddb.NativeFinalizedPublication{State: next}
}

func nativeMutationsNonTombstone(entries []memtable.COWMutation) bool {
	for i := range entries {
		if entries[i].Remove {
			return false
		}
	}
	return true
}

func prepareNativeCollectionChanges(base *nativeEngineVersion, changes []nativeJSONPrimaryChange, named []nativeNamedCollectionChange, reportProjection bool) (*nativeEngineVersion, error) {
	return prepareNativeCollectionChangesWithAllocator(base, changes, named, reportProjection, nil)
}

func prepareNativeCollectionChangesWithAllocator(base *nativeEngineVersion, changes []nativeJSONPrimaryChange, named []nativeNamedCollectionChange, reportProjection bool, overrideAlloc backenddb.NativeSemanticAllocator) (*nativeEngineVersion, error) {
	count := len(changes) + len(named)
	if base == nil || base.inventory != nil || count == 0 || (len(changes) != 0 && len(named) != 0) {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	if len(changes) == 1 && len(changes[0].additional) == 0 && changes[0].typed == nil {
		next, _, err := prepareNativeSinglePrimaryUpdateWithDeltaParallelAllocator(base, changes[0].collection, changes[0].entries, changes[0].primaryPolicy, false, reportProjection, changes[0].knownBrandNewKeys, changes[0].prebuiltPrimary, 1, nil, false, overrideAlloc)
		return next, err
	}
	if len(changes) >= nativeMultiPrimaryFastMin && len(changes) <= nativeMultiPrimaryFastMax {
		primaryOnly := true
		for i := range changes {
			if len(changes[i].additional) != 0 || changes[i].typed != nil {
				primaryOnly = false
				break
			}
			if changes[i].collection != nil {
				for j := 0; j < i; j++ {
					if changes[j].collection != nil && changes[j].collection.incarnation == changes[i].collection.incarnation {
						primaryOnly = false
						break
					}
				}
				if !primaryOnly {
					break
				}
			}
		}
		if primaryOnly {
			return prepareNativeMultiPrimaryUpdatesParallelAllocator(base, changes, reportProjection, false, nil, false, overrideAlloc)
		}
	}
	domainCount := len(changes)
	for _, change := range changes {
		if len(change.additional) > int(^uint(0)>>1)-domainCount {
			return nil, memtable.ErrCOWCapacity
		}
		domainCount += len(change.additional)
	}
	for _, change := range named {
		if len(change.domains) > int(^uint(0)>>1)-domainCount {
			return nil, memtable.ErrCOWCapacity
		}
		domainCount += len(change.domains)
	}
	allocator := overrideAlloc
	if allocator == nil {
		allocator = base.allocator
	}
	next, err := newNativeEnginePreparation(base, count, domainCount, allocator)
	if err != nil {
		return nil, err
	}
	p := next.preparation
	defer p.sealPrivateBuilders(next)
	var stagedHead *stagedNativeWarmRoot
	defer func() {
		if stagedHead != nil {
			cancelStagedNativeWarmRoots(stagedHead)
		}
	}()
	admit := func(n uint64) (cowbtree.OwnedMapLease, error) { return allocator.AdmitNativeBytes(n) }
	if base.catalog != nil {
		(nativeDomainLifetime{}).Retain(base.catalog)
		next.catalog = base.catalog
	}
	sharePending := base.pending == base.collections
	var singleCurrent *nativeCollectionState
	var singleCurrentChecked bool
	var singleCurrentExists bool
	if count == 1 {
		var target *nativeCollectionState
		if len(changes) != 0 {
			target = changes[0].collection
		} else {
			target = named[0].collection
		}
		if target != nil {
			singleCurrent, singleCurrentExists = base.collections.Get(target.incarnation)
			singleCurrentChecked = true
			if !sharePending && singleCurrentExists && base.collections.Len() == 1 {
				if base.pending.Len() == 0 {
					sharePending = true
				} else if base.pending.Len() == 1 {
					_, sharePending = base.pending.Get(target.incarnation)
				}
			}
		}
	} else {
		p.names, err = cowbtree.NewOwnedMapBuilder(base.names, count, nativeCollectionLifetime{}, admit)
		if err != nil {
			return next, err
		}
		p.collections, err = cowbtree.NewOwnedMapBuilder(base.collections, count, nativeCollectionLifetime{}, admit)
		if err != nil {
			return next, err
		}
		if !sharePending {
			p.pending, err = cowbtree.NewOwnedMapBuilder(base.pending, count, nativeCollectionLifetime{}, admit)
			if err != nil {
				return next, err
			}
		}
	}
	for changeIndex := 0; changeIndex < count; changeIndex++ {
		var change nativeJSONPrimaryChange
		var namedChange nativeNamedCollectionChange
		primary := len(changes) != 0
		if primary {
			change = changes[changeIndex]
		} else {
			namedChange = named[changeIndex]
			change.collection = namedChange.collection
		}
		c, entries := change.collection, change.entries
		if c == nil {
			return next, backenddb.ErrNativeSemanticUnsupported
		}
		var current *nativeCollectionState
		var exists bool
		if singleCurrentChecked {
			current, exists = singleCurrent, singleCurrentExists
		} else {
			current, exists = base.collections.Get(c.incarnation)
		}
		if !exists || (primary && current != c) || (!primary && current.schema != c.schema) {
			return next, backenddb.ErrConcurrentModification
		}
		if !primary {
			c = current
		}
		if !primary && c.documentGeneration != namedChange.sourceGeneration {
			return next, backenddb.ErrConcurrentModification
		}
		generation := c.documentGeneration
		if primary && (len(entries) != 0 || change.typed != nil) {
			delta := change.generationDelta
			if delta == 0 {
				delta = 1
			}
			if generation > ^uint64(0)-delta {
				return next, memtable.ErrCOWCapacity
			}
			generation += delta
		}
		domainCount := 1 + len(change.additional)
		if !primary {
			domainCount = len(namedChange.domains)
		}
		shareDomains := c.pending == c.domains || (c.domains.Len() == 0 && c.pending.Len() == 0)
		if domainCount == 1 {
			// Single-domain update (e.g. primary-only collection in a mixed
			// multi-collection commit, typed-only primary update, or single
			// named-domain update): use scalar locals so no inputs array is
			// allocated or escapes.
			name, policy, rows, prebuilt := "primary", change.primaryPolicy, entries, change.prebuiltPrimary
			var replace bool
			var expectedInterp uint64
			if !primary {
				delta := namedChange.domains[0]
				name, policy, rows, prebuilt = delta.name, delta.policy, delta.entries, nil
				replace = delta.replace
				expectedInterp = delta.expectedInterpretation
				if name == "primary" || name == nativeCatalogDomainName || name == "" {
					return next, backenddb.ErrNativeSemanticUnsupported
				}
			}
			old, ok := c.domains.Get(name)
			if !shareDomains && ok && c.domains.Len() == 1 {
				if c.pending.Len() == 0 {
					shareDomains = true
				} else if c.pending.Len() == 1 {
					_, shareDomains = c.pending.Get(name)
				}
			}
			root, catalogRoot := uint64(0), uint64(0)
			if old != nil {
				catalogRoot = old.catalogRoot
				root = old.baseRoot
				// The legacy primary-only adapter did not carry a policy.
				// Preserve its exact original physical-domain policy.
				if primary {
					policy = old.storagePolicy
				}
			}
			interpretation := uint64(1)
			if old != nil {
				interpretation = old.interpretation
			}
			if !primary {
				expected := uint64(0)
				if old != nil {
					expected = old.interpretation
				}
				if expectedInterp != expected {
					return next, backenddb.ErrConcurrentModification
				}
				if replace {
					if interpretation == ^uint64(0) {
						return next, memtable.ErrCOWCapacity
					}
					if old != nil {
						interpretation++
					}
					old, root = nil, 0
				}
			}
			knownBrandNew := change.knownBrandNewKeys && nativeKnownBrandNewDomain(name)
			domain, staged, derr := stageNativeDomainUpdateObservedWithAdmit(old, name, root, interpretation, policy, rows, allocator, admit, reportProjection, knownBrandNew, prebuilt)
			if staged != nil {
				staged.next = stagedHead
				stagedHead = staged
			}
			if domain != nil {
				p.ownedDomains = append(p.ownedDomains, domain)
			}
			if derr != nil {
				if refusal, ok := derr.(*memtable.COWProjectedGenerationRefusal); ok {
					derr = &nativeInsertProjectedRefusal{
						pressure: backenddb.NativeProjectedGenerationPressure{Collection: c.incarnation, Domain: name, Refusal: refusal},
						schema:   weak.Make(c.schema),
					}
				}
				return next, derr
			}
			if !primary && replace {
				domain.catalogRoot = catalogRoot
				domain.sourceGeneration = namedChange.sourceGeneration
			}
			if primary && change.typed != nil {
				next.noPendingTyped = false
				// Clone only private headers: their original vector receipts remain
				// shared, while reprepare never grafts into the staged chain itself.
				typed, cloneErr := cloneNativeTypedSuffix(change.typed, nil, admit)
				if typed != nil {
					tail := typed
					for tail.previous != nil {
						tail = tail.previous
					}
					tail.previous = domain.typed // transfer this original inherited edge
					domain.typed = typed         // adopt partial headers before observing error
				}
				if cloneErr != nil {
					return next, cloneErr
				}
			}
			p.domains, err = c.domains.SetSingle(name, domain, nativeDomainLifetime{}, admit)
			if err != nil {
				return next, err
			}
			if shareDomains {
				p.domains.Retain()
				p.pendingDomains = p.domains
			} else {
				p.pendingDomains, err = c.pending.SetSingle(name, domain, nativeDomainLifetime{}, admit)
				if err != nil {
					return next, err
				}
			}
		} else {
			p.domainBuilder, err = cowbtree.NewOwnedMapBuilder(c.domains, domainCount, nativeDomainLifetime{}, admit)
			if err != nil {
				return next, err
			}
			if !shareDomains {
				p.pendingDomainBuilder, err = cowbtree.NewOwnedMapBuilder(c.pending, domainCount, nativeDomainLifetime{}, admit)
				if err != nil {
					return next, err
				}
			}
			var inputsInline [8]preparedNativeDomainInput
			inputs := inputsInline[:0]
			if domainCount > len(inputsInline) {
				inputs = make([]preparedNativeDomainInput, 0, domainCount)
			}
			totalDomainRows := 0
			distinctNames := domainCount >= 2
			for i := 0; i < domainCount; i++ {
				name, policy, rows, prebuilt := "primary", change.primaryPolicy, entries, change.prebuiltPrimary
				if primary && i > 0 {
					delta := change.additional[i-1]
					name, policy, rows, prebuilt = delta.name, delta.policy, delta.entries, delta.prebuilt
				}
				var delta nativeNamedDomainChange
				if !primary {
					delta = namedChange.domains[i]
					name, policy, rows, prebuilt = delta.name, delta.policy, delta.entries, nil
					if name == "primary" || name == nativeCatalogDomainName || name == "" {
						return next, backenddb.ErrNativeSemanticUnsupported
					}
				}
				if distinctNames {
					for j := 0; j < len(inputs); j++ {
						if inputs[j].name == name {
							distinctNames = false
							break
						}
					}
				}
				old, _ := c.domains.Get(name)
				root, catalogRoot := uint64(0), uint64(0)
				if old != nil {
					catalogRoot = old.catalogRoot
					root = old.baseRoot
					// The legacy primary-only adapter did not carry a policy.
					// Preserve its exact original physical-domain policy.
					if primary && i == 0 {
						policy = old.storagePolicy
					}
				}
				interpretation := uint64(1)
				if old != nil {
					interpretation = old.interpretation
				}
				if !primary {
					expected := uint64(0)
					if old != nil {
						expected = old.interpretation
					}
					if delta.expectedInterpretation != expected {
						return next, backenddb.ErrConcurrentModification
					}
					if delta.replace {
						if interpretation == ^uint64(0) {
							return next, memtable.ErrCOWCapacity
						}
						if old != nil {
							interpretation++
						}
						old, root = nil, 0
					}
				}
				totalDomainRows += len(rows)
				inputs = append(inputs, preparedNativeDomainInput{
					name:           name,
					policy:         policy,
					rows:           rows,
					prebuilt:       prebuilt,
					old:            old,
					root:           root,
					catalogRoot:    catalogRoot,
					interpretation: interpretation,
					replace:        !primary && delta.replace,
				})
			}

			// Each domain has an independent COWWriter and distinct sorted mutation
			// slice. For large multi-domain bulk batches (e.g. primary + index-state
			// + secondary indexes), prepare domains concurrently to slash the serial
			// critical section under nativeBulkInsertMu while adopting all prepared
			// domains and checking errors in deterministic index order.
			var preparedDomains []*nativeDomainState
			if distinctNames && domainCount >= 2 && totalDomainRows >= 1500 {
				// Copy inputs only on the large bulk path so inputsInline stays
				// stack-allocated for all small multi-domain updates.
				parallelInputs := make([]preparedNativeDomainInput, len(inputs))
				copy(parallelInputs, inputs)
				var preparedStaged []*stagedNativeWarmRoot
				var preparedErrs []error
				preparedDomains, preparedStaged, preparedErrs = prepareNativeDomainsParallel(parallelInputs, allocator, reportProjection, change.knownBrandNewKeys)
				// Adopt every non-nil prepared domain and staged warm root before
				// checking errors so rollback cleanly cancels warm roots and
				// refunds every domain's COW lease.
				for i := 0; i < domainCount; i++ {
					if preparedStaged[i] != nil {
						preparedStaged[i].next = stagedHead
						stagedHead = preparedStaged[i]
					}
					if preparedDomains[i] != nil {
						p.ownedDomains = append(p.ownedDomains, preparedDomains[i])
					}
				}
				for i := 0; i < domainCount; i++ {
					if derr := preparedErrs[i]; derr != nil {
						if refusal, ok := derr.(*memtable.COWProjectedGenerationRefusal); ok {
							derr = &nativeInsertProjectedRefusal{
								pressure: backenddb.NativeProjectedGenerationPressure{Collection: c.incarnation, Domain: inputs[i].name, Refusal: refusal},
								schema:   weak.Make(c.schema),
							}
						}
						return next, derr
					}
				}
			}

			for i := 0; i < domainCount; i++ {
				in := &inputs[i]
				name := in.name
				var domain *nativeDomainState
				if preparedDomains != nil {
					domain = preparedDomains[i]
				} else {
					knownBrandNew := change.knownBrandNewKeys && nativeKnownBrandNewDomain(name)
					var staged *stagedNativeWarmRoot
					domain, staged, err = stageNativeDomainUpdateObservedWithAdmit(in.old, name, in.root, in.interpretation, in.policy, in.rows, allocator, admit, reportProjection, knownBrandNew, in.prebuilt)
					if staged != nil {
						staged.next = stagedHead
						stagedHead = staged
					}
					if domain != nil {
						p.ownedDomains = append(p.ownedDomains, domain)
					}
					if err != nil {
						if refusal, ok := err.(*memtable.COWProjectedGenerationRefusal); ok {
							err = &nativeInsertProjectedRefusal{
								pressure: backenddb.NativeProjectedGenerationPressure{Collection: c.incarnation, Domain: name, Refusal: refusal},
								schema:   weak.Make(c.schema),
							}
						}
						return next, err
					}
				}
				if in.replace {
					domain.catalogRoot = in.catalogRoot
					domain.sourceGeneration = namedChange.sourceGeneration
				}
				if primary && i == 0 && change.typed != nil {
					next.noPendingTyped = false
					// Clone only private headers: their original vector receipts remain
					// shared, while reprepare never grafts into the staged chain itself.
					typed, cloneErr := cloneNativeTypedSuffix(change.typed, nil, admit)
					if typed != nil {
						tail := typed
						for tail.previous != nil {
							tail = tail.previous
						}
						tail.previous = domain.typed // transfer this original inherited edge
						domain.typed = typed         // adopt partial headers before observing error
					}
					if cloneErr != nil {
						return next, cloneErr
					}
				}
				if err = p.domainBuilder.Set(name, domain); err != nil {
					return next, err
				}
				if !shareDomains {
					if err = p.pendingDomainBuilder.Set(name, domain); err != nil {
						return next, err
					}
				}
			}
			if shareDomains {
				domains := p.domainBuilder.Seal()
				p.domainBuilder = nil
				domains.Retain()
				p.domains = domains
				p.pendingDomains = domains
			} else {
				p.domains, p.pendingDomains = p.domainBuilder.Seal(), p.pendingDomainBuilder.Seal()
				p.domainBuilder, p.pendingDomainBuilder = nil, nil
			}
		}
		c.schema.retain()
		p.schema = c.schema
		valAlloc, _ := allocator.(nativeExternalValueAllocator)
		replacement, err := newNativeCollectionStateWithValueAllocator(c.incarnation, generation, p.schema, p.domains, p.pendingDomains, valAlloc, admit)
		if err != nil {
			return next, err
		}
		p.schema, p.domains, p.pendingDomains = nil, nil, nil
		p.ownedCollections = append(p.ownedCollections, replacement)
		if count == 1 {
			next.names, err = base.names.SetSingle(c.schema.meta.Name, replacement, nativeCollectionLifetime{}, admit)
			if err != nil {
				return next, err
			}
			next.collections, err = base.collections.SetSingle(c.incarnation, replacement, nativeCollectionLifetime{}, admit)
			if err != nil {
				return next, err
			}
			if sharePending {
				next.collections.Retain()
				next.pending = next.collections
			} else {
				next.pending, err = base.pending.SetSingle(c.incarnation, replacement, nativeCollectionLifetime{}, admit)
				if err != nil {
					return next, err
				}
			}
		} else {
			if err = p.names.Set(c.schema.meta.Name, replacement); err != nil {
				return next, err
			}
			if err = p.collections.Set(c.incarnation, replacement); err != nil {
				return next, err
			}
			if !sharePending {
				if err = p.pending.Set(c.incarnation, replacement); err != nil {
					return next, err
				}
			}
		}
	}
	if count != 1 && sharePending {
		sealed := p.collections.Seal()
		p.collections = nil
		sealed.Retain()
		next.collections = sealed
		next.pending = sealed
	}
	// Commit point: every domain, collection, and engine admission has
	// succeeded. Infallibly publish all staged warm roots.
	if stagedHead != nil {
		publishStagedNativeWarmRoots(stagedHead)
		stagedHead = nil
	}
	return next, nil
}

// The registered singleton preparation retains its unindexed capability only.
// Indexed foreground writes use the original ConditionalTxn logical planner;
// startup recovery invokes the registered replay handler, not this callback.
func prepareNativeJSONInsertCommand(_ *backenddb.DB, env commitlog.CommandEnvelope, basis backenddb.NativeSemanticState, snapshot *backenddb.Snapshot, _ *backenddb.StableResourceCaptureLease) (publication *backenddb.NativePreparedPublication, resultErr error) {
	base, ok := basis.(*nativeEngineVersion)
	if !ok || base.inventory != nil || snapshot == nil {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	// Canonical decoding's document descriptors are bounded by the payload. This
	// private scope ends before returning; actual rows are copied by COW Prepare.
	lease, err := base.allocator.AdmitNativeBytes(memtable.COWAllocationCharge(uint64(len(env.Payload)) * 8))
	if err != nil {
		return nil, err
	}
	transferred := false
	defer func() {
		if !transferred {
			lease.Close()
		}
	}()
	decoded, err := commitlog.DecodeCollectionInsertBatchByIDPayload(env.Payload)
	if err != nil {
		return nil, err
	}
	defer func() { decoded = commitlog.CollectionInsertBatchByIDPayload{} }()
	c, ok := base.names.Get(decoded.Collection)
	if !ok {
		return nil, tree.ErrKeyNotFound
	}
	if len(c.schema.meta.Indexes) != 0 || c.schema.meta.Options.ColumnStore != nil || normalizedDocumentFormat(c.schema.meta.Options.DocumentFormat) == DocumentFormatTemplateV1 {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	if _, err = nativeJSONMeta(*c.schema.meta); err != nil {
		return nil, err
	}
	mutations := make([]memtable.COWMutation, len(decoded.Documents))
	effects := make([]txnhistory.Effect, len(decoded.Documents))
	ns := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: c.incarnation, Domain: 1, Interpretation: 1}
	for i, row := range decoded.Documents {
		mutations[i] = memtable.COWMutation{Key: row.ID, Value: row.Document, Flags: node.FlagInline}
		effects[i] = txnhistory.Effect{Namespace: ns, Kind: txnhistory.PointEffect, Key: row.ID}
	}
	next, err := prepareNativeJSONPrimary(base, c, mutations)
	mutations = nil
	if err != nil {
		if next != nil {
			record := next.Release()
			next = nil
			err = joinErrors(err, finishPrivateNative(record))
		}
		return nil, err
	}
	custody, err := newNativeMutationCustody(0, 1, base.allocator)
	if err != nil {
		record := next.Release()
		next = nil
		return nil, joinErrors(err, finishPrivateNative(record))
	}
	replacement, _ := next.collections.Get(c.incarnation)
	(nativeCollectionLifetime{}).Retain(replacement)
	custody.adoptCollection(replacement)
	custody.refund.control = lease
	transferred = true
	// Effects own keys independently of decoded input through the retained source.
	domain, _ := replacement.domains.Get("primary")
	for i := range effects {
		row, _ := domain.pending.Get(effects[i].Key)
		effects[i].Key = nativeBorrowedStringBytes(row.Key)
	}
	return &backenddb.NativePreparedPublication{Basis: basis, State: next, Custody: custody, Effects: effects, Dependencies: effects}, nil
}
