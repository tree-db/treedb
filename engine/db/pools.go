package db

import (
	"bytes"
	"cmp"
	"errors"
	"math"
	"slices"
	"sync"
	"time"
	"unsafe"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/retainedalloc"
	"treedb.dev/internal/tree"
)

// Iterator is the internal interface for iteration.
type Iterator interface {
	Valid() bool
	Next()
	Key() []byte
	Value() []byte
	KeyCopy(dst []byte) []byte
	ValueCopy(dst []byte) []byte
	Close() error
	Error() error
	// Reset resets the iterator for reuse.
	Reset(start, end []byte)
}

// SnapshotPool centralizes Snapshot allocation and cleanup.
//
// Exported Snapshot handles are deliberately not reused. A caller can retain a
// pointer after Close, and reactivating that same address would let the stale
// alias operate on an unrelated snapshot. No generation stored in the reused
// object can distinguish those aliases.
type SnapshotPool struct{}

// oneShotRead is never exposed to callers, callbacks, or iterators. Its owner
// performs exactly one synchronous owned-value read before returning it to the
// pool. Exported Snapshot handles must never enter this pool.
type oneShotRead struct {
	snapshot Snapshot
	body     snapshotBody
	// Fixed synchronous successor storage belongs to this existing private read
	// owner. It contains no borrowed page, value-reader or tree aliases.
	successor     tree.OwnedSuccessorScratch
	successorKey  [page.PageSize]byte
	successorLeaf [page.PageSize]byte
	// Scoped alternate-root tree used transiently during OneShotReadView key
	// scans and always scrubbed via Reset(nil, nil, 0) before returning.
	altTree tree.Tree
}

const dbOneShotReadCacheSlots = 8

var oneShotReadPool = sync.Pool{New: func() any {
	r := &oneShotRead{body: snapshotBody{registryShardHint: snapshotShardHintUnset}}
	r.snapshot.snapshotBody = &r.body
	return r
}}

var snapshotBodyPool = sync.Pool{New: func() any {
	return &snapshotBody{registryShardHint: snapshotShardHintUnset}
}}

func getSnapshotBody() *snapshotBody {
	return snapshotBodyPool.Get().(*snapshotBody)
}

func putSnapshotBody(b *snapshotBody) {
	if b == nil {
		return
	}
	b.registryShardHint = snapshotShardHintUnset
	snapshotBodyPool.Put(b)
}

func newBoundedSnapshot() *Snapshot {
	bs := &boundedSnapshot{
		body: snapshotBody{registryShardHint: snapshotShardHintUnset},
	}
	bs.snap.snapshotBody = &bs.body
	bs.snap.generation.Store(1)
	bs.snap.closed.Store(true)
	bs.snap.noLazyStripes = true
	return &bs.snap
}

func (db *DB) getOneShotRead() *oneShotRead {
	if db != nil {
		for i := range db.oneShotReadCache {
			if db.oneShotReadCache[i].Load() != nil {
				if r := db.oneShotReadCache[i].Swap(nil); r != nil {
					return r
				}
			}
		}
	}
	return oneShotReadPool.Get().(*oneShotRead)
}

func (db *DB) putOneShotRead(r *oneShotRead) {
	if r == nil {
		return
	}
	if db != nil && !db.closing.Load() {
		for i := range db.oneShotReadCache {
			if db.oneShotReadCache[i].Load() == nil && db.oneShotReadCache[i].CompareAndSwap(nil, r) {
				if db.closing.Load() {
					db.drainOneShotReadCache()
				}
				return
			}
		}
	}
	oneShotReadPool.Put(r)
}

func (db *DB) drainOneShotReadCache() {
	if db == nil {
		return
	}
	for i := range db.oneShotReadCache {
		if r := db.oneShotReadCache[i].Swap(nil); r != nil {
			oneShotReadPool.Put(r)
		}
	}
}

func (db *DB) acquireOneShotReadOrErr() (*oneShotRead, error) {
	if db == nil {
		return nil, ErrClosed
	}
	if err := db.publicationPoisonedError(); err != nil {
		return nil, err
	}
	r := db.getOneShotRead()
	db.valueLogPublicationMu.RLock()
	ok := db.captureSnapshotForReadWithValueLogPublicationLockHeld(&r.snapshot, true)
	db.valueLogPublicationMu.RUnlock()
	if !ok {
		db.putOneShotRead(r)
		return nil, ErrClosed
	}
	return r, nil
}

func (r *oneShotRead) close() error {
	// Capture the owning DB before closeRead/putRead scrubs snapshot.db so
	// successfully scrubbed one-shot guards return to the DB's non-lossy cache.
	owner := r.snapshot.db
	// Close shares all registry, value-log, and leaf-generation release logic.
	// The read has returned, so there are no outstanding readers or iterators.
	err := r.snapshot.closeRead(true)
	if err != nil {
		// The exact Snapshot may now be linked to its original cleanup owner.
		// Reusing it would overwrite that owner's surviving physical debt.
		return err
	}
	// This private capture exposes no Snapshot/iterator and its one synchronous
	// owned-value read has returned. Close therefore completed the finalizer,
	// including SnapshotPool.Put's scrub before stablePagerCompletion. Repeat
	// neither that scrub nor failed-cleanup reuse here.
	owner.putOneShotRead(r)
	return err
}

// OneShotReadView is a scoped, non-escaping point-read view valid only during
// the execution of a DB.WithOneShotRead callback. Callers must not retain or
// use a copy of this view after the callback returns.
type OneShotReadView struct {
	r   *oneShotRead
	gen uint64
}

func (v OneShotReadView) active() bool {
	return v.r != nil && v.r.snapshot.generation.Load() == v.gen && !v.r.snapshot.closed.Load()
}

// StateToken returns the immutable scalar state pinned by this one-shot read.
func (v OneShotReadView) StateToken() (StateToken, bool) {
	if !v.active() {
		return StateToken{}, false
	}
	return stateTokenFromState(v.r.snapshot.state)
}

// Pager returns the pager pinned by this one-shot read.
func (v OneShotReadView) Pager() *pager.Pager {
	if !v.active() || v.r.snapshot.idx == nil {
		return nil
	}
	return v.r.snapshot.idx.pager
}

// GetAppendAtRoot appends the value for key in rootID to dst and reports
// whether the key was found. Alternate roots use a stack-local tree bound to
// this one-shot read's pager and value reader so pooled one-shot state never
// caches or retains alternate-root trees.
func (v OneShotReadView) GetAppendAtRoot(rootID uint64, key, dst []byte) ([]byte, bool, error) {
	if !v.active() {
		return dst, false, ErrClosed
	}
	if rootID == 0 {
		return dst, false, nil
	}
	s := &v.r.snapshot
	var out []byte
	var err error
	if s.state != nil && rootID == s.state.RootPageID {
		out, err = s.tree.GetAppend(key, dst)
	} else {
		if s.idx == nil || s.idx.pager == nil {
			return dst, false, ErrClosed
		}
		var tr tree.Tree
		bindings := s.reader.appendReadBindings()
		bindings.TwigMetaCache = s.idx.twigMetaCache
		tr.ResetAppendReadBindings(s.idx.pager, &bindings, rootID)
		out, err = tr.GetAppend(key, dst)
	}
	if errors.Is(err, tree.ErrKeyNotFound) {
		return dst, false, nil
	}
	if err != nil {
		return dst, false, err
	}
	return out, true, nil
}

// SeekFirstLiveKeyAtRoot finds the smallest non-tombstone key in [start, end)
// at rootID and appends it to dst. It uses the private one-shot fixed successor
// scratch without acquiring a tree.Iterator or retaining alternate-root state.
func (v OneShotReadView) SeekFirstLiveKeyAtRoot(rootID uint64, start, end, dst []byte) ([]byte, bool, error) {
	if !v.active() {
		return dst, false, ErrClosed
	}
	if rootID == 0 {
		return dst, false, nil
	}
	if start != nil && end != nil && bytes.Compare(start, end) >= 0 {
		return dst, false, nil
	}
	r := v.r
	s := &r.snapshot
	var tr *tree.Tree
	if s.state != nil && rootID == s.state.RootPageID {
		tr = &s.tree
	} else {
		if s.idx == nil || s.idx.pager == nil {
			return dst, false, ErrClosed
		}
		r.altTree.Reset(s.idx.pager, &s.reader, rootID)
		defer r.altTree.Reset(nil, nil, 0)
		tr = &r.altTree
	}
	r.successor.BeginLeafBatch()
	defer r.successor.EndLeafBatch()
	curStart := start
	var nextBuf [256]byte
	for {
		entry, found, err := tr.SeekGEWithFixedScratch(curStart, end, r.successorKey[:], r.successorLeaf[:], &r.successor, r.readSuccessorLeaf)
		if err != nil {
			if errors.Is(err, tree.ErrKeyNotFound) {
				return dst, false, nil
			}
			return dst, false, err
		}
		if !found {
			return dst, false, nil
		}
		if entry.Flags&node.FlagTombstone == 0 {
			return append(dst, entry.Key...), true, nil
		}
		if len(entry.Key)+1 <= len(nextBuf) {
			n := copy(nextBuf[:], entry.Key)
			nextBuf[n] = 0x00
			curStart = nextBuf[:n+1]
		} else {
			next := make([]byte, len(entry.Key)+1)
			copy(next, entry.Key)
			curStart = next
		}
		if end != nil && bytes.Compare(curStart, end) >= 0 {
			return dst, false, nil
		}
	}
}

// VisitKeysAtRoot visits keys in [start, end) at rootID in ascending order
// without exposing an exported Snapshot or Iterator. Borrowed keys passed to fn
// are valid only for the duration of each callback invocation. Returning
// cont=false stops iteration cleanly.
func (v OneShotReadView) VisitKeysAtRoot(rootID uint64, start, end []byte, includeTombstones bool, fn func(key []byte, isDeleted bool) (bool, error)) error {
	if !v.active() {
		return ErrClosed
	}
	if rootID == 0 || fn == nil {
		return nil
	}
	if start != nil && end != nil && bytes.Compare(start, end) >= 0 {
		return nil
	}
	r := v.r
	s := &r.snapshot
	// Copy bounded start/end into pooled scratch when they fit (and clone only
	// oversized bounds) so caller stack-allocated key buffers never escape into
	// the pooled tree.Iterator.
	var sStart, sEnd []byte
	if len(start)+len(end) <= len(r.successorKey) {
		off := 0
		if start != nil {
			copy(r.successorKey[off:], start)
			sStart = r.successorKey[off : off+len(start) : off+len(start)]
			off += len(start)
		}
		if end != nil {
			copy(r.successorKey[off:], end)
			sEnd = r.successorKey[off : off+len(end) : off+len(end)]
		}
	} else {
		if start != nil {
			sStart = bytes.Clone(start)
		}
		if end != nil {
			sEnd = bytes.Clone(end)
		}
	}
	var tr *tree.Tree
	if s.state != nil && rootID == s.state.RootPageID {
		tr = &s.tree
	} else {
		if s.idx == nil || s.idx.pager == nil {
			return ErrClosed
		}
		r.altTree.Reset(s.idx.pager, &s.reader, rootID)
		defer r.altTree.Reset(nil, nil, 0)
		tr = &r.altTree
	}
	it := tr.IteratorWithOptions(sStart, sEnd, tree.IteratorOptions{
		Mode:              tree.IteratorModeKeysOnly,
		IncludeTombstones: includeTombstones,
	})
	defer func() { _ = it.Close() }()
	if ordinary, ok := it.(*tree.Iterator); ok {
		for ordinary.Valid() {
			cont, err := fn(ordinary.UnsafeKey(), ordinary.IsDeleted())
			if err != nil || !cont {
				return err
			}
			ordinary.Next()
		}
		return ordinary.Error()
	}
	for it.Valid() {
		cont, err := fn(it.UnsafeKey(), it.IsDeleted())
		if err != nil || !cont {
			return err
		}
		it.Next()
	}
	return it.Error()
}

// WithOneShotRead executes fn against a pooled private one-shot read view
// bracketed by the installed foreground-read observer. The view is valid only
// until fn returns and never exposes an exported *Snapshot.
func (db *DB) WithOneShotRead(fn func(OneShotReadView) error) (err error) {
	if db == nil {
		return ErrClosed
	}
	if fn == nil {
		return nil
	}
	r, err := db.acquireOneShotReadOrErr()
	if err != nil {
		return err
	}
	endForegroundRead := db.beginForegroundRead()
	if endForegroundRead != nil {
		defer endForegroundRead()
	}
	gen := r.snapshot.generation.Add(1)
	defer func() {
		r.snapshot.generation.Add(1)
		if closeErr := r.close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	return fn(OneShotReadView{r: r, gen: gen})
}

func NewSnapshotPool() *SnapshotPool {
	return &SnapshotPool{}
}

func (p *SnapshotPool) Get() *Snapshot {
	s := &Snapshot{
		snapshotBody: getSnapshotBody(),
		bodyPooled:   true,
	}
	// Newly allocated and not yet published: plain atomic stores avoid
	// unnecessary mutex lock/unlock and RMW traffic on every snapshot capture.
	s.generation.Store(1)
	s.closed.Store(true)
	return s
}

func (p *SnapshotPool) Put(s *Snapshot) {
	p.putRead(s, false)
	if s != nil && s.bodyPooled && s.snapshotBody != nil {
		body := s.snapshotBody
		s.snapshotBody = nil
		putSnapshotBody(body)
	}
}

func (p *SnapshotPool) putRead(s *Snapshot, oneShot bool) {
	if s == nil {
		return
	}
	if s.snapshotBody == nil {
		if !oneShot && !s.finalized.Load() {
			s.iteratorMu.Lock()
			s.markReadStripesClosed()
			s.closed.Store(true)
			s.iteratorMu.Unlock()
		}
		return
	}
	// Exported handles are never reused: scrub all tree/pager aliases before
	// publishing completion of their original cleanup owner.
	s.tree.Reset(nil, nil, 0)
	s.treePager = nil
	s.treeRoot = 0
	if !oneShot {
		if len(s.rootTrees) > 0 {
			clear(s.rootTrees)
		}
		s.rootTrees = nil
		// Overflow may have moved the active cache away from its first inline
		// entry. Only a populated entry carries an alias that still needs scrubbing.
		if s.rootTreeFirst[0].root != 0 {
			s.rootTreeFirst[0] = snapshotRootTree{}
		}
		// The private one-shot pool never caches an alternate-root reader,
		// historical rebind, or iterator. Its entries keep these fields empty.
		if s.primaryRebindRoot.arena != nil || s.primaryRebindRoot.dataCommit != 0 || s.primaryRebindRoot.certificate != nil || s.primaryRebindErr != nil {
			s.primaryRebindRoot = primaryStateRootV5{}
			s.primaryRebindErr = nil
		}
	}
	s.db = nil
	s.idx = nil
	s.state = nil
	s.vlogManager = nil
	s.vlogPinned = false
	s.systemRootPublishEpoch = 0
	s.stableIndexCaptureTransferred = false
	s.leafGenerationIDs = nil
	s.leafGenerationPinnedIDs = nil
	if cap(s.leafGenerationRefs) > 0 {
		clear(s.leafGenerationRefs[:cap(s.leafGenerationRefs)])
	}
	s.leafGenerationRefs = s.leafGenerationRefs[:0]
	s.leafGenerationPinSet = nil
	s.reader = valueReader{}
	s.registryID = 0
	if oneShot {
		s.markReadStripesClosed()
		s.closed.Store(true)
		s.finalized.Store(false)
		return
	}
	// finalizeCloseReadLocked already verified under iteratorMu that closed==true,
	// len(iterators)==0, readState and any upgraded read stripes have
	// snapshotReadClosedBit set, and finalized==true. Skip redundant mutex
	// acquisition on finalized snapshots while preserving full cleanup for direct
	// Put callers.
	if !s.finalized.Load() {
		s.iteratorMu.Lock()
		if len(s.iterators) > 0 {
			clear(s.iterators)
		}
		s.markReadStripesClosed()
		s.closed.Store(true)
		s.iteratorMu.Unlock()
	}
	// Do not make the exported handle reusable. See SnapshotPool's contract.
}

const (
	// Retain at most one recently retired unpinned index generation (up to
	// 16 MiB) during the 5s grace window. Larger or older unpinned generations
	// are drained of in-flight lock-free snapshot acquisitions and closed
	// promptly so back-to-back online vacuums cannot pile up unlinked
	// index.db.bak mmaps.
	defaultIndexGhostMaxAge   = 5 * time.Second
	defaultIndexGhostMaxCount = 1
	defaultIndexGhostMaxBytes = uint64(16 << 20)
)

type ghostIndex struct {
	gen            *indexGen
	retiredAt      time.Time
	mappedBytes    uint64
	seq            uint64
	growthQuiesced bool
}

type indexGhostManager struct {
	retirementMu   sync.Mutex
	stopped        bool
	db             *DB
	metadata       *retainedalloc.Owner
	metadataCharge uint64
	ghostCharge    uint64
	mu             sync.Mutex
	disposing      bool
	ghosts         []ghostIndex
	deferredHead   *indexGen
	deferredTail   *indexGen
	deferredLen    int
	nextSeq        uint64
	loopRunning    bool
	scavengeCh     chan struct{}
	stopCh         chan struct{}
	wg             sync.WaitGroup
	stopOnce       sync.Once
}

func saturatingAddUint64(a, b uint64) uint64 {
	if a > math.MaxUint64-b {
		return math.MaxUint64
	}
	return a + b
}

func ghostIndexMappedBytes(gen *indexGen) uint64 {
	if gen == nil {
		return 0
	}
	var total uint64
	if gen.pager != nil {
		total = saturatingAddUint64(total, gen.pager.MappingCapacityBytes())
	}
	if gen.primary != nil {
		if primaryPager := gen.primary.Pager(); primaryPager != nil && primaryPager != gen.pager {
			total = saturatingAddUint64(total, primaryPager.MappingCapacityBytes())
		}
	}
	return total
}

func ghostUnpinned(gen *indexGen) bool {
	if gen == nil {
		return true
	}
	if gen.refs.Load() != 0 {
		return false
	}
	return gen.registry == nil || gen.registry.MinPinnedSeq() == math.MaxUint64
}

func newIndexGhostManager(metadata *retainedalloc.Owner) (*indexGhostManager, error) {
	charge := retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(indexGhostManager{})))
	if err := metadata.AddPending(charge); err != nil {
		return nil, err
	}
	return &indexGhostManager{metadata: metadata, metadataCharge: charge}, nil
}

func (m *indexGhostManager) closeOriginalGeneration(gen *indexGen) (*retainedalloc.Owner, uint64) {
	if gen == nil {
		return nil, 0
	}
	metadata, charge, err := gen.closeWithCompletionV6()
	if err != nil {
		m.db.retainOriginalCleanupError(gen.originalCloseFailure(err))
		m.db.quiesceFailedRetiredGeneration(gen)
	}
	gen = nil
	return metadata, charge
}

func (m *indexGhostManager) start(db *DB) {
	m.mu.Lock()
	m.db = db
	m.scavengeCh = make(chan struct{}, 1)
	m.stopCh = make(chan struct{})
	if !m.stopped && (len(m.ghosts) > 0 || m.deferredLen > 0) {
		m.ensureLoopLocked()
	}
	m.mu.Unlock()
}

func (m *indexGhostManager) ensureLoopLocked() {
	if m.stopped || m.stopCh == nil || m.loopRunning {
		return
	}
	m.loopRunning = true
	m.wg.Add(1)
	go m.loop(m.stopCh, m.scavengeCh)
}

func (m *indexGhostManager) signalScavenge() {
	m.mu.Lock()
	if !m.stopped && m.scavengeCh != nil && (len(m.ghosts) > 0 || m.deferredLen > 0 || m.loopRunning) {
		m.signalScavengeLocked()
	}
	m.mu.Unlock()
}

func (m *indexGhostManager) loop(stopCh <-chan struct{}, scavengeCh chan struct{}) {
	defer m.wg.Done()

	var timer *time.Timer
	var timerC <-chan time.Time
	stopTimer := func() {
		if timer == nil {
			return
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timerC = nil
	}
	armTimer := func(d time.Duration) {
		if d <= 0 {
			d = time.Second
		}
		if timer == nil {
			timer = time.NewTimer(d)
		} else {
			stopTimer()
			timer.Reset(d)
		}
		timerC = timer.C
	}
	defer stopTimer()

	for {
		select {
		case <-stopCh:
			m.mu.Lock()
			m.loopRunning = false
			m.mu.Unlock()
			return
		default:
		}
		select {
		case <-scavengeCh:
		default:
		}

		m.scavenge(defaultIndexGhostMaxAge)

		m.mu.Lock()
		if m.stopped {
			m.loopRunning = false
			m.mu.Unlock()
			return
		}
		if len(m.ghosts) == 0 && m.deferredLen == 0 && !m.disposing {
			stopTimer()
			hasSignal := false
			select {
			case <-scavengeCh:
				hasSignal = true
			default:
			}
			if !hasSignal && len(m.ghosts) == 0 && m.deferredLen == 0 && !m.disposing {
				m.loopRunning = false
				m.mu.Unlock()
				return
			}
			m.mu.Unlock()
			continue
		}
		m.mu.Unlock()

		armTimer(time.Second)
		select {
		case <-stopCh:
			m.mu.Lock()
			m.loopRunning = false
			m.mu.Unlock()
			return
		case <-scavengeCh:
			stopTimer()
		case <-timerC:
			timerC = nil
		}
	}
}

func (m *indexGhostManager) add(gen *indexGen) (*retainedalloc.Owner, uint64, error) {
	return m.addWithDrain(gen, true)
}

func quiesceRetiredGenerationGrowth(db *DB, gen *indexGen) {
	if gen == nil {
		return
	}
	var dataPager, primaryPager *pager.Pager
	if db != nil {
		// Mirror quiesceFailedRetiredGeneration: read db.idx and inspect
		// current.pager/current.primary under db.idxMu so a concurrent vacuum
		// cannot retire and detach current before we finish reading its fields.
		db.idxMu.Lock()
		current := db.idx.Load()
		if gen.pager != nil && (current == nil || current.pager != gen.pager) {
			dataPager = gen.pager
		}
		if gen.primary != nil {
			if p := gen.primary.Pager(); p != nil && p != gen.pager && (current == nil || current.primary == nil || current.primary.Pager() != p) {
				primaryPager = p
			}
		}
		db.idxMu.Unlock()
	} else {
		dataPager = gen.pager
		if gen.primary != nil {
			if p := gen.primary.Pager(); p != nil && p != gen.pager {
				primaryPager = p
			}
		}
	}
	if dataPager != nil {
		dataPager.QuiesceBackgroundGrowth()
	}
	if primaryPager != nil {
		primaryPager.QuiesceBackgroundGrowth()
	}
}

func (m *indexGhostManager) appendGhostLocked(gen *indexGen, mappedBytes uint64, growthQuiesced bool) error {
	m.nextSeq++
	if err := m.appendGhostWithSeqLocked(gen, mappedBytes, growthQuiesced, time.Now(), m.nextSeq); err != nil {
		m.nextSeq--
		return err
	}
	return nil
}

func (m *indexGhostManager) appendGhostWithSeqLocked(gen *indexGen, mappedBytes uint64, growthQuiesced bool, retiredAt time.Time, seq uint64) error {
	if len(m.ghosts) == cap(m.ghosts) {
		capacity := cap(m.ghosts) * 2
		if capacity < 4 {
			capacity = 4
		}
		if capacity < cap(m.ghosts) || uint64(capacity) > ^uint64(0)/uint64(unsafe.Sizeof(ghostIndex{})) {
			return retainedalloc.ErrCapacity
		}
		charge := retainedalloc.AllocationCharge(uint64(capacity) * uint64(unsafe.Sizeof(ghostIndex{})))
		if err := m.metadata.AddPending(charge); err != nil {
			return err
		}
		old, oldCharge := m.ghosts, m.ghostCharge
		next := make([]ghostIndex, len(old), capacity)
		copy(next, old)
		m.ghosts, m.ghostCharge = next, charge
		clear(old[:cap(old)])
		old = nil
		m.metadata.RemovePending(oldCharge)
	}
	m.ghosts = append(m.ghosts, ghostIndex{
		gen:            gen,
		retiredAt:      retiredAt,
		mappedBytes:    mappedBytes,
		seq:            seq,
		growthQuiesced: growthQuiesced,
	})
	return nil
}

func (m *indexGhostManager) appendDeferredLocked(gen *indexGen) {
	m.nextSeq++
	gen.ghostRetiredAt = time.Now()
	gen.ghostSeq = m.nextSeq
	gen.ghostNext = nil
	if m.deferredTail == nil {
		m.deferredHead = gen
		m.deferredTail = gen
	} else {
		m.deferredTail.ghostNext = gen
		m.deferredTail = gen
	}
	m.deferredLen++
}

func (m *indexGhostManager) flushDeferredLocked() {
	for m.deferredHead != nil {
		gen := m.deferredHead
		// Preserve the sequence number and retirement timestamp assigned when
		// the generation first entered the deferred list so explicit drain
		// cutoffs still cover concurrently promoted entries.
		if err := m.appendGhostWithSeqLocked(gen, 0, false, gen.ghostRetiredAt, gen.ghostSeq); err != nil {
			return
		}
		next := gen.ghostNext
		gen.ghostNext = nil
		gen.ghostRetiredAt = time.Time{}
		gen.ghostSeq = 0
		m.deferredHead = next
		if next == nil {
			m.deferredTail = nil
		}
		m.deferredLen--
	}
}

func (m *indexGhostManager) signalScavengeLocked() {
	if m.stopped || m.scavengeCh == nil {
		return
	}
	m.ensureLoopLocked()
	select {
	case m.scavengeCh <- struct{}{}:
	default:
	}
}

func (m *indexGhostManager) addAsync(gen *indexGen) (*retainedalloc.Owner, uint64, error) {
	// Never acquire retirementMu or touch pager/acquisition locks on addAsync:
	// Snapshot.Close may run inside WithStableResourceFile (holding pager
	// RLock) or an AcquireSnapshotWithAllocationAdmission callback while a
	// background scavenger holds retirementMu waiting on that same lock.
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		return gen.closeWithCompletionV6()
	}
	if m.disposing {
		m.appendDeferredLocked(gen)
	} else if err := m.appendGhostLocked(gen, 0, false); err != nil {
		// Preserve retirement ownership without allocating when retainedalloc
		// refuses growth of m.ghosts.
		m.appendDeferredLocked(gen)
	}
	m.signalScavengeLocked()
	m.mu.Unlock()
	return nil, 0, nil
}

func (m *indexGhostManager) disposalBackpressureActive() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return !m.stopped && m.disposing && m.deferredLen >= defaultIndexGhostMaxCount
}

func (m *indexGhostManager) addWithDrain(gen *indexGen, allowWait bool) (*retainedalloc.Owner, uint64, error) {
	if !allowWait {
		return m.addAsync(gen)
	}
	m.mu.Lock()
	stopped := m.stopped
	ownerDB := m.db
	m.mu.Unlock()
	var mappedBytes uint64
	if !stopped {
		// Quiesce background pre-growth and read mappedBytes BEFORE acquiring
		// retirementMu or m.mu so a queued pager writer cannot block addAsync
		// from a WithStableResourceFile callback.
		quiesceRetiredGenerationGrowth(ownerDB, gen)
		mappedBytes = ghostIndexMappedBytes(gen)
	}
	m.retirementMu.Lock()
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		m.retirementMu.Unlock()
		return gen.closeWithCompletionV6()
	}
	m.flushDeferredLocked()
	if err := m.appendGhostLocked(gen, mappedBytes, !stopped); err != nil {
		// Preserve retirement ownership via the allocation-free intrusive
		// deferred queue instead of dropping an already-untracked generation.
		m.appendDeferredLocked(gen)
		m.signalScavengeLocked()
		m.mu.Unlock()
		m.retirementMu.Unlock()
		return nil, 0, nil
	}
	needsScavenge := m.needsScavengeLocked(time.Now(), defaultIndexGhostMaxAge, defaultIndexGhostMaxCount, defaultIndexGhostMaxBytes)
	if !needsScavenge && (len(m.ghosts) > 0 || m.deferredLen > 0) {
		m.signalScavengeLocked()
	}
	m.mu.Unlock()
	// Release retirementMu before any acquisition drain so synchronous drains
	// never block callbacks holding active acquisition phases.
	m.retirementMu.Unlock()
	if needsScavenge {
		m.scavengeWithCaps(defaultIndexGhostMaxAge, defaultIndexGhostMaxCount, defaultIndexGhostMaxBytes)
	}
	return nil, 0, nil
}

func (m *indexGhostManager) needsScavengeLocked(now time.Time, maxAge time.Duration, maxCount int, maxBytes uint64) bool {
	unpinnedCount := 0
	var unpinnedBytes uint64
	for i := range m.ghosts {
		ghost := m.ghosts[i]
		if !ghostUnpinned(ghost.gen) {
			continue
		}
		if !ghost.growthQuiesced || maxAge <= 0 || now.Sub(ghost.retiredAt) > maxAge {
			return true
		}
		unpinnedCount++
		unpinnedBytes = saturatingAddUint64(unpinnedBytes, ghost.mappedBytes)
		if (maxCount >= 0 && unpinnedCount > maxCount) || (maxBytes > 0 && unpinnedBytes > maxBytes) {
			return true
		}
	}
	return false
}

func (m *indexGhostManager) scavenge(maxAge time.Duration) {
	if maxAge <= 0 {
		m.scavengeWithCaps(0, 0, 0)
		return
	}
	m.scavengeWithCaps(maxAge, defaultIndexGhostMaxCount, defaultIndexGhostMaxBytes)
}

func ghostIsNewer(a, b ghostIndex) bool {
	if !a.retiredAt.Equal(b.retiredAt) {
		return a.retiredAt.After(b.retiredAt)
	}
	return a.seq > b.seq
}

func (m *indexGhostManager) hasUnpinnedDeferredLocked() bool {
	for entry := m.deferredHead; entry != nil; entry = entry.ghostNext {
		if ghostUnpinned(entry) {
			return true
		}
	}
	return false
}

func (m *indexGhostManager) closeOverflowDeferredBatch(ownerDB *DB, drainCutoffSeq uint64) {
	// Called when m.deferredHead still holds unpinned entries after
	// drainSnapshotAcquiresForRetirement. Try promoting into m.ghosts first
	// (in case metadata headroom returned); if growth is still refused, steal
	// the intrusive list under retirementMu and dispose eligible unpinned
	// entries directly without allocating.
	m.retirementMu.Lock()
	m.mu.Lock()
	if m.stopped || m.deferredHead == nil {
		m.mu.Unlock()
		m.retirementMu.Unlock()
		return
	}
	m.flushDeferredLocked()
	if !m.hasUnpinnedDeferredLocked() {
		m.mu.Unlock()
		m.retirementMu.Unlock()
		return
	}
	head := m.deferredHead
	m.deferredHead = nil
	m.deferredTail = nil
	m.deferredLen = 0
	m.disposing = true
	m.mu.Unlock()

	var keptHead, keptTail *indexGen
	keptLen := 0
	for entry := head; entry != nil; {
		next := entry.ghostNext
		entry.ghostNext = nil
		if entry.ghostSeq > drainCutoffSeq || !ghostUnpinned(entry) {
			if keptTail == nil {
				keptHead = entry
				keptTail = entry
			} else {
				keptTail.ghostNext = entry
				keptTail = entry
			}
			keptLen++
			entry = next
			continue
		}
		quiesceRetiredGenerationGrowth(ownerDB, entry)
		metadata, charge := m.closeOriginalGeneration(entry)
		if charge != 0 {
			metadata.RemovePending(charge)
		}
		entry = next
	}
	m.mu.Lock()
	if keptHead != nil {
		// Prepend kept entries ahead of any newly deferred generations with
		// zero allocation and zero metadata error paths.
		keptTail.ghostNext = m.deferredHead
		m.deferredHead = keptHead
		if m.deferredTail == nil {
			m.deferredTail = keptTail
		}
		m.deferredLen += keptLen
	}
	m.disposing = false
	m.flushDeferredLocked()
	if len(m.ghosts) > 0 || m.deferredLen > 0 {
		m.ensureLoopLocked()
	}
	if m.hasUnpinnedDeferredLocked() || m.needsScavengeLocked(time.Now(), 0, 0, 0) {
		m.signalScavengeLocked()
	}
	m.mu.Unlock()
	m.retirementMu.Unlock()
}

func (m *indexGhostManager) scavengeWithCaps(maxAge time.Duration, maxCount int, maxBytes uint64) {
	explicitDrain := maxAge <= 0
	var (
		now               time.Time
		ownerDB           *DB
		drainCutoffSeq    uint64
		hadDeferredRemain bool
	)
	if explicitDrain {
		// Wait for any in-flight disposal batch and flush deferred entries
		// BEFORE capturing drainCutoffSeq so DrainRetiredIndexGenerations
		// observes both in-flight errors and previously deferred generations.
		// Release retirementMu before draining snapshot acquisitions.
		m.retirementMu.Lock()
		m.mu.Lock()
		if m.stopped {
			m.mu.Unlock()
			m.retirementMu.Unlock()
			return
		}
		m.flushDeferredLocked()
		hadDeferredRemain = m.hasUnpinnedDeferredLocked()
		now = time.Now()
		if !hadDeferredRemain && (len(m.ghosts) == 0 || !m.needsScavengeLocked(now, maxAge, maxCount, maxBytes)) {
			if len(m.ghosts) > 0 || m.deferredLen > 0 {
				m.ensureLoopLocked()
			}
			m.mu.Unlock()
			m.retirementMu.Unlock()
			return
		}
		ownerDB = m.db
		drainCutoffSeq = m.nextSeq
		m.mu.Unlock()
		m.retirementMu.Unlock()
	} else {
		m.mu.Lock()
		if m.stopped || (len(m.ghosts) == 0 && m.deferredLen == 0) {
			m.mu.Unlock()
			return
		}
		hadDeferredRemain = m.hasUnpinnedDeferredLocked()
		now = time.Now()
		if !hadDeferredRemain && (len(m.ghosts) == 0 || !m.needsScavengeLocked(now, maxAge, maxCount, maxBytes)) {
			if len(m.ghosts) > 0 || m.deferredLen > 0 {
				m.ensureLoopLocked()
			}
			m.mu.Unlock()
			return
		}
		ownerDB = m.db
		drainCutoffSeq = m.nextSeq
		m.mu.Unlock()
	}

	// Drain in-flight lock-free snapshot acquisitions WITHOUT holding
	// retirementMu or mu, and BEFORE partitioning. An admission callback
	// running inside an active acquisition phase can therefore enqueue via
	// addAsync without deadlocking on retirementMu, and any reader registering
	// during the drain keeps its generation pinned in m.ghosts.
	if ownerDB != nil {
		ownerDB.drainSnapshotAcquiresForRetirement()
	}

	if hadDeferredRemain {
		m.closeOverflowDeferredBatch(ownerDB, drainCutoffSeq)
	}

	// The original queue backing doubles as the retirement batch. Serialize
	// growth under retirementMu until its tail is consumed, so no copied list
	// or premature refund appears. Only generations with seq <= drainCutoffSeq
	// are covered by the drain above.
	m.retirementMu.Lock()
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		m.retirementMu.Unlock()
		return
	}
	m.flushDeferredLocked()
	if len(m.ghosts) == 0 {
		m.mu.Unlock()
		m.retirementMu.Unlock()
		return
	}
	// Mark disposing while holding retirementMu so addAsync routes new entries
	// into m.deferred using only m.mu, never blocking on pager close/quiesce.
	m.disposing = true
	// Quiesce any entries enqueued via addAsync before reading their final
	// mappedBytes. Holding retirementMu with disposing=true prevents mutation.
	var hasUnquiesced bool
	for i := range m.ghosts {
		if m.ghosts[i].seq <= drainCutoffSeq && !m.ghosts[i].growthQuiesced && ghostUnpinned(m.ghosts[i].gen) {
			hasUnquiesced = true
			break
		}
	}
	if hasUnquiesced {
		m.mu.Unlock()
		for i := 0; ; i++ {
			m.mu.Lock()
			if i >= len(m.ghosts) {
				m.mu.Unlock()
				break
			}
			ghost := m.ghosts[i]
			if ghost.seq > drainCutoffSeq || ghost.growthQuiesced || !ghostUnpinned(ghost.gen) {
				m.mu.Unlock()
				continue
			}
			m.mu.Unlock()
			quiesceRetiredGenerationGrowth(ownerDB, ghost.gen)
			mapped := ghostIndexMappedBytes(ghost.gen)
			m.mu.Lock()
			m.ghosts[i].mappedBytes = mapped
			m.ghosts[i].growthQuiesced = true
			m.mu.Unlock()
		}
		m.mu.Lock()
	}
	original := m.ghosts
	// Single linear pass partitions original into:
	//   [0:ineligibleEnd]           pinned or seq > drainCutoffSeq (kept)
	//   [ineligibleEnd:eligibleEnd] unpinned, seq <= drainCutoffSeq, non-expired
	//   [eligibleEnd:len(original)] evicted (expired or over-cap)
	ineligibleEnd, eligibleEnd := 0, len(original)
	for i := 0; i < eligibleEnd; {
		ghost := original[i]
		if ghost.seq > drainCutoffSeq || !ghostUnpinned(ghost.gen) {
			original[ineligibleEnd], original[i] = original[i], original[ineligibleEnd]
			ineligibleEnd++
			i++
			continue
		}
		if maxAge <= 0 || now.Sub(ghost.retiredAt) > maxAge {
			eligibleEnd--
			original[i], original[eligibleEnd] = original[eligibleEnd], original[i]
			continue
		}
		i++
	}
	boundary := eligibleEnd
	candidates := original[ineligibleEnd:eligibleEnd]
	if len(candidates) > 0 && (maxCount >= 0 || maxBytes > 0) {
		if maxCount == 0 {
			boundary = ineligibleEnd
		} else if maxCount == 1 {
			// O(N) fast path for the default cap of 1: keep only the single
			// newest eligible entry if it fits maxBytes; evict everything else.
			newestIdx := 0
			for i := 1; i < len(candidates); i++ {
				if ghostIsNewer(candidates[i], candidates[newestIdx]) {
					newestIdx = i
				}
			}
			if maxBytes == 0 || candidates[newestIdx].mappedBytes <= maxBytes {
				candidates[0], candidates[newestIdx] = candidates[newestIdx], candidates[0]
				boundary = ineligibleEnd + 1
			} else {
				boundary = ineligibleEnd
			}
		} else {
			// O(N log N) in-place newest-first ordering over immutable metadata
			// (no atomic reads during sort, zero extra heap allocation).
			slices.SortFunc(candidates, func(a, b ghostIndex) int {
				if !a.retiredAt.Equal(b.retiredAt) {
					if a.retiredAt.After(b.retiredAt) {
						return -1
					}
					return 1
				}
				return cmp.Compare(b.seq, a.seq)
			})
			keptCount := 0
			var keptBytes uint64
			for _, ghost := range candidates {
				if maxCount >= 0 && keptCount >= maxCount {
					break
				}
				if maxBytes > 0 && (ghost.mappedBytes > maxBytes || keptBytes > maxBytes-ghost.mappedBytes) {
					break
				}
				keptCount++
				keptBytes += ghost.mappedBytes
			}
			boundary = ineligibleEnd + keptCount
		}
	}
	m.ghosts = original[:boundary]
	m.mu.Unlock()
	for i := boundary; i < len(original); i++ {
		metadata, charge := m.closeOriginalGeneration(original[i].gen)
		original[i] = ghostIndex{}
		if charge != 0 {
			metadata.RemovePending(charge)
		}
	}
	m.mu.Lock()
	m.disposing = false
	m.flushDeferredLocked()
	if len(m.ghosts) > 0 || m.deferredLen > 0 {
		m.ensureLoopLocked()
	}
	stillNeedsScavenge := m.hasUnpinnedDeferredLocked() || m.needsScavengeLocked(now, maxAge, maxCount, maxBytes)
	if stillNeedsScavenge {
		m.signalScavengeLocked()
	}
	m.mu.Unlock()
	m.retirementMu.Unlock()
}

func (m *indexGhostManager) stopWithCompletionV6() (*retainedalloc.Owner, uint64) {
	m.mu.Lock()
	m.stopped = true
	stopCh := m.stopCh
	if stopCh != nil {
		m.stopOnce.Do(func() { close(stopCh) })
	}
	m.mu.Unlock()
	m.wg.Wait()
	return m.closeAllWithCompletionV6()
}

func (m *indexGhostManager) closeAllWithCompletionV6() (*retainedalloc.Owner, uint64) {
	m.retirementMu.Lock()
	m.mu.Lock()
	m.stopped = true
	m.disposing = false
	m.loopRunning = false
	original := m.ghosts
	m.ghosts = nil
	deferredHead := m.deferredHead
	m.deferredHead = nil
	m.deferredTail = nil
	m.deferredLen = 0
	m.mu.Unlock()
	for i := range original {
		metadata, charge := m.closeOriginalGeneration(original[i].gen)
		original[i] = ghostIndex{}
		if charge != 0 {
			metadata.RemovePending(charge)
		}
	}
	for entry := deferredHead; entry != nil; {
		next := entry.ghostNext
		entry.ghostNext = nil
		metadata, charge := m.closeOriginalGeneration(entry)
		if charge != 0 {
			metadata.RemovePending(charge)
		}
		entry = next
	}
	if original != nil {
		clear(original[:cap(original)])
		original = nil
	}
	m.mu.Lock()
	owner, charge := m.metadata, m.ghostCharge+m.metadataCharge
	m.metadata, m.ghostCharge, m.metadataCharge = nil, 0, 0
	m.scavengeCh, m.stopCh = nil, nil
	m.db = nil
	m.mu.Unlock()
	m.retirementMu.Unlock()
	return owner, charge
}
