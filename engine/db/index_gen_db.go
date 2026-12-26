package db

import (
	"errors"
	"math"
	"treedb.dev/internal/retainedalloc"
)

// DrainRetiredIndexGenerations reuses the original ghost queue before a bounded
// maintenance constructor needs its capacity. The admitted caller supplies its
// teardown lease and holds no writer, root-reuse or publication-build lock.
// Live reader floors still exclude retirement; no age delay is needed for an
// already unreachable generation when making explicit maintenance progress.
func (db *DB) DrainRetiredIndexGenerations(lease *StableResourceCaptureLease) error {
	if err := lease.ValidateDBV1(db); err != nil {
		return err
	}
	if err := db.publicationPoisonedError(); err != nil {
		return err
	}
	db.sweepUnpinnedRetiredIndexes()
	if db.ghostManager != nil {
		db.ghostManager.scavenge(0)
	}
	// The original scavenge route retains actual disposal failures in bgErr.
	// Observe that exact graph before allowing another publication.
	if err := db.backgroundError(); err != nil {
		db.publicationPoisoned.Store(true)
		return errors.Join(err, ErrRecoveryRequired)
	}
	return nil
}

func (db *DB) nextIndexID() uint64 {
	db.idxMu.Lock()
	defer db.idxMu.Unlock()
	if db.idxNext == 0 {
		db.idxNext = 1
	}
	id := db.idxNext
	db.idxNext++
	return id
}

func (db *DB) trackIndex(gen *indexGen) {
	if gen == nil {
		return
	}
	db.idxMu.Lock()
	defer db.idxMu.Unlock()
	if db.idxAll == nil {
		db.idxAll = make(map[uint64]*indexGen, 2)
	}
	db.idxAll[gen.id] = gen
	if gen.id >= db.idxNext {
		db.idxNext = gen.id + 1
	}
}

func (db *DB) releaseIndex(gen *indexGen) {
	db.releaseIndexWithDrain(gen, true)
}

func (db *DB) releaseIndexWithDrain(gen *indexGen, allowWait bool) {
	if gen == nil {
		return
	}
	if gen.release() != 0 {
		return
	}
	if hook := testAfterReleaseIndexRefZeroHook; hook != nil {
		hook(gen)
	}

	db.idxMu.Lock()
	current := db.idx.Load()
	if current == gen {
		// DB should hold a ref for the current generation. Re-acquire and keep.
		gen.acquire()
		db.idxMu.Unlock()
		return
	}
	if db.idxAll == nil {
		db.idxMu.Unlock()
		return
	}
	if tracked, ok := db.idxAll[gen.id]; !ok || tracked != gen {
		// Another retirement path (maybeReleaseRetiredIndex or closeAllIndexes)
		// already claimed this generation; do not inspect or re-enqueue it.
		db.idxMu.Unlock()
		return
	}
	// Keep retired generations tracked while snapshot readers remain pinned
	// so Snapshot.Close can release them once the registry drains.
	if gen.registry == nil || gen.registry.MinPinnedSeq() == math.MaxUint64 {
		delete(db.idxAll, gen.id)
	} else {
		db.idxMu.Unlock()
		return
	}
	db.idxMu.Unlock()

	// Ghost instead of immediate close
	var metadata *retainedalloc.Owner
	var charge uint64
	var err error
	if db.ghostManager != nil {
		if allowWait {
			metadata, charge, err = db.ghostManager.add(gen)
		} else {
			metadata, charge, err = db.ghostManager.addAsync(gen)
		}
	} else {
		metadata, charge, err = gen.closeWithCompletionV6()
	}
	if err != nil {
		db.retainOriginalCleanupError(gen.originalCloseFailure(err))
		db.quiesceFailedRetiredGeneration(gen)
	}
	gen = nil
	if charge != 0 {
		metadata.RemovePending(charge)
	}
}

// maybeReleaseRetiredIndex releases a retired index generation once all reader
// pins have drained and no explicit refs remain.
func (db *DB) unregisterIndexPin(idx *indexGen, regID int64) {
	if idx == nil || regID == 0 {
		return
	}
	if idx.registry != nil {
		idx.registry.Unregister(regID)
	}
	if db != nil && db.idx.Load() != idx {
		db.maybeReleaseRetiredIndex(idx)
	}
}

func (db *DB) sweepUnpinnedRetiredIndexes() {
	if db == nil {
		return
	}
	db.idxMu.Lock()
	current := db.idx.Load()
	var retired []*indexGen
	for _, gen := range db.idxAll {
		if gen == nil || gen == current || gen.refs.Load() != 0 {
			continue
		}
		if gen.registry == nil || gen.registry.MinPinnedSeq() == math.MaxUint64 {
			retired = append(retired, gen)
		}
	}
	db.idxMu.Unlock()
	for _, gen := range retired {
		db.maybeReleaseRetiredIndex(gen)
	}
}

func (db *DB) maybeReleaseRetiredIndex(gen *indexGen) {
	if gen == nil {
		return
	}
	db.idxMu.Lock()
	current := db.idx.Load()
	if current == gen {
		db.idxMu.Unlock()
		return
	}
	if gen.refs.Load() != 0 {
		db.idxMu.Unlock()
		return
	}
	if gen.registry != nil && gen.registry.MinPinnedSeq() != math.MaxUint64 {
		db.idxMu.Unlock()
		return
	}
	if db.idxAll == nil {
		db.idxMu.Unlock()
		return
	}
	if tracked, ok := db.idxAll[gen.id]; !ok || tracked != gen {
		db.idxMu.Unlock()
		return
	}
	delete(db.idxAll, gen.id)
	db.idxMu.Unlock()

	var metadata *retainedalloc.Owner
	var charge uint64
	var err error
	if db.ghostManager != nil {
		// Snapshot.Close can run inside AcquireSnapshotWithAllocationAdmission's
		// callback while the caller's acquisition phase is active. Enqueue without
		// synchronously waiting for snapshot acquisitions to drain.
		metadata, charge, err = db.ghostManager.addAsync(gen)
	} else {
		metadata, charge, err = gen.closeWithCompletionV6()
	}
	if err != nil {
		db.retainOriginalCleanupError(gen.originalCloseFailure(err))
		db.quiesceFailedRetiredGeneration(gen)
	}
	gen = nil
	if charge != 0 {
		metadata.RemovePending(charge)
	}
}

// Quiescence is separate from physical disposal. A retired failed generation
// cannot regain write admission; a PRIMARY still shared by the actual current
// generation remains eligible and is quiesced only at terminal DB withdrawal.
func (db *DB) quiesceFailedRetiredGeneration(gen *indexGen) {
	if gen == nil || gen.primary == nil {
		return
	}
	db.idxMu.Lock()
	current := db.idx.Load()
	eligible := current == gen || (current != nil && current.primary == gen.primary)
	physicalPager := gen.primary.Pager()
	db.idxMu.Unlock()
	if !eligible {
		physicalPager.QuiesceBackgroundGrowth()
	}
}

func (db *DB) closeAllIndexes() error {
	db.idxMu.Lock()
	var gens []*indexGen
	for _, g := range db.idxAll {
		gens = append(gens, g)
	}
	db.idxAll = nil
	db.idx.Store(nil)
	db.idxMu.Unlock()

	var errs []error
	for i, g := range gens {
		// Current publication is already nil and writers have drained. Stop
		// growth without consuming any physical owner or failed debt.
		db.quiesceFailedRetiredGeneration(g)
		metadata, charge, err := g.closeWithCompletionV6()
		if err != nil {
			db.retainOriginalCleanupError(g.originalCloseFailure(err))
			errs = append(errs, err)
		}
		gens[i], g = nil, nil
		if charge != 0 {
			metadata.RemovePending(charge)
		}
	}
	return errors.Join(errs...)
}

var testAfterReleaseIndexRefZeroHook func(*indexGen)

// Prune borrows original wrapper aliases before terminal discovery withdrawal.
// Physical refs retain their existing retirement meaning.
func (db *DB) acquireIndexWithWrapperBorrow() *indexGen {
	db.idxMu.Lock()
	defer db.idxMu.Unlock()
	idx := db.idx.Load()
	if idx != nil {
		idx.retainWrapperBorrow()
		idx.acquire()
	}
	return idx
}
