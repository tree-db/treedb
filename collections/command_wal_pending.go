package collections

import (
	"context"
	"errors"
	"fmt"
	"sync"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commandwalbarrier"
)

type collectionCommandWALCoordinator struct {
	mu               sync.Mutex
	cond             *sync.Cond
	stageCh          chan struct{}
	owner            *collectionWriteDomain
	typedUpsertGroup *typedUpsertGroup
}

var collectionCommandWALCoordinators sync.Map

func collectionCommandWALCoordinatorForDB(db *backenddb.DB) *collectionCommandWALCoordinator {
	if db == nil {
		return nil
	}
	coord := newCollectionCommandWALCoordinator()
	var actual any
	var loaded bool
	if _, ok := db.RegisterCloseHookIfOpenAfter(func() bool {
		actual, loaded = collectionCommandWALCoordinators.LoadOrStore(db, coord)
		return !loaded
	}, func() error {
		collectionCommandWALCoordinators.Delete(db)
		return nil
	}); !ok {
		return nil
	}
	if loaded {
		return actual.(*collectionCommandWALCoordinator)
	}
	return coord
}

func newCollectionCommandWALCoordinator() *collectionCommandWALCoordinator {
	coord := &collectionCommandWALCoordinator{}
	coord.cond = sync.NewCond(&coord.mu)
	return coord
}

func (coord *collectionCommandWALCoordinator) condLocked() *sync.Cond {
	if coord == nil {
		return nil
	}
	if coord.cond == nil {
		coord.cond = sync.NewCond(&coord.mu)
	}
	return coord.cond
}

func (coord *collectionCommandWALCoordinator) broadcastStageLocked() {
	if coord == nil {
		return
	}
	if coord.stageCh != nil {
		close(coord.stageCh)
		coord.stageCh = nil
	}
	if coord.cond != nil {
		coord.cond.Broadcast()
	}
}

func (domain *collectionWriteDomain) commandWALCoordinatorForDomain(db *backenddb.DB) *collectionCommandWALCoordinator {
	if domain == nil {
		return nil
	}
	if coord := domain.commandWALCoordinator.Load(); coord != nil {
		return coord
	}
	coord := collectionCommandWALCoordinatorForDB(db)
	if coord == nil {
		return nil
	}
	if domain.commandWALCoordinator.CompareAndSwap(nil, coord) {
		return coord
	}
	return domain.commandWALCoordinator.Load()
}

func collectionCommandWALDomainPendingLocked(domain *collectionWriteDomain) bool {
	if domain == nil {
		return false
	}
	return domain.pendingCommandWALFirst != 0 && domain.pendingCommandWALLast != 0
}

func collectionCommandWALDomainStageReserved(domain *collectionWriteDomain) bool {
	return domain != nil && domain.commandWALStageReservations.Load() > 0
}

func (domain *collectionWriteDomain) reserveCommandWALCoordinatorOwnerLocked() {
	if domain == nil {
		return
	}
	coord := domain.commandWALCoordinator.Load()
	if coord == nil {
		return
	}
	coord.mu.Lock()
	if prev := coord.owner; prev != nil && prev != domain {
		prev.commandWALCoordinatorOwned.Store(false)
	}
	coord.owner = domain
	domain.commandWALCoordinatorOwned.Store(true)
	coord.broadcastStageLocked()
	coord.mu.Unlock()
}

func (domain *collectionWriteDomain) clearCommandWALCoordinatorOwnerIfNoPendingLocked() {
	if domain == nil || collectionCommandWALDomainPendingLocked(domain) {
		return
	}
	coord := domain.commandWALCoordinator.Load()
	if coord == nil {
		return
	}
	coord.mu.Lock()
	if collectionCommandWALDomainStageReserved(domain) {
		coord.mu.Unlock()
		return
	}
	if coord.owner == domain {
		coord.owner = nil
		domain.commandWALCoordinatorOwned.Store(false)
		coord.broadcastStageLocked()
	}
	coord.mu.Unlock()
}

func (domain *collectionWriteDomain) clearCommandWALCoordinatorOwnerIfNoPending() {
	if domain == nil {
		return
	}
	domain.mu.Lock()
	defer domain.mu.Unlock()
	domain.clearCommandWALCoordinatorOwnerIfNoPendingLocked()
}

func (c *Collection) lockCommandWALStageCoordinator() (func(), error) {
	return c.lockCommandWALStageCoordinatorWithRawPublishState(false)
}

func (c *Collection) lockCommandWALStageCoordinatorWithHeldRawPublishLock() (func(), error) {
	return c.lockCommandWALStageCoordinatorWithRawPublishState(true)
}

func (c *Collection) lockCommandWALStageCoordinatorWithRawPublishState(rawPublishLocked bool) (func(), error) {
	if c == nil || c.db == nil || !c.db.CommandWALEnabled() || c.writeDomain == nil {
		return func() {}, nil
	}
	domain := c.writeDomain
	coord := domain.commandWALCoordinatorForDomain(c.db)
	if coord == nil {
		return func() {}, nil
	}
	for {
		coord.mu.Lock()
		owner := coord.owner
		if owner == nil || owner == domain {
			domain.commandWALStageReservations.Add(1)
			coord.owner = domain
			domain.commandWALCoordinatorOwned.Store(true)
			coord.broadcastStageLocked()
			coord.mu.Unlock()
			var unlockOnce sync.Once
			return func() {
				unlockOnce.Do(func() {
					domain.finishCommandWALStageReservation()
					domain.clearCommandWALCoordinatorOwnerIfNoPending()
				})
			}, nil
		}
		if rawPublishLocked && owner != domain {
			coord.mu.Unlock()
			return nil, collectionCommandWALPendingDomainDrain(c.db, owner)
		}
		if collectionCommandWALDomainStageReserved(owner) {
			coord.waitForCommandWALStageReservationLocked(owner)
			coord.mu.Unlock()
			continue
		}
		coord.mu.Unlock()
		err := flushCollectionWriteDomain(c.db, owner)
		if err != nil {
			return nil, err
		}
	}
}

func (c *Collection) drainCommandWALStageCoordinatorBeforeMutation() error {
	return c.drainCommandWALStageCoordinatorBeforeMutationWithRawPublishState(false)
}

func (c *Collection) drainCommandWALStageCoordinatorBeforeMutationWithHeldRawPublishLock() error {
	return c.drainCommandWALStageCoordinatorBeforeMutationWithRawPublishState(true)
}

func (c *Collection) drainCommandWALStageCoordinatorBeforeMutationWithRawPublishState(rawPublishLocked bool) error {
	if c == nil || c.db == nil || !c.db.CommandWALEnabled() || c.writeDomain == nil {
		return nil
	}
	domain := c.writeDomain
	coord := domain.commandWALCoordinatorForDomain(c.db)
	if coord == nil {
		return nil
	}
	for {
		coord.mu.Lock()
		owner := coord.owner
		if owner == nil || owner == domain {
			coord.mu.Unlock()
			return nil
		}
		if rawPublishLocked {
			coord.mu.Unlock()
			return collectionCommandWALPendingDomainDrain(c.db, owner)
		}
		if collectionCommandWALDomainStageReserved(owner) {
			coord.waitForCommandWALStageReservationLocked(owner)
			coord.mu.Unlock()
			continue
		}
		coord.mu.Unlock()
		err := flushCollectionWriteDomain(c.db, owner)
		if err != nil {
			return err
		}
	}
}

func (domain *collectionWriteDomain) finishCommandWALStageReservation() {
	if domain == nil {
		return
	}
	coord := domain.commandWALCoordinator.Load()
	if coord == nil {
		return
	}
	coord.mu.Lock()
	defer coord.mu.Unlock()
	if next := domain.commandWALStageReservations.Add(-1); next < 0 {
		domain.commandWALStageReservations.Store(0)
		panic("collections: command WAL stage reservation underflow")
	}
	coord.broadcastStageLocked()
}

func (coord *collectionCommandWALCoordinator) waitForCommandWALStageReservationLocked(owner *collectionWriteDomain) {
	_ = coord.waitForCommandWALStageReservationLockedContext(context.Background(), owner)
}

// waitForCommandWALStageReservationLockedContext waits for owner's stage
// reservation to finish. Caller must hold coord.mu on entry. On nil error,
// coord.mu remains locked on return; on non-nil error (cancellation), coord.mu
// has already been released so cancellation never blocks reacquiring coord.mu.
func (coord *collectionCommandWALCoordinator) waitForCommandWALStageReservationLockedContext(ctx context.Context, owner *collectionWriteDomain) error {
	if coord == nil || owner == nil {
		return nil
	}
	for coord.owner == owner && collectionCommandWALDomainStageReserved(owner) {
		if ctx != nil && ctx.Done() != nil {
			if err := ctx.Err(); err != nil {
				coord.mu.Unlock()
				return err
			}
		}
		ch := coord.stageCh
		if ch == nil {
			ch = make(chan struct{})
			coord.stageCh = ch
		}
		coord.mu.Unlock()
		if ctx != nil && ctx.Done() != nil {
			select {
			case <-ch:
			case <-ctx.Done():
				return ctx.Err()
			}
			if err := tryMutexLockWithContext(ctx, &coord.mu); err != nil {
				return err
			}
		} else {
			<-ch
			coord.mu.Lock()
		}
	}
	return nil
}

func (c *Collection) lockCommandWALPublishCoordinator() (func(), error) {
	return c.lockCommandWALPublishCoordinatorWithRawPublishStateContext(context.Background(), false)
}

func (c *Collection) lockCommandWALPublishCoordinatorContext(ctx context.Context) (func(), error) {
	return c.lockCommandWALPublishCoordinatorWithRawPublishStateContext(ctx, false)
}

func (c *Collection) lockCommandWALPublishCoordinatorWithHeldRawPublishLock() (func(), error) {
	return c.lockCommandWALPublishCoordinatorWithRawPublishStateContext(context.Background(), true)
}

func (c *Collection) lockCommandWALPublishCoordinatorWithHeldRawPublishLockContext(ctx context.Context) (func(), error) {
	return c.lockCommandWALPublishCoordinatorWithRawPublishStateContext(ctx, true)
}

func (c *Collection) lockCommandWALPublishCoordinatorWithRawPublishState(rawPublishLocked bool) (func(), error) {
	return c.lockCommandWALPublishCoordinatorWithRawPublishStateContext(context.Background(), rawPublishLocked)
}

func (c *Collection) lockCommandWALPublishCoordinatorWithRawPublishStateContext(ctx context.Context, rawPublishLocked bool) (func(), error) {
	if c == nil || c.db == nil || !c.db.CommandWALEnabled() || c.writeDomain == nil {
		return func() {}, nil
	}
	domain := c.writeDomain
	coord := domain.commandWALCoordinatorForDomain(c.db)
	if coord == nil {
		return func() {}, nil
	}
	for {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if err := tryMutexLockWithContext(ctx, &coord.mu); err != nil {
			return nil, err
		}
		owner := coord.owner
		if owner == nil {
			return coord.mu.Unlock, nil
		}
		if rawPublishLocked && owner != domain {
			coord.mu.Unlock()
			return nil, collectionCommandWALPendingDomainDrain(c.db, owner)
		}
		if collectionCommandWALDomainStageReserved(owner) {
			if rawPublishLocked {
				coord.mu.Unlock()
				return nil, &commandwalbarrier.PendingDrain{
					Drain: func() error {
						coord.mu.Lock()
						coord.waitForCommandWALStageReservationLocked(owner)
						coord.mu.Unlock()
						return nil
					},
					DrainContext: func(waitCtx context.Context) error {
						if err := tryMutexLockWithContext(waitCtx, &coord.mu); err != nil {
							return err
						}
						if err := coord.waitForCommandWALStageReservationLockedContext(waitCtx, owner); err != nil {
							return err
						}
						coord.mu.Unlock()
						return nil
					},
				}
			}
			if err := coord.waitForCommandWALStageReservationLockedContext(ctx, owner); err != nil {
				return nil, err
			}
			coord.mu.Unlock()
			continue
		}
		coord.mu.Unlock()
		if owner == domain {
			var err error
			if rawPublishLocked {
				err = c.flushBufferedWritesWithRawPublishStateAndCoverageContext(ctx, true, false, false, false)
			} else {
				err = c.flushBufferedWritesWithRawPublishStateAndCoverageContext(ctx, false, false, false, false)
			}
			if err != nil {
				return nil, err
			}
		} else if err := flushCollectionWriteDomainContext(ctx, c.db, owner); err != nil {
			return nil, err
		}
	}
}

// The caller owns mutation and domain.mu. A nonempty pending interval pins
// coordinator ownership until this flush atomically publishes its coverage.
// Waiting for or draining a foreign owner here would invert those owned locks.
func (c *Collection) lockCommandWALFlushPublishCoordinator(domain *collectionWriteDomain) (func(), error) {
	return c.lockCommandWALFlushPublishCoordinatorContext(context.Background(), domain)
}

func (c *Collection) lockCommandWALFlushPublishCoordinatorContext(ctx context.Context, domain *collectionWriteDomain) (func(), error) {
	if c == nil || c.db == nil || !c.db.CommandWALEnabled() || domain == nil {
		return func() {}, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	coord := domain.commandWALCoordinatorForDomain(c.db)
	if coord == nil {
		return nil, fmt.Errorf("%w: buffered command WAL has no coordinator", backenddb.ErrCommandWALAppliedLSNNonContig)
	}
	if err := tryMutexLockWithContext(ctx, &coord.mu); err != nil {
		return nil, err
	}
	if domain.pendingCommandWALFirst == 0 || domain.pendingCommandWALLast < domain.pendingCommandWALFirst || coord.owner != domain {
		coord.mu.Unlock()
		return nil, fmt.Errorf("%w: buffered command WAL does not own its pending prefix", backenddb.ErrCommandWALAppliedLSNNonContig)
	}
	return coord.mu.Unlock, nil
}

func (c *Collection) publishCommandWALNoop(intent *backenddb.CommandWALIntent, sync bool) error {
	if c == nil || c.db == nil {
		return errCollectionDBNil
	}
	return c.withCommandWALPublishCoordinatorForIntent(intent, func() error {
		return c.db.PublishStagedCommandWALNoop(intent, sync)
	})
}

func (m *CollectionManager) lockCommandWALPublishCoordinator() (func(), error) {
	return m.lockCommandWALPublishCoordinatorWithRawPublishState(false)
}

func (m *CollectionManager) lockCommandWALPublishCoordinatorWithHeldRawPublishLock() (func(), error) {
	return m.lockCommandWALPublishCoordinatorWithRawPublishState(true)
}

func (m *CollectionManager) lockCommandWALPublishCoordinatorWithRawPublishState(rawPublishLocked bool) (func(), error) {
	return m.lockCommandWALPublishCoordinatorWithRawPublishStateContext(context.Background(), rawPublishLocked)
}

func (m *CollectionManager) lockCommandWALPublishCoordinatorContext(ctx context.Context) (func(), error) {
	return m.lockCommandWALPublishCoordinatorWithRawPublishStateContext(ctx, false)
}

func (m *CollectionManager) lockCommandWALPublishCoordinatorWithRawPublishStateContext(ctx context.Context, rawPublishLocked bool) (func(), error) {
	if m == nil || m.db == nil || !m.db.CommandWALEnabled() {
		return func() {}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	coord := m.commandWALCoordinator
	if coord == nil {
		coord = collectionCommandWALCoordinatorForDB(m.db)
	}
	if coord == nil {
		return func() {}, nil
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := tryMutexLockWithContext(ctx, &coord.mu); err != nil {
			return nil, err
		}
		owner := coord.owner
		if owner == nil {
			return coord.mu.Unlock, nil
		}
		if rawPublishLocked {
			coord.mu.Unlock()
			if hook := m.testCommandWALRawDomainDrainHook.Load(); hook != nil {
				(*hook)(owner)
			}
			return nil, collectionCommandWALPendingDomainDrain(m.db, owner)
		}
		if collectionCommandWALDomainStageReserved(owner) {
			waitErr := coord.waitForCommandWALStageReservationLockedContext(ctx, owner)
			if waitErr != nil {
				return nil, waitErr
			}
			coord.mu.Unlock()
			continue
		}
		coord.mu.Unlock()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		err := flushCollectionWriteDomainContext(ctx, m.db, owner)
		if err != nil {
			return nil, err
		}
	}
}

func (m *CollectionManager) publishCommandWALNoop(intent *backenddb.CommandWALIntent, sync bool) error {
	if m == nil || m.db == nil {
		return errCollectionDBNil
	}
	return m.withCommandWALPublishCoordinatorForIntent(intent, func() error {
		return m.db.PublishStagedCommandWALNoop(intent, sync)
	})
}

func (m *CollectionManager) flushPendingCommandWALBeforeRawPublish() error {
	if m == nil || m.db == nil {
		return nil
	}
	if !m.db.CommandWALEnabled() {
		if m.hasPendingCheckpointWrites() {
			// No-WAL checkpoint/sync invokes hooks without teardown. Collection
			// publication does not run raw barriers, so FlushAll cannot recurse.
			return &commandwalbarrier.PendingDrain{
				Drain:        m.FlushAll,
				DrainContext: m.FlushAllContext,
			}
		}
		return nil
	}
	if m.commandWALCoordinator == nil {
		return nil
	}
	coord := m.commandWALCoordinator
	var owner *collectionWriteDomain
	if coord.mu.TryLock() {
		owner = coord.owner
		coord.mu.Unlock()
		if owner == nil {
			return nil
		}
		if hook := m.testCommandWALRawDomainDrainHook.Load(); hook != nil {
			(*hook)(owner)
		}
	}
	// Mutation, vector admission and stage reservations can all be owned by a
	// foreground publisher waiting for raw publication. Do not wait for any of
	// them here. The boundary owner releases all its leases before this drain,
	// then reruns barriers before assigning a new command or capturing a root.
	return &commandwalbarrier.PendingDrain{
		Drain: func() error {
			unlock, err := m.lockCommandWALPublishCoordinator()
			if err != nil {
				return err
			}
			unlock()
			return nil
		},
		DrainContext: func(ctx context.Context) error {
			unlock, err := m.lockCommandWALPublishCoordinatorContext(ctx)
			if err != nil {
				return err
			}
			unlock()
			return nil
		},
	}
}

// hasPendingCheckpointWrites observes local state outside backend teardown
// leases. Publication can acquire backend leases while holding local locks.
// Contended locks are treated as pending work so CheckpointContext delegates
// waiting to the context-aware FlushAllContext path instead of blocking here.
func (m *CollectionManager) hasPendingCheckpointWrites() bool {
	if !m.domainMu.TryRLock() {
		return true
	}
	for _, domain := range m.domains {
		if domain == nil {
			continue
		}
		if !domain.mu.TryRLock() {
			m.domainMu.RUnlock()
			return true
		}
		pending := domain.count != 0 || hasBufferedNoIndexTableWritesLocked(domain) || hasBufferedIndexedPendingWrites(domain)
		domain.mu.RUnlock()
		running, _ := domain.indexedAsyncFlushRunningNonBlocking()
		if pending || running {
			m.domainMu.RUnlock()
			return true
		}
	}
	m.domainMu.RUnlock()
	if !m.collectionsMu.TryRLock() {
		return true
	}
	defer m.collectionsMu.RUnlock()
	for collection := range m.collections {
		if collection != nil && collection.hasDirtyNativeVectorIndexNonBlocking() {
			return true
		}
	}
	return false
}

func collectionCommandWALPendingDomainDrain(db *backenddb.DB, owner *collectionWriteDomain) error {
	return &commandwalbarrier.PendingDrain{
		Drain: func() error {
			coord := owner.commandWALCoordinator.Load()
			if coord != nil {
				coord.mu.Lock()
				coord.waitForCommandWALStageReservationLocked(owner)
				coord.mu.Unlock()
			}
			return flushCollectionWriteDomain(db, owner)
		},
		DrainContext: func(ctx context.Context) error {
			coord := owner.commandWALCoordinator.Load()
			if coord != nil {
				if err := tryMutexLockWithContext(ctx, &coord.mu); err != nil {
					return err
				}
				err := coord.waitForCommandWALStageReservationLockedContext(ctx, owner)
				if err != nil {
					return err
				}
				coord.mu.Unlock()
			}
			return flushCollectionWriteDomainContext(ctx, db, owner)
		},
	}
}

func collectionCommandWALPendingDrain(err error) *commandwalbarrier.PendingDrain {
	var drain *commandwalbarrier.PendingDrain
	if errors.As(err, &drain) {
		return drain
	}
	return nil
}

// lockCommandWALStagingAfterForeignDrain yields only before any command is
// assigned. The returned guard retains the original append-to-publish contract.
func (c *Collection) lockCommandWALStagingAfterForeignDrain() (func(), error) {
	for {
		unlockRaw := c.db.LockCommandWALStaging()
		if err := c.db.CheckCommandWALPublishReady(); err != nil {
			unlockRaw()
			return nil, err
		}
		err := c.drainCommandWALStageCoordinatorBeforeMutationWithHeldRawPublishLock()
		if err == nil {
			return unlockRaw, nil
		}
		unlockRaw()
		drain := collectionCommandWALPendingDrain(err)
		if drain == nil {
			return nil, err
		}
		if err := drain.Drain(); err != nil {
			return nil, err
		}
	}
}

// lockMutationForCommandWALStaging never waits for mutation while owning a
// pre-assignment raw staging guard. On contention it drops both raw and teardown
// leases, takes mutation in the ordinary order, then reacquires staging with
// close/poison and coordinator checks. A newly foreign owner requires replanning
// rather than draining under mutation. The caller must revalidate its plan
// before append; an assigned intent is never eligible for this handoff. Only
// an existing queued-worker admission may finish through domain close; callers
// without that admission retain the ordinary ingress guard on reacquisition.
func (c *Collection) lockMutationForCommandWALStaging(unlockRaw *func(), intent *backenddb.CommandWALIntent, admissions ...*collectionCommandWALAdmission) (collectionMutationUnlock, error) {
	if unlockRaw == nil || *unlockRaw == nil {
		return c.lockMutation(), nil
	}
	if intent == nil || intent.AssignedLSN() != 0 {
		return collectionMutationUnlock{}, collectionCommandWALPublicationError(c.db, intent, fmt.Errorf("%w: mutation handoff requires an unassigned staging intent", backenddb.ErrCommandWALContextMissingFrame))
	}
	if unlockMutation, ok := c.tryLockMutation(); ok {
		return unlockMutation, nil
	}
	(*unlockRaw)()
	*unlockRaw = nil
	unlockMutation := c.lockMutation()
	*unlockRaw = c.db.LockCommandWALStaging()
	var err error
	if admission := collectionCommandWALAdmissionArgument(admissions); admission != nil {
		err = admission.ensureWriteDomainOpen()
	} else {
		err = c.ensureWriteDomainOpen()
	}
	if err == nil {
		err = c.db.CheckCommandWALPublishReady()
	}
	if err == nil {
		err = c.drainCommandWALStageCoordinatorBeforeMutationWithHeldRawPublishLock()
		if collectionCommandWALPendingDrain(err) != nil {
			err = ErrConcurrentMutation
		}
	}
	if err != nil {
		(*unlockRaw)()
		*unlockRaw = nil
		unlockMutation.Unlock()
		return collectionMutationUnlock{}, err
	}
	return unlockMutation, nil
}

func (m *CollectionManager) withCommandWALPublishCoordinator(fn func() error) error {
	if fn == nil {
		return nil
	}
	for {
		unlockRaw := func() {}
		lockHeldRaw := m != nil && m.db != nil && m.db.CommandWALEnabled()
		if lockHeldRaw {
			unlockRaw = m.db.LockCommandWALPublish()
			if err := m.db.CheckCommandWALPublishReady(); err != nil {
				unlockRaw()
				return err
			}
		}
		var unlock func()
		var err error
		if lockHeldRaw {
			unlock, err = m.lockCommandWALPublishCoordinatorWithHeldRawPublishLock()
		} else {
			unlock, err = m.lockCommandWALPublishCoordinator()
		}
		if err == nil {
			defer unlockRaw()
			defer unlock()
			return fn()
		}
		unlockRaw()
		drain := collectionCommandWALPendingDrain(err)
		if drain == nil {
			return err
		}
		if err := drain.Drain(); err != nil {
			return err
		}
	}
}

func (m *CollectionManager) withCommandWALPublishCoordinatorForIntent(intent *backenddb.CommandWALIntent, fn func() error) (err error) {
	if fn == nil {
		return nil
	}
	var db *backenddb.DB
	if m != nil {
		db = m.db
	}
	defer func() { err = collectionCommandWALPublicationError(db, intent, err) }()
	if intent == nil || !intent.StagedForPublish() {
		return m.withCommandWALPublishCoordinator(fn)
	}
	unlock, err := m.lockCommandWALPublishCoordinatorWithHeldRawPublishLock()
	if err != nil {
		return err
	}
	defer unlock()
	return fn()
}

func (c *Collection) withCommandWALPublishCoordinator(fn func() error) error {
	return c.withCommandWALPublishCoordinatorContext(context.Background(), fn)
}

func (c *Collection) withCommandWALPublishCoordinatorContext(ctx context.Context, fn func() error) error {
	if fn == nil {
		return nil
	}
	for {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		inheritedRaw := c != nil && c.commandWALRawPublishLocked
		lockHeldRaw := inheritedRaw
		unlockRaw := func() {}
		if !lockHeldRaw && c != nil && c.db != nil && c.db.CommandWALEnabled() {
			var err error
			unlockRaw, err = c.db.LockCommandWALPublishContext(ctx)
			if err != nil {
				return err
			}
			if err := c.db.CheckCommandWALPublishReady(); err != nil {
				unlockRaw()
				return err
			}
			lockHeldRaw = true
		}
		var unlock func()
		var err error
		if lockHeldRaw {
			unlock, err = c.lockCommandWALPublishCoordinatorWithHeldRawPublishLockContext(ctx)
		} else {
			unlock, err = c.lockCommandWALPublishCoordinatorContext(ctx)
		}
		if err == nil {
			defer unlockRaw()
			defer unlock()
			return fn()
		}
		unlockRaw()
		drain := collectionCommandWALPendingDrain(err)
		// An inherited/staged guard belongs to the actual append owner. It
		// cannot be released or an assigned intent retried by this wrapper.
		if drain == nil || inheritedRaw {
			return err
		}
		if err := drain.Run(ctx); err != nil {
			return err
		}
	}
}

func (c *Collection) withCommandWALPublishCoordinatorForIntent(intent *backenddb.CommandWALIntent, fn func() error) (err error) {
	return c.withCommandWALPublishCoordinatorForIntentContext(context.Background(), intent, fn)
}

func (c *Collection) withCommandWALPublishCoordinatorForIntentContext(ctx context.Context, intent *backenddb.CommandWALIntent, fn func() error) (err error) {
	if fn == nil {
		return nil
	}
	var db *backenddb.DB
	if c != nil {
		db = c.db
	}
	defer func() { err = collectionCommandWALPublicationError(db, intent, err) }()
	if intent == nil || !intent.StagedForPublish() {
		return c.withCommandWALPublishCoordinatorContext(ctx, fn)
	}
	unlock, err := c.lockCommandWALPublishCoordinatorWithHeldRawPublishLockContext(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	return fn()
}

func collectionCommandWALPublicationError(db *backenddb.DB, intent *backenddb.CommandWALIntent, err error) error {
	if err == nil || intent == nil || intent.AssignedLSN() == 0 {
		return err
	}
	if _, replay := intent.ReplayAssignedLSN(); replay {
		return err
	}
	if db != nil {
		db.MarkCommandWALIntentRecoveryRequired(intent)
	}
	return commitAmbiguousError("command WAL collection publication", err)
}

func (domain *collectionWriteDomain) recordPendingCommandWALLSNLocked(db *backenddb.DB, lsn uint64) error {
	if domain == nil || lsn == 0 {
		return nil
	}
	if domain.pendingCommandWALFirst == 0 {
		if db == nil {
			return backenddb.ErrClosed
		}
		state, ok := db.StateToken()
		if !ok {
			return backenddb.ErrClosed
		}
		if lsn < state.AppliedCommandLSN {
			return fmt.Errorf("%w: pending collection command WAL lsn %d is behind applied %d", backenddb.ErrCommandWALAppliedLSNNonContig, lsn, state.AppliedCommandLSN)
		}
		if lsn == state.AppliedCommandLSN {
			return nil
		}
		if lsn != state.AppliedCommandLSN+1 {
			return fmt.Errorf("%w: pending collection command WAL starts at %d after applied %d", backenddb.ErrCommandWALAppliedLSNNonContig, lsn, state.AppliedCommandLSN)
		}
		domain.pendingCommandWALFirst = lsn
		domain.pendingCommandWALLast = lsn
		domain.reserveCommandWALCoordinatorOwnerLocked()
		return nil
	}
	if lsn != domain.pendingCommandWALLast+1 {
		return fmt.Errorf("%w: pending collection command WAL range [%d,%d] cannot cover interleaved lsn %d", backenddb.ErrCommandWALAppliedLSNNonContig, domain.pendingCommandWALFirst, domain.pendingCommandWALLast, lsn)
	}
	domain.pendingCommandWALLast = lsn
	domain.reserveCommandWALCoordinatorOwnerLocked()
	return nil
}

// recordPendingIndexedCommandWALLSNLocked assigns a buffered indexed write to
// the mutable interval that will move intact into its flush unit.
func (domain *collectionWriteDomain) recordPendingIndexedCommandWALLSNLocked(db *backenddb.DB, lsn uint64) error {
	if err := domain.recordPendingCommandWALLSNLocked(db, lsn); err != nil || lsn == 0 {
		return err
	}
	if domain.pendingCommandWALLast != lsn {
		// Recovery can replay an already-applied LSN. The aggregate recorder
		// deliberately leaves no pending range in that case, so it has no
		// indexed unit to assign.
		return nil
	}
	if domain.indexedMutableCommandWALFirst == 0 {
		lastIndexed := indexedFlushUnitCommandWALLastLocked(domain)
		if lastIndexed != 0 && lsn != lastIndexed+1 {
			return fmt.Errorf("%w: indexed mutable command WAL starts at %d after indexed interval ending at %d", backenddb.ErrCommandWALAppliedLSNNonContig, lsn, lastIndexed)
		}
		if lastIndexed == 0 && domain.pendingCommandWALFirst != lsn {
			return fmt.Errorf("%w: indexed mutable command WAL starts at %d after aggregate pending range beginning at %d", backenddb.ErrCommandWALAppliedLSNNonContig, lsn, domain.pendingCommandWALFirst)
		}
		domain.indexedMutableCommandWALFirst = lsn
		domain.indexedMutableCommandWALLast = lsn
	} else {
		if lsn != domain.indexedMutableCommandWALLast+1 {
			return fmt.Errorf("%w: indexed mutable command WAL range [%d,%d] cannot cover lsn %d", backenddb.ErrCommandWALAppliedLSNNonContig, domain.indexedMutableCommandWALFirst, domain.indexedMutableCommandWALLast, lsn)
		}
		domain.indexedMutableCommandWALLast = lsn
	}
	return nil
}

// indexedFlushUnitCommandWALLastLocked returns the tail of the already-checked
// indexed prefix. Full structural validation remains at rotation and publish
// boundaries; staging only needs this constant-time continuity check.
func indexedFlushUnitCommandWALLastLocked(domain *collectionWriteDomain) uint64 {
	if domain == nil {
		return 0
	}
	if n := len(domain.indexedFlushUnits); n > 0 {
		return domain.indexedFlushUnits[n-1].commandWALLast
	}
	if n := len(domain.indexedPublishingUnits); n > 0 {
		return domain.indexedPublishingUnits[n-1].commandWALLast
	}
	return 0
}

func (domain *collectionWriteDomain) pendingCommandWALCoverageIntentLocked(db *backenddb.DB) (*backenddb.CommandWALIntent, uint64, error) {
	if domain == nil {
		return nil, 0, nil
	}
	return domain.pendingCommandWALCoverageIntentThroughLocked(db, domain.pendingCommandWALLast)
}

// pendingCommandWALCoverageIntentThroughLocked covers an owned prefix only;
// later queued or mutable frames remain pending.
func (domain *collectionWriteDomain) pendingCommandWALCoverageIntentThroughLocked(db *backenddb.DB, through uint64) (*backenddb.CommandWALIntent, uint64, error) {
	if domain == nil || db == nil || !db.CommandWALEnabled() {
		return nil, 0, nil
	}
	first, last := domain.pendingCommandWALFirst, domain.pendingCommandWALLast
	if first == 0 || last == 0 {
		return nil, 0, nil
	}
	state, ok := db.StateToken()
	if !ok {
		return nil, 0, backenddb.ErrClosed
	}
	current := state.AppliedCommandLSN
	if last <= current {
		domain.clearPendingCommandWALThroughLocked(current)
		return nil, 0, nil
	}
	if first > current+1 {
		return nil, 0, fmt.Errorf("%w: pending collection command WAL starts at %d after applied %d", backenddb.ErrCommandWALAppliedLSNNonContig, first, current)
	}
	if through < first || through > last {
		return nil, 0, fmt.Errorf("%w: pending collection command WAL range [%d,%d] cannot cover through %d", backenddb.ErrCommandWALAppliedLSNNonContig, first, last, through)
	}
	applied := through
	intent, err := backenddb.NewCommandWALCoverageIntent(applied, backenddb.CommandWALLSNRange{First: current + 1, Last: applied})
	if err != nil {
		return nil, 0, err
	}
	return intent, applied, nil
}

func (domain *collectionWriteDomain) validateIndexedFlushUnitCommandWALOwnershipLocked() error {
	if domain == nil {
		return nil
	}
	var first, last uint64
	visit := func(unit indexedFlushUnit) error {
		unitFirst, unitLast := unit.commandWALFirst, unit.commandWALLast
		if unitFirst == 0 && unitLast == 0 {
			return nil
		}
		if unitFirst == 0 || unitLast < unitFirst || (last != 0 && unitFirst != last+1) {
			return fmt.Errorf("%w: indexed flush command WAL interval [%d,%d] after [%d,%d]", backenddb.ErrCommandWALAppliedLSNNonContig, unitFirst, unitLast, first, last)
		}
		if first == 0 {
			first = unitFirst
		}
		last = unitLast
		return nil
	}
	for _, unit := range domain.indexedPublishingUnits {
		if err := visit(unit); err != nil {
			return err
		}
	}
	for _, unit := range domain.indexedFlushUnits {
		if err := visit(unit); err != nil {
			return err
		}
	}
	if err := visit(indexedFlushUnit{commandWALFirst: domain.indexedMutableCommandWALFirst, commandWALLast: domain.indexedMutableCommandWALLast}); err != nil {
		return err
	}
	if first == 0 {
		return nil
	}
	if domain.pendingCommandWALFirst != first || domain.pendingCommandWALLast < last {
		return fmt.Errorf("%w: indexed flush command WAL intervals [%d,%d] do not own a pending prefix of [%d,%d]", backenddb.ErrCommandWALAppliedLSNNonContig, first, last, domain.pendingCommandWALFirst, domain.pendingCommandWALLast)
	}
	return nil
}

func (domain *collectionWriteDomain) clearPendingCommandWALThroughLocked(lsn uint64) {
	if domain == nil || lsn == 0 {
		return
	}
	first, last := domain.pendingCommandWALFirst, domain.pendingCommandWALLast
	if first == 0 || last == 0 || lsn < first {
		return
	}
	if lsn >= last {
		domain.pendingCommandWALFirst = 0
		domain.pendingCommandWALLast = 0
		domain.clearCommandWALCoordinatorOwnerIfNoPendingLocked()
		return
	}
	domain.pendingCommandWALFirst = lsn + 1
}
