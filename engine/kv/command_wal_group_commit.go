package kv

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/rootpublication"
)

const (
	defaultPublicCommandWALGroupDelay                    = 200 * time.Microsecond
	defaultPublicCommandWALGroupArrivalMinDelay          = 25 * time.Microsecond
	defaultPublicCommandWALGroupPeerDelay                = 3500 * time.Microsecond
	defaultPublicCommandWALGroupPeerMinDelay             = 125 * time.Microsecond
	defaultPublicCommandWALGroupPeerMaxDelay             = 6 * time.Millisecond
	defaultPublicCommandWALGroupPeerMaxMinDelay          = 400 * time.Microsecond
	defaultPublicCommandWALGroupBulkMinBytes             = 64 << 10
	defaultPublicCommandWALGroupBulkCohortMinBytes       = 4 << 10
	defaultPublicCommandWALGroupBulkPeerDelay            = 25 * time.Millisecond
	defaultPublicCommandWALGroupBulkPeerMaxDelay         = 60 * time.Millisecond
	defaultPublicCommandWALGroupBulkPeerPerPeerDelay     = 10 * time.Millisecond
	defaultPublicCommandWALGroupBulkPeerAdaptiveMaxDelay = 120 * time.Millisecond
	defaultPublicCommandWALGroupBulkQueuedGraceDelay     = 2 * time.Millisecond
	defaultPublicCommandWALGroupMaxCommits               = 512
	defaultPublicCommandWALGroupMaxBytes                 = 32 << 20
)

type publicCommandWALTicketWaiter struct {
	ticket uint64
	done   chan struct{}
}

type publicCommandWALGroupCommit struct {
	mu                        sync.Mutex
	cond                      sync.Cond
	wake                      chan struct{}
	capturedPrefix            backenddb.CommandWALCapturedPrefix // exclusively owned by the active leader
	timer                     *time.Timer
	leaderActive              bool
	nextTicket                uint64
	completedTicket           uint64
	publishTicket             uint64
	serializedHighWater       uint64
	terminalErr               error
	pendingSingleton          uint64    // an idle mutation can form an immediate one-ticket epoch
	pendingFirstTicket        uint64    // first ticket belonging to the pending epoch
	pendingDeadline           time.Time // collection starts at first registration, including prior I/O
	pendingLastJoin           time.Time // timestamp of the most recent durable join in the pending epoch
	pendingQueuedBehindLeader bool      // pending epoch began while a prior physical sync was active
	pendingBulkCohort         bool      // pending epoch includes a compressed bulk insert cohort commit
	pendingSealed             bool      // caller-owned aggregate already completed its collection window
	pendingCount              int
	pendingCommits            int
	pendingBarrier            rootpublication.AcceptedTicket // one original FIFO slot for this COW epoch
	pendingBytes              int
	pendingForceTickets       []uint64
	pendingTriggered          bool
	retryableErrors           map[uint64]error
	ticketWaiters             map[*publicCommandWALTicketWaiter]struct{}
	delay                     time.Duration
	peerDelay                 time.Duration
	peerMaxDelay              time.Duration
	bulkPeerMinBytes          int
	bulkPeerDelay             time.Duration
	bulkPeerMaxDelay          time.Duration
	bulkQueuedGraceDelay      time.Duration
	maxCommits                int
	maxBytes                  int
	testBeforeSync            func(groupSize int)
	testAfterRegister         func(ticket uint64, durable bool)
	testAfterWait             func(ticket uint64)
	testBeforeLeaderWait      func()
	testBeforeNativeComplete  func()
	durableIntents            atomic.Int64
	bulkDurableIntents        atomic.Int64
	leaderWaitingPeer         atomic.Bool
	publishTicketAtomic       atomic.Uint64
	nextTicketAtomic          atomic.Uint64
	completedTicketAtomic     atomic.Uint64
	hasTerminalErr            atomic.Bool

	attempts             atomic.Uint64
	groups               atomic.Uint64
	commits              atomic.Uint64
	participants         atomic.Uint64
	dependencyAttempts   atomic.Uint64
	dependenciesCovered  atomic.Uint64
	leaders              atomic.Uint64
	followers            atomic.Uint64
	syncs                atomic.Uint64
	errors               atomic.Uint64
	forced               atomic.Uint64
	triggerTimeout       atomic.Uint64
	triggerCommits       atomic.Uint64
	triggerBytes         atomic.Uint64
	triggerExplicit      atomic.Uint64
	triggerSealed        atomic.Uint64
	groupSizeMax         atomic.Uint64
	dependencyCoveredMax atomic.Uint64
	waitNsTotal          atomic.Uint64
	waitNsMax            atomic.Uint64
	fsyncEWMANs          atomic.Uint64
	syncNsTotal          atomic.Uint64
	arrivalWaitNsTotal   atomic.Uint64
	peerWaitNsTotal      atomic.Uint64
	bypassRelaxedNoGroup atomic.Uint64
	bypassSoloDurable    atomic.Uint64
}

type publicCommandWALPublication struct{ ticket uint64 }

// This transient registration belongs to one caller until its ACK wait. The
// published state remains the original compact ticket, not a second queue.
type publicCommandWALRegistration struct {
	publicCommandWALPublication
	assignedLSN                                              uint64
	leader, awaiting, observeWait, durable, alreadyInstalled bool
}

const publicCommandWALFastRelaxedTicket = ^uint64(0)
const publicCommandWALFastRelaxedAppendedTicket = publicCommandWALFastRelaxedTicket - 1
const publicCommandWALCombinerSharedFastRelaxedTicket = publicCommandWALFastRelaxedTicket - 2
const publicCommandWALCombinerSharedFastRelaxedAppendedTicket = publicCommandWALFastRelaxedTicket - 3

func (tdb *DB) forcePublicCommandWALGroupCommit() error {
	if tdb == nil || !tdb.commandWALCached {
		return nil
	}
	if tdb.backend == nil {
		return ErrClosed
	}
	tdb.commandWALPublicOperationGate.RLock()
	tdb.commandWALPublicPublishMu.Lock()
	ticket, leader, err := tdb.commandWALGroupCommit.register(0, true, true)
	tdb.commandWALPublicPublishMu.Unlock()
	tdb.commandWALPublicOperationGate.RUnlock()
	if err != nil {
		return err
	}
	_, err = tdb.commandWALGroupCommit.awaitRegistered(tdb, ticket, leader, true, true)
	return err
}

func (tdb *DB) appendAndRegisterPublicCommandWAL(bytes int, preparedBytes *int, durable bool, pendingBookkeeping, groupCommitWait *time.Duration, groupWaitObserved *bool, appendFrame func(sync bool) (uint64, error)) (publicCommandWALPublication, error) {
	return tdb.appendAndRegisterPublicCommandWALCapture(bytes, preparedBytes, durable, pendingBookkeeping, groupCommitWait, groupWaitObserved, appendFrame, nil, nil)
}

func (tdb *DB) appendAndRegisterPublicCommandWALCapture(bytes int, preparedBytes *int, durable bool, pendingBookkeeping, groupCommitWait *time.Duration, groupWaitObserved *bool, appendFrame func(sync bool) (uint64, error), prepareCapture func() ([]byte, error), captureTiming *backenddb.CommandWALRequestTiming) (publicCommandWALPublication, error) {
	if durable && tdb != nil && tdb.commandWALCached && tdb.backend != nil && appendFrame != nil &&
		tdb.cached != nil && !tdb.cached.COWMode() {
		return tdb.appendAndCaptureOrdinaryPublicCommandWAL(bytes, preparedBytes, pendingBookkeeping, groupCommitWait, groupWaitObserved, appendFrame, prepareCapture, captureTiming)
	}
	registration, err := tdb.registerPublicCommandWAL(bytes, preparedBytes, durable, pendingBookkeeping, appendFrame)
	if err != nil {
		return registration.publicCommandWALPublication, err
	}
	return tdb.awaitPublicCommandWAL(registration, groupCommitWait, groupWaitObserved)
}

// appendAndCaptureOrdinaryPublicCommandWAL enters the existing leader directly
// only when exclusive append admission can freeze a truly idle ordinary epoch.
// COW retains its separate register/install/await path and typed staging guard.
func (tdb *DB) appendAndCaptureOrdinaryPublicCommandWAL(bytes int, preparedBytes *int, pendingBookkeeping, groupCommitWait *time.Duration, groupWaitObserved *bool, appendFrame func(bool) (uint64, error), prepareCapture func() ([]byte, error), captureTiming *backenddb.CommandWALRequestTiming) (publicCommandWALPublication, error) {
	group := &tdb.commandWALGroupCommit
	group.durableIntents.Add(1)
	intentPending := true
	releaseIntent := func() {
		if intentPending {
			intentPending = false
			group.releaseDurableIntent()
		}
	}
	defer releaseIntent()

	var publication publicCommandWALRegistration
	var batch publicCommandWALCapturedGroup
	captured := false
	defer func() {
		// captured is cleared only after this epoch retires. Let panic(nil)
		// and Goexit unwind naturally while releasing any owned leader.
		if captured {
			group.failPanickedLeader(tdb)
		}
	}()
	appended := false
	var err error
	var waitStart time.Time
	func() {
		if !tdb.commandWALPublicOperationGate.TryLock() {
			return
		}
		defer tdb.commandWALPublicOperationGate.Unlock()
		tdb.commandWALPublicPublishMu.Lock()
		defer tdb.commandWALPublicPublishMu.Unlock()
		group.mu.Lock()
		eligible := group.idleDurableCaptureEligibleLocked()
		group.mu.Unlock()
		if !eligible {
			return
		}
		// The backend continuation runs under the original append admission.
		// It chooses only this existing coordinator epoch; it mints no lease.
		selected := false
		recordAppend := func(lsn uint64) {
			if lsn != 0 {
				start := time.Now()
				tdb.recordPublicCommandWALPendingLSN(lsn)
				if pendingBookkeeping != nil {
					*pendingBookkeeping += time.Since(start)
				}
			}
		}
		selectCapture := func(lsn uint64) bool {
			selected = true
			recordAppend(lsn)
			group.mu.Lock()
			eligible = group.idleDurableCaptureEligibleLocked()
			if eligible {
				group.initLocked()
				publication.ticket, err = group.allocateTicketLocked()
				if err == nil {
					group.serializedHighWater = publication.ticket
					group.leaderActive = true
					group.leaders.Add(1)
					batch = publicCommandWALCapturedGroup{count: 1, commits: 1, firstTicket: publication.ticket, lastTicket: publication.ticket}
					captured = true
				}
			}
			group.mu.Unlock()
			if captured {
				if groupWaitObserved != nil {
					*groupWaitObserved = true
				}
				waitStart = time.Now()
			}
			return captured
		}
		// Only this call may append. A demand change after assignment joins
		// the same append to pending collection; it never resubmits it.
		appended = true
		var lsn uint64
		var appendErr error
		if prepareCapture != nil {
			group.capturedPrefix = backenddb.CommandWALCapturedPrefix{}
			var barrier backenddb.CommandWALBarrierResult
			var requestTiming backenddb.CommandWALRequestTiming
			lsn, requestTiming, barrier, appendErr = tdb.backend.AppendRawKVBatchPayloadCommandWALTrustedPreparedCapture(prepareCapture, &group.capturedPrefix, selectCapture, captureTiming != nil)
			if captureTiming != nil {
				// Assignment and wait observations were recorded in the scoped
				// selector before the backend append partitions were returned.
				requestTiming.PostAppendPendingLSNBookkeeping = captureTiming.PostAppendPendingLSNBookkeeping
				requestTiming.PostAppendPendingLSNBookkeepingObserved = true
				requestTiming.GroupCommitWaitObserved = captureTiming.GroupCommitWaitObserved
				*captureTiming = requestTiming
			}
			if captured {
				batch.barrier, batch.err = barrier, appendErr
				if appendErr == nil {
					batch.target = &group.capturedPrefix
				}
				if barrier.LSN != 0 {
					tdb.recordPublicCommandWALPendingLSN(barrier.LSN)
				}
				return
			}
		} else {
			lsn, appendErr = appendFrame(true)
		}
		if !selected {
			if appendErr != nil || lsn == 0 {
				recordAppend(lsn)
			} else {
				selectCapture(lsn)
			}
		}
		if appendErr != nil {
			err = appendErr
		}
		if err != nil || lsn == 0 {
			return
		}
		if !eligible {
			if preparedBytes != nil {
				bytes = *preparedBytes
			}
			publication.ticket, publication.leader, err = group.registerCollected(bytes, true, false, false, false, rootpublication.AcceptedTicket{})
			publication.awaiting, publication.observeWait, publication.durable = err == nil, true, true
		}
		if captured {
			group.captureGroup(tdb, &batch)
		}

	}()
	if !appended {
		publication, err = tdb.registerPublicCommandWALWithIntent(bytes, preparedBytes, true, true, pendingBookkeeping, appendFrame)
	}
	if !captured {
		releaseIntent()
		if err != nil {
			return publication.publicCommandWALPublication, err
		}
		return tdb.awaitPublicCommandWAL(publication, groupCommitWait, groupWaitObserved)
	}

	releaseIntent()
	ready, completionErr := group.syncAndCompleteGroup(tdb, &batch, publication.ticket)
	// Completion retired this epoch; a successor may now own leaderActive.
	captured = false
	ticket := publication.ticket
	var elapsed time.Duration
	if ready {
		err = completionErr
		elapsed = group.observeWaitSince(waitStart)
		if err != nil {
			ticket = 0
		}
	} else {
		// A previous publication or an installed wait hook still belongs to
		// the original await path. The captured epoch is already synced.
		ticket, elapsed, err = group.awaitRegisteredSince(tdb, ticket, false, false, false, true, waitStart)
	}
	if groupCommitWait != nil {
		*groupCommitWait += elapsed
	}
	return publicCommandWALPublication{ticket: ticket}, err
}

// registerPublicCommandWAL appends/registers without awaiting another request's
// durability or publication. COW calls it only after admission and installs its
// complete cut before invoking awaitPublicCommandWAL.
func (tdb *DB) registerPublicCommandWAL(bytes int, preparedBytes *int, durable bool, pendingBookkeeping *time.Duration, appendFrame func(sync bool) (uint64, error)) (publicCommandWALRegistration, error) {
	return tdb.registerPublicCommandWALWithIntent(bytes, preparedBytes, durable, false, pendingBookkeeping, appendFrame)
}

// Native registration borrows the announcement made before producer
// serialization. Its completion owns withdrawal after registration; the group
// uses the same captured-prefix and publication tickets as ordinary COW writes.
func (tdb *DB) registerPublicCommandWALPolicy(bytes int, preparedBytes *int, durable bool, pendingBookkeeping *time.Duration, appendFrame func(bool) (uint64, error), announced bool) (publicCommandWALRegistration, error) {
	return tdb.registerPublicCommandWALCollectedWithSpare(bytes, preparedBytes, durable, announced, false, true, pendingBookkeeping, appendFrame, rootpublication.AcceptedTicket{})
}

// intentRegistered means the caller already owns its announced durable intent.
// COW announces before cache admission; ordinary fusion retains one intent across
// preappend fallback. Both release it before any physical ACK wait.
func (tdb *DB) registerPublicCommandWALWithIntent(bytes int, preparedBytes *int, durable, intentRegistered bool, pendingBookkeeping *time.Duration, appendFrame func(bool) (uint64, error)) (publicCommandWALRegistration, error) {
	return tdb.registerPublicCommandWALCollected(bytes, preparedBytes, durable, intentRegistered, false, pendingBookkeeping, appendFrame)
}

// collectionSealed is scheduling metadata from a caller-owned aggregate. It
// closes collection without adding a force ticket or changing prefix/ACK rules.
func (tdb *DB) registerPublicCommandWALCollected(bytes int, preparedBytes *int, durable, intentRegistered, collectionSealed bool, pendingBookkeeping *time.Duration, appendFrame func(bool) (uint64, error)) (publicCommandWALRegistration, error) {
	return tdb.registerPublicCommandWALCollectedWithSpare(bytes, preparedBytes, durable, intentRegistered, collectionSealed, false, pendingBookkeeping, appendFrame, rootpublication.AcceptedTicket{})
}

func (tdb *DB) registerPublicCommandWALCollectedWithSpare(bytes int, preparedBytes *int, durable, intentRegistered, collectionSealed, alreadyInstalled bool, pendingBookkeeping *time.Duration, appendFrame func(bool) (uint64, error), spare rootpublication.AcceptedTicket) (_ publicCommandWALRegistration, result error) {
	return tdb.registerPublicCommandWALCollectedWithSpareGateMode(bytes, preparedBytes, durable, intentRegistered, collectionSealed, alreadyInstalled, false, pendingBookkeeping, appendFrame, spare)
}

func (tdb *DB) registerPublicCommandWALCollectedWithSpareGateMode(bytes int, preparedBytes *int, durable, intentRegistered, collectionSealed, alreadyInstalled, sharedOpGate bool, pendingBookkeeping *time.Duration, appendFrame func(bool) (uint64, error), spare rootpublication.AcceptedTicket) (_ publicCommandWALRegistration, result error) {
	// A moved spare is never assigned here unless the existing pending
	// group's ownership adopts it. Preserve clean error identity otherwise.
	if spare.Valid() {
		defer func() {
			if cleanupErr := spare.CancelAccepted(); cleanupErr != nil {
				result = errors.Join(result, cleanupErr)
			}
		}()
	}

	var publication publicCommandWALRegistration
	if tdb == nil || !tdb.commandWALCached || tdb.backend == nil || appendFrame == nil {
		return publication, ErrClosed
	}
	if !durable {
		idle := false
		if sharedOpGate {
			group := &tdb.commandWALGroupCommit
			group.mu.Lock()
			idle = group.fastRelaxedPublicationIdleLocked()
			group.mu.Unlock()
		} else {
			idle = tdb.beginFastRelaxedPublicCommandWALPublication()
		}
		if idle {
			if sharedOpGate {
				publication.ticket = publicCommandWALCombinerSharedFastRelaxedTicket
			} else {
				publication.ticket = publicCommandWALFastRelaxedTicket
			}
			leasePending := !sharedOpGate
			defer func() {
				if leasePending {
					tdb.commandWALPublicOperationGate.RUnlock()
				}
			}()
			lsn, err := appendFrame(false)
			publication.assignedLSN = lsn
			if lsn != 0 {
				if sharedOpGate {
					publication.ticket = publicCommandWALCombinerSharedFastRelaxedAppendedTicket
				} else {
					publication.ticket = publicCommandWALFastRelaxedAppendedTicket
				}
				if pendingBookkeeping != nil {
					start := time.Now()
					tdb.recordPublicCommandWALPendingLSN(lsn)
					*pendingBookkeeping += time.Since(start)
				} else {
					tdb.recordPublicCommandWALPendingLSN(lsn)
				}
			}
			leasePending = false
			return publication, err
		}
	}
	durableIntentPending := false
	releaseDurableIntent := func() {
		if durableIntentPending {
			durableIntentPending = false
			tdb.commandWALGroupCommit.releaseDurableIntent()
		}
	}
	if durable && !intentRegistered {
		tdb.commandWALGroupCommit.durableIntents.Add(1)
		durableIntentPending = true
		defer releaseDurableIntent()
	}
	var ticket uint64
	var leader bool
	var err error
	func() {
		if !sharedOpGate {
			tdb.commandWALPublicOperationGate.RLock()
			defer tdb.commandWALPublicOperationGate.RUnlock()
		}
		tdb.commandWALPublicPublishMu.Lock()
		defer tdb.commandWALPublicPublishMu.Unlock()

		group := &tdb.commandWALGroupCommit
		group.mu.Lock()
		singleton := durable && group.idleDurableCaptureEligibleLocked()
		needsBarrier := durable && !group.pendingBarrier.Valid() && tdb.cached != nil && tdb.cached.COWMode()
		terminalErr := group.terminalErr
		group.mu.Unlock()
		var barrier rootpublication.AcceptedTicket
		if needsBarrier {
			if terminalErr != nil {
				err = terminalErr
				return
			}
			var reserveErr error
			if spare.Valid() {
				barrier = spare
				spare = rootpublication.AcceptedTicket{}
			} else {
				var prefix *rootpublication.Coordinator
				prefix, _, reserveErr = tdb.backend.PrivateCOWAcceptedPrefix(tdb.txnOwner)
				if reserveErr == nil {
					barrier, reserveErr = prefix.ReserveAccepted(false)
				}
			}
			if reserveErr != nil {
				// The original append callback has not run. A checkpoint
				// cannot run here under the public and cache writer gates.
				if reserveErr == rootpublication.ErrAcceptedCapacity {
					reserveErr = memtable.ErrCOWCapacity
				}
				err = reserveErr
				return
			}
			defer func() {
				if cancelErr := barrier.CancelAccepted(); cancelErr != nil {
					err = errors.Join(err, cancelErr)
				}
			}()
		} else if spare.Valid() {
			// This epoch owns its existing marker. Refund the surplus before
			// append while the same public publication gate excludes capture.
			err = spare.CancelAccepted()
			spare = rootpublication.AcceptedTicket{}
			if err != nil {
				return
			}
		}
		// Queued writes retain relaxed prefix debt. Only a truly idle mutation
		// emits its own durable marker. A later relaxed suffix can still
		// outrun that marker before capture, so it uses the same admission.
		lsn, appendErr := appendFrame(singleton)
		publication.assignedLSN = lsn
		err = appendErr
		if lsn != 0 {
			start := time.Now()
			tdb.recordPublicCommandWALPendingLSN(lsn)
			if pendingBookkeeping != nil {
				*pendingBookkeeping += time.Since(start)
			}
		}
		if err == nil && lsn != 0 {
			if preparedBytes != nil {
				bytes = *preparedBytes
			}
			ticket, leader, err = group.registerCollected(bytes, durable, false, collectionSealed, alreadyInstalled, barrier)
			if err == nil {
				barrier = rootpublication.AcceptedTicket{} // pending epoch owns it now
			}
			if err == nil && singleton && leader {
				group.mu.Lock()
				group.pendingSingleton = ticket
				group.mu.Unlock()
			}
		}
	}()
	if durable {
		releaseDurableIntent()
	}
	if err != nil || ticket == 0 {
		return publication, err
	}
	publication.ticket = ticket
	publication.alreadyInstalled = alreadyInstalled
	publication.leader = leader
	publication.awaiting = true
	publication.observeWait = true
	publication.durable = durable
	return publication, nil
}

func (tdb *DB) unlockPublicCommandWALNativeWaveGates() {
	tdb.commandWALPublicPublishMu.Unlock()
	tdb.commandWALPublicOperationGate.RUnlock()
}

// registerPublicCommandWALNativeWave registers a multi-member native flat-combining
// wave under ONE commandWALPublicOperationGate.RLock() -> ONE
// commandWALPublicPublishMu.Lock() hold, deduplicating barrierSpare (passing at
// most one spare to group.pendingBarrier and cleanly cancelling all surplus
// spares only after assignment succeeds) and returning unlock to release both
// gates strictly in LIFO order after sharedGuard releases and atomic cut
// installation completes. When returning err != nil with assignedCount == 0,
// caller-supplied members[i].Spare tickets are left untouched so callers can
// preserve them across standalone fallback or cancel them on exit.
func (tdb *DB) registerPublicCommandWALNativeWave(
	comps []*nativePublicCommandWALCompletion,
	members []backenddb.NativeCommandWALWaveMember,
	acquireGuard func() (*backenddb.CommandWALStagingGuardV1, error),
) (assignedCount int, unlock func(), err error) {
	cancelRemainingSpares := func() error {
		var cerr error
		for i := range members {
			if members[i].Spare.Valid() {
				s := members[i].Spare
				members[i].Spare = rootpublication.AcceptedTicket{}
				cerr = errors.Join(cerr, s.CancelAccepted())
			}
		}
		return cerr
	}
	if tdb == nil || !tdb.commandWALCached || tdb.backend == nil || len(members) == 0 || len(comps) != len(members) {
		return 0, nil, ErrClosed
	}

	tdb.commandWALPublicOperationGate.RLock()
	tdb.commandWALPublicPublishMu.Lock()
	returned := false
	defer func() {
		if !returned {
			tdb.commandWALPublicPublishMu.Unlock()
			tdb.commandWALPublicOperationGate.RUnlock()
		}
	}()
	unlockFn := tdb.unlockPublicCommandWALNativeWaveGates

	anyDurable := false
	for _, mc := range comps {
		if mc.durable {
			anyDurable = true
			break
		}
	}

	group := &tdb.commandWALGroupCommit
	group.mu.Lock()
	needsBarrier := anyDurable && !group.pendingBarrier.Valid() && tdb.cached != nil && tdb.cached.COWMode()
	terminalErr := group.terminalErr
	group.mu.Unlock()

	if terminalErr != nil {
		returned = true
		return 0, unlockFn, terminalErr
	}

	poisonGroup := func(cause error) {
		if tdb.backend != nil {
			tdb.backend.MarkCommandWALRecoveryRequired()
		}
		group.mu.Lock()
		if group.terminalErr == nil {
			group.errors.Add(1)
			group.setTerminalErrLocked(cause)
		}
		pendingBarrier := group.pendingBarrier
		group.pendingBarrier = rootpublication.AcceptedTicket{}
		group.pendingSingleton = 0
		group.pendingFirstTicket = 0
		group.pendingCount = 0
		group.pendingDeadline = time.Time{}
		group.pendingLastJoin = time.Time{}
		group.pendingQueuedBehindLeader = false
		group.pendingBulkCohort = false
		group.pendingSealed = false
		group.pendingCommits = 0
		group.pendingBytes = 0
		group.pendingForceTickets = group.pendingForceTickets[:0]
		group.pendingTriggered = false
		group.setCompletedTicketLocked(group.nextTicket)
		group.cond.Broadcast()
		group.mu.Unlock()
		if pendingBarrier.Valid() {
			_ = pendingBarrier.CancelAccepted()
		}
	}

	// Select at most one barrier ticket. Caller-supplied spares stay in
	// members[i].Spare until adopted by group.registerCollected or cancelled
	// after wave assignment succeeds, so assignedCount == 0 returns preserve
	// every member's pre-reserved spare intact for standalone fallback.
	barrierMemberIdx := -1
	var reservedBarrier rootpublication.AcceptedTicket
	if needsBarrier {
		for i, mc := range comps {
			if mc.durable && members[i].Spare.Valid() {
				barrierMemberIdx = i
				break
			}
		}
		if barrierMemberIdx < 0 {
			var prefix *rootpublication.Coordinator
			var reserveErr error
			prefix, _, reserveErr = tdb.backend.PrivateCOWAcceptedPrefix(tdb.txnOwner)
			if reserveErr == nil {
				reservedBarrier, reserveErr = prefix.ReserveAccepted(false)
			}
			if reserveErr != nil {
				if reserveErr == rootpublication.ErrAcceptedCapacity {
					reserveErr = memtable.ErrCOWCapacity
				}
				returned = true
				return 0, unlockFn, reserveErr
			}
		}
	}
	defer func() {
		if reservedBarrier.Valid() {
			if cancelErr := reservedBarrier.CancelAccepted(); cancelErr != nil {
				err = errors.Join(err, cancelErr)
			}
			reservedBarrier = rootpublication.AcceptedTicket{}
		}
	}()

	useVectored := acquireGuard != nil && len(members) >= 2 && members[0].Intent != nil && members[0].SharesGuard
	if useVectored {
		durableHomogeneous := comps[0].durable
		for i := 1; i < len(members); i++ {
			if members[i].Intent == nil || !members[i].SharesGuard || comps[i].durable != durableHomogeneous {
				useVectored = false
				break
			}
		}
	}
	if useVectored {
		sharedGuard, acqErr := acquireGuard()
		if acqErr != nil {
			returned = true
			return 0, unlockFn, acqErr
		}
		if guardErr := sharedGuard.ValidateDBV1(tdb.backend); guardErr != nil {
			returned = true
			return 0, unlockFn, guardErr
		}
		var stackIntents [32]*backenddb.CommandWALIntent
		var intents []*backenddb.CommandWALIntent
		if len(members) <= len(stackIntents) {
			intents = stackIntents[:len(members)]
		} else {
			intents = make([]*backenddb.CommandWALIntent, len(members))
		}
		for i := range members {
			intents[i] = members[i].Intent
		}
		// registerPublicCommandWALNativeWave executes on the public DB bridge, so
		// hasBridge is always true (matching cow_native_semantic.go:1097); passing
		// anyDurable here would falsely force ErrCommandWaveFallback on every
		// all-relaxed wave.
		lsnRange, waveAssigned, waveErr := sharedGuard.AppendNativeWaveParticipants(intents, true, false)
		pendingRangeRecorded := false
		recordPendingRange := func(firstLSN, lastLSN uint64) {
			if pendingRangeRecorded {
				return
			}
			pendingRangeRecorded = true
			tdb.recordPublicCommandWALPendingLSNRange(firstLSN, lastLSN)
		}
		if waveAssigned > 0 && lsnRange.First != 0 {
			defer func() {
				if returned {
					return
				}
				// RecordAssigned panicked (or exited via runtime.Goexit) after WAL
				// LSNs were already assigned: fail closed while public gates are
				// still held, without re-entering RecordAssigned or swallowing panic.
				lastAssigned := lsnRange.First + uint64(waveAssigned) - 1
				recordPendingRange(lsnRange.First, lastAssigned)
				for i := 0; i < waveAssigned && i < len(members); i++ {
					mc := comps[i]
					mc.registered = true
					mc.registration.assignedLSN = lsnRange.First + uint64(i)
				}
				for i := range comps {
					comps[i].withdrawIntent()
				}
				poisonGroup(backenddb.ErrCommandWALRejected)
				_ = cancelRemainingSpares()
			}()
		}
		if errors.Is(waveErr, commitlog.ErrCommandWaveFallback) && waveAssigned == 0 {
			// Pre-LSN fallback (cipher, segment boundary, compression, external
			// deps, mixed hooks, or pool): drop into the sequential AppendFrame
			// loop below with every caller-supplied Spare ticket intact.
		} else if waveErr != nil {
			if waveAssigned > 0 && lsnRange.First != 0 {
				lastAssigned := lsnRange.First + uint64(waveAssigned) - 1
				recordPendingRange(lsnRange.First, lastAssigned)
				for i := 0; i < waveAssigned && i < len(members); i++ {
					lsn := lsnRange.First + uint64(i)
					mc := comps[i]
					mc.registered = true
					mc.registration.assignedLSN = lsn
					if fn := members[i].RecordAssigned; fn != nil {
						if rerr := fn(backenddb.CommandWALLSNRange{First: lsn, Last: lsn}, waveErr); rerr != nil {
							waveErr = errors.Join(waveErr, rerr)
						}
					}
				}
				for i := range comps {
					comps[i].withdrawIntent()
				}
				poisonGroup(waveErr)
				waveErr = errors.Join(waveErr, cancelRemainingSpares())
			}
			returned = true
			return waveAssigned, unlockFn, waveErr
		} else if waveAssigned != len(members) || lsnRange.First == 0 || lsnRange.Last != lsnRange.First+uint64(len(members))-1 {
			failErr := backenddb.ErrCommandWALRejected
			if waveAssigned > 0 && lsnRange.First != 0 {
				lastAssigned := lsnRange.First + uint64(waveAssigned) - 1
				recordPendingRange(lsnRange.First, lastAssigned)
				for i := 0; i < waveAssigned && i < len(members); i++ {
					lsn := lsnRange.First + uint64(i)
					mc := comps[i]
					mc.registered = true
					mc.registration.assignedLSN = lsn
					if fn := members[i].RecordAssigned; fn != nil {
						if rerr := fn(backenddb.CommandWALLSNRange{First: lsn, Last: lsn}, failErr); rerr != nil {
							failErr = errors.Join(failErr, rerr)
						}
					}
				}
				for i := range comps {
					comps[i].withdrawIntent()
				}
				poisonGroup(failErr)
				failErr = errors.Join(failErr, cancelRemainingSpares())
			}
			returned = true
			return waveAssigned, unlockFn, failErr
		} else {
			recordPendingRange(lsnRange.First, lsnRange.Last)
			var recordErr error
			for i := range members {
				if fn := members[i].RecordAssigned; fn != nil {
					lsn := lsnRange.First + uint64(i)
					if rerr := fn(backenddb.CommandWALLSNRange{First: lsn, Last: lsn}, nil); rerr != nil {
						recordErr = errors.Join(recordErr, rerr)
					}
				}
			}
			if recordErr != nil {
				for i := range members {
					mc := comps[i]
					mc.registered = true
					mc.registration.assignedLSN = lsnRange.First + uint64(i)
					mc.withdrawIntent()
				}
				poisonGroup(recordErr)
				recordErr = errors.Join(recordErr, cancelRemainingSpares())
				returned = true
				return len(members), unlockFn, recordErr
			}
			var waveBarrier rootpublication.AcceptedTicket
			if needsBarrier {
				if barrierMemberIdx >= 0 {
					waveBarrier = members[barrierMemberIdx].Spare
				} else if reservedBarrier.Valid() {
					waveBarrier = reservedBarrier
				}
			}
			firstTicket, firstLeader, regErr := group.registerCollectedWave(comps, true, waveBarrier)
			if regErr != nil {
				for i := range members {
					mc := comps[i]
					mc.registered = true
					mc.registration.assignedLSN = lsnRange.First + uint64(i)
					mc.withdrawIntent()
				}
				poisonGroup(regErr)
				regErr = errors.Join(regErr, cancelRemainingSpares())
				returned = true
				return len(members), unlockFn, regErr
			}
			if waveBarrier.Valid() {
				if barrierMemberIdx >= 0 {
					members[barrierMemberIdx].Spare = rootpublication.AcceptedTicket{}
				} else {
					reservedBarrier = rootpublication.AcceptedTicket{}
				}
			}
			for i := range members {
				mc := comps[i]
				mc.registered = true
				mc.registration = publicCommandWALRegistration{
					publicCommandWALPublication: publicCommandWALPublication{ticket: firstTicket + uint64(i)},
					assignedLSN:                 lsnRange.First + uint64(i),
					leader:                      i == 0 && firstLeader,
					awaiting:                    true,
					observeWait:                 true,
					durable:                     mc.durable,
					alreadyInstalled:            true,
				}
				mc.withdrawIntent()
			}
			if cancelErr := cancelRemainingSpares(); cancelErr != nil {
				poisonGroup(cancelErr)
				returned = true
				return len(members), unlockFn, cancelErr
			}
			returned = true
			return len(members), unlockFn, nil
		}
	}

	barrierConsumed := false
	for i := range members {
		mc := comps[i]
		mc.registered = true
		lsn, appendErr := members[i].AppendFrame(false)
		if lsn != 0 {
			tdb.recordPublicCommandWALPendingLSN(lsn)
		}
		if appendErr != nil {
			mc.registration.assignedLSN = lsn
			mc.withdrawIntent()
			if lsn != 0 {
				assignedCount = i + 1
			}
			if assignedCount > 0 {
				poisonGroup(appendErr)
				appendErr = errors.Join(appendErr, cancelRemainingSpares())
			}
			returned = true
			return assignedCount, unlockFn, appendErr
		}
		if lsn == 0 {
			mc.withdrawIntent()
			failErr := backenddb.ErrCommandWALRejected
			if assignedCount > 0 {
				poisonGroup(failErr)
				failErr = errors.Join(failErr, cancelRemainingSpares())
			}
			returned = true
			return assignedCount, unlockFn, failErr
		}
		var memberBarrier rootpublication.AcceptedTicket
		if mc.durable && needsBarrier && !barrierConsumed {
			if barrierMemberIdx >= 0 {
				memberBarrier = members[barrierMemberIdx].Spare
			} else if reservedBarrier.Valid() {
				memberBarrier = reservedBarrier
			}
		}
		ticket, leader, regErr := group.registerCollected(mc.bytes, mc.durable, false, false, true, memberBarrier)
		if regErr != nil {
			mc.registration.assignedLSN = lsn
			mc.withdrawIntent()
			assignedCount = i + 1
			poisonGroup(regErr)
			regErr = errors.Join(regErr, cancelRemainingSpares())
			returned = true
			return assignedCount, unlockFn, regErr
		}
		if memberBarrier.Valid() {
			barrierConsumed = true
			if barrierMemberIdx >= 0 {
				members[barrierMemberIdx].Spare = rootpublication.AcceptedTicket{}
			} else {
				reservedBarrier = rootpublication.AcceptedTicket{}
			}
		}
		mc.registration = publicCommandWALRegistration{
			publicCommandWALPublication: publicCommandWALPublication{ticket: ticket},
			assignedLSN:                 lsn,
			leader:                      leader,
			awaiting:                    true,
			observeWait:                 true,
			durable:                     mc.durable,
			alreadyInstalled:            true,
		}
		mc.withdrawIntent()
		assignedCount = i + 1
	}
	if cancelErr := cancelRemainingSpares(); cancelErr != nil {
		poisonGroup(cancelErr)
		returned = true
		return assignedCount, unlockFn, cancelErr
	}
	returned = true
	return assignedCount, unlockFn, nil
}

func (tdb *DB) awaitPublicCommandWAL(publication publicCommandWALRegistration, groupCommitWait *time.Duration, groupWaitObserved *bool) (publicCommandWALPublication, error) {
	if !publication.awaiting {
		return publication.publicCommandWALPublication, nil
	}
	if publication.observeWait {
		if groupWaitObserved != nil {
			*groupWaitObserved = true
		}
		if hook := tdb.commandWALGroupCommit.testAfterRegister; hook != nil {
			hook(publication.ticket, publication.durable)
		}
	}
	waitStart := time.Now()
	ticket, _, err := tdb.commandWALGroupCommit.awaitRegisteredSince(tdb, publication.ticket, publication.leader, false, publication.alreadyInstalled, publication.observeWait, waitStart)
	if groupCommitWait != nil && publication.observeWait {
		*groupCommitWait += time.Since(waitStart)
	}
	publication.ticket = ticket
	publication.awaiting = false
	return publication.publicCommandWALPublication, err
}

func (tdb *DB) beginFastRelaxedPublicCommandWALPublication() bool {
	if tdb == nil {
		return false
	}
	tdb.commandWALPublicOperationGate.RLock()
	group := &tdb.commandWALGroupCommit
	group.mu.Lock()
	idle := group.fastRelaxedPublicationIdleLocked()
	group.mu.Unlock()
	if !idle {
		tdb.commandWALPublicOperationGate.RUnlock()
	}
	return idle
}

func (group *publicCommandWALGroupCommit) fastRelaxedPublicationIdleLocked() bool {
	if group == nil || group.terminalErr != nil || group.durableIntents.Load() != 0 ||
		group.leaderActive || group.pendingCount != 0 {
		return false
	}
	if group.cond.L == nil {
		return group.nextTicket == 0 && group.completedTicket == 0 && group.publishTicket == 0
	}
	return group.completedTicket == group.nextTicket && group.publishTicket == group.nextTicket+1
}

// This only selects the representation and immediate epoch. Physical sync
// always belongs to the common captured-prefix leader, outside append gates.
func (group *publicCommandWALGroupCommit) idleDurableCaptureEligibleLocked() bool {
	if group.terminalErr != nil || group.durableIntents.Load() != 1 || group.leaderActive || group.pendingCount != 0 {
		return false
	}
	if (group.delay != 0 && group.delay != defaultPublicCommandWALGroupDelay) ||
		(group.maxCommits != 0 && group.maxCommits != defaultPublicCommandWALGroupMaxCommits) ||
		(group.maxBytes != 0 && group.maxBytes != defaultPublicCommandWALGroupMaxBytes) ||
		group.testBeforeSync != nil || group.testAfterRegister != nil || group.testAfterWait != nil || group.testBeforeLeaderWait != nil {
		return false
	}
	if group.cond.L == nil {
		return group.nextTicket == 0 && group.completedTicket == 0 && group.publishTicket == 0
	}
	return group.completedTicket == group.nextTicket && group.publishTicket == group.nextTicket+1
}

func (group *publicCommandWALGroupCommit) register(bytes int, durable, force bool) (ticket uint64, leader bool, err error) {
	return group.registerCollected(bytes, durable, force, false, false, rootpublication.AcceptedTicket{})
}

func (group *publicCommandWALGroupCommit) registerCollected(bytes int, durable, force, collectionSealed, alreadyInstalled bool, barrier rootpublication.AcceptedTicket) (ticket uint64, leader bool, err error) {
	if group == nil {
		return 0, false, ErrClosed
	}
	if bytes < 0 {
		bytes = 0
	}
	group.mu.Lock()
	defer group.mu.Unlock()
	group.initLocked()
	if group.terminalErr != nil {
		return 0, false, group.terminalErr
	}
	ticket, err = group.allocateTicketLocked()
	if err != nil {
		return 0, false, err
	}
	if !alreadyInstalled {
		group.serializedHighWater = ticket
	}
	if !durable && !group.leaderActive && group.pendingCount == 0 {
		group.bypassRelaxedNoGroup.Add(1)
		group.setCompletedTicketLocked(ticket)
		if alreadyInstalled && group.publishTicket > group.serializedHighWater && group.testAfterWait == nil && group.publishTicket == ticket {
			group.setPublishTicketLocked(ticket + 1)
		}
		group.cond.Broadcast()
		return ticket, false, nil
	}
	group.initWakeLocked()
	var now time.Time
	if group.pendingCount == 0 {
		now = time.Now()
		group.pendingFirstTicket = ticket
		group.pendingDeadline = now.Add(group.arrivalDelayLocked())
		group.pendingQueuedBehindLeader = group.leaderActive
	}
	group.pendingCount++
	group.pendingSealed = group.pendingSealed || collectionSealed
	if durable && !force {
		group.pendingCommits++
		if now.IsZero() {
			now = time.Now()
		}
		group.pendingLastJoin = now
		if group.bulkDurableIntents.Load() > 0 && bytes >= defaultPublicCommandWALGroupBulkCohortMinBytes {
			group.pendingBulkCohort = true
		}
		if barrier.Valid() {
			group.pendingBarrier = barrier
		}
	} else if force {
		group.pendingForceTickets = append(group.pendingForceTickets, ticket)
	}
	group.pendingBytes += bytes
	// Do not reserve the driver for a registration: native callers may
	// complete handles in a different order than they were submitted. The
	// first waiter claims the pending epoch under group.mu instead. The
	// returned hint identifies the first pending registration for singleton
	// bookkeeping and follower statistics; it does not grant leadership.
	leader = durable && !group.leaderActive && group.pendingCount == 1
	if !leader {
		group.followers.Add(1)
	}
	switch {
	case force:
		group.forced.Add(1)
		group.triggerLocked(&group.triggerExplicit)
	case collectionSealed:
		group.triggerLocked(&group.triggerSealed)
	case group.pendingCount >= group.maxCommits:
		group.triggerLocked(&group.triggerCommits)
	case group.pendingBytes >= group.maxBytes:
		group.triggerLocked(&group.triggerBytes)
	}
	return ticket, leader, nil
}

// registerCollectedWave allocates contiguous tickets for all members of a
// vectored native wave under ONE group.mu.Lock() acquisition, adopting at most
// one pre-reserved barrier spare into group.pendingBarrier.
func (group *publicCommandWALGroupCommit) registerCollectedWave(
	comps []*nativePublicCommandWALCompletion,
	alreadyInstalled bool,
	barrier rootpublication.AcceptedTicket,
) (firstTicket uint64, firstLeader bool, err error) {
	if group == nil || len(comps) == 0 {
		return 0, false, ErrClosed
	}
	group.mu.Lock()
	defer group.mu.Unlock()
	group.initLocked()
	if group.terminalErr != nil {
		return 0, false, group.terminalErr
	}
	limit := publicCommandWALFastRelaxedAppendedTicket - 1
	if group.nextTicket >= limit || uint64(len(comps)) > limit-group.nextTicket {
		group.setTerminalErrLocked(fmt.Errorf("treedb: command wal publication ticket space exhausted"))
		return 0, false, group.terminalErr
	}
	firstTicket = group.nextTicket + 1
	lastTicket := group.nextTicket + uint64(len(comps))
	group.nextTicket = lastTicket
	group.nextTicketAtomic.Store(lastTicket)
	if !alreadyInstalled {
		group.serializedHighWater = lastTicket
	}
	anyDurable := false
	durableCount := 0
	totalBytes := 0
	bulkCohort := false
	bulkActive := group.bulkDurableIntents.Load() > 0
	for _, mc := range comps {
		b := mc.bytes
		if b < 0 {
			b = 0
		}
		totalBytes += b
		if mc.durable {
			anyDurable = true
			durableCount++
			if bulkActive && b >= defaultPublicCommandWALGroupBulkCohortMinBytes {
				bulkCohort = true
			}
		}
	}
	if !anyDurable && !group.leaderActive && group.pendingCount == 0 {
		group.bypassRelaxedNoGroup.Add(uint64(len(comps)))
		group.setCompletedTicketLocked(lastTicket)
		if alreadyInstalled && group.publishTicket > group.serializedHighWater && group.testAfterWait == nil && group.publishTicket == firstTicket {
			group.setPublishTicketLocked(lastTicket + 1)
		}
		group.cond.Broadcast()
		return firstTicket, false, nil
	}
	group.initWakeLocked()
	var now time.Time
	if group.pendingCount == 0 {
		now = time.Now()
		group.pendingFirstTicket = firstTicket
		group.pendingDeadline = now.Add(group.arrivalDelayLocked())
		group.pendingQueuedBehindLeader = group.leaderActive
	}
	firstLeader = comps[0].durable && !group.leaderActive && group.pendingCount == 0
	followers := uint64(len(comps))
	if firstLeader {
		followers--
	}
	if followers > 0 {
		group.followers.Add(followers)
	}
	group.pendingCount += len(comps)
	// A multi-member vectored native wave already completed its upstream
	// flat-combiner collection window. Seal the WAL epoch immediately once
	// either no other durable writers are currently announced in flight or
	// the epoch already holds a substantial coalesced cohort (>= 6 commits
	// or >= 256 KiB), so full waves avoid a redundant peerWaitLoop without
	// firing tiny 2-5 member fdatasync storms that starve checkpoints.
	otherInFlight := int(group.durableIntents.Load()) - durableCount
	collectionSealed := durableCount > 0 && len(comps) >= 2 &&
		(otherInFlight <= 0 || group.pendingCommits+durableCount >= 6 || group.pendingBytes+totalBytes >= 256<<10)
	group.pendingSealed = group.pendingSealed || collectionSealed
	if durableCount > 0 {
		group.pendingCommits += durableCount
		if now.IsZero() {
			now = time.Now()
		}
		group.pendingLastJoin = now
		if bulkCohort {
			group.pendingBulkCohort = true
		}
		if barrier.Valid() {
			group.pendingBarrier = barrier
		}
	}
	group.pendingBytes += totalBytes
	switch {
	case collectionSealed:
		group.triggerLocked(&group.triggerSealed)
	case group.pendingCount >= group.maxCommits:
		group.triggerLocked(&group.triggerCommits)
	case group.pendingBytes >= group.maxBytes:
		group.triggerLocked(&group.triggerBytes)
	}
	return firstTicket, firstLeader, nil
}

func (group *publicCommandWALGroupCommit) allocateTicketLocked() (uint64, error) {
	if group.terminalErr != nil {
		return 0, group.terminalErr
	}
	if group.nextTicket == publicCommandWALFastRelaxedAppendedTicket-1 {
		group.setTerminalErrLocked(fmt.Errorf("treedb: command wal publication ticket space exhausted"))
		return 0, group.terminalErr
	}
	group.nextTicket++
	group.nextTicketAtomic.Store(group.nextTicket)
	return group.nextTicket, nil
}

func (group *publicCommandWALGroupCommit) wakeTicketWaitersLocked() {
	if len(group.ticketWaiters) == 0 {
		return
	}
	for w := range group.ticketWaiters {
		if group.terminalErr != nil || group.completedTicket >= w.ticket {
			delete(group.ticketWaiters, w)
			close(w.done)
		}
	}
}

func (group *publicCommandWALGroupCommit) setCompletedTicketLocked(v uint64) {
	group.completedTicket = v
	group.completedTicketAtomic.Store(v)
	group.wakeTicketWaitersLocked()
}

func (group *publicCommandWALGroupCommit) currentTicket() uint64 {
	if group == nil {
		return 0
	}
	return group.nextTicketAtomic.Load()
}

// awaitTicketDurable blocks outside caller locks until ticket has completed
// durable WAL sync or the group enters a terminal error state. It never forces
// a sync or mutates publishTicket.
func (group *publicCommandWALGroupCommit) awaitTicketDurable(ticket uint64) error {
	return group.awaitTicketDurableContext(context.Background(), ticket)
}

// awaitTicketDurableContext blocks outside caller locks until ticket has
// completed durable WAL sync, the group enters a terminal error state, or ctx
// is canceled. It never forces a sync or mutates publishTicket. Cancellable
// waiters register a private channel so cancellation wakes only the canceled
// waiter without broadcasting on the shared group condition variable.
func (group *publicCommandWALGroupCommit) awaitTicketDurableContext(ctx context.Context, ticket uint64) error {
	if group == nil || ticket == 0 {
		return nil
	}
	if group.completedTicketAtomic.Load() >= ticket && !group.hasTerminalErr.Load() {
		return nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	group.mu.Lock()
	if group.completedTicket >= ticket || group.terminalErr != nil {
		err := group.terminalErr
		group.mu.Unlock()
		return err
	}
	if group.cond.L == nil {
		group.mu.Unlock()
		return nil
	}
	if ctx == nil || ctx.Done() == nil {
		for group.completedTicket < ticket && group.terminalErr == nil {
			if group.cond.L == nil {
				group.mu.Unlock()
				return nil
			}
			group.cond.Wait()
		}
		err := group.terminalErr
		group.mu.Unlock()
		return err
	}
	waiter := &publicCommandWALTicketWaiter{
		ticket: ticket,
		done:   make(chan struct{}),
	}
	if group.ticketWaiters == nil {
		group.ticketWaiters = make(map[*publicCommandWALTicketWaiter]struct{})
	}
	group.ticketWaiters[waiter] = struct{}{}
	group.mu.Unlock()

	select {
	case <-waiter.done:
		group.mu.Lock()
		err := group.terminalErr
		group.mu.Unlock()
		return err
	case <-ctx.Done():
		group.mu.Lock()
		if _, pending := group.ticketWaiters[waiter]; pending {
			delete(group.ticketWaiters, waiter)
			group.mu.Unlock()
			return ctx.Err()
		}
		// Already woken by durability completion or terminal error.
		err := group.terminalErr
		group.mu.Unlock()
		return err
	}
}

func (group *publicCommandWALGroupCommit) awaitRegistered(tdb *DB, ticket uint64, leader, force, observeWait bool) (uint64, error) {
	if group == nil || tdb == nil || tdb.backend == nil || ticket == 0 {
		return 0, ErrClosed
	}
	ticket, _, err := group.awaitRegisteredSince(tdb, ticket, leader, force, false, observeWait, time.Now())
	return ticket, err
}

func (group *publicCommandWALGroupCommit) awaitRegisteredSince(tdb *DB, ticket uint64, _ bool, force, alreadyInstalled, observeWait bool, enqueued time.Time) (uint64, time.Duration, error) {
	// Leadership is claimed by a waiter, never reserved for a handle at
	// registration. This permits an earlier handle to drive a later pending
	// epoch when completions are consumed in submission order.
	group.mu.Lock()
	for (group.completedTicket < ticket || group.publishTicket < ticket || (!alreadyInstalled && group.publishTicket != ticket)) && group.terminalErr == nil {
		if !group.leaderActive && group.pendingCount != 0 && group.completedTicket < ticket {
			group.leaderActive = true
			group.leaders.Add(1)
			group.mu.Unlock()
			group.runLeader(tdb)
			group.mu.Lock()
			continue
		}
		group.cond.Wait()
	}
	err, retryableCompletion := group.retryableErrors[ticket]
	if retryableCompletion {
		delete(group.retryableErrors, ticket)
	} else {
		err = group.terminalErr
	}
	hook := group.testAfterWait
	if force && group.terminalErr == nil {
		group.setPublishTicketLocked(group.publishTicket + 1)
		group.cond.Broadcast()
	}
	group.mu.Unlock()
	if hook != nil {
		hook(ticket)
	}
	var elapsed time.Duration
	if observeWait {
		elapsed = group.observeWaitSince(enqueued)
	}
	if err != nil {
		return 0, elapsed, err
	}
	return ticket, elapsed, nil
}

// One sample feeds both coordinator counters and the enclosing request phase.
// The interval includes capture, physical sync, publication readiness and hooks.
func (group *publicCommandWALGroupCommit) observeWaitSince(enqueued time.Time) time.Duration {
	elapsed := time.Since(enqueued)
	waitNs := uint64(elapsed.Nanoseconds())
	group.waitNsTotal.Add(waitNs)
	publicCommandWALGroupAtomicMax(&group.waitNsMax, waitNs)
	return elapsed
}

func (group *publicCommandWALGroupCommit) initLocked() {
	group.initPublicationLocked()
	if group.delay <= 0 {
		group.delay = defaultPublicCommandWALGroupDelay
	}
	if group.maxCommits <= 0 {
		group.maxCommits = defaultPublicCommandWALGroupMaxCommits
	}
	if group.maxBytes <= 0 {
		group.maxBytes = defaultPublicCommandWALGroupMaxBytes
	}
}

func (group *publicCommandWALGroupCommit) setPublishTicketLocked(v uint64) {
	group.publishTicket = v
	group.publishTicketAtomic.Store(v)
}

func (group *publicCommandWALGroupCommit) initPublicationLocked() {
	if group.cond.L == nil {
		group.cond.L = &group.mu
		group.setPublishTicketLocked(1)
	}
}

func (group *publicCommandWALGroupCommit) initWakeLocked() {
	if group.wake == nil {
		group.wake = make(chan struct{}, 1)
	}
}

func (tdb *DB) closePublicCommandWALGroupCommit() {
	if tdb == nil {
		return
	}
	group := &tdb.commandWALGroupCommit
	group.mu.Lock()
	for group.leaderActive {
		// A leader may retain the shared timer and wake channel outside
		// group.mu. Wake it and keep those resources alive until it reports
		// completion, so teardown cannot strand its select.
		select {
		case group.wake <- struct{}{}:
		default:
		}
		group.cond.Wait()
	}
	group.mu.Unlock()
	tdb.commandWALPublicOperationGate.Lock()
	defer tdb.commandWALPublicOperationGate.Unlock()
	group.mu.Lock()
	if group.timer != nil {
		if !group.timer.Stop() {
			select {
			case <-group.timer.C:
			default:
			}
		}
		group.timer = nil
	}
	group.wake = nil
	// Cached Close has already returned any unassigned reservation through
	// the original FIFO. Drop this reference after its owner shuts down.
	group.pendingBarrier = rootpublication.AcceptedTicket{}
	group.mu.Unlock()
}

func (group *publicCommandWALGroupCommit) cancelPendingBarrierLocked() error {
	ticket := group.pendingBarrier
	group.pendingBarrier = rootpublication.AcceptedTicket{}
	return ticket.CancelAccepted()
}

func (group *publicCommandWALGroupCommit) setTerminalErrLocked(err error) {
	if cancelErr := group.cancelPendingBarrierLocked(); cancelErr != nil {
		err = errors.Join(err, cancelErr)
	}
	group.terminalErr = err
	if err != nil {
		// Store before any subsequent setCompletedTicketLocked so lock-free
		// fast-path readers checking completedTicketAtomic then hasTerminalErr
		// cannot miss a terminal sync error.
		group.hasTerminalErr.Store(true)
		group.wakeTicketWaitersLocked()
	}
}

func (tdb *DB) finishPublicCommandWALGroupPublication(publication publicCommandWALPublication, publishErr error) {
	if tdb == nil {
		return
	}
	switch publication.ticket {
	case publicCommandWALFastRelaxedTicket:
		tdb.commandWALPublicOperationGate.RUnlock()
		return
	case publicCommandWALCombinerSharedFastRelaxedTicket:
		// The combiner wave owns and releases commandWALPublicOperationGate.RLock() once.
		return
	case publicCommandWALFastRelaxedAppendedTicket, publicCommandWALCombinerSharedFastRelaxedAppendedTicket:
		if publishErr != nil {
			if tdb.backend != nil {
				tdb.backend.MarkCommandWALRecoveryRequired()
			}
			group := &tdb.commandWALGroupCommit
			group.mu.Lock()
			if group.terminalErr == nil {
				group.errors.Add(1)
				group.setTerminalErrLocked(publishErr)
				group.cond.Broadcast()
			}
			group.mu.Unlock()
		}
		if publication.ticket == publicCommandWALFastRelaxedAppendedTicket {
			tdb.commandWALPublicOperationGate.RUnlock()
		}
		return
	}
	ticket := publication.ticket
	if ticket == 0 {
		return
	}
	group := &tdb.commandWALGroupCommit
	if publishErr == nil && group.publishTicketAtomic.Load() > ticket {
		return
	}
	if publishErr != nil && tdb.backend != nil {
		tdb.backend.MarkCommandWALRecoveryRequired()
	}
	group.mu.Lock()
	if group.terminalErr != nil {
		group.mu.Unlock()
		return
	}
	if publishErr != nil {
		group.errors.Add(1)
		group.setTerminalErrLocked(publishErr)
		group.setCompletedTicketLocked(group.nextTicket)
		group.pendingFirstTicket = 0
		group.pendingCount = 0
		group.pendingDeadline = time.Time{}
		group.pendingLastJoin = time.Time{}
		group.pendingQueuedBehindLeader = false
		group.pendingBulkCohort = false
		group.pendingSealed = false
		group.pendingCommits = 0
		group.pendingBytes = 0
		group.pendingForceTickets = group.pendingForceTickets[:0]
		group.pendingTriggered = false
		group.cond.Broadcast()
	} else if group.publishTicket == ticket {
		group.setPublishTicketLocked(group.publishTicket + 1)
		group.cond.Broadcast()
	}
	group.mu.Unlock()
}

func (group *publicCommandWALGroupCommit) triggerLocked(counter *atomic.Uint64) {
	if group.pendingTriggered {
		return
	}
	group.pendingTriggered = true
	counter.Add(1)
	select {
	case group.wake <- struct{}{}:
	default:
	}
}

// publicCommandWALCapturedGroup is the active leader's stack-local epoch,
// detached from the one pending ledger. Its capture uses group-owned storage.
type publicCommandWALCapturedGroup struct {
	count, commits          int
	firstTicket, lastTicket uint64
	forceTickets            []uint64
	target                  *backenddb.CommandWALCapturedPrefix
	barrierTicket           rootpublication.AcceptedTicket
	barrier                 backenddb.CommandWALBarrierResult
	err                     error
}

func (group *publicCommandWALGroupCommit) bulkPeerWaitActiveLocked() bool {
	hasPeerOverride := group.peerDelay > 0 || group.peerMaxDelay > 0
	hasBulkOverride := group.bulkPeerMinBytes > 0 || group.bulkPeerDelay > 0 || group.bulkPeerMaxDelay > 0
	if hasPeerOverride && !hasBulkOverride {
		return false
	}
	if group.pendingBulkCohort {
		return true
	}
	bulkMinBytes := group.bulkPeerMinBytes
	if bulkMinBytes <= 0 {
		bulkMinBytes = defaultPublicCommandWALGroupBulkMinBytes
		if group.pendingBytes < bulkMinBytes {
			return false
		}
		if group.pendingCount > 1 && group.pendingBytes/group.pendingCount < defaultPublicCommandWALGroupBulkCohortMinBytes {
			return false
		}
		return true
	}
	return group.pendingBytes >= bulkMinBytes
}

func clampPublicCommandWALDuration(d, minD, maxD time.Duration) time.Duration {
	if d < minD {
		return minD
	}
	if d > maxD {
		return maxD
	}
	return d
}

// recordFsyncLatency updates the lock-free EWMA of physical WAL sync duration
// (alpha = 1/8) outside group.mu, clamping single-sample outlier spikes to
// max(prev*2, defaultPublicCommandWALGroupPeerMinDelay) so isolated checkpoint
// or rotation pauses cannot latch peer wait limits into multi-millisecond stalls.
func (group *publicCommandWALGroupCommit) recordFsyncLatency(d time.Duration) {
	var sample uint64
	if d > 0 {
		sample = uint64(d.Nanoseconds())
	}
	if sample == 0 {
		sample = 1
	}
	group.syncNsTotal.Add(sample)
	minCap := uint64(defaultPublicCommandWALGroupPeerMinDelay.Nanoseconds())
	for {
		prev := group.fsyncEWMANs.Load()
		var next uint64
		if prev == 0 {
			next = sample
		} else {
			ewmaSample := sample
			maxSample := prev * 2
			if maxSample < prev || maxSample < minCap {
				if maxSample < prev {
					maxSample = sample
				} else {
					maxSample = minCap
				}
			}
			if ewmaSample > maxSample {
				ewmaSample = maxSample
			}
			next = (prev*7 + ewmaSample) / 8
			if next == 0 {
				next = 1
			}
		}
		if group.fsyncEWMANs.CompareAndSwap(prev, next) {
			return
		}
	}
}

// arrivalDelayLocked returns the deliberate arrival collection window for
// waiting on unannounced concurrent writers. Explicit caller/test delay
// overrides and hooks are preserved verbatim; lone c=1 arrivals use the
// minimal arrival floor, and concurrent arrivals scale measured fsync EWMA
// within [25us, 200us].
func (group *publicCommandWALGroupCommit) arrivalDelayLocked() time.Duration {
	if group.delay != defaultPublicCommandWALGroupDelay ||
		group.testBeforeSync != nil || group.testBeforeLeaderWait != nil {
		return group.delay
	}
	activePeers := int(group.durableIntents.Load()) + group.pendingCount
	if activePeers <= 1 {
		return defaultPublicCommandWALGroupArrivalMinDelay
	}
	ewma := group.fsyncEWMANs.Load()
	if ewma == 0 {
		return group.delay
	}
	var adaptive time.Duration
	if activePeers >= 4 {
		adaptive = time.Duration(ewma / 3)
	} else {
		adaptive = time.Duration(ewma / 4)
	}
	return clampPublicCommandWALDuration(adaptive, defaultPublicCommandWALGroupArrivalMinDelay, defaultPublicCommandWALGroupDelay)
}

func (group *publicCommandWALGroupCommit) peerWaitLimitsLocked() (peerDelay, peerMaxDelay time.Duration) {
	if group.bulkPeerWaitActiveLocked() {
		peerDelay = group.bulkPeerDelay
		if peerDelay <= 0 {
			peerDelay = defaultPublicCommandWALGroupBulkPeerDelay
		}
		peerMaxDelay = group.bulkPeerMaxDelay
		if peerMaxDelay <= 0 {
			peerMaxDelay = defaultPublicCommandWALGroupBulkPeerMaxDelay
			if extraPeers := int(group.durableIntents.Load()) + group.pendingCount - 2; extraPeers > 0 {
				extra := time.Duration(extraPeers) * defaultPublicCommandWALGroupBulkPeerPerPeerDelay
				if peerMaxDelay+extra > defaultPublicCommandWALGroupBulkPeerAdaptiveMaxDelay {
					peerMaxDelay = defaultPublicCommandWALGroupBulkPeerAdaptiveMaxDelay
				} else {
					peerMaxDelay += extra
				}
			}
		}
		if peerMaxDelay < peerDelay {
			peerMaxDelay = peerDelay
		}
		return peerDelay, peerMaxDelay
	}
	if group.peerDelay <= 0 && group.peerMaxDelay <= 0 {
		if ewma := group.fsyncEWMANs.Load(); ewma > 0 {
			// Scale announced COW producer preparation wait with physical fsync
			// latency while keeping a low NVMe-friendly floor (125us / 400us) so
			// concurrent COW cohorts still coalesce without 500us-6ms stalls on
			// fast local NVMe.
			peerDelay = clampPublicCommandWALDuration(
				time.Duration(ewma),
				defaultPublicCommandWALGroupPeerMinDelay,
				defaultPublicCommandWALGroupPeerDelay,
			)
			peerMaxDelay = clampPublicCommandWALDuration(
				time.Duration(ewma*2),
				defaultPublicCommandWALGroupPeerMaxMinDelay,
				defaultPublicCommandWALGroupPeerMaxDelay,
			)
			if peerMaxDelay < peerDelay {
				peerMaxDelay = peerDelay
			}
			return peerDelay, peerMaxDelay
		}
	}
	peerDelay = group.peerDelay
	if peerDelay <= 0 {
		peerDelay = defaultPublicCommandWALGroupPeerDelay
	}
	peerMaxDelay = group.peerMaxDelay
	if peerMaxDelay <= 0 {
		peerMaxDelay = defaultPublicCommandWALGroupPeerMaxDelay
	}
	if peerMaxDelay < peerDelay {
		peerMaxDelay = peerDelay
	}
	return peerDelay, peerMaxDelay
}

func stopAndDrainTimer(timer *time.Timer) {
	if timer == nil {
		return
	}
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
}

func (group *publicCommandWALGroupCommit) releaseDurableIntent() {
	if group.durableIntents.Add(-1) == 0 && group.leaderWaitingPeer.Load() {
		group.mu.Lock()
		if group.leaderWaitingPeer.Load() && group.durableIntents.Load() == 0 && group.wake != nil {
			select {
			case group.wake <- struct{}{}:
			default:
			}
		}
		group.mu.Unlock()
	}
}

func (group *publicCommandWALGroupCommit) runLeader(tdb *DB) {
	group.mu.Lock()
	group.initLocked()
	group.initWakeLocked()
	// An epoch containing only relaxed followers needs ordered completion,
	// not a collection delay or a new physical durability certificate.
	relaxedOnly := group.pendingCommits == 0 && len(group.pendingForceTickets) == 0
	immediate := relaxedOnly || group.pendingSealed || (group.pendingCount == 1 && group.pendingSingleton == group.nextTicket && group.durableIntents.Load() == 0)
	var delay time.Duration
	var waitingPeer bool
	var queuedGrace bool
	var observedCount int
	var observedBulk bool
	var waitStart time.Time
	if !immediate {
		delay = time.Until(group.pendingDeadline)
		if !group.pendingTriggered &&
			tdb.cached != nil && tdb.cached.COWMode() &&
			group.delay == defaultPublicCommandWALGroupDelay &&
			group.testBeforeSync == nil && group.testBeforeLeaderWait == nil &&
			group.pendingCount < group.maxCommits &&
			group.pendingBytes < group.maxBytes {
			if group.durableIntents.Load() > 0 {
				// In COW mode, concurrent durable producers announce themselves on
				// durableIntents before entering collection/COW serialization.
				// When peers are actively in flight, wait up to a bounded sliding
				// coalescing window (waking immediately once durableIntents drains
				// to 0) so staggered producers share one fdatasync instead of
				// fracturing into tiny waves when serial commit work exceeds the
				// 200us idle delay or a prior fdatasync expired pendingDeadline.
				observedBulk = group.bulkPeerWaitActiveLocked()
				peerDelay, peerMaxDelay := group.peerWaitLimitsLocked()
				if delay < peerDelay {
					delay = peerDelay
				}
				if delay > peerMaxDelay {
					delay = peerMaxDelay
				}
				waitingPeer = true
				observedCount = group.pendingCount
				waitStart = time.Now()
			} else if delay <= 0 &&
				group.pendingQueuedBehindLeader &&
				group.testAfterRegister == nil &&
				group.bulkPeerWaitActiveLocked() {
				// This bulk epoch registered while a prior physical sync was
				// running, so its initial 200us collection budget expired and
				// the prior wave's producers just woke up. Grant a brief grace
				// window so returning peers can re-enter and coalesce back into
				// one wave instead of permanently splitting out of phase. Solo
				// writers never register behind an active leader.
				observedBulk = true
				peerDelay, _ := group.peerWaitLimitsLocked()
				delay = group.bulkQueuedGraceDelay
				if delay <= 0 {
					delay = defaultPublicCommandWALGroupBulkQueuedGraceDelay
				}
				if peerDelay < delay {
					delay = peerDelay
				}
				waitingPeer = true
				queuedGrace = true
				observedCount = group.pendingCount
				waitStart = time.Now()
			}
		} else if delay <= 0 && group.pendingCount == 1 && !group.pendingTriggered &&
			tdb.cached != nil && tdb.cached.COWMode() &&
			group.durableIntents.Load() > 0 &&
			group.delay > 0 && group.delay <= 5*time.Millisecond {
			// In COW mode, the first producer installs its COW cut after
			// registering its WAL frame and before entering await. If that cut
			// install exceeds the 200us collection window while peer durable
			// producers are already announced on durableIntents, grant one real
			// coalescing window instead of flushing a size-1 group immediately.
			delay = group.delay
		}
		peerDrained := false
		if waitingPeer {
			group.leaderWaitingPeer.Store(true)
			if !queuedGrace && group.durableIntents.Load() == 0 {
				group.leaderWaitingPeer.Store(false)
				waitingPeer = false
				peerDrained = true
				delay = 0
			}
		}
		immediate = delay <= 0
		if immediate && !peerDrained && !group.pendingTriggered {
			// Collection can expire before this leader gets to wait. It is
			// still a timeout cut, without creating a timer or waiting again.
			group.triggerTimeout.Add(1)
		}
	}
	wake := group.wake
	timer := group.timer
	if !immediate {
		// Immediate cuts never use a timer. A previous collector consumes or
		// stops its timer before returning, so only a new collection needs to
		// create or reset it. Keep the first-registration deadline unchanged:
		// demand arriving before this decision can still require collection.
		if timer == nil {
			timer = time.NewTimer(delay)
			group.timer = timer
		} else {
			timer.Reset(delay)
		}
	}
	leaderWaitHook := group.testBeforeLeaderWait
	group.mu.Unlock()
	var batch publicCommandWALCapturedGroup
	returned := false
	defer func() {
		if waitingPeer {
			group.leaderWaitingPeer.Store(false)
		}
		if !returned {
			// A detached but unspent reservation is still the active leader's
			// responsibility if a capture hook unwinds before backend custody.
			_ = batch.barrierTicket.CancelAccepted()
			group.failPanickedLeader(tdb)
		}
	}()

	if leaderWaitHook != nil {
		leaderWaitHook()
	}
	// A sealed native aggregate has already spent its collection window upstream.
	// Generic successors spend only the remaining first-registration budget; prior
	// physical I/O never starts another full collection delay.
	if !immediate {
		if waitingPeer {
			// The timer is already armed. Charge from the same instant as
			// the sliding cap, including any scheduling gap before select.
		peerWaitLoop:
			for {
				select {
				case <-wake:
					stopAndDrainTimer(timer)
					break peerWaitLoop
				case <-timer.C:
					group.mu.Lock()
					select {
					case <-wake:
						group.leaderWaitingPeer.Store(false)
						waitingPeer = false
						group.mu.Unlock()
						break peerWaitLoop
					default:
					}
					if group.terminalErr == nil &&
						!group.pendingTriggered &&
						!group.pendingSealed &&
						group.pendingCount < group.maxCommits &&
						group.pendingBytes < group.maxBytes &&
						group.durableIntents.Load() > 0 {
						bulkActive := group.bulkPeerWaitActiveLocked()
						peerDelay, peerMaxDelay := group.peerWaitLimitsLocked()
						capDeadline := waitStart.Add(peerMaxDelay)
						var target time.Time
						if group.pendingCount > observedCount && !group.pendingLastJoin.IsZero() {
							target = group.pendingLastJoin.Add(peerDelay)
						}
						if queuedGrace || (bulkActive && !observedBulk) {
							bulkTarget := waitStart.Add(peerDelay)
							if target.IsZero() || bulkTarget.After(target) {
								target = bulkTarget
							}
						}
						queuedGrace = false
						if !target.IsZero() {
							if target.After(capDeadline) {
								target = capDeadline
							}
							if nextDelay := target.Sub(time.Now()); nextDelay > 0 {
								observedCount = group.pendingCount
								observedBulk = bulkActive
								timer.Reset(nextDelay)
								group.mu.Unlock()
								continue
							}
						}
					}
					if !group.pendingTriggered {
						group.triggerTimeout.Add(1)
					}
					group.leaderWaitingPeer.Store(false)
					waitingPeer = false
					group.mu.Unlock()
					break peerWaitLoop
				}
			}
			group.peerWaitNsTotal.Add(uint64(time.Since(waitStart).Nanoseconds()))
		} else {
			arrivalWaitBegan := time.Now()
			select {
			case <-timer.C:
				group.triggerTimeout.Add(1)
			case <-wake:
				stopAndDrainTimer(timer)
			}
			group.arrivalWaitNsTotal.Add(uint64(time.Since(arrivalWaitBegan).Nanoseconds()))
		}
	}
	if waitingPeer {
		group.leaderWaitingPeer.Store(false)
		waitingPeer = false
	}
	// Public append and ticket registration use the same outer mutex. Holding
	// it through capture binds the tickets to an exact complete WAL prefix.
	// The physical barrier runs after these gates release.
	func() {
		tdb.commandWALPublicOperationGate.Lock()
		defer tdb.commandWALPublicOperationGate.Unlock()
		tdb.commandWALPublicPublishMu.Lock()
		defer tdb.commandWALPublicPublishMu.Unlock()
		group.mu.Lock()
		batch = group.detachPendingLocked()
		hook := group.testBeforeSync
		group.mu.Unlock()
		if batch.count == 0 {
			group.mu.Lock()
			group.leaderActive = false
			group.cond.Broadcast()
			group.mu.Unlock()
			return
		}
		if batch.commits == 0 && len(batch.forceTickets) == 0 {
			group.mu.Lock()
			if group.terminalErr != nil {
				group.setCompletedTicketLocked(group.nextTicket)
			} else {
				group.setCompletedTicketLocked(batch.lastTicket)
				if group.publishTicket > group.serializedHighWater && group.testAfterWait == nil && batch.firstTicket != 0 && group.publishTicket == batch.firstTicket {
					group.setPublishTicketLocked(batch.lastTicket + 1)
				}
			}
			group.bypassRelaxedNoGroup.Add(uint64(batch.count))
			group.leaderActive = false
			group.cond.Broadcast()
			group.mu.Unlock()
			return
		}

		if hook != nil {
			hook(batch.count)
		}
		group.captureGroup(tdb, &batch)
	}()
	if batch.count == 0 || (batch.commits == 0 && len(batch.forceTickets) == 0) {
		returned = true
		return
	}
	if cancelErr := batch.barrierTicket.CancelAccepted(); cancelErr != nil {
		batch.err = errors.Join(batch.err, cancelErr)
	}
	batch.barrierTicket = rootpublication.AcceptedTicket{}
	group.syncAndCompleteGroup(tdb, &batch, 0)
	returned = true
}

func (group *publicCommandWALGroupCommit) detachPendingLocked() publicCommandWALCapturedGroup {
	batch := publicCommandWALCapturedGroup{
		count: group.pendingCount, commits: group.pendingCommits,
		firstTicket:   group.pendingFirstTicket,
		lastTicket:    group.nextTicket,
		forceTickets:  append([]uint64(nil), group.pendingForceTickets...),
		barrierTicket: group.pendingBarrier,
	}
	group.pendingBarrier = rootpublication.AcceptedTicket{}
	group.pendingSingleton = 0
	group.pendingFirstTicket = 0
	group.pendingCount = 0
	group.pendingDeadline = time.Time{}
	group.pendingLastJoin = time.Time{}
	group.pendingQueuedBehindLeader = false
	group.pendingBulkCohort = false
	group.pendingSealed = false
	group.pendingCommits = 0
	group.pendingBytes = 0
	group.pendingForceTickets = group.pendingForceTickets[:0]
	group.pendingTriggered = false
	select {
	case <-group.wake:
	default:
	}
	return batch
}

// captureGroup requires the existing exclusive public operation and publish
// gates. The pending group's protected COW admission follows its existing
// active leader, which alone may reuse capturedPrefix.
func (group *publicCommandWALGroupCommit) captureGroup(tdb *DB, batch *publicCommandWALCapturedGroup) {
	// The previous leader completed Sync and all deferred releases before it
	// cleared leaderActive. This storage is never exposed to public waiters.
	group.capturedPrefix = backenddb.CommandWALCapturedPrefix{}
	if tdb.cached != nil && tdb.cached.COWMode() {
		if batch.commits != 0 {
			batch.target, batch.barrier, batch.err = tdb.backend.CapturePrivateCOWCommandWALPrefixInto(&group.capturedPrefix, tdb.txnOwner, &batch.barrierTicket)
		} else {
			batch.target, batch.barrier, batch.err = tdb.backend.CaptureCommandWALPrefixInto(&group.capturedPrefix, tdb.txnOwner)
		}
	} else {
		batch.target, batch.barrier, batch.err = tdb.backend.CaptureCommandWALPrefixInto(&group.capturedPrefix, nil)
	}

	if batch.barrier.LSN != 0 {
		tdb.recordPublicCommandWALPendingLSN(batch.barrier.LSN)
	}
}

// failPanickedLeader runs only after capture gates and any successful target's
// Sync release defers have unwound. An assigned epoch cannot be retried or leave
// its waiters/Close behind an active leader after a capture or Sync panic.
func (group *publicCommandWALGroupCommit) failPanickedLeader(tdb *DB) {
	tdb.backend.MarkCommandWALRecoveryRequired()
	group.errors.Add(1)
	group.mu.Lock()
	if group.terminalErr == nil {
		group.setTerminalErrLocked(ErrRecoveryRequired)
	}
	group.setCompletedTicketLocked(group.nextTicket)
	group.leaderActive = false
	group.cond.Broadcast()
	group.mu.Unlock()
}

// failPanickedCompletion poisons an ACK whose owner could not return normally.
// The physical leader owns its own retirement: a later completion's cleanup
// must not retire another leader that has already begun driving a new prefix.
func (group *publicCommandWALGroupCommit) failPanickedCompletion(tdb *DB) {
	tdb.backend.MarkCommandWALRecoveryRequired()
	group.mu.Lock()
	defer group.mu.Unlock()
	if group.terminalErr == nil {
		group.errors.Add(1)
		group.setTerminalErrLocked(ErrRecoveryRequired)
		group.setCompletedTicketLocked(group.nextTicket)
		group.cond.Broadcast()
	}
}

// syncAndCompleteGroup runs after every public append gate is released. A
// nonzero ordinaryTicket belongs only to the fused ordinary, non-force caller.
// Its original ACK predicate can be checked under this same completion lock;
// generic and force callers retain awaitRegistered and its retryable errors.
func (group *publicCommandWALGroupCommit) syncAndCompleteGroup(tdb *DB, batch *publicCommandWALCapturedGroup, ordinaryTicket uint64) (ready bool, err error) {
	group.syncs.Add(1)
	priorBarrierLSN := batch.barrier.LSN
	if batch.err == nil {
		syncStart := time.Now()
		batch.barrier, batch.err = batch.target.Sync()
		syncDur := time.Since(syncStart)
		if batch.err == nil {
			if batch.barrier.PhysicalSyncMeasured {
				syncDur = batch.barrier.PhysicalSyncDuration
			}
			group.recordFsyncLatency(syncDur)
		}
		if batch.barrier.LSN != 0 && batch.barrier.LSN != priorBarrierLSN {
			tdb.recordPublicCommandWALPendingLSN(batch.barrier.LSN)
		}
	}
	retryableForceOnlyErr := batch.err != nil && (batch.target == nil || batch.target.PreAssignmentDependencyError()) && batch.barrier.LSN == 0 && batch.commits == 0
	if batch.err != nil {
		group.errors.Add(1)
		if !retryableForceOnlyErr {
			tdb.backend.MarkCommandWALRecoveryRequired()
		}
	}
	group.observeCompletedBatch(
		batch.count,
		batch.commits,
		batch.barrier.AttemptedDependencyEntries,
		batch.barrier.CoveredDependencyEntries,
		batch.err,
	)

	group.mu.Lock()
	if retryableForceOnlyErr {
		if group.retryableErrors == nil {
			group.retryableErrors = make(map[uint64]error, len(batch.forceTickets))
		}
		for _, ticket := range batch.forceTickets {
			group.retryableErrors[ticket] = batch.err
		}
		group.setCompletedTicketLocked(batch.lastTicket)
	} else if group.terminalErr == nil && batch.err != nil {
		group.setTerminalErrLocked(batch.err)
	}
	if group.terminalErr != nil {
		group.setCompletedTicketLocked(group.nextTicket)
	} else if !retryableForceOnlyErr {
		group.setCompletedTicketLocked(batch.lastTicket)
		if group.publishTicket > group.serializedHighWater && group.testAfterWait == nil && batch.firstTicket != 0 && group.publishTicket == batch.firstTicket {
			group.setPublishTicketLocked(batch.lastTicket + 1)
		}
	}
	group.leaderActive = false
	group.cond.Broadcast()
	if ordinaryTicket != 0 && group.completedTicket >= ordinaryTicket && group.publishTicket == ordinaryTicket && group.testAfterWait == nil {
		ready, err = true, group.terminalErr
	}
	group.mu.Unlock()
	return ready, err
}

func (group *publicCommandWALGroupCommit) observeCompletedBatch(
	batchCount, batchCommits int,
	attemptedDependencies, coveredDependencies uint64,
	err error,
) {
	if batchCount == 0 {
		return
	}
	group.attempts.Add(1)
	group.dependencyAttempts.Add(attemptedDependencies)
	if err != nil {
		return
	}
	group.groups.Add(1)
	group.commits.Add(uint64(batchCommits))
	group.participants.Add(uint64(batchCount))
	group.dependenciesCovered.Add(coveredDependencies)
	publicCommandWALGroupAtomicMax(&group.groupSizeMax, uint64(batchCount))
	publicCommandWALGroupAtomicMax(&group.dependencyCoveredMax, coveredDependencies)
}

func publicCommandWALGroupAtomicMax(dst *atomic.Uint64, value uint64) {
	for current := dst.Load(); value > current; current = dst.Load() {
		if dst.CompareAndSwap(current, value) {
			return
		}
	}
}

func (tdb *DB) publicCommandWALGroupStatsInto(stats map[string]string) {
	if tdb == nil || stats == nil || !tdb.commandWALCached {
		return
	}
	group := &tdb.commandWALGroupCommit
	stats["treedb.command_wal.group_commit.attempts_total"] = fmt.Sprintf("%d", group.attempts.Load())
	stats["treedb.command_wal.group_commit.groups_total"] = fmt.Sprintf("%d", group.groups.Load())
	stats["treedb.command_wal.group_commit.commits_total"] = fmt.Sprintf("%d", group.commits.Load())
	stats["treedb.command_wal.group_commit.participants_total"] = fmt.Sprintf("%d", group.participants.Load())
	stats["treedb.command_wal.group_commit.dependency_entries_attempted_total"] = fmt.Sprintf("%d", group.dependencyAttempts.Load())
	stats["treedb.command_wal.group_commit.dependency_entries_covered_total"] = fmt.Sprintf("%d", group.dependenciesCovered.Load())
	stats["treedb.command_wal.group_commit.leaders_total"] = fmt.Sprintf("%d", group.leaders.Load())
	stats["treedb.command_wal.group_commit.followers_total"] = fmt.Sprintf("%d", group.followers.Load())
	stats["treedb.command_wal.group_commit.syncs_total"] = fmt.Sprintf("%d", group.syncs.Load())
	stats["treedb.command_wal.group_commit.errors_total"] = fmt.Sprintf("%d", group.errors.Load())
	stats["treedb.command_wal.group_commit.forced_total"] = fmt.Sprintf("%d", group.forced.Load())
	stats["treedb.command_wal.group_commit.group_size_max"] = fmt.Sprintf("%d", group.groupSizeMax.Load())
	stats["treedb.command_wal.group_commit.dependency_entries_covered_max"] = fmt.Sprintf("%d", group.dependencyCoveredMax.Load())
	stats["treedb.command_wal.group_commit.wait_ns_total"] = fmt.Sprintf("%d", group.waitNsTotal.Load())
	stats["treedb.command_wal.group_commit.wait_ns_max"] = fmt.Sprintf("%d", group.waitNsMax.Load())
	stats["treedb.command_wal.group_commit.fsync_ewma_ns"] = fmt.Sprintf("%d", group.fsyncEWMANs.Load())
	stats["treedb.command_wal.group_commit.sync_ns_total"] = fmt.Sprintf("%d", group.syncNsTotal.Load())
	stats["treedb.command_wal.group_commit.arrival_wait_ns_total"] = fmt.Sprintf("%d", group.arrivalWaitNsTotal.Load())
	stats["treedb.command_wal.group_commit.peer_wait_ns_total"] = fmt.Sprintf("%d", group.peerWaitNsTotal.Load())
	stats["treedb.command_wal.group_commit.trigger.timeout_total"] = fmt.Sprintf("%d", group.triggerTimeout.Load())
	stats["treedb.command_wal.group_commit.trigger.commit_limit_total"] = fmt.Sprintf("%d", group.triggerCommits.Load())
	stats["treedb.command_wal.group_commit.trigger.byte_limit_total"] = fmt.Sprintf("%d", group.triggerBytes.Load())
	stats["treedb.command_wal.group_commit.trigger.explicit_sync_total"] = fmt.Sprintf("%d", group.triggerExplicit.Load())
	stats["treedb.command_wal.group_commit.trigger.sealed_collection_total"] = fmt.Sprintf("%d", group.triggerSealed.Load())
	stats["treedb.command_wal.group_commit.fallbacks_total"] = "0"
	stats["treedb.command_wal.group_commit.fallback.reason.coordinator_unavailable_total"] = "0"
	stats["treedb.command_wal.group_commit.bypasses_total"] = fmt.Sprintf("%d", group.bypassRelaxedNoGroup.Load()+group.bypassSoloDurable.Load())
	stats["treedb.command_wal.group_commit.bypass.reason.relaxed_race_no_group_total"] = fmt.Sprintf("%d", group.bypassRelaxedNoGroup.Load())
	stats["treedb.command_wal.group_commit.bypass.reason.solo_durable_sync_total"] = fmt.Sprintf("%d", group.bypassSoloDurable.Load())
}
