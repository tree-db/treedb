package freelist

import (
	"errors"
	"fmt"
	"math"
	"sync"
)

var ErrCOWCandidatePrepared = errors.New("COW freelist candidate publication pending")

// TestHookRetireCOWBeforeUnlock is a test-only hook that fires after a COW
// retirement has updated the candidate transaction and counters but before the
// allocator lock is released. It should remain nil in production.
var TestHookRetireCOWBeforeUnlock func()

// TestHookCOWWaitBeforeSleep is a test-only hook that fires after an allocator
// observes a prepared COW candidate and immediately before it waits for that
// candidate to publish or fail. It should remain nil in production.
var TestHookCOWWaitBeforeSleep func()

// TestHookAbortCOWCandidateFailure injects a failure before an owned prepared
// candidate is rolled back. It is test-only and must remain nil in production.
var TestHookAbortCOWCandidateFailure func() error

type allocatorCOWStateV1 struct {
	generation         *FreelistGenerationV1
	txn                *FreelistTxn
	ledger             *ReservationLedger
	prepared           *PreparedCOWCandidateV1
	activated          []*PreparedCOWCandidateV1
	waitErr            error
	ready              *sync.Cond
	hasLastReuseCap    bool
	lastReuseCap       ReuseCapability
	lastReuseLag       uint64
	ephemeralCommitSeq uint64
	postPin            *PostPinTracker
}

// ConfigurePostPinTracker attaches or disables the ephemeral Option C post-pin
// interval tracker on this COW allocator. Zero disk-format change: reopening
// the database starts with a fresh tracker and safely treats pre-existing pages
// as unknown birth (bornSeq == 0).
func (a *Allocator) ConfigurePostPinTracker(opts PostPinTrackerOptions) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cow == nil {
		return
	}
	if !opts.Enabled {
		if a.cow.postPin != nil {
			a.cow.postPin.Reset()
		}
		a.cow.postPin = nil
		return
	}
	a.cow.postPin = NewPostPinTracker(opts)
}

// ResetPostPinTracker discards all ephemeral post-pin birth and retired-ring
// state on this allocator, matching the crash/reopen fallback.
func (a *Allocator) ResetPostPinTracker() {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cow != nil && a.cow.postPin != nil {
		a.cow.postPin.Reset()
	}
}

// PostPinTrackerStats returns ephemeral Option C post-pin tracker telemetry.
func (a *Allocator) PostPinTrackerStats() PostPinTrackerStats {
	if a == nil {
		return PostPinTrackerStats{}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cow == nil || a.cow.postPin == nil {
		return PostPinTrackerStats{}
	}
	return a.cow.postPin.Stats()
}

// SetOnReusePage installs an optional callback invoked synchronously (under
// the allocator lock) whenever a free page is reallocated instead of appended.
// Passing nil clears the callback.
func (a *Allocator) SetOnReusePage(fn func(uint64)) {
	if a == nil {
		return
	}
	a.mu.Lock()
	a.onReusePage = fn
	a.mu.Unlock()
}

func (a *Allocator) currentPostPinAllocSeqLocked() uint64 {
	if a.cow == nil {
		return 0
	}
	var seq uint64
	if a.cow.generation != nil {
		seq = a.cow.generation.CommitSeq()
	}
	if a.cow.ephemeralCommitSeq > seq {
		seq = a.cow.ephemeralCommitSeq
	}
	if seq == math.MaxUint64 {
		return 0
	}
	return seq + 1
}

// ReuseFloorStats exposes the latest COW freelist reuse horizon and
// free/retired page counts without walking freelist pages.
type ReuseFloorStats struct {
	Valid                      bool
	OldestRecoverableCommitSeq uint64
	MinPinnedSnapshotCommitSeq uint64
	HistoryFloorCommitSeq      uint64
	FreeIDs                    uint64
	RetiredIDs                 uint64
	HighWater                  uint64
	LastReuseLag               uint64
}

// ReuseFloorStats returns the latest COW freelist reuse horizon and counts.
func (a *Allocator) ReuseFloorStats() ReuseFloorStats {
	var out ReuseFloorStats
	if a == nil {
		return out
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cow == nil {
		out.FreeIDs = a.stats.FreeIDs
		return out
	}
	out.Valid = true
	if a.cow.txn != nil {
		out.HighWater = a.cow.txn.highWater
		if a.cow.txn.root != nil {
			out.FreeIDs = a.cow.txn.root.freeCount
			out.RetiredIDs = a.cow.txn.root.retiredCount
		}
	} else if a.cow.generation != nil {
		out.HighWater = a.cow.generation.HighWater()
		out.FreeIDs = a.cow.generation.FreeCount()
		out.RetiredIDs = a.cow.generation.RetiredCount()
	}
	if a.cow.hasLastReuseCap {
		out.OldestRecoverableCommitSeq = a.cow.lastReuseCap.oldestRecoverableCommitSeq
		out.MinPinnedSnapshotCommitSeq = a.cow.lastReuseCap.minPinnedSnapshotCommitSeq
		out.HistoryFloorCommitSeq = a.cow.lastReuseCap.historyFloorCommitSeq
		out.LastReuseLag = a.cow.lastReuseLag
	}
	return out
}

// COWPrepareProfileV1 is an allocation-free census of the live transaction
// that PrepareCOWCandidateRetiringV1 copies before materializing a candidate.
// It is a snapshot, not an admission limit: callers must also account for
// retirements, pruning, and pages produced after the census.
type COWPrepareProfileV1 struct {
	// RequiresGeneration is issued by the live transaction's actual mutators.
	// ChangedChunks also includes inherited successor bookkeeping, which alone
	// does not require a new DATA generation for a PRIMARY-only publication.
	RequiresGeneration       bool
	Valid                    bool
	HighWater                uint64
	RetiredPages             uint64
	AllocatedPages           uint64
	AbandonedAppendExtents   uint64
	ChangedChunks            uint64
	ReplacedMetadataPages    uint64
	BaseReservationExtents   uint64
	BaseMetadataPages        uint64
	LedgerOwners             uint64
	LedgerCandidates         uint64
	LedgerBurnedTailRanges   uint64
	LedgerHighestReservedEnd uint64
}

// COWPrepareLimitsV1 bounds every live collection copied by prepared COW
// materialization. Zero-valued limits are strict; callers that do not need a
// prepared admission guard must pass nil.
type COWPrepareLimitsV1 struct {
	MaxHighWater                uint64
	MaxRetiredPages             uint64
	MaxAllocatedPages           uint64
	MaxAbandonedAppendExtents   uint64
	MaxChangedChunks            uint64
	MaxReplacedMetadataPages    uint64
	MaxBaseReservationExtents   uint64
	MaxBaseMetadataPages        uint64
	MaxLedgerOwners             uint64
	MaxLedgerCandidates         uint64
	MaxLedgerBurnedTailRanges   uint64
	MaxLedgerHighestReservedEnd uint64
	MaxRetirementPages          uint64
	MaxAuxiliaryPages           uint64
}

func (a *Allocator) COWPrepareProfileV1() COWPrepareProfileV1 {
	var profile COWPrepareProfileV1
	if a == nil {
		return profile
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.cowPrepareProfileLockedV1()
}

func (a *Allocator) cowPrepareProfileLockedV1() COWPrepareProfileV1 {
	var profile COWPrepareProfileV1
	if a.cow == nil || a.cow.txn == nil || a.cow.generation == nil {
		return profile
	}
	transaction, base := a.cow.txn, a.cow.generation
	profile.Valid = true
	profile.RequiresGeneration = transaction.requiresGeneration || transaction.consumed || transaction.base != base
	profile.HighWater = transaction.highWater
	profile.RetiredPages = transaction.root.retiredCount
	profile.AllocatedPages = uint64(len(transaction.allocated))
	profile.AbandonedAppendExtents = uint64(len(transaction.abandonedAppends))
	profile.ChangedChunks = uint64(len(transaction.changedChunks))
	profile.ReplacedMetadataPages = uint64(len(transaction.replacedMetadata))
	profile.BaseReservationExtents = uint64(len(base.record.Extents))
	profile.BaseMetadataPages = uint64(len(base.metadataPages))
	if ledger := a.cow.ledger; ledger != nil {
		// COW preparation enters the ledger while holding a.mu. Keep the
		// same lock order so the census sees the reservation state it uses.
		ledger.mu.Lock()
		profile.LedgerOwners = uint64(len(ledger.owners))
		profile.LedgerCandidates = uint64(len(ledger.candidates))
		profile.LedgerBurnedTailRanges = uint64(len(ledger.burnedTails))
		profile.LedgerHighestReservedEnd = ledger.highestReservedEndLocked()
		ledger.mu.Unlock()
	}
	return profile
}

func checkCOWPrepareLimitsV1(profile COWPrepareProfileV1, retirements []COWRetirementV1, auxiliaryPageCount int, limits *COWPrepareLimitsV1) error {
	if limits == nil {
		return nil
	}
	switch {
	case !profile.Valid:
		return fmt.Errorf("%w: COW prepare profile exceeds prepared limits (invalid profile)", ErrGenerationFormat)
	case profile.HighWater > limits.MaxHighWater:
		return fmt.Errorf("%w: COW prepare profile exceeds prepared limits (high_water=%d limit=%d)", ErrGenerationFormat, profile.HighWater, limits.MaxHighWater)
	case profile.RetiredPages > limits.MaxRetiredPages:
		return fmt.Errorf("%w: COW prepare profile exceeds prepared limits (retired_pages=%d limit=%d)", ErrGenerationFormat, profile.RetiredPages, limits.MaxRetiredPages)
	case profile.AllocatedPages > limits.MaxAllocatedPages:
		return fmt.Errorf("%w: COW prepare profile exceeds prepared limits (allocated_pages=%d limit=%d)", ErrGenerationFormat, profile.AllocatedPages, limits.MaxAllocatedPages)
	case profile.AbandonedAppendExtents > limits.MaxAbandonedAppendExtents:
		return fmt.Errorf("%w: COW prepare profile exceeds prepared limits (abandoned_append_extents=%d limit=%d)", ErrGenerationFormat, profile.AbandonedAppendExtents, limits.MaxAbandonedAppendExtents)
	case profile.ChangedChunks > limits.MaxChangedChunks:
		return fmt.Errorf("%w: COW prepare profile exceeds prepared limits (changed_chunks=%d limit=%d)", ErrGenerationFormat, profile.ChangedChunks, limits.MaxChangedChunks)
	case profile.ReplacedMetadataPages > limits.MaxReplacedMetadataPages:
		return fmt.Errorf("%w: COW prepare profile exceeds prepared limits (replaced_metadata_pages=%d limit=%d)", ErrGenerationFormat, profile.ReplacedMetadataPages, limits.MaxReplacedMetadataPages)
	case profile.BaseReservationExtents > limits.MaxBaseReservationExtents:
		return fmt.Errorf("%w: COW prepare profile exceeds prepared limits (base_reservation_extents=%d limit=%d)", ErrGenerationFormat, profile.BaseReservationExtents, limits.MaxBaseReservationExtents)
	case profile.BaseMetadataPages > limits.MaxBaseMetadataPages:
		return fmt.Errorf("%w: COW prepare profile exceeds prepared limits (base_metadata_pages=%d limit=%d)", ErrGenerationFormat, profile.BaseMetadataPages, limits.MaxBaseMetadataPages)
	case profile.LedgerOwners > limits.MaxLedgerOwners:
		return fmt.Errorf("%w: COW prepare profile exceeds prepared limits (ledger_owners=%d limit=%d)", ErrGenerationFormat, profile.LedgerOwners, limits.MaxLedgerOwners)
	case profile.LedgerCandidates > limits.MaxLedgerCandidates:
		return fmt.Errorf("%w: COW prepare profile exceeds prepared limits (ledger_candidates=%d limit=%d)", ErrGenerationFormat, profile.LedgerCandidates, limits.MaxLedgerCandidates)
	case profile.LedgerBurnedTailRanges > limits.MaxLedgerBurnedTailRanges:
		return fmt.Errorf("%w: COW prepare profile exceeds prepared limits (ledger_burned_tail_ranges=%d limit=%d)", ErrGenerationFormat, profile.LedgerBurnedTailRanges, limits.MaxLedgerBurnedTailRanges)
	case profile.LedgerHighestReservedEnd > limits.MaxLedgerHighestReservedEnd:
		return fmt.Errorf("%w: COW prepare profile exceeds prepared limits (ledger_highest_reserved_end=%d limit=%d)", ErrGenerationFormat, profile.LedgerHighestReservedEnd, limits.MaxLedgerHighestReservedEnd)
	}
	var retirementPages uint64
	for i := range retirements {
		if uint64(len(retirements[i].PageIDs)) > ^uint64(0)-retirementPages {
			return fmt.Errorf("%w: COW retirement count overflow", ErrGenerationFormat)
		}
		retirementPages += uint64(len(retirements[i].PageIDs))
	}
	if retirementPages > limits.MaxRetirementPages {
		return fmt.Errorf("%w: COW prepare growth exceeds prepared limits (retirement_pages=%d limit=%d)", ErrGenerationFormat, retirementPages, limits.MaxRetirementPages)
	}
	if auxiliaryPageCount < 0 || uint64(auxiliaryPageCount) > limits.MaxAuxiliaryPages {
		return fmt.Errorf("%w: COW prepare growth exceeds prepared limits (auxiliary_pages=%d limit=%d)", ErrGenerationFormat, auxiliaryPageCount, limits.MaxAuxiliaryPages)
	}
	return nil
}

// CheckCOWPrepareProfileLimitsV1 applies the same live-profile check used
// under the allocator lock by candidate preparation. It lets a serialized
// command reject an already oversized base before appending its WAL record;
// candidate preparation repeats the check to catch later growth.
func CheckCOWPrepareProfileLimitsV1(profile COWPrepareProfileV1, limits COWPrepareLimitsV1) error {
	return checkCOWPrepareLimitsV1(profile, nil, 0, &limits)
}

func reservationIntervalEndSaturated(interval reservationInterval) uint64 {
	if interval.count > ^uint64(0)-interval.start {
		return ^uint64(0)
	}
	return interval.start + interval.count
}

// COWRetirementV1 is one retirement set staged atomically with a COW
// candidate. The live allocator transaction is unchanged if preparation fails
// or the caller aborts before publication.
type COWRetirementV1 struct {
	PageIDs                []uint64
	LastReachableCommitSeq uint64
}

// PreparedCOWCandidateV1 is the immutable allocator handoff consumed by the
// durable-root publisher. Auxiliary page IDs are reserved as ordinary data
// pages in the same generation so manifest and root-record pages cannot race
// allocator metadata or later index allocation.
const (
	// Bound lock-held deep copies of the ephemeral post-pin tracker during
	// limited prepares. Exceeding either bound degrades rollback to O(1)
	// PostPinTracker.Reset() (safe single-watermark fallback) instead of
	// blocking other allocator operations on a large copy under a.mu.
	maxPostPinLimitedSnapshotChunks = 64
	maxPostPinLimitedSnapshotRing   = 1024
)

type PreparedCOWCandidateV1 struct {
	candidate           *FreelistCandidateV1
	candidateID         CandidateIDV1
	auxiliary           []uint64
	rollbackTxn         *FreelistTxn
	rollbackStats       Stats
	rollbackPostPin     *postPinSnapshot
	rollbackPostPinUndo postPinUndoLog
	activated           bool
	published           bool
}

func (prepared *PreparedCOWCandidateV1) Candidate() *FreelistCandidateV1 {
	if prepared == nil {
		return nil
	}
	return prepared.candidate
}

func (prepared *PreparedCOWCandidateV1) CandidateID() CandidateIDV1 {
	if prepared == nil {
		return CandidateIDV1{}
	}
	return prepared.candidateID
}

func (prepared *PreparedCOWCandidateV1) AuxiliaryPageIDs() []uint64 {
	if prepared == nil {
		return nil
	}
	return append([]uint64(nil), prepared.auxiliary...)
}

func (a *Allocator) EnableCOWV1(generation *FreelistGenerationV1, ledger *ReservationLedger) error {
	if a == nil || a.pager == nil || generation == nil {
		return ErrGenerationFormat
	}
	if err := generation.Validate(); err != nil {
		return err
	}
	if a.pager.PageCount() != generation.HighWater() {
		return fmt.Errorf("%w: pager pages %d do not match generation high-water %d", ErrGenerationFormat, a.pager.PageCount(), generation.HighWater())
	}
	if ledger == nil {
		ledger = NewReservationLedger()
	}
	txn, err := BeginCandidateV1(generation, generation.GenerationRef(), ledger)
	if err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cow != nil {
		return fmt.Errorf("%w: allocator already uses COW freelist", ErrGenerationFormat)
	}
	state := &allocatorCOWStateV1{generation: generation, txn: txn, ledger: ledger}
	state.ready = sync.NewCond(&a.mu)
	a.cow = state
	a.head = 0
	a.stats.Pages = 0
	a.stats.FreeIDs = generation.FreeCount()
	return nil
}

func (a *Allocator) waitCOWReadyLocked() error {
	for a.cow != nil && a.cow.prepared != nil && a.cow.waitErr == nil {
		if TestHookCOWWaitBeforeSleep != nil {
			TestHookCOWWaitBeforeSleep()
		}
		a.cow.ready.Wait()
	}
	if a.cow != nil && a.cow.waitErr != nil {
		return a.cow.waitErr
	}
	return nil
}

func (a *Allocator) allocCOWLocked(hint uint64) (uint64, error) {
	if err := a.waitCOWReadyLocked(); err != nil {
		return 0, err
	}
	if a.cow == nil || a.cow.txn == nil {
		return 0, ErrGenerationFormat
	}
	var (
		id  uint64
		err error
	)
	prevReuse := a.cow.txn.stats.ReuseAllocations
	if a.preferAppend {
		id, err = a.cow.txn.AllocateAppend()
	} else {
		id, err = a.cow.txn.Allocate(hint)
	}
	if err != nil {
		return 0, err
	}
	reused := a.cow.txn.stats.ReuseAllocations > prevReuse
	if a.cow.postPin != nil && a.cow.postPin.Enabled() {
		a.cow.postPin.RecordAlloc(id, a.currentPostPinAllocSeqLocked())
	}
	if id >= a.pager.PageCount() {
		if err := a.pager.GrowTo(id + 1); err != nil {
			return 0, err
		}
	}
	if reused {
		a.stats.ReuseAllocPages++
		if a.onReusePage != nil {
			a.onReusePage(id)
		}
	} else {
		a.stats.AppendAllocPages++
	}
	a.stats.AllocPages++
	a.lastAlloc = id
	return id, nil
}

// COWEnabled reports whether this allocator is currently backed by a COW V1
// freelist generation.
func (a *Allocator) COWEnabled() bool {
	if a == nil {
		return false
	}
	a.mu.Lock()
	enabled := a.cow != nil
	a.mu.Unlock()
	return enabled
}

func (a *Allocator) allocManyCOWLocked(count int, hint uint64) ([]uint64, error) {
	if err := a.waitCOWReadyLocked(); err != nil {
		return nil, err
	}
	if a.cow == nil || a.cow.txn == nil {
		return nil, ErrGenerationFormat
	}
	ids := make([]uint64, 0, count)
	var reusedIDs []uint64
	var maxID uint64
	postPinEnabled := a.cow.postPin != nil && a.cow.postPin.Enabled()
	var postPinSeq uint64
	if postPinEnabled {
		postPinSeq = a.currentPostPinAllocSeqLocked()
	}
	for len(ids) < count {
		prevReuse := a.cow.txn.stats.ReuseAllocations
		var (
			id  uint64
			err error
		)
		if a.preferAppend {
			id, err = a.cow.txn.AllocateAppend()
		} else {
			id, err = a.cow.txn.Allocate(hint)
		}
		if err != nil {
			if len(ids) > 0 {
				if maxID >= a.pager.PageCount() {
					if growErr := a.pager.GrowTo(maxID + 1); growErr != nil {
						return ids, errors.Join(err, growErr)
					}
				}
				for _, rid := range reusedIDs {
					a.onReusePage(rid)
				}
				a.lastAlloc = ids[len(ids)-1]
			}
			return ids, err
		}
		if postPinEnabled {
			a.cow.postPin.RecordAlloc(id, postPinSeq)
		}
		if id > maxID {
			maxID = id
		}
		ids = append(ids, id)
		hint = id
		if a.cow.txn.stats.ReuseAllocations > prevReuse {
			a.stats.ReuseAllocPages++
			if a.onReusePage != nil {
				reusedIDs = append(reusedIDs, id)
			}
		} else {
			a.stats.AppendAllocPages++
		}
		a.stats.AllocPages++
	}
	if len(ids) > 0 {
		if maxID >= a.pager.PageCount() {
			if err := a.pager.GrowTo(maxID + 1); err != nil {
				return ids, err
			}
		}
		for _, rid := range reusedIDs {
			a.onReusePage(rid)
		}
		a.lastAlloc = ids[len(ids)-1]
	}
	return ids, nil
}

// AllocAppend allocates one page above the current logical high-water without
// consulting reusable pages. Unlike toggling SetPreferAppend around Alloc, the
// choice is scoped to this allocation while the allocator lock is held.
func (a *Allocator) AllocAppend() (uint64, error) {
	if a == nil || a.pager == nil {
		return 0, ErrGenerationFormat
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cow == nil {
		id, err := a.pager.Alloc(1)
		if err == nil {
			a.stats.AllocPages++
			a.stats.AppendAllocPages++
			a.lastAlloc = id
		}
		return id, err
	}
	if err := a.waitCOWReadyLocked(); err != nil {
		return 0, err
	}
	if a.cow == nil || a.cow.txn == nil {
		return 0, ErrGenerationFormat
	}
	// Select the next unreserved page at or above logical high-water; trailing
	// physical pages beyond high-water are accepted unallocated slack, and we
	// grow the pager only when the chosen page lies outside it.
	id, err := a.cow.txn.AllocateAppend()
	if err != nil {
		return 0, err
	}
	if a.cow.postPin != nil && a.cow.postPin.Enabled() {
		a.cow.postPin.RecordAlloc(id, a.currentPostPinAllocSeqLocked())
	}
	if id >= a.pager.PageCount() {
		if err := a.pager.GrowTo(id + 1); err != nil {
			return 0, err
		}
	}
	a.stats.AllocPages++
	a.stats.AppendAllocPages++
	a.lastAlloc = id
	return id, nil
}

func (a *Allocator) retireCOWLocked(ids []uint64, lastReachableCommitSeq uint64) error {
	if err := a.waitCOWReadyLocked(); err != nil {
		return err
	}
	if a.cow == nil || a.cow.txn == nil || lastReachableCommitSeq == 0 {
		return ErrGenerationFormat
	}
	for _, id := range ids {
		if id < 2 {
			return errCannotFreePageZero
		}
	}
	if len(ids) == 1 {
		a.cow.txn.Retire(ids[0], lastReachableCommitSeq)
	} else {
		retired := make([]retiredPage, len(ids))
		for i, id := range ids {
			retired[i] = retiredPage{id: id, lastReachableCommitSeq: lastReachableCommitSeq}
		}
		a.cow.txn.retireMany(retired)
	}
	if a.cow.postPin != nil && a.cow.postPin.Active() {
		for _, id := range ids {
			a.cow.postPin.RecordRetire(id, lastReachableCommitSeq)
		}
	}
	a.stats.FreePages += uint64(len(ids))
	if TestHookRetireCOWBeforeUnlock != nil {
		TestHookRetireCOWBeforeUnlock()
	}
	return nil
}

func (a *Allocator) RetireCOWV1(ids []uint64, lastReachableCommitSeq uint64) error {
	if len(ids) == 0 {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cow == nil {
		return ErrGenerationFormat
	}
	return a.retireCOWLocked(ids, lastReachableCommitSeq)
}

func (a *Allocator) PrepareCOWCandidateV1(generationID, commitSeq uint64, candidateID CandidateIDV1, capability ReuseCapability, auxiliaryPageCount int, sink AppendPageSink) (*PreparedCOWCandidateV1, error) {
	return a.PrepareCOWCandidateRetiringV1(generationID, commitSeq, candidateID, capability, nil, auxiliaryPageCount, sink)
}

// PrepareCOWCandidateRetiringV1 stages retirements and candidate
// materialization as one allocator transaction. The pre-prepare transaction
// remains available for rollback until the candidate publishes.
func (a *Allocator) PrepareCOWCandidateRetiringV1(generationID, commitSeq uint64, candidateID CandidateIDV1, capability ReuseCapability, retirements []COWRetirementV1, auxiliaryPageCount int, sink AppendPageSink) (*PreparedCOWCandidateV1, error) {
	return a.PrepareCOWCandidateRetiringWithLimitsV1(generationID, commitSeq, candidateID, capability, retirements, auxiliaryPageCount, sink, nil)
}

// PrepareCOWCandidateRetiringWithLimitsV1 checks the prepared allocation
// profile while holding the same allocator lock used by the subsequent clone.
// This prevents concurrent allocator growth between admission and allocation.
func (a *Allocator) PrepareCOWCandidateRetiringWithLimitsV1(generationID, commitSeq uint64, candidateID CandidateIDV1, capability ReuseCapability, retirements []COWRetirementV1, auxiliaryPageCount int, sink AppendPageSink, limits *COWPrepareLimitsV1) (*PreparedCOWCandidateV1, error) {
	return a.prepareCOWCandidateRetiringWithLimitsV1(generationID, commitSeq, candidateID, false, IntervalCapability{}, capability, retirements, auxiliaryPageCount, sink, limits)
}

// PrepareCOWCandidateRetiringWithIntervalLimitsV1 is the Option C variant of
// PrepareCOWCandidateRetiringWithLimitsV1 using an IntervalCapability and the
// allocator's optional PostPinTracker. Snapshot/rollback/prune preserve all
// single-watermark safety guarantees when the tracker is disabled, inactive,
// or falls back on pin-set overflow.
func (a *Allocator) PrepareCOWCandidateRetiringWithIntervalLimitsV1(generationID, commitSeq uint64, candidateID CandidateIDV1, capability IntervalCapability, retirements []COWRetirementV1, auxiliaryPageCount int, sink AppendPageSink, limits *COWPrepareLimitsV1) (*PreparedCOWCandidateV1, error) {
	return a.prepareCOWCandidateRetiringWithLimitsV1(generationID, commitSeq, candidateID, true, capability, capability.ToReuseCapability(), retirements, auxiliaryPageCount, sink, limits)
}

func (a *Allocator) prepareCOWCandidateRetiringWithLimitsV1(generationID, commitSeq uint64, candidateID CandidateIDV1, useInterval bool, intervalCap IntervalCapability, capability ReuseCapability, retirements []COWRetirementV1, auxiliaryPageCount int, sink AppendPageSink, limits *COWPrepareLimitsV1) (*PreparedCOWCandidateV1, error) {
	if auxiliaryPageCount < 0 || sink == nil {
		return nil, ErrGenerationFormat
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cow == nil || a.cow.txn == nil {
		return nil, ErrGenerationFormat
	}
	if a.cow.waitErr != nil {
		return nil, a.cow.waitErr
	}
	if a.cow.prepared != nil {
		generation := a.cow.prepared.candidate.Generation()
		if generation == nil || generation.GenerationID() != generationID || generation.CommitSeq() != commitSeq ||
			a.cow.prepared.candidateID != candidateID || len(a.cow.prepared.auxiliary) != auxiliaryPageCount {
			return nil, ErrCOWCandidatePrepared
		}
		return a.cow.prepared, nil
	}
	if err := checkCOWPrepareLimitsV1(a.cowPrepareProfileLockedV1(), retirements, auxiliaryPageCount, limits); err != nil {
		return nil, err
	}
	rollbackTxn := a.cow.txn
	rollbackStats := a.stats
	prepared := &PreparedCOWCandidateV1{
		candidateID:   candidateID,
		rollbackTxn:   rollbackTxn,
		rollbackStats: rollbackStats,
	}
	if a.cow.postPin != nil && a.cow.postPin.Enabled() {
		a.cow.postPin.beginUndo(&prepared.rollbackPostPinUndo)
	}
	staged, err := rollbackTxn.cloneForPrivateAllocatorPrepare()
	if err != nil {
		if a.cow.postPin != nil {
			a.cow.postPin.rollbackUndo(&prepared.rollbackPostPinUndo)
		}
		return nil, err
	}
	a.cow.txn = staged
	rollback := func(cause error) (*PreparedCOWCandidateV1, error) {
		a.cow.txn = rollbackTxn
		a.stats = rollbackStats
		if a.cow.postPin != nil {
			a.cow.postPin.rollbackUndo(&prepared.rollbackPostPinUndo)
		}
		if rollbackErr := a.cow.ledger.RollbackPreVisible(candidateID); rollbackErr != nil {
			return nil, errors.Join(cause, fmt.Errorf("rollback COW reservation: %w", rollbackErr))
		}
		return nil, cause
	}
	for _, retirement := range retirements {
		if len(retirement.PageIDs) == 0 {
			continue
		}
		if err := a.retireCOWLocked(retirement.PageIDs, retirement.LastReachableCommitSeq); err != nil {
			return rollback(err)
		}
	}
	// Encode every page that the caller's sealed reuse capability permits as
	// free in this exact durable generation. A prepared candidate is immutable;
	// retry returns it above instead of applying a fresher capability after the
	// caller releases its reader-admission gate.
	if useInterval {
		if a.cow.postPin != nil && !intervalCap.blockAll && !intervalCap.fallbackWatermark {
			if !a.cow.postPin.UpdateActivation(commitSeq, intervalCap.minPointPin) {
				a.cow.postPin.TrimAboveHighWater(a.cow.txn.highWater)
			}
		}
		a.cow.postPin.PruneTxnWithIntervalCapability(a.cow.txn, intervalCap)
	} else {
		a.cow.txn.PruneWithCapability(capability)
	}
	auxiliary, err := a.cow.txn.allocateContiguousRange(auxiliaryPageCount)
	if err != nil {
		return rollback(err)
	}
	if a.cow.postPin != nil && a.cow.postPin.Enabled() {
		auxSeq := a.currentPostPinAllocSeqLocked()
		if commitSeq != 0 && (auxSeq == 0 || commitSeq < auxSeq) {
			auxSeq = commitSeq
		}
		for _, id := range auxiliary {
			a.cow.postPin.RecordAlloc(id, auxSeq)
		}
	}
	candidate, err := a.cow.txn.MaterializeCandidate(generationID, commitSeq, candidateID, sink)
	if err != nil {
		return rollback(err)
	}
	prepared.candidate = candidate
	prepared.auxiliary = auxiliary
	a.cow.prepared = prepared
	return prepared, nil
}

// AbortCOWCandidateV1 rolls back a candidate that has not crossed visibility.
// Reservation tails accepted by an arbitrary sink remain conservatively
// burned, while the live allocation and retirement transaction is restored.
func (a *Allocator) AbortCOWCandidateV1(prepared *PreparedCOWCandidateV1) error {
	if a == nil || prepared == nil || prepared.rollbackTxn == nil {
		return ErrGenerationFormat
	}
	if TestHookAbortCOWCandidateFailure != nil {
		if err := TestHookAbortCOWCandidateFailure(); err != nil {
			return err
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cow == nil || a.cow.prepared != prepared {
		return ErrCandidateConsumed
	}
	if a.cow.waitErr != nil {
		return a.cow.waitErr
	}
	if err := a.cow.ledger.RollbackPreVisible(prepared.candidateID); err != nil {
		return err
	}
	a.cow.txn = prepared.rollbackTxn
	a.stats = prepared.rollbackStats
	if a.cow.postPin != nil {
		a.cow.postPin.rollbackUndo(&prepared.rollbackPostPinUndo)
	}
	a.cow.prepared = nil
	prepared.rollbackTxn = nil
	prepared.rollbackPostPin = nil
	a.cow.ready.Broadcast()
	return nil
}

// EphemeralCOWCommitV1 represents an unmaterialized visible COW commit that
// advances the live FreelistTxn in memory (retire, prune, and commitSeq
// horizon) without calling MaterializeCandidate or emitting on-disk freelist
// metadata pages. It is scoped to default DATA-authority stores
// (runtime.idx.primary == nil) where durable seals materialize one coalesced
// FreelistCandidateV1 at the seal boundary.
type EphemeralCOWCommitV1 struct {
	commitSeq   uint64
	retirements []COWRetirementV1
	useInterval bool
	intervalCap IntervalCapability
	capability  ReuseCapability
	applied     bool
}

// COWHighWaterV1 returns the live COW transaction's logical high-water mark,
// falling back to the latest materialized generation when no transaction is
// active.
func (a *Allocator) COWHighWaterV1() uint64 {
	if a == nil {
		return 0
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cow == nil {
		return 0
	}
	if a.cow.txn != nil {
		return a.cow.txn.highWater
	}
	if a.cow.generation != nil {
		return a.cow.generation.HighWater()
	}
	return 0
}

// PrepareEphemeralCOWCommitWithLimitsV1 validates an unmaterialized visible
// COW commit against allocator state and limits without mutating the live
// FreelistTxn or writing freelist metadata pages. ApplyEphemeralCOWCommitV1
// commits the staged retirements and prune atomically at activation time.
func (a *Allocator) PrepareEphemeralCOWCommitWithLimitsV1(commitSeq uint64, capability ReuseCapability, retirements []COWRetirementV1, limits *COWPrepareLimitsV1) (*EphemeralCOWCommitV1, uint64, error) {
	return a.prepareEphemeralCOWCommitWithLimitsV1(commitSeq, false, IntervalCapability{}, capability, retirements, limits)
}

// PrepareEphemeralCOWCommitWithIntervalLimitsV1 is the Option C variant of
// PrepareEphemeralCOWCommitWithLimitsV1.
func (a *Allocator) PrepareEphemeralCOWCommitWithIntervalLimitsV1(commitSeq uint64, capability IntervalCapability, retirements []COWRetirementV1, limits *COWPrepareLimitsV1) (*EphemeralCOWCommitV1, uint64, error) {
	return a.prepareEphemeralCOWCommitWithLimitsV1(commitSeq, true, capability, capability.ToReuseCapability(), retirements, limits)
}

func (a *Allocator) prepareEphemeralCOWCommitWithLimitsV1(commitSeq uint64, useInterval bool, intervalCap IntervalCapability, capability ReuseCapability, retirements []COWRetirementV1, limits *COWPrepareLimitsV1) (*EphemeralCOWCommitV1, uint64, error) {
	if a == nil || commitSeq == 0 {
		return nil, 0, ErrGenerationFormat
	}
	for _, r := range retirements {
		if len(r.PageIDs) == 0 {
			continue
		}
		if r.LastReachableCommitSeq == 0 {
			return nil, 0, ErrGenerationFormat
		}
		for _, id := range r.PageIDs {
			if id < 2 {
				return nil, 0, errCannotFreePageZero
			}
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cow == nil || a.cow.txn == nil {
		return nil, 0, ErrGenerationFormat
	}
	if a.cow.waitErr != nil {
		return nil, 0, a.cow.waitErr
	}
	if a.cow.prepared != nil {
		return nil, 0, ErrCOWCandidatePrepared
	}
	if err := checkCOWPrepareLimitsV1(a.cowPrepareProfileLockedV1(), retirements, 0, limits); err != nil {
		return nil, 0, err
	}
	return &EphemeralCOWCommitV1{
		commitSeq:   commitSeq,
		retirements: retirements,
		useInterval: useInterval,
		intervalCap: intervalCap,
		capability:  capability,
	}, a.cow.txn.highWater, nil
}

// ApplyEphemeralCOWCommitV1 advances the live FreelistTxn in place with the
// staged retirements, reader-pin-safe prune, and ephemeral commitSeq horizon.
// No MaterializeCandidate or ReservationLedger entry is emitted.
func (a *Allocator) ApplyEphemeralCOWCommitV1(commit *EphemeralCOWCommitV1) error {
	if a == nil || commit == nil || commit.commitSeq == 0 {
		return ErrGenerationFormat
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if commit.applied {
		return ErrCandidateConsumed
	}
	if a.cow == nil || a.cow.txn == nil {
		return ErrGenerationFormat
	}
	if a.cow.waitErr != nil {
		return a.cow.waitErr
	}
	if a.cow.prepared != nil {
		return ErrCOWCandidatePrepared
	}
	for _, retirement := range commit.retirements {
		if len(retirement.PageIDs) == 0 {
			continue
		}
		if err := a.retireCOWLocked(retirement.PageIDs, retirement.LastReachableCommitSeq); err != nil {
			return err
		}
	}
	if commit.useInterval {
		if a.cow.postPin != nil && !commit.intervalCap.blockAll && !commit.intervalCap.fallbackWatermark {
			if !a.cow.postPin.UpdateActivation(commit.commitSeq, commit.intervalCap.minPointPin) {
				a.cow.postPin.TrimAboveHighWater(a.cow.txn.highWater)
			}
		}
		a.cow.postPin.PruneTxnWithIntervalCapability(a.cow.txn, commit.intervalCap)
	} else {
		a.cow.txn.PruneWithCapability(commit.capability)
	}
	if commit.commitSeq > a.cow.ephemeralCommitSeq {
		a.cow.ephemeralCommitSeq = commit.commitSeq
	}
	a.cow.hasLastReuseCap = true
	a.cow.lastReuseCap = commit.capability
	a.cow.lastReuseLag = a.cow.txn.stats.ReuseLag
	if a.cow.txn.root != nil {
		a.stats.FreeIDs = a.cow.txn.root.freeCount
		a.stats.RetiredIDs = a.cow.txn.root.retiredCount
	}
	// Release prepare-only buffers now that the commit is applied; keep the
	// handle itself because seal preparation checks member.ephemeral != nil.
	commit.retirements = nil
	commit.intervalCap = IntervalCapability{}
	commit.capability = ReuseCapability{}
	commit.applied = true
	a.cow.ready.Broadcast()
	return nil
}

// ActivateCOWCandidateV1 makes a prepared allocator generation visible to
// subsequent builders without claiming that its durable root has published.
// The exact candidate remains ledger-owned until PublishActivatedCOWThroughV1
// consumes it. This split is what permits several visible COW generations to
// accumulate behind one dependency-closed durable-root publication.
func (a *Allocator) ActivateCOWCandidateV1(prepared *PreparedCOWCandidateV1) error {
	if a == nil || prepared == nil || prepared.candidate == nil || prepared.candidate.Generation() == nil {
		return ErrGenerationFormat
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cow == nil || a.cow.prepared != prepared || prepared.activated || prepared.published {
		return ErrCandidateConsumed
	}
	if a.cow.waitErr != nil {
		return a.cow.waitErr
	}
	generation := prepared.candidate.Generation()
	next, err := BeginCandidateV1(generation, generation.GenerationRef(), a.cow.ledger)
	if err != nil {
		return err
	}
	if err := a.cow.ledger.MarkVisible(prepared.candidateID); err != nil {
		return err
	}
	a.cow.generation = generation
	a.cow.txn = next
	a.cow.prepared = nil
	if generation.CommitSeq() > a.cow.ephemeralCommitSeq {
		a.cow.ephemeralCommitSeq = generation.CommitSeq()
	}
	a.cow.activated = append(a.cow.activated, prepared)
	prepared.rollbackTxn = nil
	prepared.rollbackPostPin = nil
	if a.cow.postPin != nil {
		a.cow.postPin.commitUndo(&prepared.rollbackPostPinUndo)
	}
	prepared.activated = true
	a.recordGenerationMetadataPostPinLocked(generation)
	a.stats.FreeIDs = generation.FreeCount()
	a.cow.ready.Broadcast()
	return nil
}

func (a *Allocator) recordGenerationMetadataPostPinLocked(generation *FreelistGenerationV1) {
	if a.cow == nil || a.cow.postPin == nil || !a.cow.postPin.Enabled() || generation == nil {
		return
	}
	if a.cow.postPin.Active() {
		for _, item := range generation.record.pendingMetadata() {
			a.cow.postPin.RecordRetire(item.id, item.lastReachableCommitSeq)
		}
	}
	genSeq := generation.CommitSeq()
	if genSeq == 0 {
		return
	}
	for _, id := range generation.metadataPages {
		a.cow.postPin.RecordAlloc(id, genSeq)
	}
}

// PublishActivatedCOWPrefixV1 consumes exactly the caller-proven ordered
// visible prefix after the matching durable meta is stable. Missing,
// reordered, or extra members are rejected before the ledger or allocator is
// mutated. Newer activated generations remain reserved.
func (a *Allocator) PublishActivatedCOWPrefixV1(prefix []*PreparedCOWCandidateV1, nextCapability ReuseCapability) error {
	if a == nil || len(prefix) == 0 {
		return ErrGenerationFormat
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.publishActivatedCOWPrefixLockedV1(prefix, false, IntervalCapability{}, nextCapability)
}

// PublishActivatedCOWPrefixWithIntervalV1 is the Option C variant of
// PublishActivatedCOWPrefixV1.
func (a *Allocator) PublishActivatedCOWPrefixWithIntervalV1(prefix []*PreparedCOWCandidateV1, nextCapability IntervalCapability) error {
	if a == nil || len(prefix) == 0 {
		return ErrGenerationFormat
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.publishActivatedCOWPrefixLockedV1(prefix, true, nextCapability, nextCapability.ToReuseCapability())
}

func (a *Allocator) publishActivatedCOWPrefixLockedV1(prefix []*PreparedCOWCandidateV1, useInterval bool, intervalCap IntervalCapability, nextCapability ReuseCapability) error {
	if a.cow == nil {
		return ErrCandidateConsumed
	}
	if a.cow.waitErr != nil {
		return a.cow.waitErr
	}
	if len(prefix) > len(a.cow.activated) {
		return ErrCandidateConsumed
	}
	for i, prepared := range prefix {
		if prepared == nil || !prepared.activated || prepared.published {
			return ErrGenerationFormat
		}
		if a.cow.activated[i] != prepared {
			return fmt.Errorf("%w: activated prefix member %d does not match", ErrCandidateConsumed, i)
		}
	}
	prepared := prefix[len(prefix)-1]
	generation := prepared.candidate.Generation()
	if generation == nil {
		return ErrGenerationFormat
	}
	if err := a.validateCOWPhysicalTailLockedV1(generation.HighWater()); err != nil {
		return err
	}
	ids := make([]CandidateIDV1, len(prefix))
	for i, candidate := range prefix {
		ids[i] = candidate.candidateID
	}
	if err := a.cow.ledger.PublishBatch(ids); err != nil {
		return err
	}
	for _, candidate := range prefix {
		candidate.published = true
	}
	copy(a.cow.activated, a.cow.activated[len(prefix):])
	clear(a.cow.activated[len(a.cow.activated)-len(prefix):])
	a.cow.activated = a.cow.activated[:len(a.cow.activated)-len(prefix)]
	// The live transaction may already be based on a newer visible generation.
	// Pruning it with the newly advanced recovery horizon is conservative and
	// does not alter any immutable activated generation.
	if useInterval {
		if a.cow.postPin != nil && !intervalCap.blockAll && !intervalCap.fallbackWatermark {
			curSeq := generation.CommitSeq()
			if a.cow.generation != nil && a.cow.generation.CommitSeq() > curSeq {
				curSeq = a.cow.generation.CommitSeq()
			}
			if a.cow.ephemeralCommitSeq > curSeq {
				curSeq = a.cow.ephemeralCommitSeq
			}
			if !a.cow.postPin.UpdateActivation(curSeq, intervalCap.minPointPin) {
				a.cow.postPin.TrimAboveHighWater(a.cow.txn.highWater)
			}
		}
		a.cow.postPin.PruneTxnWithIntervalCapability(a.cow.txn, intervalCap)
	} else {
		a.cow.txn.PruneWithCapability(nextCapability)
	}
	a.cow.hasLastReuseCap = true
	a.cow.lastReuseCap = nextCapability
	a.cow.lastReuseLag = a.cow.txn.stats.ReuseLag
	a.cow.ready.Broadcast()
	return nil
}

// ValidateCOWPhysicalTailV1 proves that the physical pager covers required
// publication state. Trailing physical pages beyond requiredHighWater are
// valid unallocated slack (allowing logical highWater contraction and
// in-progress generations).
func (a *Allocator) ValidateCOWPhysicalTailV1(requiredHighWater uint64) error {
	if a == nil || a.pager == nil {
		return ErrGenerationFormat
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.validateCOWPhysicalTailLockedV1(requiredHighWater)
}

func (a *Allocator) validateCOWPhysicalTailLockedV1(requiredHighWater uint64) error {
	if a.cow == nil || a.cow.txn == nil {
		return ErrGenerationFormat
	}
	pageCount := a.pager.PageCount()
	if pageCount < requiredHighWater {
		return fmt.Errorf("%w: pager pages %d do not cover activated generation high-water %d", ErrGenerationFormat, pageCount, requiredHighWater)
	}
	return nil
}

// PublishActivatedCOWThroughV1 is the compatibility form for callers that
// identify an activated prefix by its final member. New durable-root code
// should pass its complete sealed prefix to PublishActivatedCOWPrefixV1.
func (a *Allocator) PublishActivatedCOWThroughV1(prepared *PreparedCOWCandidateV1, nextCapability ReuseCapability) error {
	if a == nil || prepared == nil {
		return ErrGenerationFormat
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cow == nil {
		return ErrCandidateConsumed
	}
	through := -1
	for i, candidate := range a.cow.activated {
		if candidate == prepared {
			through = i
			break
		}
	}
	if through < 0 {
		return ErrCandidateConsumed
	}
	return a.publishActivatedCOWPrefixLockedV1(a.cow.activated[:through+1], false, IntervalCapability{}, nextCapability)
}

// FailCOWCandidateV1 preserves the exact prepared candidate for close/reopen
// ownership while failing and waking allocator calls that were already
// admitted before durable-root publication became unrecoverable in-process.
// It is idempotent for the same prepared candidate.
func (a *Allocator) FailCOWCandidateV1(prepared *PreparedCOWCandidateV1, cause error) error {
	if a == nil || prepared == nil || cause == nil {
		return ErrGenerationFormat
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cow == nil {
		return ErrCandidateConsumed
	}
	owned := a.cow.prepared == prepared
	if !owned {
		for _, candidate := range a.cow.activated {
			if candidate == prepared {
				owned = true
				break
			}
		}
	}
	if !owned {
		return ErrCandidateConsumed
	}
	if a.cow.waitErr == nil {
		a.cow.waitErr = cause
	}
	a.cow.ready.Broadcast()
	return nil
}

func (a *Allocator) PublishCOWCandidateV1(prepared *PreparedCOWCandidateV1, nextCapability ReuseCapability) error {
	return a.publishCOWCandidateV1(prepared, false, IntervalCapability{}, nextCapability)
}

// PublishCOWCandidateWithIntervalV1 is the Option C variant of
// PublishCOWCandidateV1.
func (a *Allocator) PublishCOWCandidateWithIntervalV1(prepared *PreparedCOWCandidateV1, nextCapability IntervalCapability) error {
	return a.publishCOWCandidateV1(prepared, true, nextCapability, nextCapability.ToReuseCapability())
}

func (a *Allocator) publishCOWCandidateV1(prepared *PreparedCOWCandidateV1, useInterval bool, intervalCap IntervalCapability, nextCapability ReuseCapability) error {
	if prepared == nil || prepared.candidate == nil || prepared.candidate.Generation() == nil {
		return ErrGenerationFormat
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cow == nil || a.cow.prepared != prepared || prepared.activated || prepared.published {
		return ErrCandidateConsumed
	}
	if a.cow.waitErr != nil {
		return a.cow.waitErr
	}
	generation := prepared.candidate.Generation()
	if pageCount := a.pager.PageCount(); pageCount != generation.HighWater() {
		return fmt.Errorf("%w: pager pages %d do not match prepared generation high-water %d", ErrGenerationFormat, pageCount, generation.HighWater())
	}
	if err := a.cow.ledger.MarkVisible(prepared.candidateID); err != nil {
		return err
	}
	if err := a.cow.ledger.Publish(prepared.candidateID); err != nil {
		return err
	}
	next, err := BeginCandidateV1(generation, prepared.candidate.GenerationRef(), a.cow.ledger)
	if err != nil {
		return err
	}
	if useInterval {
		if a.cow.postPin != nil && !intervalCap.blockAll && !intervalCap.fallbackWatermark {
			if !a.cow.postPin.UpdateActivation(generation.CommitSeq(), intervalCap.minPointPin) {
				a.cow.postPin.TrimAboveHighWater(next.highWater)
			}
		}
		a.cow.postPin.PruneTxnWithIntervalCapability(next, intervalCap)
	} else {
		next.PruneWithCapability(nextCapability)
	}
	a.cow.hasLastReuseCap = true
	a.cow.lastReuseCap = nextCapability
	a.cow.lastReuseLag = next.stats.ReuseLag
	a.cow.generation = generation
	a.cow.txn = next
	a.cow.prepared = nil
	if generation.CommitSeq() > a.cow.ephemeralCommitSeq {
		a.cow.ephemeralCommitSeq = generation.CommitSeq()
	}
	prepared.rollbackTxn = nil
	prepared.rollbackPostPin = nil
	if a.cow.postPin != nil {
		a.cow.postPin.commitUndo(&prepared.rollbackPostPinUndo)
	}
	prepared.activated = true
	prepared.published = true
	a.recordGenerationMetadataPostPinLocked(generation)
	a.cow.waitErr = nil
	a.stats.FreeIDs = a.cow.generation.FreeCount()
	a.cow.ready.Broadcast()
	return nil
}

func (a *Allocator) COWGenerationV1() *FreelistGenerationV1 {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cow == nil {
		return nil
	}
	return a.cow.generation
}

// PruneCOWWithIntervalV1 refreshes the live COW transaction's reuse capability
// and promotes eligible retired pages (including after two-slot checkpoint
// fallback convergence) without materializing a new generation.
func (a *Allocator) PruneCOWWithIntervalV1(intervalCap IntervalCapability) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cow == nil || a.cow.txn == nil || a.cow.prepared != nil || a.cow.waitErr != nil {
		return
	}
	if a.cow.postPin != nil && !intervalCap.blockAll && !intervalCap.fallbackWatermark {
		curSeq := a.cow.ephemeralCommitSeq
		if a.cow.generation != nil && a.cow.generation.CommitSeq() > curSeq {
			curSeq = a.cow.generation.CommitSeq()
		}
		if !a.cow.postPin.UpdateActivation(curSeq, intervalCap.minPointPin) {
			a.cow.postPin.TrimAboveHighWater(a.cow.txn.highWater)
		}
	}
	a.cow.postPin.PruneTxnWithIntervalCapability(a.cow.txn, intervalCap)
	a.cow.hasLastReuseCap = true
	a.cow.lastReuseCap = intervalCap.ToReuseCapability()
	a.cow.lastReuseLag = a.cow.txn.stats.ReuseLag
	if a.cow.txn.root != nil {
		a.stats.FreeIDs = a.cow.txn.root.freeCount
		a.stats.RetiredIDs = a.cow.txn.root.retiredCount
	}
}

// PruneCOWV1 refreshes the live COW transaction's single-watermark reuse
// capability and promotes eligible retired pages without materializing a new
// generation.
func (a *Allocator) PruneCOWV1(capability ReuseCapability) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cow == nil || a.cow.txn == nil || a.cow.prepared != nil || a.cow.waitErr != nil {
		return
	}
	a.cow.txn.PruneWithCapability(capability)
	a.cow.hasLastReuseCap = true
	a.cow.lastReuseCap = capability
	a.cow.lastReuseLag = a.cow.txn.stats.ReuseLag
	if a.cow.txn.root != nil {
		a.stats.FreeIDs = a.cow.txn.root.freeCount
		a.stats.RetiredIDs = a.cow.txn.root.retiredCount
	}
}
