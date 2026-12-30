package db

import (
	"context"
	"time"

	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/transactionowner"
)

// NativeCommandWALCompletion is transient request ownership through the ordinary
// public group's final ACK. It owns neither a command nor an engine version.
type NativeCommandWALCompletion interface {
	RegisterNativeCommandWAL(func(bool) (uint64, error)) error
	CompleteNativeCommandWAL(error) (NativeCommandWALCompletionResult, error)
	ReleaseNativeCommandWAL()
}

// NativeCommandWALSpareCompletion optionally accepts a pre-reserved ordinary
// accepted-prefix spare ticket so durable native commits can supply the group
// barrier without reserving a second ticket under held publication/writer gates.
type NativeCommandWALSpareCompletion interface {
	RegisterNativeCommandWALWithSpare(func(bool) (uint64, error), rootpublication.AcceptedTicket) error
}

// NativeCommandWALWaveMember describes one wave member's CommandWAL append
// callback and optional pre-reserved barrier spare ticket for
// NativeCommandWALWaveCompletion.RegisterNativeCommandWALWave.
//
// Intent and SharesGuard optionally enable the zero-copy vectored wave append
// path when called through
// NativeCommandWALVectoredWaveCompletion.RegisterNativeCommandWALWaveWithGuard
// and every member in a wave (len >= 2) supplies a non-nil Intent and sets
// SharesGuard = true. The wave-level acquireGuard callback is always invoked
// strictly AFTER acquiring commandWALPublicOperationGate.RLock and
// commandWALPublicPublishMu.Lock, preventing lock-order inversion and
// eliminating ignored per-member callbacks by construction. Callers that use
// RegisterNativeCommandWALWave, pass acquireGuard == nil, or leave any member's
// Intent nil or SharesGuard false transparently retain the sequential
// AppendFrame(false) path.
//
// RecordAssigned is optionally invoked on the vectored path once per assigned
// member right after AppendNativeWaveParticipants returns assigned LSNs (with
// the append error, if any) so callers can record accepted-prefix and receipt
// state without re-entering AppendFrame. It is not called on the sequential
// AppendFrame fallback path (where AppendFrame already owns receipt recording).
type NativeCommandWALWaveMember struct {
	Completion     NativeCommandWALCompletion
	AppendFrame    func(bool) (uint64, error)
	Spare          rootpublication.AcceptedTicket
	Intent         *CommandWALIntent
	RecordAssigned func(CommandWALLSNRange, error) error
	SharesGuard    bool
}

// NativeCommandWALWaveCompletion is an optional extension implemented by the
// public CommandWAL completion adapter to register a multi-member native wave
// under ONE operation-gate RLock -> ONE publish-mu Lock hold, deduplicating
// barrierSpare (passing at most one spare to pendingBarrier and cleanly
// cancelling surplus spares) and returning an unlock closure that releases
// publish-mu then operation-gate in strict LIFO order after atomic cut install.
type NativeCommandWALWaveCompletion interface {
	RegisterNativeCommandWALWave(members []NativeCommandWALWaveMember) (assignedCount int, unlock func(), err error)
}

// NativeCommandWALVectoredWaveCompletion extends
// NativeCommandWALWaveCompletion with a single wave-level staging-guard
// acquisition callback for zero-copy vectored wave append.
type NativeCommandWALVectoredWaveCompletion interface {
	RegisterNativeCommandWALWaveWithGuard(members []NativeCommandWALWaveMember, acquireGuard func() (*CommandWALStagingGuardV1, error)) (assignedCount int, unlock func(), err error)
}

// NativeCommandWALTicketProvider optionally exposes the monotonic command-WAL
// group-commit ticket assigned to a registered native publication.
type NativeCommandWALTicketProvider interface {
	NativeCommandWALTicket() uint64
}

// NativeCommandWALTicketTracker optionally exposes read-only monotonic
// command-WAL ticket queries and durability waits for MVCC Early Lock Release.
// Implementations must never force a sync or mutate publication ordering.
type NativeCommandWALTicketTracker interface {
	CurrentCommandWALTicket() uint64
	AwaitCommandWALTicketDurable(ticket uint64) error
}

// NativeCommandWALTicketContextTracker optionally extends
// NativeCommandWALTicketTracker with a context-cancellable durability wait so
// cancellation releases the waiter without leaking goroutines.
type NativeCommandWALTicketContextTracker interface {
	AwaitCommandWALTicketDurableContext(ctx context.Context, ticket uint64) error
}

// NativeCommandWALCompletionResult reports the assignment and wait of this
// actual public registration. Several waits can share one physical sync.
type NativeCommandWALCompletionResult struct {
	AssignedLSN, WaitNanos           uint64
	WaitAttempted, PhysicalCompleted bool
}

// NativeJournalCompletion belongs to one mutation result. The owner token
// carries no DB, request, engine state or lifetime authority.
type NativeJournalCompletion struct {
	owner                          *transactionowner.Owner
	assignedLSN, waitNanos         uint64
	installed, attempted, physical bool
}

func (r NativeJournalCompletion) Selected() bool { return r.owner != nil }

// Installed reports a proven logical outcome independently of the ACK.
func (r NativeJournalCompletion) Installed() bool { return r.installed }

func (r NativeJournalCompletion) Attempted() bool     { return r.attempted }
func (r NativeJournalCompletion) Completed() bool     { return r.physical && r.assignedLSN != 0 }
func (r NativeJournalCompletion) AssignedLSN() uint64 { return r.assignedLSN }
func (r NativeJournalCompletion) WaitNanos() uint64   { return r.waitNanos }

// WithoutSuccess preserves failure provenance when checked cleanup fails.
func (r NativeJournalCompletion) WithoutSuccess() NativeJournalCompletion {
	r.physical = false
	return r
}

// NativeJournalCompletionOwner lends the public lifecycle through a selected
// mutation's completion. The original bridge is bound during public Open.
type NativeJournalCompletionOwner interface {
	CanShareNativeJournalCompletion(*DB, *transactionowner.Owner) bool
	TryBeginNativeJournalCompletion(*DB, *transactionowner.Owner) (bool, error)
	EndNativeJournalCompletion()
}

// NativeCommandWALGroupCommitActive reports whether durable command-WAL group
// commit is active on this backend so collection-level update coalescers do not
// serialize concurrent commits ahead of the group-commit barrier.
func (db *DB) NativeCommandWALGroupCommitActive() bool {
	return db != nil && db.commandWAL && db.resolvedProfile == ProfileCommandWALDurable && db.nativeCommandWALCompletion != nil
}

// CurrentCommandWALTicket returns the highest allocated command-WAL
// group-commit ticket (0 when group commit is inactive or no ticket exists).
// Callers use this after capturing a snapshot to bound ELR commit dependencies.
func (db *DB) CurrentCommandWALTicket() uint64 {
	if db == nil || !db.commandWAL || db.resolvedProfile != ProfileCommandWALDurable {
		return 0
	}
	if tracker, ok := db.nativeCommandWALCompletion.(NativeCommandWALTicketTracker); ok {
		return tracker.CurrentCommandWALTicket()
	}
	return 0
}

// AwaitCommandWALTicketDurable blocks outside caller locks until ticket has
// completed durable WAL sync or the group enters a terminal error state.
// It never forces a sync or mutates publication ordering.
func (db *DB) AwaitCommandWALTicketDurable(ticket uint64) error {
	if ticket == 0 || db == nil || !db.commandWAL || db.resolvedProfile != ProfileCommandWALDurable {
		return nil
	}
	if tracker, ok := db.nativeCommandWALCompletion.(NativeCommandWALTicketTracker); ok {
		return tracker.AwaitCommandWALTicketDurable(ticket)
	}
	return nil
}

// AwaitCommandWALTicketDurableContext blocks outside caller locks until ticket
// has completed durable WAL sync, the group enters a terminal error state, or
// ctx is canceled. It never forces a sync or mutates publication ordering.
func (db *DB) AwaitCommandWALTicketDurableContext(ctx context.Context, ticket uint64) error {
	if ticket == 0 || db == nil || !db.commandWAL || db.resolvedProfile != ProfileCommandWALDurable {
		return nil
	}
	if tracker, ok := db.nativeCommandWALCompletion.(NativeCommandWALTicketContextTracker); ok {
		return tracker.AwaitCommandWALTicketDurableContext(ctx, ticket)
	}
	return db.AwaitCommandWALTicketDurable(ticket)
}

// AnnounceNativeDurableWaiter announces a durable native producer queued on a
// collection-level serialization gate before CommitNative so the public group
// commit leader observes peer demand instead of treating an active commit as an
// uncontended singleton. The returned release func must be called on every exit.
func (db *DB) AnnounceNativeDurableWaiter() func() {
	if !db.NativeCommandWALGroupCommitActive() {
		return nil
	}
	c, err := db.nativeCommandWALCompletion.PrepareNativeCommandWAL(0, true)
	if err != nil || c == nil {
		return nil
	}
	return c.ReleaseNativeCommandWAL
}

// CanShareNativeCommandWALPrefix is a scheduling snapshot. Real mutation and
// fallback fence admission authenticate again under the public lifecycle.
func (db *DB) CanShareNativeCommandWALPrefix() bool {
	if db == nil || db.privateCOWOwner == nil {
		return false
	}
	bridge, ok := db.nativeCommandWALCompletion.(NativeJournalCompletionOwner)
	return ok && bridge.CanShareNativeJournalCompletion(db, db.privateCOWOwner)
}

// CanShareNativeCommandWALPrefixForOwner reads durable writer eligibility for
// scheduling under the original public owner's short lifecycle lease.
func (db *DB) CanShareNativeCommandWALPrefixForOwner(owner *transactionowner.Owner) bool {
	if db == nil || !db.teardownMu.TryRLock() {
		return false
	}
	defer db.teardownMu.RUnlock()
	return owner != nil && owner == db.privateCOWOwner && db.nativeSemanticActive.Load() && !db.closing.Load() &&
		db.resolvedProfile == ProfileCommandWALDurable && db.commandWAL && db.commandJournal != nil &&
		db.commandJournalPool == nil &&
		db.commandWALPoisonedError() == nil && db.commandJournal.CanShareFixedWriter()
}

// BeginNativeJournalCompletion revalidates the actual admitted native command
// before the caller acquires its writer, publication and raw locks. Unknown
// bridges cannot issue receipts. EndNativeJournalCompletion releases the lease.
func (db *DB) BeginNativeJournalCompletion(owner *transactionowner.Owner, intent *CommandWALIntent) (NativeJournalCompletion, NativeJournalCompletionOwner, error) {
	if db == nil || owner == nil || owner != db.privateCOWOwner ||
		intent == nil || intent.inner.fromReplay || intent.AssignedLSN() != 0 || !intent.inner.trustedPayload ||
		len(intent.inner.durablePrefixGroup) != 0 || intent.RequestsExactSeal() || intent.inner.scope != commitlog.CommandScopeCollection {
		return NativeJournalCompletion{}, nil, nil
	}
	insert := intent.inner.kind == commitlog.CommandKindCollectionInsertBatchByID && intent.inner.payloadFormat == commitlog.PayloadFormatCollectionInsertBatchByIDV1
	if !insert && !intent.IsNewNativeBSONUpdate() {
		return NativeJournalCompletion{}, nil, nil
	}
	bridge, ok := db.nativeCommandWALCompletion.(NativeJournalCompletionOwner)
	if !ok {
		return NativeJournalCompletion{}, nil, nil
	}
	eligible, err := bridge.TryBeginNativeJournalCompletion(db, owner)
	if err != nil || !eligible {
		return NativeJournalCompletion{}, nil, err
	}
	return NativeJournalCompletion{owner: owner}, bridge, nil
}

// CompleteNativeJournalCompletion accepts only the original mutation's
// installed assignment and successful wait on that same assigned frame.
func (db *DB) CompleteNativeJournalCompletion(r NativeJournalCompletion, publication NativePublicationResult, completion NativeCommandWALCompletionResult) NativeJournalCompletion {
	if !db.OwnsNativeJournalCompletion(r) {
		return NativeJournalCompletion{}
	}
	r.assignedLSN = publication.AssignedLSN
	r.attempted, r.waitNanos = completion.WaitAttempted, completion.WaitNanos
	r.installed = r.assignedLSN != 0 && completion.AssignedLSN == r.assignedLSN &&
		publication.Assigned && publication.LogicalInstalled
	r.physical = r.installed && r.attempted && completion.PhysicalCompleted &&
		publication.WALCompleted && publication.WALStable && !publication.Uncertain
	return r
}

func (db *DB) OwnsNativeJournalCompletion(r NativeJournalCompletion) bool {
	return db != nil && r.Selected() && r.owner == db.privateCOWOwner
}

// NativeCommandWALCompletionBridge is bound once by public Open. Direct backend
// constructors have no bridge and retain their original inline sync behavior.
type NativeCommandWALCompletionBridge interface {
	NativeCommandWALCompletionBytes() uint64
	PrepareNativeCommandWAL(int, bool) (NativeCommandWALCompletion, error)
}

func (db *DB) BindNativeCommandWALCompletion(owner *transactionowner.Owner, bridge NativeCommandWALCompletionBridge) error {
	if db == nil || owner == nil || db.privateCOWOwner != owner || bridge == nil || db.nativeCommandWALCompletion != nil {
		return ErrNativeSemanticUnsupported
	}
	db.nativeCommandWALCompletion = bridge
	return nil
}

// NativeCommandWALPrefixEligible checks the original active native owner and
// the open journal's actual container. Relaxed owners keep their root checkpoint
// boundary, including stores that retain a fixed segment from an earlier policy.
func (db *DB) NativeCommandWALPrefixEligible(owner *transactionowner.Owner) (bool, error) {
	if db == nil {
		return false, ErrClosed
	}
	db.teardownMu.RLock()
	defer db.teardownMu.RUnlock()
	if err := db.checkNativeJournalOwner(); err != nil {
		return false, err
	}
	if owner == nil || owner != db.privateCOWOwner {
		return false, ErrNativeSemanticUnsupported
	}
	fixed, err := db.nativeJournalFixedWriter()
	return fixed && db.resolvedProfile == ProfileCommandWALDurable, err
}

// SyncNativeCommandWALPrefix delegates admission and physical completion to the
// original public owner. A healthy capability miss permits a root checkpoint.
func (db *DB) SyncNativeCommandWALPrefix() (selected bool, err error) {
	if db == nil {
		return false, ErrClosed
	}
	syncer, ok := db.nativeCommandWALCompletion.(interface {
		SyncNativeCommandWALPrefix() (bool, error)
	})
	if db.resolvedProfile == ProfileCommandWALDurable && ok {
		// The public callback admits under its own lifecycle before it consults
		// this backend. Taking teardown here would reverse that lock order.
		return syncer.SyncNativeCommandWALPrefix()
	}
	db.teardownMu.RLock()
	defer db.teardownMu.RUnlock()
	if err := db.checkNativeJournalOwner(); err != nil {
		return false, err
	}
	_, err = db.nativeJournalFixedWriter()
	return false, err
}

// nativeJournalFixedWriter checks the active writer under teardownMu.
func (db *DB) nativeJournalFixedWriter() (bool, error) {
	if !db.commandWAL {
		return false, nil
	}
	if db.commandJournal == nil {
		return false, db.commandWALJournalUnavailableError()
	}
	if db.commandJournalPool != nil {
		return db.commandJournalPool.HasDurablePrefixWriter()
	}
	return db.commandJournal.HasDurablePrefixWriter()
}

// checkNativeJournalOwner checks an already active cache owner under teardownMu.
func (db *DB) checkNativeJournalOwner() error {
	if db.closing.Load() {
		return ErrClosed
	}
	if err := db.commandWALPoisonedError(); err != nil {
		return err
	}
	if !db.nativeSemanticActive.Load() {
		return ErrNativeSemanticUnsupported
	}
	return db.ActivateNativeSemanticOwner()
}

// NativeCommandWALCompletionFor authenticates the original unassigned intent.
// Already-combined publications keep their existing synchronous ordinal path.
func (db *DB) NativeCommandWALCompletionFor(owner *transactionowner.Owner, intent *CommandWALIntent, requestedSync bool) (NativeCommandWALCompletionBridge, bool, error) {
	if err := db.ValidateNativeCommandIntent(owner, intent); err != nil {
		return nil, false, err
	}
	durable := commandWALIntentPublishSync(intent, requestedSync)
	if len(intent.inner.durablePrefixGroup) != 0 || intent.inner.fromReplay || !durable {
		return nil, durable, nil
	}
	return db.nativeCommandWALCompletion, durable, nil
}

// IsNewNativeBSONUpdate identifies the original singleton append class. The
// producer separately proves the prepared collection and roots are covered.
func (intent *CommandWALIntent) IsNewNativeBSONUpdate() bool {
	return intent != nil && !intent.inner.fromReplay && intent.AssignedLSN() == 0 && intent.inner.trustedPayload &&
		len(intent.inner.durablePrefixGroup) == 0 && !intent.RequestsExactSeal() &&
		intent.inner.kind == commitlog.CommandKindCollectionUpdateBatchByID &&
		intent.inner.scope == commitlog.CommandScopeCollection &&
		intent.inner.payloadFormat == commitlog.PayloadFormatCollectionUpdateBatchByIDV1
}

// SyncPrivateCOWGenerationWAL gives the relaxed generation worker the same
// physical WAL flush as FlushCommandWAL(true). Capture flushes and pins the
// exact active segment before unlocking the journal. Its sync does not cover
// retired segments, close dependency debt, append a barrier, or advance W.
func (db *DB) SyncPrivateCOWGenerationWAL(owner *transactionowner.Owner) error {
	if db == nil || owner == nil || owner != db.privateCOWOwner || !db.commandWAL || db.durability != DurabilityWALOnRelaxed {
		return ErrNativeSemanticUnsupported
	}
	db.teardownMu.RLock()
	defer db.teardownMu.RUnlock()
	if db.closing.Load() {
		return ErrClosed
	}
	if err := db.commandWALPoisonedError(); err != nil {
		return err
	}
	if db.commandJournal == nil {
		return db.commandWALJournalUnavailableError()
	}
	started := time.Now()
	var err error
	if db.commandJournalPool != nil {
		err = db.commandJournalPool.FlushObserved(true)
	} else {
		var target *commitlog.CapturedSync
		target, err = db.commandJournal.CaptureSync(nil)
		if err == nil {
			defer target.Release()
			err = target.Sync()
		}
	}
	if err == nil && db.testFailCommandWALFlush.Load() {
		err = errTestCommandWALFlushFailpoint
	}
	if err != nil {
		db.commandWALFlushPoisoned.Store(true)
	}
	db.observeCommandWALFlush(commandWALAppendStatsBarrier, true, time.Since(started))
	if err != nil {
		return err
	}
	return db.commandWALPoisonedError()
}

// FlushPrivateCOWCommandWALBarrier closes the exact dependency-complete prefix
// after all original installers have released raw. No legacy drain can run.
func (db *DB) FlushPrivateCOWCommandWALBarrier(owner *transactionowner.Owner) (CommandWALBarrierResult, error) {
	if db == nil || owner == nil || owner != db.privateCOWOwner {
		return CommandWALBarrierResult{}, ErrNativeSemanticUnsupported
	}
	db.teardownMu.RLock()
	if db.closing.Load() {
		db.teardownMu.RUnlock()
		return CommandWALBarrierResult{}, ErrClosed
	}
	db.commandWALRawPublishMu.Lock()
	defer db.unlockCommandWALRawPublishWithTeardown()
	if db.closing.Load() {
		return CommandWALBarrierResult{}, ErrClosed
	}
	return db.flushCommandWALBarrierLocked(true, owner)
}

// AppendNativeDurablePrefixParticipant uses the SAME authenticated staging
// ownership but defers durability to the public group's owned prefix barrier.
// capturedDurable selects the singleton frame class, never physical sync.
// Profile-forced durability remains the caller's completion obligation.
func (guard *CommandWALStagingGuardV1) AppendNativeDurablePrefixParticipant(intent *CommandWALIntent, capturedDurable bool) (CommandWALLSNRange, error) {
	if guard == nil || guard.ownership == nil {
		return CommandWALLSNRange{}, ErrClosed
	}
	held := guard.ownership
	held.mu.Lock()
	defer held.mu.Unlock()
	if !held.active || held.db == nil || held.privateOwner == nil || held.privateOwner != held.db.privateCOWOwner || held.intent != nil || intent == nil || intent.AssignedLSN() != 0 || intent.staged() || intent.inner.fromReplay || len(intent.inner.durablePrefixGroup) != 0 {
		return CommandWALLSNRange{}, ErrCommandWALRejected
	}
	if err := held.db.ValidateNativeCommandIntent(held.privateOwner, intent); err != nil {
		return CommandWALLSNRange{}, err
	}
	intent.inner.privateCOWOwner = held.privateOwner
	intent.inner.capturedDurable = capturedDurable
	intent.inner.deferredDurableParticipant = !capturedDurable
	lsn, err := held.db.appendCommandWALIntent(&intent.inner, false)
	intent.inner.privateCOWOwner = nil
	intent.inner.deferredDurableParticipant = false
	// Inner append may have assigned before a flush/dependency failure.
	if assigned := intent.AssignedLSN(); assigned != 0 {
		lsn = assigned
	}
	if lsn != 0 {
		held.intent = intent
	}
	if err == nil && lsn != 0 {
		intent.inner.staged = true
	}
	return CommandWALLSNRange{First: lsn, Last: lsn}, err
}

// AppendNativeWaveParticipant appends one native flat-combiner wave member's
// CommandWAL intent under the shared staging guard held across the wave. Unlike
// AppendNativeDurablePrefixParticipant / AppendWithAssignedRange, it permits
// sequential non-finalizer intents on the same private COW guard while
// preserving identical validation, privateCOWOwner binding, and deferred/relaxed
// durability semantics.
func (guard *CommandWALStagingGuardV1) AppendNativeWaveParticipant(intent *CommandWALIntent, hasBridge, syncOrCapturedDurable bool) (CommandWALLSNRange, error) {
	if guard == nil || guard.ownership == nil {
		return CommandWALLSNRange{}, ErrClosed
	}
	held := guard.ownership
	held.mu.Lock()
	defer held.mu.Unlock()
	if !held.active || held.db == nil || held.privateOwner == nil || held.privateOwner != held.db.privateCOWOwner || intent == nil || intent.AssignedLSN() != 0 || intent.staged() || intent.inner.fromReplay || len(intent.inner.durablePrefixGroup) != 0 {
		return CommandWALLSNRange{}, ErrCommandWALRejected
	}
	if err := held.db.ValidateNativeCommandIntent(held.privateOwner, intent); err != nil {
		return CommandWALLSNRange{}, err
	}
	intent.inner.privateCOWOwner = held.privateOwner
	defer func() {
		intent.inner.privateCOWOwner = nil
		intent.inner.deferredDurableParticipant = false
	}()
	if hasBridge {
		intent.inner.capturedDurable = syncOrCapturedDurable
		intent.inner.deferredDurableParticipant = !syncOrCapturedDurable
		lsn, err := held.db.appendCommandWALIntent(&intent.inner, false)
		if assigned := intent.AssignedLSN(); assigned != 0 {
			lsn = assigned
		}
		if err == nil && lsn != 0 {
			intent.inner.staged = true
		}
		return CommandWALLSNRange{First: lsn, Last: lsn}, err
	}
	lsn, err := held.db.AppendStagedCommandWALIntent(intent, syncOrCapturedDurable)
	if actual := intent.AssignedLSN(); actual != 0 {
		lsn = actual
	}
	return CommandWALLSNRange{First: lsn, Last: lsn}, err
}
