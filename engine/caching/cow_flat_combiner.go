package caching

import (
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"treedb.dev/engine/batch"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/transactionowner"
	"treedb.dev/internal/txnhistory"
	"treedb.dev/internal/valuelog"
)

const (
	cowFlatCombinerMaxGroup        = 32
	cowFlatCombinerMaxGroupEntries = 4096
)

// cowCombinerReq represents one eligible relaxed raw-KV cow_btree batch
// waiting on b.db.cow.writerMu flat combining. Pooled via cowCombinerReqPool
// so contended waves incur no per-request channel or struct allocations;
// uncontended c=1 calls bypass the pool entirely.
type cowCombinerReq struct {
	b                  *Batch
	syncWrite          bool
	allDeletes         bool
	durability         journalDurability
	debugPtr           bool
	valueLogEnabled    bool
	eligibleIdxs       []int
	preflight          *cowGenerationPreflight
	hasCommandWAL      bool
	promoted           bool
	fallbackStandalone bool
	err                error
	done               chan struct{}
	next               *cowCombinerReq
}

var cowCombinerReqPool = sync.Pool{
	New: func() any {
		return &cowCombinerReq{
			done: make(chan struct{}, 1),
		}
	},
}

func acquireCOWCombinerReq(
	b *Batch,
	syncWrite bool,
	allDeletes bool,
	durability journalDurability,
	debugPtr bool,
	valueLogEnabled bool,
	eligibleIdxs []int,
	preflight *cowGenerationPreflight,
) *cowCombinerReq {
	r := cowCombinerReqPool.Get().(*cowCombinerReq)
	r.b = b
	r.syncWrite = syncWrite
	r.allDeletes = allDeletes
	r.durability = durability
	r.debugPtr = debugPtr
	r.valueLogEnabled = valueLogEnabled
	r.eligibleIdxs = eligibleIdxs
	r.preflight = preflight
	r.hasCommandWAL = b.commandWALAppend != nil
	r.promoted = false
	r.fallbackStandalone = false
	r.err = nil
	r.next = nil
	return r
}

func releaseCOWCombinerReq(r *cowCombinerReq) {
	r.b = nil
	r.eligibleIdxs = nil
	r.preflight = nil
	r.promoted = false
	r.fallbackStandalone = false
	r.err = nil
	r.next = nil
	cowCombinerReqPool.Put(r)
}

// cowCombinerActiveGroup holds per-wave staging state while the leader holds
// db.cow.writerMu.Lock(). Storing the active pointer on db.cowCombiner avoids
// growing cowBatchState and guarantees standalone writes see nil immediately.
//
// Lock ownership:
//   - opGateUnlock (engine/kv commandWALPublicOperationGate.RUnlock) is acquired
//     at most once across the entire wave on the first public batch and released
//     after sharedGuard releases and before writerMu unlocks.
//   - sharedGuard (engine/db CommandWALStagingGuardV1 / commandWALRawPublishMu)
//     is acquired at most once across the entire wave on the first batch and
//     held continuously until publishAcceptedWave swaps c.cut and installs all
//     tickets (or unwinds).
//   - files, dictionaries, and resources are populated strictly in Step C over
//     assigned batches [0:assignedCount] so a pre-assignment failure on a later
//     batch can never leave an orphaned resource targeting a nil prepared shard.
type cowCombinerActiveGroup struct {
	cur          *Batch
	curPrepared  bool
	curFinalized bool
	hasPointers  bool
	opGateUnlock func()
	sharedGuard  *backenddb.CommandWALStagingGuardV1
	files        [][]uint32
	dictionaries [][]uint64
	resources    []*cowLiveResource
}

func (g *cowCombinerActiveGroup) ensurePointerSlices(shards int) {
	if g.files == nil {
		g.files = make([][]uint32, shards)
		g.dictionaries = make([][]uint64, shards)
	}
}

func (g *cowCombinerActiveGroup) addFile(shard int, fileID uint32) {
	g.hasPointers = true
	g.files[shard] = append(g.files[shard], fileID)
}

func (g *cowCombinerActiveGroup) addDict(shard int, dictID uint64, res *cowLiveResource) {
	g.hasPointers = true
	g.dictionaries[shard] = append(g.dictionaries[shard], dictID)
	g.resources = append(g.resources, res)
}

func (g *cowCombinerActiveGroup) hasDict(shard int, dictID uint64) bool {
	for _, id := range g.dictionaries[shard] {
		if id == dictID {
			return true
		}
	}
	return false
}

func (g *cowCombinerActiveGroup) closeUnattachedResources() {
	for _, res := range g.resources {
		if !res.attached {
			res.close()
		}
	}
}

// COWCombinerWaveActive reports whether b is currently executing as a member
// of an active cowFlatCombiner wave owned by owner.
func (b *Batch) COWCombinerWaveActive(owner *transactionowner.Owner) bool {
	if b == nil || b.db == nil || b.db.cow == nil || owner == nil || owner != b.db.cow.txnOwner {
		return false
	}
	g := b.db.cowCombiner.activeGroup
	return g != nil && g.cur == b
}

// COWCombinerNeedsOperationGate reports whether the active combiner wave has
// not yet acquired commandWALPublicOperationGate.RLock().
func (b *Batch) COWCombinerNeedsOperationGate(owner *transactionowner.Owner) bool {
	if !b.COWCombinerWaveActive(owner) {
		return false
	}
	return b.db.cowCombiner.activeGroup.opGateUnlock == nil
}

// AttachCOWCombinerOperationGateUnlock transfers release custody of the wave's
// single commandWALPublicOperationGate.RLock() acquisition to the wave leader.
func (b *Batch) AttachCOWCombinerOperationGateUnlock(owner *transactionowner.Owner, unlock func()) {
	if !b.COWCombinerWaveActive(owner) || unlock == nil {
		return
	}
	g := b.db.cowCombiner.activeGroup
	if g.opGateUnlock != nil {
		panic("duplicate COW combiner operation gate registration")
	}
	g.opGateUnlock = unlock
}

// cowFlatCombiner coalesces concurrent eligible relaxed raw-KV cow_btree
// commits under a single db.cow.writerMu.Lock() hold so K queued writers
// execute ONE combined COW shard-cut build and atomic AcceptedPrefix wave
// installation instead of K.
//
// Lock ordering:
//   - Caller holds db.writeMu.RLock() on entry and releases it after return.
//   - fc.mu is a leaf lock (never acquires writerMu, writeMu, or backend locks).
//   - Leader holds db.cow.writerMu.Lock() across the entire coalesced wave.
//   - commandWALPublicOperationGate.RLock() is acquired once on the first
//     public batch (never recursively!) and released before writerMu.Unlock().
//   - sharedGuard (commandWALRawPublishMu) is acquired once on the first batch
//     and held continuously through publishAcceptedWave so concurrent durable
//     barrier producers cannot interleave an LSN gap and LogicalFrontiers().V
//     never advances ahead of c.cut.logicalSeq.
//   - Uncontended c=1 writers acquire writerMu directly with zero heap
//     allocations and zero channel operations.
type cowFlatCombiner struct {
	mu     sync.Mutex
	active bool
	head   *cowCombinerReq
	tail   *cowCombinerReq
	queued atomic.Int32

	poisoned    atomic.Bool
	activeGroup *cowCombinerActiveGroup // guarded strictly by db.cow.writerMu

	// Test-only hook invoked after Step B2 assigns LSNs and before Step C swaps c.cut.
	onWaveAfterAssignForTest func(assignedCount int)

	groups           atomic.Uint64
	coalescedCommits atomic.Uint64
	fallbacks        atomic.Uint64
}

func (fc *cowFlatCombiner) releaseOrHandoff() {
	fc.mu.Lock()
	if fc.head == nil {
		fc.active = false
		fc.mu.Unlock()
		return
	}
	nextLeader := fc.head
	fc.head = nextLeader.next
	if fc.head == nil {
		fc.tail = nil
	}
	nextLeader.next = nil
	fc.queued.Add(-1)
	nextLeader.promoted = true
	fc.mu.Unlock()
	nextLeader.done <- struct{}{}
}

func (fc *cowFlatCombiner) popCompatibleLocked(leaderHasCommandWAL bool, leaderEntries int, dst []*cowCombinerReq) []*cowCombinerReq {
	totalEntries := leaderEntries
	for len(dst) < cowFlatCombinerMaxGroup && fc.head != nil {
		next := fc.head
		if next.hasCommandWAL != leaderHasCommandWAL {
			break
		}
		if next.b == nil || next.b.cowState == nil || next.b.cowState.err != nil {
			break
		}
		n := len(next.b.entries)
		if n == 0 || totalEntries+n > cowFlatCombinerMaxGroupEntries {
			break
		}
		fc.head = next.next
		if fc.head == nil {
			fc.tail = nil
		}
		next.next = nil
		fc.queued.Add(-1)
		dst = append(dst, next)
		totalEntries += n
	}
	return dst
}

func (db *DB) markCOWRecoveryRequired() {
	if poisoner, ok := db.backend.(interface{ MarkCommandWALRecoveryRequired() }); ok {
		poisoner.MarkCommandWALRecoveryRequired()
	}
}

func (b *Batch) eligibleForCOWFlatCombiner(
	syncWrite bool,
	allDeletes bool,
	valueLogEnabled bool,
	eligibleIdxs []int,
) bool {
	if b == nil || b.db == nil || b.db.cow == nil || b.cowState == nil || b.cowState.err != nil {
		return false
	}
	if b.cowState.native != nil || b.cowState.txn != nil || b.rawTxnPairAdmission() != nil {
		return false
	}
	if b.hasViewOps || len(b.stableViewValueLeaseChunks) > 0 || b.hasDeleteRanges {
		return false
	}
	if len(b.entries) == 0 || len(b.entries) > cowFlatCombinerMaxGroupEntries {
		return false
	}
	if !b.db.disableJournal {
		return false
	}
	if syncWrite {
		// Durable writes must release writerMu promptly after WAL registration
		// so engine/kv's commandWALGroupCommit (and standalone durable callers)
		// can coalesce a single physical fsync across all concurrent writers
		// instead of serializing K fsyncs or splitting pendingSingleton under
		// one writerMu hold.
		return false
	}
	if b.db.closing.Load() || b.db.cow.readClosed.Load() || b.db.cowCombiner.poisoned.Load() {
		return false
	}
	_ = allDeletes
	_ = valueLogEnabled
	_ = eligibleIdxs
	return true
}

// tryCOWFlatCombiner coordinates entry into db.cow.writerMu flat combining.
//
// Return states:
//   - handled == true: this request is completely done (unlockWriteMu has
//     already run). Caller returns err.
//   - handled == false, soloLeader == true, writerMuHeld == true: caller owns
//     both fc.active and db.cow.writerMu.Lock() on the uncontended c=1 path and
//     must proceed into the standalone loop without re-locking writerMu.
//   - handled == false, soloLeader == false, writerMuHeld == false: caller fell
//     back to standalone writerMu execution (pressure/rollover/mid-group error).
func (b *Batch) tryCOWFlatCombiner(
	syncWrite bool,
	allDeletes bool,
	durability journalDurability,
	debugPtr bool,
	valueLogEnabled bool,
	eligibleIdxs []int,
	preflight *cowGenerationPreflight,
	unlockWriteMu func(),
) (handled bool, soloLeader bool, writerMuHeld bool, err error) {
	fc := &b.db.cowCombiner
	fc.mu.Lock()
	if !fc.active {
		fc.active = true
		fc.mu.Unlock()
		return b.runCOWFlatCombinerLeader(
			syncWrite, allDeletes, durability, debugPtr, valueLogEnabled, eligibleIdxs, preflight, unlockWriteMu,
		)
	}

	req := acquireCOWCombinerReq(b, syncWrite, allDeletes, durability, debugPtr, valueLogEnabled, eligibleIdxs, preflight)
	if fc.tail == nil {
		fc.head = req
		fc.tail = req
	} else {
		fc.tail.next = req
		fc.tail = req
	}
	fc.queued.Add(1)
	fc.mu.Unlock()

	<-req.done
	if req.promoted {
		releaseCOWCombinerReq(req)
		return b.runCOWFlatCombinerLeader(
			syncWrite, allDeletes, durability, debugPtr, valueLogEnabled, eligibleIdxs, preflight, unlockWriteMu,
		)
	}
	fallback := req.fallbackStandalone
	resErr := req.err
	releaseCOWCombinerReq(req)
	if fallback {
		return false, false, false, nil
	}
	unlockWriteMu()
	return true, false, false, resErr
}

func (b *Batch) runCOWFlatCombinerLeader(
	syncWrite bool,
	allDeletes bool,
	durability journalDurability,
	debugPtr bool,
	valueLogEnabled bool,
	eligibleIdxs []int,
	preflight *cowGenerationPreflight,
	unlockWriteMu func(),
) (handled bool, soloLeader bool, writerMuHeld bool, err error) {
	fc := &b.db.cowCombiner
	b.db.cow.writerMu.Lock()
	// Uncontended c=1 fast path: zero pool gets, zero channel ops, zero heap allocs.
	if fc.queued.Load() == 0 {
		return false, true, true, nil
	}

	var stackGroup [cowFlatCombinerMaxGroup]*cowCombinerReq
	leaderReq := cowCombinerReq{
		b:               b,
		syncWrite:       syncWrite,
		allDeletes:      allDeletes,
		durability:      durability,
		debugPtr:        debugPtr,
		valueLogEnabled: valueLogEnabled,
		eligibleIdxs:    eligibleIdxs,
		preflight:       preflight,
		hasCommandWAL:   b.commandWALAppend != nil,
	}
	group := append(stackGroup[:0], &leaderReq)
	fc.mu.Lock()
	group = fc.popCompatibleLocked(leaderReq.hasCommandWAL, len(b.entries), group)
	fc.mu.Unlock()
	if len(group) == 1 {
		return false, true, true, nil
	}

	// Guarantee the leader's db.writeMu.RLock() releases even if
	// executeCOWFlatCombinerGroup panics (otherwise db.Close hangs on Lock).
	leaderCompleted := false
	defer func() {
		if !leaderCompleted {
			unlockWriteMu()
		}
	}()
	b.db.executeCOWFlatCombinerGroup(group)
	leaderCompleted = true
	if leaderReq.fallbackStandalone {
		return false, false, false, nil
	}
	unlockWriteMu()
	return true, false, false, leaderReq.err
}

// cowCombinerGroupPreflight checks whether the entire coalesced batch fits
// comfortably in the current COW generations and budget without rollover or
// checkpoint pressure. It runs strictly before any value-log or CommandWAL
// append; any failure returns false so every waiter falls back cleanly.
func (db *DB) cowCombinerGroupPreflight(group []*cowCombinerReq) bool {
	c := db.cow
	if db.closing.Load() || c.readClosed.Load() || db.cowCombiner.poisoned.Load() {
		return false
	}
	if c.cut == nil || c.cut.logicalSeq > ^uint64(0)-uint64(len(group)) {
		return false
	}
	if db.mutableBytes.Load() > db.mutableFlushThreshold() {
		return false
	}
	if err := c.ensureTxnJournal(); err != nil {
		return false
	}

	shards := len(c.writers)
	totalEntries := 0
	totalPointers := 0
	var extraControl uint64
	for _, r := range group {
		if r.b.db.closing.Load() || r.b.cowState.err != nil {
			return false
		}
		pf := r.preflight
		if pf == nil || !pf.built || pf.journalArenaErr != nil {
			return false
		}
		if pf.valueLogEnabled && (!pf.useEligibleIdxs || len(pf.eligibleIdxs) > 0) {
			allowPointers := db.allowValueLogPointers()
			if allowPointers != pf.allowPointers {
				pf.allowPointers = allowPointers
				pf.groups, pf.n, pf.pointers = r.b.cowPopulatePredictionGroups(allowPointers, pf.eligibleIdxs, pf.useEligibleIdxs)
			}
		}
		totalEntries += pf.n
		totalPointers += pf.pointers
		if pf.pointers > 0 {
			capCharge := cowFrameCaptureCharge(pf.pointers)
			if capCharge > ^uint64(0)-extraControl {
				return false
			}
			extraControl += capCharge
		}
	}
	if totalEntries == 0 || totalEntries > cowFlatCombinerMaxGroupEntries {
		return false
	}

	var stackCounts [cowReadCutInlineShards]int
	var counts []int
	if shards <= len(stackCounts) {
		counts = stackCounts[:shards]
	} else {
		counts = make([]int, shards)
	}
	for _, r := range group {
		for s, g := range r.preflight.groups {
			counts[s] += len(g)
		}
	}

	predGroups := make([][]memtable.COWMutation, shards)
	predStorage := make([]memtable.COWMutation, totalEntries)
	start := 0
	needsSuccessors := false
	for s, cnt := range counts {
		predGroups[s] = predStorage[start : start : start+cnt]
		start += cnt
		if cnt > 0 && c.successors[s].writer == nil {
			needsSuccessors = true
		}
	}
	for _, r := range group {
		for s, g := range r.preflight.groups {
			if len(g) > 0 {
				predGroups[s] = append(predGroups[s], g...)
			}
		}
	}
	c.orderQualifiedMutationGroups(predGroups)

	leaseCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(memtable.COWExternalLease{})))
	total := extraControl
	addLease := func(charge uint64) bool {
		if charge > ^uint64(0)-total || leaseCharge > ^uint64(0)-(total+charge) {
			return false
		}
		total += charge + leaseCharge
		return true
	}
	prepScratch := cowPreparationScratchCharge(shards, totalEntries, totalPointers, false)
	if totalPointers > 0 {
		prepScratch += memtable.COWAllocationCharge(uint64(totalEntries) * uint64(unsafe.Sizeof(cowLiveResource{})))
	}
	cutCharge := cowPreparedCutCharge(shards, len(c.cut.frozen), needsSuccessors)
	entriesCharge := memtable.COWAllocationCharge(uint64(totalEntries) * uint64(unsafe.Sizeof(batch.Entry{})))
	if !addLease(prepScratch+entriesCharge) || !addLease(cutCharge) {
		return false
	}
	if c.txnOwner != nil {
		capacity := c.txnJournalCapacity()
		maxBytes := c.budget.Limits().MaxInFlightBytes / 8
		combinedEntries := make([]batch.Entry, 0, totalEntries)
		for _, r := range group {
			combinedEntries = append(combinedEntries, r.b.entries...)
		}
		sizes := txnhistory.PreparationAllocationSizes(capacity, maxBytes, combinedEntries, nil, false, nil)
		var journalArena uint64
		for _, sz := range sizes {
			part := memtable.COWAllocationCharge(sz)
			if part > ^uint64(0)-journalArena {
				return false
			}
			journalArena += part
		}
		if journalArena != 0 && !addLease(journalArena) {
			return false
		}
	}

	limits := c.budget.Limits()
	maxGen := limits.MaxGenerationBytes
	trigger := maxGen - maxGen/4
	successors := 0
	for s, g := range predGroups {
		if len(g) == 0 {
			continue
		}
		if c.successors[s].writer == nil {
			successors++
		}
		charge, err := c.writers[s].Estimate(g, memtable.COWPrepareOptions{})
		if err != nil {
			return false
		}
		if charge.Total() > ^uint64(0)-total {
			return false
		}
		total += charge.Total()
		history := charge.History()
		if c.generationBase > maxGen || history > maxGen-c.generationBase {
			return false
		}
		if c.cut.shards[s].Len() > 0 && (c.cut.shards[s].history > trigger || history > trigger-c.cut.shards[s].history) {
			return false
		}
	}

	stats := c.budget.Stats()
	if stats.Sources > limits.MaxSources || successors > limits.MaxSources-stats.Sources ||
		stats.Generations > limits.MaxGenerations || successors > limits.MaxGenerations-stats.Generations {
		return false
	}
	if stats.ReservedBytes > limits.MaxInFlightBytes || total > limits.MaxInFlightBytes-stats.ReservedBytes {
		return false
	}
	remaining := limits.MaxRetiredBytes
	for _, n := range [...]uint64{stats.HistoryBytes, stats.ReservedBytes, stats.DeferredBytes, total} {
		if n > remaining {
			return false
		}
		remaining -= n
	}
	if stats.TotalBytes > limits.MaxTotalBytes || total > limits.MaxTotalBytes-stats.TotalBytes {
		return false
	}
	return true
}

func (b *Batch) prepareCOWCombinerPointerPayloads(
	allDeletes bool,
	durability journalDurability,
	debugPtr bool,
	valueLogEnabled bool,
	eligibleIdxs []int,
	pin *inFlightValueLogPin,
) error {
	if allDeletes || !valueLogEnabled || len(eligibleIdxs) == 0 {
		return nil
	}
	if !b.db.allowValueLogPointers() {
		return nil
	}
	eligibleCount := len(eligibleIdxs)
	if debugPtr {
		b.db.debugPtrEligible.Add(int64(eligibleCount))
	}
	capture, err := newCOWFrameCapture(b.db.cow.budget, eligibleCount)
	if err != nil {
		return err
	}
	b.cowState.producer = capture

	preferredLane := -1
	if b.db.externalCommandWAL && b.commandWALAppend != nil &&
		(durability == journalDurabilityNone || durability == journalDurabilityFlush) &&
		len(b.entries) == 1 && b.entries[0].Type == batch.OpPut && !b.entries[0].IsPtr && len(b.entries[0].Value) > 0 {
		preferredLane = b.db.laneForShardIndex(b.shardIdxs[0])
	}
	l, err := b.db.pickLane(false, preferredLane)
	if err != nil {
		return err
	}

	keys := make([][]byte, 0, eligibleCount)
	values := make([][]byte, 0, eligibleCount)
	for _, idx := range eligibleIdxs {
		op := &b.entries[idx]
		keys = append(keys, op.Key)
		values = append(values, op.Value)
	}
	valueRecords := make([]valuelog.Record, len(keys))
	groups := make([]outerLeafRecordGroup, len(keys))
	for i := range keys {
		valueRecords[i].Value = values[i]
		groups[i] = outerLeafRecordGroup{start: i, end: i + 1}
	}
	startRID := b.db.nextRID.Add(uint64(len(valueRecords))) - uint64(len(valueRecords)) + 1
	for i := range valueRecords {
		valueRecords[i].RID = startRID + uint64(i)
	}
	ptrs, err := b.db.appendValueLogForRecordsObservedPinned(l, valueRecords, durability, b.cowProducedFrameObserver(), pin)
	if err != nil {
		return err
	}
	if len(ptrs) != len(groups) {
		putValueLogPtrs(ptrs)
		return fmt.Errorf("cachingdb: value-log pointer group count mismatch expected=%d got=%d", len(groups), len(ptrs))
	}
	used := 0
	for i := range groups {
		ptr := ptrs[i]
		group := groups[i]
		for srcPos := group.start; srcPos < group.end; srcPos++ {
			idx := eligibleIdxs[srcPos]
			op := &b.entries[idx]
			op.ValuePtr = ptr
			op.IsPtr = true
			used++
		}
	}
	if debugPtr && used > 0 {
		b.db.debugPtrUsed.Add(int64(used))
	}
	if retainPath := b.db.currentValueLogPath(l); retainPath != "" {
		b.db.markValueLogRetain(retainPath)
	}
	return nil
}

// resetCOWCombinerPointerStaging clears pointer metadata on a batch that is
// falling back standalone (or failed pre-assignment) while preserving op.Value
// so standalone execution starts from clean inline state.
func resetCOWCombinerPointerStaging(b *Batch, producers *[]*cowFrameCapture) {
	for i := range b.entries {
		if b.entries[i].IsPtr {
			b.entries[i].IsPtr = false
			b.entries[i].ValuePtr = page.ValuePtr{}
		}
	}
	if cap := b.cowState.producer; cap != nil {
		b.cowState.producer = nil
		*producers = append(*producers, cap)
	}
}

// prepareCOWCombinerBatch validates staged entries during Step B2 without
// mutating activeGroup.files/dictionaries/resources (which are collected
// strictly in Step C over actually-assigned batches [0:assignedCount]).
func (b *Batch) prepareCOWCombinerBatch(g *cowCombinerActiveGroup) error {
	c := b.db.cow
	if c.prefix != nil && !b.cowState.accepted.Valid() {
		ticket, err := c.prefix.ReserveAccepted(false)
		if err != nil {
			return acceptedAdmissionError(err)
		}
		b.cowState.accepted = ticket
	}
	if err := c.ensureTxnJournal(); err != nil {
		return err
	}
	for _, e := range b.entries {
		switch e.Type {
		case batch.OpDelete:
		case batch.OpPut:
			if !e.IsPtr {
				continue
			}
			if b.cowState.producer == nil {
				return ErrCOWUnsupported
			}
			header, ok := b.cowState.producer.frame(e.ValuePtr)
			if !ok {
				return ErrCOWUnsupported
			}
			if header.Flags&valuelog.FrameFlagCompressed != 0 && header.DictID != 0 {
				if _, ok := b.db.loadDictStore().(cowDictionaryReadProvider); !ok {
					return ErrCOWUnsupported
				}
			}
		default:
			return ErrCOWUnsupported
		}
	}
	g.curPrepared = true
	return durabilitycut.EmitBasic(durabilitycut.AfterCOWPreparation, durabilitycut.ResourceAuxiliary, b.db.dir)
}

func (b *Batch) invokeCombinerAppend() error {
	c := b.db.cow
	if b.commandWALAppend != nil {
		return b.commandWALAppend()
	}
	if c.txnOwner == nil {
		finalizer, ok := b.db.backend.(interface {
			FinalizeRawKVEntryScanForCachedPublication(func() error, backenddb.RawKVCommandWALFinalize, func(func(batch.Entry) error) error, int) error
		})
		if !ok {
			return fmt.Errorf("COW cache requires canonical backend finalization")
		}
		return finalizer.FinalizeRawKVEntryScanForCachedPublication(b.PrepareExternalCommandWALPublication, b.finalizeCOWPublication, b.Replay, len(b.entries))
	}
	err, _ := b.finalizePrivateCOWPublication(false)
	return err
}

func (db *DB) executeCOWFlatCombinerGroup(group []*cowCombinerReq) {
	c := db.cow
	fc := &db.cowCombiner
	writerUnlocked := false
	leaderReleased := false
	followersWoken := false
	waveCompleted := false

	var holdBegan time.Time
	if valuelog.HotPathStatsCompiledIn {
		holdBegan = time.Now()
	}
	unlockWriter := func() {
		if !writerUnlocked {
			writerUnlocked = true
			if valuelog.HotPathStatsCompiledIn {
				c.commitHoldNs.Add(uint64(time.Since(holdBegan)))
			}
			c.writerMu.Unlock()
		}
	}
	releaseLeader := func() {
		if !leaderReleased {
			leaderReleased = true
			fc.releaseOrHandoff()
		}
	}
	wakeFollowers := func() {
		if followersWoken {
			return
		}
		followersWoken = true
		for _, r := range group[1:] {
			r.done <- struct{}{}
		}
	}

	var (
		inFlightPins []inFlightValueLogPin
		producers    []*cowFrameCapture
		activeGroup  cowCombinerActiveGroup
		scratchLease *memtable.COWExternalLease
		combinedCut  *cowPreparedCut
		oldCut       *cowReadCut
		mutation     txnMutationOwner
	)
	fc.activeGroup = &activeGroup
	assignedCount := 0

	releaseWaveGates := func() {
		if activeGroup.sharedGuard != nil {
			activeGroup.sharedGuard.Release()
			activeGroup.sharedGuard = nil
		}
		if activeGroup.opGateUnlock != nil {
			unlock := activeGroup.opGateUnlock
			activeGroup.opGateUnlock = nil
			unlock()
		}
	}

	defer func() {
		if !waveCompleted {
			anyAssigned := assignedCount > 0
			if !anyAssigned {
				for _, r := range group {
					if r.b.cowState.receipt.Assigned {
						anyAssigned = true
						break
					}
				}
			}
			if anyAssigned {
				fc.poisoned.Store(true)
				db.markCOWRecoveryRequired()
				if c.prefix != nil {
					c.prefix.PoisonAccepted(backenddb.ErrRecoveryRequired)
				}
				for _, r := range group {
					if r.b.cowState.receipt.Assigned {
						r.b.cowState.receipt.Uncertain = true
					}
				}
			}
			// Never false-ACK an uncommitted follower on panic unwind.
			for _, r := range group {
				if !r.fallbackStandalone && r.err == nil {
					r.err = backenddb.ErrRecoveryRequired
				}
			}
		}
		if !writerUnlocked {
			fc.activeGroup = nil
		}
		if mutation.Valid() {
			mutation.Cancel()
			mutation = txnMutationOwner{}
		}
		if combinedCut != nil && !combinedCut.consumed {
			combinedCut.cancel()
		}
		if !leaderReleased {
			for _, r := range group {
				if r.b.cowState.guard != nil {
					r.b.cowState.guard.Release()
					r.b.cowState.guard = nil
				}
				r.b.cowState.inPublication = false
				if cap := r.b.cowState.producer; cap != nil {
					r.b.cowState.producer = nil
					producers = append(producers, cap)
				}
			}
			releaseWaveGates()
		}
		unlockWriter()
		releaseLeader()
		if combinedCut != nil {
			if cleanupErr := combinedCut.drainCancelled(); cleanupErr != nil {
				db.reportError(cleanupErr)
			}
			combinedCut = nil
		}
		activeGroup.closeUnattachedResources()
		for i := range inFlightPins {
			inFlightPins[i].Release()
		}
		for _, cap := range producers {
			cap.close()
		}
		if oldCut != nil {
			if cleanupErr := oldCut.drain(); cleanupErr != nil {
				db.reportError(cleanupErr)
			}
		}
		if scratchLease != nil {
			scratchLease.Close()
		}
		wakeFollowers()
	}()

	// Step A: group preflight before any value-log or CommandWAL append.
	if !db.cowCombinerGroupPreflight(group) {
		fc.fallbacks.Add(uint64(len(group)))
		for _, r := range group {
			r.fallbackStandalone = true
		}
		waveCompleted = true
		return
	}

	curVisibleSeq := c.cut.logicalSeq
	pointerPolicyAtPreflight := db.allowValueLogPointers()

	// Step B1: run all value-log pointer writes BEFORE acquiring sharedGuard
	// or any CommandWAL LSN so pre-assignment value-log failures leave zero
	// WAL assignments and zero held backend locks.
	stepB1Count := len(group)
	for i, r := range group {
		bi := r.b
		var pin inFlightValueLogPin
		if err := bi.prepareCOWCombinerPointerPayloads(r.allDeletes, r.durability, r.debugPtr, r.valueLogEnabled, r.eligibleIdxs, &pin); err != nil {
			pin.Release()
			resetCOWCombinerPointerStaging(bi, &producers)
			r.err = err
			stepB1Count = i
			for k := i + 1; k < len(group); k++ {
				group[k].fallbackStandalone = true
			}
			break
		}
		if pin.n > 0 || len(pin.extra) > 0 {
			inFlightPins = append(inFlightPins, pin)
		}
	}
	if stepB1Count == 0 {
		waveCompleted = true
		return
	}
	// If value-log hard-cap policy flipped during Step B1, abort cleanly before
	// assigning any CommandWAL LSN so every batch retries standalone.
	if db.allowValueLogPointers() != pointerPolicyAtPreflight {
		fc.fallbacks.Add(uint64(stepB1Count))
		for k := 0; k < stepB1Count; k++ {
			resetCOWCombinerPointerStaging(group[k].b, &producers)
			group[k].fallbackStandalone = true
		}
		waveCompleted = true
		return
	}

	poisonWave := func(count int, err error) {
		fc.poisoned.Store(true)
		db.markCOWRecoveryRequired()
		if c.prefix != nil {
			c.prefix.PoisonAccepted(err)
		}
		for k := 0; k < count; k++ {
			bk := group[k].b
			if bk.cowState.receipt.Assigned {
				bk.cowState.receipt.Uncertain = true
			}
			group[k].err = err
			if bk.cowState.guard != nil {
				bk.cowState.guard.Release()
				bk.cowState.guard = nil
			}
			bk.cowState.inPublication = false
		}
		for k := count; k < len(group); k++ {
			if k < stepB1Count {
				resetCOWCombinerPointerStaging(group[k].b, &producers)
			}
			group[k].fallbackStandalone = true
		}
		waveCompleted = true
	}

	// Step B2: sequential CommandWAL append under ONE shared opGate.RLock() and
	// ONE shared CommandWALStagingGuardV1 (commandWALRawPublishMu).
	// No AcceptedTicket is installed until Step C's atomic cut swap.
	for i := 0; i < stepB1Count; i++ {
		r := group[i]
		bi := r.b
		if db.disableJournal && !bi.commandWALPreparedRevision {
			if _, hasLegacy := db.prepareEntryRevisionAssignment(bi.entries); hasLegacy {
				assignLegacyPointEntryRevisions(bi.entries, db.nextEntryRevision())
			}
		}

		activeGroup.cur = bi
		activeGroup.curPrepared = false
		activeGroup.curFinalized = false
		bi.cowState.inPublication = true
		returned := false
		var appendErr error
		func() {
			defer func() {
				if returned {
					return
				}
				if bi.cowState.receipt.Assigned || activeGroup.curPrepared {
					fc.poisoned.Store(true)
					db.markCOWRecoveryRequired()
					if c.prefix != nil {
						c.prefix.PoisonAccepted(backenddb.ErrRecoveryRequired)
					}
					bi.cowState.receipt.Uncertain = true
				}
			}()
			appendErr = bi.invokeCombinerAppend()
			returned = true
		}()
		activeGroup.cur = nil

		if appendErr != nil {
			if bi.cowState.receipt.Assigned {
				poisonWave(i+1, appendErr)
				return
			}
			if bi.cowState.guard != nil {
				bi.cowState.guard.Release()
				bi.cowState.guard = nil
			}
			bi.cowState.inPublication = false
			resetCOWCombinerPointerStaging(bi, &producers)
			r.err = appendErr
			for k := i + 1; k < stepB1Count; k++ {
				resetCOWCombinerPointerStaging(group[k].b, &producers)
				group[k].fallbackStandalone = true
			}
			break
		}
		if !activeGroup.curPrepared || !activeGroup.curFinalized {
			err := fmt.Errorf("COW combiner append succeeded without staged publication")
			if bi.cowState.receipt.Assigned {
				poisonWave(i+1, err)
				return
			}
			if bi.cowState.guard != nil {
				bi.cowState.guard.Release()
				bi.cowState.guard = nil
			}
			bi.cowState.inPublication = false
			resetCOWCombinerPointerStaging(bi, &producers)
			r.err = err
			for k := i + 1; k < stepB1Count; k++ {
				resetCOWCombinerPointerStaging(group[k].b, &producers)
				group[k].fallbackStandalone = true
			}
			break
		}
		assignedCount = i + 1
	}

	if assignedCount == 0 {
		waveCompleted = true
		return
	}

	if hook := fc.onWaveAfterAssignForTest; hook != nil {
		hook(assignedCount)
	}

	// Step C: build ONE combined COW shard cut strictly for group[0:assignedCount].
	shards := len(c.writers)
	totalEntries := 0
	totalPointers := 0
	for k := 0; k < assignedCount; k++ {
		entries := group[k].b.entries
		totalEntries += len(entries)
		for idx := range entries {
			if entries[idx].IsPtr {
				totalPointers++
			}
		}
	}
	scratchBytes := cowPreparationScratchCharge(shards, totalEntries, totalPointers, false) +
		memtable.COWAllocationCharge(uint64(totalEntries)*uint64(unsafe.Sizeof(batch.Entry{})))
	if totalPointers > 0 {
		scratchBytes += memtable.COWAllocationCharge(uint64(totalEntries) * uint64(unsafe.Sizeof(cowLiveResource{})))
	}
	var err error
	scratchLease, err = c.budget.AcquireExternal(scratchBytes)
	if err != nil {
		poisonWave(assignedCount, err)
		return
	}

	var combinedEntries []batch.Entry
	if c.journal != nil {
		combinedEntries = make([]batch.Entry, 0, totalEntries)
		for k := 0; k < assignedCount; k++ {
			combinedEntries = append(combinedEntries, group[k].b.entries...)
		}
		mutation, err = c.journal.Prepare(combinedEntries, nil, false)
		if err != nil {
			poisonWave(assignedCount, err)
			return
		}
	}

	counts := make([]int, shards)
	for k := 0; k < assignedCount; k++ {
		bk := group[k].b
		for idx := range bk.entries {
			counts[bk.shardIdxs[idx]]++
		}
	}
	combinedGroups := make([][]memtable.COWMutation, shards)
	mutations := make([]memtable.COWMutation, totalEntries)
	start := 0
	for s, cnt := range counts {
		combinedGroups[s] = mutations[start : start : start+cnt]
		start += cnt
	}
	// Collect per-shard files/dictionaries/resources STRICTLY from assigned batches.
	for k := 0; k < assignedCount; k++ {
		bk := group[k].b
		for idx, e := range bk.entries {
			s := bk.shardIdxs[idx]
			m := memtable.COWMutation{Key: e.Key, Value: e.Value, Ptr: e.ValuePtr, Revision: e.Revision}
			switch e.Type {
			case batch.OpDelete:
				m.Flags = node.FlagTombstone
				m.Value = nil
			case batch.OpPut:
				m.Timestamp, m.MVCC = e.MVCCInput.LogicalTimestamp(e.Key)
				m.Flags = node.FlagInline
				if e.IsPtr {
					m.Flags = node.FlagPointer
					m.Value = nil
					header, ok := bk.cowState.producer.frame(e.ValuePtr)
					if !ok {
						poisonWave(assignedCount, ErrCOWUnsupported)
						return
					}
					activeGroup.ensurePointerSlices(shards)
					if header.Flags&valuelog.FrameFlagCompressed != 0 && header.DictID != 0 {
						id := memtable.COWResourceID{Kind: cowResourceDictionary, ID: header.DictID}
						if !c.writers[s].HasResource(id) && !activeGroup.hasDict(s, header.DictID) {
							provider, ok := db.loadDictStore().(cowDictionaryReadProvider)
							if !ok {
								poisonWave(assignedCount, ErrCOWUnsupported)
								return
							}
							ownerBytes := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowLiveResource{}))) +
								memtable.COWAllocationCharge(2*uint64(unsafe.Sizeof(uintptr(0))))
							ownerLease, leaseErr := c.budget.AcquireExternal(ownerBytes)
							if leaseErr != nil {
								poisonWave(assignedCount, leaseErr)
								return
							}
							resource := &cowLiveResource{id: id, lease: ownerLease, shard: s}
							activeGroup.addDict(s, header.DictID, resource)
							resource.definition, leaseErr = provider.PrepareDictionaryReadDefinition(header.DictID, c.readLimits(), c.budget.Limits().MaxResources, c.admitDictionaryRead)
							if leaseErr != nil {
								poisonWave(assignedCount, leaseErr)
								return
							}
						}
					}
					fileResID := memtable.COWResourceID{Kind: cowResourceValueLogFile, ID: uint64(e.ValuePtr.FileID)}
					if !c.writers[s].HasResource(fileResID) {
						activeGroup.addFile(s, e.ValuePtr.FileID)
					}
				}
			default:
				poisonWave(assignedCount, ErrCOWUnsupported)
				return
			}
			combinedGroups[s] = append(combinedGroups[s], m)
		}
	}
	c.orderQualifiedMutationGroups(combinedGroups)

	opts := make([]memtable.COWPrepareOptions, shards)
	if activeGroup.hasPointers {
		for s := 0; s < shards; s++ {
			slices.Sort(activeGroup.files[s])
			activeGroup.files[s] = slices.Compact(activeGroup.files[s])
			slices.Sort(activeGroup.dictionaries[s])
			activeGroup.dictionaries[s] = slices.Compact(activeGroup.dictionaries[s])
			opts[s].ResourceSlots = len(activeGroup.files[s]) + len(activeGroup.dictionaries[s])
			for _, fileID := range activeGroup.files[s] {
				shape, ok := db.valueLogReader.RegisteredFileRetentionSizes(fileID)
				if !ok {
					poisonWave(assignedCount, rootpublication.ErrUnresolvedResource)
					return
				}
				opts[s].ResourceBytes += memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowLiveResource{}))) +
					memtable.COWAllocationCharge(shape.Wrapper) + memtable.COWAllocationCharge(shape.MapEnvelope) +
					memtable.COWAllocationCharge(shape.FileWrapper) + memtable.COWAllocationCharge(shape.PathEnvelope) +
					memtable.COWAllocationCharge(uint64(unsafe.Sizeof(rootpublication.IdentityPin{}))) +
					memtable.COWAllocationCharge(512) +
					memtable.COWAllocationCharge(2*uint64(unsafe.Sizeof(uintptr(0))))
			}
		}
	}

	combinedCut, err = c.prepareNative(combinedGroups, opts, nil)
	if err != nil {
		poisonWave(assignedCount, err)
		return
	}

	if activeGroup.hasPointers {
		for _, resource := range activeGroup.resources {
			if resource.id.Kind != cowResourceDictionary {
				continue
			}
			shard := resource.shard
			if err := combinedCut.next.shards[shard].resources.add(resource); err != nil {
				poisonWave(assignedCount, err)
				return
			}
			ids := [1]memtable.COWResourceID{resource.id}
			if err := combinedCut.prepared[shard].AttachResources(ids[:], resource.close); err != nil {
				poisonWave(assignedCount, err)
				return
			}
			resource.attached = true
		}
		for s, files := range activeGroup.files {
			for _, fileID := range files {
				manager := db.valueLogReader
				resource := &cowLiveResource{id: memtable.COWResourceID{Kind: cowResourceValueLogFile, ID: uint64(fileID)}, manager: manager}
				activeGroup.resources = append(activeGroup.resources, resource)
				registry := manager.StableResourcePinRegistry()
				identity, registered := manager.StableSegmentIdentity(fileID)
				if !registered || registry == nil || registry != db.valueLogIdentityPins {
					poisonWave(assignedCount, fmt.Errorf("COW file %d lacks shared physical deletion authority", fileID))
					return
				}
				physicalPin, pinErr := registry.Pin(identity)
				if pinErr != nil {
					poisonWave(assignedCount, pinErr)
					return
				}
				resource.pin = physicalPin
				set := db.valueLogReader.CurrentSubsetNoRefresh(map[uint32]struct{}{fileID: {}})
				resource.set = set
				if len(set.Files) != 1 {
					poisonWave(assignedCount, fmt.Errorf("COW value-log file %d is not registered", fileID))
					return
				}
				id := [1]memtable.COWResourceID{{Kind: cowResourceValueLogFile, ID: uint64(fileID)}}
				if err := combinedCut.next.shards[s].resources.add(resource); err != nil {
					poisonWave(assignedCount, err)
					return
				}
				if err := combinedCut.prepared[s].AttachResources(id[:], resource.close); err != nil {
					poisonWave(assignedCount, err)
					return
				}
				resource.attached = true
			}
		}
	}

	_ = durabilitycut.EmitBasic(durabilitycut.BeforeCOWCutSwap, durabilitycut.ResourceAuxiliary, db.dir)

	var stackTickets [cowFlatCombinerMaxGroup]rootpublication.AcceptedTicket
	tickets := stackTickets[:assignedCount]
	for k := 0; k < assignedCount; k++ {
		tickets[k] = group[k].b.cowState.accepted
	}

	nextSeq := curVisibleSeq + uint64(assignedCount)
	combinedCut.next.logicalSeq = nextSeq
	if mutation.Valid() {
		c.journal.Install(mutation, nextSeq)
		mutation = txnMutationOwner{}
	}
	combinedCut.next.visibleCommandLSN = group[assignedCount-1].b.cowState.receipt.AssignedLSN

	admission := db.beginMVCCInputCut()
	for k := 0; k < assignedCount; k++ {
		admission.ObserveSummary(group[k].b.mvccSummary)
	}
	var publishErr error
	oldCut, publishErr = combinedCut.publishAcceptedWave(tickets, curVisibleSeq)
	if publishErr != nil {
		admission.Abort()
		poisonWave(assignedCount, publishErr)
		return
	}
	admission.Commit()
	combinedCut = nil

	var mutableBytes int64
	for _, shard := range c.cut.shards {
		mutableBytes += shard.size
	}
	db.mutableBytes.Store(mutableBytes)
	fc.groups.Add(1)
	fc.coalescedCommits.Add(uint64(assignedCount))

	for k := 0; k < assignedCount; k++ {
		bk := group[k].b
		bk.cowState.accepted = rootpublication.AcceptedTicket{}
		bk.cowState.receipt.LogicalInstalled = true
		bk.cowState.receipt.LogicalSeq = nextSeq
		bk.cowState.inPublication = false
		if cap := bk.cowState.producer; cap != nil {
			bk.cowState.producer = nil
			producers = append(producers, cap)
		}
	}
	waveCompleted = true

	// Clear activeGroup and release shared backend/public gates BEFORE releasing
	// writerMu / handing off leadership so the next leader owns them exclusively.
	fc.activeGroup = nil
	releaseWaveGates()
	unlockWriter()
	releaseLeader()

	// Off-gate cleanup & per-batch bookkeeping before waking followers.
	for i := range inFlightPins {
		inFlightPins[i].Release()
	}
	inFlightPins = nil
	for _, cap := range producers {
		cap.close()
	}
	producers = nil
	for _, resource := range activeGroup.resources {
		if resource.definition != nil {
			resource.definition.ReleaseCapture()
		}
	}
	if oldCut != nil {
		if cleanupErr := oldCut.drain(); cleanupErr != nil {
			db.reportError(cleanupErr)
		}
		oldCut = nil
	}
	if scratchLease != nil {
		scratchLease.Close()
		scratchLease = nil
	}
	for k := 0; k < assignedCount; k++ {
		bk := group[k].b
		bk.db.noteWrite()
		bk.updateBatchEntryHint()
		bk.updateBatchCopyHint()
		bk.cowResetAfterWrite()
	}
	wakeFollowers()
}
