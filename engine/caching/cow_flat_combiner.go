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
	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/txnhistory"
	"treedb.dev/internal/valuelog"
)

const (
	cowFlatCombinerMaxGroup        = 32
	cowFlatCombinerMaxGroupEntries = 4096
)

// cowCombinerReq represents one eligible raw-KV cow_btree batch waiting on
// b.db.cow.writerMu flat combining. Pooled via cowCombinerReqPool so contended
// waves incur no per-request channel or struct allocations; uncontended c=1
// calls bypass the pool entirely.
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
type cowCombinerActiveGroup struct {
	cur          *Batch
	curPrepared  bool
	curFinalized bool
	hasPointers  bool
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

// cowFlatCombiner coalesces concurrent eligible raw-KV cow_btree commits under
// a single db.cow.writerMu.Lock() hold so K queued writers execute ONE combined
// COW shard-cut build and ordered AcceptedTicket installation instead of K.
//
// Lock ordering:
//   - Caller holds db.writeMu.RLock() on entry and releases it after return.
//   - fc.mu is a leaf lock (never acquires writerMu, writeMu, or backend locks).
//   - Leader holds db.cow.writerMu.Lock() across the entire coalesced wave.
//   - Each batch's commandWALAppend() acquires/releases commandWALRawPublishMu
//     sequentially; tickets 0..m-2 install as RootNeutral at curVisibleSeq
//     before releasing guard so concurrent barrier producers cannot open an
//     AcceptedPrefix LSN gap.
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
	durability journalDurability,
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
	if syncWrite || durability == journalDurabilitySync {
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
	if !allDeletes && valueLogEnabled && len(eligibleIdxs) > 0 {
		// Sync/materialized pointer batches reserve an exclusive lane; keep them
		// on standalone writerMu so a coalesced wave cannot hold multiple lane
		// reservations simultaneously.
		if durability == journalDurabilitySync {
			return false
		}
		_ = syncWrite
	}
	return true
}

// tryCOWFlatCombiner coordinates entry into db.cow.writerMu flat combining.
//
// Return states:
//   - handled == true: this request is completely done (unlockWriteMu and
//     finishCOWCombinerAfterUnlock have already run). Caller returns err.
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
	if resErr == nil {
		resErr = b.finishCOWCombinerAfterUnlock(syncWrite)
	}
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

	b.db.executeCOWFlatCombinerGroup(group)
	if leaderReq.fallbackStandalone {
		return false, false, false, nil
	}
	unlockWriteMu()
	resErr := leaderReq.err
	if resErr == nil {
		resErr = b.finishCOWCombinerAfterUnlock(syncWrite)
	}
	return true, false, false, resErr
}

func (b *Batch) finishCOWCombinerAfterUnlock(syncWrite bool) error {
	if syncWrite && b.commandWALAppend == nil {
		err := b.db.Checkpoint()
		if err == nil {
			b.cowState.receipt.SealedLogicalSeq = b.cowState.receipt.LogicalSeq
		}
		return err
	}
	return nil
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
		// Combined deduplicated file/dict slices and resource slice headroom.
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
	allowPointers := b.db.allowValueLogPointers()
	if !allowPointers {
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
	shards := len(c.writers)
	for index, e := range b.entries {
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
			g.ensurePointerSlices(shards)
			shard := b.shardIdxs[index]
			if header.Flags&valuelog.FrameFlagCompressed != 0 && header.DictID != 0 {
				id := memtable.COWResourceID{Kind: cowResourceDictionary, ID: header.DictID}
				if !c.writers[shard].HasResource(id) && !g.hasDict(shard, header.DictID) {
					provider, ok := b.db.loadDictStore().(cowDictionaryReadProvider)
					if !ok {
						return ErrCOWUnsupported
					}
					ownerBytes := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowLiveResource{}))) +
						memtable.COWAllocationCharge(2*uint64(unsafe.Sizeof(uintptr(0))))
					ownerLease, err := c.budget.AcquireExternal(ownerBytes)
					if err != nil {
						return err
					}
					resource := &cowLiveResource{id: id, lease: ownerLease, shard: shard}
					g.addDict(shard, header.DictID, resource)
					resource.definition, err = provider.PrepareDictionaryReadDefinition(header.DictID, c.readLimits(), c.budget.Limits().MaxResources, c.admitDictionaryRead)
					if err != nil {
						return err
					}
				}
			}
			fileResID := memtable.COWResourceID{Kind: cowResourceValueLogFile, ID: uint64(e.ValuePtr.FileID)}
			if !c.writers[shard].HasResource(fileResID) {
				g.addFile(shard, e.ValuePtr.FileID)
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

	defer func() {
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
		return
	}

	curVisibleSeq := c.cut.logicalSeq
	assignedCount := 0
	preAssignFailIdx := -1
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
			group[k].fallbackStandalone = true
		}
	}

	// Step B: sequential per-batch value-log placement + CommandWAL append.
	for i, r := range group {
		bi := r.b
		var pin inFlightValueLogPin
		if err := bi.prepareCOWCombinerPointerPayloads(r.allDeletes, r.durability, r.debugPtr, r.valueLogEnabled, r.eligibleIdxs, &pin); err != nil {
			pin.Release()
			if cap := bi.cowState.producer; cap != nil {
				bi.cowState.producer = nil
				cap.close()
			}
			r.err = err
			preAssignFailIdx = i
			for k := i + 1; k < len(group); k++ {
				group[k].fallbackStandalone = true
			}
			break
		}
		if pin.n > 0 || len(pin.extra) > 0 {
			inFlightPins = append(inFlightPins, pin)
		}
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
			r.err = appendErr
			preAssignFailIdx = i
			for k := i + 1; k < len(group); k++ {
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
			r.err = err
			preAssignFailIdx = i
			for k := i + 1; k < len(group); k++ {
				group[k].fallbackStandalone = true
			}
			break
		}

		assignedCount = i + 1
		if i < len(group)-1 {
			// Install ticket_i with RootNeutral=false and monotonic Sequence
			// curVisibleSeq+i+1 BEFORE releasing bi.cowState.guard
			// (commandWALRawPublishMu) so:
			//  1. Concurrent durable barrier producers cannot open an LSN gap.
			//  2. coalesceCoveredTailLocked collapses the entire wave into ONE
			//     FIFO slot (unlike RootNeutral=true, which is uncoalescable
			//     and would fill AcceptedPrefix and trigger spurious checkpoints).
			//  3. Mid-group pre-assignment failures leave an exact {V, C}
			//     root-coverage endpoint with no anchor frame needed.
			if bi.cowState.accepted.Valid() {
				install, installErr := bi.cowState.accepted.BeginInstall(rootpublication.AcceptedDescriptor{
					Sequence:    curVisibleSeq + uint64(assignedCount),
					RootNeutral: false,
				})
				if installErr != nil {
					poisonWave(i+1, installErr)
					return
				}
				install.Commit()
				bi.cowState.accepted = rootpublication.AcceptedTicket{}
			}
			if bi.cowState.guard != nil {
				bi.cowState.guard.Release()
				bi.cowState.guard = nil
			}
		}
	}

	if assignedCount == 0 {
		return
	}

	// Select the AcceptedTicket for the single combined cut.
	// On a normal wave, ticket_{assignedCount-1} is still uninstalled and
	// installs with combinedCut.publishAccepted at nextSeq = curVisibleSeq+assignedCount.
	// On a mid-group pre-assignment failure (preAssignFailIdx >= 0), all
	// ticket_0..ticket_{assignedCount-1} are already installed and coalesced at
	// {V: curVisibleSeq+assignedCount, C: lastLSN}, so combinedCut swaps in via
	// publish() matching that exact frontier.
	var installTicket rootpublication.AcceptedTicket
	if preAssignFailIdx < 0 {
		installTicket = group[assignedCount-1].b.cowState.accepted
	}

	// Step C: build ONE combined COW shard cut for group[0:assignedCount].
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
	oldCut, _, publishErr = combinedCut.publishAccepted(installTicket)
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
	if last := group[assignedCount-1].b; last.cowState.guard != nil {
		last.cowState.guard.Release()
		last.cowState.guard = nil
	}

	// Clear activeGroup BEFORE releasing writerMu / handing off leadership so
	// the promoted next leader owns fc.activeGroup exclusively.
	fc.activeGroup = nil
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
