package caching

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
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
	cowFlatCombinerMaxGroup                     = 32
	cowFlatCombinerMaxGroupEntries              = 20480
	cowNativeFlatCombinerMaxDistinctCollections = 4
	cowNativeWaveParallelMinMutations           = 64
	cowNativeWaveDepParallelMinCount            = 512
	cowNativeStepAShards                        = 16
)

func nativeWaveEffectLess(a, b *txnhistory.Effect) bool {
	if a.Namespace == b.Namespace {
		return bytes.Compare(a.Key, b.Key) < 0
	}
	if a.Namespace.Kind != b.Namespace.Kind {
		return a.Namespace.Kind < b.Namespace.Kind
	}
	if a.Namespace.Collection != b.Namespace.Collection {
		return a.Namespace.Collection < b.Namespace.Collection
	}
	if a.Namespace.Domain != b.Namespace.Domain {
		return a.Namespace.Domain < b.Namespace.Domain
	}
	return a.Namespace.Interpretation < b.Namespace.Interpretation
}

// sortNativeWaveEffects sorts a per-shard unique effect slice in place using a
// specialized insertion/introsort with a single-Namespace pure-key fast path
// and pointer-based comparisons, avoiding 80-byte Effect copies per comparison.
func sortNativeWaveEffects(s []txnhistory.Effect) {
	n := len(s)
	if n <= 1 {
		return
	}
	sameNS := true
	ns0 := s[0].Namespace
	for i := 1; i < n; i++ {
		if s[i].Namespace != ns0 {
			sameNS = false
			break
		}
	}
	if sameNS {
		if n <= 24 {
			for i := 1; i < n; i++ {
				v := s[i]
				vk := v.Key
				j := i - 1
				for j >= 0 && bytes.Compare(vk, s[j].Key) < 0 {
					s[j+1] = s[j]
					j--
				}
				s[j+1] = v
			}
			return
		}
		sortNativeWaveEffectsKeyRec(s, 2*bits.Len(uint(n)))
		return
	}
	if n <= 24 {
		for i := 1; i < n; i++ {
			v := s[i]
			j := i - 1
			for j >= 0 && nativeWaveEffectLess(&v, &s[j]) {
				s[j+1] = s[j]
				j--
			}
			s[j+1] = v
		}
		return
	}
	sortNativeWaveEffectsRec(s, 2*bits.Len(uint(n)))
}

func sortNativeWaveEffectsKeyRec(a []txnhistory.Effect, depth int) {
	for len(a) > 20 {
		if depth == 0 {
			slices.SortFunc(a, compareNativeWaveEffect)
			return
		}
		depth--
		lo, hi := 0, len(a)-1
		mid := int(uint(lo+hi) >> 1)
		if bytes.Compare(a[mid].Key, a[lo].Key) < 0 {
			a[lo], a[mid] = a[mid], a[lo]
		}
		if bytes.Compare(a[hi].Key, a[lo].Key) < 0 {
			a[lo], a[hi] = a[hi], a[lo]
		}
		if bytes.Compare(a[hi].Key, a[mid].Key) < 0 {
			a[mid], a[hi] = a[hi], a[mid]
		}
		pivotKey := a[mid].Key
		a[mid], a[hi-1] = a[hi-1], a[mid]
		i, j := lo, hi-1
		for {
			for {
				i++
				if bytes.Compare(a[i].Key, pivotKey) >= 0 {
					break
				}
			}
			for {
				j--
				if bytes.Compare(pivotKey, a[j].Key) >= 0 {
					break
				}
			}
			if i >= j {
				break
			}
			a[i], a[j] = a[j], a[i]
		}
		a[i], a[hi-1] = a[hi-1], a[i]
		left := a[:i]
		right := a[i+1:]
		if len(left) < len(right) {
			sortNativeWaveEffectsKeyRec(left, depth)
			a = right
		} else {
			sortNativeWaveEffectsKeyRec(right, depth)
			a = left
		}
	}
	for i := 1; i < len(a); i++ {
		v := a[i]
		vk := v.Key
		j := i - 1
		for j >= 0 && bytes.Compare(vk, a[j].Key) < 0 {
			a[j+1] = a[j]
			j--
		}
		a[j+1] = v
	}
}

func sortNativeWaveEffectsRec(a []txnhistory.Effect, depth int) {
	for len(a) > 20 {
		if depth == 0 {
			slices.SortFunc(a, compareNativeWaveEffect)
			return
		}
		depth--
		lo, hi := 0, len(a)-1
		mid := int(uint(lo+hi) >> 1)
		if nativeWaveEffectLess(&a[mid], &a[lo]) {
			a[lo], a[mid] = a[mid], a[lo]
		}
		if nativeWaveEffectLess(&a[hi], &a[lo]) {
			a[lo], a[hi] = a[hi], a[lo]
		}
		if nativeWaveEffectLess(&a[hi], &a[mid]) {
			a[mid], a[hi] = a[hi], a[mid]
		}
		pivot := a[mid]
		a[mid], a[hi-1] = a[hi-1], a[mid]
		i, j := lo, hi-1
		for {
			for {
				i++
				if !nativeWaveEffectLess(&a[i], &pivot) {
					break
				}
			}
			for {
				j--
				if !nativeWaveEffectLess(&pivot, &a[j]) {
					break
				}
			}
			if i >= j {
				break
			}
			a[i], a[j] = a[j], a[i]
		}
		a[i], a[hi-1] = a[hi-1], a[i]
		left := a[:i]
		right := a[i+1:]
		if len(left) < len(right) {
			sortNativeWaveEffectsRec(left, depth)
			a = right
		} else {
			sortNativeWaveEffectsRec(right, depth)
			a = left
		}
	}
	for i := 1; i < len(a); i++ {
		v := a[i]
		j := i - 1
		for j >= 0 && nativeWaveEffectLess(&v, &a[j]) {
			a[j+1] = a[j]
			j--
		}
		a[j+1] = v
	}
}
func nativeWaveKeyHash(incarnation uint64, key []byte) uint64 {
	h := incarnation * 0x9e3779b97f4a7c15
	if len(key) == 8 {
		h ^= binary.BigEndian.Uint64(key)
	} else {
		for _, b := range key {
			h = (h ^ uint64(b)) * 1099511628211
		}
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	if h == 0 {
		h = 1
	}
	return h
}

func nativeWaveNSKeyHash(ns txnhistory.Namespace, key []byte) uint64 {
	if ns.Kind == txnhistory.CollectionNamespace && ns.Domain == 1 && ns.Interpretation == 1 {
		return nativeWaveKeyHash(ns.Collection, key)
	}
	h := (uint64(ns.Kind)<<56 | uint64(ns.Domain)<<48 | ns.Interpretation) * 0x9e3779b97f4a7c15
	h ^= ns.Collection * 0xbf58476d1ce4e5b9
	for _, b := range key {
		h = (h ^ uint64(b)) * 1099511628211
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	if h == 0 {
		h = 1
	}
	return h
}

func nativeWaveKeyShard(incarnation uint64, key []byte) int {
	return int(nativeWaveKeyHash(incarnation, key) & (cowNativeStepAShards - 1))
}

func nativeWaveNSKeyShard(ns txnhistory.Namespace, key []byte) int {
	return int(nativeWaveNSKeyHash(ns, key) & (cowNativeStepAShards - 1))
}

type nativeWaveBucketItem struct {
	idx  int32
	hash uint64
}

type nativeWaveShardSlot struct {
	gen       uint32
	flags     uint8
	nonRebase bool
	hasDoc    bool
	hash      uint64
	ns        txnhistory.Namespace
	key       string
	doc       []byte
}

type nativeWaveShardTable struct {
	slots    []nativeWaveShardSlot
	usedIdxs []uint32
	gen      uint32
	count    int
}

func (t *nativeWaveShardTable) initForWave() {
	if t.gen == 0 {
		t.gen = 1
	}
	if len(t.slots) == 0 {
		t.slots = make([]nativeWaveShardSlot, 512)
	}
}

func (t *nativeWaveShardTable) resetAfterWave() {
	for _, si := range t.usedIdxs {
		t.slots[si].key = ""
		t.slots[si].doc = nil
	}
	t.usedIdxs = t.usedIdxs[:0]
	t.count = 0
	t.gen++
	if t.gen == 0 {
		clear(t.slots)
		t.gen = 1
	}
}

func (t *nativeWaveShardTable) grow() {
	if t.gen == 0 {
		t.gen = 1
	}
	newCap := len(t.slots) * 2
	if newCap < 512 {
		newCap = 512
	}
	oldSlots := t.slots
	gen := t.gen
	newSlots := make([]nativeWaveShardSlot, newCap)
	mask := uint64(newCap - 1)
	t.usedIdxs = t.usedIdxs[:0]
	for i := range oldSlots {
		if oldSlots[i].gen != gen {
			continue
		}
		pos := (oldSlots[i].hash >> 4) & mask
		for newSlots[pos].gen == gen {
			pos = (pos + 1) & mask
		}
		newSlots[pos] = oldSlots[i]
		t.usedIdxs = append(t.usedIdxs, uint32(pos))
	}
	t.slots = newSlots
}

func (t *nativeWaveShardTable) find(ns txnhistory.Namespace, key string, hash uint64) *nativeWaveShardSlot {
	if t.count == 0 {
		return nil
	}
	gen := t.gen
	mask := uint64(len(t.slots) - 1)
	pos := (hash >> 4) & mask
	for {
		sl := &t.slots[pos]
		if sl.gen != gen {
			return nil
		}
		if sl.hash == hash && sl.ns == ns && sl.key == key {
			return sl
		}
		pos = (pos + 1) & mask
	}
}

func (t *nativeWaveShardTable) upsert(ns txnhistory.Namespace, key string, hash uint64) *nativeWaveShardSlot {
	if t.gen == 0 {
		t.gen = 1
	}
	if len(t.slots) == 0 || (t.count+1)*10 >= len(t.slots)*6 {
		t.grow()
	}
	gen := t.gen
	mask := uint64(len(t.slots) - 1)
	pos := (hash >> 4) & mask
	for {
		sl := &t.slots[pos]
		if sl.gen != gen {
			*sl = nativeWaveShardSlot{
				gen:  gen,
				hash: hash,
				ns:   ns,
				key:  key,
			}
			t.count++
			t.usedIdxs = append(t.usedIdxs, uint32(pos))
			return sl
		}
		if sl.hash == hash && sl.ns == ns && sl.key == key {
			return sl
		}
		pos = (pos + 1) & mask
	}
}

// cowCombinerReq represents one eligible raw-KV or native-semantic cow_btree
// commit waiting on b.db.cow.writerMu flat combining. Both classes share the
// single db.cowCombiner queue so leadership hands off cleanly in FIFO order.
// Pooled via cowCombinerReqPool so contended waves incur no per-request channel
// or struct allocations; uncontended c=1 calls bypass the pool entirely.
type cowCombinerReq struct {
	isNative              bool
	b                     *Batch
	syncWrite             bool
	allDeletes            bool
	durability            journalDurability
	debugPtr              bool
	valueLogEnabled       bool
	eligibleIdxs          []int
	preflight             *cowGenerationPreflight
	hasCommandWAL         bool
	nativeReq             *cowNativeCommandWALRequest
	nativeHasBridge       bool
	promoted              bool
	fallbackStandalone    bool
	fallbackCleanupTarget uint64
	err                   error
	done                  chan struct{}
	next                  *cowCombinerReq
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
	r.isNative = false
	r.b = b
	r.syncWrite = syncWrite
	r.allDeletes = allDeletes
	r.durability = durability
	r.debugPtr = debugPtr
	r.valueLogEnabled = valueLogEnabled
	r.eligibleIdxs = eligibleIdxs
	r.preflight = preflight
	r.hasCommandWAL = b.commandWALAppend != nil
	r.nativeReq = nil
	r.nativeHasBridge = false
	r.promoted = false
	r.fallbackStandalone = false
	r.fallbackCleanupTarget = 0
	r.err = nil
	r.next = nil
	return r
}

func acquireCOWCombinerNativeReq(
	b *Batch,
	nativeReq *cowNativeCommandWALRequest,
	syncWrite bool,
) *cowCombinerReq {
	r := cowCombinerReqPool.Get().(*cowCombinerReq)
	r.isNative = true
	r.b = b
	r.syncWrite = syncWrite
	r.allDeletes = false
	r.durability = 0
	r.debugPtr = false
	r.valueLogEnabled = false
	r.eligibleIdxs = nil
	r.preflight = nil
	r.hasCommandWAL = false
	r.nativeReq = nativeReq
	r.nativeHasBridge = nativeReq != nil && nativeReq.bridge != nil
	r.promoted = false
	r.fallbackStandalone = false
	r.fallbackCleanupTarget = 0
	r.err = nil
	r.next = nil
	return r
}

func releaseCOWCombinerReq(r *cowCombinerReq) {
	r.isNative = false
	r.b = nil
	r.eligibleIdxs = nil
	r.preflight = nil
	r.nativeReq = nil
	r.nativeHasBridge = false
	r.promoted = false
	r.fallbackStandalone = false
	r.fallbackCleanupTarget = 0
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
	cur              *Batch
	curPrepared      bool
	curFinalized     bool
	hasPointers      bool
	waveMemberIdx    int
	member0Attempted bool
	opGateUnlock     func()
	sharedGuard      *backenddb.CommandWALStagingGuardV1
	files            [][]uint32
	dictionaries     [][]uint64
	resources        []*cowLiveResource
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

	// Test-only hooks for wave failure/panic/teardown verification.
	onWaveAfterAssignForTest          func(assignedCount int)
	onNativeWaveMidAppendForTest      func(memberIdx int) error
	onNativeWaveBeforeTeardownForTest func()

	groups                 atomic.Uint64
	coalescedCommits       atomic.Uint64
	fallbacks              atomic.Uint64
	nativeGroups           atomic.Uint64
	nativeCoalescedCommits atomic.Uint64
	nativeFallbacks        atomic.Uint64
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
		if next.isNative || next.hasCommandWAL != leaderHasCommandWAL {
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

func (fc *cowFlatCombiner) popCompatibleNativeLocked(leaderHasBridge, leaderDurable bool, leaderDeps, leaderEffects int, dst []*cowCombinerReq) []*cowCombinerReq {
	if leaderDeps > cowNativeFlatCombinerMaxGroupDeps || leaderEffects > cowNativeFlatCombinerMaxGroupEffects {
		return dst
	}
	totalDeps := leaderDeps
	totalEffects := leaderEffects
	for len(dst) < cowFlatCombinerMaxGroup && fc.head != nil {
		next := fc.head
		if !next.isNative || next.nativeHasBridge != leaderHasBridge || next.syncWrite != leaderDurable {
			break
		}
		if next.b == nil || next.b.cowState == nil || next.b.cowState.err != nil || next.b.cowState.native == nil || next.nativeReq == nil {
			break
		}
		var nextDeps, nextEffects int
		if plan := next.b.cowState.native.plan; plan != nil {
			nextDeps = len(plan.Dependencies)
			nextEffects = len(plan.Effects)
			if nextDeps > cowNativeFlatCombinerMaxGroupDeps-totalDeps ||
				nextEffects > cowNativeFlatCombinerMaxGroupEffects-totalEffects {
				break
			}
		}
		fc.head = next.next
		if fc.head == nil {
			fc.tail = nil
		}
		next.next = nil
		fc.queued.Add(-1)
		dst = append(dst, next)
		totalDeps += nextDeps
		totalEffects += nextEffects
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
		for k := count; k < stepB1Count; k++ {
			resetCOWCombinerPointerStaging(group[k].b, &producers)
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
	scratchLease, err = c.acquireExternal(scratchBytes)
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
		reclaimGen := c.reclaimGen()
		mutation, err = c.journal.Prepare(combinedEntries, nil, false)
		if errors.Is(err, memtable.ErrCOWCapacity) && c.releaseIdleWaveWorkersSince(reclaimGen) {
			mutation, err = c.journal.Prepare(combinedEntries, nil, false)
		}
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
							ownerLease, leaseErr := c.acquireExternal(ownerBytes)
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

type nativeWavePointKey struct {
	ns  txnhistory.Namespace
	key string
}

type nativeWavePrimaryKey struct {
	incarnation uint64
	key         string
}

type nativeWaveWorkingDocEntry struct {
	key nativeWavePrimaryKey
	doc []byte
}

type nativeWaveIntentBackup struct {
	req    *cowCombinerReq
	backup backenddb.CommandWALPayloadBackup
}

type nativeWavePendingReencode struct {
	req        *cowCombinerReq
	rebasePlan backenddb.NativePointRebaseCombinable
	startIdx   int
	endIdx     int
}

type nativeWaveEffectSpan struct {
	minKey string
	maxKey string
	effs   []txnhistory.Effect
}

type nativeWaveEffectRangeNS struct {
	ns     txnhistory.Namespace
	active bool
	used   bool
	spans  []nativeWaveEffectSpan
}

type nativeWaveMemberNSSpan struct {
	ns           txnhistory.Namespace
	slotIdx      int
	hasDep       bool
	hasRebaseEff bool
	hasEff       bool
	effEnded     bool
	monotonic    bool
	firstIdx     int
	lastIdx      int
	minKey       string
	maxKey       string
	disjoint     bool
}

type nativeWavePrimarySpan struct {
	minKey string
	maxKey string
	start  int
	end    int
}

type nativeWavePrimaryRangeInc struct {
	incarnation uint64
	active      bool
	used        bool
	spans       []nativeWavePrimarySpan
	keys        []string
}

type nativeWaveTrialPrimaryRange struct {
	incarnation uint64
	slotIdx     int
	active      bool
	firstKey    string
	lastKey     string
	keyStart    int
	hasKeys     bool
	keys        []string
}

const (
	nativeWavePointRead uint8 = 1 << iota
	nativeWavePointWrite
	nativeWavePointNonRebaseWrite
	nativeWavePointDedupEmitted
)

type nativeWavePrimaryState struct {
	doc       []byte
	hasDoc    bool
	nonRebase bool
}

type nativeWavePreRebaseKey struct {
	incarnation    uint64
	key            []byte
	stagedDoc      []byte
	precomputedDoc []byte
	rebaseEntryIdx int32
	rebasable      bool
	keyUnchanged   bool
	precomputedOK  bool
}

type nativeWaveShardRebasedDoc struct {
	memberIdx int32
	doc       backenddb.NativeWaveRebasedDoc
}

type nativeWavePreMember struct {
	precomputed          bool
	journalFailed        bool
	inspectOK            bool
	allRebasePrimaryNS   bool
	incsOverflow         bool
	memberHasRebase      bool
	deferredRebaseLookup bool
	numIncs              int
	incs                 [cowNativeFlatCombinerMaxDistinctCollections]uint64
	combinable           backenddb.NativePrimaryBatchCombinable
	rebasePlan           backenddb.NativePointRebaseCombinable
	concRebase           backenddb.NativeConcurrentPointRebaseCombinable
	concRebaseInto       backenddb.NativeConcurrentPointRebaseIntoCombinable
	idxRebase            backenddb.NativeIndexedPointRebaseCombinable
	memberEffectBytes    uint64
	keys                 []nativeWavePreRebaseKey
	depBuckets           [cowNativeStepAShards][]nativeWaveBucketItem
	effBuckets           [cowNativeStepAShards][]nativeWaveBucketItem
	keyBuckets           [cowNativeStepAShards][]nativeWaveBucketItem
	lookupBuf            []byte
}

func byteSlicesOverlap(a, b []byte) bool {
	if cap(a) == 0 || cap(b) == 0 {
		return false
	}
	aStart := uintptr(unsafe.Pointer(unsafe.SliceData(a)))
	bStart := uintptr(unsafe.Pointer(unsafe.SliceData(b)))
	aEnd := aStart + uintptr(cap(a))
	bEnd := bStart + uintptr(cap(b))
	return aStart < bEnd && bStart < aEnd
}

type nativeWaveScratch struct {
	pointFlags               map[nativeWavePointKey]uint8
	primaryState             map[nativeWavePrimaryKey]nativeWavePrimaryState
	shardedActive            bool
	shardedTables            [cowNativeStepAShards]nativeWaveShardTable
	shardedUniqueEffects     [cowNativeStepAShards][]txnhistory.Effect
	shardedRebasedDocs       [cowNativeStepAShards][]nativeWaveShardRebasedDoc
	shardedLookupBufs        [cowNativeStepAShards][]byte
	shardedDocSlabs          [cowNativeStepAShards][]byte
	trialPrimary             []nativeWavePrimaryKey
	trialPrimaryRebasable    []bool
	trialWorkingDocs         []nativeWaveWorkingDocEntry
	rebasedBackups           []nativeWaveIntentBackup
	memberRebasedDocs        []backenddb.NativeWaveRebasedDoc
	pendingReencodeDocs      []backenddb.NativeWaveRebasedDoc
	pendingReencodes         []nativeWavePendingReencode
	reencodePayloadBufs      [cowFlatCombinerMaxGroup][]byte
	effectRanges             [cowNativeFlatCombinerMaxDistinctCollections]nativeWaveEffectRangeNS
	numEffectRanges          int
	primaryRanges            [cowNativeFlatCombinerMaxDistinctCollections]nativeWavePrimaryRangeInc
	numPrimaryRanges         int
	trialPrimaryRanges       [cowNativeFlatCombinerMaxDistinctCollections]nativeWaveTrialPrimaryRange
	numTrialPrimaryRanges    int
	preMembers               [cowFlatCombinerMaxGroup]nativeWavePreMember
	lookupBuf                []byte
	combinedEffects          []txnhistory.Effect
	plans                    []backenddb.NativePrimaryBatchCombinable
	activeGroup              cowCombinerActiveGroup
	seqFenceUnlocks          [cowFlatCombinerMaxGroup]func()
	detachedOpenings         [cowFlatCombinerMaxGroup]*cowReadCut
	accepted                 [cowFlatCombinerMaxGroup]*cowCombinerReq
	waveMembers              [cowFlatCombinerMaxGroup]backenddb.NativeCommandWALWaveMember
	combinedCutStorage       cowPreparedCut
	tickets                  [cowFlatCombinerMaxGroup]rootpublication.AcceptedTicket
	descs                    [cowFlatCombinerMaxGroup]rootpublication.AcceptedDescriptor
	inspectFn                func(uint64, []byte) bool
	finalDocFn               func(uint64, []byte) ([]byte, bool)
	depRunFn                 func(int, int, func(int))
	stepBRunFn               func(int, int, func(int))
	stepBCache               *cowCache
	stepBJournalPending      bool
	stepBJournalDispatched   bool
	stepBInOuter             bool
	stepBMutation            txnMutationOwner
	stepBJournalErr          error
	hasRebaseMember          bool
	trialRebaseNeedsReencode bool
	trialIncs                [cowNativeFlatCombinerMaxDistinctCollections]uint64
	trialNumIncs             int
	memberMuts               int
	totalMutations           int
}

func (s *nativeWaveScratch) lookupFinalDoc(incarnation uint64, key []byte) ([]byte, bool) {
	if s.shardedActive {
		h := nativeWaveKeyHash(incarnation, key)
		sh := int(h & (cowNativeStepAShards - 1))
		ns := txnhistory.Namespace{
			Kind:           txnhistory.CollectionNamespace,
			Collection:     incarnation,
			Domain:         1,
			Interpretation: 1,
		}
		sl := s.shardedTables[sh].find(ns, nativeWaveBorrowedKey(key), h)
		if sl == nil || !sl.hasDoc {
			return nil, false
		}
		return sl.doc, true
	}
	st, ok := s.primaryState[nativeWavePrimaryKey{incarnation: incarnation, key: nativeWaveBorrowedKey(key)}]
	if !ok || !st.hasDoc {
		return nil, false
	}
	return st.doc, true
}

func (s *nativeWaveScratch) restoreRebasedBackups() {
	for i := len(s.rebasedBackups) - 1; i >= 0; i-- {
		b := s.rebasedBackups[i]
		if b.req != nil && b.req.nativeReq != nil && b.req.nativeReq.intent != nil {
			b.req.nativeReq.intent.RestoreTrustedPayload(b.backup)
		}
		s.rebasedBackups[i] = nativeWaveIntentBackup{}
	}
	s.rebasedBackups = s.rebasedBackups[:0]
}

func (s *nativeWaveScratch) runDepsParallel(tasks, work int, fn func(int)) {
	// Scale work by /8 so cowWaveWorkerPool's threshold=64 triggers at >=512 deps,
	// keeping smaller waves inline at 0.7-3.0 us without wakeup latency.
	s.stepBCache.runWave(tasks, work/8, fn)
}

func (s *nativeWaveScratch) runStepBParallel(tasks, work int, fn func(int)) {
	if s.stepBInOuter || !s.stepBCache.waveWorkersAvailable() {
		for i := 0; i < tasks; i++ {
			fn(i)
		}
		return
	}
	s.stepBInOuter = true
	defer func() { s.stepBInOuter = false }()
	if s.stepBJournalPending && !s.stepBJournalDispatched {
		s.stepBJournalDispatched = true
		c := s.stepBCache
		effects := s.combinedEffects
		c.runWave(1+tasks, work, func(idx int) {
			if idx == 0 {
				s.stepBMutation, s.stepBJournalErr = c.journal.PrepareEffects(nil, nil, false, effects)
				return
			}
			fn(idx - 1)
		})
		return
	}
	s.stepBCache.runWave(tasks, work, fn)
}

func (s *nativeWaveScratch) findEffectRangeNS(ns txnhistory.Namespace) int {
	for i := 0; i < s.numEffectRanges; i++ {
		if s.effectRanges[i].ns == ns {
			return i
		}
	}
	return -1
}

func (s *nativeWaveScratch) isActiveEffectRangeNS(ns txnhistory.Namespace) bool {
	for i := 0; i < s.numEffectRanges; i++ {
		if s.effectRanges[i].ns == ns {
			return s.effectRanges[i].active
		}
	}
	return false
}

func (s *nativeWaveScratch) materializeEffectRangeNS(idx int) {
	er := &s.effectRanges[idx]
	if !er.active {
		return
	}
	for i := range er.spans {
		effs := er.spans[i].effs
		for j := range effs {
			k := nativeWavePointKey{
				ns:  er.ns,
				key: nativeWaveBorrowedKey(effs[j].Key),
			}
			s.pointFlags[k] |= nativeWavePointWrite | nativeWavePointNonRebaseWrite
		}
		er.spans[i] = nativeWaveEffectSpan{}
	}
	er.spans = er.spans[:0]
	er.active = false
}

func (s *nativeWaveScratch) findPrimaryRangeInc(incarnation uint64) int {
	for i := 0; i < s.numPrimaryRanges; i++ {
		if s.primaryRanges[i].incarnation == incarnation {
			return i
		}
	}
	return -1
}

func (s *nativeWaveScratch) materializePrimaryRangeInc(idx int) {
	pr := &s.primaryRanges[idx]
	if !pr.active {
		return
	}
	for i := range pr.spans {
		sp := pr.spans[i]
		for j := sp.start; j < sp.end; j++ {
			pk := nativeWavePrimaryKey{incarnation: pr.incarnation, key: pr.keys[j]}
			st := s.primaryState[pk]
			st.nonRebase = true
			s.primaryState[pk] = st
		}
		pr.spans[i] = nativeWavePrimarySpan{}
	}
	clear(pr.keys[:len(pr.keys)])
	pr.keys = pr.keys[:0]
	pr.spans = pr.spans[:0]
	pr.active = false
}

func (s *nativeWaveScratch) materializeTrialPrimaryRange(tr *nativeWaveTrialPrimaryRange) {
	if !tr.active {
		return
	}
	if tr.slotIdx >= 0 {
		pr := &s.primaryRanges[tr.slotIdx]
		if tr.hasKeys && tr.keyStart >= 0 && tr.keyStart <= len(pr.keys) {
			for j := tr.keyStart; j < len(pr.keys); j++ {
				s.trialPrimary = append(s.trialPrimary, nativeWavePrimaryKey{incarnation: tr.incarnation, key: pr.keys[j]})
				s.trialPrimaryRebasable = append(s.trialPrimaryRebasable, false)
			}
			clear(pr.keys[tr.keyStart:len(pr.keys)])
			pr.keys = pr.keys[:tr.keyStart]
		}
		s.materializePrimaryRangeInc(tr.slotIdx)
	} else if len(tr.keys) > 0 {
		for _, k := range tr.keys {
			s.trialPrimary = append(s.trialPrimary, nativeWavePrimaryKey{incarnation: tr.incarnation, key: k})
			s.trialPrimaryRebasable = append(s.trialPrimaryRebasable, false)
		}
		clear(tr.keys[:len(tr.keys)])
		tr.keys = tr.keys[:0]
	}
	tr.active = false
	tr.hasKeys = false
	tr.firstKey = ""
	tr.lastKey = ""
}

func (s *nativeWaveScratch) rollbackTrialPrimaryRanges() {
	for i := 0; i < s.numTrialPrimaryRanges; i++ {
		tr := &s.trialPrimaryRanges[i]
		if tr.active && tr.hasKeys && tr.slotIdx >= 0 {
			pr := &s.primaryRanges[tr.slotIdx]
			if tr.keyStart >= 0 && tr.keyStart <= len(pr.keys) {
				clear(pr.keys[tr.keyStart:len(pr.keys)])
				pr.keys = pr.keys[:tr.keyStart]
			}
		}
		clear(tr.keys[:len(tr.keys)])
		tr.keys = tr.keys[:0]
		tr.incarnation = 0
		tr.slotIdx = -1
		tr.active = false
		tr.firstKey = ""
		tr.lastKey = ""
		tr.keyStart = 0
		tr.hasKeys = false
	}
	s.numTrialPrimaryRanges = 0
}

func (s *nativeWaveScratch) commitTrialPrimaryRanges() {
	for i := 0; i < s.numTrialPrimaryRanges; i++ {
		tr := &s.trialPrimaryRanges[i]
		slotIdx := tr.slotIdx
		if tr.active && tr.hasKeys {
			if slotIdx < 0 {
				if s.numPrimaryRanges < len(s.primaryRanges) {
					slotIdx = s.numPrimaryRanges
					s.numPrimaryRanges++
					pr := &s.primaryRanges[slotIdx]
					pr.incarnation = tr.incarnation
					pr.active = true
					pr.used = true
					pr.spans = pr.spans[:0]
					pr.keys = append(pr.keys[:0], tr.keys...)
					pr.spans = append(pr.spans, nativeWavePrimarySpan{
						minKey: tr.firstKey,
						maxKey: tr.lastKey,
						start:  0,
						end:    len(pr.keys),
					})
				}
			} else {
				pr := &s.primaryRanges[slotIdx]
				pr.spans = append(pr.spans, nativeWavePrimarySpan{
					minKey: tr.firstKey,
					maxKey: tr.lastKey,
					start:  tr.keyStart,
					end:    len(pr.keys),
				})
			}
		} else if slotIdx < 0 && s.numPrimaryRanges < len(s.primaryRanges) {
			slotIdx = s.numPrimaryRanges
			s.numPrimaryRanges++
			pr := &s.primaryRanges[slotIdx]
			pr.incarnation = tr.incarnation
			pr.active = false
			pr.used = true
			pr.spans = pr.spans[:0]
			pr.keys = pr.keys[:0]
		}
		clear(tr.keys[:len(tr.keys)])
		tr.keys = tr.keys[:0]
		tr.incarnation = 0
		tr.slotIdx = -1
		tr.active = false
		tr.firstKey = ""
		tr.lastKey = ""
		tr.keyStart = 0
		tr.hasKeys = false
	}
	s.numTrialPrimaryRanges = 0
}

func (s *nativeWaveScratch) inspectAndTrackPrimaryKey(
	incarnation uint64,
	key []byte,
	rebasable bool,
) (pk nativeWavePrimaryKey, tracked bool, prev nativeWavePrimaryState, exists bool) {
	pk = nativeWavePrimaryKey{incarnation: incarnation, key: nativeWaveBorrowedKey(key)}
	trIdx := -1
	for i := 0; i < s.numTrialPrimaryRanges; i++ {
		if s.trialPrimaryRanges[i].incarnation == incarnation {
			trIdx = i
			break
		}
	}
	if trIdx < 0 && s.numTrialPrimaryRanges < len(s.trialPrimaryRanges) {
		trIdx = s.numTrialPrimaryRanges
		s.numTrialPrimaryRanges++
		tr := &s.trialPrimaryRanges[trIdx]
		slotIdx := s.findPrimaryRangeInc(incarnation)
		tr.incarnation = incarnation
		tr.slotIdx = slotIdx
		tr.firstKey = ""
		tr.lastKey = ""
		tr.keyStart = 0
		tr.hasKeys = false
		tr.keys = tr.keys[:0]
		if slotIdx >= 0 {
			tr.active = s.primaryRanges[slotIdx].active
			if tr.active {
				tr.keyStart = len(s.primaryRanges[slotIdx].keys)
			}
		} else if !rebasable && (len(s.primaryState) == 0 || s.numPrimaryRanges > 0) {
			tr.active = true
		} else {
			tr.active = false
		}
	}
	if trIdx >= 0 {
		tr := &s.trialPrimaryRanges[trIdx]
		if tr.active {
			if rebasable {
				s.materializeTrialPrimaryRange(tr)
			} else {
				fk := tr.firstKey
				monotonic := !tr.hasKeys || tr.lastKey < pk.key
				if !tr.hasKeys {
					fk = pk.key
				}
				disjoint := monotonic
				if disjoint && tr.slotIdx >= 0 {
					for _, sp := range s.primaryRanges[tr.slotIdx].spans {
						if !(pk.key < sp.minKey || fk > sp.maxKey) {
							disjoint = false
							break
						}
					}
				}
				if disjoint {
					if !tr.hasKeys {
						tr.firstKey = pk.key
						tr.hasKeys = true
					}
					tr.lastKey = pk.key
					if tr.slotIdx >= 0 {
						s.primaryRanges[tr.slotIdx].keys = append(s.primaryRanges[tr.slotIdx].keys, pk.key)
					} else {
						tr.keys = append(tr.keys, pk.key)
					}
					return pk, true, nativeWavePrimaryState{}, false
				}
				s.materializeTrialPrimaryRange(tr)
			}
		}
	}
	if len(s.primaryState) > 0 {
		prev, exists = s.primaryState[pk]
	}
	return pk, false, prev, exists
}

func (s *nativeWaveScratch) inspectPrimaryKey(incarnation uint64, key []byte) bool {
	foundInc := false
	for j := 0; j < s.trialNumIncs; j++ {
		if s.trialIncs[j] == incarnation {
			foundInc = true
			break
		}
	}
	if !foundInc {
		if s.trialNumIncs >= cowNativeFlatCombinerMaxDistinctCollections {
			return false
		}
		s.trialIncs[s.trialNumIncs] = incarnation
		s.trialNumIncs++
	}
	s.memberMuts++
	if s.totalMutations+s.memberMuts > cowFlatCombinerMaxGroupEntries {
		return false
	}
	pk, tracked, _, exists := s.inspectAndTrackPrimaryKey(incarnation, key, false)
	if tracked {
		return true
	}
	if exists {
		return false
	}
	s.trialPrimary = append(s.trialPrimary, pk)
	s.trialPrimaryRebasable = append(s.trialPrimaryRebasable, false)
	return true
}

func (s *nativeWaveScratch) inspectRebaseKey(
	rebasePlan backenddb.NativePointRebaseCombinable,
	latest backenddb.NativeSemanticState,
	exact *backenddb.Snapshot,
	journal *txnhistory.History,
	curVisibleSeq uint64,
	startSeq uint64,
	incarnation uint64,
	key, stagedDoc []byte,
	rebasable bool,
) bool {
	foundInc := false
	for j := 0; j < s.trialNumIncs; j++ {
		if s.trialIncs[j] == incarnation {
			foundInc = true
			break
		}
	}
	if !foundInc {
		if s.trialNumIncs >= cowNativeFlatCombinerMaxDistinctCollections {
			return false
		}
		s.trialIncs[s.trialNumIncs] = incarnation
		s.trialNumIncs++
	}
	s.memberMuts++
	if s.totalMutations+s.memberMuts > cowFlatCombinerMaxGroupEntries {
		return false
	}
	pk, tracked, prev, exists := s.inspectAndTrackPrimaryKey(incarnation, key, rebasable)
	if tracked {
		return true
	}
	if exists {
		if !rebasable || prev.nonRebase {
			return false
		}
	}
	if rebasable {
		inWorking := exists && prev.hasDoc
		baseDoc := prev.doc
		keyUnchanged := curVisibleSeq == startSeq
		if !inWorking && !keyUnchanged && journal != nil {
			primaryNS := txnhistory.Namespace{
				Kind:           txnhistory.CollectionNamespace,
				Collection:     incarnation,
				Domain:         1,
				Interpretation: 1,
			}
			keyUnchanged = !journal.PointChangedIn(startSeq, primaryNS, key)
		}
		if !inWorking && keyUnchanged {
			s.trialWorkingDocs = append(s.trialWorkingDocs, nativeWaveWorkingDocEntry{key: pk, doc: stagedDoc})
		} else {
			if !inWorking {
				liveDoc, found, err := rebasePlan.LookupPrimaryDoc(latest, exact, incarnation, key, s.lookupBuf[:0])
				if err != nil || !found {
					return false
				}
				if cap(liveDoc) > cap(s.lookupBuf) && cap(liveDoc) <= 16384 {
					s.lookupBuf = liveDoc[:0]
				}
				baseDoc = liveDoc
			}
			newDoc, changed, err := rebasePlan.RebaseWavePoint(incarnation, key, baseDoc)
			if err != nil || !changed || len(newDoc) == 0 {
				return false
			}
			s.trialWorkingDocs = append(s.trialWorkingDocs, nativeWaveWorkingDocEntry{key: pk, doc: newDoc})
			if !bytes.Equal(stagedDoc, newDoc) {
				s.trialRebaseNeedsReencode = true
				s.memberRebasedDocs = append(s.memberRebasedDocs, backenddb.NativeWaveRebasedDoc{
					Incarnation: incarnation,
					Key:         key,
					Doc:         newDoc,
				})
			}
		}
	}
	s.trialPrimary = append(s.trialPrimary, pk)
	s.trialPrimaryRebasable = append(s.trialPrimaryRebasable, rebasable)
	return true
}

var nativeWaveScratchPool = sync.Pool{
	New: func() any {
		s := &nativeWaveScratch{
			pointFlags:            make(map[nativeWavePointKey]uint8, 256),
			primaryState:          make(map[nativeWavePrimaryKey]nativeWavePrimaryState, 256),
			trialPrimary:          make([]nativeWavePrimaryKey, 0, 64),
			trialPrimaryRebasable: make([]bool, 0, 64),
			pendingReencodes:      make([]nativeWavePendingReencode, 0, cowFlatCombinerMaxGroup),
			combinedEffects:       make([]txnhistory.Effect, 0, 256),
			plans:                 make([]backenddb.NativePrimaryBatchCombinable, 0, cowFlatCombinerMaxGroup),
		}
		s.inspectFn = s.inspectPrimaryKey
		s.finalDocFn = s.lookupFinalDoc
		s.depRunFn = s.runDepsParallel
		s.stepBRunFn = s.runStepBParallel
		return s
	},
}

func acquireNativeWaveScratch() *nativeWaveScratch {
	return acquireNativeWaveScratchForCache(nil)
}

func acquireNativeWaveScratchForCache(c *cowCache) *nativeWaveScratch {
	if c != nil {
		for i := range c.nativeWaveScratches {
			if s := c.nativeWaveScratches[i].Swap(nil); s != nil {
				return s
			}
		}
	}
	return nativeWaveScratchPool.Get().(*nativeWaveScratch)
}

func compareNativeWaveEffect(a, b txnhistory.Effect) int {
	if a.Namespace != b.Namespace {
		if c := cmp.Compare(a.Namespace.Kind, b.Namespace.Kind); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Namespace.Collection, b.Namespace.Collection); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Namespace.Domain, b.Namespace.Domain); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Namespace.Interpretation, b.Namespace.Interpretation); c != 0 {
			return c
		}
	}
	return bytes.Compare(a.Key, b.Key)
}

const (
	cowNativeFlatCombinerMaxGroupDeps    = cowFlatCombinerMaxGroupEntries
	cowNativeFlatCombinerMaxGroupEffects = cowFlatCombinerMaxGroupEntries
	cowNativeFlatCombinerMaxRetainCap    = 20480
	// Conservative upper bound >= unsafe.Sizeof(txnhistory.effect{}) (72B on 64-bit).
	cowNativeFlatCombinerEffectRecBytes = 128
)

func releaseNativeWaveScratch(s *nativeWaveScratch) {
	releaseNativeWaveScratchForCache(nil, s)
}

func releaseNativeWaveScratchForCache(c *cowCache, s *nativeWaveScratch) {
	if s == nil {
		return
	}
	// Clear every hosted per-wave array and storage slot unconditionally on
	// every exit path (normal, fallback, poison, and panic unwind).
	s.activeGroup = cowCombinerActiveGroup{}
	clear(s.seqFenceUnlocks[:])
	clear(s.detachedOpenings[:])
	clear(s.accepted[:])
	clear(s.waveMembers[:])
	s.combinedCutStorage = cowPreparedCut{}
	clear(s.tickets[:])
	clear(s.descs[:])
	clear(s.trialIncs[:])
	s.trialNumIncs = 0
	s.memberMuts = 0
	s.totalMutations = 0
	s.stepBCache = nil
	s.stepBJournalPending = false
	s.stepBJournalDispatched = false
	s.stepBInOuter = false
	s.stepBMutation = txnMutationOwner{}
	s.stepBJournalErr = nil
	s.hasRebaseMember = false
	s.shardedActive = false
	s.trialRebaseNeedsReencode = false
	s.numEffectRanges = 0
	s.numPrimaryRanges = 0
	s.numTrialPrimaryRanges = 0
	oversized := len(s.pointFlags) > cowNativeFlatCombinerMaxRetainCap ||
		len(s.primaryState) > cowNativeFlatCombinerMaxRetainCap ||
		cap(s.trialPrimary) > cowNativeFlatCombinerMaxRetainCap ||
		cap(s.trialPrimaryRebasable) > cowNativeFlatCombinerMaxRetainCap ||
		cap(s.trialWorkingDocs) > cowNativeFlatCombinerMaxRetainCap ||
		cap(s.rebasedBackups) > cowNativeFlatCombinerMaxRetainCap ||
		cap(s.memberRebasedDocs) > cowNativeFlatCombinerMaxRetainCap ||
		cap(s.pendingReencodeDocs) > cowNativeFlatCombinerMaxRetainCap ||
		cap(s.pendingReencodes) > cowFlatCombinerMaxGroup ||
		cap(s.lookupBuf) > 16384 ||
		cap(s.combinedEffects) > cowNativeFlatCombinerMaxRetainCap ||
		cap(s.plans) > cowNativeFlatCombinerMaxRetainCap
	if !oversized {
		const shardRetainCap = cowNativeFlatCombinerMaxRetainCap / 2
		for sh := 0; sh < cowNativeStepAShards; sh++ {
			if len(s.shardedTables[sh].slots) > shardRetainCap*2 ||
				cap(s.shardedUniqueEffects[sh]) > shardRetainCap ||
				cap(s.shardedRebasedDocs[sh]) > shardRetainCap {
				oversized = true
				break
			}
		}
	}
	if !oversized {
		for i := range s.effectRanges {
			if cap(s.effectRanges[i].spans) > cowNativeFlatCombinerMaxRetainCap {
				oversized = true
				break
			}
		}
	}
	if !oversized {
		for i := range s.primaryRanges {
			if cap(s.primaryRanges[i].spans) > cowNativeFlatCombinerMaxRetainCap ||
				cap(s.primaryRanges[i].keys) > cowNativeFlatCombinerMaxRetainCap {
				oversized = true
				break
			}
		}
	}
	if !oversized {
		for i := range s.trialPrimaryRanges {
			if cap(s.trialPrimaryRanges[i].keys) > cowNativeFlatCombinerMaxRetainCap {
				oversized = true
				break
			}
		}
	}
	if !oversized {
		const bucketRetainCap = cowNativeFlatCombinerMaxRetainCap / 2
		for i := range s.preMembers {
			if cap(s.preMembers[i].keys) > cowNativeFlatCombinerMaxRetainCap ||
				cap(s.preMembers[i].lookupBuf) > 16384 {
				oversized = true
				break
			}
			for sh := 0; sh < cowNativeStepAShards; sh++ {
				if cap(s.preMembers[i].depBuckets[sh]) > bucketRetainCap ||
					cap(s.preMembers[i].effBuckets[sh]) > bucketRetainCap ||
					cap(s.preMembers[i].keyBuckets[sh]) > bucketRetainCap {
					oversized = true
					break
				}
			}
			if oversized {
				break
			}
		}
	}
	if oversized {
		// Discard oversized scratch rather than pinning bloated map buckets
		// or slice backing arrays in the sync.Pool across future small waves.
		clear(s.shardedTables[:])
		clear(s.shardedUniqueEffects[:])
		clear(s.shardedRebasedDocs[:])
		clear(s.reencodePayloadBufs[:])
		clear(s.shardedLookupBufs[:])
		clear(s.shardedDocSlabs[:])
		clear(s.effectRanges[:])
		clear(s.primaryRanges[:])
		clear(s.trialPrimaryRanges[:])
		clear(s.preMembers[:])
		s.pendingReencodeDocs = nil
		s.pendingReencodes = nil
		s.inspectFn = nil
		s.finalDocFn = nil
		s.depRunFn = nil
		s.stepBRunFn = nil
		return
	}
	clear(s.pointFlags)
	clear(s.primaryState)
	for sh := 0; sh < cowNativeStepAShards; sh++ {
		if s.shardedTables[sh].count > 0 || len(s.shardedTables[sh].usedIdxs) > 0 {
			s.shardedTables[sh].resetAfterWave()
		}
		if ue := s.shardedUniqueEffects[sh]; len(ue) > 0 {
			clear(ue)
			s.shardedUniqueEffects[sh] = ue[:0]
		}
		if rd := s.shardedRebasedDocs[sh]; len(rd) > 0 {
			clear(rd)
			s.shardedRebasedDocs[sh] = rd[:0]
		}
		if cap(s.shardedLookupBufs[sh]) > 16384 {
			s.shardedLookupBufs[sh] = nil
		} else if s.shardedLookupBufs[sh] != nil {
			s.shardedLookupBufs[sh] = s.shardedLookupBufs[sh][:0]
		}
		if cap(s.shardedDocSlabs[sh]) > 256<<10 {
			s.shardedDocSlabs[sh] = nil
		} else if s.shardedDocSlabs[sh] != nil {
			s.shardedDocSlabs[sh] = s.shardedDocSlabs[sh][:0]
		}
	}
	// trialPrimary, trialWorkingDocs, and memberRebasedDocs are resliced to [:0]
	// per member in the serial Step A loop without clearing; clear full cap on
	// release so elements beyond the last member's len are never pinned across waves.
	clear(s.trialPrimary[:cap(s.trialPrimary)])
	s.trialPrimary = s.trialPrimary[:0]
	s.trialPrimaryRebasable = s.trialPrimaryRebasable[:0]
	clear(s.trialWorkingDocs[:cap(s.trialWorkingDocs)])
	s.trialWorkingDocs = s.trialWorkingDocs[:0]
	clear(s.rebasedBackups)
	s.rebasedBackups = s.rebasedBackups[:0]
	clear(s.memberRebasedDocs[:cap(s.memberRebasedDocs)])
	s.memberRebasedDocs = s.memberRebasedDocs[:0]
	clear(s.pendingReencodeDocs)
	s.pendingReencodeDocs = s.pendingReencodeDocs[:0]
	clear(s.pendingReencodes)
	s.pendingReencodes = s.pendingReencodes[:0]
	for i := range s.reencodePayloadBufs {
		if cap(s.reencodePayloadBufs[i]) > 512<<10 {
			s.reencodePayloadBufs[i] = nil
		} else if s.reencodePayloadBufs[i] != nil {
			s.reencodePayloadBufs[i] = s.reencodePayloadBufs[i][:0]
		}
	}
	for i := range s.effectRanges {
		sp := s.effectRanges[i].spans
		clear(sp)
		s.effectRanges[i] = nativeWaveEffectRangeNS{spans: sp[:0]}
	}
	for i := range s.primaryRanges {
		sp := s.primaryRanges[i].spans
		ks := s.primaryRanges[i].keys
		clear(sp)
		clear(ks)
		s.primaryRanges[i] = nativeWavePrimaryRangeInc{spans: sp[:0], keys: ks[:0]}
	}
	for i := range s.trialPrimaryRanges {
		ks := s.trialPrimaryRanges[i].keys
		clear(ks)
		s.trialPrimaryRanges[i] = nativeWaveTrialPrimaryRange{keys: ks[:0]}
	}
	for i := range s.preMembers {
		pm := &s.preMembers[i]
		clear(pm.keys)
		var depB, effB, keyB [cowNativeStepAShards][]nativeWaveBucketItem
		for sh := 0; sh < cowNativeStepAShards; sh++ {
			depB[sh] = pm.depBuckets[sh][:0]
			effB[sh] = pm.effBuckets[sh][:0]
			keyB[sh] = pm.keyBuckets[sh][:0]
		}
		s.preMembers[i] = nativeWavePreMember{
			keys:       pm.keys[:0],
			depBuckets: depB,
			effBuckets: effB,
			keyBuckets: keyB,
			lookupBuf:  pm.lookupBuf[:0],
		}
		s.preMembers[i].concRebase = nil
	}
	s.lookupBuf = s.lookupBuf[:0]
	clear(s.combinedEffects)
	s.combinedEffects = s.combinedEffects[:0]
	clear(s.plans)
	s.plans = s.plans[:0]
	if c != nil && !c.readClosed.Load() {
		for i := range c.nativeWaveScratches {
			if c.nativeWaveScratches[i].CompareAndSwap(nil, s) {
				if !c.readClosed.Load() {
					return
				}
				if c.nativeWaveScratches[i].CompareAndSwap(s, nil) {
					nativeWaveScratchPool.Put(s)
				}
				return
			}
		}
	}
	nativeWaveScratchPool.Put(s)
}

func nativeWaveBorrowedKey(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(unsafe.SliceData(b), len(b))
}

func (b *Batch) eligibleForCOWFlatCombinerNative(syncWrite bool) (*cowNativeCommandWALRequest, bool) {
	if b == nil || b.db == nil || b.db.cow == nil || b.cowState == nil || b.cowState.err != nil {
		return nil, false
	}
	if !b.db.externalCommandWAL || len(b.entries) != 0 || durabilitycut.Enabled() {
		return nil, false
	}
	if b.rawTxnPairAdmission() != nil || b.hasViewOps || len(b.stableViewValueLeaseChunks) > 0 || b.hasDeleteRanges {
		return nil, false
	}
	if tx := b.cowState.txn; tx != nil {
		if len(tx.reads) != 0 || (tx.cow != nil && len(tx.cow.ranges) != 0) {
			return nil, false
		}
	}
	if b.db.closing.Load() || b.db.cow.readClosed.Load() || b.db.cowCombiner.poisoned.Load() {
		return nil, false
	}
	if b.db.ownedCloseGuard != nil && b.db.ownedCloseGuard.CheckClose() != nil {
		return nil, false
	}
	owner := b.cowState.native
	if owner == nil || owner.plan == nil || owner.commandWALReq == nil || owner.sealTarget != nil || owner.sealReceipt != nil {
		return nil, false
	}
	r := owner.commandWALReq
	native := owner.plan
	intent := r.intent
	if intent == nil || intent.RequestsExactSeal() || intent.AssignedLSN() != 0 {
		return nil, false
	}
	if native.Finalizer != nil || native.Resources != nil || native.ObserveAssigned != nil ||
		native.RequireInlineCompositeRaw || native.RequestJournalCompletion ||
		native.PrebuiltEffects != nil || len(native.Projections) != 0 ||
		native.AdmittedBytes != 0 || native.CleanupBytes != 0 {
		return nil, false
	}
	if native.State != nil || native.Reprepare == nil {
		return nil, false
	}
	combinable, ok := native.Reprepare.(backenddb.NativePrimaryBatchCombinable)
	if !ok || !combinable.CanCombineNativePrimaryBatch() {
		return nil, false
	}
	if native.BeforeLogicalInstall != nil || native.AfterLogicalInstall != nil || native.LogicalInstallFenceKey != 0 {
		if native.LogicalInstallFenceKey == 0 ||
			native.AcquireLogicalInstallFence == nil ||
			native.BumpLogicalInstallSeq == nil ||
			native.ReleaseLogicalInstallFence == nil {
			return nil, false
		}
	}
	if r.bridge == nil {
		if r.durable || syncWrite {
			return nil, false
		}
	} else {
		if r.completion == nil {
			return nil, false
		}
		if _, ok := r.completion.(backenddb.NativeCommandWALWaveCompletion); !ok {
			return nil, false
		}
	}
	return r, true
}

func (b *Batch) tryCOWFlatCombinerNative(
	nativeReq *cowNativeCommandWALRequest,
	syncWrite bool,
	unlockWriteMu func(),
) (handled bool, soloLeader bool, writerMuHeld bool, cleanupTarget uint64, err error) {
	fc := &b.db.cowCombiner
	fc.mu.Lock()
	if !fc.active {
		fc.active = true
		fc.mu.Unlock()
		return b.runCOWFlatCombinerNativeLeader(nativeReq, syncWrite, unlockWriteMu)
	}

	req := acquireCOWCombinerNativeReq(b, nativeReq, syncWrite)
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
		return b.runCOWFlatCombinerNativeLeader(nativeReq, syncWrite, unlockWriteMu)
	}
	fallback := req.fallbackStandalone
	cleanupTarget = req.fallbackCleanupTarget
	resErr := req.err
	releaseCOWCombinerReq(req)
	if fallback {
		return false, false, false, cleanupTarget, nil
	}
	unlockWriteMu()
	return true, false, false, 0, resErr
}

func (b *Batch) runCOWFlatCombinerNativeLeader(
	nativeReq *cowNativeCommandWALRequest,
	syncWrite bool,
	unlockWriteMu func(),
) (handled bool, soloLeader bool, writerMuHeld bool, cleanupTarget uint64, err error) {
	fc := &b.db.cowCombiner
	b.db.cow.writerMu.Lock()
	// Uncontended c=1 fast path: zero pool gets, zero channel ops, zero heap allocs.
	if fc.queued.Load() == 0 {
		return false, true, true, 0, nil
	}

	var stackGroup [cowFlatCombinerMaxGroup]*cowCombinerReq
	leaderReq := cowCombinerReq{
		isNative:        true,
		b:               b,
		syncWrite:       syncWrite,
		nativeReq:       nativeReq,
		nativeHasBridge: nativeReq.bridge != nil,
	}
	group := append(stackGroup[:0], &leaderReq)
	leaderDeps, leaderEffects := 0, 0
	if b.cowState != nil && b.cowState.native != nil && b.cowState.native.plan != nil {
		leaderDeps = len(b.cowState.native.plan.Dependencies)
		leaderEffects = len(b.cowState.native.plan.Effects)
	}
	fc.mu.Lock()
	group = fc.popCompatibleNativeLocked(leaderReq.nativeHasBridge, leaderReq.syncWrite, leaderDeps, leaderEffects, group)
	fc.mu.Unlock()
	if len(group) == 1 {
		return false, true, true, 0, nil
	}

	leaderCompleted := false
	defer func() {
		if !leaderCompleted {
			unlockWriteMu()
		}
	}()
	b.db.executeNativeCOWFlatCombinerGroup(group)
	leaderCompleted = true
	if leaderReq.fallbackStandalone {
		return false, false, false, leaderReq.fallbackCleanupTarget, nil
	}
	unlockWriteMu()
	return true, false, false, 0, leaderReq.err
}

func (c *cowCache) prepareNativeWaveOnlyInto(state backenddb.NativeSemanticState, dst *cowPreparedCut) (*cowPreparedCut, error) {
	c.prepareCalls.Add(1)
	if state == nil {
		return nil, fmt.Errorf("empty COW native wave state")
	}
	old := c.cut
	shards := len(c.writers)
	bytes := cowWriteCutCharge(shards) + memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowPreparedCut{})))
	leaseVal, err := c.acquireExternalValue(bytes)
	if err != nil {
		return nil, err
	}
	p := dst
	if p == nil {
		p = &cowPreparedCut{}
	} else {
		*p = cowPreparedCut{}
	}
	p.cache = c
	old.refs.Add(1)
	p.opening = old
	next := c.takeRecycledCut()
	if next == nil {
		next = &cowReadCut{}
	}
	next.visibleCommandLSN = old.visibleCommandLSN
	next.logicalSeq = old.logicalSeq
	next.frozenLogicalSeq = old.frozenLogicalSeq
	next.frozenCommandLSN = old.frozenCommandLSN
	next.frozenSemanticRootSet = old.frozenSemanticRootSet
	next.semanticRootSet = old.semanticRootSet
	next.basis = old.basis
	next.leaseStorage = leaseVal
	next.lease = &next.leaseStorage
	next.cache = c
	p.lease = next.lease
	next.initShards(shards)
	next.basis.retain()
	retainCOWSemanticState(next)
	if old.frozenSet != nil {
		next.frozenSet = old.frozenSet
		next.frozenSet.retain()
		next.frozen = old.frozen
	} else if len(old.frozen) > 0 {
		next.frozen = make([]cowTable, len(old.frozen))
		copy(next.frozen, old.frozen)
		for i := range next.frozen {
			if !next.frozen[i].root.RetainOwned() {
				panic("lost owned COW frozen root")
			}
		}
	}
	for i := 0; i < shards; i++ {
		next.shards[i] = old.shards[i]
		if !next.shards[i].root.RetainOwned() {
			panic("lost owned COW root")
		}
	}
	if next.semanticRootSet != nil {
		if record := next.semanticRootSet.Release(); record != nil {
			panic("lost opening semantic edge")
		}
	}
	next.semanticRootSet = state
	p.next = next
	return p, nil
}

// publishAcceptedNativeWave atomically installs a multi-member native wave cut
// and all m accepted tickets under strict accepted.mu -> c.cutMu lock order.
// onBeforeCutSwap runs infallibly after BeginInstallWave succeeds and before
// c.cutMu.Lock() swaps the live cut.
func (p *cowPreparedCut) publishAcceptedNativeWave(
	tickets []rootpublication.AcceptedTicket,
	descriptors []rootpublication.AcceptedDescriptor,
	owners []*cowNativeOwner,
	onBeforeCutSwap func(),
) (*cowReadCut, error) {
	if p.consumed {
		panic("consumed COW cut")
	}
	c := p.cache
	hasTickets := false
	for _, tk := range tickets {
		if tk.Valid() {
			hasTickets = true
			break
		}
	}
	var waveInstall rootpublication.AcceptedWaveInstall
	waveCommitted := false
	if hasTickets {
		if c.prefix == nil {
			return nil, rootpublication.ErrAcceptedReceipt
		}
		var err error
		waveInstall, err = c.prefix.BeginInstallWave(tickets, descriptors)
		if err != nil {
			return nil, err
		}
		defer func() {
			if !waveCommitted {
				waveInstall.Abort()
			}
		}()
	}
	if onBeforeCutSwap != nil {
		onBeforeCutSwap()
	}
	c.publications.Add(1)
	c.cutMu.Lock()
	old := c.cut
	if p.opening != old {
		c.cutMu.Unlock()
		panic("COW opening cut changed")
	}
	c.cut = p.next
	for _, owner := range owners {
		if owner != nil {
			owner.plan = nil
			owner.commandWALReq = nil
		}
	}
	if hasTickets {
		waveInstall.Commit()
		waveCommitted = true
	}
	c.activeCuts.Add(1)
	p.next.refs.Store(1)
	c.liveCut.Store(p.next)
	p.opening = nil
	last := old.refs.Add(-2) == 0
	c.cutMu.Unlock()
	p.consumed = true
	if last {
		return old, nil
	}
	return nil, nil
}

func (db *DB) executeNativeCOWFlatCombinerGroup(group []*cowCombinerReq) {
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
		wavePublicUnlock     func()
		seqFenceLockedCount  int
		mutation             txnMutationOwner
		combinedCut          *cowPreparedCut
		pendingState         backenddb.NativeSemanticState
		oldCut               *cowReadCut
		detachedOpeningCount int
		acceptedCount        int
		assignedCount        int
		walAppendInFlight    bool
		waveMembersActive    int
		scratch              *nativeWaveScratch
	)

	unlockSeqFences := func() {
		if scratch == nil {
			seqFenceLockedCount = 0
			return
		}
		for i := seqFenceLockedCount - 1; i >= 0; i-- {
			if fn := scratch.seqFenceUnlocks[i]; fn != nil {
				scratch.seqFenceUnlocks[i] = nil
				fn()
			}
		}
		seqFenceLockedCount = 0
	}
	releaseWaveGates := func() {
		if scratch != nil && scratch.activeGroup.sharedGuard != nil {
			scratch.activeGroup.sharedGuard.Release()
			scratch.activeGroup.sharedGuard = nil
		}
		if wavePublicUnlock != nil {
			fn := wavePublicUnlock
			wavePublicUnlock = nil
			fn()
		}
	}

	defer func() {
		if !waveCompleted {
			anyAssigned := walAppendInFlight || assignedCount > 0
			if !anyAssigned {
				for _, r := range group {
					if r.b.cowState.receipt.Assigned ||
						(r.nativeReq != nil && r.nativeReq.intent != nil && r.nativeReq.intent.AssignedLSN() != 0) {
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
					var intentLSN uint64
					if r.nativeReq != nil && r.nativeReq.intent != nil {
						intentLSN = r.nativeReq.intent.AssignedLSN()
					}
					if r.b.cowState.receipt.Assigned || intentLSN != 0 {
						if intentLSN != 0 && r.b.cowState.receipt.AssignedLSN == 0 {
							r.b.cowState.receipt.AssignedLSN = intentLSN
						}
						r.b.cowState.receipt.Assigned = true
						r.b.cowState.receipt.Uncertain = true
						r.b.cowState.accepted = rootpublication.AcceptedTicket{}
					} else if r.b.cowState.accepted.Valid() {
						_ = r.b.cowState.accepted.CancelAccepted()
						r.b.cowState.accepted = rootpublication.AcceptedTicket{}
					}
				}
			}
			// Cancel any unconsumed wave barrier spares on panic unwind.
			if scratch != nil {
				for i := 0; i < waveMembersActive; i++ {
					if scratch.waveMembers[i].Spare.Valid() {
						s := scratch.waveMembers[i].Spare
						scratch.waveMembers[i].Spare = rootpublication.AcceptedTicket{}
						_ = s.CancelAccepted()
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
		unlockSeqFences()
		if !writerUnlocked {
			fc.activeGroup = nil
		}
		if scratch != nil && scratch.stepBMutation.Valid() {
			m := scratch.stepBMutation
			scratch.stepBMutation = txnMutationOwner{}
			m.Cancel()
			c.updateTxnStats()
		}
		if mutation.Valid() {
			mutation.Cancel()
			mutation = txnMutationOwner{}
			c.updateTxnStats()
		}
		if pendingState != nil {
			if deferred, ok := pendingState.(backenddb.NativeDeferredRootPublisher); ok {
				deferred.CancelDeferredRoots()
			}
		}
		if combinedCut != nil && !combinedCut.consumed {
			if combinedCut.next != nil && combinedCut.next.semanticRootSet != nil {
				if deferred, ok := combinedCut.next.semanticRootSet.(backenddb.NativeDeferredRootPublisher); ok {
					deferred.CancelDeferredRoots()
				}
			}
			combinedCut.cancel()
		}
		if !leaderReleased {
			for _, r := range group {
				if r.b.cowState.guard != nil {
					r.b.cowState.guard.Release()
					r.b.cowState.guard = nil
				}
				r.b.cowState.inPublication = false
			}
			releaseWaveGates()
		}
		unlockWriter()
		releaseLeader()
		var failedCleanupSeq uint64
		hasFallback := false
		if pendingState != nil || combinedCut != nil {
			for _, r := range group {
				if r.fallbackStandalone {
					hasFallback = true
					break
				}
			}
		}
		if pendingState != nil {
			record := pendingState.Release()
			pendingState = nil
			if record != nil {
				c.semanticMu.Lock()
				c.enqueueSemanticLocked(record)
				if hasFallback {
					failedCleanupSeq = c.semanticEnqueued
				}
				c.semanticMu.Unlock()
				c.wakeSemanticCleanup()
			}
		}
		if combinedCut != nil {
			cutSeq, cleanupErr := combinedCut.drainCancelledWithSeq()
			if cleanupErr != nil {
				db.reportError(cleanupErr)
			}
			combinedCut = nil
			if hasFallback && cutSeq > failedCleanupSeq {
				failedCleanupSeq = cutSeq
			}
		}
		if scratch != nil {
			for i := 0; i < detachedOpeningCount; i++ {
				if opening := scratch.detachedOpenings[i]; opening != nil {
					scratch.detachedOpenings[i] = nil
					if cleanupErr := c.releaseCut(opening); cleanupErr != nil {
						db.reportError(cleanupErr)
					}
				}
			}
		}
		if oldCut != nil {
			if cleanupErr := oldCut.drain(); cleanupErr != nil {
				db.reportError(cleanupErr)
			}
			oldCut = nil
		}
		if !waveCompleted && scratch != nil {
			scratch.restoreRebasedBackups()
		}
		releaseNativeWaveScratchForCache(c, scratch)
		scratch = nil
		if failedCleanupSeq != 0 {
			// Pass the exact failed-wave cleanup seq to each fallback member so
			// every member releases its shared db.writeMu admission BEFORE
			// waiting on semanticCleanupLoop (never blocking exclusive Close()).
			for _, r := range group {
				if r.fallbackStandalone {
					r.fallbackCleanupTarget = failedCleanupSeq
				}
			}
		}
		wakeFollowers()
	}()

	// Step A: Dependency, non-point filter, incarnation validation, and
	// pairwise-disjointness filter — strictly BEFORE any WAL LSN!
	if db.closing.Load() || c.readClosed.Load() || fc.poisoned.Load() ||
		c.cut == nil || c.cut.semanticRootSet == nil || c.cut.basis == nil || c.cut.basis.snapshot == nil ||
		c.cut.logicalSeq > ^uint64(0)-uint64(len(group)) {
		fc.nativeFallbacks.Add(uint64(len(group)))
		for _, r := range group {
			r.fallbackStandalone = true
		}
		waveCompleted = true
		return
	}
	if err := c.ensureTxnJournal(); err != nil {
		fc.nativeFallbacks.Add(uint64(len(group)))
		for _, r := range group {
			r.fallbackStandalone = true
		}
		waveCompleted = true
		return
	}

	latest := c.cut.semanticRootSet
	exact := c.cut.basis.snapshot
	curVisibleSeq := c.cut.logicalSeq

	scratch = acquireNativeWaveScratchForCache(c)
	scratch.stepBCache = c
	var distinctIncs [cowNativeFlatCombinerMaxDistinctCollections]uint64
	numIncs := 0
	totalDeps := 0
	totalEffects := 0
	var totalEffectKeyBytes uint64
	maxWaveEffects := cowNativeFlatCombinerMaxGroupEffects
	var (
		journalCap      int
		journalMaxBytes uint64
	)
	if c.journal != nil {
		journalCap = c.txnJournalCapacity()
		journalMaxBytes = c.budget.Limits().MaxInFlightBytes / 8
		if journalCap < maxWaveEffects {
			maxWaveEffects = journalCap
		}
	}

	// Parallel Step A pre-pass on cowWaveWorkerPool: offload read-only journal
	// validation, InspectNativePointRebase, LookupPrimaryDoc, and first-in-wave
	// RebaseWavePoint across worker slots (one slot exclusively owns group[gi]).
	//
	// Deadlock invariant: cowWaveWorkerPool.runMu is non-reentrant, so worker
	// closures MUST NEVER call c.runWave, scratch.depRunFn, or
	// c.journal.ValidateDependenciesParallel.
	if len(group) >= 2 && c.waveWorkersAvailable() {
		var (
			preEligible  [cowFlatCombinerMaxGroup]int
			prePlanWords [cowFlatCombinerMaxGroup][2]unsafe.Pointer
			preCount     int
			prePlanCount int
			preWork      int
			hasDupPlan   bool
		)
		for gi, r := range group {
			b := r.b
			if b.cowState.err != nil || b.cowState.native == nil || b.cowState.native.plan == nil {
				continue
			}
			plan := b.cowState.native.plan
			combinable, ok := plan.Reprepare.(backenddb.NativePrimaryBatchCombinable)
			if !ok || !combinable.CanCombineNativePrimaryBatch() || plan.ValidateWriteEffects != nil ||
				plan.PrebuiltEffects != nil || len(plan.Projections) != 0 ||
				plan.AdmittedBytes != 0 || plan.CleanupBytes != 0 {
				continue
			}
			if len(plan.Dependencies) > cowNativeFlatCombinerMaxGroupDeps ||
				len(plan.Effects) > maxWaveEffects {
				continue
			}
			pointOnly := true
			for i := range plan.Dependencies {
				if plan.Dependencies[i].Kind != txnhistory.PointEffect {
					pointOnly = false
					break
				}
			}
			var memberEffectKeyBytes uint64
			if pointOnly {
				for i := range plan.Effects {
					if plan.Effects[i].Kind != txnhistory.PointEffect {
						pointOnly = false
						break
					}
					kl := uint64(len(plan.Effects[i].Key))
					if kl > ^uint64(0)-memberEffectKeyBytes {
						pointOnly = false
						break
					}
					memberEffectKeyBytes += kl
				}
			}
			if !pointOnly {
				continue
			}
			var rebasePlan backenddb.NativePointRebaseCombinable
			memberHasRebase := false
			if r.nativeReq != nil && r.nativeReq.intent != nil {
				if rc, ok := combinable.(backenddb.NativePointRebaseCombinable); ok && rc.HasRebasablePoints() {
					rebasePlan = rc
					memberHasRebase = true
					words := *(*[2]unsafe.Pointer)(unsafe.Pointer(&rebasePlan))
					for j := 0; j < prePlanCount; j++ {
						if prePlanWords[j] == words {
							hasDupPlan = true
							break
						}
					}
					if hasDupPlan {
						break
					}
					prePlanWords[prePlanCount] = words
					prePlanCount++
				}
			}
			if c.journal == nil && !memberHasRebase {
				continue
			}
			pm := &scratch.preMembers[gi]
			pm.precomputed = false
			pm.journalFailed = false
			pm.inspectOK = false
			pm.allRebasePrimaryNS = true
			pm.incsOverflow = false
			pm.numIncs = 0
			pm.memberHasRebase = memberHasRebase
			pm.deferredRebaseLookup = false
			pm.combinable = combinable
			pm.rebasePlan = rebasePlan
			pm.concRebase = nil
			pm.concRebaseInto = nil
			pm.idxRebase = nil
			if memberHasRebase {
				if cr, ok := rebasePlan.(backenddb.NativeConcurrentPointRebaseCombinable); ok && cr.CanConcurrentRebaseWavePoint() {
					pm.concRebase = cr
					if cri, ok := rebasePlan.(backenddb.NativeConcurrentPointRebaseIntoCombinable); ok {
						pm.concRebaseInto = cri
					}
					if ir, ok := rebasePlan.(backenddb.NativeIndexedPointRebaseCombinable); ok {
						pm.idxRebase = ir
					}
				}
			}
			pm.memberEffectBytes = memberEffectKeyBytes
			pm.keys = pm.keys[:0]
			for sh := 0; sh < cowNativeStepAShards; sh++ {
				pm.depBuckets[sh] = pm.depBuckets[sh][:0]
				pm.effBuckets[sh] = pm.effBuckets[sh][:0]
				pm.keyBuckets[sh] = pm.keyBuckets[sh][:0]
			}
			pm.lookupBuf = pm.lookupBuf[:0]
			preEligible[preCount] = gi
			preCount++
			preWork += len(plan.Dependencies) + len(plan.Effects)
		}
		if !hasDupPlan && preCount >= 2 && preWork >= 64 {
			c.runWave(preCount, preWork, func(slot int) {
				gi := preEligible[slot]
				r := group[gi]
				b := r.b
				plan := b.cowState.native.plan
				pm := &scratch.preMembers[gi]
				pm.precomputed = true
				pm.allRebasePrimaryNS = true
				if c.journal != nil {
					if b.cowState.txn != nil {
						if err := b.cowState.txn.validateCOWJournal(); err != nil {
							pm.journalFailed = true
							return
						}
					}
					var changed bool
					var valErr error
					if plan.StartSequence == curVisibleSeq {
						valErr = c.journal.ValidateCurrentDependencies(plan.StartSequence, plan.Dependencies)
						if valErr == nil {
							valErr = c.journal.ValidateCurrentDependencies(plan.StartSequence, plan.Effects)
						}
					} else if pm.memberHasRebase {
						valErr = c.journal.Check(plan.StartSequence)
						if valErr == nil {
							for i := range plan.Dependencies {
								if pm.rebasePlan.IsRebasableDependency(i) {
									continue
								}
								d := &plan.Dependencies[i]
								if c.journal.PointChangedIn(plan.StartSequence, d.Namespace, d.Key) {
									changed = true
									break
								}
							}
						}
						if valErr == nil && !changed {
							for i := range plan.Effects {
								d := &plan.Effects[i]
								if pm.rebasePlan.IsRebasableEffect(i) {
									if d.Namespace.Kind != txnhistory.CollectionNamespace || d.Namespace.Domain != 1 || d.Namespace.Interpretation != 1 {
										pm.allRebasePrimaryNS = false
									}
									continue
								}
								if c.journal.PointChangedIn(plan.StartSequence, d.Namespace, d.Key) {
									changed = true
									break
								}
							}
						}
					} else {
						// Serial DependenciesChanged per worker slot: never nest c.runWave.
						changed, valErr = c.journal.DependenciesChanged(plan.StartSequence, plan.Dependencies)
						if valErr == nil && !changed {
							changed, valErr = c.journal.DependenciesChanged(plan.StartSequence, plan.Effects)
						}
					}
					if valErr != nil || changed {
						pm.journalFailed = true
						return
					}
				}
				if pm.memberHasRebase {
					inspectJournal := c.journal
					if !pm.allRebasePrimaryNS {
						inspectJournal = nil
					}
					if wantKeys := len(plan.Effects); wantKeys > 0 && cap(pm.keys) < wantKeys && wantKeys <= cowNativeFlatCombinerMaxRetainCap {
						pm.keys = make([]nativeWavePreRebaseKey, 0, wantKeys)
					}
					deferLookup := pm.concRebase != nil
					pm.deferredRebaseLookup = deferLookup
					visitKey := func(incarnation uint64, key, stagedDoc []byte, rebasable bool, entryIdx int32) bool {
						if len(pm.keys) >= cowFlatCombinerMaxGroupEntries {
							return false
						}
						if pm.concRebase != nil {
							foundInc := false
							for j := 0; j < pm.numIncs; j++ {
								if pm.incs[j] == incarnation {
									foundInc = true
									break
								}
							}
							if !foundInc {
								if pm.numIncs < len(pm.incs) {
									pm.incs[pm.numIncs] = incarnation
									pm.numIncs++
								} else {
									pm.incsOverflow = true
								}
							}
						}
						item := nativeWavePreRebaseKey{
							incarnation:    incarnation,
							key:            key,
							stagedDoc:      stagedDoc,
							rebaseEntryIdx: entryIdx,
							rebasable:      rebasable,
						}
						// When pm.concRebase != nil, defer PointChangedIn,
						// LookupPrimaryDoc, and first-member RebaseWavePoint
						// into key-sharded Step A so each hot key touched by
						// N wave members runs PointChangedIn + LookupPrimaryDoc
						// ONCE (on the first member) instead of N times, and
						// members 1..N-1 never throw away a precomputed doc.
						if rebasable && !deferLookup {
							keyUnchanged := curVisibleSeq == plan.StartSequence
							if !keyUnchanged && inspectJournal != nil {
								primaryNS := txnhistory.Namespace{
									Kind:           txnhistory.CollectionNamespace,
									Collection:     incarnation,
									Domain:         1,
									Interpretation: 1,
								}
								keyUnchanged = !inspectJournal.PointChangedIn(plan.StartSequence, primaryNS, key)
							}
							item.keyUnchanged = keyUnchanged
							if !keyUnchanged {
								liveDoc, found, err := pm.rebasePlan.LookupPrimaryDoc(latest, exact, incarnation, key, pm.lookupBuf[:0])
								if err == nil && found {
									if cap(liveDoc) > cap(pm.lookupBuf) && cap(liveDoc) <= 16384 {
										pm.lookupBuf = liveDoc[:0]
									}
									newDoc, changed, rErr := pm.rebasePlan.RebaseWavePoint(incarnation, key, liveDoc)
									if rErr == nil && changed && len(newDoc) > 0 {
										if byteSlicesOverlap(newDoc, liveDoc) || byteSlicesOverlap(newDoc, pm.lookupBuf) {
											newDoc = bytes.Clone(newDoc)
										}
										item.precomputedDoc = newDoc
										item.precomputedOK = true
									}
								}
							}
						}
						pm.keys = append(pm.keys, item)
						return true
					}
					if pm.idxRebase != nil {
						pm.inspectOK = pm.idxRebase.InspectNativePointRebaseIndexed(latest, func(incarnation uint64, key, stagedDoc []byte, entryIdx int32) bool {
							return visitKey(incarnation, key, stagedDoc, entryIdx >= 0, entryIdx)
						})
					} else {
						pm.inspectOK = pm.rebasePlan.InspectNativePointRebase(latest, func(incarnation uint64, key, stagedDoc []byte, rebasable bool) bool {
							return visitKey(incarnation, key, stagedDoc, rebasable, -1)
						})
					}
					if pm.inspectOK && pm.concRebase != nil {
						for i := range plan.Dependencies {
							if pm.rebasePlan.IsRebasableDependency(i) {
								continue
							}
							d := &plan.Dependencies[i]
							h := nativeWaveNSKeyHash(d.Namespace, d.Key)
							sh := int(h & (cowNativeStepAShards - 1))
							pm.depBuckets[sh] = append(pm.depBuckets[sh], nativeWaveBucketItem{idx: int32(i), hash: h})
						}
						for i := range plan.Effects {
							e := &plan.Effects[i]
							h := nativeWaveNSKeyHash(e.Namespace, e.Key)
							sh := int(h & (cowNativeStepAShards - 1))
							pm.effBuckets[sh] = append(pm.effBuckets[sh], nativeWaveBucketItem{idx: int32(i), hash: h})
						}
						for ki := range pm.keys {
							item := &pm.keys[ki]
							h := nativeWaveKeyHash(item.incarnation, item.key)
							sh := int(h & (cowNativeStepAShards - 1))
							pm.keyBuckets[sh] = append(pm.keyBuckets[sh], nativeWaveBucketItem{idx: int32(ki), hash: h})
						}
					}
				}
			})
		}
	}

	shardedStepADone := false
	if len(group) >= 2 && c.waveWorkersAvailable() {
		var (
			shardedMembers  [cowFlatCombinerMaxGroup]int
			shardedSkipped  [cowFlatCombinerMaxGroup]bool
			shardedCount    int
			canRunSharded   = true
			sDeps           int
			sEffects        int
			sEffectKeyBytes uint64
			sMuts           int
			sIncs           [cowNativeFlatCombinerMaxDistinctCollections]uint64
			sNumIncs        int
			shardedWork     int
		)
		for gi := range group {
			pm := &scratch.preMembers[gi]
			if !pm.precomputed || !pm.memberHasRebase || pm.concRebase == nil || pm.incsOverflow {
				canRunSharded = false
				break
			}
			if pm.journalFailed || !pm.inspectOK || len(pm.keys) == 0 {
				shardedSkipped[gi] = true
				continue
			}
			plan := group[gi].b.cowState.native.plan
			if len(plan.Dependencies) > cowNativeFlatCombinerMaxGroupDeps-sDeps ||
				len(plan.Effects) > maxWaveEffects-sEffects ||
				len(pm.keys) > cowFlatCombinerMaxGroupEntries-sMuts {
				shardedSkipped[gi] = true
				continue
			}
			if c.journal != nil {
				if pm.memberEffectBytes > ^uint64(0)-sEffectKeyBytes {
					shardedSkipped[gi] = true
					continue
				}
				nextKeyBytes := sEffectKeyBytes + pm.memberEffectBytes
				nextEffects := sEffects + len(plan.Effects)
				estRecBytes := uint64(nextEffects) * cowNativeFlatCombinerEffectRecBytes
				if nextKeyBytes > journalMaxBytes/2 ||
					estRecBytes > journalMaxBytes ||
					nextKeyBytes > journalMaxBytes-estRecBytes ||
					uint64(256) > journalMaxBytes-estRecBytes-nextKeyBytes {
					shardedSkipped[gi] = true
					continue
				}
			}
			trialIncs := sIncs
			trialNumIncs := sNumIncs
			incOK := true
			for j := 0; j < pm.numIncs; j++ {
				inc := pm.incs[j]
				found := false
				for k := 0; k < trialNumIncs; k++ {
					if trialIncs[k] == inc {
						found = true
						break
					}
				}
				if !found {
					if trialNumIncs >= len(trialIncs) {
						incOK = false
						break
					}
					trialIncs[trialNumIncs] = inc
					trialNumIncs++
				}
			}
			if !incOK {
				shardedSkipped[gi] = true
				continue
			}
			sIncs = trialIncs
			sNumIncs = trialNumIncs
			sDeps += len(plan.Dependencies)
			sEffects += len(plan.Effects)
			sEffectKeyBytes += pm.memberEffectBytes
			sMuts += len(pm.keys)
			shardedMembers[shardedCount] = gi
			shardedCount++
			shardedWork += len(plan.Dependencies) + len(plan.Effects) + len(pm.keys)
		}
		if canRunSharded && shardedCount >= 2 && shardedWork >= 256 {
			var shardFailed [cowNativeStepAShards]bool
			c.runWave(cowNativeStepAShards, shardedWork, func(sh int) {
				tbl := &scratch.shardedTables[sh]
				tbl.initForWave()
				ue := scratch.shardedUniqueEffects[sh][:0]
				rd := scratch.shardedRebasedDocs[sh][:0]
				lookupBuf := scratch.shardedLookupBufs[sh][:0]
				docSlab := scratch.shardedDocSlabs[sh][:0]
				defer func() {
					scratch.shardedUniqueEffects[sh] = ue
					scratch.shardedRebasedDocs[sh] = rd
					scratch.shardedLookupBufs[sh] = lookupBuf[:0]
					scratch.shardedDocSlabs[sh] = docSlab
				}()
				rebaseIntoSlab := func(
					concReb backenddb.NativeConcurrentPointRebaseCombinable,
					concRebInto backenddb.NativeConcurrentPointRebaseIntoCombinable,
					idxReb backenddb.NativeIndexedPointRebaseCombinable,
					entryIdx int32,
					inc uint64, key, workingDoc []byte,
				) ([]byte, bool, error) {
					useIdx := idxReb != nil && entryIdx >= 0
					if !useIdx && concRebInto == nil {
						return concReb.RebaseWavePointConcurrent(inc, key, workingDoc)
					}
					need := len(workingDoc) + 32
					if need <= 4096 {
						if cap(docSlab)-len(docSlab) < need {
							nextCap := cap(docSlab) * 2
							if nextCap < 16384 {
								nextCap = 16384
							}
							if nextCap < need {
								nextCap = need
							}
							docSlab = make([]byte, 0, nextCap)
						}
						off := len(docSlab)
						tail := docSlab[off:cap(docSlab)]
						dst := docSlab[off:off:cap(docSlab)]
						var (
							newDoc  []byte
							changed bool
							rErr    error
						)
						if useIdx {
							newDoc, changed, rErr = idxReb.RebaseWavePointByIndexInto(dst, entryIdx, workingDoc)
						} else {
							newDoc, changed, rErr = concRebInto.RebaseWavePointConcurrentInto(dst, inc, key, workingDoc)
						}
						if rErr == nil && changed && len(newDoc) > 0 && byteSlicesOverlap(newDoc, tail) {
							if len(newDoc) <= len(tail) && &newDoc[0] == &tail[0] {
								docSlab = docSlab[:off+len(newDoc)]
								newDoc = docSlab[off : off+len(newDoc) : off+len(newDoc)]
							} else {
								newDoc = bytes.Clone(newDoc)
							}
						}
						return newDoc, changed, rErr
					}
					if useIdx {
						return idxReb.RebaseWavePointByIndexInto(nil, entryIdx, workingDoc)
					}
					return concRebInto.RebaseWavePointConcurrentInto(nil, inc, key, workingDoc)
				}
				for mi := 0; mi < shardedCount; mi++ {
					gi := shardedMembers[mi]
					pm := &scratch.preMembers[gi]
					plan := group[gi].b.cowState.native.plan
					reb := pm.rebasePlan
					concReb := pm.concRebase
					concRebInto := pm.concRebaseInto
					idxReb := pm.idxRebase
					depIdxs := pm.depBuckets[sh]
					effIdxs := pm.effBuckets[sh]
					keyIdxs := pm.keyBuckets[sh]
					// Phase 1: check ALL deps & effects against earlier members' flags BEFORE marking ANY flags for gi.
					if tbl.count > 0 {
						for _, bi := range depIdxs {
							d := &plan.Dependencies[bi.idx]
							if sl := tbl.find(d.Namespace, nativeWaveBorrowedKey(d.Key), bi.hash); sl != nil && sl.flags&nativeWavePointWrite != 0 {
								shardFailed[sh] = true
								return
							}
						}
						for _, bi := range effIdxs {
							e := &plan.Effects[bi.idx]
							sl := tbl.find(e.Namespace, nativeWaveBorrowedKey(e.Key), bi.hash)
							if sl == nil || sl.flags == 0 {
								continue
							}
							fl := sl.flags
							if fl&nativeWavePointRead != 0 {
								shardFailed[sh] = true
								return
							}
							isReb := reb.IsRebasableEffect(int(bi.idx))
							if fl&nativeWavePointWrite != 0 && (!isReb || fl&nativeWavePointNonRebaseWrite != 0) {
								shardFailed[sh] = true
								return
							}
						}
					}
					// Phase 2: primary state tracking and sequential same-wave concurrent point rebase.
					for _, bi := range keyIdxs {
						item := &pm.keys[bi.idx]
						pns := txnhistory.Namespace{
							Kind:           txnhistory.CollectionNamespace,
							Collection:     item.incarnation,
							Domain:         1,
							Interpretation: 1,
						}
						sl := tbl.upsert(pns, nativeWaveBorrowedKey(item.key), bi.hash)
						exists := sl.hasDoc || sl.nonRebase
						if exists && (!item.rebasable || sl.nonRebase) {
							shardFailed[sh] = true
							return
						}
						if !item.rebasable {
							sl.nonRebase = true
							continue
						}
						if exists && sl.hasDoc {
							newDoc, changed, rErr := rebaseIntoSlab(concReb, concRebInto, idxReb, item.rebaseEntryIdx, item.incarnation, item.key, sl.doc)
							if rErr != nil || !changed || len(newDoc) == 0 {
								shardFailed[sh] = true
								return
							}
							sl.doc = newDoc
							sl.hasDoc = true
							if !bytes.Equal(item.stagedDoc, newDoc) {
								rd = append(rd, nativeWaveShardRebasedDoc{
									memberIdx: int32(mi),
									doc: backenddb.NativeWaveRebasedDoc{
										Incarnation: item.incarnation,
										Key:         item.key,
										Doc:         newDoc,
									},
								})
							}
						} else if pm.deferredRebaseLookup {
							keyUnchanged := curVisibleSeq == plan.StartSequence
							if !keyUnchanged && pm.allRebasePrimaryNS && c.journal != nil {
								keyUnchanged = !c.journal.PointChangedIn(plan.StartSequence, pns, item.key)
							}
							if keyUnchanged {
								sl.doc = item.stagedDoc
								sl.hasDoc = true
							} else {
								liveDoc, found, lErr := reb.LookupPrimaryDoc(latest, exact, item.incarnation, item.key, lookupBuf[:0])
								if lErr != nil || !found {
									shardFailed[sh] = true
									return
								}
								if cap(liveDoc) > cap(lookupBuf) && cap(liveDoc) <= 16384 {
									lookupBuf = liveDoc[:0]
								}
								newDoc, changed, rErr := rebaseIntoSlab(concReb, concRebInto, idxReb, item.rebaseEntryIdx, item.incarnation, item.key, liveDoc)
								if rErr != nil || !changed || len(newDoc) == 0 {
									shardFailed[sh] = true
									return
								}
								if byteSlicesOverlap(newDoc, liveDoc) || byteSlicesOverlap(newDoc, lookupBuf) {
									newDoc = bytes.Clone(newDoc)
								}
								sl.doc = newDoc
								sl.hasDoc = true
								if !bytes.Equal(item.stagedDoc, newDoc) {
									rd = append(rd, nativeWaveShardRebasedDoc{
										memberIdx: int32(mi),
										doc: backenddb.NativeWaveRebasedDoc{
											Incarnation: item.incarnation,
											Key:         item.key,
											Doc:         newDoc,
										},
									})
								}
							}
						} else if item.keyUnchanged {
							sl.doc = item.stagedDoc
							sl.hasDoc = true
						} else if item.precomputedOK {
							sl.doc = item.precomputedDoc
							sl.hasDoc = true
							if !bytes.Equal(item.stagedDoc, item.precomputedDoc) {
								rd = append(rd, nativeWaveShardRebasedDoc{
									memberIdx: int32(mi),
									doc: backenddb.NativeWaveRebasedDoc{
										Incarnation: item.incarnation,
										Key:         item.key,
										Doc:         item.precomputedDoc,
									},
								})
							}
						} else {
							// Exact !inWorking tri-state: !keyUnchanged && !precomputedOK MUST fall back to serial Step A.
							shardFailed[sh] = true
							return
						}
					}
					// Phase 3: mark member's deps & effects into shard table and dedup shardedUniqueEffects.
					for _, bi := range depIdxs {
						d := &plan.Dependencies[bi.idx]
						sl := tbl.upsert(d.Namespace, nativeWaveBorrowedKey(d.Key), bi.hash)
						sl.flags |= nativeWavePointRead
					}
					for _, bi := range effIdxs {
						e := &plan.Effects[bi.idx]
						sl := tbl.upsert(e.Namespace, nativeWaveBorrowedKey(e.Key), bi.hash)
						addFl := nativeWavePointWrite
						if !reb.IsRebasableEffect(int(bi.idx)) {
							addFl |= nativeWavePointNonRebaseWrite
						}
						if sl.flags&nativeWavePointDedupEmitted == 0 {
							ue = append(ue, *e)
							addFl |= nativeWavePointDedupEmitted
						}
						sl.flags |= addFl
					}
				}
				if len(ue) > 1 {
					sortNativeWaveEffects(ue)
				}
			})
			anyFailed := false
			for sh := 0; sh < cowNativeStepAShards; sh++ {
				if shardFailed[sh] {
					anyFailed = true
					break
				}
			}
			if anyFailed {
				for sh := 0; sh < cowNativeStepAShards; sh++ {
					if scratch.shardedTables[sh].count > 0 || len(scratch.shardedTables[sh].usedIdxs) > 0 {
						scratch.shardedTables[sh].resetAfterWave()
					}
					if ue := scratch.shardedUniqueEffects[sh]; len(ue) > 0 {
						clear(ue)
						scratch.shardedUniqueEffects[sh] = ue[:0]
					}
					if rd := scratch.shardedRebasedDocs[sh]; len(rd) > 0 {
						clear(rd)
						scratch.shardedRebasedDocs[sh] = rd[:0]
					}
					if ds := scratch.shardedDocSlabs[sh]; len(ds) > 0 {
						scratch.shardedDocSlabs[sh] = ds[:0]
					}
				}
				scratch.shardedActive = false
			} else {
				shardedStepADone = true
				scratch.shardedActive = true
				scratch.hasRebaseMember = true
				distinctIncs = sIncs
				numIncs = sNumIncs
				scratch.totalMutations = sMuts
				totalDeps = sDeps
				totalEffects = sEffects
				totalEffectKeyBytes = sEffectKeyBytes
				for gi := range group {
					if shardedSkipped[gi] {
						group[gi].fallbackStandalone = true
					}
				}
				for mi := 0; mi < shardedCount; mi++ {
					gi := shardedMembers[mi]
					scratch.accepted[mi] = group[gi]
					scratch.plans = append(scratch.plans, scratch.preMembers[gi].combinable)
				}
				acceptedCount = shardedCount
				// Scatter per-shard rebased docs into member-contiguous pendingReencodeDocs.
				var (
					memCounts  [cowFlatCombinerMaxGroup]int
					memOffsets [cowFlatCombinerMaxGroup]int
					totalReb   int
				)
				for sh := 0; sh < cowNativeStepAShards; sh++ {
					for _, item := range scratch.shardedRebasedDocs[sh] {
						memCounts[item.memberIdx]++
						totalReb++
					}
				}
				if totalReb > 0 {
					if cap(scratch.pendingReencodeDocs) < totalReb {
						allocCap := totalReb
						if allocCap < 4096 {
							allocCap = 4096
						}
						if allocCap > cowNativeFlatCombinerMaxRetainCap && totalReb <= cowNativeFlatCombinerMaxRetainCap {
							allocCap = cowNativeFlatCombinerMaxRetainCap
						}
						scratch.pendingReencodeDocs = make([]backenddb.NativeWaveRebasedDoc, totalReb, allocCap)
					} else {
						scratch.pendingReencodeDocs = scratch.pendingReencodeDocs[:totalReb]
					}
					off := 0
					for mi := 0; mi < shardedCount; mi++ {
						cnt := memCounts[mi]
						if cnt == 0 {
							continue
						}
						memOffsets[mi] = off
						gi := shardedMembers[mi]
						scratch.pendingReencodes = append(scratch.pendingReencodes, nativeWavePendingReencode{
							req:        group[gi],
							rebasePlan: scratch.preMembers[gi].rebasePlan,
							startIdx:   off,
							endIdx:     off + cnt,
						})
						off += cnt
					}
					for sh := 0; sh < cowNativeStepAShards; sh++ {
						for _, item := range scratch.shardedRebasedDocs[sh] {
							pos := memOffsets[item.memberIdx]
							scratch.pendingReencodeDocs[pos] = item.doc
							memOffsets[item.memberIdx] = pos + 1
						}
					}
				}
			}
		}
	}

	if shardedStepADone {
		goto afterStepA
	}

	for gi, r := range group {
		b := r.b
		pm := &scratch.preMembers[gi]
		var (
			plan                 *backenddb.NativePreparedPublication
			combinable           backenddb.NativePrimaryBatchCombinable
			rebasePlan           backenddb.NativePointRebaseCombinable
			memberHasRebase      bool
			memberEffectKeyBytes uint64
			allRebasePrimaryNS   bool
		)
		if pm.precomputed {
			plan = b.cowState.native.plan
			combinable = pm.combinable
			rebasePlan = pm.rebasePlan
			memberHasRebase = pm.memberHasRebase
			memberEffectKeyBytes = pm.memberEffectBytes
			allRebasePrimaryNS = pm.allRebasePrimaryNS
			// Cap cumulative point dependencies and effects strictly within wave
			// and journal limits so combining never bloats scratch or forces a
			// CapacityBarrierEffect collapse in txnhistory.
			if len(plan.Dependencies) > cowNativeFlatCombinerMaxGroupDeps-totalDeps ||
				len(plan.Effects) > maxWaveEffects-totalEffects {
				r.fallbackStandalone = true
				continue
			}
			if c.journal != nil {
				if memberEffectKeyBytes > ^uint64(0)-totalEffectKeyBytes {
					r.fallbackStandalone = true
					continue
				}
				nextKeyBytes := totalEffectKeyBytes + memberEffectKeyBytes
				nextEffects := totalEffects + len(plan.Effects)
				estRecBytes := uint64(nextEffects) * cowNativeFlatCombinerEffectRecBytes
				if nextKeyBytes > journalMaxBytes/2 ||
					estRecBytes > journalMaxBytes ||
					nextKeyBytes > journalMaxBytes-estRecBytes ||
					uint64(256) > journalMaxBytes-estRecBytes-nextKeyBytes {
					r.fallbackStandalone = true
					continue
				}
			}
			if pm.journalFailed {
				r.fallbackStandalone = true
				continue
			}
		} else {
			if b.cowState.err != nil || b.cowState.native == nil || b.cowState.native.plan == nil {
				r.fallbackStandalone = true
				continue
			}
			plan = b.cowState.native.plan
			var ok bool
			combinable, ok = plan.Reprepare.(backenddb.NativePrimaryBatchCombinable)
			if !ok || !combinable.CanCombineNativePrimaryBatch() || plan.ValidateWriteEffects != nil ||
				plan.PrebuiltEffects != nil || len(plan.Projections) != 0 ||
				plan.AdmittedBytes != 0 || plan.CleanupBytes != 0 {
				r.fallbackStandalone = true
				continue
			}
			// Cap cumulative point dependencies and effects strictly within wave
			// and journal limits so combining never bloats scratch or forces a
			// CapacityBarrierEffect collapse in txnhistory.
			if len(plan.Dependencies) > cowNativeFlatCombinerMaxGroupDeps-totalDeps ||
				len(plan.Effects) > maxWaveEffects-totalEffects {
				r.fallbackStandalone = true
				continue
			}
			// Reject any non-point / collection-wide / scan dependency or effect.
			pointOnly := true
			for i := range plan.Dependencies {
				if plan.Dependencies[i].Kind != txnhistory.PointEffect {
					pointOnly = false
					break
				}
			}
			if pointOnly {
				for i := range plan.Effects {
					if plan.Effects[i].Kind != txnhistory.PointEffect {
						pointOnly = false
						break
					}
					kl := uint64(len(plan.Effects[i].Key))
					if kl > ^uint64(0)-memberEffectKeyBytes {
						pointOnly = false
						break
					}
					memberEffectKeyBytes += kl
				}
			}
			if !pointOnly {
				r.fallbackStandalone = true
				continue
			}
			if c.journal != nil {
				if memberEffectKeyBytes > ^uint64(0)-totalEffectKeyBytes {
					r.fallbackStandalone = true
					continue
				}
				nextKeyBytes := totalEffectKeyBytes + memberEffectKeyBytes
				nextEffects := totalEffects + len(plan.Effects)
				estRecBytes := uint64(nextEffects) * cowNativeFlatCombinerEffectRecBytes
				if nextKeyBytes > journalMaxBytes/2 ||
					estRecBytes > journalMaxBytes ||
					nextKeyBytes > journalMaxBytes-estRecBytes ||
					uint64(256) > journalMaxBytes-estRecBytes-nextKeyBytes {
					r.fallbackStandalone = true
					continue
				}
			}
			// Validate member's own txnhistory dependencies & write effects against curVisibleSeq.
			if r.nativeReq != nil && r.nativeReq.intent != nil {
				if rc, ok := combinable.(backenddb.NativePointRebaseCombinable); ok && rc.HasRebasablePoints() {
					rebasePlan = rc
					memberHasRebase = true
				}
			}
			allRebasePrimaryNS = true
			if c.journal != nil {
				if b.cowState.txn != nil {
					if err := b.cowState.txn.validateCOWJournal(); err != nil {
						r.fallbackStandalone = true
						continue
					}
				}
				var changed bool
				var valErr error
				if plan.StartSequence == curVisibleSeq {
					valErr = c.journal.ValidateCurrentDependencies(plan.StartSequence, plan.Dependencies)
					if valErr == nil {
						valErr = c.journal.ValidateCurrentDependencies(plan.StartSequence, plan.Effects)
					}
				} else if memberHasRebase {
					valErr = c.journal.Check(plan.StartSequence)
					if valErr == nil {
						for i := range plan.Dependencies {
							if rebasePlan.IsRebasableDependency(i) {
								continue
							}
							d := &plan.Dependencies[i]
							if c.journal.PointChangedIn(plan.StartSequence, d.Namespace, d.Key) {
								changed = true
								break
							}
						}
					}
					if valErr == nil && !changed {
						for i := range plan.Effects {
							d := &plan.Effects[i]
							if rebasePlan.IsRebasableEffect(i) {
								if d.Namespace.Kind != txnhistory.CollectionNamespace || d.Namespace.Domain != 1 || d.Namespace.Interpretation != 1 {
									allRebasePrimaryNS = false
								}
								continue
							}
							if c.journal.PointChangedIn(plan.StartSequence, d.Namespace, d.Key) {
								changed = true
								break
							}
						}
					}
				} else {
					if len(plan.Dependencies) >= cowNativeWaveDepParallelMinCount && c.waveWorkersAvailable() {
						changed, valErr = c.journal.ValidateDependenciesParallel(plan.StartSequence, plan.Dependencies, scratch.depRunFn)
					} else {
						changed, valErr = c.journal.DependenciesChanged(plan.StartSequence, plan.Dependencies)
					}
					if valErr == nil && !changed {
						if len(plan.Effects) >= cowNativeWaveDepParallelMinCount && c.waveWorkersAvailable() {
							changed, valErr = c.journal.ValidateDependenciesParallel(plan.StartSequence, plan.Effects, scratch.depRunFn)
						} else {
							changed, valErr = c.journal.DependenciesChanged(plan.StartSequence, plan.Effects)
						}
					}
				}
				if valErr != nil || changed {
					r.fallbackStandalone = true
					continue
				}
			}
		}
		// Analyze member effect/dependency namespaces against active disjoint-range
		// trackers before probing scratch.pointFlags. Any ineligible or overlapping
		// namespace materializes fail-closed into scratch.pointFlags immediately.
		var memberNS [cowNativeFlatCombinerMaxDistinctCollections]nativeWaveMemberNSSpan
		numMemberNS := 0
		reservedNewEffSlots := 0
		memberNSOverflow := false
		findOrAddMemberNS := func(ns txnhistory.Namespace) int {
			for j := 0; j < numMemberNS; j++ {
				if memberNS[j].ns == ns {
					return j
				}
			}
			if numMemberNS >= len(memberNS) {
				return -1
			}
			slotIdx := scratch.findEffectRangeNS(ns)
			memberNS[numMemberNS] = nativeWaveMemberNSSpan{
				ns:        ns,
				slotIdx:   slotIdx,
				monotonic: true,
			}
			numMemberNS++
			return numMemberNS - 1
		}
		for i := range plan.Dependencies {
			ns := plan.Dependencies[i].Namespace
			mi := findOrAddMemberNS(ns)
			if mi < 0 {
				if slotIdx := scratch.findEffectRangeNS(ns); slotIdx >= 0 && scratch.effectRanges[slotIdx].active {
					scratch.materializeEffectRangeNS(slotIdx)
				}
				continue
			}
			ms := &memberNS[mi]
			ms.hasDep = true
			if ms.slotIdx >= 0 && scratch.effectRanges[ms.slotIdx].active {
				scratch.materializeEffectRangeNS(ms.slotIdx)
			}
		}
		var prevEffNS txnhistory.Namespace
		prevEffMI := -1
		hasPrevEff := false
		for i := range plan.Effects {
			eff := &plan.Effects[i]
			ns := eff.Namespace
			mi := prevEffMI
			if !hasPrevEff || ns != prevEffNS {
				if hasPrevEff && prevEffMI >= 0 {
					memberNS[prevEffMI].effEnded = true
				}
				mi = findOrAddMemberNS(ns)
				prevEffNS = ns
				prevEffMI = mi
				hasPrevEff = true
			}
			if mi < 0 {
				memberNSOverflow = true
				if slotIdx := scratch.findEffectRangeNS(ns); slotIdx >= 0 && scratch.effectRanges[slotIdx].active {
					scratch.materializeEffectRangeNS(slotIdx)
				}
				continue
			}
			ms := &memberNS[mi]
			if memberHasRebase && rebasePlan.IsRebasableEffect(i) {
				ms.hasRebaseEff = true
				if ms.slotIdx >= 0 && scratch.effectRanges[ms.slotIdx].active {
					scratch.materializeEffectRangeNS(ms.slotIdx)
				}
			}
			k := nativeWaveBorrowedKey(eff.Key)
			if !ms.hasEff {
				ms.hasEff = true
				ms.firstIdx = i
				ms.lastIdx = i + 1
				ms.minKey = k
				ms.maxKey = k
			} else if ms.effEnded {
				ms.monotonic = false
			} else {
				if ms.maxKey >= k {
					ms.monotonic = false
				}
				ms.maxKey = k
				ms.lastIdx = i + 1
			}
		}
		allEffectsDisjoint := len(plan.Effects) > 0 && !memberNSOverflow
		for j := 0; j < numMemberNS; j++ {
			ms := &memberNS[j]
			if !ms.hasEff {
				continue
			}
			eligible := !ms.hasDep && !ms.hasRebaseEff && ms.monotonic
			if ms.slotIdx >= 0 {
				er := &scratch.effectRanges[ms.slotIdx]
				if er.active {
					if !eligible {
						scratch.materializeEffectRangeNS(ms.slotIdx)
						allEffectsDisjoint = false
						continue
					}
					disjoint := true
					for _, sp := range er.spans {
						if !(ms.maxKey < sp.minKey || ms.minKey > sp.maxKey) {
							disjoint = false
							break
						}
					}
					if !disjoint {
						scratch.materializeEffectRangeNS(ms.slotIdx)
						allEffectsDisjoint = false
						continue
					}
					ms.disjoint = true
					continue
				}
				allEffectsDisjoint = false
				continue
			}
			if eligible && scratch.numEffectRanges+reservedNewEffSlots < len(scratch.effectRanges) {
				ms.disjoint = true
				reservedNewEffSlots++
				continue
			}
			allEffectsDisjoint = false
		}
		disjointEndFor := func(effIdx int) (int, bool) {
			for j := 0; j < numMemberNS; j++ {
				ms := &memberNS[j]
				if ms.disjoint && effIdx >= ms.firstIdx && effIdx < ms.lastIdx {
					return ms.lastIdx, true
				}
			}
			return 0, false
		}

		// Check cross-member txnhistory read-vs-write and write-vs-write disjointness
		// (relaxing strictly for effect/dep keys marked rebasable by rebasePlan).
		conflict := false
		if len(scratch.pointFlags) > 0 {
			for i := range plan.Dependencies {
				if memberHasRebase && rebasePlan.IsRebasableDependency(i) {
					continue
				}
				k := nativeWavePointKey{ns: plan.Dependencies[i].Namespace, key: nativeWaveBorrowedKey(plan.Dependencies[i].Key)}
				if scratch.pointFlags[k]&nativeWavePointWrite != 0 {
					conflict = true
					break
				}
			}
			if !conflict && !allEffectsDisjoint {
				for i := 0; i < len(plan.Effects); i++ {
					if end, skip := disjointEndFor(i); skip {
						i = end - 1
						continue
					}
					k := nativeWavePointKey{ns: plan.Effects[i].Namespace, key: nativeWaveBorrowedKey(plan.Effects[i].Key)}
					fl := scratch.pointFlags[k]
					if fl == 0 {
						continue
					}
					if fl&nativeWavePointRead != 0 {
						conflict = true
						break
					}
					isReb := memberHasRebase && rebasePlan.IsRebasableEffect(i)
					if fl&nativeWavePointWrite != 0 {
						if !isReb || fl&nativeWavePointNonRebaseWrite != 0 {
							conflict = true
							break
						}
					}
				}
			}
		}
		if conflict {
			r.fallbackStandalone = true
			continue
		}
		// Inspect collection incarnations & primary keys against latest and earlier accepted members.
		scratch.trialIncs = distinctIncs
		scratch.trialNumIncs = numIncs
		scratch.memberMuts = 0
		scratch.trialPrimary = scratch.trialPrimary[:0]
		scratch.trialPrimaryRebasable = scratch.trialPrimaryRebasable[:0]
		scratch.trialWorkingDocs = scratch.trialWorkingDocs[:0]
		scratch.memberRebasedDocs = scratch.memberRebasedDocs[:0]
		scratch.trialRebaseNeedsReencode = false
		scratch.numTrialPrimaryRanges = 0
		var okInspect bool
		if memberHasRebase && pm.precomputed {
			okInspect = pm.inspectOK
			if okInspect {
				for k := range pm.keys {
					item := &pm.keys[k]
					foundInc := false
					for j := 0; j < scratch.trialNumIncs; j++ {
						if scratch.trialIncs[j] == item.incarnation {
							foundInc = true
							break
						}
					}
					if !foundInc {
						if scratch.trialNumIncs >= cowNativeFlatCombinerMaxDistinctCollections {
							okInspect = false
							break
						}
						scratch.trialIncs[scratch.trialNumIncs] = item.incarnation
						scratch.trialNumIncs++
					}
					scratch.memberMuts++
					if scratch.totalMutations+scratch.memberMuts > cowFlatCombinerMaxGroupEntries {
						okInspect = false
						break
					}
					pk, tracked, prev, exists := scratch.inspectAndTrackPrimaryKey(item.incarnation, item.key, item.rebasable)
					if tracked {
						continue
					}
					if exists && (!item.rebasable || prev.nonRebase) {
						okInspect = false
						break
					}
					if item.rebasable {
						inWorking := exists && prev.hasDoc
						if !inWorking {
							if pm.deferredRebaseLookup {
								keyUnchanged := curVisibleSeq == plan.StartSequence
								if !keyUnchanged && allRebasePrimaryNS && c.journal != nil {
									pns := txnhistory.Namespace{
										Kind:           txnhistory.CollectionNamespace,
										Collection:     item.incarnation,
										Domain:         1,
										Interpretation: 1,
									}
									keyUnchanged = !c.journal.PointChangedIn(plan.StartSequence, pns, item.key)
								}
								if keyUnchanged {
									scratch.trialWorkingDocs = append(scratch.trialWorkingDocs, nativeWaveWorkingDocEntry{key: pk, doc: item.stagedDoc})
								} else {
									liveDoc, found, lErr := rebasePlan.LookupPrimaryDoc(latest, exact, item.incarnation, item.key, scratch.lookupBuf[:0])
									if lErr != nil || !found {
										okInspect = false
										break
									}
									if cap(liveDoc) > cap(scratch.lookupBuf) && cap(liveDoc) <= 16384 {
										scratch.lookupBuf = liveDoc[:0]
									}
									newDoc, changed, rErr := rebasePlan.RebaseWavePoint(item.incarnation, item.key, liveDoc)
									if rErr != nil || !changed || len(newDoc) == 0 {
										okInspect = false
										break
									}
									if byteSlicesOverlap(newDoc, liveDoc) || byteSlicesOverlap(newDoc, scratch.lookupBuf) {
										newDoc = bytes.Clone(newDoc)
									}
									scratch.trialWorkingDocs = append(scratch.trialWorkingDocs, nativeWaveWorkingDocEntry{key: pk, doc: newDoc})
									if !bytes.Equal(item.stagedDoc, newDoc) {
										scratch.trialRebaseNeedsReencode = true
										scratch.memberRebasedDocs = append(scratch.memberRebasedDocs, backenddb.NativeWaveRebasedDoc{
											Incarnation: item.incarnation,
											Key:         item.key,
											Doc:         newDoc,
										})
									}
								}
							} else if item.keyUnchanged {
								scratch.trialWorkingDocs = append(scratch.trialWorkingDocs, nativeWaveWorkingDocEntry{key: pk, doc: item.stagedDoc})
							} else if item.precomputedOK {
								scratch.trialWorkingDocs = append(scratch.trialWorkingDocs, nativeWaveWorkingDocEntry{key: pk, doc: item.precomputedDoc})
								if !bytes.Equal(item.stagedDoc, item.precomputedDoc) {
									scratch.trialRebaseNeedsReencode = true
									scratch.memberRebasedDocs = append(scratch.memberRebasedDocs, backenddb.NativeWaveRebasedDoc{
										Incarnation: item.incarnation,
										Key:         item.key,
										Doc:         item.precomputedDoc,
									})
								}
							} else {
								okInspect = false
								break
							}
						} else {
							newDoc, changed, err := rebasePlan.RebaseWavePoint(item.incarnation, item.key, prev.doc)
							if err != nil || !changed || len(newDoc) == 0 {
								okInspect = false
								break
							}
							scratch.trialWorkingDocs = append(scratch.trialWorkingDocs, nativeWaveWorkingDocEntry{key: pk, doc: newDoc})
							if !bytes.Equal(item.stagedDoc, newDoc) {
								scratch.trialRebaseNeedsReencode = true
								scratch.memberRebasedDocs = append(scratch.memberRebasedDocs, backenddb.NativeWaveRebasedDoc{
									Incarnation: item.incarnation,
									Key:         item.key,
									Doc:         newDoc,
								})
							}
						}
					}
					scratch.trialPrimary = append(scratch.trialPrimary, pk)
					scratch.trialPrimaryRebasable = append(scratch.trialPrimaryRebasable, item.rebasable)
				}
			}
		} else if memberHasRebase {
			inspectJournal := c.journal
			if !allRebasePrimaryNS {
				inspectJournal = nil
			}
			okInspect = rebasePlan.InspectNativePointRebase(latest, func(incarnation uint64, key, stagedDoc []byte, rebasable bool) bool {
				return scratch.inspectRebaseKey(rebasePlan, latest, exact, inspectJournal, curVisibleSeq, plan.StartSequence, incarnation, key, stagedDoc, rebasable)
			})
		} else {
			okInspect = combinable.InspectNativePrimaryBatch(latest, scratch.inspectFn)
		}
		if !okInspect || scratch.memberMuts == 0 {
			scratch.rollbackTrialPrimaryRanges()
			r.fallbackStandalone = true
			continue
		}
		// Defer pre-LSN WAL intent re-encoding until all members are accepted so
		// >=2 rebased members can run StageWaveRebasedIntent in parallel.
		if memberHasRebase && scratch.trialRebaseNeedsReencode {
			startIdx := len(scratch.pendingReencodeDocs)
			scratch.pendingReencodeDocs = append(scratch.pendingReencodeDocs, scratch.memberRebasedDocs...)
			scratch.pendingReencodes = append(scratch.pendingReencodes, nativeWavePendingReencode{
				req:        r,
				rebasePlan: rebasePlan,
				startIdx:   startIdx,
				endIdx:     len(scratch.pendingReencodeDocs),
			})
		}
		// Commit this member into the accepted wave set.
		for i := range plan.Dependencies {
			if memberHasRebase && rebasePlan.IsRebasableDependency(i) {
				continue
			}
			k := nativeWavePointKey{ns: plan.Dependencies[i].Namespace, key: nativeWaveBorrowedKey(plan.Dependencies[i].Key)}
			scratch.pointFlags[k] |= nativeWavePointRead
		}
		if !allEffectsDisjoint {
			for i := 0; i < len(plan.Effects); i++ {
				if end, skip := disjointEndFor(i); skip {
					i = end - 1
					continue
				}
				k := nativeWavePointKey{ns: plan.Effects[i].Namespace, key: nativeWaveBorrowedKey(plan.Effects[i].Key)}
				isReb := memberHasRebase && rebasePlan.IsRebasableEffect(i)
				fl := nativeWavePointWrite
				if !isReb {
					fl |= nativeWavePointNonRebaseWrite
				}
				scratch.pointFlags[k] |= fl
			}
		}
		// Commit reserved active effect-range slots first, then tombstones.
		for j := 0; j < numMemberNS; j++ {
			ms := &memberNS[j]
			if !ms.disjoint {
				continue
			}
			slotIdx := ms.slotIdx
			if slotIdx < 0 {
				slotIdx = scratch.numEffectRanges
				scratch.numEffectRanges++
				er := &scratch.effectRanges[slotIdx]
				er.ns = ms.ns
				er.active = true
				er.used = true
				er.spans = er.spans[:0]
			}
			er := &scratch.effectRanges[slotIdx]
			er.spans = append(er.spans, nativeWaveEffectSpan{
				minKey: ms.minKey,
				maxKey: ms.maxKey,
				effs:   plan.Effects[ms.firstIdx:ms.lastIdx],
			})
		}
		for j := 0; j < numMemberNS; j++ {
			ms := &memberNS[j]
			if !ms.disjoint && ms.slotIdx < 0 && scratch.numEffectRanges < len(scratch.effectRanges) {
				slotIdx := scratch.numEffectRanges
				scratch.numEffectRanges++
				er := &scratch.effectRanges[slotIdx]
				er.ns = ms.ns
				er.active = false
				er.used = true
				er.spans = er.spans[:0]
			}
		}
		for i, pk := range scratch.trialPrimary {
			if scratch.trialPrimaryRebasable[i] {
				continue
			}
			st := scratch.primaryState[pk]
			st.nonRebase = true
			scratch.primaryState[pk] = st
		}
		scratch.commitTrialPrimaryRanges()
		if memberHasRebase {
			scratch.hasRebaseMember = true
			for _, entry := range scratch.trialWorkingDocs {
				st := scratch.primaryState[entry.key]
				st.doc = entry.doc
				st.hasDoc = true
				scratch.primaryState[entry.key] = st
			}
		}
		distinctIncs = scratch.trialIncs
		numIncs = scratch.trialNumIncs
		scratch.totalMutations += scratch.memberMuts
		totalDeps += len(plan.Dependencies)
		totalEffects += len(plan.Effects)
		totalEffectKeyBytes += memberEffectKeyBytes
		scratch.accepted[acceptedCount] = r
		acceptedCount++
		scratch.plans = append(scratch.plans, combinable)
	}

afterStepA:
	if acceptedCount < 2 {
		scratch.restoreRebasedBackups()
		fc.nativeFallbacks.Add(uint64(len(group)))
		for _, r := range group {
			r.fallbackStandalone = true
		}
		waveCompleted = true
		return
	}
	if skipped := len(group) - acceptedCount; skipped > 0 {
		fc.nativeFallbacks.Add(uint64(skipped))
	}

	m := acceptedCount
	failPreLSNFallback := func() {
		// Synchronously cancel any deferred warm root preparations before
		// standalone fallback retries against the live shared generation.
		if pendingState != nil {
			if deferred, ok := pendingState.(backenddb.NativeDeferredRootPublisher); ok {
				deferred.CancelDeferredRoots()
			}
		} else if combinedCut != nil && combinedCut.next != nil && combinedCut.next.semanticRootSet != nil {
			if deferred, ok := combinedCut.next.semanticRootSet.(backenddb.NativeDeferredRootPublisher); ok {
				deferred.CancelDeferredRoots()
			}
		}
		scratch.restoreRebasedBackups()
		fc.nativeFallbacks.Add(uint64(m))
		for i := 0; i < m; i++ {
			scratch.accepted[i].fallbackStandalone = true
		}
		waveCompleted = true
	}

	// Execute deferred pre-LSN StageWaveRebasedIntent re-encodes in parallel when
	// >=2 rebased members are present, using stack-fixed per-task result slots.
	// Always append EVERY reEncoded[i]==true backup BEFORE checking reErrs so
	// restoreRebasedBackups() rolls back all succeeded intents on any failure.
	if nRe := len(scratch.pendingReencodes); nRe > 0 {
		var (
			reBackups [cowFlatCombinerMaxGroup]backenddb.CommandWALPayloadBackup
			reEncoded [cowFlatCombinerMaxGroup]bool
			reErrs    [cowFlatCombinerMaxGroup]error
		)
		type nativePointRebaseIntoCombinable interface {
			StageWaveRebasedIntentInto(intent *backenddb.CommandWALIntent, rebasedDocs []backenddb.NativeWaveRebasedDoc, dst []byte) (backenddb.CommandWALPayloadBackup, bool, []byte, error)
		}
		runOne := func(idx int) {
			pr := scratch.pendingReencodes[idx]
			docs := scratch.pendingReencodeDocs[pr.startIdx:pr.endIdx]
			if into, ok := pr.rebasePlan.(nativePointRebaseIntoCombinable); ok && idx < len(scratch.reencodePayloadBufs) {
				var used []byte
				reBackups[idx], reEncoded[idx], used, reErrs[idx] = into.StageWaveRebasedIntentInto(pr.req.nativeReq.intent, docs, scratch.reencodePayloadBufs[idx])
				if used != nil || reErrs[idx] == nil {
					scratch.reencodePayloadBufs[idx] = used
				}
				return
			}
			reBackups[idx], reEncoded[idx], reErrs[idx] = pr.rebasePlan.StageWaveRebasedIntent(pr.req.nativeReq.intent, docs)
		}
		appendBackups := func() {
			for i := 0; i < nRe; i++ {
				if reEncoded[i] {
					scratch.rebasedBackups = append(scratch.rebasedBackups, nativeWaveIntentBackup{
						req:    scratch.pendingReencodes[i].req,
						backup: reBackups[i],
					})
				}
			}
		}
		func() {
			defer appendBackups()
			if nRe >= 2 && c.waveWorkersAvailable() {
				c.runWave(nRe, nRe*64, runOne)
			} else {
				for i := 0; i < nRe; i++ {
					runOne(i)
				}
			}
		}()
		for i := 0; i < nRe; i++ {
			if reErrs[i] != nil {
				failPreLSNFallback()
				return
			}
		}
	}

	// Step B: ONE combined PrepareCombinedNativePrimaryBatch + combined
	// txnhistory.PrepareEffects + prepareNativeWaveOnlyInto — BEFORE ANY LSN!
	var newlyReservedMask uint64
	if c.prefix != nil {
		for i := 0; i < m; i++ {
			bi := scratch.accepted[i].b
			if !bi.cowState.accepted.Valid() {
				tk, resErr := c.prefix.ReserveAccepted(false)
				if resErr != nil {
					for j := 0; j < i; j++ {
						if newlyReservedMask&(uint64(1)<<uint(j)) != 0 {
							_ = scratch.accepted[j].b.cowState.accepted.CancelAccepted()
							scratch.accepted[j].b.cowState.accepted = rootpublication.AcceptedTicket{}
						}
					}
					failPreLSNFallback()
					return
				}
				bi.cowState.accepted = tk
				newlyReservedMask |= uint64(1) << uint(i)
			}
		}
	}
	cancelNewlyReserved := func() {
		if newlyReservedMask == 0 {
			return
		}
		for i := 0; i < m; i++ {
			if newlyReservedMask&(uint64(1)<<uint(i)) != 0 && scratch.accepted[i].b.cowState.accepted.Valid() && !scratch.accepted[i].b.cowState.receipt.Assigned {
				_ = scratch.accepted[i].b.cowState.accepted.CancelAccepted()
				scratch.accepted[i].b.cowState.accepted = rootpublication.AcceptedTicket{}
			}
		}
		newlyReservedMask = 0
	}

	if c.journal != nil {
		scratch.combinedEffects = scratch.combinedEffects[:0]
		if scratch.shardedActive {
			totalEff := 0
			for sh := 0; sh < cowNativeStepAShards; sh++ {
				totalEff += len(scratch.shardedUniqueEffects[sh])
			}
			if cap(scratch.combinedEffects) < totalEff {
				allocCap := totalEff
				if allocCap < 16384 && totalEff <= cowNativeFlatCombinerMaxRetainCap {
					allocCap = 16384
				}
				if allocCap > cowNativeFlatCombinerMaxRetainCap && totalEff <= cowNativeFlatCombinerMaxRetainCap {
					allocCap = cowNativeFlatCombinerMaxRetainCap
				}
				scratch.combinedEffects = make([]txnhistory.Effect, 0, allocCap)
			}
			for sh := 0; sh < cowNativeStepAShards; sh++ {
				scratch.combinedEffects = append(scratch.combinedEffects, scratch.shardedUniqueEffects[sh]...)
			}
		} else if scratch.hasRebaseMember {
			if totalEffects > 0 && cap(scratch.combinedEffects) < totalEffects && totalEffects <= cowNativeFlatCombinerMaxRetainCap {
				scratch.combinedEffects = make([]txnhistory.Effect, 0, totalEffects)
			}
			var prevNS txnhistory.Namespace
			prevActive := false
			hasPrevNS := false
			for i := 0; i < m; i++ {
				effs := scratch.accepted[i].b.cowState.native.plan.Effects
				for j := range effs {
					ns := effs[j].Namespace
					if !hasPrevNS || ns != prevNS {
						prevNS = ns
						prevActive = scratch.isActiveEffectRangeNS(ns)
						hasPrevNS = true
					}
					if prevActive {
						scratch.combinedEffects = append(scratch.combinedEffects, effs[j])
						continue
					}
					k := nativeWavePointKey{ns: ns, key: nativeWaveBorrowedKey(effs[j].Key)}
					fl := scratch.pointFlags[k]
					if fl&nativeWavePointDedupEmitted != 0 {
						continue
					}
					scratch.pointFlags[k] = fl | nativeWavePointDedupEmitted
					scratch.combinedEffects = append(scratch.combinedEffects, effs[j])
				}
			}
		} else {
			for i := 0; i < m; i++ {
				scratch.combinedEffects = append(scratch.combinedEffects, scratch.accepted[i].b.cowState.native.plan.Effects...)
			}
		}
		// Defense-in-depth: never let a combined wave collapse into a
		// CapacityBarrierEffect in txnhistory; fall back standalone pre-LSN.
		if len(scratch.combinedEffects) > 0 && totalEffectKeyBytes > 0 {
			if txnhistory.PreparationAllocationSizes(journalCap, journalMaxBytes, nil, nil, false, scratch.combinedEffects) == ([5]uint64{}) {
				cancelNewlyReserved()
				failPreLSNFallback()
				return
			}
		}
	}

	var rebaseComb backenddb.NativePointRebaseCombinable
	if scratch.hasRebaseMember {
		for _, p := range scratch.plans {
			if rc, ok := p.(backenddb.NativePointRebaseCombinable); ok {
				rebaseComb = rc
				break
			}
		}
		if rebaseComb == nil {
			cancelNewlyReserved()
			failPreLSNFallback()
			return
		}
	}

	var (
		combinedPub       backenddb.NativeFinalizedPublication
		prepErr           error
		journalErr        error
		usedParallelStepB bool
	)
	if rebaseComb != nil {
		var runPar func(int, int, func(int))
		if scratch.totalMutations >= cowNativeWaveParallelMinMutations && c.waveWorkersAvailable() {
			usedParallelStepB = true
			runPar = scratch.stepBRunFn
			scratch.stepBJournalPending = c.journal != nil
			scratch.stepBJournalDispatched = false
			scratch.stepBInOuter = false
			scratch.stepBMutation = txnMutationOwner{}
			scratch.stepBJournalErr = nil
		}
		combinedPub, prepErr = rebaseComb.PrepareCombinedNativePrimaryRebaseBatch(latest, exact, scratch.plans, scratch.finalDocFn, runPar)
		pendingState = combinedPub.State
		if usedParallelStepB {
			mutation = scratch.stepBMutation
			scratch.stepBMutation = txnMutationOwner{}
			journalErr = scratch.stepBJournalErr
			scratch.stepBJournalErr = nil
			if c.journal != nil && !scratch.stepBJournalDispatched && prepErr == nil && pendingState != nil && len(combinedPub.Projections) == 0 {
				mutation, journalErr = c.journal.PrepareEffects(nil, nil, false, scratch.combinedEffects)
			}
		} else if prepErr == nil && pendingState != nil && len(combinedPub.Projections) == 0 && c.journal != nil {
			mutation, journalErr = c.journal.PrepareEffects(nil, nil, false, scratch.combinedEffects)
		}
	} else if scratch.totalMutations >= cowNativeWaveParallelMinMutations && c.waveWorkersAvailable() {
		usedParallelStepB = true
		if parComb, ok := scratch.plans[0].(backenddb.NativePrimaryBatchParallelCombinable); ok {
			scratch.stepBJournalPending = c.journal != nil
			scratch.stepBJournalDispatched = false
			scratch.stepBInOuter = false
			scratch.stepBMutation = txnMutationOwner{}
			scratch.stepBJournalErr = nil
			combinedPub, prepErr = parComb.PrepareCombinedNativePrimaryBatchParallel(latest, exact, scratch.plans, scratch.stepBRunFn)
			// All dispatched worker tasks have joined before reading results.
			pendingState = combinedPub.State
			mutation = scratch.stepBMutation
			scratch.stepBMutation = txnMutationOwner{}
			journalErr = scratch.stepBJournalErr
			scratch.stepBJournalErr = nil
			if c.journal != nil && !scratch.stepBJournalDispatched && prepErr == nil && pendingState != nil && len(combinedPub.Projections) == 0 {
				mutation, journalErr = c.journal.PrepareEffects(nil, nil, false, scratch.combinedEffects)
			}
		} else if c.journal != nil {
			effects := scratch.combinedEffects
			c.runWave(2, scratch.totalMutations, func(idx int) {
				if idx == 0 {
					scratch.stepBMutation, scratch.stepBJournalErr = c.journal.PrepareEffects(nil, nil, false, effects)
					return
				}
				combinedPub, prepErr = scratch.plans[0].PrepareCombinedNativePrimaryBatch(latest, exact, scratch.plans)
				// Assign pendingState inside task 1 so defer still releases it
				// if task 0 panics after task 1 returned a state (waveWorkers.Run
				// waits for all sibling tasks before re-panicking on the leader).
				pendingState = combinedPub.State
			})
			mutation = scratch.stepBMutation
			scratch.stepBMutation = txnMutationOwner{}
			journalErr = scratch.stepBJournalErr
			scratch.stepBJournalErr = nil
		} else {
			combinedPub, prepErr = scratch.plans[0].PrepareCombinedNativePrimaryBatch(latest, exact, scratch.plans)
			pendingState = combinedPub.State
		}
	} else {
		combinedPub, prepErr = scratch.plans[0].PrepareCombinedNativePrimaryBatch(latest, exact, scratch.plans)
		pendingState = combinedPub.State
		if prepErr == nil && pendingState != nil && len(combinedPub.Projections) == 0 && c.journal != nil {
			mutation, journalErr = c.journal.PrepareEffects(nil, nil, false, scratch.combinedEffects)
		}
	}
	if usedParallelStepB && prepErr == nil && pendingState != nil && len(combinedPub.Projections) == 0 && errors.Is(journalErr, memtable.ErrCOWCapacity) {
		// Keep valid prepared roots and retry only journal admission once
		// after reclaiming idle wave workers.
		c.releaseIdleWaveWorkers()
		if c.journal != nil {
			mutation, journalErr = c.journal.PrepareEffects(nil, nil, false, scratch.combinedEffects)
		} else {
			journalErr = nil
		}
	} else if usedParallelStepB && (prepErr != nil || pendingState == nil || len(combinedPub.Projections) != 0) &&
		(errors.Is(prepErr, memtable.ErrCOWCapacity) || errors.Is(journalErr, memtable.ErrCOWCapacity)) {
		// Unwind partial parallel reservations and reclaim idle workers, then
		// retry the reusable combined plan once serially (roots before journal).
		if mutation.Valid() {
			mutation.Cancel()
			mutation = txnMutationOwner{}
			c.updateTxnStats()
		}
		if pendingState != nil {
			// Hand non-nil failed state to the guarded semanticCleanupLoop (via
			// the function defer) instead of calling Finish() inline under
			// writerMu, skip serial retry while its reservation is awaiting
			// cleanup, and wait for that cleanup record outside writerMu/leader
			// before waking fallback members to retry standalone.
			cancelNewlyReserved()
			failPreLSNFallback()
			return
		}
		c.releaseIdleWaveWorkers()
		if rebaseComb != nil {
			combinedPub, prepErr = rebaseComb.PrepareCombinedNativePrimaryRebaseBatch(latest, exact, scratch.plans, scratch.finalDocFn, nil)
		} else {
			combinedPub, prepErr = scratch.plans[0].PrepareCombinedNativePrimaryBatch(latest, exact, scratch.plans)
		}
		pendingState = combinedPub.State
		journalErr = nil
		if prepErr == nil && pendingState != nil && len(combinedPub.Projections) == 0 && c.journal != nil {
			mutation, journalErr = c.journal.PrepareEffects(nil, nil, false, scratch.combinedEffects)
		}
	}
	if prepErr != nil || pendingState == nil || len(combinedPub.Projections) != 0 || journalErr != nil {
		cancelNewlyReserved()
		failPreLSNFallback()
		return
	}

	var cutErr error
	combinedCut, cutErr = c.prepareNativeWaveOnlyInto(pendingState, &scratch.combinedCutStorage)
	if errors.Is(cutErr, memtable.ErrCOWCapacity) && c.releaseIdleWaveWorkers() {
		combinedCut, cutErr = c.prepareNativeWaveOnlyInto(pendingState, &scratch.combinedCutStorage)
	}
	if cutErr != nil {
		cancelNewlyReserved()
		failPreLSNFallback()
		return
	}
	pendingState = nil // combinedCut.next owns semanticRootSet now

	poisonWave := func(count int, err error) {
		fc.poisoned.Store(true)
		db.markCOWRecoveryRequired()
		if c.prefix != nil {
			c.prefix.PoisonAccepted(err)
		}
		for k := 0; k < count; k++ {
			bk := scratch.accepted[k].b
			if bk.cowState.receipt.Assigned {
				bk.cowState.receipt.Uncertain = true
				bk.cowState.accepted = rootpublication.AcceptedTicket{}
			} else if bk.cowState.accepted.Valid() {
				_ = bk.cowState.accepted.CancelAccepted()
				bk.cowState.accepted = rootpublication.AcceptedTicket{}
			}
			scratch.accepted[k].err = err
			if bk.cowState.guard != nil {
				bk.cowState.guard.Release()
				bk.cowState.guard = nil
			}
			bk.cowState.inPublication = false
		}
		for k := count; k < m; k++ {
			bk := scratch.accepted[k].b
			if bk.cowState.accepted.Valid() && !bk.cowState.receipt.Assigned {
				_ = bk.cowState.accepted.CancelAccepted()
				bk.cowState.accepted = rootpublication.AcceptedTicket{}
			}
			if bk.cowState.guard != nil {
				bk.cowState.guard.Release()
				bk.cowState.guard = nil
			}
			bk.cowState.inPublication = false
			scratch.accepted[k].fallbackStandalone = true
		}
		scratch.restoreRebasedBackups()
		waveCompleted = true
	}

	// Step C: Single-lock wave CommandWAL registration + deduplicated
	// nativeSeqFence + atomic publishAcceptedNativeWave.
	fc.activeGroup = &scratch.activeGroup
	for i := 0; i < m; i++ {
		scratch.accepted[i].b.cowState.inPublication = true
	}

	if scratch.accepted[0].nativeHasBridge {
		waveMembersActive = m
		vectoredWave, hasVectoredWave := scratch.accepted[0].nativeReq.completion.(backenddb.NativeCommandWALVectoredWaveCompletion)
		allowVectored := hasVectoredWave && fc.onNativeWaveMidAppendForTest == nil && m >= 2
		for i := 0; allowVectored && i < m; i++ {
			if scratch.accepted[i].nativeReq.intent == nil {
				allowVectored = false
			}
		}
		var acquireWaveGuard func() (*backenddb.CommandWALStagingGuardV1, error)
		member0SeqAttempted := false
		if allowVectored {
			b0 := scratch.accepted[0].b
			o0 := scratch.accepted[0].nativeReq.owner
			g := &scratch.activeGroup
			acquireWaveGuard = func() (*backenddb.CommandWALStagingGuardV1, error) {
				g.member0Attempted = true
				g.cur = b0
				defer func() { g.cur = nil }()
				if err := b0.AcquireCOWAppendGuard(o0); err != nil {
					return nil, err
				}
				return g.sharedGuard, nil
			}
		}
		for i := 0; i < m; i++ {
			ri := scratch.accepted[i]
			nr := ri.nativeReq
			if ri.b.cowState.native != nil {
				ri.b.cowState.native.barrierSpareSlot = nil
			}
			spare := nr.barrierSpare
			nr.barrierSpare = rootpublication.AcceptedTicket{}
			appendFn := nr.waveAppendFn
			if allowVectored && i == 0 {
				origAppend0 := appendFn
				appendFn = func(syncOrCap bool) (uint64, error) {
					member0SeqAttempted = true
					return origAppend0(syncOrCap)
				}
			}
			member := backenddb.NativeCommandWALWaveMember{
				Completion:  nr.completion,
				AppendFrame: appendFn,
				Spare:       spare,
			}
			if allowVectored {
				member.Intent = nr.intent
				member.SharesGuard = true
				member.RecordAssigned = nr.waveRecordAssignedFn
			}
			scratch.waveMembers[i] = member
		}
		walAppendInFlight = true
		var (
			regAssigned int
			pubUnlock   func()
			regErr      error
		)
		if allowVectored {
			regAssigned, pubUnlock, regErr = vectoredWave.RegisterNativeCommandWALWaveWithGuard(scratch.waveMembers[:m], acquireWaveGuard)
		} else {
			waveComp := scratch.accepted[0].nativeReq.completion.(backenddb.NativeCommandWALWaveCompletion)
			regAssigned, pubUnlock, regErr = waveComp.RegisterNativeCommandWALWave(scratch.waveMembers[:m])
		}
		walAppendInFlight = false
		wavePublicUnlock = pubUnlock
		assignedCount = regAssigned
		if regErr != nil {
			if assignedCount > 0 {
				waveMembersActive = 0
				poisonWave(assignedCount, regErr)
				return
			}
			// assignedCount == 0: restore every unconsumed barrierSpare back
			// onto its owning request so fallback members retain their
			// pre-reserved barrier spare (and any errored member cancels its
			// own spare cleanly in writeNativePublication).
			for i := 0; i < m; i++ {
				ri := scratch.accepted[i]
				nr := ri.nativeReq
				if scratch.waveMembers[i].Spare.Valid() {
					nr.barrierSpare = scratch.waveMembers[i].Spare
					scratch.waveMembers[i].Spare = rootpublication.AcceptedTicket{}
				}
				if ri.b.cowState.native != nil && nr.durable {
					if _, ok := nr.completion.(backenddb.NativeCommandWALSpareCompletion); ok {
						ri.b.cowState.native.barrierSpareSlot = &nr.barrierSpare
					}
				}
				ri.b.cowState.inPublication = false
			}
			waveMembersActive = 0
			cancelNewlyReserved()
			if (allowVectored && !member0SeqAttempted) || (!scratch.activeGroup.member0Attempted && errors.Is(regErr, memtable.ErrCOWCapacity)) {
				failPreLSNFallback()
				return
			}
			scratch.accepted[0].err = regErr
			scratch.restoreRebasedBackups()
			if m > 1 {
				fc.nativeFallbacks.Add(uint64(m - 1))
			}
			for k := 1; k < m; k++ {
				scratch.accepted[k].fallbackStandalone = true
			}
			waveCompleted = true
			return
		}
		waveMembersActive = 0
	} else {
		for i := 0; i < m; i++ {
			walAppendInFlight = true
			lsn, appendErr := scratch.accepted[i].nativeReq.appendWave(false)
			walAppendInFlight = false
			if appendErr != nil || lsn == 0 {
				if appendErr == nil {
					appendErr = backenddb.ErrCommandWALRejected
				}
				if lsn != 0 || scratch.accepted[i].b.cowState.receipt.Assigned {
					assignedCount = i + 1
				}
				if assignedCount > 0 {
					poisonWave(assignedCount, appendErr)
					return
				}
				for k := 0; k < m; k++ {
					scratch.accepted[k].b.cowState.inPublication = false
				}
				cancelNewlyReserved()
				scratch.accepted[0].err = appendErr
				scratch.restoreRebasedBackups()
				if m > 1 {
					fc.nativeFallbacks.Add(uint64(m - 1))
				}
				for k := 1; k < m; k++ {
					scratch.accepted[k].fallbackStandalone = true
				}
				waveCompleted = true
				return
			}
			assignedCount = i + 1
		}
	}

	if hook := fc.onWaveAfterAssignForTest; hook != nil {
		hook(assignedCount)
	}

	// Collect, deduplicate, and sort unique logical-install fences by uintptr
	// address, then acquire each ONCE in deterministic order.
	type nativeFenceEntry struct {
		key     uintptr
		acquire func()
		release func()
	}
	var fences [cowFlatCombinerMaxGroup]nativeFenceEntry
	var bumpSeqFns [cowFlatCombinerMaxGroup]func(bool)
	fenceCount := 0
	for i := 0; i < m; i++ {
		plan := scratch.accepted[i].b.cowState.native.plan
		bumpSeqFns[i] = plan.BumpLogicalInstallSeq
		if plan.LogicalInstallFenceKey == 0 {
			continue
		}
		seen := false
		for j := 0; j < fenceCount; j++ {
			if fences[j].key == plan.LogicalInstallFenceKey {
				seen = true
				break
			}
		}
		if !seen {
			fences[fenceCount] = nativeFenceEntry{
				key:     plan.LogicalInstallFenceKey,
				acquire: plan.AcquireLogicalInstallFence,
				release: plan.ReleaseLogicalInstallFence,
			}
			fenceCount++
		}
	}
	for i := 1; i < fenceCount; i++ {
		cur := fences[i]
		j := i - 1
		for j >= 0 && fences[j].key > cur.key {
			fences[j+1] = fences[j]
			j--
		}
		fences[j+1] = cur
	}
	for i := 0; i < fenceCount; i++ {
		fences[i].acquire()
		scratch.seqFenceUnlocks[seqFenceLockedCount] = fences[i].release
		seqFenceLockedCount++
	}

	nextSeq := curVisibleSeq + uint64(m)
	if deferred, ok := combinedCut.next.semanticRootSet.(backenddb.NativeDeferredRootPublisher); ok {
		deferred.CommitDeferredRoots()
	}
	combinedCut.next.logicalSeq = nextSeq
	if mutation.Valid() {
		c.journal.Install(mutation, nextSeq)
		mutation = txnMutationOwner{}
	}
	combinedCut.next.visibleCommandLSN = scratch.accepted[m-1].b.cowState.receipt.AssignedLSN

	var stackOwners [cowFlatCombinerMaxGroup]*cowNativeOwner
	for i := 0; i < m; i++ {
		bi := scratch.accepted[i].b
		owner := bi.cowState.native
		plan := owner.plan
		plan.BeforeLogicalInstall = nil
		plan.AfterLogicalInstall = nil
		plan.LogicalInstallFenceKey = 0
		plan.AcquireLogicalInstallFence = nil
		plan.BumpLogicalInstallSeq = nil
		plan.ReleaseLogicalInstallFence = nil
		scratch.tickets[i] = bi.cowState.accepted
		stackOwners[i] = owner
		// Primary-only native waves carry zero external projections, seal
		// targets, or finalizer resources: the installed cut's semanticRootSet
		// already owns every mutated collection, so leaving Custody nil lets
		// BeginInstallWave / coalesceCoveredTailLocked collapse all m tickets
		// into 1 accepted-prefix FIFO slot while each owner's sparse custody
		// returns immediately via the semanticMu bridge below.
		scratch.descs[i] = rootpublication.AcceptedDescriptor{
			Sequence:    curVisibleSeq + uint64(i+1),
			RootNeutral: false,
		}
		if owner.opening != nil {
			scratch.detachedOpenings[detachedOpeningCount] = owner.opening
			detachedOpeningCount++
			owner.opening = nil
		}
	}

	var publishErr error
	oldCut, publishErr = combinedCut.publishAcceptedNativeWave(
		scratch.tickets[:m],
		scratch.descs[:m],
		stackOwners[:m],
		nil,
	)
	if publishErr != nil {
		for i := 0; i < m; i++ {
			if bumpSeqFns[i] != nil {
				bumpSeqFns[i](false)
			}
		}
		unlockSeqFences()
		poisonWave(m, publishErr)
		return
	}
	combinedCut = nil

	// Still holding deduplicated cs.nativeSeqFence.Lock(): bump every member's
	// logical transaction sequence atomically BEFORE any BeginTransaction can
	// observe the newly installed cut!
	for i := 0; i < m; i++ {
		if bumpSeqFns[i] != nil {
			bumpSeqFns[i](true)
		}
		bi := scratch.accepted[i].b
		bi.cowState.accepted = rootpublication.AcceptedTicket{}
		bi.cowState.native = nil // returned immediately via semanticMu bridge below
		bi.cowState.receipt.LogicalInstalled = true
		bi.cowState.receipt.LogicalSeq = nextSeq
		bi.cowState.inPublication = false
	}

	fc.nativeGroups.Add(1)
	fc.nativeCoalescedCommits.Add(uint64(m))
	waveCompleted = true

	// Strictly LIFO release BEFORE waking followers, bridging writerMu ->
	// c.semanticMu (matching cowNativeOwner.returnAcceptedAfterUnlock) so
	// Close cannot pass its writer fence before every returned sparse custody
	// record has reached the semantic cleanup worker FIFO.
	unlockSeqFences()
	fc.activeGroup = nil
	releaseWaveGates()

	var waveCompletions [cowFlatCombinerMaxGroup]rootpublication.AcceptedCleanupCompletion
	enqueuedCleanup := false
	func() {
		c.semanticMu.Lock()
		defer c.semanticMu.Unlock()
		unlockWriter()
		for i := 0; i < m; i++ {
			owner := stackOwners[i]
			if owner == nil {
				continue
			}
			_, record, comp, detachErr := owner.detachAcceptedCleanup()
			if detachErr != nil {
				panic(detachErr)
			}
			waveCompletions[i] = comp
			if record != nil {
				c.enqueueSemanticLocked(record)
				enqueuedCleanup = true
			}
		}
	}()
	if enqueuedCleanup {
		c.wakeSemanticCleanup()
	}
	releaseLeader()

	// Complete quota accounting and reset caller batches strictly before
	// waking followers (followers own bi and may retry immediately on wake).
	for i := 0; i < m; i++ {
		waveCompletions[i].Complete()
		if owner := stackOwners[i]; owner != nil {
			stackOwners[i] = nil
			owner.releaseAfterComplete()
		}
	}
	for i := 0; i < m; i++ {
		bi := scratch.accepted[i].b
		bi.db.noteWrite()
		bi.cowResetAfterWrite()
	}
	// Wake followers before off-gate cut/slab teardown so followers start
	// Step D (BeforeDurableWait + CompleteNativeCommandWAL fdatasync) in
	// parallel with releaseCut, oldCut.drain(), and scratch cleanup.
	// oldCut, scratch.detachedOpenings, and scratch are strictly leader-local
	// here; the leader still holds db.writeMu (shared) until it returns, so
	// exclusive Close() cannot proceed until teardown finishes.
	wakeFollowers()
	if fn := fc.onNativeWaveBeforeTeardownForTest; fn != nil {
		fn()
	}
	for i := 0; i < detachedOpeningCount; i++ {
		if opening := scratch.detachedOpenings[i]; opening != nil {
			scratch.detachedOpenings[i] = nil
			if cleanupErr := c.releaseCut(opening); cleanupErr != nil {
				db.reportError(cleanupErr)
			}
		}
	}
	detachedOpeningCount = 0
	if oldCut != nil {
		if cleanupErr := oldCut.drain(); cleanupErr != nil {
			db.reportError(cleanupErr)
		}
		oldCut = nil
	}
	releaseNativeWaveScratchForCache(c, scratch)
	scratch = nil
}
