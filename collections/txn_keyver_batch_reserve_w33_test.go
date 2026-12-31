package collections

import (
	"fmt"
	"math"
	"math/bits"
	"sync"
	"sync/atomic"
	"testing"
)

func findKeysInShardW33(colName string, targetShard, count int) []string {
	keys := make([]string, 0, count)
	for i := 0; len(keys) < count; i++ {
		cand := fmt.Sprintf("w33-%s-%d", colName, i)
		if txnKeyShardIndex(colName, cand) == targetShard {
			keys = append(keys, cand)
		}
	}
	return keys
}

func sumShardKeyVerEntriesW33(cs *txnCommitShardTable) int64 {
	var sum int64
	for i := range cs.shards {
		s := &cs.shards[i]
		s.mu.Lock()
		sum += int64(s.entryCount)
		s.mu.Unlock()
	}
	return sum
}

func buildShardPrepW33(mgr *CollectionManager, cs *txnCommitShardTable, tx *Transaction, rawOps []txnShardKeyOp) *txnNativeCommitPrep {
	p := &txnNativeCommitPrep{
		hookTx:             tx,
		hookManager:        mgr,
		hookCS:             cs,
		hookInFlightActive: true,
	}
	var (
		shardMask   uint64
		shardCounts [txnKeyVerShards]int
	)
	for i := range rawOps {
		idx := txnKeyShardIndex(rawOps[i].colName, rawOps[i].docKey)
		rawOps[i].shardIdx = uint8(idx)
		shardCounts[idx]++
		shardMask |= uint64(1) << uint(idx)
		if rawOps[i].isWrite {
			p.hookWriteShardMask |= uint64(1) << uint(idx)
		}
	}
	p.hookShardOps = make([]txnShardKeyOp, len(rawOps))
	var cursors [txnKeyVerShards]int
	off := 0
	for mask := shardMask; mask != 0; mask &= mask - 1 {
		idx := bits.TrailingZeros64(mask)
		p.hookShardStart[idx] = off
		cursors[idx] = off
		off += shardCounts[idx]
		p.hookShardEnd[idx] = off
	}
	for i := range rawOps {
		idx := int(rawOps[i].shardIdx)
		pos := cursors[idx]
		p.hookShardOps[pos] = rawOps[i]
		cursors[idx] = pos + 1
	}
	return p
}

func TestTxnKeyVerBatchReserveAccountingExactW33(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(1)
	defer mgr.resetTxnVersionTrackingLocked()

	cs := getTxnCommitState(mgr)

	// Keep an older snapshot active so recorded keys are retained.
	oldTx := &Transaction{
		manager:     mgr,
		startSeq:    1,
		collections: map[string]*txnCollectionState{},
	}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(oldTx, oldTx.startSeq)
	defer func() {
		mgr.unregisterActiveTxn(oldTx)
		mgr.activeTxnCount.Add(-1)
	}()

	// Pre-populate existing keys across multiple collections and shards,
	// including the empty collection name edge case.
	seedCols := []string{"accounts", "transfers", ""}
	existing := make([]txnKeyID, 0, 128)
	for _, col := range seedCols {
		for i := 0; i < 32; i++ {
			docID := fmt.Sprintf("existing-%s-%d", col, i)
			idx := txnKeyShardIndex(col, docID)
			s := &cs.shards[idx]
			s.mu.Lock()
			s.setKeyVerLocked(txnKeyID{collection: col, docID: docID}, 2)
			cs.markShardDirty(idx)
			s.mu.Unlock()
			cs.totalKeyVer.Add(1)
			existing = append(existing, txnKeyID{collection: col, docID: docID})
		}
	}
	mgr.txnSeq.Store(2)

	// Commit a single mixed batch with existing-key updates, brand-new inserts,
	// and read-only ops so pre-reserved slots are partially consumed and refunded.
	ops := make([]txnShardKeyOp, 0, len(existing)+192)
	for _, k := range existing {
		ops = append(ops, txnShardKeyOp{colName: k.collection, docKey: k.docID, isWrite: true})
	}
	newKeys := make([]txnKeyID, 0, 128)
	for _, col := range []string{"accounts", "transfers", "audit"} {
		count := 48
		if col == "audit" {
			count = 32
		}
		for i := 0; i < count; i++ {
			docID := fmt.Sprintf("new-%s-%d", col, i)
			ops = append(ops, txnShardKeyOp{colName: col, docKey: docID, isWrite: true})
			newKeys = append(newKeys, txnKeyID{collection: col, docID: docID})
		}
	}
	for i := 0; i < 64; i++ {
		ops = append(ops, txnShardKeyOp{colName: "reads", docKey: fmt.Sprintf("ro-%d", i), isWrite: false})
	}

	tx1 := &Transaction{manager: mgr, startSeq: 2, collections: map[string]*txnCollectionState{}}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(tx1, tx1.startSeq)
	seq3 := mgr.txnSeq.Add(1)
	cs.inFlightCount.Add(1)
	prep1 := buildShardPrepW33(mgr, cs, tx1, ops)
	prep1.finishInFlight(true, seq3)
	mgr.unregisterActiveTxn(tx1)
	mgr.activeTxnCount.Add(-1)

	wantEntries := int64(len(existing) + len(newKeys))
	if gotSum := sumShardKeyVerEntriesW33(cs); gotSum != wantEntries {
		t.Fatalf("sum(shard.entryCount) = %d, want %d", gotSum, wantEntries)
	}
	if gotTotal := cs.totalKeyVer.Load(); gotTotal != wantEntries {
		t.Fatalf("cs.totalKeyVer = %d, want exact %d (leaked/over-refunded reservation)", gotTotal, wantEntries)
	}

	for _, k := range append(existing, newKeys...) {
		idx := txnKeyShardIndex(k.collection, k.docID)
		s := &cs.shards[idx]
		s.mu.Lock()
		ver, ok := s.getKeyVerLocked(k)
		s.mu.Unlock()
		if !ok || ver != seq3 {
			t.Fatalf("key (%q, %q) = (%d, %v), want (%d, true)", k.collection, k.docID, ver, ok, seq3)
		}
	}
	for i := 0; i < 64; i++ {
		k := txnKeyID{collection: "reads", docID: fmt.Sprintf("ro-%d", i)}
		idx := txnKeyShardIndex(k.collection, k.docID)
		s := &cs.shards[idx]
		s.mu.Lock()
		_, ok := s.getKeyVerLocked(k)
		s.mu.Unlock()
		if ok {
			t.Fatalf("read-only op %v unexpectedly recorded in keyVer", k)
		}
	}

	// Concurrent finishInFlight batches mixing updates and inserts across overlapping shards.
	const workers = 16
	const opsPerWorker = 40
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		w := w
		go func() {
			defer wg.Done()
			wOps := make([]txnShardKeyOp, 0, opsPerWorker+16)
			// Shared updated keys across workers.
			for i := 0; i < 16; i++ {
				wOps = append(wOps, txnShardKeyOp{
					colName: "accounts",
					docKey:  fmt.Sprintf("existing-accounts-%d", i),
					isWrite: true,
				})
			}
			// Unique newly inserted keys per worker.
			for i := 0; i < opsPerWorker; i++ {
				col := "transfers"
				if i%2 == 0 {
					col = "accounts"
				}
				wOps = append(wOps, txnShardKeyOp{
					colName: col,
					docKey:  fmt.Sprintf("conc-w%d-k%d", w, i),
					isWrite: true,
				})
			}
			wTx := &Transaction{manager: mgr, startSeq: 2, collections: map[string]*txnCollectionState{}}
			mgr.activeTxnCount.Add(1)
			mgr.registerActiveTxn(wTx, wTx.startSeq)
			seq := mgr.txnSeq.Add(1)
			cs.inFlightCount.Add(1)
			p := buildShardPrepW33(mgr, cs, wTx, wOps)
			p.finishInFlight(true, seq)
			mgr.unregisterActiveTxn(wTx)
			mgr.activeTxnCount.Add(-1)
		}()
	}
	wg.Wait()

	wantFinal := wantEntries + workers*opsPerWorker
	gotSum := sumShardKeyVerEntriesW33(cs)
	gotTotal := cs.totalKeyVer.Load()
	if gotSum != wantFinal || gotTotal != wantFinal {
		t.Fatalf("after concurrent batches: sum=%d totalKeyVer=%d, want %d", gotSum, gotTotal, wantFinal)
	}
}

func TestTxnKeyVerBatchReserveHardCapHeadroomW33(t *testing.T) {
	const batchCap = int64(txnKeyVerHardMaxEntries - txnKeyVerHardMaxEntries/8)

	t.Run("BoundaryValues", func(t *testing.T) {
		var cs txnCommitShardTable
		if got := cs.tryReserveKeyVerSlots(0); got != 0 {
			t.Fatalf("tryReserveKeyVerSlots(0) = %d, want 0", got)
		}
		if got := cs.tryReserveKeyVerSlots(-1); got != 0 {
			t.Fatalf("tryReserveKeyVerSlots(-1) = %d, want 0", got)
		}
		if got := cs.tryReserveKeyVerSlots(math.MinInt); got != 0 {
			t.Fatalf("tryReserveKeyVerSlots(MinInt) = %d, want 0", got)
		}

		if got := cs.tryReserveKeyVerSlots(math.MaxInt); int64(got) != batchCap {
			t.Fatalf("tryReserveKeyVerSlots(MaxInt) from 0 = %d, want %d", got, batchCap)
		}
		if got := cs.totalKeyVer.Load(); got != batchCap {
			t.Fatalf("totalKeyVer = %d, want %d", got, batchCap)
		}
		if got := cs.tryReserveKeyVerSlots(1); got != 0 {
			t.Fatalf("tryReserveKeyVerSlots(1) at batchCap = %d, want 0", got)
		}

		cs.totalKeyVer.Store(batchCap + 1)
		if got := cs.tryReserveKeyVerSlots(10); got != 0 {
			t.Fatalf("tryReserveKeyVerSlots(10) above batchCap = %d, want 0", got)
		}
		cs.totalKeyVer.Store(txnKeyVerHardMaxEntries)
		if got := cs.tryReserveKeyVerSlots(10); got != 0 {
			t.Fatalf("tryReserveKeyVerSlots(10) at hard cap = %d, want 0", got)
		}

		cs.totalKeyVer.Store(batchCap - 1)
		if got := cs.tryReserveKeyVerSlots(10); got != 1 {
			t.Fatalf("tryReserveKeyVerSlots(10) at batchCap-1 = %d, want 1", got)
		}
		if got := cs.totalKeyVer.Load(); got != batchCap {
			t.Fatalf("totalKeyVer after partial reserve = %d, want %d", got, batchCap)
		}
	})

	t.Run("UpdateExistingAtHardCapDoesNotEvict", func(t *testing.T) {
		mgr := &CollectionManager{}
		mgr.txnSeq.Store(1)
		defer mgr.resetTxnVersionTrackingLocked()

		oldTx := &Transaction{manager: mgr, startSeq: 1, collections: map[string]*txnCollectionState{}}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(oldTx, oldTx.startSeq)
		defer func() {
			mgr.unregisterActiveTxn(oldTx)
			mgr.activeTxnCount.Add(-1)
		}()

		targetShard := 7
		keys := findKeysInShardW33("cap", targetShard, 2)
		cs := getTxnCommitState(mgr)
		s := &cs.shards[targetShard]
		s.mu.Lock()
		s.setKeyVerLocked(txnKeyID{collection: "cap", docID: keys[0]}, 2)
		s.setKeyVerLocked(txnKeyID{collection: "cap", docID: keys[1]}, 2)
		s.pruneAt = 2
		cs.markShardDirty(targetShard)
		s.mu.Unlock()
		cs.totalKeyVer.Store(txnKeyVerHardMaxEntries)
		mgr.txnSeq.Store(2)

		updater := &Transaction{manager: mgr, startSeq: 2, collections: map[string]*txnCollectionState{}}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(updater, updater.startSeq)
		seq3 := mgr.txnSeq.Add(1)
		cs.inFlightCount.Add(1)
		prep := buildShardPrepW33(mgr, cs, updater, []txnShardKeyOp{
			{colName: "cap", docKey: keys[0], isWrite: true},
		})
		prep.finishInFlight(true, seq3)
		mgr.unregisterActiveTxn(updater)
		mgr.activeTxnCount.Add(-1)

		s.mu.Lock()
		v0, ok0 := s.getKeyVerLocked(txnKeyID{collection: "cap", docID: keys[0]})
		v1, ok1 := s.getKeyVerLocked(txnKeyID{collection: "cap", docID: keys[1]})
		evicted := s.evictedSeq
		s.mu.Unlock()
		if !ok0 || v0 != seq3 {
			t.Fatalf("updated key = (%d, %v), want (%d, true)", v0, ok0, seq3)
		}
		if !ok1 || v1 != 2 {
			t.Fatalf("sibling key evicted: (%d, %v)", v1, ok1)
		}
		if evicted != 0 || cs.evictedSeqMax.Load() != 0 {
			t.Fatalf("spurious eviction on existing-key update: shard=%d global=%d", evicted, cs.evictedSeqMax.Load())
		}
		if got := cs.totalKeyVer.Load(); got != txnKeyVerHardMaxEntries {
			t.Fatalf("totalKeyVer = %d, want %d", got, txnKeyVerHardMaxEntries)
		}
	})

	t.Run("ConcurrentHardCapStress", func(t *testing.T) {
		mgr := &CollectionManager{}
		mgr.txnSeq.Store(1)
		defer mgr.resetTxnVersionTrackingLocked()

		oldTx := &Transaction{manager: mgr, startSeq: 1, collections: map[string]*txnCollectionState{}}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(oldTx, oldTx.startSeq)
		defer func() {
			mgr.unregisterActiveTxn(oldTx)
			mgr.activeTxnCount.Add(-1)
		}()

		cs := getTxnCommitState(mgr)
		// Baseline offset represents live entries in other shards so concurrent
		// batches straddle batchCap and exercise both batch reserve and fallback.
		const baseline = batchCap - 32
		cs.totalKeyVer.Store(baseline)

		const workers = 16
		const keysPerWorker = 24
		var (
			wg       sync.WaitGroup
			exceeded atomic.Bool
		)
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			w := w
			go func() {
				defer wg.Done()
				ops := make([]txnShardKeyOp, 0, keysPerWorker)
				for i := 0; i < keysPerWorker; i++ {
					ops = append(ops, txnShardKeyOp{
						colName: "stress",
						docKey:  fmt.Sprintf("w%d-k%d", w, i),
						isWrite: true,
					})
				}
				wTx := &Transaction{manager: mgr, startSeq: 1, collections: map[string]*txnCollectionState{}}
				mgr.activeTxnCount.Add(1)
				mgr.registerActiveTxn(wTx, wTx.startSeq)
				seq := mgr.txnSeq.Add(1)
				cs.inFlightCount.Add(1)
				p := buildShardPrepW33(mgr, cs, wTx, ops)
				p.finishInFlight(true, seq)
				mgr.unregisterActiveTxn(wTx)
				mgr.activeTxnCount.Add(-1)
				if cs.totalKeyVer.Load() > txnKeyVerHardMaxEntries {
					exceeded.Store(true)
				}
			}()
		}
		wg.Wait()

		if exceeded.Load() {
			t.Fatalf("totalKeyVer exceeded txnKeyVerHardMaxEntries during concurrent stress")
		}
		gotSum := sumShardKeyVerEntriesW33(cs)
		gotTotal := cs.totalKeyVer.Load()
		if gotTotal != baseline+gotSum {
			t.Fatalf("accounting mismatch: totalKeyVer=%d, want baseline(%d)+sum(%d)=%d", gotTotal, baseline, gotSum, baseline+gotSum)
		}
		if gotTotal > txnKeyVerHardMaxEntries {
			t.Fatalf("totalKeyVer=%d exceeded hard max %d", gotTotal, txnKeyVerHardMaxEntries)
		}
	})
}

func TestTxnKeyVerBatchReservePruneEvictInvalidatesCacheW33(t *testing.T) {
	t.Run("PruneAtThresholdWithCache", func(t *testing.T) {
		mgr := &CollectionManager{}
		mgr.txnSeq.Store(2)
		defer mgr.resetTxnVersionTrackingLocked()

		// minSeq == 2 so existing ver=2 entries are stale and pruned.
		oldTx := &Transaction{manager: mgr, startSeq: 2, collections: map[string]*txnCollectionState{}}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(oldTx, oldTx.startSeq)
		defer func() {
			mgr.unregisterActiveTxn(oldTx)
			mgr.activeTxnCount.Add(-1)
		}()

		const targetShard = 3
		keys := findKeysInShardW33("prune", targetShard, 4)
		cs := getTxnCommitState(mgr)
		s := &cs.shards[targetShard]
		s.mu.Lock()
		s.setKeyVerLocked(txnKeyID{collection: "prune", docID: keys[0]}, 2)
		s.setKeyVerLocked(txnKeyID{collection: "prune", docID: keys[1]}, 2)
		s.pruneAt = 2
		cs.markShardDirty(targetShard)
		s.mu.Unlock()
		cs.totalKeyVer.Store(2)

		tx := &Transaction{manager: mgr, startSeq: 2, collections: map[string]*txnCollectionState{}}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(tx, tx.startSeq)
		seq3 := mgr.txnSeq.Add(1)
		cs.inFlightCount.Add(1)
		// keys[0] warms cachedCol/cachedMap; keys[2] triggers pruneStaleShardLocked
		// which empties and deletes the old map; keys[3] verifies the refreshed map.
		prep := buildShardPrepW33(mgr, cs, tx, []txnShardKeyOp{
			{colName: "prune", docKey: keys[0], isWrite: true},
			{colName: "prune", docKey: keys[2], isWrite: true},
			{colName: "prune", docKey: keys[3], isWrite: true},
		})
		prep.finishInFlight(true, seq3)
		mgr.unregisterActiveTxn(tx)
		mgr.activeTxnCount.Add(-1)

		s.mu.Lock()
		v0, ok0 := s.getKeyVerLocked(txnKeyID{collection: "prune", docID: keys[0]})
		_, ok1 := s.getKeyVerLocked(txnKeyID{collection: "prune", docID: keys[1]})
		v2, ok2 := s.getKeyVerLocked(txnKeyID{collection: "prune", docID: keys[2]})
		v3, ok3 := s.getKeyVerLocked(txnKeyID{collection: "prune", docID: keys[3]})
		conflict2 := tx.checkKeyVersionConflictShardLocked(s, "prune", keys[2], 2)
		conflict3 := tx.checkKeyVersionConflictShardLocked(s, "prune", keys[3], 2)
		s.mu.Unlock()
		if !ok0 || v0 != seq3 {
			t.Fatalf("updated key[0] = (%d, %v), want (%d, true)", v0, ok0, seq3)
		}
		if ok1 {
			t.Fatalf("stale key[1] was not pruned")
		}
		if !ok2 || v2 != seq3 || !conflict2 {
			t.Fatalf("post-prune key[2] = (%d, %v, conflict=%v), want (%d, true, true)", v2, ok2, conflict2, seq3)
		}
		if !ok3 || v3 != seq3 || !conflict3 {
			t.Fatalf("post-prune key[3] = (%d, %v, conflict=%v), want (%d, true, true)", v3, ok3, conflict3, seq3)
		}
		if gotSum, gotTotal := sumShardKeyVerEntriesW33(cs), cs.totalKeyVer.Load(); gotSum != gotTotal || gotSum != 3 {
			t.Fatalf("accounting mismatch after prune: sum=%d total=%d, want 3", gotSum, gotTotal)
		}
	})

	t.Run("PruneDeletesCollectionMapWithCache", func(t *testing.T) {
		mgr := &CollectionManager{}
		mgr.txnSeq.Store(2)
		defer mgr.resetTxnVersionTrackingLocked()

		oldTx := &Transaction{manager: mgr, startSeq: 2, collections: map[string]*txnCollectionState{}}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(oldTx, oldTx.startSeq)
		defer func() {
			mgr.unregisterActiveTxn(oldTx)
			mgr.activeTxnCount.Add(-1)
		}()

		const targetShard = 4
		keys := findKeysInShardW33("prunedel", targetShard, 3)
		cs := getTxnCommitState(mgr)
		s := &cs.shards[targetShard]
		s.mu.Lock()
		s.setKeyVerLocked(txnKeyID{collection: "prunedel", docID: keys[0]}, 2)
		s.setKeyVerLocked(txnKeyID{collection: "prunedel", docID: keys[1]}, 2)
		s.pruneAt = 2
		cs.markShardDirty(targetShard)
		oldMap := s.keyVerMapLocked("prunedel")
		s.mu.Unlock()
		cs.totalKeyVer.Store(3) // 2 live entries + 1 pre-reserved slot

		tx := &Transaction{manager: mgr, startSeq: 2, collections: map[string]*txnCollectionState{}}
		seq3 := mgr.txnSeq.Add(1)
		minSeq := uint64(2)
		var crossScanned uint64
		cachedCol := "prunedel"
		cachedMap := oldMap
		preReserved := 1
		s.mu.Lock()
		tx.recordCommittedKeyInLockedShardFast(cs, s, targetShard, uint64(1)<<uint(targetShard), "prunedel", keys[2], seq3, &minSeq, &crossScanned, &cachedCol, &cachedMap, &preReserved)
		v2, ok2 := s.getKeyVerLocked(txnKeyID{collection: "prunedel", docID: keys[2]})
		conflict2 := tx.checkKeyVersionConflictShardLocked(s, "prunedel", keys[2], 2)
		_, leakedIntoOldMap := oldMap[keys[2]]
		liveMap := s.keyVerMapLocked("prunedel")
		s.mu.Unlock()
		if leakedIntoOldMap {
			t.Fatalf("post-prune key[2] was written into detached pre-prune map")
		}
		if liveMap == nil || cachedCol != "prunedel" || len(cachedMap) != len(liveMap) {
			t.Fatalf("cache was not refreshed to live post-prune map: cachedCol=%q cachedLen=%d liveNil=%v", cachedCol, len(cachedMap), liveMap == nil)
		}
		if !ok2 || v2 != seq3 || !conflict2 {
			t.Fatalf("post-prune key[2] = (%d, %v, conflict=%v), want (%d, true, true)", v2, ok2, conflict2, seq3)
		}
		if preReserved != 0 {
			t.Fatalf("preReserved = %d, want 0", preReserved)
		}
		if gotSum, gotTotal := sumShardKeyVerEntriesW33(cs), cs.totalKeyVer.Load(); gotSum != gotTotal || gotSum != 1 {
			t.Fatalf("accounting mismatch after full-map prune: sum=%d total=%d, want 1", gotSum, gotTotal)
		}
	})

	t.Run("PruneOnFallbackWithNilCache", func(t *testing.T) {
		mgr := &CollectionManager{}
		mgr.txnSeq.Store(2)
		defer mgr.resetTxnVersionTrackingLocked()

		oldTx := &Transaction{manager: mgr, startSeq: 2, collections: map[string]*txnCollectionState{}}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(oldTx, oldTx.startSeq)
		defer func() {
			mgr.unregisterActiveTxn(oldTx)
			mgr.activeTxnCount.Add(-1)
		}()

		const targetShard = 5
		keys := findKeysInShardW33("prunefall", targetShard, 3)
		cs := getTxnCommitState(mgr)
		s := &cs.shards[targetShard]
		s.mu.Lock()
		s.setKeyVerLocked(txnKeyID{collection: "prunefall", docID: keys[0]}, 2)
		s.setKeyVerLocked(txnKeyID{collection: "prunefall", docID: keys[1]}, 2)
		s.pruneAt = 100
		cs.markShardDirty(targetShard)
		s.mu.Unlock()
		cs.totalKeyVer.Store(txnKeyVerHardMaxEntries)

		tx := &Transaction{manager: mgr, startSeq: 2, collections: map[string]*txnCollectionState{}}
		seq3 := mgr.txnSeq.Add(1)
		minSeq := uint64(2)
		var crossScanned uint64
		s.mu.Lock()
		// Wrapper delegates with cachedCol=nil, cachedMap=nil, preReserved=nil.
		tx.recordCommittedKeyInLockedShard(cs, s, targetShard, uint64(1)<<uint(targetShard), "prunefall", keys[2], seq3, &minSeq, &crossScanned)
		v2, ok2 := s.getKeyVerLocked(txnKeyID{collection: "prunefall", docID: keys[2]})
		conflict2 := tx.checkKeyVersionConflictShardLocked(s, "prunefall", keys[2], 2)
		s.mu.Unlock()
		if !ok2 || v2 != seq3 || !conflict2 {
			t.Fatalf("post-fallback-prune key[2] = (%d, %v, conflict=%v), want (%d, true, true)", v2, ok2, conflict2, seq3)
		}
		if got := cs.totalKeyVer.Load(); got != txnKeyVerHardMaxEntries-1 {
			t.Fatalf("totalKeyVer = %d, want %d", got, txnKeyVerHardMaxEntries-1)
		}
	})

	for _, useCache := range []bool{true, false} {
		name := "HardEvictWithCache"
		if !useCache {
			name = "HardEvictWithNilCache"
		}
		t.Run(name, func(t *testing.T) {
			mgr := &CollectionManager{}
			mgr.txnSeq.Store(2)
			defer mgr.resetTxnVersionTrackingLocked()

			// minSeq == 1 so existing ver=2 entries are NOT stale; forces hardEvictShardLocked.
			oldTx := &Transaction{manager: mgr, startSeq: 1, collections: map[string]*txnCollectionState{}}
			mgr.activeTxnCount.Add(1)
			mgr.registerActiveTxn(oldTx, oldTx.startSeq)
			defer func() {
				mgr.unregisterActiveTxn(oldTx)
				mgr.activeTxnCount.Add(-1)
			}()

			const targetShard = 9
			keys := findKeysInShardW33("evict", targetShard, 3)
			cs := getTxnCommitState(mgr)
			s := &cs.shards[targetShard]
			s.mu.Lock()
			s.setKeyVerLocked(txnKeyID{collection: "evict", docID: keys[0]}, 2)
			s.setKeyVerLocked(txnKeyID{collection: "evict", docID: keys[1]}, 2)
			s.pruneAt = 100
			cs.markShardDirty(targetShard)
			s.mu.Unlock()
			cs.totalKeyVer.Store(txnKeyVerHardMaxEntries)

			tx := &Transaction{manager: mgr, startSeq: 2, collections: map[string]*txnCollectionState{}}
			seq3 := mgr.txnSeq.Add(1)
			if useCache {
				mgr.activeTxnCount.Add(1)
				mgr.registerActiveTxn(tx, tx.startSeq)
				cs.inFlightCount.Add(1)
				prep := buildShardPrepW33(mgr, cs, tx, []txnShardKeyOp{
					{colName: "evict", docKey: keys[0], isWrite: true},
					{colName: "evict", docKey: keys[2], isWrite: true},
				})
				prep.finishInFlight(true, seq3)
				mgr.unregisterActiveTxn(tx)
				mgr.activeTxnCount.Add(-1)
			} else {
				minSeq := uint64(1)
				var crossScanned uint64
				s.mu.Lock()
				tx.recordCommittedKeyInLockedShard(cs, s, targetShard, uint64(1)<<uint(targetShard), "evict", keys[2], seq3, &minSeq, &crossScanned)
				s.mu.Unlock()
			}

			s.mu.Lock()
			v2, ok2 := s.getKeyVerLocked(txnKeyID{collection: "evict", docID: keys[2]})
			evicted := s.evictedSeq
			conflict2 := tx.checkKeyVersionConflictShardLocked(s, "evict", keys[2], 1)
			entries := s.entryCount
			s.mu.Unlock()
			if !ok2 || v2 != seq3 || !conflict2 {
				t.Fatalf("post-evict key[2] = (%d, %v, conflict=%v), want (%d, true, true)", v2, ok2, conflict2, seq3)
			}
			if evicted < seq3 {
				t.Fatalf("evictedSeq = %d, want >= %d", evicted, seq3)
			}
			if entries != 1 {
				t.Fatalf("shard entryCount after hard evict + insert = %d, want 1", entries)
			}
			if got := cs.totalKeyVer.Load(); got != txnKeyVerHardMaxEntries-1 {
				t.Fatalf("totalKeyVer = %d, want %d", got, txnKeyVerHardMaxEntries-1)
			}
		})
	}
}

func TestTxnKeyVerBatchReserveNoopRebaseKeyPreservedW33(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(1)
	defer mgr.resetTxnVersionTrackingLocked()

	oldTx := &Transaction{manager: mgr, startSeq: 1, collections: map[string]*txnCollectionState{}}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(oldTx, oldTx.startSeq)
	defer func() {
		mgr.unregisterActiveTxn(oldTx)
		mgr.activeTxnCount.Add(-1)
	}()

	const targetShard = 11
	keys := findKeysInShardW33("rebase", targetShard, 2)
	cs := getTxnCommitState(mgr)

	tx := &Transaction{manager: mgr, startSeq: 1, collections: map[string]*txnCollectionState{}}
	tx.markNoopRebaseKeyLocked(txnKeyID{collection: "rebase", docID: keys[0]})
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(tx, tx.startSeq)
	seq2 := mgr.txnSeq.Add(1)
	cs.inFlightCount.Add(1)
	prep := buildShardPrepW33(mgr, cs, tx, []txnShardKeyOp{
		{colName: "rebase", docKey: keys[0], isWrite: true},
		{colName: "rebase", docKey: keys[1], isWrite: true},
	})
	prep.finishInFlight(true, seq2)
	mgr.unregisterActiveTxn(tx)
	mgr.activeTxnCount.Add(-1)

	s := &cs.shards[targetShard]
	s.mu.Lock()
	_, hasNoop := s.getKeyVerLocked(txnKeyID{collection: "rebase", docID: keys[0]})
	vReal, hasReal := s.getKeyVerLocked(txnKeyID{collection: "rebase", docID: keys[1]})
	s.mu.Unlock()
	if hasNoop {
		t.Fatalf("noopRebaseKey %q was unexpectedly recorded in keyVer", keys[0])
	}
	if !hasReal || vReal != seq2 {
		t.Fatalf("non-noop key %q = (%d, %v), want (%d, true)", keys[1], vReal, hasReal, seq2)
	}
	if gotSum, gotTotal := sumShardKeyVerEntriesW33(cs), cs.totalKeyVer.Load(); gotSum != 1 || gotTotal != 1 {
		t.Fatalf("accounting mismatch: sum=%d total=%d, want 1", gotSum, gotTotal)
	}
}
