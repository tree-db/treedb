package collections

import (
	"errors"
	"fmt"
	"testing"
	"unsafe"
)

func TestW45_TxnKeyVerUpdateExistingHashHintKey(t *testing.T) {
	t.Run("FastPathAndUnrelatedDeleteRecovery", func(t *testing.T) {
		var tbl txnKeyVerTable
		hKeep := txnRebaseInFlightHash("colA", "keep")
		if !tbl.insertOwnedHash(hKeep, "colA", "keep", 50) {
			t.Fatal("insert keep failed")
		}
		// Insert an unrelated key that will be deleted to bump t.gen.
		hDel := txnRebaseInFlightHash("colA", "drop")
		if !tbl.insertOwnedHash(hDel, "colA", "drop", 51) {
			t.Fatal("insert drop failed")
		}
		seq, hint, gen, ok := tbl.getHashHint(hKeep, "colA", "keep")
		if !ok || seq != 50 || hint == 0 || gen == 0 {
			t.Fatalf("getHashHint keep got (%d, %d, %d, %v)", seq, hint, gen, ok)
		}

		// Fast path (gen == t.gen): monotonic update.
		if !tbl.updateExistingHashHintKey(hKeep, "colA", "keep", 40, hint, gen) {
			t.Fatal("expected fast-path hit on lower seq")
		}
		if got, ok := tbl.getHash(hKeep, "colA", "keep"); !ok || got != 50 {
			t.Fatalf("lower seq overwrote seq: got (%d, %v), want (50, true)", got, ok)
		}
		if !tbl.updateExistingHashHintKey(hKeep, "colA", "keep", 60, hint, gen) {
			t.Fatal("expected fast-path hit on higher seq")
		}
		if got, ok := tbl.getHash(hKeep, "colA", "keep"); !ok || got != 60 {
			t.Fatalf("higher seq update got (%d, %v), want (60, true)", got, ok)
		}

		// Delete the unrelated key; t.gen advances.
		for i := range tbl.slots {
			if tbl.slots[i].tag != 0 && tbl.slots[i].docKey == "drop" {
				tbl.deleteAtCounted(uint64(i))
				break
			}
		}
		if tbl.gen == gen {
			t.Fatalf("deleteAtCounted did not bump t.gen (%d)", tbl.gen)
		}
		// Legacy 3-arg hint check rejects on gen mismatch.
		if tbl.updateExistingHashHint(70, hint, gen) {
			t.Fatal("expected 3-arg updateExistingHashHint to reject on gen mismatch")
		}
		// Key-verified hint still hits at hint-1 when slot holds keep.
		if tbl.slots[hint-1].docKey == "keep" {
			if !tbl.updateExistingHashHintKey(hKeep, "colA", "keep", 75, hint, gen) {
				t.Fatal("expected updateExistingHashHintKey to recover after unrelated delete")
			}
			if got, ok := tbl.getHash(hKeep, "colA", "keep"); !ok || got != 75 {
				t.Fatalf("recovered update got (%d, %v), want (75, true)", got, ok)
			}
			// Works with h==0 too.
			if !tbl.updateExistingHashHintKey(0, "colA", "keep", 80, hint, gen) {
				t.Fatal("expected updateExistingHashHintKey(h=0) to recover after unrelated delete")
			}
			if got, ok := tbl.getHash(hKeep, "colA", "keep"); !ok || got != 80 {
				t.Fatalf("recovered h=0 update got (%d, %v), want (80, true)", got, ok)
			}
			// Mismatched colName, docKey, or hash must reject cleanly without mutating.
			if tbl.updateExistingHashHintKey(hKeep, "colB", "keep", 999, hint, gen) {
				t.Fatal("expected colName mismatch rejected")
			}
			if tbl.updateExistingHashHintKey(hKeep, "colA", "other", 999, hint, gen) {
				t.Fatal("expected docKey mismatch rejected")
			}
			if tbl.updateExistingHashHintKey(hKeep^0x1234, "colA", "keep", 999, hint, gen) {
				t.Fatal("expected hash mismatch rejected")
			}
			if got, ok := tbl.getHash(hKeep, "colA", "keep"); !ok || got != 80 {
				t.Fatalf("mismatched hint mutated seq: got (%d, %v), want (80, true)", got, ok)
			}
		}
	})

	t.Run("CompactGrowResetAndShiftedSlot", func(t *testing.T) {
		var tbl txnKeyVerTable
		hA := txnRebaseInFlightHash("colA", "kA")
		hB := txnRebaseInFlightHash("colB", "kB")
		if !tbl.insertOwnedHash(hA, "colA", "kA", 10) || !tbl.insertOwnedHash(hB, "colB", "kB", 20) {
			t.Fatal("seed inserts failed")
		}
		_, hintA, genA, ok := tbl.getHashHint(hA, "colA", "kA")
		if !ok {
			t.Fatal("getHashHint kA failed")
		}
		// Wrong key pointed at kA's slot with mismatched gen must never clobber kA.
		if tbl.updateExistingHashHintKey(hB, "colB", "kB", 999, hintA, genA+1) {
			t.Fatal("expected shifted/wrong-key hint rejected")
		}
		if got, _ := tbl.getHash(hA, "colA", "kA"); got != 10 {
			t.Fatalf("kA clobbered: got %d, want 10", got)
		}

		// After compactColIDs(), gen mismatches, yet verifying colNameForID still safely succeeds.
		tbl.compactColIDs()
		if !tbl.updateExistingHashHintKey(hA, "colA", "kA", 30, hintA, genA) {
			t.Fatal("expected hint valid via colNameForID after compactColIDs")
		}
		if got, _ := tbl.getHash(hA, "colA", "kA"); got != 30 {
			t.Fatalf("kA after compactColIDs got %d, want 30", got)
		}

		// After deleteAtCounted shifts kA into a different slot, hintA must reject cleanly.
		// Build a forced collision chain of 3 keys at the same ideal bucket.
		var ctbl txnKeyVerTable
		ctbl.slots = make([]txnKeyVerSlot, 256)
		const mask = uint64(255)
		var collided [3]string
		var hashes [3]uint64
		found := 0
		for i := 0; found < 3 && i < 100000; i++ {
			k := fmt.Sprintf("c%d", i)
			h := txnRebaseInFlightHash("colC", k)
			if h&mask == 7 {
				collided[found] = k
				hashes[found] = h
				found++
			}
		}
		if found < 3 {
			t.Fatal("failed to find 3 colliding keys")
		}
		for i := 0; i < 3; i++ {
			if !ctbl.insertOwnedHash(hashes[i], "colC", collided[i], uint64(10+i)) {
				t.Fatalf("insert collided[%d] failed", i)
			}
		}
		_, hint2, gen2, ok := ctbl.getHashHint(hashes[2], "colC", collided[2])
		if !ok {
			t.Fatal("getHashHint collided[2] failed")
		}
		// Delete collided[0], forcing backward-shift of collided[1] and collided[2].
		ctbl.deleteAtCounted(7)
		if ctbl.updateExistingHashHintKey(hashes[2], "colC", collided[2], 99, hint2, gen2) {
			t.Fatal("expected hint rejected after colliding key shifted backward")
		}
		if got, ok := ctbl.getHash(hashes[2], "colC", collided[2]); !ok || got != 12 {
			t.Fatalf("collided[2] got (%d, %v), want (12, true)", got, ok)
		}

		// After reset(), hint must reject cleanly.
		ctbl.reset(false)
		if ctbl.updateExistingHashHintKey(hashes[2], "colC", collided[2], 99, hint2, gen2) {
			t.Fatal("expected hint rejected after reset")
		}
	})

	t.Run("ZeroGenAndOutOfRange", func(t *testing.T) {
		var tbl txnKeyVerTable
		h := txnRebaseInFlightHash("colZ", "kz")
		if !tbl.insertOwnedHash(h, "colZ", "kz", 15) {
			t.Fatal("insert failed")
		}
		if tbl.updateExistingHashHintKey(h, "colZ", "kz", 99, 0, 1) {
			t.Fatal("expected hint=0 rejected")
		}
		if tbl.updateExistingHashHintKey(h, "colZ", "kz", 99, uint32(len(tbl.slots)+1), tbl.gen) {
			t.Fatal("expected out-of-range hint rejected")
		}
		// Synthesize a slot with colID=0 and non-zero tag to prove colID==0 rejects.
		for i := range tbl.slots {
			if tbl.slots[i].tag == 0 {
				tbl.slots[i] = txnKeyVerSlot{tag: 1, docKey: "emptyCol", seq: 1}
				if tbl.updateExistingHashHintKey(0, "", "emptyCol", 99, uint32(i+1), 0) {
					t.Fatal("expected colID==0 slot rejected")
				}
				tbl.slots[i] = txnKeyVerSlot{}
				break
			}
		}
	})
}

func TestW45_CheckKeyConflictOrRebaseWaitShardLockedHashHint(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(1)
	defer mgr.resetTxnVersionTrackingLocked()

	cs := getTxnCommitState(mgr)
	const shardIdx = 3
	keys := findKeysInShardW33("w45", shardIdx, 3)
	s := &cs.shards[shardIdx]
	h0 := txnRebaseInFlightHash("w45", keys[0])
	h1 := txnRebaseInFlightHash("w45", keys[1])
	h2 := txnRebaseInFlightHash("w45", keys[2])

	s.mu.Lock()
	s.setKeyVerLocked(txnKeyID{collection: "w45", docID: keys[0]}, 10)
	s.setKeyVerLocked(txnKeyID{collection: "w45", docID: keys[1]}, 30)
	cs.markShardDirty(shardIdx)
	s.mu.Unlock()
	cs.totalKeyVer.Store(2)

	tx := &Transaction{manager: mgr, startSeq: 15, collections: map[string]*txnCollectionState{}}

	var hint, gen uint32
	s.mu.Lock()
	defer s.mu.Unlock()

	// Non-rebase hit with ver=10 <= baseSeq=15 captures hint/gen.
	wait, hasRebase, err := tx.checkKeyConflictOrRebaseWaitShardLockedHashHint(s, h0, "w45", keys[0], 15, false, false, nil, &hint, &gen)
	if wait || hasRebase || err != nil {
		t.Fatalf("unexpected result on non-conflicting non-rebase key: wait=%v hasRebase=%v err=%v", wait, hasRebase, err)
	}
	if hint == 0 || gen == 0 {
		t.Fatalf("expected hint/gen populated for !isRebase hit, got (%d, %d)", hint, gen)
	}

	// Miss clears hint/gen.
	wait, hasRebase, err = tx.checkKeyConflictOrRebaseWaitShardLockedHashHint(s, h2, "w45", keys[2], 15, false, false, nil, &hint, &gen)
	if wait || hasRebase || err != nil || hint != 0 || gen != 0 {
		t.Fatalf("miss got wait=%v hasRebase=%v err=%v hint=%d gen=%d, want zeroed", wait, hasRebase, err, hint, gen)
	}

	// Conflict returns ErrTxnConflict.
	_, _, err = tx.checkKeyConflictOrRebaseWaitShardLockedHashHint(s, h1, "w45", keys[1], 15, false, false, nil, &hint, &gen)
	if !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("expected ErrTxnConflict for ver=30 > baseSeq=15, got %v", err)
	}

	// Non-rebase hit after unrelated delete recovers hint update cleanly.
	hint, gen = 0, 0
	_, _, err = tx.checkKeyConflictOrRebaseWaitShardLockedHashHint(s, h0, "w45", keys[0], 15, false, false, nil, &hint, &gen)
	if err != nil || hint == 0 || gen == 0 {
		t.Fatalf("expected hit for keys[0]: err=%v hint=%d gen=%d", err, hint, gen)
	}
	for i := range s.keyVersTbl.slots {
		if s.keyVersTbl.slots[i].tag != 0 && s.keyVersTbl.slots[i].docKey == keys[1] {
			s.keyVersTbl.deleteAtCounted(uint64(i))
			break
		}
	}
	var minSeq, crossScanned uint64
	tx.recordCommittedKeyInLockedShardHashHint(cs, s, shardIdx, uint64(1)<<shardIdx, h0, "w45", keys[0], 42, &minSeq, &crossScanned, nil, hint, gen)
	got, ok := s.getKeyVerLocked(txnKeyID{collection: "w45", docID: keys[0]})
	if !ok || got != 42 {
		t.Fatalf("post-delete hint update got (%d, %v), want (42, true)", got, ok)
	}
}

func TestW45_TxnInFlightTableHintSetDel(t *testing.T) {
	var it txnInFlightTable
	var slots [8]txnInFlightSlot
	var hints [8]uint32
	var hashes [8]uint64
	cols := [8]string{"c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7"} // exercises both colCache and colExtraMap
	docs := [8]string{"k0", "k1", "k2", "k3", "k4", "k5", "k6", "k7"}

	for i := 0; i < 8; i++ {
		hashes[i] = txnRebaseInFlightHash(cols[i], docs[i])
		hints[i] = it.setHashHint(hashes[i], cols[i], docs[i], &slots[i])
		if hints[i] == 0 {
			t.Fatalf("setHashHint[%d] returned 0", i)
		}
		// Updating existing key returns valid hint.
		hAgain := it.setHashHint(hashes[i], cols[i], docs[i], &slots[i])
		if hAgain != hints[i] {
			t.Fatalf("update setHashHint[%d]=%d, want %d", i, hAgain, hints[i])
		}
	}
	if it.len() != 8 {
		t.Fatalf("len=%d, want 8", it.len())
	}

	// Wrong key at a valid hint must NOT delete the occupant and falls back cleanly.
	it.delHashHint(hashes[0], cols[0], docs[0], hints[1])
	if it.len() != 7 || it.getHash(hashes[1], cols[1], docs[1]) != &slots[1] {
		t.Fatalf("delHashHint with stale/wrong hint deleted wrong key: len=%d", it.len())
	}
	if it.getHash(hashes[0], cols[0], docs[0]) != nil {
		t.Fatal("delHashHint fallback did not delete target key")
	}

	// Direct hint hit deletes across both colCache and colExtraMap.
	it.compactColIDs()
	for i := 1; i < 8; i++ {
		it.delHashHint(hashes[i], cols[i], docs[i], hints[i])
		if it.getHash(hashes[i], cols[i], docs[i]) != nil {
			t.Fatalf("key %d still present after delHashHint", i)
		}
	}
	if it.len() != 0 {
		t.Fatalf("len=%d after deleting all, want 0", it.len())
	}

	// Test txnRebaseInFlightTable incOrInsertHashHint / decOrDeleteHashHint.
	var rt txnRebaseInFlightTable
	hR0 := txnRebaseInFlightHash("rc0", "rk0")
	hR1 := txnRebaseInFlightHash("rc5", "rk5")
	ex, hr0 := rt.incOrInsertHashHint(hR0, "rc0", "rk0")
	if ex || hr0 == 0 {
		t.Fatalf("first incOrInsertHashHint got (%v, %d)", ex, hr0)
	}
	ex2, hr0b := rt.incOrInsertHashHint(hR0, "rc0", "rk0")
	if !ex2 || hr0b != hr0 {
		t.Fatalf("second incOrInsertHashHint got (%v, %d), want (true, %d)", ex2, hr0b, hr0)
	}
	_, hr1 := rt.incOrInsertHashHint(hR1, "rc5", "rk5")
	if hr1 == 0 {
		t.Fatal("incOrInsertHashHint rk1 returned 0")
	}
	// Wrong hint on rk0 decrements rk0's refs (not rk1).
	if popped := rt.decOrDeleteHashHint(hR0, "rc0", "rk0", hr1); popped != nil {
		t.Fatal("expected nil on ref decrement from 2->1")
	}
	if e := rt.getHash(hR0, "rc0", "rk0"); e == nil || e.refs != 1 {
		t.Fatalf("rk0 refs mismatch after fallback dec: %+v", e)
	}
	if e := rt.getHash(hR1, "rc5", "rk5"); e == nil || e.refs != 1 {
		t.Fatalf("rk1 was mutated by wrong hint: %+v", e)
	}
	// Direct hint hit deletes rk0 and rk1 and returns entries.
	if popped := rt.decOrDeleteHashHint(hR0, "rc0", "rk0", hr0); popped == nil {
		t.Fatal("expected entry returned on rk0 delete")
	} else {
		releaseTxnRebaseInFlightEntry(popped)
	}
	if popped := rt.decOrDeleteHashHint(hR1, "rc5", "rk5", hr1); popped == nil {
		t.Fatal("expected entry returned on rk1 delete")
	} else {
		releaseTxnRebaseInFlightEntry(popped)
	}
	if rt.len() != 0 {
		t.Fatalf("rebase table len=%d, want 0", rt.len())
	}

	// Overflow path returns hint=0 and deletes via fallback.
	it.overflow = map[txnKeyID]*txnInFlightSlot{
		{collection: "ovCol", docID: "ovDoc"}: &slots[0],
	}
	it.count = 1
	if h := it.setHashHint(txnRebaseInFlightHash("ovCol", "ovDoc"), "ovCol", "ovDoc", &slots[1]); h != 0 {
		t.Fatalf("overflow setHashHint returned %d, want 0", h)
	}
	it.delHashHint(txnRebaseInFlightHash("ovCol", "ovDoc"), "ovCol", "ovDoc", 0)
	if it.len() != 0 || it.overflow != nil {
		t.Fatalf("overflow delete left len=%d overflow=%v", it.len(), it.overflow)
	}
}

func TestW45_PruneBeforeGrowCooldownNear60Pct(t *testing.T) {
	t.Run("SkipsRepeatedFullScanWhenLittleReclaimed", func(t *testing.T) {
		mgr := &CollectionManager{}
		mgr.txnSeq.Store(50)
		defer mgr.resetTxnVersionTrackingLocked()

		// Active tx at startSeq=20 makes seq=10 stale while pinning seq=50 live.
		activeTx := &Transaction{manager: mgr, startSeq: 20, collections: map[string]*txnCollectionState{}}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(activeTx, activeTx.startSeq)
		defer func() {
			mgr.unregisterActiveTxn(activeTx)
			mgr.activeTxnCount.Add(-1)
		}()

		const shardIdx = 7
		baseCap := txnKeyVerShardMaxEntries * 2 // 2048
		targetCount := (baseCap * 6) / 10       // 1228
		keys := findKeysInShardW33("w45p", shardIdx, targetCount+3)
		cs := getTxnCommitState(mgr)
		s := &cs.shards[shardIdx]
		s.mu.Lock()
		// 1 stale entry (seq=10) + 1227 live entries (seq=50).
		if !s.keyVersTbl.insertOwnedHash(txnRebaseInFlightHash("w45p", keys[0]), "w45p", keys[0], 10) {
			s.mu.Unlock()
			t.Fatal("seed stale insert failed")
		}
		for i := 1; i < targetCount; i++ {
			if !s.keyVersTbl.insertOwnedHash(txnRebaseInFlightHash("w45p", keys[i]), "w45p", keys[i], 50) {
				s.mu.Unlock()
				t.Fatalf("seed insert %d failed", i)
			}
		}
		s.entryCount = s.keyVersTbl.count
		s.setMinVerLocked(10)
		s.pruneAt = baseCap
		cs.totalKeyVer.Store(int64(s.entryCount))
		cs.markShardDirty(shardIdx)

		writer := &Transaction{manager: mgr, startSeq: 20, collections: map[string]*txnCollectionState{}}
		var minSeq, crossScanned uint64
		// Commit #1 scans once, reclaims only 1 (< baseCap/8 = 256), sets cooldown.
		writer.recordCommittedKeyInLockedShardHashHint(cs, s, shardIdx, uint64(1)<<shardIdx, txnRebaseInFlightHash("w45p", keys[targetCount]), "w45p", keys[targetCount], 60, &minSeq, &crossScanned, nil, 0, 0)
		if len(s.keyVersTbl.slots) != baseCap {
			s.mu.Unlock()
			t.Fatalf("commit #1 cap=%d, want %d", len(s.keyVersTbl.slots), baseCap)
		}
		if s.pruneGrowSkipCap != baseCap {
			s.mu.Unlock()
			t.Fatalf("commit #1 pruneGrowSkipCap=%d, want %d", s.pruneGrowSkipCap, baseCap)
		}

		// Delete 1 live entry so count=1227, then re-insert keys[0] at stale
		// seq=10 (count=1228, still below insertOwnedHash's grow trigger
		// (1228+1)*10 >= 12288) to prove commit #2 skipped the full-shard
		// prune scan (sentinel remains present after grow).
		for i := range s.keyVersTbl.slots {
			if s.keyVersTbl.slots[i].tag != 0 && s.keyVersTbl.slots[i].docKey == keys[1] {
				s.keyVersTbl.deleteAtCounted(uint64(i))
				break
			}
		}
		if !s.keyVersTbl.insertOwnedHash(txnRebaseInFlightHash("w45p", keys[0]), "w45p", keys[0], 10) {
			s.mu.Unlock()
			t.Fatal("re-insert sentinel stale failed")
		}
		s.entryCount = s.keyVersTbl.count
		s.setMinVerLocked(10)
		if len(s.keyVersTbl.slots) != baseCap {
			s.mu.Unlock()
			t.Fatalf("sentinel setup grew table unexpectedly: cap=%d want %d", len(s.keyVersTbl.slots), baseCap)
		}
		if (s.keyVersTbl.count+1)*10 < baseCap*6 {
			s.mu.Unlock()
			t.Fatalf("expected count=%d to stay at/above 60%% of %d", s.keyVersTbl.count, baseCap)
		}
		var minSeq2, crossScanned2 uint64
		// Commit #2 hits 60% threshold at baseCap, sees pruneGrowSkipCap==baseCap,
		// skips full-shard scan, and grows cleanly to baseCap*2.
		writer.recordCommittedKeyInLockedShardHashHint(cs, s, shardIdx, uint64(1)<<shardIdx, txnRebaseInFlightHash("w45p", keys[targetCount+1]), "w45p", keys[targetCount+1], 61, &minSeq2, &crossScanned2, nil, 0, 0)
		gotCap := len(s.keyVersTbl.slots)
		_, sentinelStillPresent := s.keyVersTbl.getHash(txnRebaseInFlightHash("w45p", keys[0]), "w45p", keys[0])
		s.mu.Unlock()

		if gotCap != baseCap*2 {
			t.Fatalf("commit #2 cap=%d, want %d", gotCap, baseCap*2)
		}
		if !sentinelStillPresent {
			t.Fatal("commit #2 ran a full-shard prune scan despite pruneGrowSkipCap cooldown")
		}

		// Reset clears pruneGrowSkipCap.
		s.mu.Lock()
		s.resetEmptyKeyVerBackingLocked()
		skipAfterReset := s.pruneGrowSkipCap
		s.mu.Unlock()
		if skipAfterReset != 0 {
			t.Fatalf("pruneGrowSkipCap after reset=%d, want 0", skipAfterReset)
		}
	})

	t.Run("ClearsCooldownWhenHeadroomReclaimed", func(t *testing.T) {
		mgr := &CollectionManager{}
		mgr.txnSeq.Store(100)
		defer mgr.resetTxnVersionTrackingLocked()

		activeTx := &Transaction{manager: mgr, startSeq: 20, collections: map[string]*txnCollectionState{}}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(activeTx, activeTx.startSeq)
		defer func() {
			mgr.unregisterActiveTxn(activeTx)
			mgr.activeTxnCount.Add(-1)
		}()

		const shardIdx = 8
		baseCap := txnKeyVerShardMaxEntries * 2 // 2048
		targetCount := (baseCap * 6) / 10       // 1228
		staleCount := baseCap / 8               // 256 (exact headroom threshold)
		keys := findKeysInShardW33("w45h", shardIdx, targetCount+1)
		cs := getTxnCommitState(mgr)
		s := &cs.shards[shardIdx]
		s.mu.Lock()
		for i := 0; i < targetCount; i++ {
			seq := uint64(50)
			if i < staleCount {
				seq = 10
			}
			if !s.keyVersTbl.insertOwnedHash(txnRebaseInFlightHash("w45h", keys[i]), "w45h", keys[i], seq) {
				s.mu.Unlock()
				t.Fatalf("seed insert %d failed", i)
			}
		}
		s.entryCount = s.keyVersTbl.count
		s.setMinVerLocked(10)
		s.pruneAt = baseCap
		cs.totalKeyVer.Store(int64(s.entryCount))
		cs.markShardDirty(shardIdx)

		writer := &Transaction{manager: mgr, startSeq: 20, collections: map[string]*txnCollectionState{}}
		var minSeq, crossScanned uint64
		writer.recordCommittedKeyInLockedShardHashHint(cs, s, shardIdx, uint64(1)<<shardIdx, txnRebaseInFlightHash("w45h", keys[targetCount]), "w45h", keys[targetCount], 120, &minSeq, &crossScanned, nil, 0, 0)
		gotCap := len(s.keyVersTbl.slots)
		gotSkip := s.pruneGrowSkipCap
		s.mu.Unlock()

		if gotCap != baseCap {
			t.Fatalf("cap=%d, want %d when >= nSlots/8 reclaimed", gotCap, baseCap)
		}
		if gotSkip != 0 {
			t.Fatalf("pruneGrowSkipCap=%d, want 0 when >= nSlots/8 reclaimed", gotSkip)
		}
	})
}

func TestW45_TxnShardKeyOpSizeAndLayout(t *testing.T) {
	sz := unsafe.Sizeof(txnShardKeyOp{})
	if unsafe.Sizeof(uintptr(0)) == 8 {
		if sz != 64 {
			t.Fatalf("unsafe.Sizeof(txnShardKeyOp{})=%d, want 64 on 64-bit", sz)
		}
	} else if sz > 64 {
		t.Fatalf("unsafe.Sizeof(txnShardKeyOp{})=%d, want <= 64", sz)
	}
}
