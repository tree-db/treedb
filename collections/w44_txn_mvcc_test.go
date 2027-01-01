package collections

import (
	"math"
	"testing"
	"unsafe"
)

func TestW44_TxnKeyVerTableGenWraparoundAndInit(t *testing.T) {
	var tbl txnKeyVerTable
	tbl.gen = math.MaxUint32
	tbl.bumpGen()
	if tbl.gen != 1 {
		t.Fatalf("bumpGen wraparound got %d, want 1", tbl.gen)
	}
	tbl.bumpGen()
	if tbl.gen != 2 {
		t.Fatalf("bumpGen after wrap got %d, want 2", tbl.gen)
	}

	// Manually allocate slots with gen == 0: insertOwnedHash into empty slot
	// must initialize gen to 1.
	tbl = txnKeyVerTable{slots: make([]txnKeyVerSlot, 256)}
	if tbl.gen != 0 {
		t.Fatalf("expected initial gen=0, got %d", tbl.gen)
	}
	h := txnRebaseInFlightHash("colA", "k0")
	if !tbl.insertOwnedHash(h, "colA", "k0", 10) {
		t.Fatal("insertOwnedHash failed")
	}
	if tbl.gen != 1 {
		t.Fatalf("insertOwnedHash into empty slot left gen=%d, want 1", tbl.gen)
	}

	// If gen is cleared back to 0 externally, getHashHint must set it to 1 and
	// return a valid non-zero hint and gen.
	tbl.gen = 0
	seq, hint, gen, ok := tbl.getHashHint(h, "colA", "k0")
	if !ok || seq != 10 || hint == 0 || gen != 1 || tbl.gen != 1 {
		t.Fatalf("getHashHint with gen=0 got (seq=%d, hint=%d, gen=%d, ok=%v, tbl.gen=%d), want (10, >0, 1, true, 1)", seq, hint, gen, ok, tbl.gen)
	}
}

func TestW44_TxnKeyVerTableHintMonotonicAndInvalidation(t *testing.T) {
	t.Run("MonotonicUpdateAndZeroGuards", func(t *testing.T) {
		var tbl txnKeyVerTable
		h := txnRebaseInFlightHash("colA", "k1")
		if !tbl.insertOwnedHash(h, "colA", "k1", 50) {
			t.Fatal("insertOwnedHash failed")
		}
		seq, hint, gen, ok := tbl.getHashHint(h, "colA", "k1")
		if !ok || seq != 50 || hint == 0 || gen == 0 {
			t.Fatalf("getHashHint got (%d, %d, %d, %v), want (50, >0, >0, true)", seq, hint, gen, ok)
		}
		// Zero hint / zero gen / out-of-range hint must all reject cleanly.
		if tbl.updateExistingHashHint(99, 0, gen) {
			t.Fatal("expected hint=0 rejected")
		}
		if tbl.updateExistingHashHint(99, hint, 0) {
			t.Fatal("expected gen=0 rejected")
		}
		if tbl.updateExistingHashHint(99, uint32(len(tbl.slots)+1), gen) {
			t.Fatal("expected out-of-range hint rejected")
		}
		// Lower seq must succeed (hit) without decreasing stored seq.
		if !tbl.updateExistingHashHint(25, hint, gen) {
			t.Fatal("expected hint hit on lower seq")
		}
		if got, ok := tbl.getHash(h, "colA", "k1"); !ok || got != 50 {
			t.Fatalf("lower seq overwrote stored seq: got (%d, %v), want (50, true)", got, ok)
		}
		// Higher seq must update stored seq directly.
		if !tbl.updateExistingHashHint(80, hint, gen) {
			t.Fatal("expected hint hit on higher seq")
		}
		if got, ok := tbl.getHash(h, "colA", "k1"); !ok || got != 80 {
			t.Fatalf("higher seq did not update stored seq: got (%d, %v), want (80, true)", got, ok)
		}
		// Miss on unknown key returns zeroed tuple.
		if s, hi, g, ok := tbl.getHashHint(0, "colA", "missing"); ok || s != 0 || hi != 0 || g != 0 {
			t.Fatalf("miss returned (%d, %d, %d, %v), want zeros/false", s, hi, g, ok)
		}
		// Verify empty-slot guard even if gen matches.
		for i := range tbl.slots {
			if tbl.slots[i].tag == 0 {
				if tbl.updateExistingHashHint(999, uint32(i+1), gen) {
					t.Fatal("expected empty slot rejected")
				}
				break
			}
		}
		// Verify txnShardKeyOp stays within a single 64B cache line
		// (64B on 64-bit targets, smaller on 32-bit targets like 386).
		sz := unsafe.Sizeof(txnShardKeyOp{})
		if unsafe.Sizeof(uintptr(0)) == 8 {
			if sz != 64 {
				t.Fatalf("unsafe.Sizeof(txnShardKeyOp{})=%d, want 64 on 64-bit", sz)
			}
		} else if sz > 64 {
			t.Fatalf("unsafe.Sizeof(txnShardKeyOp{})=%d, want <= 64", sz)
		}
	})

	t.Run("InvalidatedByGrowDeleteCompactReset", func(t *testing.T) {
		// 1. grow()
		var tbl txnKeyVerTable
		h := txnRebaseInFlightHash("colG", "kg")
		if !tbl.insertOwnedHash(h, "colG", "kg", 10) {
			t.Fatal("insert failed")
		}
		_, hint, gen, ok := tbl.getHashHint(h, "colG", "kg")
		if !ok {
			t.Fatal("getHashHint failed")
		}
		tbl.grow()
		if tbl.gen == gen {
			t.Fatalf("grow() did not bump gen (%d)", gen)
		}
		if tbl.updateExistingHashHint(20, hint, gen) {
			t.Fatal("hint unexpectedly valid after grow()")
		}

		// 2. deleteAtCounted()
		if !tbl.insertOwnedHash(0, "colG", "other", 11) {
			t.Fatal("insert other failed")
		}
		_, hint, gen, ok = tbl.getHashHint(h, "colG", "kg")
		if !ok {
			t.Fatal("getHashHint before delete failed")
		}
		for i := range tbl.slots {
			if tbl.slots[i].tag != 0 && tbl.slots[i].docKey == "other" {
				tbl.deleteAtCounted(uint64(i))
				break
			}
		}
		if tbl.gen == gen {
			t.Fatalf("deleteAtCounted() did not bump gen (%d)", gen)
		}
		if tbl.updateExistingHashHint(30, hint, gen) {
			t.Fatal("hint unexpectedly valid after deleteAtCounted()")
		}

		// 3. compactColIDs()
		_, hint, gen, ok = tbl.getHashHint(h, "colG", "kg")
		if !ok {
			t.Fatal("getHashHint before compact failed")
		}
		tbl.compactColIDs()
		if tbl.gen == gen {
			t.Fatalf("compactColIDs() did not bump gen (%d)", gen)
		}
		if tbl.updateExistingHashHint(40, hint, gen) {
			t.Fatal("hint unexpectedly valid after compactColIDs()")
		}

		// 4. reset(false) and reset(true)
		_, hint, gen, ok = tbl.getHashHint(h, "colG", "kg")
		if !ok {
			t.Fatal("getHashHint before reset failed")
		}
		tbl.reset(false)
		if tbl.gen == gen {
			t.Fatalf("reset(false) did not bump gen (%d)", gen)
		}
		if tbl.updateExistingHashHint(50, hint, gen) {
			t.Fatal("hint unexpectedly valid after reset(false)")
		}
		genBeforeDrop := tbl.gen
		tbl.reset(true)
		if tbl.gen == genBeforeDrop {
			t.Fatalf("reset(true) did not bump gen (%d)", genBeforeDrop)
		}
	})

	t.Run("ShardHelpersFallbackAndNoopRebase", func(t *testing.T) {
		mgr := &CollectionManager{}
		mgr.txnSeq.Store(1)
		defer mgr.resetTxnVersionTrackingLocked()

		cs := getTxnCommitState(mgr)
		const shardIdx = 2
		keys := findKeysInShardW33("w44", shardIdx, 2)
		s := &cs.shards[shardIdx]
		h0 := txnRebaseInFlightHash("w44", keys[0])
		h1 := txnRebaseInFlightHash("w44", keys[1])

		s.mu.Lock()
		s.setKeyVerLocked(txnKeyID{collection: "w44", docID: keys[0]}, 10)
		s.setKeyVerLocked(txnKeyID{collection: "w44", docID: keys[1]}, 10)
		cs.markShardDirty(shardIdx)
		s.mu.Unlock()
		cs.totalKeyVer.Store(2)

		tx := &Transaction{manager: mgr, startSeq: 12, collections: map[string]*txnCollectionState{}}
		var hint, gen uint32
		s.mu.Lock()
		if tx.checkKeyVersionConflictShardLockedHashHint(s, h0, "w44", keys[0], 12, &hint, &gen) {
			s.mu.Unlock()
			t.Fatal("unexpected conflict for ver=10 <= baseSeq=12")
		}
		if hint == 0 || gen == 0 {
			s.mu.Unlock()
			t.Fatalf("expected hint/gen populated on non-conflicting hit, got (%d, %d)", hint, gen)
		}
		// Miss must clear caller-provided hint/gen.
		missHint, missGen := hint, gen
		if tx.checkKeyVersionConflictShardLockedHashHint(s, txnRebaseInFlightHash("w44", "missing"), "w44", "missing", 12, &missHint, &missGen) {
			s.mu.Unlock()
			t.Fatal("unexpected conflict on missing key")
		}
		if missHint != 0 || missGen != 0 {
			s.mu.Unlock()
			t.Fatalf("expected hint/gen cleared on miss, got (%d, %d)", missHint, missGen)
		}

		// Force grow() to invalidate the cached hint; recordCommittedKeyInLockedShardHashHint
		// must fall back cleanly and update seq.
		s.keyVersTbl.grow()
		var minSeq, crossScanned uint64
		tx.recordCommittedKeyInLockedShardHashHint(cs, s, shardIdx, uint64(1)<<shardIdx, h0, "w44", keys[0], 25, &minSeq, &crossScanned, nil, hint, gen)
		got0, ok0 := s.getKeyVerLocked(txnKeyID{collection: "w44", docID: keys[0]})
		if !ok0 || got0 != 25 {
			s.mu.Unlock()
			t.Fatalf("fallback update got (%d, %v), want (25, true)", got0, ok0)
		}

		// Noop rebase key must not be updated even with a valid hint.
		var hint1, gen1 uint32
		_ = tx.checkKeyVersionConflictShardLockedHashHint(s, h1, "w44", keys[1], 12, &hint1, &gen1)
		tx.markNoopRebaseKeyLocked(txnKeyID{collection: "w44", docID: keys[1]})
		tx.recordCommittedKeyInLockedShardHashHint(cs, s, shardIdx, uint64(1)<<shardIdx, h1, "w44", keys[1], 99, &minSeq, &crossScanned, nil, hint1, gen1)
		got1, ok1 := s.getKeyVerLocked(txnKeyID{collection: "w44", docID: keys[1]})
		s.mu.Unlock()
		if !ok1 || got1 != 10 {
			t.Fatalf("noop rebase key was updated even with valid hint: got (%d, %v), want (10, true)", got1, ok1)
		}
	})
}

func TestW44_ResetHookStateSlices(t *testing.T) {
	// Empty / nil prep must not panic.
	var nilPrep *txnNativeCommitPrep
	nilPrep.resetHookState()
	var emptyPrep txnNativeCommitPrep
	emptyPrep.resetHookState()

	// Populated prep within pool cap clears pointer-bearing slices and retains backing.
	p := txnNativeCommitPrep{
		hookReservedCols:  []string{"colA", "colB"},
		hookShardOpsRaw:   []txnShardKeyOp{{colName: "colA", docKey: "d1", keyVerHint: 3, keyVerGen: 4}},
		hookShardOps:      []txnShardKeyOp{{colName: "colA", docKey: "d1", keyVerHint: 3, keyVerGen: 4}},
		pendingLiveItems:  []txnPendingLiveReadItem{{docKey: "d1", docID: []byte("d1")}},
		hookWaveRebase:    []nativeWaveRebaseEntry{{key: []byte("d1")}},
		hookWaveWasFast:   []bool{true, false},
		hookWaveFastFlags: []uint32{7, 8},
	}
	rawBacking := p.hookShardOpsRaw[:1]
	opsBacking := p.hookShardOps[:1]
	liveBacking := p.pendingLiveItems[:1]
	waveBacking := p.hookWaveRebase[:1]
	fastBacking := p.hookWaveWasFast[:2]
	flagsBacking := p.hookWaveFastFlags[:2]

	p.resetHookState()

	if p.hookReservedCols != nil {
		t.Fatal("expected hookReservedCols nil")
	}
	if len(p.hookShardOpsRaw) != 0 || cap(p.hookShardOpsRaw) == 0 {
		t.Fatalf("hookShardOpsRaw len=%d cap=%d", len(p.hookShardOpsRaw), cap(p.hookShardOpsRaw))
	}
	if rawBacking[0].colName != "" || rawBacking[0].docKey != "" || rawBacking[0].keyVerHint != 0 || rawBacking[0].keyVerGen != 0 {
		t.Fatalf("hookShardOpsRaw backing not cleared: %+v", rawBacking[0])
	}
	if len(p.hookShardOps) != 0 || cap(p.hookShardOps) == 0 {
		t.Fatalf("hookShardOps len=%d cap=%d", len(p.hookShardOps), cap(p.hookShardOps))
	}
	if opsBacking[0].colName != "" || opsBacking[0].docKey != "" || opsBacking[0].keyVerHint != 0 || opsBacking[0].keyVerGen != 0 {
		t.Fatalf("hookShardOps backing not cleared: %+v", opsBacking[0])
	}
	if len(p.pendingLiveItems) != 0 || cap(p.pendingLiveItems) == 0 {
		t.Fatalf("pendingLiveItems len=%d cap=%d", len(p.pendingLiveItems), cap(p.pendingLiveItems))
	}
	if liveBacking[0].docKey != "" || liveBacking[0].docID != nil {
		t.Fatalf("pendingLiveItems live prefix not cleared: %+v", liveBacking[0])
	}
	if len(p.hookWaveRebase) != 0 || cap(p.hookWaveRebase) == 0 {
		t.Fatalf("hookWaveRebase len=%d cap=%d", len(p.hookWaveRebase), cap(p.hookWaveRebase))
	}
	if waveBacking[0].key != nil {
		t.Fatalf("hookWaveRebase backing not cleared: %+v", waveBacking[0])
	}
	// Zero-pointer slices retain backing and are truncated without requiring memclr.
	if len(p.hookWaveWasFast) != 0 || cap(p.hookWaveWasFast) != len(fastBacking) {
		t.Fatalf("hookWaveWasFast len=%d cap=%d", len(p.hookWaveWasFast), cap(p.hookWaveWasFast))
	}
	if len(p.hookWaveFastFlags) != 0 || cap(p.hookWaveFastFlags) != len(flagsBacking) {
		t.Fatalf("hookWaveFastFlags len=%d cap=%d", len(p.hookWaveFastFlags), cap(p.hookWaveFastFlags))
	}

	// pendingLiveItems only clears live prefix (len), not full cap.
	p.pendingLiveItems = make([]txnPendingLiveReadItem, 0, 4)
	p.pendingLiveItems = p.pendingLiveItems[:4]
	p.pendingLiveItems[0] = txnPendingLiveReadItem{docKey: "live0"}
	p.pendingLiveItems[2] = txnPendingLiveReadItem{docKey: "beyond_len"}
	p.pendingLiveItems = p.pendingLiveItems[:1]
	p.resetHookState()
	if p.pendingLiveItems[:4][0].docKey != "" {
		t.Fatal("pendingLiveItems live prefix[0] was not cleared")
	}
	if p.pendingLiveItems[:4][2].docKey != "beyond_len" {
		t.Fatal("pendingLiveItems cleared beyond live prefix len")
	}

	// Oversized slices must be dropped (nil).
	over := txnNativeCommitPrepPoolMaxCap + 1
	p = txnNativeCommitPrep{
		hookShardOpsRaw:   make([]txnShardKeyOp, 1, over),
		hookShardOps:      make([]txnShardKeyOp, 1, over),
		pendingLiveItems:  make([]txnPendingLiveReadItem, 1, over),
		hookWaveRebase:    make([]nativeWaveRebaseEntry, 1, over),
		hookWaveWasFast:   make([]bool, 1, over),
		hookWaveFastFlags: make([]uint32, 1, over),
	}
	p.resetHookState()
	if p.hookShardOpsRaw != nil || p.hookShardOps != nil || p.pendingLiveItems != nil ||
		p.hookWaveRebase != nil || p.hookWaveWasFast != nil || p.hookWaveFastFlags != nil {
		t.Fatal("oversized slices were not dropped")
	}
}

func TestW44_PruneBeforeGrowAvoidsUnnecessaryDoubling(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(100)
	defer mgr.resetTxnVersionTrackingLocked()

	// Active tx at startSeq=100 makes all seeded seq=10 entries stale while
	// keeping activeTxnCount > 0.
	activeTx := &Transaction{manager: mgr, startSeq: 100, collections: map[string]*txnCollectionState{}}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(activeTx, activeTx.startSeq)
	defer func() {
		mgr.unregisterActiveTxn(activeTx)
		mgr.activeTxnCount.Add(-1)
	}()

	const shardIdx = 5
	targetCount := (txnKeyVerShardMaxEntries * 2 * 6) / 10 // 1228 (exact 60% threshold for 2048-slot table)
	keys := findKeysInShardW33("pbg", shardIdx, targetCount+1)
	cs := getTxnCommitState(mgr)
	s := &cs.shards[shardIdx]
	s.mu.Lock()
	for i := 0; i < targetCount; i++ {
		if !s.keyVersTbl.insertOwnedHash(txnRebaseInFlightHash("pbg", keys[i]), "pbg", keys[i], 10) {
			s.mu.Unlock()
			t.Fatalf("seed insert %d failed", i)
		}
	}
	s.entryCount = s.keyVersTbl.count
	s.setMinVerLocked(10)
	// Simulate updateShardPruneAtLocked having doubled pruneAt past the 60% grow threshold.
	s.pruneAt = txnKeyVerShardMaxEntries * 2
	cs.totalKeyVer.Store(int64(s.entryCount))
	cs.markShardDirty(shardIdx)
	if gotCap := len(s.keyVersTbl.slots); gotCap != txnKeyVerShardMaxEntries*2 {
		s.mu.Unlock()
		t.Fatalf("seeded cap=%d, want %d", gotCap, txnKeyVerShardMaxEntries*2)
	}

	writer := &Transaction{manager: mgr, startSeq: 100, collections: map[string]*txnCollectionState{}}
	var minSeq, crossScanned uint64
	writer.recordCommittedKeyInLockedShardHashHint(cs, s, shardIdx, uint64(1)<<shardIdx, txnRebaseInFlightHash("pbg", keys[targetCount]), "pbg", keys[targetCount], 150, &minSeq, &crossScanned, nil, 0, 0)
	gotCap := len(s.keyVersTbl.slots)
	gotEntries := s.entryCount
	s.mu.Unlock()

	if gotCap != txnKeyVerShardMaxEntries*2 {
		t.Fatalf("table doubled unnecessarily: cap=%d want %d", gotCap, txnKeyVerShardMaxEntries*2)
	}
	if gotEntries != 1 {
		t.Fatalf("expected stale entries pruned leaving 1 live entry, got %d", gotEntries)
	}
	if gotTotal := cs.totalKeyVer.Load(); gotTotal != 1 {
		t.Fatalf("totalKeyVer=%d, want 1", gotTotal)
	}
}

func TestW44_RecordCommittedKeyPruneBeforeGrowRespectsLivePin(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(10)
	defer mgr.resetTxnVersionTrackingLocked()

	// Active tx at startSeq=1 pins all seq=10 entries live.
	activeTx := &Transaction{manager: mgr, startSeq: 1, collections: map[string]*txnCollectionState{}}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(activeTx, activeTx.startSeq)
	defer func() {
		mgr.unregisterActiveTxn(activeTx)
		mgr.activeTxnCount.Add(-1)
	}()

	const shardIdx = 6
	targetCount := (txnKeyVerShardMaxEntries * 2 * 6) / 10 // 1228
	keys := findKeysInShardW33("pin", shardIdx, targetCount+1)
	cs := getTxnCommitState(mgr)
	s := &cs.shards[shardIdx]
	s.mu.Lock()
	for i := 0; i < targetCount; i++ {
		if !s.keyVersTbl.insertOwnedHash(txnRebaseInFlightHash("pin", keys[i]), "pin", keys[i], 10) {
			s.mu.Unlock()
			t.Fatalf("seed insert %d failed", i)
		}
	}
	s.entryCount = s.keyVersTbl.count
	s.setMinVerLocked(10)
	s.pruneAt = txnKeyVerShardMaxEntries * 2
	cs.totalKeyVer.Store(int64(s.entryCount))
	cs.markShardDirty(shardIdx)

	writer := &Transaction{manager: mgr, startSeq: 1, collections: map[string]*txnCollectionState{}}
	var minSeq, crossScanned uint64
	writer.recordCommittedKeyInLockedShardHashHint(cs, s, shardIdx, uint64(1)<<shardIdx, txnRebaseInFlightHash("pin", keys[targetCount]), "pin", keys[targetCount], 150, &minSeq, &crossScanned, nil, 0, 0)
	gotCap := len(s.keyVersTbl.slots)
	gotEntries := s.entryCount
	s.mu.Unlock()

	if gotCap != txnKeyVerShardMaxEntries*4 {
		t.Fatalf("expected pinned table to grow to %d, got %d", txnKeyVerShardMaxEntries*4, gotCap)
	}
	if gotEntries != targetCount+1 {
		t.Fatalf("expected %d live entries preserved, got %d", targetCount+1, gotEntries)
	}
	if gotTotal := cs.totalKeyVer.Load(); gotTotal != int64(targetCount+1) {
		t.Fatalf("totalKeyVer=%d, want %d", gotTotal, targetCount+1)
	}
}
