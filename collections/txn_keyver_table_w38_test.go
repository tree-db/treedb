package collections

import (
	"fmt"
	"reflect"
	"sync"
	"testing"
	"unsafe"
)

func TestW38_3_TxnKeyVerSlotSizeAndPoolCap(t *testing.T) {
	if got := unsafe.Sizeof(txnKeyVerSlot{}); got != 32 {
		t.Fatalf("unsafe.Sizeof(txnKeyVerSlot{})=%d want 32", got)
	}
	if txnNativeCommitPrepPoolMaxCap != 16384 {
		t.Fatalf("txnNativeCommitPrepPoolMaxCap=%d want 16384", txnNativeCommitPrepPoolMaxCap)
	}
}

func TestW38_3_TxnKeyVerTableCRUDHashZeroAndBackwardShift(t *testing.T) {
	var tbl txnKeyVerTable

	// hash == 0 must auto-hash safely across insert/get/update.
	if !tbl.insertOwnedHash(0, "colA", "k0", 10) {
		t.Fatal("insertOwnedHash(h=0) failed")
	}
	if seq, ok := tbl.getHash(0, "colA", "k0"); !ok || seq != 10 {
		t.Fatalf("getHash(h=0): seq=%d ok=%v want 10,true", seq, ok)
	}
	if !tbl.updateExistingHash(0, "colA", "k0", 25) {
		t.Fatal("updateExistingHash(h=0) failed")
	}
	// Monotonic update: lower seq must not overwrite higher seq.
	if !tbl.updateExistingHash(0, "colA", "k0", 15) {
		t.Fatal("updateExistingHash lower seq failed")
	}
	if seq, ok := tbl.getHash(0, "colA", "k0"); !ok || seq != 25 {
		t.Fatalf("after lower update: seq=%d ok=%v want 25,true", seq, ok)
	}

	// Force heavy linear-probe collisions on identical bottom hash bits to verify
	// backward-shift deleteAt leaves zero broken probe chains.
	const forcedHash = uint64(0x55)
	for i := 0; i < 40; i++ {
		col := fmt.Sprintf("c%d", i%6)
		key := fmt.Sprintf("dup_%02d", i)
		if !tbl.insertOwnedHash(forcedHash, col, key, uint64(100+i)) {
			t.Fatalf("insert colliding %s/%s failed", col, key)
		}
	}
	// Delete every other colliding entry via pruneOlderThan (even seqs <= 119).
	deleted, minRem := tbl.pruneOlderThan(119)
	if deleted != 21 { // k0(seq=10->25) + dup_00..dup_19 (seq=100..119)
		t.Fatalf("deleted=%d want 21", deleted)
	}
	if minRem != 120 {
		t.Fatalf("minRem=%d want 120", minRem)
	}
	// Verify every deleted entry is gone and every surviving entry is reachable.
	if _, ok := tbl.getHash(0, "colA", "k0"); ok {
		t.Fatal("k0 should be pruned")
	}
	for i := 0; i < 40; i++ {
		col := fmt.Sprintf("c%d", i%6)
		key := fmt.Sprintf("dup_%02d", i)
		seq, ok := tbl.getHash(forcedHash, col, key)
		if i < 20 && ok {
			t.Fatalf("pruned entry %s/%s still present (seq=%d)", col, key, seq)
		}
		if i >= 20 && (!ok || seq != uint64(100+i)) {
			t.Fatalf("surviving entry %s/%s lost: seq=%d ok=%v want %d,true", col, key, seq, ok, 100+i)
		}
	}

	// Verify reset retains backing <= txnKeyVerShardMaxEntries*8 and drops > cap.
	tbl.reset(false)
	if tbl.count != 0 || tbl.colCount != 0 || len(tbl.colExtra) != 0 || tbl.colExtraMap != nil {
		t.Fatalf("reset did not clear metadata: count=%d colCount=%d extra=%d", tbl.count, tbl.colCount, len(tbl.colExtra))
	}
	if len(tbl.slots) == 0 {
		t.Fatal("expected small backing retained on reset(false)")
	}
	tbl.reset(true)
	if tbl.slots != nil {
		t.Fatal("expected backing dropped on reset(true)")
	}
}

func TestW38_3_TxnKeyVerTableCompactColIDs(t *testing.T) {
	var tbl txnKeyVerTable
	// Intern 12 collections (4 in colCache + 8 in colExtra), keeping only
	// odd-numbered collections live after pruning even ones.
	for i := 0; i < 12; i++ {
		col := fmt.Sprintf("col_%02d", i)
		seq := uint64(10) // even -> pruned
		if i%2 == 1 {
			seq = uint64(1000 + i) // odd -> live
		}
		h := txnRebaseInFlightHash(col, "doc1")
		if !tbl.insertOwnedHash(h, col, "doc1", seq) {
			t.Fatalf("insert %s failed", col)
		}
	}
	deleted, _ := tbl.pruneOlderThan(100)
	if deleted != 6 {
		t.Fatalf("deleted=%d want 6", deleted)
	}
	tbl.compactColIDs()
	if tbl.colCount+len(tbl.colExtra) != 6 {
		t.Fatalf("after compactColIDs: colCount=%d extra=%d want total 6", tbl.colCount, len(tbl.colExtra))
	}
	for i := 0; i < 12; i++ {
		col := fmt.Sprintf("col_%02d", i)
		h := txnRebaseInFlightHash(col, "doc1")
		seq, ok := tbl.getHash(h, col, "doc1")
		if i%2 == 0 {
			if ok || tbl.lookupColID(col) != 0 {
				t.Fatalf("pruned col %s survived compaction: id=%d ok=%v", col, tbl.lookupColID(col), ok)
			}
		} else {
			if !ok || seq != uint64(1000+i) {
				t.Fatalf("live col %s lost after compaction: seq=%d ok=%v", col, seq, ok)
			}
		}
	}
	// Re-interning a dropped collection gets a fresh valid ID without colliding.
	if !tbl.insertOwnedHash(0, "col_00", "doc2", 2000) {
		t.Fatal("re-intern col_00 failed")
	}
	if seq, ok := tbl.getHash(0, "col_00", "doc2"); !ok || seq != 2000 {
		t.Fatalf("re-interned col_00/doc2: seq=%d ok=%v want 2000,true", seq, ok)
	}
}

func TestW38_3_TxnKeyVerTableColIDExhaustionSafe(t *testing.T) {
	var tbl txnKeyVerTable
	// Fill all 0xFFFF colIDs with live entries (except verify internColID never
	// wraps uint16 to 0).
	tbl.colCache = [4]string{"c0", "c1", "c2", "c3"}
	tbl.colCount = 4
	extraLen := 0xFFFF - 4
	tbl.colExtra = make([]string, extraLen)
	tbl.colExtraMap = make(map[string]uint16, extraLen)
	for i := 0; i < extraLen; i++ {
		name := fmt.Sprintf("e%d", i)
		tbl.colExtra[i] = name
		tbl.colExtraMap[name] = uint16(4 + i + 1)
	}
	// With zero live slots in table, compactColIDs reclaims all 0xFFFF IDs and
	// lets internColID succeed with ID 1.
	id, ok := tbl.internColID("fresh_after_compact")
	if !ok || id != 1 {
		t.Fatalf("expected reclaim to id=1, got id=%d ok=%v", id, ok)
	}
}

func TestW38_3_ConcurrentShardKeyVerRace(t *testing.T) {
	var shard txnKeyVerShard
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				col := fmt.Sprintf("c%d", (gid+i)%8)
				key := fmt.Sprintf("k%d", i%32)
				k := txnKeyID{collection: col, docID: key}
				seq := uint64(gid*1000 + i + 1)
				shard.mu.Lock()
				shard.setKeyVerLocked(k, seq)
				_, _ = shard.getKeyVerLocked(k)
				if i%25 == 0 {
					shard.keyVersTbl.pruneOlderThan(seq / 2)
					shard.entryCount = shard.keyVersTbl.count
				}
				shard.mu.Unlock()
			}
		}(g)
	}
	wg.Wait()
	shard.mu.Lock()
	if shard.entryCount != shard.keyVersTbl.count {
		t.Fatalf("entryCount=%d != keyVersTbl.count=%d", shard.entryCount, shard.keyVersTbl.count)
	}
	shard.resetEmptyKeyVerBackingLocked()
	shard.mu.Unlock()
}

func Test2422_ColSaturatedCachedAndReset(t *testing.T) {
	var tbl txnKeyVerTable
	for i := 0; i < 0xFFFF; i++ {
		col := fmt.Sprintf("sat_%d", i)
		if !tbl.insertOwnedHash(0, col, "k", uint64(i+1)) {
			t.Fatalf("insert %s failed before saturation", col)
		}
	}
	if tbl.colSaturated {
		t.Fatal("colSaturated must be false before overflow insert")
	}
	if id, ok := tbl.internColID("overflow_1"); ok || id != 0 {
		t.Fatalf("expected saturation reject, got id=%d ok=%v", id, ok)
	}
	if !tbl.colSaturated {
		t.Fatal("expected colSaturated=true after failed compactColIDs")
	}
	mapPtr := reflect.ValueOf(tbl.colExtraMap).Pointer()
	if id, ok := tbl.internColID("overflow_2"); ok || id != 0 {
		t.Fatalf("expected cached saturation reject, got id=%d ok=%v", id, ok)
	}
	if reflect.ValueOf(tbl.colExtraMap).Pointer() != mapPtr {
		t.Fatal("compactColIDs rebuilt colExtraMap while colSaturated=true")
	}

	// Deleting any occupied slot clears colSaturated so freed IDs are reclaimed.
	for i := range tbl.slots {
		if tbl.slots[i].tag != 0 {
			tbl.deleteAt(uint64(i))
			break
		}
	}
	if tbl.colSaturated {
		t.Fatal("deleteAt did not clear colSaturated")
	}
	if id, ok := tbl.internColID("reclaimed_after_del"); !ok || id == 0 {
		t.Fatalf("expected reclaim after deleteAt, got id=%d ok=%v", id, ok)
	}

	// reset() also clears colSaturated.
	tbl.colSaturated = true
	tbl.reset(false)
	if tbl.colSaturated {
		t.Fatal("reset(false) did not clear colSaturated")
	}
}

func Test2422_RecordEvictedSeqOnInsertOwnedHashFalse(t *testing.T) {
	var cs txnCommitShardTable
	const shardIdx = 0
	s := &cs.shards[shardIdx]
	s.mu.Lock()
	for i := 0; i < 0xFFFF; i++ {
		col := fmt.Sprintf("ev_%d", i)
		if !s.keyVersTbl.insertOwnedHash(0, col, "k", uint64(i+1)) {
			s.mu.Unlock()
			t.Fatalf("fill %s failed", col)
		}
	}
	s.entryCount = s.keyVersTbl.count
	s.pruneAt = 1 << 30
	cs.totalKeyVer.Store(int64(s.entryCount))
	var tx Transaction
	var minSeq uint64
	var crossScanned uint64
	const newSeq = uint64(999999)
	tx.recordCommittedKeyInLockedShardHash(&cs, s, shardIdx, uint64(1)<<shardIdx, 0, "overflow_new_col", "doc", newSeq, &minSeq, &crossScanned, nil)
	sEvicted := s.evictedSeq
	s.mu.Unlock()

	if sEvicted < newSeq {
		t.Fatalf("s.evictedSeq=%d want >= %d", sEvicted, newSeq)
	}
	if got := cs.evictedSeqMax.Load(); got < newSeq {
		t.Fatalf("cs.evictedSeqMax=%d want >= %d", got, newSeq)
	}
	if got := cs.totalKeyVer.Load(); got != 0xFFFF {
		t.Fatalf("totalKeyVer=%d want %d (failed insert must release reserved slot)", got, 0xFFFF)
	}
}

func Test2422_PruneStaleIncrementalPartialSweepAndProbeBudget(t *testing.T) {
	t.Run("partial_scan_never_bumps_pruneEmptyScans_or_hides_tail_stale", func(t *testing.T) {
		var cs txnCommitShardTable
		s := &cs.shards[0]
		s.mu.Lock()
		const nEntries = 1000
		for i := 0; i < nEntries; i++ {
			s.setKeyVerLocked(txnKeyID{collection: "c", docID: fmt.Sprintf("k-%04d", i)}, 500)
		}
		// Place a stale entry (seq=10) near the end of the slot slice.
		nSlots := len(s.keyVersTbl.slots)
		placedStale := false
		for i := nSlots - 1; i >= nSlots*3/4; i-- {
			if s.keyVersTbl.slots[i].tag != 0 {
				s.keyVersTbl.slots[i].seq = 10
				placedStale = true
				break
			}
		}
		if !placedStale {
			s.mu.Unlock()
			t.Fatal("failed to place stale entry in tail quarter of slots")
		}
		s.setMinVerLocked(10)
		s.mu.Unlock()
		cs.dirtyMask.Store(1)
		cs.totalKeyVer.Store(txnKeyVerIncrementalPruneThreshold + nEntries)

		// First two calls must be partial and must NOT bump pruneEmptyScans or
		// mark pruneScannedSeq while tail slots remain unvisited.
		for call := 0; call < 2; call++ {
			freed := cs.pruneStaleIncremental(0, 20)
			s.mu.Lock()
			emptyScans := s.pruneEmptyScans
			scannedSeq := s.pruneScannedSeq
			scanPos := s.pruneScanPos
			s.mu.Unlock()
			if freed != 0 {
				t.Fatalf("call %d unexpectedly freed %d before reaching tail", call, freed)
			}
			if emptyScans != 0 {
				t.Fatalf("call %d bumped pruneEmptyScans=%d on partial scan", call, emptyScans)
			}
			if scannedSeq != 0 {
				t.Fatalf("call %d set pruneScannedSeq=%d on partial scan (pos=%d/%d)", call, scannedSeq, scanPos, nSlots)
			}
		}

		// Continuing bounded sweeps must eventually reach the tail and delete the stale entry.
		totalFreed := 0
		for call := 0; call < 32 && s.minVerAtomic.Load() <= 20; call++ {
			totalFreed += cs.pruneStaleIncremental(0, 20)
		}
		if totalFreed != 1 {
			t.Fatalf("totalFreed=%d want 1 (tail stale entry must not be hidden)", totalFreed)
		}
		if got := s.minVerAtomic.Load(); got != 500 {
			t.Fatalf("minVerAtomic=%d want 500 after full sweep", got)
		}
	})

	t.Run("sweep_progress_preserved_when_minSeq_increases", func(t *testing.T) {
		var cs txnCommitShardTable
		s := &cs.shards[0]
		s.mu.Lock()
		const nEntries = 1000
		for i := 0; i < nEntries; i++ {
			s.setKeyVerLocked(txnKeyID{collection: "mp", docID: fmt.Sprintf("k-%04d", i)}, 500)
		}
		s.setMinVerLocked(10)
		s.mu.Unlock()
		cs.dirtyMask.Store(1)
		cs.totalKeyVer.Store(txnKeyVerIncrementalPruneThreshold + nEntries)

		// Start sweep at cutoff 20.
		_ = cs.pruneStaleIncremental(0, 20)
		s.mu.Lock()
		pos1 := s.pruneScanPos
		cap1 := s.pruneScanMinSeq
		s.mu.Unlock()
		if pos1 <= 0 || cap1 != 20 {
			t.Fatalf("after call 1: pos=%d cap=%d want pos>0 cap=20", pos1, cap1)
		}

		// Advancing minSeq to 30 mid-sweep must preserve pos and captured cutoff 20.
		_ = cs.pruneStaleIncremental(0, 30)
		s.mu.Lock()
		pos2 := s.pruneScanPos
		cap2 := s.pruneScanMinSeq
		s.mu.Unlock()
		if pos2 <= pos1 || cap2 != 20 {
			t.Fatalf("after call 2 with higher minSeq: pos=%d (prev %d) cap=%d want pos>%d cap=20", pos2, pos1, cap2, pos1)
		}

		// Finish sweep while passing higher minSeq=30; published pruneScannedSeq must be 20.
		for call := 0; call < 32 && s.pruneScannedSeqAtomic.Load() == 0; call++ {
			_ = cs.pruneStaleIncremental(0, 30)
		}
		if got := s.pruneScannedSeqAtomic.Load(); got != 20 {
			t.Fatalf("published pruneScannedSeq=%d want captured cutoff 20", got)
		}
		if got := s.minVerAtomic.Load(); got != 500 {
			t.Fatalf("minVerAtomic=%d want 500", got)
		}
	})

	t.Run("sparse_large_table_bounded_physical_probes", func(t *testing.T) {
		var cs txnCommitShardTable
		s := &cs.shards[0]
		s.mu.Lock()
		// Retain a large 16384-slot backing with only 5 live entries placed past
		// slot txnKeyVerIncrementalPruneMaxProbes so the probe budget is exact.
		s.keyVersTbl.slots = make([]txnKeyVerSlot, 16384)
		for i := 0; i < 5; i++ {
			h := uint64(txnKeyVerIncrementalPruneMaxProbes + 1000 + i)
			if !s.keyVersTbl.insertOwnedHash(h, "sp", fmt.Sprintf("k%d", i), 500) {
				s.mu.Unlock()
				t.Fatal("insert sparse entry failed")
			}
		}
		s.entryCount = s.keyVersTbl.count
		s.setMinVerLocked(500)
		s.mu.Unlock()
		cs.dirtyMask.Store(1)
		cs.totalKeyVer.Store(txnKeyVerIncrementalPruneThreshold + 5)

		cs.incrementalPruneProbes.Store(0)
		freed := cs.pruneStaleIncremental(0, 600)
		probes := cs.incrementalPruneProbes.Load()
		if freed != 0 {
			t.Fatalf("freed=%d want 0", freed)
		}
		if probes != txnKeyVerIncrementalPruneMaxProbes {
			t.Fatalf("probes=%d want exact budget %d on sparse 16384-slot shard", probes, txnKeyVerIncrementalPruneMaxProbes)
		}
		s.mu.Lock()
		pos := s.pruneScanPos
		scannedSeq := s.pruneScannedSeq
		emptyScans := s.pruneEmptyScans
		s.mu.Unlock()
		if pos != txnKeyVerIncrementalPruneMaxProbes {
			t.Fatalf("pruneScanPos=%d want %d", pos, txnKeyVerIncrementalPruneMaxProbes)
		}
		if scannedSeq != 0 || emptyScans != 0 {
			t.Fatalf("partial sparse sweep marked scanned: scannedSeq=%d emptyScans=%d", scannedSeq, emptyScans)
		}
	})

	t.Run("deleteAt_cluster_work_charged_to_probe_budget", func(t *testing.T) {
		var cs txnCommitShardTable
		s := &cs.shards[0]
		s.mu.Lock()
		const forcedHash = uint64(0x1234)
		// Build a 120-entry contiguous collision cluster where every entry is stale.
		for i := 0; i < 120; i++ {
			if !s.keyVersTbl.insertOwnedHash(forcedHash, "cl", fmt.Sprintf("d%03d", i), 5) {
				s.mu.Unlock()
				t.Fatal("insert collision entry failed")
			}
		}
		s.entryCount = s.keyVersTbl.count
		s.setMinVerLocked(5)
		s.mu.Unlock()
		cs.dirtyMask.Store(1)
		cs.totalKeyVer.Store(txnKeyVerIncrementalPruneThreshold + 120)

		cs.incrementalPruneProbes.Store(0)
		freed := cs.pruneStaleIncremental(0, 10)
		probes := cs.incrementalPruneProbes.Load()
		if freed == 0 || freed >= 120 {
			t.Fatalf("expected deleteAt cluster probe budget to stop mid-cluster: freed=%d probes=%d", freed, probes)
		}
		if probes < txnKeyVerIncrementalPruneMaxProbes-1 {
			t.Fatalf("expected probes=%d >= budget-1=%d when stopped mid-cluster", probes, txnKeyVerIncrementalPruneMaxProbes-1)
		}
		// Subsequent calls finish draining the cluster cleanly.
		for call := 0; call < 32 && freed < 120; call++ {
			freed += cs.pruneStaleIncremental(0, 10)
		}
		if freed != 120 {
			t.Fatalf("total freed=%d want 120", freed)
		}
	})

	t.Run("empty_backing_trigger_aligned", func(t *testing.T) {
		var s txnKeyVerShard
		s.keyVersTbl.slots = make([]txnKeyVerSlot, txnKeyVerShardMaxEntries*8)
		s.resetEmptyKeyVerBackingLocked()
		if len(s.keyVersTbl.slots) != txnKeyVerShardMaxEntries*8 {
			t.Fatalf("expected backing at exact limit retained, got %d", len(s.keyVersTbl.slots))
		}
		s.keyVersTbl.slots = make([]txnKeyVerSlot, txnKeyVerShardMaxEntries*8*2)
		s.resetEmptyKeyVerBackingLocked()
		if s.keyVersTbl.slots != nil {
			t.Fatalf("expected backing above txnKeyVerShardMaxEntries*8 dropped, got %d", len(s.keyVersTbl.slots))
		}
	})
}
