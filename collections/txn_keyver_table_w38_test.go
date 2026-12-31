package collections

import (
	"fmt"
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
