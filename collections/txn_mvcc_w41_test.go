package collections

import (
	"sync"
	"testing"
)

func TestW41_4_HasAnyExclusiveRowLock(t *testing.T) {
	var nilTx *Transaction
	if nilTx.HasAnyExclusiveRowLock("c", [][]byte{[]byte("k1")}) {
		t.Fatal("expected false on nil tx")
	}

	tx := &Transaction{}
	if tx.HasAnyExclusiveRowLock("c", nil) {
		t.Fatal("expected false on nil ids")
	}
	if tx.HasAnyExclusiveRowLock("c", [][]byte{}) {
		t.Fatal("expected false on empty ids")
	}
	if tx.HasAnyExclusiveRowLock("c", [][]byte{[]byte("k1")}) {
		t.Fatal("expected false on empty rowLocks")
	}

	tx.rowLocks = map[txnKeyID]RowLockMode{
		{collection: "c", docID: "share"}: RowLockModeShare,
		{collection: "c", docID: ""}:      RowLockModeUpdate,
		{collection: "other", docID: "x"}: RowLockModeUpdate,
	}
	if tx.HasAnyExclusiveRowLock("c", [][]byte{nil, {}, []byte("missing"), []byte("share"), []byte("x")}) {
		t.Fatal("expected false for empty ids, missing, shared-only, and other collection")
	}

	tx.rowLocks[txnKeyID{collection: "c", docID: "upd"}] = RowLockModeUpdate
	if !tx.HasAnyExclusiveRowLock("c", [][]byte{nil, []byte("share"), []byte("upd")}) {
		t.Fatal("expected true for RowLockModeUpdate")
	}

	delete(tx.rowLocks, txnKeyID{collection: "c", docID: "upd"})
	tx.rowLocks[txnKeyID{collection: "c", docID: "nku"}] = RowLockModeNoKeyUpdate
	if !tx.HasAnyExclusiveRowLock("c", [][]byte{[]byte("share"), []byte("nku")}) {
		t.Fatal("expected true for RowLockModeNoKeyUpdate")
	}

	// Concurrent reads while another goroutine holds/mutates rowLocks under tx.mu.
	var wg sync.WaitGroup
	ids := [][]byte{[]byte("share"), []byte("nku"), []byte("missing"), {}}
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				_ = tx.HasAnyExclusiveRowLock("c", ids)
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 200 {
			tx.mu.Lock()
			if i%2 == 0 {
				tx.rowLocks[txnKeyID{collection: "c", docID: "tmp"}] = RowLockModeUpdate
			} else {
				delete(tx.rowLocks, txnKeyID{collection: "c", docID: "tmp"})
			}
			tx.mu.Unlock()
		}
	}()
	wg.Wait()
}

func TestTxnNativeCommitPrepResetHookStateOversizedDrop(t *testing.T) {
	// 1. Oversized slices are dropped to nil without panicking or clearing dead backing arrays.
	overCap := txnNativeCommitPrepPoolMaxCap + 16
	overReserved := make([]txnKeyID, 2, txnKeyIDSlicePoolMaxCap+1)
	overReserved[0] = txnKeyID{collection: "c", docID: "r0"}
	overRebase := make([]txnKeyID, 2, txnKeyIDSlicePoolMaxCap+1)
	overRebase[0] = txnKeyID{collection: "c", docID: "b0"}
	overShardRaw := make([]txnShardKeyOp, 1, overCap)
	overShardRaw[0] = txnShardKeyOp{colName: "c", docKey: "sr0"}
	overShard := make([]txnShardKeyOp, 1, overCap)
	overShard[0] = txnShardKeyOp{colName: "c", docKey: "s0"}
	overPending := make([]txnPendingLiveReadItem, 1, overCap)
	overPending[0] = txnPendingLiveReadItem{docKey: "p0", docID: []byte("p0")}
	overWave := make([]nativeWaveRebaseEntry, 1, overCap)
	overWave[0] = nativeWaveRebaseEntry{key: []byte("w0")}

	p := &txnNativeCommitPrep{
		hookReservedKeys: overReserved,
		hookRebaseKeys:   overRebase,
		hookShardOpsRaw:  overShardRaw,
		hookShardOps:     overShard,
		pendingLiveItems: overPending,
		hookWaveRebase:   overWave,
	}
	p.resetHookState()

	if p.hookReservedKeys != nil || p.hookRebaseKeys != nil ||
		p.hookShardOpsRaw != nil || p.hookShardOps != nil ||
		p.pendingLiveItems != nil || p.hookWaveRebase != nil {
		t.Fatal("expected all oversized hook slices dropped to nil")
	}
	// Verify redundant clear was skipped for dead dropped slices.
	if overReserved[0].docID != "r0" || overRebase[0].docID != "b0" {
		t.Fatal("expected oversized/non-pooled hookReservedKeys/hookRebaseKeys untouched")
	}
	if overShardRaw[0].docKey != "sr0" || overShard[0].docKey != "s0" ||
		overPending[0].docKey != "p0" || string(overWave[0].key) != "w0" {
		t.Fatal("expected oversized dropped slices not cleared before GC")
	}

	// 2. Non-pooled small hookReservedKeys/hookRebaseKeys skip clear too.
	smallCap := txnKeyIDSlicePoolMinCap - 1
	if smallCap >= 1 {
		smallReserved := make([]txnKeyID, 1, smallCap)
		smallReserved[0] = txnKeyID{collection: "c", docID: "sr"}
		smallRebase := make([]txnKeyID, 1, smallCap)
		smallRebase[0] = txnKeyID{collection: "c", docID: "sb"}
		p2 := &txnNativeCommitPrep{
			hookReservedKeys: smallReserved,
			hookRebaseKeys:   smallRebase,
		}
		p2.resetHookState()
		if smallReserved[0].docID != "sr" || smallRebase[0].docID != "sb" {
			t.Fatal("expected below-minCap non-pooled key slices untouched")
		}
	}

	// 3. Retained pooled slices MUST still be cleared before reuse.
	keptRaw := make([]txnShardKeyOp, 1, 8)
	keptRaw[0] = txnShardKeyOp{colName: "c", docKey: "kr"}
	keptOps := make([]txnShardKeyOp, 1, 8)
	keptOps[0] = txnShardKeyOp{colName: "c", docKey: "ko"}
	keptPending := make([]txnPendingLiveReadItem, 1, 8)
	keptPending[0] = txnPendingLiveReadItem{docKey: "kp", docID: []byte("kp")}
	keptWave := make([]nativeWaveRebaseEntry, 1, 8)
	keptWave[0] = nativeWaveRebaseEntry{key: []byte("kw")}

	p3 := &txnNativeCommitPrep{
		hookShardOpsRaw:  keptRaw,
		hookShardOps:     keptOps,
		pendingLiveItems: keptPending,
		hookWaveRebase:   keptWave,
	}
	p3.resetHookState()

	if p3.hookShardOpsRaw == nil || len(p3.hookShardOpsRaw) != 0 ||
		p3.hookShardOps == nil || len(p3.hookShardOps) != 0 ||
		p3.pendingLiveItems == nil || len(p3.pendingLiveItems) != 0 ||
		p3.hookWaveRebase == nil || len(p3.hookWaveRebase) != 0 {
		t.Fatal("expected retained pooled slices kept with len=0")
	}
	if keptRaw[0].docKey != "" || keptOps[0].docKey != "" ||
		keptPending[0].docKey != "" || keptPending[0].docID != nil || keptWave[0].key != nil {
		t.Fatal("expected retained pooled slices cleared to zero values")
	}
}
