package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/maphash"
	"math/bits"
	"sync"
	"testing"
	"time"
	"unsafe"
)

func TestW37_TransactionSizeGuard(t *testing.T) {
	if got := unsafe.Sizeof(Transaction{}); got > 296 {
		t.Fatalf("unsafe.Sizeof(Transaction{}) = %d, want <= 296", got)
	}
}

func TestW37_KeyShardAndHashParityAndHashTableMethods(t *testing.T) {
	cols := []string{"accounts", "orders", "w37_col"}
	keys := []string{
		"",
		"a",
		"k1",
		"00000000000000000000000000000001",  // 32B inline boundary
		"000000000000000000000000000000001", // 33B bigKey
		"very-long-document-key-for-w37-hash-parity-verification-0123456789",
	}

	for _, col := range cols {
		colHash := maphash.String(txnShardHashSeed, col)
		for _, docKey := range keys {
			wantShard := txnKeyShardIndex(col, docKey)
			wantHash := txnRebaseInFlightHash(col, docKey)
			gotShard, gotHash := txnKeyShardAndHash(colHash, docKey)
			if gotShard != wantShard {
				t.Fatalf("txnKeyShardAndHash(%q, %q) shard = %d, want %d", col, docKey, gotShard, wantShard)
			}
			if gotHash != wantHash {
				t.Fatalf("txnKeyShardAndHash(%q, %q) hash = %#x, want %#x", col, docKey, gotHash, wantHash)
			}
			if gotHash == 0 {
				t.Fatalf("txnKeyShardAndHash(%q, %q) returned zero hash", col, docKey)
			}
		}
	}

	// txnInFlightTable hash-threaded methods match non-hash variants and handle hash==0 fallback.
	var inFlight txnInFlightTable
	slots := make([]txnInFlightSlot, len(keys))
	for i, docKey := range keys {
		colHash := maphash.String(txnShardHashSeed, "accounts")
		_, h := txnKeyShardAndHash(colHash, docKey)
		if i%2 == 0 {
			inFlight.setHash(h, "accounts", docKey, &slots[i])
		} else {
			inFlight.set("accounts", docKey, &slots[i])
		}
		if got := inFlight.getHash(h, "accounts", docKey); got != &slots[i] {
			t.Fatalf("inFlight.getHash(%q) = %p, want %p", docKey, got, &slots[i])
		}
		if got := inFlight.getHash(0, "accounts", docKey); got != &slots[i] {
			t.Fatalf("inFlight.getHash(0, %q) = %p, want %p", docKey, got, &slots[i])
		}
		if got := inFlight.get("accounts", docKey); got != &slots[i] {
			t.Fatalf("inFlight.get(%q) = %p, want %p", docKey, got, &slots[i])
		}
	}
	if got := inFlight.len(); got != len(keys) {
		t.Fatalf("inFlight.len() = %d, want %d", got, len(keys))
	}
	for i, docKey := range keys {
		colHash := maphash.String(txnShardHashSeed, "accounts")
		_, h := txnKeyShardAndHash(colHash, docKey)
		if i == 0 {
			inFlight.delHash(0, "accounts", docKey)
		} else if i%2 == 0 {
			inFlight.delHash(h, "accounts", docKey)
		} else {
			inFlight.del("accounts", docKey)
		}
		if got := inFlight.getHash(h, "accounts", docKey); got != nil {
			t.Fatalf("inFlight.getHash(%q) after delete = %p, want nil", docKey, got)
		}
	}
	if got := inFlight.len(); got != 0 {
		t.Fatalf("inFlight.len() after delete all = %d, want 0", got)
	}

	// txnRebaseInFlightTable hash-threaded methods preserve refcounts and release properly.
	var rebaseInFlight txnRebaseInFlightTable
	colHash := maphash.String(txnShardHashSeed, "orders")
	for _, docKey := range keys {
		_, h := txnKeyShardAndHash(colHash, docKey)
		if existed := rebaseInFlight.incOrInsertHash(h, "orders", docKey); existed {
			t.Fatalf("first incOrInsertHash(%q) reported existing", docKey)
		}
		if existed := rebaseInFlight.incOrInsertHash(0, "orders", docKey); !existed {
			t.Fatalf("second incOrInsertHash(0, %q) did not report existing", docKey)
		}
		entry := rebaseInFlight.getHash(h, "orders", docKey)
		if entry == nil || entry.refs != 2 {
			t.Fatalf("rebaseInFlight.getHash(%q) = %+v, want refs=2", docKey, entry)
		}
		if got := rebaseInFlight.get("orders", docKey); got != entry {
			t.Fatalf("rebaseInFlight.get(%q) mismatch", docKey)
		}
	}
	for i, docKey := range keys {
		_, h := txnKeyShardAndHash(colHash, docKey)
		if e := rebaseInFlight.decOrDeleteHash(h, "orders", docKey); e != nil {
			t.Fatalf("first decOrDeleteHash(%q) unexpectedly released entry", docKey)
		}
		var released *txnRebaseInFlightEntry
		if i%2 == 0 {
			released = rebaseInFlight.decOrDeleteHash(0, "orders", docKey)
		} else {
			released = rebaseInFlight.decOrDelete("orders", docKey)
		}
		if released == nil {
			t.Fatalf("second decOrDelete(%q) did not release entry", docKey)
		}
		releaseTxnRebaseInFlightEntry(released)
		if got := rebaseInFlight.getHash(h, "orders", docKey); got != nil {
			t.Fatalf("rebaseInFlight.getHash(%q) after delete = %p, want nil", docKey, got)
		}
	}
	if got := rebaseInFlight.len(); got != 0 {
		t.Fatalf("rebaseInFlight.len() after delete all = %d, want 0", got)
	}
}

func TestW37_FastRebaseOwnedPooledHandoffAndZeroSteadyStateAllocs(t *testing.T) {
	const numKeys = 256
	baseKeys := make([]txnKeyID, numKeys)
	for i := range baseKeys {
		baseKeys[i] = txnKeyID{
			collection: "accounts",
			docID:      fmt.Sprintf("w37-fast-%04d", i),
		}
	}
	missing := txnKeyID{collection: "accounts", docID: "w37-fast-missing"}

	tbl := &txnRowLockTable{}
	tx := &Transaction{}
	stripe := uint8(txnActiveShardIndex(tx))

	// Exercise inline path (<= 8 keys) via non-owned tryEnterFastRebaseCommit.
	if !tbl.tryEnterFastRebaseCommit(stripe, tx, baseKeys[:8]) {
		t.Fatal("tryEnterFastRebaseCommit(8 keys) failed")
	}
	for _, k := range baseKeys[:8] {
		if !tbl.hasFastRebaseKeyConflict(k) {
			t.Fatalf("expected inline conflict for %+v", k)
		}
	}
	if tbl.hasFastRebaseKeyConflict(baseKeys[8]) {
		t.Fatal("unexpected inline conflict for key[8]")
	}
	tbl.leaveFastRebaseCommit(stripe, tx)
	if tbl.anyFastRebaseCommitActive() {
		t.Fatal("inline fast rebase stripe leaked active entry")
	}

	// Warm both stripe entry slice and globalTxnKeyIDSlicePool, then assert 0 allocs/op.
	warm := func() {
		owned := globalTxnKeyIDSlicePool.get(numKeys)
		owned = append(owned, baseKeys...)
		if !tbl.tryEnterFastRebaseCommitOwned(stripe, tx, owned, owned) {
			globalTxnKeyIDSlicePool.put(owned)
			t.Fatal("tryEnterFastRebaseCommitOwned failed")
		}
		if !tbl.hasFastRebaseKeyConflict(baseKeys[0]) ||
			!tbl.hasFastRebaseKeyConflict(baseKeys[numKeys/2]) ||
			!tbl.hasFastRebaseKeyConflict(baseKeys[numKeys-1]) {
			tbl.leaveFastRebaseCommit(stripe, tx)
			t.Fatal("expected owned pooled conflict for boundary keys")
		}
		if tbl.hasFastRebaseKeyConflict(missing) {
			tbl.leaveFastRebaseCommit(stripe, tx)
			t.Fatal("unexpected conflict for missing key")
		}
		tbl.leaveFastRebaseCommit(stripe, tx)
	}
	warm()

	// Verify fence rejection returns false without taking ownership.
	tbl.nonRebaseHolders.Add(1)
	rejectedOwned := globalTxnKeyIDSlicePool.get(numKeys)
	rejectedOwned = append(rejectedOwned, baseKeys...)
	if tbl.tryEnterFastRebaseCommitOwned(stripe, tx, rejectedOwned, rejectedOwned) {
		tbl.leaveFastRebaseCommit(stripe, tx)
		tbl.nonRebaseHolders.Add(-1)
		t.Fatal("expected fence rejection")
	}
	globalTxnKeyIDSlicePool.put(rejectedOwned)
	tbl.nonRebaseHolders.Add(-1)

	allocs := testing.AllocsPerRun(50, warm)
	if allocs != 0 {
		t.Fatalf("steady-state >200-key owned pooled enter/check/leave allocs = %v, want 0", allocs)
	}
	if tbl.anyFastRebaseCommitActive() {
		t.Fatal("owned pooled fast rebase stripe leaked active entry")
	}

	// Concurrent enter/check/leave stress under -race.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			gtx := &Transaction{}
			gs := uint8(txnActiveShardIndex(gtx))
			for iter := 0; iter < 25; iter++ {
				owned := globalTxnKeyIDSlicePool.get(numKeys)
				owned = append(owned, baseKeys...)
				if !tbl.tryEnterFastRebaseCommitOwned(gs, gtx, owned, owned) {
					globalTxnKeyIDSlicePool.put(owned)
					continue
				}
				_ = tbl.hasFastRebaseKeyConflict(baseKeys[(id+iter)%numKeys])
				tbl.leaveFastRebaseCommit(gs, gtx)
			}
		}(g)
	}
	wg.Wait()
	if tbl.anyFastRebaseCommitActive() {
		t.Fatal("concurrent owned pooled fast rebase stripes leaked active entry")
	}
}

func TestW37_FastRebaseRollbackToSavepointReleasesLockBeforeRestore(t *testing.T) {
	mgr, col := w22_3_openNativeManager(t, "accounts")
	const numKeys = 16 // > inline [8] to force ownedPooled slice handoff
	ids := make([][]byte, numKeys)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("w37-arena-%04d", i))
		if _, err := col.Insert(ids[i], []byte(`{"balance":100}`)); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Abort()
	if err := tx.Savepoint("sp0"); err != nil {
		t.Fatalf("savepoint: %v", err)
	}
	noop := func(i int, cur []byte) ([]byte, bool, error) {
		return cur, false, nil
	}
	if _, err := tx.StageReadCommittedRebaseBatchIndexed("accounts", ids, noop, noop, nil); err != nil {
		t.Fatalf("stage batch: %v", err)
	}

	tx.mu.Lock()
	if err := tx.acquireRebaseLocksForCommitLockedWithMode(context.Background(), false, true); err != nil {
		tx.mu.Unlock()
		t.Fatalf("acquire fast epoch: %v", err)
	}
	if !tx.fastRebaseCommitLock {
		tx.mu.Unlock()
		t.Fatal("expected fastRebaseCommitLock to be acquired")
	}
	tbl := tx.getRowLockTable()
	tx.mu.Unlock()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		probes := make([]txnKeyID, len(ids))
		for i, id := range ids {
			probes[i] = txnKeyID{collection: "accounts", docID: string(id)}
		}
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
				_ = tbl.hasFastRebaseKeyConflict(probes[i%len(probes)])
			}
		}
	}()
	time.Sleep(5 * time.Millisecond)
	if err := tx.RollbackToSavepoint("sp0"); err != nil {
		close(stop)
		wg.Wait()
		t.Fatalf("rollback: %v", err)
	}
	close(stop)
	wg.Wait()

	tx.mu.Lock()
	stillHeld := tx.fastRebaseCommitLock
	tx.mu.Unlock()
	if stillHeld {
		t.Fatal("expected RollbackToSavepoint to release fastRebaseCommitLock before restoring staged arena")
	}
	if tbl.anyFastRebaseCommitActive() {
		t.Fatal("leaked active fast rebase stripe after RollbackToSavepoint")
	}
}

func TestW37_StaggerStep1Attempt0AndRetryCanonicalOrder(t *testing.T) {
	// Verify rotation visits every bit of shardMask exactly once starting at startShard.
	masks := []uint64{
		0b1,
		uint64(1) << 63,
		(uint64(1) << 0) | (uint64(1) << 17) | (uint64(1) << 63),
		^uint64(0),
	}
	for _, mask := range masks {
		for startShard := 0; startShard < txnKeyVerShards; startShard++ {
			var seen uint64
			count := 0
			first := -1
			for rot := bits.RotateLeft64(mask, -startShard); rot != 0; rot &= rot - 1 {
				idx := (startShard + bits.TrailingZeros64(rot)) & (txnKeyVerShards - 1)
				if first < 0 {
					first = idx
				}
				bit := uint64(1) << uint(idx)
				if seen&bit != 0 {
					t.Fatalf("duplicate shard %d for mask=%#x start=%d", idx, mask, startShard)
				}
				seen |= bit
				count++
			}
			if seen != mask || count != bits.OnesCount64(mask) {
				t.Fatalf("rotation mismatch for mask=%#x start=%d: seen=%#x count=%d", mask, startShard, seen, count)
			}
			if mask&(uint64(1)<<uint(startShard)) != 0 && first != startShard {
				t.Fatalf("expected first shard %d when set in mask=%#x, got %d", startShard, mask, first)
			}
		}
	}

	// Verify live mixed ordinary-write + rebase commits across opposite shards converge with no livelock.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	mgr, col := w22_3_openNativeManager(t, "w37_stagger")
	keys := w29PickDistinctShardKeys(t, "w37_stagger", 8)
	for _, k := range keys {
		if _, err := col.Insert([]byte(k), []byte(`{"n":0}`)); err != nil {
			t.Fatalf("seed Insert(%s): %v", k, err)
		}
	}

	incFn := func(live []byte) ([]byte, bool, error) {
		var m map[string]any
		if err := json.Unmarshal(live, &m); err != nil {
			return nil, false, err
		}
		m["n"] = int(m["n"].(float64)) + 1
		out, err := json.Marshal(m)
		return out, true, err
	}

	const workers = 4
	const iters = 15
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				k1 := keys[(id+i)%len(keys)]
				k2 := keys[(len(keys) - 1 - (id+i)%len(keys))]
				for {
					tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
					if err != nil {
						errs <- err
						return
					}
					if matched, changed, err := tx.StageReadCommittedRebase("w37_stagger", []byte(k1), incFn); err != nil || !matched || !changed {
						_ = tx.Abort()
						errs <- fmt.Errorf("stage k1: matched=%v changed=%v err=%w", matched, changed, err)
						return
					}
					if id%2 == 0 {
						if matched, changed, err := tx.StageReadCommittedRebase("w37_stagger", []byte(k2), incFn); err != nil || !matched || !changed {
							_ = tx.Abort()
							errs <- fmt.Errorf("stage k2: matched=%v changed=%v err=%w", matched, changed, err)
							return
						}
					} else {
						if matched, changed, err := tx.Update("w37_stagger", []byte(k2), incFn); err != nil || !matched || !changed {
							_ = tx.Abort()
							if errors.Is(err, ErrTxnConflict) {
								continue
							}
							errs <- fmt.Errorf("update k2: matched=%v changed=%v err=%w", matched, changed, err)
							return
						}
					}
					if err := tx.Commit(ctx); err != nil {
						_ = tx.Abort()
						if errors.Is(err, ErrTxnConflict) {
							continue
						}
						errs <- err
						return
					}
					break
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent stagger/rebase commit failed: %v", err)
		}
	}

	total := 0
	for _, k := range keys {
		doc, err := col.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%s): %v", k, err)
		}
		var m map[string]any
		if err := json.Unmarshal(doc, &m); err != nil {
			t.Fatalf("Unmarshal(%s): %v", k, err)
		}
		total += int(m["n"].(float64))
	}
	wantTotal := workers * iters * 2
	if total != wantTotal {
		t.Fatalf("sum(n) = %d, want %d", total, wantTotal)
	}
}

func TestW37_StaggerStep1FalseOnRebaseWaitChRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	const colName = "w37_stagger_retry"
	mgr, col := w22_3_openNativeManager(t, colName)
	key := []byte("w37-retry-key-1")
	if _, err := col.Insert(key, []byte(`{"n":0}`)); err != nil {
		t.Fatalf("seed Insert: %v", err)
	}

	incFn := func(live []byte) ([]byte, bool, error) {
		return []byte(`{"n":1}`), true, nil
	}
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Abort()
	if matched, changed, err := tx.StageReadCommittedRebase(colName, key, incFn); err != nil || !matched || !changed {
		t.Fatalf("stage rebase: matched=%v changed=%v err=%v", matched, changed, err)
	}

	// Inject an in-flight ordinary-write slot on key's shard so attempt 0 takes
	// the rebaseWaitCh -> attempt--; continue retry branch deterministically.
	cs := getTxnCommitState(mgr)
	shardIdx := txnKeyShardIndex(colName, string(key))
	s := &cs.shards[shardIdx]
	blocker := &txnInFlightSlot{}
	s.mu.Lock()
	s.inFlight.set(colName, string(key), blocker)
	cs.markShardDirty(shardIdx)
	cs.inFlightCount.Add(1)
	s.mu.Unlock()

	var (
		mu        sync.Mutex
		seen      []bool
		blockerWG sync.WaitGroup
	)
	defer blockerWG.Wait()
	tx.mu.Lock()
	tx.ensureColdLocked().testOnStep1Stagger = func(stagger bool) {
		mu.Lock()
		seen = append(seen, stagger)
		callNum := len(seen)
		mu.Unlock()
		if callNum == 1 {
			// Wait until Step 1 observes the blocker and registers its wait
			// channel before removing and closing it, eliminating timing flakes.
			blockerWG.Add(1)
			go func() {
				defer blockerWG.Done()
				deadline := time.Now().Add(2 * time.Second)
				for !blocker.hasWaitCh() && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				s.mu.Lock()
				s.inFlight.del(colName, string(key))
				s.mu.Unlock()
				cs.inFlightCount.Add(-1)
				blocker.close()
			}()
		}
	}
	tx.mu.Unlock()

	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	mu.Lock()
	got := append([]bool(nil), seen...)
	mu.Unlock()
	if len(got) != 2 || !got[0] || got[1] {
		t.Fatalf("Step 1 stagger sequence = %v, want [true false] (must fall back to canonical order on rebaseWaitCh retry)", got)
	}
}

func TestW37_SetLastReadCommittedRebaseBatchConcurrentCommitIntoFn(t *testing.T) {
	// nil tx and nil fn must be safe no-ops.
	var nilTx *Transaction
	nilTx.SetLastReadCommittedRebaseBatchConcurrentCommitIntoFn("accounts", nil)

	mgr, col := w22_3_openNativeManager(t, "accounts")
	id1 := []byte("w37-into-1")
	id2 := []byte("w37-into-2")
	for _, id := range [][]byte{id1, id2} {
		if _, err := col.Insert(id, []byte(`{"balance":10}`)); err != nil {
			t.Fatalf("insert %s: %v", id, err)
		}
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Abort()

	tx.SetLastReadCommittedRebaseBatchConcurrentCommitIntoFn("accounts", nil)

	noop := func(i int, cur []byte) ([]byte, bool, error) {
		return cur, false, nil
	}
	if _, err := tx.StageReadCommittedRebaseBatchIndexed("accounts", [][]byte{id1}, noop, noop, nil); err != nil {
		t.Fatalf("stage batch 1: %v", err)
	}
	into1 := func(idx int, cur, dst []byte) ([]byte, bool, bool, error) {
		out := append(dst[:0], cur...)
		out = append(out, '1')
		return out, true, true, nil
	}
	tx.SetLastReadCommittedRebaseBatchConcurrentCommitIntoFn("accounts", into1)

	tx.mu.Lock()
	st := tx.lookupColLocked("accounts")
	if st == nil || st.lastRebaseBatch == nil || st.lastRebaseBatch.concurrentCommitIntoFn == nil {
		tx.mu.Unlock()
		t.Fatal("expected concurrentCommitIntoFn to be registered on batch 1")
	}
	h1 := st.lastRebaseBatch
	tx.mu.Unlock()

	var dst [16]byte
	got, changed, handled, err := h1.concurrentCommitIntoFn(0, []byte("x"), dst[:0])
	if err != nil || !changed || !handled || !bytes.Equal(got, []byte("x1")) {
		t.Fatalf("batch 1 callback got=(%q,%v,%v,%v), want (\"x1\",true,true,nil)", got, changed, handled, err)
	}

	// Staging a second batch replaces st.lastRebaseBatch and leaves batch 1 untouched.
	if err := tx.Savepoint("sp1"); err != nil {
		t.Fatalf("savepoint: %v", err)
	}
	if _, err := tx.StageReadCommittedRebaseBatchIndexed("accounts", [][]byte{id2}, noop, noop, nil); err != nil {
		t.Fatalf("stage batch 2: %v", err)
	}
	tx.mu.Lock()
	h2 := tx.lookupColLocked("accounts").lastRebaseBatch
	tx.mu.Unlock()
	if h2 == nil || h2 == h1 {
		t.Fatalf("expected distinct lastRebaseBatch for batch 2 (h1=%p h2=%p)", h1, h2)
	}
	if h2.concurrentCommitIntoFn != nil {
		t.Fatal("expected batch 2 concurrentCommitIntoFn to start nil")
	}

	into2 := func(idx int, cur, dst []byte) ([]byte, bool, bool, error) {
		out := append(dst[:0], cur...)
		out = append(out, '2')
		return out, true, true, nil
	}
	tx.SetLastReadCommittedRebaseBatchConcurrentCommitIntoFn("accounts", into2)
	var dst2 [16]byte
	got1, _, _, _ := h1.concurrentCommitIntoFn(0, []byte("a"), dst[:0])
	got2, _, _, _ := h2.concurrentCommitIntoFn(0, []byte("a"), dst2[:0])
	if !bytes.Equal(got1, []byte("a1")) || !bytes.Equal(got2, []byte("a2")) {
		t.Fatalf("callback mismatch: got1=%q got2=%q", got1, got2)
	}

	// Rollback clears st.lastRebaseBatch.
	if err := tx.RollbackToSavepoint("sp1"); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	tx.mu.Lock()
	afterRollback := tx.lookupColLocked("accounts").lastRebaseBatch
	tx.mu.Unlock()
	if afterRollback != nil {
		t.Fatalf("expected lastRebaseBatch == nil after RollbackToSavepoint, got %p", afterRollback)
	}
}

func TestW37_CloseReleasesFastRebaseEntryBeforePoolingArena(t *testing.T) {
	mgr, col := w22_3_openNativeManager(t, "accounts")
	key := []byte("w37-close-arena-key")
	if _, err := col.Insert(key, []byte(`{"balance":10}`)); err != nil {
		t.Fatalf("insert: %v", err)
	}
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, _, err := tx.StageReadCommittedRebase("accounts", key, func(live []byte) ([]byte, bool, error) {
		return []byte(`{"balance":11}`), true, nil
	}); err != nil {
		t.Fatalf("stage rebase: %v", err)
	}
	// Simulate fast-rebase entry held when Abort/close runs.
	tx.mu.Lock()
	tbl := tx.getRowLockTable()
	stripe := uint8(txnActiveShardIndex(tx))
	st := tx.lookupColLocked("accounts")
	var borrowedKey string
	st.staged.forEachWrite(func(k string, _ txnStagedWrite) bool {
		borrowedKey = k
		return false
	})
	if !tbl.tryEnterFastRebaseCommitOwned(stripe, tx, []txnKeyID{{collection: "accounts", docID: borrowedKey}}, nil) {
		tx.mu.Unlock()
		t.Fatal("expected tryEnterFastRebaseCommitOwned to succeed")
	}
	tx.fastRebaseCommitLock = true
	tx.fastRebaseCommitStripe = stripe
	if _, err := tx.closeLockedWithCleanups(false, nil); err != nil {
		tx.mu.Unlock()
		t.Fatalf("closeLockedWithCleanups: %v", err)
	}
	stillHeld := tx.fastRebaseCommitLock
	tx.mu.Unlock()
	if stillHeld {
		t.Fatal("expected closeLockedWithCleanups to release fastRebaseCommitLock")
	}
	// Verify no entry remains registered under the stripe mutex.
	if tbl.hasFastRebaseKeyConflict(txnKeyID{collection: "accounts", docID: borrowedKey}) {
		t.Fatal("expected fast-rebase commit entry to be removed before collection state pooling")
	}
}

func TestW37_OrdinaryWriteUsesCanonicalStep1Order(t *testing.T) {
	ctx := context.Background()
	mgr, col := w22_3_openNativeManager(t, "accounts")
	k1 := []byte("w37-ord-k1")
	k2 := []byte("w37-ord-k2")
	for _, k := range [][]byte{k1, k2} {
		if _, err := col.Insert(k, []byte(`{"n":0}`)); err != nil {
			t.Fatalf("insert %s: %v", k, err)
		}
	}
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Abort()
	if matched, changed, err := tx.Update("accounts", k1, func([]byte) ([]byte, bool, error) {
		return []byte(`{"n":1}`), true, nil
	}); err != nil || !matched || !changed {
		t.Fatalf("update k1: matched=%v changed=%v err=%v", matched, changed, err)
	}
	if matched, changed, err := tx.Update("accounts", k2, func([]byte) ([]byte, bool, error) {
		return []byte(`{"n":2}`), true, nil
	}); err != nil || !matched || !changed {
		t.Fatalf("update k2: matched=%v changed=%v err=%v", matched, changed, err)
	}
	var seen []bool
	tx.mu.Lock()
	tx.ensureColdLocked().testOnStep1Stagger = func(stagger bool) {
		seen = append(seen, stagger)
	}
	tx.mu.Unlock()
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if len(seen) != 1 || seen[0] {
		t.Fatalf("ordinary write Step 1 stagger = %v, want [false]", seen)
	}
}
