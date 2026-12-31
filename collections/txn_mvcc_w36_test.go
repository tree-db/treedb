package collections

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"
)

func TestW36_TransactionSizeGuard(t *testing.T) {
	if got := unsafe.Sizeof(Transaction{}); got > 296 {
		t.Fatalf("unsafe.Sizeof(Transaction{}) = %d, want <= 296", got)
	}
}

func TestW36_InFlightTablesCollisionBackwardShiftAndKeys(t *testing.T) {
	t.Run("WrapAroundBackwardShift_InFlightAndRebase", func(t *testing.T) {
		const (
			col      = "w36_col"
			tableCap = 64
			mask     = uint64(tableCap - 1)
		)
		findKeysWithIdeal := func(want uint64, n int, salt string) []string {
			out := make([]string, 0, n)
			for i := 0; len(out) < n; i++ {
				cand := fmt.Sprintf("w36-%s-%d", salt, i)
				if txnRebaseInFlightHash(col, cand)&mask == want {
					out = append(out, cand)
				}
			}
			return out
		}
		// Build a real wrap-around cluster on the 64-slot table:
		//   slot 62: ideal 62 (k62)
		//   slot 63: ideal 62 (k63, displaced +1)
		//   slot 0:  ideal 0  (k0, at ideal — MUST NOT shift into 63)
		//   slot 1:  ideal 63 (k1, displaced +2 across slot 0!)
		pair62 := findKeysWithIdeal(62, 2, "62")
		k62, k63 := pair62[0], pair62[1]
		k0 := findKeysWithIdeal(0, 1, "0")[0]
		k1 := findKeysWithIdeal(63, 1, "63")[0]

		var it txnInFlightTable
		var rt txnRebaseInFlightTable
		s62 := &txnInFlightSlot{}
		s63 := &txnInFlightSlot{}
		s0 := &txnInFlightSlot{}
		s1 := &txnInFlightSlot{}

		it.set(col, k62, s62)
		it.set(col, k63, s63)
		it.set(col, k0, s0)
		it.set(col, k1, s1)
		rt.incOrInsert(col, k62)
		rt.incOrInsert(col, k63)
		rt.incOrInsert(col, k0)
		rt.incOrInsert(col, k1)

		if len(it.slots) != tableCap || len(rt.slots) != tableCap {
			t.Fatalf("unexpected table cap: it=%d rt=%d want %d", len(it.slots), len(rt.slots), tableCap)
		}
		if it.slots[62].slot != s62 || it.slots[63].slot != s63 || it.slots[0].slot != s0 || it.slots[1].slot != s1 {
			t.Fatalf("unexpected initial wrap-around layout: 62=%p 63=%p 0=%p 1=%p", it.slots[62].slot, it.slots[63].slot, it.slots[0].slot, it.slots[1].slot)
		}

		// Delete via the REAL production del / decOrDelete methods!
		it.del(col, k62)
		popped := rt.decOrDelete(col, k62)
		if popped == nil {
			t.Fatal("decOrDelete(k62) returned nil")
		}
		releaseTxnRebaseInFlightEntry(popped)

		// Expected layout: slot 62=k63, slot 63=k1 (jumped past k0!), slot 0=k0, slot 1=zero.
		if it.slots[62].slot != s63 {
			t.Fatalf("it slot 62 = %p, want k63 (%p)", it.slots[62].slot, s63)
		}
		if it.slots[63].slot != s1 {
			t.Fatalf("it slot 63 = %p, want k1 (%p)", it.slots[63].slot, s1)
		}
		if it.slots[0].slot != s0 {
			t.Fatalf("it slot 0 = %p, want k0 (%p)", it.slots[0].slot, s0)
		}
		if it.slots[1] != (txnInFlightSlotEntry{}) {
			t.Fatalf("it vacated slot 1 not zeroed: %+v", it.slots[1])
		}
		if rt.slots[1] != (txnRebaseInFlightSlot{}) {
			t.Fatalf("rt vacated slot 1 not zeroed: %+v", rt.slots[1])
		}
		if it.get(col, k62) != nil || it.get(col, k63) != s63 || it.get(col, k0) != s0 || it.get(col, k1) != s1 {
			t.Fatal("it probe chain broken after wrap-around backward-shift delete")
		}
		if rt.get(col, k62) != nil || rt.get(col, k63) == nil || rt.get(col, k0) == nil || rt.get(col, k1) == nil {
			t.Fatal("rt probe chain broken after wrap-around backward-shift delete")
		}
		if it.len() != 3 || rt.len() != 3 {
			t.Fatalf("counts = it:%d rt:%d, want 3/3", it.len(), rt.len())
		}
		for _, k := range []string{k63, k0, k1} {
			if e := rt.decOrDelete(col, k); e != nil {
				releaseTxnRebaseInFlightEntry(e)
			}
		}
	})

	t.Run("SmallAndBigKeysIsolatedAndZeroedOnDelete", func(t *testing.T) {
		var it txnInFlightTable
		var rt txnRebaseInFlightTable

		keys := []string{
			"",
			"a",
			strings.Repeat("s", 32),  // exact smallKey boundary
			strings.Repeat("b", 33),  // smallest bigKey
			strings.Repeat("L", 128), // larger bigKey
		}
		slots := make([]*txnInFlightSlot, len(keys))
		for i, want := range keys {
			slots[i] = &txnInFlightSlot{}
			buf := []byte(want)
			var transient string
			if len(buf) > 0 {
				transient = unsafeStringFromBytes(buf)
			}
			it.set("col", transient, slots[i])
			if existed := rt.incOrInsert("col", transient); existed {
				t.Fatalf("key len=%d unexpectedly existed in rebase table", len(want))
			}
			// Clobber caller buffer immediately.
			for j := range buf {
				buf[j] = 'X'
			}
		}

		// Verify lookup + refcount bump/dec.
		for i, want := range keys {
			if got := it.get("col", want); got != slots[i] {
				t.Fatalf("inFlight.get(len=%d) = %p, want %p", len(want), got, slots[i])
			}
			if got := it.get("other_col", want); got != nil {
				t.Fatalf("inFlight.get(other_col, len=%d) = %p, want nil", len(want), got)
			}
			if existed := rt.incOrInsert("col", want); !existed {
				t.Fatalf("second incOrInsert(len=%d) returned false", len(want))
			}
			if e := rt.get("col", want); e == nil || e.refs != 2 {
				t.Fatalf("rebase entry(len=%d) = %+v, want refs=2", len(want), e)
			}
			if popped := rt.decOrDelete("col", want); popped != nil {
				t.Fatalf("decOrDelete(refs 2->1, len=%d) unexpectedly returned entry", len(want))
			}
			if e := rt.get("col", want); e == nil || e.refs != 1 {
				t.Fatalf("rebase entry(len=%d) after dec = %+v, want refs=1", len(want), e)
			}
		}

		// Delete missing key is a no-op.
		it.del("col", "missing")
		if popped := rt.decOrDelete("col", "missing"); popped != nil {
			t.Fatal("decOrDelete(missing) returned non-nil")
		}

		// Delete all keys and confirm zeroing (no dangling colName/bigKey/pointers).
		for _, want := range keys {
			it.del("col", want)
			if got := it.get("col", want); got != nil {
				t.Fatalf("inFlight.get(len=%d) after del != nil", len(want))
			}
			popped := rt.decOrDelete("col", want)
			if popped == nil {
				t.Fatalf("decOrDelete(refs 1->0, len=%d) returned nil", len(want))
			}
			releaseTxnRebaseInFlightEntry(popped)
			if rt.get("col", want) != nil {
				t.Fatalf("rebase.get(len=%d) after del != nil", len(want))
			}
		}
		if it.len() != 0 || rt.len() != 0 {
			t.Fatalf("non-empty after deleting all keys: it=%d rt=%d", it.len(), rt.len())
		}
		for i := range it.slots {
			if it.slots[i] != (txnInFlightSlotEntry{}) {
				t.Fatalf("it.slots[%d] retained non-zero state after delete: %+v", i, it.slots[i])
			}
		}
		for i := range rt.slots {
			if rt.slots[i] != (txnRebaseInFlightSlot{}) {
				t.Fatalf("rt.slots[%d] retained non-zero state after delete: %+v", i, rt.slots[i])
			}
		}
	})

	t.Run("DifferentialFuzzWithCollisionsAndGrowth", func(t *testing.T) {
		rng := rand.New(rand.NewSource(3605))
		var it txnInFlightTable
		var rt txnRebaseInFlightTable
		refIT := make(map[txnKeyID]*txnInFlightSlot)
		refRT := make(map[txnKeyID]int)

		cols := []string{"c0", "c1", "c2"}
		pool := make([]txnKeyID, 200)
		for i := range pool {
			sz := 1 + rng.Intn(48)
			pool[i] = txnKeyID{
				collection: cols[rng.Intn(len(cols))],
				docID:      fmt.Sprintf("k%03d-%s", i, bytes.Repeat([]byte{'a' + byte(i%26)}, sz)),
			}
		}
		for step := 0; step < 5000; step++ {
			k := pool[rng.Intn(len(pool))]
			switch rng.Intn(5) {
			case 0, 1:
				sl := &txnInFlightSlot{}
				it.set(k.collection, k.docID, sl)
				refIT[k] = sl
				existed := rt.incOrInsert(k.collection, k.docID)
				wantExisted := refRT[k] > 0
				if existed != wantExisted {
					t.Fatalf("step %d: incOrInsert(%v) = %v, want %v", step, k, existed, wantExisted)
				}
				refRT[k]++
			case 2, 3:
				it.del(k.collection, k.docID)
				delete(refIT, k)
				popped := rt.decOrDelete(k.collection, k.docID)
				if refRT[k] > 0 {
					refRT[k]--
					if refRT[k] == 0 {
						delete(refRT, k)
						if popped == nil {
							t.Fatalf("step %d: expected popped entry for %v", step, k)
						}
						releaseTxnRebaseInFlightEntry(popped)
					} else if popped != nil {
						t.Fatalf("step %d: unexpected popped entry for %v with refs=%d", step, k, refRT[k])
					}
				} else if popped != nil {
					t.Fatalf("step %d: unexpected popped entry for absent %v", step, k)
				}
			case 4:
				if got, want := it.get(k.collection, k.docID), refIT[k]; got != want {
					t.Fatalf("step %d: it.get(%v) = %p, want %p", step, k, got, want)
				}
				e := rt.get(k.collection, k.docID)
				if refRT[k] == 0 {
					if e != nil {
						t.Fatalf("step %d: rt.get(%v) != nil, want nil", step, k)
					}
				} else if e == nil || e.refs != refRT[k] {
					t.Fatalf("step %d: rt.get(%v) = %+v, want refs=%d", step, k, e, refRT[k])
				}
			}
		}
		if it.len() != len(refIT) || rt.len() != len(refRT) {
			t.Fatalf("count mismatch: it=%d/%d rt=%d/%d", it.len(), len(refIT), rt.len(), len(refRT))
		}
		// Drain both tables cleanly and verify every slot is zeroed.
		for k := range refIT {
			it.del(k.collection, k.docID)
		}
		for k := range refRT {
			for refRT[k] > 0 {
				refRT[k]--
				if popped := rt.decOrDelete(k.collection, k.docID); popped != nil {
					releaseTxnRebaseInFlightEntry(popped)
				}
			}
		}
		if it.len() != 0 || rt.len() != 0 {
			t.Fatalf("tables not empty after drain: it=%d rt=%d", it.len(), rt.len())
		}
		for i := range it.slots {
			if it.slots[i] != (txnInFlightSlotEntry{}) {
				t.Fatalf("it.slots[%d] not zeroed after drain: %+v", i, it.slots[i])
			}
		}
		for i := range rt.slots {
			if rt.slots[i] != (txnRebaseInFlightSlot{}) {
				t.Fatalf("rt.slots[%d] not zeroed after drain: %+v", i, rt.slots[i])
			}
		}
	})

	t.Run("SameShardBucketDistribution", func(t *testing.T) {
		const col = "w36_dist"
		targetShard := txnKeyShardIndex(col, "seed-0")
		keys := make([]string, 0, 64)
		for i := 0; len(keys) < 64; i++ {
			cand := fmt.Sprintf("dist-key-%d", i)
			if txnKeyShardIndex(col, cand) == targetShard {
				keys = append(keys, cand)
			}
		}

		// With splitmix64 avalanching, 64 keys from one collection routed to the
		// same shard must spread across the 64 initial buckets (E[distinct]~40.6).
		buckets64 := make(map[uint64]struct{}, 64)
		for _, k := range keys {
			buckets64[txnRebaseInFlightHash(col, k)&63] = struct{}{}
		}
		if len(buckets64) < 24 {
			t.Fatalf("poor initial bucket spread for 64 same-shard keys: %d distinct buckets out of 64, want >= 24", len(buckets64))
		}

		// Also insert 38 keys (stays at initial cap 64) into both tables and
		// confirm low-bit diversity inside both populated slot arrays.
		var it txnInFlightTable
		var rt txnRebaseInFlightTable
		slot := &txnInFlightSlot{}
		for _, k := range keys[:38] {
			it.set(col, k, slot)
			rt.incOrInsert(col, k)
		}
		if len(it.slots) != 64 || len(rt.slots) != 64 {
			t.Fatalf("unexpected cap after 38 inserts: it=%d rt=%d want 64", len(it.slots), len(rt.slots))
		}
		itBuckets := make(map[uint64]struct{}, 38)
		rtBuckets := make(map[uint64]struct{}, 38)
		for i := range it.slots {
			if it.slots[i].slot != nil {
				itBuckets[it.slots[i].hash&63] = struct{}{}
			}
		}
		for i := range rt.slots {
			if rt.slots[i].entry != nil {
				rtBuckets[rt.slots[i].hash&63] = struct{}{}
			}
		}
		if len(itBuckets) < 18 || len(rtBuckets) < 18 {
			t.Fatalf("poor populated bucket spread for 38 same-shard keys: it=%d rt=%d want >= 18", len(itBuckets), len(rtBuckets))
		}
		for _, k := range keys[:38] {
			it.del(col, k)
			if popped := rt.decOrDelete(col, k); popped != nil {
				releaseTxnRebaseInFlightEntry(popped)
			}
		}
	})
}

func TestW36_InFlightTablesResetEmptyAndKeySlabRetention(t *testing.T) {
	// 1. resetEmpty retains <= 2048 slots (and clears them) and frees > 2048 or oversized.
	var itSmall, itLarge, itOversized txnInFlightTable
	var rtSmall, rtLarge txnRebaseInFlightTable
	slot := &txnInFlightSlot{}

	itSmall.set("c", "k", slot)
	itSmall.del("c", "k")
	if itSmall.len() != 0 {
		t.Fatalf("itSmall.len() after del = %d, want 0", itSmall.len())
	}
	if len(itSmall.slots) != 64 {
		t.Fatalf("initial inFlight cap = %d, want 64", len(itSmall.slots))
	}
	itSmall.slots[5].colName = "stale-marker" // verify clear(t.slots) runs even on retained tables
	itSmall.resetEmpty(false)
	if itSmall.slots == nil || len(itSmall.slots) != 64 {
		t.Fatalf("itSmall.resetEmpty(false) discarded small table: len=%d", len(itSmall.slots))
	}
	if itSmall.slots[5].colName != "" {
		t.Fatalf("itSmall.resetEmpty(false) did not clear retained slots")
	}

	// Non-empty resetEmpty is a no-op.
	itSmall.set("c", "keep", slot)
	itSmall.resetEmpty(true)
	if itSmall.get("c", "keep") != slot {
		t.Fatal("resetEmpty modified non-empty inFlight table")
	}
	itSmall.del("c", "keep")

	// Oversized flag discards <= 2048 table.
	itOversized.set("c", "k", slot)
	itOversized.del("c", "k")
	itOversized.resetEmpty(true)
	if itOversized.slots != nil {
		t.Fatalf("itOversized.resetEmpty(true) retained slots (len=%d)", len(itOversized.slots))
	}

	// Grow past 2048 slots (2048 * 0.6 = 1228 -> 1300 forces 4096 slots).
	const bigN = 1300
	for i := 0; i < bigN; i++ {
		k := fmt.Sprintf("k-%d", i)
		itLarge.set("c", k, slot)
		rtLarge.incOrInsert("c", k)
	}
	if len(itLarge.slots) <= 2048 || len(rtLarge.slots) <= 2048 {
		t.Fatalf("expected > 2048 slots after %d inserts: it=%d rt=%d", bigN, len(itLarge.slots), len(rtLarge.slots))
	}
	for i := 0; i < bigN; i++ {
		k := fmt.Sprintf("k-%d", i)
		itLarge.del("c", k)
		if popped := rtLarge.decOrDelete("c", k); popped != nil {
			releaseTxnRebaseInFlightEntry(popped)
		}
	}
	itLarge.resetEmpty(false)
	rtLarge.resetEmpty()
	if itLarge.slots != nil || rtLarge.slots != nil {
		t.Fatalf("tables > 2048 not released on resetEmpty: itNil=%v rtNil=%v", itLarge.slots == nil, rtLarge.slots == nil)
	}

	rtSmall.incOrInsert("c", "k")
	popped := rtSmall.decOrDelete("c", "k")
	if popped == nil {
		t.Fatal("rtSmall.decOrDelete returned nil, want popped entry")
	}
	releaseTxnRebaseInFlightEntry(popped)
	if rtSmall.len() != 0 {
		t.Fatalf("rtSmall.len() after decOrDelete = %d, want 0", rtSmall.len())
	}
	if len(rtSmall.slots) != 64 {
		t.Fatalf("initial rebase inFlight cap = %d, want 64", len(rtSmall.slots))
	}
	rtSmall.slots[7].colName = "stale-marker" // verify clear(t.slots) runs even on retained tables
	rtSmall.resetEmpty()
	if rtSmall.slots == nil || len(rtSmall.slots) != 64 {
		t.Fatalf("rtSmall.resetEmpty() discarded small table: len=%d", len(rtSmall.slots))
	}
	if rtSmall.slots[7].colName != "" {
		t.Fatalf("rtSmall.resetEmpty() did not clear retained slots")
	}

	// 2. keySlab retention on resetEmptyKeyVerBackingLocked and pruneStaleIncremental skip.
	var cs txnCommitShardTable
	s := &cs.shards[0]
	s.mu.Lock()
	_ = s.internDocIDLocked("short-key")
	smallSlabCap := cap(s.keySlab)
	if smallSlabCap == 0 || smallSlabCap > txnKeyVerShardKeySlabChunkBytes {
		s.mu.Unlock()
		t.Fatalf("unexpected small slab cap: %d", smallSlabCap)
	}
	s.resetEmptyKeyVerBackingLocked()
	if s.keySlab == nil || cap(s.keySlab) != smallSlabCap || s.keySlabOff != 0 {
		s.mu.Unlock()
		t.Fatalf("resetEmptyKeyVerBackingLocked did not retain small keySlab: nil=%v cap=%d off=%d", s.keySlab == nil, cap(s.keySlab), s.keySlabOff)
	}
	// Oversized keySlab (> txnKeyVerShardKeySlabChunkBytes) is discarded.
	s.keySlab = make([]byte, txnKeyVerShardKeySlabChunkBytes+64)
	s.keySlabOff = 16
	s.resetEmptyKeyVerBackingLocked()
	if s.keySlab != nil || s.keySlabOff != 0 {
		s.mu.Unlock()
		t.Fatalf("resetEmptyKeyVerBackingLocked did not release oversized keySlab: nil=%v off=%d", s.keySlab == nil, s.keySlabOff)
	}
	// pruneStaleIncremental leaves retained idle slab (keySlab != nil, keySlabOff == 0) untouched.
	_ = s.internDocIDLocked("again")
	s.resetEmptyKeyVerBackingLocked()
	s.minVer = 0
	cs.markShardDirty(0)
	s.mu.Unlock()

	cs.pruneStaleIncremental(0, 100)
	s.mu.Lock()
	retainedAfterPrune := s.keySlab != nil && s.keySlabOff == 0
	s.mu.Unlock()
	if !retainedAfterPrune {
		t.Fatal("pruneStaleIncremental unexpectedly dropped retained idle keySlab")
	}

	// Full cs.reset() releases keySlab and bumps changeSeq.
	seqBefore := s.changeSeqAtomic.Load()
	cs.reset()
	s.mu.Lock()
	slabAfterReset := s.keySlab
	seqAfter := s.changeSeqAtomic.Load()
	s.mu.Unlock()
	if slabAfterReset != nil || seqAfter <= seqBefore {
		t.Fatalf("cs.reset(): keySlabNil=%v seqBefore=%d seqAfter=%d", slabAfterReset == nil, seqBefore, seqAfter)
	}
}

func TestW36_Step3ChangeSeqABARecheckAndSkip(t *testing.T) {
	ctx := context.Background()

	findTwoKeysSameShard := func(colName string) (string, string) {
		target := txnKeyShardIndex(colName, "w36-a-0")
		for i := 1; i < 4096; i++ {
			cand := fmt.Sprintf("w36-a-%d", i)
			if txnKeyShardIndex(colName, cand) == target {
				return "w36-a-0", cand
			}
		}
		t.Fatal("failed to find two keys in the same shard")
		return "", ""
	}

	t.Run("ConcurrentCommitOnSameShardBumpsChangeSeqAndForcesRecheck", func(t *testing.T) {
		const colName = "w36_aba_commit"
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
		kTarget, kSibling := findTwoKeysSameShard(colName)
		for _, k := range []string{kTarget, kSibling} {
			if _, err := col.Insert([]byte(k), []byte(`{"balance":10}`)); err != nil {
				t.Fatalf("seed %s: %v", k, err)
			}
		}

		// Pin an older read-only tx so commits record key versions into shards.
		pinTx, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
		if err != nil {
			t.Fatalf("begin pinTx: %v", err)
		}
		defer func() { _ = pinTx.Abort() }()

		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		if m, chg, err := tx.StageReadCommittedRebase(colName, []byte(kTarget), rebaseAddDelta(5, 0, nil)); err != nil || !m || !chg {
			_ = tx.Abort()
			t.Fatalf("stage rebase %s: m=%v chg=%v err=%v", kTarget, m, chg, err)
		}

		cs := getTxnCommitState(mgr)
		idx := txnKeyShardIndex(colName, kTarget)
		s := &cs.shards[idx]
		var seqBefore, seqAfter uint64
		var siblingErr error
		tx.setBeforeNativeBegin(func() {
			seqBefore = s.changeSeqAtomic.Load()
			// Real concurrent commit on sibling key in the same shard bumps
			// both collection documentGeneration (making colClean=false) and
			// s.changeSeq via finishInFlight (forcing Step-3 recheck).
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					siblingErr = err
					return
				}
				if _, err := tx2.Replace(colName, []byte(kSibling), []byte(`{"balance":20}`)); err != nil {
					_ = tx2.Abort()
					siblingErr = err
					return
				}
				siblingErr = tx2.Commit(ctx)
			}()
			wg.Wait()
			// Inject a synthetic version bump on kTarget to prove Step 3
			// re-acquired s.mu and observed it rather than skipping.
			s.mu.Lock()
			s.setKeyVerLocked(txnKeyID{collection: colName, docID: kTarget}, mgr.txnSeq.Load())
			s.mu.Unlock()
			seqAfter = s.changeSeqAtomic.Load()
		})

		resetCommitLiveReadCounters()
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit tx: %v", err)
		}
		if siblingErr != nil {
			t.Fatalf("sibling commit failed: %v", siblingErr)
		}
		if seqAfter <= seqBefore {
			t.Fatalf("expected concurrent commit to bump changeSeq: before=%d after=%d", seqBefore, seqAfter)
		}
		if got := txnCommitLiveReadsPerformed.Load(); got != 1 {
			t.Fatalf("liveReadsPerformed = %d, want 1 (Step 3 must recheck after changeSeq bump)", got)
		}
		if got := mustGetRebaseBalance(t, col, kTarget); got != 15 {
			t.Fatalf("%s balance = %d, want 15", kTarget, got)
		}
		w29AssertNoInFlightLeaks(t, mgr, 0)
	})

	t.Run("HardEvictShardLockedBumpsChangeSeqAndCatchesEvictionABA", func(t *testing.T) {
		var cs txnCommitShardTable
		s := &cs.shards[3]
		s.mu.Lock()
		s.setKeyVerLocked(txnKeyID{collection: "c", docID: "k"}, 5)
		seq0 := s.changeSeqAtomic.Load()
		cs.hardEvictShardLocked(s, 3, 10, false)
		seq1 := s.changeSeqAtomic.Load()
		ev1 := s.evictedSeq
		// Evict with seq <= s.evictedSeq must not advance changeSeq needlessly.
		cs.hardEvictShardLocked(s, 3, 8, false)
		seq2 := s.changeSeqAtomic.Load()
		s.mu.Unlock()
		if ev1 != 10 || seq1 <= seq0 {
			t.Fatalf("hardEvictShardLocked failed to bump changeSeq: ev=%d seq0=%d seq1=%d", ev1, seq0, seq1)
		}
		if seq2 != seq1 {
			t.Fatalf("hardEvictShardLocked bumped changeSeq when evictSeq<=s.evictedSeq: seq1=%d seq2=%d", seq1, seq2)
		}

		// End-to-end: raising s.evictedSeq between Step 1 and Step 3 forces recheck.
		const colName = "w36_aba_evict"
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
		kTarget, kSibling := findTwoKeysSameShard(colName)
		for _, k := range []string{kTarget, kSibling} {
			if _, err := col.Insert([]byte(k), []byte(`{"balance":10}`)); err != nil {
				t.Fatalf("seed %s: %v", k, err)
			}
		}
		// Transactional sibling bump keeps nonTxnClean=true while setting colClean=false.
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		if m, chg, err := tx.StageReadCommittedRebase(colName, []byte(kTarget), rebaseAddDelta(5, 0, nil)); err != nil || !m || !chg {
			_ = tx.Abort()
			t.Fatalf("stage rebase %s: m=%v chg=%v err=%v", kTarget, m, chg, err)
		}
		txSib, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx.Abort()
			t.Fatalf("begin txSib: %v", err)
		}
		if _, err := txSib.Replace(colName, []byte(kSibling), []byte(`{"balance":30}`)); err != nil {
			_ = txSib.Abort()
			_ = tx.Abort()
			t.Fatalf("txSib replace: %v", err)
		}
		if err := txSib.Commit(ctx); err != nil {
			_ = tx.Abort()
			t.Fatalf("txSib commit: %v", err)
		}

		mgrCS := getTxnCommitState(mgr)
		idx := txnKeyShardIndex(colName, kTarget)
		ms := &mgrCS.shards[idx]
		var beforeSeq, afterSeq uint64
		tx.setBeforeNativeBegin(func() {
			ms.mu.Lock()
			beforeSeq = ms.changeSeqAtomic.Load()
			// Note: do NOT touch mgrCS.evictedSeqMax so csEvictedMax <= op.baseSeq
			// mirrors hardEvictShardLocked racing after Step 3 loaded csEvictedMax.
			ms.evictedSeq = tx.startSeq + 100
			ms.bumpChangeSeqLocked()
			afterSeq = ms.changeSeqAtomic.Load()
			ms.mu.Unlock()
		})
		resetCommitLiveReadCounters()
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit tx2: %v", err)
		}
		if afterSeq <= beforeSeq {
			t.Fatalf("expected changeSeq bump: before=%d after=%d", beforeSeq, afterSeq)
		}
		if got := txnCommitLiveReadsPerformed.Load(); got != 1 {
			t.Fatalf("liveReadsPerformed = %d, want 1 (Step 3 must catch bumped evictedSeq via changeSeq)", got)
		}
		if got := mustGetRebaseBalance(t, col, kTarget); got != 15 {
			t.Fatalf("%s balance = %d, want 15", kTarget, got)
		}
		w29AssertNoInFlightLeaks(t, mgr, 0)
	})

	t.Run("UnchangedShardSkipsStep3Lock", func(t *testing.T) {
		const colName = "w36_aba_skip"
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
		kTarget, kSibling := findTwoKeysSameShard(colName)
		for _, k := range []string{kTarget, kSibling} {
			if _, err := col.Insert([]byte(k), []byte(`{"balance":10}`)); err != nil {
				t.Fatalf("seed %s: %v", k, err)
			}
		}

		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		if m, chg, err := tx.StageReadCommittedRebase(colName, []byte(kTarget), rebaseAddDelta(5, 0, nil)); err != nil || !m || !chg {
			_ = tx.Abort()
			t.Fatalf("stage rebase %s: m=%v chg=%v err=%v", kTarget, m, chg, err)
		}
		// Flip colClean=false while keeping nonTxnClean=true via transactional sibling commit.
		txSib, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx.Abort()
			t.Fatalf("begin txSib: %v", err)
		}
		if _, err := txSib.Replace(colName, []byte(kSibling), []byte(`{"balance":20}`)); err != nil {
			_ = txSib.Abort()
			_ = tx.Abort()
			t.Fatalf("txSib replace: %v", err)
		}
		if err := txSib.Commit(ctx); err != nil {
			_ = tx.Abort()
			t.Fatalf("txSib commit: %v", err)
		}

		// Intentionally bump entry.refs WITHOUT bumping changeSeq: because
		// changeSeq matches hookShardChangeSeq and hookSeenInStep1Mask is set,
		// Step 3 must skip locking the shard and perform zero live reads.
		mgrCS := getTxnCommitState(mgr)
		ms := &mgrCS.shards[txnKeyShardIndex(colName, kTarget)]
		addedRef := false
		tx.setBeforeNativeBegin(func() {
			ms.mu.Lock()
			if entry := ms.inFlightRebase.get(colName, kTarget); entry != nil {
				entry.refs++
				addedRef = true
			}
			ms.mu.Unlock()
		})
		resetCommitLiveReadCounters()
		err = tx.Commit(ctx)
		if addedRef {
			ms.mu.Lock()
			popped := ms.inFlightRebase.decOrDelete(colName, kTarget)
			ms.mu.Unlock()
			if popped != nil {
				releaseTxnRebaseInFlightEntry(popped)
			}
		}
		if err != nil {
			t.Fatalf("commit tx: %v", err)
		}
		if !addedRef {
			t.Fatal("beforeNativeBegin did not find kTarget in inFlightRebase")
		}
		if got := txnCommitLiveReadsPerformed.Load(); got != 0 {
			t.Fatalf("liveReadsPerformed = %d, want 0 (unchanged changeSeq must skip Step-3 lock)", got)
		}
		if got := txnCommitLiveReadsSkipped.Load(); got < 1 {
			t.Fatalf("liveReadsSkipped = %d, want >= 1", got)
		}
		w29AssertNoInFlightLeaks(t, mgr, 0)
	})

	t.Run("ConcurrentCommitRaceStress", func(t *testing.T) {
		const colName = "w36_race"
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
		const numKeys = 16
		keys := make([]string, numKeys)
		for i := range keys {
			keys[i] = fmt.Sprintf("rk-%02d", i)
			if _, err := col.Insert([]byte(keys[i]), []byte(`{"balance":0}`)); err != nil {
				t.Fatalf("seed %s: %v", keys[i], err)
			}
		}

		const workers = 8
		const iters = 25
		errCh := make(chan error, workers)
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := 0; i < iters; i++ {
					k := keys[(id+i)%numKeys]
					for attempt := 0; attempt < 20; attempt++ {
						tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
						if err != nil {
							errCh <- err
							return
						}
						if _, _, err := tx.StageReadCommittedRebase(colName, []byte(k), rebaseAddDelta(1, 0, nil)); err != nil {
							_ = tx.Abort()
							errCh <- err
							return
						}
						err = tx.Commit(ctx)
						if err == nil {
							break
						}
						if attempt == 19 {
							errCh <- fmt.Errorf("worker %d iter %d exhausted retries: %w", id, i, err)
							return
						}
						time.Sleep(time.Millisecond)
					}
				}
			}(w)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("worker error: %v", err)
		}
		total := int64(0)
		for _, k := range keys {
			total += mustGetRebaseBalance(t, col, k)
		}
		if want := int64(workers * iters); total != want {
			t.Fatalf("sum(balance) = %d, want %d", total, want)
		}
		w29AssertNoInFlightLeaks(t, mgr, 0)
	})
}
