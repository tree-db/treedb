package collections

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"unsafe"
)

func TestW39_InFlightSlotStructsExactCacheLine(t *testing.T) {
	if got := unsafe.Sizeof(txnInFlightSlotEntry{}); got != 64 {
		t.Fatalf("sizeof(txnInFlightSlotEntry) = %d, want 64", got)
	}
	if got := unsafe.Sizeof(txnRebaseInFlightSlot{}); got != 64 {
		t.Fatalf("sizeof(txnRebaseInFlightSlot) = %d, want 64", got)
	}
	if got := unsafe.Sizeof(Transaction{}); got > 296 {
		t.Fatalf("sizeof(Transaction) = %d, want <= 296", got)
	}
}

func TestW39_InFlightTablesColIDCompactionAndOverflow(t *testing.T) {
	t.Run("compaction_reclaims_dead_colIDs", func(t *testing.T) {
		var it txnInFlightTable
		var rt txnRebaseInFlightTable
		slot := &txnInFlightSlot{}
		// Pre-fill colCache + colExtra up to 0xFFFF with only "live-col" still referenced.
		it.set("live-col", "k-live", slot)
		rt.incOrInsert("live-col", "k-live")
		for it.colCount < 0xFFFF {
			c := fmt.Sprintf("dead-%d", it.colCount)
			it.internColID(c)
			rt.internColID(c)
		}
		// Inserting a brand-new collection forces compactColIDs(), shrinking colCount to 2.
		it.set("after-compact", "k-new", slot)
		rt.incOrInsert("after-compact", "k-new")
		if it.colCount != 2 || rt.colCount != 2 {
			t.Fatalf("expected colCount=2 after compaction, got it=%d rt=%d", it.colCount, rt.colCount)
		}
		if len(it.overflow) != 0 || len(rt.overflow) != 0 {
			t.Fatalf("unexpected overflow after compaction: it=%d rt=%d", len(it.overflow), len(rt.overflow))
		}
		if it.get("live-col", "k-live") != slot || it.get("after-compact", "k-new") != slot {
			t.Fatal("inFlight lookup failed after compaction")
		}
		if rt.get("live-col", "k-live") == nil || rt.get("after-compact", "k-new") == nil {
			t.Fatal("rebase inFlight lookup failed after compaction")
		}
		it.del("live-col", "k-live")
		it.del("after-compact", "k-new")
		if e := rt.decOrDelete("live-col", "k-live"); e != nil {
			releaseTxnRebaseInFlightEntry(e)
		}
		if e := rt.decOrDelete("after-compact", "k-new"); e != nil {
			releaseTxnRebaseInFlightEntry(e)
		}
	})

	t.Run("lossless_overflow_and_drain_reintern", func(t *testing.T) {
		var it txnInFlightTable
		var rt txnRebaseInFlightTable
		slotA := &txnInFlightSlot{}
		slotB := &txnInFlightSlot{}

		// Saturate all 65,535 colIDs with LIVE entries so compactColIDs cannot shrink.
		// Build a minimal live table by directly seeding colCache/colExtra with
		// colCount == 0xFFFF and placing one live slot per unique colID? Faster:
		// use 1 live slot pointing to colID 0xFFFF? No, compactColIDs checks live slots.
		// Directly set 0xFFFF live entries takes only a few ms in Go (~65k slots in 131k slice).
		for i := 0; i < 0xFFFF; i++ {
			c := fmt.Sprintf("c%d", i)
			it.set(c, "k", slotA)
			rt.incOrInsert(c, "k")
		}
		if it.colCount != 0xFFFF || rt.colCount != 0xFFFF {
			t.Fatalf("expected colCount=65535, got it=%d rt=%d", it.colCount, rt.colCount)
		}

		// 65,536th live collection goes into lossless overflow.
		const ovCol = "overflow-col"
		it.set(ovCol, "ok", slotA)
		if it.len() != 0xFFFF+1 || len(it.overflow) != 1 {
			t.Fatalf("it overflow insert mismatch: len=%d overflow=%d", it.len(), len(it.overflow))
		}
		// Update existing overflow entry in place without duplicate or count bump.
		it.set(ovCol, "ok", slotB)
		if it.len() != 0xFFFF+1 || len(it.overflow) != 1 || it.get(ovCol, "ok") != slotB {
			t.Fatalf("it overflow update mismatch: len=%d overflow=%d", it.len(), len(it.overflow))
		}

		if was := rt.incOrInsert(ovCol, "ok"); was {
			t.Fatal("rt overflow initial insert reported wasExisting=true")
		}
		if was := rt.incOrInsert(ovCol, "ok"); !was {
			t.Fatal("rt overflow second insert reported wasExisting=false")
		}
		if rt.len() != 0xFFFF+1 || len(rt.overflow) != 1 || rt.get(ovCol, "ok").refs != 2 {
			t.Fatalf("rt overflow inc mismatch: len=%d overflow=%d", rt.len(), len(rt.overflow))
		}

		// Delete one base collection ("c0") to free a colID slot while "overflow-col"
		// STILL lives in overflow, then re-update "overflow-col": MUST stay in overflow
		// with ZERO duplicate in t.slots!
		it.del("c0", "k")
		it.set(ovCol, "ok", slotA)
		if it.len() != 0xFFFF || len(it.overflow) != 1 || it.lookupColID(ovCol) != 0 {
			t.Fatalf("it duplicate-free overflow invariant violated: len=%d overflow=%d colID=%d", it.len(), len(it.overflow), it.lookupColID(ovCol))
		}
		if e := rt.decOrDelete("c0", "k"); e != nil {
			releaseTxnRebaseInFlightEntry(e)
		}
		if was := rt.incOrInsert(ovCol, "ok"); !was || rt.len() != 0xFFFF || len(rt.overflow) != 1 || rt.lookupColID(ovCol) != 0 {
			t.Fatalf("rt duplicate-free overflow invariant violated: was=%v len=%d overflow=%d colID=%d", was, rt.len(), len(rt.overflow), rt.lookupColID(ovCol))
		}

		// Drain overflow entry completely (refs 3 -> 2 -> 1 -> 0).
		it.del(ovCol, "ok")
		if len(it.overflow) != 0 || it.overflow != nil {
			t.Fatal("it overflow not nil after draining")
		}
		if e := rt.decOrDelete(ovCol, "ok"); e != nil {
			t.Fatal("rt unexpected release at refs 3->2")
		}
		if e := rt.decOrDelete(ovCol, "ok"); e != nil {
			t.Fatal("rt unexpected release at refs 2->1")
		}
		e := rt.decOrDelete(ovCol, "ok")
		if e == nil || rt.overflow != nil {
			t.Fatal("rt overflow not released/nilled at refs 1->0")
		}
		releaseTxnRebaseInFlightEntry(e)

		// Delete one more base collection ("c1") so re-inserting ovCol compacts and
		// interns ovCol cleanly into t.slots without overflow!
		it.del("c1", "k")
		it.set(ovCol, "ok", slotB)
		if len(it.overflow) != 0 || it.get(ovCol, "ok") != slotB || it.lookupColID(ovCol) == 0 {
			t.Fatalf("it drain-then-reintern failed: overflow=%d colID=%d", len(it.overflow), it.lookupColID(ovCol))
		}
		if e := rt.decOrDelete("c1", "k"); e != nil {
			releaseTxnRebaseInFlightEntry(e)
		}
		if was := rt.incOrInsert(ovCol, "ok"); was || len(rt.overflow) != 0 || rt.lookupColID(ovCol) == 0 {
			t.Fatalf("rt drain-then-reintern failed: was=%v overflow=%d colID=%d", was, len(rt.overflow), rt.lookupColID(ovCol))
		}

		// Cleanly release pooled rebase entries.
		for i := 2; i < 0xFFFF; i++ {
			if popped := rt.decOrDelete(fmt.Sprintf("c%d", i), "k"); popped != nil {
				releaseTxnRebaseInFlightEntry(popped)
			}
		}
		if popped := rt.decOrDelete(ovCol, "ok"); popped != nil {
			releaseTxnRebaseInFlightEntry(popped)
		}
		if rt.len() != 0 {
			t.Fatalf("rt.len() after full cleanup = %d, want 0", rt.len())
		}
	})
}

func TestW39_BatchedDirtyLiveRebaseSortedAndUnsorted(t *testing.T) {
	ctx := context.Background()
	const colName = "w39_batched_live"
	_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
	// Seed sorted keys, an empty document (k-005), and omit k-017 (missing row).
	for i := 0; i < 40; i++ {
		if i == 17 {
			continue
		}
		id := []byte(fmt.Sprintf("k-%03d", i))
		doc := []byte(fmt.Sprintf(`{"v":%d}`, i))
		if i == 5 {
			doc = []byte{}
		}
		if _, err := col.Insert(id, doc); err != nil {
			t.Fatalf("Insert(%s): %v", id, err)
		}
	}

	// Test both pre-sorted (ascending) and unsorted write insertion orders.
	for _, tc := range []struct {
		name     string
		unsorted bool
	}{
		{"presorted", false},
		{"unsorted", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("BeginTransaction tx1: %v", err)
			}
			defer func() { _ = tx1.Abort() }()

			tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("BeginTransaction tx2: %v", err)
			}
			defer func() { _ = tx2.Abort() }()

			idxs := make([]int, 0, 32)
			for i := 0; i < 32; i++ {
				idxs = append(idxs, i)
			}
			if tc.unsorted {
				for i, j := 0, len(idxs)-1; i < j; i, j = i+1, j-1 {
					idxs[i], idxs[j] = idxs[j], idxs[i]
				}
			}
			baseOffset := 100
			if tc.unsorted {
				baseOffset = 200
			}
			for _, i := range idxs {
				id := []byte(fmt.Sprintf("k-%03d", i))
				if i != 17 && i != 5 {
					if ok, err := tx2.Replace(colName, id, []byte(fmt.Sprintf(`{"v":%d}`, i+baseOffset))); err != nil || !ok {
						t.Fatalf("tx2.Replace(%s): ok=%v err=%v", id, ok, err)
					}
				}
				if i == 17 {
					matched, _, err := tx1.StageReadCommittedRebase(colName, id, func(current []byte) ([]byte, bool, error) {
						return []byte(`{"should":"not_run"}`), true, nil
					})
					if err != nil || matched {
						t.Fatalf("k-017 missing: matched=%v err=%v", matched, err)
					}
					continue
				}
				wantDoc := []byte(fmt.Sprintf(`{"v":%d}`, i+baseOffset))
				if i == 5 {
					wantDoc = []byte{}
				}
				if matched, _, err := tx1.StageReadCommittedRebase(colName, id, func(current []byte) ([]byte, bool, error) {
					if i == 5 {
						if current == nil || len(current) != 0 {
							return nil, false, fmt.Errorf("expected k-005 empty non-nil doc, got isNil=%v len=%d", current == nil, len(current))
						}
						return []byte(`{"empty":false}`), true, nil
					}
					if bytes.Equal(current, wantDoc) {
						return []byte(fmt.Sprintf(`{"v":%d}`, i+baseOffset+1)), true, nil
					}
					return []byte(fmt.Sprintf(`{"v":%d}`, i+1)), true, nil
				}); err != nil || !matched {
					t.Fatalf("tx1.StageReadCommittedRebase(%s): matched=%v err=%v", id, matched, err)
				}
			}
			// Stage a non-rebase Insert on the missing key so VisitSortedBatchAndTrackReads
			// also validates a !found entry in the same batched pass.
			if _, err := tx1.Insert(colName, []byte("k-017"), []byte(`{"inserted":true}`)); err != nil {
				t.Fatalf("tx1.Insert(k-017): %v", err)
			}
			if err := tx2.Commit(ctx); err != nil {
				t.Fatalf("tx2.Commit: %v", err)
			}
			// Disjoint non-transactional write invalidates the clean token so
			// unchanged empty k-005 and ordinary insert k-017 must enter
			// pendingLiveItems and reach VisitSortedBatchAndTrackReads.
			if ok, err := col.Replace([]byte("k-039"), []byte(fmt.Sprintf(`{"v":%d}`, 39+baseOffset))); err != nil || !ok {
				t.Fatalf("disjoint col.Replace(k-039): ok=%v err=%v", ok, err)
			}
			rebaseBefore := mgr.ReadCommittedRebaseStats()
			performedBefore := txnCommitLiveReadsPerformed.Load()
			skippedBefore := txnCommitLiveReadsSkipped.Load()
			if err := tx1.Commit(ctx); err != nil {
				t.Fatalf("tx1.Commit: %v", err)
			}
			performed := txnCommitLiveReadsPerformed.Load() - performedBefore
			skipped := txnCommitLiveReadsSkipped.Load() - skippedBefore
			if performed != 32 || skipped != 0 {
				t.Fatalf("expected all 32 keys (incl. k-005 empty and k-017 missing) in batched live read: performed=%d skipped=%d", performed, skipped)
			}
			rebaseAfter := mgr.ReadCommittedRebaseStats()
			gotFast := rebaseAfter.FastPathUnchanged - rebaseBefore.FastPathUnchanged
			gotRebased := rebaseAfter.RebasedAtCommit - rebaseBefore.RebasedAtCommit
			if gotFast != 1 || gotRebased != 30 {
				t.Fatalf("expected FastPathUnchanged=1 (k-005 empty non-nil) RebasedAtCommit=30, got fast=%d rebased=%d", gotFast, gotRebased)
			}
			// Verify final values after batched dirty live-rebase validation.
			for i := 0; i < 32; i++ {
				id := []byte(fmt.Sprintf("k-%03d", i))
				got, err := col.Get(id)
				if err != nil {
					t.Fatalf("Get(%s): err=%v", id, err)
				}
				var want []byte
				switch i {
				case 5:
					want = []byte(`{"empty":false}`)
				case 17:
					want = []byte(`{"inserted":true}`)
				default:
					want = []byte(fmt.Sprintf(`{"v":%d}`, i+baseOffset+1))
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("%s = %q, want %q", id, got, want)
				}
			}
			// Reset empty doc and missing key for next subtest.
			if _, err := col.DeleteDocument([]byte("k-005")); err != nil {
				t.Fatalf("delete k-005: %v", err)
			}
			if _, err := col.Insert([]byte("k-005"), []byte{}); err != nil {
				t.Fatalf("re-insert k-005: %v", err)
			}
			if _, err := col.DeleteDocument([]byte("k-017")); err != nil {
				t.Fatalf("delete k-017: %v", err)
			}
		})
	}
}
