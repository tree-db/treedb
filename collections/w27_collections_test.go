package collections

import (
	"fmt"
	"runtime/debug"
	"testing"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/rootpublication"
)

func TestW27_2_CollectBlockersInlineAndOverflow(t *testing.T) {
	key := txnKeyID{collection: "c", docID: "hot"}

	buildEntryWithBlockers := func(n int) (*txnRowLockEntry, []*Transaction, *Transaction) {
		e := &txnRowLockEntry{}
		want := make([]*Transaction, 0, n)
		if n == 1 {
			owner := &Transaction{}
			e.owner = owner
			e.ownerMode = RowLockModeUpdate
			barrier := &txnRowLockQueueNode{
				tx:            &Transaction{},
				mode:          RowLockModeUpdate,
				checkDeadlock: true,
			}
			e.enqueueTail(barrier)
			want = append(want, barrier.tx)
		} else {
			pre := &txnRowLockQueueNode{
				tx:            &Transaction{},
				mode:          RowLockModeShare,
				checkDeadlock: true,
			}
			e.enqueueTail(pre)
			want = append(want, pre.tx)

			holders := make(map[*Transaction]RowLockMode, n-1)
			for i := 0; i < n-1; i++ {
				h := &Transaction{}
				holders[h] = RowLockModeShare
				want = append(want, h)
			}
			e.holders = holders
		}
		return e, want, &Transaction{}
	}

	assertSameTxSet := func(t *testing.T, got []*Transaction, want []*Transaction) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("blocker count mismatch: got=%d want=%d", len(got), len(want))
		}
		seen := make(map[*Transaction]struct{}, len(want))
		for _, tx := range want {
			seen[tx] = struct{}{}
		}
		for _, tx := range got {
			if _, ok := seen[tx]; !ok {
				t.Fatalf("unexpected blocker %p", tx)
			}
			delete(seen, tx)
		}
		if len(seen) != 0 {
			t.Fatalf("missing %d blockers", len(seen))
		}
	}

	for n := 1; n <= 8; n++ {
		t.Run(fmt.Sprintf("blockers=%d", n), func(t *testing.T) {
			e, want, waiterTx := buildEntryWithBlockers(n)
			var buf [txnRowLockWaiterInlineCap]*Transaction
			got := e.collectBlockersLocked(buf[:0], waiterTx, RowLockModeUpdate, nil, false)
			assertSameTxSet(t, got, want)

			w := makeTxnRowLockWaiter(key, RowLockModeUpdate, got)
			if w.numHolders() != n {
				t.Fatalf("numHolders=%d want %d", w.numHolders(), n)
			}
			stored := make([]*Transaction, w.numHolders())
			for i := 0; i < w.numHolders(); i++ {
				stored[i] = w.holderAt(i)
			}
			assertSameTxSet(t, stored, want)

			if n <= txnRowLockWaiterInlineCap {
				if w.holdersOverflow != nil {
					t.Fatalf("expected nil holdersOverflow for n=%d, got len=%d", n, len(w.holdersOverflow))
				}
				if int(w.holdersLen) != n {
					t.Fatalf("holdersLen=%d want %d", w.holdersLen, n)
				}
				// Verify zero aliasing with caller buffer.
				orig := w.holderAt(0)
				clear(buf[:])
				if w.holderAt(0) != orig {
					t.Fatal("waiter aliased caller stack buffer")
				}
				// Verify 0 allocs/op for collectBlockersLocked + makeTxnRowLockWaiter.
				allocs := testing.AllocsPerRun(200, func() {
					var sbuf [txnRowLockWaiterInlineCap]*Transaction
					b := e.collectBlockersLocked(sbuf[:0], waiterTx, RowLockModeUpdate, nil, false)
					lw := makeTxnRowLockWaiter(key, RowLockModeUpdate, b)
					if lw.numHolders() != n {
						t.Fatalf("unexpected numHolders=%d", lw.numHolders())
					}
				})
				if allocs != 0 {
					t.Fatalf("expected 0 allocs/op for n=%d inline blockers, got %.2f", n, allocs)
				}
			} else {
				if len(w.holdersOverflow) != n {
					t.Fatalf("expected holdersOverflow len=%d, got %d", n, len(w.holdersOverflow))
				}
				if w.holdersLen != 0 {
					t.Fatalf("expected holdersLen=0 on overflow, got %d", w.holdersLen)
				}
				for i := range w.inlineHolders {
					if w.inlineHolders[i] != nil {
						t.Fatalf("expected inlineHolders[%d]=nil on overflow", i)
					}
				}
				// Verify zero aliasing with returned slice on copying helper.
				orig := w.holderAt(0)
				got[0] = nil
				if w.holderAt(0) != orig {
					t.Fatal("waiter overflow aliased caller slice")
				}
				// Verify takeTxnRowLockWaiter transfers overflow ownership directly
				// with zero second slice allocation/copy.
				var ovBuf [txnRowLockWaiterInlineCap]*Transaction
				inlineLen, ov := e.collectBlockersSplitLocked(&ovBuf, waiterTx, RowLockModeUpdate, nil, false)
				if inlineLen != 0 || len(ov) != n {
					t.Fatalf("collectBlockersSplitLocked n=%d: inlineLen=%d ovLen=%d", n, inlineLen, len(ov))
				}
				ovPtr := unsafe.SliceData(ov)
				wTaken := takeTxnRowLockWaiter(key, RowLockModeUpdate, ov)
				if unsafe.SliceData(wTaken.holdersOverflow) != ovPtr {
					t.Fatalf("takeTxnRowLockWaiter copied overflow slice instead of taking ownership for n=%d", n)
				}
				ovAllocs := testing.AllocsPerRun(200, func() {
					var sbuf [txnRowLockWaiterInlineCap]*Transaction
					il, o := e.collectBlockersSplitLocked(&sbuf, waiterTx, RowLockModeUpdate, nil, false)
					if il != 0 {
						t.Fatalf("expected overflow for n=%d", n)
					}
					lw := takeTxnRowLockWaiter(key, RowLockModeUpdate, o)
					if lw.numHolders() != n {
						t.Fatalf("unexpected numHolders=%d", lw.numHolders())
					}
				})
				if ovAllocs != 1 {
					t.Fatalf("expected exactly 1 overflow slice alloc for n=%d with takeTxnRowLockWaiter, got %.2f", n, ovAllocs)
				}
			}

			// Verify deadlock detection reaches every blocker (including overflow index >= 4).
			tbl := &txnRowLockTable{
				waiting: make(map[*Transaction]txnRowLockWaiter, 4),
			}
			midTx := &Transaction{}
			tbl.waiting[midTx] = w
			tbl.waitMu.Lock()
			for i, target := range want {
				if !tbl.detectDeadlockLocked(target, []*Transaction{midTx}) {
					tbl.waitMu.Unlock()
					t.Fatalf("n=%d: detectDeadlockLocked missed cycle to blocker %d", n, i)
				}
			}
			extra := &txnRowLockQueueNode{tx: want[len(want)-1]}
			if !tbl.detectDeadlockForTargetsLocked(waiterTx, []*Transaction{midTx}, extra) {
				tbl.waitMu.Unlock()
				t.Fatalf("n=%d: detectDeadlockForTargetsLocked missed extra target", n)
			}
			noCycleTx := &Transaction{}
			if tbl.detectDeadlockLocked(noCycleTx, []*Transaction{midTx}) {
				tbl.waitMu.Unlock()
				t.Fatalf("n=%d: unexpected false positive deadlock", n)
			}
			tbl.waitMu.Unlock()
		})
	}

	t.Run("gc_clean_prune", func(t *testing.T) {
		txs := make([]*Transaction, 6)
		for i := range txs {
			txs[i] = &Transaction{}
		}
		// Inline shrink: 4 -> 2 -> 0.
		wInline := makeTxnRowLockWaiter(key, RowLockModeUpdate, txs[:4])
		if rem, changed := wInline.pruneHolder(txs[1]); !changed || rem != 3 {
			t.Fatalf("inline prune txs[1]: rem=%d changed=%v", rem, changed)
		}
		if wInline.inlineHolders[3] != nil {
			t.Fatal("expected trailing inlineHolders[3] cleared")
		}
		if rem, changed := wInline.pruneHolder(txs[3]); !changed || rem != 2 {
			t.Fatalf("inline prune txs[3]: rem=%d changed=%v", rem, changed)
		}
		if wInline.inlineHolders[2] != nil || wInline.inlineHolders[3] != nil {
			t.Fatal("expected trailing inlineHolders[2:] cleared")
		}
		if rem, changed := wInline.pruneHolder(txs[0]); !changed || rem != 1 {
			t.Fatalf("inline prune txs[0]: rem=%d changed=%v", rem, changed)
		}
		if rem, changed := wInline.pruneHolder(txs[2]); !changed || rem != 0 {
			t.Fatalf("inline prune txs[2]: rem=%d changed=%v", rem, changed)
		}
		for i := range wInline.inlineHolders {
			if wInline.inlineHolders[i] != nil {
				t.Fatalf("expected inlineHolders[%d]=nil after full prune", i)
			}
		}

		// Overflow shrink: 6 -> 5 (stays overflow, clears trailing) -> 4 (promotes inline, clears old backing) -> 0.
		wOv := makeTxnRowLockWaiter(key, RowLockModeUpdate, txs)
		oldBacking := wOv.holdersOverflow
		if rem, changed := wOv.pruneHolder(txs[0]); !changed || rem != 5 {
			t.Fatalf("overflow prune 6->5: rem=%d changed=%v", rem, changed)
		}
		if len(wOv.holdersOverflow) != 5 || oldBacking[5] != nil {
			t.Fatal("expected overflow len=5 and oldBacking[5]=nil")
		}
		if rem, changed := wOv.pruneHolder(txs[5]); !changed || rem != 4 {
			t.Fatalf("overflow prune 5->4: rem=%d changed=%v", rem, changed)
		}
		if wOv.holdersOverflow != nil || int(wOv.holdersLen) != 4 {
			t.Fatalf("expected promotion to inline at n=4: ov=%v len=%d", wOv.holdersOverflow, wOv.holdersLen)
		}
		for i := range oldBacking {
			if oldBacking[i] != nil {
				t.Fatalf("expected old overflow backing[%d]=nil after promotion", i)
			}
		}
		for i := 1; i <= 4; i++ {
			rem, changed := wOv.pruneHolder(txs[i])
			if !changed || rem != 4-i {
				t.Fatalf("post-promotion prune %d: rem=%d changed=%v", i, rem, changed)
			}
		}
		for i := range wOv.inlineHolders {
			if wOv.inlineHolders[i] != nil {
				t.Fatalf("expected inlineHolders[%d]=nil after draining", i)
			}
		}
	})

	t.Run("enqueue_and_release_six_share_holders", func(t *testing.T) {
		tbl := &txnRowLockTable{}
		holders := make([]*Transaction, 6)
		for i := range holders {
			holders[i] = &Transaction{}
			acquired, _, deadlock, closed := tbl.tryAcquireCoreWithWait(key, holders[i], RowLockModeShare, true, true)
			if !acquired || deadlock || closed {
				t.Fatalf("holder %d share acquire failed: acquired=%v deadlock=%v closed=%v", i, acquired, deadlock, closed)
			}
		}

		waiter := &Transaction{}
		acquired, waitCh, deadlock, closed := tbl.tryAcquireCoreWithWait(key, waiter, RowLockModeUpdate, true, true)
		if acquired || deadlock || closed || waitCh == nil {
			t.Fatalf("expected waiter to block: acquired=%v deadlock=%v closed=%v waitCh=%v", acquired, deadlock, closed, waitCh)
		}

		tbl.waitMu.Lock()
		w, ok := tbl.waiting[waiter]
		tbl.waitMu.Unlock()
		if !ok {
			t.Fatal("expected waiter recorded in tbl.waiting")
		}
		if w.numHolders() != 6 || w.holdersLen != 0 || len(w.holdersOverflow) != 6 {
			t.Fatalf("expected 6 overflow blockers, got num=%d inlineLen=%d ovLen=%d",
				w.numHolders(), w.holdersLen, len(w.holdersOverflow))
		}
		for i := range w.inlineHolders {
			if w.inlineHolders[i] != nil {
				t.Fatalf("expected inlineHolders[%d]=nil on overflow", i)
			}
		}
		oldBacking := w.holdersOverflow
		gotAll := make([]*Transaction, w.numHolders())
		for i := 0; i < w.numHolders(); i++ {
			gotAll[i] = w.holderAt(i)
		}
		assertSameTxSet(t, gotAll, holders)

		// Release holders 0..4 and check shrink 6 -> 5 -> 4 (promoted inline) -> 3 -> 2 -> 1.
		for i := 0; i < 5; i++ {
			tbl.releaseOne(holders[i], key)
			wantRem := 5 - i
			tbl.waitMu.Lock()
			w, ok = tbl.waiting[waiter]
			tbl.waitMu.Unlock()
			if !ok {
				t.Fatalf("after releasing holder %d: waiter vanished prematurely with %d remaining", i, wantRem)
			}
			if w.numHolders() != wantRem {
				t.Fatalf("after releasing holder %d: numHolders=%d want %d", i, w.numHolders(), wantRem)
			}
			if wantRem == 5 {
				if len(w.holdersOverflow) != 5 || w.holdersLen != 0 {
					t.Fatalf("at 5 remaining expected overflow len=5 inlineLen=0, got ov=%d inline=%d",
						len(w.holdersOverflow), w.holdersLen)
				}
				if oldBacking[5] != nil {
					t.Fatal("expected oldBacking[5]=nil after shrinking 6->5")
				}
			} else {
				if w.holdersOverflow != nil || int(w.holdersLen) != wantRem {
					t.Fatalf("at %d remaining expected inline, got ov=%v inlineLen=%d",
						wantRem, w.holdersOverflow, w.holdersLen)
				}
				if wantRem == 4 {
					for j := range oldBacking {
						if oldBacking[j] != nil {
							t.Fatalf("expected oldBacking[%d]=nil after promoting 5->4", j)
						}
					}
				}
				for j := wantRem; j < len(w.inlineHolders); j++ {
					if w.inlineHolders[j] != nil {
						t.Fatalf("at %d remaining expected trailing inlineHolders[%d]=nil", wantRem, j)
					}
				}
			}
			gotRem := make([]*Transaction, w.numHolders())
			for j := 0; j < w.numHolders(); j++ {
				gotRem[j] = w.holderAt(j)
			}
			assertSameTxSet(t, gotRem, holders[i+1:])
		}

		// Release final holder; waiter must be cleared from tbl.waiting, woken, and acquire cleanly.
		tbl.releaseOne(holders[5], key)
		select {
		case <-waitCh:
		default:
			t.Fatal("expected waiter channel closed after last holder released")
		}
		tbl.waitMu.Lock()
		_, stillWaiting := tbl.waiting[waiter]
		tbl.waitMu.Unlock()
		if stillWaiting {
			t.Fatal("expected waiter removed from tbl.waiting after last holder released")
		}
		got, _, deadlock, closed := tbl.tryAcquireCoreWithWait(key, waiter, RowLockModeUpdate, true, true)
		if !got || deadlock || closed {
			t.Fatalf("expected waiter to acquire after all 6 holders released: got=%v deadlock=%v closed=%v", got, deadlock, closed)
		}
		tbl.waitMu.Lock()
		_, stillWaiting = tbl.waiting[waiter]
		tbl.waitMu.Unlock()
		if stillWaiting {
			t.Fatal("expected waiter absent from tbl.waiting after acquire")
		}
		tbl.releaseOne(waiter, key)
	})
}

func TestW27_2_NativeMutationCustodyInline2Cols(t *testing.T) {
	if got := len(nativeMutationCustody{}.inlineDomains); got != 2 {
		t.Fatalf("inlineDomains len=%d want 2", got)
	}
	if got := len(nativeMutationCustody{}.inlineCollections); got != 2 {
		t.Fatalf("inlineCollections len=%d want 2", got)
	}

	dir := t.TempDir()
	owner, m, _, _ := nativeTemplateV1Fixture(t, dir)
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	probe, err := m.nativeJSON.Capture("docs_tpl")
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	alloc := probe.capture.NativeAllocator()
	budget, hasBudget := alloc.(nativeHNSWAdmissionBudget)
	if !hasBudget {
		t.Fatal("expected allocator to expose COWBudget Stats")
	}

	baseCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeMutationCustody{}))) +
		memtable.COWAllocationCharge(uint64(unsafe.Sizeof(backenddb.NativePublicationResources{}))) +
		memtable.COWAllocationCharge(uint64(unsafe.Sizeof(rootpublication.StableResourceSetBuilder{}))) +
		memtable.COWAllocationCharge(uint64(unsafe.Sizeof(rootpublication.StableResourceSet{}))) +
		preparedSemanticStreamMapEntryReserveBytes

	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)

	cases := []struct {
		domains     int
		collections int
		wantOvDom   bool
		wantOvCol   bool
	}{
		{0, 0, false, false},
		{1, 1, false, false},
		{1, 2, false, false},
		{2, 2, false, false},
		{3, 2, true, false},
		{2, 3, false, true},
		{3, 3, true, true},
	}

	for _, tc := range cases {
		t.Run(fmt.Sprintf("d%d_c%d", tc.domains, tc.collections), func(t *testing.T) {
			var domOv, colOv uint64
			if tc.wantOvDom {
				domOv = memtable.COWAllocationCharge(uint64(tc.domains) * uint64(unsafe.Sizeof(uintptr(0))))
			}
			if tc.wantOvCol {
				colOv = memtable.COWAllocationCharge(uint64(tc.collections) * uint64(unsafe.Sizeof(uintptr(0))))
			}
			wantDelta := baseCharge + domOv + colOv

			before := budget.Stats()
			w, err := newNativeMutationCustody(tc.domains, tc.collections, alloc)
			if err != nil {
				t.Fatalf("newNativeMutationCustody: %v", err)
			}
			during := budget.Stats()
			gotDelta := during.ExternalBytes - before.ExternalBytes
			if gotDelta != wantDelta {
				t.Fatalf("ExternalBytes delta=%d want %d (base=%d domOv=%d colOv=%d)",
					gotDelta, wantDelta, baseCharge, domOv, colOv)
			}
			if cap(w.domains) != tc.domains {
				t.Fatalf("cap(w.domains)=%d want %d", cap(w.domains), tc.domains)
			}
			if cap(w.collections) != tc.collections {
				t.Fatalf("cap(w.collections)=%d want %d", cap(w.collections), tc.collections)
			}
			if tc.domains > 0 {
				usingInline := unsafe.SliceData(w.domains) == &w.inlineDomains[0]
				if usingInline == tc.wantOvDom {
					t.Fatalf("domains inline=%v wantOverflow=%v", usingInline, tc.wantOvDom)
				}
			}
			if tc.collections > 0 {
				usingInline := unsafe.SliceData(w.collections) == &w.inlineCollections[0]
				if usingInline == tc.wantOvCol {
					t.Fatalf("collections inline=%v wantOverflow=%v", usingInline, tc.wantOvCol)
				}
			}

			// Adopt concrete domain/collection descriptors so FinishSemanticCleanup
			// genuinely exercises releasing and clearing populated inline slots.
			for i := 0; i < tc.domains; i++ {
				d := &nativeDomainState{}
				d.refs.Store(1)
				w.adoptDomain(d)
			}
			for i := 0; i < tc.collections; i++ {
				c := &nativeCollectionState{}
				c.refs.Store(1)
				w.adoptCollection(c)
			}
			if !tc.wantOvDom {
				for i := 0; i < tc.domains; i++ {
					if w.inlineDomains[i] == nil {
						t.Fatalf("expected inlineDomains[%d] populated before Finish", i)
					}
				}
			}
			if !tc.wantOvCol {
				for i := 0; i < tc.collections; i++ {
					if w.inlineCollections[i] == nil {
						t.Fatalf("expected inlineCollections[%d] populated before Finish", i)
					}
				}
			}

			// Verify FinishSemanticCleanup clears all inline slots and refunds exact budget.
			rec := w.ReleaseNativeCustody()
			comp, err := rec.Finish()
			if err != nil {
				t.Fatalf("Finish: %v", err)
			}
			for i := range w.inlineDomains {
				if w.inlineDomains[i] != nil {
					t.Fatalf("inlineDomains[%d] not cleared after Finish", i)
				}
			}
			for i := range w.inlineCollections {
				if w.inlineCollections[i] != nil {
					t.Fatalf("inlineCollections[%d] not cleared after Finish", i)
				}
			}
			comp.Complete()
			after := budget.Stats()
			if after.ExternalBytes != before.ExternalBytes || after.ExternalLeases != before.ExternalLeases {
				t.Fatalf("budget mismatch after Complete: before=%+v after=%+v", before, after)
			}
		})
	}

	// Verify 0 overflow slice allocations for (1,2) / (2,2) vs >=1 overflow slice allocation for (2,3).
	measureCycleAllocs := func(domains, collections int) float64 {
		// Warm pool.
		w, err := newNativeMutationCustody(domains, collections, alloc)
		if err != nil {
			t.Fatalf("warm newNativeMutationCustody(%d,%d): %v", domains, collections, err)
		}
		comp, err := w.ReleaseNativeCustody().Finish()
		if err != nil {
			t.Fatalf("warm Finish(%d,%d): %v", domains, collections, err)
		}
		comp.Complete()
		return testing.AllocsPerRun(200, func() {
			w, err := newNativeMutationCustody(domains, collections, alloc)
			if err != nil {
				t.Fatalf("newNativeMutationCustody(%d,%d): %v", domains, collections, err)
			}
			comp, err := w.ReleaseNativeCustody().Finish()
			if err != nil {
				t.Fatalf("Finish(%d,%d): %v", domains, collections, err)
			}
			comp.Complete()
		})
	}

	allocs12 := measureCycleAllocs(1, 2)
	allocs22 := measureCycleAllocs(2, 2)
	allocs23 := measureCycleAllocs(2, 3)
	if allocs12 != allocs22 {
		t.Fatalf("expected identical allocs/op for (1,2)=%.2f and (2,2)=%.2f", allocs12, allocs22)
	}
	if allocs23 < allocs22+1 {
		t.Fatalf("expected overflow (2,3)=%.2f to allocate at least 1 more slice than inline (2,2)=%.2f", allocs23, allocs22)
	}
}

func BenchmarkW27_2_CollectBlockersInline(b *testing.B) {
	setup := func(n int) (*txnRowLockTable, txnKeyID, *Transaction) {
		key := txnKeyID{collection: "c", docID: "hot"}
		tbl := &txnRowLockTable{}
		if n == 1 {
			owner := &Transaction{}
			if got, _, _, _ := tbl.tryAcquireCoreWithWait(key, owner, RowLockModeUpdate, true, true); !got {
				b.Fatal("expected owner acquire")
			}
			pre := &Transaction{}
			if got, _, _, _ := tbl.tryAcquireCoreWithWait(key, pre, RowLockModeUpdate, true, true); got {
				b.Fatal("expected pre waiter block")
			}
		} else {
			for i := 0; i < n-1; i++ {
				h := &Transaction{}
				if got, _, _, _ := tbl.tryAcquireCoreWithWait(key, h, RowLockModeShare, true, true); !got {
					b.Fatal("expected share holder acquire")
				}
			}
			// Enqueue one Update waiter to push entry onto contended queue path?
			// No, an exclusive barrier would truncate the scan at 1 blocker.
			// Directly insert a Share queue node so collectBlockersLocked walks
			// through the queue node AND all n-1 Share holders.
			s := &tbl.shards[txnRowLockShardIndex(key)]
			s.mu.Lock()
			entry := s.locks[key]
			pre := &txnRowLockQueueNode{
				tx:            &Transaction{},
				mode:          RowLockModeShare,
				checkDeadlock: true,
			}
			entry.enqueueTail(pre)
			s.mu.Unlock()
		}
		return tbl, key, &Transaction{}
	}

	for _, n := range []int{1, 2, 4, 5} {
		b.Run(fmt.Sprintf("blockers=%d", n), func(b *testing.B) {
			tbl, key, waiter := setup(n)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				acquired, _, _, _ := tbl.tryAcquireCoreWithWait(key, waiter, RowLockModeUpdate, true, true)
				if acquired {
					b.Fatal("expected contended wait")
				}
				tbl.clearWait(waiter)
			}
		})
	}
}

func BenchmarkW27_2_CustodyInline2Cols(b *testing.B) {
	dir := b.TempDir()
	owner, m, _, _ := nativeTemplateV1Fixture(b, dir)
	if err := owner.Checkpoint(); err != nil {
		b.Fatalf("Checkpoint: %v", err)
	}
	probe, err := m.nativeJSON.Capture("docs_tpl")
	if err != nil {
		b.Fatal(err)
	}
	defer probe.Close()
	alloc := probe.capture.NativeAllocator()

	for _, tc := range []struct {
		name        string
		domains     int
		collections int
	}{
		{"d1_c2", 1, 2},
		{"d2_c2", 2, 2},
		{"d1_c3", 1, 3},
	} {
		b.Run(tc.name, func(b *testing.B) {
			w, err := newNativeMutationCustody(tc.domains, tc.collections, alloc)
			if err != nil {
				b.Fatalf("warm newNativeMutationCustody: %v", err)
			}
			comp, err := w.ReleaseNativeCustody().Finish()
			if err != nil {
				b.Fatalf("warm Finish: %v", err)
			}
			comp.Complete()

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				w, err := newNativeMutationCustody(tc.domains, tc.collections, alloc)
				if err != nil {
					b.Fatalf("newNativeMutationCustody: %v", err)
				}
				comp, err := w.ReleaseNativeCustody().Finish()
				if err != nil {
					b.Fatalf("Finish: %v", err)
				}
				comp.Complete()
			}
		})
	}
}
