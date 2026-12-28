package caching

import (
	"context"
	"errors"
	"reflect"
	"runtime/debug"
	"strconv"
	"sync"
	"testing"
	"time"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/rootpublication"
)

type testDummySealTarget struct{}

func (testDummySealTarget) BindAcceptedPhysicalSeal(rootpublication.PhysicalSealReceipt) {}

type testDummyCustody struct {
	record *rootpublication.SemanticCleanup
}

func (c *testDummyCustody) ReleaseNativeCustody() *rootpublication.SemanticCleanup {
	return c.record
}

func statUint64OrFail(t *testing.T, stats map[string]string, key string) uint64 {
	t.Helper()
	raw, ok := stats[key]
	if !ok {
		t.Fatalf("missing stat key %q", key)
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		t.Fatalf("invalid uint64 stat %q=%q: %v", key, raw, err)
	}
	return v
}

func TestW27_3_CowNativeOwnerPoolSafetyAndStats(t *testing.T) {
	t.Run("acquire_release_reuse_scrub_and_budget", func(t *testing.T) {
		db, _ := w13_4_openRefreshNativeCutFixtureTB(t)
		ownerAuth := db.cow.txnOwner
		capture, err := db.CaptureNativeCut()
		if err != nil {
			t.Fatalf("CaptureNativeCut: %v", err)
		}
		defer func() { _ = capture.Close() }()

		batchHandle := db.NewBatchWithSize(0)
		defer func() { _ = batchHandle.Close() }()

		prevGC := debug.SetGCPercent(-1)
		defer debug.SetGCPercent(prevGC)

		baseStats := db.COWMemoryStats()
		state := newTestSemanticState(nil)
		var first *cowNativeOwner
		reused := 0
		const iters = 64
		for i := 0; i < iters; i++ {
			state.Retain()
			pub := backenddb.NativePreparedPublication{
				Basis:         capture.State(),
				State:         state,
				StartSequence: capture.LogicalSequence(),
			}
			if err := batchHandle.SetNativeSemanticPublication(ownerAuth, &pub); err != nil {
				t.Fatalf("iter %d SetNativeSemanticPublication: %v", i, err)
			}
			got := batchHandle.cowState.native
			if got == nil || !got.pooled.Load() {
				t.Fatalf("iter %d expected pooled cowNativeOwner", i)
			}
			if first == nil {
				first = got
			} else if got == first {
				reused++
			}
			if err := batchHandle.releaseNativePublication(); err != nil {
				t.Fatalf("iter %d releaseNativePublication: %v", i, err)
			}
			// Double-release must be a no-op (never double-Put).
			if got.pooled.Load() {
				t.Fatalf("iter %d expected pooled flag cleared after releaseNativePublication", i)
			}
			got.releaseAfterComplete()
			if got.pooled.Load() {
				t.Fatalf("iter %d expected pooled flag to remain false after second release", i)
			}
		}
		t.Logf("observed %d/%d cowNativeOwnerPool pointer reuses", reused, iters-1)

		afterStats := db.COWMemoryStats()
		if afterStats.ExternalBytes != baseStats.ExternalBytes {
			t.Fatalf("ExternalBytes delta: got %d want %d", afterStats.ExternalBytes, baseStats.ExternalBytes)
		}
		if afterStats.ExternalLeases != baseStats.ExternalLeases {
			t.Fatalf("ExternalLeases delta: got %d want %d", afterStats.ExternalLeases, baseStats.ExternalLeases)
		}
	})

	t.Run("scrub_all_fields_after_complete_and_no_double_put", func(t *testing.T) {
		db, _ := w13_4_openRefreshNativeCutFixtureTB(t)
		c := db.cow
		ownerCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowNativeOwner{})))
		baseStats := db.COWMemoryStats()
		lease, err := c.budget.AcquireExternalValue(ownerCharge)
		if err != nil {
			t.Fatalf("AcquireExternalValue: %v", err)
		}
		sealLease, err := c.budget.AdmitNativeBytes(backenddb.NativeSealReceiptAllocationBytes())
		if err != nil {
			lease.Close()
			t.Fatalf("AdmitNativeBytes: %v", err)
		}
		seal := backenddb.NewNativeSealReceipt(sealLease)
		heldStats := db.COWMemoryStats()
		var spare rootpublication.AcceptedTicket
		var walReq cowNativeCommandWALRequest
		var dummyPlan backenddb.NativePreparedPublication
		o := acquireCOWNativeOwner(c, &dummyPlan, &testDummyCustody{}, nil, lease)
		o.sealTarget = testDummySealTarget{}
		o.sealReceipt = seal
		o.barrierSpareSlot = &spare
		o.commandWALReq = &walReq
		dummyState := newTestSemanticState(nil)
		defer func() {
			if rec := dummyState.Release(); rec != nil {
				c.semanticMu.Lock()
				c.enqueueSemanticLocked(rec)
				c.semanticMu.Unlock()
				c.wakeSemanticCleanup()
			}
		}()
		o.failedResult = backenddb.NativeFinalizedPublication{State: dummyState}
		// Detach opening/plan aliases before detachAcceptedCleanup.
		o.plan = nil

		_, _, comp, err := o.detachAcceptedCleanup()
		if err != nil {
			t.Fatalf("detachAcceptedCleanup: %v", err)
		}
		// While completion has not run, both owner and seal leases MUST still be held.
		midStats := db.COWMemoryStats()
		if midStats.ExternalLeases != heldStats.ExternalLeases {
			t.Fatalf("expected leases held before Complete: got %d want %d", midStats.ExternalLeases, heldStats.ExternalLeases)
		}
		if midStats.ExternalBytes != heldStats.ExternalBytes {
			t.Fatalf("expected bytes held before Complete: got %d want %d", midStats.ExternalBytes, heldStats.ExternalBytes)
		}
		if midStats.ExternalBytes < baseStats.ExternalBytes+ownerCharge {
			t.Fatalf("expected at least owner charge (%d) held before Complete: got delta %d", ownerCharge, midStats.ExternalBytes-baseStats.ExternalBytes)
		}
		if !o.pooled.Load() {
			t.Fatal("expected pooled flag true before releaseAfterComplete")
		}

		prevGC := debug.SetGCPercent(-1)
		defer debug.SetGCPercent(prevGC)

		comp.Complete()
		if refund := seal.ReleaseNativeSeal(); refund != nil {
			refund.Close()
		}
		afterCompleteStats := db.COWMemoryStats()
		if afterCompleteStats.ExternalLeases != baseStats.ExternalLeases || afterCompleteStats.ExternalBytes != baseStats.ExternalBytes {
			t.Fatalf("expected zero COWBudget delta after Complete: got (%d,%d) want (%d,%d)",
				afterCompleteStats.ExternalLeases, afterCompleteStats.ExternalBytes,
				baseStats.ExternalLeases, baseStats.ExternalBytes)
		}

		// Return once and verify every single field was scrubbed.
		o.releaseAfterComplete()
		if o.cache != nil || o.plan != nil || o.custody != nil || o.opening != nil ||
			o.lease != (memtable.COWExternalLease{}) || o.failed != nil ||
			!reflect.ValueOf(o.failedResult).IsZero() ||
			o.sealTarget != nil || o.sealReceipt != nil || o.barrierSpareSlot != nil ||
			o.commandWALReq != nil || o.pooled.Load() {
			t.Fatalf("cowNativeOwner not fully scrubbed after releaseAfterComplete: %+v", o)
		}

		// Second call must be a safe no-op (pooled already CAS'd to false) and
		// leave every field scrubbed without panicking or double-Putting.
		o.releaseAfterComplete()
		if o.cache != nil || o.plan != nil || o.custody != nil || o.opening != nil ||
			o.lease != (memtable.COWExternalLease{}) || o.failed != nil ||
			!reflect.ValueOf(o.failedResult).IsZero() ||
			o.sealTarget != nil || o.sealReceipt != nil || o.barrierSpareSlot != nil ||
			o.commandWALReq != nil || o.pooled.Load() {
			t.Fatalf("cowNativeOwner changed after idempotent second releaseAfterComplete: %+v", o)
		}
	})

	t.Run("failed_and_unpooled_owners_not_recycled", func(t *testing.T) {
		db, _ := w13_4_openRefreshNativeCutFixtureTB(t)
		c := db.cow
		prevGC := debug.SetGCPercent(-1)
		defer debug.SetGCPercent(prevGC)

		// Failed pooled owner.
		lease, err := c.budget.AcquireExternalValue(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowNativeOwner{}))))
		if err != nil {
			t.Fatalf("AcquireExternalValue: %v", err)
		}
		failedOwner := acquireCOWNativeOwner(c, nil, nil, nil, lease)
		failedOwner.failed = errors.New("terminal failure")
		failedOwner.releaseAfterComplete()
		if _, _, _, detachErr := failedOwner.detachAcceptedCleanup(); !errors.Is(detachErr, failedOwner.failed) {
			t.Fatalf("expected detachAcceptedCleanup to preserve failure, got %v", detachErr)
		}
		// Clean up failedOwner's lease explicitly for test hygiene.
		lease.Close()

		// Parked owner via parkAssignedNative must clear pooled and not recycle.
		batchHandle := db.NewBatchWithSize(0)
		defer func() { _ = batchHandle.Close() }()
		capture, err := db.CaptureNativeCut()
		if err != nil {
			t.Fatalf("CaptureNativeCut: %v", err)
		}
		defer func() { _ = capture.Close() }()
		state := newTestSemanticState(nil)
		state.Retain()
		pub := backenddb.NativePreparedPublication{
			Basis:         capture.State(),
			State:         state,
			StartSequence: capture.LogicalSequence(),
		}
		if err := batchHandle.SetNativeSemanticPublication(c.txnOwner, &pub); err != nil {
			t.Fatalf("SetNativeSemanticPublication: %v", err)
		}
		parked, opening := batchHandle.parkAssignedNative(nil, errors.New("parked failure"))
		if parked == nil {
			t.Fatal("expected parked owner")
		}
		if parked.pooled.Load() {
			t.Fatal("parkAssignedNative must clear pooled flag")
		}
		parked.releaseAfterComplete()
		if err := batchHandle.drainAssignedNative(nil, opening, nil, nil); err != nil {
			t.Fatalf("drainAssignedNative: %v", err)
		}
		parked.lease.Close()
		if rec := state.Release(); rec != nil {
			c.semanticMu.Lock()
			c.enqueueSemanticLocked(rec)
			c.semanticMu.Unlock()
			c.wakeSemanticCleanup()
		}

		// Direct unpooled owner must never enter the pool.
		unpooled := &cowNativeOwner{}
		unpooled.releaseAfterComplete()

		for i := 0; i < 8; i++ {
			got := cowNativeOwnerPool.Get().(*cowNativeOwner)
			if got == failedOwner || got == parked || got == unpooled {
				t.Fatalf("non-recyclable owner returned from pool: %p", got)
			}
		}
	})

	t.Run("cow_stats_semantic_counters", func(t *testing.T) {
		db, _ := w13_4_openRefreshNativeCutFixtureTB(t)
		c := db.cow
		if err := db.JoinNativeSemanticCleanupForTest(); err != nil {
			t.Fatalf("initial JoinNativeSemanticCleanupForTest: %v", err)
		}
		stats := make(map[string]string)
		db.cowStatsInto(stats)
		baseEnq := statUint64OrFail(t, stats, "treedb.cache.cow.semantic_enqueued_total")
		baseComp := statUint64OrFail(t, stats, "treedb.cache.cow.semantic_completed_total")
		basePend := statUint64OrFail(t, stats, "treedb.cache.cow.semantic_pending")
		baseFail := statUint64OrFail(t, stats, "treedb.cache.cow.semantic_failed")
		if basePend != 0 || baseEnq != baseComp || baseFail != 0 {
			t.Fatalf("unexpected baseline semantic stats: enq=%d comp=%d pend=%d fail=%d",
				baseEnq, baseComp, basePend, baseFail)
		}

		started := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		closeRelease := func() {
			releaseOnce.Do(func() {
				close(release)
			})
		}
		defer closeRelease()
		blocked := newTestSemanticState(func() error {
			close(started)
			<-release
			return nil
		})
		queued := newTestSemanticState(nil)

		c.semanticMu.Lock()
		c.enqueueSemanticLocked(blocked.Release())
		c.enqueueSemanticLocked(queued.Release())
		c.semanticMu.Unlock()

		// Before worker drains, pending must be 2.
		clear(stats)
		db.cowStatsInto(stats)
		if gotEnq, gotComp, gotPend, gotFail :=
			statUint64OrFail(t, stats, "treedb.cache.cow.semantic_enqueued_total"),
			statUint64OrFail(t, stats, "treedb.cache.cow.semantic_completed_total"),
			statUint64OrFail(t, stats, "treedb.cache.cow.semantic_pending"),
			statUint64OrFail(t, stats, "treedb.cache.cow.semantic_failed"); gotEnq != baseEnq+2 || gotComp != baseComp || gotPend != 2 || gotFail != 0 {
			t.Fatalf("queued semantic stats: enq=%d comp=%d pend=%d fail=%d (base %d/%d)",
				gotEnq, gotComp, gotPend, gotFail, baseEnq, baseComp)
		}

		c.wakeSemanticCleanup()
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			closeRelease()
			t.Fatal("semantic cleanup worker did not start blocked record")
		}

		// While blocked is running, neither record has incremented semanticCompleted.
		clear(stats)
		db.cowStatsInto(stats)
		if gotPend := statUint64OrFail(t, stats, "treedb.cache.cow.semantic_pending"); gotPend != 2 {
			closeRelease()
			t.Fatalf("in-flight semantic_pending=%d want 2", gotPend)
		}

		closeRelease()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := db.joinSemanticCleanupFrontierContext(ctx); err != nil {
			t.Fatalf("joinSemanticCleanupFrontierContext: %v", err)
		}
		clear(stats)
		db.cowStatsInto(stats)
		if gotEnq, gotComp, gotPend, gotFail :=
			statUint64OrFail(t, stats, "treedb.cache.cow.semantic_enqueued_total"),
			statUint64OrFail(t, stats, "treedb.cache.cow.semantic_completed_total"),
			statUint64OrFail(t, stats, "treedb.cache.cow.semantic_pending"),
			statUint64OrFail(t, stats, "treedb.cache.cow.semantic_failed"); gotEnq != baseEnq+2 || gotComp != baseComp+2 || gotPend != 0 || gotFail != 0 {
			t.Fatalf("drained semantic stats: enq=%d comp=%d pend=%d fail=%d (base %d/%d)",
				gotEnq, gotComp, gotPend, gotFail, baseEnq, baseComp)
		}

		// Simulate a parked failed cleanup record and verify semantic_failed == 1.
		var failedRec rootpublication.SemanticCleanup
		failedRec.Err = errors.New("synthetic semantic failure")
		c.semanticMu.Lock()
		prevFailed := c.semanticFailed
		c.semanticFailed = &failedRec
		c.semanticMu.Unlock()
		defer func() {
			c.semanticMu.Lock()
			c.semanticFailed = prevFailed
			c.semanticMu.Unlock()
		}()
		clear(stats)
		db.cowStatsInto(stats)
		if gotFail := statUint64OrFail(t, stats, "treedb.cache.cow.semantic_failed"); gotFail != 1 {
			t.Fatalf("expected semantic_failed=1, got %d", gotFail)
		}
	})
}

func BenchmarkW27_3_CowNativeOwnerLifecycle(b *testing.B) {
	db, _ := w13_4_openRefreshNativeCutFixtureTB(b)
	owner := db.cow.txnOwner
	capture, err := db.CaptureNativeCut()
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = capture.Close() }()
	batchHandle := db.NewBatchWithSize(0)
	defer func() { _ = batchHandle.Close() }()
	state := newTestSemanticState(nil)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		state.Retain()
		pub := backenddb.NativePreparedPublication{
			Basis:         capture.State(),
			State:         state,
			StartSequence: capture.LogicalSequence(),
		}
		if err := batchHandle.SetNativeSemanticPublication(owner, &pub); err != nil {
			b.Fatal(err)
		}
		if err := batchHandle.releaseNativePublication(); err != nil {
			b.Fatal(err)
		}
	}
}
