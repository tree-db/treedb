package caching

import (
	"bytes"
	"fmt"
	"testing"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/transactionowner"
	"treedb.dev/internal/valuelog"
)

func TestCOWGroupedValueCursor_W10_DetachedCOWBudgetComplianceAndZeroLeak(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityWALOffRelaxed,
		ValueLog: backenddb.ValueLogOptions{
			PointerThreshold:         64,
			GroupedFrameCacheEntries: -1,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	owner := transactionowner.New()
	if err := backend.BindPrivateCOWOwner(owner); err != nil {
		_ = backend.Close()
		t.Fatal(err)
	}
	db, err := Open(dir, backend, Options{
		TransactionOwner:         owner,
		DisableWAL:               true,
		AllowUnsafe:              true,
		RelaxedSync:              true,
		MemtableMode:             "cow_btree",
		FlushThreshold:           1 << 30,
		ValueLogPointerThreshold: 64,
		ValueLogCompression:      uint8(vlogCompressionBlock),
		ValueLogBlockCodec:       uint8(valuelog.BlockCodecMinLZ),
	})
	if err != nil {
		_ = backend.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := backend.BindNativeSemanticBridge(owner, db); err != nil {
		t.Fatal(err)
	}

	// Write two distinct checkpoints so values land in at least two different
	// value-log segments (distinct FileIDs -> distinct cursor slots).
	// Checkpoint 1 writes large grouped frames (~256 KiB); Checkpoint 2 writes
	// a small grouped frame (~2 KiB) so evicting Checkpoint 1's detached pin
	// frees far more COWBudget headroom than Checkpoint 2's decoder needs.
	want := make(map[string][]byte, 272)
	largePad := bytes.Repeat([]byte("w10-large-frame-"), 128) // ~2 KiB/value
	for start := 0; start < 256; start += 128 {
		b := db.NewBatch()
		for i := start; i < start+128; i++ {
			k := fmt.Sprintf("k1-%05d", i)
			v := append([]byte(fmt.Sprintf("v1-%05d-", i)), largePad...)
			want[k] = v
			if err := b.Set([]byte(k), v); err != nil {
				_ = b.Close()
				t.Fatal(err)
			}
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			t.Fatal(err)
		}
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 1: %v", err)
	}

	smallPad := bytes.Repeat([]byte("w10-small-"), 16) // ~160 B/value
	b2 := db.NewBatch()
	for i := 0; i < 16; i++ {
		k := fmt.Sprintf("k2-%05d", i)
		v := append([]byte(fmt.Sprintf("v2-%05d-", i)), smallPad...)
		want[k] = v
		if err := b2.Set([]byte(k), v); err != nil {
			_ = b2.Close()
			t.Fatal(err)
		}
	}
	if err := b2.Write(); err != nil {
		_ = b2.Close()
		t.Fatal(err)
	}
	if err := b2.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 2: %v", err)
	}
	if err := backend.ActivateNativeSemanticOwner(); err != nil {
		t.Fatalf("ActivateNativeSemanticOwner: %v", err)
	}

	// Capture physical pointers from the settled backend snapshot across
	// distinct grouped frames and cursor slots.
	capIface, err := backend.CaptureNativeSemanticState()
	if err != nil {
		t.Fatalf("CaptureNativeSemanticState: %v", err)
	}
	defer capIface.Close()
	capObj := capIface.(*NativeSemanticCapture)

	snap := capObj.Snapshot()
	type kvPtr struct {
		key string
		ptr page.ValuePtr
	}
	var ptrs1, ptrs2 []kvPtr
	for i := 0; i < 256; i++ {
		k := fmt.Sprintf("k1-%05d", i)
		entry, err := snap.GetEntryExact([]byte(k))
		if err != nil {
			t.Fatalf("GetEntryExact(%s): %v", k, err)
		}
		if entry.Flags&node.FlagPointer != 0 && page.ValuePtrIsGrouped(entry.ValuePtr) {
			ptrs1 = append(ptrs1, kvPtr{key: k, ptr: entry.ValuePtr})
		}
	}
	for i := 0; i < 16; i++ {
		k := fmt.Sprintf("k2-%05d", i)
		entry, err := snap.GetEntryExact([]byte(k))
		if err != nil {
			t.Fatalf("GetEntryExact(%s): %v", k, err)
		}
		if entry.Flags&node.FlagPointer != 0 && page.ValuePtrIsGrouped(entry.ValuePtr) {
			ptrs2 = append(ptrs2, kvPtr{key: k, ptr: entry.ValuePtr})
		}
	}
	if len(ptrs1) < 64 || len(ptrs2) < 4 {
		t.Fatalf("expected grouped pointers in both checkpoints, got ptrs1=%d ptrs2=%d", len(ptrs1), len(ptrs2))
	}
	// Locate a pointer from Checkpoint 2 that maps to a distinct cursor slot
	// from ptrs1[0] so ptrs1[0]'s detached pin remains held when borrowing it.
	slot1 := cowGroupedValueCursorSlot(ptrs1[0].ptr.FileID)
	var otherSlotPtr kvPtr
	for _, item := range ptrs2 {
		if cowGroupedValueCursorSlot(item.ptr.FileID) != slot1 {
			otherSlotPtr = item
			break
		}
	}
	if otherSlotPtr.key == "" {
		t.Fatalf("expected Checkpoint 2 pointer on a distinct cursor slot from slot %d (fileID=%d)", slot1, ptrs1[0].ptr.FileID)
	}
	ptrs := append(append([]kvPtr(nil), ptrs1...), ptrs2...)

	// Verify *nativeConditionalTxn also exposes OpenNativeGroupedValueCursor.
	condTxn, err := backend.BeginNativeConditionalTxn()
	if err != nil {
		t.Fatalf("BeginNativeConditionalTxn: %v", err)
	}
	txnCur := condTxn.(*nativeConditionalTxn).OpenNativeGroupedValueCursor()
	if txnCur == nil {
		_ = condTxn.Close()
		t.Fatal("expected non-nil OpenNativeGroupedValueCursor on *nativeConditionalTxn")
	}
	if got, ok, err := txnCur.BorrowGroupedValue(ptrs[0].ptr); err != nil || !ok || !bytes.Equal(got, want[ptrs[0].key]) {
		txnCur.Close()
		_ = condTxn.Close()
		t.Fatalf("txn cursor borrow failed: ok=%v err=%v", ok, err)
	}
	txnCur.Close()
	if err := condTxn.Close(); err != nil {
		t.Fatalf("condTxn.Close: %v", err)
	}

	// Warm the read workspace across all stripes once so subsequent
	// ReservedBytes deltas isolate detached cursor pin leases cleanly.
	warmCur := capObj.OpenNativeGroupedValueCursor()
	if warmCur == nil {
		t.Fatal("expected non-nil OpenNativeGroupedValueCursor")
	}
	for _, item := range ptrs {
		got, ok, err := warmCur.BorrowGroupedValue(item.ptr)
		if err != nil || !ok || !bytes.Equal(got, want[item.key]) {
			warmCur.Close()
			t.Fatalf("warm borrow %s failed: ok=%v err=%v", item.key, ok, err)
		}
	}
	warmCur.Close()

	baseReserved := db.cow.budget.Stats().ReservedBytes

	// 1. Open cursor with groupedFrameCache disabled: detached pin must charge
	// COWBudget while active and refund to exact baseline on Close().
	cur := capObj.OpenNativeGroupedValueCursor().(*cowGroupedValueCursor)
	for _, item := range ptrs {
		got, ok, err := cur.BorrowGroupedValue(item.ptr)
		if err != nil || !ok {
			cur.Close()
			t.Fatalf("borrow %s failed: ok=%v err=%v", item.key, ok, err)
		}
		if !bytes.Equal(got, want[item.key]) {
			cur.Close()
			t.Fatalf("borrow %s value mismatch", item.key)
		}
	}
	if cur.detachedCharge == 0 {
		cur.Close()
		t.Fatal("expected cur.detachedCharge > 0 with groupedFrameCache disabled")
	}
	if cur.detachedCharge > cur.maxDetachedBytes {
		cur.Close()
		t.Fatalf("cur.detachedCharge=%d exceeded maxDetachedBytes=%d", cur.detachedCharge, cur.maxDetachedBytes)
	}
	duringReserved := db.cow.budget.Stats().ReservedBytes
	if duringReserved < baseReserved+cur.detachedCharge {
		cur.Close()
		t.Fatalf("COWBudget did not reflect detached charge: during=%d base=%d detached=%d", duringReserved, baseReserved, cur.detachedCharge)
	}
	cur.Close()
	if got := db.cow.budget.Stats().ReservedBytes; got != baseReserved {
		t.Fatalf("detached cursor leaked COWBudget bytes: after=%d want=%d", got, baseReserved)
	}

	// 2. Under saturated COWBudget (leaving 8 KiB headroom), detached admission
	// must stay strictly within MaxInFlightBytes, release prior detached slots
	// on retry, decline cleanly if still over budget, and leak 0 bytes on Close.
	cur2 := capObj.OpenNativeGroupedValueCursor().(*cowGroupedValueCursor)
	if _, ok, err := cur2.BorrowGroupedValue(ptrs1[0].ptr); err != nil || !ok {
		cur2.Close()
		t.Fatalf("initial cur2 borrow failed: ok=%v err=%v", ok, err)
	}
	stats := db.cow.budget.Stats()
	limit := db.cow.budget.Limits().MaxInFlightBytes
	const headroom = uint64(8 << 10)
	var filler interface{ Close() }
	if limit > stats.ReservedBytes+headroom+1024 {
		lease, err := db.cow.budget.AcquireExternal(limit - stats.ReservedBytes - headroom)
		if err != nil {
			cur2.Close()
			t.Fatalf("AcquireExternal filler: %v", err)
		}
		filler = lease
	}
	val, ok, err := cur2.BorrowGroupedValue(otherSlotPtr.ptr)
	if err != nil {
		if filler != nil {
			filler.Close()
		}
		cur2.Close()
		t.Fatalf("tight-budget borrow returned error: %v", err)
	}
	if ok && !bytes.Equal(val, want[otherSlotPtr.key]) {
		if filler != nil {
			filler.Close()
		}
		cur2.Close()
		t.Fatal("tight-budget borrow returned corrupt value")
	}
	if got := db.cow.budget.Stats().ReservedBytes; got > limit {
		if filler != nil {
			filler.Close()
		}
		cur2.Close()
		t.Fatalf("COWBudget exceeded MaxInFlightBytes: reserved=%d limit=%d", got, limit)
	}
	cur2.Close()
	if filler != nil {
		filler.Close()
	}
	if got := db.cow.budget.Stats().ReservedBytes; got != baseReserved {
		t.Fatalf("COWBudget leaked after tight-budget close: reserved=%d want=%d", got, baseReserved)
	}

	// 3. When frame 1's detached pin in slot1 consumes COWBudget headroom
	// needed by frame 2's workspace/decoder admission in slot2 (simulated by
	// holding frame 2's physical lane lock and leaving < inspectCharge of
	// headroom), BorrowGroupedValue must evict frame 1's detached pin and retry
	// cleanly instead of failing with ErrCOWCapacity.
	cur3 := capObj.OpenNativeGroupedValueCursor().(*cowGroupedValueCursor)
	if _, ok, err := cur3.BorrowGroupedValue(ptrs1[0].ptr); err != nil || !ok {
		cur3.Close()
		t.Fatalf("initial cur3 borrow failed: ok=%v err=%v", ok, err)
	}
	if cur3.detachedCharge == 0 {
		cur3.Close()
		t.Fatal("expected cur3.detachedCharge > 0 after frame 1 borrow")
	}
	laneMu, _, locked := db.cow.tryLockPhysicalLane(cowValuePtrStripe(otherSlotPtr.ptr))
	if !locked {
		cur3.Close()
		t.Fatal("expected uncontended physical lane lock for frame 2")
	}
	stats3 := db.cow.budget.Stats()
	inspectCharge := cowReadWorkspaceInspectionCharge()
	var tightFiller interface{ Close() }
	if limit > stats3.ReservedBytes+inspectCharge {
		// Leave headroom strictly smaller than inspectCharge so the first
		// attempt hits ErrCOWCapacity while slot1 holds its large detached pin,
		// and succeeds once cur3 evicts slot1 and retries.
		fillerBytes := limit - stats3.ReservedBytes - (inspectCharge / 2)
		lease, err := db.cow.budget.AcquireExternal(fillerBytes)
		if err != nil {
			laneMu.Unlock()
			cur3.Close()
			t.Fatalf("AcquireExternal tightFiller: %v", err)
		}
		tightFiller = lease
	}
	val3, ok3, err3 := cur3.BorrowGroupedValue(otherSlotPtr.ptr)
	laneMu.Unlock()
	if tightFiller != nil {
		tightFiller.Close()
	}
	if err3 != nil {
		cur3.Close()
		t.Fatalf("BorrowGroupedValue should evict prior detached pin and retry on ErrCOWCapacity, got err=%v", err3)
	}
	if !ok3 {
		cur3.Close()
		t.Fatal("expected retry BorrowGroupedValue to succeed (ok3=true) after evicting slot1")
	}
	if cur3.pins[slot1].Match(ptrs1[0].ptr) {
		cur3.Close()
		t.Fatal("expected slot1 detached pin to be evicted on ErrCOWCapacity retry")
	}
	if !bytes.Equal(val3, want[otherSlotPtr.key]) {
		cur3.Close()
		t.Fatal("retry borrow returned corrupt value")
	}
	cur3.Close()
	if got := db.cow.budget.Stats().ReservedBytes; got != baseReserved {
		t.Fatalf("COWBudget leaked after ErrCOWCapacity retry close: reserved=%d want=%d", got, baseReserved)
	}

	// 4. Opening a cursor when remaining COWBudget headroom is smaller than
	// sizeof(cowGroupedValueCursor) must return nil cleanly with zero leak.
	selfCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowGroupedValueCursor{})))
	stats4 := db.cow.budget.Stats()
	if limit > stats4.ReservedBytes+selfCharge {
		lease, err := db.cow.budget.AcquireExternal(limit - stats4.ReservedBytes - (selfCharge / 2))
		if err != nil {
			t.Fatalf("AcquireExternal self-refusal filler: %v", err)
		}
		if deniedCur := capObj.OpenNativeGroupedValueCursor(); deniedCur != nil {
			deniedCur.Close()
			lease.Close()
			t.Fatal("expected OpenNativeGroupedValueCursor to return nil when COWBudget headroom < cursor self charge")
		}
		lease.Close()
		if got := db.cow.budget.Stats().ReservedBytes; got != baseReserved {
			t.Fatalf("COWBudget leaked after refused cursor open: reserved=%d want=%d", got, baseReserved)
		}
	}

	// 5. If BorrowGroupedValue still hits ErrCOWCapacity after opening (with no
	// detached pins to evict), the cursor must release its own selfLease
	// immediately, mark itself disabled, return (nil, false, nil) so the caller
	// falls back cleanly, remain disabled on subsequent calls, and remain
	// idempotently closeable with 0-byte leak.
	cur5 := capObj.OpenNativeGroupedValueCursor().(*cowGroupedValueCursor)
	reservedWithCur5 := db.cow.budget.Stats().ReservedBytes
	if reservedWithCur5 != baseReserved+selfCharge {
		cur5.Close()
		t.Fatalf("expected cur5 selfLease charge=%d, got reserved=%d base=%d", selfCharge, reservedWithCur5, baseReserved)
	}
	laneMu5, _, locked5 := db.cow.tryLockPhysicalLane(cowValuePtrStripe(otherSlotPtr.ptr))
	if !locked5 {
		cur5.Close()
		t.Fatal("expected uncontended physical lane lock for section 5")
	}
	// Saturate remaining headroom strictly below inspectCharge so
	// readNativeGroupedValueAndPin hits ErrCOWCapacity with detachedCharge==0.
	var disableFiller interface{ Close() }
	if limit > reservedWithCur5+inspectCharge {
		lease, err := db.cow.budget.AcquireExternal(limit - reservedWithCur5 - (inspectCharge / 2))
		if err != nil {
			laneMu5.Unlock()
			cur5.Close()
			t.Fatalf("AcquireExternal disableFiller: %v", err)
		}
		disableFiller = lease
	}
	reservedBeforeDisable := db.cow.budget.Stats().ReservedBytes
	val5, ok5, err5 := cur5.BorrowGroupedValue(otherSlotPtr.ptr)
	laneMu5.Unlock()
	if err5 != nil || ok5 || val5 != nil {
		if disableFiller != nil {
			disableFiller.Close()
		}
		cur5.Close()
		t.Fatalf("expected self-disable fallback (nil,false,nil), got val=%v ok=%v err=%v", val5 != nil, ok5, err5)
	}
	if !cur5.disabled {
		if disableFiller != nil {
			disableFiller.Close()
		}
		cur5.Close()
		t.Fatal("expected cur5.disabled == true after persistent ErrCOWCapacity")
	}
	if got := db.cow.budget.Stats().ReservedBytes; got != reservedBeforeDisable-selfCharge {
		if disableFiller != nil {
			disableFiller.Close()
		}
		cur5.Close()
		t.Fatalf("expected selfLease (%d) released immediately on disable: got=%d want=%d", selfCharge, got, reservedBeforeDisable-selfCharge)
	}
	// Subsequent calls while disabled must immediately return (nil, false, nil)
	// even after budget headroom is restored.
	if disableFiller != nil {
		disableFiller.Close()
	}
	if v, ok, err := cur5.BorrowGroupedValue(ptrs1[0].ptr); err != nil || ok || v != nil {
		cur5.Close()
		t.Fatalf("disabled cursor call: got val=%v ok=%v err=%v want nil,false,nil", v != nil, ok, err)
	}
	cur5.Close()
	cur5.Close() // idempotent
	if got := db.cow.budget.Stats().ReservedBytes; got != baseReserved {
		t.Fatalf("COWBudget leaked after disabled cursor Close(): reserved=%d want=%d", got, baseReserved)
	}
}
