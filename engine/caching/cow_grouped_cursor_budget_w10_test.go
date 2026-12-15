package caching

import (
	"bytes"
	"fmt"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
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

	// Insert multiple grouped frames worth of values and checkpoint so pointers
	// live on sealed value-log segments.
	const totalKeys = 384
	want := make(map[string][]byte, totalKeys)
	pad := bytes.Repeat([]byte("w10-budget-"), 96)
	for start := 0; start < totalKeys; start += 64 {
		b := db.NewBatch()
		for i := start; i < start+64; i++ {
			k := fmt.Sprintf("k-%05d", i)
			v := append([]byte(fmt.Sprintf("v-%05d-", i)), pad...)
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
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := backend.ActivateNativeSemanticOwner(); err != nil {
		t.Fatalf("ActivateNativeSemanticOwner: %v", err)
	}

	// Capture physical pointers from the settled backend snapshot across
	// distinct grouped frames.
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
	var ptrs []kvPtr
	frameSeen := make(map[uint64]int)
	for i := 0; i < totalKeys; i++ {
		k := fmt.Sprintf("k-%05d", i)
		entry, err := snap.GetEntryExact([]byte(k))
		if err != nil {
			t.Fatalf("GetEntryExact(%s): %v", k, err)
		}
		if entry.Flags&node.FlagPointer != 0 && page.ValuePtrIsGrouped(entry.ValuePtr) {
			ptrs = append(ptrs, kvPtr{key: k, ptr: entry.ValuePtr})
			frameKey := (uint64(entry.ValuePtr.FileID) << 32) ^ (entry.ValuePtr.Offset & 0xffffffff)
			frameSeen[frameKey]++
		}
	}
	if len(ptrs) < 64 || len(frameSeen) < 2 {
		t.Fatalf("expected >=64 grouped pointers across >=2 frames, got ptrs=%d frames=%d", len(ptrs), len(frameSeen))
	}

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
	if _, ok, err := cur2.BorrowGroupedValue(ptrs[0].ptr); err != nil || !ok {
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
	var other kvPtr
	for _, item := range ptrs {
		if item.ptr.FileID != ptrs[0].ptr.FileID || item.ptr.Offset != ptrs[0].ptr.Offset {
			other = item
			break
		}
	}
	if other.key == "" {
		if filler != nil {
			filler.Close()
		}
		cur2.Close()
		t.Fatal("failed to locate second grouped frame")
	}
	val, ok, err := cur2.BorrowGroupedValue(other.ptr)
	if err != nil {
		if filler != nil {
			filler.Close()
		}
		cur2.Close()
		t.Fatalf("tight-budget borrow returned error: %v", err)
	}
	if ok && !bytes.Equal(val, want[other.key]) {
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
}
