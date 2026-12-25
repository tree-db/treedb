package caching

import (
	"errors"
	"path/filepath"
	"testing"
	"unsafe"

	"treedb.dev/engine/batch"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/transactionowner"
)

type w9ResizableValueAllocator interface {
	AcquireExternalResizableValue(bytes uint64) (memtable.COWExternalLease, error)
}

func TestW9_2_NativeAllocatorExposesAcquireExternalResizableValue(t *testing.T) {
	db, _ := nativeBridgeFixture(t, false)
	if err := db.cow.ensureTxnJournal(); err != nil {
		t.Fatal(err)
	}
	// Warm up idle read scratch once so before/after external bytes reflect
	// steady-state zero-leak accounting across repeated transactions.
	if warmTx, err := db.BeginPreparedNativeConditionalTxn(); err != nil {
		t.Fatalf("warmup BeginPreparedNativeConditionalTxn: %v", err)
	} else {
		_, _ = warmTx.Get([]byte("k1"))
		if err := warmTx.(*nativeConditionalTxn).ReleaseNativeConditionalTxn(); err != nil {
			t.Fatalf("warmup ReleaseNativeConditionalTxn: %v", err)
		}
	}

	before := db.cow.budget.Stats()

	capture, err := db.CaptureNativeCut()
	if err != nil {
		t.Fatalf("CaptureNativeCut: %v", err)
	}
	defer func() {
		if err := capture.Close(); err != nil {
			t.Fatalf("capture.Close: %v", err)
		}
		after := db.cow.budget.Stats()
		if after.TotalBytes != before.TotalBytes || after.ExternalBytes != before.ExternalBytes || after.ExternalLeases != before.ExternalLeases {
			t.Fatalf("leaked budget stats: before=%+v after=%+v", before, after)
		}
	}()

	checkAlloc := func(name string, alloc any) {
		t.Helper()
		rv, ok := alloc.(w9ResizableValueAllocator)
		if !ok {
			t.Fatalf("%s (%T) does not expose AcquireExternalResizableValue", name, alloc)
		}
		lease, err := rv.AcquireExternalResizableValue(256)
		if err != nil {
			t.Fatalf("%s AcquireExternalResizableValue: %v", name, err)
		}
		if err := lease.Resize(1024); err != nil {
			lease.Close()
			t.Fatalf("%s Resize grow: %v", name, err)
		}
		if err := lease.Resize(128); err != nil {
			lease.Close()
			t.Fatalf("%s Resize shrink: %v", name, err)
		}
		lease.Close()
	}

	checkAlloc("capture", capture)
	checkAlloc("capture.NativeAllocator", capture.NativeAllocator())
	checkAlloc("capture.NativeMaintenanceAllocator", capture.NativeMaintenanceAllocator())

	// Also verify zero allocs through the interface assertion on NativeAllocator.
	rv := capture.NativeAllocator().(w9ResizableValueAllocator)
	allocs := testing.AllocsPerRun(200, func() {
		l, err := rv.AcquireExternalResizableValue(256)
		if err != nil {
			t.Fatal(err)
		}
		if err := l.Resize(1024); err != nil {
			t.Fatal(err)
		}
		if err := l.Resize(256); err != nil {
			t.Fatal(err)
		}
		l.Close()
	})
	if allocs != 0 {
		t.Fatalf("NativeAllocator.AcquireExternalResizableValue+Resize+Close allocated %.0f objects, want 0", allocs)
	}

	// Verify nativeConditionalTxn allocators too.
	tx, err := db.BeginPreparedNativeConditionalTxn()
	if err != nil {
		t.Fatalf("BeginPreparedNativeConditionalTxn: %v", err)
	}
	checkAlloc("nativeTxn.NativeAllocator", tx.NativeAllocator())
	checkAlloc("nativeTxn.NativeMaintenanceAllocator", tx.NativeMaintenanceAllocator())
	if err := tx.Close(); err != nil {
		t.Fatalf("tx.Close: %v", err)
	}
}

func TestW9_2_CachingEmbeddedLeaseMigrationsAndErrorUnwinds(t *testing.T) {
	db, _ := nativeBridgeFixture(t, false)
	if err := db.cow.ensureTxnJournal(); err != nil {
		t.Fatal(err)
	}
	// Seed one key so reads/iterators exercise live snapshots.
	if err := db.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}

	// Warm up idle read scratch once so before/after external bytes reflect
	// steady-state zero-leak accounting across repeated transactions.
	if warmTx, err := db.BeginPreparedNativeConditionalTxn(); err != nil {
		t.Fatalf("warmup BeginPreparedNativeConditionalTxn: %v", err)
	} else {
		_, _ = warmTx.Get([]byte("k1"))
		if err := warmTx.(*nativeConditionalTxn).ReleaseNativeConditionalTxn(); err != nil {
			t.Fatalf("warmup ReleaseNativeConditionalTxn: %v", err)
		}
	}

	before := db.cow.budget.Stats()

	// 1. BeginPreparedNativeConditionalTxn exercises embedded resizable leases
	// in both initOwnedCOWTxnWithOptions and initCOWBatchDeferredInto, including
	// Resize during Set + Get + Close + pool ReleaseNativeConditionalTxn reuse.
	for i := 0; i < 4; i++ {
		txIf, err := db.BeginPreparedNativeConditionalTxn()
		if err != nil {
			t.Fatalf("iter %d BeginPreparedNativeConditionalTxn: %v", i, err)
		}
		ntx := txIf.(*nativeConditionalTxn)
		if ntx.cow.lease != &ntx.cow.leaseStorage {
			t.Fatalf("iter %d cowTxnState did not use embedded leaseStorage", i)
		}
		if ntx.batch.cowState.lease != &ntx.batch.cowState.leaseStorage {
			t.Fatalf("iter %d initCOWBatchDeferredInto did not use embedded leaseStorage", i)
		}
		if _, err := ntx.Get([]byte("k1")); err != nil {
			t.Fatalf("iter %d Get: %v", i, err)
		}
		if err := ntx.Set([]byte("k2"), []byte("val-triggers-batch-resize")); err != nil {
			t.Fatalf("iter %d Set: %v", i, err)
		}
		if err := ntx.Close(); err != nil {
			t.Fatalf("iter %d Close: %v", i, err)
		}
		if err := ntx.Close(); err != nil { // idempotent double-close check
			t.Fatalf("iter %d second Close: %v", i, err)
		}
		if err := ntx.ReleaseNativeConditionalTxn(); err != nil {
			t.Fatalf("iter %d ReleaseNativeConditionalTxn: %v", i, err)
		}
	}
	for db.cow.tryReleaseIdleGenericReadScratch() {
	}
	if after := db.cow.budget.Stats(); after.ExternalBytes > before.ExternalBytes || after.ExternalLeases != before.ExternalLeases {
		t.Fatalf("nativeConditionalTxn leaked: before=%+v after=%+v", before, after)
	}
	before = db.cow.budget.Stats()

	// 2. InitOwnedCOWTxn with range coalescing (grow + shrink Resize) and reuse
	// of the same ConditionalTxn struct.
	var tx ConditionalTxn
	for i := 0; i < 3; i++ {
		if err := db.InitOwnedCOWTxn(&tx, db.cow.txnOwner, nil); err != nil {
			t.Fatalf("InitOwnedCOWTxn iter %d: %v", i, err)
		}
		if tx.cow.lease != &tx.cow.leaseStorage {
			t.Fatalf("InitOwnedCOWTxn iter %d did not use embedded leaseStorage", i)
		}
		it1, err := tx.Iterator([]byte("a"), []byte("m"))
		if err != nil {
			t.Fatalf("Iterator1: %v", err)
		}
		if err := it1.Close(); err != nil {
			t.Fatalf("it1.Close: %v", err)
		}
		// Overlapping range triggers cowRecordRange coalesce + Resize shrink!
		it2, err := tx.Iterator([]byte("a"), []byte("z"))
		if err != nil {
			t.Fatalf("Iterator2: %v", err)
		}
		if err := it2.Close(); err != nil {
			t.Fatalf("it2.Close: %v", err)
		}
		if err := tx.Close(); err != nil {
			t.Fatalf("tx.Close: %v", err)
		}
	}
	if after := db.cow.budget.Stats(); after.ExternalBytes > before.ExternalBytes || after.ExternalLeases != before.ExternalLeases {
		t.Fatalf("InitOwnedCOWTxn leaked: before=%+v after=%+v", before, after)
	}
	before = db.cow.budget.Stats()

	// 3. SetNativeSemanticPublication embedded AcquireExternalValue + release & error unwind.
	capture, err := db.CaptureNativeCut()
	if err != nil {
		t.Fatalf("CaptureNativeCut: %v", err)
	}
	state := nativeBridgeState(t, capture)
	b := db.NewBatchWithSize(1)
	pub := &backenddb.NativePreparedPublication{
		Basis:         capture.State(),
		State:         state,
		StartSequence: capture.LogicalSequence(),
		Entries:       []batch.Entry{{Type: batch.OpPut, Key: []byte("pub-k"), Value: []byte("pub-v")}},
	}
	if err := b.SetNativeSemanticPublication(db.cow.txnOwner, pub); err != nil {
		t.Fatalf("SetNativeSemanticPublication: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("b.Close: %v", err)
	}
	if err := capture.Close(); err != nil {
		t.Fatalf("capture.Close: %v", err)
	}
	db.drainSemanticCleanup()
	if after := db.cow.budget.Stats(); after.ExternalBytes > before.ExternalBytes || after.ExternalLeases != before.ExternalLeases {
		t.Fatalf("SetNativeSemanticPublication leaked on cancel/close: before=%+v after=%+v", before, after)
	}
	before = db.cow.budget.Stats()

	// 4. Tight-budget refusal unwind for SetNativeSemanticPublication & BeginPreparedNativeConditionalTxn.
	avail := db.cow.budget.Limits().MaxInFlightBytes - db.cow.budget.Stats().ReservedBytes
	leaseOverhead := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(memtable.COWExternalLease{})))
	filler, err := db.cow.budget.AcquireExternal(avail - leaseOverhead - 8)
	if err != nil {
		t.Fatalf("filler AcquireExternal: %v", err)
	}
	tightBefore := db.cow.budget.Stats()
	if _, err := db.BeginPreparedNativeConditionalTxn(); !errors.Is(err, memtable.ErrCOWCapacity) {
		t.Fatalf("tight BeginPreparedNativeConditionalTxn err=%v, want ErrCOWCapacity", err)
	}
	if got := db.cow.budget.Stats(); got.ExternalBytes != tightBefore.ExternalBytes || got.ExternalLeases != tightBefore.ExternalLeases {
		t.Fatalf("tight BeginPreparedNativeConditionalTxn leaked: before=%+v after=%+v", tightBefore, got)
	}
	filler.Close()
	if after := db.cow.budget.Stats(); after.ExternalBytes > before.ExternalBytes || after.ExternalLeases != before.ExternalLeases {
		t.Fatalf("final budget leak: before=%+v after=%+v", before, after)
	}
	budget := db.cow.budget
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}
	if got := budget.Stats(); got.TotalBytes != 0 || got.ExternalBytes != 0 || got.ExternalLeases != 0 {
		t.Fatalf("budget not zero after db.Close: %+v", got)
	}
}

func BenchmarkW9_2_CachingValueLeases(b *testing.B) {
	dir := b.TempDir()
	backend, err := backenddb.Open(backenddb.Options{
		Dir:                    filepath.Join(dir, "backend"),
		Durability:             backenddb.DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		b.Fatal(err)
	}
	owner := transactionowner.New()
	if err := backend.BindPrivateCOWOwner(owner); err != nil {
		_ = backend.Close()
		b.Fatal(err)
	}
	db, err := Open(dir, backend, Options{
		TransactionOwner:         owner,
		MemtableMode:             "cow_btree",
		DisableWAL:               true,
		AllowUnsafe:              true,
		MemtableShards:           2,
		FlushThreshold:           1 << 30,
		ValueLogPointerThreshold: 1,
		ValueLogCompression:      uint8(vlogCompressionOff),
	})
	if err != nil {
		_ = backend.Close()
		b.Fatal(err)
	}
	if err := backend.BindNativeSemanticBridge(owner, db); err != nil {
		_ = db.Close()
		b.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if err := db.cow.ensureTxnJournal(); err != nil {
		b.Fatal(err)
	}
	if err := db.Set([]byte("bench-k"), []byte("bench-v")); err != nil {
		b.Fatal(err)
	}

	b.Run("BeginRelease_NativeConditionalTxn", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			txIf, err := db.BeginPreparedNativeConditionalTxn()
			if err != nil {
				b.Fatal(err)
			}
			ntx := txIf.(*nativeConditionalTxn)
			if err := ntx.ReleaseNativeConditionalTxn(); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("BeginResizeRelease_NativeConditionalTxn", func(b *testing.B) {
		key := []byte("bench-k")
		val := []byte("bench-val-1234567890")
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			txIf, err := db.BeginPreparedNativeConditionalTxn()
			if err != nil {
				b.Fatal(err)
			}
			ntx := txIf.(*nativeConditionalTxn)
			if err := ntx.Set(key, val); err != nil {
				b.Fatal(err)
			}
			if err := ntx.ReleaseNativeConditionalTxn(); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("SetNativeSemanticPublication_AttachRelease", func(b *testing.B) {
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
	})
}
