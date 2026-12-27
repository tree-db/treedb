package collections

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
)

type w16DeniedSealAllocator struct {
	backenddb.NativeSemanticAllocator
}

func (a w16DeniedSealAllocator) AdmitNativeBytes(uint64) (*memtable.COWExternalLease, error) {
	return nil, memtable.ErrCOWCapacity
}

type w16IntentInspectCore struct {
	backenddb.NativeConditionalTxn
	denySealAlloc bool
	panicOnCommit bool
	observed      *backenddb.CommandWALIntent
	wasAdmitted   bool
	wasSealTarget bool
}

func (c *w16IntentInspectCore) NativeAllocator() backenddb.NativeSemanticAllocator {
	if c.denySealAlloc {
		return w16DeniedSealAllocator{NativeSemanticAllocator: c.NativeConditionalTxn.NativeAllocator()}
	}
	return c.NativeConditionalTxn.NativeAllocator()
}

func (c *w16IntentInspectCore) CommitNative(native *backenddb.NativePreparedPublication, intent *backenddb.CommandWALIntent, sync bool) (backenddb.NativePublicationResult, error) {
	c.observed = intent
	c.wasAdmitted = intent != nil && intent.NativeSealedReceiptAdmitted()
	c.wasSealTarget = intent != nil && intent.RequestsExactSeal()
	if c.panicOnCommit {
		panic("w16 injected sealed commit panic")
	}
	return c.NativeConditionalTxn.CommitNative(native, intent, sync)
}

func TestW16_SealedAndUnsealedPooledIntentLifetime(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "w16_intent_life")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	// 1. Unsealed pooled commit path (!sealed) across multiple rounds.
	for i := 0; i < 6; i++ {
		id := []byte(fmt.Sprintf("u-%04d", i))
		doc := []byte(fmt.Sprintf(`{"id":%d,"kind":"unsealed"}`, i))
		ntx, err := mgr.nativeJSON.beginPooled("w16_intent_life")
		if err != nil {
			t.Fatalf("unsealed round %d beginPooled: %v", i, err)
		}
		origCore := ntx.core
		wrap := &w16IntentInspectCore{NativeConditionalTxn: origCore}
		ntx.core = wrap
		if err := ntx.InsertBatchInto("w16_intent_life", [][]byte{id}, [][]byte{doc}); err != nil {
			ntx.core = origCore
			_ = ntx.releasePooled()
			t.Fatalf("unsealed round %d InsertBatchInto: %v", i, err)
		}
		err = ntx.commit(false)
		ntx.core = origCore
		if err != nil {
			_ = ntx.releasePooled()
			t.Fatalf("unsealed round %d commit(false): %v", i, err)
		}
		if wrap.observed == nil || wrap.wasAdmitted || wrap.wasSealTarget {
			_ = ntx.releasePooled()
			t.Fatalf("unsealed round %d unexpected intent state: obs=%v admitted=%v seal=%v", i, wrap.observed != nil, wrap.wasAdmitted, wrap.wasSealTarget)
		}
		if err := ntx.releasePooled(); err != nil {
			t.Fatalf("unsealed round %d releasePooled: %v", i, err)
		}
	}

	// 2. Sealed pooled commit path (sealed == true) retains intent until
	//    finishCommitNativePlanSealed calls ReleaseNativeSealedReceipt() first.
	for i := 0; i < 4; i++ {
		id := []byte(fmt.Sprintf("s-%04d", i))
		doc := []byte(fmt.Sprintf(`{"id":%d,"kind":"sealed"}`, i))
		ntx, err := mgr.nativeJSON.beginPooled("w16_intent_life")
		if err != nil {
			t.Fatalf("sealed round %d beginPooled: %v", i, err)
		}
		origCore := ntx.core
		wrap := &w16IntentInspectCore{NativeConditionalTxn: origCore}
		ntx.core = wrap
		if err := ntx.InsertBatchInto("w16_intent_life", [][]byte{id}, [][]byte{doc}); err != nil {
			ntx.core = origCore
			_ = ntx.releasePooled()
			t.Fatalf("sealed round %d InsertBatchInto: %v", i, err)
		}
		err = ntx.commit(true)
		ntx.core = origCore
		if err != nil {
			_ = ntx.releasePooled()
			t.Fatalf("sealed round %d commit(true): %v", i, err)
		}
		if wrap.observed == nil || !wrap.wasAdmitted || !wrap.wasSealTarget {
			_ = ntx.releasePooled()
			t.Fatalf("sealed round %d expected admitted sealed intent, obs=%v admitted=%v seal=%v", i, wrap.observed != nil, wrap.wasAdmitted, wrap.wasSealTarget)
		}
		if err := ntx.releasePooled(); err != nil {
			t.Fatalf("sealed round %d releasePooled: %v", i, err)
		}
	}

	// Verify all unsealed and sealed writes are intact and distinct.
	for i := 0; i < 6; i++ {
		got, err := mgr.nativeJSON.Get("w16_intent_life", []byte(fmt.Sprintf("u-%04d", i)))
		want := []byte(fmt.Sprintf(`{"id":%d,"kind":"unsealed"}`, i))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("unsealed row %d = (%q, %v), want %q", i, got, err, want)
		}
	}
	for i := 0; i < 4; i++ {
		got, err := mgr.nativeJSON.Get("w16_intent_life", []byte(fmt.Sprintf("s-%04d", i)))
		want := []byte(fmt.Sprintf(`{"id":%d,"kind":"sealed"}`, i))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("sealed row %d = (%q, %v), want %q", i, got, err, want)
		}
	}

	// 3. Error before st.sealedIntent assignment (PrepareSealedReceiptWithAdmission
	//    failure) releases the pooled intent cleanly with zero COW lease leak.
	w6c3DrainCOWBudget(t, mgr, budget)
	beforeErr := budget.Stats()
	ntxErr, err := mgr.nativeJSON.beginPooled("w16_intent_life")
	if err != nil {
		t.Fatalf("seal-err beginPooled: %v", err)
	}
	origCore := ntxErr.core
	wrapErr := &w16IntentInspectCore{NativeConditionalTxn: origCore}
	ntxErr.core = wrapErr
	if err := ntxErr.InsertBatchInto("w16_intent_life", [][]byte{[]byte("se-1")}, [][]byte{[]byte(`{"id":1,"kind":"denied"}`)}); err != nil {
		ntxErr.core = origCore
		_ = ntxErr.releasePooled()
		t.Fatalf("seal-err InsertBatchInto: %v", err)
	}
	wrapErr.denySealAlloc = true
	err = ntxErr.commit(true)
	ntxErr.core = origCore
	if !errors.Is(err, memtable.ErrCOWCapacity) {
		_ = ntxErr.releasePooled()
		t.Fatalf("expected ErrCOWCapacity on denied seal admission, got %v", err)
	}
	if err := ntxErr.releasePooled(); err != nil {
		t.Fatalf("seal-err releasePooled: %v", err)
	}
	w6c3DrainCOWBudget(t, mgr, budget)
	afterErr := budget.Stats()
	if afterErr.ReservedBytes != beforeErr.ReservedBytes || afterErr.ExternalLeases != beforeErr.ExternalLeases {
		t.Fatalf("COW lease leak after PrepareSealedReceiptWithAdmission error: before=%+v after=%+v", beforeErr, afterErr)
	}

	// 4. Panic during CommitNative after st.sealedIntent = intent still runs
	//    finishCommitNativePlanSealed (ReleaseNativeSealedReceipt -> Release)
	//    with zero COW lease leak.
	beforePanic := budget.Stats()
	ntxPanic, err := mgr.nativeJSON.beginPooled("w16_intent_life")
	if err != nil {
		t.Fatalf("seal-panic beginPooled: %v", err)
	}
	origPanicCore := ntxPanic.core
	ntxPanic.core = &w16IntentInspectCore{NativeConditionalTxn: origPanicCore, panicOnCommit: true}
	if err := ntxPanic.InsertBatchInto("w16_intent_life", [][]byte{[]byte("sp-1")}, [][]byte{[]byte(`{"id":1,"kind":"panic"}`)}); err != nil {
		ntxPanic.core = origPanicCore
		_ = ntxPanic.releasePooled()
		t.Fatalf("seal-panic InsertBatchInto: %v", err)
	}
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_ = ntxPanic.commit(true)
	}()
	ntxPanic.core = origPanicCore
	if recovered == nil {
		_ = ntxPanic.releasePooled()
		t.Fatalf("expected panic during sealed CommitNative")
	}
	if err := ntxPanic.releasePooled(); err != nil {
		t.Fatalf("seal-panic releasePooled: %v", err)
	}
	w6c3DrainCOWBudget(t, mgr, budget)
	afterPanic := budget.Stats()
	if afterPanic.ReservedBytes != beforePanic.ReservedBytes || afterPanic.ExternalLeases != beforePanic.ExternalLeases {
		t.Fatalf("COW lease leak after sealed CommitNative panic: before=%+v after=%+v", beforePanic, afterPanic)
	}
}

func TestW16_DepKeyChunkSlabCapAndNoAliasing(t *testing.T) {
	nativeByteChunkStrongPool.drain()
	defer nativeByteChunkStrongPool.drain()

	if nativeJSONTxnDepKeyChunkSlabMaxCap != 512<<10 {
		t.Fatalf("nativeJSONTxnDepKeyChunkSlabMaxCap = %d, want %d", nativeJSONTxnDepKeyChunkSlabMaxCap, 512<<10)
	}
	if nativeJSONTxnDepKeyChunkSlabMaxCap > nativeJSONTxnPoolMaxBufferBytes {
		t.Fatalf("dep-key slab cap %d exceeds pool ceiling %d", nativeJSONTxnDepKeyChunkSlabMaxCap, nativeJSONTxnPoolMaxBufferBytes)
	}

	var tx NativeJSONTxn
	tx.pooled = true

	// Allocate 256 KiB + 128 KiB = 384 KiB (previously exceeded 128 KiB cap!).
	c1 := tx.allocDepKeyChunk(256 << 10)
	c2 := tx.allocDepKeyChunk(128 << 10)
	if len(c1) != 256<<10 || cap(c1) != 256<<10 {
		t.Fatalf("c1 len/cap = %d/%d, want %d", len(c1), cap(c1), 256<<10)
	}
	if len(c2) != 128<<10 || cap(c2) != 128<<10 {
		t.Fatalf("c2 len/cap = %d/%d, want %d", len(c2), cap(c2), 128<<10)
	}
	// Verify distinct non-overlapping backing storage within the same tx.
	c1Start := uintptr(unsafe.Pointer(&c1[0]))
	c1End := c1Start + uintptr(len(c1))
	c2Start := uintptr(unsafe.Pointer(&c2[0]))
	c2End := c2Start + uintptr(len(c2))
	if c1Start < c2End && c2Start < c1End {
		t.Fatalf("c1 [%x,%x) and c2 [%x,%x) overlap inside same transaction", c1Start, c1End, c2Start, c2End)
	}
	fillPattern := func(b []byte, v byte) {
		for i := range b {
			b[i] = v
		}
	}
	fillPattern(c1, 0xA5)
	fillPattern(c2, 0x5A)
	for i := range c1 {
		if c1[i] != 0xA5 {
			t.Fatalf("c1[%d] corrupted: got %x", i, c1[i])
		}
	}
	if tx.depKeyChunks.totalBytes != 384<<10 {
		t.Fatalf("depKeyChunks.totalBytes = %d, want %d", tx.depKeyChunks.totalBytes, 384<<10)
	}

	// Reset simulates closeLocked / releasePooled; second tx must reuse exact
	// backing slices with zero cross-tx aliasing inside the same tx.
	tx.clearAndPromoteDepKeyChunkSlabLocked()
	r1 := tx.allocDepKeyChunk(256 << 10)
	r2 := tx.allocDepKeyChunk(128 << 10)
	if &r1[0] != &c1[0] || &r2[0] != &c2[0] {
		t.Fatalf("expected pooled reuse of 256 KiB and 128 KiB dep-key chunks")
	}
	fillPattern(r1, 0x11)
	fillPattern(r2, 0x22)
	if r1[0] != 0x11 || r1[len(r1)-1] != 0x11 || r2[0] != 0x22 || r2[len(r2)-1] != 0x22 {
		t.Fatalf("reused chunks aliased across calls")
	}

	// Chunk strictly > 512 KiB must NOT be retained in depKeyChunks.
	tx.clearAndPromoteDepKeyChunkSlabLocked()
	big := tx.allocDepKeyChunk((512 << 10) + 1)
	if len(big) != (512<<10)+1 {
		t.Fatalf("big len = %d, want %d", len(big), (512<<10)+1)
	}
	if tx.depKeyChunks.totalBytes > nativeJSONTxnDepKeyChunkSlabMaxCap {
		t.Fatalf("oversized dep-key chunk retained: totalBytes=%d > %d", tx.depKeyChunks.totalBytes, nativeJSONTxnDepKeyChunkSlabMaxCap)
	}
}

func BenchmarkW16_DepKeyChunk256KiB(b *testing.B) {
	var tx NativeJSONTxn
	tx.pooled = true
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ch := tx.allocDepKeyChunk(256 << 10)
		ch[0] = byte(i)
		tx.clearAndPromoteDepKeyChunkSlabLocked()
	}
}

func BenchmarkW16_CommitNativeUnsealed(b *testing.B) {
	_, mgr, _, closeAll := openNativeJSONPoolTestManager(b, "w16_bench_commit")
	defer func() {
		if err := closeAll(); err != nil {
			b.Fatalf("closeAll: %v", err)
		}
	}()
	var keyBuf [16]byte
	ids := make([][]byte, 1)
	docs := [][]byte{[]byte(`{"id":1,"payload":"steady-state-unsealed-commit"}`)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ids[0] = fmt.Appendf(keyBuf[:0], "k-%08d", i)
		ntx, err := mgr.nativeJSON.beginPooled("w16_bench_commit")
		if err != nil {
			b.Fatal(err)
		}
		if err := ntx.InsertBatchInto("w16_bench_commit", ids, docs); err != nil {
			_ = ntx.releasePooled()
			b.Fatal(err)
		}
		if err := ntx.commit(false); err != nil {
			_ = ntx.releasePooled()
			b.Fatal(err)
		}
		if err := ntx.releasePooled(); err != nil {
			b.Fatal(err)
		}
	}
}
