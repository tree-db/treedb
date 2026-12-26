package caching

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/dictdb"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/transactionowner"
	"treedb.dev/internal/txnhistory"
)

func w13_4_openRefreshNativeCutFixtureTB(tb testing.TB) (*DB, *backenddb.DB) {
	tb.Helper()
	dir := tb.TempDir()
	backend, err := backenddb.Open(backenddb.Options{
		Dir:                    filepath.Join(dir, "backend"),
		CommandWAL:             true,
		Durability:             backenddb.DurabilityWALOnRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		tb.Fatal(err)
	}
	owner := transactionowner.New()
	if err := backend.BindPrivateCOWOwner(owner); err != nil {
		_ = backend.Close()
		tb.Fatal(err)
	}
	cache, err := Open(dir, backend, Options{
		TransactionOwner:         owner,
		MemtableMode:             "cow_btree",
		AllowUnsafe:              true,
		ExternalCommandWAL:       true,
		MemtableShards:           2,
		FlushThreshold:           1 << 30,
		ValueLogPointerThreshold: 1,
		ValueLogCompression:      uint8(vlogCompressionOff),
	})
	if err != nil {
		_ = backend.Close()
		tb.Fatal(err)
	}
	if err := backend.BindNativeSemanticBridge(owner, cache); err != nil {
		_ = cache.Close()
		_ = backend.Close()
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if !cache.closing.Load() {
			_ = cache.Close()
		}
		_ = backend.Close()
	})
	w13_4_seedSemanticRootTB(tb, cache, backend)
	return cache, backend
}

func w13_4_nativeIntentTB(tb testing.TB, db *backenddb.DB, id string) *backenddb.CommandWALIntent {
	tb.Helper()
	payload, err := commitlog.EncodeCollectionInsertBatchByIDPayload("w13_4_col", []commitlog.CollectionDocument{{
		ID:       []byte(id),
		Document: []byte(fmt.Sprintf(`{"id":%q}`, id)),
	}})
	if err != nil {
		tb.Fatal(err)
	}
	intent, err := db.NewCommandWALIntent(
		commitlog.CommandKindCollectionInsertBatchByID,
		commitlog.CommandScopeCollection,
		commitlog.PayloadFormatCollectionInsertBatchByIDV1,
		payload,
	)
	if err != nil {
		tb.Fatal(err)
	}
	return intent
}

func w13_4_seedSemanticRootTB(tb testing.TB, cache *DB, backend *backenddb.DB) {
	tb.Helper()
	registerNativeBridgeTestCommand()
	tx, err := backend.BeginNativeConditionalTxn()
	if err != nil {
		tb.Fatal(err)
	}
	defer tx.Close()
	plan := &w10_5_CombinablePlan{cache: cache.cow, incarnation: 1, key: []byte("seed")}
	pub := &backenddb.NativePreparedPublication{
		Basis:         tx.State(),
		StartSequence: tx.LogicalSequence(),
		Reprepare:     plan,
		Effects: []txnhistory.Effect{{
			Namespace: txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1},
			Kind:      txnhistory.PointEffect,
			Key:       []byte("seed"),
		}},
	}
	res, err := tx.CommitNative(pub, w13_4_nativeIntentTB(tb, backend, "seed"), false)
	if err != nil || !res.LogicalInstalled {
		tb.Fatalf("seed semantic root failed: res=%+v err=%v", res, err)
	}
}

func w13_4_commitNextSemanticCut(tb testing.TB, cache *DB, backend *backenddb.DB, key string) uint64 {
	tb.Helper()
	tx, err := backend.BeginNativeConditionalTxn()
	if err != nil {
		tb.Fatalf("BeginNativeConditionalTxn: %v", err)
	}
	defer tx.Close()
	plan := &w10_5_CombinablePlan{cache: cache.cow, incarnation: 1, key: []byte(key)}
	pub := &backenddb.NativePreparedPublication{
		Basis:         tx.State(),
		StartSequence: tx.LogicalSequence(),
		Reprepare:     plan,
		Effects: []txnhistory.Effect{{
			Namespace: txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1},
			Kind:      txnhistory.PointEffect,
			Key:       []byte(key),
		}},
	}
	res, err := tx.CommitNative(pub, w13_4_nativeIntentTB(tb, backend, key), false)
	if err != nil || !res.LogicalInstalled {
		tb.Fatalf("commit %q failed: res=%+v err=%v", key, res, err)
	}
	return res.LogicalSequence
}

func TestW13_4_RefreshNativeCut_NoopCommitAbortCloseAndErrors(t *testing.T) {
	// Nil capture fails closed cleanly.
	var nilCap *NativeSemanticCapture
	if err := nilCap.BeginRefreshNativeCut(); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("nil BeginRefreshNativeCut err=%v want ErrClosed", err)
	}
	nilCap.CommitRefreshNativeCut()
	nilCap.AbortRefreshNativeCut()

	cache, backend := w13_4_openRefreshNativeCutFixtureTB(t)
	owner := cache.cow.txnOwner

	capture, err := cache.CaptureNativeSemanticState(owner)
	if err != nil {
		t.Fatalf("CaptureNativeSemanticState: %v", err)
	}

	// 1. No-op when live cut is unchanged: 0 allocs/op, prevCut stays nil.
	allocs := testing.AllocsPerRun(500, func() {
		if err := capture.BeginRefreshNativeCut(); err != nil {
			t.Fatalf("no-op BeginRefreshNativeCut: %v", err)
		}
		if capture.prevCut != nil {
			t.Fatalf("no-op BeginRefreshNativeCut set prevCut")
		}
		capture.CommitRefreshNativeCut()
	})
	if allocs != 0 {
		t.Fatalf("no-op BeginRefreshNativeCut allocated %.2f allocs/op, want 0", allocs)
	}

	// 2. Concurrent commit advances live cut + dict store swap -> BeginRefreshNativeCut
	// advances LogicalSequence/State/Snapshot/dictionary, nested Begin fails closed,
	// and CommitRefreshNativeCut releases old cut outside projectionMu with 0 leaked cuts.
	seq0 := capture.LogicalSequence()
	state0 := capture.State()
	dict0 := capture.dictionary
	cutsBefore := cache.cow.activeCuts.Load()

	store1, err := dictdb.Open(filepath.Join(t.TempDir(), "dict1"), backenddb.Options{ChunkSize: 64 << 10})
	if err != nil {
		t.Fatalf("dictdb.Open(dict1): %v", err)
	}
	defer func() { _ = store1.Close() }()
	cache.SetDictStore(store1)
	seq1 := w13_4_commitNextSemanticCut(t, cache, backend, "k-refresh-commit")
	if seq1 <= seq0 {
		t.Fatalf("expected seq1 (%d) > seq0 (%d)", seq1, seq0)
	}

	if err := capture.BeginRefreshNativeCut(); err != nil {
		t.Fatalf("BeginRefreshNativeCut (commit path): %v", err)
	}
	if capture.prevCut == nil {
		t.Fatalf("expected prevCut != nil after cut advance")
	}
	if capture.LogicalSequence() != seq1 {
		t.Fatalf("LogicalSequence after Begin = %d, want %d", capture.LogicalSequence(), seq1)
	}
	if capture.State() == state0 || capture.State() == nil {
		t.Fatalf("State did not advance after BeginRefreshNativeCut")
	}
	if capture.dictionary == dict0 || capture.dictionary == nil {
		t.Fatalf("dictionary did not refresh from ownerDB.loadDictStore()")
	}
	// Nested BeginRefreshNativeCut must fail closed without clobbering prevCut.
	if err := capture.BeginRefreshNativeCut(); !errors.Is(err, ErrCOWUnsupported) {
		t.Fatalf("nested BeginRefreshNativeCut err=%v want ErrCOWUnsupported", err)
	}
	capture.CommitRefreshNativeCut()
	if capture.prevCut != nil || capture.prevDict != nil {
		t.Fatalf("CommitRefreshNativeCut left pending rollback state")
	}
	if got := cache.cow.activeCuts.Load(); got != cutsBefore {
		t.Fatalf("activeCuts after CommitRefreshNativeCut = %d, want %d (old cut leaked)", got, cutsBefore)
	}

	// 3. AbortRefreshNativeCut restores previous cut & dictionary and releases new cut cleanly.
	store2, err := dictdb.Open(filepath.Join(t.TempDir(), "dict2"), backenddb.Options{ChunkSize: 64 << 10})
	if err != nil {
		t.Fatalf("dictdb.Open(dict2): %v", err)
	}
	defer func() { _ = store2.Close() }()
	cache.SetDictStore(store2)
	seq2 := w13_4_commitNextSemanticCut(t, cache, backend, "k-refresh-abort")
	state1 := capture.State()
	dict1 := capture.dictionary

	if err := capture.BeginRefreshNativeCut(); err != nil {
		t.Fatalf("BeginRefreshNativeCut (abort path): %v", err)
	}
	if capture.LogicalSequence() != seq2 {
		t.Fatalf("LogicalSequence after second Begin = %d, want %d", capture.LogicalSequence(), seq2)
	}
	capture.AbortRefreshNativeCut()
	if capture.prevCut != nil || capture.prevDict != nil {
		t.Fatalf("AbortRefreshNativeCut left pending rollback state")
	}
	if capture.LogicalSequence() != seq1 || capture.State() != state1 || capture.dictionary != dict1 {
		t.Fatalf("AbortRefreshNativeCut did not restore prior cut/state/dict: seq=%d want %d", capture.LogicalSequence(), seq1)
	}
	// Repeat Abort/Commit when idle must be safe no-ops.
	capture.AbortRefreshNativeCut()
	capture.CommitRefreshNativeCut()

	// 4. Close() mid-refresh releases BOTH cut and prevCut cleanly, and double Close is safe.
	if err := capture.BeginRefreshNativeCut(); err != nil {
		t.Fatalf("BeginRefreshNativeCut (mid-refresh close): %v", err)
	}
	if capture.prevCut == nil {
		t.Fatalf("expected prevCut != nil before mid-refresh Close")
	}
	if err := capture.Close(); err != nil {
		t.Fatalf("mid-refresh Close: %v", err)
	}
	if err := capture.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if err := capture.BeginRefreshNativeCut(); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("closed capture BeginRefreshNativeCut err=%v want ErrClosed", err)
	}

	// Verify activeCuts returned to baseline (1 live cut only) after closing capture.
	cache.drainSemanticCleanup()
	if got := cache.cow.activeCuts.Load(); got != 1 {
		t.Fatalf("activeCuts after capture Close = %d, want 1", got)
	}
	// Verify a fresh capture + Begin/CommitRefreshNativeCut + Close returns COWBudget
	// to exact pre-capture baseline (0 leaked bytes or leases).
	cache.drainSemanticCleanup()
	preStats := cache.cow.budget.Stats()
	capCheck, err := cache.CaptureNativeSemanticState(owner)
	if err != nil {
		t.Fatalf("CaptureNativeSemanticState(capCheck): %v", err)
	}
	if err := capCheck.BeginRefreshNativeCut(); err != nil {
		t.Fatalf("capCheck.BeginRefreshNativeCut: %v", err)
	}
	capCheck.CommitRefreshNativeCut()
	if err := capCheck.Close(); err != nil {
		t.Fatalf("capCheck.Close: %v", err)
	}
	cache.drainSemanticCleanup()
	if postStats := cache.cow.budget.Stats(); postStats.ExternalLeases != preStats.ExternalLeases || postStats.ExternalBytes != preStats.ExternalBytes {
		t.Fatalf("COWBudget leaked across capture+refresh+close: before=%+v after=%+v", preStats, postStats)
	}

	// 5. Closed DB: BeginRefreshNativeCut returns ErrClosed while leaving capture's cut intact until Close.
	cap2, err := cache.CaptureNativeSemanticState(owner)
	if err != nil {
		t.Fatalf("CaptureNativeSemanticState(cap2): %v", err)
	}
	if err := cache.Close(); err != nil {
		t.Fatalf("cache.Close: %v", err)
	}
	if err := cap2.BeginRefreshNativeCut(); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("closed DB BeginRefreshNativeCut err=%v want ErrClosed", err)
	}
	if cap2.cut == nil {
		t.Fatalf("closed DB BeginRefreshNativeCut clobbered cap2.cut")
	}
	if err := cap2.Close(); err != nil {
		t.Fatalf("cap2.Close after DB close: %v", err)
	}
	cache.drainSemanticCleanup()
	if !cache.semanticCleanupTerminal() {
		t.Fatalf("semanticCleanupTerminal returned false after DB+cap2 Close")
	}
	if got := cache.cow.activeCuts.Load(); got != 0 {
		t.Fatalf("activeCuts after DB+cap2 Close = %d, want 0", got)
	}
	if err := backend.Close(); err != nil {
		t.Fatalf("backend.Close: %v", err)
	}
	if stats := cache.cow.budget.Stats(); stats.TotalBytes != 0 || stats.ReservedBytes != 0 || stats.DeferredBytes != 0 || stats.ExternalLeases != 0 {
		t.Fatalf("COWBudget leaked after DB+backend+capture Close: %+v", stats)
	}
	_ = context.Background()
}

func BenchmarkW13_4_RefreshNativeCut(b *testing.B) {
	b.Run("NoopUnchanged", func(b *testing.B) {
		cache, _ := w13_4_openRefreshNativeCutFixtureTB(b)
		cap, err := cache.CaptureNativeSemanticState(cache.cow.txnOwner)
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = cap.Close() }()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := cap.BeginRefreshNativeCut(); err != nil {
				b.Fatal(err)
			}
			cap.CommitRefreshNativeCut()
		}
	})

	b.Run("AdvanceRefreshVsReopen/InPlaceRefresh", func(b *testing.B) {
		cache, backend := w13_4_openRefreshNativeCutFixtureTB(b)
		owner := cache.cow.txnOwner
		cap, err := cache.CaptureNativeSemanticState(owner)
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = cap.Close() }()
		cutA := cache.cow.retainCut()
		defer func() { _ = cache.cow.releaseCut(cutA) }()
		_ = w13_4_commitNextSemanticCut(b, cache, backend, "bench-cut-b")
		cutB := cache.cow.retainCut()
		defer func() { _ = cache.cow.releaseCut(cutB) }()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if i&1 == 0 {
				cache.cow.liveCut.Store(cutA)
			} else {
				cache.cow.liveCut.Store(cutB)
			}
			if err := cap.BeginRefreshNativeCut(); err != nil {
				b.Fatal(err)
			}
			cap.CommitRefreshNativeCut()
		}
		b.StopTimer()
		cache.cow.liveCut.Store(cutB)
	})

	b.Run("AdvanceRefreshVsReopen/CaptureAndClose", func(b *testing.B) {
		cache, _ := w13_4_openRefreshNativeCutFixtureTB(b)
		owner := cache.cow.txnOwner
		var _ *memtable.COWBudget = cache.cow.budget
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			cap, err := cache.CaptureNativeSemanticState(owner)
			if err != nil {
				b.Fatal(err)
			}
			if err := cap.Close(); err != nil {
				b.Fatal(err)
			}
		}
	})
}
