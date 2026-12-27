package collections

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"runtime/debug"
	"testing"
	"unsafe"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/txnhistory"
)

func w14OpenIndexedManager(tb testing.TB, profile treedb.Profile, names ...string) (*treedb.DB, *CollectionManager, func() error) {
	tb.Helper()
	dir := tb.TempDir()
	opts := treedb.OptionsFor(profile, dir)
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		tb.Fatalf("treedb.Open: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		tb.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	for _, name := range names {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: name,
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatJSON,
			},
			Indexes: []IndexDefinition{
				{Name: "idx_cat", Field: "cat", ValueType: IndexValueString},
			},
		}); err != nil {
			_ = mgr.Close()
			_ = owner.Close()
			tb.Fatalf("CreateCollection(%s): %v", name, err)
		}
	}
	closed := false
	closeAll := func() error {
		if closed {
			return nil
		}
		closed = true
		return errors.Join(mgr.Close(), owner.Close())
	}
	tb.Cleanup(func() {
		if err := closeAll(); err != nil {
			tb.Errorf("closeAll: %v", err)
		}
	})
	return owner, mgr, closeAll
}

func w14AcquireSamePooledTxn(tb testing.TB, mgr *CollectionManager, warm func() *NativeJSONTxn, names ...string) *NativeJSONTxn {
	tb.Helper()
	for attempt := 0; attempt < 64; attempt++ {
		txWarm := warm()
		if err := txWarm.releasePooled(); err != nil {
			tb.Fatalf("warmup releasePooled: %v", err)
		}
		var (
			cand *NativeJSONTxn
			err  error
		)
		if len(names) == 1 {
			cand, err = mgr.nativeJSON.beginPooled(names[0])
		} else {
			cand, err = mgr.nativeJSON.beginPooled(names[0], names[1:]...)
		}
		if err != nil {
			tb.Fatalf("beginPooled: %v", err)
		}
		if cand == txWarm {
			return cand
		}
		if err := cand.releasePooled(); err != nil {
			tb.Fatalf("retry releasePooled: %v", err)
		}
	}
	tb.Fatalf("failed to re-acquire warmed NativeJSONTxn from sync.Pool after 64 attempts")
	return nil
}

func TestW14_4_InsertEffectsPooledBackingAndPreCollapse(t *testing.T) {
	_, mgr, _ := w14OpenIndexedManager(t, treedb.ProfileCommandWALRelaxed, "w14_eff_a", "w14_eff_b")

	// Pin GC and OS thread across sync.Pool Put -> Get handoffs.
	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	nativeJSONTxnBatchEffStrongPool.drain()
	defer nativeJSONTxnBatchEffStrongPool.drain()

	const batchN = 64
	makeBatch := func(prefix string, round int) ([][]byte, [][]byte) {
		ids := make([][]byte, batchN)
		docs := make([][]byte, batchN)
		for i := 0; i < batchN; i++ {
			ids[i] = []byte(fmt.Sprintf("%s-%03d-%04d", prefix, round, i))
			docs[i] = []byte(fmt.Sprintf(`{"id":%d,"cat":"c-%d-%d","val":%d}`, i, round, i%7, round*100+i))
		}
		return ids, docs
	}

	// 1. Single-collection indexed insert: finalizeNativeRowsWithStats must allocate
	//    g.effects directly from tx.batchEffects with 0 overflow slices on warm reuse.
	const perRowEffects = 3 // primary + index_state + 1 secondary index
	var effBasePtr *txnhistory.Effect
	warmRound := 0
	txSingle := w14AcquireSamePooledTxn(t, mgr, func() *NativeJSONTxn {
		warmRound++
		nativeJSONTxnBatchEffStrongPool.drain()
		tx, err := mgr.nativeJSON.beginPooled("w14_eff_a")
		if err != nil {
			t.Fatalf("warm single beginPooled: %v", err)
		}
		tx.batchEffects = nil
		ids, docs := makeBatch("s", warmRound)
		if err := tx.InsertBatchInto("w14_eff_a", ids, docs); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("warm single InsertBatchInto: %v", err)
		}
		if err := tx.Commit(); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("warm single Commit: %v", err)
		}
		if cap(tx.batchEffects) < perRowEffects*batchN {
			gotCap := cap(tx.batchEffects)
			_ = tx.releasePooled()
			t.Fatalf("warm single batchEffects cap=%d before releasePooled, want >= %d", gotCap, perRowEffects*batchN)
		}
		effBasePtr = &tx.batchEffects[:1][0]
		return tx
	}, "w14_eff_a")

	// releasePooled detaches eligible batchEffects into nativeJSONTxnBatchEffStrongPool
	// so *tx never aliases strong-pooled slices; finalizeNativeRowsWithStats pops it lazily.
	if cap(txSingle.batchEffects) != 0 {
		gotCap := cap(txSingle.batchEffects)
		_ = txSingle.releasePooled()
		t.Fatalf("expected detached batchEffects after releasePooled, got cap=%d", gotCap)
	}
	ids1, docs1 := makeBatch("s-steady", 1)
	if err := txSingle.InsertBatchInto("w14_eff_a", ids1, docs1); err != nil {
		_ = txSingle.releasePooled()
		t.Fatalf("steady single InsertBatchInto: %v", err)
	}
	if err := txSingle.finalizeNativeRowsWithStats(false, nil); err != nil {
		_ = txSingle.releasePooled()
		t.Fatalf("steady single finalizeNativeRowsWithStats: %v", err)
	}
	gotEff := txSingle.bindings[0].effects
	if len(gotEff) != perRowEffects*batchN {
		_ = txSingle.releasePooled()
		t.Fatalf("steady single effects len=%d, want %d", len(gotEff), perRowEffects*batchN)
	}
	if &gotEff[0] != effBasePtr {
		_ = txSingle.releasePooled()
		t.Fatalf("steady single g.effects did not reuse tx.batchEffects backing")
	}
	if len(txSingle.batchEffectsOverflow) != 0 {
		_ = txSingle.releasePooled()
		t.Fatalf("steady single allocated unexpected batchEffectsOverflow len=%d", len(txSingle.batchEffectsOverflow))
	}
	if err := txSingle.releasePooled(); err != nil {
		t.Fatalf("steady single releasePooled: %v", err)
	}

	// 2. Multi-collection composite commit: both bindings' g.effects must live in
	//    disjoint spans of tx.batchEffects with zero overflow on warm reuse.
	wantMultiCap := 4 * perRowEffects * batchN // 3*batchN (binding 0) + 3*batchN (binding 1) + 6*batchN (merged)
	var multiEffBase *txnhistory.Effect
	txMulti := w14AcquireSamePooledTxn(t, mgr, func() *NativeJSONTxn {
		warmRound++
		nativeJSONTxnBatchEffStrongPool.drain()
		tx, err := mgr.nativeJSON.beginPooled("w14_eff_a", "w14_eff_b")
		if err != nil {
			t.Fatalf("warm multi beginPooled: %v", err)
		}
		tx.batchEffects = nil
		idsA, docsA := makeBatch("ma", warmRound)
		idsB, docsB := makeBatch("mb", warmRound)
		if err := tx.InsertBatchInto("w14_eff_a", idsA, docsA); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("warm multi InsertBatchInto(a): %v", err)
		}
		if err := tx.InsertBatchInto("w14_eff_b", idsB, docsB); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("warm multi InsertBatchInto(b): %v", err)
		}
		if err := tx.Commit(); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("warm multi Commit: %v", err)
		}
		if cap(tx.batchEffects) < wantMultiCap {
			gotCap := cap(tx.batchEffects)
			_ = tx.releasePooled()
			t.Fatalf("warm multi batchEffects cap=%d before releasePooled, want >= %d", gotCap, wantMultiCap)
		}
		multiEffBase = &tx.batchEffects[:1][0]
		return tx
	}, "w14_eff_a", "w14_eff_b")

	if cap(txMulti.batchEffects) != 0 {
		gotCap := cap(txMulti.batchEffects)
		_ = txMulti.releasePooled()
		t.Fatalf("expected detached multi batchEffects after releasePooled, got cap=%d", gotCap)
	}
	idsA, docsA := makeBatch("ma-steady", 1)
	idsB, docsB := makeBatch("mb-steady", 1)
	if err := txMulti.InsertBatchInto("w14_eff_a", idsA, docsA); err != nil {
		_ = txMulti.releasePooled()
		t.Fatalf("steady multi InsertBatchInto(a): %v", err)
	}
	if err := txMulti.InsertBatchInto("w14_eff_b", idsB, docsB); err != nil {
		_ = txMulti.releasePooled()
		t.Fatalf("steady multi InsertBatchInto(b): %v", err)
	}
	if err := txMulti.finalizeNativeRowsWithStats(false, nil); err != nil {
		_ = txMulti.releasePooled()
		t.Fatalf("steady multi finalizeNativeRowsWithStats: %v", err)
	}
	eff0 := txMulti.bindings[0].effects
	eff1 := txMulti.bindings[1].effects
	if len(eff0) != perRowEffects*batchN || len(eff1) != perRowEffects*batchN {
		_ = txMulti.releasePooled()
		t.Fatalf("steady multi effects lens=(%d,%d), want (%d,%d)", len(eff0), len(eff1), perRowEffects*batchN, perRowEffects*batchN)
	}
	if &eff0[0] != multiEffBase || &eff1[0] != &txMulti.batchEffects[perRowEffects*batchN] {
		_ = txMulti.releasePooled()
		t.Fatalf("steady multi effects missed disjoint tx.batchEffects spans")
	}
	if len(txMulti.batchEffectsOverflow) != 0 {
		_ = txMulti.releasePooled()
		t.Fatalf("steady multi allocated unexpected batchEffectsOverflow len=%d", len(txMulti.batchEffectsOverflow))
	}
	if err := txMulti.releasePooled(); err != nil {
		t.Fatalf("steady multi releasePooled: %v", err)
	}

	// 3. preCollapse (> txnhistory.MaxJournalCapacity) and ErrCOWCapacity admission paths.
	overCount := txnhistory.MaxJournalCapacity + 16
	primaryEntries := make([]directBufferedRootEntry, overCount)
	primaryMuts := make([]memtable.COWMutation, overCount)
	secEntries := make([]directBufferedSecondaryRootEntry, overCount)
	for i := 0; i < overCount; i++ {
		k := []byte(fmt.Sprintf("k-%06d", i))
		primaryEntries[i] = directBufferedRootEntry{key: k, value: []byte("v"), flags: node.FlagInline}
		secEntries[i] = directBufferedSecondaryRootEntry{key: k}
	}
	plan := &directBufferedInsertPlan{
		primaryRootName: "w14_eff_a/docs",
		rootNames:       []string{"w14_eff_a/docs", "w14_eff_a/idx/cat"},
		policies:        []backenddb.OrderedRootStoragePolicy{0, 0},
		primaryEntries:  primaryEntries,
		secondaryRootPlans: []directBufferedSecondaryRootPlan{
			{rootName: "w14_eff_a/idx/cat", runtimeIdx: 0, entries: secEntries, sets: overCount},
		},
	}
	var fakeTxn NativeJSONTxn
	fakeTxn.pooled = true
	fakeTxn.batchEffects = make([]txnhistory.Effect, 0, 16)
	fakeBase := &fakeTxn.batchEffects[:1][0]

	// 3a. ErrCOWCapacity must fail BEFORE touching fakeTxn.batchEffectsUsed.
	_, _, err := extractNativeInsertEffectsAndTextPtrWithTxn(
		"w14_eff_a", 7, plan, primaryMuts,
		func(uint64) error { return memtable.ErrCOWCapacity },
		nil, nil, &fakeTxn,
	)
	if !errors.Is(err, memtable.ErrCOWCapacity) {
		t.Fatalf("expected ErrCOWCapacity, got %v", err)
	}
	if fakeTxn.batchEffectsUsed != 0 {
		t.Fatalf("batchEffectsUsed=%d after ErrCOWCapacity, want 0", fakeTxn.batchEffectsUsed)
	}

	// 3b. Successful preCollapse must slice [:0] from tx.batchEffects and produce
	//     exact CapacityBarrierEffect entries without aliasing or reallocating.
	additional, preEffects, err := extractNativeInsertEffectsAndTextPtrWithTxn(
		"w14_eff_a", 7, plan, primaryMuts,
		func(uint64) error { return nil },
		nil, nil, &fakeTxn,
	)
	if err != nil {
		t.Fatalf("preCollapse extractNativeInsertEffectsAndTextPtrWithTxn: %v", err)
	}
	if len(additional) != 1 || len(preEffects) != 2 {
		t.Fatalf("preCollapse got additional=%d effects=%d, want 1 and 2", len(additional), len(preEffects))
	}
	if &preEffects[0] != fakeBase {
		t.Fatalf("preCollapse effects did not reuse fakeTxn.batchEffects backing")
	}
	for i, ef := range preEffects {
		if ef.Kind != txnhistory.CapacityBarrierEffect {
			t.Fatalf("preCollapse effect[%d].Kind=%v, want CapacityBarrierEffect", i, ef.Kind)
		}
	}
	if fakeTxn.batchEffectsUsed != 2 {
		t.Fatalf("preCollapse batchEffectsUsed=%d, want 2", fakeTxn.batchEffectsUsed)
	}
	fakeTxn.clearAndPromoteBatchBuffersLocked()
	if fakeTxn.batchEffectsUsed != 0 || len(fakeTxn.batchEffects) != 0 {
		t.Fatalf("after clearAndPromoteBatchBuffersLocked: used=%d len=%d", fakeTxn.batchEffectsUsed, len(fakeTxn.batchEffects))
	}
}

type w14CaptureIntentCore struct {
	backenddb.NativeConditionalTxn
	onCommit func(intent *backenddb.CommandWALIntent) (backenddb.NativePublicationResult, error, bool)
}

func (c *w14CaptureIntentCore) CommitNative(native *backenddb.NativePreparedPublication, intent *backenddb.CommandWALIntent, sync bool) (backenddb.NativePublicationResult, error) {
	if c.onCommit != nil {
		if res, err, intercept := c.onCommit(intent); intercept {
			return res, err
		}
	}
	return c.NativeConditionalTxn.CommitNative(native, intent, sync)
}

func TestW14_4_CompositeWALPayloadBufReuseBoundedAndErrorDetach(t *testing.T) {
	// 1. Consecutive multi-collection composite commits reuse compositeWALPayloadBuf
	//    across pooled txns and replay identically from Command WAL with zero corruption.
	dir := t.TempDir()
	openDB := func() (*treedb.DB, *CollectionManager) {
		opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
		opts.MemtableMode = "cow_btree"
		opts.FlushThreshold = 1 << 30
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			_ = owner.Close()
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		return owner, NewCollectionManager(backend)
	}

	owner, mgr := openDB()
	for _, name := range []string{"w14_wal_a", "w14_wal_b"} {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    name,
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
	}

	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	expectedA := make(map[string][]byte)
	expectedB := make(map[string][]byte)

	commitPair := func(tx *NativeJSONTxn, round int) {
		idA := []byte(fmt.Sprintf("ra-%04d", round))
		docA := []byte(fmt.Sprintf(`{"id":%d,"side":"alpha","pad":"%032d"}`, 1000+round, round))
		idB := []byte(fmt.Sprintf("rb-%04d", round))
		docB := []byte(fmt.Sprintf(`{"id":%d,"side":"beta","pad":"%032d"}`, 1000+round, round*7))
		if err := tx.InsertBatchInto("w14_wal_a", [][]byte{idA}, [][]byte{docA}); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("round %d InsertBatchInto(a): %v", round, err)
		}
		if err := tx.InsertBatchInto("w14_wal_b", [][]byte{idB}, [][]byte{docB}); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("round %d InsertBatchInto(b): %v", round, err)
		}
		if err := tx.Commit(); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("round %d Commit: %v", round, err)
		}
		expectedA[string(idA)] = docA
		expectedB[string(idB)] = docB
	}

	round := 0
	tx := w14AcquireSamePooledTxn(t, mgr, func() *NativeJSONTxn {
		round++
		txW, err := mgr.nativeJSON.beginPooled("w14_wal_a", "w14_wal_b")
		if err != nil {
			t.Fatalf("warm beginPooled: %v", err)
		}
		txW.compositeWALPayloadBuf = nil
		commitPair(txW, round)
		return txW
	}, "w14_wal_a", "w14_wal_b")

	if cap(tx.compositeWALPayloadBuf) == 0 || cap(tx.compositeWALPayloadBuf) > nativeJSONTxnCompositeWALMaxCap {
		_ = tx.releasePooled()
		t.Fatalf("warm compositeWALPayloadBuf cap=%d, want (0, %d]", cap(tx.compositeWALPayloadBuf), nativeJSONTxnCompositeWALMaxCap)
	}
	warmBufPtr := &tx.compositeWALPayloadBuf[:1][0]

	// Run 5 verified steady-state commits on re-acquired warmed pooled txns and
	// prove exact backing-pointer reuse (re-warming via w14AcquireSamePooledTxn
	// on each step so Go's -race sync.Pool drop heuristic cannot flake).
	for i := 0; i < 5; i++ {
		if i > 0 {
			tx = w14AcquireSamePooledTxn(t, mgr, func() *NativeJSONTxn {
				round++
				txW, err := mgr.nativeJSON.beginPooled("w14_wal_a", "w14_wal_b")
				if err != nil {
					t.Fatalf("iter %d warm beginPooled: %v", i, err)
				}
				commitPair(txW, round)
				return txW
			}, "w14_wal_a", "w14_wal_b")
			warmBufPtr = &tx.compositeWALPayloadBuf[:1][0]
		}
		round++
		commitPair(tx, round)
		if cap(tx.compositeWALPayloadBuf) == 0 {
			_ = tx.releasePooled()
			t.Fatalf("iter %d: compositeWALPayloadBuf unexpectedly nil after clean commit", i)
		}
		if &tx.compositeWALPayloadBuf[:1][0] != warmBufPtr {
			_ = tx.releasePooled()
			t.Fatalf("iter %d: compositeWALPayloadBuf reallocated instead of reusing warmed backing", i)
		}
		if len(tx.compositeWALPayloadBuf) != 0 {
			_ = tx.releasePooled()
			t.Fatalf("iter %d: compositeWALPayloadBuf len=%d, want 0 after closeLocked", i, len(tx.compositeWALPayloadBuf))
		}
		if err := tx.releasePooled(); err != nil {
			t.Fatalf("iter %d releasePooled: %v", i, err)
		}
	}

	// 2. Oversized composite payload (> nativeJSONTxnCompositeWALMaxCap) must NOT
	//    grow or retain an oversized compositeWALPayloadBuf.
	txBig, err := mgr.nativeJSON.beginPooled("w14_wal_a", "w14_wal_b")
	if err != nil {
		t.Fatalf("big beginPooled: %v", err)
	}
	txBig.compositeWALPayloadBuf = nil
	bigPad := bytes.Repeat([]byte("x"), 150<<10)
	bigIDa := []byte("big-a")
	bigDocA := append(append([]byte(`{"id":9991,"blob":"`), bigPad...), []byte(`"}`)...)
	bigIDb := []byte("big-b")
	bigDocB := append(append([]byte(`{"id":9992,"blob":"`), bigPad...), []byte(`"}`)...)
	if err := txBig.InsertBatchInto("w14_wal_a", [][]byte{bigIDa}, [][]byte{bigDocA}); err != nil {
		_ = txBig.releasePooled()
		t.Fatalf("big InsertBatchInto(a): %v", err)
	}
	if err := txBig.InsertBatchInto("w14_wal_b", [][]byte{bigIDb}, [][]byte{bigDocB}); err != nil {
		_ = txBig.releasePooled()
		t.Fatalf("big InsertBatchInto(b): %v", err)
	}
	if err := txBig.Commit(); err != nil {
		_ = txBig.releasePooled()
		t.Fatalf("big Commit: %v", err)
	}
	if cap(txBig.compositeWALPayloadBuf) > nativeJSONTxnCompositeWALMaxCap || txBig.compositeWALPayloadBuf != nil {
		_ = txBig.releasePooled()
		t.Fatalf("oversized composite payload retained compositeWALPayloadBuf cap=%d", cap(txBig.compositeWALPayloadBuf))
	}
	if err := txBig.releasePooled(); err != nil {
		t.Fatalf("big releasePooled: %v", err)
	}
	expectedA[string(bigIDa)] = bigDocA
	expectedB[string(bigIDb)] = bigDocB

	// Direct pre-populated oversized compositeWALPayloadBuf must be dropped in closeLocked + releasePooled.
	txOver, err := mgr.nativeJSON.beginPooled("w14_wal_a", "w14_wal_b")
	if err != nil {
		t.Fatalf("over beginPooled: %v", err)
	}
	txOver.compositeWALPayloadBuf = make([]byte, 0, nativeJSONTxnCompositeWALMaxCap+1)
	if err := txOver.releasePooled(); err != nil {
		t.Fatalf("over releasePooled: %v", err)
	}
	if txOver.compositeWALPayloadBuf != nil {
		t.Fatalf("releasePooled failed to drop oversized compositeWALPayloadBuf cap=%d", cap(txOver.compositeWALPayloadBuf))
	}

	// 3. sealed == true must NOT alias compositeWALPayloadBuf.
	txSealed, err := mgr.nativeJSON.beginPooled("w14_wal_a", "w14_wal_b")
	if err != nil {
		t.Fatalf("sealed beginPooled: %v", err)
	}
	preWarm := make([]byte, 0, 4096)
	preWarmPtr := &preWarm[:1][0]
	txSealed.compositeWALPayloadBuf = preWarm
	sealedPayloadAliased := false
	txSealed.core = &w14CaptureIntentCore{
		NativeConditionalTxn: txSealed.core,
		onCommit: func(intent *backenddb.CommandWALIntent) (backenddb.NativePublicationResult, error, bool) {
			// Sealed commits must allocate a fresh payload rather than reusing compositeWALPayloadBuf.
			if txSealed.compositeWALPayloadBuf == nil || &txSealed.compositeWALPayloadBuf[:1][0] != preWarmPtr {
				sealedPayloadAliased = true
			}
			// Check intent payload does not touch preWarm (preWarm bytes stay zeroed).
			for _, b := range preWarm[:cap(preWarm)] {
				if b != 0 {
					sealedPayloadAliased = true
					break
				}
			}
			return backenddb.NativePublicationResult{}, nil, false
		},
	}
	sealedIDa := []byte("sealed-a")
	sealedDocA := []byte(`{"id":8801,"side":"sealed-alpha"}`)
	sealedIDb := []byte("sealed-b")
	sealedDocB := []byte(`{"id":8802,"side":"sealed-beta"}`)
	if err := txSealed.InsertBatchInto("w14_wal_a", [][]byte{sealedIDa}, [][]byte{sealedDocA}); err != nil {
		_ = txSealed.releasePooled()
		t.Fatalf("sealed InsertBatchInto(a): %v", err)
	}
	if err := txSealed.InsertBatchInto("w14_wal_b", [][]byte{sealedIDb}, [][]byte{sealedDocB}); err != nil {
		_ = txSealed.releasePooled()
		t.Fatalf("sealed InsertBatchInto(b): %v", err)
	}
	if err := txSealed.commit(true); err != nil {
		_ = txSealed.releasePooled()
		t.Fatalf("sealed commit: %v", err)
	}
	if sealedPayloadAliased {
		_ = txSealed.releasePooled()
		t.Fatalf("sealed composite commit aliased or modified compositeWALPayloadBuf")
	}
	if err := txSealed.releasePooled(); err != nil {
		t.Fatalf("sealed releasePooled: %v", err)
	}
	expectedA[string(sealedIDa)] = sealedDocA
	expectedB[string(sealedIDb)] = sealedDocB

	// 4. Error / Uncertain CommitNative outcome must detach compositeWALPayloadBuf (= nil).
	for _, tc := range []struct {
		name      string
		res       backenddb.NativePublicationResult
		commitErr error
	}{
		{name: "error", res: backenddb.NativePublicationResult{}, commitErr: errors.New("injected wal failure")},
		{name: "ambiguous", res: backenddb.NativePublicationResult{Assigned: true, Uncertain: true}, commitErr: ErrCommitAmbiguous},
	} {
		txErr, err := mgr.nativeJSON.beginPooled("w14_wal_a", "w14_wal_b")
		if err != nil {
			t.Fatalf("%s beginPooled: %v", tc.name, err)
		}
		txErr.compositeWALPayloadBuf = make([]byte, 0, 4096)
		txErr.core = &w14CaptureIntentCore{
			NativeConditionalTxn: txErr.core,
			onCommit: func(*backenddb.CommandWALIntent) (backenddb.NativePublicationResult, error, bool) {
				return tc.res, tc.commitErr, true
			},
		}
		if err := txErr.InsertBatchInto("w14_wal_a", [][]byte{[]byte("err-a-" + tc.name)}, [][]byte{[]byte(`{"id":1}`)}); err != nil {
			_ = txErr.releasePooled()
			t.Fatalf("%s InsertBatchInto(a): %v", tc.name, err)
		}
		if err := txErr.InsertBatchInto("w14_wal_b", [][]byte{[]byte("err-b-" + tc.name)}, [][]byte{[]byte(`{"id":2}`)}); err != nil {
			_ = txErr.releasePooled()
			t.Fatalf("%s InsertBatchInto(b): %v", tc.name, err)
		}
		if err := txErr.Commit(); err == nil {
			_ = txErr.releasePooled()
			t.Fatalf("%s: expected Commit error, got nil", tc.name)
		}
		if txErr.compositeWALPayloadBuf != nil {
			_ = txErr.releasePooled()
			t.Fatalf("%s: compositeWALPayloadBuf was not detached on failed/ambiguous commit", tc.name)
		}
		if err := txErr.releasePooled(); err != nil {
			t.Fatalf("%s releasePooled: %v", tc.name, err)
		}
	}

	// 5. Close WITHOUT checkpointing and reopen to prove every composite WAL frame
	//    replays cleanly with zero cross-commit payload corruption.
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := owner.Close(); err != nil {
		t.Fatalf("owner.Close: %v", err)
	}

	owner2, mgr2 := openDB()
	defer func() {
		_ = mgr2.Close()
		_ = owner2.Close()
	}()
	colA, err := mgr2.OpenCollection("w14_wal_a")
	if err != nil {
		t.Fatalf("reopen OpenCollection(a): %v", err)
	}
	colB, err := mgr2.OpenCollection("w14_wal_b")
	if err != nil {
		t.Fatalf("reopen OpenCollection(b): %v", err)
	}
	for id, want := range expectedA {
		got, err := colA.Get([]byte(id))
		if err != nil {
			t.Fatalf("reopen a Get(%q): %v", id, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("reopen a(%q) mismatch: got %q want %q", id, got, want)
		}
	}
	for id, want := range expectedB {
		got, err := colB.Get([]byte(id))
		if err != nil {
			t.Fatalf("reopen b Get(%q): %v", id, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("reopen b(%q) mismatch: got %q want %q", id, got, want)
		}
	}
}

func TestW14_4_SmallDocChunks512KiBReuseAndCapDrop(t *testing.T) {
	nativeByteChunkStrongPool.drain()
	defer nativeByteChunkStrongPool.drain()

	if nativeJSONTxnSmallDocSlabMaxCap != 512<<10 {
		t.Fatalf("nativeJSONTxnSmallDocSlabMaxCap=%d, want %d", nativeJSONTxnSmallDocSlabMaxCap, 512<<10)
	}
	if nativeJSONTxnSmallDocSlabMaxCap > nativeJSONTxnPoolMaxBufferBytes {
		t.Fatalf("nativeJSONTxnSmallDocSlabMaxCap=%d > 2 MiB ceiling %d", nativeJSONTxnSmallDocSlabMaxCap, nativeJSONTxnPoolMaxBufferBytes)
	}

	_, mgr, _ := w14OpenIndexedManager(t, treedb.ProfileCommandWALRelaxed, "w14_slab_docs")

	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	// 1024 * 256 B = 256 KiB exact total document bytes (fits within 512 KiB slab cap).
	const batchN = 1024
	const docLen = 256
	make256KiBBatch := func(round int) ([][]byte, [][]byte) {
		ids := make([][]byte, batchN)
		docs := make([][]byte, batchN)
		for i := 0; i < batchN; i++ {
			ids[i] = []byte(fmt.Sprintf("sd-%03d-%04d", round, i))
			prefix := fmt.Sprintf(`{"id":%d,"cat":"c%02d","r":%d,"p":"`, 100000+i, i%16, 100+round)
			suffix := `"}`
			padLen := docLen - len(prefix) - len(suffix)
			doc := make([]byte, docLen)
			n := copy(doc, prefix)
			for j := 0; j < padLen; j++ {
				doc[n+j] = byte('a' + (round+i+j)%26)
			}
			copy(doc[n+padLen:], suffix)
			docs[i] = doc
		}
		return ids, docs
	}

	var warmChunkPtrs []uintptr
	round := 0
	tx := w14AcquireSamePooledTxn(t, mgr, func() *NativeJSONTxn {
		round++
		nativeByteChunkStrongPool.drain()
		txW, err := mgr.nativeJSON.beginPooled("w14_slab_docs")
		if err != nil {
			t.Fatalf("warm beginPooled: %v", err)
		}
		txW.smallDocChunks = nativePooledByteChunks{}
		ids, docs := make256KiBBatch(round)
		if err := txW.InsertBatchInto("w14_slab_docs", ids, docs); err != nil {
			_ = txW.releasePooled()
			t.Fatalf("warm InsertBatchInto: %v", err)
		}
		if err := txW.Commit(); err != nil {
			_ = txW.releasePooled()
			t.Fatalf("warm Commit: %v", err)
		}
		if txW.smallDocChunks.totalBytes != batchN*docLen || len(txW.smallDocChunks.chunks) == 0 {
			_ = txW.releasePooled()
			t.Fatalf("warm smallDocChunks totalBytes=%d chunks=%d, want %d (>0 chunks)",
				txW.smallDocChunks.totalBytes, len(txW.smallDocChunks.chunks), batchN*docLen)
		}
		warmChunkPtrs = warmChunkPtrs[:0]
		for _, ch := range txW.smallDocChunks.chunks {
			warmChunkPtrs = append(warmChunkPtrs, uintptr(unsafe.Pointer(&ch[:1][0])))
		}
		return txW
	}, "w14_slab_docs")

	// W19-1 detaches eligible >=4 KiB chunks into nativeByteChunkStrongPool on releasePooled
	// so *tx never aliases strong-pooled chunks; steady InsertBatchInto pops them back lazily.
	if tx.smallDocChunks.totalBytes != 0 || len(tx.smallDocChunks.chunks) != 0 {
		_ = tx.releasePooled()
		t.Fatalf("expected detached smallDocChunks after releasePooled: totalBytes=%d chunks=%d",
			tx.smallDocChunks.totalBytes, len(tx.smallDocChunks.chunks))
	}

	// Steady-state 256 KiB batch must reuse every pooled smallDocChunks slab with 0 reallocs.
	round++
	idsSteady, docsSteady := make256KiBBatch(round)
	if err := tx.InsertBatchInto("w14_slab_docs", idsSteady, docsSteady); err != nil {
		_ = tx.releasePooled()
		t.Fatalf("steady InsertBatchInto: %v", err)
	}
	if len(tx.smallDocChunks.chunks) != len(warmChunkPtrs) {
		_ = tx.releasePooled()
		t.Fatalf("steady smallDocChunks count=%d, want %d", len(tx.smallDocChunks.chunks), len(warmChunkPtrs))
	}
	// Verify every warm chunk pointer is still present in smallDocChunks (no new slabs allocated).
	gotPtrs := make(map[uintptr]bool, len(tx.smallDocChunks.chunks))
	for _, ch := range tx.smallDocChunks.chunks {
		gotPtrs[uintptr(unsafe.Pointer(&ch[:1][0]))] = true
	}
	for i, ptr := range warmChunkPtrs {
		if !gotPtrs[ptr] {
			_ = tx.releasePooled()
			t.Fatalf("steady smallDocChunks replaced chunk[%d] instead of reusing it", i)
		}
	}
	if err := tx.Commit(); err != nil {
		_ = tx.releasePooled()
		t.Fatalf("steady Commit: %v", err)
	}
	if err := tx.releasePooled(); err != nil {
		t.Fatalf("steady releasePooled: %v", err)
	}

	// Verify > 512 KiB slab is NOT retained by allocSmallDocChunk, and oversized
	// smallDocChunks is dropped on releasePooled.
	txOver, err := mgr.nativeJSON.beginPooled("w14_slab_docs")
	if err != nil {
		t.Fatalf("over beginPooled: %v", err)
	}
	txOver.smallDocChunks = nativePooledByteChunks{}
	bigSlab := txOver.allocSmallDocChunk(nativeJSONTxnSmallDocSlabMaxCap + 1)
	if len(bigSlab) != nativeJSONTxnSmallDocSlabMaxCap+1 {
		_ = txOver.releasePooled()
		t.Fatalf("bigSlab len=%d, want %d", len(bigSlab), nativeJSONTxnSmallDocSlabMaxCap+1)
	}
	if txOver.smallDocChunks.totalBytes != 0 || len(txOver.smallDocChunks.chunks) != 0 {
		_ = txOver.releasePooled()
		t.Fatalf("oversized >512KiB slab was retained: totalBytes=%d chunks=%d",
			txOver.smallDocChunks.totalBytes, len(txOver.smallDocChunks.chunks))
	}
	// Direct pre-populated oversized smallDocChunks must be dropped in releasePooled.
	txOver.smallDocChunks.chunks = [][]byte{make([]byte, nativeJSONTxnSmallDocSlabMaxCap+1)}
	txOver.smallDocChunks.totalBytes = nativeJSONTxnSmallDocSlabMaxCap + 1
	if err := txOver.releasePooled(); err != nil {
		t.Fatalf("over releasePooled: %v", err)
	}
	if txOver.smallDocChunks.totalBytes != 0 || len(txOver.smallDocChunks.chunks) != 0 {
		t.Fatalf("releasePooled failed to drop oversized smallDocChunks: totalBytes=%d chunks=%d",
			txOver.smallDocChunks.totalBytes, len(txOver.smallDocChunks.chunks))
	}
}

func w14OpenBenchIndexedManager(tb testing.TB, names ...string) (*treedb.DB, *CollectionManager) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, tb.TempDir())
	opts.MemtableMode = "cow_btree"
	owner, err := treedb.Open(opts)
	if err != nil {
		tb.Fatalf("treedb.Open: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		tb.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	for _, name := range names {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: name,
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatJSON,
			},
			Indexes: []IndexDefinition{
				{Name: "idx_cat", Field: "cat", ValueType: IndexValueString},
			},
		}); err != nil {
			_ = mgr.Close()
			_ = owner.Close()
			tb.Fatalf("CreateCollection(%s): %v", name, err)
		}
	}
	tb.Cleanup(func() {
		if err := errors.Join(mgr.Close(), owner.Close()); err != nil {
			tb.Errorf("close bench db: %v", err)
		}
	})
	return owner, mgr
}

func BenchmarkW14_InsertBatch256KiB_Indexed_Pooled(b *testing.B) {
	owner, mgr := w14OpenBenchIndexedManager(b, "w14_bench_ins")
	const batchN = 1024
	const docLen = 256
	ids := make([][]byte, batchN)
	docs := make([][]byte, batchN)
	pad := bytes.Repeat([]byte("z"), docLen-64)
	for i := 0; i < batchN; i++ {
		ids[i] = make([]byte, 16)
		docs[i] = []byte(fmt.Sprintf(`{"id":%d,"cat":"c%02d","p":"%s"}`, 100000+i, i%16, pad))
	}

	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		if iter > 0 && iter%16 == 0 {
			b.StopTimer()
			if err := owner.Checkpoint(); err != nil {
				b.Fatalf("Checkpoint: %v", err)
			}
			b.StartTimer()
		}
		for i := 0; i < batchN; i++ {
			binary.BigEndian.PutUint64(ids[i][0:8], uint64(iter))
			binary.BigEndian.PutUint64(ids[i][8:16], uint64(i))
		}
		tx, err := mgr.nativeJSON.beginPooled("w14_bench_ins")
		if err != nil {
			b.Fatalf("beginPooled: %v", err)
		}
		if err := tx.InsertBatchInto("w14_bench_ins", ids, docs); err != nil {
			_ = tx.releasePooled()
			b.Fatalf("InsertBatchInto: %v", err)
		}
		if err := tx.Commit(); err != nil {
			_ = tx.releasePooled()
			b.Fatalf("Commit: %v", err)
		}
		if err := tx.releasePooled(); err != nil {
			b.Fatalf("releasePooled: %v", err)
		}
	}
}

func BenchmarkW14_CompositeMultiCollectionCommit_Pooled(b *testing.B) {
	owner, mgr := w14OpenBenchIndexedManager(b, "w14_bench_a", "w14_bench_b")
	const batchN = 16
	idsA := make([][]byte, batchN)
	docsA := make([][]byte, batchN)
	idsB := make([][]byte, batchN)
	docsB := make([][]byte, batchN)
	for i := 0; i < batchN; i++ {
		idsA[i] = make([]byte, 16)
		idsB[i] = make([]byte, 16)
		docsA[i] = []byte(fmt.Sprintf(`{"id":%d,"cat":"a%02d","payload":"alpha-payload-%04d"}`, i, i%8, i))
		docsB[i] = []byte(fmt.Sprintf(`{"id":%d,"cat":"b%02d","payload":"beta-payload-%04d"}`, i, i%8, i))
	}

	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		if iter > 0 && iter%2048 == 0 {
			b.StopTimer()
			if err := owner.Checkpoint(); err != nil {
				b.Fatalf("Checkpoint: %v", err)
			}
			b.StartTimer()
		}
		for i := 0; i < batchN; i++ {
			binary.BigEndian.PutUint64(idsA[i][0:8], uint64(iter))
			binary.BigEndian.PutUint64(idsA[i][8:16], uint64(i))
			binary.BigEndian.PutUint64(idsB[i][0:8], uint64(iter))
			binary.BigEndian.PutUint64(idsB[i][8:16], uint64(i)|0x8000000000000000)
		}
		tx, err := mgr.nativeJSON.beginPooled("w14_bench_a", "w14_bench_b")
		if err != nil {
			b.Fatalf("beginPooled: %v", err)
		}
		if err := tx.InsertBatchInto("w14_bench_a", idsA, docsA); err != nil {
			_ = tx.releasePooled()
			b.Fatalf("InsertBatchInto(a): %v", err)
		}
		if err := tx.InsertBatchInto("w14_bench_b", idsB, docsB); err != nil {
			_ = tx.releasePooled()
			b.Fatalf("InsertBatchInto(b): %v", err)
		}
		if err := tx.Commit(); err != nil {
			_ = tx.releasePooled()
			b.Fatalf("Commit: %v", err)
		}
		if err := tx.releasePooled(); err != nil {
			b.Fatalf("releasePooled: %v", err)
		}
	}
}

func BenchmarkW14_ExtractInsertEffects_1024_Indexed(b *testing.B) {
	const batchN = 1024
	primaryEntries := make([]directBufferedRootEntry, batchN)
	primaryMuts := make([]memtable.COWMutation, batchN)
	sec0 := make([]directBufferedSecondaryRootEntry, batchN)
	sec1 := make([]directBufferedSecondaryRootEntry, batchN)
	for i := 0; i < batchN; i++ {
		k := []byte(fmt.Sprintf("k-%06d", i))
		primaryEntries[i] = directBufferedRootEntry{key: k, value: []byte("v"), flags: node.FlagInline}
		sec0[i] = directBufferedSecondaryRootEntry{key: k}
		sec1[i] = directBufferedSecondaryRootEntry{key: k}
	}
	plan := &directBufferedInsertPlan{
		primaryRootName: "w14_bench_eff/docs",
		rootNames:       []string{"w14_bench_eff/docs", "w14_bench_eff/idx/c0", "w14_bench_eff/idx/c1"},
		policies:        []backenddb.OrderedRootStoragePolicy{0, 0, 0},
		primaryEntries:  primaryEntries,
		secondaryRootPlans: []directBufferedSecondaryRootPlan{
			{rootName: "w14_bench_eff/idx/c0", runtimeIdx: 0, entries: sec0, sets: batchN},
			{rootName: "w14_bench_eff/idx/c1", runtimeIdx: 1, entries: sec1, sets: batchN},
		},
	}
	noAdmit := func(uint64) error { return nil }
	var tx NativeJSONTxn
	tx.pooled = true
	// Warm once so batchEffects backing is promoted.
	_, _, err := extractNativeInsertEffectsAndTextPtrWithTxn("w14_bench_eff", 1, plan, primaryMuts, noAdmit, nil, nil, &tx)
	if err != nil {
		b.Fatalf("warm extract: %v", err)
	}
	tx.clearAndPromoteBatchBuffersLocked()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, eff, err := extractNativeInsertEffectsAndTextPtrWithTxn("w14_bench_eff", 1, plan, primaryMuts, noAdmit, nil, nil, &tx)
		if err != nil || len(eff) != 3*batchN {
			b.Fatalf("extract: len=%d err=%v", len(eff), err)
		}
		tx.clearAndPromoteBatchBuffersLocked()
	}
}
