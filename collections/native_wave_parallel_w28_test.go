package collections

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
)

func TestPrepareNativeMultiPrimary_ParallelUnwindZeroBudgetLeak(t *testing.T) {
	metas := []CollectionMeta{
		{Name: "w28_accounts", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "w28_transfers", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	}
	owner, _, cols, _ := w7_1381_openFixture(t, metas)
	initDoc := w7_1381_marshalDoc(t, "bal", 100)
	for i := range cols {
		if _, err := cols[i].Insert([]byte("k0"), initDoc); err != nil {
			t.Fatal(err)
		}
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	probe, err := cols[0].nativeJSON.Capture(metas[0].Name)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	coldBase := probe.capture.State().(*nativeEngineVersion)

	isoBudget, err := memtable.NewCOWBudget(memtable.DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		isoBudget.Close()
		w7_1381_assertIsolatedBudgetZero(t, "parallel unwind close", isoBudget, true)
	}()

	seedDoc := w7_1381_marshalDoc(t, "bal", 101)
	seedChanges := make([]nativeJSONPrimaryChange, len(metas))
	for i := range metas {
		c, _ := coldBase.names.Get(metas[i].Name)
		seedChanges[i] = nativeJSONPrimaryChange{
			collection: c,
			entries:    []memtable.COWMutation{{Key: []byte("k0"), Value: seedDoc, Flags: node.FlagInline}},
		}
	}
	warmBase, err := prepareNativeMultiPrimaryUpdates(w7_1381_shallowEngine(coldBase, isoBudget), seedChanges, false)
	if err != nil {
		t.Fatalf("seed warmBase failed: %v", err)
	}
	defer func() {
		if err := finishPrivateNative(warmBase.Release()); err != nil {
			t.Error(err)
		}
	}()

	acc, _ := warmBase.names.Get(metas[0].Name)
	trf, _ := warmBase.names.Get(metas[1].Name)
	updDoc := w7_1381_marshalDoc(t, "bal", 202)
	before := isoBudget.Stats()

	// Collection 1 succeeds in parallel while collection 0 fails with duplicate
	// key under sortAndCheck — exercising slot-complete unwinding for j > i!
	changes := []nativeJSONPrimaryChange{
		{
			collection: acc,
			entries: []memtable.COWMutation{
				{Key: []byte("dup"), Value: updDoc, Flags: node.FlagInline},
				{Key: []byte("dup"), Value: updDoc, Flags: node.FlagInline},
			},
		},
		{
			collection: trf,
			entries: []memtable.COWMutation{
				{Key: []byte("ok-1"), Value: updDoc, Flags: node.FlagInline},
				{Key: []byte("ok-2"), Value: updDoc, Flags: node.FlagInline},
			},
		},
	}

	var ran atomic.Int64
	runPar := func(tasks, _ int, fn func(int)) {
		var wg sync.WaitGroup
		for i := 0; i < tasks; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				ran.Add(1)
				fn(idx)
			}(i)
		}
		wg.Wait()
	}

	next, prepErr := prepareNativeMultiPrimaryUpdatesParallel(w7_1381_shallowEngine(warmBase, isoBudget), changes, false, true, runPar)
	if !errors.Is(prepErr, backenddb.ErrConcurrentModification) || next != nil {
		t.Fatalf("expected ErrConcurrentModification with nil next, got next=%v err=%v", next, prepErr)
	}
	if ran.Load() != 2 {
		t.Fatalf("expected 2 parallel tasks joined, got %d", ran.Load())
	}

	after := isoBudget.Stats()
	if after.ReservedBytes != before.ReservedBytes || after.DeferredBytes != before.DeferredBytes || after.HistoryBytes != before.HistoryBytes || after.ExternalLeases != before.ExternalLeases {
		t.Fatalf("COWBudget leaked on parallel unwind: before=%+v after=%+v", before, after)
	}
}

func TestNativeCOWFlatCombiner_MultiCollectionWaveAndRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, mgr := w10_5_OpenProfileManager(t, dir, treedb.ProfileCommandWALDurable)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "w28_accounts"}); err != nil {
		t.Fatalf("create accounts: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "w28_transfers"}); err != nil {
		t.Fatalf("create transfers: %v", err)
	}
	w10_5_SeedDoc(t, mgr, "w28_accounts", "seed", []byte(`{"v":0}`))
	w10_5_SeedDoc(t, mgr, "w28_transfers", "seed", []byte(`{"v":0}`))

	// 16 concurrent multi-collection transactions, each inserting 2 accounts +
	// 2 transfers = 4 mutations/tx -> 64 total mutations (>= parallel threshold).
	const m = 16
	const perCol = 2
	var wg sync.WaitGroup
	errs := make([]error, m)
	start := make(chan struct{})
	for i := 0; i < m; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			tx, err := mgr.BeginTransaction()
			if err != nil {
				errs[idx] = err
				return
			}
			for k := 0; k < perCol; k++ {
				aid := fmt.Sprintf("acc-%02d-%02d", idx, k)
				tid := fmt.Sprintf("trf-%02d-%02d", idx, k)
				if _, err := tx.Insert("w28_accounts", []byte(aid), []byte(fmt.Sprintf(`{"id":%q,"idx":%d}`, aid, idx))); err != nil {
					_ = tx.Abort()
					errs[idx] = err
					return
				}
				if _, err := tx.Insert("w28_transfers", []byte(tid), []byte(fmt.Sprintf(`{"id":%q,"idx":%d}`, tid, idx))); err != nil {
					_ = tx.Abort()
					errs[idx] = err
					return
				}
			}
			errs[idx] = tx.Commit(ctx)
		}(i)
	}
	close(start)
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("tx %d failed: %v", i, err)
		}
	}

	// Simulate crash by copying DB directory before closing.
	crashDir := t.TempDir()
	w10_5_CopyDirForCrash(t, dir, crashDir)
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	db2, mgr2 := w10_5_OpenProfileManager(t, crashDir, treedb.ProfileCommandWALDurable)
	defer func() {
		if err := mgr2.Close(); err != nil {
			t.Fatalf("mgr2.Close: %v", err)
		}
		if err := db2.Close(); err != nil {
			t.Fatalf("db2.Close: %v", err)
		}
	}()
	for i := 0; i < m; i++ {
		for k := 0; k < perCol; k++ {
			aid := fmt.Sprintf("acc-%02d-%02d", i, k)
			tid := fmt.Sprintf("trf-%02d-%02d", i, k)
			tx, err := mgr2.BeginTransaction()
			if err != nil {
				t.Fatalf("verify BeginTransaction: %v", err)
			}
			if doc, err := tx.Get("w28_accounts", []byte(aid)); err != nil || len(doc) == 0 {
				_ = tx.Abort()
				t.Fatalf("missing recovered account %s: err=%v len=%d", aid, err, len(doc))
			}
			if doc, err := tx.Get("w28_transfers", []byte(tid)); err != nil || len(doc) == 0 {
				_ = tx.Abort()
				t.Fatalf("missing recovered transfer %s: err=%v len=%d", tid, err, len(doc))
			}
			_ = tx.Abort()
		}
	}
}

func benchmarkNativeMultiCollectionWaveScaling(b *testing.B, profile treedb.Profile) {
	ctx := context.Background()
	dir := b.TempDir()
	opts := treedb.OptionsForSemantic(profile, dir)
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 256 << 20
	opts.ValueLog.PointerThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	db, err := treedb.Open(opts)
	if err != nil {
		b.Fatalf("treedb.Open(%v): %v", profile, err)
	}
	backend, err := db.NativeSemanticBackend()
	if err != nil {
		_ = db.Close()
		b.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "w28_accounts"}); err != nil {
		b.Fatal(err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "w28_transfers"}); err != nil {
		b.Fatal(err)
	}
	w10_5_SeedDoc(b, mgr, "w28_accounts", "seed", []byte(`{"v":0}`))
	w10_5_SeedDoc(b, mgr, "w28_transfers", "seed", []byte(`{"v":0}`))

	var seq atomic.Uint64
	var conflicts atomic.Uint64
	b.SetParallelism(max(1, 16/runtime.GOMAXPROCS(0)))
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		const perCol = 4
		for pb.Next() {
			n := seq.Add(1)
			for {
				tx, err := mgr.BeginTransaction()
				if err != nil {
					b.Fatal(err)
				}
				aborted := false
				for k := 0; k < perCol; k++ {
					aid := fmt.Sprintf("ba-%010d-%d", n, k)
					tid := fmt.Sprintf("bt-%010d-%d", n, k)
					if _, err := tx.Insert("w28_accounts", []byte(aid), []byte(`{"v":1}`)); err != nil {
						_ = tx.Abort()
						b.Fatal(err)
					}
					if _, err := tx.Insert("w28_transfers", []byte(tid), []byte(`{"v":1}`)); err != nil {
						_ = tx.Abort()
						b.Fatal(err)
					}
				}
				err = tx.Commit(ctx)
				if err == nil {
					break
				}
				if errors.Is(err, ErrTxnConflict) || errors.Is(err, backenddb.ErrConcurrentModification) {
					conflicts.Add(1)
					aborted = true
				}
				if !aborted {
					b.Fatal(err)
				}
			}
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "tx/s")
	b.ReportMetric(float64(conflicts.Load()), "conflicts")
}

func BenchmarkNativeMultiCollectionWaveScaling_Durable(b *testing.B) {
	benchmarkNativeMultiCollectionWaveScaling(b, treedb.ProfileCommandWALDurable)
}

func BenchmarkNativeMultiCollectionWaveScaling_Relaxed(b *testing.B) {
	benchmarkNativeMultiCollectionWaveScaling(b, treedb.ProfileCommandWALRelaxed)
}

func TestPrepareNativeSinglePrimary_WarmRunnerPanicZeroBudgetLeak(t *testing.T) {
	metas := []CollectionMeta{
		{Name: "w28_single_panic", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	}
	owner, _, cols, _ := w7_1381_openFixture(t, metas)
	initDoc := w7_1381_marshalDoc(t, "v", 1)
	if _, err := cols[0].Insert([]byte("k0"), initDoc); err != nil {
		t.Fatal(err)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	probe, err := cols[0].nativeJSON.Capture(metas[0].Name)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	coldBase := probe.capture.State().(*nativeEngineVersion)

	isoBudget, err := memtable.NewCOWBudget(memtable.DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		isoBudget.Close()
		w7_1381_assertIsolatedBudgetZero(t, "single warm panic close", isoBudget, true)
	}()

	// Seed >= 512 entries so the next sorted batch enters useBulk + RunParallel.
	seedEntries := make([]memtable.COWMutation, 512)
	for i := range seedEntries {
		seedEntries[i] = memtable.COWMutation{
			Key:   []byte(fmt.Sprintf("a-%06d", i)),
			Value: initDoc,
			Flags: node.FlagInline,
		}
	}
	cCold, _ := coldBase.names.Get(metas[0].Name)
	var zeroPolicy backenddb.OrderedRootStoragePolicy
	warmBase, _, err := prepareNativeSinglePrimaryUpdateWithDeltaParallel(
		w7_1381_shallowEngine(coldBase, isoBudget),
		cCold,
		seedEntries,
		zeroPolicy,
		true,
		false,
		true,
		nil,
		1,
		nil,
	)
	if err != nil {
		t.Fatalf("seed warmBase: %v", err)
	}
	defer func() {
		if err := finishPrivateNative(warmBase.Release()); err != nil {
			t.Error(err)
		}
	}()

	bulkEntries := make([]memtable.COWMutation, 256)
	for i := range bulkEntries {
		bulkEntries[i] = memtable.COWMutation{
			Key:   []byte(fmt.Sprintf("z-%06d", i)),
			Value: initDoc,
			Flags: node.FlagInline,
		}
	}
	cWarm, _ := warmBase.names.Get(metas[0].Name)
	before := isoBudget.Stats()

	var panics atomic.Int64
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_, _, _ = prepareNativeSinglePrimaryUpdateWithDeltaParallel(
			w7_1381_shallowEngine(warmBase, isoBudget),
			cWarm,
			bulkEntries,
			zeroPolicy,
			true,
			false,
			true,
			nil,
			1,
			func(int, int, func(int)) {
				panics.Add(1)
				panic("single warm runner panic")
			},
		)
	}()
	if panics.Load() > 0 && recovered != "single warm runner panic" {
		t.Fatalf("unexpected panic: %v", recovered)
	}
	after := isoBudget.Stats()
	if after.ReservedBytes != before.ReservedBytes ||
		after.DeferredBytes != before.DeferredBytes ||
		after.HistoryBytes != before.HistoryBytes ||
		after.ExternalLeases != before.ExternalLeases {
		t.Fatalf("COWBudget leaked on warm single-collection runner panic:\nbefore=%+v\nafter =%+v", before, after)
	}
}

func TestPrepareNativeMultiPrimary_TwoColLargeRunnerPanicZeroBudgetLeak(t *testing.T) {
	metas := []CollectionMeta{
		{Name: "w28_p_acc", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "w28_p_trf", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	}
	owner, _, cols, _ := w7_1381_openFixture(t, metas)
	initDoc := w7_1381_marshalDoc(t, "v", 1)
	for i := range cols {
		if _, err := cols[i].Insert([]byte("k0"), initDoc); err != nil {
			t.Fatal(err)
		}
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	probe, err := cols[0].nativeJSON.Capture(metas[0].Name)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	coldBase := probe.capture.State().(*nativeEngineVersion)

	isoBudget, err := memtable.NewCOWBudget(memtable.DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		isoBudget.Close()
		w7_1381_assertIsolatedBudgetZero(t, "two-col large panic close", isoBudget, true)
	}()

	seedEntries := func(prefix string) []memtable.COWMutation {
		out := make([]memtable.COWMutation, 512)
		for i := range out {
			out[i] = memtable.COWMutation{
				Key:   []byte(fmt.Sprintf("%s-%06d", prefix, i)),
				Value: initDoc,
				Flags: node.FlagInline,
			}
		}
		return out
	}
	seedChanges := make([]nativeJSONPrimaryChange, 2)
	for i := range metas {
		c, _ := coldBase.names.Get(metas[i].Name)
		seedChanges[i] = nativeJSONPrimaryChange{collection: c, entries: seedEntries(fmt.Sprintf("a%d", i))}
	}
	warmBase, err := prepareNativeMultiPrimaryUpdates(w7_1381_shallowEngine(coldBase, isoBudget), seedChanges, false)
	if err != nil {
		t.Fatalf("seed warmBase: %v", err)
	}
	defer func() {
		if err := finishPrivateNative(warmBase.Release()); err != nil {
			t.Error(err)
		}
	}()

	bulkEntries := func(prefix string) []memtable.COWMutation {
		out := make([]memtable.COWMutation, 512)
		for i := range out {
			out[i] = memtable.COWMutation{
				Key:   []byte(fmt.Sprintf("%s-%06d", prefix, i)),
				Value: initDoc,
				Flags: node.FlagInline,
			}
		}
		return out
	}
	acc, _ := warmBase.names.Get(metas[0].Name)
	trf, _ := warmBase.names.Get(metas[1].Name)
	changes := []nativeJSONPrimaryChange{
		{collection: acc, entries: bulkEntries("z0")},
		{collection: trf, entries: bulkEntries("z1")},
	}
	before := isoBudget.Stats()

	var calls atomic.Int64
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_, _ = prepareNativeMultiPrimaryUpdatesParallel(
			w7_1381_shallowEngine(warmBase, isoBudget),
			changes,
			false,
			false,
			func(tasks, _ int, fn func(int)) {
				// Let collection 0 succeed completely, then panic on collection 1.
				if calls.Add(1) == 2 {
					panic("second collection runner panic")
				}
				for i := 0; i < tasks; i++ {
					fn(i)
				}
			},
		)
	}()
	if calls.Load() >= 2 && recovered != "second collection runner panic" {
		t.Fatalf("unexpected panic: %v (calls=%d)", recovered, calls.Load())
	}

	after := isoBudget.Stats()
	if after.ReservedBytes != before.ReservedBytes ||
		after.DeferredBytes != before.DeferredBytes ||
		after.HistoryBytes != before.HistoryBytes ||
		after.ExternalLeases != before.ExternalLeases {
		t.Fatalf("COWBudget leaked on 2-col large runner panic:\nbefore=%+v\nafter =%+v", before, after)
	}
}
