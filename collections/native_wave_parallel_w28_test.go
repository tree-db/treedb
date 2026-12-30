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

	next, prepErr := prepareNativeMultiPrimaryUpdatesParallel(w7_1381_shallowEngine(warmBase, isoBudget), changes, false, true, runPar, false)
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

	// Deterministically queue 32 concurrent multi-collection transactions
	// (16 accounts + 16 transfers = 32 mutations/tx; ANY combined wave of
	// >= 2 txns meets the >= 64 parallel Step B threshold) by synchronizing
	// all goroutines AFTER BeginTransaction() + Insert() so they enter
	// tx.Commit(ctx) together.
	const m = 32
	const perCol = 16
	type docKey struct {
		col string
		id  string
	}
	var allKeysMu sync.Mutex
	allKeys := make([]docKey, 0, m*perCol*2*2)
	runWave := func(prefix string, count, per int) {
		var ready atomic.Int32
		allReady := make(chan struct{})
		start := make(chan struct{})
		var wg sync.WaitGroup
		errs := make([]error, count)
		for i := 0; i < count; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				tx, err := mgr.BeginTransaction()
				if err != nil {
					errs[idx] = err
					if ready.Add(1) == int32(count) {
						close(allReady)
					}
					return
				}
				var local []docKey
				for k := 0; k < per; k++ {
					aid := fmt.Sprintf("%s-acc-%02d-%02d", prefix, idx, k)
					tid := fmt.Sprintf("%s-trf-%02d-%02d", prefix, idx, k)
					if _, err := tx.Insert("w28_accounts", []byte(aid), []byte(fmt.Sprintf(`{"id":%q,"idx":%d}`, aid, idx))); err != nil {
						_ = tx.Abort()
						errs[idx] = err
						if ready.Add(1) == int32(count) {
							close(allReady)
						}
						return
					}
					if _, err := tx.Insert("w28_transfers", []byte(tid), []byte(fmt.Sprintf(`{"id":%q,"idx":%d}`, tid, idx))); err != nil {
						_ = tx.Abort()
						errs[idx] = err
						if ready.Add(1) == int32(count) {
							close(allReady)
						}
						return
					}
					local = append(local, docKey{"w28_accounts", aid}, docKey{"w28_transfers", tid})
				}
				if ready.Add(1) == int32(count) {
					close(allReady)
				}
				<-start
				errs[idx] = tx.Commit(ctx)
				if errs[idx] == nil {
					allKeysMu.Lock()
					allKeys = append(allKeys, local...)
					allKeysMu.Unlock()
				}
			}(i)
		}
		<-allReady
		close(start)
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Fatalf("wave %s tx %d failed: %v", prefix, i, err)
			}
		}
	}

	runWave("w1", m, perCol)
	stats := db.Stats()
	groups := w10_5_StatU64(stats, "treedb.cache.cow.native_combiner_groups")
	coalesced := w10_5_StatU64(stats, "treedb.cache.cow.native_combiner_coalesced_commits")
	dispatches := w10_5_StatU64(stats, "treedb.cache.cow.native_wave_worker_dispatches")
	fallbacks := w10_5_StatU64(stats, "treedb.cache.cow.native_combiner_fallbacks")
	if groups == 0 {
		// Without a combiner queue gate in collections, fast schedulers may
		// serialize commits before queuing; deterministic wave formation and
		// worker dispatch are asserted in engine/caching's writerMu-gated test.
		t.Logf("note: wave serialized before queuing (groups=%d coalesced=%d dispatches=%d fallbacks=%d)",
			groups, coalesced, dispatches, fallbacks)
	} else if fallbacks != 0 {
		t.Fatalf("expected 0 native combiner fallbacks when wave combined, got %d (groups=%d coalesced=%d dispatches=%d)",
			fallbacks, groups, coalesced, dispatches)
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
	// Verify 100% of EVERY transaction committed across all waves (including
	// any wave that exercised parallel worker dispatch) survives crash/reopen.
	for _, dk := range allKeys {
		tx, err := mgr2.BeginTransaction()
		if err != nil {
			t.Fatalf("verify BeginTransaction: %v", err)
		}
		if doc, err := tx.Get(dk.col, []byte(dk.id)); err != nil || len(doc) == 0 {
			_ = tx.Abort()
			t.Fatalf("missing recovered doc %s/%s: err=%v len=%d", dk.col, dk.id, err, len(doc))
		}
		_ = tx.Abort()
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
	if w7BulkInsertSafeBuild {
		t.Skip("buildCOWPrebuiltBulkForPrepare requires !treedb_safe zero-copy strings")
	}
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
		false,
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
			false,
		)
	}()
	if panics.Load() != 1 {
		t.Fatalf("expected runner to execute once and panic, got calls=%d recovered=%v", panics.Load(), recovered)
	}
	if recovered != "single warm runner panic" {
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
	if w7BulkInsertSafeBuild {
		t.Skip("buildCOWPrebuiltBulkForPrepare requires !treedb_safe zero-copy strings")
	}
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
			false,
		)
	}()
	if calls.Load() != 2 {
		t.Fatalf("expected runner to execute twice (panic on col 1), got calls=%d recovered=%v", calls.Load(), recovered)
	}
	if recovered != "second collection runner panic" {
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

func TestPrepareNativeMultiPrimary_ParallelCapacityRetrySerial(t *testing.T) {
	metas := []CollectionMeta{
		{Name: "w28_cap_acc", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "w28_cap_trf", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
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

	bigDoc := make([]byte, 4096)
	for i := range bigDoc {
		bigDoc[i] = 'p'
	}
	makeEntries := func(prefix string, n int) []memtable.COWMutation {
		out := make([]memtable.COWMutation, n)
		for i := range out {
			out[i] = memtable.COWMutation{
				Key:   []byte(fmt.Sprintf("%s-%06d", prefix, i)),
				Value: bigDoc,
				Flags: node.FlagInline,
			}
		}
		return out
	}

	// Measure serial PeakBytes for staging 2 warm collections so we can size
	// MaxInFlightBytes to fit serial execution while rejecting concurrent
	// parallel reservations (each root moves ReservedBytes -> DeferredBytes
	// before the next root reserves in serial mode).
	isoBudget, err := memtable.NewCOWBudget(memtable.DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		isoBudget.Close()
		w7_1381_assertIsolatedBudgetZero(t, "cap retry close", isoBudget, true)
	}()

	seedChanges := make([]nativeJSONPrimaryChange, 2)
	for i := range metas {
		c, _ := coldBase.names.Get(metas[i].Name)
		seedChanges[i] = nativeJSONPrimaryChange{collection: c, entries: makeEntries(fmt.Sprintf("s%d", i), 4)}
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

	acc, _ := warmBase.names.Get(metas[0].Name)
	trf, _ := warmBase.names.Get(metas[1].Name)
	const nPerCol = 64
	changes := []nativeJSONPrimaryChange{
		{collection: acc, entries: makeEntries("p0", nPerCol)},
		{collection: trf, entries: makeEntries("p1", nPerCol)},
	}

	var ran atomic.Int64
	var forcedErr atomic.Bool
	runPar := func(tasks, _ int, fn func(int)) {
		// Deterministically exhaust MaxInFlightBytes inside the parallel
		// runner so parallel PrepareInto MUST fail with ErrCOWCapacity, then
		// release the blocker as runPar returns so the serial retry succeeds.
		limits := isoBudget.Limits()
		used := isoBudget.Stats().ReservedBytes
		var blocker *memtable.COWExternalLease
		if limits.MaxInFlightBytes > used+256 {
			if bl, berr := isoBudget.AcquireExternal(limits.MaxInFlightBytes - used - 256); berr == nil {
				blocker = bl
				forcedErr.Store(true)
			}
		}
		defer func() {
			if blocker != nil {
				blocker.Close()
			}
		}()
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

	next, err := prepareNativeMultiPrimaryUpdatesParallel(w7_1381_shallowEngine(warmBase, isoBudget), changes, false, true, runPar, false)
	if err != nil || next == nil {
		t.Fatalf("expected serial retry to succeed after forced ErrCOWCapacity, got next=%v err=%v", next, err)
	}
	if !forcedErr.Load() {
		t.Fatal("expected blocker lease to force ErrCOWCapacity during parallel attempt")
	}
	if ran.Load() != 2 {
		t.Fatalf("expected 2 parallel tasks invoked, got %d", ran.Load())
	}
	// Confirm both collections contain all newly staged keys from the serial retry.
	nextAcc, ok := next.names.Get(metas[0].Name)
	if !ok {
		t.Fatal("missing next accounts")
	}
	nextTrf, ok := next.names.Get(metas[1].Name)
	if !ok {
		t.Fatal("missing next transfers")
	}
	accDom, _ := nextAcc.domains.Get("primary")
	trfDom, _ := nextTrf.domains.Get("primary")
	for k := 0; k < nPerCol; k++ {
		if _, found := accDom.pending.Get([]byte(fmt.Sprintf("p0-%06d", k))); !found {
			t.Fatalf("missing accounts key p0-%06d after serial retry", k)
		}
		if _, found := trfDom.pending.Get([]byte(fmt.Sprintf("p1-%06d", k))); !found {
			t.Fatalf("missing transfers key p1-%06d after serial retry", k)
		}
	}
	if cerr := finishPrivateNative(next.Release()); cerr != nil {
		t.Fatalf("release next: %v", cerr)
	}
}

func TestPrepareNativeMultiPrimary_DeferredWarmRootsCancelLeavesHistoryUnchanged(t *testing.T) {
	metas := []CollectionMeta{
		{Name: "w28_dw_accounts", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "w28_dw_transfers", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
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
	defer isoBudget.Close()

	seedChanges := make([]nativeJSONPrimaryChange, len(metas))
	for i, m := range metas {
		col, ok := coldBase.names.Get(m.Name)
		if !ok {
			t.Fatalf("missing %s", m.Name)
		}
		seedChanges[i] = nativeJSONPrimaryChange{
			collection: col,
			entries:    []memtable.COWMutation{{Key: []byte("k1"), Value: initDoc, Flags: node.FlagInline}},
		}
	}
	warmBase, err := prepareNativeMultiPrimaryUpdates(w7_1381_shallowEngine(coldBase, isoBudget), seedChanges, false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cerr := finishPrivateNative(warmBase.Release()); cerr != nil {
			t.Fatalf("release warmBase: %v", cerr)
		}
	}()

	beforeStats := isoBudget.Stats()
	changes := make([]nativeJSONPrimaryChange, len(metas))
	for i, m := range metas {
		col, ok := warmBase.names.Get(m.Name)
		if !ok {
			t.Fatalf("missing warm %s", m.Name)
		}
		changes[i] = nativeJSONPrimaryChange{
			collection: col,
			entries:    []memtable.COWMutation{{Key: []byte("k2"), Value: initDoc, Flags: node.FlagInline}},
		}
	}

	// 1. Releasing without CommitDeferredRoots cancels staged warm roots and
	// leaves live-generation HistoryBytes completely unchanged.
	deferred1, err := prepareNativeMultiPrimaryUpdatesParallel(w7_1381_shallowEngine(warmBase, isoBudget), changes, false, false, nil, true)
	if err != nil || deferred1 == nil {
		t.Fatalf("prepare deferred1: next=%v err=%v", deferred1, err)
	}
	if deferred1.deferredWarm == nil {
		t.Fatal("expected deferredWarm to be populated when deferWarmRoots=true")
	}
	if got := isoBudget.Stats().HistoryBytes; got != beforeStats.HistoryBytes {
		t.Fatalf("HistoryBytes changed before CommitDeferredRoots: got=%d want=%d", got, beforeStats.HistoryBytes)
	}
	if cerr := finishPrivateNative(deferred1.Release()); cerr != nil {
		t.Fatalf("release deferred1: %v", cerr)
	}
	afterCancel := isoBudget.Stats()
	if afterCancel.HistoryBytes != beforeStats.HistoryBytes {
		t.Fatalf("HistoryBytes changed after cancelling deferred warm roots: got=%d want=%d", afterCancel.HistoryBytes, beforeStats.HistoryBytes)
	}
	if afterCancel.ReservedBytes != beforeStats.ReservedBytes || afterCancel.DeferredBytes != beforeStats.DeferredBytes || afterCancel.ExternalLeases != beforeStats.ExternalLeases {
		t.Fatalf("budget leaked after cancelling deferred warm roots: before=%+v after=%+v", beforeStats, afterCancel)
	}

	// 2. Calling CommitDeferredRoots publishes all warm roots and clears deferredWarm.
	deferred2, err := prepareNativeMultiPrimaryUpdatesParallel(w7_1381_shallowEngine(warmBase, isoBudget), changes, false, false, nil, true)
	if err != nil || deferred2 == nil {
		t.Fatalf("prepare deferred2: next=%v err=%v", deferred2, err)
	}
	deferred2.CommitDeferredRoots()
	if deferred2.deferredWarm != nil {
		t.Fatal("expected deferredWarm cleared after CommitDeferredRoots")
	}
	for _, m := range metas {
		col, ok := deferred2.names.Get(m.Name)
		if !ok {
			t.Fatalf("missing deferred2 %s", m.Name)
		}
		dom, _ := col.domains.Get("primary")
		if dom == nil || dom.pending == nil {
			t.Fatalf("expected published pending root for %s after CommitDeferredRoots", m.Name)
		}
		if _, found := dom.pending.Get([]byte("k2")); !found {
			t.Fatalf("missing k2 in %s after CommitDeferredRoots", m.Name)
		}
	}
	if cerr := finishPrivateNative(deferred2.Release()); cerr != nil {
		t.Fatalf("release deferred2: %v", cerr)
	}
}

type w28FakeReclaimer struct {
	gen       atomic.Uint64
	reclaimed atomic.Int64
	shouldHit bool
}

func (r *w28FakeReclaimer) WaveWorkerReclaimGen() uint64 { return r.gen.Load() }
func (r *w28FakeReclaimer) ReleaseIdleWaveWorkersSince(uint64) bool {
	r.reclaimed.Add(1)
	if !r.shouldHit {
		return false
	}
	r.gen.Add(1)
	return true
}

type w28ValueOnlyAllocator struct {
	backenddb.NativeSemanticAllocator
	valCalls atomic.Int64
	failOnce atomic.Bool
}

func (a *w28ValueOnlyAllocator) AcquireExternalValue(bytes uint64) (memtable.COWExternalLease, error) {
	a.valCalls.Add(1)
	if a.failOnce.CompareAndSwap(true, false) {
		return memtable.COWExternalLease{}, memtable.ErrCOWCapacity
	}
	return a.NativeSemanticAllocator.(nativeExternalValueAllocator).AcquireExternalValue(bytes)
}

type w28FullAllocator struct {
	w28ValueOnlyAllocator
	resCalls    atomic.Int64
	failResOnce atomic.Bool
}

func (a *w28FullAllocator) AcquireExternalResizableValue(bytes uint64) (memtable.COWExternalLease, error) {
	a.resCalls.Add(1)
	if a.failResOnce.CompareAndSwap(true, false) {
		return memtable.COWExternalLease{}, memtable.ErrCOWCapacity
	}
	return a.NativeSemanticAllocator.(nativeExternalResizableValueAllocator).AcquireExternalResizableValue(bytes)
}

func TestReclaimAwareAllocator_PreservesValueAndResizableInterfaces(t *testing.T) {
	budget, err := memtable.NewCOWBudget(memtable.DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}

	t.Run("value_only", func(t *testing.T) {
		reclaimer := &w28FakeReclaimer{shouldHit: true}
		inner := &w28ValueOnlyAllocator{NativeSemanticAllocator: budget}
		inner.failOnce.Store(true)
		wrapped := reclaimAwareAllocator(reclaimer, inner)

		if raw := rawNativeSemanticAllocator(wrapped); raw != inner {
			t.Fatalf("rawNativeSemanticAllocator mismatch: got %T want %T", raw, inner)
		}
		if _, ok := wrapped.(nativeExternalResizableValueAllocator); ok {
			t.Fatal("value-only wrapped allocator must not advertise resizable interface")
		}
		valAlloc, ok := wrapped.(nativeExternalValueAllocator)
		if !ok {
			t.Fatal("reclaimAwareAllocator must preserve nativeExternalValueAllocator")
		}
		lease, err := valAlloc.AcquireExternalValue(128)
		if err != nil {
			t.Fatalf("AcquireExternalValue failed after reclaim retry: %v", err)
		}
		lease.Close()
		if got := inner.valCalls.Load(); got != 2 {
			t.Fatalf("valCalls=%d want 2", got)
		}
		if got := reclaimer.reclaimed.Load(); got != 1 {
			t.Fatalf("reclaimed=%d want 1", got)
		}
	})

	t.Run("value_and_resizable", func(t *testing.T) {
		reclaimer := &w28FakeReclaimer{shouldHit: true}
		inner := &w28FullAllocator{w28ValueOnlyAllocator: w28ValueOnlyAllocator{NativeSemanticAllocator: budget}}
		inner.failOnce.Store(true)
		inner.failResOnce.Store(true)
		wrapped := reclaimAwareAllocator(reclaimer, inner)

		if raw := rawNativeSemanticAllocator(wrapped); raw != inner {
			t.Fatalf("rawNativeSemanticAllocator mismatch: got %T want %T", raw, inner)
		}
		valAlloc, ok := wrapped.(nativeExternalValueAllocator)
		if !ok {
			t.Fatal("reclaimAwareAllocator must preserve nativeExternalValueAllocator alongside resizable")
		}
		resAlloc, ok := wrapped.(nativeExternalResizableValueAllocator)
		if !ok {
			t.Fatal("reclaimAwareAllocator must preserve nativeExternalResizableValueAllocator alongside value")
		}
		vLease, err := valAlloc.AcquireExternalValue(128)
		if err != nil {
			t.Fatalf("AcquireExternalValue failed after reclaim retry: %v", err)
		}
		vLease.Close()
		rLease, err := resAlloc.AcquireExternalResizableValue(128)
		if err != nil {
			t.Fatalf("AcquireExternalResizableValue failed after reclaim retry: %v", err)
		}
		rLease.Close()
		if got := inner.valCalls.Load(); got != 2 {
			t.Fatalf("valCalls=%d want 2", got)
		}
		if got := inner.resCalls.Load(); got != 2 {
			t.Fatalf("resCalls=%d want 2", got)
		}
		if got := reclaimer.reclaimed.Load(); got != 2 {
			t.Fatalf("reclaimed=%d want 2", got)
		}
	})

	after := budget.Stats()
	if after.ExternalLeases != 0 || after.ReservedBytes != 0 {
		t.Fatalf("leaked budget stats: %+v", after)
	}
}

func TestPrepareCombinedNativePrimaryUpdatesParallel_EarlyCapacityReturnsNilInterface(t *testing.T) {
	metas := []CollectionMeta{
		{Name: "w28_nil_if", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	}
	owner, _, cols, _ := w7_1381_openFixture(t, metas)
	doc := w7_1381_marshalDoc(t, "v", 1)
	if _, err := cols[0].Insert([]byte("k0"), doc); err != nil {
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

	limits := memtable.DefaultCOWLimits()
	isoBudget, err := memtable.NewCOWBudget(limits)
	if err != nil {
		t.Fatal(err)
	}
	defer isoBudget.Close()
	// Exhaust MaxInFlightBytes so newNativeEnginePreparation fails with nil next.
	filler, err := isoBudget.AcquireExternalValue(limits.MaxInFlightBytes)
	if err != nil {
		t.Fatal(err)
	}
	defer filler.Close()

	col, _ := coldBase.names.Get(metas[0].Name)
	makePlan := func(k string) *nativeJSONLogicalGroup {
		return &nativeJSONLogicalGroup{
			count:   1,
			custody: &nativeMutationCustody{},
			bindings: []nativeJSONTxnBinding{{
				name:        metas[0].Name,
				incarnation: col.incarnation,
				plan: &nativeJSONLogicalInsert{
					mutations: []memtable.COWMutation{{Key: []byte(k), Value: doc, Flags: node.FlagInline}},
				},
			}},
		}
	}
	pub, err := prepareCombinedNativePrimaryUpdatesParallel(
		w7_1381_shallowEngine(coldBase, isoBudget),
		probe.capture.Snapshot(),
		[]backenddb.NativePrimaryBatchCombinable{makePlan("k1"), makePlan("k2")},
		nil,
	)
	if !errors.Is(err, memtable.ErrCOWCapacity) {
		t.Fatalf("expected ErrCOWCapacity, got %v", err)
	}
	if pub.State != nil {
		t.Fatalf("expected untyped nil pub.State on early capacity error, got %T (%v)", pub.State, pub.State)
	}
}

func TestPrepareNativeSinglePrimary_ColdWaveBulkParallelAndPanicCleanup(t *testing.T) {
	if w7BulkInsertSafeBuild {
		t.Skip("buildCOWPrebuiltBulkForPrepare requires !treedb_safe zero-copy strings")
	}
	metas := []CollectionMeta{
		{Name: "w28_cold_par", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	}
	owner, _, cols, _ := w7_1381_openFixture(t, metas)
	doc := w7_1381_marshalDoc(t, "v", 1)
	if _, err := cols[0].Insert([]byte("k0"), doc); err != nil {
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
	col, _ := coldBase.names.Get(metas[0].Name)

	makeEntries := func(n int) []memtable.COWMutation {
		out := make([]memtable.COWMutation, n)
		for i := range out {
			out[i] = memtable.COWMutation{
				Key:   []byte(fmt.Sprintf("ck-%06d", i)),
				Value: doc,
				Flags: node.FlagInline,
			}
		}
		return out
	}

	isoBudget, err := memtable.NewCOWBudget(memtable.DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		isoBudget.Close()
		w7_1381_assertIsolatedBudgetZero(t, "cold bulk parallel close", isoBudget, true)
	}()

	// 1. Seed a 512-entry domain so prepareNativeDomainRootParallel exercises
	// the bulk-eligible PrepareAndPublish path (cowBulkMinTreeEntries == 512).
	seedEntries := makeEntries(512)
	warmNext, _, err := prepareNativeSinglePrimaryUpdate(
		w7_1381_shallowEngine(coldBase, isoBudget),
		col,
		seedEntries,
		backenddb.OrderedRootStoragePolicy(0),
		true,
		false,
		true,
		nil,
	)
	if err != nil {
		t.Fatalf("seed warm domain: %v", err)
	}
	defer func() {
		if cerr := finishPrivateNative(warmNext.Release()); cerr != nil {
			t.Error(cerr)
		}
	}()
	wCol, _ := warmNext.names.Get(metas[0].Name)
	wDom, _ := wCol.domains.Get("primary")
	alloc := w7_1381_shallowEngine(warmNext, isoBudget).allocator

	batchEntries := make([]memtable.COWMutation, 256)
	for i := range batchEntries {
		batchEntries[i] = memtable.COWMutation{
			Key:   []byte(fmt.Sprintf("dk-%06d", i)),
			Value: doc,
			Flags: node.FlagInline,
		}
	}
	var calls atomic.Int64
	root, err := prepareNativeDomainRootParallel(
		wDom,
		"primary",
		wDom.baseRoot,
		wDom.interpretation,
		wDom.storagePolicy,
		batchEntries,
		alloc,
		false,
		true,
		nil,
		func(tasks, work int, fn func(int)) {
			calls.Add(1)
			for i := 0; i < tasks; i++ {
				fn(i)
			}
		},
	)
	if root != nil {
		ret := root.Release()
		ret.Drain()
	}
	if err != nil {
		t.Fatalf("prepareNativeDomainRootParallel failed: %v", err)
	}
	if calls.Load() == 0 {
		t.Fatal("expected prepareNativeDomainRootParallel to dispatch bulk workers via runParallel")
	}

	// 2. Panic path on prepareNativeDomainRootParallel: runner panic refunds
	// ownership cleanly with 0 leaked bytes/sources/generations.
	before := isoBudget.Stats()
	var panics atomic.Int64
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_, _ = prepareNativeDomainRootParallel(
			wDom,
			"primary",
			wDom.baseRoot,
			wDom.interpretation,
			wDom.storagePolicy,
			batchEntries,
			alloc,
			false,
			true,
			nil,
			func(tasks, work int, fn func(int)) {
				panics.Add(1)
				panic("domain root runner panic")
			},
		)
	}()
	if panics.Load() != 1 || recovered != "domain root runner panic" {
		t.Fatalf("expected domain root runner panic once, got calls=%d recovered=%v", panics.Load(), recovered)
	}
	after := isoBudget.Stats()
	if after.ReservedBytes != before.ReservedBytes ||
		after.DeferredBytes != before.DeferredBytes ||
		after.HistoryBytes != before.HistoryBytes ||
		after.ExternalLeases != before.ExternalLeases ||
		after.Sources != before.Sources ||
		after.Generations != before.Generations {
		t.Fatalf("COWBudget leaked on domain root runner panic:\nbefore=%+v\nafter =%+v", before, after)
	}

	// 3. Cold domain path (old.pending == nil): verify defer writer.Close()
	// handles prepareCold cleanly with 0 leaked budget.
	coldRoot, err := prepareNativeDomainRootParallel(
		nil,
		"primary",
		0,
		1,
		backenddb.OrderedRootStoragePolicy(0),
		makeEntries(256),
		alloc,
		false,
		true,
		nil,
		func(tasks, work int, fn func(int)) {
			for i := 0; i < tasks; i++ {
				fn(i)
			}
		},
	)
	if coldRoot != nil {
		ret := coldRoot.Release()
		ret.Drain()
	}
	if err != nil {
		t.Fatalf("cold prepareNativeDomainRootParallel failed: %v", err)
	}
}

func TestPrepareNativeMultiPrimary_TwoPhaseSkipsWhenNoLargeWarmRoot(t *testing.T) {
	metas := []CollectionMeta{
		{Name: "w28_tp_a", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "w28_tp_b", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	}
	owner, _, cols, _ := w7_1381_openFixture(t, metas)
	doc := w7_1381_marshalDoc(t, "v", 1)
	for i := range cols {
		if _, err := cols[i].Insert([]byte("k0"), doc); err != nil {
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
		w7_1381_assertIsolatedBudgetZero(t, "two-phase skip close", isoBudget, true)
	}()

	makeEntries := func(prefix string, n int) []memtable.COWMutation {
		out := make([]memtable.COWMutation, n)
		for i := range out {
			out[i] = memtable.COWMutation{
				Key:   []byte(fmt.Sprintf("%s-%06d", prefix, i)),
				Value: doc,
				Flags: node.FlagInline,
			}
		}
		return out
	}

	colA, _ := coldBase.names.Get(metas[0].Name)
	colB, _ := coldBase.names.Get(metas[1].Name)

	// 1. Two large cold roots -> stays on per-collection fan-out (1 runParallel call).
	var calls atomic.Int64
	changesCold := []nativeJSONPrimaryChange{
		{collection: colA, entries: makeEntries("ca", 512)},
		{collection: colB, entries: makeEntries("cb", 512)},
	}
	nextCold, err := prepareNativeMultiPrimaryUpdatesParallel(
		w7_1381_shallowEngine(coldBase, isoBudget),
		changesCold,
		false,
		true,
		func(tasks, work int, fn func(int)) {
			calls.Add(1)
			if tasks != 2 {
				t.Errorf("two-cold expected single 2-task fan-out, got tasks=%d", tasks)
			}
			for i := 0; i < tasks; i++ {
				fn(i)
			}
		},
		false,
	)
	if err != nil {
		t.Fatalf("two-cold prepare failed: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("two-cold expected 1 fan-out call (not 2-phase), got %d", calls.Load())
	}
	if cerr := finishPrivateNative(nextCold.Release()); cerr != nil {
		t.Fatalf("release nextCold: %v", cerr)
	}

	// 2. Mixed large-cold (512) + short-warm (16 < 256) -> stays on per-collection fan-out.
	// Create a warm single-primary base for colA only so colB remains cold (pending == nil).
	warmAOnly, _, err := prepareNativeSinglePrimaryUpdate(
		w7_1381_shallowEngine(coldBase, isoBudget),
		colA,
		makeEntries("waonly", 16),
		backenddb.OrderedRootStoragePolicy(0),
		true,
		false,
		false,
		nil,
	)
	if err != nil {
		t.Fatalf("seed warmAOnly: %v", err)
	}
	defer func() {
		if err := finishPrivateNative(warmAOnly.Release()); err != nil {
			t.Error(err)
		}
	}()
	wColA, _ := warmAOnly.names.Get(metas[0].Name)
	wColB, _ := warmAOnly.names.Get(metas[1].Name)
	calls.Store(0)
	nextMixed, err := prepareNativeMultiPrimaryUpdatesParallel(
		warmAOnly,
		[]nativeJSONPrimaryChange{
			{collection: wColA, entries: makeEntries("ma", 16)},
			{collection: wColB, entries: makeEntries("mb", 512)},
		},
		false,
		true,
		func(tasks, work int, fn func(int)) {
			calls.Add(1)
			if tasks != 2 {
				t.Errorf("mixed cold/short-warm expected single 2-task fan-out, got tasks=%d", tasks)
			}
			for i := 0; i < tasks; i++ {
				fn(i)
			}
		},
		false,
	)
	if err != nil {
		t.Fatalf("mixed prepare failed: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("mixed cold/short-warm expected 1 fan-out call (not 2-phase), got %d", calls.Load())
	}
	if cerr := finishPrivateNative(nextMixed.Release()); cerr != nil {
		t.Fatalf("release nextMixed: %v", cerr)
	}
}

func TestPrepareCombinedNativePrimaryUpdatesParallel_DefersWarmRootsWithPendingTyped(t *testing.T) {
	metas := []CollectionMeta{
		{Name: "w28_dt_a", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "w28_dt_b", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	}
	owner, _, cols, _ := w7_1381_openFixture(t, metas)
	doc := w7_1381_marshalDoc(t, "v", 1)
	for i := range cols {
		if _, err := cols[i].Insert([]byte("k0"), doc); err != nil {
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
		w7_1381_assertIsolatedBudgetZero(t, "deferred warm w/ pending typed close", isoBudget, true)
	}()

	makeEntries := func(prefix string, n int) []memtable.COWMutation {
		out := make([]memtable.COWMutation, n)
		for i := range out {
			out[i] = memtable.COWMutation{
				Key:   []byte(fmt.Sprintf("%s-%06d", prefix, i)),
				Value: doc,
				Flags: node.FlagInline,
			}
		}
		return out
	}
	colA, _ := coldBase.names.Get(metas[0].Name)
	colB, _ := coldBase.names.Get(metas[1].Name)
	warmBase, err := prepareNativeMultiPrimaryUpdates(
		w7_1381_shallowEngine(coldBase, isoBudget),
		[]nativeJSONPrimaryChange{
			{collection: colA, entries: makeEntries("sa", 8)},
			{collection: colB, entries: makeEntries("sb", 8)},
		},
		false,
	)
	if err != nil {
		t.Fatalf("seed warmBase: %v", err)
	}
	defer func() {
		if cerr := finishPrivateNative(warmBase.Release()); cerr != nil {
			t.Error(cerr)
		}
	}()

	// Simulate unrelated pending typed work (noPendingTyped == false).
	baseWithTyped := w7_1381_shallowEngine(warmBase, isoBudget)
	baseWithTyped.noPendingTyped = false
	before := isoBudget.Stats()

	makePlan := func(name string, col *nativeCollectionState, key string) *nativeJSONLogicalGroup {
		return &nativeJSONLogicalGroup{
			count:   1,
			custody: &nativeMutationCustody{},
			bindings: []nativeJSONTxnBinding{{
				name:        name,
				incarnation: col.incarnation,
				plan: &nativeJSONLogicalInsert{
					mutations: []memtable.COWMutation{{Key: []byte(key), Value: doc, Flags: node.FlagInline}},
				},
			}},
		}
	}
	wColA, _ := warmBase.names.Get(metas[0].Name)
	wColB, _ := warmBase.names.Get(metas[1].Name)

	// 1. Single-collection combined branch defers warm root even when noPendingTyped == false.
	pub1, err := prepareCombinedNativePrimaryUpdatesParallel(
		baseWithTyped,
		probe.capture.Snapshot(),
		[]backenddb.NativePrimaryBatchCombinable{
			makePlan(metas[0].Name, wColA, "u1"),
			makePlan(metas[0].Name, wColA, "u2"),
		},
		nil,
	)
	if err != nil {
		if pub1.State != nil {
			_ = finishPrivateNative(pub1.State.Release())
		}
		t.Fatalf("single-col prepare failed: %v", err)
	}
	next1 := pub1.State.(*nativeEngineVersion)
	if next1.deferredSingleWarm == nil {
		_ = finishPrivateNative(next1.Release())
		t.Fatal("expected deferredSingleWarm != nil when noPendingTyped == false")
	}
	if mid := isoBudget.Stats(); mid.HistoryBytes != before.HistoryBytes {
		next1.CancelDeferredRoots()
		_ = finishPrivateNative(next1.Release())
		t.Fatalf("live-generation HistoryBytes changed before commit: before=%d mid=%d", before.HistoryBytes, mid.HistoryBytes)
	}
	next1.CancelDeferredRoots()
	if cerr := finishPrivateNative(next1.Release()); cerr != nil {
		t.Fatalf("release next1: %v", cerr)
	}
	if after := isoBudget.Stats(); after.HistoryBytes != before.HistoryBytes || after.ReservedBytes != before.ReservedBytes || after.DeferredBytes != before.DeferredBytes || after.ExternalLeases != before.ExternalLeases {
		t.Fatalf("budget leaked after cancelling deferred single warm root:\nbefore=%+v\nafter =%+v", before, after)
	}

	// 2. Multi-collection combined branch defers warm roots even when noPendingTyped == false.
	pub2, err := prepareCombinedNativePrimaryUpdatesParallel(
		baseWithTyped,
		probe.capture.Snapshot(),
		[]backenddb.NativePrimaryBatchCombinable{
			makePlan(metas[0].Name, wColA, "m1"),
			makePlan(metas[1].Name, wColB, "m2"),
		},
		nil,
	)
	if err != nil {
		if pub2.State != nil {
			_ = finishPrivateNative(pub2.State.Release())
		}
		t.Fatalf("multi-col prepare failed: %v", err)
	}
	next2 := pub2.State.(*nativeEngineVersion)
	if next2.deferredWarm == nil {
		_ = finishPrivateNative(next2.Release())
		t.Fatal("expected deferredWarm != nil when noPendingTyped == false")
	}
	if mid := isoBudget.Stats(); mid.HistoryBytes != before.HistoryBytes {
		next2.CancelDeferredRoots()
		_ = finishPrivateNative(next2.Release())
		t.Fatalf("live-generation HistoryBytes changed before commit (multi): before=%d mid=%d", before.HistoryBytes, mid.HistoryBytes)
	}
	next2.CancelDeferredRoots()
	if cerr := finishPrivateNative(next2.Release()); cerr != nil {
		t.Fatalf("release next2: %v", cerr)
	}
	if after := isoBudget.Stats(); after.HistoryBytes != before.HistoryBytes || after.ReservedBytes != before.ReservedBytes || after.DeferredBytes != before.DeferredBytes || after.ExternalLeases != before.ExternalLeases {
		t.Fatalf("budget leaked after cancelling deferred multi warm roots:\nbefore=%+v\nafter =%+v", before, after)
	}
}
