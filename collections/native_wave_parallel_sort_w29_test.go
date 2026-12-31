package collections

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/txnhistory"
)

func w29RunParallel(tasks, _ int, fn func(int)) {
	var wg sync.WaitGroup
	for i := 1; i < tasks; i++ {
		idx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			fn(idx)
		}()
	}
	if tasks > 0 {
		fn(0)
	}
	wg.Wait()
}

func TestW29_PrepareCombinedMultiTableRebaseParallelSortAndCompact(t *testing.T) {
	metas := []CollectionMeta{
		{Name: "w29_accounts", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}},
		{Name: "w29_transfers", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}},
	}
	owner, _, cols, _ := w7_1381_openFixture(t, metas)
	baseDoc := []byte(`{"balance":100}`)
	for i := 0; i < 64; i++ {
		k := []byte(fmt.Sprintf("a%04d", i))
		if _, err := cols[0].Insert(k, baseDoc); err != nil {
			t.Fatalf("seed accounts %s: %v", k, err)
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
	base := probe.capture.State().(*nativeEngineVersion)
	accNamed, _ := base.names.Get(metas[0].Name)
	xferNamed, _ := base.names.Get(metas[1].Name)

	makePlan := func(accKey, xferKey string, rebaseAcc bool) *nativeJSONLogicalGroup {
		g := &nativeJSONLogicalGroup{
			count:   2,
			custody: &nativeMutationCustody{},
			bindings: []nativeJSONTxnBinding{
				{
					name:        metas[0].Name,
					incarnation: accNamed.incarnation,
					plan: &nativeJSONLogicalInsert{
						mutations: []memtable.COWMutation{{Key: []byte(accKey), Value: []byte(`{"balance":90}`), Flags: node.FlagInline}},
					},
				},
				{
					name:        metas[1].Name,
					incarnation: xferNamed.incarnation,
					plan: &nativeJSONLogicalInsert{
						mutations: []memtable.COWMutation{{Key: []byte(xferKey), Value: []byte(`{"amt":10}`), Flags: node.FlagInline}},
					},
				},
			},
		}
		if rebaseAcc {
			g.rebase = &nativeJSONWaveRebasePlan{
				bindings: []nativeWaveRebaseBindingMeta{
					{incarnation: accNamed.incarnation, hasRebase: true},
					{incarnation: xferNamed.incarnation, hasRebase: false},
				},
			}
		}
		return g
	}

	// 1. Multi-table rebase: accounts is rebasable (finalDoc called), transfers is non-rebasable (finalDoc skipped).
	var xferFinalDocCalls atomic.Int64
	var accFinalDocCalls atomic.Int64
	finalDoc := func(inc uint64, key []byte) ([]byte, bool) {
		if inc == xferNamed.incarnation {
			xferFinalDocCalls.Add(1)
			return nil, false
		}
		if inc == accNamed.incarnation {
			accFinalDocCalls.Add(1)
			return []byte(fmt.Sprintf(`{"balance":%d,"k":"%s"}`, 80, key)), true
		}
		return nil, false
	}
	plans := []backenddb.NativePrimaryBatchCombinable{
		makePlan("a0001", "t0002", true),
		makePlan("a0001", "t0001", true),
	}
	pubPar, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, probe.capture.Snapshot(), plans, finalDoc, w29RunParallel)
	if err != nil {
		t.Fatalf("parallel combined rebase prepare failed: %v", err)
	}
	if xferFinalDocCalls.Load() != 0 {
		t.Fatalf("expected 0 finalDoc calls on non-rebasable transfers collection, got %d", xferFinalDocCalls.Load())
	}
	if accFinalDocCalls.Load() == 0 {
		t.Fatalf("expected finalDoc calls on rebasable accounts collection")
	}
	if pubPar.State == nil {
		t.Fatalf("expected non-nil pubPar.State")
	}
	if err := finishPrivateNative(pubPar.State.(*nativeEngineVersion).Release()); err != nil {
		t.Fatal(err)
	}

	// 2. Duplicate key on non-rebasable transfers collection fails closed with ErrConcurrentModification.
	dupPlans := []backenddb.NativePrimaryBatchCombinable{
		makePlan("a0001", "tdup", true),
		makePlan("a0001", "tdup", true),
	}
	if _, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, probe.capture.Snapshot(), dupPlans, finalDoc, w29RunParallel); !errors.Is(err, backenddb.ErrConcurrentModification) {
		t.Fatalf("expected ErrConcurrentModification on duplicate transfers key, got %v", err)
	}

	// 3. Empty finalDoc on rebasable accounts collection fails closed with ErrConcurrentModification.
	emptyFinalDoc := func(inc uint64, key []byte) ([]byte, bool) {
		if inc == accNamed.incarnation {
			return nil, true
		}
		return nil, false
	}
	if _, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, probe.capture.Snapshot(), plans, emptyFinalDoc, w29RunParallel); !errors.Is(err, backenddb.ErrConcurrentModification) {
		t.Fatalf("expected ErrConcurrentModification on empty finalDoc, got %v", err)
	}

	// 4. Synthetic test with !anyRebasePlan (rebase==nil) still applies finalDoc across all collections.
	noRebaseMetaPlans := []backenddb.NativePrimaryBatchCombinable{
		makePlan("a0001", "t0002", false),
		makePlan("a0001", "t0001", false),
	}
	xferFinalDocCalls.Store(0)
	pubSynth, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, probe.capture.Snapshot(), noRebaseMetaPlans, finalDoc, w29RunParallel)
	if err != nil {
		t.Fatalf("synthetic combined prepare failed: %v", err)
	}
	if xferFinalDocCalls.Load() == 0 {
		t.Fatalf("expected finalDoc to stay enabled on all collections when anyRebasePlan==false")
	}
	if err := finishPrivateNative(pubSynth.State.(*nativeEngineVersion).Release()); err != nil {
		t.Fatal(err)
	}
}

func TestW29_RebaseWavePointEntryCacheLifetime(t *testing.T) {
	metas := []CollectionMeta{
		{Name: "w29_rebase_cache", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}},
	}
	owner, _, cols, _ := w7_1381_openFixture(t, metas)
	if _, err := cols[0].Insert([]byte("k1"), []byte(`{"balance":100}`)); err != nil {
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
	base := probe.capture.State().(*nativeEngineVersion)
	named, _ := base.names.Get(metas[0].Name)
	inc := named.incarnation

	var rebaseCalls int
	entry := nativeWaveRebaseEntry{
		incarnation: inc,
		key:         []byte("k1"),
		readOnly:    true,
		rebaseFn: func(doc []byte) ([]byte, bool, error) {
			rebaseCalls++
			return []byte(`{"balance":95}`), true, nil
		},
	}
	grp := &nativeJSONLogicalGroup{
		count:   1,
		custody: &nativeMutationCustody{},
		bindings: []nativeJSONTxnBinding{{
			name:        metas[0].Name,
			incarnation: inc,
			plan: &nativeJSONLogicalInsert{
				mutations: []memtable.COWMutation{{Key: []byte("k1"), Value: []byte(`{"balance":90}`), Flags: node.FlagInline}},
			},
		}},
		rebase: &nativeJSONWaveRebasePlan{
			entries: []nativeWaveRebaseEntry{entry},
			bindings: []nativeWaveRebaseBindingMeta{{
				incarnation: inc,
				hasRebase:   true,
				docFormat:   DocumentFormatJSON,
			}},
			effectFlags: []bool{true},
			depFlags:    []bool{true},
			origMembers: []commitlog.CompositeMutationMember{{
				Kind:          commitlog.CommandKindCollectionUpdateBatchByID,
				PayloadFormat: commitlog.PayloadFormatCollectionUpdateBatchByIDV1,
			}},
		},
	}
	_ = txnhistory.CollectionNamespace
	var gotDoc []byte
	var gotChanged bool
	var gotErr error
	ok := grp.InspectNativePointRebase(base, func(inInc uint64, key, stagedDoc []byte, rebasable bool) bool {
		if !rebasable {
			t.Fatalf("expected k1 to be rebasable")
		}
		if grp.lastInspectEntry == nil || grp.lastInspectInc != inInc || !bytes.Equal(grp.lastInspectKey, key) {
			t.Fatalf("expected InspectNativePointRebase cache populated during visit")
		}
		gotDoc, gotChanged, gotErr = grp.RebaseWavePoint(inInc, key, []byte(`{"balance":100}`))
		return true
	})
	if !ok || gotErr != nil || !gotChanged || !bytes.Equal(gotDoc, []byte(`{"balance":95}`)) || rebaseCalls != 1 {
		t.Fatalf("inspect+rebase got ok=%v changed=%v doc=%q err=%v calls=%d", ok, gotChanged, gotDoc, gotErr, rebaseCalls)
	}
	// Cache MUST be cleared via defer upon exit from InspectNativePointRebase.
	if grp.lastInspectEntry != nil || grp.lastInspectMeta != nil || grp.lastInspectKey != nil || grp.lastInspectInc != 0 {
		t.Fatalf("expected lastInspect* fields cleared after InspectNativePointRebase exit")
	}
	// Cache-miss fallback still works directly outside InspectNativePointRebase.
	gotDoc2, gotChanged2, gotErr2 := grp.RebaseWavePoint(inc, []byte("k1"), []byte(`{"balance":100}`))
	if gotErr2 != nil || !gotChanged2 || !bytes.Equal(gotDoc2, []byte(`{"balance":95}`)) || rebaseCalls != 2 {
		t.Fatalf("cache-miss RebaseWavePoint got changed=%v doc=%q err=%v calls=%d", gotChanged2, gotDoc2, gotErr2, rebaseCalls)
	}
}

func TestW29_StandaloneMultiTablePrepareParallelParity(t *testing.T) {
	metas := []CollectionMeta{
		{Name: "w29_st_accounts", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}},
		{Name: "w29_st_transfers", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}},
	}
	owner, _, cols, _ := w7_1381_openFixture(t, metas)
	if err := owner.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	probe, err := cols[0].nativeJSON.Capture(metas[0].Name)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	base := probe.capture.State().(*nativeEngineVersion)
	accNamed, _ := base.names.Get(metas[0].Name)
	xferNamed, _ := base.names.Get(metas[1].Name)
	accState, _ := base.collections.Get(accNamed.incarnation)
	xferState, _ := base.collections.Get(xferNamed.incarnation)

	const perCol = 400 // totalEntries = 800 >= 512 triggers bounded standalone parallel fan-out.
	makeChanges := func() []nativeJSONPrimaryChange {
		accMuts := make([]memtable.COWMutation, perCol)
		xferMuts := make([]memtable.COWMutation, perCol)
		for i := 0; i < perCol; i++ {
			accMuts[i] = memtable.COWMutation{Key: []byte(fmt.Sprintf("a%05d", i)), Value: []byte(`{"b":100}`), Flags: node.FlagInline}
			xferMuts[i] = memtable.COWMutation{Key: []byte(fmt.Sprintf("t%05d", i)), Value: []byte(`{"a":1}`), Flags: node.FlagInline}
		}
		return []nativeJSONPrimaryChange{
			{collection: accState, entries: accMuts},
			{collection: xferState, entries: xferMuts},
		}
	}

	next, err := prepareNativeMultiPrimaryUpdatesParallelWithSort(base, makeChanges(), false, true, nil, nil, false, nil)
	if err != nil {
		t.Fatalf("standalone parallel multi-table prepare failed: %v", err)
	}
	if next == nil {
		t.Fatalf("expected non-nil next version")
	}
	if err := finishPrivateNative(next.Release()); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkPrepareCombinedMultiTableRebase(b *testing.B) {
	metas := []CollectionMeta{
		{Name: "w29_bm_acc", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}},
		{Name: "w29_bm_xfer", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}},
	}
	owner, _, cols, _ := w7_1381_openFixture(b, metas)
	if err := owner.Checkpoint(); err != nil {
		b.Fatal(err)
	}
	probe, err := cols[0].nativeJSON.Capture(metas[0].Name)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	base := probe.capture.State().(*nativeEngineVersion)
	accNamed, _ := base.names.Get(metas[0].Name)
	xferNamed, _ := base.names.Get(metas[1].Name)

	const members = 8
	const perMember = 64
	plans := make([]backenddb.NativePrimaryBatchCombinable, members)
	for m := 0; m < members; m++ {
		accMuts := make([]memtable.COWMutation, perMember)
		xferMuts := make([]memtable.COWMutation, perMember)
		for i := 0; i < perMember; i++ {
			accMuts[i] = memtable.COWMutation{Key: []byte(fmt.Sprintf("a%03d_%03d", m, i)), Value: []byte(`{"b":10}`), Flags: node.FlagInline}
			xferMuts[i] = memtable.COWMutation{Key: []byte(fmt.Sprintf("t%03d_%03d", m, i)), Value: []byte(`{"v":1}`), Flags: node.FlagInline}
		}
		plans[m] = &nativeJSONLogicalGroup{
			count:   2,
			custody: &nativeMutationCustody{},
			bindings: []nativeJSONTxnBinding{
				{name: metas[0].Name, incarnation: accNamed.incarnation, plan: &nativeJSONLogicalInsert{mutations: accMuts}},
				{name: metas[1].Name, incarnation: xferNamed.incarnation, plan: &nativeJSONLogicalInsert{mutations: xferMuts}},
			},
			rebase: &nativeJSONWaveRebasePlan{
				bindings: []nativeWaveRebaseBindingMeta{
					{incarnation: accNamed.incarnation, hasRebase: true},
					{incarnation: xferNamed.incarnation, hasRebase: false},
				},
			},
		}
	}
	finalDoc := func(inc uint64, key []byte) ([]byte, bool) {
		return nil, false
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		pub, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, probe.capture.Snapshot(), plans, finalDoc, w29RunParallel)
		if err != nil {
			b.Fatal(err)
		}
		if err := finishPrivateNative(pub.State.(*nativeEngineVersion).Release()); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStandaloneMultiTablePrepare4096(b *testing.B) {
	metas := []CollectionMeta{
		{Name: "w29_bm_st_acc", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}},
		{Name: "w29_bm_st_xfer", Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}},
	}
	owner, _, cols, _ := w7_1381_openFixture(b, metas)
	if err := owner.Checkpoint(); err != nil {
		b.Fatal(err)
	}
	probe, err := cols[0].nativeJSON.Capture(metas[0].Name)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	base := probe.capture.State().(*nativeEngineVersion)
	accNamed, _ := base.names.Get(metas[0].Name)
	xferNamed, _ := base.names.Get(metas[1].Name)
	accState, _ := base.collections.Get(accNamed.incarnation)
	xferState, _ := base.collections.Get(xferNamed.incarnation)

	const perCol = 2048
	accMuts := make([]memtable.COWMutation, perCol)
	xferMuts := make([]memtable.COWMutation, perCol)
	for i := 0; i < perCol; i++ {
		accMuts[i] = memtable.COWMutation{Key: []byte(fmt.Sprintf("a%06d", i)), Value: []byte(`{"b":100}`), Flags: node.FlagInline}
		xferMuts[i] = memtable.COWMutation{Key: []byte(fmt.Sprintf("t%06d", i)), Value: []byte(`{"a":1}`), Flags: node.FlagInline}
	}
	changes := []nativeJSONPrimaryChange{
		{collection: accState, entries: accMuts},
		{collection: xferState, entries: xferMuts},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		next, err := prepareNativeMultiPrimaryUpdatesParallelWithSort(base, changes, false, false, nil, nil, false, nil)
		if err != nil {
			b.Fatal(err)
		}
		if err := finishPrivateNative(next.Release()); err != nil {
			b.Fatal(err)
		}
	}
}
