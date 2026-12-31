package collections

import (
	"bytes"
	"errors"
	"sync/atomic"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/txnhistory"
)

func TestW37_4_DisjointRunsSortAndCompact(t *testing.T) {
	base, snap, accName, accInc, _, _, cleanup := w33OpenTwoColFixture(t, "w37_disjoint")
	defer cleanup()

	t.Run("disjoint_sorted_out_of_order_runs", func(t *testing.T) {
		plans := []backenddb.NativePrimaryBatchCombinable{
			w33MakeSinglePlan(accName, accInc, []memtable.COWMutation{
				{Key: []byte("c1"), Value: []byte(`{"v":3}`), Flags: node.FlagInline},
				{Key: []byte("c2"), Value: []byte(`{"v":4}`), Flags: node.FlagInline},
			}, false),
			w33MakeSinglePlan(accName, accInc, []memtable.COWMutation{
				{Key: []byte("a1"), Value: []byte(`{"v":1}`), Flags: node.FlagInline},
				{Key: []byte("a2"), Value: []byte(`{"v":2}`), Flags: node.FlagInline},
			}, false),
			w33MakeSinglePlan(accName, accInc, []memtable.COWMutation{
				{Key: []byte("b1"), Value: []byte(`{"v":5}`), Flags: node.FlagInline},
			}, false),
		}
		pub, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, plans, nil, w29RunParallel)
		if err != nil {
			t.Fatalf("prepare failed: %v", err)
		}
		defer w33ReleasePub(t, pub)
		next := pub.State.(*nativeEngineVersion)
		for _, tc := range []struct{ k, v string }{
			{"a1", `{"v":1}`},
			{"a2", `{"v":2}`},
			{"b1", `{"v":5}`},
			{"c1", `{"v":3}`},
			{"c2", `{"v":4}`},
		} {
			row, ok := w33MustGetPrimaryRecord(t, next, accName, []byte(tc.k))
			if !ok || row.Value != tc.v {
				t.Fatalf("%s=%q ok=%v want %q", tc.k, row.Value, ok, tc.v)
			}
		}
	})

	t.Run("disjoint_allowRebaseDup_finalDoc_rewrite_and_errors", func(t *testing.T) {
		makePlans := func(flags byte, remove bool) []backenddb.NativePrimaryBatchCombinable {
			return []backenddb.NativePrimaryBatchCombinable{
				w33MakeSinglePlan(accName, accInc, []memtable.COWMutation{
					{Key: []byte("b1"), Value: []byte(`{"v":1}`), Flags: flags, Remove: remove},
				}, true),
				w33MakeSinglePlan(accName, accInc, []memtable.COWMutation{
					{Key: []byte("a1"), Value: []byte(`{"v":2}`), Flags: node.FlagInline},
				}, true),
			}
		}
		finalRewrite := func(inc uint64, key []byte) ([]byte, bool) {
			if inc == accInc && bytes.Equal(key, []byte("b1")) {
				return []byte(`{"v":99}`), true
			}
			return nil, false
		}
		pub, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, makePlans(node.FlagInline, false), finalRewrite, w29RunParallel)
		if err != nil {
			t.Fatalf("disjoint rebase rewrite failed: %v", err)
		}
		row, ok := w33MustGetPrimaryRecord(t, pub.State.(*nativeEngineVersion), accName, []byte("b1"))
		w33ReleasePub(t, pub)
		if !ok || row.Value != `{"v":99}` {
			t.Fatalf("b1=%q ok=%v want {\"v\":99}", row.Value, ok)
		}

		// Empty finalDoc -> ErrConcurrentModification.
		finalEmpty := func(inc uint64, key []byte) ([]byte, bool) {
			if inc == accInc && bytes.Equal(key, []byte("b1")) {
				return nil, true
			}
			return nil, false
		}
		if _, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, makePlans(node.FlagInline, false), finalEmpty, w29RunParallel); !errors.Is(err, backenddb.ErrConcurrentModification) {
			t.Fatalf("empty finalDoc: got %v want ErrConcurrentModification", err)
		}
		// Non-inline flag -> ErrConcurrentModification.
		if _, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, makePlans(node.FlagTombstone, false), finalRewrite, w29RunParallel); !errors.Is(err, backenddb.ErrConcurrentModification) {
			t.Fatalf("non-inline finalDoc: got %v want ErrConcurrentModification", err)
		}
		// Remove=true -> ErrConcurrentModification.
		if _, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, makePlans(node.FlagInline, true), finalRewrite, w29RunParallel); !errors.Is(err, backenddb.ErrConcurrentModification) {
			t.Fatalf("remove finalDoc: got %v want ErrConcurrentModification", err)
		}
	})

	t.Run("intrarun_dup_error_and_fallback", func(t *testing.T) {
		plansNoReb := []backenddb.NativePrimaryBatchCombinable{
			w33MakeSinglePlan(accName, accInc, []memtable.COWMutation{
				{Key: []byte("a1"), Value: []byte(`{"v":1}`), Flags: node.FlagInline},
				{Key: []byte("a1"), Value: []byte(`{"v":2}`), Flags: node.FlagInline},
			}, false),
			w33MakeSinglePlan(accName, accInc, []memtable.COWMutation{
				{Key: []byte("z1"), Value: []byte(`{"v":9}`), Flags: node.FlagInline},
			}, false),
		}
		if _, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, plansNoReb, nil, w29RunParallel); !errors.Is(err, backenddb.ErrConcurrentModification) {
			t.Fatalf("intrarun dup !allowRebaseDup: got %v want ErrConcurrentModification", err)
		}

		plansReb := []backenddb.NativePrimaryBatchCombinable{
			w33MakeSinglePlan(accName, accInc, []memtable.COWMutation{
				{Key: []byte("a1"), Value: []byte(`{"v":1}`), Flags: node.FlagInline},
				{Key: []byte("a1"), Value: []byte(`{"v":2}`), Flags: node.FlagInline},
			}, true),
			w33MakeSinglePlan(accName, accInc, []memtable.COWMutation{
				{Key: []byte("z1"), Value: []byte(`{"v":9}`), Flags: node.FlagInline},
			}, true),
		}
		finalDoc := func(inc uint64, key []byte) ([]byte, bool) {
			if inc == accInc && bytes.Equal(key, []byte("a1")) {
				return []byte(`{"v":42}`), true
			}
			return nil, false
		}
		pub, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, plansReb, finalDoc, w29RunParallel)
		if err != nil {
			t.Fatalf("intrarun dup allowRebaseDup fallback failed: %v", err)
		}
		defer w33ReleasePub(t, pub)
		row, ok := w33MustGetPrimaryRecord(t, pub.State.(*nativeEngineVersion), accName, []byte("a1"))
		if !ok || row.Value != `{"v":42}` {
			t.Fatalf("a1=%q ok=%v want {\"v\":42}", row.Value, ok)
		}
	})

	t.Run("intrarun_unsorted_and_overlapping_fallbacks", func(t *testing.T) {
		plansUnsorted := []backenddb.NativePrimaryBatchCombinable{
			w33MakeSinglePlan(accName, accInc, []memtable.COWMutation{
				{Key: []byte("a2"), Value: []byte(`{"v":2}`), Flags: node.FlagInline},
				{Key: []byte("a1"), Value: []byte(`{"v":1}`), Flags: node.FlagInline},
			}, false),
			w33MakeSinglePlan(accName, accInc, []memtable.COWMutation{
				{Key: []byte("c1"), Value: []byte(`{"v":3}`), Flags: node.FlagInline},
			}, false),
		}
		pub, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, plansUnsorted, nil, w29RunParallel)
		if err != nil {
			t.Fatalf("unsorted fallback failed: %v", err)
		}
		next := pub.State.(*nativeEngineVersion)
		for _, k := range []string{"a1", "a2", "c1"} {
			if _, ok := w33MustGetPrimaryRecord(t, next, accName, []byte(k)); !ok {
				t.Fatalf("missing key %s after unsorted fallback", k)
			}
		}
		w33ReleasePub(t, pub)

		plansOverlap := []backenddb.NativePrimaryBatchCombinable{
			w33MakeSinglePlan(accName, accInc, []memtable.COWMutation{
				{Key: []byte("a1"), Value: []byte(`{"v":1}`), Flags: node.FlagInline},
				{Key: []byte("c1"), Value: []byte(`{"v":3}`), Flags: node.FlagInline},
			}, false),
			w33MakeSinglePlan(accName, accInc, []memtable.COWMutation{
				{Key: []byte("b1"), Value: []byte(`{"v":2}`), Flags: node.FlagInline},
				{Key: []byte("d1"), Value: []byte(`{"v":4}`), Flags: node.FlagInline},
			}, false),
		}
		pub2, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, plansOverlap, nil, w29RunParallel)
		if err != nil {
			t.Fatalf("overlap fallback failed: %v", err)
		}
		defer w33ReleasePub(t, pub2)
		next2 := pub2.State.(*nativeEngineVersion)
		for _, k := range []string{"a1", "b1", "c1", "d1"} {
			if _, ok := w33MustGetPrimaryRecord(t, next2, accName, []byte(k)); !ok {
				t.Fatalf("missing key %s after overlap fallback", k)
			}
		}
	})
}

func TestW37_4_OverflowStrongPoolReuse(t *testing.T) {
	if nativeJSONTxnDepsStrongMinCap != 16 {
		t.Fatalf("nativeJSONTxnDepsStrongMinCap=%d want 16", nativeJSONTxnDepsStrongMinCap)
	}
	var globalBytes atomic.Int64
	pool := nativeBatchSliceStrongPool[int]{
		maxCap:         1024,
		maxBytes:       8 * 4096,
		elemSize:       8,
		globalMaxBytes: 8 * 4096,
		globalBytes:    &globalBytes,
	}

	// Prime buf with 100 elements so subsequent 140-element allocation takes the
	// overflow branch (curUsed > 0 && n > cap(buf)-curUsed).
	var buf []int
	var used int
	var overflow [][]int
	first := allocPooledBatchSlice(true, &buf, &used, &overflow, &pool, 100, 1024, true)
	if len(first) != 100 {
		t.Fatalf("first len=%d want 100", len(first))
	}

	// Seed pool with dirty slice to verify overflow reuse zeroes when zeroReused=true.
	dirty := make([]int, 256)
	for i := range dirty {
		dirty[i] = 777
	}
	if !pool.put(dirty[:0]) {
		t.Fatal("expected pool.put to accept slice within maxCap")
	}

	s := allocPooledBatchSlice(true, &buf, &used, &overflow, &pool, 140, 1024, true)
	if len(s) != 140 {
		t.Fatalf("len=%d want 140", len(s))
	}
	for i, v := range s {
		if v != 0 {
			t.Fatalf("expected zeroed reused element at %d, got %d", i, v)
		}
	}
	if len(overflow) != 1 || cap(overflow[0]) != 256 {
		t.Fatalf("expected reused overflow slice cap=256, got len=%d", len(overflow))
	}

	// Second overflow larger than maxCap must not be promoted or hoarded in pool.
	big := allocPooledBatchSlice(true, &buf, &used, &overflow, &pool, 2048, 1024, false)
	if len(big) != 2048 {
		t.Fatalf("big len=%d want 2048", len(big))
	}

	// Promote smaller 256-cap overflow slice; big (> maxCap=1024) must be dropped.
	clearAndPromotePooledBatchSliceWithPool(true, &buf, &used, &overflow, &pool, 1024)
	if cap(buf) != 256 {
		t.Fatalf("promoted buf cap=%d want 256", cap(buf))
	}
	if overflow != nil {
		t.Fatalf("expected overflow cleared to nil, got len=%d", len(overflow))
	}
	// Calling with bigger promoted slice returns old buf to pool.
	buf2 := make([]int, 0, 512)
	overflow = [][]int{buf2[:512]}
	clearAndPromotePooledBatchSliceWithPool(true, &buf, &used, &overflow, &pool, 1024)
	if cap(buf) != 512 {
		t.Fatalf("expected promoted cap=512, got %d", cap(buf))
	}
	reclaimed := pool.get(256)
	if reclaimed == nil || cap(reclaimed) < 256 {
		t.Fatalf("expected displaced old buf (cap 256) returned to pool, got %v", reclaimed)
	}
}

func TestW37_4_RebaseWavePointConcurrentInto(t *testing.T) {
	const inc = uint64(42)
	key := []byte("k1")
	working := []byte(`{"n":1}`)

	makeGroup := func(docFormat DocumentFormat, handle *txnRebaseBatchHandle) *nativeJSONLogicalGroup {
		p := &nativeJSONLogicalGroup{
			rebase: &nativeJSONWaveRebasePlan{
				entries: []nativeWaveRebaseEntry{{
					incarnation: inc,
					key:         key,
					batch:       handle,
					batchIdx:    0,
				}},
				canConcurrentJSON: docFormat == DocumentFormatJSON,
			},
		}
		p.rebase.bindings = p.rebase.bindingsBuf[:1]
		p.rebase.bindings[0] = nativeWaveRebaseBindingMeta{
			incarnation: inc,
			docFormat:   docFormat,
			hasRebase:   true,
		}
		return p
	}

	t.Run("uses_into_fn_with_dst_even_without_concurrentCommitFn", func(t *testing.T) {
		var sawDst []byte
		handle := &txnRebaseBatchHandle{
			concurrentCommitIntoFn: func(idx int, wd, dst []byte) ([]byte, bool, bool, error) {
				if idx != 0 {
					t.Fatalf("unexpected idx=%d", idx)
				}
				sawDst = dst
				return append(dst[:0], `{"n":2}`...), true, true, nil
			},
		}
		dst := make([]byte, 0, 64)
		got, changed, err := makeGroup(DocumentFormatJSON, handle).RebaseWavePointConcurrentInto(dst, inc, key, working)
		if err != nil || !changed || string(got) != `{"n":2}` {
			t.Fatalf("got=%q changed=%v err=%v", got, changed, err)
		}
		if cap(sawDst) != 64 || !byteSlicesAlias(got, dst[:cap(dst)]) {
			t.Fatal("expected Into callback to write directly into caller dst")
		}
	})

	t.Run("falls_back_to_concurrentCommitFn", func(t *testing.T) {
		called := false
		handle := &txnRebaseBatchHandle{
			concurrentCommitFn: func(idx int, wd []byte) ([]byte, bool, bool, error) {
				called = true
				return []byte(`{"n":3}`), true, true, nil
			},
		}
		got, changed, err := makeGroup(DocumentFormatJSON, handle).RebaseWavePointConcurrentInto(make([]byte, 0, 32), inc, key, working)
		if err != nil || !changed || !called || string(got) != `{"n":3}` {
			t.Fatalf("got=%q changed=%v called=%v err=%v", got, changed, called, err)
		}
	})

	t.Run("clones_when_aliasing_workingDoc", func(t *testing.T) {
		handle := &txnRebaseBatchHandle{
			concurrentCommitIntoFn: func(idx int, wd, dst []byte) ([]byte, bool, bool, error) {
				return wd, true, true, nil
			},
		}
		got, changed, err := makeGroup(DocumentFormatJSON, handle).RebaseWavePointConcurrentInto(nil, inc, key, working)
		if err != nil || !changed || string(got) != string(working) {
			t.Fatalf("got=%q changed=%v err=%v", got, changed, err)
		}
		if byteSlicesAlias(got, working) {
			t.Fatal("expected returned slice aliasing workingDoc to be cloned")
		}
	})

	t.Run("guards_and_errors", func(t *testing.T) {
		// Missing both callbacks -> unsupported.
		if _, _, err := makeGroup(DocumentFormatJSON, &txnRebaseBatchHandle{}).RebaseWavePointConcurrentInto(nil, inc, key, working); !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
			t.Fatalf("no callbacks: got %v want ErrNativeSemanticUnsupported", err)
		}
		// Non-JSON format -> unsupported.
		hOK := &txnRebaseBatchHandle{
			concurrentCommitIntoFn: func(int, []byte, []byte) ([]byte, bool, bool, error) {
				return []byte(`{"n":9}`), true, true, nil
			},
		}
		if _, _, err := makeGroup(DocumentFormatBSON, hOK).RebaseWavePointConcurrentInto(nil, inc, key, working); !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
			t.Fatalf("non-JSON: got %v want ErrNativeSemanticUnsupported", err)
		}
		// !handled -> unsupported.
		hUnhandled := &txnRebaseBatchHandle{
			concurrentCommitIntoFn: func(int, []byte, []byte) ([]byte, bool, bool, error) {
				return nil, false, false, nil
			},
		}
		if _, _, err := makeGroup(DocumentFormatJSON, hUnhandled).RebaseWavePointConcurrentInto(nil, inc, key, working); !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
			t.Fatalf("unhandled: got %v want ErrNativeSemanticUnsupported", err)
		}
		// !changed -> (nil, false, nil).
		hNoChg := &txnRebaseBatchHandle{
			concurrentCommitIntoFn: func(int, []byte, []byte) ([]byte, bool, bool, error) {
				return []byte(`{"n":9}`), false, true, nil
			},
		}
		if got, changed, err := makeGroup(DocumentFormatJSON, hNoChg).RebaseWavePointConcurrentInto(nil, inc, key, working); err != nil || changed || got != nil {
			t.Fatalf("no change: got=%v changed=%v err=%v", got, changed, err)
		}
	})

	t.Run("can_concurrent_rebase_accepts_into_only", func(t *testing.T) {
		hIntoOnly := &txnRebaseBatchHandle{
			concurrentCommitIntoFn: func(int, []byte, []byte) ([]byte, bool, bool, error) {
				return []byte(`{"n":9}`), true, true, nil
			},
		}
		if !makeGroup(DocumentFormatJSON, hIntoOnly).CanConcurrentRebaseWavePoint() {
			t.Fatal("expected CanConcurrentRebaseWavePoint() == true when only concurrentCommitIntoFn is set")
		}
	})
}

func TestW37_4_DepsStrongPoolMinCap32RoundTrip(t *testing.T) {
	tooSmall := make([]txnhistory.Dependency, 0, nativeJSONTxnDepsStrongMinCap-1)
	if nativeJSONTxnDepsStrongPool.put(tooSmall) {
		t.Fatalf("expected put(cap=%d) to be rejected", cap(tooSmall))
	}
	exact := make([]txnhistory.Dependency, 0, nativeJSONTxnDepsStrongMinCap)
	if !nativeJSONTxnDepsStrongPool.put(exact) {
		t.Fatalf("expected put(cap=%d) to be accepted", cap(exact))
	}
	got := nativeJSONTxnDepsStrongPool.get(nativeJSONTxnDepsStrongMinCap)
	if got == nil || cap(got) < nativeJSONTxnDepsStrongMinCap {
		t.Fatalf("expected get(minCap=%d) to return pooled slice, got cap=%d", nativeJSONTxnDepsStrongMinCap, cap(got))
	}
}
