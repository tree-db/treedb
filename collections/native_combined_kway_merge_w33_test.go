package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
)

func w33OpenTwoColFixture(t testing.TB, prefix string) (*nativeEngineVersion, *backenddb.Snapshot, string, uint64, string, uint64, func()) {
	t.Helper()
	accName := prefix + "_accounts"
	xferName := prefix + "_transfers"
	metas := []CollectionMeta{
		{Name: accName, Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}},
		{Name: xferName, Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}},
	}
	owner, _, cols, _ := w7_1381_openFixture(t, metas)
	for i := 0; i < 8; i++ {
		if _, err := cols[0].Insert([]byte(fmt.Sprintf("seed_%03d", i)), []byte(`{"balance":100}`)); err != nil {
			t.Fatalf("seed accounts: %v", err)
		}
		if _, err := cols[1].Insert([]byte(fmt.Sprintf("xseed_%03d", i)), []byte(`{"amt":1}`)); err != nil {
			t.Fatalf("seed transfers: %v", err)
		}
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	probe, err := cols[0].nativeJSON.Capture(accName)
	if err != nil {
		t.Fatal(err)
	}
	base := probe.capture.State().(*nativeEngineVersion)
	accNamed, _ := base.names.Get(accName)
	xferNamed, _ := base.names.Get(xferName)
	return base, probe.capture.Snapshot(), accName, accNamed.incarnation, xferName, xferNamed.incarnation, func() {
		_ = probe.Close()
	}
}

func w33MakeSinglePlan(name string, inc uint64, muts []memtable.COWMutation, rebase bool) *nativeJSONLogicalGroup {
	g := &nativeJSONLogicalGroup{
		count:   1,
		custody: &nativeMutationCustody{},
		bindings: []nativeJSONTxnBinding{
			{
				name:        name,
				incarnation: inc,
				plan:        &nativeJSONLogicalInsert{mutations: muts},
			},
		},
	}
	if rebase {
		g.rebase = &nativeJSONWaveRebasePlan{
			bindings: []nativeWaveRebaseBindingMeta{{incarnation: inc, hasRebase: true}},
		}
	}
	return g
}

func w33MakeTwoColPlan(
	nameA string, incA uint64, mutsA []memtable.COWMutation, rebaseA bool,
	nameB string, incB uint64, mutsB []memtable.COWMutation, rebaseB bool,
	withRebaseMeta bool,
) *nativeJSONLogicalGroup {
	g := &nativeJSONLogicalGroup{
		count:   2,
		custody: &nativeMutationCustody{},
		bindings: []nativeJSONTxnBinding{
			{name: nameA, incarnation: incA, plan: &nativeJSONLogicalInsert{mutations: mutsA}},
			{name: nameB, incarnation: incB, plan: &nativeJSONLogicalInsert{mutations: mutsB}},
		},
	}
	if withRebaseMeta {
		g.rebase = &nativeJSONWaveRebasePlan{
			bindings: []nativeWaveRebaseBindingMeta{
				{incarnation: incA, hasRebase: rebaseA},
				{incarnation: incB, hasRebase: rebaseB},
			},
		}
	}
	return g
}

func w33CloneMuts(src []memtable.COWMutation) []memtable.COWMutation {
	out := make([]memtable.COWMutation, len(src))
	for i, m := range src {
		if m.Key != nil {
			m.Key = bytes.Clone(m.Key)
		}
		if m.Value != nil {
			m.Value = bytes.Clone(m.Value)
		}
		out[i] = m
	}
	return out
}

func w33AssertMutsUnchanged(t *testing.T, label string, got, want []memtable.COWMutation) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s len=%d, want %d", label, len(got), len(want))
	}
	for i := range want {
		if !bytes.Equal(got[i].Key, want[i].Key) ||
			!bytes.Equal(got[i].Value, want[i].Value) ||
			got[i].Flags != want[i].Flags ||
			got[i].Remove != want[i].Remove ||
			got[i].Revision != want[i].Revision {
			t.Fatalf("%s[%d] mutated: got=%+v want=%+v", label, i, got[i], want[i])
		}
	}
}

func w33MustGetPrimaryRecord(t *testing.T, v *nativeEngineVersion, colName string, key []byte) (memtable.COWRecord, bool) {
	t.Helper()
	col, ok := v.names.Get(colName)
	if !ok || col == nil {
		t.Fatalf("missing collection %s", colName)
	}
	dom, ok := col.domains.Get("primary")
	if !ok || dom == nil || dom.pending == nil {
		t.Fatalf("missing primary domain on %s", colName)
	}
	return dom.pending.Get(key)
}

func w33ReleasePub(t *testing.T, pub backenddb.NativeFinalizedPublication) {
	t.Helper()
	if pub.State != nil {
		if err := finishPrivateNative(pub.State.(*nativeEngineVersion).Release()); err != nil {
			t.Fatalf("release publication: %v", err)
		}
	}
}

func TestPrepareCombinedNativePrimaryKWayMerge_DocumentGeneration(t *testing.T) {
	base, snap, accName, accInc, xferName, xferInc, cleanup := w33OpenTwoColFixture(t, "w33_gen")
	defer cleanup()

	baseAcc, _ := base.names.Get(accName)
	baseXfer, _ := base.names.Get(xferName)
	baseAccGen := baseAcc.documentGeneration
	baseXferGen := baseXfer.documentGeneration

	t.Run("finalDoc_nil_parallel", func(t *testing.T) {
		plans := []backenddb.NativePrimaryBatchCombinable{
			w33MakeSinglePlan(accName, accInc, []memtable.COWMutation{
				{Key: []byte("a1"), Value: []byte(`{"balance":11}`), Flags: node.FlagInline},
			}, false),
			w33MakeTwoColPlan(
				accName, accInc, []memtable.COWMutation{
					{Key: []byte("a2"), Value: []byte(`{"balance":22}`), Flags: node.FlagInline},
				}, false,
				xferName, xferInc, []memtable.COWMutation{
					{Key: []byte("t1"), Value: []byte(`{"amt":1}`), Flags: node.FlagInline},
				}, false,
				false,
			),
			w33MakeSinglePlan(xferName, xferInc, []memtable.COWMutation{
				{Key: []byte("t2"), Value: []byte(`{"amt":2}`), Flags: node.FlagInline},
			}, false),
		}
		pub, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, plans, nil, w29RunParallel)
		if err != nil {
			t.Fatalf("prepare failed: %v", err)
		}
		defer w33ReleasePub(t, pub)
		next := pub.State.(*nativeEngineVersion)
		gotAcc, _ := next.names.Get(accName)
		gotXfer, _ := next.names.Get(xferName)
		if gotAcc.documentGeneration != baseAccGen+2 {
			t.Fatalf("acc documentGeneration=%d, want %d (+2)", gotAcc.documentGeneration, baseAccGen+2)
		}
		if gotXfer.documentGeneration != baseXferGen+2 {
			t.Fatalf("xfer documentGeneration=%d, want %d (+2)", gotXfer.documentGeneration, baseXferGen+2)
		}
		for _, tc := range []struct {
			col, key, val string
		}{
			{accName, "a1", `{"balance":11}`},
			{accName, "a2", `{"balance":22}`},
			{xferName, "t1", `{"amt":1}`},
			{xferName, "t2", `{"amt":2}`},
		} {
			row, ok := w33MustGetPrimaryRecord(t, next, tc.col, []byte(tc.key))
			if !ok || row.Value != tc.val {
				t.Fatalf("%s[%s]=%q ok=%v, want %q", tc.col, tc.key, row.Value, ok, tc.val)
			}
		}
	})

	t.Run("finalDoc_non_nil_parallel", func(t *testing.T) {
		plans := []backenddb.NativePrimaryBatchCombinable{
			w33MakeSinglePlan(accName, accInc, []memtable.COWMutation{
				{Key: []byte("hot"), Value: []byte(`{"balance":90}`), Flags: node.FlagInline, Revision: 1},
			}, true),
			w33MakeTwoColPlan(
				accName, accInc, []memtable.COWMutation{
					{Key: []byte("hot"), Value: []byte(`{"balance":80}`), Flags: node.FlagInline, Revision: 2},
				}, true,
				xferName, xferInc, []memtable.COWMutation{
					{Key: []byte("tx1"), Value: []byte(`{"amt":10}`), Flags: node.FlagInline},
				}, false,
				true,
			),
			w33MakeSinglePlan(xferName, xferInc, []memtable.COWMutation{
				{Key: []byte("tx2"), Value: []byte(`{"amt":20}`), Flags: node.FlagInline},
			}, false),
		}
		finalDoc := func(inc uint64, key []byte) ([]byte, bool) {
			if inc == accInc && bytes.Equal(key, []byte("hot")) {
				return []byte(`{"balance":70}`), true
			}
			return nil, false
		}
		pub, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, plans, finalDoc, w29RunParallel)
		if err != nil {
			t.Fatalf("prepare failed: %v", err)
		}
		defer w33ReleasePub(t, pub)
		next := pub.State.(*nativeEngineVersion)
		gotAcc, _ := next.names.Get(accName)
		gotXfer, _ := next.names.Get(xferName)
		if gotAcc.documentGeneration != baseAccGen+2 {
			t.Fatalf("acc documentGeneration=%d, want %d (+2)", gotAcc.documentGeneration, baseAccGen+2)
		}
		if gotXfer.documentGeneration != baseXferGen+2 {
			t.Fatalf("xfer documentGeneration=%d, want %d (+2)", gotXfer.documentGeneration, baseXferGen+2)
		}
		row, ok := w33MustGetPrimaryRecord(t, next, accName, []byte("hot"))
		if !ok || row.Value != `{"balance":70}` || row.Revision != 2 {
			t.Fatalf("acc[hot]=%+v ok=%v, want value={\"balance\":70} rev=2", row, ok)
		}
	})

	t.Run("two_phase_size_generation_and_values", func(t *testing.T) {
		const perMember = 160 // 2 members * 160 = 320 per col, maxEntries=320, total=640 >= 512 -> hits two-phase path.
		makeBatch := func(prefix string, start int) []memtable.COWMutation {
			m := make([]memtable.COWMutation, perMember)
			for i := 0; i < perMember; i++ {
				m[i] = memtable.COWMutation{
					Key:   []byte(fmt.Sprintf("%s_%04d", prefix, start+i)),
					Value: []byte(fmt.Sprintf(`{"v":%d}`, start+i)),
					Flags: node.FlagInline,
				}
			}
			return m
		}
		plans := []backenddb.NativePrimaryBatchCombinable{
			w33MakeTwoColPlan(accName, accInc, makeBatch("tp_a", 0), false, xferName, xferInc, makeBatch("tp_t", 0), false, false),
			w33MakeTwoColPlan(accName, accInc, makeBatch("tp_a", perMember), false, xferName, xferInc, makeBatch("tp_t", perMember), false, false),
		}
		pub, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, plans, nil, w29RunParallel)
		if err != nil {
			t.Fatalf("two-phase prepare failed: %v", err)
		}
		defer w33ReleasePub(t, pub)
		next := pub.State.(*nativeEngineVersion)
		gotAcc, _ := next.names.Get(accName)
		gotXfer, _ := next.names.Get(xferName)
		if gotAcc.documentGeneration != baseAccGen+2 || gotXfer.documentGeneration != baseXferGen+2 {
			t.Fatalf("two-phase gen acc=%d xfer=%d, want %d %d", gotAcc.documentGeneration, gotXfer.documentGeneration, baseAccGen+2, baseXferGen+2)
		}
		rowA, okA := w33MustGetPrimaryRecord(t, next, accName, []byte("tp_a_0000"))
		rowT, okT := w33MustGetPrimaryRecord(t, next, xferName, []byte("tp_t_0319"))
		if !okA || rowA.Value != `{"v":0}` || !okT || rowT.Value != `{"v":319}` {
			t.Fatalf("two-phase sample mismatch: A=%+v(%v) T=%+v(%v)", rowA, okA, rowT, okT)
		}
	})
}

func TestPrepareCombinedNativePrimaryKWayMerge_RunCountMatrix(t *testing.T) {
	base, snap, accName, accInc, xferName, xferInc, cleanup := w33OpenTwoColFixture(t, "w33_matrix")
	defer cleanup()

	// 1. R = 1, 2, 16, 80 (> stack heap cap 64) disjoint sorted runs across both serial and parallel paths.
	for _, runs := range []int{1, 2, 16, 80} {
		for _, parallel := range []bool{false, true} {
			name := fmt.Sprintf("R=%d_parallel=%v", runs, parallel)
			t.Run(name, func(t *testing.T) {
				var runPar func(tasks, work int, fn func(int))
				if parallel {
					runPar = w29RunParallel
				}
				var plans []backenddb.NativePrimaryBatchCombinable
				var savedAcc [][]memtable.COWMutation
				wantAcc := make(map[string]string)
				wantXfer := make(map[string]string)

				if runs == 1 {
					// Keep len(plans) >= 2 by putting empty acc mutations on plan 1.
					accMuts := []memtable.COWMutation{
						{Key: []byte("k000"), Value: []byte(`{"v":0}`), Flags: node.FlagInline},
						{Key: []byte("k002"), Value: []byte(`{"v":2}`), Flags: node.FlagInline},
						{Key: []byte("k004"), Value: []byte(`{"v":4}`), Flags: node.FlagInline},
					}
					savedAcc = append(savedAcc, w33CloneMuts(accMuts))
					xferMuts0 := []memtable.COWMutation{{Key: []byte("x000"), Value: []byte(`{"x":0}`), Flags: node.FlagInline}}
					xferMuts1 := []memtable.COWMutation{{Key: []byte("x001"), Value: []byte(`{"x":1}`), Flags: node.FlagInline}}
					plans = []backenddb.NativePrimaryBatchCombinable{
						w33MakeTwoColPlan(accName, accInc, accMuts, true, xferName, xferInc, xferMuts0, false, true),
						w33MakeSinglePlan(xferName, xferInc, xferMuts1, false),
					}
					wantAcc["k000"] = `{"v":0,"final":true}`
					wantAcc["k002"] = `{"v":2}`
					wantAcc["k004"] = `{"v":4,"final":true}`
					wantXfer["x000"] = `{"x":0}`
					wantXfer["x001"] = `{"x":1}`
				} else {
					plans = make([]backenddb.NativePrimaryBatchCombinable, runs)
					for r := 0; r < runs; r++ {
						accMuts := make([]memtable.COWMutation, 3)
						for j := 0; j < 3; j++ {
							// Interleave keys across runs so the heap actively merges across all R runs.
							keyIdx := j*runs + r
							k := fmt.Sprintf("k%06d", keyIdx)
							v := fmt.Sprintf(`{"r":%d,"j":%d}`, r, j)
							accMuts[j] = memtable.COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
							wantAcc[k] = v
						}
						savedAcc = append(savedAcc, w33CloneMuts(accMuts))
						xk := fmt.Sprintf("x%06d", r)
						xv := fmt.Sprintf(`{"x":%d}`, r)
						xferMuts := []memtable.COWMutation{{Key: []byte(xk), Value: []byte(xv), Flags: node.FlagInline}}
						wantXfer[xk] = xv
						plans[r] = w33MakeTwoColPlan(accName, accInc, accMuts, true, xferName, xferInc, xferMuts, false, true)
					}
				}

				var xferFinalCalls atomic.Int64
				finalDoc := func(inc uint64, key []byte) ([]byte, bool) {
					if inc == xferInc {
						xferFinalCalls.Add(1)
						return nil, false
					}
					if runs == 1 && inc == accInc {
						// Verify j == 0 and later entries both receive finalDoc without mutating runs[0].
						if bytes.Equal(key, []byte("k000")) {
							return []byte(`{"v":0,"final":true}`), true
						}
						if bytes.Equal(key, []byte("k004")) {
							return []byte(`{"v":4,"final":true}`), true
						}
					}
					return nil, false
				}
				pub, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, plans, finalDoc, runPar)
				if err != nil {
					t.Fatalf("prepare failed: %v", err)
				}
				defer w33ReleasePub(t, pub)
				if xferFinalCalls.Load() != 0 {
					t.Fatalf("expected 0 finalDoc calls on non-rebased sibling, got %d", xferFinalCalls.Load())
				}
				next := pub.State.(*nativeEngineVersion)
				for k, wantV := range wantAcc {
					row, ok := w33MustGetPrimaryRecord(t, next, accName, []byte(k))
					if !ok || row.Value != wantV {
						t.Fatalf("acc[%s]=%q ok=%v, want %q", k, row.Value, ok, wantV)
					}
				}
				for k, wantV := range wantXfer {
					row, ok := w33MustGetPrimaryRecord(t, next, xferName, []byte(k))
					if !ok || row.Value != wantV {
						t.Fatalf("xfer[%s]=%q ok=%v, want %q", k, row.Value, ok, wantV)
					}
				}
				// Verify member slices were never mutated (especially runs[0] for R=1).
				for r, wantMuts := range savedAcc {
					gPlan := plans[r].(*nativeJSONLogicalGroup)
					w33AssertMutsUnchanged(t, fmt.Sprintf("plan[%d].acc", r), gPlan.bindings[0].plan.mutations, wantMuts)
				}
			})
		}
	}

	// 2. totalRuns > 128 triggers allRuns heap fallback.
	t.Run("totalRuns_over_128_heap_fallback", func(t *testing.T) {
		const members = 70 // 70 * 2 = 140 runs > 128 stack cap.
		plans := make([]backenddb.NativePrimaryBatchCombinable, members)
		for m := 0; m < members; m++ {
			plans[m] = w33MakeTwoColPlan(
				accName, accInc, []memtable.COWMutation{{Key: []byte(fmt.Sprintf("hr_a_%03d", m)), Value: []byte(`{"m":1}`), Flags: node.FlagInline}}, false,
				xferName, xferInc, []memtable.COWMutation{{Key: []byte(fmt.Sprintf("hr_t_%03d", m)), Value: []byte(`{"m":2}`), Flags: node.FlagInline}}, false,
				false,
			)
		}
		pub, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, plans, nil, w29RunParallel)
		if err != nil {
			t.Fatalf("prepare failed: %v", err)
		}
		defer w33ReleasePub(t, pub)
		next := pub.State.(*nativeEngineVersion)
		if row, ok := w33MustGetPrimaryRecord(t, next, accName, []byte("hr_a_069")); !ok || row.Value != `{"m":1}` {
			t.Fatalf("acc[hr_a_069]=%+v ok=%v", row, ok)
		}
		if row, ok := w33MustGetPrimaryRecord(t, next, xferName, []byte("hr_t_000")); !ok || row.Value != `{"m":2}` {
			t.Fatalf("xfer[hr_t_000]=%+v ok=%v", row, ok)
		}
	})

	// 3. Duplicate-key rejection and rebase override edge cases.
	t.Run("duplicate_keys_and_rebase_guards", func(t *testing.T) {
		dupAcc := func(rev0, rev1 page.EntryRevision, flags1 byte, remove1 bool, rebase bool) []backenddb.NativePrimaryBatchCombinable {
			return []backenddb.NativePrimaryBatchCombinable{
				w33MakeTwoColPlan(
					accName, accInc, []memtable.COWMutation{{Key: []byte("dup"), Value: []byte(`{"v":1}`), Flags: node.FlagInline, Revision: rev0}}, rebase,
					xferName, xferInc, []memtable.COWMutation{{Key: []byte("xa"), Value: []byte(`{"x":1}`), Flags: node.FlagInline}}, false,
					rebase,
				),
				w33MakeTwoColPlan(
					accName, accInc, []memtable.COWMutation{{Key: []byte("dup"), Value: []byte(`{"v":2}`), Flags: flags1, Remove: remove1, Revision: rev1}}, rebase,
					xferName, xferInc, []memtable.COWMutation{{Key: []byte("xb"), Value: []byte(`{"x":2}`), Flags: node.FlagInline}}, false,
					rebase,
				),
			}
		}

		// Duplicate with finalDoc == nil -> ErrConcurrentModification.
		if _, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, dupAcc(10, 20, node.FlagInline, false, false), nil, w29RunParallel); !errors.Is(err, backenddb.ErrConcurrentModification) {
			t.Fatalf("dup with finalDoc==nil got %v, want ErrConcurrentModification", err)
		}

		// Duplicate with finalDoc != nil returning final value -> last runIdx metadata (rev=20) wins.
		finalOK := func(inc uint64, key []byte) ([]byte, bool) {
			if inc == accInc && bytes.Equal(key, []byte("dup")) {
				return []byte(`{"v":999}`), true
			}
			return nil, false
		}
		pub, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, dupAcc(10, 20, node.FlagInline, false, true), finalOK, w29RunParallel)
		if err != nil {
			t.Fatalf("dup with finalDoc OK failed: %v", err)
		}
		row, ok := w33MustGetPrimaryRecord(t, pub.State.(*nativeEngineVersion), accName, []byte("dup"))
		w33ReleasePub(t, pub)
		if !ok || row.Value != `{"v":999}` || row.Revision != 20 {
			t.Fatalf("dup rebase got %+v ok=%v, want val={\"v\":999} rev=20", row, ok)
		}

		// Duplicate with finalDoc != nil returning hasFinal=false -> ErrConcurrentModification.
		finalMiss := func(uint64, []byte) ([]byte, bool) { return nil, false }
		if _, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, dupAcc(10, 20, node.FlagInline, false, true), finalMiss, w29RunParallel); !errors.Is(err, backenddb.ErrConcurrentModification) {
			t.Fatalf("dup with hasFinal=false got %v, want ErrConcurrentModification", err)
		}

		// Duplicate with finalDoc != nil returning empty slice -> ErrConcurrentModification.
		finalEmpty := func(inc uint64, key []byte) ([]byte, bool) {
			if inc == accInc && bytes.Equal(key, []byte("dup")) {
				return nil, true
			}
			return nil, false
		}
		if _, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, dupAcc(10, 20, node.FlagInline, false, true), finalEmpty, w29RunParallel); !errors.Is(err, backenddb.ErrConcurrentModification) {
			t.Fatalf("dup with empty finalDoc got %v, want ErrConcurrentModification", err)
		}

		// Duplicate where winning mutation has Remove=true -> ErrConcurrentModification.
		if _, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, dupAcc(10, 20, node.FlagInline, true, true), finalOK, w29RunParallel); !errors.Is(err, backenddb.ErrConcurrentModification) {
			t.Fatalf("dup with Remove=true got %v, want ErrConcurrentModification", err)
		}

		// Duplicate where winning mutation has Flags != node.FlagInline -> ErrConcurrentModification.
		if _, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, dupAcc(10, 20, node.FlagPointer, false, true), finalOK, w29RunParallel); !errors.Is(err, backenddb.ErrConcurrentModification) {
			t.Fatalf("dup with Flags!=FlagInline got %v, want ErrConcurrentModification", err)
		}

		// Duplicate on non-rebased sibling collection -> ErrConcurrentModification & 0 finalDoc calls.
		var siblingCalls atomic.Int64
		siblingPlans := []backenddb.NativePrimaryBatchCombinable{
			w33MakeTwoColPlan(
				accName, accInc, []memtable.COWMutation{{Key: []byte("a1"), Value: []byte(`{"v":1}`), Flags: node.FlagInline}}, true,
				xferName, xferInc, []memtable.COWMutation{{Key: []byte("xdup"), Value: []byte(`{"x":1}`), Flags: node.FlagInline}}, false,
				true,
			),
			w33MakeTwoColPlan(
				accName, accInc, []memtable.COWMutation{{Key: []byte("a2"), Value: []byte(`{"v":2}`), Flags: node.FlagInline}}, true,
				xferName, xferInc, []memtable.COWMutation{{Key: []byte("xdup"), Value: []byte(`{"x":2}`), Flags: node.FlagInline}}, false,
				true,
			),
		}
		finalTrack := func(inc uint64, key []byte) ([]byte, bool) {
			if inc == xferInc {
				siblingCalls.Add(1)
				return []byte(`{"x":99}`), true
			}
			return nil, false
		}
		if _, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, siblingPlans, finalTrack, w29RunParallel); !errors.Is(err, backenddb.ErrConcurrentModification) {
			t.Fatalf("sibling dup got %v, want ErrConcurrentModification", err)
		}
		if siblingCalls.Load() != 0 {
			t.Fatalf("expected 0 finalDoc calls on non-rebased sibling, got %d", siblingCalls.Load())
		}

		// R=1 duplicate key inside runs[0]: rejected when !allowRebaseDup, compacted when allowRebaseDup.
		r1Dup := []memtable.COWMutation{
			{Key: []byte("d1"), Value: []byte(`{"v":1}`), Flags: node.FlagInline, Revision: 1},
			{Key: []byte("d1"), Value: []byte(`{"v":2}`), Flags: node.FlagInline, Revision: 2},
		}
		r1DupSaved := w33CloneMuts(r1Dup)
		r1PlansNoRebase := []backenddb.NativePrimaryBatchCombinable{
			w33MakeTwoColPlan(accName, accInc, r1Dup, false, xferName, xferInc, []memtable.COWMutation{{Key: []byte("x1"), Value: []byte(`{"x":1}`), Flags: node.FlagInline}}, false, false),
			w33MakeSinglePlan(xferName, xferInc, []memtable.COWMutation{{Key: []byte("x2"), Value: []byte(`{"x":2}`), Flags: node.FlagInline}}, false),
		}
		if _, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, r1PlansNoRebase, nil, w29RunParallel); !errors.Is(err, backenddb.ErrConcurrentModification) {
			t.Fatalf("R=1 dup finalDoc==nil got %v, want ErrConcurrentModification", err)
		}
		r1PlansRebase := []backenddb.NativePrimaryBatchCombinable{
			w33MakeTwoColPlan(accName, accInc, r1Dup, true, xferName, xferInc, []memtable.COWMutation{{Key: []byte("x1"), Value: []byte(`{"x":1}`), Flags: node.FlagInline}}, false, true),
			w33MakeSinglePlan(xferName, xferInc, []memtable.COWMutation{{Key: []byte("x2"), Value: []byte(`{"x":2}`), Flags: node.FlagInline}}, false),
		}
		finalD1 := func(inc uint64, key []byte) ([]byte, bool) {
			if inc == accInc && bytes.Equal(key, []byte("d1")) {
				return []byte(`{"v":77}`), true
			}
			return nil, false
		}
		pubR1, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, r1PlansRebase, finalD1, w29RunParallel)
		if err != nil {
			t.Fatalf("R=1 dup rebase failed: %v", err)
		}
		rowR1, okR1 := w33MustGetPrimaryRecord(t, pubR1.State.(*nativeEngineVersion), accName, []byte("d1"))
		w33ReleasePub(t, pubR1)
		if !okR1 || rowR1.Value != `{"v":77}` || rowR1.Revision != 2 {
			t.Fatalf("R=1 dup rebase got %+v ok=%v, want val={\"v\":77} rev=2", rowR1, okR1)
		}
		w33AssertMutsUnchanged(t, "r1Dup", r1Dup, r1DupSaved)
		if _, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, r1PlansRebase, finalMiss, w29RunParallel); !errors.Is(err, backenddb.ErrConcurrentModification) {
			t.Fatalf("R=1 dup rebase hasFinal=false got %v, want ErrConcurrentModification", err)
		}
	})

	// 4. 2-collection wave containing delete tombstones (Remove == true on finalDoc == nil).
	t.Run("two_col_wave_with_tombstones", func(t *testing.T) {
		plans := []backenddb.NativePrimaryBatchCombinable{
			w33MakeTwoColPlan(
				accName, accInc, []memtable.COWMutation{
					{Key: []byte("seed_000"), Remove: true},
					{Key: []byte("live_a"), Value: []byte(`{"balance":42}`), Flags: node.FlagInline},
				}, false,
				xferName, xferInc, []memtable.COWMutation{
					{Key: []byte("xseed_000"), Remove: true},
					{Key: []byte("live_x"), Value: []byte(`{"amt":7}`), Flags: node.FlagInline},
				}, false,
				false,
			),
			w33MakeTwoColPlan(
				accName, accInc, []memtable.COWMutation{
					{Key: []byte("seed_001"), Remove: true},
				}, false,
				xferName, xferInc, []memtable.COWMutation{
					{Key: []byte("live_x2"), Value: []byte(`{"amt":8}`), Flags: node.FlagInline},
				}, false,
				false,
			),
		}
		pub, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, plans, nil, w29RunParallel)
		if err != nil {
			t.Fatalf("tombstone wave prepare failed: %v", err)
		}
		defer w33ReleasePub(t, pub)
		next := pub.State.(*nativeEngineVersion)
		if _, ok := w33MustGetPrimaryRecord(t, next, accName, []byte("seed_000")); ok {
			t.Fatalf("expected seed_000 removed from accounts")
		}
		if _, ok := w33MustGetPrimaryRecord(t, next, accName, []byte("seed_001")); ok {
			t.Fatalf("expected seed_001 removed from accounts")
		}
		if _, ok := w33MustGetPrimaryRecord(t, next, xferName, []byte("xseed_000")); ok {
			t.Fatalf("expected xseed_000 removed from transfers")
		}
		if row, ok := w33MustGetPrimaryRecord(t, next, accName, []byte("live_a")); !ok || row.Value != `{"balance":42}` {
			t.Fatalf("acc[live_a]=%+v ok=%v", row, ok)
		}
		if row, ok := w33MustGetPrimaryRecord(t, next, xferName, []byte("live_x2")); !ok || row.Value != `{"amt":8}` {
			t.Fatalf("xfer[live_x2]=%+v ok=%v", row, ok)
		}
	})
}

func TestPrepareCombinedNativePrimaryKWayMerge_UnsortedFallback(t *testing.T) {
	base, snap, accName, accInc, xferName, xferInc, cleanup := w33OpenTwoColFixture(t, "w33_unsorted")
	defer cleanup()

	t.Run("R=1_unsorted_finalDoc_nil", func(t *testing.T) {
		muts := []memtable.COWMutation{
			{Key: []byte("k03"), Value: []byte(`{"v":3}`), Flags: node.FlagInline},
			{Key: []byte("k01"), Value: []byte(`{"v":1}`), Flags: node.FlagInline},
			{Key: []byte("k02"), Value: []byte(`{"v":2}`), Flags: node.FlagInline},
		}
		saved := w33CloneMuts(muts)
		plans := []backenddb.NativePrimaryBatchCombinable{
			w33MakeTwoColPlan(accName, accInc, muts, false, xferName, xferInc, []memtable.COWMutation{{Key: []byte("x1"), Value: []byte(`{"x":1}`), Flags: node.FlagInline}}, false, false),
			w33MakeSinglePlan(xferName, xferInc, []memtable.COWMutation{{Key: []byte("x2"), Value: []byte(`{"x":2}`), Flags: node.FlagInline}}, false),
		}
		pub, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, plans, nil, w29RunParallel)
		if err != nil {
			t.Fatalf("prepare failed: %v", err)
		}
		defer w33ReleasePub(t, pub)
		next := pub.State.(*nativeEngineVersion)
		for _, k := range []string{"k01", "k02", "k03"} {
			if _, ok := w33MustGetPrimaryRecord(t, next, accName, []byte(k)); !ok {
				t.Fatalf("missing %s", k)
			}
		}
		w33AssertMutsUnchanged(t, "R1_unsorted", muts, saved)
	})

	t.Run("R>1_primary_pop_unsorted_advance", func(t *testing.T) {
		run0 := []memtable.COWMutation{
			{Key: []byte("a"), Value: []byte(`{"v":"a"}`), Flags: node.FlagInline},
			{Key: []byte("d"), Value: []byte(`{"v":"d"}`), Flags: node.FlagInline},
			{Key: []byte("b"), Value: []byte(`{"v":"b"}`), Flags: node.FlagInline}, // unsorted after "d"
		}
		run1 := []memtable.COWMutation{
			{Key: []byte("c"), Value: []byte(`{"v":"c"}`), Flags: node.FlagInline},
			{Key: []byte("e"), Value: []byte(`{"v":"e"}`), Flags: node.FlagInline},
		}
		saved0 := w33CloneMuts(run0)
		saved1 := w33CloneMuts(run1)
		plans := []backenddb.NativePrimaryBatchCombinable{
			w33MakeTwoColPlan(accName, accInc, run0, false, xferName, xferInc, []memtable.COWMutation{{Key: []byte("x1"), Value: []byte(`{"x":1}`), Flags: node.FlagInline}}, false, false),
			w33MakeTwoColPlan(accName, accInc, run1, false, xferName, xferInc, []memtable.COWMutation{{Key: []byte("x2"), Value: []byte(`{"x":2}`), Flags: node.FlagInline}}, false, false),
		}
		pub, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, plans, nil, w29RunParallel)
		if err != nil {
			t.Fatalf("prepare failed: %v", err)
		}
		defer w33ReleasePub(t, pub)
		next := pub.State.(*nativeEngineVersion)
		for _, k := range []string{"a", "b", "c", "d", "e"} {
			row, ok := w33MustGetPrimaryRecord(t, next, accName, []byte(k))
			want := fmt.Sprintf(`{"v":"%s"}`, k)
			if !ok || row.Value != want {
				t.Fatalf("acc[%s]=%q ok=%v, want %q", k, row.Value, ok, want)
			}
		}
		w33AssertMutsUnchanged(t, "run0", run0, saved0)
		w33AssertMutsUnchanged(t, "run1", run1, saved1)
	})

	t.Run("R>1_dup_collapse_unsorted_advance", func(t *testing.T) {
		run0 := []memtable.COWMutation{
			{Key: []byte("a"), Value: []byte(`{"v":"a0"}`), Flags: node.FlagInline, Revision: 1},
			{Key: []byte("b"), Value: []byte(`{"v":"b0"}`), Flags: node.FlagInline, Revision: 1},
			{Key: []byte("e"), Value: []byte(`{"v":"e0"}`), Flags: node.FlagInline, Revision: 1},
		}
		run1 := []memtable.COWMutation{
			{Key: []byte("b"), Value: []byte(`{"v":"b1"}`), Flags: node.FlagInline, Revision: 2},
			{Key: []byte("a"), Value: []byte(`{"v":"a1"}`), Flags: node.FlagInline, Revision: 2}, // unsorted after "b" inside dup-collapse advance
		}
		saved0 := w33CloneMuts(run0)
		saved1 := w33CloneMuts(run1)
		plans := []backenddb.NativePrimaryBatchCombinable{
			w33MakeTwoColPlan(accName, accInc, run0, true, xferName, xferInc, []memtable.COWMutation{{Key: []byte("x1"), Value: []byte(`{"x":1}`), Flags: node.FlagInline}}, false, true),
			w33MakeTwoColPlan(accName, accInc, run1, true, xferName, xferInc, []memtable.COWMutation{{Key: []byte("x2"), Value: []byte(`{"x":2}`), Flags: node.FlagInline}}, false, true),
		}
		finalDoc := func(inc uint64, key []byte) ([]byte, bool) {
			if inc == accInc && (bytes.Equal(key, []byte("a")) || bytes.Equal(key, []byte("b"))) {
				return []byte(fmt.Sprintf(`{"final":"%s"}`, key)), true
			}
			return nil, false
		}
		pub, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, plans, finalDoc, w29RunParallel)
		if err != nil {
			t.Fatalf("prepare failed: %v", err)
		}
		defer w33ReleasePub(t, pub)
		next := pub.State.(*nativeEngineVersion)
		for _, k := range []string{"a", "b"} {
			row, ok := w33MustGetPrimaryRecord(t, next, accName, []byte(k))
			want := fmt.Sprintf(`{"final":"%s"}`, k)
			if !ok || row.Value != want || row.Revision != 2 {
				t.Fatalf("acc[%s]=%+v ok=%v, want val=%q rev=2", k, row, ok, want)
			}
		}
		if row, ok := w33MustGetPrimaryRecord(t, next, accName, []byte("e")); !ok || row.Value != `{"v":"e0"}` {
			t.Fatalf("acc[e]=%+v ok=%v", row, ok)
		}
		w33AssertMutsUnchanged(t, "run0", run0, saved0)
		w33AssertMutsUnchanged(t, "run1", run1, saved1)
	})
}

func TestPrepareCombinedNativePrimaryKWayMerge_ConcurrentTransfers(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	pubDB, mgr, accountsCol := openTxnELRTestDBAt(t, dir, "accounts", true)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "transfers"}); err != nil {
		t.Fatalf("create transfers: %v", err)
	}
	transfersCol, err := mgr.OpenCollection("transfers")
	if err != nil {
		t.Fatalf("open transfers: %v", err)
	}

	const (
		numAccounts = 4
		initialBal  = int64(10_000)
		workers     = 16
		txPerWorker = 4
		amount      = int64(7)
	)
	for i := 0; i < numAccounts; i++ {
		elrMustSeedBalance(t, mgr, "accounts", fmt.Sprintf("acct-%d", i), initialBal)
	}

	before := pubDB.Stats()
	beforeGroups := w28StatU64(before, "treedb.cache.cow.native_combiner_groups")
	beforeCoalesced := w28StatU64(before, "treedb.cache.cow.native_combiner_coalesced_commits")

	debit := rebaseAddDelta(-amount, 0, errors.New("underflow"))
	credit := rebaseAddDelta(amount, 0, errors.New("overflow"))

	var ready sync.WaitGroup
	ready.Add(workers)
	start := make(chan struct{})
	errs := make([]error, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(worker int) {
			defer wg.Done()
			ready.Done()
			<-start
			for step := 0; step < txPerWorker; step++ {
				from := (worker + step) % numAccounts
				to := (from + 1) % numAccounts
				ids := [][]byte{
					[]byte(fmt.Sprintf("acct-%d", from)),
					[]byte(fmt.Sprintf("acct-%d", to)),
				}
				applyFn := func(idx int, doc []byte) ([]byte, bool, error) {
					if idx == 0 {
						return debit(doc)
					}
					return credit(doc)
				}
				tx, bErr := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if bErr != nil {
					errs[worker] = bErr
					return
				}
				if _, sErr := tx.StageReadCommittedRebaseBatchIndexedWithAttemptRelease("accounts", ids, applyFn, applyFn, nil, nil); sErr != nil {
					_ = tx.Abort()
					errs[worker] = sErr
					return
				}
				txID := fmt.Sprintf("tx-w%02d-s%02d", worker, step)
				txDoc := fmt.Sprintf(`{"balance":%d,"from":%d,"to":%d}`, amount, from, to)
				if _, iErr := tx.Insert("transfers", []byte(txID), []byte(txDoc)); iErr != nil {
					_ = tx.Abort()
					errs[worker] = iErr
					return
				}
				if cErr := tx.Commit(ctx); cErr != nil {
					errs[worker] = cErr
					return
				}
			}
		}(w)
	}
	ready.Wait()
	close(start)
	wg.Wait()
	for w, cErr := range errs {
		if cErr != nil {
			t.Fatalf("worker %d failed: %v", w, cErr)
		}
	}

	var totalObserved int64
	wantAccounts := make(map[string]int64, numAccounts)
	for i := 0; i < numAccounts; i++ {
		id := fmt.Sprintf("acct-%d", i)
		bal := mustGetRebaseBalance(t, accountsCol, id)
		totalObserved += bal
		wantAccounts[id] = initialBal // symmetric ring: every account debited/credited equally across workers
	}
	totalExpected := int64(numAccounts) * initialBal
	if totalObserved != totalExpected {
		t.Fatalf("balance conservation violated: observed=%d expected=%d", totalObserved, totalExpected)
	}
	for id, want := range wantAccounts {
		if got := mustGetRebaseBalance(t, accountsCol, id); got != want {
			t.Fatalf("%s balance=%d, want %d", id, got, want)
		}
	}
	for w := 0; w < workers; w++ {
		for step := 0; step < txPerWorker; step++ {
			txID := fmt.Sprintf("tx-w%02d-s%02d", w, step)
			if got := mustGetRebaseBalance(t, transfersCol, txID); got != amount {
				t.Fatalf("transfers[%s]=%d, want %d", txID, got, amount)
			}
		}
	}
	after := pubDB.Stats()
	groupsDelta := w28StatU64(after, "treedb.cache.cow.native_combiner_groups") - beforeGroups
	coalescedDelta := w28StatU64(after, "treedb.cache.cow.native_combiner_coalesced_commits") - beforeCoalesced
	t.Logf("concurrent transfers conservation OK: total=%d groups=%d coalesced=%d", totalObserved, groupsDelta, coalescedDelta)
}

func BenchmarkPrepareCombinedNativePrimaryKWayMerge(b *testing.B) {
	base, snap, accName, accInc, xferName, xferInc, cleanup := w33OpenTwoColFixture(b, "w33_bm")
	defer cleanup()

	for _, members := range []int{16, 32} {
		const perMember = 32
		plans := make([]backenddb.NativePrimaryBatchCombinable, members)
		for m := 0; m < members; m++ {
			accMuts := make([]memtable.COWMutation, perMember)
			xferMuts := make([]memtable.COWMutation, perMember)
			for i := 0; i < perMember; i++ {
				keyIdx := i*members + m
				accMuts[i] = memtable.COWMutation{
					Key:   []byte(fmt.Sprintf("a%06d", keyIdx)),
					Value: []byte(`{"b":100}`),
					Flags: node.FlagInline,
				}
				xferMuts[i] = memtable.COWMutation{
					Key:   []byte(fmt.Sprintf("t%06d", keyIdx)),
					Value: []byte(`{"v":1}`),
					Flags: node.FlagInline,
				}
			}
			plans[m] = w33MakeTwoColPlan(accName, accInc, accMuts, true, xferName, xferInc, xferMuts, false, true)
		}
		finalDoc := func(uint64, []byte) ([]byte, bool) { return nil, false }
		b.Run(fmt.Sprintf("R=%d_finalDoc_non_nil", members), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				pub, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, plans, finalDoc, w29RunParallel)
				if err != nil {
					b.Fatal(err)
				}
				if err := finishPrivateNative(pub.State.(*nativeEngineVersion).Release()); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("R=%d_finalDoc_nil", members), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				pub, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, plans, nil, w29RunParallel)
				if err != nil {
					b.Fatal(err)
				}
				if err := finishPrivateNative(pub.State.(*nativeEngineVersion).Release()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
