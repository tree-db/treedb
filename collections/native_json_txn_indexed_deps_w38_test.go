package collections

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/txnhistory"
)

func TestW38_5_DepsStrongPoolMinCap16AndOtherPools128(t *testing.T) {
	if nativeJSONTxnDepsStrongMinCap != 16 {
		t.Fatalf("nativeJSONTxnDepsStrongMinCap=%d want 16", nativeJSONTxnDepsStrongMinCap)
	}

	// Drain or verify cap=15 rejected and caps 16/32/64 accepted and reused.
	if nativeJSONTxnDepsStrongPool.put(make([]txnhistory.Dependency, 0, 15)) {
		t.Fatal("expected deps strong pool to reject cap=15")
	}
	for _, c := range []int{16, 32, 64} {
		s := make([]txnhistory.Dependency, 0, c)
		if !nativeJSONTxnDepsStrongPool.put(s) {
			t.Fatalf("expected deps strong pool to accept cap=%d", c)
		}
		got := nativeJSONTxnDepsStrongPool.get(c)
		if got == nil || cap(got) < c {
			t.Fatalf("expected deps strong pool to return cap >= %d, got %v", c, got)
		}
	}

	// Other batch slice strong pools must still enforce minCap=128.
	if nativeJSONTxnBatchRowsStrongPool.put(make([]nativeJSONRow, 0, 64)) {
		t.Fatal("expected batchRows strong pool to reject cap=64 (< 128)")
	}
	if nativeJSONTxnBatchMutStrongPool.put(make([]memtable.COWMutation, 0, 64)) {
		t.Fatal("expected batchMutations strong pool to reject cap=64 (< 128)")
	}
	if nativeJSONTxnBatchEffStrongPool.put(make([]txnhistory.Effect, 0, 64)) {
		t.Fatal("expected batchEffects strong pool to reject cap=64 (< 128)")
	}
}

func TestW38_5_DepKeySlabPooledAndResetNil(t *testing.T) {
	_, mgr, budget, closeAll := openNativeJSONPoolTestManager(t, "w38_deps")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
		if st := budget.Stats(); st.ExternalBytes != 0 || st.ExternalLeases != 0 {
			t.Fatalf("leaked COW stats after close: %+v", st)
		}
	}()

	tx, err := mgr.nativeJSON.Begin("w38_deps")
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	tx.pooled = true
	ns := tx.bindings[0].namespace()
	for i := 0; i < 64; i++ {
		id := []byte(fmt.Sprintf("dep-key-overflow-%06d", i))
		if err := tx.trackDependency(ns, txnhistory.PointEffect, id, nil); err != nil {
			tx.pooled = false
			_ = tx.Close()
			t.Fatalf("trackDependency(%d): %v", i, err)
		}
	}
	if tx.depKeySlab == nil {
		tx.pooled = false
		_ = tx.Close()
		t.Fatal("expected depKeySlab allocated")
	}
	if len(tx.depKeyChunks.chunks) == 0 && len(tx.depKeyChunks.largeChunks) == 0 {
		tx.pooled = false
		_ = tx.Close()
		t.Fatal("expected depKeySlab backed by pooled depKeyChunks")
	}

	// Clearing dep key chunk slab must nil out t.depKeySlab so no stale header
	// points into a chunk returned to nativeByteChunkStrongPool.
	tx.clearAndPromoteDepKeyChunkSlabLocked()
	if tx.depKeySlab != nil {
		tx.pooled = false
		_ = tx.Close()
		t.Fatal("expected clearAndPromoteDepKeyChunkSlabLocked to set t.depKeySlab = nil")
	}
	tx.pooled = false
	if err := tx.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestW38_5_BuildWaveRebasePlanTwoPointerCursorParity(t *testing.T) {
	_, _, accName, accInc, _, _, cleanup := w33OpenTwoColFixture(t, "w38_twoptr")
	defer cleanup()

	ns := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: accInc, Domain: 1, Interpretation: 1}

	// Build sorted rebase entries for keys k00, k04, k08, ..., k36 and invoke
	// production buildWaveRebasePlanLocked directly, comparing effectFlags and
	// depFlags against a map oracle across sparse misses, backward seeks, and
	// cursor reset between the effects scan and the dependencies scan.
	var rbEntries []nativeWaveRebaseEntry
	rbSet := make(map[string]struct{})
	var muts []memtable.COWMutation
	for i := 0; i < 40; i += 4 {
		k := []byte(fmt.Sprintf("k%02d", i))
		rbSet[string(k)] = struct{}{}
		rbEntries = append(rbEntries, nativeWaveRebaseEntry{
			incarnation: accInc,
			key:         k,
		})
		muts = append(muts, memtable.COWMutation{
			Key:   k,
			Value: []byte(fmt.Sprintf(`{"k":%q}`, string(k))),
			Flags: node.FlagInline,
		})
	}
	handle := &txnRebaseBatchHandle{
		concurrentCommitIntoFn: func(idx int, wd, dst []byte) ([]byte, bool, bool, error) {
			return append(dst[:0], `{"ok":1}`...), true, true, nil
		},
	}
	for i := range rbEntries {
		rbEntries[i].batch = handle
		rbEntries[i].batchIdx = int32(i)
	}
	makeEffects := func(keys []string) []txnhistory.Effect {
		effs := make([]txnhistory.Effect, len(keys))
		for i, k := range keys {
			effs[i] = txnhistory.Effect{Namespace: ns, Kind: txnhistory.PointEffect, Key: []byte(k)}
		}
		return effs
	}
	members := []commitlog.CompositeMutationMember{{
		Kind:          commitlog.CommandKindCollectionUpdateBatchByID,
		PayloadFormat: commitlog.PayloadFormatCollectionUpdateBatchByIDV1,
		Incarnation:   accInc,
	}}

	for _, tc := range []struct {
		name    string
		effects []string
		deps    []string
	}{
		{
			name:    "single_sorted_sparse_with_reset",
			effects: []string{"k00", "k02", "k04", "k10", "k16", "k24", "k36", "k39"},
			deps:    []string{"k00", "k03", "k08", "k15", "k20", "k32", "k36", "k38"},
		},
		{
			name:    "dual_sorted_runs_backward_seek",
			effects: []string{"k00", "k08", "k20", "k36", "k01", "k04", "k12", "k24", "k32"},
			deps:    []string{"k04", "k16", "k36", "k00", "k02", "k12", "k28", "k36"},
		},
		{
			name:    "reverse_unsorted_both_scans",
			effects: []string{"k36", "k32", "k28", "k21", "k16", "k08", "k04", "k00"},
			deps:    []string{"k39", "k36", "k24", "k17", "k12", "k04", "k01", "k00"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			effs := makeEffects(tc.effects)
			deps := makeEffects(tc.deps)
			ntx := &NativeJSONTxn{
				bindings:          make([]nativeJSONTxnBinding, 1),
				count:             1,
				waveRebaseEntries: rbEntries,
				dependencies:      deps,
			}
			ntx.bindings[0] = nativeJSONTxnBinding{
				name:        accName,
				incarnation: accInc,
				plan:        &nativeJSONLogicalInsert{mutations: muts},
			}
			ntx.bindings[0].probe.meta = CollectionMeta{
				Name:    accName,
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}
			plan := ntx.buildWaveRebasePlanLocked(effs, members)
			if plan == nil {
				t.Fatal("buildWaveRebasePlanLocked returned nil")
			}
			if !plan.hasSortedSpan[0] || plan.sortedSpan[0] != [2]int{0, len(rbEntries)} {
				t.Fatalf("expected sortedSpan=[0 %d], got hasSorted=%v span=%v", len(rbEntries), plan.hasSortedSpan[0], plan.sortedSpan[0])
			}
			if len(plan.effectFlags) != len(effs) {
				t.Fatalf("effectFlags len=%d want %d", len(plan.effectFlags), len(effs))
			}
			for i, e := range effs {
				_, want := rbSet[string(e.Key)]
				if plan.effectFlags[i] != want {
					t.Fatalf("effectFlags[%d] (%q) = %v, want %v", i, e.Key, plan.effectFlags[i], want)
				}
			}
			if len(plan.depFlags) != len(deps) {
				t.Fatalf("depFlags len=%d want %d", len(plan.depFlags), len(deps))
			}
			for i, d := range deps {
				_, want := rbSet[string(d.Key)]
				if plan.depFlags[i] != want {
					t.Fatalf("depFlags[%d] (%q) = %v, want %v", i, d.Key, plan.depFlags[i], want)
				}
			}
		})
	}
}

func TestW38_5_IndexedPointRebaseAndByIndexInto(t *testing.T) {
	const inc = uint64(42)
	makeGroup := func(docFormat DocumentFormat, canConc bool, handle *txnRebaseBatchHandle) *nativeJSONLogicalGroup {
		p := &nativeJSONLogicalGroup{
			rebase: &nativeJSONWaveRebasePlan{
				entries: []nativeWaveRebaseEntry{
					{incarnation: inc, key: []byte("k1"), batch: handle, batchIdx: 0},
					{incarnation: inc, key: []byte("k2"), batch: handle, batchIdx: 1},
				},
				canConcurrentJSON: canConc,
			},
		}
		p.rebase.hasSortedSpan[0] = true
		p.rebase.sortedSpan[0] = [2]int{0, 2}
		p.rebase.bindings = p.rebase.bindingsBuf[:1]
		p.rebase.bindings[0] = nativeWaveRebaseBindingMeta{
			incarnation: inc,
			docFormat:   docFormat,
			hasRebase:   true,
		}
		return p
	}

	// CanConcurrentRebaseWavePoint reuses canConcurrentJSON and accepts Into-only handle.
	hIntoOnly := &txnRebaseBatchHandle{
		concurrentCommitIntoFn: func(idx int, wd, dst []byte) ([]byte, bool, bool, error) {
			return append(dst[:0], fmt.Sprintf(`{"idx":%d}`, idx)...), true, true, nil
		},
	}
	g := makeGroup(DocumentFormatJSON, true, hIntoOnly)
	if !g.CanConcurrentRebaseWavePoint() {
		t.Fatal("expected CanConcurrentRebaseWavePoint == true for JSON Into-only plan")
	}

	dst := make([]byte, 0, 64)
	got0, chg0, err0 := g.RebaseWavePointByIndexInto(dst, 0, []byte(`{"idx":-1}`))
	if err0 != nil || !chg0 || string(got0) != `{"idx":0}` {
		t.Fatalf("idx=0: got=%q chg=%v err=%v", got0, chg0, err0)
	}
	if !byteSlicesAlias(got0, dst[:cap(dst)]) {
		t.Fatal("expected RebaseWavePointByIndexInto to write into caller dst")
	}

	// Out-of-range entryIdx rejected.
	for _, bad := range []int32{-1, 2, 99} {
		if _, _, err := g.RebaseWavePointByIndexInto(dst, bad, []byte(`{}`)); !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
			t.Fatalf("bad idx=%d: got %v want ErrNativeSemanticUnsupported", bad, err)
		}
	}

	// Non-JSON (canConcurrentJSON == false) rejected.
	gNonJSON := makeGroup(DocumentFormatBSON, false, hIntoOnly)
	if gNonJSON.CanConcurrentRebaseWavePoint() {
		t.Fatal("expected CanConcurrentRebaseWavePoint == false when canConcurrentJSON == false")
	}
	if _, _, err := gNonJSON.RebaseWavePointByIndexInto(dst, 0, []byte(`{}`)); !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
		t.Fatalf("non-JSON: got %v want ErrNativeSemanticUnsupported", err)
	}

	// workingDoc alias clone guard.
	hAlias := &txnRebaseBatchHandle{
		concurrentCommitIntoFn: func(idx int, wd, dst []byte) ([]byte, bool, bool, error) {
			return wd, true, true, nil
		},
	}
	wd := []byte(`{"alias":1}`)
	gotAlias, chg, err := makeGroup(DocumentFormatJSON, true, hAlias).RebaseWavePointByIndexInto(nil, 0, wd)
	if err != nil || !chg || string(gotAlias) != string(wd) {
		t.Fatalf("alias: got=%q chg=%v err=%v", gotAlias, chg, err)
	}
	if byteSlicesAlias(gotAlias, wd) {
		t.Fatal("expected aliased workingDoc to be cloned")
	}

	// Concurrent RebaseWavePointByIndexInto under -race.
	var wg sync.WaitGroup
	for gr := 0; gr < 4; gr++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			localDst := make([]byte, 0, 32)
			for i := 0; i < 20; i++ {
				idx := int32(i % 2)
				out, c, e := g.RebaseWavePointByIndexInto(localDst, idx, []byte(`{}`))
				if e != nil || !c || string(out) != fmt.Sprintf(`{"idx":%d}`, idx) {
					t.Errorf("goroutine %d i=%d: out=%q c=%v e=%v", id, i, out, c, e)
					return
				}
			}
		}(gr)
	}
	wg.Wait()

	// Populated group where plan entryIdx differs from batchIdx: drive
	// InspectNativePointRebaseIndexed directly and feed emitted indices into
	// RebaseWavePointByIndexInto across sorted path, out-of-order fallback,
	// and -1 sentinel.
	t.Run("inspect_emits_plan_index_sorted_out_of_order_and_sentinel", func(t *testing.T) {
		base, _, accName, accInc, _, _, cleanup := w33OpenTwoColFixture(t, "w38_inspect_idx")
		defer cleanup()

		handle := &txnRebaseBatchHandle{
			concurrentCommitIntoFn: func(batchIdx int, wd, dst []byte) ([]byte, bool, bool, error) {
				return append(dst[:0], fmt.Sprintf(`{"batchIdx":%d}`, batchIdx)...), true, true, nil
			},
		}
		// Plan indices 0, 1, 2 intentionally map to non-matching batchIdx 10, 20, 30.
		entries := []nativeWaveRebaseEntry{
			{incarnation: accInc, key: []byte("k1"), batch: handle, batchIdx: 10},
			{incarnation: accInc, key: []byte("k3"), batch: handle, batchIdx: 20},
			{incarnation: accInc, key: []byte("k5"), batch: handle, batchIdx: 30},
		}
		for _, tc := range []struct {
			name         string
			mutKeys      []string
			wantEntryIdx []int32
			wantBatchIdx []int
		}{
			{
				name:         "sorted_with_sentinel",
				mutKeys:      []string{"k1", "k2", "k5"},
				wantEntryIdx: []int32{0, -1, 2},
				wantBatchIdx: []int{10, -1, 30},
			},
			{
				name:         "out_of_order_fallback_with_sentinel",
				mutKeys:      []string{"k3", "k1", "k4", "k5"},
				wantEntryIdx: []int32{1, 0, -1, 2},
				wantBatchIdx: []int{20, 10, -1, 30},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				muts := make([]memtable.COWMutation, len(tc.mutKeys))
				for i, k := range tc.mutKeys {
					muts[i] = memtable.COWMutation{
						Key:   []byte(k),
						Value: []byte(fmt.Sprintf(`{"k":%q}`, k)),
						Flags: node.FlagInline,
					}
				}
				grp := &nativeJSONLogicalGroup{
					bindings: make([]nativeJSONTxnBinding, 1),
					count:    1,
					custody:  &nativeMutationCustody{},
					rebase: &nativeJSONWaveRebasePlan{
						entries:           entries,
						canConcurrentJSON: true,
					},
				}
				grp.bindings[0] = nativeJSONTxnBinding{
					name:        accName,
					incarnation: accInc,
					plan:        &nativeJSONLogicalInsert{mutations: muts},
				}
				grp.rebase.hasSortedSpan[0] = true
				grp.rebase.sortedSpan[0] = [2]int{0, len(entries)}
				grp.rebase.bindings = grp.rebase.bindingsBuf[:1]
				grp.rebase.bindings[0] = nativeWaveRebaseBindingMeta{
					incarnation: accInc,
					docFormat:   DocumentFormatJSON,
					hasRebase:   true,
				}
				grp.rebase.origMembersBuf[0] = commitlog.CompositeMutationMember{
					Kind:          commitlog.CommandKindCollectionUpdateBatchByID,
					PayloadFormat: commitlog.PayloadFormatCollectionUpdateBatchByIDV1,
					Incarnation:   accInc,
				}
				grp.rebase.origMembers = grp.rebase.origMembersBuf[:1]

				type emitted struct {
					key      string
					entryIdx int32
				}
				var got []emitted
				ok := grp.InspectNativePointRebaseIndexed(base, func(inc uint64, key, stagedDoc []byte, entryIdx int32) bool {
					if inc != accInc {
						t.Errorf("unexpected inc=%d want %d", inc, accInc)
					}
					got = append(got, emitted{key: string(key), entryIdx: entryIdx})
					return true
				})
				if !ok {
					t.Fatal("InspectNativePointRebaseIndexed returned false")
				}
				if len(got) != len(tc.wantEntryIdx) {
					t.Fatalf("emitted len=%d want %d (got=%+v)", len(got), len(tc.wantEntryIdx), got)
				}
				localDst := make([]byte, 0, 64)
				for i, em := range got {
					if em.key != tc.mutKeys[i] || em.entryIdx != tc.wantEntryIdx[i] {
						t.Fatalf("emitted[%d]=(%q, %d) want (%q, %d)", i, em.key, em.entryIdx, tc.mutKeys[i], tc.wantEntryIdx[i])
					}
					out, chg, err := grp.RebaseWavePointByIndexInto(localDst, em.entryIdx, []byte(`{}`))
					if em.entryIdx == -1 {
						if !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
							t.Fatalf("sentinel idx=-1 for %q: err=%v want ErrNativeSemanticUnsupported", em.key, err)
						}
						continue
					}
					wantDoc := fmt.Sprintf(`{"batchIdx":%d}`, tc.wantBatchIdx[i])
					if err != nil || !chg || string(out) != wantDoc {
						t.Fatalf("key=%q entryIdx=%d: got=(%q,%v,%v) want=(%q,true,nil)", em.key, em.entryIdx, out, chg, err, wantDoc)
					}
				}
			})
		}
	})
}
