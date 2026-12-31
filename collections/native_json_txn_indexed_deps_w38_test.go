package collections

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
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
	_, _, _, accInc, _, _, cleanup := w33OpenTwoColFixture(t, "w38_twoptr")
	defer cleanup()

	ns := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: accInc, Domain: 1, Interpretation: 1}

	// Build sorted rebase entries for keys 0, 4, 8, ..., 36 and verify the
	// two-pointer cursor behavior across single sorted, dual sorted, and
	// reverse/unsorted dependency patterns against naive reference lookup.
	var rbEntries []nativeWaveRebaseEntry
	rbSet := make(map[string]struct{})
	for i := 0; i < 40; i += 4 {
		k := []byte(fmt.Sprintf("k%02d", i))
		rbSet[string(k)] = struct{}{}
		rbEntries = append(rbEntries, nativeWaveRebaseEntry{
			incarnation: accInc,
			key:         k,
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

	// Build sortedSpan/hasSortedSpan matching buildWaveRebasePlanLocked and test
	// the exact two-pointer cursor behavior across 3 dependency patterns.
	for _, tc := range []struct {
		name string
		deps []string
	}{
		{"single_sorted_sparse", []string{"k00", "k02", "k04", "k10", "k16", "k24", "k36", "k39"}},
		{"dual_sorted_runs", []string{"k00", "k08", "k20", "k36", "k01", "k04", "k12", "k24", "k32"}},
		{"reverse_unsorted", []string{"k36", "k32", "k28", "k21", "k16", "k08", "k04", "k00"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			deps := makeEffects(tc.deps)
			var sortedSpan [nativeMultiPrimaryFastMax][2]int
			var hasSortedSpan [nativeMultiPrimaryFastMax]bool
			sortedSpan[0] = [2]int{0, len(rbEntries)}
			hasSortedSpan[0] = true

			var cursor [nativeMultiPrimaryFastMax]int
			cursor[0] = 0
			probe := func(key []byte) bool {
				sp := sortedSpan[0]
				ep := cursor[0]
				if ep < sp[1] {
					cmp := bytes.Compare(rbEntries[ep].key, key)
					if cmp == 0 {
						cursor[0] = ep + 1
						return true
					}
					if cmp < 0 {
						limit := ep + 4
						if limit > sp[1] {
							limit = sp[1]
						}
						ep++
						for ep < limit {
							cmp = bytes.Compare(rbEntries[ep].key, key)
							if cmp >= 0 {
								cursor[0] = ep
								if cmp == 0 {
									cursor[0] = ep + 1
									return true
								}
								return false
							}
							ep++
						}
						if ep >= sp[1] {
							cursor[0] = sp[1]
							return false
						}
						lo, hi := ep, sp[1]
						for lo < hi {
							mid := int(uint(lo+hi) >> 1)
							mc := bytes.Compare(rbEntries[mid].key, key)
							if mc == 0 {
								cursor[0] = mid + 1
								return true
							}
							if mc < 0 {
								lo = mid + 1
							} else {
								hi = mid
							}
						}
						cursor[0] = lo
						return false
					}
				}
				hi := ep
				if hi > sp[1] {
					hi = sp[1]
				}
				lo := sp[0]
				for lo < hi {
					mid := int(uint(lo+hi) >> 1)
					mc := bytes.Compare(rbEntries[mid].key, key)
					if mc == 0 {
						cursor[0] = mid + 1
						return true
					}
					if mc < 0 {
						lo = mid + 1
					} else {
						hi = mid
					}
				}
				cursor[0] = lo
				return false
			}
			for i, d := range deps {
				got := probe(d.Key)
				_, want := rbSet[string(d.Key)]
				if got != want {
					t.Fatalf("dep[%d]=%q: got=%v want=%v", i, d.Key, got, want)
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
}
