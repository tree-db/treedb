package collections

import (
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
)

func Test2430_DeferredPartPlansIneligibleAndSplitGuardParity(t *testing.T) {
	base, snap, accName, accInc, xferName, xferInc, cleanup := w33OpenTwoColFixture(t, "w43_2430")
	defer cleanup()

	makePlans := func(rs [][]memtable.COWMutation, rebase bool) []backenddb.NativePrimaryBatchCombinable {
		plans := make([]backenddb.NativePrimaryBatchCombinable, len(rs))
		for i, r := range rs {
			plans[i] = w33MakeSinglePlan(accName, accInc, r, rebase)
		}
		return plans
	}

	var parTasks atomic.Int64
	runPar := func(tasks, work int, fn func(int)) {
		parTasks.Add(int64(tasks))
		var wg sync.WaitGroup
		wg.Add(tasks)
		for i := 0; i < tasks; i++ {
			i := i
			go func() {
				defer wg.Done()
				fn(i)
			}()
		}
		wg.Wait()
	}

	checkCase := func(name string, runs [][]memtable.COWMutation, finalDocs map[string][]byte, keys []string, wantMaxTasks int64) {
		t.Run(name, func(t *testing.T) {
			var finalDoc func(uint64, []byte) ([]byte, bool)
			if finalDocs != nil {
				finalDoc = func(inc uint64, key []byte) ([]byte, bool) {
					if inc != accInc {
						return nil, false
					}
					d, ok := finalDocs[string(key)]
					return d, ok
				}
			}
			ser, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, makePlans(runs, finalDocs != nil), finalDoc, nil)
			if err != nil {
				t.Fatalf("serial: %v", err)
			}
			defer w33ReleasePub(t, ser)

			parTasks.Store(0)
			par, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, makePlans(runs, finalDocs != nil), finalDoc, runPar)
			if err != nil {
				t.Fatalf("parallel: %v", err)
			}
			defer w33ReleasePub(t, par)

			if got := parTasks.Load(); got > wantMaxTasks {
				t.Fatalf("expected <= %d parallel merge task(s) on ineligible wave, got %d", wantMaxTasks, got)
			}
			w40_2_assertPrimaryParity(t, name, ser, par, accName, keys)
		})
	}

	// 1. Small overlapping wave (< parallelMergeMinMuts = 1024).
	smallRuns, smallFinal, smallKeys := w40_2_makeOverlappingRuns(8, 64, 4)
	checkCase("small_overlapping", smallRuns, smallFinal, smallKeys, 1)

	// 2. Single large run on accName (len(runs) == 1 < parallelMergeMinRuns = 4),
	// paired with a 1-mutation plan on xferName so len(plans) == 2.
	t.Run("single_run_large", func(t *testing.T) {
		singleKeys := make([]string, 1200)
		singleMuts := make([]memtable.COWMutation, 1200)
		for i := 0; i < 1200; i++ {
			k := fmt.Sprintf("single-%05d", i)
			singleKeys[i] = k
			singleMuts[i] = memtable.COWMutation{
				Key:   []byte(k),
				Value: []byte(`{"v":1}`),
				Flags: node.FlagInline,
			}
		}
		xferKey := "tx-single-0"
		xferMuts := []memtable.COWMutation{{
			Key:   []byte(xferKey),
			Value: []byte(`{"amt":1}`),
			Flags: node.FlagInline,
		}}
		plans := []backenddb.NativePrimaryBatchCombinable{
			w33MakeSinglePlan(accName, accInc, singleMuts, false),
			w33MakeSinglePlan(xferName, xferInc, xferMuts, false),
		}
		ser, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, plans, nil, nil)
		if err != nil {
			t.Fatalf("serial: %v", err)
		}
		defer w33ReleasePub(t, ser)

		parTasks.Store(0)
		par, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, plans, nil, runPar)
		if err != nil {
			t.Fatalf("parallel: %v", err)
		}
		defer w33ReleasePub(t, par)

		if got := parTasks.Load(); got > 2 {
			t.Fatalf("expected <= 2 parallel tasks (no range-partitioned merge) on single-run collections, got %d", got)
		}
		w40_2_assertPrimaryParity(t, "single_run_large_acc", ser, par, accName, singleKeys)
		w40_2_assertPrimaryParity(t, "single_run_large_xfer", ser, par, xferName, []string{xferKey})
	})

	// 3. Large pairwise-disjoint wave (>= 1024 muts, >= 4 runs).
	disjointRuns := make([][]memtable.COWMutation, 8)
	disjointKeys := make([]string, 0, 8*160)
	for r := 0; r < 8; r++ {
		muts := make([]memtable.COWMutation, 160)
		for i := 0; i < 160; i++ {
			k := fmt.Sprintf("d-%02d-%04d", r, i)
			disjointKeys = append(disjointKeys, k)
			muts[i] = memtable.COWMutation{
				Key:   []byte(k),
				Value: []byte(fmt.Sprintf(`{"r":%d}`, r)),
				Flags: node.FlagInline,
			}
		}
		disjointRuns[r] = muts
	}
	sort.Strings(disjointKeys)
	checkCase("disjoint_large", disjointRuns, nil, disjointKeys, 1)

	// 4. Overlapping wave with non-monotonic longest run so pivot check fails (!pivotsOK).
	badPivotRuns, badPivotFinal, badPivotKeys := w40_2_makeOverlappingRuns(8, 320, 4)
	n := len(badPivotRuns[0])
	// Swap the two interior pivot positions so pivots[p-1] >= pivots[p].
	p1 := n / 5
	p2 := 2 * n / 5
	badPivotRuns[0][p1], badPivotRuns[0][p2] = badPivotRuns[0][p2], badPivotRuns[0][p1]
	checkCase("non_monotonic_pivots", badPivotRuns, badPivotFinal, badPivotKeys, 1)

	// 5. Overlapping wave with an unsorted run at the boundary: falls back cleanly
	// via partFail and matches serial parity (note splitsOK is a boundary check,
	// not a full O(N) sortedness scan).
	badSplitRuns, badSplitFinal, badSplitKeys := w40_2_makeOverlappingRuns(8, 320, 4)
	last := len(badSplitRuns[1]) - 1
	badSplitRuns[1][0], badSplitRuns[1][last] = badSplitRuns[1][last], badSplitRuns[1][0]
	checkCase("unsorted_boundary_fallback", badSplitRuns, badSplitFinal, badSplitKeys, 8)
}
