package collections

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
)

func w40_2_makeOverlappingRuns(nRuns, perRun, dupMod int) ([][]memtable.COWMutation, map[string][]byte, []string) {
	runs := make([][]memtable.COWMutation, nRuns)
	finalDocs := make(map[string][]byte)
	allKeySet := make(map[string]struct{})
	for r := 0; r < nRuns; r++ {
		keys := make([]string, 0, perRun)
		seen := make(map[string]struct{}, perRun)
		for i := 0; i < perRun; i++ {
			var k string
			if i%dupMod == 0 {
				k = fmt.Sprintf("hot-%04d", i/dupMod)
			} else {
				k = fmt.Sprintf("k-%02d-%04d", r, i)
			}
			if _, ok := seen[k]; ok {
				continue
			}
			seen[k] = struct{}{}
			keys = append(keys, k)
		}
		sort.Strings(keys)
		muts := make([]memtable.COWMutation, len(keys))
		for i, k := range keys {
			muts[i] = memtable.COWMutation{
				Key:   []byte(k),
				Value: []byte(fmt.Sprintf(`{"r":%d,"k":"%s"}`, r, k)),
				Flags: node.FlagInline,
			}
			finalDocs[k] = []byte(fmt.Sprintf(`{"final":"%s"}`, k))
			allKeySet[k] = struct{}{}
		}
		runs[r] = muts
	}
	allKeys := make([]string, 0, len(allKeySet))
	for k := range allKeySet {
		allKeys = append(allKeys, k)
	}
	sort.Strings(allKeys)
	return runs, finalDocs, allKeys
}

func w40_2_assertPrimaryParity(t *testing.T, label string, serPub, parPub backenddb.NativeFinalizedPublication, colName string, keys []string) {
	t.Helper()
	sv := serPub.State.(*nativeEngineVersion)
	pv := parPub.State.(*nativeEngineVersion)
	for _, k := range keys {
		sr, sOK := w33MustGetPrimaryRecord(t, sv, colName, []byte(k))
		pr, pOK := w33MustGetPrimaryRecord(t, pv, colName, []byte(k))
		if sOK != pOK || sr.Value != pr.Value || sr.Flags != pr.Flags {
			t.Fatalf("%s key=%q mismatch: serial=(%+v,%v) parallel=(%+v,%v)", label, k, sr, sOK, pr, pOK)
		}
	}
}

func TestW40_2_ParallelMergeParitySingleAndMultiCollection(t *testing.T) {
	base, snap, accName, accInc, xferName, xferInc, cleanup := w33OpenTwoColFixture(t, "w40_2_par")
	defer cleanup()

	runsA, finalA, accKeys := w40_2_makeOverlappingRuns(8, 320, 4) // 8*320 = 2560 >= 2048 muts
	singlePlans := make([]backenddb.NativePrimaryBatchCombinable, len(runsA))
	multiPlans := make([]backenddb.NativePrimaryBatchCombinable, len(runsA))
	xferKeys := make([]string, 0, len(runsA)*16)
	for i, r := range runsA {
		singlePlans[i] = w33MakeSinglePlan(accName, accInc, r, true)
		tMuts := make([]memtable.COWMutation, 16)
		for j := range tMuts {
			tk := fmt.Sprintf("tx-%02d-%04d", i, j)
			xferKeys = append(xferKeys, tk)
			tMuts[j] = memtable.COWMutation{
				Key:   []byte(tk),
				Value: []byte(`{"amt":1}`),
				Flags: node.FlagInline,
			}
		}
		multiPlans[i] = w33MakeTwoColPlan(accName, accInc, r, true, xferName, xferInc, tMuts, false, true)
	}
	finalDoc := func(inc uint64, key []byte) ([]byte, bool) {
		if inc != accInc {
			return nil, false
		}
		d, ok := finalA[string(key)]
		return d, ok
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

	// 1. Single overlapping collection: serial vs parallel parity (must fan out >= 2 tasks).
	ser1, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, singlePlans, finalDoc, nil)
	if err != nil {
		t.Fatalf("serial single-col: %v", err)
	}
	defer w33ReleasePub(t, ser1)
	parTasks.Store(0)
	par1, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, singlePlans, finalDoc, runPar)
	if err != nil {
		t.Fatalf("parallel single-col: %v", err)
	}
	defer w33ReleasePub(t, par1)
	if parTasks.Load() < 2 {
		t.Fatalf("expected parallel range-partitioned merge to fan out >= 2 tasks, got %d", parTasks.Load())
	}
	w40_2_assertPrimaryParity(t, "single", ser1, par1, accName, accKeys)

	// Confirm finalDoc replacement actually took effect for hot keys.
	hr, hOK := w33MustGetPrimaryRecord(t, par1.State.(*nativeEngineVersion), accName, []byte("hot-0000"))
	if !hOK || !bytes.Equal([]byte(hr.Value), finalA["hot-0000"]) {
		t.Fatalf("hot-0000 value=%q want=%q (ok=%v)", hr.Value, finalA["hot-0000"], hOK)
	}

	// 2. Mixed multi-collection wave (1 overlapping + 1 disjoint collection).
	ser2, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, multiPlans, finalDoc, nil)
	if err != nil {
		t.Fatalf("serial multi-col: %v", err)
	}
	defer w33ReleasePub(t, ser2)
	parTasks.Store(0)
	par2, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, multiPlans, finalDoc, runPar)
	if err != nil {
		t.Fatalf("parallel multi-col: %v", err)
	}
	defer w33ReleasePub(t, par2)
	if parTasks.Load() < 3 {
		t.Fatalf("expected mixed multi-col parallel merge to fan out >= 3 tasks, got %d", parTasks.Load())
	}
	w40_2_assertPrimaryParity(t, "multi_accounts", ser2, par2, accName, accKeys)
	w40_2_assertPrimaryParity(t, "multi_transfers", ser2, par2, xferName, xferKeys)
}

func TestW40_2_ParallelMergeErrorParityAndUnsortedFallbackOrder(t *testing.T) {
	base, snap, accName, accInc, _, _, cleanup := w33OpenTwoColFixture(t, "w40_2_err")
	defer cleanup()

	runs, finalDocs, _ := w40_2_makeOverlappingRuns(8, 320, 4)
	makePlans := func(rs [][]memtable.COWMutation, rebase bool) []backenddb.NativePrimaryBatchCombinable {
		plans := make([]backenddb.NativePrimaryBatchCombinable, len(rs))
		for i, r := range rs {
			plans[i] = w33MakeSinglePlan(accName, accInc, r, rebase)
		}
		return plans
	}

	// 1. Duplicate key with allowRebaseDup == false -> ErrConcurrentModification.
	if _, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, makePlans(runs, false), nil, w29RunParallel); !errors.Is(err, backenddb.ErrConcurrentModification) {
		t.Fatalf("dup without allowRebaseDup: err=%v, want ErrConcurrentModification", err)
	}

	// 2. Duplicate key with hasFinal == false -> ErrConcurrentModification.
	missingFinal := func(uint64, []byte) ([]byte, bool) { return nil, false }
	if _, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, makePlans(runs, true), missingFinal, w29RunParallel); !errors.Is(err, backenddb.ErrConcurrentModification) {
		t.Fatalf("dup with hasFinal=false: err=%v, want ErrConcurrentModification", err)
	}

	// 3. Empty finalDoc -> ErrConcurrentModification.
	emptyFinal := func(inc uint64, key []byte) ([]byte, bool) {
		if _, ok := finalDocs[string(key)]; ok {
			return nil, true
		}
		return nil, false
	}
	if _, err := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, makePlans(runs, true), emptyFinal, w29RunParallel); !errors.Is(err, backenddb.ErrConcurrentModification) {
		t.Fatalf("empty finalDoc: err=%v, want ErrConcurrentModification", err)
	}

	// 4. Unsorted mid-run inversion in a later partition while an earlier partition
	// hits a spurious ErrConcurrentModification: partFail MUST be scanned across
	// ALL partitions first so sortAndCompactFallback runs identically to serial.
	unsortedRuns, uFinal, _ := w40_2_makeOverlappingRuns(8, 320, 4)
	inv := len(unsortedRuns[1]) - 3
	unsortedRuns[1][inv-1], unsortedRuns[1][inv] = unsortedRuns[1][inv], unsortedRuns[1][inv-1]
	delete(uFinal, "hot-0000")
	uFinalFn := func(inc uint64, key []byte) ([]byte, bool) {
		d, ok := uFinal[string(key)]
		return d, ok
	}
	_, serErr := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, makePlans(unsortedRuns, true), uFinalFn, nil)
	_, parErr := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, makePlans(unsortedRuns, true), uFinalFn, w29RunParallel)
	if !errors.Is(parErr, serErr) {
		t.Fatalf("unsorted+spurious-err parity mismatch: parallel=%v serial=%v", parErr, serErr)
	}

	// 5. Unsorted mid-run inversion with valid finalDocs: falls back cleanly and matches serial.
	validRuns, vFinal, vKeys := w40_2_makeOverlappingRuns(8, 320, 4)
	inv2 := len(validRuns[2]) / 2
	validRuns[2][inv2-1], validRuns[2][inv2] = validRuns[2][inv2], validRuns[2][inv2-1]
	vFinalFn := func(inc uint64, key []byte) ([]byte, bool) {
		d, ok := vFinal[string(key)]
		return d, ok
	}
	serOK, serOKErr := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, makePlans(validRuns, true), vFinalFn, nil)
	if serOKErr != nil {
		t.Fatalf("unsorted fallback serial failed: %v", serOKErr)
	}
	defer w33ReleasePub(t, serOK)
	parOK, parOKErr := prepareCombinedNativePrimaryUpdatesParallelWithFinalDoc(base, snap, makePlans(validRuns, true), vFinalFn, w29RunParallel)
	if parOKErr != nil {
		t.Fatalf("unsorted fallback parallel failed: %v", parOKErr)
	}
	defer w33ReleasePub(t, parOK)
	w40_2_assertPrimaryParity(t, "unsorted_fallback", serOK, parOK, accName, vKeys)
}
