package collections

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/node"
)

func w17MakeBatchUpdates(n, keySize int, withDeletes bool) []preparedBatchUpdate {
	changed := make([]preparedBatchUpdate, n)
	keyFmt := fmt.Sprintf("k%%0%dd", max(1, keySize-1))
	for i := 0; i < n; i++ {
		id := []byte(fmt.Sprintf(keyFmt, i))
		if len(id) > keySize {
			id = id[:keySize]
		}
		var doc []byte
		if !withDeletes || i%3 != 0 {
			doc = []byte(fmt.Sprintf(`{"id":%d,"city":"hnl"}`, i))
		}
		changed[i] = preparedBatchUpdate{
			itemIndex:  i,
			documentID: id,
			document:   doc,
		}
	}
	return changed
}

func TestW17_CRUDPlanPool_SizeClassReuse(t *testing.T) {
	opts := collectionOptions{documentFormat: DocumentFormatJSON}
	cases := []struct {
		rows  int
		class int
	}{
		{rows: 64, class: 0},
		{rows: 256, class: 1},
		{rows: 1024, class: 2},
		{rows: 4096, class: 3},
	}

	for _, tc := range cases {
		t.Run(fmt.Sprintf("rows_%d", tc.rows), func(t *testing.T) {
			changed := w17MakeBatchUpdates(tc.rows, 16, false)

			// Warm the class pool and verify wrapper class and exact data.
			plan1, h1, err := buildNativeCRUDFinalPlanWithRootNamesPooled("w17", "collections/w17/data", "collections/w17/index_state", opts, nil, changed, 0, 1)
			if err != nil {
				t.Fatalf("build #1: %v", err)
			}
			if h1.batched == nil || h1.noIndex != nil || h1.indexed != nil {
				h1.release()
				t.Fatalf("expected batched handle, got noIndex=%v indexed=%v batched=%v", h1.noIndex != nil, h1.indexed != nil, h1.batched != nil)
			}
			if h1.batched.class != tc.class {
				h1.release()
				t.Fatalf("expected class %d, got %d", tc.class, h1.batched.class)
			}
			if cap(plan1.primaryEntries) != nativeCRUDBatchedPlanClassEntries[tc.class] {
				h1.release()
				t.Fatalf("expected primaryEntries cap %d, got %d", nativeCRUDBatchedPlanClassEntries[tc.class], cap(plan1.primaryEntries))
			}
			if len(plan1.primaryEntries) != tc.rows {
				h1.release()
				t.Fatalf("expected %d entries, got %d", tc.rows, len(plan1.primaryEntries))
			}
			for i := range changed {
				if !bytes.Equal(plan1.primaryEntries[i].key, changed[i].documentID) {
					h1.release()
					t.Fatalf("entry[%d] key mismatch: got %q want %q", i, plan1.primaryEntries[i].key, changed[i].documentID)
				}
				if unsafe.SliceData(plan1.primaryEntries[i].key) == unsafe.SliceData(changed[i].documentID) {
					h1.release()
					t.Fatalf("entry[%d] key unexpectedly aliased input documentID", i)
				}
				if !bytes.Equal(plan1.primaryEntries[i].value, changed[i].document) {
					h1.release()
					t.Fatalf("entry[%d] value mismatch", i)
				}
			}
			primaryPtr1 := unsafe.SliceData(plan1.primaryEntries)
			keyPtr1 := unsafe.SliceData(h1.batched.keyArena)
			wrap1 := h1.batched
			h1.release()

			// Immediately re-acquire; when sync.Pool returns the same wrapper
			// verify backing arrays are reused directly.
			plan2, h2, err := buildNativeCRUDFinalPlanWithRootNamesPooled("w17", "collections/w17/data", "collections/w17/index_state", opts, nil, changed, 0, 1)
			if err != nil {
				t.Fatalf("build #2: %v", err)
			}
			if h2.batched == wrap1 {
				if unsafe.SliceData(plan2.primaryEntries) != primaryPtr1 {
					h2.release()
					t.Fatalf("primaryEntries backing was not reused for class %d", tc.class)
				}
				if unsafe.SliceData(h2.batched.keyArena) != keyPtr1 {
					h2.release()
					t.Fatalf("keyArena backing was not reused for class %d", tc.class)
				}
				if unsafe.SliceData(plan2.primaryEntries[0].key) != keyPtr1 {
					h2.release()
					t.Fatalf("primaryEntries[0].key did not point into pooled keyArena")
				}
			}
			h2.release()

			// Steady-state allocations should be zero for sorted no-index plans
			// when root names are provided (matching nativeSchemaRootNames callers).
			// Skip under -race because sync.Pool randomly drops entries when the
			// race detector is enabled.
			if !collectionsRaceEnabled {
				allocs := testing.AllocsPerRun(50, func() {
					plan, h, err := buildNativeCRUDFinalPlanWithRootNamesPooled("w17", "collections/w17/data", "collections/w17/index_state", opts, nil, changed, 0, 1)
					if err != nil {
						t.Fatalf("alloc build: %v", err)
					}
					if len(plan.primaryEntries) != tc.rows {
						h.release()
						t.Fatalf("unexpected len %d", len(plan.primaryEntries))
					}
					h.release()
				})
				if allocs != 0 {
					t.Fatalf("rows=%d steady-state allocs/op = %.2f, want 0", tc.rows, allocs)
				}
			}
		})
	}
}

func TestW17_CRUDPlanPool_PointerZeroingAndCapDrop(t *testing.T) {
	opts := collectionOptions{documentFormat: DocumentFormatJSON}
	runtimes := []indexRuntime{
		{
			def: indexDefinition{
				name:      "city",
				field:     "city",
				valueType: IndexValueString,
			},
			path:              []string{"city"},
			secondaryRootName: "w17_idx_city",
		},
	}
	changed := w17MakeBatchUpdates(64, 16, false)
	for i := range changed {
		changed[i].indexStateChanged = true
		changed[i].newState = orderedDocumentIndexState{[][]byte{[]byte("hnl")}}
	}

	plan, h, err := buildNativeCRUDFinalPlanWithRootNamesPooled("w17_zero", "", "", opts, runtimes, changed, len(changed), 3)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if h.batched == nil {
		h.release()
		t.Fatal("expected batched handle")
	}
	wrap := h.batched
	primaryRaw := wrap.primaryEntries[:cap(wrap.primaryEntries)]
	indexRaw := wrap.indexStateEntries[:cap(wrap.indexStateEntries)]
	rootRaw := wrap.rootNames[:cap(wrap.rootNames)]
	policyRaw := wrap.policies[:cap(wrap.policies)]
	keyRaw := wrap.keyArena[:cap(wrap.keyArena)]

	// Sanity check populated before release.
	if primaryRaw[0].key == nil || indexRaw[0].key == nil || rootRaw[0] == "" || keyRaw[0] == 0 {
		h.release()
		t.Fatal("expected populated slices before release")
	}
	if len(plan.primaryEntries) != 64 || len(plan.indexStateEntries) != 64 {
		h.release()
		t.Fatalf("unexpected lens: primary=%d indexState=%d", len(plan.primaryEntries), len(plan.indexStateEntries))
	}
	h.release()

	// All pooled slice backings and plan fields must be zeroed.
	for i := range primaryRaw {
		if primaryRaw[i].key != nil || primaryRaw[i].value != nil || primaryRaw[i].flags != 0 {
			t.Fatalf("primaryEntries[%d] not cleared: %+v", i, primaryRaw[i])
		}
	}
	for i := range indexRaw {
		if indexRaw[i].key != nil || indexRaw[i].value != nil || indexRaw[i].flags != 0 {
			t.Fatalf("indexStateEntries[%d] not cleared: %+v", i, indexRaw[i])
		}
	}
	for i := range rootRaw {
		if rootRaw[i] != "" {
			t.Fatalf("rootNames[%d] not cleared: %q", i, rootRaw[i])
		}
	}
	for i := range policyRaw {
		if policyRaw[i] != 0 {
			t.Fatalf("policies[%d] not cleared: %v", i, policyRaw[i])
		}
	}
	for i := range keyRaw {
		if keyRaw[i] != 0 {
			t.Fatalf("keyArena[%d] not cleared: %d", i, keyRaw[i])
		}
	}
	if wrap.plan.primaryEntries != nil || wrap.plan.indexStateEntries != nil ||
		wrap.plan.rootNames != nil || wrap.plan.policies != nil ||
		wrap.plan.secondaryRootPlans != nil || wrap.plan.templateEntries != nil ||
		wrap.plan.primaryRootName != "" || wrap.plan.indexStateRootName != "" ||
		wrap.usedPrimary != 0 || wrap.usedIndexState != 0 ||
		wrap.usedRoots != 0 || wrap.usedKeyBytes != 0 {
		t.Fatalf("wrap.plan or used counters not zeroed on release: %+v", wrap)
	}

	// Verify written-prefix-only scrubbing: unused tail capacity (beyond used*
	// and len(plan.*)) is NOT unnecessarily cleared, while the written prefix and
	// builder-error writes (len(plan.primaryEntries) == 0, usedPrimary > 0) ARE
	// scrubbed before returning to the pool.
	prefixWrap := &nativeCRUDBatchedPlan{
		class:             0,
		primaryEntries:    make([]directBufferedRootEntry, 0, 64),
		indexStateEntries: make([]directBufferedRootEntry, 0, 64),
		rootNames:         make([]string, 0, 8),
		policies:          make([]backenddb.OrderedRootStoragePolicy, 0, 8),
		keyArena:          make([]byte, 0, 1024),
		usedPrimary:       4,
		usedIndexState:    0, // unindexed batch reusing a previously-indexed wrapper
		usedRoots:         1,
		usedKeyBytes:      16,
	}
	prefixPrimary := prefixWrap.primaryEntries[:64]
	prefixPrimary[3] = directBufferedRootEntry{key: []byte("errk"), value: []byte("errv")}
	prefixPrimary[5] = directBufferedRootEntry{key: []byte("sentinel")}
	prefixIndex := prefixWrap.indexStateEntries[:64]
	prefixIndex[0] = directBufferedRootEntry{key: []byte("idx_sentinel")}
	prefixKey := prefixWrap.keyArena[:1024]
	copy(prefixKey[:16], []byte("0123456789abcdef"))
	prefixKey[512] = 0xAB
	// Simulate builder error before plan.primaryEntries was assigned.
	prefixWrap.plan.primaryEntries = prefixWrap.primaryEntries[:0]
	prefixWrap.plan.indexStateEntries = nil
	prefixWrap.plan.rootNames = prefixWrap.rootNames[:1]
	prefixWrap.plan.rootNames[0] = "r0"
	prefixWrap.plan.policies = prefixWrap.policies[:1]
	prefixWrap.plan.policies[0] = 2

	ph := nativeCRUDPlanPoolHandle{batched: prefixWrap}
	ph.release()
	for i := 0; i < 4; i++ {
		if prefixPrimary[i].key != nil || prefixPrimary[i].value != nil || prefixPrimary[i].flags != 0 {
			t.Fatalf("error-written primary[%d] not cleared: %+v", i, prefixPrimary[i])
		}
	}
	if prefixPrimary[5].key == nil {
		t.Fatal("unused primary tail beyond usedPrimary was unexpectedly cleared")
	}
	if prefixIndex[0].key == nil {
		t.Fatal("unindexed batch unexpectedly cleared unused indexStateEntries")
	}
	for i := 0; i < 16; i++ {
		if prefixKey[i] != 0 {
			t.Fatalf("used keyArena[%d] not cleared: %d", i, prefixKey[i])
		}
	}
	if prefixKey[512] != 0xAB {
		t.Fatal("unused keyArena tail beyond usedKeyBytes was unexpectedly cleared")
	}
	// Clean up test sentinels before they could ever be observed elsewhere.
	clear(prefixPrimary)
	clear(prefixIndex)
	prefixKey[512] = 0

	// Simulate reallocation beyond maxRoots / classCap (e.g. buildNativeCRUDFinalPlanCore
	// or nativeTemplatePlanEntries plan.addRoot). release() must clear and drop oversized slices.
	oversized := &nativeCRUDBatchedPlan{class: 0}
	oversizedPrimary := make([]directBufferedRootEntry, 128)
	oversizedPrimary[0] = directBufferedRootEntry{key: []byte("k"), value: []byte("v")}
	oversizedIndex := make([]directBufferedRootEntry, 128)
	oversizedIndex[0] = directBufferedRootEntry{key: []byte("ik"), value: []byte("iv")}
	oversizedRoots := make([]string, nativeCRUDBatchedPlanMaxRoots+4)
	oversizedRoots[0] = "extra_root"
	oversizedPolicies := make([]backenddb.OrderedRootStoragePolicy, nativeCRUDBatchedPlanMaxRoots+4)
	oversizedPolicies[0] = 1
	oversizedKeyArena := make([]byte, nativeCRUDBatchedPlanMaxKeyBytes+1)
	oversizedKeyArena[0] = 0x55

	oversized.primaryEntries = make([]directBufferedRootEntry, 0, 64)
	oversized.rootNames = make([]string, 0, 8)
	oversized.policies = make([]backenddb.OrderedRootStoragePolicy, 0, 8)
	oversized.keyArena = oversizedKeyArena
	oversized.plan.primaryEntries = oversizedPrimary
	oversized.plan.indexStateEntries = oversizedIndex
	oversized.plan.rootNames = oversizedRoots
	oversized.plan.policies = oversizedPolicies

	oh := nativeCRUDPlanPoolHandle{batched: oversized}
	oh.release()

	if oversizedPrimary[0].key != nil || oversizedPrimary[0].value != nil {
		t.Fatal("oversized primaryEntries not cleared on release")
	}
	if oversizedIndex[0].key != nil || oversizedIndex[0].value != nil {
		t.Fatal("oversized indexStateEntries not cleared on release")
	}
	if oversizedRoots[0] != "" {
		t.Fatal("oversized rootNames not cleared on release")
	}
	if oversizedPolicies[0] != 0 {
		t.Fatal("oversized policies not cleared on release")
	}
	if oversizedKeyArena[0] != 0 {
		t.Fatal("oversized keyArena not cleared on release")
	}
	if cap(oversized.primaryEntries) > 64 {
		t.Fatalf("oversized primaryEntries retained: cap=%d", cap(oversized.primaryEntries))
	}
	if oversized.indexStateEntries != nil {
		t.Fatalf("oversized indexStateEntries retained: cap=%d", cap(oversized.indexStateEntries))
	}
	if cap(oversized.rootNames) > nativeCRUDBatchedPlanMaxRoots {
		t.Fatalf("oversized rootNames retained: cap=%d", cap(oversized.rootNames))
	}
	if cap(oversized.policies) > nativeCRUDBatchedPlanMaxRoots {
		t.Fatalf("oversized policies retained: cap=%d", cap(oversized.policies))
	}
	if oversized.keyArena != nil {
		t.Fatalf("oversized keyArena retained: cap=%d", cap(oversized.keyArena))
	}
}

func TestW17_CRUDPlanPool_OversizedFallbackAndUnpooled(t *testing.T) {
	opts := collectionOptions{documentFormat: DocumentFormatJSON}
	runtimes := []indexRuntime{
		{
			def: indexDefinition{
				name:      "city",
				field:     "city",
				valueType: IndexValueString,
			},
			path:              []string{"city"},
			secondaryRootName: "w17_idx_city",
		},
	}

	// 1. > 4096 rows -> unpooled fallback.
	tooMany := w17MakeBatchUpdates(nativeCRUDBatchedPlanMaxEntries+1, 8, false)
	plan, h, err := buildNativeCRUDFinalPlanWithRootNamesPooled("w17", "", "", opts, nil, tooMany, 0, 1)
	if err != nil {
		t.Fatalf("tooMany build: %v", err)
	}
	if h.noIndex != nil || h.indexed != nil || h.batched != nil {
		h.release()
		t.Fatal("expected unpooled fallback for >4096 rows")
	}
	if len(plan.primaryEntries) != len(tooMany) {
		t.Fatalf("unexpected len %d", len(plan.primaryEntries))
	}
	h.release()

	// 2. > 256 KiB total key bytes -> unpooled fallback.
	bigKeys := make([]preparedBatchUpdate, 64)
	perKey := (nativeCRUDBatchedPlanMaxKeyBytes / 64) + 1
	for i := range bigKeys {
		id := bytes.Repeat([]byte{'a' + byte(i%26)}, perKey)
		bigKeys[i] = preparedBatchUpdate{itemIndex: i, documentID: id, document: []byte(`{"x":1}`)}
	}
	plan, h, err = buildNativeCRUDFinalPlanWithRootNamesPooled("w17", "", "", opts, nil, bigKeys, 0, 1)
	if err != nil {
		t.Fatalf("bigKeys build: %v", err)
	}
	if h.noIndex != nil || h.indexed != nil || h.batched != nil {
		h.release()
		t.Fatal("expected unpooled fallback for >256 KiB keys")
	}
	if len(plan.primaryEntries) != 64 {
		t.Fatalf("unexpected len %d", len(plan.primaryEntries))
	}
	h.release()

	// 3. > 16 roots -> unpooled fallback.
	small := w17MakeBatchUpdates(64, 8, false)
	_, h, err = buildNativeCRUDFinalPlanWithRootNamesPooled("w17", "", "", opts, nil, small, 0, nativeCRUDBatchedPlanMaxRoots+1)
	if err != nil {
		t.Fatalf("tooManyRoots build: %v", err)
	}
	if h.noIndex != nil || h.indexed != nil || h.batched != nil {
		h.release()
		t.Fatal("expected unpooled fallback for >16 roots")
	}
	h.release()

	// 4. persistIndexState && stateEntries > 4096 -> unpooled fallback.
	_, h, err = buildNativeCRUDFinalPlanWithRootNamesPooled("w17", "", "", opts, runtimes, small, nativeCRUDBatchedPlanMaxStateEntries+1, 3)
	if err != nil {
		t.Fatalf("tooManyStateEntries build: %v", err)
	}
	if h.noIndex != nil || h.indexed != nil || h.batched != nil {
		h.release()
		t.Fatal("expected unpooled fallback for >4096 index state entries")
	}
	h.release()

	// 5. Small row count with totalKeyBytes > 128 routes to batched class 0.
	mediumKeys := w17MakeBatchUpdates(4, 64, false)
	_, h, err = buildNativeCRUDFinalPlanWithRootNamesPooled("w17", "", "", opts, nil, mediumKeys, 0, 1)
	if err != nil {
		t.Fatalf("mediumKeys build: %v", err)
	}
	if h.batched == nil || h.batched.class != 0 {
		h.release()
		t.Fatalf("expected batched class 0 for 4x64B keys, got handle=%+v", h)
	}
	h.release()

	// 6. Unpooled buildNativeCRUDFinalPlanWithRootNames must never pool.
	u1, err := buildNativeCRUDFinalPlanWithRootNames("w17", "", "", opts, nil, small, 0, 1)
	if err != nil {
		t.Fatalf("unpooled #1: %v", err)
	}
	u2, err := buildNativeCRUDFinalPlanWithRootNames("w17", "", "", opts, nil, small, 0, 1)
	if err != nil {
		t.Fatalf("unpooled #2: %v", err)
	}
	if unsafe.SliceData(u1.primaryEntries) == unsafe.SliceData(u2.primaryEntries) {
		t.Fatal("unpooled buildNativeCRUDFinalPlanWithRootNames reused primaryEntries")
	}
}

func TestW17_CRUDPlanPool_IndexedAndTombstones(t *testing.T) {
	opts := collectionOptions{documentFormat: DocumentFormatJSON}
	runtimes := []indexRuntime{
		{
			def: indexDefinition{
				name:      "city",
				field:     "city",
				valueType: IndexValueString,
			},
			path:              []string{"city"},
			secondaryRootName: "w17_idx_city",
		},
	}

	for _, rows := range []int{64, 256} {
		changed := w17MakeBatchUpdates(rows, 16, true)
		for i := range changed {
			changed[i].indexStateChanged = true
			if changed[i].document == nil {
				// Delete: old value removed, new state empty.
				changed[i].oldState = orderedDocumentIndexState{[][]byte{[]byte("old")}}
				changed[i].newState = nil
			} else {
				changed[i].newState = orderedDocumentIndexState{[][]byte{[]byte("hnl")}}
			}
			changed[i].changedIndexes = 1
		}

		// Repeat across reused handles and alternate with non-indexed plans.
		for iter := 0; iter < 4; iter++ {
			plan, h, err := buildNativeCRUDFinalPlanWithRootNamesPooled("w17_idx", "", "", opts, runtimes, changed, rows, 3)
			if err != nil {
				t.Fatalf("rows=%d iter=%d build: %v", rows, iter, err)
			}
			if h.batched == nil {
				h.release()
				t.Fatalf("rows=%d iter=%d expected batched handle", rows, iter)
			}
			if len(plan.primaryEntries) != rows || len(plan.indexStateEntries) != rows {
				h.release()
				t.Fatalf("rows=%d iter=%d unexpected lens: primary=%d state=%d", rows, iter, len(plan.primaryEntries), len(plan.indexStateEntries))
			}
			for i := 0; i < rows; i++ {
				pe := plan.primaryEntries[i]
				if !bytes.Equal(pe.key, changed[i].documentID) {
					h.release()
					t.Fatalf("rows=%d iter=%d primary[%d] key mismatch", rows, iter, i)
				}
				if changed[i].document == nil {
					if pe.value != nil || pe.flags != node.FlagTombstone {
						h.release()
						t.Fatalf("rows=%d iter=%d primary[%d] expected tombstone, got val=%v flags=%v", rows, iter, i, pe.value, pe.flags)
					}
					if plan.indexStateEntries[i].flags != node.FlagTombstone || plan.indexStateEntries[i].value != nil {
						h.release()
						t.Fatalf("rows=%d iter=%d state[%d] expected tombstone", rows, iter, i)
					}
				} else {
					if !bytes.Equal(pe.value, changed[i].document) || pe.flags != node.FlagInline {
						h.release()
						t.Fatalf("rows=%d iter=%d primary[%d] unexpected insert entry", rows, iter, i)
					}
					if plan.indexStateEntries[i].flags != node.FlagInline || len(plan.indexStateEntries[i].value) == 0 {
						h.release()
						t.Fatalf("rows=%d iter=%d state[%d] expected inline state", rows, iter, i)
					}
				}
			}
			h.release()

			// Interleave a non-indexed batch to verify no stale indexStateEntries leak.
			plain, ph, err := buildNativeCRUDFinalPlanWithRootNamesPooled("w17_plain", "", "", opts, nil, changed, 0, 1)
			if err != nil {
				t.Fatalf("rows=%d iter=%d plain build: %v", rows, iter, err)
			}
			if len(plain.indexStateEntries) != 0 || len(plain.rootNames) != 1 || len(plain.secondaryRootPlans) != 0 {
				ph.release()
				t.Fatalf("rows=%d iter=%d leaked indexed state into plain plan: state=%d roots=%d sec=%d",
					rows, iter, len(plain.indexStateEntries), len(plain.rootNames), len(plain.secondaryRootPlans))
			}
			ph.release()
		}
	}
}

func TestW17_CRUDPlanPool_ConcurrentStress(t *testing.T) {
	opts := collectionOptions{documentFormat: DocumentFormatJSON}
	runtimes := []indexRuntime{
		{
			def: indexDefinition{
				name:      "city",
				field:     "city",
				valueType: IndexValueString,
			},
			path:              []string{"city"},
			secondaryRootName: "w17_idx_city",
		},
	}
	sizes := []int{64, 256, 1024, 4096}
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 16; i++ {
				rows := sizes[(gid+i)%len(sizes)]
				changed := w17MakeBatchUpdates(rows, 16, i%2 == 1)
				var rt []indexRuntime
				stateEntries := 0
				roots := 1
				if (gid+i)%3 == 0 {
					rt = runtimes
					stateEntries = rows
					roots = 3
					for j := range changed {
						changed[j].indexStateChanged = true
						if changed[j].document == nil {
							changed[j].oldState = orderedDocumentIndexState{[][]byte{[]byte("old")}}
						} else {
							changed[j].newState = orderedDocumentIndexState{[][]byte{[]byte("hnl")}}
						}
						changed[j].changedIndexes = 1
					}
				}
				plan, h, err := buildNativeCRUDFinalPlanWithRootNamesPooled("w17_conc", "collections/w17_conc/data", "collections/w17_conc/index_state", opts, rt, changed, stateEntries, roots)
				if err != nil {
					errCh <- err
					return
				}
				if len(plan.primaryEntries) != rows || (rt != nil && len(plan.indexStateEntries) != rows) || (rt == nil && len(plan.indexStateEntries) != 0) {
					h.release()
					errCh <- fmt.Errorf("gid=%d i=%d rows=%d mismatch: primary=%d state=%d", gid, i, rows, len(plan.primaryEntries), len(plan.indexStateEntries))
					return
				}
				if changed[0].document == nil && plan.primaryEntries[0].flags != node.FlagTombstone {
					h.release()
					errCh <- fmt.Errorf("gid=%d i=%d missing tombstone", gid, i)
					return
				}
				if changed[0].document != nil && !bytes.Equal(plan.primaryEntries[0].key, changed[0].documentID) {
					h.release()
					errCh <- fmt.Errorf("gid=%d i=%d key mismatch", gid, i)
					return
				}
				h.release()
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func BenchmarkW17_CRUDFinalPlan(b *testing.B) {
	opts := collectionOptions{documentFormat: DocumentFormatJSON}
	for _, rows := range []int{64, 256, 1024, 4096} {
		changed := w17MakeBatchUpdates(rows, 16, false)
		b.Run(fmt.Sprintf("Pooled/rows_%d", rows), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				plan, h, err := buildNativeCRUDFinalPlanWithRootNamesPooled("w17_bench", "collections/w17_bench/data", "collections/w17_bench/index_state", opts, nil, changed, 0, 1)
				if err != nil {
					b.Fatal(err)
				}
				if len(plan.primaryEntries) != rows {
					b.Fatalf("unexpected len %d", len(plan.primaryEntries))
				}
				h.release()
			}
		})
		b.Run(fmt.Sprintf("Unpooled/rows_%d", rows), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				plan, err := buildNativeCRUDFinalPlanWithRootNames("w17_bench", "collections/w17_bench/data", "collections/w17_bench/index_state", opts, nil, changed, 0, 1)
				if err != nil {
					b.Fatal(err)
				}
				if len(plan.primaryEntries) != rows {
					b.Fatalf("unexpected len %d", len(plan.primaryEntries))
				}
			}
		})
	}
}
