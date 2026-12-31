package db

import (
	"fmt"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/pager"
)

func buildDiffOuterLeafPtrPoolFixture(tb testing.TB, numPairs, h1PerPair, entriesPerH1 int) (*pager.Pager, [][2]uint64, []uint64, map[page.LeafLogPtr]int, map[page.LeafLogPtr]int) {
	tb.Helper()
	dir := tb.TempDir()
	p, err := pager.Open(filepath.Join(dir, "diff_pool.db"), 4<<20)
	if err != nil {
		tb.Fatalf("pager.Open: %v", err)
	}
	pagesPerPair := h1PerPair*3 + 2
	if _, err := p.Alloc(1 + numPairs*pagesPerPair); err != nil {
		_ = p.Close()
		tb.Fatalf("p.Alloc: %v", err)
	}

	pairs := make([][2]uint64, numPairs)
	allocated := make([]uint64, 0, numPairs*(h1PerPair+1))
	wantAdded := make(map[page.LeafLogPtr]int, numPairs*h1PerPair*entriesPerH1)
	wantRetired := make(map[page.LeafLogPtr]int, numPairs*h1PerPair*entriesPerH1)
	nextPID := uint64(1)
	for pairIdx := 0; pairIdx < numPairs; pairIdx++ {
		oldChildren := make([]uint64, 0, h1PerPair*2)
		newChildren := make([]uint64, 0, h1PerPair*2)
		for h := 0; h < h1PerPair; h++ {
			keptPID := nextPID
			nextPID++
			oldPID := nextPID
			nextPID++
			newPID := nextPID
			nextPID++
			baseOff := uint64(pairIdx*h1PerPair+h) * uint64(entriesPerH1) * 4096
			w24BuildInternalLeafPage(tb, p, keptPID, "kept", entriesPerH1, 8, 10, baseOff)
			w24BuildInternalLeafPage(tb, p, oldPID, "old", entriesPerH1, 8, 11, baseOff)
			w24BuildInternalLeafPage(tb, p, newPID, "new", entriesPerH1, 8, 21, baseOff)
			oldChildren = append(oldChildren, keptPID, oldPID)
			newChildren = append(newChildren, keptPID, newPID)
			allocated = append(allocated, newPID)
			for i := 0; i < entriesPerH1; i++ {
				off := baseOff + uint64(i)*4096
				wantAdded[page.LeafLogPtr{FileID: 21, Offset: off, RecordLengthHint: 4096}]++
				wantRetired[page.LeafLogPtr{FileID: 11, Offset: off, RecordLengthHint: 4096}]++
			}
		}
		oldRoot := nextPID
		nextPID++
		newRoot := nextPID
		nextPID++
		w24BuildInternalChildPage(tb, p, oldRoot, "root", 4, oldChildren)
		w24BuildInternalChildPage(tb, p, newRoot, "root", 4, newChildren)
		pairs[pairIdx] = [2]uint64{oldRoot, newRoot}
		allocated = append(allocated, newRoot)
	}
	return p, pairs, allocated, wantAdded, wantRetired
}

func assertDiffOuterLeafPtrExactParity(t *testing.T, added, retired []page.LeafLogPtr, exact bool, wantAdded, wantRetired map[page.LeafLogPtr]int) {
	t.Helper()
	if !exact {
		t.Fatal("expected exact=true")
	}
	gotAdded := w24PtrCounts(added)
	gotRetired := w24PtrCounts(retired)
	if len(gotAdded) != len(wantAdded) {
		t.Fatalf("added len=%d want %d", len(gotAdded), len(wantAdded))
	}
	for ptr, cnt := range wantAdded {
		if gotAdded[ptr] != cnt {
			t.Fatalf("added[%+v]=%d want %d", ptr, gotAdded[ptr], cnt)
		}
	}
	if len(gotRetired) != len(wantRetired) {
		t.Fatalf("retired len=%d want %d", len(gotRetired), len(wantRetired))
	}
	for ptr, cnt := range wantRetired {
		if gotRetired[ptr] != cnt {
			t.Fatalf("retired[%+v]=%d want %d", ptr, gotRetired[ptr], cnt)
		}
	}
}

func TestDiffOuterLeafPtrPool_SurvivesDoubleGC(t *testing.T) {
	diffOuterLeafPtrCountsPool.drain()
	diffOuterLeafPtrPageSetPool.drain()
	defer diffOuterLeafPtrCountsPool.drain()
	defer diffOuterLeafPtrPageSetPool.drain()

	p, pairs, allocated, wantAdded, wantRetired := buildDiffOuterLeafPtrPoolFixture(t, 2, 4, 40)
	defer p.Close()

	added, retired, exact, err := diffOuterLeafPtrsForPackRoots(p, pairs, allocated, nil, 0)
	if err != nil {
		t.Fatalf("initial diffOuterLeafPtrsForPackRoots: %v", err)
	}
	assertDiffOuterLeafPtrExactParity(t, added, retired, exact, wantAdded, wantRetired)

	// Two full GC cycles clear sync.Pool's primary and victim caches; strong
	// bounded freelists must retain warm maps across both cycles.
	runtime.GC()
	runtime.GC()

	cCount, cEntries := diffOuterLeafPtrCountsPool.stats()
	if cCount != 1 || cEntries < len(wantAdded)+len(wantRetired) {
		t.Fatalf("counts freelist after double GC: count=%d entries=%d want count=1 entries>=%d",
			cCount, cEntries, len(wantAdded)+len(wantRetired))
	}
	// allocSet + seenOldRoots + keptBoundaries + visitedNew + visitedOld = 5 maps.
	pCount, pEntries := diffOuterLeafPtrPageSetPool.stats()
	if pCount != 5 || pEntries < 5*diffOuterLeafPtrPageSetMinPrealloc {
		t.Fatalf("pageSet freelist after double GC: count=%d entries=%d want count=5 entries>=%d",
			pCount, pEntries, 5*diffOuterLeafPtrPageSetMinPrealloc)
	}

	// Subsequent calls across additional double-GC boundaries must reuse the
	// pooled maps with exact parity and zero stale entries.
	for iter := 0; iter < 3; iter++ {
		added2, retired2, exact2, err := diffOuterLeafPtrsForPackRoots(p, pairs, allocated, nil, 0)
		if err != nil {
			t.Fatalf("iter %d: diffOuterLeafPtrsForPackRoots: %v", iter, err)
		}
		assertDiffOuterLeafPtrExactParity(t, added2, retired2, exact2, wantAdded, wantRetired)
		runtime.GC()
		runtime.GC()
		gotC, _ := diffOuterLeafPtrCountsPool.stats()
		gotP, _ := diffOuterLeafPtrPageSetPool.stats()
		if gotC != 1 || gotP != 5 {
			t.Fatalf("iter %d after double GC: counts=%d pageSet=%d want 1, 5", iter, gotC, gotP)
		}
	}
}

func TestDiffOuterLeafPtrPool_EmptyOversizedAndLargeHintBypass(t *testing.T) {
	diffOuterLeafPtrCountsPool.drain()
	diffOuterLeafPtrPageSetPool.drain()
	defer diffOuterLeafPtrCountsPool.drain()
	defer diffOuterLeafPtrPageSetPool.drain()

	// Reject nil, hw<=0 empty shells, and oversized (> MaxPooledLen) maps.
	if diffOuterLeafPtrCountsPool.release(nil, 64, 0, 0) {
		t.Fatal("counts pool accepted nil map")
	}
	if diffOuterLeafPtrCountsPool.release(make(map[page.LeafLogPtr]int), 0, 0, 0) {
		t.Fatal("counts pool accepted hw<=0 empty map")
	}
	oversizedCounts := map[page.LeafLogPtr]int{{FileID: 1, Offset: 4096}: 1}
	if diffOuterLeafPtrCountsPool.release(oversizedCounts, diffOuterLeafPtrCountsMaxPooledLen+1, 1, 0) {
		t.Fatal("counts pool accepted oversized map")
	}
	if len(oversizedCounts) != 1 {
		t.Fatalf("oversized counts map was cleared before rejection: len=%d", len(oversizedCounts))
	}

	if diffOuterLeafPtrPageSetPool.release(nil, 32, 0, 0) {
		t.Fatal("pageSet pool accepted nil map")
	}
	if diffOuterLeafPtrPageSetPool.release(make(map[uint64]struct{}), 0, 0, 0) {
		t.Fatal("pageSet pool accepted hw<=0 empty map")
	}
	oversizedPageSet := map[uint64]struct{}{42: {}}
	if diffOuterLeafPtrPageSetPool.release(oversizedPageSet, diffOuterLeafPtrPageSetMaxPooledLen+1, 1, 0) {
		t.Fatal("pageSet pool accepted oversized map")
	}
	if len(oversizedPageSet) != 1 {
		t.Fatalf("oversized pageSet map was cleared before rejection: len=%d", len(oversizedPageSet))
	}

	// Large-hint bypass (> MaxPooledLen) must leave warm pooled maps untouched.
	warmC, warmCHW, warmCU := diffOuterLeafPtrCountsPool.acquire(128)
	if !diffOuterLeafPtrCountsPool.release(warmC, warmCHW, 128, warmCU) {
		t.Fatal("expected warm counts map to be pooled")
	}
	bigC, bigCHW, bigCU := diffOuterLeafPtrCountsPool.acquire(diffOuterLeafPtrCountsMaxPooledLen + 10)
	if bigC == nil || bigCHW != diffOuterLeafPtrCountsMaxPooledLen+10 || bigCU != 0 {
		t.Fatalf("large-hint counts acquire=(nil=%v, hw=%d, u=%d)", bigC == nil, bigCHW, bigCU)
	}
	if count, entries := diffOuterLeafPtrCountsPool.stats(); count != 1 || entries != 128 {
		t.Fatalf("large-hint bypass disturbed counts pool: count=%d entries=%d want 1, 128", count, entries)
	}
	if diffOuterLeafPtrCountsPool.release(bigC, bigCHW, 1, bigCU) {
		t.Fatal("large-hint bypassed counts map should not be pooled on release")
	}

	warmP, warmPHW, warmPU := diffOuterLeafPtrPageSetPool.acquire(64)
	if !diffOuterLeafPtrPageSetPool.release(warmP, warmPHW, 64, warmPU) {
		t.Fatal("expected warm pageSet map to be pooled")
	}
	bigP, bigPHW, bigPU := diffOuterLeafPtrPageSetPool.acquire(diffOuterLeafPtrPageSetMaxPooledLen + 10)
	if bigP == nil || bigPHW != diffOuterLeafPtrPageSetMaxPooledLen+10 || bigPU != 0 {
		t.Fatalf("large-hint pageSet acquire=(nil=%v, hw=%d, u=%d)", bigP == nil, bigPHW, bigPU)
	}
	if count, entries := diffOuterLeafPtrPageSetPool.stats(); count != 1 || entries != 64 {
		t.Fatalf("large-hint bypass disturbed pageSet pool: count=%d entries=%d want 1, 64", count, entries)
	}
	if diffOuterLeafPtrPageSetPool.release(bigP, bigPHW, 1, bigPU) {
		t.Fatal("large-hint bypassed pageSet map should not be pooled on release")
	}

	// Heuristic countsHint (len(allocatedPages)*64) must remain clamped to
	// diffOuterLeafPtrCountsMaxPooledLen so >1024 allocatedPages with a small
	// actual diff still reuses the warm counts pool entry instead of bypassing.
	diffOuterLeafPtrCountsPool.drain()
	diffOuterLeafPtrPageSetPool.drain()
	p, pairs, allocated, wantAdded, wantRetired := buildDiffOuterLeafPtrPoolFixture(t, 1, 2, 20)
	defer p.Close()

	// Seed a warm counts map with highWater=64 (smaller than the 80 unique
	// pointers produced by this diff). Reusing it updates its pooled highWater
	// from 64 to 80, proving countsHint did not bypass the pool.
	seededCounts := make(map[page.LeafLogPtr]int, diffOuterLeafPtrCountsMinPrealloc)
	if !diffOuterLeafPtrCountsPool.release(seededCounts, diffOuterLeafPtrCountsMinPrealloc, diffOuterLeafPtrCountsMinPrealloc, 0) {
		t.Fatal("expected seeded counts map to be pooled")
	}

	// Pad allocatedPages to > 1024 entries (1100*64 = 70400 > 65536).
	paddedAlloc := make([]uint64, len(allocated), 1100)
	copy(paddedAlloc, allocated)
	for pid := uint64(100_000); len(paddedAlloc) < 1100; pid++ {
		paddedAlloc = append(paddedAlloc, pid)
	}
	added, retired, exact, err := diffOuterLeafPtrsForPackRoots(p, pairs, paddedAlloc, nil, 0)
	if err != nil {
		t.Fatalf("diffOuterLeafPtrsForPackRoots with >1024 allocatedPages: %v", err)
	}
	assertDiffOuterLeafPtrExactParity(t, added, retired, exact, wantAdded, wantRetired)
	wantEntries := len(wantAdded) + len(wantRetired)
	if wantEntries <= diffOuterLeafPtrCountsMinPrealloc {
		t.Fatalf("fixture invariant: wantEntries=%d must exceed %d", wantEntries, diffOuterLeafPtrCountsMinPrealloc)
	}
	if count, entries := diffOuterLeafPtrCountsPool.stats(); count != 1 || entries != wantEntries {
		t.Fatalf("counts pool after >1024 allocatedPages: count=%d entries=%d want 1, %d (reused warm map)", count, entries, wantEntries)
	}
}

func TestDiffOuterLeafPtrPool_FIFOEvictionBounds(t *testing.T) {
	diffOuterLeafPtrCountsPool.drain()
	diffOuterLeafPtrPageSetPool.drain()
	defer diffOuterLeafPtrCountsPool.drain()
	defer diffOuterLeafPtrPageSetPool.drain()

	// 1. MaxMaps FIFO eviction on counts pool (MaxMaps=16).
	for i := 1; i <= diffOuterLeafPtrCountsMaxMaps+4; i++ {
		hw := 100 + i // unique highWater to verify oldest entries evicted first
		m := make(map[page.LeafLogPtr]int, hw)
		if !diffOuterLeafPtrCountsPool.release(m, hw, hw, 0) {
			t.Fatalf("counts release %d failed", i)
		}
		count, entries := diffOuterLeafPtrCountsPool.stats()
		if count > diffOuterLeafPtrCountsMaxMaps || entries > diffOuterLeafPtrCountsMaxTotalEntries {
			t.Fatalf("step %d exceeded bounds: count=%d entries=%d", i, count, entries)
		}
	}
	count, _ := diffOuterLeafPtrCountsPool.stats()
	if count != diffOuterLeafPtrCountsMaxMaps {
		t.Fatalf("counts pool len=%d want %d", count, diffOuterLeafPtrCountsMaxMaps)
	}
	// Pop all in LIFO order: should observe newest 16 (hw = 120 down to 105),
	// proving oldest 4 (101..104) were FIFO-evicted and slice tail compacted cleanly.
	for wantHW := 100 + diffOuterLeafPtrCountsMaxMaps + 4; wantHW > 104; wantHW-- {
		_, gotHW, _ := diffOuterLeafPtrCountsPool.acquire(64)
		if gotHW != wantHW {
			t.Fatalf("counts LIFO pop hw=%d want %d", gotHW, wantHW)
		}
	}
	if c, e := diffOuterLeafPtrCountsPool.stats(); c != 0 || e != 0 {
		t.Fatalf("after draining pops: count=%d entries=%d want 0, 0", c, e)
	}

	// 2. MaxTotalEntries FIFO eviction on counts pool (MaxTotalEntries=131072 = 2*65536).
	for i := 0; i < 3; i++ {
		hw := diffOuterLeafPtrCountsMaxPooledLen - i // 65536, 65535, 65534
		m := make(map[page.LeafLogPtr]int, 64)
		if !diffOuterLeafPtrCountsPool.release(m, hw, hw, 0) {
			t.Fatalf("counts entry-cap release %d failed", i)
		}
	}
	c, e := diffOuterLeafPtrCountsPool.stats()
	if c != 2 || e != (diffOuterLeafPtrCountsMaxPooledLen-1)+(diffOuterLeafPtrCountsMaxPooledLen-2) {
		t.Fatalf("counts MaxTotalEntries FIFO stats=(%d,%d) want (2,%d)",
			c, e, (diffOuterLeafPtrCountsMaxPooledLen-1)+(diffOuterLeafPtrCountsMaxPooledLen-2))
	}

	// 3. MaxMaps & MaxTotalEntries FIFO eviction on pageSet pool (MaxMaps=64, MaxTotalEntries=131072 = 8*16384).
	for i := 1; i <= diffOuterLeafPtrPageSetMaxMaps+5; i++ {
		hw := 100 + i
		m := make(map[uint64]struct{}, 32)
		if !diffOuterLeafPtrPageSetPool.release(m, hw, hw, 0) {
			t.Fatalf("pageSet release %d failed", i)
		}
	}
	pCount, pEntries := diffOuterLeafPtrPageSetPool.stats()
	if pCount != diffOuterLeafPtrPageSetMaxMaps || pEntries > diffOuterLeafPtrPageSetMaxTotalEntries {
		t.Fatalf("pageSet MaxMaps stats=(%d,%d) want count=%d entries<=%d",
			pCount, pEntries, diffOuterLeafPtrPageSetMaxMaps, diffOuterLeafPtrPageSetMaxTotalEntries)
	}
	diffOuterLeafPtrPageSetPool.drain()

	for i := 0; i < 10; i++ {
		hw := diffOuterLeafPtrPageSetMaxPooledLen - i
		m := make(map[uint64]struct{}, 32)
		if !diffOuterLeafPtrPageSetPool.release(m, hw, hw, 0) {
			t.Fatalf("pageSet entry-cap release %d failed", i)
		}
		cnt, tot := diffOuterLeafPtrPageSetPool.stats()
		if cnt > diffOuterLeafPtrPageSetMaxMaps || tot > diffOuterLeafPtrPageSetMaxTotalEntries {
			t.Fatalf("pageSet entry-cap step %d out of bounds: count=%d entries=%d", i, cnt, tot)
		}
	}
	if cnt, _ := diffOuterLeafPtrPageSetPool.stats(); cnt != 8 {
		t.Fatalf("pageSet MaxTotalEntries count=%d want 8", cnt)
	}
}

func TestDiffOuterLeafPtrPool_FourRunUnderuseHysteresis(t *testing.T) {
	diffOuterLeafPtrCountsPool.drain()
	diffOuterLeafPtrPageSetPool.drain()
	defer diffOuterLeafPtrCountsPool.drain()
	defer diffOuterLeafPtrPageSetPool.drain()

	const largeHW = 2048

	// Test counts pool: 1..3 consecutive underused runs keep map; a large run
	// resets streak to 0; 4 consecutive underused runs drop it BEFORE clear(m).
	m := make(map[page.LeafLogPtr]int, largeHW)
	if !diffOuterLeafPtrCountsPool.release(m, largeHW, largeHW, 0) {
		t.Fatal("initial large counts release failed")
	}
	for run := 1; run <= 3; run++ {
		gm, ghw, gu := diffOuterLeafPtrCountsPool.acquire(64)
		if ghw != largeHW || gu != run-1 {
			t.Fatalf("counts run %d acquire hw=%d underuse=%d want %d, %d", run, ghw, gu, largeHW, run-1)
		}
		gm[page.LeafLogPtr{FileID: 1, Offset: uint64(run) * 4096}] = 1
		if !diffOuterLeafPtrCountsPool.release(gm, ghw, len(gm), gu) {
			t.Fatalf("counts underuse run %d should still be retained", run)
		}
	}
	// Adequately utilized run (peak*4 >= hw) resets streak to 0.
	gm, ghw, gu := diffOuterLeafPtrCountsPool.acquire(64)
	if gu != 3 {
		t.Fatalf("counts before reset acquire underuse=%d want 3", gu)
	}
	if !diffOuterLeafPtrCountsPool.release(gm, ghw, largeHW/4, gu) {
		t.Fatal("counts utilized run should be retained")
	}
	_, _, guAfterReset := diffOuterLeafPtrCountsPool.acquire(64)
	if guAfterReset != 0 {
		t.Fatalf("counts utilized run did not reset underuse streak: got %d want 0", guAfterReset)
	}
	if !diffOuterLeafPtrCountsPool.release(gm, ghw, largeHW, 0) {
		t.Fatal("counts re-seed failed")
	}
	// Now 4 consecutive underused runs: runs 1..3 keep, run 4 drops BEFORE clear(m).
	for run := 1; run <= diffOuterLeafPtrUnderuseStreak; run++ {
		cm, chw, cu := diffOuterLeafPtrCountsPool.acquire(64)
		for i := 0; i < 5; i++ {
			cm[page.LeafLogPtr{FileID: 2, Offset: uint64(i) * 4096}] = 1
		}
		kept := diffOuterLeafPtrCountsPool.release(cm, chw, len(cm), cu)
		if run < diffOuterLeafPtrUnderuseStreak && !kept {
			t.Fatalf("counts run %d dropped early", run)
		}
		if run == diffOuterLeafPtrUnderuseStreak {
			if kept {
				t.Fatal("counts 4th consecutive underused run should drop map")
			}
			if len(cm) != 5 {
				t.Fatalf("counts 4th underused run cleared map before drop: len=%d want 5", len(cm))
			}
		}
	}
	if c, e := diffOuterLeafPtrCountsPool.stats(); c != 0 || e != 0 {
		t.Fatalf("counts pool not empty after 4th underuse drop: count=%d entries=%d", c, e)
	}

	// Mirror verification on pageSet pool.
	pm := make(map[uint64]struct{}, largeHW)
	if !diffOuterLeafPtrPageSetPool.release(pm, largeHW, largeHW, 0) {
		t.Fatal("initial large pageSet release failed")
	}
	for run := 1; run <= diffOuterLeafPtrUnderuseStreak; run++ {
		qm, qhw, qu := diffOuterLeafPtrPageSetPool.acquire(32)
		if qhw != largeHW || qu != run-1 {
			t.Fatalf("pageSet run %d acquire hw=%d underuse=%d want %d, %d", run, qhw, qu, largeHW, run-1)
		}
		for i := uint64(1); i <= 3; i++ {
			qm[i] = struct{}{}
		}
		kept := diffOuterLeafPtrPageSetPool.release(qm, qhw, len(qm), qu)
		if run < diffOuterLeafPtrUnderuseStreak && !kept {
			t.Fatalf("pageSet run %d dropped early", run)
		}
		if run == diffOuterLeafPtrUnderuseStreak {
			if kept {
				t.Fatal("pageSet 4th consecutive underused run should drop map")
			}
			if len(qm) != 3 {
				t.Fatalf("pageSet 4th underused run cleared map before drop: len=%d want 3", len(qm))
			}
		}
	}
	if c, e := diffOuterLeafPtrPageSetPool.stats(); c != 0 || e != 0 {
		t.Fatalf("pageSet pool not empty after 4th underuse drop: count=%d entries=%d", c, e)
	}
}

func TestDiffOuterLeafPtrPool_ConcurrentRaceStress(t *testing.T) {
	diffOuterLeafPtrCountsPool.drain()
	diffOuterLeafPtrPageSetPool.drain()
	defer diffOuterLeafPtrCountsPool.drain()
	defer diffOuterLeafPtrPageSetPool.drain()

	p, pairs, allocated, wantAdded, wantRetired := buildDiffOuterLeafPtrPoolFixture(t, 2, 4, 30)
	defer p.Close()

	const workers = 8
	const loops = 8
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for l := 0; l < loops; l++ {
				added, retired, exact, err := diffOuterLeafPtrsForPackRoots(p, pairs, allocated, nil, 0)
				if err != nil {
					errCh <- err
					return
				}
				if !exact || len(added) != len(wantAdded) || len(retired) != len(wantRetired) {
					errCh <- fmt.Errorf("worker %d loop %d: exact=%v added=%d/%d retired=%d/%d",
						id, l, exact, len(added), len(wantAdded), len(retired), len(wantRetired))
					return
				}
				gotAdded := w24PtrCounts(added)
				gotRetired := w24PtrCounts(retired)
				for ptr, cnt := range wantAdded {
					if gotAdded[ptr] != cnt {
						errCh <- fmt.Errorf("worker %d loop %d: added[%+v]=%d want %d", id, l, ptr, gotAdded[ptr], cnt)
						return
					}
				}
				for ptr, cnt := range wantRetired {
					if gotRetired[ptr] != cnt {
						errCh <- fmt.Errorf("worker %d loop %d: retired[%+v]=%d want %d", id, l, ptr, gotRetired[ptr], cnt)
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent diffOuterLeafPtrsForPackRoots failed: %v", err)
	}

	cCount, cEntries := diffOuterLeafPtrCountsPool.stats()
	if cCount <= 0 || cCount > diffOuterLeafPtrCountsMaxMaps || cEntries > diffOuterLeafPtrCountsMaxTotalEntries {
		t.Fatalf("counts pool out of bounds: count=%d entries=%d", cCount, cEntries)
	}
	pCount, pEntries := diffOuterLeafPtrPageSetPool.stats()
	if pCount <= 0 || pCount > diffOuterLeafPtrPageSetMaxMaps || pEntries > diffOuterLeafPtrPageSetMaxTotalEntries {
		t.Fatalf("pageSet pool out of bounds: count=%d entries=%d", pCount, pEntries)
	}
}
