package db

import (
	"path/filepath"
	"runtime"
	"testing"

	"treedb.dev/internal/pager"
)

// BenchmarkW24DiffOuterLeafPtrs_AcrossGC models periodic production pack
// rewrites separated by GC cycles (double runtime.GC() flushes sync.Pool's
// primary and victim caches before each iteration). It references only
// pre-existing package symbols so it overlays cleanly onto base commits for
// alternating A/B comparisons.
func BenchmarkW24DiffOuterLeafPtrs_AcrossGC(b *testing.B) {
	dir := b.TempDir()
	p, err := pager.Open(filepath.Join(dir, "bench_diff_gc.db"), 4<<20)
	if err != nil {
		b.Fatalf("pager.Open: %v", err)
	}
	defer p.Close()

	const (
		numPairs       = 4
		h1PerPair      = 8
		entriesPerH1   = 100
		pagesPerPair   = h1PerPair*3 + 2 // kept + old + new + oldRoot + newRoot
		totalAllocPage = 1 + numPairs*pagesPerPair
	)
	if _, err := p.Alloc(totalAllocPage); err != nil {
		b.Fatalf("p.Alloc: %v", err)
	}

	pairs := make([][2]uint64, numPairs)
	allocated := make([]uint64, 0, numPairs*(h1PerPair+1))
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
			baseOff := uint64(pairIdx*h1PerPair+h) * entriesPerH1 * 4096
			w24BuildInternalLeafPage(b, p, keptPID, "kept", entriesPerH1, 8, 10, baseOff)
			w24BuildInternalLeafPage(b, p, oldPID, "old", entriesPerH1, 8, 11, baseOff)
			w24BuildInternalLeafPage(b, p, newPID, "new", entriesPerH1, 8, 21, baseOff)
			oldChildren = append(oldChildren, keptPID, oldPID)
			newChildren = append(newChildren, keptPID, newPID)
			allocated = append(allocated, newPID)
		}
		oldRoot := nextPID
		nextPID++
		newRoot := nextPID
		nextPID++
		w24BuildInternalChildPage(b, p, oldRoot, "root", 4, oldChildren)
		w24BuildInternalChildPage(b, p, newRoot, "root", 4, newChildren)
		pairs[pairIdx] = [2]uint64{oldRoot, newRoot}
		allocated = append(allocated, newRoot)
	}

	// Warm once so both pools and pager caches are initialized before measuring.
	if added, retired, exact, err := diffOuterLeafPtrsForPackRoots(p, pairs, allocated, nil, 0); err != nil || !exact || len(added) == 0 || len(retired) == 0 {
		b.Fatalf("warmup diffOuterLeafPtrsForPackRoots: added=%d retired=%d exact=%v err=%v", len(added), len(retired), exact, err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		runtime.GC()
		runtime.GC()
		b.StartTimer()
		added, retired, exact, err := diffOuterLeafPtrsForPackRoots(p, pairs, allocated, nil, 0)
		if err != nil || !exact || len(added) == 0 || len(retired) == 0 {
			b.Fatalf("diffOuterLeafPtrsForPackRoots: added=%d retired=%d exact=%v err=%v", len(added), len(retired), exact, err)
		}
	}
}
