package db

import (
	"fmt"
	"path/filepath"
	"runtime"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/pager"
)

type benchVacuumResetPageAlloc struct {
	next  uint64
	limit uint64
}

func (a *benchVacuumResetPageAlloc) Alloc(_ uint64) (uint64, error) {
	if a.next >= a.limit {
		return 0, fmt.Errorf("bench allocator exhausted at %d (limit %d)", a.next, a.limit)
	}
	id := a.next
	a.next++
	return id, nil
}

func runVacuumInternalTreeBuilderBench(b *testing.B, acrossGC bool) {
	dir := b.TempDir()
	p, err := pager.Open(filepath.Join(dir, "bench_vacuum_internal.db"), 4<<20)
	if err != nil {
		b.Fatalf("pager.Open: %v", err)
	}
	defer p.Close()

	const (
		maxPages  = 512
		numLeaves = 2000
	)
	if _, err := p.Alloc(maxPages); err != nil {
		b.Fatalf("p.Alloc: %v", err)
	}

	keys := make([][]byte, numLeaves)
	refs := make([]page.ChildRef, numLeaves)
	for i := 0; i < numLeaves; i++ {
		keys[i] = fmt.Appendf(nil, "collections/bench/root/leaf/%06d", i)
		refs[i] = page.LeafLogChildRef(page.LeafLogPtr{
			FileID:           1,
			Offset:           uint64(i+1) * 4096,
			RecordLengthHint: 4096,
		})
	}

	buildOnce := func() uint64 {
		alloc := benchVacuumResetPageAlloc{next: 1, limit: maxPages}
		builder, err := newVacuumInternalTreeBuilderWithOptions(p, &alloc, false, true, true)
		if err != nil {
			b.Fatalf("newVacuumInternalTreeBuilderWithOptions: %v", err)
		}
		for i := 0; i < numLeaves; i++ {
			if err := builder.append(keys[i], refs[i]); err != nil {
				b.Fatalf("append(%d): %v", i, err)
			}
		}
		rootID, err := builder.finish()
		if err != nil || rootID == 0 {
			b.Fatalf("finish: rootID=%d err=%v", rootID, err)
		}
		return rootID
	}

	// Warm once so pager and pool state are initialized before measuring.
	if rootID := buildOnce(); rootID == 0 {
		b.Fatal("warmup rootID == 0")
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if acrossGC {
			b.StopTimer()
			runtime.GC()
			runtime.GC()
			b.StartTimer()
		}
		if rootID := buildOnce(); rootID == 0 {
			b.Fatal("rootID == 0")
		}
	}
}

// BenchmarkVacuumInternalTreeBuilder_MultiLevel measures steady-state
// multi-level internal tree construction during online vacuum. It references
// only pre-existing package symbols so it overlays cleanly onto base commits
// for alternating A/B comparisons.
func BenchmarkVacuumInternalTreeBuilder_MultiLevel(b *testing.B) {
	runVacuumInternalTreeBuilderBench(b, false)
}

// BenchmarkVacuumInternalTreeBuilder_MultiLevel_AcrossGC models periodic
// vacuum runs separated by GC cycles (double runtime.GC() clears sync.Pool
// primary and victim caches before each iteration).
func BenchmarkVacuumInternalTreeBuilder_MultiLevel_AcrossGC(b *testing.B) {
	runVacuumInternalTreeBuilderBench(b, true)
}
