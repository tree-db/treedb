package typedcolumn

import (
	"math/rand"
	"testing"

	"treedb.dev/internal/ordinalset"
)

func TestPartRowSelectionCompositionAndNonAliasingProjectBlock(t *testing.T) {
	const totalRows = 150_000
	var ba, bb ordinalset.Builder
	// Block 0 [0, 8192): empty
	// Block 1 [8192, 16384): all
	ba.AddRange(8192, 16384)
	bb.AddRange(8192, 16384)
	// Block 2 [16384, 24576): single contiguous range [100, 500)
	ba.AddRange(16384+100, 16384+500)
	bb.AddRange(16384+50, 16384+600)
	// Block 3 [24576, 32768): sparse (10 non-contiguous rows)
	for i := 0; i < 10; i++ {
		off := uint64(i * 500)
		ba.Add(24576 + off)
		bb.Add(24576 + off)
	}
	// Block 4 [65536, 73728): dense irregular across 64K container boundary
	for i := uint64(0); i < 4096; i++ {
		ba.Add(65536 + i*2)
		bb.Add(65536 + i*2)
	}
	// Block 5 [131072, 139264): sparse with different rows from Block 3
	for i := 0; i < 10; i++ {
		off := uint64(i*500 + 7)
		ba.Add(131072 + off)
		bb.Add(131072 + off)
	}

	sa, err := ba.Build()
	if err != nil {
		t.Fatalf("build sa: %v", err)
	}
	defer ordinalset.ReleaseSet(sa)
	sb, err := bb.Build()
	if err != nil {
		t.Fatalf("build sb: %v", err)
	}
	defer ordinalset.ReleaseSet(sb)

	pa, err := NewPartRowSelectionFromSet(totalRows, sa)
	if err != nil {
		t.Fatalf("NewPartRowSelectionFromSet a: %v", err)
	}
	defer pa.Release()
	pb, err := NewPartRowSelectionFromSet(totalRows, sb)
	if err != nil {
		t.Fatalf("NewPartRowSelectionFromSet b: %v", err)
	}
	defer pb.Release()

	andSel, err := AndPartRowSelections(pa, pb)
	if err != nil {
		t.Fatalf("AndPartRowSelections: %v", err)
	}
	defer andSel.Release()

	// Out-of-range checks
	if _, err := andSel.HasAnyInBlock(-1, 10); err == nil {
		t.Fatal("expected error for negative blockStart")
	}
	if _, err := andSel.HasAnyInBlock(totalRows-5, 10); err == nil {
		t.Fatal("expected error for block exceeding part rows")
	}
	if _, err := andSel.IsAllInBlock(totalRows-5, 10); err == nil {
		t.Fatal("expected error for IsAllInBlock exceeding part rows")
	}
	if mismatched, err := NewEmptyPartRowSelection(totalRows + 1); err != nil {
		t.Fatal(err)
	} else if _, err := AndPartRowSelections(andSel, mismatched); err == nil {
		t.Fatal("expected rows mismatch error")
	}

	// Verify O(1) granule/block checks
	if any, err := andSel.HasAnyInBlock(0, 8192); err != nil || any {
		t.Fatalf("block 0 HasAny=(%v,%v) want (false,nil)", any, err)
	}
	if all, err := andSel.IsAllInBlock(8192, 8192); err != nil || !all {
		t.Fatalf("block 1 IsAll=(%v,%v) want (true,nil)", all, err)
	}

	// Verify owned ProjectBlock does NOT alias across blocks.
	sEmpty, err := andSel.ProjectBlock(0, 8192)
	if err != nil || sEmpty.Kind() != RowSelectionEmpty {
		t.Fatalf("block 0 got=(%v,%v) want Empty", sEmpty.Kind(), err)
	}
	sAll, err := andSel.ProjectBlock(8192, 8192)
	if err != nil || sAll.Kind() != RowSelectionAll {
		t.Fatalf("block 1 got=(%v,%v) want All", sAll.Kind(), err)
	}
	sRange, err := andSel.ProjectBlock(16384, 8192)
	if err != nil || sRange.Kind() != RowSelectionRange {
		t.Fatalf("block 2 got=(%v,%v) want Range", sRange.Kind(), err)
	}
	if st, en, ok := sRange.SingleRange(); !ok || st != 100 || en != 500 {
		t.Fatalf("block 2 range=(%d,%d,%v) want (100,500,true)", st, en, ok)
	}
	sSparse3, err := andSel.ProjectBlock(24576, 8192)
	if err != nil || sSparse3.Kind() != RowSelectionSparse {
		t.Fatalf("block 3 got=(%v,%v) want Sparse", sSparse3.Kind(), err)
	}
	sDense4, err := andSel.ProjectBlock(65536, 8192)
	if err != nil || sDense4.Kind() != RowSelectionBitmap {
		t.Fatalf("block 4 got=(%v,%v) want Bitmap", sDense4.Kind(), err)
	}
	sSparse5, err := andSel.ProjectBlock(131072, 8192)
	if err != nil || sSparse5.Kind() != RowSelectionSparse {
		t.Fatalf("block 5 got=(%v,%v) want Sparse", sSparse5.Kind(), err)
	}
	// Block 3 must still contain multiples of 500 (not overwritten by Block 5!).
	for i := 0; i < 10; i++ {
		if !sSparse3.Contains(i*500) || sSparse3.Contains(i*500+7) {
			t.Fatalf("block 3 aliased block 5 at i=%d: %v", i, sSparse3.SparseRows())
		}
		if !sSparse5.Contains(i*500+7) || sSparse5.Contains(i*500) {
			t.Fatalf("block 5 mismatch at i=%d: %v", i, sSparse5.SparseRows())
		}
	}

	// Verify ProjectBlockInto achieves 0 allocs/op after warmup.
	var scratch RowSelectionScratch
	_, _ = andSel.ProjectBlockInto(24576, 8192, &scratch)
	_, _ = andSel.ProjectBlockInto(65536, 8192, &scratch)
	allocs := testing.AllocsPerRun(200, func() {
		sel, err := andSel.ProjectBlockInto(65536, 8192, &scratch)
		if err != nil || sel.Count() != 4096 {
			t.Fatalf("unexpected ProjectBlockInto result: count=%d err=%v", sel.Count(), err)
		}
	})
	if allocs != 0 {
		t.Fatalf("ProjectBlockInto bitmap allocs=%v want 0", allocs)
	}

	// Prefix implicit ordinalset.All(50) inside a larger part domain [0,100)
	// must NOT treat rows [50,100) as selected!
	prefixSel, err := NewPartRowSelectionFromSet(100, ordinalset.All(50))
	if err != nil {
		t.Fatalf("NewPartRowSelectionFromSet prefix: %v", err)
	}
	defer prefixSel.Release()
	if prefixSel.IsAll() {
		t.Fatal("prefix ordinalset.All(50) in rows=100 must not report IsAll()")
	}
	if any, err := prefixSel.HasAnyInBlock(50, 50); err != nil || any {
		t.Fatalf("prefix [50,100) HasAny=(%v,%v) want (false,nil)", any, err)
	}
	if all, err := prefixSel.IsAllInBlock(50, 50); err != nil || all {
		t.Fatalf("prefix [50,100) IsAll=(%v,%v) want (false,nil)", all, err)
	}
	if all, err := prefixSel.IsAllInBlock(25, 50); err != nil || all {
		t.Fatalf("prefix straddling [25,75) IsAll=(%v,%v) want (false,nil)", all, err)
	}
	if proj, err := prefixSel.ProjectBlock(50, 50); err != nil || proj.Kind() != RowSelectionEmpty {
		t.Fatalf("prefix [50,100) ProjectBlock=(%v,%v) want Empty", proj.Kind(), err)
	}
	if proj, err := prefixSel.ProjectBlock(25, 50); err != nil || proj.Kind() != RowSelectionRange || proj.Count() != 25 {
		t.Fatalf("prefix straddling [25,75) ProjectBlock=(%v,count=%d,%v) want (Range,25,nil)", proj.Kind(), proj.Count(), err)
	}
}

func TestPartRowSelectionGranuleBoundaryFuzz(t *testing.T) {
	const totalRows = 200_000
	rng := rand.New(rand.NewSource(1968))
	refA := make([]bool, totalRows)
	refB := make([]bool, totalRows)
	var ba, bb ordinalset.Builder

	// Mix empty granules, full granules, boundary singles (65535, 65536, 131071, 131072),
	// contiguous ranges, sparse points, and dense patterns.
	addRange := func(ref []bool, b *ordinalset.Builder, lo, hi int) {
		b.AddRange(uint64(lo), uint64(hi))
		for i := lo; i < hi; i++ {
			ref[i] = true
		}
	}
	addPoint := func(ref []bool, b *ordinalset.Builder, idx int) {
		b.Add(uint64(idx))
		ref[idx] = true
	}

	addRange(refA, &ba, 65530, 65545)
	addRange(refB, &bb, 65534, 65550)
	addPoint(refA, &ba, 0)
	addPoint(refA, &ba, 65535)
	addPoint(refA, &ba, 65536)
	addPoint(refA, &ba, 131071)
	addPoint(refA, &ba, 131072)
	addPoint(refA, &ba, totalRows-1)
	addPoint(refB, &bb, 65535)
	addPoint(refB, &bb, 131072)
	addPoint(refB, &bb, totalRows-1)

	for i := 0; i < 6000; i++ {
		if rng.Intn(5) == 0 {
			lo := rng.Intn(totalRows - 1)
			hi := lo + 1 + rng.Intn(min(512, totalRows-lo))
			if rng.Intn(2) == 0 {
				addRange(refA, &ba, lo, hi)
			} else {
				addRange(refB, &bb, lo, hi)
			}
		} else {
			idx := rng.Intn(totalRows)
			if rng.Intn(2) == 0 {
				addPoint(refA, &ba, idx)
			} else {
				addPoint(refB, &bb, idx)
			}
		}
	}

	sa, err := ba.Build()
	if err != nil {
		t.Fatalf("build sa: %v", err)
	}
	defer ordinalset.ReleaseSet(sa)
	sb, err := bb.Build()
	if err != nil {
		t.Fatalf("build sb: %v", err)
	}
	defer ordinalset.ReleaseSet(sb)

	pa, err := NewPartRowSelectionFromSet(totalRows, sa)
	if err != nil {
		t.Fatal(err)
	}
	defer pa.Release()
	pb, err := NewPartRowSelectionFromSet(totalRows, sb)
	if err != nil {
		t.Fatal(err)
	}
	defer pb.Release()

	andSel, err := AndPartRowSelections(pa, pb)
	if err != nil {
		t.Fatal(err)
	}
	defer andSel.Release()
	orSel, err := OrPartRowSelections(pa, pb)
	if err != nil {
		t.Fatal(err)
	}
	defer orSel.Release()
	andNotSel, err := AndNotPartRowSelections(pa, pb)
	if err != nil {
		t.Fatal(err)
	}
	defer andNotSel.Release()

	var scratch RowSelectionScratch
	blockWindows := []struct{ start, rows int }{
		{0, 0},
		{0, 8192},
		{65536 - 4096, 8192},
		{65535, 2},
		{65536, 8192},
		{131072 - 1, 3},
		{totalRows - 1, 1},
	}
	for start := 0; start < totalRows; start += 8192 {
		rows := min(8192, totalRows-start)
		blockWindows = append(blockWindows, struct{ start, rows int }{start, rows})
	}
	for _, tc := range []struct {
		name string
		sel  PartRowSelection
		want func(int) bool
	}{
		{"and", andSel, func(i int) bool { return refA[i] && refB[i] }},
		{"or", orSel, func(i int) bool { return refA[i] || refB[i] }},
		{"andnot", andNotSel, func(i int) bool { return refA[i] && !refB[i] }},
	} {
		for _, w := range blockWindows {
			wantAny := false
			wantCount := 0
			for i := w.start; i < w.start+w.rows; i++ {
				if tc.want(i) {
					wantAny = true
					wantCount++
				}
			}
			wantAll := wantCount == w.rows
			gotAny, err := tc.sel.HasAnyInBlock(w.start, w.rows)
			if err != nil || gotAny != wantAny {
				t.Fatalf("%s [%d,+%d) HasAny=(%v,%v) want %v", tc.name, w.start, w.rows, gotAny, err, wantAny)
			}
			gotAll, err := tc.sel.IsAllInBlock(w.start, w.rows)
			if err != nil || gotAll != wantAll {
				t.Fatalf("%s [%d,+%d) IsAll=(%v,%v) want %v", tc.name, w.start, w.rows, gotAll, err, wantAll)
			}
			owned, err := tc.sel.ProjectBlock(w.start, w.rows)
			if err != nil {
				t.Fatalf("%s [%d,+%d) ProjectBlock: %v", tc.name, w.start, w.rows, err)
			}
			stream, err := tc.sel.ProjectBlockInto(w.start, w.rows, &scratch)
			if err != nil {
				t.Fatalf("%s [%d,+%d) ProjectBlockInto: %v", tc.name, w.start, w.rows, err)
			}
			if owned.Count() != wantCount || stream.Count() != wantCount {
				t.Fatalf("%s [%d,+%d) count owned=%d stream=%d want %d", tc.name, w.start, w.rows, owned.Count(), stream.Count(), wantCount)
			}
			for r := 0; r < w.rows; r++ {
				want := tc.want(w.start + r)
				if owned.Contains(r) != want || stream.Contains(r) != want {
					t.Fatalf("%s [%d,+%d) row=%d owned=%v stream=%v want %v", tc.name, w.start, w.rows, r, owned.Contains(r), stream.Contains(r), want)
				}
			}
		}
	}
}

func BenchmarkPartRowSelection_MultiIndexAndProjectBlock(b *testing.B) {
	const totalRows = 262_144
	var ba, bb, bc ordinalset.Builder
	for i := uint64(0); i < totalRows; i++ {
		if i%3 == 0 {
			ba.Add(i)
		}
		if i%5 == 0 {
			bb.Add(i)
		}
		if i%17 == 0 {
			bc.Add(i)
		}
	}
	sa, err := ba.Build()
	if err != nil {
		b.Fatal(err)
	}
	defer ordinalset.ReleaseSet(sa)
	sb, err := bb.Build()
	if err != nil {
		b.Fatal(err)
	}
	defer ordinalset.ReleaseSet(sb)
	sc, err := bc.Build()
	if err != nil {
		b.Fatal(err)
	}
	defer ordinalset.ReleaseSet(sc)

	pa, _ := NewPartRowSelectionFromSet(totalRows, sa)
	defer pa.Release()
	pb, _ := NewPartRowSelectionFromSet(totalRows, sb)
	defer pb.Release()
	pc, _ := NewPartRowSelectionFromSet(totalRows, sc)
	defer pc.Release()

	var scratch RowSelectionScratch
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ab, err := AndPartRowSelections(pa, pb)
		if err != nil {
			b.Fatal(err)
		}
		out, err := AndNotPartRowSelections(ab, pc)
		ab.Release()
		if err != nil {
			b.Fatal(err)
		}
		var total int
		for start := 0; start < totalRows; start += 8192 {
			any, err := out.HasAnyInBlock(start, 8192)
			if err != nil {
				b.Fatal(err)
			}
			if !any {
				continue
			}
			sel, err := out.ProjectBlockInto(start, 8192, &scratch)
			if err != nil {
				b.Fatal(err)
			}
			total += sel.Count()
		}
		out.Release()
		if total == 0 {
			b.Fatal("unexpected empty projection")
		}
	}
}
