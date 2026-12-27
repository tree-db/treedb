package collections

import (
	"fmt"
	"slices"
	"sync"
	"testing"
)

func w20TypedReconBuildFloat32Part(t testing.TB, rows, rowsPerGranule, dims int, reverseIDs bool) (*typedColumnAdapterPart, []typedColumnAdapterRow) {
	t.Helper()
	field := typedColumnAdapterField("embedding", ColumnStoreValueFloat32Vector)
	field.VectorDims = dims
	input := make([]typedColumnAdapterRow, rows)
	for i := range input {
		primaryID := int64(i)
		if reverseIDs {
			primaryID = int64(rows - 1 - i)
		}
		vector := make([]float32, dims)
		for d := range vector {
			vector[d] = float32(int(primaryID)*dims + d)
		}
		input[i] = typedColumnAdapterRow{
			PrimaryID: primaryID,
			Values: map[string]columnDeclaredValue{
				"embedding": {Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: vector},
			},
		}
	}
	part, err := buildTypedColumnAdapterPart(typedColumnAdapterOptions{
		PartID:         42,
		RowsPerGranule: rowsPerGranule,
		Fields:         []TypedStorageField{field},
	}, input)
	if err != nil {
		t.Fatal(err)
	}
	return part, input
}

func w20TypedReconExpectedVector(input []typedColumnAdapterRow, primaryID int) []float32 {
	for _, row := range input {
		if row.PrimaryID == int64(primaryID) {
			return row.Values["embedding"].Float32Vector
		}
	}
	return nil
}

func TestW20TypedReconSingleRowPartialCloneParity(t *testing.T) {
	const (
		rows           = 1024
		rowsPerGranule = 64
		dims           = 8
	)
	for _, reverseIDs := range []bool{false, true} {
		t.Run(fmt.Sprintf("reverseIDs=%t", reverseIDs), func(t *testing.T) {
			for _, targetRow := range []int{0, 63, 64, 511, rows - 1} {
				part, input := w20TypedReconBuildFloat32Part(t, rows, rowsPerGranule, dims, reverseIDs)
				totalBlocks := len(part.Part.Columns["embedding"].Blocks)
				if totalBlocks != rows/rowsPerGranule {
					t.Fatalf("totalBlocks=%d want %d", totalBlocks, rows/rowsPerGranule)
				}
				decoded, err := part.scanDecodedValuesSelectedForReconstructionTargetRow(nil, false, targetRow)
				if err != nil {
					t.Fatalf("targetRow=%d scan err=%v", targetRow, err)
				}
				if gotBlocks := len(decoded.RawFloat32Columns[0].Blocks); gotBlocks != 1 {
					t.Fatalf("targetRow=%d retained blocks=%d want 1 (of %d)", targetRow, gotBlocks, totalBlocks)
				}
				// Simulate the next ReadAt overwriting all source scratch bytes.
				for _, block := range part.Part.Columns["embedding"].Blocks {
					clear(block.Granule.Payload)
				}
				var dst [1]columnDeclaredValue
				want := w20TypedReconExpectedVector(input, targetRow)
				values, err := decoded.valuesForRowInto(targetRow, dst[:0])
				if err != nil || !slices.Equal(values[0].Float32Vector, want) {
					t.Fatalf("targetRow=%d got=%v want=%v err=%v", targetRow, values, want, err)
				}
				values[0].Float32Vector[0] = -1
				again, err := decoded.valuesForRowInto(targetRow, dst[:0])
				if err != nil || again[0].Float32Vector[0] != want[0] {
					t.Fatalf("targetRow=%d returned vector aliases retained block: got=%v want=%v err=%v", targetRow, again, want, err)
				}
			}
			// Out-of-bounds target row retains zero cloned blocks and fails closed.
			for _, badRow := range []int{-1, rows} {
				part, _ := w20TypedReconBuildFloat32Part(t, rows, rowsPerGranule, dims, reverseIDs)
				if badRow < 0 {
					// targetRow < 0 means all-blocks mode in the internal helper.
					continue
				}
				decoded, err := part.scanDecodedValuesSelectedForReconstructionTargetRow(nil, false, badRow)
				if err != nil {
					t.Fatalf("badRow=%d scan err=%v", badRow, err)
				}
				if gotBlocks := len(decoded.RawFloat32Columns[0].Blocks); gotBlocks != 0 {
					t.Fatalf("badRow=%d retained blocks=%d want 0", badRow, gotBlocks)
				}
				if _, err := decoded.valuesForRowInto(badRow, nil); err == nil {
					t.Fatalf("badRow=%d expected valuesForRowInto error", badRow)
				}
			}
		})
	}
}

func TestW20TypedReconAllBlocksOwnershipPreserved(t *testing.T) {
	part, input := w20TypedReconBuildFloat32Part(t, 512, 64, 8, false)
	decoded, err := part.scanDecodedValuesSelectedForReconstruction(nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := len(decoded.RawFloat32Columns[0].Blocks), 8; got != want {
		t.Fatalf("retained blocks=%d want %d", got, want)
	}
	for _, block := range part.Part.Columns["embedding"].Blocks {
		clear(block.Granule.Payload)
	}
	var dst [1]columnDeclaredValue
	for _, row := range []int{0, 63, 64, 255, 511} {
		want := w20TypedReconExpectedVector(input, row)
		values, err := decoded.valuesForRowInto(row, dst[:0])
		if err != nil || !slices.Equal(values[0].Float32Vector, want) {
			t.Fatalf("row=%d got=%v want=%v err=%v", row, values, want, err)
		}
	}
}

func TestW20TypedReconCacheNilDeferredCloseZeroClone(t *testing.T) {
	// Zero-clone borrow contract: when borrowMapped=true (cache == nil with
	// deferred readCache.close()), RawFloat32Columns shares source payload
	// slices directly (0 clones), and valuesForRowInto returns an owned
	// []float32 unaffected after source payload invalidation (simulating close).
	part, input := w20TypedReconBuildFloat32Part(t, 1024, 64, 16, false)
	srcBlocks := part.Part.Columns["embedding"].Blocks
	decoded, err := part.scanDecodedValuesSelectedForReconstructionTargetRow(nil, true, 511)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded.RawFloat32Columns[0].Blocks) != len(srcBlocks) {
		t.Fatalf("blocks=%d want %d", len(decoded.RawFloat32Columns[0].Blocks), len(srcBlocks))
	}
	for i := range srcBlocks {
		if &decoded.RawFloat32Columns[0].Blocks[i].Granule.Payload[0] != &srcBlocks[i].Granule.Payload[0] {
			t.Fatalf("block %d payload was cloned under borrowMapped=true", i)
		}
	}
	var dst [1]columnDeclaredValue
	want := w20TypedReconExpectedVector(input, 511)
	values, err := decoded.valuesForRowInto(511, dst[:0])
	if err != nil || !slices.Equal(values[0].Float32Vector, want) {
		t.Fatalf("got=%v want=%v err=%v", values, want, err)
	}
	// Simulate deferred readCache.close() releasing/reusing backing storage.
	for _, block := range srcBlocks {
		clear(block.Granule.Payload)
	}
	if !slices.Equal(values[0].Float32Vector, want) {
		t.Fatalf("returned vector aliased borrowed payload: got=%v want=%v", values[0].Float32Vector, want)
	}

	// End-to-end cache == nil reconstruction (and concurrent -race safety).
	col, base, ids, _, columns, _ := openTypedGraphQualityFixture(t, 128)
	defer base.Close()
	snap := col.db.AcquireSnapshot()
	defer snap.Close()
	catalog, err := loadCollectionCatalog(snap, col.name)
	if err != nil {
		t.Fatal(err)
	}
	cfg := *catalog.meta.Options.ColumnStore
	manifestRootID := catalog.rootID(collectionColumnManifestRootName(catalog.meta.Name))
	var rows [4]columnPhysicalVisibleRow
	for i, idx := range []int{0, 17, 64, 127} {
		row, _, found, err := col.latestColumnPhysicalVisibleRowAtSnapshot(snap, catalog, ids[idx], nil)
		if err != nil || !found {
			t.Fatalf("lookup idx=%d found=%t err=%v", idx, found, err)
		}
		rows[i] = row
	}
	fields := columnStoreTypedColumnPartFields(cfg)
	vecFieldIdx := -1
	for i, f := range fields {
		if f.Name == "embedding" {
			vecFieldIdx = i
			break
		}
	}
	if vecFieldIdx < 0 {
		t.Fatal("embedding field missing from typed column fields")
	}
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for g := range 8 {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for step := range 4 {
				idxPos := (g + step) % len(rows)
				origIdx := []int{0, 17, 64, 127}[idxPos]
				got, err := col.typedColumnPartValuesForVisibleRowAtSnapshot(snap, manifestRootID, cfg, rows[idxPos])
				if err != nil {
					errs <- fmt.Errorf("goroutine=%d idx=%d: %w", g, origIdx, err)
					return
				}
				if vecFieldIdx >= len(got.Values) || !slices.Equal(got.Values[vecFieldIdx].Float32Vector, columns[0].Float32Vectors[origIdx]) {
					errs <- fmt.Errorf("goroutine=%d idx=%d vector mismatch", g, origIdx)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func BenchmarkW20TypedColumnPointReconstruction(b *testing.B) {
	const (
		rows           = 1024
		rowsPerGranule = 64
		dims           = 128
		targetRow      = 511
	)
	part, _ := w20TypedReconBuildFloat32Part(b, rows, rowsPerGranule, dims, false)
	var dst [1]columnDeclaredValue

	b.Run("FullPartClone_PreFix", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			decoded, err := part.scanDecodedValuesSelectedForReconstruction(nil, false)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := decoded.valuesForRowInto(targetRow, dst[:0]); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("SingleBlockClone_ReadAtPartial", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			decoded, err := part.scanDecodedValuesSelectedForReconstructionTargetRow(nil, false, targetRow)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := decoded.valuesForRowInto(targetRow, dst[:0]); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("ZeroCloneBorrow_PostFix", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			decoded, err := part.scanDecodedValuesSelectedForReconstructionTargetRow(nil, true, targetRow)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := decoded.valuesForRowInto(targetRow, dst[:0]); err != nil {
				b.Fatal(err)
			}
		}
	})
}
