package typedcolumn

import (
	"bytes"
	"testing"
	"unsafe"
)

func w25MakeMultiBlockVectorBatch(rows int, dims int, identityOrder bool) (Options, Batch) {
	ids := make([]int64, rows)
	scores := make([]int64, rows)
	vecRaw := make([]float32, rows*dims)
	vecSplit := make([]float32, rows*dims)

	for i := 0; i < rows; i++ {
		var id int64
		if identityOrder {
			id = int64(i)
		} else {
			// Deterministic non-identity permutation: reverse order.
			id = int64(rows - 1 - i)
		}
		ids[i] = id
		scores[i] = id*17 + 3
		base := i * dims
		for d := 0; d < dims; d++ {
			v := float32(id%1024)*0.125 + float32(d)*0.01
			vecRaw[base+d] = v
			vecSplit[base+d] = v * 2.0
		}
	}

	opts := Options{
		SchemaVersion: 1,
		SchemaMode:    ColumnSchemaFixed,
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint, Compression: CompressionLZ4, CompressionSet: true},
			{Name: "score", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, Compression: CompressionLZ4, CompressionSet: true},
			{Name: "vec_raw", Type: ColumnTypeFloat32Vector, Encoding: EncodingRawFloat32Vector, Compression: CompressionNone, CompressionSet: true, FixedWidthElements: dims},
			{Name: "vec_split", Type: ColumnTypeFloat32Vector, Encoding: EncodingByteSplitFloat32Vector, Compression: CompressionLZ4, CompressionSet: true, FixedWidthElements: dims},
		},
		LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id", Direction: SortKeyAsc}}},
		PartPolicy: ColumnPartPolicy{
			RowsPerGranule:           128,
			DefaultCodecBlockRows:    128,
			OmitContiguousLocatorMap: true,
		},
		Compression: ColumnCompressionPolicy{Default: CompressionLZ4},
	}
	batch := Batch{
		Rows: rows,
		Columns: map[string][]int64{
			"id":    ids,
			"score": scores,
		},
		Float32Vectors: map[string][]float32{
			"vec_raw":   vecRaw,
			"vec_split": vecSplit,
		},
	}
	return opts, batch
}

func w25SlicesOverlap(a []byte, b []byte) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	aStart := uintptr(unsafe.Pointer(unsafe.SliceData(a)))
	aEnd := aStart + uintptr(len(a))
	bStart := uintptr(unsafe.Pointer(unsafe.SliceData(b)))
	bEnd := bStart + uintptr(len(b))
	return aStart < bEnd && bStart < aEnd
}

func TestW25BuildColumnMultiBlockNoPayloadAliasing(t *testing.T) {
	const (
		rows = 2048 // >= 1024 to exercise parallel worker pool
		dims = 64
	)
	for _, identityOrder := range []bool{true, false} {
		name := "NonIdentityOrder"
		if identityOrder {
			name = "IdentityOrder"
		}
		t.Run(name, func(t *testing.T) {
			opts, batch := w25MakeMultiBlockVectorBatch(rows, dims, identityOrder)

			part1, err := BuildColumnPart(101, opts, batch)
			if err != nil {
				t.Fatalf("BuildColumnPart(1): %v", err)
			}
			part2, err := BuildColumnPart(101, opts, batch)
			if err != nil {
				t.Fatalf("BuildColumnPart(2): %v", err)
			}

			img1, err := BuildColumnPartImage(part1, ColumnPartImageOptions{})
			if err != nil {
				t.Fatalf("BuildColumnPartImage(1): %v", err)
			}
			img2, err := BuildColumnPartImage(part2, ColumnPartImageOptions{})
			if err != nil {
				t.Fatalf("BuildColumnPartImage(2): %v", err)
			}
			if !bytes.Equal(img1.Bytes, img2.Bytes) {
				t.Fatalf("repeated BuildColumnPartImage bytes diverged (len1=%d len2=%d)", len(img1.Bytes), len(img2.Bytes))
			}

			// Verify decoded scalar and vector values match sorted row order.
			scanner := part1.NewScanner()
			scanRes, err := scanner.ScanProjected([]string{"id", "score"})
			if err != nil {
				t.Fatalf("ScanProjected: %v", err)
			}
			for r := 0; r < rows; r++ {
				wantID := int64(r)
				if scanRes.Columns["id"][r] != wantID {
					t.Fatalf("row %d id=%d want %d", r, scanRes.Columns["id"][r], wantID)
				}
				wantScore := wantID*17 + 3
				if scanRes.Columns["score"][r] != wantScore {
					t.Fatalf("row %d score=%d want %d", r, scanRes.Columns["score"][r], wantScore)
				}
			}

			var gr GranuleReader
			for _, vecCol := range []string{"vec_raw", "vec_split"} {
				col := part1.Columns[vecCol]
				scale := float32(1.0)
				if vecCol == "vec_split" {
					scale = 2.0
				}
				seenRows := 0
				for bi, blk := range col.Blocks {
					gotVec, err := gr.DecodeFloat32VectorInto(nil, blk.Granule, dims)
					if err != nil {
						t.Fatalf("%s block %d DecodeFloat32VectorInto: %v", vecCol, bi, err)
					}
					wantRows := blk.Descriptor.RowCount
					if len(gotVec) != wantRows*dims {
						t.Fatalf("%s block %d len=%d want %d", vecCol, bi, len(gotVec), wantRows*dims)
					}
					for br := 0; br < wantRows; br++ {
						r := blk.Descriptor.FirstRow + br
						for d := 0; d < dims; d++ {
							want := (float32(r%1024)*0.125 + float32(d)*0.01) * scale
							got := gotVec[br*dims+d]
							if got != want {
								t.Fatalf("%s[%d][%d]=%v want %v", vecCol, r, d, got, want)
							}
						}
					}
					seenRows += wantRows
				}
				if seenRows != rows {
					t.Fatalf("%s total decoded rows=%d want %d", vecCol, seenRows, rows)
				}
			}

			// Collect all block payloads across all columns and assert:
			// 1. Multi-block layout (>1 block per column).
			// 2. cap(Payload) == len(Payload) (3-index slicing prevents append clobber).
			// 3. No byte-range overlap between any pair of blocks.
			// 4. Mutating one block payload never affects any other block payload.
			type blockRef struct {
				col     string
				idx     int
				payload []byte
				orig    []byte
			}
			var refs []blockRef
			for _, def := range opts.Columns {
				col := part1.Columns[def.Name]
				if len(col.Blocks) < 2 {
					t.Fatalf("column %s has %d blocks, want >= 2", def.Name, len(col.Blocks))
				}
				for i, blk := range col.Blocks {
					p := blk.Granule.Payload
					if len(p) == 0 {
						t.Fatalf("column %s block %d empty payload", def.Name, i)
					}
					if cap(p) != len(p) {
						t.Fatalf("column %s block %d cap(Payload)=%d != len(Payload)=%d", def.Name, i, cap(p), len(p))
					}
					refs = append(refs, blockRef{
						col:     def.Name,
						idx:     i,
						payload: p,
						orig:    append([]byte(nil), p...),
					})
				}
			}
			for i := 0; i < len(refs); i++ {
				for j := i + 1; j < len(refs); j++ {
					if w25SlicesOverlap(refs[i].payload, refs[j].payload) {
						t.Fatalf("payload overlap between %s[%d] and %s[%d]", refs[i].col, refs[i].idx, refs[j].col, refs[j].idx)
					}
				}
			}
			for i := range refs {
				refs[i].payload[0] ^= 0xFF
				for j := range refs {
					if j == i {
						continue
					}
					if !bytes.Equal(refs[j].payload, refs[j].orig) {
						t.Fatalf("mutating %s[%d] altered %s[%d]", refs[i].col, refs[i].idx, refs[j].col, refs[j].idx)
					}
				}
				refs[i].payload[0] ^= 0xFF
			}
		})
	}
}

func BenchmarkW25BuildColumnFloat32VectorMultiBlock(b *testing.B) {
	const (
		rows = 4096
		dims = 128
	)
	for _, identityOrder := range []bool{true, false} {
		name := "NonIdentityOrder"
		if identityOrder {
			name = "IdentityOrder"
		}
		b.Run(name, func(b *testing.B) {
			opts, batch := w25MakeMultiBlockVectorBatch(rows, dims, identityOrder)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				part, err := BuildColumnPart(uint64(i+1), opts, batch)
				if err != nil {
					b.Fatalf("BuildColumnPart: %v", err)
				}
				if len(part.Columns) != len(opts.Columns) {
					b.Fatalf("columns=%d want %d", len(part.Columns), len(opts.Columns))
				}
			}
		})
	}
}

func TestW25Float32ScratchPoolBounds(t *testing.T) {
	// Drain any existing pooled buffers before checking exact bounds.
	for getFloat32Scratch() != nil {
	}
	defer func() {
		for getFloat32Scratch() != nil {
		}
	}()

	putFloat32Scratch(nil)
	putFloat32Scratch(make([]float32, 0))
	putFloat32Scratch(make([]float32, maxFloat32ScratchCapElems+1))
	float32ScratchPool.mu.Lock()
	gotTotal := float32ScratchPool.totalElems
	gotBufs := len(float32ScratchPool.bufs)
	float32ScratchPool.mu.Unlock()
	if gotTotal != 0 || gotBufs != 0 {
		t.Fatalf("expected empty pool after rejected puts, got bufs=%d totalElems=%d", gotBufs, gotTotal)
	}

	// Push 5 max-sized (4 MiB) buffers; only 4 (16 MiB total) may be retained.
	for i := 0; i < 5; i++ {
		putFloat32Scratch(make([]float32, maxFloat32ScratchCapElems))
	}
	float32ScratchPool.mu.Lock()
	gotTotal = float32ScratchPool.totalElems
	gotBufs = len(float32ScratchPool.bufs)
	float32ScratchPool.mu.Unlock()
	if gotTotal != maxFloat32ScratchTotalElems || gotBufs != 4 {
		t.Fatalf("pool exceeded cap: bufs=%d totalElems=%d want bufs=4 totalElems=%d", gotBufs, gotTotal, maxFloat32ScratchTotalElems)
	}
	for i := 0; i < 4; i++ {
		buf := getFloat32Scratch()
		if buf == nil || len(buf) != 0 || cap(buf) != maxFloat32ScratchCapElems {
			t.Fatalf("pop %d got len=%d cap=%d want len=0 cap=%d", i, len(buf), cap(buf), maxFloat32ScratchCapElems)
		}
	}
	if getFloat32Scratch() != nil {
		t.Fatal("expected nil after draining pool")
	}
}

func TestW25GatherFloat32DenseIdentityBounds(t *testing.T) {
	b := ColumnPartBuilder{identityOrder: true}
	src := []float32{1, 2, 3, 4, 5, 6}
	got, err := b.gatherFloat32Dense(src, 2, 1, 3)
	if err != nil {
		t.Fatalf("valid identity gather failed: %v", err)
	}
	if len(got) != 4 || &got[0] != &src[2] {
		t.Fatalf("expected zero-copy subslice src[2:6], got len=%d", len(got))
	}
	if _, err := b.gatherFloat32Dense(src, 2, -1, 1); err == nil {
		t.Fatal("expected error for negative start")
	}
	if _, err := b.gatherFloat32Dense(src, 2, 2, 1); err == nil {
		t.Fatal("expected error for end < start")
	}
	if _, err := b.gatherFloat32Dense(src, 0, 0, 1); err == nil {
		t.Fatal("expected error for zero elementsPerRow")
	}
	if _, err := b.gatherFloat32Dense(src, 2, 1, 4); err == nil {
		t.Fatal("expected error for out-of-bounds end")
	}
}
