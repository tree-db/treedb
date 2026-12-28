package collections

import (
	"bytes"
	"fmt"
	"reflect"
	"runtime"
	"testing"
)

func w25Float32VectorBatchFixture(rowCount int, dimsA, dimsB int) (typedColumnAdapterOptions, []ColumnStoreColumn, []columnDeclaredRow) {
	allCols := []ColumnStoreColumn{
		{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64},
		{Name: "vec_a", Path: "vec_a", ValueType: ColumnStoreValueFloat32Vector, VectorDims: dimsA},
		{Name: "vec_b", Path: "vec_b", ValueType: ColumnStoreValueFloat32Vector, VectorDims: dimsB},
	}
	fields := []TypedStorageField{
		{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "vec_a", Path: "vec_a", ValueType: ColumnStoreValueFloat32Vector, VectorDims: dimsA, Owner: TypedStorageOwnerColumnPart},
		{Name: "vec_b", Path: "vec_b", ValueType: ColumnStoreValueFloat32Vector, VectorDims: dimsB, Owner: TypedStorageOwnerColumnPart},
	}
	opts := typedColumnAdapterOptions{
		Collection:    "w25_vectors",
		Namespace:     "default",
		SchemaVersion: 1,
		Fields:        fields,
	}
	rows := make([]columnDeclaredRow, rowCount)
	for i := range rows {
		va := make([]float32, dimsA)
		for d := range va {
			va[d] = float32(i*dimsA+d) * 0.25
		}
		vb := make([]float32, dimsB)
		for d := range vb {
			vb[d] = float32(i*dimsB+d) * -0.5
		}
		rows[i] = columnDeclaredRow{
			ID: []byte(fmt.Sprintf("doc-%06d", i)),
			Values: []columnDeclaredValue{
				{Type: ColumnStoreValueInt64, Present: true, Int64: int64(i)},
				{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: va},
				{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: vb},
			},
		}
	}
	return opts, allCols, rows
}

func TestW25PreparedBatchFloat32SlabIsolationAndRelease(t *testing.T) {
	drainTypedColumnBatchFloat32Freelist()
	defer drainTypedColumnBatchFloat32Freelist()

	// 256 * (300 + 100) = 102,400 float32s -> bucket 131,072 (512 KiB), with non-zero tail.
	opts, allCols, rows := w25Float32VectorBatchFixture(256, 300, 100)
	first, err := prepareTypedColumnAdapterBatchFromSource(opts, newTypedColumnDeclaredRowSource(allCols, rows))
	if err != nil {
		t.Fatalf("prepare first: %v", err)
	}
	if first.pooledFloat32Holder == nil {
		t.Fatalf("expected pooledFloat32Holder for 102400-element batch")
	}
	vecA := first.Batch.Float32Vectors["vec_a"]
	vecB := first.Batch.Float32Vectors["vec_b"]
	if len(vecA) != 256*300 || cap(vecA) != len(vecA) {
		t.Fatalf("vec_a len/cap=%d/%d want %d/%d (3-index slice)", len(vecA), cap(vecA), 256*300, 256*300)
	}
	if len(vecB) != 256*100 || cap(vecB) != len(vecB) {
		t.Fatalf("vec_b len/cap=%d/%d want %d/%d (3-index slice)", len(vecB), cap(vecB), 256*100, 256*100)
	}
	// Verify appending to vecA does not overwrite vecB[0] (3-index cap isolation).
	origB0 := vecB[0]
	_ = append(vecA, 99999)
	if vecB[0] != origB0 {
		t.Fatalf("append(vec_a) mutated vec_b[0]: got %v want %v", vecB[0], origB0)
	}

	// Verify preparedTypedBatchBackingBytes accounts for pooledFloat32Holder tail.
	backingWith := preparedTypedBatchBackingBytes(first)
	savedHolder := first.pooledFloat32Holder
	first.pooledFloat32Holder = nil
	backingWithout := preparedTypedBatchBackingBytes(first)
	first.pooledFloat32Holder = savedHolder
	wantTail := int64(cap(savedHolder.buf)-(len(vecA)+len(vecB))) * 4
	if wantTail <= 0 {
		t.Fatalf("expected positive float32 tail bytes, got %d", wantTail)
	}
	if backingWith-backingWithout != wantTail {
		t.Fatalf("preparedTypedBatchBackingBytes float32 tail=%d want %d", backingWith-backingWithout, wantTail)
	}

	// Release must park the slab in the GC-surviving freelist and be idempotent.
	first.release()
	first.release()
	wantIdle := int64(cap(savedHolder.buf)) * 4
	if got := typedColumnBatchFloat32FreelistIdleBytes(); got != wantIdle {
		t.Fatalf("idle bytes after release=%d want %d", got, wantIdle)
	}
	runtime.GC()
	if got := typedColumnBatchFloat32FreelistIdleBytes(); got != wantIdle {
		t.Fatalf("idle bytes dropped across GC=%d want %d", got, wantIdle)
	}

	// Re-acquiring must reuse the parked slab and drain idleBytes back to 0.
	second, err := prepareTypedColumnAdapterBatchFromSource(opts, newTypedColumnDeclaredRowSource(allCols, rows))
	if err != nil {
		t.Fatalf("prepare second: %v", err)
	}
	if second.pooledFloat32Holder != savedHolder {
		t.Fatalf("expected second batch to reuse parked float32 holder")
	}
	if got := typedColumnBatchFloat32FreelistIdleBytes(); got != 0 {
		t.Fatalf("idle bytes after reuse=%d want 0", got)
	}
	second.release()

	// Error path during batch fill must release the acquired float32 slab via defer.
	badRows := make([]columnDeclaredRow, len(rows))
	copy(badRows, rows)
	badRows[10].Deleted = true
	if _, err := prepareTypedColumnAdapterBatchFromSource(opts, newTypedColumnDeclaredRowSource(allCols, badRows)); err == nil {
		t.Fatalf("expected error for deleted row in batch")
	}
	if got := typedColumnBatchFloat32FreelistIdleBytes(); got != wantIdle {
		t.Fatalf("idle bytes after error cleanup=%d want %d", got, wantIdle)
	}

	// Oversized slabs (> 4 MiB = 1<<20 float32s) must not be pooled.
	drainTypedColumnBatchFloat32Freelist()
	bigSlab, bigHolder := acquireTypedColumnBatchFloat32Slab(maxPooledTypedColumnBatchFloat32SlabLen + 1)
	if len(bigSlab) != maxPooledTypedColumnBatchFloat32SlabLen+1 || bigHolder != nil {
		t.Fatalf("oversized slab should not be pooled: len=%d holder=%v", len(bigSlab), bigHolder)
	}

	// Total idle bytes must never exceed maxTypedColumnBatchFloat32FreelistIdleBytes (16 MiB).
	const slabsToHold = 6 // 6 * 4 MiB = 24 MiB > 16 MiB cap
	holders := make([]*typedColumnFloat32SlabHolder, slabsToHold)
	for i := range holders {
		_, h := acquireTypedColumnBatchFloat32Slab(maxPooledTypedColumnBatchFloat32SlabLen)
		if h == nil {
			t.Fatalf("expected pooled holder for max-size slab %d", i)
		}
		holders[i] = h
	}
	for _, h := range holders {
		releaseTypedColumnBatchFloat32Slab(h)
	}
	if got := typedColumnBatchFloat32FreelistIdleBytes(); got != maxTypedColumnBatchFloat32FreelistIdleBytes {
		t.Fatalf("idle bytes=%d want capped at %d", got, maxTypedColumnBatchFloat32FreelistIdleBytes)
	}
}

func TestW25CloneColumnDeclaredValuesIntoNoAliasingAndSelfClone(t *testing.T) {
	makeSource := func(tag float32, b byte, u uint32, s string) []columnDeclaredValue {
		return []columnDeclaredValue{
			{Type: ColumnStoreValueInt64, Present: true, Int64: int64(u)},
			{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: []float32{tag, tag + 1, tag + 2}},
			{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: []float32{tag + 10, tag + 11}},
			{Type: ColumnStoreValueUint8Vector, Present: true, DenseNumericVector: []byte{b, b + 1, b + 2, b + 3}},
			{Type: ColumnStoreValueBytes, Present: true, Bytes: []byte{b + 10, b + 11}},
			{Type: ColumnStoreValueUint32List, Present: true, Uint32List: []uint32{u, u + 1}},
			{Type: ColumnStoreValueAdjacencyList, Present: true, AdjacencyList: []uint32{u + 10, u + 11, u + 12}},
			{Type: ColumnStoreValueString, Present: true, StringBytes: []byte(s)},
			{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: []float32{}},
			{Type: ColumnStoreValueBytes, Present: true, Bytes: []byte{}},
		}
	}

	// 1. Fresh clone: values match, 3-index caps isolate packed slab slices,
	//    empty non-nil slices normalize to nil, and source mutation does not alias.
	src := makeSource(1, 10, 100, "alpha")
	cloned := cloneColumnDeclaredValuesInto(nil, src)
	if len(cloned) != len(src) {
		t.Fatalf("len=%d want %d", len(cloned), len(src))
	}
	if cloned[7].String != "alpha" || cloned[7].StringBytes != nil {
		t.Fatalf("StringBytes normalization failed: %+v", cloned[7])
	}
	if cloned[8].Float32Vector != nil || cloned[9].Bytes != nil {
		t.Fatalf("empty non-nil slices should normalize to nil: vec=%v bytes=%v", cloned[8].Float32Vector, cloned[9].Bytes)
	}
	if cap(cloned[1].Float32Vector) != len(cloned[1].Float32Vector) || cap(cloned[2].Float32Vector) != len(cloned[2].Float32Vector) {
		t.Fatalf("expected 3-index float32 slab slices, got caps %d/%d", cap(cloned[1].Float32Vector), cap(cloned[2].Float32Vector))
	}
	if cap(cloned[3].DenseNumericVector) != len(cloned[3].DenseNumericVector) || cap(cloned[4].Bytes) != len(cloned[4].Bytes) {
		t.Fatalf("expected 3-index byte slab slices, got caps %d/%d", cap(cloned[3].DenseNumericVector), cap(cloned[4].Bytes))
	}
	if cap(cloned[5].Uint32List) != len(cloned[5].Uint32List) || cap(cloned[6].AdjacencyList) != len(cloned[6].AdjacencyList) {
		t.Fatalf("expected 3-index uint32 slab slices, got caps %d/%d", cap(cloned[5].Uint32List), cap(cloned[6].AdjacencyList))
	}
	// Appending to cloned[1].Float32Vector must not clobber cloned[2].Float32Vector.
	_ = append(cloned[1].Float32Vector, 999)
	if cloned[2].Float32Vector[0] != 11 {
		t.Fatalf("slab append clobbered adjacent float32 slice: got %v want 11", cloned[2].Float32Vector[0])
	}
	// Mutating source must not mutate cloned.
	src[1].Float32Vector[0] = -999
	src[3].DenseNumericVector[0] = 0xff
	src[4].Bytes[0] = 0xff
	src[5].Uint32List[0] = 9999
	src[6].AdjacencyList[0] = 9999
	src[7].StringBytes[0] = 'Z'
	if cloned[1].Float32Vector[0] != 1 || cloned[3].DenseNumericVector[0] != 10 || cloned[4].Bytes[0] != 20 ||
		cloned[5].Uint32List[0] != 100 || cloned[6].AdjacencyList[0] != 110 || cloned[7].String != "alpha" {
		t.Fatalf("mutating source aliased freshly cloned values: %+v", cloned)
	}

	// 2. Reused out (i < prevLen): zero allocs for non-StringBytes rows and no aliasing.
	src2 := makeSource(5, 30, 200, "beta")
	src2[7].StringBytes = nil
	src2[7].String = "beta"
	reused := cloneColumnDeclaredValuesInto(cloned, src2)
	src2[1].Float32Vector[0] = -888
	src2[3].DenseNumericVector[0] = 0xee
	src2[4].Bytes[0] = 0xee
	if reused[1].Float32Vector[0] != 5 || reused[3].DenseNumericVector[0] != 30 || reused[4].Bytes[0] != 40 {
		t.Fatalf("mutating source aliased reused out values: %+v", reused)
	}
	// Steady-state reuse with same shape must do 0 allocations.
	src3 := makeSource(7, 40, 300, "gamma")
	src3[7].StringBytes = nil
	src3[7].String = "gamma"
	allocs := testing.AllocsPerRun(50, func() {
		reused = cloneColumnDeclaredValuesInto(reused, src3)
	})
	if allocs != 0 {
		t.Fatalf("steady-state cloneColumnDeclaredValuesInto reuse allocs=%.1f want 0", allocs)
	}

	// 3. Aliased self-clone: values shares backing arrays with out (simulating
	//    mergeColumnReconstructionValuesInto -> cloneColumnDeclaredValuesInto(row.Values, fullValues)).
	wantSelf := cloneColumnDeclaredValues(reused)
	merged := make([]columnDeclaredValue, len(reused))
	copy(merged, reused) // shares Float32Vector / DenseNumericVector / Bytes / Uint32List / AdjacencyList backing arrays
	reused = cloneColumnDeclaredValuesInto(reused, merged)
	if !reflect.DeepEqual(reused, wantSelf) {
		t.Fatalf("aliased self-clone corrupted values:\ngot:  %+v\nwant: %+v", reused, wantSelf)
	}
	// Direct identical slice self-clone.
	reused = cloneColumnDeclaredValuesInto(reused, reused)
	if !reflect.DeepEqual(reused, wantSelf) {
		t.Fatalf("identical self-clone corrupted values:\ngot:  %+v\nwant: %+v", reused, wantSelf)
	}

	// 4. Truncated out[:0] safety: out has stale backing slices in out[0:cap(out)]
	//    that alias another row; cloning into out[:0] MUST NOT reuse or clobber them.
	otherRow := cloneColumnDeclaredValues(makeSource(2, 50, 400, "other"))
	otherRowSnap := cloneColumnDeclaredValues(otherRow)
	truncated := make([]columnDeclaredValue, len(otherRow))
	copy(truncated, otherRow) // truncated[0:cap] aliases otherRow's backing slices
	truncated = truncated[:0]

	replacement := makeSource(9, 90, 900, "replacement")
	truncated = cloneColumnDeclaredValuesInto(truncated, replacement)
	if !reflect.DeepEqual(otherRow, otherRowSnap) {
		t.Fatalf("cloning into truncated out[:0] clobbered aliased backing slices:\ngot:  %+v\nwant: %+v", otherRow, otherRowSnap)
	}
	if !bytes.Equal(truncated[3].DenseNumericVector, []byte{90, 91, 92, 93}) || truncated[1].Float32Vector[0] != 9 {
		t.Fatalf("truncated out[:0] clone values mismatch: %+v", truncated)
	}

	// 5. Oversized prev capacity must be dropped rather than retained forever.
	oversized := []columnDeclaredValue{
		{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: make([]float32, 4, 4096)},
		{Type: ColumnStoreValueBytes, Present: true, Bytes: make([]byte, 4, 8192)},
	}
	smallSrc := []columnDeclaredValue{
		{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: []float32{1, 2, 3, 4}},
		{Type: ColumnStoreValueBytes, Present: true, Bytes: []byte{1, 2, 3, 4}},
	}
	shrunk := cloneColumnDeclaredValuesInto(oversized, smallSrc)
	if cap(shrunk[0].Float32Vector) != 4 || cap(shrunk[1].Bytes) != 4 {
		t.Fatalf("expected oversized prev slices to be replaced, got caps %d/%d", cap(shrunk[0].Float32Vector), cap(shrunk[1].Bytes))
	}
}

func TestW25CloneColumnDeclaredValuesIntoShiftedMixedOwnerCompaction(t *testing.T) {
	// 1. Exact Codex repro: mixed-owner compaction merging column-part-owned A
	//    ahead of row-owned [B, C] into row.Values (cap reserved for full schema).
	t.Run("shifted_float32_vectors", func(t *testing.T) {
		backing := make([]columnDeclaredValue, 2, 3)
		vecB := []float32{2, 20, 200}
		vecC := []float32{3, 30, 300}
		backing[0] = columnDeclaredValue{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: vecB}
		backing[1] = columnDeclaredValue{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: vecC}

		vecA := []float32{1, 10, 100}
		fullValues := []columnDeclaredValue{
			{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: vecA},
			backing[0],
			backing[1],
		}
		got := cloneColumnDeclaredValuesInto(backing, fullValues)
		want := []columnDeclaredValue{
			{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: []float32{1, 10, 100}},
			{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: []float32{2, 20, 200}},
			{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: []float32{3, 30, 300}},
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("shifted float32 clone corrupted data:\ngot:  %+v\nwant: %+v", got, want)
		}
		// Mutating inputs after clone must not mutate cloned values.
		vecA[0], vecB[0], vecC[0] = -1, -2, -3
		if got[0].Float32Vector[0] != 1 || got[1].Float32Vector[0] != 2 || got[2].Float32Vector[0] != 3 {
			t.Fatalf("shifted clone retained alias to source: %+v", got)
		}
	})

	// 2. Shifted DenseNumericVector, Bytes, Uint32List, AdjacencyList.
	t.Run("shifted_other_slice_fields", func(t *testing.T) {
		denseB, denseC := []byte{20, 21}, []byte{30, 31}
		bytesB, bytesC := []byte{22, 23}, []byte{32, 33}
		u32B, u32C := []uint32{200, 201}, []uint32{300, 301}
		adjB, adjC := []uint32{210, 211}, []uint32{310, 311}
		rowVals := make([]columnDeclaredValue, 2, 3)
		rowVals[0] = columnDeclaredValue{
			Present:            true,
			DenseNumericVector: denseB,
			Bytes:              bytesB,
			Uint32List:         u32B,
			AdjacencyList:      adjB,
		}
		rowVals[1] = columnDeclaredValue{
			Present:            true,
			DenseNumericVector: denseC,
			Bytes:              bytesC,
			Uint32List:         u32C,
			AdjacencyList:      adjC,
		}
		fullValues := []columnDeclaredValue{
			{
				Present:            true,
				DenseNumericVector: []byte{10, 11},
				Bytes:              []byte{12, 13},
				Uint32List:         []uint32{100, 101},
				AdjacencyList:      []uint32{110, 111},
			},
			rowVals[0],
			rowVals[1],
		}
		got := cloneColumnDeclaredValuesInto(rowVals, fullValues)
		want := []columnDeclaredValue{
			{Present: true, DenseNumericVector: []byte{10, 11}, Bytes: []byte{12, 13}, Uint32List: []uint32{100, 101}, AdjacencyList: []uint32{110, 111}},
			{Present: true, DenseNumericVector: []byte{20, 21}, Bytes: []byte{22, 23}, Uint32List: []uint32{200, 201}, AdjacencyList: []uint32{210, 211}},
			{Present: true, DenseNumericVector: []byte{30, 31}, Bytes: []byte{32, 33}, Uint32List: []uint32{300, 301}, AdjacencyList: []uint32{310, 311}},
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("shifted slice fields corrupted data:\ngot:  %+v\nwant: %+v", got, want)
		}
	})

	// 3. Same-index cross-field aliasing: prev[0].Bytes overlaps values[0].StringBytes.
	t.Run("same_index_bytes_stringbytes_overlap", func(t *testing.T) {
		shared := []byte("hello-world")
		rowVals := []columnDeclaredValue{
			{Type: ColumnStoreValueBytes, Present: true, Bytes: shared},
		}
		fullValues := []columnDeclaredValue{
			{Type: ColumnStoreValueString, Present: true, Bytes: []byte("NEW-BYTES!!"), StringBytes: shared},
		}
		got := cloneColumnDeclaredValuesInto(rowVals, fullValues)
		if !bytes.Equal(got[0].Bytes, []byte("NEW-BYTES!!")) || got[0].String != "hello-world" {
			t.Fatalf("Bytes/StringBytes overlap corrupted string: bytes=%q str=%q", got[0].Bytes, got[0].String)
		}
	})

	// 4. Cross-field slab sub-slice overlap: prev[0].DenseNumericVector overlaps values[1].Bytes.
	t.Run("cross_field_slab_subslice_overlap", func(t *testing.T) {
		slab := []byte{1, 2, 3, 4, 5, 6}
		rowVals := make([]columnDeclaredValue, 1, 2)
		rowVals[0] = columnDeclaredValue{Type: ColumnStoreValueUint8Vector, Present: true, DenseNumericVector: slab[0:4]}
		fullValues := []columnDeclaredValue{
			{Type: ColumnStoreValueUint8Vector, Present: true, DenseNumericVector: []byte{9, 9, 9, 9}},
			{Type: ColumnStoreValueBytes, Present: true, Bytes: slab[2:6]},
		}
		got := cloneColumnDeclaredValuesInto(rowVals, fullValues)
		if !bytes.Equal(got[0].DenseNumericVector, []byte{9, 9, 9, 9}) || !bytes.Equal(got[1].Bytes, []byte{3, 4, 5, 6}) {
			t.Fatalf("cross-field slab overlap corrupted data: got[0]=%v got[1]=%v", got[0].DenseNumericVector, got[1].Bytes)
		}
	})

	// 5. Partial reuse where prev[0] is too small for A, while prev[1] is reusable and overlaps values[2].
	t.Run("partial_reuse_shifted_tail", func(t *testing.T) {
		vecB := []float32{2, 20}
		vecC := []float32{3, 30}
		rowVals := make([]columnDeclaredValue, 2, 3)
		rowVals[0] = columnDeclaredValue{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: vecB}
		rowVals[1] = columnDeclaredValue{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: vecC}
		fullValues := []columnDeclaredValue{
			{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: []float32{1, 2, 3, 4}},
			{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: vecB},
			{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: vecC},
		}
		got := cloneColumnDeclaredValuesInto(rowVals, fullValues)
		if !reflect.DeepEqual(got[0].Float32Vector, []float32{1, 2, 3, 4}) ||
			!reflect.DeepEqual(got[1].Float32Vector, []float32{2, 20}) ||
			!reflect.DeepEqual(got[2].Float32Vector, []float32{3, 30}) {
			t.Fatalf("partial reuse shifted tail corrupted data: %+v", got)
		}
	})

	// 6. Pre-aliased destination slices (out[0].Bytes shares backing with out[1].Bytes).
	t.Run("pre_aliased_dst_slices", func(t *testing.T) {
		shared := []byte{0, 0, 0, 0}
		out := []columnDeclaredValue{
			{Type: ColumnStoreValueBytes, Present: true, Bytes: shared},
			{Type: ColumnStoreValueBytes, Present: true, Bytes: shared},
		}
		src := []columnDeclaredValue{
			{Type: ColumnStoreValueBytes, Present: true, Bytes: []byte{1, 2, 3, 4}},
			{Type: ColumnStoreValueBytes, Present: true, Bytes: []byte{5, 6, 7, 8}},
		}
		got := cloneColumnDeclaredValuesInto(out, src)
		if !bytes.Equal(got[0].Bytes, []byte{1, 2, 3, 4}) || !bytes.Equal(got[1].Bytes, []byte{5, 6, 7, 8}) {
			t.Fatalf("pre-aliased dst slices corrupted data: got[0]=%v got[1]=%v", got[0].Bytes, got[1].Bytes)
		}
	})

	// 7. Shifted []columnDeclaredValue slice headers (out = buf[1:3], values = buf[0:3]).
	t.Run("shifted_outer_slice_headers", func(t *testing.T) {
		buf := make([]columnDeclaredValue, 4)
		buf[0] = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Int64: 1}
		buf[1] = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Int64: 2}
		buf[2] = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Int64: 3}
		got := cloneColumnDeclaredValuesInto(buf[1:3], buf[0:3])
		if got[0].Int64 != 1 || got[1].Int64 != 2 || got[2].Int64 != 3 {
			t.Fatalf("shifted outer slice headers corrupted data: %+v", got)
		}
	})
}

func BenchmarkW25PrepareTypedColumnAdapterBatchFloat32Vector(b *testing.B) {
	opts, allCols, rows := w25Float32VectorBatchFixture(256, 384, 128)
	source := newTypedColumnDeclaredRowSource(allCols, rows)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		prepared, err := prepareTypedColumnAdapterBatchFromSource(opts, source)
		if err != nil {
			b.Fatalf("prepareTypedColumnAdapterBatchFromSource: %v", err)
		}
		prepared.release()
	}
}

func BenchmarkW25CloneColumnDeclaredValuesInto(b *testing.B) {
	vec1 := make([]float32, 384)
	vec2 := make([]float32, 128)
	for i := range vec1 {
		vec1[i] = float32(i) * 0.1
	}
	for i := range vec2 {
		vec2[i] = float32(i) * 0.2
	}
	dense := make([]byte, 256)
	rawBytes := make([]byte, 128)
	u32List := []uint32{1, 2, 3, 4, 5, 6, 7, 8}
	adjList := []uint32{10, 20, 30, 40, 50, 60}
	src := []columnDeclaredValue{
		{Type: ColumnStoreValueInt64, Present: true, Int64: 42},
		{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: vec1},
		{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: vec2},
		{Type: ColumnStoreValueUint8Vector, Present: true, DenseNumericVector: dense},
		{Type: ColumnStoreValueBytes, Present: true, Bytes: rawBytes},
		{Type: ColumnStoreValueUint32List, Present: true, Uint32List: u32List},
		{Type: ColumnStoreValueAdjacencyList, Present: true, AdjacencyList: adjList},
	}

	b.Run("reuse", func(b *testing.B) {
		out := cloneColumnDeclaredValues(src)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out = cloneColumnDeclaredValuesInto(out, src)
		}
		if len(out) != len(src) {
			b.Fatalf("unexpected len %d", len(out))
		}
	})

	b.Run("fresh", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var out []columnDeclaredValue
		for i := 0; i < b.N; i++ {
			out = cloneColumnDeclaredValuesInto(nil, src)
		}
		if len(out) != len(src) {
			b.Fatalf("unexpected len %d", len(out))
		}
	})
}
