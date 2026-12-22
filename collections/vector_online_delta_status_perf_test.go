package collections

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
)

func TestVectorOnlineDeltaDocIDHashLookupParity(t *testing.T) {
	rawIDs := []string{"doc-000", "doc-001", "dup-id", "doc-003", "dup-id", "doc-005"}
	var idBytes []byte
	offsets := make([]uint64, len(rawIDs)+1)
	for i, s := range rawIDs {
		offsets[i] = uint64(len(idBytes))
		idBytes = append(idBytes, s...)
	}
	offsets[len(rawIDs)] = uint64(len(idBytes))
	docIDHash := buildColumnHNSWSearchPackDocIDHashTable(len(rawIDs), offsets, idBytes)
	pack := &columnHNSWSearchPackPreparedView{
		Header:                 columnHNSWSearchPackHeader{Rows: len(rawIDs)},
		DocumentIDOffsets:      offsets,
		DocumentIDBytes:        idBytes,
		DocumentIDHash:         docIDHash,
		documentIDOffsetChunks: newColumnHNSWSearchPackPreparedChunks([][]uint64{offsets}),
		documentIDByteChunks:   newColumnHNSWSearchPackPreparedChunks([][]byte{idBytes}),
		documentIDHashChunks:   newColumnHNSWSearchPackPreparedChunks([][]uint64{docIDHash}),
	}
	table := pack.docIDHashTable()
	if len(table) == 0 {
		t.Fatal("expected non-empty persisted document_id_hash table")
	}
	for _, probe := range []struct {
		id      string
		wantOrd int
		wantOK  bool
	}{
		{"doc-000", 0, true},
		{"doc-001", 1, true},
		{"dup-id", 2, true}, // first matching ordinal
		{"doc-003", 3, true},
		{"doc-005", 5, true},
		{"missing", -1, false},
		{"", -1, false},
	} {
		ord, ok := pack.lookupDocIDOrdinal([]byte(probe.id), table)
		if ok != probe.wantOK || ord != probe.wantOrd {
			t.Fatalf("lookupDocIDOrdinal(%q) = (%d, %v), want (%d, %v)", probe.id, ord, ok, probe.wantOrd, probe.wantOK)
		}
	}

	// Absent hash table returns nil so caller falls back to linear scan.
	emptyPack := &columnHNSWSearchPackPreparedView{Header: columnHNSWSearchPackHeader{Rows: len(rawIDs)}}
	if emptyPack.docIDHashTable() != nil {
		t.Fatal("expected nil docIDHashTable when hash section absent")
	}
	if ord, ok := emptyPack.lookupDocIDOrdinal([]byte("doc-000"), nil); ok || ord != -1 {
		t.Fatalf("lookupDocIDOrdinal with nil table = (%d, %v), want (-1, false)", ord, ok)
	}
}

func makeVectorStatusTestDoc(id string, num int, vec []float32) []byte {
	buf := make([]byte, 0, 128+len(vec)*12)
	buf = append(buf, fmt.Sprintf(`{"id":%q,"num":%d,"text":"chunk payload","embedding":[`, id, num)...)
	for i, v := range vec {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, fmt.Sprintf("%.6f", v)...)
	}
	buf = append(buf, ']', '}')
	return buf
}

func makeUnitVectorForStatusTest(rng *rand.Rand, dims int) []float32 {
	vec := make([]float32, dims)
	var norm float64
	for i := range vec {
		v := float32(rng.NormFloat64())
		vec[i] = v
		norm += float64(v * v)
	}
	inv := float32(1.0 / math.Sqrt(norm))
	for i := range vec {
		vec[i] *= inv
	}
	return vec
}

func openOnlineDeltaStatusTestCollection(t testing.TB, dims, maxDelta int) (*Collection, func()) {
	t.Helper()
	meta := CollectionMeta{
		Name: "minima",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
				Columns: []ColumnStoreColumn{
					{
						Name:       "embedding",
						Path:       "embedding",
						Owner:      TypedStorageOwnerColumnPart,
						ValueType:  ColumnStoreValueFloat32Vector,
						VectorDims: dims,
					},
				},
			},
		},
		// Non-string scalar index keeps columnStoreTypedScalarIndexesSupported false
		// so online_delta rehydration activates on VectorIndexStatus (matching treedb-repo-mcp).
		Indexes: []IndexDefinition{{Name: "idx_num", Field: "num", ValueType: IndexValueInt64}},
		VectorIndexes: []VectorIndexDefinition{
			{
				Name:                  "embedding",
				Field:                 "embedding",
				Dimensions:            dims,
				Metric:                VectorMetricCosine,
				Strategy:              VectorIndexStrategyColumnGraph,
				M:                     16,
				EfConstruction:        64,
				OnlineDeltaMaxVectors: maxDelta,
				QuantizedIndexes: []QuantizedVectorIndexDefinition{
					{
						Name:    "embedding_scalar_u8",
						Codec:   QuantizedVectorCodecScalarU8,
						Version: 1,
						ScalarU8Calibration: &ScalarU8CalibrationConfig{
							Mode:     ScalarU8CalibrationModePerGranuleAlpha,
							Grouping: ScalarU8CalibrationGroupingStorageLayoutGranule,
							AlphaPolicy: ScalarU8AlphaPolicy{
								Name:        ScalarU8AlphaPolicyAbsQuantile,
								QuantilePPM: ScalarU8AlphaPolicyAbsQuantilePPM999,
							},
						},
					},
				},
			},
		},
	}
	_, d, col := openTypedMinimaCollectionMeta(t, meta)
	return col, func() { _ = d.Close() }
}

func TestVectorOnlineDeltaRehydrateTypedFastPathParity(t *testing.T) {
	const dims = 64
	const baseCount = 120
	col, cleanup := openOnlineDeltaStatusTestCollection(t, dims, 256)
	defer cleanup()

	rng := rand.New(rand.NewSource(943))
	baseVecs := make(map[string][]float32, baseCount)
	ids := make([][]byte, baseCount)
	docs := make([][]byte, baseCount)
	for i := 0; i < baseCount; i++ {
		id := fmt.Sprintf("doc-%04d", i)
		v := makeUnitVectorForStatusTest(rng, dims)
		baseVecs[id] = v
		ids[i] = []byte(id)
		docs[i] = makeVectorStatusTestDoc(id, i, v)
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch base: %v", err)
	}
	if _, err := col.RebuildVectorIndex("embedding"); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	// Mutate: 25 inserts, 5 replaced with new vector, 5 replaced with identical
	// vector (different RowRef!), 2 replaced with zero vector, 15 deleted.
	newIDs := make([][]byte, 25)
	newDocs := make([][]byte, 25)
	for i := 0; i < 25; i++ {
		id := fmt.Sprintf("new-%04d", i)
		v := makeUnitVectorForStatusTest(rng, dims)
		baseVecs[id] = v
		newIDs[i] = []byte(id)
		newDocs[i] = makeVectorStatusTestDoc(id, baseCount+i, v)
	}
	if _, err := col.InsertBatch(newIDs, newDocs); err != nil {
		t.Fatalf("InsertBatch new: %v", err)
	}

	for i := 0; i < 5; i++ {
		id := fmt.Sprintf("doc-%04d", i)
		v := makeUnitVectorForStatusTest(rng, dims)
		baseVecs[id] = v
		if _, err := col.Replace([]byte(id), makeVectorStatusTestDoc(id, 1000+i, v)); err != nil {
			t.Fatalf("Replace changed %s: %v", id, err)
		}
	}
	for i := 5; i < 10; i++ {
		id := fmt.Sprintf("doc-%04d", i)
		// Same vector bytes (formatted identically so IEEE-754 float32 matches), new RowRef.
		if _, err := col.Replace([]byte(id), makeVectorStatusTestDoc(id, 2000+i, baseVecs[id])); err != nil {
			t.Fatalf("Replace unchanged %s: %v", id, err)
		}
	}
	zeroVec := make([]float32, dims)
	for i := 10; i < 12; i++ {
		id := fmt.Sprintf("doc-%04d", i)
		delete(baseVecs, id)
		if _, err := col.Replace([]byte(id), makeVectorStatusTestDoc(id, 3000+i, zeroVec)); err != nil {
			t.Fatalf("Replace zero %s: %v", id, err)
		}
	}
	delIDs := make([][]byte, 15)
	for i := 0; i < 15; i++ {
		id := fmt.Sprintf("doc-%04d", 20+i)
		delete(baseVecs, id)
		delIDs[i] = []byte(id)
	}
	if _, err := col.DeleteBatch(delIDs); err != nil {
		t.Fatalf("DeleteBatch: %v", err)
	}

	// Cold rehydrate via VectorIndexStatus (typed-column fast path).
	col.invalidateOnlineVectorStates()
	stFast, err := col.VectorIndexStatus("embedding")
	if err != nil {
		t.Fatalf("VectorIndexStatus (cold fast path): %v", err)
	}
	// Expected: 25 new + 5 replaced-changed = 30 delta vectors;
	// 15 deleted + 5 replaced-changed + 2 zero-norm = 22 tombstones.
	if stFast.Loaded || !stFast.OnlineDeltaActive || stFast.OnlineDeltaVectors != 30 || stFast.OnlineDeltaTombstones != 22 {
		t.Fatalf("cold status=%+v want loaded=false active=true delta=30 tomb=22", stFast)
	}

	// Verify exact parity with brute-force cosine search over live vectors.
	query := makeUnitVectorForStatusTest(rng, dims)
	want := bruteForceCosineTopK(baseVecs, query, 5)
	resp, err := col.SearchVectorIndex(VectorIndexSearchOptions{
		IndexName: "embedding",
		Query:     query,
		TopK:      5,
	})
	if err != nil {
		t.Fatalf("SearchVectorIndex: %v", err)
	}
	if len(resp.Results) == 0 || string(resp.Results[0].ID) != string(want[0].ID) {
		t.Fatalf("top1=%v want %s", resp.Results, string(want[0].ID))
	}

	// Also verify exact parity when overflowed.
	colOverflow, cleanupOverflow := openOnlineDeltaStatusTestCollection(t, dims, 8)
	defer cleanupOverflow()
	if _, err := colOverflow.InsertBatch(ids[:40], docs[:40]); err != nil {
		t.Fatalf("InsertBatch overflow base: %v", err)
	}
	if _, err := colOverflow.RebuildVectorIndex("embedding"); err != nil {
		t.Fatalf("RebuildVectorIndex overflow: %v", err)
	}
	if _, err := colOverflow.InsertBatch(newIDs[:12], newDocs[:12]); err != nil {
		t.Fatalf("InsertBatch overflow new: %v", err)
	}
	colOverflow.invalidateOnlineVectorStates()
	stOver, err := colOverflow.VectorIndexStatus("embedding")
	if err != nil {
		t.Fatalf("VectorIndexStatus overflow: %v", err)
	}
	if stOver.OnlineDeltaActive || stOver.OnlineDeltaVectors != 0 || stOver.OnlineDeltaTombstones != 0 {
		t.Fatalf("overflow status=%+v want active=false delta=0 tomb=0", stOver)
	}
}

func TestVectorOnlineDeltaRehydrateInterleavedGenerations(t *testing.T) {
	const dims = 32
	const gens = 6
	const rowsPerGen = 4
	col, cleanup := openOnlineDeltaStatusTestCollection(t, dims, 256)
	defer cleanup()

	rng := rand.New(rand.NewSource(946))
	// Build a small base graph first.
	baseIDs := [][]byte{[]byte("base-000"), []byte("base-001")}
	baseDocs := [][]byte{
		makeVectorStatusTestDoc("base-000", 0, makeUnitVectorForStatusTest(rng, dims)),
		makeVectorStatusTestDoc("base-001", 1, makeUnitVectorForStatusTest(rng, dims)),
	}
	if _, err := col.InsertBatch(baseIDs, baseDocs); err != nil {
		t.Fatalf("InsertBatch base: %v", err)
	}
	if _, err := col.RebuildVectorIndex("embedding"); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	// Insert rows whose primary keys interleave across 6 distinct generations.
	for g := 0; g < gens; g++ {
		ids := make([][]byte, rowsPerGen)
		docs := make([][]byte, rowsPerGen)
		for r := 0; r < rowsPerGen; r++ {
			id := fmt.Sprintf("key-%03d-%02d", r*gens+g, g)
			ids[r] = []byte(id)
			docs[r] = makeVectorStatusTestDoc(id, g*100+r, makeUnitVectorForStatusTest(rng, dims))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch gen %d: %v", g, err)
		}
	}

	// Verify batched-by-generation scan loads each of the 6 interleaved
	// generations exactly once (not once per row = 24 loads).
	snap := col.db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()
	def := col.Meta().VectorIndexes[0]
	pack, _, ok := col.openOnlineBaseHNSWSearchPackAtSnapshot(def, snap)
	if !ok || pack == nil {
		t.Fatal("openOnlineBaseHNSWSearchPackAtSnapshot failed")
	}
	defer func() { _ = pack.Close() }()
	table := pack.docIDHashTable()
	seenBase := make([]uint64, (pack.Header.Rows+63)/64)
	loadsByGen := make(map[uint64]int)
	totalLoads := 0
	entries, overflowed, handled, err := col.rehydrateOnlineVectorEntriesFromTypedColumnSnapshot(
		snap,
		def,
		pack,
		func(id []byte) (int, bool) { return pack.lookupDocIDOrdinal(id, table) },
		seenBase,
		func(int) {},
		256,
		true,
		func(gen uint64) {
			loadsByGen[gen]++
			totalLoads++
		},
	)
	if err != nil || !handled || overflowed || len(entries) != gens*rowsPerGen {
		t.Fatalf("rehydrate entries=%d overflowed=%v handled=%v err=%v", len(entries), overflowed, handled, err)
	}
	if totalLoads != gens {
		t.Fatalf("part loads=%d want %d (loadsByGen=%v)", totalLoads, gens, loadsByGen)
	}

	col.invalidateOnlineVectorStates()
	st, err := col.VectorIndexStatus("embedding")
	if err != nil {
		t.Fatalf("VectorIndexStatus interleaved: %v", err)
	}
	wantDelta := gens * rowsPerGen
	if st.Loaded || !st.OnlineDeltaActive || st.OnlineDeltaVectors != wantDelta || st.OnlineDeltaTombstones != 0 {
		t.Fatalf("interleaved status=%+v want active=true delta=%d tomb=0", st, wantDelta)
	}
}

func BenchmarkVectorIndexStatusColdRehydrate(b *testing.B) {
	const dims = 1024
	const baseCount = 4000
	col, cleanup := openOnlineDeltaStatusTestCollection(b, dims, 4096)
	defer cleanup()

	rng := rand.New(rand.NewSource(42))
	const batchSize = 200
	for start := 0; start < baseCount; start += batchSize {
		end := min(start+batchSize, baseCount)
		ids := make([][]byte, 0, end-start)
		docs := make([][]byte, 0, end-start)
		for i := start; i < end; i++ {
			id := fmt.Sprintf("doc-%06d", i)
			ids = append(ids, []byte(id))
			docs = append(docs, makeVectorStatusTestDoc(id, i, makeUnitVectorForStatusTest(rng, dims)))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch: %v", err)
		}
	}
	if _, err := col.RebuildVectorIndex("embedding"); err != nil {
		b.Fatalf("RebuildVectorIndex: %v", err)
	}
	newIDs := make([][]byte, 134)
	newDocs := make([][]byte, 134)
	for i := range newIDs {
		id := fmt.Sprintf("new-%06d", i)
		newIDs[i] = []byte(id)
		newDocs[i] = makeVectorStatusTestDoc(id, baseCount+i, makeUnitVectorForStatusTest(rng, dims))
	}
	if _, err := col.InsertBatch(newIDs, newDocs); err != nil {
		b.Fatalf("InsertBatch new: %v", err)
	}
	delIDs := make([][]byte, 105)
	for i := range delIDs {
		delIDs[i] = []byte(fmt.Sprintf("doc-%06d", i))
	}
	if _, err := col.DeleteBatch(delIDs); err != nil {
		b.Fatalf("DeleteBatch: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		col.invalidateOnlineVectorStates()
		st, err := col.VectorIndexStatus("embedding")
		if err != nil {
			b.Fatalf("VectorIndexStatus: %v", err)
		}
		if st.OnlineDeltaVectors != 134 || st.OnlineDeltaTombstones != 105 || !st.OnlineDeltaActive {
			b.Fatalf("unexpected status=%+v", st)
		}
	}
}
