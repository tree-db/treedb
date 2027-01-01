package query

import (
	"context"
	"fmt"
	"math"
	"testing"

	"treedb.dev/collections"
)

func TestTryLookupColumnarSemiJoin_Int64DomainSet(t *testing.T) {
	mgr, cleanup := w2HardeningOpenDB(t)
	defer cleanup()

	fCol := w2HardeningCreateColumnarCollection(t, mgr, "ord_fk_items", []collections.ColumnStoreColumn{
		{Name: "fk", Path: "fk", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "label", Path: "label", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
	})

	// Flush 2 disjoint parts: part 0 in [-1000, -1], part 1 in [1000, 1999].
	var ids0 [][]byte
	var docs0 [][]byte
	for i := -1000; i < 0; i++ {
		ids0 = append(ids0, []byte(fmt.Sprintf("n%04d", -i)))
		docs0 = append(docs0, []byte(fmt.Sprintf(`{"fk":%d,"label":"neg_%d"}`, i, -i)))
	}
	if _, err := fCol.InsertBatch(ids0, docs0); err != nil {
		t.Fatalf("InsertBatch part 0: %v", err)
	}
	if err := fCol.Flush(); err != nil {
		t.Fatalf("Flush part 0: %v", err)
	}

	var ids1 [][]byte
	var docs1 [][]byte
	for i := 1000; i < 2000; i++ {
		ids1 = append(ids1, []byte(fmt.Sprintf("p%04d", i)))
		docs1 = append(docs1, []byte(fmt.Sprintf(`{"fk":%d,"label":"pos_%d"}`, i, i)))
	}
	if _, err := fCol.InsertBatch(ids1, docs1); err != nil {
		t.Fatalf("InsertBatch part 1: %v", err)
	}
	if err := fCol.Flush(); err != nil {
		t.Fatalf("Flush part 1: %v", err)
	}

	// Build 120 unique integer keys spanning [1000, 1238] (evens only),
	// well above the legacy 64-key cliff, completely disjoint from part 0!
	uniqueKeys := make([]Value, 120)
	for i := range uniqueKeys {
		uniqueKeys[i] = Int64Value(int64(1000 + i*2))
	}
	spec := &LookupSpec{
		ForeignCollection: "ord_fk_items",
		LocalField:        "fk",
		ForeignField:      "fk",
		ForeignFields:     []string{"label"},
		As:                "joined",
		JoinKind:          JoinLeft,
	}
	cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}
	var stats ExecutionStats
	matches, handled, err := cp.tryLookupColumnarSemiJoin(
		context.Background(), fCol, fCol.MetaView(), spec, uniqueKeys,
		func(Value) bool { return true },
		false, collections.RLSResolvedRead{}, 2, 0, 0, &stats,
	)
	if err != nil {
		t.Fatalf("tryLookupColumnarSemiJoin >64 int64: %v", err)
	}
	if !handled {
		t.Fatal("expected >64 int64 keys to be handled via Int64DomainSet")
	}
	if len(matches) != 120 {
		t.Fatalf("got %d matches want 120", len(matches))
	}
	if stats.PrimaryDocsRead != 0 {
		t.Fatalf("expected 0 primary docs read, got %d", stats.PrimaryDocsRead)
	}
	if stats.PartsPruned == 0 {
		t.Fatalf("expected part 0 to be zone-pruned via [minKey,maxKey], got stats=%+v", stats)
	}

	// Verify wide-span > math.MaxUint32 falls back cleanly (handled == false).
	wideKeys := make([]Value, 70)
	for i := 0; i < 69; i++ {
		wideKeys[i] = Int64Value(int64(i))
	}
	wideKeys[69] = Int64Value(math.MaxInt64)
	_, handledWide, err := cp.tryLookupColumnarSemiJoin(
		context.Background(), fCol, fCol.MetaView(), spec, wideKeys,
		func(Value) bool { return true },
		false, collections.RLSResolvedRead{}, 2, 0, 0, &ExecutionStats{},
	)
	if err != nil || handledWide {
		t.Fatalf("wide span: got (%v,%v) want (false,nil)", handledWide, err)
	}

	// Verify >64 string keys fall back cleanly (handled == false).
	strKeys := make([]Value, 70)
	for i := range strKeys {
		strKeys[i] = StringValue(fmt.Sprintf("k%d", i))
	}
	_, handledStr, err := cp.tryLookupColumnarSemiJoin(
		context.Background(), fCol, fCol.MetaView(), spec, strKeys,
		func(Value) bool { return true },
		false, collections.RLSResolvedRead{}, 2, 0, 0, &ExecutionStats{},
	)
	if err != nil || handledStr {
		t.Fatalf("string >64: got (%v,%v) want (false,nil)", handledStr, err)
	}
}

func BenchmarkColumnarSemiJoin_500kKeys(b *testing.B) {
	mgr, cleanup := w2HardeningOpenDB(b)
	defer cleanup()

	fCol := w2HardeningCreateColumnarCollection(b, mgr, "bench_fk", []collections.ColumnStoreColumn{
		{Name: "fk", Path: "fk", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "v", Path: "v", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
	})
	const foreignRows = 50_000
	ids := make([][]byte, foreignRows)
	docs := make([][]byte, foreignRows)
	for i := 0; i < foreignRows; i++ {
		ids[i] = []byte(fmt.Sprintf("r%06d", i))
		docs[i] = []byte(fmt.Sprintf(`{"fk":%d,"v":%d}`, i*2, i))
	}
	if _, err := fCol.InsertBatch(ids, docs); err != nil {
		b.Fatal(err)
	}
	if err := fCol.Flush(); err != nil {
		b.Fatal(err)
	}
	const numKeys = 500_000
	keys := make([]Value, numKeys)
	for i := 0; i < numKeys; i++ {
		keys[i] = Int64Value(int64(i * 2))
	}
	spec := &LookupSpec{
		ForeignCollection: "bench_fk",
		LocalField:        "fk",
		ForeignField:      "fk",
		ForeignFields:     []string{"v"},
		As:                "joined",
		JoinKind:          JoinLeft,
	}
	cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		matches, handled, err := cp.tryLookupColumnarSemiJoin(
			context.Background(), fCol, fCol.MetaView(), spec, keys,
			func(Value) bool { return true },
			false, collections.RLSResolvedRead{}, 2, 0, 0, &ExecutionStats{},
		)
		if err != nil || !handled || len(matches) != foreignRows {
			b.Fatalf("unexpected bench result: len=%d handled=%v err=%v", len(matches), handled, err)
		}
	}
}
