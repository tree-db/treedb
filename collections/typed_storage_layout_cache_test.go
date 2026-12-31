package collections

import (
	"fmt"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	backenddb "treedb.dev/engine/db"
)

func newTestWideColumnCollection(tb testing.TB, dir string, colCount int) (*CollectionManager, *Collection) {
	tb.Helper()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		tb.Fatalf("open db: %v", err)
	}
	tb.Cleanup(func() { _ = db.Close() })
	mgr := NewCollectionManager(db)
	tb.Cleanup(func() { _ = mgr.Close() })

	cols := make([]ColumnStoreColumn, 0, colCount)
	for i := 0; i < colCount; i++ {
		if i%3 == 0 {
			cols = append(cols, ColumnStoreColumn{
				Name:       fmt.Sprintf("str_%03d", i),
				Path:       fmt.Sprintf("str_%03d", i),
				Owner:      TypedStorageOwnerColumnPart,
				ValueType:  ColumnStoreValueString,
				Dictionary: true,
			})
		} else {
			cols = append(cols, ColumnStoreColumn{
				Name:      fmt.Sprintf("int_%03d", i),
				Path:      fmt.Sprintf("int_%03d", i),
				Owner:     TypedStorageOwnerColumnPart,
				ValueType: ColumnStoreValueInt64,
			})
		}
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "hits_wide",
		Options: CollectionOptions{
			Engine:        EngineHybrid,
			PrimaryLayout: PrimaryLayoutRow,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadFull,
				Columns:         cols,
			},
		},
	}); err != nil {
		tb.Fatalf("create wide collection: %v", err)
	}
	col, err := mgr.OpenCollection("hits_wide")
	if err != nil {
		tb.Fatalf("open wide collection: %v", err)
	}
	return mgr, col
}

func TestCachedTypedStorageLayout_SteadyStateZeroAllocAndInvalidation(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	mgr, col := newTestWideColumnCollection(t, dir, 105)

	// Warm both Collection and CollectionManager caches.
	c1, err := col.CachedTypedStorageLayout()
	if err != nil {
		t.Fatalf("col.CachedTypedStorageLayout: %v", err)
	}
	if c1 == nil || !c1.Layout.Enabled || len(c1.Layout.Fields) != 105 {
		t.Fatalf("unexpected cached layout: %+v", c1)
	}
	resolved, err := ResolveTypedStorageLayout(col.Meta())
	if err != nil {
		t.Fatalf("ResolveTypedStorageLayout: %v", err)
	}
	if !reflect.DeepEqual(c1.Layout, resolved) {
		t.Fatalf("cached layout differs from ResolveTypedStorageLayout")
	}

	// Steady-state calls must return the exact same pointer and perform 0 allocs.
	c2, err := col.CachedTypedStorageLayout()
	if err != nil {
		t.Fatalf("second col.CachedTypedStorageLayout: %v", err)
	}
	if c1 != c2 {
		t.Fatalf("expected pointer reuse on steady-state col.CachedTypedStorageLayout (%p != %p)", c1, c2)
	}

	m1, ok := mgr.CachedTypedStorageLayout("hits_wide")
	if !ok || m1 == nil || !reflect.DeepEqual(m1.Layout, resolved) {
		t.Fatalf("mgr.CachedTypedStorageLayout failed: ok=%v m1=%+v", ok, m1)
	}
	m2, ok := mgr.CachedTypedStorageLayout("hits_wide")
	if !ok || m1 != m2 {
		t.Fatalf("expected pointer reuse on steady-state mgr.CachedTypedStorageLayout (%p != %p)", m1, m2)
	}

	// Lookup helpers must match fields accurately.
	f, ok := c1.FieldByPath("str_000")
	if !ok || f.Name != "str_000" || !f.Dictionary || f.ValueType != ColumnStoreValueString {
		t.Fatalf("FieldByPath(str_000) = (%+v, %v)", f, ok)
	}
	f, ok = c1.FieldByPathUnique("int_001")
	if !ok || f.Name != "int_001" || f.ValueType != ColumnStoreValueInt64 {
		t.Fatalf("FieldByPathUnique(int_001) = (%+v, %v)", f, ok)
	}
	f, ok = c1.ColumnPartFieldByPathOrName("str_003")
	if !ok || f.Owner != TypedStorageOwnerColumnPart {
		t.Fatalf("ColumnPartFieldByPathOrName(str_003) = (%+v, %v)", f, ok)
	}
	if _, ok := c1.FieldByPath("does_not_exist"); ok {
		t.Fatalf("unexpected hit for missing field")
	}

	// Verify 0 allocs/op on steady-state cached reads.
	var sink *CachedTypedStorageLayout
	colAllocs := testing.AllocsPerRun(50, func() {
		sink, _ = col.CachedTypedStorageLayout()
	})
	if colAllocs != 0 {
		t.Fatalf("col.CachedTypedStorageLayout allocs/op = %.2f, want 0", colAllocs)
	}
	mgrAllocs := testing.AllocsPerRun(50, func() {
		sink, _ = mgr.CachedTypedStorageLayout("hits_wide")
	})
	if mgrAllocs != 0 {
		t.Fatalf("mgr.CachedTypedStorageLayout allocs/op = %.2f, want 0", mgrAllocs)
	}
	_ = sink

	// DDL mutation (CreateIndex replaces CollectionMeta snapshot) must invalidate
	// the cached layout pointer immediately.
	if _, err := col.CreateIndex(IndexDefinition{
		Name:      "idx_int_001",
		Field:     "int_001",
		ValueType: IndexValueInt64,
	}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}
	c3, err := col.CachedTypedStorageLayout()
	if err != nil {
		t.Fatalf("col.CachedTypedStorageLayout after CreateIndex: %v", err)
	}
	if c3 == c1 {
		t.Fatalf("expected col.CachedTypedStorageLayout pointer refresh after DDL")
	}
	m3, ok := mgr.CachedTypedStorageLayout("hits_wide")
	if !ok || m3 == m1 {
		t.Fatalf("expected mgr.CachedTypedStorageLayout pointer refresh after DDL (ok=%v)", ok)
	}

	// Missing / dropped collection returns false from manager.
	if _, ok := mgr.CachedTypedStorageLayout("missing_col"); ok {
		t.Fatalf("expected false for missing collection")
	}
	if _, err := mgr.DropCollection("hits_wide"); err != nil {
		t.Fatalf("DropCollection: %v", err)
	}
	if _, ok := mgr.CachedTypedStorageLayout("hits_wide"); ok {
		t.Fatalf("expected false after DropCollection")
	}
}

func TestCachedTypedStorageLayout_AliasConflictDetection(t *testing.T) {
	// Field A has Name="x", Path="y"; Field B has Name="z", Path="x".
	// FieldByPathUnique("y") must reject because A's Name ("x") conflicts with B's Path ("x").
	layout := TypedStorageLayout{
		Collection: "alias_test",
		Enabled:    true,
		Fields: []TypedStorageField{
			{Name: "x", Path: "y", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueInt64},
			{Name: "z", Path: "x", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueInt64},
			{Name: "ok", Path: "ok", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueInt64},
		},
	}
	cached := NewCachedTypedStorageLayoutForRead(layout)
	if _, ok := cached.FieldByPathUnique("y"); ok {
		t.Fatalf("expected alias conflict on path 'y' (Name='x' collides with another field's Path='x')")
	}
	if _, ok := cached.FieldByPathUnique("x"); ok {
		t.Fatalf("expected alias conflict on path 'x'")
	}
	if f, ok := cached.FieldByPathUnique("ok"); !ok || f.Name != "ok" {
		t.Fatalf("expected unique field 'ok', got (%+v, %v)", f, ok)
	}
}

func TestCachedTypedStorageLayout_ConcurrentDDLAndReadsRace(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	mgr, col := newTestWideColumnCollection(t, dir, 32)

	var wg sync.WaitGroup
	stop := make(chan struct{})

	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				cl, err := col.CachedTypedStorageLayout()
				if err == nil && cl != nil {
					_, _ = cl.FieldByPath("int_001")
					_, _ = cl.FieldByPathUnique("str_000")
					_, _ = cl.ColumnPartFieldByPathOrName("str_003")
				}
				if ml, ok := mgr.CachedTypedStorageLayout("hits_wide"); ok && ml != nil {
					_, _ = ml.FieldByNameOrPath("str_000")
				}
			}
		}()
	}

	for i := 0; i < 6; i++ {
		idxName := fmt.Sprintf("idx_race_%d", i)
		if _, err := col.CreateIndex(IndexDefinition{
			Name:      idxName,
			Field:     fmt.Sprintf("int_%03d", i*3+1),
			ValueType: IndexValueInt64,
		}); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("CreateIndex %s: %v", idxName, err)
		}
		if _, err := col.DropIndex(idxName); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("DropIndex %s: %v", idxName, err)
		}
	}

	close(stop)
	wg.Wait()
}

func BenchmarkCachedTypedStorageLayout_105Cols_AB(b *testing.B) {
	dir := filepath.Join(b.TempDir(), "db")
	mgr, col := newTestWideColumnCollection(b, dir, 105)

	// Warm cache before cached sub-benchmarks.
	if _, err := col.CachedTypedStorageLayout(); err != nil {
		b.Fatalf("warm col cache: %v", err)
	}
	if _, ok := mgr.CachedTypedStorageLayout("hits_wide"); !ok {
		b.Fatalf("warm mgr cache failed")
	}

	b.Run("Uncached_MetaAndResolveTypedStorageLayout", func(b *testing.B) {
		b.ReportAllocs()
		var sink TypedStorageField
		for i := 0; i < b.N; i++ {
			layout, err := ResolveTypedStorageLayout(col.Meta())
			if err != nil {
				b.Fatal(err)
			}
			fieldByPath := make(map[string]TypedStorageField, len(layout.Fields))
			for _, f := range layout.Fields {
				fieldByPath[f.Path] = f
			}
			sink = fieldByPath["str_000"]
		}
		_ = sink
	})

	b.Run("Cached_ColCachedTypedStorageLayout", func(b *testing.B) {
		b.ReportAllocs()
		var sink TypedStorageField
		for i := 0; i < b.N; i++ {
			cached, err := col.CachedTypedStorageLayout()
			if err != nil {
				b.Fatal(err)
			}
			sink, _ = cached.FieldByPath("str_000")
		}
		_ = sink
	})

	b.Run("Cached_MgrCachedTypedStorageLayout", func(b *testing.B) {
		b.ReportAllocs()
		var sink TypedStorageField
		for i := 0; i < b.N; i++ {
			cached, ok := mgr.CachedTypedStorageLayout("hits_wide")
			if !ok {
				b.Fatal("missing")
			}
			sink, _ = cached.FieldByPath("str_000")
		}
		_ = sink
	})
}
