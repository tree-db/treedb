package collections

import (
	"bytes"
	"errors"
	"sync"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	"treedb.dev/internal/memtable"
)

func nativeTemplateV1Fixture(t testing.TB, dir string) (*treedb.DB, *CollectionManager, *Collection, func() error) {
	t.Helper()
	owner, err := treedb.Open(nativeTypedGroupOptions(dir))
	if err != nil {
		t.Fatal(err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatal(err)
	}
	m := NewCollectionManager(backend)
	var once sync.Once
	var closeErr error
	closeAll := func() error { once.Do(func() { closeErr = errors.Join(m.Close(), owner.Close()) }); return closeErr }
	t.Cleanup(func() {
		if err := closeAll(); err != nil {
			t.Error(err)
		}
	})
	if _, err := m.CreateCollection(&CollectionMeta{
		Name:    "docs_tpl",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}); err != nil {
		t.Fatal(err)
	}
	c, err := m.OpenCollection("docs_tpl")
	if err != nil {
		t.Fatal(err)
	}
	var enc TemplateV1Encoder
	encoded, err := enc.EncodeDocument([]string{"tenant", "kind", "count"}, []any{"acme", "event", int64(42)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("doc1")}, [][]byte{encoded}, &enc); err != nil {
		t.Fatal(err)
	}
	return owner, m, c, closeAll
}

func TestOpenCollectionFastPathDropRecreate(t *testing.T) {
	_, m, c1, _ := nativeCatalogFixture(t, t.TempDir(), true)
	inc1 := c1.nativeIncarnation

	// Warm cache hit returns matching incarnation & metadata.
	c1Warm, err := m.OpenCollection("docs")
	if err != nil {
		t.Fatalf("warm open: %v", err)
	}
	if c1Warm.nativeIncarnation != inc1 || !c1.SameCachedCatalog(c1Warm) {
		t.Fatalf("warm open mismatch: inc1=%d got=%d", inc1, c1Warm.nativeIncarnation)
	}

	// Drop must invalidate warm cache and return ErrCollectionNotFound.
	if _, err := m.DropCollection("docs"); err != nil {
		t.Fatalf("drop: %v", err)
	}
	if _, err := m.OpenCollection("docs"); !errors.Is(err, ErrCollectionNotFound) {
		t.Fatalf("open after drop: got %v, want ErrCollectionNotFound", err)
	}

	// Recreate with same name must observe new incarnation and new metadata.
	if _, err := m.CreateCollection(&CollectionMeta{
		Name:    "docs",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("recreate: %v", err)
	}
	c2, err := m.OpenCollection("docs")
	if err != nil {
		t.Fatalf("open after recreate: %v", err)
	}
	if c2.nativeIncarnation == inc1 {
		t.Fatalf("recreated collection reused incarnation %d", inc1)
	}
	if c1.SameCachedCatalog(c2) {
		t.Fatal("stale handle matched recreated collection")
	}
	c2Warm, err := m.OpenCollection("docs")
	if err != nil {
		t.Fatalf("warm open after recreate: %v", err)
	}
	if !c2.SameCachedCatalog(c2Warm) {
		t.Fatal("warm open after recreate mismatched")
	}
}

func TestOpenCollectionFastPathSchemaAlter(t *testing.T) {
	_, m, c, _ := nativeCatalogFixture(t, t.TempDir(), true)

	// Warm open before schema change.
	warm1, err := m.OpenCollection("docs")
	if err != nil {
		t.Fatalf("warm1: %v", err)
	}
	if len(warm1.MetaView().Indexes) != 0 {
		t.Fatalf("unexpected initial indexes: %v", warm1.MetaView().Indexes)
	}

	// Alter schema by creating an index.
	if _, err := c.CreateIndex(IndexDefinition{Name: "tenant", Field: "tenant", ValueType: IndexValueString}); err != nil {
		t.Fatalf("create index: %v", err)
	}

	// OpenCollection must immediately reflect new schema (not stale cached meta).
	after, err := m.OpenCollection("docs")
	if err != nil {
		t.Fatalf("after create index: %v", err)
	}
	if got := len(after.MetaView().Indexes); got != 1 {
		t.Fatalf("after create index: got %d indexes, want 1", got)
	}
	if after.MetaView().Indexes[0].Name != "tenant" {
		t.Fatalf("after create index: got name %q, want tenant", after.MetaView().Indexes[0].Name)
	}

	// Warm open after schema change must match new schema.
	afterWarm, err := m.OpenCollection("docs")
	if err != nil {
		t.Fatalf("after warm: %v", err)
	}
	if len(afterWarm.MetaView().Indexes) != 1 || afterWarm.MetaView().Indexes[0].Name != "tenant" {
		t.Fatalf("warm open after alter returned stale indexes: %v", afterWarm.MetaView().Indexes)
	}

	// Drop index and verify again.
	if _, err := after.DropIndex("tenant"); err != nil {
		t.Fatalf("drop index: %v", err)
	}
	afterDrop, err := m.OpenCollection("docs")
	if err != nil {
		t.Fatalf("after drop index: %v", err)
	}
	if got := len(afterDrop.MetaView().Indexes); got != 0 {
		t.Fatalf("after drop index: got %d indexes, want 0", got)
	}

	// Verify data written remains readable.
	doc, err := bson.Marshal(bson.D{{Key: "tenant", Value: "acme"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := afterDrop.Insert([]byte("k1"), doc); err != nil {
		t.Fatal(err)
	}
	if got, err := afterDrop.Get([]byte("k1")); err != nil || !bytes.Equal(got, doc) {
		t.Fatalf("get after alter: got=%x err=%v", got, err)
	}
}

func TestOpenCollectionFastPathConcurrentInvalidation(t *testing.T) {
	_, m, initial, _ := nativeCatalogFixture(t, t.TempDir(), true)

	type expectedPhase struct {
		dropped bool
		indexes int
		prevInc uint64
	}

	const readers = 6
	const iterations = 40
	var wg sync.WaitGroup
	errCh := make(chan error, readers+1)
	stop := make(chan struct{})

	// Background readers continuously exercise OpenCollection concurrently with DDL/drop/recreate.
	for range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				col, err := m.OpenCollection("docs")
				if err != nil {
					if errors.Is(err, ErrCollectionNotFound) {
						continue
					}
					select {
					case errCh <- err:
					default:
					}
					return
				}
				meta := col.MetaView()
				if meta.Name != "docs" {
					select {
					case errCh <- errors.New("unexpected collection name: " + meta.Name):
					default:
					}
					return
				}
			}
		}()
	}

	// Coordinated verifier reader: after each catalog change, wait for this reader
	// to observe the exact expected state before the writer advances to the next change.
	phaseCh := make(chan expectedPhase)
	ackCh := make(chan error)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for phase := range phaseCh {
			col, err := m.OpenCollection("docs")
			if phase.dropped {
				if !errors.Is(err, ErrCollectionNotFound) {
					ackCh <- errors.New("expected ErrCollectionNotFound after drop, got: " + errString(err))
					return
				}
				ackCh <- nil
				continue
			}
			if err != nil {
				ackCh <- err
				return
			}
			meta := col.MetaView()
			if meta.Name != "docs" {
				ackCh <- errors.New("unexpected collection name: " + meta.Name)
				return
			}
			if len(meta.Indexes) != phase.indexes {
				ackCh <- errors.New("unexpected index count after catalog change")
				return
			}
			if phase.indexes == 1 && meta.Indexes[0].Name != "tenant" {
				ackCh <- errors.New("unexpected index name: " + meta.Indexes[0].Name)
				return
			}
			if phase.prevInc != 0 && col.nativeIncarnation == phase.prevInc {
				ackCh <- errors.New("recreated collection reused previous incarnation")
				return
			}
			ackCh <- nil
		}
	}()

	verify := func(p expectedPhase) error {
		phaseCh <- p
		return <-ackCh
	}

	curInc := initial.nativeIncarnation
	var writerErr error
	for i := range iterations {
		if i%2 == 0 {
			col, err := m.OpenCollection("docs")
			if err != nil {
				writerErr = err
				break
			}
			if _, err := col.CreateIndex(IndexDefinition{Name: "tenant", Field: "tenant", ValueType: IndexValueString}); err != nil {
				writerErr = err
				break
			}
			if err := verify(expectedPhase{indexes: 1}); err != nil {
				writerErr = err
				break
			}
			if _, err := col.DropIndex("tenant"); err != nil {
				writerErr = err
				break
			}
			if err := verify(expectedPhase{indexes: 0}); err != nil {
				writerErr = err
				break
			}
		} else {
			prevInc := curInc
			if _, err := m.DropCollection("docs"); err != nil {
				writerErr = err
				break
			}
			if err := verify(expectedPhase{dropped: true}); err != nil {
				writerErr = err
				break
			}
			if _, err := m.CreateCollection(&CollectionMeta{
				Name:    "docs",
				Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
			}); err != nil {
				writerErr = err
				break
			}
			if err := verify(expectedPhase{indexes: 0, prevInc: prevInc}); err != nil {
				writerErr = err
				break
			}
			recreated, err := m.OpenCollection("docs")
			if err != nil {
				writerErr = err
				break
			}
			curInc = recreated.nativeIncarnation
		}
	}
	close(phaseCh)
	close(stop)
	wg.Wait()

	if writerErr != nil {
		t.Fatalf("concurrent invalidation failed: %v", writerErr)
	}
	select {
	case err := <-errCh:
		t.Fatalf("concurrent OpenCollection failed: %v", err)
	default:
	}
}

func errString(err error) string {
	if err == nil {
		return "<nil>"
	}
	return err.Error()
}

func TestTemplateV1LookupAndValueCorrectness(t *testing.T) {
	_, m, _, _ := nativeTemplateV1Fixture(t, t.TempDir())
	read, err := m.nativeJSON.Capture("docs_tpl")
	if err != nil {
		t.Fatal(err)
	}
	defer read.Close()

	// Warm template lookup via lookupTemplateV1 (populates templateCache).
	tpl1, err := read.lookupTemplateV1(1)
	if err != nil {
		t.Fatalf("cold lookupTemplateV1: %v", err)
	}
	tpl2, err := read.lookupTemplateV1(1)
	if err != nil {
		t.Fatalf("warm lookupTemplateV1: %v", err)
	}
	if tpl1 != tpl2 {
		t.Fatal("warm lookupTemplateV1 did not return cached pointer")
	}

	// Verify templateValue returns consistent bytes without corrupting read.domain.
	savedDomain := read.domain
	admit := func(uint64) error { return nil }
	val1, err := read.templateValue(templateV1RecordKey(1), admit)
	if err != nil {
		t.Fatalf("templateValue 1: %v", err)
	}
	if read.domain != savedDomain {
		t.Fatal("templateValue mutated read.domain")
	}
	val2, err := read.templateValue(templateV1RecordKey(1), admit)
	if err != nil {
		t.Fatalf("templateValue 2: %v", err)
	}
	if !bytes.Equal(val1, val2) {
		t.Fatalf("templateValue mismatch: %x vs %x", val1, val2)
	}
	// Missing key returns ErrKeyNotFound and restores domain.
	if _, err := read.templateValue(templateV1RecordKey(9999), admit); err == nil {
		t.Fatal("expected error for missing template key")
	}
	if read.domain != savedDomain {
		t.Fatal("templateValue mutated read.domain on error")
	}
}

var (
	benchTemplatePtr   *templateV1Template
	benchTemplateBytes []byte
)

func BenchmarkNativeTemplateLookup(b *testing.B) {
	_, m, _, _ := nativeTemplateV1Fixture(b, b.TempDir())
	read, err := m.nativeJSON.Capture("docs_tpl")
	if err != nil {
		b.Fatal(err)
	}
	defer read.Close()

	// Warm template cache.
	if _, err := read.lookupTemplateV1(1); err != nil {
		b.Fatal(err)
	}
	key := templateV1RecordKey(1)
	admit := func(uint64) error { return nil }

	b.Run("lookupTemplateV1_warm", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			tpl, err := read.lookupTemplateV1(1)
			if err != nil {
				b.Fatal(err)
			}
			benchTemplatePtr = tpl
		}
	})

	b.Run("templateValue_warm", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			raw, err := read.templateValue(key, admit)
			if err != nil {
				b.Fatal(err)
			}
			benchTemplateBytes = raw
		}
	})

	_ = memtable.COWAllocationCharge(0)
}
