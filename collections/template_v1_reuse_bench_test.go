package collections

import (
	"bytes"
	"context"
	"sync"
	"testing"
)

func TestRowSchemaCompileCacheReuseAndMutationSafety(t *testing.T) {
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "balance", Type: RowColInt64},
			{Name: "owner", Type: RowColString, Nullable: true},
		},
		OrderedPrimaryKeyIDs: true,
	}

	c1, err := compileRowSchemaCached(schema)
	if err != nil {
		t.Fatalf("compileRowSchemaCached 1: %v", err)
	}
	c2, err := compileRowSchemaCached(copyRowSchema(schema))
	if err != nil {
		t.Fatalf("compileRowSchemaCached 2: %v", err)
	}
	if c1 != c2 {
		t.Fatalf("expected cache reuse across equal RowSchema copies")
	}

	// Mutating caller-owned schema in place must NOT return stale compiled metadata.
	mutated := copyRowSchema(schema)
	mutated.Columns[1].Name = "amount"
	c3, err := compileRowSchemaCached(mutated)
	if err != nil {
		t.Fatalf("compileRowSchemaCached mutated: %v", err)
	}
	if c3 == c1 {
		t.Fatalf("mutated RowSchema unexpectedly hit stale cache entry")
	}
	if _, ok := c3.colByName["amount"]; !ok {
		t.Fatalf("expected compiled mutated schema to contain 'amount'")
	}

	// Concurrent reads must be race-free.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				target := schema
				if (idx+i)%2 == 1 {
					target = mutated
				}
				got, err := compileRowSchemaCached(target)
				if err != nil {
					t.Errorf("concurrent compileRowSchemaCached: %v", err)
					return
				}
				if got == nil || len(got.sortedFields) != 3 {
					t.Errorf("unexpected compiled schema: %+v", got)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestTemplateV1RecordCacheReuseAndImmutability(t *testing.T) {
	fields := []string{"balance", "id", "owner", "updated_at"}
	built1, err := buildTemplateV1Record(fields)
	if err != nil {
		t.Fatalf("buildTemplateV1Record 1: %v", err)
	}
	built2, err := buildTemplateV1Record([]string{"balance", "id", "owner", "updated_at"})
	if err != nil {
		t.Fatalf("buildTemplateV1Record 2: %v", err)
	}
	if built1.hash != built2.hash || !bytes.Equal(built1.raw, built2.raw) {
		t.Fatalf("buildTemplateV1Record mismatch")
	}

	// Parse with ID must reuse immutable template metadata across calls.
	rec1, err := parseTemplateV1RecordWithID(7, built1.raw)
	if err != nil {
		t.Fatalf("parseTemplateV1RecordWithID 1: %v", err)
	}
	rec2, err := parseTemplateV1RecordWithID(7, built1.raw)
	if err != nil {
		t.Fatalf("parseTemplateV1RecordWithID 2: %v", err)
	}
	if rec1.tpl != rec2.tpl {
		t.Fatalf("expected parseTemplateV1RecordWithID cache hit to reuse immutable *templateV1Template")
	}
	if len(rec1.tpl.jsonFieldPrefixes) != len(fields) {
		t.Fatalf("expected %d jsonFieldPrefixes, got %d", len(fields), len(rec1.tpl.jsonFieldPrefixes))
	}

	// id == 0 must still fail, and malformed raw must fail before id == 0.
	if _, err := parseTemplateV1RecordWithID(0, built1.raw); err == nil {
		t.Fatalf("expected error for id=0")
	}
	if _, err := parseTemplateV1RecordWithID(0, []byte("BAD!")); err == nil {
		t.Fatalf("expected error for malformed record")
	}

	// Raw parser cache reuse.
	raw1, err := parseTemplateV1Record(built1.raw)
	if err != nil {
		t.Fatalf("parseTemplateV1Record 1: %v", err)
	}
	raw2, err := parseTemplateV1Record(built1.raw)
	if err != nil {
		t.Fatalf("parseTemplateV1Record 2: %v", err)
	}
	if raw1.tpl != raw2.tpl {
		t.Fatalf("expected parseTemplateV1Record cache hit to reuse immutable *templateV1Template")
	}

	// Concurrent parse/build must be race-free.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				r, err := parseTemplateV1RecordWithID(7, built1.raw)
				if err != nil || r.tpl == nil || len(r.tpl.fields) != len(fields) {
					t.Errorf("concurrent parseTemplateV1RecordWithID: r=%+v err=%v", r, err)
					return
				}
				b, err := buildTemplateV1Record(fields)
				if err != nil || b.hash != built1.hash {
					t.Errorf("concurrent buildTemplateV1Record: err=%v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestTxnMetaViewAndDefensiveCopyIsolation(t *testing.T) {
	mgr := openNativeTxnTestManager(t)
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "balance", Type: RowColInt64},
		},
		OrderedPrimaryKeyIDs: true,
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "accounts",
		Options: CollectionOptions{
			Engine:         EngineRow,
			DocumentFormat: DocumentFormatTemplateV1,
			RowSchema:      schema,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("accounts")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Public Collection.Meta() must remain defensively copied.
	pubColMeta := col.Meta()
	pubColMeta.Options.RowSchema.Columns[1].Name = "corrupted_col_meta"
	if got := col.Meta().Options.RowSchema.Columns[1].Name; got != "balance" {
		t.Fatalf("Collection.Meta() was not defensively copied: got %q", got)
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Public tx.Meta() must remain defensively copied.
	pubTxMeta, err := tx.Meta("accounts")
	if err != nil {
		t.Fatalf("tx.Meta: %v", err)
	}
	pubTxMeta.Options.RowSchema.Columns[1].Name = "corrupted_tx_meta"

	// tx.MetaView() must observe the uncorrupted schema.
	viewMeta, err := tx.MetaView("accounts")
	if err != nil {
		t.Fatalf("tx.MetaView: %v", err)
	}
	if got := viewMeta.Options.RowSchema.Columns[1].Name; got != "balance" {
		t.Fatalf("tx.MetaView corrupted by tx.Meta mutation: got %q", got)
	}
}

func TestTxnLockedReadCacheInvalidationRules(t *testing.T) {
	mgr := openNativeTxnTestManager(t)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "items"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	ctx := context.Background()
	doc1 := []byte(`{"id":1,"v":10}`)
	doc2 := []byte(`{"id":2,"v":20}`)
	if _, err := col.Insert([]byte("k1"), doc1); err != nil {
		t.Fatalf("Insert k1: %v", err)
	}
	if _, err := col.Insert([]byte("k2"), doc2); err != nil {
		t.Fatalf("Insert k2: %v", err)
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// 1. Lock k1 with RowLockModeUpdate and record via RecordLockedReadDoc using a scratch buffer.
	acquired, _, _, _, err := tx.LockKeyForReadCommittedRefresh(ctx, "items", []byte("k1"), RowLockModeUpdate, false, false)
	if err != nil || !acquired {
		t.Fatalf("LockKeyForReadCommittedRefresh k1: acquired=%v err=%v", acquired, err)
	}
	scratch := append([]byte(nil), doc1...)
	tx.RecordLockedReadDoc("items", []byte("k1"), scratch)
	// Overwrite caller scratch to prove deep-copy (zero aliasing).
	copy(scratch, []byte(`{"id":1,"v":99}`))

	got, found, err := tx.GetInto("items", []byte("k1"), nil)
	if err != nil || !found || !bytes.Equal(got, doc1) {
		t.Fatalf("GetInto k1 after RecordLockedReadDoc: found=%v got=%q err=%v", found, got, err)
	}
	tx.mu.Lock()
	if _, ok := tx.collections["items"].lockedReadCache["k1"]; !ok {
		tx.mu.Unlock()
		t.Fatalf("expected k1 in lockedReadCache")
	}
	tx.mu.Unlock()

	// 2. RestoreRowLock downgrade from Update -> Share MUST invalidate lockedReadCache!
	tx.RestoreRowLock("items", []byte("k1"), RowLockModeShare, true)
	tx.mu.Lock()
	if _, ok := tx.collections["items"].lockedReadCache["k1"]; ok {
		tx.mu.Unlock()
		t.Fatalf("expected k1 evicted from lockedReadCache after RestoreRowLock downgrade to Share")
	}
	tx.mu.Unlock()

	// RecordLockedReadDoc while holding only Share must be ignored.
	tx.RecordLockedReadDoc("items", []byte("k1"), doc1)
	tx.mu.Lock()
	if _, ok := tx.collections["items"].lockedReadCache["k1"]; ok {
		tx.mu.Unlock()
		t.Fatalf("RecordLockedReadDoc must not cache under RowLockModeShare")
	}
	tx.mu.Unlock()

	// 3. Re-upgrade to Update, cache k1 and k2, verify StageReadCommittedRebase invalidates k1.
	acquired, _, _, _, err = tx.LockKeyForReadCommittedRefresh(ctx, "items", []byte("k1"), RowLockModeUpdate, false, false)
	if err != nil || !acquired {
		t.Fatalf("re-lock k1: acquired=%v err=%v", acquired, err)
	}
	acquired, _, _, _, err = tx.LockKeyForReadCommittedRefresh(ctx, "items", []byte("k2"), RowLockModeUpdate, false, false)
	if err != nil || !acquired {
		t.Fatalf("lock k2: acquired=%v err=%v", acquired, err)
	}
	tx.RecordLockedReadDoc("items", []byte("k1"), doc1)
	tx.RecordLockedReadDoc("items", []byte("k2"), doc2)

	if err := tx.Savepoint("sp1"); err != nil {
		t.Fatalf("Savepoint: %v", err)
	}
	matched, changed, err := tx.StageReadCommittedRebase("items", []byte("k1"), func(cur []byte) ([]byte, bool, error) {
		return []byte(`{"id":1,"v":11}`), true, nil
	})
	if err != nil || !matched || !changed {
		t.Fatalf("StageReadCommittedRebase: matched=%v changed=%v err=%v", matched, changed, err)
	}
	tx.mu.Lock()
	if _, ok := tx.collections["items"].lockedReadCache["k1"]; ok {
		tx.mu.Unlock()
		t.Fatalf("expected k1 evicted from lockedReadCache after StageReadCommittedRebase")
	}
	if _, ok := tx.collections["items"].lockedReadCache["k2"]; !ok {
		tx.mu.Unlock()
		t.Fatalf("expected k2 still in lockedReadCache before rollback")
	}
	tx.mu.Unlock()

	// 4. RollbackToSavepoint MUST clear lockedReadCache for the collection.
	if err := tx.RollbackToSavepoint("sp1"); err != nil {
		t.Fatalf("RollbackToSavepoint: %v", err)
	}
	tx.mu.Lock()
	if len(tx.collections["items"].lockedReadCache) != 0 {
		tx.mu.Unlock()
		t.Fatalf("expected lockedReadCache cleared on RollbackToSavepoint")
	}
	tx.mu.Unlock()

	// 5. StageAlterMeta MUST clear lockedReadCache.
	tx.RecordLockedReadDoc("items", []byte("k2"), doc2)
	metaView, err := tx.MetaView("items")
	if err != nil {
		t.Fatalf("MetaView: %v", err)
	}
	if err := tx.StageAlterMeta("items", metaView); err != nil {
		t.Fatalf("StageAlterMeta: %v", err)
	}
	tx.mu.Lock()
	if len(tx.collections["items"].lockedReadCache) != 0 {
		tx.mu.Unlock()
		t.Fatalf("expected lockedReadCache cleared on StageAlterMeta")
	}
	tx.mu.Unlock()
}

func BenchmarkCompileRowSchemaReuse(b *testing.B) {
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "balance", Type: RowColInt64},
			{Name: "owner", Type: RowColString},
			{Name: "active", Type: RowColBool},
			{Name: "score", Type: RowColFloat64, Nullable: true},
		},
		OrderedPrimaryKeyIDs: true,
	}
	compiled, err := compileRowSchema(schema)
	if err != nil {
		b.Fatalf("compileRowSchema: %v", err)
	}
	rec, err := parseTemplateV1RecordWithID(1, compiled.templateRecord.raw)
	if err != nil {
		b.Fatalf("parseTemplateV1RecordWithID: %v", err)
	}
	resolver := &templateV1MemoryResolver{
		templatesByID:   map[uint64]*templateV1Template{1: rec.tpl},
		templatesByHash: map[[32]byte]*templateV1Template{rec.hash: rec.tpl},
	}
	row := []RowValue{
		RowInt64(42),
		RowInt64(1000),
		RowString("alice"),
		RowBool(true),
		RowFloat64(99.5),
	}
	docs, _, err := encodeSlottedTD1DRows(compiled, 1, [][]RowValue{row}, []int{0}, 128)
	if err != nil {
		b.Fatalf("encodeSlottedTD1DRows: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := validateTemplateV1DocumentsAgainstRowSchema(docs, schema, nil, resolver); err != nil {
			b.Fatalf("validateTemplateV1DocumentsAgainstRowSchema: %v", err)
		}
	}
}

func BenchmarkTemplateV1ParseReuse(b *testing.B) {
	fields := []string{"active", "balance", "id", "owner", "score", "updated_at"}
	rec, err := buildTemplateV1Record(fields)
	if err != nil {
		b.Fatalf("buildTemplateV1Record: %v", err)
	}

	b.Run("parseTemplateV1RecordWithID", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			parsed, err := parseTemplateV1RecordWithID(1, rec.raw)
			if err != nil || parsed.tpl == nil {
				b.Fatalf("parseTemplateV1RecordWithID: %v", err)
			}
		}
	})

	b.Run("buildTemplateV1Record", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			built, err := buildTemplateV1Record(fields)
			if err != nil || built.fieldCount != len(fields) {
				b.Fatalf("buildTemplateV1Record: %v", err)
			}
		}
	})
}
