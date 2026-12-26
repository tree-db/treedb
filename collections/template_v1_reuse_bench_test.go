package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev/internal/tree"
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
	if _, ok := tx.collectionState("items").lockedReadCache["k1"]; !ok {
		tx.mu.Unlock()
		t.Fatalf("expected k1 in lockedReadCache")
	}
	bytesBeforeRelock := tx.collectionState("items").lockedReadCacheBytes
	tx.mu.Unlock()

	// Identical re-lock recording must short-circuit without consuming extra arena bytes.
	tx.RecordLockedReadDoc("items", []byte("k1"), doc1)
	tx.RecordLockedReadDoc("items", []byte("k1"), doc1)
	tx.mu.Lock()
	if got := tx.collectionState("items").lockedReadCacheBytes; got != bytesBeforeRelock {
		tx.mu.Unlock()
		t.Fatalf("identical RecordLockedReadDoc grew lockedReadCacheBytes from %d to %d", bytesBeforeRelock, got)
	}
	tx.mu.Unlock()

	// 2. RestoreRowLock downgrade from Update -> Share MUST invalidate lockedReadCache!
	tx.RestoreRowLock("items", []byte("k1"), RowLockModeShare, true)
	tx.mu.Lock()
	if _, ok := tx.collectionState("items").lockedReadCache["k1"]; ok {
		tx.mu.Unlock()
		t.Fatalf("expected k1 evicted from lockedReadCache after RestoreRowLock downgrade to Share")
	}
	tx.mu.Unlock()

	// RecordLockedReadDoc while holding only Share must be ignored.
	tx.RecordLockedReadDoc("items", []byte("k1"), doc1)
	tx.mu.Lock()
	if _, ok := tx.collectionState("items").lockedReadCache["k1"]; ok {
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
	if _, ok := tx.collectionState("items").lockedReadCache["k1"]; ok {
		tx.mu.Unlock()
		t.Fatalf("expected k1 evicted from lockedReadCache after StageReadCommittedRebase")
	}
	if _, ok := tx.collectionState("items").lockedReadCache["k2"]; !ok {
		tx.mu.Unlock()
		t.Fatalf("expected k2 still in lockedReadCache before rollback")
	}
	tx.mu.Unlock()

	// 4. RollbackToSavepoint MUST clear lockedReadCache for the collection.
	if err := tx.RollbackToSavepoint("sp1"); err != nil {
		t.Fatalf("RollbackToSavepoint: %v", err)
	}
	tx.mu.Lock()
	if len(tx.collectionState("items").lockedReadCache) != 0 {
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
	if len(tx.collectionState("items").lockedReadCache) != 0 {
		tx.mu.Unlock()
		t.Fatalf("expected lockedReadCache cleared on StageAlterMeta")
	}
	tx.mu.Unlock()
	if err := tx.Abort(); err != nil {
		t.Fatalf("tx.Abort: %v", err)
	}

	// 6. Direct non-transactional Collection write (newSeq == tx.startSeq) must
	// clear lockedReadCache on RefreshSnapshot so subsequent GetInto observes the new doc.
	txDirect, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction txDirect: %v", err)
	}
	defer func() { _ = txDirect.Abort() }()
	acquired, _, _, _, err = txDirect.LockKeyForReadCommittedRefresh(ctx, "items", []byte("k2"), RowLockModeUpdate, false, false)
	if err != nil || !acquired {
		t.Fatalf("txDirect lock k2: acquired=%v err=%v", acquired, err)
	}
	txDirect.RecordLockedReadDoc("items", []byte("k2"), doc2)

	doc2Updated := []byte(`{"id":2,"v":222}`)
	if _, err := col.Replace([]byte("k2"), doc2Updated); err != nil {
		t.Fatalf("direct col.Replace k2: %v", err)
	}
	if err := txDirect.RefreshSnapshot(); err != nil {
		t.Fatalf("txDirect RefreshSnapshot: %v", err)
	}
	got, found, err = txDirect.GetInto("items", []byte("k2"), nil)
	if err != nil || !found || !bytes.Equal(got, doc2Updated) {
		t.Fatalf("txDirect GetInto k2 after direct Replace + RefreshSnapshot: found=%v got=%q want=%q err=%v", found, got, doc2Updated, err)
	}

	// 7. Direct col.Replace on items/k2 combined with an unrelated txOther.Commit()
	// on another collection (bumping m.txnSeq without recording items/k2 in m.txnKeyVer)
	// MUST still invalidate items's lockedReadCache on RefreshSnapshot. Meanwhile,
	// committing ONLY on "other" leaves items's lockedReadCache intact.
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "other"}); err != nil {
		t.Fatalf("CreateCollection other: %v", err)
	}
	txDirect.RecordLockedReadDoc("items", []byte("k2"), doc2Updated)

	// Unrelated commit on "other" only -> items's lockedReadCache stays valid!
	txOther1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction txOther1: %v", err)
	}
	if _, err := txOther1.Insert("other", []byte("o1"), []byte(`{"v":1}`)); err != nil {
		_ = txOther1.Abort()
		t.Fatalf("txOther1 Insert: %v", err)
	}
	if err := txOther1.Commit(ctx); err != nil {
		t.Fatalf("txOther1 Commit: %v", err)
	}
	if err := txDirect.RefreshSnapshot(); err != nil {
		t.Fatalf("txDirect RefreshSnapshot after other-only commit: %v", err)
	}
	txDirect.mu.Lock()
	if _, ok := txDirect.collectionState("items").lockedReadCache["k2"]; !ok {
		txDirect.mu.Unlock()
		t.Fatalf("expected items/k2 to remain in lockedReadCache when only unrelated collection changed")
	}
	txDirect.mu.Unlock()

	// Now direct col.Replace on items/k2 PLUS unrelated commit on "other" -> MUST invalidate!
	doc2Updated2 := []byte(`{"id":2,"v":333}`)
	if _, err := col.Replace([]byte("k2"), doc2Updated2); err != nil {
		t.Fatalf("direct col.Replace k2 (2): %v", err)
	}
	txOther2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction txOther2: %v", err)
	}
	if _, err := txOther2.Insert("other", []byte("o2"), []byte(`{"v":2}`)); err != nil {
		_ = txOther2.Abort()
		t.Fatalf("txOther2 Insert: %v", err)
	}
	if err := txOther2.Commit(ctx); err != nil {
		t.Fatalf("txOther2 Commit: %v", err)
	}
	if err := txDirect.RefreshSnapshot(); err != nil {
		t.Fatalf("txDirect RefreshSnapshot after direct Replace + unrelated commit: %v", err)
	}
	got, found, err = txDirect.GetInto("items", []byte("k2"), nil)
	if err != nil || !found || !bytes.Equal(got, doc2Updated2) {
		t.Fatalf("txDirect GetInto k2 after direct Replace + unrelated commit: found=%v got=%q want=%q err=%v", found, got, doc2Updated2, err)
	}
}

var testNativeTemplateDomainSeq atomic.Uint64

func TestNativeTemplateResolverSeparatesIDAndVerifiedHashCache(t *testing.T) {
	rec, err := buildTemplateV1Record([]string{"a", "b", "c"})
	if err != nil {
		t.Fatalf("buildTemplateV1Record: %v", err)
	}
	recOther, err := buildTemplateV1Record([]string{"x", "y"})
	if err != nil {
		t.Fatalf("buildTemplateV1Record other: %v", err)
	}

	// Store only 0x02 record for ID 1; omit 0x01 hash mapping.
	store := map[string][]byte{
		string(templateV1RecordKey(1)): rec.raw,
	}
	domainKey := templateV1DomainCacheKey{dbID: 999999, incarnation: 1, baseRoot: testNativeTemplateDomainSeq.Add(1)}
	res := &nativeTemplateResolver{
		read: func(key []byte) ([]byte, error) {
			if v, ok := store[string(key)]; ok {
				return bytes.Clone(v), nil
			}
			return nil, tree.ErrKeyNotFound
		},
		admit:        func(uint64) error { return nil },
		binding:      &nativeJSONTxnBinding{},
		domainKey:    domainKey,
		hasDomainKey: true,
	}

	// Lookup by ID succeeds and caches ID -> tpl, but MUST NOT seed the hash cache.
	tpl, err := res.lookupTemplateV1(1)
	if err != nil || tpl == nil || tpl.id != 1 {
		t.Fatalf("lookupTemplateV1(1): tpl=%+v err=%v", tpl, err)
	}
	if _, err := res.lookupTemplateV1ByHash(rec.hash); !errors.Is(err, errTemplateV1TemplateNotFound) {
		t.Fatalf("expected errTemplateV1TemplateNotFound when 0x01 hash mapping is missing, got %v", err)
	}

	// Corrupt 0x01 hash mapping pointing recOther.hash -> ID 1 MUST fail hash verification.
	store[string(templateV1HashKey(recOther.hash))] = encodeTemplateV1ID(1)
	if _, err := res.lookupTemplateV1ByHash(recOther.hash); err == nil {
		t.Fatalf("expected hash mismatch error for corrupt 0x01 mapping")
	}

	// Valid 0x01 mapping succeeds and populates local/global hash cache.
	store[string(templateV1HashKey(rec.hash))] = encodeTemplateV1ID(1)
	tplByHash, err := res.lookupTemplateV1ByHash(rec.hash)
	if err != nil || tplByHash != tpl {
		t.Fatalf("lookupTemplateV1ByHash valid: got (%+v, %v), want %+v", tplByHash, err, tpl)
	}

	// Verify byte accounting counts each template once across ID and hash entries
	// and skips oversized (>64 KiB) templates.
	var cache nativeCommittedTemplateCache
	cache.storeID(domainKey, tpl)
	if _, ok := cache.lookupHash(domainKey, tpl.hash); ok {
		t.Fatalf("storeID must NOT populate lookupHash")
	}
	bytesAfterID := cache.retainedBytes
	if bytesAfterID == 0 {
		t.Fatalf("expected non-zero retainedBytes after storeID")
	}
	cache.storeHash(domainKey, tpl)
	if gotTpl, ok := cache.lookupHash(domainKey, tpl.hash); !ok || gotTpl != tpl {
		t.Fatalf("expected lookupHash hit after storeHash: got (%+v, %v)", gotTpl, ok)
	}
	if cache.retainedBytes != bytesAfterID {
		t.Fatalf("storeHash double-counted retainedBytes: got %d, want %d", cache.retainedBytes, bytesAfterID)
	}

	// Build a template >64 KiB and verify it is skipped by the committed cache.
	bigFields := make([]string, 0, 2200)
	for i := 0; i < 2200; i++ {
		bigFields = append(bigFields, fmt.Sprintf("field_%04d_%s", i, strings.Repeat("x", 24)))
	}
	bigRec, err := buildTemplateV1Record(bigFields)
	if err != nil {
		t.Fatalf("buildTemplateV1Record big: %v", err)
	}
	if len(bigRec.raw) <= nativeCommittedTemplateCacheMaxRecordSize {
		t.Fatalf("expected big record > %d bytes, got %d", nativeCommittedTemplateCacheMaxRecordSize, len(bigRec.raw))
	}
	bigParsed, err := parseTemplateV1RecordWithID(2, bigRec.raw)
	if err != nil {
		t.Fatalf("parseTemplateV1RecordWithID big: %v", err)
	}
	cache.storeID(domainKey, bigParsed.tpl)
	if _, ok := cache.lookupID(domainKey, 2); ok {
		t.Fatalf("expected >64 KiB template to be skipped by committed cache")
	}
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
