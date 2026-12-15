package collections

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/txnhistory"
)

func TestNativeBulkPreimageScratchClearAndCapEnforcement(t *testing.T) {
	// Use a private scratch instance so inspecting cleared backing arrays
	// after reset() never aliases or races with the global sync.Pool.
	s := &nativeBulkPreimageScratch{}

	idBuf := s.allocIDArena(64)
	copy(idBuf, bytes.Repeat([]byte("k"), 64))
	nameBuf := s.nameKey("test_col")
	if string(nameBuf) != "test_col" {
		t.Fatalf("nameKey = %q, want test_col", nameBuf)
	}

	prim := s.allocPrimary(8)
	prim[0] = memtable.COWMutation{Key: []byte("k0"), Value: []byte("v0")}
	add := s.allocAdditional(4)
	add = append(add, nativeJSONDomainChange{name: "index/a", entries: prim})
	_ = add
	addMuts := s.allocAdditionalMuts(8)
	addMuts[0] = memtable.COWMutation{Key: []byte("sk0")}
	effs := s.allocEffects(8, false)
	effs[0] = txnhistory.Effect{Key: []byte("k0"), End: []byte("k1")}
	deps := s.allocDependencies(8)
	deps[0] = txnhistory.Dependency{Key: []byte("k0"), End: []byte("k1")}
	uChecks := s.allocUniqueChecks(4)
	uChecks = append(uChecks, nativeBulkUniqueCheck{domainName: "index/u", indexName: "u"})
	_ = uChecks
	uEnd := s.allocUniqueEndArena(32)
	uEnd = append(uEnd, []byte("end")...)
	_ = uEnd
	pEntries := s.allocPrimaryEntries(8)
	pEntries[0] = directBufferedRootEntry{key: []byte("k0"), value: []byte("v0")}
	isEntries := s.allocIndexStateEntries(4)
	isEntries = append(isEntries, directBufferedRootEntry{key: []byte("k0"), value: []byte("st0")})
	_ = isEntries
	secPlans := s.allocSecondaryPlans(4)
	secPlans = append(secPlans, directBufferedSecondaryRootPlan{rootName: "r", indexName: "i"})
	_ = secPlans
	secEntries := s.allocSecondaryEntries(8)
	secEntries = append(secEntries, directBufferedSecondaryRootEntry{key: []byte("sk0")})
	_ = secEntries
	secArena := s.allocSecondaryArena(64)
	secArena = append(secArena, []byte("sec")...)
	_ = secArena
	rNames := s.allocRootNames(4)
	rNames = append(rNames, "root0")
	_ = rNames
	pols := s.allocPolicies(4)
	pols = append(pols, 1)
	_ = pols

	// Oversized requests must NOT overwrite or grow the pooled backing arrays
	// past their caps.
	bigID := s.allocIDArena(nativeBulkScratchMaxIDBytes + 1)
	if len(bigID) != nativeBulkScratchMaxIDBytes+1 {
		t.Fatalf("oversized idArena len=%d", len(bigID))
	}
	if cap(s.idArena) > nativeBulkScratchMaxIDBytes {
		t.Fatalf("pooled idArena cap=%d exceeded max %d", cap(s.idArena), nativeBulkScratchMaxIDBytes)
	}
	bigPrim := s.allocPrimary(nativeBulkScratchMaxPrimary + 1)
	if len(bigPrim) != nativeBulkScratchMaxPrimary+1 {
		t.Fatalf("oversized primary len=%d", len(bigPrim))
	}
	if cap(s.primary) > nativeBulkScratchMaxPrimary {
		t.Fatalf("pooled primary cap=%d exceeded max %d", cap(s.primary), nativeBulkScratchMaxPrimary)
	}
	bigEff := s.allocEffects(nativeBulkScratchMaxEffects+1, false)
	if len(bigEff) != nativeBulkScratchMaxEffects+1 {
		t.Fatalf("oversized effects len=%d", len(bigEff))
	}
	if cap(s.effects) > nativeBulkScratchMaxEffects {
		t.Fatalf("pooled effects cap=%d exceeded max %d", cap(s.effects), nativeBulkScratchMaxEffects)
	}
	bigDeps := s.allocDependencies(nativeBulkScratchMaxDependencies + 1)
	if len(bigDeps) != nativeBulkScratchMaxDependencies+1 {
		t.Fatalf("oversized dependencies len=%d", len(bigDeps))
	}
	if cap(s.dependencies) > nativeBulkScratchMaxDependencies {
		t.Fatalf("pooled dependencies cap=%d exceeded max %d", cap(s.dependencies), nativeBulkScratchMaxDependencies)
	}
	bigSecEntries := s.allocSecondaryEntries(nativeBulkScratchMaxSecondaryEntries + 1)
	if cap(bigSecEntries) < nativeBulkScratchMaxSecondaryEntries+1 {
		t.Fatalf("oversized secondaryEntries cap=%d", cap(bigSecEntries))
	}
	if cap(s.secondaryEntries) > nativeBulkScratchMaxSecondaryEntries {
		t.Fatalf("pooled secondaryEntries cap=%d exceeded max %d", cap(s.secondaryEntries), nativeBulkScratchMaxSecondaryEntries)
	}
	bigSecArena := s.allocSecondaryArena(nativeBulkScratchMaxSecondaryArena + 1)
	if cap(bigSecArena) < nativeBulkScratchMaxSecondaryArena+1 {
		t.Fatalf("oversized secondaryArena cap=%d", cap(bigSecArena))
	}
	if cap(s.secondaryArena) > nativeBulkScratchMaxSecondaryArena {
		t.Fatalf("pooled secondaryArena cap=%d exceeded max %d", cap(s.secondaryArena), nativeBulkScratchMaxSecondaryArena)
	}

	// Capture backing arrays before reset and verify reset() clears every
	// pointer-bearing slot so no GC roots remain pinned in sync.Pool.
	primBack := s.primary[:cap(s.primary)]
	addBack := s.additional[:cap(s.additional)]
	addMutsBack := s.additionalMuts[:cap(s.additionalMuts)]
	effsBack := s.effects[:cap(s.effects)]
	depsBack := s.dependencies[:cap(s.dependencies)]
	uChecksBack := s.uniqueChecks[:cap(s.uniqueChecks)]
	pEntriesBack := s.primaryEntries[:cap(s.primaryEntries)]
	isEntriesBack := s.indexStateEntries[:cap(s.indexStateEntries)]
	secPlansBack := s.secondaryPlans[:cap(s.secondaryPlans)]
	secEntriesBack := s.secondaryEntries[:cap(s.secondaryEntries)]
	rNamesBack := s.rootNames[:cap(s.rootNames)]

	s.reset()

	if primBack[0].Key != nil || primBack[0].Value != nil {
		t.Fatalf("primary[0] not cleared on reset: %+v", primBack[0])
	}
	if addBack[0].name != "" || addBack[0].entries != nil {
		t.Fatalf("additional[0] not cleared on reset: %+v", addBack[0])
	}
	if addMutsBack[0].Key != nil {
		t.Fatalf("additionalMuts[0] not cleared on reset: %+v", addMutsBack[0])
	}
	if effsBack[0].Key != nil || effsBack[0].End != nil {
		t.Fatalf("effects[0] not cleared on reset: %+v", effsBack[0])
	}
	if depsBack[0].Key != nil || depsBack[0].End != nil {
		t.Fatalf("dependencies[0] not cleared on reset: %+v", depsBack[0])
	}
	if uChecksBack[0].domainName != "" || uChecksBack[0].indexName != "" {
		t.Fatalf("uniqueChecks[0] not cleared on reset: %+v", uChecksBack[0])
	}
	if pEntriesBack[0].key != nil || pEntriesBack[0].value != nil {
		t.Fatalf("primaryEntries[0] not cleared on reset: %+v", pEntriesBack[0])
	}
	if isEntriesBack[0].key != nil || isEntriesBack[0].value != nil {
		t.Fatalf("indexStateEntries[0] not cleared on reset: %+v", isEntriesBack[0])
	}
	if secPlansBack[0].rootName != "" || secPlansBack[0].indexName != "" {
		t.Fatalf("secondaryPlans[0] not cleared on reset: %+v", secPlansBack[0])
	}
	if secEntriesBack[0].key != nil {
		t.Fatalf("secondaryEntries[0] not cleared on reset: %+v", secEntriesBack[0])
	}
	if rNamesBack[0] != "" {
		t.Fatalf("rootNames[0] not cleared on reset: %q", rNamesBack[0])
	}

	// Verify pool get/release round-trip without double-put.
	pooled := getNativeBulkPreimageScratch()
	defer func() { pooled.release() }()
	_ = pooled.allocPrimary(4)
	_ = pooled.allocEffects(4, false)
}

func TestNativeBulkPreimageDoubleCloseIdempotent(t *testing.T) {
	_, _, _, col := openNativeBulkInsertTestDB(t, treedb.StandaloneCOWMemtableLimits())
	ids, docs := buildNativeBulkBSONBatch(t, 1, 64, 16)
	pre, err := prepareNativeBulkInsertPreimageOwned(col.nativeJSON, col.name, ids, docs, true, true, false, 0)
	if err != nil || pre == nil {
		t.Fatalf("prepareNativeBulkInsertPreimageOwned: pre=%v err=%v", pre, err)
	}
	pre.Close()
	// Second Close must be a safe no-op without double-putting pooled scratch.
	pre.Close()
}

func TestNativeBulkPreimagePoolReuseVaryingSizesAndErrors(t *testing.T) {
	_, _, manager, col := openNativeBulkInsertTestDB(t, treedb.StandaloneCOWMemtableLimits())

	// Also create a primary-only BSON collection (idx=0) and an indexed JSON
	// collection (persists index-state entries) to exercise every scratch path.
	if _, err := manager.CreateCollection(&CollectionMeta{
		Name:    "bulk_primary_only",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
	}); err != nil {
		t.Fatalf("create primary-only collection: %v", err)
	}
	primaryCol, err := manager.OpenCollection("bulk_primary_only")
	if err != nil {
		t.Fatalf("open primary-only collection: %v", err)
	}

	if _, err := manager.CreateCollection(&CollectionMeta{
		Name:    "bulk_json_idx",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		Indexes: []IndexDefinition{
			{Name: "tag_1", Field: "tag", ValueType: IndexValueString},
		},
	}); err != nil {
		t.Fatalf("create json collection: %v", err)
	}
	jsonCol, err := manager.OpenCollection("bulk_json_idx")
	if err != nil {
		t.Fatalf("open json collection: %v", err)
	}

	expectedBSON := make(map[string][]byte)
	expectedPrimary := make(map[string][]byte)
	expectedJSON := make(map[string][]byte)

	batchSizes := []int{2, 17, 300, 64, 512, 5}
	seq := 0
	for bIdx, sz := range batchSizes {
		ids, docs := buildNativeBulkBSONBatch(t, bIdx+1, sz, 24)
		// Reverse every other batch so sortedItemOrderByKeyPooled runs.
		if bIdx%2 == 1 {
			for l, r := 0, len(ids)-1; l < r; l, r = l+1, r-1 {
				ids[l], ids[r] = ids[r], ids[l]
				docs[l], docs[r] = docs[r], docs[l]
			}
		}

		// Record ground-truth copies before inserting.
		for i := range ids {
			expectedBSON[string(ids[i])] = bytes.Clone(docs[i])
		}

		// Exercise both with-stats and without-stats paths, plus owned values.
		if bIdx%2 == 0 {
			if _, _, err := col.InsertBatchWithStats(ids, docs); err != nil {
				t.Fatalf("batch %d InsertBatchWithStats: %v", bIdx, err)
			}
		} else {
			backing := make([]byte, 0, sz*160)
			ownedDocs := make([][]byte, sz)
			for i, d := range docs {
				st := len(backing)
				backing = append(backing, d...)
				ownedDocs[i] = backing[st:len(backing):len(backing)]
			}
			if _, err := col.InsertBatchValidatedBSONOwnedNoResultIDs(ids, ownedDocs, uint64(cap(backing))); err != nil {
				t.Fatalf("batch %d InsertBatchValidatedBSONOwnedNoResultIDs: %v", bIdx, err)
			}
		}

		// Mutate caller's input IDs/docs immediately after commit to catch any
		// accidental aliasing into retained COW or pooled state.
		for i := range ids {
			for j := range ids[i] {
				ids[i][j] ^= 0xff
			}
		}

		// Inject error paths between valid batches to verify clean pool
		// recovery on duplicate ID, unique conflict, and empty ID errors.
		dupIDs, dupDocs := buildNativeBulkBSONBatch(t, 100+bIdx, 8, 8)
		dupIDs[4] = bytes.Clone(dupIDs[1])
		if _, err := col.InsertBatchValidatedBSON(dupIDs, dupDocs); !errors.Is(err, ErrDuplicateDocumentID) {
			t.Fatalf("batch %d duplicate ID err=%v want ErrDuplicateDocumentID", bIdx, err)
		}

		uniqIDs, uniqDocs := buildNativeBulkBSONBatch(t, 200+bIdx, 8, 8)
		// Force duplicate email on rows 2 and 6.
		conflictDoc, err := bson.Marshal(bson.D{
			{Key: "_id", Value: string(uniqIDs[6])},
			{Key: "age", Value: int64(42)},
			{Key: "email", Value: fmt.Sprintf("user-%02d-%07d@example.com", 200+bIdx, 2)},
			{Key: "city", Value: "austin"},
		})
		if err != nil {
			t.Fatalf("marshal conflict doc: %v", err)
		}
		uniqDocs[6] = conflictDoc
		if _, err := col.InsertBatchValidatedBSON(uniqIDs, uniqDocs); !errors.Is(err, ErrUniqueIndexConflict) {
			t.Fatalf("batch %d unique conflict err=%v want ErrUniqueIndexConflict", bIdx, err)
		}

		// Primary-only BSON batch (idx=0 fast path).
		pIDs, pDocs := buildNativeBulkBSONBatch(t, 300+bIdx, sz, 16)
		for i := range pIDs {
			expectedPrimary[string(pIDs[i])] = bytes.Clone(pDocs[i])
		}
		if _, err := primaryCol.InsertBatchValidatedBSON(pIDs, pDocs); err != nil {
			t.Fatalf("batch %d primary-only insert: %v", bIdx, err)
		}

		// Indexed JSON batch (exercises indexStateEntries pooling).
		jIDs := make([][]byte, sz)
		jDocs := make([][]byte, sz)
		for i := 0; i < sz; i++ {
			id := fmt.Sprintf("j-%04d-%04d", bIdx, i)
			doc := fmt.Sprintf(`{"_id":%q,"tag":"t-%03d","seq":%d}`, id, (seq+i)%32, seq+i)
			jIDs[i] = []byte(id)
			jDocs[i] = []byte(doc)
			expectedJSON[id] = []byte(doc)
		}
		seq += sz
		if _, err := jsonCol.InsertBatch(jIDs, jDocs); err != nil {
			t.Fatalf("batch %d json insert: %v", bIdx, err)
		}
	}

	// Verify every committed document and secondary index lookup is bit-identical.
	for id, want := range expectedBSON {
		got, err := col.Get([]byte(id))
		if err != nil {
			t.Fatalf("col.Get(%q): err=%v", id, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("col.Get(%q) mismatch: got %d bytes, want %d bytes", id, len(got), len(want))
		}
	}
	for id, want := range expectedPrimary {
		got, err := primaryCol.Get([]byte(id))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("primaryCol.Get(%q): err=%v equal=%v", id, err, bytes.Equal(got, want))
		}
	}
	for id, want := range expectedJSON {
		got, err := jsonCol.Get([]byte(id))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("jsonCol.Get(%q): err=%v equal=%v", id, err, bytes.Equal(got, want))
		}
	}
	gotTag, err := jsonCol.FindByIndex("tag_1", "t-001")
	if err != nil || len(gotTag) == 0 {
		t.Fatalf("jsonCol.FindByIndex(tag_1, t-001) = %d, err=%v", len(gotTag), err)
	}
}

func TestNativeBulkPreimagePoolConcurrentRace(t *testing.T) {
	_, _, _, col := openNativeBulkInsertTestDB(t, treedb.StandaloneCOWMemtableLimits())

	const (
		workers = 8
		batches = 6
		perSize = 300
	)
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for b := 0; b < batches; b++ {
				tag := worker*batches + b + 1
				ids, docs := buildNativeBulkBSONBatch(t, tag, perSize, 20)
				if (worker+b)%2 == 0 {
					backing := make([]byte, 0, perSize*160)
					ownedDocs := make([][]byte, perSize)
					for i, d := range docs {
						st := len(backing)
						backing = append(backing, d...)
						ownedDocs[i] = backing[st:len(backing):len(backing)]
					}
					if _, err := col.InsertBatchValidatedBSONOwnedNoResultIDs(ids, ownedDocs, uint64(cap(backing))); err != nil {
						errs <- fmt.Errorf("worker %d batch %d owned: %w", worker, b, err)
						return
					}
				} else {
					if _, err := col.InsertBatchValidatedBSON(ids, docs); err != nil {
						errs <- fmt.Errorf("worker %d batch %d: %w", worker, b, err)
						return
					}
				}
				// Verify sample doc immediately after insert.
				got, err := col.Get(ids[0])
				if err != nil || !bytes.Equal(got, docs[0]) {
					errs <- fmt.Errorf("worker %d batch %d verify id=%q err=%v", worker, b, ids[0], err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
