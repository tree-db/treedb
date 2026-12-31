package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/txnhistory"
)

func TestW7BulkInsertBSONOrderedIndexStateParity(t *testing.T) {
	// Cover key lengths 0..24, all common & rare BSON types, orderReady fast path,
	// near-buffer-end fallback, and heterogeneous field-order mismatch fallback.
	indexes := []IndexDefinition{
		{Name: "a_1", Field: "a", ValueType: IndexValueBSONOrderedV2},                                         // len 1
		{Name: "ab_1", Field: "ab", ValueType: IndexValueBSONOrderedV2},                                       // len 2
		{Name: "age_1", Field: "age", ValueType: IndexValueBSONOrderedV2},                                     // len 3
		{Name: "code_1", Field: "code", ValueType: IndexValueBSONOrderedV2},                                   // len 4
		{Name: "country_1", Field: "country", ValueType: IndexValueBSONOrderedV2},                             // len 7
		{Name: "username_1", Field: "username", ValueType: IndexValueBSONOrderedV2},                           // len 8
		{Name: "department_1", Field: "department", ValueType: IndexValueBSONOrderedV2},                       // len 10
		{Name: "very_long_indexed_key_1", Field: "very_long_indexed_key", ValueType: IndexValueBSONOrderedV2}, // len 21
	}
	meta := CollectionMeta{
		Name:    "w7_bson_parity",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		Indexes: indexes,
	}
	opts := collectionOptions{documentFormat: DocumentFormatBSON}
	planner, err := nativeJSONInsertPlanner(meta)
	if err != nil {
		t.Fatal(err)
	}
	runtimes, err := planner.indexRuntimes()
	if err != nil {
		t.Fatal(err)
	}

	oid := bson.NewObjectID()
	dec, err := bson.ParseDecimal128("123.45")
	if err != nil {
		t.Fatal(err)
	}
	buildDoc := func(i int, shuffled bool) []byte {
		doc := bson.D{
			{Key: "", Value: int32(i)},                                                    // key len 0
			{Key: "x", Value: int64(i * 2)},                                               // key len 1
			{Key: "k2", Value: float64(i) * 0.5},                                          // key len 2
			{Key: "_id", Value: fmt.Sprintf("doc-%04d", i)},                               // key len 3
			{Key: "flag", Value: i%2 == 0},                                                // key len 4
			{Key: "oid_5", Value: oid},                                                    // key len 5
			{Key: "null_6", Value: nil},                                                   // key len 6
			{Key: "dt_key7", Value: bson.DateTime(1700000000000 + int64(i))},              // key len 7
			{Key: "ts_key08", Value: bson.Timestamp{T: uint32(i + 1), I: 1}},              // key len 8
			{Key: "nested_09", Value: bson.D{{Key: "inner", Value: "v"}}},                 // key len 9
			{Key: "arr_key_10", Value: bson.A{int32(1), "two"}},                           // key len 10
			{Key: "bin_key_len_15x", Value: bson.Binary{Subtype: 0, Data: []byte("abc")}}, // len 15
			{Key: "dec_key_len_16xx", Value: dec},                                         // len 16
			{Key: "very_long_non_indexed_key_27", Value: "long-value"},                    // len 28
			{Key: "a", Value: int32(i)},
			{Key: "ab", Value: int64(i + 10)},
			{Key: "age", Value: int64(20 + i%50)},
			{Key: "code", Value: fmt.Sprintf("c%03d", i)},
			{Key: "country", Value: "US"},
			{Key: "username", Value: fmt.Sprintf("u%05d", i)},
			{Key: "department", Value: "eng"},
			{Key: "very_long_indexed_key", Value: fmt.Sprintf("long-%d", i)},
			{Key: "z", Value: true}, // tiny tail field near end of doc
		}
		if shuffled {
			// Reverse non-id fields to force orderReady mismatch fallback.
			for l, r := 0, len(doc)-1; l < r; l, r = l+1, r-1 {
				doc[l], doc[r] = doc[r], doc[l]
			}
		}
		raw, err := bson.Marshal(doc)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		return raw
	}

	arena := indexEncodeArena{
		buf:       make([]byte, 0, 64<<10),
		states:    make([][][]byte, 0, 256),
		valueRefs: make([][]byte, 0, 256),
	}
	for i := 0; i < 20; i++ {
		raw := buildDoc(i, i == 10 || i == 15)
		arena.buf = arena.buf[:0]
		arena.states = arena.states[:0]
		arena.valueRefs = arena.valueRefs[:0]
		got, err := bsonOrderedIndexStateForDocumentWithArena(raw, runtimes, opts, &arena)
		if err != nil {
			t.Fatalf("doc %d fast state: %v", i, err)
		}
		// Compare against reference un-optimized path (fresh encoder without orderReady).
		refState := make(orderedDocumentIndexState, len(runtimes))
		refArena := indexEncodeArena{}
		for rtIdx := range runtimes {
			if err := appendBSONIndexRuntimeState(bson.Raw(raw), refState, rtIdx, runtimes[rtIdx], opts, &refArena); err != nil {
				t.Fatalf("doc %d ref state[%d]: %v", i, rtIdx, err)
			}
		}
		if len(got) != len(refState) {
			t.Fatalf("doc %d state len %d != %d", i, len(got), len(refState))
		}
		for rtIdx := range runtimes {
			if len(got[rtIdx]) != len(refState[rtIdx]) {
				t.Fatalf("doc %d rt %d len %d != %d", i, rtIdx, len(got[rtIdx]), len(refState[rtIdx]))
			}
			for k := range got[rtIdx] {
				if !bytes.Equal(got[rtIdx][k], refState[rtIdx][k]) {
					t.Fatalf("doc %d rt %d[%d]: got=%x != want=%x", i, rtIdx, k, got[rtIdx][k], refState[rtIdx][k])
				}
			}
		}
	}

	// Verify short near-end documents where pos+9 > len(document) on key len <= 8:
	// train plan.orderReady on {a:null, b:null}, then scan both {a:null, b:null}
	// and equal-length swapped-key {b:null, a:null}, asserting byte-for-byte parity
	// with the reference encoder (proving mismatched keys reject instead of emitting missing).
	shortIndexes := []IndexDefinition{
		{Name: "b_1", Field: "b", ValueType: IndexValueBSONOrderedV2},
	}
	shortMeta := CollectionMeta{
		Name:    "w7_bson_short",
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		Indexes: shortIndexes,
	}
	shortPlanner, err := nativeJSONInsertPlanner(shortMeta)
	if err != nil {
		t.Fatal(err)
	}
	shortRuntimes, err := shortPlanner.indexRuntimes()
	if err != nil {
		t.Fatal(err)
	}
	shortDocAB, err := bson.Marshal(bson.D{{Key: "a", Value: nil}, {Key: "b", Value: nil}})
	if err != nil {
		t.Fatal(err)
	}
	shortDocBA, err := bson.Marshal(bson.D{{Key: "b", Value: nil}, {Key: "a", Value: nil}})
	if err != nil {
		t.Fatal(err)
	}
	shortArena := indexEncodeArena{}
	for idx, tc := range []struct {
		name string
		raw  []byte
	}{
		{name: "ab_train", raw: shortDocAB},
		{name: "ab_fast", raw: shortDocAB},
		{name: "ba_mismatch", raw: shortDocBA},
		{name: "ab_after_mismatch", raw: shortDocAB},
	} {
		shortArena.buf = shortArena.buf[:0]
		shortArena.states = shortArena.states[:0]
		shortArena.valueRefs = shortArena.valueRefs[:0]
		got, err := bsonOrderedIndexStateForDocumentWithArena(tc.raw, shortRuntimes, opts, &shortArena)
		if err != nil {
			t.Fatalf("short %s: %v", tc.name, err)
		}
		if idx == 0 && !shortArena.bsonFieldPlan.orderReady {
			t.Fatalf("expected shortArena.bsonFieldPlan.orderReady=true after training on {a:null,b:null}")
		}
		refState := make(orderedDocumentIndexState, len(shortRuntimes))
		refArena := indexEncodeArena{}
		for rtIdx := range shortRuntimes {
			if err := appendBSONIndexRuntimeState(bson.Raw(tc.raw), refState, rtIdx, shortRuntimes[rtIdx], opts, &refArena); err != nil {
				t.Fatalf("short %s ref[%d]: %v", tc.name, rtIdx, err)
			}
		}
		if len(got) != len(refState) || len(got[0]) != len(refState[0]) || !bytes.Equal(got[0][0], refState[0][0]) {
			t.Fatalf("short %s mismatch: got=%x want=%x", tc.name, got, refState)
		}
	}
}

func w7BulkInsertOpenTestCollection(t *testing.T, profile treedb.Profile, name string, indexes []IndexDefinition, maxInFlight uint64) (*treedb.DB, *CollectionManager, *Collection) {
	t.Helper()
	opts := treedb.OptionsForSemantic(profile, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	if maxInFlight > 0 {
		limits := treedb.DefaultCOWMemtableLimits()
		limits.MaxInFlightBytes = maxInFlight
		limits.MaxTotalBytes = maxInFlight * 2
		limits.MaxRetiredBytes = maxInFlight * 2
		limits.MaxGenerationBytes = maxInFlight / 2
		opts.COWMemtableLimits = limits
	}
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open %v: %v", profile, err)
	}
	t.Cleanup(func() {
		if err := owner.Close(); err != nil {
			t.Errorf("close db: %v", err)
		}
	})
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("backend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	t.Cleanup(func() {
		if err := mgr.Close(); err != nil {
			t.Errorf("close mgr: %v", err)
		}
	})
	meta := &CollectionMeta{
		Name:    name,
		Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		Indexes: indexes,
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("create %q: %v", name, err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("open %q: %v", name, err)
	}
	return owner, mgr, col
}

func TestW7BulkInsertConcurrentModesUniqueConflictAndStatsNoAliasing(t *testing.T) {
	profiles := []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "fast", profile: treedb.ProfileNoWALFast},
		{name: "relaxed", profile: treedb.ProfileCommandWALRelaxed},
		{name: "durable", profile: treedb.ProfileCommandWALDurable},
	}

	for _, prof := range profiles {
		t.Run(prof.name+"/owned_idx0_and_idx2_stats", func(t *testing.T) {
			for _, idxCount := range []int{0, 2} {
				_, _, col := w7BulkInsertOpenTestCollection(t, prof.profile, fmt.Sprintf("w7_owned_%d", idxCount), w7BulkInsertIndexDefs(idxCount), 0)
				const producers = 8
				const batchSize = 300
				var wg sync.WaitGroup
				errs := make([]error, producers)
				for p := 0; p < producers; p++ {
					wg.Add(1)
					go func(pid int) {
						defer wg.Done()
						ids, docs, backing := w7BulkInsertBuild37FieldBSONDocs(t, pid, batchSize)
						// Shuffle half the producers' batches to exercise sortedItemOrderByKeyPooled.
						if pid%2 == 1 {
							rng := rand.New(rand.NewSource(int64(pid + 1)))
							rng.Shuffle(len(ids), func(i, j int) {
								ids[i], ids[j] = ids[j], ids[i]
								docs[i], docs[j] = docs[j], docs[i]
							})
						}
						if pid%3 == 0 {
							// Exercise wantStats == true (p.direct retained) concurrently with pooled arena/changed.
							_, stats, err := col.InsertBatchWithStats(ids, docs)
							if err != nil {
								errs[pid] = err
								return
							}
							if stats.Documents != batchSize || stats.Indexes != idxCount {
								errs[pid] = fmt.Errorf("unexpected stats: docs=%d idx=%d", stats.Documents, stats.Indexes)
								return
							}
							return
						}
						consumed, err := col.InsertBatchValidatedBSONOwnedNoResultIDs(ids, docs, backing)
						if err != nil {
							errs[pid] = err
							return
						}
						if !w7BulkInsertSafeBuild && !consumed {
							errs[pid] = fmt.Errorf("expected consumedOwned=true for idx=%d", idxCount)
							return
						}
						gotDoc, _, found, getErr := col.GetIntoWithFormat(ids[0], nil)
						if getErr != nil || !found || !bytes.Equal(gotDoc, docs[0]) {
							errs[pid] = fmt.Errorf("idx=%d verify doc %q: found=%v err=%v", idxCount, ids[0], found, getErr)
						}
					}(p)
				}
				wg.Wait()
				for p, err := range errs {
					if err != nil {
						t.Fatalf("idx=%d producer %d: %v", idxCount, p, err)
					}
				}
				count, err := col.CountDocuments(context.Background(), DocumentFilter{}, CountOptions{})
				if err != nil {
					t.Fatalf("idx=%d count: %v", idxCount, err)
				}
				if count.Count != producers*batchSize {
					t.Fatalf("idx=%d count=%d want %d", idxCount, count.Count, producers*batchSize)
				}
			}
		})

		t.Run(prof.name+"/concurrent_unique_conflicts", func(t *testing.T) {
			indexes := []IndexDefinition{
				{Name: "email_u", Field: "email", ValueType: IndexValueBSONOrderedV2, Unique: true},
				{Name: "age_1", Field: "age", ValueType: IndexValueBSONOrderedV2},
			}
			_, _, col := w7BulkInsertOpenTestCollection(t, prof.profile, "w7_unique_race", indexes, 0)

			const producers = 8
			const rounds = 10
			const batchSize = 32
			var winners atomic.Int64
			var conflicts atomic.Int64

			for r := 0; r < rounds; r++ {
				start := make(chan struct{})
				var wg sync.WaitGroup
				roundWinners := atomic.Int64{}
				errs := make([]error, producers)
				for p := 0; p < producers; p++ {
					wg.Add(1)
					go func(pid int) {
						defer wg.Done()
						ids := make([][]byte, batchSize)
						docs := make([][]byte, batchSize)
						for i := 0; i < batchSize; i++ {
							id := fmt.Sprintf("r%02d-p%02d-i%02d", r, pid, i)
							ids[i] = []byte(id)
							// All producers share the same unique email on slot 0 for this round!
							email := fmt.Sprintf("unique-r%02d-p%02d-i%02d@ex.com", r, pid, i)
							if i == batchSize/2 {
								email = fmt.Sprintf("shared-r%02d@ex.com", r)
							}
							raw, err := bson.Marshal(bson.D{
								{Key: "_id", Value: id},
								{Key: "email", Value: email},
								{Key: "age", Value: int64(20 + i)},
							})
							if err != nil {
								errs[pid] = err
								return
							}
							docs[i] = raw
						}
						<-start
						err := col.InsertBatchValidatedBSONNoResultIDs(ids, docs)
						if err == nil {
							roundWinners.Add(1)
							winners.Add(1)
							return
						}
						if errors.Is(err, ErrUniqueIndexConflict) || errors.Is(err, backenddb.ErrConcurrentModification) {
							conflicts.Add(1)
							return
						}
						errs[pid] = err
					}(p)
				}
				close(start)
				wg.Wait()
				for p, err := range errs {
					if err != nil {
						t.Fatalf("round %d producer %d unexpected error: %v", r, p, err)
					}
				}
				if got := roundWinners.Load(); got != 1 {
					t.Fatalf("round %d: expected exactly 1 unique winner, got %d", r, got)
				}
			}
			if winners.Load() != rounds {
				t.Fatalf("total winners=%d want %d", winners.Load(), rounds)
			}
			count, err := col.CountDocuments(context.Background(), DocumentFilter{}, CountOptions{})
			if err != nil {
				t.Fatalf("count: %v", err)
			}
			if count.Count != rounds*batchSize {
				t.Fatalf("count=%d want %d", count.Count, rounds*batchSize)
			}
		})

		t.Run(prof.name+"/catalog_aba_drop_recreate", func(t *testing.T) {
			_, mgr, col := w7BulkInsertOpenTestCollection(t, prof.profile, "w7_aba", w7BulkInsertIndexDefs(1), 0)
			const producers = 4
			start := make(chan struct{})
			var wg sync.WaitGroup
			errs := make([]error, producers)
			for p := 0; p < producers; p++ {
				wg.Add(1)
				go func(pid int) {
					defer wg.Done()
					<-start
					for r := 0; r < 6; r++ {
						ids, docs, _ := w7BulkInsertBuild37FieldBSONDocs(t, pid*100+r, 64)
						err := col.InsertBatchValidatedBSONNoResultIDs(ids, docs)
						if err != nil &&
							!errors.Is(err, ErrCollectionNotFound) &&
							!errors.Is(err, tree.ErrKeyNotFound) &&
							!errors.Is(err, backenddb.ErrConcurrentModification) &&
							!errors.Is(err, backenddb.ErrTxnTooOld) {
							errs[pid] = err
							return
						}
					}
				}(p)
			}
			var dropErr, createErr error
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_, dropErr = mgr.DropCollection("w7_aba")
				if dropErr != nil {
					return
				}
				_, createErr = mgr.CreateCollection(&CollectionMeta{
					Name:    "w7_aba",
					Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
					Indexes: w7BulkInsertIndexDefs(2),
				})
			}()
			close(start)
			wg.Wait()
			if dropErr != nil {
				t.Fatalf("drop w7_aba: %v", dropErr)
			}
			if createErr != nil {
				t.Fatalf("recreate w7_aba: %v", createErr)
			}
			for p, err := range errs {
				if err != nil {
					t.Fatalf("producer %d unexpected error during catalog ABA: %v", p, err)
				}
			}

			// Deterministic catalog-ABA check: prepare a preimage against an old
			// incarnation, drop & recreate the collection, assert stale commits fail,
			// and verify none of the stale IDs appear in the replacement collection.
			_, detMgr, oldCol := w7BulkInsertOpenTestCollection(t, prof.profile, "w7_aba_det", w7BulkInsertIndexDefs(1), 0)
			staleIDs, staleDocs, _ := w7BulkInsertBuild37FieldBSONDocs(t, 999, 16)
			pre, err := prepareNativeBulkInsertPreimageOwned(oldCol.nativeJSON, "w7_aba_det", staleIDs, staleDocs, false, true, false, 0)
			if err != nil || pre == nil {
				t.Fatalf("prepare stale preimage: pre=%v err=%v", pre, err)
			}
			if _, err := detMgr.DropCollection("w7_aba_det"); err != nil {
				pre.Close()
				t.Fatalf("drop w7_aba_det: %v", err)
			}
			if _, err := detMgr.CreateCollection(&CollectionMeta{
				Name:    "w7_aba_det",
				Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
				Indexes: w7BulkInsertIndexDefs(2),
			}); err != nil {
				pre.Close()
				t.Fatalf("recreate w7_aba_det: %v", err)
			}
			// commitBulkInsertAttempt closes pre via defer.
			_, _, commitErr := oldCol.nativeJSON.commitBulkInsertAttempt(
				oldCol.collectionSchemaCoordinator(),
				"w7_aba_det",
				oldCol.nativeIncarnation,
				staleIDs,
				staleDocs,
				pre,
				0,
				nil,
				false,
				nil,
				nil,
				nil,
				true,
				nil,
				nil,
			)
			if !errors.Is(commitErr, ErrCollectionNotFound) {
				t.Fatalf("expected ErrCollectionNotFound for stale preimage commit, got %v", commitErr)
			}
			if err := oldCol.InsertBatchValidatedBSONNoResultIDs(staleIDs, staleDocs); !errors.Is(err, ErrCollectionNotFound) {
				t.Fatalf("expected ErrCollectionNotFound for stale handle insert, got %v", err)
			}
			newCol, err := detMgr.OpenCollection("w7_aba_det")
			if err != nil {
				t.Fatalf("open replacement w7_aba_det: %v", err)
			}
			count, err := newCol.CountDocuments(context.Background(), DocumentFilter{}, CountOptions{})
			if err != nil {
				t.Fatalf("count replacement w7_aba_det: %v", err)
			}
			if count.Count != 0 {
				t.Fatalf("replacement collection count=%d want 0 (stale IDs leaked)", count.Count)
			}
			for _, id := range staleIDs {
				if _, _, found, err := newCol.GetIntoWithFormat(id, nil); err != nil || found {
					t.Fatalf("stale id %q expected absent in replacement, got found=%v err=%v", id, found, err)
				}
			}
		})
	}
}

func TestW7BulkInsertAsyncWALEarlyErrorDocsLifetimeAndCapacityRefusal(t *testing.T) {
	// Exercise early error paths AFTER async WAL goroutine is launched (n >= 256
	// in Relaxed and Durable modes) under -race so pooled docs cannot race with
	// async WAL encoding.
	for _, prof := range []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "relaxed", profile: treedb.ProfileCommandWALRelaxed},
		{name: "durable", profile: treedb.ProfileCommandWALDurable},
	} {
		t.Run(prof.name+"/intra_batch_unique_conflict_after_async_wal_launch", func(t *testing.T) {
			if runtime.GOMAXPROCS(0) < 2 {
				t.Skip("async WAL launch requires GOMAXPROCS >= 2")
			}
			indexes := []IndexDefinition{
				{Name: "code_u", Field: "code", ValueType: IndexValueBSONOrderedV2, Unique: true},
			}
			_, _, col := w7BulkInsertOpenTestCollection(t, prof.profile, "w7_async_err", indexes, 0)
			var launches atomic.Int64
			prevHook := nativeBulkAsyncWALLaunchHook
			nativeBulkAsyncWALLaunchHook = func() {
				launches.Add(1)
			}
			t.Cleanup(func() {
				nativeBulkAsyncWALLaunchHook = prevHook
			})
			const n = 300
			const goroutines = 4
			const iters = 5
			var wg sync.WaitGroup
			for g := 0; g < goroutines; g++ {
				wg.Add(1)
				go func(gid int) {
					defer wg.Done()
					for iter := 0; iter < iters; iter++ {
						ids := make([][]byte, n)
						docs := make([][]byte, n)
						for i := 0; i < n; i++ {
							id := fmt.Sprintf("g%d-it%d-i%04d", gid, iter, i)
							ids[i] = []byte(id)
							code := fmt.Sprintf("code-%d-%d-%d", gid, iter, i)
							if i == n-1 {
								// Duplicate unique key inside the same batch: fails AFTER async WAL goroutine launches!
								code = fmt.Sprintf("code-%d-%d-0", gid, iter)
							}
							raw, err := bson.Marshal(bson.D{
								{Key: "_id", Value: id},
								{Key: "code", Value: code},
								{Key: "pad", Value: "async_wal_early_error_lifetime_verification_padding_bytes"},
							})
							if err != nil {
								t.Errorf("marshal: %v", err)
								return
							}
							docs[i] = raw
						}
						err := col.InsertBatchValidatedBSONNoResultIDs(ids, docs)
						if !errors.Is(err, ErrUniqueIndexConflict) {
							t.Errorf("expected ErrUniqueIndexConflict, got %v", err)
							return
						}
					}
				}(g)
			}
			wg.Wait()
			if got := launches.Load(); got != goroutines*iters {
				t.Fatalf("expected %d async WAL goroutine launches on failing batches, got %d", goroutines*iters, got)
			}
		})

		t.Run(prof.name+"/precollapsed_capacity_barrier_flag", func(t *testing.T) {
			// Verify hasCapacityBarrierKnown preserves ValidateWriteEffects when
			// totalEffects > txnhistory.MaxJournalCapacity (65,536).
			// With 16 secondary indexes (17 effects/doc), n = MaxJournalCapacity/17 + 16
			// crosses the pre-collapse threshold cleanly (~3,871 docs, >65,536 effects).
			const numIndexes = 16
			indexes := make([]IndexDefinition, numIndexes)
			for i := 0; i < numIndexes; i++ {
				field := fmt.Sprintf("f%02d", i)
				indexes[i] = IndexDefinition{
					Name:      field + "_1",
					Field:     field,
					ValueType: IndexValueBSONOrderedV2,
				}
			}
			_, _, col := w7BulkInsertOpenTestCollection(t, prof.profile, "w7_barrier", indexes, 0)
			effectsPerDoc := 1 + numIndexes
			n := txnhistory.MaxJournalCapacity/effectsPerDoc + 16
			if n*effectsPerDoc <= txnhistory.MaxJournalCapacity {
				t.Fatalf("test sizing bug: n*effectsPerDoc=%d <= MaxJournalCapacity=%d", n*effectsPerDoc, txnhistory.MaxJournalCapacity)
			}
			buildBatch := func(prefix string) ([][]byte, [][]byte) {
				ids := make([][]byte, n)
				docs := make([][]byte, n)
				for i := 0; i < n; i++ {
					id := fmt.Sprintf("%s-%06d", prefix, i)
					ids[i] = []byte(id)
					doc := make(bson.D, 0, numIndexes+1)
					doc = append(doc, bson.E{Key: "_id", Value: id})
					for k := 0; k < numIndexes; k++ {
						doc = append(doc, bson.E{Key: fmt.Sprintf("f%02d", k), Value: int64(i*numIndexes + k)})
					}
					raw, err := bson.Marshal(doc)
					if err != nil {
						t.Fatalf("marshal: %v", err)
					}
					docs[i] = raw
				}
				return ids, docs
			}
			makeSingleDoc := func(id string, baseVal int64) ([]byte, []byte) {
				doc := make(bson.D, 0, numIndexes+1)
				doc = append(doc, bson.E{Key: "_id", Value: id})
				for k := 0; k < numIndexes; k++ {
					doc = append(doc, bson.E{Key: fmt.Sprintf("f%02d", k), Value: baseVal + int64(k)})
				}
				raw, err := bson.Marshal(doc)
				if err != nil {
					t.Fatalf("marshal single: %v", err)
				}
				return []byte(id), raw
			}

			var validateCalls atomic.Int64
			var lastChanged atomic.Bool
			prevValidateHook := nativeValidatePreCollapsedWriteEffectsHook
			nativeValidatePreCollapsedWriteEffectsHook = func(changed bool, hookErr error) {
				if hookErr == nil {
					validateCalls.Add(1)
					lastChanged.Store(changed)
				}
			}
			t.Cleanup(func() {
				nativeValidatePreCollapsedWriteEffectsHook = prevValidateHook
			})

			// 1. Disjoint concurrent commit between begin/attach and CommitNative
			// advances logical sequence so COW publication invokes ValidateWriteEffects;
			// because the write sets are disjoint, pre-collapsed validation must succeed
			// instead of triggering a false namespace-wide CapacityBarrierEffect conflict.
			ids1, docs1 := buildBatch("bar1")
			pre1, err := prepareNativeBulkInsertPreimageOwned(col.nativeJSON, "w7_barrier", ids1, docs1, false, true, false, 0)
			if err != nil || pre1 == nil {
				t.Fatalf("prepare pre1: pre=%v err=%v", pre1, err)
			}
			defer pre1.Close()
			if !pre1.hasCapacityBarrierKnown || !pre1.hasCapacityBarrier {
				t.Fatalf("expected hasCapacityBarrierKnown=true && hasCapacityBarrier=true, got known=%v barrier=%v (n=%d effects=%d maxCap=%d)",
					pre1.hasCapacityBarrierKnown, pre1.hasCapacityBarrier, n, len(pre1.effects), txnhistory.MaxJournalCapacity)
			}
			if pre1.prebuiltEffects != nil {
				t.Fatalf("expected prebuiltEffects=nil when hasCapacityBarrier=true")
			}

			tx1, err := col.nativeJSON.beginPreparedPooled("w7_barrier")
			if err != nil {
				t.Fatalf("begin tx1: %v", err)
			}
			attached, err := tx1.attachNativeBulkInsertPreimage(pre1, nil)
			if err != nil || !attached {
				_ = tx1.releasePooled()
				t.Fatalf("attach pre1: attached=%v err=%v", attached, err)
			}
			// Advance logical sequence with a disjoint document before committing tx1.
			disjointID, disjointDoc := makeSingleDoc("disjoint-seq-bump", 900000000)
			if err := col.InsertBatchValidatedBSONNoResultIDs([][]byte{disjointID}, [][]byte{disjointDoc}); err != nil {
				_ = tx1.releasePooled()
				t.Fatalf("disjoint concurrent insert: %v", err)
			}
			err = tx1.commitNativePlanWithJournal(false, nil, false, nil, nil, nil, nil, nil)
			releaseErr := tx1.releasePooled()
			if err != nil || releaseErr != nil {
				t.Fatalf("disjoint pre-collapsed commit failed (ValidateWriteEffects not wired?): commit=%v release=%v", err, releaseErr)
			}
			if got := validateCalls.Load(); got != 1 || lastChanged.Load() {
				t.Fatalf("disjoint commit expected ValidateWriteEffects called once with changed=false, got calls=%d changed=%v", got, lastChanged.Load())
			}

			// 2. Overlapping concurrent write-effect commit that bypasses dependency
			// validation (remove ids2[0] from tx2.dependencies while keeping it in
			// tx2's pre-collapsed write plan) must reach ValidateWriteEffects and be
			// rejected with ErrConcurrentModification.
			ids2, docs2 := buildBatch("bar2")
			pre2, err := prepareNativeBulkInsertPreimageOwned(col.nativeJSON, "w7_barrier", ids2, docs2, false, true, false, 0)
			if err != nil || pre2 == nil {
				t.Fatalf("prepare pre2: pre=%v err=%v", pre2, err)
			}
			defer pre2.Close()
			if !pre2.hasCapacityBarrierKnown || !pre2.hasCapacityBarrier {
				t.Fatalf("expected pre2 hasCapacityBarrier=true, got known=%v barrier=%v", pre2.hasCapacityBarrierKnown, pre2.hasCapacityBarrier)
			}
			tx2, err := col.nativeJSON.beginPreparedPooled("w7_barrier")
			if err != nil {
				t.Fatalf("begin tx2: %v", err)
			}
			attached, err = tx2.attachNativeBulkInsertPreimage(pre2, nil)
			if err != nil || !attached {
				_ = tx2.releasePooled()
				t.Fatalf("attach pre2: attached=%v err=%v", attached, err)
			}
			// Omit ids2[0] from tx2.dependencies so dependency validation passes and
			// CommitNative genuinely reaches ValidateWriteEffects to detect the overlap.
			filteredDeps := make([]txnhistory.Dependency, 0, len(tx2.dependencies))
			for _, dep := range tx2.dependencies {
				if dep.Namespace.Kind == txnhistory.CollectionNamespace && dep.Namespace.Domain == 1 && bytes.Equal(dep.Key, ids2[0]) {
					continue
				}
				filteredDeps = append(filteredDeps, dep)
			}
			tx2.dependencies = slices.Clip(filteredDeps)

			validateCalls.Store(0)
			lastChanged.Store(false)
			// Commit one overlapping primary key before tx2 commits.
			if err := col.InsertBatchValidatedBSONNoResultIDs([][]byte{ids2[0]}, [][]byte{docs2[0]}); err != nil {
				_ = tx2.releasePooled()
				t.Fatalf("overlapping concurrent insert: %v", err)
			}
			err = tx2.commitNativePlanWithJournal(false, nil, false, nil, nil, nil, nil, nil)
			releaseErr = tx2.releasePooled()
			if releaseErr != nil {
				t.Fatalf("tx2 releasePooled: %v", releaseErr)
			}
			if !errors.Is(err, backenddb.ErrConcurrentModification) {
				t.Fatalf("expected ErrConcurrentModification for overlapping pre-collapsed commit, got %v", err)
			}
			if got := validateCalls.Load(); got != 1 || !lastChanged.Load() {
				t.Fatalf("overlapping commit expected ValidateWriteEffects called once with changed=true, got calls=%d changed=%v", got, lastChanged.Load())
			}
		})

		t.Run(prof.name+"/tight_capacity_refusal_and_retry", func(t *testing.T) {
			_, _, col := w7BulkInsertOpenTestCollection(t, prof.profile, "w7_cap_retry", w7BulkInsertIndexDefs(2), 16<<20)
			read, err := col.nativeJSON.Capture(col.name)
			if err != nil {
				t.Fatalf("capture: %v", err)
			}
			budget := read.capture.NativeAllocator().(*memtable.COWBudget)
			if err := read.Close(); err != nil {
				t.Fatalf("close capture: %v", err)
			}
			// Hold most of MaxInFlightBytes so preimage hits ErrCOWCapacity cleanly
			// without leaking pooled buffers or wedging coord.nativeBulkInsertMu.
			if err := col.nativeJSON.db.JoinNativeSemanticCleanup(); err != nil {
				t.Fatalf("JoinNativeSemanticCleanup: %v", err)
			}
			avail := budget.Limits().MaxInFlightBytes - budget.Stats().ReservedBytes
			hold := avail - 128<<10
			blocker, err := budget.AdmitNativeBytes(hold)
			if err != nil {
				t.Fatalf("admit blocker: %v", err)
			}
			ids, docs, _ := w7BulkInsertBuild37FieldBSONDocs(t, 77, 400)
			err = col.InsertBatchValidatedBSONNoResultIDs(ids, docs)
			blocker.Close()
			if !errors.Is(err, memtable.ErrCOWCapacity) {
				t.Fatalf("expected ErrCOWCapacity under tight budget, got %v", err)
			}
			// Subsequent insert after releasing pressure must succeed cleanly.
			if err := col.InsertBatchValidatedBSONNoResultIDs(ids, docs); err != nil {
				t.Fatalf("insert after pressure release failed: %v", err)
			}
			count, err := col.CountDocuments(context.Background(), DocumentFilter{}, CountOptions{})
			if err != nil {
				t.Fatalf("count: %v", err)
			}
			if count.Count != 400 {
				t.Fatalf("count=%d want 400", count.Count)
			}
		})
	}
}

func TestW7BulkInsertLiveDocCountUpdatedBeforeDurableWaitUnlock(t *testing.T) {
	profiles := []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "fast", profile: treedb.ProfileNoWALFast},
		{name: "relaxed", profile: treedb.ProfileCommandWALRelaxed},
		{name: "durable", profile: treedb.ProfileCommandWALDurable},
	}
	for _, prof := range profiles {
		t.Run(prof.name, func(t *testing.T) {
			_, _, col := w7BulkInsertOpenTestCollection(t, prof.profile, "w7_live_count", w7BulkInsertIndexDefs(1), 0)
			// Initialize the cached liveDocCount (val = 0+1) before inserting.
			initCount, err := col.CountDocuments(context.Background(), DocumentFilter{}, CountOptions{})
			if err != nil {
				t.Fatalf("initial count: %v", err)
			}
			if initCount.Count != 0 {
				t.Fatalf("initial count=%d want 0", initCount.Count)
			}

			const batchSize = 32
			ids, docs, _ := w7BulkInsertBuild37FieldBSONDocs(t, 1, batchSize)
			pre, err := prepareNativeBulkInsertPreimageOwned(col.nativeJSON, "w7_live_count", ids, docs, false, true, false, 0)
			if err != nil || pre == nil {
				t.Fatalf("prepare preimage: pre=%v err=%v", pre, err)
			}
			defer pre.Close()

			tx, err := col.nativeJSON.beginPreparedPooled("w7_live_count")
			if err != nil {
				t.Fatalf("begin tx: %v", err)
			}
			if tx.core.Snapshot() == nil {
				_ = tx.releasePooled()
				t.Fatalf("expected non-nil tx.core.Snapshot() before commit")
			}
			attached, err := tx.attachNativeBulkInsertPreimage(pre, nil)
			if err != nil || !attached {
				_ = tx.releasePooled()
				t.Fatalf("attach: attached=%v err=%v", attached, err)
			}

			coord := col.collectionSchemaCoordinator()
			if coord == nil {
				_ = tx.releasePooled()
				t.Fatalf("expected non-nil collectionSchemaCoordinator")
			}
			coord.nativeBulkInsertMu.Lock()
			locked := true
			defer func() {
				if locked {
					locked = false
					coord.nativeBulkInsertMu.Unlock()
				}
			}()

			var observedInCallback int64 = -1
			var observedInFlight int64 = -1
			var observedInsideCommitNative bool
			var observedMuUnlocked bool
			var callbackErr error
			var callbackCalls atomic.Int64
			tx.beforeDurableWait = func() {
				callbackCalls.Add(1)
				// tx.core.Snapshot() remains non-nil while inside CommitNative's
				// BeforeDurableWait callback and becomes nil once CommitNative's
				// defer closes tx.core, proving early BeforeDurableWait fired
				// rather than the post-CommitNative fallback.
				observedInsideCommitNative = tx.core != nil && tx.core.Snapshot() != nil
				if locked {
					locked = false
					coord.nativeBulkInsertMu.Unlock()
				}
				if coord.nativeBulkInsertMu.TryLock() {
					observedMuUnlocked = true
					coord.nativeBulkInsertMu.Unlock()
				}
				observedInFlight = coord.liveDocCount.inFlight.Load()
				res, cErr := col.CountDocuments(context.Background(), DocumentFilter{}, CountOptions{})
				if cErr != nil {
					callbackErr = cErr
					return
				}
				observedInCallback = res.Count
			}
			commitErr := tx.commitNativePlanWithJournal(false, nil, false, nil, nil, nil, nil, nil)
			releaseErr := tx.releasePooled()
			if commitErr != nil || releaseErr != nil {
				t.Fatalf("commit=%v release=%v", commitErr, releaseErr)
			}
			if callbackCalls.Load() != 1 {
				t.Fatalf("expected beforeDurableWait called once, got %d", callbackCalls.Load())
			}
			if !observedInsideCommitNative {
				t.Fatalf("expected beforeDurableWait to fire inside CommitNative before tx.core closed (not late fallback)")
			}
			if !observedMuUnlocked {
				t.Fatalf("expected coord.nativeBulkInsertMu to be unlocked inside beforeDurableWait")
			}
			if observedInFlight != 0 {
				t.Fatalf("expected liveDocCount.inFlight==0 inside beforeDurableWait, got %d", observedInFlight)
			}
			if callbackErr != nil {
				t.Fatalf("CountDocuments inside beforeDurableWait: %v", callbackErr)
			}
			if observedInCallback != batchSize {
				t.Fatalf("CountDocuments inside beforeDurableWait=%d want %d (liveDocCount must update before unlocking nativeBulkInsertMu)", observedInCallback, batchSize)
			}
			// Verify no double-counting after CommitNative returns.
			afterCount, err := col.CountDocuments(context.Background(), DocumentFilter{}, CountOptions{})
			if err != nil {
				t.Fatalf("post-commit count: %v", err)
			}
			if afterCount.Count != batchSize {
				t.Fatalf("post-commit count=%d want %d", afterCount.Count, batchSize)
			}
		})
	}
}
