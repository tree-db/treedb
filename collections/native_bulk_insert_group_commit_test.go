package collections

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
)

func openDurableBulkGroupCommitTestCollection(tb testing.TB, name string, indexCount int) (*treedb.DB, *backenddb.DB, *CollectionManager, *Collection) {
	tb.Helper()
	opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, tb.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		tb.Fatalf("open durable treedb: %v", err)
	}
	tb.Cleanup(func() {
		if err := owner.Close(); err != nil {
			tb.Errorf("close durable treedb: %v", err)
		}
	})
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		tb.Fatalf("native semantic backend: %v", err)
	}
	manager := NewCollectionManager(backend)
	tb.Cleanup(func() {
		if err := manager.Close(); err != nil {
			tb.Errorf("close collection manager: %v", err)
		}
	})
	indexes := make([]IndexDefinition, 0, indexCount)
	for i := 0; i < indexCount; i++ {
		if i%2 == 0 {
			indexes = append(indexes, IndexDefinition{
				Name:      fmt.Sprintf("f%02d_1", i),
				Field:     fmt.Sprintf("f%02d", i),
				ValueType: IndexValueInt64,
			})
		} else {
			indexes = append(indexes, IndexDefinition{
				Name:      fmt.Sprintf("f%02d_1", i),
				Field:     fmt.Sprintf("f%02d", i),
				ValueType: IndexValueString,
			})
		}
	}
	meta := &CollectionMeta{
		Name: name,
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatBSON,
		},
		Indexes: indexes,
	}
	if _, err := manager.CreateCollection(meta); err != nil {
		tb.Fatalf("create collection %q: %v", name, err)
	}
	col, err := manager.OpenCollection(name)
	if err != nil {
		tb.Fatalf("open collection %q: %v", name, err)
	}
	return owner, backend, manager, col
}

func buildIndexedBulkBSONBatch(tb testing.TB, batchTag, count, indexCount, padBytes int) ([][]byte, [][]byte, uint64) {
	tb.Helper()
	ids := make([][]byte, count)
	rawDocs := make([][]byte, count)
	totalBytes := 0
	var padBuf []byte
	if padBytes > 0 {
		padBuf = make([]byte, padBytes)
	}
	for i := 0; i < count; i++ {
		idStr := fmt.Sprintf("b%05d-doc-%06d", batchTag, i)
		ids[i] = []byte(idStr)
		doc := make(bson.D, 0, 2+indexCount)
		doc = append(doc, bson.E{Key: "_id", Value: idStr})
		for idx := 0; idx < indexCount; idx++ {
			field := fmt.Sprintf("f%02d", idx)
			if idx%2 == 0 {
				doc = append(doc, bson.E{Key: field, Value: int64((batchTag*count + i + idx) % 100000)})
			} else {
				doc = append(doc, bson.E{Key: field, Value: fmt.Sprintf("v-%02d-%05d", idx, (batchTag*count+i)%4096)})
			}
		}
		if padBytes > 0 {
			// Deterministic non-trivial ASCII payload so compressed command-WAL
			// frames reflect realistic BSON bulk batch sizes (>4 KiB) rather than
			// collapsing 40:1 on a single repeated byte.
			x := uint64(batchTag+1)*0x9e3779b97f4a7c15 ^ uint64(i+1)*0xbf58476d1ce4e5b9
			for j := range padBuf {
				x ^= x << 13
				x ^= x >> 7
				x ^= x << 17
				padBuf[j] = byte('a' + (x % 26))
			}
			doc = append(doc, bson.E{Key: "pad", Value: string(padBuf)})
		}
		encoded, err := bson.Marshal(doc)
		if err != nil {
			tb.Fatalf("marshal doc %d: %v", i, err)
		}
		rawDocs[i] = encoded
		totalBytes += len(encoded)
	}
	backing := make([]byte, 0, totalBytes)
	docs := make([][]byte, count)
	for i, raw := range rawDocs {
		start := len(backing)
		backing = append(backing, raw...)
		docs[i] = backing[start:len(backing):len(backing)]
	}
	return ids, docs, uint64(cap(backing))
}

func assertCoordinatorDurablePrepClean(t *testing.T, coord *collectionSchemaCoordinator) {
	t.Helper()
	if coord == nil {
		t.Fatal("nil collectionSchemaCoordinator")
	}
	coord.durablePrepMu.Lock()
	active := coord.durablePrepActive
	waiters := len(coord.durablePrepWaiters)
	coord.durablePrepMu.Unlock()
	if active != 0 || waiters != 0 {
		t.Fatalf("durable prep cohort leaked: active=%d waiters=%d", active, waiters)
	}
	if got := coord.activeDurablePrepCount.Load(); got != 0 {
		t.Fatalf("activeDurablePrepCount=%d, want 0", got)
	}
}

func TestDurableBulkPrepCohortFirstProducerSlowestNoEarlySplit(t *testing.T) {
	_, backend, _, col := openDurableBulkGroupCommitTestCollection(t, "cohort_unit", 0)
	coord := col.collectionSchemaCoordinator()

	// Solo entry announces zero waiters.
	t0 := coord.enterDurableBulkPrep(backend)
	if !t0.Held() {
		t.Fatal("expected t0.Held()=true")
	}
	coord.durablePrepMu.Lock()
	if coord.durablePrepActive != 1 || len(coord.durablePrepWaiters) != 0 {
		coord.durablePrepMu.Unlock()
		t.Fatalf("solo cohort state: active=%d waiters=%d, want 1/0", coord.durablePrepActive, len(coord.durablePrepWaiters))
	}
	coord.durablePrepMu.Unlock()

	// Once peer #2..#8 join, ALL active producers (including #1) are backed by waiters.
	const total = 8
	tokens := make([]durableBulkPrepToken, total)
	tokens[0] = t0
	for i := 1; i < total; i++ {
		tokens[i] = coord.enterDurableBulkPrep(backend)
	}
	coord.durablePrepMu.Lock()
	if coord.durablePrepActive != total || len(coord.durablePrepWaiters) != total {
		coord.durablePrepMu.Unlock()
		t.Fatalf("full cohort state: active=%d waiters=%d, want %d/%d", coord.durablePrepActive, len(coord.durablePrepWaiters), total, total)
	}
	coord.durablePrepMu.Unlock()

	// Producers #2..#8 finish and release BEFORE producer #1: producer #1 must
	// still retain an announced waiter so the leader cannot sync early.
	for i := 1; i < total; i++ {
		tokens[i].Release()
		// Idempotent double-release must be a no-op.
		tokens[i].Release()
	}
	coord.durablePrepMu.Lock()
	if coord.durablePrepActive != 1 || len(coord.durablePrepWaiters) != 1 {
		coord.durablePrepMu.Unlock()
		t.Fatalf("after peers 2..8 release, active=%d waiters=%d, want 1/1 (producer #1 must remain announced)", coord.durablePrepActive, len(coord.durablePrepWaiters))
	}
	coord.durablePrepMu.Unlock()

	// Producer #1 finally releases: both active and waiters must drain to 0.
	tokens[0].Release()
	tokens[0].Release()
	assertCoordinatorDurablePrepClean(t, coord)
}

func TestNativeBulkInsertDurableGroupCommitSlowPrepDualPath(t *testing.T) {
	paths := []struct {
		name string
		run  func(col *Collection, ids, docs [][]byte, backing uint64) error
	}{
		{
			name: "NativeExistingOwnedNoResultIDs",
			run: func(col *Collection, ids, docs [][]byte, backing uint64) error {
				_, err := col.InsertBatchValidatedBSONOwnedNoResultIDs(ids, docs, backing)
				return err
			},
		},
		{
			name: "NativeBulkInsertBatch",
			run: func(col *Collection, ids, docs [][]byte, _ uint64) error {
				return col.nativeJSON.insertBulkBatch(col.name, ids, docs)
			},
		},
	}

	for _, tc := range paths {
		t.Run(tc.name, func(t *testing.T) {
			// Cached value-log workers pool channels process-wide. Keep each
			// virtual clock in a fresh process so pooled channels never cross
			// synctest bubbles or escape to other tests.
			const child = "TREEDB_SLOW_PREP_WAVE_CHILD"
			if os.Getenv(child) != tc.name {
				cmd := exec.Command(os.Args[0], "-test.run=^TestNativeBulkInsertDurableGroupCommitSlowPrepDualPath$/^"+tc.name+"$", "-test.timeout=2m", "-test.v")
				cmd.Env = append(os.Environ(), child+"="+tc.name)
				out, err := cmd.CombinedOutput()
				if err != nil || !bytes.Contains(out, []byte("--- PASS: "+t.Name()+" ")) {
					t.Fatalf("slow-prep child: %v\n%s", err, out)
				}
				return
			}
			// Run under virtual time so -race instrumentation and CPU
			// scheduling jitter cannot consume the WAL peer wait window while
			// simulated slow-prep delays stay exact.
			synctest.Test(t, func(t *testing.T) {
				const (
					producers = 8
					waves     = 3
					batchSize = 256
					padBytes  = 320 // >64 KiB per batch to trigger bulk peer window
				)
				owner, _, _, col := openDurableBulkGroupCommitTestCollection(t, "slow_prep_"+tc.name, 4)
				coord := col.collectionSchemaCoordinator()

				batchIDs := make([][][][]byte, producers)
				batchDocs := make([][][][]byte, producers)
				batchBacking := make([][]uint64, producers)
				for p := 0; p < producers; p++ {
					batchIDs[p] = make([][][]byte, waves)
					batchDocs[p] = make([][][]byte, waves)
					batchBacking[p] = make([]uint64, waves)
					for w := 0; w < waves; w++ {
						batchIDs[p][w], batchDocs[p][w], batchBacking[p][w] = buildIndexedBulkBSONBatch(t, p*waves+w, batchSize, 4, padBytes)
					}
				}

				// Simulate idx=32 slow preimage prep (25-40ms) with producer #1 of
				// each wave intentionally slowest (40ms) while peers #2..#8 finish
				// faster (20-35ms), exercising BOTH the producer-#1 bug and >20ms
				// adaptive bulk wait simultaneously.
				var enterOrder atomic.Int64
				delayHook := func() {
					rank := int((enterOrder.Add(1) - 1) % producers)
					var delay time.Duration
					if rank == 0 {
						// First entrant in the wave is slowest (40ms).
						delay = 40 * time.Millisecond
					} else {
						// Peers #2..#8 stagger from 15ms..33ms.
						delay = time.Duration(15+(rank-1)*3) * time.Millisecond
					}
					time.Sleep(delay)
				}
				coord.durablePrepAfterEnterHook.Store(&delayHook)
				defer coord.durablePrepAfterEnterHook.Store(nil)

				statsBefore := owner.Stats()
				syncsBefore := parseStatUint64(t, statsBefore, "treedb.command_wal.group_commit.syncs_total")

				// Synchronize wave start across all 8 producers.
				for w := 0; w < waves; w++ {
					start := make(chan struct{})
					errs := make([]error, producers)
					var wg sync.WaitGroup
					for p := 0; p < producers; p++ {
						wg.Add(1)
						go func(pid int) {
							defer wg.Done()
							<-start
							errs[pid] = tc.run(col, batchIDs[pid][w], batchDocs[pid][w], batchBacking[pid][w])
						}(p)
					}
					close(start)
					wg.Wait()
					for p, err := range errs {
						if err != nil {
							t.Fatalf("wave %d producer %d failed: %v", w, p, err)
						}
					}
				}

				assertCoordinatorDurablePrepClean(t, coord)

				statsAfter := owner.Stats()
				syncDelta := parseStatUint64(t, statsAfter, "treedb.command_wal.group_commit.syncs_total") - syncsBefore
				maxGroup := parseStatUint64(t, statsAfter, "treedb.command_wal.group_commit.group_size_max")
				durableLSN := parseStatUint64(t, statsAfter, "treedb.command_wal.durable_wal_lsn")
				maxLSN := parseStatUint64(t, statsAfter, "treedb.command_wal.max_lsn")
				if durableLSN < maxLSN {
					t.Fatalf("post-ACK durable_wal_lsn=%d < max_lsn=%d", durableLSN, maxLSN)
				}
				// 3 synchronized 8-producer waves must coalesce into ~1 sync/wave
				// (allow at most +1 for scheduling jitter, strictly below 2x split).
				if syncDelta > uint64(waves+1) || maxGroup < producers {
					t.Fatalf("slow-prep bulk wave split on %s: waves=%d syncs=%d max_group=%d (want syncs<=%d, max_group=%d)\nstats: groups=%s commits=%s parts=%s timeout=%s commitLim=%s byteLim=%s explicit=%s sealed=%s bypassSolo=%s cowMode=%s",
						tc.name, waves, syncDelta, maxGroup, waves+1, producers,
						statsAfter["treedb.command_wal.group_commit.groups_total"],
						statsAfter["treedb.command_wal.group_commit.commits_total"],
						statsAfter["treedb.command_wal.group_commit.participants_total"],
						statsAfter["treedb.command_wal.group_commit.trigger.timeout_total"],
						statsAfter["treedb.command_wal.group_commit.trigger.commit_limit_total"],
						statsAfter["treedb.command_wal.group_commit.trigger.byte_limit_total"],
						statsAfter["treedb.command_wal.group_commit.trigger.explicit_sync_total"],
						statsAfter["treedb.command_wal.group_commit.trigger.sealed_collection_total"],
						statsAfter["treedb.command_wal.group_commit.bypass.reason.solo_durable_sync_total"],
						statsAfter["treedb.cache.memtable_mode"],
					)
				}

				// Spot-check inserted documents from all producers/waves.
				for p := 0; p < producers; p++ {
					got, err := col.Get(batchIDs[p][waves-1][0])
					if err != nil || !bytes.Equal(got, batchDocs[p][waves-1][0]) {
						t.Fatalf("doc mismatch p=%d: err=%v gotLen=%d wantLen=%d", p, err, len(got), len(batchDocs[p][waves-1][0]))
					}
				}
			})
		})
	}
}

func TestNativeBulkInsertDurableGroupCommitIdx32DualPath(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping idx=32 multi-wave test in -short mode")
	}
	paths := []struct {
		name string
		run  func(col *Collection, ids, docs [][]byte, backing uint64) error
	}{
		{
			name: "NativeExistingOwnedNoResultIDs",
			run: func(col *Collection, ids, docs [][]byte, backing uint64) error {
				_, err := col.InsertBatchValidatedBSONOwnedNoResultIDs(ids, docs, backing)
				return err
			},
		},
		{
			name: "NativeBulkInsertBatch",
			run: func(col *Collection, ids, docs [][]byte, _ uint64) error {
				return col.nativeJSON.insertBulkBatch(col.name, ids, docs)
			},
		},
	}

	for _, tc := range paths {
		t.Run(tc.name, func(t *testing.T) {
			// Cached value-log workers pool channels process-wide. Keep each
			// virtual clock in a fresh process so pooled channels never cross
			// synctest bubbles or escape to other tests.
			const child = "TREEDB_IDX32_WAVE_CHILD"
			if os.Getenv(child) != tc.name {
				cmd := exec.Command(os.Args[0], "-test.run=^TestNativeBulkInsertDurableGroupCommitIdx32DualPath$/^"+tc.name+"$", "-test.timeout=2m", "-test.v")
				cmd.Env = append(os.Environ(), child+"="+tc.name)
				out, err := cmd.CombinedOutput()
				if err != nil || !bytes.Contains(out, []byte("--- PASS: "+t.Name()+" ")) {
					t.Fatalf("idx32 child: %v\n%s", err, out)
				}
				return
			}
			// The WAL bounds the time it will wait for peers. Use virtual time
			// so race instrumentation and CPU scheduling cannot consume that
			// budget while a producer is still actively building 32 indexes.
			synctest.Test(t, func(t *testing.T) {
				const (
					producers  = 8
					waves      = 3
					batchSize  = 250
					indexCount = 32
				)
				owner, _, _, col := openDurableBulkGroupCommitTestCollection(t, "idx32_"+tc.name, indexCount)
				coord := col.collectionSchemaCoordinator()

				batchIDs := make([][][][]byte, producers)
				batchDocs := make([][][][]byte, producers)
				batchBacking := make([][]uint64, producers)
				for p := 0; p < producers; p++ {
					batchIDs[p] = make([][][]byte, waves)
					batchDocs[p] = make([][][]byte, waves)
					batchBacking[p] = make([]uint64, waves)
					for w := 0; w < waves; w++ {
						batchIDs[p][w], batchDocs[p][w], batchBacking[p][w] = buildIndexedBulkBSONBatch(t, p*waves+w, batchSize, indexCount, 64)
					}
				}

				statsBefore := owner.Stats()
				syncsBefore := parseStatUint64(t, statsBefore, "treedb.command_wal.group_commit.syncs_total")

				for w := range waves {
					start := make(chan struct{})
					var errs [producers]error
					var wg sync.WaitGroup
					for pid := range producers {
						wg.Go(func() {
							<-start
							errs[pid] = tc.run(col, batchIDs[pid][w], batchDocs[pid][w], batchBacking[pid][w])
						})
					}
					close(start)
					wg.Wait()
					for pid, err := range errs {
						if err != nil {
							t.Fatalf("wave %d producer %d failed: %v", w, pid, err)
						}
					}
				}

				assertCoordinatorDurablePrepClean(t, coord)

				statsAfter := owner.Stats()
				syncDelta := parseStatUint64(t, statsAfter, "treedb.command_wal.group_commit.syncs_total") - syncsBefore
				maxGroup := parseStatUint64(t, statsAfter, "treedb.command_wal.group_commit.group_size_max")
				totalBatches := uint64(producers * waves)
				if syncDelta > uint64(waves+2) || maxGroup < 4 {
					t.Fatalf("idx=32 bulk waves did not coalesce cleanly on %s: batches=%d waves=%d syncs=%d max_group=%d",
						tc.name, totalBatches, waves, syncDelta, maxGroup)
				}
				durable := parseStatUint64(t, statsAfter, "treedb.command_wal.durable_wal_lsn")
				if maxLSN := parseStatUint64(t, statsAfter, "treedb.command_wal.max_lsn"); durable < maxLSN {
					t.Fatalf("post-ACK durable_wal_lsn=%d < max_lsn=%d", durable, maxLSN)
				}
				for pid := range producers {
					for w := range waves {
						got, err := col.Get(batchIDs[pid][w][0])
						if err != nil || !bytes.Equal(got, batchDocs[pid][w][0]) {
							t.Fatalf("wave %d producer %d doc mismatch: %v", w, pid, err)
						}
					}
				}
			})
		})
	}
}

func TestNativeBulkInsertDurableSoloZeroDelay(t *testing.T) {
	owner, _, _, col := openDurableBulkGroupCommitTestCollection(t, "solo_zero_delay", 2)
	coord := col.collectionSchemaCoordinator()

	// Exercise solo (w=1) durable inserts across all three entrypoints:
	// InsertBatchValidatedBSONOwnedNoResultIDs, insertBulkBatch, and InsertOne.
	ids0, docs0, backing0 := buildIndexedBulkBSONBatch(t, 100, 256, 2, 320)
	ids1, docs1, _ := buildIndexedBulkBSONBatch(t, 101, 256, 2, 320)
	ids2, docs2, _ := buildIndexedBulkBSONBatch(t, 102, 1, 2, 64)

	statsBefore := owner.Stats()
	timeoutsBefore := parseStatUint64(t, statsBefore, "treedb.command_wal.group_commit.trigger.timeout_total")
	syncsBefore := parseStatUint64(t, statsBefore, "treedb.command_wal.group_commit.syncs_total")

	if _, err := col.InsertBatchValidatedBSONOwnedNoResultIDs(ids0, docs0, backing0); err != nil {
		t.Fatalf("solo InsertBatchValidatedBSONOwnedNoResultIDs: %v", err)
	}
	assertCoordinatorDurablePrepClean(t, coord)

	if err := col.nativeJSON.insertBulkBatch(col.name, ids1, docs1); err != nil {
		t.Fatalf("solo insertBulkBatch: %v", err)
	}
	assertCoordinatorDurablePrepClean(t, coord)

	if _, err := col.InsertBatchValidatedBSON(ids2, docs2); err != nil {
		t.Fatalf("solo single-doc insert: %v", err)
	}
	assertCoordinatorDurablePrepClean(t, coord)

	statsAfter := owner.Stats()
	timeoutsDelta := parseStatUint64(t, statsAfter, "treedb.command_wal.group_commit.trigger.timeout_total") - timeoutsBefore
	syncsDelta := parseStatUint64(t, statsAfter, "treedb.command_wal.group_commit.syncs_total") - syncsBefore
	if syncsDelta != 3 {
		t.Fatalf("solo syncs=%d, want 3", syncsDelta)
	}
	if timeoutsDelta != 0 {
		t.Fatalf("solo durable writes incurred timeout wait: trigger.timeout_total delta=%d, want 0", timeoutsDelta)
	}
}

func TestNativeBulkInsertDurableErrorAndRetryZeroWaiterLeak(t *testing.T) {
	owner, _, _, col := openDurableBulkGroupCommitTestCollection(t, "error_leak", 2)
	coord := col.collectionSchemaCoordinator()

	// Seed a batch so concurrent duplicate-ID inserts deterministically fail.
	dupIDs, dupDocs, dupBacking := buildIndexedBulkBSONBatch(t, 500, 128, 2, 320)
	if _, err := col.InsertBatchValidatedBSONOwnedNoResultIDs(dupIDs, dupDocs, dupBacking); err != nil {
		t.Fatalf("seed batch: %v", err)
	}

	const producers = 8
	goodIDs := make([][][]byte, producers)
	goodDocs := make([][][]byte, producers)
	goodBacking := make([]uint64, producers)
	for p := 0; p < producers; p++ {
		goodIDs[p], goodDocs[p], goodBacking[p] = buildIndexedBulkBSONBatch(t, 600+p, 128, 2, 320)
	}

	// Mix failing duplicate batches and succeeding batches concurrently across
	// BOTH InsertBatchValidatedBSONOwnedNoResultIDs and insertBulkBatch.
	start := make(chan struct{})
	errs := make([]error, producers)
	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(pid int) {
			defer wg.Done()
			<-start
			switch pid % 4 {
			case 0:
				_, errs[pid] = col.InsertBatchValidatedBSONOwnedNoResultIDs(dupIDs, dupDocs, dupBacking)
			case 1:
				errs[pid] = col.nativeJSON.insertBulkBatch(col.name, dupIDs, dupDocs)
			case 2:
				_, errs[pid] = col.InsertBatchValidatedBSONOwnedNoResultIDs(goodIDs[pid], goodDocs[pid], goodBacking[pid])
			case 3:
				errs[pid] = col.nativeJSON.insertBulkBatch(col.name, goodIDs[pid], goodDocs[pid])
			}
		}(p)
	}
	close(start)
	wg.Wait()

	for p := 0; p < producers; p++ {
		wantErr := p%4 == 0 || p%4 == 1
		if wantErr && errs[p] == nil {
			t.Fatalf("producer %d expected duplicate-ID error, got nil", p)
		}
		if !wantErr && errs[p] != nil {
			t.Fatalf("producer %d unexpected error: %v", p, errs[p])
		}
	}

	// Coordinator cohort must be completely clean (zero active, zero waiters).
	assertCoordinatorDurablePrepClean(t, coord)

	// Prove durableIntents did NOT leak > 0 by executing a solo durable write
	// and verifying it completes immediately with zero peer timeout wait.
	statsBefore := owner.Stats()
	timeoutsBefore := parseStatUint64(t, statsBefore, "treedb.command_wal.group_commit.trigger.timeout_total")
	soloIDs, soloDocs, soloBacking := buildIndexedBulkBSONBatch(t, 900, 128, 2, 320)
	if _, err := col.InsertBatchValidatedBSONOwnedNoResultIDs(soloIDs, soloDocs, soloBacking); err != nil {
		t.Fatalf("post-error solo insert: %v", err)
	}
	statsAfter := owner.Stats()
	timeoutsDelta := parseStatUint64(t, statsAfter, "treedb.command_wal.group_commit.trigger.timeout_total") - timeoutsBefore
	if timeoutsDelta != 0 {
		t.Fatalf("post-error solo durable write waited on leaked durableIntents: trigger.timeout_total delta=%d, want 0", timeoutsDelta)
	}
}

func BenchmarkNativeBulkInsertDurableGroupCommit(b *testing.B) {
	cases := []struct {
		name       string
		producers  int
		waves      int
		batchSize  int
		indexCount int
	}{
		{name: "idx0_8w_2500", producers: 8, waves: 50, batchSize: 2500, indexCount: 0},
		{name: "idx32_8w_2500", producers: 8, waves: 50, batchSize: 2500, indexCount: 32},
		{name: "idx0_solo_1w_2500", producers: 1, waves: 20, batchSize: 2500, indexCount: 0},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			var totalDocs uint64
			var totalSyncs uint64
			var totalWaves uint64
			var totalParticipants uint64
			var totalElapsed time.Duration

			for iter := 0; iter < b.N; iter++ {
				b.StopTimer()
				owner, _, manager, col := openDurableBulkGroupCommitTestCollection(b, fmt.Sprintf("bench_%s_%d", tc.name, iter), tc.indexCount)

				batchIDs := make([][][][]byte, tc.producers)
				batchDocs := make([][][][]byte, tc.producers)
				batchBacking := make([][]uint64, tc.producers)
				for p := 0; p < tc.producers; p++ {
					batchIDs[p] = make([][][]byte, tc.waves)
					batchDocs[p] = make([][][]byte, tc.waves)
					batchBacking[p] = make([]uint64, tc.waves)
					for w := 0; w < tc.waves; w++ {
						batchIDs[p][w], batchDocs[p][w], batchBacking[p][w] = buildIndexedBulkBSONBatch(b, iter*10000+p*tc.waves+w, tc.batchSize, tc.indexCount, 128)
					}
				}
				statsBefore := owner.Stats()
				syncsBefore := parseStatUint64(b, statsBefore, "treedb.command_wal.group_commit.syncs_total")
				partsBefore := parseStatUint64(b, statsBefore, "treedb.command_wal.group_commit.participants_total")

				b.StartTimer()
				started := time.Now()
				start := make(chan struct{})
				errs := make([]error, tc.producers)
				var wg sync.WaitGroup
				for p := 0; p < tc.producers; p++ {
					wg.Add(1)
					go func(pid int) {
						defer wg.Done()
						<-start
						for w := 0; w < tc.waves; w++ {
							if _, err := col.InsertBatchValidatedBSONOwnedNoResultIDs(batchIDs[pid][w], batchDocs[pid][w], batchBacking[pid][w]); err != nil {
								errs[pid] = err
								return
							}
						}
					}(p)
				}
				close(start)
				wg.Wait()
				elapsed := time.Since(started)
				b.StopTimer()

				for p, err := range errs {
					if err != nil {
						b.Fatalf("producer %d failed: %v", p, err)
					}
				}
				statsAfter := owner.Stats()
				syncDelta := parseStatUint64(b, statsAfter, "treedb.command_wal.group_commit.syncs_total") - syncsBefore
				partsDelta := parseStatUint64(b, statsAfter, "treedb.command_wal.group_commit.participants_total") - partsBefore

				totalDocs += uint64(tc.producers * tc.waves * tc.batchSize)
				totalSyncs += syncDelta
				totalWaves += uint64(tc.waves)
				totalParticipants += partsDelta
				totalElapsed += elapsed

				_ = manager.Close()
				_ = owner.Close()
			}
			if totalElapsed > 0 {
				b.ReportMetric(float64(totalDocs)/totalElapsed.Seconds(), "docs/s")
			}
			if totalWaves > 0 {
				b.ReportMetric(float64(totalSyncs)/float64(totalWaves), "syncs/wave")
			}
			if totalSyncs > 0 {
				b.ReportMetric(float64(totalParticipants)/float64(totalSyncs), "avg_group")
			}
			b.ReportMetric(float64(totalSyncs)/float64(b.N), "syncs/op")
		})
	}
}
