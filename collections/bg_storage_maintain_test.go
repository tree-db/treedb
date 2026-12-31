package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/rootpublication"
)

func TestCollectionManagerAutoRegistersStorageMaintenanceHook(t *testing.T) {
	dir := t.TempDir()
	d, closeDB := openIndexBloatTestDB(t, "durable", dir)
	defer func() { _ = closeDB() }()

	mgr := NewCollectionManager(d)
	if mgr.storageMaintainUnregister == nil {
		t.Fatal("expected NewCollectionManager to auto-register storage maintenance coordinator hook on writable DB")
	}

	// Clean DB: coordinator hook plan must report zero collection debt and
	// running it must report didWork=false (never unconditionally true).
	plan, err := d.PlanStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		t.Fatalf("PlanStorageMaintenanceCoordinatorHooks clean: %v", err)
	}
	if plan.HasPendingOverlays || plan.StructuralDebt || plan.ReclaimableBytes > 0 {
		t.Fatalf("expected clean CollectionManager coordinator plan to have no debt, got %+v", plan)
	}
	acted, err := d.RunStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks clean: %v", err)
	}
	if acted {
		t.Fatal("expected clean CollectionManager coordinator hook to report acted=false")
	}

	// Closing the manager must unregister the hook cleanly.
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if mgr.storageMaintainUnregister != nil {
		t.Fatal("expected mgr.Close to clear storageMaintainUnregister")
	}
}

func TestHasActionableCollectionMaintenanceDebt_IgnoresUnsupportedIndexVacuum(t *testing.T) {
	unsupportedOnly := CompactStorageStats{
		Storage: backenddb.CompactStorageStats{
			RemainingDebt: backenddb.CompactStorageDebt{
				IndexVacuumRequired: true,
				IndexVacuumReason:   "chunk_slack",
			},
			Phases: []backenddb.CompactStoragePhaseStats{{
				Name:     "index-vacuum",
				Required: true,
				Status:   backenddb.CompactStoragePhaseStatusUnsupported,
				Skipped:  true,
			}},
		},
	}
	if hasActionableCollectionMaintenanceDebt(unsupportedOnly) {
		t.Fatal("expected unsupported index-vacuum-only debt not to be actionable")
	}

	plannedVacuum := unsupportedOnly
	plannedVacuum.Storage.Phases = []backenddb.CompactStoragePhaseStats{{
		Name:     "index-vacuum",
		Required: true,
		Status:   backenddb.CompactStoragePhaseStatusPlanned,
	}}
	if !hasActionableCollectionMaintenanceDebt(plannedVacuum) {
		t.Fatal("expected planned index-vacuum debt to be actionable")
	}

	withOtherDebt := unsupportedOnly
	withOtherDebt.Storage.RemainingDebt.ValueLogGCSegments = 1
	if !hasActionableCollectionMaintenanceDebt(withOtherDebt) {
		t.Fatal("expected non-vacuum storage debt to remain actionable even when index-vacuum is unsupported")
	}
}

func TestCollectionManager_E2E_OpenBackendWithCachedLeafLog_HeldSnapshotAndReopen(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}

	mgr := NewCollectionManager(backend)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("OpenCollection: %v", err)
	}

	// Write documents and verify PublishedWriteBytes advances on backend commits.
	beforeBytes := backend.PublishedWriteBytes()
	for i := 0; i < 30; i++ {
		doc := []byte(fmt.Sprintf(`{"_id":"doc-%03d","payload":"%0256d"}`, i, i))
		if _, err := col.Insert([]byte(fmt.Sprintf("doc-%03d", i)), doc); err != nil {
			_ = mgr.Close()
			_ = cleanup()
			t.Fatalf("Insert %d: %v", i, err)
		}
	}
	if err := backend.Checkpoint(); err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("Checkpoint: %v", err)
	}
	if afterBytes := backend.PublishedWriteBytes(); afterBytes <= beforeBytes {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("expected PublishedWriteBytes to advance on OpenBackendWithCachedLeafLog commits (before=%d after=%d)", beforeBytes, afterBytes)
	}

	// Hold a snapshot across concurrent appends and coordinator maintenance.
	snap := backend.AcquireSnapshot()
	if snap == nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatal("AcquireSnapshot returned nil")
	}
	for i := 30; i < 40; i++ {
		doc := []byte(fmt.Sprintf(`{"_id":"doc-%03d","payload":"%0256d"}`, i, i))
		if _, err := col.Insert([]byte(fmt.Sprintf("doc-%03d", i)), doc); err != nil {
			_ = snap.Close()
			_ = mgr.Close()
			_ = cleanup()
			t.Fatalf("Insert while snapshot held %d: %v", i, err)
		}
	}
	if _, err := backend.RunStorageMaintenanceCoordinatorHooks(context.Background()); err != nil {
		_ = snap.Close()
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks under held snapshot: %v", err)
	}
	_ = snap.Close()

	// Second coordinator pass on settled DB must report acted=false (no 53r/53c spin).
	if err := backend.Checkpoint(); err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("Checkpoint 2: %v", err)
	}
	_, _ = backend.RunStorageMaintenanceCoordinatorHooks(context.Background())
	acted, err := backend.RunStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks idle: %v", err)
	}
	if acted {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatal("expected settled CollectionManager coordinator hook to report acted=false")
	}

	if err := mgr.Close(); err != nil {
		_ = cleanup()
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := cleanup(); err != nil {
		t.Fatalf("cleanup: %v", err)
	}

	// Reopen and verify all 40 documents survived cleanly.
	backend2, cleanup2, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("reopen OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup2() }()
	mgr2 := NewCollectionManager(backend2)
	defer func() { _ = mgr2.Close() }()
	col2, err := mgr2.OpenCollection("docs")
	if err != nil {
		t.Fatalf("reopen OpenCollection: %v", err)
	}
	for i := 0; i < 40; i++ {
		got, err := col2.Get([]byte(fmt.Sprintf("doc-%03d", i)))
		if err != nil || len(got) == 0 {
			t.Fatalf("reopen Get doc-%03d: len=%d err=%v", i, len(got), err)
		}
	}
}

func TestBgStorageMaintain_AutoMaintainsTextV2AndLatchesClean(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: 25 * time.Millisecond,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "docs",
		TextIndexes: []TextIndexDefinition{{
			Name:    "lexical",
			Version: TextIndexVersionV2,
			Fields:  []TextIndexField{{Field: "body"}},
		}},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Phase 1: Insert 20 documents and delete 1 (5% deleted, well below
	// DefaultTextIndexMaintenancePolicy thresholds). Background maintenance must
	// see StructuralDebt=false, leave RootGeneration unchanged, and avoid backoff.
	belowIDs := make([][]byte, 20)
	belowDocs := make([][]byte, 20)
	for i := range belowIDs {
		belowIDs[i] = []byte(fmt.Sprintf("below-%03d", i))
		belowDocs[i] = []byte(fmt.Sprintf(`{"body":"steady shared term%d"}`, i%4))
	}
	if _, err := col.InsertBatch(belowIDs, belowDocs); err != nil {
		t.Fatalf("InsertBatch below threshold: %v", err)
	}
	if deleted, err := col.DeleteBatch([][]byte{belowIDs[0]}); err != nil || deleted != 1 {
		t.Fatalf("DeleteBatch below threshold: deleted=%d err=%v", deleted, err)
	}
	if err := backend.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint below threshold: %v", err)
	}

	belowStatus, err := col.TextIndexStatus("lexical")
	if err != nil {
		t.Fatalf("TextIndexStatus below threshold: %v", err)
	}
	if belowStatus.DeletedDocuments != 1 {
		t.Fatalf("expected DeletedDocuments=1 below threshold, got %+v", belowStatus)
	}

	plan, err := backend.PlanStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		t.Fatalf("PlanStorageMaintenanceCoordinatorHooks below threshold: %v", err)
	}
	if plan.StructuralDebt {
		t.Fatalf("expected below-threshold text_v2 debt to report StructuralDebt=false, got %+v", plan)
	}
	acted, err := backend.RunStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks below threshold: %v", err)
	}
	if acted {
		t.Fatal("expected below-threshold text_v2 coordinator hook to report acted=false")
	}

	// Wait for a post-seed autonomous audit to complete and park at 0-Hz
	// clean latch: first drain any in-flight pass that started during seeding,
	// snapshot postSeedRuns, bump coordinator epoch via NotifyStorageMaintenanceDirty
	// (so both an already-parked worker and an about-to-fire timer must execute
	// a fresh post-Notify clean audit), wait for that audit to finish, and
	// verify zero idle wakeups across 3 intervals / zero backoff / zero
	// spurious text_v2 rewrites.
	if err := backend.WaitBackgroundStorageMaintenanceIdle(context.Background()); err != nil {
		t.Fatalf("WaitBackgroundStorageMaintenanceIdle: %v", err)
	}
	postSeedRuns := bgStorageStatUint64(t, backend.Stats(), "treedb.bg_storage_compact.runs")
	backend.NotifyStorageMaintenanceDirty()
	waitForBGStorageStat(t, 5*time.Second, backend.Stats, "post-seed bg audit completion while below threshold", func(st map[string]string) bool {
		return st["treedb.bg_storage_compact.in_flight"] == "false" &&
			bgStorageStatUint64(t, st, "treedb.bg_storage_compact.runs") > postSeedRuns
	})
	// An in-flight or about-to-fire pre-notify pass can finish right after
	// NotifyStorageMaintenanceDirty and trigger one extra post-notify clean
	// audit before the worker latches at 0 Hz. Allow at most one such trailing
	// clean audit (runs <= postSeedRuns+2), then verify zero wakeups across 3
	// full idle intervals.
	var (
		latchedRuns uint64
		stBelow     map[string]string
		parked      bool
	)
	for attempt := 0; attempt < 2; attempt++ {
		if err := backend.WaitBackgroundStorageMaintenanceIdle(context.Background()); err != nil {
			t.Fatalf("WaitBackgroundStorageMaintenanceIdle post-notify: %v", err)
		}
		stStart := backend.Stats()
		latchedRuns = bgStorageStatUint64(t, stStart, "treedb.bg_storage_compact.runs")
		time.Sleep(3 * 25 * time.Millisecond)
		stBelow = backend.Stats()
		gotRuns := bgStorageStatUint64(t, stBelow, "treedb.bg_storage_compact.runs")
		gotStarted := bgStorageStatUint64(t, stBelow, "treedb.bg_storage_compact.started_runs")
		if gotRuns == latchedRuns && gotStarted == latchedRuns && stBelow["treedb.bg_storage_compact.in_flight"] == "false" {
			parked = true
			break
		}
		if gotRuns > postSeedRuns+2 {
			t.Fatalf("expected clean-latched worker to stay parked at 0 Hz (postSeedRuns=%d, latched=%d) across 3 idle intervals, got runs=%d started=%d (stats=%v)",
				postSeedRuns, latchedRuns, gotRuns, gotStarted, stBelow)
		}
	}
	if !parked || latchedRuns > postSeedRuns+2 {
		t.Fatalf("expected clean-latched worker to stay parked at 0 Hz (postSeedRuns=%d, latched=%d) across 3 idle intervals, got runs=%s started=%s (stats=%v)",
			postSeedRuns, latchedRuns, stBelow["treedb.bg_storage_compact.runs"], stBelow["treedb.bg_storage_compact.started_runs"], stBelow)
	}
	if got := bgStorageStatUint64(t, stBelow, "treedb.bg_storage_compact.no_progress_streak"); got != 0 {
		t.Fatalf("expected no_progress_streak=0 while below threshold, got %d (stats=%v)", got, stBelow)
	}
	if got := bgStorageStatUint64(t, stBelow, "treedb.bg_storage_compact.backoff_until_unix"); got != 0 {
		t.Fatalf("expected backoff_until_unix=0 while below threshold, got %d (stats=%v)", got, stBelow)
	}
	afterBelowStatus, err := col.TextIndexStatus("lexical")
	if err != nil {
		t.Fatalf("TextIndexStatus after below ticks: %v", err)
	}
	if afterBelowStatus.RootGeneration != belowStatus.RootGeneration {
		t.Fatalf("expected no spurious rewrite below threshold: beforeGen=%d afterGen=%d", belowStatus.RootGeneration, afterBelowStatus.RootGeneration)
	}

	// Phase 2: Push text_v2 debt across DefaultTextIndexMaintenancePolicy
	// thresholds (both >=256 micro posting blocks and >=10% deleted documents)
	// WITHOUT ever calling MaintainTextIndexes directly.
	const aboveN = 320
	aboveIDs := make([][]byte, aboveN)
	aboveDocs := make([][]byte, aboveN)
	for i := range aboveIDs {
		aboveIDs[i] = []byte(fmt.Sprintf("above-%03d", i))
		aboveDocs[i] = []byte(fmt.Sprintf(`{"body":"refund common policy uniqterm%03d"}`, i))
	}
	if _, err := col.InsertBatch(aboveIDs, aboveDocs); err != nil {
		t.Fatalf("InsertBatch above threshold: %v", err)
	}
	const deleteCount = 64
	if deleted, err := col.DeleteBatch(aboveIDs[:deleteCount]); err != nil || deleted != deleteCount {
		t.Fatalf("DeleteBatch above threshold: deleted=%d err=%v", deleted, err)
	}

	// Wait for autonomous bgStorageMaintainWorker to seal posting blocks and
	// purge tombstones with zero caller-side MaintainTextIndexes calls.
	deadline := time.Now().Add(10 * time.Second)
	var converged TextIndexStatus
	for time.Now().Before(deadline) {
		st, stErr := col.TextIndexStatus("lexical")
		if stErr != nil {
			t.Fatalf("TextIndexStatus poll: %v", stErr)
		}
		converged = st
		if st.RootGeneration > belowStatus.RootGeneration &&
			st.DeletedDocuments == 0 &&
			st.MicroPostingBlocks == 0 &&
			st.DeltaPostingBlocks == 0 &&
			st.StalePostings == 0 &&
			st.SealedPostingBlocks > 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if converged.RootGeneration <= belowStatus.RootGeneration ||
		converged.DeletedDocuments != 0 ||
		converged.MicroPostingBlocks != 0 ||
		converged.DeltaPostingBlocks != 0 ||
		converged.StalePostings != 0 ||
		converged.SealedPostingBlocks == 0 {
		t.Fatalf("expected autonomous bgStorageMaintainWorker to maintain text_v2 index; last status=%+v bg_stats=%v", converged, backend.Stats())
	}

	// Verify lexical search returns exact live document count after auto-maintenance.
	wantLiveRefund := aboveN - deleteCount
	res, err := col.SearchText(TextSearchOptions{
		IndexName:          "lexical",
		Query:              "refund",
		TopK:               aboveN,
		ResultMode:         TextSearchResultModeScoreOnly,
		CandidateLimit:     aboveN,
		MaxPostingsScanned: aboveN * 4,
	})
	if err != nil {
		t.Fatalf("SearchText post-maintenance: %v", err)
	}
	if len(res.Results) != wantLiveRefund {
		t.Fatalf("SearchText post-maintenance got %d results, want %d", len(res.Results), wantLiveRefund)
	}

	// Phase 3: Post-convergence quiescence and clean latch.
	planAfter, err := backend.PlanStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		t.Fatalf("PlanStorageMaintenanceCoordinatorHooks after maintenance: %v", err)
	}
	if planAfter.StructuralDebt {
		t.Fatalf("expected converged text_v2 index to report StructuralDebt=false, got %+v", planAfter)
	}
	actedAfter, err := backend.RunStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks after maintenance: %v", err)
	}
	if actedAfter {
		t.Fatal("expected converged coordinator hook to report acted=false")
	}

	// Wait for clean latch to settle and confirm zero backoff and zero extra rewrites.
	time.Sleep(120 * time.Millisecond)
	settledStats := backend.Stats()
	if got := bgStorageStatUint64(t, settledStats, "treedb.bg_storage_compact.no_progress_streak"); got != 0 {
		t.Fatalf("expected no_progress_streak=0 after convergence, got %d (stats=%v)", got, settledStats)
	}
	if got := bgStorageStatUint64(t, settledStats, "treedb.bg_storage_compact.backoff_until_unix"); got != 0 {
		t.Fatalf("expected backoff_until_unix=0 after convergence, got %d (stats=%v)", got, settledStats)
	}
	settledStatus, err := col.TextIndexStatus("lexical")
	if err != nil {
		t.Fatalf("TextIndexStatus settled: %v", err)
	}
	if settledStatus.RootGeneration != converged.RootGeneration {
		t.Fatalf("expected zero spurious rewrites after convergence: convergedGen=%d settledGen=%d", converged.RootGeneration, settledStatus.RootGeneration)
	}
}

func TestBgStorageMaintain_TextV2RespectsBulkIngestAndConcurrentWritesRace(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: 15 * time.Millisecond,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}

	mgr := NewCollectionManager(backend)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "docs",
		TextIndexes: []TextIndexDefinition{{
			Name:    "lexical",
			Version: TextIndexVersionV2,
			Fields:  []TextIndexField{{Field: "body"}},
		}},
	}); err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("OpenCollection: %v", err)
	}

	// Hold BulkIngest active while accumulating text_v2 debt above policy thresholds.
	endBulk := backend.BeginBulkIngest()
	const bulkN = 300
	ids := make([][]byte, bulkN)
	docs := make([][]byte, bulkN)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("bulk-%03d", i))
		docs[i] = []byte(fmt.Sprintf(`{"body":"alpha token%03d common"}`, i))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		endBulk()
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("InsertBatch bulk: %v", err)
	}
	if _, err := col.DeleteBatch(ids[:50]); err != nil {
		endBulk()
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("DeleteBatch bulk: %v", err)
	}

	waitForBGStorageStat(t, 5*time.Second, backend.Stats, "bulk ingest skip while active", func(st map[string]string) bool {
		return bgStorageStatUint64(t, st, "treedb.bg_storage_compact.bulk_ingest_skips_total") >= 1
	})
	duringBulk, err := col.TextIndexStatus("lexical")
	if err != nil {
		endBulk()
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("TextIndexStatus during bulk: %v", err)
	}
	if duringBulk.DeletedDocuments == 0 {
		endBulk()
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("expected text_v2 maintenance to defer during BulkIngest, got %+v", duringBulk)
	}

	// Release BulkIngest and verify autonomous maintenance converges automatically.
	endBulk()
	deadline := time.Now().Add(10 * time.Second)
	var afterBulk TextIndexStatus
	for time.Now().Before(deadline) {
		st, stErr := col.TextIndexStatus("lexical")
		if stErr != nil {
			_ = mgr.Close()
			_ = cleanup()
			t.Fatalf("TextIndexStatus after bulk: %v", stErr)
		}
		afterBulk = st
		if st.DeletedDocuments == 0 && st.MicroPostingBlocks == 0 && st.DeltaPostingBlocks == 0 && st.StalePostings == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if afterBulk.DeletedDocuments != 0 || afterBulk.MicroPostingBlocks != 0 || afterBulk.DeltaPostingBlocks != 0 || afterBulk.StalePostings != 0 {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("expected auto text_v2 maintenance after EndBulkIngest, got %+v", afterBulk)
	}

	// Concurrent writes, reads, and Close() while bgStorageMaintainWorker ticks
	// aggressively under -race.
	var stopWorkers atomic.Bool
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; !stopWorkers.Load() && i < 80; i++ {
			id := []byte(fmt.Sprintf("race-%03d", i))
			doc := []byte(fmt.Sprintf(`{"body":"concurrent alpha race%03d"}`, i))
			_, _ = col.Insert(id, doc)
			if i%3 == 0 {
				_ = col.Delete(id)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for !stopWorkers.Load() {
			_, _ = col.SearchText(TextSearchOptions{
				IndexName:          "lexical",
				Query:              "alpha",
				TopK:               32,
				ResultMode:         TextSearchResultModeScoreOnly,
				CandidateLimit:     64,
				MaxPostingsScanned: 512,
			})
			time.Sleep(2 * time.Millisecond)
		}
	}()

	time.Sleep(120 * time.Millisecond)
	stopWorkers.Store(true)
	wg.Wait()

	if err := mgr.Close(); err != nil {
		_ = cleanup()
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := cleanup(); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
}

func TestBgStorageMaintain_DeltaGatedVectorIndexAutoRefresh(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: 25 * time.Millisecond,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	const deltaThreshold = 16
	meta := &CollectionMeta{
		Name: "vec_auto",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				Columns: []ColumnStoreColumn{
					{
						Name:       "embedding",
						Path:       "embedding",
						ValueType:  ColumnStoreValueFloat32Vector,
						VectorDims: 16,
						Owner:      TypedStorageOwnerColumnPart,
					},
				},
			},
		},
		VectorIndexes: []VectorIndexDefinition{
			{
				Name:                  "embedding_graph",
				Field:                 "embedding",
				Metric:                VectorMetricCosine,
				Dimensions:            16,
				M:                     8,
				EfConstruction:        32,
				EfSearch:              32,
				Strategy:              VectorIndexStrategyColumnGraph,
				OnlineDeltaMaxVectors: deltaThreshold,
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	makeDocs := func(start, count int) ([][]byte, [][]byte) {
		ids := make([][]byte, count)
		docs := make([][]byte, count)
		for i := 0; i < count; i++ {
			idx := start + i
			ids[i] = []byte(fmt.Sprintf("v-%04d", idx))
			raw, err := json.Marshal(map[string]any{
				"embedding": makeDeterministicUnitVec16(idx + 1),
				"seq":       idx,
			})
			if err != nil {
				t.Fatalf("marshal vec doc %d: %v", idx, err)
			}
			docs[i] = raw
		}
		return ids, docs
	}

	// Phase 1: Unbuilt vector index must NEVER be cold-built by background
	// maintenance even when document count exceeds OnlineDeltaMaxVectors.
	initIDs, initDocs := makeDocs(0, 24)
	if _, err := col.InsertBatch(initIDs, initDocs); err != nil {
		t.Fatalf("InsertBatch initial: %v", err)
	}
	if err := backend.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint initial: %v", err)
	}
	planUnbuilt, err := backend.PlanStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		t.Fatalf("PlanStorageMaintenanceCoordinatorHooks unbuilt: %v", err)
	}
	if planUnbuilt.StructuralDebt {
		t.Fatalf("expected unbuilt vector index not to trigger StructuralDebt, got %+v", planUnbuilt)
	}
	unbuiltStatus, err := col.VectorIndexStatus("embedding_graph")
	if err != nil {
		t.Fatalf("VectorIndexStatus unbuilt: %v", err)
	}
	if unbuiltStatus.Loaded || unbuiltStatus.BaseGraphGeneration != 0 {
		t.Fatalf("expected unbuilt vector index to remain unbuilt, got %+v", unbuiltStatus)
	}

	// Phase 2: Build vector index once, then insert below-threshold rows (4 < 16).
	// Verify StructuralDebt remains false and no spurious rebuild occurs.
	builtStatus, err := col.RebuildVectorIndex("embedding_graph")
	if err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	if !builtStatus.Loaded || builtStatus.BaseGraphGeneration == 0 {
		t.Fatalf("expected loaded built vector index, got %+v", builtStatus)
	}
	smallIDs, smallDocs := makeDocs(24, 4)
	if _, err := col.InsertBatch(smallIDs, smallDocs); err != nil {
		t.Fatalf("InsertBatch small delta: %v", err)
	}
	if err := backend.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint small delta: %v", err)
	}
	planSmall, err := backend.PlanStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		t.Fatalf("PlanStorageMaintenanceCoordinatorHooks small delta: %v", err)
	}
	if planSmall.StructuralDebt {
		tsDebug, tsErr := col.planTypedStorageCompaction(context.Background())
		dueDebug, typedScalarDebug, inFlightDebug, vecErr := col.vectorIndexesMeetingMaintenancePolicy(context.Background())
		t.Fatalf("expected below-threshold vector delta (4 < %d) to report StructuralDebt=false, got %+v (ts=%+v tsErr=%v dueVecs=%v isTypedScalar=%v inFlight=%v vecErr=%v)", deltaThreshold, planSmall, tsDebug, tsErr, dueDebug, typedScalarDebug, inFlightDebug, vecErr)
	}

	// Phase 3: Insert 20 more rows in a single insert-only batch (total +24 >= 16,
	// liveParts=3 <= DefaultTypedStorageCompactPartThreshold=16, mutationParts=0).
	// Autonomous bgStorageMaintainWorker must detect the delta debt and refresh
	// the column_graph vector index automatically.
	bigIDs, bigDocs := makeDocs(28, 20)
	if _, err := col.InsertBatch(bigIDs, bigDocs); err != nil {
		t.Fatalf("InsertBatch big delta: %v", err)
	}

	deadline := time.Now().Add(10 * time.Second)
	var refreshed VectorIndexStatus
	for time.Now().Before(deadline) {
		st, stErr := col.VectorIndexStatus("embedding_graph")
		if stErr != nil {
			t.Fatalf("VectorIndexStatus poll: %v", stErr)
		}
		refreshed = st
		if st.Loaded && !st.RebuildNeeded && st.BaseGraphGeneration > builtStatus.BaseGraphGeneration && st.Stats.Nodes == 48 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !refreshed.Loaded || refreshed.RebuildNeeded || refreshed.BaseGraphGeneration <= builtStatus.BaseGraphGeneration || refreshed.Stats.Nodes != 48 {
		t.Fatalf("expected autonomous bgStorageMaintainWorker to refresh stale vector index; before=%+v after=%+v bg_stats=%v", builtStatus, refreshed, backend.Stats())
	}

	// Verify settled clean state (including automatic reclamation of the
	// superseded vector-index column_assets segment) and zero backoff after
	// vector refresh.
	planDeadline := time.Now().Add(5 * time.Second)
	var planAfter backenddb.CollectionMaintenancePlan
	for {
		planAfter, err = backend.PlanStorageMaintenanceCoordinatorHooks(context.Background())
		if err != nil {
			t.Fatalf("PlanStorageMaintenanceCoordinatorHooks after vector refresh: %v", err)
		}
		if !planAfter.StructuralDebt {
			break
		}
		if time.Now().After(planDeadline) {
			t.Fatalf("expected refreshed vector index to settle to StructuralDebt=false, got %+v", planAfter)
		}
		time.Sleep(15 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	stAfter := backend.Stats()
	if got := bgStorageStatUint64(t, stAfter, "treedb.bg_storage_compact.no_progress_streak"); got != 0 {
		t.Fatalf("expected no_progress_streak=0 after vector refresh, got %d (stats=%v)", got, stAfter)
	}
}

func TestBgStorageMaintain_AutoMaintainsTextV2OnUpdateOnlyStalePostingRatio(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: 25 * time.Millisecond,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "docs",
		TextIndexes: []TextIndexDefinition{{
			Name:    "lexical",
			Version: TextIndexVersionV2,
			Fields:  []TextIndexField{{Field: "body"}},
		}},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Single-document update-only workload: replacing the sole term leaves 1
	// stale posting out of 2 total postings (50% >= DefaultTextIndexMaintenancePolicy
	// MinStalePostingRatioPPM=10%) with zero deleted docs and only 2 micro blocks.
	if _, err := col.Insert([]byte("doc-1"), []byte(`{"body":"alpha"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	if _, _, err := col.Update([]byte("doc-1"), func([]byte) ([]byte, bool, error) {
		return []byte(`{"body":"beta"}`), true, nil
	}); err != nil {
		t.Fatalf("Update: %v", err)
	}

	deadline := time.Now().Add(10 * time.Second)
	var converged TextIndexStatus
	for time.Now().Before(deadline) {
		st, stErr := col.TextIndexStatus("lexical")
		if stErr != nil {
			t.Fatalf("TextIndexStatus poll: %v", stErr)
		}
		converged = st
		if st.StalePostings == 0 && st.MicroPostingBlocks == 0 && st.DeltaPostingBlocks == 0 && st.SealedPostingBlocks > 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if converged.StalePostings != 0 || converged.MicroPostingBlocks != 0 || converged.DeltaPostingBlocks != 0 || converged.SealedPostingBlocks == 0 {
		t.Fatalf("expected update-only 50%% stale-posting ratio to trigger autonomous text_v2 maintenance; last status=%+v bg_stats=%v", converged, backend.Stats())
	}

	resBeta, err := col.SearchText(TextSearchOptions{IndexName: "lexical", Query: "beta", TopK: 10})
	if err != nil || len(resBeta.Results) != 1 {
		t.Fatalf("SearchText(beta) got %+v err=%v want 1 hit", resBeta, err)
	}
	resAlpha, err := col.SearchText(TextSearchOptions{IndexName: "lexical", Query: "alpha", TopK: 10})
	if err != nil || len(resAlpha.Results) != 0 {
		t.Fatalf("SearchText(alpha) got %+v err=%v want 0 hits", resAlpha, err)
	}

	planAfter, err := backend.PlanStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		t.Fatalf("PlanStorageMaintenanceCoordinatorHooks after: %v", err)
	}
	if planAfter.StructuralDebt {
		t.Fatalf("expected converged update-only text_v2 index to report StructuralDebt=false, got %+v", planAfter)
	}
}

func TestBgStorageMaintain_VectorIndexSkipsManifestRefreshWhileOnlineCompactionInFlight(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	const deltaThreshold = 8
	meta := &CollectionMeta{
		Name: "vec_inflight",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				Columns: []ColumnStoreColumn{
					{
						Name:       "embedding",
						Path:       "embedding",
						ValueType:  ColumnStoreValueFloat32Vector,
						VectorDims: 16,
						Owner:      TypedStorageOwnerColumnPart,
					},
				},
			},
		},
		VectorIndexes: []VectorIndexDefinition{
			{
				Name:                  "embedding_graph",
				Field:                 "embedding",
				Metric:                VectorMetricCosine,
				Dimensions:            16,
				M:                     8,
				EfConstruction:        32,
				EfSearch:              32,
				Strategy:              VectorIndexStrategyColumnGraph,
				OnlineDeltaMaxVectors: deltaThreshold,
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	makeDocs := func(start, count int) ([][]byte, [][]byte) {
		ids := make([][]byte, count)
		docs := make([][]byte, count)
		for i := 0; i < count; i++ {
			idx := start + i
			ids[i] = []byte(fmt.Sprintf("v-%04d", idx))
			raw, err := json.Marshal(map[string]any{
				"embedding": makeDeterministicUnitVec16(idx + 1),
				"seq":       idx,
			})
			if err != nil {
				t.Fatalf("marshal vec doc %d: %v", idx, err)
			}
			docs[i] = raw
		}
		return ids, docs
	}

	initIDs, initDocs := makeDocs(0, 12)
	if _, err := col.InsertBatch(initIDs, initDocs); err != nil {
		t.Fatalf("InsertBatch initial: %v", err)
	}
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	moreIDs, moreDocs := makeDocs(12, 12)
	if _, err := col.InsertBatch(moreIDs, moreDocs); err != nil {
		t.Fatalf("InsertBatch more: %v", err)
	}
	if err := backend.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Simulate an in-flight online maybeTriggerAutoCompaction on this index.
	cs := col.getOnlineVectorCollectionState()
	def, err := col.declaredVectorIndexDefinition("embedding_graph")
	if err != nil {
		t.Fatalf("declaredVectorIndexDefinition: %v", err)
	}
	st := cs.getOrCreate(def)
	st.compacting.Store(true)
	defer st.compacting.Store(false)

	planInFlight, err := backend.PlanStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		t.Fatalf("PlanStorageMaintenanceCoordinatorHooks while in-flight: %v", err)
	}
	if planInFlight.StructuralDebt {
		t.Fatalf("expected in-flight online vector compaction to suppress manifest-delta StructuralDebt, got %+v", planInFlight)
	}
	if !planInFlight.HasHiddenPinnedDebt {
		t.Fatalf("expected in-flight online vector compaction to set HasHiddenPinnedDebt=true so clean latch stays disarmed until rebuild finishes, got %+v", planInFlight)
	}
	rebuilt, err := col.compactVectorIndexIfAutoMaintainDue(context.Background(), "embedding_graph")
	if err != nil {
		t.Fatalf("compactVectorIndexIfAutoMaintainDue while in-flight: %v", err)
	}
	if rebuilt {
		t.Fatal("expected compactVectorIndexIfAutoMaintainDue to skip while online compaction is in flight")
	}

	// Clearing in-flight flag makes the manifest delta actionable, and a second
	// call after rebuilding must skip cleanly without a redundant rebuild.
	st.compacting.Store(false)
	planDue, err := backend.PlanStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		t.Fatalf("PlanStorageMaintenanceCoordinatorHooks when idle: %v", err)
	}
	if !planDue.StructuralDebt {
		t.Fatalf("expected StructuralDebt=true after in-flight compaction cleared, got %+v", planDue)
	}
	rebuilt, err = col.compactVectorIndexIfAutoMaintainDue(context.Background(), "embedding_graph")
	if err != nil || !rebuilt {
		t.Fatalf("compactVectorIndexIfAutoMaintainDue due: rebuilt=%v err=%v", rebuilt, err)
	}
	rebuiltAgain, err := col.compactVectorIndexIfAutoMaintainDue(context.Background(), "embedding_graph")
	if err != nil || rebuiltAgain {
		t.Fatalf("expected second compactVectorIndexIfAutoMaintainDue to skip redundant rebuild: rebuilt=%v err=%v", rebuiltAgain, err)
	}

	// Verify online auto-compaction trigger arriving while coordinator holds
	// compaction ownership does not execute a redundant rebuild once the
	// coordinator rebuilds and rehydrates the clean graph.
	thirdIDs, thirdDocs := makeDocs(24, 12)
	if _, err := col.InsertBatch(thirdIDs, thirdDocs); err != nil {
		t.Fatalf("InsertBatch third: %v", err)
	}
	// Hydrate online state so st.shouldAutoCompactLocked() becomes true, then
	// hold compactSem as the coordinator while triggering maybeTriggerAutoCompaction.
	if _, _, err := col.onlineVectorSnapshotWithAutoCompact("embedding_graph", false); err != nil {
		t.Fatalf("onlineVectorSnapshotWithAutoCompact hydrate: %v", err)
	}
	beforeGenStatus, err := col.VectorIndexStatus("embedding_graph")
	if err != nil {
		t.Fatalf("VectorIndexStatus before concurrent trigger: %v", err)
	}
	releaseSem, err := cs.acquireCompact(context.Background())
	if err != nil {
		t.Fatalf("acquireCompact: %v", err)
	}
	// Trigger online auto-compaction while compactSem is held; it queues behind
	// compactSem while the coordinator rebuilds the graph.
	col.maybeTriggerAutoCompaction(cs, st)
	if _, err := col.compactVectorIndexHoldingLock(context.Background(), cs, "embedding_graph", time.Now()); err != nil {
		releaseSem()
		t.Fatalf("compactVectorIndexHoldingLock: %v", err)
	}
	afterCoordStatus, err := col.VectorIndexStatus("embedding_graph")
	if err != nil {
		releaseSem()
		t.Fatalf("VectorIndexStatus after coordinator rebuild: %v", err)
	}
	if afterCoordStatus.BaseGraphGeneration <= beforeGenStatus.BaseGraphGeneration {
		releaseSem()
		t.Fatalf("expected coordinator rebuild to advance BaseGraphGeneration: before=%d after=%d", beforeGenStatus.BaseGraphGeneration, afterCoordStatus.BaseGraphGeneration)
	}
	// Release compactSem so the queued online auto-compaction worker runs its
	// recheck; it must skip rebuilding because the graph is already current.
	releaseSem()
	deadline := time.Now().Add(5 * time.Second)
	for st.compacting.Load() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if st.compacting.Load() {
		t.Fatal("timed out waiting for queued online auto-compaction worker to exit")
	}
	finalStatus, err := col.VectorIndexStatus("embedding_graph")
	if err != nil {
		t.Fatalf("VectorIndexStatus final: %v", err)
	}
	if finalStatus.BaseGraphGeneration != afterCoordStatus.BaseGraphGeneration {
		t.Fatalf("expected queued online auto-compaction to skip redundant rebuild: afterCoordGen=%d finalGen=%d", afterCoordStatus.BaseGraphGeneration, finalStatus.BaseGraphGeneration)
	}

	// Verify release-then-recheck handoff protocol: claim st.compacting before a
	// hydrated burst insert so recordOnlineVectorUpserts -> maybeTriggerAutoCompaction
	// observes compacting=true and sets pendingCompaction=true. Releasing
	// compacting BEFORE Swap(false) guarantees the follow-up compaction runs.
	beforeHandoffStatus, err := col.VectorIndexStatus("embedding_graph")
	if err != nil {
		t.Fatalf("VectorIndexStatus before handoff: %v", err)
	}
	if !st.compacting.CompareAndSwap(false, true) {
		t.Fatal("expected st.compacting to be idle before handoff test")
	}
	st.pendingCompaction.Store(false)
	fourthIDs, fourthDocs := makeDocs(36, 12)
	if _, err := col.InsertBatch(fourthIDs, fourthDocs); err != nil {
		st.compacting.Store(false)
		t.Fatalf("InsertBatch fourth: %v", err)
	}
	if !st.pendingCompaction.Load() {
		st.compacting.Store(false)
		t.Fatal("expected concurrent hydrated InsertBatch to set pendingCompaction=true while compacting=true")
	}
	st.compacting.Store(false)
	if st.pendingCompaction.Swap(false) {
		st.mu.Lock()
		stillNeeds := st.shouldAutoCompactLocked()
		st.mu.Unlock()
		if stillNeeds {
			col.maybeTriggerAutoCompaction(cs, st)
		}
	}
	handoffDeadline := time.Now().Add(10 * time.Second)
	var handoffStatus VectorIndexStatus
	for time.Now().Before(handoffDeadline) {
		stNow, stErr := col.VectorIndexStatus("embedding_graph")
		if stErr != nil {
			t.Fatalf("VectorIndexStatus handoff poll: %v", stErr)
		}
		handoffStatus = stNow
		if stNow.Loaded && !stNow.RebuildNeeded && stNow.BaseGraphGeneration > beforeHandoffStatus.BaseGraphGeneration {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !handoffStatus.Loaded || handoffStatus.RebuildNeeded || handoffStatus.BaseGraphGeneration <= beforeHandoffStatus.BaseGraphGeneration {
		t.Fatalf("expected handoff-scheduled compaction to advance BaseGraphGeneration: before=%+v after=%+v", beforeHandoffStatus, handoffStatus)
	}
}

func TestBgStorageMaintain_TextV2PassBudgetYieldsAfterBudgetExhaustedAttempt(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "docs",
		TextIndexes: []TextIndexDefinition{
			{Name: "idx_a", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "a"}}},
			{Name: "idx_b", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "b"}}},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const n = 300
	ids := make([][]byte, n)
	docs := make([][]byte, n)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("d-%03d", i))
		docs[i] = []byte(fmt.Sprintf(`{"a":"termA%03d common","b":"termB%03d common"}`, i, i))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, err := col.DeleteBatch(ids[:60]); err != nil {
		t.Fatalf("DeleteBatch: %v", err)
	}

	metas, err := mgr.ListCollections()
	if err != nil {
		t.Fatalf("ListCollections: %v", err)
	}

	// Pass 1: Use a 1ns single-index duration cap so idx_a exhausts its budget
	// without rewriting. The pass must yield immediately after 1 attempt and
	// advance the rotating resume cursor so idx_b is not starved on Pass 2.
	rewritten, attempted, budgetHit, err := mgr.autoMaintainTextV2Pass(
		context.Background(),
		metas,
		DefaultTextIndexMaintenancePolicy(),
		time.Now(),
		defaultAutoMaintainTextIndexPassBudget,
		time.Nanosecond,
	)
	if err != nil {
		t.Fatalf("autoMaintainTextV2Pass pass 1: %v", err)
	}
	if rewritten != 0 || attempted != 1 || !budgetHit {
		t.Fatalf("expected immediate yield after BudgetExhausted attempt: rewritten=%d attempted=%d budgetHit=%v", rewritten, attempted, budgetHit)
	}

	// Pass 2: With cursor rotated past idx_a, a tight 0s pass budget (allowing 1
	// index per pass) must pick idx_b first and rewrite it even when idx_a is
	// still pending, preventing starvation across consecutive passes.
	rewritten2, attempted2, budgetHit2, err := mgr.autoMaintainTextV2Pass(
		context.Background(),
		metas,
		DefaultTextIndexMaintenancePolicy(),
		time.Now(),
		0,
		defaultAutoMaintainTextIndexMaxDuration,
	)
	if err != nil {
		t.Fatalf("autoMaintainTextV2Pass pass 2: %v", err)
	}
	if rewritten2 != 1 || attempted2 != 1 || budgetHit2 {
		t.Fatalf("expected pass 2 to rewrite sole eligible idx_b without spurious budgetHit (idx_a backed off): rewritten=%d attempted=%d budgetHit=%v", rewritten2, attempted2, budgetHit2)
	}
	stA, err := col.TextIndexStatus("idx_a")
	if err != nil {
		t.Fatalf("TextIndexStatus(idx_a): %v", err)
	}
	stB, err := col.TextIndexStatus("idx_b")
	if err != nil {
		t.Fatalf("TextIndexStatus(idx_b): %v", err)
	}
	if stB.DeletedDocuments != 0 || stB.MicroPostingBlocks != 0 {
		t.Fatalf("expected idx_b to be maintained on rotated pass 2, got %+v", stB)
	}
	if stA.DeletedDocuments == 0 {
		t.Fatalf("expected idx_a to remain untouched on pass 2 (rotated past idx_a), got %+v", stA)
	}
}

func TestBgStorageMaintain_MultiVectorOnlineAutoCompactPreservesSiblingRefresh(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	const deltaThreshold = 8
	meta := &CollectionMeta{
		Name: "vec_multi",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				Columns: []ColumnStoreColumn{
					{
						Name:       "emb_a",
						Path:       "emb_a",
						ValueType:  ColumnStoreValueFloat32Vector,
						VectorDims: 16,
						Owner:      TypedStorageOwnerColumnPart,
					},
					{
						Name:       "emb_b",
						Path:       "emb_b",
						ValueType:  ColumnStoreValueFloat32Vector,
						VectorDims: 16,
						Owner:      TypedStorageOwnerColumnPart,
					},
				},
			},
		},
		VectorIndexes: []VectorIndexDefinition{
			{
				Name:                  "graph_a",
				Field:                 "emb_a",
				Metric:                VectorMetricCosine,
				Dimensions:            16,
				M:                     8,
				EfConstruction:        32,
				EfSearch:              32,
				Strategy:              VectorIndexStrategyColumnGraph,
				OnlineDeltaMaxVectors: deltaThreshold,
			},
			{
				Name:                  "graph_b",
				Field:                 "emb_b",
				Metric:                VectorMetricCosine,
				Dimensions:            16,
				M:                     8,
				EfConstruction:        32,
				EfSearch:              32,
				Strategy:              VectorIndexStrategyColumnGraph,
				OnlineDeltaMaxVectors: deltaThreshold,
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	makeDocs := func(start, count int) ([][]byte, [][]byte) {
		ids := make([][]byte, count)
		docs := make([][]byte, count)
		for i := 0; i < count; i++ {
			idx := start + i
			ids[i] = []byte(fmt.Sprintf("m-%04d", idx))
			raw, err := json.Marshal(map[string]any{
				"emb_a": makeDeterministicUnitVec16(idx + 1),
				"emb_b": makeDeterministicUnitVec16(idx + 101),
			})
			if err != nil {
				t.Fatalf("marshal multi vec doc %d: %v", idx, err)
			}
			docs[i] = raw
		}
		return ids, docs
	}

	initIDs, initDocs := makeDocs(0, 12)
	if _, err := col.InsertBatch(initIDs, initDocs); err != nil {
		t.Fatalf("InsertBatch initial: %v", err)
	}
	beforeA, err := col.RebuildVectorIndex("graph_a")
	if err != nil {
		t.Fatalf("RebuildVectorIndex(graph_a): %v", err)
	}
	beforeB, err := col.RebuildVectorIndex("graph_b")
	if err != nil {
		t.Fatalf("RebuildVectorIndex(graph_b): %v", err)
	}
	// Seed a tiny delta and hydrate BOTH online vector states so the next batch
	// pushes both graph_a and graph_b over OnlineDeltaMaxVectors concurrently.
	seedIDs, seedDocs := makeDocs(12, 2)
	if _, err := col.InsertBatch(seedIDs, seedDocs); err != nil {
		t.Fatalf("InsertBatch seed: %v", err)
	}
	if _, _, err := col.onlineVectorSnapshotWithAutoCompact("graph_a", false); err != nil {
		t.Fatalf("hydrate graph_a: %v", err)
	}
	if _, _, err := col.onlineVectorSnapshotWithAutoCompact("graph_b", false); err != nil {
		t.Fatalf("hydrate graph_b: %v", err)
	}

	// Single batch crosses deltaThreshold for BOTH hydrated indexes while
	// background storage maintenance is disabled (-1). Both indexes must
	// complete their queued online auto-compactions despite sibling invalidation.
	burstIDs, burstDocs := makeDocs(14, 10)
	if _, err := col.InsertBatch(burstIDs, burstDocs); err != nil {
		t.Fatalf("InsertBatch burst: %v", err)
	}

	readGraphRecord := func(indexName string) (columnVectorGraphManifestSnapshot, bool) {
		snap := backend.AcquireSnapshot()
		if snap == nil {
			t.Fatal("AcquireSnapshot returned nil")
		}
		defer func() { _ = snap.Close() }()
		catalog, err := col.catalogForSnapshot(snap)
		if err != nil || catalog == nil {
			t.Fatalf("catalogForSnapshot: %v", err)
		}
		cfg := catalog.meta.Options.ColumnStore
		rootName := collectionColumnManifestRootName(catalog.meta.Name)
		if cfg.ManifestRoot != nil && cfg.ManifestRoot.Name != "" {
			rootName = cfg.ManifestRoot.Name
		}
		records, err := loadColumnManifestRecordsFromRoot(snap, catalog.rootID(rootName))
		if err != nil {
			t.Fatalf("loadColumnManifestRecordsFromRoot: %v", err)
		}
		rec, ok := findColumnVectorGraphManifestRecord(records, indexName)
		if !ok {
			return columnVectorGraphManifestSnapshot{}, false
		}
		graph, err := decodeColumnVectorGraphManifestRecord(rec.value)
		if err != nil {
			t.Fatalf("decodeColumnVectorGraphManifestRecord(%s): %v", indexName, err)
		}
		return graph, true
	}

	deadline := time.Now().Add(10 * time.Second)
	var afterA, afterB columnVectorGraphManifestSnapshot
	var okA, okB bool
	for time.Now().Before(deadline) {
		afterA, okA = readGraphRecord("graph_a")
		afterB, okB = readGraphRecord("graph_b")
		if okA && okB &&
			afterA.BaseManifestGeneration > beforeA.BaseGraphGeneration && afterA.RowCount == 24 &&
			afterB.BaseManifestGeneration > beforeB.BaseGraphGeneration && afterB.RowCount == 24 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !okA || afterA.BaseManifestGeneration <= beforeA.BaseGraphGeneration || afterA.RowCount != 24 {
		t.Fatalf("expected graph_a online auto-compaction to complete: beforeGen=%d after=%+v", beforeA.BaseGraphGeneration, afterA)
	}
	if !okB || afterB.BaseManifestGeneration <= beforeB.BaseGraphGeneration || afterB.RowCount != 24 {
		t.Fatalf("expected graph_b online auto-compaction to complete despite graph_a sibling invalidation: beforeGen=%d after=%+v", beforeB.BaseGraphGeneration, afterB)
	}
}

func createBgMaintainColumnAssetCollection(t *testing.T, mgr *CollectionManager, name string) *Collection {
	t.Helper()
	meta := &CollectionMeta{
		Name: name,
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				Columns: []ColumnStoreColumn{
					{
						Name:       "emb",
						Path:       "emb",
						ValueType:  ColumnStoreValueFloat32Vector,
						VectorDims: 16,
						Owner:      TypedStorageOwnerColumnPart,
					},
				},
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection(%s): %v", name, err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("OpenCollection(%s): %v", name, err)
	}
	return col
}

func seedReclaimableColumnAssetSegments(t *testing.T, col *Collection) ColumnAssetGCStats {
	t.Helper()
	ctx := context.Background()
	for batchIdx := 0; batchIdx < 3; batchIdx++ {
		ids := make([][]byte, 8)
		docs := make([][]byte, 8)
		for i := range ids {
			idx := batchIdx*8 + i
			ids[i] = []byte(fmt.Sprintf("%s-doc-%03d", col.Name(), idx))
			raw, err := json.Marshal(map[string]any{
				"emb":  makeDeterministicUnitVec16(idx + 1),
				"body": fmt.Sprintf("payload-%03d", idx),
			})
			if err != nil {
				t.Fatalf("marshal doc %d: %v", idx, err)
			}
			docs[i] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(%s, %d): %v", col.Name(), batchIdx, err)
		}
	}
	if _, err := col.DeleteBatch([][]byte{
		[]byte(fmt.Sprintf("%s-doc-000", col.Name())),
		[]byte(fmt.Sprintf("%s-doc-001", col.Name())),
	}); err != nil {
		t.Fatalf("DeleteBatch(%s): %v", col.Name(), err)
	}
	mergeStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact(%s): %v", col.Name(), err)
	}
	if !mergeStats.Compacted {
		t.Fatalf("expected ColumnStoreCompact(%s) to compact parts, got %+v", col.Name(), mergeStats)
	}
	if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
		t.Fatalf("AdvanceColumnAssetDurableFallback(%s): %v", col.Name(), err)
	}
	gcDry, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("ColumnAssetGC dry-run(%s): %v", col.Name(), err)
	}
	if gcDry.SegmentsEligible <= 0 {
		t.Fatalf("expected %s to have reclaimable column_assets segments after compaction+fallback, got %+v", col.Name(), gcDry)
	}
	return gcDry
}

func TestBgStorageMaintain_AutoReclaimsColumnAssetSegmentsAndLatchesClean(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()

	// Phase 1: Seed superseded, reclaimable column_assets segments with
	// background storage maintenance disabled so we deterministically verify
	// SegmentsEligible > 0 before the autonomous worker starts.
	seedOpts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	seedBackend, seedCleanup, err := treedb.OpenBackendWithCachedLeafLog(seedOpts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog(seed): %v", err)
	}
	seedMgr := NewCollectionManager(seedBackend)
	seedCol := createBgMaintainColumnAssetCollection(t, seedMgr, "col_assets")
	seededDry := seedReclaimableColumnAssetSegments(t, seedCol)
	if err := seedMgr.Close(); err != nil {
		_ = seedCleanup()
		t.Fatalf("seedMgr.Close: %v", err)
	}
	if err := seedCleanup(); err != nil {
		t.Fatalf("seedCleanup: %v", err)
	}

	// Phase 2: Reopen with autonomous background storage maintenance enabled
	// and verify superseded column_assets segments are reclaimed automatically
	// without callers ever invoking ColumnAssetGC manually.
	bgOpts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: 25 * time.Millisecond,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(bgOpts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog(bg): %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	col, err := mgr.OpenCollection("col_assets")
	if err != nil {
		t.Fatalf("OpenCollection(col_assets): %v", err)
	}

	deadline := time.Now().Add(10 * time.Second)
	var afterDry ColumnAssetGCStats
	for time.Now().Before(deadline) {
		afterDry, err = col.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
		if err != nil {
			t.Fatalf("ColumnAssetGC dry-run poll: %v", err)
		}
		if afterDry.SegmentsEligible == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if afterDry.SegmentsEligible != 0 {
		t.Fatalf("expected autonomous bg maintenance to reclaim %d column_assets segment(s); remaining=%d stats=%v",
			seededDry.SegmentsEligible, afterDry.SegmentsEligible, backend.Stats())
	}

	// Verify surviving documents remain intact after automatic reclamation.
	got, err := col.Get([]byte("col_assets-doc-005"))
	if err != nil || len(got) == 0 {
		t.Fatalf("Get surviving doc after auto ColumnAssetGC: len=%d err=%v", len(got), err)
	}

	// Phase 3: Debt-gated no-op and clean latch once 0 segments are reclaimable.
	metas, err := mgr.ListCollections()
	if err != nil {
		t.Fatalf("ListCollections: %v", err)
	}
	deleted, attempted, budgetHit, err := mgr.autoMaintainColumnAssetGCPass(
		ctx,
		metas,
		time.Now(),
		defaultAutoMaintainColumnAssetGCPassBudget,
		defaultAutoMaintainColumnAssetGCMaxDuration,
	)
	if err != nil {
		t.Fatalf("autoMaintainColumnAssetGCPass clean: %v", err)
	}
	if deleted != 0 || attempted != 0 || budgetHit {
		t.Fatalf("expected debt-gated no-op when 0 reclaimable segments, got deleted=%d attempted=%d budgetHit=%v", deleted, attempted, budgetHit)
	}

	time.Sleep(100 * time.Millisecond)
	settledStats := backend.Stats()
	if got := bgStorageStatUint64(t, settledStats, "treedb.bg_storage_compact.no_progress_streak"); got != 0 {
		t.Fatalf("expected no_progress_streak=0 after column_assets reclamation, got %d (stats=%v)", got, settledStats)
	}
	if got := bgStorageStatUint64(t, settledStats, "treedb.bg_storage_compact.backoff_until_unix"); got != 0 {
		t.Fatalf("expected backoff_until_unix=0 after column_assets reclamation, got %d (stats=%v)", got, settledStats)
	}
}

func TestBgStorageMaintain_ColumnAssetGCCursorRotationAndBudgetBounding(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	colA := createBgMaintainColumnAssetCollection(t, mgr, "col_a")
	colB := createBgMaintainColumnAssetCollection(t, mgr, "col_b")
	seedReclaimableColumnAssetSegments(t, colA)
	seedReclaimableColumnAssetSegments(t, colB)

	metas, err := mgr.ListCollections()
	if err != nil {
		t.Fatalf("ListCollections: %v", err)
	}

	// Pass 1: Exhausted pass budget allows 1 eligible collection per pass and
	// rotates the cursor past it so the second collection is processed next.
	deleted1, attempted1, budgetHit1, err := mgr.autoMaintainColumnAssetGCPass(
		ctx,
		metas,
		time.Now().Add(-time.Second),
		time.Nanosecond,
		defaultAutoMaintainColumnAssetGCMaxDuration,
	)
	if err != nil {
		t.Fatalf("autoMaintainColumnAssetGCPass pass 1: %v", err)
	}
	if deleted1 <= 0 || attempted1 != 1 || !budgetHit1 {
		t.Fatalf("expected pass 1 to reclaim 1 collection and yield on budget: deleted=%d attempted=%d budgetHit=%v",
			deleted1, attempted1, budgetHit1)
	}
	dryA1, err := colA.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("colA dry-run after pass 1: %v", err)
	}
	dryB1, err := colB.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("colB dry-run after pass 1: %v", err)
	}
	if (dryA1.SegmentsEligible == 0) == (dryB1.SegmentsEligible == 0) {
		t.Fatalf("expected exactly one collection reclaimed after pass 1: colA=%d colB=%d",
			dryA1.SegmentsEligible, dryB1.SegmentsEligible)
	}

	// Pass 2: Cursor rotated to the remaining collection; reclaims it cleanly.
	deleted2, attempted2, budgetHit2, err := mgr.autoMaintainColumnAssetGCPass(
		ctx,
		metas,
		time.Now(),
		defaultAutoMaintainColumnAssetGCPassBudget,
		defaultAutoMaintainColumnAssetGCMaxDuration,
	)
	if err != nil {
		t.Fatalf("autoMaintainColumnAssetGCPass pass 2: %v", err)
	}
	if deleted2 <= 0 || attempted2 != 1 || budgetHit2 {
		t.Fatalf("expected pass 2 to reclaim remaining collection without hitting budget: deleted=%d attempted=%d budgetHit=%v",
			deleted2, attempted2, budgetHit2)
	}
	dryA2, err := colA.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("colA dry-run after pass 2: %v", err)
	}
	dryB2, err := colB.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("colB dry-run after pass 2: %v", err)
	}
	if dryA2.SegmentsEligible != 0 || dryB2.SegmentsEligible != 0 {
		t.Fatalf("expected 0 remaining reclaimable segments after pass 2: colA=%d colB=%d",
			dryA2.SegmentsEligible, dryB2.SegmentsEligible)
	}

	// Pass 3: Debt-gated no-op when both collections have 0 reclaimable segments.
	deleted3, attempted3, budgetHit3, err := mgr.autoMaintainColumnAssetGCPass(
		ctx,
		metas,
		time.Now(),
		defaultAutoMaintainColumnAssetGCPassBudget,
		defaultAutoMaintainColumnAssetGCMaxDuration,
	)
	if err != nil {
		t.Fatalf("autoMaintainColumnAssetGCPass pass 3: %v", err)
	}
	if deleted3 != 0 || attempted3 != 0 || budgetHit3 {
		t.Fatalf("expected pass 3 no-op: deleted=%d attempted=%d budgetHit=%v", deleted3, attempted3, budgetHit3)
	}
}

func TestBgStorageMaintain_ColumnAssetGCRespectsContextCancellation(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	col := createBgMaintainColumnAssetCollection(t, mgr, "col_cancel")
	seeded := seedReclaimableColumnAssetSegments(t, col)

	metas, err := mgr.ListCollections()
	if err != nil {
		t.Fatalf("ListCollections: %v", err)
	}

	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()

	deleted, attempted, budgetHit, err := mgr.autoMaintainColumnAssetGCPass(
		cancelCtx,
		metas,
		time.Now(),
		defaultAutoMaintainColumnAssetGCPassBudget,
		defaultAutoMaintainColumnAssetGCMaxDuration,
	)
	if err != context.Canceled {
		t.Fatalf("expected context.Canceled, got err=%v", err)
	}
	if deleted != 0 || attempted != 0 || budgetHit {
		t.Fatalf("expected zero work on canceled context, got deleted=%d attempted=%d budgetHit=%v", deleted, attempted, budgetHit)
	}
	afterDry, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("dry-run after canceled pass: %v", err)
	}
	if afterDry.SegmentsEligible != seeded.SegmentsEligible {
		t.Fatalf("expected reclaimable segments unchanged after canceled pass: before=%d after=%d",
			seeded.SegmentsEligible, afterDry.SegmentsEligible)
	}
}

func TestBgStorageMaintain_ColumnAssetGCUnsupportedPlatformIsNoop(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	col := createBgMaintainColumnAssetCollection(t, mgr, "col_unsupported")
	seeded := seedReclaimableColumnAssetSegments(t, col)

	metas, err := mgr.ListCollections()
	if err != nil {
		t.Fatalf("ListCollections: %v", err)
	}

	deleted, attempted, budgetHit, err := mgr.autoMaintainColumnAssetGCPassWithSupport(
		ctx,
		metas,
		time.Now(),
		defaultAutoMaintainColumnAssetGCPassBudget,
		defaultAutoMaintainColumnAssetGCMaxDuration,
		false,
	)
	if err != nil {
		t.Fatalf("expected nil error on unsupported platform, got %v", err)
	}
	if deleted != 0 || attempted != 0 || budgetHit {
		t.Fatalf("expected zero-work no-op on unsupported platform, got deleted=%d attempted=%d budgetHit=%v",
			deleted, attempted, budgetHit)
	}
	afterDry, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("dry-run after unsupported pass: %v", err)
	}
	if afterDry.SegmentsEligible != seeded.SegmentsEligible {
		t.Fatalf("expected reclaimable segments unchanged on unsupported platform: before=%d after=%d",
			seeded.SegmentsEligible, afterDry.SegmentsEligible)
	}
}

func TestBgStorageMaintain_ColumnAssetGCCleanScansRespectPassBudgetAndRotateCursor(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	createBgMaintainColumnAssetCollection(t, mgr, "clean_empty")
	for _, name := range []string{"clean_a", "clean_b", "clean_c"} {
		col := createBgMaintainColumnAssetCollection(t, mgr, name)
		raw, err := json.Marshal(map[string]any{
			"emb":  makeDeterministicUnitVec16(1),
			"body": "clean-payload",
		})
		if err != nil {
			t.Fatalf("marshal %s doc: %v", name, err)
		}
		if _, err := col.Insert([]byte(name+"-doc-001"), raw); err != nil {
			t.Fatalf("Insert(%s): %v", name, err)
		}
	}

	metas, err := mgr.ListCollections()
	if err != nil {
		t.Fatalf("ListCollections: %v", err)
	}

	// Pass 1: With an already-exhausted pass budget, dry-run scanning of clean
	// collections must yield after the first scan and advance the cursor so
	// subsequent passes rotate across collections instead of rescanning from 0.
	deleted1, attempted1, budgetHit1, err := mgr.autoMaintainColumnAssetGCPass(
		ctx,
		metas,
		time.Now().Add(-time.Second),
		time.Nanosecond,
		defaultAutoMaintainColumnAssetGCMaxDuration,
	)
	if err != nil {
		t.Fatalf("autoMaintainColumnAssetGCPass clean pass 1: %v", err)
	}
	if deleted1 != 0 || attempted1 != 0 || !budgetHit1 {
		t.Fatalf("expected budgetHit=true after 1 clean scan: deleted=%d attempted=%d budgetHit=%v",
			deleted1, attempted1, budgetHit1)
	}
	cursor1 := mgr.autoMaintainColumnAssetGCCursor.Load()
	if cursor1 != 1 {
		t.Fatalf("expected cursor to advance to 1 after first clean scan, got %d", cursor1)
	}

	// Pass 2: Cursor rotates to index 1, yields after scanning index 1, and
	// advances cursor to 2.
	deleted2, attempted2, budgetHit2, err := mgr.autoMaintainColumnAssetGCPass(
		ctx,
		metas,
		time.Now().Add(-time.Second),
		time.Nanosecond,
		defaultAutoMaintainColumnAssetGCMaxDuration,
	)
	if err != nil {
		t.Fatalf("autoMaintainColumnAssetGCPass clean pass 2: %v", err)
	}
	if deleted2 != 0 || attempted2 != 0 || !budgetHit2 {
		t.Fatalf("expected budgetHit=true after rotated clean scan: deleted=%d attempted=%d budgetHit=%v",
			deleted2, attempted2, budgetHit2)
	}
	cursor2 := mgr.autoMaintainColumnAssetGCCursor.Load()
	if cursor2 != 2 {
		t.Fatalf("expected cursor to advance to 2 after second clean scan, got %d", cursor2)
	}
}

func TestBgStorageMaintain_CoordinatorRoutesStandaloneGCThroughBudgetedPass(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	colA := createBgMaintainColumnAssetCollection(t, mgr, "coord_a")
	colB := createBgMaintainColumnAssetCollection(t, mgr, "coord_b")
	seedReclaimableColumnAssetSegments(t, colA)
	seedReclaimableColumnAssetSegments(t, colB)

	// Force an exhausted ColumnAssetGC pass budget on the real coordinator hook
	// path so compactTypedStorage must NOT reclaim both collections eagerly.
	mgr.testAutoMaintainColumnAssetGCPassBudget.Store(-1)

	acted1, err := backend.RunStorageMaintenanceCoordinatorHooks(ctx)
	if err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks pass 1: %v", err)
	}
	if !acted1 {
		t.Fatal("expected coordinator pass 1 to reclaim 1 collection and report acted=true")
	}
	dryA1, err := colA.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("colA dry-run after coordinator pass 1: %v", err)
	}
	dryB1, err := colB.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("colB dry-run after coordinator pass 1: %v", err)
	}
	if (dryA1.SegmentsEligible == 0) == (dryB1.SegmentsEligible == 0) {
		t.Fatalf("expected coordinator pass 1 to reclaim exactly one GC-only collection under exhausted budget: colA=%d colB=%d",
			dryA1.SegmentsEligible, dryB1.SegmentsEligible)
	}

	acted2, err := backend.RunStorageMaintenanceCoordinatorHooks(ctx)
	if err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks pass 2: %v", err)
	}
	if !acted2 {
		t.Fatal("expected coordinator pass 2 to reclaim remaining collection and report acted=true")
	}
	dryA2, err := colA.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("colA dry-run after coordinator pass 2: %v", err)
	}
	dryB2, err := colB.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("colB dry-run after coordinator pass 2: %v", err)
	}
	if dryA2.SegmentsEligible != 0 || dryB2.SegmentsEligible != 0 {
		t.Fatalf("expected 0 remaining reclaimable segments after coordinator pass 2: colA=%d colB=%d",
			dryA2.SegmentsEligible, dryB2.SegmentsEligible)
	}

	mgr.testAutoMaintainColumnAssetGCPassBudget.Store(0)
	acted3, err := backend.RunStorageMaintenanceCoordinatorHooks(ctx)
	if err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks pass 3: %v", err)
	}
	if acted3 {
		t.Fatal("expected settled coordinator pass 3 to report acted=false")
	}
}

func TestBgStorageMaintain_CoordinatorAdvancesFallbackForStandaloneGC(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	col := createBgMaintainColumnAssetCollection(t, mgr, "col_fallback")
	for batchIdx := 0; batchIdx < 3; batchIdx++ {
		ids := make([][]byte, 8)
		docs := make([][]byte, 8)
		for i := range ids {
			idx := batchIdx*8 + i
			ids[i] = []byte(fmt.Sprintf("col_fallback-doc-%03d", idx))
			raw, err := json.Marshal(map[string]any{
				"emb":  makeDeterministicUnitVec16(idx + 1),
				"body": fmt.Sprintf("payload-%03d", idx),
			})
			if err != nil {
				t.Fatalf("marshal doc %d: %v", idx, err)
			}
			docs[i] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch %d: %v", batchIdx, err)
		}
	}
	if _, err := col.DeleteBatch([][]byte{[]byte("col_fallback-doc-000")}); err != nil {
		t.Fatalf("DeleteBatch: %v", err)
	}
	mergeStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
	})
	if err != nil || !mergeStats.Compacted {
		t.Fatalf("ColumnStoreCompact: stats=%+v err=%v", mergeStats, err)
	}
	// Intentionally do NOT call AdvanceColumnAssetDurableFallback here so the
	// superseded segment remains pinned only by the previous durable root.
	if err := backend.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	acted, err := backend.RunStorageMaintenanceCoordinatorHooks(ctx)
	if err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks: %v", err)
	}
	if !acted {
		t.Fatal("expected coordinator hook to advance fallback and reclaim superseded segments")
	}

	afterDry, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("ColumnAssetGC dry-run after coordinator: %v", err)
	}
	if afterDry.SegmentsEligible != 0 {
		t.Fatalf("expected 0 remaining reclaimable segments after coordinator fallback advance+GC, got %d", afterDry.SegmentsEligible)
	}
}

func TestBgStorageMaintain_ColumnAssetGCRespectsDeadlineWhileBarrierHeld(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	col := createBgMaintainColumnAssetCollection(t, mgr, "col_barrier")
	seeded := seedReclaimableColumnAssetSegments(t, col)

	metas, err := mgr.ListCollections()
	if err != nil {
		t.Fatalf("ListCollections: %v", err)
	}

	barrierEntered := make(chan struct{})
	releaseBarrier := make(chan struct{})
	barrierDone := make(chan error, 1)
	go func() {
		barrierDone <- WithVectorPartitionStorageBarrierV1(backend.Dir(), func() error {
			close(barrierEntered)
			<-releaseBarrier
			return nil
		})
	}()
	<-barrierEntered

	start := time.Now()
	deleted, attempted, budgetHit, err := mgr.autoMaintainColumnAssetGCPass(
		ctx,
		metas,
		time.Now(),
		defaultAutoMaintainColumnAssetGCPassBudget,
		80*time.Millisecond,
	)
	elapsed := time.Since(start)

	close(releaseBarrier)
	if bErr := <-barrierDone; bErr != nil {
		t.Fatalf("WithVectorPartitionStorageBarrierV1: %v", bErr)
	}

	if err != nil {
		t.Fatalf("expected local collection deadline timeout to yield without error, got %v", err)
	}
	if deleted != 0 || attempted != 1 || !budgetHit {
		t.Fatalf("expected budgetHit=true after 1 blocked attempt, got deleted=%d attempted=%d budgetHit=%v",
			deleted, attempted, budgetHit)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("expected blocked GC to respect 80ms per-collection deadline, took %v", elapsed)
	}
	afterDry, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("dry-run after blocked pass: %v", err)
	}
	if afterDry.SegmentsEligible != seeded.SegmentsEligible {
		t.Fatalf("expected reclaimable segments unchanged while barrier held: before=%d after=%d",
			seeded.SegmentsEligible, afterDry.SegmentsEligible)
	}
}

func TestBgStorageMaintain_ColumnAssetGCRespectsDeadlineWhileMutationLockHeld(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	col := createBgMaintainColumnAssetCollection(t, mgr, "col_mutlock")
	seeded := seedReclaimableColumnAssetSegments(t, col)

	metas, err := mgr.ListCollections()
	if err != nil {
		t.Fatalf("ListCollections: %v", err)
	}

	mgrCol, err := mgr.OpenCollection(col.Name())
	if err != nil {
		t.Fatalf("mgr.OpenCollection(%s): %v", col.Name(), err)
	}
	unlock := mgrCol.lockMutation()
	start := time.Now()
	deleted, attempted, budgetHit, err := mgr.autoMaintainColumnAssetGCPass(
		ctx,
		metas,
		time.Now(),
		defaultAutoMaintainColumnAssetGCPassBudget,
		80*time.Millisecond,
	)
	elapsed := time.Since(start)
	unlock.Unlock()

	if err != nil {
		t.Fatalf("expected local collection deadline timeout while mutation lock held to yield without error, got %v", err)
	}
	if deleted != 0 || attempted != 1 || !budgetHit {
		t.Fatalf("expected budgetHit=true after 1 mutation-lock-blocked attempt, got deleted=%d attempted=%d budgetHit=%v",
			deleted, attempted, budgetHit)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("expected mutation-lock-blocked GC to respect 80ms per-collection deadline, took %v", elapsed)
	}
	afterDry, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("dry-run after mutation-lock-blocked pass: %v", err)
	}
	if afterDry.SegmentsEligible != seeded.SegmentsEligible {
		t.Fatalf("expected reclaimable segments unchanged while mutation lock held: before=%d after=%d",
			seeded.SegmentsEligible, afterDry.SegmentsEligible)
	}
}

func TestBgStorageMaintain_ColumnAssetGCPropagatesJoinedPersistenceErrorOnDeadline(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	col := createBgMaintainColumnAssetCollection(t, mgr, "col_joinerr")
	seeded := seedReclaimableColumnAssetSegments(t, col)
	if seeded.SegmentsEligible < 2 {
		t.Fatalf("expected at least 2 reclaimable segments for multi-segment deadline test, got %d", seeded.SegmentsEligible)
	}

	metas, err := mgr.ListCollections()
	if err != nil {
		t.Fatalf("ListCollections: %v", err)
	}

	sentinelSyncErr := errors.New("injected column_assets dir sync failure")
	var unlinkCalls atomic.Int32
	const colTimeout = 500 * time.Millisecond

	columnAssetGCTestHookMu.Lock()
	prevBeforeUnlink := columnAssetStableDeleteBeforeUnlink
	prevSyncDir := syncColumnAssetGCDeletedSegmentsDir
	columnAssetStableDeleteBeforeUnlink = func() {
		if unlinkCalls.Add(1) == 1 {
			// Let the first segment unlink complete, then expire the local
			// per-collection deadline before the second segment check so
			// ColumnAssetGC enters finishWithStatus(context.DeadlineExceeded).
			time.Sleep(colTimeout + 30*time.Millisecond)
		}
	}
	syncColumnAssetGCDeletedSegmentsDir = func(string) error {
		return sentinelSyncErr
	}
	columnAssetGCTestHookMu.Unlock()
	defer func() {
		columnAssetGCTestHookMu.Lock()
		columnAssetStableDeleteBeforeUnlink = prevBeforeUnlink
		syncColumnAssetGCDeletedSegmentsDir = prevSyncDir
		columnAssetGCTestHookMu.Unlock()
	}()

	_, _, budgetHit, err := mgr.autoMaintainColumnAssetGCPass(
		ctx,
		metas,
		time.Now(),
		defaultAutoMaintainColumnAssetGCPassBudget,
		colTimeout,
	)
	if !errors.Is(err, sentinelSyncErr) {
		t.Fatalf("expected joined persistence error %q to be preserved (not swallowed as budget yield), got err=%v budgetHit=%v",
			sentinelSyncErr, err, budgetHit)
	}
	if budgetHit {
		t.Fatalf("expected budgetHit=false when persistence error is joined with deadline, got err=%v", err)
	}
}

func TestBgStorageMaintain_CoordinatorPreservesJoinedStalePlanAndSyncError(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	injectedSyncErr := errors.New("injected stale-plan dir sync failure")
	if isBenignCollectionAutoMaintainError(errors.Join(ErrColumnAssetGCPlanStale, injectedSyncErr)) {
		t.Fatal("expected mixed stale-plan + sync error not to be classified as benign")
	}
	if isBenignCollectionAutoMaintainError(fmt.Errorf("maintenance: %w", errors.Join(ErrColumnAssetGCPlanStale, injectedSyncErr))) {
		t.Fatal("expected wrapped mixed stale-plan + sync error not to be classified as benign")
	}
	if isBenignCollectionAutoMaintainError(errors.Join(backenddb.ErrClosed, injectedSyncErr)) {
		t.Fatal("expected mixed closed + sync error not to be classified as benign")
	}
	if isBenignCollectionAutoMaintainError(fmt.Errorf("maintenance: %w", errors.Join(backenddb.ErrClosed, injectedSyncErr))) {
		t.Fatal("expected wrapped mixed closed + sync error not to be classified as benign")
	}
	if isClosedOnlyCollectionAutoMaintainError(errors.Join(backenddb.ErrClosed, injectedSyncErr)) {
		t.Fatal("expected mixed closed + sync error not to be classified as closed-only")
	}
	if !isBenignCollectionAutoMaintainError(errors.Join(ErrColumnAssetGCPlanStale, ErrConcurrentMutation)) {
		t.Fatal("expected joined all-benign errors to remain benign")
	}
	if !isBenignCollectionAutoMaintainError(errors.Join(backenddb.ErrRecoverableRootSetStale, rootpublication.ErrInvalidCandidate)) {
		t.Fatal("expected recoverable-root stale + ErrInvalidCandidate epoch race to remain benign")
	}
	if !isBenignCollectionAutoMaintainError(errors.Join(ErrColumnAssetGCPlanStale, backenddb.ErrRecoverableRootSetStale, rootpublication.ErrInvalidCandidate)) {
		t.Fatal("expected GC stale + recoverable-root stale + ErrInvalidCandidate epoch race to remain benign")
	}
	if isBenignCollectionAutoMaintainError(rootpublication.ErrInvalidCandidate) {
		t.Fatal("expected standalone ErrInvalidCandidate without stale-root sentinel not to be benign")
	}

	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	col := createBgMaintainColumnAssetCollection(t, mgr, "col_stalesync")
	seeded := seedReclaimableColumnAssetSegments(t, col)
	if seeded.SegmentsEligible < 2 {
		t.Fatalf("expected at least 2 reclaimable segments, got %d", seeded.SegmentsEligible)
	}

	var unlinks atomic.Int32
	restoreHooks := setColumnAssetGCTestHooks(func(path string) error {
		removeErr := os.Remove(path)
		if removeErr == nil && unlinks.Add(1) == 1 {
			// Advance the backend root after the first unlink so the next
			// segment verification fails with ErrColumnAssetGCPlanStale,
			// joining it with the injected directory sync failure.
			if setErr := backend.Set([]byte("bg-gc-stale-trigger"), []byte("1")); setErr != nil {
				t.Errorf("backend.Set trigger: %v", setErr)
			} else if cpErr := backend.Checkpoint(); cpErr != nil {
				t.Errorf("backend.Checkpoint trigger: %v", cpErr)
			}
		}
		return removeErr
	}, func(string) error {
		return injectedSyncErr
	})
	defer restoreHooks()

	_, err = backend.RunStorageMaintenanceCoordinatorHooks(ctx)
	if !errors.Is(err, ErrColumnAssetGCPlanStale) || !errors.Is(err, injectedSyncErr) {
		t.Fatalf("expected coordinator hook to propagate joined ErrColumnAssetGCPlanStale + injectedSyncErr, got err=%v", err)
	}
}

func TestBgStorageMaintain_ColumnAssetGCPropagatesSyncErrorDuringConcurrentClose(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	col := createBgMaintainColumnAssetCollection(t, mgr, "col_closesync")
	seedReclaimableColumnAssetSegments(t, col)

	metas, err := mgr.ListCollections()
	if err != nil {
		t.Fatalf("ListCollections: %v", err)
	}

	injectedSyncErr := errors.New("injected dir sync failure during concurrent close")
	restoreHooks := setColumnAssetGCTestHooks(nil, func(string) error {
		// Simulate manager shutdown starting concurrently while destructive GC
		// is finishing directory synchronization after unlinking a segment.
		mgr.closing.Store(true)
		return injectedSyncErr
	})
	defer restoreHooks()

	_, _, _, err = mgr.autoMaintainColumnAssetGCPass(
		ctx,
		metas,
		time.Now(),
		defaultAutoMaintainColumnAssetGCPassBudget,
		defaultAutoMaintainColumnAssetGCMaxDuration,
	)
	if !errors.Is(err, injectedSyncErr) {
		t.Fatalf("expected dir sync failure to propagate even when manager starts closing, got err=%v", err)
	}
}

func TestBgStorageMaintain_AutonomousWorkerRotatesPastCleanCollectionsWithoutBackoff(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()

	// Seed two clean collections preceding one collection with reclaimable
	// column_assets segments while autonomous maintenance is disabled.
	seedOpts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	seedBackend, seedCleanup, err := treedb.OpenBackendWithCachedLeafLog(seedOpts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog(seed): %v", err)
	}
	seedMgr := NewCollectionManager(seedBackend)
	for _, name := range []string{"aa_clean_1", "ab_clean_2"} {
		c := createBgMaintainColumnAssetCollection(t, seedMgr, name)
		raw, err := json.Marshal(map[string]any{
			"emb":  makeDeterministicUnitVec16(1),
			"body": "clean",
		})
		if err != nil {
			_ = seedMgr.Close()
			_ = seedCleanup()
			t.Fatalf("marshal %s: %v", name, err)
		}
		if _, err := c.Insert([]byte(name+"-doc-001"), raw); err != nil {
			_ = seedMgr.Close()
			_ = seedCleanup()
			t.Fatalf("Insert %s: %v", name, err)
		}
	}
	dirtySeed := createBgMaintainColumnAssetCollection(t, seedMgr, "zz_dirty")
	seedReclaimableColumnAssetSegments(t, dirtySeed)
	if err := seedMgr.Close(); err != nil {
		_ = seedCleanup()
		t.Fatalf("seedMgr.Close: %v", err)
	}
	if err := seedCleanup(); err != nil {
		t.Fatalf("seedCleanup: %v", err)
	}

	// Reopen with autonomous background maintenance enabled and an exhausted
	// per-pass GC budget so ticks 1 and 2 yield after scanning aa_clean_1 and
	// ab_clean_2 without deleting anything, then tick 3 reclaims zz_dirty.
	bgOpts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: 25 * time.Millisecond,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(bgOpts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog(bg): %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()
	mgr.testAutoMaintainColumnAssetGCPassBudget.Store(-1)

	dirtyCol, err := mgr.OpenCollection("zz_dirty")
	if err != nil {
		t.Fatalf("OpenCollection(zz_dirty): %v", err)
	}

	deadline := time.Now().Add(10 * time.Second)
	var afterDry ColumnAssetGCStats
	for time.Now().Before(deadline) {
		afterDry, err = dirtyCol.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
		if err != nil {
			t.Fatalf("ColumnAssetGC dry-run poll: %v", err)
		}
		if afterDry.SegmentsEligible == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if afterDry.SegmentsEligible != 0 {
		t.Fatalf("expected autonomous worker to rotate past clean collections and reclaim zz_dirty without entering backoff; remaining=%d stats=%v",
			afterDry.SegmentsEligible, backend.Stats())
	}
	st := backend.Stats()
	if got := bgStorageStatUint64(t, st, "treedb.bg_storage_compact.no_progress_streak"); got != 0 {
		t.Fatalf("expected no_progress_streak=0 across budget yields, got %d", got)
	}
	if got := bgStorageStatUint64(t, st, "treedb.bg_storage_compact.backoff_until_unix"); got != 0 {
		t.Fatalf("expected backoff_until_unix=0 across budget yields, got %d", got)
	}
}

func TestBgStorageMaintain_AutonomousWorkerPreservesJoinedStalePlanAndSyncError(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()

	seedOpts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	seedBackend, seedCleanup, err := treedb.OpenBackendWithCachedLeafLog(seedOpts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog(seed): %v", err)
	}
	seedMgr := NewCollectionManager(seedBackend)
	seedCol := createBgMaintainColumnAssetCollection(t, seedMgr, "col_worker_syncerr")
	seeded := seedReclaimableColumnAssetSegments(t, seedCol)
	if seeded.SegmentsEligible < 2 {
		_ = seedMgr.Close()
		_ = seedCleanup()
		t.Fatalf("expected >= 2 reclaimable segments, got %d", seeded.SegmentsEligible)
	}
	if err := seedMgr.Close(); err != nil {
		_ = seedCleanup()
		t.Fatalf("seedMgr.Close: %v", err)
	}
	if err := seedCleanup(); err != nil {
		t.Fatalf("seedCleanup: %v", err)
	}

	injectedSyncErr := errors.New("injected autonomous worker dir sync failure")
	var unlinks atomic.Int32
	var backendRef atomic.Pointer[backenddb.DB]
	restoreHooks := setColumnAssetGCTestHooks(func(path string) error {
		removeErr := os.Remove(path)
		if removeErr == nil && unlinks.Add(1) == 1 {
			if b := backendRef.Load(); b != nil {
				if setErr := b.Set([]byte("bg-worker-stale-trigger"), []byte("1")); setErr != nil {
					t.Errorf("backend.Set trigger: %v", setErr)
				} else if cpErr := b.Checkpoint(); cpErr != nil {
					t.Errorf("backend.Checkpoint trigger: %v", cpErr)
				}
			}
		}
		return removeErr
	}, func(string) error {
		return injectedSyncErr
	})
	defer restoreHooks()

	bgOpts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: 25 * time.Millisecond,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(bgOpts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog(bg): %v", err)
	}
	defer func() { _ = cleanup() }()
	backendRef.Store(backend)

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	deadline := time.Now().Add(10 * time.Second)
	var lastErr string
	for time.Now().Before(deadline) {
		st := backend.Stats()
		lastErr = st["treedb.bg_storage_compact.last_err"]
		if strings.Contains(lastErr, injectedSyncErr.Error()) {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !strings.Contains(lastErr, injectedSyncErr.Error()) {
		t.Fatalf("expected autonomous worker to preserve joined sync error in last_err, got %q (stats=%v)", lastErr, backend.Stats())
	}
}

func TestBgStorageMaintain_CoordinatorBudgetYieldRunsSubsequentHooks(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	// Seed 2 clean collections so the CollectionManager hook yields on budget
	// after scanning the first collection (continueRotation=true).
	for _, name := range []string{"hook_clean_a", "hook_clean_b"} {
		col := createBgMaintainColumnAssetCollection(t, mgr, name)
		raw, err := json.Marshal(map[string]any{
			"emb":  makeDeterministicUnitVec16(1),
			"body": "clean",
		})
		if err != nil {
			t.Fatalf("marshal %s: %v", name, err)
		}
		if _, err := col.Insert([]byte(name+"-doc-001"), raw); err != nil {
			t.Fatalf("Insert %s: %v", name, err)
		}
	}
	mgr.testAutoMaintainColumnAssetGCPassBudget.Store(-1)

	var secondHookRan atomic.Bool
	unreg := backend.RegisterStorageMaintenanceCoordinatorHook("second-hook", backenddb.StorageMaintenanceCoordinatorHook{
		RunCollectionMaintenance: func(context.Context) (bool, error) {
			secondHookRan.Store(true)
			return true, nil
		},
	})
	defer unreg()

	acted, err := backend.RunStorageMaintenanceCoordinatorHooks(ctx)
	if err != nil {
		t.Fatalf("expected second hook work to succeed despite first hook budget yield, got err=%v", err)
	}
	if !secondHookRan.Load() || !acted {
		t.Fatalf("expected subsequent coordinator hook to run after budget yield: secondHookRan=%v acted=%v", secondHookRan.Load(), acted)
	}
}

func TestBgStorageMaintain_SingleCollectionTimeoutDoesNotBypassBackoff(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	col := createBgMaintainColumnAssetCollection(t, mgr, "col_single_timeout")
	seedReclaimableColumnAssetSegments(t, col)

	metas, err := mgr.ListCollections()
	if err != nil {
		t.Fatalf("ListCollections: %v", err)
	}

	mgrCol, err := mgr.OpenCollection(col.Name())
	if err != nil {
		t.Fatalf("mgr.OpenCollection(%s): %v", col.Name(), err)
	}
	unlock := mgrCol.lockMutation()
	deleted, attempted, budgetHit, continueRotation, _, _, err := mgr.autoMaintainColumnAssetGCPassDetailed(
		ctx,
		metas,
		time.Now(),
		defaultAutoMaintainColumnAssetGCPassBudget,
		60*time.Millisecond,
		true,
	)
	unlock.Unlock()

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if deleted != 0 || attempted != 1 || !budgetHit {
		t.Fatalf("expected 1 blocked attempt with budgetHit=true, got deleted=%d attempted=%d budgetHit=%v", deleted, attempted, budgetHit)
	}
	if continueRotation {
		t.Fatal("expected continueRotation=false after full unsuccessful rotation over 1 candidate so outer worker applies normal backoff")
	}
}

func TestBgStorageMaintain_CoordinatorAdvancesFallbackUnderExhaustedBudget(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	// Collection 1 has fallback-pinned superseded segments (no manual fallback advance).
	colFB := createBgMaintainColumnAssetCollection(t, mgr, "aa_fallback")
	for batchIdx := 0; batchIdx < 3; batchIdx++ {
		ids := make([][]byte, 8)
		docs := make([][]byte, 8)
		for i := range ids {
			idx := batchIdx*8 + i
			ids[i] = []byte(fmt.Sprintf("aa_fallback-doc-%03d", idx))
			raw, err := json.Marshal(map[string]any{
				"emb":  makeDeterministicUnitVec16(idx + 1),
				"body": fmt.Sprintf("payload-%03d", idx),
			})
			if err != nil {
				t.Fatalf("marshal doc %d: %v", idx, err)
			}
			docs[i] = raw
		}
		if _, err := colFB.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch %d: %v", batchIdx, err)
		}
	}
	if _, err := colFB.DeleteBatch([][]byte{[]byte("aa_fallback-doc-000")}); err != nil {
		t.Fatalf("DeleteBatch: %v", err)
	}
	mergeStats, err := colFB.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
	})
	if err != nil || !mergeStats.Compacted {
		t.Fatalf("ColumnStoreCompact: stats=%+v err=%v", mergeStats, err)
	}

	// Collection 2 is clean.
	colClean := createBgMaintainColumnAssetCollection(t, mgr, "zz_clean")
	cleanRaw, err := json.Marshal(map[string]any{
		"emb":  makeDeterministicUnitVec16(1),
		"body": "clean",
	})
	if err != nil {
		t.Fatalf("marshal clean doc: %v", err)
	}
	if _, err := colClean.Insert([]byte("zz_clean-doc-001"), cleanRaw); err != nil {
		t.Fatalf("Insert clean: %v", err)
	}
	if err := backend.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Simulate an exhausted pass budget: pass 1 visits aa_fallback, advances
	// the DB-global durable fallback, and directly retries aa_fallback so it
	// reclaims immediately (acted=true) instead of scanning zz_clean and
	// falling into no-progress backoff.
	mgr.testAutoMaintainColumnAssetGCPassBudget.Store(-1)
	acted, err := backend.RunStorageMaintenanceCoordinatorHooks(ctx)
	if err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks: %v", err)
	}
	if !acted {
		t.Fatal("expected coordinator to advance fallback and reclaim aa_fallback even under exhausted pass budget")
	}
	afterDry, err := colFB.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("ColumnAssetGC dry-run after coordinator: %v", err)
	}
	if afterDry.SegmentsEligible != 0 {
		t.Fatalf("expected 0 remaining reclaimable segments on aa_fallback, got %d", afterDry.SegmentsEligible)
	}
}

func TestBgStorageMaintain_CoordinatorPreservesStandaloneMixedSegmentRewrite(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	ctx := context.Background()
	backend := openCollectionCommandWALDB(t, dir)
	defer func() { _ = backend.Close() }()

	col := openColumnStoreCollectionM10B(t, backend)
	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	// Append an unreferenced record to the active live .tca segment so the
	// collection has rewrite-eligible segment debt with 0 part-compaction debt
	// and 0 whole-segment GC candidates.
	writeColumnAssetReachabilityCandidateM15A(t, backend, col, 3, 99)
	if err := backend.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	beforePlan, err := col.planTypedStorageCompaction(ctx)
	if err != nil {
		t.Fatalf("planTypedStorageCompaction before: %v", err)
	}
	if beforePlan.PartCompactionNeeded || beforePlan.RemainingGCSegments != 0 || beforePlan.RemainingRewriteSegments == 0 {
		t.Fatalf("expected standalone rewrite-only debt (no part compaction, no whole-segment GC), got %+v", beforePlan)
	}

	acted, err := backend.RunStorageMaintenanceCoordinatorHooks(ctx)
	if err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks: %v", err)
	}
	if !acted {
		t.Fatal("expected coordinator hook to rewrite and reclaim standalone mixed/unknown segment debt")
	}

	afterPlan, err := col.planTypedStorageCompaction(ctx)
	if err != nil {
		t.Fatalf("planTypedStorageCompaction after: %v", err)
	}
	if afterPlan.RemainingRewriteSegments != 0 || afterPlan.RemainingGCSegments != 0 {
		t.Fatalf("expected 0 remaining rewrite/GC debt after coordinator pass, got %+v", afterPlan)
	}
	got, err := col.Get([]byte("e1"))
	if err != nil || len(got) == 0 {
		t.Fatalf("Get surviving doc after standalone mixed rewrite: len=%d err=%v", len(got), err)
	}
}

func TestBgStorageMaintain_MixedRewriteRespectsDeadlineWhileMutationLockHeld(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	ctx := context.Background()
	backend := openCollectionCommandWALDB(t, dir)
	defer func() { _ = backend.Close() }()

	col := openColumnStoreCollectionM10B(t, backend)
	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	writeColumnAssetReachabilityCandidateM15A(t, backend, col, 3, 99)
	if err := backend.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	mgrCol, err := mgr.OpenCollection(col.Name())
	if err != nil {
		t.Fatalf("mgr.OpenCollection(%s): %v", col.Name(), err)
	}
	unlock := mgrCol.lockMutation()
	var unlockOnce sync.Once
	releaseLock := func() { unlockOnce.Do(unlock.Unlock) }
	defer releaseLock()

	rwCtx, cancel := context.WithTimeout(ctx, 80*time.Millisecond)
	defer cancel()

	done := make(chan error, 1)
	start := time.Now()
	go func() {
		_, rwErr := mgrCol.columnAssetRewriteWithOptions(rwCtx, columnAssetRewriteOptions{
			evacuateUnknownSegments: true,
		})
		done <- rwErr
	}()

	var rwErr error
	select {
	case rwErr = <-done:
	case <-time.After(2 * time.Second):
		releaseLock()
		<-done
		t.Fatal("columnAssetRewriteWithOptions ignored ctx deadline while mutation lock was held")
	}
	elapsed := time.Since(start)
	releaseLock()

	if !errors.Is(rwErr, context.DeadlineExceeded) {
		t.Fatalf("expected columnAssetRewriteWithOptions to return context.DeadlineExceeded while mutation lock held, got %v", rwErr)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("expected mutation-lock-blocked mixed rewrite to respect 80ms ctx deadline, took %v", elapsed)
	}
}

func TestBgStorageMaintain_EmptyCollectionPrecedingDirtyCollectionRotatesCleanly(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()

	seedOpts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	seedBackend, seedCleanup, err := treedb.OpenBackendWithCachedLeafLog(seedOpts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog(seed): %v", err)
	}
	seedMgr := NewCollectionManager(seedBackend)
	// Collection 0: empty (no active manifest).
	createBgMaintainColumnAssetCollection(t, seedMgr, "aa_empty")
	// Collection 1: dirty (reclaimable whole segments).
	dirtySeed := createBgMaintainColumnAssetCollection(t, seedMgr, "bb_dirty")
	seedReclaimableColumnAssetSegments(t, dirtySeed)
	// Collection 2: clean (active manifest, 0 reclaimable segments).
	cleanSeed := createBgMaintainColumnAssetCollection(t, seedMgr, "cc_clean")
	cleanRaw, err := json.Marshal(map[string]any{
		"emb":  makeDeterministicUnitVec16(1),
		"body": "clean",
	})
	if err != nil {
		_ = seedMgr.Close()
		_ = seedCleanup()
		t.Fatalf("marshal clean doc: %v", err)
	}
	if _, err := cleanSeed.Insert([]byte("cc_clean-doc-001"), cleanRaw); err != nil {
		_ = seedMgr.Close()
		_ = seedCleanup()
		t.Fatalf("Insert clean: %v", err)
	}
	if err := seedMgr.Close(); err != nil {
		_ = seedCleanup()
		t.Fatalf("seedMgr.Close: %v", err)
	}
	if err := seedCleanup(); err != nil {
		t.Fatalf("seedCleanup: %v", err)
	}

	bgOpts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: 25 * time.Millisecond,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(bgOpts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog(bg): %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()
	// Force 1-collection-per-pass budget on both planning and execution.
	mgr.testAutoMaintainColumnAssetGCPassBudget.Store(-1)

	dirtyCol, err := mgr.OpenCollection("bb_dirty")
	if err != nil {
		t.Fatalf("OpenCollection(bb_dirty): %v", err)
	}

	deadline := time.Now().Add(10 * time.Second)
	var afterDry ColumnAssetGCStats
	for time.Now().Before(deadline) {
		afterDry, err = dirtyCol.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
		if err != nil {
			t.Fatalf("ColumnAssetGC dry-run poll: %v", err)
		}
		if afterDry.SegmentsEligible == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if afterDry.SegmentsEligible != 0 {
		t.Fatalf("expected autonomous worker to reclaim bb_dirty despite preceding empty collection under 1-collection budget; remaining=%d stats=%v",
			afterDry.SegmentsEligible, backend.Stats())
	}
}

func TestBgStorageMaintain_BudgetedCleanPlanningRotationConvergesToCleanLatch(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	for _, name := range []string{"idle_a", "idle_b", "idle_c"} {
		col := createBgMaintainColumnAssetCollection(t, mgr, name)
		raw, err := json.Marshal(map[string]any{
			"emb":  makeDeterministicUnitVec16(1),
			"body": "idle",
		})
		if err != nil {
			t.Fatalf("marshal %s: %v", name, err)
		}
		if _, err := col.Insert([]byte(name+"-doc-001"), raw); err != nil {
			t.Fatalf("Insert %s: %v", name, err)
		}
	}
	if err := backend.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Simulate 1-collection-per-pass planning budget across 3 clean collections.
	mgr.testAutoMaintainColumnAssetGCPassBudget.Store(-1)

	// Pass 1 & Pass 2: partial clean rotation keeps HasHiddenPinnedDebt=true
	// and IncompleteScan=true.
	for pass := 1; pass <= 2; pass++ {
		p, err := backend.PlanStorageMaintenanceCoordinatorHooks(ctx)
		if err != nil {
			t.Fatalf("plan pass %d: %v", pass, err)
		}
		if !p.HasHiddenPinnedDebt || !p.IncompleteScan {
			t.Fatalf("expected partial clean planning pass %d to report HasHiddenPinnedDebt=true and IncompleteScan=true, got %+v", pass, p)
		}
	}
	// Pass 3: completes clean rotation at the same CommitSeq ->
	// HasHiddenPinnedDebt=false and IncompleteScan=false.
	p3, err := backend.PlanStorageMaintenanceCoordinatorHooks(ctx)
	if err != nil {
		t.Fatalf("plan pass 3: %v", err)
	}
	if p3.HasHiddenPinnedDebt || p3.IncompleteScan || p3.StructuralDebt || p3.ReclaimableBytes != 0 {
		t.Fatalf("expected completed clean planning rotation to clear HasHiddenPinnedDebt and IncompleteScan for clean latch, got %+v", p3)
	}

	// Verify per-collection adaptive timeout scaling doubles on consecutive
	// timeouts up to 2m, preserves slow-collection strikes across fast sibling
	// scans and planning passes, and resets on that collection's success.
	if got := mgr.autoMaintainCollectionTimeout(false, "idle_a", defaultAutoMaintainColumnAssetGCMaxDuration); got != 15*time.Second {
		t.Fatalf("base timeout=%v want 15s", got)
	}
	mgr.recordAutoMaintainCollectionTimeout(false, "idle_a")
	mgr.recordAutoMaintainCollectionTimeout(true, "idle_a")
	if got := mgr.autoMaintainCollectionTimeout(false, "idle_a", defaultAutoMaintainColumnAssetGCMaxDuration); got != 30*time.Second {
		t.Fatalf("strike 1 GC timeout=%v want 30s", got)
	}
	// Resetting a sibling collection must NOT reset idle_a's planning or GC strikes.
	mgr.resetAutoMaintainCollectionTimeout(true, "idle_b")
	mgr.resetAutoMaintainCollectionTimeout(false, "idle_b")
	if got := mgr.autoMaintainCollectionTimeout(true, "idle_a", defaultAutoMaintainColumnAssetGCMaxDuration); got != 30*time.Second {
		t.Fatalf("sibling reset must preserve idle_a plan timeout (30s), got %v", got)
	}
	if got := mgr.autoMaintainCollectionTimeout(false, "idle_a", defaultAutoMaintainColumnAssetGCMaxDuration); got != 30*time.Second {
		t.Fatalf("sibling reset must preserve idle_a GC timeout (30s), got %v", got)
	}
	// A successful planning pass must NOT clear destructive GC timeout strikes.
	if _, err := backend.PlanStorageMaintenanceCoordinatorHooks(ctx); err != nil {
		t.Fatalf("plan after GC timeout strike: %v", err)
	}
	if got := mgr.autoMaintainCollectionTimeout(false, "idle_a", defaultAutoMaintainColumnAssetGCMaxDuration); got != 30*time.Second {
		t.Fatalf("expected planning pass to preserve idle_a GC timeout strike (30s), got %v", got)
	}
	mgr.recordAutoMaintainCollectionTimeout(false, "idle_a")
	if got := mgr.autoMaintainCollectionTimeout(false, "idle_a", defaultAutoMaintainColumnAssetGCMaxDuration); got != 60*time.Second {
		t.Fatalf("strike 2 timeout=%v want 60s", got)
	}
	mgr.recordAutoMaintainCollectionTimeout(false, "idle_a")
	if got := mgr.autoMaintainCollectionTimeout(false, "idle_a", defaultAutoMaintainColumnAssetGCMaxDuration); got != 2*time.Minute {
		t.Fatalf("strike 3 timeout=%v want 2m", got)
	}
	mgr.resetAutoMaintainCollectionTimeout(false, "idle_a")
	if got := mgr.autoMaintainCollectionTimeout(false, "idle_a", defaultAutoMaintainColumnAssetGCMaxDuration); got != 15*time.Second {
		t.Fatalf("reset timeout=%v want 15s", got)
	}
	// Verify rotation accounting rejects stale CommitSeq, requires distinct
	// collections, and aggregates per-collection reclaimable bytes across ticks.
	seq := mgr.currentAutoMaintainCommitSeq()
	if _, _, _, complete := mgr.recordAutoMaintainPlanRotation(seq-1, map[string]autoMaintainPlanCollectionEntry{
		"idle_a": {}, "idle_b": {}, "idle_c": {},
	}, 3); complete {
		t.Fatal("expected rotation accounting to reject pass whose CommitSeq advanced mid-scan")
	}
	mgr.resetAutoMaintainPlanCleanCoverage()
	if aggRecl, _, _, complete := mgr.recordAutoMaintainPlanRotation(seq, map[string]autoMaintainPlanCollectionEntry{
		"idle_a": {reclaimableBytes: 10 << 20, totalBytes: 200 << 20},
	}, 3); complete || aggRecl != 10<<20 {
		t.Fatalf("expected 1/3 incomplete with 10 MiB, got complete=%v aggRecl=%d", complete, aggRecl)
	}
	if aggRecl, _, _, complete := mgr.recordAutoMaintainPlanRotation(seq, map[string]autoMaintainPlanCollectionEntry{
		"idle_a": {reclaimableBytes: 10 << 20, totalBytes: 200 << 20},
	}, 3); complete || aggRecl != 10<<20 {
		t.Fatalf("expected duplicate idle_a scan not to double-count or complete, got complete=%v aggRecl=%d", complete, aggRecl)
	}
	if aggRecl, _, _, complete := mgr.recordAutoMaintainPlanRotation(seq, map[string]autoMaintainPlanCollectionEntry{
		"idle_c": {reclaimableBytes: 10 << 20, totalBytes: 200 << 20},
	}, 3); complete || aggRecl != 20<<20 {
		t.Fatalf("expected 2/3 incomplete with aggregate 20 MiB, got complete=%v aggRecl=%d", complete, aggRecl)
	}
	if aggRecl, _, _, complete := mgr.recordAutoMaintainPlanRotation(seq, map[string]autoMaintainPlanCollectionEntry{
		"idle_b": {},
	}, 3); !complete || aggRecl != 20<<20 {
		t.Fatalf("expected 3/3 complete with aggregate 20 MiB, got complete=%v aggRecl=%d", complete, aggRecl)
	}
	// Verify applyTypedStoragePlanStats preserves confirmed whole-segment GC debt
	// even if rewrite planning subsequently times out.
	partialStats := TypedStorageCompactionStats{
		Enabled:             true,
		RemainingGCSegments: 2,
		RemainingGCBytes:    4096,
	}
	for _, tc := range []struct {
		name          string
		deleteSupport bool
		wantBytes     int64
	}{
		{name: "with_exact_deletion", deleteSupport: true, wantBytes: 4096},
		{name: "without_exact_deletion"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var partialPlan backenddb.CollectionMaintenancePlan
			entry := applyTypedStoragePlanStatsWithSupport(&partialPlan, partialStats, tc.deleteSupport)
			if partialPlan.StructuralDebt != tc.deleteSupport || partialPlan.ReclaimableBytes != tc.wantBytes || entry.reclaimableBytes != tc.wantBytes {
				t.Fatalf("partial GC plan=%+v entry=%+v, want structural debt=%t and reclaimable bytes=%d", partialPlan, entry, tc.deleteSupport, tc.wantBytes)
			}
		})
	}
}

func TestBgStorageMaintain_SubthresholdRewriteBeforeGCDebtDoesNotLatchClean(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	seedOpts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	seedBackend, seedCleanup, err := treedb.OpenBackendWithCachedLeafLog(seedOpts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog(seed): %v", err)
	}
	seedMgr := NewCollectionManager(seedBackend)

	// Collection 0 ("aa_events"): tiny subthreshold mixed/unknown rewrite debt.
	if _, err := seedMgr.CreateCollection(&CollectionMeta{
		Name: "aa_events",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadNonColumn,
				Columns: []ColumnStoreColumn{
					{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
					{Name: "did", Path: "did", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}); err != nil {
		_ = seedMgr.Close()
		_ = seedCleanup()
		t.Fatalf("CreateCollection(aa_events): %v", err)
	}
	mixedCol, err := seedMgr.OpenCollection("aa_events")
	if err != nil {
		_ = seedMgr.Close()
		_ = seedCleanup()
		t.Fatalf("OpenCollection(aa_events): %v", err)
	}
	if _, err := mixedCol.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		_ = seedMgr.Close()
		_ = seedCleanup()
		t.Fatalf("Insert mixed: %v", err)
	}
	writeColumnAssetReachabilityCandidateM15A(t, seedBackend, mixedCol, 3, 99)

	// Collection 1 ("zz_gc"): whole-segment GC debt.
	gcSeed := createBgMaintainColumnAssetCollection(t, seedMgr, "zz_gc")
	seedReclaimableColumnAssetSegments(t, gcSeed)
	if err := seedMgr.Close(); err != nil {
		_ = seedCleanup()
		t.Fatalf("seedMgr.Close: %v", err)
	}
	if err := seedCleanup(); err != nil {
		t.Fatalf("seedCleanup: %v", err)
	}

	bgOpts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: 25 * time.Millisecond,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(bgOpts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog(bg): %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()
	// Force 1-collection-per-pass planning/GC budget so pass 1 sees only
	// "events" (tiny subthreshold rewrite bytes) and must NOT latch clean.
	mgr.testAutoMaintainColumnAssetGCPassBudget.Store(-1)

	gcCol, err := mgr.OpenCollection("zz_gc")
	if err != nil {
		t.Fatalf("OpenCollection(zz_gc): %v", err)
	}

	deadline := time.Now().Add(10 * time.Second)
	var afterDry ColumnAssetGCStats
	for time.Now().Before(deadline) {
		afterDry, err = gcCol.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
		if errors.Is(err, backenddb.ErrRecoverableRootSetStale) {
			// The worker can advance the root while this read-only poll runs.
			// Require a successful observation of zero eligible segments.
			time.Sleep(15 * time.Millisecond)
			continue
		}
		if err != nil {
			t.Fatalf("ColumnAssetGC dry-run poll: %v", err)
		}
		if afterDry.SegmentsEligible == 0 {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("expected autonomous worker not to latch clean after subthreshold rewrite collection and to reclaim zz_gc; remaining=%d lastPollErr=%v stats=%v",
		afterDry.SegmentsEligible, err, backend.Stats())
}

func TestBgStorageMaintain_ExternalIdentityPinDoesNotAdvanceFallbackCommitSeq(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	col := createBgMaintainColumnAssetCollection(t, mgr, "ext_pin")
	seedReclaimableColumnAssetSegments(t, col)

	// Inspect eligible segments and pin every one with an independent identity
	// pin (unrelated to recoverable roots / durable fallback).
	dry, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true, SegmentDetails: true})
	if err != nil {
		t.Fatalf("ColumnAssetGC dry-run: %v", err)
	}
	if dry.SegmentsEligible == 0 {
		t.Fatalf("expected eligible segments before pinning, got %+v", dry)
	}
	registry := backend.StableResourceIdentityPinRegistry()
	var openFiles []*os.File
	var tokens []*rootpublication.StableResourceToken
	defer func() {
		for _, tok := range tokens {
			tok.Release()
		}
		for _, f := range openFiles {
			_ = f.Close()
		}
	}()
	for _, entry := range dry.Plan.SegmentEntries {
		if entry.Status != ColumnAssetReachabilitySegmentReclaimable {
			continue
		}
		ref := ColumnAssetRef{Kind: ColumnAssetKindTCS1PartImage, Namespace: dry.Plan.Namespace, Generation: 1, FileID: entry.FileID, Length: entry.Bytes}
		segPath, err := columnAssetSegmentPath(backend.ColumnAssetRootDir(), ref)
		if err != nil {
			t.Fatalf("columnAssetSegmentPath(%d): %v", entry.FileID, err)
		}
		f, err := os.Open(segPath)
		if err != nil {
			t.Fatalf("open %s: %v", segPath, err)
		}
		openFiles = append(openFiles, f)
		tok, err := stableColumnAssetResourceTokenWithRegistry(f, ref, nil, registry)
		if err != nil {
			t.Fatalf("pin %s: %v", segPath, err)
		}
		tokens = append(tokens, tok)
	}
	if len(tokens) == 0 {
		t.Fatal("expected to pin at least one eligible segment")
	}

	// Verify ColumnAssetGC distinguishes external pins from recoverable-root pins.
	gcPinned, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{})
	if err != nil {
		t.Fatalf("ColumnAssetGC while externally pinned: %v", err)
	}
	if gcPinned.SegmentsDeleted != 0 || gcPinned.SegmentsRetainedByExternalPins != len(tokens) || gcPinned.SegmentsRetainedByRecoverableRoots != 0 {
		t.Fatalf("expected external-pin retention only: deleted=%d external=%d recoverable=%d wantExternal=%d",
			gcPinned.SegmentsDeleted, gcPinned.SegmentsRetainedByExternalPins, gcPinned.SegmentsRetainedByRecoverableRoots, len(tokens))
	}

	// Repeated coordinator maintenance passes must NOT call
	// AdvanceColumnAssetDurableFallback or advance CommitSeq when eligible
	// segments are retained only by independent resource pins.
	beforeSeq := mgr.currentAutoMaintainCommitSeq()
	for pass := 1; pass <= 2; pass++ {
		acted, err := backend.RunStorageMaintenanceCoordinatorHooks(ctx)
		if err != nil {
			t.Fatalf("RunStorageMaintenanceCoordinatorHooks pass %d: %v", pass, err)
		}
		if acted {
			t.Fatalf("pass %d: expected acted=false while all eligible segments are externally pinned", pass)
		}
		if gotSeq := mgr.currentAutoMaintainCommitSeq(); gotSeq != beforeSeq {
			t.Fatalf("pass %d: commit_seq advanced unnecessarily from %d to %d under external identity pin", pass, beforeSeq, gotSeq)
		}
	}

	// Release the external pins and confirm the next coordinator pass reclaims
	// the segments cleanly.
	for _, tok := range tokens {
		tok.Release()
	}
	tokens = nil
	for _, f := range openFiles {
		_ = f.Close()
	}
	openFiles = nil

	actedAfter, err := backend.RunStorageMaintenanceCoordinatorHooks(ctx)
	if err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks after unpin: %v", err)
	}
	if !actedAfter {
		t.Fatal("expected coordinator pass after releasing external pins to reclaim segments")
	}
	afterDry, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("ColumnAssetGC dry-run after unpin: %v", err)
	}
	if afterDry.SegmentsEligible != 0 {
		t.Fatalf("expected 0 eligible segments after unpin and GC, got %d", afterDry.SegmentsEligible)
	}
}

func TestBgStorageMaintain_CleanGCPassResetsTimeoutStrikes(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	col := createBgMaintainColumnAssetCollection(t, mgr, "clean_strikes")
	raw, err := json.Marshal(map[string]any{
		"emb":  makeDeterministicUnitVec16(1),
		"body": "clean-payload",
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if _, err := col.Insert([]byte("doc-1"), raw); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	if err := backend.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Simulate 3 consecutive GC scan timeouts pushing the collection deadline
	// to the 2m ceiling.
	for i := 0; i < 3; i++ {
		mgr.recordAutoMaintainCollectionTimeout(false, "clean_strikes")
	}
	if got := mgr.autoMaintainCollectionTimeout(false, "clean_strikes", defaultAutoMaintainColumnAssetGCMaxDuration); got != 2*time.Minute {
		t.Fatalf("expected 2m ceiling after 3 GC timeout strikes, got %v", got)
	}

	metas, err := mgr.ListCollections()
	if err != nil {
		t.Fatalf("ListCollections: %v", err)
	}
	pass := func(deleteSupported bool, wantTimeout time.Duration) {
		t.Helper()
		deleted, attempted, budgetHit, err := mgr.autoMaintainColumnAssetGCPassWithSupport(
			ctx,
			metas,
			time.Now(),
			defaultAutoMaintainColumnAssetGCPassBudget,
			defaultAutoMaintainColumnAssetGCMaxDuration,
			deleteSupported,
		)
		if err != nil {
			t.Fatalf("autoMaintainColumnAssetGCPass: %v", err)
		}
		if deleted != 0 || attempted != 0 || budgetHit {
			t.Fatalf("expected clean pass (deleted=0 attempted=0 budgetHit=false), got deleted=%d attempted=%d budgetHit=%t", deleted, attempted, budgetHit)
		}
		if got := mgr.autoMaintainCollectionTimeout(false, "clean_strikes", defaultAutoMaintainColumnAssetGCMaxDuration); got != wantTimeout {
			t.Fatalf("GC timeout after pass with exact deletion support=%t: got %v want %v", deleteSupported, got, wantTimeout)
		}
	}
	// An unavailable destructive GC pass cannot reset a collection's strikes.
	pass(false, 2*time.Minute)
	// A clean fixture exercises the read-only scan even without native
	// deletion support. The assertions above require zero deletion attempts.
	pass(true, defaultAutoMaintainColumnAssetGCMaxDuration)
}

func TestBgStorageMaintain_CoordinatorMutationLockDoesNotStallUnrelatedGCOrIgnoreCancel(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()
	mgr.testAutoMaintainRewriteLockTimeout.Store(int64(100 * time.Millisecond))

	// "aa_locked" sorts before "zz_gc" so the coordinator visits it first.
	// Seed a mutation part (delete) on aa_locked so PartCompactionNeeded=true.
	colLocked := createBgMaintainColumnAssetCollection(t, mgr, "aa_locked")
	raw, err := json.Marshal(map[string]any{
		"emb":  makeDeterministicUnitVec16(1),
		"body": "locked-col",
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if _, err := colLocked.Insert([]byte("locked-1"), raw); err != nil {
		t.Fatalf("Insert locked-1: %v", err)
	}
	if _, err := colLocked.Insert([]byte("locked-2"), raw); err != nil {
		t.Fatalf("Insert locked-2: %v", err)
	}
	if err := colLocked.Delete([]byte("locked-1")); err != nil {
		t.Fatalf("Delete locked-1: %v", err)
	}
	colGC := createBgMaintainColumnAssetCollection(t, mgr, "zz_gc")
	seedReclaimableColumnAssetSegments(t, colGC)

	unlock := colLocked.lockMutation()
	var unlockOnce sync.Once
	releaseLock := func() { unlockOnce.Do(unlock.Unlock) }
	defer releaseLock()

	// Watchdog so a regression cannot hang the test runner.
	stopWatchdog := make(chan struct{})
	defer close(stopWatchdog)
	go func() {
		select {
		case <-time.After(5 * time.Second):
			releaseLock()
		case <-stopWatchdog:
		}
	}()

	// Part 1: compactRootOverlays respects context deadline when mutation lock
	// is held instead of blocking indefinitely.
	cancelCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, overlayErr := colLocked.compactRootOverlays(cancelCtx)
	if !errors.Is(overlayErr, context.DeadlineExceeded) {
		t.Fatalf("expected compactRootOverlays under held mutation lock to return context.DeadlineExceeded, got %v", overlayErr)
	}
	if elapsed := time.Since(start); elapsed >= 2*time.Second {
		t.Fatalf("compactRootOverlays blocked past context deadline: elapsed=%v", elapsed)
	}

	// Part 2: Coordinator maintenance (with unbounded outer context) skips
	// overlay lock on aa_locked, bounds and defers aa_locked's contended
	// part compaction, and reclaims zz_gc promptly while aa_locked's mutation
	// lock is still held.
	coordStart := time.Now()
	acted, err := backend.RunStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks under sibling mutation lock: %v", err)
	}
	if elapsed := time.Since(coordStart); elapsed >= 2*time.Second {
		t.Fatalf("coordinator stalled on contended part compaction: elapsed=%v", elapsed)
	}
	if !acted {
		t.Fatal("expected coordinator to reclaim zz_gc while aa_locked mutation lock is held")
	}
	afterDry, err := colGC.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("ColumnAssetGC dry-run on zz_gc: %v", err)
	}
	if afterDry.SegmentsEligible != 0 {
		t.Fatalf("expected zz_gc to have 0 remaining eligible segments, got %d", afterDry.SegmentsEligible)
	}
}

func TestBgStorageMaintain_CoordinatorSchemaLockDoesNotStallUnrelatedGCOrIgnoreCancel(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	colLocked := createBgMaintainColumnAssetCollection(t, mgr, "aa_schema_locked")
	raw, err := json.Marshal(map[string]any{
		"emb":  makeDeterministicUnitVec16(1),
		"body": "schema-locked-col",
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if _, err := colLocked.Insert([]byte("locked-1"), raw); err != nil {
		t.Fatalf("Insert locked: %v", err)
	}
	colGC := createBgMaintainColumnAssetCollection(t, mgr, "zz_gc_after_schema")
	seedReclaimableColumnAssetSegments(t, colGC)

	unlockSchema := colLocked.lockCollectionSchemaWrite()
	var unlockOnce sync.Once
	releaseLock := func() { unlockOnce.Do(unlockSchema) }
	defer releaseLock()

	stopWatchdog := make(chan struct{})
	defer close(stopWatchdog)
	go func() {
		select {
		case <-time.After(5 * time.Second):
			releaseLock()
		case <-stopWatchdog:
		}
	}()

	// Part 1: compactRootOverlays respects context deadline while schema write
	// lock is held (e.g. concurrent index build).
	cancelCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, overlayErr := colLocked.compactRootOverlays(cancelCtx)
	if !errors.Is(overlayErr, context.DeadlineExceeded) {
		t.Fatalf("expected compactRootOverlays under held schema lock to return context.DeadlineExceeded, got %v", overlayErr)
	}
	if elapsed := time.Since(start); elapsed >= 2*time.Second {
		t.Fatalf("compactRootOverlays blocked past context deadline under schema lock: elapsed=%v", elapsed)
	}

	// Part 2: Coordinator maintenance proceeds past aa_schema_locked and
	// reclaims zz_gc_after_schema while aa_schema_locked's schema write lock is
	// still held.
	coordCtx, coordCancel := context.WithTimeout(ctx, 2*time.Second)
	defer coordCancel()
	acted, err := backend.RunStorageMaintenanceCoordinatorHooks(coordCtx)
	if err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks under sibling schema lock: %v", err)
	}
	if !acted {
		t.Fatal("expected coordinator to reclaim zz_gc_after_schema while aa_schema_locked schema lock is held")
	}
	afterDry, err := colGC.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("ColumnAssetGC dry-run on zz_gc_after_schema: %v", err)
	}
	if afterDry.SegmentsEligible != 0 {
		t.Fatalf("expected zz_gc_after_schema to have 0 remaining eligible segments, got %d", afterDry.SegmentsEligible)
	}
}

func TestBgStorageMaintain_CoordinatorDefersBlockedMixedRewriteToLaterHook(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()
	mgr.testAutoMaintainRewriteLockTimeout.Store(int64(100 * time.Millisecond))

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "aa_mixed_locked",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadNonColumn,
				Columns: []ColumnStoreColumn{
					{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
					{Name: "did", Path: "did", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	mixedCol, err := mgr.OpenCollection("aa_mixed_locked")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := mixedCol.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	writeColumnAssetReachabilityCandidateM15A(t, backend, mixedCol, 3, 99)

	// Confirm the collection is indeed standalone mixed-segment rewrite-eligible.
	dryBefore, err := mixedCol.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("ColumnAssetGC dry-run before: %v", err)
	}
	if dryBefore.Plan.Segments.Mixed == 0 && dryBefore.Plan.Segments.Unknown == 0 {
		t.Fatalf("expected mixed or unknown rewrite-eligible segment before coordinator run, got %+v", dryBefore.Plan.Segments)
	}

	var laterHookCalls atomic.Int32
	unregLater := backend.RegisterStorageMaintenanceCoordinatorHook("later-after-blocked-rewrite", backenddb.StorageMaintenanceCoordinatorHook{
		RunCollectionMaintenance: func(context.Context) (bool, error) {
			laterHookCalls.Add(1)
			return true, nil
		},
	})
	defer unregLater()

	// Hold aa_mixed_locked's mutation lock and run the real coordinator with a
	// background context (no outer deadline, matching the autonomous worker).
	unlock := mixedCol.lockMutation()
	var unlockOnce sync.Once
	releaseLock := func() { unlockOnce.Do(unlock.Unlock) }
	defer releaseLock()

	stopWatchdog := make(chan struct{})
	defer close(stopWatchdog)
	go func() {
		select {
		case <-time.After(5 * time.Second):
			releaseLock()
		case <-stopWatchdog:
		}
	}()

	start := time.Now()
	acted, err := backend.RunStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks with blocked mixed rewrite: %v", err)
	}
	if elapsed := time.Since(start); elapsed >= 2*time.Second {
		t.Fatalf("coordinator stalled on contended mixed-segment rewrite: elapsed=%v", elapsed)
	}
	if !acted || laterHookCalls.Load() != 1 {
		t.Fatalf("expected coordinator to defer blocked rewrite and run subsequent hook: acted=%v laterHookCalls=%d", acted, laterHookCalls.Load())
	}

	// Release the mutation lock, confirm #1208 recorded rewrite backoff after
	// the lock timeout, reset backoff (simulating retry window elapsed), and
	// confirm the next coordinator pass rewrites the mixed segment cleanly.
	releaseLock()
	if !mgr.isAutoMaintainTypedBackedOff(autoMaintainTypedPhaseRewrite, "aa_mixed_locked") {
		t.Fatalf("expected rewrite backoff to be recorded after lock timeout")
	}
	mgr.resetAutoMaintainTypedBackoff(autoMaintainTypedPhaseRewrite, "aa_mixed_locked")
	if _, err := backend.RunStorageMaintenanceCoordinatorHooks(context.Background()); err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks after lock release: %v", err)
	}
	dryAfter, err := mixedCol.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("ColumnAssetGC dry-run after: %v", err)
	}
	if dryAfter.Plan.Segments.Mixed != 0 || dryAfter.Plan.Segments.Unknown != 0 {
		t.Fatalf("expected mixed/unknown segment to be rewritten after mutation lock released, remaining mixed=%d unknown=%d", dryAfter.Plan.Segments.Mixed, dryAfter.Plan.Segments.Unknown)
	}
}

func TestBgStorageMaintain_PostRewriteBlockedGCDoesNotStallCoordinator(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()
	mgr.testAutoMaintainRewriteLockTimeout.Store(int64(100 * time.Millisecond))

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "aa_rewrite_barrier",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadNonColumn,
				Columns: []ColumnStoreColumn{
					{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
					{Name: "did", Path: "did", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("aa_rewrite_barrier")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	writeColumnAssetReachabilityCandidateM15A(t, backend, col, 3, 99)

	var laterHookCalls atomic.Int32
	unregLater := backend.RegisterStorageMaintenanceCoordinatorHook("later-after-post-rewrite-gc", backenddb.StorageMaintenanceCoordinatorHook{
		RunCollectionMaintenance: func(context.Context) (bool, error) {
			laterHookCalls.Add(1)
			return true, nil
		},
	})
	defer unregLater()

	// Hold the vector-partition storage barrier so the rewrite itself succeeds
	// while post-rewrite ColumnAssetGC blocks on the barrier and hits its local
	// deadline.
	barrierAcquired := make(chan struct{})
	releaseBarrier := make(chan struct{})
	barrierDone := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseBarrier) }) }
	defer func() {
		release()
		<-barrierDone
	}()
	go func() {
		defer close(barrierDone)
		_ = WithVectorPartitionStorageBarrierV1(backend.Dir(), func() error {
			close(barrierAcquired)
			select {
			case <-releaseBarrier:
			case <-time.After(5 * time.Second):
			}
			return nil
		})
	}()
	<-barrierAcquired

	start := time.Now()
	acted, err := backend.RunStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks under post-rewrite GC barrier: %v", err)
	}
	if elapsed := time.Since(start); elapsed >= 2*time.Second {
		t.Fatalf("coordinator stalled on post-rewrite GC barrier: elapsed=%v", elapsed)
	}
	if !acted || laterHookCalls.Load() != 1 {
		t.Fatalf("expected rewrite progress preserved and later hook executed: acted=%v laterHookCalls=%d", acted, laterHookCalls.Load())
	}

	// Rewrite succeeded (mixed/unknown cleared) while old segment awaits GC.
	dryMid, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("ColumnAssetGC dry-run mid: %v", err)
	}
	if dryMid.Plan.Segments.Mixed != 0 || dryMid.Plan.Segments.Unknown != 0 {
		t.Fatalf("expected rewrite to succeed before blocked post-rewrite GC, got %+v", dryMid.Plan.Segments)
	}
	if dryMid.SegmentsEligible == 0 {
		t.Fatalf("expected deferred old segment to remain eligible for GC, got %+v", dryMid)
	}

	// Release barrier and confirm the next coordinator pass reclaims the segment.
	release()
	<-barrierDone
	if _, err := backend.RunStorageMaintenanceCoordinatorHooks(context.Background()); err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks after barrier release: %v", err)
	}
	dryAfter, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("ColumnAssetGC dry-run after: %v", err)
	}
	if dryAfter.SegmentsEligible != 0 {
		t.Fatalf("expected 0 eligible segments after barrier release and GC, got %d", dryAfter.SegmentsEligible)
	}
}

func TestBgStorageMaintain_PostCompactionRewriteLockTimeoutPreservesVectorServing(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()
	mgr.testAutoMaintainRewriteLockTimeout.Store(int64(100 * time.Millisecond))

	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "vec_post_compact_timeout",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadNonColumn,
				Columns: []ColumnStoreColumn{
					{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
					{Name: "did", Path: "did", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
					{Name: "emb", Path: "emb", ValueType: ColumnStoreValueFloat32Vector, VectorDims: 16, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
		VectorIndexes: []VectorIndexDefinition{
			{
				Name:           "emb_graph",
				Field:          "emb",
				Metric:         VectorMetricCosine,
				Dimensions:     16,
				M:              8,
				EfConstruction: 32,
				EfSearch:       32,
				Strategy:       VectorIndexStrategyColumnGraph,
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("vec_post_compact_timeout")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Insert initial batch and build the column_graph vector index.
	initIDs := make([][]byte, 12)
	initDocs := make([][]byte, 12)
	for i := range initIDs {
		initIDs[i] = []byte(fmt.Sprintf("doc-%03d", i))
		raw, err := json.Marshal(map[string]any{
			"time_us": i + 1,
			"kind":    "like",
			"did":     fmt.Sprintf("d%d", i),
			"emb":     makeDeterministicUnitVec16(i + 1),
		})
		if err != nil {
			t.Fatalf("marshal %d: %v", i, err)
		}
		initDocs[i] = raw
	}
	if _, err := col.InsertBatch(initIDs, initDocs); err != nil {
		t.Fatalf("InsertBatch init: %v", err)
	}
	builtBefore, err := col.RebuildVectorIndex("emb_graph")
	if err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	if !builtBefore.Loaded {
		t.Fatalf("expected built vector index to be loaded, got %+v", builtBefore)
	}

	// Create mutation-part debt so PartCompactionNeeded=true.
	for i := 0; i < 4; i++ {
		if err := col.Delete([]byte(fmt.Sprintf("doc-%03d", i))); err != nil {
			t.Fatalf("Delete %d: %v", i, err)
		}
	}

	// Hook fires AFTER ColumnStoreCompact has published compacted parts and
	// right BEFORE post-compaction rewrite discovery:
	// 1) append an unreferenced candidate asset to the newly compacted segment
	//    so post-compaction unknown-segment rewrite is eligible, and
	// 2) hold the mutation lock for 250ms (> 100ms rewriteLockTimeout) so the
	//    rewrite times out on the lock and is deferred, then release it so
	//    vector index rebuild + serving restoration can complete.
	var hookFired atomic.Int32
	var hookErr atomic.Value
	var hookWG sync.WaitGroup
	hookFn := func(target *Collection) {
		if target.Name() != col.Name() || hookFired.Add(1) != 1 {
			return
		}
		colCfg := target.Meta().Options.ColumnStore
		encodedCand, _, encErr := encodeColumnPhysicalAsset(columnPhysicalAssetEncodeInput{
			Collection:        target.Name(),
			Namespace:         colCfg.AssetManager.Namespace,
			Generation:        99,
			PartID:            99,
			AppliedCommandLSN: backend.State().AppliedCommandLSN + 1,
			Operation:         ColumnPublishOperationInsert,
			SchemaHash:        colCfg.SchemaHash,
			Columns:           colCfg.Columns,
			Rows: []columnDeclaredRow{{
				ID: []byte("unreferenced-candidate"),
				Values: []columnDeclaredValue{
					{Type: ColumnStoreValueInt64, Present: true, Int64: 99},
					{Type: ColumnStoreValueString, Present: true, String: "cand"},
					{Type: ColumnStoreValueString, Present: true, String: "did_cand"},
					{Type: ColumnStoreValueFloat32Vector, Present: true, Float32Vector: makeDeterministicUnitVec16(99)},
				},
			}},
		})
		if encErr != nil {
			hookErr.Store(encErr)
			return
		}
		if _, wErr := writeColumnPhysicalAssetToManager(backend.ColumnAssetRootDir(), *colCfg, encodedCand, 99, 99); wErr != nil {
			hookErr.Store(wErr)
			return
		}
		unlock := target.lockMutation()
		hookWG.Add(1)
		go func() {
			defer hookWG.Done()
			time.Sleep(250 * time.Millisecond)
			unlock.Unlock()
		}()
	}
	testBeforeCompactTypedStorageRewriteHook.Store(&hookFn)
	defer func() {
		testBeforeCompactTypedStorageRewriteHook.Store(nil)
		hookWG.Wait()
	}()

	acted, err := backend.RunStorageMaintenanceCoordinatorHooks(ctx)
	if err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks after post-compaction rewrite lock timeout: %v", err)
	}
	if v := hookErr.Load(); v != nil {
		t.Fatalf("post-compaction hook error: %v", v)
	}
	if !acted {
		t.Fatal("expected coordinator to report acted=true after part compaction and vector serving restoration")
	}
	if hookFired.Load() != 1 {
		t.Fatalf("expected post-compaction rewrite contention hook to fire once, got %d", hookFired.Load())
	}

	// Vector index MUST be rebuilt and loaded (serving preserved despite
	// post-compaction rewrite timing out on mutation lock!).
	statusAfter, err := col.VectorIndexStatus("emb_graph")
	if err != nil {
		t.Fatalf("VectorIndexStatus after: %v", err)
	}
	if !statusAfter.Loaded || statusAfter.RebuildNeeded || statusAfter.Stats.Nodes != 8 {
		t.Fatalf("expected vector index serving restored after post-compaction rewrite lock timeout, got %+v", statusAfter)
	}
}

func TestBgStorageMaintain_LinearTicksWithOneCollectionBudgetAndLastDirtyCollection(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	// Create 5 column-store collections: c0..c3 clean, only c4 (last) dirty.
	const numCols = 5
	var dirtyCol *Collection
	for i := 0; i < numCols; i++ {
		name := fmt.Sprintf("lin_col_%02d", i)
		col := createBgMaintainColumnAssetCollection(t, mgr, name)
		if i < numCols-1 {
			raw, err := json.Marshal(map[string]any{
				"emb":  makeDeterministicUnitVec16(i + 1),
				"body": fmt.Sprintf("clean-%d", i),
			})
			if err != nil {
				t.Fatalf("marshal %s: %v", name, err)
			}
			if _, err := col.Insert([]byte(name+"-doc-1"), raw); err != nil {
				t.Fatalf("Insert %s: %v", name, err)
			}
		} else {
			seedReclaimableColumnAssetSegments(t, col)
			dirtyCol = col
		}
	}
	if err := backend.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Enforce a 1-collection-per-pass budget on both planning and GC execution.
	// Without carrying the discovered dirty collection hint into execution,
	// reclaiming c4 would take O(N^2) = 25 ticks instead of O(N) = 5 ticks.
	mgr.testAutoMaintainColumnAssetGCPassBudget.Store(-1)

	reclaimedTick := 0
	for tick := 1; tick <= numCols; tick++ {
		plan, err := backend.PlanStorageMaintenanceCoordinatorHooks(ctx)
		if err != nil {
			t.Fatalf("tick %d PlanStorageMaintenanceCoordinatorHooks: %v", tick, err)
		}
		if plan.StructuralDebt {
			if _, err := backend.RunStorageMaintenanceCoordinatorHooks(ctx); err != nil {
				t.Fatalf("tick %d RunStorageMaintenanceCoordinatorHooks: %v", tick, err)
			}
		}
		dry, err := dirtyCol.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
		if err != nil {
			t.Fatalf("tick %d ColumnAssetGC dry-run: %v", tick, err)
		}
		if dry.SegmentsEligible == 0 {
			reclaimedTick = tick
			break
		}
	}
	if reclaimedTick == 0 || reclaimedTick > numCols {
		t.Fatalf("expected dirty last collection to be reclaimed within %d linear ticks (not O(N^2)), reclaimedTick=%d", numCols, reclaimedTick)
	}
}

func TestBgStorageMaintain_MultiCollectionContendedRewritesRespectPassBudget(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	// 4 standalone rewrite-eligible collections with 120ms lock timeout and
	// 100ms pass budget: unbounded stacking would take >= 480ms, while
	// budget-bounded rewrites stop after 1 contended collection (~120ms) and
	// defer the remaining candidates to the next rotation starting at m1.
	mgr.testAutoMaintainRewriteLockTimeout.Store(int64(120 * time.Millisecond))
	mgr.testAutoMaintainColumnAssetGCPassBudget.Store(int64(100 * time.Millisecond))

	cols := make([]*Collection, 4)
	for i := range cols {
		name := fmt.Sprintf("rw_multi_%02d", i)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: name,
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatJSON,
				ColumnStore: &ColumnStoreConfig{
					Enabled:         true,
					RetainedPayload: ColumnRetainedPayloadNonColumn,
					Columns: []ColumnStoreColumn{
						{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
						{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
						{Name: "did", Path: "did", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
					},
				},
			},
		}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
		col, err := mgr.OpenCollection(name)
		if err != nil {
			t.Fatalf("OpenCollection(%s): %v", name, err)
		}
		if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
			t.Fatalf("Insert(%s): %v", name, err)
		}
		writeColumnAssetReachabilityCandidateM15A(t, backend, col, 3, 99)
		cols[i] = col
	}

	var laterHookCalls atomic.Int32
	unregLater := backend.RegisterStorageMaintenanceCoordinatorHook("later-after-multi-rewrite", backenddb.StorageMaintenanceCoordinatorHook{
		RunCollectionMaintenance: func(context.Context) (bool, error) {
			laterHookCalls.Add(1)
			return true, nil
		},
	})
	defer unregLater()

	// Hold mutation locks on all 4 collections.
	unlocks := make([]func(), len(cols))
	for i, col := range cols {
		u := col.lockMutation()
		var once sync.Once
		unlocks[i] = func() { once.Do(u.Unlock) }
	}
	releaseAll := func() {
		for _, fn := range unlocks {
			fn()
		}
	}
	defer releaseAll()

	stopWatchdog := make(chan struct{})
	defer close(stopWatchdog)
	go func() {
		select {
		case <-time.After(5 * time.Second):
			releaseAll()
		case <-stopWatchdog:
		}
	}()

	// Pass 1: all 4 are locked -> must bound to ~120ms (not 4 * 120ms = 480ms)
	// and still run the subsequent coordinator hook.
	start := time.Now()
	acted, err := backend.RunStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		t.Fatalf("pass 1 RunStorageMaintenanceCoordinatorHooks: %v", err)
	}
	elapsed := time.Since(start)
	if elapsed >= 380*time.Millisecond {
		t.Fatalf("expected multi-collection contended rewrites to stop on pass budget (<380ms), elapsed=%v", elapsed)
	}
	if !acted || laterHookCalls.Load() != 1 {
		t.Fatalf("expected subsequent coordinator hook to execute on pass 1: acted=%v laterHookCalls=%d", acted, laterHookCalls.Load())
	}

	// Release only cols[1] while cols[0] stays locked: because pass 1 deferred
	// cols[1] via the GC hint, pass 2 must start at cols[1] and rewrite it
	// without being starved behind locked cols[0].
	unlocks[1]()
	if _, err := backend.RunStorageMaintenanceCoordinatorHooks(context.Background()); err != nil {
		t.Fatalf("pass 2 RunStorageMaintenanceCoordinatorHooks: %v", err)
	}
	dry1, err := cols[1].ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("cols[1] dry-run after pass 2: %v", err)
	}
	if dry1.Plan.Segments.Mixed != 0 || dry1.Plan.Segments.Unknown != 0 {
		t.Fatalf("expected deferred cols[1] to be rewritten on pass 2 while cols[0] stays locked, got %+v", dry1.Plan.Segments)
	}
}

func TestBgStorageMaintain_PlanHintsDoNotStarveDirtyCollectionWhenLastLocked(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	colA := createBgMaintainColumnAssetCollection(t, mgr, "aa_dirty")
	colB := createBgMaintainColumnAssetCollection(t, mgr, "zz_locked_dirty")
	seedReclaimableColumnAssetSegments(t, colA)
	seedReclaimableColumnAssetSegments(t, colB)

	// Start the execution cursor on zz_locked_dirty (index 1) and hold its
	// mutation lock so every attempt on zz_locked_dirty hits its local
	// per-collection deadline while full planning runs before each tick.
	mgr.autoMaintainColumnAssetGCCursor.Store(1)
	mgr.testAutoMaintainRewriteLockTimeout.Store(int64(100 * time.Millisecond))
	mgr.testAutoMaintainColumnAssetGCPassBudget.Store(int64(150 * time.Millisecond))

	unlockB := colB.lockMutation()
	var unlockOnce sync.Once
	releaseB := func() { unlockOnce.Do(unlockB.Unlock) }
	defer releaseB()

	stopWatchdog := make(chan struct{})
	defer close(stopWatchdog)
	go func() {
		select {
		case <-time.After(5 * time.Second):
			releaseB()
		case <-stopWatchdog:
		}
	}()

	// Simulate consecutive autonomous plan+execute cycles: planning must NOT
	// overwrite the GC hint with zz_locked_dirty and starve aa_dirty.
	reclaimedA := false
	for pass := 1; pass <= 3; pass++ {
		plan, err := backend.PlanStorageMaintenanceCoordinatorHooks(ctx)
		if err != nil {
			t.Fatalf("pass %d PlanStorageMaintenanceCoordinatorHooks: %v", pass, err)
		}
		if !plan.StructuralDebt {
			t.Fatalf("pass %d expected StructuralDebt=true while dirty collections remain, got %+v", pass, plan)
		}
		_, runErr := backend.RunStorageMaintenanceCoordinatorHooks(context.Background())
		if runErr != nil && !errors.Is(runErr, errStorageMaintenanceBudgetYield) {
			t.Fatalf("pass %d RunStorageMaintenanceCoordinatorHooks: %v", pass, runErr)
		}
		dryA, err := colA.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
		if err != nil {
			t.Fatalf("pass %d colA dry-run: %v", pass, err)
		}
		if dryA.SegmentsEligible == 0 {
			reclaimedA = true
			break
		}
	}
	if !reclaimedA {
		t.Fatal("expected aa_dirty to be reclaimed across repeated plan+execute passes while zz_locked_dirty remains locked")
	}
}

func TestBgStorageMaintain_FullyContendedDeferredRewritesConvergeToBackoff(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()
	mgr.testAutoMaintainRewriteLockTimeout.Store(int64(80 * time.Millisecond))
	mgr.testAutoMaintainColumnAssetGCPassBudget.Store(int64(60 * time.Millisecond))

	cols := make([]*Collection, 2)
	for i := range cols {
		name := fmt.Sprintf("rw_bk_%02d", i)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: name,
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatJSON,
				ColumnStore: &ColumnStoreConfig{
					Enabled:         true,
					RetainedPayload: ColumnRetainedPayloadNonColumn,
					Columns: []ColumnStoreColumn{
						{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
						{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
						{Name: "did", Path: "did", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
					},
				},
			},
		}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
		col, err := mgr.OpenCollection(name)
		if err != nil {
			t.Fatalf("OpenCollection(%s): %v", name, err)
		}
		if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
			t.Fatalf("Insert(%s): %v", name, err)
		}
		writeColumnAssetReachabilityCandidateM15A(t, backend, col, 3, 99)
		cols[i] = col
	}

	unlocks := make([]func(), len(cols))
	for i, col := range cols {
		u := col.lockMutation()
		var once sync.Once
		unlocks[i] = func() { once.Do(u.Unlock) }
	}
	releaseAll := func() {
		for _, fn := range unlocks {
			fn()
		}
	}
	defer releaseAll()

	stopWatchdog := make(chan struct{})
	defer close(stopWatchdog)
	go func() {
		select {
		case <-time.After(5 * time.Second):
			releaseAll()
		case <-stopWatchdog:
		}
	}()

	// Pass 1 (1 of 2 contended rewrites): yields on pass budget so pass 2 can
	// attempt the second rewrite collection without premature backoff.
	acted1, err1 := backend.RunStorageMaintenanceCoordinatorHooks(context.Background())
	if acted1 || !errors.Is(err1, errStorageMaintenanceBudgetYield) {
		t.Fatalf("pass 1 expected (false, errStorageMaintenanceBudgetYield), got (%v, %v)", acted1, err1)
	}

	// Pass 2 (2 of 2 contended rewrites): completes the full unsuccessful
	// rotation and returns (false, nil) so the autonomous worker engages backoff
	// instead of looping indefinitely on budget yields.
	acted2, err2 := backend.RunStorageMaintenanceCoordinatorHooks(context.Background())
	if acted2 || err2 != nil {
		t.Fatalf("pass 2 expected (false, nil) to engage worker backoff after full contended rotation, got (%v, %v)", acted2, err2)
	}
}

func TestBgStorageMaintain_PartialScanContendedRewritesConvergeToBackoff(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()
	// Force a 1-collection-per-pass GC scan budget so each scan yields after
	// discovering 1 mixed/unknown collection, and bound rewrite lock waits.
	mgr.testAutoMaintainColumnAssetGCPassBudget.Store(-1)
	mgr.testAutoMaintainRewriteLockTimeout.Store(int64(80 * time.Millisecond))

	cols := make([]*Collection, 2)
	for i := range cols {
		name := fmt.Sprintf("rw_partial_bk_%02d", i)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: name,
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatJSON,
				ColumnStore: &ColumnStoreConfig{
					Enabled:         true,
					RetainedPayload: ColumnRetainedPayloadNonColumn,
					Columns: []ColumnStoreColumn{
						{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
						{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
						{Name: "did", Path: "did", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
					},
				},
			},
		}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
		col, err := mgr.OpenCollection(name)
		if err != nil {
			t.Fatalf("OpenCollection(%s): %v", name, err)
		}
		if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
			t.Fatalf("Insert(%s): %v", name, err)
		}
		writeColumnAssetReachabilityCandidateM15A(t, backend, col, 3, 99)
		cols[i] = col
	}

	unlocks := make([]func(), len(cols))
	for i, col := range cols {
		u := col.lockMutation()
		var once sync.Once
		unlocks[i] = func() { once.Do(u.Unlock) }
	}
	releaseAll := func() {
		for _, fn := range unlocks {
			fn()
		}
	}
	defer releaseAll()

	stopWatchdog := make(chan struct{})
	defer close(stopWatchdog)
	go func() {
		select {
		case <-time.After(5 * time.Second):
			releaseAll()
		case <-stopWatchdog:
		}
	}()

	// Pass 1 (1 of 2 under 1-collection scan budget): scan yields after
	// discovering cols[0], cols[0]'s rewrite times out -> preserves noProgress=1
	// and returns errStorageMaintenanceBudgetYield.
	acted1, err1 := backend.RunStorageMaintenanceCoordinatorHooks(context.Background())
	if acted1 || !errors.Is(err1, errStorageMaintenanceBudgetYield) {
		t.Fatalf("pass 1 expected (false, errStorageMaintenanceBudgetYield), got (%v, %v)", acted1, err1)
	}

	// Pass 2 (2 of 2 under 1-collection scan budget): scan discovers cols[1],
	// completes the 2-collection unsuccessful rotation, and returns (false, nil)
	// so the worker engages normal backoff.
	acted2, err2 := backend.RunStorageMaintenanceCoordinatorHooks(context.Background())
	if acted2 || err2 != nil {
		t.Fatalf("pass 2 expected (false, nil) for normal backoff after full partial-scan contended rotation, got (%v, %v)", acted2, err2)
	}
}

func TestBgStorageMaintain_RecurringFirstCollectionDebtDoesNotStarveLaterCollection(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	colA := createBgMaintainColumnAssetCollection(t, mgr, "aa_recurring")
	colB := createBgMaintainColumnAssetCollection(t, mgr, "zz_persistent")
	seedReclaimableColumnAssetSegments(t, colA)
	seedReclaimableColumnAssetSegments(t, colB)

	// Force 1-collection-per-pass GC budget. Pass 1 plans and reclaims colA
	// (yielding on pass budget with rotationPending=true and cursor advanced
	// to colB).
	mgr.testAutoMaintainColumnAssetGCPassBudget.Store(-1)
	plan1, err := backend.PlanStorageMaintenanceCoordinatorHooks(ctx)
	if err != nil {
		t.Fatalf("pass 1 plan: %v", err)
	}
	if !plan1.StructuralDebt {
		t.Fatalf("pass 1 expected StructuralDebt=true, got %+v", plan1)
	}
	acted1, err := backend.RunStorageMaintenanceCoordinatorHooks(ctx)
	if err != nil {
		t.Fatalf("pass 1 run: %v", err)
	}
	if !acted1 {
		t.Fatal("pass 1 expected acted=true reclaiming aa_recurring")
	}
	dryA1, err := colA.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("pass 1 colA dry-run: %v", err)
	}
	if dryA1.SegmentsEligible != 0 {
		t.Fatalf("pass 1 expected aa_recurring reclaimed, remaining=%d", dryA1.SegmentsEligible)
	}

	// Re-seed fresh reclaimable debt on aa_recurring before Pass 2 using fresh
	// doc IDs. Even when a full planning pass runs before execution, it must
	// NOT override the pending GC rotation cursor back to aa_recurring and
	// starve zz_persistent.
	for batchIdx := 0; batchIdx < 3; batchIdx++ {
		ids := make([][]byte, 8)
		docs := make([][]byte, 8)
		for i := range ids {
			idx := batchIdx*8 + i
			ids[i] = []byte(fmt.Sprintf("reseed-%03d", idx))
			raw, mErr := json.Marshal(map[string]any{
				"emb":  makeDeterministicUnitVec16(idx + 101),
				"body": fmt.Sprintf("reseed-%03d", idx),
			})
			if mErr != nil {
				t.Fatalf("marshal reseed %d: %v", idx, mErr)
			}
			docs[i] = raw
		}
		if _, err := colA.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch reseed %d: %v", batchIdx, err)
		}
	}
	if _, err := colA.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{MergeInsertOnlyParts: true}); err != nil {
		t.Fatalf("ColumnStoreCompact reseed: %v", err)
	}
	if err := colA.AdvanceColumnAssetDurableFallback(ctx); err != nil {
		t.Fatalf("AdvanceColumnAssetDurableFallback reseed: %v", err)
	}
	mgr.testAutoMaintainColumnAssetGCPassBudget.Store(0) // allow full planning pass
	plan2, err := backend.PlanStorageMaintenanceCoordinatorHooks(ctx)
	if err != nil {
		t.Fatalf("pass 2 plan: %v", err)
	}
	if !plan2.StructuralDebt {
		t.Fatalf("pass 2 expected StructuralDebt=true, got %+v", plan2)
	}

	mgr.testAutoMaintainColumnAssetGCPassBudget.Store(-1) // 1-collection GC execution budget
	acted2, err := backend.RunStorageMaintenanceCoordinatorHooks(ctx)
	if err != nil {
		t.Fatalf("pass 2 run: %v", err)
	}
	if !acted2 {
		t.Fatal("pass 2 expected acted=true reclaiming zz_persistent")
	}
	dryB2, err := colB.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("pass 2 colB dry-run: %v", err)
	}
	if dryB2.SegmentsEligible != 0 {
		t.Fatalf("expected zz_persistent to be reclaimed on pass 2 instead of starved by recurring aa_recurring debt; remaining=%d", dryB2.SegmentsEligible)
	}
}

func createBgMaintainBufferedColumnAssetCollection(t *testing.T, mgr *CollectionManager, name string) *Collection {
	t.Helper()
	meta := &CollectionMeta{
		Name: name,
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadNonColumn,
				Columns: []ColumnStoreColumn{
					{Name: "emb", Path: "emb", ValueType: ColumnStoreValueFloat32Vector, VectorDims: 16, Owner: TypedStorageOwnerColumnPart},
					{Name: "body", Path: "body", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
				},
				L0Buffer: &TypedColumnL0BufferConfig{
					Enabled:          true,
					WriteBufferRows:  100,
					WriteBufferBytes: 1 << 20,
				},
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection(%s): %v", name, err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("OpenCollection(%s): %v", name, err)
	}
	return col
}

func TestBgStorageMaintain_ContendedPendingL0BufferDefersToUnrelatedGC(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()
	mgr.testAutoMaintainRewriteLockTimeout.Store(int64(100 * time.Millisecond))

	// aa_buffered_locked has BOTH part-compaction debt (delete) AND pending
	// buffered L0 columnar rows so ColumnStoreCompact enters the L0 buffer
	// flush path before acquiring the compaction lock.
	colLocked := createBgMaintainBufferedColumnAssetCollection(t, mgr, "aa_buffered_locked")
	raw, err := json.Marshal(map[string]any{
		"emb":  makeDeterministicUnitVec16(1),
		"body": "buffered-locked-col",
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if _, err := colLocked.Insert([]byte("locked-1"), raw); err != nil {
		t.Fatalf("Insert locked-1: %v", err)
	}
	if _, err := colLocked.Insert([]byte("locked-2"), raw); err != nil {
		t.Fatalf("Insert locked-2: %v", err)
	}
	if err := colLocked.Delete([]byte("locked-1")); err != nil {
		t.Fatalf("Delete locked-1: %v", err)
	}
	if bufRes, err := colLocked.InsertBatchColumnarBuffered([][]byte{[]byte("buf-1")}, [][]byte{raw}); err != nil || bufRes.Flushed || bufRes.BufferedRows != 1 {
		t.Fatalf("InsertBatchColumnarBuffered: res=%+v err=%v", bufRes, err)
	}

	colGC := createBgMaintainColumnAssetCollection(t, mgr, "zz_gc_after_buf")
	seedReclaimableColumnAssetSegments(t, colGC)

	unlock := colLocked.lockMutation()
	var unlockOnce sync.Once
	releaseLock := func() { unlockOnce.Do(unlock.Unlock) }
	defer releaseLock()

	stopWatchdog := make(chan struct{})
	defer close(stopWatchdog)
	go func() {
		select {
		case <-time.After(5 * time.Second):
			releaseLock()
		case <-stopWatchdog:
		}
	}()

	start := time.Now()
	acted, err := backend.RunStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks with contended L0 buffer: %v", err)
	}
	if elapsed := time.Since(start); elapsed >= 2*time.Second {
		t.Fatalf("coordinator stalled inside FlushColumnarBuffer on contended collection: elapsed=%v", elapsed)
	}
	if !acted {
		t.Fatal("expected coordinator to reclaim zz_gc_after_buf while aa_buffered_locked is locked")
	}
	dryGC, err := colGC.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("zz_gc_after_buf dry-run: %v", err)
	}
	if dryGC.SegmentsEligible != 0 {
		t.Fatalf("expected zz_gc_after_buf to have 0 remaining eligible segments, got %d", dryGC.SegmentsEligible)
	}
}

func TestBgStorageMaintain_UnsupportedExactDeletionExcludesStandaloneReclaimableBytes(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	col := createBgMaintainColumnAssetCollection(t, mgr, "unsupported_del")
	seedReclaimableColumnAssetSegments(t, col)

	// Simulate an unsupported exact-deletion platform (e.g. Windows):
	// planner must exclude standalone GC/rewrite reclaimable bytes and
	// structural GC debt so the worker does not repeatedly schedule no-op
	// passes and enter backoff.
	mgr.testDisableExactColumnAssetDeletion.Store(true)
	plan, err := backend.PlanStorageMaintenanceCoordinatorHooks(ctx)
	if err != nil {
		t.Fatalf("PlanStorageMaintenanceCoordinatorHooks: %v", err)
	}
	if plan.StructuralDebt || plan.ReclaimableBytes != 0 {
		t.Fatalf("expected unsupported exact deletion to report StructuralDebt=false and ReclaimableBytes=0, got %+v", plan)
	}
	if plan.ColumnAssetsTotalBytes <= 0 {
		t.Fatalf("expected ColumnAssetsTotalBytes > 0 for accurate DB totals, got %+v", plan)
	}
	acted, err := backend.RunStorageMaintenanceCoordinatorHooks(ctx)
	if err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks: %v", err)
	}
	if acted {
		t.Fatal("expected unsupported exact deletion execution to be a clean no-op")
	}
}

func TestBgStorageMaintain_L0BufferBeforeFlushContentionHonorsDeadlineAndRequeues(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	col := createBgMaintainBufferedColumnAssetCollection(t, mgr, "buf_hook_contend")
	raw, err := json.Marshal(map[string]any{
		"emb":  makeDeterministicUnitVec16(7),
		"body": "hook-requeue-payload",
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if bufRes, err := col.InsertBatchColumnarBuffered([][]byte{[]byte("buf-doc-1")}, [][]byte{raw}); err != nil || bufRes.Flushed || bufRes.BufferedRows != 1 {
		t.Fatalf("InsertBatchColumnarBuffered: res=%+v err=%v", bufRes, err)
	}

	// Introduce mutation-lock contention INSIDE the before-flush hook (after
	// flushMu is already acquired and immediately before insertBatchWithLockContext).
	var releaseHookLock func()
	var releaseOnce sync.Once
	stopWatchdog := make(chan struct{})
	defer close(stopWatchdog)
	restoreHook := setTypedColumnL0BufferBeforeFlushTestHook(func() error {
		unlock := col.lockMutation()
		releaseHookLock = func() { releaseOnce.Do(unlock.Unlock) }
		go func() {
			select {
			case <-time.After(5 * time.Second):
				releaseHookLock()
			case <-stopWatchdog:
			}
		}()
		return nil
	})
	defer func() {
		restoreHook()
		if releaseHookLock != nil {
			releaseHookLock()
		}
	}()

	flushCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, flushErr := col.flushColumnarBufferWithContext(flushCtx)
	if !errors.Is(flushErr, context.DeadlineExceeded) {
		t.Fatalf("expected flushColumnarBufferWithContext to return context.DeadlineExceeded on mid-flush lock contention, got %v", flushErr)
	}
	if elapsed := time.Since(start); elapsed >= 2*time.Second {
		t.Fatalf("flushColumnarBufferWithContext blocked past deadline: elapsed=%v", elapsed)
	}

	// Release lock, clear hook, and verify the buffered batch was requeued and
	// flushes cleanly on retry.
	restoreHook()
	if releaseHookLock != nil {
		releaseHookLock()
	}
	res, err := col.FlushColumnarBuffer()
	if err != nil {
		t.Fatalf("FlushColumnarBuffer retry: %v", err)
	}
	if !res.Flushed || res.FlushedRows != 1 {
		t.Fatalf("expected requeued batch to flush 1 row, got %+v", res)
	}
}

func TestBgStorageMaintain_ContendedL0BufferDefersFallbackAdvancementWithoutStall(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()
	mgr.testAutoMaintainRewriteLockTimeout.Store(int64(100 * time.Millisecond))

	// Collection 1: zz_fallback has reclaimable segments pinned ONLY by the
	// previous durable fallback root (compacted without advancing fallback).
	colFallback := createBgMaintainColumnAssetCollection(t, mgr, "zz_fallback")
	for batchIdx := 0; batchIdx < 3; batchIdx++ {
		ids := make([][]byte, 8)
		docs := make([][]byte, 8)
		for i := range ids {
			idx := batchIdx*8 + i
			ids[i] = []byte(fmt.Sprintf("fb-%03d", idx))
			raw, mErr := json.Marshal(map[string]any{
				"emb":  makeDeterministicUnitVec16(idx + 1),
				"body": fmt.Sprintf("fb-body-%03d", idx),
			})
			if mErr != nil {
				t.Fatalf("marshal %d: %v", idx, mErr)
			}
			docs[i] = raw
		}
		if _, err := colFallback.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch fb %d: %v", batchIdx, err)
		}
	}
	if err := backend.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint before compact: %v", err)
	}
	if _, err := colFallback.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{MergeInsertOnlyParts: true}); err != nil {
		t.Fatalf("ColumnStoreCompact: %v", err)
	}

	// Collection 2: aa_buf_locked has pending buffered L0 rows and a held
	// mutation lock. If fallback advancement calls DB.Checkpoint directly
	// without bounded L0 drain precheck, the checkpoint's L0 barrier would
	// block indefinitely on aa_buf_locked's mutation lock.
	colLocked := createBgMaintainBufferedColumnAssetCollection(t, mgr, "aa_buf_locked")
	raw, err := json.Marshal(map[string]any{
		"emb":  makeDeterministicUnitVec16(42),
		"body": "locked-buf-payload",
	})
	if err != nil {
		t.Fatalf("marshal locked: %v", err)
	}
	if bufRes, err := colLocked.InsertBatchColumnarBuffered([][]byte{[]byte("locked-buf-1")}, [][]byte{raw}); err != nil || bufRes.Flushed || bufRes.BufferedRows != 1 {
		t.Fatalf("InsertBatchColumnarBuffered: res=%+v err=%v", bufRes, err)
	}

	var laterHookCalls atomic.Int32
	unregLater := backend.RegisterStorageMaintenanceCoordinatorHook("later-after-deferred-fallback", backenddb.StorageMaintenanceCoordinatorHook{
		RunCollectionMaintenance: func(context.Context) (bool, error) {
			laterHookCalls.Add(1)
			return true, nil
		},
	})
	defer unregLater()

	unlock := colLocked.lockMutation()
	var unlockOnce sync.Once
	releaseLock := func() { unlockOnce.Do(unlock.Unlock) }
	defer releaseLock()

	stopWatchdog := make(chan struct{})
	defer close(stopWatchdog)
	go func() {
		select {
		case <-time.After(5 * time.Second):
			releaseLock()
		case <-stopWatchdog:
		}
	}()

	start := time.Now()
	acted, err := backend.RunStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks with locked L0 buffer + fallback GC: %v", err)
	}
	if elapsed := time.Since(start); elapsed >= 2*time.Second {
		t.Fatalf("coordinator stalled on DB.Checkpoint L0 barrier during fallback advancement: elapsed=%v", elapsed)
	}
	if !acted || laterHookCalls.Load() != 1 {
		t.Fatalf("expected coordinator to defer fallback advancement and run subsequent hook: acted=%v laterHookCalls=%d", acted, laterHookCalls.Load())
	}

	// Release aa_buf_locked's mutation lock and confirm the next coordinator
	// pass drains the buffer, advances durable fallback, and reclaims zz_fallback.
	releaseLock()
	if _, err := backend.RunStorageMaintenanceCoordinatorHooks(context.Background()); err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks after unlock: %v", err)
	}
	dryAfter, err := colFallback.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("zz_fallback dry-run after unlock: %v", err)
	}
	if dryAfter.SegmentsEligible != 0 {
		t.Fatalf("expected zz_fallback segments reclaimed after lock release, remaining=%d", dryAfter.SegmentsEligible)
	}
}

func TestBgStorageMaintain_L0BufferMultiBatchDeadlinePreservesValidBatch(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	col := createBgMaintainBufferedColumnAssetCollection(t, mgr, "buf_multibatch_deadline")
	raw, err := json.Marshal(map[string]any{
		"emb":  makeDeterministicUnitVec16(9),
		"body": "multibatch-payload",
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	// Pre-insert "dup-id" so a buffered batch containing "dup-id" triggers a
	// permanent ErrDocumentExists error on the combined flush.
	if _, err := col.Insert([]byte("dup-id"), raw); err != nil {
		t.Fatalf("Insert dup-id: %v", err)
	}

	// Buffer batch 1 (conflicting duplicate) and batch 2 (valid new row).
	if res, err := col.InsertBatchColumnarBuffered([][]byte{[]byte("dup-id")}, [][]byte{raw}); err != nil || res.Flushed {
		t.Fatalf("buffer dup batch: res=%+v err=%v", res, err)
	}
	if res, err := col.InsertBatchColumnarBuffered([][]byte{[]byte("valid-id")}, [][]byte{raw}); err != nil || res.Flushed {
		t.Fatalf("buffer valid batch: res=%+v err=%v", res, err)
	}

	// Expire the flush context inside the before-flush hook so the combined
	// insert fails with ErrDocumentExists while ctx is expired: the valid batch
	// MUST be requeued (never discarded).
	flushCtx, cancel := context.WithCancel(ctx)
	restoreHook := setTypedColumnL0BufferBeforeFlushTestHook(func() error {
		cancel()
		return nil
	})
	defer restoreHook()

	_, flushErr := col.flushColumnarBufferWithContext(flushCtx)
	if !errors.Is(flushErr, context.Canceled) {
		t.Fatalf("expected context.Canceled from expired multi-batch flush, got %v", flushErr)
	}
	restoreHook()

	// Subsequent ordinary flush must isolate the duplicate batch and commit
	// "valid-id" cleanly.
	res, retryErr := col.FlushColumnarBuffer()
	if !res.Flushed || res.FlushedRows != 1 {
		t.Fatalf("expected requeued valid batch to flush 1 row (dup rejected), got res=%+v err=%v", res, retryErr)
	}
	doc, err := col.Get([]byte("valid-id"))
	if err != nil || len(doc) == 0 {
		t.Fatalf("expected valid-id to be readable after requeue and flush, doc=%q err=%v", string(doc), err)
	}
}

func TestBgStorageMaintain_ContendedL0BufferDefersMixedRewriteWithoutStall(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()
	mgr.testAutoMaintainRewriteLockTimeout.Store(int64(100 * time.Millisecond))

	// Collection 1: zz_mixed_rw has standalone unknown/mixed rewrite debt.
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "zz_mixed_rw",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: ColumnRetainedPayloadNonColumn,
				Columns: []ColumnStoreColumn{
					{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
					{Name: "did", Path: "did", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection(zz_mixed_rw): %v", err)
	}
	mixedCol, err := mgr.OpenCollection("zz_mixed_rw")
	if err != nil {
		t.Fatalf("OpenCollection(zz_mixed_rw): %v", err)
	}
	if _, err := mixedCol.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		t.Fatalf("Insert(zz_mixed_rw): %v", err)
	}
	writeColumnAssetReachabilityCandidateM15A(t, backend, mixedCol, 3, 99)

	// Collection 2: aa_buf_locked has pending buffered L0 rows and a held
	// mutation lock.
	colLocked := createBgMaintainBufferedColumnAssetCollection(t, mgr, "aa_buf_locked")
	raw, err := json.Marshal(map[string]any{
		"emb":  makeDeterministicUnitVec16(5),
		"body": "locked-buf-rw",
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if res, err := colLocked.InsertBatchColumnarBuffered([][]byte{[]byte("buf-rw-1")}, [][]byte{raw}); err != nil || res.Flushed || res.BufferedRows != 1 {
		t.Fatalf("InsertBatchColumnarBuffered: res=%+v err=%v", res, err)
	}

	var laterHookCalls atomic.Int32
	unregLater := backend.RegisterStorageMaintenanceCoordinatorHook("later-after-deferred-rw", backenddb.StorageMaintenanceCoordinatorHook{
		RunCollectionMaintenance: func(context.Context) (bool, error) {
			laterHookCalls.Add(1)
			return true, nil
		},
	})
	defer unregLater()

	unlock := colLocked.lockMutation()
	var unlockOnce sync.Once
	releaseLock := func() { unlockOnce.Do(unlock.Unlock) }
	defer releaseLock()

	stopWatchdog := make(chan struct{})
	defer close(stopWatchdog)
	go func() {
		select {
		case <-time.After(5 * time.Second):
			releaseLock()
		case <-stopWatchdog:
		}
	}()

	start := time.Now()
	acted, err := backend.RunStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks with locked L0 buffer + mixed rewrite: %v", err)
	}
	if elapsed := time.Since(start); elapsed >= 2*time.Second {
		t.Fatalf("coordinator stalled on DB.Checkpoint L0 barrier during mixed rewrite: elapsed=%v", elapsed)
	}
	if !acted || laterHookCalls.Load() != 1 {
		t.Fatalf("expected coordinator to defer rewrite and run subsequent hook: acted=%v laterHookCalls=%d", acted, laterHookCalls.Load())
	}

	releaseLock()
	if _, err := backend.RunStorageMaintenanceCoordinatorHooks(context.Background()); err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks after unlock: %v", err)
	}
	dryAfter, err := mixedCol.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("zz_mixed_rw dry-run after unlock: %v", err)
	}
	if dryAfter.Plan.Segments.Mixed != 0 || dryAfter.Plan.Segments.Unknown != 0 {
		t.Fatalf("expected zz_mixed_rw rewritten after unlock, got %+v", dryAfter.Plan.Segments)
	}
}

func TestBgStorageMaintain_L0BufferMultiBatchStorageErrorCoincidingWithDeadlinePropagates(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	col := createBgMaintainBufferedColumnAssetCollection(t, mgr, "buf_storage_err_deadline")
	raw, err := json.Marshal(map[string]any{
		"emb":  makeDeterministicUnitVec16(11),
		"body": "storage-err-payload",
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if res, err := col.InsertBatchColumnarBuffered([][]byte{[]byte("row-1")}, [][]byte{raw}); err != nil || res.Flushed {
		t.Fatalf("buffer batch 1: res=%+v err=%v", res, err)
	}
	if res, err := col.InsertBatchColumnarBuffered([][]byte{[]byte("row-2")}, [][]byte{raw}); err != nil || res.Flushed {
		t.Fatalf("buffer batch 2: res=%+v err=%v", res, err)
	}

	storageErr := errors.New("injected columnar storage I/O failure")
	metas, err := mgr.ListCollections()
	if err != nil {
		t.Fatalf("ListCollections: %v", err)
	}

	// Simulate an independent storage failure occurring right as the local
	// drain deadline expires: the storage error MUST be preserved and
	// propagated (not misclassified as a pure local deadline deferral).
	restoreHook := setTypedColumnL0BufferBeforeFlushTestHook(func() error {
		time.Sleep(30 * time.Millisecond)
		return storageErr
	})
	defer restoreHook()

	deferred, drainErr := mgr.drainPendingColumnarBuffersWithContext(ctx, metas, 10*time.Millisecond)
	if deferred {
		t.Fatalf("expected storage failure coinciding with deadline not to be suppressed as deferral, drainErr=%v", drainErr)
	}
	if !errors.Is(drainErr, storageErr) {
		t.Fatalf("expected drainPendingColumnarBuffersWithContext to propagate storage error, got %v", drainErr)
	}
}

func TestBgStorageMaintain_ManyCollectionsContendedL0BufferBoundsTimeIndependently(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("platform does not support exact column asset deletion")
	}
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()
	// 8 column collections with an 80ms drain timeout: repeating the global
	// drain per collection would take >= 640ms, while draining once per pass
	// takes ~80ms and still proceeds to standalone GC on the last collection.
	mgr.testAutoMaintainRewriteLockTimeout.Store(int64(80 * time.Millisecond))

	colLocked := createBgMaintainBufferedColumnAssetCollection(t, mgr, "col_00_locked_buf")
	raw, err := json.Marshal(map[string]any{
		"emb":  makeDeterministicUnitVec16(3),
		"body": "many-col-locked-buf",
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if res, err := colLocked.InsertBatchColumnarBuffered([][]byte{[]byte("buf-0")}, [][]byte{raw}); err != nil || res.Flushed || res.BufferedRows != 1 {
		t.Fatalf("InsertBatchColumnarBuffered: res=%+v err=%v", res, err)
	}
	for i := 1; i <= 6; i++ {
		c := createBgMaintainColumnAssetCollection(t, mgr, fmt.Sprintf("col_%02d_clean", i))
		if _, err := c.Insert([]byte(fmt.Sprintf("doc-%d", i)), raw); err != nil {
			t.Fatalf("Insert col %d: %v", i, err)
		}
	}
	colGC := createBgMaintainColumnAssetCollection(t, mgr, "col_07_gc")
	seedReclaimableColumnAssetSegments(t, colGC)

	unlock := colLocked.lockMutation()
	var unlockOnce sync.Once
	releaseLock := func() { unlockOnce.Do(unlock.Unlock) }
	defer releaseLock()

	stopWatchdog := make(chan struct{})
	defer close(stopWatchdog)
	go func() {
		select {
		case <-time.After(5 * time.Second):
			releaseLock()
		case <-stopWatchdog:
		}
	}()

	start := time.Now()
	acted, err := backend.RunStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		t.Fatalf("RunStorageMaintenanceCoordinatorHooks: %v", err)
	}
	elapsed := time.Since(start)
	if elapsed >= 450*time.Millisecond {
		t.Fatalf("expected single global L0 drain independent of collection count (<450ms for 8 cols x 80ms), elapsed=%v", elapsed)
	}
	if !acted {
		t.Fatal("expected standalone GC on col_07_gc to succeed after deferred L0 drain")
	}
	dryGC, err := colGC.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("col_07_gc dry-run: %v", err)
	}
	if dryGC.SegmentsEligible != 0 {
		t.Fatalf("expected col_07_gc segments reclaimed, remaining=%d", dryGC.SegmentsEligible)
	}
}

func TestBgStorageMaintain_L0BufferFlushRespectsDeadlineUnderExclusiveVectorAdmission(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	col := createBgMaintainBufferedColumnAssetCollection(t, mgr, "buf_vec_admission")
	raw, err := json.Marshal(map[string]any{
		"emb":  makeDeterministicUnitVec16(13),
		"body": "vec-admission-payload",
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if res, err := col.InsertBatchColumnarBuffered([][]byte{[]byte("adm-doc-1")}, [][]byte{raw}); err != nil || res.Flushed || res.BufferedRows != 1 {
		t.Fatalf("InsertBatchColumnarBuffered: res=%+v err=%v", res, err)
	}

	// Hold exclusive native vector admission write lock (simulating a vector
	// rebuild / admission holder) while flushColumnarBufferWithContext runs.
	unlockAdmission := col.lockNativeVectorAdmissionWrite()
	var unlockOnce sync.Once
	releaseAdmission := func() { unlockOnce.Do(unlockAdmission) }
	defer releaseAdmission()

	stopWatchdog := make(chan struct{})
	defer close(stopWatchdog)
	go func() {
		select {
		case <-time.After(5 * time.Second):
			releaseAdmission()
		case <-stopWatchdog:
		}
	}()

	flushCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, flushErr := col.flushColumnarBufferWithContext(flushCtx)
	if !errors.Is(flushErr, context.DeadlineExceeded) {
		t.Fatalf("expected flushColumnarBufferWithContext to return context.DeadlineExceeded under exclusive vector admission, got %v", flushErr)
	}
	if elapsed := time.Since(start); elapsed >= 2*time.Second {
		t.Fatalf("flushColumnarBufferWithContext stalled under exclusive vector admission: elapsed=%v", elapsed)
	}

	// Release admission lock and confirm buffered row remained queued and
	// flushes cleanly.
	releaseAdmission()
	res, err := col.FlushColumnarBuffer()
	if err != nil {
		t.Fatalf("FlushColumnarBuffer after admission release: %v", err)
	}
	if !res.Flushed || res.FlushedRows != 1 {
		t.Fatalf("expected buffered row to remain queued and flush after admission release, got %+v", res)
	}
}

func TestBgStorageMaintain_TransientVectorDeferAndStaleCleanupProofYieldsBounded(t *testing.T) {
	if !isBenignCollectionAutoMaintainError(backenddb.ErrDurableWALCleanupProofStale) {
		t.Fatal("expected ErrDurableWALCleanupProofStale to be classified as benign auto-maintain error")
	}

	dir := t.TempDir()
	opts := treedb.Options{
		Dir:                                 dir,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	const deltaThreshold = 16
	meta := &CollectionMeta{
		Name: "vec_defer_yield",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				Columns: []ColumnStoreColumn{
					{
						Name:       "embedding",
						Path:       "embedding",
						ValueType:  ColumnStoreValueFloat32Vector,
						VectorDims: 16,
						Owner:      TypedStorageOwnerColumnPart,
					},
				},
			},
		},
		VectorIndexes: []VectorIndexDefinition{
			{
				Name:                  "embedding_graph",
				Field:                 "embedding",
				Metric:                VectorMetricCosine,
				Dimensions:            16,
				M:                     8,
				EfConstruction:        32,
				EfSearch:              32,
				Strategy:              VectorIndexStrategyColumnGraph,
				OnlineDeltaMaxVectors: deltaThreshold,
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	makeDocs := func(start, count int) ([][]byte, [][]byte) {
		ids := make([][]byte, count)
		docs := make([][]byte, count)
		for i := 0; i < count; i++ {
			idx := start + i
			ids[i] = []byte(fmt.Sprintf("vd-%04d", idx))
			raw, mErr := json.Marshal(map[string]any{
				"embedding": makeDeterministicUnitVec16(idx + 1),
				"seq":       idx,
			})
			if mErr != nil {
				t.Fatalf("marshal %d: %v", idx, mErr)
			}
			docs[i] = raw
		}
		return ids, docs
	}

	initIDs, initDocs := makeDocs(0, 16)
	if _, err := col.InsertBatch(initIDs, initDocs); err != nil {
		t.Fatalf("InsertBatch init: %v", err)
	}
	if _, err := col.RebuildVectorIndex("embedding_graph"); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}
	// Advance both durable fallback slots and clear superseded initial .tca
	// segment so only delta-gated vector StructuralDebt remains.
	if err := col.AdvanceColumnAssetDurableFallback(context.Background()); err != nil {
		t.Fatalf("AdvanceColumnAssetDurableFallback: %v", err)
	}
	if _, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{MaxStalePlanRetries: 2}); err != nil {
		t.Fatalf("ColumnAssetGC: %v", err)
	}

	deltaIDs, deltaDocs := makeDocs(16, 20)
	if _, err := col.InsertBatch(deltaIDs, deltaDocs); err != nil {
		t.Fatalf("InsertBatch delta: %v", err)
	}

	plan, err := backend.PlanStorageMaintenanceCoordinatorHooks(context.Background())
	if err != nil {
		t.Fatalf("PlanStorageMaintenanceCoordinatorHooks: %v", err)
	}
	if !plan.StructuralDebt {
		t.Fatalf("expected StructuralDebt=true after exceeding OnlineDeltaMaxVectors, got %+v", plan)
	}

	// Simulate transient in-flight compaction racing between Phase 1 (Plan) and Phase 2 (Run).
	cs := col.getOnlineVectorCollectionState()
	def, err := col.declaredVectorIndexDefinition("embedding_graph")
	if err != nil {
		t.Fatalf("declaredVectorIndexDefinition: %v", err)
	}
	st := cs.getOrCreate(def)
	st.compacting.Store(true)
	defer st.compacting.Store(false)

	for attempt := 1; attempt <= maxAutoMaintainTransientDeferRetries; attempt++ {
		didWork, runErr := backend.RunStorageMaintenanceCoordinatorHooks(context.Background())
		if didWork {
			t.Fatalf("attempt %d: expected didWork=false while compacting in flight", attempt)
		}
		if !errors.Is(runErr, errStorageMaintenanceBudgetYield) {
			t.Fatalf("attempt %d: expected budget-yield error to avoid 10m backoff, got %v", attempt, runErr)
		}
	}
	// Exceeding maxAutoMaintainTransientDeferRetries at the same CommitSeq
	// stops yielding so genuinely stuck quiescent debt can engage normal backoff.
	didWork, runErr := backend.RunStorageMaintenanceCoordinatorHooks(context.Background())
	if didWork || runErr != nil {
		t.Fatalf("post-cap attempt: expected (false, nil), got (%t, %v)", didWork, runErr)
	}

	// Once transient contention clears, the next pass rebuilds the vector index cleanly.
	st.compacting.Store(false)
	didWork, runErr = backend.RunStorageMaintenanceCoordinatorHooks(context.Background())
	if !didWork || runErr != nil {
		t.Fatalf("after contention cleared: expected (true, nil), got (%t, %v)", didWork, runErr)
	}
	afterStatus, err := col.VectorIndexStatus("embedding_graph")
	if err != nil {
		t.Fatalf("VectorIndexStatus: %v", err)
	}
	if !afterStatus.Loaded || afterStatus.RebuildNeeded || afterStatus.Stats.Nodes != 36 {
		t.Fatalf("expected refreshed 36-node vector index, got %+v", afterStatus)
	}
}
