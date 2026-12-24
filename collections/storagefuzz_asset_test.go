package collections

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/storagefuzz"
)

const storagefuzzAssetColName = "sf_col_assets"

func openStoragefuzzColumnAssetFixture(t *testing.T) (string, *backenddb.DB, *CollectionManager, *Collection) {
	t.Helper()
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		CommandWAL:             true,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("backenddb.Open(CommandWAL): %v", err)
	}
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: storagefuzzAssetColName,
		Options: CollectionOptions{
			PrimaryLayout: PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled: true,
				Columns: []ColumnStoreColumn{
					{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64},
					{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString},
					{Name: "did", Path: "did", ValueType: ColumnStoreValueString},
				},
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
			},
		},
	}); err != nil {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("CreateCollection(%s): %v", storagefuzzAssetColName, err)
	}
	col, err := mgr.OpenCollection(storagefuzzAssetColName)
	if err != nil {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("OpenCollection(%s): %v", storagefuzzAssetColName, err)
	}
	return dir, d, mgr, col
}

func insertStoragefuzzColumnBatch(t *testing.T, col *Collection, model *storagefuzz.Model, startIdx, count int) {
	t.Helper()
	ids := make([][]byte, 0, count)
	docs := make([][]byte, 0, count)
	for i := 0; i < count; i++ {
		n := startIdx + i
		id := fmt.Sprintf("evt-%05d", n)
		raw := fmt.Sprintf(`{"time_us":%d,"kind":"post","did":"did:plc:%05d","payload":"body-%d"}`, 1700000000+n, n, n)
		ids = append(ids, []byte(id))
		docs = append(docs, []byte(raw))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch(start=%d, count=%d): %v", startIdx, count, err)
	}
	if model != nil {
		for i := range ids {
			model.Set(ids[i], docs[i])
		}
	}
}

func verifyStoragefuzzColumnDocsReadable(t *testing.T, col *Collection, model *storagefuzz.Model, label string) {
	t.Helper()
	snap := model.SnapshotMap()
	for id := range snap {
		got, err := col.Get([]byte(id))
		if err != nil {
			t.Fatalf("%s: Get(%s): %v", label, id, err)
		}
		if len(got) == 0 {
			t.Fatalf("%s: Get(%s) returned empty document", label, id)
		}
		if !strings.Contains(string(got), fmt.Sprintf(`"did:plc:%s"`, strings.TrimPrefix(id, "evt-"))) {
			t.Fatalf("%s: Get(%s) reconstructed unexpected doc %s", label, id, string(got))
		}
	}
}

// runStoragefuzzAssetReachabilityAndPins exercises real .tca assets built via
// ColumnStoreCompact across current/older recoverable roots, held snapshot pins,
// injected unknown .tca fail-closed refusal, and wholly reclaimable deletion + reopen.
func runStoragefuzzAssetReachabilityAndPins(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	exactDeleteSupported := rootpublication.StableRelativeNamespaceSupported()

	dir, d, mgr, col := openStoragefuzzColumnAssetFixture(t)
	closed := false
	defer func() {
		if !closed {
			_ = mgr.Close()
			_ = d.Close()
		}
	}()

	model := storagefuzz.NewModel()
	// Insert 3 batches to produce multiple real .tca parts.
	for b := 0; b < 3; b++ {
		insertStoragefuzzColumnBatch(t, col, model, b*10, 10)
	}
	// Checkpoint so an older recoverable root references the pre-compaction segments.
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("initial Checkpoint: %v", err)
	}

	// Hold an older CollectionReadView (pinning a backend snapshot) across
	// compaction and durable-fallback advancement so we prove the held snapshot
	// pin itself protects superseded .tca segments and serves historical reads.
	olderView, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatalf("OpenCollectionReadView(older): %v", err)
	}
	olderViewClosed := false
	defer func() {
		if !olderViewClosed {
			_ = olderView.Close()
		}
	}()

	// Build merged .tca assets via ColumnStoreCompact.
	mergeStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts:   true,
		TargetMergedPartRows:   DefaultTargetMergedPartRows,
		TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact: %v", err)
	}
	if !mergeStats.Compacted || len(mergeStats.SupersededRefs) == 0 || len(mergeStats.PublishedRefs) == 0 {
		t.Fatalf("expected real .tca compaction with superseded+published refs, got %+v", mergeStats)
	}

	supersededPath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), mergeStats.SupersededRefs[0])
	if err != nil {
		t.Fatalf("columnAssetSegmentPath(superseded): %v", err)
	}
	if _, err := os.Stat(supersededPath); err != nil {
		t.Fatalf("expected superseded .tca segment on disk before GC: %v", err)
	}

	// Advance checkpoint + durable fallback BEFORE releasing olderView so the
	// older recoverable root no longer references the superseded segments: only
	// the held snapshot pin itself can protect supersededPath from ColumnAssetGC.
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after compaction: %v", err)
	}
	if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
		t.Fatalf("AdvanceColumnAssetDurableFallback: %v", err)
	}

	// 1. PlanColumnAssetReachability while olderView is held must be complete
	// with zero unknown segments, and ProtectCandidateRefsForOlderSnapshots retains superseded refs.
	planPinned, err := col.PlanColumnAssetReachability(ctx, ColumnAssetReachabilityOptions{
		Detailed:                              true,
		ProtectCandidateRefsForOlderSnapshots: true,
		CandidateRefs:                         mergeStats.SupersededRefs,
	})
	if err != nil {
		t.Fatalf("PlanColumnAssetReachability(pinned): %v", err)
	}
	if !planPinned.Complete || planPinned.Segments.Unknown != 0 || planPinned.Segments.Missing != 0 {
		t.Fatalf("pinned reachability plan incomplete: %+v", planPinned.Segments)
	}

	gcPinned, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{
		DryRun:                   !exactDeleteSupported,
		TruncateUnpublishedTails: false,
		Detailed:                 true,
		CandidateRefs:            mergeStats.SupersededRefs,
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC(while snapshot pinned after fallback advance): %v", err)
	}
	if gcPinned.SegmentsDeleted != 0 || gcPinned.SegmentsEligible != 0 {
		t.Fatalf("ColumnAssetGC marked/deleted segments while older snapshot pinned (deleted=%d eligible=%d), want 0/0",
			gcPinned.SegmentsDeleted, gcPinned.SegmentsEligible)
	}
	if _, err := os.Stat(supersededPath); err != nil {
		t.Fatalf("superseded .tca segment disappeared while snapshot pinned: %v", err)
	}

	// Verify historical reads through the pinned snapshot remain valid across
	// compaction, fallback advancement, and GC.
	for id := range model.SnapshotMap() {
		raw, _, found, err := olderView.GetIntoWithFormat([]byte(id), nil)
		if err != nil || !found || len(raw) == 0 {
			t.Fatalf("pinned olderView.GetIntoWithFormat(%s) = (len=%d, found=%v, err=%v)", id, len(raw), found, err)
		}
		if !strings.Contains(string(raw), fmt.Sprintf(`"did:plc:%s"`, strings.TrimPrefix(id, "evt-"))) {
			t.Fatalf("pinned olderView.GetIntoWithFormat(%s) reconstructed unexpected doc %s", id, string(raw))
		}
	}

	// 2. Release olderView so the superseded segment is no longer pinned by any snapshot.
	if err := olderView.Close(); err != nil {
		t.Fatalf("olderView.Close: %v", err)
	}
	olderViewClosed = true

	// 3. Inject an unknown .tca segment in the collection's asset namespace and prove
	// fail-closed refusal (ErrColumnAssetReachabilityIncomplete, Complete==false,
	// Unknown > 0, and zero destructive deletes of BOTH unknown and reclaimable segments).
	cfg := col.Meta().Options.ColumnStore
	if cfg == nil || cfg.AssetManager == nil {
		t.Fatalf("missing ColumnStore AssetManager metadata")
	}
	ns, err := columnAssetManagerNamespaceForRoot(d.ColumnAssetRootDir(), cfg.AssetManager.Namespace)
	if err != nil {
		t.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
	}
	unknownPath := filepath.Join(ns.SegmentDir, "unknown-injected.tca")
	if err := os.WriteFile(unknownPath, []byte("untracked-unknown-tca-segment-bytes"), 0o600); err != nil {
		t.Fatalf("write injected unknown .tca segment: %v", err)
	}

	planUnknown, err := col.PlanColumnAssetReachability(ctx, ColumnAssetReachabilityOptions{
		Detailed:      true,
		CandidateRefs: mergeStats.SupersededRefs,
	})
	if err != nil {
		t.Fatalf("PlanColumnAssetReachability(unknown injected): %v", err)
	}
	if planUnknown.Complete || planUnknown.Segments.Unknown == 0 {
		t.Fatalf("expected incomplete plan with Unknown>0 for injected .tca, got Complete=%v Segments=%+v",
			planUnknown.Complete, planUnknown.Segments)
	}

	gcUnknown, gcUnknownErr := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{
		TruncateUnpublishedTails: false,
		Detailed:                 true,
		CandidateRefs:            mergeStats.SupersededRefs,
	})
	if !errors.Is(gcUnknownErr, ErrColumnAssetReachabilityIncomplete) {
		t.Fatalf("ColumnAssetGC(unknown injected) err=%v, want ErrColumnAssetReachabilityIncomplete", gcUnknownErr)
	}
	if gcUnknown.Plan.Complete || gcUnknown.Plan.Segments.Unknown == 0 {
		t.Fatalf("ColumnAssetGC(unknown injected) plan Complete=%v Segments=%+v, want Complete=false Unknown>0",
			gcUnknown.Plan.Complete, gcUnknown.Plan.Segments)
	}
	if gcUnknown.SegmentsDeleted != 0 || gcUnknown.BytesDeleted != 0 {
		t.Fatalf("ColumnAssetGC(unknown injected) performed destructive delete: %+v", gcUnknown)
	}
	if _, err := os.Stat(unknownPath); err != nil {
		t.Fatalf("unknown .tca segment was unexpectedly removed: %v", err)
	}
	if _, err := os.Stat(supersededPath); err != nil {
		t.Fatalf("reclaimable .tca segment was destructively removed despite incomplete reachability: %v", err)
	}

	// Remove the injected unknown segment so reachability is clean again.
	if err := os.Remove(unknownPath); err != nil {
		t.Fatalf("remove injected unknown .tca segment: %v", err)
	}

	// 4. Reclaim wholly reclaimable superseded segment via ColumnAssetGC (TruncateUnpublishedTails: false).
	if exactDeleteSupported {
		gcClean, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{
			TruncateUnpublishedTails: false,
			Detailed:                 true,
			CandidateRefs:            mergeStats.SupersededRefs,
		})
		if err != nil {
			t.Fatalf("ColumnAssetGC(clean reclaim): %v", err)
		}
		if !gcClean.Plan.Complete || gcClean.Plan.Segments.Unknown != 0 || gcClean.Plan.Segments.Missing != 0 {
			t.Fatalf("clean GC plan unexpected: %+v", gcClean.Plan.Segments)
		}
		if gcClean.SegmentsDeleted == 0 || gcClean.BytesDeleted == 0 {
			t.Fatalf("expected clean GC to delete wholly reclaimable segment, got %+v", gcClean)
		}
		if _, err := os.Stat(supersededPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected superseded .tca segment deleted from disk, stat err=%v", err)
		}
	} else {
		gcDry, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{
			DryRun:                   true,
			TruncateUnpublishedTails: false,
			Detailed:                 true,
			CandidateRefs:            mergeStats.SupersededRefs,
		})
		if err != nil {
			t.Fatalf("ColumnAssetGC(dry-run clean reclaim): %v", err)
		}
		if !gcDry.Plan.Complete || gcDry.Plan.Segments.Unknown != 0 || gcDry.SegmentsEligible == 0 {
			t.Fatalf("dry-run clean GC unexpected: %+v plan=%+v", gcDry, gcDry.Plan.Segments)
		}
	}

	// 5. Clean close + reopen and verify all documents remain readable and reachability stays clean.
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}
	closed = true

	reopenedDB, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		CommandWAL:             true,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("reopen DB: %v", err)
	}
	reopenedMgr := NewCollectionManager(reopenedDB)
	defer func() {
		_ = reopenedMgr.Close()
		_ = reopenedDB.Close()
	}()
	reopenedCol, err := reopenedMgr.OpenCollection(storagefuzzAssetColName)
	if err != nil {
		t.Fatalf("reopen OpenCollection: %v", err)
	}
	verifyStoragefuzzColumnDocsReadable(t, reopenedCol, model, "post_gc_reopen")

	planAfterReopen, err := reopenedCol.PlanColumnAssetReachability(ctx, ColumnAssetReachabilityOptions{
		Detailed:      true,
		CandidateRefs: mergeStats.SupersededRefs,
	})
	if err != nil {
		t.Fatalf("PlanColumnAssetReachability(post-reopen): %v", err)
	}
	if !planAfterReopen.Complete || planAfterReopen.Segments.Unknown != 0 || planAfterReopen.Segments.Missing != 0 {
		t.Fatalf("post-reopen reachability plan not clean: %+v", planAfterReopen.Segments)
	}
}

// runStoragefuzzAssetConcurrentCompactAndGC exercises concurrent writes,
// snapshot readers, ColumnStoreCompact, PlanColumnAssetReachability, and
// ColumnAssetGC under -race, asserting zero unknown_segments > 0 leaks.
func runStoragefuzzAssetConcurrentCompactAndGC(t *testing.T, writeBatches, compactRounds int) {
	t.Helper()
	ctx := context.Background()
	exactDeleteSupported := rootpublication.StableRelativeNamespaceSupported()

	dir, d, mgr, col := openStoragefuzzColumnAssetFixture(t)
	closed := false
	defer func() {
		if !closed {
			_ = mgr.Close()
			_ = d.Close()
		}
	}()

	var ackMu sync.Mutex
	model := storagefuzz.NewModel()
	var ackedIDs []string

	// Seed 2 initial batches before launching concurrent workers.
	const seededCount = 16
	for b := 0; b < 2; b++ {
		insertStoragefuzzColumnBatch(t, col, model, b*8, 8)
		for i := 0; i < 8; i++ {
			ackedIDs = append(ackedIDs, fmt.Sprintf("evt-%05d", b*8+i))
		}
	}

	// Pin a long-lived CollectionReadView on the initial seeded batches so the
	// concurrent reader verifies historical snapshot reads remain valid across
	// concurrent compaction and GC rounds.
	pinnedView, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatalf("OpenCollectionReadView(concurrent pinned): %v", err)
	}
	pinnedViewClosed := false
	defer func() {
		if !pinnedViewClosed {
			_ = pinnedView.Close()
		}
	}()

	var (
		wg            sync.WaitGroup
		errCh         = make(chan error, 16)
		stopReaders   = make(chan struct{})
		supersededMu  sync.Mutex
		allSuperseded []ColumnAssetRef
	)

	// Writer goroutine: continuously appends new batches into column-shredded collection.
	wg.Add(1)
	go func() {
		defer wg.Done()
		base := seededCount
		for b := 0; b < writeBatches; b++ {
			ids := make([][]byte, 0, 6)
			docs := make([][]byte, 0, 6)
			for i := 0; i < 6; i++ {
				n := base + b*6 + i
				id := fmt.Sprintf("evt-%05d", n)
				raw := fmt.Sprintf(`{"time_us":%d,"kind":"post","did":"did:plc:%05d","payload":"conc-%d"}`, 1700010000+n, n, n)
				ids = append(ids, []byte(id))
				docs = append(docs, []byte(raw))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				errCh <- fmt.Errorf("concurrent InsertBatch %d: %w", b, err)
				return
			}
			ackMu.Lock()
			for i := range ids {
				model.Set(ids[i], docs[i])
				ackedIDs = append(ackedIDs, string(ids[i]))
			}
			ackMu.Unlock()
		}
	}()

	// Reader goroutine: reads through both the long-lived pinned historical
	// snapshot view and freshly opened pinned snapshot views across compaction/GC.
	var readerWG sync.WaitGroup
	readerWG.Add(1)
	go func() {
		defer readerWG.Done()
		iter := 0
		for {
			select {
			case <-stopReaders:
				return
			default:
				// 1. Historical read through the long-lived pinned snapshot.
				histID := fmt.Sprintf("evt-%05d", iter%seededCount)
				histRaw, _, histFound, histErr := pinnedView.GetIntoWithFormat([]byte(histID), nil)
				if histErr != nil || !histFound || len(histRaw) == 0 {
					errCh <- fmt.Errorf("concurrent pinnedView.GetIntoWithFormat(%s) = (len=%d, found=%v, err=%v)", histID, len(histRaw), histFound, histErr)
					return
				}
				if !strings.Contains(string(histRaw), fmt.Sprintf(`"did:plc:%s"`, strings.TrimPrefix(histID, "evt-"))) {
					errCh <- fmt.Errorf("concurrent pinnedView.GetIntoWithFormat(%s) unexpected doc %s", histID, string(histRaw))
					return
				}

				// 2. Pick an already-acknowledged doc BEFORE opening a fresh pinned read view,
				// then read it through that pinned view.
				ackMu.Lock()
				var sampleID string
				if len(ackedIDs) > 0 {
					sampleID = ackedIDs[iter%len(ackedIDs)]
				}
				ackMu.Unlock()
				if sampleID != "" {
					view, viewErr := col.OpenCollectionReadView()
					if viewErr != nil {
						errCh <- fmt.Errorf("concurrent OpenCollectionReadView: %w", viewErr)
						return
					}
					raw, _, found, readErr := view.GetIntoWithFormat([]byte(sampleID), nil)
					closeErr := view.Close()
					if readErr != nil || !found || len(raw) == 0 {
						errCh <- fmt.Errorf("concurrent view.GetIntoWithFormat(%s) = (len=%d, found=%v, err=%v)", sampleID, len(raw), found, readErr)
						return
					}
					if !strings.Contains(string(raw), fmt.Sprintf(`"did:plc:%s"`, strings.TrimPrefix(sampleID, "evt-"))) {
						errCh <- fmt.Errorf("concurrent view.GetIntoWithFormat(%s) unexpected doc %s", sampleID, string(raw))
						return
					}
					if closeErr != nil {
						errCh <- fmt.Errorf("concurrent view.Close: %w", closeErr)
						return
					}
				}
				iter++
			}
		}
	}()

	// Compactor + Reachability + GC goroutine.
	var completedCycleWithPin atomic.Bool
	wg.Add(1)
	go func() {
		defer wg.Done()
		for r := 0; r < compactRounds; r++ {
			mergeStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
				MergeInsertOnlyParts:   true,
				TargetMergedPartRows:   DefaultTargetMergedPartRows,
				TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
			})
			if err != nil {
				if isRetryableConcurrentCompactError(err) {
					continue
				}
				errCh <- fmt.Errorf("concurrent ColumnStoreCompact round %d: %w", r, err)
				return
			}
			if len(mergeStats.SupersededRefs) > 0 {
				supersededMu.Lock()
				allSuperseded = append(allSuperseded, mergeStats.SupersededRefs...)
				supersededMu.Unlock()
			}

			supersededMu.Lock()
			candidates := append([]ColumnAssetRef(nil), allSuperseded...)
			supersededMu.Unlock()

			plan, err := col.PlanColumnAssetReachability(ctx, ColumnAssetReachabilityOptions{
				Detailed:                              true,
				ProtectCandidateRefsForOlderSnapshots: true,
				CandidateRefs:                         candidates,
			})
			if err != nil {
				if errors.Is(err, backenddb.ErrRecoverableRootSetStale) {
					continue
				}
				errCh <- fmt.Errorf("concurrent PlanColumnAssetReachability round %d: %w", r, err)
				return
			}
			if plan.Segments.Unknown > 0 && plan.Complete {
				errCh <- fmt.Errorf("concurrent PlanColumnAssetReachability round %d reported Complete=true with unknown_segments=%d: %+v",
					r, plan.Segments.Unknown, plan.Segments)
				return
			}

			gcOpts := ColumnAssetGCOptions{
				DryRun:                   !exactDeleteSupported,
				TruncateUnpublishedTails: false,
				Detailed:                 true,
				CandidateRefs:            candidates,
			}
			gcStats, err := col.ColumnAssetGC(ctx, gcOpts)
			if err != nil {
				if errors.Is(err, ErrColumnAssetReachabilityIncomplete) {
					// Transient in-flight writer append between snapshot and dir scan must fail closed with zero deletes.
					if gcStats.Plan.Complete || gcStats.SegmentsDeleted != 0 || gcStats.BytesDeleted != 0 {
						errCh <- fmt.Errorf("concurrent ColumnAssetGC round %d incomplete did not fail closed: stats=%+v", r, gcStats)
						return
					}
					continue
				}
				if isRetryableConcurrentGCError(err) {
					continue
				}
				errCh <- fmt.Errorf("concurrent ColumnAssetGC round %d: %w (plan=%+v)", r, err, gcStats.Plan.Segments)
				return
			}
			if gcOpts.DryRun && !gcStats.Plan.Complete {
				// On platforms where ColumnAssetGC runs dry-run (e.g. Windows),
				// a concurrent append between snapshot and directory scan can
				// legitimately return err == nil with an incomplete plan
				// (column_asset_gc.go); assert fail-closed zero deletion.
				if gcStats.SegmentsDeleted != 0 || gcStats.BytesDeleted != 0 {
					errCh <- fmt.Errorf("concurrent dry-run ColumnAssetGC round %d incomplete plan deleted data: stats=%+v", r, gcStats)
					return
				}
				continue
			}
			if !gcStats.Plan.Complete || gcStats.Plan.Segments.Unknown > 0 {
				errCh <- fmt.Errorf("concurrent ColumnAssetGC round %d succeeded with incomplete/unknown plan: complete=%v unknown_segments=%d (%+v)",
					r, gcStats.Plan.Complete, gcStats.Plan.Segments.Unknown, gcStats.Plan.Segments)
				return
			}
			if len(candidates) > 0 {
				completedCycleWithPin.Store(true)
			}
		}
	}()

	wg.Wait()
	var fallbackErr error
	if len(errCh) == 0 {
		if len(allSuperseded) == 0 {
			fallbackMerge, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
				MergeInsertOnlyParts:   true,
				TargetMergedPartRows:   DefaultTargetMergedPartRows,
				TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
			})
			if err != nil {
				fallbackErr = fmt.Errorf("fallback ColumnStoreCompact while snapshot pinned: %w", err)
			} else if len(fallbackMerge.SupersededRefs) == 0 {
				fallbackErr = fmt.Errorf("fallback ColumnStoreCompact while snapshot pinned produced no SupersededRefs: %+v", fallbackMerge)
			} else {
				allSuperseded = append(allSuperseded, fallbackMerge.SupersededRefs...)
			}
		}
		if fallbackErr == nil && !completedCycleWithPin.Load() {
			fallbackGC, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{
				DryRun:                   !exactDeleteSupported,
				TruncateUnpublishedTails: false,
				Detailed:                 true,
				CandidateRefs:            append([]ColumnAssetRef(nil), allSuperseded...),
			})
			if err != nil {
				fallbackErr = fmt.Errorf("fallback ColumnAssetGC while snapshot pinned: %w (plan=%+v)", err, fallbackGC.Plan.Segments)
			} else if !fallbackGC.Plan.Complete || fallbackGC.Plan.Segments.Unknown > 0 {
				fallbackErr = fmt.Errorf("fallback ColumnAssetGC while snapshot pinned incomplete/unknown plan: complete=%v unknown_segments=%d (%+v)",
					fallbackGC.Plan.Complete, fallbackGC.Plan.Segments.Unknown, fallbackGC.Plan.Segments)
			}
		}
	}
	// Stop the concurrent reader before reading pinnedView on the test goroutine
	// (CollectionReadView reuses per-view scratch and is not safe for concurrent calls).
	close(stopReaders)
	readerWG.Wait()
	if len(errCh) == 0 && fallbackErr == nil {
		pinnedRaw, _, pinnedFound, pinnedErr := pinnedView.GetIntoWithFormat([]byte("evt-00000"), nil)
		if pinnedErr != nil || !pinnedFound || !strings.Contains(string(pinnedRaw), `"did:plc:00000"`) {
			fallbackErr = fmt.Errorf("post-cycle pinnedView.GetIntoWithFormat(evt-00000) = (len=%d, found=%v, err=%v, body=%q)",
				len(pinnedRaw), pinnedFound, pinnedErr, string(pinnedRaw))
		}
	}
	if err := pinnedView.Close(); err != nil {
		t.Fatalf("pinnedView.Close: %v", err)
	}
	pinnedViewClosed = true
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent asset worker error: %v", err)
	}
	if fallbackErr != nil {
		t.Fatal(fallbackErr)
	}

	// Final settle: compact any remaining parts, checkpoint, advance fallback, GC, close, reopen, verify.
	if finalMerge, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts:   true,
		TargetMergedPartRows:   DefaultTargetMergedPartRows,
		TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
	}); err != nil {
		t.Fatalf("final ColumnStoreCompact: %v", err)
	} else if len(finalMerge.SupersededRefs) > 0 {
		allSuperseded = append(allSuperseded, finalMerge.SupersededRefs...)
	}

	if err := d.Checkpoint(); err != nil {
		t.Fatalf("final Checkpoint: %v", err)
	}
	if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
		t.Fatalf("final AdvanceColumnAssetDurableFallback: %v", err)
	}
	finalGC, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{
		DryRun:                   !exactDeleteSupported,
		TruncateUnpublishedTails: false,
		Detailed:                 true,
		CandidateRefs:            allSuperseded,
	})
	if err != nil {
		t.Fatalf("final ColumnAssetGC: %v", err)
	}
	if !finalGC.Plan.Complete || finalGC.Plan.Segments.Unknown != 0 || finalGC.Plan.Segments.Missing != 0 {
		t.Fatalf("final GC plan not clean: %+v", finalGC.Plan.Segments)
	}

	if err := mgr.Close(); err != nil {
		t.Fatalf("final mgr.Close: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("final d.Close: %v", err)
	}
	closed = true

	reopenedDB, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		CommandWAL:             true,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("reopen DB after concurrent compact/GC: %v", err)
	}
	reopenedMgr := NewCollectionManager(reopenedDB)
	defer func() {
		_ = reopenedMgr.Close()
		_ = reopenedDB.Close()
	}()
	reopenedCol, err := reopenedMgr.OpenCollection(storagefuzzAssetColName)
	if err != nil {
		t.Fatalf("reopen OpenCollection: %v", err)
	}
	verifyStoragefuzzColumnDocsReadable(t, reopenedCol, model, "concurrent_final_reopen")

	reopenPlan, err := reopenedCol.PlanColumnAssetReachability(ctx, ColumnAssetReachabilityOptions{
		Detailed:      true,
		CandidateRefs: allSuperseded,
	})
	if err != nil {
		t.Fatalf("reopen PlanColumnAssetReachability: %v", err)
	}
	if !reopenPlan.Complete || reopenPlan.Segments.Unknown != 0 || reopenPlan.Segments.Missing != 0 {
		t.Fatalf("reopen reachability plan not clean: %+v", reopenPlan.Segments)
	}
}

func isRetryableConcurrentCompactError(err error) bool {
	if err == nil {
		return false
	}
	hasContention := errors.Is(err, backenddb.ErrRecoverableRootSetStale) ||
		errors.Is(err, ErrColumnAssetGCPlanStale) ||
		errors.Is(err, ErrConcurrentMutation)
	return hasContention && isRetryableConcurrentErrorTree(err, true)
}

func isRetryableConcurrentGCError(err error) bool {
	if err == nil {
		return false
	}
	hasContention := errors.Is(err, backenddb.ErrRecoverableRootSetStale) ||
		errors.Is(err, ErrColumnAssetGCPlanStale) ||
		errors.Is(err, rootpublication.ErrResourcePinned)
	return hasContention && isRetryableConcurrentErrorTree(err, false)
}

func isRetryableConcurrentErrorTree(err error, allowConcurrentMutation bool) bool {
	if err == nil {
		return false
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		errs := multi.Unwrap()
		if len(errs) == 0 {
			return false
		}
		hasNonNil := false
		for _, sub := range errs {
			if sub == nil {
				continue
			}
			hasNonNil = true
			if !isRetryableConcurrentErrorTree(sub, allowConcurrentMutation) {
				return false
			}
		}
		return hasNonNil
	}
	if wrapped := errors.Unwrap(err); wrapped != nil && containsJoinedError(wrapped) {
		return isRetryableConcurrentErrorTree(wrapped, allowConcurrentMutation)
	}
	if errors.Is(err, backenddb.ErrRecoverableRootSetStale) ||
		errors.Is(err, ErrColumnAssetGCPlanStale) {
		return true
	}
	if allowConcurrentMutation {
		return errors.Is(err, ErrConcurrentMutation) ||
			errors.Is(err, errColumnAssetRewritePublishPreflightFailed) ||
			errors.Is(err, backenddb.ErrStorageMaintenancePublishPreApplyFailed)
	}
	return errors.Is(err, rootpublication.ErrResourcePinned)
}

func TestStoragefuzzAssetRetryableConcurrentErrors(t *testing.T) {
	cleanupErr := errors.New("cleanup wave failed")
	persistErr := errors.New("sync parent dir failed")
	closeErr := errors.New("close parent dir failed")

	compactCases := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "wrapped_concurrent_mutation", err: fmt.Errorf("publish failed: %w", ErrConcurrentMutation), want: true},
		{name: "rewrite_preflight_race", err: errors.Join(backenddb.ErrStorageMaintenancePublishPreApplyFailed, errors.Join(errColumnAssetRewritePublishPreflightFailed, fmt.Errorf("%w: concurrent root modification detected", ErrConcurrentMutation))), want: true},
		{name: "wrapped_recoverable_root_stale", err: fmt.Errorf("plan: %w", backenddb.ErrRecoverableRootSetStale), want: true},
		{name: "wrapped_gc_plan_stale", err: fmt.Errorf("gc: %w", ErrColumnAssetGCPlanStale), want: true},
		{name: "concurrent_mutation_joined_cleanup_failure", err: errors.Join(fmt.Errorf("%w: root conflict", ErrConcurrentMutation), cleanupErr), want: false},
		{name: "preflight_marker_without_contention", err: errors.Join(backenddb.ErrStorageMaintenancePublishPreApplyFailed, errColumnAssetRewritePublishPreflightFailed, cleanupErr), want: false},
		{name: "pre_apply_non_contention", err: errors.Join(backenddb.ErrStorageMaintenancePublishPreApplyFailed, backenddb.ErrRecoveryRequired), want: false},
	}
	for _, tc := range compactCases {
		t.Run("compact/"+tc.name, func(t *testing.T) {
			if got := isRetryableConcurrentCompactError(tc.err); got != tc.want {
				t.Fatalf("isRetryableConcurrentCompactError(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}

	gcCases := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "wrapped_plan_stale", err: fmt.Errorf("revalidate: %w", ErrColumnAssetGCPlanStale), want: true},
		{name: "joined_plan_and_recoverable_stale", err: errors.Join(ErrColumnAssetGCPlanStale, backenddb.ErrRecoverableRootSetStale), want: true},
		{name: "wrapped_resource_pinned", err: fmt.Errorf("delete: %w", rootpublication.ErrResourcePinned), want: true},
		{name: "stale_joined_sync_failure", err: errors.Join(ErrColumnAssetGCPlanStale, persistErr), want: false},
		{name: "stale_joined_close_failure", err: errors.Join(backenddb.ErrRecoverableRootSetStale, closeErr), want: false},
		{name: "wrapped_stale_joined_persist_failure", err: fmt.Errorf("finish: %w", errors.Join(ErrColumnAssetGCPlanStale, persistErr)), want: false},
		{name: "concurrent_mutation_not_gc_retryable", err: ErrConcurrentMutation, want: false},
	}
	for _, tc := range gcCases {
		t.Run("gc/"+tc.name, func(t *testing.T) {
			if got := isRetryableConcurrentGCError(tc.err); got != tc.want {
				t.Fatalf("isRetryableConcurrentGCError(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func runStorageCollectionsAssetSmoke(t *testing.T) {
	t.Run("ReachabilityPinsUnknownAndReclaim", func(t *testing.T) {
		runStoragefuzzAssetReachabilityAndPins(t)
	})
	t.Run("ConcurrentCompactAndGC", func(t *testing.T) {
		runStoragefuzzAssetConcurrentCompactAndGC(t, 6, 4)
	})
}

func runStorageCollectionsAssetStress(t *testing.T) {
	t.Run("ReachabilityPinsUnknownAndReclaim", func(t *testing.T) {
		runStoragefuzzAssetReachabilityAndPins(t)
	})
	t.Run("ConcurrentCompactAndGC", func(t *testing.T) {
		runStoragefuzzAssetConcurrentCompactAndGC(t, 24, 16)
	})
}
