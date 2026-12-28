package collections

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestColumnStoreBgPreempt_ForegroundCancelsActiveBackgroundAndResumes(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	col := tieredCompactCreateCollection(t, mgr, "bg_preempt_cancel", tieredCompactTypedStorageConfig(nil))

	const batchRows = 50
	for b := 0; b < 4; b++ {
		ids, docs := tieredCompactMakeBatch(b*batchRows+1, batchRows)
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(%d): %v", b, err)
		}
	}

	ctrl, err := col.StartBackgroundColumnCompaction(context.Background(), BackgroundColumnCompactionConfig{
		L0CompactThresholdParts: 2,
		TargetMergedPartRows:    1000,
		PollInterval:            5 * time.Second,
		DisableEagerGC:          true,
	})
	if err != nil {
		t.Fatalf("StartBackgroundColumnCompaction: %v", err)
	}
	defer ctrl.Stop()

	bgEnteredPrepare := make(chan struct{})
	var bgHookCalls atomic.Int32
	var bgHookErr atomic.Pointer[error]
	var bgPreparedMu sync.Mutex
	var bgPreparedRefs []ColumnAssetRef

	restoreHook := setColumnStoreCompactionAfterPrepareTestHook(func(prepared ColumnPublishPreparedAssets) error {
		if bgHookCalls.Add(1) != 1 {
			return nil
		}
		bgPreparedMu.Lock()
		bgPreparedRefs = bgPreparedRefs[:0]
		for _, asset := range prepared.Assets {
			bgPreparedRefs = append(bgPreparedRefs, asset.Ref)
		}
		bgPreparedMu.Unlock()

		ctrl.mu.Lock()
		bgCtx := ctrl.activeCompactCtx
		ctrl.mu.Unlock()
		if bgCtx == nil {
			err := errors.New("expected non-nil activeCompactCtx during background compaction")
			bgHookErr.Store(&err)
			close(bgEnteredPrepare)
			return err
		}

		close(bgEnteredPrepare)
		select {
		case <-bgCtx.Done():
			err := bgCtx.Err()
			bgHookErr.Store(&err)
			return err
		case <-time.After(5 * time.Second):
			err := errors.New("timed out waiting for foreground preemption to cancel background cycle")
			bgHookErr.Store(&err)
			return err
		}
	})
	defer restoreHook()

	ctrl.Trigger()
	select {
	case <-bgEnteredPrepare:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for background compaction to enter prepare hook")
	}

	fgCtx, fgCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer fgCancel()
	fgStats, err := col.ColumnStoreCompact(fgCtx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		TargetMergedPartRows: 1000,
	})
	if err != nil {
		t.Fatalf("foreground ColumnStoreCompact: %v", err)
	}
	if !fgStats.Compacted || fgStats.RowsCompacted != 4*batchRows {
		t.Fatalf("unexpected foreground compact stats: %+v", fgStats)
	}

	gotHookErrPtr := bgHookErr.Load()
	if gotHookErrPtr == nil || !errors.Is(*gotHookErrPtr, context.Canceled) {
		var gotErr error
		if gotHookErrPtr != nil {
			gotErr = *gotHookErrPtr
		}
		t.Fatalf("background hook err = %v, want context.Canceled", gotErr)
	}

	// Background cycle must unwind with zero error recorded.
	deadline := time.Now().Add(5 * time.Second)
	for {
		ctrl.mu.Lock()
		active := ctrl.activeCompactDone != nil
		preemptCount := ctrl.fgPreemptCount
		ctrl.mu.Unlock()
		if !active && preemptCount == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for background state to settle: active=%v preemptCount=%d", active, preemptCount)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if stats := ctrl.Stats(); stats.LastError != nil {
		t.Fatalf("background controller recorded error after foreground preemption: %v", stats.LastError)
	}

	// Verify foreground compacted cleanly with zero orphaned unpublished assets.
	gcDry, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("ColumnAssetGC(DryRun): %v", err)
	}
	if !gcDry.Plan.Complete || gcDry.Plan.Segments.Unknown != 0 {
		t.Fatalf("unexpected GC plan after preempted background compaction: complete=%v unknown=%d plan=%+v",
			gcDry.Plan.Complete, gcDry.Plan.Segments.Unknown, gcDry.Plan)
	}
	publishedSet := make(map[ColumnAssetRef]struct{}, len(fgStats.PublishedRefs))
	for _, ref := range fgStats.PublishedRefs {
		publishedSet[ref] = struct{}{}
	}
	bgPreparedMu.Lock()
	for _, ref := range bgPreparedRefs {
		if _, leaked := publishedSet[ref]; leaked {
			bgPreparedMu.Unlock()
			t.Fatalf("canceled background prepared asset %+v unexpectedly published by foreground", ref)
		}
	}
	bgPreparedMu.Unlock()

	// Insert more L0 batches and verify subsequent background cycles resume normally.
	for b := 4; b < 8; b++ {
		ids, docs := tieredCompactMakeBatch(b*batchRows+1, batchRows)
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(%d): %v", b, err)
		}
	}

	ctrl.Trigger()
	resumeDeadline := time.Now().Add(10 * time.Second)
	for {
		stats := ctrl.Stats()
		if stats.LastError != nil {
			t.Fatalf("background controller recorded error after resume: %v", stats.LastError)
		}
		if stats.CompactionsPerformed >= 1 {
			break
		}
		if time.Now().After(resumeDeadline) {
			t.Fatalf("timed out waiting for background compaction to resume; stats=%+v", stats)
		}
		time.Sleep(10 * time.Millisecond)
	}

	parts, err := col.InspectTypedColumnPartMetadata(context.Background())
	if err != nil {
		t.Fatalf("InspectTypedColumnPartMetadata: %v", err)
	}
	totalRows := 0
	for _, p := range parts {
		totalRows += p.Rows
	}
	if totalRows != 8*batchRows {
		t.Fatalf("total live rows = %d, want %d", totalRows, 8*batchRows)
	}
}

func TestColumnStoreBgPreempt_ForegroundCtxCancelCleansPreemptCount(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	col := tieredCompactCreateCollection(t, mgr, "bg_preempt_fg_cancel", tieredCompactTypedStorageConfig(nil))

	const batchRows = 50
	for b := 0; b < 4; b++ {
		ids, docs := tieredCompactMakeBatch(b*batchRows+1, batchRows)
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(%d): %v", b, err)
		}
	}

	ctrl, err := col.StartBackgroundColumnCompaction(context.Background(), BackgroundColumnCompactionConfig{
		L0CompactThresholdParts: 2,
		TargetMergedPartRows:    1000,
		PollInterval:            5 * time.Second,
		DisableEagerGC:          true,
	})
	if err != nil {
		t.Fatalf("StartBackgroundColumnCompaction: %v", err)
	}
	defer ctrl.Stop()

	bgEnteredPrepare := make(chan struct{})
	releaseBg := make(chan struct{})
	var releaseBgOnce sync.Once
	closeReleaseBg := func() {
		releaseBgOnce.Do(func() { close(releaseBg) })
	}
	defer closeReleaseBg()
	var hookCalls atomic.Int32

	restoreHook := setColumnStoreCompactionAfterPrepareTestHook(func(_ ColumnPublishPreparedAssets) error {
		if hookCalls.Add(1) != 1 {
			return nil
		}
		close(bgEnteredPrepare)
		<-releaseBg
		ctrl.mu.Lock()
		bgCtx := ctrl.activeCompactCtx
		ctrl.mu.Unlock()
		if bgCtx != nil && bgCtx.Err() != nil {
			return bgCtx.Err()
		}
		return context.Canceled
	})
	defer restoreHook()

	ctrl.Trigger()
	select {
	case <-bgEnteredPrepare:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for background compaction to enter prepare hook")
	}

	// Foreground context expires while waiting for background cycle to unwind.
	fgCtx, fgCancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer fgCancel()
	_, err = col.ColumnStoreCompact(fgCtx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		TargetMergedPartRows: 1000,
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		closeReleaseBg()
		t.Fatalf("foreground ColumnStoreCompact err = %v, want context.DeadlineExceeded", err)
	}

	// fgPreemptCount must be decremented cleanly so background is not permanently starved.
	ctrl.mu.Lock()
	gotPreemptCount := ctrl.fgPreemptCount
	ctrl.mu.Unlock()
	if gotPreemptCount != 0 {
		closeReleaseBg()
		t.Fatalf("fgPreemptCount = %d after canceled foreground wait, want 0", gotPreemptCount)
	}

	closeReleaseBg()

	// Wait for the canceled background cycle to finish unwinding.
	unwindDeadline := time.Now().Add(5 * time.Second)
	for {
		ctrl.mu.Lock()
		active := ctrl.activeCompactDone != nil
		ctrl.mu.Unlock()
		if !active {
			break
		}
		if time.Now().After(unwindDeadline) {
			t.Fatal("timed out waiting for canceled background compaction to unwind")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Trigger again and verify background compaction proceeds without starvation.
	ctrl.Trigger()
	resumeDeadline := time.Now().Add(10 * time.Second)
	for {
		stats := ctrl.Stats()
		if stats.LastError != nil {
			t.Fatalf("background controller recorded error: %v", stats.LastError)
		}
		if stats.CompactionsPerformed >= 1 {
			break
		}
		if time.Now().After(resumeDeadline) {
			t.Fatalf("timed out waiting for background compaction after foreground cancel; stats=%+v", stats)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestColumnStoreBgPreempt_ConcurrentForegroundAndBackgroundTrigger(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	col := tieredCompactCreateCollection(t, mgr, "bg_preempt_race", tieredCompactTypedStorageConfig(nil))

	const totalBatches = 16
	const batchRows = 25
	const seedBatches = 2
	for b := 0; b < seedBatches; b++ {
		ids, docs := tieredCompactMakeBatch(b*batchRows+1, batchRows)
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("seed InsertBatch(%d): %v", b, err)
		}
	}

	ctrl, err := col.StartBackgroundColumnCompaction(context.Background(), BackgroundColumnCompactionConfig{
		L0CompactThresholdParts: 2,
		TargetMergedPartRows:    500,
		PollInterval:            10 * time.Millisecond,
		DisableEagerGC:          false,
	})
	if err != nil {
		t.Fatalf("StartBackgroundColumnCompaction: %v", err)
	}

	stopCh := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, 8)

	// Background trigger stressor.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopCh:
				return
			default:
				ctrl.Trigger()
				time.Sleep(2 * time.Millisecond)
			}
		}
	}()

	// Foreground compactor 1 (full completions).
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopCh:
				return
			default:
				if _, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
					MergeInsertOnlyParts: true,
					TargetMergedPartRows: 500,
				}); err != nil && !errors.Is(err, ErrConcurrentMutation) {
					select {
					case errCh <- err:
					default:
					}
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
		}
	}()

	// Foreground compactor 2 (cancellable contexts).
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopCh:
				return
			default:
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Millisecond)
				_, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
					MergeInsertOnlyParts: true,
					TargetMergedPartRows: 500,
				})
				cancel()
				if err != nil && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) && !errors.Is(err, ErrConcurrentMutation) {
					select {
					case errCh <- err:
					default:
					}
					return
				}
				time.Sleep(4 * time.Millisecond)
			}
		}
	}()

	// Writer producing L0 parts concurrently.
	for b := seedBatches; b < totalBatches; b++ {
		ids, docs := tieredCompactMakeBatch(b*batchRows+1, batchRows)
		if _, err := col.InsertBatch(ids, docs); err != nil {
			close(stopCh)
			wg.Wait()
			t.Fatalf("InsertBatch(%d): %v", b, err)
		}
		ctrl.Trigger()
		time.Sleep(5 * time.Millisecond)
	}

	close(stopCh)
	wg.Wait()
	ctrl.Stop()

	select {
	case err := <-errCh:
		t.Fatalf("concurrent foreground compaction failed: %v", err)
	default:
	}

	if stats := ctrl.Stats(); stats.LastError != nil {
		t.Fatalf("background controller recorded error: %v", stats.LastError)
	}
	ctrl.mu.Lock()
	gotPreemptCount := ctrl.fgPreemptCount
	ctrl.mu.Unlock()
	if gotPreemptCount != 0 {
		t.Fatalf("fgPreemptCount = %d after concurrent run, want 0", gotPreemptCount)
	}

	parts, err := col.InspectTypedColumnPartMetadata(context.Background())
	if err != nil {
		t.Fatalf("InspectTypedColumnPartMetadata: %v", err)
	}
	totalRows := 0
	for _, p := range parts {
		totalRows += p.Rows
	}
	if totalRows != totalBatches*batchRows {
		t.Fatalf("total live rows = %d, want %d", totalRows, totalBatches*batchRows)
	}
}

func TestColumnStoreBgPreempt_ForegroundPreemptsInFlightBgStorageMaintainTypedCompaction(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	setupDefer := d.BeginBulkIngest()
	col := tieredCompactCreateCollection(t, mgr, "bg_maintain_preempt", tieredCompactTypedStorageConfig(nil))

	const batchRows = 50
	numBatches := DefaultTypedStorageCompactPartThreshold + 2
	for b := 0; b < numBatches; b++ {
		ids, docs := tieredCompactMakeBatch(b*batchRows+1, batchRows)
		if _, err := col.InsertBatch(ids, docs); err != nil {
			setupDefer()
			t.Fatalf("InsertBatch(%d): %v", b, err)
		}
	}
	if _, err := col.FlushColumnarBuffer(); err != nil {
		setupDefer()
		t.Fatalf("FlushColumnarBuffer: %v", err)
	}

	autoEntered := make(chan struct{})
	var hookCalls atomic.Int32
	var autoErr atomic.Pointer[error]
	coord := col.collectionSchemaCoordinator()
	if coord == nil {
		setupDefer()
		t.Fatal("expected non-nil collectionSchemaCoordinator")
	}

	restoreHook := setColumnStoreCompactionAfterPrepareTestHook(func(_ ColumnPublishPreparedAssets) error {
		if hookCalls.Add(1) != 1 {
			return nil
		}
		coord.autoMaintainTypedCompactMu.Lock()
		slot := coord.autoMaintainTypedCompactActive
		coord.autoMaintainTypedCompactMu.Unlock()
		if slot == nil || slot.ctx == nil {
			err := errors.New("expected active autoMaintainTypedCompactSlot during autonomous maintenance")
			autoErr.Store(&err)
			close(autoEntered)
			return err
		}
		close(autoEntered)
		select {
		case <-slot.ctx.Done():
			err := slot.ctx.Err()
			autoErr.Store(&err)
			return err
		case <-time.After(5 * time.Second):
			err := errors.New("timed out waiting for foreground ColumnStoreCompact to preempt autonomous typed compaction")
			autoErr.Store(&err)
			return err
		}
	})
	defer restoreHook()

	// Run runCollectionStorageMaintenance in the background to simulate an
	// active bgStorageMaintainWorker hook executing autonomous typed compaction.
	setupDefer()
	autoDone := make(chan error, 1)
	go func() {
		_, err := mgr.runCollectionStorageMaintenance(context.Background())
		autoDone <- err
	}()

	select {
	case <-autoEntered:
	case err := <-autoDone:
		t.Fatalf("runCollectionStorageMaintenance exited before entering compaction prepare hook: err=%v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for autonomous typed compaction to enter prepare hook")
	}

	fgCtx, fgCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer fgCancel()
	fgStats, err := col.ColumnStoreCompact(fgCtx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		GlobalSortMerge:      true,
		TargetMergedPartRows: 1000,
	})
	if err != nil {
		t.Fatalf("foreground ColumnStoreCompact: %v", err)
	}
	if !fgStats.Compacted || fgStats.RowsCompacted != numBatches*batchRows {
		t.Fatalf("unexpected foreground compact stats: %+v", fgStats)
	}

	select {
	case err := <-autoDone:
		if err != nil {
			t.Fatalf("runCollectionStorageMaintenance returned error after foreground preemption: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for preempted runCollectionStorageMaintenance to exit")
	}

	if gotErrPtr := autoErr.Load(); gotErrPtr == nil || !errors.Is(*gotErrPtr, context.Canceled) {
		var got error
		if gotErrPtr != nil {
			got = *gotErrPtr
		}
		t.Fatalf("autonomous compaction hook err = %v, want context.Canceled", got)
	}
	if mgr.isAutoMaintainTypedBackedOff(autoMaintainTypedPhaseCompaction, col.Name()) {
		t.Fatal("foreground preemption must not trigger autonomous typed-compaction backoff")
	}
	coord.autoMaintainTypedCompactMu.Lock()
	gotPreempts := coord.autoMaintainTypedCompactPreempts
	gotActive := coord.autoMaintainTypedCompactActive
	coord.autoMaintainTypedCompactMu.Unlock()
	if gotPreempts != 0 || gotActive != nil {
		t.Fatalf("autoMaintainTypedCompact state after completion = (preempts=%d, active=%v), want (0, nil)", gotPreempts, gotActive)
	}

	parts, err := col.InspectTypedColumnPartMetadata(context.Background())
	if err != nil {
		t.Fatalf("InspectTypedColumnPartMetadata: %v", err)
	}
	totalRows := 0
	for _, p := range parts {
		totalRows += p.Rows
	}
	if totalRows != numBatches*batchRows {
		t.Fatalf("total live rows = %d, want %d", totalRows, numBatches*batchRows)
	}
}

func TestColumnStoreBgPreempt_AutoMaintainSkipsTypedCompactionWhileForegroundPreemptActive(t *testing.T) {
	dir := t.TempDir()
	d, mgr := tieredCompactOpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()
	col := tieredCompactCreateCollection(t, mgr, "bg_maintain_preempt_skip", tieredCompactTypedStorageConfig(nil))

	release1 := col.beginForegroundAutoMaintainTypedCompactPreempt()
	release2 := col.beginForegroundAutoMaintainTypedCompactPreempt()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if slot, preempted := col.enterAutoMaintainTypedCompact(ctx, cancel); !preempted || slot != nil {
		t.Fatalf("expected preemptedEarly=true while foreground preempt active, got slot=%v preempted=%v", slot, preempted)
	}

	release1()
	release1() // idempotent
	if slot, preempted := col.enterAutoMaintainTypedCompact(ctx, cancel); !preempted || slot != nil {
		t.Fatalf("expected preemptedEarly=true while second foreground preempt still active, got slot=%v preempted=%v", slot, preempted)
	}

	release2()
	slot, preempted := col.enterAutoMaintainTypedCompact(ctx, cancel)
	if preempted || slot == nil {
		t.Fatalf("expected enterAutoMaintainTypedCompact to succeed after all preempts released, got slot=%v preempted=%v", slot, preempted)
	}
	col.leaveAutoMaintainTypedCompact(slot)
}
