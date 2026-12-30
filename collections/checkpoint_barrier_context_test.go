package collections

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
)

func TestCheckpointContextCancelsWhenColumnarFlushMuHeld(t *testing.T) {
	for _, tc := range []struct {
		name       string
		commandWAL bool
	}{
		{name: "no_wal", commandWAL: false},
		{name: "command_wal", commandWAL: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if tc.commandWAL {
				if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
					RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
				}); err != nil {
					t.Fatalf("SaveFormatConfig: %v", err)
				}
			}
			d, err := backenddb.Open(backenddb.Options{Dir: dir})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = d.Close() }()

			mgr := NewCollectionManager(d)
			meta := CollectionMeta{
				Name: "col_barrier_ctx",
				Options: CollectionOptions{
					ColumnStore: &ColumnStoreConfig{
						Enabled: true,
						Columns: []ColumnStoreColumn{
							{Name: "content", Path: "content", ValueType: ColumnStoreValueString},
						},
					},
				},
			}
			if _, err := mgr.CreateCollection(&meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection(meta.Name)
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			state := getTypedColumnL0BufferState(col, true)
			if state == nil {
				t.Fatal("expected non-nil typedColumnL0BufferState")
			}
			// Mark uncommitted rows so the registered barrier returns a PendingDrain
			// and hold flushMu so the drain must honor ctx cancellation.
			state.uncommittedRows.Store(1)
			defer state.uncommittedRows.Store(0)

			state.flushMu.Lock()
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- d.CheckpointContext(ctx) }()
			select {
			case err := <-done:
				if !errors.Is(err, context.DeadlineExceeded) {
					state.flushMu.Unlock()
					t.Fatalf("expected DeadlineExceeded while columnar flushMu held, got %v", err)
				}
			case <-time.After(2 * time.Second):
				state.flushMu.Unlock()
				t.Fatal("CheckpointContext blocked on columnar flushMu after context deadline")
			}
			state.flushMu.Unlock()
		})
	}
}

func TestCheckpointContextCancelsWhileIndexedAsyncFlushActive(t *testing.T) {
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	meta := CollectionMeta{
		Name: "indexed_async_ctx",
		Options: CollectionOptions{
			BufferedIndexedWrites:     true,
			BufferedIndexedAsyncFlush: true,
		},
		Indexes: []IndexDefinition{
			{Name: "name", Field: "name", ValueType: IndexValueString},
		},
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	domain := col.writeDomain
	if !domain.beginIndexedAsyncFlush() {
		t.Fatal("expected beginIndexedAsyncFlush to succeed")
	}
	finished := false
	defer func() {
		if !finished {
			domain.finishIndexedAsyncFlush(nil)
		}
	}()

	// 1. CheckpointContext -> FlushAllContext -> waitIndexedAsyncFlushContext
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- d.CheckpointContext(ctx) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("CheckpointContext: expected DeadlineExceeded, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("CheckpointContext blocked on active indexed async worker")
	}
	if !domain.indexedAsyncFlushRunning() {
		t.Fatal("expected active indexed async worker to remain uninterrupted after caller cancellation")
	}

	// 2. Sibling-domain wait during synchronous publication admission
	ctx2, cancel2 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel2()
	if unlock, err := col.lockVectorIndexSynchronousPublicationAdmissionContext(ctx2); !errors.Is(err, context.DeadlineExceeded) {
		if unlock != nil {
			unlock()
		}
		t.Fatalf("lockVectorIndexSynchronousPublicationAdmissionContext: expected DeadlineExceeded, got %v", err)
	}

	// 3. Buffered flush retry loop
	ctx3, cancel3 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel3()
	if err := col.flushBufferedWritesWithRawPublishStateAndCoverageContext(ctx3, false, false, false, false); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("flushBufferedWritesWithRawPublishStateAndCoverageContext: expected DeadlineExceeded, got %v", err)
	}

	// Release worker and confirm CheckpointContext succeeds cleanly.
	domain.finishIndexedAsyncFlush(nil)
	finished = true
	if err := d.CheckpointContext(context.Background()); err != nil {
		t.Fatalf("CheckpointContext after worker completion: %v", err)
	}
}

func TestCheckpointContextCancelsWhileMutationMuHeld(t *testing.T) {
	for _, tc := range []struct {
		name       string
		commandWAL bool
	}{
		{name: "no_wal", commandWAL: false},
		{name: "command_wal", commandWAL: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if tc.commandWAL {
				if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
					RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
				}); err != nil {
					t.Fatalf("SaveFormatConfig: %v", err)
				}
			}
			openOpts := backenddb.Options{Dir: dir}
			if !tc.commandWAL {
				openOpts.Durability = backenddb.DurabilityWALOffRelaxed
			}
			d, err := backenddb.Open(openOpts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = d.Close() }()

			mgr := NewCollectionManager(d)
			meta := CollectionMeta{
				Name: "mutation_mu_ctx",
			}
			if _, err := mgr.CreateCollection(&meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection(meta.Name)
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			if _, err := col.InsertBatch([][]byte{[]byte("k1")}, [][]byte{[]byte(`{"v":1}`)}); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}
			domain := col.writeDomain
			if !tc.commandWAL {
				domain.mu.RLock()
				pending := domain.count != 0 || hasBufferedNoIndexTableWritesLocked(domain) || hasBufferedIndexedPendingWrites(domain)
				domain.mu.RUnlock()
				if !pending {
					t.Fatal("fixture did not leave buffered writes pending in no_wal mode")
				}
			} else {
				// Ensure coordinator ownership points at domain so the
				// command-WAL barrier enters lockCommandWALPublishCoordinatorContext
				// -> flushCollectionWriteDomainContext.
				domain.commandWALCoordinatorForDomain(d)
				domain.mu.Lock()
				domain.reserveCommandWALCoordinatorOwnerLocked()
				domain.mu.Unlock()
			}

			unlock := lockCollectionDomainMutation(domain)
			released := false
			defer func() {
				if !released {
					unlock.Unlock()
				}
			}()

			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- d.CheckpointContext(ctx) }()
			select {
			case err := <-done:
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("expected DeadlineExceeded while mutationMu held, got %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("CheckpointContext blocked on mutationMu after context deadline")
			}

			unlock.Unlock()
			released = true
			if err := d.CheckpointContext(context.Background()); err != nil {
				t.Fatalf("CheckpointContext after releasing mutationMu: %v", err)
			}
			doc, err := col.Get([]byte("k1"))
			if err != nil || len(doc) == 0 {
				t.Fatalf("expected buffered doc persisted after checkpoint, got doc=%q err=%v", doc, err)
			}
		})
	}
}

func TestCheckpointContextCancelsWhileDomainMuHeld(t *testing.T) {
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	meta := CollectionMeta{Name: "domain_mu_ctx"}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	col.writeDomain.mu.Lock()
	unlocked := false
	defer func() {
		if !unlocked {
			col.writeDomain.mu.Unlock()
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- d.CheckpointContext(ctx) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded while domain.mu held, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("CheckpointContext blocked on domain.mu after context deadline")
	}

	col.writeDomain.mu.Unlock()
	unlocked = true
	if err := d.CheckpointContext(context.Background()); err != nil {
		t.Fatalf("CheckpointContext after releasing domain.mu: %v", err)
	}
}

func TestColumnarBufferSingleAtomicWorkIndicatorSurvivesRequeue(t *testing.T) {
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	meta := CollectionMeta{
		Name: "col_requeue_atomic",
		Options: CollectionOptions{
			ColumnStore: &ColumnStoreConfig{
				Enabled: true,
				Columns: []ColumnStoreColumn{
					{Name: "content", Path: "content", ValueType: ColumnStoreValueString},
				},
				L0Buffer: &TypedColumnL0BufferConfig{
					Enabled:         true,
					WriteBufferRows: 100,
				},
			},
		},
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	if _, err := col.InsertBatchColumnarBuffered(
		[][]byte{[]byte("r1"), []byte("r2")},
		[][]byte{[]byte(`{"content":"a"}`), []byte(`{"content":"b"}`)},
	); err != nil {
		t.Fatalf("InsertBatchColumnarBuffered: %v", err)
	}
	state := getTypedColumnL0BufferState(col, false)
	if state == nil {
		t.Fatal("expected non-nil typedColumnL0BufferState")
	}
	if got := state.uncommittedRows.Load(); got != 2 {
		t.Fatalf("uncommittedRows=%d want 2", got)
	}

	transientErr := errors.New("transient columnar flush failure")
	var hookSawCount atomic.Int64
	restoreHook := setTypedColumnL0BufferBeforeFlushTestHook(func() error {
		hookSawCount.Store(state.uncommittedRows.Load())
		time.Sleep(5 * time.Millisecond)
		return transientErr
	})
	defer restoreHook()

	var stopObserver atomic.Bool
	var sawZero atomic.Bool
	observerDone := make(chan struct{})
	go func() {
		defer close(observerDone)
		for !stopObserver.Load() {
			if !state.hasUncommittedWork() || state.uncommittedRows.Load() < 2 {
				sawZero.Store(true)
			}
		}
	}()

	// Exercise both FlushColumnarBuffer and flushColumnarBufferWithContext
	// failing transiently and requeuing batches.
	for i := 0; i < 3; i++ {
		if _, err := col.FlushColumnarBuffer(); !errors.Is(err, transientErr) {
			stopObserver.Store(true)
			<-observerDone
			t.Fatalf("FlushColumnarBuffer iter %d: expected transientErr, got %v", i, err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err := col.flushColumnarBufferWithContext(ctx)
		cancel()
		if !errors.Is(err, transientErr) {
			stopObserver.Store(true)
			<-observerDone
			t.Fatalf("flushColumnarBufferWithContext iter %d: expected transientErr, got %v", i, err)
		}
	}

	stopObserver.Store(true)
	<-observerDone

	if hookSawCount.Load() != 2 {
		t.Fatalf("hook observed uncommittedRows=%d want 2", hookSawCount.Load())
	}
	if sawZero.Load() {
		t.Fatal("observer saw uncommittedRows < 2 or !hasUncommittedWork() while rows remained uncommitted/requeued")
	}
	if !state.hasUncommittedWork() || state.uncommittedRows.Load() != 2 {
		t.Fatalf("after requeue: hasUncommittedWork=%v uncommittedRows=%d want true, 2", state.hasUncommittedWork(), state.uncommittedRows.Load())
	}

	// Clear transient fault and verify flush commits both rows and clears counter.
	restoreHook()
	stats, err := col.flushColumnarBufferWithContext(context.Background())
	if err != nil {
		t.Fatalf("flushColumnarBufferWithContext after clearing fault: %v", err)
	}
	if stats.FlushedRows != 2 {
		t.Fatalf("FlushedRows=%d want 2", stats.FlushedRows)
	}
	if state.hasUncommittedWork() || state.uncommittedRows.Load() != 0 {
		t.Fatalf("after commit: hasUncommittedWork=%v uncommittedRows=%d want false, 0", state.hasUncommittedWork(), state.uncommittedRows.Load())
	}
	for _, id := range [][]byte{[]byte("r1"), []byte("r2")} {
		doc, err := col.Get(id)
		if err != nil || len(doc) == 0 {
			t.Fatalf("expected committed row %q, got doc=%q err=%v", id, doc, err)
		}
	}
}

func TestCheckpointContextCancelsWhenColumnarStateMuHeld(t *testing.T) {
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	meta := CollectionMeta{
		Name: "col_barrier_smu_ctx",
		Options: CollectionOptions{
			ColumnStore: &ColumnStoreConfig{
				Enabled: true,
				Columns: []ColumnStoreColumn{
					{Name: "content", Path: "content", ValueType: ColumnStoreValueString},
				},
			},
		},
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	state := getTypedColumnL0BufferState(col, true)
	if state == nil {
		t.Fatal("expected non-nil typedColumnL0BufferState")
	}
	state.uncommittedRows.Store(1)
	defer state.uncommittedRows.Store(0)

	state.mu.Lock()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- d.CheckpointContext(ctx) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			state.mu.Unlock()
			t.Fatalf("expected DeadlineExceeded while columnar s.mu held, got %v", err)
		}
	case <-time.After(2 * time.Second):
		state.mu.Unlock()
		t.Fatal("CheckpointContext blocked on columnar s.mu after context deadline")
	}
	state.mu.Unlock()
}

func TestCheckpointContextCancelsDrainCleanupAndResumesDeferredAsyncFlush(t *testing.T) {
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	meta := CollectionMeta{
		Name: "deferred_async_resume_ctx",
		Options: CollectionOptions{
			BufferedIndexedWrites:     true,
			BufferedIndexedAsyncFlush: true,
		},
		Indexes: []IndexDefinition{
			{Name: "name", Field: "name", ValueType: IndexValueString},
		},
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("u1")}, [][]byte{[]byte(`{"name":"ada"}`)}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	domain := col.writeDomain
	domain.mu.Lock()
	rotateIndexedMutableToFlushUnitForAsyncLocked(domain)
	domain.indexedAsyncFlushDeferred = true
	// Keep domain.mu held across CheckpointContext cancellation so deferred
	// drain cleanup cannot acquire domain.mu synchronously and must hand off
	// recovery to a background goroutine without blocking CheckpointContext.
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- d.CheckpointContext(ctx) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			domain.mu.Unlock()
			t.Fatalf("expected DeadlineExceeded while domain.mu held, got %v", err)
		}
	case <-time.After(2 * time.Second):
		domain.mu.Unlock()
		t.Fatal("CheckpointContext blocked during cancelled drain cleanup while domain.mu held")
	}
	domain.mu.Unlock()

	// Once domain.mu is released, the handed-off recovery goroutine must start
	// the deferred async flush so queued writes are never stranded.
	deadline := time.Now().Add(5 * time.Second)
	for {
		domain.waitIndexedAsyncFlush()
		domain.mu.RLock()
		remaining := domain.count
		deferred := domain.indexedAsyncFlushDeferred
		domain.mu.RUnlock()
		if remaining == 0 && !deferred {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("deferred async flush stayed stranded after domain.mu release: remaining=%d deferred=%v", remaining, deferred)
		}
		time.Sleep(5 * time.Millisecond)
	}
	doc, err := col.Get([]byte("u1"))
	if err != nil || len(doc) == 0 {
		t.Fatalf("expected deferred doc flushed and readable, got doc=%q err=%v", doc, err)
	}
}

func TestChannelSelectWaitsCancelWithoutReacquiringMutex(t *testing.T) {
	// 1. waitIndexedPrepareFreezeLockedContext must cancel without reacquiring domain.mu.
	domain := &collectionWriteDomain{}
	domain.mu.Lock()
	domain.beginIndexedPrepareFreezeLocked()
	entered := make(chan struct{})
	done := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	go func() {
		domain.mu.Lock()
		close(entered)
		_, err := domain.waitIndexedPrepareFreezeLockedContext(ctx)
		done <- err
	}()
	// Release domain.mu so goroutine enters waitIndexedPrepareFreezeLockedContext,
	// then reacquire and hold domain.mu across ctx cancellation.
	domain.mu.Unlock()
	<-entered
	// Wait until waitIndexedPrepareFreezeLockedContext drops domain.mu and parks on indexedPrepareCh.
	deadline := time.Now().Add(2 * time.Second)
	for {
		domain.mu.Lock()
		ch := domain.indexedPrepareCh
		if ch != nil {
			// Keep domain.mu HELD across ctx expiration!
			break
		}
		domain.mu.Unlock()
		if time.Now().After(deadline) {
			t.Fatal("waitIndexedPrepareFreezeLockedContext did not park on indexedPrepareCh")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			domain.finishIndexedPrepareFreezeLocked()
			domain.mu.Unlock()
			t.Fatalf("waitIndexedPrepareFreezeLockedContext: expected DeadlineExceeded, got %v", err)
		}
	case <-time.After(2 * time.Second):
		domain.finishIndexedPrepareFreezeLocked()
		domain.mu.Unlock()
		t.Fatal("waitIndexedPrepareFreezeLockedContext blocked trying to reacquire domain.mu on cancel")
	}
	domain.finishIndexedPrepareFreezeLocked()
	domain.mu.Unlock()

	// 2. waitForCommandWALStageReservationLockedContext must cancel without reacquiring coord.mu.
	coord := newCollectionCommandWALCoordinator()
	coord.owner = domain
	domain.commandWALStageReservations.Store(1)
	defer domain.commandWALStageReservations.Store(0)

	ctx2, cancel2 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel2()
	done2 := make(chan error, 1)
	go func() {
		coord.mu.Lock()
		done2 <- coord.waitForCommandWALStageReservationLockedContext(ctx2, domain)
	}()
	deadline = time.Now().Add(2 * time.Second)
	for {
		coord.mu.Lock()
		if coord.stageCh != nil {
			// Keep coord.mu HELD across ctx2 expiration!
			break
		}
		coord.mu.Unlock()
		if time.Now().After(deadline) {
			t.Fatal("waitForCommandWALStageReservationLockedContext did not park on stageCh")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case err := <-done2:
		if !errors.Is(err, context.DeadlineExceeded) {
			coord.mu.Unlock()
			t.Fatalf("waitForCommandWALStageReservationLockedContext: expected DeadlineExceeded, got %v", err)
		}
	case <-time.After(2 * time.Second):
		coord.mu.Unlock()
		t.Fatal("waitForCommandWALStageReservationLockedContext blocked trying to reacquire coord.mu on cancel")
	}
	coord.mu.Unlock()
}

func TestHasPendingCheckpointWritesNonBlockingOnIndexedAsyncMu(t *testing.T) {
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	meta := CollectionMeta{Name: "nonblocking_async_mu"}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	col.writeDomain.indexedAsyncMu.Lock()
	defer col.writeDomain.indexedAsyncMu.Unlock()

	if !mgr.hasPendingCheckpointWrites() {
		t.Fatal("expected hasPendingCheckpointWrites to return true immediately when indexedAsyncMu is contended")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- d.CheckpointContext(ctx) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded while indexedAsyncMu held, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("CheckpointContext blocked while indexedAsyncMu held")
	}
}

func TestCheckpointContextCancelsDuringIndexedCommandWALPublishAndPreservesWrites(t *testing.T) {
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityWALOnRelaxed,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	meta := CollectionMeta{
		Name: "indexed_cwal_publish_ctx",
		Options: CollectionOptions{
			BufferedIndexedWrites:            true,
			DisableBufferedIndexedAsyncFlush: true,
		},
		Indexes: []IndexDefinition{
			{Name: "name", Field: "name", ValueType: IndexValueString},
		},
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("u1")}, [][]byte{[]byte(`{"name":"ada"}`)}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	domain := col.writeDomain
	domain.mu.RLock()
	pendingBefore := domain.count
	domain.mu.RUnlock()
	if pendingBefore == 0 {
		t.Fatal("fixture did not leave buffered indexed writes pending")
	}

	// Subcase 1: holding the flush publish coordinator mutex cancels promptly
	// before publication starts and preserves buffered writes.
	coord := domain.commandWALCoordinatorForDomain(d)
	if coord == nil {
		t.Fatal("expected command-WAL coordinator")
	}
	coord.mu.Lock()
	ctx1, cancel1 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel1()
	done1 := make(chan error, 1)
	go func() {
		domain.mu.Lock()
		defer domain.mu.Unlock()
		_, err := col.flushBufferedIndexedOnceLockedWithRawPublishStateContext(ctx1, domain, false, nil)
		done1 <- err
	}()
	select {
	case err := <-done1:
		if !errors.Is(err, context.DeadlineExceeded) {
			coord.mu.Unlock()
			t.Fatalf("expected DeadlineExceeded while flush coordinator mutex held, got %v", err)
		}
	case <-time.After(2 * time.Second):
		coord.mu.Unlock()
		t.Fatal("indexed command-WAL flush blocked on coordinator mutex after deadline")
	}
	coord.mu.Unlock()

	domain.mu.RLock()
	stillPending := domain.count
	domain.mu.RUnlock()
	if stillPending == 0 {
		t.Fatal("buffered indexed writes were lost after coordinator-lock cancellation")
	}

	// Subcase 2: cancelling right before indexed command-WAL backend publish
	// aborts CheckpointContext cleanly and leaves buffered writes intact for retry.
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	hookFn := func() { cancel2() }
	prevHook := flushBufferedIndexedBeforePublishTestHook.Swap(&hookFn)
	defer flushBufferedIndexedBeforePublishTestHook.Store(prevHook)

	if err := d.CheckpointContext(ctx2); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled before indexed command-WAL publish, got %v", err)
	}
	flushBufferedIndexedBeforePublishTestHook.Store(prevHook)

	domain.mu.RLock()
	stillPendingAfterCancel := domain.count
	domain.mu.RUnlock()
	if stillPendingAfterCancel == 0 {
		t.Fatal("buffered indexed writes were lost after pre-publish cancellation")
	}

	// Subsequent CheckpointContext succeeds and persists the buffered writes.
	if err := d.CheckpointContext(context.Background()); err != nil {
		t.Fatalf("CheckpointContext retry: %v", err)
	}
	domain.mu.RLock()
	remaining := domain.count
	domain.mu.RUnlock()
	if remaining != 0 {
		t.Fatalf("expected buffered indexed writes drained after retry, got count=%d", remaining)
	}
	doc, err := col.Get([]byte("u1"))
	if err != nil || len(doc) == 0 {
		t.Fatalf("expected buffered indexed doc persisted after retry, got doc=%q err=%v", doc, err)
	}
}

func TestColumnarBufferDrainCancelsBeforeDirectPublishAndPreservesUncommittedRows(t *testing.T) {
	for _, tc := range []struct {
		name    string
		indexed bool
	}{
		{name: "no_index", indexed: false},
		{name: "indexed", indexed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
				RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
			}); err != nil {
				t.Fatalf("SaveFormatConfig: %v", err)
			}
			d, err := backenddb.Open(backenddb.Options{Dir: dir})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = d.Close() }()

			mgr := NewCollectionManager(d)
			meta := CollectionMeta{
				Name: "col_direct_publish_ctx_" + tc.name,
				Options: CollectionOptions{
					ColumnStore: &ColumnStoreConfig{
						Enabled: true,
						Columns: []ColumnStoreColumn{
							{Name: "content", Path: "content", ValueType: ColumnStoreValueString},
						},
						L0Buffer: &TypedColumnL0BufferConfig{
							Enabled:         true,
							WriteBufferRows: 100,
						},
					},
				},
			}
			if tc.indexed {
				meta.Options.ColumnStore.RetainedPayload = ColumnRetainedPayloadFull
				meta.Indexes = []IndexDefinition{
					{Name: "content_idx", Field: "content", ValueType: IndexValueString},
				}
			}
			if _, err := mgr.CreateCollection(&meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection(meta.Name)
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			if _, err := col.InsertBatchColumnarBuffered(
				[][]byte{[]byte("c1"), []byte("c2")},
				[][]byte{[]byte(`{"content":"alpha"}`), []byte(`{"content":"beta"}`)},
			); err != nil {
				t.Fatalf("InsertBatchColumnarBuffered: %v", err)
			}
			state := getTypedColumnL0BufferState(col, false)
			if state == nil || state.uncommittedRows.Load() != 2 {
				t.Fatalf("expected 2 uncommitted columnar rows before drain, state=%v", state)
			}

			// Hold raw command-WAL publish lock to simulate publication contention
			// blocking the direct column-store publish inside flushColumnarBufferWithContext.
			unlockRaw := d.LockCommandWALPublish()
			released := false
			defer func() {
				if !released {
					unlockRaw()
				}
			}()

			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, err := col.flushColumnarBufferWithContext(ctx)
				done <- err
			}()
			select {
			case err := <-done:
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("expected DeadlineExceeded during contended direct columnar publish, got %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("flushColumnarBufferWithContext blocked on direct column-store publish after deadline")
			}

			// Uncommitted columnar rows must remain intact and available for retry.
			if !state.hasUncommittedWork() || state.uncommittedRows.Load() != 2 {
				t.Fatalf("expected 2 uncommitted rows preserved after cancellation, hasWork=%v count=%d", state.hasUncommittedWork(), state.uncommittedRows.Load())
			}

			unlockRaw()
			released = true

			// Retry via CheckpointContext persists both rows and drains uncommittedRows.
			if err := d.CheckpointContext(context.Background()); err != nil {
				t.Fatalf("CheckpointContext retry after releasing raw publish lock: %v", err)
			}
			if state.hasUncommittedWork() || state.uncommittedRows.Load() != 0 {
				t.Fatalf("expected 0 uncommitted rows after checkpoint retry, hasWork=%v count=%d", state.hasUncommittedWork(), state.uncommittedRows.Load())
			}
			for _, id := range [][]byte{[]byte("c1"), []byte("c2")} {
				doc, err := col.Get(id)
				if err != nil || len(doc) == 0 {
					t.Fatalf("expected row %q persisted after retry, got doc=%q err=%v", id, doc, err)
				}
			}
		})
	}
}

func TestDeferredIndexedAsyncFlushResumesAfterExitingWorkerClearsRunFlag(t *testing.T) {
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	meta := CollectionMeta{
		Name: "deferred_exiting_worker_race",
		Options: CollectionOptions{
			BufferedIndexedWrites:     true,
			BufferedIndexedAsyncFlush: true,
		},
		Indexes: []IndexDefinition{
			{Name: "name", Field: "name", ValueType: IndexValueString},
		},
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("u1")}, [][]byte{[]byte(`{"name":"ada"}`)}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	domain := col.writeDomain
	// Simulate an exiting worker that still has indexedAsyncRun=true while a
	// sync drain release attempts to resume deferred units.
	if !domain.beginIndexedAsyncFlush() {
		t.Fatal("expected beginIndexedAsyncFlush to succeed")
	}
	domain.mu.Lock()
	rotateIndexedMutableToFlushUnitForAsyncLocked(domain)
	domain.indexedAsyncFlushDeferred = true
	domain.mu.Unlock()

	// Drain release runs while indexedAsyncRun is still true: deferred flag
	// must be preserved rather than dropped when scheduling fails.
	col.startDeferredIndexedAsyncFlush()
	domain.mu.RLock()
	stillDeferred := domain.indexedAsyncFlushDeferred
	domain.mu.RUnlock()
	if !stillDeferred {
		domain.finishIndexedAsyncFlush(nil)
		t.Fatal("indexedAsyncFlushDeferred was lost when resume raced exiting worker")
	}

	// Worker clears indexedAsyncRun and runs the worker-exit resume check.
	domain.finishIndexedAsyncFlush(nil)
	collectionForWriteDomainPublication(d, domain).startDeferredIndexedAsyncFlush()

	deadline := time.Now().Add(5 * time.Second)
	for {
		domain.waitIndexedAsyncFlush()
		domain.mu.RLock()
		remaining := domain.count
		deferred := domain.indexedAsyncFlushDeferred
		domain.mu.RUnlock()
		if remaining == 0 && !deferred {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("queued flush units stayed stranded after worker exit: remaining=%d deferred=%v", remaining, deferred)
		}
		time.Sleep(5 * time.Millisecond)
	}
	doc, err := col.Get([]byte("u1"))
	if err != nil || len(doc) == 0 {
		t.Fatalf("expected deferred doc flushed after worker exit, got doc=%q err=%v", doc, err)
	}
}

func TestCanceledColumnarDrainRequeuesWithoutBlockingOnStateMu(t *testing.T) {
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	meta := CollectionMeta{
		Name: "col_requeue_no_smu",
		Options: CollectionOptions{
			ColumnStore: &ColumnStoreConfig{
				Enabled: true,
				Columns: []ColumnStoreColumn{
					{Name: "content", Path: "content", ValueType: ColumnStoreValueString},
				},
				L0Buffer: &TypedColumnL0BufferConfig{
					Enabled:         true,
					WriteBufferRows: 100,
				},
			},
		},
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatchColumnarBuffered(
		[][]byte{[]byte("r1"), []byte("r2")},
		[][]byte{[]byte(`{"content":"one"}`), []byte(`{"content":"two"}`)},
	); err != nil {
		t.Fatalf("InsertBatchColumnarBuffered: %v", err)
	}
	state := getTypedColumnL0BufferState(col, false)
	if state == nil {
		t.Fatal("expected non-nil typedColumnL0BufferState")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var stateMuLocked atomic.Bool
	restoreHook := setTypedColumnL0BufferBeforeFlushTestHook(func() error {
		// Hold state.mu while returning cancellation so requeueColumnarBatches
		// would deadlock if it tried to acquire state.mu.
		state.mu.Lock()
		stateMuLocked.Store(true)
		cancel()
		return context.Canceled
	})
	defer func() {
		restoreHook()
		if stateMuLocked.Swap(false) {
			state.mu.Unlock()
		}
	}()

	done := make(chan error, 1)
	go func() {
		_, err := col.flushColumnarBufferStateWithContext(ctx, state)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled columnar drain blocked on state.mu during requeue")
	}
	if !stateMuLocked.Load() {
		t.Fatal("expected hook to hold state.mu across requeue")
	}
	if !state.hasUncommittedWork() || state.uncommittedRows.Load() != 2 || state.retryRowsAtomic.Load() != 2 {
		t.Fatalf("expected 2 preserved retry rows, hasWork=%v uncommitted=%d retry=%d",
			state.hasUncommittedWork(), state.uncommittedRows.Load(), state.retryRowsAtomic.Load())
	}

	// Release state.mu, clear hook, and confirm next flush commits those exact batches.
	restoreHook()
	if stateMuLocked.Swap(false) {
		state.mu.Unlock()
	}
	stats, err := col.flushColumnarBufferWithContext(context.Background())
	if err != nil {
		t.Fatalf("flushColumnarBufferWithContext after requeue: %v", err)
	}
	if stats.FlushedRows != 2 {
		t.Fatalf("FlushedRows=%d want 2", stats.FlushedRows)
	}
	if state.hasUncommittedWork() || state.uncommittedRows.Load() != 0 || state.retryRowsAtomic.Load() != 0 {
		t.Fatalf("expected empty buffer after commit, hasWork=%v uncommitted=%d retry=%d",
			state.hasUncommittedWork(), state.uncommittedRows.Load(), state.retryRowsAtomic.Load())
	}
	for _, id := range [][]byte{[]byte("r1"), []byte("r2")} {
		doc, err := col.Get(id)
		if err != nil || len(doc) == 0 {
			t.Fatalf("expected committed row %q, got doc=%q err=%v", id, doc, err)
		}
	}
}

func TestFlushAllContextPreservesAccumulatedErrorOnCancellation(t *testing.T) {
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	metaA := CollectionMeta{Name: "flush_all_preserve_err_a"}
	if _, err := mgr.CreateCollection(&metaA); err != nil {
		t.Fatalf("CreateCollection(a): %v", err)
	}
	colA, err := mgr.OpenCollection(metaA.Name)
	if err != nil {
		t.Fatalf("OpenCollection(a): %v", err)
	}
	// Create a second collection on a separate manager so its domain is not in
	// mgr.domains, then register its handle in mgr.collections so the domains
	// loop deterministically records priorErr before the collections loop hits
	// the contended partitionLiveMu on colB.
	otherMgr := NewCollectionManager(d)
	metaB := CollectionMeta{Name: "flush_all_preserve_err_b"}
	if _, err := otherMgr.CreateCollection(&metaB); err != nil {
		t.Fatalf("CreateCollection(b): %v", err)
	}
	colB, err := otherMgr.OpenCollection(metaB.Name)
	if err != nil {
		t.Fatalf("OpenCollection(b): %v", err)
	}

	priorErr := errors.New("prior domain flush failure")
	colA.writeDomain.indexedAsyncMu.Lock()
	colA.writeDomain.indexedAsyncErr = priorErr
	colA.writeDomain.indexedAsyncMu.Unlock()

	coordB := colB.collectionSchemaCoordinator()
	if coordB == nil {
		t.Fatal("expected non-nil schema coordinator")
	}
	mgr.collectionsMu.Lock()
	if mgr.collections == nil {
		mgr.collections = make(map[*Collection]struct{})
	}
	mgr.collections[colB] = struct{}{}
	mgr.collectionsMu.Unlock()
	defer func() {
		mgr.collectionsMu.Lock()
		delete(mgr.collections, colB)
		mgr.collectionsMu.Unlock()
	}()

	coordB.partitionLiveMu.Lock()
	defer coordB.partitionLiveMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- mgr.FlushAllContext(ctx) }()
	select {
	case err := <-done:
		if !errors.Is(err, priorErr) {
			t.Fatalf("FlushAllContext dropped prior error: got %v, want %v", err, priorErr)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("FlushAllContext missing DeadlineExceeded: got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("FlushAllContext blocked on partitionLiveMu after context deadline")
	}
}

func TestVectorAdmissionContextCancelsOnRegistryLocksAndReleasesAdmissionMu(t *testing.T) {
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	mgr := NewCollectionManager(d)
	meta := CollectionMeta{Name: "vec_admission_registry_ctx"}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	coord := col.collectionSchemaCoordinator()
	if coord == nil {
		t.Fatal("expected non-nil schema coordinator")
	}
	admissionMu := col.nativeVectorAdmissionMutex()

	// 1. Contended coord.partitionLiveMu must cancel promptly and release admissionMu.
	coord.partitionLiveMu.Lock()
	ctx1, cancel1 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel1()
	if unlock, err := col.lockVectorIndexPublicationAdmissionContext(ctx1); !errors.Is(err, context.DeadlineExceeded) {
		if unlock != nil {
			unlock()
		}
		coord.partitionLiveMu.Unlock()
		t.Fatalf("expected DeadlineExceeded on partitionLiveMu, got %v", err)
	}
	coord.partitionLiveMu.Unlock()
	if !admissionMu.TryLock() {
		t.Fatal("admissionMu leaked after partitionLiveMu cancellation")
	}
	admissionMu.Unlock()

	// 2. Contended domain.nativeVectorIndexesMu must cancel promptly and release admissionMu.
	col.writeDomain.nativeVectorIndexesMu.Lock()
	ctx2, cancel2 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel2()
	if unlock, err := col.lockVectorIndexPublicationAdmissionContext(ctx2); !errors.Is(err, context.DeadlineExceeded) {
		if unlock != nil {
			unlock()
		}
		col.writeDomain.nativeVectorIndexesMu.Unlock()
		t.Fatalf("expected DeadlineExceeded on nativeVectorIndexesMu, got %v", err)
	}
	col.writeDomain.nativeVectorIndexesMu.Unlock()
	if !admissionMu.TryLock() {
		t.Fatal("admissionMu leaked after nativeVectorIndexesMu cancellation")
	}
	admissionMu.Unlock()
}
