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
