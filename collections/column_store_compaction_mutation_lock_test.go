package collections

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestColumnStoreCompact_ReleasesMutationLockDuringPrepare(t *testing.T) {
	batches := [][]columnPhysicalJSONBenchParityEventP0{typedColumnQ2SortedBatchA1950()}
	_, _, col, closeFn := openTypedColumnLatestVisibleFixture1953(t, typedColumnQ2ClickHouseSortKey1950(), batches)
	defer closeFn()

	// Create a mutation part so ColumnStoreCompact enters the full compaction path.
	updated := batches[0][0]
	updated.TimeUS++
	updateTypedColumnEvent1953(t, col, updated)

	inPrepare := make(chan struct{})
	releasePrepare := make(chan struct{})
	restoreHook := setColumnStoreCompactionAfterPrepareTestHook(func(ColumnPublishPreparedAssets) error {
		close(inPrepare)
		<-releasePrepare
		return nil
	})
	defer restoreHook()

	compactDone := make(chan error, 1)
	go func() {
		_, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{})
		compactDone <- err
	}()

	select {
	case <-inPrepare:
	case err := <-compactDone:
		t.Fatalf("compaction exited before prepare hook: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for compaction prepare hook")
	}

	// While compaction is paused inside prepare, a foreground Update must not
	// block on domain.mutationMu.
	updateDone := make(chan error, 1)
	go func() {
		ev := batches[0][0]
		ev.TimeUS += 2
		_, _, err := col.Update([]byte(ev.ID), func([]byte) ([]byte, bool, error) {
			return typedColumnEventDocument1953(ev), true, nil
		})
		updateDone <- err
	}()

	select {
	case err := <-updateDone:
		if err != nil {
			close(releasePrepare)
			t.Fatalf("concurrent Update failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		close(releasePrepare)
		t.Fatal("concurrent Update blocked while ColumnStoreCompact was in prepare phase (domain.mutationMu held)")
	}

	close(releasePrepare)
	select {
	case err := <-compactDone:
		if err == nil {
			t.Fatal("expected ColumnStoreCompact to detect concurrent mutation at preflight")
		}
		if !errors.Is(err, ErrConcurrentMutation) {
			t.Fatalf("expected ErrConcurrentMutation, got: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for compaction to exit")
	}

	// Subsequent compaction with no concurrent writer must succeed cleanly.
	restoreHook()
	stats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{})
	if err != nil {
		t.Fatalf("post-conflict ColumnStoreCompact failed: %v", err)
	}
	if !stats.Compacted {
		t.Fatalf("expected post-conflict compaction to compact, stats=%+v", stats)
	}
}

func TestColumnAssetRewrite_ReleasesMutationLockDuringCopy(t *testing.T) {
	requireStandaloneColumnProductionAuthorityTest(t)
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	col := openColumnStoreCollectionM10B(t, d, mgr)

	if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	candidate := writeColumnAssetReachabilityCandidateM15A(t, d, col, 3, 99)

	inCopy := make(chan struct{})
	releaseCopy := make(chan struct{})
	rewriteDone := make(chan error, 1)
	go func() {
		_, err := col.columnAssetRewriteWithOptions(context.Background(), columnAssetRewriteOptions{
			ColumnAssetRewriteOptions: ColumnAssetRewriteOptions{
				CandidateRefs: []ColumnAssetRef{candidate},
			},
			afterCopyHookForTest: func() error {
				close(inCopy)
				<-releaseCopy
				return nil
			},
		})
		rewriteDone <- err
	}()

	select {
	case <-inCopy:
	case err := <-rewriteDone:
		t.Fatalf("columnAssetRewrite exited before afterCopyHookForTest: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for columnAssetRewrite copy hook")
	}

	insertDone := make(chan error, 1)
	go func() {
		_, err := col.Insert([]byte("concurrent-during-rewrite"), []byte(`{"time_us":2,"kind":"like","did":"d2"}`))
		insertDone <- err
	}()

	select {
	case err := <-insertDone:
		if err != nil {
			close(releaseCopy)
			t.Fatalf("concurrent Insert during columnAssetRewrite failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		close(releaseCopy)
		t.Fatal("concurrent Insert blocked while columnAssetRewrite was copying (domain.mutationMu held)")
	}

	close(releaseCopy)
	select {
	case err := <-rewriteDone:
		if err == nil {
			t.Fatal("expected columnAssetRewrite to fail closed on concurrent mutation")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for columnAssetRewrite to finish")
	}
}
