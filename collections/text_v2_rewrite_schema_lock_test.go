package collections

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
)

func TestTextV2RewriteDoesNotBlockConcurrentUpdateContextDuringPlan(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
	opts.IndexOuterLeavesInValueLog = true
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, closeDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	t.Cleanup(func() {
		_ = closeDB()
	})

	mgr, _ := newTextV2CommandWALManager5829(t, d)
	meta := &CollectionMeta{
		Name: "docs",
		TextIndexes: []TextIndexDefinition{{
			Name:    "lexical",
			Version: TextIndexVersionV2,
			Fields:  []TextIndexField{{Field: "body"}},
		}},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	ids := make([][]byte, 24)
	docs := make([][]byte, 24)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("doc-%04d", i))
		docs[i] = []byte(fmt.Sprintf(`{"body":"alpha beta token%d"}`, i%4))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	enteredPlan := make(chan struct{})
	releasePlan := make(chan struct{})
	var closeOnce sync.Once
	restore := setTextV2RewriteDuringPlanTestHook(func() error {
		closeOnce.Do(func() { close(enteredPlan) })
		<-releasePlan
		return nil
	})
	defer restore()

	rewriteDone := make(chan error, 1)
	go func() {
		_, err := col.RewriteTextIndex("lexical", TextIndexRewriteOptions{Force: true})
		rewriteDone <- err
	}()

	select {
	case <-enteredPlan:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for text_v2 rewrite to enter plan phase")
	}

	// schemaMu must NOT be held across planning.
	coord := col.collectionSchemaCoordinator()
	if !coord.schemaMu.TryRLock() {
		close(releasePlan)
		t.Fatal("coord.schemaMu write lock is still held during text_v2 rewrite planning")
	}
	coord.schemaMu.RUnlock()

	// Concurrent UpdateContext must complete promptly while rewrite planning is blocked.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, _, err := col.UpdateContext(ctx, ids[0], func([]byte) ([]byte, bool, error) {
		return []byte(`{"body":"alpha beta updated"}`), true, nil
	}); err != nil {
		close(releasePlan)
		t.Fatalf("UpdateContext blocked or failed during text_v2 rewrite planning: %v", err)
	}

	close(releasePlan)
	select {
	case err := <-rewriteDone:
		if err != nil {
			// Concurrent update legitimately invalidated the rewrite's base roots.
			if !isRetriableCollectionMutationError(err) {
				t.Fatalf("RewriteTextIndex unexpected error: %v", err)
			}
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for text_v2 rewrite to finish")
	}
}

func TestTextV2RewriteConcurrentDropTextIndexFailsClosed(t *testing.T) {
	d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	t.Cleanup(func() {
		_ = d.Close()
	})

	mgr := NewCollectionManager(d)
	t.Cleanup(func() { _ = mgr.Close() })
	meta := &CollectionMeta{
		Name: "docs",
		TextIndexes: []TextIndexDefinition{{
			Name:    "lexical",
			Version: TextIndexVersionV2,
			Fields:  []TextIndexField{{Field: "body"}},
		}},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	ids := make([][]byte, 16)
	docs := make([][]byte, 16)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("doc-%04d", i))
		docs[i] = []byte(fmt.Sprintf(`{"body":"alpha beta gamma%d"}`, i%4))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	enteredPlan := make(chan struct{})
	releasePlan := make(chan struct{})
	var closeOnce sync.Once
	restore := setTextV2RewriteDuringPlanTestHook(func() error {
		closeOnce.Do(func() { close(enteredPlan) })
		<-releasePlan
		return nil
	})
	defer restore()

	rewriteDone := make(chan error, 1)
	go func() {
		_, err := col.RewriteTextIndex("lexical", TextIndexRewriteOptions{Force: true})
		rewriteDone <- err
	}()

	select {
	case <-enteredPlan:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for text_v2 rewrite to enter plan phase")
	}

	dropDone := make(chan error, 1)
	go func() {
		_, err := col.DropTextIndex("lexical")
		dropDone <- err
	}()
	select {
	case err := <-dropDone:
		if err != nil {
			close(releasePlan)
			<-rewriteDone
			t.Fatalf("DropTextIndex during rewrite plan: %v", err)
		}
	case <-time.After(10 * time.Second):
		close(releasePlan)
		<-rewriteDone
		<-dropDone
		t.Fatal("DropTextIndex blocked on coord.schemaMu during text_v2 rewrite planning")
	}
	close(releasePlan)

	select {
	case err := <-rewriteDone:
		if err == nil {
			t.Fatal("expected RewriteTextIndex to fail closed after concurrent DropTextIndex")
		}
		if !errors.Is(err, ErrIndexNotFound) && !strings.Contains(err.Error(), "concurrent schema modification") && !isRetriableCollectionMutationError(err) {
			t.Fatalf("RewriteTextIndex error=%v, want ErrIndexNotFound, concurrent schema modification, or retriable concurrent error", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for text_v2 rewrite to exit")
	}

	if _, ok := findTextIndex(col.currentMeta().TextIndexes, "lexical"); ok {
		t.Fatal("dropped text index 'lexical' reappeared after concurrent rewrite")
	}
}
