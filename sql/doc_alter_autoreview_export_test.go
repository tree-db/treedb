package sql

import (
	"context"

	"treedb.dev/collections"
)

// SetStageAndSwapBeforeBackupRenameHookForTest installs a test-only callback
// invoked inside commitActiveTxWithDDL immediately before SwapCollectionsIfTxFresh
// (after pre-flight validation and replacement staging have completed).
// It returns a restore function that clears the hook.
func SetStageAndSwapBeforeBackupRenameHookForTest(fn func(table string)) func() {
	stageAndSwapBeforeBackupRenameHook.mu.Lock()
	prev := stageAndSwapBeforeBackupRenameHook.fn
	stageAndSwapBeforeBackupRenameHook.fn = fn
	stageAndSwapBeforeBackupRenameHook.mu.Unlock()
	return func() {
		stageAndSwapBeforeBackupRenameHook.mu.Lock()
		stageAndSwapBeforeBackupRenameHook.fn = prev
		stageAndSwapBeforeBackupRenameHook.mu.Unlock()
	}
}

// SetSwapCollectionsAfterPublishErrHookForTest installs a test-only callback
// invoked immediately after SwapCollectionsIfTxFresh publishes the swap batch,
// allowing tests to inject post-publication accepted or ambiguous errors and
// verify catalog reconciliation.
func SetSwapCollectionsAfterPublishErrHookForTest(fn func(swaps []collections.CollectionSwapSpec) (collections.SwapCollectionsResult, error)) func() {
	swapCollectionsAfterPublishErrHook.mu.Lock()
	prev := swapCollectionsAfterPublishErrHook.fn
	swapCollectionsAfterPublishErrHook.fn = fn
	swapCollectionsAfterPublishErrHook.mu.Unlock()
	return func() {
		swapCollectionsAfterPublishErrHook.mu.Lock()
		swapCollectionsAfterPublishErrHook.fn = prev
		swapCollectionsAfterPublishErrHook.mu.Unlock()
	}
}

// SetPhase4CommitHookForTest installs a test-only callback replacing Phase 4
// tx.Commit(ctx) inside commitActiveTxWithDDL so tests can verify handling of
// CommitPublicationAccepted and ErrCommitAmbiguous outcomes.
func SetPhase4CommitHookForTest(fn func(ctx context.Context, tx *collections.Transaction) error) func() {
	phase4CommitHook.mu.Lock()
	prev := phase4CommitHook.fn
	phase4CommitHook.fn = fn
	phase4CommitHook.mu.Unlock()
	return func() {
		phase4CommitHook.mu.Lock()
		phase4CommitHook.fn = prev
		phase4CommitHook.mu.Unlock()
	}
}
