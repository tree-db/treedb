package sql

import (
	"context"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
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

// TestExtractExistingDocFieldForAlter_DottedPathParity verifies PRRT_kwDOWSOVKs7Kc1Lv
// and PRRT_kwDOWSOVKs7KdVUx: JSON lookup and backfill use identical dot-separated
// path semantics and reject ambiguous duplicate JSON keys along the altered path.
func TestExtractExistingDocFieldForAlter_DottedPathParity(t *testing.T) {
	existingDoc := []byte(`{"id":1,"a":{"b":7}}`)
	val, exists, _, err := extractExistingDocFieldForAlter(collections.DocumentFormatJSON, nil, existingDoc, "a.b", false)
	if err != nil {
		t.Fatalf("extractExistingDocFieldForAlter existing: %v", err)
	}
	if !exists || val.Kind != query.KindInt64 || val.I64 != 7 {
		t.Fatalf("extractExistingDocFieldForAlter(\"a.b\") = (val=%+v, exists=%v), want (7, true)", val, exists)
	}
	dupDoc := []byte(`{"id":1,"a":{"b":7,"b":999}}`)
	if _, _, _, err := extractExistingDocFieldForAlter(collections.DocumentFormatJSON, nil, dupDoc, "a.b", false); err == nil {
		t.Fatalf("extractExistingDocFieldForAlter(\"a.b\") unexpectedly accepted duplicate JSON key")
	}
	missingDoc := []byte(`{"id":2}`)
	_, existsMissing, _, err := extractExistingDocFieldForAlter(collections.DocumentFormatJSON, nil, missingDoc, "a.b", false)
	if err != nil || existsMissing {
		t.Fatalf("extractExistingDocFieldForAlter missing = (exists=%v, err=%v), want (false, nil)", existsMissing, err)
	}
	patched, err := patchJSONDocumentSetField(missingDoc, "a.b", []byte("99"))
	if err != nil {
		t.Fatalf("patchJSONDocumentSetField: %v", err)
	}
	valPatched, existsPatched, _, err := extractExistingDocFieldForAlter(collections.DocumentFormatJSON, nil, patched, "a.b", false)
	if err != nil || !existsPatched || valPatched.Kind != query.KindInt64 || valPatched.I64 != 99 {
		t.Fatalf("patched lookup = (val=%+v, exists=%v, err=%v), want (99, true, nil)", valPatched, existsPatched, err)
	}
}
