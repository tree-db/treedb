package sql

// SetStageAndSwapBeforeBackupRenameHookForTest installs a test-only callback
// invoked inside stageAndSwapTxTable immediately before renaming the live table
// to its backup name (after pre-flight validation and staging have completed).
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
