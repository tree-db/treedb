package collections

import (
	"testing"
	"time"
)

func TestAutoMaintainTypedBackoffLifecycle(t *testing.T) {
	mgr := &CollectionManager{}
	if mgr.isAutoMaintainTypedBackedOff(autoMaintainTypedPhaseCompaction, "docs") {
		t.Fatal("fresh manager must not be backed off")
	}
	mgr.recordAutoMaintainTypedBackoff(autoMaintainTypedPhaseCompaction, "docs")
	if !mgr.isAutoMaintainTypedBackedOff(autoMaintainTypedPhaseCompaction, "docs") {
		t.Fatal("expected backoff active after timeout")
	}
	if mgr.isAutoMaintainTypedBackedOff(autoMaintainTypedPhaseVector, "docs") {
		t.Fatal("backoff must be scoped per phase")
	}
	if mgr.isAutoMaintainTypedBackedOff(autoMaintainTypedPhaseCompaction, "other") {
		t.Fatal("backoff must be scoped per collection")
	}
	mgr.resetAutoMaintainTypedBackoff(autoMaintainTypedPhaseCompaction, "docs")
	if mgr.isAutoMaintainTypedBackedOff(autoMaintainTypedPhaseCompaction, "docs") {
		t.Fatal("expected backoff cleared after reset")
	}

	// Expired backoff must stop suppressing maintenance without explicit reset.
	mgr.autoMaintainTimeoutMu.Lock()
	mgr.autoMaintainTypedBackoff[autoMaintainTypedBackoffKey(autoMaintainTypedPhaseFallback, "docs")] = autoMaintainTimeoutBackoffState{
		consecutiveTimeouts: 1,
		nextEligibleAt:      time.Now().Add(-time.Second),
	}
	mgr.autoMaintainTimeoutMu.Unlock()
	if mgr.isAutoMaintainTypedBackedOff(autoMaintainTypedPhaseFallback, "docs") {
		t.Fatal("expired backoff must not suppress maintenance")
	}
}
