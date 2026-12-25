package valuelog

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"treedb.dev/internal/rootpublication"
)

func TestNewEmptyManagerIgnoresPendingStableDeleteQuarantine(t *testing.T) {
	dir := t.TempDir()
	segPath := filepath.Join(dir, "value-l0-000001.log")
	id := rootpublication.StableIdentity{
		Platform: runtime.GOOS,
		VolumeID: 1,
		ObjectID: [16]byte{1, 2, 3, 4},
	}
	quarantineDir, _, err := stableDeleteQuarantinePaths(segPath, id)
	if err != nil {
		t.Fatalf("stableDeleteQuarantinePaths: %v", err)
	}
	if err := os.Mkdir(quarantineDir, 0o755); err != nil {
		t.Fatalf("mkdir quarantine: %v", err)
	}

	// Read-only recovery managers must still fail closed on pending quarantines.
	ro, err := NewReadOnlyManagerForBoundedRecoveryWithStableResourcePinRegistry(dir, nil)
	if !errors.Is(err, ErrStableDeleteRecoveryRequired) {
		if ro != nil {
			_ = ro.Close()
		}
		t.Fatalf("NewReadOnlyManagerForBoundedRecovery err=%v, want ErrStableDeleteRecoveryRequired", err)
	}

	// NewEmptyManager must not scan dir or fail on transient in-flight
	// stable-delete quarantines created by an already-open DB's live manager.
	empty, err := NewEmptyManager(dir)
	if err != nil {
		t.Fatalf("NewEmptyManager with pending quarantine: %v", err)
	}
	if err := empty.Close(); err != nil {
		t.Fatalf("NewEmptyManager Close: %v", err)
	}
}
