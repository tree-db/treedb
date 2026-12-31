//go:build linux || darwin

package backup

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"treedb.dev/objstore"
)

func TestManager_BusySweepPreservesNeedsSweepUntilUnlocked(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	stagingRoot := filepath.Join(t.TempDir(), "busy-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	// Acquire the exact staging-root flock exclusively so startup and drain
	// sweeps observe busy=true and preserve needsSweep=true.
	lockPath := filepath.Join(stagingRoot, ".treedb-objstore-staging.root.lock")
	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("OpenFile(%q): %v", lockPath, err)
	}
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lockFile.Close()
		t.Fatalf("Flock(LOCK_EX): %v", err)
	}
	locked := true
	defer func() {
		if locked {
			_ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)
		}
		_ = lockFile.Close()
	}()

	mgr, err := NewManager(Options{
		Backend:     mem,
		StagingRoot: stagingRoot,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	mgr.Start(ctx)
	// Wait for the background startup sweep to finish under contention.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mgr.lifeMu.Lock()
		sd := mgr.sweepDone
		mgr.lifeMu.Unlock()
		if sd == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	mgr.cleanupMu.Lock()
	needAfterStart := mgr.needsSweep
	mgr.cleanupMu.Unlock()
	if !needAfterStart {
		t.Fatalf("expected needsSweep=true after busy startup sweep")
	}

	// Draining while still locked must keep needsSweep=true.
	mgr.drainPendingStageCleanups()
	mgr.cleanupMu.Lock()
	needWhileLocked := mgr.needsSweep
	mgr.cleanupMu.Unlock()
	if !needWhileLocked {
		t.Fatalf("expected needsSweep=true after busy drain sweep")
	}

	// Release the root lock and call Stop() -> drain must now succeed and clear needsSweep.
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN); err != nil {
		t.Fatalf("Flock(LOCK_UN): %v", err)
	}
	locked = false
	mgr.Stop()

	mgr.cleanupMu.Lock()
	needAfterStop := mgr.needsSweep
	mgr.cleanupMu.Unlock()
	if needAfterStop {
		t.Fatalf("expected needsSweep=false after unlocked Stop() sweep")
	}
}
