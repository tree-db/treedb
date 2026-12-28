package lockfile

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

func TestRetainedLockPreservesOSAndProcessOwnership(t *testing.T) {
	path := filepath.Join(t.TempDir(), "LOCK")
	owner, err := Acquire(path)
	if errors.Is(err, ErrUnsupported) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	first, err := owner.Retain()
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := owner.Retain()
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.Retain(); !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
	contender, err := os.OpenFile(path, os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer contender.Close()
	assertLocked := func() {
		if unexpected, err := Acquire(path); !errors.Is(err, ErrLocked) {
			if unexpected != nil {
				_ = unexpected.Close()
			}
			t.Fatalf("process registration released early: %v", err)
		}
		if err := lockFile(contender); !errors.Is(err, ErrLocked) {
			_ = unlockFile(contender)
			t.Fatalf("OS lock released early: %v", err)
		}
	}
	assertLocked()
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	assertLocked()
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	if err := lockFile(contender); err != nil {
		t.Fatal(err)
	}
	if err := unlockFile(contender); err != nil {
		t.Fatal(err)
	}
	reopened, err := Acquire(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestRetainedLockConcurrentRelease(t *testing.T) {
	path := filepath.Join(t.TempDir(), "LOCK")
	owner, err := Acquire(path)
	if errors.Is(err, ErrUnsupported) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			retained, err := owner.Retain()
			if errors.Is(err, os.ErrClosed) {
				return
			}
			if err != nil {
				t.Error(err)
				return
			}
			if err := retained.Close(); err != nil {
				t.Error(err)
			}
			if err := retained.Close(); err != nil {
				t.Error(err)
			}
		}()
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	reopened, err := Acquire(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestAcquireSharedCompatibleWithLocalReader(t *testing.T) {
	path := filepath.Join(t.TempDir(), "LOCK")
	writer, err := Acquire(path)
	if errors.Is(err, ErrUnsupported) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	r1, err := AcquireShared(path)
	if err != nil {
		t.Fatalf("first AcquireShared: %v", err)
	}
	r2, err := AcquireShared(path)
	if err != nil {
		_ = r1.Close()
		t.Fatalf("second compatible AcquireShared: %v", err)
	}
	if unexpected, err := Acquire(path); !errors.Is(err, ErrLocked) {
		if unexpected != nil {
			_ = unexpected.Close()
		}
		_ = r1.Close()
		_ = r2.Close()
		t.Fatalf("Acquire while shared locks held = %v, want ErrLocked", err)
	}
	if err := r1.Close(); err != nil {
		_ = r2.Close()
		t.Fatal(err)
	}
	// Second reader still blocks exclusive Acquire until closed.
	if unexpected, err := Acquire(path); !errors.Is(err, ErrLocked) {
		if unexpected != nil {
			_ = unexpected.Close()
		}
		_ = r2.Close()
		t.Fatalf("Acquire while second shared lock held = %v, want ErrLocked", err)
	}
	if err := r2.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Acquire(path)
	if err != nil {
		t.Fatalf("Acquire after all shared locks closed: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestAcquireSharedReuseBrowserStyle(t *testing.T) {
	// Simulate js/wasm opfs.js where treedbLock allows only one descriptor per
	// inode at a time (returning EBUSY/ErrLocked for any duplicate acquire).
	origReuse := reuseSharedLock
	origLockShared := lockFileSharedFunc
	origUnlock := unlockFileFunc
	t.Cleanup(func() {
		reuseSharedLock = origReuse
		lockFileSharedFunc = origLockShared
		unlockFileFunc = origUnlock
	})

	var (
		mu         sync.Mutex
		held       bool
		lockCalls  atomic.Int64
		unlockCall atomic.Int64
	)
	reuseSharedLock = true
	lockFileSharedFunc = func(*os.File) error {
		lockCalls.Add(1)
		mu.Lock()
		defer mu.Unlock()
		if held {
			return ErrLocked
		}
		held = true
		return nil
	}
	unlockFileFunc = func(*os.File) error {
		unlockCall.Add(1)
		mu.Lock()
		defer mu.Unlock()
		held = false
		return nil
	}

	path := filepath.Join(t.TempDir(), "LOCK")
	if err := os.WriteFile(path, []byte("seed"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Cold-start race: concurrent AcquireShared calls serialize initial lock
	// creation via initDone and share one underlying platform lock.
	start := make(chan struct{})
	coldLocks := make([]*Lock, 8)
	var coldWG sync.WaitGroup
	for i := range coldLocks {
		coldWG.Add(1)
		go func(idx int) {
			defer coldWG.Done()
			<-start
			l, err := AcquireShared(path)
			if err != nil {
				t.Errorf("cold concurrent AcquireShared[%d]: %v", idx, err)
				return
			}
			coldLocks[idx] = l
		}(i)
	}
	close(start)
	coldWG.Wait()
	if got := lockCalls.Load(); got != 1 {
		t.Fatalf("cold concurrent lockFileShared calls = %d, want 1", got)
	}
	for i, l := range coldLocks {
		if l == nil {
			t.Fatalf("coldLocks[%d] is nil", i)
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if got := unlockCall.Load(); got != 1 {
		t.Fatalf("unlockFile calls after cold burst closed = %d, want 1", got)
	}
	lockCalls.Store(0)
	unlockCall.Store(0)

	r1, err := AcquireShared(path)
	if err != nil {
		t.Fatalf("first AcquireShared: %v", err)
	}
	r2, err := AcquireShared(path)
	if err != nil {
		_ = r1.Close()
		t.Fatalf("second AcquireShared: %v", err)
	}
	r2Retained, err := r2.Retain()
	if err != nil {
		_ = r2.Close()
		_ = r1.Close()
		t.Fatalf("Retain: %v", err)
	}
	if got := lockCalls.Load(); got != 1 {
		t.Fatalf("underlying lockFileShared calls = %d, want 1", got)
	}
	if unexpected, err := Acquire(path); !errors.Is(err, ErrLocked) {
		if unexpected != nil {
			_ = unexpected.Close()
		}
		t.Fatalf("Acquire while shared readers held = %v, want ErrLocked", err)
	}

	// Concurrent shared acquire/release (like snapshot staging alongside an open
	// reader) must keep reusing the single underlying lock without EBUSY.
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rs, err := AcquireShared(path)
			if err != nil {
				t.Errorf("concurrent AcquireShared: %v", err)
				return
			}
			if err := rs.Close(); err != nil {
				t.Errorf("concurrent Close: %v", err)
			}
		}()
	}
	wg.Wait()
	if got := lockCalls.Load(); got != 1 {
		t.Fatalf("underlying lockFileShared calls after concurrent staging = %d, want 1", got)
	}

	// Replacing the file at path with a different inode must NOT reuse r1's lock.
	// Windows rejects renaming a file while an open handle is held.
	t.Run("RenameReplacement", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("Windows rejects renaming an open lock file")
		}
		moved := path + ".old"
		if err := os.Rename(path, moved); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("new-inode"), 0o600); err != nil {
			t.Fatal(err)
		}
		if unexpected, err := AcquireShared(path); !errors.Is(err, ErrLocked) {
			if unexpected != nil {
				_ = unexpected.Close()
			}
			t.Fatalf("AcquireShared after inode replacement = %v, want ErrLocked", err)
		}
	})

	// Closing r1 and r2 still keeps the lock held while r2Retained is open.
	if err := r1.Close(); err != nil {
		t.Fatal(err)
	}
	if err := r2.Close(); err != nil {
		t.Fatal(err)
	}
	if got := unlockCall.Load(); got != 0 {
		t.Fatalf("unlockFile called early while retained handle open: %d", got)
	}
	if unexpected, err := Acquire(path); !errors.Is(err, ErrLocked) {
		if unexpected != nil {
			_ = unexpected.Close()
		}
		t.Fatalf("Acquire while retained shared reader open = %v, want ErrLocked", err)
	}
	if err := r2Retained.Close(); err != nil {
		t.Fatal(err)
	}
	if got := unlockCall.Load(); got != 1 {
		t.Fatalf("unlockFile calls after all shared handles closed = %d, want 1", got)
	}

	// Exclusive Acquire now succeeds cleanly (re-enabling real platform lock).
	unlockFileFunc = unlockFile
	writer, err := Acquire(path)
	if errors.Is(err, ErrUnsupported) {
		return
	}
	if err != nil {
		t.Fatalf("Acquire after all shared locks closed: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
}
