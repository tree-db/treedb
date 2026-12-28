package lockfile

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

var (
	// ErrLocked indicates the lock is already held by another process.
	ErrLocked = errors.New("lock already held")
	// ErrUnsupported indicates file locking is not supported on this platform.
	ErrUnsupported = errors.New("file locking unsupported")
)

// Lock is one independently releasable ownership of an OS directory lock.
// Its shared state and ownership transitions are protected by processMu.
type Lock struct{ state *lockState }

type lockState struct {
	f      *os.File
	path   string
	owners uint64
	shared bool
}

type processLockEntry struct {
	exclusive   bool
	sharedCount int
	sharedState *lockState
	initDone    chan struct{}
}

var (
	processMu    sync.Mutex
	processLocks = map[string]processLockEntry{}

	// reuseSharedLock is enabled on js/wasm where the browser OPFS lock bridge
	// tracks a single exclusive descriptor per inode. Tests may override these
	// hooks on other platforms to exercise shared-lock reuse and refcounting.
	reuseSharedLock    = platformReuseSharedLock
	lockFileSharedFunc = lockFileShared
	unlockFileFunc     = unlockFile
)

func Acquire(path string) (*Lock, error) {
	path = filepath.Clean(path)
	if abs, err := filepath.Abs(path); err == nil {
		path = abs
	}

	processMu.Lock()
	if _, ok := processLocks[path]; ok {
		processMu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrLocked, path)
	}
	processLocks[path] = processLockEntry{exclusive: true}
	processMu.Unlock()

	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		processMu.Lock()
		delete(processLocks, path)
		processMu.Unlock()
		return nil, err
	}

	if err := lockFile(f); err != nil {
		_ = f.Close()
		processMu.Lock()
		delete(processLocks, path)
		processMu.Unlock()
		if errors.Is(err, ErrLocked) {
			return nil, fmt.Errorf("%w: %s", ErrLocked, path)
		}
		return nil, err
	}

	// Best-effort write of PID to help operators debug stale locks.
	_ = f.Truncate(0)
	_, _ = f.Seek(0, 0)
	_, _ = fmt.Fprintf(f, "pid=%d\n", os.Getpid())

	return &Lock{state: &lockState{f: f, path: path, owners: 1}}, nil
}

// AcquireShared attempts to take a shared (read) lock on an existing lock file.
// Multiple compatible shared locks may be held concurrently within the same
// process; exclusive Acquire still conflicts with any shared holder. It never
// creates or writes to the lock file. On platforms where the underlying OS
// bridge only exposes one per-inode lock (such as js/wasm), compatible shared
// acquisitions reuse that lock after verifying file identity via os.SameFile.
func AcquireShared(path string) (*Lock, error) {
	path = filepath.Clean(path)
	if abs, err := filepath.Abs(path); err == nil {
		path = abs
	}

	for {
		processMu.Lock()
		entry := processLocks[path]
		if entry.exclusive {
			processMu.Unlock()
			return nil, fmt.Errorf("%w: %s", ErrLocked, path)
		}
		if reuseSharedLock && entry.sharedState != nil {
			state := entry.sharedState
			state.owners++
			processMu.Unlock()

			same, err := sameFileAtPath(state.f, path)
			if err != nil || !same {
				releaseLockState(state)
				if err != nil {
					return nil, err
				}
				return nil, fmt.Errorf("%w: %s", ErrLocked, path)
			}
			return &Lock{state: state}, nil
		}
		if entry.initDone != nil {
			waitCh := entry.initDone
			processMu.Unlock()
			<-waitCh
			continue
		}
		var initDone chan struct{}
		if reuseSharedLock {
			initDone = make(chan struct{})
			entry.initDone = initDone
		}
		entry.sharedCount++
		processLocks[path] = entry
		processMu.Unlock()

		f, err := openSharedLockFile(path)
		if err != nil {
			finishSharedInit(path, initDone, nil, true)
			return nil, err
		}

		if err := lockFileSharedFunc(f); err != nil {
			_ = f.Close()
			finishSharedInit(path, initDone, nil, true)
			if errors.Is(err, ErrLocked) {
				return nil, fmt.Errorf("%w: %s", ErrLocked, path)
			}
			return nil, err
		}

		state := &lockState{f: f, path: path, owners: 1, shared: true}
		if initDone != nil {
			finishSharedInit(path, initDone, state, false)
		}
		return &Lock{state: state}, nil
	}
}

func sameFileAtPath(lockedFile *os.File, path string) (bool, error) {
	locked, err := lockedFile.Stat()
	if err != nil {
		return false, err
	}
	candidateFile, err := openSharedLockFile(path)
	if err != nil {
		return false, err
	}
	candidate, statErr := candidateFile.Stat()
	closeErr := candidateFile.Close()
	if statErr != nil {
		return false, statErr
	}
	if closeErr != nil {
		return false, closeErr
	}
	return os.SameFile(locked, candidate), nil
}

func finishSharedInit(path string, initDone chan struct{}, state *lockState, failed bool) {
	processMu.Lock()
	entry := processLocks[path]
	if initDone != nil && entry.initDone == initDone {
		entry.initDone = nil
	}
	if failed {
		entry.sharedCount--
		if entry.sharedCount <= 0 && !entry.exclusive && entry.initDone == nil {
			delete(processLocks, path)
		} else {
			processLocks[path] = entry
		}
	} else {
		entry.sharedState = state
		processLocks[path] = entry
	}
	processMu.Unlock()
	if initDone != nil {
		close(initDone)
	}
}

func releaseLockState(state *lockState) error {
	processMu.Lock()
	defer processMu.Unlock()
	return releaseLockStateLocked(state)
}

func releaseLockStateLocked(state *lockState) error {
	state.owners--
	if state.owners != 0 {
		return nil
	}
	// Keep the process registration through the OS unlock/close transition.
	// No export writer or other caller work executes under this mutex.
	unlockErr := unlockFileFunc(state.f)
	closeErr := state.f.Close()
	if state.shared {
		entry := processLocks[state.path]
		if entry.sharedState == state {
			entry.sharedState = nil
		}
		entry.sharedCount--
		if entry.sharedCount <= 0 && !entry.exclusive && entry.initDone == nil {
			delete(processLocks, state.path)
		} else {
			processLocks[state.path] = entry
		}
	} else {
		delete(processLocks, state.path)
	}
	return errors.Join(unlockErr, closeErr)
}

// Retain preserves both the OS lock and process-local registration until this
// independent ownership is closed. It does not reopen the lock's pathname.
func (l *Lock) Retain() (*Lock, error) {
	processMu.Lock()
	defer processMu.Unlock()
	if l == nil || l.state == nil {
		return nil, os.ErrClosed
	}
	l.state.owners++
	return &Lock{state: l.state}, nil
}

func (l *Lock) Close() error {
	processMu.Lock()
	defer processMu.Unlock()
	if l == nil || l.state == nil {
		return nil
	}
	state := l.state
	l.state = nil
	return releaseLockStateLocked(state)
}

// SameFile verifies that a separately opened, parent-relative entry is the
// exact file owned by this lock. It does not reopen the lock's pathname. This
// lets a caller bind a retained directory handle to a pathname-acquired lock
// before using that handle for mutation.
func (l *Lock) SameFile(file *os.File) (bool, error) {
	processMu.Lock()
	defer processMu.Unlock()
	if l == nil || l.state == nil || file == nil {
		return false, os.ErrClosed
	}
	locked, err := l.state.f.Stat()
	if err != nil {
		return false, err
	}
	candidate, err := file.Stat()
	if err != nil {
		return false, err
	}
	return os.SameFile(locked, candidate), nil
}
