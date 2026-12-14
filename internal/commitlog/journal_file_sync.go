package commitlog

import (
	"errors"
	"sync"
	"sync/atomic"
)

type journalFileSyncFailure struct{ cause error }

// journalFileSync protects physical syncs of the active writer and its
// retained duplicates, including the ones that have rotated out. On Linux
// duplicates share the open-file description's writeback error cursor. Do
// not let another sync consume a successful result after that cursor has
// advanced past a failed write. It also retains errors that leave the
// authoritative segment ambiguous to recovery. This lock does not protect
// append or flush.
type journalFileSync struct {
	mu          sync.Mutex
	failure     atomic.Pointer[journalFileSyncFailure]
	onError     func()
	syncedSeq   uint64
	syncedBytes uint64
}

func (s *journalFileSync) err() error {
	if failure := s.failure.Load(); failure != nil {
		return failure.cause
	}
	return nil
}

func (s *journalFileSync) run(syncFile func() error) error {
	return s.runThrough(0, 0, syncFile)
}

func (s *journalFileSync) runThrough(seq, stableBytes uint64, syncFile func() error) error {
	if s == nil { // A low-level Writer with no CommandJournal owner.
		return syncFile()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.err(); err != nil {
		return err
	}
	if err := syncFile(); err != nil {
		return s.recordFailureLocked(err)
	}
	if seq != 0 {
		if seq > s.syncedSeq {
			s.syncedSeq = seq
			s.syncedBytes = stableBytes
		} else if seq == s.syncedSeq && stableBytes > s.syncedBytes {
			s.syncedBytes = stableBytes
		}
	}
	return nil
}

func (s *journalFileSync) alreadySynced(seq, stableBytes uint64) bool {
	if s == nil || seq == 0 {
		return false
	}
	// Never block append/rotation behind an in-flight captured sync.
	if !s.mu.TryLock() {
		return false
	}
	defer s.mu.Unlock()
	return s.err() == nil && s.syncedSeq == seq && s.syncedBytes >= stableBytes
}

// alreadySyncedOrErr checks under s.mu whether (seq, stableBytes) is already
// durably synced while strictly surfacing any latched fail-stop sync failure.
func (s *journalFileSync) alreadySyncedOrErr(seq, stableBytes uint64) (bool, error) {
	if s == nil || seq == 0 {
		return false, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.err(); err != nil {
		return false, err
	}
	return s.syncedSeq == seq && s.syncedBytes >= stableBytes, nil
}

// runDSyncThrough executes a fused write+dsync operation serialized with other
// file syncs on this journal. If fn reports supported=false (e.g. ENOSYS/EINVAL/
// EOPNOTSUPP before any byte was written), fail-stop error state is NOT latched
// so the caller can fall back cleanly to pwritev + fdatasync. Any error with
// supported=true latches fail-stop via recordFailureLocked.
func (s *journalFileSync) runDSyncThrough(seq, stableBytes uint64, fn func() (supported bool, err error)) (bool, error) {
	if s == nil {
		return fn()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.err(); err != nil {
		return true, err
	}
	supported, err := fn()
	if !supported {
		return false, nil
	}
	if err != nil {
		return true, s.recordFailureLocked(err)
	}
	if seq != 0 {
		if seq > s.syncedSeq {
			s.syncedSeq = seq
			s.syncedBytes = stableBytes
		} else if seq == s.syncedSeq && stableBytes > s.syncedBytes {
			s.syncedBytes = stableBytes
		}
	}
	return true, nil
}

// recordFailure retains an error from an operation that already ran, even
// when a captured sync has independently failed.
func (s *journalFileSync) recordFailure(cause error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.recordFailureLocked(cause)
}

func (s *journalFileSync) recordFailureLocked(cause error) error {
	prior := s.err()
	if prior != nil {
		cause = errors.Join(prior, cause)
	}
	s.failure.Store(&journalFileSyncFailure{cause: cause})
	if prior == nil && s.onError != nil {
		s.onError()
	}
	return cause
}
