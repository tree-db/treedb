package valuelog

import (
	"errors"
	"os"
	"sync"
	"sync/atomic"

	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/stableio"
)

// unpublishedSegmentSet tracks reference-counted in-flight unpublished segment
// file IDs so directory scans in Refresh skip them across layered Manager
// instances attached via ShareReadHandles.
//
// Lock order: always Manager.mu -> unpublishedSegmentSet.mu.
type unpublishedSegmentSet struct {
	mu     sync.RWMutex
	counts map[uint32]int
	total  atomic.Int64
}

func newUnpublishedSegmentSet() *unpublishedSegmentSet {
	return &unpublishedSegmentSet{}
}

func (s *unpublishedSegmentSet) hide(fileID uint32) {
	s.mu.Lock()
	if s.counts == nil {
		s.counts = make(map[uint32]int)
	}
	s.counts[fileID]++
	s.total.Add(1)
	s.mu.Unlock()
}

func (s *unpublishedSegmentSet) unhide(fileID uint32) {
	s.mu.Lock()
	if count := s.counts[fileID]; count > 0 {
		if count == 1 {
			delete(s.counts, fileID)
		} else {
			s.counts[fileID] = count - 1
		}
		s.total.Add(-1)
	}
	s.mu.Unlock()
}

func (s *unpublishedSegmentSet) isHidden(fileID uint32) bool {
	if s == nil || s.total.Load() == 0 {
		return false
	}
	s.mu.RLock()
	hidden := s.counts[fileID] > 0
	s.mu.RUnlock()
	return hidden
}

func (s *unpublishedSegmentSet) mergeFrom(other *unpublishedSegmentSet) {
	if s == nil || other == nil || s == other || other.total.Load() == 0 {
		return
	}
	other.mu.RLock()
	var snapshot map[uint32]int
	if len(other.counts) > 0 {
		snapshot = make(map[uint32]int, len(other.counts))
		for id, count := range other.counts {
			if count > 0 {
				snapshot[id] = count
			}
		}
	}
	other.mu.RUnlock()
	if len(snapshot) == 0 {
		return
	}
	s.mu.Lock()
	if s.counts == nil {
		s.counts = make(map[uint32]int, len(snapshot))
	}
	for id, count := range snapshot {
		s.counts[id] += count
		s.total.Add(int64(count))
	}
	s.mu.Unlock()
}

type sharedReadFilePool struct {
	mu             sync.Mutex
	entries        map[rootpublication.StableIdentity]*stableio.SharedReadFile
	closeCandidate func(*os.File) error // test hook; nil uses (*os.File).Close
}

func newSharedReadFilePool() *sharedReadFilePool {
	return &sharedReadFilePool{
		entries: make(map[rootpublication.StableIdentity]*stableio.SharedReadFile),
	}
}

// acquireOrInsert deduplicates candidate against an already-live SharedReadFile
// with the same physical identity. When an existing live handle is retained,
// candidate is closed immediately outside the pool lock.
func (p *sharedReadFilePool) acquireOrInsert(identity rootpublication.StableIdentity, candidate *os.File) (*stableio.SharedReadFile, error) {
	if p == nil || candidate == nil || identity == (rootpublication.StableIdentity{}) {
		return nil, nil
	}
	identity.Generation = 0
	p.mu.Lock()
	if p.entries == nil {
		p.entries = make(map[rootpublication.StableIdentity]*stableio.SharedReadFile)
	}
	if existing := p.entries[identity]; existing != nil && existing.Retain() {
		closeFn := p.closeCandidate
		p.mu.Unlock()
		var err error
		if closeFn != nil {
			err = closeFn(candidate)
		} else {
			err = candidate.Close()
		}
		if err != nil {
			return nil, errors.Join(err, existing.Release())
		}
		return existing, nil
	}
	sf := stableio.NewSharedReadFile(candidate, func(dead *stableio.SharedReadFile) {
		p.removeIfSame(identity, dead)
	})
	p.entries[identity] = sf
	p.mu.Unlock()
	return sf, nil
}

func (p *sharedReadFilePool) removeIfSame(identity rootpublication.StableIdentity, target *stableio.SharedReadFile) {
	if p == nil || target == nil {
		return
	}
	p.mu.Lock()
	if p.entries[identity] == target {
		delete(p.entries, identity)
	}
	p.mu.Unlock()
}

var shareReadHandlesMu sync.Mutex

// ShareReadHandles attaches m to primary's shared read-only segment handle pool
// and shared hidden-unpublished segment set so layered managers (such as
// engine/caching's valueLogReader alongside engine/db's valueLogManager) reuse
// a single OS file descriptor per physical segment and skip in-flight
// unpublished segments during directory scans.
//
// Each manager belongs to a single sharing group for its lifetime; calling
// ShareReadHandles to reattach m from one sharing group to a different group
// is a no-op that leaves both managers unchanged so hidden marks and read
// handles stay owned by their original group.
func (m *Manager) ShareReadHandles(primary *Manager) {
	if m == nil || primary == nil || m == primary {
		return
	}
	shareReadHandlesMu.Lock()
	defer shareReadHandlesMu.Unlock()

	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		return
	}
	mAlreadyShared := m.hiddenUnpublishedShared
	mPrevHidden := m.hiddenUnpublished
	m.mu.Unlock()

	primary.mu.Lock()
	if primary.closing || (mAlreadyShared && mPrevHidden != primary.hiddenUnpublished) {
		primary.mu.Unlock()
		return
	}
	if primary.readHandles == nil {
		primary.readHandles = newSharedReadFilePool()
	}
	if primary.hiddenUnpublished == nil {
		primary.hiddenUnpublished = newUnpublishedSegmentSet()
	}
	primary.hiddenUnpublishedShared = true
	pool := primary.readHandles
	hidden := primary.hiddenUnpublished
	primary.mu.Unlock()

	m.mu.Lock()
	if !m.closing && (!m.hiddenUnpublishedShared || m.hiddenUnpublished == hidden) {
		prevHidden := m.hiddenUnpublished
		m.readHandles = pool
		m.hiddenUnpublished = hidden
		m.hiddenUnpublishedShared = true
		if prevHidden != nil && prevHidden != hidden {
			hidden.mergeFrom(prevHidden)
		}
	}
	m.mu.Unlock()
}

func (m *Manager) attachSharedReadFileLocked(f *File) error {
	if m == nil || f == nil || m.readHandles == nil || f.File == nil || !f.stableObserved {
		return nil
	}
	candidate := f.File
	sf, err := m.readHandles.acquireOrInsert(f.stableIdentity, candidate)
	if err != nil {
		// candidate was already consumed by its single Close attempt inside
		// acquireOrInsert. Detach f.File so subsequent f.Close() never closes
		// the same descriptor twice or injects a spurious os.ErrClosed.
		f.File = nil
		return err
	}
	if sf != nil {
		f.sharedFile = sf
		f.File = sf.File()
	}
	return nil
}
