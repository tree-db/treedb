package valuelog

import (
	"os"
	"sync"

	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/stableio"
)

type sharedReadFilePool struct {
	mu      sync.Mutex
	entries map[rootpublication.StableIdentity]*stableio.SharedReadFile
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
		p.mu.Unlock()
		if err := candidate.Close(); err != nil {
			_ = existing.Release()
			return nil, err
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

// ShareReadHandles attaches m to primary's shared read-only segment handle pool
// so layered managers (such as engine/caching's valueLogReader alongside
// engine/db's valueLogManager) reuse a single OS file descriptor per physical
// segment rather than holding duplicate O_RDONLY descriptors.
func (m *Manager) ShareReadHandles(primary *Manager) {
	if m == nil || primary == nil || m == primary {
		return
	}
	primary.mu.Lock()
	if primary.closing {
		primary.mu.Unlock()
		return
	}
	if primary.readHandles == nil {
		primary.readHandles = newSharedReadFilePool()
	}
	pool := primary.readHandles
	primary.mu.Unlock()

	m.mu.Lock()
	if !m.closing {
		m.readHandles = pool
	}
	m.mu.Unlock()
}

func (m *Manager) attachSharedReadFileLocked(f *File) error {
	if m == nil || f == nil || m.readHandles == nil || f.File == nil || !f.stableObserved {
		return nil
	}
	sf, err := m.readHandles.acquireOrInsert(f.stableIdentity, f.File)
	if err != nil {
		return err
	}
	if sf != nil {
		f.sharedFile = sf
		f.File = sf.File()
	}
	return nil
}
