package remote

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"

	"treedb.dev/internal/rangehttp"
	"treedb.dev/readonly"
)

// Session owns one active read-only snapshot and drains retired snapshots.
// Use Read for work that can replay completely, or Pin for an iterator with
// an explicit lifetime. A Session must not be copied.
type Session struct {
	options     Options
	readCtx     context.Context
	stageCtx    context.Context
	cancelStage context.CancelFunc

	mu          sync.Mutex
	current     *sessionGeneration
	pending     *sessionRefresh
	lastRefresh *sessionRefresh
	closed      bool
	live        sync.WaitGroup

	closeOnce sync.Once
	closeErr  error
}

type sessionGeneration struct {
	handle  *Handle
	pins    int
	retired bool
}

type sessionRefresh struct {
	done chan struct{}
	err  error
}

// Snapshot borrows a pinned generation from a Session. Close iterators
// before Release. The Session owns the Handle and DB and closes both once
// the generation is retired and all borrowers have released it. A Snapshot
// must not be copied.
type Snapshot struct {
	DB         *readonly.DB
	Handle     *Handle
	SnapshotID string

	session    *Session
	generation *sessionGeneration
	once       sync.Once
}

// OpenSession stages the initial generation. ctx governs opens and the
// lifetime of network reads.
func OpenSession(ctx context.Context, options Options) (*Session, error) {
	if err := options.resolveCacheDir(); err != nil {
		return nil, err
	}
	stageCtx, cancelStage := context.WithCancel(ctx)
	handle, err := openWithContexts(stageCtx, ctx, options)
	if err != nil {
		cancelStage()
		return nil, err
	}
	s := &Session{
		options: options, readCtx: ctx, stageCtx: stageCtx, cancelStage: cancelStage,
		current: &sessionGeneration{handle: handle},
	}
	s.live.Add(1)
	return s, nil
}

// Pin keeps the current generation alive until Release. Use it for an
// iterator or work whose state outlives a Read callback.
func (s *Session) Pin() (*Snapshot, error) {
	g, _, err := s.acquire()
	if err != nil {
		return nil, err
	}
	return &Snapshot{
		DB: g.handle.DB, Handle: g.handle, SnapshotID: g.handle.SnapshotID,
		session: s, generation: g,
	}, nil
}

// Release drops the generation pin. It may be called repeatedly.
func (p *Snapshot) Release() {
	p.once.Do(func() { p.session.release(p.generation) })
}

func (s *Session) acquire() (*sessionGeneration, *sessionRefresh, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, nil, os.ErrClosed
	}
	g := s.current
	g.pins++
	return g, s.lastRefresh, nil
}

func (s *Session) release(g *sessionGeneration) {
	s.mu.Lock()
	g.pins--
	drained := g.retired && g.pins == 0
	s.mu.Unlock()
	if drained {
		s.closeGeneration(g)
	}
}

func (s *Session) closeGeneration(g *sessionGeneration) {
	s.closeHandle(g.handle)
	s.live.Done()
}

func (s *Session) closeHandle(h *Handle) {
	if err := h.Close(); err != nil {
		s.mu.Lock()
		s.closeErr = errors.Join(s.closeErr, err)
		s.mu.Unlock()
	}
}

// Read runs a complete read-only operation against one pinned generation.
// A stale error triggers one shared refresh and replays the entire callback.
// The callback can run twice. Keep its result private until Read succeeds,
// and finish iterators before returning. ctx can abort waiting on refresh.
// The context passed to OpenSession governs network reads made through DB.
func (s *Session) Read(ctx context.Context, fn func(*readonly.DB) error) error {
	return s.read(ctx, func(h *Handle) error { return fn(h.DB) })
}

func (s *Session) read(ctx context.Context, fn func(*Handle) error) error {
	g, observed, err := s.attemptRead(ctx, fn)
	if !errors.Is(err, rangehttp.ErrStale) {
		return err
	}
	if refreshErr := s.refresh(ctx, g, observed); refreshErr != nil {
		return errors.Join(err, refreshErr)
	}
	_, _, err = s.attemptRead(ctx, fn)
	return err
}

func (s *Session) attemptRead(ctx context.Context, fn func(*Handle) error) (*sessionGeneration, *sessionRefresh, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	g, observed, err := s.acquire()
	if err != nil {
		return nil, nil, err
	}
	defer s.release(g)
	err = fn(g.handle)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return g, observed, ctxErr
	}
	return g, observed, err
}

// Refresh stages and validates a replacement before publishing it. Concurrent
// callers share the pending refresh, and each context governs its own wait.
// A failed replacement leaves the active generation available.
func (s *Session) Refresh(ctx context.Context) error { return s.refresh(ctx, nil, nil) }

func (s *Session) refresh(ctx context.Context, stale *sessionGeneration, observed *sessionRefresh) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return os.ErrClosed
	}
	if stale != nil && stale != s.current {
		s.mu.Unlock()
		return nil
	}
	call := s.pending
	if call == nil && stale != nil && observed != s.lastRefresh {
		// Readers that were pinned before a failed refresh share its result.
		// A newly pinned read can try again.
		call = s.lastRefresh
	}
	if call == nil {
		call = &sessionRefresh{done: make(chan struct{})}
		s.pending = call
		s.live.Add(1)
		s.mu.Unlock()
		go s.stage(call)
	} else {
		s.mu.Unlock()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-call.done:
		if err := ctx.Err(); err != nil {
			return err
		}
		return call.err
	}
}

func (s *Session) stage(call *sessionRefresh) {
	defer s.live.Done()
	h, err := openWithContexts(s.stageCtx, s.readCtx, s.options)
	var drained *sessionGeneration

	s.mu.Lock()
	if s.closed {
		err = os.ErrClosed
	} else if err == nil {
		old := s.current
		old.retired = true
		if old.pins == 0 {
			drained = old
		}
		s.current = &sessionGeneration{handle: h}
		s.live.Add(1)
	}
	s.pending = nil
	s.lastRefresh = call
	call.err = err
	close(call.done)
	s.mu.Unlock()

	if err != nil && h != nil {
		s.closeHandle(h)
	}
	if drained != nil {
		s.closeGeneration(drained)
	}
}

// SessionStats reports the current generation and its segment counters.
type SessionStats struct {
	SnapshotID string
	Stats
}

// Stats takes a snapshot of counters for the active generation. A closed
// session reports zero counters.
func (s *Session) Stats() SessionStats {
	g, _, err := s.acquire()
	if err != nil {
		return SessionStats{}
	}
	defer s.release(g)
	return SessionStats{SnapshotID: g.handle.SnapshotID, Stats: g.handle.Stats()}
}

// Prefetch warms the indicated range of an active generation segment.
func (s *Session) Prefetch(ctx context.Context, path string, offset, length int64) error {
	return s.read(ctx, func(h *Handle) error {
		for i, segment := range h.manifest.Segments {
			if segment.Path == path {
				return h.readers[i].PrefetchRange(ctx, offset, length)
			}
		}
		return os.ErrNotExist
	})
}

// Clear evicts the pinned generation's RAM, persistent blocks and metadata
// archive. Snapshots sharing an identical disk entry may fetch it again.
// Active operations can repopulate entries concurrently.
func (s *Session) Clear(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	g, _, err := s.acquire()
	if err != nil {
		return err
	}
	defer s.release(g)
	h := g.handle
	h.ram.Clear()
	if s.options.CacheDir == "" {
		return nil
	}
	for _, segment := range h.manifest.Segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := h.EvictSegment(segment.Path); err != nil {
			return err
		}
	}
	return unlinkBlock(filepath.Join(s.options.CacheDir, "meta-"+h.manifest.Metadata.SHA256))
}

// Close rejects new work, aborts pending staging, and waits for accepted
// callbacks and borrowed snapshots to finish. Release borrowed snapshots
// and return from callbacks before calling Close.
func (s *Session) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		g := s.current
		s.current = nil
		g.retired = true
		drained := g.pins == 0
		s.mu.Unlock()

		s.cancelStage()
		if drained {
			s.closeGeneration(g)
		}
		s.live.Wait()
	})
	return s.closeErr
}
