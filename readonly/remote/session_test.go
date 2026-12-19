package remote_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev"
	"treedb.dev/internal/rangehttp"
	"treedb.dev/objstore"
	"treedb.dev/readonly"
	"treedb.dev/readonly/remote"
)

type sessionFixture struct {
	options       remote.Options
	a, b          *objstore.SnapshotManifest
	useB          atomic.Bool
	corruptB      atomic.Bool
	staleA        atomic.Bool
	manifestCalls atomic.Int64
	rangeCalls    atomic.Int64
}

func sessionExport(t testing.TB, root string, value byte) *objstore.SnapshotManifest {
	t.Helper()
	src := t.TempDir()
	opt := treedb.OptionsFor(treedb.ProfileNoWALFast, src)
	opt.ValueLog.PointerThreshold = 64
	db, err := treedb.Open(opt)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []byte{1, 2} {
		if err := db.SetSync([]byte{key}, bytes.Repeat([]byte{value, key}, 2048)); err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
	}
	if err := db.SetSync([]byte{3}, []byte{value}); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	m, err := objstore.ExportStatic(context.Background(), src, root)
	if err != nil {
		t.Fatal(err)
	}
	if len(m.RemoteSegments) == 0 {
		t.Fatal("expected a remote segment")
	}
	return m
}

func newSessionFixture(t testing.TB, gateB func(context.Context)) *sessionFixture {
	t.Helper()
	root := t.TempDir()
	a := sessionExport(t, root, 'A')
	manifestPath := filepath.Join(root, objstore.DefaultManifestFileName)
	manifestA, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	b := sessionExport(t, root, 'B')
	if a.MetaSHA256 == b.MetaSHA256 {
		t.Fatal("fixture metadata must differ by generation")
	}
	manifestB, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	f := &sessionFixture{a: a, b: b}
	stalePaths := make(map[string]bool)
	for _, seg := range exclusiveSessionSegments(a, b) {
		stalePaths["/"+seg.ObjectKey] = true
	}
	if len(stalePaths) == 0 {
		t.Fatal("fixture A has no unique objects to make stale")
	}
	files := http.FileServer(http.Dir(root))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/"+objstore.DefaultManifestFileName {
			f.manifestCalls.Add(1)
			if f.useB.Load() {
				_, _ = w.Write(manifestB)
			} else {
				_, _ = w.Write(manifestA)
			}
			return
		}
		if r.URL.Path == "/"+b.MetaFile {
			if f.corruptB.Load() {
				_, _ = w.Write([]byte("corrupt metadata"))
				return
			}
			if gateB != nil {
				gateB(r.Context())
			}
		}
		if r.Header.Get("Range") != "" {
			f.rangeCalls.Add(1)
			if f.staleA.Load() && stalePaths[r.URL.Path] {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
		}
		files.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	f.options = remote.Options{ManifestURL: server.URL + "/" + objstore.DefaultManifestFileName, CacheDir: t.TempDir()}
	return f
}

func exclusiveSessionSegments(a, b *objstore.SnapshotManifest) []objstore.RemoteObjectRef {
	other := make(map[string]bool, len(b.RemoteSegments))
	for _, seg := range b.RemoteSegments {
		other[seg.SHA256] = true
	}
	var unique []objstore.RemoteObjectRef
	for _, seg := range a.RemoteSegments {
		if !other[seg.SHA256] {
			unique = append(unique, seg)
		}
	}
	return unique
}

func sessionValue(db *readonly.DB, key, want byte) error {
	data, err := db.Get([]byte{key})
	if err != nil {
		return err
	}
	if !bytes.Equal(data, bytes.Repeat([]byte{want, key}, 2048)) {
		return fmt.Errorf("key %d did not return generation %c", key, want)
	}
	return nil
}

func sessionAwait[T any](t *testing.T, c <-chan T) (value T) {
	t.Helper()
	select {
	case value = <-c:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("session action did not finish")
		return value
	}
}

func TestSessionPinsEntireReadAndIteratorAcrossRefresh(t *testing.T) {
	f := newSessionFixture(t, nil)
	ctx := context.Background()
	session, err := remote.OpenSession(ctx, f.options)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	resume := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	started, finished := make(chan error, 1), make(chan error, 1)
	go func() {
		finished <- session.Read(ctx, func(db *readonly.DB) error {
			err := sessionValue(db, 1, 'A')
			started <- err
			if err != nil {
				return err
			}
			<-resume
			return sessionValue(db, 2, 'A')
		})
	}()
	if err := sessionAwait(t, started); err != nil {
		t.Fatal(err)
	}

	pin, err := session.Pin()
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Release()
	it, err := pin.DB.Iterator(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()

	f.useB.Store(true)
	f.corruptB.Store(true)
	if err := session.Refresh(ctx); err == nil {
		t.Fatal("refresh accepted corrupted candidate metadata")
	}
	if got := session.Stats().SnapshotID; got != f.a.SnapshotID {
		t.Fatalf("current generation after failed refresh = %s, want A", got)
	}
	f.corruptB.Store(false)
	if err := session.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if err := session.Read(ctx, func(db *readonly.DB) error { return sessionValue(db, 1, 'B') }); err != nil {
		t.Fatal(err)
	}
	if err := sessionValue(pin.DB, 2, 'A'); err != nil {
		t.Fatalf("refresh closed the original pin: %v", err)
	}
	if pin.SnapshotID != f.a.SnapshotID || !it.Valid() || !bytes.Equal(it.Value(), bytes.Repeat([]byte{'A', 1}, 2048)) {
		t.Fatalf("iterator lost its original generation: %v", it.Error())
	}
	it.Next()
	if !it.Valid() || !bytes.Equal(it.Value(), bytes.Repeat([]byte{'A', 2}, 2048)) {
		t.Fatalf("iterator switched generations: %v", it.Error())
	}
	unblock()
	if err := sessionAwait(t, finished); err != nil {
		t.Fatal(err)
	}
}

func TestSessionRefreshCancellationAndCloseDrain(t *testing.T) {
	metaStarted, allowMeta := make(chan struct{}), make(chan struct{})
	startOnce := sync.OnceFunc(func() { close(metaStarted) })
	unblock := sync.OnceFunc(func() { close(allowMeta) })
	f := newSessionFixture(t, func(ctx context.Context) {
		startOnce()
		select {
		case <-allowMeta:
		case <-ctx.Done():
		}
	})
	defer unblock()
	ctx := context.Background()
	session, err := remote.OpenSession(ctx, f.options)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	pin, err := session.Pin()
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Release()

	f.useB.Store(true)
	short, cancel := context.WithCancel(ctx)
	defer cancel()
	aborted, refreshed := make(chan error, 1), make(chan error, 1)
	go func() { aborted <- session.Refresh(short) }()
	sessionAwait(t, metaStarted)
	cancel()
	if err := sessionAwait(t, aborted); !errors.Is(err, context.Canceled) {
		t.Fatalf("refresh waiter = %v, want cancellation", err)
	}
	waiting := make(chan struct{})
	join := &sessionWaitContext{Context: ctx, started: sync.OnceFunc(func() { close(waiting) })}
	go func() { refreshed <- session.Refresh(join) }()
	sessionAwait(t, waiting)
	unblock()
	if err := sessionAwait(t, refreshed); err != nil {
		t.Fatal(err)
	}
	if got := f.manifestCalls.Load(); got != 2 {
		t.Fatalf("manifest requests = %d, want initial open and one refresh", got)
	}
	if err := sessionValue(pin.DB, 2, 'A'); err != nil {
		t.Fatal(err)
	}

	closed := make(chan error, 1)
	go func() { closed <- session.Close() }()
	deadline := time.After(5 * time.Second)
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		probe, err := session.Pin()
		if errors.Is(err, os.ErrClosed) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		probe.Release()
		select {
		case <-tick.C:
		case <-deadline:
			t.Fatal("close did not reject pins")
		}
	}
	select {
	case err := <-closed:
		t.Fatalf("session closed with a retained snapshot: %v", err)
	default:
	}
	pin.Release()
	pin.Release()
	if err := sessionAwait(t, closed); err != nil {
		t.Fatal(err)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
}

type sessionWaitContext struct {
	context.Context
	started func()
}

func (c *sessionWaitContext) Done() <-chan struct{} {
	c.started()
	return c.Context.Done()
}

func TestSessionCloseCancelsPendingStage(t *testing.T) {
	started, canceled, rescue := make(chan struct{}), make(chan struct{}), make(chan struct{})
	f := newSessionFixture(t, func(ctx context.Context) {
		close(started)
		select {
		case <-ctx.Done():
			close(canceled)
		case <-rescue:
		}
	})
	defer close(rescue)
	ctx := context.Background()
	session, err := remote.OpenSession(ctx, f.options)
	if err != nil {
		t.Fatal(err)
	}
	f.useB.Store(true)
	refreshed, closed := make(chan error, 1), make(chan error, 1)
	go func() { refreshed <- session.Refresh(ctx) }()
	sessionAwait(t, started)
	go func() { closed <- session.Close() }()
	sessionAwait(t, canceled)
	if err := sessionAwait(t, refreshed); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("pending refresh returned %v, want closed", err)
	}
	if err := sessionAwait(t, closed); err != nil {
		t.Fatal(err)
	}
}

func TestSessionCoalescesStaleRefresh(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("refresh-fails=%t", fail), func(t *testing.T) {
			f := newSessionFixture(t, nil)
			ctx := context.Background()
			session, err := remote.OpenSession(ctx, f.options)
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()
			const readers = 4
			admitted := make(chan struct{}, readers)
			first, rest := make(chan struct{}), make(chan struct{})
			unblockFirst := sync.OnceFunc(func() { close(first) })
			unblockRest := sync.OnceFunc(func() { close(rest) })
			defer unblockFirst()
			defer unblockRest()
			results := make([]chan error, readers)
			for i := range results {
				start := (<-chan struct{})(rest)
				if i == 0 {
					start = first
				}
				result := make(chan error, 1)
				results[i] = result
				go func() {
					attempts := 0
					result <- session.Read(ctx, func(db *readonly.DB) error {
						attempts++
						if attempts == 1 {
							admitted <- struct{}{}
							<-start
							_, err := db.Get([]byte{1})
							if err == nil {
								return errors.New("origin unexpectedly served stale generation A")
							}
							return err
						}
						return errors.Join(sessionValue(db, 1, 'B'), sessionValue(db, 2, 'B'))
					})
				}()
			}
			for range readers {
				sessionAwait(t, admitted)
			}
			f.useB.Store(true)
			f.staleA.Store(true)
			f.corruptB.Store(fail)

			check := func(err error) {
				t.Helper()
				if fail && !errors.Is(err, rangehttp.ErrStale) || !fail && err != nil {
					t.Fatalf("read returned %v, refresh failure injected = %t", err, fail)
				}
			}
			unblockFirst()
			check(sessionAwait(t, results[0]))
			unblockRest()
			for _, result := range results[1:] {
				check(sessionAwait(t, result))
			}
			if got := f.manifestCalls.Load(); got != 2 {
				t.Fatalf("manifest requests = %d, want initial open plus one refresh", got)
			}
			if fail {
				if got := session.Stats().SnapshotID; got != f.a.SnapshotID {
					t.Fatalf("failed refresh published generation %s", got)
				}
				f.corruptB.Store(false)
				n := 0
				err := session.Read(ctx, func(db *readonly.DB) error {
					n++
					if n == 1 {
						_, err := db.Get([]byte{1})
						return err
					}
					return sessionValue(db, 1, 'B')
				})
				if err != nil || n != 2 {
					t.Fatalf("newly pinned retry returned %v after %d attempts", err, n)
				}
			}
		})
	}
}

func TestSessionStaleReplayDoesNotPublishPartialGeneration(t *testing.T) {
	f := newSessionFixture(t, nil)
	ctx := context.Background()
	session, err := remote.OpenSession(ctx, f.options)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	f.useB.Store(true)
	var attempts int
	var result [2][]byte
	err = session.Read(ctx, func(db *readonly.DB) error {
		attempts++
		var current [2][]byte
		for i := range current {
			if i == 1 && attempts == 1 {
				return rangehttp.ErrStale
			}
			v, err := db.Get([]byte{byte(i + 1)})
			if err != nil {
				return err
			}
			current[i] = v
		}
		result = current
		return nil
	})
	if err != nil || attempts != 2 {
		t.Fatalf("replayed callback returned %v after %d attempts", err, attempts)
	}
	for i, value := range result {
		if want := bytes.Repeat([]byte{'B', byte(i + 1)}, 2048); !bytes.Equal(value, want) {
			t.Fatalf("result %d mixed generations", i)
		}
	}

	attempts = 0
	err = session.Read(ctx, func(*readonly.DB) error {
		attempts++
		return rangehttp.ErrStale
	})
	if !errors.Is(err, rangehttp.ErrStale) || attempts != 2 || f.manifestCalls.Load() != 3 {
		t.Fatalf("persistent stale error = %v, attempts = %d, manifest requests = %d", err, attempts, f.manifestCalls.Load())
	}
}

func inventoryCount(t *testing.T, h *remote.Handle, paths map[string]bool) int {
	t.Helper()
	rows, err := h.CacheInventory()
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, row := range rows {
		if paths == nil || paths[row.Path] {
			n += len(row.Cached)
		}
	}
	return n
}

func TestSessionClearScopesRAMDiskAndMetadata(t *testing.T) {
	f := newSessionFixture(t, nil)
	ctx := context.Background()
	session, err := remote.OpenSession(ctx, f.options)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	a, err := session.Pin()
	if err != nil {
		t.Fatal(err)
	}
	defer a.Release()
	for _, seg := range f.a.RemoteSegments {
		if err := session.Prefetch(ctx, seg.Path, 0, seg.Bytes); err != nil {
			t.Fatal(err)
		}
	}
	before := inventoryCount(t, a.Handle, nil)
	if before == 0 {
		t.Fatal("prefetch did not populate persistent blocks")
	}
	if stats := session.Stats(); stats.SnapshotID != f.a.SnapshotID || stats.RangeCalls == 0 || stats.OriginBytesRead == 0 {
		t.Fatalf("missing prefetch stats: %+v", stats)
	}

	f.useB.Store(true)
	b, err := remote.Open(ctx, f.options)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if err := sessionValue(b.DB, 1, 'B'); err != nil {
		t.Fatal(err)
	}
	bOnly := make(map[string]bool)
	for _, seg := range exclusiveSessionSegments(f.b, f.a) {
		bOnly[seg.Path] = true
	}
	keep := inventoryCount(t, b, bOnly)
	if keep == 0 {
		t.Fatal("B has no distinct persistent blocks")
	}

	if err := a.Handle.EvictOldest(0.5); err != nil {
		t.Fatal(err)
	}
	if got := inventoryCount(t, a.Handle, nil); got != before/2 {
		t.Fatalf("retained A blocks after oldest-half eviction = %d, want %d", got, before/2)
	}
	if err := session.Clear(ctx); err != nil {
		t.Fatal(err)
	}
	if got := inventoryCount(t, a.Handle, nil); got != 0 {
		t.Fatalf("retained A blocks after clear = %d", got)
	}
	if got := inventoryCount(t, b, bOnly); got != keep {
		t.Fatalf("clear changed B-exclusive inventory from %d to %d", keep, got)
	}
	for _, m := range []*objstore.SnapshotManifest{f.a, f.b} {
		_, err := os.Stat(filepath.Join(f.options.CacheDir, "meta-"+m.MetaSHA256))
		if m == f.a && !errors.Is(err, os.ErrNotExist) || m == f.b && err != nil {
			t.Fatalf("metadata for %s: %v", m.SnapshotID, err)
		}
	}
	requests := f.rangeCalls.Load()
	if err := sessionValue(a.DB, 1, 'A'); err != nil {
		t.Fatal(err)
	}
	if f.rangeCalls.Load() == requests {
		t.Fatal("A read after clear was served from a cleared cache")
	}
	reopened, err := remote.Open(ctx, f.options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := sessionValue(reopened.DB, 1, 'B'); err != nil {
		t.Fatal(err)
	}
}

func TestSessionAnchorsCacheAcrossRefresh(t *testing.T) {
	f := newSessionFixture(t, nil)
	t.Chdir(t.TempDir())
	f.options.CacheDir = "cache"
	ctx := context.Background()
	s, err := remote.OpenSession(ctx, f.options)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	other := t.TempDir()
	t.Chdir(other)
	if err := s.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Clear(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(other, "cache")); !os.IsNotExist(err) {
		t.Fatal("refresh used new cwd", err)
	}
}
