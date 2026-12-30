package objstore

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type testTransparentWrapper struct {
	inner Backend
}

func (w *testTransparentWrapper) UnwrapTransparentBackend() Backend { return w.inner }
func (w *testTransparentWrapper) Put(ctx context.Context, k string, d []byte, ct string) error {
	return w.inner.Put(ctx, k, d, ct)
}
func (w *testTransparentWrapper) Get(ctx context.Context, k string) ([]byte, error) {
	return w.inner.Get(ctx, k)
}
func (w *testTransparentWrapper) GetRange(ctx context.Context, k string, off, n int64) ([]byte, error) {
	return w.inner.GetRange(ctx, k, off, n)
}
func (w *testTransparentWrapper) Stat(ctx context.Context, k string) (ObjectMeta, error) {
	return w.inner.Stat(ctx, k)
}

func TestUnwrapAuthoritativeBackend_DeepFailoverAndCycles(t *testing.T) {
	leaf := NewMemoryBackend()
	fallback := NewMemoryBackend()

	// Valid 17-link FailoverBackend chain must resolve to its conditional primary.
	var chain Backend = leaf
	for range 17 {
		fb, err := NewFailoverBackend(chain, fallback, FailoverOptions{FallbackOnNotFound: true})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		chain = fb
	}
	got, err := unwrapAuthoritativeBackend(chain)
	if err != nil {
		t.Fatalf("unwrapAuthoritativeBackend(17-link failover): %v", err)
	}
	if got != leaf {
		t.Fatalf("got %T, want leaf *MemoryBackend", got)
	}
	if !SupportsConditional(chain) {
		t.Fatal("SupportsConditional(17-link failover) = false, want true")
	}

	// Direct FailoverBackend cycle must fail cleanly.
	f1 := &FailoverBackend{fallback: fallback}
	f2 := &FailoverBackend{primary: f1, fallback: fallback}
	f1.primary = f2
	if _, err := unwrapAuthoritativeBackend(f1); err == nil || !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("expected failover cycle error, got %v", err)
	}

	// Mixed Failover -> Transparent -> Failover cycle must fail cleanly.
	m1 := &FailoverBackend{fallback: fallback}
	m1.primary = &testTransparentWrapper{inner: m1}
	if _, err := unwrapAuthoritativeBackend(m1); err == nil || !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("expected mixed failover cycle error, got %v", err)
	}

	// 16 consecutive transparent wrappers succeed; 17 fail depth guard.
	var w16 Backend = leaf
	for range maxBackendUnwrapDepth {
		w16 = &testTransparentWrapper{inner: w16}
	}
	if _, err := unwrapAuthoritativeBackend(w16); err != nil {
		t.Fatalf("16 transparent wrappers failed unexpectedly: %v", err)
	}
	w17 := &testTransparentWrapper{inner: w16}
	if _, err := unwrapAuthoritativeBackend(w17); err == nil || !strings.Contains(err.Error(), "depth") {
		t.Fatalf("expected transparent unwrap depth error for 17 wrappers, got %v", err)
	}
}

type testNoETagLeaf struct {
	inner *MemoryBackend
}

func (b *testNoETagLeaf) Put(ctx context.Context, k string, d []byte, ct string) error {
	return b.inner.Put(ctx, k, d, ct)
}
func (b *testNoETagLeaf) Get(ctx context.Context, k string) ([]byte, error) {
	return b.inner.Get(ctx, k)
}
func (b *testNoETagLeaf) GetRange(ctx context.Context, k string, off, n int64) ([]byte, error) {
	return b.inner.GetRange(ctx, k, off, n)
}
func (b *testNoETagLeaf) Stat(ctx context.Context, k string) (ObjectMeta, error) {
	return b.inner.Stat(ctx, k)
}

type testTransparentRoutedETagWrapper struct {
	inner    Backend
	etagLeaf *MemoryBackend
}

func (w *testTransparentRoutedETagWrapper) UnwrapTransparentBackend() Backend { return w.inner }
func (w *testTransparentRoutedETagWrapper) Put(ctx context.Context, k string, d []byte, ct string) error {
	return w.inner.Put(ctx, k, d, ct)
}
func (w *testTransparentRoutedETagWrapper) Get(ctx context.Context, k string) ([]byte, error) {
	return w.inner.Get(ctx, k)
}
func (w *testTransparentRoutedETagWrapper) GetRange(ctx context.Context, k string, off, n int64) ([]byte, error) {
	return w.inner.GetRange(ctx, k, off, n)
}
func (w *testTransparentRoutedETagWrapper) Stat(ctx context.Context, k string) (ObjectMeta, error) {
	return w.inner.Stat(ctx, k)
}
func (w *testTransparentRoutedETagWrapper) GetWithETagRouted(ctx context.Context, k string) ([]byte, string, error) {
	return w.etagLeaf.GetWithETag(ctx, k)
}

func TestSupportsConditionalAndETagCapability_ExactAuthoritativeBackend(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryBackend()
	if err := mem.Put(ctx, "k", []byte("val"), "text/plain"); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Transparent wrapper that hides ConditionalBackend and ETag reads over a
	// MemoryBackend leaf:
	// - SupportsConditional reflects the exact authoritative write target (false),
	// - SupportsConditionalThroughTransparent detects the hidden conditional leaf (true),
	// - SupportsAuthoritativeETagReads reflects the exact read backend (false).
	hidden := &testTransparentWrapper{inner: mem}
	if SupportsConditional(hidden) {
		t.Fatalf("SupportsConditional(hidden) = true, want false")
	}
	if !SupportsConditionalThroughTransparent(hidden) {
		t.Fatalf("SupportsConditionalThroughTransparent(hidden) = false, want true")
	}
	if SupportsAuthoritativeETagReads(hidden) {
		t.Fatalf("SupportsAuthoritativeETagReads(hidden) = true, want false")
	}
	if SupportsFencedGC(hidden) {
		t.Fatalf("SupportsFencedGC(hidden) = true, want false")
	}
	if _, _, err := ReadAuthoritativeWithETag(ctx, hidden, "k"); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("ReadAuthoritativeWithETag(hidden) err = %v, want errors.ErrUnsupported", err)
	}

	// Transparent wrapper that supplies RoutedGetWithETagBackend over a
	// non-ETag leaf must be recognized as ETag-capable.
	noETag := &testNoETagLeaf{inner: mem}
	if SupportsAuthoritativeETagReads(noETag) {
		t.Fatalf("SupportsAuthoritativeETagReads(noETag) = true, want false")
	}
	routed := &testTransparentRoutedETagWrapper{inner: noETag, etagLeaf: mem}
	if !SupportsAuthoritativeETagReads(routed) {
		t.Fatalf("SupportsAuthoritativeETagReads(routed) = false, want true")
	}
	raw, etag, err := ReadAuthoritativeWithETag(ctx, routed, "k")
	if err != nil {
		t.Fatalf("ReadAuthoritativeWithETag(routed): %v", err)
	}
	if string(raw) != "val" || etag == "" {
		t.Fatalf("ReadAuthoritativeWithETag(routed) = (%q, %q), want (\"val\", non-empty)", raw, etag)
	}
}

func TestGarbageCollectRemote_ParentSnapshotIDCommittedChainRetention(t *testing.T) {
	ctx := context.Background()

	putSnap := func(t *testing.T, mem *MemoryBackend, prefix, id, parent, createdUTC string, makeLive bool) {
		t.Helper()
		meta := []byte("meta-" + id)
		metaSHA := sha256HexBytes(meta)
		m := &SnapshotManifest{
			SchemaVersion:    SnapshotManifestSchemaVersion,
			SnapshotID:       id,
			ParentSnapshotID: parent,
			CreatedAtUTC:     createdUTC,
			MetaFile:         "snapshots/" + id + "/meta.tar.zst",
			MetaSHA256:       metaSHA,
			MetaBytes:        int64(len(meta)),
			BlockSize:        64 << 10,
		}
		raw, err := marshalManifestJSON(m)
		if err != nil {
			t.Fatalf("marshalManifestJSON(%s): %v", id, err)
		}
		if err := mem.Put(ctx, prefix+"/snapshots/"+id+"/meta.tar.zst", meta, "application/zstd"); err != nil {
			t.Fatalf("Put meta(%s): %v", id, err)
		}
		if err := mem.Put(ctx, prefix+"/snapshots/"+id+"/"+DefaultManifestFileName, raw, "application/json"); err != nil {
			t.Fatalf("Put manifest(%s): %v", id, err)
		}
		if makeLive {
			if err := mem.Put(ctx, prefix+"/"+DefaultManifestFileName, raw, "application/json"); err != nil {
				t.Fatalf("Put live(%s): %v", id, err)
			}
		}
	}

	t.Run("legacy_upgrade_and_abandoned_not_displacing_committed", func(t *testing.T) {
		mem := NewMemoryBackend()
		prefix := "chain-upgrade"
		// Legacy S0 -> Legacy S1 -> Chained S2(parent=S1), plus a newer
		// abandoned CAS attempt S_abandoned(parent=S1) that never became live.
		putSnap(t, mem, prefix, "snap-0", "", "2026-01-01T00:00:01Z", false)
		putSnap(t, mem, prefix, "snap-1", "", "2026-01-01T00:00:02Z", false)
		putSnap(t, mem, prefix, "snap-2", "snap-1", "2026-01-01T00:00:03Z", true)
		putSnap(t, mem, prefix, "snap-abandoned", "snap-1", "2026-01-01T00:00:04Z", false)

		if _, err := GarbageCollectRemote(ctx, mem, prefix, GCOptions{
			KeepRecentSnapshots: 3,
			MinObjectAge:        0,
		}); err != nil {
			t.Fatalf("GarbageCollectRemote: %v", err)
		}
		for _, keep := range []string{"snap-0", "snap-1", "snap-2"} {
			if _, err := mem.Stat(ctx, prefix+"/snapshots/"+keep+"/"+DefaultManifestFileName); err != nil {
				t.Fatalf("expected committed snapshot %q retained, Stat err=%v", keep, err)
			}
		}
		if _, err := mem.Stat(ctx, prefix+"/snapshots/snap-abandoned/"+DefaultManifestFileName); !errors.Is(err, ErrNotFound) {
			t.Fatalf("expected abandoned snapshot swept, Stat err=%v", err)
		}
	})

	t.Run("root_live_with_abandoned_child_preserves_legacy_sibling", func(t *testing.T) {
		mem := NewMemoryBackend()
		prefix := "root-abandoned"
		putSnap(t, mem, prefix, "snap-0", "", "2026-01-01T00:00:01Z", false)
		putSnap(t, mem, prefix, "snap-1", "", "2026-01-01T00:00:02Z", true)
		putSnap(t, mem, prefix, "snap-abandoned", "snap-1", "2026-01-01T00:00:03Z", false)

		if _, err := GarbageCollectRemote(ctx, mem, prefix, GCOptions{
			KeepRecentSnapshots: 2,
			MinObjectAge:        0,
		}); err != nil {
			t.Fatalf("GarbageCollectRemote: %v", err)
		}
		for _, keep := range []string{"snap-0", "snap-1"} {
			if _, err := mem.Stat(ctx, prefix+"/snapshots/"+keep+"/"+DefaultManifestFileName); err != nil {
				t.Fatalf("expected snapshot %q retained, Stat err=%v", keep, err)
			}
		}
		if _, err := mem.Stat(ctx, prefix+"/snapshots/snap-abandoned/"+DefaultManifestFileName); !errors.Is(err, ErrNotFound) {
			t.Fatalf("expected abandoned snapshot swept, Stat err=%v", err)
		}
	})

	t.Run("parent_cycle_terminates_cleanly", func(t *testing.T) {
		mem := NewMemoryBackend()
		prefix := "chain-cycle"
		putSnap(t, mem, prefix, "snap-a", "snap-b", "2026-01-01T00:00:01Z", false)
		putSnap(t, mem, prefix, "snap-b", "snap-a", "2026-01-01T00:00:02Z", true)
		putSnap(t, mem, prefix, "snap-orphan", "snap-b", "2026-01-01T00:00:03Z", false)

		if _, err := GarbageCollectRemote(ctx, mem, prefix, GCOptions{
			KeepRecentSnapshots: 2,
			MinObjectAge:        0,
		}); err != nil {
			t.Fatalf("GarbageCollectRemote(cycle): %v", err)
		}
		for _, keep := range []string{"snap-a", "snap-b"} {
			if _, err := mem.Stat(ctx, prefix+"/snapshots/"+keep+"/"+DefaultManifestFileName); err != nil {
				t.Fatalf("expected cyclic chain snapshot %q retained, Stat err=%v", keep, err)
			}
		}
		if _, err := mem.Stat(ctx, prefix+"/snapshots/snap-orphan/"+DefaultManifestFileName); !errors.Is(err, ErrNotFound) {
			t.Fatalf("expected orphan snapshot swept, Stat err=%v", err)
		}
	})
}
