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

func TestDeleteAbandonedSnapshotManifest(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryBackend()
	prefix := "abandoned"

	liveID := "20260101T000001Z-live"
	abandonedID := "20260101T000002Z-abandoned"

	liveManifest := &SnapshotManifest{
		SchemaVersion: SnapshotManifestSchemaVersion,
		SnapshotID:    liveID,
		CreatedAtUTC:  "2026-01-01T00:00:01Z",
		MetaFile:      "snapshots/" + liveID + "/meta.tar.zst",
		MetaSHA256:    strings.Repeat("a", 64),
		MetaBytes:     4,
		BlockSize:     64 << 10,
	}
	liveJSON, err := marshalManifestJSON(liveManifest)
	if err != nil {
		t.Fatalf("marshalManifestJSON(live): %v", err)
	}
	if err := mem.Put(ctx, prefix+"/"+DefaultManifestFileName, liveJSON, "application/json"); err != nil {
		t.Fatalf("Put live pointer: %v", err)
	}
	if err := mem.Put(ctx, prefix+"/snapshots/"+liveID+"/"+DefaultManifestFileName, liveJSON, "application/json"); err != nil {
		t.Fatalf("Put live versioned manifest: %v", err)
	}
	if err := mem.Put(ctx, prefix+"/snapshots/"+abandonedID+"/"+DefaultManifestFileName, []byte(`{"abandoned":true}`), "application/json"); err != nil {
		t.Fatalf("Put abandoned manifest: %v", err)
	}
	if err := mem.Put(ctx, prefix+"/snapshots/"+abandonedID+"/meta.tar.zst", []byte("meta"), "application/octet-stream"); err != nil {
		t.Fatalf("Put abandoned meta: %v", err)
	}
	sharedObjKey := prefix + "/objects/aa/" + strings.Repeat("a", 64) + "/seg"
	if err := mem.Put(ctx, sharedObjKey, []byte("shared"), "application/octet-stream"); err != nil {
		t.Fatalf("Put shared object: %v", err)
	}

	// Deleting the live snapshot ID must report becameLive=true and keep it intact.
	becameLive, err := DeleteAbandonedSnapshotManifest(ctx, mem, prefix, liveID)
	if err != nil || !becameLive {
		t.Fatalf("DeleteAbandonedSnapshotManifest(liveID) = (%v, %v), want (true, nil)", becameLive, err)
	}
	if _, err := mem.Stat(ctx, prefix+"/snapshots/"+liveID+"/"+DefaultManifestFileName); err != nil {
		t.Fatalf("live versioned manifest unexpectedly removed: %v", err)
	}

	// Deleting the abandoned snapshot ID removes its snapshot-scoped files only.
	becameLive, err = DeleteAbandonedSnapshotManifest(ctx, mem, prefix, abandonedID)
	if err != nil || becameLive {
		t.Fatalf("DeleteAbandonedSnapshotManifest(abandonedID) = (%v, %v), want (false, nil)", becameLive, err)
	}
	if _, err := mem.Stat(ctx, prefix+"/snapshots/"+abandonedID+"/"+DefaultManifestFileName); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected abandoned manifest deleted, Stat err=%v", err)
	}
	if _, err := mem.Stat(ctx, prefix+"/snapshots/"+abandonedID+"/meta.tar.zst"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected abandoned meta deleted, Stat err=%v", err)
	}
	if _, err := mem.Stat(ctx, sharedObjKey); err != nil {
		t.Fatalf("shared object unexpectedly deleted: %v", err)
	}
	// Live pointer must have its temporary GC lease released cleanly.
	rawLive, _, err := mem.GetWithETag(ctx, prefix+"/"+DefaultManifestFileName)
	if err != nil {
		t.Fatalf("GetWithETag live pointer: %v", err)
	}
	if strings.Contains(string(rawLive), "gc_lease_id") {
		t.Fatalf("expected GC lease cleared on live pointer, got %s", rawLive)
	}
}
