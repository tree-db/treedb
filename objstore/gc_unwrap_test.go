package objstore

import (
	"context"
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
