package caching

import (
	"context"
	"errors"
	"reflect"
	"testing"

	backenddb "treedb.dev/engine/db"
)

type recordingObservedRevalidateGCer struct {
	calls int
	fn    func(ctx context.Context, opts backenddb.ValueLogGCOptions) (backenddb.ValueLogGCStats, error)
}

func (g *recordingObservedRevalidateGCer) ValueLogGC(ctx context.Context, opts backenddb.ValueLogGCOptions) (backenddb.ValueLogGCStats, error) {
	g.calls++
	return g.fn(ctx, opts)
}

func TestRevalidateUnreferencedObservedValueLogSources_SingleScan(t *testing.T) {
	db := &DB{}
	gcer := &recordingObservedRevalidateGCer{
		fn: func(_ context.Context, opts backenddb.ValueLogGCOptions) (backenddb.ValueLogGCStats, error) {
			if !opts.DryRun {
				t.Fatal("expected DryRun=true")
			}
			if opts.ObservedSourceReferencedOut == nil || opts.ObservedSourceUnreferencedOut == nil {
				t.Fatal("expected output slices to be wired")
			}
			*opts.ObservedSourceReferencedOut = []uint32{2}
			*opts.ObservedSourceUnreferencedOut = []uint32{1, 3}
			return backenddb.ValueLogGCStats{
				ObservedSourceSegments:           3,
				ObservedSourceSegmentsReferenced: 1,
			}, nil
		},
	}
	got, err := db.revalidateUnreferencedObservedValueLogSources(context.Background(), gcer, []uint32{1, 2, 3})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gcer.calls != 1 {
		t.Fatalf("calls=%d want 1 (single-scan fast path)", gcer.calls)
	}
	if want := []uint32{1, 3}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v want %v", got, want)
	}
}

func TestRevalidateUnreferencedObservedValueLogSources_FallbackRespectsContextCancel(t *testing.T) {
	db := &DB{}
	ctx, cancel := context.WithCancel(context.Background())
	gcer := &recordingObservedRevalidateGCer{
		fn: func(_ context.Context, opts backenddb.ValueLogGCOptions) (backenddb.ValueLogGCStats, error) {
			cancel()
			return backenddb.ValueLogGCStats{
				ObservedSourceSegments:           2,
				ObservedSourceSegmentsReferenced: 1,
			}, nil
		},
	}
	_, err := db.revalidateUnreferencedObservedValueLogSources(ctx, gcer, []uint32{1, 2})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v want context.Canceled", err)
	}
	if gcer.calls != 1 {
		t.Fatalf("calls=%d want 1 before aborting on canceled ctx", gcer.calls)
	}
}
