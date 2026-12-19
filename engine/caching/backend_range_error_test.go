package caching

import (
	"errors"
	"testing"

	"treedb.dev/internal/iterator"
)

type rangeProbeBackend struct {
	*MockBackend
	failure string
	err     error
}

type rangeProbeIterator struct {
	iterator.UnsafeIterator
	err, afterSeek error
}

func (it *rangeProbeIterator) Error() error { return it.err }
func (it *rangeProbeIterator) Seek(key []byte) {
	it.UnsafeIterator.Seek(key)
	it.err = it.afterSeek
}

func (b *rangeProbeBackend) Iterator(start, end []byte) (iterator.UnsafeIterator, error) {
	it, err := b.MockBackend.Iterator(start, end)
	switch b.failure {
	case "initial":
		return &rangeProbeIterator{UnsafeIterator: it, err: b.err}, err
	case "seek":
		return &rangeProbeIterator{UnsafeIterator: it, afterSeek: b.err}, err
	}
	return it, err
}

func (b *rangeProbeBackend) ReverseIterator(start, end []byte) (iterator.UnsafeIterator, error) {
	it, err := b.MockBackend.ReverseIterator(start, end)
	if b.failure == "reverse" {
		return &rangeProbeIterator{UnsafeIterator: it, err: b.err}, err
	}
	return it, err
}

func TestBackendRangeProbeReadError(t *testing.T) {
	for _, failure := range []string{"initial", "seek", "reverse"} {
		t.Run(failure, func(t *testing.T) {
			want := errors.New("backend read failed")
			db := &DB{backend: &rangeProbeBackend{MockBackend: NewMockBackend(), failure: failure, err: want}}
			for i := 0; i < 2; i++ {
				if err := db.ensureBackendRange(); !errors.Is(err, want) || db.backendRangeKnown {
					t.Fatalf("probe %d: err=%v known=%v, want read failure and unknown range", i, err, db.backendRangeKnown)
				}
			}
		})
	}
}
