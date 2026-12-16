package memtable

import (
	"fmt"
	"sync"
	"testing"
)

func TestAppendOnlyLockFreeIteratorLeaseResetCoordination(t *testing.T) {
	// Exercise concurrent iterator open/close racing with Reset() across many
	// iterations to verify zero missed wakeups and zero races under -race.
	for round := 0; round < 64; round++ {
		m := NewAppendOnlyWithEntryCapacity(64)
		for i := 0; i < 32; i++ {
			m.Set([]byte(fmt.Sprintf("k/%04d", i)), []byte("v"))
		}
		m.Freeze()

		const readers = 4
		opened := make(chan struct{}, readers)
		release := make(chan struct{})
		var wg sync.WaitGroup
		for r := 0; r < readers; r++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				it := m.NewIterator(nil, nil)
				opened <- struct{}{}
				<-release
				if err := it.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			}()
		}
		for r := 0; r < readers; r++ {
			<-opened
		}

		resetDone := make(chan struct{})
		go func() {
			m.Reset()
			close(resetDone)
		}()

		close(release)
		wg.Wait()
		<-resetDone
		if got := m.iteratorLeases.Load(); got != 0 {
			t.Fatalf("round %d: iteratorLeases = %d after Reset, want 0", round, got)
		}
		if got := m.iteratorLeaseWaiters.Load(); got != 0 {
			t.Fatalf("round %d: iteratorLeaseWaiters = %d after Reset, want 0", round, got)
		}
	}
}

func BenchmarkAppendOnlyFrozenIterOpenCloseParallel(b *testing.B) {
	m := NewAppendOnlyWithEntryCapacity(1024)
	for i := 0; i < 1024; i++ {
		seq := (i * 197) % 1024
		m.Set([]byte(fmt.Sprintf("tenant:%02d/key:%06d", seq%8, seq)), []byte("val"))
	}
	m.Freeze()
	// Warm frozen snapshot.
	it := m.NewIterator(nil, nil)
	_ = it.Close()

	start := []byte("tenant:03/key:000100")
	end := []byte("tenant:03/key:000200")
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			it := m.NewIterator(start, end)
			_ = it.Close()
		}
	})
}
