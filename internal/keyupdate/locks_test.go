package keyupdate

import (
	"testing"

	"github.com/cespare/xxhash/v2"
)

func TestGuardUnlockZeroValueNoop(t *testing.T) {
	var guard Guard
	guard.Unlock()
}

func TestLockSerializesSameKey(t *testing.T) {
	var locks Locks
	key := []byte("same-key")

	first := locks.Lock(key)
	idx := xxhash.Sum64(key) & (stripes - 1)
	if locks.stripes[idx].TryLock() {
		locks.stripes[idx].Unlock()
		first.Unlock()
		t.Fatal("stripe for same key was not locked")
	}
	first.Unlock()

	second := locks.Lock(key)
	second.Unlock()
}

func TestLockUnlockNoAlloc(t *testing.T) {
	var locks Locks
	key := []byte("hot-key")
	allocs := testing.AllocsPerRun(1000, func() {
		guard := locks.Lock(key)
		guard.Unlock()
	})
	if allocs != 0 {
		t.Fatalf("Lock/Unlock allocs = %v, want 0", allocs)
	}
}

func TestLockUnlockWithDeferNoAlloc(t *testing.T) {
	var locks Locks
	key := []byte("hot-key")
	allocs := testing.AllocsPerRun(1000, func() {
		lockUnlockWithDefer(&locks, key)
	})
	if allocs != 0 {
		t.Fatalf("deferred Lock/Unlock allocs = %v, want 0", allocs)
	}
}

func lockUnlockWithDefer(locks *Locks, key []byte) {
	guard := locks.Lock(key)
	defer guard.Unlock()
}

func TestLockHashMatchesLockStripe(t *testing.T) {
	var nilLocks *Locks
	nilLocks.Lock([]byte("nil")).Unlock()
	nilLocks.LockHash(12345).Unlock()

	var locks Locks
	for i := 0; i < 512; i++ {
		key := []byte{byte(i), byte(i >> 8), 'k', byte(i * 31)}
		hash := xxhash.Sum64(key)
		g := locks.LockHash(hash)
		wantIdx := hash & (stripes - 1)
		if g.index != wantIdx {
			g.Unlock()
			t.Fatalf("LockHash(%d) index=%d want=%d", i, g.index, wantIdx)
		}
		if locks.stripes[wantIdx].TryLock() {
			locks.stripes[wantIdx].Unlock()
			g.Unlock()
			t.Fatalf("LockHash(%d) did not lock stripe %d", i, wantIdx)
		}
		g.Unlock()

		g2 := locks.Lock(key)
		if g2.index != wantIdx {
			g2.Unlock()
			t.Fatalf("Lock(%d) index=%d want=%d", i, g2.index, wantIdx)
		}
		g2.Unlock()
	}

	hash := xxhash.Sum64([]byte("hot-key"))
	allocs := testing.AllocsPerRun(1000, func() {
		g := locks.LockHash(hash)
		g.Unlock()
	})
	if allocs != 0 {
		t.Fatalf("LockHash/Unlock allocs=%v want 0", allocs)
	}
}

func BenchmarkLockUnlock(b *testing.B) {
	var locks Locks
	key := []byte("hot-key")
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		guard := locks.Lock(key)
		guard.Unlock()
	}
}

func BenchmarkLockUnlockParallel(b *testing.B) {
	var locks Locks
	key := []byte("hot-key")
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			guard := locks.Lock(key)
			guard.Unlock()
		}
	})
}
