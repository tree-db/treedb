package crypto

import (
	"bytes"
	"runtime/debug"
	"sync"
	"testing"
)

func w19CryptoNewCipher(t testing.TB) *FrameCipher {
	t.Helper()
	ring, err := NewSingleKeyRing(1, testKey(0x33))
	if err != nil {
		t.Fatalf("NewSingleKeyRing: %v", err)
	}
	fc, err := NewFrameCipher(ring)
	if err != nil {
		t.Fatalf("NewFrameCipher: %v", err)
	}
	return fc
}

func w19CryptoSealPayload(t testing.TB, fc *FrameCipher, size int, offset uint64) (plain, sealed, aad []byte) {
	t.Helper()
	plain = bytes.Repeat([]byte("w19-crypto-"), (size/11)+1)[:size]
	aad = AppendValueLogAAD(nil, 19, offset)
	var err error
	sealed, err = fc.SealFrame(nil, plain, aad)
	if err != nil {
		t.Fatalf("SealFrame(size=%d): %v", size, err)
	}
	return plain, sealed, aad
}

func TestW19CryptoScratchNilAndZeroValue(t *testing.T) {
	var nilFC *FrameCipher
	if got := nilFC.GetScratch(0); got != nil {
		t.Fatalf("nil GetScratch(0) = %v, want nil", got)
	}
	if got := nilFC.GetScratch(-16); got != nil {
		t.Fatalf("nil GetScratch(-16) = %v, want nil", got)
	}
	nilBuf := nilFC.GetScratch(123)
	if len(nilBuf) != 0 || cap(nilBuf) < 123 {
		t.Fatalf("nil GetScratch(123) len=%d cap=%d, want len=0 cap>=123", len(nilBuf), cap(nilBuf))
	}
	nilFC.PutScratch(nilBuf)
	nilFC.PutScratch(nil)
	nilFC.PutScratch(make([]byte, 0, maxPooledScratchCap+1))

	var zeroFC FrameCipher
	if got := zeroFC.GetScratch(0); got != nil {
		t.Fatalf("zero GetScratch(0) = %v, want nil", got)
	}
	if got := zeroFC.GetScratch(-5); got != nil {
		t.Fatalf("zero GetScratch(-5) = %v, want nil", got)
	}
	zb1 := zeroFC.GetScratch(100)
	if len(zb1) != 0 || cap(zb1) < 100 {
		t.Fatalf("zero GetScratch(100) len=%d cap=%d, want len=0 cap>=100", len(zb1), cap(zb1))
	}
	zeroFC.PutScratch(zb1)
	zb2 := zeroFC.GetScratch(100)
	if len(zb2) != 0 || cap(zb2) < 100 {
		t.Fatalf("zero GetScratch(100) reuse len=%d cap=%d, want len=0 cap>=100", len(zb2), cap(zb2))
	}
	zeroFC.PutScratch(zb2)
	zeroFC.PutScratch(nil)
	zeroFC.PutScratch(make([]byte, 0))
	zeroFC.PutScratch(make([]byte, 0, maxPooledScratchCap+1))
}

func TestW19CryptoScratchOpenFrameNonPowerOfTwoReturn(t *testing.T) {
	fc := w19CryptoNewCipher(t)
	sizes := []int{1, 13, 300, 1500, 4095, 4096, 4097, 8191, 12345}

	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)

	for i, sz := range sizes {
		plain, sealed, aad := w19CryptoSealPayload(t, fc, sz, uint64(i*4096))

		// Simulate OpenFrame growing a smaller borrowed dst to exact non-power-of-two need.
		decBuf := make([]byte, 0, 16)
		opened, err := fc.OpenFrame(decBuf[:0], sealed, aad)
		if err != nil {
			t.Fatalf("size=%d OpenFrame: %v", sz, err)
		}
		if !bytes.Equal(opened, plain) {
			t.Fatalf("size=%d plaintext mismatch", sz)
		}
		returnedCap := cap(opened)
		fc.PutScratch(opened)

		// Next request for strictly larger power-of-two must never receive the smaller buffer.
		want := returnedCap + 1
		if want <= maxPooledScratchCap {
			got := fc.GetScratch(want)
			if len(got) != 0 || cap(got) < want {
				t.Fatalf("size=%d GetScratch(%d) len=%d cap=%d", sz, want, len(got), cap(got))
			}
			fc.PutScratch(got)
		}

		// Request matching returnedCap (or smaller) must always succeed with len=0 and cap>=req.
		gotExact := fc.GetScratch(returnedCap)
		if len(gotExact) != 0 || cap(gotExact) < returnedCap {
			t.Fatalf("size=%d GetScratch(%d) len=%d cap=%d", sz, returnedCap, len(gotExact), cap(gotExact))
		}
		fc.PutScratch(gotExact)
	}
}

func TestW19CryptoScratchOversizeBypass(t *testing.T) {
	fc := w19CryptoNewCipher(t)

	over := maxPooledScratchCap + 1
	buf := fc.GetScratch(over)
	if len(buf) != 0 || cap(buf) < over {
		t.Fatalf("GetScratch(%d) len=%d cap=%d", over, len(buf), cap(buf))
	}
	fc.PutScratch(buf)
	fc.PutScratch(nil)
	fc.PutScratch(make([]byte, 0))

	// Exact boundary at maxPooledScratchCap remains valid and usable.
	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)

	if v := fc.bufPools[scratchMaxClassShift-scratchMinClassShift].Get(); v != nil {
		t.Fatalf("oversize PutScratch populated max bucket: %v", v)
	}

	edge := fc.GetScratch(maxPooledScratchCap)
	if len(edge) != 0 || cap(edge) < maxPooledScratchCap {
		t.Fatalf("GetScratch(%d) len=%d cap=%d", maxPooledScratchCap, len(edge), cap(edge))
	}
	fc.PutScratch(edge)
	edgeReuse := fc.GetScratch(maxPooledScratchCap)
	if len(edgeReuse) != 0 || cap(edgeReuse) < maxPooledScratchCap {
		t.Fatalf("GetScratch(%d) reuse len=%d cap=%d", maxPooledScratchCap, len(edgeReuse), cap(edgeReuse))
	}
	fc.PutScratch(edgeReuse)
}

func TestW19CryptoScratchBucketInvariantsAndWrapperClearing(t *testing.T) {
	// Verify ceil/floor bucket shift math across boundaries.
	checkSizes := []int{
		1, 2, 3, 4, 5, 63, 64, 65,
		1023, 1024, 1025, 1500, 4095, 4096, 4097,
		maxPooledScratchCap - 1, maxPooledScratchCap,
	}
	for _, sz := range checkSizes {
		ceilShift := scratchClassShiftCeil(sz)
		floorShift := scratchClassShiftFloor(sz)
		if ceilShift < scratchMinClassShift || ceilShift > scratchMaxClassShift {
			t.Fatalf("sz=%d ceilShift=%d out of range", sz, ceilShift)
		}
		if floorShift < scratchMinClassShift || floorShift > scratchMaxClassShift {
			t.Fatalf("sz=%d floorShift=%d out of range", sz, floorShift)
		}
		if (1 << ceilShift) < sz {
			t.Fatalf("sz=%d 1<<ceilShift=%d < sz", sz, 1<<ceilShift)
		}
		if (1 << floorShift) > sz {
			t.Fatalf("sz=%d 1<<floorShift=%d > sz", sz, 1<<floorShift)
		}
	}

	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)

	fc := w19CryptoNewCipher(t)

	floorIdx := scratchClassShiftFloor(1500) - scratchMinClassShift
	ceilIdx := scratchClassShiftCeil(1500) - scratchMinClassShift
	if floorIdx == ceilIdx {
		t.Fatalf("expected distinct floor/ceil buckets for 1500, got %d", floorIdx)
	}

	// Hit path: non-power-of-two buffer (cap=1500) must go into floor bucket
	// (10 => 1024), never into ceil bucket (11 => 2048). Loop accommodates
	// sync.Pool random drops under -race while succeeding on attempt 0 otherwise.
	hitObserved := false
	hitWrapperReturned := false
	for attempt := 0; attempt < 64 && (!hitObserved || !hitWrapperReturned); attempt++ {
		fc.PutScratch(make([]byte, 12, 1500))
		if v := fc.bufPools[ceilIdx].Get(); v != nil {
			t.Fatalf("non-power-of-two cap=1500 leaked into ceil bucket %d", ceilIdx)
		}
		hit := fc.GetScratch(1024)
		if len(hit) != 0 || cap(hit) < 1024 {
			t.Fatalf("hit len=%d cap=%d, want len=0 cap>=1024", len(hit), cap(hit))
		}
		if cap(hit) == 1500 {
			hitObserved = true
			if v := fc.wrapperPool.Get(); v != nil {
				ws := v.(*bufScratch)
				if ws.buf != nil {
					t.Fatalf("hit path left non-nil s.buf (cap=%d) in wrapperPool", cap(ws.buf))
				}
				hitWrapperReturned = true
			}
		}
	}
	if !hitObserved {
		t.Fatalf("expected non-power-of-two cap=1500 to be reused from floor bucket %d", floorIdx)
	}
	if !hitWrapperReturned {
		t.Fatalf("hit path did not return cleared wrapper to wrapperPool")
	}

	// Miss path: inject undersized buffer into bucket 10 and request 1024.
	// Wrapper must still be cleared (s.buf == nil) and returned to wrapperPool.
	fcMiss := w19CryptoNewCipher(t)
	var injected []*bufScratch
	missObserved := false
	missWrapperReturned := false
	for attempt := 0; attempt < 64 && (!missObserved || !missWrapperReturned); attempt++ {
		undersized := &bufScratch{buf: make([]byte, 0, 64)}
		injected = append(injected, undersized)
		fcMiss.bufPools[floorIdx].Put(undersized)
		miss := fcMiss.GetScratch(1024)
		if len(miss) != 0 || cap(miss) < 1024 {
			t.Fatalf("miss len=%d cap=%d, want len=0 cap>=1024", len(miss), cap(miss))
		}
		for _, w := range injected {
			if w.buf == nil {
				missObserved = true
				break
			}
		}
		if v := fcMiss.wrapperPool.Get(); v != nil {
			ws := v.(*bufScratch)
			if ws.buf != nil {
				t.Fatalf("miss path left non-nil s.buf (cap=%d) in wrapperPool", cap(ws.buf))
			}
			for _, w := range injected {
				if ws == w {
					missWrapperReturned = true
					break
				}
			}
		}
	}
	if !missObserved {
		t.Fatalf("miss path did not clear undersized wrapper s.buf")
	}
	if !missWrapperReturned {
		t.Fatalf("miss path did not return cleared wrapper to wrapperPool")
	}
}

func TestW19CryptoScratchConcurrentRoundTrips(t *testing.T) {
	fc := w19CryptoNewCipher(t)

	type sample struct {
		plain  []byte
		sealed []byte
		aad    []byte
	}
	sampleSizes := []int{17, 255, 1024, 1500, 4096, 4123, 16385}
	samples := make([]sample, len(sampleSizes))
	for i, sz := range sampleSizes {
		p, s, a := w19CryptoSealPayload(t, fc, sz, uint64(i*8192))
		samples[i] = sample{plain: p, sealed: s, aad: a}
	}

	const goroutines = 16
	const iters = 300
	var wg sync.WaitGroup
	errCh := make(chan error, goroutines)
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				idx := (gid + i) % len(samples)
				sm := samples[idx]

				// Mix normal GetScratch, undersized OpenFrame growth, zero, and oversize calls.
				if i%31 == 0 {
					over := fc.GetScratch(maxPooledScratchCap + 64)
					if cap(over) < maxPooledScratchCap+64 {
						t.Errorf("oversize cap=%d", cap(over))
						return
					}
					fc.PutScratch(over)
				}
				if i%23 == 0 {
					if got := fc.GetScratch(0); got != nil {
						t.Errorf("GetScratch(0) = %v, want nil", got)
						return
					}
				}

				req := len(sm.sealed)
				if i%3 == 0 {
					// Deliberately request smaller than plaintext to force OpenFrame exact growth.
					req = 8
				}
				dec := fc.GetScratch(req)
				out, err := fc.OpenFrame(dec[:0], sm.sealed, sm.aad)
				if err != nil {
					fc.PutScratch(dec)
					errCh <- err
					return
				}
				if !bytes.Equal(out, sm.plain) {
					fc.PutScratch(out)
					t.Errorf("gid=%d iter=%d size=%d plaintext mismatch", gid, i, len(sm.plain))
					return
				}
				fc.PutScratch(out)
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent OpenFrame error: %v", err)
	}
}

func BenchmarkW19FrameCipherScratchRoundTrip(b *testing.B) {
	sizes := []struct {
		name string
		size int
	}{
		{name: "300B", size: 300},
		{name: "1500B", size: 1500},
		{name: "4096B", size: 4096},
		{name: "65536B", size: 65536},
	}
	for _, tc := range sizes {
		b.Run(tc.name, func(b *testing.B) {
			fc := w19CryptoNewCipher(b)
			// Warm up the target bucket before timing.
			buf := fc.GetScratch(tc.size)
			fc.PutScratch(buf)

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				s := fc.GetScratch(tc.size)
				if cap(s) < tc.size {
					b.Fatalf("cap=%d want >= %d", cap(s), tc.size)
				}
				fc.PutScratch(s)
			}
		})
	}
}
