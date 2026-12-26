package crypto

import (
	"bytes"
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

func w19CryptoAssertAccounting(t *testing.T, fc *FrameCipher) (retainedBytes, retainedCount int) {
	t.Helper()
	fc.scratchMu.Lock()
	defer fc.scratchMu.Unlock()

	var sumBytes, sumCount int
	for idx := range fc.bufBuckets {
		minCap := 1 << (idx + scratchMinClassShift)
		b := fc.bufBuckets[idx]
		for j, s := range b {
			if s == nil {
				t.Fatalf("bucket %d slot %d is unexpectedly nil", idx, j)
			}
			if cap(s) < minCap || cap(s) > maxPooledScratchCap {
				t.Fatalf("bucket %d slot %d cap=%d out of [%d, %d]", idx, j, cap(s), minCap, maxPooledScratchCap)
			}
			if len(s) != 0 {
				t.Fatalf("bucket %d slot %d len=%d, want 0", idx, j, len(s))
			}
			sumBytes += cap(s)
			sumCount++
		}
		// Ensure popped slots beyond len do not retain slice references.
		for j := len(b); j < cap(b); j++ {
			if b[:cap(b)][j] != nil {
				t.Fatalf("bucket %d popped slot %d retained non-nil slice", idx, j)
			}
		}
	}
	if sumBytes != fc.retainedScratchBytes {
		t.Fatalf("retainedScratchBytes=%d != bucket sum %d", fc.retainedScratchBytes, sumBytes)
	}
	if sumCount != fc.retainedScratchCount {
		t.Fatalf("retainedScratchCount=%d != bucket count %d", fc.retainedScratchCount, sumCount)
	}
	if fc.retainedScratchBytes < 0 || fc.retainedScratchBytes > maxPooledScratchTotalBytes {
		t.Fatalf("retainedScratchBytes=%d out of [0, %d]", fc.retainedScratchBytes, maxPooledScratchTotalBytes)
	}
	if fc.retainedScratchCount < 0 || fc.retainedScratchCount > maxPooledScratchEntries {
		t.Fatalf("retainedScratchCount=%d out of [0, %d]", fc.retainedScratchCount, maxPooledScratchEntries)
	}
	return sumBytes, sumCount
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
	w19CryptoAssertAccounting(t, &zeroFC)
	zb2 := zeroFC.GetScratch(100)
	if len(zb2) != 0 || cap(zb2) < 100 {
		t.Fatalf("zero GetScratch(100) reuse len=%d cap=%d, want len=0 cap>=100", len(zb2), cap(zb2))
	}
	zeroFC.PutScratch(zb2)
	zeroFC.PutScratch(nil)
	zeroFC.PutScratch(make([]byte, 0))
	zeroFC.PutScratch(make([]byte, 0, maxPooledScratchCap+1))
	w19CryptoAssertAccounting(t, &zeroFC)
}

func TestW19CryptoScratchOpenFrameNonPowerOfTwoReturn(t *testing.T) {
	fc := w19CryptoNewCipher(t)
	sizes := []int{1, 13, 300, 1500, 4095, 4096, 4097, 8191, 12345}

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
		w19CryptoAssertAccounting(t, fc)

		// Next request for strictly larger capacity must never receive the smaller buffer.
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
		w19CryptoAssertAccounting(t, fc)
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

	retainedBytes, retainedCount := w19CryptoAssertAccounting(t, fc)
	if retainedBytes != 0 || retainedCount != 0 {
		t.Fatalf("oversize/empty PutScratch retained bytes=%d count=%d, want 0/0", retainedBytes, retainedCount)
	}

	// Exact boundary at maxPooledScratchCap remains valid and reusable.
	edge := fc.GetScratch(maxPooledScratchCap)
	if len(edge) != 0 || cap(edge) < maxPooledScratchCap {
		t.Fatalf("GetScratch(%d) len=%d cap=%d", maxPooledScratchCap, len(edge), cap(edge))
	}
	fc.PutScratch(edge)
	retainedBytes, retainedCount = w19CryptoAssertAccounting(t, fc)
	if retainedBytes != maxPooledScratchCap || retainedCount != 1 {
		t.Fatalf("max boundary retained bytes=%d count=%d, want %d/1", retainedBytes, retainedCount, maxPooledScratchCap)
	}
	edgeReuse := fc.GetScratch(maxPooledScratchCap)
	if len(edgeReuse) != 0 || cap(edgeReuse) < maxPooledScratchCap {
		t.Fatalf("GetScratch(%d) reuse len=%d cap=%d", maxPooledScratchCap, len(edgeReuse), cap(edgeReuse))
	}
	retainedBytes, retainedCount = w19CryptoAssertAccounting(t, fc)
	if retainedBytes != 0 || retainedCount != 0 {
		t.Fatalf("after pop retained bytes=%d count=%d, want 0/0", retainedBytes, retainedCount)
	}
	fc.PutScratch(edgeReuse)
	w19CryptoAssertAccounting(t, fc)
}

func TestW19CryptoScratchBucketInvariantsAndSlotClearing(t *testing.T) {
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

	fc := w19CryptoNewCipher(t)
	floorIdx := scratchClassShiftFloor(1500) - scratchMinClassShift
	ceilIdx := scratchClassShiftCeil(1500) - scratchMinClassShift
	if floorIdx == ceilIdx {
		t.Fatalf("expected distinct floor/ceil buckets for 1500, got %d", floorIdx)
	}

	// Hit path: non-power-of-two buffer (cap=1500) goes into floor bucket
	// (10 => 1024), never into ceil bucket (11 => 2048).
	fc.PutScratch(make([]byte, 12, 1500))
	if got := len(fc.bufBuckets[ceilIdx]); got != 0 {
		t.Fatalf("non-power-of-two cap=1500 leaked into ceil bucket %d (len=%d)", ceilIdx, got)
	}
	if got := len(fc.bufBuckets[floorIdx]); got != 1 {
		t.Fatalf("non-power-of-two cap=1500 floor bucket %d len=%d, want 1", floorIdx, got)
	}
	w19CryptoAssertAccounting(t, fc)

	hit := fc.GetScratch(1024)
	if len(hit) != 0 || cap(hit) != 1500 {
		t.Fatalf("hit len=%d cap=%d, want len=0 cap=1500", len(hit), cap(hit))
	}
	retainedBytes, retainedCount := w19CryptoAssertAccounting(t, fc)
	if retainedBytes != 0 || retainedCount != 0 {
		t.Fatalf("after hit pop retained bytes=%d count=%d, want 0/0", retainedBytes, retainedCount)
	}

	// Miss path: inject undersized buffer into bucket 10 and request 1024.
	// Slot must still be cleared to nil and accounting decremented cleanly.
	fc.scratchMu.Lock()
	fc.bufBuckets[floorIdx] = append(fc.bufBuckets[floorIdx], make([]byte, 0, 64))
	fc.retainedScratchBytes += 64
	fc.retainedScratchCount++
	fc.scratchMu.Unlock()

	miss := fc.GetScratch(1024)
	if len(miss) != 0 || cap(miss) < 1024 {
		t.Fatalf("miss len=%d cap=%d, want len=0 cap>=1024", len(miss), cap(miss))
	}
	fc.scratchMu.Lock()
	if len(fc.bufBuckets[floorIdx]) != 0 {
		t.Fatalf("miss path left bucket len=%d, want 0", len(fc.bufBuckets[floorIdx]))
	}
	if cap(fc.bufBuckets[floorIdx]) > 0 && fc.bufBuckets[floorIdx][:cap(fc.bufBuckets[floorIdx])][0] != nil {
		t.Fatalf("miss path retained non-nil slice in popped slot")
	}
	if fc.retainedScratchBytes != 0 || fc.retainedScratchCount != 0 {
		t.Fatalf("miss path accounting bytes=%d count=%d, want 0/0", fc.retainedScratchBytes, fc.retainedScratchCount)
	}
	fc.scratchMu.Unlock()
}

func TestW19CryptoScratchTotalByteBudget(t *testing.T) {
	// 1. Descending sizes starting at maxPooledScratchCap (4 MiB) down to 1 B:
	// the first 4 MiB buffer fills the shared budget; all smaller returns drop.
	fc := w19CryptoNewCipher(t)
	for shift := scratchMaxClassShift; shift >= scratchMinClassShift; shift-- {
		fc.PutScratch(make([]byte, 0, 1<<shift))
		w19CryptoAssertAccounting(t, fc)
	}
	retainedBytes, retainedCount := w19CryptoAssertAccounting(t, fc)
	if retainedBytes != maxPooledScratchTotalBytes || retainedCount != 1 {
		t.Fatalf("descending from 4MiB: retained bytes=%d count=%d, want %d/1",
			retainedBytes, retainedCount, maxPooledScratchTotalBytes)
	}

	// 2. Descending sizes starting at 2 MiB down to 1 B fit (sum = 4 MiB - 1 B);
	// one extra 1 B buffer reaches exact 4 MiB, and any further buffer drops.
	fc2 := w19CryptoNewCipher(t)
	for shift := scratchMaxClassShift - 1; shift >= scratchMinClassShift; shift-- {
		fc2.PutScratch(make([]byte, 0, 1<<shift))
		w19CryptoAssertAccounting(t, fc2)
	}
	retainedBytes, _ = w19CryptoAssertAccounting(t, fc2)
	if retainedBytes != maxPooledScratchTotalBytes-1 {
		t.Fatalf("descending from 2MiB: retained bytes=%d, want %d", retainedBytes, maxPooledScratchTotalBytes-1)
	}
	fc2.PutScratch(make([]byte, 0, 1))
	retainedBytes, _ = w19CryptoAssertAccounting(t, fc2)
	if retainedBytes != maxPooledScratchTotalBytes {
		t.Fatalf("after exact fill: retained bytes=%d, want %d", retainedBytes, maxPooledScratchTotalBytes)
	}
	fc2.PutScratch(make([]byte, 0, 1))
	retainedBytes, _ = w19CryptoAssertAccounting(t, fc2)
	if retainedBytes != maxPooledScratchTotalBytes {
		t.Fatalf("after overflow drop: retained bytes=%d, want %d", retainedBytes, maxPooledScratchTotalBytes)
	}

	// 3. Entry cap bounds slice-header overhead for adversarial tiny buffers.
	fcTiny := w19CryptoNewCipher(t)
	for i := 0; i < maxPooledScratchEntries+128; i++ {
		fcTiny.PutScratch(make([]byte, 0, 1))
	}
	retainedBytes, retainedCount = w19CryptoAssertAccounting(t, fcTiny)
	if retainedCount != maxPooledScratchEntries || retainedBytes != maxPooledScratchEntries {
		t.Fatalf("tiny entry cap: retained bytes=%d count=%d, want %d/%d",
			retainedBytes, retainedCount, maxPooledScratchEntries, maxPooledScratchEntries)
	}

	// 4. Concurrent mixed/descending returns preserve exact accounting & budget.
	fcConc := w19CryptoNewCipher(t)
	sizes := []int{1 << 20, 512 << 10, 262144, 131072, 65536, 32768, 12345, 4096, 1500, 300, 64}
	const goroutines = 16
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func(gid int) {
			defer wg.Done()
			for round := 0; round < 50; round++ {
				for i, sz := range sizes {
					req := sizes[(i+gid+round)%len(sizes)]
					b := fcConc.GetScratch(req)
					if cap(b) < req {
						t.Errorf("GetScratch(%d) cap=%d", req, cap(b))
						return
					}
					if sz%3 == 0 && cap(b) < maxPooledScratchCap {
						b = make([]byte, 0, sz)
					}
					fcConc.PutScratch(b)
				}
			}
		}(g)
	}
	wg.Wait()
	w19CryptoAssertAccounting(t, fcConc)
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
	w19CryptoAssertAccounting(t, fc)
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
