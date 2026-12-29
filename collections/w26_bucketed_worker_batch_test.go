package collections

import (
	"math"
	"runtime"
	"testing"

	"treedb.dev/engine/batch"
)

func TestW26_BucketNativeBuildWorkerEntries(t *testing.T) {
	cases := []struct {
		capEntries uint64
		want       int
	}{
		{0, 0},
		{1, 0},
		{nativeBuildBatchEntries - 1, 0},
		{nativeBuildBatchEntries, 0},
		{nativeBuildBatchEntries + 1, nativeBuildBatchEntries + 1},
		{400, 400},
		{511, 511},
		{512, 512},
		{600, 600},
		{640, 640},
		{1023, 1023},
		{1024, 1024},
		{4095, 4095},
		{4096, 4096},
		{4097, 4096},
		{5123, 4096},
		{8191, 4096},
		{8192, 8192},
		{12345, 8192},
		{nativeBuildMaxBatchEntries, nativeBuildMaxBatchEntries},
		{nativeBuildMaxBatchEntries + 12345, nativeBuildMaxBatchEntries},
		{math.MaxUint64, nativeBuildMaxBatchEntries},
	}

	for _, tc := range cases {
		got := bucketNativeBuildWorkerEntries(tc.capEntries)
		if got != tc.want {
			t.Fatalf("bucketNativeBuildWorkerEntries(%d) = %d, want %d", tc.capEntries, got, tc.want)
		}
		if got != 0 {
			limit := min(tc.capEntries, uint64(nativeBuildMaxBatchEntries))
			if got <= nativeBuildBatchEntries {
				t.Fatalf("bucket %d <= nativeBuildBatchEntries %d", got, nativeBuildBatchEntries)
			}
			if uint64(got) > limit {
				t.Fatalf("bucket %d > limit %d", got, limit)
			}
			if limit < uint64(batch.StrongLargeEntryBatchMinCap) {
				if uint64(got) != limit {
					t.Fatalf("below pool min: got %d, want exact %d", got, limit)
				}
			} else {
				if got&(got-1) != 0 {
					t.Fatalf("bucket %d is not a power of 2", got)
				}
				if uint64(got)*2 <= limit {
					t.Fatalf("bucket %d is not maximal prevPow2 for limit %d", got, limit)
				}
			}
		}
	}
}

func TestW26_BucketedWorkerBatchPoolReuseZeroAllocs(t *testing.T) {
	const workers = 4
	const threshold = int(^uint(0) >> 1)
	varyingMaxSources := []uint64{4500, 5123, 6789, 7999, 4096}
	wantBucket := batch.StrongLargeEntryBatchMinCap
	if wantBucket != 4096 {
		t.Fatalf("unexpected StrongLargeEntryBatchMinCap=%d", wantBucket)
	}
	wantCharge, ok := nativeWorkerDeltasCharge(workers, wantBucket)
	if !ok || wantCharge == 0 {
		t.Fatalf("nativeWorkerDeltasCharge(%d, %d) failed", workers, wantBucket)
	}

	// Drain any pre-existing batches from earlier tests in the global strong
	// freelist so warm.Close() is guaranteed a slot under the global count/byte
	// ceilings regardless of test execution order.
	drained := make([]*batch.Batch, 0, 8)
	for i := 0; i < 8; i++ {
		drained = append(drained, batch.AcquireRetainingLargeEntries(nil, threshold))
	}
	defer func() {
		for _, b := range drained {
			_ = b.Close()
		}
	}()

	// Seed the strong freelist with the exact bucketed size and verify it survives GC.
	warm := batch.AcquireBoundedRetainingLargeEntries(nil, threshold, bucketNativeBuildWorkerEntries(varyingMaxSources[0]))
	if err := warm.Close(); err != nil {
		t.Fatalf("warm.Close: %v", err)
	}
	runtime.GC()
	runtime.GC()

	for _, maxSource := range varyingMaxSources {
		entries := bucketNativeBuildWorkerEntries(maxSource)
		if entries != wantBucket {
			t.Fatalf("bucketNativeBuildWorkerEntries(%d) = %d, want %d", maxSource, entries, wantBucket)
		}
		if uint64(entries) > maxSource {
			t.Fatalf("bucket %d exceeds maxSource %d", entries, maxSource)
		}
		charge, ok := nativeWorkerDeltasCharge(workers, entries)
		if !ok || charge != wantCharge {
			t.Fatalf("workerDeltasCharge(%d, %d) = (%d, %v), want (%d, true)", workers, entries, charge, ok, wantCharge)
		}
		allocs := testing.AllocsPerRun(20, func() {
			b := batch.AcquireBoundedRetainingLargeEntries(nil, threshold, entries)
			_ = b.Close()
		})
		if allocs != 0 {
			t.Fatalf("maxSource=%d bucket=%d AcquireBoundedRetainingLargeEntries+Close allocs=%v, want 0", maxSource, entries, allocs)
		}
	}
}
