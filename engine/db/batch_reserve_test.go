package db

import (
	"bytes"
	"fmt"
	"math"
	"runtime"
	"sync"
	"testing"

	"treedb.dev/engine/batch"
	"treedb.dev/engine/page"
)

func testBatchEntriesCap(inner *batch.Batch) int {
	if inner == nil {
		return 0
	}
	return inner.EntriesCap()
}

func TestBatchReserveForwardsToInternalBatch(t *testing.T) {
	internal := batch.New(nil, page.DefaultInlineThreshold)
	b := &Batch{batch: internal}

	const reserveHint = 256
	b.Reserve(reserveHint)

	if got := testBatchEntriesCap(internal); got < reserveHint {
		t.Fatalf("internal batch cap=%d want >= %d", got, reserveHint)
	}
}

func TestBatchReserveNilSafe(t *testing.T) {
	var b *Batch
	b.Reserve(64)

	b = &Batch{}
	b.Reserve(64)
}

func TestNormalizePublicBatchReserveHint_PreservesSmallEntryHints(t *testing.T) {
	const hint = 512
	if got := NormalizePublicBatchReserveHint(hint); got != hint {
		t.Fatalf("NormalizePublicBatchReserveHint(%d)=%d want %d", hint, got, hint)
	}
}

func TestNormalizePublicBatchReserveHint_ConvertsLargeByteBudgets(t *testing.T) {
	const sizeHint = 100_000
	want := sizeHint / publicBatchHintApproxBytesPerEntry
	if sizeHint%publicBatchHintApproxBytesPerEntry != 0 {
		want++
	}
	if got := NormalizePublicBatchReserveHint(sizeHint); got != want {
		t.Fatalf("NormalizePublicBatchReserveHint(%d)=%d want %d", sizeHint, got, want)
	}
}

func TestNormalizePublicBatchReserveHint_HandlesEdgeCases(t *testing.T) {
	if got := NormalizePublicBatchReserveHint(-1); got != 0 {
		t.Fatalf("NormalizePublicBatchReserveHint(-1)=%d want 0", got)
	}
	if got := NormalizePublicBatchReserveHint(0); got != 0 {
		t.Fatalf("NormalizePublicBatchReserveHint(0)=%d want 0", got)
	}
	if got := NormalizePublicBatchReserveHint(math.MaxInt); got != publicBatchHintNormalizedEntryCap {
		t.Fatalf("NormalizePublicBatchReserveHint(maxint)=%d want %d", got, publicBatchHintNormalizedEntryCap)
	}
}

func TestNewBatchWithSize_NormalizesLargePublicHint(t *testing.T) {
	db := &DB{}
	want := NormalizePublicBatchReserveHint(100_000)
	b := db.NewBatchWithSize(100_000).(*Batch)
	defer func() { _ = b.Close() }()

	got := testBatchEntriesCap(b.batch)
	if got < want {
		t.Fatalf("internal batch cap=%d want >= %d", got, want)
	}
	if got >= 100_000 {
		t.Fatalf("internal batch cap=%d want < %d", got, 100_000)
	}
}

func TestNewBatchWithEntryReserve_PreservesExplicitEntryCounts(t *testing.T) {
	db := &DB{}
	const reserveHint = publicBatchHintExactEntryReserveMax + 1
	b := db.newBatchWithEntryReserve(reserveHint).(*Batch)
	defer func() { _ = b.Close() }()

	if got := testBatchEntriesCap(b.batch); got < reserveHint {
		t.Fatalf("internal batch cap=%d want >= %d", got, reserveHint)
	}
}

func TestNewPhysicalBatchWithSize_ReusesLargeEntriesAcrossGC(t *testing.T) {
	db := &DB{}
	db.policy.InlineThreshold = page.DefaultInlineThreshold
	const size = 8192

	b1 := db.NewPhysicalBatchWithSize(size).(*Batch)
	if got := testBatchEntriesCap(b1.batch); got < size {
		t.Fatalf("first batch cap=%d want >= %d", got, size)
	}
	k1 := []byte("alpha-key-0001")
	v1 := []byte("alpha-val-0001")
	if err := b1.SetView(k1, v1); err != nil {
		t.Fatalf("b1.SetView: %v", err)
	}
	inner1 := b1.batch
	if err := b1.Close(); err != nil {
		t.Fatalf("b1.Close: %v", err)
	}

	runtime.GC()
	runtime.GC()

	b2 := db.NewPhysicalBatchWithSize(size).(*Batch)
	defer func() { _ = b2.Close() }()

	if b2.batch != inner1 {
		t.Fatalf("expected large physical batch backing %p to survive GC and be reused, got %p", inner1, b2.batch)
	}
	if got := testBatchEntriesCap(b2.batch); got < size {
		t.Fatalf("reused batch cap=%d want >= %d", got, size)
	}

	// Verify zero key/value alias leaks from b1 into b2.
	k2 := []byte("beta-key-0002")
	v2 := []byte("beta-val-0002")
	if err := b2.SetView(k2, v2); err != nil {
		t.Fatalf("b2.SetView: %v", err)
	}
	var replayed []batch.Entry
	if err := b2.Replay(func(e batch.Entry) error {
		replayed = append(replayed, e)
		return nil
	}); err != nil {
		t.Fatalf("b2.Replay: %v", err)
	}
	if len(replayed) != 1 || !bytes.Equal(replayed[0].Key, k2) || !bytes.Equal(replayed[0].Value, v2) {
		t.Fatalf("unexpected replayed entries after reuse: %+v", replayed)
	}
}

func TestNewPhysicalBatchWithSize_ConcurrentGCReuse(t *testing.T) {
	db := &DB{}
	db.policy.InlineThreshold = page.DefaultInlineThreshold
	const (
		workers = 8
		iters   = 24
		size    = 8192
	)
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				b := db.NewPhysicalBatchWithSize(size).(*Batch)
				k := []byte(fmt.Sprintf("w%02d-i%03d", id, i))
				v := []byte(fmt.Sprintf("val-%02d-%03d", id, i))
				if err := b.SetView(k, v); err != nil {
					t.Errorf("SetView: %v", err)
					_ = b.Close()
					return
				}
				if b.batch.Len() != 1 || b.batch.EntriesCap() < size {
					t.Errorf("unexpected len=%d cap=%d", b.batch.Len(), b.batch.EntriesCap())
					_ = b.Close()
					return
				}
				if err := b.Close(); err != nil {
					t.Errorf("Close: %v", err)
					return
				}
				if id == 0 && i%6 == 0 {
					runtime.GC()
				}
			}
		}(w)
	}
	wg.Wait()
}

func BenchmarkNewPhysicalBatchWithSize8192(b *testing.B) {
	db := &DB{}
	db.policy.InlineThreshold = page.DefaultInlineThreshold
	keys := make([][]byte, 64)
	vals := make([][]byte, 64)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("bench-key-%08d", i))
		vals[i] = bytes.Repeat([]byte{'v'}, 64)
	}
	// Warm once.
	warm := db.NewPhysicalBatchWithSize(8192)
	_ = warm.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		pb := db.NewPhysicalBatchWithSize(8192).(*Batch)
		for j := range keys {
			if err := pb.SetView(keys[j], vals[j]); err != nil {
				b.Fatal(err)
			}
		}
		if err := pb.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkNewPhysicalBatchWithSize8192_AcrossGC(b *testing.B) {
	db := &DB{}
	db.policy.InlineThreshold = page.DefaultInlineThreshold
	key := []byte("bench-key-00000001")
	val := bytes.Repeat([]byte{'v'}, 64)

	// Warm once.
	warm := db.NewPhysicalBatchWithSize(8192)
	_ = warm.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		runtime.GC()
		pb := db.NewPhysicalBatchWithSize(8192).(*Batch)
		if err := pb.SetView(key, val); err != nil {
			b.Fatal(err)
		}
		if err := pb.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
