package collections

import (
	"fmt"
	"sync"
	"testing"
)

func makeWideBucketSpecs(numInt64, numString int) []ColumnStoreColumn {
	specs := make([]ColumnStoreColumn, 0, numInt64+numString)
	for i := 0; i < numInt64; i++ {
		name := fmt.Sprintf("i64_%02d", i)
		specs = append(specs, ColumnStoreColumn{
			Name:      name,
			Path:      name,
			ValueType: ColumnStoreValueInt64,
		})
	}
	for i := 0; i < numString; i++ {
		name := fmt.Sprintf("str_%02d", i)
		specs = append(specs, ColumnStoreColumn{
			Name:      name,
			Path:      name,
			ValueType: ColumnStoreValueString,
		})
	}
	return specs
}

func TestCompactSortBucketPool_TrimOversizedStringDictsRetainsFixedCols(t *testing.T) {
	const (
		numInt64  = 64
		numString = 4
		rowHint   = 4096
	)
	specs := makeWideBucketSpecs(numInt64, numString)
	b := newCompactSortBucket(specs, rowHint)
	b.ensureRowCapacity(rowHint)

	// Populate fixed-width columns and record their backing array pointers.
	origPtrs := make([]*int64, numInt64)
	for i := 0; i < numInt64; i++ {
		col := &b.cols[i]
		for r := 0; r < rowHint; r++ {
			col.i64 = append(col.i64, int64(i*10000+r))
		}
		origPtrs[i] = &col.i64[0]
	}

	// Populate idArena / idOffsets.
	for r := 0; r < rowHint; r++ {
		b.idArena = append(b.idArena, fmt.Sprintf("id-%06d", r)...)
		b.idOffsets = append(b.idOffsets, uint32(len(b.idArena)))
	}
	b.rows = rowHint

	// Populate 2 low-cardinality string columns (small dicts).
	for s := 0; s < 2; s++ {
		col := &b.cols[numInt64+s]
		for r := 0; r < rowHint; r++ {
			code, _, err := col.strDict.intern([]byte(fmt.Sprintf("small_%d_%d", s, r%8)))
			if err != nil {
				t.Fatalf("intern small string: %v", err)
			}
			col.codes = append(col.codes, code)
		}
	}
	smallDictCap0 := b.cols[numInt64+0].strDict.capacityBytes()
	smallDictCap1 := b.cols[numInt64+1].strDict.capacityBytes()
	baseCap := b.capacityBytes()

	// Spike 2 high-cardinality string columns past the retention budget.
	payload := make([]byte, 256)
	for i := range payload {
		payload[i] = 'x'
	}
	for s := 2; s < numString; s++ {
		col := &b.cols[numInt64+s]
		for r := 0; r < rowHint; r++ {
			val := fmt.Sprintf("spike_%d_%06d_%s", s, r, payload)
			code, _, err := col.strDict.intern([]byte(val))
			if err != nil {
				t.Fatalf("intern spiky string: %v", err)
			}
			col.codes = append(col.codes, code)
		}
	}

	maxRetainBytes := baseCap + 64<<10
	beforeCap := b.capacityBytes()
	if beforeCap <= maxRetainBytes {
		t.Fatalf("expected spiky bucket capacityBytes=%d > maxRetainBytes=%d", beforeCap, maxRetainBytes)
	}

	pool := newCompactSortBucketPoolWithTotalLimit(4, maxRetainBytes, maxRetainBytes*4)
	pool.release(b)

	pool.mu.Lock()
	pooledCount := len(pool.buckets)
	retainedBytes := pool.retainedBytes
	pool.mu.Unlock()

	if pooledCount != 1 {
		t.Fatalf("expected trimmed bucket to be retained in pool, got len(buckets)=%d", pooledCount)
	}
	afterCap := b.capacityBytes()
	if afterCap > maxRetainBytes {
		t.Fatalf("trimmed bucket capacityBytes=%d exceeds maxRetainBytes=%d", afterCap, maxRetainBytes)
	}
	if retainedBytes != afterCap {
		t.Fatalf("pool.retainedBytes=%d, want %d", retainedBytes, afterCap)
	}
	if b.rows != 0 {
		t.Fatalf("expected b.rows=0 after release, got %d", b.rows)
	}
	if len(b.idOffsets) != 1 || b.idOffsets[0] != 0 {
		t.Fatalf("expected idOffsets=[0], got %v", b.idOffsets)
	}
	// The 2 spiky string dicts must have been dropped; the 2 small ones retained.
	for _, s := range []int{2, 3} {
		d := &b.cols[numInt64+s].strDict
		if cap(d.arena) != 0 || cap(d.hashes) != 0 || cap(d.slots) != 0 || d.capacityBytes() > 16 {
			t.Fatalf("spiky strDict[%d] not trimmed: capBytes=%d arenaCap=%d hashesCap=%d slotsCap=%d", s, d.capacityBytes(), cap(d.arena), cap(d.hashes), cap(d.slots))
		}
	}
	if got := b.cols[numInt64+0].strDict.capacityBytes(); got != smallDictCap0 {
		t.Fatalf("small strDict[0] capacityBytes=%d, want preserved %d", got, smallDictCap0)
	}
	if got := b.cols[numInt64+1].strDict.capacityBytes(); got != smallDictCap1 {
		t.Fatalf("small strDict[1] capacityBytes=%d, want preserved %d", got, smallDictCap1)
	}

	// Re-acquire must return the same bucket and preserve all 64 int64 backing arrays.
	reused := pool.acquire(specs, rowHint)
	if reused != b {
		t.Fatalf("expected acquire to return pooled bucket")
	}
	for i := 0; i < numInt64; i++ {
		col := &reused.cols[i]
		if cap(col.i64) < rowHint {
			t.Fatalf("col[%d] cap(i64)=%d, want >= %d", i, cap(col.i64), rowHint)
		}
		if len(col.i64) != 0 {
			t.Fatalf("col[%d] len(i64)=%d, want 0", i, len(col.i64))
		}
		col.i64 = append(col.i64, 42)
		if &col.i64[0] != origPtrs[i] {
			t.Fatalf("col[%d] fixed-width int64 backing array was reallocated", i)
		}
	}

	// Verify both retained and trimmed string dicts accept fresh interns cleanly without stale hits.
	for s := 0; s < numString; s++ {
		col := &reused.cols[numInt64+s]
		if col.strDict.count() != 0 {
			t.Fatalf("str[%d] dict count=%d after reuse, want 0", s, col.strDict.count())
		}
		code0, added0, err := col.strDict.intern([]byte("fresh_alpha"))
		if err != nil || !added0 || code0 != 0 {
			t.Fatalf("str[%d] first intern=(%d,%v,%v), want (0,true,nil)", s, code0, added0, err)
		}
		code1, added1, err := col.strDict.intern([]byte("fresh_alpha"))
		if err != nil || added1 || code1 != 0 {
			t.Fatalf("str[%d] duplicate intern=(%d,%v,%v), want (0,false,nil)", s, code1, added1, err)
		}
		if got := col.strDict.stringAt(code0); got != "fresh_alpha" {
			t.Fatalf("str[%d] stringAt(0)=%q, want fresh_alpha", s, got)
		}
	}
}

func TestCompactSortBucketReset_FallbackDropsFixedWidthAndTinyCapSkipsPool(t *testing.T) {
	specs := makeWideBucketSpecs(16, 2)
	b := newCompactSortBucket(specs, 4096)
	b.ensureRowCapacity(4096)
	for r := 0; r < 4096; r++ {
		b.idArena = append(b.idArena, "0123456789abcdef"...)
		b.idOffsets = append(b.idOffsets, uint32(len(b.idArena)))
		for i := 0; i < 16; i++ {
			b.cols[i].i64 = append(b.cols[i].i64, int64(r))
		}
		for s := 0; s < 2; s++ {
			code, _, err := b.cols[16+s].strDict.intern([]byte(fmt.Sprintf("v_%d_%d", s, r)))
			if err != nil {
				t.Fatalf("intern: %v", err)
			}
			b.cols[16+s].codes = append(b.cols[16+s].codes, code)
		}
	}
	b.rows = 4096

	// Budget smaller than fixed-width columns alone: must fall back to dropping fixed-width cols.
	tightBudget := int64(32 << 10)
	b.reset(tightBudget)
	if got := b.capacityBytes(); got > tightBudget {
		t.Fatalf("fallback reset capacityBytes=%d exceeds tightBudget=%d", got, tightBudget)
	}
	if len(b.idOffsets) != 1 || b.idOffsets[0] != 0 {
		t.Fatalf("expected idOffsets=[0] after fallback reset, got %v", b.idOffsets)
	}
	for s := 0; s < 2; s++ {
		if len(b.cols[16+s].strDict.offsets) != 1 || b.cols[16+s].strDict.offsets[0] != 0 {
			t.Fatalf("str[%d] offsets=%v after fallback reset, want [0]", s, b.cols[16+s].strDict.offsets)
		}
	}

	// Extreme tiny maxRetainBytes below minimum initialized header footprint: pool must skip pooling.
	tinyPool := newCompactSortBucketPoolWithTotalLimit(4, 1, 1024)
	tinyPool.release(b)
	tinyPool.mu.Lock()
	gotLen := len(tinyPool.buckets)
	gotRetained := tinyPool.retainedBytes
	tinyPool.mu.Unlock()
	if gotLen != 0 || gotRetained != 0 {
		t.Fatalf("expected tiny cap pool to reject bucket, got len=%d retained=%d", gotLen, gotRetained)
	}
}

func TestCompactSortBucketPool_StrictCaps(t *testing.T) {
	specs := makeWideBucketSpecs(8, 2)
	b1 := newCompactSortBucket(specs, 2048)
	b2 := newCompactSortBucket(specs, 2048)
	b3 := newCompactSortBucket(specs, 2048)

	// Spike b1's string dict so it must be trimmed to fit maxRetainBytes.
	for r := 0; r < 2048; r++ {
		code, _, err := b1.cols[8].strDict.intern([]byte(fmt.Sprintf("long_spiky_string_value_%06d_padding_padding_padding", r)))
		if err != nil {
			t.Fatalf("intern: %v", err)
		}
		b1.cols[8].codes = append(b1.cols[8].codes, code)
	}
	baseCap := b2.capacityBytes()
	maxRetain := baseCap + 8<<10
	maxTotal := baseCap*2 + 16<<10

	pool := newCompactSortBucketPoolWithTotalLimit(4, maxRetain, maxTotal)
	pool.release(b1)
	pool.release(b2)
	pool.release(b3)

	pool.mu.Lock()
	gotLen := len(pool.buckets)
	gotRetained := pool.retainedBytes
	for i, pb := range pool.buckets {
		if pb.capacityBytes() > maxRetain {
			pool.mu.Unlock()
			t.Fatalf("pooled bucket[%d] capacityBytes=%d exceeds maxRetain=%d", i, pb.capacityBytes(), maxRetain)
		}
	}
	pool.mu.Unlock()

	if gotLen != 2 {
		t.Fatalf("pool retained %d buckets, want 2 under maxTotal=%d", gotLen, maxTotal)
	}
	if gotRetained > maxTotal {
		t.Fatalf("pool retainedBytes=%d exceeds maxTotal=%d", gotRetained, maxTotal)
	}
}

func TestCompactSortBucketPool_ConcurrentAcquireReleaseRace(t *testing.T) {
	specs := makeWideBucketSpecs(16, 4)
	probe := newCompactSortBucket(specs, 512)
	probe.ensureRowCapacity(512)
	maxRetain := probe.capacityBytes() + 32<<10
	maxTotal := maxRetain * 4
	pool := newCompactSortBucketPoolWithTotalLimit(4, maxRetain, maxTotal)

	const (
		workers = 8
		iters   = 40
	)
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		w := w
		go func() {
			defer wg.Done()
			for iter := 0; iter < iters; iter++ {
				b := pool.acquire(specs, 512)
				if b.rows != 0 || len(b.idOffsets) != 1 || b.idOffsets[0] != 0 {
					t.Errorf("worker %d iter %d acquired dirty bucket: rows=%d idOffsets=%v", w, iter, b.rows, b.idOffsets)
					return
				}
				rows := 256
				if iter%3 == 0 {
					rows = 512
				}
				for r := 0; r < rows; r++ {
					b.idArena = append(b.idArena, fmt.Sprintf("w%d_%d_%d", w, iter, r)...)
					b.idOffsets = append(b.idOffsets, uint32(len(b.idArena)))
					for c := 0; c < 16; c++ {
						b.cols[c].i64 = append(b.cols[c].i64, int64(r+c))
					}
					for s := 0; s < 4; s++ {
						var val string
						if s >= 2 && iter%2 == 0 {
							val = fmt.Sprintf("spiky_%d_%d_%d_%064d", w, iter, s, r)
						} else {
							val = fmt.Sprintf("low_%d_%d", s, r%4)
						}
						code, _, err := b.cols[16+s].strDict.intern([]byte(val))
						if err != nil {
							t.Errorf("intern: %v", err)
							return
						}
						b.cols[16+s].codes = append(b.cols[16+s].codes, code)
					}
				}
				b.rows = rows
				pool.release(b)

				pool.mu.Lock()
				if len(pool.buckets) > pool.maxPooled {
					t.Errorf("pool len=%d exceeds maxPooled=%d", len(pool.buckets), pool.maxPooled)
				}
				if pool.retainedBytes < 0 || pool.retainedBytes > pool.maxTotalRetainBytes {
					t.Errorf("pool retainedBytes=%d out of [0, %d]", pool.retainedBytes, pool.maxTotalRetainBytes)
				}
				pool.mu.Unlock()
			}
		}()
	}
	wg.Wait()
}
