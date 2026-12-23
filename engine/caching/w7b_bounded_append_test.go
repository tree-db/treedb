package caching

import (
	"bytes"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/valuelog"
)

func TestW7BBoundedWorkerAppenderOrderBalanceAndConcurrencyCap(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("backend Open: %v", err)
	}
	db, err := Open(dir, backend, Options{
		JournalLanes:             4,
		ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationOff),
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("cache Open: %v", err)
	}
	defer func() {
		_ = db.Close()
		_ = backend.Close()
	}()

	appender := &cachingValueLogAppender{db: db, lane: &db.lanes[0]}

	for _, maxWorkers := range []int{1, 2, 3, 4} {
		t.Run(fmt.Sprintf("maxWorkers=%d", maxWorkers), func(t *testing.T) {
			var active atomic.Int32
			var peak atomic.Int32
			var sawPrepWorkersTrue atomic.Bool

			appender.testBeforeLaneAppend = func(l *lane, allowPrepWorkers bool) func() {
				if allowPrepWorkers {
					sawPrepWorkersTrue.Store(true)
				}
				cur := active.Add(1)
				for {
					prev := peak.Load()
					if cur <= prev || peak.CompareAndSwap(prev, cur) {
						break
					}
				}
				time.Sleep(2 * time.Millisecond)
				return func() {
					active.Add(-1)
				}
			}
			defer func() { appender.testBeforeLaneAppend = nil }()

			seenLanesAcrossBatches := make(map[uint32]struct{})
			// Run 4 consecutive batches of 32 values (a multiple of JournalLanes=4)
			// to verify lane rotation spreads across all 4 lanes even when maxWorkers < 4.
			for batchIdx := 0; batchIdx < 4; batchIdx++ {
				values := make([][]byte, 32)
				origCopies := make([][]byte, 32)
				for i := range values {
					v := bytes.Repeat([]byte{byte(batchIdx*37 + i + 1)}, (32<<10)+i)
					values[i] = v
					origCopies[i] = append([]byte(nil), v...)
				}

				ptrs, err := appender.AppendValuesWithMaxWorkers(values, maxWorkers)
				if err != nil {
					t.Fatalf("batch %d AppendValuesWithMaxWorkers(%d): %v", batchIdx, maxWorkers, err)
				}
				if len(ptrs) != len(values) {
					t.Fatalf("batch %d len(ptrs)=%d want %d", batchIdx, len(ptrs), len(values))
				}

				// Mutate caller input buffers immediately after return to prove zero aliasing.
				for i := range values {
					for j := range values[i] {
						values[i][j] ^= 0xff
					}
				}

				batchLanes := make(map[uint32]struct{})
				for i, ptr := range ptrs {
					laneID, _ := valuelog.DecodeFileID(ptr.FileID)
					batchLanes[laneID] = struct{}{}
					seenLanesAcrossBatches[laneID] = struct{}{}

					got, err := db.ReadValueLogRecord(ptr)
					if err != nil {
						t.Fatalf("batch %d read value %d: %v", batchIdx, i, err)
					}
					if !bytes.Equal(got, origCopies[i]) {
						t.Fatalf("batch %d value %d mismatch (order or aliasing bug)", batchIdx, i)
					}
				}
				if len(batchLanes) > maxWorkers {
					t.Fatalf("batch %d used %d lanes > maxWorkers=%d: %v", batchIdx, len(batchLanes), maxWorkers, batchLanes)
				}
			}

			if sawPrepWorkersTrue.Load() {
				t.Fatalf("maxWorkers=%d unexpectedly set allowPrepWorkers=true", maxWorkers)
			}
			if gotPeak := int(peak.Load()); gotPeak > maxWorkers {
				t.Fatalf("observed peak concurrent lane appends=%d > maxWorkers=%d", gotPeak, maxWorkers)
			}
			if len(seenLanesAcrossBatches) != 4 {
				t.Fatalf("consecutive batches with maxWorkers=%d hit only %d lanes (%v), want all 4 lanes", maxWorkers, len(seenLanesAcrossBatches), seenLanesAcrossBatches)
			}
		})
	}

	// Single-value batch must also keep allowPrepWorkers=false.
	var sawPrepSingle atomic.Bool
	appender.testBeforeLaneAppend = func(l *lane, allowPrepWorkers bool) func() {
		if allowPrepWorkers {
			sawPrepSingle.Store(true)
		}
		return nil
	}
	defer func() { appender.testBeforeLaneAppend = nil }()
	singleVal := bytes.Repeat([]byte("s"), 512)
	singlePtrs, err := appender.AppendValuesWithMaxWorkers([][]byte{singleVal}, 1)
	if err != nil {
		t.Fatalf("single-value AppendValuesWithMaxWorkers: %v", err)
	}
	if sawPrepSingle.Load() {
		t.Fatalf("single-value AppendValuesWithMaxWorkers unexpectedly enabled prep workers")
	}
	got, err := db.ReadValueLogRecord(singlePtrs[0])
	if err != nil || !bytes.Equal(got, singleVal) {
		t.Fatalf("single-value readback failed: err=%v match=%v", err, bytes.Equal(got, singleVal))
	}
}

func BenchmarkW7BBoundedWorkerAppender(b *testing.B) {
	dir := b.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityWALOffRelaxed})
	if err != nil {
		b.Fatalf("backend Open: %v", err)
	}
	db, err := Open(dir, backend, Options{
		JournalLanes:             4,
		ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationOff),
	})
	if err != nil {
		_ = backend.Close()
		b.Fatalf("cache Open: %v", err)
	}
	defer func() {
		_ = db.Close()
		_ = backend.Close()
	}()

	appender := &cachingValueLogAppender{db: db, lane: &db.lanes[0]}
	values := make([][]byte, 64)
	perVal := (valueLogSmallAppendSingleLaneBytes + len(values) - 1) / len(values)
	for i := range values {
		values[i] = bytes.Repeat([]byte{byte(i + 1)}, perVal)
	}

	for _, maxWorkers := range []int{1, 2, 4} {
		b.Run(fmt.Sprintf("maxWorkers=%d", maxWorkers), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := appender.AppendValuesWithMaxWorkers(values, maxWorkers); err != nil {
					b.Fatalf("AppendValuesWithMaxWorkers: %v", err)
				}
			}
		})
	}
}
