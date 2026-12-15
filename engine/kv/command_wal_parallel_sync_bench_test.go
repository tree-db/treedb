package kv

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// BenchmarkCommandWALParallelSync measures public SetSync completion with fixed
// worker counts. Use fixed counts (e.g. -benchtime=256x). Each worker repeatedly
// replaces its own preloaded key. Inline64 and Pointer4096 use identical default
// compression. One operation includes mutation preparation, publication and the
// actual durable ACK; fixture checkpoint, worker launch, verification and Close
// are excluded. Percentiles are per-call wall latency, including queueing.
// This finite contention diagnostic is not sustained resource qualification.
func BenchmarkCommandWALParallelSync(b *testing.B) {
	for _, mode := range []string{"btree", "cow_ordered"} {
		for _, layout := range []string{"Inline64", "Pointer4096"} {
			for _, workers := range []int{1, 4, 16} {
				b.Run(fmt.Sprintf("%s/%s/G=%d", mode, layout, workers), func(b *testing.B) {
					benchmarkCommandWALParallelSync(b, mode, layout, workers)
				})
			}
		}
	}
}

func benchmarkCommandWALParallelSync(b *testing.B, mode, layout string, workers int) {
	benchmarkCommandWALParallelSyncWithStagger(b, mode, layout, workers, 0)
}

func benchmarkCommandWALParallelSyncWithStagger(b *testing.B, mode, layout string, workers int, stagger time.Duration) {
	b.StopTimer()
	opts := syncBoundaryIsolatedOptions(ProfileCommandWALRelaxed, b.TempDir())
	opts.MemtableMode, opts.MemtableShards = mode, 2
	opts.FlushThreshold = 1 << 30
	opts.ValueLog.PointerThreshold = 1 << 20
	size := 64
	if layout == "Pointer4096" {
		size = 4096
		opts.ValueLog.PointerThreshold, opts.ValueLog.ForcePointers = 1, true
	}
	database, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if database != nil {
			if err := database.Close(); err != nil {
				b.Error(err)
			}
		}
	}()
	if database.ResolvedProfile() != ProfileCommandWALRelaxed || database.Stats()["treedb.cache.memtable_mode"] != mode || !database.commandWALCached {
		b.Fatal("requested public command-WAL path inactive")
	}
	keys := make([][]byte, workers)
	values := make([][]byte, workers)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("parallel-sync/%08d", i))
		values[i] = bytes.Repeat([]byte{byte(i + 1)}, size)
		if err := database.Set(keys[i], values[i]); err != nil {
			b.Fatal(err)
		}
	}
	if err := database.Checkpoint(); err != nil {
		b.Fatal(err)
	}
	before := database.Stats()
	latencies := make([]int64, b.N)
	var next atomic.Int64
	var failed atomic.Bool
	errors := make(chan error, 1)
	var ready, done sync.WaitGroup
	ready.Add(workers)
	done.Add(workers)
	start := make(chan struct{})
	for worker := range workers {
		go func(workerID int) {
			defer done.Done()
			ready.Done()
			<-start
			if stagger > 0 && workers > 1 && workerID > 0 {
				time.Sleep(time.Duration(workerID) * stagger)
			}
			firstOp := true
			for !failed.Load() {
				if !firstOp && stagger > 0 && workers > 1 {
					time.Sleep(stagger)
				}
				firstOp = false
				i := int(next.Add(1)) - 1
				if i >= b.N {
					return
				}
				binary.LittleEndian.PutUint64(values[workerID], uint64(i+1))
				began := time.Now()
				err := database.SetSync(keys[workerID], values[workerID])
				latencies[i] = time.Since(began).Nanoseconds()
				if err != nil {
					if failed.CompareAndSwap(false, true) {
						errors <- err
					}
					return
				}
			}
		}(worker)
	}
	ready.Wait()
	b.ReportAllocs()
	b.ResetTimer()
	b.StartTimer()
	close(start)
	done.Wait()
	b.StopTimer()
	if failed.Load() {
		b.Fatal(<-errors)
	}
	after := database.Stats()
	for _, metric := range []struct{ key, unit string }{
		{"treedb.command_wal.file_sync.calls_total", "physical_wal_syncs/op"},
		{"treedb.command_wal.group_commit.syncs_total", "captured_group_syncs/op"},
		{"treedb.command_wal.group_commit.commits_total", "grouped_commits/op"},
		{"treedb.cache.value_log.sync.calls_total", "value_syncs/op"},
	} {
		prior := cowPublicCostStat(b, before, metric.key)
		current := cowPublicCostStat(b, after, metric.key)
		if current < prior {
			b.Fatalf("counter moved backwards: %s", metric.key)
		}
		b.ReportMetric(float64(current-prior)/float64(b.N), metric.unit)
	}
	commitsDelta := cowPublicCostStat(b, after, "treedb.command_wal.group_commit.commits_total") -
		cowPublicCostStat(b, before, "treedb.command_wal.group_commit.commits_total")
	syncsDelta := cowPublicCostStat(b, after, "treedb.command_wal.group_commit.syncs_total") -
		cowPublicCostStat(b, before, "treedb.command_wal.group_commit.syncs_total")
	if syncsDelta > 0 {
		b.ReportMetric(float64(commitsDelta)/float64(syncsDelta), "commits/fence")
	}
	for _, optMetric := range []struct{ key, unit string }{
		{"treedb.command_wal.group_commit.arrival_wait_ns_total", "arrival_wait_ns/op"},
		{"treedb.command_wal.group_commit.peer_wait_ns_total", "peer_wait_ns/op"},
		{"treedb.command_wal.group_commit.sync_ns_total", "sync_ns/op"},
	} {
		if _, ok := after[optMetric.key]; ok {
			prior := cowPublicCostStat(b, before, optMetric.key)
			current := cowPublicCostStat(b, after, optMetric.key)
			if current >= prior {
				b.ReportMetric(float64(current-prior)/float64(b.N), optMetric.unit)
			}
		}
	}
	if _, ok := after["treedb.command_wal.group_commit.fsync_ewma_ns"]; ok {
		b.ReportMetric(float64(cowPublicCostStat(b, after, "treedb.command_wal.group_commit.fsync_ewma_ns")), "fsync_ewma_ns")
	}
	slices.Sort(latencies)
	for _, percentile := range []int{50, 95, 99} {
		i := (len(latencies)*percentile + 99) / 100
		b.ReportMetric(float64(latencies[i-1]), fmt.Sprintf("p%d-ns", percentile))
	}
	p999Idx := (len(latencies)*999 + 999) / 1000
	if p999Idx < 1 {
		p999Idx = 1
	}
	if p999Idx > len(latencies) {
		p999Idx = len(latencies)
	}
	b.ReportMetric(float64(latencies[p999Idx-1]), "p99.9-ns")
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "durable_writes/s")
	if err := database.Close(); err != nil {
		b.Fatal(err)
	}
	database, err = Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	for i, key := range keys {
		got, err := database.Get(key)
		if err != nil || !bytes.Equal(got, values[i]) {
			b.Fatalf("reopen worker=%d value=%d bytes err=%v", i, len(got), err)
		}
	}
}

// BenchmarkCommandWALParallelSync_Staggered measures durable writes across
// raw KV (btree) and COW (cow_ordered) at 1, 2, 4, 8, 16 writers with explicit
// per-worker phase offsets and inter-write producer pacing (25us) so adaptive
// arrival & peer-prep windows can be compared against static windows on
// genuinely staggered arrivals.
func BenchmarkCommandWALParallelSync_Staggered(b *testing.B) {
	const producerStagger = 25 * time.Microsecond
	for _, mode := range []string{"btree", "cow_ordered"} {
		for _, workers := range []int{1, 2, 4, 8, 16} {
			b.Run(fmt.Sprintf("%s/Inline64/G=%d", mode, workers), func(b *testing.B) {
				benchmarkCommandWALParallelSyncWithStagger(b, mode, "Inline64", workers, producerStagger)
			})
		}
	}
}
