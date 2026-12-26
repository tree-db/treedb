package db

import (
	"bytes"
	"fmt"
	"sync"
	"testing"

	"treedb.dev/internal/commitlog"
)

func TestW15_NewPooledCommandWALIntentReuseNoPayloadAliasing(t *testing.T) {
	d := stagedWAL7449OpenDB(t, t.TempDir(), 1, ProfileCommandWALRelaxed)
	defer func() { _ = d.Close() }()

	// Nil and non-pooled Release calls are safe no-ops.
	var nilIntent *CommandWALIntent
	nilIntent.Release()

	p0 := stagedWAL7449Payload(t, "k-nonpooled", "v-nonpooled")
	nonPooled, err := d.NewCommandWALIntent(
		commitlog.CommandKindRawKVBatch,
		commitlog.CommandScopeRawKV,
		commitlog.PayloadFormatRawKVBatchV1,
		p0,
	)
	if err != nil {
		t.Fatalf("NewCommandWALIntent: %v", err)
	}
	if nonPooled.pooled {
		t.Fatalf("NewCommandWALIntent must remain non-pooled")
	}
	nonPooled.Release()
	if !bytes.Equal(nonPooled.inner.payload, p0) {
		t.Fatalf("Release unexpectedly mutated non-pooled intent payload")
	}

	// Pooled intents clear payload and all reference fields on Release and do
	// not alias across sequential commits.
	const commits = 8
	for i := 0; i < commits; i++ {
		key := fmt.Sprintf("w15-k-%d", i)
		val := fmt.Sprintf("w15-v-%d-payload", i)
		payload := stagedWAL7449Payload(t, key, val)
		intent, err := d.NewPooledCommandWALIntent(
			commitlog.CommandKindRawKVBatch,
			commitlog.CommandScopeRawKV,
			commitlog.PayloadFormatRawKVBatchV1,
			payload,
		)
		if err != nil {
			t.Fatalf("commit %d NewPooledCommandWALIntent: %v", i, err)
		}
		if !intent.pooled {
			t.Fatalf("commit %d expected pooled=true", i)
		}
		if !bytes.Equal(intent.inner.payload, payload) {
			t.Fatalf("commit %d payload mismatch", i)
		}
		if _, err := d.AppendCommandWALIntent(intent, false); err != nil {
			intent.Release()
			t.Fatalf("commit %d AppendCommandWALIntent: %v", i, err)
		}
		intent.Release()
		if intent.pooled || intent.inner.payload != nil || intent.inner.precompressedPayload != nil ||
			intent.inner.lsn != 0 || intent.replayDB != nil || intent.publishTiming != nil ||
			intent.inner.rawKVRIDCache != nil || intent.inner.dependencyResources != nil {
			t.Fatalf("commit %d Release did not clear all fields on pooled intent", i)
		}
		// Sequential double Release with no intervening reuse is a no-op.
		intent.Release()
	}

	// Verify zero allocs on pooled intent lifecycle after warmup.
	payload := stagedWAL7449Payload(t, "alloc-k", "alloc-v")
	if allocs := testing.AllocsPerRun(500, func() {
		intent, err := d.NewPooledCommandWALIntent(
			commitlog.CommandKindRawKVBatch,
			commitlog.CommandScopeRawKV,
			commitlog.PayloadFormatRawKVBatchV1,
			payload,
		)
		if err != nil {
			t.Fatal(err)
		}
		intent.Release()
	}); allocs != 0 {
		t.Fatalf("NewPooledCommandWALIntent+Release allocated %.2f allocs/op, want 0", allocs)
	}

	// Concurrent -race stress verifying zero cross-goroutine payload aliasing.
	const workers = 4
	const iters = 200
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				p := stagedWAL7449Payload(t, fmt.Sprintf("rk-%d-%d", id, i), fmt.Sprintf("rv-%d-%d", id, i))
				intent, perr := d.NewPooledCommandWALIntent(
					commitlog.CommandKindRawKVBatch,
					commitlog.CommandScopeRawKV,
					commitlog.PayloadFormatRawKVBatchV1,
					p,
				)
				if perr != nil {
					errCh <- perr
					return
				}
				if !bytes.Equal(intent.inner.payload, p) {
					intent.Release()
					errCh <- fmt.Errorf("payload aliasing detected for worker %d iter %d", id, i)
					return
				}
				intent.Release()
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func BenchmarkW15_NewCommandWALIntent(b *testing.B) {
	d := stagedWAL7449OpenDB(b, b.TempDir(), 1, ProfileCommandWALRelaxed)
	defer func() { _ = d.Close() }()
	payload := stagedWAL7449Payload(b, "bench-k", "bench-v")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		intent, err := d.NewCommandWALIntent(
			commitlog.CommandKindRawKVBatch,
			commitlog.CommandScopeRawKV,
			commitlog.PayloadFormatRawKVBatchV1,
			payload,
		)
		if err != nil {
			b.Fatal(err)
		}
		if intent == nil {
			b.Fatal("expected non-nil intent")
		}
	}
}

func BenchmarkW15_NewPooledCommandWALIntent(b *testing.B) {
	d := stagedWAL7449OpenDB(b, b.TempDir(), 1, ProfileCommandWALRelaxed)
	defer func() { _ = d.Close() }()
	payload := stagedWAL7449Payload(b, "bench-k", "bench-v")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		intent, err := d.NewPooledCommandWALIntent(
			commitlog.CommandKindRawKVBatch,
			commitlog.CommandScopeRawKV,
			commitlog.PayloadFormatRawKVBatchV1,
			payload,
		)
		if err != nil {
			b.Fatal(err)
		}
		intent.Release()
	}
}
