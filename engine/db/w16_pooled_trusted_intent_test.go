package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/transactionowner"
)

func TestW16_NewPooledTrustedCommandWALIntent(t *testing.T) {
	d := stagedWAL7449OpenDB(t, t.TempDir(), 1, ProfileCommandWALRelaxed)
	defer func() { _ = d.Close() }()

	// Nil and non-pooled Release calls are safe no-ops.
	var nilIntent *CommandWALIntent
	nilIntent.Release()

	p0 := stagedWAL7449Payload(t, "k-unpooled", "v-unpooled")
	unpooled, err := d.NewTrustedCommandWALIntent(
		commitlog.CommandKindRawKVBatch,
		commitlog.CommandScopeRawKV,
		commitlog.PayloadFormatRawKVBatchV1,
		p0,
	)
	if err != nil {
		t.Fatalf("NewTrustedCommandWALIntent: %v", err)
	}
	if unpooled.pooled || !unpooled.inner.trustedPayload {
		t.Fatalf("NewTrustedCommandWALIntent flags: pooled=%v trusted=%v, want false/true", unpooled.pooled, unpooled.inner.trustedPayload)
	}
	unpooled.Release()
	if !bytes.Equal(unpooled.inner.payload, p0) || !unpooled.inner.trustedPayload {
		t.Fatalf("Release unexpectedly mutated non-pooled trusted intent")
	}

	// Validation error returns nil intent cleanly without panicking or pooling.
	if bad, err := d.NewPooledTrustedCommandWALIntent(
		commitlog.CommandKindRawKVBatch,
		commitlog.CommandScopeRawKV,
		commitlog.PayloadFormatRawKVBatchV1,
		[]byte("invalid-raw-kv-payload"),
	); err == nil || bad != nil {
		t.Fatalf("expected error and nil intent on invalid payload, got bad=%v err=%v", bad, err)
	}

	// Large (>= 4096B) payload exercises PrecomputePayloadCRC and
	// SetPrecomputedPayloadCRC fast paths, and Release scrubs every field.
	largeVal := string(bytes.Repeat([]byte("A"), 4096))
	largePayload := stagedWAL7449Payload(t, "k-large", largeVal)
	wantCRC := commitlog.ChecksumCommandPayload(largePayload)

	intent, err := d.NewPooledTrustedCommandWALIntent(
		commitlog.CommandKindRawKVBatch,
		commitlog.CommandScopeRawKV,
		commitlog.PayloadFormatRawKVBatchV1,
		largePayload,
	)
	if err != nil {
		t.Fatalf("NewPooledTrustedCommandWALIntent(large): %v", err)
	}
	if !intent.pooled || !intent.inner.trustedPayload {
		t.Fatalf("flags: pooled=%v trusted=%v, want true/true", intent.pooled, intent.inner.trustedPayload)
	}
	intent.PrecomputePayloadCRC()
	if !intent.inner.hasPayloadCRC || intent.inner.payloadCRC != wantCRC {
		t.Fatalf("PrecomputePayloadCRC: has=%v crc=%#x want=%#x", intent.inner.hasPayloadCRC, intent.inner.payloadCRC, wantCRC)
	}
	if _, err := d.AppendCommandWALIntent(intent, false); err != nil {
		intent.Release()
		t.Fatalf("AppendCommandWALIntent(large): %v", err)
	}
	intent.Release()
	if intent.pooled || intent.inner.trustedPayload || intent.inner.hasPayloadCRC || intent.inner.payloadCRC != 0 ||
		intent.inner.payload != nil || intent.inner.lsn != 0 || intent.inner.sealedReceipt != nil {
		t.Fatalf("Release did not scrub all trusted/CRC/pooled fields")
	}
	// Sequential double Release is a safe no-op.
	intent.Release()

	// SetPrecomputedPayloadCRC path on a reused pooled intent.
	intent2, err := d.NewPooledTrustedCommandWALIntent(
		commitlog.CommandKindRawKVBatch,
		commitlog.CommandScopeRawKV,
		commitlog.PayloadFormatRawKVBatchV1,
		largePayload,
	)
	if err != nil {
		t.Fatalf("NewPooledTrustedCommandWALIntent(setCRC): %v", err)
	}
	intent2.SetPrecomputedPayloadCRC(wantCRC)
	if !intent2.inner.hasPayloadCRC || intent2.inner.payloadCRC != wantCRC {
		intent2.Release()
		t.Fatalf("SetPrecomputedPayloadCRC: has=%v crc=%#x want=%#x", intent2.inner.hasPayloadCRC, intent2.inner.payloadCRC, wantCRC)
	}
	intent2.Release()
	intent2.Release()

	// Sequential commits show zero payload aliasing across reuse.
	for i := 0; i < 8; i++ {
		p := stagedWAL7449Payload(t, fmt.Sprintf("w16-k-%d", i), fmt.Sprintf("w16-v-%d-data", i))
		it, err := d.NewPooledTrustedCommandWALIntent(
			commitlog.CommandKindRawKVBatch,
			commitlog.CommandScopeRawKV,
			commitlog.PayloadFormatRawKVBatchV1,
			p,
		)
		if err != nil {
			t.Fatalf("commit %d: %v", i, err)
		}
		if !it.inner.trustedPayload || !bytes.Equal(it.inner.payload, p) {
			it.Release()
			t.Fatalf("commit %d unexpected trusted/payload state", i)
		}
		if _, err := d.AppendCommandWALIntent(it, false); err != nil {
			it.Release()
			t.Fatalf("commit %d AppendCommandWALIntent: %v", i, err)
		}
		it.Release()
	}

	// Steady-state zero-alloc check.
	payload := stagedWAL7449Payload(t, "alloc-k", "alloc-v")
	if allocs := testing.AllocsPerRun(500, func() {
		it, err := d.NewPooledTrustedCommandWALIntent(
			commitlog.CommandKindRawKVBatch,
			commitlog.CommandScopeRawKV,
			commitlog.PayloadFormatRawKVBatchV1,
			payload,
		)
		if err != nil {
			t.Fatal(err)
		}
		it.Release()
	}); allocs != 0 {
		t.Fatalf("NewPooledTrustedCommandWALIntent+Release allocated %.2f allocs/op, want 0", allocs)
	}

	// Concurrent -race stress.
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
				it, perr := d.NewPooledTrustedCommandWALIntent(
					commitlog.CommandKindRawKVBatch,
					commitlog.CommandScopeRawKV,
					commitlog.PayloadFormatRawKVBatchV1,
					p,
				)
				if perr != nil {
					errCh <- perr
					return
				}
				if !it.inner.trustedPayload || !bytes.Equal(it.inner.payload, p) {
					it.Release()
					errCh <- fmt.Errorf("aliasing/flag error for worker %d iter %d", id, i)
					return
				}
				it.Release()
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

type w16StubCapture struct {
	NativeSemanticCapture
	closes   atomic.Int32
	releases atomic.Int32
}

func (c *w16StubCapture) Close() error {
	c.closes.Add(1)
	return nil
}

type w16ReleasableCapture struct {
	w16StubCapture
}

func (c *w16ReleasableCapture) Release() error {
	c.releases.Add(1)
	return nil
}

type w16BasicBridge struct {
	captureCalls atomic.Int32
	cap          NativeSemanticCapture
}

func (b *w16BasicBridge) CompactNativeColumnStore(context.Context, NativeColumnStoreCompaction) error {
	return ErrNativeSemanticUnsupported
}
func (b *w16BasicBridge) Checkpoint() error            { return nil }
func (b *w16BasicBridge) PrepareNativeProducer() error { return nil }
func (b *w16BasicBridge) ObserveNativeProducer() (NativeProducerObservation, error) {
	return NativeProducerObservation{}, ErrNativeSemanticUnsupported
}
func (b *w16BasicBridge) PrepareNativeProducerObservation() (NativeProducerObservation, error) {
	return NativeProducerObservation{}, ErrNativeSemanticUnsupported
}
func (b *w16BasicBridge) CaptureNativeCut() (NativeSemanticCapture, error) {
	b.captureCalls.Add(1)
	return b.cap, nil
}
func (b *w16BasicBridge) BeginNativeConditionalTxn() (NativeConditionalTxn, error) {
	return nil, ErrNativeSemanticUnsupported
}
func (b *w16BasicBridge) BeginPreparedNativeConditionalTxn() (NativeConditionalTxn, error) {
	return nil, ErrNativeSemanticUnsupported
}
func (b *w16BasicBridge) WriteNativePublication(*NativePreparedPublication, *CommandWALIntent, bool) (NativePublicationResult, error) {
	return NativePublicationResult{}, ErrNativeSemanticUnsupported
}

type w16PooledBridge struct {
	w16BasicBridge
	pooledCalls atomic.Int32
	pooledCap   NativeSemanticCapture
}

func (b *w16PooledBridge) CapturePooledNativeCut() (NativeSemanticCapture, error) {
	b.pooledCalls.Add(1)
	return b.pooledCap, nil
}

func TestW16_CapturePooledNativeSemanticStateAndReleaseFallback(t *testing.T) {
	if err := ReleaseNativeSemanticCapture(nil); err != nil {
		t.Fatalf("ReleaseNativeSemanticCapture(nil): %v", err)
	}

	// Fallback when bridge does not implement CapturePooledNativeCut.
	basicCap := &w16StubCapture{}
	basicBridge := &w16BasicBridge{cap: basicCap}
	owner1 := transactionowner.New()
	db1 := &DB{privateCOWOwner: owner1}
	if err := db1.BindNativeSemanticBridge(owner1, basicBridge); err != nil {
		t.Fatalf("BindNativeSemanticBridge(basic): %v", err)
	}
	got1, err := db1.CapturePooledNativeSemanticState()
	if err != nil {
		t.Fatalf("CapturePooledNativeSemanticState(basic): %v", err)
	}
	if basicBridge.captureCalls.Load() != 1 {
		t.Fatalf("expected fallback to CaptureNativeCut")
	}
	if err := ReleaseNativeSemanticCapture(got1); err != nil {
		t.Fatalf("ReleaseNativeSemanticCapture(basic): %v", err)
	}
	if basicCap.closes.Load() != 1 {
		t.Fatalf("expected Close() fallback count 1, got %d", basicCap.closes.Load())
	}

	// Optional pooled bridge path uses CapturePooledNativeCut and Release().
	pooledCap := &w16ReleasableCapture{}
	pooledBridge := &w16PooledBridge{
		w16BasicBridge: w16BasicBridge{cap: basicCap},
		pooledCap:      pooledCap,
	}
	owner2 := transactionowner.New()
	db2 := &DB{privateCOWOwner: owner2}
	if err := db2.BindNativeSemanticBridge(owner2, pooledBridge); err != nil {
		t.Fatalf("BindNativeSemanticBridge(pooled): %v", err)
	}
	got2, err := db2.CapturePooledNativeSemanticState()
	if err != nil {
		t.Fatalf("CapturePooledNativeSemanticState(pooled): %v", err)
	}
	if pooledBridge.pooledCalls.Load() != 1 || pooledBridge.captureCalls.Load() != 0 {
		t.Fatalf("expected pooled cut helper without fallback, pooled=%d basic=%d", pooledBridge.pooledCalls.Load(), pooledBridge.captureCalls.Load())
	}
	if err := ReleaseNativeSemanticCapture(got2); err != nil {
		t.Fatalf("ReleaseNativeSemanticCapture(pooled): %v", err)
	}
	if pooledCap.releases.Load() != 1 || pooledCap.closes.Load() != 0 {
		t.Fatalf("expected Release() path once, releases=%d closes=%d", pooledCap.releases.Load(), pooledCap.closes.Load())
	}

	// Unbound DB returns ErrNativeSemanticUnsupported.
	var unbound DB
	if _, err := unbound.CapturePooledNativeSemanticState(); !errors.Is(err, ErrNativeSemanticUnsupported) {
		t.Fatalf("expected ErrNativeSemanticUnsupported, got %v", err)
	}
}

func BenchmarkW16_NewTrustedCommandWALIntent(b *testing.B) {
	d := stagedWAL7449OpenDB(b, b.TempDir(), 1, ProfileCommandWALRelaxed)
	defer func() { _ = d.Close() }()
	payload := stagedWAL7449Payload(b, "bench-k", "bench-v")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		intent, err := d.NewTrustedCommandWALIntent(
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

func BenchmarkW16_NewPooledTrustedCommandWALIntent(b *testing.B) {
	d := stagedWAL7449OpenDB(b, b.TempDir(), 1, ProfileCommandWALRelaxed)
	defer func() { _ = d.Close() }()
	payload := stagedWAL7449Payload(b, "bench-k", "bench-v")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		intent, err := d.NewPooledTrustedCommandWALIntent(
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
