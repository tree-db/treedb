package kv

import (
	"errors"
	"sync"
	"testing"

	"treedb.dev/engine/db"
)

var w15CompletionSink db.NativeCommandWALCompletion

//go:noinline
func w15EscapeCompletion(c db.NativeCommandWALCompletion) db.NativeCommandWALCompletion {
	w15CompletionSink = c
	out := w15CompletionSink
	w15CompletionSink = nil
	return out
}

func TestW15_NativePublicCommandWALCompletionPoolReuseAndSafety(t *testing.T) {
	opts := indexedSliceOptions(ProfileCommandWALDurable, t.TempDir())
	database, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })

	assertZeroIntents := func(label string) {
		t.Helper()
		if got := database.commandWALGroupCommit.durableIntents.Load(); got != 0 {
			t.Fatalf("%s: durableIntents=%d want 0", label, got)
		}
		if got := database.commandWALGroupCommit.bulkDurableIntents.Load(); got != 0 {
			t.Fatalf("%s: bulkDurableIntents=%d want 0", label, got)
		}
	}

	// 1. Bulk-waiter handles (bytes == 0, durable == true, used by
	// AnnounceNativeDurableWaiter) stay unpooled and permanently terminal across
	// repeated Release and subsequent checkout reuse.
	cBulk, err := database.PrepareNativeCommandWAL(0, true)
	if err != nil {
		t.Fatalf("PrepareNativeCommandWAL(0, true): %v", err)
	}
	if got := database.commandWALGroupCommit.durableIntents.Load(); got != 1 {
		t.Fatalf("bulk: durableIntents=%d want 1", got)
	}
	if got := database.commandWALGroupCommit.bulkDurableIntents.Load(); got != 1 {
		t.Fatalf("bulk: bulkDurableIntents=%d want 1", got)
	}
	staleRelease := cBulk.ReleaseNativeCommandWAL
	staleRelease()
	staleRelease() // idempotent double-release guard on unpooled bulk waiter
	assertZeroIntents("after double ReleaseNativeCommandWAL (bulk)")

	cNext, err := database.PrepareNativeCommandWAL(128, true)
	if err != nil {
		t.Fatalf("PrepareNativeCommandWAL(128, true) after bulk: %v", err)
	}
	staleRelease() // must NOT affect cNext
	if got := database.commandWALGroupCommit.durableIntents.Load(); got != 1 {
		t.Fatalf("stale bulk release withdrew active cNext durableIntents=%d want 1", got)
	}
	cNext.ReleaseNativeCommandWAL()
	assertZeroIntents("after cNext ReleaseNativeCommandWAL")

	// 2. Non-bulk pooled handle completes cleanly once.
	c, err := database.PrepareNativeCommandWAL(256, true)
	if err != nil {
		t.Fatalf("PrepareNativeCommandWAL: %v", err)
	}
	if _, err := c.CompleteNativeCommandWAL(nil); err != nil {
		t.Fatalf("CompleteNativeCommandWAL: %v", err)
	}
	assertZeroIntents("after CompleteNativeCommandWAL")

	// 3. Pre-assignment refusal leaves the completion handle usable & balanced.
	probeErr := errors.New("preassignment refusal")
	cPre, err := database.PrepareNativeCommandWAL(64, true)
	if err != nil {
		t.Fatalf("PrepareNativeCommandWAL(preassignment): %v", err)
	}
	regErr := cPre.RegisterNativeCommandWAL(func(bool) (uint64, error) {
		return 0, probeErr
	})
	if !errors.Is(regErr, probeErr) {
		t.Fatalf("RegisterNativeCommandWAL err=%v want %v", regErr, probeErr)
	}
	mcPre := cPre.(*nativePublicCommandWALCompletion)
	if mcPre.db != database {
		t.Fatalf("pre-assignment refusal cleared/recycled completion db prematurely")
	}
	assertZeroIntents("after pre-assignment refusal withdraw")
	cPre.ReleaseNativeCommandWAL()
	assertZeroIntents("after releasing refused completion")

	// 3b. RegisterNativeCommandWALWave early refusal leaves completion usable.
	cWave, err := database.PrepareNativeCommandWAL(64, false)
	if err != nil {
		t.Fatalf("PrepareNativeCommandWAL(wave): %v", err)
	}
	mcWave := cWave.(*nativePublicCommandWALCompletion)
	assigned, unlock, waveErr := mcWave.RegisterNativeCommandWALWave(nil)
	if assigned != 0 || unlock != nil || !errors.Is(waveErr, ErrClosed) {
		t.Fatalf("RegisterNativeCommandWALWave(nil) = (%d, unlock!=nil:%t, %v), want (0, false, ErrClosed)", assigned, unlock != nil, waveErr)
	}
	if mcWave.db != database {
		t.Fatalf("wave early refusal cleared/recycled completion db prematurely")
	}
	cWave.ReleaseNativeCommandWAL()
	assertZeroIntents("after wave early refusal")

	// 4. Pool reuse achieves 0 allocs/op on escaping Prepare+Release/Complete after warmup.
	if allocs := testing.AllocsPerRun(500, func() {
		comp, err := database.PrepareNativeCommandWAL(128, true)
		if err != nil {
			t.Fatal(err)
		}
		comp = w15EscapeCompletion(comp)
		comp.ReleaseNativeCommandWAL()
	}); allocs != 0 {
		t.Fatalf("Prepare+ReleaseNativeCommandWAL (escaped) allocated %.2f allocs/op, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		comp, err := database.PrepareNativeCommandWAL(128, true)
		if err != nil {
			t.Fatal(err)
		}
		comp = w15EscapeCompletion(comp)
		if _, err := comp.CompleteNativeCommandWAL(nil); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("Prepare+CompleteNativeCommandWAL (escaped) allocated %.2f allocs/op, want 0", allocs)
	}
	assertZeroIntents("after alloc checks")

	// 5. Concurrent -race stress over Prepare + Release/Complete keeps counters balanced.
	const workers = 4
	const iters = 200
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				bytes := 128
				if (id+i)%3 == 0 {
					bytes = 0
				}
				comp, perr := database.PrepareNativeCommandWAL(bytes, true)
				if perr != nil {
					errCh <- perr
					return
				}
				if i%2 == 0 {
					comp.ReleaseNativeCommandWAL()
				} else if _, cerr := comp.CompleteNativeCommandWAL(nil); cerr != nil {
					errCh <- cerr
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	assertZeroIntents("after concurrent stress")

	// 6. Panic unwind inside testBeforeNativeComplete must NOT recycle the handle.
	panicSentinel := errors.New("panic inside CompleteNativeCommandWAL")
	database.commandWALGroupCommit.testBeforeNativeComplete = func() {
		panic(panicSentinel)
	}
	defer func() { database.commandWALGroupCommit.testBeforeNativeComplete = nil }()
	cPanic, err := database.PrepareNativeCommandWAL(64, true)
	if err != nil {
		t.Fatalf("PrepareNativeCommandWAL(panic): %v", err)
	}
	mcPanic := cPanic.(*nativePublicCommandWALCompletion)
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_, _ = cPanic.CompleteNativeCommandWAL(nil)
	}()
	if recovered != panicSentinel {
		t.Fatalf("recovered=%v want %v", recovered, panicSentinel)
	}
	if !mcPanic.pooled || mcPanic.db != nil {
		t.Fatalf("panicked completion state unexpected: pooled=%t db=%p", mcPanic.pooled, mcPanic.db)
	}
	// If mcPanic had been recycled into the pool, a fresh Prepare could return it.
	// Allocate a batch of handles and confirm none equals mcPanic.
	var held []*nativePublicCommandWALCompletion
	for i := 0; i < 16; i++ {
		h, perr := database.PrepareNativeCommandWAL(64, false)
		if perr != nil {
			t.Fatal(perr)
		}
		mh := h.(*nativePublicCommandWALCompletion)
		if mh == mcPanic {
			t.Fatalf("panicked completion handle was recycled into sync.Pool")
		}
		held = append(held, mh)
	}
	for _, mh := range held {
		mh.ReleaseNativeCommandWAL()
	}
	assertZeroIntents("after panic unwind test")
}

func BenchmarkW15_PrepareReleaseNativeCommandWAL(b *testing.B) {
	opts := indexedSliceOptions(ProfileCommandWALDurable, b.TempDir())
	database, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = database.Close() }()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c, err := database.PrepareNativeCommandWAL(128, true)
		if err != nil {
			b.Fatal(err)
		}
		c = w15EscapeCompletion(c)
		c.ReleaseNativeCommandWAL()
	}
}

func BenchmarkW15_PrepareCompleteNativeCommandWAL(b *testing.B) {
	opts := indexedSliceOptions(ProfileCommandWALDurable, b.TempDir())
	database, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = database.Close() }()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c, err := database.PrepareNativeCommandWAL(128, true)
		if err != nil {
			b.Fatal(err)
		}
		c = w15EscapeCompletion(c)
		if _, err := c.CompleteNativeCommandWAL(nil); err != nil {
			b.Fatal(err)
		}
	}
}
