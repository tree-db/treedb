package sql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/internal/crypto"
)

func openInternalQRDispatchHandle(t *testing.T) (dir string, h *cachedCollectionHandle, cleanup func()) {
	t.Helper()
	dir = t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
	opts.ValueLog.PointerThreshold = 128
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, closeDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format":"json",
		"column_store":{
			"enabled":true,
			"columns":[
				{"name":"grp","path":"grp","value_type":"string","dictionary":true,"owner":"typed_column_part"},
				{"name":"val","path":"val","value_type":"int64","owner":"typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		_ = mgr.Close()
		_ = closeDB()
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	colOpts.ColumnStore.RetainedPayload = collections.ColumnRetainedPayloadNonColumn
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "qr_items", Options: colOpts}); err != nil {
		_ = mgr.Close()
		_ = closeDB()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("qr_items")
	if err != nil {
		_ = mgr.Close()
		_ = closeDB()
		t.Fatalf("OpenCollection: %v", err)
	}
	ids := make([][]byte, 12)
	docs := make([][]byte, 12)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("k-%03d", i))
		docs[i] = []byte(fmt.Sprintf(`{"grp":"g%d","val":%d}`, i%3, i+1))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		_ = mgr.Close()
		_ = closeDB()
		t.Fatalf("InsertBatch: %v", err)
	}
	tok, err := col.CaptureStateToken()
	if err != nil || !tok.Available() {
		_ = mgr.Close()
		_ = closeDB()
		t.Fatalf("CaptureStateToken: tok=%+v err=%v", tok, err)
	}
	conn := NewConnector(mgr)
	h = &cachedCollectionHandle{
		owner: conn,
		col:   col,
		token: tok,
	}
	cleanup = func() {
		h.closeCaches()
		_ = conn.Close()
		_ = mgr.Close()
		_ = closeDB()
	}
	return dir, h, cleanup
}

func makeInternalTestFrameCipher(t *testing.T, keyID uint32, seed byte) *crypto.FrameCipher {
	t.Helper()
	var key [crypto.AES256KeySize]byte
	for i := range key {
		key[i] = seed ^ byte(i)
	}
	kr, err := crypto.NewSingleKeyRing(keyID, key[:])
	if err != nil {
		t.Fatalf("NewSingleKeyRing: %v", err)
	}
	fc, err := crypto.NewFrameCipher(kr)
	if err != nil {
		t.Fatalf("NewFrameCipher: %v", err)
	}
	return fc
}

func TestSQLQueryReadyAcquireCanceledCallerDoesNotRetryOrReceiveDetachedBuild(t *testing.T) {
	t.Run("canceled_during_matching_build_preserves_published_entry", func(t *testing.T) {
		_, h, cleanup := openInternalQRDispatchHandle(t)
		defer cleanup()

		ctx, cancel := context.WithCancel(context.Background())
		var calls atomic.Int32
		h.qrPrepareHook = func(buildCtx context.Context, opts collections.QueryReadyColumnPreparationOptions) (*collections.QueryReadyColumnPreparedGeneration, error) {
			calls.Add(1)
			cancel() // cancel caller while detached build runs
			return h.col.PrepareQueryReadyColumnGeneration(buildCtx, opts)
		}

		prep, release, err := h.acquireQueryReadyPrepared(ctx, 0)
		if !errors.Is(err, context.Canceled) {
			if release != nil {
				release()
			}
			t.Fatalf("expected context.Canceled for canceled caller, got prep=%v err=%v", prep, err)
		}
		if calls.Load() != 1 {
			t.Fatalf("expected exactly 1 build call, got %d", calls.Load())
		}
		h.qrMu.Lock()
		published := h.qrEntry
		refs := 0
		if published != nil {
			refs = published.refs
		}
		h.qrMu.Unlock()
		if published == nil || refs != 0 {
			t.Fatalf("expected valid published entry with refs=0 preserved for other callers, got entry=%v refs=%d", published, refs)
		}

		// Subsequent non-canceled caller must hit the preserved entry without rebuilding.
		h.qrPrepareHook = nil
		got, rel, err := h.acquireQueryReadyPrepared(context.Background(), 0)
		if err != nil || got != published.prepared {
			if rel != nil {
				rel()
			}
			t.Fatalf("expected warm hit on preserved entry, got=%v want=%v err=%v", got, published.prepared, err)
		}
		rel()
	})

	t.Run("canceled_during_stamp_change_does_not_retry", func(t *testing.T) {
		dir, h, cleanup := openInternalQRDispatchHandle(t)
		defer cleanup()

		fc := makeInternalTestFrameCipher(t, 301, 0x41)
		defer collections.UnregisterColumnAssetCipher(dir)

		ctx, cancel := context.WithCancel(context.Background())
		var calls atomic.Int32
		h.qrPrepareHook = func(buildCtx context.Context, opts collections.QueryReadyColumnPreparationOptions) (*collections.QueryReadyColumnPreparedGeneration, error) {
			calls.Add(1)
			built, err := h.col.PrepareQueryReadyColumnGeneration(buildCtx, opts)
			// Flip cipher stamp and cancel caller so publication is rejected and
			// retry loop must exit immediately on ctx.Err() without rebuilding.
			collections.RegisterColumnAssetCipher(dir, fc)
			cancel()
			return built, err
		}

		prep, release, err := h.acquireQueryReadyPrepared(ctx, 0)
		if !errors.Is(err, context.Canceled) {
			if release != nil {
				release()
			}
			t.Fatalf("expected context.Canceled without retry, got prep=%v err=%v", prep, err)
		}
		if calls.Load() != 1 {
			t.Fatalf("canceled caller must not start a retry build: calls=%d want 1", calls.Load())
		}
	})
}

func TestSQLQueryReadyAcquireConcurrentPoliciesStayIndependentlyCoalesced(t *testing.T) {
	dir, h, cleanup := openInternalQRDispatchHandle(t)
	defer cleanup()

	fcB := makeInternalTestFrameCipher(t, 302, 0x42)
	defer collections.UnregisterColumnAssetCipher(dir)

	stampA := h.col.ColumnAssetCipherPolicyStamp()
	startedA := make(chan struct{})
	releaseA := make(chan struct{})
	startedB := make(chan struct{})
	releaseB := make(chan struct{})

	var callsA, callsB atomic.Int32
	h.qrPrepareHook = func(buildCtx context.Context, opts collections.QueryReadyColumnPreparationOptions) (*collections.QueryReadyColumnPreparedGeneration, error) {
		cur := h.col.ColumnAssetCipherPolicyStamp()
		built, err := h.col.PrepareQueryReadyColumnGeneration(buildCtx, opts)
		if cur == stampA {
			if callsA.Add(1) == 1 {
				close(startedA)
				<-releaseA
			}
		} else {
			if callsB.Add(1) == 1 {
				close(startedB)
				<-releaseB
			}
		}
		return built, err
	}

	// Start Caller A under stampA.
	type res struct {
		prep *collections.QueryReadyColumnPreparedGeneration
		rel  func()
		err  error
	}
	resA := make(chan res, 1)
	go func() {
		p, r, e := h.acquireQueryReadyPrepared(context.Background(), 0)
		resA <- res{p, r, e}
	}()
	<-startedA

	// Switch to stampB and launch two concurrent callers B1 & B2.
	collections.RegisterColumnAssetCipher(dir, fcB)
	stampB := h.col.ColumnAssetCipherPolicyStamp()
	if stampB == stampA {
		t.Fatal("expected distinct stampB")
	}

	resB1 := make(chan res, 1)
	go func() {
		p, r, e := h.acquireQueryReadyPrepared(context.Background(), 0)
		resB1 <- res{p, r, e}
	}()
	<-startedB

	// Both policy A and policy B must have independent inflight entries.
	h.qrMu.Lock()
	inflightCount := len(h.qrInflight)
	h.qrMu.Unlock()
	if inflightCount != 2 {
		close(releaseB)
		close(releaseA)
		t.Fatalf("expected 2 independent inflight entries (policy A and B), got %d", inflightCount)
	}

	// B2 must coalesce onto B1's inflight entry.
	resB2 := make(chan res, 1)
	go func() {
		p, r, e := h.acquireQueryReadyPrepared(context.Background(), 0)
		resB2 <- res{p, r, e}
	}()

	close(releaseB)
	b1 := <-resB1
	b2 := <-resB2
	if b1.err != nil || b2.err != nil {
		close(releaseA)
		t.Fatalf("expected B1 and B2 to succeed: b1=%v b2=%v", b1.err, b2.err)
	}
	if b1.prep != b2.prep {
		b1.rel()
		b2.rel()
		close(releaseA)
		t.Fatalf("expected B1 and B2 to coalesce to the same prepared generation")
	}
	if callsB.Load() != 1 {
		b1.rel()
		b2.rel()
		close(releaseA)
		t.Fatalf("expected policy B callers to coalesce into 1 build, got %d", callsB.Load())
	}

	// Policy A's inflight entry must still exist until A finishes.
	h.qrMu.Lock()
	stillHasA := len(h.qrInflight) == 1
	publishedB := h.qrEntry
	h.qrMu.Unlock()
	if !stillHasA || publishedB == nil || publishedB.key.cipherStamp != stampB {
		b1.rel()
		b2.rel()
		close(releaseA)
		t.Fatalf("unexpected state while A still running: stillHasA=%t entry=%+v", stillHasA, publishedB)
	}

	// Release older build A: it must NOT overwrite published entry B, and must
	// instead retry and receive entry B.
	close(releaseA)
	a := <-resA
	if a.err != nil {
		b1.rel()
		b2.rel()
		t.Fatalf("expected A retry to hit entry B, got %v", a.err)
	}
	if a.prep != b1.prep {
		a.rel()
		b1.rel()
		b2.rel()
		t.Fatalf("older build A must not replace newer published entry B")
	}
	h.qrMu.Lock()
	finalEntry := h.qrEntry
	finalInflight := len(h.qrInflight)
	h.qrMu.Unlock()
	if finalEntry != publishedB || finalInflight != 0 {
		t.Fatalf("expected entry B preserved and inflight empty: entry=%v inflight=%d", finalEntry, finalInflight)
	}
	a.rel()
	b1.rel()
	b2.rel()
}

func TestSQLQueryReadyAcquireRejectsTemporaryCipherChangeDuringPreparation(t *testing.T) {
	dir, h, cleanup := openInternalQRDispatchHandle(t)
	defer cleanup()

	fcTemp := makeInternalTestFrameCipher(t, 303, 0x43)
	stampA := h.col.ColumnAssetCipherPolicyStamp()

	var calls atomic.Int32
	var mu sync.Mutex
	var firstBuiltStamp collections.ColumnAssetCipherPolicyStamp
	h.qrPrepareHook = func(buildCtx context.Context, opts collections.QueryReadyColumnPreparationOptions) (*collections.QueryReadyColumnPreparedGeneration, error) {
		n := calls.Add(1)
		if n == 1 {
			// Temporarily switch to fcTemp for preparation, then restore back
			// to stampA before returning so liveStamp == stampA while the built
			// generation actually used stampB!
			collections.RegisterColumnAssetCipher(dir, fcTemp)
			built, err := h.col.PrepareQueryReadyColumnGeneration(buildCtx, opts)
			collections.UnregisterColumnAssetCipher(dir)
			if err == nil && built != nil {
				mu.Lock()
				firstBuiltStamp = built.CipherPolicyStamp()
				mu.Unlock()
			}
			return built, err
		}
		return h.col.PrepareQueryReadyColumnGeneration(buildCtx, opts)
	}

	prep, rel, err := h.acquireQueryReadyPrepared(context.Background(), 0)
	if err != nil {
		t.Fatalf("acquireQueryReadyPrepared: %v", err)
	}
	defer rel()

	if calls.Load() != 2 {
		t.Fatalf("expected mismatched temporary-cipher build to be rejected and rebuilt (calls=%d want 2)", calls.Load())
	}
	if firstBuiltStamp == stampA {
		t.Fatalf("expected first build to record temporary cipher stamp != stampA")
	}
	if prep.CipherPolicyStamp() != stampA {
		t.Fatalf("expected published generation to carry stampA=%+v, got %+v", stampA, prep.CipherPolicyStamp())
	}
	h.qrMu.Lock()
	published := h.qrEntry
	h.qrMu.Unlock()
	if published == nil || published.key.cipherStamp != stampA || published.prepared != prep {
		t.Fatalf("unexpected published entry after temporary cipher flip: %+v", published)
	}
}
