package sql

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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

func TestSQLQueryReadyAcquireBoundsConcurrentBuildsAcrossCipherChanges(t *testing.T) {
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
	var activeBuilds, maxConcurrent atomic.Int32
	h.qrPrepareHook = func(buildCtx context.Context, opts collections.QueryReadyColumnPreparationOptions) (*collections.QueryReadyColumnPreparedGeneration, error) {
		curActive := activeBuilds.Add(1)
		for {
			prev := maxConcurrent.Load()
			if curActive <= prev || maxConcurrent.CompareAndSwap(prev, curActive) {
				break
			}
		}
		defer activeBuilds.Add(-1)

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

	// Switch to stampB while build A is in flight.
	collections.RegisterColumnAssetCipher(dir, fcB)
	stampB := h.col.ColumnAssetCipherPolicyStamp()
	if stampB == stampA {
		close(releaseA)
		t.Fatal("expected distinct stampB")
	}

	// Caller B1 with a short deadline must wait on build A without launching a
	// second concurrent build, and return context.DeadlineExceeded promptly.
	ctxB1, cancelB1 := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancelB1()
	if p, r, err := h.acquireQueryReadyPrepared(ctxB1, 0); !errors.Is(err, context.DeadlineExceeded) {
		if r != nil {
			r()
		}
		close(releaseA)
		t.Fatalf("expected B1 to cancel while waiting on in-flight build A, got prep=%v err=%v", p, err)
	}
	if callsB.Load() != 0 {
		close(releaseA)
		t.Fatalf("policy B must not start concurrently while build A is in flight: callsB=%d", callsB.Load())
	}

	// Caller B2 (uncanceled) waits for build A without starting a concurrent build.
	resB2 := make(chan res, 1)
	go func() {
		p, r, e := h.acquireQueryReadyPrepared(context.Background(), 0)
		resB2 <- res{p, r, e}
	}()
	time.Sleep(40 * time.Millisecond)

	h.qrMu.Lock()
	inflightCount := len(h.qrInflight)
	h.qrMu.Unlock()
	if inflightCount != 1 || callsB.Load() != 0 {
		close(releaseA)
		close(releaseB)
		t.Fatalf("expected bounded concurrency (1 inflight, callsB=0), got inflight=%d callsB=%d", inflightCount, callsB.Load())
	}

	// Release older build A: A discards its stale stampA build, and A + B2
	// resample stampB and coalesce into ONE build under stampB.
	close(releaseA)
	<-startedB
	if maxConcurrent.Load() != 1 {
		close(releaseB)
		t.Fatalf("expected maxConcurrent builds == 1 across policy transition, got %d", maxConcurrent.Load())
	}
	close(releaseB)

	a := <-resA
	b2 := <-resB2
	if a.err != nil || b2.err != nil {
		if a.rel != nil {
			a.rel()
		}
		if b2.rel != nil {
			b2.rel()
		}
		t.Fatalf("expected A and B2 to succeed under stampB: a=%v b2=%v", a.err, b2.err)
	}
	defer a.rel()
	defer b2.rel()

	if a.prep != b2.prep {
		t.Fatalf("expected A and B2 to share the single published stampB generation")
	}
	if a.prep.CipherPolicyStamp() != stampB {
		t.Fatalf("expected published stampB=%+v, got %+v", stampB, a.prep.CipherPolicyStamp())
	}
	if callsB.Load() != 1 {
		t.Fatalf("expected exactly 1 build under stampB, got %d", callsB.Load())
	}
	if maxConcurrent.Load() != 1 {
		t.Fatalf("expected maxConcurrent == 1 throughout, got %d", maxConcurrent.Load())
	}
	h.qrMu.Lock()
	finalEntry := h.qrEntry
	finalInflight := len(h.qrInflight)
	h.qrMu.Unlock()
	if finalEntry == nil || finalEntry.key.cipherStamp != stampB || finalInflight != 0 {
		t.Fatalf("expected stampB entry published and inflight empty: entry=%+v inflight=%d", finalEntry, finalInflight)
	}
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

func TestSQLQueryReadyStaleCipherStampNotTreatedAsWarm(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
	opts.ValueLog.PointerThreshold = 128
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, closeDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = closeDB() }()

	mgr := collections.NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	var wideOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "grp", "path": "grp", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "val", "path": "val", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_00", "path": "extra_00", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_01", "path": "extra_01", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_02", "path": "extra_02", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_03", "path": "extra_03", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_04", "path": "extra_04", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_05", "path": "extra_05", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_06", "path": "extra_06", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_07", "path": "extra_07", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_08", "path": "extra_08", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_09", "path": "extra_09", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_10", "path": "extra_10", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "extra_11", "path": "extra_11", "value_type": "int64", "owner": "typed_column_part"}
			]
		}
	}`), &wideOpts); err != nil {
		t.Fatalf("unmarshal wideOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "wide_cipher_hits", Options: wideOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("wide_cipher_hits")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	ids := make([][]byte, 30)
	docs := make([][]byte, 30)
	groups := []string{"a", "b", "c"}
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("w-%03d", i))
		docs[i] = []byte(fmt.Sprintf(
			`{"grp":%q,"val":%d,"extra_00":1,"extra_01":2,"extra_02":3,"extra_03":4,"extra_04":5,"extra_05":6,"extra_06":7,"extra_07":8,"extra_08":9,"extra_09":10,"extra_10":11,"extra_11":12}`,
			groups[i%len(groups)], i+1,
		))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	connector := NewConnector(mgr, WithMaxMemoryBytes(1<<30), WithMaxScanDocs(1<<40))
	db := stdsql.OpenDB(connector)
	defer func() { _ = db.Close() }()

	// Acquire the cached collection handle and warm its QRBG generation under
	// the initial plaintext policy.
	_, h, err := connector.acquireCollection("wide_cipher_hits")
	if err != nil {
		t.Fatalf("acquireCollection: %v", err)
	}
	defer connector.releaseCollectionHandle(h)
	prep, rel, err := h.acquireQueryReadyPrepared(ctx, 0)
	if err != nil {
		t.Fatalf("acquireQueryReadyPrepared(warm): %v", err)
	}
	if prep == nil {
		t.Fatal("expected non-nil prepared generation")
	}
	rel()

	if !h.col.HasPreparedQueryReadyColumnGeneration() {
		t.Fatal("expected HasPreparedQueryReadyColumnGeneration() == true when warm under matching stamp")
	}
	if !h.hasPreparedQRBG() {
		t.Fatal("expected hasPreparedQRBG() == true when warm under matching stamp")
	}

	hitsBefore, missesBefore := connector.QueryReadyCacheStats()

	// Change the handle cipher policy without modifying collection data.
	fc := makeInternalTestFrameCipher(t, 304, 0x44)
	collections.RegisterColumnAssetCipher(dir, fc)
	defer collections.UnregisterColumnAssetCipher(dir)

	if h.col.HasPreparedQueryReadyColumnGeneration() {
		t.Fatal("expected HasPreparedQueryReadyColumnGeneration() == false after cipher policy change")
	}
	if h.hasPreparedQRBG() {
		t.Fatal("expected hasPreparedQRBG() == false after cipher policy change")
	}

	// An eligible wide-table query must take the non-QRBG scan path without
	// triggering a cold QRBG rebuild.
	const q = `SELECT grp, COUNT(*) AS cnt FROM wide_cipher_hits GROUP BY grp ORDER BY cnt DESC, grp ASC LIMIT 10`
	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		t.Fatalf("QueryContext after cipher change: %v", err)
	}
	var gotCount int
	for rows.Next() {
		var g string
		var cnt int64
		if err := rows.Scan(&g, &cnt); err != nil {
			_ = rows.Close()
			t.Fatalf("Scan: %v", err)
		}
		if cnt != 10 {
			_ = rows.Close()
			t.Fatalf("group %q count=%d want 10", g, cnt)
		}
		gotCount++
	}
	_ = rows.Close()
	if gotCount != 3 {
		t.Fatalf("expected 3 groups, got %d", gotCount)
	}
	hitsAfter, missesAfter := connector.QueryReadyCacheStats()
	if hitsAfter != hitsBefore || missesAfter != missesBefore {
		t.Fatalf("wide-table query after cipher change unexpectedly triggered QRBG cache (before hits=%d misses=%d, after hits=%d misses=%d)",
			hitsBefore, missesBefore, hitsAfter, missesAfter)
	}
	if h.col.HasPreparedQueryReadyColumnGeneration() || h.hasPreparedQRBG() {
		t.Fatal("wide-table query after cipher change unexpectedly rebuilt QRBG")
	}
}

func TestSQLQueryReadyFailedBuildAndWaiterRetryOnCipherPolicyChange(t *testing.T) {
	t.Run("policy_change_retries_builder_and_same_key_waiter", func(t *testing.T) {
		dir, h, cleanup := openInternalQRDispatchHandle(t)
		defer cleanup()

		fcB := makeInternalTestFrameCipher(t, 305, 0x45)
		defer collections.UnregisterColumnAssetCipher(dir)

		stampA := h.col.ColumnAssetCipherPolicyStamp()
		started1 := make(chan struct{})
		release1 := make(chan struct{})
		staleErr := errors.New("stale policy read failure")

		var calls atomic.Int32
		h.qrPrepareHook = func(buildCtx context.Context, opts collections.QueryReadyColumnPreparationOptions) (*collections.QueryReadyColumnPreparedGeneration, error) {
			n := calls.Add(1)
			if n == 1 {
				close(started1)
				<-release1
				return nil, staleErr
			}
			return h.col.PrepareQueryReadyColumnGeneration(buildCtx, opts)
		}

		type res struct {
			prep *collections.QueryReadyColumnPreparedGeneration
			rel  func()
			err  error
		}
		builderCh := make(chan res, 1)
		go func() {
			p, r, e := h.acquireQueryReadyPrepared(context.Background(), 0)
			builderCh <- res{p, r, e}
		}()
		<-started1

		// Launch a concurrent waiter while stampA is still active so it joins
		// the exact same-key in-flight build.
		waiterCh := make(chan res, 1)
		go func() {
			p, r, e := h.acquireQueryReadyPrepared(context.Background(), 0)
			waiterCh <- res{p, r, e}
		}()
		time.Sleep(50 * time.Millisecond)

		// Change the handle cipher policy while attempt 1 is in flight, then
		// let attempt 1 fail with staleErr.
		collections.RegisterColumnAssetCipher(dir, fcB)
		stampB := h.col.ColumnAssetCipherPolicyStamp()
		if stampB == stampA {
			close(release1)
			t.Fatal("expected distinct stampB")
		}
		close(release1)

		b := <-builderCh
		w := <-waiterCh
		if b.err != nil || w.err != nil {
			if b.rel != nil {
				b.rel()
			}
			if w.rel != nil {
				w.rel()
			}
			t.Fatalf("expected both builder and same-key waiter to retry and succeed under stampB: builder=%v waiter=%v", b.err, w.err)
		}
		defer b.rel()
		defer w.rel()

		if b.prep == nil || w.prep == nil {
			t.Fatalf("expected non-nil prepared generations: builder=%v waiter=%v", b.prep, w.prep)
		}
		if b.prep != w.prep {
			t.Fatalf("expected builder and waiter to share the single published stampB generation")
		}
		if b.prep.CipherPolicyStamp() != stampB {
			t.Fatalf("expected published stampB=%+v, got %+v", stampB, b.prep.CipherPolicyStamp())
		}
		if calls.Load() != 2 {
			t.Fatalf("expected exactly 2 build attempts (1 failed under stampA + 1 succeeded under stampB), got %d", calls.Load())
		}
	})

	t.Run("unchanged_policy_propagates_error_without_retrying", func(t *testing.T) {
		_, h, cleanup := openInternalQRDispatchHandle(t)
		defer cleanup()

		started := make(chan struct{})
		release := make(chan struct{})
		permErr := errors.New("permanent prepare failure")

		var calls atomic.Int32
		h.qrPrepareHook = func(buildCtx context.Context, opts collections.QueryReadyColumnPreparationOptions) (*collections.QueryReadyColumnPreparedGeneration, error) {
			calls.Add(1)
			close(started)
			<-release
			return nil, permErr
		}

		builderErrCh := make(chan error, 1)
		go func() {
			_, r, e := h.acquireQueryReadyPrepared(context.Background(), 0)
			if r != nil {
				r()
			}
			builderErrCh <- e
		}()
		<-started

		waiterErrCh := make(chan error, 1)
		go func() {
			_, r, e := h.acquireQueryReadyPrepared(context.Background(), 0)
			if r != nil {
				r()
			}
			waiterErrCh <- e
		}()
		time.Sleep(50 * time.Millisecond)
		close(release)

		bErr := <-builderErrCh
		wErr := <-waiterErrCh
		if !errors.Is(bErr, permErr) || !errors.Is(wErr, permErr) {
			t.Fatalf("expected permanent error propagated to both builder and waiter: builder=%v waiter=%v", bErr, wErr)
		}
		if calls.Load() != 1 {
			t.Fatalf("expected exactly 1 build attempt without retry, got %d", calls.Load())
		}
	})
}
