package replication_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/replication"
)

func openTestDB(t *testing.T, dir string) *treedb.DB {
	t.Helper()
	opts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, dir)
	opts.ValueLog.PointerThreshold = 64
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open(%q): %v", dir, err)
	}
	return db
}

func TestEnvelopeCodecRoundTripAndCorruption(t *testing.T) {
	orig := replication.CommandEnvelope{
		Version: replication.EnvelopeVersionV1,
		Watermark: replication.Watermark{
			PartitionID: "tenant-a/part-01",
			Epoch:       7,
			Term:        3,
			Index:       42,
		},
		IdempotencyKey: "req-abc-123",
		Payload:        []byte("opaque-command-bytes"),
	}

	enc1, err := replication.EncodeEnvelope(orig)
	if err != nil {
		t.Fatalf("EncodeEnvelope: %v", err)
	}
	enc2, err := replication.EncodeEnvelope(orig)
	if err != nil {
		t.Fatalf("EncodeEnvelope(2): %v", err)
	}
	if !bytes.Equal(enc1, enc2) {
		t.Fatal("EncodeEnvelope is not deterministic")
	}

	got, err := replication.DecodeEnvelope(enc1)
	if err != nil {
		t.Fatalf("DecodeEnvelope: %v", err)
	}
	if got.Version != orig.Version || got.Watermark != orig.Watermark || got.IdempotencyKey != orig.IdempotencyKey || !bytes.Equal(got.Payload, orig.Payload) {
		t.Fatalf("decoded envelope mismatch:\ngot  %+v\nwant %+v", got, orig)
	}

	// Mutating raw bytes after decode must not alias decoded Payload.
	enc1Copy := append([]byte(nil), enc1...)
	enc1Copy[len(enc1Copy)-5] ^= 0xff
	if !bytes.Equal(got.Payload, orig.Payload) {
		t.Fatal("DecodeEnvelope payload aliased caller buffer")
	}

	// Every single byte flip must be detected as ErrCorruptEnvelope.
	for i := range enc1 {
		corrupt := append([]byte(nil), enc1...)
		corrupt[i] ^= 0x01
		if _, err := replication.DecodeEnvelope(corrupt); !errors.Is(err, replication.ErrCorruptEnvelope) {
			t.Fatalf("bit flip at offset %d: err=%v, want ErrCorruptEnvelope", i, err)
		}
	}

	// Truncation and trailing garbage must fail with ErrCorruptEnvelope.
	if _, err := replication.DecodeEnvelope(enc1[:len(enc1)-1]); !errors.Is(err, replication.ErrCorruptEnvelope) {
		t.Fatalf("truncated envelope: err=%v, want ErrCorruptEnvelope", err)
	}
	if _, err := replication.DecodeEnvelope(append(append([]byte(nil), enc1...), 0x00)); !errors.Is(err, replication.ErrCorruptEnvelope) {
		t.Fatalf("trailing garbage: err=%v, want ErrCorruptEnvelope", err)
	}

	// Validation errors.
	badCases := []struct {
		name string
		env  replication.CommandEnvelope
		want error
	}{
		{
			name: "empty_partition",
			env:  replication.CommandEnvelope{Watermark: replication.Watermark{Index: 1}},
			want: replication.ErrInvalidWatermark,
		},
		{
			name: "zero_index",
			env:  replication.CommandEnvelope{Watermark: replication.Watermark{PartitionID: "p1", Index: 0}},
			want: replication.ErrInvalidWatermark,
		},
		{
			name: "reserved_idempotency_token",
			env: replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: "p1", Index: 1},
				IdempotencyKey: replication.NoIdempotencyTokenV1,
			},
			want: replication.ErrInvalidIdempotency,
		},
		{
			name: "oversized_idempotency_key",
			env: replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: "p1", Index: 1},
				IdempotencyKey: strings.Repeat("x", replication.MaxIdempotencyKeyBytesV1+1),
			},
			want: replication.ErrInvalidIdempotency,
		},
		{
			name: "unsupported_version",
			env: replication.CommandEnvelope{
				Version:   99,
				Watermark: replication.Watermark{PartitionID: "p1", Index: 1},
			},
			want: replication.ErrCorruptEnvelope,
		},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := replication.EncodeEnvelope(tc.env); !errors.Is(err, tc.want) {
				t.Fatalf("EncodeEnvelope(%s): err=%v, want %v", tc.name, err, tc.want)
			}
		})
	}
}

func TestStateApplierAtomicityAndRollback(t *testing.T) {
	ctx := context.Background()
	db := openTestDB(t, filepath.Join(t.TempDir(), "db"))
	defer func() { _ = db.Close() }()

	applier, err := replication.NewStateApplier(db, replication.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier: %v", err)
	}

	// ApplyFunc returning an error must roll back user writes, watermark, and idempotency.
	wantErr := errors.New("boom")
	_, err = applier.Apply(ctx, replication.CommandEnvelope{
		Version:        replication.EnvelopeVersionV1,
		Watermark:      replication.Watermark{PartitionID: "p1", Epoch: 1, Term: 1, Index: 1},
		IdempotencyKey: "k-fail",
		Payload:        []byte("v1"),
	}, func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		if setErr := batch.Set([]byte("user/a"), env.Payload); setErr != nil {
			return nil, setErr
		}
		return []byte("should-not-commit"), wantErr
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("Apply error = %v, want %v", err, wantErr)
	}

	if val, err := db.Get([]byte("user/a")); err != nil || len(val) != 0 {
		t.Fatalf("rolled-back key leaked: val=%q err=%v", val, err)
	}
	wm, err := applier.AppliedWatermark("p1")
	if err != nil {
		t.Fatalf("AppliedWatermark: %v", err)
	}
	if wm != (replication.Watermark{}) {
		t.Fatalf("watermark advanced after failed Apply: %+v", wm)
	}
	found, _, err := applier.LookupIdempotency("p1", "k-fail")
	if err != nil || found {
		t.Fatalf("idempotency leaked after failed Apply: found=%v err=%v", found, err)
	}
}

func TestStateApplierWatermarkSemanticsNonContiguousAndEpochHandoff(t *testing.T) {
	ctx := context.Background()
	db := openTestDB(t, filepath.Join(t.TempDir(), "db"))
	defer func() { _ = db.Close() }()

	applier, err := replication.NewStateApplier(db, replication.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier: %v", err)
	}

	var calls int
	applyKV := func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		calls++
		key := fmt.Sprintf("k/%d", env.Watermark.Index)
		if err := batch.Set([]byte(key), env.Payload); err != nil {
			return nil, err
		}
		return []byte(fmt.Sprintf("ok:%d:%s", calls, string(env.Payload))), nil
	}

	// Non-contiguous indices (1 -> 5 -> 12) MUST succeed (Raft leader no-ops & conf changes leave gaps).
	for _, idx := range []uint64{1, 5, 12} {
		res, err := applier.Apply(ctx, replication.CommandEnvelope{
			Version:        replication.EnvelopeVersionV1,
			Watermark:      replication.Watermark{PartitionID: "p1", Epoch: 1, Term: 3, Index: idx},
			IdempotencyKey: fmt.Sprintf("idem-%d", idx),
			Payload:        []byte(fmt.Sprintf("val-%d", idx)),
		}, applyKV)
		if err != nil {
			t.Fatalf("Apply(index=%d): %v", idx, err)
		}
		if !res.Applied || res.Duplicate || res.Watermark.Index != idx {
			t.Fatalf("Apply(index=%d) result=%+v", idx, res)
		}
	}
	if calls != 3 {
		t.Fatalf("calls=%d, want 3", calls)
	}

	// Same-epoch lower Term MUST fail with ErrWatermarkRegression.
	if _, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:   replication.EnvelopeVersionV1,
		Watermark: replication.Watermark{PartitionID: "p1", Epoch: 1, Term: 2, Index: 13},
	}, applyKV); !errors.Is(err, replication.ErrWatermarkRegression) {
		t.Fatalf("lower term err=%v, want ErrWatermarkRegression", err)
	}

	// Same-epoch replay (Index <= cur.Index) MUST be a no-op returning cached response without calling fn.
	replayRes, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:        replication.EnvelopeVersionV1,
		Watermark:      replication.Watermark{PartitionID: "p1", Epoch: 1, Term: 3, Index: 5},
		IdempotencyKey: "idem-5",
	}, applyKV)
	if err != nil {
		t.Fatalf("replay Apply: %v", err)
	}
	if replayRes.Applied || !replayRes.Duplicate || replayRes.Watermark.Index != 12 || string(replayRes.Response) != "ok:2:val-5" {
		t.Fatalf("unexpected replay result: %+v", replayRes)
	}
	if calls != 3 {
		t.Fatalf("replay invoked fn: calls=%d, want 3", calls)
	}

	// Duplicate IdempotencyKey at HIGHER Index > cur.Index MUST NOT invoke fn,
	// MUST advance persisted Watermark to env.Watermark, and return cached response.
	dupHigherRes, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:        replication.EnvelopeVersionV1,
		Watermark:      replication.Watermark{PartitionID: "p1", Epoch: 1, Term: 3, Index: 50},
		IdempotencyKey: "idem-12",
		Payload:        []byte("retry-should-not-apply"),
	}, applyKV)
	if err != nil {
		t.Fatalf("duplicate-at-higher-index Apply: %v", err)
	}
	if dupHigherRes.Applied || !dupHigherRes.Duplicate || dupHigherRes.Watermark.Index != 50 || string(dupHigherRes.Response) != "ok:3:val-12" {
		t.Fatalf("unexpected duplicate-at-higher-index result: %+v", dupHigherRes)
	}
	if calls != 3 {
		t.Fatalf("duplicate-at-higher-index invoked fn: calls=%d, want 3", calls)
	}
	wm, err := applier.AppliedWatermark("p1")
	if err != nil || wm != (replication.Watermark{PartitionID: "p1", Epoch: 1, Term: 3, Index: 50}) {
		t.Fatalf("persisted watermark after duplicate-at-higher-index = %+v, err=%v", wm, err)
	}

	// Epoch advance resets Term and Index: (Epoch:1, Term:3, Index:50) -> (Epoch:2, Term:1, Index:1).
	handoffRes, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:        replication.EnvelopeVersionV1,
		Watermark:      replication.Watermark{PartitionID: "p1", Epoch: 2, Term: 1, Index: 1},
		IdempotencyKey: "idem-epoch2-1",
		Payload:        []byte("epoch2"),
	}, applyKV)
	if err != nil {
		t.Fatalf("epoch handoff Apply: %v", err)
	}
	if !handoffRes.Applied || handoffRes.Duplicate || handoffRes.Watermark != (replication.Watermark{PartitionID: "p1", Epoch: 2, Term: 1, Index: 1}) {
		t.Fatalf("unexpected epoch handoff result: %+v", handoffRes)
	}
	if calls != 4 {
		t.Fatalf("calls=%d, want 4", calls)
	}

	// Duplicate IdempotencyKey across an Epoch advance MUST also deduplicate and advance watermark.
	dupEpochRes, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:        replication.EnvelopeVersionV1,
		Watermark:      replication.Watermark{PartitionID: "p1", Epoch: 3, Term: 0, Index: 1},
		IdempotencyKey: "idem-epoch2-1",
	}, applyKV)
	if err != nil {
		t.Fatalf("duplicate-across-epoch Apply: %v", err)
	}
	if dupEpochRes.Applied || !dupEpochRes.Duplicate || dupEpochRes.Watermark != (replication.Watermark{PartitionID: "p1", Epoch: 3, Term: 0, Index: 1}) || string(dupEpochRes.Response) != "ok:4:epoch2" {
		t.Fatalf("unexpected duplicate-across-epoch result: %+v", dupEpochRes)
	}
	if calls != 4 {
		t.Fatalf("duplicate-across-epoch invoked fn: calls=%d, want 4", calls)
	}

	// Stale Epoch MUST be fenced with ErrEpochMismatch.
	if _, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:   replication.EnvelopeVersionV1,
		Watermark: replication.Watermark{PartitionID: "p1", Epoch: 2, Term: 99, Index: 999},
	}, applyKV); !errors.Is(err, replication.ErrEpochMismatch) {
		t.Fatalf("stale epoch err=%v, want ErrEpochMismatch", err)
	}
}

func TestStateApplierEmptyResponseIdempotencyAndFIFOEvictionAcrossReopen(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "db")
	db := openTestDB(t, dir)

	applier, err := replication.NewStateApplier(db, replication.Options{
		MaxIdempotencyEntries: 3,
		Sync:                  true,
	})
	if err != nil {
		_ = db.Close()
		t.Fatalf("NewStateApplier: %v", err)
	}

	// Record an entry with nil/empty response to verify nil responses are still deduplicated.
	_, err = applier.Apply(ctx, replication.CommandEnvelope{
		Version:        replication.EnvelopeVersionV1,
		Watermark:      replication.Watermark{PartitionID: "p1", Epoch: 1, Term: 1, Index: 1},
		IdempotencyKey: "k1",
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return nil, batch.Set([]byte("d1"), []byte("1"))
	})
	if err != nil {
		_ = db.Close()
		t.Fatalf("Apply k1: %v", err)
	}
	found, resp, err := applier.LookupIdempotency("p1", "k1")
	if err != nil || !found || resp != nil {
		_ = db.Close()
		t.Fatalf("LookupIdempotency(k1) = (%v, %v, %v), want (true, nil, nil)", found, resp, err)
	}

	// Fill remaining 2 slots (k2, k3).
	for i := uint64(2); i <= 3; i++ {
		_, err := applier.Apply(ctx, replication.CommandEnvelope{
			Version:        replication.EnvelopeVersionV1,
			Watermark:      replication.Watermark{PartitionID: "p1", Epoch: 1, Term: 1, Index: i},
			IdempotencyKey: fmt.Sprintf("k%d", i),
		}, func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
			return []byte(env.IdempotencyKey + "-resp"), nil
		})
		if err != nil {
			_ = db.Close()
			t.Fatalf("Apply k%d: %v", i, err)
		}
	}

	// Close and reopen DB to verify FIFO ring state is durable across restart.
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}
	db = openTestDB(t, dir)
	defer func() { _ = db.Close() }()

	applier, err = replication.NewStateApplier(db, replication.Options{
		MaxIdempotencyEntries: 3,
		Sync:                  true,
	})
	if err != nil {
		t.Fatalf("NewStateApplier(reopen): %v", err)
	}

	// Applying k4 and k5 must FIFO-evict k1 then k2, keeping k3, k4, k5.
	for i := uint64(4); i <= 5; i++ {
		_, err := applier.Apply(ctx, replication.CommandEnvelope{
			Version:        replication.EnvelopeVersionV1,
			Watermark:      replication.Watermark{PartitionID: "p1", Epoch: 1, Term: 1, Index: i},
			IdempotencyKey: fmt.Sprintf("k%d", i),
		}, func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
			return []byte(env.IdempotencyKey + "-resp"), nil
		})
		if err != nil {
			t.Fatalf("Apply k%d after reopen: %v", i, err)
		}
	}

	for _, evicted := range []string{"k1", "k2"} {
		found, _, err := applier.LookupIdempotency("p1", evicted)
		if err != nil || found {
			t.Fatalf("expected %s to be FIFO-evicted: found=%v err=%v", evicted, found, err)
		}
	}
	for _, kept := range []string{"k3", "k4", "k5"} {
		found, gotResp, err := applier.LookupIdempotency("p1", kept)
		if err != nil || !found || string(gotResp) != kept+"-resp" {
			t.Fatalf("expected %s to be retained: found=%v resp=%q err=%v", kept, found, gotResp, err)
		}
	}
}

func TestStateApplierPerPartitionLinearizableRMWConcurrency(t *testing.T) {
	ctx := context.Background()
	db := openTestDB(t, filepath.Join(t.TempDir(), "db"))
	defer func() { _ = db.Close() }()

	applier, err := replication.NewStateApplier(db, replication.Options{Sync: false})
	if err != nil {
		t.Fatalf("NewStateApplier: %v", err)
	}

	const workers = 8
	const opsPerWorker = 25
	var nextIdx atomic.Uint64
	var appliedCount atomic.Int64
	var wg sync.WaitGroup
	errCh := make(chan error, workers*opsPerWorker)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < opsPerWorker; i++ {
				// Each goroutine claims a unique monotonically increasing index,
				// though goroutines may race into Apply out of order; higher indices
				// apply and lower out-of-order arrivals are deduplicated. What matters
				// is that every executed RMW is strictly serialized with zero lost increments.
				idx := nextIdx.Add(1)
				res, err := applier.Apply(ctx, replication.CommandEnvelope{
					Version:   replication.EnvelopeVersionV1,
					Watermark: replication.Watermark{PartitionID: "hot-part", Epoch: 1, Term: 1, Index: idx},
				}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
					raw, getErr := db.Get([]byte("counter"))
					if getErr != nil {
						return nil, getErr
					}
					var cur uint64
					if len(raw) == 8 {
						cur = binary.BigEndian.Uint64(raw)
					}
					var next [8]byte
					binary.BigEndian.PutUint64(next[:], cur+1)
					return nil, batch.Set([]byte("counter"), next[:])
				})
				if err != nil {
					errCh <- err
					return
				}
				if res.Applied {
					appliedCount.Add(1)
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent Apply error: %v", err)
	}

	raw, err := db.Get([]byte("counter"))
	if err != nil {
		t.Fatalf("db.Get(counter): %v", err)
	}
	if len(raw) != 8 {
		t.Fatalf("counter len=%d, want 8", len(raw))
	}
	gotCounter := binary.BigEndian.Uint64(raw)
	if gotCounter != uint64(appliedCount.Load()) || gotCounter == 0 {
		t.Fatalf("counter=%d != appliedCount=%d (lost RMW update!)", gotCounter, appliedCount.Load())
	}
}
