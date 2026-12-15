package replication_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
	gotCopy, err := replication.DecodeEnvelope(enc1Copy)
	if err != nil {
		t.Fatalf("DecodeEnvelope(copy): %v", err)
	}
	enc1Copy[len(enc1Copy)-5] ^= 0xff
	if !bytes.Equal(gotCopy.Payload, orig.Payload) {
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
			name: "invalid_utf8_partition",
			env:  replication.CommandEnvelope{Watermark: replication.Watermark{PartitionID: "\xff", Index: 1}},
			want: replication.ErrInvalidWatermark,
		},
		{
			name: "nul_byte_partition",
			env:  replication.CommandEnvelope{Watermark: replication.Watermark{PartitionID: "part\x001", Index: 1}},
			want: replication.ErrInvalidWatermark,
		},
		{
			name: "oversized_partition",
			env: replication.CommandEnvelope{Watermark: replication.Watermark{
				PartitionID: strings.Repeat("a", replication.MaxPartitionIDBytes+1),
				Index:       1,
			}},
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

	// Exact MaxPartitionIDBytes boundary MUST be accepted.
	maxPartEnv := replication.CommandEnvelope{
		Version:   replication.EnvelopeVersionV1,
		Watermark: replication.Watermark{PartitionID: strings.Repeat("p", replication.MaxPartitionIDBytes), Index: 1},
	}
	rawMax, err := replication.EncodeEnvelope(maxPartEnv)
	if err != nil {
		t.Fatalf("EncodeEnvelope(MaxPartitionIDBytes): %v", err)
	}
	if decodedMax, err := replication.DecodeEnvelope(rawMax); err != nil || decodedMax.Watermark.PartitionID != maxPartEnv.Watermark.PartitionID {
		t.Fatalf("DecodeEnvelope(MaxPartitionIDBytes): got=%+v err=%v", decodedMax, err)
	}

	// Craft raw wire frames with valid CRC32C carrying invalid UTF-8 / NUL / oversized PartitionIDs
	// to verify DecodeEnvelope rejects them with ErrInvalidWatermark.
	craftRawEnvelope := func(partID string) []byte {
		buf := make([]byte, 41+len(partID)+4)
		copy(buf[0:4], "TDBE")
		buf[4] = replication.EnvelopeVersionV1
		binary.BigEndian.PutUint64(buf[5:13], 1)
		binary.BigEndian.PutUint64(buf[13:21], 1)
		binary.BigEndian.PutUint64(buf[21:29], 1)
		binary.BigEndian.PutUint32(buf[29:33], uint32(len(partID)))
		copy(buf[41:], partID)
		sum := crc32.Checksum(buf[:41+len(partID)], crc32.MakeTable(crc32.Castagnoli))
		binary.BigEndian.PutUint32(buf[41+len(partID):], sum)
		return buf
	}
	for _, badPart := range []string{"\xff", "p\x001", strings.Repeat("z", replication.MaxPartitionIDBytes+1)} {
		if _, err := replication.DecodeEnvelope(craftRawEnvelope(badPart)); !errors.Is(err, replication.ErrInvalidWatermark) {
			t.Fatalf("DecodeEnvelope(badPart len=%d): err=%v, want ErrInvalidWatermark", len(badPart), err)
		}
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

func TestStateApplierSharedLockAcrossInstancesAndContextCancel(t *testing.T) {
	ctx := context.Background()
	db := openTestDB(t, filepath.Join(t.TempDir(), "db"))
	defer func() { _ = db.Close() }()

	// Two separate StateApplier instances sharing the same (db, KeyPrefix) must
	// serialize RMW operations on the same partition without losing increments.
	applierA, err := replication.NewStateApplier(db, replication.Options{KeyPrefix: "shared/", Sync: false})
	if err != nil {
		t.Fatalf("NewStateApplier(A): %v", err)
	}
	applierB, err := replication.NewStateApplier(db, replication.Options{KeyPrefix: "shared/", Sync: false})
	if err != nil {
		t.Fatalf("NewStateApplier(B): %v", err)
	}

	const workers = 8
	const opsPerWorker = 20
	var nextIdx atomic.Uint64
	var appliedCount atomic.Int64
	var wg sync.WaitGroup
	errCh := make(chan error, workers*opsPerWorker)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		ap := applierA
		if w%2 == 1 {
			ap = applierB
		}
		go func(ap *replication.StateApplier) {
			defer wg.Done()
			for i := 0; i < opsPerWorker; i++ {
				idx := nextIdx.Add(1)
				res, err := ap.Apply(ctx, replication.CommandEnvelope{
					Version:   replication.EnvelopeVersionV1,
					Watermark: replication.Watermark{PartitionID: "shared-part", Epoch: 1, Term: 1, Index: idx},
				}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
					raw, getErr := db.Get([]byte("shared-counter"))
					if getErr != nil {
						return nil, getErr
					}
					var cur uint64
					if len(raw) == 8 {
						cur = binary.BigEndian.Uint64(raw)
					}
					var next [8]byte
					binary.BigEndian.PutUint64(next[:], cur+1)
					return nil, batch.Set([]byte("shared-counter"), next[:])
				})
				if err != nil {
					errCh <- err
					return
				}
				if res.Applied {
					appliedCount.Add(1)
				}
			}
		}(ap)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("shared-instance Apply error: %v", err)
	}
	raw, err := db.Get([]byte("shared-counter"))
	if err != nil || len(raw) != 8 {
		t.Fatalf("db.Get(shared-counter): len=%d err=%v", len(raw), err)
	}
	if got := binary.BigEndian.Uint64(raw); got != uint64(appliedCount.Load()) || got == 0 {
		t.Fatalf("shared-counter=%d != appliedCount=%d (shared lock failed to serialize instances)", got, appliedCount.Load())
	}

	// Queued Apply must unblock immediately when its context cancels while another
	// Apply holds the partition lock.
	entered := make(chan struct{})
	release := make(chan struct{})
	holderErr := make(chan error, 1)
	go func() {
		_, err := applierA.Apply(ctx, replication.CommandEnvelope{
			Version:   replication.EnvelopeVersionV1,
			Watermark: replication.Watermark{PartitionID: "cancel-part", Epoch: 1, Term: 1, Index: 1},
		}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
			close(entered)
			<-release
			return nil, batch.Set([]byte("cancel-k1"), []byte("v1"))
		})
		holderErr <- err
	}()

	<-entered

	waitCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, waitErr := applierB.Apply(waitCtx, replication.CommandEnvelope{
		Version:   replication.EnvelopeVersionV1,
		Watermark: replication.Watermark{PartitionID: "cancel-part", Epoch: 1, Term: 1, Index: 2},
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return nil, batch.Set([]byte("cancel-k2"), []byte("v2"))
	})
	elapsed := time.Since(start)
	if !errors.Is(waitErr, context.DeadlineExceeded) {
		close(release)
		t.Fatalf("queued Apply err=%v, want context.DeadlineExceeded", waitErr)
	}
	if elapsed > 2*time.Second {
		close(release)
		t.Fatalf("queued Apply did not unblock promptly on ctx cancel (elapsed=%v)", elapsed)
	}

	close(release)
	if err := <-holderErr; err != nil {
		t.Fatalf("holder Apply failed: %v", err)
	}
}

func TestStateApplierUnambiguousPrefixBoundaryAndNULRejection(t *testing.T) {
	ctx := context.Background()
	db := openTestDB(t, filepath.Join(t.TempDir(), "db"))
	defer func() { _ = db.Close() }()

	if _, err := replication.NewStateApplier(db, replication.Options{KeyPrefix: "bad\x00prefix"}); err == nil {
		t.Fatal("expected NewStateApplier to reject KeyPrefix containing NUL byte")
	}

	applierA, err := replication.NewStateApplier(db, replication.Options{KeyPrefix: "r/", Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier(A): %v", err)
	}
	applierB, err := replication.NewStateApplier(db, replication.Options{KeyPrefix: "r/wm/", Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier(B): %v", err)
	}

	wmA := replication.Watermark{PartitionID: "wm/p", Epoch: 1, Term: 1, Index: 7}
	wmB := replication.Watermark{PartitionID: "p", Epoch: 2, Term: 3, Index: 9}

	if _, err := applierA.Apply(ctx, replication.CommandEnvelope{
		Version:        replication.EnvelopeVersionV1,
		Watermark:      wmA,
		IdempotencyKey: "k-shared",
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return []byte("resp-A"), batch.Set([]byte("dataA"), []byte("A"))
	}); err != nil {
		t.Fatalf("Apply(A): %v", err)
	}
	if _, err := applierB.Apply(ctx, replication.CommandEnvelope{
		Version:        replication.EnvelopeVersionV1,
		Watermark:      wmB,
		IdempotencyKey: "k-shared",
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return []byte("resp-B"), batch.Set([]byte("dataB"), []byte("B"))
	}); err != nil {
		t.Fatalf("Apply(B): %v", err)
	}

	gotA, err := applierA.AppliedWatermark("wm/p")
	if err != nil || gotA != wmA {
		t.Fatalf("AppliedWatermark(A) = %+v (err=%v), want %+v", gotA, err, wmA)
	}
	gotB, err := applierB.AppliedWatermark("p")
	if err != nil || gotB != wmB {
		t.Fatalf("AppliedWatermark(B) = %+v (err=%v), want %+v", gotB, err, wmB)
	}

	foundA, respA, err := applierA.LookupIdempotency("wm/p", "k-shared")
	if err != nil || !foundA || string(respA) != "resp-A" {
		t.Fatalf("LookupIdempotency(A) = (%v, %q, %v)", foundA, respA, err)
	}
	foundB, respB, err := applierB.LookupIdempotency("p", "k-shared")
	if err != nil || !foundB || string(respB) != "resp-B" {
		t.Fatalf("LookupIdempotency(B) = (%v, %q, %v)", foundB, respB, err)
	}
}

func TestStateApplierForbidsCallbackCommitAndClose(t *testing.T) {
	ctx := context.Background()
	db := openTestDB(t, filepath.Join(t.TempDir(), "db"))
	defer func() { _ = db.Close() }()

	applier, err := replication.NewStateApplier(db, replication.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier: %v", err)
	}

	cases := []struct {
		name string
		fn   replication.ApplyFunc
	}{
		{
			name: "write_return_err",
			fn: func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
				if err := batch.Set([]byte("leaked"), []byte("1")); err != nil {
					return nil, err
				}
				return nil, batch.Write()
			},
		},
		{
			name: "write_sync_return_err",
			fn: func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
				if err := batch.Set([]byte("leaked"), []byte("1")); err != nil {
					return nil, err
				}
				return nil, batch.WriteSync()
			},
		},
		{
			name: "close_return_err",
			fn: func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
				if err := batch.Set([]byte("leaked"), []byte("1")); err != nil {
					return nil, err
				}
				return nil, batch.Close()
			},
		},
		{
			name: "write_ignored_error",
			fn: func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
				if err := batch.Set([]byte("leaked"), []byte("1")); err != nil {
					return nil, err
				}
				_ = batch.Write()
				return []byte("ignored"), nil
			},
		},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			partID := fmt.Sprintf("forbid-%d", i)
			_, err := applier.Apply(ctx, replication.CommandEnvelope{
				Version:   replication.EnvelopeVersionV1,
				Watermark: replication.Watermark{PartitionID: partID, Epoch: 1, Term: 1, Index: 1},
			}, tc.fn)
			if !errors.Is(err, replication.ErrBatchCommitForbidden) {
				t.Fatalf("Apply(%s) err=%v, want ErrBatchCommitForbidden", tc.name, err)
			}
			if val, getErr := db.Get([]byte("leaked")); getErr != nil || len(val) != 0 {
				t.Fatalf("Apply(%s) leaked uncommitted write: val=%q err=%v", tc.name, val, getErr)
			}
			if wm, wmErr := applier.AppliedWatermark(partID); wmErr != nil || wm != (replication.Watermark{}) {
				t.Fatalf("Apply(%s) advanced watermark: wm=%+v err=%v", tc.name, wm, wmErr)
			}
		})
	}
}

func TestStateApplierCallbackSafeReads(t *testing.T) {
	ctx := context.Background()
	db := openTestDB(t, filepath.Join(t.TempDir(), "db"))
	defer func() { _ = db.Close() }()

	applier, err := replication.NewStateApplier(db, replication.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier: %v", err)
	}

	wm1 := replication.Watermark{PartitionID: "cb-part", Epoch: 1, Term: 1, Index: 1}
	if _, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:        replication.EnvelopeVersionV1,
		Watermark:      wm1,
		IdempotencyKey: "k1",
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return []byte("resp-1"), batch.Set([]byte("cb/1"), []byte("one"))
	}); err != nil {
		t.Fatalf("Apply(1): %v", err)
	}

	// Calling AppliedWatermark and LookupIdempotency inside ApplyFunc must not deadlock
	// and must observe the previously committed watermark and idempotency entry.
	wm2 := replication.Watermark{PartitionID: "cb-part", Epoch: 1, Term: 1, Index: 2}
	var observedWM replication.Watermark
	var observedFound bool
	var observedResp []byte
	if _, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:        replication.EnvelopeVersionV1,
		Watermark:      wm2,
		IdempotencyKey: "k2",
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		var readErr error
		observedWM, readErr = applier.AppliedWatermark("cb-part")
		if readErr != nil {
			return nil, readErr
		}
		observedFound, observedResp, readErr = applier.LookupIdempotency("cb-part", "k1")
		if readErr != nil {
			return nil, readErr
		}
		return []byte("resp-2"), batch.Set([]byte("cb/2"), []byte("two"))
	}); err != nil {
		t.Fatalf("Apply(2): %v", err)
	}
	if observedWM != wm1 {
		t.Fatalf("observedWM inside ApplyFunc = %+v, want %+v", observedWM, wm1)
	}
	if !observedFound || string(observedResp) != "resp-1" {
		t.Fatalf("observed LookupIdempotency inside ApplyFunc = (%v, %q), want (true, resp-1)", observedFound, observedResp)
	}
}
