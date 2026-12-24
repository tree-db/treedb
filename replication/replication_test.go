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

func TestStateApplierApplyBatch_HappyPathEmptyAndValidation(t *testing.T) {
	ctx := context.Background()
	db := openTestDB(t, filepath.Join(t.TempDir(), "db"))
	defer func() { _ = db.Close() }()

	applier, err := replication.NewStateApplier(db, replication.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier: %v", err)
	}

	// Verify StateApplier satisfies the optional BatchApplier extension interface.
	var batchApplier replication.BatchApplier = applier

	// Nil receiver / nil fn / canceled context validation.
	var nilApplier *replication.StateApplier
	if _, err := nilApplier.ApplyBatch(ctx, nil, func(treedb.Batch, replication.CommandEnvelope) ([]byte, error) {
		return nil, nil
	}); err == nil {
		t.Fatal("expected error on nil StateApplier")
	}
	if _, err := batchApplier.ApplyBatch(ctx, nil, nil); err == nil {
		t.Fatal("expected error on nil ApplyFunc")
	}
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := batchApplier.ApplyBatch(canceledCtx, nil, func(treedb.Batch, replication.CommandEnvelope) ([]byte, error) {
		return nil, nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx err=%v, want context.Canceled", err)
	}

	// Empty slice returns nil, nil without calling fn or mutating DB.
	var fnCalls int
	noopFn := func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		fnCalls++
		return nil, batch.Set([]byte("should-not-write"), env.Payload)
	}
	var nilCtx context.Context
	res, err := batchApplier.ApplyBatch(nilCtx, nil, noopFn)
	if err != nil || res != nil {
		t.Fatalf("ApplyBatch(nil) = (%v, %v), want (nil, nil)", res, err)
	}
	res, err = batchApplier.ApplyBatch(ctx, []replication.CommandEnvelope{}, noopFn)
	if err != nil || res != nil {
		t.Fatalf("ApplyBatch(empty) = (%v, %v), want (nil, nil)", res, err)
	}
	if fnCalls != 0 {
		t.Fatalf("empty ApplyBatch called fn %d times", fnCalls)
	}

	// Upfront validation failures must reject without invoking fn or mutating DB.
	badBatches := []struct {
		name string
		envs []replication.CommandEnvelope
		want error
	}{
		{
			name: "mixed_partitions",
			envs: []replication.CommandEnvelope{
				{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "p1", Epoch: 1, Term: 1, Index: 1}},
				{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "p2", Epoch: 1, Term: 1, Index: 2}},
			},
			want: replication.ErrInvalidWatermark,
		},
		{
			name: "unsupported_version_second",
			envs: []replication.CommandEnvelope{
				{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "p1", Epoch: 1, Term: 1, Index: 1}},
				{Version: 99, Watermark: replication.Watermark{PartitionID: "p1", Epoch: 1, Term: 1, Index: 2}},
			},
			want: replication.ErrCorruptEnvelope,
		},
		{
			name: "zero_index_second",
			envs: []replication.CommandEnvelope{
				{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "p1", Epoch: 1, Term: 1, Index: 1}},
				{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "p1", Epoch: 1, Term: 1, Index: 0}},
			},
			want: replication.ErrInvalidWatermark,
		},
		{
			name: "invalid_idempotency_key_second",
			envs: []replication.CommandEnvelope{
				{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "p1", Epoch: 1, Term: 1, Index: 1}},
				{
					Version:        replication.EnvelopeVersionV1,
					Watermark:      replication.Watermark{PartitionID: "p1", Epoch: 1, Term: 1, Index: 2},
					IdempotencyKey: replication.NoIdempotencyTokenV1,
				},
			},
			want: replication.ErrInvalidIdempotency,
		},
	}
	for _, tc := range badBatches {
		t.Run(tc.name, func(t *testing.T) {
			fnCalls = 0
			if _, err := batchApplier.ApplyBatch(ctx, tc.envs, noopFn); !errors.Is(err, tc.want) {
				t.Fatalf("ApplyBatch(%s) err=%v, want %v", tc.name, err, tc.want)
			}
			if fnCalls != 0 {
				t.Fatalf("ApplyBatch(%s) invoked fn %d times on invalid input", tc.name, fnCalls)
			}
			wm, wmErr := applier.AppliedWatermark("p1")
			if wmErr != nil || wm != (replication.Watermark{}) {
				t.Fatalf("ApplyBatch(%s) mutated watermark: %+v err=%v", tc.name, wm, wmErr)
			}
		})
	}

	// Happy path with Version==0 normalization (must NOT mutate caller's envs slice).
	callerEnvs := []replication.CommandEnvelope{
		{
			Version:        0,
			Watermark:      replication.Watermark{PartitionID: "p1", Epoch: 1, Term: 2, Index: 1},
			IdempotencyKey: "k-1",
			Payload:        []byte("v1"),
		},
		{
			Version:        0,
			Watermark:      replication.Watermark{PartitionID: "p1", Epoch: 1, Term: 2, Index: 5},
			IdempotencyKey: "k-5",
			Payload:        []byte("v5"),
		},
		{
			Version:        replication.EnvelopeVersionV1,
			Watermark:      replication.Watermark{PartitionID: "p1", Epoch: 2, Term: 1, Index: 1},
			IdempotencyKey: "k-e2-1",
			Payload:        []byte("ve2"),
		},
	}

	var seenVersions []uint8
	results, err := batchApplier.ApplyBatch(ctx, callerEnvs, func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		seenVersions = append(seenVersions, env.Version)
		key := fmt.Sprintf("kv/%d/%d", env.Watermark.Epoch, env.Watermark.Index)
		if err := batch.Set([]byte(key), env.Payload); err != nil {
			return nil, err
		}
		return append([]byte("ok:"), env.Payload...), nil
	})
	if err != nil {
		t.Fatalf("ApplyBatch happy path: %v", err)
	}
	if len(results) != len(callerEnvs) {
		t.Fatalf("len(results)=%d, want %d", len(results), len(callerEnvs))
	}
	// Caller slice must remain untouched.
	if callerEnvs[0].Version != 0 || callerEnvs[1].Version != 0 {
		t.Fatalf("ApplyBatch mutated caller envs versions: %d, %d", callerEnvs[0].Version, callerEnvs[1].Version)
	}
	for i, v := range seenVersions {
		if v != replication.EnvelopeVersionV1 {
			t.Fatalf("fn saw Version=%d at index %d, want %d", v, i, replication.EnvelopeVersionV1)
		}
	}
	for i, r := range results {
		if !r.Applied || r.Duplicate || r.Watermark != callerEnvs[i].Watermark {
			t.Fatalf("results[%d] = %+v, want applied watermark %+v", i, r, callerEnvs[i].Watermark)
		}
		wantResp := "ok:" + string(callerEnvs[i].Payload)
		if string(r.Response) != wantResp {
			t.Fatalf("results[%d].Response = %q, want %q", i, r.Response, wantResp)
		}
	}
	wm, err := applier.AppliedWatermark("p1")
	if err != nil || wm != callerEnvs[2].Watermark {
		t.Fatalf("AppliedWatermark = %+v (err=%v), want %+v", wm, err, callerEnvs[2].Watermark)
	}
	for _, tc := range []struct {
		key  string
		want string
	}{
		{"kv/1/1", "v1"},
		{"kv/1/5", "v5"},
		{"kv/2/1", "ve2"},
	} {
		val, getErr := db.Get([]byte(tc.key))
		if getErr != nil || string(val) != tc.want {
			t.Fatalf("db.Get(%q) = (%q, %v), want %q", tc.key, val, getErr, tc.want)
		}
	}
}

func TestStateApplierApplyBatch_AtomicityRollback(t *testing.T) {
	ctx := context.Background()
	db := openTestDB(t, filepath.Join(t.TempDir(), "db"))
	defer func() { _ = db.Close() }()

	applier, err := replication.NewStateApplier(db, replication.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier: %v", err)
	}

	// Seed an initial committed watermark so we verify rollback restores exact pre-batch state.
	seedWM := replication.Watermark{PartitionID: "rb", Epoch: 2, Term: 5, Index: 10}
	if _, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:        replication.EnvelopeVersionV1,
		Watermark:      seedWM,
		IdempotencyKey: "seed-k",
		Payload:        []byte("seed"),
	}, func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		return []byte("seed-resp"), batch.Set([]byte("seed"), env.Payload)
	}); err != nil {
		t.Fatalf("seed Apply: %v", err)
	}

	verifyUnchanged := func(t *testing.T, label string) {
		t.Helper()
		wm, err := applier.AppliedWatermark("rb")
		if err != nil || wm != seedWM {
			t.Fatalf("%s: persisted watermark changed to %+v (err=%v), want %+v", label, wm, err, seedWM)
		}
		for _, k := range []string{"m1", "m2", "m3"} {
			val, err := db.Get([]byte(k))
			if err != nil || len(val) != 0 {
				t.Fatalf("%s: leaked key %q = %q (err=%v)", label, k, val, err)
			}
		}
		for _, ik := range []string{"ik1", "ik2", "ik3"} {
			found, _, err := applier.LookupIdempotency("rb", ik)
			if err != nil || found {
				t.Fatalf("%s: leaked idempotency key %q (found=%v err=%v)", label, ik, found, err)
			}
		}
	}

	// 1. Mid-batch callback error must roll back earlier envelopes in the batch.
	wantErr := errors.New("mid-batch-boom")
	_, err = applier.ApplyBatch(ctx, []replication.CommandEnvelope{
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "rb", Epoch: 2, Term: 5, Index: 11}, IdempotencyKey: "ik1", Payload: []byte("m1")},
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "rb", Epoch: 2, Term: 5, Index: 12}, IdempotencyKey: "ik2", Payload: []byte("m2")},
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "rb", Epoch: 2, Term: 5, Index: 13}, IdempotencyKey: "ik3", Payload: []byte("m3")},
	}, func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		if setErr := batch.Set(env.Payload, []byte("written")); setErr != nil {
			return nil, setErr
		}
		if env.Watermark.Index == 12 {
			return []byte("fail"), wantErr
		}
		return []byte("ok"), nil
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("mid-batch callback error = %v, want %v", err, wantErr)
	}
	verifyUnchanged(t, "mid_batch_callback_error")

	// 2. Forbidden batch Write/WriteSync/Close (even when callback ignores error) rolls back all envelopes.
	forbidModes := []struct {
		name string
		act  func(b treedb.Batch) error
	}{
		{"write", func(b treedb.Batch) error { return b.Write() }},
		{"write_sync", func(b treedb.Batch) error { return b.WriteSync() }},
		{"close", func(b treedb.Batch) error { return b.Close() }},
		{"write_ignored", func(b treedb.Batch) error { _ = b.Write(); return nil }},
	}
	for _, fm := range forbidModes {
		t.Run("forbid_"+fm.name, func(t *testing.T) {
			_, err := applier.ApplyBatch(ctx, []replication.CommandEnvelope{
				{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "rb", Epoch: 2, Term: 5, Index: 11}, IdempotencyKey: "ik1", Payload: []byte("m1")},
				{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "rb", Epoch: 2, Term: 5, Index: 12}, IdempotencyKey: "ik2", Payload: []byte("m2")},
			}, func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
				if setErr := batch.Set(env.Payload, []byte("written")); setErr != nil {
					return nil, setErr
				}
				if env.Watermark.Index == 12 {
					return nil, fm.act(batch)
				}
				return []byte("ok"), nil
			})
			if !errors.Is(err, replication.ErrBatchCommitForbidden) {
				t.Fatalf("forbid(%s) err=%v, want ErrBatchCommitForbidden", fm.name, err)
			}
			verifyUnchanged(t, "forbid_"+fm.name)
		})
	}

	// 3. Mid-batch Epoch mismatch rolls back earlier envelopes in the batch.
	_, err = applier.ApplyBatch(ctx, []replication.CommandEnvelope{
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "rb", Epoch: 2, Term: 5, Index: 11}, IdempotencyKey: "ik1", Payload: []byte("m1")},
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "rb", Epoch: 1, Term: 9, Index: 99}, IdempotencyKey: "ik2", Payload: []byte("m2")},
	}, func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		return []byte("ok"), batch.Set(env.Payload, []byte("written"))
	})
	if !errors.Is(err, replication.ErrEpochMismatch) {
		t.Fatalf("mid-batch epoch mismatch err=%v, want ErrEpochMismatch", err)
	}
	verifyUnchanged(t, "mid_batch_epoch_mismatch")

	// 4. Mid-batch Term regression rolls back earlier envelopes in the batch.
	_, err = applier.ApplyBatch(ctx, []replication.CommandEnvelope{
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "rb", Epoch: 2, Term: 6, Index: 11}, IdempotencyKey: "ik1", Payload: []byte("m1")},
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "rb", Epoch: 2, Term: 5, Index: 12}, IdempotencyKey: "ik2", Payload: []byte("m2")},
	}, func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		return []byte("ok"), batch.Set(env.Payload, []byte("written"))
	})
	if !errors.Is(err, replication.ErrWatermarkRegression) {
		t.Fatalf("mid-batch term regression err=%v, want ErrWatermarkRegression", err)
	}
	verifyUnchanged(t, "mid_batch_term_regression")
}

func TestStateApplierApplyBatch_IdempotencyOverlayFIFOEvictionAndSequentialEquivalence(t *testing.T) {
	ctx := context.Background()

	// Build a rich sequence exercising:
	// - pre-seeded persisted entries (k1, k2) with maxIdem=3
	// - in-batch new writes overflowing maxIdem (evicting persisted k1, k2)
	// - in-batch duplicate at higher Index (hitting both persisted and in-batch keys)
	// - in-batch replay at Index <= cur.Index (hitting in-batch key AND evicted key)
	// - re-insertion of previously evicted persisted key (k1) with new response
	// - duplicate hit on re-inserted k1 (both higher Index and <= cur.Index)
	// - further overflow evicting in-batch keys (k3, k4, re-inserted k1)
	// - epoch advance + duplicate across epoch advance + re-insertion after in-batch eviction
	const maxIdem = 3
	const partID = "eq-part"

	seedEnvs := []replication.CommandEnvelope{
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: partID, Epoch: 1, Term: 1, Index: 1}, IdempotencyKey: "k1", Payload: []byte("seed-1")},
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: partID, Epoch: 1, Term: 1, Index: 2}, IdempotencyKey: "k2", Payload: []byte("seed-2")},
	}

	batchEnvs := []replication.CommandEnvelope{
		// 0: Replay <= cur.Index hitting persisted k1.
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: partID, Epoch: 1, Term: 1, Index: 1}, IdempotencyKey: "k1", Payload: []byte("replay-k1")},
		// 1: Higher-index duplicate hitting persisted k2 (advances index to 4, no fn call).
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: partID, Epoch: 1, Term: 1, Index: 4}, IdempotencyKey: "k2", Payload: []byte("dup-k2")},
		// 2: New k3 (fills 3rd slot: k1, k2, k3).
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: partID, Epoch: 1, Term: 1, Index: 5}, IdempotencyKey: "k3", Payload: []byte("v3")},
		// 3: In-batch duplicate at higher Index hitting in-batch k3.
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: partID, Epoch: 1, Term: 1, Index: 7}, IdempotencyKey: "k3", Payload: []byte("dup-k3")},
		// 4: In-batch replay <= cur.Index hitting in-batch k3.
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: partID, Epoch: 1, Term: 1, Index: 5}, IdempotencyKey: "k3", Payload: []byte("replay-k3")},
		// 5: New k4 (evicts persisted k1! live set: k2, k3, k4).
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: partID, Epoch: 1, Term: 1, Index: 8}, IdempotencyKey: "k4", Payload: []byte("v4")},
		// 6: Replay <= cur.Index of evicted k1 -> must return nil cached response!
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: partID, Epoch: 1, Term: 1, Index: 6}, IdempotencyKey: "k1", Payload: []byte("replay-evicted-k1")},
		// 7: Re-insert previously evicted persisted k1 at higher Index -> MUST execute fn and evict persisted k2! Live set: k3, k4, k1(new).
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: partID, Epoch: 1, Term: 1, Index: 9}, IdempotencyKey: "k1", Payload: []byte("k1-reinserted")},
		// 8: Higher-index duplicate of re-inserted k1 -> MUST return new response for k1!
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: partID, Epoch: 1, Term: 1, Index: 10}, IdempotencyKey: "k1", Payload: []byte("dup-k1-new")},
		// 9: Replay <= cur.Index of re-inserted k1 -> MUST return new response for k1!
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: partID, Epoch: 1, Term: 1, Index: 9}, IdempotencyKey: "k1", Payload: []byte("replay-k1-new")},
		// 10: Epoch handoff with empty idempotency key (no ring mutation).
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: partID, Epoch: 2, Term: 1, Index: 1}, IdempotencyKey: "", Payload: []byte("e2-noidem")},
		// 11: New k5 -> evicts in-batch k3! Live set: k4, k1(new), k5.
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: partID, Epoch: 2, Term: 1, Index: 2}, IdempotencyKey: "k5", Payload: []byte("v5")},
		// 12: New k6 with nil/empty response -> evicts in-batch k4! Live set: k1(new), k5, k6.
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: partID, Epoch: 2, Term: 1, Index: 3}, IdempotencyKey: "k6", Payload: nil},
		// 13: Duplicate of nil-response k6 across Epoch 3 handoff.
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: partID, Epoch: 3, Term: 0, Index: 1}, IdempotencyKey: "k6", Payload: []byte("dup-k6")},
		// 14: New k7 -> evicts in-batch re-inserted k1! Live set: k5, k6, k7.
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: partID, Epoch: 3, Term: 1, Index: 2}, IdempotencyKey: "k7", Payload: []byte("v7")},
		// 15: Re-insert k1 a SECOND time in the same batch after its in-batch entry was evicted! Live set: k6, k7, k1(v3).
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: partID, Epoch: 3, Term: 1, Index: 5}, IdempotencyKey: "k1", Payload: []byte("k1-third")},
	}

	makeApplyFn := func(counter *int) replication.ApplyFunc {
		return func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
			*counter++
			key := fmt.Sprintf("data/%d", *counter)
			if err := batch.Set([]byte(key), env.Payload); err != nil {
				return nil, err
			}
			if len(env.Payload) == 0 {
				return nil, nil
			}
			return []byte(fmt.Sprintf("call=%d:%s", *counter, string(env.Payload))), nil
		}
	}

	// Reference run: sequential Apply.
	seqDir := filepath.Join(t.TempDir(), "seq-db")
	seqDB := openTestDB(t, seqDir)
	defer func() { _ = seqDB.Close() }()
	seqApplier, err := replication.NewStateApplier(seqDB, replication.Options{MaxIdempotencyEntries: maxIdem, Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier(seq): %v", err)
	}
	seqCalls := 0
	seqFn := makeApplyFn(&seqCalls)
	for i, env := range seedEnvs {
		if _, err := seqApplier.Apply(ctx, env, seqFn); err != nil {
			t.Fatalf("seq seed[%d]: %v", i, err)
		}
	}
	seqResults := make([]replication.ApplyResult, 0, len(batchEnvs))
	for i, env := range batchEnvs {
		res, err := seqApplier.Apply(ctx, env, seqFn)
		if err != nil {
			t.Fatalf("seq Apply[%d]: %v", i, err)
		}
		seqResults = append(seqResults, res)
	}

	// Batched run: seed with Apply, then execute entire batchEnvs in one ApplyBatch.
	batchDir := filepath.Join(t.TempDir(), "batch-db")
	batchDB := openTestDB(t, batchDir)
	batchApplier, err := replication.NewStateApplier(batchDB, replication.Options{MaxIdempotencyEntries: maxIdem, Sync: true})
	if err != nil {
		_ = batchDB.Close()
		t.Fatalf("NewStateApplier(batch): %v", err)
	}
	batchCalls := 0
	batchFn := makeApplyFn(&batchCalls)
	for i, env := range seedEnvs {
		if _, err := batchApplier.Apply(ctx, env, batchFn); err != nil {
			_ = batchDB.Close()
			t.Fatalf("batch seed[%d]: %v", i, err)
		}
	}
	batchResults, err := batchApplier.ApplyBatch(ctx, batchEnvs, batchFn)
	if err != nil {
		_ = batchDB.Close()
		t.Fatalf("ApplyBatch: %v", err)
	}

	if batchCalls != seqCalls {
		_ = batchDB.Close()
		t.Fatalf("fn call count mismatch: batch=%d seq=%d", batchCalls, seqCalls)
	}
	if len(batchResults) != len(seqResults) {
		_ = batchDB.Close()
		t.Fatalf("len(results) mismatch: batch=%d seq=%d", len(batchResults), len(seqResults))
	}
	for i := range seqResults {
		br, sr := batchResults[i], seqResults[i]
		if br.Applied != sr.Applied || br.Duplicate != sr.Duplicate || br.Watermark != sr.Watermark || !bytes.Equal(br.Response, sr.Response) {
			_ = batchDB.Close()
			t.Fatalf("result[%d] mismatch:\n  batch=%+v (resp=%q)\n  seq  =%+v (resp=%q)", i, br, br.Response, sr, sr.Response)
		}
	}

	// Verify exact DB KV parity (including internal replication metadata keys!) and durability across reopen.
	dumpDB := func(t *testing.T, db *treedb.DB) map[string][]byte {
		t.Helper()
		it, err := db.Iterator(nil, nil)
		if err != nil {
			t.Fatalf("db.Iterator: %v", err)
		}
		defer func() { _ = it.Close() }()
		out := make(map[string][]byte)
		for ; it.Valid(); it.Next() {
			out[string(it.KeyCopy(nil))] = it.ValueCopy(nil)
		}
		if err := it.Error(); err != nil {
			t.Fatalf("iterator error: %v", err)
		}
		return out
	}

	seqDump := dumpDB(t, seqDB)
	batchDump := dumpDB(t, batchDB)
	if len(batchDump) != len(seqDump) {
		_ = batchDB.Close()
		t.Fatalf("DB key count mismatch: batch=%d seq=%d", len(batchDump), len(seqDump))
	}
	for k, wantVal := range seqDump {
		gotVal, ok := batchDump[k]
		if !ok || !bytes.Equal(gotVal, wantVal) {
			_ = batchDB.Close()
			t.Fatalf("DB state mismatch for key %q: got=(%v, %x) want=%x", k, ok, gotVal, wantVal)
		}
	}

	// Reopen batchDB and verify persisted watermark and idempotency window survive restart.
	if err := batchDB.Close(); err != nil {
		t.Fatalf("batchDB.Close: %v", err)
	}
	batchDB = openTestDB(t, batchDir)
	defer func() { _ = batchDB.Close() }()
	batchApplier, err = replication.NewStateApplier(batchDB, replication.Options{MaxIdempotencyEntries: maxIdem, Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier(reopen): %v", err)
	}
	wantWM, err := seqApplier.AppliedWatermark(partID)
	if err != nil {
		t.Fatalf("seq AppliedWatermark: %v", err)
	}
	gotWM, err := batchApplier.AppliedWatermark(partID)
	if err != nil || gotWM != wantWM {
		t.Fatalf("reopened AppliedWatermark = %+v (err=%v), want %+v", gotWM, err, wantWM)
	}
	for _, key := range []string{"k1", "k2", "k3", "k4", "k5", "k6", "k7"} {
		wantFound, wantResp, err := seqApplier.LookupIdempotency(partID, key)
		if err != nil {
			t.Fatalf("seq LookupIdempotency(%s): %v", key, err)
		}
		gotFound, gotResp, err := batchApplier.LookupIdempotency(partID, key)
		if err != nil || gotFound != wantFound || !bytes.Equal(gotResp, wantResp) {
			t.Fatalf("reopened LookupIdempotency(%s) = (%v, %q, %v), want (%v, %q)", key, gotFound, gotResp, err, wantFound, wantResp)
		}
	}
}

func TestStateApplierApplyBatch_OnlyDuplicatesAndResponseNonAliasing(t *testing.T) {
	ctx := context.Background()
	db := openTestDB(t, filepath.Join(t.TempDir(), "db"))
	defer func() { _ = db.Close() }()

	applier, err := replication.NewStateApplier(db, replication.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier: %v", err)
	}

	// Callback intentionally reuses a single mutable scratch buffer across calls
	// to prove ApplyBatch clones every response stored in overlay and results.
	scratch := make([]byte, 0, 16)
	results, err := applier.ApplyBatch(ctx, []replication.CommandEnvelope{
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "na", Epoch: 1, Term: 1, Index: 1}, IdempotencyKey: "k1", Payload: []byte("AAAA")},
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "na", Epoch: 1, Term: 1, Index: 2}, IdempotencyKey: "k1", Payload: []byte("dup1")},
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "na", Epoch: 1, Term: 1, Index: 1}, IdempotencyKey: "k1", Payload: []byte("rep1")},
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "na", Epoch: 1, Term: 1, Index: 3}, IdempotencyKey: "k2", Payload: []byte("BBBB")},
	}, func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		scratch = append(scratch[:0], env.Payload...)
		return scratch, batch.Set([]byte("k/"+env.IdempotencyKey), env.Payload)
	})
	if err != nil {
		t.Fatalf("ApplyBatch: %v", err)
	}
	if len(results) != 4 {
		t.Fatalf("len(results)=%d, want 4", len(results))
	}
	if string(results[0].Response) != "AAAA" || string(results[1].Response) != "AAAA" || string(results[2].Response) != "AAAA" || string(results[3].Response) != "BBBB" {
		t.Fatalf("unexpected responses: %q %q %q %q", results[0].Response, results[1].Response, results[2].Response, results[3].Response)
	}

	// Mutating scratch and results[0].Response must not affect results[1], results[2], or DB.
	scratch[0] = 'X'
	results[0].Response[0] = 'Y'
	results[1].Response[1] = 'Z'
	if string(results[2].Response) != "AAAA" {
		t.Fatalf("results[2].Response aliased sibling/scratch: got %q, want AAAA", results[2].Response)
	}
	found, persistedResp, err := applier.LookupIdempotency("na", "k1")
	if err != nil || !found || string(persistedResp) != "AAAA" {
		t.Fatalf("LookupIdempotency(k1) = (%v, %q, %v), want (true, AAAA)", found, persistedResp, err)
	}

	// Batch containing ONLY Index <= cur.Index replays (dirty==false) must not invoke fn or alter watermark.
	calls := 0
	replayOnly, err := applier.ApplyBatch(ctx, []replication.CommandEnvelope{
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "na", Epoch: 1, Term: 1, Index: 1}, IdempotencyKey: "k1"},
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "na", Epoch: 1, Term: 1, Index: 3}, IdempotencyKey: "k2"},
	}, func(treedb.Batch, replication.CommandEnvelope) ([]byte, error) {
		calls++
		return nil, nil
	})
	if err != nil {
		t.Fatalf("replay-only ApplyBatch: %v", err)
	}
	if calls != 0 {
		t.Fatalf("replay-only batch invoked fn %d times", calls)
	}
	if len(replayOnly) != 2 || replayOnly[0].Applied || !replayOnly[0].Duplicate || string(replayOnly[0].Response) != "AAAA" || string(replayOnly[1].Response) != "BBBB" {
		t.Fatalf("unexpected replay-only results: %+v", replayOnly)
	}

	// Batch containing ONLY higher-index duplicate hits must advance watermark without calling fn.
	dupOnly, err := applier.ApplyBatch(ctx, []replication.CommandEnvelope{
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "na", Epoch: 1, Term: 1, Index: 10}, IdempotencyKey: "k1"},
		{Version: replication.EnvelopeVersionV1, Watermark: replication.Watermark{PartitionID: "na", Epoch: 1, Term: 1, Index: 20}, IdempotencyKey: "k2"},
	}, func(treedb.Batch, replication.CommandEnvelope) ([]byte, error) {
		calls++
		return nil, nil
	})
	if err != nil {
		t.Fatalf("dup-only ApplyBatch: %v", err)
	}
	if calls != 0 {
		t.Fatalf("dup-only batch invoked fn %d times", calls)
	}
	if len(dupOnly) != 2 || dupOnly[1].Watermark.Index != 20 || string(dupOnly[0].Response) != "AAAA" || string(dupOnly[1].Response) != "BBBB" {
		t.Fatalf("unexpected dup-only results: %+v", dupOnly)
	}
	wm, err := applier.AppliedWatermark("na")
	if err != nil || wm.Index != 20 {
		t.Fatalf("AppliedWatermark after dup-only batch = %+v (err=%v), want Index=20", wm, err)
	}
}

func TestStateApplierApplyBatch_CancelBetweenEnvelopesAndBeforeCommit(t *testing.T) {
	cases := []struct {
		name      string
		cancelAt  int
		wantCalls int
	}{
		{name: "cancel_first_callback", cancelAt: 0, wantCalls: 1},
		{name: "cancel_final_callback", cancelAt: 1, wantCalls: 2},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := openTestDB(t, t.TempDir())
			defer func() { _ = db.Close() }()

			applier, err := replication.NewStateApplier(db, replication.Options{})
			if err != nil {
				t.Fatalf("NewStateApplier: %v", err)
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			envs := []replication.CommandEnvelope{
				{
					Version:        replication.EnvelopeVersionV1,
					Watermark:      replication.Watermark{PartitionID: "p-cancel", Epoch: 1, Term: 1, Index: 1},
					IdempotencyKey: "k1",
					Payload:        []byte("v1"),
				},
				{
					Version:        replication.EnvelopeVersionV1,
					Watermark:      replication.Watermark{PartitionID: "p-cancel", Epoch: 1, Term: 1, Index: 2},
					IdempotencyKey: "k2",
					Payload:        []byte("v2"),
				},
			}

			calls := 0
			_, err = applier.ApplyBatch(ctx, envs, func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
				idx := calls
				calls++
				if err := batch.Set([]byte("kv/"+env.IdempotencyKey), env.Payload); err != nil {
					return nil, err
				}
				if idx == tc.cancelAt {
					cancel()
				}
				return env.Payload, nil
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("ApplyBatch err = %v, want context.Canceled", err)
			}
			if calls != tc.wantCalls {
				t.Fatalf("callback calls = %d, want %d", calls, tc.wantCalls)
			}

			for _, k := range []string{"kv/k1", "kv/k2"} {
				if val, gerr := db.Get([]byte(k)); gerr != nil || len(val) != 0 {
					t.Fatalf("db.Get(%q) = (%q, %v), want empty/nil (uncommitted)", k, val, gerr)
				}
			}
			for _, ik := range []string{"k1", "k2"} {
				if found, _, lerr := applier.LookupIdempotency("p-cancel", ik); lerr != nil || found {
					t.Fatalf("LookupIdempotency(%q) = (%v, %v), want false (uncommitted)", ik, found, lerr)
				}
			}
			wm, err := applier.AppliedWatermark("p-cancel")
			if err != nil {
				t.Fatalf("AppliedWatermark: %v", err)
			}
			if wm.Index != 0 || wm.Epoch != 0 {
				t.Fatalf("AppliedWatermark = %+v, want zero watermark", wm)
			}
		})
	}
}

func BenchmarkStateApplier_ApplyVsApplyBatch(b *testing.B) {
	ctx := context.Background()
	val := bytes.Repeat([]byte("v"), 64)

	applyFn := func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		return nil, batch.Set(env.Payload, val)
	}

	b.Run("Apply_1", func(b *testing.B) {
		db, err := treedb.Open(treedb.Options{Dir: b.TempDir()})
		if err != nil {
			b.Fatalf("treedb.Open: %v", err)
		}
		defer func() { _ = db.Close() }()

		applier, err := replication.NewStateApplier(db, replication.Options{})
		if err != nil {
			b.Fatalf("NewStateApplier: %v", err)
		}

		var keyBuf [16]byte
		copy(keyBuf[:8], "benchkv/")
		env := replication.CommandEnvelope{
			Version:   replication.EnvelopeVersionV1,
			Watermark: replication.Watermark{PartitionID: "bench-part", Epoch: 1, Term: 1},
			Payload:   keyBuf[:],
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			idx := uint64(i + 1)
			env.Watermark.Index = idx
			binary.BigEndian.PutUint64(keyBuf[8:], idx)
			if _, err := applier.Apply(ctx, env, applyFn); err != nil {
				b.Fatalf("Apply(%d): %v", idx, err)
			}
		}
		b.StopTimer()
		if elapsed := b.Elapsed(); elapsed > 0 {
			b.ReportMetric(float64(b.N)/elapsed.Seconds(), "envelopes/s")
			b.ReportMetric(float64(elapsed.Nanoseconds())/float64(b.N), "ns/env")
		}
	})

	for _, batchSize := range []int{16, 64} {
		b.Run(fmt.Sprintf("ApplyBatch_%d", batchSize), func(b *testing.B) {
			db, err := treedb.Open(treedb.Options{Dir: b.TempDir()})
			if err != nil {
				b.Fatalf("treedb.Open: %v", err)
			}
			defer func() { _ = db.Close() }()

			applier, err := replication.NewStateApplier(db, replication.Options{})
			if err != nil {
				b.Fatalf("NewStateApplier: %v", err)
			}

			keys := make([][16]byte, batchSize)
			envs := make([]replication.CommandEnvelope, batchSize)
			for j := 0; j < batchSize; j++ {
				copy(keys[j][:8], "benchkv/")
				envs[j] = replication.CommandEnvelope{
					Version:   replication.EnvelopeVersionV1,
					Watermark: replication.Watermark{PartitionID: "bench-part", Epoch: 1, Term: 1},
					Payload:   keys[j][:],
				}
			}

			var idx uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for j := 0; j < batchSize; j++ {
					idx++
					envs[j].Watermark.Index = idx
					binary.BigEndian.PutUint64(keys[j][8:], idx)
				}
				if _, err := applier.ApplyBatch(ctx, envs, applyFn); err != nil {
					b.Fatalf("ApplyBatch(idx=%d): %v", idx, err)
				}
			}
			b.StopTimer()
			totalEnvs := uint64(b.N) * uint64(batchSize)
			if elapsed := b.Elapsed(); elapsed > 0 && totalEnvs > 0 {
				b.ReportMetric(float64(totalEnvs)/elapsed.Seconds(), "envelopes/s")
				b.ReportMetric(float64(elapsed.Nanoseconds())/float64(totalEnvs), "ns/env")
			}
		})
	}
}
