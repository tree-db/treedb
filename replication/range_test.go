package replication_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/replication"
)

func encodeTestMVCCPhysicalKey(logical []byte, ts uint64) []byte {
	dst := make([]byte, 0, 9+len(logical)+2+8)
	dst = append(dst, 0x00, 'T', 'D', 'B', 'M', 'V', 'C', 'C', 0x01)
	for _, b := range logical {
		if b == 0 {
			dst = append(dst, 0x00, 0xff)
		} else {
			dst = append(dst, b)
		}
	}
	dst = append(dst, 0x00, 0x00)
	var tsBuf [8]byte
	binary.BigEndian.PutUint64(tsBuf[:], ^ts)
	dst = append(dst, tsBuf[:]...)
	return dst
}

func openTestEmbeddedDB(t testing.TB) *treedb.DB {
	t.Helper()
	opts := treedb.OptionsForEmbedded(treedb.ProfileFast, t.TempDir())
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open treedb: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestRangeApplier_BoundsFenceMVCCSubspaceAndConcurrentSharedDBCut(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	srcDB := openTestEmbeddedDB(t)

	r1Bounds := replication.RangeBounds{StartKey: []byte("a"), EndKey: []byte("m")}
	r2Bounds := replication.RangeBounds{StartKey: []byte("m"), EndKey: nil}

	// Legacy mode must continue rejecting NUL bytes in KeyPrefix.
	if _, err := replication.NewStateApplier(srcDB, replication.Options{
		KeyPrefix: "\x00bad/",
	}); err == nil {
		t.Fatalf("expected legacy KeyPrefix with NUL byte to fail")
	}

	r1, err := replication.NewStateApplier(srcDB, replication.Options{
		Bounds:                  &r1Bounds,
		UseSystemRangeNamespace: true,
	})
	if err != nil {
		t.Fatalf("new r1 applier: %v", err)
	}
	r2, err := replication.NewStateApplier(srcDB, replication.Options{
		Bounds:                  &r2Bounds,
		UseSystemRangeNamespace: true,
	})
	if err != nil {
		t.Fatalf("new r2 applier: %v", err)
	}

	// Out-of-bounds writes on R1 must fail closed with ErrOutOfRangeBounds and
	// leave zero partial mutations in srcDB (even if an earlier key in the batch
	// was in-bounds).
	forbiddenWrites := [][]byte{
		[]byte("`"), // < StartKey
		[]byte("m"), // == EndKey (half-open)
		[]byte("n"), // > EndKey
		encodeTestMVCCPhysicalKey([]byte("b"), 10), // direct \x00TDBMVCC\x01 write
		[]byte("\x00sys/range/range-1/\x00wm"),     // direct \x00sys/range/ write
		[]byte("\x00sys/intent/m"),                 // intent outside [a, m)
		[]byte("\x00sys/txn/n/txn-001"),            // txn anchor outside [a, m)
		[]byte("\x00other/key"),                    // unknown reserved NUL key
	}
	for i, badKey := range forbiddenWrites {
		_, err := r1.Apply(ctx, replication.CommandEnvelope{
			Watermark: replication.Watermark{PartitionID: "range-1", Epoch: 1, Term: 1, Index: 1},
		}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
			if err := batch.Set([]byte("a/should-rollback"), []byte("nope")); err != nil {
				return nil, err
			}
			// Intentionally return nil even if batch.Set fails on case 0 to verify
			// StateApplier's post-callback fence also aborts the batch.
			setErr := batch.Set(badKey, []byte("bad"))
			if i == 0 {
				return nil, nil
			}
			return nil, setErr
		})
		if !errors.Is(err, replication.ErrOutOfRangeBounds) {
			t.Fatalf("case %d (key=%q): got err=%v, want ErrOutOfRangeBounds", i, badKey, err)
		}
		if has, hasErr := srcDB.Has([]byte("a/should-rollback")); hasErr != nil || has {
			t.Fatalf("case %d: partial in-bounds write leaked into DB: has=%v err=%v", i, has, hasErr)
		}
		if wm, wmErr := r1.AppliedWatermark("range-1"); wmErr != nil || wm.Index != 0 {
			t.Fatalf("case %d: watermark advanced on failed batch: %+v (%v)", i, wm, wmErr)
		}
	}

	// Verify ApplyBatch also enforces RangeBounds atomically.
	_, err = r1.ApplyBatch(ctx, []replication.CommandEnvelope{
		{Watermark: replication.Watermark{PartitionID: "range-1", Epoch: 1, Term: 1, Index: 1}},
		{Watermark: replication.Watermark{PartitionID: "range-1", Epoch: 1, Term: 1, Index: 2}},
	}, func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		if env.Watermark.Index == 1 {
			return nil, batch.Set([]byte("a/ok-in-batch"), []byte("v1"))
		}
		return nil, batch.Set([]byte("z/oob-in-batch"), []byte("v2"))
	})
	if !errors.Is(err, replication.ErrOutOfRangeBounds) {
		t.Fatalf("ApplyBatch out-of-bounds: got %v, want ErrOutOfRangeBounds", err)
	}
	if has, hasErr := srcDB.Has([]byte("a/ok-in-batch")); hasErr != nil || has {
		t.Fatalf("ApplyBatch leaked earlier envelope mutation on OOB error: has=%v err=%v", has, hasErr)
	}

	// Valid writes in R1: raw user keys + range-local \x00sys/intent/ + \x00sys/txn/.
	for i := 1; i <= 30; i++ {
		idx := uint64(i)
		_, err := r1.Apply(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "range-1", Epoch: 1, Term: 1, Index: idx},
			IdempotencyKey: fmt.Sprintf("idem-r1-%d", i),
		}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
			if err := batch.Set([]byte(fmt.Sprintf("a/k-%03d", i)), []byte(fmt.Sprintf("val-%03d", i))); err != nil {
				return nil, err
			}
			if i <= 5 {
				if err := batch.Set([]byte(fmt.Sprintf("\x00sys/intent/a/k-%03d", i)), []byte("intent-data")); err != nil {
					return nil, err
				}
				if err := batch.Set([]byte(fmt.Sprintf("\x00sys/txn/a/k-%03d/txn-%03d", i, i)), []byte("txn-staging")); err != nil {
					return nil, err
				}
			}
			return []byte(fmt.Sprintf("resp-%03d", i)), nil
		})
		if err != nil {
			t.Fatalf("r1 apply %d: %v", i, err)
		}
		// Seed physical \x00TDBMVCC\x01 entries for R1 and R2 as mvcc.Store would.
		if err := srcDB.Set(encodeTestMVCCPhysicalKey([]byte(fmt.Sprintf("b/mvcc-%03d", i)), 100+idx), []byte(fmt.Sprintf("mvcc-r1-%03d", i))); err != nil {
			t.Fatalf("seed r1 mvcc %d: %v", i, err)
		}
		if err := srcDB.Set(encodeTestMVCCPhysicalKey([]byte(fmt.Sprintf("n/mvcc-%03d", i)), 200+idx), []byte(fmt.Sprintf("mvcc-r2-%03d", i))); err != nil {
			t.Fatalf("seed r2 mvcc %d: %v", i, err)
		}
	}

	// Seed R2 on srcDB and keep writing concurrently to BOTH R1 (after cut) and R2.
	for i := 1; i <= 10; i++ {
		if _, err := r2.Apply(ctx, replication.CommandEnvelope{
			Watermark: replication.Watermark{PartitionID: "range-2", Epoch: 1, Term: 1, Index: uint64(i)},
		}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
			return nil, batch.Set([]byte(fmt.Sprintf("m/k-%03d", i)), []byte("r2-val"))
		}); err != nil {
			t.Fatalf("r2 apply %d: %v", i, err)
		}
	}

	cutWM, err := r1.AppliedWatermark("range-1")
	if err != nil || cutWM.Index != 30 {
		t.Fatalf("cutWM got=(%+v, %v), want Index=30", cutWM, err)
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 11; i <= 60; i++ {
			_, _ = r2.Apply(ctx, replication.CommandEnvelope{
				Watermark: replication.Watermark{PartitionID: "range-2", Epoch: 1, Term: 1, Index: uint64(i)},
			}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
				return nil, batch.Set([]byte(fmt.Sprintf("m/live-%03d", i)), []byte("live-r2"))
			})
		}
	}()

	var stream bytes.Buffer
	exportStats, err := replication.ExportRangeSnapshotCutStream(ctx, srcDB, &stream, cutWM, replication.RangeSnapshotCutOptions{
		Bounds:                  r1Bounds,
		UseSystemRangeNamespace: true,
		Applier:                 r1,
	})
	wg.Wait()
	if err != nil {
		t.Fatalf("ExportRangeSnapshotCutStream: %v", err)
	}
	if exportStats.RawKeys != 30 || exportStats.MVCCKeys != 30 || exportStats.IntentKeys != 5 || exportStats.TxnKeys != 5 {
		t.Fatalf("unexpected export stats: %+v", exportStats)
	}

	// Install R1 onto dstDB already hosting sibling R2.
	dstDB := openTestEmbeddedDB(t)
	dstR2, err := replication.NewStateApplier(dstDB, replication.Options{
		Bounds:                  &r2Bounds,
		UseSystemRangeNamespace: true,
	})
	if err != nil {
		t.Fatalf("dstR2: %v", err)
	}
	if _, err := dstR2.Apply(ctx, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: "range-2", Epoch: 1, Term: 1, Index: 1},
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return nil, batch.Set([]byte("m/sibling"), []byte("untouched"))
	}); err != nil {
		t.Fatalf("seed dstR2: %v", err)
	}
	if err := dstDB.Set(encodeTestMVCCPhysicalKey([]byte("m/sibling"), 77), []byte("untouched-mvcc")); err != nil {
		t.Fatalf("seed dstR2 mvcc: %v", err)
	}

	dstR1, err := replication.NewStateApplier(dstDB, replication.Options{
		Bounds:                  &r1Bounds,
		UseSystemRangeNamespace: true,
	})
	if err != nil {
		t.Fatalf("dstR1: %v", err)
	}
	installStats, err := replication.InstallRangeSnapshotCutStream(ctx, dstDB, bytes.NewReader(stream.Bytes()), replication.RangeSnapshotCutOptions{
		Bounds:                  r1Bounds,
		UseSystemRangeNamespace: true,
		Applier:                 dstR1,
	})
	if err != nil {
		t.Fatalf("InstallRangeSnapshotCutStream: %v", err)
	}
	if installStats.Watermark != cutWM || installStats.RawKeys != 30 || installStats.MVCCKeys != 30 {
		t.Fatalf("unexpected install stats: %+v", installStats)
	}

	// Verify R1 watermark, idempotency cache, raw keys, intent/txn keys, and MVCC keys.
	if gotWM, err := dstR1.AppliedWatermark("range-1"); err != nil || gotWM != cutWM {
		t.Fatalf("dstR1 watermark mismatch: got=(%+v, %v) want=%+v", gotWM, err, cutWM)
	}
	if found, resp, err := dstR1.LookupIdempotency("range-1", "idem-r1-30"); err != nil || !found || !bytes.Equal(resp, []byte("resp-030")) {
		t.Fatalf("dstR1 idempotency mismatch: found=%v resp=%q err=%v", found, resp, err)
	}
	if v, err := dstDB.Get([]byte("a/k-015")); err != nil || !bytes.Equal(v, []byte("val-015")) {
		t.Fatalf("dstR1 raw key mismatch: got=(%q, %v)", v, err)
	}
	if v, err := dstDB.Get([]byte("\x00sys/intent/a/k-003")); err != nil || !bytes.Equal(v, []byte("intent-data")) {
		t.Fatalf("dstR1 intent key mismatch: got=(%q, %v)", v, err)
	}
	if v, err := dstDB.Get([]byte("\x00sys/txn/a/k-003/txn-003")); err != nil || !bytes.Equal(v, []byte("txn-staging")) {
		t.Fatalf("dstR1 txn key mismatch: got=(%q, %v)", v, err)
	}
	if v, err := dstDB.Get(encodeTestMVCCPhysicalKey([]byte("b/mvcc-015"), 115)); err != nil || !bytes.Equal(v, []byte("mvcc-r1-015")) {
		t.Fatalf("dstR1 mvcc key mismatch: got=(%q, %v)", v, err)
	}

	// Verify sibling R2 on dstDB is 100% untouched.
	if v, err := dstDB.Get([]byte("m/sibling")); err != nil || !bytes.Equal(v, []byte("untouched")) {
		t.Fatalf("dstR2 raw disturbed: got=(%q, %v)", v, err)
	}
	if v, err := dstDB.Get(encodeTestMVCCPhysicalKey([]byte("m/sibling"), 77)); err != nil || !bytes.Equal(v, []byte("untouched-mvcc")) {
		t.Fatalf("dstR2 mvcc disturbed: got=(%q, %v)", v, err)
	}
	if has, err := dstDB.Has([]byte("m/k-001")); err != nil || has {
		t.Fatalf("src R2 raw leaked into dstDB: has=%v err=%v", has, err)
	}
}

func TestRangeSnapshot_CorruptStreamAndMidPurgeCrashSafety(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	srcDB := openTestEmbeddedDB(t)
	r1Bounds := replication.RangeBounds{StartKey: []byte("a"), EndKey: []byte("m")}
	r2Bounds := replication.RangeBounds{StartKey: []byte("m"), EndKey: nil}

	r1, err := replication.NewStateApplier(srcDB, replication.Options{
		Bounds:                  &r1Bounds,
		UseSystemRangeNamespace: true,
	})
	if err != nil {
		t.Fatalf("new r1: %v", err)
	}

	for i := 1; i <= 120; i++ {
		_, err := r1.Apply(ctx, replication.CommandEnvelope{
			Watermark: replication.Watermark{PartitionID: "range-1", Epoch: 1, Term: 1, Index: uint64(i)},
		}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
			return nil, batch.Set([]byte(fmt.Sprintf("a/item-%04d", i)), bytes.Repeat([]byte("x"), 512))
		})
		if err != nil {
			t.Fatalf("apply %d: %v", i, err)
		}
		if err := srcDB.Set(encodeTestMVCCPhysicalKey([]byte(fmt.Sprintf("b/item-%04d", i)), uint64(100+i)), bytes.Repeat([]byte("m"), 512)); err != nil {
			t.Fatalf("mvcc seed %d: %v", i, err)
		}
	}

	wm, err := r1.AppliedWatermark("range-1")
	if err != nil {
		t.Fatalf("watermark: %v", err)
	}
	var goodStream bytes.Buffer
	if _, err := replication.ExportRangeSnapshotCutStream(ctx, srcDB, &goodStream, wm, replication.RangeSnapshotCutOptions{
		Bounds:                  r1Bounds,
		UseSystemRangeNamespace: true,
		Applier:                 r1,
	}); err != nil {
		t.Fatalf("export: %v", err)
	}
	rawBytes := goodStream.Bytes()

	// 1. Truncated streams (at header, mid-records, and 1 byte before EOF) must
	// fail closed with ZERO partial install on target SharedDB.
	dstDir := t.TempDir()
	dstOpts := treedb.OptionsForEmbedded(treedb.ProfileFast, dstDir)
	dstDB, err := treedb.Open(dstOpts)
	if err != nil {
		t.Fatalf("open dstDB: %v", err)
	}
	if err := dstDB.Set([]byte("m/keep"), []byte("sibling-alive")); err != nil {
		t.Fatalf("seed sibling: %v", err)
	}

	truncPoints := []int{0, 12, len(rawBytes) / 2, len(rawBytes) - 1}
	for _, n := range truncPoints {
		_, err := replication.InstallRangeSnapshotCutStream(ctx, dstDB, bytes.NewReader(rawBytes[:n]), replication.RangeSnapshotCutOptions{
			Bounds:                  r1Bounds,
			UseSystemRangeNamespace: true,
		})
		if !errors.Is(err, replication.ErrCorruptEnvelope) {
			t.Fatalf("truncate(%d): got err=%v, want ErrCorruptEnvelope", n, err)
		}
		if has, hasErr := dstDB.Has([]byte("a/item-0001")); hasErr != nil || has {
			t.Fatalf("truncate(%d) left partial install in dstDB: has=%v err=%v", n, has, hasErr)
		}
	}

	// 2. Single-bit flip in header, payload, and final trailer must fail closed
	// with ZERO partial install.
	flipPoints := []int{5, len(rawBytes) / 3, len(rawBytes) - 2}
	for _, pos := range flipPoints {
		corrupt := append([]byte(nil), rawBytes...)
		corrupt[pos] ^= 0x01
		_, err := replication.InstallRangeSnapshotCutStream(ctx, dstDB, bytes.NewReader(corrupt), replication.RangeSnapshotCutOptions{
			Bounds:                  r1Bounds,
			UseSystemRangeNamespace: true,
		})
		if !errors.Is(err, replication.ErrCorruptEnvelope) {
			t.Fatalf("bitflip(%d): got err=%v, want ErrCorruptEnvelope", pos, err)
		}
		if has, hasErr := dstDB.Has([]byte("a/item-0001")); hasErr != nil || has {
			t.Fatalf("bitflip(%d) left partial install in dstDB: has=%v err=%v", pos, has, hasErr)
		}
	}

	// 3. Valid install succeeds, then PurgeRangeKeys removes R1 across raw +
	// \x00TDBMVCC\x01 + \x00sys/range/ in bounded 64 KiB batches while sibling R2
	// takes concurrent writes; verify reopen parity!
	if _, err := replication.InstallRangeSnapshotCutStream(ctx, dstDB, bytes.NewReader(rawBytes), replication.RangeSnapshotCutOptions{
		Bounds:                  r1Bounds,
		UseSystemRangeNamespace: true,
		Sync:                    true,
	}); err != nil {
		t.Fatalf("valid install: %v", err)
	}

	dstR2, err := replication.NewStateApplier(dstDB, replication.Options{
		Bounds:                  &r2Bounds,
		UseSystemRangeNamespace: true,
	})
	if err != nil {
		t.Fatalf("dstR2: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 1; i <= 50; i++ {
			_, _ = dstR2.Apply(ctx, replication.CommandEnvelope{
				Watermark: replication.Watermark{PartitionID: "range-2", Epoch: 1, Term: 1, Index: uint64(i)},
			}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
				return nil, batch.Set([]byte(fmt.Sprintf("m/live-%03d", i)), []byte("alive"))
			})
		}
	}()

	purgeStats, err := replication.PurgeRangeKeys(ctx, dstDB, r1Bounds, "range-1", replication.RangeSnapshotCutOptions{
		UseSystemRangeNamespace: true,
		BatchBytes:              64 << 10,
		Sync:                    true,
	})
	wg.Wait()
	if err != nil {
		t.Fatalf("PurgeRangeKeys: %v", err)
	}
	if purgeStats.RawKeys != 120 || purgeStats.MVCCKeys != 120 || purgeStats.MetaKeys == 0 || purgeStats.Batches < 2 {
		t.Fatalf("unexpected purge stats (expected multi-batch 64KiB purge): %+v", purgeStats)
	}

	// Reopen dstDB and verify zero R1 keys remain while sibling R2 persisted intact.
	if err := dstDB.Close(); err != nil {
		t.Fatalf("close dstDB: %v", err)
	}
	reopened, err := treedb.Open(dstOpts)
	if err != nil {
		t.Fatalf("reopen dstDB: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	if has, err := reopened.Has([]byte("a/item-0001")); err != nil || has {
		t.Fatalf("purged raw key reappeared after reopen: has=%v err=%v", has, err)
	}
	if has, err := reopened.Has(encodeTestMVCCPhysicalKey([]byte("b/item-0001"), 101)); err != nil || has {
		t.Fatalf("purged mvcc key reappeared after reopen: has=%v err=%v", has, err)
	}
	reopenedR1, err := replication.NewStateApplier(reopened, replication.Options{
		Bounds:                  &r1Bounds,
		UseSystemRangeNamespace: true,
	})
	if err != nil {
		t.Fatalf("reopenedR1: %v", err)
	}
	if gotWM, err := reopenedR1.AppliedWatermark("range-1"); err != nil || gotWM.Index != 0 {
		t.Fatalf("purged watermark reappeared after reopen: %+v (%v)", gotWM, err)
	}
	if v, err := reopened.Get([]byte("m/keep")); err != nil || !bytes.Equal(v, []byte("sibling-alive")) {
		t.Fatalf("sibling key lost after reopen: (%q, %v)", v, err)
	}
	if v, err := reopened.Get([]byte("m/live-050")); err != nil || !bytes.Equal(v, []byte("alive")) {
		t.Fatalf("concurrent sibling write lost after reopen: (%q, %v)", v, err)
	}
}

func TestEstimateRangeSplitKey_AccuracyAndLatency(t *testing.T) {
	t.Parallel()

	t.Run("uniform_raw", func(t *testing.T) {
		db := openTestEmbeddedDB(t)
		const n = 20000
		batch := db.NewBatch()
		for i := 0; i < n; i++ {
			k := []byte(fmt.Sprintf("user/%08d", i))
			if err := batch.Set(k, []byte("v")); err != nil {
				t.Fatalf("set: %v", err)
			}
			if (i+1)%2000 == 0 {
				if err := batch.Write(); err != nil {
					t.Fatalf("write: %v", err)
				}
				_ = batch.Close()
				batch = db.NewBatch()
			}
		}
		_ = batch.Close()

		bounds := replication.RangeBounds{StartKey: []byte("user/"), EndKey: []byte("user0")}
		splitKey, ok, err := replication.EstimateRangeSplitKey(db, bounds)
		if err != nil || !ok {
			t.Fatalf("EstimateRangeSplitKey got=(%q, %v, %v)", splitKey, ok, err)
		}
		if bytes.Compare(splitKey, bounds.StartKey) <= 0 || bytes.Compare(splitKey, bounds.EndKey) >= 0 {
			t.Fatalf("splitKey %q outside (%q, %q)", splitKey, bounds.StartKey, bounds.EndKey)
		}
		left := 0
		it, err := db.Iterator(bounds.StartKey, splitKey)
		if err != nil {
			t.Fatalf("iter: %v", err)
		}
		for ; it.Valid(); it.Next() {
			left++
		}
		_ = it.Close()
		ratio := float64(left) / float64(n)
		if ratio < 0.30 || ratio > 0.70 {
			t.Fatalf("uniform split balance out of [0.30, 0.70]: splitKey=%q left=%d/%d (%.2f)", splitKey, left, n, ratio)
		}
	})

	t.Run("skewed_outlier_and_mvcc", func(t *testing.T) {
		db := openTestEmbeddedDB(t)
		const dense = 10000
		batch := db.NewBatch()
		for i := 0; i < dense; i++ {
			k := encodeTestMVCCPhysicalKey([]byte(fmt.Sprintf("a/%06d", i)), 100)
			if err := batch.Set(k, []byte("v")); err != nil {
				t.Fatalf("set: %v", err)
			}
			if (i+1)%2000 == 0 {
				if err := batch.Write(); err != nil {
					t.Fatalf("write: %v", err)
				}
				_ = batch.Close()
				batch = db.NewBatch()
			}
		}
		// Add a distant outlier at "z/999999".
		if err := batch.Set(encodeTestMVCCPhysicalKey([]byte("z/999999"), 100), []byte("outlier")); err != nil {
			t.Fatalf("set outlier: %v", err)
		}
		if err := batch.Write(); err != nil {
			t.Fatalf("write outlier: %v", err)
		}
		_ = batch.Close()

		bounds := replication.RangeBounds{StartKey: []byte("a/"), EndKey: nil}
		splitKey, ok, err := replication.EstimateRangeSplitKey(db, bounds)
		if err != nil || !ok {
			t.Fatalf("EstimateRangeSplitKey skewed got=(%q, %v, %v)", splitKey, ok, err)
		}
		if !bytes.HasPrefix(splitKey, []byte("a/")) {
			t.Fatalf("expected splitKey inside dense 'a/' cluster, got %q", splitKey)
		}
		// Verify split lands roughly in the middle of a/000000..a/009999.
		if bytes.Compare(splitKey, []byte("a/002000")) < 0 || bytes.Compare(splitKey, []byte("a/008000")) > 0 {
			t.Fatalf("skewed MVCC splitKey %q too far from median a/005000", splitKey)
		}
	})

	t.Run("unsplittable_empty_or_single", func(t *testing.T) {
		db := openTestEmbeddedDB(t)
		bounds := replication.RangeBounds{StartKey: []byte("a"), EndKey: []byte("m")}
		if _, ok, err := replication.EstimateRangeSplitKey(db, bounds); err != nil || ok {
			t.Fatalf("empty range: got ok=%v err=%v", ok, err)
		}
		if err := db.Set([]byte("b"), []byte("only-one")); err != nil {
			t.Fatalf("set: %v", err)
		}
		if _, ok, err := replication.EstimateRangeSplitKey(db, bounds); err != nil || ok {
			t.Fatalf("single-key range: got ok=%v err=%v", ok, err)
		}
	})

	t.Run("multiversion_mvcc_and_leading_nul_filter", func(t *testing.T) {
		db := openTestEmbeddedDB(t)
		batch := db.NewBatch()
		// Leading-NUL logical keys in MVCC subspace must never be returned as splitKey.
		if err := batch.Set(encodeTestMVCCPhysicalKey([]byte("\x00internal-a"), 1), []byte("v")); err != nil {
			t.Fatalf("set nul mvcc: %v", err)
		}
		if err := batch.Set(encodeTestMVCCPhysicalKey([]byte("\x00internal-b"), 1), []byte("v")); err != nil {
			t.Fatalf("set nul mvcc: %v", err)
		}
		// One hot MVCC key with 1000 versions + distinct keys in ["a", "z").
		for v := uint64(1); v <= 1000; v++ {
			if err := batch.Set(encodeTestMVCCPhysicalKey([]byte("a/hot"), v), []byte("h")); err != nil {
				t.Fatalf("set hot: %v", err)
			}
		}
		for i := 0; i < 200; i++ {
			if err := batch.Set(encodeTestMVCCPhysicalKey([]byte(fmt.Sprintf("k/%04d", i)), 10), []byte("v")); err != nil {
				t.Fatalf("set k: %v", err)
			}
		}
		if err := batch.Write(); err != nil {
			t.Fatalf("write: %v", err)
		}
		_ = batch.Close()

		bounds := replication.RangeBounds{StartKey: nil, EndKey: nil}
		splitKey, ok, err := replication.EstimateRangeSplitKey(db, bounds)
		if err != nil || !ok {
			t.Fatalf("EstimateRangeSplitKey multiversion got=(%q, %v, %v)", splitKey, ok, err)
		}
		if len(splitKey) == 0 || splitKey[0] == 0x00 {
			t.Fatalf("EstimateRangeSplitKey returned leading-NUL splitKey: %x", splitKey)
		}
		if err := (replication.RangeBounds{StartKey: nil, EndKey: splitKey}).Validate(); err != nil {
			t.Fatalf("splitKey %x fails RangeBounds.Validate: %v", splitKey, err)
		}
	})
}

func TestRangeSnapshot_SlashEndKeyTxnSubspaceAndInheritedApplierPurgeAndLegacyIsolation(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	t.Run("slash_endkey_txn_records_preserved_and_purged", func(t *testing.T) {
		for _, endKey := range [][]byte{[]byte("a/"), []byte("a/k-015")} {
			srcDB := openTestEmbeddedDB(t)
			bounds := replication.RangeBounds{StartKey: []byte("a"), EndKey: endKey}
			applier, err := replication.NewStateApplier(srcDB, replication.Options{
				Bounds:                  &bounds,
				UseSystemRangeNamespace: true,
			})
			if err != nil {
				t.Fatalf("applier: %v", err)
			}
			txnKey := []byte("\x00sys/txn/a/txn-999")
			if _, err := applier.Apply(ctx, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: "r-slash", Epoch: 1, Term: 1, Index: 1},
				IdempotencyKey: "idem-slash-1",
			}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
				if err := batch.Set([]byte("a"), []byte("val-a")); err != nil {
					return nil, err
				}
				return []byte("ok"), batch.Set(txnKey, []byte("staging"))
			}); err != nil {
				t.Fatalf("apply(%q): %v", endKey, err)
			}
			wm, err := applier.AppliedWatermark("r-slash")
			if err != nil {
				t.Fatalf("wm: %v", err)
			}
			var buf bytes.Buffer
			expStats, err := replication.ExportRangeSnapshotCutStream(ctx, srcDB, &buf, wm, replication.RangeSnapshotCutOptions{
				Bounds:  bounds,
				Applier: applier,
			})
			if err != nil || expStats.TxnKeys != 1 {
				t.Fatalf("export(%q): stats=%+v err=%v (want TxnKeys=1)", endKey, expStats, err)
			}

			dstDB := openTestEmbeddedDB(t)
			dstApplier, err := replication.NewStateApplier(dstDB, replication.Options{
				Bounds:                  &bounds,
				UseSystemRangeNamespace: true,
			})
			if err != nil {
				t.Fatalf("dstApplier: %v", err)
			}
			// Seed a stale idempotency entry on dstDB before install; omit
			// UseSystemRangeNamespace in opts so InstallRangeSnapshotCutStream
			// inherits it from Applier and must purge the stale entry cleanly.
			if _, err := dstApplier.Apply(ctx, replication.CommandEnvelope{
				Watermark:      replication.Watermark{PartitionID: "r-slash", Epoch: 1, Term: 1, Index: 1},
				IdempotencyKey: "stale-idem-must-be-purged",
			}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
				return []byte("old"), batch.Set([]byte("a"), []byte("stale"))
			}); err != nil {
				t.Fatalf("seed stale dst: %v", err)
			}

			if _, err := replication.InstallRangeSnapshotCutStream(ctx, dstDB, bytes.NewReader(buf.Bytes()), replication.RangeSnapshotCutOptions{
				Bounds:  bounds,
				Applier: dstApplier,
			}); err != nil {
				t.Fatalf("install(%q): %v", endKey, err)
			}
			if v, err := dstDB.Get(txnKey); err != nil || !bytes.Equal(v, []byte("staging")) {
				t.Fatalf("install(%q) missed txnKey %q: got=(%q, %v)", endKey, txnKey, v, err)
			}
			if found, _, err := dstApplier.LookupIdempotency("r-slash", "stale-idem-must-be-purged"); err != nil || found {
				t.Fatalf("install(%q) failed to purge stale system-namespace idempotency key: found=%v err=%v", endKey, found, err)
			}

			purgeStats, err := replication.PurgeRangeKeys(ctx, dstDB, bounds, "r-slash", replication.RangeSnapshotCutOptions{
				Applier: dstApplier,
			})
			if err != nil || purgeStats.TxnKeys != 1 {
				t.Fatalf("purge(%q): stats=%+v err=%v (want TxnKeys=1)", endKey, purgeStats, err)
			}
			if has, err := dstDB.Has(txnKey); err != nil || has {
				t.Fatalf("purge(%q) left orphan txnKey: has=%v err=%v", endKey, has, err)
			}
		}
	})

	t.Run("legacy_namespace_metadata_excluded_from_raw_subspace", func(t *testing.T) {
		srcDB := openTestEmbeddedDB(t)
		bounds := replication.RangeBounds{StartKey: []byte("A"), EndKey: []byte("z")} // spans "__treedb_repl/"
		r1, err := replication.NewStateApplier(srcDB, replication.Options{Bounds: &bounds})
		if err != nil {
			t.Fatalf("r1: %v", err)
		}
		if _, err := r1.Apply(ctx, replication.CommandEnvelope{
			Watermark: replication.Watermark{PartitionID: "p-legacy-1", Epoch: 1, Term: 1, Index: 1},
		}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
			return nil, batch.Set([]byte("M/k1"), []byte("v1"))
		}); err != nil {
			t.Fatalf("apply p1: %v", err)
		}
		// Sibling partition using legacy metadata in the same DB must NOT leak
		// into p-legacy-1's export or be deleted when purging p-legacy-1.
		if _, err := r1.Apply(ctx, replication.CommandEnvelope{
			Watermark: replication.Watermark{PartitionID: "p-legacy-sibling", Epoch: 1, Term: 1, Index: 7},
		}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
			return nil, nil
		}); err != nil {
			t.Fatalf("apply sibling: %v", err)
		}

		wm1, err := r1.AppliedWatermark("p-legacy-1")
		if err != nil {
			t.Fatalf("wm1: %v", err)
		}
		var buf bytes.Buffer
		stats, err := replication.ExportRangeSnapshotCutStream(ctx, srcDB, &buf, wm1, replication.RangeSnapshotCutOptions{
			Bounds:  bounds,
			Applier: r1,
		})
		if err != nil {
			t.Fatalf("legacy export: %v", err)
		}
		if stats.RawKeys != 1 || stats.MetaKeys != 1 {
			t.Fatalf("legacy metadata leaked into raw subspace: stats=%+v (want RawKeys=1 MetaKeys=1)", stats)
		}

		if _, err := replication.PurgeRangeKeys(ctx, srcDB, bounds, "p-legacy-1", replication.RangeSnapshotCutOptions{
			Applier: r1,
		}); err != nil {
			t.Fatalf("legacy purge: %v", err)
		}
		sibWM, err := r1.AppliedWatermark("p-legacy-sibling")
		if err != nil || sibWM.Index != 7 {
			t.Fatalf("legacy purge wiped sibling partition watermark: got=(%+v, %v)", sibWM, err)
		}
	})
}

func BenchmarkStateApplier_RangeBoundsGuard(b *testing.B) {
	bounds := replication.RangeBounds{StartKey: []byte("a"), EndKey: []byte("m")}
	key := []byte("f/hot-key-1234567890")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !bounds.AllowsBatchKey(key) {
			b.Fatal("unexpected reject")
		}
	}
}

func BenchmarkEstimateRangeSplitKey(b *testing.B) {
	db := openTestEmbeddedDB(b)
	const n = 200000
	batch := db.NewBatch()
	for i := 0; i < n; i++ {
		if err := batch.Set([]byte(fmt.Sprintf("k/%08d", i)), []byte("val")); err != nil {
			b.Fatalf("set: %v", err)
		}
		if (i+1)%4000 == 0 {
			if err := batch.Write(); err != nil {
				b.Fatalf("write: %v", err)
			}
			_ = batch.Close()
			batch = db.NewBatch()
		}
	}
	_ = batch.Close()
	if err := db.Checkpoint(); err != nil {
		b.Fatalf("checkpoint: %v", err)
	}

	bounds := replication.RangeBounds{StartKey: []byte("k/"), EndKey: []byte("k0")}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok, err := replication.EstimateRangeSplitKey(db, bounds); err != nil || !ok {
			b.Fatalf("EstimateRangeSplitKey: ok=%v err=%v", ok, err)
		}
	}
}

func BenchmarkExportInstallRangeSnapshotCut(b *testing.B) {
	ctx := context.Background()
	srcDB := openTestEmbeddedDB(b)
	bounds := replication.RangeBounds{StartKey: []byte("a"), EndKey: []byte("m")}
	applier, err := replication.NewStateApplier(srcDB, replication.Options{
		Bounds:                  &bounds,
		UseSystemRangeNamespace: true,
	})
	if err != nil {
		b.Fatalf("applier: %v", err)
	}
	val := bytes.Repeat([]byte("v"), 512)
	for i := 1; i <= 1000; i++ {
		if _, err := applier.Apply(ctx, replication.CommandEnvelope{
			Watermark: replication.Watermark{PartitionID: "bench-r1", Epoch: 1, Term: 1, Index: uint64(i)},
		}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
			return nil, batch.Set([]byte(fmt.Sprintf("a/k-%06d", i)), val)
		}); err != nil {
			b.Fatalf("apply: %v", err)
		}
	}
	wm, err := applier.AppliedWatermark("bench-r1")
	if err != nil {
		b.Fatalf("wm: %v", err)
	}
	dstDB := openTestEmbeddedDB(b)

	var buf bytes.Buffer
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf.Reset()
		stats, err := replication.ExportRangeSnapshotCutStream(ctx, srcDB, &buf, wm, replication.RangeSnapshotCutOptions{
			Bounds:                  bounds,
			UseSystemRangeNamespace: true,
			Applier:                 applier,
		})
		if err != nil {
			b.Fatalf("export: %v", err)
		}
		if _, err := replication.InstallRangeSnapshotCutStream(ctx, dstDB, bytes.NewReader(buf.Bytes()), replication.RangeSnapshotCutOptions{
			Bounds:                  bounds,
			UseSystemRangeNamespace: true,
		}); err != nil {
			b.Fatalf("install: %v", err)
		}
		b.SetBytes(int64(stats.TotalBytes))
	}
}
