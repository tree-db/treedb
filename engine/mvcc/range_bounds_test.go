package mvcc_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"
	"treedb.dev/internal/mvcckey"
	"treedb.dev/replication"
)

func TestMVCCPhysicalRangeBounds_ParityWithReplication(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		start []byte
		end   []byte
	}{
		{name: "unbounded", start: nil, end: nil},
		{name: "prefix_low", start: nil, end: []byte("a")},
		{name: "middle", start: []byte("a"), end: []byte("m")},
		{name: "suffix_high", start: []byte("m"), end: nil},
		{name: "embedded_nul_start", start: []byte("a\x00"), end: []byte("a\x01")},
		{name: "embedded_nul_end", start: []byte("a"), end: []byte("a\x00")},
		{name: "binary_high", start: []byte("z\xfe"), end: []byte("z\xff")},
	}

	probeLogicalKeys := [][]byte{
		[]byte("0"),
		[]byte("`"),
		[]byte("a"),
		[]byte("a\x00"),
		[]byte("a\x00\x00"),
		[]byte("a\x00\xff"),
		[]byte("a\x01"),
		[]byte("aa"),
		[]byte("l\xff\xff"),
		[]byte("m"),
		[]byte("ma"),
		[]byte("z\xfd"),
		[]byte("z\xfe"),
		[]byte("z\xfe\x00"),
		[]byte("z\xff"),
		[]byte("\xff\xff"),
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mvccStart, mvccEnd, err := mvcc.PhysicalRangeBounds(tc.start, tc.end)
			if err != nil {
				t.Fatalf("mvcc.PhysicalRangeBounds(%q, %q) unexpected error: %v", tc.start, tc.end, err)
			}

			rb := replication.RangeBounds{StartKey: tc.start, EndKey: tc.end}
			replStart, replEnd, err := rb.MVCCPhysicalBounds()
			if err != nil {
				t.Fatalf("replication.RangeBounds.MVCCPhysicalBounds(%q, %q) unexpected error: %v", tc.start, tc.end, err)
			}
			if !bytes.Equal(mvccStart, replStart) {
				t.Fatalf("physStart mismatch: mvcc=%x repl=%x", mvccStart, replStart)
			}
			if !bytes.Equal(mvccEnd, replEnd) {
				t.Fatalf("physEnd mismatch: mvcc=%x repl=%x", mvccEnd, replEnd)
			}

			for _, logical := range probeLogicalKeys {
				wantIn := bytes.Compare(logical, tc.start) >= 0 && (len(tc.end) == 0 || bytes.Compare(logical, tc.end) < 0)
				for _, ts := range []uint64{1, 42, ^uint64(0)} {
					phys, err := mvcckey.Encode(logical, ts)
					if err != nil {
						t.Fatalf("mvcckey.Encode(%q, %d): %v", logical, ts, err)
					}
					gotIn := bytes.Compare(phys, mvccStart) >= 0 && bytes.Compare(phys, mvccEnd) < 0
					if gotIn != wantIn {
						t.Fatalf("logical=%x ts=%d bounds=[%x,%x): gotIn=%v wantIn=%v (phys=%x physBounds=[%x,%x))",
							logical, ts, tc.start, tc.end, gotIn, wantIn, phys, mvccStart, mvccEnd)
					}
				}
			}
		})
	}

	// Adjacent partition exactness: [nil, "a"), ["a", "m"), ["m", nil) must tile
	// \x00TDBMVCC\x01 with zero gaps and zero overlaps.
	r0Start, r0End, err := mvcc.PhysicalRangeBounds(nil, []byte("a"))
	if err != nil {
		t.Fatalf("r0: %v", err)
	}
	r1Start, r1End, err := mvcc.PhysicalRangeBounds([]byte("a"), []byte("m"))
	if err != nil {
		t.Fatalf("r1: %v", err)
	}
	r2Start, r2End, err := mvcc.PhysicalRangeBounds([]byte("m"), nil)
	if err != nil {
		t.Fatalf("r2: %v", err)
	}
	if !bytes.Equal(r0End, r1Start) {
		t.Fatalf("r0/r1 boundary mismatch: %x != %x", r0End, r1Start)
	}
	if !bytes.Equal(r1End, r2Start) {
		t.Fatalf("r1/r2 boundary mismatch: %x != %x", r1End, r2Start)
	}
	if bytes.Compare(r0Start, r2End) >= 0 {
		t.Fatalf("invalid full span: %x >= %x", r0Start, r2End)
	}

	// Invalid reversed/empty bounds must fail closed.
	if _, _, err := mvcc.PhysicalRangeBounds([]byte("m"), []byte("a")); err == nil {
		t.Fatalf("expected error for start > end")
	}
	if _, _, err := mvcc.PhysicalRangeBounds([]byte("a"), []byte("a")); err == nil {
		t.Fatalf("expected error for start == end")
	}
}

func TestRangeApplier_SharedDBWithMVCCStoreEndToEnd(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	srcOpts := treedb.OptionsForEmbedded(treedb.ProfileFast, t.TempDir())
	srcDB, err := treedb.Open(srcOpts)
	if err != nil {
		t.Fatalf("open srcDB: %v", err)
	}
	defer func() { _ = srcDB.Close() }()

	srcMVCC := mvcc.New(srcDB)

	r1Bounds := replication.RangeBounds{StartKey: []byte("a"), EndKey: []byte("m")}
	r2Bounds := replication.RangeBounds{StartKey: []byte("m"), EndKey: nil}

	r1Applier, err := replication.NewStateApplier(srcDB, replication.Options{
		Bounds:                  &r1Bounds,
		UseSystemRangeNamespace: true,
	})
	if err != nil {
		t.Fatalf("new r1Applier: %v", err)
	}
	r2Applier, err := replication.NewStateApplier(srcDB, replication.Options{
		Bounds:                  &r2Bounds,
		UseSystemRangeNamespace: true,
	})
	if err != nil {
		t.Fatalf("new r2Applier: %v", err)
	}

	// 1. Verify R1 rejects out-of-bounds raw key "n" and direct \x00TDBMVCC\x01 write.
	_, err = r1Applier.Apply(ctx, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: "range-1", Epoch: 1, Term: 1, Index: 1},
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return nil, batch.Set([]byte("n"), []byte("bad"))
	})
	if !errors.Is(err, replication.ErrOutOfRangeBounds) {
		t.Fatalf("expected ErrOutOfRangeBounds for raw key 'n', got %v", err)
	}
	rawMVCCKey, err := mvcckey.Encode([]byte("b"), 10)
	if err != nil {
		t.Fatalf("encode mvcc key: %v", err)
	}
	_, err = r1Applier.Apply(ctx, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: "range-1", Epoch: 1, Term: 1, Index: 1},
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return nil, batch.Set(rawMVCCKey, []byte("forged-mvcc"))
	})
	if !errors.Is(err, replication.ErrOutOfRangeBounds) {
		t.Fatalf("expected ErrOutOfRangeBounds for raw \\x00TDBMVCC\\x01 write, got %v", err)
	}

	// 2. Write raw keys + MVCC versions to both R1 and R2 on the same SharedDB.
	for i := 1; i <= 25; i++ {
		k1 := []byte(fmt.Sprintf("a/key-%03d", i))
		v1 := []byte(fmt.Sprintf("r1-raw-%03d", i))
		if _, err := r1Applier.Apply(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "range-1", Epoch: 1, Term: 1, Index: uint64(i)},
			IdempotencyKey: fmt.Sprintf("r1-%d", i),
		}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
			return v1, batch.Set(k1, v1)
		}); err != nil {
			t.Fatalf("r1 apply %d: %v", i, err)
		}
		if err := srcMVCC.CommitAt(uint64(100+i), []mvcc.Mutation{
			{Key: []byte(fmt.Sprintf("b/mvcc-%03d", i)), Value: []byte(fmt.Sprintf("r1-mvcc-v1-%03d", i))},
		}, mvcc.CommitRelaxed); err != nil {
			t.Fatalf("srcMVCC commit r1 %d: %v", i, err)
		}

		k2 := []byte(fmt.Sprintf("m/key-%03d", i))
		v2 := []byte(fmt.Sprintf("r2-raw-%03d", i))
		if _, err := r2Applier.Apply(ctx, replication.CommandEnvelope{
			Watermark:      replication.Watermark{PartitionID: "range-2", Epoch: 1, Term: 1, Index: uint64(i)},
			IdempotencyKey: fmt.Sprintf("r2-%d", i),
		}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
			return v2, batch.Set(k2, v2)
		}); err != nil {
			t.Fatalf("r2 apply %d: %v", i, err)
		}
		if err := srcMVCC.CommitAt(uint64(200+i), []mvcc.Mutation{
			{Key: []byte(fmt.Sprintf("n/mvcc-%03d", i)), Value: []byte(fmt.Sprintf("r2-mvcc-v1-%03d", i))},
		}, mvcc.CommitRelaxed); err != nil {
			t.Fatalf("srcMVCC commit r2 %d: %v", i, err)
		}
	}

	// 3. Export R1 while R2 takes concurrent raw + MVCC writes.
	r1WM, err := r1Applier.AppliedWatermark("range-1")
	if err != nil {
		t.Fatalf("r1 watermark: %v", err)
	}
	var snapBuf bytes.Buffer
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 26; i <= 75; i++ {
			k2 := []byte(fmt.Sprintf("m/conc-%03d", i))
			_, _ = r2Applier.Apply(ctx, replication.CommandEnvelope{
				Watermark: replication.Watermark{PartitionID: "range-2", Epoch: 1, Term: 1, Index: uint64(i)},
			}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
				return nil, batch.Set(k2, []byte("concurrent"))
			})
			_ = srcMVCC.CommitAt(uint64(300+i), []mvcc.Mutation{
				{Key: []byte(fmt.Sprintf("p/conc-%03d", i)), Value: []byte("r2-mvcc-conc")},
			}, mvcc.CommitRelaxed)
		}
	}()

	exportStats, err := replication.ExportRangeSnapshotCutStream(ctx, srcDB, &snapBuf, r1WM, replication.RangeSnapshotCutOptions{
		Bounds:                  r1Bounds,
		UseSystemRangeNamespace: true,
		Applier:                 r1Applier,
	})
	wg.Wait()
	if err != nil {
		t.Fatalf("ExportRangeSnapshotCutStream: %v", err)
	}
	if exportStats.RawKeys != 25 || exportStats.MVCCKeys != 25 {
		t.Fatalf("unexpected export counts: raw=%d mvcc=%d", exportStats.RawKeys, exportStats.MVCCKeys)
	}

	// 4. Install R1 onto a target SharedDB already hosting sibling R2 (raw + MVCC).
	dstOpts := treedb.OptionsForEmbedded(treedb.ProfileFast, t.TempDir())
	dstDB, err := treedb.Open(dstOpts)
	if err != nil {
		t.Fatalf("open dstDB: %v", err)
	}
	defer func() { _ = dstDB.Close() }()

	dstMVCC := mvcc.New(dstDB)
	dstR2Applier, err := replication.NewStateApplier(dstDB, replication.Options{
		Bounds:                  &r2Bounds,
		UseSystemRangeNamespace: true,
	})
	if err != nil {
		t.Fatalf("new dstR2Applier: %v", err)
	}
	if _, err := dstR2Applier.Apply(ctx, replication.CommandEnvelope{
		Watermark: replication.Watermark{PartitionID: "range-2", Epoch: 2, Term: 3, Index: 9},
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return nil, batch.Set([]byte("m/existing"), []byte("keep-raw"))
	}); err != nil {
		t.Fatalf("seed dst R2 raw: %v", err)
	}
	if err := dstMVCC.CommitAt(500, []mvcc.Mutation{
		{Key: []byte("n/existing"), Value: []byte("keep-mvcc")},
	}, mvcc.CommitRelaxed); err != nil {
		t.Fatalf("seed dst R2 mvcc: %v", err)
	}

	dstR1Applier, err := replication.NewStateApplier(dstDB, replication.Options{
		Bounds:                  &r1Bounds,
		UseSystemRangeNamespace: true,
	})
	if err != nil {
		t.Fatalf("new dstR1Applier: %v", err)
	}
	installStats, err := replication.InstallRangeSnapshotCutStream(ctx, dstDB, bytes.NewReader(snapBuf.Bytes()), replication.RangeSnapshotCutOptions{
		Bounds:                  r1Bounds,
		UseSystemRangeNamespace: true,
		Applier:                 dstR1Applier,
	})
	if err != nil {
		t.Fatalf("InstallRangeSnapshotCutStream: %v", err)
	}
	if installStats.Watermark != r1WM {
		t.Fatalf("installed watermark mismatch: got %+v want %+v", installStats.Watermark, r1WM)
	}

	// Verify R1 raw keys, MVCC versions, and watermark match bit-for-bit on dstDB.
	gotR1WM, err := dstR1Applier.AppliedWatermark("range-1")
	if err != nil || gotR1WM != r1WM {
		t.Fatalf("dst R1 watermark got=(%+v, %v) want=%+v", gotR1WM, err, r1WM)
	}
	for i := 1; i <= 25; i++ {
		gotRaw, err := dstDB.Get([]byte(fmt.Sprintf("a/key-%03d", i)))
		wantRaw := []byte(fmt.Sprintf("r1-raw-%03d", i))
		if err != nil || !bytes.Equal(gotRaw, wantRaw) {
			t.Fatalf("dst R1 raw key %d got=(%q, %v) want=%q", i, gotRaw, err, wantRaw)
		}
		res, err := dstMVCC.GetAt([]byte(fmt.Sprintf("b/mvcc-%03d", i)), 1000)
		wantMVCC := []byte(fmt.Sprintf("r1-mvcc-v1-%03d", i))
		if err != nil || res.State != mvcc.Present || !bytes.Equal(res.Value, wantMVCC) || res.Timestamp != uint64(100+i) {
			t.Fatalf("dst R1 mvcc key %d got=(%+v, %v) want=(Present,%q,%d)", i, res, err, wantMVCC, 100+i)
		}
	}

	// Verify sibling R2 on dstDB is 100% untouched (both raw and MVCC + watermark).
	gotR2WM, err := dstR2Applier.AppliedWatermark("range-2")
	if err != nil || gotR2WM.Index != 9 || gotR2WM.Epoch != 2 {
		t.Fatalf("dst R2 watermark disturbed: %+v (%v)", gotR2WM, err)
	}
	if v, err := dstDB.Get([]byte("m/existing")); err != nil || !bytes.Equal(v, []byte("keep-raw")) {
		t.Fatalf("dst R2 raw disturbed: got=(%q, %v)", v, err)
	}
	if res, err := dstMVCC.GetAt([]byte("n/existing"), 1000); err != nil || res.State != mvcc.Present || !bytes.Equal(res.Value, []byte("keep-mvcc")) {
		t.Fatalf("dst R2 mvcc disturbed: got=(%+v, %v)", res, err)
	}
	if res, err := dstMVCC.GetAt([]byte("n/mvcc-001"), 1000); err != nil || res.State != mvcc.Absent {
		t.Fatalf("src R2 mvcc leaked into dstDB: %+v (%v)", res, err)
	}
}
