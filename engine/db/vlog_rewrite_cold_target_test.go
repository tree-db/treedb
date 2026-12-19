package db

import (
	"bytes"
	"context"
	"math/rand"
	"os"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func TestValueLogRewriteOnlineColdSegmentTarget(t *testing.T) {
	const target = 256 << 10
	for _, tc := range []struct {
		name     string
		policy   ValueLogGenerationPolicy
		tier     compresspolicy.LifecycleTier
		target   int64
		override int64
		split    bool
	}{
		{"sparse", ValueLogGenerationHotWarmCold, compresspolicy.TierColdCompact, target, 0, true},
		{"cold", ValueLogGenerationHotWarmCold, compresspolicy.TierColdCompact, target, 0, true},
		{"unset", ValueLogGenerationHotWarmCold, compresspolicy.TierColdCompact, 0, 0, false},
		{"matchingOverride", ValueLogGenerationHotWarmCold, compresspolicy.TierColdCompact, 0, target, true},
		{"explicit", ValueLogGenerationHotWarmCold, compresspolicy.TierColdCompact, target, 2 << 20, false},
		{"warm", ValueLogGenerationHotWarmCold, compresspolicy.TierGen1WarmRewrite, target, 0, false},
		{"disabled", ValueLogGenerationOff, compresspolicy.TierColdCompact, target, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := Options{Dir: t.TempDir(), EncryptionKeyRing: newTestEncryptionKeyRing(t, 1, 0x31), ValueLog: ValueLogOptions{
				Compression: ValueLogCompressionBlock, BlockCodec: ValueLogBlockLZ4,
				Generational: ValueLogGenerationConfig{Policy: tc.policy, ColdSegmentTargetBytes: tc.target},
			}}
			db, err := Open(opts)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if db != nil {
					closeNoErr(t, db)
				}
			}()
			var docs [97][]byte
			rng := rand.New(rand.NewSource(544))
			dir := ValueLogDirPath(opts.Dir)
			if err := os.MkdirAll(dir, 0755); err != nil {
				t.Fatal(err)
			}
			id, err := valuelog.EncodeFileID(0, 1)
			if err != nil {
				t.Fatal(err)
			}
			path := valuelog.SegmentPath(dir, id)
			w, err := valuelog.NewWriter(path, id)
			if err != nil {
				t.Fatal(err)
			}
			w.SetCipher(db.frameCipher)
			b := db.NewBatch().(*Batch)
			for i := range docs {
				docs[i] = make([]byte, 6144)
				_, _ = rng.Read(docs[i])
				p, err := w.Append(0, nil, uint64(i+1), docs[i])
				if err != nil {
					t.Fatal(err)
				}
				if err := b.SetPointer([]byte{byte(i)}, p); err != nil {
					t.Fatal(err)
				}
			}
			closeNoErr(t, w)
			if err := db.RegisterValueLogSegment(path, id); err != nil {
				t.Fatal(err)
			}
			if err := b.Write(); err != nil {
				t.Fatal(err)
			}
			closeNoErr(t, b)
			stats, err := db.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
				SourceFileIDs: []uint32{id}, LocalityPolicy: ValueLogRewriteLocalityGrouped,
				compressionTier: tc.tier, MaxSegmentBytes: tc.override, SyncEachBatch: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			if stats.ValueRecordsCopied != len(docs) {
				t.Fatalf("copied %d", stats.ValueRecordsCopied)
			}
			first, _ := readProjectedPointerByKey(t, db, []byte{0})
			last, _ := readProjectedPointerByKey(t, db, []byte{byte(len(docs) - 1)})
			if tc.split && !page.ValuePtrIsGrouped(first) {
				t.Fatalf("expected grouped values: %+v", first)
			}
			if (first.FileID != last.FileID) != tc.split {
				t.Fatalf("first=%d last=%d want split=%v", first.FileID, last.FileID, tc.split)
			}
			closeNoErr(t, db)
			db, err = Open(opts)
			if err != nil {
				t.Fatal(err)
			}
			for i, want := range docs {
				got, err := db.Get([]byte{byte(i)})
				if err != nil || !bytes.Equal(got, want) {
					t.Fatalf("reopen key %d err=%v", i, err)
				}
			}

			if tc.name == "sparse" {
				// Leave 1, 11 and 4 scattered records across the original
				// 42/42/13 layout. No segment is wholly dead. Only sealed
				// files should become rewrite candidates.
				keep := func(i int) bool {
					return i == 0 || (i >= 42 && i < 84 && (i-42)%4 == 0) || (i >= 84 && (i-84)%4 == 0)
				}
				b = db.NewBatch().(*Batch)
				for i := range docs {
					if !keep(i) {
						if err := b.Delete([]byte{byte(i)}); err != nil {
							t.Fatal(err)
						}
					}
				}
				if err := b.WriteSync(); err != nil {
					t.Fatal(err)
				}
				closeNoErr(t, b)
				ctx := context.Background()
				plan, err := db.CompactStoragePlan(ctx, CompactStorageOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if plan.ValueLogRewritePlan.SegmentsSelected != 2 {
					t.Fatalf("sparse sealed frames hidden from rewrite: %+v", plan.ValueLogRewritePlan)
				}
				if _, err := db.CompactStorage(ctx, CompactStorageOptions{}); err != nil {
					t.Fatal(err)
				}
				after, err := db.CompactStoragePlan(ctx, CompactStorageOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if after.ValueLogGC.BytesReferenced >= plan.ValueLogGC.BytesReferenced/2 {
					t.Fatalf("referenced before=%d after=%d", plan.ValueLogGC.BytesReferenced, after.ValueLogGC.BytesReferenced)
				}
				closeNoErr(t, db)
				db, err = Open(opts)
				if err != nil {
					t.Fatal(err)
				}
				for i, want := range docs {
					got, err := db.Get([]byte{byte(i)})
					if !keep(i) {
						want = nil
					}
					if err != nil || !bytes.Equal(got, want) {
						t.Fatalf("after compact and reopen key %d err=%v", i, err)
					}
				}
				return
			}
			// Expire the older part of a compaction batch. The remaining
			// values must not pin the entire original batch.
			if tc.split {
				b = db.NewBatch().(*Batch)
				for i := 0; i < 84; i++ {
					if err := b.Delete([]byte{byte(i)}); err != nil {
						t.Fatal(err)
					}
				}
				if err := b.WriteSync(); err != nil {
					t.Fatal(err)
				}
				closeNoErr(t, b)
				plan, err := db.CompactStoragePlan(context.Background(), CompactStorageOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if plan.ValueLogGC.BytesReferenced > target || plan.ValueLogGC.BytesEligible == 0 {
					t.Fatalf("remaining live keys pin too many bytes: %+v", plan.ValueLogGC)
				}
			}
		})
	}
}
