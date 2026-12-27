package db

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
)

type expectedKeyScratchLeafEntry struct {
	key   []byte
	val   []byte
	ptr   page.ValuePtr
	flags byte
	rev   page.EntryRevision
}

func buildSparseColumnarPrefixLeavesForKeyScratchTest(
	tb testing.TB,
	numPages int,
	entriesPerPage int,
	withRevisions bool,
) ([][]byte, []expectedKeyScratchLeafEntry) {
	tb.Helper()
	opts := node.BuilderOptions{
		LeafPrefixCompression: true,
		LeafColumnar:          true,
		PackedValuePtr:        true,
		EntryRevisions:        withRevisions,
	}
	rawPages := make([][]byte, 0, numPages)
	expected := make([]expectedKeyScratchLeafEntry, 0, numPages*entriesPerPage)

	for p := 0; p < numPages; p++ {
		buf := make([]byte, page.PageSize)
		b := node.NewBuilderWithOptions(buf, page.PageTypeLeaf, opts)
		b.SetPageID(uint64(p + 1))
		for e := 0; e < entriesPerPage; e++ {
			key := []byte(fmt.Sprintf("tenant/alpha/namespace/shard-%03d/record-key-%06d", p, e))
			var (
				val   []byte
				ptr   page.ValuePtr
				flags byte
				rev   page.EntryRevision
			)
			if withRevisions {
				rev = page.EntryRevision(p*entriesPerPage + e + 1)
			}
			if (p+e)%2 == 0 {
				flags = node.FlagInline
				val = []byte(fmt.Sprintf("inline-payload-%03d-%06d", p, e))
			} else {
				flags = node.FlagPointer
				ptr = page.ValuePtr{
					FileID: page.ValueLogFileID(uint32(1 + (p % 3))),
					Offset: uint64((p*entriesPerPage + e + 1) * 128),
					Length: 128,
				}
			}
			if err := b.TryAddLeafEntryWithRevisionReserve(key, val, flags, ptr, rev, 0); err != nil {
				tb.Fatalf("TryAddLeafEntryWithRevisionReserve(p=%d, e=%d): %v", p, e, err)
			}
			expected = append(expected, expectedKeyScratchLeafEntry{
				key:   key,
				val:   val,
				ptr:   ptr,
				flags: flags,
				rev:   rev,
			})
		}
		b.FinishNoNode()
		rawPages = append(rawPages, buf)
	}
	return rawPages, expected
}

func TestPackSparseLeafGroupPages_KeyScratchReuse(t *testing.T) {
	t.Run("correctness", func(t *testing.T) {
		cases := []struct {
			name           string
			useShortestSep bool
			usePool        bool
			withRevisions  bool
		}{
			{name: "exact_sep_unpooled", useShortestSep: false, usePool: false, withRevisions: false},
			{name: "shortest_sep_pooled", useShortestSep: true, usePool: true, withRevisions: false},
			{name: "shortest_sep_pooled_revisions", useShortestSep: true, usePool: true, withRevisions: true},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				rawPages, expected := buildSparseColumnarPrefixLeavesForKeyScratchTest(t, 48, 8, tc.withRevisions)
				ctx := &leafRefRewriteCtx{
					db: &DB{
						leafPrefixCompression:   true,
						indexColumnarLeaves:     true,
						indexPackedValuePtr:     true,
						indexShortestSeparators: tc.useShortestSep,
					},
				}

				outPages, outPooled, outSeps, err := ctx.packSparseLeafGroupPages(rawPages, tc.usePool)
				if err != nil {
					t.Fatalf("packSparseLeafGroupPages: %v", err)
				}
				if tc.usePool {
					defer releaseCoalescePageBufs(outPages, outPooled)
				}
				if len(outPages) == 0 {
					t.Fatal("expected at least 1 output leaf page")
				}
				if len(outPages) >= len(rawPages) {
					t.Fatalf("expected sparse leaves to coalesce: got %d outPages from %d rawPages", len(outPages), len(rawPages))
				}
				if len(outSeps) != len(outPages) {
					t.Fatalf("len(outSeps)=%d want %d", len(outSeps), len(outPages))
				}
				if outSeps[0] != nil {
					t.Fatalf("expected outSeps[0] == nil, got %q", outSeps[0])
				}

				var (
					gotIdx      int
					prevLastKey []byte
				)
				for pi, raw := range outPages {
					n := node.NewNodeView(raw)
					if !n.VerifyChecksum() {
						t.Fatalf("outPages[%d] checksum verification failed", pi)
					}
					count := n.Count()
					if count == 0 {
						t.Fatalf("outPages[%d] is empty", pi)
					}
					for ei := uint16(0); ei < count; ei++ {
						k, v, ptr, flags, rev, err := n.GetLeafEntryViewWithRevision(ei)
						if err != nil {
							t.Fatalf("outPages[%d] entry %d: %v", pi, ei, err)
						}
						if gotIdx >= len(expected) {
							t.Fatalf("unexpected extra entry %q at outPages[%d][%d]", k, pi, ei)
						}
						exp := expected[gotIdx]
						if !bytes.Equal(k, exp.key) {
							t.Fatalf("entry %d key=%q want %q", gotIdx, k, exp.key)
						}
						if flags != exp.flags {
							t.Fatalf("entry %d flags=%d want %d", gotIdx, flags, exp.flags)
						}
						if flags&node.FlagPointer != 0 {
							if ptr != exp.ptr {
								t.Fatalf("entry %d ptr=%+v want %+v", gotIdx, ptr, exp.ptr)
							}
						} else if !bytes.Equal(v, exp.val) {
							t.Fatalf("entry %d val=%q want %q", gotIdx, v, exp.val)
						}
						if rev != exp.rev {
							t.Fatalf("entry %d rev=%d want %d", gotIdx, rev, exp.rev)
						}
						if ei == 0 && pi > 0 {
							sep := outSeps[pi]
							if tc.useShortestSep {
								if bytes.Compare(prevLastKey, sep) >= 0 || bytes.Compare(sep, k) > 0 {
									t.Fatalf("outSeps[%d]=%q does not separate prevLast=%q and first=%q", pi, sep, prevLastKey, k)
								}
							} else if !bytes.Equal(sep, k) {
								t.Fatalf("outSeps[%d]=%q want exact first key %q", pi, sep, k)
							}
						}
						if ei == count-1 {
							prevLastKey = append(prevLastKey[:0], k...)
						}
						gotIdx++
					}
				}
				if gotIdx != len(expected) {
					t.Fatalf("packed entry count=%d want %d", gotIdx, len(expected))
				}
			})
		}
	})

	t.Run("alloc_scaling", func(t *testing.T) {
		// 16 vs 64 sparse 1-entry columnar-prefix-v2 leaves both pack into a
		// single pooled output leaf page. With reusable keyScratch, allocations
		// must not scale linearly with the number of input leaves.
		raw16, _ := buildSparseColumnarPrefixLeavesForKeyScratchTest(t, 16, 1, false)
		raw64, _ := buildSparseColumnarPrefixLeavesForKeyScratchTest(t, 64, 1, false)
		ctx := &leafRefRewriteCtx{
			db: &DB{
				leafPrefixCompression:   true,
				indexColumnarLeaves:     true,
				indexPackedValuePtr:     true,
				indexShortestSeparators: true,
			},
		}

		// Warm pools before measuring.
		for _, pages := range [][][]byte{raw16, raw64} {
			out, pooled, _, err := ctx.packSparseLeafGroupPages(pages, true)
			if err != nil {
				t.Fatalf("warmup packSparseLeafGroupPages: %v", err)
			}
			if len(out) != 1 {
				releaseCoalescePageBufs(out, pooled)
				t.Fatalf("expected 1 output page for %d 1-entry leaves, got %d", len(pages), len(out))
			}
			releaseCoalescePageBufs(out, pooled)
		}

		allocs16 := testing.AllocsPerRun(20, func() {
			out, pooled, _, err := ctx.packSparseLeafGroupPages(raw16, true)
			if err != nil {
				t.Fatalf("packSparseLeafGroupPages(16): %v", err)
			}
			releaseCoalescePageBufs(out, pooled)
		})
		allocs64 := testing.AllocsPerRun(20, func() {
			out, pooled, _, err := ctx.packSparseLeafGroupPages(raw64, true)
			if err != nil {
				t.Fatalf("packSparseLeafGroupPages(64): %v", err)
			}
			releaseCoalescePageBufs(out, pooled)
		})
		if delta := allocs64 - allocs16; delta > 4 {
			t.Fatalf("packSparseLeafGroupPages allocs scaled linearly with input leaves: allocs(16)=%.1f allocs(64)=%.1f delta=%.1f (want <= 4)", allocs16, allocs64, delta)
		}
	})
}

func setupColumnarPrefixRewriteDB(tb testing.TB, outerLeaves bool, seg1Records, seg2Records int) (*DB, []uint32, map[string][]byte, func()) {
	tb.Helper()
	dir, err := os.MkdirTemp("", "treedb-vlog-rewrite-keyscratch-*")
	if err != nil {
		tb.Fatalf("MkdirTemp: %v", err)
	}

	db, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
		IndexOuterLeavesInValueLog: outerLeaves,
		ValueLog: ValueLogOptions{
			ForcePointers: true,
		},
	})
	if err != nil {
		_ = os.RemoveAll(dir)
		tb.Fatalf("Open: %v", err)
	}

	var leafLog *rewriteWriter
	if outerLeaves {
		leafLog = newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
		leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 1)
		db.SetLeafPageLog(leafLog)
	}

	ptrs1 := appendPointersInNewSegmentBench(tb, dir, 0, 1, 1_000_000, seg1Records, func(i int) []byte {
		return bytes.Repeat([]byte{byte((i % 251) + 1)}, 512)
	})
	ptrs2 := appendPointersInNewSegmentBench(tb, dir, 0, 2, 2_000_000, seg2Records, func(i int) []byte {
		return bytes.Repeat([]byte{byte(((i + 17) % 251) + 1)}, 512)
	})

	bt, ok := db.NewBatch().(*Batch)
	if !ok {
		_ = db.Close()
		_ = os.RemoveAll(dir)
		tb.Fatalf("NewBatch type assertion failed")
	}
	expected := make(map[string][]byte, seg1Records/4+seg2Records)
	for i := range ptrs1 {
		if i%4 != 0 {
			continue
		}
		k := fmt.Sprintf("tenant/alpha/namespace/segment-01/record-key-%06d", i)
		if err := bt.SetPointer([]byte(k), ptrs1[i]); err != nil {
			_ = bt.Close()
			_ = db.Close()
			_ = os.RemoveAll(dir)
			tb.Fatalf("SetPointer(s1): %v", err)
		}
		expected[k] = bytes.Repeat([]byte{byte((i % 251) + 1)}, 512)
	}
	for i := range ptrs2 {
		k := fmt.Sprintf("tenant/alpha/namespace/segment-02/record-key-%06d", i)
		if err := bt.SetPointer([]byte(k), ptrs2[i]); err != nil {
			_ = bt.Close()
			_ = db.Close()
			_ = os.RemoveAll(dir)
			tb.Fatalf("SetPointer(s2): %v", err)
		}
		expected[k] = bytes.Repeat([]byte{byte(((i + 17) % 251) + 1)}, 512)
	}
	if err := bt.Write(); err != nil {
		_ = bt.Close()
		_ = db.Close()
		_ = os.RemoveAll(dir)
		tb.Fatalf("seed Write: %v", err)
	}
	_ = bt.Close()

	if err := db.RefreshValueLogSet(); err != nil {
		_ = db.Close()
		_ = os.RemoveAll(dir)
		tb.Fatalf("RefreshValueLogSet: %v", err)
	}

	cleanup := func() {
		if leafLog != nil {
			db.SetLeafPageLog(nil)
			_ = leafLog.Close()
		}
		_ = db.Close()
		_ = os.RemoveAll(dir)
	}
	return db, []uint32{ptrs1[0].FileID}, expected, cleanup
}

func TestValueLogRewriteOnline_ColumnarPrefixKeyScratchReuse(t *testing.T) {
	for _, tc := range []struct {
		name        string
		outerLeaves bool
	}{
		{name: "inline_leaves_walk", outerLeaves: false},
		{name: "outer_leaves_scanLeafNode", outerLeaves: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, sourceIDs, expected, cleanup := setupColumnarPrefixRewriteDB(t, tc.outerLeaves, 2048, 1536)
			defer cleanup()

			stats, err := db.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
				SourceFileIDs: sourceIDs,
				BatchSize:     256,
			})
			if err != nil {
				t.Fatalf("ValueLogRewriteOnline: %v", err)
			}
			if stats.ValueRecordsCopied != 512 {
				t.Fatalf("ValueRecordsCopied=%d want 512", stats.ValueRecordsCopied)
			}
			for k, want := range expected {
				got, err := db.Get([]byte(k))
				if err != nil {
					t.Fatalf("Get(%q): %v", k, err)
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("Get(%q) mismatch: len=%d want %d", k, len(got), len(want))
				}
			}
		})
	}
}

func BenchmarkPackSparseLeafGroupPages_ColumnarPrefixKeyScratch(b *testing.B) {
	rawPages, _ := buildSparseColumnarPrefixLeavesForKeyScratchTest(b, 64, 8, false)
	ctx := &leafRefRewriteCtx{
		db: &DB{
			leafPrefixCompression:   true,
			indexColumnarLeaves:     true,
			indexPackedValuePtr:     true,
			indexShortestSeparators: true,
		},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		outPages, outPooled, _, err := ctx.packSparseLeafGroupPages(rawPages, true)
		if err != nil {
			b.Fatalf("packSparseLeafGroupPages: %v", err)
		}
		releaseCoalescePageBufs(outPages, outPooled)
	}
}

func BenchmarkValueLogRewriteScan_ColumnarPrefixWalk_KeyScratch(b *testing.B) {
	dir, err := os.MkdirTemp("", "treedb-vlog-rewrite-walk-bench-*")
	if err != nil {
		b.Fatalf("MkdirTemp: %v", err)
	}
	defer func() { _ = os.RemoveAll(dir) }()

	db, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
		IndexOuterLeavesInValueLog: false,
		ValueLog: ValueLogOptions{
			ForcePointers: true,
		},
	})
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	ptrsLive := appendPointersInNewSegmentBench(b, dir, 0, 1, 1_000_000, 4096, func(i int) []byte {
		return bytes.Repeat([]byte{byte((i % 251) + 1)}, 256)
	})
	ptrsUnused := appendPointersInNewSegmentBench(b, dir, 0, 2, 2_000_000, 1, func(i int) []byte {
		return bytes.Repeat([]byte{0xAA}, 256)
	})

	bt, ok := db.NewBatch().(*Batch)
	if !ok {
		b.Fatalf("NewBatch type assertion failed")
	}
	for i, ptr := range ptrsLive {
		k := fmt.Sprintf("tenant/alpha/namespace/shard-%03d/record-key-%06d", i/32, i)
		if err := bt.SetPointer([]byte(k), ptr); err != nil {
			_ = bt.Close()
			b.Fatalf("SetPointer: %v", err)
		}
	}
	if err := bt.Write(); err != nil {
		_ = bt.Close()
		b.Fatalf("Write: %v", err)
	}
	_ = bt.Close()
	if err := db.RefreshValueLogSet(); err != nil {
		b.Fatalf("RefreshValueLogSet: %v", err)
	}

	opts := ValueLogRewriteOnlineOptions{
		SourceFileIDs: []uint32{ptrsUnused[0].FileID},
		BatchSize:     512,
	}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := db.valueLogRewriteOnlineOnceWithOwner(ctx, opts, false, nil); err != nil {
			b.Fatalf("valueLogRewriteOnlineOnceWithOwner: %v", err)
		}
	}
}

func BenchmarkValueLogRewriteOnline_ColumnarPrefixOuterLeaves_KeyScratch(b *testing.B) {
	// Interleave 1 seg1 pointer every 32 keys across 4096 keys so every grouped
	// outer leaf frame references seg1 and scanLeafNode decodes and scans 100%
	// of outer leaves, while only 128 records need to be copied per rewrite.
	const (
		totalKeys  = 4096
		seg1Stride = 32
	)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		dir, err := os.MkdirTemp("", "treedb-vlog-rewrite-outer-bench-*")
		if err != nil {
			b.Fatalf("MkdirTemp: %v", err)
		}
		db, err := Open(Options{
			Dir:                        dir,
			Durability:                 DurabilityWALOffRelaxed,
			DisableBackgroundPrune:     true,
			LeafPrefixCompression:      true,
			IndexColumnarLeaves:        true,
			IndexPackedValuePtr:        true,
			IndexOuterLeavesInValueLog: true,
			ValueLog: ValueLogOptions{
				ForcePointers: true,
			},
		})
		if err != nil {
			_ = os.RemoveAll(dir)
			b.Fatalf("Open: %v", err)
		}
		leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
		leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 1)
		db.SetLeafPageLog(leafLog)

		seg1Count := totalKeys / seg1Stride
		ptrs1 := appendPointersInNewSegmentBench(b, dir, 0, 1, 1_000_000, seg1Count*2, func(j int) []byte {
			return bytes.Repeat([]byte{byte((j % 251) + 1)}, 128)
		})
		ptrs2 := appendPointersInNewSegmentBench(b, dir, 0, 2, 2_000_000, totalKeys, func(j int) []byte {
			return bytes.Repeat([]byte{byte(((j + 13) % 251) + 1)}, 128)
		})

		bt, ok := db.NewBatch().(*Batch)
		if !ok {
			db.SetLeafPageLog(nil)
			_ = leafLog.Close()
			_ = db.Close()
			_ = os.RemoveAll(dir)
			b.Fatalf("NewBatch type assertion failed")
		}
		for kIdx := 0; kIdx < totalKeys; kIdx++ {
			k := fmt.Sprintf("tenant/alpha/namespace/shard-%03d/record-key-%06d", kIdx/32, kIdx)
			ptr := ptrs2[kIdx]
			if kIdx%seg1Stride == 0 {
				ptr = ptrs1[(kIdx/seg1Stride)*2]
			}
			if err := bt.SetPointer([]byte(k), ptr); err != nil {
				_ = bt.Close()
				db.SetLeafPageLog(nil)
				_ = leafLog.Close()
				_ = db.Close()
				_ = os.RemoveAll(dir)
				b.Fatalf("SetPointer: %v", err)
			}
		}
		if err := bt.Write(); err != nil {
			_ = bt.Close()
			db.SetLeafPageLog(nil)
			_ = leafLog.Close()
			_ = db.Close()
			_ = os.RemoveAll(dir)
			b.Fatalf("Write: %v", err)
		}
		_ = bt.Close()
		if err := db.RefreshValueLogSet(); err != nil {
			db.SetLeafPageLog(nil)
			_ = leafLog.Close()
			_ = db.Close()
			_ = os.RemoveAll(dir)
			b.Fatalf("RefreshValueLogSet: %v", err)
		}
		sourceIDs := []uint32{ptrs1[0].FileID}
		b.StartTimer()

		stats, err := db.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
			SourceFileIDs: sourceIDs,
			BatchSize:     512,
		})
		b.StopTimer()
		db.SetLeafPageLog(nil)
		_ = leafLog.Close()
		_ = db.Close()
		_ = os.RemoveAll(dir)
		if err != nil {
			b.Fatalf("ValueLogRewriteOnline: %v", err)
		}
		if stats.ValueRecordsCopied != seg1Count {
			b.Fatalf("ValueRecordsCopied=%d want %d", stats.ValueRecordsCopied, seg1Count)
		}
	}
}
