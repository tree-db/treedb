package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/engine/page"
	"treedb.dev/internal/valuelog"
)

type fastPlanFixture struct {
	dir           string
	opts          Options
	liveVLogID    uint32
	deadVLogID    uint32
	totalLiveKeys int
}

func fastPlanOpenBloatedOuterLeafFixture(t *testing.T, encrypted bool) fastPlanFixture {
	t.Helper()

	dir := t.TempDir()
	opts := Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1,
			ForcePointers:    true,
			ReadIntegrity:    IntegrityVerify,
		},
	}
	if encrypted {
		opts.EncryptionKeyRing = newTestEncryptionKeyRing(t, 1, 0x5c)
	}

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	vlogDir := ValueLogDirPath(dir)
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		closeNoErr(t, db)
		t.Fatalf("MkdirAll(vlogDir): %v", err)
	}

	// Segment 1 (dead/unreferenced after deletes) and Segment 2 (live).
	deadVLogID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		closeNoErr(t, db)
		t.Fatalf("EncodeFileID dead: %v", err)
	}
	liveVLogID, err := valuelog.EncodeFileID(0, 2)
	if err != nil {
		closeNoErr(t, db)
		t.Fatalf("EncodeFileID live: %v", err)
	}

	// Write enough keys with 320-byte distinct-prefix keys so the B-tree spans
	// >150 internal index.db pages (even with outer leaves in leaf_vlog), then
	// delete ~85% of them across commits so index.db builds genuine
	// FreelistFreeCount + FreelistRetiredCount bloat (>= 64 pages and >= 25% of
	// TotalPages) while keeping live outer leaves in leaf_vlog and live
	// pointers into value_vlog.
	const (
		totalKeys = 24000
		keepKeys  = 1000
	)
	appendSegment := func(fileID uint32, ridBase uint64, count int, tag byte) []page.ValuePtr {
		w, err := valuelog.NewWriter(valuelog.SegmentPath(vlogDir, fileID), fileID)
		if err != nil {
			closeNoErr(t, db)
			t.Fatalf("valuelog.NewWriter(%d): %v", fileID, err)
		}
		w.SetCipher(db.frameCipher)
		ptrs := make([]page.ValuePtr, count)
		for i := 0; i < count; i++ {
			val := bytes.Repeat([]byte{byte(tag + byte(i%17))}, 128)
			ptr, err := w.Append(0, nil, ridBase+uint64(i), val)
			if err != nil {
				closeNoErr(t, w)
				closeNoErr(t, db)
				t.Fatalf("vw.Append(%d): %v", i, err)
			}
			ptrs[i] = ptr
		}
		closeNoErr(t, w)
		return ptrs
	}

	deadPtrs := appendSegment(deadVLogID, 1, totalKeys-keepKeys, 'a')
	livePtrs := appendSegment(liveVLogID, 100_000, keepKeys, 'A')
	if err := db.RefreshValueLogSet(); err != nil {
		closeNoErr(t, db)
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 1)
	leafLog.cipher = db.frameCipher
	leafLog.blockCompression = true
	db.SetLeafPageLog(leafLog)

	fastPlanKey := func(i int) []byte {
		key := make([]byte, 320)
		copy(key, fmt.Sprintf("fp-%08d-", i))
		for j := 12; j < len(key); j++ {
			key[j] = byte('a' + ((i*31 + j*17) % 26))
		}
		return key
	}

	// Populate keys across multiple batches so internal pages grow and split.
	const batchSize = 2000
	for start := 0; start < totalKeys; start += batchSize {
		end := start + batchSize
		if end > totalKeys {
			end = totalKeys
		}
		b := db.NewBatch().(*Batch)
		for i := start; i < end; i++ {
			var ptr page.ValuePtr
			if i < keepKeys {
				ptr = livePtrs[i]
			} else {
				ptr = deadPtrs[i-keepKeys]
			}
			if err := b.SetPointer(fastPlanKey(i), ptr); err != nil {
				closeNoErr(t, b)
				db.SetLeafPageLog(nil)
				closeNoErr(t, leafLog)
				closeNoErr(t, db)
				t.Fatalf("SetPointer(%d): %v", i, err)
			}
		}
		if err := b.WriteSync(); err != nil {
			closeNoErr(t, b)
			db.SetLeafPageLog(nil)
			closeNoErr(t, leafLog)
			closeNoErr(t, db)
			t.Fatalf("WriteSync populate: %v", err)
		}
		closeNoErr(t, b)
	}

	// Rotate leaf_vlog so generation 1 is sealed and generation 2 becomes active.
	if err := leafLog.rotateLeaf(); err != nil {
		db.SetLeafPageLog(nil)
		closeNoErr(t, leafLog)
		closeNoErr(t, db)
		t.Fatalf("rotateLeaf: %v", err)
	}

	// Delete the dead keys in a single batch so dead internal pages are retired
	// together rather than immediately reused across small incremental delete
	// waves, creating clear FreelistFreeCount + FreelistRetiredCount bloat.
	{
		b := db.NewBatch().(*Batch)
		for i := keepKeys; i < totalKeys; i++ {
			if err := b.Delete(fastPlanKey(i)); err != nil {
				closeNoErr(t, b)
				db.SetLeafPageLog(nil)
				closeNoErr(t, leafLog)
				closeNoErr(t, db)
				t.Fatalf("Delete(%d): %v", i, err)
			}
		}
		if err := b.WriteSync(); err != nil {
			closeNoErr(t, b)
			db.SetLeafPageLog(nil)
			closeNoErr(t, leafLog)
			closeNoErr(t, db)
			t.Fatalf("WriteSync delete: %v", err)
		}
		closeNoErr(t, b)
	}

	// Write two small settle commits so the 2-slot ring advances past the delete
	// commit and promotes its retired internal pages into allocatable FreeCount,
	// matching IndexVacuumTriggerReportContext / allocator.Counters().
	for settle := 0; settle < 2; settle++ {
		b := db.NewBatch().(*Batch)
		if err := b.SetPointer(fastPlanKey(settle), livePtrs[settle]); err != nil {
			closeNoErr(t, b)
			db.SetLeafPageLog(nil)
			closeNoErr(t, leafLog)
			closeNoErr(t, db)
			t.Fatalf("SetPointer settle %d: %v", settle, err)
		}
		if err := b.WriteSync(); err != nil {
			closeNoErr(t, b)
			db.SetLeafPageLog(nil)
			closeNoErr(t, leafLog)
			closeNoErr(t, db)
			t.Fatalf("WriteSync settle %d: %v", settle, err)
		}
		closeNoErr(t, b)
	}

	db.SetLeafPageLog(nil)
	closeNoErr(t, leafLog)

	// Confirm the fixture actually produced allocatable index.db freelist bloat
	// (strictly FreelistFreeCount, matching execution's ReclaimablePages()).
	db.durablePublishMu.Lock()
	rec := db.durableRoot.record
	db.durablePublishMu.Unlock()
	if rec.FreelistFreeCount < compactStorageIndexFreelistReclaimablePages ||
		compactStorageRatioPPMUint64(rec.FreelistFreeCount, rec.TotalPages) < compactStorageIndexFreelistReclaimablePPM {
		closeNoErr(t, db)
		t.Fatalf("fixture did not create sufficient allocatable index freelist bloat: total=%d free=%d retired=%d",
			rec.TotalPages, rec.FreelistFreeCount, rec.FreelistRetiredCount)
	}

	closeNoErr(t, db)
	return fastPlanFixture{
		dir:           dir,
		opts:          opts,
		liveVLogID:    liveVLogID,
		deadVLogID:    deadVLogID,
		totalLiveKeys: keepKeys,
	}
}

func fastPlanMmapReadTotal(db *DB) (hits uint64, fallbacks uint64) {
	if db == nil || db.valueLogManager == nil {
		return 0, 0
	}
	h, _, _, _, fb := db.valueLogManager.MmapReadStats()
	return h, fb
}

func TestCompactStorageFastPlan_IndexBloatZeroOuterLeafReads(t *testing.T) {
	for _, tc := range []struct {
		name      string
		encrypted bool
	}{
		{name: "plaintext", encrypted: false},
		{name: "encrypted_aead", encrypted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := fastPlanOpenBloatedOuterLeafFixture(t, tc.encrypted)

			// Reopen with completely cold caches so any outer-leaf scan would
			// necessarily hit leaf_vlog via ReadAt / mmap.
			reopened, err := Open(fx.opts)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer closeNoErr(t, reopened)
			if err := reopened.RefreshValueLogSet(); err != nil {
				t.Fatalf("RefreshValueLogSet: %v", err)
			}
			// Invalidate tracker to prove O(1) index-bloat detection works even
			// when valueLogRefTracker is cold and ordinary value_vlog exists.
			reopened.valueLogRefTracker.invalidate()

			var sharedCalls, reachCalls, fragCalls atomic.Uint64
			unregShared := registerCompactStorageSharedAuditScanHook(func(compactStorageAuditCounters) {
				sharedCalls.Add(1)
			})
			unregReach := setMaintenanceReachabilityScanHookForTesting(func(maintenanceReachabilityResult) {
				reachCalls.Add(1)
			})
			unregFrag := SetFragmentationProbeHookForTest(func(FragmentationProbeEvent) {
				fragCalls.Add(1)
			})
			t.Cleanup(func() {
				unregFrag()
				unregReach()
				unregShared()
			})

			assertZeroReadMetadataPlan := func(label string, opts CompactStorageOptions) CompactStorageStats {
				t.Helper()
				sharedBefore := sharedCalls.Load()
				reachBefore := reachCalls.Load()
				fragBefore := fragCalls.Load()
				hitsBefore, fbBefore := fastPlanMmapReadTotal(reopened)

				plan, err := reopened.CompactStoragePlan(context.Background(), opts)
				if err != nil {
					t.Fatalf("%s CompactStoragePlan: %v", label, err)
				}
				hitsAfter, fbAfter := fastPlanMmapReadTotal(reopened)

				if !plan.Audit.MetadataFastPath {
					t.Fatalf("%s: expected MetadataFastPath=true, audit=%+v", label, plan.Audit)
				}
				if plan.Audit.OuterLeafReads != 0 {
					t.Fatalf("%s: OuterLeafReads=%d want 0", label, plan.Audit.OuterLeafReads)
				}
				if plan.Audit.SharedScans != 0 || plan.Audit.PagesVisited != 0 || plan.Audit.PhysicalBytesRead != 0 {
					t.Fatalf("%s: expected zero scan work on O(1) metadata fast path, audit=%+v", label, plan.Audit)
				}
				if got := sharedCalls.Load() - sharedBefore; got != 0 {
					t.Fatalf("%s: shared audit scans=%d want 0", label, got)
				}
				if got := reachCalls.Load() - reachBefore; got != 0 {
					t.Fatalf("%s: maintenanceReachabilityScan calls=%d want 0", label, got)
				}
				if got := fragCalls.Load() - fragBefore; got != 0 {
					t.Fatalf("%s: fragmentation tree walk calls=%d want 0", label, got)
				}
				if hitsAfter != hitsBefore || fbAfter != fbBefore {
					t.Fatalf("%s: unexpected leaf_vlog/value_vlog reads: deltaHits=%d deltaFallbacks=%d want 0/0",
						label, hitsAfter-hitsBefore, fbAfter-fbBefore)
				}
				if !plan.RemainingDebt.IndexVacuumRequired {
					t.Fatalf("%s: expected IndexVacuumRequired=true, debt=%+v", label, plan.RemainingDebt)
				}
				if plan.RemainingDebt.IndexVacuumReason != "freelist" {
					t.Fatalf("%s: IndexVacuumReason=%q want %q (debt=%+v)", label, plan.RemainingDebt.IndexVacuumReason, "freelist", plan.RemainingDebt)
				}
				if plan.RemainingDebt.IndexVacuumFreelistReclaimablePages < compactStorageIndexFreelistReclaimablePages {
					t.Fatalf("%s: FreelistReclaimablePages=%d want >= %d", label, plan.RemainingDebt.IndexVacuumFreelistReclaimablePages, compactStorageIndexFreelistReclaimablePages)
				}
				if plan.RemainingDebt.IndexVacuumFreelistReclaimableRatioPPM < compactStorageIndexFreelistReclaimablePPM {
					t.Fatalf("%s: FreelistReclaimableRatioPPM=%d want >= %d", label, plan.RemainingDebt.IndexVacuumFreelistReclaimableRatioPPM, compactStorageIndexFreelistReclaimablePPM)
				}
				if plan.FullyCompacted {
					t.Fatalf("%s: expected FullyCompacted=false when index.db has freelist bloat", label)
				}
				return plan
			}

			// 1. Explicit MetadataOnly mode: zero outer-leaf reads.
			assertZeroReadMetadataPlan("metadata_only_cold", CompactStorageOptions{
				Mode:         CompactStorageFull,
				MetadataOnly: true,
			})

			// 2a. Small DB (< 64 MiB total & < 32 MiB index reclaimable):
			// AllowStaleAuditSnapshot must NOT auto-short-circuit so small-DB
			// callers never have leaf_vlog / value_vlog debt masked by tiny
			// index freelist bloat.
			smallAutoPlan, err := reopened.CompactStoragePlan(context.Background(), CompactStorageOptions{
				Mode:                    CompactStorageDefault,
				AllowStaleAuditSnapshot: true,
			})
			if err != nil {
				t.Fatalf("small AllowStaleAuditSnapshot plan: %v", err)
			}
			if smallAutoPlan.Audit.MetadataFastPath {
				t.Fatalf("small DB AllowStaleAuditSnapshot should run full audit instead of masking leaf/vlog debt: %+v", smallAutoPlan.Audit)
			}
			if smallAutoPlan.Audit.SharedScans != 1 {
				t.Fatalf("small DB AllowStaleAuditSnapshot SharedScans=%d want 1", smallAutoPlan.Audit.SharedScans)
			}

			// 2b. Large DB (>= threshold): automatic O(1) short-circuit via
			// AllowStaleAuditSnapshot (as used by bgStorageMaintainWorker):
			// zero outer-leaf reads on platforms where online index vacuum is
			// supported. On Windows, index-vacuum is Unsupported so
			// AllowStaleAuditSnapshot falls back to the full reachability audit
			// rather than hiding other debt.
			prevThresholdFn := compactStorageAutoMetadataFastPathThresholdFn.Swap(&zeroAutoFastPathThresholds)
			t.Cleanup(func() { compactStorageAutoMetadataFastPathThresholdFn.Store(prevThresholdFn) })

			if runtime.GOOS != "windows" {
				autoPlan := assertZeroReadMetadataPlan("allow_stale_auto_short_circuit", CompactStorageOptions{
					Mode:                    CompactStorageDefault,
					AllowStaleAuditSnapshot: true,
				})
				// Verify automatic short-circuit skips per-segment ValueLogGC
				// iteration (strictly O(1) in both pages and segments).
				if autoPlan.ValueLogGC.SegmentsTotal != 0 {
					t.Fatalf("allow_stale_auto_short_circuit should skip per-segment ValueLogGC enrichment, got %+v", autoPlan.ValueLogGC)
				}
			} else {
				// Step 2a already ran a full audit and seeded the ledgers;
				// invalidate them here (matching step 3 below) so we verify
				// the cold fallback executes a full reachability audit rather
				// than hitting ledger reuse (SharedScans=0, StructuralReuseHits=1).
				if l := reopened.existingLeafGenerationLedger(); l != nil {
					l.invalidate()
				}
				if l := reopened.existingValueLogSegmentLedger(); l != nil {
					l.invalidate()
				}
				winPlan, err := reopened.CompactStoragePlan(context.Background(), CompactStorageOptions{
					Mode:                    CompactStorageDefault,
					AllowStaleAuditSnapshot: true,
				})
				if err != nil {
					t.Fatalf("windows AllowStaleAuditSnapshot plan: %v", err)
				}
				if winPlan.Audit.MetadataFastPath {
					t.Fatalf("windows AllowStaleAuditSnapshot should not short-circuit when index-vacuum is unsupported: %+v", winPlan.Audit)
				}
				if winPlan.Audit.SharedScans != 1 {
					t.Fatalf("windows AllowStaleAuditSnapshot SharedScans=%d want 1", winPlan.Audit.SharedScans)
				}
			}
			compactStorageAutoMetadataFastPathThresholdFn.Store(prevThresholdFn)

			// 3. Exact-parity full audit mode (default options) still performs
			// the full shared reachability walk when ledgers are cold and
			// computes ValueLogGC & LeafGenerationPlan unchanged.
			if l := reopened.existingLeafGenerationLedger(); l != nil {
				l.invalidate()
			}
			if l := reopened.existingValueLogSegmentLedger(); l != nil {
				l.invalidate()
			}
			fullPlan, err := reopened.CompactStoragePlan(context.Background(), CompactStorageOptions{
				Mode: CompactStorageFull,
			})
			if err != nil {
				t.Fatalf("full CompactStoragePlan: %v", err)
			}
			if fullPlan.Audit.MetadataFastPath {
				t.Fatalf("full audit unexpectedly set MetadataFastPath=true: %+v", fullPlan.Audit)
			}
			if fullPlan.Audit.SharedScans != 1 {
				t.Fatalf("full audit SharedScans=%d want 1", fullPlan.Audit.SharedScans)
			}
			if fullPlan.Audit.OuterLeafReads == 0 {
				t.Fatalf("expected full audit to read outer leaves in leaf_vlog, got OuterLeafReads=0 (audit=%+v)", fullPlan.Audit)
			}
			if fullPlan.ValueLogGC.SegmentsTotal < 2 || fullPlan.ValueLogGC.SegmentsEligible < 1 {
				t.Fatalf("full audit did not compute exact ValueLogGC stats: %+v", fullPlan.ValueLogGC)
			}
			if fullPlan.ValueLogRewritePlan.BytesLive <= 0 {
				t.Fatalf("full audit did not compute ValueLogRewritePlan live bytes: %+v", fullPlan.ValueLogRewritePlan)
			}
			if len(fullPlan.LeafGenerationPlan.Generations) < 2 {
				t.Fatalf("full audit did not compute LeafGenerationPlan generations: %+v", fullPlan.LeafGenerationPlan)
			}

			// 4. After full audit warmed valueLogRefTracker and
			// leafGenerationLiveStatsCache, MetadataOnly mode still executes
			// with zero outer-leaf reads AND reuses the exact cached ValueLogGC
			// and LeafGenerationPlan debt in O(1).
			warmMeta := assertZeroReadMetadataPlan("metadata_only_warm", CompactStorageOptions{
				Mode:         CompactStorageFull,
				MetadataOnly: true,
			})
			if warmMeta.ValueLogGC.SegmentsEligible != fullPlan.ValueLogGC.SegmentsEligible ||
				warmMeta.ValueLogGC.BytesEligible != fullPlan.ValueLogGC.BytesEligible {
				t.Fatalf("warm MetadataOnly ValueLogGC mismatch: meta=%+v full=%+v", warmMeta.ValueLogGC, fullPlan.ValueLogGC)
			}
			if warmMeta.LeafGenerationPlan.CandidateBytesDead != fullPlan.LeafGenerationPlan.CandidateBytesDead ||
				warmMeta.LeafGenerationGC.GenerationsEligible != fullPlan.LeafGenerationGC.GenerationsEligible {
				t.Fatalf("warm MetadataOnly leaf stats mismatch: metaPlan=%+v fullPlan=%+v metaGC=%+v fullGC=%+v",
					warmMeta.LeafGenerationPlan, fullPlan.LeafGenerationPlan, warmMeta.LeafGenerationGC, fullPlan.LeafGenerationGC)
			}
		})
	}
}

func TestCompactStorageFastPlan_MetadataOnlyCleanDBAndReadOnly(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1,
			ForcePointers:    true,
			ReadIntegrity:    IntegrityVerify,
		},
		EncryptionKeyRing: newTestEncryptionKeyRing(t, 1, 0x7a),
	}

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	vlogDir := ValueLogDirPath(dir)
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		closeNoErr(t, db)
		t.Fatalf("MkdirAll: %v", err)
	}
	vlogID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		closeNoErr(t, db)
		t.Fatalf("EncodeFileID: %v", err)
	}
	vw, err := valuelog.NewWriter(valuelog.SegmentPath(vlogDir, vlogID), vlogID)
	if err != nil {
		closeNoErr(t, db)
		t.Fatalf("NewWriter: %v", err)
	}
	vw.SetCipher(db.frameCipher)
	ptrs := make([]page.ValuePtr, 200)
	for i := range ptrs {
		ptr, err := vw.Append(0, nil, uint64(i+1), bytes.Repeat([]byte("clean-val"), 16))
		if err != nil {
			closeNoErr(t, vw)
			closeNoErr(t, db)
			t.Fatalf("Append: %v", err)
		}
		ptrs[i] = ptr
	}
	closeNoErr(t, vw)
	if err := db.RefreshValueLogSet(); err != nil {
		closeNoErr(t, db)
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 1)
	leafLog.cipher = db.frameCipher
	leafLog.blockCompression = true
	db.SetLeafPageLog(leafLog)

	b := db.NewBatch().(*Batch)
	for i, ptr := range ptrs {
		if err := b.SetPointer([]byte(fmt.Sprintf("clean-%06d", i)), ptr); err != nil {
			closeNoErr(t, b)
			db.SetLeafPageLog(nil)
			closeNoErr(t, leafLog)
			closeNoErr(t, db)
			t.Fatalf("SetPointer: %v", err)
		}
	}
	if err := b.WriteSync(); err != nil {
		closeNoErr(t, b)
		db.SetLeafPageLog(nil)
		closeNoErr(t, leafLog)
		closeNoErr(t, db)
		t.Fatalf("WriteSync: %v", err)
	}
	closeNoErr(t, b)
	db.SetLeafPageLog(nil)
	closeNoErr(t, leafLog)
	closeNoErr(t, db)

	// Reopen cold: on a clean index, explicit MetadataOnly skips outer-leaf
	// reads, while AllowStaleAuditSnapshot (without MetadataOnly) falls through
	// to the full reachability audit because index.db has no freelist bloat.
	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer closeNoErr(t, reopened)
	if err := reopened.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	hitsBefore, fbBefore := fastPlanMmapReadTotal(reopened)
	metaPlan, err := reopened.CompactStoragePlan(context.Background(), CompactStorageOptions{
		MetadataOnly: true,
	})
	if err != nil {
		t.Fatalf("MetadataOnly plan: %v", err)
	}
	hitsAfter, fbAfter := fastPlanMmapReadTotal(reopened)
	if !metaPlan.Audit.MetadataFastPath || metaPlan.Audit.OuterLeafReads != 0 || metaPlan.Audit.SharedScans != 0 {
		t.Fatalf("expected O(1) metadata fast path on clean DB, audit=%+v", metaPlan.Audit)
	}
	if hitsAfter != hitsBefore || fbAfter != fbBefore {
		t.Fatalf("unexpected vlog reads on clean MetadataOnly: deltaHits=%d deltaFallbacks=%d", hitsAfter-hitsBefore, fbAfter-fbBefore)
	}
	if metaPlan.RemainingDebt.IndexVacuumRequired {
		t.Fatalf("unexpected IndexVacuumRequired on clean DB: %+v", metaPlan.RemainingDebt)
	}
	if metaPlan.FullyCompacted || metaPlan.PolicyFullyCompacted || metaPlan.ByteMinimized {
		t.Fatalf("MetadataOnly plan must keep completion flags conservatively false when categories are unmeasured: full=%v policy=%v byteMin=%v",
			metaPlan.FullyCompacted, metaPlan.PolicyFullyCompacted, metaPlan.ByteMinimized)
	}

	// Verify exhaustive MetadataOnly on a partially-live value_vlog segment with
	// cold caches also keeps FullyCompacted / PolicyFullyCompacted / ByteMinimized
	// conservatively false, while an exhaustive full audit detects rewrite debt.
	t.Run("partially_live_vlog_cold_cache_conservative_flags", func(t *testing.T) {
		pdir := t.TempDir()
		popts := opts
		popts.Dir = pdir
		pdb, err := Open(popts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		pvlogDir := ValueLogDirPath(pdir)
		if err := os.MkdirAll(pvlogDir, 0o755); err != nil {
			closeNoErr(t, pdb)
			t.Fatalf("MkdirAll: %v", err)
		}
		seg1ID, err := valuelog.EncodeFileID(0, 1)
		if err != nil {
			closeNoErr(t, pdb)
			t.Fatalf("EncodeFileID seg1: %v", err)
		}
		seg2ID, err := valuelog.EncodeFileID(0, 2)
		if err != nil {
			closeNoErr(t, pdb)
			t.Fatalf("EncodeFileID seg2: %v", err)
		}
		appendSeg := func(fileID uint32, ridBase uint64, count int) []page.ValuePtr {
			w, err := valuelog.NewWriter(valuelog.SegmentPath(pvlogDir, fileID), fileID)
			if err != nil {
				closeNoErr(t, pdb)
				t.Fatalf("NewWriter(%d): %v", fileID, err)
			}
			w.SetCipher(pdb.frameCipher)
			out := make([]page.ValuePtr, count)
			for i := 0; i < count; i++ {
				p, err := w.Append(0, nil, ridBase+uint64(i), bytes.Repeat([]byte{byte('p' + i%10)}, 256))
				if err != nil {
					closeNoErr(t, w)
					closeNoErr(t, pdb)
					t.Fatalf("Append: %v", err)
				}
				out[i] = p
			}
			closeNoErr(t, w)
			return out
		}
		seg1Ptrs := appendSeg(seg1ID, 1, 20)
		seg2Ptrs := appendSeg(seg2ID, 1000, 4)
		if err := pdb.RefreshValueLogSet(); err != nil {
			closeNoErr(t, pdb)
			t.Fatalf("RefreshValueLogSet: %v", err)
		}
		pleafLog := newRewriteWriter(ValueLogDirPath(pdir), 0, 0, 64<<20)
		pleafLog.ConfigureLeafLog(LeafLogDirPath(pdir), rewriteLeafLogLaneID, 1)
		pleafLog.cipher = pdb.frameCipher
		pleafLog.blockCompression = true
		pdb.SetLeafPageLog(pleafLog)

		// Reference only 2 of 20 records in seg1 (90% stale, partially live) and
		// all records in active seg2 so seg1 is eligible for rewrite while
		// index.db has no freelist vacuum debt.
		pb := pdb.NewBatch().(*Batch)
		for i := 0; i < 2; i++ {
			if err := pb.SetPointer([]byte(fmt.Sprintf("live-seg1-%02d", i)), seg1Ptrs[i]); err != nil {
				closeNoErr(t, pb)
				pdb.SetLeafPageLog(nil)
				closeNoErr(t, pleafLog)
				closeNoErr(t, pdb)
				t.Fatalf("SetPointer seg1: %v", err)
			}
		}
		for i, p := range seg2Ptrs {
			if err := pb.SetPointer([]byte(fmt.Sprintf("live-seg2-%02d", i)), p); err != nil {
				closeNoErr(t, pb)
				pdb.SetLeafPageLog(nil)
				closeNoErr(t, pleafLog)
				closeNoErr(t, pdb)
				t.Fatalf("SetPointer seg2: %v", err)
			}
		}
		if err := pb.WriteSync(); err != nil {
			closeNoErr(t, pb)
			pdb.SetLeafPageLog(nil)
			closeNoErr(t, pleafLog)
			closeNoErr(t, pdb)
			t.Fatalf("WriteSync: %v", err)
		}
		closeNoErr(t, pb)
		pdb.SetLeafPageLog(nil)
		closeNoErr(t, pleafLog)
		closeNoErr(t, pdb)

		cold, err := Open(popts)
		if err != nil {
			t.Fatalf("reopen cold: %v", err)
		}
		defer closeNoErr(t, cold)
		if err := cold.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet cold: %v", err)
		}
		cold.valueLogRefTracker.invalidate()
		cold.clearLeafGenerationReachabilityCaches()

		for _, mode := range []CompactStorageMode{CompactStorageFull, CompactStorageExhaustive} {
			coldHitsBefore, coldFBBefore := fastPlanMmapReadTotal(cold)
			mplan, err := cold.CompactStoragePlan(context.Background(), CompactStorageOptions{
				Mode:         mode,
				MetadataOnly: true,
			})
			if err != nil {
				t.Fatalf("MetadataOnly(%s): %v", mode, err)
			}
			coldHitsAfter, coldFBAfter := fastPlanMmapReadTotal(cold)
			if !mplan.Audit.MetadataFastPath || mplan.Audit.OuterLeafReads != 0 || mplan.Audit.SharedScans != 0 {
				t.Fatalf("MetadataOnly(%s) unexpected audit: %+v", mode, mplan.Audit)
			}
			if coldHitsAfter != coldHitsBefore || coldFBAfter != coldFBBefore {
				t.Fatalf("MetadataOnly(%s) issued vlog reads: deltaHits=%d deltaFallbacks=%d",
					mode, coldHitsAfter-coldHitsBefore, coldFBAfter-coldFBBefore)
			}
			if mplan.FullyCompacted || mplan.PolicyFullyCompacted || mplan.ByteMinimized {
				t.Fatalf("MetadataOnly(%s) falsely reported compacted on partially-live value_vlog: full=%v policy=%v byteMin=%v debt=%+v",
					mode, mplan.FullyCompacted, mplan.PolicyFullyCompacted, mplan.ByteMinimized, mplan.RemainingDebt)
			}
		}

		fullExh, err := cold.CompactStoragePlan(context.Background(), CompactStorageOptions{
			Mode: CompactStorageExhaustive,
		})
		if err != nil {
			t.Fatalf("full exhaustive plan: %v", err)
		}
		if fullExh.ValueLogRewritePlan.SegmentsSelected == 0 {
			t.Fatalf("expected full exhaustive plan to select partially-live seg1 for rewrite: %+v", fullExh.ValueLogRewritePlan)
		}
		if fullExh.FullyCompacted || fullExh.PolicyFullyCompacted || fullExh.ByteMinimized {
			t.Fatalf("expected full exhaustive plan to report not compacted: full=%v policy=%v byteMin=%v",
				fullExh.FullyCompacted, fullExh.PolicyFullyCompacted, fullExh.ByteMinimized)
		}
	})

	stalePlan, err := reopened.CompactStoragePlan(context.Background(), CompactStorageOptions{
		AllowStaleAuditSnapshot: true,
	})
	if err != nil {
		t.Fatalf("AllowStaleAuditSnapshot plan on clean DB: %v", err)
	}
	if stalePlan.Audit.MetadataFastPath {
		t.Fatalf("clean index must not short-circuit AllowStaleAuditSnapshot without MetadataOnly: %+v", stalePlan.Audit)
	}
	if stalePlan.Audit.SharedScans != 1 || stalePlan.Audit.OuterLeafReads == 0 {
		t.Fatalf("expected full audit on clean index with AllowStaleAuditSnapshot, audit=%+v", stalePlan.Audit)
	}

	// Read-only open on a bloated fixture (idx.allocator == nil) must still
	// detect FreelistFreeCount + FreelistRetiredCount from DurableRootRecordV1.
	bloated := fastPlanOpenBloatedOuterLeafFixture(t, true)
	roOpts := bloated.opts
	roOpts.ReadOnly = true
	ro, err := Open(roOpts)
	if err != nil {
		t.Fatalf("Open(ReadOnly): %v", err)
	}
	defer closeNoErr(t, ro)

	roHitsBefore, roFBBefore := fastPlanMmapReadTotal(ro)
	roPlan, err := ro.CompactStoragePlan(context.Background(), CompactStorageOptions{
		MetadataOnly: true,
	})
	if err != nil {
		t.Fatalf("ReadOnly MetadataOnly CompactStoragePlan: %v", err)
	}
	roHitsAfter, roFBAfter := fastPlanMmapReadTotal(ro)
	if !roPlan.Audit.MetadataFastPath || roPlan.Audit.OuterLeafReads != 0 || roPlan.Audit.SharedScans != 0 {
		t.Fatalf("ReadOnly MetadataOnly audit=%+v want fast path with 0 outer-leaf reads", roPlan.Audit)
	}
	if roHitsAfter != roHitsBefore || roFBAfter != roFBBefore {
		t.Fatalf("ReadOnly MetadataOnly issued unexpected vlog reads: deltaHits=%d deltaFallbacks=%d",
			roHitsAfter-roHitsBefore, roFBAfter-roFBBefore)
	}
	if !roPlan.RemainingDebt.IndexVacuumRequired || roPlan.RemainingDebt.IndexVacuumReason != "freelist" {
		t.Fatalf("ReadOnly MetadataOnly missed DurableRootRecordV1 freelist bloat: %+v", roPlan.RemainingDebt)
	}
}

func TestCompactStorageFastPlan_RetiredOnlyDoesNotTriggerIndexVacuum(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, db)

	// Durable root metadata with FreelistFreeCount == 0 and high
	// FreelistRetiredCount must NOT trigger index-vacuum debt, matching
	// execution's IndexVacuumTriggerReportContext / allocator.Counters()
	// (which only counts allocatable FreeCount, not still-pinned RetiredCount).
	db.durablePublishMu.Lock()
	orig := db.durableRoot.record
	db.durableRoot.record.TotalPages = 1000
	db.durableRoot.record.Freelist.HeaderPageID = 2
	db.durableRoot.record.FreelistFreeCount = 0
	db.durableRoot.record.FreelistRetiredCount = 800
	db.durablePublishMu.Unlock()
	t.Cleanup(func() {
		db.durablePublishMu.Lock()
		db.durableRoot.record = orig
		db.durablePublishMu.Unlock()
	})

	metaRetiredOnly, err := db.CompactStoragePlan(context.Background(), CompactStorageOptions{
		Mode:         CompactStorageFull,
		MetadataOnly: true,
	})
	if err != nil {
		t.Fatalf("MetadataOnly retired-only plan: %v", err)
	}
	if !metaRetiredOnly.Audit.MetadataFastPath || metaRetiredOnly.Audit.SharedScans != 0 || metaRetiredOnly.Audit.OuterLeafReads != 0 {
		t.Fatalf("expected O(1) metadata fast path, audit=%+v", metaRetiredOnly.Audit)
	}
	if metaRetiredOnly.RemainingDebt.IndexVacuumRequired {
		t.Fatalf("retired-only pages must not trigger IndexVacuumRequired (planner/executor parity), debt=%+v", metaRetiredOnly.RemainingDebt)
	}
	if metaRetiredOnly.RemainingDebt.IndexVacuumFreelistReclaimablePages != 0 {
		t.Fatalf("FreelistReclaimablePages=%d want 0 for retired-only pages", metaRetiredOnly.RemainingDebt.IndexVacuumFreelistReclaimablePages)
	}

	autoRetiredOnly, err := db.CompactStoragePlan(context.Background(), CompactStorageOptions{
		Mode:                    CompactStorageFull,
		AllowStaleAuditSnapshot: true,
	})
	if err != nil {
		t.Fatalf("AllowStaleAuditSnapshot retired-only plan: %v", err)
	}
	if autoRetiredOnly.Audit.MetadataFastPath {
		t.Fatalf("retired-only pages must not auto-short-circuit AllowStaleAuditSnapshot, audit=%+v", autoRetiredOnly.Audit)
	}

	// Once those pages are allocatable in FreelistFreeCount, MetadataOnly
	// detects freelist debt on every platform, and AllowStaleAuditSnapshot
	// auto-short-circuits on non-Windows (falling back cleanly on Windows).
	db.durablePublishMu.Lock()
	db.durableRoot.record.FreelistFreeCount = 800
	db.durableRoot.record.FreelistRetiredCount = 0
	db.durablePublishMu.Unlock()

	metaFree, err := db.CompactStoragePlan(context.Background(), CompactStorageOptions{
		Mode:         CompactStorageFull,
		MetadataOnly: true,
	})
	if err != nil {
		t.Fatalf("MetadataOnly free-count plan: %v", err)
	}
	if !metaFree.Audit.MetadataFastPath || metaFree.Audit.SharedScans != 0 || metaFree.Audit.OuterLeafReads != 0 {
		t.Fatalf("expected O(1) metadata fast path for FreeCount bloat, audit=%+v", metaFree.Audit)
	}
	if !metaFree.RemainingDebt.IndexVacuumRequired || metaFree.RemainingDebt.IndexVacuumReason != "freelist" {
		t.Fatalf("expected freelist index vacuum debt from FreelistFreeCount, debt=%+v", metaFree.RemainingDebt)
	}
	if metaFree.RemainingDebt.IndexVacuumFreelistReclaimablePages != 800 || metaFree.RemainingDebt.IndexVacuumFreelistReclaimableRatioPPM != 800_000 {
		t.Fatalf("unexpected freelist reclaimable metrics: pages=%d ppm=%d",
			metaFree.RemainingDebt.IndexVacuumFreelistReclaimablePages, metaFree.RemainingDebt.IndexVacuumFreelistReclaimableRatioPPM)
	}

	prevThresholdFn := compactStorageAutoMetadataFastPathThresholdFn.Swap(&zeroAutoFastPathThresholds)
	t.Cleanup(func() { compactStorageAutoMetadataFastPathThresholdFn.Store(prevThresholdFn) })
	autoFree, err := db.CompactStoragePlan(context.Background(), CompactStorageOptions{
		Mode:                    CompactStorageFull,
		AllowStaleAuditSnapshot: true,
	})
	compactStorageAutoMetadataFastPathThresholdFn.Store(prevThresholdFn)
	if err != nil {
		t.Fatalf("AllowStaleAuditSnapshot free-count plan: %v", err)
	}
	if runtime.GOOS != "windows" {
		if !autoFree.Audit.MetadataFastPath || autoFree.Audit.SharedScans != 0 || autoFree.Audit.OuterLeafReads != 0 {
			t.Fatalf("expected O(1) metadata fast path for FreeCount bloat, audit=%+v", autoFree.Audit)
		}
		if !autoFree.RemainingDebt.IndexVacuumRequired || autoFree.RemainingDebt.IndexVacuumReason != "freelist" {
			t.Fatalf("expected freelist index vacuum debt, debt=%+v", autoFree.RemainingDebt)
		}
	} else if autoFree.Audit.MetadataFastPath {
		t.Fatalf("windows AllowStaleAuditSnapshot should not short-circuit when index-vacuum is unsupported, audit=%+v", autoFree.Audit)
	}
}

var zeroAutoFastPathThresholds = func() (uint64, uint64) { return 0, 0 }

func TestCompactStorageFastPlan_UsageTotalBytesDoesNotDoubleCountAggregate(t *testing.T) {
	usage := []CompactStorageUsage{
		{Name: "index", Bytes: 20 << 20},
		{Name: "leaf_vlog", Bytes: 15 << 20},
		{Name: "value_vlog", Bytes: 5 << 20},
		{Name: "total", Bytes: 40 << 20},
	}
	if got, want := compactStorageUsageTotalBytes(usage), uint64(40<<20); got != want {
		t.Fatalf("compactStorageUsageTotalBytes(with total)=%d want %d", got, want)
	}
	if got, want := compactStorageUsageTotalBytes(usage[:3]), uint64(40<<20); got != want {
		t.Fatalf("compactStorageUsageTotalBytes(without total)=%d want %d", got, want)
	}
}

func TestCompactStorageFastPlan_ChunkSlackRespectsSlotCopies(t *testing.T) {
	dir := t.TempDir()
	// Create a DB with 4 MiB index chunks (16 x 256 KiB replacement chunks),
	// populate enough inline-leaf pages (~500 allocated pages) across two
	// commits so durable slots diverge (slotCopies == 2) with zero freelist
	// debt, then reopen at 256 KiB chunk size. With 2 slot copies, rebuilding
	// requires ~2*live + overhead > 16 chunks, so full planning rejects
	// chunk_slack; metadata-only planning must conservatively reject it too.
	createOpts := Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: false,
		ChunkSize:                  4 << 20,
	}
	db, err := Open(createOpts)
	if err != nil {
		t.Fatalf("Open create: %v", err)
	}

	b := db.NewBatch().(*Batch)
	val := bytes.Repeat([]byte("c"), 512)
	for i := 0; i < 3200; i++ {
		if err := b.Set([]byte(fmt.Sprintf("chunk-slack-key-%06d", i)), val); err != nil {
			closeNoErr(t, b)
			closeNoErr(t, db)
			t.Fatalf("Set(%d): %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		closeNoErr(t, b)
		closeNoErr(t, db)
		t.Fatalf("WriteSync bulk: %v", err)
	}
	closeNoErr(t, b)

	// One tiny second commit so slot0 and slot1 diverge (slotCopies == 2)
	// while keeping freelist reclaimable pages near zero.
	b2 := db.NewBatch().(*Batch)
	if err := b2.Set([]byte("chunk-slack-diverge"), []byte("v2")); err != nil {
		closeNoErr(t, b2)
		closeNoErr(t, db)
		t.Fatalf("Set diverge: %v", err)
	}
	if err := b2.WriteSync(); err != nil {
		closeNoErr(t, b2)
		closeNoErr(t, db)
		t.Fatalf("WriteSync diverge: %v", err)
	}
	closeNoErr(t, b2)
	closeNoErr(t, db)

	reopenOpts := createOpts
	reopenOpts.ChunkSize = 256 << 10
	reopened, err := Open(reopenOpts)
	if err != nil {
		t.Fatalf("Open reopen: %v", err)
	}
	defer closeNoErr(t, reopened)

	if got := reopened.compactStorageExpectedVacuumSlotCopies(); got != 2 {
		t.Fatalf("expected divergent durable slots (slotCopies=2), got %d", got)
	}

	fullPlan, err := reopened.CompactStoragePlan(context.Background(), CompactStorageOptions{
		Mode: CompactStorageFull,
	})
	if err != nil {
		t.Fatalf("full CompactStoragePlan: %v", err)
	}
	if fullPlan.RemainingDebt.IndexVacuumRequired {
		t.Fatalf("fixture expected full plan to reject index vacuum with 2 slot copies, got debt=%+v", fullPlan.RemainingDebt)
	}

	metaPlan, err := reopened.CompactStoragePlan(context.Background(), CompactStorageOptions{
		Mode:         CompactStorageFull,
		MetadataOnly: true,
	})
	if err != nil {
		t.Fatalf("MetadataOnly CompactStoragePlan: %v", err)
	}
	if !metaPlan.Audit.MetadataFastPath {
		t.Fatalf("expected MetadataFastPath=true, audit=%+v", metaPlan.Audit)
	}
	if metaPlan.RemainingDebt.IndexVacuumRequired {
		t.Fatalf("MetadataOnly spuriously triggered %q with slotCopies=2 while full plan rejected it (meta=%+v full=%+v)",
			metaPlan.RemainingDebt.IndexVacuumReason, metaPlan.RemainingDebt, fullPlan.RemainingDebt)
	}

	autoPlan, err := reopened.CompactStoragePlan(context.Background(), CompactStorageOptions{
		Mode:                    CompactStorageFull,
		AllowStaleAuditSnapshot: true,
	})
	if err != nil {
		t.Fatalf("AllowStaleAuditSnapshot CompactStoragePlan: %v", err)
	}
	if autoPlan.Audit.MetadataFastPath {
		t.Fatalf("AllowStaleAuditSnapshot spuriously short-circuited on chunk_slack with slotCopies=2: audit=%+v debt=%+v",
			autoPlan.Audit, autoPlan.RemainingDebt)
	}
	if autoPlan.RemainingDebt.IndexVacuumRequired {
		t.Fatalf("AllowStaleAuditSnapshot unexpectedly required index vacuum: %+v", autoPlan.RemainingDebt)
	}
}

func TestCompactStorageFastPlan_ContinuousWriter50msNoStaleStarvation(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, db)

	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 1)
	leafLog.blockCompression = true
	db.SetLeafPageLog(leafLog)
	defer func() {
		db.SetLeafPageLog(nil)
		closeNoErr(t, leafLog)
	}()

	// Seed an initial dataset so every commit exercises real B-tree + leaf_vlog writes.
	seed := db.NewBatch().(*Batch)
	for i := 0; i < 400; i++ {
		if err := seed.Set([]byte(fmt.Sprintf("seed-%06d", i)), bytes.Repeat([]byte("s"), 64)); err != nil {
			closeNoErr(t, seed)
			t.Fatalf("seed Set: %v", err)
		}
	}
	if err := seed.Write(); err != nil {
		closeNoErr(t, seed)
		t.Fatalf("seed Write: %v", err)
	}
	closeNoErr(t, seed)

	stopCh := make(chan struct{})
	writerErrCh := make(chan error, 1)
	var commits atomic.Uint64
	go func() {
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		seq := 0
		for {
			select {
			case <-stopCh:
				writerErrCh <- nil
				return
			case <-ticker.C:
				b := db.NewBatch().(*Batch)
				for j := 0; j < 20; j++ {
					k := fmt.Sprintf("cw-%06d", (seq*20+j)%400)
					v := bytes.Repeat([]byte{byte('a' + (seq+j)%26)}, 64)
					if err := b.Set([]byte(k), v); err != nil {
						_ = b.Close()
						writerErrCh <- err
						return
					}
				}
				if err := b.Write(); err != nil {
					_ = b.Close()
					writerErrCh <- err
					return
				}
				if err := b.Close(); err != nil {
					writerErrCh <- err
					return
				}
				seq++
				commits.Add(1)
			}
		}
	}()

	// Wait until the continuous writer has landed at least 2 commits.
	deadline := time.Now().Add(5 * time.Second)
	for commits.Load() < 2 {
		if time.Now().After(deadline) {
			close(stopCh)
			t.Fatalf("continuous writer did not make progress")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Run repeated CompactStoragePlan calls under continuous 50ms commits in
	// both AllowStaleAuditSnapshot and MetadataOnly modes without starvation.
	const planIterations = 12
	for i := 0; i < planIterations; i++ {
		plan, err := db.CompactStoragePlan(context.Background(), CompactStorageOptions{
			Mode:                    CompactStorageFull,
			AllowStaleAuditSnapshot: true,
		})
		if err != nil {
			close(stopCh)
			if errors.Is(err, ErrCompactStorageAuditStale) {
				t.Fatalf("iteration %d starved with ErrCompactStorageAuditStale under 50ms writer", i)
			}
			t.Fatalf("iteration %d AllowStaleAuditSnapshot plan failed: %v", i, err)
		}
		if len(plan.Before) == 0 {
			close(stopCh)
			t.Fatalf("iteration %d returned empty usage: %+v", i, plan)
		}

		metaPlan, err := db.CompactStoragePlan(context.Background(), CompactStorageOptions{
			Mode:         CompactStorageFull,
			MetadataOnly: true,
		})
		if err != nil {
			close(stopCh)
			t.Fatalf("iteration %d MetadataOnly plan failed: %v", i, err)
		}
		if !metaPlan.Audit.MetadataFastPath || metaPlan.Audit.OuterLeafReads != 0 {
			close(stopCh)
			t.Fatalf("iteration %d MetadataOnly did not use O(1) fast path: %+v", i, metaPlan.Audit)
		}
		time.Sleep(35 * time.Millisecond)
	}

	close(stopCh)
	if err := <-writerErrCh; err != nil {
		t.Fatalf("continuous writer failed: %v", err)
	}
	if got := commits.Load(); got < 6 {
		t.Fatalf("expected continuous writer to advance across planning loop, got %d commits", got)
	}
}
