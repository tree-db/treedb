package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/node"
	"treedb.dev/internal/valuelog"
)

func snapshotLeafCacheKeysLocked(c *leafPageReadCache) []leafPageReadCacheKey {
	if c == nil {
		return nil
	}
	tbl := c.table.Load()
	if tbl == nil {
		return nil
	}
	keys := make([]leafPageReadCacheKey, 0, c.entries.Load())
	for i := range tbl.slots {
		slot := &tbl.slots[i]
		slot.mu.RLock()
		if slot.valid {
			keys = append(keys, slot.key)
		}
		slot.mu.RUnlock()
	}
	return keys
}

func leafCacheContainsKeyNoSideEffect(c *leafPageReadCache, key leafPageReadCacheKey) bool {
	if c == nil {
		return false
	}
	tbl := c.table.Load()
	if tbl == nil {
		return false
	}
	bucketIndex, keyFP := c.bucketIndexAndKeyFP(key)
	start, end := c.bucketRange(bucketIndex)
	for i := start; i < end; i++ {
		slot := &tbl.slots[i]
		if slot.keyFP.Load() != keyFP {
			continue
		}
		slot.mu.RLock()
		found := slot.valid && slot.key == key
		slot.mu.RUnlock()
		if found {
			return true
		}
	}
	return false
}

func openScanImmuneLeafCacheTestDB(tb testing.TB, cacheEntries int, keyCount, valSize int) (*DB, [][]byte) {
	tb.Helper()
	dir := tb.TempDir()
	d, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		DisablePiggybackCompaction: true,
		IndexOuterLeavesInValueLog: true,
		LeafPageReadCacheEntries:   cacheEntries,
		LeafPrefixCompression:      false,
		ValueLog: ValueLogOptions{
			PointerThreshold: valSize * 4, // keep values inline in outer leaves
			Compression:      ValueLogCompressionOff,
		},
	})
	if err != nil {
		tb.Fatalf("Open: %v", err)
	}
	leafLog, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{
		Compression: ValueLogCompressionOff,
	})
	if err != nil {
		_ = d.Close()
		tb.Fatalf("NewStandaloneLeafPageLog: %v", err)
	}
	d.SetLeafPageLog(leafLog)
	tb.Cleanup(func() {
		if err := d.Close(); err != nil {
			tb.Fatalf("Close: %v", err)
		}
		if err := leafLog.Close(); err != nil {
			tb.Fatalf("leafLog.Close: %v", err)
		}
	})

	keys := make([][]byte, keyCount)
	val := make([]byte, valSize)
	const batchLimit = 256
	for start := 0; start < keyCount; start += batchLimit {
		end := start + batchLimit
		if end > keyCount {
			end = keyCount
		}
		b := d.NewBatch()
		for i := start; i < end; i++ {
			k := []byte(fmt.Sprintf("k-%06d-pad-%04d", i, i%97))
			keys[i] = k
			binary.LittleEndian.PutUint64(val[0:8], uint64(i))
			binary.LittleEndian.PutUint64(val[8:16], uint64(i)*0x9e3779b97f4a7c15)
			if err := b.Set(k, val); err != nil {
				_ = b.Close()
				tb.Fatalf("Set(%q): %v", k, err)
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			tb.Fatalf("WriteSync: %v", err)
		}
		if err := b.Close(); err != nil {
			tb.Fatalf("batch.Close: %v", err)
		}
	}
	return d, keys
}

func TestLeafPageReadCache_IteratorScansDoNotEvictHotPointLeaves(t *testing.T) {
	const (
		cacheEntries = 64
		keyCount     = 4800 // ~600+ outer leaves with 512B inline values
		valSize      = 512
		hotTarget    = 32
	)
	d, keys := openScanImmuneLeafCacheTestDB(t, cacheEntries, keyCount, valSize)
	cache := d.leafPageReadCache
	if cache == nil {
		t.Fatal("expected non-nil leafPageReadCache")
	}

	// Start from an empty cache so only point-read hot leaves are admitted.
	cache.clearAndReleaseBacking()

	hotStep := keyCount / hotTarget
	// Point-read each hot key twice so second-touch admission caches all 32.
	for i := 0; i < hotTarget; i++ {
		k := keys[i*hotStep]
		for pass := 0; pass < 2; pass++ {
			v, err := d.Get(k)
			if err != nil || len(v) != valSize {
				t.Fatalf("warm Get(%q) pass=%d: len=%d err=%v", k, pass, len(v), err)
			}
		}
	}
	hotKeys := snapshotLeafCacheKeysLocked(cache)
	if len(hotKeys) < hotTarget/2 {
		t.Fatalf("expected at least %d distinct hot leaves admitted, got %d (stats=%+v)", hotTarget/2, len(hotKeys), cache.stats())
	}

	before := cache.stats()

	// Run two full Iterator scans across all ~600 cold leaves, plus repeated
	// overlapping window scans so second-touch probation admits cold leaves on
	// unfixed code and evicts hot point-read leaves.
	for pass := 0; pass < 2; pass++ {
		it, err := d.Iterator(nil, nil)
		if err != nil {
			t.Fatalf("Iterator pass=%d: %v", pass, err)
		}
		count := 0
		for it.Valid() {
			count++
			it.Next()
		}
		if err := it.Error(); err != nil {
			_ = it.Close()
			t.Fatalf("Iterator error pass=%d: %v", pass, err)
		}
		if err := it.Close(); err != nil {
			t.Fatalf("Iterator close pass=%d: %v", pass, err)
		}
		if count != keyCount {
			t.Fatalf("Iterator pass=%d saw %d keys, want %d", pass, count, keyCount)
		}
	}
	const winKeys = 160 // ~20 cold leaves per window; fits within 4-way candidate lanes across buckets
	for start := 0; start < keyCount; start += winKeys {
		end := start + winKeys
		if end > keyCount {
			end = keyCount
		}
		for pass := 0; pass < 2; pass++ {
			it, err := d.Iterator(keys[start], keys[end-1])
			if err != nil {
				t.Fatalf("window Iterator [%d,%d) pass=%d: %v", start, end, pass, err)
			}
			for it.Valid() {
				it.Next()
			}
			if err := it.Error(); err != nil {
				_ = it.Close()
				t.Fatalf("window Iterator error [%d,%d) pass=%d: %v", start, end, pass, err)
			}
			if err := it.Close(); err != nil {
				t.Fatalf("window Iterator close [%d,%d) pass=%d: %v", start, end, pass, err)
			}
		}
	}

	after := cache.stats()
	stillCached := 0
	for _, ck := range hotKeys {
		if leafCacheContainsKeyNoSideEffect(cache, ck) {
			stillCached++
		}
	}

	if stillCached != len(hotKeys) {
		t.Errorf("hot leaves retained=%d/%d (want all %d retained after 2 full scans)", stillCached, len(hotKeys), len(hotKeys))
	}
	if got := after.ReadMissAdmissionStores - before.ReadMissAdmissionStores; got != 0 {
		t.Errorf("scan read-miss admission stores delta=%d, want 0", got)
	}
	if got := after.Misses - before.Misses; got != 0 {
		t.Errorf("scan misses delta=%d, want 0", got)
	}
	if got := after.Evictions - before.Evictions; got != 0 {
		t.Errorf("scan evictions delta=%d, want 0", got)
	}

	// Verify PageChecksumVerifiedHits / PageChecksumUnverifiedHits parity on peekToWithState
	// and confirm a cold peek leaves Misses untouched.
	hitKey := hotKeys[0]
	hitPtr := page.LeafLogPtr{FileID: hitKey.fileID, Offset: hitKey.offset, SubIndex: hitKey.subIndex}
	dst := make([]byte, 0, page.PageSize)
	preHitStats := cache.stats()
	_, _, hitState, ok := cache.peekToWithState(hitPtr, dst)
	if !ok {
		t.Fatalf("expected hot key %+v to remain cached", hitKey)
	}
	postHitStats := cache.stats()
	if postHitStats.Hits != preHitStats.Hits+1 {
		t.Errorf("expected hit count +1 (%d -> %d)", preHitStats.Hits, postHitStats.Hits)
	}
	if hitState.PageChecksumVerified {
		if postHitStats.PageChecksumVerifiedHits != preHitStats.PageChecksumVerifiedHits+1 {
			t.Errorf("expected PageChecksumVerifiedHits +1 (%d -> %d)", preHitStats.PageChecksumVerifiedHits, postHitStats.PageChecksumVerifiedHits)
		}
	} else {
		if postHitStats.PageChecksumUnverifiedHits != preHitStats.PageChecksumUnverifiedHits+1 {
			t.Errorf("expected PageChecksumUnverifiedHits +1 (%d -> %d)", preHitStats.PageChecksumUnverifiedHits, postHitStats.PageChecksumUnverifiedHits)
		}
	}
	missPtr := page.LeafLogPtr{FileID: 999999, Offset: 4096}
	if _, _, _, hit := cache.peekToWithState(missPtr, dst[:0]); hit {
		t.Fatal("expected cold peek miss")
	}
	if postMissStats := cache.stats(); postMissStats.Misses != postHitStats.Misses {
		t.Errorf("cold peek modified Misses (%d -> %d), want unchanged", postHitStats.Misses, postMissStats.Misses)
	}
}

type noopLeafPageFallbackReader struct {
	data []byte
}

func (r noopLeafPageFallbackReader) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	return r.data, nil
}

func TestLeafPageReadCache_ZeroCopyViewImmediateNoDeadlock(t *testing.T) {
	// 4 entries == 1 bucket of 4 ways so all 4 keys share the exact same bucket.
	cache := newLeafPageReadCacheWithWriteAdmission(4, LeafPageReadCacheWriteAdmissionImmediate)
	leafA := bytes.Repeat([]byte{0xaa}, page.PageSize)
	leafB := bytes.Repeat([]byte{0xbb}, page.PageSize)

	ptrs := []page.LeafLogPtr{
		{FileID: 1, Offset: 100, RecordLengthHint: page.PageSize},
		{FileID: 1, Offset: 200, RecordLengthHint: page.PageSize},
		{FileID: 1, Offset: 300, RecordLengthHint: page.PageSize},
		{FileID: 1, Offset: 400, RecordLengthHint: page.PageSize},
	}
	for _, ptr := range ptrs {
		cache.storeWrite(ptr, leafA)
	}

	reader := newCachedLeafPageReader(cache, noopLeafPageFallbackReader{data: leafA})

	// 1. ReadUnsafeView must return hit==true under default Immediate policy.
	leases := make([]interface{ ReleaseLeafLogPageView() }, 0, len(ptrs))
	for i, ptr := range ptrs {
		data, lease, hit, err := reader.ReadUnsafeView(ptr.ValuePtr())
		if err != nil {
			for _, l := range leases {
				l.ReleaseLeafLogPageView()
			}
			t.Fatalf("ReadUnsafeView(%d): %v", i, err)
		}
		if !hit || lease == nil || !bytes.Equal(data, leafA) {
			for _, l := range leases {
				l.ReleaseLeafLogPageView()
			}
			t.Fatalf("ReadUnsafeView(%d) under Immediate policy: hit=%v lease_nil=%v len=%d, want hit=true non-nil lease", i, hit, lease == nil, len(data))
		}
		leases = append(leases, lease)
	}

	// 2. While holding read leases on all 4 slots of the bucket, calling storeWrite
	// with a colliding LeafLogPtr MUST skip non-blockingly via TryLock instead of
	// deadlocking on slot.mu.Lock() or bucket.mu.Lock().
	collidingPtr := page.LeafLogPtr{FileID: 1, Offset: 500, RecordLengthHint: page.PageSize}
	before := cache.stats()

	done := make(chan struct{})
	go func() {
		cache.storeWrite(collidingPtr, leafB)
		// Also test same-key colliding overwrite under held lease.
		cache.storeWrite(ptrs[0], leafB)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		for _, l := range leases {
			l.ReleaseLeafLogPageView()
		}
		t.Fatal("storeWrite under Immediate policy deadlocked/blocked while LeafPageViewLease was held")
	}

	for _, l := range leases {
		l.ReleaseLeafLogPageView()
	}

	after := cache.stats()
	if got := after.WriteAdmissionLockSkips - before.WriteAdmissionLockSkips; got < 2 {
		t.Fatalf("WriteAdmissionLockSkips delta=%d, want >= 2 (stats before=%+v after=%+v)", got, before, after)
	}

	// Also verify disabled cache refuses ReadUnsafeView cleanly.
	cache.disabled.Store(true)
	if _, _, hit, err := reader.ReadUnsafeView(ptrs[0].ValuePtr()); err != nil || hit {
		cache.disabled.Store(false)
		t.Fatalf("disabled cache ReadUnsafeView: hit=%v err=%v, want hit=false err=nil", hit, err)
	}
	cache.disabled.Store(false)
}

func openAgedPackTestDB(t *testing.T, goal CompressionGoal) (*DB, *rewriteWriter, string) {
	t.Helper()
	return openAgedPackTestDBWithValueLog(t, ValueLogOptions{CompressionGoal: goal})
}

func openAgedPackTestDBWithValueLog(t *testing.T, vlogOpts ValueLogOptions) (*DB, *rewriteWriter, string) {
	t.Helper()
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
		ValueLog:                   vlogOpts,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	leafLog.setLeafBlockCompression(true)
	leafLog.leafBlockCodec = valuelog.BlockCodecMinLZ
	db.SetLeafPageLog(leafLog)
	t.Cleanup(func() { closeNoErr(t, leafLog) })
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			logOriginalCleanupDiagnostic(t, err)
			t.Fatalf("close: %v", err)
		}
	})
	return db, leafLog, dir
}

func sealTwoMinLZLeafGenerations(t *testing.T, db *DB, leafLog *rewriteWriter, dir string) (uint64, uint64) {
	t.Helper()
	writeLeafGenerationKeys(t, db, "g1", 2048, 'a')
	_, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
	rawFileID1 := page.ValueLogSegmentID(fileID1)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf after gen1: %v", err)
	}
	writeLeafGenerationKeys(t, db, "g2", 2048, 'b')
	_, fileID2 := currentLeafSegmentOrFatal(t, leafLog)
	rawFileID2 := page.ValueLogSegmentID(fileID2)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf after gen2: %v", err)
	}
	// Trigger seal publication on a fresh writable generation.
	writeLeafGenerationKeys(t, db, "g3", 64, 'c')
	manifest := loadLeafGenerationManifestOrFatal(t, dir)
	gen1 := findLeafGenerationByFileID(t, manifest, rawFileID1)
	gen2 := findLeafGenerationByFileID(t, manifest, rawFileID2)
	return gen1.GenerationID, gen2.GenerationID
}

func TestLeafGenerationPack_AgedMultiGenPromotesToColdCompact(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)

	t.Run("fresh_multi_gen_stays_warm_default", func(t *testing.T) {
		db, leafLog, dir := openAgedPackTestDB(t, CompressionGoalBalanced)
		gen1, gen2 := sealTwoMinLZLeafGenerations(t, db, leafLog, dir)

		stats, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
			GenerationIDs: []uint64{gen1, gen2},
			Force:         true,
			Sync:          true,
		})
		if err != nil {
			t.Fatalf("LeafGenerationPack fresh: %v", err)
		}
		if stats.CompressionCounters.WinnerCodec != "zstd_default" {
			t.Fatalf("fresh multi-gen WinnerCodec=%q, want %q", stats.CompressionCounters.WinnerCodec, "zstd_default")
		}
	})

	t.Run("aged_multi_gen_promotes_to_cold_better_goal_auto", func(t *testing.T) {
		db, leafLog, dir := openAgedPackTestDBWithValueLog(t, ValueLogOptions{
			CompressionGoal: CompressionGoalAuto,
			Compression:     ValueLogCompressionBlock,
			BlockCodec:      ValueLogBlockZSTD,
		})
		gen1, gen2 := sealTwoMinLZLeafGenerations(t, db, leafLog, dir)
		for i := 0; i < 65; i++ {
			advanceLeafGenerationPackDurableRootHorizon(t, db, "age-commit")
		}

		stats, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
			GenerationIDs: []uint64{gen1, gen2},
			Force:         true,
			Sync:          true,
		})
		if err != nil {
			t.Fatalf("LeafGenerationPack aged GoalAuto: %v", err)
		}
		if stats.CompressionCounters.WinnerCodec != "zstd_better" {
			t.Fatalf("GoalAuto aged multi-gen WinnerCodec=%q, want %q", stats.CompressionCounters.WinnerCodec, "zstd_better")
		}
	})

	t.Run("aged_multi_gen_promotes_to_cold_better", func(t *testing.T) {
		db, leafLog, dir := openAgedPackTestDB(t, CompressionGoalBalanced)
		gen1, gen2 := sealTwoMinLZLeafGenerations(t, db, leafLog, dir)
		for i := 0; i < 65; i++ {
			advanceLeafGenerationPackDurableRootHorizon(t, db, "age-commit")
		}

		stats, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
			GenerationIDs: []uint64{gen1, gen2},
			Force:         true,
			Sync:          true,
		})
		if err != nil {
			t.Fatalf("LeafGenerationPack aged: %v", err)
		}
		if stats.CompressionCounters.WinnerCodec != "zstd_better" {
			t.Fatalf("aged multi-gen WinnerCodec=%q, want %q", stats.CompressionCounters.WinnerCodec, "zstd_better")
		}
	})

	t.Run("aged_single_gen_stays_warm_default", func(t *testing.T) {
		db, leafLog, dir := openAgedPackTestDB(t, CompressionGoalBalanced)
		gen1, _ := sealTwoMinLZLeafGenerations(t, db, leafLog, dir)
		for i := 0; i < 65; i++ {
			advanceLeafGenerationPackDurableRootHorizon(t, db, "age-commit")
		}

		stats, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
			GenerationIDs: []uint64{gen1},
			Force:         true,
			Sync:          true,
		})
		if err != nil {
			t.Fatalf("LeafGenerationPack single aged: %v", err)
		}
		if stats.CompressionCounters.WinnerCodec != "zstd_default" {
			t.Fatalf("aged single-gen WinnerCodec=%q, want %q", stats.CompressionCounters.WinnerCodec, "zstd_default")
		}
	})

	t.Run("explicit_tier_override_respected", func(t *testing.T) {
		db, leafLog, dir := openAgedPackTestDB(t, CompressionGoalBalanced)
		gen1, gen2 := sealTwoMinLZLeafGenerations(t, db, leafLog, dir)
		for i := 0; i < 65; i++ {
			advanceLeafGenerationPackDurableRootHorizon(t, db, "age-commit")
		}

		stats, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
			GenerationIDs:   []uint64{gen1, gen2},
			Force:           true,
			Sync:            true,
			compressionTier: compresspolicy.TierGen1WarmRewrite,
		})
		if err != nil {
			t.Fatalf("LeafGenerationPack explicit warm tier: %v", err)
		}
		if stats.CompressionCounters.WinnerCodec != "zstd_default" {
			t.Fatalf("explicit warm tier WinnerCodec=%q, want %q", stats.CompressionCounters.WinnerCodec, "zstd_default")
		}
	})

	t.Run("goal_read_latency_never_promotes_to_zstd", func(t *testing.T) {
		db, leafLog, dir := openAgedPackTestDB(t, CompressionGoalReadLatency)
		gen1, gen2 := sealTwoMinLZLeafGenerations(t, db, leafLog, dir)
		for i := 0; i < 65; i++ {
			advanceLeafGenerationPackDurableRootHorizon(t, db, "age-commit")
		}

		stats, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
			GenerationIDs: []uint64{gen1, gen2},
			Force:         true,
			Sync:          true,
		})
		if err != nil {
			t.Fatalf("LeafGenerationPack read latency: %v", err)
		}
		// Under CGO_ENABLED=0 only pure-Go minlz competes; under CGO_ENABLED=1
		// native lz4 also competes alongside minlz across source generations,
		// yielding "minlz", "lz4", or "mixed". Verify both WinnerCodec and every
		// written grouped frame header on disk exclude ZSTD.
		switch stats.CompressionCounters.WinnerCodec {
		case "minlz", "lz4", "mixed":
		default:
			t.Fatalf("GoalReadLatency aged multi-gen WinnerCodec=%q, want fast non-ZSTD codec (minlz|lz4|mixed)", stats.CompressionCounters.WinnerCodec)
		}
		if len(stats.CreatedFileIDs) == 0 {
			t.Fatalf("expected non-empty CreatedFileIDs after aged multi-gen pack")
		}
		framesChecked := 0
		for _, rawID := range stats.CreatedFileIDs {
			lane, seq := valuelog.DecodeFileID(page.ValueLogFileID(rawID))
			segPath := filepath.Join(LeafLogDirPath(dir), fmt.Sprintf("value-l%d-%06d.log", lane, seq))
			segBytes, err := os.ReadFile(segPath)
			if err != nil {
				t.Fatalf("ReadFile(%s): %v", segPath, err)
			}
			for off := 0; off < len(segBytes); {
				if len(segBytes)-off < valuelog.HeaderSize {
					t.Fatalf("truncated record header in %s at off=%d", segPath, off)
				}
				recFlags := segBytes[off+5]
				payloadLen := int(binary.LittleEndian.Uint32(segBytes[off+16 : off+20]))
				bodyStart := off + valuelog.HeaderSize
				bodyEnd := bodyStart + payloadLen
				if payloadLen < 0 || bodyEnd > len(segBytes) {
					t.Fatalf("invalid record payloadLen=%d in %s at off=%d", payloadLen, segPath, off)
				}
				if recFlags&1 != 0 { // recordFlagGrouped
					hdr, _, _, _, err := valuelog.DecodeFrame(segBytes[bodyStart:bodyEnd])
					if err != nil {
						t.Fatalf("DecodeFrame(%s off=%d): %v", segPath, off, err)
					}
					framesChecked++
					if hdr.Flags&valuelog.FrameFlagCompressed != 0 {
						if hdr.DictID != 0 {
							t.Fatalf("GoalReadLatency emitted dictionary frame (DictID=%d) in %s", hdr.DictID, segPath)
						}
						codec := valuelog.BlockCodec(hdr.Reserved)
						if codec != valuelog.BlockCodecMinLZ && codec != valuelog.BlockCodecLZ4 {
							t.Fatalf("GoalReadLatency emitted unexpected compressed frame codec=%v in %s, want MinLZ or LZ4", codec, segPath)
						}
					}
				}
				off = bodyEnd
			}
		}
		if framesChecked == 0 {
			t.Fatalf("expected >= 1 grouped frame checked across CreatedFileIDs=%v", stats.CreatedFileIDs)
		}
	})

	t.Run("goal_off_stays_raw", func(t *testing.T) {
		db, leafLog, dir := openAgedPackTestDB(t, CompressionGoalOff)
		gen1, gen2 := sealTwoMinLZLeafGenerations(t, db, leafLog, dir)
		for i := 0; i < 65; i++ {
			advanceLeafGenerationPackDurableRootHorizon(t, db, "age-commit")
		}

		stats, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
			GenerationIDs: []uint64{gen1, gen2},
			Force:         true,
			Sync:          true,
		})
		if err != nil {
			t.Fatalf("LeafGenerationPack goal off: %v", err)
		}
		if stats.CompressionCounters.WinnerCodec != "raw" {
			t.Fatalf("GoalOff aged multi-gen WinnerCodec=%q, want %q", stats.CompressionCounters.WinnerCodec, "raw")
		}
	})
}

func BenchmarkLeafPageReadCache_MixedPointReadAndFullScan(b *testing.B) {
	const (
		cacheEntries = 64
		keyCount     = 4800
		valSize      = 512
		hotTarget    = 32
		hotReadsOp   = 64
	)
	d, keys := openScanImmuneLeafCacheTestDB(b, cacheEntries, keyCount, valSize)
	cache := d.leafPageReadCache
	if cache == nil {
		b.Fatal("expected non-nil leafPageReadCache")
	}

	hotKeys := make([][]byte, hotTarget)
	hotStep := keyCount / hotTarget
	for i := 0; i < hotTarget; i++ {
		hotKeys[i] = keys[i*hotStep]
	}

	cache.clearAndReleaseBacking()
	for i := 0; i < hotTarget; i++ {
		for pass := 0; pass < 2; pass++ {
			if _, err := d.Get(hotKeys[i]); err != nil {
				b.Fatalf("warm Get: %v", err)
			}
		}
	}

	before := cache.stats()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Interleave one full cold Iterator scan with 64 hot point reads.
		it, err := d.Iterator(nil, nil)
		if err != nil {
			b.Fatalf("Iterator: %v", err)
		}
		for it.Valid() {
			it.Next()
		}
		if err := it.Error(); err != nil {
			_ = it.Close()
			b.Fatalf("Iterator error: %v", err)
		}
		if err := it.Close(); err != nil {
			b.Fatalf("Iterator close: %v", err)
		}
		for j := 0; j < hotReadsOp; j++ {
			k := hotKeys[(i*7+j)%hotTarget]
			if _, err := d.Get(k); err != nil {
				b.Fatalf("Get: %v", err)
			}
		}
	}
	b.StopTimer()
	after := cache.stats()
	hits := after.Hits - before.Hits
	misses := after.Misses - before.Misses
	total := hits + misses
	if total > 0 {
		b.ReportMetric(100.0*float64(hits)/float64(total), "hit_pct")
	}
	if b.N > 0 {
		b.ReportMetric(float64(misses)/float64(b.N), "misses/op")
		b.ReportMetric(float64(after.Evictions-before.Evictions)/float64(b.N), "evictions/op")
	}
}

func BenchmarkZipperApply_WarmCacheImmediate(b *testing.B) {
	const (
		keyCount  = 1 << 14
		batchSize = 1024
		valueSize = 128
	)
	dir := b.TempDir()
	d, err := Open(Options{
		Dir:                             dir,
		IndexOuterLeavesInValueLog:      true,
		LeafPageReadCacheEntries:        4096,
		LeafPageReadCacheWriteAdmission: LeafPageReadCacheWriteAdmissionImmediate,
		LeafPrefixCompression:           true,
		IndexColumnarLeaves:             true,
		IndexPackedValuePtr:             true,
		DisablePiggybackCompaction:      true,
		ValueLog:                        ValueLogOptions{Compression: ValueLogCompressionBlock, BlockCodec: ValueLogBlockSnappy},
	})
	if err != nil {
		b.Fatal(err)
	}
	defer d.Close()
	d.valueLogManager.SetDisableReadChecksum(true)

	leafLog, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{
		Compression: ValueLogCompressionBlock,
		BlockCodec:  ValueLogBlockSnappy,
	})
	if err != nil {
		b.Fatalf("NewStandaloneLeafPageLog: %v", err)
	}
	defer leafLog.Close()
	d.SetLeafPageLog(leafLog)

	idx := d.idx.Load()
	if idx == nil || idx.zipper == nil {
		b.Fatal("missing index zipper")
	}
	z := idx.zipper
	p := idx.pager

	rootID, err := p.Alloc(1)
	if err != nil {
		b.Fatalf("alloc root: %v", err)
	}
	data, err := p.Get(rootID)
	if err != nil {
		b.Fatalf("get root: %v", err)
	}
	root := node.NewNode(data)
	root.SetPageID(rootID)
	root.SetType(page.PageTypeLeaf)
	root.UpdateChecksum()

	keys := make([][]byte, keyCount)
	loadValue := bytes.Repeat([]byte{'v'}, valueSize)
	loadBatch := batch.NewRetainingLargeEntries(benchmarkPanicValueReader{}, page.DefaultInlineThreshold)
	for i := 0; i < keyCount; i++ {
		key := make([]byte, 8)
		binary.BigEndian.PutUint64(key, uint64(i))
		keys[i] = key
		loadBatch.Set(key, loadValue)
	}
	rootID, _, _, err = z.Apply(rootID, loadBatch)
	loadBatch.Close()
	if err != nil {
		b.Fatalf("initial apply: %v", err)
	}
	if err := leafLog.Flush(); err != nil {
		b.Fatalf("flush initial leaf log: %v", err)
	}
	if err := d.valueLogManager.Refresh(); err != nil {
		b.Fatalf("refresh initial leaf log: %v", err)
	}

	updateValue := bytes.Repeat([]byte{'u'}, valueSize)
	updateBatch := batch.NewRetainingLargeEntries(benchmarkPanicValueReader{}, page.DefaultInlineThreshold)
	for i := 0; i < batchSize; i++ {
		kidx := (i*7919 + 17) & (keyCount - 1)
		updateBatch.Set(keys[kidx], updateValue)
	}
	updateBatch.SortedEntries()
	defer updateBatch.Close()

	// Warm the cache with two applies before timing.
	for w := 0; w < 2; w++ {
		if _, _, _, err := z.Apply(rootID, updateBatch); err != nil {
			b.Fatalf("warmup apply %d: %v", w, err)
		}
	}

	var leafCacheHits, leafScratchReads, leafViewReads int64
	b.ReportAllocs()
	b.SetBytes(int64(batchSize * (8 + valueSize)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, metrics, err := z.Apply(rootID, updateBatch)
		if err != nil {
			b.Fatalf("apply overwrite batch: %v", err)
		}
		leafCacheHits += int64(metrics.ZipperLeafLogCacheHits)
		leafScratchReads += int64(metrics.ZipperLeafLogScratchReads)
		leafViewReads += int64(metrics.ZipperLeafLogViewReads)
	}
	b.StopTimer()
	if b.N > 0 {
		n := float64(b.N)
		b.ReportMetric(float64(leafCacheHits)/n, "leaflog_cache_hits/op")
		b.ReportMetric(float64(leafScratchReads)/n, "leaflog_scratch_reads/op")
		b.ReportMetric(float64(leafViewReads)/n, "leaflog_view_reads/op")
	}
}
