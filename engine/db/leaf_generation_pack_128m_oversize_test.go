package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"testing"
	"time"

	"treedb.dev/engine/page"
)

func e4Key(prefix string, idx int) []byte {
	return []byte(fmt.Sprintf("%s-%06d", prefix, idx))
}

func e4DeterministicValue(idx int, ver byte, size int) []byte {
	out := make([]byte, size)
	state := uint64(idx)*0x9e3779b97f4a7c15 + uint64(ver)*0xbf58476d1ce4e5b9 + 0x94d049bb133111eb
	for off := 0; off < size; off += 8 {
		state ^= state >> 12
		state ^= state << 25
		state ^= state >> 27
		word := state * 0x2545f4914f6cdd1d
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], word)
		copy(out[off:], buf[:])
	}
	if size >= 3 {
		out[0] = ver
		out[1] = byte(idx >> 8)
		out[2] = byte(idx)
	}
	return out
}

func e4WriteKeyRange(t *testing.T, db *DB, prefix string, start, count int, ver byte, valSize int) {
	t.Helper()
	const batchCap = 1024
	for base := 0; base < count; base += batchCap {
		n := min(batchCap, count-base)
		raw := db.NewBatch()
		b, ok := raw.(*Batch)
		if !ok {
			closeNoErr(t, raw)
			t.Fatalf("NewBatch type=%T, want *Batch", raw)
		}
		for i := 0; i < n; i++ {
			kIdx := start + base + i
			if err := b.Set(e4Key(prefix, kIdx), e4DeterministicValue(kIdx, ver, valSize)); err != nil {
				closeNoErr(t, b)
				t.Fatalf("Set(%d): %v", kIdx, err)
			}
		}
		if err := b.WriteSync(); err != nil {
			closeNoErr(t, b)
			t.Fatalf("WriteSync: %v", err)
		}
		closeNoErr(t, b)
	}
}

func e4OpenPackDB(t *testing.T) (*DB, *rewriteWriter, string, Options) {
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
			PointerThreshold: 512,
		},
	}
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	db.SetLeafPageLog(leafLog)
	return db, leafLog, dir, opts
}

func e4IncompressibleLeafPages(count int) [][]byte {
	pages := make([][]byte, count)
	for i := range pages {
		pages[i] = e4DeterministicValue(10_000+i, byte(i+1), page.PageSize)
	}
	return pages
}

func TestLeafGenerationPack_SplitsLargePackIntoDisjoint128MiBGenerations(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	db, leafLog, dir, openOpts := e4OpenPackDB(t)
	dbClosed := false
	leafLogClosed := false
	t.Cleanup(func() {
		if !leafLogClosed {
			_ = leafLog.Close()
		}
		if !dbClosed {
			_ = db.Close()
		}
	})

	if got, want := db.effectiveLeafGenerationPackMaxSegmentBytes(), int64(128<<20); got != want {
		t.Fatalf("default effectiveLeafGenerationPackMaxSegmentBytes=%d, want %d", got, want)
	}

	const targetSegBytes = int64(256 << 10)
	t.Cleanup(setLeafGenerationPackMaxSegmentBytesForTest(db, targetSegBytes))
	if got := db.effectiveLeafGenerationPackMaxSegmentBytes(); got != targetSegBytes {
		t.Fatalf("override effectiveLeafGenerationPackMaxSegmentBytes=%d, want %d", got, targetSegBytes)
	}

	const (
		totalKeys     = 12000
		overwriteKeys = 6000
		valSize       = 128
	)
	e4WriteKeyRange(t, db, "packsplit", 0, totalKeys, 1, valSize)
	sourcePath, sourceFileID := currentLeafSegmentOrFatal(t, leafLog)
	sourceRawID := page.ValueLogSegmentID(sourceFileID)

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf(1): %v", err)
	}
	e4WriteKeyRange(t, db, "packsplit", 0, overwriteKeys, 2, valSize)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf(2): %v", err)
	}
	e4WriteKeyRange(t, db, "tail", 0, 32, 3, valSize)

	manifestBefore := loadLeafGenerationManifestOrFatal(t, dir)
	currentGenBefore := manifestBefore.CurrentGenerationID
	sourceGen := findLeafGenerationByFileID(t, manifestBefore, sourceRawID)

	stats, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{sourceGen.GenerationID},
		LeafFrameK:    8,
		Sync:          true,
	})
	if err != nil {
		t.Fatalf("LeafGenerationPack: %v", err)
	}
	if len(stats.CreatedFileIDs) < 3 {
		t.Fatalf("CreatedFileIDs=%v (len=%d), want >= 3 split segments under %d-byte target (BytesCopied=%d)",
			stats.CreatedFileIDs, len(stats.CreatedFileIDs), targetSegBytes, stats.BytesCopied)
	}

	// Each split segment must be bounded by target + 1 grouped frame slack,
	// have a persisted .lenidx sidecar, and map 1:1 to a distinct sealed
	// leafGenerationRecord without clobbering CurrentGenerationID.
	const maxFrameSlack = int64(96 << 10)
	manifestAfter := loadLeafGenerationManifestOrFatal(t, dir)
	if got, want := manifestAfter.CurrentGenerationID, currentGenBefore; got != want {
		t.Fatalf("CurrentGenerationID=%d after pack, want %d (foreground writable generation preserved)", got, want)
	}
	seenGenIDs := make(map[uint64]struct{}, len(stats.CreatedFileIDs))
	for _, rawFileID := range stats.CreatedFileIDs {
		segPath := leafGenerationFallbackPath(dir, rawFileID)
		info, statErr := os.Stat(segPath)
		if statErr != nil {
			t.Fatalf("Stat(%s): %v", segPath, statErr)
		}
		if info.Size() <= 0 || info.Size() > targetSegBytes+maxFrameSlack {
			t.Fatalf("packed segment %s size=%d, want in (0, %d]", segPath, info.Size(), targetSegBytes+maxFrameSlack)
		}

		gen := findLeafGenerationByFileID(t, manifestAfter, rawFileID)
		if gen.State != leafGenerationStateSealed {
			t.Fatalf("packed rawFileID=%d generation %d state=%q, want %q", rawFileID, gen.GenerationID, gen.State, leafGenerationStateSealed)
		}
		if len(gen.FileIDs) != 1 || gen.FileIDs[0] != rawFileID {
			t.Fatalf("packed generation %d FileIDs=%v, want single [%d]", gen.GenerationID, gen.FileIDs, rawFileID)
		}
		if _, dup := seenGenIDs[gen.GenerationID]; dup {
			t.Fatalf("packed generation %d shared across multiple CreatedFileIDs", gen.GenerationID)
		}
		seenGenIDs[gen.GenerationID] = struct{}{}

		idxPath := leafGenerationRecordLengthIndexPath(dir, rawFileID)
		lenIdx, ok, loadErr := loadLeafGenerationRecordLengthIndexFile(idxPath, rawFileID)
		if loadErr != nil || !ok || lenIdx == nil || lenIdx.len() == 0 {
			t.Fatalf("loadLeafGenerationRecordLengthIndexFile(%s): ok=%t lenIdx=%v err=%v", idxPath, ok, lenIdx, loadErr)
		}
	}

	if st := db.State(); st == nil || st.LeafGenerations == nil {
		t.Fatal("missing DBState.LeafGenerations after pack")
	} else if leafGenerationViewHasSharedFileID(st.LeafGenerations) {
		t.Fatalf("leafGenerationViewHasSharedFileID=true after multi-file pack: %+v", st.LeafGenerations)
	}

	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	planBeforeClose, err := db.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{Force: true})
	if err != nil {
		t.Fatalf("LeafGenerationPlan before close: %v", err)
	}
	beforeByGen := make(map[uint64]LeafGenerationPlanGeneration, len(seenGenIDs))
	for genID := range seenGenIDs {
		entry := findLeafGenerationPlanEntry(t, planBeforeClose, genID)
		if entry.State != leafGenerationStateSealed || entry.FileCount != 1 || entry.BytesLive <= 0 {
			t.Fatalf("planBeforeClose gen %d=%+v, want sealed 1-file live generation", genID, entry)
		}
		beforeByGen[genID] = entry
	}

	if err := leafLog.Close(); err != nil {
		t.Fatalf("leafLog.Close: %v", err)
	}
	leafLogClosed = true
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}
	dbClosed = true

	reopened, err := Open(openOpts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer closeNoErr(t, reopened)

	if st := reopened.State(); st == nil || st.LeafGenerations == nil {
		t.Fatal("missing reopened DBState.LeafGenerations")
	} else if leafGenerationViewHasSharedFileID(st.LeafGenerations) {
		t.Fatalf("reopened leafGenerationViewHasSharedFileID=true: %+v", st.LeafGenerations)
	}

	planAfterReopen, err := reopened.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{Force: true})
	if err != nil {
		t.Fatalf("LeafGenerationPlan after reopen: %v", err)
	}
	for genID, before := range beforeByGen {
		after := findLeafGenerationPlanEntry(t, planAfterReopen, genID)
		if after.State != leafGenerationStateSealed ||
			!reflect.DeepEqual(after.FileIDs, before.FileIDs) ||
			after.BytesTotal != before.BytesTotal ||
			after.BytesLive != before.BytesLive ||
			after.LivePages != before.LivePages {
			t.Fatalf("reopen plan mismatch for gen %d:\nbefore=%+v\nafter=%+v", genID, before, after)
		}
	}

	for i := 0; i < totalKeys; i += 29 {
		wantVer := byte(1)
		if i < overwriteKeys {
			wantVer = 2
		}
		got, getErr := reopened.Get(e4Key("packsplit", i))
		if getErr != nil {
			t.Fatalf("Get(packsplit-%d): %v", i, getErr)
		}
		if want := e4DeterministicValue(i, wantVer, valSize); !bytes.Equal(got, want) {
			t.Fatalf("Get(packsplit-%d) value mismatch", i)
		}
	}

	advanceLeafGenerationPackDurableRootHorizon(t, reopened, "e4-split-reopen-gc")
	if _, err := reopened.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{}); err != nil {
		t.Fatalf("LeafGenerationGC after reopen: %v", err)
	}
	if err := waitForPathRemoval(sourcePath, 5*time.Second); err != nil {
		t.Fatalf("waitForPathRemoval(%s): %v", sourcePath, err)
	}
}

func TestLeafGenerationPack_PrepareStableClosureAndCompactWriterHonorMaxSegmentBytes(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	db, leafLog, _, _ := e4OpenPackDB(t)
	t.Cleanup(func() {
		_ = leafLog.Close()
		_ = db.Close()
	})

	const targetSegBytes = int64(160 << 10)
	t.Cleanup(setLeafGenerationPackMaxSegmentBytesForTest(db, targetSegBytes))
	// 96 incompressible 4 KiB pages (~384 KiB) span >= 3 segments under a
	// 160 KiB cap even at the maximum K=32 (~128 KiB) grouped leaf frame size,
	// with every segment strictly <= targetSegBytes.
	pages := e4IncompressibleLeafPages(96)

	t.Run("PrepareLeafGenerationPackStableClosure", func(t *testing.T) {
		closure, err := db.PrepareLeafGenerationPackStableClosure(context.Background(), pages)
		if err != nil {
			t.Fatalf("PrepareLeafGenerationPackStableClosure: %v", err)
		}
		segs := closure.Segments()
		obs := closure.Observations()
		if len(segs) < 3 {
			_ = closure.Release()
			t.Fatalf("len(closure.Segments())=%d, want >= 3 under %d-byte cap", len(segs), targetSegBytes)
		}
		for _, seg := range segs {
			info, statErr := os.Stat(seg.Path)
			if statErr != nil {
				_ = closure.Release()
				t.Fatalf("Stat(%s): %v", seg.Path, statErr)
			}
			if info.Size() <= 0 || info.Size() > targetSegBytes {
				_ = closure.Release()
				t.Fatalf("prepared segment %s size=%d, want in (0, %d]", seg.Path, info.Size(), targetSegBytes)
			}
		}
		if obs.Segments != uint64(len(segs)) || obs.ContentSyncs < uint64(len(segs)) {
			_ = closure.Release()
			t.Fatalf("Observations=%+v, want Segments=%d ContentSyncs>=%d", obs, len(segs), len(segs))
		}
		if err := closure.Release(); err != nil {
			t.Fatalf("closure.Release: %v", err)
		}
	})

	t.Run("installCompactStorageLeafPageLogContext", func(t *testing.T) {
		db.SetLeafPageLog(nil)
		writer, handoff, err := db.installCompactStorageLeafPageLogContext(context.Background(), CompactStorageOptions{
			Mode: CompactStorageFull,
		})
		if err != nil {
			t.Fatalf("installCompactStorageLeafPageLogContext: %v", err)
		}
		if writer == nil || handoff == nil {
			t.Fatalf("writer=%v handoff=%v, want non-nil", writer, handoff)
		}
		if writer.maxSize != targetSegBytes {
			_ = handoff.cleanup()
			t.Fatalf("compact leaf writer maxSize=%d, want %d", writer.maxSize, targetSegBytes)
		}
		if _, err := writer.AppendLeafPages(pages); err != nil {
			_ = handoff.cleanup()
			t.Fatalf("writer.AppendLeafPages: %v", err)
		}
		createdIDs, err := writer.createdFileIDs()
		if err != nil {
			_ = handoff.cleanup()
			t.Fatalf("writer.createdFileIDs: %v", err)
		}
		if err := handoff.cleanup(); err != nil {
			t.Fatalf("handoff.cleanup: %v", err)
		}
		rawCreated := filterLeafGenerationRawFileIDs(createdIDs)
		if got := len(rawCreated); got < 3 {
			t.Fatalf("compact leaf writer created %d leaf segments, want >= 3 under %d-byte cap", got, targetSegBytes)
		}
		for _, rawID := range rawCreated {
			segPath := leafGenerationFallbackPath(db.dir, rawID)
			info, statErr := os.Stat(segPath)
			if statErr != nil {
				t.Fatalf("Stat(%s): %v", segPath, statErr)
			}
			if info.Size() <= 0 || info.Size() > targetSegBytes {
				t.Fatalf("compact writer segment %s size=%d, want in (0, %d]", segPath, info.Size(), targetSegBytes)
			}
		}
	})
}

func TestLeafGenerationManifest_PromotedPackFilesRegisterDistinctSealedAndInterleaveBySeq(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{Dir: dir, IndexOuterLeavesInValueLog: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, db)

	leafDir := LeafLogDirPath(dir)
	makeSeg := func(seq uint32) (uint32, uint32) {
		_, fid := createLeafGenerationTestSegment(t, leafDir, rewriteLeafLogLaneID, seq)
		return fid, page.ValueLogSegmentID(fid)
	}

	fid10, raw10 := makeSeg(10)
	if err := db.noteLeafGenerationWritableFileID(fid10, 20); err != nil {
		t.Fatalf("noteLeafGenerationWritableFileID(10): %v", err)
	}

	// Queue same-epoch normal foreground pending files (seq 11, 12 at commitSeq=30)
	// AND a normal pending file (seq 13 at commitSeq=32 — identical commitSeq to
	// promoted pack files seq 14, 15, 16!).
	// Interleaved ascending-seq processing must:
	//   1. Co-group normal writable [11, 12] into one generation (later sealed by 13).
	//   2. Register normal writable [13] BEFORE higher-seq promoted pack [14, 15, 16]
	//      so [14..16] never suppress [13] via maxNonDeletedRecoveredSeq() AND
	//      never co-group with [13] despite sharing commitSeq=32!
	//   3. Register promoted pack [14], [15], [16] as 3 distinct sealed 1-file
	//      generations while leaving [13] as CurrentGenerationID (writable),
	//      and return all sealed + promoted files in staged.rawFileIDs.
	fid11, raw11 := makeSeg(11)
	fid12, raw12 := makeSeg(12)
	fid13, raw13 := makeSeg(13)
	_, raw14 := makeSeg(14)
	_, raw15 := makeSeg(15)
	_, raw16 := makeSeg(16)

	db.queueLeafGenerationWritableFileIDAtCommit(fid11, 30)
	db.queueLeafGenerationWritableFileIDAtCommit(fid12, 30)
	db.queueLeafGenerationWritableFileIDAtCommit(fid13, 32)

	// Pass promotedPackFileIDs in reverse order to also verify seq sorting.
	staged, err := db.stagedLeafGenerationManifestWithPendingResultAndLimit(
		db.leafGenerationManifest,
		0,
		32,
		nil,
		raw16, raw14, raw15,
	)
	if err != nil {
		t.Fatalf("stagedLeafGenerationManifestWithPendingResultAndLimit: %v", err)
	}
	if !staged.changed {
		t.Fatal("expected staged manifest change")
	}
	if err := validateLeafGenerationManifest(staged.manifest); err != nil {
		t.Fatalf("validateLeafGenerationManifest: %v", err)
	}

	gen11 := findLeafGenerationByFileID(t, staged.manifest, raw11)
	if gen11.State != leafGenerationStateSealed || !reflect.DeepEqual(gen11.FileIDs, []uint32{raw11, raw12}) {
		t.Fatalf("same-epoch writable gen11=%+v, want sealed [%d %d]", gen11, raw11, raw12)
	}

	gen13 := findLeafGenerationByFileID(t, staged.manifest, raw13)
	if gen13.State != leafGenerationStateWritable || !reflect.DeepEqual(gen13.FileIDs, []uint32{raw13}) {
		t.Fatalf("normal writable gen13=%+v, want writable [%d]", gen13, raw13)
	}
	if staged.manifest.CurrentGenerationID != gen13.GenerationID {
		t.Fatalf("CurrentGenerationID=%d, want %d (gen13)", staged.manifest.CurrentGenerationID, gen13.GenerationID)
	}

	packGenIDs := make(map[uint64]struct{}, 3)
	for _, rawPack := range []uint32{raw14, raw15, raw16} {
		g := findLeafGenerationByFileID(t, staged.manifest, rawPack)
		if g.State != leafGenerationStateSealed || !reflect.DeepEqual(g.FileIDs, []uint32{rawPack}) {
			t.Fatalf("promoted pack raw=%d gen=%+v, want distinct sealed 1-file generation", rawPack, g)
		}
		if _, dup := packGenIDs[g.GenerationID]; dup {
			t.Fatalf("duplicate GenerationID=%d across promoted pack files", g.GenerationID)
		}
		packGenIDs[g.GenerationID] = struct{}{}
	}

	for _, wantRaw := range []uint32{raw10, raw11, raw12, raw14, raw15, raw16} {
		if !slices.Contains(staged.rawFileIDs, wantRaw) {
			t.Fatalf("staged.rawFileIDs=%v missing sealed/promoted rawFileID %d", staged.rawFileIDs, wantRaw)
		}
	}

	// Single-file promoted pack cases:
	//   (a) [fg_seq17 (commit=40), pack_seq18 (commit=40, 1 promoted file)] must
	//       keep fg_seq17 as CurrentGenerationID (writable) and register pack_seq18
	//       as a distinct sealed 1-file generation.
	//   (b) [pack_seq19 (commit=41, 1 promoted file), fg_seq20 (commit=0 -> 41)]
	//       must register pack_seq19 as a distinct sealed 1-file generation and
	//       fg_seq20 as CurrentGenerationID (writable) without co-grouping!
	fid17, raw17 := makeSeg(17)
	_, raw18 := makeSeg(18)
	db.clearLeafGenerationPendingFileIDs(staged.pendingFileIDs)
	db.queueLeafGenerationWritableFileIDAtCommit(fid17, 40)
	stagedSingleAfter, err := db.stagedLeafGenerationManifestWithPendingResultAndLimit(
		staged.manifest,
		0,
		40,
		nil,
		raw18,
	)
	if err != nil {
		t.Fatalf("stagedSingleAfter: %v", err)
	}
	if err := validateLeafGenerationManifest(stagedSingleAfter.manifest); err != nil {
		t.Fatalf("validateLeafGenerationManifest(stagedSingleAfter): %v", err)
	}
	gen17 := findLeafGenerationByFileID(t, stagedSingleAfter.manifest, raw17)
	if gen17.State != leafGenerationStateWritable || !reflect.DeepEqual(gen17.FileIDs, []uint32{raw17}) || stagedSingleAfter.manifest.CurrentGenerationID != gen17.GenerationID {
		t.Fatalf("gen17=%+v current=%d, want writable CurrentGenerationID [%d]", gen17, stagedSingleAfter.manifest.CurrentGenerationID, raw17)
	}
	gen18 := findLeafGenerationByFileID(t, stagedSingleAfter.manifest, raw18)
	if gen18.State != leafGenerationStateSealed || !reflect.DeepEqual(gen18.FileIDs, []uint32{raw18}) || gen18.GenerationID == gen17.GenerationID {
		t.Fatalf("gen18=%+v, want distinct sealed 1-file generation [%d]", gen18, raw18)
	}

	_, raw19 := makeSeg(19)
	fid20, raw20 := makeSeg(20)
	db.clearLeafGenerationPendingFileIDs(stagedSingleAfter.pendingFileIDs)
	db.queueLeafGenerationWritableFileID(fid20) // commitSeq=0 -> resolves to 41
	stagedSingleBefore, err := db.stagedLeafGenerationManifestWithPendingResultAndLimit(
		stagedSingleAfter.manifest,
		0,
		41,
		nil,
		raw19,
	)
	if err != nil {
		t.Fatalf("stagedSingleBefore: %v", err)
	}
	if err := validateLeafGenerationManifest(stagedSingleBefore.manifest); err != nil {
		t.Fatalf("validateLeafGenerationManifest(stagedSingleBefore): %v", err)
	}
	gen19 := findLeafGenerationByFileID(t, stagedSingleBefore.manifest, raw19)
	if gen19.State != leafGenerationStateSealed || !reflect.DeepEqual(gen19.FileIDs, []uint32{raw19}) {
		t.Fatalf("gen19=%+v, want distinct sealed 1-file generation [%d]", gen19, raw19)
	}
	gen20 := findLeafGenerationByFileID(t, stagedSingleBefore.manifest, raw20)
	if gen20.State != leafGenerationStateWritable || !reflect.DeepEqual(gen20.FileIDs, []uint32{raw20}) || stagedSingleBefore.manifest.CurrentGenerationID != gen20.GenerationID || gen20.GenerationID == gen19.GenerationID {
		t.Fatalf("gen20=%+v current=%d, want distinct writable CurrentGenerationID [%d]", gen20, stagedSingleBefore.manifest.CurrentGenerationID, raw20)
	}
}

func TestCompactStorageFull_DefaultOptionsSelectsOversizeLeafGenerationOverSmallTrickle(t *testing.T) {
	norm := normalizeCompactStorageOptions(CompactStorageOptions{})
	if norm.LeafPackMaxBytesToCopyPerPass != defaultCompactStorageLeafPackMaxBytesToCopyPerPass {
		t.Fatalf("normalized LeafPackMaxBytesToCopyPerPass=%d, want %d",
			norm.LeafPackMaxBytesToCopyPerPass, defaultCompactStorageLeafPackMaxBytesToCopyPerPass)
	}
	// Normalization must remain idempotent across settle/refresh re-normalizations.
	normTwice := normalizeCompactStorageOptions(norm)
	fromPlan := compactStorageLeafPackFromPlanOptions(normTwice, nil, nil)
	if !fromPlan.allowSingleOversize {
		t.Fatalf("allowSingleOversize=false after normalizeCompactStorageOptions(CompactStorageOptions{}), want true")
	}

	oversize350 := LeafGenerationPlanGeneration{
		GenerationID: 10,
		State:        leafGenerationStateSealed,
		BytesTotal:   700 << 20,
		BytesLive:    350 << 20,
		BytesDead:    350 << 20,
		BytesToCopy:  350 << 20,
		LivePages:    (350 << 20) / page.PageSize,
		Eligible:     true,
	}
	trickle4 := LeafGenerationPlanGeneration{
		GenerationID: 11,
		State:        leafGenerationStateSealed,
		BytesTotal:   16 << 20,
		BytesLive:    12 << 20,
		BytesDead:    4 << 20,
		BytesToCopy:  12 << 20,
		LivePages:    (12 << 20) / page.PageSize,
		Eligible:     true,
	}
	oversize450 := LeafGenerationPlanGeneration{
		GenerationID: 12,
		State:        leafGenerationStateSealed,
		BytesTotal:   800 << 20,
		BytesLive:    350 << 20,
		BytesDead:    450 << 20,
		BytesToCopy:  350 << 20,
		LivePages:    (350 << 20) / page.PageSize,
		Eligible:     true,
	}

	for _, order := range []struct {
		name  string
		cands []LeafGenerationPlanGeneration
		want  uint64
		dead  int64
	}{
		{
			name:  "oversize_before_trickle",
			cands: []LeafGenerationPlanGeneration{oversize350, trickle4},
			want:  10,
			dead:  350 << 20,
		},
		{
			name:  "trickle_before_oversize",
			cands: []LeafGenerationPlanGeneration{trickle4, oversize350},
			want:  10,
			dead:  350 << 20,
		},
		{
			name:  "best_oversize_selected_among_multiple_oversize_and_trickle",
			cands: []LeafGenerationPlanGeneration{oversize350, trickle4, oversize450},
			want:  12,
			dead:  450 << 20,
		},
	} {
		for _, maxGens := range []int{0, 1, 4} {
			t.Run(fmt.Sprintf("%s/maxGens=%d", order.name, maxGens), func(t *testing.T) {
				var totalDead int64
				for _, c := range order.cands {
					totalDead += c.BytesDead
				}
				plan := LeafGenerationPlan{
					Admission:            leafGenerationPlanAdmissionEligible,
					Generations:          order.cands,
					Candidates:           order.cands,
					ExpectedReclaimBytes: totalDead,
				}
				opts := normTwice
				opts.LeafPackMaxGenerationsPerPass = maxGens
				fp := compactStorageLeafPackFromPlanOptions(opts, nil, nil)
				selOpts := leafGenerationPackFromPlanSelectOptions(fp)

				sel, err := SelectLeafGenerationPackCandidates(plan, selOpts)
				if err != nil {
					t.Fatalf("SelectLeafGenerationPackCandidates: %v", err)
				}
				if !reflect.DeepEqual(sel.GenerationIDs, []uint64{order.want}) {
					t.Fatalf("selected GenerationIDs=%v, want [%d]", sel.GenerationIDs, order.want)
				}
				if sel.ExpectedReclaimBytes != order.dead {
					t.Fatalf("ExpectedReclaimBytes=%d, want %d", sel.ExpectedReclaimBytes, order.dead)
				}

				debtGens, debtBytes, err := compactStorageLeafPackDebtFromPlan(plan, fp)
				if err != nil {
					t.Fatalf("compactStorageLeafPackDebtFromPlan: %v", err)
				}
				if debtGens != 1 || debtBytes != order.dead {
					t.Fatalf("debt=(%d, %d), want (1, %d)", debtGens, debtBytes, order.dead)
				}
			})
		}
	}

	// An oversize low-yield generation that fails individual thresholds must NOT
	// override an actionable in-budget candidate, and a multi-generation in-budget
	// batch with MORE dead bytes must still win over a smaller-dead oversize gen.
	t.Run("low_yield_oversize_ignored_and_higher_dead_in_budget_batch_wins", func(t *testing.T) {
		lowYieldOversize := LeafGenerationPlanGeneration{
			GenerationID: 20,
			State:        leafGenerationStateSealed,
			BytesTotal:   700 << 20,
			BytesLive:    698 << 20,
			BytesDead:    2 << 20, // ~2,865 PPM < 10,000 PPM default floor
			BytesToCopy:  698 << 20,
			Eligible:     true,
		}
		for _, maxGens := range []int{0, 1, 4} {
			opts := normTwice
			opts.LeafPackMaxGenerationsPerPass = maxGens
			selOpts := leafGenerationPackFromPlanSelectOptions(compactStorageLeafPackFromPlanOptions(opts, nil, nil))
			plan := LeafGenerationPlan{
				Admission:            leafGenerationPlanAdmissionEligible,
				Candidates:           []LeafGenerationPlanGeneration{lowYieldOversize, trickle4},
				ExpectedReclaimBytes: lowYieldOversize.BytesDead + trickle4.BytesDead,
			}
			sel, err := SelectLeafGenerationPackCandidates(plan, selOpts)
			if err != nil {
				t.Fatalf("maxGens=%d low-yield oversize SelectLeafGenerationPackCandidates: %v", maxGens, err)
			}
			if !reflect.DeepEqual(sel.GenerationIDs, []uint64{trickle4.GenerationID}) {
				t.Fatalf("maxGens=%d selected=%v, want [%d]", maxGens, sel.GenerationIDs, trickle4.GenerationID)
			}
		}

		inBudgetA := LeafGenerationPlanGeneration{
			GenerationID: 30, State: leafGenerationStateSealed,
			BytesTotal: 220 << 20, BytesLive: 100 << 20, BytesDead: 120 << 20, BytesToCopy: 100 << 20, Eligible: true,
		}
		inBudgetB := LeafGenerationPlanGeneration{
			GenerationID: 31, State: leafGenerationStateSealed,
			BytesTotal: 220 << 20, BytesLive: 100 << 20, BytesDead: 120 << 20, BytesToCopy: 100 << 20, Eligible: true,
		}
		smallerDeadOversize := LeafGenerationPlanGeneration{
			GenerationID: 32, State: leafGenerationStateSealed,
			BytesTotal: 480 << 20, BytesLive: 300 << 20, BytesDead: 180 << 20, BytesToCopy: 300 << 20, Eligible: true,
		}
		for _, maxGens := range []int{0, 4} {
			opts := normTwice
			opts.LeafPackMaxGenerationsPerPass = maxGens
			selOpts := leafGenerationPackFromPlanSelectOptions(compactStorageLeafPackFromPlanOptions(opts, nil, nil))
			plan := LeafGenerationPlan{
				Admission:            leafGenerationPlanAdmissionEligible,
				Candidates:           []LeafGenerationPlanGeneration{smallerDeadOversize, inBudgetA, inBudgetB},
				ExpectedReclaimBytes: smallerDeadOversize.BytesDead + inBudgetA.BytesDead + inBudgetB.BytesDead,
			}
			sel, err := SelectLeafGenerationPackCandidates(plan, selOpts)
			if err != nil {
				t.Fatalf("maxGens=%d higher-dead batch SelectLeafGenerationPackCandidates: %v", maxGens, err)
			}
			if !reflect.DeepEqual(sel.GenerationIDs, []uint64{30, 31}) {
				t.Fatalf("maxGens=%d selected=%v, want [30 31] (240 MiB dead > 180 MiB dead)", maxGens, sel.GenerationIDs)
			}
		}
	})

	// End-to-end CompactStorageFull run verifying split 1-file sealed outputs +
	// convergence to 0 leaf-pack debt.
	t.Run("e2e_compact_storage_full_converges_and_splits_pack_outputs", func(t *testing.T) {
		requireLeafGenerationPackPromotionSupport(t)
		db, leafLog, dir, _ := e4OpenPackDB(t)
		t.Cleanup(func() {
			_ = leafLog.Close()
			_ = db.Close()
		})
		const targetSegBytes = int64(256 << 10)
		t.Cleanup(setLeafGenerationPackMaxSegmentBytesForTest(db, targetSegBytes))

		e4WriteKeyRange(t, db, "big", 0, 8000, 1, 128)
		if err := leafLog.rotateLeaf(); err != nil {
			t.Fatalf("rotateLeaf big: %v", err)
		}
		e4WriteKeyRange(t, db, "big", 0, 4000, 2, 128)
		e4WriteKeyRange(t, db, "small", 0, 800, 1, 128)
		if err := leafLog.rotateLeaf(); err != nil {
			t.Fatalf("rotateLeaf small: %v", err)
		}
		e4WriteKeyRange(t, db, "small", 0, 400, 2, 128)
		db.SetLeafPageLog(nil)

		stats, err := db.CompactStorage(context.Background(), CompactStorageOptions{})
		if err != nil {
			t.Fatalf("CompactStorage: %v", err)
		}
		if stats.RemainingDebt.LeafPackGenerations != 0 || stats.RemainingDebt.LeafPackBytes != 0 {
			t.Fatalf("RemainingDebt=%+v, want 0 leaf-pack debt", stats.RemainingDebt)
		}
		var createdTotal int
		manifest := loadLeafGenerationManifestOrFatal(t, dir)
		for _, run := range stats.LeafGenerationPacks {
			if !run.Ran {
				continue
			}
			for _, rawID := range run.Pack.CreatedFileIDs {
				createdTotal++
				gen := findLeafGenerationByFileID(t, manifest, rawID)
				if gen.State != leafGenerationStateSealed || len(gen.FileIDs) != 1 {
					t.Fatalf("CompactStorage created pack raw=%d gen=%+v, want sealed 1-file generation", rawID, gen)
				}
			}
		}
		if createdTotal < 2 {
			t.Fatalf("createdTotal=%d split pack files across CompactStorage, want >= 2", createdTotal)
		}
	})
}

func TestCompactStoragePlan_ExplicitCopyCapEliminatesPhantomLeafPackDebt(t *testing.T) {
	// Unit verification: explicit LeafPackMaxBytesToCopyPerPass > 0 (including
	// an explicit 256 MiB equal to defaultCompactStorageLeafPackMaxBytesToCopyPerPass)
	// disables allowSingleOversize and reports 0 actionable debt on copy-limit rejection.
	oversize := LeafGenerationPlanGeneration{
		GenerationID: 1,
		State:        leafGenerationStateSealed,
		BytesTotal:   700 << 20,
		BytesLive:    350 << 20,
		BytesDead:    350 << 20,
		BytesToCopy:  350 << 20,
		LivePages:    (350 << 20) / page.PageSize,
		Eligible:     true,
	}
	plan := LeafGenerationPlan{
		Admission:            leafGenerationPlanAdmissionEligible,
		Generations:          []LeafGenerationPlanGeneration{oversize},
		Candidates:           []LeafGenerationPlanGeneration{oversize},
		ExpectedReclaimBytes: oversize.BytesDead,
	}

	for _, explicitCap := range []int64{64 << 20, defaultCompactStorageLeafPackMaxBytesToCopyPerPass} {
		opts := normalizeCompactStorageOptions(CompactStorageOptions{
			Mode:                          CompactStorageFull,
			LeafPackMaxBytesToCopyPerPass: explicitCap,
		})
		fp := compactStorageLeafPackFromPlanOptions(opts, nil, nil)
		if fp.allowSingleOversize {
			t.Fatalf("explicitCap=%d allowSingleOversize=true, want false", explicitCap)
		}
		_, selErr := SelectLeafGenerationPackCandidates(plan, leafGenerationPackFromPlanSelectOptions(fp))
		if !errors.Is(selErr, errLeafGenerationPackSelectionCopyLimit) {
			t.Fatalf("explicitCap=%d SelectLeafGenerationPackCandidates err=%v, want errLeafGenerationPackSelectionCopyLimit", explicitCap, selErr)
		}
		gens, bytesDebt, err := compactStorageLeafPackDebtFromPlan(plan, fp)
		if err != nil {
			t.Fatalf("explicitCap=%d compactStorageLeafPackDebtFromPlan: %v", explicitCap, err)
		}
		if gens != 0 || bytesDebt != 0 {
			t.Fatalf("explicitCap=%d phantom copy-limit debt=(%d, %d), want (0, 0)", explicitCap, gens, bytesDebt)
		}
	}

	// End-to-end DB.CompactStoragePlan + DB.CompactStorage with an explicit
	// copy cap smaller than the only sealed candidate's BytesToCopy.
	requireLeafGenerationPackPromotionSupport(t)
	db, leafLog, _, _ := e4OpenPackDB(t)
	t.Cleanup(func() {
		_ = leafLog.Close()
		_ = db.Close()
	})

	e4WriteKeyRange(t, db, "explicitcap", 0, 2000, 1, 128)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	e4WriteKeyRange(t, db, "explicitcap", 0, 1000, 2, 128)
	db.SetLeafPageLog(nil)

	explicitOpts := CompactStorageOptions{
		Mode:                          CompactStorageFull,
		LeafPackMaxBytesToCopyPerPass: 16 << 10, // 16 KiB < ~120+ KiB live bytes
	}
	planStats, err := db.CompactStoragePlan(context.Background(), explicitOpts)
	if err != nil {
		t.Fatalf("CompactStoragePlan: %v", err)
	}
	if planStats.LeafGenerationPlan.Admission != leafGenerationPlanAdmissionEligible || len(planStats.LeafGenerationPlan.Candidates) == 0 {
		t.Fatalf("expected eligible raw leaf generation plan before copy-limit filter, got %+v", planStats.LeafGenerationPlan)
	}
	if planStats.RemainingDebt.LeafPackGenerations != 0 || planStats.RemainingDebt.LeafPackBytes != 0 {
		t.Fatalf("CompactStoragePlan RemainingDebt=(%d, %d), want (0, 0) when all candidates exceed explicit copy cap",
			planStats.RemainingDebt.LeafPackGenerations, planStats.RemainingDebt.LeafPackBytes)
	}

	runStats, err := db.CompactStorage(context.Background(), explicitOpts)
	if err != nil {
		t.Fatalf("CompactStorage: %v", err)
	}
	if len(runStats.LeafGenerationPacks) == 0 || runStats.LeafGenerationPacks[0].Ran {
		t.Fatalf("expected explicit copy cap to skip leaf pack cleanly, got %+v", runStats.LeafGenerationPacks)
	}
	if runStats.RemainingDebt.LeafPackGenerations != 0 || runStats.RemainingDebt.LeafPackBytes != 0 {
		t.Fatalf("CompactStorage RemainingDebt=(%d, %d), want (0, 0)",
			runStats.RemainingDebt.LeafPackGenerations, runStats.RemainingDebt.LeafPackBytes)
	}
}
