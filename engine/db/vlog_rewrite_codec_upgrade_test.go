package db

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"treedb.dev/engine/page"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/transactionowner"
	"treedb.dev/internal/valuelog"
)

type scannedSegmentFrameStats struct {
	codecCounts      map[valuelog.BlockCodec]int
	maxZSTDMultiRaw  int
	zstdMultiFrames  int
	zstdSingleFrames int
}

func scanValueLogSegmentCodecStats(t *testing.T, path string) scannedSegmentFrameStats {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open segment %s: %v", path, err)
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("stat segment %s: %v", path, err)
	}
	size := info.Size()
	stats := scannedSegmentFrameStats{
		codecCounts: make(map[valuelog.BlockCodec]int),
	}
	const recordFlagGrouped byte = 1 << 0
	var (
		recordHeader [valuelog.HeaderSize]byte
		frameHeader  [valuelog.FrameHeaderSize]byte
		off          int64
	)
	for off+int64(valuelog.HeaderSize) <= size {
		if _, err := f.ReadAt(recordHeader[:], off); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				break
			}
			t.Fatalf("ReadAt record header %s@%d: %v", path, off, err)
		}
		if recordHeader[4] != valuelog.Version {
			t.Fatalf("unexpected record version %d in %s@%d", recordHeader[4], path, off)
		}
		bodyLen := int64(binary.LittleEndian.Uint32(recordHeader[16:20]))
		if off+int64(valuelog.HeaderSize)+bodyLen > size {
			break
		}
		if recordHeader[5]&recordFlagGrouped != 0 && bodyLen >= int64(valuelog.FrameHeaderSize) {
			if _, err := f.ReadAt(frameHeader[:], off+int64(valuelog.HeaderSize)); err != nil {
				t.Fatalf("ReadAt frame header %s@%d: %v", path, off, err)
			}
			if frameHeader[0] == valuelog.FrameVersion && frameHeader[1]&valuelog.FrameFlagCompressed != 0 {
				codec := valuelog.BlockCodec(frameHeader[3])
				stats.codecCounts[codec]++
				k := int(frameHeader[2])
				if codec == valuelog.BlockCodecZSTD || codec == valuelog.BlockCodecZSTDByteSplit4 {
					// Offsets table follows FrameHeaderSize + k*8 (RIDs), length (k+1)*4.
					offsOff := off + int64(valuelog.HeaderSize+valuelog.FrameHeaderSize) + int64(k*8)
					var lastOffBuf [4]byte
					if _, err := f.ReadAt(lastOffBuf[:], offsOff+int64(k*4)); err == nil {
						rawBytes := int(binary.LittleEndian.Uint32(lastOffBuf[:]))
						if k > 1 {
							stats.zstdMultiFrames++
							if rawBytes > stats.maxZSTDMultiRaw {
								stats.maxZSTDMultiRaw = rawBytes
							}
						} else {
							stats.zstdSingleFrames++
						}
					}
				}
			}
		}
		off += int64(valuelog.HeaderSize) + bodyLen
	}
	return stats
}

func makeCompressibleValue(seed int, size int) []byte {
	pattern := []byte(fmt.Sprintf("treedb-w9-codec-upgrade-seed-%04d-compressible-payload-block-", seed))
	out := make([]byte, 0, size)
	for len(out) < size {
		rem := size - len(out)
		if rem >= len(pattern) {
			out = append(out, pattern...)
		} else {
			out = append(out, pattern[:rem]...)
		}
	}
	return out
}

func makeIncompressibleValue(seed int, size int) []byte {
	out := make([]byte, 0, size)
	var counter uint64
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[0:8], uint64(seed))
	for len(out) < size {
		binary.LittleEndian.PutUint64(buf[8:16], counter)
		sum := sha256.Sum256(buf[:])
		rem := size - len(out)
		if rem >= len(sum) {
			out = append(out, sum[:]...)
		} else {
			out = append(out, sum[:rem]...)
		}
		counter++
	}
	return out
}

func writeCustomValueLogSegment(
	t *testing.T,
	dir string,
	lane uint32,
	seq uint32,
	codec valuelog.BlockCodec,
	compress bool,
	startRID uint64,
	values [][]byte,
) (uint32, string, []page.ValuePtr) {
	t.Helper()
	vlogDir := ValueLogDirPath(dir)
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll %s: %v", vlogDir, err)
	}
	fileID, err := valuelog.EncodeFileID(lane, seq)
	if err != nil {
		t.Fatalf("EncodeFileID(%d,%d): %v", lane, seq, err)
	}
	path := filepath.Join(vlogDir, fmt.Sprintf("value-l%d-%06d.log", lane, seq))
	w, err := valuelog.NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter(%s): %v", path, err)
	}
	w.SetBlockCompression(codec, compress)
	w.SetEncodeSampleStride(0)

	ptrs := make([]page.ValuePtr, 0, len(values))
	const frameK = 8
	for i := 0; i < len(values); i += frameK {
		end := i + frameK
		if end > len(values) {
			end = len(values)
		}
		recs := make([]valuelog.Record, end-i)
		for j := i; j < end; j++ {
			recs[j-i] = valuelog.Record{
				RID:   startRID + uint64(j),
				Value: values[j],
			}
		}
		dst := make([]page.ValuePtr, len(recs))
		if _, _, err := w.AppendFrameWithStatsInto(0, nil, recs, dst); err != nil {
			_ = w.Close()
			t.Fatalf("AppendFrameWithStatsInto: %v", err)
		}
		ptrs = append(ptrs, dst...)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("writer.Close: %v", err)
	}
	return fileID, path, ptrs
}

func commitPointersToDB(t *testing.T, d *DB, keys [][]byte, ptrs []page.ValuePtr) {
	t.Helper()
	b := d.NewBatch()
	defer func() { _ = b.Close() }()
	pb, ok := b.(interface {
		SetPointer(key []byte, ptr page.ValuePtr) error
	})
	if !ok {
		t.Fatalf("batch %T does not implement SetPointer", b)
	}
	for i := range keys {
		if err := pb.SetPointer(keys[i], ptrs[i]); err != nil {
			t.Fatalf("SetPointer(%d): %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
}

func TestValueLogRewriteBlockCodecFromOptions(t *testing.T) {
	tests := []struct {
		name        string
		compression ValueLogCompressionMode
		autoPolicy  ValueLogAutoPolicy
		configured  ValueLogBlockCodec
		want        valuelog.BlockCodec
	}{
		{"default_auto_balanced", 0, ValueLogAutoBalanced, ValueLogBlockSnappy, valuelog.BlockCodecZSTD},
		{"auto_balanced_default_codec", ValueLogCompressionAuto, ValueLogAutoBalanced, ValueLogBlockSnappy, valuelog.BlockCodecZSTD},
		{"auto_size_default_codec", ValueLogCompressionAuto, ValueLogAutoSize, ValueLogBlockSnappy, valuelog.BlockCodecZSTD},
		{"auto_throughput_default_codec", ValueLogCompressionAuto, ValueLogAutoThroughput, ValueLogBlockSnappy, valuelog.BlockCodecSnappy},
		{"auto_explicit_lz4", ValueLogCompressionAuto, ValueLogAutoBalanced, ValueLogBlockLZ4, valuelog.BlockCodecLZ4},
		{"auto_explicit_minlz", ValueLogCompressionAuto, ValueLogAutoBalanced, ValueLogBlockMinLZ, valuelog.BlockCodecMinLZ},
		{"auto_explicit_zstd", ValueLogCompressionAuto, ValueLogAutoThroughput, ValueLogBlockZSTD, valuelog.BlockCodecZSTD},
		{"block_snappy", ValueLogCompressionBlock, ValueLogAutoBalanced, ValueLogBlockSnappy, valuelog.BlockCodecSnappy},
		{"block_zstd", ValueLogCompressionBlock, ValueLogAutoBalanced, ValueLogBlockZSTD, valuelog.BlockCodecZSTD},
		{"block_minlz", ValueLogCompressionBlock, ValueLogAutoBalanced, ValueLogBlockMinLZ, valuelog.BlockCodecMinLZ},
		{"dict_snappy", ValueLogCompressionDict, ValueLogAutoBalanced, ValueLogBlockSnappy, valuelog.BlockCodecSnappy},
		{"off_snappy", ValueLogCompressionOff, ValueLogAutoBalanced, ValueLogBlockSnappy, valuelog.BlockCodecSnappy},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := valueLogRewriteBlockCodecFromOptions(tc.compression, tc.autoPolicy, tc.configured)
			if got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestValueLogRewritePlan_CodecUpgradeToZSTD(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
		ValueLog: ValueLogOptions{
			Compression:      ValueLogCompressionAuto,
			AutoPolicy:       ValueLogAutoBalanced,
			PointerThreshold: 1,
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	makeVals := func(base, count int, raw bool) [][]byte {
		vals := make([][]byte, count)
		for i := 0; i < count; i++ {
			if raw {
				vals[i] = makeIncompressibleValue(base+i, 4096)
			} else {
				vals[i] = makeCompressibleValue(base+i, 4096)
			}
		}
		return vals
	}
	makeKeys := func(prefix string, count int) [][]byte {
		keys := make([][]byte, count)
		for i := 0; i < count; i++ {
			keys[i] = []byte(fmt.Sprintf("%s-%04d", prefix, i))
		}
		return keys
	}

	// Lane 0:
	//   seq 1: 100%-live MinLZ (eligible, oldest)
	//   seq 2: 100%-live MinLZ (eligible, newer)
	//   seq 3: 100%-live ZSTD (already ZSTD, NOT eligible)
	//   seq 4: 100%-live incompressible/raw (no compressed MinLZ frames, NOT eligible)
	//   seq 5: 50%-stale ZSTD (stale-eligible, NOT codec-upgrade)
	//   seq 6: 100%-live MinLZ (will be active/current on lane 0 -> skipped)
	seg1ID, seg1Path, ptrs1 := writeCustomValueLogSegment(t, dir, 0, 1, valuelog.BlockCodecMinLZ, true, 100, makeVals(100, 16, false))
	seg2ID, seg2Path, ptrs2 := writeCustomValueLogSegment(t, dir, 0, 2, valuelog.BlockCodecMinLZ, true, 200, makeVals(200, 16, false))
	seg3ID, _, ptrs3 := writeCustomValueLogSegment(t, dir, 0, 3, valuelog.BlockCodecZSTD, true, 300, makeVals(300, 16, false))
	seg4ID, _, ptrs4 := writeCustomValueLogSegment(t, dir, 0, 4, valuelog.BlockCodecMinLZ, false, 400, makeVals(400, 16, true))
	seg5ID, seg5Path, ptrs5 := writeCustomValueLogSegment(t, dir, 0, 5, valuelog.BlockCodecZSTD, true, 500, makeVals(500, 16, false))
	seg6ID, _, ptrs6 := writeCustomValueLogSegment(t, dir, 0, 6, valuelog.BlockCodecMinLZ, true, 600, makeVals(600, 16, false))

	// Make segments 1..5 old enough for age tests.
	oldTime := time.Now().Add(-2 * time.Hour)
	for _, p := range []string{seg1Path, seg2Path, seg5Path} {
		if err := os.Chtimes(p, oldTime, oldTime); err != nil {
			t.Fatalf("Chtimes(%s): %v", p, err)
		}
	}

	if err := d.valueLogManager.Refresh(); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if err := d.publishValueLogSetNoRefresh(); err != nil {
		t.Fatalf("publishValueLogSetNoRefresh: %v", err)
	}

	commitPointersToDB(t, d, makeKeys("s1", 16), ptrs1)
	commitPointersToDB(t, d, makeKeys("s2", 16), ptrs2)
	commitPointersToDB(t, d, makeKeys("s3", 16), ptrs3)
	commitPointersToDB(t, d, makeKeys("s4", 16), ptrs4)
	// Commit only half of seg5 so seg5 is ~50% stale.
	commitPointersToDB(t, d, makeKeys("s5", 8), ptrs5[:8])
	commitPointersToDB(t, d, makeKeys("s6", 16), ptrs6)

	// 1. CodecUpgradeToZSTD=false with high stale ratio: only seg5 is selected.
	planOff, err := d.ValueLogRewritePlan(context.Background(), ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio: 0.30,
		MinSegmentStaleBytes: 1,
		CodecUpgradeToZSTD:   false,
	})
	if err != nil {
		t.Fatalf("ValueLogRewritePlan(off): %v", err)
	}
	if len(planOff.SourceFileIDs) != 1 || planOff.SourceFileIDs[0] != seg5ID {
		t.Fatalf("planOff.SourceFileIDs = %v, want [%d]", planOff.SourceFileIDs, seg5ID)
	}
	if planOff.CodecUpgradeSegments != 0 || planOff.CodecUpgradeBytes != 0 {
		t.Fatalf("planOff codec upgrade = (%d, %d), want (0, 0)", planOff.CodecUpgradeSegments, planOff.CodecUpgradeBytes)
	}

	// 2. CodecUpgradeToZSTD=true under TierColdCompact (ObjectiveNetBytesCold):
	// seg1, seg2 (MinLZ) + seg5 (stale) selected; seg3 (already ZSTD), seg4
	// (raw), seg6 (active highest seq in lane 0) excluded.
	// CP6 (#1177, 6a802326): at TierGen1WarmRewrite, GoalAuto uses
	// ObjectiveBalanced where LZ4 legitimately beats MinLZ and ZSTD on this
	// compressible pattern; cold ZSTD upgrades run at TierColdCompact.
	planOn, err := d.ValueLogRewritePlan(context.Background(), ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio: 0.30,
		MinSegmentStaleBytes: 1,
		CodecUpgradeToZSTD:   true,
		compressionTier:      compresspolicy.TierColdCompact,
	})
	if err != nil {
		t.Fatalf("ValueLogRewritePlan(on): %v", err)
	}
	wantIDs := map[uint32]bool{seg1ID: true, seg2ID: true, seg5ID: true}
	if len(planOn.SourceFileIDs) != len(wantIDs) {
		t.Fatalf("planOn.SourceFileIDs = %v, want seg1=%d seg2=%d seg5=%d (excluded seg3=%d seg4=%d seg6=%d)",
			planOn.SourceFileIDs, seg1ID, seg2ID, seg5ID, seg3ID, seg4ID, seg6ID)
	}
	for _, id := range planOn.SourceFileIDs {
		if !wantIDs[id] {
			t.Fatalf("unexpected selected segment %d in %v", id, planOn.SourceFileIDs)
		}
	}
	if planOn.CodecUpgradeSegments != 2 || planOn.CodecUpgradeBytes <= 0 {
		t.Fatalf("planOn codec upgrade = (%d, %d), want (2, >0)", planOn.CodecUpgradeSegments, planOn.CodecUpgradeBytes)
	}
	for _, seg := range planOn.SelectedSegments {
		wantUpgrade := seg.FileID == seg1ID || seg.FileID == seg2ID
		if seg.CodecUpgradeEligible != wantUpgrade {
			t.Fatalf("segment %d CodecUpgradeEligible=%v, want %v", seg.FileID, seg.CodecUpgradeEligible, wantUpgrade)
		}
	}

	// 3. Ranking check: MaxSourceSegments=1 must pick real stale seg5 ahead of 0%-stale MinLZ seg1/seg2.
	planTop1, err := d.ValueLogRewritePlan(context.Background(), ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio: 0.30,
		MinSegmentStaleBytes: 1,
		MaxSourceSegments:    1,
		CodecUpgradeToZSTD:   true,
		compressionTier:      compresspolicy.TierColdCompact,
	})
	if err != nil {
		t.Fatalf("ValueLogRewritePlan(top1): %v", err)
	}
	if len(planTop1.SourceFileIDs) != 1 || planTop1.SourceFileIDs[0] != seg5ID {
		t.Fatalf("MaxSourceSegments=1 selected %v, want real stale seg5=%d ahead of 0%%-stale codec-upgrade", planTop1.SourceFileIDs, seg5ID)
	}

	// 4. Ranking check: MaxSourceSegments=2 picks seg5 (stale) + seg1 (smallest fileID among 0%-stale MinLZ).
	planTop2, err := d.ValueLogRewritePlan(context.Background(), ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio: 0.30,
		MinSegmentStaleBytes: 1,
		MaxSourceSegments:    2,
		CodecUpgradeToZSTD:   true,
		compressionTier:      compresspolicy.TierColdCompact,
	})
	if err != nil {
		t.Fatalf("ValueLogRewritePlan(top2): %v", err)
	}
	if len(planTop2.SourceFileIDs) != 2 || planTop2.SourceFileIDs[0] != seg1ID || planTop2.SourceFileIDs[1] != seg5ID {
		t.Fatalf("MaxSourceSegments=2 selected %v, want [seg1=%d seg5=%d]", planTop2.SourceFileIDs, seg1ID, seg5ID)
	}

	// 5. ProtectedPaths excludes seg1.
	planProtected, err := d.ValueLogRewritePlan(context.Background(), ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio: 0.30,
		MinSegmentStaleBytes: 1,
		ProtectedPaths:       []string{seg1Path},
		CodecUpgradeToZSTD:   true,
		compressionTier:      compresspolicy.TierColdCompact,
	})
	if err != nil {
		t.Fatalf("ValueLogRewritePlan(protected): %v", err)
	}
	for _, id := range planProtected.SourceFileIDs {
		if id == seg1ID {
			t.Fatalf("protected seg1=%d was selected in %v", seg1ID, planProtected.SourceFileIDs)
		}
	}

	// 6. MinSegmentAge excludes freshly touched seg2.
	freshTime := time.Now()
	if err := os.Chtimes(seg2Path, freshTime, freshTime); err != nil {
		t.Fatalf("Chtimes fresh: %v", err)
	}
	planAged, err := d.ValueLogRewritePlan(context.Background(), ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio: 0.30,
		MinSegmentStaleBytes: 1,
		MinSegmentAge:        30 * time.Minute,
		CodecUpgradeToZSTD:   true,
		compressionTier:      compresspolicy.TierColdCompact,
	})
	if err != nil {
		t.Fatalf("ValueLogRewritePlan(aged): %v", err)
	}
	for _, id := range planAged.SourceFileIDs {
		if id == seg2ID {
			t.Fatalf("age-blocked seg2=%d was selected in %v", seg2ID, planAged.SourceFileIDs)
		}
	}
	if planAged.AgeBlockedSegments < 1 {
		t.Fatalf("expected AgeBlockedSegments >= 1, got %d", planAged.AgeBlockedSegments)
	}
}

func runCodecUpgradeOnlineTest(t *testing.T, usePrivateCOW bool) {
	t.Helper()
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
		ValueLog: ValueLogOptions{
			Compression:      ValueLogCompressionAuto,
			AutoPolicy:       ValueLogAutoBalanced,
			PointerThreshold: 1,
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if d != nil {
			_ = d.Close()
		}
	}()

	// Write 40 compressible 16 KiB values (640 KiB raw > 256 KiB cap) + 1 large 300 KiB value (> 256 KiB singleton)
	// into a sealed MinLZ segment (seq 1), plus a tiny active segment (seq 2) so seq 1 is sealed.
	const normalCount = 40
	vals := make([][]byte, 0, normalCount+1)
	keys := make([][]byte, 0, normalCount+1)
	for i := 0; i < normalCount; i++ {
		keys = append(keys, []byte(fmt.Sprintf("k-%04d", i)))
		vals = append(vals, makeCompressibleValue(i, 16<<10))
	}
	keys = append(keys, []byte("k-singleton-large"))
	vals = append(vals, makeCompressibleValue(999, 300<<10))

	oldID, oldPath, ptrs := writeCustomValueLogSegment(t, dir, 0, 1, valuelog.BlockCodecMinLZ, true, 1, vals)
	oldInfo, err := os.Stat(oldPath)
	if err != nil {
		t.Fatalf("Stat old MinLZ segment: %v", err)
	}
	oldSize := oldInfo.Size()

	// Create a second segment on lane 0 so seg 1 is sealed (not current active).
	activeVals := [][]byte{makeCompressibleValue(7777, 4096)}
	activeKeys := [][]byte{[]byte("k-active")}
	_, _, activePtrs := writeCustomValueLogSegment(t, dir, 0, 2, valuelog.BlockCodecZSTD, true, 1000, activeVals)

	if err := d.valueLogManager.Refresh(); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if err := d.publishValueLogSetNoRefresh(); err != nil {
		t.Fatalf("publishValueLogSetNoRefresh: %v", err)
	}

	commitPointersToDB(t, d, keys, ptrs)
	commitPointersToDB(t, d, activeKeys, activePtrs)

	// CP6 (#1177, 6a802326): cold ZSTD codec upgrade runs at TierColdCompact
	// (ObjectiveNetBytesCold); at TierGen1WarmRewrite GoalAuto uses
	// ObjectiveBalanced where LZ4 legitimately wins over ZSTD.
	opts := ValueLogRewriteOnlineOptions{
		CodecUpgradeToZSTD: true,
		compressionTier:    compresspolicy.TierColdCompact,
	}
	var stats ValueLogRewriteStats
	if usePrivateCOW {
		owner := transactionowner.New()
		d.privateCOWOwner = owner
		stats, err = d.ValueLogRewriteOnlineForPrivateCOW(owner, context.Background(), opts)
	} else {
		stats, err = d.ValueLogRewriteOnline(context.Background(), opts)
	}
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline(privateCOW=%v): %v", usePrivateCOW, err)
	}
	if stats.SourceSegmentsRequested != 1 || stats.RecordsCopied != len(vals) {
		t.Fatalf("unexpected rewrite stats: requested=%d copied=%d want (1, %d)",
			stats.SourceSegmentsRequested, stats.RecordsCopied, len(vals))
	}

	// Advance past the retained durable root slot so the old unreferenced MinLZ
	// segment is no longer pinned by the prior recoverable root, then run GC.
	advancePastRetainedDurableSlotForTest(t, d)
	gcStats, err := d.ValueLogGC(context.Background(), ValueLogGCOptions{})
	if err != nil {
		t.Fatalf("ValueLogGC: %v", err)
	}
	if gcStats.SegmentsDeleted < 1 {
		t.Fatalf("expected old MinLZ segment %d deleted by GC, gcStats=%+v", oldID, gcStats)
	}
	if _, err := os.Stat(oldPath); !os.IsNotExist(err) {
		t.Fatalf("old MinLZ segment %s still exists after GC (err=%v)", oldPath, err)
	}

	// Find the newly created rewritten segment and inspect its frames.
	if err := d.valueLogManager.Refresh(); err != nil {
		t.Fatalf("Refresh post-rewrite: %v", err)
	}
	set := d.valueLogManager.CurrentSetNoRefresh()
	var newPath string
	var newSize int64
	for id, vf := range set.Files {
		if vf == nil || d.isLeafLogValueFile(id, vf) {
			continue
		}
		lane, _ := valuelog.DecodeFileID(id)
		if lane != 0 {
			newPath = vf.Path
			newSize = fileSize(vf)
		}
	}
	_ = d.valueLogManager.Release(set)
	if newPath == "" {
		t.Fatal("could not find rewritten output segment")
	}

	frameStats := scanValueLogSegmentCodecStats(t, newPath)
	if frameStats.codecCounts[valuelog.BlockCodecZSTD] == 0 {
		t.Fatalf("rewritten segment %s has no ZSTD frames: %+v", newPath, frameStats.codecCounts)
	}
	if frameStats.codecCounts[valuelog.BlockCodecMinLZ] != 0 {
		t.Fatalf("rewritten segment %s still contains MinLZ frames: %+v", newPath, frameStats.codecCounts)
	}
	if frameStats.zstdMultiFrames == 0 {
		t.Fatalf("expected multi-record ZSTD frames in rewritten segment %s", newPath)
	}
	if frameStats.maxZSTDMultiRaw > rewriteBlockBatchZSTDMaxRawBytes {
		t.Fatalf("multi-record ZSTD frame raw bytes = %d > cap %d", frameStats.maxZSTDMultiRaw, rewriteBlockBatchZSTDMaxRawBytes)
	}
	if newSize >= oldSize {
		t.Fatalf("expected ZSTD rewritten segment (%d bytes) to shrink vs MinLZ (%d bytes)", newSize, oldSize)
	}

	// Second plan must return 0 candidates (no rewrite loop!).
	plan2, err := d.ValueLogRewritePlan(context.Background(), ValueLogRewriteOnlineOptions{
		CodecUpgradeToZSTD: true,
		compressionTier:    compresspolicy.TierColdCompact,
	})
	if err != nil {
		t.Fatalf("ValueLogRewritePlan(2nd): %v", err)
	}
	if plan2.SegmentsSelected != 0 || plan2.CodecUpgradeSegments != 0 {
		t.Fatalf("2nd rewrite plan selected %d segments (codecUpgrade=%d), want 0", plan2.SegmentsSelected, plan2.CodecUpgradeSegments)
	}

	// Verify 100% value parity before and after reopen.
	verifyValues := func(handle *DB) {
		for i, k := range keys {
			got, err := handle.Get(k)
			if err != nil {
				t.Fatalf("Get(%q): %v", k, err)
			}
			if !bytes.Equal(got, vals[i]) {
				t.Fatalf("value mismatch for %q: got len=%d want len=%d", k, len(got), len(vals[i]))
			}
		}
		gotActive, err := handle.Get(activeKeys[0])
		if err != nil || !bytes.Equal(gotActive, activeVals[0]) {
			t.Fatalf("active key mismatch: err=%v len=%d", err, len(gotActive))
		}
	}
	verifyValues(d)

	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	d = nil

	reopened, err := Open(Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
		ValueLog: ValueLogOptions{
			Compression:      ValueLogCompressionAuto,
			AutoPolicy:       ValueLogAutoBalanced,
			PointerThreshold: 1,
		},
	})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	verifyValues(reopened)
}

func TestValueLogRewriteOnline_CodecUpgradeMinLZToZSTD(t *testing.T) {
	runCodecUpgradeOnlineTest(t, false)
}

func TestValueLogRewriteOnlineForPrivateCOW_CodecUpgradeMinLZToZSTD(t *testing.T) {
	runCodecUpgradeOnlineTest(t, true)
}

func TestValueLogRewriteOnline_WarmTierCodecUpgradePreservesValues(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
		ValueLog: ValueLogOptions{
			Compression:      ValueLogCompressionAuto,
			AutoPolicy:       ValueLogAutoBalanced,
			PointerThreshold: 1,
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if d != nil {
			_ = d.Close()
		}
	}()

	const n = 24
	keys := make([][]byte, n)
	vals := make([][]byte, n)
	for i := 0; i < n; i++ {
		keys[i] = []byte(fmt.Sprintf("kw-%03d", i))
		vals[i] = makeCompressibleValue(i, 4096)
	}
	oldID, _, ptrs := writeCustomValueLogSegment(t, dir, 0, 1, valuelog.BlockCodecMinLZ, true, 1, vals)
	activeVals := [][]byte{makeCompressibleValue(999, 1024)}
	activeKeys := [][]byte{[]byte("kw-active")}
	_, _, activePtrs := writeCustomValueLogSegment(t, dir, 0, 2, valuelog.BlockCodecZSTD, true, 1000, activeVals)
	if err := d.valueLogManager.Refresh(); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if err := d.publishValueLogSetNoRefresh(); err != nil {
		t.Fatalf("publishValueLogSetNoRefresh: %v", err)
	}
	commitPointersToDB(t, d, keys, ptrs)
	commitPointersToDB(t, d, activeKeys, activePtrs)

	// Default warm tier (TierGen1WarmRewrite) allows balanced codecs (e.g. LZ4/MinLZ/ZSTD)
	// without requiring ZSTD to win. Pass SourceFileIDs explicitly so the rewrite
	// always runs instead of silently skipping on promotion decline.
	stats, err := d.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
		SourceFileIDs:      []uint32{oldID},
		CodecUpgradeToZSTD: true,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline(warm): %v", err)
	}
	if stats.SourceSegmentsRequested != 1 || stats.RecordsCopied != len(vals) {
		t.Fatalf("unexpected warm rewrite stats: requested=%d copied=%d want (1, %d)",
			stats.SourceSegmentsRequested, stats.RecordsCopied, len(vals))
	}
	if err := d.valueLogManager.Refresh(); err != nil {
		t.Fatalf("Refresh post-rewrite: %v", err)
	}
	set := d.valueLogManager.CurrentSetNoRefresh()
	var newPath string
	for id, vf := range set.Files {
		if vf == nil || d.isLeafLogValueFile(id, vf) {
			continue
		}
		lane, _ := valuelog.DecodeFileID(id)
		if lane != 0 {
			newPath = vf.Path
		}
	}
	_ = d.valueLogManager.Release(set)
	if newPath == "" {
		t.Fatal("could not find warm rewritten output segment")
	}
	frameStats := scanValueLogSegmentCodecStats(t, newPath)
	var totalFrames int
	for _, c := range frameStats.codecCounts {
		totalFrames += c
	}
	if totalFrames == 0 {
		t.Fatalf("warm rewritten segment %s has zero frames: %+v", newPath, frameStats.codecCounts)
	}

	verify := func(h *DB) {
		for i, k := range keys {
			got, err := h.Get(k)
			if err != nil || !bytes.Equal(got, vals[i]) {
				t.Fatalf("Get(%q): err=%v len=%d want=%d", k, err, len(got), len(vals[i]))
			}
		}
		if got, err := h.Get(activeKeys[0]); err != nil || !bytes.Equal(got, activeVals[0]) {
			t.Fatalf("active key mismatch: err=%v len=%d", err, len(got))
		}
	}
	verify(d)
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	d = nil
	reopened, err := Open(Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
		ValueLog: ValueLogOptions{
			Compression:      ValueLogCompressionAuto,
			AutoPolicy:       ValueLogAutoBalanced,
			PointerThreshold: 1,
		},
	})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	verify(reopened)
}

func TestCompactStorage_CodecUpgradeFullVsQuick(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
		ValueLog: ValueLogOptions{
			Compression:      ValueLogCompressionAuto,
			AutoPolicy:       ValueLogAutoBalanced,
			PointerThreshold: 1,
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if d != nil {
			_ = d.Close()
		}
	}()

	const count = 24
	keys := make([][]byte, count)
	vals := make([][]byte, count)
	for i := 0; i < count; i++ {
		keys[i] = []byte(fmt.Sprintf("cs-key-%04d", i))
		vals[i] = makeCompressibleValue(500+i, 8<<10)
	}
	_, minlzPath, ptrs := writeCustomValueLogSegment(t, dir, 0, 1, valuelog.BlockCodecMinLZ, true, 1, vals)
	// Add a second ZSTD segment on lane 0 so seq 1 is sealed.
	activeKeys := [][]byte{[]byte("cs-active")}
	activeVals := [][]byte{makeCompressibleValue(9000, 4096)}
	_, _, activePtrs := writeCustomValueLogSegment(t, dir, 0, 2, valuelog.BlockCodecZSTD, true, 1000, activeVals)

	if err := d.valueLogManager.Refresh(); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if err := d.publishValueLogSetNoRefresh(); err != nil {
		t.Fatalf("publishValueLogSetNoRefresh: %v", err)
	}
	commitPointersToDB(t, d, keys, ptrs)
	commitPointersToDB(t, d, activeKeys, activePtrs)

	// 1. CompactStorageQuick must leave 100%-live MinLZ segment untouched.
	quickStats, err := d.CompactStorage(context.Background(), CompactStorageOptions{
		Mode: CompactStorageQuick,
	})
	if err != nil {
		t.Fatalf("CompactStorage(Quick): %v", err)
	}
	if quickStats.ValueLogRewrite.RecordsCopied != 0 {
		t.Fatalf("CompactStorageQuick copied %d records, want 0 for 100%%-live MinLZ segment", quickStats.ValueLogRewrite.RecordsCopied)
	}
	if _, err := os.Stat(minlzPath); err != nil {
		t.Fatalf("CompactStorageQuick removed MinLZ segment %s: %v", minlzPath, err)
	}

	// 2. CompactStoragePlan(Full) must surface ValueLogCodecUpgradeSegments/Bytes debt.
	fullPlan, err := d.CompactStoragePlan(context.Background(), CompactStorageOptions{
		Mode: CompactStorageFull,
	})
	if err != nil {
		t.Fatalf("CompactStoragePlan(Full): %v", err)
	}
	if fullPlan.RemainingDebt.ValueLogCodecUpgradeSegments != 1 || fullPlan.RemainingDebt.ValueLogCodecUpgradeBytes <= 0 {
		t.Fatalf("CompactStoragePlan(Full) codec upgrade debt = (%d, %d), want (1, >0)",
			fullPlan.RemainingDebt.ValueLogCodecUpgradeSegments, fullPlan.RemainingDebt.ValueLogCodecUpgradeBytes)
	}
	if fullPlan.RemainingDebt.Empty() {
		t.Fatalf("CompactStoragePlan(Full) reported Empty()=true despite MinLZ codec upgrade debt: %+v", fullPlan.RemainingDebt)
	}

	// 3. CompactStorage(Full) must upgrade MinLZ -> ZSTD, then after advancing
	// past the retained durable root slot, a follow-up CompactStorage(Full)
	// deletes the old MinLZ segment and converges to Empty() debt.
	fullStats, err := d.CompactStorage(context.Background(), CompactStorageOptions{
		Mode: CompactStorageFull,
	})
	if err != nil {
		t.Fatalf("CompactStorage(Full): %v", err)
	}
	if fullStats.ValueLogRewrite.RecordsCopied != count {
		t.Fatalf("CompactStorage(Full) copied %d records, want %d", fullStats.ValueLogRewrite.RecordsCopied, count)
	}
	if fullStats.RemainingDebt.ValueLogCodecUpgradeSegments != 0 || fullStats.RemainingDebt.ValueLogCodecUpgradeBytes != 0 {
		t.Fatalf("RemainingDebt after rewrite still has codec upgrade debt: %+v", fullStats.RemainingDebt)
	}
	advancePastRetainedDurableSlotForTest(t, d)
	convergedStats, err := d.CompactStorage(context.Background(), CompactStorageOptions{
		Mode: CompactStorageFull,
	})
	if err != nil {
		t.Fatalf("CompactStorage(Full) convergence: %v", err)
	}
	if _, err := os.Stat(minlzPath); !os.IsNotExist(err) {
		t.Fatalf("old MinLZ segment %s still exists after CompactStorage(Full) convergence (err=%v)", minlzPath, err)
	}
	if convergedStats.RemainingDebt.ValueLogCodecUpgradeSegments != 0 || convergedStats.RemainingDebt.ValueLogCodecUpgradeBytes != 0 {
		t.Fatalf("RemainingDebt still has codec upgrade debt: %+v", convergedStats.RemainingDebt)
	}
	if !convergedStats.RemainingDebt.Empty() {
		t.Fatalf("CompactStorage(Full) did not converge: RemainingDebt=%+v", convergedStats.RemainingDebt)
	}
	if !convergedStats.FullyCompacted {
		t.Fatalf("CompactStorage(Full) FullyCompacted=false, RemainingDebt=%+v", convergedStats.RemainingDebt)
	}

	// Verify 100% value parity after Close + Reopen.
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	d = nil

	reopened, err := Open(Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
		ValueLog: ValueLogOptions{
			Compression:      ValueLogCompressionAuto,
			AutoPolicy:       ValueLogAutoBalanced,
			PointerThreshold: 1,
		},
	})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	for i, k := range keys {
		got, err := reopened.Get(k)
		if err != nil {
			t.Fatalf("Reopen Get(%q): %v", k, err)
		}
		if !bytes.Equal(got, vals[i]) {
			t.Fatalf("Reopen value mismatch for %q", k)
		}
	}
}

func TestValueLogRewriteOffline_GroupedMinLZTranscodesToZSTD(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
		ValueLog: ValueLogOptions{
			Compression:      ValueLogCompressionAuto,
			AutoPolicy:       ValueLogAutoBalanced,
			PointerThreshold: 1,
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// Write 32 compressible 16 KiB values (512 KiB raw > 256 KiB cap) in grouped
	// K=8 dictionary-free MinLZ frames.
	const count = 32
	keys := make([][]byte, count)
	vals := make([][]byte, count)
	for i := 0; i < count; i++ {
		keys[i] = []byte(fmt.Sprintf("offline-minlz-%04d", i))
		vals[i] = makeCompressibleValue(1200+i, 16<<10)
	}
	_, oldPath, ptrs := writeCustomValueLogSegment(t, dir, 0, 1, valuelog.BlockCodecMinLZ, true, 1, vals)
	oldStats := scanValueLogSegmentCodecStats(t, oldPath)
	if oldStats.codecCounts[valuelog.BlockCodecMinLZ] == 0 {
		t.Fatalf("expected MinLZ frames in source segment %s, got %+v", oldPath, oldStats.codecCounts)
	}
	if err := d.valueLogManager.Refresh(); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if err := d.publishValueLogSetNoRefresh(); err != nil {
		t.Fatalf("publishValueLogSetNoRefresh: %v", err)
	}
	commitPointersToDB(t, d, keys, ptrs)
	if err := d.Close(); err != nil {
		t.Fatalf("Close before offline rewrite: %v", err)
	}

	stats, err := ValueLogRewriteOffline(Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
		ValueLog: ValueLogOptions{
			Compression:      ValueLogCompressionAuto,
			AutoPolicy:       ValueLogAutoBalanced,
			PointerThreshold: 1,
		},
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOffline: %v", err)
	}
	if stats.RecordsCopied == 0 {
		t.Fatalf("expected RecordsCopied > 0, got %+v", stats)
	}

	// Inspect all value-log segments left on disk: must contain ZSTD frames,
	// zero MinLZ frames, and multi-record ZSTD frames <= 256 KiB raw.
	entries, err := os.ReadDir(ValueLogDirPath(dir))
	if err != nil {
		t.Fatalf("ReadDir value_vlog: %v", err)
	}
	totalZSTD := 0
	totalMinLZ := 0
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".log" {
			continue
		}
		p := filepath.Join(ValueLogDirPath(dir), entry.Name())
		info, statErr := os.Stat(p)
		if statErr != nil || info.Size() == 0 {
			continue
		}
		fs := scanValueLogSegmentCodecStats(t, p)
		totalZSTD += fs.codecCounts[valuelog.BlockCodecZSTD]
		totalMinLZ += fs.codecCounts[valuelog.BlockCodecMinLZ]
		if fs.maxZSTDMultiRaw > rewriteBlockBatchZSTDMaxRawBytes {
			t.Fatalf("offline rewritten segment %s has ZSTD multi-frame raw=%d > cap=%d", p, fs.maxZSTDMultiRaw, rewriteBlockBatchZSTDMaxRawBytes)
		}
	}
	if totalZSTD == 0 {
		t.Fatalf("expected ZSTD frames after ValueLogRewriteOffline, got 0")
	}
	if totalMinLZ != 0 {
		t.Fatalf("expected 0 MinLZ frames after ValueLogRewriteOffline, got %d", totalMinLZ)
	}

	reopened, err := Open(Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
		ValueLog: ValueLogOptions{
			Compression:      ValueLogCompressionAuto,
			AutoPolicy:       ValueLogAutoBalanced,
			PointerThreshold: 1,
		},
	})
	if err != nil {
		t.Fatalf("Reopen after offline rewrite: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	for i, k := range keys {
		got, err := reopened.Get(k)
		if err != nil {
			t.Fatalf("Reopen Get(%q): %v", k, err)
		}
		if !bytes.Equal(got, vals[i]) {
			t.Fatalf("Reopen value mismatch for %q: got len=%d want len=%d", k, len(got), len(vals[i]))
		}
	}
}

func TestRewriteIterator_TargetPolicyReadsGroupedRecordOnce(t *testing.T) {
	for _, tc := range []struct {
		name       string
		compress   bool
		corrupt    bool
		pointReads bool
	}{
		{name: "off"},
		{name: "zstd-upgrade", compress: true},
		{name: "checksum-error", corrupt: true},
		{name: "custom-point-reader", pointReads: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const frameK, firstRID = 8, 17
			want := make([][]byte, 2*frameK)
			for i := range want {
				want[i] = makeCompressibleValue(i, 4096+i%frameK)
			}
			sourceDir := t.TempDir()
			fileID, sourcePath, ptrs := writeCustomValueLogSegment(t, sourceDir, 0, 1, valuelog.BlockCodecMinLZ, true, firstRID, want)
			if got := scanValueLogSegmentCodecStats(t, sourcePath).codecCounts[valuelog.BlockCodecMinLZ]; got != 2 {
				t.Fatalf("fixture contains %d compressed frames, want 2", got)
			}
			if tc.corrupt {
				data, err := os.ReadFile(sourcePath)
				if err != nil {
					t.Fatal(err)
				}
				data[0] ^= 1 // Damage only the first record's stored checksum.
				if err := os.WriteFile(sourcePath, data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			reader, err := valuelog.NewManager(ValueLogDirPath(sourceDir))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = reader.Close() }()
			reader.SetCurrentWritableMmapEnabled(false)
			reader.SetGroupedFrameCacheEntries(0)
			if err := reader.PromoteCurrentWritable(fileID); err != nil {
				t.Fatal(err)
			}
			set := reader.CurrentSetNoRefresh()
			defer func() { _ = reader.Release(set) }()

			destDir := t.TempDir()
			writer := newRewriteWriter(destDir, 1, 0, defaultValueLogRewriteSegmentBytes)
			defer func() { _ = writer.Close() }()
			it := rewriteIterator{vlogs: set, writer: writer, readValue: reader.Read}
			readsPerFrame := uint64(1)
			if tc.pointReads {
				readsPerFrame = frameK
			} else {
				it.readValueBatch = reader.ReadUnsafeAppendBatch
			}
			if tc.compress {
				it.baseDecision = compresspolicy.Decision{Enabled: true, Codec: valuelog.BlockCodecZSTD}
				it.segmentPromotions = map[uint32]segmentPromotionCacheEntry{fileID: {
					probed: true,
					decision: compresspolicy.PromotionDecision{
						Action: compresspolicy.PromotionUpgrade, TargetCodec: valuelog.BlockCodecZSTD,
					},
				}}
			}

			if tc.corrupt {
				_, err := it.rewritePtr(ptrs[3])
				if !errors.Is(err, valuelog.ErrCorrupt) || len(it.ptrMap) != 0 || writer.records != 0 {
					t.Fatalf("corrupt frame yielded err=%v, mapped=%d, records=%d", err, len(it.ptrMap), writer.records)
				}
				if got := reader.ReadStats().RecordCRCChecks; got != 1 {
					t.Fatalf("corrupt frame checks=%d, want 1", got)
				}
				return
			}

			mapped := make([]page.ValuePtr, len(ptrs))
			// Visit each frame out of subindex order. A second source frame
			// reuses the scratch while compressed output is still queued.
			for frame := range 2 {
				for step := range frameK {
					i := frame*frameK + (step+3)%frameK
					mapped[i], err = it.rewritePtr(ptrs[i])
					if err != nil {
						t.Fatal(err)
					}
				}
				hits, _, _, _, fallbacks := reader.MmapReadStats()
				checks := reader.ReadStats().RecordCRCChecks
				if expected := uint64(frame+1) * readsPerFrame; hits != 0 || fallbacks != expected || checks != expected {
					t.Fatalf("read counts after %d frame(s): mmap=%d ReadAt=%d CRC=%d, want 0/%d/%d", frame+1, hits, fallbacks, checks, expected, expected)
				}
				if frame == 0 && tc.compress && len(writer.pendingBlockRecords) != frameK {
					t.Fatalf("first frame must remain queued for scratch reuse, pending records=%d", len(writer.pendingBlockRecords))
				}
			}
			destPath, _, ok := writer.CurrentValueLogSegment()
			if !ok {
				t.Fatal("rewrite did not create a destination segment")
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			if fs := scanValueLogSegmentCodecStats(t, destPath); (fs.zstdMultiFrames > 0) != tc.compress || fs.codecCounts[valuelog.BlockCodecMinLZ] != 0 {
				t.Fatalf("unexpected destination frames: %+v", fs)
			}
			dest, err := valuelog.NewManager(destDir)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = dest.Close() }()
			for i, ptr := range mapped {
				got, err := dest.Read(ptr)
				if err != nil || !bytes.Equal(got, want[i]) {
					t.Fatalf("destination subvalue %d: length=%d want=%d err=%v", i, len(got), len(want[i]), err)
				}
				rid, err := dest.ReadRIDUnverified(ptr)
				if wantRID := uint64(firstRID + i); rid != wantRID || err != nil {
					t.Fatalf("destination subvalue %d: RID=%d want=%d err=%v", i, rid, wantRID, err)
				}
			}
		})
	}
}

func TestValueLogRewritePlan_ExplicitSourceFileIDsWithCodecUpgradeAndCanceledCtx(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
		ValueLog: ValueLogOptions{
			Compression:      ValueLogCompressionAuto,
			AutoPolicy:       ValueLogAutoBalanced,
			PointerThreshold: 1,
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	vals := [][]byte{makeCompressibleValue(1, 4096), makeCompressibleValue(2, 4096)}
	keys := [][]byte{[]byte("explicit-1"), []byte("explicit-2")}
	zstdID, _, ptrs := writeCustomValueLogSegment(t, dir, 0, 1, valuelog.BlockCodecZSTD, true, 1, vals)
	_, _, activePtrs := writeCustomValueLogSegment(t, dir, 0, 2, valuelog.BlockCodecMinLZ, true, 100, [][]byte{makeCompressibleValue(3, 4096)})
	if err := d.valueLogManager.Refresh(); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if err := d.publishValueLogSetNoRefresh(); err != nil {
		t.Fatalf("publishValueLogSetNoRefresh: %v", err)
	}
	commitPointersToDB(t, d, keys, ptrs)
	commitPointersToDB(t, d, [][]byte{[]byte("active-k")}, activePtrs)

	// Explicit SourceFileIDs + CodecUpgradeToZSTD without stale filters must preserve explicit selection.
	plan, err := d.ValueLogRewritePlan(context.Background(), ValueLogRewriteOnlineOptions{
		SourceFileIDs:      []uint32{zstdID},
		CodecUpgradeToZSTD: true,
	})
	if err != nil {
		t.Fatalf("ValueLogRewritePlan(explicit): %v", err)
	}
	if len(plan.SourceFileIDs) != 1 || plan.SourceFileIDs[0] != zstdID {
		t.Fatalf("explicit SourceFileIDs=%v, want [%d]", plan.SourceFileIDs, zstdID)
	}

	// Canceled context must propagate context.Canceled rather than returning empty-selection success.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := d.ValueLogRewritePlan(canceledCtx, ValueLogRewriteOnlineOptions{
		CodecUpgradeToZSTD: true,
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("ValueLogRewritePlan(canceled) err=%v, want context.Canceled", err)
	}
}

func TestSelectRewriteSourceSegments_ZeroStaleCodecUpgradeTotalOrder(t *testing.T) {
	dir := t.TempDir()

	// Build 3 zero-stale segments of varying sizes that would previously form a
	// strict-weak-ordering cycle under RotateActiveSegments=true:
	//   A: id=seq1, largest size, MinLZ
	//   B: id=seq2, smallest size, MinLZ
	//   C: id=seq3, middle size, ZSTD
	idA, pathA, _ := writeCustomValueLogSegment(t, dir, 0, 1, valuelog.BlockCodecMinLZ, true, 1, [][]byte{
		makeCompressibleValue(1, 32<<10),
		makeCompressibleValue(2, 32<<10),
		makeCompressibleValue(3, 32<<10),
		makeCompressibleValue(4, 32<<10),
	})
	idB, pathB, _ := writeCustomValueLogSegment(t, dir, 0, 2, valuelog.BlockCodecMinLZ, true, 10, [][]byte{
		makeCompressibleValue(10, 4<<10),
	})
	idC, pathC, _ := writeCustomValueLogSegment(t, dir, 0, 3, valuelog.BlockCodecZSTD, true, 20, [][]byte{
		makeCompressibleValue(20, 16<<10),
		makeCompressibleValue(21, 16<<10),
	})

	openSeg := func(id uint32, p string) (*valuelog.File, int64) {
		f, err := os.Open(p)
		if err != nil {
			t.Fatalf("open %s: %v", p, err)
		}
		t.Cleanup(func() { _ = f.Close() })
		info, err := f.Stat()
		if err != nil {
			t.Fatalf("stat %s: %v", p, err)
		}
		return &valuelog.File{ID: id, Path: p, File: f}, info.Size()
	}

	vfA, sizeA := openSeg(idA, pathA)
	vfB, sizeB := openSeg(idB, pathB)
	vfC, sizeC := openSeg(idC, pathC)

	// Verify sizes satisfy sizeB < sizeC < sizeA (or adjust if needed, but
	// assert the exact 1000/100/500-style ordering).
	files := map[uint32]*valuelog.File{
		idA: vfA,
		idB: vfB,
		idC: vfC,
	}
	liveByID := map[uint32]int64{
		idA: sizeA,
		idB: sizeB,
		idC: sizeC,
	}

	// CP6 (#1177, 6a802326): run cold ZSTD upgrade selection at TierColdCompact
	// (ObjectiveNetBytesCold) so idA selects ZSTD instead of warm-tier LZ4.
	opts := ValueLogRewriteOnlineOptions{
		RotateActiveSegments: true,
		CodecUpgradeToZSTD:   true,
		MaxSourceSegments:    1,
		compressionTier:      compresspolicy.TierColdCompact,
	}
	// Run repeatedly across map-iteration orders to ensure deterministic selection of idA.
	for iter := 0; iter < 32; iter++ {
		selected, stats, err := selectRewriteSourceSegmentsWithStatsForCodec(
			context.Background(),
			opts,
			files,
			nil,
			liveByID,
			true,
		)
		if err != nil {
			t.Fatalf("iter %d: selectRewriteSourceSegmentsWithStatsForCodec: %v", iter, err)
		}
		if len(selected) != 1 {
			t.Fatalf("iter %d: selected=%v, want 1 segment (%d)", iter, selected, idA)
		}
		if _, ok := selected[idA]; !ok {
			t.Fatalf("iter %d: selected=%v, want oldest MinLZ idA=%d (idB=%d idC=%d)", iter, selected, idA, idB, idC)
		}
		if _, ok := stats.codecUpgradeIDs[idA]; !ok {
			t.Fatalf("iter %d: expected idA=%d in codecUpgradeIDs=%v", iter, idA, stats.codecUpgradeIDs)
		}
	}

	// Also verify transitivity directly on synthetic candidates matching A/B/C.
	less := func(a, b rewriteSourceSegment) bool {
		if a.staleEligible != b.staleEligible {
			return a.staleEligible
		}
		if a.staleRatio != b.staleRatio {
			return a.staleRatio > b.staleRatio
		}
		if a.staleBytes != b.staleBytes {
			return a.staleBytes > b.staleBytes
		}
		if a.staleBytes == 0 && b.staleBytes == 0 {
			if a.codecUpgrade != b.codecUpgrade {
				return a.codecUpgrade
			}
			if a.codecUpgrade {
				return a.fileID < b.fileID
			}
		}
		if a.liveBytes != b.liveBytes {
			return a.liveBytes < b.liveBytes
		}
		return a.fileID < b.fileID
	}
	cands := []rewriteSourceSegment{
		{fileID: 1, liveBytes: 1000, staleEligible: true, codecUpgrade: true},
		{fileID: 2, liveBytes: 100, staleEligible: true, codecUpgrade: true},
		{fileID: 3, liveBytes: 500, staleEligible: true, codecUpgrade: false},
		{fileID: 4, liveBytes: 200, staleEligible: true, codecUpgrade: false},
	}
	for _, x := range cands {
		if less(x, x) {
			t.Fatalf("irreflexivity violated for %+v", x)
		}
		for _, y := range cands {
			if less(x, y) && less(y, x) {
				t.Fatalf("asymmetry violated for %+v and %+v", x, y)
			}
			for _, z := range cands {
				if less(x, y) && less(y, z) && !less(x, z) {
					t.Fatalf("transitivity violated: %+v < %+v < %+v", x, y, z)
				}
			}
		}
	}
}

func TestValueLogRewriteOnline_MaxCopiedBytesDeduplicatesGroupedFrames(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
		ValueLog: ValueLogOptions{
			Compression:      ValueLogCompressionBlock,
			BlockCodec:       ValueLogBlockZSTD,
			PointerThreshold: 1,
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Write 512 compressible records into grouped MinLZ frames in one segment
	// (frameK=8 -> 64 grouped frames). Without grouped-frame deduplication,
	// charging full frame length per sub-record overcounts by 8x (up to 128x in
	// production K=128 frames) and stops far before rewriting the whole segment.
	const n = 512
	keys := make([][]byte, n)
	vals := make([][]byte, n)
	for i := 0; i < n; i++ {
		keys[i] = []byte(fmt.Sprintf("grp-key-%06d", i))
		vals[i] = makeCompressibleValue(i, 1024)
	}
	minlzID, minlzPath, ptrs := writeCustomValueLogSegment(t, dir, 0, 1, valuelog.BlockCodecMinLZ, true, 1, vals)
	_, _, activePtrs := writeCustomValueLogSegment(t, dir, 0, 3, valuelog.BlockCodecZSTD, true, 10000, [][]byte{makeCompressibleValue(999, 1024)})
	if err := d.valueLogManager.Refresh(); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if err := d.publishValueLogSetNoRefresh(); err != nil {
		t.Fatalf("publishValueLogSetNoRefresh: %v", err)
	}
	commitPointersToDB(t, d, keys, ptrs)
	commitPointersToDB(t, d, [][]byte{[]byte("grp-active")}, activePtrs)

	info, err := os.Stat(minlzPath)
	if err != nil {
		t.Fatalf("Stat(%s): %v", minlzPath, err)
	}
	// Budget comfortably larger than the on-disk segment (~2x) but far smaller
	// than 128x the frame sizes, so deduplication must complete in 1 pass.
	budget := info.Size() * 4
	if budget < 64<<10 {
		budget = 64 << 10
	}
	stats, err := d.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
		SourceFileIDs:  []uint32{minlzID},
		MaxCopiedBytes: budget,
		BatchSize:      128,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if stats.RecordsCopied != n {
		t.Fatalf("RecordsCopied=%d, want %d (grouped frames overcounted against MaxCopiedBytes=%d, segSize=%d)",
			stats.RecordsCopied, n, budget, info.Size())
	}
	if stats.SourceSegmentsUnreferenced != 1 {
		t.Fatalf("SourceSegmentsUnreferenced=%d, want 1", stats.SourceSegmentsUnreferenced)
	}
	if stats.SourceBytesProcessed > info.Size() {
		t.Fatalf("SourceBytesProcessed=%d exceeds on-disk segment size %d (grouped frame overcount)",
			stats.SourceBytesProcessed, info.Size())
	}
}
