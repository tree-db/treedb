package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func makeAlignedFloat32TestValue(i int) []byte {
	// 1024-byte (4-byte aligned) smooth float32 sequence where ZSTDByteSplit4
	// strongly outperforms byte-oriented codecs.
	buf := make([]byte, 1024)
	for j := 0; j < len(buf)/4; j++ {
		v := float32(1000.0) + float32(i)*0.01 + float32(j)*0.0005
		binary.LittleEndian.PutUint32(buf[j*4:(j+1)*4], math.Float32bits(v))
	}
	return buf
}

func TestValueLogRewrite_AllGoalsCompeteMeasuredBlockAndDictCandidates(t *testing.T) {
	ctx := context.Background()
	fileID, _ := valuelog.EncodeFileID(0, 1)
	segPath, size := writeTypedSampleSegment(t, t.TempDir(), "value-l0-000001.log", fileID, valuelog.BlockCodecMinLZ, makeAlignedFloat32TestValue, 128)
	f, err := os.Open(segPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()

	for _, tc := range []struct {
		name   string
		intent compresspolicy.Intent
	}{
		{
			name: "GoalBalanced_TierGen1WarmRewrite",
			intent: compresspolicy.Intent{
				Goal:   compresspolicy.GoalBalanced,
				Tier:   compresspolicy.TierGen1WarmRewrite,
				Stream: compresspolicy.StreamValueVLog,
			},
		},
		{
			name: "GoalAuto_TierGen1WarmRewrite",
			intent: compresspolicy.Intent{
				Goal:   compresspolicy.GoalAuto,
				Tier:   compresspolicy.TierGen1WarmRewrite,
				Stream: compresspolicy.StreamValueVLog,
			},
		},
		{
			name: "GoalStorageDense_TierColdCompact",
			intent: compresspolicy.Intent{
				Goal:   compresspolicy.GoalStorageDense,
				Tier:   compresspolicy.TierColdCompact,
				Stream: compresspolicy.StreamValueVLog,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dec, probed, _, err := evaluateReaderAtPromotion(ctx, f, size, tc.intent)
			if err != nil || !probed {
				t.Fatalf("evaluateReaderAtPromotion: probed=%t err=%v", probed, err)
			}
			if dec.Action != compresspolicy.PromotionUpgrade || dec.TargetCodec == valuelog.BlockCodecNone || dec.TargetCodec == valuelog.BlockCodecMinLZ {
				t.Fatalf("%s: expected multi-candidate competition to upgrade beyond MinLZ incumbent, got %+v", tc.name, dec)
			}

			// Single combined CP2 probe should compete all legal candidates in one pass.
			rwDec, probed2, _, err := evaluateReaderAtRewriteCompetition(ctx, f, size, tc.intent, tc.intent.Stream)
			if err != nil || !probed2 {
				t.Fatalf("evaluateReaderAtRewriteCompetition: probed=%t err=%v", probed2, err)
			}
			if rwDec.ProbesRun != 1 {
				t.Fatalf("%s: expected single combined ProbeSegmentWithOptionsContext pass (ProbesRun=1), got %d", tc.name, rwDec.ProbesRun)
			}
			if rwDec.Competition.EligibleCount < 3 {
				t.Fatalf("%s: expected >=3 eligible competing candidates, got %d", tc.name, rwDec.Competition.EligibleCount)
			}
			if rwDec.WinnerCodec != dec.TargetCodec {
				t.Fatalf("%s: evaluateReaderAtPromotion winner %v != evaluateReaderAtRewriteCompetition winner %v", tc.name, dec.TargetCodec, rwDec.WinnerCodec)
			}
		})
	}
}

func TestLeafPageLog_AppliesFrameLimitsAcrossAllGoals(t *testing.T) {
	for _, goal := range []CompressionGoal{
		CompressionGoalAuto,
		CompressionGoalBalanced,
		CompressionGoalReadLatency,
		CompressionGoalStorageDense,
	} {
		t.Run(goal.String(), func(t *testing.T) {
			dir := t.TempDir()
			closer, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{
				CompressionGoal:    goal,
				Compression:        ValueLogCompressionAuto,
				AllowOuterLeafZSTD: true,
			})
			if err != nil {
				t.Fatalf("NewStandaloneLeafPageLog: %v", err)
			}
			defer func() { _ = closer.Close() }()

			rw, ok := closer.(*rewriteWriter)
			if !ok {
				t.Fatalf("expected *rewriteWriter, got %T", closer)
			}
			leafIntent := compresspolicyIntentFromOptions(
				compresspolicy.TierGen0HotLeaf,
				goal,
				DurabilityWALOffRelaxed,
				ValueLogCompressionAuto,
				ValueLogAutoBalanced,
				ValueLogBlockCodec(0),
				true,
				false,
			)
			leafIntent.Stream = compresspolicy.StreamLeafVLog
			leafDec := compresspolicy.Resolve(leafIntent, compresspolicy.StreamObservation{})
			if leafDec.MaxFrameK > 0 && rw.blockBatchMaxKLimit != leafDec.MaxFrameK {
				t.Fatalf("goal=%s: blockBatchMaxKLimit=%d, want %d", goal, rw.blockBatchMaxKLimit, leafDec.MaxFrameK)
			}
			if leafDec.TargetFrameBytes > 0 && rw.blockBatchMaxRawCap != leafDec.TargetFrameBytes {
				t.Fatalf("goal=%s: blockBatchMaxRawCap=%d, want %d", goal, rw.blockBatchMaxRawCap, leafDec.TargetFrameBytes)
			}
		})
	}
}

func TestLeafGenerationPack_ColdPromotionAndSystemRootAcyclicity(t *testing.T) {
	// Verify wrapNoDictLeafPageLog strips dictionary encoding for SystemRootPageID
	// even when the underlying rewriteWriter has leafDictID configured.
	dir := t.TempDir()
	if err := ensureStorageLayoutDirs(dir); err != nil {
		t.Fatalf("ensureStorageLayoutDirs: %v", err)
	}
	rw := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 0)
	rw.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	rw.blockCompression = true
	rw.setLeafBlockCompression(true)
	rw.leafBlockCodec = valuelog.BlockCodecZSTD
	rw.SetLeafDictMode(42, bytes.Repeat([]byte("dict-seed-data-"), 64), true)
	defer func() { _ = rw.Close() }()

	wrapped := wrapNoDictLeafPageLog(rw)
	if wrapped == rw {
		t.Fatal("expected wrapNoDictLeafPageLog to wrap a dict-enabled rewriteWriter")
	}

	leafPayload := bytes.Repeat([]byte("system-root-dict-entry-metadata-"), page.PageSize/32)
	ptr, err := wrapped.AppendLeafPage(leafPayload)
	if err != nil {
		t.Fatalf("AppendLeafPage via wrapNoDictLeafPageLog: %v", err)
	}
	if err := rw.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// Verify the emitted leaf segment has dictID == 0 on disk.
	segPath := filepath.Join(LeafLogDirPath(dir), "value-l255-000001.log")
	f, err := os.Open(segPath)
	if err != nil {
		t.Fatalf("open leaf segment %s (ptr=%+v): %v", segPath, ptr, err)
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	var hdr [valuelog.HeaderSize + valuelog.FrameHeaderSize]byte
	if info.Size() < int64(len(hdr)) {
		t.Fatalf("leaf segment too small: %d", info.Size())
	}
	if _, err := f.ReadAt(hdr[:], 0); err != nil {
		t.Fatalf("ReadAt header: %v", err)
	}
	if hdr[5]&1 != 0 { // recordFlagGrouped
		dictID := binary.LittleEndian.Uint64(hdr[valuelog.HeaderSize+4 : valuelog.HeaderSize+12])
		if dictID != 0 {
			t.Fatalf("SystemRootPageID outer leaf must NEVER be dict-encoded, got dictID=%d", dictID)
		}
	}
}

func TestLeafGenerationHasFastCodecFrames_DetectsSnappyAndRaw(t *testing.T) {
	ctx := context.Background()
	for _, codec := range []valuelog.BlockCodec{valuelog.BlockCodecSnappy, valuelog.BlockCodecNone} {
		t.Run(fmt.Sprintf("codec_%d", codec), func(t *testing.T) {
			dir := t.TempDir()
			fileID, _ := valuelog.EncodeFileID(rewriteLeafLogLaneID, 1)
			segPath, _ := writeTypedSampleSegment(t, dir, "leaf-l255-000001.log", fileID, codec, func(i int) []byte {
				return bytes.Repeat([]byte("leaf-page-content-"), page.PageSize/18)
			}, 8)
			// Verify reader helper detects non-ZSTD frames (Snappy and Raw).
			f, err := os.Open(segPath)
			if err != nil {
				t.Fatal(err)
			}
			info, err := f.Stat()
			if err != nil {
				_ = f.Close()
				t.Fatal(err)
			}
			has, complete, err := valuelogReaderAtHasFastBlockCodecFramesContext(ctx, f, info.Size())
			_ = f.Close()
			if err != nil || !complete {
				t.Fatalf("valuelogReaderAtHasFastBlockCodecFramesContext: has=%t complete=%t err=%v", has, complete, err)
			}
			if !has {
				t.Fatalf("expected codec %d to be eligible for upgrade scanning", codec)
			}
		})
	}
}
