package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/valuelog"
)

type snapshotFrameStats struct {
	maxGroupedRaw int
	groupedFrames int
	totalRecords  int
	codecs        map[uint8]int
}

func scanSnapshotValueLogFrames(t *testing.T, dir string) snapshotFrameStats {
	t.Helper()
	segments, err := listValueLogSegments(dir)
	if err != nil {
		t.Fatalf("listValueLogSegments: %v", err)
	}
	leafDir := resolveStorageLayout(dir).leafVLogDir
	out := snapshotFrameStats{codecs: make(map[uint8]int)}
	for _, seg := range segments {
		if seg.size == 0 || filepath.Dir(seg.path) == leafDir || uint32(seg.lane) == SystemValueLogLaneID {
			continue
		}
		f, err := os.Open(seg.path)
		if err != nil {
			t.Fatalf("open %s: %v", filepath.Base(seg.path), err)
		}
		func() {
			defer f.Close()
			for {
				var header [valuelog.HeaderSize]byte
				_, err := io.ReadFull(f, header[:])
				if err == io.EOF {
					return
				}
				if err != nil {
					t.Fatalf("read header %s: %v", filepath.Base(seg.path), err)
				}
				bodyLen := binary.LittleEndian.Uint32(header[16:20])
				body := make([]byte, int(bodyLen))
				if _, err := io.ReadFull(f, body); err != nil {
					t.Fatalf("read body %s: %v", filepath.Base(seg.path), err)
				}
				out.totalRecords++
				if header[5]&1 == 0 { // recordFlagGrouped
					continue
				}
				fh, _, offsets, _, err := valuelog.DecodeFrame(body)
				if err != nil {
					t.Fatalf("DecodeFrame %s: %v", filepath.Base(seg.path), err)
				}
				if fh.K <= 1 || len(offsets) != int(fh.K)+1 {
					continue
				}
				rawLen := int(offsets[fh.K])
				out.groupedFrames++
				out.codecs[fh.Reserved]++
				if rawLen > out.maxGroupedRaw {
					out.maxGroupedRaw = rawLen
				}
			}
		}()
	}
	return out
}

func makeSnapshotCompressibleValue(i, size int) []byte {
	prefix := fmt.Sprintf("snapshot-747-row-%06d:", i)
	buf := bytes.Repeat([]byte("abcdefgh01234567"), (size/16)+1)
	copy(buf, prefix)
	return buf[:size]
}

func TestPrepareSnapshot_CapsNonZSTDGroupedFrames(t *testing.T) {
	for _, tc := range []struct {
		name      string
		codec     ValueLogBlockCodec
		wantCodec valuelog.BlockCodec
	}{
		{name: "lz4", codec: ValueLogBlockLZ4, wantCodec: valuelog.BlockCodecLZ4},
		{name: "snappy", codec: ValueLogBlockSnappy, wantCodec: valuelog.BlockCodecSnappy},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			const (
				valSize  = 8 << 10 // 8 KiB
				seg1Rows = 64      // 512 KiB raw (> 256 KiB cap)
				seg2Rows = 8       // 64 KiB raw (second segment forces consolidation)
			)
			expected := make(map[string][]byte, seg1Rows+seg2Rows)

			opts := Options{
				Dir:                    dir,
				ResolvedProfile:        ProfileNoWALFast,
				Durability:             DurabilityWALOffRelaxed,
				DisableBackgroundPrune: true,
				ValueLog: ValueLogOptions{
					CompressionGoal: CompressionGoalAuto,
					Compression:     ValueLogCompressionBlock,
					BlockCodec:      tc.codec,
					ForcePointers:   true,
				},
			}
			db, err := Open(opts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}

			seg1Vals := make([][]byte, seg1Rows)
			for i := 0; i < seg1Rows; i++ {
				seg1Vals[i] = makeSnapshotCompressibleValue(i, valSize)
			}
			seg2Vals := make([][]byte, seg2Rows)
			for i := 0; i < seg2Rows; i++ {
				seg2Vals[i] = makeSnapshotCompressibleValue(seg1Rows+i, valSize)
			}

			ptrs1 := writeGroupedFrameSegment(t, dir, 0, 1, tc.wantCodec, 1, seg1Vals)
			ptrs2 := writeGroupedFrameSegment(t, dir, 0, 2, tc.wantCodec, 1000, seg2Vals)

			b := db.NewBatch().(*Batch)
			for i, ptr := range ptrs1 {
				k := fmt.Sprintf("k%04d", i)
				expected[k] = seg1Vals[i]
				if err := b.SetPointer([]byte(k), ptr); err != nil {
					t.Fatalf("SetPointer %s: %v", k, err)
				}
			}
			for i, ptr := range ptrs2 {
				k := fmt.Sprintf("k%04d", seg1Rows+i)
				expected[k] = seg2Vals[i]
				if err := b.SetPointer([]byte(k), ptr); err != nil {
					t.Fatalf("SetPointer %s: %v", k, err)
				}
			}
			if err := b.WriteSync(); err != nil {
				t.Fatalf("WriteSync: %v", err)
			}
			if err := b.Close(); err != nil {
				t.Fatalf("batch Close: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("db Close: %v", err)
			}

			// Verify pre-existing frame exceeds 256 KiB under ordinary writer.
			beforeFrames := scanSnapshotValueLogFrames(t, dir)
			if beforeFrames.maxGroupedRaw <= rewriteBlockBatchZSTDMaxRawBytes {
				t.Fatalf("expected pre-existing grouped frame > %d bytes, got %+v", rewriteBlockBatchZSTDMaxRawBytes, beforeFrames)
			}

			// PrepareSnapshot uses CompressionGoalAuto and must cap grouped frames to <= 256 KiB.
			prep, err := PrepareSnapshot(context.Background(), dir, SnapshotPolicy{SegmentTargetBytes: 16 << 20})
			if err != nil {
				t.Fatalf("PrepareSnapshot: %v", err)
			}
			if !prep.NeedsRewrite || !prep.Rewritten {
				t.Fatalf("expected rewrite, got %+v", prep)
			}

			afterFrames := scanSnapshotValueLogFrames(t, dir)
			if afterFrames.groupedFrames < 2 {
				t.Fatalf("expected oversized frame to be split into >= 2 grouped frames, got %+v", afterFrames)
			}
			if afterFrames.codecs[uint8(tc.wantCodec)] == 0 {
				t.Fatalf("expected non-ZSTD codec %d to be preserved, got codecs=%v", tc.wantCodec, afterFrames.codecs)
			}
			if afterFrames.maxGroupedRaw > rewriteBlockBatchZSTDMaxRawBytes {
				t.Fatalf("PrepareSnapshot emitted grouped frame raw=%d > %d (codecs=%v)", afterFrames.maxGroupedRaw, rewriteBlockBatchZSTDMaxRawBytes, afterFrames.codecs)
			}

			verifySnapshotLogicalParity(t, dir, opts, expected)

			// Calling PrepareSnapshot again with the same target is a clean no-op.
			noop, err := PrepareSnapshot(context.Background(), dir, SnapshotPolicy{SegmentTargetBytes: 16 << 20})
			if err != nil {
				t.Fatalf("second PrepareSnapshot (no-op): %v", err)
			}
			if noop.NeedsRewrite || noop.Rewritten {
				t.Fatalf("expected idempotent no-op, got %+v", noop)
			}

			// Adding a small second segment and re-running PrepareSnapshot preserves the 256 KiB bound and parity.
			ptrs3 := writeGroupedFrameSegment(t, dir, 0, 50, tc.wantCodec, 5000, seg2Vals[:2])
			db2, err := Open(opts)
			if err != nil {
				t.Fatalf("reopen for repeated rewrite: %v", err)
			}
			b2 := db2.NewBatch().(*Batch)
			for i, ptr := range ptrs3 {
				k := fmt.Sprintf("extra%04d", i)
				expected[k] = seg2Vals[i]
				if err := b2.SetPointer([]byte(k), ptr); err != nil {
					t.Fatalf("SetPointer %s: %v", k, err)
				}
			}
			if err := b2.WriteSync(); err != nil {
				t.Fatalf("WriteSync extra: %v", err)
			}
			if err := b2.Close(); err != nil {
				t.Fatalf("b2 Close: %v", err)
			}
			if err := db2.Close(); err != nil {
				t.Fatalf("db2 Close: %v", err)
			}

			prep2, err := PrepareSnapshot(context.Background(), dir, SnapshotPolicy{SegmentTargetBytes: 16 << 20})
			if err != nil {
				t.Fatalf("repeated PrepareSnapshot: %v", err)
			}
			if !prep2.Rewritten {
				t.Fatalf("expected repeated rewrite, got %+v", prep2)
			}
			afterFrames2 := scanSnapshotValueLogFrames(t, dir)
			if afterFrames2.maxGroupedRaw > rewriteBlockBatchZSTDMaxRawBytes {
				t.Fatalf("repeated PrepareSnapshot emitted grouped frame raw=%d > %d (codecs=%v)", afterFrames2.maxGroupedRaw, rewriteBlockBatchZSTDMaxRawBytes, afterFrames2.codecs)
			}
			verifySnapshotLogicalParity(t, dir, opts, expected)
		})
	}
}

func TestPrepareSnapshot_SplitsOversizedFrameUnderDefaultAuto(t *testing.T) {
	dir := t.TempDir()
	const (
		valSize  = 8 << 10 // 8 KiB
		seg1Rows = 64      // 512 KiB raw (> 256 KiB cap)
		seg2Rows = 8       // 64 KiB raw (second segment forces consolidation)
	)
	expected := make(map[string][]byte, seg1Rows+seg2Rows)

	// Zero CompressionGoal / Compression / BlockCodec => enforceTargetCodec is false.
	opts := Options{
		Dir:                    dir,
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
		ValueLog: ValueLogOptions{
			ForcePointers: true,
		},
	}
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	seg1Vals := make([][]byte, seg1Rows)
	for i := 0; i < seg1Rows; i++ {
		seg1Vals[i] = makeSnapshotCompressibleValue(i, valSize)
	}
	seg2Vals := make([][]byte, seg2Rows)
	for i := 0; i < seg2Rows; i++ {
		seg2Vals[i] = makeSnapshotCompressibleValue(seg1Rows+i, valSize)
	}
	// Pre-seed an oversized 512 KiB LZ4 grouped frame matching #747's failure mode.
	ptrs1 := writeGroupedFrameSegment(t, dir, 0, 1, valuelog.BlockCodecLZ4, 1, seg1Vals)
	ptrs2 := writeGroupedFrameSegment(t, dir, 0, 2, valuelog.BlockCodecLZ4, 1000, seg2Vals)
	b := db.NewBatch().(*Batch)
	for i, ptr := range ptrs1 {
		k := fmt.Sprintf("k%04d", i)
		expected[k] = seg1Vals[i]
		if err := b.SetPointer([]byte(k), ptr); err != nil {
			t.Fatalf("SetPointer %s: %v", k, err)
		}
	}
	for i, ptr := range ptrs2 {
		k := fmt.Sprintf("k%04d", seg1Rows+i)
		expected[k] = seg2Vals[i]
		if err := b.SetPointer([]byte(k), ptr); err != nil {
			t.Fatalf("SetPointer %s: %v", k, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("b Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db Close: %v", err)
	}

	beforeFrames := scanSnapshotValueLogFrames(t, dir)
	if beforeFrames.maxGroupedRaw <= rewriteBlockBatchZSTDMaxRawBytes {
		t.Fatalf("expected pre-existing grouped frame > %d bytes, got %+v", rewriteBlockBatchZSTDMaxRawBytes, beforeFrames)
	}

	prep, err := PrepareSnapshot(context.Background(), dir, SnapshotPolicy{SegmentTargetBytes: 16 << 20})
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}
	if !prep.NeedsRewrite || !prep.Rewritten {
		t.Fatalf("expected rewrite, got %+v", prep)
	}

	afterFrames := scanSnapshotValueLogFrames(t, dir)
	if afterFrames.groupedFrames < 2 {
		t.Fatalf("expected oversized frame to be split into >= 2 grouped frames, got %+v", afterFrames)
	}
	if afterFrames.maxGroupedRaw > rewriteBlockBatchZSTDMaxRawBytes {
		t.Fatalf("PrepareSnapshot under default auto emitted grouped frame raw=%d > %d (codecs=%v)", afterFrames.maxGroupedRaw, rewriteBlockBatchZSTDMaxRawBytes, afterFrames.codecs)
	}

	verifySnapshotLogicalParity(t, dir, opts, expected)
}

func TestPrepareSnapshot_CapsSingleSegmentOversizedGroupedFrame(t *testing.T) {
	dir := t.TempDir()
	const (
		valSize = 8 << 10 // 8 KiB
		rows    = 64      // 512 KiB raw (> 256 KiB cap) in a single segment
	)
	expected := make(map[string][]byte, rows)

	opts := Options{
		Dir:                    dir,
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
		ValueLog: ValueLogOptions{
			CompressionGoal: CompressionGoalAuto,
			Compression:     ValueLogCompressionBlock,
			BlockCodec:      ValueLogBlockLZ4,
			ForcePointers:   true,
		},
	}
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	vals := make([][]byte, rows)
	for i := 0; i < rows; i++ {
		vals[i] = makeSnapshotCompressibleValue(i, valSize)
	}
	ptrs := writeGroupedFrameSegment(t, dir, 0, 1, valuelog.BlockCodecLZ4, 1, vals)
	b := db.NewBatch().(*Batch)
	for i, ptr := range ptrs {
		k := fmt.Sprintf("k%04d", i)
		expected[k] = vals[i]
		if err := b.SetPointer([]byte(k), ptr); err != nil {
			t.Fatalf("SetPointer %s: %v", k, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("b Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db Close: %v", err)
	}

	layout, sparse, err := snapshotLayout(dir, 16<<20)
	if err != nil {
		t.Fatalf("snapshotLayout: %v", err)
	}
	if layout.ValueFiles != 1 || sparse {
		t.Fatalf("expected single non-sparse segment, got layout=%+v sparse=%v", layout, sparse)
	}
	beforeFrames := scanSnapshotValueLogFrames(t, dir)
	if beforeFrames.maxGroupedRaw <= rewriteBlockBatchZSTDMaxRawBytes {
		t.Fatalf("expected pre-existing grouped frame > %d bytes, got %+v", rewriteBlockBatchZSTDMaxRawBytes, beforeFrames)
	}

	prep, err := PrepareSnapshot(context.Background(), dir, SnapshotPolicy{SegmentTargetBytes: 16 << 20})
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}
	if !prep.NeedsRewrite || !prep.Rewritten {
		t.Fatalf("expected single-segment oversized frame rewrite, got %+v", prep)
	}

	afterFrames := scanSnapshotValueLogFrames(t, dir)
	if afterFrames.groupedFrames < 2 {
		t.Fatalf("expected oversized frame to be split into >= 2 grouped frames, got %+v", afterFrames)
	}
	if afterFrames.maxGroupedRaw > rewriteBlockBatchZSTDMaxRawBytes {
		t.Fatalf("PrepareSnapshot emitted grouped frame raw=%d > %d (codecs=%v)", afterFrames.maxGroupedRaw, rewriteBlockBatchZSTDMaxRawBytes, afterFrames.codecs)
	}
	verifySnapshotLogicalParity(t, dir, opts, expected)

	paths, err := filepath.Glob(filepath.Join(resolveStorageLayout(dir).valueVLogDir, "*.log"))
	if err != nil || len(paths) != 1 {
		t.Fatalf("expected 1 segment after rewrite, got %v err=%v", paths, err)
	}
	beforeInfo, err := os.Stat(paths[0])
	if err != nil {
		t.Fatalf("Stat before retry: %v", err)
	}

	noop, err := PrepareSnapshot(context.Background(), dir, SnapshotPolicy{SegmentTargetBytes: 16 << 20})
	if err != nil {
		t.Fatalf("second PrepareSnapshot: %v", err)
	}
	if noop.NeedsRewrite || noop.Rewritten || noop.After != prep.After {
		t.Fatalf("expected idempotent no-op, got %+v (prev=%+v)", noop, prep)
	}
	afterInfo, err := os.Stat(paths[0])
	if err != nil {
		t.Fatalf("Stat after retry: %v", err)
	}
	if !os.SameFile(beforeInfo, afterInfo) || !beforeInfo.ModTime().Equal(afterInfo.ModTime()) {
		t.Fatalf("idempotent PrepareSnapshot replaced segment %s", paths[0])
	}
}

func TestPrepareSnapshot_InvalidRecordBeforeOversizedFrame(t *testing.T) {
	for _, tc := range []struct {
		name   string
		header func(origLen int) [valuelog.HeaderSize]byte
	}{
		{
			name: "invalid_version",
			header: func(_ int) [valuelog.HeaderSize]byte {
				var hdr [valuelog.HeaderSize]byte
				hdr[4] = valuelog.Version + 1
				return hdr
			},
		},
		{
			name: "out_of_bounds_body_len",
			header: func(_ int) [valuelog.HeaderSize]byte {
				var hdr [valuelog.HeaderSize]byte
				hdr[4] = valuelog.Version
				binary.LittleEndian.PutUint32(hdr[16:20], ^uint32(0))
				return hdr
			},
		},
		{
			name: "body_len_just_past_eof",
			header: func(origLen int) [valuelog.HeaderSize]byte {
				var hdr [valuelog.HeaderSize]byte
				hdr[4] = valuelog.Version
				binary.LittleEndian.PutUint32(hdr[16:20], uint32(origLen+1))
				return hdr
			},
		},
		{
			name: "in_bounds_body_len_spanning_live_frame",
			header: func(origLen int) [valuelog.HeaderSize]byte {
				var hdr [valuelog.HeaderSize]byte
				hdr[4] = valuelog.Version
				binary.LittleEndian.PutUint32(hdr[16:20], uint32(origLen))
				return hdr
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			const (
				valSize = 8 << 10 // 8 KiB
				rows    = 64      // 512 KiB raw (> 256 KiB cap) in a single segment
			)

			opts := Options{
				Dir:                    dir,
				ResolvedProfile:        ProfileNoWALFast,
				Durability:             DurabilityWALOffRelaxed,
				DisableBackgroundPrune: true,
				ValueLog: ValueLogOptions{
					CompressionGoal: CompressionGoalAuto,
					Compression:     ValueLogCompressionBlock,
					BlockCodec:      ValueLogBlockLZ4,
					ForcePointers:   true,
				},
			}
			db, err := Open(opts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}

			vals := make([][]byte, rows)
			for i := 0; i < rows; i++ {
				vals[i] = makeSnapshotCompressibleValue(i, valSize)
			}
			ptrs := writeGroupedFrameSegment(t, dir, 0, 1, valuelog.BlockCodecLZ4, 1, vals)

			beforeFrames := scanSnapshotValueLogFrames(t, dir)
			if beforeFrames.maxGroupedRaw <= rewriteBlockBatchZSTDMaxRawBytes {
				t.Fatalf("expected pre-existing grouped frame > %d bytes, got %+v", rewriteBlockBatchZSTDMaxRawBytes, beforeFrames)
			}

			// Prepend an invalid unreferenced record header before the valid oversized frame.
			segPath := filepath.Join(resolveStorageLayout(dir).valueVLogDir, "value-l0-000001.log")
			orig, err := os.ReadFile(segPath)
			if err != nil {
				t.Fatalf("ReadFile %s: %v", segPath, err)
			}
			hdr := tc.header(len(orig))
			prefixed := make([]byte, 0, len(hdr)+len(orig))
			prefixed = append(prefixed, hdr[:]...)
			prefixed = append(prefixed, orig...)
			if err := os.WriteFile(segPath, prefixed, 0o644); err != nil {
				t.Fatalf("WriteFile %s: %v", segPath, err)
			}

			b := db.NewBatch().(*Batch)
			for i, ptr := range ptrs {
				ptr.Offset += uint64(len(hdr))
				k := fmt.Sprintf("k%04d", i)
				if err := b.SetPointer([]byte(k), ptr); err != nil {
					t.Fatalf("SetPointer %s: %v", k, err)
				}
			}
			if err := b.WriteSync(); err != nil {
				t.Fatalf("WriteSync: %v", err)
			}
			if err := b.Close(); err != nil {
				t.Fatalf("b Close: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("db Close: %v", err)
			}

			layout, sparse, err := snapshotLayout(dir, 16<<20)
			if err != nil {
				t.Fatalf("snapshotLayout: %v", err)
			}
			if layout.ValueFiles != 1 || sparse {
				t.Fatalf("expected single non-sparse segment, got layout=%+v sparse=%v", layout, sparse)
			}

			prep, err := PrepareSnapshot(context.Background(), dir, SnapshotPolicy{SegmentTargetBytes: 16 << 20})
			if !errors.Is(err, valuelog.ErrCorrupt) {
				t.Fatalf("expected ErrCorrupt when invalid record precedes oversized frame, got prep=%+v err=%v", prep, err)
			}
			if prep.Rewritten {
				t.Fatalf("unexpected rewrite on corrupt segment scan: %+v", prep)
			}
		})
	}
}

func TestPrepareSnapshot_CapsOversizedUncompressedGroupedFrameWhenCompressionOff(t *testing.T) {
	dir := t.TempDir()
	const (
		valSize  = 8 << 10 // 8 KiB
		seg1Rows = 64      // 512 KiB raw (> 256 KiB cap)
		seg2Rows = 8       // 64 KiB raw (second segment forces consolidation)
	)
	expected := make(map[string][]byte, seg1Rows+seg2Rows)

	opts := Options{
		Dir:                    dir,
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
		ValueLog: ValueLogOptions{
			Compression:   ValueLogCompressionOff,
			ForcePointers: true,
		},
	}
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	seg1Vals := make([][]byte, seg1Rows)
	for i := 0; i < seg1Rows; i++ {
		seg1Vals[i] = makeSnapshotCompressibleValue(i, valSize)
	}
	seg2Vals := make([][]byte, seg2Rows)
	for i := 0; i < seg2Rows; i++ {
		seg2Vals[i] = makeSnapshotCompressibleValue(seg1Rows+i, valSize)
	}

	// Uncompressed, dictionary-free grouped frames with compression disabled.
	ptrs1 := writeGroupedFrameSegment(t, dir, 0, 1, valuelog.BlockCodecNone, 1, seg1Vals)
	ptrs2 := writeGroupedFrameSegment(t, dir, 0, 2, valuelog.BlockCodecNone, 1000, seg2Vals)

	b := db.NewBatch().(*Batch)
	for i, ptr := range ptrs1 {
		k := fmt.Sprintf("k%04d", i)
		expected[k] = seg1Vals[i]
		if err := b.SetPointer([]byte(k), ptr); err != nil {
			t.Fatalf("SetPointer %s: %v", k, err)
		}
	}
	for i, ptr := range ptrs2 {
		k := fmt.Sprintf("k%04d", seg1Rows+i)
		expected[k] = seg2Vals[i]
		if err := b.SetPointer([]byte(k), ptr); err != nil {
			t.Fatalf("SetPointer %s: %v", k, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("b Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db Close: %v", err)
	}

	beforeFrames := scanSnapshotValueLogFrames(t, dir)
	if beforeFrames.maxGroupedRaw <= rewriteBlockBatchZSTDMaxRawBytes {
		t.Fatalf("expected pre-existing uncompressed grouped frame > %d bytes, got %+v", rewriteBlockBatchZSTDMaxRawBytes, beforeFrames)
	}

	prep, err := PrepareSnapshot(context.Background(), dir, SnapshotPolicy{SegmentTargetBytes: 16 << 20})
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}
	if !prep.NeedsRewrite || !prep.Rewritten {
		t.Fatalf("expected rewrite with compression off, got %+v", prep)
	}

	afterFrames := scanSnapshotValueLogFrames(t, dir)
	if afterFrames.maxGroupedRaw > rewriteBlockBatchZSTDMaxRawBytes {
		t.Fatalf("PrepareSnapshot with ValueLogCompressionOff emitted grouped frame raw=%d > %d (codecs=%v)", afterFrames.maxGroupedRaw, rewriteBlockBatchZSTDMaxRawBytes, afterFrames.codecs)
	}
	if afterFrames.groupedFrames != 1 || afterFrames.maxGroupedRaw != seg2Rows*valSize {
		t.Fatalf("expected only the 64 KiB grouped frame to remain, got %+v", afterFrames)
	}
	verifySnapshotLogicalParity(t, dir, opts, expected)

	noop, err := PrepareSnapshot(context.Background(), dir, SnapshotPolicy{SegmentTargetBytes: 16 << 20})
	if err != nil {
		t.Fatalf("second PrepareSnapshot: %v", err)
	}
	if noop.NeedsRewrite || noop.Rewritten {
		t.Fatalf("expected idempotent no-op, got %+v", noop)
	}
}

func TestPrepareSnapshot_SplitsOversizedFrameForSystemOnlyPointer(t *testing.T) {
	dir := t.TempDir()
	const (
		valSize = 8 << 10 // 8 KiB
		rows    = 64      // 512 KiB raw (> 256 KiB cap) in one LZ4 grouped frame
	)

	opts := Options{
		Dir:                    dir,
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
		ValueLog: ValueLogOptions{
			CompressionGoal: CompressionGoalAuto,
			Compression:     ValueLogCompressionBlock,
			BlockCodec:      ValueLogBlockLZ4,
			ForcePointers:   true,
		},
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	vals := make([][]byte, rows)
	for i := 0; i < rows; i++ {
		vals[i] = makeSnapshotCompressibleValue(i, valSize)
	}
	ptrs := writeGroupedFrameSegment(t, dir, 0, 1, valuelog.BlockCodecLZ4, 1, vals)

	// Reference the oversized ordinary-segment frame exclusively from system entries,
	// covering multiple sub-indices to verify pointer-mapping preservation when split.
	sysExpected := make(map[string][]byte, 3)
	sysOps := make([]SystemKVOp, 0, 3)
	for _, idx := range []int{0, 17, rows - 1} {
		k := fmt.Sprintf("meta/sys-ptr-%02d", idx)
		sysExpected[k] = vals[idx]
		sysOps = append(sysOps, SystemKVOp{
			Key:       []byte(k),
			ValuePtr:  ptrs[idx],
			IsPointer: true,
		})
	}
	if err := d.ApplySystemOps(sysOps, true); err != nil {
		t.Fatalf("ApplySystemOps: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("db Close: %v", err)
	}

	beforeFrames := scanSnapshotValueLogFrames(t, dir)
	if beforeFrames.maxGroupedRaw <= rewriteBlockBatchZSTDMaxRawBytes {
		t.Fatalf("expected pre-existing grouped frame > %d bytes, got %+v", rewriteBlockBatchZSTDMaxRawBytes, beforeFrames)
	}

	prep, err := PrepareSnapshot(context.Background(), dir, SnapshotPolicy{SegmentTargetBytes: 16 << 20})
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}
	if !prep.NeedsRewrite || !prep.Rewritten {
		t.Fatalf("expected rewrite for system-only oversized frame, got %+v", prep)
	}

	afterFrames := scanSnapshotValueLogFrames(t, dir)
	if afterFrames.maxGroupedRaw > rewriteBlockBatchZSTDMaxRawBytes {
		t.Fatalf("PrepareSnapshot left oversized grouped frame raw=%d > %d (codecs=%v)", afterFrames.maxGroupedRaw, rewriteBlockBatchZSTDMaxRawBytes, afterFrames.codecs)
	}
	if afterFrames.groupedFrames != 0 {
		t.Fatalf("expected system-only oversized grouped frame to be split into individual records, got %+v", afterFrames)
	}
	if afterFrames.totalRecords != rows {
		t.Fatalf("expected %d individual records after split, got %+v", rows, afterFrames)
	}

	ro := opts
	ro.ReadOnly = true
	rd, err := Open(ro)
	if err != nil {
		t.Fatalf("Open read-only: %v", err)
	}
	for k, want := range sysExpected {
		got, err := rd.GetSystem([]byte(k))
		if err != nil {
			rd.Close()
			t.Fatalf("GetSystem %s: %v", k, err)
		}
		if !bytes.Equal(got, want) {
			rd.Close()
			t.Fatalf("system value mismatch for %s: got len=%d want len=%d", k, len(got), len(want))
		}
	}
	if err := rd.Close(); err != nil {
		t.Fatalf("read-only Close: %v", err)
	}

	paths, err := filepath.Glob(filepath.Join(resolveStorageLayout(dir).valueVLogDir, "*.log"))
	if err != nil || len(paths) != 1 {
		t.Fatalf("expected 1 segment after rewrite, got %v err=%v", paths, err)
	}
	beforeInfo, err := os.Stat(paths[0])
	if err != nil {
		t.Fatalf("Stat before retry: %v", err)
	}

	noop, err := PrepareSnapshot(context.Background(), dir, SnapshotPolicy{SegmentTargetBytes: 16 << 20})
	if err != nil {
		t.Fatalf("second PrepareSnapshot: %v", err)
	}
	if noop.NeedsRewrite || noop.Rewritten || noop.After != prep.After {
		t.Fatalf("expected idempotent no-op on second PrepareSnapshot, got %+v (prev=%+v)", noop, prep)
	}
	afterInfo, err := os.Stat(paths[0])
	if err != nil {
		t.Fatalf("Stat after retry: %v", err)
	}
	if !os.SameFile(beforeInfo, afterInfo) || !beforeInfo.ModTime().Equal(afterInfo.ModTime()) {
		t.Fatalf("idempotent PrepareSnapshot replaced segment %s", paths[0])
	}
}

func TestValueLogRewriteOffline_KeepsDefaultFrameCap(t *testing.T) {
	dir := t.TempDir()
	const (
		valSize = 8 << 10
		rows    = 64 // 512 KiB raw in one LZ4 grouped frame
	)
	expected := make(map[string][]byte, rows)
	opts := Options{
		Dir:                    dir,
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
		ValueLog: ValueLogOptions{
			CompressionGoal: CompressionGoalAuto,
			Compression:     ValueLogCompressionBlock,
			BlockCodec:      ValueLogBlockLZ4,
			ForcePointers:   true,
		},
	}
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	vals := make([][]byte, rows)
	for i := 0; i < rows; i++ {
		vals[i] = makeSnapshotCompressibleValue(i, valSize)
	}
	ptrs := writeGroupedFrameSegment(t, dir, 0, 1, valuelog.BlockCodecLZ4, 1, vals)
	b := db.NewBatch().(*Batch)
	for i, ptr := range ptrs {
		k := fmt.Sprintf("k%04d", i)
		expected[k] = vals[i]
		if err := b.SetPointer([]byte(k), ptr); err != nil {
			t.Fatalf("SetPointer %s: %v", k, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("b Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db Close: %v", err)
	}

	if _, err := ValueLogRewriteOffline(opts); err != nil {
		t.Fatalf("ValueLogRewriteOffline: %v", err)
	}
	after := scanSnapshotValueLogFrames(t, dir)
	// CP6 (#1177, 6a802326): ValueLogRewriteOffline applies offlineDec.TargetFrameBytes
	// unconditionally across codecs (128 KiB for GoalAuto at TierColdCompact), bounding
	// grouped LZ4 frames to <= 128 KiB instead of keeping oversized >256 KiB frames.
	if after.maxGroupedRaw <= 0 || after.maxGroupedRaw > 128<<10 {
		t.Fatalf("expected ordinary ValueLogRewriteOffline to cap grouped LZ4 frames at 128 KiB, got %+v", after)
	}
	verifySnapshotLogicalParity(t, dir, opts, expected)
}

func writeGroupedFrameSegment(t *testing.T, dir string, lane, seq uint32, codec valuelog.BlockCodec, baseRID uint64, values [][]byte) []page.ValuePtr {
	t.Helper()
	fileID, err := valuelog.EncodeFileID(lane, seq)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	segDir := resolveStorageLayout(dir).valueVLogDir
	if err := os.MkdirAll(segDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	path := filepath.Join(segDir, fmt.Sprintf("value-l%d-%06d.log", lane, seq))
	w, err := valuelog.NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if codec != valuelog.BlockCodecNone {
		w.SetBlockCompression(codec, true)
	}
	records := make([]valuelog.Record, len(values))
	for i, v := range values {
		records[i] = valuelog.Record{RID: baseRID + uint64(i), Value: v}
	}
	ptrs, err := w.AppendFrame(0, nil, records)
	if err != nil {
		t.Fatalf("AppendFrame: %v", err)
	}
	if err := w.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	registerTestValueLogProducer(t, dir, path, fileID)
	return ptrs
}

func verifySnapshotLogicalParity(t *testing.T, dir string, opts Options, expected map[string][]byte) {
	t.Helper()
	ro := opts
	ro.ReadOnly = true
	d, err := Open(ro)
	if err != nil {
		t.Fatalf("Open read-only: %v", err)
	}
	defer d.Close()
	for k, want := range expected {
		got, err := d.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get %s: %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("value mismatch for %s: got len=%d want len=%d", k, len(got), len(want))
		}
	}
}
