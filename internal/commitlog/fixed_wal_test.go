package commitlog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestFixedWALImmutableCaptureAndCorruption(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed-container publication is unsupported on this platform")
	}
	dir := t.TempDir()
	journal, err := openFixedTestCommandJournal(dir, CommandJournalOptions{SegmentTargetBytes: 4096, CaptureStableResources: true})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if _, err = journal.AppendCommand(fixedWALTestBarrier()); err != nil {
			t.Fatal(err)
		}
		capture, e := journal.CaptureSync(nil)
		if e != nil {
			t.Fatal(e)
		}
		if e = capture.Sync(); e != nil {
			t.Fatal(e)
		}
		capture.Release()
	}
	path := journal.path
	state, _, err := loadFixedWAL(journal.writer.f)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.extents) != 2 {
		t.Fatalf("extents=%d", len(state.extents))
	}
	image, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = journal.Close(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		mutate  func([]byte)
		corrupt bool
	}{
		{"intact", func([]byte) {}, false},
		{"torn_redundant_footer", func(p []byte) { clear(p[state.extents[1].end-fixedWALWitnessSize : state.extents[1].end-16]) }, false},
		{"zero_ack_start", func(p []byte) { clear(p[state.extents[1].physical : state.extents[1].physical+fixedWALWitnessSize]) }, true},
		{"zero_ack_inner_header", func(p []byte) { off := state.extents[1].physical + fixedWALWitnessSize; clear(p[off : off+8]) }, true},
		{"ack_payload_crc", func(p []byte) { p[state.extents[1].physical+fixedWALWitnessSize+20] ^= 1 }, true},
		{"stale_suffix", func(p []byte) { copy(p[state.physical+64:], []byte("unaccounted suffix")) }, true},
		{"foreign_intact_footer", func(p []byte) {
			copy(p[state.extents[1].end-fixedWALWitnessSize:state.extents[1].end], p[state.extents[0].end-fixedWALWitnessSize:state.extents[0].end])
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			variant := bytes.Clone(image)
			tc.mutate(variant)
			target := filepath.Join(t.TempDir(), CommandSegmentName(0, 1))
			if err := os.WriteFile(target, variant, 0600); err != nil {
				t.Fatal(err)
			}
			reader, err := NewReader(target)
			if tc.corrupt {
				if !errors.Is(err, ErrCorrupt) {
					t.Fatalf("err=%v want corruption", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			for lsn := uint64(1); lsn <= 2; lsn++ {
				env, e := reader.ReadCommandFrameV2()
				if e != nil || env.LSN != lsn {
					t.Fatalf("frame=%+v err=%v", env, e)
				}
			}
			recovered, e := openFixedTestCommandJournal(filepath.Dir(target), CommandJournalOptions{SegmentTargetBytes: 4096})
			if e != nil {
				t.Fatal(e)
			}
			defer recovered.Close()
			if recovered.NextLSN() != 3 {
				t.Fatalf("next=%d", recovered.NextLSN())
			}
			if info, e := os.Stat(target); e != nil || info.Size() != int64(len(image)) {
				t.Fatalf("fixed size changed: %v %v", info, e)
			}
		})
	}
}

func TestFixedWALRepairRetainsImmutablePrefix(t *testing.T) {
	_, path, offset, original := fixedWALRepairFixture(t)
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	state, _, err := loadFixedWAL(file)
	if err != nil {
		t.Fatal(err)
	}
	prefix := original[:state.extents[0].end]
	if err = TruncateLogicalFile(&file, offset); err != nil {
		t.Fatal(err)
	}
	after := make([]byte, len(prefix))
	if _, err = file.ReadAt(after, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(prefix, after) {
		t.Fatal("repair changed retained prefix bytes")
	}
	loaded, _, err := loadFixedWAL(file)
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded.extents) != 1 {
		t.Fatalf("extents=%d", len(loaded.extents))
	}
}

func fixedWALTestBarrier() CommandEnvelope {
	env := NewDurablePrefixBarrierV1(1, 0)
	env.LSN = 0
	return env
}

func TestFixedWALEncodeReusePreservesFramesAndZeroPadding(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed-container publication is unsupported on this platform")
	}
	journal, err := openFixedTestCommandJournal(t.TempDir(), CommandJournalOptions{SegmentTargetBytes: 16 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()

	// Exercise growth, reuse for a smaller image, and multiple pending frames.
	// Poisoning encode scratch after its buffered copy makes stale padding and
	// accidental aliasing observable through the strict recovery reader.
	for _, sizes := range [][]int{{1024}, {7, 128}, {3}} {
		for _, size := range sizes {
			if _, err := journal.AppendCommand(fixedWALLifecycleFrame(t, size)); err != nil {
				t.Fatal(err)
			}
		}
		if err := journal.writer.bw.Flush(); err != nil {
			t.Fatal(err)
		}
		for i := range journal.writer.scratch[:cap(journal.writer.scratch)] {
			journal.writer.scratch[:cap(journal.writer.scratch)][i] = 0xa5
		}
		if err := journal.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	reader, err := NewReader(journal.path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	for i, size := range []int{1024, 7, 128, 3} {
		env, err := reader.ReadCommandFrameV2()
		if err != nil {
			t.Fatal(err)
		}
		if env.LSN != uint64(i+1) || !bytes.Equal(env.Payload, fixedWALLifecycleFrame(t, size).Payload) {
			t.Fatalf("recovered frame %d changed after encode reuse", i+1)
		}
	}
}

func TestInspectFixedWALLeadingFrames(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed-container publication is unsupported on this platform")
	}

	makeFrame := func(dur CommandDurabilityClass, size int) CommandEnvelope {
		env := fixedWALLifecycleFrame(t, size)
		env.DurabilityClass = dur
		return env
	}

	// 1. Mixed durable+relaxed fixed WAL with corrupted relaxed suffix reports
	// HasNonRelaxedFrame=true even though NewReader fails upfront.
	t.Run("mixed_durable_relaxed_corrupt_tail", func(t *testing.T) {
		dir := t.TempDir()
		journal, err := openFixedTestCommandJournal(dir, CommandJournalOptions{SegmentTargetBytes: 16 << 10})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := journal.AppendCommand(makeFrame(CommandDurabilityDurable, 256)); err != nil {
			t.Fatal(err)
		}
		if _, err := journal.AppendCommand(makeFrame(CommandDurabilityRelaxed, 256)); err != nil {
			t.Fatal(err)
		}
		if err := journal.Sync(); err != nil {
			t.Fatal(err)
		}
		path := journal.path
		state, _, err := loadFixedWAL(journal.writer.f)
		if err != nil {
			t.Fatal(err)
		}
		if len(state.extents) != 2 {
			t.Fatalf("extents=%d want 2", len(state.extents))
		}
		corruptOff := state.extents[1].physical + fixedWALWitnessSize + state.extents[1].length - 8
		if err := journal.Close(); err != nil {
			t.Fatal(err)
		}
		image, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for i := int64(0); i < 8; i++ {
			image[corruptOff+i] ^= 0xff
		}
		if err := os.WriteFile(path, image, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := NewReader(path); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("NewReader err=%v want ErrCorrupt", err)
		}
		summary, err := InspectFixedWALLeadingFrames(path)
		if err != nil {
			t.Fatalf("InspectFixedWALLeadingFrames: %v", err)
		}
		if !summary.IsFixed || !summary.HasNonRelaxedFrame {
			t.Fatalf("summary=%+v want IsFixed=true HasNonRelaxedFrame=true", summary)
		}
	})

	// 2. Relaxed prefix followed by a torn durable extent (intact V2 header,
	// damaged payload) also reports HasNonRelaxedFrame=true.
	t.Run("relaxed_then_torn_durable_extent", func(t *testing.T) {
		dir := t.TempDir()
		journal, err := openFixedTestCommandJournal(dir, CommandJournalOptions{SegmentTargetBytes: 16 << 10})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := journal.AppendCommand(makeFrame(CommandDurabilityRelaxed, 256)); err != nil {
			t.Fatal(err)
		}
		if _, err := journal.AppendCommand(makeFrame(CommandDurabilityDurable, 256)); err != nil {
			t.Fatal(err)
		}
		if err := journal.Sync(); err != nil {
			t.Fatal(err)
		}
		path := journal.path
		state, _, err := loadFixedWAL(journal.writer.f)
		if err != nil {
			t.Fatal(err)
		}
		corruptOff := state.extents[1].physical + fixedWALWitnessSize + state.extents[1].length - 8
		if err := journal.Close(); err != nil {
			t.Fatal(err)
		}
		image, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for i := int64(0); i < 8; i++ {
			image[corruptOff+i] ^= 0xff
		}
		if err := os.WriteFile(path, image, 0o600); err != nil {
			t.Fatal(err)
		}
		summary, err := InspectFixedWALLeadingFrames(path)
		if err != nil {
			t.Fatalf("InspectFixedWALLeadingFrames: %v", err)
		}
		if !summary.IsFixed || !summary.HasNonRelaxedFrame {
			t.Fatalf("summary=%+v want IsFixed=true HasNonRelaxedFrame=true", summary)
		}
	})

	// 3. Pure-relaxed fixed WAL with corrupted second extent reports
	// HasNonRelaxedFrame=false and MaxValidLSN=1.
	t.Run("pure_relaxed_corrupt_tail", func(t *testing.T) {
		dir := t.TempDir()
		journal, err := openFixedTestCommandJournal(dir, CommandJournalOptions{SegmentTargetBytes: 16 << 10})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := journal.AppendCommand(makeFrame(CommandDurabilityRelaxed, 256)); err != nil {
			t.Fatal(err)
		}
		if _, err := journal.AppendCommand(makeFrame(CommandDurabilityRelaxed, 256)); err != nil {
			t.Fatal(err)
		}
		if err := journal.Sync(); err != nil {
			t.Fatal(err)
		}
		path := journal.path
		state, _, err := loadFixedWAL(journal.writer.f)
		if err != nil {
			t.Fatal(err)
		}
		corruptOff := state.extents[1].physical + fixedWALWitnessSize + state.extents[1].length - 8
		if err := journal.Close(); err != nil {
			t.Fatal(err)
		}
		image, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for i := int64(0); i < 8; i++ {
			image[corruptOff+i] ^= 0xff
		}
		if err := os.WriteFile(path, image, 0o600); err != nil {
			t.Fatal(err)
		}
		summary, err := InspectFixedWALLeadingFrames(path)
		if err != nil {
			t.Fatalf("InspectFixedWALLeadingFrames: %v", err)
		}
		if !summary.IsFixed || summary.HasNonRelaxedFrame || summary.Inconclusive || summary.MaxValidLSN != 2 {
			t.Fatalf("summary=%+v want IsFixed=true HasNonRelaxedFrame=false Inconclusive=false MaxValidLSN=2", summary)
		}
	})

	// 4. Crash-truncated fixed WAL mid-durable-extent (info.Size() < capacity)
	// with intact extent witness + V2 header still reports HasNonRelaxedFrame=true.
	t.Run("truncated_mid_durable_extent", func(t *testing.T) {
		dir := t.TempDir()
		journal, err := openFixedTestCommandJournal(dir, CommandJournalOptions{SegmentTargetBytes: 16 << 10})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := journal.AppendCommand(makeFrame(CommandDurabilityRelaxed, 256)); err != nil {
			t.Fatal(err)
		}
		if _, err := journal.AppendCommand(makeFrame(CommandDurabilityDurable, 256)); err != nil {
			t.Fatal(err)
		}
		if err := journal.Sync(); err != nil {
			t.Fatal(err)
		}
		path := journal.path
		state, _, err := loadFixedWAL(journal.writer.f)
		if err != nil {
			t.Fatal(err)
		}
		truncSize := state.extents[1].physical + fixedWALWitnessSize + segmentHeaderSize + 64
		if err := journal.Close(); err != nil {
			t.Fatal(err)
		}
		if err := os.Truncate(path, truncSize); err != nil {
			t.Fatal(err)
		}
		summary, err := InspectFixedWALLeadingFrames(path)
		if err != nil {
			t.Fatalf("InspectFixedWALLeadingFrames: %v", err)
		}
		if !summary.IsFixed || !summary.HasNonRelaxedFrame {
			t.Fatalf("summary=%+v want IsFixed=true HasNonRelaxedFrame=true", summary)
		}
	})

	// 5. Corrupted outer segmentHeader length (zero AND nonzero short 1..55 B)
	// on durable extent still detects V2 durable identity.
	t.Run("corrupt_outer_length_durable_extent", func(t *testing.T) {
		for _, badLen := range []uint32{0, 12, 55} {
			dir := t.TempDir()
			journal, err := openFixedTestCommandJournal(dir, CommandJournalOptions{SegmentTargetBytes: 16 << 10})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := journal.AppendCommand(makeFrame(CommandDurabilityDurable, 256)); err != nil {
				t.Fatal(err)
			}
			if err := journal.Sync(); err != nil {
				t.Fatal(err)
			}
			path := journal.path
			state, _, err := loadFixedWAL(journal.writer.f)
			if err != nil {
				t.Fatal(err)
			}
			lenOff := state.extents[0].physical + fixedWALWitnessSize
			if err := journal.Close(); err != nil {
				t.Fatal(err)
			}
			image, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			binary.LittleEndian.PutUint32(image[lenOff:lenOff+4], badLen)
			if err := os.WriteFile(path, image, 0o600); err != nil {
				t.Fatal(err)
			}
			summary, err := InspectFixedWALLeadingFrames(path)
			if err != nil {
				t.Fatalf("InspectFixedWALLeadingFrames(badLen=%d): %v", badLen, err)
			}
			if !summary.IsFixed || !summary.HasNonRelaxedFrame {
				t.Fatalf("badLen=%d summary=%+v want IsFixed=true HasNonRelaxedFrame=true", badLen, summary)
			}
		}
	})

	// 6. Corrupt relaxed extent 0 (with intact witness) followed by intact
	// durable extent 1 still detects HasNonRelaxedFrame=true.
	t.Run("corrupt_relaxed_prefix_before_durable_extent", func(t *testing.T) {
		dir := t.TempDir()
		journal, err := openFixedTestCommandJournal(dir, CommandJournalOptions{SegmentTargetBytes: 16 << 10})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := journal.AppendCommand(makeFrame(CommandDurabilityRelaxed, 256)); err != nil {
			t.Fatal(err)
		}
		if _, err := journal.AppendCommand(makeFrame(CommandDurabilityDurable, 256)); err != nil {
			t.Fatal(err)
		}
		if err := journal.Sync(); err != nil {
			t.Fatal(err)
		}
		path := journal.path
		state, _, err := loadFixedWAL(journal.writer.f)
		if err != nil {
			t.Fatal(err)
		}
		corruptOff := state.extents[0].physical + fixedWALWitnessSize + state.extents[0].length - 8
		if err := journal.Close(); err != nil {
			t.Fatal(err)
		}
		image, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for i := int64(0); i < 8; i++ {
			image[corruptOff+i] ^= 0xff
		}
		if err := os.WriteFile(path, image, 0o600); err != nil {
			t.Fatal(err)
		}
		summary, err := InspectFixedWALLeadingFrames(path)
		if err != nil {
			t.Fatalf("InspectFixedWALLeadingFrames: %v", err)
		}
		if !summary.IsFixed || !summary.HasNonRelaxedFrame {
			t.Fatalf("summary=%+v want IsFixed=true HasNonRelaxedFrame=true", summary)
		}
	})

	// 7. Corrupt relaxed extent 0 followed by intact relaxed extent 1 still
	// records extent 1's LSN in MaxValidLSN.
	t.Run("corrupt_relaxed_extent0_intact_relaxed_extent1_records_lsn", func(t *testing.T) {
		dir := t.TempDir()
		journal, err := openFixedTestCommandJournal(dir, CommandJournalOptions{SegmentTargetBytes: 16 << 10})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := journal.AppendCommand(makeFrame(CommandDurabilityRelaxed, 256)); err != nil {
			t.Fatal(err)
		}
		if _, err := journal.AppendCommand(makeFrame(CommandDurabilityRelaxed, 256)); err != nil {
			t.Fatal(err)
		}
		if err := journal.Sync(); err != nil {
			t.Fatal(err)
		}
		path := journal.path
		state, _, err := loadFixedWAL(journal.writer.f)
		if err != nil {
			t.Fatal(err)
		}
		corruptOff := state.extents[0].physical + fixedWALWitnessSize + state.extents[0].length - 8
		if err := journal.Close(); err != nil {
			t.Fatal(err)
		}
		image, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for i := int64(0); i < 8; i++ {
			image[corruptOff+i] ^= 0xff
		}
		if err := os.WriteFile(path, image, 0o600); err != nil {
			t.Fatal(err)
		}
		summary, err := InspectFixedWALLeadingFrames(path)
		if err != nil {
			t.Fatalf("InspectFixedWALLeadingFrames: %v", err)
		}
		if !summary.IsFixed || summary.HasNonRelaxedFrame || summary.Inconclusive || summary.MaxValidLSN != 2 {
			t.Fatalf("summary=%+v want IsFixed=true HasNonRelaxedFrame=false Inconclusive=false MaxValidLSN=2", summary)
		}
	})

	// 8. Invalid relaxedFrontier in container header marks scan Inconclusive
	// so recovery fails closed instead of silently truncating a durable frame.
	t.Run("invalid_relaxed_frontier_is_inconclusive", func(t *testing.T) {
		dir := t.TempDir()
		journal, err := openFixedTestCommandJournal(dir, CommandJournalOptions{SegmentTargetBytes: 16 << 10})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := journal.AppendCommand(makeFrame(CommandDurabilityDurable, 256)); err != nil {
			t.Fatal(err)
		}
		if err := journal.Sync(); err != nil {
			t.Fatal(err)
		}
		path := journal.path
		if err := journal.Close(); err != nil {
			t.Fatal(err)
		}
		image, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		// Unaligned relaxedFrontier fails loadFixedWAL and InspectFixedWALLeadingFrames header checks.
		binary.LittleEndian.PutUint64(image[fixedWALRelaxedFrontierOffset:fixedWALRelaxedFrontierOffset+8], fixedWALHeaderSize+7)
		if err := os.WriteFile(path, image, 0o600); err != nil {
			t.Fatal(err)
		}
		summary, err := InspectFixedWALLeadingFrames(path)
		if err != nil {
			t.Fatalf("InspectFixedWALLeadingFrames: %v", err)
		}
		if !summary.IsFixed || !summary.Inconclusive {
			t.Fatalf("summary=%+v want IsFixed=true Inconclusive=true", summary)
		}
	})

	// 9. Corrupted extent witness CRC marks scan Inconclusive.
	t.Run("corrupt_extent_witness_is_inconclusive", func(t *testing.T) {
		dir := t.TempDir()
		journal, err := openFixedTestCommandJournal(dir, CommandJournalOptions{SegmentTargetBytes: 16 << 10})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := journal.AppendCommand(makeFrame(CommandDurabilityDurable, 256)); err != nil {
			t.Fatal(err)
		}
		if err := journal.Sync(); err != nil {
			t.Fatal(err)
		}
		path := journal.path
		state, _, err := loadFixedWAL(journal.writer.f)
		if err != nil {
			t.Fatal(err)
		}
		witnessCRCOff := state.extents[0].physical + fixedWALWitnessSize - 4
		if err := journal.Close(); err != nil {
			t.Fatal(err)
		}
		image, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		image[witnessCRCOff] ^= 0xff
		if err := os.WriteFile(path, image, 0o600); err != nil {
			t.Fatal(err)
		}
		summary, err := InspectFixedWALLeadingFrames(path)
		if err != nil {
			t.Fatalf("InspectFixedWALLeadingFrames: %v", err)
		}
		if !summary.IsFixed || !summary.Inconclusive {
			t.Fatalf("summary=%+v want IsFixed=true Inconclusive=true", summary)
		}
	})

	// 10. Non-fixed stream file reports IsFixed=false.
	t.Run("non_fixed_stream", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "commit-l0-000001.log")
		if err := os.WriteFile(p, []byte("plain stream"), 0o600); err != nil {
			t.Fatal(err)
		}
		summary, err := InspectFixedWALLeadingFrames(p)
		if err != nil {
			t.Fatalf("InspectFixedWALLeadingFrames: %v", err)
		}
		if summary.IsFixed || summary.HasNonRelaxedFrame || summary.MaxValidLSN != 0 {
			t.Fatalf("summary=%+v want zero value for stream file", summary)
		}
	})
}
