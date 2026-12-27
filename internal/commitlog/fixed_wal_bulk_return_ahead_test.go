package commitlog

import (
	"errors"
	"io"
	"os"
	"testing"
)

func enterBulkPressureStreamForTest(t *testing.T, j *CommandJournal, stable bool) uint64 {
	t.Helper()
	bulkFrame := fixedWALLifecycleFrame(t, 1<<20)
	bulkFrame.Version = CommandFrameVersionV2
	bulkFrame.DurabilityClass = CommandDurabilityRelaxed

	var accepted uint64
	firstPath := j.Path()
	for i := 0; j.Path() == firstPath && i < 16; i++ {
		lsn, err := j.AppendCommand(bulkFrame)
		if err != nil {
			t.Fatal(err)
		}
		accepted++
		if lsn != accepted {
			t.Fatalf("LSN=%d want %d", lsn, accepted)
		}
		if err := j.Flush(); err != nil {
			t.Fatal(err)
		}
		if stable {
			fixedWALDrainRotations(t, j)
		}
	}
	if j.Path() == firstPath {
		t.Fatal("bulk appends did not rotate past initial fixed container")
	}
	if j.writer.fixed != nil || !j.writer.containerSelection.bulkStream {
		t.Fatalf("expected bulk_pressure_stream, got selection=%+v fixed=%v", j.writer.containerSelection, j.writer.fixed != nil)
	}
	return accepted
}

func TestFixedWALBulkStreamReturn_ClaimsAheadReserveZeroSyncReserve(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	for _, stable := range []bool{false, true} {
		name := "ordinary"
		if stable {
			name = "stable"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			j, err := OpenCommandJournal(dir, CommandJournalOptions{
				SegmentTargetBytes:     64 << 20,
				CaptureStableResources: stable,
				AllowFixedOnAPFS:       true,
			})
			if err != nil {
				t.Fatal(err)
			}
			if j.writer.fixed == nil {
				_ = j.Close()
				t.Skip("filesystem does not use fixed WAL containers")
			}

			accepted := enterBulkPressureStreamForTest(t, j, stable)
			beforeReturn := j.WriterDurabilityStats().FixedRotation

			smallFrame := fixedWALLifecycleFrame(t, 256)
			smallFrame.Version = CommandFrameVersionV2
			smallFrame.DurabilityClass = CommandDurabilityRelaxed

			// Write up to the ahead-start threshold and verify the background
			// 4 MiB fixed-WAL reserve starts and completes off-hot-path.
			for i := 0; i < bulkStreamSmallPointAheadStartThreshold; i++ {
				lsn, err := j.AppendCommand(smallFrame)
				if err != nil {
					t.Fatal(err)
				}
				accepted++
				if lsn != accepted {
					t.Fatalf("LSN=%d want %d", lsn, accepted)
				}
				if err := j.Flush(); err != nil {
					t.Fatal(err)
				}
			}
			aheadWait(t, j, func(s *fixedWALAheadSlot) bool {
				return s != nil && s.fromBulkStream && s.ready
			})

			// Complete the streak to trigger the return-to-fixed rotation.
			remaining := bulkStreamSmallPointReturnThreshold - bulkStreamSmallPointAheadStartThreshold
			for i := 0; i < remaining; i++ {
				lsn, err := j.AppendCommand(smallFrame)
				if err != nil {
					t.Fatal(err)
				}
				accepted++
				if lsn != accepted {
					t.Fatalf("LSN=%d want %d", lsn, accepted)
				}
				if err := j.Flush(); err != nil {
					t.Fatal(err)
				}
				if stable {
					fixedWALDrainRotations(t, j)
				}
			}

			if j.writer.fixed == nil {
				t.Fatalf("expected return to fixed WAL container after %d small frames; selection=%+v",
					bulkStreamSmallPointReturnThreshold, j.writer.containerSelection)
			}
			afterReturn := j.WriterDurabilityStats().FixedRotation
			if afterReturn.AheadClaims <= beforeReturn.AheadClaims {
				t.Fatalf("expected return-to-fixed to claim prepared ahead reserve: before=%+v after=%+v", beforeReturn, afterReturn)
			}
			if afterReturn.SyncReserves != beforeReturn.SyncReserves {
				t.Fatalf("expected zero synchronous reserves on return-to-fixed: before=%+v after=%+v", beforeReturn, afterReturn)
			}
			if err := j.Close(); err != nil {
				t.Fatal(err)
			}

			// Reopen segments and verify all appended LSNs replay cleanly in order.
			segments, err := commandJournalSegments(dir, "")
			if err != nil {
				t.Fatalf("commandJournalSegments: %v", err)
			}
			var gotLSNs []uint64
			for _, seg := range segments {
				r, err := NewReader(seg.path)
				if err != nil {
					t.Fatalf("NewReader(%s): %v", seg.path, err)
				}
				for {
					env, err := r.ReadCommandFrameV2()
					if err != nil {
						if errors.Is(err, io.EOF) {
							break
						}
						t.Fatalf("ReadCommandFrameV2(%s): %v", seg.path, err)
					}
					gotLSNs = append(gotLSNs, env.LSN)
				}
				if err := r.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if uint64(len(gotLSNs)) != accepted {
				t.Fatalf("replayed %d records, want %d", len(gotLSNs), accepted)
			}
			for i, lsn := range gotLSNs {
				if lsn != uint64(i+1) {
					t.Fatalf("replayed LSN[%d]=%d, want %d", i, lsn, i+1)
				}
			}
		})
	}
}

func TestFixedWALBulkStreamReturn_RelaxedDefersWhileAheadInFlightZeroSyncReserve(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed WAL creation not supported on this platform")
	}
	dir := t.TempDir()
	j, err := OpenCommandJournal(dir, CommandJournalOptions{
		SegmentTargetBytes:     64 << 20,
		CaptureStableResources: true,
		AllowFixedOnAPFS:       true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if j.writer.fixed == nil {
		_ = j.Close()
		t.Skip("filesystem does not use fixed WAL containers")
	}
	defer func() { _ = j.Close() }()

	accepted := enterBulkPressureStreamForTest(t, j, true)
	beforeReturn := j.WriterDurabilityStats().FixedRotation

	// Hold the ahead reserve in-flight by installing a synthetic not-ready
	// fromBulkStream slot after the ahead-start threshold.
	smallFrame := fixedWALLifecycleFrame(t, 256)
	smallFrame.Version = CommandFrameVersionV2
	smallFrame.DurabilityClass = CommandDurabilityRelaxed

	for i := 0; i < bulkStreamSmallPointAheadStartThreshold-1; i++ {
		lsn, err := j.AppendCommand(smallFrame)
		if err != nil {
			t.Fatal(err)
		}
		accepted++
		if lsn != accepted {
			t.Fatalf("LSN=%d want %d", lsn, accepted)
		}
	}

	// Simulate an in-flight background bulk-return preallocation (ready=false, done=false).
	j.mu.Lock()
	synth := &fixedWALAheadSlot{
		fromBulkStream: true,
		relaxed:        true,
		ready:          false,
		done:           false,
	}
	j.fixedAhead = synth
	j.mu.Unlock()

	// Append well past bulkStreamSmallPointReturnThreshold while the ahead slot
	// is still in flight; relaxed writes must stay on bulkStream without
	// triggering a synchronous reserve.
	for i := 0; i < bulkStreamSmallPointReturnThreshold+32; i++ {
		lsn, err := j.AppendCommand(smallFrame)
		if err != nil {
			t.Fatal(err)
		}
		accepted++
		if lsn != accepted {
			t.Fatalf("LSN=%d want %d", lsn, accepted)
		}
	}
	if j.writer.fixed != nil {
		t.Fatalf("expected relaxed writes to remain on bulkStream while fromBulkStream ahead slot is in flight")
	}
	mid := j.WriterDurabilityStats().FixedRotation
	if mid.SyncReserves != beforeReturn.SyncReserves {
		t.Fatalf("expected zero synchronous reserves while ahead slot in flight: before=%+v mid=%+v", beforeReturn, mid)
	}

	// Clear the synthetic slot and reset the streak right below the ahead-start
	// threshold so the real background ahead preallocation starts and finishes;
	// completing the streak must then return cleanly to fixed WAL via
	// AheadClaims with zero SyncReserves.
	j.mu.Lock()
	j.fixedAhead = nil
	j.bulkStreamSmallPointStreak = bulkStreamSmallPointAheadStartThreshold - 1
	j.mu.Unlock()

	if _, err := j.AppendCommand(smallFrame); err != nil {
		t.Fatal(err)
	}
	accepted++
	aheadWait(t, j, func(s *fixedWALAheadSlot) bool {
		return s != nil && s.fromBulkStream && s.ready
	})
	remaining := bulkStreamSmallPointReturnThreshold - bulkStreamSmallPointAheadStartThreshold
	for i := 0; i < remaining; i++ {
		if _, err := j.AppendCommand(smallFrame); err != nil {
			t.Fatal(err)
		}
		accepted++
		if err := j.Flush(); err != nil {
			t.Fatal(err)
		}
		fixedWALDrainRotations(t, j)
	}

	if j.writer.fixed == nil {
		t.Fatalf("expected return to fixed WAL once ahead reserve became ready")
	}
	afterReturn := j.WriterDurabilityStats().FixedRotation
	if afterReturn.AheadClaims <= beforeReturn.AheadClaims {
		t.Fatalf("expected AheadClaims to increment: before=%+v after=%+v", beforeReturn, afterReturn)
	}
	if afterReturn.SyncReserves != beforeReturn.SyncReserves {
		t.Fatalf("expected zero SyncReserves after ahead-ready return: before=%+v after=%+v", beforeReturn, afterReturn)
	}
}

func TestFixedWALBulkStreamReturn_BulkFrameCancelsAheadReserve(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	dir := t.TempDir()
	j, err := OpenCommandJournal(dir, CommandJournalOptions{
		SegmentTargetBytes: 64 << 20,
		AllowFixedOnAPFS:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if j.writer.fixed == nil {
		_ = j.Close()
		t.Skip("filesystem does not use fixed WAL containers")
	}

	_ = enterBulkPressureStreamForTest(t, j, false)

	smallFrame := fixedWALLifecycleFrame(t, 256)
	smallFrame.Version = CommandFrameVersionV2
	smallFrame.DurabilityClass = CommandDurabilityRelaxed
	for i := 0; i < bulkStreamSmallPointAheadStartThreshold; i++ {
		if _, err := j.AppendCommand(smallFrame); err != nil {
			t.Fatal(err)
		}
		if err := j.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	aheadWait(t, j, func(s *fixedWALAheadSlot) bool {
		return s != nil && s.fromBulkStream && s.ready
	})

	// A bulk frame must reset the streak and cancel the pending fromBulkStream reserve.
	bulkFrame := fixedWALLifecycleFrame(t, 1<<20)
	bulkFrame.Version = CommandFrameVersionV2
	bulkFrame.DurabilityClass = CommandDurabilityRelaxed
	if _, err := j.AppendCommand(bulkFrame); err != nil {
		t.Fatal(err)
	}
	if err := j.Flush(); err != nil {
		t.Fatal(err)
	}
	aheadWait(t, j, func(s *fixedWALAheadSlot) bool {
		return s == nil || (s.cancelled && s.done)
	})
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if isFixedWALAheadName(entry.Name()) {
			t.Fatalf("leaked ahead-reserve file %q after cancellation and close", entry.Name())
		}
	}
}

func TestPrepareFixedWALCheckpointReserve_FromBulkStream(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	dir := t.TempDir()
	j, err := OpenCommandJournal(dir, CommandJournalOptions{
		SegmentTargetBytes:     64 << 20,
		CaptureStableResources: true,
		AllowFixedOnAPFS:       true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if j.writer.fixed == nil {
		t.Skip("filesystem does not use fixed WAL containers")
	}

	_ = enterBulkPressureStreamForTest(t, j, true)
	before := j.WriterDurabilityStats().FixedRotation

	if err := j.PrepareFixedWALCheckpointReserve(); err != nil {
		t.Fatalf("PrepareFixedWALCheckpointReserve: %v", err)
	}
	aheadWait(t, j, func(s *fixedWALAheadSlot) bool {
		return s != nil && s.fromBulkStream && s.ready
	})

	rot, err := j.RotateActiveSegmentWithStableResources(true)
	if err != nil {
		t.Fatalf("RotateActiveSegmentWithStableResources: %v", err)
	}
	rot.Release()

	if j.writer.fixed == nil {
		t.Fatalf("expected fixed WAL after checkpoint rotation from bulk_pressure_stream; selection=%+v", j.writer.containerSelection)
	}
	after := j.WriterDurabilityStats().FixedRotation
	if after.AheadClaims <= before.AheadClaims {
		t.Fatalf("expected checkpoint rotation from bulk_pressure_stream to claim ahead reserve: before=%+v after=%+v", before, after)
	}
	if after.SyncReserves != before.SyncReserves {
		t.Fatalf("expected zero synchronous reserves on checkpoint return-to-fixed: before=%+v after=%+v", before, after)
	}
}
