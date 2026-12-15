package commitlog

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"treedb.dev/internal/durabilitycut"
)

func fixedWALDSyncTestEnvelope(tb testing.TB, val []byte) CommandEnvelope {
	tb.Helper()
	payload, err := EncodeRawKVBatchPayload([]RawKVOperation{{
		Op:       RawKVOpSet,
		Key:      []byte("dsync-k"),
		Value:    val,
		Revision: 1,
	}})
	if err != nil {
		tb.Fatalf("EncodeRawKVBatchPayload: %v", err)
	}
	return CommandEnvelope{
		Version:         CommandFrameVersionV2,
		DurabilityClass: CommandDurabilityDurable,
		Kind:            CommandKindRawKVBatch,
		Scope:           CommandScopeRawKV,
		PayloadFormat:   PayloadFormatRawKVBatchV1,
		Payload:         payload,
	}
}

func openFixedWALDSyncTestJournal(tb testing.TB, dir string, onErr func()) *CommandJournal {
	tb.Helper()
	if !FixedWALCreationSupported() {
		tb.Skip("fixed WAL creation unsupported on this platform")
	}
	journal, err := openFixedTestCommandJournal(dir, CommandJournalOptions{
		SegmentTargetBytes:     16 << 20,
		CaptureStableResources: true,
		OnFileSyncError:        onErr,
	})
	if err != nil {
		tb.Fatalf("openFixedTestCommandJournal: %v", err)
	}
	if journal.writer == nil || journal.writer.fixed == nil {
		_ = journal.Close()
		tb.Skip("fixed WAL container not selected on this filesystem")
	}
	return journal
}

func TestFixedWALPwritev2DSyncAndFallback(t *testing.T) {
	t.Run("SingleFusedSyscallOnLinuxSmallAndLargeFrames", func(t *testing.T) {
		if runtime.GOOS != "linux" {
			t.Skip("pwritev2(RWF_DSYNC) syscall fusion applies on Linux")
		}
		dir := t.TempDir()
		journal := openFixedWALDSyncTestJournal(t, dir, nil)
		defer func() { _ = journal.Close() }()

		// Verify non-empty idempotent 1-byte probe preserves the initialized header byte 0.
		var beforeHdr, afterHdr [1]byte
		if n, err := journal.writer.f.ReadAt(beforeHdr[:], 0); err != nil || n != 1 {
			t.Fatalf("ReadAt header byte before probe: n=%d err=%v", n, err)
		}
		if _, err := probeFixedWALPwritev2DSync(journal.writer.f); err != nil {
			t.Fatalf("probeFixedWALPwritev2DSync: %v", err)
		}
		if n, err := journal.writer.f.ReadAt(afterHdr[:], 0); err != nil || n != 1 {
			t.Fatalf("ReadAt header byte after probe: n=%d err=%v", n, err)
		}
		if beforeHdr[0] != afterHdr[0] {
			t.Fatalf("idempotent 1-byte probe mutated header byte 0: %#x -> %#x", beforeHdr[0], afterHdr[0])
		}

		// Verify both < 4096 B and >= 4096 B single-extent direct Sync fuse to 1 syscall.
		for idx, sz := range []int{128, 256, 8192} {
			payload := bytes.Repeat([]byte{byte('a' + idx)}, sz)
			before := journal.WriterDurabilityStats()
			lsn, err := journal.AppendCommand(fixedWALDSyncTestEnvelope(t, payload))
			if err != nil {
				t.Fatalf("AppendCommand(%dB): %v", sz, err)
			}
			if err := journal.Sync(); err != nil {
				t.Fatalf("Sync(%dB): %v", sz, err)
			}
			after := journal.WriterDurabilityStats()
			writeDelta := after.WriteSyscalls - before.WriteSyscalls
			syncDelta := after.FileSyncCalls - before.FileSyncCalls
			fusedDelta := after.DSyncFusedCalls - before.DSyncFusedCalls
			if journal.writer.dsyncUnsupported {
				t.Skipf("filesystem at %s does not support RWF_DSYNC; fallback succeeded cleanly (LSN=%d)", dir, lsn)
			}
			totalSyscalls := writeDelta + syncDelta - fusedDelta
			if fusedDelta != 1 || totalSyscalls != 1 {
				t.Fatalf("size=%dB: fusedDelta=%d totalSyscalls=%d (writes=%d syncs=%d), want fused=1 total=1",
					sz, fusedDelta, totalSyscalls, writeDelta, syncDelta)
			}
		}

		// CapturedSync on the exact already-dsynced frontier skips redundant fdatasync.
		beforeCap := journal.WriterDurabilityStats()
		capSync, err := journal.CaptureSync(nil)
		if err != nil {
			t.Fatalf("CaptureSync: %v", err)
		}
		if err := capSync.Sync(); err != nil {
			capSync.Release()
			t.Fatalf("CapturedSync.Sync: %v", err)
		}
		capSync.Release()
		afterCap := journal.WriterDurabilityStats()
		if got := afterCap.FileSyncCalls - beforeCap.FileSyncCalls; got != 0 {
			t.Fatalf("CapturedSync after Path A dsync issued %d redundant fdatasyncs, want 0", got)
		}

		path := journal.path
		if err := journal.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		frames, err := ScanCommandFramesV2(path, Options{})
		if err != nil {
			t.Fatalf("ScanCommandFramesV2: %v", err)
		}
		if len(frames) != 3 {
			t.Fatalf("recovered %d frames, want 3", len(frames))
		}
	})

	t.Run("PerWriterFallbackOnUnsupportedDoesNotDisableOtherWriters", func(t *testing.T) {
		origProbe := fixedWALProbePwritev2DSyncFn
		orig := fixedWALPwritev2DSyncFn
		defer func() {
			fixedWALProbePwritev2DSyncFn = origProbe
			fixedWALPwritev2DSyncFn = orig
		}()

		dir1 := t.TempDir()
		dir2 := t.TempDir()
		j1 := openFixedWALDSyncTestJournal(t, dir1, nil)
		defer func() { _ = j1.Close() }()
		j2 := openFixedWALDSyncTestJournal(t, dir2, nil)
		defer func() { _ = j2.Close() }()

		var j1Probes, j1Writes, j2Attempts atomic.Int64
		fixedWALProbePwritev2DSyncFn = func(file *os.File) (bool, error) {
			if file == j1.writer.f {
				j1Probes.Add(1)
				return false, nil
			}
			return true, nil
		}
		fixedWALPwritev2DSyncFn = func(file *os.File, offset int64, header, frame, tail []byte) (uint64, error) {
			if file == j1.writer.f {
				j1Writes.Add(1)
				return 1, syscall.EOPNOTSUPP
			}
			j2Attempts.Add(1)
			// Simulate successful fused write on j2 (even on non-Linux hosts!).
			buf := make([]byte, 0, len(header)+len(frame)+len(tail))
			buf = append(buf, header...)
			buf = append(buf, frame...)
			buf = append(buf, tail...)
			if err := writeFixedAt(file, buf, offset); err != nil {
				return 1, err
			}
			if err := syncWALData(file); err != nil {
				return 1, err
			}
			return 1, nil
		}

		// Writer 1 falls back cleanly via zero-byte probe and latches dsyncUnsupported ONLY on j1.
		for i := 0; i < 2; i++ {
			if _, err := j1.AppendCommand(fixedWALDSyncTestEnvelope(t, bytes.Repeat([]byte{'1'}, 256))); err != nil {
				t.Fatalf("j1 Append %d: %v", i, err)
			}
			if err := j1.Sync(); err != nil {
				t.Fatalf("j1 Sync %d: %v", i, err)
			}
		}
		if !j1.writer.dsyncUnsupported {
			t.Fatalf("expected j1.writer.dsyncUnsupported == true after failed probe")
		}
		if got := j1Probes.Load(); got != 1 {
			t.Fatalf("j1 probed dsync %d times, want 1 (latched per-writer)", got)
		}
		if got := j1Writes.Load(); got != 0 {
			t.Fatalf("j1 issued %d data dsync writes after failed probe, want 0", got)
		}

		// Writer 2 in the same process STILL uses fused dsync!
		if j2.writer.dsyncUnsupported {
			t.Fatalf("j2.writer.dsyncUnsupported was polluted by j1")
		}
		if _, err := j2.AppendCommand(fixedWALDSyncTestEnvelope(t, bytes.Repeat([]byte{'2'}, 256))); err != nil {
			t.Fatalf("j2 Append: %v", err)
		}
		if err := j2.Sync(); err != nil {
			t.Fatalf("j2 Sync: %v", err)
		}
		if got := j2Attempts.Load(); got != 1 {
			t.Fatalf("j2 attempted dsync %d times, want 1", got)
		}
		if got := j2.WriterDurabilityStats().DSyncFusedCalls; got != 1 {
			t.Fatalf("j2 DSyncFusedCalls=%d, want 1", got)
		}

		// Verify both journals recover cleanly.
		p1, p2 := j1.path, j2.path
		if err := j1.Close(); err != nil {
			t.Fatalf("j1 Close: %v", err)
		}
		if err := j2.Close(); err != nil {
			t.Fatalf("j2 Close: %v", err)
		}
		if f1, err := ScanCommandFramesV2(p1, Options{}); err != nil || len(f1) != 2 {
			t.Fatalf("j1 recover: frames=%d err=%v", len(f1), err)
		}
		if f2, err := ScanCommandFramesV2(p2, Options{}); err != nil || len(f2) != 1 {
			t.Fatalf("j2 recover: frames=%d err=%v", len(f2), err)
		}
	})

	t.Run("BypassWhenCustomSyncFnDurabilityCutOrPriorUnsyncedBytes", func(t *testing.T) {
		origProbe := fixedWALProbePwritev2DSyncFn
		orig := fixedWALPwritev2DSyncFn
		defer func() {
			fixedWALProbePwritev2DSyncFn = origProbe
			fixedWALPwritev2DSyncFn = orig
		}()

		fixedWALProbePwritev2DSyncFn = func(*os.File) (bool, error) { return true, nil }
		var dsyncCalls atomic.Int64
		fixedWALPwritev2DSyncFn = func(file *os.File, offset int64, header, frame, tail []byte) (uint64, error) {
			dsyncCalls.Add(1)
			buf := make([]byte, 0, len(header)+len(frame)+len(tail))
			buf = append(buf, header...)
			buf = append(buf, frame...)
			buf = append(buf, tail...)
			if err := writeFixedAt(file, buf, offset); err != nil {
				return 1, err
			}
			return 1, syncWALData(file)
		}

		// 1. Custom syncFn must bypass RWF_DSYNC.
		jCustom := openFixedWALDSyncTestJournal(t, t.TempDir(), nil)
		defer func() { _ = jCustom.Close() }()
		var customSyncs atomic.Int64
		jCustom.writer.syncFn = func(f *os.File) error {
			customSyncs.Add(1)
			return syncWALData(f)
		}
		if _, err := jCustom.AppendCommand(fixedWALDSyncTestEnvelope(t, bytes.Repeat([]byte{'c'}, 128))); err != nil {
			t.Fatal(err)
		}
		if err := jCustom.Sync(); err != nil {
			t.Fatal(err)
		}
		if customSyncs.Load() != 1 || dsyncCalls.Load() != 0 {
			t.Fatalf("custom syncFn: customSyncs=%d dsyncCalls=%d, want 1 and 0", customSyncs.Load(), dsyncCalls.Load())
		}

		// 2. durabilitycut.Enabled() must bypass RWF_DSYNC.
		jCut := openFixedWALDSyncTestJournal(t, t.TempDir(), nil)
		defer func() { _ = jCut.Close() }()
		restore := sync.OnceFunc(durabilitycut.Install(func(durabilitycut.Event) error { return nil }))
		defer restore()
		if _, err := jCut.AppendCommand(fixedWALDSyncTestEnvelope(t, bytes.Repeat([]byte{'d'}, 128))); err != nil {
			t.Fatal(err)
		}
		if err := jCut.Sync(); err != nil {
			t.Fatal(err)
		}
		restore()
		if dsyncCalls.Load() != 0 {
			t.Fatalf("durabilitycut active: dsyncCalls=%d, want 0", dsyncCalls.Load())
		}

		// 3. Prior unsynced Flush() bytes must bypass RWF_DSYNC on next Sync()
		// so fdatasync covers BOTH the prior flushed extent and the new extent.
		jPrior := openFixedWALDSyncTestJournal(t, t.TempDir(), nil)
		defer func() { _ = jPrior.Close() }()
		if _, err := jPrior.AppendCommand(fixedWALDSyncTestEnvelope(t, bytes.Repeat([]byte{'p'}, 128))); err != nil {
			t.Fatal(err)
		}
		if err := jPrior.Flush(); err != nil {
			t.Fatal(err)
		}
		if _, err := jPrior.AppendCommand(fixedWALDSyncTestEnvelope(t, bytes.Repeat([]byte{'q'}, 128))); err != nil {
			t.Fatal(err)
		}
		if err := jPrior.Sync(); err != nil {
			t.Fatal(err)
		}
		if dsyncCalls.Load() != 0 {
			t.Fatalf("prior unsynced Flush: dsyncCalls=%d, want 0", dsyncCalls.Load())
		}
		// Now that syncedPhysical == physical, the NEXT single-extent Sync uses RWF_DSYNC.
		if _, err := jPrior.AppendCommand(fixedWALDSyncTestEnvelope(t, bytes.Repeat([]byte{'r'}, 128))); err != nil {
			t.Fatal(err)
		}
		if err := jPrior.Sync(); err != nil {
			t.Fatal(err)
		}
		if dsyncCalls.Load() != 1 {
			t.Fatalf("subsequent clean Sync after prior sync: dsyncCalls=%d, want 1", dsyncCalls.Load())
		}
	})
}

func TestFixedWALDSyncFailureLatchesFailStop(t *testing.T) {
	for _, tc := range []struct {
		name         string
		partialBytes int
		injectErr    error
	}{
		{name: "eio_zero_bytes", partialBytes: 0, injectErr: syscall.EIO},
		{name: "eio_after_partial_write", partialBytes: 64, injectErr: syscall.EIO},
		{name: "einval_after_partial_write_is_hard_error", partialBytes: 64, injectErr: syscall.EINVAL},
		{name: "eopnotsupp_zero_bytes_after_probe_is_hard_error", partialBytes: 0, injectErr: syscall.EOPNOTSUPP},
	} {
		t.Run(tc.name, func(t *testing.T) {
			origProbe := fixedWALProbePwritev2DSyncFn
			orig := fixedWALPwritev2DSyncFn
			defer func() {
				fixedWALProbePwritev2DSyncFn = origProbe
				fixedWALPwritev2DSyncFn = orig
			}()

			// Install both probe and data hooks BEFORE the seed Sync so this
			// fail-stop test is independent of host kernel RWF_DSYNC support.
			fixedWALProbePwritev2DSyncFn = func(*os.File) (bool, error) { return true, nil }
			var calls atomic.Int64
			fixedWALPwritev2DSyncFn = func(file *os.File, offset int64, header, frame, tail []byte) (uint64, error) {
				call := calls.Add(1)
				if call == 1 {
					buf := make([]byte, 0, len(header)+len(frame)+len(tail))
					buf = append(buf, header...)
					buf = append(buf, frame...)
					buf = append(buf, tail...)
					if err := writeFixedAt(file, buf, offset); err != nil {
						return 1, err
					}
					return 1, syncWALData(file)
				}
				if call == 2 {
					if tc.partialBytes > 0 && len(header) >= tc.partialBytes {
						_ = writeFixedAt(file, header[:tc.partialBytes], offset)
					}
					return 1, tc.injectErr
				}
				return 1, nil
			}

			var poisoned atomic.Bool
			journal := openFixedWALDSyncTestJournal(t, t.TempDir(), func() {
				poisoned.Store(true)
			})
			defer func() { _ = journal.Close() }()

			// Seed one clean sync so CaptureSync can also be tested against latched failure.
			if _, err := journal.AppendCommand(fixedWALDSyncTestEnvelope(t, bytes.Repeat([]byte{'s'}, 128))); err != nil {
				t.Fatal(err)
			}
			if err := journal.Sync(); err != nil {
				t.Fatal(err)
			}
			captured, err := journal.CaptureSync(nil)
			if err != nil {
				t.Fatal(err)
			}
			defer captured.Release()

			if _, err := journal.AppendCommand(fixedWALDSyncTestEnvelope(t, bytes.Repeat([]byte{'f'}, 128))); err != nil {
				t.Fatal(err)
			}
			if err := journal.Sync(); !errors.Is(err, tc.injectErr) {
				t.Fatalf("journal.Sync() err=%v, want %v", err, tc.injectErr)
			}
			if !poisoned.Load() {
				t.Fatalf("expected OnFileSyncError fail-stop callback to fire")
			}
			// Subsequent direct Sync, CapturedSync.Sync, and AppendCommand must all fail closed.
			if err := journal.Sync(); !errors.Is(err, tc.injectErr) {
				t.Fatalf("subsequent journal.Sync() err=%v, want latched %v", err, tc.injectErr)
			}
			if err := captured.Sync(); !errors.Is(err, tc.injectErr) {
				t.Fatalf("captured.Sync() after latched dsync failure err=%v, want %v", err, tc.injectErr)
			}
			if _, err := journal.AppendCommand(fixedWALDSyncTestEnvelope(t, bytes.Repeat([]byte{'g'}, 64))); !errors.Is(err, tc.injectErr) {
				t.Fatalf("AppendCommand after latched dsync failure err=%v, want %v", err, tc.injectErr)
			}
			if got := calls.Load(); got != 2 {
				t.Fatalf("dsync fn called %d times, want 2 (1 seed + 1 injected failure, fail-stop must prevent retry)", got)
			}
		})
	}
	t.Run("probe_eio_latches_fail_stop", func(t *testing.T) {
		origProbe := fixedWALProbePwritev2DSyncFn
		defer func() {
			fixedWALProbePwritev2DSyncFn = origProbe
		}()
		fixedWALProbePwritev2DSyncFn = func(*os.File) (bool, error) {
			return false, syscall.EIO
		}
		var poisoned atomic.Bool
		journal := openFixedWALDSyncTestJournal(t, t.TempDir(), func() {
			poisoned.Store(true)
		})
		defer func() { _ = journal.Close() }()
		if _, err := journal.AppendCommand(fixedWALDSyncTestEnvelope(t, bytes.Repeat([]byte{'p'}, 128))); err != nil {
			t.Fatal(err)
		}
		if err := journal.Sync(); !errors.Is(err, syscall.EIO) {
			t.Fatalf("journal.Sync() on probe EIO err=%v, want EIO", err)
		}
		if !poisoned.Load() {
			t.Fatalf("expected OnFileSyncError fail-stop callback to fire on probe EIO")
		}
		if err := journal.Sync(); !errors.Is(err, syscall.EIO) {
			t.Fatalf("subsequent journal.Sync() err=%v, want latched EIO", err)
		}
	})
}

func BenchmarkFixedWALDirectSync(b *testing.B) {
	for _, valSize := range []int{128, 1024, 8192} {
		b.Run(fmt.Sprintf("val_%dB", valSize), func(b *testing.B) {
			dir := b.TempDir()
			journal := openFixedWALDSyncTestJournal(b, dir, nil)
			defer func() { _ = journal.Close() }()

			payload := bytes.Repeat([]byte{'x'}, valSize)
			env := fixedWALDSyncTestEnvelope(b, payload)
			if _, err := journal.AppendCommand(env); err != nil {
				b.Fatalf("warm AppendCommand: %v", err)
			}
			if err := journal.Sync(); err != nil {
				b.Fatalf("warm Sync: %v", err)
			}

			latencies := make([]int64, b.N)
			before := journal.WriterDurabilityStats()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if journal.writer != nil && journal.writer.fixed != nil &&
					journal.writer.fixed.capacity-journal.writer.fixed.physical < int64(valSize+4096) {
					b.StopTimer()
					if err := journal.RotateActiveSegment(true); err != nil {
						b.Fatalf("RotateActiveSegment: %v", err)
					}
					b.StartTimer()
				}
				t0 := time.Now()
				if _, err := journal.AppendCommand(env); err != nil {
					b.Fatalf("AppendCommand: %v", err)
				}
				if err := journal.Sync(); err != nil {
					b.Fatalf("Sync: %v", err)
				}
				latencies[i] = time.Since(t0).Nanoseconds()
			}
			b.StopTimer()
			after := journal.WriterDurabilityStats()
			writeDelta := after.WriteSyscalls - before.WriteSyscalls
			syncDelta := after.FileSyncCalls - before.FileSyncCalls
			fusedDelta := after.DSyncFusedCalls - before.DSyncFusedCalls
			totalSyscalls := writeDelta + syncDelta - fusedDelta
			b.ReportMetric(float64(totalSyscalls)/float64(b.N), "syscalls/op")
			b.ReportMetric(float64(fusedDelta)/float64(b.N), "dsync_fused/op")
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
			if len(latencies) > 0 {
				slices.Sort(latencies)
				p50 := latencies[(len(latencies)*50+99)/100-1]
				p99 := latencies[(len(latencies)*99+99)/100-1]
				b.ReportMetric(float64(p50), "p50-ns")
				b.ReportMetric(float64(p99), "p99-ns")
			}
		})
	}
}
