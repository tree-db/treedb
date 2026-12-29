//go:build darwin

package commitlog

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func darwinTempFileFSType(t *testing.T, f *os.File) string {
	t.Helper()
	var stat unix.Statfs_t
	if err := unix.Fstatfs(int(f.Fd()), &stat); err != nil {
		t.Fatalf("Fstatfs: %v", err)
	}
	var buf [len(stat.Fstypename)]byte
	n := 0
	for _, c := range stat.Fstypename {
		if c == 0 {
			break
		}
		buf[n] = byte(c)
		n++
	}
	return string(buf[:n])
}

func TestWALMediumDarwin_APFSSelectsStream(t *testing.T) {
	dir := t.TempDir()
	probeFile, err := os.Create(filepath.Join(dir, "probe.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer probeFile.Close()

	fsName := darwinTempFileFSType(t, probeFile)
	if fsName != "apfs" {
		t.Skipf("temp dir filesystem is %q, not apfs", fsName)
	}

	kind, err := walFilesystemType(probeFile)
	if err != nil {
		t.Fatalf("walFilesystemType on APFS returned error: %v", err)
	}
	if kind == 0 {
		t.Fatalf("walFilesystemType on APFS returned kind=0")
	}

	prod := selectWALContainer(probeFile, fixedWALDefaultCapacity, true, false, false)
	if prod.fixed || prod.reason != "apfs_stream" {
		t.Fatalf("selectWALContainer(production=true) on APFS = %+v; want fixed=false reason=apfs_stream", prod)
	}

	explicit := selectWALContainer(probeFile, fixedWALDefaultCapacity, false, false, false)
	if !explicit.fixed || explicit.reason != "explicit_fixed" {
		t.Fatalf("selectWALContainer(production=false) on APFS = %+v; want fixed=true reason=explicit_fixed", explicit)
	}

	for _, stable := range []bool{false, true} {
		name := "ordinary"
		if stable {
			name = "stable"
		}
		t.Run(name, func(t *testing.T) {
			jDir := t.TempDir()
			j, err := OpenCommandJournal(jDir, CommandJournalOptions{
				CaptureStableResources: stable,
				SegmentTargetBytes:     64 << 10,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer j.Close()

			stats := j.WriterBufferStats()
			if stats.Container != "stream" || stats.ContainerReason != "apfs_stream" {
				t.Fatalf("initial stats=%+v; want container=stream reason=apfs_stream", stats)
			}
			if stats.FilesystemType == 0 {
				t.Fatalf("initial stats.FilesystemType=0; want non-zero darwin f_type")
			}

			var expectedLSN uint64
			for i := 0; i < 4; i++ {
				lsn, err := j.AppendCommand(fixedWALLifecycleFrame(t, 4<<10))
				if err != nil {
					t.Fatal(err)
				}
				expectedLSN++
				if lsn != expectedLSN {
					t.Fatalf("LSN=%d want %d", lsn, expectedLSN)
				}
				if err := j.Sync(); err != nil {
					t.Fatal(err)
				}
			}

			if stable {
				rot, err := j.RotateActiveSegmentWithStableResources(false)
				if err != nil {
					t.Fatal(err)
				}
				rot.Release()
			} else if err := j.RotateActiveSegment(false); err != nil {
				t.Fatal(err)
			}

			afterRot := j.WriterBufferStats()
			if afterRot.Container != "stream" || afterRot.ContainerReason != "apfs_stream" {
				t.Fatalf("post-rotation stats=%+v; want container=stream reason=apfs_stream", afterRot)
			}

			if _, err := j.AppendCommand(fixedWALLifecycleFrame(t, 4<<10)); err != nil {
				t.Fatal(err)
			}
			expectedLSN++
			if err := j.Sync(); err != nil {
				t.Fatal(err)
			}

			rotStats := j.WriterDurabilityStats().FixedRotation
			if rotStats.RotationNs != 0 || rotStats.AheadWaitNs != 0 || rotStats.SyncReserves != 0 || rotStats.AheadStarted != 0 {
				t.Fatalf("expected zero fixed-WAL rotation stalls on APFS, got %+v", rotStats)
			}

			if err := j.Close(); err != nil {
				t.Fatal(err)
			}

			reopened, err := OpenCommandJournal(jDir, CommandJournalOptions{CaptureStableResources: stable})
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			if reopened.NextLSN() != expectedLSN+1 {
				t.Fatalf("reopened NextLSN=%d want %d", reopened.NextLSN(), expectedLSN+1)
			}
			reopenStats := reopened.WriterBufferStats()
			if reopenStats.Container != "stream" || reopenStats.ContainerReason != "existing_format" {
				t.Fatalf("reopened stats=%+v; want container=stream reason=existing_format", reopenStats)
			}
		})
	}
}

func TestDecodeDarwinFSTypeName(t *testing.T) {
	toBytes := func(s string) [16]byte {
		var out [16]byte
		copy(out[:], s)
		return out
	}
	for _, tc := range []struct {
		name string
		raw  [16]byte
		want string
	}{
		{"apfs", toBytes("apfs"), "apfs"},
		{"tmpfs", toBytes("tmpfs"), "tmpfs"},
		{"hfs", toBytes("hfs"), "hfs"},
		{"empty", [16]byte{}, ""},
		{"full16", toBytes("0123456789abcdef"), "0123456789abcdef"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := decodeDarwinFSTypeName(tc.raw[:]); got != tc.want {
				t.Fatalf("decodeDarwinFSTypeName=%q want %q", got, tc.want)
			}
		})
	}
}

func TestWALMediumDarwin_ExistingFixedRotatesToAPFSStream(t *testing.T) {
	dir := t.TempDir()
	probeFile, err := os.Create(filepath.Join(dir, "probe.log"))
	if err != nil {
		t.Fatal(err)
	}
	fsName := darwinTempFileFSType(t, probeFile)
	_ = probeFile.Close()
	if fsName != "apfs" {
		t.Skipf("temp dir filesystem is %q, not apfs", fsName)
	}

	walDir := filepath.Join(dir, "wal")
	if err := os.MkdirAll(walDir, 0700); err != nil {
		t.Fatal(err)
	}
	segPath := filepath.Join(walDir, CommandSegmentName(0, 1))
	w, err := NewFixedWriterWithCapacity(segPath, 16<<10)
	if err != nil {
		t.Fatal(err)
	}
	env := fixedWALTestBarrier()
	env.LSN = 1
	if err := w.AppendCommandV2(env); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	j, err := OpenCommandJournal(walDir, CommandJournalOptions{CaptureStableResources: true})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	if j.writer.fixed == nil || j.writer.containerSelection.reason != "existing_format" || !j.writer.containerSelection.apfsStream {
		t.Fatalf("reopened existing fixed on APFS selection=%+v fixed=%v", j.writer.containerSelection, j.writer.fixed != nil)
	}
	rot, err := j.RotateActiveSegmentWithStableResources(false)
	if err != nil {
		t.Fatal(err)
	}
	rot.Release()
	if j.writer.fixed != nil || j.writer.containerSelection.reason != "apfs_stream" {
		t.Fatalf("rotated successor on APFS selection=%+v fixed=%v; want apfs_stream", j.writer.containerSelection, j.writer.fixed != nil)
	}
	if rotStats := j.WriterDurabilityStats().FixedRotation; rotStats.AheadStarted != 0 || rotStats.SyncReserves != 0 {
		t.Fatalf("expected no fixed ahead reserves on APFS, got %+v", rotStats)
	}
}

func TestWALMediumDarwin_ExplicitFixedRespectsSmallSegmentTargetBytes(t *testing.T) {
	const smallTarget = 64 << 10
	wantBudget, err := fixedWALPhysicalBudget(smallTarget)
	if err != nil {
		t.Fatal(err)
	}
	j, err := openFixedTestCommandJournal(t.TempDir(), CommandJournalOptions{
		SegmentTargetBytes:     smallTarget,
		CaptureStableResources: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	if j.writer.fixed == nil {
		t.Fatalf("explicit fixed journal selected stream: %+v", j.writer.containerSelection)
	}
	if j.writer.fixed.capacity != wantBudget {
		t.Fatalf("initial fixed capacity=%d want %d (must not pre-allocate 4 MiB or 64 MiB)", j.writer.fixed.capacity, wantBudget)
	}
	if _, err := j.AppendCommand(fixedWALLifecycleFrame(t, 4<<10)); err != nil {
		t.Fatal(err)
	}
	if err := j.Sync(); err != nil {
		t.Fatal(err)
	}
	rot, err := j.RotateActiveSegmentWithStableResources(false)
	if err != nil {
		t.Fatal(err)
	}
	rot.Release()
	if j.writer.fixed == nil || j.writer.fixed.capacity != wantBudget {
		t.Fatalf("rotated fixed capacity=%v want %d", j.writer.fixed, wantBudget)
	}
}

func TestWALMediumDarwin_AllowFixedOnAPFSSelectsFixedAndHybridBulkReturn(t *testing.T) {
	if !FixedWALCreationSupported() || !fixedWALWritableMmapArchSupported() {
		t.Skip("fixed WAL writable mmap unsupported on this platform")
	}
	dir := t.TempDir()
	probeFile, err := os.Create(filepath.Join(dir, "probe.log"))
	if err != nil {
		t.Fatal(err)
	}
	fsName := darwinTempFileFSType(t, probeFile)
	_ = probeFile.Close()
	if fsName != "apfs" {
		t.Skipf("temp dir filesystem is %q, not apfs", fsName)
	}

	jDir := filepath.Join(dir, "wal")
	j, err := OpenCommandJournal(jDir, CommandJournalOptions{
		AllowFixedOnAPFS:       true,
		SegmentTargetBytes:     6 << 20,
		CaptureStableResources: true,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournal: %v", err)
	}
	defer j.Close()

	j.mu.Lock()
	initialFixed := j.writer != nil && j.writer.fixed != nil && len(j.writer.fixed.mmap) > 0
	initialSel := j.writer.containerSelection
	j.mu.Unlock()
	if !initialFixed || initialSel.apfsStream {
		t.Fatalf("AllowFixedOnAPFS=true on APFS: fixedMmap=%v selection=%+v; want fixed MAP_SHARED without apfsStream", initialFixed, initialSel)
	}

	// Relaxed point writes must use zero-syscall direct-mmap.
	beforeSyscalls := j.WriterDurabilityStats().WriteSyscalls
	val := bytes.Repeat([]byte("v"), 64)
	for i := 0; i < 16; i++ {
		_, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(
			CommandDurabilityRelaxed, 0, RawKVOpSet, []byte("relaxed-apfs-point-key-variable"), val, uint64(i+1), true, false, nil,
			func(_ uint64, rotations []*CommandJournalStableRotation) error {
				for _, r := range rotations {
					r.Release()
				}
				return nil
			},
		)
		if err != nil {
			t.Fatalf("AppendRawKVPointCommandV2ObservedAndFlush(%d): %v", i, err)
		}
	}
	afterSyscalls := j.WriterDurabilityStats().WriteSyscalls
	if afterSyscalls != beforeSyscalls {
		t.Fatalf("expected 0 write syscalls on relaxed APFS fixed-WAL direct-mmap point writes, got delta=%d", afterSyscalls-beforeSyscalls)
	}

	// Bulk relaxed frames must transition to bulk_pressure_stream (not apfs_stream)
	// so subsequent point bursts can rotate back to MAP_SHARED fixed WAL.
	bulkFrame := fixedWALLifecycleFrame(t, 1<<20)
	bulkFrame.Version = CommandFrameVersionV2
	bulkFrame.DurabilityClass = CommandDurabilityRelaxed
	for i := 0; i < 6; i++ {
		if _, err := j.AppendCommand(bulkFrame); err != nil {
			t.Fatalf("AppendCommand bulk %d: %v", i, err)
		}
		fixedWALDrainRotations(t, j)
	}

	j.mu.Lock()
	inBulkStream := j.writer != nil && j.writer.fixed == nil && j.writer.containerSelection.bulkStream && !j.writer.containerSelection.apfsStream
	bulkSel := j.writer.containerSelection
	j.mu.Unlock()
	if !inBulkStream {
		t.Fatalf("expected relaxed bulk frames on APFS with AllowFixedOnAPFS=true to enter bulk_pressure_stream, got %+v", bulkSel)
	}

	// 64+ consecutive relaxed point writes must rotate back to MAP_SHARED fixed WAL.
	for i := 0; i < 70; i++ {
		_, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(
			CommandDurabilityRelaxed, 0, RawKVOpSet, []byte("relaxed-apfs-return-key-variable"), val, uint64(100+i), true, false, nil,
			func(_ uint64, rotations []*CommandJournalStableRotation) error {
				for _, r := range rotations {
					r.Release()
				}
				return nil
			},
		)
		if err != nil {
			t.Fatalf("AppendRawKVPointCommandV2ObservedAndFlush return(%d): %v", i, err)
		}
	}

	// Wait for any in-flight async fromBulkStream ahead preallocation (relaxed
	// writes defer bulkStream -> fixedWAL return until it is ready/done). If the
	// worker marked the reserve ready right before we acquired j.mu, the writer
	// is still in bulkStream mode because only a foreground append rotates.
	j.mu.Lock()
	stillBulkStream := j.writer != nil && j.writer.fixed == nil && j.writer.containerSelection.bulkStream
	aheadInFlight := stillBulkStream &&
		j.fixedAhead != nil && j.fixedAhead.fromBulkStream && !j.fixedAhead.ready && !j.fixedAhead.done
	j.mu.Unlock()
	if aheadInFlight {
		aheadWait(t, j, func(s *fixedWALAheadSlot) bool {
			return s == nil || !s.fromBulkStream || s.ready || s.done
		})
	}
	if stillBulkStream {
		if _, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(
			CommandDurabilityRelaxed, 0, RawKVOpSet, []byte("relaxed-apfs-return-key-variable"), val, 170, true, false, nil,
			func(_ uint64, rotations []*CommandJournalStableRotation) error {
				for _, r := range rotations {
					r.Release()
				}
				return nil
			},
		); err != nil {
			t.Fatalf("AppendRawKVPointCommandV2ObservedAndFlush return(70): %v", err)
		}
	}

	j.mu.Lock()
	returnedFixed := j.writer != nil && j.writer.fixed != nil && len(j.writer.fixed.mmap) > 0 && !j.writer.containerSelection.apfsStream
	returnSel := j.writer.containerSelection
	j.mu.Unlock()
	if !returnedFixed {
		t.Fatalf("expected 64+ consecutive relaxed point writes on APFS bulk_pressure_stream to return to MAP_SHARED fixed WAL, got %+v", returnSel)
	}
}
