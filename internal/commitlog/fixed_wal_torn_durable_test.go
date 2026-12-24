package commitlog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/internal/crc"
)

func TestFixedWAL_TornDurableExtentSurfacesIncompleteFrame(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed-container publication is unsupported on this platform")
	}

	dir := t.TempDir()
	j, err := openFixedTestCommandJournal(dir, CommandJournalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	segPath := j.path

	f1 := fixedWALLifecycleFrame(t, 128)
	f1.DurabilityClass = CommandDurabilityDurable
	if _, err := j.AppendCommand(f1); err != nil {
		_ = j.Close()
		t.Fatal(err)
	}
	if err := j.Sync(); err != nil {
		_ = j.Close()
		t.Fatal(err)
	}
	f2 := fixedWALLifecycleFrame(t, 256)
	f2.DurabilityClass = CommandDurabilityDurable
	if _, err := j.AppendCommand(f2); err != nil {
		_ = j.Close()
		t.Fatal(err)
	}
	if err := j.Sync(); err != nil {
		_ = j.Close()
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}

	// Capture the intact fixed WAL image.
	intactImage, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatal(err)
	}

	// Locate the second extent via loadFixedWAL.
	f, err := os.Open(segPath)
	if err != nil {
		t.Fatal(err)
	}
	state, _, err := loadFixedWAL(f)
	_ = f.Close()
	if err != nil {
		t.Fatalf("loadFixedWAL intact: %v", err)
	}
	if len(state.extents) != 2 {
		t.Fatalf("extents=%d want 2", len(state.extents))
	}
	last := state.extents[1]
	state.releaseReaderSlices()

	// Tear the terminal durable extent: keep start witness + 8-byte segmentHeader
	// + 56-byte V2 header intact, zero remaining payload + padding + footer.
	tornPath := filepath.Join(dir, "torn-durable.log")
	tornImage := bytes.Clone(intactImage)
	tearStart := last.physical + fixedWALWitnessSize + segmentHeaderSize + 56
	clear(tornImage[tearStart:last.end])
	if err := os.WriteFile(tornPath, tornImage, 0o600); err != nil {
		t.Fatal(err)
	}

	// Verify both Reader (mmap path) and buffered loadFixedWAL surface
	// *CommandWALIncompleteFrame with CommandDurabilityDurable and LSN 2.
	for _, buffered := range []bool{false, true} {
		name := "mmap"
		if buffered {
			name = "buffered"
		}
		t.Run(name, func(t *testing.T) {
			tdbwal4RecycleWithBufferedMode(buffered, func() {
				r, err := NewReaderWithOptions(tornPath, Options{})
				if err != nil {
					t.Fatalf("NewReaderWithOptions(%s): %v", name, err)
				}
				defer r.Close()

				env1, err := r.ReadCommandFrameV2()
				if err != nil || env1.LSN != 1 || env1.DurabilityClass != CommandDurabilityDurable {
					t.Fatalf("frame1=%+v err=%v", env1, err)
				}
				_, err = r.ReadCommandFrameV2()
				var partial *CommandWALIncompleteFrame
				if !errors.As(err, &partial) {
					t.Fatalf("frame2 err=%v want *CommandWALIncompleteFrame", err)
				}
				if partial.Envelope.LSN != 2 || partial.Envelope.DurabilityClass != CommandDurabilityDurable {
					t.Fatalf("partial=%+v want LSN=2 Durable", partial.Envelope)
				}
				if partial.EndOffset != last.logical+last.length {
					t.Fatalf("partial.EndOffset=%d want %d", partial.EndOffset, last.logical+last.length)
				}
			})
		})
	}

	// Verify InspectLogicalTailRawBytes returns the exact physical extent bytes.
	raw, physStart, physEnd, isFixed, err := InspectLogicalTailRawBytes(tornPath, last.logical)
	if err != nil {
		t.Fatalf("InspectLogicalTailRawBytes: %v", err)
	}
	if !isFixed || physStart != last.physical || physEnd != last.end {
		t.Fatalf("InspectLogicalTailRawBytes got isFixed=%v range=%d..%d want true %d..%d", isFixed, physStart, physEnd, last.physical, last.end)
	}
	if !bytes.Equal(raw, tornImage[last.physical:last.end]) {
		t.Fatalf("InspectLogicalTailRawBytes raw bytes mismatch")
	}

	// Verify that an intact footer + corrupted payload on a durable extent STILL
	// fails closed in loadFixedWAL with bare ErrCorrupt (not incomplete).
	corruptPath := filepath.Join(dir, "corrupt-durable-intact-footer.log")
	corruptImage := bytes.Clone(intactImage)
	corruptImage[tearStart] ^= 0xff
	if err := os.WriteFile(corruptPath, corruptImage, 0o600); err != nil {
		t.Fatal(err)
	}
	if r, err := NewReaderWithOptions(corruptPath, Options{}); err == nil {
		_ = r.Close()
		t.Fatalf("expected ErrCorrupt for intact-footer corrupted durable extent")
	} else if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err=%v want ErrCorrupt", err)
	}
}

func TestFixedWALTDBWAL4_TornDurableExtentOverStaleReuseBytes(t *testing.T) {
	const capacity = int64(64 << 10)
	base := make([]byte, capacity)

	var idOld, idNew [16]byte
	for i := range idOld {
		idOld[i] = byte(0x10 + i)
		idNew[i] = byte(0x90 + i)
	}

	// Write a TDBWAL4 header with idNew.
	copy(base[0:8], fixedWALMagicV4[:])
	copy(base[8:24], idNew[:])
	binary.LittleEndian.PutUint64(base[24:32], uint64(capacity))
	binary.LittleEndian.PutUint32(base[32:36], crc.Checksum(base[:32]))

	// Populate stale extents from idOld beyond where our new torn extent will sit
	// so stale higher-LSN bytes from an earlier reuse are present in the file.
	staleFrame := tdbwal4RecycleEncodeFrameRecord(t, 99, CommandDurabilityDurable, 256)
	pos := int64(fixedWALHeaderSize)
	rec1 := tdbwal4RecycleEncodeFrameRecord(t, 1, CommandDurabilityDurable, 128)
	ext1End, _ := tdbwal4RecycleWriteExtent(t, base, idNew, pos, 0, rec1, 1)

	rec2 := tdbwal4RecycleEncodeFrameRecord(t, 2, CommandDurabilityDurable, 256)
	ext2Pos := ext1End
	ext2End, _ := tdbwal4RecycleWriteExtent(t, base, idNew, ext2Pos, int64(len(rec1)), rec2, 2)

	// Write stale idOld extent immediately after ext2End.
	tdbwal4RecycleWriteExtent(t, base, idOld, ext2End, int64(len(rec1)+len(rec2)), staleFrame, 99)

	// Now tear ext2: keep start witness + 8-byte segmentHeader + 56-byte V2
	// header intact, zero payload after header, and overwrite ext2's footer with
	// stale non-current-identity bytes (simulating reuse over stale TDBWAL4 bytes).
	tearStart := ext2Pos + fixedWALWitnessSize + segmentHeaderSize + 56
	footerStart := ext2End - fixedWALWitnessSize
	clear(base[tearStart:footerStart])
	copy(base[footerStart:ext2End], bytes.Repeat([]byte{0x5a}, fixedWALWitnessSize))

	path := filepath.Join(t.TempDir(), "commit-l0-000001.log")
	if err := os.WriteFile(path, base, 0o600); err != nil {
		t.Fatal(err)
	}

	r, err := NewReaderWithOptions(path, Options{})
	if err != nil {
		t.Fatalf("NewReaderWithOptions(TDBWAL4 torn durable): %v", err)
	}
	defer r.Close()

	env1, err := r.ReadCommandFrameV2()
	if err != nil || env1.LSN != 1 {
		t.Fatalf("frame1=%+v err=%v", env1, err)
	}
	_, err = r.ReadCommandFrameV2()
	var partial *CommandWALIncompleteFrame
	if !errors.As(err, &partial) || partial.Envelope.LSN != 2 || partial.Envelope.DurabilityClass != CommandDurabilityDurable {
		t.Fatalf("frame2 err=%v want *CommandWALIncompleteFrame LSN=2 Durable", err)
	}
	if _, err := r.ReadCommandFrameV2(); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF after terminal torn durable extent over stale idOld bytes, got err=%v", err)
	}

	// For TDBWAL4, TruncateLogicalFile zeroes [ext2Pos, capacity), so
	// InspectLogicalTailRawBytes must back up the full replaced tail including
	// stale prior-identity bytes beyond ext2End.
	raw, physStart, physEnd, isFixed, err := InspectLogicalTailRawBytes(path, int64(len(rec1)))
	if err != nil {
		t.Fatalf("InspectLogicalTailRawBytes(TDBWAL4): %v", err)
	}
	if !isFixed || physStart != ext2Pos || physEnd != capacity {
		t.Fatalf("InspectLogicalTailRawBytes(TDBWAL4) got isFixed=%v range=%d..%d want true %d..%d", isFixed, physStart, physEnd, ext2Pos, capacity)
	}
	if !bytes.Equal(raw, base[ext2Pos:capacity]) {
		t.Fatalf("InspectLogicalTailRawBytes(TDBWAL4) raw mismatch (len=%d want %d)", len(raw), capacity-ext2Pos)
	}

	// If a valid current-identity witness exists beyond ext2End (e.g. after a
	// gap), InspectLogicalTailPhysicalRange must refuse with ErrCorrupt.
	withLaterWitness := bytes.Clone(base)
	laterPos := fixedWALAlign(ext2End + 256)
	laterRec := tdbwal4RecycleEncodeFrameRecord(t, 3, CommandDurabilityDurable, 128)
	tdbwal4RecycleWriteExtent(t, withLaterWitness, idNew, laterPos, int64(len(rec1)+len(rec2)), laterRec, 3)
	laterPath := filepath.Join(t.TempDir(), "tdbwal4-later-current-witness.log")
	if err := os.WriteFile(laterPath, withLaterWitness, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := InspectLogicalTailPhysicalRange(laterPath, int64(len(rec1))); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("InspectLogicalTailPhysicalRange(TDBWAL4 with later current-identity witness) err=%v want ErrCorrupt", err)
	}
}

func TestInspectLogicalTailPhysicalRange_RefusesDirtyRelaxedTail(t *testing.T) {
	const capacity = int64(64 << 10)
	base := make([]byte, capacity)

	var id [16]byte
	for i := range id {
		id[i] = byte(0x33 + i)
	}
	copy(base[0:8], fixedWALMagic[:])
	copy(base[8:24], id[:])
	binary.LittleEndian.PutUint64(base[24:32], uint64(capacity))
	binary.LittleEndian.PutUint32(base[32:36], crc.Checksum(base[:32]))

	rec1 := tdbwal4RecycleEncodeFrameRecord(t, 1, CommandDurabilityDurable, 128)
	ext1End, _ := tdbwal4RecycleWriteExtent(t, base, id, fixedWALHeaderSize, 0, rec1, 1)

	rec2 := tdbwal4RecycleEncodeFrameRecord(t, 2, CommandDurabilityDurable, 256)
	ext2Pos := ext1End
	ext2End, _ := tdbwal4RecycleWriteExtent(t, base, id, ext2Pos, int64(len(rec1)), rec2, 2)

	// Tear ext2 (keep start witness + 8-byte segmentHeader + 56-byte V2 header,
	// zero remaining payload + footer).
	clear(base[ext2Pos+fixedWALWitnessSize+segmentHeaderSize+56 : ext2End])

	// Mark relaxedFrontier at ext2End and place dirty non-zero bytes there so
	// loadFixedWAL sets state.dirtyRelaxedTail = true.
	binary.LittleEndian.PutUint64(base[fixedWALRelaxedFrontierOffset:fixedWALRelaxedFrontierOffset+8], uint64(ext2End))
	base[ext2End] = 0xde
	base[ext2End+1] = 0xad

	path := filepath.Join(t.TempDir(), "v3-dirty-relaxed-tail.log")
	if err := os.WriteFile(path, base, 0o600); err != nil {
		t.Fatal(err)
	}

	if _, _, _, err := InspectLogicalTailPhysicalRange(path, int64(len(rec1))); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("InspectLogicalTailPhysicalRange(dirtyRelaxedTail) err=%v want ErrCorrupt", err)
	}
}
