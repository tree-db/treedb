package commitlog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"treedb.dev/internal/crc"
	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/rootpublication"
)

var tdbwal4RecycleTestMagicV4 = [8]byte{'T', 'D', 'B', 'W', 'A', 'L', 4, 0}

func tdbwal4RecycleEncodeFrameRecord(t *testing.T, lsn uint64, class CommandDurabilityClass, payloadSize int) []byte {
	t.Helper()
	val := bytes.Repeat([]byte{byte(lsn%251 + 1)}, payloadSize)
	payload, err := EncodeRawKVBatchPayload([]RawKVOperation{{
		Op:    RawKVOpSet,
		Key:   []byte(fmt.Sprintf("k-%06d", lsn)),
		Value: val,
	}})
	if err != nil {
		t.Fatalf("EncodeRawKVBatchPayload: %v", err)
	}
	env := CommandEnvelope{
		Version:         CommandFrameVersionV2,
		LSN:             lsn,
		Kind:            CommandKindRawKVBatch,
		Scope:           CommandScopeRawKV,
		PayloadFormat:   PayloadFormatRawKVBatchV1,
		DurabilityClass: class,
		Payload:         payload,
	}
	frame, err := EncodeCommandFrameV2(env)
	if err != nil {
		t.Fatalf("EncodeCommandFrameV2: %v", err)
	}
	rec := make([]byte, segmentHeaderSize+len(frame))
	binary.LittleEndian.PutUint32(rec[:4], uint32(len(frame)))
	binary.LittleEndian.PutUint32(rec[4:8], crc.Checksum(frame))
	copy(rec[segmentHeaderSize:], frame)
	return rec
}

func tdbwal4RecycleWriteHeader(image []byte, magic [8]byte, identity [16]byte, capacity int64) {
	clear(image[:fixedWALHeaderSize])
	copy(image[0:8], magic[:])
	copy(image[8:24], identity[:])
	binary.LittleEndian.PutUint64(image[24:32], uint64(capacity))
	binary.LittleEndian.PutUint32(image[32:36], crc.Checksum(image[:32]))
}

func tdbwal4RecycleWriteExtent(t *testing.T, image []byte, identity [16]byte, pos, logical int64, record []byte, lsn uint64) (end int64, footerOff int64) {
	t.Helper()
	var err error
	end, err = fixedWALExtentEnd(pos, int64(len(record)))
	if err != nil {
		t.Fatalf("fixedWALExtentEnd: %v", err)
	}
	if end > int64(len(image)) {
		t.Fatalf("extent end %d exceeds image len %d", end, len(image))
	}
	footerOff = end - fixedWALWitnessSize
	hdr := image[pos : pos+fixedWALWitnessSize]
	clear(hdr)
	copy(hdr[0:8], fixedWALExtentMagic[:])
	copy(hdr[8:24], identity[:])
	binary.LittleEndian.PutUint64(hdr[24:32], uint64(pos))
	binary.LittleEndian.PutUint64(hdr[32:40], uint64(logical))
	binary.LittleEndian.PutUint64(hdr[40:48], uint64(len(record)))
	binary.LittleEndian.PutUint64(hdr[48:56], uint64(end))
	binary.LittleEndian.PutUint64(hdr[56:64], lsn)
	binary.LittleEndian.PutUint64(hdr[64:72], lsn)
	binary.LittleEndian.PutUint32(hdr[72:76], crc.Checksum(record))
	if isRelaxedFixedWALFrame(record) {
		hdr[fixedWALWitnessFlagsOffset] = fixedWALWitnessFlagAllRelaxed
	}
	hdrCRC := crc.Checksum(hdr[:92])
	binary.LittleEndian.PutUint32(hdr[92:96], hdrCRC)

	copy(image[pos+fixedWALWitnessSize:pos+fixedWALWitnessSize+int64(len(record))], record)
	clear(image[pos+fixedWALWitnessSize+int64(len(record)) : footerOff])

	ftr := image[footerOff:end]
	copy(ftr, hdr)
	copy(ftr[0:8], fixedWALEndMagic[:])
	binary.LittleEndian.PutUint32(ftr[92:96], hdrCRC^fixedWALExtentToEndMagicCRCDiff)
	return end, footerOff
}

func tdbwal4RecycleWithBufferedMode(buffered bool, fn func()) {
	if buffered {
		restore := durabilitycut.Install(func(durabilitycut.Event) error { return nil })
		defer restore()
	}
	fn()
}

func tdbwal4RecycleCountFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("readdir %s: %v", dir, err)
	}
	var out []string
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), fixedWALRecyclePrefix) {
			out = append(out, e.Name())
		}
	}
	return out
}

func TestFixedWALRecycleTDBWAL4_ReadAndScanStalePriorIdentityTail(t *testing.T) {
	const capacity = 64 << 10
	idOld := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	idNew := [16]byte{0xa1, 0xb2, 0xc3, 0xd4, 0xe5, 0xf6, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}

	// Build a prior-incarnation image populated with valid extents across the file.
	priorImage := make([]byte, capacity)
	tdbwal4RecycleWriteHeader(priorImage, fixedWALMagic, idOld, capacity)
	pos := int64(fixedWALHeaderSize)
	logical := int64(0)
	for lsn := uint64(1); lsn <= 20; lsn++ {
		rec := tdbwal4RecycleEncodeFrameRecord(t, lsn, CommandDurabilityDurable, 256)
		end, err := fixedWALExtentEnd(pos, int64(len(rec)))
		if err != nil || end > capacity {
			break
		}
		pos, _ = tdbwal4RecycleWriteExtent(t, priorImage, idOld, pos, logical, rec, lsn)
		logical += int64(len(rec))
	}

	for _, withStopWitness := range []bool{true, false} {
		name := "without_stop_witness"
		if withStopWitness {
			name = "with_stop_witness"
		}
		t.Run(name, func(t *testing.T) {
			image := bytes.Clone(priorImage)
			tdbwal4RecycleWriteHeader(image, tdbwal4RecycleTestMagicV4, idNew, capacity)
			newPos := int64(fixedWALHeaderSize)
			newLogical := int64(0)
			for i := 0; i < 6; i++ {
				lsn := uint64(100 + i)
				rec := tdbwal4RecycleEncodeFrameRecord(t, lsn, CommandDurabilityDurable, 180+i*17)
				newPos, _ = tdbwal4RecycleWriteExtent(t, image, idNew, newPos, newLogical, rec, lsn)
				newLogical += int64(len(rec))
			}
			if withStopWitness {
				clear(image[newPos : newPos+fixedWALWitnessSize])
			} else {
				// Place a valid-looking prior-incarnation extent witness right at newPos
				// with idOld != idNew; stale extent must NOT be replayed.
				staleRec := tdbwal4RecycleEncodeFrameRecord(t, 106, CommandDurabilityDurable, 128)
				tdbwal4RecycleWriteExtent(t, image, idOld, newPos, newLogical, staleRec, 106)
			}

			path := filepath.Join(t.TempDir(), CommandSegmentName(0, 1))
			if err := os.WriteFile(path, image, 0o600); err != nil {
				t.Fatalf("write %s: %v", path, err)
			}
			f, err := os.Open(path)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer f.Close()

			fixed, err := HasFixedWALMagic(f)
			if err != nil || !fixed {
				t.Fatalf("HasFixedWALMagic=(%v, %v), want (true, nil)", fixed, err)
			}

			// Verify both mmap (parallel + sequential) and buffered loaders produce identical results.
			for _, buffered := range []bool{false, true} {
				tdbwal4RecycleWithBufferedMode(buffered, func() {
					r, rerr := NewReader(path)
					if rerr != nil {
						t.Fatalf("NewReader(TDBWAL4, buffered=%v): %v", buffered, rerr)
					}
					defer r.Close()
					if r.fixed == nil || !r.fixed.v4 || r.fixed.tailZeroed {
						t.Fatalf("buffered=%v: want v4=true tailZeroed=false, got %+v", buffered, r.fixed)
					}
					gotLSNs := make([]uint64, 0, 6)
					for {
						env, e := r.ReadCommandFrameV2()
						if errors.Is(e, io.EOF) {
							break
						}
						if e != nil {
							t.Fatalf("ReadCommandFrameV2(buffered=%v): %v", buffered, e)
						}
						gotLSNs = append(gotLSNs, env.LSN)
					}
					if len(gotLSNs) != 6 || gotLSNs[0] != 100 || gotLSNs[5] != 105 {
						t.Fatalf("buffered=%v: replayed LSNs=%v, want [100..105] (stale tail must not replay)", buffered, gotLSNs)
					}
				})
			}

			verifyRecycledWALScan(t, f, newLogical, []uint64{100, 101, 102, 103, 104, 105})
		})
	}
}

func TestFixedWALRecycleTDBWAL4_CurrentIdentityCorruptionFailsClosed(t *testing.T) {
	const capacity = 32 << 10
	idOld := [16]byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 1, 2, 3, 4, 5, 6, 7, 8}
	idNew := [16]byte{0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x10, 9, 8, 7, 6, 5, 4, 3, 2}

	base := bytes.Repeat([]byte{0x5a}, capacity)
	tdbwal4RecycleWriteHeader(base, tdbwal4RecycleTestMagicV4, idNew, capacity)
	pos := int64(fixedWALHeaderSize)
	logical := int64(0)
	rec1 := tdbwal4RecycleEncodeFrameRecord(t, 1, CommandDurabilityDurable, 128)
	pos, _ = tdbwal4RecycleWriteExtent(t, base, idNew, pos, logical, rec1, 1)
	logical += int64(len(rec1))
	ext2Pos := pos
	rec2 := tdbwal4RecycleEncodeFrameRecord(t, 2, CommandDurabilityDurable, 131) // non-64B aligned so padding > 0
	ext2End, ext2Footer := tdbwal4RecycleWriteExtent(t, base, idNew, ext2Pos, logical, rec2, 2)
	clear(base[ext2End : ext2End+fixedWALWitnessSize])

	cases := []struct {
		name   string
		mutate func([]byte)
	}{
		{
			name: "current_identity_header_crc_corrupt",
			mutate: func(p []byte) {
				p[ext2Pos+95] ^= 0xff // probe[8:24] still equals idNew
			},
		},
		{
			name: "current_identity_durable_payload_corrupt_intact_footer",
			mutate: func(p []byte) {
				p[ext2Pos+fixedWALWitnessSize+30] ^= 0x01
			},
		},
		{
			name: "current_identity_durable_payload_corrupt_stale_footer",
			mutate: func(p []byte) {
				p[ext2Pos+fixedWALWitnessSize+30] ^= 0x01
				copy(p[ext2Footer:ext2End], bytes.Repeat([]byte{0xab}, fixedWALWitnessSize))
				copy(p[ext2Footer+8:ext2Footer+24], idOld[:])
			},
		},
		{
			name: "current_identity_mismatched_intact_footer",
			mutate: func(p []byte) {
				// Copy extent 1's intact footer (same idNew, wrong pos/lsn) onto extent 2.
				copy(p[ext2Footer:ext2End], p[ext2Pos-fixedWALWitnessSize:ext2Pos])
			},
		},
		{
			name: "current_identity_nonzero_padding",
			mutate: func(p []byte) {
				padOff := ext2Pos + fixedWALWitnessSize + int64(len(rec2))
				if padOff >= ext2Footer {
					t.Fatalf("expected non-empty padding")
				}
				p[padOff] = 0x77
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			variant := bytes.Clone(base)
			tc.mutate(variant)
			path := filepath.Join(t.TempDir(), CommandSegmentName(0, 1))
			if err := os.WriteFile(path, variant, 0o600); err != nil {
				t.Fatalf("write: %v", err)
			}
			for _, buffered := range []bool{false, true} {
				tdbwal4RecycleWithBufferedMode(buffered, func() {
					r, err := NewReader(path)
					if r != nil {
						_ = r.Close()
					}
					if !errors.Is(err, ErrCorrupt) {
						t.Fatalf("case %s (buffered=%v): err=%v, want ErrCorrupt", tc.name, buffered, err)
					}
				})
			}
		})
	}
}

func TestFixedWALRecycleTDBWAL4_RelaxedInterruptedFrameOverStaleFooter(t *testing.T) {
	const capacity = 32 << 10
	idOld := [16]byte{0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 1, 1, 1, 1, 1, 1, 1, 1}
	idNew := [16]byte{0x21, 0x32, 0x43, 0x54, 0x65, 0x76, 0x87, 0x98, 2, 2, 2, 2, 2, 2, 2, 2}

	base := bytes.Repeat([]byte{0xcd}, capacity)
	tdbwal4RecycleWriteHeader(base, tdbwal4RecycleTestMagicV4, idNew, capacity)
	pos := int64(fixedWALHeaderSize)
	logical := int64(0)
	rec1 := tdbwal4RecycleEncodeFrameRecord(t, 1, CommandDurabilityDurable, 128)
	pos, _ = tdbwal4RecycleWriteExtent(t, base, idNew, pos, logical, rec1, 1)
	logical += int64(len(rec1))

	ext2Pos := pos
	rec2 := tdbwal4RecycleEncodeFrameRecord(t, 2, CommandDurabilityRelaxed, 1024)
	ext2End, ext2Footer := tdbwal4RecycleWriteExtent(t, base, idNew, ext2Pos, logical, rec2, 2)
	// Corrupt tail of payload to simulate an interrupted relaxed frame write.
	base[ext2Pos+fixedWALWitnessSize+int64(len(rec2))-16] ^= 0xff

	t.Run("stale_prior_identity_footer_accepted_as_incomplete_relaxed", func(t *testing.T) {
		variant := bytes.Clone(base)
		// Stale non-current-identity padding and footer bytes from prior incarnation.
		copy(variant[ext2Pos+fixedWALWitnessSize+int64(len(rec2)):ext2End], bytes.Repeat([]byte{0xee}, int(ext2End-(ext2Pos+fixedWALWitnessSize+int64(len(rec2))))))
		copy(variant[ext2Footer+8:ext2Footer+24], idOld[:])
		path := filepath.Join(t.TempDir(), CommandSegmentName(0, 1))
		if err := os.WriteFile(path, variant, 0o600); err != nil {
			t.Fatalf("write: %v", err)
		}
		for _, buffered := range []bool{false, true} {
			tdbwal4RecycleWithBufferedMode(buffered, func() {
				r, err := NewReader(path)
				if err != nil {
					t.Fatalf("NewReader(buffered=%v) failed: %v", buffered, err)
				}
				defer r.Close()
				env1, err := r.ReadCommandFrameV2()
				if err != nil || env1.LSN != 1 {
					t.Fatalf("buffered=%v frame1=(%+v, %v), want LSN 1", buffered, env1, err)
				}
				_, err = r.ReadCommandFrameV2()
				var partial *CommandWALIncompleteFrame
				if !errors.As(err, &partial) || partial.Envelope.LSN != 2 {
					t.Fatalf("buffered=%v frame2 err=%v, want *CommandWALIncompleteFrame LSN=2", buffered, err)
				}
			})
		}
	})

	t.Run("zero_footer_accepted_as_incomplete_relaxed", func(t *testing.T) {
		variant := bytes.Clone(base)
		clear(variant[ext2Footer:ext2End])
		path := filepath.Join(t.TempDir(), CommandSegmentName(0, 1))
		if err := os.WriteFile(path, variant, 0o600); err != nil {
			t.Fatalf("write: %v", err)
		}
		for _, buffered := range []bool{false, true} {
			tdbwal4RecycleWithBufferedMode(buffered, func() {
				r, err := NewReader(path)
				if err != nil {
					t.Fatalf("NewReader(buffered=%v) failed: %v", buffered, err)
				}
				defer r.Close()
				if _, err := r.ReadCommandFrameV2(); err != nil {
					t.Fatalf("buffered=%v frame1: %v", buffered, err)
				}
				_, err = r.ReadCommandFrameV2()
				var partial *CommandWALIncompleteFrame
				if !errors.As(err, &partial) || partial.Envelope.LSN != 2 {
					t.Fatalf("buffered=%v frame2 err=%v, want *CommandWALIncompleteFrame LSN=2", buffered, err)
				}
			})
		}
	})

	t.Run("current_identity_footer_rejected_as_corrupt", func(t *testing.T) {
		variant := bytes.Clone(base)
		// Footer still carries idNew (even if footer CRC is corrupted).
		variant[ext2Footer+92] ^= 0x01
		path := filepath.Join(t.TempDir(), CommandSegmentName(0, 1))
		if err := os.WriteFile(path, variant, 0o600); err != nil {
			t.Fatalf("write: %v", err)
		}
		for _, buffered := range []bool{false, true} {
			tdbwal4RecycleWithBufferedMode(buffered, func() {
				r, err := NewReader(path)
				if r != nil {
					_ = r.Close()
				}
				if !errors.Is(err, ErrCorrupt) {
					t.Fatalf("buffered=%v err=%v, want ErrCorrupt when footer carries current identity", buffered, err)
				}
			})
		}
	})
}

func TestFixedWALRecycleTDBWAL4_TrailingRemainderUnder192Bytes(t *testing.T) {
	idNew := [16]byte{0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, 0x49, 1, 2, 3, 4, 5, 6, 7, 8}
	rec1 := tdbwal4RecycleEncodeFrameRecord(t, 7, CommandDurabilityDurable, 200)
	ext1End, err := fixedWALExtentEnd(fixedWALHeaderSize, int64(len(rec1)))
	if err != nil {
		t.Fatalf("fixedWALExtentEnd: %v", err)
	}
	// Capacity leaves exactly 128 bytes (< 2*fixedWALWitnessSize == 192 B) after ext1End.
	capacity := fixedWALAlign(ext1End + 128)
	if capacity-ext1End >= 2*fixedWALWitnessSize {
		t.Fatalf("unexpected remainder %d >= 192", capacity-ext1End)
	}
	image := bytes.Repeat([]byte{0xef}, int(capacity))
	tdbwal4RecycleWriteHeader(image, tdbwal4RecycleTestMagicV4, idNew, capacity)
	tdbwal4RecycleWriteExtent(t, image, idNew, fixedWALHeaderSize, 0, rec1, 7)

	path := filepath.Join(t.TempDir(), CommandSegmentName(0, 1))
	if err := os.WriteFile(path, image, 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer f.Close()

	for _, buffered := range []bool{false, true} {
		tdbwal4RecycleWithBufferedMode(buffered, func() {
			r, rerr := NewReader(path)
			if rerr != nil {
				t.Fatalf("NewReader(buffered=%v) with <192B stale remainder: %v", buffered, rerr)
			}
			defer r.Close()
			env, e := r.ReadCommandFrameV2()
			if e != nil || env.LSN != 7 {
				t.Fatalf("buffered=%v frame=(%+v, %v), want LSN 7", buffered, env, e)
			}
			if _, e := r.ReadCommandFrameV2(); !errors.Is(e, io.EOF) {
				t.Fatalf("buffered=%v want io.EOF after LSN 7, got %v", buffered, e)
			}
		})
	}

	verifyRecycledWALScan(t, f, int64(len(rec1)), []uint64{7})
}

func verifyRecycledWALScan(t *testing.T, f *os.File, wantSize int64, want []uint64) {
	t.Helper()
	var got []uint64
	emit := func(lsn uint64, _ int64) error { got = append(got, lsn); return nil }
	size, empty, handled, err := TryScanFixedWALFileLSNs(f, Options{}, 2, emit)
	// Match the read-only mapping split in fixed_wal_mmap_{unix,other}.go.
	switch runtime.GOOS {
	case "darwin", "linux", "freebsd", "netbsd", "openbsd":
		if !handled || err != nil || empty {
			t.Fatalf("fixed scan handled=%v empty=%v err=%v", handled, empty, err)
		}
	default:
		if handled || err != nil || empty || size != 0 || len(got) != 0 {
			t.Fatalf("unsupported scan returned handled=%v empty=%v size=%d LSNs=%v err=%v", handled, empty, size, got, err)
		}
		r, err := NewReader(f.Name())
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		var fixed bool
		size, fixed = r.FixedLogicalSize()
		if !fixed || r.IsEmptyFixedContainer() {
			t.Fatal("expected nonempty fixed WAL")
		}
		if err := r.ScanValidatedCommandFrameLSNs(2, emit); err != io.EOF {
			t.Fatalf("buffered scan ended with %v, want EOF", err)
		}
	}
	if size != wantSize || !slices.Equal(got, want) {
		t.Fatalf("scan size=%d LSNs=%v, want %d %v", size, got, wantSize, want)
	}
}

func TestFixedWALRecycleTDBWAL4_TDBWAL3BackwardCompatStillRejectsStaleTail(t *testing.T) {
	const capacity = 32 << 10
	id := [16]byte{5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20}
	image := make([]byte, capacity)
	tdbwal4RecycleWriteHeader(image, fixedWALMagic, id, capacity)
	rec1 := tdbwal4RecycleEncodeFrameRecord(t, 1, CommandDurabilityDurable, 128)
	end1, _ := tdbwal4RecycleWriteExtent(t, image, id, fixedWALHeaderSize, 0, rec1, 1)

	cleanPath := filepath.Join(t.TempDir(), CommandSegmentName(0, 1))
	if err := os.WriteFile(cleanPath, image, 0o600); err != nil {
		t.Fatalf("write clean TDBWAL3: %v", err)
	}
	r, err := NewReader(cleanPath)
	if err != nil {
		t.Fatalf("NewReader(clean TDBWAL3): %v", err)
	}
	if r.fixed == nil || r.fixed.v4 || !r.fixed.tailZeroed {
		_ = r.Close()
		t.Fatalf("expected v4=false tailZeroed=true on TDBWAL3, got %+v", r.fixed)
	}
	env, err := r.ReadCommandFrameV2()
	_ = r.Close()
	if err != nil || env.LSN != 1 {
		t.Fatalf("clean TDBWAL3 frame=(%+v, %v), want LSN 1", env, err)
	}

	// Non-zero bytes after zero stop-witness in TDBWAL3 must STILL fail with ErrCorrupt.
	dirty := bytes.Clone(image)
	dirty[end1+fixedWALWitnessSize+64] = 0x99
	dirtyPath := filepath.Join(t.TempDir(), CommandSegmentName(0, 1))
	if err := os.WriteFile(dirtyPath, dirty, 0o600); err != nil {
		t.Fatalf("write dirty TDBWAL3: %v", err)
	}
	r2, err := NewReader(dirtyPath)
	if r2 != nil {
		_ = r2.Close()
	}
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("TDBWAL3 with non-zero tail: err=%v, want ErrCorrupt", err)
	}
}

func TestFixedWALRecycleTDBWAL4_OpenOrphanCleanup(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed-container publication unsupported")
	}
	for _, mode := range []string{"journal", "pool"} {
		t.Run(mode, func(t *testing.T) {
			walDir := t.TempDir()
			orphans := []string{
				".wal-recycle-0123456789abcdef0123456789abcdef",
				".wal-recycle-fedcba9876543210fedcba9876543210",
				".wal-recycle-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			}
			for _, name := range orphans {
				if err := os.WriteFile(filepath.Join(walDir, name), make([]byte, 8192), 0o600); err != nil {
					t.Fatalf("write orphan %s: %v", name, err)
				}
			}
			if mode == "journal" {
				j, err := OpenCommandJournal(walDir, CommandJournalOptions{})
				if err != nil {
					t.Fatalf("OpenCommandJournal with recycle orphans: %v", err)
				}
				if err := j.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
			} else {
				p, err := OpenCommandJournalPool(walDir, CommandJournalPoolOptions{Lanes: 2})
				if err != nil {
					t.Fatalf("OpenCommandJournalPool with recycle orphans: %v", err)
				}
				if err := p.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
			}
			for _, name := range orphans {
				if _, err := os.Stat(filepath.Join(walDir, name)); !os.IsNotExist(err) {
					t.Fatalf("orphan %s still exists after open: statErr=%v", name, err)
				}
			}
		})
	}
}

func TestFixedWALRecycleTDBWAL4_StageAdoptWriteStopWitnessAndCloseDrain(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed-container publication unsupported")
	}
	walDir := t.TempDir()
	j, err := openFixedTestCommandJournal(walDir, CommandJournalOptions{})
	if err != nil {
		t.Fatalf("openFixedTestCommandJournal: %v", err)
	}
	defer func() { _ = j.Close() }()

	// Write several frames (> 8 KiB total) into segment 1 so prior-incarnation bytes
	// exist well past the 8 KiB header+witness prefix.
	for i := 0; i < 8; i++ {
		val := bytes.Repeat([]byte{byte('A' + i)}, 4096)
		payload, encErr := EncodeRawKVBatchPayload([]RawKVOperation{{
			Op:    RawKVOpSet,
			Key:   []byte(fmt.Sprintf("old-%02d", i)),
			Value: val,
		}})
		if encErr != nil {
			t.Fatalf("encode: %v", encErr)
		}
		if _, err := j.AppendCommand(CommandEnvelope{
			Version:         CommandFrameVersionV2,
			Kind:            CommandKindRawKVBatch,
			Scope:           CommandScopeRawKV,
			PayloadFormat:   PayloadFormatRawKVBatchV1,
			DurabilityClass: CommandDurabilityDurable,
			Payload:         payload,
		}); err != nil {
			t.Fatalf("append old %d: %v", i, err)
		}
	}
	if err := j.Sync(); err != nil {
		t.Fatalf("Sync seg1: %v", err)
	}
	seg1Path := j.Path()
	seg1OldIdentity := j.writer.fixed.identity
	seg1File, err := os.Open(seg1Path)
	if err != nil {
		t.Fatalf("open seg1: %v", err)
	}
	seg1StableID, err := rootpublication.StableIdentityFromFile(seg1File)
	seg1Info, statErr := seg1File.Stat()
	_ = seg1File.Close()
	if err != nil || statErr != nil {
		t.Fatalf("stat seg1: %v %v", err, statErr)
	}

	// Rotate to segment 2 so segment 1 is sealed.
	if err := j.RotateActiveSegment(true); err != nil {
		t.Fatalf("RotateActiveSegment(1->2): %v", err)
	}

	// Stage and publish segment 1 into the recycle pool.
	staged, ok, err := StageRecycledFixedWALSegment(seg1Path, seg1StableID, seg1Info.Size())
	if err != nil || !ok || staged == nil {
		t.Fatalf("StageRecycledFixedWALSegment=(%v, %v, %v), want staged=true", staged, ok, err)
	}
	if _, statErr := os.Stat(seg1Path); !os.IsNotExist(statErr) {
		t.Fatalf("expected seg1 %s renamed away, statErr=%v", seg1Path, statErr)
	}
	staged.Publish()
	if got := tdbwal4RecycleCountFiles(t, walDir); len(got) != 1 {
		t.Fatalf("expected 1 recycled file in walDir, got %v", got)
	}

	// Rotate to segment 3 (synchronous adoption of recycled segment 1).
	if err := j.RotateActiveSegment(true); err != nil {
		t.Fatalf("RotateActiveSegment(2->3): %v", err)
	}
	if got := tdbwal4RecycleCountFiles(t, walDir); len(got) != 0 {
		t.Fatalf("expected recycled file consumed on adoption, got %v", got)
	}
	if j.writer.fixed == nil || !j.writer.fixed.v4 || j.writer.fixed.tailZeroed {
		t.Fatalf("expected adopted segment 3 to be TDBWAL4 with tailZeroed=false, got %+v", j.writer.fixed)
	}
	if j.writer.fixed.identity == seg1OldIdentity {
		t.Fatalf("adopted TDBWAL4 segment reused old 128-bit identity")
	}
	seg3ID, err := rootpublication.StableIdentityFromFile(j.writer.f)
	if err != nil {
		t.Fatalf("StableIdentityFromFile(seg3): %v", err)
	}
	if !rootpublication.SamePhysicalIdentity(seg1StableID, seg3ID) {
		t.Fatalf("expected adopted segment 3 to reuse seg1 physical inode: seg1=%+v seg3=%+v", seg1StableID, seg3ID)
	}

	// Verify magic on disk is TDBWAL4 and stale bytes from seg1 still exist at offset > 16 KiB
	// (proving 8 KiB overwrite instead of 4 MiB zero-fill).
	seg3Path := j.Path()
	var magic [8]byte
	if _, err := j.writer.f.ReadAt(magic[:], 0); err != nil {
		t.Fatalf("ReadAt magic: %v", err)
	}
	if magic != fixedWALMagicV4 {
		t.Fatalf("seg3 magic=%q want %q", magic, fixedWALMagicV4)
	}
	staleProbe := make([]byte, 4096)
	if _, err := j.writer.f.ReadAt(staleProbe, 16384); err != nil {
		t.Fatalf("ReadAt stale region: %v", err)
	}
	if allZeroBytes(staleProbe) {
		t.Fatalf("expected stale non-zero bytes from prior incarnation beyond 8 KiB prefix (recycled file should not be full-zeroed)")
	}

	// Append 2 new frames (one >= 4 KiB to exercise pwritev on Linux, one small to exercise writeFixedAt).
	var newLSNs []uint64
	for _, sz := range []int{6000, 128} {
		payload, encErr := EncodeRawKVBatchPayload([]RawKVOperation{{
			Op:    RawKVOpSet,
			Key:   []byte(fmt.Sprintf("new-%d", sz)),
			Value: bytes.Repeat([]byte{0x33}, sz),
		}})
		if encErr != nil {
			t.Fatalf("encode: %v", encErr)
		}
		lsn, appErr := j.AppendCommand(CommandEnvelope{
			Version:         CommandFrameVersionV2,
			Kind:            CommandKindRawKVBatch,
			Scope:           CommandScopeRawKV,
			PayloadFormat:   PayloadFormatRawKVBatchV1,
			DurabilityClass: CommandDurabilityDurable,
			Payload:         payload,
		})
		if appErr != nil {
			t.Fatalf("append new %d: %v", sz, appErr)
		}
		newLSNs = append(newLSNs, lsn)
	}
	if err := j.Sync(); err != nil {
		t.Fatalf("Sync seg3: %v", err)
	}

	// Verify trailing 96 B zero stop-witness was written right after the last extent footer.
	stopPos := j.writer.fixed.physical
	var stopWitness [fixedWALWitnessSize]byte
	if _, err := j.writer.f.ReadAt(stopWitness[:], stopPos); err != nil {
		t.Fatalf("ReadAt stop-witness: %v", err)
	}
	if !allZeroBytes(stopWitness[:]) {
		t.Fatalf("expected 96 B zero stop-witness at offset %d", stopPos)
	}

	// Re-stage segment 2 into the recycle pool and verify Close() drains it (0 B bloat).
	seg2Path := filepath.Join(walDir, CommandSegmentName(0, 2))
	seg2F, err := os.Open(seg2Path)
	if err != nil {
		t.Fatalf("open seg2: %v", err)
	}
	seg2ID, err := rootpublication.StableIdentityFromFile(seg2F)
	seg2Info, statErr := seg2F.Stat()
	_ = seg2F.Close()
	if err != nil || statErr != nil {
		t.Fatalf("stat seg2: %v %v", err, statErr)
	}
	staged2, ok2, err := StageRecycledFixedWALSegment(seg2Path, seg2ID, seg2Info.Size())
	if err != nil || !ok2 {
		t.Fatalf("stage seg2: ok=%v err=%v", ok2, err)
	}
	staged2.Publish()
	if got := tdbwal4RecycleCountFiles(t, walDir); len(got) != 1 {
		t.Fatalf("expected 1 recycled file before Close, got %v", got)
	}
	if err := j.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := tdbwal4RecycleCountFiles(t, walDir); len(got) != 0 {
		t.Fatalf("expected 0 recycled files after Close (0 B bloat), got %v", got)
	}

	// Reopen segment 3 via NewReader and TryScanFixedWALFileLSNs: must replay ONLY newLSNs.
	r, err := NewReader(seg3Path)
	if err != nil {
		t.Fatalf("NewReader(seg3): %v", err)
	}
	defer r.Close()
	var gotLSNs []uint64
	for {
		env, rerr := r.ReadCommandFrameV2()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			t.Fatalf("ReadCommandFrameV2(seg3): %v", rerr)
		}
		gotLSNs = append(gotLSNs, env.LSN)
	}
	if len(gotLSNs) != len(newLSNs) || gotLSNs[0] != newLSNs[0] || gotLSNs[1] != newLSNs[1] {
		t.Fatalf("seg3 replayed LSNs=%v, want %v", gotLSNs, newLSNs)
	}

	seg3ReadF, err := os.Open(seg3Path)
	if err != nil {
		t.Fatalf("open seg3 for cleanup scan: %v", err)
	}
	defer seg3ReadF.Close()
	var scanned []uint64
	_, emptyFixed, handled, scanErr := TryScanFixedWALFileLSNs(seg3ReadF, Options{}, 2, func(lsn uint64, _ int64) error {
		scanned = append(scanned, lsn)
		return nil
	})
	if scanErr != nil || !handled || emptyFixed || len(scanned) != len(newLSNs) || scanned[0] != newLSNs[0] || scanned[1] != newLSNs[1] {
		t.Fatalf("TryScanFixedWALFileLSNs(seg3)=(empty=%v handled=%v err=%v scanned=%v), want %v", emptyFixed, handled, scanErr, scanned, newLSNs)
	}
}

func TestFixedWALRecycleTDBWAL4_PoolCapAndDurabilityCutDisable(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed-container publication unsupported")
	}
	walDir := t.TempDir()
	defer func() { _ = DrainFixedWALRecyclePool(walDir) }()

	// Create 3 fixed-WAL files of sizes 4 MiB, 8 MiB, 16 MiB and stage+publish all 3.
	sizes := []int64{fixedWALDefaultCapacity, 8 << 20, 16 << 20}
	for i, sz := range sizes {
		p := filepath.Join(walDir, CommandSegmentName(0, uint64(i+1)))
		w, err := NewFixedWriterWithCapacity(p, sz)
		if err != nil {
			t.Fatalf("NewFixedWriterWithCapacity(%d): %v", sz, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close writer %d: %v", i, err)
		}
		f, err := os.Open(p)
		if err != nil {
			t.Fatalf("open %s: %v", p, err)
		}
		id, idErr := rootpublication.StableIdentityFromFile(f)
		info, statErr := f.Stat()
		_ = f.Close()
		if idErr != nil || statErr != nil {
			t.Fatalf("stat %s: %v %v", p, idErr, statErr)
		}
		staged, ok, err := StageRecycledFixedWALSegment(p, id, info.Size())
		if err != nil || !ok {
			t.Fatalf("stage size %d: ok=%v err=%v", sz, ok, err)
		}
		staged.Publish()
	}

	// Pool must be bounded to maxRecycledFixedWALSegments (2), retaining the 2 largest (8 MiB + 16 MiB).
	recycled := tdbwal4RecycleCountFiles(t, walDir)
	if len(recycled) != maxRecycledFixedWALSegments {
		t.Fatalf("recycled count=%d want %d (%v)", len(recycled), maxRecycledFixedWALSegments, recycled)
	}
	var totalBytes int64
	for _, name := range recycled {
		info, err := os.Stat(filepath.Join(walDir, name))
		if err != nil {
			t.Fatalf("stat %s: %v", name, err)
		}
		totalBytes += info.Size()
	}
	if totalBytes != (8<<20)+(16<<20) {
		t.Fatalf("recycled total bytes=%d, want 8MiB+16MiB=%d (largest-keeps eviction)", totalBytes, (8<<20)+(16<<20))
	}

	// With durabilitycut enabled, staging must be disabled (returns ok=false, nil).
	restore := durabilitycut.Install(func(durabilitycut.Event) error { return nil })
	pCut := filepath.Join(walDir, CommandSegmentName(0, 99))
	wCut, err := NewFixedWriterWithCapacity(pCut, 32<<20)
	if err != nil {
		restore()
		t.Fatalf("NewFixedWriterWithCapacity(durabilitycut): %v", err)
	}
	_ = wCut.Close()
	fCut, err := os.Open(pCut)
	if err != nil {
		restore()
		t.Fatalf("open pCut: %v", err)
	}
	idCut, _ := rootpublication.StableIdentityFromFile(fCut)
	infoCut, _ := fCut.Stat()
	_ = fCut.Close()
	stagedCut, okCut, errCut := StageRecycledFixedWALSegment(pCut, idCut, infoCut.Size())
	restore()
	if errCut != nil || okCut || stagedCut != nil {
		t.Fatalf("durabilitycut enabled: StageRecycledFixedWALSegment=(%v, %v, %v), want (nil, false, nil)", stagedCut, okCut, errCut)
	}

	if err := DrainFixedWALRecyclePool(walDir); err != nil {
		t.Fatalf("DrainFixedWALRecyclePool: %v", err)
	}
	if got := tdbwal4RecycleCountFiles(t, walDir); len(got) != 0 {
		t.Fatalf("expected 0 recycled files after drain, got %v", got)
	}
}

func TestFixedWALRecycleTDBWAL4_DirectMmapPointAndCommandStopWitness(t *testing.T) {
	if !FixedWALCreationSupported() || !fixedWALWritableMmapArchSupported() {
		t.Skip("fixed WAL writable mmap unsupported on this platform")
	}
	const capacity = 64 << 10
	dir := t.TempDir()
	path := filepath.Join(dir, CommandSegmentName(0, 1))

	// Populate a segment with non-zero prior-incarnation bytes across its entire capacity.
	prior := bytes.Repeat([]byte{0x5a}, capacity)
	if err := os.WriteFile(path, prior, 0o600); err != nil {
		t.Fatalf("WriteFile prior: %v", err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	if _, err := writeRecycledFixedWAL(f, capacity); err != nil {
		_ = f.Close()
		t.Fatalf("writeRecycledFixedWAL: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close prior: %v", err)
	}

	w, err := NewWriterWithOptions(path, Options{fixedCapacity: capacity})
	if err != nil {
		t.Fatalf("NewWriterWithOptions: %v", err)
	}
	defer w.Close()

	if w.fixed == nil || !w.fixed.v4 || len(w.fixed.mmap) < capacity {
		t.Fatalf("expected v4 writable mmap fixed writer, got fixed=%+v mmapLen=%d", w.fixed, len(w.fixed.mmap))
	}

	// 1. Direct-mmap relaxed point command append. Use >4 KiB value so end1 and
	// end2 both land past writeRecycledFixedWAL's 8 KiB zeroed prefix in the
	// 0x5a-filled stale prior-incarnation region.
	key := []byte("tdbwal4-direct-mmap-point-key")
	val := bytes.Repeat([]byte("p"), 5<<10)
	valLen, payloadLen, frameSize, err := trustedRawKVPointCommandFrameLens(RawKVOpSet, key, val, 11)
	if err != nil {
		t.Fatalf("trustedRawKVPointCommandFrameLens: %v", err)
	}
	handled, err := w.tryAppendFixedRawKVPointCommandV2DirectMmap(CommandDurabilityRelaxed, 1, 0, RawKVOpSet, key, val, 11, valLen, payloadLen, frameSize)
	if err != nil || !handled {
		t.Fatalf("tryAppendFixedRawKVPointCommandV2DirectMmap=(%v, %v), want (true, nil)", handled, err)
	}
	end1 := w.fixed.physical
	if end1 < 2*fixedWALHeaderSize {
		t.Fatalf("end1=%d must exceed writeRecycledFixedWAL 8 KiB zeroed prefix", end1)
	}
	if !allZeroBytes(w.fixed.mmap[end1 : end1+fixedWALWitnessSize]) {
		t.Fatalf("expected 96-byte zero stop witness after direct-mmap point append at offset %d", end1)
	}

	// 2. Direct-mmap relaxed batch/command append.
	batchPayload, err := EncodeRawKVBatchPayload([]RawKVOperation{
		{Op: RawKVOpSet, Key: []byte("tdbwal4-direct-mmap-batch-k1"), Value: bytes.Repeat([]byte("b"), 80)},
		{Op: RawKVOpSet, Key: []byte("tdbwal4-direct-mmap-batch-k2"), Value: bytes.Repeat([]byte("c"), 80)},
	})
	if err != nil {
		t.Fatalf("EncodeRawKVBatchPayload: %v", err)
	}
	plan, err := prepareCommandFrameV2Encoding(CommandEnvelope{
		Version:         CommandFrameVersionV2,
		LSN:             2,
		Kind:            CommandKindRawKVBatch,
		Scope:           CommandScopeRawKV,
		PayloadFormat:   PayloadFormatRawKVBatchV1,
		DurabilityClass: CommandDurabilityRelaxed,
		Payload:         batchPayload,
	})
	if err != nil {
		t.Fatalf("prepareCommandFrameV2Encoding: %v", err)
	}
	handled, err = w.tryAppendFixedCommandV2DirectMmap(plan)
	if err != nil || !handled {
		t.Fatalf("tryAppendFixedCommandV2DirectMmap=(%v, %v), want (true, nil)", handled, err)
	}
	end2 := w.fixed.physical
	if !allZeroBytes(w.fixed.mmap[end2 : end2+fixedWALWitnessSize]) {
		t.Fatalf("expected 96-byte zero stop witness after direct-mmap command append at offset %d", end2)
	}

	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}

	// Verify both NewReader and TryScanFixedWALFileLSNs recover exactly LSNs [1, 2].
	r, err := NewReader(path)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	defer r.Close()
	var gotLSNs []uint64
	for {
		env, rerr := r.ReadCommandFrameV2()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			t.Fatalf("ReadCommandFrameV2: %v", rerr)
		}
		gotLSNs = append(gotLSNs, env.LSN)
	}
	if len(gotLSNs) != 2 || gotLSNs[0] != 1 || gotLSNs[1] != 2 {
		t.Fatalf("NewReader LSNs=%v want [1 2]", gotLSNs)
	}

	rf, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer rf.Close()
	var scanned []uint64
	_, emptyFixed, scanHandled, scanErr := TryScanFixedWALFileLSNs(rf, Options{}, 2, func(lsn uint64, _ int64) error {
		scanned = append(scanned, lsn)
		return nil
	})
	if scanErr != nil || !scanHandled || emptyFixed {
		t.Fatalf("TryScanFixedWALFileLSNs=(empty=%v handled=%v err=%v), want (false, true, nil)", emptyFixed, scanHandled, scanErr)
	}
	if len(scanned) != 2 || scanned[0] != 1 || scanned[1] != 2 {
		t.Fatalf("TryScanFixedWALFileLSNs LSNs=%v want [1 2]", scanned)
	}
}
