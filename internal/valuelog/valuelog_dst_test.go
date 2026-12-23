//go:build !wasm

package valuelog

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"github.com/prince776/go-dst-kit/fault"
	"github.com/prince776/go-dst-kit/fault/faults"

	"treedb.dev/engine/page"
	templ "treedb.dev/internal/template"
)

type dstAckedRecord struct {
	fileID  uint32
	segPath string
	ptr     page.ValuePtr
	rid     uint64
	payload []byte
}

func dstPayload(seed uint64, rid uint64, size int) []byte {
	buf := make([]byte, size)
	x := seed ^ (rid * 0x9e3779b97f4a7c15)
	for i := range buf {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		buf[i] = byte(x)
	}
	return buf
}

func dstSegmentPath(dir string, fileID uint32) string {
	return filepath.Join(dir, fmt.Sprintf("seg-%06d.log", fileID))
}

func dstParseFileID(name string) (uint32, bool) {
	if !strings.HasPrefix(name, "seg-") || !strings.HasSuffix(name, ".log") {
		return 0, false
	}
	s := strings.TrimSuffix(strings.TrimPrefix(name, "seg-"), ".log")
	id, err := strconv.ParseUint(s, 10, 32)
	if err != nil {
		return 0, false
	}
	return uint32(id), true
}

func dstVerifyRecordReadAt(w *dst.World, rec dstAckedRecord) error {
	f, err := w.FS().OpenFile(rec.segPath, os.O_RDONLY, 0)
	if err != nil {
		return fmt.Errorf("open %s: %w", rec.segPath, err)
	}
	defer func() { _ = f.Close() }()
	got, err := ReadAtWithDict(f, rec.ptr, true, nil, nil, nil, templ.DecodeOptions{})
	if err != nil {
		return fmt.Errorf("ReadAtWithDict(fileID=%d rid=%d off=%d len=%d): %w", rec.fileID, rec.rid, rec.ptr.Offset, rec.ptr.Length, err)
	}
	if !bytes.Equal(got, rec.payload) {
		return fmt.Errorf("payload mismatch for fileID=%d rid=%d off=%d: got %d bytes, want %d bytes", rec.fileID, rec.rid, rec.ptr.Offset, len(got), len(rec.payload))
	}
	return nil
}

func dstVerifyAllAcked(w *dst.World, dir string, acked []dstAckedRecord) error {
	if len(acked) == 0 {
		return errors.New("vacuous run: zero acknowledged records")
	}
	byFile := make(map[uint32]map[uint64]dstAckedRecord)
	for _, rec := range acked {
		if err := dstVerifyRecordReadAt(w, rec); err != nil {
			return err
		}
		m := byFile[rec.fileID]
		if m == nil {
			m = make(map[uint64]dstAckedRecord)
			byFile[rec.fileID] = m
		}
		m[rec.rid] = rec
	}

	entries, err := w.FS().ReadDir(dir)
	if err != nil {
		return fmt.Errorf("ReadDir(%s): %w", dir, err)
	}
	seenFiles := make(map[uint32]bool, len(entries))
	for _, ent := range entries {
		fid, ok := dstParseFileID(ent.Name())
		if !ok {
			continue
		}
		seenFiles[fid] = true
		segPath := filepath.Join(dir, ent.Name())
		expected := byFile[fid]

		// Verify sequential reader sees every acknowledged record intact,
		// tolerating only an un-acked torn/truncated tail.
		rd, err := NewReaderWithWorldAndBufferSize(w, segPath, fid, 4096)
		if err != nil {
			return fmt.Errorf("NewReaderWithWorld(%s): %w", segPath, err)
		}
		foundAcked := make(map[uint64]bool, len(expected))
		for {
			rid, val, _, rerr := rd.ReadNext()
			if rerr != nil {
				if errors.Is(rerr, io.EOF) || errors.Is(rerr, io.ErrUnexpectedEOF) || errors.Is(rerr, ErrCorrupt) {
					break
				}
				_ = rd.Close()
				return fmt.Errorf("ReadNext(%s): unexpected error %w", segPath, rerr)
			}
			if exp, ok := expected[rid]; ok {
				if !bytes.Equal(val, exp.payload) {
					_ = rd.Close()
					return fmt.Errorf("sequential scan payload mismatch for fileID=%d rid=%d", fid, rid)
				}
				foundAcked[rid] = true
			}
		}
		_ = rd.Close()
		for rid := range expected {
			if !foundAcked[rid] {
				return fmt.Errorf("sequential scan missed acked record fileID=%d rid=%d in %s", fid, rid, segPath)
			}
		}
	}
	for fid := range byFile {
		if !seenFiles[fid] {
			return fmt.Errorf("acked segment fileID=%d missing from %s after recovery", fid, dir)
		}
	}
	return nil
}

// TestValueLog_DST_PowerLossAndStrictPOSIX exercises internal/valuelog against
// simdisk under host.power-loss with PowerLossEffects and StrictPOSIX enabled
// (disk.dirs-unordered, disk.fsync-strict, disk.torn, disk.torn-bytes,
// disk.holes, disk.power-loss-in-io).
func TestValueLog_DST_PowerLossAndStrictPOSIX(t *testing.T) {
	opts := dsttest.Options{
		Seeds:         1000,
		FaultPhase:    2 * time.Second,
		RecoveryPhase: 1 * time.Second,
		Faults: fault.Enable("host.power-loss").
			Enable(faults.PowerLossEffects()...).
			Enable(faults.StrictPOSIX()...),
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		recoveredAfterCrash := h.Sometimes("recovered_after_crash")
		ackedWrite := h.Sometimes("acked_write")
		const dir = "vlog"
		var (
			mu        sync.Mutex
			acked     []dstAckedRecord
			nextRID   uint64 = 1
			nextFile  uint32 = 1
			bootCount int
		)

		vlogHost := h.Host("vlog", func(w *dst.World) {
			if err := w.FS().MkdirAll(dir, 0o755); err != nil {
				h.Mark("mkdir_error")
				// Retry once after a brief sleep in case disk.errors.no-space or
				// disk.errors.meta failed initial directory setup.
				w.Sleep(20 * time.Millisecond)
				if err := w.FS().MkdirAll(dir, 0o755); err != nil {
					h.Mark("mkdir_error")
					return
				}
			}
			// Sync root directory so the "vlog" directory entry itself survives
			// crashes under disk.fsync-strict.
			if err := dst.SyncDir(w.FS(), "."); err != nil {
				h.Failf("SyncDir(.): %v", err)
				return
			}

			mu.Lock()
			boot := bootCount
			bootCount++
			snapshot := append([]dstAckedRecord(nil), acked...)
			mu.Unlock()

			if boot > 0 && len(snapshot) > 0 {
				recoveredAfterCrash()
				if err := dstVerifyAllAcked(w, dir, snapshot); err != nil {
					h.Failf("post-crash recovery failed (boot %d): %v", boot, err)
					return
				}
			}

			for round := 0; round < 3; round++ {
				mu.Lock()
				fid := nextFile
				nextFile++
				mu.Unlock()

				segPath := dstSegmentPath(dir, fid)
				wr, err := NewWriterWithWorld(w, segPath, fid)
				if err != nil {
					return
				}
				wr.SetBlockCompression(BlockCodecSnappy, true)

				var pending []dstAckedRecord
				// 1. Write 2 single records via Append.
				for i := 0; i < 2; i++ {
					mu.Lock()
					rid := nextRID
					nextRID++
					mu.Unlock()
					size := 32 + (w.Rand().IntN(512))
					payload := dstPayload(uint64(fid), rid, size)
					ptr, aerr := wr.Append(0, nil, rid, payload)
					if aerr != nil {
						_ = wr.Close()
						return
					}
					pending = append(pending, dstAckedRecord{
						fileID: fid, segPath: segPath, ptr: ptr, rid: rid, payload: payload,
					})
				}

				// 2. Write a grouped frame via AppendFrame (4 records).
				const k = 4
				recs := make([]Record, k)
				for i := 0; i < k; i++ {
					mu.Lock()
					rid := nextRID
					nextRID++
					mu.Unlock()
					size := 64 + w.Rand().IntN(256)
					recs[i] = Record{RID: rid, Value: dstPayload(uint64(fid)^0x55AA, rid, size)}
				}
				gotPtrs, ferr := wr.AppendFrame(0, nil, recs)
				if ferr != nil {
					_ = wr.Close()
					return
				}
				for i, p := range gotPtrs {
					pending = append(pending, dstAckedRecord{
						fileID: fid, segPath: segPath, ptr: p, rid: recs[i].RID, payload: recs[i].Value,
					})
				}

				// 3. Persist durability barrier before acknowledging records.
				if serr := wr.Sync(); serr != nil {
					_ = wr.Close()
					return
				}
				mu.Lock()
				acked = append(acked, pending...)
				mu.Unlock()
				ackedWrite()

				// 4. Write an un-synced tail record before closing/crashing to
				// exercise torn-tail handling on recovery.
				mu.Lock()
				tailRID := nextRID
				nextRID++
				mu.Unlock()
				_, _ = wr.Append(0, nil, tailRID, dstPayload(uint64(fid)^0xFF00, tailRID, 256))
				_ = wr.Flush()

				if cerr := wr.Close(); cerr != nil {
					return
				}
				h.Mark("segment_rotated")
				w.Sleep(25 * time.Millisecond)
			}
		})

		h.Final("verify_all_acked", func(_ *dst.World) error {
			mu.Lock()
			snapshot := append([]dstAckedRecord(nil), acked...)
			mu.Unlock()
			return dstVerifyAllAcked(vlogHost.World(), dir, snapshot)
		})
	})
}

// TestValueLog_DST_DiskErrors exercises internal/valuelog under injected POSIX
// disk errors (fsync, dir-fsync, write, read, meta, no-space, close).
func TestValueLog_DST_DiskErrors(t *testing.T) {
	opts := dsttest.Options{
		Seeds:         1000,
		FaultPhase:    2 * time.Second,
		RecoveryPhase: 1 * time.Second,
		Faults: fault.Enable(
			"disk.errors.fsync",
			"disk.errors.dir-fsync",
			"disk.errors.write",
			"disk.errors.read",
			"disk.errors.meta",
			"disk.errors.no-space",
			"disk.errors.close",
		),
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		ackedWrite := h.Sometimes("acked_write")
		const dir = "vlog"
		var (
			mu       sync.Mutex
			acked    []dstAckedRecord
			nextRID  uint64 = 1
			nextFile uint32 = 1
		)

		vlogHost := h.Host("vlog", func(w *dst.World) {
			if err := w.FS().MkdirAll(dir, 0o755); err != nil {
				h.Mark("mkdir_error")
				// Retry once after a brief sleep in case disk.errors.no-space or
				// disk.errors.meta failed initial directory setup.
				w.Sleep(20 * time.Millisecond)
				if err := w.FS().MkdirAll(dir, 0o755); err != nil {
					h.Mark("mkdir_error")
					return
				}
			}
			// Always perform at least one clean baseline write before faults peak
			// so seeds stay non-vacuous even under heavy fault rates.
			writeOnce := func() bool {
				mu.Lock()
				fid := nextFile
				nextFile++
				mu.Unlock()
				segPath := dstSegmentPath(dir, fid)
				wr, err := NewWriterWithWorld(w, segPath, fid)
				if err != nil {
					h.Mark("writer_open_error")
					return false
				}
				var pending []dstAckedRecord
				for i := 0; i < 3; i++ {
					mu.Lock()
					rid := nextRID
					nextRID++
					mu.Unlock()
					payload := dstPayload(uint64(fid), rid, 48+w.Rand().IntN(300))
					ptr, aerr := wr.Append(0, nil, rid, payload)
					if aerr != nil {
						h.Mark("append_error")
						_ = wr.Close()
						return false
					}
					pending = append(pending, dstAckedRecord{
						fileID: fid, segPath: segPath, ptr: ptr, rid: rid, payload: payload,
					})
				}
				if serr := wr.Sync(); serr != nil {
					h.Mark("sync_error")
					_ = wr.Close()
					return false
				}
				if cerr := wr.Close(); cerr != nil {
					h.Mark("close_error")
					// Data was already Sync()-acknowledged; record stays durable.
				}
				mu.Lock()
				acked = append(acked, pending...)
				mu.Unlock()
				ackedWrite()
				return true
			}

			for round := 0; round < 6; round++ {
				writeOnce()
				w.Sleep(50 * time.Millisecond)
			}

			// Attempt faulted reads + scans; errors are allowed, silent corruption is NOT.
			mu.Lock()
			snapshot := append([]dstAckedRecord(nil), acked...)
			mu.Unlock()
			for _, rec := range snapshot {
				f, err := w.FS().OpenFile(rec.segPath, os.O_RDONLY, 0)
				if err != nil {
					continue
				}
				got, rerr := ReadAtWithDict(f, rec.ptr, true, nil, nil, nil, templ.DecodeOptions{})
				_ = f.Close()
				if rerr == nil && !bytes.Equal(got, rec.payload) {
					h.Failf("silent corruption during disk.errors read: fileID=%d rid=%d", rec.fileID, rec.rid)
					return
				}
				if _, serr := ScanSegmentCompressionIDsWithWorld(w, rec.segPath, rec.fileID, false, nil, nil); serr != nil {
					h.Mark("scan_error")
				}
			}
		})

		h.Final("verify_all_acked", func(_ *dst.World) error {
			mu.Lock()
			snapshot := append([]dstAckedRecord(nil), acked...)
			mu.Unlock()
			w := vlogHost.World()
			// If every round during the fault phase hit an injected error, write
			// one recovery segment after faults stop so the assertion verifies
			// full durability rather than passing vacuously.
			if len(snapshot) == 0 {
				if err := w.FS().MkdirAll(dir, 0o755); err != nil {
					return fmt.Errorf("recovery MkdirAll failed: %w", err)
				}
				segPath := dstSegmentPath(dir, nextFile)
				wr, err := NewWriterWithWorld(w, segPath, nextFile)
				if err != nil {
					return fmt.Errorf("recovery open failed: %w", err)
				}
				payload := dstPayload(uint64(nextFile), nextRID, 128)
				ptr, err := wr.Append(0, nil, nextRID, payload)
				if err != nil {
					_ = wr.Close()
					return fmt.Errorf("recovery append failed: %w", err)
				}
				if err := wr.Sync(); err != nil {
					_ = wr.Close()
					return fmt.Errorf("recovery sync failed: %w", err)
				}
				if err := wr.Close(); err != nil {
					return fmt.Errorf("recovery close failed: %w", err)
				}
				snapshot = append(snapshot, dstAckedRecord{
					fileID: nextFile, segPath: segPath, ptr: ptr, rid: nextRID, payload: payload,
				})
			}
			return dstVerifyAllAcked(w, dir, snapshot)
		})
	})
}

// TestValueLog_DST_DiskCorrupt verifies zero silent corruptions when simdisk
// injects bit flips (disk.corrupt): every read/scan must either return the
// exact original bytes or fail closed with a CRC/decode error.
func TestValueLog_DST_DiskCorrupt(t *testing.T) {
	opts := dsttest.Options{
		Seeds:         500,
		FaultPhase:    2 * time.Second,
		RecoveryPhase: 1 * time.Second,
		Faults:        fault.Enable("disk.corrupt"),
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		corruptDetectedReadAt := h.Sometimes("corrupt_detected_readat")
		corruptDetectedScan := h.Sometimes("corrupt_detected_scan")
		corruptDetectedCompIDScan := h.Sometimes("corrupt_detected_compid_scan")
		const dir = "vlog"
		var (
			mu    sync.Mutex
			acked []dstAckedRecord
		)

		h.Host("vlog", func(w *dst.World) {
			if err := w.FS().MkdirAll(dir, 0o755); err != nil {
				h.Failf("MkdirAll(%s): %v", dir, err)
				return
			}
			if err := dst.SyncDir(w.FS(), "."); err != nil {
				h.Failf("SyncDir(.): %v", err)
				return
			}

			var rid uint64 = 1
			for fid := uint32(1); fid <= 3; fid++ {
				segPath := dstSegmentPath(dir, fid)
				wr, err := NewWriterWithWorld(w, segPath, fid)
				if err != nil {
					h.Failf("NewWriterWithWorld(%s): %v", segPath, err)
					return
				}
				var segAcked []dstAckedRecord
				for i := 0; i < 4; i++ {
					payload := dstPayload(uint64(fid), rid, 64+i*128)
					ptr, aerr := wr.Append(0, nil, rid, payload)
					if aerr != nil {
						_ = wr.Close()
						h.Failf("Append: %v", aerr)
						return
					}
					segAcked = append(segAcked, dstAckedRecord{
						fileID: fid, segPath: segPath, ptr: ptr, rid: rid, payload: payload,
					})
					rid++
				}
				// Grouped frame.
				recs := make([]Record, 4)
				for i := range recs {
					recs[i] = Record{RID: rid, Value: dstPayload(uint64(fid)^0xCAFE, rid, 96+i*64)}
					rid++
				}
				gotPtrs, ferr := wr.AppendFrame(0, nil, recs)
				if ferr != nil {
					_ = wr.Close()
					h.Failf("AppendFrame: %v", ferr)
					return
				}
				for i, p := range gotPtrs {
					segAcked = append(segAcked, dstAckedRecord{
						fileID: fid, segPath: segPath, ptr: p, rid: recs[i].RID, payload: recs[i].Value,
					})
				}
				if serr := wr.Sync(); serr != nil {
					_ = wr.Close()
					h.Failf("Sync: %v", serr)
					return
				}
				if cerr := wr.Close(); cerr != nil {
					h.Failf("Close: %v", cerr)
					return
				}
				mu.Lock()
				acked = append(acked, segAcked...)
				mu.Unlock()
			}

			// Wait across the fault window so disk.corrupt can flip bytes on disk.
			w.Sleep(1500 * time.Millisecond)

			mu.Lock()
			snapshot := append([]dstAckedRecord(nil), acked...)
			mu.Unlock()
			if len(snapshot) == 0 {
				h.Failf("vacuous run: zero written records")
				return
			}

			byFile := make(map[uint32]map[uint64]dstAckedRecord)
			for _, rec := range snapshot {
				m := byFile[rec.fileID]
				if m == nil {
					m = make(map[uint64]dstAckedRecord)
					byFile[rec.fileID] = m
				}
				m[rec.rid] = rec

				f, err := w.FS().OpenFile(rec.segPath, os.O_RDONLY, 0)
				if err != nil {
					h.Failf("open %s: %v", rec.segPath, err)
					return
				}
				got, rerr := ReadAtWithDict(f, rec.ptr, true, nil, nil, nil, templ.DecodeOptions{})
				_ = f.Close()
				if rerr != nil {
					corruptDetectedReadAt()
					continue
				}
				if !bytes.Equal(got, rec.payload) {
					h.Failf("SILENT CORRUPTION on ReadAtWithDict: fileID=%d rid=%d got=%x want=%x", rec.fileID, rec.rid, got[:min(16, len(got))], rec.payload[:min(16, len(rec.payload))])
					return
				}
			}

			for _, fid := range slices.Sorted(maps.Keys(byFile)) {
				expected := byFile[fid]
				segPath := dstSegmentPath(dir, fid)
				rd, err := NewReaderWithWorldAndBufferSize(w, segPath, fid, 4096)
				if err != nil {
					h.Failf("NewReaderWithWorld(%s): %v", segPath, err)
					return
				}
				for {
					gotRID, val, _, rerr := rd.ReadNext()
					if rerr != nil {
						if !errors.Is(rerr, io.EOF) {
							corruptDetectedScan()
						}
						break
					}
					exp, ok := expected[gotRID]
					if !ok {
						_ = rd.Close()
						h.Failf("SILENT CORRUPTION: unexpected rid=%d in fileID=%d", gotRID, fid)
						return
					}
					if !bytes.Equal(val, exp.payload) {
						_ = rd.Close()
						h.Failf("SILENT CORRUPTION on ReadNext: fileID=%d rid=%d", fid, gotRID)
						return
					}
				}
				_ = rd.Close()

				if _, serr := ScanSegmentCompressionIDsWithWorld(w, segPath, fid, false, nil, nil); serr != nil {
					corruptDetectedCompIDScan()
				}
			}
		})
	})
}

// TestValueLog_DST_PlantedBug_OmittingSyncFails is a sanity check proving that
// the power-loss DST harness actually catches omitted fsync/dir-fsync bugs.
func TestValueLog_DST_PlantedBug_OmittingSyncFails(t *testing.T) {
	opts := dsttest.Options{
		FaultPhase:    2 * time.Second,
		RecoveryPhase: 1 * time.Second,
		Faults: fault.Enable("host.power-loss").
			Enable(faults.PowerLossEffects()...).
			Enable(faults.StrictPOSIX()...),
	}

	run := func(seed uint64, withSync bool) dsttest.Result {
		var (
			mu       sync.Mutex
			acked    []dstAckedRecord
			nextRID  uint64 = 1
			nextFile uint32 = 1
		)
		return dsttest.RunSeed(seed, opts, func(h *dsttest.Harness) {
			const dir = "vlog"
			vlogHost := h.Host("vlog", func(w *dst.World) {
				if err := w.FS().MkdirAll(dir, 0o755); err != nil {
					h.Failf("MkdirAll: %v", err)
					return
				}
				if withSync {
					if err := dst.SyncDir(w.FS(), "."); err != nil {
						h.Failf("SyncDir(.): %v", err)
						return
					}
				}
				for round := 0; round < 3; round++ {
					mu.Lock()
					fid := nextFile
					nextFile++
					rid := nextRID
					nextRID++
					mu.Unlock()
					segPath := dstSegmentPath(dir, fid)
					wr, err := newWriterWithWorld(w, segPath, fid, withSync)
					if err != nil {
						return
					}
					payload := dstPayload(uint64(fid), rid, 256)
					ptr, aerr := wr.Append(0, nil, rid, payload)
					if aerr != nil {
						_ = wr.Close()
						return
					}
					if withSync {
						if serr := wr.Sync(); serr != nil {
							_ = wr.Close()
							return
						}
					} else if ferr := wr.Flush(); ferr != nil {
						_ = wr.Close()
						return
					}
					mu.Lock()
					acked = append(acked, dstAckedRecord{
						fileID: fid, segPath: segPath, ptr: ptr, rid: rid, payload: payload,
					})
					mu.Unlock()
					_ = wr.Close()
					w.Sleep(25 * time.Millisecond)
				}
			})
			h.Final("verify_all_acked", func(_ *dst.World) error {
				mu.Lock()
				snapshot := append([]dstAckedRecord(nil), acked...)
				mu.Unlock()
				return dstVerifyAllAcked(vlogHost.World(), dir, snapshot)
			})
		}, nil)
	}

	var caughtSeed uint64
	var caught bool
	for seed := uint64(1); seed <= 64; seed++ {
		if res := run(seed, false); res.Err != nil {
			caught = true
			caughtSeed = seed
			break
		}
	}
	if !caught {
		t.Fatalf("planted bug (omitting dir-fsync + file Sync) was NOT caught by DST across 64 seeds")
	}
	if ctrl := run(caughtSeed, true); ctrl.Err != nil {
		t.Fatalf("control run with sync enabled failed on seed=%d: %v", caughtSeed, ctrl.Err)
	}
	t.Logf("planted bug cleanly caught at seed=%d (control with sync passed)", caughtSeed)
}

// TestValueLog_DST_RotateTo verifies that RotateTo and RotateToWithSync keep
// world-backed writers strictly on the simulated filesystem, syncing the old
// segment when requested, closing it, and directing subsequent appends to the
// new segment with its new fileID and offset.
func TestValueLog_DST_RotateTo(t *testing.T) {
	opts := dsttest.Options{
		Seeds:         100,
		FaultPhase:    1 * time.Second,
		RecoveryPhase: 1 * time.Second,
		Faults: fault.Enable("host.power-loss").
			Enable(faults.PowerLossEffects()...).
			Enable(faults.StrictPOSIX()...),
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		rotateSynced := h.Sometimes("rotate_synced")
		postRotateAcked := h.Sometimes("post_rotate_acked")
		rotateUnsyncedAcked := h.Sometimes("rotate_unsynced_acked")
		const dir = "vlog"
		var (
			mu       sync.Mutex
			acked    []dstAckedRecord
			nextRID  uint64 = 1
			nextFile uint32 = 1
		)

		vlogHost := h.Host("vlog", func(w *dst.World) {
			if err := w.FS().MkdirAll(dir, 0o755); err != nil {
				h.Failf("MkdirAll(%s): %v", dir, err)
				return
			}
			if err := dst.SyncDir(w.FS(), "."); err != nil {
				h.Failf("SyncDir(.): %v", err)
				return
			}

			mu.Lock()
			fid := nextFile
			nextFile++
			rid := nextRID
			nextRID++
			mu.Unlock()

			segPath := dstSegmentPath(dir, fid)
			wr, err := NewWriterWithWorld(w, segPath, fid)
			if err != nil {
				return
			}
			defer func() { _ = wr.Close() }()

			// Write record to segment 1.
			p1 := dstPayload(uint64(fid), rid, 192)
			ptr1, err := wr.Append(0, nil, rid, p1)
			if err != nil {
				return
			}

			// Rotate with syncCurrent=true: segment 1 MUST be synced before RotateTo returns.
			mu.Lock()
			fid2 := nextFile
			nextFile++
			rid2 := nextRID
			nextRID++
			mu.Unlock()
			segPath2 := dstSegmentPath(dir, fid2)
			if err := wr.RotateToWithSync(segPath2, fid2, true); err != nil {
				return
			}
			mu.Lock()
			acked = append(acked, dstAckedRecord{
				fileID: fid, segPath: segPath, ptr: ptr1, rid: rid, payload: p1,
			})
			mu.Unlock()
			rotateSynced()

			// Write record to segment 2 and verify its pointer uses fid2.
			p2 := dstPayload(uint64(fid2), rid2, 256)
			ptr2, err := wr.Append(0, nil, rid2, p2)
			if err != nil {
				return
			}
			if ptr2.FileID != fid2 {
				h.Failf("post-rotate ptr.FileID=%d, want %d", ptr2.FileID, fid2)
				return
			}
			if err := wr.Sync(); err != nil {
				return
			}
			mu.Lock()
			acked = append(acked, dstAckedRecord{
				fileID: fid2, segPath: segPath2, ptr: ptr2, rid: rid2, payload: p2,
			})
			mu.Unlock()
			postRotateAcked()

			// Rotate with syncCurrent=false to ensure the unsynced path also stays on simdisk.
			mu.Lock()
			fid3 := nextFile
			nextFile++
			rid3 := nextRID
			nextRID++
			mu.Unlock()
			segPath3 := dstSegmentPath(dir, fid3)
			if err := wr.RotateToWithSync(segPath3, fid3, false); err != nil {
				return
			}
			p3 := dstPayload(uint64(fid3), rid3, 128)
			ptr3, err := wr.Append(0, nil, rid3, p3)
			if err != nil {
				return
			}
			if ptr3.FileID != fid3 {
				h.Failf("post-unsynced-rotate ptr.FileID=%d, want %d", ptr3.FileID, fid3)
				return
			}
			if err := wr.Sync(); err != nil {
				return
			}
			mu.Lock()
			acked = append(acked, dstAckedRecord{
				fileID: fid3, segPath: segPath3, ptr: ptr3, rid: rid3, payload: p3,
			})
			mu.Unlock()
			rotateUnsyncedAcked()
		})

		h.Final("verify_rotated_acked", func(_ *dst.World) error {
			mu.Lock()
			snapshot := append([]dstAckedRecord(nil), acked...)
			mu.Unlock()
			if len(snapshot) == 0 {
				return nil
			}
			return dstVerifyAllAcked(vlogHost.World(), dir, snapshot)
		})
	})
}

// TestValueLog_DST_RootDirCreateStrictPOSIX verifies that creating a value-log
// segment directly in the root/current directory ("seg-000001.log", no
// subdirectory prefix) syncs "." via dst.SyncDir so the segment directory entry
// survives host.power-loss under StrictPOSIX.
func TestValueLog_DST_RootDirCreateStrictPOSIX(t *testing.T) {
	opts := dsttest.Options{
		Seeds:         200,
		FaultPhase:    2 * time.Second,
		RecoveryPhase: 1 * time.Second,
		Faults: fault.Enable("host.power-loss").
			Enable(faults.PowerLossEffects()...).
			Enable(faults.StrictPOSIX()...),
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		const segPath = "seg-000001.log"
		h.Sometimes("root_seg_acked")
		var (
			mu    sync.Mutex
			acked *dstAckedRecord
			boots int
		)

		vlogHost := h.Host("vlog", func(w *dst.World) {
			mu.Lock()
			boot := boots
			boots++
			rec := acked
			mu.Unlock()

			if boot > 0 {
				if rec != nil {
					if err := dstVerifyAllAcked(w, ".", []dstAckedRecord{*rec}); err != nil {
						h.Failf("root-dir segment lost after crash (boot %d): %v", boot, err)
					}
				}
				return
			}

			wr, err := NewWriterWithWorld(w, segPath, 1)
			if err != nil {
				return
			}
			payload := dstPayload(1, 1, 256)
			ptr, err := wr.Append(0, nil, 1, payload)
			if err != nil {
				_ = wr.Close()
				return
			}
			if err := wr.Sync(); err != nil {
				_ = wr.Close()
				return
			}
			if err := wr.Close(); err != nil {
				return
			}
			mu.Lock()
			acked = &dstAckedRecord{
				fileID: 1, segPath: segPath, ptr: ptr, rid: 1, payload: payload,
			}
			mu.Unlock()
			h.Mark("root_seg_acked")
			w.Sleep(100 * time.Millisecond)
		})

		h.Final("verify_root_seg", func(_ *dst.World) error {
			mu.Lock()
			rec := acked
			mu.Unlock()
			if rec == nil {
				return nil
			}
			return dstVerifyAllAcked(vlogHost.World(), ".", []dstAckedRecord{*rec})
		})
	})
}
