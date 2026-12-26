package valuelog

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/engine/page"
)

// TestReadAheadWindow_ForwardReverseAndFailClosedCRC verifies that
// ReadAheadWindow coalesces sequential forward and reverse unmapped ReadAt
// paths into 128 KiB reads (slashing pread syscalls by >20x) while keeping
// full CRC verification fail-closed and preserving Reset semantics.
func TestReadAheadWindow_ForwardReverseAndFailClosedCRC(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "value-l0-000001.log")
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	const count = 120
	ptrs := make([]page.ValuePtr, count)
	wants := make([][]byte, count)
	for i := 0; i < count; i++ {
		val := bytes.Repeat([]byte{byte('a' + (i % 26))}, 1500+(i%17)*13)
		wants[i] = val
		ptr, err := w.Append(0, nil, uint64(i+1), val)
		if err != nil {
			_ = w.Close()
			t.Fatalf("Append(%d): %v", i, err)
		}
		ptrs[i] = ptr
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}

	raw, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer raw.Close()

	// Construct an unmapped File (CurrentWritableMmap=false contract).
	vf := &File{
		ID:   fileID,
		Path: path,
		File: raw,
	}
	vf.currentWritable.Store(true)

	// 1. Forward sequential scan through ReadAheadWindow.
	var win ReadAheadWindow
	dst := make([]byte, 0, 4096)
	for i := 0; i < count; i++ {
		got, _, err := vf.ReadUnsafeToWithWindow(ptrs[i], true, dst[:0], &win)
		if err != nil {
			t.Fatalf("forward ReadUnsafeToWithWindow(%d): %v", i, err)
		}
		if !bytes.Equal(got, wants[i]) {
			t.Fatalf("forward value mismatch at %d", i)
		}
	}
	if win.Reads() > 4 {
		t.Fatalf("forward scan issued %d underlying ReadAt calls for %d records, want <= 4", win.Reads(), count)
	}
	if win.Hits() < count-4 {
		t.Fatalf("forward scan window hits=%d, want >= %d", win.Hits(), count-4)
	}

	// 2. Reverse sequential scan through ReadAheadWindow.
	var revWin ReadAheadWindow
	for i := count - 1; i >= 0; i-- {
		got, _, err := vf.ReadUnsafeToWithWindow(ptrs[i], true, dst[:0], &revWin)
		if err != nil {
			t.Fatalf("reverse ReadUnsafeToWithWindow(%d): %v", i, err)
		}
		if !bytes.Equal(got, wants[i]) {
			t.Fatalf("reverse value mismatch at %d", i)
		}
	}
	if revWin.Reads() > 4 {
		t.Fatalf("reverse scan issued %d underlying ReadAt calls for %d records, want <= 4", revWin.Reads(), count)
	}
	if revWin.Hits() < count-4 {
		t.Fatalf("reverse scan window hits=%d, want >= %d", revWin.Hits(), count-4)
	}

	// 3. Reset + backing retention + fail-closed CRC check after corruption.
	backing := win.ReleaseBacking()
	win.InstallBacking(backing)
	corruptFile, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("OpenFile corrupt: %v", err)
	}
	corruptOff := int64(ptrs[10].Offset-4) + HeaderSize + 10
	var b [1]byte
	if _, err := corruptFile.ReadAt(b[:], corruptOff); err != nil {
		_ = corruptFile.Close()
		t.Fatalf("ReadAt corrupt byte: %v", err)
	}
	b[0] ^= 0xff
	if _, err := corruptFile.WriteAt(b[:], corruptOff); err != nil {
		_ = corruptFile.Close()
		t.Fatalf("WriteAt corrupt byte: %v", err)
	}
	_ = corruptFile.Close()

	if _, _, err := vf.ReadUnsafeToWithWindow(ptrs[10], true, dst[:0], &win); err == nil {
		t.Fatalf("expected CRC corruption error through ReadAheadWindow, got nil")
	}
}

// TestReadAheadWindow_MultiSegmentInterleavedNoThrash verifies that
// ReadAheadWindow keeps warm per-segment slots when a scan interleaves reads
// across multiple unmapped leaf_vlog segments (e.g. 3 segments), avoiding
// per-record pread thrashing.
func TestReadAheadWindow_MultiSegmentInterleavedNoThrash(t *testing.T) {
	dir := t.TempDir()
	const (
		segs      = 3
		perSegRec = 40
	)
	files := make([]*File, segs)
	ptrs := make([][]page.ValuePtr, segs)
	wants := make([][][]byte, segs)
	for s := 0; s < segs; s++ {
		path := filepath.Join(dir, "value-l0-seg-"+string(rune('1'+s))+".log")
		fileID, err := EncodeFileID(0, uint32(s+1))
		if err != nil {
			t.Fatalf("EncodeFileID(%d): %v", s, err)
		}
		w, err := NewWriter(path, fileID)
		if err != nil {
			t.Fatalf("NewWriter(%d): %v", s, err)
		}
		ptrs[s] = make([]page.ValuePtr, perSegRec)
		wants[s] = make([][]byte, perSegRec)
		for i := 0; i < perSegRec; i++ {
			val := bytes.Repeat([]byte{byte('A' + ((s*perSegRec + i) % 26))}, 1200)
			wants[s][i] = val
			ptr, err := w.Append(0, nil, uint64(s*1000+i+1), val)
			if err != nil {
				_ = w.Close()
				t.Fatalf("Append(%d,%d): %v", s, i, err)
			}
			ptrs[s][i] = ptr
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close(%d): %v", s, err)
		}
		raw, err := os.Open(path)
		if err != nil {
			t.Fatalf("Open(%d): %v", s, err)
		}
		defer raw.Close()
		vf := &File{ID: fileID, Path: path, File: raw}
		vf.currentWritable.Store(true)
		files[s] = vf
	}

	var win ReadAheadWindow
	dst := make([]byte, 0, 4096)
	// Strictly interleave: seg0[0], seg1[0], seg2[0], seg0[1], seg1[1], ...
	for i := 0; i < perSegRec; i++ {
		for s := 0; s < segs; s++ {
			got, _, err := files[s].ReadUnsafeToWithWindow(ptrs[s][i], true, dst[:0], &win)
			if err != nil {
				t.Fatalf("interleaved ReadUnsafeToWithWindow(seg=%d, i=%d): %v", s, i, err)
			}
			if !bytes.Equal(got, wants[s][i]) {
				t.Fatalf("interleaved mismatch(seg=%d, i=%d)", s, i)
			}
		}
	}
	// With a 1-slot window, 120 strictly interleaved reads would issue 120
	// ReadAt calls. With 4 x 64 KiB slots, 3 segments x ~50 KiB each need <= 6
	// total ReadAt calls.
	if win.Reads() > 6 {
		t.Fatalf("interleaved 3-segment scan issued %d ReadAt calls for %d records, want <= 6", win.Reads(), segs*perSegRec)
	}
	if win.Hits() < segs*perSegRec-6 {
		t.Fatalf("interleaved 3-segment scan hits=%d, want >= %d", win.Hits(), segs*perSegRec-6)
	}
}

// TestReadAheadWindow_18SegmentInterleavedNoThrash verifies that a sorted scan
// alternating across 18 active unmapped leaf_vlog segments (e.g. under
// flush_apply_concurrency=8 with CurrentWritableMmap=false) stays resident in
// the 24-slot ReadAheadWindow without LRU thrashing, while single-segment scans
// keep lazy allocation bounded to 1 slot (128 KiB).
func TestReadAheadWindow_18SegmentInterleavedNoThrash(t *testing.T) {
	dir := t.TempDir()
	const (
		segs      = 18
		perSegRec = 16
	)
	files := make([]*File, segs)
	ptrs := make([][]page.ValuePtr, segs)
	wants := make([][][]byte, segs)
	for s := 0; s < segs; s++ {
		path := filepath.Join(dir, fmt.Sprintf("value-l0-seg-%02d.log", s+1))
		fileID, err := EncodeFileID(0, uint32(s+1))
		if err != nil {
			t.Fatalf("EncodeFileID(%d): %v", s, err)
		}
		w, err := NewWriter(path, fileID)
		if err != nil {
			t.Fatalf("NewWriter(%d): %v", s, err)
		}
		ptrs[s] = make([]page.ValuePtr, perSegRec)
		wants[s] = make([][]byte, perSegRec)
		for i := 0; i < perSegRec; i++ {
			val := bytes.Repeat([]byte{byte('a' + ((s*perSegRec + i) % 26))}, 1500)
			wants[s][i] = val
			ptr, err := w.Append(0, nil, uint64(s*1000+i+1), val)
			if err != nil {
				_ = w.Close()
				t.Fatalf("Append(%d,%d): %v", s, i, err)
			}
			ptrs[s][i] = ptr
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close(%d): %v", s, err)
		}
		raw, err := os.Open(path)
		if err != nil {
			t.Fatalf("Open(%d): %v", s, err)
		}
		defer raw.Close()
		vf := &File{ID: fileID, Path: path, File: raw}
		vf.currentWritable.Store(true)
		files[s] = vf
	}

	// Single-segment scan must allocate only 1 slot (128 KiB), not all 24 slots.
	var singleWin ReadAheadWindow
	dst := make([]byte, 0, 4096)
	if _, _, err := files[0].ReadUnsafeToWithWindow(ptrs[0][0], true, dst[:0], &singleWin); err != nil {
		t.Fatalf("single-segment read: %v", err)
	}
	if len(singleWin.buf) != readAheadWindowSlotBytes {
		t.Fatalf("single-segment lazy backing=%d want %d", len(singleWin.buf), readAheadWindowSlotBytes)
	}

	// 18-segment strictly interleaved scan must keep all 18 segments warm.
	var win ReadAheadWindow
	for i := 0; i < perSegRec; i++ {
		for s := 0; s < segs; s++ {
			got, _, err := files[s].ReadUnsafeToWithWindow(ptrs[s][i], true, dst[:0], &win)
			if err != nil {
				t.Fatalf("interleaved ReadUnsafeToWithWindow(seg=%d, i=%d): %v", s, i, err)
			}
			if !bytes.Equal(got, wants[s][i]) {
				t.Fatalf("interleaved mismatch(seg=%d, i=%d)", s, i)
			}
		}
	}
	if win.Reads() > 36 {
		t.Fatalf("interleaved 18-segment scan issued %d ReadAt calls for %d records, want <= 36", win.Reads(), segs*perSegRec)
	}
	if win.Hits() < segs*perSegRec-36 {
		t.Fatalf("interleaved 18-segment scan hits=%d, want >= %d", win.Hits(), segs*perSegRec-36)
	}
}

type readAheadRecordedCall struct {
	off int64
	req int
}

type readAheadRecordingReaderAt struct {
	data  []byte
	calls []readAheadRecordedCall
}

func (r *readAheadRecordingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	r.calls = append(r.calls, readAheadRecordedCall{off: off, req: len(p)})
	return bytes.NewReader(r.data).ReadAt(p, off)
}

func (r *readAheadRecordingReaderAt) resetCalls() {
	r.calls = r.calls[:0]
}

// TestReadAheadWindow_AdaptiveRampExactScatteredAndSequentialRamp verifies:
//   - Zero-value ReadAheadWindow keeps eager 128 KiB refills.
//   - Adaptive mode issues exact reqLen reads on cold/scattered misses (or
//     16 KiB floor on <=32 B unhinted header probes without triggering a ramp
//     on same-record >16 KiB payload completion).
//   - Forward and reverse sequential continuations ramp 32 KiB -> 64 KiB -> 128 KiB,
//     and scattered jumps reset the ramp back to 0.
//   - Reset, ReleaseBacking, and InstallBacking clear adaptiveRamp back to false.
//   - simulateMissWindow mirrors planSlotRefill without I/O or window mutation.
func TestReadAheadWindow_AdaptiveRampExactScatteredAndSequentialRamp(t *testing.T) {
	const bufSize = 4 << 20 // 4 MiB
	data := make([]byte, bufSize)
	for i := range data {
		data[i] = byte((i*31 + 7) & 0xff)
	}
	base := &readAheadRecordingReaderAt{data: data}
	const fileID = uint32(7)

	readAndCheck := func(t *testing.T, win *ReadAheadWindow, off int64, n int) {
		t.Helper()
		ra := win.Bind(fileID, base)
		got := make([]byte, n)
		gotN, err := ra.ReadAt(got, off)
		if err != nil || gotN != n {
			t.Fatalf("ReadAt(off=%d, len=%d) = (%d, %v), want (%d, nil)", off, n, gotN, err, n)
		}
		if !bytes.Equal(got, data[off:off+int64(n)]) {
			t.Fatalf("ReadAt(off=%d, len=%d) returned corrupted bytes", off, n)
		}
	}

	// 1. Zero-value ReadAheadWindow preserves eager 128 KiB refill on miss #1.
	var eagerWin ReadAheadWindow
	base.resetCalls()
	readAndCheck(t, &eagerWin, 0, 12<<10)
	if len(base.calls) != 1 || base.calls[0].req != readAheadWindowSlotBytes {
		t.Fatalf("zero-value ReadAheadWindow calls=%+v, want 1 call of %d", base.calls, readAheadWindowSlotBytes)
	}

	// 2. Adaptive scattered hinted reads (>32 B): exact reqLen, no 128 KiB amp.
	var win ReadAheadWindow
	win.EnableAdaptiveRamp()
	base.resetCalls()
	const frameLen = 12 << 10
	scatteredOffs := []int64{0, 256 << 10, 512 << 10, 64 << 10}
	for _, off := range scatteredOffs {
		readAndCheck(t, &win, off, frameLen)
	}
	if len(base.calls) != len(scatteredOffs) {
		t.Fatalf("scattered reads issued %d calls, want %d", len(base.calls), len(scatteredOffs))
	}
	for i, c := range base.calls {
		if c.off != scatteredOffs[i] || c.req != frameLen {
			t.Fatalf("scattered call[%d]=%+v, want off=%d req=%d", i, c, scatteredOffs[i], frameLen)
		}
	}

	// 3. Unhinted <=32 B header probe uses 16 KiB floor; <=16 KiB payload hits
	//    in-window; >16 KiB same-record payload completion (Rule A) reads exact
	//    reqLen without ramping raBytes.
	base.resetCalls()
	const probeOff1 = int64(800 << 10)
	readAndCheck(t, &win, probeOff1, HeaderSize)
	if len(base.calls) != 1 || base.calls[0].off != probeOff1 || base.calls[0].req != readAheadAdaptiveHeaderFloorBytes {
		t.Fatalf("header probe calls=%+v, want off=%d req=%d", base.calls, probeOff1, readAheadAdaptiveHeaderFloorBytes)
	}
	readAndCheck(t, &win, probeOff1+HeaderSize, FrameHeaderSize)
	readAndCheck(t, &win, probeOff1+HeaderSize, 10<<10)
	if len(base.calls) != 1 {
		t.Fatalf("payload within 16 KiB header floor should hit window, got calls=%+v", base.calls)
	}

	// Rule A: probe 20 B at 900 KiB -> 16 KiB floor; then 24 KiB payload at +20 B
	// must read exact 24 KiB and keep raBytes == 0 (not ramp to 32 KiB).
	base.resetCalls()
	const probeOff2 = int64(900 << 10)
	readAndCheck(t, &win, probeOff2, HeaderSize)
	readAndCheck(t, &win, probeOff2+HeaderSize, 24<<10)
	if len(base.calls) != 2 {
		t.Fatalf("Rule A calls=%+v, want 2", base.calls)
	}
	if base.calls[0].req != readAheadAdaptiveHeaderFloorBytes {
		t.Fatalf("Rule A probe req=%d, want %d", base.calls[0].req, readAheadAdaptiveHeaderFloorBytes)
	}
	if base.calls[1].off != probeOff2+HeaderSize || base.calls[1].req != 24<<10 {
		t.Fatalf("Rule A payload completion call=%+v, want off=%d req=%d", base.calls[1], probeOff2+HeaderSize, 24<<10)
	}

	// 4. Forward sequential ramp: exact 12 KiB -> 32 KiB -> 64 KiB -> 128 KiB -> 128 KiB,
	//    then scattered jump resets back to exact 12 KiB.
	base.resetCalls()
	seqOff := int64(1 << 20)
	for i := 0; i < 32; i++ {
		readAndCheck(t, &win, seqOff+int64(i)*frameLen, frameLen)
	}
	wantForwardReqs := []int{
		frameLen,
		readAheadAdaptiveStep1Bytes,
		readAheadAdaptiveStep2Bytes,
		readAheadWindowSlotBytes,
		readAheadWindowSlotBytes,
	}
	if len(base.calls) < len(wantForwardReqs) {
		t.Fatalf("forward sequential calls=%+v, want at least %d", base.calls, len(wantForwardReqs))
	}
	for i, wantReq := range wantForwardReqs {
		if base.calls[i].req != wantReq {
			t.Fatalf("forward ramp call[%d] req=%d, want %d (all=%+v)", i, base.calls[i].req, wantReq, base.calls)
		}
	}
	// Scattered jump after full 128 KiB ramp resets raBytes -> exact frameLen.
	base.resetCalls()
	readAndCheck(t, &win, 2<<20, frameLen)
	if len(base.calls) != 1 || base.calls[0].req != frameLen {
		t.Fatalf("post-ramp scattered jump calls=%+v, want 1 call of %d", base.calls, frameLen)
	}

	// 5. Reverse sequential ramp: exact 12 KiB -> 32 KiB -> 64 KiB -> 128 KiB.
	base.resetCalls()
	revStart := int64(3<<20) - frameLen
	for i := 0; i < 32; i++ {
		readAndCheck(t, &win, revStart-int64(i)*frameLen, frameLen)
	}
	wantReverseReqs := []int{
		frameLen,
		readAheadAdaptiveStep1Bytes,
		readAheadAdaptiveStep2Bytes,
		readAheadWindowSlotBytes,
	}
	if len(base.calls) < len(wantReverseReqs) {
		t.Fatalf("reverse sequential calls=%+v, want at least %d", base.calls, len(wantReverseReqs))
	}
	for i, wantReq := range wantReverseReqs {
		if base.calls[i].req != wantReq {
			t.Fatalf("reverse ramp call[%d] req=%d, want %d (all=%+v)", i, base.calls[i].req, wantReq, base.calls)
		}
	}

	// 6. simulateMissWindow parity without mutating window or issuing I/O.
	var simWin ReadAheadWindow
	simWin.EnableAdaptiveRamp()
	base.resetCalls()
	// Cold scattered simulate (no prior reads): exact reqLen.
	if ws, we, ok := simWin.simulateMissWindow(fileID, base, 100, 12<<10); !ok || ws != 100 || we != 100+(12<<10) {
		t.Fatalf("cold simulateMissWindow = (%d, %d, %v), want (100, %d, true)", ws, we, ok, 100+(12<<10))
	}
	// Cold header probe simulate: 16 KiB floor.
	if ws, we, ok := simWin.simulateMissWindow(fileID, base, 100, HeaderSize); !ok || ws != 100 || we != 100+readAheadAdaptiveHeaderFloorBytes {
		t.Fatalf("cold probe simulateMissWindow = (%d, %d, %v), want (100, %d, true)", ws, we, ok, 100+readAheadAdaptiveHeaderFloorBytes)
	}
	// Nil window simulate: eager 128 KiB.
	var nilWin *ReadAheadWindow
	if ws, we, ok := nilWin.simulateMissWindow(fileID, base, 100, 12<<10); !ok || ws != 100 || we != 100+readAheadWindowSlotBytes {
		t.Fatalf("nil simulateMissWindow = (%d, %d, %v), want (100, %d, true)", ws, we, ok, 100+readAheadWindowSlotBytes)
	}
	if len(base.calls) != 0 {
		t.Fatalf("simulateMissWindow issued %d ReadAt calls, want 0", len(base.calls))
	}
	// Populate cold slot with 12 KiB, then simulate adjacent next miss -> 32 KiB.
	readAndCheck(t, &simWin, 4096, 12<<10)
	base.resetCalls()
	if ws, we, ok := simWin.simulateMissWindow(fileID, base, 4096+(12<<10), 12<<10); !ok || ws != 4096+(12<<10) || we != 4096+(12<<10)+readAheadAdaptiveStep1Bytes {
		t.Fatalf("step-1 simulateMissWindow = (%d, %d, %v), want (%d, %d, true)", ws, we, ok, 4096+(12<<10), 4096+(12<<10)+readAheadAdaptiveStep1Bytes)
	}
	if len(base.calls) != 0 {
		t.Fatalf("step-1 simulateMissWindow issued %d ReadAt calls, want 0", len(base.calls))
	}

	// 7. Reset / ReleaseBacking / InstallBacking clear adaptiveRamp back to false.
	win.Reset()
	base.resetCalls()
	readAndCheck(t, &win, 0, frameLen)
	if len(base.calls) != 1 || base.calls[0].req != readAheadWindowSlotBytes {
		t.Fatalf("after Reset(), calls=%+v, want eager %d", base.calls, readAheadWindowSlotBytes)
	}
	win.EnableAdaptiveRamp()
	backing := win.ReleaseBacking()
	win.InstallBacking(backing)
	base.resetCalls()
	readAndCheck(t, &win, 256<<10, frameLen)
	if len(base.calls) != 1 || base.calls[0].req != readAheadWindowSlotBytes {
		t.Fatalf("after ReleaseBacking+InstallBacking(), calls=%+v, want eager %d", base.calls, readAheadWindowSlotBytes)
	}
}
