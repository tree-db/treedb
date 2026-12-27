package valuelog

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/engine/page"
)

type parallelTrackingReaderAt struct {
	r               io.ReaderAt
	inFlight        atomic.Int32
	maxInFlight     atomic.Int32
	sharedInFlight  *atomic.Int32
	sharedMaxFlight *atomic.Int32
	readCount       atomic.Int64
	delay           time.Duration
	failAtOffset    map[int64]error
	failOnceOffset  map[int64]error
	failFirstNOff   map[int64]int
	failOnceFired   sync.Map
	delayOffset     map[int64]time.Duration
}

func (p *parallelTrackingReaderAt) ReadAt(b []byte, off int64) (int, error) {
	cur := p.inFlight.Add(1)
	for {
		prev := p.maxInFlight.Load()
		if cur <= prev || p.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer p.inFlight.Add(-1)
	if p.sharedInFlight != nil && p.sharedMaxFlight != nil {
		scur := p.sharedInFlight.Add(1)
		for {
			sprev := p.sharedMaxFlight.Load()
			if scur <= sprev || p.sharedMaxFlight.CompareAndSwap(sprev, scur) {
				break
			}
		}
		defer p.sharedInFlight.Add(-1)
	}
	p.readCount.Add(1)

	if d, ok := p.delayOffset[off]; ok && d > 0 {
		time.Sleep(d)
	} else if p.delay > 0 {
		time.Sleep(p.delay)
	}
	if err, ok := p.failOnceOffset[off]; ok {
		limit := 1
		if n, hasN := p.failFirstNOff[off]; hasN && n > 0 {
			limit = n
		}
		v, _ := p.failOnceFired.LoadOrStore(off, new(atomic.Int32))
		if int(v.(*atomic.Int32).Add(1)) <= limit {
			return 0, err
		}
	}
	if err, ok := p.failAtOffset[off]; ok {
		return 0, err
	}
	return p.r.ReadAt(b, off)
}

func createTestUnmappedFile(tb testing.TB, dir string, lane, seq uint32, compressed bool, writeFn func(w *Writer) ([]page.ValuePtr, [][]byte)) (*File, *parallelTrackingReaderAt, []page.ValuePtr, [][]byte, func()) {
	tb.Helper()
	fileID, err := EncodeFileID(lane, seq)
	if err != nil {
		tb.Fatalf("EncodeFileID: %v", err)
	}
	path := filepath.Join(dir, fmt.Sprintf("value-l%d-%06d.log", lane, seq))
	w, err := NewWriter(path, fileID)
	if err != nil {
		tb.Fatalf("NewWriter: %v", err)
	}
	if compressed {
		w.SetBlockCompression(BlockCodecLZ4, true)
	}
	ptrs, vals := writeFn(w)
	if err := w.Close(); err != nil {
		tb.Fatalf("Close writer: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		tb.Fatalf("Stat: %v", err)
	}
	osFile, err := os.Open(path)
	if err != nil {
		tb.Fatalf("Open: %v", err)
	}
	tracker := &parallelTrackingReaderAt{r: osFile}
	f := &File{
		ID:   fileID,
		Path: path,
		remote: &remoteSegmentSource{
			reader: tracker,
			size:   info.Size(),
			path:   path,
		},
	}
	f.fileSize.Store(info.Size())
	cleanup := func() { _ = osFile.Close() }
	return f, tracker, ptrs, vals, cleanup
}

func TestReadUnsafeAppendBatchParallelPread_MatchesSerialMixedFilesGroupedAndSingleton(t *testing.T) {
	for _, disableCRC := range []bool{false, true} {
		name := "VerifyCRC"
		if disableCRC {
			name = "NoCRC"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			var nextRID uint64 = 1

			// File 1: grouped compressed frames.
			f1, tr1, ptrs1, vals1, clean1 := createTestUnmappedFile(t, dir, 0, 1, true, func(w *Writer) ([]page.ValuePtr, [][]byte) {
				var allPtrs []page.ValuePtr
				var allVals [][]byte
				for g := 0; g < 6; g++ {
					recs := make([]Record, 4)
					for s := 0; s < 4; s++ {
						v := bytes.Repeat([]byte(fmt.Sprintf("f1-g%02d-s%02d-", g, s)), 90)
						recs[s] = Record{RID: nextRID, Value: v}
						allVals = append(allVals, v)
						nextRID++
					}
					gp, err := w.AppendFrame(0, nil, recs)
					if err != nil {
						t.Fatalf("AppendFrame: %v", err)
					}
					allPtrs = append(allPtrs, gp...)
				}
				return allPtrs, allVals
			})
			defer clean1()

			// File 2: plain singleton records + plain grouped frames.
			f2, tr2, ptrs2, vals2, clean2 := createTestUnmappedFile(t, dir, 0, 2, false, func(w *Writer) ([]page.ValuePtr, [][]byte) {
				var allPtrs []page.ValuePtr
				var allVals [][]byte
				for i := 0; i < 6; i++ {
					v := bytes.Repeat([]byte(fmt.Sprintf("f2-single-%02d-", i)), 85)
					p, err := w.Append(0, nil, nextRID, v)
					if err != nil {
						t.Fatalf("Append: %v", err)
					}
					nextRID++
					allPtrs = append(allPtrs, p)
					allVals = append(allVals, v)
				}
				for g := 0; g < 4; g++ {
					recs := make([]Record, 3)
					for s := 0; s < 3; s++ {
						v := bytes.Repeat([]byte(fmt.Sprintf("f2-plain-g%02d-s%02d-", g, s)), 80)
						recs[s] = Record{RID: nextRID, Value: v}
						allVals = append(allVals, v)
						nextRID++
					}
					gp, err := w.AppendFrame(0, nil, recs)
					if err != nil {
						t.Fatalf("AppendFrame plain: %v", err)
					}
					allPtrs = append(allPtrs, gp...)
				}
				return allPtrs, allVals
			})
			defer clean2()

			tr1.delay = 2 * time.Millisecond
			tr2.delay = 2 * time.Millisecond

			set := &Set{
				Files: map[uint32]*File{
					f1.ID: f1,
					f2.ID: f2,
				},
				disableReadChecksum: disableCRC,
			}

			// Interleave across both files, grouped + singleton + duplicate grouped sub-indices.
			batchPtrs := []page.ValuePtr{
				ptrs1[0], ptrs2[0], ptrs1[4], ptrs2[6],
				ptrs1[8], ptrs2[1], ptrs1[1], ptrs2[9],
				ptrs1[12], ptrs2[2], ptrs1[16], ptrs2[12],
				ptrs1[0], ptrs2[7], ptrs1[20], ptrs2[3],
			}
			batchWant := [][]byte{
				vals1[0], vals2[0], vals1[4], vals2[6],
				vals1[8], vals2[1], vals1[1], vals2[9],
				vals1[12], vals2[2], vals1[16], vals2[12],
				vals1[0], vals2[7], vals1[20], vals2[3],
			}

			// Disjoint arena dst slices.
			arena := make([]byte, len(batchPtrs)*2048)
			dst := make([][]byte, len(batchPtrs))
			for i := range dst {
				dst[i] = arena[i*2048 : i*2048 : (i+1)*2048]
			}

			var sharedInFlight, sharedMax atomic.Int32
			tr1.sharedInFlight, tr1.sharedMaxFlight = &sharedInFlight, &sharedMax
			tr2.sharedInFlight, tr2.sharedMaxFlight = &sharedInFlight, &sharedMax

			got, err := set.ReadUnsafeAppendBatchWithWindow(batchPtrs, dst, nil)
			if err != nil {
				t.Fatalf("ReadUnsafeAppendBatchWithWindow: %v", err)
			}
			// Assert real concurrent overlap immediately after the batch call,
			// before the serial verification pass.
			if sharedPeak := sharedMax.Load(); sharedPeak < 2 {
				t.Fatalf("expected overlapping concurrent pread fanout >= 2, got sharedPeak=%d (tr1=%d tr2=%d)", sharedPeak, tr1.maxInFlight.Load(), tr2.maxInFlight.Load())
			}
			tr1.sharedInFlight, tr1.sharedMaxFlight = nil, nil
			tr2.sharedInFlight, tr2.sharedMaxFlight = nil, nil

			if len(got) != len(batchWant) {
				t.Fatalf("len(got)=%d want %d", len(got), len(batchWant))
			}
			for i := range batchWant {
				if !bytes.Equal(got[i], batchWant[i]) {
					t.Fatalf("slot %d mismatch: got len=%d want len=%d", i, len(got[i]), len(batchWant[i]))
				}
			}

			// Compare against serial in-order read.
			serialGot, err := set.readUnsafeAppendBatchInOrderWithWindow(batchPtrs, make([][]byte, len(batchPtrs)), nil)
			if err != nil {
				t.Fatalf("serial read: %v", err)
			}
			for i := range serialGot {
				if !bytes.Equal(got[i], serialGot[i]) {
					t.Fatalf("slot %d differs from serial read", i)
				}
			}

			if d, _ := f1.mmapData.Load().([]byte); len(d) != 0 {
				t.Fatalf("parallel pread unexpectedly created mmap on f1 (len=%d)", len(d))
			}
			if d, _ := f2.mmapData.Load().([]byte); len(d) != 0 {
				t.Fatalf("parallel pread unexpectedly created mmap on f2 (len=%d)", len(d))
			}
		})
	}
}

func TestReadUnsafeAppendBatchParallelPread_LowestIndexErrorWins(t *testing.T) {
	dir := t.TempDir()
	var nextRID uint64 = 1

	f, tr, ptrs, _, clean := createTestUnmappedFile(t, dir, 0, 3, false, func(w *Writer) ([]page.ValuePtr, [][]byte) {
		var allPtrs []page.ValuePtr
		var allVals [][]byte
		for i := 0; i < 8; i++ {
			v := bytes.Repeat([]byte{byte('a' + i)}, 1024)
			p, err := w.Append(0, nil, nextRID, v)
			if err != nil {
				t.Fatalf("Append: %v", err)
			}
			nextRID++
			allPtrs = append(allPtrs, p)
			allVals = append(allVals, v)
		}
		return allPtrs, allVals
	})
	defer clean()

	errLow := errors.New("error at lower index 2")
	errHigh := errors.New("error at higher index 6")

	// Make index 2 fail SLOWER than index 6 so index 6 completes with an error
	// first in wall-clock time; lowest-index error semantics must still return errLow.
	offLow := int64(ptrs[2].Offset - valueLogRecordCRCPrefixBytes)
	offHigh := int64(ptrs[6].Offset - valueLogRecordCRCPrefixBytes)
	tr.failAtOffset = map[int64]error{
		offLow:  errLow,
		offHigh: errHigh,
	}
	tr.delayOffset = map[int64]time.Duration{
		offLow:  15 * time.Millisecond,
		offHigh: 1 * time.Millisecond,
	}

	set := &Set{Files: map[uint32]*File{f.ID: f}}
	_, err := set.ReadUnsafeAppendBatchWithWindow(ptrs, nil, nil)
	if !errors.Is(err, errLow) {
		t.Fatalf("got error %v want lowest-index error %v", err, errLow)
	}
}

func TestReadUnsafeAppendBatchParallelPread_CoalescedGroupedErrorPreservesCallerOrder(t *testing.T) {
	dir := t.TempDir()
	var nextRID uint64 = 1

	f, tr, ptrs, _, clean := createTestUnmappedFile(t, dir, 0, 9, true, func(w *Writer) ([]page.ValuePtr, [][]byte) {
		var allPtrs []page.ValuePtr
		var allVals [][]byte
		recs := make([]Record, 2)
		for i := range recs {
			v := bytes.Repeat([]byte{byte('g' + i)}, 1024)
			recs[i] = Record{RID: nextRID, Value: v}
			nextRID++
			allVals = append(allVals, v)
		}
		gp, err := w.AppendFrame(0, nil, recs)
		if err != nil {
			t.Fatalf("AppendFrame: %v", err)
		}
		allPtrs = append(allPtrs, gp...)
		for i := 0; i < 4; i++ {
			v := bytes.Repeat([]byte{byte('s' + i)}, 1024)
			p, err := w.Append(0, nil, nextRID, v)
			if err != nil {
				t.Fatalf("Append: %v", err)
			}
			nextRID++
			allPtrs = append(allPtrs, p)
			allVals = append(allVals, v)
		}
		return allPtrs, allVals
	})
	defer clean()

	// Index 0 is a valid grouped pointer; index 4 points to the SAME grouped
	// record with an invalid sub-index (triggers ErrCorrupt when coalesced with
	// index 0). Index 1 is an independent singleton that fails with errIdx1.
	// Caller order must return errIdx1 (index 1), not ErrCorrupt (index 4).
	badGrouped := ptrs[0]
	badGrouped.Length = page.ValuePtrMarkGrouped(page.ValuePtrRecordLength(ptrs[0]), 9)
	batch := []page.ValuePtr{ptrs[0], ptrs[2], ptrs[3], ptrs[4], badGrouped, ptrs[5]}

	errIdx1 := errors.New("independent read failure at caller index 1")
	tr.failAtOffset = map[int64]error{
		int64(ptrs[2].Offset - valueLogRecordCRCPrefixBytes): errIdx1,
	}

	set := &Set{Files: map[uint32]*File{f.ID: f}}
	_, err := set.ReadUnsafeAppendBatchWithWindow(batch, nil, nil)
	if !errors.Is(err, errIdx1) {
		t.Fatalf("got error %v want caller-order index 1 error %v", err, errIdx1)
	}
}

func TestReadUnsafeAppendBatchParallelPread_PreservesTransientEarlierSingletonError(t *testing.T) {
	dir := t.TempDir()
	var nextRID uint64 = 1

	f, tr, ptrs, _, clean := createTestUnmappedFile(t, dir, 0, 10, false, func(w *Writer) ([]page.ValuePtr, [][]byte) {
		var allPtrs []page.ValuePtr
		var allVals [][]byte
		for i := 0; i < 6; i++ {
			v := bytes.Repeat([]byte{byte('t' + i)}, 1024)
			p, err := w.Append(0, nil, nextRID, v)
			if err != nil {
				t.Fatalf("Append: %v", err)
			}
			nextRID++
			allPtrs = append(allPtrs, p)
			allVals = append(allVals, v)
		}
		return allPtrs, allVals
	})
	defer clean()

	errEarlyOnce := errors.New("transient singleton error at index 1")
	errLatePersist := errors.New("persistent singleton error at index 4")
	earlyOff := int64(ptrs[1].Offset - valueLogRecordCRCPrefixBytes)
	tr.failOnceOffset = map[int64]error{
		earlyOff: errEarlyOnce,
	}
	// A hinted singleton ReadAppend attempts a speculative full-record ReadAt
	// and falls back to a header ReadAt on error, so fail both attempts within
	// the initial parallel task while letting any hypothetical retry succeed.
	tr.failFirstNOff = map[int64]int{
		earlyOff: 2,
	}
	tr.failAtOffset = map[int64]error{
		int64(ptrs[4].Offset - valueLogRecordCRCPrefixBytes): errLatePersist,
	}

	set := &Set{Files: map[uint32]*File{f.ID: f}}
	_, err := set.ReadUnsafeAppendBatchWithWindow(ptrs, nil, nil)
	if !errors.Is(err, errEarlyOnce) {
		t.Fatalf("got error %v want transient earlier singleton error %v", err, errEarlyOnce)
	}
}

func TestReadUnsafeAppendBatchParallelPread_AliasedDstFallsBackSafely(t *testing.T) {
	dir := t.TempDir()
	var nextRID uint64 = 1

	f, tr, ptrs, vals, clean := createTestUnmappedFile(t, dir, 0, 4, false, func(w *Writer) ([]page.ValuePtr, [][]byte) {
		var allPtrs []page.ValuePtr
		var allVals [][]byte
		for i := 0; i < 8; i++ {
			v := bytes.Repeat([]byte{byte('A' + i)}, 512)
			p, err := w.Append(0, nil, nextRID, v)
			if err != nil {
				t.Fatalf("Append: %v", err)
			}
			nextRID++
			allPtrs = append(allPtrs, p)
			allVals = append(allVals, v)
		}
		return allPtrs, allVals
	})
	defer clean()

	tr.delay = 2 * time.Millisecond
	set := &Set{Files: map[uint32]*File{f.ID: f}}

	// Deliberately alias dst[0] and dst[1] to the same backing slice.
	shared := make([]byte, 0, 1024)
	dst := make([][]byte, len(ptrs))
	dst[0] = shared
	dst[1] = shared

	if dstSlicesDisjoint(dst) {
		t.Fatalf("dstSlicesDisjoint unexpectedly returned true for aliased dst[0]/dst[1]")
	}

	got, err := set.ReadUnsafeAppendBatchWithWindow(ptrs, dst, nil)
	if err != nil {
		t.Fatalf("aliased dst fallback failed: %v", err)
	}
	if tr.maxInFlight.Load() != 1 {
		t.Fatalf("expected serial fallback (maxInFlight=1) for aliased dst, got %d", tr.maxInFlight.Load())
	}
	// Non-aliased slots 2..7 must match; slot 1 (written after slot 0 on shared
	// backing) must match vals[1].
	if !bytes.Equal(got[1], vals[1]) {
		t.Fatalf("slot 1 mismatch")
	}
	for i := 2; i < len(vals); i++ {
		if !bytes.Equal(got[i], vals[i]) {
			t.Fatalf("slot %d mismatch", i)
		}
	}
}

func TestReadUnsafeAppendBatchParallelPread_ConcurrentRaceSafety(t *testing.T) {
	dir := t.TempDir()
	var nextRID uint64 = 1

	f, _, ptrs, vals, clean := createTestUnmappedFile(t, dir, 0, 5, true, func(w *Writer) ([]page.ValuePtr, [][]byte) {
		var allPtrs []page.ValuePtr
		var allVals [][]byte
		for g := 0; g < 12; g++ {
			recs := make([]Record, 2)
			for s := 0; s < 2; s++ {
				v := bytes.Repeat([]byte(fmt.Sprintf("race-%02d-%02d-", g, s)), 95)
				recs[s] = Record{RID: nextRID, Value: v}
				allVals = append(allVals, v)
				nextRID++
			}
			gp, err := w.AppendFrame(0, nil, recs)
			if err != nil {
				t.Fatalf("AppendFrame: %v", err)
			}
			allPtrs = append(allPtrs, gp...)
		}
		return allPtrs, allVals
	})
	defer clean()

	set := &Set{Files: map[uint32]*File{f.ID: f}}
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			arena := make([]byte, len(ptrs)*2048)
			dst := make([][]byte, len(ptrs))
			for iter := 0; iter < 5; iter++ {
				for i := range dst {
					dst[i] = arena[i*2048 : i*2048 : (i+1)*2048]
				}
				got, err := set.ReadUnsafeAppendBatchWithWindow(ptrs, dst, nil)
				if err != nil {
					t.Errorf("ReadUnsafeAppendBatchWithWindow: %v", err)
					return
				}
				for i := range vals {
					if !bytes.Equal(got[i], vals[i]) {
						t.Errorf("slot %d mismatch", i)
						return
					}
				}
			}
		}()
	}
	wg.Wait()
}

func TestReadUnsafeAppendBatchParallelPread_GroupedCallerOrderSubIndexReordering(t *testing.T) {
	dir := t.TempDir()
	var nextRID uint64 = 1

	// Write 1 grouped frame (K=2) + 4 singleton records so parallel pread activates.
	f, tr, ptrs, _, clean := createTestUnmappedFile(t, dir, 0, 11, true, func(w *Writer) ([]page.ValuePtr, [][]byte) {
		var allPtrs []page.ValuePtr
		var allVals [][]byte
		recs := []Record{
			{RID: nextRID, Value: bytes.Repeat([]byte("g0"), 512)},
			{RID: nextRID + 1, Value: bytes.Repeat([]byte("g1"), 512)},
		}
		nextRID += 2
		gp, err := w.AppendFrame(0, nil, recs)
		if err != nil {
			t.Fatalf("AppendFrame: %v", err)
		}
		allPtrs = append(allPtrs, gp...)
		allVals = append(allVals, recs[0].Value, recs[1].Value)
		for i := 0; i < 4; i++ {
			v := bytes.Repeat([]byte{byte('s' + i)}, 512)
			p, err := w.Append(0, nil, nextRID, v)
			if err != nil {
				t.Fatalf("Append: %v", err)
			}
			nextRID++
			allPtrs = append(allPtrs, p)
			allVals = append(allVals, v)
		}
		return allPtrs, allVals
	})
	defer clean()

	// Caller order:
	//   idx 0: grouped record with INVALID sub-index 3 (should return ErrCorrupt)
	//   idx 1: failing singleton (errSingleton)
	//   idx 2,3: valid singletons
	//   idx 4: valid sub-index 0 of the same grouped record as idx 0
	//   idx 5: valid singleton
	badGrouped := ptrs[0]
	badGrouped.Length = page.ValuePtrMarkGrouped(page.ValuePtrRecordLength(ptrs[0]), 3)
	errSingleton := errors.New("singleton error at caller index 1")
	tr.failAtOffset = map[int64]error{
		int64(ptrs[2].Offset - valueLogRecordCRCPrefixBytes): errSingleton,
	}

	batch := []page.ValuePtr{badGrouped, ptrs[2], ptrs[3], ptrs[4], ptrs[0], ptrs[5]}
	set := &Set{Files: map[uint32]*File{f.ID: f}}
	_, err := set.ReadUnsafeAppendBatchWithWindow(batch, nil, nil)
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("got err=%v want ErrCorrupt from caller index 0 (not singleton error %v)", err, errSingleton)
	}
}

func TestReadUnsafeAppendBatchParallelPread_TransientGroupedErrorBeforeLaterSingleton(t *testing.T) {
	dir := t.TempDir()
	var nextRID uint64 = 1

	f, tr, ptrs, _, clean := createTestUnmappedFile(t, dir, 0, 12, true, func(w *Writer) ([]page.ValuePtr, [][]byte) {
		var allPtrs []page.ValuePtr
		var allVals [][]byte
		recs := []Record{
			{RID: nextRID, Value: bytes.Repeat([]byte("t0"), 512)},
			{RID: nextRID + 1, Value: bytes.Repeat([]byte("t1"), 512)},
		}
		nextRID += 2
		gp, err := w.AppendFrame(0, nil, recs)
		if err != nil {
			t.Fatalf("AppendFrame: %v", err)
		}
		allPtrs = append(allPtrs, gp...)
		allVals = append(allVals, recs[0].Value, recs[1].Value)
		for i := 0; i < 4; i++ {
			v := bytes.Repeat([]byte{byte('u' + i)}, 512)
			p, err := w.Append(0, nil, nextRID, v)
			if err != nil {
				t.Fatalf("Append: %v", err)
			}
			nextRID++
			allPtrs = append(allPtrs, p)
			allVals = append(allVals, v)
		}
		return allPtrs, allVals
	})
	defer clean()

	errGroupedOnce := errors.New("transient grouped frame error at caller index 0")
	errSingletonLate := errors.New("persistent singleton error at caller index 2")
	groupedOff := int64(ptrs[0].Offset - valueLogRecordCRCPrefixBytes)
	tr.failOnceOffset = map[int64]error{
		groupedOff: errGroupedOnce,
	}
	// readUnsafeAppendGroupedRecordBatchSinglePread returns error directly on
	// ReadAt failure, or falls through to readAtAppendGroupedRecordBatch; fail
	// the initial parallel task attempt while letting per-pointer replay succeed.
	tr.failFirstNOff = map[int64]int{
		groupedOff: 2,
	}
	tr.failAtOffset = map[int64]error{
		int64(ptrs[3].Offset - valueLogRecordCRCPrefixBytes): errSingletonLate,
	}

	// idx 0 & idx 4 share the grouped frame (minOrigIdx=0); idx 2 is a persistent singleton failure.
	batch := []page.ValuePtr{ptrs[0], ptrs[2], ptrs[3], ptrs[4], ptrs[1], ptrs[5]}
	set := &Set{Files: map[uint32]*File{f.ID: f}}
	_, err := set.ReadUnsafeAppendBatchWithWindow(batch, nil, nil)
	if !errors.Is(err, errGroupedOnce) {
		t.Fatalf("got err=%v want transient grouped error %v (not later singleton %v)", err, errGroupedOnce, errSingletonLate)
	}
}

func TestReadUnsafeAppendBatchParallelPread_OversizedHintFallsBackToSerial(t *testing.T) {
	dir := t.TempDir()
	var nextRID uint64 = 1

	f, tr, ptrs, vals, clean := createTestUnmappedFile(t, dir, 0, 13, false, func(w *Writer) ([]page.ValuePtr, [][]byte) {
		var allPtrs []page.ValuePtr
		var allVals [][]byte
		for i := 0; i < 6; i++ {
			sz := 512
			if i == 3 {
				sz = parallelPreadMaxTaskHintBytes + 4096
			}
			v := bytes.Repeat([]byte{byte('L' + i)}, sz)
			p, err := w.Append(0, nil, nextRID, v)
			if err != nil {
				t.Fatalf("Append: %v", err)
			}
			nextRID++
			allPtrs = append(allPtrs, p)
			allVals = append(allVals, v)
		}
		return allPtrs, allVals
	})
	defer clean()

	tr.delay = 2 * time.Millisecond
	set := &Set{Files: map[uint32]*File{f.ID: f}}
	got, err := set.ReadUnsafeAppendBatchWithWindow(ptrs, nil, nil)
	if err != nil {
		t.Fatalf("ReadUnsafeAppendBatchWithWindow: %v", err)
	}
	if tr.maxInFlight.Load() != 1 {
		t.Fatalf("expected serial fallback (maxInFlight=1) for oversized hint, got %d", tr.maxInFlight.Load())
	}
	for i := range vals {
		if !bytes.Equal(got[i], vals[i]) {
			t.Fatalf("slot %d mismatch", i)
		}
	}
}

func TestReadUnsafeAppendBatchBounded_CapsDecodedBytesOnCompressedGroupedFrames(t *testing.T) {
	dir := t.TempDir()
	var nextRID uint64 = 1

	// Write 8 distinct highly compressible 512 KiB grouped frames (each stored
	// hint is tiny < 8 KiB, but decoded payload is 512 KiB).
	f, _, ptrs, vals, clean := createTestUnmappedFile(t, dir, 0, 14, true, func(w *Writer) ([]page.ValuePtr, [][]byte) {
		var allPtrs []page.ValuePtr
		var allVals [][]byte
		for g := 0; g < 8; g++ {
			v := bytes.Repeat([]byte{byte('A' + g)}, 512<<10)
			gp, err := w.AppendFrame(0, nil, []Record{{RID: nextRID, Value: v}})
			if err != nil {
				t.Fatalf("AppendFrame %d: %v", g, err)
			}
			nextRID++
			allPtrs = append(allPtrs, gp...)
			allVals = append(allVals, v)
		}
		return allPtrs, allVals
	})
	defer clean()

	set := &Set{Files: map[uint32]*File{f.ID: f}}
	got, err := set.ReadUnsafeAppendBatchBounded(ptrs, nil, 1<<20)
	if err != nil {
		t.Fatalf("ReadUnsafeAppendBatchBounded: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d entries, want 2 (1 MiB budget / 512 KiB decoded)", len(got))
	}
	for i := range got {
		if !bytes.Equal(got[i], vals[i]) {
			t.Fatalf("slot %d mismatch", i)
		}
	}
}

func TestReadUnsafeAppendBatchBounded_TruncatesWithinCoalescedGroupedRun(t *testing.T) {
	dir := t.TempDir()
	var nextRID uint64 = 1

	// 1 small singleton followed by 1 grouped frame containing 8 x 512 KiB
	// compressible records (serial path since only 2 distinct frames).
	f, _, ptrs, vals, clean := createTestUnmappedFile(t, dir, 0, 15, true, func(w *Writer) ([]page.ValuePtr, [][]byte) {
		var allPtrs []page.ValuePtr
		var allVals [][]byte
		small := bytes.Repeat([]byte("z"), 1024)
		sp, err := w.Append(0, nil, nextRID, small)
		if err != nil {
			t.Fatalf("Append: %v", err)
		}
		nextRID++
		allPtrs = append(allPtrs, sp)
		allVals = append(allVals, small)

		recs := make([]Record, 8)
		for i := range recs {
			v := bytes.Repeat([]byte{byte('a' + i)}, 512<<10)
			recs[i] = Record{RID: nextRID, Value: v}
			allVals = append(allVals, v)
			nextRID++
		}
		gp, err := w.AppendFrame(0, nil, recs)
		if err != nil {
			t.Fatalf("AppendFrame: %v", err)
		}
		allPtrs = append(allPtrs, gp...)
		return allPtrs, allVals
	})
	defer clean()

	set := &Set{Files: map[uint32]*File{f.ID: f}}
	got, err := set.ReadUnsafeAppendBatchBounded(ptrs, nil, 1<<20)
	if err != nil {
		t.Fatalf("ReadUnsafeAppendBatchBounded: %v", err)
	}
	// Entry 0 (1 KiB) + Entry 1 (512 KiB) = 513 KiB; Entry 2 (512 KiB) would
	// push total to 1025 KiB > 1 MiB, so it must truncate at 2 entries.
	if len(got) != 2 {
		t.Fatalf("got %d entries, want 2 (<= 1 MiB budget)", len(got))
	}
	for i := range got {
		if !bytes.Equal(got[i], vals[i]) {
			t.Fatalf("slot %d mismatch", i)
		}
	}
}

func TestReadUnsafeAppendBatchBounded_BudgetExhaustedBeforeSpeculativeError(t *testing.T) {
	dir := t.TempDir()
	var nextRID uint64 = 1

	// 6 distinct 512 KiB compressed grouped frames; entry 2 fails persistently.
	// Entries 0 and 1 fill the 1 MiB budget (2 x 512 KiB = 1 MiB), so the
	// bounded reader must return entries 0..1 without surfacing entry 2's error.
	f, tr, ptrs, vals, clean := createTestUnmappedFile(t, dir, 0, 16, true, func(w *Writer) ([]page.ValuePtr, [][]byte) {
		var allPtrs []page.ValuePtr
		var allVals [][]byte
		for g := 0; g < 6; g++ {
			v := bytes.Repeat([]byte{byte('A' + g)}, 512<<10)
			gp, err := w.AppendFrame(0, nil, []Record{{RID: nextRID, Value: v}})
			if err != nil {
				t.Fatalf("AppendFrame %d: %v", g, err)
			}
			nextRID++
			allPtrs = append(allPtrs, gp...)
			allVals = append(allVals, v)
		}
		return allPtrs, allVals
	})
	defer clean()

	tr.failAtOffset = map[int64]error{
		int64(ptrs[2].Offset - valueLogRecordCRCPrefixBytes): errors.New("speculative error at index 2"),
	}

	set := &Set{Files: map[uint32]*File{f.ID: f}}
	got, err := set.ReadUnsafeAppendBatchBounded(ptrs, nil, 1<<20)
	if err != nil {
		t.Fatalf("expected budgeted prefix [0..1] without speculative index-2 error, got err=%v", err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d entries, want 2", len(got))
	}
	for i := range got {
		if !bytes.Equal(got[i], vals[i]) {
			t.Fatalf("slot %d mismatch", i)
		}
	}
}

func TestReadUnsafeAppendBatchBounded_PrioritizesCallerPrefixOnDescendingOffsets(t *testing.T) {
	dir := t.TempDir()
	var nextRID uint64 = 1

	// 24 distinct 64 KiB compressed frames passed in descending offset order.
	// With a 1 MiB budget, workers must prioritize caller indices 0..15 and
	// return a 16-entry contiguous prefix without reading all 24 frames.
	f, tr, ptrs, vals, clean := createTestUnmappedFile(t, dir, 0, 17, true, func(w *Writer) ([]page.ValuePtr, [][]byte) {
		var allPtrs []page.ValuePtr
		var allVals [][]byte
		for g := 0; g < 24; g++ {
			v := bytes.Repeat([]byte{byte('a' + (g % 26))}, 64<<10)
			gp, err := w.AppendFrame(0, nil, []Record{{RID: nextRID, Value: v}})
			if err != nil {
				t.Fatalf("AppendFrame %d: %v", g, err)
			}
			nextRID++
			allPtrs = append(allPtrs, gp...)
			allVals = append(allVals, v)
		}
		return allPtrs, allVals
	})
	defer clean()

	// Reverse ptrs/vals so caller order is strictly descending file offset.
	revPtrs := make([]page.ValuePtr, len(ptrs))
	revVals := make([][]byte, len(vals))
	for i := range ptrs {
		revPtrs[i] = ptrs[len(ptrs)-1-i]
		revVals[i] = vals[len(vals)-1-i]
	}

	set := &Set{Files: map[uint32]*File{f.ID: f}}
	got, err := set.ReadUnsafeAppendBatchBounded(revPtrs, nil, 1<<20)
	if err != nil {
		t.Fatalf("ReadUnsafeAppendBatchBounded: %v", err)
	}
	if len(got) != 16 {
		t.Fatalf("got %d entries, want 16 (1 MiB / 64 KiB caller prefix)", len(got))
	}
	for i := range got {
		if !bytes.Equal(got[i], revVals[i]) {
			t.Fatalf("slot %d mismatch", i)
		}
	}
	// Each frame takes <= 2 ReadAt calls; verify we did not read the full 24-frame tail.
	if reads := tr.readCount.Load(); reads > 40 {
		t.Fatalf("too many ReadAt calls (%d) on descending-offset bounded batch; expected caller-prefix prioritization", reads)
	}
}

func TestReadUnsafeAppendBatchBounded_GroupedSuffixErrorBeyondBudgetIgnored(t *testing.T) {
	dir := t.TempDir()
	var nextRID uint64 = 1

	// 1 KiB singleton + 1 grouped frame with two valid 512 KiB values; pass a
	// 4th pointer with an invalid sub-index into the same frame. Under a 1 MiB
	// budget, entries 0..1 (513 KiB) fit and entry 2 (512 KiB) exceeds 1 MiB,
	// so the bounded reader must return [0..1] without failing on entry 3's
	// invalid sub-index.
	f, _, ptrs, vals, clean := createTestUnmappedFile(t, dir, 0, 18, true, func(w *Writer) ([]page.ValuePtr, [][]byte) {
		var allPtrs []page.ValuePtr
		var allVals [][]byte
		small := bytes.Repeat([]byte("z"), 1024)
		sp, err := w.Append(0, nil, nextRID, small)
		if err != nil {
			t.Fatalf("Append: %v", err)
		}
		nextRID++
		allPtrs = append(allPtrs, sp)
		allVals = append(allVals, small)

		recs := []Record{
			{RID: nextRID, Value: bytes.Repeat([]byte("a"), 512<<10)},
			{RID: nextRID + 1, Value: bytes.Repeat([]byte("b"), 512<<10)},
		}
		nextRID += 2
		gp, err := w.AppendFrame(0, nil, recs)
		if err != nil {
			t.Fatalf("AppendFrame: %v", err)
		}
		allPtrs = append(allPtrs, gp...)
		allVals = append(allVals, recs[0].Value, recs[1].Value)
		return allPtrs, allVals
	})
	defer clean()

	badSuffix := ptrs[1]
	badSuffix.Length = page.ValuePtrMarkGrouped(page.ValuePtrRecordLength(ptrs[1]), 5)
	batch := []page.ValuePtr{ptrs[0], ptrs[1], ptrs[2], badSuffix}

	set := &Set{Files: map[uint32]*File{f.ID: f}}
	got, err := set.ReadUnsafeAppendBatchBounded(batch, nil, 1<<20)
	if err != nil {
		t.Fatalf("expected valid 2-entry prefix without failing on out-of-budget suffix sub-index, got err=%v", err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d entries, want 2", len(got))
	}
	for i := range got {
		if !bytes.Equal(got[i], vals[i]) {
			t.Fatalf("slot %d mismatch", i)
		}
	}
}
