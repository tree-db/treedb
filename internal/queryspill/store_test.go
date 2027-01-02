package queryspill

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func TestQuerySpillStore_LRUFDCap_BudgetAccounting_AndCleanup(t *testing.T) {
	ctx := context.Background()

	const (
		numParts = 256
		maxOpen  = 16
		rounds   = 3
		maxMem   = 2 << 20
	)
	var (
		curMem, peakMem atomic.Int64
		hookDir         string
		customErr       = errors.New("custom mem limit")
	)
	store := NewWithMaxOpen(
		numParts,
		maxOpen,
		maxMem,
		&curMem,
		&peakMem,
		"",
		WithErrMemoryLimit(customErr),
		WithTempDirPrefix("treedb-queryspill-test-*"),
		WithOnSpillDir(func(dir string) {
			hookDir = dir
		}),
	)
	defer store.Close()

	expected := make([][][]byte, numParts)
	var wantTotalBytes int64
	var wantTotalChunks int64
	wantMaxChunk := make([]int64, numParts)

	for r := 0; r < rounds; r++ {
		for p := 0; p < numParts; p++ {
			payload := []byte(fmt.Sprintf("part=%04d|round=%d|pad=%s", p, r, strings.Repeat("x", (p%23)+1)))
			if err := store.AppendChunk(p, payload, r+1); err != nil {
				t.Fatalf("AppendChunk(part=%d, round=%d): %v", p, r, err)
			}
			expected[p] = append(expected[p], payload)
			wantTotalBytes += int64(len(payload))
			wantTotalChunks++
			if int64(len(payload)) > wantMaxChunk[p] {
				wantMaxChunk[p] = int64(len(payload))
			}
			if openNow := store.OpenWriterCount(); openNow > maxOpen {
				t.Fatalf("OpenWriterCount=%d exceeds cap %d", openNow, maxOpen)
			}
		}
		if r == 1 {
			if err := store.DropWriterBuffers(); err != nil {
				t.Fatalf("DropWriterBuffers: %v", err)
			}
			if got := curMem.Load(); got != 0 {
				t.Fatalf("curMem after DropWriterBuffers=%d want 0", got)
			}
		}
	}

	if hookDir == "" || hookDir != store.Dir() {
		t.Fatalf("OnSpillDir=%q store.Dir()=%q", hookDir, store.Dir())
	}
	if peakOpen := store.PeakOpenWriterCount(); peakOpen == 0 || peakOpen > maxOpen {
		t.Fatalf("PeakOpenWriterCount=%d want in [1, %d]", peakOpen, maxOpen)
	}
	if got := store.SpilledBytes(); got != wantTotalBytes {
		t.Fatalf("SpilledBytes=%d want %d", got, wantTotalBytes)
	}
	if got := store.SpilledChunks(); got != wantTotalChunks {
		t.Fatalf("SpilledChunks=%d want %d", got, wantTotalChunks)
	}
	if err := store.SealForRead(); err != nil {
		t.Fatalf("SealForRead: %v", err)
	}
	if got := store.OpenWriterCount(); got != 0 {
		t.Fatalf("OpenWriterCount after SealForRead=%d want 0", got)
	}
	if got := curMem.Load(); got != 0 {
		t.Fatalf("curMem after SealForRead=%d want 0", got)
	}
	if got := peakMem.Load(); got > maxMem {
		t.Fatalf("peakMem=%d exceeds maxMem=%d", got, maxMem)
	}

	var scratch []byte
	for p := 0; p < numParts; p++ {
		if !store.HasSpilled(p) {
			t.Fatalf("part %d expected HasSpilled=true", p)
		}
		if got := store.PartitionRecCount(p); got != 6 {
			t.Fatalf("part %d recs=%d want 6", p, got)
		}
		if got := store.PartitionMaxChunkBytes(p); got != wantMaxChunk[p] {
			t.Fatalf("part %d maxChunkBytes=%d want %d", p, got, wantMaxChunk[p])
		}
		var gotChunks [][]byte
		if err := store.ForEachChunk(ctx, p, &scratch, func(chunk []byte, _ int) error {
			gotChunks = append(gotChunks, append([]byte(nil), chunk...))
			return nil
		}); err != nil {
			t.Fatalf("ForEachChunk(part=%d): %v", p, err)
		}
		if len(gotChunks) != len(expected[p]) {
			t.Fatalf("part %d chunk count=%d want %d", p, len(gotChunks), len(expected[p]))
		}
		for i := range expected[p] {
			if !bytes.Equal(gotChunks[i], expected[p][i]) {
				t.Fatalf("part %d chunk %d mismatch", p, i)
			}
		}
	}
	if got := curMem.Load(); got != 0 {
		t.Fatalf("curMem after reads=%d want 0", got)
	}

	// Verify ReleasePartition unlinks backing file and resets metadata.
	part0Path := filepath.Join(hookDir, "part_0000.bin")
	if _, err := os.Stat(part0Path); err != nil {
		t.Fatalf("expected part0 file before ReleasePartition: %v", err)
	}
	store.ReleasePartition(0)
	if _, err := os.Stat(part0Path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected part0 removed after ReleasePartition, got err=%v", err)
	}
	if store.HasSpilled(0) || store.PartitionRecCount(0) != 0 || store.PartitionDiskBytes(0) != 0 || store.PartitionMaxChunkBytes(0) != 0 {
		t.Fatalf("expected part0 metadata cleared after ReleasePartition")
	}

	// Verify Close removes the entire temp directory.
	store.Close()
	if _, err := os.Stat(hookDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected spill dir removed after Close, got err=%v", err)
	}
	if err := store.AppendChunk(1, []byte("after-close"), 1); err == nil {
		t.Fatalf("expected error on AppendChunk after Close")
	}
}

func TestQuerySpillStore_ConcurrentWritersAndBoundaries(t *testing.T) {
	ctx := context.Background()
	var curMem, peakMem atomic.Int64
	store := NewWithMaxOpen(24, 4, 512<<10, &curMem, &peakMem, "")
	defer store.Close()

	if err := store.AppendChunk(-1, []byte("x"), 1); err == nil {
		t.Fatalf("expected error for negative partIdx")
	}
	if err := store.AppendChunk(24, []byte("x"), 1); err == nil {
		t.Fatalf("expected error for out-of-range partIdx")
	}
	if err := store.ForEachChunk(ctx, 24, nil, nil); err == nil {
		t.Fatalf("expected error for out-of-range ForEachChunk partIdx")
	}

	const (
		workers = 8
		perW    = 64
	)
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perW; i++ {
				part := (id*7 + i) % 24
				if err := store.AppendChunk(part, []byte(fmt.Sprintf("w=%d,i=%d", id, i)), 1); err != nil {
					errCh <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent AppendChunk failed: %v", err)
	}
	if err := store.SealForRead(); err != nil {
		t.Fatalf("SealForRead: %v", err)
	}
	if got := store.PeakOpenWriterCount(); got == 0 || got > 4 {
		t.Fatalf("PeakOpenWriterCount=%d want in [1,4]", got)
	}
	var total int64
	var scratch []byte
	for p := 0; p < 24; p++ {
		total += store.PartitionRecCount(p)
		if err := store.ForEachChunk(ctx, p, &scratch, func([]byte, int) error {
			return nil
		}); err != nil {
			t.Fatalf("ForEachChunk(%d): %v", p, err)
		}
	}
	if total != workers*perW {
		t.Fatalf("total recs=%d want %d", total, workers*perW)
	}
	if got := curMem.Load(); got != 0 {
		t.Fatalf("curMem=%d want 0", got)
	}

	// Verify context cancellation surfaces from ForEachChunk.
	cCtx, cancel := context.WithCancel(ctx)
	cancel()
	if err := store.ForEachChunk(cCtx, 0, &scratch, func([]byte, int) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestQuerySpillStore_TryReserveAtomicMem(t *testing.T) {
	var cur, peak atomic.Int64
	if !TryReserveAtomicMem(&cur, &peak, 0, 10) {
		t.Fatalf("expected 0-delta reserve to succeed")
	}
	if !TryReserveAtomicMem(&cur, &peak, 6, 10) {
		t.Fatalf("expected 6/10 reserve to succeed")
	}
	if TryReserveAtomicMem(&cur, &peak, 5, 10) {
		t.Fatalf("expected 11/10 reserve to fail")
	}
	if cur.Load() != 6 || peak.Load() != 6 {
		t.Fatalf("cur=%d peak=%d want 6/6", cur.Load(), peak.Load())
	}
	if !TryReserveAtomicMem(&cur, &peak, 4, 10) {
		t.Fatalf("expected 10/10 reserve to succeed")
	}
	if cur.Load() != 10 || peak.Load() != 10 {
		t.Fatalf("cur=%d peak=%d want 10/10", cur.Load(), peak.Load())
	}
	if !TryReserveAtomicMem(&cur, &peak, 25, 0) {
		t.Fatalf("expected unlimited reserve to succeed")
	}
	if cur.Load() != 35 || peak.Load() != 35 {
		t.Fatalf("cur=%d peak=%d want 35/35", cur.Load(), peak.Load())
	}
	if !TryReserveAtomicMem(nil, nil, 100, 10) {
		t.Fatalf("expected nil curMem reserve to be a no-op success")
	}
	cur.Store(5)
	peak.Store(5)
	if TryReserveAtomicMem(&cur, &peak, 1<<62-1+1<<62, 10) {
		t.Fatalf("expected MaxInt64 overflow reserve to fail")
	}
	if cur.Load() != 5 || peak.Load() != 5 {
		t.Fatalf("cur=%d peak=%d changed on overflow attempt", cur.Load(), peak.Load())
	}
}

func TestQuerySpillStore_TruncatedAndReadBudgetExceeded(t *testing.T) {
	ctx := context.Background()
	var cur, peak atomic.Int64
	customErr := errors.New("budget hit")
	store := New(2, 1024, &cur, &peak, "", WithErrMemoryLimit(customErr))
	defer store.Close()

	payload := bytes.Repeat([]byte("a"), 200)
	if err := store.AppendChunk(0, payload, 1); err != nil {
		t.Fatalf("AppendChunk: %v", err)
	}
	if err := store.SealForRead(); err != nil {
		t.Fatalf("SealForRead: %v", err)
	}

	// Simulate nearly exhausted budget so transient read scratch reservation fails.
	cur.Store(900)
	var scratch []byte
	if err := store.ForEachChunk(ctx, 0, &scratch, func([]byte, int) error { return nil }); !errors.Is(err, customErr) {
		t.Fatalf("expected customErr when read budget exhausted, got %v", err)
	}
	cur.Store(0)

	// Truncate the backing file and verify ForEachChunk reports unexpected EOF.
	partPath := filepath.Join(store.Dir(), "part_0000.bin")
	if err := os.Truncate(partPath, 4); err != nil {
		t.Fatalf("Truncate: %v", err)
	}
	if err := store.ForEachChunk(ctx, 0, &scratch, func([]byte, int) error { return nil }); err == nil {
		t.Fatalf("expected error reading truncated spill partition")
	}
}

func TestQuerySpillStore_HardeningAndNilSafety(t *testing.T) {
	ctx := context.Background()
	var nilStore *Store
	if nilStore.SpilledBytes() != 0 || nilStore.SpilledChunks() != 0 || nilStore.WriterBufSize() != 0 || nilStore.ReaderBufSize() != 0 ||
		nilStore.OpenWriterCount() != 0 || nilStore.PeakOpenWriterCount() != 0 || nilStore.Dir() != "" ||
		nilStore.HasSpilled(0) || nilStore.PartitionRecCount(0) != 0 || nilStore.PartitionDiskBytes(0) != 0 ||
		nilStore.PartitionMaxChunkBytes(0) != 0 {
		t.Fatalf("nil Store getters should return zero values")
	}
	if err := nilStore.DropWriterBuffers(); err != nil {
		t.Fatalf("nil DropWriterBuffers: %v", err)
	}
	if err := nilStore.SealForRead(); err != nil {
		t.Fatalf("nil SealForRead: %v", err)
	}
	if err := nilStore.ForEachChunk(ctx, 0, nil, nil); err != nil {
		t.Fatalf("nil ForEachChunk: %v", err)
	}
	if err := nilStore.AppendChunk(0, []byte("x"), 1); err == nil {
		t.Fatalf("expected error on nil AppendChunk")
	}
	nilStore.ReleasePartition(0)
	nilStore.Close()

	var cur, peak atomic.Int64
	store := New(4, 1<<20, &cur, &peak, "")
	if err := store.AppendChunk(0, nil, 1); err != nil {
		t.Fatalf("empty payload AppendChunk: %v", err)
	}
	if err := store.AppendChunk(0, []byte("x"), 0); err != nil {
		t.Fatalf("zero recs AppendChunk: %v", err)
	}
	if store.HasSpilled(0) {
		t.Fatalf("empty/zero AppendChunk should not spill")
	}
	if err := store.AppendChunk(0, []byte("hello"), 1); err != nil {
		t.Fatalf("AppendChunk: %v", err)
	}
	if err := store.SealForRead(); err != nil {
		t.Fatalf("SealForRead: %v", err)
	}
	if err := store.ForEachChunk(ctx, 0, nil, nil); err == nil {
		t.Fatalf("expected error for nil fn on spilled partition")
	}
	var got []byte
	if err := store.ForEachChunk(ctx, 0, nil, func(chunk []byte, _ int) error {
		got = append([]byte(nil), chunk...)
		return nil
	}); err != nil {
		t.Fatalf("ForEachChunk with nil scratch: %v", err)
	}
	if string(got) != "hello" {
		t.Fatalf("got %q want hello", got)
	}
	if cur.Load() != 0 {
		t.Fatalf("curMem=%d want 0", cur.Load())
	}
	store.Close()
	if store.PartitionRecCount(0) != 0 || store.PartitionDiskBytes(0) != 0 || store.PartitionMaxChunkBytes(0) != 0 {
		t.Fatalf("expected partition counters cleared after Close")
	}

	// Verify positive maxMem with nil curMem allocates an internal counter and enforces read limit.
	internalStore := New(2, 128, nil, nil, "")
	defer internalStore.Close()
	if err := internalStore.AppendChunk(0, bytes.Repeat([]byte("b"), 200), 2); err != nil {
		t.Fatalf("internalStore AppendChunk: %v", err)
	}
	if err := internalStore.SealForRead(); err != nil {
		t.Fatalf("internalStore SealForRead: %v", err)
	}
	if err := internalStore.ForEachChunk(ctx, 0, nil, func([]byte, int) error { return nil }); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded with nil curMem and oversized frame, got %v", err)
	}

	// Verify ForEachChunk rejects mismatched record counts in frame headers.
	rcStore := New(2, 1<<20, nil, nil, "")
	defer rcStore.Close()
	if err := rcStore.AppendChunk(0, []byte("abcd"), 3); err != nil {
		t.Fatalf("rcStore AppendChunk: %v", err)
	}
	if err := rcStore.SealForRead(); err != nil {
		t.Fatalf("rcStore SealForRead: %v", err)
	}
	rcPath := filepath.Join(rcStore.Dir(), "part_0000.bin")
	raw, err := os.ReadFile(rcPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	raw[4] = 2 // tamper recCount from 3 -> 2 while keeping payload length identical
	if err := os.WriteFile(rcPath, raw, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := rcStore.ForEachChunk(ctx, 0, nil, func([]byte, int) error { return nil }); err == nil {
		t.Fatalf("expected error on mismatched spill record count")
	}
}

func TestQuerySpillStore_AdaptiveLargeBudgetBufferSizingAndAccounting(t *testing.T) {
	ctx := context.Background()
	const (
		KiB = int64(1 << 10)
		MiB = int64(1 << 20)
		GiB = int64(1 << 30)
	)

	// Tight budgets (< 128 MiB) retain exact 64 KiB default sizing.
	small := New(64, 64*MiB, nil, nil, "")
	defer small.Close()
	if small.WriterBufSize() != DefaultIOBufBytes || small.ReaderBufSize() != DefaultIOBufBytes {
		t.Fatalf("small budget bufs = (%d, %d), want (%d, %d)",
			small.WriterBufSize(), small.ReaderBufSize(), DefaultIOBufBytes, DefaultIOBufBytes)
	}

	// 512 MiB with 64 open writers scales writer buf to 512 KiB and reader buf to 1 MiB.
	var cur512, peak512 atomic.Int64
	med := New(64, 512*MiB, &cur512, &peak512, "")
	defer med.Close()
	if med.WriterBufSize() != int(512*KiB) || med.ReaderBufSize() != int(1*MiB) {
		t.Fatalf("512MiB bufs = (%d, %d), want (%d, %d)",
			med.WriterBufSize(), med.ReaderBufSize(), 512*KiB, 1*MiB)
	}

	// 5.11 GiB production ClickBench budget caps both writer and reader buffers at 1 MiB.
	var curBig, peakBig atomic.Int64
	big := New(64, 5*GiB+112*MiB, &curBig, &peakBig, "")
	defer big.Close()
	if big.WriterBufSize() != MaxAdaptiveIOBufBytes || big.ReaderBufSize() != MaxAdaptiveIOBufBytes {
		t.Fatalf("5.11GiB bufs = (%d, %d), want (%d, %d)",
			big.WriterBufSize(), big.ReaderBufSize(), MaxAdaptiveIOBufBytes, MaxAdaptiveIOBufBytes)
	}
	payload := bytes.Repeat([]byte("z"), 4096)
	for p := 0; p < 4; p++ {
		if err := big.AppendChunk(p, payload, 1); err != nil {
			t.Fatalf("AppendChunk(%d): %v", p, err)
		}
	}
	if got := curBig.Load(); got != int64(4*MaxAdaptiveIOBufBytes) {
		t.Fatalf("curBig=%d want %d", got, 4*MaxAdaptiveIOBufBytes)
	}
	if err := big.DropWriterBuffers(); err != nil {
		t.Fatalf("DropWriterBuffers: %v", err)
	}
	if curBig.Load() != 0 {
		t.Fatalf("curBig after DropWriterBuffers = %d, want 0", curBig.Load())
	}
	if err := big.SealForRead(); err != nil {
		t.Fatalf("SealForRead: %v", err)
	}
	for p := 0; p < 4; p++ {
		var seen int
		if err := big.ForEachChunk(ctx, p, nil, func(chunk []byte, recs int) error {
			if recs != 1 || len(chunk) != len(payload) {
				t.Fatalf("part %d chunk mismatch: recs=%d len=%d", p, recs, len(chunk))
			}
			seen++
			return nil
		}); err != nil {
			t.Fatalf("ForEachChunk(%d): %v", p, err)
		}
		if seen != 1 {
			t.Fatalf("part %d seen=%d want 1", p, seen)
		}
	}
	if curBig.Load() != 0 {
		t.Fatalf("curBig after ForEachChunk = %d, want 0", curBig.Load())
	}
	if peakBig.Load() < int64(4*MaxAdaptiveIOBufBytes) {
		t.Fatalf("peakBig=%d want >= %d", peakBig.Load(), 4*MaxAdaptiveIOBufBytes)
	}

	// Very high maxOpenWriters at 128 MiB must stay bounded by maxMem/8 (fallback).
	many := NewWithMaxOpen(1024, 1024, 128*MiB, nil, nil, "")
	defer many.Close()
	if int64(many.WriterBufSize())*1024 > (128*MiB)/8 {
		t.Fatalf("1024 open writers buf %d exceeds maxMem/8 budget", many.WriterBufSize())
	}
}
