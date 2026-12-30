//go:build !wasm

package commitlog

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"github.com/prince776/go-dst-kit/fault"
	"github.com/prince776/go-dst-kit/fault/faults"

	"treedb.dev/internal/crypto"
)

const commitlogDSTDir = "wal"
const commitlogDSTPath = "wal/commit-000001.log"

type commitlogDSTBatch struct {
	seq     uint64
	records []Record
}

func makeCommitlogDSTBatch(seed uint64, seq uint64, rng dst.Rand) commitlogDSTBatch {
	nRec := 1 + rng.IntN(4)
	recs := make([]Record, 0, nRec)
	for i := 0; i < nRec; i++ {
		key := []byte(fmt.Sprintf("k-%d-%d-%d", seed, seq, i))
		if rng.IntN(5) == 0 {
			recs = append(recs, Record{Op: OpDelete, Key: key, Seq: seq})
			continue
		}
		valLen := 16 + rng.IntN(160)
		val := make([]byte, valLen)
		for j := range val {
			val[j] = byte((seed + seq*31 + uint64(i*17+j)) & 0xFF)
		}
		recs = append(recs, Record{Op: OpSetInline, Key: key, Value: val, Seq: seq})
	}
	return commitlogDSTBatch{seq: seq, records: recs}
}

func cloneCommitlogRecords(in []Record) []Record {
	out := make([]Record, len(in))
	for i, r := range in {
		out[i] = Record{
			Op:       r.Op,
			Key:      append([]byte(nil), r.Key...),
			Value:    append([]byte(nil), r.Value...),
			RID:      r.RID,
			Seq:      r.Seq,
			Revision: r.Revision,
		}
	}
	return out
}

func commitlogRecordsEqual(a, b []Record) error {
	if len(a) != len(b) {
		return fmt.Errorf("record count mismatch: got %d want %d", len(a), len(b))
	}
	for i := range a {
		if a[i].Op != b[i].Op {
			return fmt.Errorf("record[%d] op mismatch: got %d want %d", i, a[i].Op, b[i].Op)
		}
		if a[i].Seq != b[i].Seq {
			return fmt.Errorf("record[%d] seq mismatch: got %d want %d", i, a[i].Seq, b[i].Seq)
		}
		if !bytes.Equal(a[i].Key, b[i].Key) {
			return fmt.Errorf("record[%d] key mismatch: got %q want %q", i, a[i].Key, b[i].Key)
		}
		if !bytes.Equal(a[i].Value, b[i].Value) {
			return fmt.Errorf("record[%d] value mismatch (len got %d want %d)", i, len(a[i].Value), len(b[i].Value))
		}
	}
	return nil
}

func readAllCommitlogDSTBatches(w *dst.World, path string) ([][]Record, error) {
	r, err := NewReaderWithOptions(path, Options{World: w})
	if err != nil {
		return nil, err
	}
	defer func() { _ = r.Close() }()

	var out [][]Record
	for {
		recs, err := r.ReadBatch()
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, ErrCorrupt) {
				return out, err
			}
			return out, err
		}
		out = append(out, cloneCommitlogRecords(recs))
	}
}

func TestCommitLog_DST_PowerLossAndStrictPOSIX(t *testing.T) {
	names := []string{"host.power-loss"}
	names = append(names, faults.PowerLossEffects()...)
	names = append(names, faults.StrictPOSIX()...)
	opts := dsttest.Options{
		Seeds:  1000,
		Faults: fault.Enable(names...),
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		verifiedAcked := h.Sometimes("recovered and verified acked batches")
		var (
			mu         sync.Mutex
			intended   []commitlogDSTBatch
			ackedCount int
			bootCount  int
		)

		var host *dsttest.Host
		host = h.Host("wal", func(w *dst.World) {
			mu.Lock()
			bootCount++
			isRecovery := bootCount > 1
			mu.Unlock()

			if !isRecovery {
				if err := w.FS().MkdirAll(commitlogDSTDir, 0o700); err != nil {
					h.Mark("init mkdir error")
					return
				}
				if err := dst.SyncDir(w.FS(), "."); err != nil {
					h.Mark("init root syncdir error")
					return
				}
				wr, err := NewWriterWithOptions(commitlogDSTPath, Options{
					World:      w,
					BufferSize: 64 << 10,
				})
				if err != nil {
					h.Mark("init writer error")
					return
				}
				defer func() { _ = wr.Close() }()

				for seq := uint64(1); seq <= 8; seq++ {
					batch := makeCommitlogDSTBatch(h.Seed(), seq, w.Rand())
					mu.Lock()
					intended = append(intended, batch)
					mu.Unlock()

					if err := wr.AppendBatch(batch.records); err != nil {
						h.Mark("append error")
						return
					}
					if err := wr.Sync(); err != nil {
						h.Mark("sync error")
						return
					}
					mu.Lock()
					ackedCount++
					mu.Unlock()
					h.Mark("batch acked")
					w.Sleep(5 * time.Millisecond)
				}
				return
			}

			// Recovery phase: verify EVERY acked batch survived intact and byte-for-byte.
			mu.Lock()
			wantAcked := ackedCount
			wantIntended := append([]commitlogDSTBatch(nil), intended...)
			mu.Unlock()

			got, readErr := readAllCommitlogDSTBatches(w, commitlogDSTPath)
			if errors.Is(readErr, os.ErrNotExist) {
				if wantAcked > 0 {
					h.Failf("commitlog file vanished after %d acked batches", wantAcked)
					return
				}
				h.Mark("recovered empty (no file before first ack)")
				return
			}
			if readErr != nil && !errors.Is(readErr, io.EOF) && !errors.Is(readErr, io.ErrUnexpectedEOF) && !errors.Is(readErr, ErrCorrupt) {
				h.Failf("unexpected read error during recovery: %v", readErr)
				return
			}
			if len(got) < wantAcked {
				h.Failf("lost acked batches on power loss: recovered %d < acked %d (readErr=%v)", len(got), wantAcked, readErr)
				return
			}
			if len(got) > len(wantIntended) {
				h.Failf("recovered %d batches > intended %d", len(got), len(wantIntended))
				return
			}
			for i := 0; i < len(got); i++ {
				if err := commitlogRecordsEqual(got[i], wantIntended[i].records); err != nil {
					h.Failf("batch %d (seq=%d, acked=%v) corrupted after recovery: %v", i, wantIntended[i].seq, i < wantAcked, err)
					return
				}
			}
			if errors.Is(readErr, ErrCorrupt) || errors.Is(readErr, io.ErrUnexpectedEOF) {
				h.Mark("torn/partial un-acked tail rejected safely")
			}
			if wantAcked > 0 {
				verifiedAcked()
			}
		})

		h.Go(func(w *dst.World) {
			w.Sleep(20 * time.Millisecond)
			host.PowerOff()
			w.Sleep(10 * time.Millisecond)
			host.PowerOn()
		})
	})
}

func TestCommitLog_DST_DiskErrors(t *testing.T) {
	opts := dsttest.Options{
		Seeds:  1000,
		Faults: fault.Enable("disk.errors.*"),
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		verified := h.Sometimes("acked batches verified under disk errors")
		var (
			mu        sync.Mutex
			allAcked  []commitlogDSTBatch
			bootCount int
		)
		host := h.Host("wal", func(w *dst.World) {
			mu.Lock()
			bootCount++
			isInitial := bootCount == 1
			mu.Unlock()
			if !isInitial {
				return
			}
			if err := w.FS().MkdirAll(commitlogDSTDir, 0o700); err != nil {
				h.Mark("init mkdir error")
				return
			}
			if err := dst.SyncDir(w.FS(), "."); err != nil {
				h.Mark("init root syncdir error")
				return
			}
			wr, err := NewWriterWithOptions(commitlogDSTPath, Options{
				World:      w,
				BufferSize: 64 << 10,
			})
			if err != nil {
				h.Mark("open writer error")
				return
			}

			var acked []commitlogDSTBatch
			for seq := uint64(1); seq <= 8; seq++ {
				batch := makeCommitlogDSTBatch(h.Seed(), seq, w.Rand())
				if err := wr.AppendBatch(batch.records); err != nil {
					h.Mark("append disk error")
					break
				}
				if err := wr.Sync(); err != nil {
					h.Mark("sync disk error")
					break
				}
				acked = append(acked, batch)
			}
			if err := wr.Close(); err != nil {
				h.Mark("close disk error")
			}

			mu.Lock()
			allAcked = append([]commitlogDSTBatch(nil), acked...)
			mu.Unlock()

			if len(acked) == 0 {
				h.Mark("no acked batches due to injected disk errors")
				return
			}

			got, readErr := readAllCommitlogDSTBatches(w, commitlogDSTPath)
			// Verify any overlapping recovered prefix even if a later read hits EIO.
			prefix := len(got)
			if len(acked) < prefix {
				prefix = len(acked)
			}
			for i := 0; i < prefix; i++ {
				if err := commitlogRecordsEqual(got[i], acked[i].records); err != nil {
					h.Failf("acked batch %d mismatch under disk errors: %v", i, err)
					return
				}
			}
			if readErr != nil && !errors.Is(readErr, io.EOF) {
				if errors.Is(readErr, os.ErrNotExist) {
					h.Failf("commitlog file missing after %d acked batches: %v", len(acked), readErr)
					return
				}
				if h.FaultOn("disk.errors.read") && errors.Is(readErr, syscall.EIO) {
					h.Mark("transient read error on verify")
					return
				}
				h.Failf("unexpected read error verifying %d acked batches: %v", len(acked), readErr)
				return
			}
			if len(got) < len(acked) {
				h.Failf("recovered %d < acked %d batches under disk errors", len(got), len(acked))
				return
			}
			verified()
		})

		// After the fault phase ends (faults disabled), power-cycle the simulated
		// host so volatile unsynced state is dropped, then reopen and verify EVERY
		// acknowledged batch is present and intact — even on seeds that hit EIO.
		h.Final("verify-all-acked-after-fault-phase", func(_ *dst.World) error {
			mu.Lock()
			acked := append([]commitlogDSTBatch(nil), allAcked...)
			mu.Unlock()
			if len(acked) == 0 {
				return nil
			}
			host.PowerOff()
			host.PowerOn()
			got, readErr := readAllCommitlogDSTBatches(host.World(), commitlogDSTPath)
			if readErr != nil && !errors.Is(readErr, io.EOF) {
				return fmt.Errorf("final verify read error after %d acked batches: %w", len(acked), readErr)
			}
			if len(got) < len(acked) {
				return fmt.Errorf("final verify recovered %d < acked %d batches", len(got), len(acked))
			}
			for i := range acked {
				if err := commitlogRecordsEqual(got[i], acked[i].records); err != nil {
					return fmt.Errorf("final verify acked batch %d mismatch: %w", i, err)
				}
			}
			return nil
		})
	})
}

func TestCommitLog_DST_CorruptDetection(t *testing.T) {
	opts := dsttest.Options{
		Seeds: 500,
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		h.Host("wal", func(w *dst.World) {
			if err := w.FS().MkdirAll(commitlogDSTDir, 0o700); err != nil {
				h.Failf("mkdir: %v", err)
				return
			}
			wr, err := NewWriterWithOptions(commitlogDSTPath, Options{
				World:      w,
				BufferSize: 64 << 10,
			})
			if err != nil {
				h.Failf("open writer: %v", err)
				return
			}
			var written []commitlogDSTBatch
			for seq := uint64(1); seq <= 4; seq++ {
				batch := makeCommitlogDSTBatch(h.Seed(), seq, w.Rand())
				if err := wr.AppendBatch(batch.records); err != nil {
					h.Failf("append: %v", err)
					_ = wr.Close()
					return
				}
				if err := wr.Sync(); err != nil {
					h.Failf("sync: %v", err)
					_ = wr.Close()
					return
				}
				written = append(written, batch)
			}
			if err := wr.Close(); err != nil {
				h.Failf("close: %v", err)
				return
			}

			raw, err := dst.ReadFile(w.FS(), commitlogDSTPath)
			if err != nil || len(raw) == 0 {
				h.Failf("read segment: %v (len=%d)", err, len(raw))
				return
			}
			idx := w.Rand().IntN(len(raw))
			mask := byte(1 + w.Rand().IntN(255))
			raw[idx] ^= mask
			if err := dst.WriteFile(w.FS(), commitlogDSTPath, raw, 0o600); err != nil {
				h.Failf("write corrupted segment: %v", err)
				return
			}

			got, readErr := readAllCommitlogDSTBatches(w, commitlogDSTPath)
			if len(got) > len(written) {
				h.Failf("silent corruption produced extra batches: got %d want <= %d (byte %d/%d mask=0x%02x)", len(got), len(written), idx, len(raw), mask)
				return
			}
			for i := range got {
				if err := commitlogRecordsEqual(got[i], written[i].records); err != nil {
					h.Failf("SILENT CORRUPTION in batch %d at byte %d/%d (mask=0x%02x): %v", i, idx, len(raw), mask, err)
					return
				}
			}
			if readErr == nil || errors.Is(readErr, io.EOF) {
				// A single-byte flip anywhere in the file MUST trigger a CRC/framing error.
				if len(got) != len(written) {
					h.Failf("silent corruption altered batch count: got %d want %d (byte %d/%d mask=0x%02x)", len(got), len(written), idx, len(raw), mask)
					return
				}
				h.Failf("bit flip at byte %d/%d (mask=0x%02x) was not rejected by CRC/framing", idx, len(raw), mask)
				return
			}
			if !errors.Is(readErr, ErrCorrupt) && !errors.Is(readErr, io.ErrUnexpectedEOF) && !errors.Is(readErr, crypto.ErrMissingKeyRing) {
				h.Failf("unexpected non-corruption error at byte %d/%d (mask=0x%02x): %v", idx, len(raw), mask, readErr)
				return
			}
			h.Mark("silent corruption detected")
		})
	})
}

// Planted-bug sanity check: omitting Sync() MUST lose unsynced batches under
// host.PowerOff() on simdisk, proving the harness catches missing durability syncs.
func TestCommitLog_DST_PlantedBugMissingSync(t *testing.T) {
	opts := dsttest.Options{
		Seeds: 100,
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		caught := h.Sometimes("planted bug caught: unsynced batches lost on power loss")
		var (
			mu          sync.Mutex
			bootCount   int
			baseline    commitlogDSTBatch
			flushedOnly int
		)
		var host *dsttest.Host
		host = h.Host("wal", func(w *dst.World) {
			mu.Lock()
			bootCount++
			isRecovery := bootCount > 1
			mu.Unlock()

			if !isRecovery {
				if err := w.FS().MkdirAll(commitlogDSTDir, 0o700); err != nil {
					h.Failf("mkdir: %v", err)
					return
				}
				if err := dst.SyncDir(w.FS(), "."); err != nil {
					h.Failf("sync root: %v", err)
					return
				}
				wr, err := NewWriterWithOptions(commitlogDSTPath, Options{World: w})
				if err != nil {
					h.Failf("open writer: %v", err)
					return
				}
				// Write and Sync 1 baseline batch (must survive power loss).
				base := makeCommitlogDSTBatch(h.Seed(), 1, w.Rand())
				if err := wr.AppendBatch(base.records); err != nil {
					h.Failf("baseline append: %v", err)
					return
				}
				if err := wr.Sync(); err != nil {
					h.Failf("baseline sync: %v", err)
					return
				}
				mu.Lock()
				baseline = base
				mu.Unlock()

				// Write and Flush 5 suffix batches WITHOUT Sync (planted bug!).
				for seq := uint64(2); seq <= 6; seq++ {
					batch := makeCommitlogDSTBatch(h.Seed(), seq, w.Rand())
					if err := wr.AppendBatch(batch.records); err != nil {
						h.Failf("append: %v", err)
						return
					}
					if err := wr.Flush(); err != nil {
						h.Failf("flush: %v", err)
						return
					}
					mu.Lock()
					flushedOnly++
					mu.Unlock()
				}
				// PowerOff drops unsynced page-cache writes.
				host.PowerOff()
				return
			}

			got, readErr := readAllCommitlogDSTBatches(w, commitlogDSTPath)
			if readErr != nil && !errors.Is(readErr, io.EOF) {
				h.Failf("unexpected recovery error: %v", readErr)
				return
			}
			mu.Lock()
			base := baseline
			wantSuffix := flushedOnly
			mu.Unlock()
			if len(got) < 1 {
				h.Failf("lost synced baseline batch after power loss")
				return
			}
			if err := commitlogRecordsEqual(got[0], base.records); err != nil {
				h.Failf("baseline batch corrupted: %v", err)
				return
			}
			if errors.Is(readErr, io.EOF) && len(got) < 1+wantSuffix {
				caught()
			}
		})

		h.Go(func(w *dst.World) {
			w.Sleep(50 * time.Millisecond)
			host.PowerOn()
		})
	})
}

type failAfterHeaderDSTFile struct {
	dst.File
	writes int
	err    error
}

func (f *failAfterHeaderDSTFile) Write(p []byte) (int, error) {
	f.writes++
	if f.writes >= 2 {
		return 0, f.err
	}
	return f.File.Write(p)
}

// Regression test for PR #922 gpt-6.2-sol P2: a failed payload write after a
// successful header write in writev on a World writer must poison and truncate
// back to the last complete frame so subsequent calls cannot ack past it.
func TestCommitLog_DST_PartialWritevPoisonsAndTruncates(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 5}, func(h *dsttest.Harness) {
		h.Host("wal", func(w *dst.World) {
			if err := w.FS().MkdirAll(commitlogDSTDir, 0o700); err != nil {
				h.Failf("mkdir: %v", err)
				return
			}
			wr, err := NewWriterWithOptions(commitlogDSTPath, Options{World: w, BufferSize: 64 << 10})
			if err != nil {
				h.Failf("open writer: %v", err)
				return
			}
			b1 := makeCommitlogDSTBatch(h.Seed(), 1, w.Rand())
			if err := wr.AppendBatch(b1.records); err != nil {
				_ = wr.Close()
				h.Failf("append b1: %v", err)
				return
			}
			if err := wr.Sync(); err != nil {
				_ = wr.Close()
				h.Failf("sync b1: %v", err)
				return
			}
			goodSize := wr.size

			// Inject failure on the 2nd Write (payload after header).
			injected := errors.New("injected payload write error")
			faulty := &failAfterHeaderDSTFile{File: wr.dstFile, err: injected}
			wr.dstFile = faulty
			wr.fileSink.dstFile = faulty

			err = wr.writev([][]byte{[]byte("hdr-1234"), []byte("payload-5678")})
			if !errors.Is(err, injected) {
				_ = wr.Close()
				h.Failf("writev err = %v, want injected %v", err, injected)
				return
			}
			// Subsequent Sync must remain poisoned.
			if syncErr := wr.Sync(); !errors.Is(syncErr, injected) {
				_ = wr.Close()
				h.Failf("Sync after partial writev err = %v, want %v", syncErr, injected)
				return
			}
			// Restore real file handle so Close cleanly flushes/closes without double-failing.
			wr.dstFile = faulty.File
			wr.fileSink.dstFile = faulty.File
			_ = wr.Close()

			info, statErr := w.FS().Stat(commitlogDSTPath)
			if statErr != nil {
				h.Failf("stat: %v", statErr)
				return
			}
			if info.Size() != goodSize {
				h.Failf("file size after partial writev = %d, want truncated %d", info.Size(), goodSize)
				return
			}
			got, readErr := readAllCommitlogDSTBatches(w, commitlogDSTPath)
			if readErr != nil && !errors.Is(readErr, io.EOF) {
				h.Failf("read after partial writev: %v", readErr)
				return
			}
			if len(got) != 1 || commitlogRecordsEqual(got[0], b1.records) != nil {
				h.Failf("expected exact b1 after truncate, got %d batches", len(got))
				return
			}
			h.Mark("partial writev poisoned and truncated")
		})
	})
}

// Regression test: native stream writev failures must also poison and truncate
// back to w.size so subsequent Sync/writev calls cannot ack past a torn frame.
func TestCommitLog_NativeStreamWritevPoisonsAndTruncates(t *testing.T) {
	path := filepath.Join(t.TempDir(), "native-stream.log")
	wr, err := NewWriterWithOptions(path, Options{BufferSize: 64 << 10})
	if err != nil {
		t.Fatalf("NewWriterWithOptions: %v", err)
	}
	if wr.fixed != nil {
		_ = wr.Close()
		t.Skip("fixed-container WAL selected on this filesystem")
	}
	b1 := Record{Op: OpSetInline, Key: []byte("k1"), Value: []byte("v1"), Seq: 1}
	if err := wr.Append(b1); err != nil {
		_ = wr.Close()
		t.Fatalf("Append: %v", err)
	}
	if err := wr.Sync(); err != nil {
		_ = wr.Close()
		t.Fatalf("Sync: %v", err)
	}
	goodSize := wr.size

	// Close underlying fd to force a native writev failure while keeping wr.f non-nil.
	if err := wr.f.Close(); err != nil {
		t.Fatalf("close underlying f: %v", err)
	}
	writeErr := wr.writev([][]byte{[]byte("hdr-1234"), []byte("payload-5678")})
	if writeErr == nil {
		t.Fatalf("expected error from writev on closed fd")
	}
	if syncErr := wr.Sync(); !errors.Is(syncErr, writeErr) && syncErr == nil {
		t.Fatalf("expected Sync after failed native writev to remain poisoned")
	}
	if wr.commandErr == nil {
		t.Fatalf("expected commandErr to be set after failed native writev")
	}
	if info, statErr := os.Stat(path); statErr != nil {
		t.Fatalf("stat: %v", statErr)
	} else if info.Size() != goodSize {
		t.Fatalf("size = %d, want %d", info.Size(), goodSize)
	}
}

// Regression test for PR #922 Codex P2: large >= 64 KiB command appends take
// appendStreamCommandV2Direct -> writev -> writeFull -> dstFile on simdisk.
func TestCommitLog_DST_LargeCommandWritev(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 20}, func(h *dsttest.Harness) {
		h.Host("wal", func(w *dst.World) {
			if err := w.FS().MkdirAll(commitlogDSTDir, 0o700); err != nil {
				h.Failf("mkdir: %v", err)
				return
			}
			wr, err := NewWriterWithOptions(commitlogDSTPath, Options{
				World:      w,
				BufferSize: 128 << 10,
			})
			if err != nil {
				h.Failf("open writer: %v", err)
				return
			}
			payload, err := EncodeRawKVSingleOperationPayload(RawKVOperation{
				Op:    RawKVOpSet,
				Key:   []byte("large-key"),
				Value: bytes.Repeat([]byte("L"), (64<<10)+1024),
			})
			if err != nil {
				_ = wr.Close()
				h.Failf("encode large payload: %v", err)
				return
			}
			env := CommandEnvelope{
				Version:         CommandFrameVersionV2,
				LSN:             1,
				Kind:            CommandKindRawKVBatch,
				Scope:           CommandScopeRawKV,
				PayloadFormat:   PayloadFormatRawKVBatchV1,
				DurabilityClass: CommandDurabilityRelaxed,
				Payload:         payload,
			}
			if err := wr.AppendCommandV2(env); err != nil {
				_ = wr.Close()
				h.Failf("AppendCommand(large): %v", err)
				return
			}
			if err := wr.Sync(); err != nil {
				_ = wr.Close()
				h.Failf("Sync: %v", err)
				return
			}
			if err := wr.Close(); err != nil {
				h.Failf("Close: %v", err)
				return
			}
			r, err := NewReaderWithOptions(commitlogDSTPath, Options{World: w})
			if err != nil {
				h.Failf("open reader: %v", err)
				return
			}
			defer func() { _ = r.Close() }()
			got, err := r.ReadCommandFrameV2()
			if err != nil {
				h.Failf("ReadCommandFrameV2: %v", err)
				return
			}
			if got.LSN != env.LSN || got.Kind != env.Kind || !bytes.Equal(got.Payload, payload) {
				h.Failf("large command mismatch: got lsn=%d kind=%d len=%d", got.LSN, got.Kind, len(got.Payload))
				return
			}
			h.Mark("large command writev verified")
		})
	})
}

// Regression test for PR #922 Codex P2: DeferredCommandBufferSize > 0 must
// flush cleanly through dstFile on Flush/Sync/Close.
func TestCommitLog_DST_DeferredCommandBuffer(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 20}, func(h *dsttest.Harness) {
		h.Host("wal", func(w *dst.World) {
			if err := w.FS().MkdirAll(commitlogDSTDir, 0o700); err != nil {
				h.Failf("mkdir: %v", err)
				return
			}
			wr, err := NewWriterWithOptions(commitlogDSTPath, Options{
				World:                     w,
				BufferSize:                64 << 10,
				DeferredCommandBufferSize: 128 << 10,
			})
			if err != nil {
				h.Failf("open writer: %v", err)
				return
			}
			p1, err := EncodeRawKVSingleOperationPayload(RawKVOperation{Op: RawKVOpSet, Key: []byte("k1"), Value: []byte("cmd-one-flush")})
			if err != nil {
				_ = wr.Close()
				h.Failf("encode p1: %v", err)
				return
			}
			p2, err := EncodeRawKVSingleOperationPayload(RawKVOperation{Op: RawKVOpSet, Key: []byte("k2"), Value: []byte("cmd-two-sync")})
			if err != nil {
				_ = wr.Close()
				h.Failf("encode p2: %v", err)
				return
			}
			p3, err := EncodeRawKVSingleOperationPayload(RawKVOperation{Op: RawKVOpSet, Key: []byte("k3"), Value: []byte("cmd-three-close")})
			if err != nil {
				_ = wr.Close()
				h.Failf("encode p3: %v", err)
				return
			}
			want := []CommandEnvelope{
				{Version: CommandFrameVersionV2, LSN: 1, Kind: CommandKindRawKVBatch, Scope: CommandScopeRawKV, PayloadFormat: PayloadFormatRawKVBatchV1, DurabilityClass: CommandDurabilityRelaxed, Payload: p1},
				{Version: CommandFrameVersionV2, LSN: 2, Kind: CommandKindRawKVBatch, Scope: CommandScopeRawKV, PayloadFormat: PayloadFormatRawKVBatchV1, DurabilityClass: CommandDurabilityRelaxed, Payload: p2},
				{Version: CommandFrameVersionV2, LSN: 3, Kind: CommandKindRawKVBatch, Scope: CommandScopeRawKV, PayloadFormat: PayloadFormatRawKVBatchV1, DurabilityClass: CommandDurabilityRelaxed, Payload: p3},
			}
			if err := wr.AppendRawKVBatchPayloadCommandDirectTrusted(want[0].LSN, 0, p1); err != nil {
				_ = wr.Close()
				h.Failf("append 1: %v", err)
				return
			}
			if wr.BufferStats().CommandBufferLength == 0 {
				_ = wr.Close()
				h.Failf("expected CommandBufferLength > 0 before Flush")
				return
			}
			if err := wr.Flush(); err != nil {
				_ = wr.Close()
				h.Failf("Flush: %v", err)
				return
			}
			if err := verifyCommandsUpTo(w, commitlogDSTPath, want[:1]); err != nil {
				_ = wr.Close()
				h.Failf("verify after Flush: %v", err)
				return
			}
			if err := wr.AppendRawKVBatchPayloadCommandDirectTrusted(want[1].LSN, 1, p2); err != nil {
				_ = wr.Close()
				h.Failf("append 2: %v", err)
				return
			}
			if wr.BufferStats().CommandBufferLength == 0 {
				_ = wr.Close()
				h.Failf("expected CommandBufferLength > 0 before Sync")
				return
			}
			if err := wr.Sync(); err != nil {
				_ = wr.Close()
				h.Failf("Sync: %v", err)
				return
			}
			if err := verifyCommandsUpTo(w, commitlogDSTPath, want[:2]); err != nil {
				_ = wr.Close()
				h.Failf("verify after Sync: %v", err)
				return
			}
			if err := wr.AppendRawKVBatchPayloadCommandDirectTrusted(want[2].LSN, 2, p3); err != nil {
				_ = wr.Close()
				h.Failf("append 3: %v", err)
				return
			}
			if wr.BufferStats().CommandBufferLength == 0 {
				_ = wr.Close()
				h.Failf("expected CommandBufferLength > 0 before Close")
				return
			}
			if err := wr.Close(); err != nil {
				h.Failf("Close: %v", err)
				return
			}
			if err := wr.AppendRawKVBatchPayloadCommandDirectTrusted(4, 3, p1); err == nil {
				h.Failf("AppendRawKVBatchPayloadCommandDirectTrusted after Close succeeded unexpectedly")
				return
			}
			if err := wr.Sync(); err == nil || err.Error() != "commitlog: writer closed" {
				h.Failf("Sync after Close = %v, want commitlog: writer closed", err)
				return
			}
			if err := verifyCommandsUpTo(w, commitlogDSTPath, want[:3]); err != nil {
				h.Failf("verify after Close: %v", err)
				return
			}
			h.Mark("deferred command buffer verified")
		})
	})
}

func verifyCommandsUpTo(w *dst.World, path string, want []CommandEnvelope) error {
	r, err := NewReaderWithOptions(path, Options{World: w})
	if err != nil {
		return err
	}
	defer func() { _ = r.Close() }()
	for i, exp := range want {
		got, err := r.ReadCommandFrame()
		if err != nil {
			return fmt.Errorf("ReadCommandFrame[%d]: %w", i, err)
		}
		if got.LSN != exp.LSN || got.Kind != exp.Kind || !bytes.Equal(got.Payload, exp.Payload) {
			return fmt.Errorf("cmd[%d] mismatch: got (%d,%d,%q) want (%d,%d,%q)", i, got.LSN, got.Kind, got.Payload, exp.LSN, exp.Kind, exp.Payload)
		}
	}
	return nil
}

// Regression test for PR #922 Codex P2: RotateTo / RotateToWithSync must route
// through w.world.FS() when w.dstFile != nil instead of touching the host OS.
func TestCommitLog_DST_RotateTo(t *testing.T) {
	const nestedDir = "wal/nested"
	const altDir = "wal/alt"
	const seg1Path = "wal/nested/commit-000001.log"
	const seg2Path = "wal/nested/commit-000002.log"
	const seg3Path = "wal/nested/commit-000003.log"
	const seg4Path = "wal/alt/commit-000004.log"
	closedDir := t.TempDir()
	opts := dsttest.Options{
		Seeds:  20,
		Faults: fault.Enable("disk.fsync-strict").Set("disk.fsync-strict", fault.OffShare(0)),
	}
	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		var (
			mu            sync.Mutex
			step          int
			b1            commitlogDSTBatch
			b2            commitlogDSTBatch
			b3            commitlogDSTBatch
			finalVerified bool
		)
		var host *dsttest.Host
		host = h.Host("wal", func(w *dst.World) {
			mu.Lock()
			cur := step
			step++
			mu.Unlock()

			switch cur {
			case 0:
				// Phase 0: create two-level dir + already-durable altDir with strict parent dir syncs,
				// write b1, synchronous RotateTo(seg2), power off.
				if err := w.FS().MkdirAll(nestedDir, 0o700); err != nil {
					h.Failf("mkdir nested: %v", err)
					return
				}
				if err := w.FS().MkdirAll(altDir, 0o700); err != nil {
					h.Failf("mkdir alt: %v", err)
					return
				}
				if err := dst.SyncDir(w.FS(), "."); err != nil {
					h.Failf("sync root: %v", err)
					return
				}
				if err := dst.SyncDir(w.FS(), commitlogDSTDir); err != nil {
					h.Failf("sync wal: %v", err)
					return
				}
				wr, err := NewWriterWithOptions(seg1Path, Options{
					World:      w,
					BufferSize: 64 << 10,
				})
				if err != nil {
					h.Failf("open writer: %v", err)
					return
				}
				b1 = makeCommitlogDSTBatch(h.Seed(), 1, w.Rand())
				b2 = makeCommitlogDSTBatch(h.Seed(), 2, w.Rand())
				b3 = makeCommitlogDSTBatch(h.Seed(), 3, w.Rand())
				if err := wr.AppendBatch(b1.records); err != nil {
					_ = wr.Close()
					h.Failf("append b1: %v", err)
					return
				}
				if err := wr.RotateTo(seg2Path); err != nil {
					_ = wr.Close()
					h.Failf("RotateTo seg2: %v", err)
					return
				}
				_ = wr.Close()
				host.PowerOff()

			case 1:
				// Phase 1: verify b1 and seg2 directory entry survived power loss,
				// then write b2, Sync, relaxed RotateToWithSync(seg3, false), write b3,
				// and synchronously RotateTo(seg4) in a DIFFERENT already-durable parent dir
				// WITHOUT calling Sync first. Power off immediately.
				if _, err := w.FS().Stat(seg2Path); err != nil {
					h.Failf("seg2 missing after sync RotateTo power loss: %v", err)
					return
				}
				if got, readErr := readAllCommitlogDSTBatches(w, seg1Path); (readErr != nil && !errors.Is(readErr, io.EOF)) || len(got) != 1 {
					h.Failf("read seg1 after power loss: len=%d err=%v", len(got), readErr)
					return
				} else if err := commitlogRecordsEqual(got[0], b1.records); err != nil {
					h.Failf("verify seg1 after power loss: %v", err)
					return
				}

				wr, err := NewWriterWithOptions(seg2Path, Options{
					World:      w,
					BufferSize: 64 << 10,
				})
				if err != nil {
					h.Failf("reopen seg2: %v", err)
					return
				}
				if err := wr.AppendBatch(b2.records); err != nil {
					_ = wr.Close()
					h.Failf("append b2: %v", err)
					return
				}
				if err := wr.Sync(); err != nil {
					_ = wr.Close()
					h.Failf("Sync b2 before relaxed rotate: %v", err)
					return
				}
				if err := wr.RotateToWithSync(seg3Path, false); err != nil {
					_ = wr.Close()
					h.Failf("RotateToWithSync seg3: %v", err)
					return
				}
				if !wr.dirSyncPending {
					_ = wr.Close()
					h.Failf("expected dirSyncPending=true after relaxed RotateToWithSync")
					return
				}
				if err := wr.AppendBatch(b3.records); err != nil {
					_ = wr.Close()
					h.Failf("append b3: %v", err)
					return
				}
				// Cross-directory synchronous RotateTo without prior Sync must flush
				// seg3's deferred parent dir sync and b3 before installing seg4.
				if err := wr.RotateTo(seg4Path); err != nil {
					_ = wr.Close()
					h.Failf("cross-dir RotateTo seg4: %v", err)
					return
				}
				if err := wr.Close(); err != nil {
					h.Failf("Close: %v", err)
					return
				}

				// Regression check: rotating a closed World writer must fail closed
				// without touching the host OS filesystem.
				closedTarget := filepath.Join(closedDir, fmt.Sprintf("should-not-exist-%d.log", h.Seed()))
				if err := wr.RotateTo(closedTarget); err == nil {
					h.Failf("RotateTo after Close succeeded unexpectedly")
					return
				}
				if _, statErr := os.Stat(closedTarget); !errors.Is(statErr, os.ErrNotExist) {
					h.Failf("RotateTo after Close touched host FS: %v", statErr)
					return
				}
				host.PowerOff()

			case 2:
				// Phase 2: verify seg1/seg2/seg3 batches AND seg4 entry survived power loss.
				if _, err := w.FS().Stat(seg4Path); err != nil {
					h.Failf("seg4 missing after cross-dir sync RotateTo power loss: %v", err)
					return
				}
				for _, tc := range []struct {
					path string
					want []Record
				}{
					{seg1Path, b1.records},
					{seg2Path, b2.records},
					{seg3Path, b3.records},
				} {
					got, readErr := readAllCommitlogDSTBatches(w, tc.path)
					if readErr != nil && !errors.Is(readErr, io.EOF) {
						h.Failf("read %s after power loss: %v", tc.path, readErr)
						return
					}
					if len(got) != 1 {
						h.Failf("read %s after power loss: got %d batches, want 1", tc.path, len(got))
						return
					}
					if err := commitlogRecordsEqual(got[0], tc.want); err != nil {
						h.Failf("verify %s after power loss: %v", tc.path, err)
						return
					}
				}
				mu.Lock()
				finalVerified = true
				mu.Unlock()
				h.Mark("rotated segments verified across power loss")
			}
		})

		h.Go(func(w *dst.World) {
			for reboot := 0; reboot < 2; reboot++ {
				deadline := w.Now().Add(5 * time.Second)
				for !host.Dead() && w.Now().Before(deadline) {
					w.Sleep(5 * time.Millisecond)
				}
				if !host.Dead() {
					return
				}
				w.Sleep(5 * time.Millisecond)
				host.PowerOn()
			}
		})

		h.Final("rotate-final-verified", func(w *dst.World) error {
			mu.Lock()
			defer mu.Unlock()
			if !finalVerified {
				return errors.New("final RotateTo recovery verification did not run")
			}
			return nil
		})
	})
}

func TestCommitLog_DST_CompressedEncryptedRoundTrip(t *testing.T) {
	fc := testWALFrameCipher(t, 1, 0x21)
	const laneID = uint32(0)
	const segID = uint32(1)
	compressibleVal := bytes.Repeat([]byte("compressible-wal-payload-"), 4096)

	dsttest.Run(t, dsttest.Options{Seeds: 20}, func(h *dsttest.Harness) {
		var (
			mu            sync.Mutex
			bootCount     int
			want          []Record
			finalVerified bool
		)
		var host *dsttest.Host
		host = h.Host("wal", func(w *dst.World) {
			mu.Lock()
			bootCount++
			isRecovery := bootCount > 1
			mu.Unlock()

			if !isRecovery {
				if err := w.FS().MkdirAll(commitlogDSTDir, 0o700); err != nil {
					h.Failf("mkdir: %v", err)
					return
				}
				if err := dst.SyncDir(w.FS(), "."); err != nil {
					h.Failf("sync root: %v", err)
					return
				}
				wr, err := NewWriterWithOptions(commitlogDSTPath, Options{
					World:      w,
					Compress:   true,
					Cipher:     fc,
					LaneID:     laneID,
					SegmentID:  segID,
					BufferSize: 128 << 10,
				})
				if err != nil {
					h.Failf("open writer: %v", err)
					return
				}
				want = []Record{{
					Op:    OpSetInline,
					Key:   []byte(fmt.Sprintf("enc-comp-%d", h.Seed())),
					Value: compressibleVal,
					Seq:   1,
				}}
				if err := wr.AppendBatch(want); err != nil {
					_ = wr.Close()
					h.Failf("append: %v", err)
					return
				}
				if err := wr.Sync(); err != nil {
					_ = wr.Close()
					h.Failf("sync: %v", err)
					return
				}
				_ = wr.Close()
				host.PowerOff()
				return
			}

			raw, err := dst.ReadFile(w.FS(), commitlogDSTPath)
			if err != nil || len(raw) < segmentHeaderSize {
				h.Failf("read raw segment: err=%v len=%d", err, len(raw))
				return
			}
			lenField := binary.LittleEndian.Uint32(raw[0:4])
			if lenField&segmentFlagCompressed == 0 {
				h.Failf("expected segmentFlagCompressed bit set (lenField=0x%08x)", lenField)
				return
			}
			if lenField&segmentFlagEncrypted == 0 {
				h.Failf("expected segmentFlagEncrypted bit set (lenField=0x%08x)", lenField)
				return
			}

			r, err := NewReaderWithOptions(commitlogDSTPath, Options{
				World:     w,
				Cipher:    fc,
				LaneID:    laneID,
				SegmentID: segID,
			})
			if err != nil {
				h.Failf("open reader: %v", err)
				return
			}
			defer func() { _ = r.Close() }()
			got, err := r.ReadBatch()
			if err != nil {
				h.Failf("ReadBatch: %v", err)
				return
			}
			if err := commitlogRecordsEqual(got, want); err != nil {
				h.Failf("compressed+encrypted mismatch: %v", err)
				return
			}
			mu.Lock()
			finalVerified = true
			mu.Unlock()
			h.Mark("compressed+encrypted roundtrip verified")
		})

		h.Go(func(w *dst.World) {
			deadline := w.Now().Add(5 * time.Second)
			for !host.Dead() && w.Now().Before(deadline) {
				w.Sleep(5 * time.Millisecond)
			}
			if !host.Dead() {
				return
			}
			w.Sleep(5 * time.Millisecond)
			host.PowerOn()
		})

		h.Final("compressed-encrypted-final-verified", func(w *dst.World) error {
			mu.Lock()
			defer mu.Unlock()
			if !finalVerified {
				return errors.New("final compressed+encrypted recovery verification did not run")
			}
			return nil
		})
	})
}

// Regression test for PR #922: both openWriterWithWorld and openReaderWithWorld
// must reject fixed-container WAL magic values (V3 and V4).
func TestCommitLog_DST_RejectsFixedWALMagic(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 2}, func(h *dsttest.Harness) {
		h.Host("wal", func(w *dst.World) {
			if err := w.FS().MkdirAll(commitlogDSTDir, 0o700); err != nil {
				h.Failf("mkdir: %v", err)
				return
			}
			for _, tc := range []struct {
				name  string
				magic [8]byte
			}{
				{"v3", fixedWALMagic},
				{"v4", fixedWALMagicV4},
			} {
				p := fmt.Sprintf("wal/fixed-%s.log", tc.name)
				if err := dst.WriteFile(w.FS(), p, tc.magic[:], 0o600); err != nil {
					h.Failf("write %s: %v", tc.name, err)
					return
				}
				if wr, err := NewWriterWithOptions(p, Options{World: w}); err == nil {
					_ = wr.Close()
					h.Failf("NewWriterWithOptions accepted fixed WAL %s magic", tc.name)
					return
				}
				if r, err := NewReaderWithOptions(p, Options{World: w}); err == nil {
					_ = r.Close()
					h.Failf("NewReaderWithOptions accepted fixed WAL %s magic", tc.name)
					return
				}
			}
			h.Mark("fixed WAL v3/v4 magic rejected")
		})
	})
}

type failSyncDSTFile struct {
	dst.File
	err error
}

func (f *failSyncDSTFile) Sync() error { return f.err }

// Regression test for #2039 r14: openWriterWithWorld and rotateWorldWriter must
// initialize/reset lastCompleteRecordEnd to the segment's starting size so a
// failed first buffered flush after reopening a non-empty WAL preserves existing
// records instead of truncating to 0.
func TestCommitLog_DST_ReopenNonEmptyShortFlushPreservesExisting(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 1}, func(h *dsttest.Harness) {
		h.Host("wal", func(w *dst.World) {
			if err := w.FS().MkdirAll(commitlogDSTDir, 0o700); err != nil {
				h.Failf("mkdir: %v", err)
				return
			}
			p := "wal/reopen.log"
			wr, err := NewWriterWithOptions(p, Options{World: w})
			if err != nil {
				h.Failf("open initial writer: %v", err)
				return
			}
			payload1, err := EncodeRawKVSingleOperationPayload(RawKVOperation{
				Op: RawKVOpSet, Key: []byte("k1"), Value: []byte("v1"),
			})
			if err != nil {
				_ = wr.Close()
				h.Failf("encode payload1: %v", err)
				return
			}
			if err := wr.AppendCommandV2(CommandEnvelope{
				Version:         CommandFrameVersionV2,
				DurabilityClass: CommandDurabilityRelaxed,
				LSN:             1,
				Kind:            CommandKindRawKVBatch,
				Scope:           CommandScopeRawKV,
				PayloadFormat:   PayloadFormatRawKVBatchV1,
				Payload:         payload1,
			}); err != nil {
				_ = wr.Close()
				h.Failf("append frame1: %v", err)
				return
			}
			if err := wr.Close(); err != nil {
				h.Failf("close initial writer: %v", err)
				return
			}
			origInfo, err := w.FS().Stat(p)
			if err != nil || origInfo.Size() <= 0 {
				h.Failf("stat initial segment: size=%v err=%v", origInfo, err)
				return
			}
			existingSize := origInfo.Size()

			wr, err = NewWriterWithOptions(p, Options{World: w})
			if err != nil {
				h.Failf("reopen writer: %v", err)
				return
			}
			if wr.lastCompleteRecordEnd != existingSize {
				_ = wr.Close()
				h.Failf("reopened lastCompleteRecordEnd=%d, want %d", wr.lastCompleteRecordEnd, existingSize)
				return
			}

			// Fail the first buffered flush after reopen with a short write.
			simErr := errors.New("dst short flush")
			wr.bw = bufio.NewWriterSize(&shortDSTWriter{df: wr.dstFile, limit: 8, err: simErr}, 4096)
			if err := wr.AppendCommandV2(CommandEnvelope{
				Version:         CommandFrameVersionV2,
				DurabilityClass: CommandDurabilityRelaxed,
				LSN:             2,
				Kind:            CommandKindRawKVBatch,
				Scope:           CommandScopeRawKV,
				PayloadFormat:   PayloadFormatRawKVBatchV1,
				Payload:         payload1,
			}); err != nil {
				_ = wr.Close()
				h.Failf("append buffered frame2: %v", err)
				return
			}
			flushErr := wr.flushStreamBufioWithRollback()
			if !errors.Is(flushErr, simErr) {
				_ = wr.Close()
				h.Failf("flushStreamBufioWithRollback err=%v, want %v", flushErr, simErr)
				return
			}
			_ = wr.poisonCommandBuffer(flushErr)
			_ = wr.Close()

			afterInfo, err := w.FS().Stat(p)
			if err != nil {
				h.Failf("stat after short flush: %v", err)
				return
			}
			if afterInfo.Size() != existingSize {
				h.Failf("segment size=%d after reopened short flush, want %d", afterInfo.Size(), existingSize)
				return
			}
			r, err := NewReaderWithOptions(p, Options{World: w})
			if err != nil {
				h.Failf("open reader: %v", err)
				return
			}
			defer func() { _ = r.Close() }()
			env, err := r.ReadCommandFrameV2()
			if err != nil || env.LSN != 1 {
				h.Failf("ReadCommandFrameV2 env=%+v err=%v, want LSN=1", env, err)
				return
			}
			if _, err := r.ReadCommandFrameV2(); !errors.Is(err, io.EOF) {
				h.Failf("expected io.EOF after frame 1, got %v", err)
				return
			}

			// Verify rotateWorldWriter resets lastCompleteRecordEnd to 0 on a new segment.
			rotWr, err := NewWriterWithOptions("wal/rot1.log", Options{World: w})
			if err != nil {
				h.Failf("open rot writer: %v", err)
				return
			}
			defer func() { _ = rotWr.Close() }()
			if err := rotWr.AppendCommandV2(CommandEnvelope{
				Version:         CommandFrameVersionV2,
				DurabilityClass: CommandDurabilityRelaxed,
				LSN:             1,
				Kind:            CommandKindRawKVBatch,
				Scope:           CommandScopeRawKV,
				PayloadFormat:   PayloadFormatRawKVBatchV1,
				Payload:         payload1,
			}); err != nil {
				h.Failf("append rot1 frame: %v", err)
				return
			}
			if err := rotWr.RotateTo("wal/rot2.log"); err != nil {
				h.Failf("RotateTo rot2: %v", err)
				return
			}
			if rotWr.lastCompleteRecordEnd != 0 {
				h.Failf("rotated lastCompleteRecordEnd=%d, want 0", rotWr.lastCompleteRecordEnd)
				return
			}
			h.Mark("dst reopen short flush preserved existing record")
		})
	})
}

type shortDSTWriter struct {
	df    dstFile
	limit int
	err   error
}

func (s *shortDSTWriter) Write(p []byte) (int, error) {
	n := len(p)
	if n > s.limit {
		n = s.limit
	}
	written, _ := writeWorldFile(s.df, p[:n])
	return written, s.err
}

// Regression test for PR #922: Writer.Sync must propagate an error returned by
// the underlying simulated file's Sync instead of returning nil.
func TestCommitLog_DST_SyncPropagatesFileError(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 2}, func(h *dsttest.Harness) {
		h.Host("wal", func(w *dst.World) {
			if err := w.FS().MkdirAll(commitlogDSTDir, 0o700); err != nil {
				h.Failf("mkdir: %v", err)
				return
			}
			wr, err := NewWriterWithOptions(commitlogDSTPath, Options{World: w})
			if err != nil {
				h.Failf("open writer: %v", err)
				return
			}
			sentinel := errors.New("sentinel sync failure")
			faulty := &failSyncDSTFile{File: wr.dstFile, err: sentinel}
			wr.dstFile = faulty
			wr.fileSink.dstFile = faulty
			defer func() {
				wr.dstFile = faulty.File
				wr.fileSink.dstFile = faulty.File
				_ = wr.Close()
			}()

			batch := makeCommitlogDSTBatch(h.Seed(), 1, w.Rand())
			if err := wr.AppendBatch(batch.records); err != nil {
				h.Failf("append: %v", err)
				return
			}
			if syncErr := wr.Sync(); !errors.Is(syncErr, sentinel) {
				h.Failf("Writer.Sync() = %v, want sentinel %v", syncErr, sentinel)
				return
			}
			h.Mark("sync sentinel error propagated")
		})
	})
}
