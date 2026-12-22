//go:build !wasm

package commitlog

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"github.com/prince776/go-dst-kit/fault"
	"github.com/prince776/go-dst-kit/fault/faults"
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
				h.Mark("recovered and verified acked batches")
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
		h.Host("wal", func(w *dst.World) {
			if err := w.FS().MkdirAll(commitlogDSTDir, 0o700); err != nil {
				h.Mark("init mkdir error")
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

			if len(acked) == 0 {
				h.Mark("no acked batches due to injected disk errors")
				return
			}

			got, readErr := readAllCommitlogDSTBatches(w, commitlogDSTPath)
			if readErr != nil && !errors.Is(readErr, io.EOF) {
				if h.FaultOn("disk.errors.read") && !errors.Is(readErr, ErrCorrupt) {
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
			for i := range acked {
				if err := commitlogRecordsEqual(got[i], acked[i].records); err != nil {
					h.Failf("acked batch %d mismatch under disk errors: %v", i, err)
					return
				}
			}
			h.Mark("acked batches verified under disk errors")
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
			if readErr == nil || errors.Is(readErr, io.EOF) {
				// A single-byte flip anywhere in the file MUST either trigger a CRC/framing
				// error OR (if impossible) must not silently alter any decoded record.
				if len(got) != len(written) {
					h.Failf("silent corruption altered batch count: got %d want %d (byte %d/%d mask=0x%02x)", len(got), len(written), idx, len(raw), mask)
					return
				}
				for i := range written {
					if err := commitlogRecordsEqual(got[i], written[i].records); err != nil {
						h.Failf("SILENT CORRUPTION in batch %d at byte %d/%d (mask=0x%02x): %v", i, idx, len(raw), mask, err)
						return
					}
				}
				h.Failf("bit flip at byte %d/%d (mask=0x%02x) was not rejected by CRC/framing", idx, len(raw), mask)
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
			flushedOnly int
		)
		var host *dsttest.Host
		host = h.Host("wal", func(w *dst.World) {
			mu.Lock()
			bootCount++
			isRecovery := bootCount > 1
			mu.Unlock()

			if !isRecovery {
				_ = w.FS().MkdirAll(commitlogDSTDir, 0o700)
				_ = dst.SyncDir(w.FS(), ".")
				wr, err := NewWriterWithOptions(commitlogDSTPath, Options{World: w})
				if err != nil {
					h.Failf("open writer: %v", err)
					return
				}
				// Write and Flush WITHOUT Sync (planted bug!).
				for seq := uint64(1); seq <= 5; seq++ {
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

			got, _ := readAllCommitlogDSTBatches(w, commitlogDSTPath)
			mu.Lock()
			want := flushedOnly
			mu.Unlock()
			if len(got) < want {
				caught()
			}
		})

		h.Go(func(w *dst.World) {
			w.Sleep(50 * time.Millisecond)
			host.PowerOn()
		})
	})
}
