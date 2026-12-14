package db

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	batchpkg "treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/commitlog"
)

func rawKVWALCompressPoolTestOpenDB(t *testing.T, dir string) *DB {
	t.Helper()
	if err := SaveFormatConfig(dir, FormatConfig{
		RequiredFeatures:  []string{RequiredFeatureCommandWALV1},
		DurabilityProfile: ProfileCommandWALDurable,
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := Open(Options{
		Dir:                    dir,
		CommandWAL:             true,
		Durability:             DurabilityDurable,
		ResolvedProfile:        ProfileCommandWALDurable,
		DisableBackgroundPrune: true,
		ValueLog:               ValueLogOptions{ReadIntegrity: IntegrityVerify},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return d
}

func rawKVWALCompressPoolTestSplitMix64(state *uint64) uint64 {
	*state += 0x9e3779b97f4a7c15
	z := *state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func rawKVWALCompressPoolTestFillRandom(dst []byte, seed uint64) {
	st := seed
	i := 0
	for ; i+8 <= len(dst); i += 8 {
		binary.LittleEndian.PutUint64(dst[i:i+8], rawKVWALCompressPoolTestSplitMix64(&st))
	}
	if i < len(dst) {
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], rawKVWALCompressPoolTestSplitMix64(&st))
		copy(dst[i:], tmp[:len(dst)-i])
	}
}

func rawKVWALCompressPoolTestMakeOps(count int, valSize int, compressible bool) []commitlog.RawKVOperation {
	tmpl := make([]byte, valSize)
	pat := []byte(`{"key":"value","active":true}`)
	for i := 0; i < len(tmpl); {
		i += copy(tmpl[i:], pat)
	}
	ops := make([]commitlog.RawKVOperation, count)
	for i := 0; i < count; i++ {
		key := make([]byte, 32)
		val := make([]byte, valSize)
		if compressible {
			copy(key, fmt.Sprintf("wal:comp:%08d:", i))
			copy(val, tmpl)
			rawKVWALCompressPoolTestFillRandom(val[valSize-64:], uint64(0xabcdef01)^uint64(i+1)*0x9e3779b97f4a7c15)
		} else {
			rawKVWALCompressPoolTestFillRandom(key, uint64(0x11223344)^uint64(i+1)*0x9e3779b97f4a7c15)
			rawKVWALCompressPoolTestFillRandom(val, uint64(0x55667788)^uint64(i+1)*0x9e3779b97f4a7c15)
		}
		ops[i] = commitlog.RawKVOperation{
			Op:       commitlog.RawKVOpSet,
			Key:      key,
			Value:    val,
			Revision: uint64(i + 1),
		}
	}
	return ops
}

func rawKVWALCompressPoolTestScanAllWALFrames(t *testing.T, dir string) []commitlog.CommandEnvelope {
	t.Helper()
	walDir := WALDirPath(dir)
	matches, err := filepath.Glob(filepath.Join(walDir, "commit-l*.log"))
	if err != nil {
		t.Fatalf("Glob command WAL: %v", err)
	}
	var all []commitlog.CommandEnvelope
	for _, path := range matches {
		frames, err := commitlog.ScanCommandFramesV2(path, commitlog.Options{})
		if err != nil {
			t.Fatalf("ScanCommandFramesV2(%s): %v", path, err)
		}
		all = append(all, frames...)
	}
	return all
}

func TestRawKVDirectPayloadPoolSurvivesGCAndRespectsGlobalCap(t *testing.T) {
	// Prime a 4 MiB buffer in the strong freelist, run GC repeatedly, and verify
	// steady-state acquire/release allocates 0 times.
	const wantSize = 2520006
	buf := acquireRawKVDirectPayloadBuf(wantSize)
	if cap(buf) != (1 << rawKVDirectPayloadPoolMaxShift) {
		t.Fatalf("cap(buf)=%d want %d", cap(buf), 1<<rawKVDirectPayloadPoolMaxShift)
	}
	releaseRawKVDirectPayloadBuf(buf)

	runtime.GC()
	runtime.GC()

	allocs := testing.AllocsPerRun(50, func() {
		b := acquireRawKVDirectPayloadBuf(wantSize)
		if cap(b) < wantSize {
			t.Fatalf("unexpected cap %d", cap(b))
		}
		releaseRawKVDirectPayloadBuf(b)
	})
	if allocs != 0 {
		t.Fatalf("acquire/release after GC allocated %v times/op, want 0", allocs)
	}

	// Verify global strong retained ceiling <= 16 MiB across classes.
	held := make([][]byte, 0, 8)
	for i := 0; i < 6; i++ {
		held = append(held, acquireRawKVDirectPayloadBuf(wantSize))
	}
	for _, b := range held {
		releaseRawKVDirectPayloadBuf(b)
	}
	if got := rawKVDirectPayloadStrongBytes.Load(); got > rawKVDirectPayloadStrongMaxBytes {
		t.Fatalf("rawKVDirectPayloadStrongBytes=%d exceeds ceiling %d", got, rawKVDirectPayloadStrongMaxBytes)
	}

	// Concurrent -race stress test across shift classes.
	var wg sync.WaitGroup
	sizes := []int{1024, 4096, 16384, 65536, 262144, 1 << 20, wantSize}
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				sz := sizes[(id+i)%len(sizes)]
				b := acquireRawKVDirectPayloadBuf(sz)
				b = append(b, byte(id), byte(i))
				releaseRawKVDirectPayloadBuf(b)
				if rawKVDirectPayloadStrongBytes.Load() > rawKVDirectPayloadStrongMaxBytes {
					t.Errorf("strong pool exceeded ceiling during concurrent stress")
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestRawKVCommandWALCompressedAppendWithPrecomputedCRCAndCrashRecoveryReopen(t *testing.T) {
	t.Run("PrecomputedCRC_Compressed_And_ForcedWALReplay", func(t *testing.T) {
		dir := t.TempDir()
		d := rawKVWALCompressPoolTestOpenDB(t, dir)

		ops := rawKVWALCompressPoolTestMakeOps(250, 256, true)
		rawPayload, err := commitlog.EncodeRawKVBatchPayload(ops)
		if err != nil {
			_ = d.Close()
			t.Fatalf("EncodeRawKVBatchPayload: %v", err)
		}
		intent, err := d.NewTrustedCommandWALIntent(
			commitlog.CommandKindRawKVBatch,
			commitlog.CommandScopeRawKV,
			commitlog.PayloadFormatRawKVBatchV1,
			rawPayload,
		)
		if err != nil {
			_ = d.Close()
			t.Fatalf("NewTrustedCommandWALIntent: %v", err)
		}
		// Precompute CRC over the UNCOMPRESSED payload. Compressed WAL append MUST
		// NOT embed the uncompressed CRC in the V2 frame!
		intent.PrecomputePayloadCRC()
		if !intent.inner.hasPayloadCRC {
			_ = d.Close()
			t.Fatalf("expected hasPayloadCRC=true after PrecomputePayloadCRC")
		}
		lsn, err := d.AppendCommandWALIntent(intent, true)
		if err != nil {
			_ = d.Close()
			t.Fatalf("AppendCommandWALIntent: %v", err)
		}
		if lsn == 0 {
			_ = d.Close()
			t.Fatalf("expected non-zero LSN")
		}
		// Close without publishing/checkpointing so reopen MUST replay the WAL frame.
		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// Inspect the WAL directly: CRC must validate and stored payload must be compressed.
		frames := rawKVWALCompressPoolTestScanAllWALFrames(t, dir)
		if len(frames) == 0 {
			t.Fatalf("expected at least 1 WAL frame on disk")
		}
		var found *commitlog.CommandEnvelope
		for i := range frames {
			if frames[i].LSN == lsn {
				found = &frames[i]
				break
			}
		}
		if found == nil {
			t.Fatalf("WAL frame LSN=%d not found on disk", lsn)
		}
		if len(found.Payload) >= len(rawPayload)-len(rawPayload)/8 {
			t.Fatalf("expected compressed WAL payload (< %d bytes), got %d bytes (raw=%d)", len(rawPayload)-len(rawPayload)/8, len(found.Payload), len(rawPayload))
		}

		// Reopen DB (forced crash-recovery WAL replay!) and verify all keys/values.
		d2, err := Open(Options{
			Dir:                    dir,
			CommandWAL:             true,
			Durability:             DurabilityDurable,
			ResolvedProfile:        ProfileCommandWALDurable,
			DisableBackgroundPrune: true,
			ValueLog:               ValueLogOptions{ReadIntegrity: IntegrityVerify},
		})
		if err != nil {
			t.Fatalf("Reopen after crash-recovery WAL replay: %v", err)
		}
		defer func() { _ = d2.Close() }()
		for i, op := range ops {
			got, err := d2.Get(op.Key)
			if err != nil {
				t.Fatalf("Get(op[%d]): %v", i, err)
			}
			if !bytes.Equal(got, op.Value) {
				t.Fatalf("replayed value mismatch at op[%d]: got %d bytes want %d bytes", i, len(got), len(op.Value))
			}
		}
	})

	t.Run("DirectEntryScan_Compressible_And_Incompressible_And_NoWALFinalize", func(t *testing.T) {
		dir := t.TempDir()
		d := rawKVWALCompressPoolTestOpenDB(t, dir)

		compOps := rawKVWALCompressPoolTestMakeOps(250, 256, true)
		incompOps := rawKVWALCompressPoolTestMakeOps(250, 256, false)

		toEntries := func(ops []commitlog.RawKVOperation) []batchpkg.Entry {
			entries := make([]batchpkg.Entry, len(ops))
			for i, op := range ops {
				entries[i] = batchpkg.Entry{
					Type:  batchpkg.OpPut,
					Key:   op.Key,
					Value: op.Value,
				}
			}
			return entries
		}
		compEntries := toEntries(compOps)
		incompEntries := toEntries(incompOps)

		compRaw, err := commitlog.EncodeRawKVBatchPayload(compOps)
		if err != nil {
			_ = d.Close()
			t.Fatalf("EncodeRawKVBatchPayload(comp): %v", err)
		}

		// Verify rawKVFinalize receives UNCOMPRESSED payload (no redundant decompress).
		var finalizePayloadVer uint16
		noopPrepare := func() error { return nil }
		lsnComp, err := d.AppendRawKVCommandWALOrderedEntryScanWithHintPreparedFinalizedAndMode(
			noopPrepare,
			func(payload []byte, _ func(page.ValuePtr) (uint64, bool)) error {
				if len(payload) >= 2 {
					finalizePayloadVer = binary.LittleEndian.Uint16(payload[0:2])
				}
				return nil
			},
			func(emit func(batchpkg.Entry) error) error {
				for i := range compEntries {
					if err := emit(compEntries[i]); err != nil {
						return err
					}
				}
				return nil
			},
			len(compEntries),
			RawKVCommandWALAppendDurable,
		)
		if err != nil {
			_ = d.Close()
			t.Fatalf("AppendRawKVCommandWALOrderedEntryScan(comp): %v", err)
		}
		if finalizePayloadVer != 1 && finalizePayloadVer != 4 {
			_ = d.Close()
			t.Fatalf("rawKVFinalize observed payload version=%d, want uncompressed 1 or 4", finalizePayloadVer)
		}

		lsnIncomp, err := d.AppendRawKVCommandWALOrderedEntryScanWithHintPreparedFinalizedAndMode(
			noopPrepare,
			nil,
			func(emit func(batchpkg.Entry) error) error {
				for i := range incompEntries {
					if err := emit(incompEntries[i]); err != nil {
						return err
					}
				}
				return nil
			},
			len(incompEntries),
			RawKVCommandWALAppendDurable,
		)
		if err != nil {
			_ = d.Close()
			t.Fatalf("AppendRawKVCommandWALOrderedEntryScan(incomp): %v", err)
		}

		// Verify finalizeRawKVEntryScanWithoutCommandWAL does NOT compress.
		var noWALFinalizeVer uint16
		if err := d.FinalizeRawKVEntryScanForCachedPublication(
			noopPrepare,
			func(payload []byte, _ func(page.ValuePtr) (uint64, bool)) error {
				if len(payload) >= 2 {
					noWALFinalizeVer = binary.LittleEndian.Uint16(payload[0:2])
				}
				return nil
			},
			func(emit func(batchpkg.Entry) error) error {
				for i := range compEntries {
					if err := emit(compEntries[i]); err != nil {
						return err
					}
				}
				return nil
			},
			len(compEntries),
		); err != nil {
			_ = d.Close()
			t.Fatalf("FinalizeRawKVEntryScanForCachedPublication: %v", err)
		}
		if noWALFinalizeVer != 1 && noWALFinalizeVer != 4 {
			_ = d.Close()
			t.Fatalf("no-WAL finalize observed version=%d, want uncompressed 1 or 4", noWALFinalizeVer)
		}

		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// Inspect WAL frames: comp must be compressed, incomp must stay uncompressed.
		frames := rawKVWALCompressPoolTestScanAllWALFrames(t, dir)
		var sawComp, sawIncomp bool
		for i := range frames {
			switch frames[i].LSN {
			case lsnComp:
				sawComp = true
				if len(frames[i].Payload) >= len(compRaw)-len(compRaw)/8 {
					t.Fatalf("expected compressed direct-scan WAL payload, got %d vs raw %d", len(frames[i].Payload), len(compRaw))
				}
			case lsnIncomp:
				sawIncomp = true
				ver := binary.LittleEndian.Uint16(frames[i].Payload[0:2])
				if ver != 1 && ver != 4 {
					t.Fatalf("expected incompressible direct-scan WAL payload to remain uncompressed (1 or 4), got version %d", ver)
				}
			}
		}
		if !sawComp || !sawIncomp {
			t.Fatalf("missing expected WAL frames: sawComp=%v sawIncomp=%v", sawComp, sawIncomp)
		}

		// Crash-recovery reopen must replay both frames cleanly.
		d2, err := Open(Options{
			Dir:                    dir,
			CommandWAL:             true,
			Durability:             DurabilityDurable,
			ResolvedProfile:        ProfileCommandWALDurable,
			DisableBackgroundPrune: true,
			ValueLog:               ValueLogOptions{ReadIntegrity: IntegrityVerify},
		})
		if err != nil {
			t.Fatalf("Reopen: %v", err)
		}
		defer func() { _ = d2.Close() }()
		for i, op := range compOps {
			got, err := d2.Get(op.Key)
			if err != nil || !bytes.Equal(got, op.Value) {
				t.Fatalf("replayed compOps[%d] mismatch: err=%v len=%d", i, err, len(got))
			}
		}
		for i, op := range incompOps {
			got, err := d2.Get(op.Key)
			if err != nil || !bytes.Equal(got, op.Value) {
				t.Fatalf("replayed incompOps[%d] mismatch: err=%v len=%d", i, err, len(got))
			}
		}
	})
}
