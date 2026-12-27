package valuelog

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/retainedalloc"
)

type denseTestReceipt struct {
	limit uint64
}

func (r *denseTestReceipt) Resize(n uint64) error {
	if r.limit > 0 && n > r.limit {
		return ErrCOWReadCapacity
	}
	return nil
}

func (r *denseTestReceipt) ResizeWork(n uint64, work *iterator.OrdinalScanWork) (bool, error) {
	if work != nil && !work.Reserve(1, 0) {
		return false, nil
	}
	return true, r.Resize(n)
}

func buildDenseTestDict(t *testing.T, id uint32) ([]byte, uint64) {
	t.Helper()
	samples := buildTestLeafDictSamples(24, 4096)
	var history []byte
	for _, s := range samples[:8] {
		history = append(history, s...)
	}
	if len(history) > 32<<10 {
		history = history[:32<<10]
	}
	dict, err := zstd.BuildDict(zstd.BuildDictOptions{
		ID:       id,
		Contents: samples,
		History:  history,
		Offsets:  [3]int{1, 4, 8},
		Level:    zstd.SpeedDefault,
	})
	if err != nil {
		t.Fatalf("BuildDict: %v", err)
	}
	digest := sha256.Sum256(dict)
	producerID := binary.BigEndian.Uint64(digest[:8])
	if producerID == 0 {
		t.Fatalf("unexpected zero producerID")
	}
	return dict, producerID
}

func TestDictCodecCache_DictFastDecodeKeyIsolationAndCOWDecode(t *testing.T) {
	dict, dictID := buildDenseTestDict(t, 1675)
	t.Cleanup(func() { EvictDictCodecs([]uint64{dictID}) })

	payload := bytes.Join(buildTestLeafDictSamples(32, 4096), nil)

	for _, compactWindow := range []bool{false, true} {
		for _, lvl := range []zstd.EncoderLevel{zstd.SpeedDefault, zstd.SpeedBetterCompression} {
			name := fmt.Sprintf("compact=%v/level=%v", compactWindow, lvl)
			t.Run(name, func(t *testing.T) {
				fastEntry := getDictCodecsWithOptions(dictID, dict, lvl, false, compactWindow, true)
				denseEntry := getDictCodecsWithOptions(dictID, dict, lvl, false, compactWindow, false)
				if fastEntry == nil || denseEntry == nil {
					t.Fatalf("expected non-nil entries: fast=%v dense=%v", fastEntry, denseEntry)
				}
				if fastEntry == denseEntry {
					t.Fatalf("expected distinct cache entries for dictFastDecode=true vs false")
				}
				if !fastEntry.key.dictFastDecode || denseEntry.key.dictFastDecode {
					t.Fatalf("unexpected key dictFastDecode flags: fast=%+v dense=%+v", fastEntry.key, denseEntry.key)
				}

				// Encode with dictFastDecode=false.
				enc := denseEntry.encPool.Get().(*zstd.Encoder)
				encoded := enc.EncodeAll(payload, nil)
				denseEntry.encPool.Put(enc)
				if len(encoded) >= len(payload) {
					t.Fatalf("expected compression: raw=%d encoded=%d", len(payload), len(encoded))
				}

				// 1. Decode via getCachedDictDecoder (pooled decoder shared by dictID).
				cached := getCachedDictDecoder(dictID)
				if cached == nil || cached.decPool == nil {
					t.Fatalf("getCachedDictDecoder(%d) returned nil", dictID)
				}
				dec := cached.decPool.Get().(*zstd.Decoder)
				gotPool, err := dec.DecodeAll(encoded, make([]byte, 0, len(payload)+32))
				cached.decPool.Put(dec)
				if err != nil {
					t.Fatalf("pooled DecodeAll(dictFastDecode=false frame): %v", err)
				}
				if !bytes.Equal(gotPool, payload) {
					t.Fatalf("pooled DecodeAll mismatch")
				}

				// 2. Decode via COWBoundedDecoder (fast path + bounded path).
				rawCap := uint64(len(payload))
				inputCap := uint64(len(encoded))
				windowCap := uint64(1 << 20)
				sizes, err := COWBoundedDecoderRetentionSizes(rawCap, inputCap, windowCap)
				if err != nil {
					t.Fatalf("COWBoundedDecoderRetentionSizes: %v", err)
				}
				base := retainedalloc.AllocationCharge(sizes.OwnerWrapper) +
					retainedalloc.AllocationCharge(rawCap) +
					retainedalloc.AllocationCharge(inputCap)
				cowDec, err := NewCOWBoundedDecoder(dictID, dict, new(int), rawCap, inputCap, windowCap, &denseTestReceipt{}, base)
				if err != nil {
					t.Fatalf("NewCOWBoundedDecoder: %v", err)
				}
				defer cowDec.Close()

				hdr := FrameHeader{
					Version: FrameVersion,
					Flags:   FrameFlagCompressed,
					K:       32,
					DictID:  dictID,
				}
				dst := make([]byte, len(payload), len(payload)+zstdDecodeFastSlack)
				gotCOW, err := cowDec.Decode(hdr, encoded, dst)
				if err != nil {
					t.Fatalf("COWBoundedDecoder.Decode(dictFastDecode=false frame): %v", err)
				}
				if !bytes.Equal(gotCOW, payload) {
					t.Fatalf("COWBoundedDecoder.Decode mismatch")
				}
			})
		}
	}
}

func TestFramePreparerAndWriter_SetDictFastDecodeStateTransitions(t *testing.T) {
	dict, dictID := buildDenseTestDict(t, 1676)
	t.Cleanup(func() { EvictDictCodecs([]uint64{dictID}) })

	recs := []Record{
		{RID: 1, Value: bytes.Join(buildTestLeafDictSamples(4, 4096), nil)},
		{RID: 2, Value: bytes.Join(buildTestLeafDictSamples(4, 4096), nil)},
	}

	// FramePreparer transitions: default fastDecode=true -> false -> ResetForReuse -> true.
	fp := NewFramePreparer()
	fp.SetDictFrameEncoderOptions(zstd.SpeedBetterCompression, true)
	fp.SetDictCompactEncoder(true)
	fp.SetKeepPolicy(0, 0, 0)

	if _, stats, err := fp.PrepareFrame(dictID, dict, recs); err != nil || !stats.Kept {
		t.Fatalf("PrepareFrame(fastDecode=true): stats=%+v err=%v", stats, err)
	}
	if !fp.dictEncoderKey.dictFastDecode {
		t.Fatalf("expected default dictFastDecode=true, got key=%+v", fp.dictEncoderKey)
	}

	fp.SetDictFastDecode(false)
	if fp.dictEncoder != nil {
		t.Fatalf("SetDictFastDecode(false) did not release retained dict encoder")
	}
	if _, stats, err := fp.PrepareFrame(dictID, dict, recs); err != nil || !stats.Kept {
		t.Fatalf("PrepareFrame(fastDecode=false): stats=%+v err=%v", stats, err)
	}
	if fp.dictEncoderKey.dictFastDecode {
		t.Fatalf("expected dictFastDecode=false after SetDictFastDecode(false), got key=%+v", fp.dictEncoderKey)
	}

	fp.ResetForReuse()
	if fp.dictDisableFastDecode {
		t.Fatalf("ResetForReuse did not restore dictDisableFastDecode=false")
	}

	// Writer transitions: default fastDecode=true -> false.
	dir := t.TempDir()
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	w, err := NewWriter(filepath.Join(dir, "value-l0-000001.log"), fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	defer func() { _ = w.Close() }()
	w.SetDictFrameEncoderOptions(zstd.SpeedBetterCompression, true)
	w.SetKeepPolicy(0, 0, 0)

	if _, stats, err := w.AppendFrameWithStats(dictID, dict, recs); err != nil || !stats.Kept {
		t.Fatalf("Writer.AppendFrameWithStats(fastDecode=true): stats=%+v err=%v", stats, err)
	}
	if !w.dictEncoderKey.dictFastDecode {
		t.Fatalf("expected default Writer dictFastDecode=true, got key=%+v", w.dictEncoderKey)
	}

	w.SetDictFastDecode(false)
	if w.dictEncoder != nil {
		t.Fatalf("Writer.SetDictFastDecode(false) did not release retained dict encoder")
	}
	if _, stats, err := w.AppendFrameWithStats(dictID, dict, recs); err != nil || !stats.Kept {
		t.Fatalf("Writer.AppendFrameWithStats(fastDecode=false): stats=%+v err=%v", stats, err)
	}
	if w.dictEncoderKey.dictFastDecode {
		t.Fatalf("expected Writer dictFastDecode=false, got key=%+v", w.dictEncoderKey)
	}
}
