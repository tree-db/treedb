package caching

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/valuelog"
)

func TestCOWWorkspace_DictLZ4DecodesWithoutZSTDAlloc(t *testing.T) {
	pattern := []byte(`{"tenant":"acme-corp","region":"us-east-1","service":"billing","event":"invoice_paid","currency":"USD","status":"settled","tier":"enterprise"}`)
	rawDict := make([]byte, 32<<10)
	for off := 0; off < len(rawDict); {
		off += copy(rawDict[off:], pattern)
	}
	rawDict[0], rawDict[1], rawDict[2], rawDict[3] = 'L', 'Z', '4', 'D'
	digest := sha256.Sum256(rawDict)
	dictID := binary.BigEndian.Uint64(digest[:8])

	recs := []valuelog.Record{
		{RID: 1, Value: append([]byte(nil), pattern...)},
		{RID: 2, Value: append([]byte(nil), pattern...)},
	}
	var buf bytes.Buffer
	w := valuelog.NewWriterWithSink(&buf, page.ValueLogFileID(1))
	w.SetDictCodec(valuelog.BlockCodecLZ4)
	w.SetEncodeSampleStride(0)
	ptrs := make([]page.ValuePtr, len(recs))
	if _, stats, err := w.AppendFrameWithStatsInto(dictID, rawDict, recs, ptrs); err != nil {
		t.Fatalf("AppendFrameWithStatsInto: %v", err)
	} else if !stats.Kept {
		t.Fatalf("expected dict_lz4 frame kept, stats=%+v", stats)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	segPath := filepath.Join(t.TempDir(), "dict_lz4.vlog")
	if err := os.WriteFile(segPath, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(segPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	limits := valuelog.COWReadLimits{MaxRecordBytes: 1 << 20, MaxRawBytes: 1 << 20, MaxValueBytes: 1 << 20}
	shape, err := valuelog.InspectCOWRecord(f, ptrs[0], limits)
	if err != nil {
		t.Fatalf("InspectCOWRecord: %v", err)
	}
	if !shape.Compressed || shape.DictID != dictID || shape.Codec != valuelog.BlockCodecLZ4 {
		t.Fatalf("unexpected shape: %+v", shape)
	}

	budget, err := memtable.NewCOWBudget(memtable.DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		budget.Close()
		if s := budget.Stats(); s.TotalBytes != 0 || s.ExternalLeases != 0 {
			t.Errorf("leaked budget: %+v", s)
		}
	}()
	sizes, err := valuelog.COWBoundedDecoderRetentionSizes(shape.RawBytes, shape.PayloadBytes(), max(shape.RawBytes, 2048))
	if err != nil {
		t.Fatal(err)
	}
	charge := memtable.COWAllocationCharge(sizes.OwnerWrapper) + memtable.COWAllocationCharge(sizes.RawBacking) + memtable.COWAllocationCharge(sizes.InputBacking)
	lease, err := budget.AcquireExternal(charge)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()

	dec, err := valuelog.NewCOWBoundedDictLZ4Decoder(shape.DictID, rawDict, &rawDict, sizes.RawBacking, sizes.InputBacking, lease, charge)
	if err != nil {
		t.Fatalf("NewCOWBoundedDictLZ4Decoder: %v", err)
	}
	defer dec.Close()

	got, err := valuelog.ReadCOWRecord(f, ptrs[0], shape, true, make([]byte, shape.PayloadBytes()), make([]byte, shape.RawBytes), make([]byte, shape.ValueBytes), dec.Decode)
	if err != nil {
		t.Fatalf("ReadCOWRecord: %v", err)
	}
	if !bytes.Equal(got, recs[0].Value) {
		t.Fatalf("round-trip mismatch: got %q want %q", got, recs[0].Value)
	}
}
