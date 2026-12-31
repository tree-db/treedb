package valuelog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"unsafe"

	"treedb.dev/engine/page"
	templ "treedb.dev/internal/template"
)

func TestSequentialReader_ParityAndZeroGroupedFrameCachePopulation(t *testing.T) {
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

	// Write a mix of grouped compressed frames (multiple records per frame),
	// grouped uncompressed frames, and singleton records.
	type rec struct {
		ptr  page.ValuePtr
		want []byte
	}
	var recs []rec
	rid := uint64(1)

	// 1. Grouped compressed frames (block-compressed, 4 records per frame, 5 frames = 20 records)
	w.SetBlockCompression(BlockCodecSnappy, true)
	var compressedPtrs []page.ValuePtr
	for frame := 0; frame < 5; frame++ {
		batch := make([]Record, 4)
		for i := range batch {
			payload := []byte(fmt.Sprintf("frame-%02d-rec-%02d-%s", frame, i, bytes.Repeat([]byte("compressible-wikipedia-text "), 40)))
			batch[i] = Record{RID: rid, Value: payload}
			rid++
		}
		ptrs, err := w.AppendFrame(0, nil, batch)
		if err != nil {
			t.Fatalf("AppendFrame(compressed %d): %v", frame, err)
		}
		for i, p := range ptrs {
			recs = append(recs, rec{ptr: p, want: batch[i].Value})
			if i == 0 {
				compressedPtrs = append(compressedPtrs, p)
			}
		}
	}

	// 2. Grouped uncompressed frames (4 records per frame, 2 frames = 8 records)
	w.SetBlockCompression(BlockCodecSnappy, false)
	for frame := 0; frame < 2; frame++ {
		batch := make([]Record, 4)
		for i := range batch {
			payload := []byte(fmt.Sprintf("raw-frame-%02d-rec-%02d-%s", frame, i, bytes.Repeat([]byte("uncompressed "), 16)))
			batch[i] = Record{RID: rid, Value: payload}
			rid++
		}
		ptrs, err := w.AppendFrame(0, nil, batch)
		if err != nil {
			t.Fatalf("AppendFrame(uncompressed %d): %v", frame, err)
		}
		for i, p := range ptrs {
			recs = append(recs, rec{ptr: p, want: batch[i].Value})
		}
	}

	// 3. Singleton records
	for i := 0; i < 4; i++ {
		payload := []byte(fmt.Sprintf("singleton-%02d-%s", i, bytes.Repeat([]byte("solo "), 20)))
		ptr, err := w.Append(0, nil, rid, payload)
		if err != nil {
			t.Fatalf("Append(singleton %d): %v", i, err)
		}
		rid++
		recs = append(recs, rec{ptr: ptr, want: payload})
	}

	if err := w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}

	// Verify the compressed batches actually selected on-disk frame encoding.
	rawFile, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	for i, p := range compressedPtrs {
		frameStart := int(p.Offset-valueLogRecordCRCPrefixBytes) + HeaderSize
		if frameStart+FrameHeaderSize > len(rawFile) || rawFile[frameStart+1]&frameFlagEncoded == 0 {
			t.Fatalf("compressed batch[%d] was not block-encoded on disk (flags=0x%x)", i, rawFile[frameStart+1])
		}
	}

	mgr, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	set := mgr.CurrentSet()
	defer mgr.Release(set)

	f := set.Files[fileID]
	if f == nil {
		t.Fatalf("missing file %d in set", fileID)
	}
	if f.groupedFrameCache.Load() != nil {
		t.Fatalf("expected nil groupedFrameCache before SequentialReader")
	}

	sr := set.NewSequentialReader()
	defer sr.Close()

	// Verify exact parity + non-aliasing append semantics across all records.
	var dst []byte
	var saved [][]byte
	for i, tc := range recs {
		prefix := []byte("pfx:")
		got, err := sr.ReadAppend(tc.ptr, append(dst[:0], prefix...))
		if err != nil {
			t.Fatalf("SequentialReader.ReadAppend[%d]: %v", i, err)
		}
		if !bytes.HasPrefix(got, prefix) {
			t.Fatalf("record[%d] lost dst prefix", i)
		}
		val := got[len(prefix):]
		if !bytes.Equal(val, tc.want) {
			t.Fatalf("record[%d] mismatch: got len=%d want len=%d", i, len(val), len(tc.want))
		}
		// Copy into an independent slice via ReadAppend(ptr, nil) and ensure
		// later reads do not mutate earlier returned slices.
		owned, err := sr.ReadAppend(tc.ptr, nil)
		if err != nil {
			t.Fatalf("SequentialReader.ReadAppend(nil)[%d]: %v", i, err)
		}
		saved = append(saved, owned)
	}
	for i, tc := range recs {
		if !bytes.Equal(saved[i], tc.want) {
			t.Fatalf("saved[%d] mutated by subsequent reads", i)
		}
	}

	// SequentialReader must NOT allocate or populate File's shared groupedFrameCache.
	if f.groupedFrameCache.Load() != nil {
		t.Fatalf("groupedFrameCache unexpectedly initialized by SequentialReader")
	}

	// Verify Close releases internal buffers cleanly.
	sr.Close()
	if sr.frameBuf != nil || sr.rawScratch != nil || sr.hasFrame {
		t.Fatalf("Close did not release SequentialReader buffers")
	}
}

func TestSequentialReader_CorruptMmapLengthHintReturnsErrCorrupt(t *testing.T) {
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
	w.SetBlockCompression(BlockCodecSnappy, true)
	batch := []Record{
		{RID: 1, Value: bytes.Repeat([]byte("corrupt-hint-test "), 32)},
		{RID: 2, Value: bytes.Repeat([]byte("second-record "), 32)},
	}
	ptrs, err := w.AppendFrame(0, nil, batch)
	if err != nil {
		t.Fatalf("AppendFrame: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Corrupt the on-disk record header's valueLen to extend far past the
	// file/mmap boundary while leaving ptr's valid shorter length hint intact.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	start := int(ptrs[0].Offset - valueLogRecordCRCPrefixBytes)
	binary.LittleEndian.PutUint32(raw[start+16:start+20], 1<<28)
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	mgr, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	set := mgr.CurrentSet()
	defer mgr.Release(set)

	sr := set.NewSequentialReader()
	defer sr.Close()

	_, err = sr.ReadAppend(ptrs[0], nil)
	if !errors.Is(err, ErrCorrupt) && !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("expected ErrCorrupt/ErrRecordTooLarge for corrupt header length, got %v", err)
	}
}

func TestSequentialReader_PoolScratchLifecycleAndZeroSteadyStateAllocs(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "value-l0-000001.log")
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}

	def := templ.TemplateDef{
		Kind: templ.TemplateAnchors,
		Anchors: [][]byte{
			[]byte(`{"collection":"docs","status":"ok","body":"`),
			[]byte(`","tail":"end-marker-0123456789"}`),
		},
	}
	defBytes, err := templ.EncodeTemplateDef(def, templ.Config{})
	if err != nil {
		t.Fatalf("EncodeTemplateDef: %v", err)
	}
	tmplPayload, err := templ.EncodePayload(7, [][]byte{
		[]byte("lead-"),
		bytes.Repeat([]byte("template-body-chunk-"), 24),
		[]byte("-tail"),
	})
	if err != nil {
		t.Fatalf("EncodePayload: %v", err)
	}
	wantTmplDecoded, err := templ.DecodePayloadAppend(nil, tmplPayload, func(id uint64) (templ.TemplateDef, error) {
		if id != 7 {
			return templ.TemplateDef{}, fmt.Errorf("unexpected template id %d", id)
		}
		return def, nil
	}, templ.DecodeOptions{DefCacheSize: 16})
	if err != nil {
		t.Fatalf("DecodePayloadAppend: %v", err)
	}

	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	rid := uint64(1)

	// 1. Small encoded grouped frame (~4 KiB raw).
	w.SetBlockCompression(BlockCodecSnappy, true)
	smallEncodedBatch := make([]Record, 4)
	for i := range smallEncodedBatch {
		smallEncodedBatch[i] = Record{
			RID:   rid,
			Value: []byte(fmt.Sprintf("small-enc-%02d-%s", i, bytes.Repeat([]byte("compressible-alpha "), 60))),
		}
		rid++
	}
	smallEncodedPtrs, err := w.AppendFrame(0, nil, smallEncodedBatch)
	if err != nil {
		t.Fatalf("AppendFrame(small encoded): %v", err)
	}

	// 2. Large encoded grouped frame (~32 KiB raw) to test growing scratch reuse.
	largeEncodedBatch := make([]Record, 4)
	for i := range largeEncodedBatch {
		largeEncodedBatch[i] = Record{
			RID:   rid,
			Value: []byte(fmt.Sprintf("large-enc-%02d-%s", i, bytes.Repeat([]byte("compressible-omega-payload "), 320))),
		}
		rid++
	}
	largeEncodedPtrs, err := w.AppendFrame(0, nil, largeEncodedBatch)
	if err != nil {
		t.Fatalf("AppendFrame(large encoded): %v", err)
	}

	// 3. Unencoded grouped frame (~12 KiB raw).
	w.SetBlockCompression(BlockCodecSnappy, false)
	unencodedBatch := make([]Record, 4)
	for i := range unencodedBatch {
		unencodedBatch[i] = Record{
			RID:   rid,
			Value: []byte(fmt.Sprintf("unenc-%02d-%s", i, bytes.Repeat([]byte("raw-unencoded-segment "), 140))),
		}
		rid++
	}
	unencodedPtrs, err := w.AppendFrame(0, nil, unencodedBatch)
	if err != nil {
		t.Fatalf("AppendFrame(unencoded): %v", err)
	}

	// 4. Template-encoded grouped frame (block-compressed).
	w.SetBlockCompression(BlockCodecSnappy, true)
	tmplBatch := make([]Record, 4)
	for i := range tmplBatch {
		tmplBatch[i] = Record{
			RID:   rid,
			Value: tmplPayload,
		}
		rid++
	}
	tmplPtrs, err := w.AppendFrame(0, nil, tmplBatch)
	if err != nil {
		t.Fatalf("AppendFrame(template): %v", err)
	}

	if err := w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}

	// Confirm encoded frames are compressed on disk and unencoded frame is raw.
	rawFile, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	checkFlag := func(name string, ptr page.ValuePtr, wantEncoded bool) {
		t.Helper()
		frameStart := int(ptr.Offset-valueLogRecordCRCPrefixBytes) + HeaderSize
		if frameStart+FrameHeaderSize > len(rawFile) {
			t.Fatalf("%s frame header out of range", name)
		}
		gotEncoded := rawFile[frameStart+1]&frameFlagEncoded != 0
		if gotEncoded != wantEncoded {
			t.Fatalf("%s frameFlagEncoded=%v want %v", name, gotEncoded, wantEncoded)
		}
	}
	checkFlag("smallEncoded", smallEncodedPtrs[0], true)
	checkFlag("largeEncoded", largeEncodedPtrs[0], true)
	checkFlag("unencoded", unencodedPtrs[0], false)
	checkFlag("template", tmplPtrs[0], true)

	mgr, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()
	mgr.SetTemplateLookup(func(id uint64) ([]byte, error) {
		if id != 7 {
			return nil, fmt.Errorf("unexpected template id %d", id)
		}
		return defBytes, nil
	}, templ.DecodeOptions{DefCacheSize: 16})

	set := mgr.CurrentSet()
	defer mgr.Release(set)
	f := set.Files[fileID]
	if f == nil {
		t.Fatalf("missing file %d", fileID)
	}

	// Verify Close() without ReadAppend and double Close() are safe & idempotent.
	emptySR := set.NewSequentialReader()
	emptySR.Close()
	emptySR.Close()

	// Verify mmap unencoded frame does not alias mmapData in sr.frameBuf.
	f.remapToFileSize()
	if mmapData, _ := f.mmapData.Load().([]byte); len(mmapData) > 0 {
		sr := set.NewSequentialReader()
		got, err := sr.ReadAppend(unencodedPtrs[0], nil)
		if err != nil {
			t.Fatalf("mmap ReadAppend(unencoded): %v", err)
		}
		if !bytes.Equal(got, unencodedBatch[0].Value) {
			t.Fatalf("mmap unencoded value mismatch")
		}
		if sliceAliasesBytes(mmapData, sr.frameBuf) {
			t.Fatalf("sr.frameBuf must not alias mmap backing")
		}
		sr.Close()
		sr.Close()
	}

	// Disable mmap to exercise rawScratch + frameBuf + tmplScratch together.
	f.mmapData.Store([]byte(nil))

	// Verify correctness, distinct backing arrays, growing frames, and double Close().
	sr := set.NewSequentialReader()
	dst := make([]byte, 0, 64<<10)
	var got []byte
	got, err = sr.ReadAppend(smallEncodedPtrs[0], dst[:0])
	if err != nil || !bytes.Equal(got, smallEncodedBatch[0].Value) {
		t.Fatalf("small encoded read failed: err=%v len=%d", err, len(got))
	}
	got, err = sr.ReadAppend(largeEncodedPtrs[0], dst[:0])
	if err != nil || !bytes.Equal(got, largeEncodedBatch[0].Value) {
		t.Fatalf("large encoded read failed: err=%v len=%d", err, len(got))
	}
	got, err = sr.ReadAppend(unencodedPtrs[0], dst[:0])
	if err != nil || !bytes.Equal(got, unencodedBatch[0].Value) {
		t.Fatalf("unencoded read failed: err=%v len=%d", err, len(got))
	}
	got, err = sr.ReadAppend(tmplPtrs[0], dst[:0])
	if err != nil || !bytes.Equal(got, wantTmplDecoded) {
		t.Fatalf("template read failed: err=%v len=%d want=%d", err, len(got), len(wantTmplDecoded))
	}
	if sliceAliasesBytes(sr.rawScratch, sr.frameBuf) {
		t.Fatalf("sr.rawScratch must not alias sr.frameBuf")
	}
	if sliceAliasesBytes(sr.frameBuf, sr.tmplScratch) {
		t.Fatalf("sr.frameBuf must not alias sr.tmplScratch")
	}
	if sliceAliasesBytes(sr.rawScratch, sr.tmplScratch) {
		t.Fatalf("sr.rawScratch must not alias sr.tmplScratch")
	}
	if sliceAliasesBytes(sr.frameBuf, got) || sliceAliasesBytes(sr.tmplScratch, got) || sliceAliasesBytes(sr.rawScratch, got) {
		t.Fatalf("returned dst must not alias SequentialReader internal scratch")
	}
	sr.Close()
	if sr.frameBuf != nil || sr.rawScratch != nil || sr.tmplScratch != nil || sr.hasFrame {
		t.Fatalf("Close did not nil SequentialReader scratch fields")
	}
	sr.Close()

	if raceEnabled {
		return
	}

	// Steady-state lifecycle allocation gates: repeated NewSequentialReader +
	// ReadAppend + Close must reuse pooled rawScratch/frameBuf/tmplScratch
	// with zero scratch allocations (allowing only small struct overhead if
	// SequentialReader escapes).
	checkSteadyState := func(name string, fn func(dst []byte) ([]byte, error)) {
		t.Helper()
		warmDst := make([]byte, 0, 64<<10)
		for i := 0; i < 4; i++ {
			var err error
			warmDst, err = fn(warmDst[:0])
			if err != nil {
				t.Fatalf("%s warmup[%d]: %v", name, i, err)
			}
		}
		res := testing.Benchmark(func(b *testing.B) {
			buf := make([]byte, 0, 64<<10)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var err error
				buf, err = fn(buf[:0])
				if err != nil {
					b.Fatalf("%s: %v", name, err)
				}
			}
		})
		// Allow for Go size-class rounding of the SequentialReader struct itself
		// plus small stack-escaped headerBuf, while strictly rejecting any
		// per-lifecycle rawScratch/frameBuf/tmplScratch allocation.
		maxAllowed := int64(unsafe.Sizeof(SequentialReader{})) + 1024
		if bpo := res.AllocedBytesPerOp(); bpo > maxAllowed {
			t.Fatalf("%s allocated %d B/op (%d allocs/op), want <= %d B/op (0 scratch allocs)", name, bpo, res.AllocsPerOp(), maxAllowed)
		}
	}

	checkSteadyState("encoded_pread", func(buf []byte) ([]byte, error) {
		r := set.NewSequentialReader()
		out, err := r.ReadAppend(largeEncodedPtrs[0], buf)
		r.Close()
		return out, err
	})
	checkSteadyState("unencoded_pread", func(buf []byte) ([]byte, error) {
		r := set.NewSequentialReader()
		out, err := r.ReadAppend(unencodedPtrs[0], buf)
		r.Close()
		return out, err
	})
	checkSteadyState("growing_encoded_pread", func(buf []byte) ([]byte, error) {
		r := set.NewSequentialReader()
		out, err := r.ReadAppend(smallEncodedPtrs[0], buf)
		if err == nil {
			out, err = r.ReadAppend(largeEncodedPtrs[0], out[:0])
		}
		r.Close()
		return out, err
	})
	checkSteadyState("template_encoded_pread", func(buf []byte) ([]byte, error) {
		r := set.NewSequentialReader()
		out, err := r.ReadAppend(tmplPtrs[0], buf)
		r.Close()
		return out, err
	})
}

func BenchmarkSequentialReaderGroupedLifecycle(b *testing.B) {
	dir := b.TempDir()
	path := filepath.Join(dir, "value-l0-000001.log")
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		b.Fatalf("EncodeFileID: %v", err)
	}

	w, err := NewWriter(path, fileID)
	if err != nil {
		b.Fatalf("NewWriter: %v", err)
	}
	rid := uint64(1)

	w.SetBlockCompression(BlockCodecSnappy, true)
	encodedBatch := make([]Record, 4)
	for i := range encodedBatch {
		encodedBatch[i] = Record{
			RID:   rid,
			Value: []byte(fmt.Sprintf("bench-enc-%02d-%s", i, bytes.Repeat([]byte("compressible-wikipedia-text "), 256))),
		}
		rid++
	}
	encodedPtrs, err := w.AppendFrame(0, nil, encodedBatch)
	if err != nil {
		b.Fatalf("AppendFrame(encoded): %v", err)
	}

	w.SetBlockCompression(BlockCodecSnappy, false)
	unencodedBatch := make([]Record, 4)
	for i := range unencodedBatch {
		unencodedBatch[i] = Record{
			RID:   rid,
			Value: []byte(fmt.Sprintf("bench-raw-%02d-%s", i, bytes.Repeat([]byte("uncompressed-record-payload "), 128))),
		}
		rid++
	}
	unencodedPtrs, err := w.AppendFrame(0, nil, unencodedBatch)
	if err != nil {
		b.Fatalf("AppendFrame(unencoded): %v", err)
	}

	if err := w.Flush(); err != nil {
		b.Fatalf("Flush: %v", err)
	}
	if err := w.Close(); err != nil {
		b.Fatalf("Close writer: %v", err)
	}

	mgr, err := NewManager(dir)
	if err != nil {
		b.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	set := mgr.CurrentSet()
	defer mgr.Release(set)
	f := set.Files[fileID]
	if f == nil {
		b.Fatalf("missing file %d", fileID)
	}

	runBench := func(b *testing.B, ptr page.ValuePtr) {
		dst := make([]byte, 0, 64<<10)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			sr := set.NewSequentialReader()
			out, err := sr.ReadAppend(ptr, dst[:0])
			if err != nil {
				b.Fatalf("ReadAppend: %v", err)
			}
			dst = out
			sr.Close()
		}
	}

	f.remapToFileSize()
	b.Run("encoded_mmap", func(b *testing.B) {
		runBench(b, encodedPtrs[0])
	})
	b.Run("unencoded_mmap", func(b *testing.B) {
		runBench(b, unencodedPtrs[0])
	})

	// Disable mmap to benchmark the pread fallback path (rawScratch + frameBuf).
	f.mmapData.Store([]byte(nil))
	b.Run("encoded_pread", func(b *testing.B) {
		runBench(b, encodedPtrs[0])
	})
	b.Run("unencoded_pread", func(b *testing.B) {
		runBench(b, unencodedPtrs[0])
	})
}

func TestSequentialReader_ExpandingTemplatesZeroSteadyStateAllocs(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "value-l0-000001.log")
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}

	// 1. Highly expanding Anchor template: ~20-byte encoded payload -> 24 KiB decoded.
	anchorDef := templ.TemplateDef{
		Kind: templ.TemplateAnchors,
		Anchors: [][]byte{
			bytes.Repeat([]byte("A"), 12<<10),
			bytes.Repeat([]byte("B"), 12<<10),
		},
	}
	anchorDefBytes, err := templ.EncodeTemplateDef(anchorDef, templ.Config{
		MaxAnchorLen:        16 << 10,
		MaxAnchorBytesTotal: 32 << 10,
	})
	if err != nil {
		t.Fatalf("EncodeTemplateDef(anchor): %v", err)
	}
	anchorPayload, err := templ.EncodePayload(11, [][]byte{[]byte("g0"), []byte("g1"), []byte("g2")})
	if err != nil {
		t.Fatalf("EncodePayload(anchor): %v", err)
	}
	wantAnchor, err := templ.DecodePayloadAppend(nil, anchorPayload, func(id uint64) (templ.TemplateDef, error) {
		return anchorDef, nil
	}, templ.DecodeOptions{DefCacheSize: 16})
	if err != nil {
		t.Fatalf("DecodePayloadAppend(anchor): %v", err)
	}

	// 2. Highly expanding Mask template: ~3 KiB encoded payload -> 24 KiB decoded.
	maskBase := bytes.Repeat([]byte("M"), 24<<10)
	maskBits := make([]byte, (len(maskBase)+7)/8)
	maskBits[0] = 0x01
	maskDef := templ.TemplateDef{
		Kind: templ.TemplateMask,
		Base: maskBase,
		Mask: maskBits,
	}
	maskDefBytes, err := templ.EncodeTemplateDef(maskDef, templ.Config{})
	if err != nil {
		t.Fatalf("EncodeTemplateDef(mask): %v", err)
	}
	maskPayload, err := templ.EncodeMaskPayload(12, maskBits, []byte{'Z'})
	if err != nil {
		t.Fatalf("EncodeMaskPayload: %v", err)
	}
	wantMask, err := templ.DecodePayloadAppend(nil, maskPayload, func(id uint64) (templ.TemplateDef, error) {
		return maskDef, nil
	}, templ.DecodeOptions{DefCacheSize: 16})
	if err != nil {
		t.Fatalf("DecodePayloadAppend(mask): %v", err)
	}

	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetBlockCompression(BlockCodecSnappy, true)
	anchorPtrs, err := w.AppendFrame(0, nil, []Record{
		{RID: 1, Value: anchorPayload},
		{RID: 2, Value: anchorPayload},
	})
	if err != nil {
		t.Fatalf("AppendFrame(anchor): %v", err)
	}
	maskPtrs, err := w.AppendFrame(0, nil, []Record{
		{RID: 3, Value: maskPayload},
		{RID: 4, Value: maskPayload},
	})
	if err != nil {
		t.Fatalf("AppendFrame(mask): %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}

	mgr, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()
	mgr.SetTemplateLookup(func(id uint64) ([]byte, error) {
		switch id {
		case 11:
			return anchorDefBytes, nil
		case 12:
			return maskDefBytes, nil
		default:
			return nil, fmt.Errorf("unexpected template id %d", id)
		}
	}, templ.DecodeOptions{DefCacheSize: 16})

	set := mgr.CurrentSet()
	defer mgr.Release(set)
	f := set.Files[fileID]
	if f == nil {
		t.Fatalf("missing file %d", fileID)
	}
	f.mmapData.Store([]byte(nil))

	checkCase := func(name string, ptr page.ValuePtr, want []byte) {
		t.Helper()
		dst := make([]byte, 0, len(want)+64)
		for i := 0; i < 4; i++ {
			sr := set.NewSequentialReader()
			got, err := sr.ReadAppend(ptr, dst[:0])
			if err != nil {
				sr.Close()
				t.Fatalf("%s warmup[%d]: %v", name, i, err)
			}
			if !bytes.Equal(got, want) {
				sr.Close()
				t.Fatalf("%s warmup[%d] mismatch: got len=%d want len=%d", name, i, len(got), len(want))
			}
			dst = got
			sr.Close()
		}
		if raceEnabled {
			return
		}
		res := testing.Benchmark(func(b *testing.B) {
			buf := make([]byte, 0, len(want)+64)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sr := set.NewSequentialReader()
				var err error
				buf, err = sr.ReadAppend(ptr, buf[:0])
				if err != nil {
					sr.Close()
					b.Fatalf("%s: %v", name, err)
				}
				sr.Close()
			}
		})
		maxAllowed := int64(unsafe.Sizeof(SequentialReader{})) + 1024
		if bpo := res.AllocedBytesPerOp(); bpo > maxAllowed {
			t.Fatalf("%s allocated %d B/op (%d allocs/op), want <= %d B/op (0 scratch allocs)", name, bpo, res.AllocsPerOp(), maxAllowed)
		}
	}

	checkCase("expanding_anchor_template", anchorPtrs[0], wantAnchor)
	checkCase("expanding_mask_template", maskPtrs[0], wantMask)
}

func TestSequentialReader_CodecAwareFrameBufSizingAnd4MiBPoolCutoff(t *testing.T) {
	// 1. Direct codec-aware sizing checks at class boundaries and 4 MiB cutoff.
	const raw256K = 256 << 10
	const raw4M = maxLargeDecodeScratchKeep

	snappyFrame := FrameHeader{Version: FrameVersion, Flags: FrameFlagCompressed, Reserved: uint8(BlockCodecSnappy)}
	if got := sequentialFrameBufCap(snappyFrame, raw256K); got != raw256K {
		t.Fatalf("snappy 256KiB cap = %d, want %d (must not spill to 512KiB class)", got, raw256K)
	}
	lz4Frame := FrameHeader{Version: FrameVersion, Flags: FrameFlagCompressed, Reserved: uint8(BlockCodecLZ4)}
	if got := sequentialFrameBufCap(lz4Frame, raw256K); got != raw256K {
		t.Fatalf("lz4 256KiB cap = %d, want %d", got, raw256K)
	}
	minlzFrame := FrameHeader{Version: FrameVersion, Flags: FrameFlagCompressed, Reserved: uint8(BlockCodecMinLZ)}
	if got := sequentialFrameBufCap(minlzFrame, raw256K); got != raw256K {
		t.Fatalf("minlz 256KiB cap = %d, want %d", got, raw256K)
	}
	bs4Frame := FrameHeader{Version: FrameVersion, Flags: FrameFlagCompressed, Reserved: uint8(BlockCodecZSTDByteSplit4)}
	if got := sequentialFrameBufCap(bs4Frame, raw256K); got != raw256K {
		t.Fatalf("bytesplit4 256KiB cap = %d, want %d", got, raw256K)
	}
	zstdFrame := FrameHeader{Version: FrameVersion, Flags: FrameFlagCompressed, Reserved: uint8(BlockCodecZSTD)}
	if got := sequentialFrameBufCap(zstdFrame, 32<<10); got != (32<<10)+zstdDecodeFastSlack {
		t.Fatalf("zstd 32KiB cap = %d, want %d", got, (32<<10)+zstdDecodeFastSlack)
	}
	if got := sequentialFrameBufCap(zstdFrame, raw4M); got != maxLargeDecodeScratchKeep {
		t.Fatalf("zstd 4MiB cap = %d, want %d (must stay within large pool cutoff)", got, maxLargeDecodeScratchKeep)
	}

	// 2. End-to-end SequentialReader checks for 256 KiB Snappy boundary and 4 MiB ZSTD cutoff.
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

	// 2a. Exactly 256 KiB raw grouped Snappy frame (4 x 64 KiB records).
	w.SetBlockCompression(BlockCodecSnappy, true)
	snappyBatch := make([]Record, 4)
	for i := range snappyBatch {
		snappyBatch[i] = Record{
			RID:   uint64(i + 1),
			Value: bytes.Repeat([]byte{byte('a' + i)}, 64<<10),
		}
	}
	snappyPtrs, err := w.AppendFrame(0, nil, snappyBatch)
	if err != nil {
		t.Fatalf("AppendFrame(256KiB snappy): %v", err)
	}

	// 2b. Exactly 4 MiB raw grouped ZSTD frame (4 x 1 MiB records).
	w.SetBlockCompression(BlockCodecZSTD, true)
	zstd4MBatch := make([]Record, 4)
	for i := range zstd4MBatch {
		zstd4MBatch[i] = Record{
			RID:   uint64(10 + i),
			Value: bytes.Repeat([]byte{byte('A' + i)}, 1<<20),
		}
	}
	zstd4MPtrs, err := w.AppendFrame(0, nil, zstd4MBatch)
	if err != nil {
		t.Fatalf("AppendFrame(4MiB zstd): %v", err)
	}

	if err := w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}

	mgr, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()
	set := mgr.CurrentSet()
	defer mgr.Release(set)
	f := set.Files[fileID]
	if f == nil {
		t.Fatalf("missing file %d", fileID)
	}
	f.remapToFileSize()

	// Verify 256 KiB Snappy frame uses exact 256 KiB pool class (not 512 KiB).
	srSnappy := set.NewSequentialReader()
	gotSnappy, err := srSnappy.ReadAppend(snappyPtrs[0], make([]byte, 0, 64<<10))
	if err != nil {
		srSnappy.Close()
		t.Fatalf("ReadAppend(256KiB snappy): %v", err)
	}
	if !bytes.Equal(gotSnappy, snappyBatch[0].Value) {
		srSnappy.Close()
		t.Fatalf("256KiB snappy value mismatch")
	}
	if cap(srSnappy.frameBuf) != raw256K {
		gotCap := cap(srSnappy.frameBuf)
		srSnappy.Close()
		t.Fatalf("256KiB snappy frameBuf cap = %d, want %d", gotCap, raw256K)
	}
	srSnappy.Close()

	// Verify 4 MiB ZSTD frame stays within maxLargeDecodeScratchKeep (4 MiB) and pools cleanly.
	srZSTD := set.NewSequentialReader()
	gotZSTD, err := srZSTD.ReadAppend(zstd4MPtrs[0], make([]byte, 0, 1<<20))
	if err != nil {
		srZSTD.Close()
		t.Fatalf("ReadAppend(4MiB zstd): %v", err)
	}
	if !bytes.Equal(gotZSTD, zstd4MBatch[0].Value) {
		srZSTD.Close()
		t.Fatalf("4MiB zstd value mismatch")
	}
	if cap(srZSTD.frameBuf) != maxLargeDecodeScratchKeep {
		gotCap := cap(srZSTD.frameBuf)
		srZSTD.Close()
		t.Fatalf("4MiB zstd frameBuf cap = %d, want %d", gotCap, maxLargeDecodeScratchKeep)
	}
	srZSTD.Close()

	if raceEnabled {
		return
	}

	// Prove 4 MiB ZSTD frame is reused from the large pool with 0 scratch allocs.
	res := testing.Benchmark(func(b *testing.B) {
		buf := make([]byte, 0, 1<<20)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			sr := set.NewSequentialReader()
			var err error
			buf, err = sr.ReadAppend(zstd4MPtrs[0], buf[:0])
			if err != nil {
				sr.Close()
				b.Fatalf("ReadAppend(4MiB zstd): %v", err)
			}
			sr.Close()
		}
	})
	// SequentialReader{} (4184 B) rounds up to Go's 4864 B size class, so
	// allow headroom for that size-class rounding plus occasional one-shot
	// zstd/pool refills on slower CI runners while still catching 4 MiB scratch
	// pool misses.
	maxAllowed := int64(unsafe.Sizeof(SequentialReader{})) + 2048
	if bpo := res.AllocedBytesPerOp(); bpo > maxAllowed {
		t.Fatalf("4MiB zstd lifecycle allocated %d B/op (%d allocs/op), want <= %d B/op (0 scratch allocs)", bpo, res.AllocsPerOp(), maxAllowed)
	}
}

func TestSequentialReader_ResetClearsSetAndPreventsStaleHits(t *testing.T) {
	// Write two independent value-log managers with the EXACT same fileID and
	// identical grouped frame layout (same start offset & record length) so a
	// stale cached frame across Reset would return wrong bytes.
	buildSet := func(tag byte) (*Manager, *Set, []page.ValuePtr, [][]byte) {
		dir := t.TempDir()
		fileID, err := EncodeFileID(0, 1)
		if err != nil {
			t.Fatalf("EncodeFileID: %v", err)
		}
		path := filepath.Join(dir, "value-l0-000001.log")
		w, err := NewWriter(path, fileID)
		if err != nil {
			t.Fatalf("NewWriter: %v", err)
		}
		w.SetBlockCompression(BlockCodecSnappy, true)
		batch := make([]Record, 4)
		wants := make([][]byte, 4)
		for i := range batch {
			val := bytes.Repeat([]byte{tag, byte('0' + i)}, 128)
			batch[i] = Record{RID: uint64(i + 1), Value: val}
			wants[i] = val
		}
		ptrs, err := w.AppendFrame(0, nil, batch)
		if err != nil {
			_ = w.Close()
			t.Fatalf("AppendFrame: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close writer: %v", err)
		}
		mgr, err := NewManager(dir)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		set := mgr.CurrentSet()
		return mgr, set, ptrs, wants
	}

	mgr1, set1, ptrs1, wants1 := buildSet('A')
	defer func() {
		mgr1.Release(set1)
		_ = mgr1.Close()
	}()
	mgr2, set2, ptrs2, wants2 := buildSet('B')
	defer func() {
		mgr2.Release(set2)
		_ = mgr2.Close()
	}()
	if ptrs1[0].FileID != ptrs2[0].FileID || ptrs1[0].Offset != ptrs2[0].Offset {
		t.Fatalf("expected identical (FileID, Offset) across sets: %+v vs %+v", ptrs1[0], ptrs2[0])
	}

	// Nil receiver must be safe.
	var nilSR *SequentialReader
	nilSR.Reset(set1)
	nilSR.Close()

	// Embedded value (zero heap alloc for the SequentialReader struct itself).
	var sr SequentialReader
	sr.Reset(set1)
	got1, err := sr.ReadAppend(ptrs1[0], nil)
	if err != nil {
		t.Fatalf("ReadAppend(set1): %v", err)
	}
	if !bytes.Equal(got1, wants1[0]) {
		t.Fatalf("set1 payload mismatch")
	}
	if !sr.hasFrame || sr.set != set1 {
		t.Fatalf("expected active frame and set1 bound, got hasFrame=%v set=%p", sr.hasFrame, sr.set)
	}

	// Close must clear r.set, hasFrame, and release all scratch buffers so
	// pooled readers never retain a *Set pointer and reject post-Close reads.
	sr.Close()
	if sr.set != nil || sr.hasFrame || sr.frameBuf != nil || sr.rawScratch != nil || sr.tmplScratch != nil {
		t.Fatalf("Close did not clear state: set=%p hasFrame=%v frameBuf=%v rawScratch=%v tmplScratch=%v",
			sr.set, sr.hasFrame, sr.frameBuf != nil, sr.rawScratch != nil, sr.tmplScratch != nil)
	}
	if _, err := sr.ReadAppend(ptrs1[0], nil); err == nil {
		t.Fatal("expected error reading from closed SequentialReader")
	}

	// Reset onto set2 (even directly from an active set1 frame) must clear
	// hasFrame and serve set2's bytes rather than stale set1 frame bytes.
	sr.Reset(set1)
	if _, err := sr.ReadAppend(ptrs1[1], nil); err != nil {
		t.Fatalf("re-read set1: %v", err)
	}
	if !sr.hasFrame {
		t.Fatal("expected hasFrame=true before Reset(set2)")
	}
	sr.Reset(set2)
	if sr.hasFrame || sr.set != set2 || sr.frameBuf != nil || sr.rawScratch != nil || sr.tmplScratch != nil {
		t.Fatalf("Reset(set2) did not clear prior frame/buffers: hasFrame=%v set=%p", sr.hasFrame, sr.set)
	}
	for i := range ptrs2 {
		got2, err := sr.ReadAppend(ptrs2[i], nil)
		if err != nil {
			t.Fatalf("ReadAppend(set2[%d]): %v", i, err)
		}
		if !bytes.Equal(got2, wants2[i]) {
			t.Fatalf("set2[%d] payload mismatch (stale frame hit?)", i)
		}
	}
	sr.Close()
	if sr.set != nil {
		t.Fatal("final Close did not clear sr.set")
	}
}
