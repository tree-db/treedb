package valuelog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/node"
)

func buildTestOuterLeafPage(t testing.TB, inlineOnly bool, ptrs []page.ValuePtr) []byte {
	t.Helper()
	buf := make([]byte, page.PageSize)
	b := node.NewBuilderWithOptions(buf, page.PageTypeLeaf, node.BuilderOptions{
		LeafColumnar:          true,
		LeafPrefixCompression: true,
	})
	b.SetPageID(1)
	if inlineOnly {
		for i := 0; i < 4; i++ {
			k := []byte{byte('a' + i), byte('0' + i)}
			v := bytes.Repeat([]byte("inline-"), 12)
			if err := b.AddLeafEntry(k, v, node.FlagInline, page.ValuePtr{}); err != nil {
				t.Fatalf("AddLeafEntry inline: %v", err)
			}
		}
	} else {
		for i, ptr := range ptrs {
			k := []byte{byte('p'), byte(i / 256), byte(i % 256)}
			if err := b.AddLeafEntry(k, nil, node.FlagPointer, ptr); err != nil {
				t.Fatalf("AddLeafEntry ptr: %v", err)
			}
		}
		if err := b.AddLeafEntry([]byte("z_inline"), []byte("meta"), node.FlagInline, page.ValuePtr{}); err != nil {
			t.Fatalf("AddLeafEntry mixed inline: %v", err)
		}
	}
	b.Finish()
	return buf
}

func makeLeafVLogPath(t testing.TB) (string, string, uint32) {
	t.Helper()
	root := t.TempDir()
	leafDir := filepath.Join(root, "leaf_vlog")
	if err := os.MkdirAll(leafDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	fileID, err := EncodeFileID(ReservedLeafLogLaneID, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	return leafDir, SegmentPath(leafDir, fileID), fileID
}

func readFirstRecordHeaderAndBody(t testing.TB, path string) ([]byte, []byte, FrameHeader) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if len(raw) < HeaderSize+FrameHeaderSize {
		t.Fatalf("file too short: %d", len(raw))
	}
	valLen := binary.LittleEndian.Uint32(raw[16:20])
	body := raw[HeaderSize : HeaderSize+int(valLen)]
	fh := FrameHeader{
		Version:  body[0],
		Flags:    body[1],
		K:        body[2],
		Reserved: body[3],
		DictID:   binary.LittleEndian.Uint64(body[4:12]),
	}
	return raw[:HeaderSize], body, fh
}

func poisonFramePayloadAndFixCRC(t testing.TB, path string, offset int64) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	valLen := binary.LittleEndian.Uint32(data[offset+16 : offset+20])
	body := data[offset+HeaderSize : offset+HeaderSize+int64(valLen)]
	k := int(body[2])
	prefixLen := FrameHeaderSize + k*8 + (k+1)*4
	framePayload, _, err := splitFrameSummaryTrailer(body, prefixLen, body[1])
	if err != nil {
		t.Fatalf("splitFrameSummaryTrailer: %v", err)
	}
	if len(framePayload) == 0 {
		t.Fatal("empty frame payload")
	}
	framePayload[0] ^= 0xFF
	if len(framePayload) > 1 {
		framePayload[len(framePayload)-1] ^= 0xFF
	}
	sum := crc.Checksum(data[offset+4 : offset+HeaderSize+int64(valLen)])
	binary.LittleEndian.PutUint32(data[offset:offset+4], sum)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
}

func TestLeafFrameValuePtrSummary_InlineOnlyHasZeroOverhead(t *testing.T) {
	_, leafPath, fileID := makeLeafVLogPath(t)
	leaf := buildTestOuterLeafPage(t, true, nil)

	for _, enc := range []bool{false, true} {
		p := leafPath
		if enc {
			p = leafPath + ".enc"
		}
		w, err := NewWriter(p, fileID)
		if err != nil {
			t.Fatalf("NewWriter: %v", err)
		}
		w.SetBlockCompression(BlockCodecZSTD, true)
		if enc {
			w.SetCipher(newTestFrameCipher(t, 1, 0x31))
		}
		var dst [2]page.ValuePtr
		recs := []Record{{RID: 1, Value: leaf}, {RID: 2, Value: leaf}}
		if _, _, err := w.AppendFrameWithStatsInto(0, nil, recs, dst[:]); err != nil {
			t.Fatalf("AppendFrameWithStatsInto: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		_, _, fh := readFirstRecordHeaderAndBody(t, p)
		if fh.Flags&FrameFlagHasValuePtrSummary != 0 {
			t.Fatalf("enc=%v inline-only frame unexpectedly set FrameFlagHasValuePtrSummary: flags=0x%02x", enc, fh.Flags)
		}
	}

	plainInfo, _ := os.Stat(leafPath)
	encInfo, _ := os.Stat(leafPath + ".enc")
	if diff := encInfo.Size() - plainInfo.Size(); diff != crypto.FrameOverhead {
		t.Fatalf("inline-only leaf enc overhead=%d want exact %d", diff, crypto.FrameOverhead)
	}
}

func TestLeafFrameValuePtrSummary_PlainCompressedAndEncryptedRoundTripAndAllReaders(t *testing.T) {
	valFile1, _ := EncodeFileID(0, 10)
	valFile2, _ := EncodeFileID(0, 20)
	ptrA := page.ValuePtr{FileID: valFile1, Offset: 4096, Length: page.ValuePtrMarkGrouped(1234, 3)}
	ptrB := page.ValuePtr{FileID: valFile2, Offset: 8192, Length: 777}
	ptrC := page.ValuePtr{FileID: valFile2, Offset: 16384, Length: page.ValuePtrMarkGrouped(512, 0)}

	inlineLeaf := buildTestOuterLeafPage(t, true, nil)
	leaf1 := buildTestOuterLeafPage(t, false, []page.ValuePtr{ptrA, ptrB})
	leaf3 := buildTestOuterLeafPage(t, false, []page.ValuePtr{ptrC})

	for _, tc := range []struct {
		name       string
		compressed bool
		encrypted  bool
		compact    bool
	}{
		{name: "plain_raw"},
		{name: "plain_zstd", compressed: true},
		{name: "plain_zstd_compact", compressed: true, compact: true},
		{name: "enc_raw", encrypted: true},
		{name: "enc_zstd", compressed: true, encrypted: true},
		{name: "enc_zstd_compact", compressed: true, encrypted: true, compact: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			leafDir, leafPath, fileID := makeLeafVLogPath(t)
			var fc *crypto.FrameCipher
			if tc.encrypted {
				fc = newTestFrameCipher(t, 1, 0x42)
			}
			w, err := NewWriter(leafPath, fileID)
			if err != nil {
				t.Fatalf("NewWriter: %v", err)
			}
			if tc.compressed {
				w.SetBlockCompression(BlockCodecZSTD, true)
			}
			if fc != nil {
				w.SetCipher(fc)
			}

			pages := [][]byte{inlineLeaf, leaf1, inlineLeaf, leaf3}
			recs := make([]Record, len(pages))
			for i, pg := range pages {
				v := pg
				if tc.compact {
					comp, _, compErr := MaybeCompactLeafLogPayload(pg)
					if compErr != nil {
						t.Fatalf("MaybeCompactLeafLogPayload: %v", compErr)
					}
					v = comp
				}
				recs[i] = Record{RID: uint64(i + 1), Value: v}
			}
			dst := make([]page.ValuePtr, len(recs))
			ptrs, _, err := w.AppendFrameWithStatsInto(0, nil, recs, dst)
			if err != nil {
				t.Fatalf("AppendFrameWithStatsInto: %v", err)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			_, _, fh := readFirstRecordHeaderAndBody(t, leafPath)
			if fh.Flags&FrameFlagHasValuePtrSummary == 0 {
				t.Fatalf("expected FrameFlagHasValuePtrSummary set, got flags=0x%02x", fh.Flags)
			}

			mgr, err := NewManager(leafDir)
			if err != nil {
				t.Fatalf("NewManager: %v", err)
			}
			defer mgr.Close()
			if fc != nil {
				mgr.SetCipher(fc)
			}
			set := mgr.CurrentSetNoRefresh()
			defer mgr.Release(set)

			// 1) Read via Manager (tests Read / ReadAppend / mmap / manager paths).
			for i, ptr := range ptrs {
				got, err := mgr.Read(ptr)
				if err != nil {
					t.Fatalf("mgr.Read(%d): %v", i, err)
				}
				if !bytes.Equal(got, pages[i]) {
					t.Fatalf("mgr.Read(%d) bytes mismatch", i)
				}
			}

			// 2) Read via SequentialReader.
			seq := set.NewSequentialReader()
			defer seq.Close()
			for i, ptr := range ptrs {
				got, err := seq.ReadAppend(ptr, nil)
				if err != nil {
					t.Fatalf("seq.ReadAppend(%d): %v", i, err)
				}
				if !bytes.Equal(got, pages[i]) {
					t.Fatalf("seq.ReadAppend(%d) bytes mismatch", i)
				}
			}

			// 3) Read via ReadUnsafeAppendBatchWithWindow (tests read_grouped_batch.go).
			batchDst := make([][]byte, len(ptrs))
			var win ReadAheadWindow
			batchOut, err := set.ReadUnsafeAppendBatchWithWindow(ptrs, batchDst, &win)
			if err != nil {
				t.Fatalf("ReadUnsafeAppendBatchWithWindow: %v", err)
			}
			for i := range ptrs {
				if !bytes.Equal(batchOut[i], pages[i]) {
					t.Fatalf("batch[%d] bytes mismatch", i)
				}
			}

			// 4) Read via DecodeFrame directly.
			_, body, _ := readFirstRecordHeaderAndBody(t, leafPath)
			decFH, _, offs, framePayload, err := DecodeFrame(body)
			if err != nil {
				t.Fatalf("DecodeFrame: %v", err)
			}
			if decFH.Flags&FrameFlagHasValuePtrSummary == 0 {
				t.Fatalf("DecodeFrame lost FrameFlagHasValuePtrSummary")
			}
			if !tc.compressed && !tc.encrypted && uint32(len(framePayload)) != offs[len(offs)-1] {
				t.Fatalf("DecodeFrame raw payload len=%d want %d", len(framePayload), offs[len(offs)-1])
			}

			// 5) Read via COW leaf reader.
			f := set.Files[fileID]
			limits := COWReadLimits{MaxRecordBytes: 1 << 20, MaxRawBytes: 1 << 20, MaxValueBytes: 1 << 20}
			shape, err := f.InspectCOWLeafRecord(ptrs[1], limits)
			if err != nil {
				t.Fatalf("InspectCOWLeafRecord: %v", err)
			}
			var decFn COWDecodeFunc
			if tc.compressed {
				cowDec, err := NewCOWDecoder(0, nil, shape.RawBytes, shape.RecordBytes, COWZSTDWindowCap(shape.RawBytes), func(COWDecoderAllocationSizes) error { return nil })
				if err != nil {
					t.Fatalf("NewCOWDecoder: %v", err)
				}
				defer cowDec.Close()
				decFn = cowDec.Decode
			}
			payloadScratch := make([]byte, shape.RecordBytes)
			rawScratch := make([]byte, shape.RawBytes+zstdDecodeFastSlack)
			pageDst := make([]byte, page.PageSize)
			gotCOW, err := f.ReadCOWLeafPage(ptrs[1], shape, payloadScratch, rawScratch, pageDst, decFn)
			if err != nil {
				t.Fatalf("ReadCOWLeafPage: %v", err)
			}
			if !bytes.Equal(gotCOW, pages[1]) {
				t.Fatalf("ReadCOWLeafPage mismatch")
			}

			// 6) Verify zero-decompression summary projection EXACTLY matches!
			var summary LeafFrameValuePtrSummary
			has, err := set.ReadLeafFrameValuePtrSummary(ptrs[0], true, &summary)
			if err != nil {
				t.Fatalf("ReadLeafFrameValuePtrSummary: %v", err)
			}
			if !has {
				t.Fatal("expected hasSummary=true")
			}
			if len(summary.DistinctFileIDs) != 2 || summary.DistinctFileIDs[0] != valFile1 || summary.DistinctFileIDs[1] != valFile2 {
				t.Fatalf("DistinctFileIDs=%v want [%d %d]", summary.DistinctFileIDs, valFile1, valFile2)
			}
			if got := summary.SubIndexPtrs(0); len(got) != 0 {
				t.Fatalf("subIndex 0 expected 0 ptrs, got %v", got)
			}
			if got := summary.SubIndexPtrs(1); len(got) != 2 || got[0] != ptrA || got[1] != ptrB {
				t.Fatalf("subIndex 1 got=%v want [%v %v]", got, ptrA, ptrB)
			}
			if got := summary.SubIndexPtrs(2); len(got) != 0 {
				t.Fatalf("subIndex 2 expected 0 ptrs, got %v", got)
			}
			if got := summary.SubIndexPtrs(3); len(got) != 1 || got[0] != ptrC {
				t.Fatalf("subIndex 3 got=%v want [%v]", got, ptrC)
			}

			// 7) Poison the compressed/encrypted payload bytes (fixing outer CRC):
			// summary read MUST still succeed cleanly while payload decode fails!
			poisonFramePayloadAndFixCRC(t, leafPath, 0)
			// Reopen manager so cached decoded frames cannot mask a payload read.
			mgr2, err := NewManager(leafDir)
			if err != nil {
				t.Fatalf("NewManager(poisoned): %v", err)
			}
			defer mgr2.Close()
			if fc != nil {
				mgr2.SetCipher(fc)
			}
			set2 := mgr2.CurrentSetNoRefresh()
			defer mgr2.Release(set2)

			var sumPoison LeafFrameValuePtrSummary
			has, err = set2.ReadLeafFrameValuePtrSummary(ptrs[1], true, &sumPoison)
			if err != nil || !has {
				t.Fatalf("poisoned payload summary read failed: has=%v err=%v", has, err)
			}
			if got := sumPoison.SubIndexPtrs(1); len(got) != 2 || got[0] != ptrA || got[1] != ptrB {
				t.Fatalf("poisoned summary subIndex 1 mismatch: %v", got)
			}
			if fh.Flags&frameFlagEncoded != 0 {
				if _, err := mgr2.Read(ptrs[1]); err == nil {
					t.Fatalf("expected poisoned encoded payload read (flags=0x%02x) to fail", fh.Flags)
				}
			} else {
				got, err := mgr2.Read(ptrs[0])
				if err == nil && bytes.Equal(got, pages[0]) {
					t.Fatal("expected poisoned raw payload read to differ from original")
				}
			}
		})
	}
}

func TestLeafFrameValuePtrSummary_DomainSeparatedAADPreventsSplicing(t *testing.T) {
	_, leafPath, fileID := makeLeafVLogPath(t)
	fc := newTestFrameCipher(t, 1, 0x77)
	valFile1, _ := EncodeFileID(0, 5)
	leaf := buildTestOuterLeafPage(t, false, []page.ValuePtr{
		{FileID: valFile1, Offset: 1024, Length: page.ValuePtrMarkGrouped(300, 1)},
	})

	w, err := NewWriter(leafPath, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetCipher(fc)
	var dst [1]page.ValuePtr
	if _, _, err := w.AppendFrameWithStatsInto(0, nil, []Record{{RID: 1, Value: leaf}}, dst[:]); err != nil {
		t.Fatalf("AppendFrameWithStatsInto: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	_, body, _ := readFirstRecordHeaderAndBody(t, leafPath)
	prefixLen := FrameHeaderSize + 8 + 8
	framePayload, summaryEnv, err := splitFrameSummaryTrailer(body, prefixLen, body[1])
	if err != nil {
		t.Fatalf("splitFrameSummaryTrailer: %v", err)
	}

	// Splicing the summary AEAD envelope into the payload AAD domain MUST fail auth.
	var payloadAADBuf [16]byte
	payloadAAD := crypto.AppendValueLogAAD(payloadAADBuf[:0], fileID, 0)
	if _, err := fc.OpenFrame(nil, summaryEnv, payloadAAD); !errors.Is(err, crypto.ErrAuthFailed) {
		t.Fatalf("spliced summary into payload AAD err=%v want ErrAuthFailed", err)
	}

	// Splicing the payload AEAD envelope into the summary AAD domain MUST fail auth.
	var sumAADBuf [31]byte
	sumAAD := appendValueLogSummaryAAD(sumAADBuf[:0], fileID, 0)
	if _, err := fc.OpenFrame(nil, framePayload, sumAAD); !errors.Is(err, crypto.ErrAuthFailed) {
		t.Fatalf("spliced payload into summary AAD err=%v want ErrAuthFailed", err)
	}

	// Nonces must be distinct between payload and summary sub-envelopes.
	payloadNonce := framePayload[crypto.KeyIDSize : crypto.KeyIDSize+crypto.NonceSize]
	summaryNonce := summaryEnv[crypto.KeyIDSize : crypto.KeyIDSize+crypto.NonceSize]
	if bytes.Equal(payloadNonce, summaryNonce) {
		t.Fatal("payload and summary AEAD sub-envelopes reused identical nonce")
	}

	// Corrupting a summary envelope byte MUST fail auth.
	badSummary := append([]byte(nil), summaryEnv...)
	badSummary[len(badSummary)-1] ^= 0x01
	if _, err := fc.OpenFrame(nil, badSummary, sumAAD); !errors.Is(err, crypto.ErrAuthFailed) {
		t.Fatalf("tampered summary err=%v want ErrAuthFailed", err)
	}
}

func TestLeafFrameValuePtrSummary_EncryptedLZ4DictAndAppendEncodedFrameOne(t *testing.T) {
	valFile1, _ := EncodeFileID(0, 7)
	valFile2, _ := EncodeFileID(0, 9)
	ptrA := page.ValuePtr{FileID: valFile1, Offset: 4096, Length: page.ValuePtrMarkGrouped(256, 2)}
	ptrB := page.ValuePtr{FileID: valFile2, Offset: 8192, Length: 512}
	leaf := buildTestOuterLeafPage(t, false, []page.ValuePtr{ptrA, ptrB})
	fc := newTestFrameCipher(t, 1, 0x88)

	t.Run("encrypted_lz4_dict", func(t *testing.T) {
		leafDir, leafPath, fileID := makeLeafVLogPath(t)
		dictID := uint64(4242)
		dictBytes := append([]byte(nil), leaf[:2048]...)

		w, err := NewWriter(leafPath, fileID)
		if err != nil {
			t.Fatalf("NewWriter: %v", err)
		}
		w.SetDictCodec(BlockCodecLZ4)
		w.SetCipher(fc)
		w.SetKeepPolicy(1000, 0, 0)

		recs := []Record{{RID: 1, Value: leaf}, {RID: 2, Value: leaf}}
		var dst [2]page.ValuePtr
		ptrs, _, err := w.AppendFrameWithStatsInto(dictID, dictBytes, recs, dst[:])
		if err != nil {
			t.Fatalf("AppendFrameWithStatsInto(lz4 dict enc): %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		_, _, fh := readFirstRecordHeaderAndBody(t, leafPath)
		wantFlags := FrameFlagCompressed | FrameFlagEncrypted | FrameFlagHasValuePtrSummary
		if fh.Flags&wantFlags != wantFlags {
			t.Fatalf("flags=0x%02x want all of 0x%02x set", fh.Flags, wantFlags)
		}

		mgr, err := NewManager(leafDir)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer mgr.Close()
		mgr.SetCipher(fc)
		mgr.SetDictLookup(func(id uint64) ([]byte, error) {
			if id == dictID {
				return dictBytes, nil
			}
			return nil, ErrMissingDict
		})
		for i, ptr := range ptrs {
			got, err := mgr.Read(ptr)
			if err != nil {
				t.Fatalf("mgr.Read(%d): %v", i, err)
			}
			if !bytes.Equal(got, leaf) {
				t.Fatalf("mgr.Read(%d) mismatch", i)
			}
		}

		poisonFramePayloadAndFixCRC(t, leafPath, 0)
		mgr2, err := NewManager(leafDir)
		if err != nil {
			t.Fatalf("NewManager(poisoned): %v", err)
		}
		defer mgr2.Close()
		mgr2.SetCipher(fc)
		mgr2.SetDictLookup(func(id uint64) ([]byte, error) {
			if id == dictID {
				return dictBytes, nil
			}
			return nil, ErrMissingDict
		})
		set2 := mgr2.CurrentSetNoRefresh()
		defer mgr2.Release(set2)

		var summary LeafFrameValuePtrSummary
		has, err := set2.ReadLeafFrameValuePtrSummary(ptrs[0], true, &summary)
		if err != nil || !has {
			t.Fatalf("ReadLeafFrameValuePtrSummary failed: has=%v err=%v", has, err)
		}
		if got := summary.SubIndexPtrs(0); len(got) != 2 || got[0] != ptrA || got[1] != ptrB {
			t.Fatalf("summary subIndex 0 mismatch: %v", got)
		}
		if _, err := mgr2.Read(ptrs[0]); err == nil {
			t.Fatal("expected poisoned encrypted LZ4-dict payload read to fail")
		}
	})

	t.Run("encrypted_append_encoded_frame_one", func(t *testing.T) {
		leafDir, leafPath, fileID := makeLeafVLogPath(t)
		fp := NewFramePreparer()
		fp.SetBlockCompression(BlockCodecZSTD, true)
		fp.SetEmitLeafValuePtrSummary(true)

		body, _, err := fp.PrepareFrameInto(nil, 0, nil, []Record{{RID: 1, Value: leaf}})
		if err != nil {
			t.Fatalf("PrepareFrameInto: %v", err)
		}
		if body[1]&FrameFlagHasValuePtrSummary == 0 {
			t.Fatalf("prepared body missing FrameFlagHasValuePtrSummary: flags=0x%02x", body[1])
		}

		w, err := NewWriter(leafPath, fileID)
		if err != nil {
			t.Fatalf("NewWriter: %v", err)
		}
		w.SetCipher(fc)
		ptr, err := w.AppendEncodedFrameOne(body)
		if err != nil {
			t.Fatalf("AppendEncodedFrameOne: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		_, _, fh := readFirstRecordHeaderAndBody(t, leafPath)
		wantFlags := FrameFlagEncrypted | FrameFlagHasValuePtrSummary
		if fh.Flags&wantFlags != wantFlags {
			t.Fatalf("flags=0x%02x want all of 0x%02x set", fh.Flags, wantFlags)
		}

		mgr, err := NewManager(leafDir)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer mgr.Close()
		mgr.SetCipher(fc)
		got, err := mgr.Read(ptr)
		if err != nil {
			t.Fatalf("mgr.Read: %v", err)
		}
		if !bytes.Equal(got, leaf) {
			t.Fatal("mgr.Read mismatch")
		}

		poisonFramePayloadAndFixCRC(t, leafPath, 0)
		mgr2, err := NewManager(leafDir)
		if err != nil {
			t.Fatalf("NewManager(poisoned): %v", err)
		}
		defer mgr2.Close()
		mgr2.SetCipher(fc)
		set2 := mgr2.CurrentSetNoRefresh()
		defer mgr2.Release(set2)

		var summary LeafFrameValuePtrSummary
		has, err := set2.ReadLeafFrameValuePtrSummary(ptr, true, &summary)
		if err != nil || !has {
			t.Fatalf("ReadLeafFrameValuePtrSummary failed: has=%v err=%v", has, err)
		}
		if got := summary.SubIndexPtrs(0); len(got) != 2 || got[0] != ptrA || got[1] != ptrB {
			t.Fatalf("summary subIndex 0 mismatch: %v", got)
		}
		if _, err := mgr2.Read(ptr); err == nil {
			t.Fatal("expected poisoned encrypted AppendEncodedFrameOne payload read to fail")
		}
	})
}

func TestLeafFrameValuePtrSummary_SpillsCleanlyOver256PtrsAnd64Files(t *testing.T) {
	const (
		k          = 16
		ptrsPerKey = 24 // 16 * 24 = 384 > 256 stack ptrBuf
		numFiles   = 70 // > 64 stack fileBuf
	)
	fileIDs := make([]uint32, numFiles)
	for i := range fileIDs {
		id, err := EncodeFileID(0, uint32(100+i))
		if err != nil {
			t.Fatalf("EncodeFileID(%d): %v", i, err)
		}
		fileIDs[i] = id
	}
	records := make([]Record, k)
	wantPerSub := make([][]page.ValuePtr, k)
	for i := 0; i < k; i++ {
		ptrs := make([]page.ValuePtr, ptrsPerKey)
		for j := range ptrs {
			ptrs[j] = page.ValuePtr{
				FileID: fileIDs[(i*ptrsPerKey+j)%numFiles],
				Offset: uint64(4096 + (i*ptrsPerKey+j)*512),
				Length: page.ValuePtrMarkGrouped(512, uint8(j%16)),
			}
		}
		wantPerSub[i] = ptrs
		records[i] = Record{RID: uint64(i + 1), Value: buildTestOuterLeafPage(t, false, ptrs)}
	}
	encoded, ok := encodeLeafValuePtrSummaryTo(nil, records)
	if !ok || len(encoded) == 0 {
		t.Fatalf("encodeLeafValuePtrSummaryTo failed: ok=%v len=%d", ok, len(encoded))
	}
	var decoded LeafFrameValuePtrSummary
	if err := decodeLeafValuePtrSummary(k, encoded, &decoded); err != nil {
		t.Fatalf("decodeLeafValuePtrSummary: %v", err)
	}
	if len(decoded.DistinctFileIDs) != numFiles {
		t.Fatalf("DistinctFileIDs len=%d want %d", len(decoded.DistinctFileIDs), numFiles)
	}
	for i, gotID := range decoded.DistinctFileIDs {
		if gotID != fileIDs[i] {
			t.Fatalf("DistinctFileIDs[%d]=%d want %d", i, gotID, fileIDs[i])
		}
	}
	for i := 0; i < k; i++ {
		got := decoded.SubIndexPtrs(uint8(i))
		if len(got) != len(wantPerSub[i]) {
			t.Fatalf("sub %d len=%d want %d", i, len(got), len(wantPerSub[i]))
		}
		for j := range got {
			if got[j] != wantPerSub[i][j] {
				t.Fatalf("sub %d ptr[%d]=%v want %v", i, j, got[j], wantPerSub[i][j])
			}
		}
	}
}

func BenchmarkEncodeLeafValuePtrSummaryTo(b *testing.B) {
	fileIDs := make([]uint32, 4)
	for i := range fileIDs {
		id, err := EncodeFileID(0, uint32(10+i))
		if err != nil {
			b.Fatalf("EncodeFileID: %v", err)
		}
		fileIDs[i] = id
	}
	for _, k := range []int{8, 32} {
		b.Run(fmt.Sprintf("K=%d", k), func(b *testing.B) {
			records := make([]Record, k)
			for i := 0; i < k; i++ {
				ptrs := make([]page.ValuePtr, 8)
				for j := range ptrs {
					ptrs[j] = page.ValuePtr{
						FileID: fileIDs[(i+j)%len(fileIDs)],
						Offset: uint64(4096 + (i*8+j)*1024),
						Length: page.ValuePtrMarkGrouped(1024, uint8(j%8)),
					}
				}
				leaf := buildTestOuterLeafPage(b, false, ptrs)
				records[i] = Record{RID: uint64(i + 1), Value: leaf}
			}
			dst := make([]byte, 0, 8<<10)
			// Warm dst once to isolate internal allocations.
			out, ok := encodeLeafValuePtrSummaryTo(dst[:0], records)
			if !ok || len(out) == 0 {
				b.Fatalf("warmup encodeLeafValuePtrSummaryTo failed: ok=%v len=%d", ok, len(out))
			}
			dst = out[:0]

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out, ok = encodeLeafValuePtrSummaryTo(dst[:0], records)
				if !ok || len(out) == 0 {
					b.Fatalf("encodeLeafValuePtrSummaryTo failed: ok=%v len=%d", ok, len(out))
				}
				dst = out[:0]
			}
		})
	}
}

func w15e1WriteSummaryFrameFixture(tb testing.TB, k, ptrsPerLeaf, numFiles int, encrypted bool) (string, string, uint32, []page.ValuePtr, [][]page.ValuePtr, *crypto.FrameCipher, uint32) {
	tb.Helper()
	leafDir, leafPath, fileID := makeLeafVLogPath(tb)
	fileIDs := make([]uint32, numFiles)
	for i := range fileIDs {
		id, err := EncodeFileID(0, uint32(10+i))
		if err != nil {
			tb.Fatalf("EncodeFileID(%d): %v", i, err)
		}
		fileIDs[i] = id
	}
	var fc *crypto.FrameCipher
	if encrypted {
		fc = newTestFrameCipher(tb, 1, 0x5A)
	}
	w, err := NewWriter(leafPath, fileID)
	if err != nil {
		tb.Fatalf("NewWriter: %v", err)
	}
	w.SetBlockCompression(BlockCodecZSTD, true)
	if fc != nil {
		w.SetCipher(fc)
	}
	records := make([]Record, k)
	wantPerSub := make([][]page.ValuePtr, k)
	for i := 0; i < k; i++ {
		ptrs := make([]page.ValuePtr, ptrsPerLeaf)
		for j := range ptrs {
			ptrs[j] = page.ValuePtr{
				FileID: fileIDs[(i*ptrsPerLeaf+j)%numFiles],
				Offset: uint64(4096 + (i*ptrsPerLeaf+j)*1024),
				Length: page.ValuePtrMarkGrouped(1024, uint8(j%16)),
			}
		}
		wantPerSub[i] = ptrs
		leaf := buildTestOuterLeafPage(tb, false, ptrs)
		comp, _, compErr := MaybeCompactLeafLogPayload(leaf)
		if compErr != nil {
			tb.Fatalf("MaybeCompactLeafLogPayload: %v", compErr)
		}
		records[i] = Record{RID: uint64(i + 1), Value: comp}
	}
	dst := make([]page.ValuePtr, k)
	framePtrs, _, err := w.AppendFrameWithStatsInto(0, nil, records, dst)
	if err != nil {
		tb.Fatalf("AppendFrameWithStatsInto: %v", err)
	}
	if err := w.Close(); err != nil {
		tb.Fatalf("Close: %v", err)
	}
	_, body, fh := readFirstRecordHeaderAndBody(tb, leafPath)
	if fh.Flags&FrameFlagHasValuePtrSummary == 0 {
		tb.Fatalf("expected FrameFlagHasValuePtrSummary set, flags=0x%02x", fh.Flags)
	}
	trailerLen := binary.LittleEndian.Uint32(body[len(body)-valuePtrSummaryLenSize:])
	return leafDir, leafPath, fileID, framePtrs, wantPerSub, fc, trailerLen
}

func TestLeafFrameValuePtrSummary_W15E1_ReadAtFallbackAllocsLargeAndEncryptedParity(t *testing.T) {
	t.Run("stack_fast_path_zero_allocs", func(t *testing.T) {
		leafDir, _, fileID, framePtrs, wantPerSub, _, trailerLen := w15e1WriteSummaryFrameFixture(t, 8, 8, 4, false)
		if trailerLen == 0 || trailerLen > 4096 {
			t.Fatalf("expected <=4KiB trailer for stack fast path, got %d", trailerLen)
		}
		mgr, err := NewManager(leafDir)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer mgr.Close()
		set := mgr.CurrentSetNoRefresh()
		defer mgr.Release(set)
		f := set.Files[fileID]
		if data, _ := f.mmapData.Load().([]byte); data != nil {
			t.Fatalf("expected unmapped file for ReadAt fallback, got mapped len=%d", len(data))
		}

		var summary LeafFrameValuePtrSummary
		has, err := f.ReadLeafFrameValuePtrSummary(framePtrs[0], true, &summary)
		if err != nil || !has {
			t.Fatalf("warmup ReadLeafFrameValuePtrSummary: has=%v err=%v", has, err)
		}
		if data, _ := f.mmapData.Load().([]byte); data != nil {
			t.Fatalf("ReadLeafFrameValuePtrSummary unexpectedly mapped file: len=%d", len(data))
		}
		for sub := 0; sub < 8; sub++ {
			got := summary.SubIndexPtrs(uint8(sub))
			if len(got) != len(wantPerSub[sub]) {
				t.Fatalf("sub %d ptr count=%d want %d", sub, len(got), len(wantPerSub[sub]))
			}
			for j := range got {
				if got[j] != wantPerSub[sub][j] {
					t.Fatalf("sub %d ptr[%d]=%v want %v", sub, j, got[j], wantPerSub[sub][j])
				}
			}
		}

		if !raceEnabled {
			var probe [HeaderSize + FrameHeaderSize]byte
			rawReadAtAllocs := testing.AllocsPerRun(100, func() {
				if _, readErr := f.File.ReadAt(probe[:], 0); readErr != nil {
					t.Fatalf("probe ReadAt: %v", readErr)
				}
			})
			if runtime.GOOS != "windows" && rawReadAtAllocs != 0 {
				t.Fatalf("expected 0 stdlib ReadAt allocs on %s, got %.2f", runtime.GOOS, rawReadAtAllocs)
			}
			allocs := testing.AllocsPerRun(100, func() {
				ok, readErr := f.ReadLeafFrameValuePtrSummary(framePtrs[0], true, &summary)
				if readErr != nil || !ok {
					t.Fatalf("ReadLeafFrameValuePtrSummary: ok=%v err=%v", ok, readErr)
				}
			})
			if allocs > 3*rawReadAtAllocs {
				t.Fatalf("ReadLeafFrameValuePtrSummary ReadAt fallback (trailerLen=%d) allocs=%.2f want <= %.2f (3*rawReadAt=%.2f)", trailerLen, allocs, 3*rawReadAtAllocs, rawReadAtAllocs)
			}
		}
	})

	for _, tc := range []struct {
		name        string
		k           int
		ptrsPerLeaf int
		encrypted   bool
		minTrailer  uint32
		maxTrailer  uint32
	}{
		{name: "plain_over_4k_pooled", k: 32, ptrsPerLeaf: 16, encrypted: false, minTrailer: 4097, maxTrailer: 65536},
		{name: "encrypted_under_4k", k: 8, ptrsPerLeaf: 8, encrypted: true, minTrailer: 1, maxTrailer: 4096},
		{name: "encrypted_over_4k_pooled", k: 32, ptrsPerLeaf: 16, encrypted: true, minTrailer: 4097, maxTrailer: 65536},
		{name: "plain_over_64k_unpooled", k: 200, ptrsPerLeaf: 24, encrypted: false, minTrailer: 65537, maxTrailer: 1 << 20},
		{name: "encrypted_over_64k_unpooled", k: 200, ptrsPerLeaf: 24, encrypted: true, minTrailer: 65537, maxTrailer: 1 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			leafDir, leafPath, fileID, framePtrs, wantPerSub, fc, trailerLen := w15e1WriteSummaryFrameFixture(t, tc.k, tc.ptrsPerLeaf, 8, tc.encrypted)
			if trailerLen < tc.minTrailer || trailerLen > tc.maxTrailer {
				t.Fatalf("expected trailerLen in [%d, %d], got %d", tc.minTrailer, tc.maxTrailer, trailerLen)
			}

			// Poison the compressed/encrypted frame payload so only the trailer can succeed.
			poisonFramePayloadAndFixCRC(t, leafPath, 0)

			mgr, err := NewManager(leafDir)
			if err != nil {
				t.Fatalf("NewManager: %v", err)
			}
			defer mgr.Close()
			if fc != nil {
				mgr.SetCipher(fc)
			}
			set := mgr.CurrentSetNoRefresh()
			defer mgr.Release(set)
			f := set.Files[fileID]
			if data, _ := f.mmapData.Load().([]byte); data != nil {
				t.Fatalf("expected unmapped file for ReadAt fallback, got mapped len=%d", len(data))
			}

			// Exercise concurrent ReadAt summary reads across goroutines under -race.
			const workers = 4
			const iters = 16
			errCh := make(chan error, workers)
			var wg sync.WaitGroup
			for wIdx := 0; wIdx < workers; wIdx++ {
				wg.Add(1)
				go func(id int) {
					defer wg.Done()
					var sum LeafFrameValuePtrSummary
					for iter := 0; iter < iters; iter++ {
						ptr := framePtrs[(id+iter)%len(framePtrs)]
						has, readErr := f.ReadLeafFrameValuePtrSummary(ptr, true, &sum)
						if readErr != nil || !has {
							errCh <- fmt.Errorf("ReadLeafFrameValuePtrSummary: has=%v err=%w", has, readErr)
							return
						}
						for sub := 0; sub < tc.k; sub++ {
							got := sum.SubIndexPtrs(uint8(sub))
							if len(got) != len(wantPerSub[sub]) {
								errCh <- fmt.Errorf("sub %d len=%d want %d", sub, len(got), len(wantPerSub[sub]))
								return
							}
							for j := range got {
								if got[j] != wantPerSub[sub][j] {
									errCh <- fmt.Errorf("sub %d ptr[%d]=%v want %v", sub, j, got[j], wantPerSub[sub][j])
									return
								}
							}
						}
					}
				}(wIdx)
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				if err != nil {
					t.Fatal(err)
				}
			}
			if data, _ := f.mmapData.Load().([]byte); data != nil {
				t.Fatalf("ReadLeafFrameValuePtrSummary unexpectedly mapped file: len=%d", len(data))
			}
		})
	}
}

func BenchmarkReadLeafFrameValuePtrSummary_ReadAtFallback(b *testing.B) {
	for _, tc := range []struct {
		name        string
		k           int
		ptrsPerLeaf int
	}{
		{name: "Stack_K8_64Ptrs", k: 8, ptrsPerLeaf: 8},
		{name: "Pooled_K32_512Ptrs", k: 32, ptrsPerLeaf: 16},
	} {
		b.Run(tc.name, func(b *testing.B) {
			leafDir, _, fileID, framePtrs, _, _, _ := w15e1WriteSummaryFrameFixture(b, tc.k, tc.ptrsPerLeaf, 8, false)
			mgr, err := NewManager(leafDir)
			if err != nil {
				b.Fatalf("NewManager: %v", err)
			}
			defer mgr.Close()
			set := mgr.CurrentSetNoRefresh()
			defer mgr.Release(set)
			f := set.Files[fileID]
			if data, _ := f.mmapData.Load().([]byte); data != nil {
				b.Fatalf("expected unmapped file for ReadAt fallback, got mapped len=%d", len(data))
			}

			var summary LeafFrameValuePtrSummary
			has, err := f.ReadLeafFrameValuePtrSummary(framePtrs[0], true, &summary)
			if err != nil || !has {
				b.Fatalf("warmup ReadLeafFrameValuePtrSummary: has=%v err=%v", has, err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				has, err = f.ReadLeafFrameValuePtrSummary(framePtrs[0], true, &summary)
				if err != nil || !has {
					b.Fatalf("ReadLeafFrameValuePtrSummary: has=%v err=%v", has, err)
				}
			}
		})
	}
}
