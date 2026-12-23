package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/adaptive"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/node"
	"treedb.dev/internal/valuelog"
	"treedb.dev/readonly"
)

func buildSummaryTestLeafPage(t testing.TB, pageID uint64, entries []struct {
	key   []byte
	val   []byte
	ptr   page.ValuePtr
	isPtr bool
}) []byte {
	t.Helper()
	buf := make([]byte, page.PageSize)
	b := node.NewBuilderWithOptions(buf, page.PageTypeLeaf, node.BuilderOptions{
		LeafColumnar:          true,
		LeafPrefixCompression: true,
	})
	b.SetPageID(pageID)
	for _, e := range entries {
		if e.isPtr {
			if err := b.AddLeafEntry(e.key, nil, node.FlagPointer, e.ptr); err != nil {
				t.Fatalf("AddLeafEntry ptr %q: %v", e.key, err)
			}
		} else {
			if err := b.AddLeafEntry(e.key, e.val, node.FlagInline, page.ValuePtr{}); err != nil {
				t.Fatalf("AddLeafEntry inline %q: %v", e.key, err)
			}
		}
	}
	b.Finish()
	return buf
}

func testFrameCipher(t testing.TB, keyID uint32, fill byte) *crypto.FrameCipher {
	t.Helper()
	ring := testRing(t, keyID, fill)
	fc, err := crypto.NewFrameCipher(ring)
	if err != nil {
		t.Fatalf("NewFrameCipher: %v", err)
	}
	return fc
}

func testRing(t testing.TB, keyID uint32, fill byte) *crypto.StaticKeyRing {
	t.Helper()
	key := bytes.Repeat([]byte{fill}, 32)
	ring, err := crypto.NewStaticKeyRing(keyID, map[uint32][]byte{keyID: key})
	if err != nil {
		t.Fatalf("NewStaticKeyRing: %v", err)
	}
	return ring
}

// poisonLeafFramePayloadAndFixCRC corrupts the compressed/encrypted payload
// byte inside the grouped record at recOffset while preserving the frame
// header, prefix, summary trailer, and outer CRC32C. Any code path that tries
// to decrypt or decompress the leaf payload will fail immediately.
func poisonLeafFramePayloadAndFixCRC(t testing.TB, path string, recOffset int64) byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", path, err)
	}
	if recOffset < 0 || recOffset+valuelog.HeaderSize+valuelog.FrameHeaderSize > int64(len(data)) {
		t.Fatalf("recOffset %d out of range for %s (len=%d)", recOffset, path, len(data))
	}
	valLen := int(binary.LittleEndian.Uint32(data[recOffset+16 : recOffset+20]))
	body := data[recOffset+valuelog.HeaderSize : recOffset+valuelog.HeaderSize+int64(valLen)]
	flags := body[1]
	if flags&valuelog.FrameFlagHasValuePtrSummary == 0 {
		t.Fatalf("frame at %s@%d missing FrameFlagHasValuePtrSummary (flags=0x%02x)", path, recOffset, flags)
	}
	k := int(body[2])
	prefixLen := valuelog.FrameHeaderSize + k*8 + (k+1)*4
	trailerLen := int(binary.LittleEndian.Uint32(body[len(body)-4:]))
	payloadEnd := len(body) - 4 - trailerLen
	if payloadEnd <= prefixLen {
		t.Fatalf("empty payload at %s@%d (prefix=%d end=%d)", path, recOffset, prefixLen, payloadEnd)
	}
	body[prefixLen] ^= 0xFF
	if payloadEnd-prefixLen > 1 {
		body[payloadEnd-1] ^= 0xFF
	}
	sum := crc.Checksum(data[recOffset+4 : recOffset+valuelog.HeaderSize+int64(valLen)])
	binary.LittleEndian.PutUint32(data[recOffset:recOffset+4], sum)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("WriteFile(%s): %v", path, err)
	}
	return flags
}

func appendValueSeg(t testing.TB, dir string, fc *crypto.FrameCipher, seq uint32, key string, val []byte) (string, uint32, page.ValuePtr) {
	t.Helper()
	fileID, err := valuelog.EncodeFileID(0, seq)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	path := valuelog.SegmentPath(dir, fileID)
	w, err := valuelog.NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter(%s): %v", path, err)
	}
	if fc != nil {
		w.SetCipher(fc)
	}
	w.SetBlockCompression(valuelog.BlockCodecZSTD, true)
	ptr, err := w.Append(0, nil, uint64(seq), val)
	if err != nil {
		t.Fatalf("Append(%s): %v", key, err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close(%s): %v", path, err)
	}
	return path, fileID, ptr
}

func TestLeafFrameValuePtrSummary_PlainAndEncryptedZeroPayloadDecompression(t *testing.T) {
	for _, tc := range []struct {
		name      string
		encrypted bool
	}{
		{name: "plain"},
		{name: "encrypted", encrypted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{
				Dir:                        dir,
				Durability:                 DurabilityWALOffRelaxed,
				IndexOuterLeavesInValueLog: true,
			}
			opts.ValueLog.Compression = ValueLogCompressionOff
			opts.ValueLog.BlockCodec = ValueLogBlockZSTD
			opts.ValueLog.PointerThreshold = 256
			var fc *crypto.FrameCipher
			if tc.encrypted {
				ring := testRing(t, 1, 0x5A)
				fc = testFrameCipher(t, 1, 0x5A)
				opts.EncryptionKeyRing = ring
			}

			d, err := Open(opts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			// Wait: create initial empty DB committed so directory layout exists.
			if err := d.Close(); err != nil {
				t.Fatalf("initial Close: %v", err)
			}

			layout := resolveStorageLayout(dir)
			// Build 4 value_vlog segments:
			//   seg1, seg2 -> target rewrite segments (live!)
			//   seg3       -> untouched live segment (non-matching frame!)
			//   segDead    -> ONLY referenced by a DEAD sibling subIndex in Frame 1!
			valPayload1 := bytes.Repeat([]byte("alpha-value-payload-0123456789-"), 32)
			valPayload2 := bytes.Repeat([]byte("bravo-value-payload-0123456789-"), 32)
			valPayload3 := bytes.Repeat([]byte("charlie-value-payload-01234567-"), 32)
			valPayloadDead := bytes.Repeat([]byte("dead-sibling-payload-012345678-"), 32)

			seg1Path, seg1ID, ptr1 := appendValueSeg(t, layout.valueVLogDir, fc, 1, "k1", valPayload1)
			seg2Path, seg2ID, ptr2 := appendValueSeg(t, layout.valueVLogDir, fc, 2, "k2", valPayload2)
			seg3Path, seg3ID, ptr3 := appendValueSeg(t, layout.valueVLogDir, fc, 3, "k3", valPayload3)
			segDeadPath, segDeadID, ptrDead := appendValueSeg(t, layout.valueVLogDir, fc, 4, "kd", valPayloadDead)

			// Build grouped outer-leaf segment in leaf_vlog:
			// Frame 1 (K=3):
			//   sub0: live leaf referencing ptr1 (seg1) and ptr2 (seg2)
			//   sub1: DEAD sibling leaf referencing ptrDead (segDead) — NOT linked from internal node!
			//   sub2: live inline-only leaf (no value_vlog pointers)
			// Frame 2 (K=1):
			//   sub0: live leaf referencing ptr3 (seg3) ONLY (non-matching during rewrite of seg1, seg2)
			leafFileID, err := valuelog.EncodeFileID(valuelog.ReservedLeafLogLaneID, 1)
			if err != nil {
				t.Fatalf("EncodeFileID leaf: %v", err)
			}
			leafPath := valuelog.SegmentPath(layout.leafVLogDir, leafFileID)
			lw, err := valuelog.NewWriter(leafPath, leafFileID)
			if err != nil {
				t.Fatalf("NewWriter leaf: %v", err)
			}
			lw.SetBlockCompression(valuelog.BlockCodecZSTD, true)
			if fc != nil {
				lw.SetCipher(fc)
			}

			type leafEntry struct {
				key   []byte
				val   []byte
				ptr   page.ValuePtr
				isPtr bool
			}
			leafF1Sub0 := buildSummaryTestLeafPage(t, 100, []struct {
				key   []byte
				val   []byte
				ptr   page.ValuePtr
				isPtr bool
			}{
				{key: []byte("a_k1"), ptr: ptr1, isPtr: true},
				{key: []byte("b_k2"), ptr: ptr2, isPtr: true},
			})
			leafF1Sub1Dead := buildSummaryTestLeafPage(t, 101, []struct {
				key   []byte
				val   []byte
				ptr   page.ValuePtr
				isPtr bool
			}{
				{key: []byte("c_dead"), ptr: ptrDead, isPtr: true},
			})
			leafF1Sub2Inline := buildSummaryTestLeafPage(t, 102, []struct {
				key   []byte
				val   []byte
				ptr   page.ValuePtr
				isPtr bool
			}{
				{key: []byte("d_inline"), val: []byte("inline-value"), isPtr: false},
			})
			var f1Ptrs [3]page.ValuePtr
			if _, _, err := lw.AppendFrameWithStatsInto(0, nil, []valuelog.Record{
				{RID: 10, Value: leafF1Sub0},
				{RID: 11, Value: leafF1Sub1Dead},
				{RID: 12, Value: leafF1Sub2Inline},
			}, f1Ptrs[:]); err != nil {
				t.Fatalf("AppendFrame F1: %v", err)
			}

			leafF2Sub0 := buildSummaryTestLeafPage(t, 103, []struct {
				key   []byte
				val   []byte
				ptr   page.ValuePtr
				isPtr bool
			}{
				{key: []byte("e_k3"), ptr: ptr3, isPtr: true},
			})
			var f2Ptrs [1]page.ValuePtr
			if _, _, err := lw.AppendFrameWithStatsInto(0, nil, []valuelog.Record{
				{RID: 13, Value: leafF2Sub0},
			}, f2Ptrs[:]); err != nil {
				t.Fatalf("AppendFrame F2: %v", err)
			}

			// Frame 3: inline-only leaf (must NOT emit FrameFlagHasValuePtrSummary).
			leafF3Inline := buildSummaryTestLeafPage(t, 104, []struct {
				key   []byte
				val   []byte
				ptr   page.ValuePtr
				isPtr bool
			}{
				{key: []byte("f_inline"), val: []byte("only-inline"), isPtr: false},
			})
			var f3Ptrs [1]page.ValuePtr
			if _, _, err := lw.AppendFrameWithStatsInto(0, nil, []valuelog.Record{
				{RID: 14, Value: leafF3Inline},
			}, f3Ptrs[:]); err != nil {
				t.Fatalf("AppendFrame F3: %v", err)
			}
			if err := lw.Close(); err != nil {
				t.Fatalf("Close leaf: %v", err)
			}

			// Verify Frame 3 has NO summary flag (0 extra bytes on inline-only leaves).
			rawLeaf, err := os.ReadFile(leafPath)
			if err != nil {
				t.Fatalf("ReadFile leaf: %v", err)
			}
			f3Off := int64(f3Ptrs[0].Offset - 4)
			f3Flags := rawLeaf[f3Off+valuelog.HeaderSize+1]
			if f3Flags&valuelog.FrameFlagHasValuePtrSummary != 0 {
				t.Fatalf("inline-only leaf frame unexpectedly set summary flag: 0x%02x", f3Flags)
			}

			// Build root internal page pointing to live leaves ONLY (skipping F1 sub1 dead sibling!).
			d, err = Open(opts)
			if err != nil {
				t.Fatalf("reopen for root build: %v", err)
			}
			for _, seg := range []struct {
				path string
				id   uint32
			}{
				{seg1Path, seg1ID},
				{seg2Path, seg2ID},
				{seg3Path, seg3ID},
				{segDeadPath, segDeadID},
				{leafPath, leafFileID},
			} {
				if err := d.RegisterValueLogSegment(seg.path, seg.id); err != nil {
					t.Fatalf("RegisterValueLogSegment(%s): %v", seg.path, err)
				}
			}

			lp0, err := page.LeafLogPtrFromValuePtr(f1Ptrs[0])
			if err != nil {
				t.Fatalf("LeafLogPtr F1 sub0: %v", err)
			}
			lp2, err := page.LeafLogPtrFromValuePtr(f1Ptrs[2])
			if err != nil {
				t.Fatalf("LeafLogPtr F1 sub2: %v", err)
			}
			lp2 = lp2.WithKnownNoValuePtrs(true)
			lp3, err := page.LeafLogPtrFromValuePtr(f2Ptrs[0])
			if err != nil {
				t.Fatalf("LeafLogPtr F2 sub0: %v", err)
			}
			lp4, err := page.LeafLogPtrFromValuePtr(f3Ptrs[0])
			if err != nil {
				t.Fatalf("LeafLogPtr F3 sub0: %v", err)
			}
			lp4 = lp4.WithKnownNoValuePtrs(true)

			d.writeMu.Lock()
			idx := d.idx.Load()
			oldState := d.State()
			rootID, err := idx.allocator.AllocAppend()
			if err != nil {
				d.writeMu.Unlock()
				t.Fatalf("AllocAppend: %v", err)
			}
			rootBuf, err := idx.pager.GetForWrite(rootID)
			if err != nil {
				d.writeMu.Unlock()
				t.Fatalf("pager.GetForWrite: %v", err)
			}
			ib := node.NewBuilder(rootBuf, page.PageTypeInternal)
			ib.SetPageID(rootID)
			if err := ib.AddInternalChildRef([]byte("a_k1"), page.LeafLogChildRef(lp0)); err != nil {
				d.writeMu.Unlock()
				t.Fatalf("AddInternalChildRef lp0: %v", err)
			}
			if err := ib.AddInternalChildRef([]byte("d_inline"), page.LeafLogChildRef(lp2)); err != nil {
				d.writeMu.Unlock()
				t.Fatalf("AddInternalChildRef lp2: %v", err)
			}
			if err := ib.AddInternalChildRef([]byte("e_k3"), page.LeafLogChildRef(lp3)); err != nil {
				d.writeMu.Unlock()
				t.Fatalf("AddInternalChildRef lp3: %v", err)
			}
			if err := ib.AddInternalChildRef([]byte("f_inline"), page.LeafLogChildRef(lp4)); err != nil {
				d.writeMu.Unlock()
				t.Fatalf("AddInternalChildRef lp4: %v", err)
			}
			ib.FinishNoNode()
			var retired []uint64
			if oldState.RootPageID != 0 {
				retired = []uint64{oldState.RootPageID}
			}
			post, commitErr := d.finalizeCommitLockedWithOptions(rootID, oldState.SystemRootPageID, retired, true, adaptive.Metrics{}, nil, false, nil, nil, nil, finalizeCommitOptions{
				durableIndex:             idx,
				expectedBaseCommitSeq:    oldState.CommitSeq,
				hasExpectedBaseCommitSeq: true,
			})
			d.writeMu.Unlock()
			if commitErr != nil {
				t.Fatalf("finalizeCommitLockedWithOptions: %v", commitErr)
			}
			d.finalizeCommitPostWork(post)

			// Baseline: verify readonly reads plain DB cleanly before poisoning.
			if err := d.Close(); err != nil {
				t.Fatalf("Close before readonly: %v", err)
			}
			if !tc.encrypted {
				rdb, err := readonly.Open(readonly.Options{Dir: dir, VerifyChecksums: true})
				if err != nil {
					t.Fatalf("readonly.Open: %v", err)
				}
				for _, kv := range []struct {
					k string
					v []byte
				}{
					{"a_k1", valPayload1},
					{"b_k2", valPayload2},
					{"d_inline", []byte("inline-value")},
					{"e_k3", valPayload3},
					{"f_inline", []byte("only-inline")},
				} {
					got, err := rdb.Get([]byte(kv.k))
					if err != nil || !bytes.Equal(got, kv.v) {
						_ = rdb.Close()
						t.Fatalf("readonly.Get(%q) got=%dB err=%v want=%dB", kv.k, len(got), err, len(kv.v))
					}
				}
				if err := rdb.Close(); err != nil {
					t.Fatalf("readonly.Close: %v", err)
				}
			}

			// Poison BOTH Frame 1 and Frame 2 payloads on disk (preserving header/prefix/summary/CRC):
			// audits MUST succeed with 0 payload decompressions/decryptions!
			poisonLeafFramePayloadAndFixCRC(t, leafPath, int64(f1Ptrs[0].Offset-4))
			poisonLeafFramePayloadAndFixCRC(t, leafPath, int64(f2Ptrs[0].Offset-4))

			d, err = Open(opts)
			if err != nil {
				t.Fatalf("reopen poisoned: %v", err)
			}
			if err := d.RefreshValueLogSet(); err != nil {
				t.Fatalf("RefreshValueLogSet poisoned: %v", err)
			}

			snap := d.AcquireSnapshot()
			res, err := d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
				Collectors: maintenanceReachabilityValueLogRefCounts |
					maintenanceReachabilityValueLogLiveBytes,
			})
			closeNoErr(t, snap)
			if err != nil {
				t.Fatalf("poisoned maintenanceReachabilityScan failed (must use summary trailer with 0 payload decompressions!): %v", err)
			}
			if res.valueLogRefCounts[seg1ID] != 1 || res.valueLogRefCounts[seg2ID] != 1 || res.valueLogRefCounts[seg3ID] != 1 {
				t.Fatalf("unexpected live refcounts: seg1=%d seg2=%d seg3=%d",
					res.valueLogRefCounts[seg1ID], res.valueLogRefCounts[seg2ID], res.valueLogRefCounts[seg3ID])
			}
			if res.valueLogRefCounts[segDeadID] != 0 {
				t.Fatalf("dead sibling subIndex leaked into refcounts: segDead=%d want 0", res.valueLogRefCounts[segDeadID])
			}
			if res.outerLeafRecords != 2 {
				t.Fatalf("outerLeafRecords=%d want 2 (only live non-inline subIndexes)", res.outerLeafRecords)
			}

			liveByChunk, copyByFile, err := d.estimateValueLogLiveAndCopyBytesByChunk(context.Background(), 64<<10)
			if err != nil {
				t.Fatalf("poisoned estimateValueLogLiveAndCopyBytesByChunk failed: %v", err)
			}
			if copyByFile[seg1ID] == 0 || copyByFile[seg2ID] == 0 || copyByFile[seg3ID] == 0 {
				t.Fatalf("expected live copy bytes for seg1/seg2/seg3, got seg1=%d seg2=%d seg3=%d",
					copyByFile[seg1ID], copyByFile[seg2ID], copyByFile[seg3ID])
			}
			if copyByFile[segDeadID] != 0 {
				t.Fatalf("dead sibling segDead leaked into copyByFile: %d", copyByFile[segDeadID])
			}
			for ck, lv := range liveByChunk {
				if ck.fileID == segDeadID && lv != 0 {
					t.Fatalf("dead sibling segDead leaked into liveByChunk: %d", lv)
				}
			}

			chunkPlan, err := d.ValueLogRewriteChunkPlan(context.Background(), ValueLogRewriteOnlineOptions{
				MinSegmentStaleRatio: 0.01,
			}, 64<<10)
			if err != nil {
				t.Fatalf("poisoned ValueLogRewriteChunkPlan failed: %v", err)
			}
			if chunkPlan.BytesLive == 0 {
				t.Fatalf("expected chunkPlan.BytesLive > 0")
			}
			for _, ch := range chunkPlan.SourceChunks {
				if ch.FileID == segDeadID {
					t.Fatalf("dead sibling segDead appeared in chunk plan")
				}
			}
			if err := d.Close(); err != nil {
				t.Fatalf("Close after audit: %v", err)
			}

			// Now restore ONLY Frame 1 (which actually references seg1 & seg2) while keeping
			// Frame 2 (references seg3 ONLY) POISONED. ValueLogRewriteOnline targeting
			// [seg1ID, seg2ID] MUST succeed without ever decompressing/decrypting Frame 2!
			dir2 := t.TempDir()
			opts2 := opts
			opts2.Dir = dir2
			d2, err := Open(opts2)
			if err != nil {
				t.Fatalf("Open dir2: %v", err)
			}
			if err := d2.Close(); err != nil {
				t.Fatalf("Close dir2 init: %v", err)
			}
			layout2 := resolveStorageLayout(dir2)
			s1p, s1id, p1 := appendValueSeg(t, layout2.valueVLogDir, fc, 1, "k1", valPayload1)
			s2p, s2id, p2 := appendValueSeg(t, layout2.valueVLogDir, fc, 2, "k2", valPayload2)
			s3p, s3id, p3 := appendValueSeg(t, layout2.valueVLogDir, fc, 3, "k3", valPayload3)
			lfID2, _ := valuelog.EncodeFileID(valuelog.ReservedLeafLogLaneID, 1)
			lfPath2 := valuelog.SegmentPath(layout2.leafVLogDir, lfID2)
			lw2, err := valuelog.NewWriter(lfPath2, lfID2)
			if err != nil {
				t.Fatalf("NewWriter lf2: %v", err)
			}
			lw2.SetBlockCompression(valuelog.BlockCodecZSTD, true)
			if fc != nil {
				lw2.SetCipher(fc)
			}
			rf1 := buildSummaryTestLeafPage(t, 200, []struct {
				key   []byte
				val   []byte
				ptr   page.ValuePtr
				isPtr bool
			}{
				{key: []byte("a_k1"), ptr: p1, isPtr: true},
				{key: []byte("b_k2"), ptr: p2, isPtr: true},
			})
			rf2 := buildSummaryTestLeafPage(t, 201, []struct {
				key   []byte
				val   []byte
				ptr   page.ValuePtr
				isPtr bool
			}{
				{key: []byte("e_k3"), ptr: p3, isPtr: true},
			})
			var r1p [1]page.ValuePtr
			var r2p [1]page.ValuePtr
			if _, _, err := lw2.AppendFrameWithStatsInto(0, nil, []valuelog.Record{{RID: 20, Value: rf1}}, r1p[:]); err != nil {
				t.Fatalf("AppendFrame rf1: %v", err)
			}
			if _, _, err := lw2.AppendFrameWithStatsInto(0, nil, []valuelog.Record{{RID: 21, Value: rf2}}, r2p[:]); err != nil {
				t.Fatalf("AppendFrame rf2: %v", err)
			}
			if err := lw2.Close(); err != nil {
				t.Fatalf("Close lw2: %v", err)
			}
			// Poison ONLY rf2 (non-matching segment seg3)!
			poisonLeafFramePayloadAndFixCRC(t, lfPath2, int64(r2p[0].Offset-4))

			d2, err = Open(opts2)
			if err != nil {
				t.Fatalf("reopen dir2: %v", err)
			}
			defer closeNoErr(t, d2)
			for _, seg := range []struct {
				path string
				id   uint32
			}{
				{s1p, s1id},
				{s2p, s2id},
				{s3p, s3id},
				{lfPath2, lfID2},
			} {
				if err := d2.RegisterValueLogSegment(seg.path, seg.id); err != nil {
					t.Fatalf("RegisterValueLogSegment(%s): %v", seg.path, err)
				}
			}
			rwLeafLog2 := newRewriteWriter(layout2.valueVLogDir, 0, 0, 64<<20)
			rwLeafLog2.ConfigureLeafLog(layout2.leafVLogDir, rewriteLeafLogLaneID, 2)
			rwLeafLog2.cipher = d2.frameCipher
			rwLeafLog2.blockCompression = true
			d2.SetLeafPageLog(rwLeafLog2)
			defer func() {
				d2.SetLeafPageLog(nil)
				_ = rwLeafLog2.Close()
			}()
			rlp1, _ := page.LeafLogPtrFromValuePtr(r1p[0])
			rlp2, _ := page.LeafLogPtrFromValuePtr(r2p[0])
			d2.writeMu.Lock()
			idx2 := d2.idx.Load()
			oldState2 := d2.State()
			rid2, err := idx2.allocator.AllocAppend()
			if err != nil {
				d2.writeMu.Unlock()
				t.Fatalf("AllocAppend dir2: %v", err)
			}
			rb2, err := idx2.pager.GetForWrite(rid2)
			if err != nil {
				d2.writeMu.Unlock()
				t.Fatalf("GetForWrite dir2: %v", err)
			}
			ib2 := node.NewBuilder(rb2, page.PageTypeInternal)
			ib2.SetPageID(rid2)
			if err := ib2.AddInternalChildRef([]byte("a_k1"), page.LeafLogChildRef(rlp1)); err != nil {
				d2.writeMu.Unlock()
				t.Fatalf("AddInternalChildRef rlp1: %v", err)
			}
			if err := ib2.AddInternalChildRef([]byte("e_k3"), page.LeafLogChildRef(rlp2)); err != nil {
				d2.writeMu.Unlock()
				t.Fatalf("AddInternalChildRef rlp2: %v", err)
			}
			ib2.FinishNoNode()
			var retired2 []uint64
			if oldState2.RootPageID != 0 {
				retired2 = []uint64{oldState2.RootPageID}
			}
			post2, commitErr2 := d2.finalizeCommitLockedWithOptions(rid2, oldState2.SystemRootPageID, retired2, true, adaptive.Metrics{}, nil, false, nil, nil, nil, finalizeCommitOptions{
				durableIndex:             idx2,
				expectedBaseCommitSeq:    oldState2.CommitSeq,
				hasExpectedBaseCommitSeq: true,
			})
			d2.writeMu.Unlock()
			if commitErr2 != nil {
				t.Fatalf("finalizeCommitLockedWithOptions dir2: %v", commitErr2)
			}
			d2.finalizeCommitPostWork(post2)

			rwStats, err := d2.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
				SourceFileIDs: []uint32{s1id, s2id},
				BatchSize:     16,
			})
			if err != nil {
				t.Fatalf("ValueLogRewriteOnline with poisoned non-matching frame failed: %v", err)
			}
			if rwStats.ValueRecordsCopied != 2 {
				t.Fatalf("ValueRecordsCopied=%d want 2", rwStats.ValueRecordsCopied)
			}
			for _, kv := range []struct {
				k string
				v []byte
			}{
				{"a_k1", valPayload1},
				{"b_k2", valPayload2},
			} {
				got, err := d2.Get([]byte(kv.k))
				if err != nil || !bytes.Equal(got, kv.v) {
					t.Fatalf("d2.Get(%q) got=%dB err=%v want=%dB", kv.k, len(got), err, len(kv.v))
				}
			}
		})
	}
}

func BenchmarkValueLogRewriteOnline_1Of200Segments_OuterLeafDB(b *testing.B) {
	const (
		numSegments    = 200
		leavesPerFrame = 4
		entriesPerLeaf = 4
		valueBytes     = 1024
	)
	dir := b.TempDir()
	opts := Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		IndexOuterLeavesInValueLog: true,
	}
	opts.ValueLog.Compression = ValueLogCompressionOff
	opts.ValueLog.BlockCodec = ValueLogBlockZSTD
	opts.ValueLog.PointerThreshold = 256

	d, err := Open(opts)
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	if err := d.Close(); err != nil {
		b.Fatalf("Close init: %v", err)
	}
	layout := resolveStorageLayout(dir)

	valBase := bytes.Repeat([]byte("bench-outer-leaf-summary-value-"), (valueBytes/31)+1)[:valueBytes]
	segIDs := make([]uint32, numSegments)
	segPaths := make([]string, numSegments)
	leafRecs := make([]valuelog.Record, 0, leavesPerFrame)
	leafPtrs := make([]page.LeafLogPtr, 0, numSegments*entriesPerLeaf)
	leafMinKeys := make([][]byte, 0, numSegments*entriesPerLeaf)

	lfID, err := valuelog.EncodeFileID(valuelog.ReservedLeafLogLaneID, 1)
	if err != nil {
		b.Fatalf("EncodeFileID leaf: %v", err)
	}
	lfPath := valuelog.SegmentPath(layout.leafVLogDir, lfID)
	lw, err := valuelog.NewWriter(lfPath, lfID)
	if err != nil {
		b.Fatalf("NewWriter leaf: %v", err)
	}
	lw.SetBlockCompression(valuelog.BlockCodecZSTD, true)

	var rid uint64 = 1
	flushLeafFrame := func() {
		if len(leafRecs) == 0 {
			return
		}
		var out [leavesPerFrame]page.ValuePtr
		if _, _, err := lw.AppendFrameWithStatsInto(0, nil, leafRecs, out[:len(leafRecs)]); err != nil {
			b.Fatalf("AppendFrame leaf: %v", err)
		}
		for i := range leafRecs {
			lp, err := page.LeafLogPtrFromValuePtr(out[i])
			if err != nil {
				b.Fatalf("LeafLogPtrFromValuePtr: %v", err)
			}
			leafPtrs = append(leafPtrs, lp)
		}
		leafRecs = leafRecs[:0]
	}

	for s := 0; s < numSegments; s++ {
		segID, err := valuelog.EncodeFileID(0, uint32(s+1))
		if err != nil {
			b.Fatalf("EncodeFileID: %v", err)
		}
		segPath := valuelog.SegmentPath(layout.valueVLogDir, segID)
		sw, err := valuelog.NewWriter(segPath, segID)
		if err != nil {
			b.Fatalf("NewWriter seg %d: %v", s, err)
		}
		sw.SetBlockCompression(valuelog.BlockCodecZSTD, true)
		entries := make([]struct {
			key   []byte
			val   []byte
			ptr   page.ValuePtr
			isPtr bool
		}, entriesPerLeaf)
		for e := 0; e < entriesPerLeaf; e++ {
			k := []byte(fmt.Sprintf("k%04d_%02d", s, e))
			ptr, err := sw.Append(0, nil, rid, valBase)
			if err != nil {
				b.Fatalf("Append seg %d entry %d: %v", s, e, err)
			}
			rid++
			entries[e] = struct {
				key   []byte
				val   []byte
				ptr   page.ValuePtr
				isPtr bool
			}{key: k, ptr: ptr, isPtr: true}
		}
		if err := sw.Close(); err != nil {
			b.Fatalf("Close seg %d: %v", s, err)
		}
		segIDs[s] = segID
		segPaths[s] = segPath

		leaf := buildSummaryTestLeafPage(b, uint64(s+1), entries)
		leafRecs = append(leafRecs, valuelog.Record{RID: rid, Value: leaf})
		leafMinKeys = append(leafMinKeys, entries[0].key)
		rid++
		if len(leafRecs) == leavesPerFrame {
			flushLeafFrame()
		}
	}
	flushLeafFrame()
	if err := lw.Close(); err != nil {
		b.Fatalf("Close leaf: %v", err)
	}

	d, err = Open(opts)
	if err != nil {
		b.Fatalf("reopen bench DB: %v", err)
	}
	defer func() { _ = d.Close() }()
	for s := 0; s < numSegments; s++ {
		if err := d.RegisterValueLogSegment(segPaths[s], segIDs[s]); err != nil {
			b.Fatalf("RegisterValueLogSegment %d: %v", s, err)
		}
	}
	if err := d.RegisterValueLogSegment(lfPath, lfID); err != nil {
		b.Fatalf("RegisterValueLogSegment leaf: %v", err)
	}
	benchLeafLog := newRewriteWriter(layout.valueVLogDir, 0, 0, 64<<20)
	benchLeafLog.ConfigureLeafLog(layout.leafVLogDir, rewriteLeafLogLaneID, 2)
	benchLeafLog.blockCompression = true
	d.SetLeafPageLog(benchLeafLog)
	defer func() {
		d.SetLeafPageLog(nil)
		_ = benchLeafLog.Close()
	}()

	d.writeMu.Lock()
	idx := d.idx.Load()
	oldState := d.State()
	const maxChildrenPerInternal = 100
	var branchIDs []uint64
	var branchKeys [][]byte
	for start := 0; start < len(leafPtrs); start += maxChildrenPerInternal {
		end := start + maxChildrenPerInternal
		if end > len(leafPtrs) {
			end = len(leafPtrs)
		}
		branchID, err := idx.allocator.AllocAppend()
		if err != nil {
			d.writeMu.Unlock()
			b.Fatalf("AllocAppend branch: %v", err)
		}
		branchBuf, err := idx.pager.GetForWrite(branchID)
		if err != nil {
			d.writeMu.Unlock()
			b.Fatalf("GetForWrite branch: %v", err)
		}
		bb := node.NewBuilder(branchBuf, page.PageTypeInternal)
		bb.SetPageID(branchID)
		for i := start; i < end; i++ {
			if err := bb.AddInternalChildRef(leafMinKeys[i], page.LeafLogChildRef(leafPtrs[i])); err != nil {
				d.writeMu.Unlock()
				b.Fatalf("AddInternalChildRef %d: %v", i, err)
			}
		}
		bb.FinishNoNode()
		branchIDs = append(branchIDs, branchID)
		branchKeys = append(branchKeys, leafMinKeys[start])
	}
	rootID, err := idx.allocator.AllocAppend()
	if err != nil {
		d.writeMu.Unlock()
		b.Fatalf("AllocAppend root: %v", err)
	}
	rootBuf, err := idx.pager.GetForWrite(rootID)
	if err != nil {
		d.writeMu.Unlock()
		b.Fatalf("GetForWrite root: %v", err)
	}
	ib := node.NewBuilder(rootBuf, page.PageTypeInternal)
	ib.SetPageID(rootID)
	for i := range branchIDs {
		if err := ib.AddInternalChildRef(branchKeys[i], page.PageChildRef(branchIDs[i])); err != nil {
			d.writeMu.Unlock()
			b.Fatalf("AddInternalChildRef root %d: %v", i, err)
		}
	}
	ib.FinishNoNode()
	var retired []uint64
	if oldState.RootPageID != 0 {
		retired = []uint64{oldState.RootPageID}
	}
	post, commitErr := d.finalizeCommitLockedWithOptions(rootID, oldState.SystemRootPageID, retired, true, adaptive.Metrics{}, nil, false, nil, nil, nil, finalizeCommitOptions{
		durableIndex:             idx,
		expectedBaseCommitSeq:    oldState.CommitSeq,
		hasExpectedBaseCommitSeq: true,
	})
	d.writeMu.Unlock()
	if commitErr != nil {
		b.Fatalf("finalizeCommitLockedWithOptions: %v", commitErr)
	}
	d.finalizeCommitPostWork(post)

	target := segIDs[numSegments/2]
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		stats, err := d.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
			SourceFileIDs: []uint32{target},
			BatchSize:     32,
		})
		if err != nil {
			b.Fatalf("ValueLogRewriteOnline: %v", err)
		}
		if i == 0 && stats.ValueRecordsCopied != entriesPerLeaf {
			b.Fatalf("ValueRecordsCopied=%d want %d", stats.ValueRecordsCopied, entriesPerLeaf)
		}
		// Pick another untouched segment for subsequent iterations.
		target = segIDs[(numSegments/2+i+1)%numSegments]
	}
}
