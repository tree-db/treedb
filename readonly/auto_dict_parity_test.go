package readonly_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/dictdb"
	"treedb.dev/internal/node"
	"treedb.dev/internal/valuelog"
	"treedb.dev/readonly"
)

type autoDictStorageMode string

const (
	dictModeInline  autoDictStorageMode = "inline"
	dictModeChunked autoDictStorageMode = "chunked"
	dictModePointed autoDictStorageMode = "pointed"
)

type autoDictFixture struct {
	dir         string
	mainDir     string
	segRelPath  string
	segAbsPath  string
	dictID      uint64
	dictBytes   []byte
	expected    map[string][]byte
	lz4Keys     []string
	zstdKeys    []string
	nonDictKeys []string
	rawKeys     []string
	lz4DictTag  uint8
	zstdDictTag uint8
	nonDictTag  uint8
	sawRawFrame bool
}

func makeAutoDictJSONSample(i int, tag string) []byte {
	return []byte(fmt.Sprintf(
		`{"$type":"app.bsky.feed.post","createdAt":"2026-04-01T12:%02d:%02d.%03dZ","langs":["en"],"did":"did:plc:%08x%08x","uri":"at://did:plc:%08x/app.bsky.feed.post/3k%08x","tag":"%s","text":"readonly auto dictionary parity sample %06d with shared json schema fields and repeated vocabulary for compression"}`,
		(i/60)%60, i%60, (i*37)%1000,
		uint32(i*2654435761), uint32(i*1597334677+1),
		uint32(i*2654435761), uint32(i*40503+7),
		tag, i,
	))
}

func buildTestZstdDict(t testing.TB, targetLen int, samples [][]byte) []byte {
	t.Helper()
	var history bytes.Buffer
	for i := 0; history.Len() < targetLen; i++ {
		history.Write(samples[i%len(samples)])
	}
	hist := history.Bytes()
	if len(hist) > targetLen {
		hist = hist[:targetLen]
	}
	dict, err := zstd.BuildDict(zstd.BuildDictOptions{
		ID:       1,
		Contents: samples,
		History:  hist,
		Offsets:  [3]int{1, 4, 8},
		Level:    zstd.SpeedFastest,
	})
	if err != nil || len(dict) == 0 {
		t.Fatalf("zstd.BuildDict: len=%d err=%v", len(dict), err)
	}
	return dict
}

func buildAutoDictFixture(t testing.TB, mode autoDictStorageMode) autoDictFixture {
	t.Helper()

	const sampleCount = 64
	samples := make([][]byte, sampleCount)
	for i := 0; i < sampleCount; i++ {
		samples[i] = makeAutoDictJSONSample(i, "train")
	}

	var dict []byte
	var ptrThreshold int
	switch mode {
	case dictModeInline:
		// Ensure dictionary fits in a single inline entry (<= SystemDictChunkSize = 2048).
		dict = buildTestZstdDict(t, 1024, samples[:16])
		if len(dict) > db.SystemDictChunkSize {
			t.Fatalf("inline dict too large: %d > %d", len(dict), db.SystemDictChunkSize)
		}
		ptrThreshold = 0
	case dictModeChunked:
		// Force multi-chunk inline storage (> SystemDictChunkSize = 2048).
		dict = buildTestZstdDict(t, 8<<10, samples)
		if len(dict) <= db.SystemDictChunkSize {
			t.Fatalf("chunked dict too small: %d <= %d", len(dict), db.SystemDictChunkSize)
		}
		ptrThreshold = 0
	case dictModePointed:
		// Force raw value-log pointer storage in SystemRootPageID.
		dict = buildTestZstdDict(t, 8<<10, samples)
		ptrThreshold = 1
	default:
		t.Fatalf("unknown dict storage mode %q", mode)
	}

	dir := t.TempDir()
	backend, err := db.Open(db.Options{Dir: dir})
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	store := dictdb.New(backend)
	store.SetPointerThreshold(ptrThreshold)
	ctx := context.Background()
	dictID, err := store.PutDictBytes(ctx, dict)
	if err != nil {
		_ = backend.Close()
		t.Fatalf("PutDictBytes(%s): %v", mode, err)
	}
	if err := store.SetCurrent(ctx, dictID); err != nil {
		_ = backend.Close()
		t.Fatalf("SetCurrent: %v", err)
	}

	// Verify physical dictionary encoding in SystemRootPageID.
	entry, ok, err := backend.GetSystemEntry(db.SystemDictBytesKey(dictID))
	if err != nil || !ok {
		_ = backend.Close()
		t.Fatalf("GetSystemEntry(dict %d): ok=%v err=%v", dictID, ok, err)
	}
	switch mode {
	case dictModeInline:
		if entry.Flags&node.FlagPointer != 0 || len(entry.Value) == 0 || entry.Value[0] != db.SystemDictEncodingInline {
			_ = backend.Close()
			t.Fatalf("expected inline dict encoding, got flags=%#x len=%d tag=%v", entry.Flags, len(entry.Value), firstByte(entry.Value))
		}
	case dictModeChunked:
		if entry.Flags&node.FlagPointer != 0 || len(entry.Value) != db.SystemDictChunkHeaderSize || entry.Value[0] != db.SystemDictEncodingChunked {
			_ = backend.Close()
			t.Fatalf("expected chunked dict encoding, got flags=%#x len=%d tag=%v", entry.Flags, len(entry.Value), firstByte(entry.Value))
		}
	case dictModePointed:
		if entry.Flags&node.FlagPointer == 0 {
			_ = backend.Close()
			t.Fatalf("expected pointed dict encoding (FlagPointer), got flags=%#x", entry.Flags)
		}
	}

	if err := backend.Checkpoint(); err != nil {
		_ = backend.Close()
		t.Fatalf("Checkpoint(dict): %v", err)
	}
	if err := backend.Close(); err != nil {
		t.Fatalf("Close(dict): %v", err)
	}

	mainDir := dir
	if _, err := os.Stat(filepath.Join(dir, "maindb", "index.db")); err == nil {
		mainDir = filepath.Join(dir, "maindb")
	}
	vlogDir := filepath.Join(mainDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(value_vlog): %v", err)
	}

	// Pick an unused lane-0 segment sequence.
	segSeq := uint32(1)
	for {
		name := fmt.Sprintf("value-l0-%06d.log", segSeq)
		if _, err := os.Stat(filepath.Join(vlogDir, name)); errors.Is(err, os.ErrNotExist) {
			break
		}
		segSeq++
	}
	segName := fmt.Sprintf("value-l0-%06d.log", segSeq)
	segRelPath := filepath.ToSlash(filepath.Join("value_vlog", segName))
	segAbsPath := filepath.Join(vlogDir, segName)
	fileID, err := valuelog.EncodeFileID(0, segSeq)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}

	w, err := valuelog.NewWriter(segAbsPath, fileID)
	if err != nil {
		t.Fatalf("valuelog.NewWriter: %v", err)
	}

	expected := make(map[string][]byte)
	var lz4Keys, zstdKeys, nonDictKeys, rawKeys []string
	ptrByKey := make(map[string]page.ValuePtr)
	nextRID := uint64(1)

	appendRecords := func(prefix string, recs []valuelog.Record, useDict bool) ([]string, []page.ValuePtr, valuelog.FrameStats) {
		var did uint64
		var dbytes []byte
		if useDict {
			did = dictID
			dbytes = dict
		}
		ptrs := make([]page.ValuePtr, len(recs))
		ptrs, stats, err := w.AppendFrameWithStatsInto(did, dbytes, recs, ptrs)
		if err != nil {
			_ = w.Close()
			t.Fatalf("AppendFrameWithStatsInto(%s): %v", prefix, err)
		}
		keys := make([]string, len(recs))
		for i, rec := range recs {
			k := fmt.Sprintf("%s/%02d", prefix, i)
			keys[i] = k
			expected[k] = append([]byte(nil), rec.Value...)
			ptrByKey[k] = ptrs[i]
		}
		return keys, ptrs, stats
	}

	// 1) Grouped LZ4 dictionary frame (tag 2, 4 distinct compressible values).
	w.SetDictCodec(valuelog.BlockCodecLZ4)
	lz4Recs := make([]valuelog.Record, 4)
	for i := range lz4Recs {
		lz4Recs[i] = valuelog.Record{RID: nextRID, Value: makeAutoDictJSONSample(100+i, fmt.Sprintf("lz4-%d", i))}
		nextRID++
	}
	lz4Keys, _, lz4Stats := appendRecords("lz4dict", lz4Recs, true)
	if !lz4Stats.Kept || lz4Stats.StoredPayloadBytes >= lz4Stats.RawPayloadBytes {
		_ = w.Close()
		t.Fatalf("expected LZ4 dict frame to be compressed and kept, got %+v", lz4Stats)
	}

	// 2) Grouped legacy ZSTD dictionary frame (tag 0, 2 distinct values).
	w.SetDictCodec(valuelog.BlockCodecNone)
	zstdRecs := make([]valuelog.Record, 2)
	for i := range zstdRecs {
		zstdRecs[i] = valuelog.Record{RID: nextRID, Value: makeAutoDictJSONSample(200+i, fmt.Sprintf("zstd-%d", i))}
		nextRID++
	}
	zstdKeys, _, zstdStats := appendRecords("zstddict", zstdRecs, true)
	if !zstdStats.Kept || zstdStats.StoredPayloadBytes >= zstdStats.RawPayloadBytes {
		_ = w.Close()
		t.Fatalf("expected ZSTD dict frame to be compressed and kept, got %+v", zstdStats)
	}

	// 3) Grouped non-dictionary LZ4 block control frame (dictID=0, tag 2).
	w.SetBlockCompression(valuelog.BlockCodecLZ4, true)
	nonDictRecs := make([]valuelog.Record, 2)
	for i := range nonDictRecs {
		nonDictRecs[i] = valuelog.Record{RID: nextRID, Value: bytes.Repeat(makeAutoDictJSONSample(300+i, fmt.Sprintf("blk-%d", i)), 2)}
		nextRID++
	}
	nonDictKeys, _, blkStats := appendRecords("nondict", nonDictRecs, false)
	if !blkStats.Kept {
		_ = w.Close()
		t.Fatalf("expected non-dict LZ4 block frame to be compressed and kept, got %+v", blkStats)
	}

	// 4) Uncompressed raw control frame.
	w.SetBlockCompression(valuelog.BlockCodecSnappy, false)
	rawRecs := []valuelog.Record{{RID: nextRID, Value: []byte("plain-uncompressed-value-control")}}
	nextRID++
	rawKeys, _, _ = appendRecords("raw", rawRecs, false)

	if err := w.Close(); err != nil {
		t.Fatalf("writer Close: %v", err)
	}

	// Verify physical on-disk frame tags directly from the segment bytes.
	f := autoDictFixture{
		dir:         dir,
		mainDir:     mainDir,
		segRelPath:  segRelPath,
		segAbsPath:  segAbsPath,
		dictID:      dictID,
		dictBytes:   dict,
		expected:    expected,
		lz4Keys:     lz4Keys,
		zstdKeys:    zstdKeys,
		nonDictKeys: nonDictKeys,
		rawKeys:     rawKeys,
	}
	inspectSegmentFrameHeaders(t, &f)
	if f.lz4DictTag != uint8(valuelog.BlockCodecLZ4) {
		t.Fatalf("physical LZ4 dict frame tag=%d, want %d", f.lz4DictTag, valuelog.BlockCodecLZ4)
	}
	if f.zstdDictTag != 0 {
		t.Fatalf("physical ZSTD dict frame tag=%d, want 0", f.zstdDictTag)
	}
	if f.nonDictTag != uint8(valuelog.BlockCodecLZ4) {
		t.Fatalf("physical non-dict frame tag=%d, want %d", f.nonDictTag, valuelog.BlockCodecLZ4)
	}
	if !f.sawRawFrame {
		t.Fatalf("expected uncompressed raw frame on disk")
	}

	// Reopen full DB, index all pointers, checkpoint, and verify full reader decodes everything.
	backend2, err := db.Open(db.Options{Dir: dir})
	if err != nil {
		t.Fatalf("db.Open(2): %v", err)
	}
	if err := backend2.RegisterValueLogSegment(segAbsPath, fileID); err != nil {
		_ = backend2.Close()
		t.Fatalf("RegisterValueLogSegment: %v", err)
	}
	if err := backend2.RefreshValueLogSet(); err != nil {
		_ = backend2.Close()
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	batch := backend2.NewBatch()
	ptrBatch, ok := batch.(*db.Batch)
	if !ok {
		_ = batch.Close()
		_ = backend2.Close()
		t.Fatalf("expected *db.Batch, got %T", batch)
	}
	for k, ptr := range ptrByKey {
		if err := ptrBatch.SetPointer([]byte(k), ptr); err != nil {
			_ = batch.Close()
			_ = backend2.Close()
			t.Fatalf("SetPointer(%q): %v", k, err)
		}
	}
	if err := batch.WriteSync(); err != nil {
		_ = batch.Close()
		_ = backend2.Close()
		t.Fatalf("WriteSync: %v", err)
	}
	_ = batch.Close()
	if err := backend2.Checkpoint(); err != nil {
		_ = backend2.Close()
		t.Fatalf("Checkpoint(2): %v", err)
	}

	for k, want := range expected {
		got, err := backend2.Get([]byte(k))
		if err != nil {
			_ = backend2.Close()
			t.Fatalf("full reader Get(%q): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			_ = backend2.Close()
			t.Fatalf("full reader Get(%q) mismatch: got len=%d want len=%d", k, len(got), len(want))
		}
	}
	if err := backend2.Close(); err != nil {
		t.Fatalf("Close(2): %v", err)
	}

	// Confirm dictID prefix matches sha256(dict).
	sum := sha256.Sum256(dict)
	if binary.BigEndian.Uint64(sum[:8]) != dictID {
		t.Fatalf("dictID mismatch")
	}
	return f
}

func firstByte(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return b[0]
}

func inspectSegmentFrameHeaders(t testing.TB, f *autoDictFixture) {
	t.Helper()
	raw, err := os.ReadFile(f.segAbsPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", f.segAbsPath, err)
	}
	off := 0
	var headers []valuelog.FrameHeader
	for off < len(raw) {
		if off+valuelog.HeaderSize > len(raw) {
			t.Fatalf("truncated record header at off=%d", off)
		}
		hdr := raw[off : off+valuelog.HeaderSize]
		flags := hdr[5]
		valLen := int(binary.LittleEndian.Uint32(hdr[16:20]))
		bodyStart := off + valuelog.HeaderSize
		bodyEnd := bodyStart + valLen
		if bodyEnd > len(raw) {
			t.Fatalf("truncated record body at off=%d", off)
		}
		if flags&1 != 0 {
			fh, _, _, _, err := valuelog.DecodeFrame(raw[bodyStart:bodyEnd])
			if err != nil {
				t.Fatalf("DecodeFrame at off=%d: %v", off, err)
			}
			headers = append(headers, fh)
		}
		off = bodyEnd
	}
	if len(headers) != 4 {
		t.Fatalf("expected 4 grouped frames in segment, got %d (%+v)", len(headers), headers)
	}
	f.lz4DictTag = headers[0].Reserved
	f.zstdDictTag = headers[1].Reserved
	f.nonDictTag = headers[2].Reserved
	f.sawRawFrame = headers[3].Flags&valuelog.FrameFlagCompressed == 0
	if headers[0].Flags&valuelog.FrameFlagCompressed == 0 || headers[0].DictID != f.dictID {
		t.Fatalf("frame 0 is not compressed dict frame: %+v", headers[0])
	}
	if headers[1].Flags&valuelog.FrameFlagCompressed == 0 || headers[1].DictID != f.dictID {
		t.Fatalf("frame 1 is not compressed dict frame: %+v", headers[1])
	}
	if headers[2].Flags&valuelog.FrameFlagCompressed == 0 || headers[2].DictID != 0 {
		t.Fatalf("frame 2 is not non-dict compressed frame: %+v", headers[2])
	}
}

func TestAutoDictionaryReaderParity(t *testing.T) {
	modes := []autoDictStorageMode{dictModeInline, dictModeChunked, dictModePointed}
	for _, mode := range modes {
		t.Run(string(mode), func(t *testing.T) {
			f := buildAutoDictFixture(t, mode)

			rdb, err := readonly.Open(readonly.Options{
				Dir:             f.dir,
				VerifyChecksums: true,
			})
			if err != nil {
				t.Fatalf("readonly.Open(%s): %v", mode, err)
			}
			defer func() { _ = rdb.Close() }()

			// Random slot order cold pass + repeated warm pass.
			allKeys := make([]string, 0, len(f.expected))
			for k := range f.expected {
				allKeys = append(allKeys, k)
			}
			rng := rand.New(rand.NewSource(653))
			rng.Shuffle(len(allKeys), func(i, j int) { allKeys[i], allKeys[j] = allKeys[j], allKeys[i] })

			for pass := 0; pass < 2; pass++ {
				for _, k := range allKeys {
					got, err := rdb.Get([]byte(k))
					if err != nil {
						t.Fatalf("pass=%d readonly.Get(%s, %q): %v", pass, mode, k, err)
					}
					if !bytes.Equal(got, f.expected[k]) {
						t.Fatalf("pass=%d readonly.Get(%s, %q) mismatch: got len=%d want len=%d", pass, mode, k, len(got), len(f.expected[k]))
					}
				}
			}

			if err := rdb.Close(); err != nil {
				t.Fatalf("readonly.Close #1(%s): %v", mode, err)
			}

			// Second cold open confirms repeatable cold dict lookup.
			rdb2, err := readonly.Open(readonly.Options{
				Dir:             f.dir,
				VerifyChecksums: true,
			})
			if err != nil {
				t.Fatalf("readonly.Open #2(%s): %v", mode, err)
			}
			defer func() { _ = rdb2.Close() }()
			for _, k := range f.lz4Keys {
				got, err := rdb2.Get([]byte(k))
				if err != nil || !bytes.Equal(got, f.expected[k]) {
					t.Fatalf("cold reopen Get(%s, %q): err=%v len=%d want=%d", mode, k, err, len(got), len(f.expected[k]))
				}
			}
		})
	}
}

func TestAutoDictionaryReaderParity_CorruptAndTampered(t *testing.T) {
	t.Run("bad_record_crc_fails_closed", func(t *testing.T) {
		f := buildAutoDictFixture(t, dictModeInline)
		segBytes, err := os.ReadFile(f.segAbsPath)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		// Flip the last byte of the first (LZ4-dict) record body.
		valLen := int(binary.LittleEndian.Uint32(segBytes[16:20]))
		segBytes[valuelog.HeaderSize+valLen-1] ^= 0xff
		if err := os.WriteFile(f.segAbsPath, segBytes, 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		rdb, err := readonly.Open(readonly.Options{
			Dir:             f.dir,
			VerifyChecksums: true,
		})
		if err != nil {
			t.Fatalf("readonly.Open: %v", err)
		}
		defer func() { _ = rdb.Close() }()
		if _, err := rdb.Get([]byte(f.lz4Keys[0])); !errors.Is(err, readonly.ErrCorrupt) {
			t.Fatalf("corrupt LZ4-dict record err=%v, want ErrCorrupt", err)
		}
	})

	t.Run("tampered_inline_and_chunked_dict_fail_closed", func(t *testing.T) {
		for _, mode := range []autoDictStorageMode{dictModeInline, dictModeChunked} {
			t.Run(string(mode), func(t *testing.T) {
				f := buildAutoDictFixture(t, mode)
				backend, err := db.Open(db.Options{Dir: f.dir})
				if err != nil {
					t.Fatalf("db.Open: %v", err)
				}
				var op db.SystemKVOp
				switch mode {
				case dictModeInline:
					corrupt := make([]byte, 1+len(f.dictBytes))
					corrupt[0] = db.SystemDictEncodingInline
					copy(corrupt[1:], f.dictBytes)
					corrupt[len(corrupt)-1] ^= 0x55
					op = db.SystemKVOp{Key: db.SystemDictBytesKey(f.dictID), Value: corrupt}
				case dictModeChunked:
					// Corrupt chunkCount (claim 1 more chunk than actually written).
					chunkCount := uint32((len(f.dictBytes) + db.SystemDictChunkSize - 1) / db.SystemDictChunkSize)
					sum := sha256.Sum256(f.dictBytes)
					badHdr := db.EncodeSystemDictChunkHeader(chunkCount+1, uint32(len(f.dictBytes)), sum)
					op = db.SystemKVOp{Key: db.SystemDictBytesKey(f.dictID), Value: badHdr}
				}
				// Drop dict/current so ApplySystemOps simulates an unreferenced
				// on-disk corrupt dict definition; readonly.Get resolves the dict ID
				// directly from the frame header and must still fail closed.
				ops := []db.SystemKVOp{
					{Key: []byte("dict/current"), Delete: true},
					op,
				}
				if err := backend.ApplySystemOps(ops, true); err != nil {
					_ = backend.Close()
					t.Fatalf("ApplySystemOps: %v", err)
				}
				if err := backend.Checkpoint(); err != nil {
					_ = backend.Close()
					t.Fatalf("Checkpoint: %v", err)
				}
				if err := backend.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				rdb, err := readonly.Open(readonly.Options{
					Dir:             f.dir,
					VerifyChecksums: true,
				})
				if err != nil {
					t.Fatalf("readonly.Open: %v", err)
				}
				defer func() { _ = rdb.Close() }()
				if _, err := rdb.Get([]byte(f.lz4Keys[0])); err == nil {
					t.Fatalf("expected fail-closed error for tampered %s dict", mode)
				}
			})
		}
	})

	t.Run("missing_chunk_fails_closed", func(t *testing.T) {
		f := buildAutoDictFixture(t, dictModeChunked)
		backend, err := db.Open(db.Options{Dir: f.dir})
		if err != nil {
			t.Fatalf("db.Open: %v", err)
		}
		// Drop dict/current so ApplySystemOps simulates an unreferenced chunk
		// loss; readonly.Get resolves the dict ID directly from the frame
		// header and must still fail closed with ErrMissingDict.
		if err := backend.ApplySystemOps([]db.SystemKVOp{
			{Key: []byte("dict/current"), Delete: true},
			{Key: db.SystemDictChunkKey(f.dictID, 0), Delete: true},
		}, true); err != nil {
			_ = backend.Close()
			t.Fatalf("ApplySystemOps: %v", err)
		}
		if err := backend.Checkpoint(); err != nil {
			_ = backend.Close()
			t.Fatalf("Checkpoint: %v", err)
		}
		_ = backend.Close()

		rdb, err := readonly.Open(readonly.Options{Dir: f.dir, VerifyChecksums: true})
		if err != nil {
			t.Fatalf("readonly.Open: %v", err)
		}
		defer func() { _ = rdb.Close() }()
		if _, err := rdb.Get([]byte(f.lz4Keys[0])); !errors.Is(err, readonly.ErrMissingDict) {
			t.Fatalf("missing dict chunk err=%v, want ErrMissingDict", err)
		}
	})

	t.Run("tampered_pointed_dict_fails_closed", func(t *testing.T) {
		f := buildAutoDictFixture(t, dictModePointed)
		// Corrupt the system value-log segment holding the pointed dict bytes.
		vlogDir := filepath.Join(f.mainDir, "value_vlog")
		entries, err := os.ReadDir(vlogDir)
		if err != nil {
			t.Fatalf("ReadDir: %v", err)
		}
		corrupted := false
		for _, e := range entries {
			if e.Name() == filepath.Base(f.segAbsPath) {
				continue
			}
			p := filepath.Join(vlogDir, e.Name())
			b, err := os.ReadFile(p)
			if err != nil {
				t.Fatalf("ReadFile(%s): %v", p, err)
			}
			if len(b) > valuelog.HeaderSize {
				b[len(b)-1] ^= 0xff
				if err := os.WriteFile(p, b, 0o600); err != nil {
					t.Fatalf("WriteFile(%s): %v", p, err)
				}
				corrupted = true
			}
		}
		if !corrupted {
			t.Fatalf("expected a separate system value_vlog segment for pointed dict")
		}
		rdb, err := readonly.Open(readonly.Options{Dir: f.dir, VerifyChecksums: true})
		if err != nil {
			t.Fatalf("readonly.Open: %v", err)
		}
		defer func() { _ = rdb.Close() }()
		if _, err := rdb.Get([]byte(f.lz4Keys[0])); err == nil {
			t.Fatalf("expected fail-closed error for tampered pointed dict")
		}
	})
}

type wasmAutoDictFixtureFile struct {
	DictID      uint64            `json:"dict_id"`
	LZ4DictTag  uint8             `json:"lz4_dict_tag"`
	ZSTDDictTag uint8             `json:"zstd_dict_tag"`
	NonDictTag  uint8             `json:"non_dict_tag"`
	FormatJSON  string            `json:"format_json,omitempty"`
	IndexDBGZ   string            `json:"index_db_gz_b64"`
	SegmentPath string            `json:"segment_path"`
	SegmentData string            `json:"segment_b64"`
	Expected    map[string]string `json:"expected"`
}

func TestAutoDictionaryReaderParity_WASMFixture(t *testing.T) {
	fixturePath := filepath.Join("wasmtest", "testdata", "auto_dict_fixture.json")
	if os.Getenv("TREEDB_WRITE_WASM_FIXTURE") == "1" {
		f := buildAutoDictFixture(t, dictModeInline)
		idxBytes, err := os.ReadFile(filepath.Join(f.mainDir, "index.db"))
		if err != nil {
			t.Fatalf("ReadFile(index.db): %v", err)
		}
		var gzBuf bytes.Buffer
		gzw, err := gzip.NewWriterLevel(&gzBuf, gzip.BestCompression)
		if err != nil {
			t.Fatalf("gzip.NewWriterLevel: %v", err)
		}
		if _, err := gzw.Write(idxBytes); err != nil {
			t.Fatalf("gzip Write: %v", err)
		}
		if err := gzw.Close(); err != nil {
			t.Fatalf("gzip Close: %v", err)
		}
		var formatJSON string
		if fb, err := os.ReadFile(filepath.Join(f.mainDir, "format.json")); err == nil {
			formatJSON = string(fb)
		}
		segBytes, err := os.ReadFile(f.segAbsPath)
		if err != nil {
			t.Fatalf("ReadFile(seg): %v", err)
		}
		exp := make(map[string]string, len(f.expected))
		for k, v := range f.expected {
			exp[k] = string(v)
		}
		doc := wasmAutoDictFixtureFile{
			DictID:      f.dictID,
			LZ4DictTag:  f.lz4DictTag,
			ZSTDDictTag: f.zstdDictTag,
			NonDictTag:  f.nonDictTag,
			FormatJSON:  formatJSON,
			IndexDBGZ:   base64.StdEncoding.EncodeToString(gzBuf.Bytes()),
			SegmentPath: f.segRelPath,
			SegmentData: base64.StdEncoding.EncodeToString(segBytes),
			Expected:    exp,
		}
		data, err := json.Marshal(doc)
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(fixturePath), 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		if err := os.WriteFile(fixturePath, data, 0o644); err != nil {
			t.Fatalf("WriteFile(%s): %v", fixturePath, err)
		}
		t.Logf("wrote %s (%d bytes, index_raw=%d, index_gz=%d, seg=%d)", fixturePath, len(data), len(idxBytes), gzBuf.Len(), len(segBytes))
	}

	raw, err := os.ReadFile(fixturePath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", fixturePath, err)
	}
	var doc wasmAutoDictFixtureFile
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if doc.LZ4DictTag != uint8(valuelog.BlockCodecLZ4) || doc.ZSTDDictTag != 0 || doc.DictID == 0 {
		t.Fatalf("unexpected fixture metadata: %+v", doc)
	}
	idxGZ, err := base64.StdEncoding.DecodeString(doc.IndexDBGZ)
	if err != nil {
		t.Fatalf("decode index_db_gz_b64: %v", err)
	}
	gzr, err := gzip.NewReader(bytes.NewReader(idxGZ))
	if err != nil {
		t.Fatalf("gzip.NewReader: %v", err)
	}
	idxBytes, err := io.ReadAll(gzr)
	_ = gzr.Close()
	if err != nil {
		t.Fatalf("gzip ReadAll: %v", err)
	}
	segBytes, err := base64.StdEncoding.DecodeString(doc.SegmentData)
	if err != nil {
		t.Fatalf("decode segment_b64: %v", err)
	}
	dir := t.TempDir()
	segFull := filepath.Join(dir, filepath.FromSlash(doc.SegmentPath))
	if err := os.MkdirAll(filepath.Dir(segFull), 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "index.db"), idxBytes, 0o600); err != nil {
		t.Fatalf("WriteFile(index.db): %v", err)
	}
	if doc.FormatJSON != "" {
		if err := os.WriteFile(filepath.Join(dir, "format.json"), []byte(doc.FormatJSON), 0o600); err != nil {
			t.Fatalf("WriteFile(format.json): %v", err)
		}
	}
	if err := os.WriteFile(segFull, segBytes, 0o600); err != nil {
		t.Fatalf("WriteFile(segment): %v", err)
	}

	// Confirm the physical segment header contains an LZ4-dict tag-2 frame.
	probe := autoDictFixture{segAbsPath: segFull, dictID: doc.DictID}
	inspectSegmentFrameHeaders(t, &probe)
	if probe.lz4DictTag != uint8(valuelog.BlockCodecLZ4) {
		t.Fatalf("fixture physical LZ4 dict tag=%d, want %d", probe.lz4DictTag, valuelog.BlockCodecLZ4)
	}

	// Confirm the lightweight reader decodes the exact latest root of the checked-in fixture.
	rdb, err := readonly.Open(readonly.Options{
		Dir:               dir,
		VerifyChecksums:   true,
		RequireLatestRoot: true,
	})
	if err != nil {
		t.Fatalf("readonly.Open(fixture): %v", err)
	}
	defer func() { _ = rdb.Close() }()
	for k, want := range doc.Expected {
		got, err := rdb.Get([]byte(k))
		if err != nil || string(got) != want {
			t.Fatalf("readonly fixture Get(%q): err=%v len=%d want=%d", k, err, len(got), len(want))
		}
	}

	// Confirm the full internal/valuelog reader decodes every frame in the checked-in segment.
	fileID, ok := valuelog.ParseSegmentFileID(doc.SegmentPath)
	if !ok {
		t.Fatalf("ParseSegmentFileID(%q) failed", doc.SegmentPath)
	}
	dictKey := db.SystemDictBytesKey(doc.DictID)
	fullDB, err := db.Open(db.Options{Dir: dir, ReadOnly: true})
	if err != nil {
		t.Fatalf("full db.Open(readonly): %v", err)
	}
	dictEntry, found, err := fullDB.GetSystemEntry(dictKey)
	_ = fullDB.Close()
	if err != nil || !found || len(dictEntry.Value) <= 1 || dictEntry.Value[0] != db.SystemDictEncodingInline {
		t.Fatalf("fixture dict entry invalid: found=%v err=%v len=%d", found, err, len(dictEntry.Value))
	}
	dictBytes := append([]byte(nil), dictEntry.Value[1:]...)
	vr, err := valuelog.NewReader(segFull, fileID)
	if err != nil {
		t.Fatalf("valuelog.NewReader: %v", err)
	}
	defer func() { _ = vr.Close() }()
	vr.SetDictLookup(func(id uint64) ([]byte, error) {
		if id == doc.DictID {
			return dictBytes, nil
		}
		return nil, valuelog.ErrMissingDict
	})
	decodedValues := make(map[string]bool, len(doc.Expected))
	for {
		_, val, _, err := vr.ReadNext()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("valuelog.Reader.ReadNext: %v", err)
		}
		decodedValues[string(val)] = true
	}
	for k, want := range doc.Expected {
		if !decodedValues[want] {
			t.Fatalf("full valuelog reader missing expected value for key %q", k)
		}
	}
}

func BenchmarkAutoDictionaryReaderParity_LZ4VsFullReader(b *testing.B) {
	f := buildAutoDictFixture(b, dictModeInline)
	key := []byte(f.lz4Keys[0])
	wantLen := len(f.expected[f.lz4Keys[0]])

	b.Run("readonly_lz4_warm", func(b *testing.B) {
		rdb, err := readonly.Open(readonly.Options{Dir: f.dir, VerifyChecksums: true})
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = rdb.Close() }()
		if _, err := rdb.Get(key); err != nil {
			b.Fatal(err)
		}
		b.SetBytes(int64(wantLen))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			got, err := rdb.Get(key)
			if err != nil || len(got) != wantLen {
				b.Fatalf("err=%v len=%d", err, len(got))
			}
		}
	})

	b.Run("full_lz4_warm", func(b *testing.B) {
		fullDB, err := db.Open(db.Options{Dir: f.dir, ReadOnly: true})
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = fullDB.Close() }()
		if _, err := fullDB.Get(key); err != nil {
			b.Fatal(err)
		}
		b.SetBytes(int64(wantLen))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			got, err := fullDB.Get(key)
			if err != nil || len(got) != wantLen {
				b.Fatalf("err=%v len=%d", err, len(got))
			}
		}
	})

	zstdKey := []byte(f.zstdKeys[0])
	zstdLen := len(f.expected[f.zstdKeys[0]])
	b.Run("readonly_zstd_warm", func(b *testing.B) {
		rdb, err := readonly.Open(readonly.Options{Dir: f.dir, VerifyChecksums: true})
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = rdb.Close() }()
		if _, err := rdb.Get(zstdKey); err != nil {
			b.Fatal(err)
		}
		b.SetBytes(int64(zstdLen))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			got, err := rdb.Get(zstdKey)
			if err != nil || len(got) != zstdLen {
				b.Fatalf("err=%v len=%d", err, len(got))
			}
		}
	})
}

var _ = io.EOF
