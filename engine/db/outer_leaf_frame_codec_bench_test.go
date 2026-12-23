package db

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/valuelog"
)

type outerLeafCodecSpec struct {
	name      string
	block     bool
	codec     valuelog.BlockCodec
	zstdLevel zstd.EncoderLevel
	useDict   bool
	dictCodec valuelog.BlockCodec
}

func buildRealOuterLeafBenchPages(tb testing.TB) [][]byte {
	tb.Helper()
	dir := tb.TempDir()
	opts := Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
		ValueLog: ValueLogOptions{
			Compression:      ValueLogCompressionOff,
			PointerThreshold: 128,
		},
	}
	d, err := Open(opts)
	if err != nil {
		tb.Fatalf("Open: %v", err)
	}
	ll := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	ll.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	ll.setLeafBlockCompression(false)
	d.SetLeafPageLog(ll)

	repos := []string{"tree-db/treedb", "tree-db/treedb-repo-mcp", "tree-db/treedb-bench", "snissn/gomap"}
	dirs := []string{"engine/db", "engine/caching", "internal/valuelog", "internal/compresspolicy", "collections", "query"}
	tokens := []string{"leaf", "frame", "codec", "zstd", "minlz", "lz4", "dict", "prefix", "columnar", "manifest", "snapshot", "rewrite"}

	const batchSize = 2000
	var b batch.Interface
	flushBatch := func() {
		if b == nil {
			return
		}
		if err := b.WriteSync(); err != nil {
			tb.Fatalf("Batch.WriteSync: %v", err)
		}
		_ = b.Close()
		b = nil
	}
	put := func(k, v []byte) {
		if b == nil {
			b = d.NewBatch()
		}
		if err := b.Set(k, v); err != nil {
			tb.Fatalf("Batch.Set: %v", err)
		}
	}

	// 1) Inverted-posting style keys (inline small values -> high prefix/columnar density).
	for i := 0; i < 72000; i++ {
		repo := repos[i%len(repos)]
		tok := tokens[(i*7)%len(tokens)]
		dirName := dirs[(i*3)%len(dirs)]
		k := []byte(fmt.Sprintf("tok/%s/%s/%s/file_%04d.go#%06d", repo, tok, dirName, i%2000, i))
		v := []byte(fmt.Sprintf(`{"tf":%d,"off":%d,"sym":"fn_%s_%d"}`, (i%7)+1, (i*19)%4096, tok, i%256))
		put(k, v)
		if (i+1)%batchSize == 0 {
			flushBatch()
		}
	}
	flushBatch()

	// 2) Metadata keys with moderate inline payloads.
	for i := 0; i < 30000; i++ {
		repo := repos[i%len(repos)]
		dirName := dirs[(i*5)%len(dirs)]
		k := []byte(fmt.Sprintf("meta/%s/%s/node_%06d.go", repo, dirName, i))
		v := []byte(fmt.Sprintf(`{"sha":"%016x","size":%d,"lang":"go","lines":%d}`, uint64(i)*2654435761, 1200+(i%9000), 40+(i%400)))
		put(k, v)
		if (i+1)%batchSize == 0 {
			flushBatch()
		}
	}
	flushBatch()

	// 3) Entries with real packed ValuePtrs referencing a registered value-log segment.
	valFileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		tb.Fatalf("EncodeFileID: %v", err)
	}
	valSegPath := filepath.Join(ValueLogDirPath(dir), "value-l0-000001.log")
	if err := os.MkdirAll(ValueLogDirPath(dir), 0o700); err != nil {
		tb.Fatalf("MkdirAll: %v", err)
	}
	vw, err := valuelog.NewWriter(valSegPath, valFileID)
	if err != nil {
		tb.Fatalf("NewWriter(val): %v", err)
	}
	const numDocs = 18000
	valPtrs := make([]page.ValuePtr, 0, numDocs)
	for i := 0; i < numDocs; i++ {
		repo := repos[i%len(repos)]
		dirName := dirs[(i*11)%len(dirs)]
		v := bytes.Repeat([]byte(fmt.Sprintf(`{"repo":"%s","dir":"%s","id":%d,"kind":"chunk"},`, repo, dirName, i)), 6)[:256]
		ptr, err := vw.Append(0, nil, uint64(i+1), v)
		if err != nil {
			_ = vw.Close()
			tb.Fatalf("vw.Append: %v", err)
		}
		valPtrs = append(valPtrs, ptr)
	}
	if err := vw.Close(); err != nil {
		tb.Fatalf("vw.Close: %v", err)
	}
	if err := d.valueLogManager.Refresh(); err != nil {
		tb.Fatalf("valueLogManager.Refresh: %v", err)
	}
	for i := 0; i < numDocs; i++ {
		repo := repos[i%len(repos)]
		dirName := dirs[(i*11)%len(dirs)]
		k := []byte(fmt.Sprintf("doc/%s/%s/chunk_%06d", repo, dirName, i))
		if b == nil {
			b = d.NewBatch()
		}
		if err := b.(*Batch).SetPointer(k, valPtrs[i]); err != nil {
			tb.Fatalf("Batch.SetPointer: %v", err)
		}
		if (i+1)%batchSize == 0 {
			flushBatch()
		}
	}
	flushBatch()

	if err := ll.Close(); err != nil {
		tb.Fatalf("ll.Close: %v", err)
	}
	if err := d.Close(); err != nil {
		tb.Fatalf("d.Close: %v", err)
	}

	leafDir := LeafLogDirPath(dir)
	entries, err := os.ReadDir(leafDir)
	if err != nil {
		tb.Fatalf("ReadDir(%s): %v", leafDir, err)
	}
	var pages [][]byte
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".log" {
			continue
		}
		path := filepath.Join(leafDir, e.Name())
		r, err := valuelog.NewReader(path, 1)
		if err != nil {
			tb.Fatalf("NewReader(%s): %v", path, err)
		}
		for {
			_, val, _, err := r.ReadNext()
			if err != nil {
				break
			}
			if len(val) == page.PageSize {
				cp := make([]byte, len(val))
				copy(cp, val)
				pages = append(pages, cp)
			}
		}
		_ = r.Close()
	}
	if len(pages) < 128 {
		tb.Fatalf("expected >= 128 real outer-leaf pages, got %d", len(pages))
	}
	return pages
}

func buildOuterLeafBenchDict(tb testing.TB, trainPages [][]byte, dictID uint64) []byte {
	tb.Helper()
	samples := make([][]byte, 0, len(trainPages))
	total := 0
	for _, pg := range trainPages {
		samples = append(samples, pg)
		total += len(pg)
		if total >= 512<<10 {
			break
		}
	}
	history := make([]byte, 0, 32<<10)
	for _, s := range samples {
		rem := (32 << 10) - len(history)
		if rem <= 0 {
			break
		}
		if len(s) > rem {
			history = append(history, s[:rem]...)
		} else {
			history = append(history, s...)
		}
	}
	dictBytes, err := zstd.BuildDict(zstd.BuildDictOptions{
		ID:       uint32(dictID),
		Contents: samples,
		History:  history,
		Offsets:  [3]int{1, 4, 8},
		Level:    zstd.SpeedFastest,
	})
	if err != nil {
		tb.Fatalf("zstd.BuildDict: %v", err)
	}
	return dictBytes
}

func encodeOuterLeafBenchSegment(tb testing.TB, dir string, spec outerLeafCodecSpec, pages [][]byte, k int, dictID uint64, dictBytes []byte) ([]page.ValuePtr, int64) {
	tb.Helper()
	fileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		tb.Fatalf("EncodeFileID: %v", err)
	}
	segPath := filepath.Join(dir, "value-l0-000001.log")
	w, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		tb.Fatalf("NewWriter: %v", err)
	}
	if spec.useDict {
		w.SetBlockCompression(valuelog.BlockCodecNone, false)
		w.SetDictCodec(spec.dictCodec)
	} else {
		w.SetBlockCompression(spec.codec, spec.block)
		if spec.codec == valuelog.BlockCodecZSTD {
			w.SetBlockZSTDLevel(spec.zstdLevel)
		}
	}
	ptrs := make([]page.ValuePtr, 0, len(pages))
	recs := make([]valuelog.Record, 0, k)
	tmpPtrs := make([]page.ValuePtr, k)
	var rid uint64 = 1
	for i := 0; i < len(pages); i += k {
		end := i + k
		if end > len(pages) {
			end = len(pages)
		}
		recs = recs[:0]
		for j := i; j < end; j++ {
			recs = append(recs, valuelog.Record{RID: rid, Value: pages[j]})
			rid++
		}
		var (
			dID uint64
			d   []byte
		)
		if spec.useDict {
			dID = dictID
			d = dictBytes
		}
		out, _, err := w.AppendFrameWithStatsInto(dID, d, recs, tmpPtrs[:len(recs)])
		if err != nil {
			_ = w.Close()
			tb.Fatalf("AppendFrameWithStatsInto(%s, K=%d): %v", spec.name, k, err)
		}
		ptrs = append(ptrs, out...)
	}
	if err := w.Close(); err != nil {
		tb.Fatalf("writer Close: %v", err)
	}
	fi, err := os.Stat(segPath)
	if err != nil {
		tb.Fatalf("Stat(%s): %v", segPath, err)
	}
	return ptrs, fi.Size()
}

func BenchmarkOuterLeafFrameCodecs_RandomAndSequentialDecode(b *testing.B) {
	allPages := buildRealOuterLeafBenchPages(b)
	// Interleave train/eval pages deterministically so dict codecs are evaluated
	// on held-out outer-leaf pages from the same workload distribution.
	trainPages := make([][]byte, 0, len(allPages)/2+1)
	evalPages := make([][]byte, 0, 256)
	for i, pg := range allPages {
		if i%2 == 0 {
			trainPages = append(trainPages, pg)
		} else if len(evalPages) < 256 {
			evalPages = append(evalPages, pg)
		}
	}
	if len(evalPages) < 64 {
		b.Fatalf("expected >= 64 eval pages, got %d (total=%d)", len(evalPages), len(allPages))
	}
	const dictID = uint64(42)
	dictBytes := buildOuterLeafBenchDict(b, trainPages, dictID)
	rawBytes := int64(len(evalPages) * page.PageSize)

	specs := []outerLeafCodecSpec{
		{name: "raw", block: false, codec: valuelog.BlockCodecNone},
		{name: "minlz", block: true, codec: valuelog.BlockCodecMinLZ},
		{name: "lz4", block: true, codec: valuelog.BlockCodecLZ4},
		{name: "lz4_dict", useDict: true, dictCodec: valuelog.BlockCodecLZ4},
		{name: "zstd_fastest", block: true, codec: valuelog.BlockCodecZSTD, zstdLevel: zstd.SpeedFastest},
		{name: "zstd_default", block: true, codec: valuelog.BlockCodecZSTD, zstdLevel: zstd.SpeedDefault},
		{name: "dict_zstd", useDict: true, dictCodec: valuelog.BlockCodecNone},
	}
	ks := []int{1, 2, 4, 8}

	// Deterministic random lookup permutation shared across all (codec, K).
	rng := rand.New(rand.NewSource(1103))
	randOrder := rng.Perm(len(evalPages))

	b.Logf("dataset: total_pages=%d train_pages=%d eval_pages=%d raw_bytes=%d dict_bytes=%d",
		len(allPages), len(trainPages), len(evalPages), rawBytes, len(dictBytes))

	for _, spec := range specs {
		for _, k := range ks {
			segDir := b.TempDir()
			ptrs, storedBytes := encodeOuterLeafBenchSegment(b, segDir, spec, evalPages, k, dictID, dictBytes)
			dictSize := int64(0)
			if spec.useDict {
				dictSize = int64(len(dictBytes))
			}
			netBytes := storedBytes + dictSize
			ratio := float64(netBytes) / float64(rawBytes)

			mgr, err := valuelog.NewManager(segDir)
			if err != nil {
				b.Fatalf("NewManager(%s, K=%d): %v", spec.name, k, err)
			}
			mgr.SetGroupedFrameCacheEntries(0)
			if spec.useDict {
				mgr.SetDictLookup(func(id uint64) ([]byte, error) {
					if id == dictID {
						return dictBytes, nil
					}
					return nil, valuelog.ErrMissingDict
				})
			}
			set := mgr.CurrentSet()
			if set == nil {
				_ = mgr.Close()
				b.Fatalf("CurrentSet nil")
			}

			// Verify exact round-trip for first/middle/last page before timing.
			var verifyBuf []byte
			for _, idx := range []int{0, len(evalPages) / 2, len(evalPages) - 1} {
				verifyBuf, err = set.ReadAppend(ptrs[idx], verifyBuf[:0])
				if err != nil || !bytes.Equal(verifyBuf, evalPages[idx]) {
					_ = mgr.Release(set)
					_ = mgr.Close()
					b.Fatalf("verify mismatch (%s, K=%d, idx=%d): err=%v len=%d", spec.name, k, idx, err, len(verifyBuf))
				}
			}

			namePrefix := fmt.Sprintf("codec=%s/K=%d", spec.name, k)

			b.Run(namePrefix+"/mode=random_single_leaf", func(b *testing.B) {
				dst := make([]byte, 0, page.PageSize)
				const maxSamples = 4096
				samples := make([]int64, 0, maxSamples)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					idx := randOrder[i%len(randOrder)]
					var start time.Time
					record := len(samples) < maxSamples
					if record {
						start = time.Now()
					}
					var rerr error
					dst, rerr = set.ReadAppend(ptrs[idx], dst[:0])
					if rerr != nil {
						b.Fatalf("ReadAppend: %v", rerr)
					}
					if record {
						samples = append(samples, time.Since(start).Nanoseconds())
					}
				}
				b.StopTimer()
				if len(samples) > 0 {
					sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
					p50 := samples[len(samples)/2]
					p99 := samples[(len(samples)*99)/100]
					b.ReportMetric(float64(p50), "p50_ns")
					b.ReportMetric(float64(p99), "p99_ns")
				}
				b.ReportMetric(float64(storedBytes), "stored_bytes")
				b.ReportMetric(float64(dictSize), "dict_bytes")
				b.ReportMetric(float64(netBytes), "net_bytes")
				b.ReportMetric(ratio, "net_ratio")
				b.ReportMetric(float64(rawBytes), "raw_bytes")
			})

			b.Run(namePrefix+"/mode=seq_scan", func(b *testing.B) {
				sr := set.NewSequentialReader()
				defer sr.Close()
				dst := make([]byte, 0, page.PageSize)
				b.SetBytes(rawBytes)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					for j := range ptrs {
						var rerr error
						dst, rerr = sr.ReadAppend(ptrs[j], dst[:0])
						if rerr != nil {
							b.Fatalf("SequentialReader.ReadAppend: %v", rerr)
						}
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(storedBytes), "stored_bytes")
				b.ReportMetric(float64(dictSize), "dict_bytes")
				b.ReportMetric(float64(netBytes), "net_bytes")
				b.ReportMetric(ratio, "net_ratio")
			})

			_ = mgr.Release(set)
			_ = mgr.Close()
		}
	}
}
