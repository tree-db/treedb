//go:build !windows

package caching

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tree-db/compress/zstd"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/dictdb"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/transactionowner"
	"treedb.dev/internal/valuelog"
)

func w46BlockCompressedFixture(tb testing.TB, codec backenddb.ValueLogBlockCodec, val []byte) (*DB, *Snapshot, valuelog.COWRecordShape, *valuelog.File, page.ValuePtr) {
	tb.Helper()
	dir := tb.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: filepath.Join(dir, "backend")})
	if err != nil {
		tb.Fatal(err)
	}
	db, err := Open(dir, backend, Options{
		DisableWAL:               true,
		AllowUnsafe:              true,
		MemtableMode:             "cow_btree",
		FlushThreshold:           1 << 30,
		ValueLogPointerThreshold: 1,
		ValueLogCompression:      uint8(vlogCompressionBlock),
		ValueLogBlockCodec:       uint8(codec),
	})
	if err != nil {
		_ = backend.Close()
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if !db.closing.Load() {
			if err := db.Close(); err != nil {
				tb.Error(err)
			}
		}
	})
	if err := db.Set([]byte("k0"), val); err != nil {
		tb.Fatal(err)
	}
	s, err := db.acquireCOWSnapshotWithError()
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = s.Close() })
	entry, err := s.GetEntryExact([]byte("k0"))
	if err != nil {
		tb.Fatal(err)
	}
	s.cowReadMu.Lock()
	w, err := s.cowWorkspaceLocked()
	if err != nil {
		s.cowReadMu.Unlock()
		tb.Fatal(err)
	}
	f, err := w.file(entry.ValuePtr)
	var shape valuelog.COWRecordShape
	if err == nil {
		shape, err = f.InspectCOWRecord(entry.ValuePtr, db.cow.readLimits())
	}
	s.cowReadMu.Unlock()
	if err != nil {
		tb.Fatal(err)
	}
	if !shape.Compressed || shape.DictID != 0 {
		tb.Fatalf("expected compressed non-dict shape, got %+v", shape)
	}
	return db, s, shape, f, entry.ValuePtr
}

func BenchmarkW46CodecWithDictionaryEphemeral(b *testing.B) {
	rng := rand.New(rand.NewSource(46))
	buf := make([]byte, 4096)
	rng.Read(buf)
	val64 := bytes.Repeat(buf[:2048], 32) // 64 KiB raw, compresses to ~2 KiB+
	val16 := bytes.Repeat(buf[:1024], 16) // 16 KiB raw

	cases := []struct {
		name  string
		codec backenddb.ValueLogBlockCodec
		val   []byte
	}{
		{name: "LZ4_16KiB", codec: backenddb.ValueLogBlockLZ4, val: val16},
		{name: "LZ4_64KiB", codec: backenddb.ValueLogBlockLZ4, val: val64},
		{name: "Snappy_64KiB", codec: backenddb.ValueLogBlockSnappy, val: val64},
		{name: "ZSTD_16KiB", codec: backenddb.ValueLogBlockZSTD, val: val16},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			db, _, shape, _, _ := w46BlockCompressedFixture(b, tc.codec, tc.val)
			limits := db.cow.readLimits()
			budget := db.cow.budget
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				w, err := admitCOWReadWorkspace(budget, limits)
				if err != nil {
					b.Fatal(err)
				}
				if _, err := w.codecWithDictionary(shape, nil); err != nil {
					w.close()
					b.Fatal(err)
				}
				w.close()
			}
		})
	}
	b.Run("LZ4_64KiB_Parallel32", func(b *testing.B) {
		db, _, shape, _, _ := w46BlockCompressedFixture(b, backenddb.ValueLogBlockLZ4, val64)
		limits := db.cow.readLimits()
		budget := db.cow.budget
		if p := runtime.GOMAXPROCS(0); p < 32 {
			b.SetParallelism((32 + p - 1) / p)
		}
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				w, err := admitCOWReadWorkspace(budget, limits)
				if err != nil {
					b.Error(err)
					return
				}
				if _, err := w.codecWithDictionary(shape, nil); err != nil {
					w.close()
					b.Error(err)
					return
				}
				w.close()
			}
		})
	})
}

func BenchmarkW46CodecWithDictionaryShapeSwitch(b *testing.B) {
	val := bytes.Repeat([]byte("zstd-shape-switch-payload-"), 640) // ~16 KiB raw
	db, _, shapeZSTD, _, _ := w46BlockCompressedFixture(b, backenddb.ValueLogBlockZSTD, val)
	shapeBS4 := shapeZSTD
	shapeBS4.Codec = valuelog.BlockCodecZSTDByteSplit4

	w, err := admitCOWReadWorkspace(db.cow.budget, db.cow.readLimits())
	if err != nil {
		b.Fatal(err)
	}
	defer w.close()
	if _, err := w.codecWithDictionary(shapeZSTD, nil); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		shape := shapeZSTD
		if i&1 == 1 {
			shape = shapeBS4
		}
		if _, err := w.codecWithDictionary(shape, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func TestW46CodecShapeSwitchReusesBoundedZSTDDecoder(t *testing.T) {
	val := bytes.Repeat([]byte("zstd-bs4-reuse-check-"), 512)
	db, _, shapeZSTD, _, _ := w46BlockCompressedFixture(t, backenddb.ValueLogBlockZSTD, val)
	shapeBS4 := shapeZSTD
	shapeBS4.Codec = valuelog.BlockCodecZSTDByteSplit4

	before := db.cow.budget.Stats()
	w, err := admitCOWReadWorkspace(db.cow.budget, db.cow.readLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()

	c1, err := w.codecWithDictionary(shapeZSTD, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Shared physical workspace (snapshot==nil, basis==nil) switching ZSTD <-> ByteSplit4
	// must reuse the exact same *cowReadCodec and COWBoundedDecoder.
	c2, err := w.codecWithDictionary(shapeBS4, nil)
	if err != nil {
		t.Fatal(err)
	}
	if c2 != c1 {
		t.Fatalf("shape switch ZSTD -> ZSTDByteSplit4 replaced codec: got %p want %p", c2, c1)
	}
	c3, err := w.codecWithDictionary(shapeZSTD, nil)
	if err != nil {
		t.Fatal(err)
	}
	if c3 != c1 {
		t.Fatalf("shape switch ZSTDByteSplit4 -> ZSTD replaced codec: got %p want %p", c3, c1)
	}
	if len(w.codecs) != 1 {
		t.Fatalf("expected 1 codec slot, got %d", len(w.codecs))
	}
	receipt := c1.lease
	w.close()
	if c1.decoder != nil || c1.decode != nil || c1.input != nil || c1.raw != nil || c1.definition != nil || c1.lease != nil {
		t.Fatal("codec fields survived workspace close")
	}
	if !errors.Is(receipt.Resize(1), memtable.ErrCOWClosed) {
		t.Fatal("codec lease remained open after workspace close")
	}
	if stats := db.cow.budget.Stats(); stats.ReservedBytes != before.ReservedBytes || stats.ExternalLeases != before.ExternalLeases {
		t.Fatalf("leaked budget after workspace close: before=%+v after=%+v", before, stats)
	}
}

func TestW46CodecDictSwitchAndCloseCleanup(t *testing.T) {
	dir := t.TempDir()
	store, err := dictdb.Open(filepath.Join(dir, "dict"), backenddb.Options{ChunkSize: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	// Train two distinct real ZSTD dictionaries.
	samplesA := make([][]byte, 8)
	samplesB := make([][]byte, 8)
	var histA, histB []byte
	for i := 0; i < 8; i++ {
		samplesA[i] = bytes.Repeat([]byte(fmt.Sprintf("alpha-dict-record-%03d-", i)), 16)
		samplesB[i] = bytes.Repeat([]byte(fmt.Sprintf("bravo-dict-record-%03d-", i)), 16)
		histA = append(histA, samplesA[i]...)
		histB = append(histB, samplesB[i]...)
	}
	for len(histA) < 16<<10 {
		histA = append(histA, samplesA[len(histA)%len(samplesA)]...)
	}
	for len(histB) < 16<<10 {
		histB = append(histB, samplesB[len(histB)%len(samplesB)]...)
	}
	dictA, err := zstd.BuildDict(zstd.BuildDictOptions{ID: 101, Contents: samplesA, History: histA[:16<<10], Offsets: [3]int{1, 4, 8}, Level: zstd.SpeedFastest})
	if err != nil {
		t.Fatal(err)
	}
	dictB, err := zstd.BuildDict(zstd.BuildDictOptions{ID: 202, Contents: samplesB, History: histB[:16<<10], Offsets: [3]int{1, 4, 8}, Level: zstd.SpeedFastest})
	if err != nil {
		t.Fatal(err)
	}
	dictIDA, err := store.PutDictBytes(context.Background(), dictA)
	if err != nil {
		t.Fatal(err)
	}
	dictIDB, err := store.PutDictBytes(context.Background(), dictB)
	if err != nil {
		t.Fatal(err)
	}
	if dictIDA == dictIDB {
		t.Fatalf("expected distinct dictionary IDs, both %d", dictIDA)
	}

	backend, err := backenddb.Open(backenddb.Options{Dir: filepath.Join(dir, "backend")})
	if err != nil {
		t.Fatal(err)
	}
	owner := transactionowner.New()
	if err := backend.BindPrivateCOWOwner(owner); err != nil {
		_ = backend.Close()
		t.Fatal(err)
	}
	db, err := Open(dir, backend, Options{
		TransactionOwner:         owner,
		DisableWAL:               true,
		AllowUnsafe:              true,
		MemtableMode:             "cow_btree",
		COWMemtableLimits:        cowStandaloneLimitsForTest(),
		FlushThreshold:           1 << 30,
		ValueLogPointerThreshold: 1,
		ValueLogCompression:      uint8(vlogCompressionOff),
	})
	if err != nil {
		_ = backend.Close()
		t.Fatal(err)
	}
	defer func() {
		if !db.closing.Load() {
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		}
	}()
	db.SetDictStore(store)
	provider := db.loadDictStore().(cowDictionaryReadProvider)
	independent := &cowCacheDictionaryRead{provider: provider, cache: db.cow}

	shapeA := valuelog.COWRecordShape{Compressed: true, DictID: dictIDA, Codec: valuelog.BlockCodecZSTD, RecordBytes: 4096, RawBytes: 16384, ValueBytes: 16384}
	shapeB := valuelog.COWRecordShape{Compressed: true, DictID: dictIDB, Codec: valuelog.BlockCodecZSTD, RecordBytes: 4096, RawBytes: 16384, ValueBytes: 16384}

	w, err := admitCOWReadWorkspace(db.cow.budget, db.cow.readLimits())
	if err != nil {
		t.Fatal(err)
	}

	cA1, err := w.codecWithDictionary(shapeA, independent)
	if err != nil {
		w.close()
		t.Fatal(err)
	}
	defA := cA1.definition
	leaseA := cA1.lease
	if defA == nil || leaseA == nil || cA1.id != dictIDA {
		w.close()
		t.Fatalf("unexpected dict A codec: id=%d def=%v lease=%v", cA1.id, defA != nil, leaseA != nil)
	}

	// Switch A -> B: A's decoder, definition, and lease must be retired immediately.
	cB, err := w.codecWithDictionary(shapeB, independent)
	if err != nil {
		w.close()
		t.Fatal(err)
	}
	if cB.id != dictIDB || cB == cA1 {
		w.close()
		t.Fatalf("dict switch A -> B did not replace codec: got id=%d ptr=%p", cB.id, cB)
	}
	if cA1.decoder != nil || cA1.decode != nil || cA1.definition != nil || cA1.input != nil || cA1.raw != nil || cA1.lease != nil {
		w.close()
		t.Fatal("retired dict A codec retained state or references")
	}
	if !errors.Is(leaseA.Resize(1), memtable.ErrCOWClosed) {
		w.close()
		t.Fatal("retired dict A lease remained open after switch to B")
	}

	// Switch B -> A: works cleanly with zero stale refs.
	leaseB := cB.lease
	cA2, err := w.codecWithDictionary(shapeA, independent)
	if err != nil {
		w.close()
		t.Fatal(err)
	}
	if cA2.id != dictIDA {
		w.close()
		t.Fatalf("dict switch B -> A got id=%d want %d", cA2.id, dictIDA)
	}
	if cB.decoder != nil || cB.definition != nil || cB.input != nil || cB.raw != nil || cB.lease != nil {
		w.close()
		t.Fatal("retired dict B codec retained state or references")
	}
	if !errors.Is(leaseB.Resize(1), memtable.ErrCOWClosed) {
		w.close()
		t.Fatal("retired dict B lease remained open after switch to A")
	}

	leaseA2 := cA2.lease
	w.close()
	if cA2.decoder != nil || cA2.definition != nil || cA2.input != nil || cA2.raw != nil || cA2.lease != nil {
		t.Fatal("closed dict A2 codec retained state or references")
	}
	if !errors.Is(leaseA2.Resize(1), memtable.ErrCOWClosed) {
		t.Fatal("dict A2 lease remained open after workspace close")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if stats := db.cow.budget.Stats(); stats.TotalBytes != 0 || stats.ReservedBytes != 0 || stats.ExternalLeases != 0 {
		t.Fatalf("leaked budget after dict switch close: %+v", stats)
	}
}

func TestW46CodecWithDictionaryConcurrentRace(t *testing.T) {
	val := bytes.Repeat([]byte("concurrent-w46-codec-value-"), 256)
	db, _, shapeLZ4, _, _ := w46BlockCompressedFixture(t, backenddb.ValueLogBlockLZ4, val)
	shapeSnappy := shapeLZ4
	shapeSnappy.Codec = valuelog.BlockCodecSnappy
	shapeZSTD := shapeLZ4
	shapeZSTD.Codec = valuelog.BlockCodecZSTD
	shapeBS4 := shapeLZ4
	shapeBS4.Codec = valuelog.BlockCodecZSTDByteSplit4
	shapes := []valuelog.COWRecordShape{shapeLZ4, shapeSnappy, shapeZSTD, shapeBS4}

	limits := db.cow.readLimits()
	budget := db.cow.budget
	before := budget.Stats()
	const workers = 32
	const iters = 64

	var firstErr atomic.Value
	var wg sync.WaitGroup
	wg.Add(workers)
	for g := 0; g < workers; g++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				w, err := admitCOWReadWorkspace(budget, limits)
				if err != nil {
					firstErr.CompareAndSwap(nil, err)
					return
				}
				sh := shapes[(id+i)%len(shapes)]
				c, err := w.codecWithDictionary(sh, nil)
				if err != nil {
					w.close()
					firstErr.CompareAndSwap(nil, err)
					return
				}
				// Stamp buffers to confirm zero cross-goroutine aliasing under -race.
				mark := byte(id ^ i)
				if len(c.input) > 0 {
					c.input[0] = mark
					c.input[len(c.input)-1] = ^mark
				}
				if len(c.raw) > 0 {
					c.raw[0] = mark
					c.raw[len(c.raw)-1] = ^mark
				}
				if len(c.input) > 0 && (c.input[0] != mark || c.input[len(c.input)-1] != ^mark) {
					w.close()
					firstErr.CompareAndSwap(nil, fmt.Errorf("input buffer aliasing detected"))
					return
				}
				if len(c.raw) > 0 && (c.raw[0] != mark || c.raw[len(c.raw)-1] != ^mark) {
					w.close()
					firstErr.CompareAndSwap(nil, fmt.Errorf("raw buffer aliasing detected"))
					return
				}
				// Exercise shape switch on the same workspace.
				if sh.Codec == valuelog.BlockCodecZSTD || sh.Codec == valuelog.BlockCodecZSTDByteSplit4 {
					next := shapeBS4
					if sh.Codec == valuelog.BlockCodecZSTDByteSplit4 {
						next = shapeZSTD
					}
					c2, err := w.codecWithDictionary(next, nil)
					if err != nil {
						w.close()
						firstErr.CompareAndSwap(nil, err)
						return
					}
					if c2 != c {
						w.close()
						firstErr.CompareAndSwap(nil, fmt.Errorf("expected ZSTD/BS4 reuse"))
						return
					}
				}
				w.close()
			}
		}(g)
	}
	wg.Wait()
	if err := firstErr.Load(); err != nil {
		t.Fatal(err)
	}
	if stats := budget.Stats(); stats.ReservedBytes != before.ReservedBytes || stats.ExternalLeases != before.ExternalLeases {
		t.Fatalf("leaked budget after concurrent race test: before=%+v after=%+v", before, stats)
	}
}

func TestW46CodecBufPoolBoundsAndDistinctness(t *testing.T) {
	// Below floor, non-power-of-2, and above ceiling bypass the pool cleanly.
	for _, size := range []uint64{0, 512, 1536, (1 << cowCodecBufPoolMaxShift) + 1, 2 << cowCodecBufPoolMaxShift} {
		if _, ok := cowCodecBufPoolIndex(size); ok {
			t.Fatalf("expected size %d to bypass pool", size)
		}
		b, cb := getCOWCodecBuf(size)
		if cb != nil || uint64(len(b)) != size || uint64(cap(b)) != size {
			t.Fatalf("size %d: got len=%d cap=%d pooled=%v", size, len(b), cap(b), cb != nil)
		}
		putCOWCodecBuf(cb)
	}

	// Exact power-of-2 buckets return distinct non-overlapping slices of exact size.
	const n = 16 << 10
	b1, cb1 := getCOWCodecBuf(n)
	b2, cb2 := getCOWCodecBuf(n)
	if cb1 == nil || cb2 == nil || cb1 == cb2 {
		t.Fatalf("expected distinct pooled wrappers for size %d", n)
	}
	if len(b1) != n || cap(b1) != n || len(b2) != n || cap(b2) != n {
		t.Fatalf("unexpected slice dims: b1=(%d,%d) b2=(%d,%d)", len(b1), cap(b1), len(b2), cap(b2))
	}
	b1[0] = 0xAA
	b2[0] = 0x55
	if b1[0] != 0xAA || b2[0] != 0x55 {
		t.Fatal("pooled buffers aliased")
	}
	// Truncating len before put must restore full cap on next get.
	cb1.b = cb1.b[:128]
	putCOWCodecBuf(cb1)
	putCOWCodecBuf(cb2)
	b3, cb3 := getCOWCodecBuf(n)
	if cb3 == nil || len(b3) != n || cap(b3) != n {
		t.Fatalf("restored buffer wrong size: len=%d cap=%d pooled=%v", len(b3), cap(b3), cb3 != nil)
	}
	putCOWCodecBuf(cb3)
}

func TestW46CodecDictAndShapeSwitchCleanupVerifyAllFields(t *testing.T) {
	// Ensure buffer growth replacement still closes old lease and recycles unchanged buffer.
	valSmall := bytes.Repeat([]byte("a"), 16<<10)
	valBig := make([]byte, 32<<10)
	rng := rand.New(rand.NewSource(99))
	for i := 0; i < len(valBig); i += 1024 {
		rng.Read(valBig[i : i+512])
		copy(valBig[i+512:i+1024], valBig[i:i+256])
	}
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: filepath.Join(dir, "backend")})
	if err != nil {
		t.Fatal(err)
	}
	db, err := Open(dir, backend, Options{
		DisableWAL:               true,
		AllowUnsafe:              true,
		MemtableMode:             "cow_btree",
		FlushThreshold:           1 << 30,
		ValueLogPointerThreshold: 1,
		ValueLogCompression:      uint8(vlogCompressionBlock),
		ValueLogBlockCodec:       uint8(backenddb.ValueLogBlockLZ4),
	})
	if err != nil {
		_ = backend.Close()
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if err := db.Set([]byte("small"), valSmall); err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte("big"), valBig); err != nil {
		t.Fatal(err)
	}
	s, err := db.acquireCOWSnapshotWithError()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	inspect := func(key string) valuelog.COWRecordShape {
		t.Helper()
		entry, err := s.GetEntryExact([]byte(key))
		if err != nil {
			t.Fatal(err)
		}
		s.cowReadMu.Lock()
		defer s.cowReadMu.Unlock()
		w, err := s.cowWorkspaceLocked()
		if err != nil {
			t.Fatal(err)
		}
		f, err := w.file(entry.ValuePtr)
		if err != nil {
			t.Fatal(err)
		}
		shape, err := f.InspectCOWRecord(entry.ValuePtr, db.cow.readLimits())
		if err != nil {
			t.Fatal(err)
		}
		return shape
	}
	shSmall := inspect("small")
	shBig := inspect("big")

	w, err := admitCOWReadWorkspace(db.cow.budget, db.cow.readLimits())
	if err != nil {
		t.Fatal(err)
	}
	c1, err := w.codecWithDictionary(shSmall, nil)
	if err != nil {
		w.close()
		t.Fatal(err)
	}
	oldLease := c1.lease
	c2, err := w.codecWithDictionary(shBig, nil)
	if err != nil {
		w.close()
		t.Fatal(err)
	}
	if c1.inputPool != nil || c1.rawPool != nil || c1.input != nil || c1.raw != nil || c1.decoder != nil || c1.lease != nil {
		w.close()
		t.Fatal("replaced codec retained pool/buffer/decoder/lease refs")
	}
	if !errors.Is(oldLease.Resize(1), memtable.ErrCOWClosed) {
		w.close()
		t.Fatal("replaced codec lease remained open")
	}
	if uint64(cap(c2.input)) < cowReadCapacity(shBig.PayloadBytes()) || uint64(cap(c2.raw)) < cowReadCapacity(shBig.RawBytes) {
		w.close()
		t.Fatalf("replaced codec undersized: input=%d raw=%d", cap(c2.input), cap(c2.raw))
	}
	w.close()
	if c2.inputPool != nil || c2.rawPool != nil || c2.input != nil || c2.raw != nil || c2.decoder != nil || c2.lease != nil {
		t.Fatal("closed codec retained pool/buffer/decoder/lease refs")
	}
}
