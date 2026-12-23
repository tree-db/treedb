package caching

import (
	"fmt"
	"path/filepath"
	"testing"

	"treedb.dev/engine/batch"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
)

func openCOWPreflightTestDB(t testing.TB, shards int) *DB {
	t.Helper()
	dir := t.TempDir()
	backendDir := filepath.Join(dir, "backend")
	backend, err := backenddb.Open(backenddb.Options{
		Dir:                    backendDir,
		DisableBackgroundPrune: true,
		ValueLog:               backenddb.ValueLogOptions{PointerThreshold: 1 << 30},
	})
	if err != nil {
		t.Fatal(err)
	}
	db, err := Open(dir, backend, Options{
		DisableWAL:               true,
		AllowUnsafe:              true,
		MemtableMode:             "cow_btree",
		MemtableShards:           shards,
		COWMemtableLimits:        memtable.DefaultCOWLimits(),
		FlushThreshold:           1 << 30,
		ValueLogPointerThreshold: 1 << 30,
		ValueLogCompression:      uint8(vlogCompressionOff),
	})
	if err != nil {
		_ = backend.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !db.closing.Load() {
			_ = db.Close()
		}
	})
	return db
}

func TestCOWGenerationPreflightMatchesDirectRollover(t *testing.T) {
	db := openCOWPreflightTestDB(t, 4)
	const n = 32
	b := db.NewBatchWithSize(n)
	defer b.Close()
	val := make([]byte, 64)
	for i := 0; i < n; i++ {
		key := []byte(fmt.Sprintf("k-%04d", n-1-i))
		if i%5 == 0 {
			if err := b.Delete(key); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := b.Set(key, val); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := b.cowPrepareWriteStorage(); err != nil {
		t.Fatal(err)
	}
	_, _, _, valueLogEnabled, eligibleIdxs, _, _, _ := b.cowWriteRegularPrecheck(false)
	pf := b.cowBuildGenerationPreflight(valueLogEnabled, eligibleIdxs, true)

	db.cow.writerMu.Lock()
	wantControl, wantErr := b.cowKnownControlCharge(pf.groups)
	gotControl, gotErr := b.cowKnownControlChargeWithPreflight(pf.groups, pf.n, pf.pointers, pf.journalArena, true)
	r1, p1, pr1, e1 := b.cowGenerationRollover(true)
	r2, p2, pr2, e2 := b.cowGenerationRolloverWithPreflight(true, &pf)
	db.cow.writerMu.Unlock()

	if wantErr != nil || gotErr != nil || wantControl != gotControl {
		t.Fatalf("control mismatch: want=(%d,%v) got=(%d,%v)", wantControl, wantErr, gotControl, gotErr)
	}
	if (r1 != nil) != (r2 != nil) || p1 != p2 || pr1 != pr2 || e1 != e2 {
		t.Fatalf("rollover mismatch: direct=(%v,%v,%v,%v) preflight=(%v,%v,%v,%v)", r1 != nil, p1, pr1, e1, r2 != nil, p2, pr2, e2)
	}
	if r1 != nil {
		_ = r1.drain()
	}
	if r2 != nil {
		_ = r2.drain()
	}

	// Verify pointer policy flip invalidates and rebuilds preflight groups cleanly.
	b2 := db.NewBatchWithSize(2)
	defer b2.Close()
	if err := b2.Set([]byte("ptr-k1"), make([]byte, 128)); err != nil {
		t.Fatal(err)
	}
	if err := b2.cowPrepareWriteStorage(); err != nil {
		t.Fatal(err)
	}
	liveAllow := db.allowValueLogPointers()
	pfFlip := b2.cowBuildGenerationPreflight(true, []int{0}, true)
	// Force mismatch vs live policy so cowGenerationRolloverWithPreflight rebuilds.
	pfFlip.allowPointers = !liveAllow
	pfFlip.pointers = 99
	db.cow.writerMu.Lock()
	_, _, _, err := b2.cowGenerationRolloverWithPreflight(true, &pfFlip)
	db.cow.writerMu.Unlock()
	if err != nil {
		t.Fatalf("rollover with flipped pointer policy failed: %v", err)
	}
	wantPointers := 0
	if liveAllow {
		wantPointers = 1
	}
	if pfFlip.allowPointers != liveAllow || pfFlip.pointers != wantPointers {
		t.Fatalf("expected preflight rebuild allow=%v pointers=%d, got allow=%v pointers=%d", liveAllow, wantPointers, pfFlip.allowPointers, pfFlip.pointers)
	}
}

func TestCOWWriteRegularPrecheckZeroInlineHoist(t *testing.T) {
	db := openCOWPreflightTestDB(t, 4)
	db.disableJournal = false
	defer func() { db.disableJournal = true }()

	b := db.NewBatchWithSize(4)
	defer b.Close()
	zero := make([]byte, 32)
	for i := 0; i < 4; i++ {
		if err := b.Set([]byte(fmt.Sprintf("z-%d", i)), zero); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.cowPrepareWriteStorage(); err != nil {
		t.Fatal(err)
	}
	_, _, _, _, _, zeroBatch, zeroLen, _ := b.cowWriteRegularPrecheck(false)
	if !zeroBatch || zeroLen != len(zero) {
		t.Fatalf("expected zeroInlineWALBatch=true len=%d, got %v len=%d", len(zero), zeroBatch, zeroLen)
	}

	bNonZero := db.NewBatchWithSize(2)
	defer bNonZero.Close()
	nonZero := make([]byte, 32)
	nonZero[15] = 1
	_ = bNonZero.Set([]byte("nz-0"), zero)
	_ = bNonZero.Set([]byte("nz-1"), nonZero)
	if err := bNonZero.cowPrepareWriteStorage(); err != nil {
		t.Fatal(err)
	}
	_, _, _, _, _, zeroBatch, _, _ = bNonZero.cowWriteRegularPrecheck(false)
	if zeroBatch {
		t.Fatal("expected zeroInlineWALBatch=false for non-zero value")
	}
	_ = batch.OpPut
}

func BenchmarkCOWGenerationRolloverWriterMuWork(b *testing.B) {
	db := openCOWPreflightTestDB(b, 8)
	const n = 64
	bt := db.NewBatchWithSize(n)
	defer bt.Close()
	val := make([]byte, 128)
	for i := 0; i < n; i++ {
		if err := bt.Set([]byte(fmt.Sprintf("bench-key-%04d", n-1-i)), val); err != nil {
			b.Fatal(err)
		}
	}
	if err := bt.cowPrepareWriteStorage(); err != nil {
		b.Fatal(err)
	}
	_, _, _, valueLogEnabled, eligibleIdxs, _, _, _ := bt.cowWriteRegularPrecheck(false)
	pf := bt.cowBuildGenerationPreflight(valueLogEnabled, eligibleIdxs, true)

	b.Run("direct_in_writermu", func(b *testing.B) {
		db.cow.writerMu.Lock()
		defer db.cow.writerMu.Unlock()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, _, _, err := bt.cowGenerationRollover(true)
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("preflight_hoisted", func(b *testing.B) {
		db.cow.writerMu.Lock()
		defer db.cow.writerMu.Unlock()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, _, _, err := bt.cowGenerationRolloverWithPreflight(true, &pf)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}
