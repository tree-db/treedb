package collections

import (
	"fmt"
	"runtime"
	"sync"
	"testing"
	"unsafe"

	"treedb.dev/internal/txnhistory"
)

func w19DrainStrongPools() {
	nativeJSONTxnDepsStrongPool.drain()
	nativeByteChunkStrongPool.drain()
}

func TestW19_1_DepsStrongPoolSurvivesGCAndZeroAllocs(t *testing.T) {
	w19DrainStrongPools()
	defer w19DrainStrongPools()

	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "w19_deps_gc")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	const n = 256
	if n < nativeJSONTxnDepsStrongMinCap {
		t.Fatalf("test n=%d must be >= minCap=%d", n, nativeJSONTxnDepsStrongMinCap)
	}

	tx, err := mgr.nativeJSON.beginPooled("w19_deps_gc")
	if err != nil {
		t.Fatalf("beginPooled: %v", err)
	}
	tx.pooledDeps = nil
	tx.growDependencies(n)
	if cap(tx.dependencies) != n {
		_ = tx.releasePooled()
		t.Fatalf("dependencies cap=%d want %d", cap(tx.dependencies), n)
	}
	depPtr := &tx.dependencies[:1][0]
	sentinel := []byte("w19-dep-sentinel")
	for len(tx.dependencies) < n {
		tx.dependencies = append(tx.dependencies, txnhistory.Dependency{Key: sentinel})
	}
	backing := tx.dependencies[:n:n]

	if err := tx.releasePooled(); err != nil {
		t.Fatalf("releasePooled: %v", err)
	}
	// Accepted slice must be detached from *tx so nativeJSONTxnPool never aliases strong pool.
	if tx.pooledDeps != nil {
		t.Fatalf("releasePooled retained strong-pooled pooledDeps on txn (cap=%d)", cap(tx.pooledDeps))
	}
	for i := 0; i < n; i++ {
		if backing[i].Key != nil || backing[i].End != nil {
			t.Fatalf("deps slot %d not zeroed after releasePooled", i)
		}
	}

	wantBytes := int64(n) * int64(unsafe.Sizeof(txnhistory.Dependency{}))
	for i := 0; i < 5; i++ {
		runtime.GC()
	}
	if got := nativeJSONTxnDepsStrongPool.retainedBytes(); got != wantBytes {
		t.Fatalf("deps retainedBytes=%d after GC, want %d", got, wantBytes)
	}

	// Re-acquire on a fresh NativeJSONTxn struct (independent of sync.Pool) and confirm exact backing reuse.
	fresh := NativeJSONTxn{pooled: true}
	fresh.dependencies = fresh.inlineDeps[:1]
	fresh.dependencies[0] = txnhistory.Dependency{Key: []byte("initial")}
	fresh.growDependencies(n)
	if len(fresh.dependencies) != 1 || cap(fresh.dependencies) != n {
		t.Fatalf("fresh dependencies=(%d,%d), want (1,%d)", len(fresh.dependencies), cap(fresh.dependencies), n)
	}
	if &fresh.dependencies[0] != depPtr {
		t.Fatalf("deps strong pool did not survive GC with same backing pointer")
	}
	if got := nativeJSONTxnDepsStrongPool.retainedBytes(); got != 0 {
		t.Fatalf("deps retainedBytes=%d after pop, want 0", got)
	}

	// Growing from 256 -> 512 must clear and return the replaced 256 slice to nativeJSONTxnDepsStrongPool.
	fresh.growDependencies(512)
	if got := nativeJSONTxnDepsStrongPool.retainedBytes(); got != wantBytes {
		t.Fatalf("replaced 256-cap deps not returned to strong pool: got=%d want=%d", got, wantBytes)
	}
	reusedOld := nativeJSONTxnDepsStrongPool.get(n)
	if reusedOld == nil || &reusedOld[:1][0] != depPtr {
		t.Fatalf("strong pool did not return the exact replaced 256-cap deps slice")
	}
	if reusedOld[:1][0].Key != nil {
		t.Fatalf("replaced 256-cap deps slice was not cleared before strong pool put")
	}

	// Round-trip via strong pool must allocate 0 allocs/op.
	fresh.clearPooledDepsLocked()
	warmDeps := fresh.pooledDeps
	fresh.pooledDeps = nil
	if !nativeJSONTxnDepsStrongPool.put(warmDeps) {
		t.Fatalf("failed to return warmed 512-cap deps slice to strong pool")
	}
	allocs := testing.AllocsPerRun(50, func() {
		fresh.dependencies = fresh.inlineDeps[:0]
		fresh.growDependencies(512)
		fresh.clearPooledDepsLocked()
		d := fresh.pooledDeps
		fresh.pooledDeps = nil
		if !nativeJSONTxnDepsStrongPool.put(d) {
			t.Fatalf("round-trip deps put rejected")
		}
	})
	if allocs != 0 {
		t.Fatalf("deps strong pool round-trip allocated %.2f allocs/op, want 0", allocs)
	}
}

func TestW19_1_DepsStrongPoolMinCapCapAndOverflowFallback(t *testing.T) {
	w18DrainBatchStrongPools()
	w19DrainStrongPools()
	defer func() {
		w18DrainBatchStrongPools()
		w19DrainStrongPools()
	}()

	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "w19_deps_caps")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	// 1. Below minCap stays on *tx (never enters strong pool).
	txSmall, err := mgr.nativeJSON.beginPooled("w19_deps_caps")
	if err != nil {
		t.Fatalf("beginPooled(small): %v", err)
	}
	txSmall.pooledDeps = nil
	txSmall.growDependencies(nativeJSONTxnDepsStrongMinCap - 1)
	if err := txSmall.releasePooled(); err != nil {
		t.Fatalf("releasePooled(small): %v", err)
	}
	if got := nativeJSONTxnDepsStrongPool.retainedBytes(); got != 0 {
		t.Fatalf("below-minCap deps entered strong pool: retainedBytes=%d", got)
	}
	if cap(txSmall.pooledDeps) != nativeJSONTxnDepsStrongMinCap-1 {
		t.Fatalf("below-minCap deps not retained on *tx: cap=%d", cap(txSmall.pooledDeps))
	}

	// 2. Oversized (> nativeJSONTxnDepsPoolMaxCap) is dropped on releasePooled.
	txOver, err := mgr.nativeJSON.beginPooled("w19_deps_caps")
	if err != nil {
		t.Fatalf("beginPooled(over): %v", err)
	}
	txOver.pooledDeps = make([]txnhistory.Dependency, 0, nativeJSONTxnDepsPoolMaxCap+1)
	if err := txOver.releasePooled(); err != nil {
		t.Fatalf("releasePooled(over): %v", err)
	}
	if txOver.pooledDeps != nil || nativeJSONTxnDepsStrongPool.retainedBytes() != 0 {
		t.Fatalf("oversized deps not dropped cleanly: txCap=%d strongBytes=%d",
			cap(txOver.pooledDeps), nativeJSONTxnDepsStrongPool.retainedBytes())
	}

	// 3. Fill deps strong pool to 8 MiB cap; verify strict cap, isolation from W18 batch
	//    global counter, and fallback to keeping slice on *tx when strong pool is full.
	filled := 0
	for {
		s := make([]txnhistory.Dependency, 0, nativeJSONTxnDepsPoolMaxCap)
		if !nativeJSONTxnDepsStrongPool.put(s) {
			break
		}
		filled++
		if filled > 32 {
			t.Fatalf("deps strong pool failed to enforce 8 MiB cap")
		}
	}
	if got := nativeJSONTxnDepsStrongPool.retainedBytes(); got <= 0 || got > nativeJSONTxnDepsStrongMaxBytes {
		t.Fatalf("deps retainedBytes=%d out of (0, %d]", got, nativeJSONTxnDepsStrongMaxBytes)
	}
	if got := nativeJSONTxnBatchStrongTotalBytes.Load(); got != 0 {
		t.Fatalf("deps strong pool leaked into W18 batch global counter: %d", got)
	}

	txFull, err := mgr.nativeJSON.beginPooled("w19_deps_caps")
	if err != nil {
		t.Fatalf("beginPooled(full): %v", err)
	}
	ovfDeps := make([]txnhistory.Dependency, 0, nativeJSONTxnDepsPoolMaxCap)
	txFull.pooledDeps = ovfDeps
	if err := txFull.releasePooled(); err != nil {
		t.Fatalf("releasePooled(full): %v", err)
	}
	if txFull.pooledDeps == nil || cap(txFull.pooledDeps) != nativeJSONTxnDepsPoolMaxCap {
		t.Fatalf("expected full deps strong pool to fall back to retaining slice on *tx")
	}
}

func TestW19_1_ByteChunkStrongPoolSurvivesGCAndExactBestFitSplitTail(t *testing.T) {
	w19DrainStrongPools()
	defer w19DrainStrongPools()

	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "w19_chunk_gc")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	// 1. GC survival and zero aliasing across releasePooled -> GC -> fresh txn.
	tx, err := mgr.nativeJSON.beginPooled("w19_chunk_gc")
	if err != nil {
		t.Fatalf("beginPooled: %v", err)
	}
	tx.smallDocChunks = nativePooledByteChunks{}
	tx.depKeyChunks = nativePooledByteChunks{}

	const docSz = 64 << 10
	const depSz = 32 << 10
	docCh := tx.allocSmallDocChunk(docSz)
	depCh := tx.allocDepKeyChunk(depSz)
	if len(docCh) != docSz || cap(docCh) != docSz || len(depCh) != depSz || cap(depCh) != depSz {
		_ = tx.releasePooled()
		t.Fatalf("unexpected chunk shapes: doc=(%d,%d) dep=(%d,%d)", len(docCh), cap(docCh), len(depCh), cap(depCh))
	}
	docPtr := &docCh[0]
	depPtr := &depCh[0]

	if err := tx.releasePooled(); err != nil {
		t.Fatalf("releasePooled: %v", err)
	}
	if tx.smallDocChunks.totalBytes != 0 || len(tx.smallDocChunks.chunks) != 0 {
		t.Fatalf("releasePooled left strong-pooled smallDocChunks on *tx: bytes=%d chunks=%d",
			tx.smallDocChunks.totalBytes, len(tx.smallDocChunks.chunks))
	}
	if tx.depKeyChunks.totalBytes != 0 || len(tx.depKeyChunks.chunks) != 0 {
		t.Fatalf("releasePooled left strong-pooled depKeyChunks on *tx: bytes=%d chunks=%d",
			tx.depKeyChunks.totalBytes, len(tx.depKeyChunks.chunks))
	}

	for i := 0; i < 5; i++ {
		runtime.GC()
	}
	if got := nativeByteChunkStrongPool.retainedBytes(); got != int64(docSz+depSz) {
		t.Fatalf("byte chunk strong pool retainedBytes=%d after GC, want %d", got, docSz+depSz)
	}

	fresh := NativeJSONTxn{pooled: true}
	docCh2 := fresh.allocSmallDocChunk(docSz)
	depCh2 := fresh.allocDepKeyChunk(depSz)
	if &docCh2[0] != docPtr || &depCh2[0] != depPtr {
		t.Fatalf("byte chunk strong pool did not survive GC with exact backing pointers: doc=%v dep=%v",
			&docCh2[0] == docPtr, &depCh2[0] == depPtr)
	}
	if len(docCh2) != docSz || cap(docCh2) != docSz || len(depCh2) != depSz || cap(depCh2) != depSz {
		t.Fatalf("reused chunks lost 3-index cap parity: doc=(%d,%d) dep=(%d,%d)",
			len(docCh2), cap(docCh2), len(depCh2), cap(depCh2))
	}
	if got := nativeByteChunkStrongPool.retainedBytes(); got != 0 {
		t.Fatalf("byte chunk strong pool retainedBytes=%d after popping both, want 0", got)
	}

	// 2. Exact match must be preferred over 1.25x best-fit even if best-fit was pushed later.
	exact16 := make([]byte, 16<<10)
	fit18 := make([]byte, 18<<10)
	if !nativeByteChunkStrongPool.put(exact16) || !nativeByteChunkStrongPool.put(fit18) {
		t.Fatalf("failed to seed exact16 and fit18")
	}
	var cExact nativePooledByteChunks
	got16 := cExact.alloc(true, 16<<10, nativeJSONTxnSmallDocSlabMaxCap)
	if &got16[0] != &exact16[0] || len(got16) != 16<<10 || cap(got16) != 16<<10 {
		t.Fatalf("alloc(16 KiB) did not prefer exact 16 KiB chunk over 18 KiB chunk")
	}
	if nativeByteChunkStrongPool.retainedBytes() != 18<<10 {
		t.Fatalf("remaining strong pool bytes=%d, want %d", nativeByteChunkStrongPool.retainedBytes(), 18<<10)
	}
	nativeByteChunkStrongPool.drain()

	// 3. 1.25x best-fit sets splitSlotPlus1/splitOff and returns 3-index ch[:n:n];
	//    unused tail is carved cleanly with zero aliasing and zero allocs.
	fit20 := make([]byte, 20<<10) // exact 1.25x of 16 KiB
	if !nativeByteChunkStrongPool.put(fit20) {
		t.Fatalf("failed to seed fit20")
	}
	var cSplit nativePooledByteChunks
	head16 := cSplit.alloc(true, 16<<10, nativeJSONTxnSmallDocSlabMaxCap)
	if &head16[0] != &fit20[0] || len(head16) != 16<<10 || cap(head16) != 16<<10 {
		t.Fatalf("1.25x best-fit failed: samePtr=%v len=%d cap=%d", &head16[0] == &fit20[0], len(head16), cap(head16))
	}
	if cSplit.splitSlotPlus1 != 1 || cSplit.splitOff != 16<<10 || cSplit.totalBytes != 20<<10 {
		t.Fatalf("split state mismatch: slot=%d off=%d totalBytes=%d", cSplit.splitSlotPlus1, cSplit.splitOff, cSplit.totalBytes)
	}
	tail4 := cSplit.alloc(true, 4<<10, nativeJSONTxnSmallDocSlabMaxCap)
	if &tail4[0] != &fit20[16<<10] || len(tail4) != 4<<10 || cap(tail4) != 4<<10 {
		t.Fatalf("split tail did not carve [16 KiB:20 KiB]: samePtr=%v len=%d cap=%d",
			&tail4[0] == &fit20[16<<10], len(tail4), cap(tail4))
	}
	if cSplit.splitSlotPlus1 != 0 || cSplit.splitOff != 0 {
		t.Fatalf("exhausted split slot not cleared: slot=%d off=%d", cSplit.splitSlotPlus1, cSplit.splitOff)
	}
	for i := range head16 {
		head16[i] = 0xAA
	}
	for i := range tail4 {
		tail4[i] = 0x55
	}
	if head16[len(head16)-1] != 0xAA || tail4[0] != 0x55 {
		t.Fatalf("split head and tail aliased")
	}

	// 4. Strictly > 1.25x chunk must NOT be popped.
	over21 := make([]byte, (20<<10)+1)
	if !nativeByteChunkStrongPool.put(over21) {
		t.Fatalf("failed to seed over21")
	}
	var cOver nativePooledByteChunks
	fresh16 := cOver.alloc(true, 16<<10, nativeJSONTxnSmallDocSlabMaxCap)
	if &fresh16[0] == &over21[0] {
		t.Fatalf("alloc(16 KiB) popped >1.25x chunk (cap=%d)", cap(over21))
	}
	if nativeByteChunkStrongPool.retainedBytes() != int64(cap(over21)) {
		t.Fatalf("over21 chunk unexpectedly removed from strong pool")
	}
	nativeByteChunkStrongPool.drain()

	// 5. Enforce c.totalBytes + cap(ch) <= maxTotalBytes: 496 KiB live + 16 KiB request
	//    must NOT pop a 20 KiB chunk (496 + 20 = 516 KiB > 512 KiB).
	if !nativeByteChunkStrongPool.put(make([]byte, 20<<10)) {
		t.Fatalf("failed to seed 20 KiB chunk for cap bound check")
	}
	var cBound nativePooledByteChunks
	_ = cBound.alloc(true, 496<<10, nativeJSONTxnSmallDocSlabMaxCap)
	rem16 := cBound.alloc(true, 16<<10, nativeJSONTxnSmallDocSlabMaxCap)
	if len(rem16) != 16<<10 || cap(rem16) != 16<<10 {
		t.Fatalf("rem16 shape=(%d,%d), want (16 KiB, 16 KiB)", len(rem16), cap(rem16))
	}
	if cBound.totalBytes != nativeJSONTxnSmallDocSlabMaxCap {
		t.Fatalf("cBound.totalBytes=%d exceeded maxTotalBytes=%d", cBound.totalBytes, nativeJSONTxnSmallDocSlabMaxCap)
	}
	if nativeByteChunkStrongPool.retainedBytes() != 20<<10 {
		t.Fatalf("20 KiB chunk should have remained in strong pool when c.totalBytes+20KiB > 512KiB")
	}

	// 6. Unpooled alloc (pooled == false) must NEVER pop from nativeByteChunkStrongPool.
	unpooled := cBound.alloc(false, 20<<10, nativeJSONTxnSmallDocSlabMaxCap)
	if len(unpooled) != 20<<10 || nativeByteChunkStrongPool.retainedBytes() != 20<<10 {
		t.Fatalf("unpooled alloc popped from strong pool")
	}
}

func TestW19_1_ByteChunkStrongPoolStrictCapDisplacementAndPartialDetach(t *testing.T) {
	// 1. Unit test nativeByteChunkFreelist strict byte cap & strictly-smaller displacement.
	pool := nativeByteChunkFreelist{
		minCap:   4096,
		maxCap:   512 << 10,
		maxBytes: 32 << 10, // 32 KiB
	}
	if pool.put(nil) || pool.put(make([]byte, 4095)) || pool.put(make([]byte, (512<<10)+1)) {
		t.Fatalf("pool accepted nil, <minCap, or >maxCap chunk")
	}
	for i := 0; i < 4; i++ {
		if !pool.put(make([]byte, 8<<10)) {
			t.Fatalf("failed to seed 8 KiB chunk %d", i)
		}
	}
	// Same-size chunk must NOT displace existing entries.
	if pool.put(make([]byte, 8<<10)) {
		t.Fatalf("same-size 8 KiB chunk unexpectedly displaced existing entries")
	}
	// Larger 16 KiB chunk displaces two 8 KiB chunks (total remains 32 KiB).
	large16 := make([]byte, 16<<10)
	if !pool.put(large16) {
		t.Fatalf("larger 16 KiB chunk failed to displace 8 KiB chunks")
	}
	if pool.retainedBytes() != 32<<10 {
		t.Fatalf("retainedBytes=%d after displacement, want 32 KiB", pool.retainedBytes())
	}
	got16 := pool.get(16<<10, 512<<10)
	if got16 == nil || &got16[0] != &large16[0] {
		t.Fatalf("get(16 KiB) did not return displaced larger chunk")
	}

	// Failed displacement (insufficient other-bucket bytes) must leave existing entries untouched.
	pool.drain()
	c8 := make([]byte, 8<<10)
	c24 := make([]byte, 24<<10)
	if !pool.put(c8) || !pool.put(c24) {
		t.Fatalf("failed to seed 8 KiB + 24 KiB")
	}
	if pool.put(make([]byte, 24<<10)) {
		t.Fatalf("24 KiB chunk succeeded despite only 8 KiB in other buckets")
	}
	if pool.retainedBytes() != 32<<10 {
		t.Fatalf("failed displacement mutated retainedBytes=%d", pool.retainedBytes())
	}
	if g := pool.get(24<<10, 512<<10); g == nil || &g[0] != &c24[0] {
		t.Fatalf("failed displacement evicted 24 KiB chunk")
	}
	if g := pool.get(8<<10, 512<<10); g == nil || &g[0] != &c8[0] {
		t.Fatalf("failed displacement evicted 8 KiB chunk")
	}

	// 2. Partial detach in releasePooled(): <4 KiB chunk stays on *tx with accurate totalBytes,
	//    while >=4 KiB chunk moves to nativeByteChunkStrongPool.
	w19DrainStrongPools()
	defer w19DrainStrongPools()

	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "w19_chunk_detach")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	tx, err := mgr.nativeJSON.beginPooled("w19_chunk_detach")
	if err != nil {
		t.Fatalf("beginPooled: %v", err)
	}
	tx.smallDocChunks = nativePooledByteChunks{}
	small2K := tx.allocSmallDocChunk(2048)
	big16K := tx.allocSmallDocChunk(16 << 10)
	small2KPtr := &small2K[0]
	big16KPtr := &big16K[0]

	if err := tx.releasePooled(); err != nil {
		t.Fatalf("releasePooled(partial): %v", err)
	}
	if len(tx.smallDocChunks.chunks) != 1 || tx.smallDocChunks.totalBytes != 2048 || &tx.smallDocChunks.chunks[0][0] != small2KPtr {
		t.Fatalf("partial detach corrupted retained small chunk: len=%d totalBytes=%d",
			len(tx.smallDocChunks.chunks), tx.smallDocChunks.totalBytes)
	}
	if nativeByteChunkStrongPool.retainedBytes() != 16<<10 {
		t.Fatalf("eligible 16 KiB chunk not moved to strong pool: bytes=%d", nativeByteChunkStrongPool.retainedBytes())
	}
	popped16 := nativeByteChunkStrongPool.get(16<<10, 512<<10)
	if popped16 == nil || &popped16[0] != big16KPtr {
		t.Fatalf("strong pool did not return exact detached 16 KiB chunk")
	}

	// 3. Global 16 MiB cap enforcement + overflow fallback to *tx on releasePooled().
	filled := 0
	for {
		if !nativeByteChunkStrongPool.put(make([]byte, 512<<10)) {
			break
		}
		filled++
		if filled > 64 {
			t.Fatalf("byte chunk strong pool failed to enforce 16 MiB cap")
		}
	}
	if got := nativeByteChunkStrongPool.retainedBytes(); got != nativeJSONTxnByteChunkStrongMaxBytes {
		t.Fatalf("byte chunk strong pool retainedBytes=%d, want %d", got, nativeJSONTxnByteChunkStrongMaxBytes)
	}

	txFull, err := mgr.nativeJSON.beginPooled("w19_chunk_detach")
	if err != nil {
		t.Fatalf("beginPooled(full): %v", err)
	}
	txFull.smallDocChunks = nativePooledByteChunks{}
	ovfChunk := make([]byte, 512<<10)
	txFull.smallDocChunks.chunks = [][]byte{ovfChunk}
	txFull.smallDocChunks.totalBytes = 512 << 10
	if err := txFull.releasePooled(); err != nil {
		t.Fatalf("releasePooled(full): %v", err)
	}
	if len(txFull.smallDocChunks.chunks) != 1 || txFull.smallDocChunks.totalBytes != 512<<10 || &txFull.smallDocChunks.chunks[0][0] != &ovfChunk[0] {
		t.Fatalf("expected full byte chunk strong pool to fall back to retaining chunk on *tx: len=%d bytes=%d",
			len(txFull.smallDocChunks.chunks), txFull.smallDocChunks.totalBytes)
	}
}

func TestW19_1_ByteChunkStrongPoolWorkloadShiftRecovery(t *testing.T) {
	w19DrainStrongPools()
	defer w19DrainStrongPools()

	// 1. Downward workload shift: fill 16 MiB pool with 32 x 512 KiB chunks,
	//    then shift to 64 KiB chunks and verify cold 512 KiB chunks are displaced,
	//    strict 16 MiB cap holds, exact-cap-first wins, and 1.25x COW parity holds.
	for i := 0; i < 32; i++ {
		if !nativeByteChunkStrongPool.put(make([]byte, 512<<10)) {
			t.Fatalf("failed to seed 512 KiB chunk %d", i)
		}
	}
	if got := nativeByteChunkStrongPool.retainedBytes(); got != nativeJSONTxnByteChunkStrongMaxBytes {
		t.Fatalf("seeded retainedBytes=%d, want %d", got, nativeJSONTxnByteChunkStrongMaxBytes)
	}

	c64 := make([]byte, 64<<10)
	c72 := make([]byte, 72<<10) // 1.125x of 64 KiB (within 1.25x)
	if !nativeByteChunkStrongPool.put(c64) {
		t.Fatalf("64 KiB chunk starved by full 512 KiB pool")
	}
	if !nativeByteChunkStrongPool.put(c72) {
		t.Fatalf("72 KiB chunk rejected after 512 KiB eviction freed headroom")
	}
	if got := nativeByteChunkStrongPool.retainedBytes(); got > nativeJSONTxnByteChunkStrongMaxBytes {
		t.Fatalf("retainedBytes=%d exceeded 16 MiB cap after workload shift", got)
	}

	var chunks nativePooledByteChunks
	gotExact := chunks.alloc(true, 64<<10, nativeJSONTxnSmallDocSlabMaxCap)
	if &gotExact[0] != &c64[0] || len(gotExact) != 64<<10 || cap(gotExact) != 64<<10 {
		t.Fatalf("alloc(64 KiB) did not prefer exact 64 KiB chunk over 72 KiB chunk")
	}
	gotFit := chunks.alloc(true, 64<<10, nativeJSONTxnSmallDocSlabMaxCap)
	if &gotFit[0] != &c72[0] || len(gotFit) != 64<<10 || cap(gotFit) != 64<<10 {
		t.Fatalf("alloc(64 KiB) did not reuse 1.25x 72 KiB chunk with 3-index cap parity")
	}
	tail8 := chunks.alloc(true, 8<<10, nativeJSONTxnSmallDocSlabMaxCap)
	if &tail8[0] != &c72[64<<10] || len(tail8) != 8<<10 || cap(tail8) != 8<<10 {
		t.Fatalf("split tail from 72 KiB chunk did not carve [64 KiB:72 KiB]")
	}

	// 2. Upward workload shift: fill 16 MiB pool with 4096 x 4 KiB chunks, then
	//    put a 512 KiB chunk and verify O(1)-per-chunk eviction of 128 x 4 KiB chunks.
	w19DrainStrongPools()
	for i := 0; i < 4096; i++ {
		if !nativeByteChunkStrongPool.put(make([]byte, 4096)) {
			t.Fatalf("failed to seed 4 KiB chunk %d", i)
		}
	}
	if got := nativeByteChunkStrongPool.retainedBytes(); got != nativeJSONTxnByteChunkStrongMaxBytes {
		t.Fatalf("4 KiB seeded retainedBytes=%d, want %d", got, nativeJSONTxnByteChunkStrongMaxBytes)
	}
	big512 := make([]byte, 512<<10)
	if !nativeByteChunkStrongPool.put(big512) {
		t.Fatalf("512 KiB chunk failed to displace cold 4 KiB chunks")
	}
	if got := nativeByteChunkStrongPool.retainedBytes(); got != nativeJSONTxnByteChunkStrongMaxBytes {
		t.Fatalf("retainedBytes=%d after 4 KiB -> 512 KiB displacement, want %d", got, nativeJSONTxnByteChunkStrongMaxBytes)
	}
	got512 := nativeByteChunkStrongPool.get(512<<10, 512<<10)
	if got512 == nil || &got512[0] != &big512[0] {
		t.Fatalf("get(512 KiB) did not return displaced 512 KiB chunk")
	}

	// 3. Same-bucket incompatible workload shift: fill bucket 7 (256..512 KiB)
	//    with 32 x 512 KiB chunks (16 MiB). Another 512 KiB must be rejected
	//    without mutation, while 320 KiB chunks (same bucket 7, but 512 KiB >
	//    400 KiB 1.25x limit) must displace cold 512 KiB entries, survive GC,
	//    and be reused on get(320 KiB).
	w19DrainStrongPools()
	for i := 0; i < 32; i++ {
		if !nativeByteChunkStrongPool.put(make([]byte, 512<<10)) {
			t.Fatalf("failed to seed bucket-7 512 KiB chunk %d", i)
		}
	}
	if nativeByteChunkStrongPool.put(make([]byte, 512<<10)) {
		t.Fatalf("duplicate 512 KiB put unexpectedly displaced compatible 512 KiB entries")
	}
	if got := nativeByteChunkStrongPool.retainedBytes(); got != nativeJSONTxnByteChunkStrongMaxBytes {
		t.Fatalf("rejected 512 KiB put mutated retainedBytes=%d", got)
	}
	c320 := make([]byte, 320<<10)
	if !nativeByteChunkStrongPool.put(c320) {
		t.Fatalf("320 KiB chunk starved by incompatible 512 KiB entries in same bucket 7")
	}
	if got := nativeByteChunkStrongPool.retainedBytes(); got > nativeJSONTxnByteChunkStrongMaxBytes {
		t.Fatalf("retainedBytes=%d exceeded 16 MiB cap after same-bucket displacement", got)
	}
	for i := 0; i < 3; i++ {
		runtime.GC()
	}
	got320 := nativeByteChunkStrongPool.get(320<<10, 512<<10)
	if got320 == nil || &got320[0] != &c320[0] {
		t.Fatalf("get(320 KiB) did not return displaced 320 KiB chunk after GC")
	}
}

func TestW19_1_ConcurrentRaceStress(t *testing.T) {
	w19DrainStrongPools()
	defer w19DrainStrongPools()

	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "w19_race")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	const workers = 8
	const iters = 80
	depSizes := [...]int{64, 128, 256, 512, 1024}
	chunkSizes := [...]int{2048, 4096, 8192, 16384, 20480, 65536}

	stopGC := make(chan struct{})
	var gcWG sync.WaitGroup
	gcWG.Add(1)
	go func() {
		defer gcWG.Done()
		for {
			select {
			case <-stopGC:
				return
			default:
				runtime.GC()
				runtime.Gosched()
			}
		}
	}()

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			marker := byte(id + 1)
			depKey := []byte(fmt.Sprintf("w%d", id))
			for i := 0; i < iters; i++ {
				tx, err := mgr.nativeJSON.beginPooled("w19_race")
				if err != nil {
					errCh <- err
					return
				}
				dn := depSizes[(id+i)%len(depSizes)]
				tx.growDependencies(dn)
				for len(tx.dependencies) < dn {
					tx.dependencies = append(tx.dependencies, txnhistory.Dependency{Key: depKey})
				}

				cn1 := chunkSizes[(id+i)%len(chunkSizes)]
				cn2 := chunkSizes[(id+i+2)%len(chunkSizes)]
				c1 := tx.allocSmallDocChunk(cn1)
				c2 := tx.allocDepKeyChunk(cn2)
				c1[0], c1[len(c1)-1] = marker, marker
				c2[0], c2[len(c2)-1] = marker^0xFF, marker^0xFF

				if c1[0] != marker || c1[len(c1)-1] != marker ||
					c2[0] != (marker^0xFF) || c2[len(c2)-1] != (marker^0xFF) ||
					string(tx.dependencies[dn-1].Key) != string(depKey) {
					_ = tx.releasePooled()
					errCh <- fmt.Errorf("worker %d iter %d detected aliasing", id, i)
					return
				}
				if err := tx.releasePooled(); err != nil {
					errCh <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(stopGC)
	gcWG.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	if got := nativeJSONTxnDepsStrongPool.retainedBytes(); got < 0 || got > nativeJSONTxnDepsStrongMaxBytes {
		t.Fatalf("deps strong pool retainedBytes out of bounds: %d", got)
	}
	if got := nativeByteChunkStrongPool.retainedBytes(); got < 0 || got > nativeJSONTxnByteChunkStrongMaxBytes {
		t.Fatalf("byte chunk strong pool retainedBytes out of bounds: %d", got)
	}
}

func BenchmarkW19_ByteChunkStrongPool_PeriodicGC(b *testing.B) {
	w19DrainStrongPools()
	defer w19DrainStrongPools()

	_, mgr, _, closeAll := openNativeJSONPoolTestManager(b, "w19_bench_chunk")
	defer func() {
		if err := closeAll(); err != nil {
			b.Fatalf("closeAll: %v", err)
		}
	}()

	const docSz = 128 << 10
	const depSz = 64 << 10
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i > 0 && i%16 == 0 {
			runtime.GC()
		}
		tx, err := mgr.nativeJSON.beginPooled("w19_bench_chunk")
		if err != nil {
			b.Fatal(err)
		}
		d := tx.allocSmallDocChunk(docSz)
		k := tx.allocDepKeyChunk(depSz)
		d[0] = byte(i)
		k[0] = byte(i)
		if err := tx.releasePooled(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkW19_DepsStrongPool_PeriodicGC(b *testing.B) {
	w19DrainStrongPools()
	defer w19DrainStrongPools()

	_, mgr, _, closeAll := openNativeJSONPoolTestManager(b, "w19_bench_deps")
	defer func() {
		if err := closeAll(); err != nil {
			b.Fatalf("closeAll: %v", err)
		}
	}()

	const depCap = 4096
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i > 0 && i%16 == 0 {
			runtime.GC()
		}
		tx, err := mgr.nativeJSON.beginPooled("w19_bench_deps")
		if err != nil {
			b.Fatal(err)
		}
		tx.growDependencies(depCap)
		if err := tx.releasePooled(); err != nil {
			b.Fatal(err)
		}
	}
}
