package collections

import (
	"fmt"
	"runtime"
	"sync"
	"testing"
	"unsafe"
)

func TestW20_2_LargeChunkStrongPoolSurvivesGCAndZeroAllocs(t *testing.T) {
	nativeByteChunkStrongPool.drain()
	defer nativeByteChunkStrongPool.drain()

	if nativeJSONTxnByteChunkStrongMinCap != 4096 {
		t.Fatalf("nativeJSONTxnByteChunkStrongMinCap=%d, want 4096", nativeJSONTxnByteChunkStrongMinCap)
	}
	if nativeJSONTxnByteChunkStrongMaxCap != 2<<20 {
		t.Fatalf("nativeJSONTxnByteChunkStrongMaxCap=%d, want %d", nativeJSONTxnByteChunkStrongMaxCap, 2<<20)
	}
	if nativeJSONTxnByteChunkStrongMaxBytes != 16<<20 {
		t.Fatalf("nativeJSONTxnByteChunkStrongMaxBytes=%d, want %d", nativeJSONTxnByteChunkStrongMaxBytes, 16<<20)
	}
	if nativeByteChunkBucketCount != 10 {
		t.Fatalf("nativeByteChunkBucketCount=%d, want 10", nativeByteChunkBucketCount)
	}

	// Verify 10-bucket power-of-two classification across 4 KiB .. 2 MiB.
	classCases := []struct {
		size int
		want int
	}{
		{4 << 10, 0},
		{(4 << 10) + 1, 1},
		{8 << 10, 1},
		{16 << 10, 2},
		{32 << 10, 3},
		{64 << 10, 4},
		{128 << 10, 5},
		{256 << 10, 6},
		{512 << 10, 7},
		{(512 << 10) + 1, 8},
		{1 << 20, 8},
		{(1 << 20) + 1, 9},
		{2 << 20, 9},
	}
	for _, tc := range classCases {
		if got := nativeByteChunkClass(tc.size); got != tc.want {
			t.Fatalf("nativeByteChunkClass(%d)=%d, want %d", tc.size, got, tc.want)
		}
	}

	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "w20_large_gc")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	// 1. Allocate >512 KiB .. 2 MiB chunks via smallDocChunks & depKeyChunks,
	//    releasePooled, force GC, and prove exact backing reuse with zero retention on *tx.
	const docSz = 768 << 10
	const depSz1 = 1536 << 10
	const depSz2 = 2 << 20

	tx, err := mgr.nativeJSON.beginPooled("w20_large_gc")
	if err != nil {
		t.Fatalf("beginPooled: %v", err)
	}
	tx.smallDocChunks = nativePooledByteChunks{}
	tx.depKeyChunks = nativePooledByteChunks{}

	docCh := tx.allocSmallDocChunk(docSz)
	depCh1 := tx.allocDepKeyChunk(depSz1)
	depCh2 := tx.allocDepKeyChunk(depSz2)
	if len(docCh) != docSz || cap(docCh) != docSz {
		_ = tx.releasePooled()
		t.Fatalf("docCh shape=(%d,%d), want (%d,%d)", len(docCh), cap(docCh), docSz, docSz)
	}
	if len(depCh1) != depSz1 || cap(depCh1) != depSz1 || len(depCh2) != depSz2 || cap(depCh2) != depSz2 {
		_ = tx.releasePooled()
		t.Fatalf("depCh shapes=(%d,%d),(%d,%d), want (%d,%d),(%d,%d)",
			len(depCh1), cap(depCh1), len(depCh2), cap(depCh2), depSz1, depSz1, depSz2, depSz2)
	}
	// Large chunks must NOT inflate c.chunks or c.totalBytes.
	if tx.smallDocChunks.totalBytes != 0 || len(tx.smallDocChunks.chunks) != 0 || len(tx.smallDocChunks.largeChunks) != 1 {
		_ = tx.releasePooled()
		t.Fatalf("smallDocChunks state=(bytes=%d chunks=%d large=%d), want (0,0,1)",
			tx.smallDocChunks.totalBytes, len(tx.smallDocChunks.chunks), len(tx.smallDocChunks.largeChunks))
	}
	if tx.depKeyChunks.totalBytes != 0 || len(tx.depKeyChunks.chunks) != 0 || len(tx.depKeyChunks.largeChunks) != 2 {
		_ = tx.releasePooled()
		t.Fatalf("depKeyChunks state=(bytes=%d chunks=%d large=%d), want (0,0,2)",
			tx.depKeyChunks.totalBytes, len(tx.depKeyChunks.chunks), len(tx.depKeyChunks.largeChunks))
	}

	docPtr := &docCh[0]
	depPtr1 := &depCh1[0]
	depPtr2 := &depCh2[0]

	if err := tx.releasePooled(); err != nil {
		t.Fatalf("releasePooled: %v", err)
	}
	// Zero retention on *tx after releasePooled (including backing slots of largeChunks).
	if tx.smallDocChunks.totalBytes != 0 || len(tx.smallDocChunks.chunks) != 0 || len(tx.smallDocChunks.largeChunks) != 0 {
		t.Fatalf("releasePooled left smallDocChunks on *tx: bytes=%d chunks=%d large=%d",
			tx.smallDocChunks.totalBytes, len(tx.smallDocChunks.chunks), len(tx.smallDocChunks.largeChunks))
	}
	if tx.depKeyChunks.totalBytes != 0 || len(tx.depKeyChunks.chunks) != 0 || len(tx.depKeyChunks.largeChunks) != 0 {
		t.Fatalf("releasePooled left depKeyChunks on *tx: bytes=%d chunks=%d large=%d",
			tx.depKeyChunks.totalBytes, len(tx.depKeyChunks.chunks), len(tx.depKeyChunks.largeChunks))
	}
	for i, slot := range tx.smallDocChunks.largeChunks[:cap(tx.smallDocChunks.largeChunks)] {
		if slot != nil {
			t.Fatalf("smallDocChunks.largeChunks backing slot %d not cleared", i)
		}
	}
	for i, slot := range tx.depKeyChunks.largeChunks[:cap(tx.depKeyChunks.largeChunks)] {
		if slot != nil {
			t.Fatalf("depKeyChunks.largeChunks backing slot %d not cleared", i)
		}
	}

	wantBytes := int64(docSz + depSz1 + depSz2)
	for i := 0; i < 5; i++ {
		runtime.GC()
	}
	if got := nativeByteChunkStrongPool.retainedBytes(); got != wantBytes {
		t.Fatalf("strong pool retainedBytes=%d after GC, want %d", got, wantBytes)
	}

	// Re-acquire on a fresh NativeJSONTxn struct (independent of sync.Pool).
	fresh := NativeJSONTxn{pooled: true}
	docCh2 := fresh.allocSmallDocChunk(docSz)
	depCh1B := fresh.allocDepKeyChunk(depSz1)
	depCh2B := fresh.allocDepKeyChunk(depSz2)
	if &docCh2[0] != docPtr || &depCh1B[0] != depPtr1 || &depCh2B[0] != depPtr2 {
		t.Fatalf("large chunks did not survive GC with exact backing pointers: doc=%v dep1=%v dep2=%v",
			&docCh2[0] == docPtr, &depCh1B[0] == depPtr1, &depCh2B[0] == depPtr2)
	}
	if len(docCh2) != docSz || cap(docCh2) != docSz ||
		len(depCh1B) != depSz1 || cap(depCh1B) != depSz1 ||
		len(depCh2B) != depSz2 || cap(depCh2B) != depSz2 {
		t.Fatalf("reused large chunks lost 3-index cap parity")
	}
	if got := nativeByteChunkStrongPool.retainedBytes(); got != 0 {
		t.Fatalf("strong pool retainedBytes=%d after popping all three, want 0", got)
	}
	fresh.clearAndPromoteSmallDocSlabLocked()
	fresh.clearAndPromoteDepKeyChunkSlabLocked()
	if got := nativeByteChunkStrongPool.retainedBytes(); got != wantBytes {
		t.Fatalf("reset(true) did not return largeChunks to strong pool: got=%d want=%d", got, wantBytes)
	}

	// 2. 1.25x best-fit for > maxTotalBytes preserves 3-index cap parity and returns
	//    full backing capacity to strong pool on reset(true).
	nativeByteChunkStrongPool.drain()
	fit1280 := make([]byte, 1280<<10) // exact 1.25x of 1 MiB
	if !nativeByteChunkStrongPool.put(fit1280) {
		t.Fatalf("failed to seed 1280 KiB chunk")
	}
	var cFit nativePooledByteChunks
	got1M := cFit.alloc(true, 1<<20, nativeJSONTxnDepKeyChunkSlabMaxCap)
	if &got1M[0] != &fit1280[0] || len(got1M) != 1<<20 || cap(got1M) != 1<<20 {
		t.Fatalf("1.25x large best-fit failed: samePtr=%v len=%d cap=%d",
			&got1M[0] == &fit1280[0], len(got1M), cap(got1M))
	}
	cFit.reset(true)
	if got := nativeByteChunkStrongPool.retainedBytes(); got != 1280<<10 {
		t.Fatalf("reset(true) did not preserve full 1280 KiB cap on return: got=%d", got)
	}

	// Strictly > 1.25x must NOT be popped.
	nativeByteChunkStrongPool.drain()
	over1281 := make([]byte, (1280<<10)+1)
	if !nativeByteChunkStrongPool.put(over1281) {
		t.Fatalf("failed to seed over1281")
	}
	var cOver nativePooledByteChunks
	miss1M := cOver.alloc(true, 1<<20, nativeJSONTxnDepKeyChunkSlabMaxCap)
	if &miss1M[0] == &over1281[0] {
		t.Fatalf("alloc(1 MiB) popped >1.25x chunk (cap=%d)", cap(over1281))
	}

	// 3. > 2 MiB bypasses largeChunks and strong pool cleanly; pooled==false never touches strong pool.
	nativeByteChunkStrongPool.drain()
	var cHuge nativePooledByteChunks
	huge := cHuge.alloc(true, (2<<20)+1, nativeJSONTxnDepKeyChunkSlabMaxCap)
	if len(huge) != (2<<20)+1 || len(cHuge.largeChunks) != 0 || len(cHuge.chunks) != 0 {
		t.Fatalf(">2 MiB chunk unexpectedly retained: len=%d large=%d chunks=%d",
			len(huge), len(cHuge.largeChunks), len(cHuge.chunks))
	}
	cHuge.reset(true)
	if got := nativeByteChunkStrongPool.retainedBytes(); got != 0 {
		t.Fatalf(">2 MiB chunk entered strong pool: retainedBytes=%d", got)
	}

	if !nativeByteChunkStrongPool.put(make([]byte, 1<<20)) {
		t.Fatalf("failed to seed 1 MiB chunk")
	}
	unpooled := cHuge.alloc(false, 1<<20, nativeJSONTxnDepKeyChunkSlabMaxCap)
	if len(unpooled) != 1<<20 || nativeByteChunkStrongPool.retainedBytes() != 1<<20 {
		t.Fatalf("unpooled large alloc touched strong pool")
	}

	// 4. Steady-state 1 MiB round-trip allocates 0 allocs/op.
	var cBench nativePooledByteChunks
	// Pre-warm largeChunks slice header once so AllocsPerRun checks steady-state reuse.
	_ = cBench.alloc(true, 1<<20, nativeJSONTxnDepKeyChunkSlabMaxCap)
	cBench.reset(true)
	allocs := testing.AllocsPerRun(50, func() {
		ch := cBench.alloc(true, 1<<20, nativeJSONTxnDepKeyChunkSlabMaxCap)
		ch[0] = 1
		cBench.reset(true)
	})
	if allocs != 0 {
		t.Fatalf("1 MiB large chunk round-trip allocated %.2f allocs/op, want 0", allocs)
	}
}

func TestW20_2_OverflowChunkStrongPoolReuseAndOrdering(t *testing.T) {
	nativeByteChunkStrongPool.drain()
	defer nativeByteChunkStrongPool.drain()

	// 1. Overflow path: c.totalBytes + n > maxTotalBytes while 4 KiB <= n <= maxTotalBytes.
	var c nativePooledByteChunks
	const maxTotal = nativeJSONTxnDepKeyChunkSlabMaxCap // 512 KiB
	base := c.alloc(true, maxTotal, maxTotal)
	ov1 := c.alloc(true, 256<<10, maxTotal)
	ov2 := c.alloc(true, 192<<10, maxTotal)
	tinyOv := c.alloc(true, 2048, maxTotal) // < 4 KiB overflow must NOT enter c.chunks or largeChunks

	if len(base) != maxTotal || cap(base) != maxTotal ||
		len(ov1) != 256<<10 || cap(ov1) != 256<<10 ||
		len(ov2) != 192<<10 || cap(ov2) != 192<<10 ||
		len(tinyOv) != 2048 || cap(tinyOv) != 2048 {
		t.Fatalf("unexpected overflow chunk shapes")
	}
	if c.totalBytes != maxTotal || len(c.chunks) != 1 {
		t.Fatalf("overflow mutated c.chunks/totalBytes: totalBytes=%d chunks=%d", c.totalBytes, len(c.chunks))
	}
	if len(c.largeChunks) != 2 {
		t.Fatalf("expected 2 overflow largeChunks (excluding <4 KiB), got %d", len(c.largeChunks))
	}
	// Verify distinct non-overlapping storage across base, ov1, ov2.
	ptrs := [][2]uintptr{
		{uintptr(unsafe.Pointer(&base[0])), uintptr(unsafe.Pointer(&base[0])) + uintptr(len(base))},
		{uintptr(unsafe.Pointer(&ov1[0])), uintptr(unsafe.Pointer(&ov1[0])) + uintptr(len(ov1))},
		{uintptr(unsafe.Pointer(&ov2[0])), uintptr(unsafe.Pointer(&ov2[0])) + uintptr(len(ov2))},
	}
	for i := 0; i < len(ptrs); i++ {
		for j := i + 1; j < len(ptrs); j++ {
			if ptrs[i][0] < ptrs[j][1] && ptrs[j][0] < ptrs[i][1] {
				t.Fatalf("overflow chunks %d and %d overlap", i, j)
			}
		}
	}
	ov1Ptr := &ov1[0]
	ov2Ptr := &ov2[0]

	// Simulates releaseStageBuffersBeforeDurableWait / closeLocked calling reset(true).
	c.reset(true)
	if len(c.largeChunks) != 0 {
		t.Fatalf("reset(true) did not clear largeChunks: len=%d", len(c.largeChunks))
	}
	if got := nativeByteChunkStrongPool.retainedBytes(); got != int64((256<<10)+(192<<10)) {
		t.Fatalf("reset(true) did not return overflow chunks to strong pool: got=%d want=%d",
			got, (256<<10)+(192<<10))
	}

	// Force GC and verify overflow chunks are reused on the next transaction.
	for i := 0; i < 4; i++ {
		runtime.GC()
	}
	_ = c.alloc(true, maxTotal, maxTotal)
	ov1B := c.alloc(true, 256<<10, maxTotal)
	ov2B := c.alloc(true, 192<<10, maxTotal)
	if &ov1B[0] != ov1Ptr || &ov2B[0] != ov2Ptr {
		t.Fatalf("overflow chunks did not reuse exact backing pointers across reset(true) + GC: ov1=%v ov2=%v",
			&ov1B[0] == ov1Ptr, &ov2B[0] == ov2Ptr)
	}

	// 2. reset(false) drops everything without touching strong pool.
	c.reset(false)
	if len(c.chunks) != 0 || len(c.largeChunks) != 0 || c.totalBytes != 0 {
		t.Fatalf("reset(false) left state: chunks=%d large=%d bytes=%d", len(c.chunks), len(c.largeChunks), c.totalBytes)
	}
	if got := nativeByteChunkStrongPool.retainedBytes(); got != 0 {
		t.Fatalf("reset(false) unexpectedly populated strong pool: retainedBytes=%d", got)
	}

	// 3. Direct releaseToStrongPool when len(c.chunks) == 0 && len(c.largeChunks) > 0.
	localPool := nativeByteChunkFreelist{
		minCap:   nativeJSONTxnByteChunkStrongMinCap,
		maxCap:   nativeJSONTxnByteChunkStrongMaxCap,
		maxBytes: 4 << 20,
	}
	var cDirect nativePooledByteChunks
	lg := cDirect.alloc(true, 1<<20, maxTotal)
	if len(cDirect.chunks) != 0 || len(cDirect.largeChunks) != 1 {
		t.Fatalf("expected chunks=0 largeChunks=1, got (%d,%d)", len(cDirect.chunks), len(cDirect.largeChunks))
	}
	cDirect.releaseToStrongPool(&localPool)
	if len(cDirect.largeChunks) != 0 {
		t.Fatalf("direct releaseToStrongPool did not drain largeChunks: len=%d", len(cDirect.largeChunks))
	}
	if got := localPool.retainedBytes(); got != 1<<20 {
		t.Fatalf("direct releaseToStrongPool localPool retainedBytes=%d, want %d", got, 1<<20)
	}
	reusedLg := localPool.get(1<<20, 2<<20)
	if reusedLg == nil || &reusedLg[0] != &lg[0] {
		t.Fatalf("localPool did not return exact large chunk drained by releaseToStrongPool")
	}

	// 4. Per-tx caps: > maxTotalBytes capped at 8, overflow capped at 32.
	nativeByteChunkStrongPool.drain()
	var cLargeCap nativePooledByteChunks
	for i := 0; i < nativePooledByteChunksMaxLargeCount+4; i++ {
		_ = cLargeCap.alloc(true, 600<<10, maxTotal)
	}
	if len(cLargeCap.largeChunks) != nativePooledByteChunksMaxLargeCount {
		t.Fatalf("largeChunks cap for >maxTotalBytes=%d, want %d",
			len(cLargeCap.largeChunks), nativePooledByteChunksMaxLargeCount)
	}
	cLargeCap.reset(false)

	var cOvfCap nativePooledByteChunks
	_ = cOvfCap.alloc(true, maxTotal, maxTotal)
	for i := 0; i < nativePooledByteChunksMaxOverflow+6; i++ {
		_ = cOvfCap.alloc(true, 8<<10, maxTotal)
	}
	if len(cOvfCap.largeChunks) != nativePooledByteChunksMaxOverflow {
		t.Fatalf("largeChunks cap for overflow=%d, want %d",
			len(cOvfCap.largeChunks), nativePooledByteChunksMaxOverflow)
	}
	cOvfCap.reset(false)

	// 5. Full strong pool with compatible chunks must STILL detach largeChunks (never retain on *tx).
	nativeByteChunkStrongPool.drain()
	for i := 0; i < 8; i++ {
		if !nativeByteChunkStrongPool.put(make([]byte, 2<<20)) {
			t.Fatalf("failed to seed 2 MiB chunk %d", i)
		}
	}
	var cFull nativePooledByteChunks
	_ = cFull.alloc(true, 2<<20, maxTotal) // pops one 2 MiB chunk
	// Refill the slot so the 16 MiB pool is completely full of compatible 2 MiB chunks.
	if !nativeByteChunkStrongPool.put(make([]byte, 2<<20)) {
		t.Fatalf("failed to refill 2 MiB slot")
	}
	cFull.reset(true)
	if len(cFull.largeChunks) != 0 {
		t.Fatalf("reset(true) retained rejected largeChunk when strong pool was full")
	}
	if got := nativeByteChunkStrongPool.retainedBytes(); got != nativeJSONTxnByteChunkStrongMaxBytes {
		t.Fatalf("full strong pool retainedBytes=%d, want %d", got, nativeJSONTxnByteChunkStrongMaxBytes)
	}
}

func TestW20_2_TenBucketStrict16MiBCapAndWorkloadShift(t *testing.T) {
	nativeByteChunkStrongPool.drain()
	defer nativeByteChunkStrongPool.drain()

	// 1. Fill 16 MiB with 8 x 2 MiB chunks (bucket 9); 9th 2 MiB chunk must be rejected.
	for i := 0; i < 8; i++ {
		if !nativeByteChunkStrongPool.put(make([]byte, 2<<20)) {
			t.Fatalf("failed to seed 2 MiB chunk %d", i)
		}
	}
	if got := nativeByteChunkStrongPool.retainedBytes(); got != nativeJSONTxnByteChunkStrongMaxBytes {
		t.Fatalf("retainedBytes=%d, want %d", got, nativeJSONTxnByteChunkStrongMaxBytes)
	}
	if nativeByteChunkStrongPool.put(make([]byte, 2<<20)) {
		t.Fatalf("9th 2 MiB chunk unexpectedly exceeded 16 MiB cap or displaced compatible bucket-9 entries")
	}
	if got := nativeByteChunkStrongPool.retainedBytes(); got != nativeJSONTxnByteChunkStrongMaxBytes {
		t.Fatalf("rejected 2 MiB put mutated retainedBytes=%d", got)
	}

	// 2. Downward workload shift from bucket 9 (2 MiB) -> bucket 8 (1 MiB) and bucket 4 (64 KiB).
	c1M := make([]byte, 1<<20)
	c64K := make([]byte, 64<<10)
	if !nativeByteChunkStrongPool.put(c1M) {
		t.Fatalf("1 MiB chunk starved by full 2 MiB bucket 9")
	}
	if !nativeByteChunkStrongPool.put(c64K) {
		t.Fatalf("64 KiB chunk starved after bucket-9 eviction")
	}
	if got := nativeByteChunkStrongPool.retainedBytes(); got > nativeJSONTxnByteChunkStrongMaxBytes {
		t.Fatalf("retainedBytes=%d exceeded 16 MiB cap after downward shift", got)
	}
	for i := 0; i < 3; i++ {
		runtime.GC()
	}
	if g := nativeByteChunkStrongPool.get(1<<20, 2<<20); g == nil || &g[0] != &c1M[0] {
		t.Fatalf("get(1 MiB) did not return displaced 1 MiB chunk")
	}
	if g := nativeByteChunkStrongPool.get(64<<10, 512<<10); g == nil || &g[0] != &c64K[0] {
		t.Fatalf("get(64 KiB) did not return displaced 64 KiB chunk")
	}

	// 3. Upward workload shift: 4096 x 4 KiB (bucket 0, 16 MiB) -> 2 MiB (bucket 9).
	nativeByteChunkStrongPool.drain()
	for i := 0; i < 4096; i++ {
		if !nativeByteChunkStrongPool.put(make([]byte, 4096)) {
			t.Fatalf("failed to seed 4 KiB chunk %d", i)
		}
	}
	big2M := make([]byte, 2<<20)
	if !nativeByteChunkStrongPool.put(big2M) {
		t.Fatalf("2 MiB chunk failed to displace cold 4 KiB chunks")
	}
	if got := nativeByteChunkStrongPool.retainedBytes(); got != nativeJSONTxnByteChunkStrongMaxBytes {
		t.Fatalf("retainedBytes=%d after 4 KiB -> 2 MiB shift, want %d", got, nativeJSONTxnByteChunkStrongMaxBytes)
	}
	if g := nativeByteChunkStrongPool.get(2<<20, 2<<20); g == nil || &g[0] != &big2M[0] {
		t.Fatalf("get(2 MiB) did not return displaced 2 MiB chunk")
	}

	// 4. Same-bucket incompatible workload shift in bucket 9 ((1 MiB, 2 MiB]):
	//    fill with 8 x 2 MiB, then put 1280 KiB (1.25x upper = 1600 KiB < 2 MiB).
	nativeByteChunkStrongPool.drain()
	for i := 0; i < 8; i++ {
		if !nativeByteChunkStrongPool.put(make([]byte, 2<<20)) {
			t.Fatalf("failed to seed bucket-9 2 MiB chunk %d", i)
		}
	}
	c1280 := make([]byte, 1280<<10)
	if !nativeByteChunkStrongPool.put(c1280) {
		t.Fatalf("1280 KiB chunk starved by incompatible 2 MiB entries in bucket 9")
	}
	if got := nativeByteChunkStrongPool.retainedBytes(); got > nativeJSONTxnByteChunkStrongMaxBytes {
		t.Fatalf("retainedBytes=%d exceeded 16 MiB cap after same-bucket-9 shift", got)
	}
	for i := 0; i < 3; i++ {
		runtime.GC()
	}
	if g := nativeByteChunkStrongPool.get(1280<<10, 2<<20); g == nil || &g[0] != &c1280[0] {
		t.Fatalf("get(1280 KiB) did not return displaced 1280 KiB chunk after GC")
	}
}

func TestW20_2_ConcurrentLargeAndOverflowRaceStress(t *testing.T) {
	nativeByteChunkStrongPool.drain()
	defer nativeByteChunkStrongPool.drain()

	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "w20_race")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	const workers = 8
	const iters = 60
	largeSizes := [...]int{
		64 << 10,
		256 << 10,
		600 << 10,
		768 << 10,
		1 << 20,
		1536 << 10,
		2 << 20,
		(2 << 20) + 1024, // > 2 MiB bypass
	}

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
			for i := 0; i < iters; i++ {
				tx, err := mgr.nativeJSON.beginPooled("w20_race")
				if err != nil {
					errCh <- err
					return
				}
				szA := largeSizes[(id+i)%len(largeSizes)]
				szB := largeSizes[(id+i+3)%len(largeSizes)]

				a := tx.allocSmallDocChunk(szA)
				b := tx.allocDepKeyChunk(szB)
				// Also trigger overflow past 512 KiB in depKeyChunks on every other iter.
				var ov1, ov2 []byte
				if i%2 == 0 {
					ov1 = tx.allocDepKeyChunk(384 << 10)
					ov2 = tx.allocDepKeyChunk(256 << 10)
					ov1[0], ov1[len(ov1)-1] = marker^0x33, marker^0x33
					ov2[0], ov2[len(ov2)-1] = marker^0xCC, marker^0xCC
				}

				a[0], a[len(a)-1] = marker, marker
				b[0], b[len(b)-1] = marker^0xFF, marker^0xFF

				if a[0] != marker || a[len(a)-1] != marker ||
					b[0] != (marker^0xFF) || b[len(b)-1] != (marker^0xFF) ||
					(ov1 != nil && (ov1[0] != (marker^0x33) || ov1[len(ov1)-1] != (marker^0x33))) ||
					(ov2 != nil && (ov2[0] != (marker^0xCC) || ov2[len(ov2)-1] != (marker^0xCC))) {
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

	if got := nativeByteChunkStrongPool.retainedBytes(); got < 0 || got > nativeJSONTxnByteChunkStrongMaxBytes {
		t.Fatalf("byte chunk strong pool retainedBytes out of bounds: %d", got)
	}
}

func BenchmarkW20_2_LargeChunkStrongPool_PeriodicGC(b *testing.B) {
	nativeByteChunkStrongPool.drain()
	defer nativeByteChunkStrongPool.drain()

	_, mgr, _, closeAll := openNativeJSONPoolTestManager(b, "w20_bench_large")
	defer func() {
		if err := closeAll(); err != nil {
			b.Fatalf("closeAll: %v", err)
		}
	}()

	const largeDepSz = 1 << 20
	const largeDocSz = 768 << 10
	const ovfBaseSz = 384 << 10
	const ovfExtraSz = 256 << 10

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i > 0 && i%16 == 0 {
			runtime.GC()
		}
		tx, err := mgr.nativeJSON.beginPooled("w20_bench_large")
		if err != nil {
			b.Fatal(err)
		}
		d1 := tx.allocDepKeyChunk(largeDepSz)
		s1 := tx.allocSmallDocChunk(largeDocSz)
		b1 := tx.allocDepKeyChunk(ovfBaseSz)
		o1 := tx.allocDepKeyChunk(ovfExtraSz)
		d1[0] = byte(i)
		s1[0] = byte(i)
		b1[0] = byte(i)
		o1[0] = byte(i)
		if err := tx.releasePooled(); err != nil {
			b.Fatal(err)
		}
	}
}
