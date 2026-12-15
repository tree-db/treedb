package valuelog

import (
	"bytes"
	"errors"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev/engine/page"
)

func groupedCacheOffsets(lengths ...int) [MaxFrameK + 1]uint32 {
	var offsets [MaxFrameK + 1]uint32
	var off uint32
	for i, n := range lengths {
		offsets[i] = off
		off += uint32(n)
	}
	offsets[len(lengths)] = off
	return offsets
}

func groupedCacheRaw(parts ...[]byte) []byte {
	total := 0
	for _, p := range parts {
		total += len(p)
	}
	raw := make([]byte, 0, total)
	for _, p := range parts {
		raw = append(raw, p...)
	}
	return raw
}

func newTestGroupedCacheFile(entries int, maxRaw int, maxBytes int64) *File {
	f := &File{
		groupedFrameCacheEntries:  entries,
		groupedFrameCacheMaxRaw:   maxRaw,
		groupedFrameCacheMaxBytes: maxBytes,
	}
	f.resetGroupedFrameCacheLocked()
	return f
}

func TestGroupedFrameCache_StateIsolationAndSubValues(t *testing.T) {
	f := newTestGroupedCacheFile(4, 1024, 0)
	raw := groupedCacheRaw([]byte("aa"), []byte("bbb"), []byte("cccc"))
	offsets := groupedCacheOffsets(2, 3, 4)
	if !f.groupedFrameCacheStore(100, false, 3, offsets, raw, false) {
		t.Fatalf("store grouped frame")
	}

	for i, want := range [][]byte{[]byte("aa"), []byte("bbb"), []byte("cccc")} {
		got, _, err, hit := f.groupedFrameCacheReadTo(100, false, 3, &offsets, uint32(len(raw)), i, nil)
		if err != nil {
			t.Fatalf("read sub-value %d: %v", i, err)
		}
		if !hit || !bytes.Equal(got, want) {
			t.Fatalf("sub-value %d hit=%v got=%q want=%q", i, hit, got, want)
		}
	}

	kChangedOffsets := groupedCacheOffsets(2, 7)
	if _, _, err, hit := f.groupedFrameCacheReadTo(100, false, 2, &kChangedOffsets, kChangedOffsets[2], 0, nil); err != nil || hit {
		t.Fatalf("cache hit crossed K identity: hit=%v err=%v", hit, err)
	}
	if _, _, _, hit := f.groupedFrameCacheReadTo(100, true, 3, &offsets, uint32(len(raw)), 0, nil); hit {
		t.Fatalf("cache hit crossed verifyCRC identity")
	}
	if _, _, _, hit := f.groupedFrameCacheReadTo(101, false, 3, &offsets, uint32(len(raw)), 0, nil); hit {
		t.Fatalf("cache hit crossed start identity")
	}
	changedOffsets := groupedCacheOffsets(1, 4, 4)
	if _, _, err, hit := f.groupedFrameCacheReadTo(100, false, 3, &changedOffsets, changedOffsets[3], 0, nil); err != nil || hit {
		t.Fatalf("cache hit crossed offset-table identity: hit=%v err=%v", hit, err)
	}
	changedRawLenOffsets := groupedCacheOffsets(2, 3, 5)
	if _, _, err, hit := f.groupedFrameCacheReadTo(100, false, 3, &changedRawLenOffsets, changedRawLenOffsets[3], 0, nil); err != nil || hit {
		t.Fatalf("cache hit crossed raw-length identity: hit=%v err=%v", hit, err)
	}
	misses := f.groupedFrameCacheDetailedStats().Misses
	invalidOffsets := offsets
	invalidOffsets[2] = invalidOffsets[1] - 1
	if _, _, err, hit := f.groupedFrameCacheReadTo(100, false, 3, &invalidOffsets, offsets[3], 0, nil); !hit || !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected invalid current offset state to fail closed, hit=%v err=%v", hit, err)
	}
	if got := f.groupedFrameCacheDetailedStats().Misses; got != misses {
		t.Fatalf("corrupt miss incremented misses: got=%d want=%d", got, misses)
	}
}

func TestGroupedFrameCache_ZeroStartPublishesFingerprintAndHits(t *testing.T) {
	f := newTestGroupedCacheFile(1, 1024, 0)
	raw := []byte("zero")
	offsets := groupedCacheOffsets(len(raw))
	if groupedFrameCacheHash(0, false) != 0 {
		t.Fatalf("zero-start hash changed")
	}
	if !f.groupedFrameCacheStore(0, false, 1, offsets, raw, false) {
		t.Fatalf("store zero-start frame")
	}

	cache := f.groupedFrameCache.Load()
	slot := &cache.shardFor(0, false).slots[0]
	wantFP := groupedFrameCacheHash(0, false) | 1
	if fp := slot.fp.Load(); fp == 0 || fp != wantFP {
		t.Fatalf("zero-start fingerprint=%d want=%d", fp, wantFP)
	}
	got, _, err, hit := f.groupedFrameCacheReadTo(0, false, 1, &offsets, uint32(len(raw)), 0, nil)
	if err != nil || !hit || !bytes.Equal(got, raw) {
		t.Fatalf("zero-start read: hit=%v err=%v got=%q", hit, err, got)
	}
}

func TestGroupedFrameCache_CorruptNonHitPathsFailClosed(t *testing.T) {
	origin := groupedCacheOffsets(4)
	origin[0] = 1
	order := groupedCacheOffsets(2, 2)
	order[2] = 1
	terminal := groupedCacheOffsets(4)

	capZero := newGroupedFrameCache(nil, 1, 1024, 0, nil)
	capZero.shards[0].cap = 0
	unallocated := newGroupedFrameCache(nil, 1, 1024, 0, nil)
	miss := newGroupedFrameCache(nil, 1, 1024, 0, nil)
	valid := groupedCacheOffsets(4)
	if !miss.store(1, false, 1, valid, []byte("data"), false) {
		t.Fatalf("store miss-path frame")
	}

	tests := []struct {
		name    string
		cache   *groupedFrameCache
		k       int
		offsets [MaxFrameK + 1]uint32
		rawLen  uint32
	}{
		{name: "zero-capacity shard", cache: capZero, offsets: origin, k: 1, rawLen: origin[1]},
		{name: "unallocated shard", cache: unallocated, offsets: terminal, k: 1, rawLen: terminal[1] + 1},
		{name: "populated miss", cache: miss, offsets: order, k: 2, rawLen: order[2]},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			misses := tt.cache.misses.Load()
			_, _, err, hit := tt.cache.readTo(2, false, tt.k, &tt.offsets, tt.rawLen, 0, nil, nil)
			if !hit || !errors.Is(err, ErrCorrupt) {
				t.Fatalf("corrupt non-hit read did not fail closed: hit=%v err=%v", hit, err)
			}
			if tt.cache.misses.Load() != misses {
				t.Fatalf("corrupt non-hit read incremented misses")
			}
		})
	}
}

func TestGroupedFrameCache_BudgetEvictionReleaseStats(t *testing.T) {
	f := newTestGroupedCacheFile(2, 1024, 96)
	offsets := groupedCacheOffsets(64)
	raw1 := bytes.Repeat([]byte{'a'}, 64)
	raw2 := bytes.Repeat([]byte{'b'}, 64)
	firstStart := int64(1)
	secondStart := int64(2)
	cache := f.ensureGroupedFrameCache()
	for cache.shardFor(secondStart, false) != cache.shardFor(firstStart, false) {
		secondStart++
	}
	if !f.groupedFrameCacheStore(firstStart, false, 1, offsets, raw1, true) {
		t.Fatalf("store first frame")
	}
	if !f.groupedFrameCacheStore(secondStart, false, 1, offsets, raw2, true) {
		t.Fatalf("store second frame")
	}
	stats := f.groupedFrameCacheDetailedStats()
	if stats.Entries != 1 {
		t.Fatalf("expected budget eviction to leave one entry, got %d", stats.Entries)
	}
	if stats.RetainedBytes > 96 || stats.RetainedBytes != 64 {
		t.Fatalf("retained bytes=%d want=64 within budget", stats.RetainedBytes)
	}
	if stats.Evictions == 0 {
		t.Fatalf("expected eviction stat")
	}
	if stats.Releases == 0 {
		t.Fatalf("expected pooled release stat")
	}
}

func TestGroupedFrameCache_SkipsOversizeAndBudget(t *testing.T) {
	f := newTestGroupedCacheFile(4, 8, 0)
	offsets := groupedCacheOffsets(16)
	if f.groupedFrameCacheStore(1, false, 1, offsets, bytes.Repeat([]byte{'x'}, 16), false) {
		t.Fatalf("oversize frame was admitted")
	}
	stats := f.groupedFrameCacheDetailedStats()
	if stats.SkippedOversize == 0 || stats.Entries != 0 {
		t.Fatalf("expected oversize skip without entry: %+v", stats)
	}

	f = newTestGroupedCacheFile(4, 1024, 8)
	if f.groupedFrameCacheStore(1, false, 1, offsets, bytes.Repeat([]byte{'x'}, 16), false) {
		t.Fatalf("over-budget frame was admitted")
	}
	stats = f.groupedFrameCacheDetailedStats()
	if stats.SkippedBudget == 0 || stats.Entries != 0 {
		t.Fatalf("expected budget skip without entry: %+v", stats)
	}
}

func TestGroupedFrameCache_DoesNotAdmitAfterClose(t *testing.T) {
	f := newTestGroupedCacheFile(2, 1024, 0)
	f.closed.Store(true)
	offsets := groupedCacheOffsets(16)
	if f.groupedFrameCacheStore(1, false, 1, offsets, bytes.Repeat([]byte{'x'}, 16), true) {
		t.Fatalf("closed file admitted grouped-frame cache entry")
	}
	stats := f.groupedFrameCacheDetailedStats()
	if stats.Entries != 0 || stats.RetainedBytes != 0 {
		t.Fatalf("closed file retained cache state: %+v", stats)
	}
	if cache := f.ensureGroupedFrameCache(); cache != nil {
		t.Fatalf("closed file recreated grouped-frame cache")
	}
}

func TestGroupedFrameCache_InvalidCachedStateFailsClosed(t *testing.T) {
	f := newTestGroupedCacheFile(2, 1024, 0)
	raw := groupedCacheRaw([]byte("good"), []byte("value"))
	offsets := groupedCacheOffsets(4, 5)
	if !f.groupedFrameCacheStore(10, false, 2, offsets, raw, false) {
		t.Fatalf("store grouped frame")
	}

	cache := f.groupedFrameCache.Load()
	shard := cache.shardFor(10, false)
	shard.mu.Lock()
	var slot *groupedFrameCacheSlot
	for i := range shard.slots {
		if shard.slots[i].valid {
			slot = &shard.slots[i]
			break
		}
	}
	if slot == nil {
		shard.mu.Unlock()
		t.Fatalf("expected one entry")
	}
	slot.mu.Lock()
	slot.raw = slot.raw[:len(slot.raw)-1]
	slot.mu.Unlock()
	shard.mu.Unlock()

	_, _, err, hit := f.groupedFrameCacheReadTo(10, false, 2, &offsets, uint32(len(raw)), 1, nil)
	if !hit {
		t.Fatalf("expected corrupt cached state to be detected on hit")
	}
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt, got %v", err)
	}
}

func TestGroupedFrameCache_AfterCloseDoesNotRecreateOrRetain(t *testing.T) {
	f := newTestGroupedCacheFile(2, 1024, 0)
	f.closed.Store(true)
	f.groupedFrameCache.Store(nil)

	raw := bytes.Repeat([]byte{'z'}, 32)
	offsets := groupedCacheOffsets(32)
	if f.groupedFrameCacheStore(1, false, 1, offsets, raw, false) {
		t.Fatalf("closed file admitted grouped-frame cache entry")
	}
	if cache := f.groupedFrameCache.Load(); cache != nil {
		t.Fatalf("closed file recreated grouped-frame cache")
	}
	stats := f.groupedFrameCacheDetailedStats()
	if stats.Entries != 0 || stats.RetainedBytes != 0 || stats.Stores != 0 {
		t.Fatalf("closed file retained grouped-frame cache state: %+v", stats)
	}
	if _, _, err, hit := f.groupedFrameCacheReadTo(1, false, 1, &offsets, offsets[1], 0, nil); err != nil || hit {
		t.Fatalf("closed file returned cache hit/state: hit=%v err=%v", hit, err)
	}
}

func TestGroupedFrameCache_CloseDoesNotFillProcessScratchPool(t *testing.T) {
	drainDecodeScratchPoolsForTest()
	t.Cleanup(drainDecodeScratchPoolsForTest)

	handle, err := os.CreateTemp(t.TempDir(), "value-log-*.log")
	if err != nil {
		t.Fatal(err)
	}
	f := newTestGroupedCacheFile(1, 1024, 0)
	f.File = handle
	raw := make([]byte, 64)
	if !f.groupedFrameCacheStore(1, false, 1, groupedCacheOffsets(len(raw)), raw, true) {
		t.Fatal("store pooled frame")
	}
	before := DecodeScratchStatsSnapshot()
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	after := DecodeScratchStatsSnapshot()
	if after.SmallPoolEntries != before.SmallPoolEntries {
		t.Fatalf("closed file returned cached frame to process pool: before=%d after=%d", before.SmallPoolEntries, after.SmallPoolEntries)
	}
}

func TestValueLogManager_GroupedFrameCache_CorruptSourceFailsClosedAfterCachedVerifyRead(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap not supported on windows")
	}

	dir := t.TempDir()
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("encode file id: %v", err)
	}
	path := filepath.Join(dir, "value-l0-000001.log")

	writer, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	writer.SetBlockCompression(BlockCodecSnappy, true)
	ptrs, want := appendCompressedFrameForCacheTests(t, writer, 0, 4)
	if err := writer.Close(); err != nil {
		t.Fatalf("close writer: %v", err)
	}

	m, err := NewManager(dir)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	defer func() { _ = m.Close() }()
	m.SetDisableReadChecksum(false)
	m.SetGroupedFrameCacheEntries(4)

	f := m.files[fileID]
	f.remapToFileSize()
	got, err := m.ReadUnsafe(ptrs[0])
	if err != nil {
		t.Fatalf("warm verified read: %v", err)
	}
	if !bytes.Equal(got, want[0]) {
		t.Fatalf("warm read mismatch")
	}
	if hits, _, entries, _ := f.groupedFrameCacheStats(); entries == 0 || hits != 0 {
		t.Fatalf("expected verified warm read to populate cache without hit: hits=%d entries=%d", hits, entries)
	}

	fh, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("open for corrupt: %v", err)
	}
	corruptAt := int64(ptrs[0].Offset-4) + HeaderSize + FrameHeaderSize
	var one [1]byte
	if _, err := fh.ReadAt(one[:], corruptAt); err != nil {
		_ = fh.Close()
		t.Fatalf("read corrupt byte: %v", err)
	}
	one[0] ^= 0x80
	if _, err := fh.WriteAt(one[:], corruptAt); err != nil {
		_ = fh.Close()
		t.Fatalf("write corrupt byte: %v", err)
	}
	if err := fh.Sync(); err != nil {
		_ = fh.Close()
		t.Fatalf("sync corrupt byte: %v", err)
	}
	if err := fh.Close(); err != nil {
		t.Fatalf("close corrupt writer: %v", err)
	}

	_, err = m.ReadUnsafe(ptrs[1])
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("cached verified read masked source corruption: err=%v", err)
	}
}

func TestGroupedFrameCache_ReadMissDoesNotCreateIdleCache(t *testing.T) {
	f := &File{
		groupedFrameCacheEntries:  4,
		groupedFrameCacheMaxRaw:   1024,
		groupedFrameCacheMaxBytes: 1024,
	}
	offsets := groupedCacheOffsets(16)
	if got, _, err, hit := f.groupedFrameCacheReadTo(1, false, 1, &offsets, offsets[1], 0, nil); err != nil || hit || got != nil {
		t.Fatalf("idle read should miss without value: hit=%v err=%v got=%q", hit, err, got)
	}
	if cache := f.groupedFrameCache.Load(); cache != nil {
		t.Fatalf("read miss created grouped cache")
	}
	if stats := f.groupedFrameCacheDetailedStats(); stats != (GroupedFrameCacheStats{}) {
		t.Fatalf("read miss retained stats: %+v", stats)
	}
	if !f.groupedFrameCacheStore(1, false, 1, offsets, bytes.Repeat([]byte{'x'}, 16), false) {
		t.Fatalf("store after idle read miss")
	}
	if stats := f.groupedFrameCacheDetailedStats(); stats.Stores != 1 || stats.Entries != 1 || stats.Capacity != 4 {
		t.Fatalf("expected live cache stats after store, got %+v", stats)
	}
}

func TestGroupedFrameCache_StatsDoesNotCreateIdleCache(t *testing.T) {
	f := &File{
		groupedFrameCacheEntries:  4,
		groupedFrameCacheMaxRaw:   1024,
		groupedFrameCacheMaxBytes: 1024,
	}
	if cache := f.groupedFrameCache.Load(); cache != nil {
		t.Fatalf("new file unexpectedly has grouped cache")
	}
	stats := f.groupedFrameCacheDetailedStats()
	if stats != (GroupedFrameCacheStats{}) {
		t.Fatalf("idle stats should be zero, got %+v", stats)
	}
	if cache := f.groupedFrameCache.Load(); cache != nil {
		t.Fatalf("stats created grouped cache")
	}
	offsets := groupedCacheOffsets(16)
	if !f.groupedFrameCacheStore(1, false, 1, offsets, bytes.Repeat([]byte{'x'}, 16), false) {
		t.Fatalf("store after idle stats")
	}
	if stats = f.groupedFrameCacheDetailedStats(); stats.Stores != 1 || stats.Entries != 1 || stats.Capacity != 4 {
		t.Fatalf("expected live cache stats after store, got %+v", stats)
	}
}

func TestGroupedFrameCache_AllocatesShardSlotsLazily(t *testing.T) {
	f := newTestGroupedCacheFile(2048, 1024, 0)
	cache := f.ensureGroupedFrameCache()
	if cache == nil {
		t.Fatalf("expected grouped cache")
	}
	if len(cache.shards) == 0 {
		t.Fatalf("expected logical shards")
	}
	for i := range cache.shards {
		if len(cache.shards[i].slots) != 0 {
			t.Fatalf("shard %d allocated slots before admission", i)
		}
	}

	offsets := groupedCacheOffsets(16)
	if !f.groupedFrameCacheStore(1, false, 1, offsets, bytes.Repeat([]byte{'x'}, 16), false) {
		t.Fatalf("store grouped frame")
	}
	allocatedShards := 0
	allocatedSlots := 0
	for i := range cache.shards {
		if len(cache.shards[i].slots) > 0 {
			allocatedShards++
			allocatedSlots += len(cache.shards[i].slots)
		}
	}
	if allocatedShards != 1 {
		t.Fatalf("allocatedShards=%d want 1", allocatedShards)
	}
	stats := f.groupedFrameCacheDetailedStats()
	if stats.Entries != 1 || stats.Capacity != 2048 {
		t.Fatalf("unexpected stats after first admission: %+v", stats)
	}
	if stats.AllocatedShards != allocatedShards || stats.AllocatedSlots != allocatedSlots {
		t.Fatalf("allocated stats=%d/%d want %d/%d", stats.AllocatedShards, stats.AllocatedSlots, allocatedShards, allocatedSlots)
	}
	if stats.AllocatedSlots >= stats.Capacity {
		t.Fatalf("lazy allocation did not reduce slots: allocated=%d capacity=%d", stats.AllocatedSlots, stats.Capacity)
	}
}

func TestGroupedFrameCache_BudgetSkipDoesNotAllocateColdShard(t *testing.T) {
	f := newTestGroupedCacheFile(2048, 1024, 64)
	cache := f.ensureGroupedFrameCache()
	if cache == nil {
		t.Fatalf("expected grouped cache")
	}
	firstStart := int64(1)
	firstShard := cache.shardFor(firstStart, false)
	coldStart := firstStart + 1
	for cache.shardFor(coldStart, false) == firstShard {
		coldStart++
	}

	firstOffsets := groupedCacheOffsets(64)
	if !f.groupedFrameCacheStore(firstStart, false, 1, firstOffsets, bytes.Repeat([]byte{'x'}, 64), false) {
		t.Fatalf("store first grouped frame")
	}
	before := f.groupedFrameCacheDetailedStats()
	if before.AllocatedShards != 1 || before.AllocatedSlots == 0 || before.RetainedBytes != 64 {
		t.Fatalf("unexpected stats after first admission: %+v", before)
	}

	coldOffsets := groupedCacheOffsets(16)
	if f.groupedFrameCacheStore(coldStart, false, 1, coldOffsets, bytes.Repeat([]byte{'y'}, 16), false) {
		t.Fatalf("over-budget cold shard was admitted")
	}
	after := f.groupedFrameCacheDetailedStats()
	if after.SkippedBudget == before.SkippedBudget {
		t.Fatalf("expected budget skip, before=%+v after=%+v", before, after)
	}
	if after.AllocatedShards != before.AllocatedShards || after.AllocatedSlots != before.AllocatedSlots {
		t.Fatalf("budget skip allocated cold shard slots: before=%+v after=%+v", before, after)
	}
	if coldShard := cache.shardFor(coldStart, false); len(coldShard.slots) != 0 || coldShard.allocated.Load() {
		t.Fatalf("cold shard allocated on budget skip: allocated=%v slots=%d", coldShard.allocated.Load(), len(coldShard.slots))
	}
}

func TestGroupedFrameCache_ConfigSettersDoNotCreateIdleCache(t *testing.T) {
	f := &File{}
	f.setGroupedFrameCacheEntries(4)
	f.setGroupedFrameCacheMaxRawBytes(1024)
	f.setGroupedFrameCacheMaxBytes(1024)
	f.setGroupedFrameCacheBudget(newGroupedFrameCacheBudget(2048))
	if cache := f.groupedFrameCache.Load(); cache != nil {
		t.Fatalf("config setters created grouped cache")
	}
	if stats := f.groupedFrameCacheDetailedStats(); stats != (GroupedFrameCacheStats{}) {
		t.Fatalf("idle stats should remain zero after config setters, got %+v", stats)
	}
	offsets := groupedCacheOffsets(16)
	if !f.groupedFrameCacheStore(1, false, 1, offsets, bytes.Repeat([]byte{'x'}, 16), false) {
		t.Fatalf("store after idle config setters")
	}
	stats := f.groupedFrameCacheDetailedStats()
	if stats.Stores != 1 || stats.Entries != 1 || stats.Capacity != 4 || stats.BudgetBytes != 2048 {
		t.Fatalf("expected configured live cache after store, got %+v", stats)
	}
}

func TestGroupedFrameCache_StatsConcurrentAdmissions(t *testing.T) {
	f := newTestGroupedCacheFile(16, 1024, 1024)
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_ = f.groupedFrameCacheDetailedStats()
			}
		}
	}()
	for i := 0; i < 1000; i++ {
		raw := bytes.Repeat([]byte{byte(i)}, 32)
		offsets := groupedCacheOffsets(32)
		_ = f.groupedFrameCacheStore(int64(i), false, 1, offsets, raw, false)
	}
	close(stop)
	wg.Wait()
}

func TestGroupedFrameCache_ConcurrentReadsAndEvictions(t *testing.T) {
	f := newTestGroupedCacheFile(8, 1024, 96)
	baseRaw := groupedCacheRaw([]byte("left"), []byte("right"))
	baseOffsets := groupedCacheOffsets(4, 5)
	if !f.groupedFrameCacheStore(1, false, 2, baseOffsets, append([]byte(nil), baseRaw...), false) {
		t.Fatalf("store base frame")
	}
	if got, _, err, hit := f.groupedFrameCacheReadTo(1, false, 2, &baseOffsets, uint32(len(baseRaw)), 0, nil); err != nil || !hit || !bytes.Equal(got, []byte("left")) {
		t.Fatalf("warm cache hit failed: hit=%v err=%v got=%q", hit, err, got)
	}
	if _, _, err, hit := f.groupedFrameCacheReadTo(2, false, 2, &baseOffsets, uint32(len(baseRaw)), 0, nil); err != nil || hit {
		t.Fatalf("expected deterministic cache miss before concurrent phase: hit=%v err=%v", hit, err)
	}

	cache := f.ensureGroupedFrameCache()
	baseShard := cache.shardFor(1, false)
	evictStarts := make([]int64, 0, 200)
	for start := int64(100); len(evictStarts) < cap(evictStarts); start++ {
		if cache.shardFor(start, false) == baseShard {
			evictStarts = append(evictStarts, start)
		}
	}

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				got, _, err, hit := f.groupedFrameCacheReadTo(1, false, 2, &baseOffsets, uint32(len(baseRaw)), i&1, nil)
				if err != nil {
					t.Errorf("cache read: %v", err)
					return
				}
				if hit {
					want := []byte("left")
					if i&1 == 1 {
						want = []byte("right")
					}
					if !bytes.Equal(got, want) {
						t.Errorf("cache value mismatch got=%q want=%q", got, want)
						return
					}
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i, start := range evictStarts {
			raw := bytes.Repeat([]byte{byte(i)}, 32)
			offsets := groupedCacheOffsets(32)
			_ = f.groupedFrameCacheStore(start, false, 1, offsets, raw, false)
		}
	}()
	wg.Wait()

	stats := f.groupedFrameCacheDetailedStats()
	if stats.Hits == 0 || stats.Misses == 0 || stats.Evictions == 0 {
		t.Fatalf("expected mixed hits/misses/evictions, got %+v", stats)
	}
	if stats.RetainedBytes > stats.BudgetBytes && stats.BudgetBytes > 0 {
		t.Fatalf("retained bytes exceed budget: %+v", stats)
	}
}

func BenchmarkGroupedFrameCache_PeerEvictSparseShards(b *testing.B) {
	// Populate a cache with 512 allocated shards where almost all shards are
	// empty (evicted) and only a handful of shards retain live entries, matching
	// sparse peer eviction under a saturated manager byte budget.
	const totalEntries = 2048
	const rawSize = 1024
	f := newTestGroupedCacheFile(totalEntries, 4096, 1<<30)
	cache := f.ensureGroupedFrameCache()
	offsets := groupedCacheOffsets(rawSize)

	// Allocate every shard by storing one entry per shard, then clear all but 2 shards.
	seen := make([]bool, len(cache.shards))
	remaining := len(cache.shards)
	for start := int64(1); remaining > 0; start++ {
		s := cache.shardFor(start, false)
		idx := int(groupedFrameCacheHash(start, false) & uint64(len(cache.shards)-1))
		if seen[idx] {
			continue
		}
		seen[idx] = true
		remaining--
		raw := make([]byte, rawSize)
		if !cache.store(start, false, 1, offsets, raw, false) {
			b.Fatalf("failed to seed shard %d (ptr=%p)", idx, s)
		}
	}
	for i := range cache.shards {
		if i == 0 || i == len(cache.shards)/2 {
			continue
		}
		_ = cache.tryEvictOldestFromShard(i)
	}

	m := &Manager{
		files: map[uint32]*File{1: f},
	}

	// Keep the 2 populated shards refilled on eviction so evictGroupedFrameCacheBytes
	// always scans across hundreds of empty allocated shards.
	seedStarts := make([]int64, 0, 2)
	for start := int64(1); len(seedStarts) < 2; start++ {
		idx := int(groupedFrameCacheHash(start, false) & uint64(len(cache.shards)-1))
		if (len(seedStarts) == 0 && idx == 0) || (len(seedStarts) == 1 && idx == len(cache.shards)/2) {
			seedStarts = append(seedStarts, start)
		}
	}
	reusableRaw := make([]byte, rawSize)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = m.evictGroupedFrameCacheBytes(nil, rawSize)
		// Refill the sparse live shards so the next eviction scan stays sparse.
		_ = cache.store(seedStarts[i&1], false, 1, offsets, reusableRaw, false)
	}
}

func TestGroupedFrameCache_ShardLiveCountExact(t *testing.T) {
	assertLiveCounts := func(c *groupedFrameCache, label string) {
		t.Helper()
		totalLive := 0
		for i := range c.shards {
			s := &c.shards[i]
			s.mu.Lock()
			actual := 0
			for j := range s.slots {
				if s.slots[j].valid {
					actual++
				}
			}
			got := int(s.liveCount.Load())
			s.mu.Unlock()
			if got != actual {
				t.Fatalf("%s: shard %d liveCount=%d want %d", label, i, got, actual)
			}
			totalLive += actual
		}
		if stats := c.stats(); stats.Entries != totalLive {
			t.Fatalf("%s: stats.Entries=%d want %d", label, stats.Entries, totalLive)
		}
	}

	// Single shard with 2 slots to exercise store, replace, capacity evict,
	// peer evict, and clear deterministically.
	f := newTestGroupedCacheFile(2, 1024, 1024)
	c := f.ensureGroupedFrameCache()
	offsets := groupedCacheOffsets(16)
	raw := bytes.Repeat([]byte{0x61}, 16)

	assertLiveCounts(c, "initial")

	// Store 1
	if !c.store(1, false, 1, offsets, append([]byte(nil), raw...), false) {
		t.Fatalf("store 1 failed")
	}
	assertLiveCounts(c, "after store 1")

	// Replace same key (must evict old slot and add new slot -> net 1)
	if !c.store(1, false, 1, offsets, append([]byte(nil), raw...), false) {
		t.Fatalf("replace 1 failed")
	}
	assertLiveCounts(c, "after replace 1")

	// Store 2 (fills shard)
	if !c.store(2, false, 1, offsets, append([]byte(nil), raw...), false) {
		t.Fatalf("store 2 failed")
	}
	assertLiveCounts(c, "after store 2")

	// Store 3 (evicts oldest in full shard -> net 2)
	if !c.store(3, false, 1, offsets, append([]byte(nil), raw...), false) {
		t.Fatalf("store 3 failed")
	}
	assertLiveCounts(c, "after store 3 (capacity evict)")

	// Peer evict via tryEvictOldestFromShard
	evictedBytes := 0
	for i := range c.shards {
		if got := c.tryEvictOldestFromShard(i); got > 0 {
			evictedBytes += got
		}
	}
	if evictedBytes == 0 {
		t.Fatalf("expected peer evict to free bytes")
	}
	assertLiveCounts(c, "after peer evict")

	// Clear must zero all shard liveCounts
	c.clear()
	assertLiveCounts(c, "after clear")
	for i := range c.shards {
		if got := c.shards[i].liveCount.Load(); got != 0 {
			t.Fatalf("after clear: shard %d liveCount=%d want 0", i, got)
		}
	}
	// Evicting from empty allocated shards must return 0 immediately.
	for i := range c.shards {
		if got := c.tryEvictOldestFromShard(i); got != 0 {
			t.Fatalf("expected 0 from empty shard %d, got %d", i, got)
		}
	}
}

func TestGroupedFrameCacheReadByOffsetTo_VerifySemanticsAndValidation(t *testing.T) {
	c := newGroupedFrameCache(nil, 8, 64<<10, 0, nil)
	var offsets [MaxFrameK + 1]uint32
	offsets[0] = 0
	offsets[1] = 5
	offsets[2] = 11
	raw := []byte("helloworld!")
	const start int64 = 128
	const expectedRecordLen uint32 = 4096

	ptrSub0 := page.ValuePtr{
		Offset: uint64(start + 4),
		Length: page.ValuePtrMarkGrouped(expectedRecordLen, 0),
	}
	ptrSub1 := page.ValuePtr{
		Offset: uint64(start + 4),
		Length: page.ValuePtrMarkGrouped(expectedRecordLen, 1),
	}

	// 1. Unverified slot satisfies verifyCRC=false, but NOT verifyCRC=true.
	if !c.storeWithRecordLen(start, false, expectedRecordLen, 2, offsets, append([]byte(nil), raw...), false) {
		t.Fatal("storeWithRecordLen(verifyCRC=false) failed")
	}
	if got, _, err, hit := c.readByOffsetTo(start, false, ptrSub0, 0, nil, nil); !hit || err != nil || string(got) != "hello" {
		t.Fatalf("unverified readByOffsetTo(false)=(%q, err=%v, hit=%v) want (%q, nil, true)", got, err, hit, "hello")
	}
	if _, _, err, hit := c.readByOffsetTo(start, true, ptrSub0, 0, nil, nil); hit || err != nil {
		t.Fatalf("unverified slot must not satisfy verifyCRC=true: err=%v hit=%v", err, hit)
	}

	// 2. Verified slot satisfies verifyCRC=false, while verifyCRC=true always
	// misses readByOffsetTo so the caller verifies the on-disk record CRC32.
	c.clear()
	if !c.storeWithRecordLen(start, true, expectedRecordLen, 2, offsets, append([]byte(nil), raw...), false) {
		t.Fatal("storeWithRecordLen(verifyCRC=true) failed")
	}
	if _, _, err, hit := c.readByOffsetTo(start, true, ptrSub1, 1, nil, nil); hit || err != nil {
		t.Fatalf("verified readByOffsetTo(true)=(err=%v, hit=%v) want (nil, false)", err, hit)
	}
	if got, _, err, hit := c.readByOffsetTo(start, false, ptrSub0, 0, nil, nil); !hit || err != nil || string(got) != "hello" {
		t.Fatalf("verified readByOffsetTo(false)=(%q, err=%v, hit=%v) want (%q, nil, true)", got, err, hit, "hello")
	}

	// 3. Mismatched record length hint returns ErrCorrupt.
	badLenPtr := page.ValuePtr{
		Offset: uint64(start + 4),
		Length: page.ValuePtrMarkGrouped(expectedRecordLen+16, 0),
	}
	if _, _, err, hit := c.readByOffsetTo(start, false, badLenPtr, 0, nil, nil); !hit || !errors.Is(err, ErrCorrupt) {
		t.Fatalf("mismatched record length hint=(err=%v, hit=%v) want (ErrCorrupt, true)", err, hit)
	}

	// 4. Out-of-range subIndex returns ErrCorrupt.
	if _, _, err, hit := c.readByOffsetTo(start, false, ptrSub0, 2, nil, nil); !hit || !errors.Is(err, ErrCorrupt) {
		t.Fatalf("out-of-range subIndex=(err=%v, hit=%v) want (ErrCorrupt, true)", err, hit)
	}

	// 5. Legacy slot without expectedRecordLen (0) misses cleanly.
	c.clear()
	if !c.store(start, true, 2, offsets, append([]byte(nil), raw...), false) {
		t.Fatal("legacy store failed")
	}
	if _, _, err, hit := c.readByOffsetTo(start, false, ptrSub0, 0, nil, nil); hit || err != nil {
		t.Fatalf("legacy slot without expectedRecordLen=(err=%v, hit=%v) want (nil, false)", err, hit)
	}
}

func cb122FrameStart(id int) int64 {
	return int64(id+1) * 4096
}

func cb122AccessFrame(f *File, start int64, raw []byte, offsets [MaxFrameK + 1]uint32, dst []byte) (hit bool) {
	if _, _, err, ok := f.groupedFrameCacheReadTo(start, false, 1, &offsets, uint32(len(raw)), 0, dst); err != nil {
		panic(err)
	} else if ok {
		return true
	}
	_ = f.groupedFrameCacheStore(start, false, 1, offsets, raw, false)
	return false
}

func TestGroupedFrameCacheScanResistance(t *testing.T) {
	const (
		cacheEntries = 256
		frameBytes   = 2048
		hotFrames    = 128
		scanFrames   = 2 * cacheEntries // 2x cache capacity sequential scan
	)

	f := newTestGroupedCacheFile(cacheEntries, frameBytes*2, int64(cacheEntries*frameBytes))
	offsets := groupedCacheOffsets(frameBytes)
	raw := bytes.Repeat([]byte("H"), frameBytes)
	dst := make([]byte, 0, frameBytes)

	// 1. Warm a Zipfian hot working set (128 frames = 50% of cache capacity).
	rng := rand.New(rand.NewSource(122))
	zipf := rand.NewZipf(rng, 1.05, 1.0, uint64(hotFrames-1))
	for i := 0; i < hotFrames; i++ {
		for rep := 0; rep < 4; rep++ {
			cb122AccessFrame(f, cb122FrameStart(i), raw, offsets, dst)
		}
	}
	for i := 0; i < hotFrames*24; i++ {
		id := int(zipf.Uint64())
		cb122AccessFrame(f, cb122FrameStart(id), raw, offsets, dst)
	}

	// 2. Stream a 2x-cache sequential scan of cold one-hit frames.
	for i := 0; i < scanFrames; i++ {
		coldStart := cb122FrameStart(100000 + i)
		cb122AccessFrame(f, coldStart, raw, offsets, dst)
	}

	// 3. Re-probe the hot working set: TinyLFU + CLOCK must retain >= 80%.
	hotHits := 0
	for i := 0; i < hotFrames; i++ {
		if _, _, err, hit := f.groupedFrameCacheReadTo(cb122FrameStart(i), false, 1, &offsets, frameBytes, 0, dst); err != nil {
			t.Fatalf("hot probe %d: %v", i, err)
		} else if hit {
			hotHits++
		}
	}
	hitRate := float64(hotHits) / float64(hotFrames)
	stats := f.groupedFrameCacheDetailedStats()
	if hitRate < 0.80 {
		t.Fatalf("hot-set retention after 2x sequential scan = %.1f%% (%d/%d), want >= 80.0%% (stats=%+v)",
			hitRate*100, hotHits, hotFrames, stats)
	}
	if stats.SkippedAdmission == 0 {
		t.Fatalf("expected SkippedAdmission > 0 under 2x sequential scan, got stats=%+v", stats)
	}
	if stats.SketchBytes == 0 {
		t.Fatalf("expected SketchBytes > 0 after admission, got stats=%+v", stats)
	}

	t.Run("shard_associativity_multi_slot", func(t *testing.T) {
		for _, entries := range []int{1, 2, 4, 8, 15, 16, 32, 64, 256, 512, 2048, 4096} {
			shards := groupedFrameShardCount(entries)
			if shards <= 0 || shards > groupedFrameCacheMaxShards {
				t.Fatalf("entries=%d: shards=%d out of range", entries, shards)
			}
			if shards&(shards-1) != 0 {
				t.Fatalf("entries=%d: shards=%d not power of two", entries, shards)
			}
			slotsPerShard := entries / shards
			if entries >= 16 && slotsPerShard < 4 {
				t.Fatalf("entries=%d: slotsPerShard=%d want >= 4 (shards=%d)", entries, slotsPerShard, shards)
			}
			if slotsPerShard < 1 {
				t.Fatalf("entries=%d: slotsPerShard=%d want >= 1", entries, slotsPerShard)
			}
		}
	})

	t.Run("lazy_sketch_not_allocated_until_first_admission", func(t *testing.T) {
		lf := newTestGroupedCacheFile(256, 4096, 64)
		cache := lf.ensureGroupedFrameCache()
		if cache.sketch.Load() != nil {
			t.Fatalf("sketch allocated eagerly in newGroupedFrameCache")
		}
		if _, _, err, hit := lf.groupedFrameCacheReadTo(cb122FrameStart(1), false, 1, &offsets, frameBytes, 0, dst); err != nil || hit {
			t.Fatalf("idle read: hit=%v err=%v", hit, err)
		}
		if cache.sketch.Load() != nil {
			t.Fatalf("sketch allocated on read miss")
		}
		if st := lf.groupedFrameCacheDetailedStats(); st.SketchBytes != 0 {
			t.Fatalf("idle stats reported SketchBytes=%d want 0", st.SketchBytes)
		}
		if cache.sketch.Load() != nil {
			t.Fatalf("sketch allocated on Stats()")
		}
		// Over-budget store must NOT allocate sketch.
		if lf.groupedFrameCacheStore(cb122FrameStart(1), false, 1, offsets, raw, false) {
			t.Fatalf("over-budget store unexpectedly succeeded")
		}
		if cache.sketch.Load() != nil {
			t.Fatalf("sketch allocated on budget skip")
		}
		// First valid admission allocates sketch lazily.
		smallOffsets := groupedCacheOffsets(32)
		if !lf.groupedFrameCacheStore(cb122FrameStart(2), false, 1, smallOffsets, bytes.Repeat([]byte{'a'}, 32), false) {
			t.Fatalf("first valid store failed")
		}
		if cache.sketch.Load() == nil || lf.groupedFrameCacheDetailedStats().SketchBytes == 0 {
			t.Fatalf("sketch not lazily allocated on first admission")
		}
	})

	t.Run("shifting_hot_set_recovers_after_halving", func(t *testing.T) {
		sf := newTestGroupedCacheFile(cacheEntries, frameBytes*2, int64(cacheEntries*frameBytes))
		sRng := rand.New(rand.NewSource(12299))
		sZipf := rand.NewZipf(sRng, 1.05, 1.0, uint64(hotFrames-1))

		// Phase 1: heavily warm hot set A [0..hotFrames).
		for i := 0; i < hotFrames; i++ {
			for rep := 0; rep < 6; rep++ {
				cb122AccessFrame(sf, cb122FrameStart(i), raw, offsets, dst)
			}
		}
		for i := 0; i < 6000; i++ {
			cb122AccessFrame(sf, cb122FrameStart(int(sZipf.Uint64())), raw, offsets, dst)
		}

		// Phase 2: shift exclusively to hot set B [50000..50000+hotFrames) for enough
		// accesses to drive multiple periodic halvings (> 4 * 10 * width).
		for round := 0; round < 32; round++ {
			for i := 0; i < hotFrames; i++ {
				cb122AccessFrame(sf, cb122FrameStart(50000+i), raw, offsets, dst)
			}
			for i := 0; i < 512; i++ {
				cb122AccessFrame(sf, cb122FrameStart(50000+int(sZipf.Uint64())), raw, offsets, dst)
			}
		}

		cache := sf.ensureGroupedFrameCache()
		if sk := cache.sketch.Load(); sk == nil || sk.resets.Load() == 0 {
			t.Fatalf("expected periodic halving resets > 0 during hot-set shift")
		}

		hitsB := 0
		for i := 0; i < hotFrames; i++ {
			if _, _, err, hit := sf.groupedFrameCacheReadTo(cb122FrameStart(50000+i), false, 1, &offsets, frameBytes, 0, dst); err != nil {
				t.Fatalf("hot set B probe %d: %v", i, err)
			} else if hit {
				hitsB++
			}
		}
		rateB := float64(hitsB) / float64(hotFrames)
		if rateB < 0.80 {
			t.Fatalf("shifted hot set B retention = %.1f%% (%d/%d), want >= 80.0%%", rateB*100, hitsB, hotFrames)
		}
	})

	t.Run("concurrent_tinylfu_clock_race", func(t *testing.T) {
		rf := newTestGroupedCacheFile(64, frameBytes*2, int64(48*frameBytes))
		cache := rf.ensureGroupedFrameCache()
		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				localDst := make([]byte, 0, frameBytes)
				for i := 0; i < 1500; i++ {
					var fid int
					if i%4 == 0 {
						fid = 10000 + id*2000 + i
					} else {
						fid = (id*7 + i) % 32
					}
					cb122AccessFrame(rf, cb122FrameStart(fid), raw, offsets, localDst)
					if i%128 == 0 {
						_ = cache.tryEvictOldestFromShard((id + i) % len(cache.shards))
						_ = rf.groupedFrameCacheDetailedStats()
					}
				}
			}(g)
		}
		wg.Wait()
		st := rf.groupedFrameCacheDetailedStats()
		if st.RetainedBytes > st.BudgetBytes && st.BudgetBytes > 0 {
			t.Fatalf("concurrent retained bytes %d exceeded budget %d", st.RetainedBytes, st.BudgetBytes)
		}
	})
}

func BenchmarkGroupedFrameCache_MixedZipfScan(b *testing.B) {
	const (
		totalBudgetBytes = 512 << 10 // 512 KiB strict equal-memory budget
		frameBytes       = 2048
		baseEntries      = totalBudgetBytes / frameBytes // 256 frames
	)
	offsets := groupedCacheOffsets(frameBytes)
	// Pre-allocate distinct backing slices so resident cached frames occupy
	// distinct heap buffers rather than aliasing one shared []byte.
	const distinctRawCount = 512
	rawPool := make([][]byte, distinctRawCount)
	for i := range rawPool {
		buf := make([]byte, frameBytes)
		buf[0] = byte(i)
		buf[frameBytes-1] = byte(i >> 8)
		rawPool[i] = buf
	}
	rawFor := func(start int64) []byte {
		return rawPool[int((uint64(start)/4096)%distinctRawCount)]
	}

	runWorkload := func(b *testing.B, name string, buildTrace func(n int) []int64, simulateDecodeOnMiss bool) {
		b.Run(name, func(b *testing.B) {
			var compressed []byte
			if simulateDecodeOnMiss {
				compressed = bytes.Repeat([]byte("S"), frameBytes)
			}

			// Reserve exact equal-memory budget: deduct sketch metadata bytes
			// (plus any extra shard/slot structural metadata beyond baseline)
			// from the frame byte budget so total memory <= totalBudgetBytes.
			f := newTestGroupedCacheFile(baseEntries, frameBytes*2, totalBudgetBytes)
			_ = f.groupedFrameCacheStore(cb122FrameStart(0), false, 1, offsets, rawFor(cb122FrameStart(0)), false)
			var sketchBytes int64
			cache := f.ensureGroupedFrameCache()
			if cache != nil {
				if sb, ok := any(cache).(interface{ metadataBytes() uint64 }); ok {
					sketchBytes = int64(sb.metadataBytes())
				}
			}
			frameBudget := int64(totalBudgetBytes) - sketchBytes
			if frameBudget < frameBytes {
				frameBudget = frameBytes
			}
			adjEntries := int(frameBudget / frameBytes)
			f = newTestGroupedCacheFile(adjEntries, frameBytes*2, frameBudget)

			const traceLen = 65536
			trace := buildTrace(traceLen)
			dst := make([]byte, 0, frameBytes)
			decScratch := make([]byte, frameBytes)

			// Warmup 16K ops before timing.
			for i := 0; i < 16384; i++ {
				start := trace[i%traceLen]
				cb122AccessFrame(f, start, rawFor(start), offsets, dst)
			}

			var hits, misses uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				start := trace[i%traceLen]
				if _, _, err, hit := f.groupedFrameCacheReadTo(start, false, 1, &offsets, frameBytes, 0, dst); err != nil {
					b.Fatal(err)
				} else if hit {
					hits++
				} else {
					misses++
					if simulateDecodeOnMiss && len(compressed) == frameBytes {
						// Deterministic ~400ns miss work representing decompression/CRC overhead.
						var acc byte
						for j := 0; j < len(compressed); j += 8 {
							acc ^= compressed[j]
							decScratch[j] = acc
						}
					}
					_ = f.groupedFrameCacheStore(start, false, 1, offsets, rawFor(start), false)
				}
			}
			b.StopTimer()
			total := hits + misses
			if total > 0 {
				b.ReportMetric(100.0*float64(hits)/float64(total), "hit%")
			}
			b.ReportMetric(float64(sketchBytes), "sketch_B")
			if decScratch[0] == 255 && compressed != nil {
				b.Log(decScratch[0])
			}
		})
	}

	// 1. Hot Zipfian working set (128 frames) + 25% sequential scan pollution (4096 cold frames).
	mixedZipfScanTrace := func(n int) []int64 {
		rng := rand.New(rand.NewSource(12201))
		zipf := rand.NewZipf(rng, 1.05, 1.0, 127)
		out := make([]int64, n)
		scanCursor := 0
		for i := 0; i < n; i++ {
			if i&3 == 0 {
				out[i] = cb122FrameStart(100000 + (scanCursor % 4096))
				scanCursor++
			} else {
				out[i] = cb122FrameStart(int(zipf.Uint64()))
			}
		}
		return out
	}
	runWorkload(b, "HotZipf_Plus_Scan_CacheOnly", mixedZipfScanTrace, false)
	runWorkload(b, "HotZipf_Plus_Scan_WithMissCost", mixedZipfScanTrace, true)

	// 2. Shifting hot set (alternates between disjoint 128-frame hot sets every 8192 ops).
	shiftingTrace := func(n int) []int64 {
		rng := rand.New(rand.NewSource(12202))
		zipf := rand.NewZipf(rng, 1.05, 1.0, 127)
		out := make([]int64, n)
		for i := 0; i < n; i++ {
			phase := (i / 8192) & 1
			out[i] = cb122FrameStart(phase*10000 + int(zipf.Uint64()))
		}
		return out
	}
	runWorkload(b, "ShiftingHotSet", shiftingTrace, true)

	// 3. Working set 1.3x cache capacity (332 Zipfian frames for 256-entry cache).
	oversubscribedTrace := func(n int) []int64 {
		rng := rand.New(rand.NewSource(12203))
		zipf := rand.NewZipf(rng, 1.05, 1.0, 331)
		out := make([]int64, n)
		for i := 0; i < n; i++ {
			out[i] = cb122FrameStart(int(zipf.Uint64()))
		}
		return out
	}
	runWorkload(b, "WorkingSet_1.3x_Capacity", oversubscribedTrace, true)
}

func TestGroupedFrameCacheTinyLFUCodeRabbitInvariants(t *testing.T) {
	t.Run("AdvanceWindowConcurrentNoDoubleHalve", func(t *testing.T) {
		s := newGroupedFrameTinyLFU(256)
		key := groupedFrameCacheHash(4096, false)
		for i := 0; i < 32; i++ {
			s.increment(key)
		}
		before := s.estimate(key)
		if before < 12 {
			t.Fatalf("seeded estimate=%d, want >= 12", before)
		}
		// Pre-fill strictly to resetThreshold - tinyLFUAccessBatch, then have
		// TWO concurrent callers cross resetThreshold together (adding 2 *
		// tinyLFUAccessBatch total = 1 full window + 1 excess batch).
		s.accesses.Store(s.resetThreshold - tinyLFUAccessBatch)
		start := make(chan struct{})
		var ready, wg sync.WaitGroup
		ready.Add(2)
		wg.Add(2)
		for w := 0; w < 2; w++ {
			go func() {
				defer wg.Done()
				ready.Done()
				<-start
				s.advanceWindow(tinyLFUAccessBatch, nil)
			}()
		}
		ready.Wait()
		close(start)
		wg.Wait()
		if resets := s.resets.Load(); resets != 1 {
			t.Fatalf("resets after concurrent threshold cross = %d, want 1", resets)
		}
		if rem := s.accesses.Load(); rem != tinyLFUAccessBatch {
			t.Fatalf("retained excess accesses = %d, want %d", rem, tinyLFUAccessBatch)
		}
		after := s.estimate(key)
		if after < (before>>1) || after > (before>>1)+1 {
			t.Fatalf("after single-window concurrent advance: estimate=%d (before=%d), want %d..%d (no double halve)",
				after, before, before>>1, (before>>1)+1)
		}
		// Feeding the remaining (resetThreshold - tinyLFUAccessBatch) must
		// trigger reset #2 immediately, proving excess was preserved.
		s.advanceWindow(s.resetThreshold-tinyLFUAccessBatch, nil)
		if resets := s.resets.Load(); resets != 2 {
			t.Fatalf("resets after completing second window = %d, want 2", resets)
		}
	})

	t.Run("AlternatingSameStripeHotKeysBothSampled", func(t *testing.T) {
		f := newTestGroupedCacheFile(16, 4096, 16*4096)
		c := f.ensureGroupedFrameCache()
		sk := c.ensureTinyLFU()
		offsets := groupedCacheOffsets(128)
		raw := bytes.Repeat([]byte("A"), 128)
		dst := make([]byte, 0, 128)

		stripeOf := func(start int64) uint64 {
			return ((uint64(start) * 0x9e3779b97f4a7c15) >> 60) & (groupedFrameCacheHitStripes - 1)
		}
		k0 := cb122FrameStart(0)
		stripe0 := stripeOf(k0)
		var k1 int64
		for id := 1; id < 10000; id++ {
			cand := cb122FrameStart(id)
			if stripeOf(cand) == stripe0 {
				k1 = cand
				break
			}
		}
		if k1 == 0 {
			t.Fatal("failed to find same-stripe key")
		}
		if !c.store(k0, false, 1, offsets, raw, false) || !c.store(k1, false, 1, offsets, raw, false) {
			t.Fatal("initial stores failed")
		}
		for i := 0; i < 128; i++ {
			if _, _, err, hit := f.groupedFrameCacheReadTo(k0, false, 1, &offsets, 128, 0, dst); err != nil || !hit {
				t.Fatalf("read k0 failed: hit=%v err=%v", hit, err)
			}
			if _, _, err, hit := f.groupedFrameCacheReadTo(k1, false, 1, &offsets, 128, 0, dst); err != nil || !hit {
				t.Fatalf("read k1 failed: hit=%v err=%v", hit, err)
			}
		}
		est0 := sk.estimate(groupedFrameCacheHash(k0, false))
		est1 := sk.estimate(groupedFrameCacheHash(k1, false))
		if est0 < 4 || est1 < 4 {
			t.Fatalf("alternating same-stripe hot keys under-sampled: est0=%d est1=%d, want both >= 4", est0, est1)
		}
	})

	t.Run("RejectedScanDoesNotEvictPeerShardHotFrame", func(t *testing.T) {
		const frameBytes = 1024
		const entries = 8
		var peerEvictCalls atomic.Int64
		var peerCache *groupedFrameCache
		sharedBudget := newGroupedFrameCacheBudgetWithEvict(int64(4*frameBytes), func(exclude *groupedFrameCache, _ int) bool {
			peerEvictCalls.Add(1)
			if peerCache == nil || peerCache == exclude {
				return false
			}
			for i := range peerCache.shards {
				if peerCache.tryEvictOldestFromShard(i) > 0 {
					return true
				}
			}
			return false
		})
		fMain := &File{}
		cMain := newGroupedFrameCache(fMain, entries, frameBytes*2, 0, sharedBudget)
		fMain.groupedFrameCache.Store(cMain)
		cMain.ensureTinyLFU()

		fPeer := &File{}
		peerCache = newGroupedFrameCache(fPeer, entries, frameBytes*2, 0, sharedBudget)
		fPeer.groupedFrameCache.Store(peerCache)
		peerCache.ensureTinyLFU()

		offsets := groupedCacheOffsets(frameBytes)
		raw := bytes.Repeat([]byte("P"), frameBytes)
		dst := make([]byte, 0, frameBytes)

		var shard0Keys []int64
		for id := 1; len(shard0Keys) < 3; id++ {
			start := cb122FrameStart(id)
			if int(groupedFrameCacheHash(start, false)&uint64(len(cMain.shards)-1)) == 0 {
				shard0Keys = append(shard0Keys, start)
			}
		}
		for _, k := range shard0Keys {
			if !cMain.store(k, false, 1, offsets, append([]byte(nil), raw...), false) {
				t.Fatalf("store shard0 key %d failed", k)
			}
		}
		peerHot := cb122FrameStart(999)
		if !peerCache.store(peerHot, false, 1, offsets, append([]byte(nil), raw...), false) {
			t.Fatalf("store peerHot failed")
		}
		for rep := 0; rep < 64; rep++ {
			for _, k := range shard0Keys {
				_, _, _, _ = fMain.groupedFrameCacheReadTo(k, false, 1, &offsets, frameBytes, 0, dst)
			}
			_, _, _, _ = fPeer.groupedFrameCacheReadTo(peerHot, false, 1, &offsets, frameBytes, 0, dst)
		}

		var coldShard0 int64
		for id := 50000; id < 60000; id++ {
			start := cb122FrameStart(id)
			if int(groupedFrameCacheHash(start, false)&uint64(len(cMain.shards)-1)) == 0 {
				coldShard0 = start
				break
			}
		}
		if coldShard0 == 0 {
			t.Fatal("failed to find cold shard0 key")
		}
		if admitted := cMain.store(coldShard0, false, 1, offsets, append([]byte(nil), raw...), false); admitted {
			t.Fatalf("expected cold scan key to be rejected by TinyLFU against hot local victim")
		}
		if got := peerEvictCalls.Load(); got != 0 {
			t.Fatalf("TinyLFU-rejected scan invoked peer eviction callback %d times, want 0", got)
		}
		if _, _, err, hit := fPeer.groupedFrameCacheReadTo(peerHot, false, 1, &offsets, frameBytes, 0, dst); err != nil || !hit {
			t.Fatalf("peer hot frame was evicted by TinyLFU-rejected scan miss! hit=%v err=%v", hit, err)
		}
	})

	t.Run("MultiVictimBudgetRejectionLeavesFirstResidentIntact", func(t *testing.T) {
		const smallBytes = 1024
		const largeBytes = 2048
		// Budget holds exactly 2 small frames (2048 B); admitting a 2048 B cold
		// frame requires evicting BOTH residents in shard 0.
		f := newTestGroupedCacheFile(8, largeBytes*2, int64(2*smallBytes))
		c := f.ensureGroupedFrameCache()
		c.ensureTinyLFU()
		smallOffsets := groupedCacheOffsets(smallBytes)
		largeOffsets := groupedCacheOffsets(largeBytes)
		dst := make([]byte, 0, largeBytes)

		var shard0Keys []int64
		for id := 1; len(shard0Keys) < 3; id++ {
			start := cb122FrameStart(id)
			if int(groupedFrameCacheHash(start, false)&uint64(len(c.shards)-1)) == 0 {
				shard0Keys = append(shard0Keys, start)
			}
		}
		// Victim 0 is cold (freq 1); Victim 1 is hot (freq ~15).
		if !c.store(shard0Keys[0], false, 1, smallOffsets, bytes.Repeat([]byte("C"), smallBytes), false) {
			t.Fatal("store cold resident failed")
		}
		if !c.store(shard0Keys[1], false, 1, smallOffsets, bytes.Repeat([]byte("H"), smallBytes), false) {
			t.Fatal("store hot resident failed")
		}
		for rep := 0; rep < 64; rep++ {
			_, _, _, _ = f.groupedFrameCacheReadTo(shard0Keys[1], false, 1, &smallOffsets, smallBytes, 0, dst)
		}
		// Warm candidate slightly above victim 0 (freq ~3) but well below victim 1.
		candHash := groupedFrameCacheHash(shard0Keys[2], false)
		sk := c.sketch.Load()
		for i := 0; i < 4; i++ {
			sk.increment(candHash)
		}
		// Candidate must be rejected (cannot displace hot victim 1), and cold
		// victim 0 must remain resident (not prematurely evicted!).
		if admitted := c.store(shard0Keys[2], false, 1, largeOffsets, bytes.Repeat([]byte("L"), largeBytes), false); admitted {
			t.Fatal("expected large candidate to be rejected against hot 2nd victim")
		}
		if _, _, err, hit := f.groupedFrameCacheReadTo(shard0Keys[0], false, 1, &smallOffsets, smallBytes, 0, dst); err != nil || !hit {
			t.Fatalf("first resident was prematurely evicted on multi-victim rejection! hit=%v err=%v", hit, err)
		}
		if _, _, err, hit := f.groupedFrameCacheReadTo(shard0Keys[1], false, 1, &smallOffsets, smallBytes, 0, dst); err != nil || !hit {
			t.Fatalf("hot second resident was evicted! hit=%v err=%v", hit, err)
		}
	})

	t.Run("AdmitFloorInvalidatedOnMembershipChange", func(t *testing.T) {
		const frameBytes = 1024
		f := newTestGroupedCacheFile(8, frameBytes*2, int64(8*frameBytes))
		c := f.ensureGroupedFrameCache()
		c.ensureTinyLFU()
		offsets := groupedCacheOffsets(frameBytes)
		raw := bytes.Repeat([]byte("F"), frameBytes)
		dst := make([]byte, 0, frameBytes)

		var shard0Keys []int64
		for id := 1; len(shard0Keys) < 5; id++ {
			start := cb122FrameStart(id)
			if int(groupedFrameCacheHash(start, false)&uint64(len(c.shards)-1)) == 0 {
				shard0Keys = append(shard0Keys, start)
			}
		}
		for _, k := range shard0Keys[:4] {
			if !c.store(k, false, 1, offsets, raw, false) {
				t.Fatalf("store %d failed", k)
			}
			for rep := 0; rep < 64; rep++ {
				_, _, _, _ = f.groupedFrameCacheReadTo(k, false, 1, &offsets, frameBytes, 0, dst)
			}
		}
		_ = c.store(shard0Keys[4], false, 1, offsets, raw, false)
		if freed := c.tryEvictOldestFromShard(0); freed == 0 {
			t.Fatal("expected tryEvictOldestFromShard(0) to free a frame")
		}
		if got := c.shards[0].admitFloor.Load(); got != 0 {
			t.Fatalf("admitFloor after peer eviction = %d, want 0", got)
		}
	})

	t.Run("PartialBudgetDeficitOnlyEvictsRequiredLocalVictims", func(t *testing.T) {
		const smallBytes = 1024
		const largeBytes = 2048
		// Budget = 3072 B with 2 x 1024 B residents -> 1024 B already free!
		// Admitting a 2048 B candidate has deficit = 1024 B (needs ONLY 1 local
		// victim, not 2!), so the hot 2nd resident must NOT block admission.
		f := newTestGroupedCacheFile(8, largeBytes*2, int64(3*smallBytes))
		c := f.ensureGroupedFrameCache()
		c.ensureTinyLFU()
		smallOffsets := groupedCacheOffsets(smallBytes)
		largeOffsets := groupedCacheOffsets(largeBytes)
		dst := make([]byte, 0, largeBytes)

		var shard0Keys []int64
		for id := 1; len(shard0Keys) < 3; id++ {
			start := cb122FrameStart(id)
			if int(groupedFrameCacheHash(start, false)&uint64(len(c.shards)-1)) == 0 {
				shard0Keys = append(shard0Keys, start)
			}
		}
		if !c.store(shard0Keys[0], false, 1, smallOffsets, bytes.Repeat([]byte("C"), smallBytes), false) {
			t.Fatal("store cold resident failed")
		}
		if !c.store(shard0Keys[1], false, 1, smallOffsets, bytes.Repeat([]byte("H"), smallBytes), false) {
			t.Fatal("store hot resident failed")
		}
		for rep := 0; rep < 64; rep++ {
			_, _, _, _ = f.groupedFrameCacheReadTo(shard0Keys[1], false, 1, &smallOffsets, smallBytes, 0, dst)
		}
		candHash := groupedFrameCacheHash(shard0Keys[2], false)
		sk := c.sketch.Load()
		for i := 0; i < 4; i++ {
			sk.increment(candHash)
		}
		if admitted := c.store(shard0Keys[2], false, 1, largeOffsets, bytes.Repeat([]byte("L"), largeBytes), false); !admitted {
			t.Fatal("expected large candidate to be admitted by evicting only cold resident (deficit=1024B)")
		}
		if _, _, err, hit := f.groupedFrameCacheReadTo(shard0Keys[1], false, 1, &smallOffsets, smallBytes, 0, dst); err != nil || !hit {
			t.Fatalf("hot resident should remain cached when deficit needed only 1 victim: hit=%v err=%v", hit, err)
		}
	})

	t.Run("PinnedCOWFrameAndHotLocalResidentDoesNotPeerEvict", func(t *testing.T) {
		const frameBytes = 1024
		var peerEvictCalls atomic.Int64
		var peerCache *groupedFrameCache
		sharedBudget := newGroupedFrameCacheBudgetWithEvict(int64(3*frameBytes), func(exclude *groupedFrameCache, _ int) bool {
			peerEvictCalls.Add(1)
			if peerCache == nil || peerCache == exclude {
				return false
			}
			for i := range peerCache.shards {
				if peerCache.tryEvictOldestFromShard(i) > 0 {
					return true
				}
			}
			return false
		})
		fMain := &File{}
		cMain := newGroupedFrameCache(fMain, 8, frameBytes*2, 0, sharedBudget)
		fMain.groupedFrameCache.Store(cMain)
		cMain.ensureTinyLFU()

		fPeer := &File{}
		peerCache = newGroupedFrameCache(fPeer, 8, frameBytes*2, 0, sharedBudget)
		fPeer.groupedFrameCache.Store(peerCache)
		peerCache.ensureTinyLFU()

		offsets := groupedCacheOffsets(frameBytes)
		dst := make([]byte, 0, frameBytes)

		var shard0Keys []int64
		for id := 1; len(shard0Keys) < 3; id++ {
			start := cb122FrameStart(id)
			if int(groupedFrameCacheHash(start, false)&uint64(len(cMain.shards)-1)) == 0 {
				shard0Keys = append(shard0Keys, start)
			}
		}
		if !cMain.store(shard0Keys[0], false, 1, offsets, bytes.Repeat([]byte("B"), frameBytes), false) {
			t.Fatal("store pinned cold frame failed")
		}
		if !cMain.store(shard0Keys[1], false, 1, offsets, bytes.Repeat([]byte("H"), frameBytes), false) {
			t.Fatal("store hot local frame failed")
		}
		peerHot := cb122FrameStart(888)
		if !peerCache.store(peerHot, false, 1, offsets, bytes.Repeat([]byte("P"), frameBytes), false) {
			t.Fatal("store peerHot failed")
		}
		// Simulate an active COW borrow on shard0Keys[0] so evicting it reclaims 0 bytes.
		s0 := &cMain.shards[0]
		s0.mu.Lock()
		var pinnedBuf *groupedFrameRawBuf
		for i := range s0.slots {
			if s0.slots[i].valid && s0.slots[i].start == shard0Keys[0] {
				pinnedBuf = s0.slots[i].buf
				pinnedBuf.refs.Add(1)
				break
			}
		}
		s0.mu.Unlock()
		if pinnedBuf == nil {
			t.Fatal("expected non-nil buf for shard0Keys[0]")
		}
		defer pinnedBuf.refs.Add(-1)

		for rep := 0; rep < 64; rep++ {
			_, _, _, _ = fMain.groupedFrameCacheReadTo(shard0Keys[1], false, 1, &offsets, frameBytes, 0, dst)
		}
		// Candidate is warmer than pinned cold slot (freq ~4) but colder than hot local slot (freq ~15).
		sk := cMain.sketch.Load()
		candHash := groupedFrameCacheHash(shard0Keys[2], false)
		for i := 0; i < 4; i++ {
			sk.increment(candHash)
		}
		// Because pinned slot yields 0 reclaimable bytes, planner must also
		// check hot local resident and reject WITHOUT calling peer eviction!
		if admitted := cMain.store(shard0Keys[2], false, 1, offsets, bytes.Repeat([]byte("C"), frameBytes), false); admitted {
			t.Fatal("expected rejection against hot local resident when cold slot is COW-pinned")
		}
		if got := peerEvictCalls.Load(); got != 0 {
			t.Fatalf("peerEvictCalls=%d, want 0 when hot local resident rejects candidate", got)
		}
		if _, _, err, hit := fPeer.groupedFrameCacheReadTo(peerHot, false, 1, &offsets, frameBytes, 0, dst); err != nil || !hit {
			t.Fatalf("peer hot frame evicted: hit=%v err=%v", hit, err)
		}
	})

	t.Run("ClockSecondChanceRefClearInMultiVictimPlan", func(t *testing.T) {
		const smallBytes = 1024
		const largeBytes = 2048
		// 2 x 1024 B cold residents both with ref=true; candidate is warmer
		// (freq ~5) and needs both slots (2048 B). Pass 0 skips ref=true,
		// Pass 1 evaluates effRef=false (matching clockVictimLocked) so admission
		// succeeds instead of permanently rejecting on ref=true!
		f := newTestGroupedCacheFile(8, largeBytes*2, int64(2*smallBytes))
		c := f.ensureGroupedFrameCache()
		c.ensureTinyLFU()
		smallOffsets := groupedCacheOffsets(smallBytes)
		largeOffsets := groupedCacheOffsets(largeBytes)
		dst := make([]byte, 0, largeBytes)

		var shard0Keys []int64
		for id := 1; len(shard0Keys) < 3; id++ {
			start := cb122FrameStart(id)
			if int(groupedFrameCacheHash(start, false)&uint64(len(c.shards)-1)) == 0 {
				shard0Keys = append(shard0Keys, start)
			}
		}
		for _, k := range shard0Keys[:2] {
			if !c.store(k, false, 1, smallOffsets, bytes.Repeat([]byte("R"), smallBytes), false) {
				t.Fatalf("store %d failed", k)
			}
			// Single hit sets ref=true with low TinyLFU frequency (~1-2).
			_, _, _, _ = f.groupedFrameCacheReadTo(k, false, 1, &smallOffsets, smallBytes, 0, dst)
		}
		sk := c.sketch.Load()
		candHash := groupedFrameCacheHash(shard0Keys[2], false)
		for i := 0; i < 6; i++ {
			sk.increment(candHash)
		}
		if admitted := c.store(shard0Keys[2], false, 1, largeOffsets, bytes.Repeat([]byte("W"), largeBytes), false); !admitted {
			t.Fatal("expected warmer candidate to admit via CLOCK Pass 1 (effRef=false) across ref=true residents")
		}
	})

	t.Run("GenerationTaggedAdmitFloorBypassedOnAging", func(t *testing.T) {
		const frameBytes = 1024
		f := newTestGroupedCacheFile(8, frameBytes*2, int64(8*frameBytes))
		c := f.ensureGroupedFrameCache()
		sk := c.ensureTinyLFU()
		offsets := groupedCacheOffsets(frameBytes)
		dst := make([]byte, 0, frameBytes)

		var shard0Keys []int64
		for id := 1; len(shard0Keys) < 5; id++ {
			start := cb122FrameStart(id)
			if int(groupedFrameCacheHash(start, false)&uint64(len(c.shards)-1)) == 0 {
				shard0Keys = append(shard0Keys, start)
			}
		}
		for _, k := range shard0Keys[:4] {
			if !c.store(k, false, 1, offsets, bytes.Repeat([]byte("G"), frameBytes), false) {
				t.Fatalf("store %d failed", k)
			}
			for rep := 0; rep < 32; rep++ {
				_, _, _, _ = f.groupedFrameCacheReadTo(k, false, 1, &offsets, frameBytes, 0, dst)
			}
		}
		// Trigger a rejection so shard 0 records a generation-tagged admitFloor.
		_ = c.store(shard0Keys[4], false, 1, offsets, bytes.Repeat([]byte("X"), frameBytes), false)
		packedBefore := c.shards[0].admitFloor.Load()
		genBefore := sk.gen.Load()
		if (packedBefore & 0xF) < 2 {
			t.Fatalf("expected non-trivial admitFloor before aging, got packed=%#x", packedBefore)
		}
		if (packedBefore >> 4) != genBefore {
			t.Fatalf("admitFloor gen=%d want %d", packedBefore>>4, genBefore)
		}
		// Aging bumps sk.gen by 2 (odd -> even), invalidating packedBefore in O(1)
		// without needing a cross-shard clear sweep.
		sk.halve()
		genAfter := sk.gen.Load()
		if genAfter != genBefore+2 {
			t.Fatalf("sk.gen after halve = %d, want %d", genAfter, genBefore+2)
		}
		if (packedBefore >> 4) == genAfter {
			t.Fatalf("stale packed admitFloor still matches new generation %d", genAfter)
		}
	})
}

func groupedCacheMultiRecordFixture(k, recBytes int, tag byte) ([MaxFrameK + 1]uint32, []byte) {
	var offsets [MaxFrameK + 1]uint32
	raw := make([]byte, k*recBytes)
	for i := 0; i < k; i++ {
		offsets[i] = uint32(i * recBytes)
		start := i * recBytes
		for j := 0; j < recBytes; j++ {
			raw[start+j] = byte((int(tag) + i*7 + j) & 0xff)
		}
	}
	offsets[k] = uint32(k * recBytes)
	return offsets, raw
}

func TestGroupedFrameCacheTinyLFU_MultiRecordScanWindowPreservesHotResidents(t *testing.T) {
	const (
		entries  = 64
		recBytes = 64
		hotK     = 4
		scanK    = 8
		hotRaw   = hotK * recBytes  // 256B
		scanRaw  = scanK * recBytes // 512B
	)
	// Byte budget holds 64 * 512B so we test both capacity and byte invariants.
	f := newTestGroupedCacheFile(entries, scanRaw*2, int64(entries*scanRaw))
	c := f.ensureGroupedFrameCache()
	if c.windowCap != groupedFrameScanWindowMaxSlots {
		t.Fatalf("windowCap=%d, want %d for entries=%d", c.windowCap, groupedFrameScanWindowMaxSlots, entries)
	}
	sk := c.ensureTinyLFU()
	dst := make([]byte, 0, recBytes)

	// 1. Fill main cache with 64 hot multi-record frames (4 per shard across 16 shards).
	hotOffsets, _ := groupedCacheMultiRecordFixture(hotK, recBytes, 'H')
	hotKeys := make([]int64, 0, entries)
	perShard := make([]int, len(c.shards))
	for id := 1; len(hotKeys) < entries; id++ {
		start := cb122FrameStart(id)
		si := int(groupedFrameCacheHash(start, false) & uint64(len(c.shards)-1))
		if perShard[si] >= c.shards[si].cap {
			continue
		}
		perShard[si]++
		hotKeys = append(hotKeys, start)
		_, raw := groupedCacheMultiRecordFixture(hotK, recBytes, byte(id))
		if !c.store(start, false, hotK, hotOffsets, raw, false) {
			t.Fatalf("initial hot store %d failed", id)
		}
	}
	// Warm each hot key directly in TinyLFU + main cache hits so residents have
	// clear hot frequency before the sequential scan starts.
	for _, k := range hotKeys {
		h := groupedFrameCacheHash(k, false)
		for j := 0; j < 14; j++ {
			sk.increment(h)
		}
		if _, _, err, hit := f.groupedFrameCacheReadTo(k, false, hotK, &hotOffsets, hotRaw, 0, dst); err != nil || !hit {
			t.Fatalf("hot warmup read %d failed: hit=%v err=%v", k, hit, err)
		}
	}
	if c.windowHasEntries.Load() {
		t.Fatal("scan window should be empty before any TinyLFU rejection")
	}

	// 2. Verify k == 1 cold scan stays rejected and NEVER populates the scan window.
	k1Offsets := groupedCacheOffsets(recBytes)
	for id := 10000; id < 10020; id++ {
		start := cb122FrameStart(id)
		if admitted := c.store(start, false, 1, k1Offsets, bytes.Repeat([]byte("S"), recBytes), false); admitted {
			t.Fatalf("cold k=1 scan frame %d unexpectedly admitted", id)
		}
	}
	if c.windowHasEntries.Load() {
		t.Fatal("k=1 rejections must never populate scan window")
	}

	// 2b. Verify 1-hit random k=8 reads (distinct frames, 1 sub-record each,
	//     like random_read / random_read_parallel) NEVER populate the scan
	//     window or disturb hot main-cache residents!
	scanOffsets, _ := groupedCacheMultiRecordFixture(scanK, recBytes, 'X')
	for id := 15000; id < 15100; id++ {
		start := cb122FrameStart(id)
		_, raw := groupedCacheMultiRecordFixture(scanK, recBytes, byte(id))
		if _, _, err, hit := f.groupedFrameCacheReadTo(start, false, scanK, &scanOffsets, scanRaw, 0, dst); err != nil || hit {
			t.Fatalf("random k=8 frame %d: hit=%v err=%v, want miss", id, hit, err)
		}
		_ = c.store(start, false, scanK, scanOffsets, raw, false)
	}
	if c.windowHasEntries.Load() || c.scanModeBudget.Load() != 0 {
		t.Fatalf("1-hit random k=8 reads must bypass scan window: windowHasEntries=%v scanModeBudget=%d",
			c.windowHasEntries.Load(), c.scanModeBudget.Load())
	}

	// 3. Run a 200-frame sequential scan over k=8 grouped frames (reading subIndex 0..7).
	//    Frame 0 proves intra-frame reuse on subIndex 1 (2nd touch -> scan window,
	//    subIndex 2 hit latches scan mode); frames 1..199 admit immediately on
	//    subIndex 0 and hit all 7 remaining sub-records without polluting TinyLFU!
	intraHits := 0
	windowFrames := 0
	const scanFrames = 200
	for i := 0; i < scanFrames; i++ {
		start := cb122FrameStart(20000 + i)
		_, raw := groupedCacheMultiRecordFixture(scanK, recBytes, byte(i))
		startSub := 1
		if _, _, err, hit := f.groupedFrameCacheReadTo(start, false, scanK, &scanOffsets, scanRaw, 0, dst); err != nil || hit {
			t.Fatalf("scan frame %d sub 0: hit=%v err=%v, want miss", i, hit, err)
		}
		admitted := c.store(start, false, scanK, scanOffsets, raw, false)
		if !admitted {
			if i != 0 {
				t.Fatalf("scan frame %d (k=%d) rejected by scan window while in scan mode!", i, scanK)
			}
			// First scan frame arms scanRecentRejected on subIndex 0 and admits
			// on subIndex 1 (2nd touch), then subIndex 2 hit latches scan mode.
			if _, _, err, hit := f.groupedFrameCacheReadTo(start, false, scanK, &scanOffsets, scanRaw, 1, dst); err != nil || hit {
				t.Fatalf("scan frame 0 sub 1: hit=%v err=%v, want 2nd-touch miss", hit, err)
			}
			if !c.store(start, false, scanK, scanOffsets, raw, false) {
				t.Fatal("scan frame 0 sub 1 (2nd touch) rejected by scan window!")
			}
			startSub = 2
		}
		inWindow := false
		c.windowMu.Lock()
		for wi := 0; wi < c.windowCap; wi++ {
			if c.windowSlots[wi].valid && c.windowSlots[wi].start == start && !c.windowSlots[wi].verifyCRC {
				inWindow = true
				break
			}
		}
		c.windowMu.Unlock()
		if inWindow {
			windowFrames++
		}
		estBefore := sk.estimate(groupedFrameCacheHash(start, false))
		for sub := startSub; sub < scanK; sub++ {
			got, _, err, hit := f.groupedFrameCacheReadTo(start, false, scanK, &scanOffsets, scanRaw, sub, dst)
			if err != nil || !hit {
				t.Fatalf("scan frame %d sub %d: hit=%v err=%v, want scan-window hit", i, sub, hit, err)
			}
			want := raw[scanOffsets[sub]:scanOffsets[sub+1]]
			if !bytes.Equal(got, want) {
				t.Fatalf("scan frame %d sub %d payload mismatch", i, sub)
			}
			intraHits++
		}
		// Window hits must NOT inflate TinyLFU frequency for 1-pass scan frames.
		if inWindow {
			if estAfter := sk.estimate(groupedFrameCacheHash(start, false)); estAfter > estBefore {
				t.Fatalf("scan frame %d inflated TinyLFU estimate from %d to %d after window hits", i, estBefore, estAfter)
			}
		}
	}
	if windowFrames < scanFrames*9/10 {
		t.Fatalf("windowFrames=%d/%d, want >= %d", windowFrames, scanFrames, scanFrames*9/10)
	}
	wantIntraHits := (scanK - 2) + (scanFrames-1)*(scanK-1)
	if intraHits < wantIntraHits {
		t.Fatalf("intraHits=%d, want >= %d", intraHits, wantIntraHits)
	}

	// 4. Verify strict capacity & byte budget invariants.
	st := c.stats()
	if st.Entries > c.capacity {
		t.Fatalf("Entries=%d exceeded Capacity=%d", st.Entries, c.capacity)
	}
	if st.RetainedBytes > st.BudgetBytes {
		t.Fatalf("RetainedBytes=%d exceeded BudgetBytes=%d", st.RetainedBytes, st.BudgetBytes)
	}
	if !c.windowHasEntries.Load() {
		t.Fatal("expected scan window to have entries after k=8 scan")
	}

	// 5. Verify hot main-cache residents survived the 200-frame sequential scan:
	//    at most windowCap=8 bootstrap slots plus any CMS-collision main admissions
	//    (scanFrames - windowFrames) may displace hot main residents.
	hotSurvived := 0
	for _, k := range hotKeys {
		if _, _, err, hit := f.groupedFrameCacheReadTo(k, false, hotK, &hotOffsets, hotRaw, 0, dst); err == nil && hit {
			hotSurvived++
		}
	}
	mainAdmitted := scanFrames - windowFrames
	minExpected := entries - c.windowCap - mainAdmitted
	if hotSurvived < minExpected {
		t.Fatalf("hot residents survived=%d/%d, want >= %d (windowCap=%d, mainAdmitted=%d)", hotSurvived, entries, minExpected, c.windowCap, mainAdmitted)
	}

	// 6. clear() must drain both main shards and scan window cleanly.
	c.clear()
	stAfter := c.stats()
	if stAfter.Entries != 0 || stAfter.RetainedBytes != 0 || c.windowHasEntries.Load() {
		t.Fatalf("after clear(): entries=%d retained=%d windowHasEntries=%v, want all 0/false",
			stAfter.Entries, stAfter.RetainedBytes, c.windowHasEntries.Load())
	}
}

func TestGroupedFrameCacheTinyLFU_ScanWindowCOWPinAndConcurrentRace(t *testing.T) {
	const (
		entries  = 16 // windowCap == 4
		recBytes = 64
		k        = 4
		rawBytes = k * recBytes
	)
	f := newTestGroupedCacheFile(entries, rawBytes*2, int64(entries*rawBytes))
	c := f.ensureGroupedFrameCache()
	if c.windowCap != 4 {
		t.Fatalf("windowCap=%d, want 4 for entries=%d", c.windowCap, entries)
	}
	c.ensureTinyLFU()
	offsets, _ := groupedCacheMultiRecordFixture(k, recBytes, 'C')
	dst := make([]byte, 0, recBytes)

	// Fill shard 0 with 4 hot COW-verified entries (verifyCRC=true) so cold
	// shard-0 COW frames are rejected by main TinyLFU and routed to scan window.
	limits := COWReadLimits{MaxRecordBytes: 4096, MaxRawBytes: 4096, MaxValueBytes: 4096}
	makeShape := func(start int64) COWRecordShape {
		return COWRecordShape{
			RecordBytes: uint64(rawBytes + headerWithoutCRC + 4),
			RawBytes:    rawBytes,
			ValueBytes:  recBytes,
			Compressed:  true,
			Codec:       BlockCodecSnappy,
			frame:       FrameHeader{K: k},
			limits:      limits,
			valid:       true,
		}
	}
	var shard0Hot []int64
	for id := 1; len(shard0Hot) < c.shards[0].cap; id++ {
		start := cb122FrameStart(id)
		if int(groupedFrameCacheHash(start, true)&uint64(len(c.shards)-1)) != 0 {
			continue
		}
		shard0Hot = append(shard0Hot, start)
		_, raw := groupedCacheMultiRecordFixture(k, recBytes, byte(id))
		if !c.storeCOWVerified(start, makeShape(start), offsets, raw, false) {
			t.Fatalf("storeCOWVerified hot %d failed", id)
		}
	}
	for rep := 0; rep < 32; rep++ {
		for _, start := range shard0Hot {
			ptr := page.ValuePtr{Offset: uint64(start + 4), Length: page.ValuePtrMarkGrouped(uint32(rawBytes+headerWithoutCRC), 0)}
			if _, hit := c.readCOWVerified(ptr, limits, nil, dst, true, false); !hit {
				t.Fatalf("warmup readCOWVerified %d missed", start)
			}
		}
	}

	// Find a cold shard-0 start and store it as COW-verified (k=4 -> scan window).
	var winStart int64
	for id := 5000; id < 6000; id++ {
		start := cb122FrameStart(id)
		if int(groupedFrameCacheHash(start, true)&uint64(len(c.shards)-1)) == 0 {
			winStart = start
			break
		}
	}
	if winStart == 0 {
		t.Fatal("failed to find cold shard-0 key")
	}
	_, winRaw := groupedCacheMultiRecordFixture(k, recBytes, 'W')
	// 1st touch records in scanRecentRejected; 2nd touch admits into scan window.
	if c.storeCOWVerified(winStart, makeShape(winStart), offsets, winRaw, false) {
		t.Fatal("expected 1st touch of cold k=4 COW frame to arm recent-rejected filter")
	}
	if !c.storeCOWVerified(winStart, makeShape(winStart), offsets, winRaw, false) {
		t.Fatal("expected 2nd touch of cold k=4 COW frame to be stored in scan window")
	}
	if !c.windowHasEntries.Load() {
		t.Fatal("expected windowHasEntries=true after scan-window COW store")
	}

	// Verify readCOWVerified, pinCOWVerified/readCOWVerifiedBorrowed, readBatchAppend,
	// and readByOffsetTo ALL hit the scan-window entry accurately!
	ptr1 := page.ValuePtr{Offset: uint64(winStart + 4), Length: page.ValuePtrMarkGrouped(uint32(rawBytes+headerWithoutCRC), 1)}
	wantSub1 := append([]byte(nil), winRaw[offsets[1]:offsets[2]]...)
	if got, hit := c.readCOWVerified(ptr1, limits, nil, dst, true, false); !hit || !bytes.Equal(got, wantSub1) {
		t.Fatalf("readCOWVerified scan-window hit=%v len=%d, want hit=true payload match", hit, len(got))
	}
	var borrowedCopy []byte
	handled, err := c.readCOWVerifiedBorrowed(ptr1, limits, nil, func(v []byte) error {
		borrowedCopy = append([]byte(nil), v...)
		return nil
	})
	if err != nil || !handled || !bytes.Equal(borrowedCopy, wantSub1) {
		t.Fatalf("readCOWVerifiedBorrowed scan-window handled=%v err=%v", handled, err)
	}
	batchDst := make([][]byte, 2)
	ptr2 := page.ValuePtr{Offset: uint64(winStart + 4), Length: page.ValuePtrMarkGrouped(uint32(rawBytes+headerWithoutCRC), 2)}
	if hit, err := c.readBatchAppend(winStart, true, k, &offsets, rawBytes, []page.ValuePtr{ptr1, ptr2}, batchDst, f); err != nil || !hit {
		t.Fatalf("readBatchAppend scan-window hit=%v err=%v", hit, err)
	}
	if !bytes.Equal(batchDst[0], wantSub1) || !bytes.Equal(batchDst[1], winRaw[offsets[2]:offsets[3]]) {
		t.Fatal("readBatchAppend scan-window payload mismatch")
	}
	if got, _, err, hit := c.readByOffsetTo(winStart, false, ptr1, 1, dst, f); err != nil || !hit || !bytes.Equal(got, wantSub1) {
		t.Fatalf("readByOffsetTo scan-window hit=%v err=%v", hit, err)
	}

	// Verify pinning a scan-window frame keeps its raw buffer alive across eviction.
	pinnedVal, pinnedBuf, hit := c.pinCOWVerified(ptr1, limits, nil)
	if !hit || pinnedBuf == nil {
		t.Fatalf("pinCOWVerified scan-window hit=%v buf=%v", hit, pinnedBuf)
	}
	// Evict via clear() while pinned -> buffer must stay charged & valid until releaseRawBuf!
	c.clear()
	if got := c.retained(); got != rawBytes {
		t.Fatalf("retained=%d immediately after clear() while pinned, want %d", got, rawBytes)
	}
	if !bytes.Equal(pinnedVal, wantSub1) {
		t.Fatal("pinned scan-window slice corrupted after clear()")
	}
	c.releaseRawBuf(pinnedBuf, false)
	if got := c.retained(); got != 0 {
		t.Fatalf("retained=%d after unpin+clear, want 0", got)
	}

	// Verify tryEvictOldestFromShard(0) falls back to evicting scan-window entries
	// when main shard 0 is empty (shared-budget peer eviction safety).
	_ = c.storeScanWindow(winStart, true, uint32(rawBytes+headerWithoutCRC), k, offsets, append([]byte(nil), winRaw...), false, true, makeShape(winStart))
	if !c.storeScanWindow(winStart, true, uint32(rawBytes+headerWithoutCRC), k, offsets, append([]byte(nil), winRaw...), false, true, makeShape(winStart)) {
		t.Fatal("storeScanWindow failed on 2nd touch")
	}
	if freed := c.tryEvictOldestFromShard(0); freed != rawBytes {
		t.Fatalf("tryEvictOldestFromShard(0) scan-window fallback freed=%d, want %d", freed, rawBytes)
	}
	if c.windowHasEntries.Load() || c.retained() != 0 {
		t.Fatalf("after peer window eviction: windowHasEntries=%v retained=%d", c.windowHasEntries.Load(), c.retained())
	}

	// Heavy concurrent -race stress across readers, writers, COW pins, peer evicts, and clear().
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			localDst := make([]byte, 0, recBytes)
			for i := 0; i < 400; i++ {
				id := 1 + ((gid*37 + i) % 48)
				start := cb122FrameStart(id)
				ptr := page.ValuePtr{Offset: uint64(start + 4), Length: page.ValuePtrMarkGrouped(uint32(rawBytes+headerWithoutCRC), uint8(i%k))}
				switch i % 6 {
				case 0:
					_, raw := groupedCacheMultiRecordFixture(k, recBytes, byte(id))
					_ = c.storeCOWVerified(start, makeShape(start), offsets, raw, false)
				case 1:
					_, _, _, _ = f.groupedFrameCacheReadTo(start, true, k, &offsets, rawBytes, i%k, localDst)
				case 2:
					_, _ = c.readCOWVerified(ptr, limits, nil, localDst, true, false)
				case 3:
					_, _ = c.readCOWVerifiedBorrowed(ptr, limits, nil, func(v []byte) error {
						if len(v) != recBytes {
							return ErrCorrupt
						}
						return nil
					})
				case 4:
					_ = c.tryEvictOldestFromShard(i % len(c.shards))
				case 5:
					if i%60 == 5 {
						c.clear()
					}
				}
			}
		}(g)
	}
	wg.Wait()
	st := c.stats()
	if st.Entries > c.capacity {
		t.Fatalf("after concurrent stress: Entries=%d > Capacity=%d", st.Entries, c.capacity)
	}
	c.clear()
	if got := c.retained(); got != 0 {
		t.Fatalf("retained=%d after final clear(), want 0 (leaked buffer)", got)
	}
}

func TestGroupedFrameCacheTinyLFU_PeerEvictionReclaimsScanWindowFirstAndNeverTrapsBytes(t *testing.T) {
	const (
		entries  = 16
		recBytes = 64
		k        = 4
		rawBytes = k * recBytes
	)
	f := newTestGroupedCacheFile(entries, rawBytes*2, int64(entries*rawBytes))
	c := f.ensureGroupedFrameCache()
	offsets, mainRaw := groupedCacheMultiRecordFixture(k, recBytes, 'M')
	_, winRaw := groupedCacheMultiRecordFixture(k, recBytes, 'W')

	// Insert one hot main resident in shard 0.
	var mainStart int64
	for id := 1; id < 200; id++ {
		start := cb122FrameStart(id)
		if int(groupedFrameCacheHash(start, false)&uint64(len(c.shards)-1)) == 0 {
			mainStart = start
			break
		}
	}
	if mainStart == 0 {
		t.Fatal("failed to find shard-0 key")
	}
	if !c.store(mainStart, false, k, offsets, append([]byte(nil), mainRaw...), false) {
		t.Fatal("main store failed")
	}

	// Populate a scan-window frame via 2-touch admission.
	winStart := cb122FrameStart(9001)
	_ = c.storeScanWindow(winStart, false, 0, k, offsets, append([]byte(nil), winRaw...), false, false, COWRecordShape{})
	if !c.storeScanWindow(winStart, false, 0, k, offsets, append([]byte(nil), winRaw...), false, false, COWRecordShape{}) {
		t.Fatal("expected 2nd-touch storeScanWindow to succeed")
	}
	if !c.windowHasEntries.Load() || c.mainLiveCount() != 1 {
		t.Fatalf("unexpected pre-evict state: windowHasEntries=%v mainLive=%d", c.windowHasEntries.Load(), c.mainLiveCount())
	}

	// First peer eviction on shard 0 must reclaim the cold scan-window frame
	// BEFORE touching the hot main resident.
	if freed := c.tryEvictOldestFromShard(0); freed != rawBytes {
		t.Fatalf("first peer eviction freed=%d, want %d", freed, rawBytes)
	}
	if c.windowHasEntries.Load() {
		t.Fatal("expected cold scan-window entry to be reclaimed before main resident")
	}
	if c.mainLiveCount() != 1 {
		t.Fatalf("mainLive=%d after reclaiming scan window, want 1", c.mainLiveCount())
	}

	// Second peer eviction reclaims the last main resident and leaves retained == 0
	// (zero trapped bytes that could make manager.evictGroupedFrameCacheBytesLocal spin).
	if freed := c.tryEvictOldestFromShard(0); freed != rawBytes {
		t.Fatalf("second peer eviction freed=%d, want %d", freed, rawBytes)
	}
	if c.mainLiveCount() != 0 || c.windowHasEntries.Load() || c.retained() != 0 {
		t.Fatalf("post-drain state: mainLive=%d windowHasEntries=%v retained=%d, want all 0/false",
			c.mainLiveCount(), c.windowHasEntries.Load(), c.retained())
	}

	// Verify Manager.evictGroupedFrameCacheBytesLocal probes and reclaims a
	// file whose retained bytes live SOLELY in the scan window (mainLive == 0).
	_ = c.storeScanWindow(winStart, false, 0, k, offsets, append([]byte(nil), winRaw...), false, false, COWRecordShape{})
	if !c.storeScanWindow(winStart, false, 0, k, offsets, append([]byte(nil), winRaw...), false, false, COWRecordShape{}) {
		t.Fatal("expected 2nd-touch storeScanWindow on empty-main file to succeed")
	}
	if c.mainLiveCount() != 0 || !c.windowHasEntries.Load() || c.retained() != rawBytes {
		t.Fatalf("pre-manager-evict state: mainLive=%d windowHasEntries=%v retained=%d",
			c.mainLiveCount(), c.windowHasEntries.Load(), c.retained())
	}
	mgr := &Manager{files: map[uint32]*File{1: f}}
	if freed := mgr.evictGroupedFrameCacheBytesLocal(rawBytes); freed != rawBytes {
		t.Fatalf("evictGroupedFrameCacheBytesLocal on window-only file freed=%d, want %d", freed, rawBytes)
	}
	if c.windowHasEntries.Load() || c.retained() != 0 {
		t.Fatalf("post-manager-evict state: windowHasEntries=%v retained=%d, want false/0",
			c.windowHasEntries.Load(), c.retained())
	}
}

func TestGroupedFrameCacheTinyLFU_WindowHitsUseSeparateCounter(t *testing.T) {
	const (
		entries  = 16
		recBytes = 64
		k        = 4
		rawBytes = k * recBytes
	)
	f := newTestGroupedCacheFile(entries, rawBytes*2, int64(entries*rawBytes))
	c := f.ensureGroupedFrameCache()
	offsets, raw := groupedCacheMultiRecordFixture(k, recBytes, 'H')
	dst := make([]byte, 0, recBytes)

	winStart := cb122FrameStart(7777)
	_ = c.storeScanWindow(winStart, false, 0, k, offsets, append([]byte(nil), raw...), false, false, COWRecordShape{})
	if !c.storeScanWindow(winStart, false, 0, k, offsets, append([]byte(nil), raw...), false, false, COWRecordShape{}) {
		t.Fatal("expected 2nd-touch storeScanWindow to succeed")
	}

	var mainHitsBefore uint64
	for i := range c.hitStripes {
		mainHitsBefore += c.hitStripes[i].hits.Load()
	}
	totalBefore := c.totalHits()

	for sub := 0; sub < k; sub++ {
		if _, _, err, hit := f.groupedFrameCacheReadTo(winStart, false, k, &offsets, rawBytes, sub, dst); err != nil || !hit {
			t.Fatalf("scan-window read sub %d failed: hit=%v err=%v", sub, hit, err)
		}
	}

	var mainHitsAfter, windowHitsAfter uint64
	for i := range c.hitStripes {
		mainHitsAfter += c.hitStripes[i].hits.Load()
		windowHitsAfter += c.hitStripes[i].windowHits.Load()
	}
	if mainHitsAfter != mainHitsBefore {
		t.Fatalf("window hits polluted main hit counter: before=%d after=%d", mainHitsBefore, mainHitsAfter)
	}
	if windowHitsAfter != k {
		t.Fatalf("windowHits=%d, want %d", windowHitsAfter, k)
	}
	if got := c.totalHits() - totalBefore; got != k {
		t.Fatalf("totalHits delta=%d, want %d", got, k)
	}
}

func TestGroupedFrameCacheTinyLFU_ScanModeRequiresTwoConsecutiveWindowHits(t *testing.T) {
	const (
		entries  = 64
		recBytes = 64
		k        = 4
		rawBytes = k * recBytes
	)
	f := newTestGroupedCacheFile(entries, rawBytes*2, int64(entries*rawBytes))
	c := f.ensureGroupedFrameCache()
	offsets, raw := groupedCacheMultiRecordFixture(k, recBytes, 'L')
	dst := make([]byte, 0, recBytes)

	f1 := cb122FrameStart(30001)
	f2 := cb122FrameStart(30002)

	// Interleaved rejections of different frames must NOT admit into the scan window
	// because lastRejectedFP only admits consecutive same-frame rejections.
	if c.storeScanWindow(f1, false, 0, k, offsets, append([]byte(nil), raw...), false, false, COWRecordShape{}) {
		t.Fatal("1st rejection of f1 should not admit")
	}
	if c.storeScanWindow(f2, false, 0, k, offsets, append([]byte(nil), raw...), false, false, COWRecordShape{}) {
		t.Fatal("intervening rejection of f2 should not admit")
	}
	if c.storeScanWindow(f1, false, 0, k, offsets, append([]byte(nil), raw...), false, false, COWRecordShape{}) {
		t.Fatal("non-consecutive rejection of f1 after f2 should not admit")
	}
	if c.windowHasEntries.Load() {
		t.Fatal("interleaved rejections unexpectedly populated scan window")
	}

	// Consecutive 2nd rejection of f1 admits it into the scan window.
	if !c.storeScanWindow(f1, false, 0, k, offsets, append([]byte(nil), raw...), false, false, COWRecordShape{}) {
		t.Fatal("consecutive 2nd rejection of f1 should admit into scan window")
	}
	if c.scanModeBudget.Load() != 0 {
		t.Fatalf("scanModeBudget=%d immediately after admission, want 0", c.scanModeBudget.Load())
	}

	// A single stray window hit must NOT latch scanModeBudget.
	if _, _, err, hit := f.groupedFrameCacheReadTo(f1, false, k, &offsets, rawBytes, 0, dst); err != nil || !hit {
		t.Fatalf("1st window hit failed: hit=%v err=%v", hit, err)
	}
	if c.scanModeBudget.Load() != 0 {
		t.Fatalf("single window hit latched scanModeBudget=%d, want 0", c.scanModeBudget.Load())
	}
	if c.windowHitStreak.Load() != 1 {
		t.Fatalf("windowHitStreak=%d after 1st window hit, want 1", c.windowHitStreak.Load())
	}

	// An intervening cache miss must reset windowHitStreak back to 0.
	if _, _, err, hit := f.groupedFrameCacheReadTo(f2, false, k, &offsets, rawBytes, 0, dst); err != nil || hit {
		t.Fatalf("expected miss on f2: hit=%v err=%v", hit, err)
	}
	if c.windowHitStreak.Load() != 0 || c.scanModeBudget.Load() != 0 {
		t.Fatalf("miss did not reset streak: streak=%d budget=%d", c.windowHitStreak.Load(), c.scanModeBudget.Load())
	}

	// Two consecutive window hits (without an intervening miss) latch scanModeBudget.
	if _, _, err, hit := f.groupedFrameCacheReadTo(f1, false, k, &offsets, rawBytes, 1, dst); err != nil || !hit {
		t.Fatalf("window hit 1/2 failed: hit=%v err=%v", hit, err)
	}
	if c.scanModeBudget.Load() != 0 {
		t.Fatalf("scanModeBudget=%d after 1st post-miss window hit, want 0", c.scanModeBudget.Load())
	}
	if _, _, err, hit := f.groupedFrameCacheReadTo(f1, false, k, &offsets, rawBytes, 2, dst); err != nil || !hit {
		t.Fatalf("window hit 2/2 failed: hit=%v err=%v", hit, err)
	}
	if got := c.scanModeBudget.Load(); got != groupedFrameScanModeBurstCredits {
		t.Fatalf("scanModeBudget=%d after 2 consecutive window hits, want %d", got, groupedFrameScanModeBurstCredits)
	}

	// clear() resets scanModeBudget, windowHitStreak, and lastRejectedFP.
	c.clear()
	if c.scanModeBudget.Load() != 0 || c.windowHitStreak.Load() != 0 || c.lastRejectedFP.Load() != 0 {
		t.Fatalf("clear() did not reset scan-window latch state: budget=%d streak=%d lastFP=%d",
			c.scanModeBudget.Load(), c.windowHitStreak.Load(), c.lastRejectedFP.Load())
	}
}

func TestGroupedFrameCacheTinyLFU_MainLiveStripesMatchShardsConcurrent(t *testing.T) {
	const (
		entries  = 128
		recBytes = 64
		k        = 4
		rawBytes = k * recBytes
	)
	f := newTestGroupedCacheFile(entries, rawBytes*2, int64(entries*rawBytes/2))
	c := f.ensureGroupedFrameCache()
	offsets, _ := groupedCacheMultiRecordFixture(k, recBytes, 'S')

	assertStripesMatch := func(label string) {
		t.Helper()
		shardSum := 0
		for i := range c.shards {
			shardSum += int(c.shards[i].liveCount.Load())
		}
		if got := c.mainLiveCount(); got != shardSum {
			t.Fatalf("%s: mainLiveCount()=%d != sum(shard.liveCount)=%d", label, got, shardSum)
		}
	}

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(4000 + gid)))
			localDst := make([]byte, 0, recBytes)
			for i := 0; i < 500; i++ {
				id := 1 + rng.Intn(512)
				start := cb122FrameStart(id)
				switch i % 4 {
				case 0, 1:
					_, _, _, hit := f.groupedFrameCacheReadTo(start, false, k, &offsets, rawBytes, i%k, localDst)
					if !hit {
						_, raw := groupedCacheMultiRecordFixture(k, recBytes, byte(id))
						_ = c.store(start, false, k, offsets, raw, false)
					}
				case 2:
					_ = c.tryEvictOldestFromShard(rng.Intn(len(c.shards)))
				case 3:
					_ = c.mainLiveCount()
				}
			}
		}(g)
	}
	wg.Wait()
	assertStripesMatch("after 16-goroutine concurrent stress")

	c.clear()
	assertStripesMatch("after clear")
	if got := c.mainLiveCount(); got != 0 {
		t.Fatalf("mainLiveCount()=%d after clear, want 0", got)
	}
}
