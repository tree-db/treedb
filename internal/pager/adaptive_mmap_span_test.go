package pager

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/iterator"
)

func countIssuedMappings(p *Pager) int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	count := 0
	for _, m := range p.mappings {
		if m.issued {
			count++
		}
	}
	return count
}

func TestAdaptiveMmapSpanCoalescing_GrowAndReopen(t *testing.T) {
	if !nativePartialMappingSupported() {
		t.Skip("adaptive mmap span coalescing requires native partial mapping support")
	}

	const chunkSize = int64(256 << 10)
	dir := t.TempDir()
	path := filepath.Join(dir, "index.db")

	p, err := Open(path, chunkSize)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// Small DB starts at 1 chunk (256 KiB).
	if _, err := p.Alloc(1); err != nil {
		_ = p.Close()
		t.Fatalf("Alloc(1): %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		_ = p.Close()
		t.Fatalf("Stat initial: %v", err)
	}
	if info.Size() != chunkSize {
		_ = p.Close()
		t.Fatalf("initial file size=%d want %d", info.Size(), chunkSize)
	}
	if got := countIssuedMappings(p); got != 1 {
		_ = p.Close()
		t.Fatalf("initial issued mappings=%d want 1", got)
	}

	// Grow incrementally past 4 MiB up to exactly 12 MiB (3072 pages = 48 chunks of 256 KiB).
	const totalPages = (12 << 20) / page.PageSize
	pagesPerChunk := int(chunkSize / page.PageSize)
	for int(p.PageCount()) < totalPages {
		n := pagesPerChunk
		if rem := totalPages - int(p.PageCount()); rem < n {
			n = rem
		}
		start, err := p.Alloc(n)
		if err != nil {
			_ = p.Close()
			t.Fatalf("Alloc(%d): %v", n, err)
		}
		buf, err := p.GetForWrite(start)
		if err != nil {
			_ = p.Close()
			t.Fatalf("GetForWrite(%d): %v", start, err)
		}
		binary.LittleEndian.PutUint64(buf[:8], start)
	}

	if err := p.Sync(); err != nil {
		_ = p.Close()
		t.Fatalf("Sync: %v", err)
	}

	// Growth from 0..4 MiB uses <=16 mappings; 4..12 MiB uses 2 coalesced 4 MiB spans.
	growMappings := countIssuedMappings(p)
	if growMappings > 20 {
		_ = p.Close()
		t.Fatalf("expected coalesced mappings after growing to 12 MiB, got %d issued mappings for %d chunks",
			growMappings, len(p.chunks))
	}

	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Async pregrow during Alloc may extend the 12 MiB file by one 4 MiB span
	// before Close; compute the exact expected 4 MiB span count from file size.
	statInfo, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat(%s): %v", path, err)
	}
	wantMappings := int((statInfo.Size() + (4 << 20) - 1) / (4 << 20))
	if wantMappings < 3 || wantMappings > 4 {
		t.Fatalf("unexpected file size=%d bytes (wantMappings=%d, want 3..4)", statInfo.Size(), wantMappings)
	}

	// Reopen RW with 256 KiB chunkSize: file should map in wantMappings x 4 MiB spans.
	rw, err := Open(path, chunkSize)
	if err != nil {
		t.Fatalf("Reopen RW: %v", err)
	}
	if got := countIssuedMappings(rw); got != wantMappings {
		_ = rw.Close()
		t.Fatalf("reopen RW issued mappings=%d want %d for %d-byte file", got, wantMappings, info.Size())
	}
	for pid := uint64(1); pid < totalPages; pid += uint64(pagesPerChunk) {
		data, err := rw.Get(pid)
		if err != nil {
			_ = rw.Close()
			t.Fatalf("RW Get(%d): %v", pid, err)
		}
		if got := binary.LittleEndian.Uint64(data[:8]); got != pid {
			_ = rw.Close()
			t.Fatalf("RW page %d marker=%d want %d", pid, got, pid)
		}
	}
	if err := rw.Close(); err != nil {
		t.Fatalf("Close RW: %v", err)
	}

	// Reopen RO with 256 KiB chunkSize: 12 MiB should also map in 3 x 4 MiB spans.
	ro, err := OpenReadOnly(path, chunkSize)
	if err != nil {
		t.Fatalf("Reopen RO: %v", err)
	}
	if got := countIssuedMappings(ro); got != wantMappings {
		_ = ro.Close()
		t.Fatalf("reopen RO issued mappings=%d want %d for %d-byte file", got, wantMappings, info.Size())
	}
	for pid := uint64(1); pid < totalPages; pid += uint64(pagesPerChunk) {
		data, err := ro.Get(pid)
		if err != nil {
			_ = ro.Close()
			t.Fatalf("RO Get(%d): %v", pid, err)
		}
		if got := binary.LittleEndian.Uint64(data[:8]); got != pid {
			_ = ro.Close()
			t.Fatalf("RO page %d marker=%d want %d", pid, got, pid)
		}
	}
	if err := ro.Close(); err != nil {
		t.Fatalf("Close RO: %v", err)
	}

	// Verify RO with trailing partial chunk (8 MiB + 8 KiB -> 2 x 4 MiB spans + 1 partial mapping = 3).
	partialPath := filepath.Join(dir, "partial.db")
	f, err := os.Create(partialPath)
	if err != nil {
		t.Fatalf("Create partial: %v", err)
	}
	if err := f.Truncate((8 << 20) + 2*page.PageSize); err != nil {
		_ = f.Close()
		t.Fatalf("Truncate partial: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close partial: %v", err)
	}
	roPartial, err := OpenReadOnly(partialPath, chunkSize)
	if err != nil {
		t.Fatalf("OpenReadOnly partial: %v", err)
	}
	if got := countIssuedMappings(roPartial); got != 3 {
		_ = roPartial.Close()
		t.Fatalf("partial RO issued mappings=%d want 3", got)
	}
	if err := roPartial.Close(); err != nil {
		t.Fatalf("Close partial RO: %v", err)
	}
}

func TestExpectedAllocatedSize(t *testing.T) {
	const (
		chunk256K = int64(256 << 10)
		chunk64K  = int64(64 << 10)
		chunk4M   = int64(4 << 20)
	)

	// Small index well below 4 MiB stays at 256 KiB granularity.
	if got := ExpectedAllocatedSize(10, chunk256K); got != chunk256K {
		t.Fatalf("ExpectedAllocatedSize(10, 256KiB) = %d want %d", got, chunk256K)
	}

	// Just over 4 MiB with 256 KiB chunks rounds up to 8 MiB when adaptive mmap
	// span coalescing is active, or 4.25 MiB otherwise.
	over4MiBPages := uint64((4<<20)/page.PageSize) + 10
	wantOver4MiB := int64(17) * chunk256K
	if nativePartialMappingSupported() {
		wantOver4MiB = 8 << 20
	}
	if got := ExpectedAllocatedSize(over4MiBPages, chunk256K); got != wantOver4MiB {
		t.Fatalf("ExpectedAllocatedSize(%d, 256KiB) = %d want %d", over4MiBPages, got, wantOver4MiB)
	}

	// Within chunkSize/2 of 4 MiB with 256 KiB chunks triggers async pre-grow
	// past 4 MiB, which coalesces to 8 MiB on native partial mapping platforms.
	near4MiBPages := uint64((4<<20)/page.PageSize) - 8
	wantNear4MiB := int64(17) * chunk256K
	if nativePartialMappingSupported() {
		wantNear4MiB = 8 << 20
	}
	if got := ExpectedAllocatedSize(near4MiBPages, chunk256K); got != wantNear4MiB {
		t.Fatalf("ExpectedAllocatedSize(%d, 256KiB) = %d want %d", near4MiBPages, got, wantNear4MiB)
	}

	// 64 KiB chunks (< minAsyncPregrowChunkSize) do not pre-grow, but still
	// coalesce to 8 MiB once logical size exceeds 4 MiB.
	want64KOver4MiB := int64(65) * chunk64K
	if nativePartialMappingSupported() {
		want64KOver4MiB = 8 << 20
	}
	if got := ExpectedAllocatedSize(over4MiBPages, chunk64K); got != want64KOver4MiB {
		t.Fatalf("ExpectedAllocatedSize(%d, 64KiB) = %d want %d", over4MiBPages, got, want64KOver4MiB)
	}

	// 4 MiB chunks use 4 MiB granularity directly.
	if got := ExpectedAllocatedSize(over4MiBPages, chunk4M); got != 8<<20 {
		t.Fatalf("ExpectedAllocatedSize(%d, 4MiB) = %d want %d", over4MiBPages, got, 8<<20)
	}
}

func TestOpenMmapSpanChunks_LargeFiles(t *testing.T) {
	if !nativePartialMappingSupported() {
		t.Skip("requires native partial mapping support")
	}
	const (
		chunk256K = int64(256 << 10)
		chunk4M   = int64(4 << 20)
	)
	if got := openMmapSpanChunks(chunk256K, 12<<20); got != 16 {
		t.Fatalf("12 MiB / 256 KiB span chunks = %d want 16 (4 MiB)", got)
	}
	if got := openMmapSpanChunks(chunk256K, 128<<20); got != 256 {
		t.Fatalf("128 MiB / 256 KiB span chunks = %d want 256 (64 MiB)", got)
	}
	if got := openMmapSpanChunks(chunk256K, 222<<30); got != 1024 {
		t.Fatalf("222 GiB / 256 KiB span chunks = %d want 1024 (256 MiB)", got)
	}
	if got := openMmapSpanChunks(chunk4M, 222<<30); got != 64 {
		t.Fatalf("222 GiB / 4 MiB span chunks = %d want 64 (256 MiB)", got)
	}

	// Verify actual Open + OpenReadOnly on a 64 MiB file uses 1 OS mmap span.
	path := filepath.Join(t.TempDir(), "large-open.db")
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	const fileSize = int64(64 << 20)
	if err := f.Truncate(fileSize); err != nil {
		_ = f.Close()
		t.Fatalf("Truncate: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	rw, err := Open(path, chunk256K)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	rwMaps := countIssuedMappings(rw)
	if err := rw.Close(); err != nil {
		t.Fatalf("Close RW: %v", err)
	}
	if rwMaps != 1 {
		t.Fatalf("64 MiB RW open mappings = %d want 1", rwMaps)
	}
	ro, err := OpenReadOnly(path, chunk256K)
	if err != nil {
		t.Fatalf("OpenReadOnly: %v", err)
	}
	roMaps := countIssuedMappings(ro)
	if err := ro.Close(); err != nil {
		t.Fatalf("Close RO: %v", err)
	}
	if roMaps != 1 {
		t.Fatalf("64 MiB RO open mappings = %d want 1", roMaps)
	}
}

func TestGrowMmapSpanTargetBytes_LargeFiles(t *testing.T) {
	if !nativePartialMappingSupported() {
		t.Skip("requires native partial mapping support")
	}
	const (
		chunk256K = int64(256 << 10)
		chunk4M   = int64(4 << 20)
	)
	if got := growMmapSpanTargetBytes(chunk256K, 12<<20); got != 4<<20 {
		t.Fatalf("12 MiB / 256 KiB grow span = %d want 4 MiB", got)
	}
	if got := growMmapSpanTargetBytes(chunk4M, 128<<20); got != 4<<20 {
		t.Fatalf("128 MiB / 4 MiB grow span = %d want 4 MiB", got)
	}
	if got := growMmapSpanTargetBytes(chunk4M, 256<<20); got != 16<<20 {
		t.Fatalf("256 MiB / 4 MiB grow span = %d want 16 MiB", got)
	}
	if got := growMmapSpanChunks(chunk4M, 256<<20); got != 4 {
		t.Fatalf("256 MiB / 4 MiB grow chunks = %d want 4", got)
	}
	if got := growMmapSpanTargetBytes(chunk4M, 4<<30); got != 64<<20 {
		t.Fatalf("4 GiB / 4 MiB grow span = %d want 64 MiB", got)
	}
	if got := growMmapSpanChunks(chunk4M, 222<<30); got != 16 {
		t.Fatalf("222 GiB / 4 MiB grow chunks = %d want 16", got)
	}

	// Open a 256 MiB sparse file with 4 MiB chunks, then grow incrementally by
	// 32 MiB and verify growth coalesces into 16 MiB spans instead of 8 x 4 MiB.
	path := filepath.Join(t.TempDir(), "large-grow.db")
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	const initialSize = int64(256 << 20)
	if err := f.Truncate(initialSize); err != nil {
		_ = f.Close()
		t.Fatalf("Truncate: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	p, err := Open(path, chunk4M)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = p.Close() }()
	beforeMaps := countIssuedMappings(p)
	// Grow past 256 MiB by 20 MiB in 1-page increments past chunk boundaries.
	targetPages := uint64((initialSize + (20 << 20)) / page.PageSize)
	if err := p.GrowTo(targetPages); err != nil {
		t.Fatalf("GrowTo: %v", err)
	}
	afterMaps := countIssuedMappings(p)
	addedMaps := afterMaps - beforeMaps
	if addedMaps > 2 {
		t.Fatalf("growing 256 MiB file by 20 MiB added %d mappings (before=%d after=%d), want <= 2 (16 MiB spans)",
			addedMaps, beforeMaps, afterMaps)
	}
}

func TestGrowMmapSpan_PopulatedRespectsOrdinalWorkByteLimit(t *testing.T) {
	if !nativePartialMappingSupported() {
		t.Skip("requires native partial mapping support")
	}
	const (
		chunk4M     = int64(4 << 20)
		initialSize = int64(256 << 20)
	)
	for _, tc := range []struct {
		name      string
		byteLimit uint64
	}{
		{name: "8MiB", byteLimit: 8 << 20},
		{name: "8MiB_plus_2048", byteLimit: (8 << 20) + 2048},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "large-grow-populated.db")
			f, err := os.Create(path)
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			if err := f.Truncate(initialSize); err != nil {
				_ = f.Close()
				t.Fatalf("Truncate: %v", err)
			}
			if err := f.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			p, err := Open(path, chunk4M)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = p.Close() }()
			p.mmapPopulate = true

			targetPages := uint64(initialSize/page.PageSize) + 1
			var g *Growth
			for step := 0; step < 64; step++ {
				w := &iterator.OrdinalScanWork{
					RecordLimit: 1000,
					ByteLimit:   tc.byteLimit,
				}
				if g == nil {
					var ready bool
					g, ready, err = NewGrowth(targetPages, w)
					if err != nil {
						t.Fatalf("NewGrowth step %d: %v", step, err)
					}
					if !ready {
						continue
					}
				}
				done, err := g.Step(p, w)
				if err != nil {
					t.Fatalf("Growth.Step(%d) with ByteLimit=%d and MmapPopulate failed: %v", step, tc.byteLimit, err)
				}
				if done {
					return
				}
			}
			t.Fatalf("bounded Growth with MmapPopulate (ByteLimit=%d) did not complete within 64 quanta", tc.byteLimit)
		})
	}
}
