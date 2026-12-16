//go:build linux

package collections

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"unsafe"

	"golang.org/x/sys/unix"
)

func diskBackedTempDirLinux(tb testing.TB) string {
	tb.Helper()
	dir := tb.TempDir()
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err == nil && st.Type != unix.TMPFS_MAGIC {
		return dir
	}
	if err := unix.Statfs("/var/tmp", &st); err == nil && st.Type != unix.TMPFS_MAGIC {
		diskDir, err := os.MkdirTemp("/var/tmp", "treedb-cold-io-*")
		if err == nil {
			tb.Cleanup(func() { _ = os.RemoveAll(diskDir) })
			return diskDir
		}
	}
	return dir
}

func evictSegmentFilesFromPageCache(tb testing.TB, rootDir string) []string {
	tb.Helper()
	var paths []string
	err := filepath.WalkDir(rootDir, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && filepath.Ext(p) == columnAssetSegmentFileSuffix {
			paths = append(paths, p)
		}
		return nil
	})
	if err != nil {
		tb.Fatalf("WalkDir(%q): %v", rootDir, err)
	}
	for _, p := range paths {
		f, err := os.Open(p)
		if err != nil {
			tb.Fatalf("Open(%q): %v", p, err)
		}
		// Flush dirty pages first so FADV_DONTNEED actually evicts them on ext4/xfs.
		_ = f.Sync()
		_ = unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED)
		_ = f.Close()
	}
	return paths
}

func countResidentPagesLinux(tb testing.TB, paths []string) (resident int64, total int64) {
	tb.Helper()
	pageSize := int64(os.Getpagesize())
	for _, p := range paths {
		f, err := os.Open(p)
		if err != nil {
			tb.Fatalf("Open(%q): %v", p, err)
		}
		info, err := f.Stat()
		if err != nil {
			_ = f.Close()
			tb.Fatalf("Stat(%q): %v", p, err)
		}
		size := info.Size()
		if size <= 0 {
			_ = f.Close()
			continue
		}
		mapped, err := unix.Mmap(int(f.Fd()), 0, int(size), unix.PROT_READ, unix.MAP_SHARED)
		_ = f.Close()
		if err != nil {
			tb.Fatalf("Mmap(%q): %v", p, err)
		}
		nPages := (size + pageSize - 1) / pageSize
		vec := make([]byte, nPages)
		_, _, errno := syscall.Syscall(
			unix.SYS_MINCORE,
			uintptr(unsafe.Pointer(&mapped[0])),
			uintptr(len(mapped)),
			uintptr(unsafe.Pointer(&vec[0])),
		)
		_ = unix.Munmap(mapped)
		if errno != 0 {
			tb.Fatalf("mincore(%q): %v", p, errno)
		}
		total += nPages
		for _, b := range vec {
			if b&1 != 0 {
				resident++
			}
		}
	}
	return resident, total
}

func TestColdProjectedScanLinuxMincoreResidentPages(t *testing.T) {
	col, d, cleanup := buildColdRangeIOWideCollectionInDir(t, diskBackedTempDirLinux(t), 2, 8192, 48)
	defer cleanup()
	ctx := context.Background()
	rootDir := d.ColumnAssetRootDir()

	// Evict all process caches + OS page cache, then confirm eviction succeeded.
	resetAllColdColumnCachesForRoot(rootDir)
	paths := evictSegmentFilesFromPageCache(t, rootDir)
	if len(paths) == 0 {
		t.Fatalf("expected at least one .tca segment file under %q", rootDir)
	}
	beforeRes, totalPages := countResidentPagesLinux(t, paths)
	if beforeRes > totalPages/4 {
		t.Skipf("filesystem did not evict page cache under FADV_DONTNEED (beforeRes=%d/%d)", beforeRes, totalPages)
	}

	var gotCount atomic.Int64
	_, err := col.ScanProjectedColumnsParallel(ctx, []string{"adv_engine_id"}, ColumnarBatchScanOptions{
		Workers:          2,
		ReadIntegrity:    ColumnAssetReadIntegrityCachedVerify,
		ZeroCopyGranules: true,
	}, func(_ int, batch *ProjectedColumnBatch) error {
		for _, v := range batch.Columns[0].Int64s {
			if v != 0 {
				gotCount.Add(1)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("cold CachedVerify scan: %v", err)
	}
	cachedRes, _ := countResidentPagesLinux(t, paths)

	// Evict again, then run explicit full-part Verify scan for baseline resident pages.
	resetAllColdColumnCachesForRoot(rootDir)
	evictSegmentFilesFromPageCache(t, rootDir)
	var wantCount atomic.Int64
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"adv_engine_id"}, ColumnarBatchScanOptions{
		Workers:          2,
		ReadIntegrity:    ColumnAssetReadIntegrityVerify,
		ZeroCopyGranules: true,
	}, func(_ int, batch *ProjectedColumnBatch) error {
		for _, v := range batch.Columns[0].Int64s {
			if v != 0 {
				wantCount.Add(1)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("cold Verify scan: %v", err)
	}
	verifyRes, _ := countResidentPagesLinux(t, paths)

	if gotCount.Load() != wantCount.Load() {
		t.Fatalf("count mismatch: got=%d want=%d", gotCount.Load(), wantCount.Load())
	}
	t.Logf("Linux mincore resident pages after cold 1-col scan (before=%d total=%d pages): CachedVerify=%d pages vs Verify=%d pages (%.1fx fewer faulted pages)",
		beforeRes, totalPages, cachedRes, verifyRes, float64(verifyRes)/float64(max(cachedRes, 1)))
	if cachedRes*3 >= verifyRes {
		t.Fatalf("expected >=3x fewer OS faulted pages under CachedVerify, got cached=%d verify=%d total=%d", cachedRes, verifyRes, totalPages)
	}
}

func BenchmarkColdProjectedScan_LinuxColdPageCache(b *testing.B) {
	col, d, cleanup := buildColdRangeIOWideCollectionInDir(b, diskBackedTempDirLinux(b), 4, 8192, 48)
	defer cleanup()
	ctx := context.Background()
	rootDir := d.ColumnAssetRootDir()

	runMode := func(b *testing.B, integrity ColumnAssetReadIntegrity) {
		b.Helper()
		b.ReportAllocs()
		var totalFaultedBytes int64
		pageSize := int64(os.Getpagesize())
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			resetAllColdColumnCachesForRoot(rootDir)
			paths := evictSegmentFilesFromPageCache(b, rootDir)
			b.StartTimer()

			var matched atomic.Int64
			_, err := col.ScanProjectedColumnsParallel(ctx, []string{"adv_engine_id"}, ColumnarBatchScanOptions{
				Workers:          4,
				ReadIntegrity:    integrity,
				ZeroCopyGranules: true,
			}, func(_ int, batch *ProjectedColumnBatch) error {
				for _, v := range batch.Columns[0].Int64s {
					if v != 0 {
						matched.Add(1)
					}
				}
				return nil
			})
			b.StopTimer()
			if err != nil {
				b.Fatalf("ScanProjectedColumnsParallel: %v", err)
			}
			resPages, _ := countResidentPagesLinux(b, paths)
			totalFaultedBytes += resPages * pageSize
		}
		b.ReportMetric(float64(totalFaultedBytes)/float64(b.N), "faulted-bytes/op")
	}

	b.Run("FullPartVerify_ColdDisk", func(b *testing.B) {
		runMode(b, ColumnAssetReadIntegrityVerify)
	})
	b.Run("SectionScoped_CachedVerify_ColdDisk", func(b *testing.B) {
		runMode(b, ColumnAssetReadIntegrityCachedVerify)
	})
}
