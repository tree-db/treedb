package collections

import backenddb "treedb.dev/engine/db"

func (m *CollectionManager) rawBackendDB() *backenddb.DB {
	if m == nil {
		return nil
	}
	if m.db != nil {
		return m.db
	}
	if m.nativeJSON != nil {
		return m.nativeJSON.db
	}
	return nil
}

func (m *CollectionManager) readCacheBackendDB() *backenddb.DB {
	if m == nil || m.isClosing() {
		return nil
	}
	return m.rawBackendDB()
}

func collectionBackendColumnAssetRootDir(backend *backenddb.DB) string {
	if backend == nil || backend.Dir() == "" {
		return ""
	}
	return backend.ColumnAssetRootDir()
}

// HasRetainedReadCaches reports whether the underlying TreeDB backend, any
// attached cached value-log reader, or the process-wide typed column asset
// mmap / part-header caches for this manager's root currently retain unpinned
// read-cache memory.
func (m *CollectionManager) HasRetainedReadCaches() bool {
	if m == nil || m.closing.Load() {
		return false
	}
	if m.rlsBitmapCache.Len() > 0 {
		return true
	}
	backend := m.readCacheBackendDB()
	if backend == nil {
		return false
	}
	return backend.HasRetainedReadCaches() ||
		globalColumnAssetMmapPool.HasRetainedRootNonBlocking(collectionBackendColumnAssetRootDir(backend))
}

// PurgeReadCaches releases all unpinned outer-leaf page read-cache backing
// slabs, decoded value-log grouped-frame / scratch caches, and unreferenced
// typed column asset mmap / part-header cache entries for this manager's root
// while keeping the collection manager open for serving.
func (m *CollectionManager) PurgeReadCaches() {
	if m == nil {
		return
	}
	m.rlsBitmapCache.Purge()
	backend := m.readCacheBackendDB()
	if backend == nil {
		return
	}
	backend.PurgeReadCaches()
	globalColumnAssetMmapPool.PurgeRootNonBlocking(collectionBackendColumnAssetRootDir(backend))
}
