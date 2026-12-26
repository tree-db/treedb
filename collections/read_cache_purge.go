package collections

import backenddb "treedb.dev/engine/db"

func (m *CollectionManager) readCacheBackendDB() *backenddb.DB {
	if m == nil || m.isClosing() {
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

// HasRetainedReadCaches reports whether the underlying TreeDB backend or any
// attached cached value-log reader currently retains outer-leaf page read-cache
// backing slabs or decoded value-log grouped-frame / scratch buffers.
func (m *CollectionManager) HasRetainedReadCaches() bool {
	return m.readCacheBackendDB().HasRetainedReadCaches()
}

// PurgeReadCaches releases all unpinned outer-leaf page read-cache backing
// slabs and decoded value-log grouped-frame / scratch caches across the
// underlying TreeDB backend and any attached cached value-log reader while
// keeping the collection manager open for serving.
func (m *CollectionManager) PurgeReadCaches() {
	m.readCacheBackendDB().PurgeReadCaches()
}
