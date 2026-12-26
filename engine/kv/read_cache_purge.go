package kv

// HasRetainedReadCaches reports whether the database's backend or cached
// value-log reader currently retains outer-leaf page read-cache backing slabs
// or decoded value-log grouped-frame / scratch buffers.
func (db *DB) HasRetainedReadCaches() bool {
	if db == nil || !db.lifecycleMu.TryRLock() {
		return false
	}
	defer db.lifecycleMu.RUnlock()
	cached, backend := db.cached, db.backend
	if cached == nil && backend == nil {
		return false
	}
	if backend != nil {
		return backend.HasRetainedReadCaches()
	}
	return cached.HasRetainedReadCaches()
}

// PurgeReadCaches releases all unpinned outer-leaf page read-cache backing
// slabs and decoded value-log grouped-frame / scratch caches across the
// database's backend and cached value-log reader while keeping the database
// open for serving.
func (db *DB) PurgeReadCaches() {
	if db == nil || !db.lifecycleMu.TryRLock() {
		return
	}
	defer db.lifecycleMu.RUnlock()
	cached, backend := db.cached, db.backend
	if cached == nil && backend == nil {
		return
	}
	if backend != nil {
		backend.PurgeReadCaches()
		return
	}
	cached.PurgeReadCaches()
}
