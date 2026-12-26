package caching

// HasRetainedReadCaches reports whether the cached layer's value-log reader
// currently retains decoded grouped-frame, prefix, or decode-scratch caches.
func (db *DB) HasRetainedReadCaches() bool {
	if db == nil || db.closing.Load() {
		return false
	}
	db.valueLogReaderMu.RLock()
	reader := db.valueLogReader
	var retained bool
	if reader != nil {
		retained = reader.HasRetainedReadCaches()
	}
	db.valueLogReaderMu.RUnlock()
	return retained
}

// PurgeReadCaches releases all decoded grouped-frame, prefix, and
// decode-scratch caches held by the cached layer's value-log reader.
func (db *DB) PurgeReadCaches() {
	if db == nil || db.closing.Load() {
		return
	}
	db.clearValueLogGroupedFrameCache()
}
