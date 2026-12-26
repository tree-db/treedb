package caching

// HasRetainedReadCaches reports whether the cached layer's value-log reader
// currently retains decoded grouped-frame, prefix, or decode-scratch caches.
// It uses non-blocking lock admission and conservatively reports true when a
// reader swap holds valueLogReaderMu for write.
func (db *DB) HasRetainedReadCaches() bool {
	if db == nil || db.closing.Load() {
		return false
	}
	if !db.valueLogReaderMu.TryRLock() {
		return true
	}
	reader := db.valueLogReader
	var retained bool
	if reader != nil {
		retained = reader.HasRetainedReadCaches()
	}
	db.valueLogReaderMu.RUnlock()
	return retained
}

// PurgeReadCaches releases unpinned decoded grouped-frame, prefix, and
// decode-scratch caches held by the cached layer's value-log reader without
// blocking behind active value-log readers or reader swaps.
func (db *DB) PurgeReadCaches() {
	if db == nil || db.closing.Load() {
		return
	}
	if !db.valueLogReaderMu.TryRLock() {
		return
	}
	reader := db.valueLogReader
	if reader != nil {
		reader.PurgeReadCachesNonBlocking()
	}
	db.valueLogReaderMu.RUnlock()
}
