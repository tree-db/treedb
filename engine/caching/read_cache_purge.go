package caching

type idleBufferPurgeableWriter interface {
	HasRetainedIdleBuffers() bool
	PurgeIdleBuffers()
}

func (db *DB) forEachCachingWriterLane(fn func(*lane) bool) bool {
	if db == nil {
		return true
	}
	var seenInline [32]*lane
	seenCount := 0
	var seenMap map[*lane]struct{}
	visit := func(l *lane) bool {
		if l == nil {
			return true
		}
		if seenMap != nil {
			if _, dup := seenMap[l]; dup {
				return true
			}
			seenMap[l] = struct{}{}
			return fn(l)
		}
		for i := 0; i < seenCount; i++ {
			if seenInline[i] == l {
				return true
			}
		}
		if seenCount < len(seenInline) {
			seenInline[seenCount] = l
			seenCount++
			return fn(l)
		}
		seenMap = make(map[*lane]struct{}, len(seenInline)*2)
		for i := 0; i < seenCount; i++ {
			seenMap[seenInline[i]] = struct{}{}
		}
		seenMap[l] = struct{}{}
		return fn(l)
	}
	for i := range db.lanes {
		if !visit(&db.lanes[i]) {
			return false
		}
	}
	for _, l := range db.nativeRootValueLogAppendAuxLanesSnapshot() {
		if !visit(l) {
			return false
		}
	}
	if !visit(&db.leafLog) {
		return false
	}
	if view := db.leafLogAppendLanesView.Load(); view != nil {
		for _, l := range *view {
			if l == nil {
				continue
			}
			if !visit(l) {
				return false
			}
		}
	}
	return true
}

// HasRetainedReadCaches reports whether the cached layer's value-log reader
// currently retains decoded grouped-frame, prefix, or decode-scratch caches,
// or whether any open value-log, leaf-log, or WAL lane writer retains idle
// buffers or compression encoders. It uses non-blocking lock admission and
// conservatively reports true when a reader swap or lane writer lock is
// contended or fast-WAL items are queued.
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
	if retained {
		return true
	}
	if !db.forEachCachingWriterLane(func(l *lane) bool {
		if !l.vlogMu.TryLock() {
			return false
		}
		w, ok := l.vlog.(idleBufferPurgeableWriter)
		has := ok && w != nil && w.HasRetainedIdleBuffers()
		l.vlogMu.Unlock()
		if has {
			return false
		}
		if !l.walMu.TryLock() {
			return false
		}
		if !l.walFastMu.TryLock() {
			l.walMu.Unlock()
			return false
		}
		if len(l.walFastQueue) != l.walFastHead {
			l.walFastMu.Unlock()
			l.walMu.Unlock()
			return false
		}
		walW, walOK := l.wal.(idleBufferPurgeableWriter)
		walHas := walOK && walW != nil && walW.HasRetainedIdleBuffers()
		l.walFastMu.Unlock()
		l.walMu.Unlock()
		return !walHas
	}) {
		return true
	}
	return false
}

// PurgeReadCaches releases unpinned decoded grouped-frame, prefix, and
// decode-scratch caches held by the cached layer's value-log reader, as well
// as idle append/scratch buffers and cached compression encoders across open
// value-log, leaf-log, and WAL writers, without blocking behind active readers
// or writers.
func (db *DB) PurgeReadCaches() {
	if db == nil || db.closing.Load() {
		return
	}
	if db.valueLogReaderMu.TryRLock() {
		reader := db.valueLogReader
		if reader != nil {
			reader.PurgeReadCachesNonBlocking()
		}
		db.valueLogReaderMu.RUnlock()
	}
	db.forEachCachingWriterLane(func(l *lane) bool {
		if l.vlogMu.TryLock() {
			if w, ok := l.vlog.(idleBufferPurgeableWriter); ok && w != nil {
				w.PurgeIdleBuffers()
			}
			l.vlogMu.Unlock()
		}
		if l.walMu.TryLock() {
			if l.walFastMu.TryLock() {
				if len(l.walFastQueue) == l.walFastHead {
					if walW, ok := l.wal.(idleBufferPurgeableWriter); ok && walW != nil {
						walW.PurgeIdleBuffers()
					}
				}
				l.walFastMu.Unlock()
			}
			l.walMu.Unlock()
		}
		return true
	})
}
