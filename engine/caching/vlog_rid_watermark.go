package caching

import (
	"path/filepath"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/valuelog"
)

const (
	valueLogRIDWatermarkFileName = valuelog.RIDWatermarkFileName
	valueLogRIDWatermarkVersion  = valuelog.RIDWatermarkVersion
)

// valueLogRIDWatermarkScannedSegments tracks the number of value-log segments
// physically opened and scanned for max RID discovery (used by tests to verify
// cache hits on clean reopen).
var valueLogRIDWatermarkScannedSegments = &valuelog.RIDWatermarkScannedSegments

type valueLogRIDWatermarkEntry = valuelog.RIDWatermarkEntry

type valueLogRIDWatermarkFile = valuelog.RIDWatermarkFile

func valueLogRIDWatermarkPath(dir string) string {
	return valuelog.RIDWatermarkPath(dir)
}

func valueLogSegmentRelPath(path string) string {
	return valuelog.RIDWatermarkSegmentRelPath(path)
}

func loadValueLogRIDWatermark(dir string) (*valueLogRIDWatermarkFile, bool) {
	return valuelog.LoadRIDWatermark(dir)
}

func maxValueLogRIDFromSegmentsWithCache(dir string, segments []logSegmentInfo) (uint64, error) {
	maxRID, _, err := maxValueLogRIDFromSegmentsWithCacheStats(dir, segments)
	return maxRID, err
}

func maxValueLogRIDFromSegmentsWithCacheStats(dir string, segments []logSegmentInfo) (uint64, int, error) {
	vSegs := make([]valuelog.RIDWatermarkSegment, 0, len(segments))
	for _, seg := range segments {
		if !seg.valueLog || seg.size <= 0 || seg.lane < 0 || seg.seq < 0 {
			continue
		}
		fileID, err := valuelog.EncodeFileID(uint32(seg.lane), uint32(seg.seq))
		if err != nil {
			return 0, 0, err
		}
		vSegs = append(vSegs, valuelog.RIDWatermarkSegment{
			Path:            seg.path,
			FileID:          fileID,
			Lane:            uint32(seg.lane),
			Size:            seg.size,
			ModTimeUnixNano: seg.modTimeUnixNano,
		})
	}
	return valuelog.MaxRIDFromSegmentsWithCacheStats(dir, vSegs)
}

// persistValueLogRIDWatermark atomically writes vlog_rid_watermark.json in
// db.rootDir without fsync (via valuelog.SaveRIDWatermark -> atomicfile.WriteNoSync)
// with the current (size, mtime_ns, max_rid) fingerprint of all non-empty
// value-log and leaf-log segments. Repeated identical saves inside a single
// Checkpoint() are deduplicated in-process by SaveRIDWatermark. It is
// best-effort because the watermark is purely an advisory cache; if missing,
// stale, or corrupt, Open() transparently falls back to scanning any uncached
// or modified segments.
func (db *DB) persistValueLogRIDWatermark() { db.saveRIDWatermark(nil) }

func (db *DB) saveRIDWatermark(tokens map[uint32]string) {
	if db == nil || db.rootDir == "" {
		return
	}
	// Stat all value-log/leaf-log segments FIRST, then load db.nextRID AFTER
	// statting. Every record whose bytes are reflected in a segment's size and
	// mtime reserved its RID from db.nextRID before the write, so maxRID loaded
	// after statting is guaranteed >= the true max RID in every statted segment.
	segments, _ := listNonEmptySplitLogSegments("", db.valueLogDir, db.leafLogDir)
	maxRID := db.nextRID.Load()
	vSegs := make([]valuelog.RIDWatermarkSegment, 0, len(segments))
	for _, seg := range segments {
		if !seg.valueLog || seg.size <= 0 || seg.lane < 0 || seg.seq < 0 || seg.modTimeUnixNano == 0 {
			continue
		}
		// Skip system value-log segments: AppendRawSystemValueLog accepts
		// explicit RIDs (e.g., dictionary IDs) or uses systemVLogNextRID
		// independently of caching.DB.nextRID. Leaving them uncached forces
		// Open() to scan these small metadata segments for their exact max RID.
		if seg.lane == int(backenddb.SystemValueLogLaneID) {
			continue
		}
		fileID, err := valuelog.EncodeFileID(uint32(seg.lane), uint32(seg.seq))
		if err != nil {
			continue
		}
		vSegs = append(vSegs, valuelog.RIDWatermarkSegment{
			WriterToken:     tokens[fileID],
			Path:            seg.path,
			FileID:          fileID,
			Lane:            uint32(seg.lane),
			Size:            seg.size,
			ModTimeUnixNano: seg.modTimeUnixNano,
		})
	}
	_ = valuelog.SaveRIDWatermark(db.rootDir, maxRID, vSegs)
}

func (db *DB) canResumeValueWriters() bool {
	if !db.disableJournal || db.externalCommandWAL || db.frameCipher != nil || db.valueLogTemplateEnabled {
		return false
	}
	remote, ok := db.backend.(interface{ RemoteValueLogMaxSeqByLane() map[uint32]uint32 })
	return ok && len(remote.RemoteValueLogMaxSeqByLane()) == 0
}

// Exclusive Open only, before workers, read barriers and GC start.
func (db *DB) resumeValueWriters() {
	wm, ok := loadValueLogRIDWatermark(db.rootDir)
	if !ok {
		return
	}
	for i := range db.lanes {
		l := &db.lanes[i]
		// A shared sequence allocator still gives each physical writer a
		// distinct file. Only the canonical writer can save a token. If an
		// auxiliary writer has a higher sequence, this lookup misses.
		if l.vlogSeq == 0 {
			continue
		}
		id, err := valuelog.EncodeFileID(uint32(i), uint32(l.vlogSeq))
		if err != nil {
			continue
		}
		e := wm.Segments[id]
		if e.WriterToken == "" {
			continue
		}
		if limit := db.valueLogMaxSegmentBytesForLane(l); limit > 0 && e.Size >= limit {
			continue
		}
		path := filepath.Join(db.valueLogDirForLane(l), valueLogName(i, l.vlogSeq))

		w := valuelog.ResumeWriter(path, id, e, db.valueLogIdentityPins)
		if w == nil {
			continue
		}
		if !db.promoteResumedWriter(path, id) {
			_ = w.Close()
			continue
		}
		db.installValueWriter(l, w)
		l.vlogPath = path
		l.vlogLiveBytes.Store(w.Size())
	}
}

// A resume miss must never run new-segment rollback. RemoveSegment can
// delete a committed file. Only undo the provisional writable promotion.
func (db *DB) promoteResumedWriter(path string, id uint32) bool {
	registrar, ok := db.backend.(interface {
		RegisterValueLogSegmentReplacing(string, uint32, uint32) error
	})
	if !ok || db.valueLogReader == nil {
		return false
	}
	if err := db.valueLogReader.RegisterSegment(path, id); err != nil {
		return false
	}
	if err := db.valueLogReader.PromoteCurrentWritableReplacing(id, 0); err != nil {
		return false
	}
	if err := registrar.RegisterValueLogSegmentReplacing(path, id, 0); err != nil {
		db.valueLogReader.DemoteCurrentWritable(id)
		return false
	}
	return true
}
