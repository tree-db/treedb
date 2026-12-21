package db

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"time"

	"treedb.dev/internal/valuelog"
)

const valueLogHealthFileName = "vlog_health.json"

type valueLogSegmentHealth struct {
	SegmentBytes int64 `json:"segment_bytes"`
	LiveBytes    int64 `json:"live_bytes"`
	// LiveBytesKnown distinguishes a measured LiveBytes value (including 0)
	// from an unmeasured segment whose live bytes have not yet been scanned.
	// Pre-fix files omit this field and are treated as unknown until refreshed
	// by an audit or rewrite.
	LiveBytesKnown bool   `json:"live_bytes_known,omitempty"`
	AgeSeconds     int64  `json:"age_seconds"`
	RewriteCount   uint64 `json:"rewrite_count"`
	// ReadHotness is reserved for future per-segment read-frequency tracking.
	// It is persisted for schema stability but not actively updated yet.
	ReadHotness         uint64 `json:"read_hotness"`
	LastUpdatedUnixNano int64  `json:"last_updated_unix_nano"`
}

type valueLogHealthFile struct {
	Segments map[uint32]valueLogSegmentHealth `json:"segments"`
}

func valueLogHealthPath(dir string) string {
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, valueLogHealthFileName)
}

func loadValueLogHealth(path string) (map[uint32]valueLogSegmentHealth, error) {
	out := make(map[uint32]valueLogSegmentHealth)
	if path == "" {
		return out, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return out, nil
		}
		return nil, err
	}
	var raw valueLogHealthFile
	if len(data) > 0 {
		if err := json.Unmarshal(data, &raw); err != nil {
			// Health metadata is rebuildable; tolerate torn/corrupt JSON.
			return out, nil
		}
	}
	for id, h := range raw.Segments {
		out[id] = h
	}
	return out, nil
}

func saveValueLogHealth(path string, health map[uint32]valueLogSegmentHealth) error {
	if path == "" {
		return nil
	}
	raw := valueLogHealthFile{
		Segments: health,
	}
	data, err := json.Marshal(raw)
	if err != nil {
		return err
	}
	return writeFileAtomic(path, data, 0o600)
}

func segmentAgeSeconds(path string, now time.Time) int64 {
	if path == "" {
		return 0
	}
	info, err := os.Stat(path)
	if err != nil {
		return 0
	}
	age := now.Sub(info.ModTime())
	if age < 0 {
		return 0
	}
	return int64(age / time.Second)
}

func advanceSegmentAgeSeconds(h valueLogSegmentHealth, now time.Time) int64 {
	age := h.AgeSeconds
	if age < 0 {
		age = 0
	}
	if h.LastUpdatedUnixNano <= 0 {
		return age
	}
	prevSec := h.LastUpdatedUnixNano / int64(time.Second)
	nowSec := now.Unix()
	if nowSec <= prevSec {
		return age
	}
	delta := nowSec - prevSec
	if delta <= 0 {
		return age
	}
	// Clamp on overflow to preserve monotonic, bounded metadata.
	if age > math.MaxInt64-delta {
		return math.MaxInt64
	}
	return age + delta
}

func listValueOnlyValueLogSegments(dbDir string) ([]logSegment, error) {
	segments, err := listSegmentsInDir(resolveStorageLayout(dbDir).valueVLogDir)
	if err != nil {
		return nil, err
	}
	out := make([]logSegment, 0, len(segments))
	for _, seg := range segments {
		if !seg.valueLog {
			continue
		}
		out = append(out, seg)
	}
	return out, nil
}

func clampSegmentLiveBytes(h *valueLogSegmentHealth, size int64) {
	if !h.LiveBytesKnown {
		h.LiveBytes = 0
		return
	}
	if h.LiveBytes < 0 {
		h.LiveBytes = 0
	} else if size > 0 && h.LiveBytes > size {
		h.LiveBytes = size
	}
}

func (db *DB) updateValueLogHealthFromLiveBytes(set *valuelog.Set, fileSizes map[uint32]int64, liveByID map[uint32]int64, referenced map[uint32]struct{}) error {
	if db == nil || db.dir == "" || set == nil || liveByID == nil {
		return nil
	}
	path := valueLogHealthPath(db.dir)
	health, err := loadValueLogHealth(path)
	if err != nil {
		return err
	}
	now := time.Now()
	changed := false

	for id := range health {
		if db.isLeafLogValueFile(id, set.Files[id]) {
			delete(health, id)
			changed = true
		}
	}

	files := db.valueOnlyValueLogFiles(set.Files)
	for id, f := range files {
		if f == nil {
			continue
		}
		prev, existed := health[id]
		h := prev
		size, okSize := fileSizes[id]
		if !okSize {
			size = fileSize(f)
		}
		h.SegmentBytes = size
		if live, ok := liveByID[id]; ok {
			if live < 0 {
				live = 0
			} else if size > 0 && live > size {
				live = size
			}
			h.LiveBytes = live
			h.LiveBytesKnown = true
		} else if referenced != nil {
			if _, isRef := referenced[id]; !isRef {
				h.LiveBytes = 0
				h.LiveBytesKnown = true
			} else {
				h.LiveBytes = 0
				h.LiveBytesKnown = false
			}
		} else {
			h.LiveBytes = 0
			h.LiveBytesKnown = false
		}
		if existed &&
			prev.SegmentBytes == h.SegmentBytes &&
			prev.LiveBytes == h.LiveBytes &&
			prev.LiveBytesKnown == h.LiveBytesKnown &&
			prev.LastUpdatedUnixNano > 0 {
			continue
		}
		if h.LastUpdatedUnixNano == 0 {
			h.AgeSeconds = segmentAgeSeconds(f.Path, now)
		} else {
			h.AgeSeconds = advanceSegmentAgeSeconds(h, now)
		}
		h.LastUpdatedUnixNano = now.UnixNano()
		health[id] = h
		changed = true
	}

	if !changed {
		return nil
	}
	return saveValueLogHealth(path, health)
}

func updateValueLogHealthAfterGC(dbDir string, set *valuelog.Set, referenced map[uint32]struct{}) error {
	path := valueLogHealthPath(dbDir)
	health, err := loadValueLogHealth(path)
	if err != nil {
		return err
	}
	now := time.Now()

	present := make(map[uint32]struct{}, len(health))
	if set != nil {
		for id, f := range set.Files {
			present[id] = struct{}{}
			h := health[id]
			size := fileSize(f)
			h.SegmentBytes = size
			// GC currently tracks referenced-vs-unreferenced membership, not exact
			// per-segment live bytes. Keep any previously-measured live byte count
			// for referenced segments, clear to a known zero when unreferenced, and
			// leave unmeasured referenced segments marked unknown.
			if _, ok := referenced[id]; !ok {
				h.LiveBytes = 0
				h.LiveBytesKnown = true
			} else {
				clampSegmentLiveBytes(&h, size)
			}
			// Avoid repeated per-segment stat calls on the GC fast path. For new
			// segments initialize from filesystem metadata once; thereafter preserve
			// age with monotonic last-update deltas.
			if h.LastUpdatedUnixNano == 0 {
				h.AgeSeconds = segmentAgeSeconds(f.Path, now)
			} else {
				h.AgeSeconds = advanceSegmentAgeSeconds(h, now)
			}
			h.LastUpdatedUnixNano = now.UnixNano()
			health[id] = h
		}
	}

	segments, err := listValueOnlyValueLogSegments(dbDir)
	if err != nil {
		return err
	}
	for _, seg := range segments {
		id := seg.fileID
		if _, ok := present[id]; ok {
			continue
		}
		h := health[id]
		if info, err := os.Stat(seg.path); err == nil {
			h.SegmentBytes = info.Size()
		}
		if _, ok := referenced[id]; !ok {
			h.LiveBytes = 0
			h.LiveBytesKnown = true
		} else {
			clampSegmentLiveBytes(&h, h.SegmentBytes)
		}
		h.AgeSeconds = segmentAgeSeconds(seg.path, now)
		h.LastUpdatedUnixNano = now.UnixNano()
		health[id] = h
		present[id] = struct{}{}
	}

	for id := range health {
		if _, ok := present[id]; !ok {
			delete(health, id)
		}
	}
	return saveValueLogHealth(path, health)
}

func updateValueLogHealthAfterRewrite(dbDir string, oldValueIDs map[uint32]struct{}, set *valuelog.Set) error {
	return updateValueLogHealthAfterRewriteWithDetails(dbDir, oldValueIDs, nil, nil, nil, true, set)
}

func updateValueLogHealthAfterOnlineRewrite(dbDir string, oldValueIDs, createdIDs, invalidatedIDs, referenced map[uint32]struct{}, set *valuelog.Set) error {
	return updateValueLogHealthAfterRewriteWithDetails(dbDir, oldValueIDs, createdIDs, invalidatedIDs, referenced, false, set)
}

func updateValueLogHealthAfterRewriteWithDetails(dbDir string, oldValueIDs, createdIDs, invalidatedIDs, referenced map[uint32]struct{}, treatNonOldAsCreated bool, set *valuelog.Set) error {
	path := valueLogHealthPath(dbDir)
	health, err := loadValueLogHealth(path)
	if err != nil {
		return err
	}
	now := time.Now()
	nextRewriteCount := uint64(1)
	for id := range oldValueIDs {
		if h, ok := health[id]; ok && h.RewriteCount >= nextRewriteCount {
			nextRewriteCount = h.RewriteCount + 1
		}
	}

	applySegment := func(id uint32, size int64, segPath string, hasSize bool, useDeltaAge bool) valueLogSegmentHealth {
		h := health[id]
		if hasSize {
			h.SegmentBytes = size
		}
		var isCreated bool
		if treatNonOldAsCreated {
			_, wasOld := oldValueIDs[id]
			isCreated = !wasOld
		} else {
			_, isCreated = createdIDs[id]
		}
		if isCreated {
			if h.RewriteCount < nextRewriteCount {
				h.RewriteCount = nextRewriteCount
			}
			if referenced != nil {
				if _, isRef := referenced[id]; isRef {
					h.LiveBytes = h.SegmentBytes
					h.LiveBytesKnown = true
				} else {
					h.LiveBytes = 0
					h.LiveBytesKnown = true
				}
			} else if hasSize {
				h.LiveBytes = h.SegmentBytes
				h.LiveBytesKnown = true
			}
		} else if _, invalidated := invalidatedIDs[id]; invalidated {
			h.LiveBytes = 0
			h.LiveBytesKnown = false
		} else {
			clampSegmentLiveBytes(&h, h.SegmentBytes)
		}
		if useDeltaAge && h.LastUpdatedUnixNano != 0 {
			h.AgeSeconds = advanceSegmentAgeSeconds(h, now)
		} else {
			h.AgeSeconds = segmentAgeSeconds(segPath, now)
		}
		h.LastUpdatedUnixNano = now.UnixNano()
		return h
	}

	// Online rewrite callers can provide a current manager set and avoid an
	// expensive directory rescan on the hot path.
	if set != nil {
		out := make(map[uint32]valueLogSegmentHealth, len(set.Files))
		for id, f := range set.Files {
			if f == nil {
				continue
			}
			out[id] = applySegment(id, fileSize(f), f.Path, true, true)
		}
		return saveValueLogHealth(path, out)
	}

	segments, err := listValueOnlyValueLogSegments(dbDir)
	if err != nil {
		return err
	}
	out := make(map[uint32]valueLogSegmentHealth, len(segments))
	for _, seg := range segments {
		info, statErr := os.Stat(seg.path)
		var size int64
		hasSize := statErr == nil
		if hasSize {
			size = info.Size()
		}
		out[seg.fileID] = applySegment(seg.fileID, size, seg.path, hasSize, false)
	}
	return saveValueLogHealth(path, out)
}
