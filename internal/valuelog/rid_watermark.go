package valuelog

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"

	"treedb.dev/internal/atomicfile"
)

const (
	// RIDWatermarkFileName is the advisory per-segment max-RID cache file stored
	// in the DB root directory (alongside format.json and vlog_health.json).
	RIDWatermarkFileName = "vlog_rid_watermark.json"
	// RIDWatermarkVersion is the schema version of vlog_rid_watermark.json.
	RIDWatermarkVersion = 1

	// SystemLaneID is the dedicated ordinary value-log lane for system-tree
	// records (matching db.SystemValueLogLaneID). System-lane segments may carry
	// explicit or independent RIDs and are never cached or satisfied from
	// vlog_rid_watermark.json.
	SystemLaneID uint32 = ReservedLeafLogLaneID - 1

	ridWatermarkScanReaderBufferSize = 64 << 10
	ridWatermarkMaxScanWorkers       = 8
)

// RIDWatermarkScannedSegments tracks the number of value-log segments
// physically opened and scanned for max-RID discovery (used by tests to verify
// cache hits on clean reopen).
var RIDWatermarkScannedSegments atomic.Uint64

type ridWatermarkSavedState struct {
	maxRID  uint64
	entries map[uint32]RIDWatermarkEntry
	info    os.FileInfo
}

const ridWatermarkLastSavedMaxEntries = 256

var (
	ridWatermarkWriteMu   sync.Mutex
	ridWatermarkLastSaved = make(map[string]ridWatermarkSavedState)
)

func ridWatermarkEntriesEqual(a, b map[uint32]RIDWatermarkEntry) bool {
	if len(a) != len(b) {
		return false
	}
	for k, va := range a {
		if vb, ok := b[k]; !ok || va != vb {
			return false
		}
	}
	return true
}

// RIDWatermarkEntry fingerprints one non-system value-log or leaf-log segment
// in vlog_rid_watermark.json.
type RIDWatermarkEntry struct {
	WriterToken     string `json:"writer_token,omitempty"`
	RelPath         string `json:"rel_path"`
	Size            int64  `json:"size"`
	ModTimeUnixNano int64  `json:"mtime_ns"`
	MaxRID          uint64 `json:"max_rid"`
}

// RIDWatermarkFile is the on-disk JSON schema (version 1) for
// vlog_rid_watermark.json.
type RIDWatermarkFile struct {
	Version  int                          `json:"version"`
	MaxRID   uint64                       `json:"max_rid"`
	Segments map[uint32]RIDWatermarkEntry `json:"segments"`
}

// RIDWatermarkSegment describes one value-log or leaf-log segment for watermark
// lookup, scanning, or persistence.
type RIDWatermarkSegment struct {
	WriterToken     string
	Path            string
	FileID          uint32
	Lane            uint32
	Size            int64
	ModTimeUnixNano int64
}

// RIDWatermarkPath returns the path to vlog_rid_watermark.json inside dir, or
// "" when dir is empty.
func RIDWatermarkPath(dir string) string {
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, RIDWatermarkFileName)
}

// RIDWatermarkSegmentRelPath returns the canonical "<parent>/<base>" relative
// path stored in vlog_rid_watermark.json.
func RIDWatermarkSegmentRelPath(path string) string {
	clean := filepath.Clean(path)
	parent := filepath.Base(filepath.Dir(clean))
	base := filepath.Base(clean)
	if parent == "." || parent == string(filepath.Separator) || parent == "" {
		return base
	}
	return parent + "/" + base
}

func isSystemLaneSegment(seg RIDWatermarkSegment) bool {
	if seg.Lane == SystemLaneID {
		return true
	}
	if seg.FileID != 0 {
		lane, _ := DecodeFileID(seg.FileID)
		if lane == SystemLaneID {
			return true
		}
	}
	return false
}

// LoadRIDWatermark loads and validates vlog_rid_watermark.json from dir.
// Missing, corrupt, or version-mismatched files return (nil, false).
func LoadRIDWatermark(dir string) (*RIDWatermarkFile, bool) {
	path := RIDWatermarkPath(dir)
	if path == "" {
		return nil, false
	}
	data, err := os.ReadFile(path)
	if err != nil || len(data) == 0 {
		return nil, false
	}
	var wf RIDWatermarkFile
	if err := json.Unmarshal(data, &wf); err != nil {
		return nil, false
	}
	if wf.Version != RIDWatermarkVersion || wf.Segments == nil {
		return nil, false
	}
	return &wf, true
}

// SaveRIDWatermark atomically persists vlog_rid_watermark.json in dir using
// the provided segments and high-water maxRID without issuing an fsync (the
// watermark is strictly an advisory reopen cache whose loss or staleness safely
// falls back to segment scanning). Callers must stat segments before capturing
// maxRID so every record reflected in (size, mtime_ns) is guaranteed to have
// RID <= maxRID. System-lane segments are always omitted. Identical repeated
// saves for the same directory and on-disk file are deduplicated in-process.
func SaveRIDWatermark(dir string, maxRID uint64, segments []RIDWatermarkSegment) error {
	path := RIDWatermarkPath(dir)
	if path == "" {
		return nil
	}
	cleanPath := filepath.Clean(path)
	entries := make(map[uint32]RIDWatermarkEntry, len(segments))
	if maxRID > 0 {
		for _, seg := range segments {
			if seg.FileID == 0 || seg.Path == "" || seg.Size <= 0 || seg.ModTimeUnixNano == 0 {
				continue
			}
			if isSystemLaneSegment(seg) {
				continue
			}
			entries[seg.FileID] = RIDWatermarkEntry{
				WriterToken:     seg.WriterToken,
				RelPath:         RIDWatermarkSegmentRelPath(seg.Path),
				Size:            seg.Size,
				ModTimeUnixNano: seg.ModTimeUnixNano,
				MaxRID:          maxRID,
			}
		}
	}
	ridWatermarkWriteMu.Lock()
	defer ridWatermarkWriteMu.Unlock()
	if prev, ok := ridWatermarkLastSaved[cleanPath]; ok &&
		prev.maxRID == maxRID &&
		ridWatermarkEntriesEqual(prev.entries, entries) {
		if info, err := os.Stat(cleanPath); err == nil &&
			prev.info != nil &&
			os.SameFile(prev.info, info) &&
			info.Size() == prev.info.Size() &&
			info.ModTime().Equal(prev.info.ModTime()) {
			return nil
		}
	}
	payload := RIDWatermarkFile{
		Version:  RIDWatermarkVersion,
		MaxRID:   maxRID,
		Segments: entries,
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if err := atomicfile.WriteNoSync(cleanPath, data, 0o600); err != nil {
		return err
	}
	if info, err := os.Stat(cleanPath); err == nil {
		if len(ridWatermarkLastSaved) >= ridWatermarkLastSavedMaxEntries {
			clear(ridWatermarkLastSaved)
		}
		ridWatermarkLastSaved[cleanPath] = ridWatermarkSavedState{
			maxRID:  maxRID,
			entries: entries,
			info:    info,
		}
	} else {
		delete(ridWatermarkLastSaved, cleanPath)
	}
	return nil
}

// PruneRIDWatermarkFileIDs best-effort removes deleted segment file IDs from
// vlog_rid_watermark.json so reclaimed segments do not linger indefinitely.
func PruneRIDWatermarkFileIDs(dir string, fileIDs []uint32) {
	if dir == "" || len(fileIDs) == 0 {
		return
	}
	path := RIDWatermarkPath(dir)
	if path == "" {
		return
	}
	cleanPath := filepath.Clean(path)
	ridWatermarkWriteMu.Lock()
	defer ridWatermarkWriteMu.Unlock()
	wf, ok := LoadRIDWatermark(dir)
	if !ok || len(wf.Segments) == 0 {
		return
	}
	removed := false
	for _, id := range fileIDs {
		if _, exists := wf.Segments[id]; exists {
			delete(wf.Segments, id)
			removed = true
		}
	}
	if !removed {
		return
	}
	data, err := json.Marshal(wf)
	if err != nil {
		return
	}
	_ = atomicfile.WriteNoSync(cleanPath, data, 0o600)
	delete(ridWatermarkLastSaved, cleanPath)
}

// MaxRIDFromSegmentsWithCacheStats returns the maximum RID across segments,
// reusing verified entries from vlog_rid_watermark.json in dir whenever
// possible and scanning all cache-miss segments in bounded parallel.
//
// A cached entry is accepted only when ALL safety invariants hold:
//   - segment is not on SystemLaneID,
//   - seg.Size > 0 and seg.ModTimeUnixNano != 0,
//   - fileID exists in cache with entry.MaxRID > 0 and exact (rel_path, size, mtime_ns) match.
func MaxRIDFromSegmentsWithCacheStats(dir string, segments []RIDWatermarkSegment) (uint64, int, error) {
	var (
		cache    *RIDWatermarkFile
		hasCache bool
	)
	if dir != "" {
		cache, hasCache = LoadRIDWatermark(dir)
	}
	var (
		maxRID uint64
		misses []RIDWatermarkSegment
	)
	for _, seg := range segments {
		if hasCache && seg.FileID != 0 && seg.Size > 0 && seg.ModTimeUnixNano != 0 && !isSystemLaneSegment(seg) {
			if entry, ok := cache.Segments[seg.FileID]; ok &&
				entry.MaxRID > 0 &&
				entry.Size == seg.Size &&
				entry.ModTimeUnixNano == seg.ModTimeUnixNano &&
				entry.RelPath == RIDWatermarkSegmentRelPath(seg.Path) {
				if entry.MaxRID > maxRID {
					maxRID = entry.MaxRID
				}
				continue
			}
		}
		misses = append(misses, seg)
	}
	scanMaxRID, scanned, err := ScanSegmentsMaxRID(misses)
	if err != nil {
		return 0, scanned, err
	}
	if scanMaxRID > maxRID {
		maxRID = scanMaxRID
	}
	return maxRID, scanned, nil
}

// ScanSegmentsMaxRID physically scans segments for their maximum RID using a
// bounded worker pool (min(runtime.GOMAXPROCS(0), 8)) when scanning multiple
// segments.
func ScanSegmentsMaxRID(segments []RIDWatermarkSegment) (uint64, int, error) {
	return ScanSegmentsMaxRIDContext(context.Background(), segments)
}

// ScanSegmentsMaxRIDContext physically scans segments for their maximum RID
// using a bounded worker pool (min(runtime.GOMAXPROCS(0), 8)) when scanning
// multiple segments, stopping promptly when ctx is canceled or its deadline
// expires.
func ScanSegmentsMaxRIDContext(ctx context.Context, segments []RIDWatermarkSegment) (uint64, int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	if len(segments) == 0 {
		return 0, 0, nil
	}
	if len(segments) == 1 {
		segMax, didScan, err := scanSegmentMaxRIDContext(ctx, segments[0].Path, segments[0].FileID)
		if err != nil {
			return 0, 0, err
		}
		scanned := 0
		if didScan {
			scanned = 1
		}
		return segMax, scanned, nil
	}

	workers := runtime.GOMAXPROCS(0)
	if workers > ridWatermarkMaxScanWorkers {
		workers = ridWatermarkMaxScanWorkers
	}
	if workers < 1 {
		workers = 1
	}
	if workers > len(segments) {
		workers = len(segments)
	}

	var (
		nextIdx      atomic.Int64
		stop         atomic.Bool
		mu           sync.Mutex
		firstErr     error
		maxRID       uint64
		scannedCount int
	)

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			var localMax uint64
			localScanned := 0
			for {
				if stop.Load() {
					break
				}
				if err := ctx.Err(); err != nil {
					stop.Store(true)
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					break
				}
				idx := int(nextIdx.Add(1) - 1)
				if idx >= len(segments) {
					break
				}
				seg := segments[idx]
				segMax, didScan, err := scanSegmentMaxRIDContext(ctx, seg.Path, seg.FileID)
				if err != nil {
					stop.Store(true)
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					break
				}
				if didScan {
					localScanned++
				}
				if segMax > localMax {
					localMax = segMax
				}
			}
			mu.Lock()
			scannedCount += localScanned
			if localMax > maxRID {
				maxRID = localMax
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return 0, scannedCount, firstErr
	}
	if err := ctx.Err(); err != nil {
		return 0, scannedCount, err
	}
	return maxRID, scannedCount, nil
}

func scanSegmentMaxRIDContext(ctx context.Context, path string, fileID uint32) (uint64, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	reader, err := NewReaderWithBufferSize(path, fileID, ridWatermarkScanReaderBufferSize)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, err
	}
	RIDWatermarkScannedSegments.Add(1)
	reader.DisableValueDecode()
	var maxRID uint64
	var records uint64
	for {
		if records&1023 == 0 {
			if err := ctx.Err(); err != nil {
				_ = reader.Close()
				return 0, false, err
			}
		}
		records++
		rid, _, err := reader.ReadNextMeta()
		if err == nil {
			if rid > maxRID {
				maxRID = rid
			}
			continue
		}
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			break
		}
		_ = reader.Close()
		return 0, false, err
	}
	if err := reader.Close(); err != nil {
		return 0, false, err
	}
	return maxRID, true, nil
}
