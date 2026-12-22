package db

import (
	"os"
	"path/filepath"

	"treedb.dev/engine/page"
	"treedb.dev/internal/valuelog"
)

func (db *DB) initValueLogSeqRecycler(layout storageLayout) {
	if db == nil {
		return
	}
	r := valuelog.NewSeqRecycler(valuelog.SeqRecyclerOptions{
		Dirs:     []string{layout.valueVLogDir, layout.leafVLogDir},
		RootDir:  db.dir,
		Managers: []*valuelog.Manager{db.valueLogManager},
		Sources: []valuelog.SeqOccupancySource{
			db.collectLeafManifestOccupiedSeqs,
		},
	})
	db.valueLogSeqRecycler = r
}

// ValueLogSeqRecycler returns the DB's per-lane deleted-seq recycler used to
// avoid permanent 23-bit ErrSegmentIDRange exhaustion near maxSegmentSeq.
func (db *DB) ValueLogSeqRecycler() *valuelog.SeqRecycler {
	if db == nil {
		return nil
	}
	return db.valueLogSeqRecycler
}

func (db *DB) collectLeafManifestOccupiedSeqs(lane uint32, dst map[uint32]struct{}) error {
	if db == nil || lane != rewriteLeafLogLaneID {
		return nil
	}
	db.mu.RLock()
	manifest := db.leafGenerationManifest
	if manifest != nil {
		manifest.collectAllFileIDs(lane, dst)
	}
	db.mu.RUnlock()

	db.leafGenerationPendingMu.Lock()
	for _, rawFileID := range db.leafGenerationPendingFileIDs {
		if rawFileID == 0 {
			continue
		}
		l, seq := valuelog.DecodeSegmentID(rawFileID)
		if l == lane && seq > 0 {
			dst[seq] = struct{}{}
		}
	}
	for rawFileID := range db.recycledLeafRawFileIDs {
		if rawFileID == 0 {
			continue
		}
		l, seq := valuelog.DecodeSegmentID(rawFileID)
		if l == lane && seq > 0 {
			dst[seq] = struct{}{}
		}
	}
	db.leafGenerationPendingMu.Unlock()
	return nil
}

func (db *DB) noteRecycledLeafRawFileID(rawFileID uint32) {
	if db == nil || rawFileID == 0 {
		return
	}
	db.leafGenerationPendingMu.Lock()
	if db.recycledLeafRawFileIDs == nil {
		db.recycledLeafRawFileIDs = make(map[uint32]struct{}, 4)
	}
	db.recycledLeafRawFileIDs[rawFileID] = struct{}{}
	db.leafGenerationPendingMu.Unlock()
}

func (db *DB) forgetRecycledLeafRawFileID(rawFileID uint32) {
	if db == nil || rawFileID == 0 {
		return
	}
	db.leafGenerationPendingMu.Lock()
	delete(db.recycledLeafRawFileIDs, rawFileID)
	db.leafGenerationPendingMu.Unlock()
}

func (db *DB) isRecycledLeafRawFileID(rawFileID uint32) bool {
	if db == nil || rawFileID == 0 {
		return false
	}
	db.leafGenerationPendingMu.Lock()
	_, ok := db.recycledLeafRawFileIDs[rawFileID]
	db.leafGenerationPendingMu.Unlock()
	return ok
}

// NoteRecycledLeafLogFileID marks a recycled lane-255 fileID (either raw or
// encoded ValueLogFileID) so leaf_generation_manifest staging allows
// registering it even when seq <= current maxSeq.
func (db *DB) NoteRecycledLeafLogFileID(fileID uint32) {
	if db == nil || fileID == 0 {
		return
	}
	rawFileID := page.ValueLogSegmentID(fileID)
	l, seq := valuelog.DecodeSegmentID(rawFileID)
	if l != rewriteLeafLogLaneID || seq == 0 {
		return
	}
	db.noteRecycledLeafRawFileID(rawFileID)
}

// ForgetRecycledLeafLogFileID clears a recycled lane-255 marker when segment
// creation is aborted before any file is installed on disk.
func (db *DB) ForgetRecycledLeafLogFileID(fileID uint32) {
	if db == nil || fileID == 0 {
		return
	}
	rawFileID := page.ValueLogSegmentID(fileID)
	l, seq := valuelog.DecodeSegmentID(rawFileID)
	if l != rewriteLeafLogLaneID || seq == 0 {
		return
	}
	db.forgetRecycledLeafRawFileID(rawFileID)
}

func (db *DB) forgetRecycledLeafIfAbsent(leafDir string, segments []rewriteCreatedSegment) {
	if db == nil || len(segments) == 0 {
		return
	}
	for _, seg := range segments {
		if seg.fileID == 0 {
			continue
		}
		rawFileID := page.ValueLogSegmentID(seg.fileID)
		l, seq := valuelog.DecodeSegmentID(rawFileID)
		if l != rewriteLeafLogLaneID || seq == 0 {
			continue
		}
		destPath := filepath.Join(leafDir, filepath.Base(seg.path))
		if seg.path == "" || leafDir == "" {
			destPath = leafGenerationFallbackPath(db.dir, seg.fileID)
		}
		if destPath != "" {
			if _, statErr := os.Lstat(destPath); !os.IsNotExist(statErr) {
				continue
			}
		}
		db.forgetRecycledLeafRawFileID(rawFileID)
	}
}

func (db *DB) recycleRewriteLaneSeq(exhausted map[uint32]struct{}) (lane uint32, seq uint32, ok bool, err error) {
	if db == nil || db.valueLogSeqRecycler == nil {
		return 0, 0, false, nil
	}
	reserved := make(map[uint32]struct{}, 2)
	reserved[rewriteLeafLogLaneID] = struct{}{}
	reserved[SystemValueLogLaneID] = struct{}{}
	if db.valueLogManager != nil {
		for _, l := range db.valueLogManager.ReservedRewriteLanes() {
			reserved[l] = struct{}{}
		}
	}
	if db.indexOuterLeavesInValueLog {
		reserved[rewriteLeafLogLaneID] = struct{}{}
	}
	for l := uint32(rewriteLeafLogLaneID - 1); ; l-- {
		if _, skip := reserved[l]; !skip {
			if _, alreadyExhausted := exhausted[l]; !alreadyExhausted || len(exhausted) > 0 {
				// Pass cur=0 so the ceiling sequence itself remains recyclable
				// when genuinely free; active/live sequences on lane l are
				// already excluded by disk, manager, and writer occupancy sources.
				// MarkWrapped explicitly so subsequent rotations on lane l stay
				// on the recycler rather than attempting blind reusedSeq+1.
				candSeq, _, recErr := db.valueLogSeqRecycler.Reserve(l, 0)
				if recErr == nil {
					db.valueLogSeqRecycler.MarkWrapped(l)
					return l, candSeq, true, nil
				}
				if recErr != valuelog.ErrSegmentIDRange {
					return 0, 0, false, recErr
				}
			}
		}
		if l == 0 {
			break
		}
	}
	return 0, 0, false, nil
}
