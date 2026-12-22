package caching

import (
	"errors"
	"fmt"

	"treedb.dev/internal/valuelog"
)

func (db *DB) initSeqRecycler() {
	if db == nil {
		return
	}
	if provider, ok := db.backend.(interface{ ValueLogSeqRecycler() *valuelog.SeqRecycler }); ok {
		db.seqRecycler = provider.ValueLogSeqRecycler()
	}
	if db.seqRecycler == nil {
		db.seqRecycler = valuelog.NewSeqRecycler(valuelog.SeqRecyclerOptions{
			Dirs:     []string{db.valueLogDir, db.leafLogDir},
			RootDir:  db.rootDir,
			Managers: []*valuelog.Manager{db.valueLogReader},
		})
	} else {
		db.seqRecycler.AddDir(db.valueLogDir)
		db.seqRecycler.AddDir(db.leafLogDir)
		db.seqRecycler.AddManager(db.valueLogReader)
	}
	db.seqRecycler.AddOccupancySource(db.collectCachingOccupiedSeqs)
	if notifier, ok := db.backend.(interface{ NoteRecycledLeafLogFileID(uint32) }); ok {
		db.noteRecycledLeafLogFn = notifier.NoteRecycledLeafLogFileID
	}
	if forgetter, ok := db.backend.(interface{ ForgetRecycledLeafLogFileID(uint32) }); ok {
		db.forgetRecycledLeafLogFn = forgetter.ForgetRecycledLeafLogFileID
	}
}

func (db *DB) noteRecycledLeafLogSeq(seq uint32) {
	if db == nil || seq == 0 || db.noteRecycledLeafLogFn == nil {
		return
	}
	fileID, err := valuelog.EncodeFileID(uint32(leafLogLaneID), seq)
	if err != nil {
		return
	}
	db.noteRecycledLeafLogFn(fileID)
}

func (db *DB) forgetRecycledLeafLogSeq(seq uint32) {
	if db == nil || seq == 0 || db.forgetRecycledLeafLogFn == nil {
		return
	}
	fileID, err := valuelog.EncodeFileID(uint32(leafLogLaneID), seq)
	if err != nil {
		return
	}
	db.forgetRecycledLeafLogFn(fileID)
}

// collectCachingOccupiedSeqs reports active writer-lane sequences and in-flight
// unpublished file IDs without acquiring any l.vlogMu (avoiding AB-BA deadlock
// with rotateValueLogMuHeldCapture, which calls Reserve while holding l.vlogMu).
//
// Lock order: SeqRecycler.mu -> leafLogAppendMu.RLock / lane.inFlightValueLogMu.
func (db *DB) collectCachingOccupiedSeqs(laneID uint32, dst map[uint32]struct{}) error {
	if db == nil || dst == nil {
		return nil
	}
	markFileIDs := func(l *lane) {
		if l == nil {
			return
		}
		if seq := l.loadVlogSeqAtomic(); seq > 0 && uint32(l.id) == laneID {
			dst[uint32(seq)] = struct{}{}
		}
		var inFlight map[uint32]struct{}
		l.collectInFlightValueLogFileIDs(&inFlight)
		for fid := range inFlight {
			fl, fseq := valuelog.DecodeFileID(fid)
			if fl == laneID && fseq > 0 {
				dst[fseq] = struct{}{}
			}
		}
	}
	if laneID == uint32(leafLogLaneID) {
		if seq := db.leafLogAppendSeq.Load(); seq > 0 {
			dst[seq] = struct{}{}
		}
		for _, l := range db.leafLogAppendLanesSnapshot() {
			markFileIDs(l)
		}
		return nil
	}
	if db.nativeRootValueLogAppendShared && len(db.nativeRootValueLogAppendLanes) > 0 && uint32(db.nativeRootValueLogAppendLanes[0].id) == laneID {
		if seq := db.nativeRootValueLogAppendSeq.Load(); seq > 0 {
			dst[seq] = struct{}{}
		}
	}
	for _, l := range db.allValueLogWriterLanesSnapshot() {
		markFileIDs(l)
	}
	return nil
}

// nextValueLogSeqMuHeld allocates the next segment sequence for l (caller must
// hold l.vlogMu). When l approaches maxSegmentSeq (or has already wrapped), it
// delegates to db.seqRecycler and returns fromRecycler=true so the caller
// releases the in-flight reservation once the file is created/rotated or fails.
func (db *DB) nextValueLogSeqMuHeld(l *lane) (nextSeq int, fromRecycler bool, allowWrap bool, err error) {
	if db == nil || l == nil {
		return 0, false, false, errWALUnavailable
	}
	if db.isLeafLogAppendLane(l) {
		return db.reserveLeafLogAppendSequenceWithRecycle(0)
	}
	if db.isSharedNativeRootValueLogAppendLane(l) {
		return db.nextNativeRootValueLogAppendSeqWithRecycle()
	}
	laneID := uint32(l.id)
	cur := uint32(l.vlogSeq)
	if db.seqRecycler != nil && db.seqRecycler.ShouldRecycle(laneID, cur) {
		recSeq, wrapped, recErr := db.seqRecycler.Reserve(laneID, cur)
		if recErr != nil {
			if errors.Is(recErr, valuelog.ErrSegmentIDRange) {
				return 0, false, false, fmt.Errorf("cachingdb: value-log lane %d sequence space exhausted: %w", laneID, recErr)
			}
			return 0, false, false, recErr
		}
		return int(recSeq), true, wrapped || db.seqRecycler.IsWrapped(laneID), nil
	}
	return l.vlogSeq + 1, false, false, nil
}
