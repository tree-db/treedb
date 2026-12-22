package caching

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/valuelog"
)

const (
	envVlogAppendLanes                = "TREEDB_VLOG_APPEND_LANES"
	defaultMaxNativeRootValueLogLanes = 8
	maxNativeRootValueLogAppendLanes  = 16
)

func parseNativeRootValueLogAppendLanesOverride(raw string) int {
	v := strings.TrimSpace(raw)
	if v == "" {
		return 0
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return 0
	}
	if n > maxNativeRootValueLogAppendLanes {
		return maxNativeRootValueLogAppendLanes
	}
	return n
}

func envNativeRootValueLogAppendLanesOverride() int {
	v, ok := os.LookupEnv(envVlogAppendLanes)
	if !ok {
		return 0
	}
	return parseNativeRootValueLogAppendLanesOverride(v)
}

func (db *DB) resolveNativeRootValueLogAppendWidth() int {
	if db != nil && db.valueLogAppendLanesOverride > 0 {
		w := db.valueLogAppendLanesOverride
		if w > maxNativeRootValueLogAppendLanes {
			return maxNativeRootValueLogAppendLanes
		}
		return w
	}
	return nativeRootValueLogAppendWidth(db.journalLanesPhysicalCores, db.journalLanesGOMAXPROCS)
}

func nativeRootValueLogAppendWidth(physicalCores, gomaxprocs int) int {
	parallelism := physicalCores
	if parallelism <= 0 {
		parallelism = gomaxprocs
	} else if gomaxprocs > 0 && gomaxprocs < parallelism {
		parallelism = gomaxprocs
	}
	if parallelism <= 0 {
		parallelism = runtime.GOMAXPROCS(0)
	}
	switch {
	case parallelism >= defaultMaxNativeRootValueLogLanes:
		return defaultMaxNativeRootValueLogLanes
	case parallelism >= 4:
		return 4
	case parallelism >= 2:
		return 2
	default:
		return 1
	}
}

func (db *DB) initNativeRootValueLogAppendLanes() {
	db.initNativeRootValueLogAppendLanesWithWidth(db.resolveNativeRootValueLogAppendWidth())
}

func (db *DB) initNativeRootValueLogAppendLanesWithWidth(width int) {
	if db == nil || len(db.lanes) == 0 {
		return
	}
	indexes := make([]int, len(db.lanes))
	for i := range indexes {
		indexes[i] = i
	}
	if db.valueLogGenerationPolicy == uint8(backenddb.ValueLogGenerationHotWarmCold) && len(db.valueLogHotLanes) > 0 {
		indexes = db.valueLogHotLanes
	}
	db.nativeRootValueLogAppendLanes = make([]*lane, 0, len(indexes))
	for _, index := range indexes {
		db.nativeRootValueLogAppendLanes = append(db.nativeRootValueLogAppendLanes, &db.lanes[index])
	}
	if db.valueLogGenerationPolicy != uint8(backenddb.ValueLogGenerationHotWarmCold) || len(indexes) != 1 {
		return
	}
	canonical := db.nativeRootValueLogAppendLanes[0]
	if width < 1 {
		width = 1
	}
	if width > maxNativeRootValueLogAppendLanes {
		width = maxNativeRootValueLogAppendLanes
	}
	db.nativeRootValueLogAppendShared = width > 1
	db.nativeRootValueLogAppendSeq.Store(uint32(canonical.vlogSeq))
	canonical.vlogPrepMu.Lock()
	prepMaxWorkers := canonical.vlogPrepMaxWorkers
	canonical.vlogPrepMu.Unlock()
	for len(db.nativeRootValueLogAppendLanes) < width {
		aux := &lane{
			id:                      canonical.id,
			vlogGenerationClass:     vlogGenerationClassHot,
			vlogCompressionSelector: db.newValueLogCompressionSelector(),
			vlogSeq:                 canonical.vlogSeq,
			vlogPrepMaxWorkers:      prepMaxWorkers,
		}
		aux.vlogSeqAtomic.Store(int32(canonical.vlogSeq))
		db.nativeRootValueLogAppendLanes = append(db.nativeRootValueLogAppendLanes, aux)
	}
}

func (db *DB) nativeRootValueLogAppendLanesSnapshot() []*lane {
	if db == nil || len(db.nativeRootValueLogAppendLanes) == 0 {
		return nil
	}
	return db.nativeRootValueLogAppendLanes
}

func (db *DB) nativeRootValueLogAppendAuxLanesSnapshot() []*lane {
	if db == nil || !db.nativeRootValueLogAppendShared || len(db.nativeRootValueLogAppendLanes) <= 1 {
		return nil
	}
	return db.nativeRootValueLogAppendLanes[1:]
}

func (db *DB) isNativeRootValueLogAppendLane(l *lane) bool {
	if db == nil || l == nil {
		return false
	}
	for _, candidate := range db.nativeRootValueLogAppendLanes {
		if candidate == l {
			return true
		}
	}
	return false
}

func (db *DB) isSharedNativeRootValueLogAppendLane(l *lane) bool {
	return db != nil && db.nativeRootValueLogAppendShared && db.isNativeRootValueLogAppendLane(l)
}

func (db *DB) nativeRootValueLogAppendLaneForFileID(laneID, seq uint32) *lane {
	if db == nil || !db.nativeRootValueLogAppendShared || len(db.nativeRootValueLogAppendLanes) == 0 || uint32(db.nativeRootValueLogAppendLanes[0].id) != laneID {
		return nil
	}
	fileID, encodeErr := valuelog.EncodeFileID(laneID, seq)
	for _, l := range db.nativeRootValueLogAppendLanes {
		if l == nil {
			continue
		}
		l.vlogMu.Lock()
		matches := (l.vlogSeq == int(seq) && (l.vlogPath != "" || l.vlog != nil)) ||
			(encodeErr == nil && l.vlogUnsyncedRotatedPaths[fileID] != "")
		l.vlogMu.Unlock()
		if matches {
			return l
		}
	}
	return nil
}

func (db *DB) advanceNativeRootValueLogAppendSeqAtLeast(seq int) {
	if db == nil || !db.nativeRootValueLogAppendShared || seq <= 0 {
		return
	}
	need := uint32(seq)
	for {
		cur := db.nativeRootValueLogAppendSeq.Load()
		if cur >= need || db.nativeRootValueLogAppendSeq.CompareAndSwap(cur, need) {
			return
		}
	}
}

func (db *DB) nextNativeRootValueLogAppendSeq() (int, error) {
	seq, _, _, err := db.nextNativeRootValueLogAppendSeqWithRecycle()
	return seq, err
}

func (db *DB) nextNativeRootValueLogAppendSeqWithRecycle() (seq int, fromRecycler bool, allowWrap bool, err error) {
	if db == nil || !db.nativeRootValueLogAppendShared || len(db.nativeRootValueLogAppendLanes) == 0 {
		return 0, false, false, errWALUnavailable
	}
	laneID := db.nativeRootValueLogAppendLanes[0].id
	for {
		cur := db.nativeRootValueLogAppendSeq.Load()
		if db.seqRecycler != nil && db.seqRecycler.ShouldRecycle(uint32(laneID), cur) {
			recSeq, wrapped, recErr := db.seqRecycler.Reserve(uint32(laneID), cur)
			if recErr != nil {
				if errors.Is(recErr, valuelog.ErrSegmentIDRange) {
					return 0, false, false, fmt.Errorf("cachingdb: native-root value-log sequence space exhausted")
				}
				return 0, false, false, recErr
			}
			if wrapped {
				db.nativeRootValueLogSeqWrapped.Store(true)
			}
			return int(recSeq), true, wrapped || db.seqRecycler.IsWrapped(uint32(laneID)), nil
		}
		next := cur + 1
		if next <= cur {
			return 0, false, false, fmt.Errorf("cachingdb: native-root value-log sequence space exhausted")
		}
		if _, err := valuelog.EncodeFileID(uint32(laneID), next); err != nil {
			if errors.Is(err, valuelog.ErrSegmentIDRange) {
				return 0, false, false, fmt.Errorf("cachingdb: native-root value-log sequence space exhausted")
			}
			return 0, false, false, err
		}
		if db.seqRecycler != nil && db.seqRecycler.InFastTrackGuard(uint32(laneID), next) {
			claimed, routeToReserve := db.seqRecycler.ClaimAndAdvance(uint32(laneID), &db.nativeRootValueLogAppendSeq, cur, next)
			if claimed {
				return int(next), true, false, nil
			}
			if routeToReserve && !db.seqRecycler.IsWrapped(uint32(laneID)) {
				recSeq, wrapped, recErr := db.seqRecycler.Reserve(uint32(laneID), cur)
				if recErr != nil {
					if errors.Is(recErr, valuelog.ErrSegmentIDRange) {
						return 0, false, false, fmt.Errorf("cachingdb: native-root value-log sequence space exhausted")
					}
					return 0, false, false, recErr
				}
				if wrapped {
					db.nativeRootValueLogSeqWrapped.Store(true)
				}
				return int(recSeq), true, wrapped || db.seqRecycler.IsWrapped(uint32(laneID)), nil
			}
			continue
		}
		if db.nativeRootValueLogAppendSeq.CompareAndSwap(cur, next) {
			return int(next), false, false, nil
		}
	}
}

func (db *DB) allValueLogWriterLanesSnapshot() []*lane {
	if db == nil {
		return nil
	}
	lanes := make([]*lane, 0, len(db.lanes)+len(db.nativeRootValueLogAppendAuxLanesSnapshot()))
	for i := range db.lanes {
		lanes = append(lanes, &db.lanes[i])
	}
	lanes = append(lanes, db.nativeRootValueLogAppendAuxLanesSnapshot()...)
	return lanes
}
