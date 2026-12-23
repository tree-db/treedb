package db

import (
	"math"
	"slices"

	"treedb.dev/internal/pager"
)

const (
	maxPhysicalRootRewriteEntries = 8192
	maxPhysicalRootRetiredEntries = 65536
)

type physicalRootRewriteEntry struct {
	newRootID        uint64
	minBaseCommitSeq uint64
	fromCommitSeq    uint64
}

// resetPhysicalRootRewritesLocked clears physical-only root rewrite certificates
// and retired-page history when switching to a different pager instance.
// Callers must hold db.mu.
func (db *DB) resetPhysicalRootRewritesLocked(p *pager.Pager) {
	if db == nil {
		return
	}
	db.physicalRootRewritesMu.Lock()
	defer db.physicalRootRewritesMu.Unlock()
	if db.physicalRootRewritesPager != p {
		db.physicalRootRewritesPager = p
		db.physicalRootRewrites = nil
		db.physicalRootRewritesByLive = nil
		db.physicalRootRetiredSeq = nil
		db.physicalRootRetiredFloor = 0
		db.physicalRootRewritesActive.Store(false)
	}
}

// applyPhysicalRootRewriteCommit updates the DB's physical-only root rewrite
// certificates at the commit visibility boundary.
//
// Invariant: every entry oldRoot -> {newRoot, minBaseCommitSeq, fromCommitSeq}
// certifies that:
//  1. newRoot is currently live (never retired since the physical rewrite that
//     created it), and
//  2. newRoot is logically identical to the incarnation of oldRoot whose
//     observed baseCommitSeq lies in [minBaseCommitSeq, fromCommitSeq].
//
// Lower bound (minBaseCommitSeq): any commit that retires a page P records
// lastRetiredSeq[P] = commitSeq (or advances physicalRootRetiredFloor on map
// overflow, failing closed for all older baseCommitSeq). If P is later reused
// and physically rewritten, the new certificate's minBaseCommitSeq is strictly
// greater than lastRetiredSeq[P] (and physicalRootRetiredFloor), rejecting any
// domain that observed an earlier retired incarnation of P.
//
// Upper bound (fromCommitSeq): strictly precedes the physical rewrite commit
// that retired oldRoot, rejecting any domain that observes a later reuse of
// oldRoot.
//
// Target retirement: any subsequent commit that retires newRoot immediately
// invalidates all certificates targeting newRoot before newRoot can be
// reclaimed or reused by the freelist allocator.
func (db *DB) applyPhysicalRootRewriteCommit(p *pager.Pager, retired []uint64, relocations map[uint64]uint64, commitSeq uint64) {
	if db == nil || p == nil {
		return
	}
	if len(relocations) == 0 && len(retired) == 0 {
		return
	}
	db.physicalRootRewritesMu.Lock()
	defer db.physicalRootRewritesMu.Unlock()

	if db.physicalRootRewritesPager != p {
		db.physicalRootRewritesPager = p
		db.physicalRootRewrites = nil
		db.physicalRootRewritesByLive = nil
		db.physicalRootRetiredSeq = nil
		db.physicalRootRetiredFloor = 0
		db.physicalRootRewritesActive.Store(false)
	}

	removeOldKeyLocked := func(oldRoot uint64) {
		prev, ok := db.physicalRootRewrites[oldRoot]
		if !ok {
			return
		}
		delete(db.physicalRootRewrites, oldRoot)
		olds := db.physicalRootRewritesByLive[prev.newRootID]
		for i := range olds {
			if olds[i] == oldRoot {
				olds[i] = olds[len(olds)-1]
				olds = olds[:len(olds)-1]
				break
			}
		}
		if len(olds) == 0 {
			delete(db.physicalRootRewritesByLive, prev.newRootID)
		} else {
			db.physicalRootRewritesByLive[prev.newRootID] = olds
		}
	}

	invalidateLiveLocked := func(liveRoot uint64) {
		olds, ok := db.physicalRootRewritesByLive[liveRoot]
		if !ok {
			return
		}
		for _, oldRoot := range olds {
			delete(db.physicalRootRewrites, oldRoot)
		}
		delete(db.physicalRootRewritesByLive, liveRoot)
	}

	evictOldestRetiredLocked := func(keep int) {
		if len(db.physicalRootRetiredSeq) <= keep {
			return
		}
		if keep <= 0 {
			var maxSeq uint64
			for _, seq := range db.physicalRootRetiredSeq {
				if seq > maxSeq {
					maxSeq = seq
				}
			}
			if maxSeq > db.physicalRootRetiredFloor {
				db.physicalRootRetiredFloor = maxSeq
			}
			db.physicalRootRetiredSeq = nil
			return
		}
		seqs := make([]uint64, 0, len(db.physicalRootRetiredSeq))
		for _, seq := range db.physicalRootRetiredSeq {
			if seq > db.physicalRootRetiredFloor {
				seqs = append(seqs, seq)
			}
		}
		if len(seqs) > keep {
			slices.Sort(seqs)
			cutoff := seqs[len(seqs)-keep-1]
			if cutoff > db.physicalRootRetiredFloor {
				db.physicalRootRetiredFloor = cutoff
			}
		}
		for pid, seq := range db.physicalRootRetiredSeq {
			if seq <= db.physicalRootRetiredFloor {
				delete(db.physicalRootRetiredSeq, pid)
			}
		}
		if len(db.physicalRootRetiredSeq) == 0 {
			db.physicalRootRetiredSeq = nil
		}
	}

	evictOldestRewritesLocked := func(keep int, protectFromCommitSeq uint64) {
		if len(db.physicalRootRewrites) <= keep {
			return
		}
		type rewriteCandidate struct {
			oldRoot       uint64
			fromCommitSeq uint64
		}
		candidates := make([]rewriteCandidate, 0, len(db.physicalRootRewrites))
		for oldRoot, entry := range db.physicalRootRewrites {
			candidates = append(candidates, rewriteCandidate{
				oldRoot:       oldRoot,
				fromCommitSeq: entry.fromCommitSeq,
			})
		}
		slices.SortFunc(candidates, func(a, b rewriteCandidate) int {
			if a.fromCommitSeq != b.fromCommitSeq {
				if a.fromCommitSeq < b.fromCommitSeq {
					return -1
				}
				return 1
			}
			if a.oldRoot < b.oldRoot {
				return -1
			}
			if a.oldRoot > b.oldRoot {
				return 1
			}
			return 0
		})
		remaining := len(candidates)
		evictCount := 0
		for _, c := range candidates {
			if remaining <= keep {
				break
			}
			// Prefer retaining certificates written by the current commit as
			// long as total entries remain within maxPhysicalRootRewriteEntries.
			if c.fromCommitSeq >= protectFromCommitSeq && remaining <= maxPhysicalRootRewriteEntries {
				break
			}
			evictCount++
			remaining--
		}
		if evictCount == 0 {
			return
		}
		if remaining == 0 {
			db.physicalRootRewrites = nil
			db.physicalRootRewritesByLive = nil
			return
		}
		// Rebuild both indexes in one pass over survivors so evicting a long
		// single-root chain avoids quadratic slice scans and releases oversized
		// map/slice backing storage after large batches.
		rebuilt := make(map[uint64]physicalRootRewriteEntry, remaining)
		rebuiltByLive := make(map[uint64][]uint64, min(remaining, len(db.physicalRootRewritesByLive)))
		for _, c := range candidates[evictCount:] {
			entry := db.physicalRootRewrites[c.oldRoot]
			rebuilt[c.oldRoot] = entry
			rebuiltByLive[entry.newRootID] = append(rebuiltByLive[entry.newRootID], c.oldRoot)
		}
		db.physicalRootRewrites = rebuilt
		db.physicalRootRewritesByLive = rebuiltByLive
	}

	recordRetiredLocked := func(pids []uint64) {
		if len(pids) == 0 || commitSeq <= db.physicalRootRetiredFloor {
			return
		}
		if len(db.physicalRootRetiredSeq)+len(pids) > maxPhysicalRootRetiredEntries {
			// Deduplicate non-zero PIDs only on the overflow path so duplicate
			// entries in a single commit cannot trigger spurious eviction.
			uniquePIDs := make(map[uint64]struct{}, len(pids))
			newCount := 0
			for _, pid := range pids {
				if pid == 0 {
					continue
				}
				if _, seen := uniquePIDs[pid]; seen {
					continue
				}
				uniquePIDs[pid] = struct{}{}
				if _, exists := db.physicalRootRetiredSeq[pid]; !exists {
					newCount++
				}
			}
			if len(uniquePIDs) == 0 {
				return
			}
			if len(uniquePIDs) >= maxPhysicalRootRetiredEntries {
				// A single commit covers >= the cap: advance the floor to
				// commitSeq and drop the map rather than inserting entries
				// whose seq equals the floor (which would re-overflow on the
				// very next commit).
				db.physicalRootRetiredFloor = commitSeq
				db.physicalRootRetiredSeq = nil
				return
			}
			if len(db.physicalRootRetiredSeq)+newCount > maxPhysicalRootRetiredEntries {
				// Evict oldest retirement epochs down to half the cap (or
				// smaller if needed for uniquePIDs, since eviction can drop an
				// existing PID that will be reinserted at commitSeq).
				keep := min(maxPhysicalRootRetiredEntries/2, maxPhysicalRootRetiredEntries-len(uniquePIDs))
				evictOldestRetiredLocked(keep)
				if commitSeq <= db.physicalRootRetiredFloor {
					return
				}
			}
			if db.physicalRootRetiredSeq == nil {
				db.physicalRootRetiredSeq = make(map[uint64]uint64, max(64, len(uniquePIDs)))
			}
			for pid := range uniquePIDs {
				db.physicalRootRetiredSeq[pid] = commitSeq
			}
			return
		}
		if db.physicalRootRetiredSeq == nil {
			db.physicalRootRetiredSeq = make(map[uint64]uint64, max(64, len(pids)))
		}
		for _, pid := range pids {
			if pid != 0 {
				db.physicalRootRetiredSeq[pid] = commitSeq
			}
		}
	}

	if len(relocations) > 0 {
		if db.physicalRootRewrites == nil {
			initCap := min(maxPhysicalRootRewriteEntries, max(64, len(relocations)))
			db.physicalRootRewrites = make(map[uint64]physicalRootRewriteEntry, initCap)
			db.physicalRootRewritesByLive = make(map[uint64][]uint64, initCap)
		}
		var fromCommitSeq uint64
		if commitSeq > 0 {
			fromCommitSeq = commitSeq - 1
		}
		type relocItem struct {
			oldRoot          uint64
			newRoot          uint64
			minBaseCommitSeq uint64
			valid            bool
			chainedOlds      []uint64
		}
		items := make([]relocItem, 0, len(relocations))
		newTargets := make(map[uint64]struct{}, len(relocations))
		sourceKeys := make(map[uint64]struct{}, len(relocations))
		for oldRoot, newRoot := range relocations {
			if oldRoot == 0 || newRoot == 0 || oldRoot == newRoot {
				continue
			}
			sourceKeys[oldRoot] = struct{}{}
			newTargets[newRoot] = struct{}{}
			// Compute the lower bound for oldRoot's current incarnation BEFORE
			// recording this commit's retirements.
			priorRetired := db.physicalRootRetiredFloor
			if seq, ok := db.physicalRootRetiredSeq[oldRoot]; ok && seq > priorRetired {
				priorRetired = seq
			}
			var minBaseCommitSeq uint64
			valid := true
			if priorRetired == math.MaxUint64 {
				valid = false
			} else if priorRetired > 0 {
				minBaseCommitSeq = priorRetired + 1
			}
			items = append(items, relocItem{
				oldRoot:          oldRoot,
				newRoot:          newRoot,
				minBaseCommitSeq: minBaseCommitSeq,
				valid:            valid && minBaseCommitSeq <= fromCommitSeq,
			})
		}
		slices.SortFunc(items, func(a, b relocItem) int {
			if a.oldRoot < b.oldRoot {
				return -1
			}
			if a.oldRoot > b.oldRoot {
				return 1
			}
			return 0
		})
		// Phase 1: deterministically capture pre-commit chains and remove all
		// stale entries whose source key is being replaced or reused as a target.
		for i := range items {
			if chainedOlds, ok := db.physicalRootRewritesByLive[items[i].oldRoot]; ok {
				items[i].chainedOlds = chainedOlds
				delete(db.physicalRootRewritesByLive, items[i].oldRoot)
			}
		}
		for i := range items {
			removeOldKeyLocked(items[i].newRoot)
			removeOldKeyLocked(items[i].oldRoot)
		}
		// Phase 2: install new certificates and re-attach preserved chains.
		for _, item := range items {
			for _, chainedOld := range item.chainedOlds {
				if _, replaced := sourceKeys[chainedOld]; replaced {
					continue
				}
				if _, reusedTarget := newTargets[chainedOld]; reusedTarget {
					continue
				}
				entry, ok := db.physicalRootRewrites[chainedOld]
				if !ok {
					continue
				}
				entry.newRootID = item.newRoot
				db.physicalRootRewrites[chainedOld] = entry
				db.physicalRootRewritesByLive[item.newRoot] = append(db.physicalRootRewritesByLive[item.newRoot], chainedOld)
			}
			if item.valid {
				db.physicalRootRewrites[item.oldRoot] = physicalRootRewriteEntry{
					newRootID:        item.newRoot,
					minBaseCommitSeq: item.minBaseCommitSeq,
					fromCommitSeq:    fromCommitSeq,
				}
				db.physicalRootRewritesByLive[item.newRoot] = append(db.physicalRootRewritesByLive[item.newRoot], item.oldRoot)
			}
		}
		for _, pid := range retired {
			if _, isNewTarget := newTargets[pid]; isNewTarget {
				continue
			}
			invalidateLiveLocked(pid)
		}
		recordRetiredLocked(retired)
		if len(db.physicalRootRewrites) > maxPhysicalRootRewriteEntries {
			// Evict oldest certificates rather than clearing the entire map so
			// newly published certificates remain usable while keeping memory
			// bounded and strictly sound (eviction only fails closed).
			evictOldestRewritesLocked(maxPhysicalRootRewriteEntries/2, fromCommitSeq)
		}
		db.physicalRootRewritesActive.Store(len(db.physicalRootRewrites) > 0)
		return
	}

	if db.physicalRootRewritesActive.Load() {
		for _, pid := range retired {
			invalidateLiveLocked(pid)
		}
		db.physicalRootRewritesActive.Store(len(db.physicalRootRewrites) > 0)
	}
	recordRetiredLocked(retired)
}

// IsPhysicalRootRewrite reports whether newRootID is the currently live
// physical-only replacement for the incarnation of oldRootID observed at
// baseCommitSeq in pager p (with zero intervening logical mutations or page
// retirement/reuse).
func (db *DB) IsPhysicalRootRewrite(p *pager.Pager, oldRootID, baseCommitSeq, newRootID uint64) bool {
	if db == nil || p == nil || oldRootID == 0 || newRootID == 0 || oldRootID == newRootID {
		return false
	}
	if !db.physicalRootRewritesActive.Load() {
		return false
	}
	db.physicalRootRewritesMu.RLock()
	defer db.physicalRootRewritesMu.RUnlock()
	if db.physicalRootRewritesPager != p || len(db.physicalRootRewrites) == 0 {
		return false
	}
	entry, ok := db.physicalRootRewrites[oldRootID]
	return ok &&
		entry.newRootID == newRootID &&
		baseCommitSeq >= entry.minBaseCommitSeq &&
		baseCommitSeq <= entry.fromCommitSeq
}
