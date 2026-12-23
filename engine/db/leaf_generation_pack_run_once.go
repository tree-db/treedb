package db

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"treedb.dev/internal/transactionowner"
)

// LeafGenerationPackRunOnceStats describes one bounded admission/evaluation pass
// for leaf-generation packing.
type LeafGenerationPackRunOnceStats struct {
	Plan      LeafGenerationPlan
	Selection LeafGenerationPackSelection
	Pack      LeafGenerationPackStats
	// Transition is present only for an accepted private-COW leaf pack. It also
	// survives an accepted finalizer error; Ran retains its successful-run meaning.
	Transition LeafGenerationPackTransition
	Ran        bool
	// PartialProgress reports that a bounded planning slice saved forward
	// subtree cursor progress before returning ErrLeafGenerationScanIncomplete.
	PartialProgress bool
	SkipReason      string
}

// LeafGenerationPackRunOnce computes the current plan, applies bounded
// selection, and either runs one pack pass or reports why it skipped.
func (db *DB) LeafGenerationPackRunOnce(ctx context.Context, opts LeafGenerationPackFromPlanOptions) (LeafGenerationPackRunOnceStats, error) {
	return db.leafGenerationPackRunOnce(ctx, opts, true)
}

// TryLeafGenerationPackRunOnce computes the current plan, applies bounded
// selection, and acquires the backend maintenance lock without waiting before
// running the rewrite. If another operation already holds maintenanceMu when
// packing is about to begin, it returns ErrMaintenanceBusy immediately with
// SkipReason="maintenance_busy".
func (db *DB) TryLeafGenerationPackRunOnce(ctx context.Context, opts LeafGenerationPackFromPlanOptions) (LeafGenerationPackRunOnceStats, error) {
	return db.leafGenerationPackRunOnceWithOwnerAndTryLock(ctx, opts, true, nil, true)
}

// LeafGenerationPackRunOnceForPrivateCOW runs only this equivalent physical
// rewrite for the cache's originally bound owner. The caller keeps its flush
// lease through basis refresh; this method grants no callback a publisher role.
func (db *DB) LeafGenerationPackRunOnceForPrivateCOW(owner *transactionowner.Owner, ctx context.Context, opts LeafGenerationPackFromPlanOptions) (LeafGenerationPackRunOnceStats, error) {
	if db == nil || owner == nil || owner != db.privateCOWOwner {
		return LeafGenerationPackRunOnceStats{}, ErrNativeSemanticUnsupported
	}
	if err := db.CheckStorageMaintenanceReady(); err != nil {
		return LeafGenerationPackRunOnceStats{}, err
	}
	// Activation must not cross a preexisting unowned pass. Active private COW
	// uses its original owner; no logical mutation or command coverage is granted.
	tracked := false
	if !db.nativeSemanticActive.Load() {
		var err error
		tracked, err = db.beginSemanticBackendOperation(nil, false)
		if err != nil {
			return LeafGenerationPackRunOnceStats{}, err
		}
	}
	defer db.endSemanticBackendOperation(tracked)
	return db.leafGenerationPackRunOnceWithOwner(ctx, opts, true, owner)
}

func (db *DB) leafGenerationPackRunOnce(ctx context.Context, opts LeafGenerationPackFromPlanOptions, lockMaintenance bool) (LeafGenerationPackRunOnceStats, error) {
	return db.leafGenerationPackRunOnceWithOwner(ctx, opts, lockMaintenance, nil)
}

func (db *DB) leafGenerationPackRunOnceWithOwner(ctx context.Context, opts LeafGenerationPackFromPlanOptions, lockMaintenance bool, owner *transactionowner.Owner) (LeafGenerationPackRunOnceStats, error) {
	return db.leafGenerationPackRunOnceWithOwnerAndTryLock(ctx, opts, lockMaintenance, owner, false)
}

func (db *DB) leafGenerationPackRunOnceWithOwnerAndTryLock(ctx context.Context, opts LeafGenerationPackFromPlanOptions, lockMaintenance bool, owner *transactionowner.Owner, tryLock bool) (LeafGenerationPackRunOnceStats, error) {
	var stats LeafGenerationPackRunOnceStats
	plan, err := db.leafGenerationPlan(ctx, leafGenerationPackFromPlanPlanOptions(opts), owner)
	if err != nil {
		var incErr leafGenerationScanIncompleteError
		if errors.As(err, &incErr) && incErr.saved > 0 {
			stats.PartialProgress = true
		}
		return stats, err
	}
	stats.Plan = plan
	if plan.Admission != leafGenerationPlanAdmissionEligible {
		stats.SkipReason = fmt.Sprintf("plan_admission:%s", plan.Admission)
		return stats, nil
	}
	selection, err := SelectLeafGenerationPackCandidatesWithContext(ctx, plan, leafGenerationPackFromPlanSelectOptions(opts))
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return stats, err
		}
		stats.SkipReason = fmt.Sprintf("selection:%v", err)
		return stats, nil
	}
	stats.Selection = selection
	packOpts := leafGenerationPackFromPlanPackOptions(opts, selection.GenerationIDs)
	packOpts.privateCOWOwner = owner
	if tryLock && lockMaintenance {
		if !db.maintenanceMu.TryLock() {
			stats.SkipReason = "maintenance_busy"
			return stats, ErrMaintenanceBusy
		}
		defer db.maintenanceMu.Unlock()
		lockMaintenance = false
	}
	packStats, err := db.leafGenerationPackSelected(ctx, packOpts, selectedLeafGenerationPackPlan(selection), lockMaintenance)
	stats.Transition = packStats.transition
	if err != nil {
		if isLeafGenerationPackCandidateGoneError(err, selection.GenerationIDs) {
			stats.SkipReason = "candidate_generation_gone"
			return stats, nil
		}
		return stats, err
	}
	stats.Pack = packStats
	stats.Ran = true
	return stats, nil
}

// isLeafGenerationPackCandidateGoneError reports whether err is the exact
// disappeared or non-sealed candidate error emitted by
// resolveLeafGenerationPackSourceFileIDs for one of the planned candidateIDs.
func isLeafGenerationPackCandidateGoneError(err error, candidateIDs []uint64) bool {
	if err == nil || len(candidateIDs) == 0 {
		return false
	}
	msg := err.Error()
	const prefix = "leaf generation pack: generation "
	if !strings.HasPrefix(msg, prefix) {
		return false
	}
	rest := msg[len(prefix):]
	space := strings.IndexByte(rest, ' ')
	if space <= 0 {
		return false
	}
	genID, parseErr := strconv.ParseUint(rest[:space], 10, 64)
	if parseErr != nil {
		return false
	}
	found := false
	for _, id := range candidateIDs {
		if id == genID {
			found = true
			break
		}
	}
	if !found {
		return false
	}
	suffix := rest[space+1:]
	if suffix == "not found" {
		return true
	}
	const statePrefix = `state="`
	wantSuffix := fmt.Sprintf(`", want %q`, leafGenerationStateSealed)
	return strings.HasPrefix(suffix, statePrefix) && strings.HasSuffix(suffix, wantSuffix)
}
