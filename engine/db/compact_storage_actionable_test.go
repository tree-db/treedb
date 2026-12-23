package db

import (
	"testing"
)

func TestCompactStorageIndexDebtActionableAndSkipReason(t *testing.T) {
	// 58 / 232 pages (25.0% freelist): below the 64-page minimum shared by
	// CompactStorageFull, bg_vacuum, and shouldSkipUnforcedVacuum.
	rep := IndexVacuumTriggerReport{
		TotalPages:                  232,
		FreelistReclaimableValid:    true,
		FreelistReclaimablePages:    58,
		FreelistReclaimableRatioPPM: 250_000,
	}

	var full CompactStorageDebt
	populateCompactStorageIndexDebtWithSlotCopies(CompactStorageOptions{Mode: CompactStorageFull}, rep, 1, &full)
	if full.IndexVacuumRequired || full.IndexVacuumActionable {
		t.Fatalf("full 58/232: required=%v actionable=%v want false/false", full.IndexVacuumRequired, full.IndexVacuumActionable)
	}
	if full.IndexVacuumSkipReason != "freelist_below_min_pages" {
		t.Fatalf("full 58/232 skip_reason=%q want freelist_below_min_pages", full.IndexVacuumSkipReason)
	}

	var exh CompactStorageDebt
	populateCompactStorageIndexDebtWithSlotCopies(CompactStorageOptions{Mode: CompactStorageExhaustive}, rep, 1, &exh)
	if !exh.IndexVacuumRequired || exh.IndexVacuumReason != "freelist" {
		t.Fatalf("exhaustive 58/232: required=%v reason=%q want true/freelist", exh.IndexVacuumRequired, exh.IndexVacuumReason)
	}
	if exh.IndexVacuumActionable || exh.IndexVacuumSkipReason != "freelist_below_min_pages" {
		t.Fatalf("exhaustive 58/232: actionable=%v skip_reason=%q want false/freelist_below_min_pages", exh.IndexVacuumActionable, exh.IndexVacuumSkipReason)
	}

	// 64 / 256 pages (25.0% freelist): meets both thresholds -> actionable.
	repActionable := IndexVacuumTriggerReport{
		TotalPages:                  256,
		FreelistReclaimableValid:    true,
		FreelistReclaimablePages:    64,
		FreelistReclaimableRatioPPM: 250_000,
	}
	var fullAct CompactStorageDebt
	populateCompactStorageIndexDebtWithSlotCopies(CompactStorageOptions{Mode: CompactStorageFull}, repActionable, 1, &fullAct)
	if !fullAct.IndexVacuumRequired || !fullAct.IndexVacuumActionable || fullAct.IndexVacuumSkipReason != "" {
		t.Fatalf("full 64/256: required=%v actionable=%v skip_reason=%q", fullAct.IndexVacuumRequired, fullAct.IndexVacuumActionable, fullAct.IndexVacuumSkipReason)
	}

	// 100 / 1000 pages (10.0% freelist): meets page floor, below ratio floor.
	repLowRatio := IndexVacuumTriggerReport{
		TotalPages:                  1000,
		FreelistReclaimableValid:    true,
		FreelistReclaimablePages:    100,
		FreelistReclaimableRatioPPM: 100_000,
	}
	var fullRatio CompactStorageDebt
	populateCompactStorageIndexDebtWithSlotCopies(CompactStorageOptions{Mode: CompactStorageFull}, repLowRatio, 1, &fullRatio)
	if fullRatio.IndexVacuumActionable || fullRatio.IndexVacuumSkipReason != "freelist_below_ratio" {
		t.Fatalf("full 100/1000: actionable=%v skip_reason=%q want false/freelist_below_ratio", fullRatio.IndexVacuumActionable, fullRatio.IndexVacuumSkipReason)
	}
}
