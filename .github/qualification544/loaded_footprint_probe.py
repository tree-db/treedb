"""Add in-memory Windows certificate attribution to an exact checkout."""
from pathlib import Path
import shutil


def replace(path, old, new):
    path = Path(path)
    source = path.read_text(encoding="utf-8")
    if source.count(old) != 1:
        raise ValueError(f"{path}: expected one occurrence of {old!r}")
    path.write_text(source.replace(old, new), encoding="utf-8")


cert = "internal/compactioncert/cert.go"
replace(
    cert,
    "func measureStorageDir(dir string) (diskMetrics, error) {\n",
    """func measureStorageDir(dir string) (diskMetrics, error) {
	return measureStorageDirBreakdown(dir, nil)
}

func measureStorageDirBreakdown(dir string, details *footprintProbeBreakdown) (diskMetrics, error) {
""",
)
replace(
    cert,
    "metrics, err := measureStorageDirOnce(cleanRoot)",
    "metrics, err := measureStorageDirOnce(cleanRoot, details)",
)
replace(
    cert,
    """func measureStorageDirOnce(cleanRoot string) (diskMetrics, error) {
	var m diskMetrics
""",
    """func measureStorageDirOnce(cleanRoot string, details *footprintProbeBreakdown) (diskMetrics, error) {
	var m diskMetrics
	if details != nil {
		*details = footprintProbeBreakdown{}
	}
""",
)
for anchor, kind in [
    ('case strings.HasPrefix(relSlash, "leaf_vlog/"):', "Leaf"),
    ('case strings.HasPrefix(relSlash, "value_vlog/"):', "Value"),
]:
    replace(
        cert,
        anchor,
        anchor + f"""
			if details != nil {{
				details.{kind}.record(d.Name(), size)
			}}""",
    )
for anchor, kind in [
    ('case strings.HasPrefix(relSlash, "column_assets/"):', "Column"),
    ('case relSlash == "index.db":', "Index"),
]:
    replace(
        cert,
        anchor,
        anchor + f"""
			if details != nil {{
				details.{kind} += size
			}}""",
    )

scenarios = "internal/compactioncert/scenarios.go"
replace(
    scenarios,
    """	if err := observeAndConverge(ctx, dir, spec.Budgets, statsFn, compactionsBeforeWrites, &writeOps, &liveBytes, &totalWritten, getWriterErr, writerStopCh, writerDoneCh, res); err != nil {
		return err
	}
""",
    """	var probe *footprintProbe
	if encrypted {
		probe = new(footprintProbe)
	}
	if err := observeAndConverge(ctx, dir, spec.Budgets, statsFn, compactionsBeforeWrites, &writeOps, &liveBytes, &totalWritten, getWriterErr, writerStopCh, writerDoneCh, res, probe); err != nil {
		probe.report(res)
		return err
	}
""",
)
replace(
    scenarios,
    """	closeStart := time.Now()
	closeErr := closeBoth()
""",
    """	var footprintAudit *footprintProbeAudit
	if probe != nil && (res.FinalBloatRatio > spec.Budgets.MaxFinalBloatRatio || res.FinalLeafVLogFiles > spec.Budgets.MaxFinalLeafVLogFiles) && ctx.Err() == nil {
		auditCtx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
		plan, planErr := mgr.CompactStoragePlan(auditCtx, collections.CompactStorageOptions{})
		cancel()
		footprintAudit = newFootprintProbeAudit(plan.Storage, planErr)
	}
	defer func() {
		probe.report(res)
		footprintAudit.report(res.ID)
	}()

	closeStart := time.Now()
	closeErr := closeBoth()
""",
)
replace(
    scenarios,
    """	res *CaseResult,
) error {
	var (
		peakStorage""",
    """	res *CaseResult,
	loadProbe ...*footprintProbe,
) error {
	var probe *footprintProbe
	if len(loadProbe) != 0 {
		probe = loadProbe[0]
	}
	var latestBreakdown footprintProbeBreakdown
	var breakdown *footprintProbeBreakdown
	if probe != nil {
		breakdown = &latestBreakdown
	}
	var (
		peakStorage""",
)
replace(
    scenarios,
    "m, err := measureStorageDir(dir)",
    "m, err := measureStorageDirBreakdown(dir, breakdown)",
)
replace(
    scenarios,
    """		if _, err := sampleDisk(); err != nil {
			return fmt.Errorf("sample disk during writes: %w", err)
		}
		st := statsFn()
""",
    """		currentDisk, err := sampleDisk()
		if err != nil {
			return fmt.Errorf("sample disk during writes: %w", err)
		}
		st := statsFn()
		probe.record("active", currentDisk, latestBreakdown, st, writeOps.Load(), liveBytes.Load(), false)
""",
)
replace(
    scenarios,
    """		if converged || time.Now().After(settleDeadline) {
			break
		}
""",
    """		finished := converged || time.Now().After(settleDeadline)
		probe.record("settle", finalDisk, latestBreakdown, st, writeOps.Load(), curLive, finished)
		if finished {
			break
		}
""",
)


# Expose only the durable slot state already copied by Stats.
replace(
    "engine/db/durable_root_stats.go",
    '\tstats["treedb.durable_root.slot1.commit_seq"] = strconv.FormatUint(selected.slotCommit[1], 10)',
    '''\tstats["treedb.durable_root.slot1.commit_seq"] = strconv.FormatUint(selected.slotCommit[1], 10)
\tfor i, slot := range selected.slotRecord {
\t\tprefix := "qualification.slot" + strconv.Itoa(i)
\t\tstats[prefix+".pages"] = strconv.FormatUint(slot.TotalPages, 10)
\t\tstats[prefix+".free"] = strconv.FormatUint(slot.FreelistFreeCount, 10)
\t\tstats[prefix+".retired"] = strconv.FormatUint(slot.FreelistRetiredCount, 10)
\t\tstats[prefix+".generation"] = strconv.FormatUint(slot.Freelist.GenerationID, 10)
\t}''',
)

shutil.copyfile(
    Path(__file__).with_name("loaded_footprint_probe.go.txt"),
    "internal/compactioncert/loaded_footprint_probe.go",
)
