package caching

import (
	"treedb.dev/engine/batch"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
)

// cowGenerationPreflight holds batch-local prediction inputs computed before
// acquiring writerMu so the publication lock hold only validates live COW state.
type cowGenerationPreflight struct {
	groups          [][]memtable.COWMutation
	n               int
	pointers        int
	journalArena    uint64
	journalArenaErr error
	allowPointers   bool
	valueLogEnabled bool
	eligibleIdxs    []int
	useEligibleIdxs bool
	built           bool
}

func (b *Batch) cowPopulatePredictionGroups(allowPointers bool, eligibleIdxs []int, useEligibleIdxs bool) ([][]memtable.COWMutation, int, int) {
	c := b.db.cow
	groups := b.cowState.predictionGroups
	storage := b.cowState.predictionStorage
	start := 0
	for i, count := range b.shardCnts {
		groups[i] = storage[start : start : start+count]
		start += count
	}
	pointers := 0
	nextEligible := 0
	for index, entry := range b.entries {
		m := memtable.COWMutation{Key: entry.Key, Value: entry.Value, Flags: node.FlagInline}
		if entry.Type == batch.OpDelete {
			m.Flags, m.Value = node.FlagTombstone, nil
		} else {
			if entry.Type == batch.OpPut {
				m.Timestamp, m.MVCC = entry.MVCCInput.LogicalTimestamp(entry.Key)
			}
			isEligible := false
			if allowPointers {
				if useEligibleIdxs {
					if nextEligible < len(eligibleIdxs) && eligibleIdxs[nextEligible] == index {
						isEligible = true
						nextEligible++
					}
				} else {
					isEligible = b.db.shouldWriteViaValueLogForKeyValue(entry.Key, entry.Value)
				}
			}
			if isEligible {
				m.Flags, m.Value = node.FlagPointer, nil
				pointers++
			}
		}
		i := b.shardIdxs[index]
		groups[i] = append(groups[i], m)
	}
	c.orderQualifiedMutationGroups(groups)
	return groups, len(b.entries), pointers
}

func (b *Batch) cowBuildGenerationPreflight(valueLogEnabled bool, eligibleIdxs []int, useEligibleIdxs bool) cowGenerationPreflight {
	pf := cowGenerationPreflight{
		valueLogEnabled: valueLogEnabled,
		eligibleIdxs:    eligibleIdxs,
		useEligibleIdxs: useEligibleIdxs,
		built:           true,
	}
	if b.db.cow.txnOwner != nil {
		pf.journalArena, pf.journalArenaErr = b.cowJournalArenaCharge()
	}
	if len(b.entries) != 0 || b.cowState.native == nil {
		// Predict pointers from batch-local eligibility only. allowValueLogPointers()
		// reads non-atomic lane paths when a hard cap is configured and is checked
		// strictly inside writerMu in cowGenerationRolloverWithPreflight.
		pf.allowPointers = valueLogEnabled && (!useEligibleIdxs || len(eligibleIdxs) > 0)
		pf.groups, pf.n, pf.pointers = b.cowPopulatePredictionGroups(pf.allowPointers, eligibleIdxs, useEligibleIdxs)
	}
	return pf
}

// cowGenerationRollover predicts path-copy pressure before producer placement
// or command append. The scalar is only a conservative rotation trigger: C1's
// shared budget remains the final admission authority. Pointer placement is
// predicted by the same existing eligibility policy; revisions change no sizes.
// The exact final resource charge remains admitted in canonical preparation.
// pressure requests one unlocked checkpoint join before any producer runs;
// it is not a reservation and cannot authorize later canonical preparation.
// pressureRollover identifies one optional pre-producer rollover attempt. Its
// caller must preserve that finite attempt across every unlocked loop re-entry.
func (b *Batch) cowGenerationRollover(allowPressureRollover bool) (_ *cowRollover, pressure bool, pressureRollover bool, _ error) {
	return b.cowGenerationRolloverWithPreflight(allowPressureRollover, nil)
}

func (b *Batch) cowGenerationRolloverWithPreflight(allowPressureRollover bool, pf *cowGenerationPreflight) (_ *cowRollover, pressure bool, pressureRollover bool, _ error) {
	c := b.db.cow
	var (
		groups          [][]memtable.COWMutation
		n, pointers     int
		journalArena    uint64
		hasJournalArena bool
	)
	if pf != nil && pf.built {
		if pf.journalArenaErr != nil {
			return nil, false, false, pf.journalArenaErr
		}
		journalArena = pf.journalArena
		hasJournalArena = true
		if len(b.entries) != 0 || b.cowState.native == nil {
			// When value-log is disabled or no entry is eligible for pointers,
			// allowValueLogPointers() cannot affect any FlagPointer mutation.
			if pf.valueLogEnabled && (!pf.useEligibleIdxs || len(pf.eligibleIdxs) > 0) {
				allowPointers := b.db.allowValueLogPointers()
				if allowPointers != pf.allowPointers {
					pf.allowPointers = allowPointers
					pf.groups, pf.n, pf.pointers = b.cowPopulatePredictionGroups(allowPointers, pf.eligibleIdxs, pf.useEligibleIdxs)
				}
			}
			groups, n, pointers = pf.groups, pf.n, pf.pointers
		}
	} else if len(b.entries) != 0 || b.cowState.native == nil {
		allowPointers := b.db.valueLogEnabled() && b.db.allowValueLogPointers()
		groups, n, pointers = b.cowPopulatePredictionGroups(allowPointers, nil, false)
	}
	control, err := b.cowKnownControlChargeWithPreflight(groups, n, pointers, journalArena, hasJournalArena)
	if err != nil {
		return nil, false, false, err
	}
	if len(groups) != 0 && b.cowPredictionCanSkipEstimateWithControl(groups, control) {
		return nil, false, false, nil
	}
	max := c.budget.Limits().MaxGenerationBytes
	rotate := false
	usefulPressureRollover := false
	total := control
	var successors int
	for i, group := range groups {
		if len(group) == 0 {
			continue
		}
		// Canonical preparation promises one raw source and constructs one
		// successor generation for each first-dirty shard, including logical
		// groups. Already parked successors own both provisions.
		if c.successors[i].writer == nil {
			successors++
		}
		charge, err := c.writers[i].Estimate(group, memtable.COWPrepareOptions{})
		if err != nil {
			return nil, false, false, err
		}
		// Sum the conservative shard estimates against the shared parent.
		// Canonical preparation reconciles unused node reservation before the
		// next shard, so this bound need not equal the actual reservation peak.
		if charge.Total() > ^uint64(0)-total {
			return nil, false, false, memtable.ErrCOWCapacity
		}
		total += charge.Total()
		history := charge.History()
		if c.generationBase > max || history > max-c.generationBase {
			return nil, false, false, memtable.ErrCOWCapacity
		}
		// Leave a quarter of the finite generation for exact producer resource
		// metadata. Oversized single commands still receive full C1 admission;
		// they are never split or retried after acceptance.
		trigger := max - max/4
		used := c.cut.shards[i].history
		currentLen := c.cut.shards[i].Len()
		if currentLen > 0 && c.successors[i].writer != nil {
			usefulPressureRollover = true
		}
		if currentLen > 0 && (used > trigger || history > trigger-used) {
			rotate = true
		}
	}
	reclaimGen := c.reclaimGen()
	limits, stats := c.budget.Limits(), c.budget.Stats()
	if stats.Sources > limits.MaxSources || successors > limits.MaxSources-stats.Sources ||
		stats.Generations > limits.MaxGenerations || successors > limits.MaxGenerations-stats.Generations {
		return nil, true, false, nil
	}
	// This aggregate is conservative; canonical preparation remains the final
	// admission authority. A real promised rollover can change its writer basis,
	// but does not refund source/generation slots or caller-held reservations.
	computeBytePressure := func(st memtable.COWStats) (inFlight, retired, totalOver bool) {
		inFlight = st.ReservedBytes > limits.MaxInFlightBytes || total > limits.MaxInFlightBytes-st.ReservedBytes
		// Match retirementFitsLocked's History+Reserved+Deferred arithmetic without
		// overflowing. Producer resource identities are not known yet; their exact
		// admission remains with the original canonical prepare, never this trigger.
		remaining := limits.MaxRetiredBytes
		for _, n := range [...]uint64{st.HistoryBytes, st.ReservedBytes, st.DeferredBytes, total} {
			if n > remaining {
				retired = true
				break
			}
			remaining -= n
		}
		totalOver = st.TotalBytes > limits.MaxTotalBytes || total > limits.MaxTotalBytes-st.TotalBytes
		return inFlight, retired, totalOver
	}
	inFlightPressure, retiredPressure, totalPressure := computeBytePressure(stats)
	requiredRollover := rotate || b.db.mutableBytes.Load() > b.db.mutableFlushThreshold()
	if !requiredRollover && (inFlightPressure || retiredPressure || totalPressure) && c.releaseIdleWaveWorkersSince(reclaimGen) {
		inFlightPressure, retiredPressure, totalPressure = computeBytePressure(c.budget.Stats())
	}
	if retiredPressure || totalPressure {
		return nil, true, false, nil
	}
	pressureRollover = !requiredRollover && inFlightPressure && allowPressureRollover && usefulPressureRollover
	if !requiredRollover && !pressureRollover {
		return nil, inFlightPressure, false, nil
	}
	rollover, err := c.prepareRollover()
	if err != nil {
		return rollover, false, false, err
	}
	if rollover == nil {
		// No basis changed: preserve the existing bounded checkpoint path.
		return nil, inFlightPressure, false, nil
	}
	// Install/drain outside this helper, then recompute ALL demand against the
	// actual next writers before any producer, revision or command append runs.
	return rollover, false, pressureRollover, nil
}
